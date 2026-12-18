# Architecture

This document describes the internal structure, dependency rules, and runtime data flows of `notification-router`.

`notification-router` is a **private Go service** (`github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router`, Go 1.26) deployed as a containerised microservice (HPA 2–6 replicas), refining **Notification HLD v0.32** (LLD v0.1.0, `docs/lld/lld-notification-router.md`; where LLD and HLD disagree, HLD is authoritative). It owns the **event-to-inbox projection engine** in the Notification domain — consuming events, resolving recipients, applying policy, and writing notification and delivery rows in one transaction per event. It ships as a **single binary** (`cmd/router`): no HTTP server, no Gin, no REST routes.

**Does not own:** REST routes or HTTP ingress; schema migrations (notification-common via notification-api Helm hook); template rendering, push/slack/teams delivery (notification-dispatcher); channel credentials or connections (notification-api); cascade-hold release, quota enforcement (notification-jobs); in-app inbox reads (notification-api).

---

## Layer model

The service is organised in concentric Clean Architecture layers. Inner layers have **zero knowledge** of outer layers; dependencies always point inward.

```mermaid
graph TD
    subgraph cmd["Composition Root  —  cmd/router/"]
        main["router/main.go + wiring.go\nwire all dependencies\npgcommon.NewPool with GUCProvider = GUCSetFromContext (RLS-6)\nno HTTP server — no Gin, no listen port\n9 SQS consumers via sqspipeline (one per intake queue)\nRoutingPublisher (2 SNS topics: notification.events + notification-dispatch SNS)\noutbox runner (OUTBOX-1 — only this service runs it in the Notification domain)\nValkey client (go-redis/v9)\ngraceful shutdown: SIGTERM → SQS drain (≤30s) → outbox Stop (30s) → pools (10s)\nterminationGracePeriodSeconds=75\nMETRICS_PORT=9090 → gincommon.MetricsHandler() served on a minimal mux (no Gin)"]
    end

    subgraph adapters_in["Inbound Adapters  —  internal/adapter/inbound/"]
        sqspipeline["sqspipeline/\nNewConsumer + EnvForQueue (platform-events consumer,\n  events.GlueDecodeCodec, events.WithDLQForwarding;\n  SQS_MAX_RECEIVE_COUNT 4 · DRAIN 15s · HANDLER 30s)\nHandler: DLQ router → consumer span → validateConsumed → Handle\nRequireDLQ (missing RedrivePolicy is fatal at startup)"]
        consumer["consumer/\none consumer file per queue group:\n  auth_consumer.go      ← auth-notification-q\n  membership_consumer.go← membership-notification-q\n  tenant_consumer.go    ← tenant-notification-q\n  user_consumer.go      ← user-notification-q\n  delegation_consumer.go← delegation-notification-q\n  workflow_consumer.go  ← wf-workflow-notification-q\n  tender_consumer.go    ← tender-notification-q\n  billing_consumer.go   ← billing-notification-q\n  llm_consumer.go       ← llm-notification-q\nAll depend on port.RouterService — same processing pipeline regardless of queue\ndedup.go processOnce/ackUnknown over port.Inbox — claim first, same tx as projection"]
    end

    subgraph adapters_out["Outbound Adapters  —  internal/adapter/outbound/"]
        postgres["postgres/\nNotificationRepository (INSERT notifications ON CONFLICT DO NOTHING)\nDeliveryRepository (INSERT notification_deliveries ON CONFLICT DO NOTHING)\nInboxRepository (platform-events inbox.Store — Process/Prune, dedup claim)\nOutboxRepository (platform-events outbox — EnqueueOrdered keyed tenant_id/notification_id)\nSettingsRepository (SELECT tenant_notification_settings, SELECT-only)\nSuppressionRepository (SELECT email_suppressions)\nPushDeviceRepository (SELECT push_devices)\nChatRepository (SELECT chat_integrations, chat_user_links)\nTxRunner (RunInTx; injects EventPublisher into tx ctx)\nOptimistic locking not used here — IDs are deterministic UUIDv5 (IDEMP-1)\nmigrations/ — owned by notification-common; this service runs MigrateSchema=false always"]
        valkey["valkey/\nCacheAdapter (go-redis/v9)\nnotif:tenant:<id> (300s) — tenant plan-context from IAM I-17\nnotif:roster:<id>:<role> (60s) — role member list from IAM I-21\nnotif:roster:<id>:dept:<dept_id> (60s) — dept member list from IAM I-21\nnotif:roster:<id>:all (60s) — all-users list (tenant.welcome_paid only)\nnotif:prefs:<user_id> (60s) — user notification preferences\nnotif:contact:<user_id> (300s) — User Profile contact data\nnotif:billing-contact:<tenant_id> (300s) — billing contact from B-I2\nnotif:dedup:defer:<key> (7 days) — work.task_deferred_back marker\nnotif:cascade:<tenant>:<user> (2 min) — cascade hold marker\nnotif:unread:<tenant>:<user> — unread counter (INCR after commit)"]
        eventbus["eventbus/\nPublisher.Enqueue — outbox.EnqueueOrdered keyed tenant_id/notification_id\nRoutingPublisher (own local type, routes by domain.TopicForEvent):\n  notification.events → NotificationCreated, NotificationRead\n  notification-dispatch SNS → EmailDeliveryRequested, PushDeliveryRequested,\n    SlackDeliveryRequested, TeamsDeliveryRequested\nOutbox runner (OUTBOX-1 — sole runner in the Notification domain)\nGlueCodec ×2 (startup schema resolution by definition — no per-event Glue call)\nschemas/*.json embedded via //go:embed"]
        httpx["httpx/\nNewClient(timeout) — otelhttp-instrumented transport\nW3C traceparent + x-request-id forwarding"]
        userprofile["userprofile/\nport.UserProfileClient impl\nPOST /internal/users/notification-context (batch up to 100 users)\nUSER_PROFILE_TIMEOUT_MS=3000 (fails open: empty contact → no channel deliveries)"]
        iamorgm["iamorgm/\nport.OrgMembershipClient impl\nGET /internal/tenants/:id/members (I-21 — role/dept roster)\nGET /internal/tenants/:id/plan-context (I-17 — plan + feature flags)\nGET /internal/tenants/:id/locale (I-9 — default locale)\nIAM_ORG_MEMBERSHIP_TIMEOUT_MS=3000 (roster fails open: empty list)"]
        tender["tender/\nport.TenderContextClient impl\nGET /internal/notifications/context/:tender_id (Tender notification context)\nTENDER_TIMEOUT_MS=3000 (fails open: empty context, skip tender-specific fields)"]
        billing["billing/\nport.BillingContactClient impl\nGET /internal/tenants/:id/billing-contact (B-I2)\nBILLING_TIMEOUT_MS=3000 (fails open: no billing-contact delivery)"]
        metrics["metrics/\nbusiness.go + registry.go — Tier-3 notification_router_* counters + histograms\nnotification_router_events_consumed_total{queue,event_type,outcome}\nnotification_router_recipient_unresolved_total{type_code,reason}\nnotification_router_notifications_created_total{type_code}\nnotification_router_deliveries_created_total{type_code,channel}\nnotification_router_collapse_hit_total{type_code}\nnotification_router_hold_created_total{type_code}\nnotification_router_outbox_relay_published_total{event_type,topic}\nnotification_router_outbox_relay_lag_seconds (histogram)\nnotification_router_external_call_duration_seconds{dependency,operation,outcome}"]
    end

    subgraph core["Core  —  internal/core/"]
        service["service/\nRouterService — main processing loop, one method per queue\n  ValidateSchema → Dedup → LookupCatalogRule → ResolveRecipients\n  → LoadContactAndPrefs → ApplyTenantPolicy → ApplyUrgencyGate\n  → ApplyCollapse → WriteTx (ATOMIC-1) → IncrUnread\nCatalogService — read-through over notification-common catalog\nCollapseService — COLLAPSE-1: unread within 10 min window\nHoldService — HOLD-1: cascade hold on membership-removal events\nPreferenceService — merge channel preferences with tenant policy\nRecipientService — expand payload recipients, roster lookups, dept expansion"]
        port["port/\nRouterService · Inbox · InboxPruner · EventPublisher · TxRunner\nNotificationRepository · DeliveryRepository · SettingsRepository\nSuppressionRepository · PushDeviceRepository · ChatRepository\nCache · Logger\nUserProfileClient · OrgMembershipClient · TenderContextClient · BillingContactClient\ntrace.go — OTel span-context abstractions (keeps OTel out of internal/ adapters)"]
        domain["domain/\nNotification (entity) · NotificationDelivery · NotificationEvent\nCatalogRule (67 types, from notification-common)\nChannel (inbox|email|push|slack|teams), Urgency (low|normal|high|critical)\nCollapseKey · HoldMarker · RecipientKind\nDomainError catalogue (sentinels: ErrCatalogMiss, ErrSchemaInvalid,\n  ErrTenantGated, ErrUserGated, ErrAllRecipientsUnresolved)\nTopicForEvent (routes to notification.events vs notification-dispatch)"]
    end

    subgraph shared["Shared Packages  —  pkg/"]
        requestctx["requestctx/\nRequestContext{TenantID} (no UserID — consumer has no caller context)\nWithSystemTenant · WithTenant (RLS GUC binding for each recipient's write)\nWithRequestID"]
    end

    subgraph tests["Tests  —  test/"]
        unit["unit/\nrouter_service_test.go — per-queue happy path, tenant-gate, user-gate, dedup-skip\ncatalog_service_test.go · collapse_service_test.go · hold_service_test.go\nrecipient_service_test.go · preference_service_test.go\nport mocks (testify/mock)"]
        postgres_t["postgres/\nrls_test.go — RLS-1..6 (tenant isolation, GUC leak under pool)\nidemp_test.go — IDEMP-1 (UUIDv5 replay → UNIQUE hit, no duplicate row)\natomic_test.go — ATOMIC-1 (notification + deliveries + outbox in one tx)"]
        integration["integration/\ncross-layer: testcontainers (PG + Valkey + floci)\noutbox_relay_test.go — OUTBOX-1 (relay publishes to both topics)\npipeline_dlq_test.go — sqspipeline against floci + DLQ forwarding"]
    end

    main        --> sqspipeline
    main        --> consumer
    main        --> postgres
    main        --> valkey
    main        --> eventbus
    main        --> userprofile
    main        --> iamorgm
    main        --> tender
    main        --> billing
    main        --> metrics
    consumer    --> service
    service     --> port
    port        -.-> postgres
    port        -.-> valkey
    port        -.-> eventbus
    port        -.-> userprofile
    port        -.-> iamorgm
    port        -.-> tender
    port        -.-> billing
    port        -.-> metrics
    service     --> domain
```

---

## Dependency rules (`.go-arch-lint.yml`)

| Layer | May import | May NOT import |
|---|---|---|
| `internal/core/domain` | stdlib, `notification-common` domain types | Anything else |
| `internal/core/port` | `internal/core/domain`, stdlib | adapters, cmd, vendor HTTP/DB |
| `internal/core/service` | `internal/core/domain`, `internal/core/port`, `internal/adapter/outbound/metrics` | adapters (except metrics), cmd |
| `internal/adapter/inbound/*` | `internal/core/port`, `internal/core/domain`, `pkg/`, stdlib | `internal/core/service` directly |
| `internal/adapter/outbound/*` | `internal/core/port`, `internal/core/domain`, `pkg/`, stdlib, vendor | `internal/core/service`, other adapters |
| `cmd/router` | everything | — (composition root) |
| `pkg/` | stdlib | internal/ |

CI enforces these rules via `go-arch-lint` on every PR.

---

## Shared library versions

| Library | Version | Role |
|---|---|---|
| `platform-gincommon/v2` | v2.9.0+ | Metrics, OTel tracing, panic recovery — **no HTTP server** |
| `platform-events/v2` | v2.4.0+ | SQS consumer, outbox, inbox (dedup) |
| `platform-pgcommon/v2` | v2.2.0+ | Pool, GUC binding, migrate |
| `notification-common` | (internal, same mono-org) | Catalog (67 rules), channel registry, domain model, shared store queries ST-1..ST-5 |

`platform-gincommon` is used **only** for its metrics, OTel initialisation, and panic-recovery helpers — there is no Gin router in this service.

---

## Runtime topology

```
                  ┌─────────────────────────────────────────────────────┐
                  │  SQS intake queues (8)                               │
                  │  auth/membership/tenant/user/delegation/wf/          │
                  │  tender/billing/llm  ──notification-q               │
                  └──────────────┬──────────────────────────────────────┘
                                 │ platform-events/v2 consumer
                  ┌──────────────▼──────────────────────────────────────┐
                  │  notification-router  (2–6 replicas, HPA)            │
                  │                                                      │
                  │  SQS consumer → validate → dedup → catalog lookup    │
                  │  → recipient resolution (IAM I-21, User Profile)     │
                  │  → prefs + tenant policy + collapse + hold           │
                  │  → RunInTx: notifications + deliveries + outbox      │
                  │  → INCR Valkey unread counters (post-commit)         │
                  │                                                      │
                  │  Outbox runner (sole runner) →                       │
                  │    notification.events SNS (NotificationCreated)     │
                  │    notification-dispatch SNS (EmailDeliveryRequested │
                  │      PushDeliveryRequested, SlackDeliveryRequested,  │
                  │      TeamsDeliveryRequested)                         │
                  └──────────────────────────────────────────────────────┘
                       │writes                │reads (Valkey / IAM / etc.)
              ┌────────▼──────┐       ┌───────▼─────────────────────────┐
              │ RDS PG        │       │ Valkey (cache + unread counters)│
              │ notification  │       │ IAM I-9 / I-17 / I-21           │
              │ DB            │       │ User Profile (batch)            │
              └───────────────┘       │ Billing B-I2                    │
                                      │ Tender notification-context     │
                                      └─────────────────────────────────┘
```

No inbound HTTP port is opened. The `/metrics` endpoint is served on `METRICS_PORT` (9090) via a minimal `net/http` mux — not Gin — scrapped by Prometheus. Kubernetes liveness and readiness probes are implemented as TCP port checks on the metrics port plus an in-process health checker, not an HTTP `/healthz` route.
