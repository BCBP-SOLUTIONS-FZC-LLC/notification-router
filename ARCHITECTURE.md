# Architecture

This document describes the internal structure, dependency rules, and runtime data flows of `notification-router`. It is a living document — update diagrams and prose whenever a data flow, invariant, or component boundary changes.

`notification-router` is a **private Go service** (`github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router`, Go 1.26) deployed as a containerised microservice (HPA 2–8 replicas), refining **Notification HLD v0.32** (LLD v0.1.0, `docs/lld/lld-notification-router.md`; where LLD and HLD disagree, HLD is authoritative). It owns the **event-to-inbox projection engine** in the Notification domain — consuming events from 9 SQS intake queues, deduplicating, resolving recipients, applying policy, and writing notification and delivery rows in one transaction per event. It ships as a **single binary** (`cmd/router`): no HTTP server, no Gin, no REST routes.

**Does not own:** REST routes or HTTP ingress; schema migrations (notification-common via notification-api Helm hook); template rendering, push/slack/teams delivery (notification-dispatcher); channel credentials or connections (notification-api); cascade-hold release, quota enforcement (notification-jobs).

---

## Layer model

The service is organised in concentric Clean Architecture layers. Inner layers have **zero knowledge** of outer layers; dependencies always point inward. The `.go-arch-lint.yml` configuration enforces these rules in CI.

> Source: [`docs/architecture/mermaid/layer-model.mmd`](docs/architecture/mermaid/layer-model.mmd)

```mermaid
graph TD
    subgraph CMD["cmd/router (composition root)"]
        MAIN["main.go\nwires pools, consumers,\noutbox runner, metrics mux\ngraceful shutdown"]
    end

    subgraph INBOUND["internal/adapter/inbound"]
        SQS["sqspipeline\nDLQ routing · span · schema validation"]
        CON["consumer\n9 × Handle() — one per intake queue\nprocessOnce · ackUnknown"]
    end

    subgraph CORE["internal/core"]
        SVC["service\nRouterService.ProcessEvent\nDedup → TenantGate → Recipients\n→ WriteTx → IncrUnread"]
        PORT["port\nInterfaces: Inbox, TxRunner,\nEventPublisher, Repositories,\nCache, OutboundClients"]
        DOM["domain\nNotification · Delivery · CatalogRule\nRecipient · DomainEvent · Errors"]
    end

    subgraph OUTBOUND["internal/adapter/outbound"]
        EVBUS["eventbus\nPublisher · RoutingPublisher\nGlueCodec · ValidatingCodec"]
        PG["postgres\nTxRunner · InboxRepository\nNotification/Delivery/Settings/\nSuppression/Target Repositories"]
        VLK["valkey\nCache (advisory-only)\nUnread counters · Cascade-hold"]
        METRICS["metrics\nbusiness.go (Tier-3 counters)\nregistry.go"]
        HTTPX["httpx\nOTel-instrumented transport\nfor outbound peer calls"]
    end

    subgraph PKG["pkg/requestctx"]
        GUC["guc.go\nWithTenant → pgcommon.WithGUCSet\n+ port.WithTenant (RLS-6)"]
    end

    CMD --> INBOUND
    CMD --> EVBUS
    CMD --> PG
    CMD --> VLK
    CMD --> METRICS

    CON --> SVC
    SQS --> CON

    SVC --> PORT
    PORT --> DOM

    PG --> PORT
    EVBUS --> PORT
    VLK --> PORT
    METRICS --> PORT

    SVC --> GUC

    style CMD fill:#f5f5f5,stroke:#999
    style CORE fill:#dbeafe,stroke:#2563eb
    style INBOUND fill:#dcfce7,stroke:#16a34a
    style OUTBOUND fill:#fef9c3,stroke:#ca8a04
    style PKG fill:#f3e8ff,stroke:#9333ea
```

---

## Package dependency graph

The import graph mirrors `.go-arch-lint.yml`. Solid arrows are direct imports.

> Source: [`docs/architecture/mermaid/package-dependencies.mmd`](docs/architecture/mermaid/package-dependencies.mmd)

```mermaid
graph LR
    domain(["domain\ninternal/core/domain"])
    port(["port\ninternal/core/port"])
    service(["service\ninternal/core/service"])
    requestctx(["requestctx\npkg/requestctx"])
    observability(["observability\ninternal/adapter/outbound/metrics"])
    httptransport(["httptransport\ninternal/adapter/outbound/httpx"])
    adapters_inbound(["adapters_inbound\ninternal/adapter/inbound/consumer"])
    inbound_pipeline(["inbound_pipeline\ninternal/adapter/inbound/sqspipeline"])
    adapters_outbound(["adapters_outbound\ninternal/adapter/outbound/..."])
    cmd(["cmd\ncmd/router"])

    port --> domain
    service --> domain
    service --> port
    service --> requestctx
    service --> observability
    adapters_inbound --> service
    adapters_inbound --> port
    adapters_inbound --> domain
    adapters_inbound --> requestctx
    adapters_inbound --> observability
    inbound_pipeline --> adapters_inbound
    inbound_pipeline --> port
    inbound_pipeline --> domain
    inbound_pipeline --> observability
    adapters_outbound --> port
    adapters_outbound --> domain
    adapters_outbound --> observability
    adapters_outbound --> httptransport
    cmd --> domain
    cmd --> port
    cmd --> service
    cmd --> requestctx
    cmd --> observability
    cmd --> adapters_inbound
    cmd --> inbound_pipeline
    cmd --> adapters_outbound
    cmd --> httptransport
```

---

## SQS consumer flow

Every one of the 9 intake queues runs the same inbound pipeline. `sqspipeline.Handler` layers: DLQ routing → OTel consumer span → schema validation → consumer `Handle()` → `processOnce` → `RouterService.ProcessEvent`.

> Source: [`docs/architecture/mermaid/sqs-consumer-flow.mmd`](docs/architecture/mermaid/sqs-consumer-flow.mmd)

```mermaid
sequenceDiagram
    participant SQS as AWS SQS
    participant Pipeline as sqspipeline
    participant Consumer as Consumer\n(one of 9)
    participant Dedup as processOnce
    participant SVC as RouterService
    participant Inbox as InboxRepository\n.ProcessOnce
    participant DB as PostgreSQL

    SQS->>Pipeline: ReceiveMessage
    Pipeline->>Pipeline: routeRejectsToDLQ wrapper
    Pipeline->>Pipeline: instrumentedHandler (OTel span)
    Pipeline->>Pipeline: validateConsumed (schema check)
    Pipeline->>Consumer: Handle(ctx, env)
    Consumer->>Dedup: processOnce(ctx, svc, log, queue, env)
    Dedup->>SVC: ProcessEvent(ctx, queue, env)
    SVC->>SVC: resolveTenantID → requestctx.WithTenant
    SVC->>Inbox: ProcessOnce(ctx, queue, env.ID, env.Type, fn)
    Inbox->>DB: INSERT INTO processed_events ON CONFLICT DO NOTHING
    Note over DB: DEDUP-1: first write in tx
    alt first delivery
        Inbox-->>SVC: fn(txCtx) called → s.process(...)
        SVC-->>Inbox: fn returns nil
        Inbox-->>SVC: (false, nil) — not duplicate
        SVC-->>Dedup: nil
        Dedup-->>Consumer: nil
        Consumer-->>Pipeline: nil
        Pipeline-->>SQS: DeleteMessage (ack)
    else duplicate (SQS redelivery)
        Inbox-->>SVC: (true, nil) — duplicate
        SVC-->>Dedup: domain.ErrDedup
        Dedup->>Dedup: metrics.IncDuplicate(...)
        Dedup-->>Consumer: nil (silent ack)
        Pipeline-->>SQS: DeleteMessage (ack)
    else schema_invalid
        Pipeline->>Pipeline: dlq.SendToDLQ(...)
        Pipeline-->>SQS: DeleteMessage (ack after DLQ forward)
    end
```

---

## Transactional write flow

All notification and delivery writes happen inside the transaction opened by `InboxRepository.ProcessOnce`. Every path that writes `notifications` also writes `notification_deliveries` and `outbox_events` in the same transaction (ATOMIC-1).

> Source: [`docs/architecture/mermaid/write-flow.mmd`](docs/architecture/mermaid/write-flow.mmd)

```mermaid
sequenceDiagram
    participant SVC as RouterService
    participant Inbox as InboxRepository
    participant NotifRepo as NotificationRepository
    participant DelivRepo as DeliveryRepository
    participant Pub as EventPublisher
    participant DB as PostgreSQL

    Note over SVC,DB: Everything inside inbox.Store.Process transaction (ATOMIC-1)

    SVC->>Inbox: ProcessOnce(ctx, consumer, eventID, eventType, fn)
    activate DB
    Inbox->>DB: BEGIN → SET LOCAL app.tenant_id = tenantID (RLS-6)
    Inbox->>DB: INSERT INTO processed_events (DEDUP-1 — first write)

    Note over SVC: fn = s.process(txCtx, tenantID, env)
    SVC->>SVC: GetTenantSettings → TenantGate (TENANT-GATE-1)
    SVC->>SVC: resolveRecipients (CatalogRuleFn)

    loop per active recipient
        SVC->>NotifRepo: FindForCollapse ... FOR UPDATE (COLLAPSE-2)
        alt collapse candidate found (COLLAPSE-1)
            SVC->>NotifRepo: UPDATE collapse_count
        else no candidate
            SVC->>NotifRepo: INSERT notifications UUIDv5 (IDEMP-1) ON CONFLICT DO NOTHING
        end
        SVC->>DelivRepo: InsertBatch UUIDv5 (IDEMP-2) ON CONFLICT DO NOTHING
        Note over DelivRepo: Held deliveries: status='held' (HOLD-1)\nNo dispatch outbox row for held
        SVC->>Pub: EnqueueOrdered(NotificationCreated, "tid/nid") (OUTBOX-2)
        Pub->>DB: INSERT INTO outbox_events (advisory-locked)
        SVC->>Pub: EnqueueOrdered(EmailDeliveryRequested, "tid/nid")
        Pub->>DB: INSERT INTO outbox_events
    end

    DB->>DB: COMMIT
    deactivate DB
    Note over SVC: After commit — cache.Incr(UnreadKey) (CACHE-2, fail-open)
```

---

## Event outbox flow

After commit the outbox runner (sole runner — OUTBOX-1) reads `outbox_events` and publishes to SNS, applying the Glue wire-format codec at publish time.

> Source: [`docs/architecture/mermaid/event-outbox-flow.mmd`](docs/architecture/mermaid/event-outbox-flow.mmd)

```mermaid
sequenceDiagram
    participant Pub as eventbus.Publisher
    participant Outbox as outbox_events
    participant Runner as outbox.Runner
    participant Route as RoutingPublisher
    participant SNS1 as SNS\nnotification.events
    participant SNS2 as SNS\nnotification-dispatch

    Note over Pub,Outbox: Inside RunInTx (ATOMIC-1)
    Pub->>Outbox: INSERT plain JSON (no Glue header yet)\nordering_key=tid/nid

    Note over Outbox,SNS2: After commit — outbox runner goroutine

    Runner->>Outbox: SELECT … FOR UPDATE SKIP LOCKED (ordered by ordering_key)
    Runner->>Route: Publish(ctx, env)
    Route->>Route: TopicForEvent(env.Type)
    alt notification.events
        Route->>SNS1: Publish with GlueCodec (18-byte header prepended)\nNotificationCreated | NotificationRead | NotificationDeliveryFailed
    else notification-dispatch
        Route->>SNS2: Publish with GlueCodec\nEmail/Push/Slack/TeamsDeliveryRequested
    end
    Runner->>Outbox: UPDATE published_at
```

---

## RLS GUC binding flow

Row-Level Security on `notifications` and `notification_deliveries` is enforced via a transaction-local GUC (`app.tenant_id`). The pgcommon pool's `GUCProvider = pgcommon.GUCSetFromContext` reads the tenant from context (set by `requestctx.WithTenant`) and issues `SET LOCAL` at every transaction start. This guarantees RLS-6: GUC never leaks across PgBouncer backends.

> Source: [`docs/architecture/mermaid/rls-guc-flow.mmd`](docs/architecture/mermaid/rls-guc-flow.mmd)

```mermaid
sequenceDiagram
    participant SVC as RouterService\n.ProcessEvent
    participant RCX as pkg/requestctx\n.WithTenant
    participant Pool as pgcommon.Pool\n(GUCProvider)
    participant DB as PostgreSQL

    SVC->>RCX: WithTenant(ctx, tenantID)
    Note over RCX: Sets pgcommon.WithGUCSet (for pool)\nAND port.WithTenant (for adapters)
    RCX-->>SVC: tenantCtx

    SVC->>SVC: inbox.ProcessOnce(tenantCtx, ...)
    Pool->>DB: BEGIN → SET LOCAL app.tenant_id = '<tenantID>'
    Note over DB: Transaction-scoped (RLS-6)\nCannot leak across PgBouncer backends

    DB->>DB: INSERT INTO notifications\nRLS: rls_check_tenant(tenant_id)\n= current_setting('app.tenant_id', true)
    Note over DB: FORCE ROW LEVEL SECURITY\nblocks cross-tenant inserts (RLS-1)
    DB->>DB: COMMIT
```

---

## Cascade hold flow

> Source: [`docs/architecture/mermaid/cascade-hold-flow.mmd`](docs/architecture/mermaid/cascade-hold-flow.mmd)

```mermaid
sequenceDiagram
    participant SVC as RouterService
    participant Cache as Valkey
    participant DB as PostgreSQL
    participant Jobs as notification-jobs

    Note over SVC: MembershipRevoked event received
    SVC->>Cache: SetNX(CascadeHoldKey(tenant,user), "1", CASCADE_HOLD_TTL) (HOLD-2)
    Cache-->>SVC: true (marker set)
    SVC->>DB: CancelHeldForUser(tenant, user, collapseKey)
    SVC->>DB: Write access.removed_from_tenant (inbox:false)

    Note over SVC: Subsequent events for same (tenant, user) during TTL
    SVC->>Cache: Get(CascadeHoldKey)
    Cache-->>SVC: "1" (hold active — HOLD-1)
    SVC->>DB: Write deliveries with status='held'
    Note over DB: NO dispatch outbox row (HOLD-1)

    Note over Jobs: After TTL expires
    Jobs->>DB: UPDATE deliveries SET status='cancelled'\nWHERE status='held' AND hold_until < now()
```

---

## Data model

> Source: [`docs/architecture/mermaid/data-model.mmd`](docs/architecture/mermaid/data-model.mmd)

```mermaid
erDiagram
    notifications {
        uuid id PK "UUIDv5(sourceEventID,userID,typeCode) — IDEMP-1"
        uuid tenant_id FK "RLS-scoped (FORCE ROW LEVEL SECURITY)"
        uuid user_id
        text type_code
        notif_urgency urgency "normal|high|critical"
        text collapse_key "empty = no collapse rule"
        int collapse_count "1 on insert, incremented on collapse"
        text title
        text deep_link
        uuid source_event_id
        timestamptz created_at PK "partition key (monthly)"
        timestamptz read_at "null = unread"
        timestamptz archived_at "null = active"
    }

    notification_deliveries {
        uuid id PK "UUIDv5(notifID,channel,targetRef) — IDEMP-2"
        uuid notification_id FK
        timestamptz notification_created_at PK "partition key"
        notif_channel channel "in_app|email|push|slack|teams"
        text target_ref "device token hash / email / Slack ID / Teams ID"
        bytea target_address_enc "KMS-encrypted; billing contact only"
        delivery_status status "pending|held|sent|delivered|failed|suppressed|cancelled"
        timestamptz hold_until "HOLD-1: cascade hold expiry (null = not held)"
        recipient_kind recipient_kind "user|address"
    }

    outbox_events {
        uuid id PK
        text event_type
        jsonb payload "plain JSON (Glue encoding at publish time)"
        text ordering_key "tenant_id/notification_id — OUTBOX-2"
        timestamptz published_at
    }

    processed_events {
        text event_id PK "CloudEvents id — DEDUP-1"
        text consumer PK "queue name, e.g. auth-notification-q"
        timestamptz processed_at
    }

    tenant_notification_settings {
        uuid tenant_id PK
        notif_channel[] enabled_channels
        text[] suppressed_types
        notif_urgency min_urgency
        text status "active|suspended|trial_expired"
    }

    notifications ||--o{ notification_deliveries : "has"
```

---

## Observability stack

> Source: [`docs/architecture/mermaid/observability-stack.mmd`](docs/architecture/mermaid/observability-stack.mmd)

```mermaid
graph TD
    subgraph Binary["cmd/router binary (startup order)"]
        BOOT["1. logger.NewLogger\n2. gincommon.InitTracingWithConfig\n3. port.Set* (trace/span/consumer)\n4. gincommon.ObservabilityMiddlewares\n5. metrics.Register(appEnv)\n6. events.InitMetrics\n7. pgmetrics.InitWithIdentity"]
    end

    subgraph Tier1["Tier 1 — platform_* (shared across domains)"]
        P_DUP["platform_duplicate_messages_total {queue, event_type}"]
        P_DLQ["platform_dlq_messages_total {operation, event_type, reason}"]
        P_MSG["platform_messages_{received,processed,failed}_total (platform-events)"]
        P_OBX["platform_outbox_* (platform-events runner)"]
    end

    subgraph Tier3["Tier 3 — notifications_notification_router_*"]
        T_DUP["processed_events_duplicates_total {consumer}"]
        T_REJ["consumed_event_rejected_total {event_type, reason}"]
        T_NW["notifications_written_total {type_code, urgency}"]
        T_DW["deliveries_written_total {channel, status}"]
        T_CE["cache_errors_total {operation}"]
    end

    subgraph Scrape["Prometheus (METRICS_PORT=9090)"]
        HANDLER["gincommon.MetricsHandler()\n/metrics on dedicated port\n(no Gin, no API surface)"]
        SM["ServiceMonitor → Prometheus → Grafana"]
    end

    BOOT --> Tier1
    BOOT --> Tier3
    Tier1 --> HANDLER
    Tier3 --> HANDLER
    HANDLER --> SM
```

`platform-gincommon` is used **only** for metrics, OTel initialisation, and Zap-backed logging. There is **no Gin router** in this service.

---

## Dependency rules (`.go-arch-lint.yml`)

| Layer | May import | May NOT import |
|---|---|---|
| `internal/core/domain` | stdlib, vendor | Anything else |
| `internal/core/port` | `internal/core/domain`, stdlib | adapters, cmd, vendor HTTP/DB |
| `internal/core/service` | `internal/core/domain`, `internal/core/port`, `internal/adapter/outbound/metrics`, `pkg/requestctx` | other adapters, cmd |
| `internal/adapter/inbound/*` | `internal/core/port`, `internal/core/domain`, `pkg/requestctx`, metrics, stdlib, vendor | `internal/core/service` directly |
| `internal/adapter/outbound/*` | `internal/core/port`, `internal/core/domain`, metrics, httpx, stdlib, vendor | `internal/core/service`, other adapters |
| `pkg/requestctx` | `internal/core/port`, `platform-pgcommon`, `github.com/google/uuid` | internal adapters |
| `cmd/router` | everything | — (composition root) |

CI enforces these rules via `go-arch-lint` on every PR.

---

## Shared library versions

| Library | Version | Role |
|---|---|---|
| `platform-gincommon/v2` | v2.12.0+ | Metrics (`gincommon.New*Vec`), OTel tracing, Zap logger — **no HTTP server** |
| `platform-events/v2` | v2.5.0+ | SQS consumer, outbox (`outbox.EnqueueOrdered`), inbox (`inbox.Store` for DEDUP-1) |
| `platform-pgcommon/v2` | v2.2.1+ | Pool, GUC binding (`GUCSetFromContext`), `RunInTxWithRetryOpts`, error classification |

---

## Invariant catalogue

The full invariant list is documented in [`.claude/database-schema.md`](.claude/database-schema.md):

| ID | Rule | Where enforced |
|---|---|---|
| **RLS-6** | Every INSERT sets `app.tenant_id` GUC via `requestctx.WithTenant` → `pgcommon.WithGUCSet` inside the tx. Never session-scoped. | CI grep, PreToolUse hook |
| **DEDUP-1** | Inbox claim (`INSERT INTO processed_events`) is the **first** write inside every consuming transaction | `InboxRepository.ProcessOnce` as tx owner |
| **ATOMIC-1** | `notifications` + `notification_deliveries` + `outbox_events` in one `RunInTx` | `inbox.Store.Process` callback |
| **IDEMP-1** | `notifications.id` = `UUIDv5(sourceEventID, userID, typeCode)` — always | `domain.NewNotificationID` |
| **IDEMP-2** | `notification_deliveries.id` = `UUIDv5(notificationID, channel, targetRef)` — always | `domain.NewDeliveryID` |
| **OUTBOX-1** | Only this service runs the outbox runner in the Notification domain | `cmd/router/main.go` only |
| **OUTBOX-2** | `outbox.EnqueueOrdered` keyed on `tenant_id/notification_id` | `eventbus/publisher.go` only |
| **COLLAPSE-2** | Collapse detection uses `SELECT … FOR UPDATE` | `NotificationRepository.FindForCollapse` |
| **HOLD-1** | Cascade hold deliveries written as `held`; no dispatch outbox row | `RouterService.writeRecipient` |
