# Architecture

Refines Notification HLD v0.32. Clean Architecture / Ports-and-Adapters — dependencies point inward; `core/domain` imports nothing external; `cmd/router/main.go` is the single composition root.

**Single binary** — unlike `iam-org-membership` (3 binaries), this service deploys one binary: `cmd/router`. CronJobs (cascade-hold release, quota enforcement, partition management) live in `notification-jobs`. Schema migrations live in `notification-common` and are run by `notification-api`'s Helm hook — this service starts with `RUN_MIGRATIONS=false` always.

## Package Layout

```
notification-router/
├── cmd/
│   └── router/
│       ├── main.go                     # Single composition root
│       │                               # pool setup (pgcommon.NewPool, GUCProvider=GUCSetFromContext, RLS-6)
│       │                               # 9 SQS consumers via sqspipeline (one per intake queue)
│       │                               # RoutingPublisher (2 SNS topics: notification.events + notification-dispatch)
│       │                               # outbox runner (OUTBOX-1 — sole runner in Notification domain)
│       │                               # Valkey client (go-redis/v9)
│       │                               # metrics mux (net/http on METRICS_PORT=9090 — no Gin)
│       │                               # RUN_MIGRATIONS=false always (notification-common owns migrations)
│       │                               # graceful shutdown: SIGTERM → SQS drain (≤30s) → outbox Stop (30s) → pools (10s)
│       │                               # terminationGracePeriodSeconds=75
│       └── wiring.go                   # buildRoutingPublisher / buildGlueCodecs (2 SNS topics, 2 GlueCodecs)
│
├── internal/
│   ├── core/
│   │   ├── domain/                     # entities, value objects, error sentinels — NO external deps
│   │   │   ├── notification.go         # Notification, NotificationID (UUIDv5), Urgency, CollapseKey
│   │   │   ├── delivery.go             # NotificationDelivery, DeliveryID (UUIDv5), Channel, DeliveryStatus
│   │   │   ├── catalog.go              # CatalogRule, RecipientStrategy, CollapseRule, ChannelSet
│   │   │   ├── recipient.go            # Recipient, RecipientKind (user|billing_contact|tenant_broadcast)
│   │   │   ├── event.go                # DomainEvent envelope, TopicForEvent (routes to notification.events vs notification-dispatch)
│   │   │   ├── event_payloads.go       # per-event payload structs (one per consumed event type)
│   │   │   ├── valkey_keys.go          # notif:tenant:*, notif:roster:*, notif:prefs:*, notif:contact:*, notif:unread:*, etc.
│   │   │   └── errors.go               # ErrCatalogMiss, ErrSchemaInvalid, ErrTenantGated, ErrUserGated,
│   │   │                               # ErrAllRecipientsUnresolved, ErrDeduplicateSkip, ErrCollapseAbsorbed
│   │   │
│   │   ├── port/                       # interfaces required by the core service
│   │   │   ├── router_service.go       # RouterService (ProcessEvent)
│   │   │   ├── notification_repository.go
│   │   │   ├── delivery_repository.go
│   │   │   ├── settings_repository.go  # SettingsRepository (SELECT tenant_notification_settings)
│   │   │   ├── suppression_repository.go # SELECT email_suppressions
│   │   │   ├── push_device_repository.go # SELECT push_devices
│   │   │   ├── chat_repository.go      # SELECT chat_integrations, chat_user_links
│   │   │   ├── idempotency.go          # Inbox (ProcessOnce) + InboxPruner (Prune) — over platform-events inbox
│   │   │   ├── event_publisher.go      # EventPublisher (Enqueue from tx context) — OUTBOX-1
│   │   │   ├── tx_runner.go            # TxRunner + WithTx/TxFromContext
│   │   │   ├── cache.go                # Cache interface (Valkey, advisory only)
│   │   │   ├── outbound_clients.go     # UserProfileClient, OrgMembershipClient, TenderContextClient, BillingContactClient
│   │   │   ├── trace.go                # OTel span-context abstractions (OBS-7/OBS-9 — keeps OTel out of internal/ adapters)
│   │   │   └── logger.go
│   │   │
│   │   └── service/                    # use cases
│   │       ├── router_service.go       # RouterService.ProcessEvent — the main processing loop
│   │       │                           # ValidateSchema → DeduplicateInbox → LookupCatalogRule
│   │       │                           # → ResolveRecipients → LoadContactAndPrefs
│   │       │                           # → ApplyTenantPolicy (TENANT-GATE-1)
│   │       │                           # → ApplyUrgencyGate → ApplyCollapse (COLLAPSE-1/2)
│   │       │                           # → WriteTx (ATOMIC-1) → IncrUnread (post-commit)
│   │       ├── catalog_service.go      # CatalogService — read-through over notification-common catalog
│   │       ├── recipient_service.go    # RecipientService — payload, roster (I-21), dept, all-users, billing-contact
│   │       ├── preference_service.go   # PreferenceService — merge user prefs with tenant settings
│   │       ├── collapse_service.go     # CollapseService — COLLAPSE-1 SELECT…FOR UPDATE logic
│   │       ├── hold_service.go         # HoldService — HOLD-1/2 cascade hold on MembershipRevoked
│   │       └── cache_keys.go           # notif:* key builders (mirrors domain/valkey_keys.go, service-layer convenience)
│   │
│   └── adapter/
│       ├── inbound/
│       │   ├── sqspipeline/            # SQS consumer pipeline shared across all 9 queues
│       │   │   ├── pipeline.go         # NewConsumer (platform-events consumer, GlueDecodeCodec, WithDLQForwarding)
│       │   │   │                       # EnvForQueue: SQS_MAX_RECEIVE_COUNT=4, DRAIN=15s, HANDLER=30s, DEPTH_INTERVAL=60s
│       │   │   ├── handler.go          # Handler: DLQ router → consumer span → validateConsumed → Handle
│       │   │   ├── dlq.go              # routeRejectsToDLQ — ErrSchemaInvalid → DLQ forward + ack (permanent rejects only)
│       │   │   └── heartbeat.go        # ConsumerHeartbeat — per-queue stall detection
│       │   │
│       │   └── consumer/               # per-queue event handlers (all call RouterService.ProcessEvent)
│       │       ├── auth_consumer.go    # auth-notification-q: PasswordReset, MFAEnrolled, MFAReset, AccountLockedOut
│       │       ├── membership_consumer.go # membership-notification-q: Dept*, TenantRole*, MembershipRevoked, UserProvisioned
│       │       ├── tenant_consumer.go  # tenant-notification-q: TenantCreated (cache warm only), TrialStarted, Suspended, Reactivated
│       │       ├── user_consumer.go    # user-notification-q: UserUpdated
│       │       ├── delegation_consumer.go # delegation-notification-q: DelegationStarted/Ended/Review/Escalation
│       │       ├── workflow_consumer.go  # wf-workflow-notification-q: WorkflowTask*
│       │       ├── tender_consumer.go  # tender-notification-q: 18 tender event types
│       │       ├── billing_consumer.go # billing-notification-q: payment, subscription, plan, seats, quota events
│       │       ├── llm_consumer.go     # llm-notification-q: OutlineReady, Generation*, ArtefactRegenerated
│       │       └── dedup.go            # processOnce/ackUnknown over port.Inbox — DEDUP-1 (claim first, same tx)
│       │
│       └── outbound/
│           ├── postgres/               # repository implementations
│           │   ├── notification_repository.go  # INSERT notifications ON CONFLICT (id, created_at) DO NOTHING
│           │   ├── delivery_repository.go      # INSERT notification_deliveries ON CONFLICT DO NOTHING
│           │   ├── inbox_repository.go         # platform-events inbox.Store (Process/Prune)
│           │   ├── outbox_repository.go        # platform-events outbox.EnqueueOrdered
│           │   ├── settings_repository.go      # SELECT tenant_notification_settings (SELECT-only)
│           │   ├── suppression_repository.go   # SELECT email_suppressions
│           │   ├── push_device_repository.go   # SELECT push_devices
│           │   ├── chat_repository.go          # SELECT chat_integrations, chat_user_links
│           │   ├── tx_runner.go                # TxRunner (RunInTx; injects EventPublisher into tx ctx)
│           │   └── db.go                       # wrapConnErr (SQLSTATE 08/53/57/58 → ErrDBUnavailable)
│           │                                   # migrations/ — owned by notification-common; READ-ONLY here
│           │
│           ├── valkey/                 # Valkey / Redis cache adapter
│           │   └── cache_adapter.go    # go-redis/v9; all 10 cache key families; advisory only
│           │
│           ├── eventbus/               # event publishing and outbox runner
│           │   ├── publisher.go        # Publisher.Enqueue — outbox.EnqueueOrdered keyed tenant_id/notification_id
│           │   ├── routing_publisher.go # RoutingPublisher (local type) — routes by domain.TopicForEvent(env.Type)
│           │   │                       #   notification.events: NotificationCreated, NotificationRead
│           │   │                       #   notification-dispatch: *DeliveryRequested
│           │   ├── glue_codec.go       # GlueCodec ×2 (startup schema resolution by definition — no per-event Glue call)
│           │   │                       # events.GlueDecodeCodec wired on every inbound queue
│           │   └── schemas/            # JSON Schema Draft-07 per event type (produced + consumed)
│           │       └── *.json          # //go:embed schemas/*.json → ValidatingCodec fail-closed
│           │
│           ├── httpx/                  # shared HTTP client factory
│           │   └── transport.go        # httpx.NewClient(timeout) — otelhttp transport, traceparent + x-request-id
│           │
│           ├── userprofile/            # User Profile HTTP client
│           │   └── http_client.go      # POST /internal/users/notification-context (batch ≤100)
│           │                           # USER_PROFILE_TIMEOUT_MS=3000, fails open (no contact → no channel deliveries)
│           │
│           ├── iamorgm/                # IAM Org & Membership HTTP client
│           │   └── http_client.go      # GET /internal/tenants/:id/members (I-21, role/dept roster)
│           │                           # GET /internal/tenants/:id/plan-context (I-17)
│           │                           # GET /internal/tenants/:id/locale (I-9)
│           │                           # IAM_ORG_MEMBERSHIP_TIMEOUT_MS=3000
│           │
│           ├── tender/                 # Tender notification-context HTTP client
│           │   └── http_client.go      # GET /internal/notifications/context/:tender_id
│           │                           # TENDER_TIMEOUT_MS=3000, fails open
│           │
│           ├── billing/                # Billing HTTP client
│           │   └── http_client.go      # GET /internal/tenants/:id/billing-contact (B-I2)
│           │                           # BILLING_TIMEOUT_MS=3000, fails open
│           │
│           └── metrics/                # Tier-3 metric registry
│               ├── registry.go         # gincommon.NewCounterVec / NewHistogramVec — all notification_router_* metrics
│               ├── business.go         # RecordEventConsumed, RecordNotificationCreated, RecordDeliveryCreated, etc.
│               └── labels.go           # label value constants (queue, channel, outcome, dependency, operation)
│
├── pkg/
│   └── requestctx/
│       ├── context.go                  # RequestContext{TenantID} (no UserID — consumer has no caller context)
│       └── guc.go                      # WithTenant — binds app.tenant_id GUC (SET LOCAL, RLS-6)
│                                       # WithSystemTenant — stamps iam-system user_id (not used here — no system routes)
│                                       # WithRequestID
│
└── test/
    ├── unit/                           # Docker-free; uses testify/mock for port fakes
    │   ├── router_service_test.go      # per-queue happy path, tenant-gate, user-gate, dedup-skip, collapse
    │   ├── catalog_service_test.go
    │   ├── collapse_service_test.go
    │   ├── hold_service_test.go
    │   ├── recipient_service_test.go
    │   └── preference_service_test.go
    ├── postgres/                       # testcontainers-go (requires Docker)
    │   ├── rls_test.go                 # RLS-1..6 (tenant isolation, GUC leak under pool — Case 5)
    │   ├── idemp_test.go               # IDEMP-1/2 (UUIDv5 replay → UNIQUE hit → no-op)
    │   └── atomic_test.go              # ATOMIC-1 (notification + deliveries + outbox in one tx)
    └── integration/                    # testcontainers (PG + Valkey + floci)
        ├── outbox_relay_test.go        # OUTBOX-1 (relay publishes to both topics)
        └── pipeline_dlq_test.go        # sqspipeline against floci + DLQ forwarding
```

## Dependency rules (`.go-arch-lint.yml`)

| Layer | May import | May NOT import |
|---|---|---|
| `internal/core/domain` | stdlib, `notification-common` domain types | Anything else |
| `internal/core/port` | `internal/core/domain`, stdlib | adapters, cmd |
| `internal/core/service` | `internal/core/domain`, `internal/core/port`, `internal/adapter/outbound/metrics` | other adapters, cmd |
| `internal/adapter/inbound/*` | `internal/core/port`, `internal/core/domain`, `pkg/`, stdlib | `internal/core/service` directly |
| `internal/adapter/outbound/*` | `internal/core/port`, `internal/core/domain`, `pkg/`, stdlib, vendor | `internal/core/service`, other adapters |
| `cmd/router` | everything | — (composition root) |
| `pkg/` | stdlib | `internal/` |

CI enforces these rules via `go-arch-lint` on every PR (`make arch-lint`).

## Shared library integration

| Library | Version | Usage in this service |
|---|---|---|
| `platform-gincommon/v2` | v2.9.0+ | Metrics registration, OTel init, panic recovery (`gincommon.MetricsHandler()` on bare `net/http` mux — no Gin) |
| `platform-events/v2` | v2.4.0+ | SQS consumer (`NewConsumer`), outbox (`EnqueueOrdered`, runner), inbox (`inbox.Store`), `GlueDecodeCodec`, `GlueCodec` |
| `platform-pgcommon/v2` | v2.2.0+ | `pgcommon.NewPool` with `GUCProvider=GUCSetFromContext`, `RunInTx`, `WithGUCSet`, connection error classification |
| `notification-common` | (org-internal) | Catalog rules (67 type_codes), channel registry, shared store queries ST-1..ST-5, base migration (schema-only — not run here) |

**Important:** `platform-gincommon` is used for metrics and OTel only. This service has no Gin router. `gincommon.ObservabilityMiddlewares` is NOT wired (no HTTP handlers). `gincommon.MetricsHandler()` is served directly on `net/http`.
