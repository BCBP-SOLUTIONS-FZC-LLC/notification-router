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
| **RLS-1..5** | ENABLE + FORCE ROW LEVEL SECURITY on `notifications` and `notification_deliveries`; `rls_check_tenant` function; `notification_router` role never holds BYPASSRLS | Schema (notification-common) |
| **RLS-6** | Every INSERT sets `app.tenant_id` GUC via `requestctx.WithTenant` → `pgcommon.WithGUCSet` inside the tx. Never session-scoped. | CI grep, PreToolUse hook |
| **DEDUP-1** | Inbox claim (`INSERT INTO processed_events`) is the **first** write inside every consuming transaction | `InboxRepository.ProcessOnce` as tx owner |
| **DEDUP-2** | WorkflowTaskDeferred sets `notif:dedup:defer:<key>` (7-day TTL) so a subsequent WorkflowTaskCreated is reclassified | `valkey.Cache.SetNX` |
| **DEDUP-3** | `ackUnknown` claims unknown event types in `processed_events` to prevent replay storms | `consumer/dedup.go` |
| **DEDUP-4** | `ON CONFLICT DO NOTHING` on `processed_events` insert — concurrent SQS redelivery never errors | `inbox.Store.Process` |
| **ATOMIC-1** | `notifications` + `notification_deliveries` + `outbox_events` in one `RunInTx` | `inbox.Store.Process` callback |
| **IDEMP-1** | `notifications.id` = `UUIDv5(sourceEventID, userID, typeCode)` — always | `domain.NewNotificationID` |
| **IDEMP-2** | `notification_deliveries.id` = `UUIDv5(notificationID, channel, targetRef)` — always | `domain.NewDeliveryID` |
| **OUTBOX-1** | Only this service runs the outbox runner in the Notification domain | `cmd/router/main.go` only |
| **OUTBOX-2** | `outbox.EnqueueOrdered` keyed on `tenant_id/notification_id` | `eventbus/publisher.go` only |
| **COLLAPSE-1** | Collapse against UNREAD rows within COLLAPSE_WINDOW seconds (UPDATE path, not INSERT) | `NotificationRepository.InsertOrCollapse` |
| **COLLAPSE-2** | Collapse detection uses `SELECT … FOR UPDATE` | `NotificationRepository.FindForCollapse` |
| **HOLD-1** | Cascade-held deliveries written as `status='held'`; no dispatch outbox row emitted | `RouterService.buildDeliveries` |
| **HOLD-2** | Cascade hold marker TTL ≥ CASCADE_HOLD_TTL_SECONDS; set via `SetNX` (never resets a live TTL) | `valkey.Cache.SetNX` |
| **TENANT-GATE-1** | Suspended/trial_expired tenants receive only billing + tenant + auth notification types | `RouterService.process` |
| **USER-GATE-1** | Only active users receive delivery rows | `RouterService.buildDeliveries` |
| Sole writer | This service is the **only** writer for `notifications`, `notification_deliveries`, `outbox_events`, `processed_events` in the Notification domain | Schema ownership, CI scripts |
| No cross-tenant access | `ENABLE ROW LEVEL SECURITY` + `FORCE ROW LEVEL SECURITY` + GUC binding (RLS-1..RLS-6) | PostgreSQL + `pgcommon.GUCSetFromContext` |
| Cache never source of truth | Every read path falls through to Postgres on a Valkey miss/timeout/outage (CACHE-2/CACHE-9) | `valkey.Cache` timeout options |
| No raw DB connections | Every pool must be constructed via `pgcommon.NewPool`; `database/sql`, `pgxpool.New*`, `pgx.Connect` banned repo-wide | `golangci-lint` `forbidigo`, CI `check-database-access.sh` |
| No hand-rolled outbox SQL | Every `outbox_events` mutation goes through `platform-events`; no raw SQL against `outbox_events` or `processed_events` | CI `check-outbox-access.sh` |
| No SDK outside cmd | SNS/SQS SDK import restricted to `cmd/router/main.go`; all publish/consume goes through platform-events | CI `check-forbidden-events-bypass.sh` |

---

## Cache strategy

Valkey is **advisory-only** (CACHE-2/CACHE-9) end to end — a miss, timeout, or outage always falls through to Postgres or the owning upstream service; it never becomes the source of truth for a request. `valkey.New` hardcodes tight timeouts (100 ms dial, 50 ms read/write) rather than reading an env var, on the theory that a slow cache must degrade to a fast miss, not stall the event-processing loop.

**Key families:**

| Key | Pattern | Operation | TTL | Purpose |
|---|---|---|---|---|
| `notif:tenant:{tenantID}` | Per-tenant | Get/Set | 300 s | Tenant status + settings (IAM I-17 response); TENANT-GATE-1 fast path |
| `notif:roster:{tenantID}:{role}` | Per-tenant per-role | Get/Set | 60 s | Role-based member list (IAM I-21); recipient resolution |
| `notif:contact:{userID}` | Per-user | Get/Set | 300 s | User contact info + locale (User Profile); evicted on UserUpdated |
| `notif:prefs:{userID}` | Per-user | Get/Set | 60 s | Per-channel preferences (User Profile); evicted on UserUpdated |
| `notif:billing-contact:{tenantID}` | Per-tenant | Get/Set | 300 s | KMS-encrypted billing contact address (Billing B-I2) |
| `notif:user-tenants:{userID}` | Per-user | Get/Set | 60 s | Tenant list for user (IAM I-8); user-event consumers carry no tenant_id |
| `notif:cascade:{tenantID}:{userID}` | Per-tenant per-user | SetNX | CASCADE_HOLD_TTL | Cascade-hold marker (HOLD-1/HOLD-2); concurrent MembershipRevoked events do not reset a live TTL |
| `notif:unread:{tenantID}:{userID}` | Per-tenant per-user | Incr | None (no TTL) | Unread notification counter; incremented after WriteTx; self-corrects via notification-api read path |
| `notif:dedup:defer:{tenantID}:{workflowInstanceID}:{deptID}` | Per-workflow | SetNX | 7 days | WorkflowTaskDeferred marker; reclassifies a subsequent WorkflowTaskCreated (DEDUP-2, CACHE-4) |

**Failure invariants (CACHE-9 / FAIL-2):**
- A Valkey outage costs one extra round-trip to the upstream (Postgres or HTTP peer) per event; the binary's `/metrics` endpoint stays up and reports `cache_errors_total` incrementing rather than crashing.
- Tight 100 ms dial / 50 ms read-write timeouts are intentional — a hanging Valkey connection must time out in milliseconds, not stall an entire SQS event processing cycle.
- Failed `Incr` on `notif:unread` is non-fatal and logged; notification-api's read path corrects the counter on the next mark-read request.
- `notif:cascade` uses `SetNX` (not `Set`) so two concurrent `MembershipRevoked` events for the same user do not race to reset each other's TTL — the first caller sets the marker and the second gets `false` without touching the TTL (HOLD-2).

---

## Concurrency

This service has no `record_version` optimistic-locking rows — it never updates business state (notification-api owns that path). Its concurrency guarantees are:

**DEDUP-1 — inbox claim race.** Two concurrent SQS deliveries of the same message call `inbox.Store.Process` simultaneously. `processed_events` has a composite PK `(event_id, consumer)` with an `ON CONFLICT DO NOTHING` insert as the first statement in the transaction. The first caller commits; the second sees `RowsAffected() == 0` and returns `duplicate=true` without calling `fn` — the event is silently acked, and `processed_events_duplicates_total` increments. This is the only locking mechanism for per-event deduplication.

**COLLAPSE-2 — collapse detection under concurrency.** `NotificationRepository.FindForCollapse` uses `SELECT ... FOR UPDATE` on the `notifications` row for the matching `(tenant_id, user_id, collapse_key)` within the collapse window before deciding insert-or-update. Two concurrent events with the same collapse key cannot both pass the check and both insert — the second sees the row locked, waits, then collapses against the first's committed row, correctly incrementing `collapse_count`.

**IDEMP-1/2 — deterministic IDs.** `notifications.id = UUIDv5(sourceEventID, userID, typeCode)` and `notification_deliveries.id = UUIDv5(notificationID, channel, targetRef)` mean two concurrent inserts for the same input produce the same PK. The `ON CONFLICT DO NOTHING` guard ensures the second insert is a no-op rather than an error — both paths commit cleanly.

**HOLD-1/2 — cascade hold marker.** `valkey.Cache.SetNX` is atomic at the Valkey level: exactly one concurrent `MembershipRevoked` caller sets the marker and wins the TTL; subsequent callers get `false` and proceed without resetting the TTL. There is no Postgres-level lock involved in the cascade-hold path — the Valkey atomic primitive is the sole concurrency control.

---

## Failure domains

**Consistency invariants:**
- **CONS-1** — Business write + outbox event commit together in one `inbox.Store.Process` transaction; no event without a notification row, no committed notification without an event (ATOMIC-1).
- **CONS-2** — `wrapConnErr` classifies every connection-level failure into `domain.ErrDBUnavailable` before it reaches a consumer handler, so a transport blip is never mistaken for a business-rule rejection.
- **CONS-3** — All 4 outbound HTTP calls (IAM Org/M, User Profile, Billing, Tender) happen **before** `inbox.ProcessOnce` opens the transaction — a slow upstream never holds a Postgres transaction open.
- **CONS-4** — This service emits `NotificationCreated` / `*DeliveryRequested` events for downstream consumers; it never reaches into another service's tables. Cascade cleanup (cascade-hold expiry, delivery cancellation) is owned by `notification-jobs`.

**Failure invariants:**
- **FAIL-1** — A dependency failure never leaves partial local state. Every multi-step write is one `inbox.Store.Process` transaction; a failure at any step rolls back notification + delivery + outbox rows together.
- **FAIL-2** — Cache failures degrade the event-processing latency only. A Valkey outage costs one extra round-trip per cache key; the binary continues processing events, and the `cache_errors_total` metric pages on a sustained outage. Failed `Incr` on the unread counter is non-fatal.
- **FAIL-3** — Outbox delivery is at-least-once (SNS→SQS); `processed_events` makes consumption exactly-once at each consumer.
- **FAIL-4** — The `processed-events-prune` CronJob is safe to re-run; it re-selects only rows older than the retention window.
- **FAIL-5** — Missing tenant context fails closed. The app pool with no bound GUC returns 0 rows under RLS rather than leaking cross-tenant data.

**Dependency degradation matrix** — all 4 outbound HTTP dependencies fail open:

| Operation | Sync dependency | Posture | On failure |
|---|---|---|---|
| Recipient resolution (all events) | IAM Org/M (`IAMOrgMClient`) | fail-open | Degraded recipients; event still written with available data; `consumed_event_rejected_total{reason=iam_unavailable}` |
| Contact resolution (email/push channel) | User Profile (`UserProfileClient`) | fail-open | Delivery row omitted for that channel; `deliveries_written_total{status=skipped}` |
| Billing contact resolution (billing event types) | Billing (`BillingClient`) | fail-open | Billing contact delivery skipped; event written without billing-contact delivery row |
| Tender notification context | Tender (`TenderClient`) | fail-open | Context fields empty; notification written with partial payload |
| Schema validation at startup | Glue Schema Registry (via GlueCodec) | **fail-closed** | Binary exits on startup if any produced schema is not `AVAILABLE` in Glue; `make schema-verify` is the pre-deploy check |
| Unread counter increment | Valkey | fail-open | `Incr` error logged, not propagated; counter corrects on next notification-api read |
| Cascade-hold check | Valkey | fail-open (with DB fallback) | On Valkey miss, falls back to synchronous DB check for active cascade holds (§6.4) |

---

## Deployment

### Container image — single binary

| Binary | Path in image | Purpose |
|---|---|---|
| `notification-router` | `/router` | Single binary (`cmd/router`) — the image's `ENTRYPOINT`. Runs 9 SQS consumers, the outbox runner, and the metrics mux. No HTTP server, no REST routes, no migration logic. |

Three-stage `Dockerfile`, every base image pinned to a SHA digest in `.docker-digests`: a `golang:1.26.12-alpine` builder; a `debian:bookworm-slim` `certs` stage that patches the CA bundle; and the `gcr.io/distroless/static-debian12:nonroot` runtime (no shell, non-root UID 65532). `api/asyncapi.yaml` is compiled in via `//go:embed asyncapi.yaml` for the same distroless reason.

### Helm chart

`deploy/helm/` renders one `Deployment` and one `CronJob`:

- **Deployment:** HPA `minReplicas: 2` / `maxReplicas: 8`, CPU 70% / memory 75%. PDB `minAvailable: 1`. `terminationGracePeriodSeconds: 75` — `max(15 s SQS consumer drain, 30 s outbox drain) + 10 s pool drain + 5 s buffer`. Matches `main.go`'s shutdown ordering: every SQS consumer `Stop` in parallel → outbox runner `Stop` → background context cancel → `pool.DrainAndClose` → tracing/logger flush.
- **`processed-events-prune` CronJob** (`0 4 * * *` daily): runs `inbox.Store.Prune` with 8-day retention (PE-1 — deliberately longer than SQS's 7-day maximum message lifetime). No other CronJobs — cascade-hold release and quota enforcement belong to `notification-jobs`.

The Deployment always sets `RUN_MIGRATIONS=false`. Schema migrations are owned by `notification-common` and run by `notification-api`'s pre-install/pre-upgrade Helm hook. This service binary never runs migrations.

### Graceful shutdown order

```
SIGTERM received
├─ SQS consumers Stop (up to 15 s each — in-flight message processing completes)
├─ Outbox runner Stop (up to 30 s — drain pending outbox_events)
├─ Background context cancel
└─ pool.DrainAndClose + sysPool.DrainAndClose (fresh 10 s budget)
   └─ Tracing flush + logger sync
```

NetworkPolicy: `observability`-namespace Prometheus scrape on port 9090 only. No inbound HTTP traffic from outside the cluster — this service has no public or internal HTTP route.

---

## Testing strategy

| Layer | Location | Docker | Notes |
|---|---|---|---|
| Unit | `test/unit/` | No | Fully isolated; `fakeXxx` stubs for all port interfaces. Covers `RouterService.ProcessEvent` branches, all consumer `Handle` paths, `processOnce`/`ackUnknown`, eventbus codec, metrics init. |
| PostgreSQL / RLS | `test/postgres/` | Yes (testcontainers) | Real Postgres via testcontainers-go. Covers RLS-1..6 (`TestRLS_RouterService_NoCrossTenantLeak`), DEDUP-1 (`TestIDEMP_ConcurrentRace` — two goroutines race the same event), IDEMP-1/2, ATOMIC-1, COLLAPSE-1/2. |
| Integration | `test/integration/` | Yes (testcontainers) | Full wire tests: `consumer.Handle → RouterService.ProcessEvent → InboxRepository.ProcessOnce → processed_events`. All 9 consumer queues (`TestWire_AllConsumers_UnknownEventType_AckedWithDedup`). Full Glue-codec/SNS path (`TestWire_AuthConsumer_PasswordReset_AtomicWrites`). |
| Smoke | `.github/scripts/smoke-tests.sh` | Image only | CI-only: image size ≤ 100 MB + startup gate. Not a functional test. |

**Canonical test cases** — do not break without a design conversation:

- **`test/postgres/rls_test.go::TestRLS_RouterService_NoCrossTenantLeak`** — no cross-tenant GUC leak under a pooled PgBouncer backend (RLS-6). CI also greps for non-`LOCAL` `SET app.tenant_id`.
- **`test/postgres/inbox_repository_test.go::TestIDEMP_ConcurrentRace`** — two goroutines race to claim the same event; exactly one must win (DEDUP-1).
- **`test/postgres/notification_repository_test.go::TestNotifRepo_InsertOrCollapse_HappyPath`** — InsertOrCollapse inserts first row; replay hits `ON CONFLICT DO NOTHING` (IDEMP-1).
- **`test/integration/wire_test.go::TestWire_AllConsumers_UnknownEventType_AckedWithDedup`** — all 9 consumer queues ack unknown event types and write `processed_events` (DEDUP-1).

Coverage is measured over `./internal/...` and `./pkg/...` via `make cover-func`. `.github/scripts/coverage-gate.sh` defaults `COVERAGE_THRESHOLD` to **97%**; `validate-test.yml` enforces it on every PR.

---

## Consumer conformance checklist

Before a downstream service subscribes to `notification.events` or `notification-dispatch` SNS topics, verify the following:

**Decoding**
- [ ] Strip the 18-byte Glue header (`[0x03][0x00][16-byte schema version UUID]`) before deserialising the envelope JSON, when the relevant Glue registry is configured. Without a header-stripping decoder (e.g. `events.GlueDecodeCodec`), every Glue-encoded message fails decode and ends in your DLQ.
- [ ] Treat `dataschema` as the version matching the **publishing build's** embedded schema (resolved at startup), not the registry's latest — it changes only when a build with a changed schema is deployed.
- [ ] Handle an unrecognised `event_type` gracefully (log + skip, not error) — new event types can be added to either topic without warning existing consumers.
- [ ] Ignore unknown JSON fields in the payload — a Go `encoding/json` decoder does this by default; do not wrap it in `DisallowUnknownFields()`.

**Envelope shape** (`api/asyncapi.yaml § components/schemas`)
- [ ] `id` (UUID v7), `type`, `source`, `specversion`, `time`, `data`, `tenant_id` are required fields — treat `envelope.tenant_id` as authoritative, never a `tenant_id` inside `data`.
- [ ] `dataschema`, `subject`, and `actor` are present-when-applicable.

**Idempotency**
- [ ] Record the envelope `id` against your own consumer name **before** committing any side-effect, mirroring this service's own `processed_events` composite PK `(event_id, consumer)` pattern.
- [ ] Use an `ON CONFLICT DO NOTHING`-style insert — do not error on duplicate delivery, since SNS→SQS is at-least-once.

**Ordering**
- [ ] Do not assume SNS preserves delivery order. `NotificationCreated` and a later `NotificationRead` for the same notification can theoretically be redelivered out of order — handle via upsert-style projections, not insert-only.

**Infrastructure**
- [ ] Configure a DLQ on the SQS subscription queue with `maxReceiveCount ≤ 5`.
- [ ] Enforce `aws:SourceArn` in the SQS queue resource policy against the correct SNS topic ARN.

**Observability**
- [ ] Emit a metric or alert on DLQ delivery — this service pages on `platform_dlq_messages_total` rate > 0 for its own intake queues.
- [ ] Log the envelope `id` and `type` on every processed message for end-to-end traceability.

---

## Schema lifecycle

`platform-schemagov` (`schema-gov`) governs `api/asyncapi.yaml` plus `internal/adapter/outbound/eventbus/schemas/*.json` — the **one** schema-governance workspace in this repo. `.github/workflows/schema-registry.yml` runs `extract → validate → enforce-lifecycle → diff` on a PR touching either path, and adds `register/changelog/metrics` on `main`. `schema-gov extract --check` in `validate-test.yml` catches drift between the hand-authored AsyncAPI spec and the embedded JSON Schema files on every PR, independent of the registry-touching workflow. `make schema-verify` is the local pre-deploy equivalent.

**Two Glue registries** back the two SNS topics:
- `notification-events` → `NotificationCreated`, `NotificationRead`, `NotificationDeliveryFailed`
- `notification-dispatch` → `EmailDeliveryRequested`, `PushDeliveryRequested`, `SlackDeliveryRequested`, `TeamsDeliveryRequested`

Each registry is independent — schemas registered to `notification-events` are not visible in `notification-dispatch` and vice versa. `GlueCodec` resolves produced schemas **by content** at startup (`GetSchemaByDefinition`) and caches the version UUID, so a build keeps stamping its own schema version even after a newer one is registered (a deploy of the new build advances the version forward). An unregistered definition fails startup with a preflight error.

`freeze-watchdog.yml` runs quarterly to detect schemas frozen at `FROZEN` lifecycle state — a schema cannot be updated or deleted once frozen. `schema-prune.yml` runs quarterly to clean up `AVAILABLE` schemas no event type references.

---

## Threat model

STRIDE analysis of `notification-router`. Every row is grounded in a real mechanism in this repo.

| STRIDE | Threat | Component | Mitigation |
|--------|--------|-----------|------------|
| **Spoofing** | A forged SQS message carries a fake `tenant_id` to route notifications to the wrong tenant | SQS intake queues | SQS queue policies enforce `aws:SourceArn` — only the upstream SNS topic can deliver to this service's intake queues; `tenant_id` is taken from the **envelope** (gateway-injected, mesh-authenticated), not the payload `data` block |
| **Spoofing** | A caller impersonates `notification-system` identity to bypass tenant scoping on outbound HTTP calls | outbound httpx clients | All 4 outbound clients present `notification-system` / `x-tenant-roles: notification-system` headers (mesh mTLS is the primary boundary); a compromised peer is out of this service's blast radius |
| **Tampering** | Direct PostgreSQL write bypasses RLS and tenant isolation | PostgreSQL | `ENABLE ROW LEVEL SECURITY` + `FORCE ROW LEVEL SECURITY` + `REVOKE ALL FROM PUBLIC` on `notifications` and `notification_deliveries`; `notification_router` role is actively stripped of BYPASSRLS if ever found set (RLS-4) |
| **Tampering** | A poison-pill message replays repeatedly, corrupting `processed_events` state | sqspipeline / InboxRepository | Schema-invalid messages are forwarded to the DLQ on first delivery (not retried); `processed_events` ON CONFLICT DO NOTHING means a replay is a no-op; `maxReceiveCount=5` DLQ policy bounds retries for transient failures |
| **Tampering** | A `notification_deliveries` row is set to `status='held'` permanently, silently suppressing delivery | notification-jobs | Cascade-hold TTL (`CASCADE_HOLD_TTL_SECONDS`) expires the hold marker; `notification-jobs` cancels held deliveries after expiry — this service never reads held status back after the initial write |
| **Repudiation** | A notification is written with no auditable actor or event source | All write paths | `actor`/`tenant_id`/`source_event_id` on every `notifications` row and outbox envelope; `processed_events` records every event ID; the outbox is an immutable ordered log keyed on `tenant_id/notification_id` (OUTBOX-2) |
| **Information Disclosure** | Cross-tenant notification row read via missing or malformed GUC | PostgreSQL | `rls_check_tenant`/`app_tenant_id()` fail closed (`NULL` on any error) rather than open; `TestRLS_RouterService_NoCrossTenantLeak` covers the pooled-backend leakage case (RLS-6) |
| **Information Disclosure** | A `notification_deliveries` row exposes KMS-encrypted `target_address_enc` to a caller without decryption rights | notification-api (reader) | `target_address_enc` is never read by this service after insertion — it is written (from Billing, encrypted before storage) and read only by notification-api and notification-dispatcher which hold the KMS decrypt policy |
| **Information Disclosure** | Glue schema content exposes internal event payload shapes to unauthorized parties | Glue Schema Registry IAM | Glue registry access is restricted by the IAM policy in `deploy/iam/`; schemas are read-only to consumers and write-only to `notification-router`'s CI service role |
| **Denial of Service** | A burst of events from one of the 9 intake queues starves the outbox runner or other consumers | SQS consumers + outbox runner | `OUTBOX_BATCH_SIZE` (50, `FOR UPDATE SKIP LOCKED`) bounds per-cycle work; each SQS consumer runs in a dedicated goroutine with its own receive loop — a slow consumer does not block others; `COLLAPSE_WINDOW_SECONDS` limits how many notifications one event type creates for a single user |
| **Denial of Service** | A slow/hung Postgres query holds a pool connection for the full SQS visibility timeout | `PG_STATEMENT_TIMEOUT` (pgcommon `Config.StatementTimeout`) | Server-side `statement_timeout` releases the connection regardless of client behavior; a timed-out query rolls back the transaction and the SQS message becomes visible again for redelivery |
| **Denial of Service** | A Valkey outage stalls every event processing cycle | `valkey.Cache` timeout options | 100 ms dial / 50 ms read-write timeouts are hardcoded (not configurable) — a slow Valkey must time out in milliseconds, not stall the entire processing loop (CACHE-9, FAIL-2) |
| **Elevation of Privilege** | A SQS consumer writes to `notifications` without binding the GUC, escaping RLS | `pkg/requestctx.WithTenant` | `RouterService.ProcessEvent` calls `requestctx.WithTenant` before `inbox.ProcessOnce`; CI `check-database-access.sh` and the PreToolUse hook block any path that writes `SET app.tenant_id` without `LOCAL`; `TestRLS_RouterService_NoCrossTenantLeak` is a mandatory passing test |
| **Elevation of Privilege** | A downstream consumer treats `NotificationCreated` as an authorization signal rather than a point-in-time fact | Downstream consumers | Consumer conformance checklist (above): events are at-least-once, may arrive out of order, and carry no access-control implication — a decision-critical access check must re-read authoritative state, not trust the event payload alone |

**Out of scope (platform controls):** JWT issuance, MFA validation — owned by Keycloak. Email/push/Slack/Teams delivery — owned by notification-dispatcher. Channel credential management — owned by notification-api. Cascade-hold release and quota enforcement — owned by notification-jobs. AWS account-level IAM, VPC, SNS topic policies — owned by platform infrastructure.

---

## Developer tools

This service has no HTTP server and therefore no Swagger UI. The developer-facing documentation surfaces are:

| Resource | How to access | Purpose |
|---|---|---|
| `api/asyncapi.yaml` | Rendered by AsyncAPI Studio: `npx @asyncapi/cli start studio` | Interactive view of 7 produced events (NotificationCreated, NotificationRead, NotificationDeliveryFailed, Email/Push/Slack/TeamsDeliveryRequested) across 2 SNS topics and 9 consumed SQS queues |
| `GET /asyncapi.yaml` | `curl http://localhost:9090/asyncapi.yaml` (embedded in binary via `//go:embed`) | Raw spec bytes; served from `/metrics` mux in non-production environments |
| floci-ui | `http://localhost:4500` (after `make docker-up`) | Browse SNS topics, SQS queues + DLQs, Glue registries, schema versions; confirms events landed in the right queue |
| Prometheus metrics | `http://localhost:9090/metrics` | Live Tier-1 `platform_*` and Tier-3 `notifications_notification_router_*` counters; use to verify event processing, duplicate rates, DLQ forwarding |

**Key `make` targets for local development:**

```bash
make docker-up      # Start PG + PgBouncer + Valkey + floci (provisions both Glue registries + 7 schemas)
make docker-down    # Stop containers
make build          # Compile bin/notification-router
make test-unit      # Unit tests only — no Docker required
make test-postgres  # Postgres + RLS tests (testcontainers-go — Docker required)
make test-integration # Full wire tests (Postgres + Valkey + floci — Docker required)
make test-ci        # All layers with -race + 97% coverage gate (mirrors CI exactly)
make schema-verify  # Pre-deploy: confirm all 7 produced schemas are AVAILABLE in Glue
make lint           # golangci-lint (via go tool)
make arch-lint      # go-arch-lint against .go-arch-lint.yml
make cover-func     # Per-function coverage summary in terminal
make cover          # HTML coverage report
```

**Floci initialisation:** `make docker-up` launches floci with `scripts/init-floci.sh` as a ready-hook. The script provisions: 2 SNS topics (`notification.events`, `notification-dispatch`), 9 intake queues + 9 DLQs, 9 subscriptions, 2 Glue registries, all 7 produced schemas. The floci healthcheck waits for `NotificationCreated` (one of the last schemas registered) before unblocking the `app:` service's `depends_on` gate — a shallow SNS-reachability check would pass ~10 s before Glue registration completes, crashing `GlueCodec`'s startup prefetch.

`api/asyncapi.yaml` is compiled into the binary via `//go:embed asyncapi.yaml` in `api/embed.go` — it is not read from disk at runtime, for the same distroless-final-stage reason (the runtime image has no filesystem access outside `/router`).
| **HOLD-1** | Cascade hold deliveries written as `held`; no dispatch outbox row | `RouterService.writeRecipient` |
