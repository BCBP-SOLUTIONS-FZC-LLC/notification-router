# CLAUDE.md

This file provides guidance to Claude Code when working with the **Notification Router** (`notification-router`), a Go microservice in the Notification subsystem (XpertPMS Tender Management SaaS platform). Refines **Notification HLD v0.32**; LLD v0.1.0 (`docs/lld/lld-notification-router.md`). Where LLD and HLD disagree, HLD is authoritative.

**This service has never been deployed.** All code and design is pre-production. Schema migrations are owned by `notification-common` and run by `notification-api`'s Helm hook — this service always starts with `RUN_MIGRATIONS=false`.

## What This Repo Is

`notification-router` is a **private Go service** (module: `github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router`) that owns the **event-to-inbox projection engine** in the Notification domain. It is **not an HTTP server** — it has no Gin, no REST routes, no inbound port for user traffic.

Its job: for every domain event consumed from one of 8 SQS intake queues, validate the payload, deduplicate, resolve recipients, apply policy, and write `notifications` + `notification_deliveries` + `outbox_events` rows in one transaction. Then run the outbox relay to publish `NotificationCreated` and `<Channel>DeliveryRequested` events to downstream consumers.

**Key responsibilities (sole writer for):**
- `notifications` — one row per recipient per event, the in-app inbox entry
- `notification_deliveries` — one row per external channel per notification
- `outbox_events` (via `platform-events/v2`) — the relay that drives notification-dispatcher
- Incrementing `notif:unread:<tenant>:<user>` Valkey counters

**Does NOT own:** REST routes, HTTP ingress, schema migrations, template rendering, email/push/slack/teams delivery (notification-dispatcher), channel credential management (notification-api), cascade-hold release timing (notification-jobs), quota enforcement (notification-jobs).

**Caller identity toward IAM and Billing:** `notification-system` with `x-tenant-roles: notification-system`, `x-user-id: notification-system`.

**Outbound SNS topics:** `notification.events` (NotificationCreated, NotificationRead) and `notification-dispatch` (EmailDeliveryRequested, PushDeliveryRequested, SlackDeliveryRequested, TeamsDeliveryRequested) — routed via `RoutingPublisher`.

## Common Commands

```bash
make setup              # Copy .env-example → .env (run once before anything else)
make tidy               # go mod tidy
make fmt                # go fmt ./...
make fmt-check          # Verify gofmt formatting without modifying files (mirrors CI)
make vet                # go vet ./...
make lint               # golangci-lint (via go tool)
make arch-lint          # go-arch-lint against .go-arch-lint.yml
make metrics-lint       # platform-gincommon metricslint on /metrics scrape
make metrics-inventory  # Regenerate docs/observability/metric-registry.md
make mod-verify         # go mod verify
make vuln-check         # govulncheck ./internal/...
make test               # Unit + postgres + integration tests (requires Docker)
make test-ci            # Unit + postgres + integration with -race + coverage (CI)
make test-unit          # Unit tests only (no Docker required)
make test-postgres      # Postgres + RLS integration tests (testcontainers-go)
make test-integration   # Cross-layer integration (PG + Valkey + floci SNS/SQS/Glue)
make race               # All tests with -race flag
make build              # Compile bin/notification-router
make cover              # Coverage HTML report (./internal/...)
make ci                 # tidy + fmt-check + vet + lint + arch-lint + test-ci + build
make schema-verify      # Pre-deploy: all consumed schemas AVAILABLE in Glue registry
make docker-up          # Start PG + PgBouncer + Valkey + floci (http://localhost:4500)
make docker-down        # Stop containers
make clean              # Remove bin/ and coverage files
```

To run a single test:
```bash
go test ./test/unit/... -run TestRouterService_IAMAuth_PasswordReset_HappyPath -v
go test ./test/postgres/... -run TestRLS_RouterService_NoCrossTenantLeak -v
go test ./test/postgres/... -run TestIDEMP_UUIDv5_ReplayNoopOnConflict -v
```

**Testcontainers:** Postgres, Valkey, floci (SQS/SNS/Glue) integration tests use `testcontainers-go`. Docker must be running. Pass `-short` to skip.

## Architecture

Clean Architecture — dependencies point inward; `cmd/router/main.go` is the single composition root. Full directory tree and dependency rules (`.go-arch-lint.yml`) are in **[`architecture.md`](architecture.md)**.

**Single binary** `cmd/router` — no `cmd/reconciler`, no `cmd/migrate`. CronJobs live in `notification-jobs`. Migrations live in `notification-common`.

## Key Files to Know

Full per-file descriptions with port contracts, adapter caveats, and invariant references in **[`key-files.md`](key-files.md)**:

- `cmd/router/main.go` — wiring, pool setup, 9 SQS consumers, outbox runner, metrics mux, graceful shutdown
- `internal/core/service/router_service.go` — the main processing loop: ValidateSchema → Dedup → Catalog → Recipients → Prefs → TenantPolicy → Collapse → WriteTx → IncrUnread
- `internal/adapter/inbound/consumer/` — 9 consumer files (one per queue group), each calling `RouterService.ProcessEvent`
- `internal/adapter/outbound/postgres/` — `NotificationRepository`, `DeliveryRepository`, `InboxRepository`, `OutboxRepository`, `SettingsRepository`
- `internal/adapter/outbound/eventbus/` — `Publisher.Enqueue`, `RoutingPublisher`, outbox runner, `GlueCodec ×2`
- `pkg/requestctx/guc.go` — `WithTenant` — load-bearing RLS GUC helper, called per recipient inside `RunInTx`

## Data Model

Database `notification` on RDS PostgreSQL (Multi-AZ, PgBouncer transaction pooling). DB role: `notification_router` (app — SELECT on `tenant_notification_settings`; SELECT on `email_suppressions`, `push_devices`, `chat_integrations`, `chat_user_links`; INSERT on `notifications`, `notification_deliveries`, `outbox_events`, `processed_events`). `notification_migrator` holds BYPASSRLS but is never used by this service binary.

**Key tables:**
- `notifications` — PK `(id, created_at)` — `id = UUIDv5(source_event_id, user_id, type_code)` (IDEMP-1). Partitioned by `created_at` monthly. RLS on `tenant_id`.
- `notification_deliveries` — PK `(id, notification_created_at)` — `id = UUIDv5(notification_id, channel, target_ref)` (IDEMP-2). Partitioned by `notification_created_at`.
- `outbox_events`, `processed_events` — owned by `platform-events/v2` schema; created by notification-common migration.

RLS on `notifications` and `notification_deliveries`: `ENABLE + FORCE ROW LEVEL SECURITY`, `tenant_isolation` policy on `rls_check_tenant(tenant_id, 'table_name')` for both `USING` and `WITH CHECK`. Every INSERT sets `app.tenant_id` GUC via `requestctx.WithTenant` → `pgcommon.WithGUCSet` inside `RunInTx`. GUC is `SET LOCAL` (transaction-local) — cannot leak across PgBouncer backends (RLS-6).

Full table catalogue, enums, all invariants (RLS-1..6, DEDUP-1..4, IDEMP-1..2, ATOMIC-1, OUTBOX-1..2, COLLAPSE-1..2, HOLD-1..2, TENANT-GATE-1, USER-GATE-1) and Valkey key catalogue in **[`database-schema.md`](database-schema.md)**.

## Event Architecture

**8 intake queues → 1 service → 2 SNS outbound topics.**

Intake queues:

| Queue | Topic | Key events |
|---|---|---|
| `auth-notification-q` | `iam.auth.events` | PasswordReset, MFAEnrolled, AccountLockedOut |
| `membership-notification-q` | `iam.membership.events` | DeptMembership*, TenantRole*, MembershipRevoked, UserProvisioned |
| `tenant-notification-q` | `iam.tenant.events` | TrialStarted, TenantSuspended, TenantReactivated |
| `user-notification-q` | `iam.user.events` | UserUpdated (email changed) |
| `delegation-notification-q` | `iam.delegation.events` | DelegationStarted/Ended/ReviewRequested/EscalationRequested |
| `wf-workflow-notification-q` | `wf-workflow-events` | WorkflowTask* (created/reassigned/sla/finished) |
| `tender-notification-q` | `tender.events` | TenderReceived/Won/Lost/Deadline*/Addendum/Access/Decision/Submission/Clarification/Grant/Stage/Recommendation/Export |
| `billing-notification-q` | `billing.events`+`usage.events` | TenantPaymentPastDue/SubscriptionCancelled/Reactivated/PlanChanged/SeatsChanged/Quota* |
| `llm-notification-q` | `llm.generation.events` | OutlineReady/GenerationCompleted/Failed/Suspended/ArtefactRegenerated |

Outbound (via outbox relay):
- `notification.events` SNS → `NotificationCreated`, `NotificationRead`
- `notification-dispatch` SNS → `EmailDeliveryRequested`, `PushDeliveryRequested`, `SlackDeliveryRequested`, `TeamsDeliveryRequested`

Full queue catalogue, event payloads, Valkey cache keys in **[`intake-queues-events.md`](intake-queues-events.md)**.

## Invariant IDs

The most critical invariants — search for these IDs in code review and test names:

- **RLS-1..RLS-6** — Row-Level Security enforcement (database-schema.md)
- **DEDUP-1** — Inbox claim is first write in every consuming tx (database-schema.md)
- **IDEMP-1** — `notifications.id` is deterministic UUIDv5 (database-schema.md)
- **IDEMP-2** — `notification_deliveries.id` is deterministic UUIDv5 (database-schema.md)
- **ATOMIC-1** — notifications + deliveries + outbox in one RunInTx (database-schema.md)
- **OUTBOX-1** — Only this service runs the outbox runner (database-schema.md)
- **OUTBOX-2** — EnqueueOrdered keyed on tenant_id/notification_id (database-schema.md)
- **COLLAPSE-1** — Collapse against UNREAD within COLLAPSE_WINDOW (database-schema.md)
- **COLLAPSE-2** — Collapse detection uses SELECT … FOR UPDATE (database-schema.md)
- **HOLD-1** — Cascade hold deliveries written as `held`, no dispatch outbox row (database-schema.md)
- **HOLD-2** — Cascade hold marker TTL = CASCADE_HOLD_TTL (database-schema.md)
- **TENANT-GATE-1** — Suspended/trial_expired → billing+tenant+auth types only (request-flows.md)
- **USER-GATE-1** — Only active users receive delivery rows (request-flows.md)

## Claude Code Hooks and Agents

`.claude/settings.json` wires two hooks for Edit/Write/MultiEdit:
- **PreToolUse `.claude/hooks/guard-invariants.sh`** blocks: editing `.env`; editing a migration (migrations owned by notification-common, never edited here); a non-LOCAL `SET app.tenant_id` (RLS-6); `database/sql`/`pgxpool.New*`/`pgx.Connect` in production Go; SNS/SQS SDK outside `cmd/router/main.go`; `outbox.Enqueue*` outside `eventbus/publisher.go`; `internal/core/*` importing an adapter.
- **PostToolUse `.claude/hooks/gofmt.sh`** runs `gofmt -w` on each edited Go file.

**`invariant-reviewer` agent** (`.claude/agents/invariant-reviewer.md`): reviews a diff against RLS, DEDUP, ATOMIC, OUTBOX, IDEMP, COLLAPSE, HOLD, TENANT-GATE, USER-GATE, layering invariants. Use before opening a PR:
```bash
git diff main...HEAD > /tmp/review.diff && git diff HEAD >> /tmp/review.diff
# Then invoke: invariant-reviewer /tmp/review.diff
```

**`docs-consistency-reviewer` agent** (`.claude/agents/docs-consistency-reviewer.md`): checks queue names, metric names, event types, Valkey keys, invariant IDs, and env vars for drift between docs and code.

**`contract-checker` agent** (`.claude/agents/contract-checker.md`): compares outbound contracts (IAM I-9/I-17/I-21, User Profile, Billing B-I2, Tender notification-context) against sibling repos.

## See Also

Detailed reference docs in `.claude/`:
- [`architecture.md`](architecture.md) — Clean Architecture directory tree, adapter-by-adapter, dep rules
- [`key-files.md`](key-files.md) — per-file descriptions with port contracts, adapter caveats, invariant refs
- [`database-schema.md`](database-schema.md) — table catalogue, enums, all invariants, Valkey key catalogue
- [`intake-queues-events.md`](intake-queues-events.md) — full queue catalogue, event payloads, outbox events
- [`request-flows.md`](request-flows.md) — event processing flow, cascade-hold flow, outbox relay flow
- [`operations.md`](operations.md) — security (RLS, mesh identity), observability (3-tier), CI/CD, dep degradation matrix

Supplementary docs in repo root:
- **`README.md`** — mental model table, make commands, data model reference
- **`ARCHITECTURE.md`** — full architecture narrative with mermaid diagram
- **`docs/lld/lld-notification-router.md`** — comprehensive numbered-section LLD (§1–§20)
- **`docs/errors.md`** — event-processing error code catalogue
- **`docs/observability/`** — three-tier metric implementation, registry, runbooks
