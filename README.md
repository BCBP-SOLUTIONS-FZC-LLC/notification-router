# notification-router

The Notification Router — the **event-to-inbox projection engine** in the Notification subsystem. It consumes domain events from 9 SQS intake queues across IAM, Workflow, Tender, Commercial, and LLM domains; validates payloads, deduplicates, resolves recipients and preferences, applies tenant and urgency policy, and writes `notifications` and `notification_deliveries` rows plus outbox entries — all in one transaction per event. It also runs the domain-wide outbox relay, publishing `NotificationCreated` to `notification.events` and `<Channel>DeliveryRequested` to `notification-dispatch` for the four queued channels.

**Repository:** `github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router`
**Module:** Go 1.26.12 · private module · deployed as a single binary (`cmd/router`) — no HTTP server, no Gin
**Design:** Refines the Notification HLD (`Notification HLD v0.32`); LLD **v0.1.0** (`docs/lld/lld-notification-router.md`) — where LLD and HLD disagree, HLD is authoritative. This service has never been deployed; schema migrations are owned by `notification-common` and run as a Helm hook from `notification-api`.

---

## Mental model

| This service owns | It does NOT own |
|---|---|
| Consuming 9 SQS intake queues (`auth-notification-q`, `membership-notification-q`, `tenant-notification-q`, `user-notification-q`, `delegation-notification-q`, `wf-workflow-notification-q`, `tender-notification-q`, `billing-notification-q`, `llm-notification-q`) | REST routes or HTTP ingress of any kind |
| Writing `notifications` rows — one per recipient, per event | Schema migrations (owned by `notification-common`, run by `notification-api`'s Helm hook) |
| Writing `notification_deliveries` rows — one per eligible channel per notification | Template rendering (notification-dispatcher) |
| Writing `outbox_events` rows for the domain-wide relay | Email, push, Slack, Teams delivery (notification-dispatcher) |
| Running the outbox relay (the only service in the Notification domain that runs the outbox runner) | Channel credential management — push tokens, Slack workspace links, Teams webhooks (notification-api) |
| Incrementing `notif:unread:<tenant>:<user>` Valkey counters after commit | Decrementing unread counters on mark-read (notification-api) |
| Deduplicating on `(event_id, consumer)` via `platform-events/v2` inbox | Producing intake events (each producing domain service does that) |
| Resolving recipients — from payload, via IAM I-21 role/dept expansion, all-users broadcast | User-facing read APIs for the inbox (notification-api) |
| Looking up contact data and preferences (User Profile batch, B-I2 billing contact) | Cascade-hold release timing (held-release CronJob in notification-jobs) |
| Applying tenant policy (TENANT-GATE-1), urgency gate, and collapse rules | Quota enforcement on notification volume (notification-jobs) |
| Managing Valkey caches for recipient, tenant, preference, cascade-hold, and dedup markers | — |

The router is the **sole writer** for `notifications` and `notification_deliveries`. It is **the only service** in the Notification domain that runs the outbox runner (OUTBOX-1). The API and CronJobs only INSERT outbox rows; this service publishes them.

**Caller identity toward IAM and Billing:** `notification-system` with `x-tenant-roles: notification-system`, `x-user-id: notification-system`.

---

## Why this service exists

Every domain event that could trigger a user-facing notification must be routed, deduplicated, recipient-expanded, policy-gated, and durably written exactly once — in a single transaction — before any delivery channel is touched. Centralizing that projection behind one service means:

- Deduplication, catalog lookup (67 notification types), and tenant/urgency/collapse policy are enforced once, never re-implemented per producer or per channel.
- The transactional guarantee (ATOMIC-1: notification row + delivery rows + outbox rows in one `RunInTx`) means no event produces a half-written delivery record.
- The outbox relay isolates the four async-channel dispatchers (notification-dispatcher) from needing direct SQS queue access or producer coupling — they only receive `<Channel>DeliveryRequested` events from `notification-dispatch`.
- Valkey unread counters are always incremented after (and only after) a successful database commit, keeping the counter consistent with the persistent inbox.

---

## Architecture

Clean Architecture — dependencies point inward; outer layers never import inner layers. Full layer diagrams, package dependency graph, and shared-library integration are in **[`ARCHITECTURE.md`](ARCHITECTURE.md)**; standalone Mermaid diagrams live in **[`docs/architecture/`](docs/architecture/README.md)**.

```
notification-router/
├── cmd/
│   └── router/
│       ├── main.go                    # Composition root: pool + GUC wiring, 9 SQS consumers,
│       │                              #   outbox runner, metrics mux + /healthz, graceful shutdown.
│       │                              #   Single binary (no cmd/reconciler, no cmd/migrate).
│       ├── wiring.go                  # buildTopicPublisher, buildTopicCodec — extracted helpers
│       ├── identity.go                # resolveAppEnv, loggerEnv — single env resolution source
│       └── exporters.go               # runNotificationExporters (5-min ticker goroutines, §11.2)
├── internal/
│   ├── core/
│   │   ├── domain/                    # Entities, value objects, DomainError catalogue
│   │   │                              # (ErrDedup, ErrNoRule, ErrTenantGate, ErrUserGate, ErrDeferMarked)
│   │   ├── port/                      # Interfaces: Inbox, TxRunner, EventPublisher,
│   │   │                              # NotificationRepository, DeliveryRepository,
│   │   │                              # SettingsRepository, SuppressionRepository,
│   │   │                              # TargetResolver, Cache, IAMOrgMClient,
│   │   │                              # UserProfileClient, BillingClient, TenderClient
│   │   └── service/                   # RouterService — main processing loop
│   └── adapter/
│       ├── inbound/
│       │   ├── sqspipeline/           # SQS consumer infrastructure: DLQ routing,
│       │   │                          # schema validation, OTel consumer spans,
│       │   │                          # platform-events GlueDecodeCodec
│       │   └── consumer/              # 9 consumer files (one per intake queue),
│       │                              # dedup.go (processOnce/ackUnknown), known_sources.go
│       └── outbound/
│           ├── postgres/              # Repository implementations + TxRunner + db.go
│           ├── valkey/                # Cache adapter (go-redis/v9) — advisory-only
│           ├── eventbus/              # RoutingPublisher + ValidatingCodec + Publisher
│           │                          # schemas/*.json embedded via //go:embed
│           ├── httpx/                 # Shared otelhttp-instrumented http.Client factory
│           ├── iamorgm/              # IAM I-8/I-17/I-21 HTTP client (port.IAMOrgMClient)
│           │                          #   GetTenantStatus, GetRoleRoster, GetDeptRoster,
│           │                          #   GetAllMembers, GetUserTenants; cursor-paginated I-21
│           ├── userprofile/           # User Profile batch contact/prefs (port.UserProfileClient)
│           │                          #   POST /internal/users/notification-context (≤100 users)
│           ├── billing/               # Billing B-I2 contact (port.BillingClient)
│           │                          #   GET /internal/tenants/:id/billing-contact
│           ├── tender/                # Tender notification-context (port.TenderClient)
│           │                          #   GET /internal/notifications/context/:tender_id
│           └── metrics/               # Tier-3 notifications_notification_router_* counters
├── pkg/requestctx/                    # WithTenant → pgcommon.WithGUCSet (RLS-6 binding)
├── api/
│   ├── asyncapi.yaml                  # AsyncAPI 3.0 — 2 produced topics, 9 consumed queues
│   └── embed.go                       # //go:embed asyncapi.yaml (compiled into binary)
├── docs/
│   ├── lld/                           # LLD v0.1.0 — 20-section low-level design
│   ├── architecture/                  # Standalone Mermaid diagrams (9 diagrams + README)
│   ├── observability/                 # Three-tier metric implementation, metric-registry.md,
│   │                                  # per-alert runbooks
│   └── runbook-*.md                   # schema-registry, outbox-dead-letter, rls-cross-tenant
├── deploy/                            # Helm chart, monitoring alerts/SLO rules, IAM policy
├── scripts/                           # init-floci.sh, init-db.sql, merge_coverage.py
├── .githooks/pre-commit                # tidy + fmt-check + lint; .githooks/pre-push (Trivy)
└── test/                              # test/unit (black-box), test/postgres (RLS + service),
                                       # test/integration (wire tests with floci SNS/SQS/Glue)
```

### Dependency rules (enforced by `go-arch-lint` in CI)

| Component | May depend on |
|---|---|
| `domain` | Nothing internal |
| `port` | `domain` only |
| `service` | `domain`, `port`, `requestctx`, `observability` (documented cross-cutting leaf) |
| `adapters_inbound` (consumer/sqspipeline) | `service`, `port`, `domain`, `requestctx`, `observability` |
| `adapters_outbound` (postgres/valkey/eventbus/httpx) | `port`, `domain`, `observability`, `httptransport` |
| `cmd` (router) | Everything above |

Plus **RLS-6**, CI-enforced by grep: every write to `app.tenant_id` must be `SET LOCAL` (transaction-scoped), never a session-scoped `SET`, so a value can never leak across a pooled PgBouncer connection.

### Storage and messaging

| Concern | Technology | Notes |
|---|---|---|
| **Primary store** | PostgreSQL 19, database `notification` on shared RDS (Multi-AZ, PgBouncer transaction pooling) | `notifications` + `notification_deliveries` with `FORCE ROW LEVEL SECURITY`; GUC `app.tenant_id` bound transaction-locally |
| **Cache** | Valkey (Redis-compatible) via `go-redis/v9` | Advisory-only (CACHE-2/9) — a miss or outage falls through to Postgres, never a hard failure |
| **Events (outbound)** | AWS SNS + transactional outbox (`platform-events`) | Two topics via `RoutingPublisher`: `notification.events` (3 event types) and `notification-dispatch` (4 event types) |
| **Events (inbound)** | AWS SQS, 9 queues | Each with its own `-dlq`; Glue header stripped by `events.GlueDecodeCodec`, payload validated against the embedded consumed schema, permanent rejects sent straight to the DLQ |
| **Schema registry** | AWS Glue, two registries (SCHEMA-7) | `notification-events`, `notification-dispatch`; governed by `platform-schemagov`. Version UUIDs resolved once at startup by definition — no per-event Glue call |

### Shared library dependencies

| Library | Version | Purpose |
|---|---|---|
| `platform-gincommon/v2` | v2.12.0+ | Metrics (`gincommon.New*Vec`), OTel tracing, Zap logging — **no HTTP server** |
| `platform-events/v2` | v2.5.0+ | Transactional outbox (ordered enqueue), SQS consumer with DLQ forwarding, inbox (`processed_events` dedup), Glue decode codec |
| `platform-pgcommon/v2` | v2.2.1+ | pgx/v5 pool, RLS GUC injection, per-transaction statement timeouts, SQLSTATE error helpers |

---

## Make commands

```bash
make setup              # Copy .env-example → .env; install .githooks/pre-commit + pre-push
make tidy               # go mod tidy
make fmt                # go fmt ./...
make fmt-check          # Verify gofmt formatting without modifying files (mirrors CI)
make vet                # go vet ./...
make lint               # golangci-lint (via go tool)
make arch-lint          # go-arch-lint against .go-arch-lint.yml
make metrics-lint       # platform-gincommon metricslint on a real /metrics scrape
make metrics-inventory  # Regenerate docs/observability/metric-registry.md
make mod-verify         # go mod verify
make vuln-check         # govulncheck ./internal/...
make test               # Unit + postgres + integration tests (requires Docker)
make test-ci            # Unit + postgres + integration with -race + coverage (CI)
make test-unit          # Unit tests only (no Docker required)
make test-postgres      # Postgres + RLS integration tests (testcontainers-go)
make test-integration   # Cross-layer integration tests (SNS/SQS/Glue via floci)
make test-smoke         # CI-only: image size ≤ 100 MB + startup gate
make race               # All tests with -race flag
make build              # Compile bin/notification-router
make cover              # Coverage HTML report (./internal/...)
make cover-func         # Coverage summary by function
make ci                 # tidy + fmt-check + vet + lint + arch-lint + test-ci + build
make trivy              # Build the image and Trivy-scan it like CI (pre-push hook)
make godoc              # Serve local godoc/pkgsite at http://localhost:8080
make pin-base-images    # Fetch + pin SHA digests for Dockerfile base images
make schema-verify      # Pre-deploy check: every produced schema AVAILABLE in both Glue registries
make schema-register    # Register event schemas to both Glue registries (requires AWS)
make schema-extract     # Derive internal/adapter/outbound/eventbus/schemas/*.json from api/asyncapi.yaml
make schema-validate    # Validate AsyncAPI + event schemas (no AWS needed)
make schema-prune       # Dry-run: list orphaned Glue schemas across both registries
make docker-up          # Start PostgreSQL + PgBouncer + Valkey + floci + floci-ui (http://localhost:4500)
make docker-down        # Stop containers
make clean              # Remove bin/ and coverage files
```

To run a single test:
```bash
go test ./test/unit/... -run TestRouterService_IAMAuth_PasswordReset_HappyPath -v
go test ./test/postgres/... -tags=integration -run TestRLS_RouterService_NoCrossTenantLeak -v
go test ./test/integration/... -tags=integration -run TestWire_AllConsumers_UnknownEventType -v
```

---

## Local development

### Prerequisites

- Go 1.26.12+
- Docker (Postgres, PgBouncer, Valkey, floci — `make docker-up`)
- `GOPRIVATE=github.com/BCBP-SOLUTIONS-FZC-LLC/*` (`GONOSUMDB` too) and an SSH key registered with the BCBP org

### Setup

```bash
git clone https://github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router
cd notification-router
make setup       # copies .env-example → .env; installs .githooks/pre-commit + pre-push
make tidy        # go mod tidy
make docker-up   # start PostgreSQL + PgBouncer + Valkey + floci + floci-ui
make build       # compile bin/notification-router
```

`make setup` installs `.githooks/pre-commit` (tidy + fmt-check + lint) and `.githooks/pre-push` (Trivy scan). Run `make install-hooks` any time the hooks change.

Host ports for the local stack: PgBouncer `5533`, direct Postgres `5534`, Valkey `6380`, floci `4566`, floci-ui `4500`.

### Common commands

| Command | Description |
|---|---|
| `make setup` | Copy `.env-example` → `.env` (if absent) and install `.githooks/pre-commit` + `pre-push` hooks |
| `make install-hooks` | (Re)install `.githooks/pre-commit` and `.githooks/pre-push` into `.git/hooks` |
| `make tidy` / `make fmt` / `make fmt-check` / `make vet` | Go basics; `fmt-check` mirrors CI, does not modify files |
| `make lint` | `golangci-lint` via `go tool` — default build plus every test build tag (`integration`) |
| `make arch-lint` | `go-arch-lint` against `.go-arch-lint.yml` (the same script CI runs) |
| `make metrics-inventory` | Regenerate `docs/observability/metric-registry.md` from the pinned registry and a real scrape |
| `make metrics-lint` | platform-gincommon's `metricslint` on a real `/metrics` scrape plus the alert/runbook references |
| `make mod-verify` | `go mod verify` |
| `make vuln-check` | `govulncheck ./internal/...` |
| `make trivy` | Build the image and Trivy-scan it like CI (CRITICAL/HIGH/UNKNOWN, fixed only); the pre-push hook runs it; skip once with `SKIP_TRIVY=1 git push` |
| `make test` | Unit + postgres + integration in parallel (Docker required) |
| `make test-ci` | Same, with `-race` + merged coverage (used in CI) |
| `make test-unit` | Unit tests only, no Docker |
| `make test-postgres` | Postgres + RLS integration (testcontainers-go); each test calls `t.Parallel()`, capped at `TEST_POSTGRES_PARALLEL` (default 4) |
| `make test-integration` | Cross-layer wire tests (SNS/SQS/Glue via floci, testcontainers) |
| `make test-smoke` | CI-only Docker image gate — size ≤ 100 MB + startup check; not a functional test |
| `make race` | All three suites with `-race`, no coverage merge |
| `make build` | Compile `bin/notification-router` and verify library packages compile |
| `make cover` / `make cover-func` | Coverage HTML report / per-function summary |
| `make ci` | `tidy` + `fmt-check` + `vet` + `lint` + `arch-lint` + `test-ci` + `build` |
| `make docker-up` / `make docker-down` | Start/stop PostgreSQL + PgBouncer + Valkey + floci + floci-ui |
| `make schema-verify` | Pre-deploy check: every produced schema's definition is registered and `AVAILABLE` in its Glue registry |
| `make pin-base-images` | Re-pin the Dockerfile base-image SHA digests (and `.docker-digests`) |
| `make clean` | Remove `bin/` artefacts and coverage files |

---

## Testing domain events locally

Every consumed SQS event runs through the inbound pipeline and, if processed, produces domain events through the **transactional outbox → SNS** pipeline.

### How the pipeline works

```
SQS intake queue (floci)
    │
    ▼
sqspipeline: routeRejectsToDLQ → OTel span → schema validation
    │
    ▼
consumer.Handle → processOnce → RouterService.ProcessEvent
    │
    ▼
inbox.ProcessOnce (BEGIN; SET LOCAL app.tenant_id; INSERT processed_events)
    │
    ▼
process(): GetTenantSettings → TENANT-GATE-1 → resolveRecipients → writeRecipient loop
    │
    ▼
INSERT notifications + notification_deliveries + outbox_events (ATOMIC-1)
    │  COMMIT
    ▼
Incr notif:unread (Valkey, fail-open)
    │
    ▼
outbox runner → RoutingPublisher → SNS: notification.events / notification-dispatch  (floci)
```

### Step 1 — Start infrastructure

```bash
make docker-up
```

`scripts/init-floci.sh` runs automatically and provisions: 2 SNS topics, 9 intake queues + 9 DLQs, 9 subscriptions, 2 Glue registries, all 7 produced schemas. The floci healthcheck waits for `NotificationCreated` (one of the last schemas registered) before unblocking the `app:` service's `depends_on` gate.

### Step 2 — Verify SNS/SQS/Glue resources

```bash
docker compose exec floci aws --region ap-south-1 sns list-topics
docker compose exec floci aws --region ap-south-1 sqs list-queues
docker compose exec floci aws --region ap-south-1 glue list-schemas --registry-id RegistryName=notification-events
```

### Step 2b — Browse resources in the browser (floci-ui)

`make docker-up` also starts **floci-ui** at **http://localhost:4500**:

1. Open **http://localhost:4500** → sidebar → **Integration → SQS**. You'll see all 18 queues (9 intake + 9 DLQs) `init-floci.sh` provisioned, each with a **Messages** column.
2. Inject an event directly to test the pipeline without a producer:
   ```bash
   docker compose exec floci aws --region ap-south-1 sqs send-message \
     --queue-url http://floci:4566/000000000000/auth-notification-q \
     --message-body '{"specversion":"1.0","id":"test-1","type":"PasswordReset","source":"iam-auth","tenant_id":"00000000-0000-0000-0000-000000000001","data":{}}'
   ```
3. Refresh the SQS list. If the event passes schema validation and is processed, it disappears from the intake queue and a `NotificationCreated` event lands on `notification.events`.

### Step 2c — Read the outbox table directly

Fastest during dev — shows the plain-JSON payload before Glue encoding is applied at publish time:

```bash
docker compose exec postgres psql -U notification_router -d notification -c \
  "SELECT event_type, jsonb_pretty(payload::jsonb) FROM outbox_events ORDER BY created_at DESC LIMIT 5;"
```

### Troubleshooting events

| Symptom | Likely cause | Fix |
|---|---|---|
| `outbox_events` row never gets `published_at` set | Topic ARN mismatch or outbox runner not started | Re-check `.env`'s `SNS_NOTIFICATION_EVENTS_TOPIC_ARN` against `aws --region ap-south-1 sns list-topics` |
| `outbox_events` empty after an injected event | Validation failed; event went to DLQ | Check floci-ui's DLQ queue `auth-notification-q-dlq` for the message |
| Event reappears after `receive-message` | Normal — SQS visibility timeout, not deletion | Use `delete-message` or let the consumer ack it |
| `make build` panics with `resolve glue schema ... by definition` | This build's schema isn't registered in the Glue registry | `make docker-down && make docker-up` to re-run `init-floci.sh`, or unset `GLUE_REGISTRY_*_NAME` for plain JSON |
| An event lands in `*-notification-q-dlq` immediately | Permanent reject — check its `DLQReason` attribute (`schema_violation` = payload fails the embedded consumed schema) | Fix the payload or `api/asyncapi.yaml`; see `docs/runbook-schema-registry.md` |

---

## Testing

### Canonical tests (do not break)

- **`test/postgres/rls_test.go::TestRLS_RouterService_NoCrossTenantLeak`** — no cross-tenant GUC leak under a pooled PgBouncer connection (RLS-6). CI additionally greps for any non-`LOCAL` `SET app.tenant_id` as a forbidden pattern.
- **`test/postgres/inbox_repository_test.go::TestIDEMP_ConcurrentRace`** — two goroutines race to claim the same event; exactly one must win (DEDUP-1).
- **`test/postgres/notification_repository_test.go::TestNotifRepo_InsertOrCollapse_HappyPath`** — InsertOrCollapse inserts the first row; a replay hits `ON CONFLICT DO NOTHING` (IDEMP-1).
- **`test/integration/wire_test.go::TestWire_AllConsumers_UnknownEventType_AckedWithDedup`** — all 9 consumer queues ack unknown event types and write `processed_events` (DEDUP-1).
- **`test/integration/wire_test.go::TestWire_AuthConsumer_PasswordReset_AtomicWrites`** — the full `consumer.Handle → service → DB` pipeline in one transaction (ATOMIC-1).

### Coverage

`.github/scripts/coverage-gate.sh` reads `go tool cover -func=coverage.out`'s total and fails below `COVERAGE_THRESHOLD` (default **97%**, not overridden in this repo's `validate-test.yml`). Coverage is measured over `./internal/...` and `./pkg/...` (`COVER_PKG_LIST` in the Makefile), merged across the unit/postgres/integration suites via `scripts/merge_coverage.py` (max-count strategy).

---

## Data model reference

Database `notification` on shared RDS PostgreSQL (Multi-AZ, PgBouncer transaction pooling). Key tables written by this service:

| Table | Description |
|---|---|
| `notifications` | One row per recipient per event — the in-app inbox entry. Partitioned by `created_at`. Deterministic PK `UUIDv5(source_event_id, user_id, type_code)` (IDEMP-1). |
| `notification_deliveries` | One row per external channel per notification. Deterministic PK `UUIDv5(notification_id, channel, target_ref)` (IDEMP-2). Partitioned by `notification_created_at`. |
| `outbox_events` | Transactional outbox managed by `platform-events/v2`. Written by this service's `RouterService`; relayed by this service's outbox runner. |
| `processed_events` | Consumer dedup ledger `(event_id, consumer)`. Written by the inbox claim, same transaction as the projection. |

Also reads (never writes): `tenant_notification_settings`, `email_suppressions`, `push_devices`, `chat_integrations`, `chat_user_links`.

Full table catalogue, invariant list (RLS-1..6, DEDUP-1..4, IDEMP-1..2, ATOMIC-1, OUTBOX-1..2, COLLAPSE-1..2, HOLD-1..2), and Valkey key catalogue in [`.claude/database-schema.md`](.claude/database-schema.md).

---

## Environment variables

| Variable | Default | Purpose |
|---|---|---|
| `APP_NAME` / `APP_ENV` | `notification-router` / `dev` | Service identity; `APP_ENV` ∈ `local\|dev\|test\|staging\|prod` only |
| `OBSERVABILITY_DOMAIN` | `notifications` | Observability Standard `domain` const label |
| `BUILD_VERSION` | ldflags `buildVersion` | Overrides the build version on `platform_build_info` and traces; Helm sets it to the image tag |
| `METRICS_PORT` | `9090` | Dedicated `/metrics` listener — no HTTP API port |
| `DATABASE_URL` or `PG_HOST`/`PG_PORT`/`PG_USER`/`PG_PASSWORD`/`PG_DBNAME`/`PG_SSLMODE` | — | App pool DSN — required one way or the other |
| `PG_MAX_CONNS` / `PG_MIN_CONNS` | `20` / `0` | Pool sizing |
| `PG_BOUNCER_MODE` | `true` (dev) | Transaction-scoped GUC injection when behind PgBouncer |
| `PG_STATEMENT_TIMEOUT` | `5000` (ms) | Applied per transaction; released server-side regardless of client |
| `RUN_MIGRATIONS` | `true` (dev) | Always `false` in Kubernetes — `notification-api`'s Helm hook runs `notification-common` migrations |
| `SYSTEM_DATABASE_URL` | — | BYPASSRLS pool for the migrate job only; never used by the router binary |
| `VALKEY_URL` | `redis://localhost:6379/0` | Advisory cache; `rediss://` required outside dev |
| `SQS_AUTH_NOTIFICATION_QUEUE_URL` through `SQS_LLM_NOTIFICATION_QUEUE_URL` | — | **Required outside dev.** The 9 intake queue URLs |
| `SNS_NOTIFICATION_EVENTS_TOPIC_ARN` / `SNS_NOTIFICATION_DISPATCH_TOPIC_ARN` | — | **Required outside dev.** The two `RoutingPublisher` topic ARNs |
| `GLUE_REGISTRY_NOTIFICATION_EVENTS_NAME` / `GLUE_REGISTRY_NOTIFICATION_DISPATCH_NAME` | — | Unset → `NoopCodec` (plain JSON) |
| `AWS_REGION` / `AWS_ENDPOINT_URL` / `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` | `ap-south-1` / — | floci override in dev; IRSA in production |
| `OUTBOX_POLL_INTERVAL` / `OUTBOX_BATCH_SIZE` / `OUTBOX_MAX_ATTEMPTS` / `OUTBOX_DRAIN_TIMEOUT` / `OUTBOX_PUBLISH_CONCURRENCY` / `OUTBOX_PUBLISH_TIMEOUT` / `OUTBOX_STARTUP_JITTER` | `500ms` / `50` / `5` / `30s` / `4` / `10s` / `2s` | Outbox runner tunables |
| `IAM_ORG_MEMBERSHIP_BASE_URL` / `IAM_ORG_MEMBERSHIP_TIMEOUT_MS` | — / `3000` | IAM I-9/I-17/I-21 — fail-open |
| `USER_PROFILE_BASE_URL` / `USER_PROFILE_TIMEOUT_MS` | — / `3000` | User Profile batch contact/prefs — fail-open |
| `BILLING_BASE_URL` / `BILLING_TIMEOUT_MS` | — / `3000` | Billing B-I2 billing contact — fail-open |
| `TENDER_BASE_URL` / `TENDER_TIMEOUT_MS` | — / `3000` | Tender notification-context — fail-open |
| `KMS_NOTIFICATION_KEY_ARN` | — | KMS key for encrypting `target_address_enc` (billing contact delivery) |
| `COLLAPSE_WINDOW_SECONDS` | `300` | COLLAPSE-1 window for unread notification collapse |
| `CASCADE_HOLD_TTL_SECONDS` | `120` | HOLD-2 TTL for the cascade-hold Valkey marker |
| `OTEL_EXPORTER_OTLP_ENDPOINT` / `OTEL_TRACES_SAMPLER_RATIO` | collector (Helm) / `1.0` (dev) | OTLP/gRPC trace export; `0.1` in production |
| `LOG_LEVEL` / `LOG_SAMPLING` | `info` (Helm) / `debug` (dev); `false` | platform-gincommon logger level and zap sampling |

---

## Security

| Topic | Guidance |
|---|---|
| **Three-layer isolation** | RLS (`FORCE ROW LEVEL SECURITY` + `REVOKE ALL FROM PUBLIC` + `tenant_isolation` policy on `app.tenant_id`) is the DB-level floor; a body-supplied `tenant_id` is never trusted for authorization; each SQS event's `tenant_id` comes from the envelope (gateway-stamped), not the payload `data` block |
| **RLS-6** | `app.tenant_id` is set transaction-locally (`SET LOCAL`) on every pool checkout so a pooled PgBouncer connection can never leak a GUC value to the next client — CI greps for any non-`LOCAL` `SET` as a forbidden pattern |
| **No cross-tenant admin** | Requires the `BYPASSRLS` role `notification_migrator` — never the app role; `notification_router` is actively stripped of `BYPASSRLS` if ever found set |
| **No Keycloak or admin credential** | This service never calls any Keycloak Admin API — all auth-event processing is read-only consumption from IAM's already-committed events |
| **DLQ-first reject** | Schema-invalid or permanently-rejected messages go straight to the DLQ on first delivery (not retried); transient errors retry up to `SQS_MAX_RECEIVE_COUNT` (default 4, one below the RedrivePolicy's 5) |
| **Fail-open outbound** | All 4 HTTP outbound clients (IAM, User Profile, Billing, Tender) fail open — an upstream outage degrades notification content, never fails the commit or causes data loss |

---

## Observability

**SLOs.** The notification write path is not a synchronous user-facing request, so there is no latency SLO; instead:
- **DLQ rate** ≤ 0.1% of processed messages (alert: `NotificationRouterDLQBacklog`).
- **Outbox relay lag** ≤ 30 s p99 (`platform_outbox_*` metrics; alert: `NotificationRouterOutboxStalled`).
- **Consumer availability** 99.9% uptime across all 9 queues (alert: `NotificationRouterConsumerStopped`).

### Metrics

Per the Platform Observability Standard's three-tier hierarchy (`internal/adapter/outbound/metrics/business.go`), with `domain`/`service`/`environment` injected centrally in `metrics.Register(environment)`:

- **Tier 1 — `platform_*`** (concept common across domains; carries `domain="notifications"` + `service` + `environment`): `platform_messages_received_total` / `platform_messages_processed_total` / `platform_messages_failed_total` (`{queue,event_type}`), `platform_duplicate_messages_total{queue,event_type}` (IDEMP-4, inbox), `platform_dlq_messages_total{operation,event_type,reason}`, `platform_outbox_*` (outbox runner liveness/lag).
- **Tier 3 — `notifications_notification_router_*`** (unique to this service; built with `gincommon.NewCounterVec/NewHistogramVec`, which validate the name): `processed_events_duplicates_total{consumer}`, `consumed_event_rejected_total{event_type,reason}`, `notifications_written_total{type_code,urgency}`, `deliveries_written_total{channel,status}`, `cache_errors_total{operation}`.

The full generated inventory is [`docs/observability/metric-registry.md`](docs/observability/metric-registry.md) (`make metrics-inventory`; commit it with any metric change). `/metrics` is served by `gincommon.MetricsHandler()` on `METRICS_PORT` (9090). CI runs `make metrics-lint` on every PR.

### Alerts and dashboards

Alert rules live in `deploy/monitoring/app-alerts.yml` (8 alerts), `slo-rules.yml` (SLO recording rules: availability, DLQ rate, multi-window burn-rate), and `schema-registry-alerts.yml`. The Helm `deploy/helm/templates/prometheusrule.yaml` loads them. Per-alert runbooks: [`docs/observability/runbooks.md`](docs/observability/runbooks.md).

### Tracing and logs

`gincommon.InitTracingWithConfig` (service name, build version, `domain="notifications"` and the resolved environment), exporting to `OTEL_EXPORTER_OTLP_ENDPOINT`. Structured Zap logs never carry a credential, password, or secret — only identifiers (`tenant_id`, `user_id`, `event_type`, `notification_id`).

---

## Deployment

### Container image — single binary

| Binary | Path in image | Purpose |
|---|---|---|
| `notification-router` | `/router` | Single binary (`cmd/router`) — the image's `ENTRYPOINT`. Runs 9 SQS consumers, the outbox runner, and the metrics mux. No HTTP server, no REST routes, no migration logic. |

Three-stage `Dockerfile`, every base image pinned to a SHA digest in `.docker-digests`: a `golang:1.26.12-alpine` builder; a `debian:bookworm-slim` `certs` stage; and the `gcr.io/distroless/static-debian12:nonroot` runtime (no shell, non-root UID 65532). `EXPOSE 9090` only. `api/asyncapi.yaml` compiled in via `//go:embed asyncapi.yaml`.

### Helm chart

`deploy/helm/` renders one `Deployment` and one `CronJob`:

- **Deployment:** HPA `minReplicas: 2` / `maxReplicas: 8`, CPU 70% / memory 75%. PDB `minAvailable: 1`. `terminationGracePeriodSeconds: 75` — SQS consumers drain → outbox drains → pool closes.
- **`processed-events-prune` CronJob** (`0 4 * * *` daily): prunes `processed_events` rows past 8-day retention (PE-1 — deliberately longer than SQS's 7-day message lifetime).

The Deployment always sets `RUN_MIGRATIONS=false`. Schema migrations are owned by `notification-common` and run by `notification-api`'s Helm hook.

### Building the service image

```bash
docker build -t notification-router:local --secret id=go_private_token,src=<(echo "$GO_PRIVATE_TOKEN") .
```

---

## CI

Nine workflow files:

- **`ci.yml`** — orchestrator. Runs `validate-test.yml` and `validate-quality.yml` in parallel with `build-image` (Hadolint → Buildx cached build → Trivy CVE scan → smoke tests). On push to `main`: builds+pushes to GHCR with provenance+SBOM.
- **`validate-test.yml`** (reusable) — `make test-ci` (unit + postgres/RLS + integration, `-race`, merged coverage) → 97% coverage gate → `go-arch-lint` → event-schema sync check (`schema-gov extract --check`).
- **`validate-quality.yml`** (reusable) — RLS-6 non-`LOCAL` `SET app.tenant_id` grep → metric naming checks → `check-forbidden-events-bypass.sh` → `check-outbox-access.sh` → `gofmt` → `go mod tidy` drift → `go vet` → `golangci-lint` (`forbidigo` banning raw `pgxpool`/`pgx.Connect`/`sql.Open`) → `govulncheck` → Dockerfile base-image digest check.
- **`changelog-check.yml`** — fails a PR touching `internal/`, `api/`, `deploy/`, or `cmd/` without a `CHANGELOG.md` update.
- **`release.yml`** — tag-triggered pipeline: re-validate → build binary → docker (CVE scan + SBOM + Cosign sign) → GitHub Release.
- **`schema-registry.yml`** — registers produced schemas to both Glue registries: PR read-only validate+diff, push-to-`main` full validate→diff→register→changelog.
- **`schema-prune.yml`** — monthly dry-run orphan report.
- **`schema-health-quarterly.yml`** — quarterly lifecycle-annotation lint + Glue version-accumulation scan.
- **`freeze-watchdog.yml`** — daily cron alerting when a schema-registry `SCHEMA_FREEZE` has been active too long.

**Required GitHub Actions repository secret: `GO_PRIVATE_TOKEN`** — every workflow that runs `go mod download` needs it.

---

## Docker

### What the bundled `docker-compose.yml` starts

| Container | Image | Host port(s) | Purpose |
|---|---|---|---|
| `app` | built from local `Dockerfile` | `9090` | This service itself (metrics only — no HTTP API port) |
| `postgres` | `postgres:19-alpine` | `5534 → 5432` | Primary store |
| `pgbouncer` | `edoburu/pgbouncer:v1.26.1-p0` | `5533 → 5432` | Transaction-pooling proxy |
| `redis` | `valkey/valkey:9.2.1-alpine` | `6380 → 6379` | Advisory cache (named `redis` for `VALKEY_URL=redis://redis:6379` compatibility) |
| `floci` | `floci/floci:2.6.0-compat` | `4566 → 4566` | SNS/SQS/Glue Schema Registry (all features free/always-on; no Pro tier needed) |
| `floci-ui` | `floci/floci-ui:0.10.0` | `4500 → 4500` | Web console for `floci` — http://localhost:4500 |

`make docker-up` only starts `postgres`/`pgbouncer`/`redis`/`floci`/`floci-ui` — not `app` — so local dev can run the binary directly for fast rebuilds.

### Health and readiness

This service has no HTTP server; liveness/readiness are probed at the **metrics port**:

| Probe | Implementation | Checks |
|---|---|---|
| `/healthz` | `200 {"status":"ok"}` / `503 {"status":"degraded"}` | Liveness: checks `pool.Health()` (Postgres) + `cache.Health()` (Valkey). Valkey failure reports `"degraded"` but does not return 503; Postgres failure does. |
| `/metrics` | Prometheus scrape endpoint | `gincommon.MetricsHandler()` — exposes all Tier-1/3 metrics. |

Both endpoints are served on `METRICS_PORT` (default 9090). Kubernetes `startupProbe` / `livenessProbe` target `/healthz`; `readinessProbe` also targets `/healthz`. Valkey outage keeps the pod in rotation (reported as `"valkey":"degraded"`).

---

## Cross-service dependencies

### 1. Synchronous outbound calls (this service → other services)

All 4 outbound HTTP dependencies fail open — an upstream outage degrades notification content but never fails the commit or causes data loss.

| Operation | Dependency | Adapter package | Posture | On failure |
|---|---|---|---|---|
| Recipient resolution (role/dept expansion) | IAM Org/M (I-9, I-17, I-21) | `outbound/iamorgm/` | fail-open | Degraded recipients; event still written |
| Contact/prefs resolution (email/push channel) | User Profile (batch endpoint) | `outbound/userprofile/` | fail-open | Delivery row omitted for that channel |
| Billing contact resolution (billing event types) | Billing (B-I2) | `outbound/billing/` | fail-open | Billing contact delivery skipped |
| Tender notification context | Tender (notification-context) | `outbound/tender/` | fail-open | Context fields empty; notification written with partial payload |
| Schema prefetch at startup | Glue Schema Registry (GlueCodec) | `eventbus/glue_codec.go` | **fail-closed** | Binary exits on startup if any produced schema is not `AVAILABLE` |

### 2. Inbound callers (other services → this service)

This service has no HTTP server. The only "inbound" surface is the 9 SQS intake queues:

| Queue | Producer | Key event types |
|---|---|---|
| `auth-notification-q` | IAM Auth | `PasswordReset`, `MFAEnrolled`, `MFAReset`, `AccountLockedOut` |
| `membership-notification-q` | IAM Org/M | `DepartmentMembership*`, `TenantRole*`, `MembershipRevoked`, `MFAReset` (admin), `UserProvisioned`, `TenantMembershipsPurged` |
| `tenant-notification-q` | Realm Provisioner | `TenantCreated` (cache-warm), `TrialStarted`, `TrialExpired`, `TenantSuspended`, `TenantReactivated`, `TenantConverted`, `DirectPaidSignup`, `TenantSettingChanged` |
| `user-notification-q` | User Profile | `UserUpdated`, `UserProvisioned`, `UserDeleted`, `UserStatusChanged` |
| `delegation-notification-q` | Delegation | `DelegationStarted`, `DelegationEnded`, `DelegationReviewRequested`, `DelegationEscalationRequested` |
| `wf-workflow-notification-q` | Workflow | `WorkflowTaskCreated/Reassigned/SlaWarning/SlaBreached/Deferred`, `WorkflowInstanceFinished` |
| `tender-notification-q` | Tender | 18 event types: `TenderReceived/Won/Lost/DeadlineApproaching/DeadlineMoved/AddendumReceived/AccessGranted/DecisionRecorded/SubmissionIssued/SubmissionResponseReceived/ClarificationIssued/ClarificationAnswered/RevisionStarted/GrantRequired/StageStartFailed/StageTriggerMet/RecommendationReady/TenantExportReady` |
| `billing-notification-q` | Billing + Usage | `TenantPaymentPastDue/SubscriptionCancelled/Reactivated/PlanChanged/SeatsChanged`, `TenantQuotaWarning/Exceeded/Restored` |
| `llm-notification-q` | LLM | `OutlineReady`, `GenerationCompleted`, `GenerationFailed`, `GenerationSuspended`, `ArtefactRegenerated` |

### 3. Async event dependencies (this service → other services)

This service produces to two SNS topics via the outbox relay:

| Event | Topic | Downstream consumer |
|---|---|---|
| `NotificationCreated` | `notification.events` | `notification-api` (inbox read), `notification-jobs` (cascade-hold release), AuthZ Enrichment (unreachable counter) |
| `NotificationRead` | `notification.events` | `notification-api` |
| `NotificationDeliveryFailed` | `notification.events` | `notification-api` |
| `EmailDeliveryRequested` | `notification-dispatch` | `notification-dispatcher` |
| `PushDeliveryRequested` | `notification-dispatch` | `notification-dispatcher` |
| `SlackDeliveryRequested` | `notification-dispatch` | `notification-dispatcher` |
| `TeamsDeliveryRequested` | `notification-dispatch` | `notification-dispatcher` |

**Subscribing to events:** see `api/asyncapi.yaml` and the **Consumer conformance checklist** in [ARCHITECTURE.md](ARCHITECTURE.md#consumer-conformance-checklist). Key points: strip the 18-byte Glue header when `GLUE_REGISTRY_*_NAME` is set; handle unknown `event_type` gracefully (log + skip); record the envelope `id` for idempotency.

### 4. Infrastructure dependencies

| System | Role |
|---|---|
| **PostgreSQL** (`notification` DB, shared RDS Multi-AZ) | Primary store — `notifications` + `notification_deliveries` with `FORCE ROW LEVEL SECURITY`, PgBouncer transaction pooling |
| **Valkey** (Redis-compatible) | Advisory cache (`notif:*` key families, 60–300 s TTL) — a miss or outage falls through to Postgres, never a hard failure |
| **AWS SNS** | Two topics: `notification.events` (3 event types) and `notification-dispatch` (4 event types) |
| **AWS SQS** | 9 intake queues + 9 DLQs (`maxReceiveCount=5` RedrivePolicy) |
| **AWS Glue Schema Registry** | `notification-events` and `notification-dispatch` — version UUIDs resolved once at startup by definition (publish); consumers only strip the header |
| **AWS KMS** | One key (`KMS_NOTIFICATION_KEY_ARN`) — encrypts `target_address_enc` for billing contact delivery rows |

---

## Out of scope

| Concern | Where it lives |
|---|---|
| REST routes or HTTP ingress of any kind | notification-api |
| Schema migrations | notification-common (run by notification-api's Helm hook) |
| Template rendering | notification-dispatcher |
| Email, push, Slack, Teams delivery | notification-dispatcher |
| Channel credential management (push tokens, Slack workspace links, Teams webhooks) | notification-api |
| Cascade-hold release, quota enforcement | notification-jobs |
| Decrementing unread counters on mark-read | notification-api |
| Credentials, MFA enforcement, JWT issuance | Keycloak (via IAM services) |
| Global notification type catalog (`type_code`) | notification-common |

---

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for development setup, extending the service, testing requirements, and the PR checklist.

| Document | Description |
|---|---|
| [`.claude/CLAUDE.md`](.claude/CLAUDE.md) | Top-level guidance for Claude Code working in this repo |
| [`.claude/architecture.md`](.claude/architecture.md) | Clean Architecture directory tree, shared library integration, dep rules |
| [`.claude/database-schema.md`](.claude/database-schema.md) | Tables, enums, RLS/tenant/partition invariants, Valkey key catalogue |
| [`.claude/intake-queues-events.md`](.claude/intake-queues-events.md) | Full queue catalogue, event payloads, outbox events |
| [`.claude/request-flows.md`](.claude/request-flows.md) | Event processing flow, cascade-hold flow, outbox relay flow |
| [`.claude/operations.md`](.claude/operations.md) | Security, observability, configuration, CI/CD, dependency degradation matrix |
| [`ARCHITECTURE.md`](ARCHITECTURE.md) | Detailed architecture narrative with diagrams |
| [`docs/lld/lld-notification-router.md`](docs/lld/lld-notification-router.md) | Full LLD v0.1.0 — §16 open-question register, §17 error taxonomy |
| [`docs/observability/`](docs/observability/README.md) | Three-tier metric implementation, generated metric inventory, alert runbooks |
| [`docs/runbook-schema-registry.md`](docs/runbook-schema-registry.md) | Schema-governance operator runbook |
| [`docs/runbook-outbox-dead-letter.md`](docs/runbook-outbox-dead-letter.md) | Inspecting and reprocessing `outbox_dead_letters` |
| [`docs/runbook-rls-cross-tenant.md`](docs/runbook-rls-cross-tenant.md) | RLS cross-tenant violation runbook |
| [`docs/architecture/`](docs/architecture/README.md) | Standalone Mermaid diagrams |

---

## License / ownership

Internal BCBP-SOLUTIONS-FZC-LLC property. Not open source.
