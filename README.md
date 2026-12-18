# notification-router

The Notification Router — the **event-to-inbox projection engine** in the Notification subsystem. It consumes domain events from 8 SQS intake queues across IAM, Workflow, Tender, Commercial, and LLM domains; validates payloads, deduplicates, resolves recipients and preferences, applies tenant and urgency policy, and writes `notifications` and `notification_deliveries` rows plus outbox entries — all in one transaction per event. It also runs the domain-wide outbox relay, publishing `NotificationCreated` to `notification.events` and `<Channel>DeliveryRequested` to `notification-dispatch` for the four queued channels.

**Repository:** `github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router`
**Module:** Go 1.26 · private module · deployed as a single binary (`cmd/router`) — no HTTP server, no Gin
**Design:** Refines the Notification HLD (`Notification HLD v0.32`); LLD **v0.1.0** (`docs/lld/lld-notification-router.md`) — where LLD and HLD disagree, HLD is authoritative. This service has never been deployed; schema migrations are owned by `notification-common` and run as a Helm hook from `notification-api`.

---

## Mental model

| This service owns | It does NOT own |
|---|---|
| Consuming 8 SQS intake queues (`auth-notification-q`, `membership-notification-q`, `tenant-notification-q`, `user-notification-q`, `delegation-notification-q`, `wf-workflow-notification-q`, `tender-notification-q`, `billing-notification-q`, `llm-notification-q`) | REST routes or HTTP ingress of any kind |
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

## Make commands

```bash
make setup              # Copy .env-example → .env (run once before anything else)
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
make test-integration   # Cross-layer integration tests (SNS/SQS/Glue via floci, testcontainers)
make race               # All tests with -race flag
make build              # Compile bin/notification-router
make cover              # Coverage HTML report (./internal/...)
make cover-func         # Coverage summary by function
make ci                 # tidy + fmt-check + vet + lint + arch-lint + test-ci + build
make schema-verify      # Pre-deploy check: every consumed schema is registered + AVAILABLE in Glue
make docker-up          # Start PostgreSQL + PgBouncer + Valkey + floci + floci-ui (http://localhost:4500)
make docker-down        # Stop containers
make clean              # Remove bin/ and coverage files
```

To run a single test:
```bash
go test ./test/unit/... -run TestRouterService_IAMAuth_PasswordReset_HappyPath -v
go test ./test/postgres/... -run TestRLS_RouterService_NoCrossTenantLeak -v
```

**Testcontainers note:** Postgres, Valkey, and floci (SNS/SQS/Glue) integration tests spin up real containers via `testcontainers-go`. Docker must be running. Pass `-short` to skip integration tests without Docker.

---

## Data model reference

Database `notification` on shared RDS PostgreSQL (Multi-AZ, PgBouncer transaction pooling). Key tables written by this service:

| Table | Description |
|---|---|
| `notifications` | One row per recipient per event — the in-app inbox entry. Partitioned by `created_at`. Deterministic PK `UUIDv5(source_event_id, user_id, type_code)`. |
| `notification_deliveries` | One row per external channel per notification. Deterministic PK `UUIDv5(notification_id, channel, target_ref)`. Partitioned by `notification_created_at`. |
| `outbox_events` | Transactional outbox managed by `platform-events/v2`. Written by this service's `RouterService`; relayed by this service's outbox runner. |
| `processed_events` | Consumer dedup ledger `(event_id, consumer)`. Written by the inbox claim, same transaction as the projection. |

Also reads (never writes): `tenant_notification_settings`, `email_suppressions`, `push_devices`, `chat_integrations`, `chat_user_links`.

Full table catalogue, invariant list (RLS-1..6, DEDUP-1..4, IDEMP-1..2, ATOMIC-1, OUTBOX-1..2, COLLAPSE-1..2, HOLD-1..2), and Valkey key catalogue in [`.claude/database-schema.md`](.claude/database-schema.md).

---

## Architecture reference

Clean Architecture — dependencies point inward; `core/domain` imports nothing external; `cmd/router/main.go` is the single composition root. Full directory tree and dependency rules in [`.claude/architecture.md`](.claude/architecture.md) and [`ARCHITECTURE.md`](ARCHITECTURE.md).

Full LLD (`docs/lld/lld-notification-router.md`) — the authoritative numbered-section design document covering all 20+ aspects of the service.

Observability docs in [`docs/observability/`](docs/observability/README.md): three-tier metric implementation, generated metric inventory, and per-alert runbooks.
