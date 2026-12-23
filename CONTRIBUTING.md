# Contributing

This is an internal Notification microservice for the XpertPMS platform. This guide covers development setup, how to extend the service, test requirements, and the PR process for `notification-router`.

## Prerequisites

- Go 1.26.12+ (matches `go.mod`)
- Docker (required for PostgreSQL + PgBouncer + Valkey + floci integration tests via `testcontainers-go`)
- `golangci-lint` is managed as a Go tool (`go tool golangci-lint`) — no separate install needed
- `GOPRIVATE=github.com/BCBP-SOLUTIONS-FZC-LLC/*` (private module access; also `GONOSUMDB` for the same prefix)
- SSH key registered with the BCBP org so `go mod download` can fetch `platform-events`, `platform-gincommon`, `platform-pgcommon`

## Development setup

```bash
git clone https://github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router
cd notification-router
make setup      # copies .env-example → .env
make tidy       # go mod tidy
make docker-up  # start PostgreSQL + PgBouncer + Valkey + floci (SNS/SQS/Glue, always free)
make lint       # verify linter passes
make test       # run all tests (requires Docker)
make build      # compile bin/notification-router
```

To run only unit tests (no Docker required):

```bash
make test-unit
```

Install the git pre-commit hook:

```bash
git config core.hooksPath .githooks
```

The `.githooks/pre-commit` hook runs `make tidy`, `fmt-check`, and `lint` before every commit. `.githooks/pre-push` runs a Trivy CVE scan on the built image.

Host ports for the local stack: PgBouncer `5533`, direct Postgres `5534`, Valkey `6380`, floci `4566`. Container-internal ports remain unchanged.

## Project layout

```
cmd/
  router/           ← Composition root — wiring, pool setup, 9 SQS consumers,
                       outbox runner, metrics mux, graceful shutdown.
                       Single binary (no cmd/reconciler, no cmd/migrate).
internal/
  core/domain/      ← Entities, value objects, DomainError catalogue
                       (ErrDedup, ErrNoRule, ErrTenantGate, ErrUserGate, ErrDeferMarked)
  core/port/        ← Interfaces required by the core (Inbox, TxRunner,
                       EventPublisher, NotificationRepository, DeliveryRepository,
                       SettingsRepository, SuppressionRepository, TargetResolver,
                       Cache, IAMOrgMClient, UserProfileClient, BillingClient,
                       TenderClient, Logger)
  core/service/     ← RouterService — main processing loop
  adapter/inbound/
    sqspipeline/    ← SQS consumer infrastructure (DLQ routing, schema validation,
                       OTel consumer spans, platform-events GlueDecodeCodec)
    consumer/       ← 9 consumer files (one per intake queue), dedup.go,
                       known_sources.go
  adapter/outbound/
    postgres/       ← Repository implementations + TxRunner + db.go
    valkey/         ← Cache adapter (go-redis/v9) — advisory-only
    eventbus/       ← RoutingPublisher + ValidatingCodec + Publisher
                       schemas/*.json embedded via //go:embed
    httpx/          ← OTel-instrumented HTTP transport for outbound peer calls
    metrics/        ← Tier-3 notifications_notification_router_* counters
pkg/requestctx/    ← WithTenant → pgcommon.WithGUCSet (RLS-6 binding)
api/asyncapi.yaml  ← AsyncAPI 3.0 — 2 produced topics, 9 consumed queues
test/              ← All tests live here, not beside production code
```

**Dependency rule:** `domain` ← `port` ← `service` ← `adapter` ← `cmd`. Nothing in `core/` may import `adapter/` (except `core/service` → `adapter/outbound/metrics`). Enforced in CI by `go-arch-lint` (config in `.go-arch-lint.yml`).

For full layout details see [`.claude/architecture.md`](.claude/architecture.md) and [ARCHITECTURE.md](ARCHITECTURE.md).

## Extending the service

### Adding a new notification type

1. Register the new `type_code` in `notification-common`'s catalog table first (migration owned by notification-common, run by notification-api Helm hook).
2. Add the event type to the appropriate consumer file in `internal/adapter/inbound/consumer/`.
3. Add the event payload struct in `internal/core/domain/event.go`.
4. Update `internal/adapter/outbound/eventbus/schemas/` with the new consumed schema JSON.
5. Add a unit test in `test/unit/consumer_test.go` covering the happy path, `no_rule` outcome, and `dedup_skip`.
6. Update `.claude/intake-queues-events.md` with the new event type and its payload fields.
7. Update `CHANGELOG.md`.

### Adding a new outbound dependency

1. Define a `port.<Name>Client` interface in `internal/core/port/outbound_clients.go`.
2. Implement in `internal/adapter/outbound/<name>/http_client.go` using `httpx.NewClient(timeout)`.
3. Wire in `cmd/router/main.go`.
4. Document in `.claude/operations.md` (dependency degradation matrix: fail-open or fail-closed). All outbound dependencies in this service **fail open**.
5. Add the timeout env var to `.env-example`.
6. Add compile-time interface guard: `var _ port.<Name>Client = (*<Name>Client)(nil)`.

### Adding a new outbound event type

1. Add the event type constant and payload struct to `internal/core/domain/event.go`.
2. Add the JSON Schema file to `internal/adapter/outbound/eventbus/schemas/<snake_case>.json`.
3. Add the filename → PascalCase mapping in `eventbus/glue_codec.go` (`schemaFileNames`).
4. Add the filename → PascalCase mapping in `.github/scripts/stage-produced-event-schemas.sh`.
5. Update `api/asyncapi.yaml`.
6. Run `make schema-verify` to confirm the new schema is AVAILABLE in Glue.

### Adding a new environment variable

1. Add it to `.env-example` with an inline comment explaining purpose and accepted values.
2. If required at startup, add validation in `cmd/router/main.go`.
3. Add to `deploy/helm/values.yaml` and the env-specific values files.
4. Update `.claude/operations.md` if it materially changes deployment behaviour.

## Testing requirements

| Layer | Location | Docker | Notes |
|---|---|---|---|
| Unit | `test/unit/` | No | Fully isolated; `fakeXxx` stubs for all port interfaces |
| PostgreSQL / RLS | `test/postgres/` | Yes | Real Postgres via testcontainers; covers RLS-1..6, DEDUP-1, IDEMP-1/2, ATOMIC-1, COLLAPSE-1/2 |
| Integration | `test/integration/` | Yes | Full wire tests (consumer.Handle → service → DB) with testcontainers |
| Smoke | `.github/scripts/smoke-tests.sh` | Image only | CI-only: image size (≤100 MB) + startup gate |

All unit tests must pass without Docker (`make test-unit`). PostgreSQL and integration tests spin up real containers automatically.

Run the race detector before submitting a PR (`make ci` does this automatically via `test-ci`):

```bash
make race
```

### Canonical test cases

Certain tests are load-bearing for correctness — do not break them without a design conversation:

- **`test/postgres/rls_test.go::TestRLS_RouterService_NoCrossTenantLeak`** — verifies RLS-6 (no cross-tenant GUC leak under a pooled PgBouncer backend). CI also greps for non-`LOCAL` `SET app.tenant_id` as a forbidden pattern.
- **`test/postgres/inbox_repository_test.go::TestIDEMP_ConcurrentRace`** — two goroutines race to claim the same event; exactly one must win (DEDUP-1).
- **`test/postgres/notification_repository_test.go::TestNotifRepo_InsertOrCollapse_HappyPath`** — InsertOrCollapse inserts the first row; a replay hits ON CONFLICT DO NOTHING (IDEMP-1).
- **`test/integration/wire_test.go::TestWire_AllConsumers_UnknownEventType_AckedWithDedup`** — all 9 consumer queues ack unknown event types and write processed_events (DEDUP-1).

Run a single test:

```bash
go test ./test/unit/... -run TestRouterService_ProcessEvent_ReturnsErrDedupWhenDuplicate -v
go test ./test/postgres/... -tags=integration -run TestIDEMP_ConcurrentRace -v
go test ./test/integration/... -tags=integration -run TestWire_AllConsumers_UnknownEventType -v
```

### Coverage gate

CI enforces a 97% statement-coverage gate on the merged `coverage.out` (from unit + postgres + integration suites combined via `scripts/merge_coverage.py`). Coverage is measured over `./internal/...` and `./pkg/...` only (see `COVER_PKG_LIST` in the Makefile).

```bash
make cover-func   # per-function summary in terminal
make cover        # HTML report
```

Aim for meaningful coverage where it matters (inbox dedup paths, RLS-guarded repositories, outbox publisher paths, tenant-gate branches) rather than chasing 100% on trivial code.

### Testcontainers note

Postgres, Valkey, and floci integration tests spin up real containers. Docker must be running. Pass `-short` to skip them without Docker:

```bash
go test -short ./...
```

## Linting

```bash
make lint
```

The lint config (`.golangci.yml`) enforces `unparam`, `revive`, `gocritic`, and other rules. All exported symbols in `pkg/` and `internal/core/port/` must have godoc comments. Add a package doc comment to every new package.

## Guardrails and forbidden patterns

- **Do not commit `.env` or `.go_private_token`.** Both are in `.gitignore`.
- **Never write `SET app.tenant_id` in code.** The pool's `GUCProvider = pgcommon.GUCSetFromContext` binds `app.tenant_id` transaction-locally on every checkout via `pkg/requestctx.WithTenant`. A session-scoped `SET` breaks RLS-6 under PgBouncer transaction pooling. **CI greps for the pattern.**
- **Never call `outbox.Enqueue*` outside `internal/adapter/outbound/eventbus/publisher.go`.** Use `port.EventPublisher` from the transaction context everywhere else (OUTBOX-1). CI `check-events-platform.sh` blocks violations.
- **Never call `pgxpool.New*` or `pgx.Connect` in production code.** All pools must be constructed via `pgcommon.NewPool`. CI `check-database-access.sh` blocks violations.
- **Never import the SNS/SQS SDK outside `cmd/router/main.go`.** Publish via `port.EventPublisher`; consume via the registered platform-events handler. CI `check-forbidden-events-bypass.sh` blocks violations.
- **Never write hand-rolled SQL against `outbox_events` or `processed_events`.** Use platform-events' `outbox.Enqueue*`, `outbox.Runner`, `inbox.Store`. CI `check-outbox-access.sh` blocks violations.
- **Never edit migration files.** This service owns no migrations — they are in notification-common. The `RUN_MIGRATIONS=false` env var is always set in production. CI `check-forbidden-events-bypass.sh` blocks creating migration files.

## Documentation update checklist

When your change touches a public contract or internal data flow, update the following:

| What changed | Documents to update |
|---|---|
| New consumed event type | Consumer file · `.claude/intake-queues-events.md` · `api/asyncapi.yaml` |
| New produced event type | `internal/core/domain/event.go` · `internal/adapter/outbound/eventbus/schemas/` · `api/asyncapi.yaml` · `.github/scripts/stage-produced-event-schemas.sh` |
| New environment variable | `.env-example` · `deploy/helm/values.yaml` · `.claude/operations.md` |
| New Valkey key family | `internal/core/port/cache.go` · `.claude/database-schema.md` Valkey catalogue |
| Changed processing flow | `ARCHITECTURE.md` sequence diagram · `.claude/request-flows.md` |
| New port interface or outbound client | `ARCHITECTURE.md` port layer section · `.claude/operations.md` integration matrix |

## Branch naming

- `feat/<short-topic>` — new capability
- `fix/<short-topic>` — bug fix
- `docs/<short-topic>` — documentation-only change
- `chore/<short-topic>` — dependencies, tooling, CI, refactors with no behavioural change

Base new branches off the latest `main`.

## Pull request checklist

- [ ] `make ci` passes locally — runs `tidy` + `fmt-check` + `vet` + `lint` + `arch-lint` + `test-ci` (which includes `-race`) + `build`, mirroring CI exactly
- [ ] **`make race` passes with zero data races detected** — CI blocks merging if any race is found
- [ ] New exported symbols have godoc comments
- [ ] New behaviour is covered by tests in the appropriate layer (`test/unit/`, `test/postgres/`, `test/integration/`)
- [ ] Schema changes: `internal/adapter/outbound/eventbus/schemas/` committed alongside the change
- [ ] `CHANGELOG.md` `[Unreleased]` section updated (`.github/workflows/changelog-check.yml` fails PRs that touch `internal/`, `api/`, `deploy/`, or `cmd/` without a corresponding entry)
- [ ] Documentation update checklist above reviewed — relevant docs updated
- [ ] No new cross-tenant data paths — RLS policy tests added or updated in `test/postgres/rls_test.go` if applicable
- [ ] No session-scoped `SET app.tenant_id` introduced (CI grep will block otherwise)
- [ ] No `outbox.Enqueue*` calls outside `eventbus/publisher.go` (CI `check-events-platform.sh` will block)

## Commit style

Keep messages concise; describe the *why*. Reference the LLD section or invariant ID when it clarifies the change:

```
feat(consumer): add WorkflowTaskDeferred dedup-defer marker (DEDUP-2, LLD §6.4)

WorkflowTaskDeferred sets notif:dedup:defer:<key> in Valkey (7-day TTL) so a
subsequent WorkflowTaskCreated is reclassified as work.task_deferred_back.
Implements LLD §6.4; covers DEDUP-2 and CACHE-4.
```

Use a short imperative subject line (≤ 72 chars). Reference the area:

```
feat(service): add TENANT-GATE-1 enforcement for suspended tenants
fix(inbox): propagate ProcessOnce fn error through TxRunner (ATOMIC-1)
test(postgres): add COLLAPSE-2 FOR UPDATE lock contention test
chore: bump platform-events/v2 to v2.5.0
docs: update intake-queues-events.md with LLM event types
```

## Deployment

This service is deployed as a containerised microservice (HPA 2–8 replicas on CPU 70% + memory 75%). Releases are handled via the CI/CD pipeline:

**On push to `main`:**
1. `validate-test` (race detector + 97% coverage gate) and `validate-quality` (fmt/tidy/vet/lint/vuln/mod-verify/arch-lint) run in parallel.
2. `schema-gov validate` runs the schema validation checks on `api/asyncapi.yaml` + `internal/adapter/outbound/eventbus/schemas/*.json`.
3. Docker image is built (`linux/amd64`, distroless static-debian12:nonroot, single binary `/router`).
4. Trivy CVE scan and smoke tests (image ≤100 MB, startup gate) run in parallel.
5. On success the image is pushed to GHCR and signed with Cosign keyless signing.

**On `v*` tag (release):** validate → build binary → docker (CVE scan + SBOM + Cosign sign) → GitHub Release with checksums, CycloneDX SBOM, and SLSA provenance. Schema registry jobs register produced event schemas to AWS Glue.

Notify the platform team on Slack if a change requires coordinated rollout — especially anything that touches the outbox runner, the Glue schema registry, or the cascade-hold TTL.
