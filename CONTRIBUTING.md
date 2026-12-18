# Contributing

## Code style

- **Go standard** — `gofmt -w` on every edited file (enforced by the PostToolUse hook `.claude/hooks/gofmt.sh`; CI runs `make fmt-check`).
- **golangci-lint** — run `make lint` before opening a PR. The CI `validate-quality.yml` step runs the same linter configuration.
- **go-arch-lint** — run `make arch-lint`. The dependency rules in `.go-arch-lint.yml` are the canonical layering contract (see `.claude/architecture.md` for the full table). `internal/core/*` must never import an adapter; `pkg/` must never import `internal/`.
- **No raw DB access** — all Postgres reads/writes go through `pgcommon.NewPool` and the repository interfaces in `internal/core/port`. Do not use `database/sql`, `pgxpool.New*`, or `pgx.Connect` directly in production code (blocked by the PreToolUse hook and CI grep).
- **No raw SQS/SNS SDK** — only `cmd/router/main.go` may import `github.com/aws/aws-sdk-go-v2/service/sns` or `.../sqs`. Publish via `port.EventPublisher`; consume via the registered platform-events handler.
- **Outbox writes** — `outbox.Enqueue*` calls are allowed only inside `internal/adapter/outbound/eventbus/publisher.go`. Use `port.EventPublisher` from the transaction context everywhere else.
- **Metric labels** — metric label values must be constants defined in `internal/adapter/outbound/metrics/`. Never construct label values at call sites from dynamic strings; that breaks Prometheus cardinality budgets.

## Invariant guards

Before submitting a PR that touches `internal/core/service/`, `internal/adapter/outbound/postgres/` (including migrations), `internal/adapter/inbound/consumer/`, or `cmd/router/`, run the invariant review:

```bash
git diff main...HEAD > /tmp/review.diff
git diff HEAD >> /tmp/review.diff
# Then invoke the invariant-reviewer agent (see .claude/agents/invariant-reviewer.md)
```

Key invariants (full list in `.claude/database-schema.md`):

- **RLS-1..RLS-6** — Every tenant-scoped write sets `app.tenant_id` GUC via `pgcommon.WithGUCSet` / `requestctx.WithTenant` inside `RunInTx`. Session-scoped `SET app.tenant_id` is blocked by CI grep and the PreToolUse hook.
- **DEDUP-1** — The `processed_events` inbox claim is the **first** write inside every consuming transaction. Never dedup outside a transaction.
- **ATOMIC-1** — `notification` row + `notification_deliveries` rows + `outbox_events` rows are written in **one** `RunInTx`. Splitting them across transactions is an invariant violation.
- **OUTBOX-1** — Only this service runs the outbox runner. `notification-api` and `notification-jobs` only INSERT outbox rows; they do not run the runner.
- **IDEMP-1** — `notifications.id` and `notification_deliveries.id` are `UUIDv5` deterministic IDs. A replay event hits the UNIQUE constraint harmlessly (`ON CONFLICT DO NOTHING`). Never generate random IDs for these tables.
- **COLLAPSE-1** — Collapse is against UNREAD notifications from the last 10 minutes only. The partial index covering this window must exist and be used.
- **HOLD-1** — Cascade hold deliveries are written as `held`; no dispatch outbox row is written for them. The held-release job in notification-jobs releases them.

## PR process

1. Branch from `main` with a descriptive name: `feat/`, `fix/`, `docs/`, `refactor/`.
2. Update `CHANGELOG.md` under `[Unreleased]` with a dated entry.
3. Run `make ci` locally (or at minimum `make fmt-check vet lint arch-lint test-unit`).
4. If the PR touches queue names, metric names, event types, Valkey keys, or external call signatures, also run the docs-consistency review (`.claude/agents/docs-consistency-reviewer.md`) against a diff file.
5. If the PR touches an outbound contract (IAM, Billing, Tender, User Profile), run the contract-checker (`.claude/agents/contract-checker.md`).
6. At least one reviewer approval is required. For changes to `internal/core/service/router_service.go` or any invariant-carrying path, prefer a reviewer familiar with the ATOMIC-1/DEDUP-1/OUTBOX-1 contract.
7. CI must be green (`validate-quality.yml` + `integration-tests.yml`) before merge.
8. Squash merge to keep the `main` branch history readable.

## Adding a new notification type

1. Register the new `type_code` in `notification-common`'s catalog table first (migration owned by notification-common, run by notification-api Helm hook).
2. Add the event type to the appropriate consumer file in `internal/adapter/inbound/consumer/`.
3. Add the event payload struct in `internal/core/domain/event_payloads.go`.
4. Update `internal/adapter/outbound/eventbus/schemas/` with the new consumed schema JSON (run `schema-gov extract --check` in notification-common for drift).
5. Add a unit test in `test/unit/router_service_test.go` covering the happy path, `no_rule` outcome (for a type_code not in the catalog), and `dedup_skip`.
6. Update `.claude/intake-queues-events.md` with the new event type and its payload fields.
7. Update `CHANGELOG.md`.

## Adding a new outbound dependency

1. Define a `port.<Name>Client` interface in `internal/core/port/outbound_clients.go`.
2. Implement in `internal/adapter/outbound/<name>/http_client.go` using `httpx.NewClient(timeout)`.
3. Wire in `cmd/router/main.go`.
4. Document the new dependency in `.claude/operations.md` (dependency degradation matrix: fail-open or fail-closed).
5. Add the timeout env var to `.env-example`.
