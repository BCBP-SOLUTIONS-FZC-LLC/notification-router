# Changelog

All notable changes to this service are documented here. Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versioning aligned with SemVer (see `VERSIONING.md`).

This service has never been deployed to any environment — there is no released version yet, so everything lives under `[Unreleased]`. The file tracks what is currently designed and built, not a phase-by-phase narrative; the full development diary is available via `git log`.

## [Unreleased]

### Added (2026-12-21 — test coverage 96.9%; wire tests; IAM test suite alignment)

- **Wire tests** `test/integration/wire_test.go` — full 9-consumer wire tests exercising the complete `consumer.Handle → RouterService.ProcessEvent → InboxRepository.ProcessOnce → processed_events` pipeline against a real Postgres container. `TestWire_AllConsumers_UnknownEventType_AckedWithDedup` (table-driven, one sub-test per queue), `TestWire_SameEventID_DifferentConsumers_EachHasOwnDedup` (DEDUP-1 scope is per consumer+eventID), `TestWire_AuthConsumer_PasswordReset_AtomicWrites` (ATOMIC-1). Uses `require.Eventually` for DEDUP-1 assertion (matches iam-org-membership wire-test pattern).
- **TestMain** `test/integration/testmain_test.go` — explicit TestMain boots shared Floci container before all tests and tears it down after `m.Run()`. Matches iam-org-membership's integration harness pattern exactly.
- **IAM naming alignment** — all `stub*` mock types renamed to `fake*` throughout unit tests (IAM enforces `fake` prefix exclusively). `capturePublisher` → `captureOutbox` in postgres tests; `capturedCall` → `capturedEnqueue`. Interface compile-time guards added for all renamed types. Section markers (`// ── fakeXxx ────`) added in consumer_test.go.
- **Port concurrency fix** — `port/logger.go` and `port/trace.go` now use `sync/atomic.Pointer` for global state to eliminate data races detected under `-race` when parallel tests read while sequential tests write via `port.Set*` functions.
- **White-box tests** — targeted in-package test files covering previously uncovered private functions across eventbus (`glue_codec_test.go`, `glue_codec_mock_test.go`, `enqueue_logger_test.go`, `gaps_test.go`), sqspipeline (`consumer_dlq_test.go` using `events/mock.Consumer.Inject` to cover the full `routeRejectsToDLQ` DLQ-send path), service (`process_full_test.go`, `router_service_gaps_test.go`), postgres, valkey, and metrics (`register_test.go` with gincommon init + Register() + all Inc* non-nil branches).

### Added (2026-12-21 — docs/, api/, deploy/, .github/, root files alignment with iam-org-membership)

- **`docs/architecture/`** — 9 Mermaid diagrams (`layer-model.mmd`, `package-dependencies.mmd`, `sqs-consumer-flow.mmd`, `event-outbox-flow.mmd`, `write-flow.mmd`, `rls-guc-flow.mmd`, `data-model.mmd`, `observability-stack.mmd`, `cascade-hold-flow.mmd`) with `README.md` catalogue table.
- **Standalone runbooks** — `docs/runbook-outbox-dead-letter.md`, `docs/runbook-rls-cross-tenant.md`, `docs/runbook-schema-registry.md`.
- **`api/asyncapi.yaml`** — AsyncAPI 3.0.0 spec documenting 7 produced events (NotificationCreated, NotificationRead, NotificationDeliveryFailed, Email/Push/Slack/TeamsDeliveryRequested) across 2 SNS topics and 9 consumed SQS queues. Full message schemas with IDEMP-1/2, COLLAPSE-1, HOLD-1 annotations. `api/embed.go` embeds asyncapi.yaml at compile time.
- **`deploy/helm/`** — Chart.yaml, values.yaml (pure SQS consumer: metrics port only, no HTTP, RUN_MIGRATIONS=false, 9 SQS queue URL env vars, 2 SNS topic ARNs, 2 Glue registry names, 1 CronJob: processed-events-prune daily), values-dev/staging/prod.yaml, 15 Helm templates (deployment, service, serviceaccount, hpa, pdb, networkpolicy, authorizationpolicy, servicemonitor, prometheusrule, secret, cronjobs, _helpers.tpl, NOTES.txt). No httproute, ingress, migrate-job (not applicable for a pure consumer).
- **`deploy/iam/`** — AWS IAM policy template (SNS publish to 2 topics, SQS from 9 queues + 18 DLQs, Glue read for 2 registries), README, Terraform example.
- **`deploy/monitoring/`** — `app-alerts.yml` (8 alerts: availability, DLQ backlog, duplicate rate, consumer stopped, outbox stalled, outbox DLQ, schema validation errors), `schema-registry-alerts.yml`, `slo-rules.yml` (SLO recording rules: 99.9% availability, < 0.1% DLQ; multi-window burn-rate alerts).
- **`.github/` CI pipeline** — full pipeline matching iam-org-membership: `validate-quality.yml` (RLS-6 grep, metric naming, check-database-access, check-events-platform, check-forbidden-events-bypass, check-outbox-access, fmt/tidy/vet/lint/vuln/arch-lint, MIG-NO-EDIT, schema-verify), `validate-test.yml` (test-ci race + 97% coverage gate), `release.yml` (validate → build → docker CVE scan SBOM → publish to GHCR), `freeze-watchdog.yml`, `schema-health-quarterly.yml`, `schema-prune.yml`, plus 25 `.github/scripts/` files.
- **`.githooks/`** — `pre-commit` (tidy + fmt-check + lint) and `pre-push` (Trivy scan, SKIP_TRIVY=1 opt-out).
- **Root files** — `Dockerfile` (single-binary distroless: golang:1.26.12-alpine SHA-pinned builder + debian:bookworm-slim certs stage + gcr.io/distroless/static-debian12:nonroot runtime; EXPOSE 9090 only; ENTRYPOINT ["/router"]), `.docker-digests`, `.dockerignore`, `.trivyignore` (CVE suppressions matching iam-org-membership for same base images), `CODEOWNERS`, `dependabot.yml.disabled`.
- **`.gitignore`** — aligned with iam-org-membership: `.go_private_token`, `/router`, `.claude/worktrees/`, `.tmp-lld.md`, `.tmp/`.
- **`.claude/settings.json`** — added `enabledPlugins` block matching iam-org-membership format. `.claude/scheduled_tasks.lock` removed from tracking and gitignored.

### Added (2026-12-18 — platform-events integration: inbox.ProcessOnce as transaction owner, ATOMIC-1)

- **`port/idempotency.go`** — `Inbox.Process` changed to `Inbox.ProcessOnce(ctx, consumer, eventID, eventType, fn)`. The inbox is now the transaction owner — it opens a pgcommon-managed transaction through the pool, inserts the idempotency claim as the first write (DEDUP-1), and runs `fn` inside that same transaction (ATOMIC-1). Two concurrent SQS deliveries race on the unique-index lock; the loser returns duplicate=true without calling fn.
- **`postgres/inbox_repository.go`** — rewritten using `inbox.NewStore(pool, consumer)` and `store.Process(ctx, env, fn)`. Constructor takes `port.EventPublisher` for injection into fn's txCtx via `port.WithEventPublisher`. `Prune` retains `inbox.Store.Prune` for batch maintenance.
- **`service/router_service.go`** — `ProcessEvent` now calls `inbox.ProcessOnce` as the transaction owner, removing the previous `txRunner.RunInTx` outer transaction. ErrUserGate now acked as no-op (matches TENANT-GATE-1 semantics). `CatalogRuleFn` field in Config enables testable catalog injection.
- **`eventbus/codec.go`** — removed `Decode` from local `Codec` interface (matches iam-org-membership — Encode-only at outbox-enqueue stage). `NoopCodec.Decode` retained for `events.Codec` compatibility with `events.WithCodec`.
- **`eventbus/validating_codec.go`** — `ValidatingCodec` wraps `NoopCodec` for outbox-enqueue schema validation. `ErrNoSchema` passes through on inbound path for ackUnknown forward-compat.
- **`cmd/router/main.go`** — `NewInboxRepository(pool, outboxPublisher)` passes the outbox publisher for atomic injection. `shutdownTracing()` call signature fixed. `buildTopicCodec` returns `events.Codec`.

### Added (2026-12-17 — pgcommon integration: GUC wiring, TxRunner, all repositories)

- **`pkg/requestctx/guc.go`** — `WithTenant(ctx, tenantID)` calls both `pgcommon.WithGUCSet` (so `pgcommon.GUCSetFromContext` fires `SET LOCAL app.tenant_id` at pool checkout — RLS-6) and `port.WithTenant` (for adapters using `port.TenantFromContext`). This is the single place in the binary that sets both context keys.
- **`service/router_service.go`** — `ProcessEvent` calls `requestctx.WithTenant(ctx, tenantID)` before `inbox.ProcessOnce` so the GUC is set at pool checkout for the entire transaction.
- **`postgres/db.go`** — `TxRunner.RunInTx` using `pgcommon.RunInTxWithRetryOpts` (3-attempt retry on deadlock/serialization). `wrapConnErr` maps SQLSTATE classes 08/53/57/58 to domain-neutral error messages. `withPool` joins an existing tx from context via `port.TxFromContext`. `SystemPoolConfig`, `DSNFromEnv`, `MigrationDSNFromEnv`.
- **`postgres/notification_repository.go`** — `InsertOrCollapse` with COLLAPSE-1 UPDATE path (no window recheck in UPDATE — FOR UPDATE from FindForCollapse already locked the row). `FindForCollapse` with `SELECT … FOR UPDATE` (COLLAPSE-2). `ON CONFLICT DO NOTHING` on INSERT (IDEMP-1).
- **`postgres/delivery_repository.go`** — `InsertBatch` (IDEMP-2, HOLD-1 held deliveries included), `CancelHeldForUser`, `MarkNotificationArchived`.
- **`postgres/settings_repository.go`** — `GetTenantSettings` returns default all-channels/normal-urgency settings when no row exists (newly provisioned tenant).
- **`postgres/suppression_repository.go`** — `IsSuppressed` via `email_suppression_find` SECURITY DEFINER function.
- **`postgres/target_resolver.go`** — `ResolveTargets` queries `push_devices` (push channel) and `chat_user_links ⋈ chat_integrations` (slack/teams channels).
- **`postgres/logger_adapter.go`** — `LoggerAdapter` implements `pgdomain.Logger` routing pgcommon logs through `port.Logger`.

### Added (2026-12-16 — platform-gincommon observability wiring)

- **`cmd/router/main.go`** — full observability wiring matching iam-org-membership: `logger.NewLogger`, `gincommon.InitTracingWithConfig` with `{domain: "notifications", service: "notification-router"}`, `port.SetTraceExtractor`/`SetSpanContextExtractor`/`SetConsumerSpanFunc` (via `gincommon.NewTracer`), `gincommon.ObservabilityMiddlewares`, `metrics.Register(appEnv)` (after ObservabilityMiddlewares, before events.InitMetrics), `events.InitMetrics`, `pgmetrics.InitWithIdentity`. `gincommon.MetricsHandler()` served on dedicated `METRICS_PORT` (9090) via minimal mux — not Gin.
- **`metrics/business.go`** — `Register(appEnv)` gated on `gincommon.MetricsConstLabels()` (idempotent, no-op before ObservabilityMiddlewares). Tier-1 platform_* via `gincommon.NewSharedCounterVec/NewSharedHistogramVec`. Tier-3 `notifications_notification_router_*` via `gincommon.NewCounterVec/NewHistogramVec(nil, name, help, labels...)`. All helpers nil-safe.
- **`sqspipeline/consumer.go`** — full inbound pipeline: `Validator`/`ValidatorFunc`, `validateConsumed` (logs warning on schema violation via port.Logger), `routeRejectsToDLQ` (immediate DLQ for schema_invalid/domain.ErrSchemaInvalid; uses `events.SourceMessageFromContext` + `dlq.SendToDLQ`), `RequireDLQ` startup preflight, `Handler` = DLQ routing → consumer OTel span → schema validation → consumer Handle.
- **`port/trace.go`** — `SpanContext` with atomic `spanContextExtractorPtr`, `consumerSpanPtr`. `port/logger.go` — `traceExtractorPtr` using `sync/atomic.Pointer` (race-safe).
- **`port/event_publisher_context.go`** — `WithEventPublisher`/`EventPublisherFromContext` context keys for tx-bound publisher injection.

### Added (2026-12-16 — adapter layer: eventbus, valkey, httpx, 9 consumers)

- **9 SQS consumer files** — `auth_consumer.go`, `billing_consumer.go`, `delegation_consumer.go`, `llm_consumer.go`, `membership_consumer.go`, `tenant_consumer.go`, `tender_consumer.go`, `user_consumer.go`, `workflow_consumer.go`. Each routes known event types through `processOnce` and unknown types through `ackUnknown`.
- **`consumer/dedup.go`** — `processOnce` (ErrDedup path increments duplicate counter, returns nil for silent ack) and `ackUnknown` (forward-compat for new event types: records in processed_events via processOnce so redelivery does not storm the same unknown type).
- **`eventbus/publisher.go`** — `Publisher.Enqueue`/`EnqueueOrdered` with schema validation (ValidatingCodec/NoopCodec), OTel trace/span propagation via `port.SpanContextFromContext`, `pg_advisory_xact_lock` for ordering (OUTBOX-2), `outbox.Enqueue`/`outbox.EnqueueOrdered`. `EventSource = "notification-router"`.
- **`eventbus/routing_publisher.go`** — `RoutingPublisher` two-topic routing via `domain.TopicForEvent`. `NoopPublisher` for dev without SNS. `PublishBatch` splits envs by topic; both lanes always attempted; failures merged into `*events.BatchError`.
- **`eventbus/glue_codec.go`** — `GlueCodec` with `glueSchemaClient` interface (testable without real Glue), startup schema resolution by content (`GetSchemaByDefinition`), version cache (sync.RWMutex), `AllSchemaNames` for produced-only subset, `asciiEscape` for Python `ensure_ascii=True` JSON format.
- **`eventbus/schemas_embed.go`** — `//go:embed schemas/*.json` and 7 JSON schema files for all produced events.
- **`valkey/cache.go`** — `Cache` with tight timeouts (100ms dial, 50ms read/write, retries -1 and dialerRetries 1 per CACHE-9). All 8 cache key helpers (`TenantCacheKey`, `RosterCacheKey`, `ContactCacheKey`, `PrefsCacheKey`, `BillingContactCacheKey`, `UserTenantsCacheKey`, `CascadeHoldKey`, `UnreadKey`, `DedupDeferKey`) in `port/cache.go`.
- **`httpx/transport.go`** — `NewTransport` / `NewClient` with `otelhttp.NewTransport` instrumentation.

### Added (2026-12-16 — core: domain, port, service, pkg/requestctx)

- **LLD v0.1.0** `docs/lld/lld-notification-router.md` — 20-section low-level design covering all processing stages, invariants, and data model.
- **`internal/core/domain/`** — `Notification` entity with `NewNotificationID` (UUIDv5 — IDEMP-1). `Delivery` entity with `NewDeliveryID` (UUIDv5 — IDEMP-2). `CatalogRule` with `Urgency`, `RecipientSelector`, `InboxFalse`. `DomainEvent` and 7 outbound event type constants. `TopicForEvent` routing. Error sentinels: `ErrSchemaInvalid`, `ErrDedup`, `ErrNoRule`, `ErrTenantGate`, `ErrUserGate`, `ErrDeferMarked`.
- **`internal/core/port/`** — 13 port files defining all repository, cache, publisher, and client interfaces. `port/trace.go` keeps OTel API out of adapters. `port/logger.go` with `SlogStyleLogger` adapter for slog-style call sites.
- **`internal/core/service/router_service.go`** — `RouterService.ProcessEvent` pipeline: resolve tenant → requestctx.WithTenant → inbox.ProcessOnce → `process()` (settings → TENANT-GATE-1 → resolveRecipients → writeRecipient loop) → IncrUnread (fail-open Valkey). `buildDeliveries` handles all 5 channels with channel-not-enabled, suppression, and target-resolution gates.
- **`pkg/requestctx/guc.go`** — `WithTenant` load-bearing RLS GUC helper (see above).
- **`.claude/`** documentation suite — `CLAUDE.md`, `architecture.md`, `database-schema.md`, `key-files.md`, `operations.md`, `request-flows.md`, `intake-queues-events.md`, agent definitions (invariant-reviewer, docs-consistency-reviewer, contract-checker), hook scripts (`guard-invariants.sh`, `gofmt.sh`), `settings.json` with `enabledPlugins`.
- **Root files** — `ARCHITECTURE.md`, `VERSIONING.md`, `CONTRIBUTING.md`, `.go-arch-lint.yml` (8-component Clean Architecture rules), `.golangci.yml`, `.env-example`, `Makefile` (make ci, test-ci, cover-func, schema-verify, schema-register, etc.), `docker-compose.yml`, `go.mod` (Go 1.26.12, platform-events/v2, platform-gincommon/v2, platform-pgcommon/v2, plus test deps: testcontainers-go, miniredis, etc.).

---

## [0.1.0] — not yet released

Initial LLD draft. No code, no deployment.

---

[Unreleased]: https://github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/compare/HEAD...HEAD
[0.1.0]: https://github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/releases/tag/v0.1.0
