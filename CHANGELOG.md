# Changelog

All notable changes to this service are documented here. Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versioning aligned with SemVer (see `VERSIONING.md`).

This service has never been deployed to any environment — there is no released version yet, so everything lives under `[Unreleased]`. The file tracks what is currently designed and built, not a phase-by-phase narrative; the full development diary is available via `git log`.

## [Unreleased]

### Added (2026-12-21 — production-readiness: pipeline completion, consumer routing, metrics, infrastructure)

- **Service pipeline — 5 missing LLD §5.2 steps implemented** in `internal/core/service/router_service.go`:
  - `resolveRecipients`: All 7 recipient selectors now implemented — `SelectorPayloadUserID` (direct), `SelectorPayloadRecipientIDs` (array from payload), `SelectorRoleRoster` (IAM I-21 role lookup with 60 s Valkey cache), `SelectorDeptRoster` (IAM I-21 dept lookup), `SelectorAllUsers` (IAM I-21 all-members), `SelectorBillingContact` (Billing B-I2), `SelectorTenderContext` (Tender notification-context). Helper functions added: `recipientFromSubject`, `recipientIDsFromPayload`, `deptIDFromPayload`, `tenderIDFromPayload`, `parseUUIDList`, `encodeUUIDList`.
  - `loadContactsWithCache` (Step 5): User Profile batch call in chunks of ≤100 users with per-user 300 s Valkey cache at `notif:contact:<user_id>`; seeds stub contacts for users with no profile data.
  - `applyUrgencyGate` (Step 7): drops event when `rule.Urgency < tenant.MinUrgency` (uses `TenantSettings.MinUrgency` from `settings_repository.go`).
  - `applySelfActionSuppression` (Step 8): `actorIDFromEnv` extracts actor from envelope; external channel deliveries suppressed when `actor_id == recipient.user_id` and `!rule.Mandatory`. `selfAction` parameter added to `buildDeliveries`.
  - `applyTenantGate` TENANT-GATE-1 fix: prefix corrected `"auth."` → `"security."` per HLD §5.4; `cancelled` tenant status now blocks `work.*` types; nil guard on IAM I-17 response.
  - Cascade hold (HOLD-1): Valkey `CascadeHoldKey` checked before `buildDeliveries`; deliveries written as `status='held'` when marker active.
  - `inbox:false` outbox suppression: now returns immediately after notification INSERT, correctly suppressing `NotificationCreated` outbox enqueue and all delivery rows.
  - `CatalogRule.RecipientRole` field added to `internal/core/domain/catalog_rule.go` for role-roster selector.
  - 65 `TypeCode*` inbound constants added to `internal/core/domain/event.go` across 8 families (security, access, account, tenant, work-workflow, work-llm, work-tender, billing/usage).
  - `port.UserContact.TargetAddressEnc []byte` added to `internal/core/port/outbound_clients.go` for billing contact address recipients.

- **Consumer routing — 20+ corrections** across 6 of 9 consumers:
  - `auth_consumer.go`: `MFAReset` (self-service) added.
  - `membership_consumer.go`: `DeptMembership*` → `DepartmentMembership*` (3 event names); `MFAReset` (admin reset) added.
  - `tenant_consumer.go`: `TenantCreated`, `TrialExpired`, `TenantConverted`, `DirectPaidSignup`, `TenantSettingChanged` added.
  - `user_consumer.go`: `UserProvisioned`, `UserDeleted`, `UserStatusChanged` added.
  - `workflow_consumer.go`: `WorkflowTaskSLABreached` → `WorkflowTaskSlaBreached`; `WorkflowTaskFinished` → `WorkflowInstanceFinished`; `WorkflowTaskSlaWarning` added.
  - `tender_consumer.go`: 10 event names corrected per LLD §5.3 (`TenderDeadlineMoved`, `TenderAddendumReceived`, `TenderSubmissionIssued`, `TenderSubmissionResponseReceived`, `TenderClarificationIssued`, `TenderGrantRequired`, `TenderStageTriggerMet`, `TenderStageStartFailed`, `TenderRevisionStarted`, `TenderRecommendationReady`, `TenderTenantExportReady`); `TenderAccessRevoked` removed (not in LLD).

- **Metrics — 5 missing LLD §11.2 metrics added** to `internal/adapter/outbound/metrics/business.go`:
  - `notifications_notification_router_recipient_unresolved_total {type_code, reason}`
  - `notifications_notification_router_hold_created_total {type_code}`
  - `notifications_notification_router_outbox_relay_published_total {event_type, topic}`
  - `notifications_notification_router_outbox_relay_lag_seconds` (histogram)
  - `notifications_notification_router_consumer_stall_total {queue}`
  - Nil-safe helper functions: `IncRecipientUnresolved`, `IncHoldCreated`, `ObserveOutboxRelayLag`, `IncConsumerStall`, `IncOutboxRelayPublished`.

- **4 HTTP client adapters created** in `internal/adapter/outbound/`:
  - `iamorgm/http_client.go` — IAM I-8/I-17/I-21 (`GetTenantStatus`, `GetRoleRoster`, `GetDeptRoster`, `GetAllMembers`, `GetUserTenants`); cursor-paginated I-21; mesh headers `x-user-id: notification-system`.
  - `userprofile/http_client.go` — POST batch notification-context (≤100 users); maps `map[string]bool` → `map[domain.Channel]bool`.
  - `billing/http_client.go` — Billing B-I2 `GET /internal/tenants/:id/billing-contact`.
  - `tender/http_client.go` — `GET /internal/notifications/context/:tender_id`. All four fail-open.

- **`cmd/router/` split** (IAM iam-org-membership structure):
  - `identity.go`: `resolveAppEnv`, `isDevLikeAppEnv`, `loggerEnv`.
  - `wiring.go`: `buildTopicPublisher`, `buildTopicCodec`.
  - `exporters.go`: `runNotificationExporters`, `tick` (two 5-min gauge goroutines per LLD §11.2).

- **Infrastructure**:
  - `/healthz` endpoint on `METRICS_PORT` checking `pool.Health()` + `cache.Health()`; `200 {"status":"ok"}` / `503 {"status":"degraded"}`.
  - `deploy/helm/templates/deployment.yaml`: secretName bug fixed (`{{ .Values.envFromSecret.secretName }}` → `{{ include "notification-router.secretName" . }}`).
  - `deploy/helm/values.yaml`: `terminationGracePeriodSeconds` 60→75; `PG_LOCK_TIMEOUT`, `PG_BOUNCER_MODE`, 5 `OUTBOX_*` vars, 9 `SQS_*_CONCURRENCY` vars, `NOTIFICATION_CHANNELS` added.
  - `deploy/helm/values-prod.yaml`: `targetMemoryUtilizationPercentage: 75` added to HPA.
  - `deploy/monitoring/app-alerts.yml`: `NotificationRouterOutboxLag` (p95 > 30 s) and `NotificationRouterRecipientUnresolved` (> 5% failure rate) alerts added.
  - `.env-example`: All missing vars added (`PG_LOCK_TIMEOUT`, `PG_BOUNCER_MODE`, 9 `SQS_*_CONCURRENCY`, 5 `OUTBOX_*`, `NOTIFICATION_CHANNELS`).

- **`scripts/` created** (were referenced in `docker-compose.yml` but missing):
  - `scripts/init-db.sql`: Creates `notification_router` (NOSUPERUSER NOBYPASSRLS) and `notification_migrator` (BYPASSRLS) roles.
  - `scripts/init-floci.sh`: Provisions 2 SNS topics, 9 intake queues + 9 DLQs (RedrivePolicy maxReceiveCount=5), 2 Glue registries, all 7 produced schemas.

- **Lint/diagnostic fixes**: unused `consumerName` const removed; `actorIDFromEnv` wired via `selfAction`; `fc:=fc` forvar removed (Go 1.26); user-defined `min()` removed (built-in); `processOnce` unused `log` param renamed to `_`; `TestMin_*` tests removed.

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
