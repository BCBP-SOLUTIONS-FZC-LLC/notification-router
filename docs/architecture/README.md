# Architecture diagrams

Standalone Mermaid source files. `ARCHITECTURE.md` embeds every one of these
`.mmd` files verbatim as a fenced code block, each under a `> Source:` link back
to the file here — so a diagram only needs to be correct in one place. Keep both
in sync by hand when either changes: the embedded block must stay byte-identical
to its `.mmd` file.

| File | Diagram | Related section |
|------|---------|----------------|
| [`layer-model.mmd`](mermaid/layer-model.mmd) | Clean Architecture layer graph — the single binary (`cmd/router`), inbound adapters (`sqspipeline`, `consumer`), outbound adapters (incl. `httpx`, `metrics`), core, `pkg/requestctx`, tests | ARCHITECTURE.md § Layer model |
| [`package-dependencies.mmd`](mermaid/package-dependencies.mmd) | Go import graph (mirrors `.go-arch-lint.yml` components) | `.go-arch-lint.yml` |
| [`sqs-consumer-flow.mmd`](mermaid/sqs-consumer-flow.mmd) | Full SQS message lifecycle — sqspipeline inbound handler → RouterService.ProcessEvent → InboxRepository.ProcessOnce → projection writes | ARCHITECTURE.md § Event processing flow, LLD §8.1 |
| [`event-outbox-flow.mmd`](mermaid/event-outbox-flow.mmd) | Transactional write + validated, ordered outbox enqueue and the runner's routed publish to SNS | LLD §8.3 |
| [`write-flow.mmd`](mermaid/write-flow.mmd) | Notification + delivery row writes inside RunInTx — DEDUP-1, IDEMP-1/2, ATOMIC-1, COLLAPSE-1/2 | LLD §8.2 |
| [`rls-guc-flow.mmd`](mermaid/rls-guc-flow.mmd) | RLS GUC binding — requestctx.WithTenant → pgcommon.WithGUCSet → pool checkout → SET LOCAL app.tenant_id | LLD §4.3 |
| [`data-model.mmd`](mermaid/data-model.mmd) | Core table relationships — notifications (partitioned), notification_deliveries (partitioned), outbox_events, processed_events, tenant_notification_settings | LLD §4 |
| [`observability-stack.mmd`](mermaid/observability-stack.mmd) | Three-tier metrics hierarchy — platform_*, notifications_notification_router_*, gincommon MetricsHandler on METRICS_PORT | LLD §13 |
| [`cascade-hold-flow.mmd`](mermaid/cascade-hold-flow.mmd) | Cascade hold lifecycle — MembershipRevoked sets Valkey marker, subsequent deliveries written as `held`, hold released by notification-jobs | LLD §8.4 |
