# Operations

## Security

### Tenant isolation — three layers

- **Layer 1** — Kubernetes NetworkPolicy: the router has no inbound port. Its only external connections are to Postgres, Valkey, SQS/SNS, and sibling services over mesh mTLS.
- **Layer 2** — PostgreSQL RLS with `app.tenant_id` GUC (`ENABLE + FORCE ROW LEVEL SECURITY`, `WITH CHECK`). Both `USING` and `WITH CHECK` route through `rls_check_tenant(tenant_id, 'table')` — write-side violations are sampled-logged too.
- **Layer 3** — Audit-tagged cross-tenant detection via `rls_violation_log` + CloudWatch alarms.

### Mesh identity

The router runs as Kubernetes service account `notification-router`. Its Istio SPIFFE identity is `spiffe://cluster.local/ns/notification/sa/notification-router`. Outbound mesh calls carry `x-user-id: notification-system`, `x-tenant-roles: notification-system`.

IAM Org & Membership admits `notification-system` on exactly four routes (I-9, I-17, I-21, I-8 — the last only if the router ever needs full membership context, which it currently does not). This is pinned in `iam-org-membership`'s `TestNotificationSystemAllowedRoutes_StableKeys`.

### No internet egress

The router's NetworkPolicy allows egress only to:
- Postgres (PgBouncer, internal VPC)
- Valkey (internal VPC)
- AWS SQS/SNS endpoints (via VPC endpoint, no public internet)
- Sibling services over mesh mTLS

No direct internet access; KMS calls go through the VPC KMS endpoint.

### KMS encryption

Billing contact `target_address_enc` is AES-256-GCM encrypted with AWS KMS (`KMS_NOTIFICATION_KEY_ARN`). The router encrypts at write time; `notification-dispatcher` decrypts at delivery time. The router never stores plaintext email addresses in `notification_deliveries`.

---

## Observability

### Three-tier metric hierarchy

| Tier | Prefix | Source |
|---|---|---|
| Tier 1 | `platform_*` | `platform-events/v2`, `platform-gincommon/v2` (auto-emitted) |
| Tier 2 | (none) | No IAM-domain or cross-domain shared metrics in this service |
| Tier 3 | `notification_router_*` | `internal/adapter/outbound/metrics/` |

Metrics served on `METRICS_PORT` (9090) via bare `net/http` mux — no Gin. Prometheus scrapes this endpoint. `make metrics-lint` enforces that all emitted metrics match the registry and that no undeclared metrics appear in the scrape.

### SLOs

| Signal | Target |
|---|---|
| Event processing p99 (SQS receive → DB commit) | ≤ 2 s |
| Outbox relay lag p95 | ≤ 5 s |
| DLQ rate across all queues | < 0.1% of consumed |
| Recipient unresolved rate | < 1% of processed |

### Tracing

OTel tracing is initialised via `gincommon.InitTracingWithConfig`. The `httpx.NewClient` transport injects W3C `traceparent` on all outbound calls. Consumer spans are wrapped via `port.WrapConsumerSpan` (OTel span-context extracted from the SQS message attributes). The OTel import is confined to `cmd/router/main.go` and `internal/adapter/outbound/httpx/` — `internal/core/*` and other adapters use the `port.trace.go` abstractions (`port.SetConsumerSpanFunc`, `port.WrapConsumerSpan`).

---

## Configuration (environment variables)

Full list in `.env-example`. Key variables:

| Variable | Default | Description |
|---|---|---|
| `DATABASE_URL` | — | PgBouncer DSN (role `notification_router`) |
| `DB_MAX_CONNS` | 10 | PgBouncer pool max connections |
| `PG_STATEMENT_TIMEOUT` | 5000 | Per-transaction statement timeout (ms) |
| `VALKEY_URL` | — | Valkey (Redis) URL |
| `AWS_REGION` | — | AWS region for SQS/SNS/KMS |
| `SQS_*_QUEUE_URL` | — | One per intake queue (9 total) |
| `SNS_NOTIFICATION_EVENTS_TOPIC_ARN` | — | Outbound topic for NotificationCreated/Read |
| `SNS_NOTIFICATION_DISPATCH_TOPIC_ARN` | — | Outbound topic for *DeliveryRequested |
| `GLUE_REGISTRY_ARN` | — | AWS Glue Schema Registry ARN |
| `IAM_ORG_MEMBERSHIP_BASE_URL` | — | IAM Org & Membership base URL |
| `IAM_ORG_MEMBERSHIP_TIMEOUT_MS` | 3000 | Timeout for I-9/I-17/I-21 calls |
| `USER_PROFILE_BASE_URL` | — | User Profile base URL |
| `USER_PROFILE_TIMEOUT_MS` | 3000 | Timeout for batch notification-context call |
| `TENDER_BASE_URL` | — | Tender Service base URL |
| `TENDER_TIMEOUT_MS` | 3000 | Timeout for tender notification-context |
| `BILLING_BASE_URL` | — | Billing Service base URL |
| `BILLING_TIMEOUT_MS` | 3000 | Timeout for B-I2 billing contact call |
| `KMS_NOTIFICATION_KEY_ARN` | — | KMS key for `target_address_enc` |
| `METRICS_PORT` | 9090 | Port for Prometheus metrics scrape |
| `LOG_LEVEL` | info | Structured log level |
| `APP_ENV` | local | Environment label (local/dev/staging/prod) |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | — | OTel collector endpoint (empty = no tracing) |
| `SQS_MAX_RECEIVE_COUNT` | 4 | Max redelivery before DLQ (platform-events) |
| `SQS_DRAIN_TIMEOUT` | 15s | Consumer drain timeout on shutdown |
| `SQS_HANDLER_TIMEOUT` | 30s | Per-message handler timeout |
| `COLLAPSE_WINDOW` | 10m | How far back to look for collapsible notifications |
| `CASCADE_HOLD_TTL` | 120s | Valkey TTL for cascade hold marker |
| `OUTBOX_POLL_INTERVAL` | 1s | Outbox runner poll interval |
| `OUTBOX_BATCH_SIZE` | 100 | Outbox runner batch size per sweep |

---

## CI/CD

### Make targets (CI pipeline)

```
make ci = tidy + fmt-check + vet + lint + arch-lint + test-ci + build
```

Detailed make targets in `README.md`. Key CI gates:

| Gate | Failure means |
|---|---|
| `make fmt-check` | Go file is not gofmt'd |
| `make arch-lint` | Layer dependency rule violated (`.go-arch-lint.yml`) |
| `make lint` | golangci-lint finding |
| `make test-ci` | Unit/postgres/integration test failure or -race data race |
| `make schema-verify` | A consumed or produced schema not `AVAILABLE` in Glue registry |
| Non-LOCAL `SET app.tenant_id` grep | RLS-6 session GUC leak |
| `outbox.Enqueue*` outside `eventbus/publisher.go` | OUTBOX-1 violation |
| SNS/SQS SDK outside `cmd/router/main.go` | Events-bypass violation |
| `internal/core/*` importing an adapter | Arch-lint violation |

### Deployment

- Schema migrations: `RUN_MIGRATIONS=false`. `notification-common`'s base migration runs as a Helm pre-install/pre-upgrade hook from `notification-api`.
- Rolling update: HPA ensures minimum 2 replicas during rollout. Pod disruption budget: 1 minimum available.
- Graceful shutdown: `terminationGracePeriodSeconds=75`. SQS consumers drain (≤30 s), outbox runner stops (30 s), pools close (10 s).
- Helm values: `deploy/helm/values.yaml` (base), `values-dev.yaml`, `values-staging.yaml`, `values-prod.yaml`.

---

## Dependency degradation matrix

| Dependency | Fail mode | Impact | Recovery |
|---|---|---|---|
| Postgres (app pool) | Fatal | Event handler returns error → SQS redelivery | Automatic on pool recovery |
| Valkey | Fail open | Cache misses → live calls; unread INCR skipped | Automatic on reconnect |
| IAM I-17 (tenant plan-context) | Fail open | Tenant gate skipped (all events processed) | Automatic on IAM recovery |
| IAM I-21 (roster) | Fail open | Zero recipients → `user_gate` outcome, event acked | Automatic on IAM recovery; events not replayed |
| IAM I-9 (locale) | Fail open | Default locale `en` used | Automatic |
| User Profile (batch) | Fail open | No channel deliveries for affected users (inbox delivery still written) | Automatic; no replay needed |
| Billing B-I2 | Fail open | Billing contact delivery skipped | Automatic; no replay needed |
| Tender notification-context | Fail open | `subject_ref` fields omitted from notification | Automatic |
| SNS `notification.events` | Fatal (outbox retry) | Outbox relay stalls; lag increases | Automatic on SNS recovery |
| SNS `notification-dispatch` | Fatal (outbox retry) | Dispatch events not delivered; lag increases | Automatic on SNS recovery |
| Glue Registry (startup) | Fatal — startup fails | Service does not start | Fix schema registration, restart |
| `notification-common` catalog | Retryable error | Event handler returns error → SQS redelivery | Automatic on catalog read recovery |

**No dependency is permanently fail-closed except:** Glue Registry at startup (a missing schema version means `cmd/router/main.go` panics and the pod never becomes ready, preventing a broken deployment).

---

## Integration points

### Caller permissions (IAM Org & Membership access matrix)

The router uses principal `notification-system`. Admitted routes (from `iam-org-membership`'s `notificationSystemAllowedRoutes`):
- `GET /api/v1/internal/tenants/:id/members` (I-21)
- `GET /api/v1/internal/tenants/:id/plan-context` (I-17)
- `GET /api/v1/internal/tenants/:id/locale` (I-9)
- `GET /api/v1/internal/users/:id/memberships` (I-8) — admitted but currently unused by the router

Verified in `iam-org-membership`'s `TestNotificationSystemAllowedRoutes_StableKeys`. Do not call any other IAM route from the router without updating that test.

### Notification-common dependency

`notification-common` is a Go module dependency (not a service). It provides:
- The catalog of 67 `CatalogRule` entries (type_code → channel set, recipient strategy, collapse rules, urgency)
- The channel registry (which channels require which credential types)
- Shared store queries ST-1..ST-5 (used by notification-api and notification-jobs — not directly by the router's SQL, but the router's schema is defined by notification-common)
- Base schema migration (`000000_initial_schema`) — applied by notification-api's Helm hook

When `notification-common` ships a new catalog version, `notification-router`'s `go.mod` must be bumped and the service redeployed.
