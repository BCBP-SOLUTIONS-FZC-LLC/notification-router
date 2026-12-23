# Observability

`notification-router` follows the **XpertPMS three-tier metric hierarchy** as defined by the Platform Observability Standard and enforced by `make metrics-lint`.

---

## Three-tier metric hierarchy

| Tier | Prefix | Owned by | How emitted |
|---|---|---|---|
| Tier 1 | `platform_*` | `platform-events/v2`, `platform-gincommon/v2` | Automatically by shared libraries |
| Tier 2 | (none in this service) | IAM-domain or cross-domain shared | N/A — this service has no Tier-2 metrics |
| Tier 3 | `notification_router_*` | This service | `internal/adapter/outbound/metrics/` |

This service does **not** expose `iam_*` Tier-2 metrics. It is in the Notification domain. Any cross-domain metrics would use a `notification_*` Tier-2 prefix if introduced — but none are defined in v0.1.

---

## How metrics are served

`notification-router` has no Gin HTTP server. Metrics are served on `METRICS_PORT` (default 9090) via a minimal `net/http` mux registered in `cmd/router/main.go`:

```go
mux := http.NewServeMux()
mux.Handle("/metrics", gincommon.MetricsHandler())
go http.ListenAndServe(fmt.Sprintf(":%s", os.Getenv("METRICS_PORT")), mux)
```

Prometheus scrapes this endpoint. The Kubernetes Service object exposes port 9090 with `name: metrics` and the standard `prometheus.io/scrape: "true"` annotation.

---

## Tier-1 metrics (from shared libraries)

These are emitted automatically — no code required in this service.

| Metric | Library | Description |
|---|---|---|
| `platform_duplicate_messages_total{queue,event_type}` | `platform-events/v2` | SQS messages already in `processed_events` |
| `platform_dlq_messages_total{operation,event_type,reason}` | `platform-events/v2` | Messages forwarded to DLQ |
| `platform_dependency_request_seconds{dependency,operation,outcome}` | `platform-gincommon/v2` | Outbound HTTP calls (histogram) |
| `platform_outbox_relay_total{topic,outcome}` | `platform-events/v2` | Outbox runner publish attempts |

---

## Tier-3 metrics (service-unique)

All `notification_router_*` metrics are defined in `internal/adapter/outbound/metrics/registry.go` and `business.go`. Full table with types, label sets, and buckets: [`metric-registry.md`](metric-registry.md).

The service does **not** export business gauges via ticker goroutines (unlike org-membership's 5 gauge exporters). DLQ depth and queue depth are read from SQS CloudWatch rather than Prometheus.

---

## Metric label conventions

- `queue` — short queue name without the `-q` suffix: `auth`, `membership`, `tenant`, `user`, `delegation`, `workflow`, `tender`, `billing`, `llm`
- `event_type` — the CloudEvents `type` string from the envelope (e.g. `iam.auth.events.PasswordReset`)
- `type_code` — the notification catalog type code (e.g. `auth.password_reset`, `work.task_assigned`)
- `channel` — `inbox` | `email` | `push` | `slack` | `teams`
- `outcome` — `ok` | `error` | `timeout` | `not_found` for external calls; `processed` | `dedup_skip` | `no_rule` | `schema_invalid` | `tenant_gate` | `user_gate` for consumed events
- `dependency` — `iam_org_membership` | `user_profile` | `tender` | `billing`
- `operation` — `get_plan_context` | `get_roster` | `get_locale` | `batch_notification_context` | `get_billing_contact` | `get_tender_context`
- `topic` — `notification_events` | `notification_dispatch`

Label values are **constants** defined in `internal/adapter/outbound/metrics/labels.go`. Never construct label values from dynamic strings.

---

## make targets

| Target | Description |
|---|---|
| `make metrics-lint` | Scrape `/metrics`, check all labels match the registry, assert no undeclared metrics |
| `make metrics-inventory` | Regenerate `docs/observability/metric-registry.md` from the live scrape |

Both targets run against a locally started instance (`make docker-up && make run`).

---

## Dashboards and alerts

The Grafana dashboard for this service (`dashboards/notification-router.json`, provisioned by the platform observability team) has four panes:
1. **Event throughput** — `events_consumed_total` rate by queue and outcome
2. **Delivery funnel** — notifications created → deliveries created per channel
3. **Outbox relay** — relay lag histogram + relay published rate
4. **External calls** — `external_call_duration_seconds` by dependency and outcome

Alert rules are managed in `deploy/helm/templates/prometheusrule.yaml`. See [`runbooks.md`](runbooks.md) for per-alert response procedures.
