# Metric Registry

Generated from `internal/adapter/outbound/metrics/registry.go`. Run `make metrics-inventory` to regenerate from a live scrape.

**Last updated:** 2026-12-16 (LLD v0.1.0 — pre-deployment, registry is design-time)

---

## Tier-1 metrics (platform_*)

Emitted by shared libraries; no registration required in this service.

| Metric | Type | Labels | Source |
|---|---|---|---|
| `platform_duplicate_messages_total` | Counter | `queue, event_type` | `platform-events/v2` inbox |
| `platform_dlq_messages_total` | Counter | `operation, event_type, reason` | `platform-events/v2` DLQ publisher |
| `platform_dependency_request_seconds` | Histogram | `dependency, operation, outcome` | `platform-gincommon/v2` httpx transport |
| `platform_outbox_relay_total` | Counter | `topic, outcome` | `platform-events/v2` outbox runner |

---

## Tier-3 metrics (notification_router_*)

All metrics are preregistered at startup via `gincommon.NewCounterVec` / `gincommon.NewHistogramVec`.

### Counters

| Metric | Labels | Buckets / Notes | Description |
|---|---|---|---|
| `notification_router_events_consumed_total` | `queue, event_type, outcome` | outcome ∈ `processed`, `no_rule`, `dedup_skip`, `schema_invalid`, `tenant_gate`, `user_gate`, `collapse_absorbed` | One data point per consumed SQS message |
| `notification_router_recipient_unresolved_total` | `type_code, reason` | reason ∈ `empty_roster`, `roster_unavailable`, `all_inactive`, `no_billing_contact`, `billing_unavailable`, `payload_missing_user` | Events where recipient resolution returned 0 users |
| `notification_router_notifications_created_total` | `type_code` | — | Notification rows inserted (ON CONFLICT DO NOTHING — only new rows) |
| `notification_router_deliveries_created_total` | `type_code, channel` | channel ∈ `inbox`, `email`, `push`, `slack`, `teams` | Delivery rows written per channel |
| `notification_router_collapse_hit_total` | `type_code` | — | Events collapsed into existing unread notifications |
| `notification_router_hold_created_total` | `type_code` | — | Delivery rows written as `held` (cascade hold) |
| `notification_router_outbox_relay_published_total` | `event_type, topic` | event_type ∈ `NotificationCreated`, `NotificationRead`, `EmailDeliveryRequested`, `PushDeliveryRequested`, `SlackDeliveryRequested`, `TeamsDeliveryRequested` | Events published by the outbox runner |
| `notification_router_consumer_stall_total` | `queue` | — | Consumer heartbeat detected a queue stalled > 2× poll interval |
| `notification_router_inbox_claim_total` | `outcome` | outcome ∈ `claimed`, `duplicate` | Inbox `processed_events` insert outcomes |

### Histograms

| Metric | Labels | Buckets | Description |
|---|---|---|---|
| `notification_router_outbox_relay_lag_seconds` | — | `.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30` | Time between outbox row `created_at` and relay publish; p95 target ≤ 5 s |
| `notification_router_external_call_duration_seconds` | `dependency, operation, outcome` | `.005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5` | Duration of outbound HTTP calls to IAM/User Profile/Billing/Tender |
| `notification_router_event_processing_seconds` | `queue, outcome` | `.01, .025, .05, .1, .25, .5, 1, 2, 5` | Total handler duration from SQS receive to DB commit; p99 target ≤ 2 s |

---

## Cardinality notes

- `notification_router_events_consumed_total` — `queue` has 9 values, `event_type` has ~50 known values + unknown, `outcome` has 7 values → ~3150 max series. Acceptable.
- `notification_router_deliveries_created_total` — `type_code` has 67 values, `channel` has 5 values → 335 max series. Acceptable.
- `notification_router_external_call_duration_seconds` — `dependency` has 4 values, `operation` has 6, `outcome` has 5 → 120 max series. Acceptable.
- **Forbidden:** constructing label values from dynamic strings (user IDs, tenant IDs, event payloads). All label values must be from the constant sets above.

---

## Retired metrics

None in v0.1.0 (initial design).
