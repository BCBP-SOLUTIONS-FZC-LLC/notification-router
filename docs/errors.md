# Error Code Catalogue

`notification-router` has no HTTP surface — it emits no RFC 9457 problem responses. All errors are internal event-processing outcomes recorded in metrics, logs, and (for permanent failures) forwarded to DLQs.

This catalogue is the source of truth for structured error codes used in:
- `notification_router_events_consumed_total{outcome=<code>}` metric label values
- `notification_router_external_call_duration_seconds{outcome=<code>}` label values
- Structured log fields (`error_code`, `reason`)
- `notification_router_recipient_unresolved_total{reason=<code>}` label values

---

## Event processing outcomes (consumed_total outcome label)

| Code | Category | Meaning | Disposition |
|---|---|---|---|
| `processed` | Success | Event fully processed — notification rows written, outbox enqueued | Ack |
| `dedup_skip` | Expected | Event already claimed in `processed_events`; redelivery absorbed | Ack (no DLQ) |
| `no_rule` | Expected | No catalog rule exists for this `event_type` / `type_code` combination — event acknowledged, no rows written | Ack (no DLQ; prevents DLQ churn on new event types not yet in catalog) |
| `schema_invalid` | Permanent | Payload does not conform to the registered Glue schema definition — cannot safely parse or project | DLQ forward, then ack |
| `tenant_gate` | Expected | Tenant is `suspended` or `trial_expired` and the notification type is not in the allowed-through set (`billing.*`, `tenant.*`, `auth.*`) | Ack |
| `user_gate` | Expected | Zero eligible recipients after USER-GATE-1 filtering (no active users resolved) | Ack |
| `collapse_absorbed` | Success | Event collapsed into an existing unread notification row (`collapse_count` incremented); no new row written | Ack |

---

## Recipient resolution reasons (recipient_unresolved_total reason label)

| Code | Meaning |
|---|---|
| `empty_roster` | IAM I-21 returned an empty member list for the requested role or department |
| `roster_unavailable` | IAM I-21 call failed; fail-open path taken; resulted in zero recipients |
| `all_inactive` | Recipients resolved from payload but all have `suspended` or `left` membership status |
| `no_billing_contact` | Catalog rule required billing contact but B-I2 returned no contact |
| `billing_unavailable` | Billing B-I2 call failed; billing contact delivery skipped |
| `payload_missing_user` | Catalog rule expected `payload.user_id` but field was absent or null |

---

## External call outcomes (external_call_duration_seconds outcome label)

| Code | Meaning |
|---|---|
| `ok` | HTTP 2xx — call succeeded |
| `not_found` | HTTP 404 — resource does not exist (tenant not found, user not found) |
| `timeout` | Context deadline exceeded before response received |
| `circuit_open` | Circuit breaker open (not yet implemented — reserved for future) |
| `error` | Any other non-2xx response or transport error |

---

## Transient infrastructure errors (log field error_code)

These codes appear only in structured logs, never in metric labels (they cause SQS redelivery, not a stable outcome).

| Code | Meaning | Trigger |
|---|---|---|
| `db_unavailable` | Postgres pool returned SQLSTATE 08/53/57/58 or pool closed | `pgcommon.IsDBUnavailable` |
| `tx_conflict` | Serialization failure or deadlock exhausted pgcommon retries | SQLSTATE 40001/40P01 after retries |
| `outbox_enqueue_failed` | `outbox.EnqueueOrdered` returned error; transaction rolled back | outbox write error |
| `inbox_claim_failed` | `inbox.Store.Process` returned error; transaction rolled back | inbox write error |
| `valkey_unavailable` | go-redis returned connection error | Cache operations (non-fatal for most keys) |
| `kms_encrypt_failed` | AWS KMS encryption of `target_address_enc` failed | `NotificationDelivery` write for billing contact |

---

## Permanent errors (DLQ)

The only outcome that results in DLQ forwarding is `schema_invalid`. All other failures either:
- Result in a benign ack (expected outcomes above), or
- Return an error from the handler → platform-events redelivers up to `SQS_MAX_RECEIVE_COUNT` (4) times → 5th attempt goes to DLQ automatically via SQS RedrivePolicy.

A `schema_invalid` event is DLQ-forwarded by the sqspipeline's `DLQPublisher.SendToDLQ` and immediately acked on the source queue — it will never succeed on retry since the payload is structurally invalid.

---

## Error sentinels (domain package)

Defined in `internal/core/domain/errors.go`:

| Sentinel | Meaning |
|---|---|
| `ErrCatalogMiss` | No catalog rule for the given type_code |
| `ErrSchemaInvalid` | Payload failed schema validation |
| `ErrTenantGated` | Event suppressed by TENANT-GATE-1 |
| `ErrUserGated` | Zero recipients after USER-GATE-1 filter |
| `ErrAllRecipientsUnresolved` | Recipient resolution returned empty set |
| `ErrDeduplicateSkip` | Inbox claim found existing row (not an error — signals early return) |
| `ErrCollapseAbsorbed` | Collapse hit detected — signals early return without new row |
