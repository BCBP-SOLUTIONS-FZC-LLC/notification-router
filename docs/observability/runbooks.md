# Alert Runbooks

Per-alert response procedures for `notification-router`. Alert rules are defined in `deploy/helm/templates/prometheusrule.yaml`.

---

## DLQ spike (`NotificationRouterDLQSpike`) {#dlq-spike}

**Condition:** `rate(platform_dlq_messages_total[5m]) > 10` on any `queue` label.
**Severity:** High.

### Diagnosis

1. Check which queue is spiking: `platform_dlq_messages_total` grouped by `queue`.
2. Check `notification_router_events_consumed_total{outcome="schema_invalid"}` — schema_invalid events always go to DLQ. If schema_invalid is spiking, a producer shipped a breaking schema change without registering it in Glue.
3. Check `notification_router_events_consumed_total{outcome!="schema_invalid"}` to distinguish DLQ from SQS RedrivePolicy exhaustion (non-schema errors redelivered 4× before DLQ).
4. Inspect the DLQ queue directly: `aws sqs receive-message --queue-url <dlq-url> --max-number-of-messages 10` — look at the `error_code` in the message attributes.
5. Check `notification_router_external_call_duration_seconds{outcome="error"}` — if an external dependency (IAM, DB) is erroring, messages may exhaust retries and land in DLQ.

### Response

**Schema_invalid spike:**
- Confirm the event type with the producing service team (IAM, Workflow, Tender, Billing, LLM).
- If the schema changed without a Glue registry update: the producing service must register the new schema version. This service cannot replay the DLQ until the schema is registered.
- DLQ messages can be replayed via `aws sqs send-message` once the schema is registered (DLQ messages retain the original payload).

**Redelivery exhaustion (non-schema):**
- If IAM or DB is the cause: resolve the dependency outage first, then replay DLQ.
- If the cause is unknown: pull 5–10 DLQ messages, decode the envelope, check the error log in CloudWatch (filter by `source_message_id`).
- DLQ messages are retained for 14 days. Do not replay blindly — check idempotency first (IDEMP-1 ensures replays are safe for notification rows, but verify the dependency is healthy).

---

## Outbox relay lag (`NotificationRouterOutboxLag`) {#outbox-lag}

**Condition:** `histogram_quantile(0.95, notification_router_outbox_relay_lag_seconds_bucket) > 30`.
**Severity:** High (deliveries are delayed; users do not receive email/push/slack/teams notifications).

### Diagnosis

1. Check `notification_router_outbox_relay_published_total` rate — is the outbox runner publishing at all? A flat rate means the runner is stalled.
2. Check if any replica is running: `kubectl get pods -n notification -l app=notification-router`. An HPA scale-down during a DLQ storm can leave zero runners temporarily.
3. Check for DB connectivity issues: `notification_router_external_call_duration_seconds{dependency="postgres",outcome="error"}` — if the pool is unavailable, the runner cannot read outbox rows.
4. Check SNS errors: AWS SNS CloudWatch `NumberOfNotificationsFailed` for `notification.events` and `notification-dispatch`.
5. Check `platform_outbox_relay_total{outcome="error"}` for publish failures.
6. Query the outbox directly (requires sysPool access): `SELECT count(*), max(created_at) FROM outbox_events WHERE processed_at IS NULL` — if stale rows are accumulating, the runner is not consuming them.

### Response

- If SNS is the bottleneck: check SNS service health (AWS Status page). The outbox runner retries with backoff; lag resolves automatically when SNS recovers.
- If DB is the bottleneck: resolve the DB connectivity issue. The runner will catch up automatically.
- If the runner is stalled (bug or crash loop): rolling restart: `kubectl rollout restart deployment/notification-router -n notification`. The runner restarts with the new pod and picks up from where it left off (outbox rows are persistent).
- If outbox rows are accumulating faster than the runner can process (genuine throughput spike): increase `OUTBOX_BATCH_SIZE` (via Helm, requires deployment). Consider increasing replica count manually beyond HPA max as a temporary measure.

---

## Recipient unresolved rate (`NotificationRouterRecipientUnresolved`) {#recipient-unresolved}

**Condition:** `rate(notification_router_recipient_unresolved_total[5m]) / rate(notification_router_events_consumed_total[5m]) > 0.05`.
**Severity:** Medium.

### Diagnosis

1. Break down by `reason` label: `notification_router_recipient_unresolved_total` by `reason`.
2. `roster_unavailable` — IAM I-21 is failing. Check `notification_router_external_call_duration_seconds{dependency="iam_org_membership",operation="get_roster",outcome="error"}`.
3. `empty_roster` — the role or department has no members in this tenant. This may be expected (a newly created tenant with no dept members for a tender type). Check `type_code` label to understand which notification types are affected.
4. `all_inactive` — all resolved users have suspended/left status. Check if there was a bulk membership removal event that preceded this.
5. `no_billing_contact` or `billing_unavailable` — Billing B-I2 is down or the tenant has no billing contact record. Check Billing service health.

### Response

- **IAM outage (`roster_unavailable`):** Events are acked (fail-open), no retry. If IAM recovers within the SQS message visibility timeout (30 s), redelivery catches up automatically. For a prolonged IAM outage (>30 s × 4 redeliveries = 2 min), events may be acked with `user_gate` outcome and no notification written — this is a data loss scenario for roster-based notifications during the outage. Notify the on-call IAM team.
- **Expected empty roster (`empty_roster`):** This is not an alert-worthy condition if scoped to specific type_codes and tenant sizes. Silence the alert for the specific `type_code` or raise the threshold if this is a known configuration state.
- **Billing unavailable (`billing_unavailable`):** Billing contact is fail-open. Users still receive inbox/email/push/slack/teams deliveries. Only the billing contact email is missed. Notify the Billing on-call team.

---

## Schema invalid spike (`NotificationRouterSchemaInvalidSpike`) {#schema-invalid}

**Condition:** `rate(notification_router_events_consumed_total{outcome="schema_invalid"}[5m]) > 5`.
**Severity:** Critical (data loss — affected events go to DLQ permanently).

### Diagnosis

1. Check `notification_router_events_consumed_total{outcome="schema_invalid"}` by `queue` and `event_type` — which producer is sending invalid events?
2. Check if the producer recently deployed a schema change without updating the Glue Schema Registry.
3. Pull 2–3 DLQ messages from the affected queue's DLQ to inspect the payload: `aws sqs receive-message --queue-url <dlq-url>`.
4. Compare the payload against the last registered schema in Glue: `aws glue get-schema-version --schema-id Registry=<arn>,SchemaName=<name> --schema-version-number VersionNumber=<latest>`.

### Response

This alert always indicates a **producer-side schema regression** (or a Glue registry drift). The notification router cannot unilaterally fix this.

**Immediate:**
- Contact the team responsible for the producing service (IAM, Workflow, Tender, Billing, or LLM).
- Do NOT rollback the router — the schema validation is intentional and correct.
- DLQ messages are retained for 14 days. No data is permanently lost yet.

**Resolution path:**
1. The producing service must either (a) roll back its schema change, or (b) register the new schema version in Glue and update the router's consumed-schema JSON in `internal/adapter/outbound/eventbus/schemas/`.
2. Once the schema is consistent: run `make schema-verify` to confirm all consumed schemas are AVAILABLE in Glue.
3. Replay DLQ messages: `aws sqs send-message --queue-url <source-queue-url> --message-body "$(aws sqs receive-message --queue-url <dlq-url> | jq -r '.Messages[0].Body')"` (repeat per message).
4. Verify `notification_router_events_consumed_total{outcome="schema_invalid"}` returns to zero.
