# Runbook: Outbox Dead Letter

**Alert:** `NotificationRouterOutboxDLQ` (see also [`observability/runbooks.md`](observability/runbooks.md#notificationrouteroutboxdlq))
**Severity:** Critical — domain events are being lost. notification-dispatcher will
not send emails/push/slack/teams for the affected notifications.

## Symptoms

- `platform_dlq_messages_total{service="notification-router",operation="outbox_publish"}` rising in Prometheus
- `NotificationCreated` or `*DeliveryRequested` events not reaching downstream consumers
- notification-dispatcher reports missing events

## Immediate Actions

1. Query dead-lettered rows (platform-events moves exhausted records to its own table):
   ```sql
   SELECT id, event_type, tenant_id, attempts, last_error, failed_at
   FROM outbox_dead_letters
   ORDER BY failed_at DESC
   LIMIT 20;
   ```
2. Inspect the failed event payload and `last_error` message.
3. Check Glue Schema Registry — is the schema `AVAILABLE`?
   ```bash
   make schema-verify
   ```
4. Check SNS topic ARNs (`SNS_TOPIC_NOTIFICATION_EVENTS_ARN`, `SNS_TOPIC_NOTIFICATION_DISPATCH_ARN`) are set and reachable.
5. Check pod IRSA role has `sns:Publish` on both topic ARNs (see `deploy/iam/policy.json`).

## Root Causes

| Cause | Indicator |
|---|---|
| Schema mismatch — published payload does not match registered Glue schema | `last_error` contains `SchemaVersionId` or `ValidationException` |
| SNS topic unreachable or wrong ARN | `last_error` contains `NoSuchEntity` or connection refused |
| IRSA missing `sns:Publish` | `last_error` contains `AuthorizationError` |
| Payload exceeds 256 KB SNS limit | `last_error` contains `MessageTooLong` |

## Resolution

**Schema mismatch:** fix the payload shape or re-register the schema via
`make schema-register`; then replay dead-lettered rows.

**Wrong ARN / missing permission:** fix Helm values or IAM policy and redeploy.

**To replay dead-lettered rows** — use platform-events' `outbox.Runner.ReprocessDeadLetters(ctx, limit)`.
Never hand-write SQL against `outbox_events` or `outbox_dead_letters` (check-outbox-access.sh gate).
A replayed record rejoins the back of its ordering key (`<tenant_id>/<notification_id>`).

**To replay a single event type:**
```go
runner.ReprocessDeadLettersWith(ctx, 100, outbox.DLQFilter{EventType: "NotificationCreated"})
```
