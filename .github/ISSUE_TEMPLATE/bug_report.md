---
name: Bug report
about: Report a defect in notification-router's event processing, outbox relay, or invariant behaviour
title: '[BUG] '
labels: bug
assignees: ''
---

## Description

A clear description of the bug and its observed impact (e.g. duplicate notifications, missing deliveries, DLQ spike, outbox lag).

## Which invariant or flow is affected?

- [ ] DEDUP-1 — inbox dedup (duplicate notification rows)
- [ ] IDEMP-1/2 — UUIDv5 ID determinism
- [ ] ATOMIC-1 — notifications + deliveries + outbox not written atomically
- [ ] OUTBOX-1 — outbox relay not publishing
- [ ] COLLAPSE-1/2 — collapse logic
- [ ] HOLD-1/2 — cascade hold
- [ ] TENANT-GATE-1 — tenant policy gate
- [ ] USER-GATE-1 — user activity gate
- [ ] RLS-1..6 — tenant isolation / GUC leak
- [ ] Other / unknown

## Steps to reproduce

1. Which queue / event type triggered the bug?
2. What was the event payload (redact PII)?
3. What was observed in the database / Valkey / metrics?

## Expected behaviour

What should have happened (e.g. exactly one `notifications` row for the given `(source_event_id, user_id, type_code)`).

## Observed behaviour

What actually happened (e.g. two rows, or no row, or no `notification_deliveries` rows).

## Environment

- Service version / commit SHA:
- Environment (dev/staging/prod):
- Queue:
- Approximate time (UTC):

## Relevant metrics / logs

```
# Paste relevant metric values or log lines (redact PII / credentials)
```

## Additional context

Link to DLQ message, CloudWatch log stream, or Grafana dashboard screenshot.
