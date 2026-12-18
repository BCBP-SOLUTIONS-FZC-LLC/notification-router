---
name: Feature request
about: Propose a new notification type, new channel, new queue, or processing behaviour change
title: '[FEAT] '
labels: enhancement
assignees: ''
---

## Summary

What do you want to add or change in `notification-router`?

## Motivation

Why is this needed? Which user story or domain event does it support?

## Proposed change

### New notification type (if applicable)

- **type_code:** `<domain>.<event_noun>` (e.g. `work.task_escalated`)
- **Source queue:** which intake queue carries this event?
- **Source event type:** CloudEvents `type` from the producing service
- **Recipient strategy:** payload.user_id / role roster (I-21) / department roster / billing contact
- **Channels:** inbox | email | push | slack | teams
- **Collapse key:** NULL or `<prefix>:<subject_id>`
- **Urgency:** low | normal | high | critical
- **Is TENANT-GATE-1 exempt?** (should suspended tenants receive this type?)
- **Is USER-GATE-1 exception?** (should non-active users receive this?)

### New queue (if applicable)

- **Queue name:** `<producer>-notification-q`
- **SNS topic:** `<producer>.events`
- **Filter policy:** which event types?
- **DLQ name:** `<producer>-notification-dlq`

### Implementation notes

What changes are needed in this repo?
- [ ] `internal/core/domain/event_payloads.go` — new payload struct
- [ ] `internal/adapter/inbound/consumer/<producer>_consumer.go` — new or updated consumer
- [ ] `internal/adapter/outbound/eventbus/schemas/<event_type>.json` — new consumed schema
- [ ] `.claude/intake-queues-events.md` — updated event catalogue
- [ ] `docs/lld/lld-notification-router.md` — updated §5.2

**notification-common dependency:** Does this require a new catalog rule in `notification-common`? (New `type_code` requires a migration in that repo first.)

## Acceptance criteria

- [ ] Unit test in `test/unit/router_service_test.go` covering the happy path, `no_rule` outcome, and `dedup_skip`
- [ ] `make schema-verify` passes (new consumed schema registered in Glue)
- [ ] `CHANGELOG.md` updated under `[Unreleased]`
- [ ] `.claude/intake-queues-events.md` updated

## Alternatives considered

Any alternative approaches considered and why they were rejected.
