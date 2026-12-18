## Summary

<!-- 1–3 bullet points describing what this PR does and why -->

## Type of change

- [ ] Bug fix (invariant violation, processing error, metric label mismatch)
- [ ] New notification type (new type_code, new event handler)
- [ ] New queue (new SQS intake queue)
- [ ] New outbound dependency (new HTTP client adapter)
- [ ] Refactor / performance improvement
- [ ] Documentation only
- [ ] CI / tooling

## Invariant checklist

- [ ] I ran `make ci` locally (or at minimum `make fmt-check vet lint arch-lint test-unit`)
- [ ] I ran the invariant-reviewer agent against `git diff main...HEAD > /tmp/review.diff` and found no violations (or explained any findings below)
- [ ] RLS-6: no session-scoped `SET app.tenant_id` added (CI grep covers this)
- [ ] DEDUP-1: any new consumer wraps domain logic in `processOnce`; inbox claim is first write
- [ ] IDEMP-1/2: `notifications.id` uses `domain.NewNotificationID`; `notification_deliveries.id` uses `domain.NewDeliveryID` — no `uuid.New()` for these fields
- [ ] ATOMIC-1: notifications + deliveries + outbox written in one `RunInTx`
- [ ] OUTBOX-1: `outbox.EnqueueOrdered` only in `eventbus/publisher.go`; no new outbox runner started
- [ ] HOLD-1: cascade hold deliveries written as `held`; no dispatch outbox row for held rows
- [ ] No migration files added to this repo (migrations owned by notification-common)

## Docs checklist

- [ ] `CHANGELOG.md` updated under `[Unreleased]` with a dated entry
- [ ] If queue names, metric names, event types, Valkey keys, or env vars changed: docs-consistency-reviewer ran clean
- [ ] If outbound contracts changed: contract-checker ran against affected sibling repos

## New notification type (if applicable)

- type_code: 
- Source queue: 
- Catalog rule added in notification-common PR#: 
- Unit test covers: happy path / no_rule / dedup_skip / tenant_gate

## Testing

- [ ] `make test-unit` passes
- [ ] `make test-postgres` passes (required for any RLS or idempotency change)
- [ ] `make test-integration` passes (required for any outbox or consumer pipeline change)
- [ ] `make schema-verify` passes (required if consumed schemas changed)

## Reviewer notes

<!-- Anything the reviewer should pay special attention to -->
