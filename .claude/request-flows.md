# Request Flows

## 8.1 Standard event processing (RouterService.ProcessEvent)

This flow applies to every event consumed from every intake queue. Steps are sequential within a single goroutine per message.

```
SQS receive (platform-events/v2 consumer)
  │
  ▼
sqspipeline.Handler
  ├─ DLQ router (routeRejectsToDLQ)
  ├─ consumer span (port.WrapConsumerSpan — OTel)
  ├─ validateConsumed (Glue schema decode already done by GlueDecodeCodec)
  └─ consumer.Handle(ctx, envelope)
       │
       ▼
  consumer.processOnce(ctx, txRunner, inbox, eventID, "notification-router", fn)
       │  ← DEDUP-1: inbox claim is first write; duplicate waits on lock → ErrDeduplicateSkip
       │
       ▼
  RouterService.ProcessEvent(ctx, envelope)
  │
  ├─ 1. ValidateSchema
  │      └─ Validate parsed payload against notification-common schema
  │         On fail: return ErrSchemaInvalid → sqspipeline DLQ forwards + acks
  │
  ├─ 2. LookupCatalogRule
  │      └─ CatalogService.RuleForType(envelope.Type)
  │         On miss: return ErrCatalogMiss → consumer acks, outcome=no_rule
  │
  ├─ 3. ResolveRecipients
  │      └─ RecipientService.Resolve(ctx, rule, envelope)
  │         Sources: payload.user_id / payload.recipient_ids / IAM I-21 roster / billing contact
  │         Filter: USER-GATE-1 (active only; two exceptions)
  │         Cache: notif:roster:* (60s), notif:billing-contact:* (300s)
  │         On empty: return ErrAllRecipientsUnresolved → consumer acks, outcome=user_gate
  │
  ├─ 4. LoadContactAndPreferences
  │      └─ User Profile batch (up to 100 / call) → notif:contact:*, notif:prefs:* (300s/60s)
  │         On error: fail open (no contact → no channel deliveries for affected users)
  │
  ├─ 5. ApplyTenantPolicy (TENANT-GATE-1)
  │      └─ Read notif:tenant:<id> (300s) → IAM I-17 on miss
  │         Suspended/trial_expired: filter to billing+tenant+auth type families
  │         If 0 recipients remain: ack, outcome=tenant_gate
  │
  ├─ 6. ApplyUrgencyGate
  │      └─ Resolve effective urgency (catalog rule + tenant override)
  │         Drop if urgency < tenant minimum_urgency
  │
  ├─ 7. CheckCollapse (COLLAPSE-1/2) — per recipient
  │      └─ CollapseService.CheckCollapse(ctx, tenantID, userID, collapseKey, eventTime)
  │         SELECT … FOR UPDATE WHERE collapse_key=? AND read_at IS NULL
  │           AND created_at > eventTime - COLLAPSE_WINDOW
  │         Hit: UPDATE collapse_count++; mark recipient as collapsed → no new rows for this recipient
  │
  └─ 8. WriteTx (ATOMIC-1) — one RunInTx for all non-collapsed recipients
         │
         ├─ Inbox claim (first stmt — DEDUP-1 start-of-tx, already claimed in processOnce outer tx)
         │   Note: processOnce wraps the entire RouterService.ProcessEvent in one tx including this
         │
         ├─ For each non-collapsed recipient:
         │   a. NotificationRepository.Insert (IDEMP-1 — ON CONFLICT DO NOTHING)
         │   b. HoldService.ShouldHold(ctx, tenantID, userID)
         │      └─ Check notif:cascade:<tenant>:<user> in Valkey
         │         If held:
         │           DeliveryRepository.Insert(inbox_delivery, status=pending)
         │           DeliveryRepository.Insert(*_delivery, status=held, hold_until=CASCADE_HOLD_TTL)
         │           NO outbox.EnqueueOrdered for held deliveries (HOLD-1)
         │         If not held:
         │           DeliveryRepository.Insert(inbox_delivery, status=pending)
         │           DeliveryRepository.InsertBatch(channel_deliveries, status=pending) (IDEMP-2)
         │           outbox.EnqueueOrdered(<Channel>DeliveryRequested, tenant_id/notification_id)
         │   c. outbox.EnqueueOrdered(NotificationCreated, tenant_id/notification_id)
         │
         └─ COMMIT

  ▼
  9. Post-commit: IncrUnread
     └─ For each recipient with inbox delivery:
        INCR notif:unread:<tenant_id>:<user_id> in Valkey
        On Valkey error: log + count, do NOT fail the event (counter corrected on next API read)
```

**Metric:** `notification_router_events_consumed_total{queue=<q>, event_type=<t>, outcome=processed}` on success.

---

## Full 11-step processing pipeline (LLD §5.2)

Steps 1–3 (ValidateSchema → DeduplicateInbox → LookupCatalogRule) are handled by sqspipeline and the inbox claim — documented separately.

Steps 4–11 run inside `RouterService.process()` and `writeRecipient()`:

**Step 4 — ResolveRecipients**

| Selector | IAM/external call | Valkey cache |
|---|---|---|
| `SelectorPayloadUserID` | none | none |
| `SelectorPayloadRecipientIDs` | none | none |
| `SelectorRoleRoster` | I-21 `GET /members?role=<role>` | `notif:roster:<id>:<role>` (60 s) |
| `SelectorDeptRoster` | I-21 `GET /members?dept_id=<id>` | `notif:roster:<id>:dept:<id>` (60 s) |
| `SelectorAllUsers` | I-21 `GET /members` | `notif:roster:<id>:all` (60 s) |
| `SelectorBillingContact` | B-I2 `GET /billing-contact` | — (not cached, encrypted bytes) |
| `SelectorTenderContext` | Tender `GET /notifications/context/:id` | — (per-tender, no cache) |

**Step 5 — LoadContactsWithCache**

Calls User Profile `POST /internal/users/notification-context` (batch ≤100). Caches at `notif:contact:<user_id>` (300 s). Falls back to stub contact (inbox-only) on miss/error.

**Step 6 — ApplyTenantPolicy (TENANT-GATE-1)**

Reads `notif:tenant:<id>` cache (300 s) → IAM I-17 on miss. `suspended`/`trial_expired`: allow `billing.*`, `tenant.*`, `security.*` only. `cancelled`: additionally block `work.*`. Fail-open if IAM unavailable.

**Step 7 — ApplyUrgencyGate**

Drops event when `rule.Urgency < TenantSettings.MinUrgency`. Normal urgency always passes.

**Step 8 — ApplySelfActionSuppression**

If `actorIDFromEnv(env) == recipient.user_id` and `!rule.Mandatory`: suppress external channel deliveries. Inbox row still written.

**Step 9 — ApplyCollapse (COLLAPSE-1)**

`NotificationRepository.FindForCollapse SELECT … FOR UPDATE` within `COLLAPSE_WINDOW` (default 300 s). InsertOrCollapse: on hit, `UPDATE collapse_count++`; on miss, `INSERT`.

**Step 10 — WriteTx (ATOMIC-1)**

One `RunInTx` for the entire event. Per recipient:
- a. `INSERT notifications ON CONFLICT DO NOTHING` (IDEMP-1)
- b. Check cascade hold (HOLD-1): read `notif:cascade:<tenant>:<user>` via `port.CascadeHoldKey`; held deliveries → `status='held'`
- c. `INSERT notification_deliveries` per channel `ON CONFLICT DO NOTHING` (IDEMP-2)
- d. `EnqueueOrdered(NotificationCreated, tenant_id/notification_id)` — skipped for `inbox:false` types
- e. `EnqueueOrdered(<Channel>DeliveryRequested)` for each non-held external delivery

**Step 11 — IncrUnread (post-commit)**

`cache.Incr(notif:unread:<tenant>:<user>)`. Fail-open.

---

## 8.2 Cascade hold flow (MembershipRevoked)

Triggered when `membership_consumer.go` handles `MembershipRevoked` from `membership-notification-q`.

```
1. Consumer receives MembershipRevoked{tenant_id, user_id, actor_id}

2. HoldService.MarkCascadeHold(ctx, tenant_id, user_id)
   └─ SET notif:cascade:<tenant_id>:<user_id> EX CASCADE_HOLD_TTL (default 120s)

3. RouterService.ProcessEvent(ctx, MembershipRevoked_envelope)
   └─ Catalog rule: type_code = "membership.access.removed_from_tenant"
   └─ Recipient: the removed user_id (USER-GATE-1 exception — always delivered)
   └─ WriteTx:
      ├─ INSERT notifications (the removal notification for the removed user)
      ├─ INSERT notification_deliveries (inbox: status=pending; email/push: status=pending)
      │   Note: removed user's OWN removal notification is NOT held
      └─ outbox.EnqueueOrdered(NotificationCreated + EmailDeliveryRequested + ...)

4. Subsequent events for user_id within CASCADE_HOLD_TTL window:
   └─ HoldService.ShouldHold → true (Valkey key `port.CascadeHoldKey(tenant_id, user_id)` still present)
   └─ WriteTx writes channel deliveries as status='held', hold_until=now()+CASCADE_HOLD_TTL
   └─ NO dispatch outbox rows for held deliveries (HOLD-1)

5. After CASCADE_HOLD_TTL expires (or notification-jobs held-release CronJob runs):
   └─ notification-jobs queries idx_deliveries_held (hold_until < now() AND status='held')
   └─ Re-checks membership status via IAM I-15
   └─ If still not active: UPDATE status='suppressed'
   └─ If active again (reactivated): UPDATE status='pending' + enqueue dispatch outbox row
```

**Metric:** `notification_router_hold_created_total{type_code}` incremented per held delivery row.

---

## 8.3 Outbox relay flow (OUTBOX-1)

The outbox runner is started once in `cmd/router/main.go` and runs continuously, polling the `outbox_events` table.

```
outbox runner (platform-events/v2)
  │  POLL every OUTBOX_POLL_INTERVAL (default 1s)
  │  SELECT FROM outbox_events WHERE processed_at IS NULL
  │    ORDER BY ordering_key, created_at LIMIT OUTBOX_BATCH_SIZE
  │
  ▼ For each outbox row:
  RoutingPublisher.Publish(ctx, envelope)
    └─ domain.TopicForEvent(envelope.Type)
       ├─ NotificationCreated / NotificationRead → notification.events SNS
       └─ EmailDeliveryRequested / PushDeliveryRequested /
          SlackDeliveryRequested / TeamsDeliveryRequested → notification-dispatch SNS

  GlueCodec.Encode(envelope) → SNS Publish (with 18-byte Glue header)
  On success: UPDATE outbox_events SET processed_at=now()
  On failure: increment attempt_count; move to outbox_dead_letters after max attempts

  Metric: notification_router_outbox_relay_published_total{event_type, topic}
  Metric: notification_router_outbox_relay_lag_seconds (time between created_at and now())
```

**Key constraint (OUTBOX-2):** `outbox.EnqueueOrdered` keys on `tenant_id/notification_id`. The runner processes rows in `(ordering_key, created_at)` order, ensuring `NotificationCreated` and `<Channel>DeliveryRequested` for the same notification are published in insert order. This prevents notification-dispatcher from attempting delivery before the creation event has been published.

---

## 8.4 TenantCreated — cache warm-only

`TenantCreated` is consumed from `tenant-notification-q` but does **not** write any notification rows. It is used only to prime the `notif:tenant:<id>` Valkey cache (call IAM I-17, store result) so that the tenant's first notification event (usually `TrialStarted` on the same queue) finds a warm cache.

```
1. Consumer receives TenantCreated{tenant_id}
2. processOnce: claim inbox
3. RouterService handles TenantCreated specially (before LookupCatalogRule):
   └─ Call IAM I-17 to get plan-context
   └─ SET notif:tenant:<id> in Valkey (300s TTL)
   └─ Return nil (no catalog lookup, no rows written)
4. consumer.Handle returns nil → ack
5. Metric: outcome=no_rule (re-using this outcome for the warm-only path; OQ-6 to rename)
```

---

## 8.5 UserUpdated — cache eviction

`UserUpdated` (email changed) is consumed from `user-notification-q`. It writes `user.email_changed` notifications for the affected user, and also invalidates the contact/prefs cache.

```
1. Consumer receives UserUpdated{tenant_id, user_id, email_changed: true}
2. processOnce: claim inbox
3. RouterService.ProcessEvent:
   └─ Catalog rule: "user.email_changed" (if email_changed == true; else no_rule)
   └─ Recipient: the event's user_id
   └─ WriteTx: INSERT notifications + notification_deliveries
4. Post-commit:
   └─ DEL notif:contact:<user_id> (invalidate contact cache)
   └─ DEL notif:prefs:<user_id> (invalidate prefs cache)
5. Next event for this user will re-fetch from User Profile with the updated email
```

---

## 8.6 Concurrency and race conditions

**Concurrent events for the same user:** Multiple SQS messages for the same `(source_event_id, user_id, type_code)` are handled by DEDUP-1 (inbox claim row lock). One transaction wins the claim; the other finds the existing row and returns `ErrDeduplicateSkip`.

**Concurrent events for the same user, different source_event_ids:** These produce different `notifications.id` values (UUIDv5 is per source_event_id). No conflict possible.

**Collapse race:** Two concurrent events for the same user+collapse_key within the collapse window. CollapseService uses `SELECT … FOR UPDATE` (COLLAPSE-2) — one transaction gets the lock, finds no existing row, inserts it; the second transaction sees the lock, waits, then finds the row and updates `collapse_count`. No double-insert.

**HPA scale-out during spike:** Multiple replicas process different SQS messages. Each message is processed by exactly one consumer replica (SQS visibility timeout ensures exclusivity). The `processed_events` inbox claim is a final safety net for any duplicate delivery.
