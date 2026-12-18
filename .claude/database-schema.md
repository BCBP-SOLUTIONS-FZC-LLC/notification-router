# Database Schema

Refines Notification HLD v0.32. Database `notification` on shared RDS PostgreSQL (Multi-AZ, PgBouncer transaction pooling). Pool: `pgcommon.NewPool(MinConns: 0, MaxConns: 10–20, GUCProvider: pgcommon.GUCSetFromContext)`.

**Schema ownership:** `notification-common` owns the consolidated base migration (`000000_initial_schema`) which creates all tables, enums, functions, RLS policies, and grants. `notification-router` runs `RUN_MIGRATIONS=false` always — it never calls `MigrateSchema`. Do not add migration files to this repository.

**DB role:** `notification_router` (application role):
- `SELECT` on `tenant_notification_settings`, `email_suppressions`, `push_devices`, `chat_integrations`, `chat_user_links`
- `INSERT` on `notifications`, `notification_deliveries`
- `INSERT`, `SELECT`, `DELETE` on `outbox_events`, `processed_events` (platform-events)
- **NOT** `UPDATE` or `DELETE` on `notifications` or `notification_deliveries` (router is append-only; updates are owned by notification-api and notification-jobs)

---

## Enumerations

```sql
CREATE TYPE notif_urgency  AS ENUM ('low', 'normal', 'high', 'critical');
CREATE TYPE notif_channel  AS ENUM ('inbox', 'email', 'push', 'slack', 'teams');
CREATE TYPE delivery_status AS ENUM ('pending', 'held', 'sent', 'failed', 'suppressed');
```

Defined in `notification-common`'s base migration. Never edited by this service.

---

## Tables

### `notifications` (sole writer: notification-router)

```sql
CREATE TABLE notifications (
  id               uuid          NOT NULL,
  tenant_id        uuid          NOT NULL,  -- RLS key
  user_id          uuid          NOT NULL,
  type_code        text          NOT NULL,  -- 67 values from notification-common catalog
  urgency          notif_urgency NOT NULL,
  source_event_id  uuid          NOT NULL,  -- CloudEvents id from the producing service
  collapse_key     text,                    -- NULL if no collapse rule for this type
  collapse_count   int           NOT NULL DEFAULT 1,
  title            text          NOT NULL,
  body             text          NOT NULL,
  deep_link        text,
  subject_ref      jsonb         NOT NULL DEFAULT '{}',
  created_at       timestamptz   NOT NULL,  -- source event's CloudEvents `time`, not now()
  read_at          timestamptz,
  archived_at      timestamptz,
  PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

-- Partial index for collapse detection (COLLAPSE-1):
CREATE INDEX idx_notifications_collapse
  ON notifications (tenant_id, user_id, collapse_key, created_at)
  WHERE read_at IS NULL AND collapse_key IS NOT NULL;

-- Index for notification-api inbox reads:
CREATE INDEX idx_notifications_inbox
  ON notifications (tenant_id, user_id, created_at DESC)
  WHERE archived_at IS NULL;
```

**ID derivation (IDEMP-1):** `id = UUIDv5(namespace_oid, source_event_id || ":" || user_id || ":" || type_code)`. A replayed event produces the same `id` → `ON CONFLICT (id, created_at) DO NOTHING` → zero-impact replay.

**`created_at` semantics:** Set to the source event's CloudEvents `time` field, not `now()`. This preserves the event timeline in the inbox even if the router processes it late.

### `notification_deliveries` (sole writer: notification-router)

```sql
CREATE TABLE notification_deliveries (
  id                      uuid           NOT NULL,
  tenant_id               uuid           NOT NULL,
  notification_id         uuid           NOT NULL,
  notification_created_at timestamptz    NOT NULL,  -- partition key FK to notifications
  channel                 notif_channel  NOT NULL,
  target_ref              text           NOT NULL,   -- channel-specific opaque ref (hashed addr, device hash)
  target_address_enc      bytea,                     -- KMS-encrypted target address (billing contact only)
  status                  delivery_status NOT NULL DEFAULT 'pending',
  hold_until              timestamptz,               -- cascade hold (HOLD-1); NULL = not held
  attempt_count           int            NOT NULL DEFAULT 0,
  provider_message_id     text,
  last_error_code         text,
  created_at              timestamptz    NOT NULL DEFAULT now(),
  updated_at              timestamptz    NOT NULL DEFAULT now(),
  recipient_kind          text           NOT NULL DEFAULT 'user',
  credential_link_hash    bytea,
  PRIMARY KEY (id, notification_created_at)
) PARTITION BY RANGE (notification_created_at);

-- Index for notification-dispatcher pickup:
CREATE INDEX idx_deliveries_pending
  ON notification_deliveries (tenant_id, channel, created_at)
  WHERE status = 'pending';

-- Index for cascade-hold release (notification-jobs):
CREATE INDEX idx_deliveries_held
  ON notification_deliveries (hold_until)
  WHERE status = 'held';
```

**ID derivation (IDEMP-2):** `id = UUIDv5(namespace_oid, notification_id || ":" || channel || ":" || target_ref)`. Same replay-safety guarantee as `notifications.id`.

### `tenant_notification_settings` (read-only for this service)

| Column | Type | Description |
|---|---|---|
| `tenant_id` | uuid | PK |
| `enabled_channels` | notif_channel[] | Channels enabled for this tenant |
| `suppressed_type_codes` | text[] | Catalog types disabled tenant-wide |
| `minimum_urgency` | notif_urgency | Events below this urgency are dropped |
| `updated_at` | timestamptz | — |

Owned by `notification-api`. The router reads this via `SettingsRepository.GetForTenant` on every event (cached in Valkey `notif:tenant:<id>` indirectly as part of tenant plan-context).

### `email_suppressions`, `push_devices`, `chat_integrations`, `chat_user_links`

Read-only for the router. Owned by `notification-api`. The router consults these when building delivery rows — a matching suppression, missing device token, or missing chat link suppresses the corresponding channel delivery.

### Library-owned tables (not counted in domain set)

| Table | Owner | Purpose |
|---|---|---|
| `outbox_events` | `platform-events/v2` | Transactional outbox; queued by router, relayed by outbox runner |
| `outbox_dead_letters` | `platform-events/v2` | Outbox relay failures |
| `processed_events` | `platform-events/v2` | Inbox dedup ledger `(event_id, consumer)` |

Schema created by `notification-common`'s `outbox.ApplySchema` + `inbox.ApplySchema` calls in its base migration. `processed_events` retention: 8 days (PE-1, strictly > 7-day SQS message lifetime; beyond-window duplicates backstopped by IDEMP-1/2).

---

## Row-Level Security (RLS-1..RLS-6)

`notifications` and `notification_deliveries` follow the same RLS pattern used across all XpertPMS tenant-scoped tables:

```sql
ENABLE ROW LEVEL SECURITY;
FORCE ROW LEVEL SECURITY;
REVOKE ALL FROM PUBLIC;
CREATE POLICY tenant_isolation ON notifications
  USING      (rls_check_tenant(tenant_id, 'notifications'))
  WITH CHECK (rls_check_tenant(tenant_id, 'notifications'));
```

`rls_check_tenant(p_tenant_id, p_table_name)` is `STABLE STRICT SECURITY DEFINER`. It resolves `app.tenant_id` from the current GUC, logs `missing_or_invalid_guc` or `cross_tenant_access` to `rls_violation_log` on failure, and returns `false`.

**RLS invariants:**
- **RLS-1** — Every tenant-scoped table has `ENABLE + FORCE ROW LEVEL SECURITY` + `tenant_isolation` policy + `REVOKE ALL FROM PUBLIC`.
- **RLS-2** — Missing/malformed GUC → 0 rows returned, no writes possible.
- **RLS-3** — Cross-tenant `INSERT`/`UPDATE` rejected by `WITH CHECK` and sampled-logged.
- **RLS-4** — Only `notification_migrator` holds `BYPASSRLS`. The router binary never uses `notification_migrator`.
- **RLS-5** — Internal processing under system identity (`notification-system`) with the target tenant GUC. No cross-tenant reads in the router.
- **RLS-6** — GUC is `SET LOCAL` on every checkout via `pgcommon.GUCSetFromContext`. Auto-resets at COMMIT/ROLLBACK. Cannot leak across PgBouncer backends. Verified by `test/postgres/rls_test.go` Case 5.

**Per-recipient GUC binding:** For roster-expanded events (multiple recipients, all same tenant), each recipient's INSERT uses the same `WithTenant(ctx, tenantID)` binding — but the binding is explicit per INSERT, not assumed from prior iterations. This satisfies the CI grep that rejects session-scoped `SET app.tenant_id`.

---

## Idempotency invariants

| ID | Statement |
|---|---|
| **DEDUP-1** | `processed_events (event_id, consumer)` UNIQUE PK. Inbox claim (`inbox.Store.Process`) is the **first write** in every consuming transaction. A concurrent duplicate waits on the row lock, then exits early. |
| **DEDUP-2** | Valkey `notif:dedup:defer:<key>` (7-day TTL) prevents `work.task_deferred_back` double-processing. |
| **DEDUP-3** | `notification_router_events_consumed_total{outcome=dedup_skip}` counted on every inbox hit. |
| **DEDUP-4** | `processed_events` pruned after 8 days (platform-events InboxPruner, run by notification-jobs). |
| **IDEMP-1** | `notifications.id = UUIDv5(source_event_id, user_id, type_code)`. Replay → same ID → `ON CONFLICT DO NOTHING`. |
| **IDEMP-2** | `notification_deliveries.id = UUIDv5(notification_id, channel, target_ref)`. Same replay guarantee. |

---

## Atomic and outbox invariants

| ID | Statement |
|---|---|
| **ATOMIC-1** | `notification` row + `notification_deliveries` rows + `outbox_events` rows written in **one** `RunInTx`. No partial writes. |
| **OUTBOX-1** | Only `notification-router` runs the `platform-events/v2` outbox runner. `notification-api` and `notification-jobs` INSERT outbox rows but do not run the runner. |
| **OUTBOX-2** | Outbox rows enqueued via `outbox.EnqueueOrdered(tenant_id/notification_id)` to preserve publish ordering per notification. |

---

## Collapse invariants

| ID | Statement |
|---|---|
| **COLLAPSE-1** | Collapse detection queries UNREAD notifications (`read_at IS NULL`) within the last `COLLAPSE_WINDOW` (default 10 min). The partial index `idx_notifications_collapse` covers this query. |
| **COLLAPSE-2** | Collapse detection uses `SELECT … FOR UPDATE` to prevent concurrent events for the same user+type inserting two rows instead of one collapsed row. |

---

## Cascade hold invariants

| ID | Statement |
|---|---|
| **HOLD-1** | Cascade hold delivery rows are written as `status='held'` with `hold_until` set. No dispatch outbox row (`EmailDeliveryRequested` etc.) is enqueued for held rows. |
| **HOLD-2** | Cascade hold marker `notif:cascade:<tenant_id>:<user_id>` is written to Valkey with `CASCADE_HOLD_TTL` (default 2 min). TTL expiry clears the marker; the held-release CronJob in notification-jobs releases the held delivery rows. |

---

## Tenant and user gating invariants

| ID | Statement |
|---|---|
| **TENANT-GATE-1** | For tenants in `suspended` or `trial_expired` status (from `notif:tenant:<id>` / IAM I-17), only `billing.*`, `tenant.*`, `auth.*` type families are processed. All others: ack with `outcome=tenant_gate`. |
| **USER-GATE-1** | Only users with `active` membership receive delivery rows. Users with `suspended` or `left` status receive inbox row only (no channel deliveries). Two exceptions: `membership.access.removed_from_tenant`, tenant-level mandatory types. |

---

## Valkey key catalogue

| Key | TTL | Populated by | Evicted by | Purpose |
|---|---|---|---|---|
| `notif:tenant:<id>` | 300 s | IAM I-17 call on miss | TTL | Tenant plan-context (status, enabled channels, minimum urgency) |
| `notif:roster:<id>:<role>` | 60 s | IAM I-21 call on miss | TTL | Role member list |
| `notif:roster:<id>:dept:<dept_id>` | 60 s | IAM I-21 call on miss | TTL | Department member list |
| `notif:roster:<id>:all` | 60 s | IAM I-21 call on miss | TTL | All-active-users list (tenant.welcome_paid only) |
| `notif:prefs:<user_id>` | 60 s | User Profile batch call on miss | `UserUpdated` event | User notification channel preferences and opt-outs |
| `notif:contact:<user_id>` | 300 s | User Profile batch call on miss | `UserUpdated` event | Email addr hash, push device hashes, locale |
| `notif:billing-contact:<tenant_id>` | 300 s | Billing B-I2 call on miss | TTL | Billing contact email (encrypted separately in DB) |
| `notif:dedup:defer:<key>` | 7 days | On `work.task_deferred_back` processing | TTL | Prevents duplicate defer notifications |
| `notif:cascade:<tenant_id>:<user_id>` | 2 min (`CASCADE_HOLD_TTL`) | On `MembershipRevoked` | TTL | Triggers cascade hold for subsequent deliveries to this user |
| `notif:unread:<tenant_id>:<user_id>` | No TTL | INCR after commit | DECR by notification-api on mark-read | Unread notification count |

All caches are **advisory only**. A miss or Valkey outage never fails an event — it falls back to live calls or omits optional data. The only exception: if `notif:cascade` is unavailable, hold detection falls back to a synchronous settings check.

**Cardinality warning:** `notif:roster:<id>:all` is populated only for `tenant.welcome_paid` type. For large tenants this can be a large list (thousands of users). The router fetches it in a single I-21 call; the response is cached for 60 s to avoid repeated fan-out.
