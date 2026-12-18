# Key Files to Know

Critical implementation files for `notification-router`. See [`architecture.md`](architecture.md) for the directory tree and layer rules.

---

- **`cmd/router/main.go`** — single composition root. Wires: `pgcommon.NewPool` with `GUCProvider = GUCSetFromContext` (RLS-6, transaction-local `app.tenant_id` on every checkout); `go-redis/v9` Valkey client; 9 SQS consumers via `sqspipeline.NewConsumer`; `RoutingPublisher` (2 SNS topics, 2 `GlueCodec` instances from `wiring.go`); `platform-events/v2` outbox runner (OUTBOX-1 — sole runner in the Notification domain); a bare `net/http` mux serving `gincommon.MetricsHandler()` on `METRICS_PORT` (9090) — **no Gin**; graceful shutdown (SIGTERM → SQS drain ≤30 s → outbox Stop 30 s → pools 10 s, `terminationGracePeriodSeconds=75`). `RUN_MIGRATIONS=false` enforced: migrations are owned by `notification-common` and run by `notification-api`'s Helm hook.

- **`cmd/router/wiring.go`** — `buildRoutingPublisher` constructs the two-topic `RoutingPublisher` with pre-wired `GlueCodec` instances. Each `GlueCodec` resolves its produced schemas **once at startup by definition** (`glue:GetSchemaByDefinition` with the exact compact JSON from `schemas/*.json` as registered by `schema-gov`). Startup fails if any schema is not `AVAILABLE` in the Glue registry.

- **`internal/core/domain/notification.go`** — `Notification` entity; `NewNotificationID(sourceEventID, userID, typeCode string) uuid.UUID` constructs the deterministic `UUIDv5` ID (IDEMP-1). Any code that generates a `notifications.id` must call this function — not `uuid.New()` or any random generator.

- **`internal/core/domain/delivery.go`** — `NotificationDelivery` entity; `NewDeliveryID(notificationID, channel, targetRef string) uuid.UUID` constructs the deterministic `UUIDv5` ID (IDEMP-2). Same constraint as above.

- **`internal/core/domain/errors.go`** — sentinel errors: `ErrCatalogMiss`, `ErrSchemaInvalid`, `ErrTenantGated`, `ErrUserGated`, `ErrAllRecipientsUnresolved`, `ErrDeduplicateSkip`, `ErrCollapseAbsorbed`. Consumer handlers branch on these sentinels; the sqspipeline DLQ router treats `ErrSchemaInvalid` as a permanent failure (DLQ forward + ack). All others are either expected no-ops (ack, no DLQ) or retryable (return error → SQS redelivery).

- **`internal/core/domain/event.go`** + **`event_payloads.go`** — `DomainEvent` envelope struct (matches `platform-events/v2` `Envelope`); `TopicForEvent(eventType string) Topic` routes event types to either `TopicNotificationEvents` (NotificationCreated, NotificationRead) or `TopicNotificationDispatch` (all `*DeliveryRequested` types). **Never** publish a `NotificationCreated` to `notification-dispatch` or a `PushDeliveryRequested` to `notification.events` — `TopicForEvent` is the single source of truth for routing.

- **`internal/core/service/router_service.go`** — the most critical file. `RouterService.ProcessEvent(ctx, envelope)` is the common processing pipeline called by all 9 consumers. Steps in order: (1) schema validation, (2) `port.Inbox.Process` claim (DEDUP-1 — first write), (3) catalog rule lookup, (4) recipient resolution, (5) User Profile batch call, (6) tenant policy gate (TENANT-GATE-1), (7) urgency gate, (8) collapse check (COLLAPSE-1/2), (9) `RunInTx` for all writes (ATOMIC-1), (10) post-commit `INCR notif:unread`. The only methods that return errors that cause SQS redelivery are DB errors; all domain-level outcomes (no_rule, tenant_gate, user_gate, dedup_skip, collapse_absorbed) return `nil` from `ProcessEvent` (the consumer acks). `ErrSchemaInvalid` is a special case: returned as an error so the sqspipeline can DLQ-forward before acking.

- **`internal/core/service/catalog_service.go`** — read-through wrapper over `notification-common`'s catalog. `RuleForType(typeCode string) (*domain.CatalogRule, error)` returns the catalog rule or `domain.ErrCatalogMiss`. The catalog is loaded from `notification-common`'s package (not via HTTP — it's a shared Go module dependency). The router does not call a separate catalog API endpoint.

- **`internal/core/service/recipient_service.go`** — `ResolveRecipients` resolves recipients from payload, role roster (via `port.OrgMembershipClient.ListMembers`), department roster, all-users, and billing contact. Applies USER-GATE-1 (only `active` users get delivery rows — inbox row always written for the two exceptions). Uses `notif:roster:*` Valkey caches (60 s TTL). On IAM I-21 failure, fails open with empty roster → `ErrAllRecipientsUnresolved`.

- **`internal/core/service/collapse_service.go`** — `CheckCollapse(ctx, tenantID, userID, collapseKey, now)`: queries `notifications` with `SELECT … FOR UPDATE` matching `tenant_id`, `user_id`, `collapse_key`, `read_at IS NULL`, `created_at > now - COLLAPSE_WINDOW`. Returns the existing notification ID if found (caller skips insert) or nil (caller inserts). The `FOR UPDATE` lock (COLLAPSE-2) prevents the double-insert race. If Postgres returns an error, fails open (proceed with insert).

- **`internal/core/service/hold_service.go`** — `ShouldHold(ctx, tenantID, userID)` checks Valkey `notif:cascade:<tenant>:<user>`. Returns true if the key exists. `MarkCascadeHold(ctx, tenantID, userID)` sets the Valkey key with `CASCADE_HOLD_TTL`. Called from `RouterService.ProcessEvent` after recipient resolution — if any recipient has the cascade hold marker, that recipient's deliveries are written as `held` (HOLD-1) with no dispatch outbox row.

- **`internal/core/service/preference_service.go`** — merges per-user channel preferences from User Profile with per-tenant channel settings from `SettingsRepository`. The final `eligibleChannels` set for each recipient determines which delivery rows are written. A suppressed email address (from `email_suppressions`) removes `email` from the eligible set even if the user's preference includes it.

- **`internal/adapter/inbound/consumer/dedup.go`** — `processOnce(ctx, txRunner, inbox, eventID, consumer, fn)`: claims the `processed_events` row, runs `fn` (the domain logic), and commits — both in one transaction. A duplicate finds the existing row lock and returns `ErrDeduplicateSkip`. This is called by every consumer as the outer wrapper around the domain logic.

- **`internal/adapter/inbound/consumer/membership_consumer.go`** — handles `MembershipRevoked` specially: calls `hold_service.MarkCascadeHold` before writing the notification for the removed user (the removed user's own notification must still be delivered — USER-GATE-1 exception — but subsequent events within the hold window are held). All other membership events pass through the standard `processOnce` → `RouterService.ProcessEvent` path.

- **`internal/adapter/inbound/sqspipeline/dlq.go`** — `routeRejectsToDLQ(err, publisher)`: only `domain.ErrSchemaInvalid` triggers DLQ forwarding. All other errors bubble up and cause SQS redelivery. A failed DLQ send is logged and counted (`platform_dlq_messages_total{reason=dlq_send_failed}`) — the message is NOT acked; it stays on the queue and retries normally.

- **`internal/adapter/outbound/postgres/notification_repository.go`** — `Insert(ctx, n *domain.Notification) error`: single `INSERT INTO notifications (...) ON CONFLICT (id, created_at) DO NOTHING`. Never `UPDATE`. The `created_at` column is set from the envelope's `time` field — not `now()`. `ON CONFLICT DO NOTHING` returns no error on replay (IDEMP-1).

- **`internal/adapter/outbound/postgres/delivery_repository.go`** — `InsertBatch(ctx, deliveries []*domain.NotificationDelivery) error`: batch insert. `ON CONFLICT (id, notification_created_at) DO NOTHING` for each row (IDEMP-2). Cascade hold deliveries have `status='held'` and `hold_until` set; non-held external channel deliveries have `status='pending'`.

- **`internal/adapter/outbound/eventbus/publisher.go`** — `Publisher.Enqueue(ctx, envelope)`: calls `outbox.EnqueueOrdered` with key `tenant_id/notification_id`. This is the **only** place in the codebase where `outbox.EnqueueOrdered` is called — blocked by the PreToolUse guard and CI for any other path (OUTBOX-1/2).

- **`internal/adapter/outbound/eventbus/routing_publisher.go`** — `RoutingPublisher` (local type, not from `platform-events`): `Publish(ctx, envelope)` calls `domain.TopicForEvent(envelope.Type)` and routes to one of two pre-built `Publisher` instances. A batch of mixed event types publishes both lanes and merges failures into one `*events.BatchError`. Never has any state — it is a pure router.

- **`internal/adapter/outbound/valkey/cache_adapter.go`** — `CacheAdapter` wrapping `go-redis/v9`. All 10 cache key families implemented here. Read methods return `(value, bool)` — `false` on miss or Valkey error (never returns an error to the caller; misses trigger live calls; errors are logged and metered). Write methods are best-effort: an error is logged and counted but does not fail the event. `INCR notif:unread:<tenant>:<user>` is a separate write method called post-commit.

- **`internal/adapter/outbound/iamorgm/http_client.go`** — implements `port.OrgMembershipClient`. Three methods: `GetPlanContext(ctx, tenantID)` (I-17), `ListMembers(ctx, tenantID, filter)` (I-21), `GetLocale(ctx, tenantID)` (I-9). All use `httpx.NewClient(IAM_ORG_MEMBERSHIP_TIMEOUT_MS)`. All carry `x-user-id: notification-system` and `x-tenant-roles: notification-system`. All fail open (I-21 returns empty roster on error; I-17 returns nil plan-context, triggering fail-open tenant gate; I-9 returns `"en"` on error).

- **`internal/adapter/outbound/userprofile/http_client.go`** — implements `port.UserProfileClient`. `BatchNotificationContext(ctx, userIDs []uuid.UUID)` sends `POST /internal/users/notification-context` with up to 100 user IDs per call. Batches larger than 100 are chunked by the caller (`PreferenceService`). Fails open: on error, returns empty map (users with no contact data receive no channel deliveries — inbox delivery still written).

- **`internal/adapter/outbound/metrics/registry.go`** — all `notification_router_*` metrics registered here via `gincommon.NewCounterVec`/`gincommon.NewHistogramVec`. **Label values must be constants from `labels.go`** — never computed at call sites. `Register()` is called once in `cmd/router/main.go` after `gincommon.InitTracingWithConfig`.

- **`pkg/requestctx/guc.go`** — `WithTenant(ctx, tenantID)`: the canonical helper for binding `app.tenant_id` GUC inside a `RunInTx` closure. Used by `NotificationRepository.Insert` and `DeliveryRepository.InsertBatch` for every recipient. Without this call, RLS returns 0 rows on read and rejects writes (RLS-2/RLS-3). **Never call `SET app.tenant_id` directly in SQL** — the PreToolUse hook blocks this and CI greps for it (RLS-6).

- **`test/postgres/rls_test.go`** — canonical RLS test cases. **Case 5** is critical: verifies no GUC leak across a pooled PgBouncer connection (RLS-6). Run with `make test-postgres`.

- **`test/postgres/idemp_test.go`** — verifies IDEMP-1 and IDEMP-2: replaying the same event with the same `source_event_id` and `user_id` produces exactly one `notifications` row and one `notification_deliveries` row per channel (not duplicates). The `ON CONFLICT DO NOTHING` path is exercised with the exact UUIDv5 inputs.
