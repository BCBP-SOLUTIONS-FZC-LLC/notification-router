# Notification Router — Low-Level Design

## Tender Management SaaS Platform — Notification Subsystem

| Field | Value |
|---|---|
| Document type | Low-Level Design (LLD) |
| Service | `notification-router` |
| Go module | `github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router` |
| Status | Implementation complete — pre-production; pending notification-common catalog wiring and first deployment |
| Base HLD | `Notification HLD v0.32` |
| Sibling LLDs | `lld-notification-api.md`, `lld-notification-dispatcher.md`, `lld-notification-jobs.md`, `lld-notification-common.md` |
| Deployment stage | Pre-production |

### Revision history

| Rev | Date | Change |
|---|---|---|
| v0.1.7 | 2026-12-21 | **Implementation complete:** All 11 pipeline steps in `RouterService.ProcessEvent` implemented — Step 4 `resolveRecipients` now handles all 7 selectors (`SelectorPayloadUserID`, `SelectorPayloadRecipientIDs`, `SelectorRoleRoster` with 60 s Valkey cache, `SelectorDeptRoster`, `SelectorAllUsers`, `SelectorBillingContact`, `SelectorTenderContext`); Step 5 `loadContactsWithCache` calls User Profile batch (≤100 users, 300 s Valkey cache); Step 7 `applyUrgencyGate` enforces `MinUrgency` per tenant settings; Step 8 `applySelfActionSuppression` suppresses external channels when `actor_id == recipient.user_id` and `!rule.Mandatory`; HOLD-1 cascade hold check via Valkey `notif:cascade:<tenant>:<user>` before `buildDeliveries`; inbox:false outbox suppression correctly skips `NotificationCreated` enqueue. **Consumer routing corrections:** auth consumer adds `MFAReset`; membership consumer fixes `DeptMembership*` → `DepartmentMembership*` names, adds `MFAReset` (admin), `TenantMembershipsPurged`; tenant consumer adds `TrialExpired`, `TenantConverted`, `DirectPaidSignup`, `TenantSettingChanged`, `TenantCreated`; user consumer adds `UserProvisioned`, `UserDeleted`, `UserStatusChanged`; workflow consumer corrects `SLABreached` casing and `InstanceFinished` name, adds `SlaWarning`; tender consumer corrects 10 event names per §5.3. **TENANT-GATE-1 fix:** `"auth."` prefix corrected to `"security."` per §5.4; `cancelled` status added blocking `work.*` types. **4 HTTP client adapters wired:** `iamorgm`, `userprofile`, `billing`, `tender` — all fail-open. **5 missing §11.2 metrics defined:** `recipient_unresolved_total`, `hold_created_total`, `outbox_relay_published_total`, `outbox_relay_lag_seconds`, `consumer_stall_total`. **Infrastructure:** `/healthz` endpoint added; Helm `deployment.yaml` secretName bug fixed; `terminationGracePeriodSeconds` corrected to 75; `PG_LOCK_TIMEOUT`, `SQS_*_CONCURRENCY`, `OUTBOX_*`, `NOTIFICATION_CHANNELS` env vars added to Helm and `.env-example`; `NotificationRouterOutboxLag` and `NotificationRouterRecipientUnresolved` alerts added. `scripts/init-db.sql` and `scripts/init-floci.sh` created (were referenced by `docker-compose.yml` but missing). **Remaining stub:** `CatalogRuleFn = nil` in `main.go` pending `notification-common` catalog library release. |
| v0.1.6 | 2026-12-17 | **Fix:** Delegation routing table all four rows corrected per HLD §6.2 — `DelegationStarted`/`DelegationEnded` now notify both `payload.delegator_id` + `payload.delegate_user_id`; `DelegationReviewRequested` now notifies delegator + delegate + tenant admins + tenant owner (delegate/owner copies are notify-only per Delegation LLD §11.5b); `DelegationEscalationRequested` corrected to tenant admins + tenant owner only (escalation routes to authority, not participants). |
| v0.1.5 | 2026-12-17 | **Critical:** CRITICAL-1 — `UserProvisioned`/`account.onboarding_complete` moved from IAM Membership routing table to IAM User routing table (HLD §10.1 §6.2); `membership_consumer.go` directory tree comment updated; `user_consumer.go` directory tree comment updated. CRITICAL-2 — pipeline step 10 outbox enqueue order corrected: `NotificationCreated` (step 10d) now enqueued before `<Channel>DeliveryRequested` (step 10e), satisfying EVENT-2; plain `outbox.Enqueue` for `NotificationCreated` replaced with `outbox.EnqueueOrdered` (OUTBOX-2); EVENT-2 comment added; `inbox:false` skip-exception documented in step 10d. **High:** HIGH-1 — `tenant.suspended_by_operator` recipients corrected to Tenant owner role only (was Billing contact + all admins, HLD §6.2). HIGH-2 — `tenant.reactivated` recipients corrected to Tenant owner + all admins (was Billing contact + all admins, HLD §6.2). HIGH-3 — `tenant.trial_expired` recipients corrected to Tenant owner role only (was Billing contact + all admins, HLD §6.2). HIGH-4 — delegation routing table recipient fields corrected: `DelegationStarted`/`DelegationEnded` → `payload.delegate_user_id`; `DelegationReviewRequested` → `payload.delegator_id`; `DelegationEscalationRequested` → `payload.delegator_id` + `payload.delegate_user_id`; `payload.recipient_ids[]` removed from delegation; §5.4 source table updated to clarify delegation uses separate fields. HIGH-5 — Billing/Usage routing table recipients column added per HLD §6.2; incorrect summary sentence corrected. HIGH-6 — `access.removed_from_tenant` `inbox:false` behaviour documented in routing table row and §8.2; `NotificationCreated` suppression noted in pipeline step 10d. HIGH-7 — `security.mfa_reset` admin reset recipient corrected to `payload.user_id` + `payload.actor_id` (HLD §6.2). HIGH-8 — `security.account_locked` collapse window override to 900 s (15 min) added to routing table and §8.3. **Medium:** MEDIUM-1 — `TenantSettingChanged` added to IAM Tenant routing table (cache eviction only); `tenant_consumer.go` directory tree comment updated. MEDIUM-2 — `notif:user-tenants:<user_id>` cache key added to §6.1 table. MEDIUM-3 — `account.onboarding_complete` second recipient `payload.invited_by` (advisory) added (applied with CRITICAL-1). MEDIUM-4 — PgBouncer `max_connections` corrected from 50 to 20 per HLD §9.1. MEDIUM-5 — CloudEvents `source = notification-svc` contract added to §7.3 per HLD §10.2. **Low:** LOW-1 — §1 and §2.1 queue count parenthetical corrected. LOW-2 — §16 header "HLD v0.31" corrected to "HLD v0.32". LOW-3 — `CASCADE_HOLD_TTL` env var references in prose updated to `CASCADE_HOLD_TTL_SECONDS`. LOW-4 — §18.0 `x-service-id` corrected to `x-user-id`. LOW-5 — §11.1 alert metric prefixed `notification_router_events_consumed_total`. LOW-6 — `inbox:false` cross-references updated from §6.1 (caching) to HLD §6.1 catalog rule. |
| v0.1.4 | 2026-12-17 | **Critical:** MFA reset type code reverted to single `security.mfa_reset` (HLD §6.2 — both self-service `iam.auth.events` and admin `iam.membership.events` share one type code); `ArtefactRegenerated` corrected to `work.generation_ready` (same type_code as `GenerationCompleted`; HLD §6.2); `billing.subscription_reactivated` corrected to `billing.reactivated` (HLD §6.2); `security.email_changed` inconsistency resolved — IAM User routing table column was `user.email_changed`, now aligned to `security.email_changed` throughout. **High:** LLM queue name aligned to `llm-generation-notification-q` (HLD §10.1 and OQ-3); env vars renamed `SQS_QUEUE_URL_LLM_GENERATION` and `SQS_SCHEMA_ARN_LLM_GENERATION`; DLQ renamed `llm-generation-notification-dlq`. Workflow routing table corrected: `payload.assignee_id` → `payload.assignee_user_ids[]` (HLD §7.1) across all assignee-based rows; `WorkflowInstanceFinished` recipient corrected from `payload.owner_id` → `payload.started_by_user_id` + tender admins (I-21); fan-out note added. OQ-7 added for `usage.quota_exceeded` TENANT-GATE-1 tension; NOTE added to §5.4. **Medium:** `RoutingPublisher` source clarified to `notification-common/pkg/notifevents` in §7.3. Tenant routing table completed with `tenant.trial_expired` (Billing contact + all admins), `tenant.welcome_paid` (all users broadcast), `tenant.suspended_by_operator` (Billing contact + all admins); `tenant.suspended` row now explicitly scoped to `source=billing_lapse`. |
| v0.1.0 | 2026-12-16 | Initial low-level design — full scope per Notification HLD v0.32 |
| v0.1.1 | 2026-12-17 | **Gap fixes vs HLD:** Fix `recipient_kind` values to `'user'\|'address'` (HLD §9.2). Fix `DeliveryRequested` payload to `{delivery_id, tenant_id, notification_created_at}` (HLD §10.3). Add `WorkflowTaskDeferred` to workflow routing table and §8.10 defer-marker sub-flow. Add `UserDeleted`/`UserStatusChanged` to user routing table and §8.11 sub-flow. Add `TenantMembershipsPurged` to membership routing table and §8.12 sub-flow. Add `security.email_changed` inbox-false note to `UserUpdated` row. Add step 8 `ApplySelfActionSuppression` to pipeline (renumber 8→9, 9→10, 10→11). Add `cancelled` tenant status to TENANT-GATE-1. Add Recipients column to Tender routing table. Add IAM I-8 §18.0 integration. Fix `NotificationRead` payload in OQ-2. Fix AsyncAPI path to `api/asyncapi.yaml`. Add missing env vars. Declare LLD metrics authoritative over HLD §15. Fix queue count to 9. Align DLQ trigger to `maxReceiveCount=5`. Add N-OD10/N-OD14 to open questions. Add `NotificationCreated` and `DeliveryRequested` payload definitions to §7.3. |
| v0.1.3 | 2026-12-17 | **Type code namespace fixes:** Delegation routing table corrected to `access.*` namespace (`access.delegation_started`, `access.delegation_ended`, `access.delegation_review_due`, `access.delegation_escalation`). Workflow routing table replaced with per-stage breakdown: `WorkflowTaskCreated` splits on `stage_type` into `work.task_assigned`/`work.review_requested`/`work.approval_needed`; `WorkflowTaskReassigned` splits on `initiator` into `work.task_reassigned_to_you`/`work.task_reassigned_away`/`work.assignee_overridden`; SLA codes corrected to `work.sla_warning`/`work.sla_breached`; instance finish corrected to `work.workflow_finished`. LLM routing table corrected to `work.*` namespace (`work.outline_review_needed`, `work.generation_ready`, `work.generation_failed`, `work.generation_suspended`, `work.artefact_regenerated`). Tender routing table corrected to `work.*` namespace for all 18 types (except `tenant.export_ready` which stays `tenant.*`); `TenderDecisionRecorded` split into `work.decision_approval_needed` and `work.decision_sealed` by `state`; `TenderRecommendationReady` corrected to `work.bid_recommendation_ready`. Billing quota type codes corrected to `usage.*` namespace (`usage.quota_warning`, `usage.quota_exceeded`, `usage.quota_restored`). `notification_deliveries.id` DDL comment corrected from `IDEMP-1` to `IDEMP-2`; pipeline step 10b delivery `ON CONFLICT` annotation corrected to `(IDEMP-2)`. `credential_link_hash` column description corrected to SHA-256 of credential link per HLD §9.2. `PG_LOCK_TIMEOUT` default in §3.3.2 aligned to `1000 ms` (was `2 s`). |
| v0.1.2 | 2026-12-17 | **Schema and namespace fixes:** `notif_urgency` — remove `'low'` (correct values: `'normal'\|'high'\|'critical'`, HLD §9.2). `notif_channel` — replace closed ENUM with open text DOMAIN `CHECK (VALUE ~ '^[a-z][a-z0-9_]{1,31}$')` (HLD §9.2). `delivery_status` — add missing `'delivered'` and `'cancelled'` values (HLD §9.2). Type_code namespace corrected: IAM Auth events use `security.*` prefix (`security.password_changed`, `security.mfa_enrolled`, `security.mfa_reset_self`, `security.mfa_reset_admin`, `security.account_locked`); IAM Membership events use `access.*` prefix (`access.department_granted`, `access.department_revoked`, `access.department_level_changed`, `access.role_granted`, `access.role_revoked`, `access.removed_from_tenant`); `UserProvisioned` becomes `account.onboarding_complete` (all per HLD §6.2). TENANT-GATE-1 descriptions updated from `auth.*` to `security.*` throughout. §8.2.1 — cascade-hold sibling cancellation on `MembershipRevoked` added (HOLD-1 extension: cancel held `access.role_revoked`/`access.department_revoked` delivery rows with collapse key `membership_removal:<tenant>:<user>` inside the same WriteTx). `USER_PROFILE_TIMEOUT_MS` default corrected from `3000` to `2000` in §3 directory tree (§12 config table was already correct). `NotificationDeliveryFailed` added to §7.3 outbound events table (pending N-OD4). `usage-notification-q` queue consolidation into `billing-notification-q` documented as resolved OQ-6 in §16; footnote added to §7.1 billing queue row. |

### Table of Contents

1. Document Overview
2. Service Responsibilities and Boundaries
3. Architecture and Package Layout
4. Data Model
5. Processing Pipeline
6. Caching Design
7. Event Architecture
8. Key Processing Flows
9. Concurrency, Consistency, and Failure Handling
10. Security
11. Observability
12. Configuration
13. Deployment and Scaling
14. Testing Strategy
15. Data Retention and Compliance
16. Open Questions and Sign-off Register
17. Appendix — Error Taxonomy
18. Integration Details
19. Deployment Strategy
20. Operational Considerations
21. Performance Considerations

---

## 1. Document Overview

`notification-router` is the **event-to-inbox projection engine** in the XpertPMS Notification subsystem. It is a pure event consumer — it has no REST API surface, opens no inbound HTTP port, and owns no user-facing endpoints.

Its sole job is: given a domain event from any of 9 intake queues (one queue carries two SNS topic subscriptions — billing queue receives both billing.events and usage.events), produce exactly the right set of `notifications` and `notification_deliveries` rows, plus the outbox entries that drive downstream delivery — atomically, idempotently, and in a single database transaction.

Where this document and the HLD disagree, the HLD is authoritative.

### 1.1 Relationship to the HLD

This LLD is subordinate to `Notification HLD v0.32`. The HLD defines the subsystem boundary, channel architecture, and service ownership. This document expands on the HLD's description of `notification-router` with:
- Exact table schemas and RLS policies
- Full intake queue and event-type catalogue
- Step-by-step processing pipeline with invariant IDs
- Valkey key design and TTLs
- Outbox relay routing and ordering guarantees
- Idempotency and atomicity mechanisms
- Security, observability, deployment, and testing details

Sections that simply restate the HLD are not repeated here. Cross-references to the HLD use the format `HLD §<section>`.

---

## 2. Service Responsibilities and Boundaries

### 2.1 In scope

- Consuming 9 SQS intake queues (one queue carries two SNS topic subscriptions — billing queue receives both billing.events and usage.events)
- Glue schema validation on every event
- Deduplication via `platform-events/v2` inbox (`processed_events`)
- Catalog rule lookup (67 `type_code`s, from `notification-common`)
- Recipient resolution — from event payload, IAM role-roster (I-21), department expansion, all-users broadcast
- Contact and preference loading from User Profile and tenant settings
- Tenant policy gate (TENANT-GATE-1), urgency gate, collapse (COLLAPSE-1), cascade hold (HOLD-1)
- Writing `notifications` + `notification_deliveries` + `outbox_events` in one `RunInTx` (ATOMIC-1)
- Running the domain-wide outbox relay (OUTBOX-1 — sole runner in the Notification domain)
- Incrementing `notif:unread:<tenant>:<user>` Valkey counters after commit

### 2.2 Out of scope (owned elsewhere)

| Concern | Owner |
|---|---|
| REST API surface | `notification-api` |
| Schema migrations | `notification-common` (base migration, Helm hook via `notification-api`) |
| Template rendering | `notification-dispatcher` |
| Email / push / Slack / Teams delivery | `notification-dispatcher` |
| Channel credential management | `notification-api` |
| Cascade-hold release timing | `notification-jobs` |
| Quota enforcement on notification volume | `notification-jobs` |
| Partition management for monthly tables | `notification-jobs` |

### 2.3 Ownership boundaries — outbox relay and processing

`notification-router` is the **only** service in the Notification domain that runs the `platform-events/v2` outbox runner. `notification-api` and `notification-jobs` write outbox rows but do not run the runner. This is encoded as invariant **OUTBOX-1**.

The service does not own the `outbox_events`, `outbox_dead_letters`, or `processed_events` tables — these are owned by `platform-events/v2` and created by `notification-common`'s base migration via `outbox.ApplySchema` and `inbox.ApplySchema`.

---

## 3. Architecture and Package Layout

The service follows the platform Clean Architecture / Ports-and-Adapters layout (HLD §4.1): dependencies point inward, `core/domain` imports nothing external, and **one binary** — `cmd/router` (9 SQS consumers, the domain-wide outbox runner, and metric-exporter goroutines) — is the only composition root. There is no `cmd/migrate` binary in this repo: schema migrations are owned by `notification-common` and applied by `notification-api`'s Helm pre-install/pre-upgrade hook Job; this service always starts with `RUN_MIGRATIONS=false`. There is no `cmd/reconciler` either: scheduled maintenance (partition management, cascade-hold release, processed-events pruning) belongs to `notification-jobs`.

The four outbound HTTP clients — `iamorgm` (I-9/I-17/I-21), `userprofile` (notification-context batch), `billing` (B-I2 billing contact), `tender` (notification-context per tender) — each sit behind a `core/port` interface. The client-side `catalog_service.go` in `core/service` is a read-through against `notification-common`'s embedded catalog, **not** a network call; `channel_registry.go` resolves the five adapters registered at startup from the same library. `core/domain` carries the domain model types that the service writes: `Notification`, `Delivery`, and the `DomainEvent` catalogue of error sentinels.

```
notification-router/
├── cmd/
│   └── router/
│       ├── main.go                          # composition root — PG pool (GUCProvider = WithTenant, RLS-6), Valkey client, 9 SQS consumers,
│       │                                    #   outbox runner (RoutingPublisher wired here), metric exporters, graceful shutdown (SIGTERM → 75 s)
│       ├── wiring.go                        # buildRoutingPublisher (two SNS topics, two GlueCodecs), buildConsumer per queue
│       ├── identity.go                      # resolveAppEnv / loggerEnv — single resolved environment for metrics, tracing, logs
│       └── exporters.go                     # 2 ticker-goroutine metric exporters (5 min): outbox_pending_gauge, dlq_depth_gauge
├── internal/
│   ├── core/
│   │   ├── domain/
│   │   │   ├── notification.go              # Notification{ID, TenantID, UserID, TypeCode, Urgency, CollapseKey, CollapseCount, ...}
│   │   │   │                                #   ID = UUIDv5(source_event_id, user_id, type_code) — IDEMP-1; CreatedAt = event's CloudEvents `time`
│   │   │   ├── delivery.go                  # Delivery{ID, Channel, TargetRef, Status, HoldUntil, RecipientKind, ...}
│   │   │   │                                #   ID = UUIDv5(notification_id, channel, target_ref) — IDEMP-2
│   │   │   ├── recipient.go                 # Recipient{UserID, Email, Locale, Status, Preferences}, RecipientKind (user / address)
│   │   │   ├── event.go                     # DomainEvent envelope + payload types for all 50+ consumed event types
│   │   │   ├── catalog_rule.go              # CatalogRule{TypeCode, Urgency, Mandatory, DefaultChannels, CollapseKey, Selector}
│   │   │   ├── channel.go                   # ChannelDescriptor read-model (mode, external, required, mandatory_capable, plan_feature)
│   │   │   └── errors.go                    # DomainError sentinels: ErrNoRule, ErrDedup, ErrTenantGate, ErrUserGate, ErrSchemaInvalid
│   │   ├── port/
│   │   │   ├── notification_repository.go   # NotificationRepository (InsertOrCollapse, FindForCollapse)
│   │   │   ├── delivery_repository.go       # DeliveryRepository (InsertBatch, CancelForUser)
│   │   │   ├── settings_repository.go       # SettingsRepository (GetTenantSettings — SELECT only)
│   │   │   ├── suppression_repository.go    # SuppressionRepository (IsSuppressed — SELECT only on email_suppressions)
│   │   │   ├── target_resolver.go           # TargetResolver (ResolveTargets per channel — push_devices, chat_user_links lookups)
│   │   │   ├── cache.go                     # Cache (Get/Set/Del/Incr — advisory only, CACHE-2/CACHE-9)
│   │   │   ├── event_publisher.go           # EventPublisher (Enqueue/EnqueueOrdered) — wraps platform-events outbox
│   │   │   ├── tx_runner.go                 # TxRunner (RunInTx, WithTenant) — wraps pgcommon RunInTxWithRetryOpts
│   │   │   ├── idempotency.go               # Inbox (Process/Prune) — platform-events pkg/inbox, shared by all 9 consumers
│   │   │   ├── outbound_clients.go          # IAMOrgMClient (I-9/I-17/I-21), UserProfileClient, BillingClient (B-I2), TenderClient
│   │   │   └── logger.go                    # port.Logger + SlogStyleLogger bridge onto platform-gincommon's logger
│   │   └── service/
│   │       ├── router_service.go            # RouterService.ProcessEvent — the 11-step pipeline (§5.2); one instance shared by all 9 consumers
│   │       ├── recipient_service.go         # ResolveRecipients — payload selectors, role roster (I-21), dept expansion, billing contact (B-I2)
│   │       ├── preference_service.go        # ApplyPreferences — urgency gate, channel eligibility, mandatory override, self-action suppression
│   │       ├── collapse_service.go          # ApplyCollapse — COLLAPSE-1 SELECT … FOR UPDATE on idx_notif_collapse (10-min window)
│   │       ├── cascade_hold_service.go      # ApplyCascadeHold — HOLD-1 Valkey marker + held delivery rows; MembershipRevoked trigger
│   │       ├── tenant_gate_service.go       # ApplyTenantGate — TENANT-GATE-1; reads notif:tenant:<id> cache → I-17 on miss
│   │       ├── catalog_service.go           # CLIENT-SIDE read-through against notification-common's embedded catalog (no network call)
│   │       ├── channel_registry_service.go  # ChannelRegistry.ResolveEligible — channels enabled in NOTIFICATION_CHANNELS, descriptor rules
│   │       └── cache_keys.go                # notif:* cache-key builders (centralised, single definition per key family)
│   └── adapter/
│       ├── inbound/
│       │   ├── consumer/
│       │   │   ├── auth_consumer.go         # auth-notification-q — PasswordReset, MFAEnrolled, MFAReset (self-service), AccountLockedOut
│       │   │   ├── membership_consumer.go   # membership-notification-q — Dept/Role/Membership events, MFAReset (admin)
│       │   │   ├── tenant_consumer.go       # tenant-notification-q — TenantCreated (cache-warm only), TrialStarted, TenantSuspended, TenantReactivated, TenantSettingChanged
│       │   │   ├── user_consumer.go         # user-notification-q — UserUpdated (email changed, cache eviction), UserProvisioned
│       │   │   ├── delegation_consumer.go   # delegation-notification-q — DelegationStarted/Ended/ReviewRequested/EscalationRequested
│       │   │   ├── workflow_consumer.go     # wf-workflow-notification-q — WorkflowTaskCreated/Reassigned/SlaWarning/SlaBreached/InstanceFinished
│       │   │   ├── tender_consumer.go       # tender-notification-q — 18 Tender event types (§7.1)
│       │   │   ├── billing_consumer.go      # billing-notification-q — billing.events + usage.events (8 event types)
│       │   │   ├── llm_consumer.go          # llm-generation-notification-q — OutlineReady, GenerationCompleted/Failed/Suspended, ArtefactRegenerated
│       │   │   └── dedup.go                 # processOnce / ackUnknown over port.Inbox — claim first, same tx as the projection (DEDUP-1)
│       │   └── sqspipeline/                 # inbound pipeline every queue runs (platform-events pattern)
│       │       ├── consumer.go              # NewConsumer / EnvForQueue defaults, GlueDecodeCodec, WithDLQForwarding, consumer span
│       │       ├── dlq.go                   # RequireDLQ startup preflight — missing RedrivePolicy is fatal at startup
│       │       └── inbound_schema.go        # Validator / ValidatorFunc, validateConsumed, Handler (the composed pipeline chain)
│       └── outbound/
│           ├── postgres/
│           │   ├── notification_repository.go   # InsertOrCollapse (IDEMP-1, COLLAPSE-1), FindForCollapse (idx_notif_collapse FOR UPDATE)
│           │   ├── delivery_repository.go       # InsertBatch (IDEMP-2, HOLD-1 held status), CancelForUser (cascade hold cancellation)
│           │   ├── settings_repository.go       # GetTenantSettings — SELECT on tenant_notification_settings (role: SELECT only)
│           │   ├── suppression_repository.go    # IsSuppressed — SELECT on email_suppressions via SECURITY DEFINER function
│           │   ├── target_repository.go         # ResolveTargets — push_devices, chat_user_links, chat_integrations lookups
│           │   ├── idempotency_repository.go    # InboxRepository: port.Inbox / port.InboxPruner over inbox.Store, shared by all 9 consumers
│           │   ├── db.go                        # DSNFromEnv / pool config, wrapConnErr (SQLSTATE helpers), SystemPoolConfig (no BYPASSRLS pool — this service has none)
│           │   └── logger_adapter.go            # port.Logger → pgcommon domain.Logger bridge
│           ├── valkey/
│           │   └── cache.go                     # go-redis/v9 — notif:tenant, notif:roster, notif:prefs, notif:contact, notif:billing-contact,
│           │                                    #   notif:dedup:defer, notif:cascade, notif:unread (advisory only — CACHE-2/CACHE-9)
│           ├── eventbus/
│           │   ├── publisher.go                 # Enqueue / EnqueueOrdered (outbox.EnqueueOrdered keyed tenant_id/notification_id — OUTBOX-2)
│           │   ├── routing_publisher.go         # RoutingPublisher (2 SNS topics): notification.events (NotificationCreated, NotificationRead)
│           │   │                                #   and notification-dispatch (<Channel>DeliveryRequested); routes by domain.TopicForEvent(type)
│           │   ├── glue_codec.go                # GlueCodec (events.Codec) — one per topic; version UUID resolved at startup by definition
│           │   │                                #   notification-events-registry / notification-dispatch-registry; falls back to NoopCodec when ARN unset
│           │   └── schemas/*.json               # embedded JSON Schema Draft-07 files — 6 produced (NotificationCreated, NotificationRead,
│           │                                    #   Email/Push/Slack/TeamsDeliveryRequested) + consumed schemas per queue; ValidatingCodec fail-closed
│           ├── iamorgm/                         # HTTP client — I-9 (default locale), I-17 (plan-context), I-21 (member roster by role/dept/all)
│           │                                    #   IAMORGM_TIMEOUT_MS=2000; fails open (I-17 → no tenant gate; I-21 → empty roster, outcome user_gate)
│           ├── userprofile/                     # HTTP client — POST /internal/users/notification-context (batch ≤100 user IDs)
│           │                                    #   USER_PROFILE_TIMEOUT_MS=2000; fails open — no channel deliveries for users with no contact data
│           ├── billing/                         # HTTP client — B-I2 GET /internal/tenants/:id/billing-contact
│           │                                    #   BILLING_TIMEOUT_MS=2000; fails open — skip billing-contact delivery row
│           ├── tender/                          # HTTP client — GET /internal/notifications/context/:tender_id (per-recipient subject metadata)
│           │                                    #   TENDER_TIMEOUT_MS=2000; fails open — omit subject_ref fields, render at C0
│           ├── httpx/                           # otelhttp-instrumented shared http.Client factory — adopted by all 4 outbound clients;
│           │                                    #   injects W3C traceparent + x-request-id forwarding on every call
│           └── metrics/                         # business.go — Tier-1/2 via gincommon.NewShared*Vec (platform_*, outbox_*, dlq_*);
│                                                #   Tier-3 via NewCounterVec/NewHistogramVec (notification_router_*); registry.go
├── pkg/requestctx/                              # context.go — typed RequestContext{TenantID} (no UserID — router is not on the HTTP path);
│                                                #   guc.go — WithTenant (RLS-6 SET LOCAL app.tenant_id), used per-recipient inside RunInTx
├── api/
│   └── asyncapi.yaml                            # notification.events / notification-dispatch — AsyncAPI 3.0 source of truth for produced events
├── docs/
│   ├── lld/                                     # this document
│   ├── observability/                           # README, metric-registry.md, runbooks.md
│   └── errors.md
├── deploy/
│   ├── helm/                                    # Deployment + HPA(2–6 on CPU + SQS depth) + PDB + NetworkPolicy + AuthorizationPolicy + PrometheusRule + ServiceMonitor
│   ├── iam/                                     # IRSA policies (SQS consume, SNS publish on notification.events + notification-dispatch, KMS decrypt for billing contact)
│   └── monitoring/                              # app-alerts.yml (DLQ spike, outbox lag, recipient unresolved, schema invalid), dashboards/
├── test/{unit,postgres,integration,e2e}/
└── Dockerfile  docker-compose.yml  Makefile  go.mod  .golangci.yml
```

**The schema-governance workspace is `internal/adapter/outbound/eventbus/schemas/`**, colocated with the eventbus adapter and embedded directly into the `ValidatingCodec` via `//go:embed schemas/*.json`. Each `*.json` file is a JSON Schema Draft-07 document for one event type. `schema-gov extract` generates them from `api/asyncapi.yaml`; `schema-gov validate` checks AsyncAPI coverage; `schema-gov diff` detects breaking changes; `schema-gov register` uploads to the Glue Schema Registry. The committed set is checked for drift in CI by `extract --check`. There are **6 produced schemas** (one per outbox event type the router publishes) and one consumed schema file per consumed event type (covering the 50+ events across 9 queues).

**The outbox runner is wired inside `cmd/router/main.go`** alongside the 9 SQS consumers. OUTBOX-1 makes this service the sole relay in the Notification domain: `notification-api` and `notification-jobs` both write outbox rows but have no runner. The runner uses `RoutingPublisher` (§7.3) to route each outbox row to one of two SNS topics based on `domain.TopicForEvent(env.Type)`. An unset `SNS_TOPIC_*_ARN` causes `buildRoutingPublisher` to substitute `eventbus.NoopPublisher{}` for that lane (dev/test only); a `nil` lane at runtime returns a descriptive error rather than silently dropping the row.

**Two metric-exporter goroutines** run inside `cmd/router` (not CronJobs): `outbox_pending_gauge` (5-min scrape of unrelayed outbox rows) and `dlq_depth_gauge` (5-min scrape of `ApproximateNumberOfMessagesVisible` across all 9 DLQs). These are gauge exporters, not CronJobs, and are not counted against `notification-jobs`' job count.

### 3.1 Shared library dependencies (HLD §3.3)

```
require (
    github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2     v2.9.0
    github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2        v2.4.0
    github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2      v2.2.0
    github.com/BCBP-SOLUTIONS-FZC-LLC/notification-common       v1.0.0-rc.1
)
```

`notification-common` (adopted at `v1.0.0-rc.1`, tagged 9 December 2026) supplies the **type catalog** (`pkg/catalog`), the **channel adapter contracts and registry** (`pkg/channel`), the **domain model** (`pkg/domain`), **shared store queries ST-1 to ST-5** (`pkg/store`), the **preference evaluation** (`pkg/prefs`), **collapse keys** (`pkg/collapse`), and the **`RoutingPublisher`** (`pkg/notifevents`). Every Notification service pins the same version in a coordinated release (§19.1). A change to the catalog, templates or AsyncAPI is a new library version, picked up by the router (which chooses types) and the dispatcher (which renders them) in the same release.

`platform-gincommon/v2` is used for **metrics and observability only** — `MetricsRegisterer`, `NewShared*Vec`, `NewCounterVec`, `NewHistogramVec`, `InitTracingWithConfig`, `NewSpanTracer`, `MetricsHandler` (served on `METRICS_PORT` 9090). The router has **no Gin HTTP server** — `gincommon.ObservabilityMiddlewares` and `ProtectedMiddlewares` are not used. `ServiceName = "notification-router"`, `Domain = "notification"`.

`platform-pgcommon/v2` usage mirrors the platform standard: `NewPool` + `ConfigFromEnv`, `PGBouncerMode` env-driven, `GUCProvider = GUCSetFromContext` (binds `app.tenant_id` **transaction-locally** via `set_config(…, is_local => true)` on every checkout — RLS-6), `RunInTxWithRetryOpts` (retries `40P01`/`40001`), SQLSTATE helpers (`IsConnectionException`/`IsInsufficientResources`/`IsOperatorIntervention` → 503 `db_unavailable`; `IsSerializationFailure`/`IsDeadlock` → retry), `Pool.Health`, `Pool.DrainAndClose`, `migrate.Runner`. **There is no BYPASSRLS `sysPool`** — the router has no cross-tenant reads; every query runs with `app.tenant_id` set.

`platform-schemagov` is not a Go module. It is a Python 3.12 CLI (`schema-gov`), pinned at v0.4.0. CI installs it from source (`pip install git+…@v0.4.0`); local `make` targets run the Docker image `ghcr.io/bcbp-solutions-fzc-llc/platform-schemagov:0.4` with the repo mounted at `/workspace`. It governs `api/asyncapi.yaml` → `schemas/*.json` lifecycle (extract, validate, diff, register) with zero presence in application code. See §7.3.1.

### 3.2 Dependency rules (enforced in CI)

Identical to the platform-wide standard enforced in `iam-org-membership` and siblings: `core/domain` → nothing external; `core/port` → `core/domain` only; `core/service` → `core/domain` + `core/port`; `adapter/*` implements `core/port`. Enforced by `go-arch-lint` (`.go-arch-lint.yml`), which declares:

- `core_domain`, `core_port`, `core_service` as separate components with strict inward-only dep rules
- `inbound_pipeline` (`internal/adapter/inbound/sqspipeline`) — may depend on `adapters_inbound`, `port`, `domain`, `observability` only; must never import an outbound adapter
- `httptransport` (`internal/adapter/outbound/httpx`) — shared factory; may be imported by all four HTTP clients but not by `core/*`
- `observability` (`internal/adapter/outbound/metrics`) — may be imported by adapters but not by `core/domain`
- `cmd` — the only component allowed to import everything

**Three CI-enforced invariants** sit alongside `go-arch-lint`:

1. **Database access rule** — `pgxpool.New`/`pgxpool.NewWithConfig`/`pgxpool.Connect`/`pgx.Connect`/`sql.Open` are banned everywhere except `cmd/` by a `golangci-lint` `forbidigo` rule (`.golangci.yml`). Every pool goes through `pgcommon.NewPool`.
2. **Outbox/events bypass rule** — raw `aws-sdk-go-v2` SNS/SQS calls and hand-built `events.Envelope{}` are banned by `.github/scripts/check-forbidden-events-bypass.sh`. Every event publish goes through `platform-events` (`outbox.Enqueue`/`EnqueueOrdered`).
3. **Outbox mutation rule** — direct SQL against `outbox_events` outside the `eventbus/publisher.go` adapter is banned by `.github/scripts/check-outbox-access.sh`. The outbox is the sole path; no service writes delivery-dispatch messages directly to SQS.

A known layering trap: `internal/adapter/outbound/eventbus/publisher.go` must not import `postgres` directly for `TxFromContext` — `WithTx`/`TxFromContext` live in `internal/core/port/tx_runner.go` and are the only seam the publisher may cross. `go-arch-lint` catches this if it regresses; re-verify after any rebase touching `eventbus/publisher.go`.

### 3.3 Shared library integration

#### 3.3.1 `platform-gincommon/v2`

Used for metrics, tracing and logging only — no HTTP middleware chain. `gincommon.InitTracingWithConfig(cfg)` starts the OTel tracer at process startup. `gincommon.MetricsHandler()` is served on `METRICS_PORT` (9090) over a minimal `net/http` listener, not a Gin router (the router has no Gin dependency at all). `gincommon.NewShared*Vec` wires Tier-1 (`platform_*`) and Tier-2 (`notification_*`) metrics onto the same `MetricsRegisterer` that Tier-3 (`notification_router_*`) metrics use. `gincommon.RequestContext` is not used — the router is not on the HTTP request path.

#### 3.3.2 `platform-pgcommon/v2`

`postgres/db.go` calls `pgcommon.NewPool(ctx, pgcommon.ConfigFromEnv())`. `GUCProvider = pgcommon.GUCSetFromContext` binds `app.tenant_id` from `requestctx.TenantFromContext(ctx)` on every pool checkout, transaction-locally. The router uses `RunInTxWithRetryOpts` (via `port.TxRunner`) for the main writing transaction (ATOMIC-1); every SELECT that touches a tenant-scoped table also runs inside the GUC-bound pool so RLS-1..RLS-6 apply. `Config.StatementTimeout = PG_STATEMENT_TIMEOUT` (default 5 s), `Config.LockTimeout = PG_LOCK_TIMEOUT` (default 1000 ms). `Pool.Health()` drives the `/healthz` probe (served on `METRICS_PORT`). `Pool.DrainAndClose(ctx)` is called in the SIGTERM shutdown sequence.

**No BYPASSRLS pool.** The router has no cross-tenant code paths. The `notification-jobs` service holds the BYPASSRLS pool for partition management and stuck-delivery sweeps (§5.4 of the HLD).

**Error classification** uses the SQLSTATE helpers only — no text matching: `IsSerializationFailure`/`IsDeadlock` → `pgcommon.RunInTxWithRetryOpts` retries up to 3 times; `IsConnectionException`/`IsInsufficientResources` → `db_unavailable` → SQS redelivery; `IsUniqueViolation` on `uq_notifications_event` or `uq_delivery` → replay-safe `ON CONFLICT DO NOTHING` (IDEMP-1/IDEMP-2 — not an error).

#### 3.3.3 `platform-events/v2`

The router is a **substantive consumer** of 9 SQS queues and the **sole outbox runner** in the Notification domain.

**Consumer side.** Each queue uses `events.NewConsumer(events.EnvForQueue(prefix), codec, events.WithDLQForwarding(dlqPublisher))`. `GlueDecodeCodec` decodes the 18-byte Glue header and validates the payload against the producer's registered schema before the handler sees the bytes. `WithDLQForwarding` forwards to `<queue>-dlq` on the 5th receive attempt (`SQS_MAX_RECEIVE_COUNT = 5`, per HLD §10.1); on the 5th receive the platform-events pipeline forwards to the DLQ and acks the original. `RequireDLQ` checks for a `RedrivePolicy` at startup and panics if absent — a missing DLQ is a deployment error, not a runtime error. The inbox dedup (`pkg/inbox`) is shared by all 9 consumers through one `InboxRepository`, keyed `(event_id, "notification-router")`.

**Producer side (outbox runner).** `outbox.Runner` is wired in `cmd/router/main.go`, using `RoutingPublisher` as the `events.Publisher` implementation. `outbox.EnqueueOrdered(key = tenant_id/notification_id)` guarantees in-order relay per notification (OUTBOX-2): `NotificationCreated` and all `<Channel>DeliveryRequested` rows for the same `notification_id` are published in creation order. The runner polls the `outbox_events` table, publishes, marks rows as published, and prunes them after 8 days (via the `outbox-prune` CronJob in `notification-jobs`). An unrelayed outbox row older than 15 minutes triggers the `NotificationRouterOutboxLag` alert (§11.1).

**`RoutingPublisher`** (`notification-common` `pkg/notifevents`) holds two pre-built `events.Publisher` fields: one for `notification.events` SNS and one for `notification-dispatch` SNS. Routing is per-envelope via `domain.TopicForEvent(env.Type)`: `NotificationCreated` and `NotificationRead` go to `notification.events`; every `<Channel>DeliveryRequested` goes to `notification-dispatch`. Unlike `iam-org-membership`'s local `RoutingPublisher`, this service's implementation lives in `notification-common` so the dispatcher and the router share the same routing table. A mixed-topic batch publishes both lanes and merges failures into one `*events.BatchError`.

#### 3.3.4 `notification-common`

The router is the **primary consumer** of `notification-common`'s processing contracts. At startup:

- `pkg/catalog.Load()` — loads the 67 notification type definitions from the library's embedded data. Each `CatalogRule` carries `TypeCode`, `Urgency`, `Mandatory`, `DefaultChannels`, `CollapseKey` template, and `RecipientSelector`. No network call; fails at startup if the catalog is internally inconsistent (CAT-V1..CAT-V10).
- `pkg/channel.NewRegistry(enabledChannels)` — builds the runtime channel registry from `NOTIFICATION_CHANNELS` (e.g. `in_app,email,push,slack,teams`). An unknown or repeated name panics at startup. `in_app` is always required; removing it panics.
- `pkg/notifevents.NewRoutingPublisher(notifEvents, dispatch)` — wires the two SNS publishers. Called from `cmd/router/wiring.go`.
- `pkg/schema.Check(db)` — validates that the schema applied by `notification-api`'s migrate hook meets the minimum version this router binary requires. Refuses to start if the schema is behind.

During processing, `pkg/catalog.RuleForType(type_code)` is called in step 3 of every pipeline event (§5.2). `pkg/collapse.KeyFor(rule, event)` builds the collapse key string. `pkg/prefs.EvaluateChannels(rule, userPrefs, tenantSettings, channelRegistry)` applies the preference algorithm. `pkg/domain.NewNotificationID(eventID, userID, typeCode)` and `pkg/domain.NewDeliveryID(notifID, channel, targetRef)` generate the deterministic UUIDv5 IDs (IDEMP-1/IDEMP-2).

---

## 4. Data Model

### 4.1 Extensions and enums

```sql
CREATE TYPE notif_urgency  AS ENUM ('normal', 'high', 'critical');
CREATE DOMAIN notif_channel AS text CHECK (VALUE ~ '^[a-z][a-z0-9_]{1,31}$');
CREATE TYPE delivery_status AS ENUM ('pending', 'held', 'sent', 'delivered', 'failed', 'suppressed', 'cancelled');
```

These types are owned and created by `notification-common`'s consolidated base migration.

### 4.2 Tables (sole writer: notification-router)

```sql
-- notifications: one row per recipient per notification event
CREATE TABLE notifications (
  id               uuid,         -- UUIDv5(source_event_id || user_id || type_code) — IDEMP-1
  tenant_id        uuid,         -- RLS key
  user_id          uuid,
  type_code        text,         -- 67 known values from notification-common catalog
  urgency          notif_urgency,
  source_event_id  uuid,         -- the CloudEvents id from the producing service
  collapse_key     text,         -- NULL if no collapse rule for this type
  collapse_count   int DEFAULT 1,-- incremented when a collapse hit occurs (COLLAPSE-1)
  title            text,
  body             text,
  deep_link        text,
  subject_ref      jsonb DEFAULT '{}', -- {kind, id} of the primary subject (tender, task, etc.)
  created_at       timestamptz,  -- source event's CloudEvents `time`, not now()
  read_at          timestamptz,
  archived_at      timestamptz,
  PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);
-- Range partitioned monthly; partition management by notification-jobs.

-- notification_deliveries: one row per external channel per notification
CREATE TABLE notification_deliveries (
  id                      uuid,  -- UUIDv5(notification_id || channel || target_ref) — IDEMP-2
  tenant_id               uuid,
  notification_id         uuid,
  notification_created_at timestamptz, -- FK to notifications partition key
  channel                 notif_channel,
  target_ref              text,  -- opaque channel-specific ref: email addr hash, device token hash, etc.
  target_address_enc      bytea, -- KMS-encrypted target address (billing contact only, §6.2)
  status                  delivery_status DEFAULT 'pending',
  hold_until              timestamptz,   -- cascade hold expiry (HOLD-1); NULL = not held
  attempt_count           int DEFAULT 0,
  provider_message_id     text,
  last_error_code         text,
  created_at              timestamptz DEFAULT now(),
  updated_at              timestamptz DEFAULT now(),
  recipient_kind          text DEFAULT 'user', -- 'user' | 'address' (HLD §9.2, decision LC-D5)
  credential_link_hash    bytea, -- SHA-256 of the credential link (reactivation link or export link) fetched at send time — audit trail per HLD §9.2
  PRIMARY KEY (id, notification_created_at)
) PARTITION BY RANGE (notification_created_at);
```

### 4.3 Tables read by this service

| Table | Access | Purpose |
|---|---|---|
| `tenant_notification_settings` | SELECT | Per-tenant enabled channels, suppressed types, urgency overrides |
| `email_suppressions` | SELECT | Bounced/unsubscribed email addresses |
| `push_devices` | SELECT | Active push device tokens per user |
| `chat_integrations` | SELECT | Tenant-level Slack/Teams workspace links |
| `chat_user_links` | SELECT | Per-user Slack/Teams user IDs |

`outbox_events`, `outbox_dead_letters`, and `processed_events` are owned by `platform-events/v2` and created by `notification-common`'s base migration; the router reads and writes them via library APIs, not raw SQL.

### 4.4 Row-Level Security

RLS on `notifications` and `notification_deliveries` mirrors the pattern used across the platform:

```sql
ENABLE ROW LEVEL SECURITY;
FORCE ROW LEVEL SECURITY;
REVOKE ALL FROM PUBLIC;
CREATE POLICY tenant_isolation ON notifications
  USING      (rls_check_tenant(tenant_id, 'notifications'))
  WITH CHECK (rls_check_tenant(tenant_id, 'notifications'));
```

The router sets `app.tenant_id` GUC **per recipient** via `requestctx.WithTenant` inside the `RunInTx` closure — one recipient = one GUC binding. `SET LOCAL` semantics prevent GUC leaks across PgBouncer backends (RLS-6).

For events that touch multiple recipients (role roster expansion, all-users broadcast), each recipient's write is wrapped in its own `WithTenant` call inside the shared `RunInTx`. Since all recipients are in the same tenant, the GUC is the same value — but the per-recipient binding is explicit to satisfy the CI grep that rejects session-scoped `SET app.tenant_id`.

The `notification_router` application role has SELECT on all read-only tables and INSERT/UPDATE on `notifications`, `notification_deliveries`, `outbox_events`, and `processed_events`. It has no DELETE privilege. `notification_migrator` (BYPASSRLS) is used only by the Helm migration hook from `notification-api`.

### 4.5 Platform tables (no RLS)

| Table | Library owner | Accessed via |
|---|---|---|
| `outbox_events` | `platform-events/v2` | `outbox.EnqueueOrdered`, outbox runner |
| `outbox_dead_letters` | `platform-events/v2` | `DLQPublisher.SendToDLQ` |
| `processed_events` | `platform-events/v2` | `inbox.Process` |

These tables have no tenant column and therefore carry no RLS policy. They are platform-infrastructure tables that exist once per database schema.

---

## 5. Processing Pipeline (replaces "API Contract" — this service has no REST surface)

### 5.1 Conventions

- Every event enters the pipeline through `RouterService.ProcessEvent(ctx, envelope)`.
- The same 11-step pipeline runs regardless of which queue the event arrived on.
- Every pipeline execution produces exactly one `notification_router_events_consumed_total` data point with `outcome` label.
- Steps 1–9 are pre-transaction; step 10 is the single atomic write; step 11 is post-commit.
- Failure at any step prior to step 10 returns without commit; SQS redelivers (unless the disposition is "ack").

### 5.2 Pipeline stages

```
1. ValidateSchema
   └─ events.GlueDecodeCodec validated the envelope bytes already (inbound pipeline)
   └─ RouterService re-validates the parsed payload against the notification-common schema
   └─ On schema_invalid: count metric (outcome=schema_invalid), DLQ forward, ack — NEVER retry

2. DeduplicateInbox (DEDUP-1)
   └─ port.Inbox.Process(ctx, event_id, "notification-router")
   └─ If already claimed: count metric (outcome=dedup_skip), ack, return

3. LookupCatalogRule
   └─ notification-common CatalogService.RuleForType(type_code)
   └─ On no_rule: count metric (outcome=no_rule), ack (not an error — ack prevents DLQ churn)

4. ResolveRecipients (§5.4)
   └─ From payload (direct user_id), role roster (IAM I-21), dept expansion, billing contact, all-users
   └─ filter: only active users (USER-GATE-1); two exceptions: access.removed_from_tenant, tenant mandatory

5. LoadContactAndPreferences (§6.1)
   └─ User Profile batch call (up to 100 users per request)
   └─ Valkey cache: notif:contact:<user_id> (300s), notif:prefs:<user_id> (60s)

6. ApplyTenantPolicy (TENANT-GATE-1)
   └─ Read notif:tenant:<id> cache (300s) → IAM I-17 on miss
   └─ Suspended/trial_expired tenants: allow billing.*, tenant.*, security.* type_codes only, email channel only

7. ApplyUrgencyGate
   └─ Drop if resolved urgency < tenant minimum_urgency setting

8. ApplySelfActionSuppression
   └─ For each recipient: if event envelope actor_id == recipient.user_id → skip external channel deliveries for this recipient (inbox delivery still written)
   └─ Exception: mandatory catalog rules (Mandatory=true) are not suppressed
   └─ No metric for self-suppressed deliveries; silently drops channel rows only

9. ApplyCollapse (COLLAPSE-1)
   └─ For each recipient: SELECT from notifications WHERE user_id=? AND collapse_key=? AND read_at IS NULL
      AND created_at > now() - '10 min'::interval FOR UPDATE
   └─ On hit: UPDATE collapse_count++, skip writing new row (count metric collapse_hit)

10. WriteTx (ATOMIC-1) — one RunInTx per event (not per recipient)
    └─ Inbox claim (first write — DEDUP-1 start-of-tx)
    └─ For each recipient:
         a. INSERT notifications ON CONFLICT (id, created_at) DO NOTHING (IDEMP-1)
         b. INSERT notification_deliveries per eligible channel ON CONFLICT DO NOTHING (IDEMP-2)
            - in_app channel row always written (delivery = in-app read)
            - email: check email_suppressions, check push_devices, check preferences
            - push: check push_devices
            - slack/teams: check chat_user_links, chat_integrations
         c. If cascade hold (HOLD-1): write delivery rows as status='held', hold_until=now()+2min
            skip dispatch outbox row for held deliveries
         d. outbox.EnqueueOrdered(NotificationCreated, tenant_id/notification_id)
            -- EVENT-2: NotificationCreated always enqueued before any DeliveryRequested
            Exception: for `inbox:false` catalog types (e.g. `access.removed_from_tenant`),
            skip outbox.EnqueueOrdered(NotificationCreated)
         e. For each non-held external channel delivery:
            outbox.EnqueueOrdered(<Channel>DeliveryRequested, tenant_id/notification_id)
    └─ COMMIT

11. IncrUnread (post-commit)
    └─ For each recipient with inbox delivery: INCR notif:unread:<tenant>:<user>
    └─ Failure is non-fatal (Valkey eventual; counter corrected on next read by notification-api)
```

### 5.3 Per-queue event types and routing

**IAM Auth** (`auth-notification-q` ← `iam.auth.events`):

| Inbound event | type_code | Recipient |
|---|---|---|
| `PasswordReset` | `security.password_changed` | `payload.user_id` |
| `MFAEnrolled` | `security.mfa_enrolled` | `payload.user_id` |
| `MFAReset` (self-service) | `security.mfa_reset` | `payload.user_id` |
| `AccountLockedOut` | `security.account_locked` | `payload.user_id` | _collapse window = 15 min (overrides default 10 min via catalog CollapseWindow field — HLD §6.3)_ |

**IAM Membership** (`membership-notification-q` ← `iam.membership.events`):

| Inbound event | type_code | Recipient |
|---|---|---|
| `DepartmentMembershipGranted` | `access.department_granted` | `payload.user_id` |
| `DepartmentMembershipRevoked` | `access.department_revoked` | `payload.user_id` |
| `DepartmentMembershipLevelChanged` | `access.department_level_changed` | `payload.user_id` |
| `TenantRoleGranted` | `access.role_granted` | `payload.user_id` |
| `TenantRoleRevoked` | `access.role_revoked` | `payload.user_id` |
| `MembershipRevoked` | `access.removed_from_tenant` | `payload.user_id` (cascade hold triggers); inbox written as `read_at=now(), archived_at=now()` (inbox:false); `NotificationCreated` outbox event suppressed |
| `MFAReset` (admin) | `security.mfa_reset` | `payload.user_id` + `payload.actor_id` |
| `TenantMembershipsPurged` | — | `payload.tenant_id` — purges all notification rows and deliveries for the tenant; uninstalls Slack/Teams integrations; no notification row written |

**IAM Tenant** (`tenant-notification-q` ← `iam.tenant.events`):

| Inbound event | type_code | Recipient |
|---|---|---|
| `TenantCreated` | — | Cache warm only, no notification |
| `TrialStarted` | `tenant.trial_started` | Tenant owner role (I-21) |
| `TenantSuspended` (source=billing_lapse) | `tenant.suspended` | Billing contact (B-I2) + all admins (I-21) |
| `TenantSuspended` (source=operator) | `tenant.suspended_by_operator` | Tenant owner role (I-21) |
| `TenantReactivated` | `tenant.reactivated` | Tenant owner + all admins (I-21) |
| `TrialExpired` | `tenant.trial_expired` | Tenant owner role (I-21) |
| `TenantConverted` / `DirectPaidSignup` | `tenant.welcome_paid` | All users (I-21 `recipient_all`) |
| `TenantSettingChanged` | — | Cache eviction only: evicts `notif:tenant:<id>`; no notification row written |

**IAM User** (`user-notification-q` ← `iam.user.events`):

| Inbound event | type_code | Recipient |
|---|---|---|
| `UserProvisioned` | `account.onboarding_complete` | `payload.user_id` + `payload.invited_by` (if present — advisory) |
| `UserUpdated` (email changed) | `security.email_changed` | `payload.user_id`; also evicts `notif:contact:<user_id>` and `notif:prefs:<user_id>`. Email-only delivery — no inbox row written (`inbox: false` per HLD §6.1 catalog rule). Two recipients: old and new email address. Event carries no `tenant_id` — router calls IAM I-8 to resolve the user's tenants |
| `UserDeleted` | — | `payload.user_id` — hard-deletes all notification rows and deliveries for the user across all tenants; deactivates push_devices; cancels pending deliveries; no notification row written |
| `UserStatusChanged` | — | `payload.user_id` — if status becomes inactive/suspended: cancels pending deliveries, deactivates push_devices; no notification row written |

**IAM Delegation** (`delegation-notification-q` ← `iam.delegation.events`):

| Inbound event | type_code | Recipient |
|---|---|---|
| `DelegationStarted` | `access.delegation_started` | `payload.delegator_id` + `payload.delegate_user_id` |
| `DelegationEnded` | `access.delegation_ended` | `payload.delegator_id` + `payload.delegate_user_id` |
| `DelegationReviewRequested` | `access.delegation_review_due` | `payload.delegator_id` + `payload.delegate_user_id` + tenant admins (I-21) + tenant owner (I-21) — delegate and owner copies are notify-only (Delegation LLD §11.5b) |
| `DelegationEscalationRequested` | `access.delegation_escalation` | Tenant admins (I-21) + tenant owner (I-21) — escalation routes to authority, not participants |

**Workflow** (`wf-workflow-notification-q` ← `wf-workflow-events`):

| Inbound event | Condition | type_code | Recipient |
|---|---|---|---|
| `WorkflowTaskCreated` | `stage_type=prep` | `work.task_assigned` | `payload.assignee_user_ids[]` |
| `WorkflowTaskCreated` | `stage_type=review` | `work.review_requested` | `payload.assignee_user_ids[]` |
| `WorkflowTaskCreated` | `stage_type=approve` | `work.approval_needed` | `payload.assignee_user_ids[]` |
| `WorkflowTaskReassigned` | `initiator=admin` or `initiator=delegation`, `new_user_id` | `work.task_reassigned_to_you` | `payload.new_user_id` |
| `WorkflowTaskReassigned` | `initiator=admin` or `initiator=delegation`, `old_user_id` | `work.task_reassigned_away` | `payload.old_user_id` |
| `WorkflowTaskReassigned` | `initiator=override` | `work.assignee_overridden` | `payload.assignee_user_ids[]` |
| `WorkflowTaskDeferred` | — | `work.task_deferred_back` (defer marker set, no notification row — DEDUP-2) | `payload.assignee_user_ids[]` |
| `WorkflowTaskSlaWarning` | — | `work.sla_warning` | `payload.assignee_user_ids[]` |
| `WorkflowTaskSlaBreached` | — | `work.sla_breached` | `payload.assignee_user_ids[]` + tender admins (I-21) |
| `WorkflowInstanceFinished` | — | `work.workflow_finished` | `payload.started_by_user_id` + tender admins (I-21) |

**Note:** Workflow events with `assignee_user_ids[]` fan out to ALL assignees — one notification row per user in the array.

**Tender** (`tender-notification-q` ← `tender.events`):

| Inbound event | type_code | Recipients |
|---|---|---|
| `TenderReceived` | `work.tender_received` | `payload.recipients[]` (Tender/BD department; **C-TND-3**) |
| `TenderWon` | `work.tender_won` | `payload.recipients[]` (Tender's team) + `payload.bd_owner_user_id` |
| `TenderLost` | `work.tender_lost` | `payload.recipients[]` + `payload.bd_owner_user_id` |
| `TenderDeadlineApproaching` | `work.tender_deadline_approaching` | Tender admins (I-21) for `submission_deadline`, `clarification_deadline`, `offer_validity`, `lapse_proposal`, `won_review`; `payload.recipients[]` for `package_offer_due`, `security_validity`, `security_coverage_gap` |
| `TenderDeadlineMoved` | `work.tender_deadline_moved` | `payload.recipients[]` |
| `TenderAddendumReceived` | `work.tender_addendum_received` | `payload.recipients[]` (affected departments; grant-checked for restricted tenders) |
| `TenderAccessGranted` | `work.tender_access_granted` | `payload.user_id` (the grantee) |
| `TenderDecisionRecorded` | `work.decision_approval_needed` (state=`awaiting_approval`) | `payload.recipients[]` (dept of open approval slots) + role holders via router rule `approval_slot_roles` (I-21) |
| `TenderDecisionRecorded` | `work.decision_sealed` (state=`sealed`) | `payload.accountable_user_id` |
| `TenderSubmissionIssued` | `work.submission_issued` | `payload.recipients[]` |
| `TenderSubmissionResponseReceived` | `work.submission_response_received` | `payload.recipients[]` (skipped when `TenderWon`/`TenderLost` follows for same `response_id`) |
| `TenderClarificationIssued` | `work.clarification_issued` | `payload.recipients[]` |
| `TenderClarificationAnswered` | `work.clarification_answered` | `payload.recipients[]` |
| `TenderRevisionStarted` | `work.tender_revision_started` | Tender admins (I-21) + `payload.bd_owner_user_id` |
| `TenderGrantRequired` | `work.tender_grant_required` | Tender admins (I-21) |
| `TenderStageStartFailed` | `work.tender_stage_start_failed` | Tender admins (I-21) |
| `TenderStageTriggerMet` | `work.tender_stage_trigger_met` | Tender admins (I-21) |
| `TenderRecommendationReady` | `work.bid_recommendation_ready` | Tender admins (I-21) |
| `TenderTenantExportReady` | `tenant.export_ready` | Tenant Owner contact (address-only, `recipient_kind='address'`) returned by Tender export link route |

**Note:** Types whose `payload.recipients[]` entries include `{kind: department, id: ...}` are expanded through IAM I-21. Restricted tenders use grant-checked `user` entries only (Tender returns them pre-filtered). The router fetches tender notification-context via §18.4. `TenderTenantExportReady` produces email-only delivery with no inbox row (`inbox: false` per HLD §6.1 catalog rule).

**Billing/Usage** (`billing-notification-q` ← `billing.events` + `usage.events`):

| Inbound event | type_code | Recipients |
|---|---|---|
| `TenantPaymentPastDue` | `billing.payment_past_due` | Tenant owner + billing contact (B-I2) |
| `TenantSubscriptionCancelled` | `billing.subscription_cancelled` | Tenant owner + all admins (I-21) + billing contact (B-I2) |
| `TenantReactivated` (billing) | `billing.reactivated` | Tenant owner + all admins (I-21) |
| `TenantPlanChanged` | `billing.plan_changed` | Tenant owner role (I-21) |
| `TenantSeatsChanged` | `billing.seats_changed` | Tenant owner + all admins (I-21) |
| `TenantQuotaWarning` | `usage.quota_warning` | Tenant owner + all admins (I-21) |
| `TenantQuotaExceeded` | `usage.quota_exceeded` | Tenant owner + all admins (I-21) |
| `TenantQuotaRestored` | `usage.quota_restored` | Tenant owner + all admins (I-21) |

Billing notifications route to billing contacts (B-I2) only for `billing.payment_past_due` and `billing.subscription_cancelled`; `target_address_enc` is KMS-encrypted. Admin recipients receive inbox + email without encryption.

**LLM** (`llm-generation-notification-q` ← `llm.generation.events`):

| Inbound event | type_code |
|---|---|
| `OutlineReady` | `work.outline_review_needed` |
| `GenerationCompleted` | `work.generation_ready` |
| `GenerationFailed` | `work.generation_failed` |
| `GenerationSuspended` | `work.generation_suspended` |
| `ArtefactRegenerated` | `work.generation_ready` (same type_code as GenerationCompleted — both signal content is ready for review) |

### 5.4 Recipient resolution

Recipients are resolved in this priority order:

| Source | When | IAM call |
|---|---|---|
| `payload.user_id` | Present in envelope (most IAM auth/user events) | None |
| `payload.assignee_user_ids[]` / `payload.recipient_ids[]` | Present in envelope (workflow task assign, LLM/Tender events); delegation events use `payload.delegate_user_id` / `payload.delegator_id` per row | None |
| Role roster | Catalog rule specifies `recipient_role` | I-21 `GET /internal/tenants/:id/members?role=<role>` |
| Department roster | Catalog rule specifies `recipient_dept` | I-21 `GET /internal/tenants/:id/members?dept_id=<dept>` |
| All-users | Catalog rule specifies `recipient_all` (tenant.welcome_paid only) | I-21 `GET /internal/tenants/:id/members` |
| Billing contact | Catalog rule specifies `recipient_billing_contact` | B-I2 `GET /internal/tenants/:id/billing-contact` |

If no recipients can be resolved (empty after all sources and USER-GATE-1 filtering), the event is acked with outcome `user_gate` and `notification_router_recipient_unresolved_total` is incremented.

**Tenant gate (TENANT-GATE-1):** For tenants in `suspended` or `trial_expired` status, only `billing.*`, `tenant.*`, and `security.*` type_code families are allowed. All other types are acked with `outcome=tenant_gate`. Channel restriction: only `email` delivery is written; inbox delivery is always written regardless of tenant status. For tenants in `cancelled` (read-only grace) status, `work.*` type_code family is additionally suppressed (no work events can be generated for cancelled tenants; Workflow pauses every instance of a cancelled tenant). `cancelled` tenants still receive `billing.*`, `tenant.*`, and `security.*` types.

**Note: OQ-7** — `usage.quota_exceeded` is marked mandatory in the catalog but `usage.*` is not in this allow-list; see §16 OQ-7.

**User gate (USER-GATE-1):** Only users with `active` membership in the tenant receive delivery rows. Users with `suspended` or `left` status receive the inbox row only (no channel deliveries). Two exceptions:
1. `access.removed_from_tenant` — the removed user must receive their own removal notification.
2. Tenant-level mandatory types defined in the catalog rule.

### 5.5 Outcome codes

| Outcome | Meaning | Disposition |
|---|---|---|
| `processed` | Event fully processed; at least one notification row written | Ack |
| `no_rule` | No catalog rule for the event's type_code | Ack (not an error) |
| `dedup_skip` | Event already processed (`processed_events` hit) | Ack |
| `schema_invalid` | Payload does not match registered Glue schema | DLQ forward, ack |
| `tenant_gate` | Tenant suspended/trial_expired + non-allowed type | Ack |
| `user_gate` | Zero eligible recipients after USER-GATE-1 filter | Ack |

---

## 6. Caching Design

### 6.1 Keys, values, TTLs

| Key | TTL | Populated by | Evicted by |
|---|---|---|---|
| `notif:tenant:<id>` | 300 s | IAM I-17 call on miss | TTL-only |
| `notif:roster:<id>:<role>` | 60 s | IAM I-21 call on miss | TTL-only |
| `notif:roster:<id>:dept:<dept_id>` | 60 s | IAM I-21 call on miss | TTL-only |
| `notif:roster:<id>:all` | 60 s | IAM I-21 call on miss | TTL-only |
| `notif:prefs:<user_id>` | 60 s | User Profile call on miss | `UserUpdated` event |
| `notif:contact:<user_id>` | 300 s | User Profile call on miss | `UserUpdated` event |
| `notif:billing-contact:<tenant_id>` | 300 s | Billing B-I2 call on miss | TTL-only |
| `notif:dedup:defer:<key>` | 7 days | On `work.task_deferred_back` | TTL (7 days > SQS max lifetime) |
| `notif:cascade:<tenant>:<user>` | 2 min | On `MembershipRevoked` | TTL |
| `notif:user-tenants:<user_id>` | 60 s | IAM I-8 call on miss | `UserUpdated` event |
| `notif:unread:<tenant>:<user>` | no TTL | INCR after commit | DECR by notification-api on mark-read |

### 6.2 Event processing cache algorithm

On each `ProcessEvent` call, the router:

1. Checks `notif:tenant:<id>` — calls IAM I-17 on miss and populates (300 s).
2. Checks `notif:roster:<id>:<role>` for role-based recipients — calls IAM I-21 on miss and populates (60 s).
3. Checks `notif:contact:<user_id>` and `notif:prefs:<user_id>` per user — calls User Profile batch on miss and populates per-user entries individually.
4. Checks `notif:billing-contact:<tenant_id>` for billing-contact events — calls B-I2 on miss.
5. Checks `notif:cascade:<tenant>:<user>` to detect active cascade hold.

### 6.3 Invalidation

- `notif:contact:<user_id>` and `notif:prefs:<user_id>` are explicitly DEL'd when a `UserUpdated` event is processed via `user-notification-q`.
- All roster and tenant keys rely on TTL expiry only — no active invalidation.
- `notif:unread:<tenant>:<user>` is decremented by `notification-api` on mark-read and set to 0 on mark-all-read; it is never TTL-evicted.

### 6.4 Cache failure mode

All caches are **advisory only**. A miss or Valkey outage degrades to a live call or increased DLQ risk, never a hard failure. The exception is cascade-hold detection: if Valkey is unavailable, hold detection falls back to a synchronous `tenant_notification_settings` check for membership suspension status.

### 6.5 Cache invariants

| Invariant | Statement |
|---|---|
| **CACHE-1** | A cache miss must never cause the event to be DLQ'd — always degrade to a live call |
| **CACHE-2** | `notif:unread` is INCR'd post-commit only; a failed INCR is non-fatal and self-corrects on the next notification-api read |
| **CACHE-3** | `notif:cascade` TTL (2 min) must be >= `CASCADE_HOLD_TTL_SECONDS` env value at all times |
| **CACHE-4** | `notif:dedup:defer` TTL (7 days) must exceed the SQS maximum message retention period (4 days default) |

---

## 7. Event Architecture

### 7.1 Inbound — SQS consumers (intake queues)

| Queue | SNS topic subscribed | Consumer file | DLQ |
|---|---|---|---|
| `auth-notification-q` | `iam.auth.events` | `auth_consumer.go` | `auth-notification-dlq` |
| `membership-notification-q` | `iam.membership.events` | `membership_consumer.go` | `membership-notification-dlq` |
| `tenant-notification-q` | `iam.tenant.events` | `tenant_consumer.go` | `tenant-notification-dlq` |
| `user-notification-q` | `iam.user.events` | `user_consumer.go` | `user-notification-dlq` |
| `delegation-notification-q` | `iam.delegation.events` | `delegation_consumer.go` | `delegation-notification-dlq` |
| `wf-workflow-notification-q` | `wf-workflow-events` | `workflow_consumer.go` | `wf-workflow-notification-dlq` |
| `tender-notification-q` | `tender.events` | `tender_consumer.go` | `tender-notification-dlq` |
| `billing-notification-q` | `billing.events` + `usage.events` ¹ | `billing_consumer.go` | `billing-notification-dlq` |
| `llm-generation-notification-q` | `llm.generation.events` | `llm_consumer.go` | `llm-generation-notification-dlq` |

Filter policies are set at the SNS subscription level; each queue only receives event types relevant to notifications. `SQS_MAX_RECEIVE_COUNT` is 5 on all intake queues (per HLD §10.1 `maxReceiveCount=5`); on the 5th delivery attempt the platform-events pipeline forwards to the DLQ via `DLQPublisher.SendToDLQ` and acks the original. A missing `RedrivePolicy` is fatal at startup (`RequireDLQ`).

¹ `billing-notification-q` carries both `billing.events` and `usage.events` SNS subscriptions. HLD §10.1 defines these as separate physical queues (`billing-notification-q` and `usage-notification-q`); this LLD consolidates them into a single queue to reduce operational overhead — both topic families notify billing contacts and admin roles so a shared consumer is simpler. See OQ-6 (§16).

### 7.2 Serialization format

All events use the CloudEvents v1.0 JSON envelope with `datacontenttype: application/json`. The `data` field is validated against the AWS Glue Schema Registry using `events.GlueDecodeCodec` from `platform-events/v2`. Schema ARNs are configured per queue in `SQS_SCHEMA_ARN_<QUEUE>` environment variables.

### 7.3 Outbound — SNS topics and event types (outbox relay)

| Event | Topic (SNS) | Filter attribute | Consumer |
|---|---|---|---|
| `NotificationCreated` | `notification.events` | — | notification-api (SSE push to browser), analytics |
| `NotificationRead` | `notification.events` | — | analytics |
| `NotificationDeliveryFailed` | `notification.events` | — | analytics (pending N-OD4 — not yet published by this service) |
| `EmailDeliveryRequested` | `notification-dispatch` | `channel=email` | notification-dispatcher (email sub) |
| `PushDeliveryRequested` | `notification-dispatch` | `channel=push` | notification-dispatcher (push sub) |
| `SlackDeliveryRequested` | `notification-dispatch` | `channel=slack` | notification-dispatcher (slack sub) |
| `TeamsDeliveryRequested` | `notification-dispatch` | `channel=teams` | notification-dispatcher (teams sub) |

`RoutingPublisher` is from `notification-common/pkg/notifevents` (not from `platform-events/v2`) and routes each outbox row to one of two SNS topics based on `domain.TopicForEvent(env.Type)`. It never publishes `NotificationCreated`/`NotificationRead` to `notification-dispatch` or delivery-requested events to `notification.events`.

**CloudEvents `source` contract:** All outbound CloudEvents envelopes must set `source = notification-svc` — the SSE gateway silently ignores events with any other source value (HLD §10.2).

**`NotificationCreated` payload** (per HLD §10.2):
```
{
  notification_id:   uuid,
  tenant_id:         uuid,
  user_id:           uuid,
  type_code:         string,
  urgency:           notif_urgency,
  title:             string,         // rendered by notification-common template (in-platform, full content)
  deep_link:         string,         // nullable
  created_at:        timestamp,
  collapse_count:    int             // 1 on first write, incremented by ApplyCollapse
}
```
`user_id` is required and must be a lower-case canonical UUID; the Workflow Stream Gateway dead-letters events that omit it. The `title` on this topic is the in-platform title — §13.1 content minimization does not apply because the topic is internal mesh+SQS.

**`<Channel>DeliveryRequested` payload** (per HLD §10.3 — one shared schema):
```
{
  delivery_id:                uuid,
  tenant_id:                  uuid,
  notification_created_at:    timestamp    // partition key; the dispatcher uses it to hit one partition
}
```
The dispatcher loads all other delivery details (channel, target, type_code, urgency, etc.) from the database using `delivery_id`. This keeps PII out of SQS and means a later unlink or token revocation is always respected at send time.

Outbox rows are enqueued via `outbox.EnqueueOrdered` keyed on `tenant_id/notification_id`. This guarantees that `NotificationCreated` and `<Channel>DeliveryRequested` for the same notification_id are relayed in order (no delivery attempted before the creation event is published). This is encoded as invariant **OUTBOX-2**.

#### 7.3.1 AWS Glue Schema Registry

All outbound events are registered in the AWS Glue Schema Registry under the `notification` registry. Schema evolution follows the Glue compatibility mode `BACKWARD_FULL`. The router validates outbound event schemas at startup by calling `glue.GetSchemaVersion` for each registered event type. Schema ARNs for outbound events are configured in `SNS_SCHEMA_ARN_<EVENT_TYPE>` environment variables.

### 7.4 AsyncAPI contract

The AsyncAPI 3.0 contract for `notification-router` is maintained at `api/asyncapi.yaml` (see §3 directory tree). It defines:
- All 9 inbound SQS channels with message schemas
- 6 outbound SNS channels (`notification.events` and `notification-dispatch`) with per-event message schemas
- Bindings for SQS (DLQ, visibility timeout, max receive count) and SNS (filter policies)

The contract is generated from the Go types in `internal/core/domain/events.go` using `asyncapi-gen` in CI.

### 7.5 Event invariants

| Invariant | Statement |
|---|---|
| **EVENT-1** | Every outbound event carries the originating `source_event_id` as a CloudEvents `correlationid` extension |
| **EVENT-2** | `NotificationCreated` is always enqueued before any `<Channel>DeliveryRequested` for the same notification_id (enforced by `EnqueueOrdered` ordering key) |
| **EVENT-3** | No outbound event is enqueued for a `held` delivery row (HOLD-1) |
| **EVENT-4** | `schema_invalid` inbound events are forwarded to the DLQ and never retried via SQS redelivery |

---

## 8. Key Processing Flows

### 8.1 Standard event processing (happy path)

```
SQS message arrives
  → platform-events pipeline: decode envelope, validate Glue schema
  → RouterService.ProcessEvent
      → DeduplicateInbox (processed_events insert attempt)
      → LookupCatalogRule (notification-common, in-memory)
      → ResolveRecipients (payload / IAM I-21 / B-I2)
      → LoadContactAndPreferences (Valkey → User Profile batch)
      → ApplyTenantPolicy (Valkey → IAM I-17)
      → ApplyUrgencyGate
      → ApplySelfActionSuppression (drop external channels for actor == recipient, unless mandatory)
      → ApplyCollapse (SELECT … FOR UPDATE per recipient)
      → WriteTx (RunInTx):
          inbox claim
          for each recipient:
            INSERT notifications ON CONFLICT DO NOTHING
            INSERT notification_deliveries per channel ON CONFLICT DO NOTHING
            outbox.EnqueueOrdered(NotificationCreated)  -- EVENT-2: before any DeliveryRequested
            outbox.EnqueueOrdered(<Channel>DeliveryRequested) per channel  -- (non-held only)
          COMMIT
      → IncrUnread (Valkey INCR per recipient, non-fatal)
  → SQS ack (message deleted)

Outbox runner (goroutine in same binary):
  → SELECT outbox_events WHERE published_at IS NULL FOR UPDATE SKIP LOCKED
  → Publish to SNS (NotificationCreated to notification.events;
                     DeliveryRequested to notification-dispatch)
  → UPDATE outbox_events SET published_at = now()
```

### 8.2 Cascade hold (MembershipRevoked)

Triggered by `MembershipRevoked` (type_code `access.removed_from_tenant`):

1. Router writes `notif:cascade:<tenant_id>:<user_id>` in Valkey with 2-minute TTL.
2. The `access.removed_from_tenant` notification itself is **not** held — it must always be delivered (USER-GATE-1 exception).
3. For the removed user's subsequent events within the TTL window, `notification_deliveries` rows are written with `status='held'` and `hold_until=now()+CASCADE_HOLD_TTL_SECONDS`. No dispatch outbox row is written for held deliveries.
4. The held-release CronJob in `notification-jobs` polls for `hold_until < now() AND status='held'` and either releases them (re-checks membership) or marks them `suppressed`.

Metric: `notification_router_hold_created_total{type_code}`.

**`inbox:false` behaviour for `access.removed_from_tenant`:** The `access.removed_from_tenant` notification row is written with `read_at = now()` and `archived_at = now()` (inbox:false — immediately read-and-archived), and `NotificationCreated` is not enqueued to the outbox for this type (HLD §6.1). The removed user receives the email delivery but the notification does not appear in their inbox unread count. See pipeline step 10d exception.

#### 8.2.1 Held sibling cancellation on MembershipRevoked (HOLD-1 extension)

Because SNS→SQS standard queues do not preserve order, `TenantRoleRevoked` and `DepartmentMembershipRevoked` for the same user may arrive on `membership-notification-q` **before** `MembershipRevoked`. The router writes those delivery rows as `status='held'` with collapse key `membership_removal:<tenant>:<user>`. When `MembershipRevoked` subsequently arrives within the cascade window, the router performs the following additional steps inside the same `WriteTx`:

1. The router writes `notif:cascade:<tenant_id>:<user_id>` in Valkey (2-min TTL, HOLD-2) — as above.
2. The router scans `notification_deliveries` for rows with `status='held'` for this user where `collapse_key = 'membership_removal:<tenant>:<user>'` within the cascade window (i.e., `created_at > now() - CASCADE_HOLD_TTL_SECONDS`). These are the held `access.role_revoked` and `access.department_revoked` delivery rows from the preceding events.
3. The router cancels these held delivery rows by setting `status='cancelled'` inside the same `WriteTx` (using `DeliveryRepository.CancelForUser`).
4. Their corresponding inbox `notifications` rows are marked `read_at = now()` and `archived_at = now()` so they do not appear in the removed user's inbox.
5. No dispatch outbox row is written for cancelled deliveries (HOLD-1 — `status='cancelled'` delivery rows never produce a dispatch event).
6. If `MembershipRevoked` arrives **after** the cascade window, the held deliveries have already been released by `notification-jobs`; no cancellation is performed and `access.removed_from_tenant` produces its notification in full.

**Collapse key:** `membership_removal:<tenant>:<user>` is the shared collapse key used by `access.role_revoked` and `access.department_revoked` delivery rows written as held. It is set by the catalog rule for those two types and matched by the cancellation scan in step 2 above.

> Note: This is part of the HOLD-1 invariant extension. HOLD-1 states that held delivery rows never produce a dispatch outbox row; the cancellation path adds that held rows matched within the cascade window are proactively cancelled (not merely released) when `MembershipRevoked` confirms the removal.

### 8.3 Collapse (duplicate suppression)

A notification type with a non-null `collapse_key` in its catalog rule is eligible for collapse:

1. Query: `SELECT id, collapse_count FROM notifications WHERE tenant_id=? AND user_id=? AND collapse_key=? AND read_at IS NULL AND created_at > now() - COLLAPSE_WINDOW FOR UPDATE`
2. If a row is found: `UPDATE notifications SET collapse_count = collapse_count + 1 WHERE id=? AND created_at=?` — no new row is inserted, no new delivery rows, no outbox enqueued.
3. If no row: insert normally.

`COLLAPSE_WINDOW` defaults to 10 minutes (configurable via `COLLAPSE_WINDOW_SECONDS` env). The `FOR UPDATE` lock prevents two concurrent events for the same user+type producing two rows instead of one (COLLAPSE-2).

**Per-type collapse window override:** `security.account_locked` uses 900 s (15 min) instead of `COLLAPSE_WINDOW_SECONDS`, matching the realm's maximum lock wait (HLD §6.3). This override is set via the `CollapseWindow` field on the catalog rule.

Metric: `notification_router_collapse_hit_total{type_code}`.

### 8.4 Outbox relay publish

The outbox relay runs as a goroutine in the same binary (`cmd/router/main.go`). It polls `outbox_events` on a configurable interval (`OUTBOX_POLL_INTERVAL_MS`, default 500 ms) and publishes in batches of up to `OUTBOX_BATCH_SIZE` (default 100) rows:

1. `SELECT … FOR UPDATE SKIP LOCKED LIMIT <batch>` — skips rows locked by concurrent relay goroutine on another replica.
2. For each row: call `RoutingPublisher.Publish(ctx, envelope)` → SNS.
3. On SNS success: `UPDATE outbox_events SET published_at = now()`.
4. On SNS failure: increment `attempt_count`; after `OUTBOX_MAX_ATTEMPTS` (default 5), move to `outbox_dead_letters`.

### 8.5 TenantCreated — cache-warm only

`TenantCreated` from `iam.tenant.events` does not produce any notification row. The router uses the event to pre-warm:
- `notif:tenant:<id>` by calling IAM I-17 immediately (before the first real event for the tenant arrives).
- `notif:roster:<id>:owner` for the tenant owner role.

This avoids a cold-miss latency spike on the first real notification event for a new tenant. The event is acked with `outcome=no_rule` (the catalog has no rule for `TenantCreated`).

### 8.6 UserUpdated — cache eviction

`UserUpdated` (email changed) from `iam.user.events`:

1. Resolves the notification `security.email_changed` and writes the standard notification row.
2. Additionally calls `Valkey.Del(notif:contact:<user_id>, notif:prefs:<user_id>)` to evict stale contact data.
3. The eviction is best-effort; a Valkey failure is logged but does not fail the event.

### 8.7 Billing contact delivery

Billing contact delivery is a special recipient kind (`recipient_kind='address'`):

1. Router calls B-I2 `GET /internal/tenants/:id/billing-contact` (cached in `notif:billing-contact:<tenant_id>` for 300 s).
2. The billing contact email address is **KMS-encrypted** (`KMS_NOTIFICATION_KEY_ARN`) before storage in `target_address_enc`.
3. `target_ref` is a SHA-256 hash of the plaintext email address (for deduplication via IDEMP-2).
4. The billing contact does not have a `user_id` in the notification system; `user_id` is set to the platform sentinel UUID for billing contacts.
5. Decryption happens in `notification-dispatcher` at delivery time — the router never decrypts.

### 8.8 LLM department recipient expansion

For LLM generation events, the catalog rule specifies `recipient_dept` using the department ID carried in the event payload. The router calls IAM I-21 `GET /internal/tenants/:id/members?dept_id=<dept>` and fans out one notification row per active department member. The department roster is cached in `notif:roster:<id>:dept:<dept_id>` for 60 s.

### 8.9 Tender restricted-tender handling

For tender events on a restricted tender (`payload.restricted=true`), recipient resolution uses the IAM I-21 role-roster filtered to users with explicit `TenderAccessGranted` ACL entries. The router calls `GET /internal/tenants/:id/members?tender_id=<tender_id>` (IAM I-21 extended parameter). Non-restricted tenders use the standard role-based resolution from the catalog rule.

### 8.10 WorkflowTaskDeferred — defer marker

`WorkflowTaskDeferred` from `wf-workflow-events` is consumed but **no notification row is written** (outcome = `no_rule`). Instead, the router sets a Valkey defer marker:

- Marker key: `notif:dedup:defer:<tenant>:<workflow_instance_id>:<dept_id>` with 7-day TTL (DEDUP-2)
- The 7-day TTL exceeds the SQS maximum message retention period (4 days) so a subsequent `WorkflowTaskCreated` can always check the marker within its redelivery window.

When a subsequent `WorkflowTaskCreated` arrives, the router checks for the defer marker keyed on `(tenant, workflow_instance_id, department_id)`. If the marker is present, the type_code is resolved as `work.task_deferred_back` regardless of whether `reopened_by_task_id` is present. If the marker is absent and `reopened_by_task_id` is set, `work.task_deferred_back` is used. If neither condition applies, `stage_type` selects the standard rule (`work.task_assigned`, `work.review_requested`, or `work.approval_needed`).

The `WorkflowTaskDeferred` event itself produces no notification — its `assignee_user_ids` are the people who sent the task back, and they are notified by other means.

### 8.11 UserDeleted and UserStatusChanged — user lifecycle cleanup

`UserDeleted` and `UserStatusChanged` from `iam.user.events` carry no `tenant_id`. The router first calls IAM I-8 `GET /internal/users/:user_id/tenants` to resolve all tenants for the affected user, then acts under each tenant's GUC:

**`UserDeleted`:**
1. Hard-deletes all `notifications` rows for the user (cascade-deletes `notification_deliveries`).
2. Deactivates all `push_devices` for the user.
3. Cancels pending deliveries in `notification_deliveries`.
4. Removes `chat_user_links` for the user.
5. No notification row written; outcome = `no_rule`.

**`UserStatusChanged`** (when new status is inactive/suspended/disabled):
1. Cancels pending deliveries in `notification_deliveries` for the user.
2. Deactivates all `push_devices` for the user.
3. Inbox rows are retained (a re-enabled user still has them).
4. No notification row written; outcome = `no_rule`.

Both events evict `notif:contact:<user_id>` and `notif:prefs:<user_id>` from Valkey.

### 8.12 TenantMembershipsPurged — tenant purge

`TenantMembershipsPurged` from `iam.membership.events` triggers the full tenant data purge:

1. Uninstalls Slack integration (revoke bot token at Slack API, delete OpenBao secret, mark `chat_integrations` row `revoked`).
2. Uninstalls Teams integration (similarly).
3. Deletes all `notification_deliveries` rows for the tenant (RLS-scoped transaction).
4. Deletes all `notifications` rows for the tenant.
5. Deletes `tenant_notification_settings` row.
6. Evicts `notif:tenant:<tenant_id>` and all `notif:roster:<tenant_id>:*` from Valkey.
7. No notification row written; outcome = `no_rule`.

This mirrors the `TenantMembershipsPurged` handling in `notification-jobs` §12.6 of the HLD and is Notification's part of the cascade for both paid offboarding and trial hard-delete.

---

## 9. Concurrency, Consistency, and Failure Handling

### 9.1 Idempotency strategy

| Invariant | Mechanism |
|---|---|
| **DEDUP-1** | `processed_events (event_id, consumer)` UNIQUE PK. Inbox claim is the first write in every processing transaction. A concurrent duplicate waits on the row lock, then skips. |
| **IDEMP-1** | `notifications.id` = `UUIDv5(source_event_id \|\| user_id \|\| type_code)`. A replay event produces the same UUID → `ON CONFLICT (id, created_at) DO NOTHING` → zero-impact replay. |
| **IDEMP-2** | `notification_deliveries.id` = `UUIDv5(notification_id \|\| channel \|\| target_ref)`. Same mechanism. |
| **DEDUP-2** | Valkey `notif:dedup:defer:<key>` (7-day TTL) prevents duplicate `work.task_deferred_back` suppression. |
| **DEDUP-3** | `notification_router_events_consumed_total{outcome=dedup_skip}` counts inbox hits for observability. |

### 9.2 Atomicity guarantee (ATOMIC-1)

All writes for a single event — inbox claim, notification rows, delivery rows, and outbox rows — are issued inside one `pgcommon.RunInTx` call. If any write fails, the transaction rolls back. SQS does not ack the message, so the event is redelivered. Partial writes cannot occur.

### 9.3 Failure scenarios

| Scenario | Behaviour |
|---|---|
| Postgres unavailable | `RunInTx` returns error → SQS redelivery |
| Valkey unavailable | Cache miss path; unread INCR skipped (non-fatal); cascade hold falls back to DB check |
| IAM I-17 unavailable | Fail open — process event without tenant gate |
| IAM I-21 unavailable | Fail open — empty roster, outcome `user_gate` |
| User Profile unavailable | Fail open — no channel deliveries for users with no contact |
| Billing B-I2 unavailable | Fail open — skip billing-contact delivery |
| SNS unavailable (outbox relay) | Outbox row remains unpublished; relay retries on next poll; lag alert fires at p95 > 30 s |
| SQS `ReceiveMessage` timeout | Consumer reconnects; in-flight message returns to queue after `VisibilityTimeout` |
| Duplicate SQS delivery (at-least-once) | DEDUP-1 (`processed_events` PK) prevents double processing |

### 9.4 Consistency guarantees

The router provides **read-your-writes** within a tenant for the inbox: after `WriteTx` commits, `notif:unread` is incremented and `notification-api` can serve the new count. The `NotificationCreated` outbox event is published asynchronously (within the outbox relay SLO of p99 ≤ 5 s), so SSE push to browsers may lag by up to 5 s.

Cross-tenant isolation is enforced at the RLS layer — no query can read or write rows belonging to a different tenant regardless of application logic.

### 9.5 Operational invariants

| ID | Statement |
|---|---|
| **ATOMIC-1** | Notification row + delivery rows + outbox rows written in one `RunInTx` — no partial writes |
| **OUTBOX-1** | Only `notification-router` runs the outbox runner; API and jobs only INSERT outbox rows |
| **OUTBOX-2** | Outbox rows enqueued via `outbox.EnqueueOrdered(tenant_id/notification_id)` to preserve publish order |
| **COLLAPSE-1** | Collapse only against UNREAD notifications from the last `COLLAPSE_WINDOW` (default 10 min) |
| **COLLAPSE-2** | Collapse detection uses `SELECT … FOR UPDATE` to prevent concurrent double-insert |
| **HOLD-1** | Cascade hold deliveries are written as `status='held'`; no dispatch outbox row is enqueued for held rows |
| **HOLD-2** | Cascade hold marker `notif:cascade:<tenant>:<user>` has 2-min TTL; held rows released by notification-jobs |
| **TENANT-GATE-1** | Suspended/trial_expired tenants receive only `billing.*`, `tenant.*`, `security.*` type families, by email only. Cancelled (read-only grace) tenants additionally suppress `work.*` types |
| **USER-GATE-1** | Only `active` users receive delivery rows; two exceptions: `access.removed_from_tenant`, tenant mandatory |

---

## 10. Security

### 10.1 Tenant isolation — three layers

**Layer 1 — RLS:** `rls_check_tenant(tenant_id, 'table_name')` on both `USING` and `WITH CHECK` of every RLS policy on `notifications` and `notification_deliveries`. The `notification_router` role cannot query rows from another tenant regardless of application logic.

**Layer 2 — GUC binding:** Every INSERT into a tenant-scoped table is wrapped in `requestctx.WithTenant` → `pgcommon.WithGUCSet("app.tenant_id", ...)`. GUC is `SET LOCAL` (transaction-local); it cannot leak across a PgBouncer pooled connection (RLS-6, verified by `test/postgres/rls_test.go` Case 5).

**Layer 3 — Payload validation:** The `tenant_id` in every notification row is taken from the inbound CloudEvents `tenantid` extension attribute, not from any user-controlled field in the event payload. This prevents a malicious producer from injecting a cross-tenant `tenant_id`.

### 10.2 Network isolation

The router has **no inbound HTTP port** exposed to any network. Its only outbound connections are:
- Postgres (internal VPC, PgBouncer — TLS required)
- Valkey (internal VPC — TLS required)
- SQS/SNS endpoints (AWS API over TLS, IAM role-based, no access key)
- IAM, User Profile, Billing, Tender (mesh mTLS via Istio, internal Kubernetes NetworkPolicy)

The service account `notification-router` holds the `notification-system` principal identity used for all outbound mesh calls. It is admitted on IAM routes I-9, I-17, I-21 via IAM Org & Membership's `notificationSystemAllowedRoutes` allow-list (`TestNotificationSystemAllowedRoutes_StableKeys`).

### 10.3 Input validation

- Glue schema validation is enforced by `events.GlueDecodeCodec` before the envelope reaches `ProcessEvent`.
- `type_code` is validated against the `notification-common` catalog; unknown codes are acked with `no_rule`.
- `tenant_id` is validated as a valid UUID; a missing or malformed `tenantid` CloudEvents extension causes `schema_invalid`.
- All external HTTP responses are validated against the declared Go struct types; unmarshal errors are treated as transient failures (retry).

### 10.4 KMS encryption

Billing contact email addresses (`target_address_enc`) are encrypted with AWS KMS before storage. The KMS key ARN is `KMS_NOTIFICATION_KEY_ARN` (per-environment static ARN; rotation strategy is open question OQ-4). Decryption happens in `notification-dispatcher` at delivery time — the router never decrypts.

The KMS key policy grants encrypt to `notification-router` and decrypt to `notification-dispatcher` only. No other service has either permission.

---

## 11. Observability

### 11.1 SLOs

| Metric | Target |
|---|---|
| Event processing p99 latency (SQS receive → DB commit) | ≤ 2 s |
| Outbox relay lag p99 (outbox row → SNS publish) | ≤ 5 s |
| DLQ rate across all queues | < 0.1% of consumed messages |
| Recipient unresolved rate | < 1% of processed events |

### 11.2 Prometheus metrics

All `notification_router_*` metrics are Tier-3 (service-unique). Tier-1 `platform_*` metrics are emitted by `platform-events/v2` and `platform-gincommon`. Full metric registry in `docs/observability/metric-registry.md`.

> **Authoritative:** The metric names and outcome label values in this section supersede those in HLD §15, which predates this LLD. `notification_router_events_consumed_total` with outcomes `{processed, no_rule, dedup_skip, schema_invalid, tenant_gate, user_gate}` is the implemented set.

| Metric | Type | Labels | Description |
|---|---|---|---|
| `notification_router_events_consumed_total` | Counter | `queue, event_type, outcome` | Every event consumed; outcome ∈ `processed`, `no_rule`, `dedup_skip`, `schema_invalid`, `tenant_gate`, `user_gate` |
| `notification_router_recipient_unresolved_total` | Counter | `type_code, reason` | Events where recipient resolution returned 0 users |
| `notification_router_notifications_created_total` | Counter | `type_code` | Notification rows successfully inserted |
| `notification_router_deliveries_created_total` | Counter | `type_code, channel` | Delivery rows written per channel |
| `notification_router_collapse_hit_total` | Counter | `type_code` | Events absorbed by collapse (no new row) |
| `notification_router_hold_created_total` | Counter | `type_code` | Deliveries written as `held` (cascade hold) |
| `notification_router_outbox_relay_published_total` | Counter | `event_type, topic` | Events published by outbox runner |
| `notification_router_outbox_relay_lag_seconds` | Histogram | — | Time between outbox row `created_at` and relay publish |
| `notification_router_external_call_duration_seconds` | Histogram | `dependency, operation, outcome` | Duration of IAM/User Profile/Billing/Tender calls |
| `notification_router_consumer_stall_total` | Counter | `queue` | Incremented when a consumer has not polled successfully for > 2 × `SQS_QUEUE_DEPTH_INTERVAL` |

Alerts:

| Alert | Condition | Runbook |
|---|---|---|
| `NotificationRouterDLQSpike` | `platform_dlq_messages_total` > 10 / 5 min on any queue | `docs/observability/runbooks.md#dlq-spike` |
| `NotificationRouterOutboxLag` | `notification_router_outbox_relay_lag_seconds` p95 > 30 s | `docs/observability/runbooks.md#outbox-lag` |
| `NotificationRouterRecipientUnresolved` | `notification_router_recipient_unresolved_total` rate > 5% | `docs/observability/runbooks.md#recipient-unresolved` |
| `NotificationRouterSchemaInvalidSpike` | `notification_router_events_consumed_total{outcome=schema_invalid}` > 5 / 5 min | `docs/observability/runbooks.md#schema-invalid` |

### 11.3 OpenTelemetry tracing

Every `ProcessEvent` call creates an OTel span named `notification_router.process_event` with attributes:
- `messaging.system=sqs`, `messaging.destination=<queue>`, `messaging.message_id=<event_id>`
- `notification.type_code`, `notification.outcome`, `notification.recipient_count`
- `db.system=postgresql` on the `RunInTx` child span

The W3C `traceparent` from the inbound SQS message attribute is extracted by `platform-events/v2` and propagated into the span context. All outbound HTTP calls via `httpx.NewClient` inject `traceparent` into request headers.

### 11.4 Structured logs

All logs use `slog` (Go 1.21+) with JSON output. Required fields on every log entry:
- `trace_id`, `span_id` (from OTel context)
- `tenant_id` (from CloudEvents `tenantid` extension)
- `event_id` (CloudEvents `id`)
- `event_type` (CloudEvents `type`)
- `queue` (SQS queue URL suffix)

Log level policy: `DEBUG` for cache hits/misses; `INFO` for processed/dedup_skip/no_rule outcomes; `WARN` for user_gate/tenant_gate and all fail-open degradations; `ERROR` for DB errors, schema_invalid; `FATAL` for startup failures (missing RedrivePolicy, Glue schema registration failure).

---

## 12. Configuration

All configuration is loaded from environment variables at startup. Missing required variables cause a fatal startup error.

| Variable | Required | Default | Description |
|---|---|---|---|
| `DATABASE_URL` | Yes | — | Postgres DSN (PgBouncer endpoint) |
| `VALKEY_ADDR` | Yes | — | Valkey address (`host:port`) |
| `AWS_REGION` | Yes | — | AWS region for SQS/SNS/KMS/Glue |
| `SQS_QUEUE_URL_AUTH` | Yes | — | Queue URL for `auth-notification-q` |
| `SQS_QUEUE_URL_MEMBERSHIP` | Yes | — | Queue URL for `membership-notification-q` |
| `SQS_QUEUE_URL_TENANT` | Yes | — | Queue URL for `tenant-notification-q` |
| `SQS_QUEUE_URL_USER` | Yes | — | Queue URL for `user-notification-q` |
| `SQS_QUEUE_URL_DELEGATION` | Yes | — | Queue URL for `delegation-notification-q` |
| `SQS_QUEUE_URL_WORKFLOW` | Yes | — | Queue URL for `wf-workflow-notification-q` |
| `SQS_QUEUE_URL_TENDER` | Yes | — | Queue URL for `tender-notification-q` |
| `SQS_QUEUE_URL_BILLING` | Yes | — | Queue URL for `billing-notification-q` |
| `SQS_QUEUE_URL_LLM_GENERATION` | Yes | — | Queue URL for `llm-generation-notification-q` |
| `SNS_TOPIC_ARN_NOTIFICATION_EVENTS` | Yes | — | ARN of `notification.events` SNS topic |
| `SNS_TOPIC_ARN_DISPATCH` | Yes | — | ARN of `notification-dispatch` SNS topic |
| `KMS_NOTIFICATION_KEY_ARN` | Yes | — | KMS key ARN for billing contact encryption |
| `IAM_BASE_URL` | Yes | — | Base URL for IAM Org & Membership internal API |
| `USER_PROFILE_BASE_URL` | Yes | — | Base URL for User Profile internal API |
| `BILLING_BASE_URL` | Yes | — | Base URL for Billing internal API |
| `TENDER_BASE_URL` | Yes | — | Base URL for Tender notification-context API |
| `NOTIFICATION_CHANNELS` | Yes | — | Comma-separated enabled channels e.g. `in_app,email,push,slack,teams`; `in_app` always required; unknown or repeated names panic at startup |
| `AWS_GLUE_REGISTRY_ARN` | Yes | — | Glue Schema Registry ARN for schema registration |
| `SQS_SCHEMA_ARN_AUTH` | No | — | Glue schema ARN for `auth-notification-q` (used by GlueDecodeCodec; omit to disable Glue validation on this queue) |
| `SQS_SCHEMA_ARN_MEMBERSHIP` | No | — | Glue schema ARN for `membership-notification-q` |
| `SQS_SCHEMA_ARN_TENANT` | No | — | Glue schema ARN for `tenant-notification-q` |
| `SQS_SCHEMA_ARN_USER` | No | — | Glue schema ARN for `user-notification-q` |
| `SQS_SCHEMA_ARN_DELEGATION` | No | — | Glue schema ARN for `delegation-notification-q` |
| `SQS_SCHEMA_ARN_WORKFLOW` | No | — | Glue schema ARN for `wf-workflow-notification-q` |
| `SQS_SCHEMA_ARN_TENDER` | No | — | Glue schema ARN for `tender-notification-q` |
| `SQS_SCHEMA_ARN_BILLING` | No | — | Glue schema ARN for `billing-notification-q` |
| `SQS_SCHEMA_ARN_LLM_GENERATION` | No | — | Glue schema ARN for `llm-generation-notification-q` |
| `IAMORGM_TIMEOUT_MS` | No | `2000` | HTTP timeout for IAM Org & Membership calls (ms) |
| `USER_PROFILE_TIMEOUT_MS` | No | `2000` | HTTP timeout for User Profile calls (ms) |
| `BILLING_TIMEOUT_MS` | No | `2000` | HTTP timeout for Billing B-I2 calls (ms) |
| `TENDER_TIMEOUT_MS` | No | `2000` | HTTP timeout for Tender notification-context calls (ms) |
| `PG_STATEMENT_TIMEOUT` | No | `5000` | Postgres statement timeout (ms) |
| `PG_LOCK_TIMEOUT` | No | `1000` | Postgres lock timeout (ms) |
| `METRICS_PORT` | No | `9090` | Prometheus metrics HTTP port |
| `OUTBOX_POLL_INTERVAL_MS` | No | `500` | Outbox runner poll interval (milliseconds) |
| `OUTBOX_BATCH_SIZE` | No | `100` | Outbox runner batch size per poll |
| `OUTBOX_MAX_ATTEMPTS` | No | `5` | Outbox max publish attempts before DLQ |
| `COLLAPSE_WINDOW_SECONDS` | No | `600` | Collapse window (seconds) |
| `CASCADE_HOLD_TTL_SECONDS` | No | `120` | Cascade hold TTL (seconds) |
| `SQS_MAX_CONCURRENCY` | No | `10` | Concurrent handlers per queue |
| `SQS_QUEUE_DEPTH_INTERVAL` | No | `30s` | Consumer heartbeat check interval |
| `RUN_MIGRATIONS` | No | `false` | Must always be `false` for this service |

---

## 13. Deployment and Scaling

### 13.1 Kubernetes resources

**Image:** single binary `cmd/router` compiled from one Go module, deployed as a Kubernetes Deployment.

**Replicas:** HPA 2–6 on CPU 70% + composite SQS intake-queue depth (sum of `ApproximateNumberOfMessagesVisible` across all 9 intake queues). Scale-down is slow (`--scale-down-stabilization=5m`) to avoid re-processing under spike.

**Pod disruption budget:** minimum 1 replica always available during rolling updates.

**Resource requests/limits (initial):**

| Resource | Request | Limit |
|---|---|---|
| CPU | 250m | 1000m |
| Memory | 128Mi | 512Mi |

**Service account:** `notification-router` (Kubernetes SA with IRSA annotation for AWS IAM role granting SQS receive/delete, SNS publish, KMS encrypt, Glue schema access).

**Liveness/readiness:** TCP probe on `METRICS_PORT` (9090). An in-process `ConsumerHeartbeat` per queue tracks last-successful-poll time; a queue stalled for > 2 × `SQS_QUEUE_DEPTH_INTERVAL` logs a warning and increments `notification_router_consumer_stall_total`.

### 13.2 Graceful shutdown

`SIGTERM` → signal all 9 SQS consumers to drain (≤ 30 s) → wait for in-flight handlers → stop outbox runner (30 s max) → close Postgres pools (10 s). `terminationGracePeriodSeconds=75`.

In-flight messages that have not acked when the consumer stops will return to SQS after `VisibilityTimeout` and be redelivered. DEDUP-1 prevents double-processing.

### 13.3 Migration safety

`RUN_MIGRATIONS=false` always. `notification-common`'s base migration (`000000_initial_schema`) runs as a Helm `pre-install`/`pre-upgrade` hook from `notification-api`. The router starts only after the migration hook completes successfully (Helm dependency ordering). The router does not hold `notification_migrator` credentials — only the hook pod does.

---

## 14. Testing Strategy

### 14.1 Unit tests

Unit tests live in `internal/core/service/*_test.go` and use mock implementations of all ports.

| Test file | Coverage target |
|---|---|
| `catalog_evaluation_test.go` | Catalog rule lookup for all 67 type_codes; `no_rule` path; urgency resolution |
| `recipient_resolution_test.go` | All 6 resolution sources; USER-GATE-1 filtering; billing contact path; empty-roster outcome |
| `collapse_test.go` | Collapse hit increments count; collapse miss writes new row; COLLAPSE-2 (concurrent collapse) via mock lock |
| `cascade_hold_test.go` | HOLD-1: held deliveries have no outbox row; `access.removed_from_tenant` itself is not held |
| `tenant_gate_test.go` | Suspended tenant allows only `billing.*`/`tenant.*`/`security.*`; email-only channel for suspended |
| `idempotency_test.go` | IDEMP-1 and IDEMP-2: same input produces same UUID; replay produces `DO NOTHING` path |

All unit tests run with `go test ./internal/core/...` with no external dependencies. Target: 90% statement coverage on `internal/core/service/`.

### 14.2 Integration tests (testcontainers-go)

Integration tests live in `test/integration/` and use `testcontainers-go` to spin up real Postgres, Valkey, and localstack (SQS/SNS/Glue shim).

| Test file | What it exercises |
|---|---|
| `pipeline_integration_test.go` | Full happy-path pipeline from SQS receive to DB commit to Valkey INCR |
| `outbox_relay_test.go` | Outbox runner publishes to SNS; ordering (NotificationCreated before DeliveryRequested) |
| `dedup_integration_test.go` | DEDUP-1: second delivery of same event_id produces dedup_skip |
| `cascade_hold_integration_test.go` | MembershipRevoked → Valkey key set → subsequent event written as held |
| `rls_integration_test.go` | RLS Case 5: GUC SET LOCAL cannot leak across PgBouncer backend change |
| `collapse_integration_test.go` | Concurrent collapse: two goroutines, one collapses into the other |

Testcontainers images: `postgres:16-alpine`, `valkey/valkey:7.2`, `localstack/localstack:3.x` (for SQS/SNS; Glue schema validation is stubbed via `events.GlueDecodeCodec` test mode).

### 14.3 Contract tests

Contract tests verify that outbound event schemas match what `notification-dispatcher` and `notification-api` expect:

- `test/contract/notification_created_contract_test.go` — asserts `NotificationCreated` payload fields match the `notification-api` SSE consumer contract.
- `test/contract/delivery_requested_contract_test.go` — asserts `EmailDeliveryRequested`, `PushDeliveryRequested`, `SlackDeliveryRequested`, `TeamsDeliveryRequested` payloads match the `notification-dispatcher` consumer contract.

Contracts are encoded as JSON Schema files in `test/contract/schemas/` and versioned alongside the LLD.

### 14.4 E2E / smoke tests

Smoke tests run in the staging environment after deployment as a Helm post-upgrade hook:

1. Publish a synthetic `PasswordReset` event to `auth-notification-q` for a test user.
2. Assert that a `notifications` row appears within 5 s.
3. Assert that `notif:unread:<tenant>:<user>` is incremented.
4. Assert that `NotificationCreated` appears on `notification.events` (polled via SQS subscriber).

Smoke test failures block the Helm upgrade from completing and trigger an automatic rollback.

### 14.5 RLS test cases (canonical)

| Case | Description | Expected |
|---|---|---|
| Case 1 | Insert notification with matching GUC tenant_id | Succeeds |
| Case 2 | Insert notification with mismatched GUC tenant_id | Rejected by RLS (WITH CHECK) |
| Case 3 | SELECT notifications with correct GUC | Returns only own-tenant rows |
| Case 4 | SELECT notifications with wrong GUC | Returns 0 rows (USING filter) |
| Case 5 | PgBouncer backend change mid-transaction | GUC reverts to default; RLS policy blocks cross-tenant write (SET LOCAL) |
| Case 6 | `notification_migrator` role (BYPASSRLS) | Can read and write all tenants |

### 14.6 Coverage and test targets

| Scope | Tool | Target |
|---|---|---|
| `internal/core/service/` | `go test` | ≥ 90% statement coverage |
| `internal/adapter/outbound/postgres/` | `go test` (testcontainers) | ≥ 80% statement coverage |
| RLS cases 1–6 | `test/postgres/rls_test.go` | 100% (all 6 cases must pass) |
| Contract schemas | `test/contract/` | All schemas validated (no coverage %) |
| E2E smoke | Helm post-hook | Pass/fail gate (no coverage %) |

---

## 15. Data Retention and Compliance

### 15.1 Partition lifecycle

`notifications` and `notification_deliveries` are range-partitioned monthly. `notification-jobs` manages the partition lifecycle:

| Action | Schedule | Retention |
|---|---|---|
| Create next month's partition | 1st of each month | — |
| Drop partitions older than 90 days | 1st of each month | 90 days |

The 90-day retention applies to both `notifications` and `notification_deliveries`. Dropped partitions cascade-drop all associated indexes. The drop schedule is managed by a CronJob in `notification-jobs`; `notification-router` has no involvement in partition management.

Before dropping a partition, `notification-jobs` asserts that all rows in the partition have `archived_at IS NOT NULL` or `created_at < now() - '90 days'::interval`. Rows not meeting this condition are logged as a retention anomaly alert.

### 15.2 PII handling

The only PII stored by this service is the billing contact email address in `notification_deliveries.target_address_enc` (KMS-encrypted, `bytea`). No plaintext email addresses, phone numbers, or names are stored.

`target_ref` is a SHA-256 hash of the plaintext email or device token — it cannot be reversed to PII without the original value.

User IDs (`user_id`, `tenant_id`) are UUIDs with no PII content. `title` and `body` fields in `notifications` may contain the user's display name from the event payload; these are considered operational metadata, not PII for retention purposes, and are dropped with the partition at 90 days.

### 15.3 Audit requirements

`notification-router` does not write directly to the platform audit log. The `NotificationCreated` event published to `notification.events` is auditable — the analytics consumer archives it to the audit data lake with the full notification payload including `tenant_id`, `user_id`, `type_code`, `source_event_id`, and `created_at`.

No events that require SOC 2 or GDPR audit trails are written or deleted by this service. The outbox dead-letter table (`outbox_dead_letters`) is considered an operational artefact, not an audit log, and is purged after 30 days by `notification-jobs`.

### 15.4 KMS key lifecycle

The KMS key `KMS_NOTIFICATION_KEY_ARN` is used exclusively for billing contact encryption. Key rotation is a pending decision (OQ-4). Until resolved:
- Key rotation is disabled in Terraform (`enable_key_rotation = false`).
- The key ARN is static per environment.
- If a key is compromised, all `target_address_enc` values must be re-encrypted with a new key — this requires a one-time `notification-jobs` migration CronJob.

---

## 16. Open Questions and Sign-off Register

| ID | Question | Status | Resolution (HLD v0.32) |
|---|---|---|---|
| OQ-1 | Partition management strategy for `notifications` and `notification_deliveries` (monthly vs. weekly; managed by notification-jobs or a database event) | **Closed** | `notification-jobs` owns partition lifecycle via the `partition-maintain` CronJob (`0 1 * * *`). Creates next month's partitions daily at 01:00. Drops `notification_deliveries` partition first, then `notifications`, for months past 90 days — order is mandatory to avoid the cross-table foreign key blocking the drop. No `pg_partman`. See HLD §5.4. |
| OQ-2 | Schema for `NotificationRead` outbox event — does it carry `notification_id` only, or also `type_code` and `urgency`? | **Closed** | Payload is `{tenant_id, user_id, notification_ids[]: uuid[] \| all_before: timestamp}` per HLD §10.2 — no `type_code` or `title` fields. `user_id` is required and must be a lower-case canonical UUID; the Workflow Stream Gateway dead-letters events that omit it. |
| OQ-3 | Whether the LLM queue should use a separate SQS queue per LLM event type or a single queue with filter policy | **Closed** | Single queue `llm-generation-notification-q` with an SNS filter policy on the `EventType` message attribute. Admitted types: `OutlineReady`, `GenerationCompleted`, `ArtefactRegenerated`, `GenerationFailed`, `GenerationSuspended`. See HLD §10.1, C-LLM-1. |
| OQ-4 | Billing contact KMS key rotation strategy — currently per-environment static ARN | **Closed** | Customer-managed KMS key rotates **annually** (AWS-managed rotation). Only `notification-dispatcher` holds the decrypt grant; the router holds encrypt only. The dispatcher clears `target_address_enc` once the delivery reaches a final status (LC-D14). The HMAC-SHA256 suppression hash key is not rotated in v1 (LC-D15). See HLD §13.2. |
| OQ-5 | `notif:unread` counter recovery strategy on Valkey flush — full recalculation scan or accept temporary inaccuracy | **Closed** | Two-tier recovery: (1) `unread-reconcile` CronJob (`*/30 * * * *`) recomputes counts for users whose cached value has drifted — covers gradual skew; (2) on a Valkey cache miss, `notification-api` falls back to a live Postgres query via the partial index `idx_notif_unread` `(tenant_id, user_id) WHERE read_at IS NULL` — covers a full flush with no stale badge. No full-table recalculation scan; no accepted inaccuracy. See HLD §5.4, §8.3. |
| OQ-6 (resolved) | HLD §10.1 defines `usage-notification-q` as a separate physical queue for `usage.events`. LLD consolidates `usage.events` into `billing-notification-q` (one physical queue, two SNS subscriptions). Decision: consolidate to reduce operational overhead; both topic families notify billing contacts and admin roles, so a shared consumer is simpler. Owner: Platform Arch. Status: Resolved. |
| N-OD10 (from HLD) | Which Workflow instance and admin event types (`WorkflowInstanceStarted`, `WorkflowAdminOverride`, `WorkflowInstancePaused`, `…Resumed`, `…Cancelled`, `…Terminated`, `…Degraded`, `…Failed`, `WorkflowTaskSuperseded`, `WorkflowTaskFailed`) generate user notifications? | **Open** | Owner: Product. Impact: the router workflow consumer routing table (§5.3) may need additional rows for instance and admin events; the HLD §21 carries a proposal for five new types (`work.workflow_cancelled`, `work.task_cancelled`, `work.workflow_degraded`, `work.workflow_failed`, plus an in-app-only supersession notice). |
| N-OD14 (from HLD) | Default urgency and default channels for all 18 Tender event types (§5.3). | **Open** | Owner: Product. Impact: `notification-common` catalog entries for `work.tender_*` / `work.bid_recommendation_ready` / `work.decision_*` / `work.submission_*` / `work.clarification_*` types are provisional until this is decided. The HLD §21 carries a proposal: high for types a tender admin must act on, email-only for record-keeping types. |
| OQ-7 (open) | `usage.quota_exceeded` is marked mandatory=yes in the HLD catalog but `usage.*` family is blocked by TENANT-GATE-1 for suspended/trial_expired tenants. Should `usage.*` mandatory types be added to the TENANT-GATE-1 allow-list? Owner: Product + Platform Arch. Status: Open. Impact: until resolved, mandatory quota notifications are silently dropped for suspended tenants. | **Open** | — |

---

## 17. Appendix — Error Taxonomy

| Code | Category | Description | Disposition |
|---|---|---|---|
| `schema_invalid` | Permanent | Event payload does not match registered Glue schema | DLQ forward, ack |
| `no_rule` | Expected | No catalog rule for the event's type_code | Ack, no DLQ |
| `dedup_skip` | Expected | Event already processed (processed_events hit) | Ack, no DLQ |
| `tenant_gate` | Expected | Tenant suspended/trial_expired + non-allowed type | Ack |
| `user_gate` | Expected | Zero eligible recipients after USER-GATE-1 filter | Ack |
| `catalog_unavailable` | Transient | notification-common catalog read failed | Retry (SQS redelivery) |
| `iam_unavailable` | Transient | IAM I-17 or I-21 call failed | Fail open, process event (non-fatal) |
| `user_profile_unavailable` | Transient | User Profile batch call failed | Fail open, no channel deliveries |
| `billing_unavailable` | Transient | Billing B-I2 call failed | Fail open, skip billing-contact delivery |
| `db_unavailable` | Transient | Postgres pool error (SQLSTATE 08/53/57/58) | Return error → SQS redelivery |
| `tx_conflict` | Transient | Serialization failure, deadlock | pgcommon retry → SQS redelivery if exhausted |
| `outbox_enqueue_failed` | Transient | outbox.EnqueueOrdered returned error | Rolls back RunInTx → SQS redelivery |
| `valkey_unavailable` | Transient | Valkey connection error | Cache miss path taken; unread INCR skipped (non-fatal) |

---

## 18. Integration Details

### 18.0 IAM I-8 — Cross-tenant user lookup

**When:** User events (`iam.user.events`) carry no `tenant_id` extension. The router calls I-8 to resolve all tenants for the affected user before processing `UserUpdated`, `UserDeleted`, and `UserStatusChanged`.

| Attribute | Detail |
|---|---|
| Endpoint | `GET /internal/users/:user_id/tenants` (IAM Org & Membership) |
| Auth | Mesh mTLS; `x-user-id: notification-system`, `x-tenant-roles: notification-system` |
| Response | `{tenant_ids: [uuid, ...]}` |
| Cache key | `notif:user-tenants:<user_id>` — 60 s TTL, evicted on `UserUpdated` |
| Fail open | If I-8 is unavailable, outcome = `user_gate` (cannot resolve tenant context; event is acked, not retried, as retry would loop without tenant context) |

### 18.1 Integration with `iam-org-membership` (I-17, I-21)

| Attribute | I-17 (Tenant Plan Context) | I-21 (Member Roster) |
|---|---|---|
| Endpoint | `GET /internal/tenants/:id/plan-context` | `GET /internal/tenants/:id/members[?role=&dept_id=&tender_id=]` |
| Auth | Mesh mTLS; `x-user-id: notification-system` | Mesh mTLS; `x-user-id: notification-system` |
| Cache key | `notif:tenant:<id>` | `notif:roster:<id>:<role\|dept:<id>\|all>` |
| Cache TTL | 300 s | 60 s |
| Fail mode | Fail open — no tenant gate applied | Fail open — empty roster, outcome `user_gate` |
| Admission | `notificationSystemAllowedRoutes` allow-list in IAM | Same allow-list |
| Also used for | IAM I-9: `GET /internal/tenants/:id/locale` (locale fallback, fail open, `en` default) | — |

### 18.2 Integration with `iam-user-profile` (notification-context)

| Attribute | Detail |
|---|---|
| Endpoint | `POST /internal/users/notification-context` |
| Request | `{"user_ids": ["uuid", ...]}` — batch of up to 100 |
| Response | Per-user: email address, push device tokens, channel preferences, locale |
| Auth | Mesh mTLS; `x-user-id: notification-system` |
| Cache keys | `notif:contact:<user_id>` (300 s), `notif:prefs:<user_id>` (60 s) |
| Invalidation | Both keys DEL'd on `UserUpdated` event |
| Fail mode | Fail open — no channel deliveries written for users with no contact data |

### 18.3 Integration with `billing-service` (B-I2)

| Attribute | Detail |
|---|---|
| Endpoint | `GET /internal/tenants/:id/billing-contact` |
| Response | `{"email": "...", "name": "..."}` |
| Auth | Mesh mTLS; `x-user-id: notification-system` |
| Cache key | `notif:billing-contact:<tenant_id>` (300 s) |
| PII handling | Email KMS-encrypted before storage (`target_address_enc`); `target_ref` = SHA-256 hash |
| Fail mode | Fail open — billing contact delivery row skipped; `billing_unavailable` logged |

### 18.4 Integration with `tender-service` (notification-context)

| Attribute | Detail |
|---|---|
| Endpoint | `GET /internal/notifications/context/:tender_id` |
| Response | Tender subject metadata: `{kind, id, title, deadline, ...}` written into `notifications.subject_ref` |
| Auth | Mesh mTLS; `x-user-id: notification-system` |
| Cache | No cache (called once per tender event; tender metadata changes infrequently but invalidation is not implemented) |
| Fail mode | Fail open — `subject_ref` written as `{}` if call fails; notification still created |
| Restricted tenders | `GET /internal/tenants/:id/members?tender_id=<id>` (IAM I-21) for access-controlled recipient lists |

### 18.5 Integration with `notification-common` (catalog, channel registry)

| Attribute | Detail |
|---|---|
| Integration type | Go package import — no network call |
| CatalogService | `notification-common/catalog.CatalogService.RuleForType(type_code)` — in-memory lookup |
| ChannelRegistry | `notification-common/channel.Registry` — determines eligible channels per rule |
| Schema ownership | `notification-common` owns Glue schema ARNs for all inbound events consumed by this service |
| Version pin | `go.mod` pin; must be updated to consume new type_codes before the producing service deploys |

### 18.6 Integration with `notification-api` (outbox consumer)

| Attribute | Detail |
|---|---|
| Integration type | Shared Postgres DB + SNS/SQS (no direct call) |
| Outbox relationship | `notification-router` is sole outbox runner; `notification-api` reads `NotificationCreated` from `notification.events` SNS → SQS subscriber |
| Migration hook | `notification-api`'s Helm hook runs `notification_migrator` role migrations; router starts after hook succeeds |
| Unread counter | Router writes `notif:unread:<tenant>:<user>` to Valkey; `notification-api` reads and decrements it |

### 18.7 Integration with `notification-dispatcher` (dispatch messages)

| Attribute | Detail |
|---|---|
| Integration type | SNS `notification-dispatch` topic (no direct call) |
| Events sent | `EmailDeliveryRequested`, `PushDeliveryRequested`, `SlackDeliveryRequested`, `TeamsDeliveryRequested` |
| Payload | `{delivery_id, tenant_id, notification_created_at}` (HLD §10.3 — minimal payload; the dispatcher fetches full delivery details from the DB using `delivery_id`; the router does not embed them in the event) |
| KMS | Router encrypts `target_address_enc` on the delivery row; dispatcher reads and decrypts at delivery time |
| Hold exclusion | Held deliveries (`status='held'`) have no dispatch event — dispatcher never sees them until `notification-jobs` releases |

### 18.8 Cross-service dependency table

| Dependency | Protocol | Fail mode | SLO impact |
|---|---|---|---|
| `iam-org-membership` I-17 | HTTP/mTLS | Fail open | Tenant gate skipped |
| `iam-org-membership` I-21 | HTTP/mTLS | Fail open | Empty roster → `user_gate` |
| `iam-user-profile` | HTTP/mTLS | Fail open | No channel deliveries |
| `billing-service` B-I2 | HTTP/mTLS | Fail open | Billing contact delivery skipped |
| `tender-service` | HTTP/mTLS | Fail open | `subject_ref` omitted |
| Postgres (notification DB) | TCP/TLS | Hard fail → SQS retry | Event processing halts |
| Valkey | TCP/TLS | Degrade to live calls | Increased latency; unread INCR skipped |
| SQS (inbound) | HTTPS/IAM | Consumer reconnects | Processing pauses; messages queue |
| SNS (outbound) | HTTPS/IAM | Outbox relay retries | Delivery lag; lag alert at p95 > 30 s |
| AWS Glue | HTTPS/IAM | Schema validation fails → DLQ | DLQ spike alert |

---

## 19. Deployment Strategy

### 19.1 Release train — dependency on notification-common

`notification-common` must be released first. It owns:
- The Glue Schema Registry entries for all inbound event types
- The PostgreSQL enumerations (`notif_urgency`, `notif_channel`, `delivery_status`)
- The base migration (`000000_initial_schema`) applied by `notification-api`'s Helm hook
- The Go module that `notification-router` imports for catalog and channel registry

Steps:
1. Release `notification-common` (Go module tag + schema migration files committed).
2. Release `notification-api` — its Helm `pre-install`/`pre-upgrade` hook runs the base migration with `notification_migrator` credentials.
3. Release `notification-router` — starts after the migration hook completes.
4. Release `notification-dispatcher` and `notification-jobs` in any order after the router is healthy.

### 19.2 Initial deployment

For the initial deployment to any environment:

1. Apply Terraform for SQS queues (with DLQ and `RedrivePolicy`), SNS topics, IAM roles, KMS key.
2. Apply Kubernetes manifests for `notification-api` (triggers migration hook).
3. Confirm migration hook pod exits 0.
4. Apply Kubernetes manifests for `notification-router`.
5. Confirm readiness probe passes on all pods.
6. Run smoke test (§14.4).

### 19.3 Rolling upgrades

Standard Kubernetes rolling update strategy (`maxSurge=1, maxUnavailable=0`). In-flight SQS messages are handled by DEDUP-1 — if a pod restarts mid-processing, the message is redelivered and the inbox claim prevents double-write.

The HPA scale-down stabilization (5 min) prevents premature scale-down during a rolling update that temporarily reduces the pod count.

### 19.4 Schema governance

All schema changes to `notifications` or `notification_deliveries` must be:
1. Added to `notification-common`'s migration files (new numbered migration).
2. Backward compatible (ADD COLUMN with DEFAULT, DROP never before data is migrated).
3. Reviewed against the RLS policy — new tenant-scoped columns must be verified not to bypass the policy.
4. Tested in `test/postgres/rls_test.go` before merge.

### 19.5 Rollback

If `notification-router` must be rolled back:
1. Scale to 0 replicas (stops event consumption — messages queue in SQS up to 4-day retention).
2. Roll back the Helm release to the previous chart version.
3. Scale back to minimum 2 replicas.
4. Monitor DLQ rate — a rollback should not increase DLQ rate if the rollback version was previously healthy.

Schema rollbacks are not supported — migrations are forward-only. If a migration introduced a breaking change, a corrective forward migration must be applied.

---

## 20. Operational Considerations

### 20.1 Outbox health

The outbox relay is the only async publish path. If the relay goroutine stalls:
- `notification_router_outbox_relay_lag_seconds` p95 rises above the 30 s alert threshold.
- Runbook: `docs/observability/runbooks.md#outbox-lag` — check relay goroutine health, outbox row count, SNS endpoint reachability, and AWS STS token expiry for the IRSA role.
- Recovery: rolling pod restart (relay goroutine restarts with pod); in-flight outbox rows are picked up on the next poll (`FOR UPDATE SKIP LOCKED` ensures no double-publish by concurrent relay goroutines).

### 20.2 RLS violation monitoring

RLS violations manifest as `0 rows affected` on INSERTs with no error (the row is silently rejected by the USING policy). The service detects this via `notification_router_notifications_created_total` diverging from `notification_router_events_consumed_total{outcome=processed}`. Alert: `NotificationRouterRLSSilentDrop` — if the ratio falls below 0.95 over 5 min, page on-call.

### 20.3 DLQ health and redrive

Each queue has a dedicated DLQ. The standard redrive procedure:
1. Identify the failing event type from the DLQ message attributes.
2. If `schema_invalid`: the producing service published a schema-breaking event. Contact the producing team. Do NOT redrive — these events cannot be processed.
3. If transient (`db_unavailable`, `tx_conflict`): redrive after the underlying issue is resolved. Use AWS console or `aws sqs start-message-move-task`.
4. After redrive: monitor `notification_router_events_consumed_total{outcome=processed}` for successful processing.

Runbook: `docs/observability/runbooks.md#dlq-spike`.

### 20.4 Valkey counter drift

`notif:unread:<tenant>:<user>` can drift if:
- A pod crashes after DB commit but before Valkey INCR.
- A Valkey key is evicted (no TTL, but Valkey `maxmemory-policy` could evict under memory pressure).

Recovery: `notification-api` recalculates the unread count from the DB on the next mark-read request (`SELECT COUNT(*) FROM notifications WHERE user_id=? AND read_at IS NULL`) and resets the Valkey counter. This is automatic and requires no manual intervention. If a mass-recalculation is needed (e.g., after a Valkey flush), `notification-jobs` provides a `recalculate-unread-counts` CronJob that processes all tenants in batches.

### 20.5 Cross-service dependency and degradation matrix

| Service down | Degradation | Auto-recovery |
|---|---|---|
| IAM I-17 | Tenant gate skipped — suspended tenants may receive additional notifications temporarily | Yes — cache refills when IAM recovers |
| IAM I-21 | Role/dept recipients not resolved — `user_gate` outcome | Yes — next event triggers fresh call |
| User Profile | Channel deliveries skipped — inbox row still written | Yes — Valkey TTL expires, next event retries |
| Billing B-I2 | Billing contact deliveries skipped | Yes — Valkey TTL expires |
| Tender notification-context | `subject_ref` empty on tender notifications | Yes — no retry needed (best-effort field) |
| Postgres | Event processing halts; SQS messages queue | Manual — restore Postgres connectivity |
| Valkey | Degrade to live calls; unread INCR skipped | Partial — live calls succeed; unread corrects on next API read |
| SNS (outbound) | Outbox rows accumulate; delivery lag increases | Yes — relay retries when SNS recovers |

### 20.6 Queue stall detection

Each SQS consumer maintains a `ConsumerHeartbeat` that records the timestamp of the last successful `ReceiveMessage` call. If a consumer has not polled for > 2 × `SQS_QUEUE_DEPTH_INTERVAL` (default 60 s), the service:
1. Logs `WARN` with the queue name and stall duration.
2. Increments `notification_router_consumer_stall_total{queue}`.
3. Keeps the pod alive (does not self-terminate) — the HPA may add replicas if queue depth rises.

If a stall persists for > 5 min, the `NotificationRouterConsumerStall` alert fires. Runbook: `docs/observability/runbooks.md#consumer-stall` — check SQS endpoint connectivity, IAM role token expiry, and pod CPU/memory.

### 20.7 Cascade-hold release health

Cascade holds are released by `notification-jobs`. If `notification-jobs` is unhealthy, held deliveries accumulate past their `hold_until` timestamp without being released. Monitoring:
- `SELECT COUNT(*) FROM notification_deliveries WHERE status='held' AND hold_until < now()` — a non-zero count indicates `notification-jobs` is not running the held-release CronJob.
- Alert: `NotificationHeldDeliveriesStale` in `notification-jobs`'s alert configuration.
- Recovery: restart `notification-jobs` CronJob pod; held deliveries are processed on the next CronJob run.

---

## 21. Performance Considerations

### 21.1 Event processing throughput

Each replica processes events from 9 queues concurrently (up to `SQS_MAX_CONCURRENCY=10` goroutines per queue = 90 concurrent handlers per pod). With HPA max 6 replicas, the theoretical peak is 540 concurrent event handlers.

The bottleneck is the `RunInTx` write (Postgres round-trip + lock acquisition). At p99 ≤ 2 s end-to-end, the per-event write target is ≤ 1.5 s (leaving 500 ms for SQS overhead and pre-transaction steps).

PgBouncer connection pool sizing: `notification_router` role is allocated `max_connections=20` per pool (10 per replica at steady state) — per HLD §9.1. PgBouncer mode: `transaction` (compatible with `SET LOCAL` GUC pattern used for RLS-6).

### 21.2 Recipient resolution batch sizing

User Profile calls are batched at up to 100 users per request. For role-based events (all-users broadcast on a large tenant), the resolver paginates IAM I-21 at 500 users per page and batches User Profile calls in groups of 100. This bounds the per-event transaction size regardless of tenant size.

For a tenant with 10,000 users (broadcast event), recipient resolution requires:
- 20 pages of IAM I-21 (500 users/page)
- 100 User Profile calls (100 users/batch)
- 10,000 × (1 notification row + N delivery rows) in a single `RunInTx`

Broad-broadcast events are expected to be rare (`tenant.welcome_paid` only). The HPA triggers on queue depth, so a burst of broadcast events will cause scale-out.

### 21.3 Collapse window query performance

The collapse check query:

```sql
SELECT id, collapse_count
FROM notifications
WHERE tenant_id = $1
  AND user_id = $2
  AND collapse_key = $3
  AND read_at IS NULL
  AND created_at > now() - $4::interval
FOR UPDATE
```

This query uses the index `idx_notif_collapse` defined as:

```sql
CREATE INDEX idx_notif_collapse
  ON notifications (tenant_id, user_id, collapse_key, created_at)
  WHERE read_at IS NULL;
```

The partial index (`WHERE read_at IS NULL`) keeps the index small — most notifications are read within minutes of delivery. The `created_at > now() - window` clause is bounded by the monthly partition, so the planner uses partition pruning to scan only the current month's partition.

### 21.4 Outbox relay throughput

The outbox relay targets < 5 s p99 lag from outbox row creation to SNS publish. With `OUTBOX_POLL_INTERVAL_MS=500` and `OUTBOX_BATCH_SIZE=100`, the relay can publish up to 200 events/second per pod (100 events × 2 polls/second).

At steady state (non-burst), outbox relay throughput is well above the event processing rate. During a burst (HPA scaling, large broadcast), outbox lag may temporarily exceed 5 s; the `NotificationRouterOutboxLag` alert at p95 > 30 s provides sufficient headroom before the lag becomes operationally significant.

The relay uses `FOR UPDATE SKIP LOCKED` so multiple replica goroutines can relay concurrently without double-publishing. Each relay batch is committed atomically (`published_at` updated in the same PgBouncer transaction).

---

## See also

- [`ARCHITECTURE.md`](../../ARCHITECTURE.md) — full layer diagram, adapter-by-adapter descriptions
- [`.claude/CLAUDE.md`](../../.claude/CLAUDE.md) — Claude Code guidance, common commands, invariant IDs
- [`.claude/database-schema.md`](../../.claude/database-schema.md) — table catalogue, full invariant list
- [`.claude/key-files.md`](../../.claude/key-files.md) — per-file descriptions with port contracts
- [`.claude/request-flows.md`](../../.claude/request-flows.md) — event processing flow diagrams
- [`.claude/intake-queues-events.md`](../../.claude/intake-queues-events.md) — full queue and event catalogue
- [`.claude/operations.md`](../../.claude/operations.md) — security, observability, CI/CD, dependency degradation matrix
- [`docs/observability/metric-registry.md`](../observability/metric-registry.md) — full metric inventory
- [`docs/observability/runbooks.md`](../observability/runbooks.md) — per-alert runbooks
- [`docs/errors.md`](../errors.md) — error code catalogue
