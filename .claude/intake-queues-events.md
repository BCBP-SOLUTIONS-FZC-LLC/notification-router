# Intake Queues, Events, and Outbox

## Intake queues (9 physical queues)

| Queue | SNS topic | Filter policy | Max receive count | DLQ |
|---|---|---|---|---|
| `auth-notification-q` | `iam.auth.events` | `event_type: [PasswordReset, MFAEnrolled, MFAReset, AccountLockedOut]` | 4 | `auth-notification-dlq` |
| `membership-notification-q` | `iam.membership.events` | `event_type: [DepartmentMembership*, TenantRole*, MembershipRevoked, MFAReset, UserProvisioned]` | 4 | `membership-notification-dlq` |
| `tenant-notification-q` | `iam.tenant.events` | `event_type: [TenantCreated, TrialStarted, TenantSuspended, TenantReactivated]` | 4 | `tenant-notification-dlq` |
| `user-notification-q` | `iam.user.events` | `event_type: [UserUpdated]` | 4 | `user-notification-dlq` |
| `delegation-notification-q` | `iam.delegation.events` | `event_type: [DelegationStarted, DelegationEnded, DelegationReviewRequested, DelegationEscalationRequested]` | 4 | `delegation-notification-dlq` |
| `wf-workflow-notification-q` | `wf-workflow-events` | `event_type: [WorkflowTaskCreated, WorkflowTaskReassigned, WorkflowTaskSlaWarning, WorkflowTaskSlaBreached, WorkflowInstanceFinished]` | 4 | `wf-workflow-notification-dlq` |
| `tender-notification-q` | `tender.events` | `event_type: [TenderReceived, TenderWon, TenderLost, TenderDeadlineApproaching, ...]` (all 18 tender types) | 4 | `tender-notification-dlq` |
| `billing-notification-q` | `billing.events` + `usage.events` | No filter (all billing + usage event types) | 4 | `billing-notification-dlq` |
| `llm-notification-q` | `llm.generation.events` | `event_type: [OutlineReady, GenerationCompleted, GenerationFailed, GenerationSuspended, ArtefactRegenerated]` | 4 | `llm-notification-dlq` |

**DLQ settings:**
- Retention: 14 days (SQS maximum)
- Visibility timeout: 30 seconds
- `RequireDLQ` in `sqspipeline/pipeline.go` checks for a valid `RedrivePolicy` at startup; missing policy = fatal startup failure

---

## Consumed events by queue

### auth-notification-q (`iam.auth.events`)

| Event type | Notification type_code | Recipient | Channels | Collapse key |
|---|---|---|---|---|
| `PasswordReset` | `auth.password_reset` | `payload.user_id` | inbox, email | NULL |
| `MFAEnrolled` | `auth.mfa_enrolled` | `payload.user_id` | inbox, email | NULL |
| `MFAReset` (self-service, `actor_id == user_id`) | `auth.mfa_reset_self` | `payload.user_id` | inbox, email | NULL |
| `AccountLockedOut` | `auth.account_locked` | `payload.user_id` | inbox, email, push | NULL |

**Payload shape (PasswordReset):**
```json
{
  "id": "<uuid>",
  "source": "iam-auth",
  "type": "iam.auth.events.PasswordReset",
  "time": "<rfc3339>",
  "tenant_id": "<uuid>",
  "user_id": "<uuid>",
  "actor_id": "<uuid>"
}
```

### membership-notification-q (`iam.membership.events`)

| Event type | Notification type_code | Recipient | Channels | Special |
|---|---|---|---|---|
| `DepartmentMembershipGranted` | `membership.dept_access_granted` | `payload.user_id` | inbox, email | — |
| `DepartmentMembershipRevoked` | `membership.dept_access_revoked` | `payload.user_id` | inbox, email | — |
| `DepartmentMembershipLevelChanged` | `membership.dept_role_changed` | `payload.user_id` | inbox, email | — |
| `TenantRoleGranted` | `membership.tenant_role_granted` | `payload.user_id` | inbox, email | — |
| `TenantRoleRevoked` | `membership.tenant_role_revoked` | `payload.user_id` | inbox, email | — |
| `MembershipRevoked` | `membership.access.removed_from_tenant` | `payload.user_id` | inbox, email | HOLD-1: triggers cascade hold, USER-GATE-1 exception |
| `MFAReset` (admin, `actor_id != user_id`) | `auth.mfa_reset_admin` | `payload.user_id` | inbox, email | — |
| `UserProvisioned` | `membership.welcome_user` | `payload.user_id` | inbox, email | — |

**Payload shape (MembershipRevoked):**
```json
{
  "id": "<uuid>",
  "source": "iam-org-membership",
  "type": "iam.membership.events.MembershipRevoked",
  "time": "<rfc3339>",
  "tenant_id": "<uuid>",
  "user_id": "<uuid>",
  "actor_id": "<uuid>"
}
```

### tenant-notification-q (`iam.tenant.events`)

| Event type | Notification type_code | Recipient | Channels | Special |
|---|---|---|---|---|
| `TenantCreated` | — | — | — | Cache warm-only: prime `notif:tenant:<id>`. No rows written. |
| `TrialStarted` | `tenant.trial_started` | tenant owner role | inbox, email | — |
| `TenantSuspended` | `tenant.suspended` | billing contact + tenant_admin role | inbox, email | TENANT-GATE-1 exempt |
| `TenantReactivated` | `tenant.reactivated` | billing contact + tenant_admin role | inbox, email | TENANT-GATE-1 exempt |

### user-notification-q (`iam.user.events`)

| Event type | Notification type_code | Recipient | Channels | Special |
|---|---|---|---|---|
| `UserUpdated` (email_changed=true) | `user.email_changed` | `payload.user_id` | inbox, email | Post-commit: evict `notif:contact:<user_id>`, `notif:prefs:<user_id>` |
| `UserUpdated` (email_changed=false) | — | — | — | Cache eviction only if relevant fields changed; no notification |

### delegation-notification-q (`iam.delegation.events`)

| Event type | Notification type_code | Recipient | Channels | Collapse key |
|---|---|---|---|---|
| `DelegationStarted` | `delegation.started` | `payload.delegatee_user_id` | inbox, email | NULL |
| `DelegationEnded` | `delegation.ended` | `payload.delegatee_user_id` | inbox, email | NULL |
| `DelegationReviewRequested` | `delegation.review_requested` | `payload.delegator_user_id` | inbox, email, push | NULL |
| `DelegationEscalationRequested` | `delegation.escalation_requested` | `payload.recipient_ids` (pre-resolved by Delegation Service) | inbox, email, push | NULL |

### wf-workflow-notification-q (`wf-workflow-events`)

| Event type | Notification type_code | Recipient | Channels | Collapse key |
|---|---|---|---|---|
| `WorkflowTaskCreated` | `work.task_assigned` | `payload.assignee_user_id` | inbox, email, push | `task:<payload.task_id>` |
| `WorkflowTaskReassigned` | `work.task_reassigned` | `payload.new_assignee_user_id` | inbox, email, push | NULL |
| `WorkflowTaskSlaWarning` | `work.task_sla_warning` | `payload.assignee_user_id` | inbox, email, push | `sla_warn:<payload.task_id>` |
| `WorkflowTaskSlaBreached` | `work.task_sla_breached` | `payload.assignee_user_id` | inbox, email, push | `sla_breach:<payload.task_id>` |
| `WorkflowInstanceFinished` | `work.workflow_completed` | `payload.owner_user_id` | inbox | `wf_done:<payload.instance_id>` |

### tender-notification-q (`tender.events`)

| Event type | Notification type_code | Recipient strategy |
|---|---|---|
| `TenderReceived` | `tender.received` | `tender_admin` role roster (I-21) |
| `TenderWon` | `tender.won` | tender team roster from `payload.recipient_ids` |
| `TenderLost` | `tender.lost` | tender team roster |
| `TenderDeadlineApproaching` | `tender.deadline_approaching` | tender team roster (collapse key: `deadline:<tender_id>`) |
| `TenderDeadlineMoved` | `tender.deadline_moved` | tender team roster |
| `TenderAddendumReceived` | `tender.addendum_received` | tender team roster |
| `TenderAccessGranted` | `tender.access_granted` | `payload.user_id` |
| `TenderDecisionRecorded` | `tender.decision_recorded` | tender team roster |
| `TenderSubmissionIssued` | `tender.submission_issued` | `payload.recipient_ids` |
| `TenderSubmissionResponseReceived` | `tender.submission_response_received` | tender team roster |
| `TenderClarificationIssued` | `tender.clarification_issued` | `payload.recipient_ids` |
| `TenderClarificationAnswered` | `tender.clarification_answered` | tender team roster |
| `TenderRevisionStarted` | `tender.revision_started` | tender team roster |
| `TenderGrantRequired` | `tender.grant_required` | `tender_admin` role roster |
| `TenderStageStartFailed` | `tender.stage_start_failed` | `tender_admin` role roster |
| `TenderStageTriggerMet` | `tender.stage_trigger_met` | tender team roster |
| `TenderRecommendationReady` | `tender.recommendation_ready` | `payload.recipient_ids` |
| `TenderTenantExportReady` | `tender.export_ready` | `payload.user_id` |

Channels for all tender types: inbox, email, push (urgency-gated for some).

### billing-notification-q (`billing.events` + `usage.events`)

| Event type | Notification type_code | Recipient | Special |
|---|---|---|---|
| `TenantPaymentPastDue` | `billing.payment_past_due` | billing contact + tenant_admin role | TENANT-GATE-1 exempt |
| `TenantSubscriptionCancelled` | `billing.subscription_cancelled` | billing contact + tenant_admin role | TENANT-GATE-1 exempt |
| `TenantReactivated` | `billing.subscription_reactivated` | billing contact + tenant_admin role | TENANT-GATE-1 exempt |
| `TenantPlanChanged` | `billing.plan_changed` | tenant_admin role | — |
| `TenantSeatsChanged` | `billing.seats_changed` | tenant_admin role | — |
| `TenantQuotaWarning` | `billing.quota_warning` | tenant_admin role (collapse key: `quota_warn:<tenant_id>`) | — |
| `TenantQuotaExceeded` | `billing.quota_exceeded` | tenant_admin role + billing contact | — |
| `TenantQuotaRestored` | `billing.quota_restored` | tenant_admin role | — |

### llm-notification-q (`llm.generation.events`)

| Event type | Notification type_code | Recipient | Channels |
|---|---|---|---|
| `OutlineReady` | `llm.outline_ready` | `payload.user_id` | inbox, push |
| `GenerationCompleted` | `llm.generation_completed` | `payload.user_id` | inbox, push |
| `GenerationFailed` | `llm.generation_failed` | `payload.user_id` | inbox, email, push |
| `GenerationSuspended` | `llm.generation_suspended` | `payload.user_id` | inbox, email |
| `ArtefactRegenerated` | `llm.artefact_regenerated` | `payload.user_id` | inbox, push |

---

## Outbox events produced

### notification.events SNS

| Event type | Trigger | Publisher key |
|---|---|---|
| `NotificationCreated` | Every new `notifications` row (after commit) | `tenant_id/notification_id` |
| `NotificationRead` | Produced by notification-api (not the router); relayed via outbox runner | — |

**Payload (NotificationCreated):**
```json
{
  "id": "<uuid-v7>",
  "source": "notification-router",
  "type": "notification.events.NotificationCreated",
  "time": "<rfc3339>",
  "tenant_id": "<uuid>",
  "notification_id": "<uuid>",
  "user_id": "<uuid>",
  "type_code": "auth.password_reset",
  "urgency": "normal",
  "channel_count": 2
}
```

### notification-dispatch SNS

| Event type | Trigger | Filter attribute |
|---|---|---|
| `EmailDeliveryRequested` | For each `email` delivery row with `status=pending` | `channel=email` |
| `PushDeliveryRequested` | For each `push` delivery row with `status=pending` | `channel=push` |
| `SlackDeliveryRequested` | For each `slack` delivery row with `status=pending` | `channel=slack` |
| `TeamsDeliveryRequested` | For each `teams` delivery row with `status=pending` | `channel=teams` |

**Payload (EmailDeliveryRequested):**
```json
{
  "id": "<uuid-v7>",
  "source": "notification-router",
  "type": "notification.dispatch.EmailDeliveryRequested",
  "time": "<rfc3339>",
  "tenant_id": "<uuid>",
  "notification_id": "<uuid>",
  "notification_created_at": "<rfc3339>",
  "delivery_id": "<uuid>",
  "type_code": "work.task_assigned",
  "urgency": "normal",
  "locale": "en-US",
  "target_ref": "<hashed-email>"
}
```

The `target_ref` in the outbox payload is the **hashed** address (safe for logging). `notification-dispatcher` fetches the decryptable `target_address_enc` from `notification_deliveries` using `delivery_id`.

---

## Valkey cache keys (quick reference)

See [`database-schema.md`](database-schema.md#valkey-key-catalogue) for the full catalogue with TTLs and eviction triggers.

```
notif:tenant:<tenant_id>              # 300s — tenant plan-context (IAM I-17)
notif:roster:<tenant_id>:<role>       # 60s  — role member list (IAM I-21)
notif:roster:<tenant_id>:dept:<id>    # 60s  — dept member list (IAM I-21)
notif:roster:<tenant_id>:all          # 60s  — all-users list
notif:prefs:<user_id>                 # 60s  — user channel preferences
notif:contact:<user_id>               # 300s — user contact data
notif:billing-contact:<tenant_id>     # 300s — billing contact
notif:dedup:defer:<key>               # 7d   — work.task_deferred_back dedup
notif:cascade:<tenant_id>:<user_id>   # 2m   — cascade hold marker
notif:unread:<tenant_id>:<user_id>    # —    — unread counter (no TTL)
```
