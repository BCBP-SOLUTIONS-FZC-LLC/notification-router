# Intake Queues, Events, and Outbox

## Intake queues (9 physical queues)

| Queue | SNS topic | Filter policy | Max receive count | DLQ |
|---|---|---|---|---|
| `auth-notification-q` | `iam.auth.events` | `event_type: [PasswordReset, MFAEnrolled, MFAReset, AccountLockedOut]` | 4 | `auth-notification-dlq` |
| `membership-notification-q` | `iam.membership.events` | `event_type: [DepartmentMembership*, TenantRole*, MembershipRevoked, MFAReset, UserProvisioned, TenantMembershipsPurged]` | 4 | `membership-notification-dlq` |
| `tenant-notification-q` | `iam.tenant.events` | `event_type: [TenantCreated, TrialStarted, TrialExpired, TenantSuspended, TenantReactivated, TenantConverted, DirectPaidSignup, TenantSettingChanged]` | 4 | `tenant-notification-dlq` |
| `user-notification-q` | `iam.user.events` | `event_type: [UserUpdated, UserProvisioned, UserDeleted, UserStatusChanged]` | 4 | `user-notification-dlq` |
| `delegation-notification-q` | `iam.delegation.events` | `event_type: [DelegationStarted, DelegationEnded, DelegationReviewRequested, DelegationEscalationRequested]` | 4 | `delegation-notification-dlq` |
| `wf-workflow-notification-q` | `wf-workflow-events` | `event_type: [WorkflowTaskCreated, WorkflowTaskReassigned, WorkflowTaskSlaWarning, WorkflowTaskSlaBreached, WorkflowInstanceFinished, WorkflowTaskDeferred]` | 4 | `wf-workflow-notification-dlq` |
| `tender-notification-q` | `tender.events` | `event_type: [TenderReceived, TenderWon, TenderLost, TenderDeadlineApproaching, ...]` (all 18 tender types) | 4 | `tender-notification-dlq` |
| `billing-notification-q` | `billing.events` + `usage.events` | No filter (all billing + usage event types) | 4 | `billing-notification-dlq` |
| `llm-notification-q` | `llm.generation.events` | `event_type: [OutlineReady, GenerationCompleted, GenerationFailed, GenerationSuspended, ArtefactRegenerated]` | 4 | `llm-notification-dlq` |

**DLQ settings:**
- Retention: 14 days (SQS maximum)
- Visibility timeout: 30 seconds
- `RequireDLQ` in `sqspipeline/pipeline.go` checks for a valid `RedrivePolicy` at startup; missing policy = fatal startup failure

---

## Side-effect-only events (no notification row written)

The following events are consumed but write **no** `notifications` or `notification_deliveries` rows:

| Event type | Queue | Side effect |
|---|---|---|
| `TenantCreated` | `tenant-notification-q` | Cache warm-up: prime `notif:tenant:<id>` via IAM I-17 |
| `TenantSettingChanged` | `tenant-notification-q` | Cache eviction: evict `notif:tenant:<id>` |
| `UserDeleted` | `user-notification-q` | Cancel pending delivery rows; deactivate `push_devices` |
| `UserStatusChanged` | `user-notification-q` | Cancel pending deliveries when new status is `inactive` or `suspended` |
| `TenantMembershipsPurged` | `membership-notification-q` | Cascade delete: uninstall Slack/Teams integrations for the tenant |
| `WorkflowTaskDeferred` | `wf-workflow-notification-q` | Set `notif:dedup:defer:<task_id>` marker in Valkey (7-day TTL, DEDUP-2) |

---

## Consumed events by queue

### auth-notification-q (`iam.auth.events`)

| Event type | Notification type_code | Recipient | Channels | Collapse key |
|---|---|---|---|---|
| `PasswordReset` | `security.password_changed` | `payload.user_id` | inbox, email | NULL |
| `MFAEnrolled` | `security.mfa_enrolled` | `payload.user_id` | inbox, email | NULL |
| `MFAReset` (self-service, `actor_id == user_id`) | `security.mfa_reset` | `payload.user_id` | inbox, email | NULL |
| `AccountLockedOut` | `security.account_locked` | `payload.user_id` | inbox, email, push | NULL |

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
| `DepartmentMembershipGranted` | `access.department_granted` | `payload.user_id` | inbox, email | — |
| `DepartmentMembershipRevoked` | `access.department_revoked` | `payload.user_id` | inbox, email | — |
| `DepartmentMembershipLevelChanged` | `access.department_level_changed` | `payload.user_id` | inbox, email | — |
| `TenantRoleGranted` | `access.role_granted` | `payload.user_id` | inbox, email | — |
| `TenantRoleRevoked` | `access.role_revoked` | `payload.user_id` | inbox, email | — |
| `MembershipRevoked` | `access.removed_from_tenant` | `payload.user_id` | inbox, email | HOLD-1: triggers cascade hold, USER-GATE-1 exception |
| `MFAReset` (admin, `actor_id != user_id`) | `security.mfa_reset` | `payload.user_id` | inbox, email | — |
| `UserProvisioned` | `account.onboarding_complete` | `payload.user_id` | inbox, email | — |
| `TenantMembershipsPurged` | _(none — side-effect-only)_ | — | — | Uninstalls Slack/Teams integrations; no notification row |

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
| `TrialExpired` | `tenant.trial_expired` | tenant owner role | inbox, email | — |
| `TenantSuspended` (source=billing_lapse) | `tenant.suspended` | billing contact + tenant_admin role | inbox, email | TENANT-GATE-1 exempt |
| `TenantSuspended` (source=operator) | `tenant.suspended_by_operator` | billing contact + tenant_admin role | inbox, email | TENANT-GATE-1 exempt |
| `TenantReactivated` | `tenant.reactivated` | billing contact + tenant_admin role | inbox, email | TENANT-GATE-1 exempt |
| `TenantConverted` | `tenant.welcome_paid` | tenant owner role | inbox, email | — |
| `DirectPaidSignup` | `tenant.welcome_paid` | tenant owner role | inbox, email | — |
| `TenantSettingChanged` | — | — | — | Cache eviction only: evict `notif:tenant:<id>`. No rows written. |

### user-notification-q (`iam.user.events`)

| Event type | Notification type_code | Recipient | Channels | Special |
|---|---|---|---|---|
| `UserUpdated` (email_changed=true) | `security.email_changed` | `payload.user_id` | inbox, email | Post-commit: evict `notif:contact:<user_id>`, `notif:prefs:<user_id>` |
| `UserUpdated` (email_changed=false) | — | — | — | Cache eviction only if relevant fields changed; no notification |
| `UserProvisioned` | `account.onboarding_complete` | `payload.user_id` | inbox, email | — |
| `UserDeleted` | — | — | — | Side-effect only: cancel delivery rows, deactivate push_devices |
| `UserStatusChanged` | — | — | — | Side-effect only: cancel pending deliveries when status=inactive/suspended |

### delegation-notification-q (`iam.delegation.events`)

| Event type | Notification type_code | Recipient | Channels | Collapse key |
|---|---|---|---|---|
| `DelegationStarted` | `access.delegation_started` | `payload.delegatee_user_id` | inbox, email | NULL |
| `DelegationEnded` | `access.delegation_ended` | `payload.delegatee_user_id` | inbox, email | NULL |
| `DelegationReviewRequested` | `access.delegation_review_due` | `payload.delegator_user_id` | inbox, email, push | NULL |
| `DelegationEscalationRequested` | `access.delegation_escalation` | `payload.recipient_ids` (pre-resolved by Delegation Service) | inbox, email, push | NULL |

### wf-workflow-notification-q (`wf-workflow-events`)

| Event type | Notification type_code | Recipient | Channels | Collapse key |
|---|---|---|---|---|
| `WorkflowTaskCreated` (stage_type=prep) | `work.task_assigned` | `payload.assignee_user_id` | inbox, email, push | `task:<payload.task_id>` |
| `WorkflowTaskCreated` (stage_type=review) | `work.review_requested` | `payload.assignee_user_id` | inbox, email, push | `task:<payload.task_id>` |
| `WorkflowTaskCreated` (stage_type=approve) | `work.approval_needed` | `payload.assignee_user_id` | inbox, email, push | `task:<payload.task_id>` |
| `WorkflowTaskReassigned` (to new assignee) | `work.task_reassigned_to_you` | `payload.new_assignee_user_id` | inbox, email, push | NULL |
| `WorkflowTaskReassigned` (from old assignee) | `work.task_reassigned_away` | `payload.previous_assignee_user_id` | inbox, email, push | NULL |
| `WorkflowTaskReassigned` (admin override) | `work.assignee_overridden` | `payload.new_assignee_user_id` | inbox, email, push | NULL |
| `WorkflowTaskSlaWarning` | `work.sla_warning` | `payload.assignee_user_id` | inbox, email, push | `sla_warn:<payload.task_id>` |
| `WorkflowTaskSlaBreached` | `work.sla_breached` | `payload.assignee_user_id` | inbox, email, push | `sla_breach:<payload.task_id>` |
| `WorkflowInstanceFinished` | `work.workflow_finished` | `payload.owner_user_id` | inbox | `wf_done:<payload.instance_id>` |
| `WorkflowTaskDeferred` | _(none — side-effect-only)_ | — | — | Sets `notif:dedup:defer:<task_id>` Valkey marker (7d TTL, DEDUP-2) |

### tender-notification-q (`tender.events`)

| Event type | Notification type_code | Recipient strategy |
|---|---|---|
| `TenderReceived` | `work.tender_received` | `tender_admin` role roster (IAM I-21) |
| `TenderWon` | `work.tender_won` | tender team roster from `payload.recipient_ids` |
| `TenderLost` | `work.tender_lost` | tender team roster |
| `TenderDeadlineApproaching` | `work.tender_deadline_approaching` | tender team roster (collapse key: `deadline:<tender_id>`) |
| `TenderDeadlineMoved` | `work.tender_deadline_moved` | tender team roster |
| `TenderAddendumReceived` | `work.tender_addendum_received` | tender team roster |
| `TenderAccessGranted` | `work.tender_access_granted` | `payload.user_id` |
| `TenderDecisionRecorded` (pending) | `work.decision_approval_needed` | tender team roster |
| `TenderDecisionRecorded` (sealed) | `work.decision_sealed` | tender team roster |
| `TenderSubmissionIssued` | `work.submission_issued` | `payload.recipient_ids` |
| `TenderSubmissionResponseReceived` | `work.submission_response_received` | tender team roster |
| `TenderClarificationIssued` | `work.clarification_issued` | `payload.recipient_ids` |
| `TenderClarificationAnswered` | `work.clarification_answered` | tender team roster |
| `TenderRevisionStarted` | `work.tender_revision_started` | tender team roster |
| `TenderGrantRequired` | `work.tender_grant_required` | `tender_admin` role roster |
| `TenderStageStartFailed` | `work.tender_stage_start_failed` | `tender_admin` role roster |
| `TenderStageTriggerMet` | `work.tender_stage_trigger_met` | tender team roster |
| `TenderRecommendationReady` | `work.bid_recommendation_ready` | `payload.recipient_ids` |
| `TenderTenantExportReady` | `tenant.export_ready` | `payload.user_id` |

Channels for all tender types: inbox, email, push (urgency-gated for some).

### billing-notification-q (`billing.events` + `usage.events`)

| Event type | Notification type_code | Recipient | Special |
|---|---|---|---|
| `TenantPaymentPastDue` | `billing.payment_past_due` | billing contact + tenant_admin role | TENANT-GATE-1 exempt |
| `TenantSubscriptionCancelled` | `billing.subscription_cancelled` | billing contact + tenant_admin role | TENANT-GATE-1 exempt |
| `TenantReactivated` | `billing.reactivated` | billing contact + tenant_admin role | TENANT-GATE-1 exempt |
| `TenantPlanChanged` | `billing.plan_changed` | tenant_admin role | — |
| `TenantSeatsChanged` | `billing.seats_changed` | tenant_admin role | — |
| `TenantQuotaWarning` | `usage.quota_warning` | tenant_admin role (collapse key: `quota_warn:<tenant_id>`) | — |
| `TenantQuotaExceeded` | `usage.quota_exceeded` | tenant_admin role + billing contact | — |
| `TenantQuotaRestored` | `usage.quota_restored` | tenant_admin role | — |

### llm-notification-q (`llm.generation.events`)

| Event type | Notification type_code | Recipient | Channels |
|---|---|---|---|
| `OutlineReady` | `work.outline_review_needed` | `payload.user_id` | inbox, push |
| `GenerationCompleted` | `work.generation_ready` | `payload.user_id` | inbox, push |
| `GenerationFailed` | `work.generation_failed` | `payload.user_id` | inbox, email, push |
| `GenerationSuspended` | `work.generation_suspended` | `payload.user_id` | inbox, email |
| `ArtefactRegenerated` | `work.generation_ready` | `payload.user_id` | inbox, push |

Note: `ArtefactRegenerated` shares the `work.generation_ready` type_code with `GenerationCompleted`. The catalog rule distinguishes them via the source event type stored in `notifications.source_event_type`.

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
  "type_code": "security.password_changed",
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
notif:dedup:defer:<task_id>           # 7d   — WorkflowTaskDeferred dedup marker (DEDUP-2)
notif:cascade:<tenant_id>:<user_id>   # 2m   — cascade hold marker
notif:unread:<tenant_id>:<user_id>    # —    — unread counter (no TTL)
```
