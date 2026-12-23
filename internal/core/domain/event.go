package domain

import (
	"time"

	"github.com/google/uuid"
)

// DomainEvent is the framework-agnostic envelope passed from the service layer
// into the outbox adapter. The eventbus Publisher wraps it in a
// platform-events Envelope and writes it to outbox_events inside the caller's
// active transaction (ATOMIC-1).
type DomainEvent struct {
	ID         string
	Type       string
	TenantID   uuid.UUID
	Source     string // always "notification-svc" (HLD §10.2)
	OccurredAt time.Time
	Data       any
}

// Outbound event type constants — the PascalCase names published to SNS via
// the outbox relay. These are the only event types this service produces.
const (
	EventTypeNotificationCreated        = "NotificationCreated"
	EventTypeNotificationRead           = "NotificationRead"
	EventTypeEmailDeliveryRequested     = "EmailDeliveryRequested"
	EventTypePushDeliveryRequested      = "PushDeliveryRequested"
	EventTypeSlackDeliveryRequested     = "SlackDeliveryRequested"
	EventTypeTeamsDeliveryRequested     = "TeamsDeliveryRequested"
	EventTypeNotificationDeliveryFailed = "NotificationDeliveryFailed" // pending N-OD4
)

// SNS topic logical names used for routing outbox rows.
const (
	TopicNotificationEvents   = "notification.events"
	TopicNotificationDispatch = "notification-dispatch"
)

// producedEvents is the complete set of event types this service publishes.
// IsProducedEvent uses this set for startup schema validation.
var producedEvents = map[string]struct{}{
	EventTypeNotificationCreated:        {},
	EventTypeNotificationRead:           {},
	EventTypeEmailDeliveryRequested:     {},
	EventTypePushDeliveryRequested:      {},
	EventTypeSlackDeliveryRequested:     {},
	EventTypeTeamsDeliveryRequested:     {},
	EventTypeNotificationDeliveryFailed: {},
}

// TopicForEvent returns the SNS topic logical name for the given outbound event
// type. NotificationCreated, NotificationRead, and NotificationDeliveryFailed
// go to notification.events; all DeliveryRequested variants go to
// notification-dispatch. RoutingPublisher calls this per outbox row.
func TopicForEvent(eventType string) string {
	switch eventType {
	case EventTypeEmailDeliveryRequested,
		EventTypePushDeliveryRequested,
		EventTypeSlackDeliveryRequested,
		EventTypeTeamsDeliveryRequested:
		return TopicNotificationDispatch
	default:
		return TopicNotificationEvents
	}
}

// Inbound notification type_codes — the values written to notifications.type_code.
// These are the catalog keys from notification-common. Add new type_codes here
// when a new entry is added to the catalog. Used by catalog rule lookup and
// preference evaluation.
const (
	// Security events (iam.auth.events, iam.membership.events)
	TypeCodeSecurityPasswordChanged = "security.password_changed"
	TypeCodeSecurityMFAEnrolled     = "security.mfa_enrolled"
	TypeCodeSecurityMFAReset        = "security.mfa_reset"
	TypeCodeSecurityAccountLocked   = "security.account_locked"
	TypeCodeSecurityEmailChanged    = "security.email_changed"

	// Access / membership events (iam.membership.events, iam.delegation.events)
	TypeCodeAccessDeptGranted          = "access.department_granted"
	TypeCodeAccessDeptRevoked          = "access.department_revoked"
	TypeCodeAccessDeptLevelChanged     = "access.department_level_changed"
	TypeCodeAccessRoleGranted          = "access.role_granted"
	TypeCodeAccessRoleRevoked          = "access.role_revoked"
	TypeCodeAccessRemovedFromTenant    = "access.removed_from_tenant"
	TypeCodeAccessDelegationStarted    = "access.delegation_started"
	TypeCodeAccessDelegationEnded      = "access.delegation_ended"
	TypeCodeAccessDelegationReviewDue  = "access.delegation_review_due"
	TypeCodeAccessDelegationEscalation = "access.delegation_escalation"

	// Account / onboarding events
	TypeCodeAccountOnboardingComplete = "account.onboarding_complete"

	// Tenant lifecycle events (iam.tenant.events)
	TypeCodeTenantTrialStarted  = "tenant.trial_started"
	TypeCodeTenantTrialExpired  = "tenant.trial_expired"
	TypeCodeTenantSuspended     = "tenant.suspended"
	TypeCodeTenantSuspendedByOp = "tenant.suspended_by_operator"
	TypeCodeTenantReactivated   = "tenant.reactivated"
	TypeCodeTenantWelcomePaid   = "tenant.welcome_paid"
	TypeCodeTenantExportReady   = "tenant.export_ready"

	// Work — workflow events (wf-workflow-events)
	TypeCodeWorkTaskAssigned        = "work.task_assigned"
	TypeCodeWorkReviewRequested     = "work.review_requested"
	TypeCodeWorkApprovalNeeded      = "work.approval_needed"
	TypeCodeWorkTaskReassignedToYou = "work.task_reassigned_to_you"
	TypeCodeWorkTaskReassignedAway  = "work.task_reassigned_away"
	TypeCodeWorkAssigneeOverridden  = "work.assignee_overridden"
	TypeCodeWorkTaskDeferredBack    = "work.task_deferred_back"
	TypeCodeWorkSLAWarning          = "work.sla_warning"
	TypeCodeWorkSLABreached         = "work.sla_breached"
	TypeCodeWorkWorkflowFinished    = "work.workflow_finished"

	// Work — LLM events (llm.generation.events)
	TypeCodeWorkOutlineReviewNeeded = "work.outline_review_needed"
	TypeCodeWorkGenerationReady     = "work.generation_ready"
	TypeCodeWorkGenerationFailed    = "work.generation_failed"
	TypeCodeWorkGenerationSuspended = "work.generation_suspended"
	TypeCodeWorkArtefactRegenerated = "work.artefact_regenerated"

	// Work — Tender events (tender.events)
	TypeCodeWorkTenderReceived             = "work.tender_received"
	TypeCodeWorkTenderWon                  = "work.tender_won"
	TypeCodeWorkTenderLost                 = "work.tender_lost"
	TypeCodeWorkTenderDeadlineApproaching  = "work.tender_deadline_approaching"
	TypeCodeWorkTenderDeadlineMoved        = "work.tender_deadline_moved"
	TypeCodeWorkTenderAddendumReceived     = "work.tender_addendum_received"
	TypeCodeWorkTenderAccessGranted        = "work.tender_access_granted"
	TypeCodeWorkDecisionApprovalNeeded     = "work.decision_approval_needed"
	TypeCodeWorkDecisionSealed             = "work.decision_sealed"
	TypeCodeWorkSubmissionIssued           = "work.submission_issued"
	TypeCodeWorkSubmissionResponseReceived = "work.submission_response_received"
	TypeCodeWorkClarificationIssued        = "work.clarification_issued"
	TypeCodeWorkClarificationAnswered      = "work.clarification_answered"
	TypeCodeWorkTenderRevisionStarted      = "work.tender_revision_started"
	TypeCodeWorkTenderGrantRequired        = "work.tender_grant_required"
	TypeCodeWorkTenderStageStartFailed     = "work.tender_stage_start_failed"
	TypeCodeWorkTenderStageTriggerMet      = "work.tender_stage_trigger_met"
	TypeCodeWorkBidRecommendationReady     = "work.bid_recommendation_ready"

	// Billing / Usage events (billing.events, usage.events)
	TypeCodeBillingPaymentPastDue        = "billing.payment_past_due"
	TypeCodeBillingSubscriptionCancelled = "billing.subscription_cancelled"
	TypeCodeBillingReactivated           = "billing.reactivated"
	TypeCodeBillingPlanChanged           = "billing.plan_changed"
	TypeCodeBillingSeatsChanged          = "billing.seats_changed"
	TypeCodeUsageQuotaWarning            = "usage.quota_warning"
	TypeCodeUsageQuotaExceeded           = "usage.quota_exceeded"
	TypeCodeUsageQuotaRestored           = "usage.quota_restored"
)

// IsProducedEvent reports whether eventType is an event type this service
// publishes. Used at startup to verify Glue schema registration.
func IsProducedEvent(eventType string) bool {
	_, ok := producedEvents[eventType]
	return ok
}

// NotificationCreatedPayload is the data field of the NotificationCreated
// outbound event (HLD §10.2).
type NotificationCreatedPayload struct {
	NotificationID uuid.UUID `json:"notification_id"`
	TenantID       uuid.UUID `json:"tenant_id"`
	UserID         uuid.UUID `json:"user_id"`
	TypeCode       string    `json:"type_code"`
	Urgency        Urgency   `json:"urgency"`
	Title          string    `json:"title"`
	DeepLink       string    `json:"deep_link,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
	CollapseCount  int       `json:"collapse_count"`
}

// DeliveryRequestedPayload is the shared data field for all
// <Channel>DeliveryRequested outbound events (HLD §10.3). The dispatcher
// loads full delivery details from the database using DeliveryID; keeping
// PII out of SQS means a later device unlink or token revocation is always
// respected at send time.
type DeliveryRequestedPayload struct {
	DeliveryID            uuid.UUID `json:"delivery_id"`
	TenantID              uuid.UUID `json:"tenant_id"`
	NotificationCreatedAt time.Time `json:"notification_created_at"`
}

// NotificationReadPayload is the data field of the NotificationRead outbound
// event (HLD §10.2 / LLD §7.3).
type NotificationReadPayload struct {
	TenantID        uuid.UUID   `json:"tenant_id"`
	UserID          uuid.UUID   `json:"user_id"`
	NotificationIDs []uuid.UUID `json:"notification_ids,omitempty"`
	AllBefore       *time.Time  `json:"all_before,omitempty"`
}
