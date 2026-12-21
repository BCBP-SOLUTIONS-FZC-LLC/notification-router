package domain

import "time"

// Urgency mirrors the notif_urgency database enum.
type Urgency string

const (
	UrgencyNormal   Urgency = "normal"
	UrgencyHigh     Urgency = "high"
	UrgencyCritical Urgency = "critical"
)

// RecipientSelector identifies how recipients are resolved for a notification
// type. The processing pipeline switches on this value in ResolveRecipients.
type RecipientSelector string

const (
	// SelectorPayloadUserID reads a single user_id from the event payload.
	SelectorPayloadUserID RecipientSelector = "payload_user_id"
	// SelectorPayloadRecipientIDs reads a []user_id slice from the event payload.
	SelectorPayloadRecipientIDs RecipientSelector = "payload_recipient_ids"
	// SelectorRoleRoster expands recipients via IAM I-21 member-by-role lookup.
	SelectorRoleRoster RecipientSelector = "role_roster"
	// SelectorDeptRoster expands recipients via IAM I-21 member-by-dept lookup.
	SelectorDeptRoster RecipientSelector = "dept_roster"
	// SelectorAllUsers broadcasts to every active member via IAM I-21 (tenant.welcome_paid only).
	SelectorAllUsers RecipientSelector = "all_users"
	// SelectorBillingContact resolves a bare address recipient via Billing B-I2.
	SelectorBillingContact RecipientSelector = "billing_contact"
	// SelectorTenderContext resolves recipients from the tender notification-context endpoint.
	SelectorTenderContext RecipientSelector = "tender_context"
)

// CatalogRule is a single entry from the notification-common embedded catalog.
// It is loaded once at startup via pkg/catalog.Load() and never mutated.
type CatalogRule struct {
	TypeCode          string
	Urgency           Urgency
	Mandatory         bool
	DefaultChannels   []Channel
	CollapseKey       string        // Go template string; empty means no collapse applies
	CollapseWindow    time.Duration // per-type override; 0 means use COLLAPSE_WINDOW_SECONDS global
	RecipientSelector RecipientSelector
	// RecipientRole is the IAM I-21 role name used when RecipientSelector is
	// SelectorRoleRoster (e.g. "tenant_owner", "tenant_admin", "tender_admin").
	// Empty for all other selectors.
	RecipientRole string
	// InboxFalse: when true the notification row is written with
	// read_at=now() and archived_at=now(), and NotificationCreated is not
	// enqueued to the outbox. Used for access.removed_from_tenant,
	// security.email_changed, and tenant.export_ready (HLD §6.1).
	InboxFalse bool
}
