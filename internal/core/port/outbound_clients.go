package port

import (
	"context"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/google/uuid"
)

// IAMOrgMClient is the port for the iam-org-membership internal HTTP API.
// It covers three integration points used by the notification-router:
//   - IAM I-8: cross-tenant user lookup (GET /internal/users/:id/tenants)
//   - IAM I-17: tenant plan/status context (GET /internal/tenants/:id/plan-context)
//   - IAM I-21: member roster by role, department, or all (GET /internal/tenants/:id/members)
//
// All calls use mesh mTLS with x-user-id: notification-system. All calls fail
// open: I-17 failure skips the tenant gate; I-21 failure returns an empty
// roster (outcome user_gate); I-8 failure causes the event to be acked as
// user_gate since tenant context cannot be resolved (§18.0, §18.1).
type IAMOrgMClient interface {
	// GetTenantStatus calls IAM I-17 (GET /internal/tenants/:id/plan-context)
	// and returns the tenant's billing lifecycle status. The result is cached at
	// notif:tenant:<id> (TTL 300 s) by the calling service layer.
	GetTenantStatus(ctx context.Context, tenantID uuid.UUID) (*TenantStatus, error)

	// GetRoleRoster calls IAM I-21 (GET /internal/tenants/:id/members?role=<role>)
	// and returns all members holding the given role in the tenant. The result is
	// cached at notif:roster:<id>:<role> (TTL 60 s).
	GetRoleRoster(ctx context.Context, tenantID uuid.UUID, role string) ([]RosterMember, error)

	// GetDeptRoster calls IAM I-21 (GET /internal/tenants/:id/members?dept_id=<dept>)
	// and returns all members of the given department in the tenant. The result
	// is cached at notif:roster:<id>:dept:<dept_id> (TTL 60 s).
	GetDeptRoster(ctx context.Context, tenantID uuid.UUID, deptID uuid.UUID) ([]RosterMember, error)

	// GetAllMembers calls IAM I-21 (GET /internal/tenants/:id/members) and
	// returns all active members of the tenant. Used only for the
	// tenant.welcome_paid all-users broadcast. The result is cached at
	// notif:roster:<id>:all (TTL 60 s).
	GetAllMembers(ctx context.Context, tenantID uuid.UUID) ([]RosterMember, error)

	// GetUserTenants calls IAM I-8 (GET /internal/users/:id/tenants) and returns
	// the list of tenant IDs the user belongs to. Used by user-event consumers
	// whose inbound events carry no tenant_id extension (UserUpdated, UserDeleted,
	// UserStatusChanged). The result is cached at notif:user-tenants:<user_id>
	// (TTL 60 s, evicted on UserUpdated).
	GetUserTenants(ctx context.Context, userID uuid.UUID) ([]uuid.UUID, error)
}

// TenantStatus is the response model for IAM I-17. It carries only the fields
// needed by the notification-router to enforce TENANT-GATE-1.
type TenantStatus struct {
	TenantID uuid.UUID

	// Status is the tenant's billing/lifecycle state.
	// Values: "active" | "suspended" | "trial_expired" | "cancelled".
	Status string
}

// RosterMember is a single entry in a tenant member roster returned by IAM I-21.
type RosterMember struct {
	UserID uuid.UUID

	// Status is the member's current membership state.
	// Values: "active" | "suspended" | "left".
	// USER-GATE-1: only "active" members receive delivery rows.
	Status string
}

// UserProfileClient is the port for the iam-user-profile notification-context
// batch endpoint. Calls are made over mesh mTLS with x-user-id:
// notification-system. The service batches at most 100 user IDs per request
// (§21.2). The call fails open: users with no contact data receive no channel
// delivery rows, but their inbox row is still written.
type UserProfileClient interface {
	// GetNotificationContext calls POST /internal/users/notification-context
	// with up to 100 user IDs and returns per-user contact and preference data.
	// The result is cached per-user at notif:contact:<user_id> (TTL 300 s) and
	// notif:prefs:<user_id> (TTL 60 s). Both keys are evicted on UserUpdated.
	GetNotificationContext(ctx context.Context, userIDs []uuid.UUID) ([]UserContact, error)
}

// UserContact is the per-user response element from the User Profile
// notification-context batch endpoint.
type UserContact struct {
	UserID uuid.UUID

	// Email is the user's current email address. Used as target_ref for the
	// email channel after a suppression check (IsSuppressed).
	Email string

	// Locale is the user's preferred locale (BCP-47 tag, e.g. "en", "fr").
	// Used as a fallback when no request-scoped locale is available.
	Locale string

	// Status is the user's account status.
	// Values: "active" | "suspended" | "left" | "deleted".
	// USER-GATE-1: only "active" users receive delivery rows.
	Status string

	// Preferences maps each notification channel to the user's opt-in state.
	// A missing key means the user has not explicitly set a preference; the
	// preference_service falls back to the catalog rule's DefaultChannels.
	Preferences map[domain.Channel]bool

	// TargetAddressEnc holds the KMS-encrypted address for non-user address
	// recipients (e.g. billing contacts resolved via SelectorBillingContact).
	// It is nil for all normal user contacts resolved from IAM/User Profile.
	// When non-nil the router writes this directly into target_address_enc on
	// the email delivery row without further encryption (the billing service
	// already encrypts with the notification KMS key).
	TargetAddressEnc []byte
}

// BillingClient is the port for the billing-service B-I2 billing contact
// endpoint. The email address returned is KMS-encrypted by the router before
// storage in target_address_enc (§8.7). The call fails open: a failure causes
// the billing-contact delivery row to be skipped for this event.
type BillingClient interface {
	// GetBillingContact calls GET /internal/tenants/:id/billing-contact and
	// returns the KMS-encrypted billing contact address for the tenant. The
	// result is cached at notif:billing-contact:<tenant_id> (TTL 300 s).
	GetBillingContact(ctx context.Context, tenantID uuid.UUID) (*BillingContact, error)
}

// BillingContact is the response model for Billing B-I2.
type BillingContact struct {
	TenantID uuid.UUID

	// TargetAddressEnc is the KMS-encrypted email address of the billing contact.
	// It is stored verbatim in notification_deliveries.target_address_enc;
	// decryption happens in notification-dispatcher at delivery time. The router
	// never decrypts this value.
	TargetAddressEnc []byte
}

// TenderClient is the port for the tender-service notification-context endpoint.
// The call fails open: on failure, notifications.subject_ref is written as {}
// and the notification is still created (§18.4). There is no cache for this
// endpoint — it is called once per tender event.
type TenderClient interface {
	// GetNotificationContext calls GET /internal/notifications/context/:tender_id
	// and returns the tender's notification context metadata. The returned
	// TenderNotificationContext.Recipients list is used by the router for
	// recipient resolution on restricted tenders. Subject metadata (kind, id,
	// title, deadline) is written into notifications.subject_ref.
	GetNotificationContext(ctx context.Context, tenderID uuid.UUID) (*TenderNotificationContext, error)
}

// TenderNotificationContext is the response model from the tender-service
// notification-context endpoint.
type TenderNotificationContext struct {
	TenderID uuid.UUID

	// Recipients is the pre-filtered list of user IDs that should receive
	// notifications for this tender. Used for restricted tenders where the
	// tender service returns only users with an explicit TenderAccessGranted ACL
	// entry. For non-restricted tenders this list is empty; recipients are
	// resolved from the catalog rule's RecipientSelector instead.
	Recipients []uuid.UUID
}
