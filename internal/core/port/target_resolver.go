package port

import (
	"context"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/google/uuid"
)

// TargetResolver resolves the channel-specific delivery targets for a user.
// The concrete implementation queries push_devices (push channel) and
// chat_user_links + chat_integrations (slack and teams channels). There is no
// target resolution for email (address comes from UserContact) or in_app
// (target_ref is the user_id string). The notification_router application role
// holds SELECT on push_devices, chat_user_links, and chat_integrations.
type TargetResolver interface {
	// ResolveTargets returns the set of delivery targets for the given channel
	// and user within the given tenant. For push, each active push_devices row
	// for the user yields one Target. For slack and teams, the method joins
	// chat_user_links with chat_integrations to produce one Target per active
	// workspace/user-link pair. Returns an empty slice (not an error) when the
	// user has no registered targets for the channel — the caller skips writing
	// a delivery row in that case (USER-GATE-1).
	ResolveTargets(ctx context.Context, tenantID, userID uuid.UUID, channel domain.Channel) ([]Target, error)
}

// Target is a resolved, channel-specific delivery endpoint for a single user.
// It carries enough information to build a Delivery row but no PII beyond what
// is already stored in the platform's device/integration tables.
type Target struct {
	// TargetRef is the opaque, channel-specific endpoint reference used as the
	// target_ref column value. It is a push device token hash for push, a Slack
	// user ID for slack, a Teams user ID for teams, or an email address hash for
	// email. It participates in the IDEMP-2 delivery ID derivation.
	TargetRef string

	// TargetAddressEnc carries the KMS-encrypted email address for
	// billing-contact address deliveries only (recipient_kind='address',
	// §8.7). Nil for all other channels and recipient kinds.
	TargetAddressEnc []byte

	// CredentialLinkHash is the SHA-256 of the credential link (reactivation
	// link or export link) stored as an audit trail per HLD §9.2. Nil when no
	// credential link applies to the channel.
	CredentialLinkHash []byte
}
