package domain

import (
	"time"

	"github.com/google/uuid"
)

// Channel identifies the delivery channel for a notification.
type Channel string

const (
	ChannelInApp Channel = "in_app"
	ChannelEmail Channel = "email"
	ChannelPush  Channel = "push"
	ChannelSlack Channel = "slack"
	ChannelTeams Channel = "teams"
)

// DeliveryStatus mirrors the delivery_status database enum.
type DeliveryStatus string

const (
	StatusPending    DeliveryStatus = "pending"
	StatusHeld       DeliveryStatus = "held"
	StatusSent       DeliveryStatus = "sent"
	StatusDelivered  DeliveryStatus = "delivered"
	StatusFailed     DeliveryStatus = "failed"
	StatusSuppressed DeliveryStatus = "suppressed"
	StatusCancelled  DeliveryStatus = "cancelled"
)

// RecipientKind distinguishes a named user recipient from a bare address
// recipient (billing contact — email-only, no inbox row). (HLD §9.2)
type RecipientKind string

const (
	RecipientKindUser    RecipientKind = "user"
	RecipientKindAddress RecipientKind = "address"
)

// Delivery is one external-channel delivery attempt for a Notification.
// ID is deterministic (IDEMP-2) so replays are safe.
type Delivery struct {
	ID                    uuid.UUID
	NotificationID        uuid.UUID
	NotificationCreatedAt time.Time
	Channel               Channel
	TargetRef             string // push device token / email / slack user id / teams user id
	TargetAddressEnc      []byte // KMS-encrypted; set only for billing-contact address deliveries
	Status                DeliveryStatus
	HoldUntil             *time.Time // cascade hold expiry (HOLD-1); nil when not held
	RecipientKind         RecipientKind
	CredentialLinkHash    []byte // SHA-256 of the credential link — audit trail per HLD §9.2
}

// NewDeliveryID derives a deterministic UUIDv5 from the notification, channel,
// and target so that replaying the same delivery write produces the same
// primary key and ON CONFLICT DO NOTHING makes the insert idempotent. (IDEMP-2)
func NewDeliveryID(notificationID uuid.UUID, channel Channel, targetRef string) uuid.UUID {
	// IDEMP-2
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte(notificationID.String()+"|"+string(channel)+"|"+targetRef))
}
