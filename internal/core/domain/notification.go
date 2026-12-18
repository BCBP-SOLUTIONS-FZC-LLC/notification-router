package domain

import (
	"time"

	"github.com/google/uuid"
)

// Notification is the in-app inbox entry written once per recipient per domain
// event. ID is deterministic (IDEMP-1) so replays are safe.
type Notification struct {
	ID            uuid.UUID
	TenantID      uuid.UUID
	UserID        uuid.UUID
	TypeCode      string
	Urgency       Urgency
	CollapseKey   string // empty when no collapse rule applies
	CollapseCount int
	Title         string
	DeepLink      string
	SourceEventID uuid.UUID
	CreatedAt     time.Time // set to the CloudEvents `time` of the source event, not now()
	ReadAt        *time.Time
	ArchivedAt    *time.Time
}

// NewNotificationID derives a deterministic UUIDv5 from the source event, the
// recipient, and the notification type so that replaying the same event for the
// same user produces the same primary key and ON CONFLICT DO NOTHING makes the
// write idempotent. (IDEMP-1)
func NewNotificationID(sourceEventID, userID uuid.UUID, typeCode string) uuid.UUID {
	// IDEMP-1
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte(sourceEventID.String()+"|"+userID.String()+"|"+typeCode))
}
