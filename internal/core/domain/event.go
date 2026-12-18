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
