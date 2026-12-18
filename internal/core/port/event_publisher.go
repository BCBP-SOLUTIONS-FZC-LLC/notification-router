package port

import (
	"context"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
)

// EventPublisher enqueues outbound domain events into the transactional outbox
// (outbox_events table). Every call must occur inside a RunInTx closure so the
// outbox insert shares the same transaction as the notification and delivery
// writes (ATOMIC-1). The concrete implementation in
// adapter/outbound/eventbus/publisher.go reads the active pgx.Tx from context
// via port.TxFromContext — callers never pass a transaction directly.
//
// Only this service runs the outbox runner in the Notification domain
// (OUTBOX-1). notification-api and notification-jobs write outbox rows via
// their own EventPublisher but have no runner.
type EventPublisher interface {
	// Enqueue adds an outbox event without an ordering guarantee. Used for
	// NotificationCreated events where per-notification ordering is enforced by
	// EnqueueOrdered (OUTBOX-2) and cross-notification ordering is not required.
	//
	// In practice, NotificationCreated is enqueued via EnqueueOrdered to satisfy
	// EVENT-2 (NotificationCreated before any DeliveryRequested for the same
	// notification_id). Enqueue is retained for future event types that do not
	// need ordering (e.g. NotificationRead published by notification-api).
	Enqueue(ctx context.Context, event domain.DomainEvent) error

	// EnqueueOrdered adds an outbox event and sets its ordering key to orderKey.
	// The outbox runner publishes rows with the same orderKey in insertion order,
	// guaranteeing that NotificationCreated is relayed before any
	// <Channel>DeliveryRequested for the same notification (OUTBOX-2, EVENT-2).
	// orderKey must be set to "tenant_id/notification_id" (§9.5).
	EnqueueOrdered(ctx context.Context, event domain.DomainEvent, orderKey string) error
}
