package port

import (
	"context"
	"time"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/google/uuid"
)

// NotificationRepository is the write-side port for the notifications table.
// The concrete implementation lives in adapter/outbound/postgres and must only
// be called inside a RunInTx closure (ATOMIC-1). Both methods are written with
// ON CONFLICT DO NOTHING so replays are idempotent (IDEMP-1).
type NotificationRepository interface {
	// InsertOrCollapse inserts the notification row (IDEMP-1 ON CONFLICT DO
	// NOTHING on the deterministic (id, created_at) primary key). If a matching
	// unread collapse candidate exists within the collapse window (COLLAPSE-1),
	// the method increments collapse_count on that row instead of inserting a new
	// one. Returns (true, nil) when a new row was inserted, (false, nil) when the
	// event was collapsed into an existing row, and (false, err) on any database
	// error. The caller is responsible for holding the FOR UPDATE lock on the
	// collapse candidate before calling (COLLAPSE-2 — see FindForCollapse).
	InsertOrCollapse(ctx context.Context, n *domain.Notification) (inserted bool, err error)

	// FindForCollapse queries the notifications table for an unread notification
	// matching the given collapse key within the specified window, locking the
	// row with SELECT … FOR UPDATE to prevent a concurrent insert from producing
	// a duplicate (COLLAPSE-2). Returns nil, nil when no candidate exists.
	FindForCollapse(ctx context.Context, tenantID, userID uuid.UUID, collapseKey string, window time.Duration) (*domain.Notification, error)
}
