package port

import (
	"context"
	"time"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/google/uuid"
)

// DeliveryRepository is the write-side port for the notification_deliveries
// table. All methods must only be called inside a RunInTx closure (ATOMIC-1).
// All inserts use ON CONFLICT DO NOTHING so replays are idempotent (IDEMP-2).
type DeliveryRepository interface {
	// InsertBatch inserts one delivery row per element of deliveries. Each row
	// uses ON CONFLICT (id, notification_created_at) DO NOTHING (IDEMP-2), so
	// replaying the same event produces the same delivery IDs without error.
	// Held deliveries (status=held, hold_until set) are included in the batch —
	// no dispatch outbox row must be enqueued for them (HOLD-1).
	InsertBatch(ctx context.Context, deliveries []*domain.Delivery) error

	// CancelHeldForUser sets status='cancelled' on notification_deliveries rows
	// that satisfy all of:
	//   - tenant_id = tenantID
	//   - user_id = userID (via notifications join)
	//   - status = 'held'
	//   - collapse_key on the parent notification = collapseKey
	// Called inside the MembershipRevoked WriteTx to cancel held
	// access.role_revoked / access.department_revoked delivery rows that arrived
	// before MembershipRevoked on the same user (HOLD-1 extension, §8.2.1).
	CancelHeldForUser(ctx context.Context, tenantID, userID uuid.UUID, collapseKey string) error

	// MarkNotificationArchived sets read_at = now() and archived_at = now() on
	// the inbox notification row identified by (notificationID, createdAt).
	// Used for inbox:false catalog types (access.removed_from_tenant,
	// security.email_changed, tenant.export_ready — HLD §6.1) and for the sibling
	// inbox rows whose deliveries are cancelled in CancelHeldForUser (§8.2.1).
	// createdAt is required because notifications is partitioned by created_at.
	MarkNotificationArchived(ctx context.Context, notificationID uuid.UUID, createdAt time.Time) error
}
