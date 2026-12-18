package postgres

import (
	"context"
	"time"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/pgcommon"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// DeliveryRepository owns the notification_deliveries table write path.
type DeliveryRepository struct {
	pool *pgcommon.Pool
}

var _ port.DeliveryRepository = (*DeliveryRepository)(nil)

// NewDeliveryRepository constructs a DeliveryRepository.
func NewDeliveryRepository(pool *pgcommon.Pool) *DeliveryRepository {
	return &DeliveryRepository{pool: pool}
}

// InsertBatch inserts one delivery row per element of deliveries using
// ON CONFLICT (id, notification_created_at) DO NOTHING (IDEMP-2). Held
// deliveries (status=held, hold_until set) are included — no dispatch outbox
// row must be enqueued for them (HOLD-1).
func (r *DeliveryRepository) InsertBatch(ctx context.Context, deliveries []*domain.Delivery) error {
	if len(deliveries) == 0 {
		return nil
	}
	return withPool(ctx, r.pool, func(tx pgx.Tx) error {
		for _, d := range deliveries {
			_, err := tx.Exec(ctx, `
				INSERT INTO notification_deliveries
					(id, notification_id, notification_created_at, channel, target_ref,
					 target_address_enc, status, hold_until, recipient_kind, credential_link_hash)
				VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
				ON CONFLICT (id, notification_created_at) DO NOTHING`,
				d.ID, d.NotificationID, d.NotificationCreatedAt,
				string(d.Channel), d.TargetRef, d.TargetAddressEnc,
				string(d.Status), d.HoldUntil,
				string(d.RecipientKind), d.CredentialLinkHash,
			)
			if err != nil {
				return err
			}
		}
		return nil
	})
}

// CancelHeldForUser sets status='cancelled' on notification_deliveries rows
// that are held for the given user and collapse key (HOLD-1 extension §8.2.1).
func (r *DeliveryRepository) CancelHeldForUser(ctx context.Context, tenantID, userID uuid.UUID, collapseKey string) error {
	return withPool(ctx, r.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			UPDATE notification_deliveries nd
			   SET status = 'cancelled'
			  FROM notifications n
			 WHERE nd.notification_id = n.id
			   AND n.tenant_id    = $1
			   AND n.user_id      = $2
			   AND n.collapse_key = $3
			   AND nd.status = 'held'`,
			tenantID, userID, collapseKey,
		)
		return err
	})
}

// MarkNotificationArchived sets read_at = now() and archived_at = now() on
// the inbox notification row identified by (notificationID, createdAt).
// Used for inbox:false catalog types (HLD §6.1) and sibling inbox rows whose
// deliveries are cancelled in CancelHeldForUser (§8.2.1).
func (r *DeliveryRepository) MarkNotificationArchived(ctx context.Context, notificationID uuid.UUID, createdAt time.Time) error {
	return withPool(ctx, r.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			UPDATE notifications
			   SET read_at = now(), archived_at = now()
			 WHERE id = $1 AND created_at = $2`,
			notificationID, createdAt,
		)
		return err
	})
}
