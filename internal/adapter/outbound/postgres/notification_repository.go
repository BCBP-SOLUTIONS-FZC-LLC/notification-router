package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/pgcommon"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// NotificationRepository owns the notifications table write path.
type NotificationRepository struct {
	pool *pgcommon.Pool
}

var _ port.NotificationRepository = (*NotificationRepository)(nil)

// NewNotificationRepository constructs a NotificationRepository.
func NewNotificationRepository(pool *pgcommon.Pool) *NotificationRepository {
	return &NotificationRepository{pool: pool}
}

const notifCols = `id, tenant_id, user_id, type_code, urgency, collapse_key, collapse_count, title, deep_link, source_event_id, created_at, read_at, archived_at`

func scanNotification(row pgx.Row) (*domain.Notification, error) {
	var n domain.Notification
	var urgency, collapseKey string
	var deepLink string
	if err := row.Scan(
		&n.ID, &n.TenantID, &n.UserID, &n.TypeCode, &urgency,
		&collapseKey, &n.CollapseCount, &n.Title, &deepLink,
		&n.SourceEventID, &n.CreatedAt, &n.ReadAt, &n.ArchivedAt,
	); err != nil {
		return nil, err
	}
	n.Urgency = domain.Urgency(urgency)
	n.CollapseKey = collapseKey
	n.DeepLink = deepLink
	return &n, nil
}

// InsertOrCollapse inserts the notification row (IDEMP-1 ON CONFLICT DO
// NOTHING on the deterministic (id, created_at) primary key). If a matching
// unread collapse candidate exists within the collapse window (COLLAPSE-1),
// the method increments collapse_count on that row instead of inserting a new
// one. Returns (true, nil) when a new row was inserted, (false, nil) when
// collapsed, and (false, err) on any database error.
func (r *NotificationRepository) InsertOrCollapse(ctx context.Context, n *domain.Notification) (bool, error) {
	var inserted bool
	err := withPool(ctx, r.pool, func(tx pgx.Tx) error {
		if n.CollapseKey != "" {
			// COLLAPSE-1: check for unread candidate within window first. The
			// caller must have already called FindForCollapse with FOR UPDATE
			// to hold the row lock (COLLAPSE-2).
			row := tx.QueryRow(ctx, `
				UPDATE notifications
				   SET collapse_count = collapse_count + 1
				 WHERE tenant_id = $1
				   AND user_id   = $2
				   AND collapse_key = $3
				   AND read_at IS NULL
				   AND created_at >= now() - $4::interval
				   AND archived_at IS NULL
				 RETURNING `+notifCols,
				n.TenantID, n.UserID, n.CollapseKey,
				pgcommon.Interval(n.CollapseKey),
			)
			collapsed, err := scanNotification(row)
			if err == nil {
				_ = collapsed
				inserted = false
				return nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
		}
		// IDEMP-1: deterministic ID; ON CONFLICT DO NOTHING makes replay safe.
		row := tx.QueryRow(ctx, `
			INSERT INTO notifications
				(id, tenant_id, user_id, type_code, urgency, collapse_key, collapse_count,
				 title, deep_link, source_event_id, created_at, read_at, archived_at)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
			ON CONFLICT (id, created_at) DO NOTHING
			RETURNING `+notifCols,
			n.ID, n.TenantID, n.UserID, n.TypeCode, string(n.Urgency),
			n.CollapseKey, n.CollapseCount, n.Title, n.DeepLink,
			n.SourceEventID, n.CreatedAt, n.ReadAt, n.ArchivedAt,
		)
		if _, err := scanNotification(row); err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				// ON CONFLICT — idempotent replay.
				inserted = false
				return nil
			}
			return err
		}
		inserted = true
		return nil
	})
	return inserted, err
}

// FindForCollapse queries the notifications table for an unread notification
// matching the given collapse key within the specified window, locking the
// row with SELECT … FOR UPDATE to prevent a concurrent insert from producing
// a duplicate (COLLAPSE-2).
func (r *NotificationRepository) FindForCollapse(ctx context.Context, tenantID, userID uuid.UUID, collapseKey string, window time.Duration) (*domain.Notification, error) {
	var out *domain.Notification
	err := withPool(ctx, r.pool, func(tx pgx.Tx) error {
		row := tx.QueryRow(ctx, `
			SELECT `+notifCols+`
			  FROM notifications
			 WHERE tenant_id    = $1
			   AND user_id      = $2
			   AND collapse_key = $3
			   AND read_at IS NULL
			   AND archived_at IS NULL
			   AND created_at >= now() - $4 * interval '1 second'
			 ORDER BY created_at DESC
			 LIMIT 1
			 FOR UPDATE`,
			tenantID, userID, collapseKey, window.Seconds(),
		)
		n, err := scanNotification(row)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			}
			return err
		}
		out = n
		return nil
	})
	return out, err
}
