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
// All writes go through withPool so they join the caller's pgcommon-managed
// transaction (RLS-6, ATOMIC-1). The app role holds INSERT on notifications
// and SELECT on it only via RLS-scoped reads.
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
	var urgency, collapseKey, deepLink string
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

// InsertOrCollapse inserts the notification row (IDEMP-1 — deterministic
// (id, created_at) PK, ON CONFLICT DO NOTHING makes replay safe). When
// n.CollapseKey is non-empty, it first attempts to increment collapse_count
// on the existing unread row that the caller locked with FindForCollapse
// (COLLAPSE-1, COLLAPSE-2). If no locked candidate exists it falls through
// to the INSERT.
//
// The caller MUST call FindForCollapse with FOR UPDATE before calling
// InsertOrCollapse when n.CollapseKey != "". The SELECT … FOR UPDATE
// serialises concurrent inserts with the same collapse key (COLLAPSE-2).
func (r *NotificationRepository) InsertOrCollapse(ctx context.Context, n *domain.Notification) (bool, error) {
	var inserted bool
	err := withPool(ctx, r.pool, func(tx pgx.Tx) error {
		if n.CollapseKey != "" {
			// COLLAPSE-1: try to collapse into the existing unread row that the
			// service locked via FindForCollapse. No window check is needed here
			// because FindForCollapse's FOR UPDATE already identified and locked
			// the right row; a concurrent INSERT with the same collapse_key would
			// block until the FOR UPDATE transaction commits.
			row := tx.QueryRow(ctx, `
				UPDATE notifications
				   SET collapse_count = collapse_count + 1
				 WHERE tenant_id    = $1
				   AND user_id      = $2
				   AND collapse_key = $3
				   AND read_at IS NULL
				   AND archived_at IS NULL
				 RETURNING `+notifCols,
				n.TenantID, n.UserID, n.CollapseKey,
			)
			if _, err := scanNotification(row); err == nil {
				inserted = false
				return nil // collapsed
			} else if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			// 0 rows updated — no existing unread candidate; fall through to INSERT.
		}

		// IDEMP-1: deterministic notification ID; ON CONFLICT DO NOTHING makes
		// replaying the same event for the same recipient a no-op.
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
				// ON CONFLICT — idempotent replay of an event we already processed.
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

// FindForCollapse queries notifications for an unread row matching the given
// collapse key within window, locking it with SELECT … FOR UPDATE to serialise
// concurrent inserts (COLLAPSE-2). Returns (nil, nil) when no candidate exists.
//
// Must be called in the same transaction as InsertOrCollapse; use withPool
// only inside a RunInTx closure so the FOR UPDATE lock is held for the
// duration of the transaction.
func (r *NotificationRepository) FindForCollapse(ctx context.Context, tenantID, userID uuid.UUID, collapseKey string, window time.Duration) (*domain.Notification, error) {
	var out *domain.Notification
	err := withPool(ctx, r.pool, func(tx pgx.Tx) error {
		// $4 is the window in seconds; multiplied by an interval '1 second'
		// avoids passing a pgtype.Interval and keeps the SQL portable.
		row := tx.QueryRow(ctx, `
			SELECT `+notifCols+`
			  FROM notifications
			 WHERE tenant_id    = $1
			   AND user_id      = $2
			   AND collapse_key = $3
			   AND read_at IS NULL
			   AND archived_at IS NULL
			   AND created_at >= now() - ($4 * interval '1 second')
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
