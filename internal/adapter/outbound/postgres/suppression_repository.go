package postgres

import (
	"context"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/pgcommon"
	"github.com/jackc/pgx/v5"
)

// SuppressionRepository implements port.SuppressionRepository against the
// email_suppressions table via the SECURITY DEFINER function
// email_suppression_find, so the notification_router role does not require
// a direct SELECT grant on the table.
type SuppressionRepository struct {
	pool *pgcommon.Pool
}

var _ port.SuppressionRepository = (*SuppressionRepository)(nil)

// NewSuppressionRepository constructs a SuppressionRepository.
func NewSuppressionRepository(pool *pgcommon.Pool) *SuppressionRepository {
	return &SuppressionRepository{pool: pool}
}

// IsSuppressed returns true when the given email address is present on the
// suppression list. A database error is returned as (false, err) — callers
// should treat an error as a non-suppression to avoid dropping legitimate
// email deliveries on transient errors.
func (r *SuppressionRepository) IsSuppressed(ctx context.Context, email string) (bool, error) {
	var suppressed bool
	err := withPool(ctx, r.pool, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx,
			`SELECT email_suppression_find($1)`, email,
		).Scan(&suppressed)
	})
	return suppressed, err
}
