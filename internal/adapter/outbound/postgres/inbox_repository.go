package postgres

import (
	"context"
	"time"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/inbox"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/pgcommon"
)

// InboxRepository implements port.Inbox and port.InboxPruner backed by the
// processed_events table from platform-events/v2 pkg/inbox. All nine SQS
// consumers share one InboxRepository keyed on the consumer name
// "notification-router". The idempotency claim (Process) must be the first
// write inside a RunInTx closure (DEDUP-1).
type InboxRepository struct {
	inbox inbox.Inbox
}

var _ port.Inbox = (*InboxRepository)(nil)
var _ port.InboxPruner = (*InboxRepository)(nil)

// NewInboxRepository constructs an InboxRepository backed by the given pool.
func NewInboxRepository(pool *pgcommon.Pool) *InboxRepository {
	return &InboxRepository{inbox: inbox.New(pool)}
}

// Process attempts to claim the event for the given consumer as the first
// DB write in the caller's RunInTx closure (DEDUP-1). Returns claimed=true
// on first delivery, claimed=false on a duplicate.
func (r *InboxRepository) Process(ctx context.Context, eventID, consumer string) (bool, error) {
	return r.inbox.Claim(ctx, consumer, eventID)
}

// Prune removes stale processed_events rows for consumer older than
// retention, in batches of batch rows. Returns the total rows deleted.
func (r *InboxRepository) Prune(ctx context.Context, consumer string, retention time.Duration, batch int) (int64, error) {
	return r.inbox.Prune(ctx, consumer, retention, batch)
}
