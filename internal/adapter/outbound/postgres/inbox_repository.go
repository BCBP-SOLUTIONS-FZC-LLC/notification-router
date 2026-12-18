package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/inbox"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/pgcommon"
)

// InboxRepository implements port.Inbox and port.InboxPruner backed by the
// processed_events table. All nine SQS consumers share one InboxRepository
// (single "notification-router" consumer label in processed_events).
//
// Process uses the pgcommon-managed tx already in context (from TxRunner)
// so the idempotency claim and all notification/delivery writes commit in a
// single atomic transaction (DEDUP-1, ATOMIC-1). It never opens a second
// connection to the database for the claim.
//
// Prune uses platform-events' inbox.NewStore for maintenance batching —
// pruning is an administrative operation and does not need to share a
// transaction.
type InboxRepository struct {
	pool        *pgcommon.Pool
	pruneStores map[string]*inbox.Store
}

var _ port.Inbox = (*InboxRepository)(nil)
var _ port.InboxPruner = (*InboxRepository)(nil)

// NewInboxRepository constructs an InboxRepository.
func NewInboxRepository(pool *pgcommon.Pool) *InboxRepository {
	return &InboxRepository{pool: pool, pruneStores: map[string]*inbox.Store{}}
}

// Process claims eventID for consumer as the first write in the caller's
// RunInTx closure (DEDUP-1). Returns claimed=true on first delivery,
// claimed=false when processed_events already contains the (event_id, consumer)
// pair (SQS redelivery or concurrent duplicate).
//
// Must be called with a context that carries a pgcommon-managed tx (i.e.
// inside TxRunner.RunInTx). The claim INSERT uses the same connection and
// transaction as all subsequent notification/delivery writes so a crash
// between the claim and the commit does not leave a phantom "processed" record
// that would suppress the next redelivery.
func (r *InboxRepository) Process(ctx context.Context, eventID, consumer string) (bool, error) {
	tx, ok := port.TxFromContext(ctx)
	if !ok {
		return false, errors.New("inbox.Process must be called inside a TxRunner.RunInTx closure (DEDUP-1)")
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO processed_events (event_id, consumer, processed_at)
		VALUES ($1, $2, now())
		ON CONFLICT (event_id, consumer) DO NOTHING`,
		eventID, consumer,
	)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// Prune removes processed_events rows for consumer that are older than
// retention, in batches of batch rows. Uses platform-events' inbox.Store so
// the deletion is handled by the library's own batch-loop implementation.
// Returns the total rows deleted. Callers should loop until count is zero.
func (r *InboxRepository) Prune(ctx context.Context, consumer string, retention time.Duration, batch int) (int64, error) {
	store, err := r.pruneStore(consumer)
	if err != nil {
		return 0, err
	}
	n, err := store.Prune(ctx, retention, batch)
	return n, wrapConnErr(err)
}

func (r *InboxRepository) pruneStore(consumer string) (*inbox.Store, error) {
	if s, ok := r.pruneStores[consumer]; ok {
		return s, nil
	}
	s, err := inbox.NewStore(r.pool, consumer)
	if err != nil {
		return nil, err
	}
	r.pruneStores[consumer] = s
	return s, nil
}

// processed_events schema (owned by platform-events/v2, applied by
// notification-common's migration hook):
//
//	CREATE TABLE processed_events (
//	  event_id      text        NOT NULL,
//	  consumer      text        NOT NULL,
//	  processed_at  timestamptz NOT NULL DEFAULT now(),
//	  PRIMARY KEY   (event_id, consumer)
//	);
//
// The PRIMARY KEY on (event_id, consumer) is the DEDUP-1 enforcement
// mechanism: two concurrent claims race to INSERT the same pair; the loser
// blocks until the winner commits, then observes a conflict and returns
// claimed=false (SQS message is acked without processing).
