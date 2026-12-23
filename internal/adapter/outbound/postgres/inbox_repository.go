package postgres

import (
	"context"
	"encoding/json"
	"sync"
	"time"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/inbox"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/pgcommon"
)

// InboxRepository implements port.Inbox and port.InboxPruner backed by
// platform-events/v2 pkg/inbox and the processed_events table.
//
// ProcessOnce is the transaction owner: inbox.Store.Process opens a
// pgcommon-managed transaction through the pool, inserts the idempotency
// claim as the first write, and runs the caller's fn inside that transaction.
// All repository calls and EventPublisher.EnqueueOrdered inside fn join the
// transaction through port.TxFromContext, so the claim, the
// notification/delivery inserts, and the outbox insert all commit atomically
// (DEDUP-1, ATOMIC-1). No second connection is opened.
//
// All nine SQS queues share one InboxRepository using the single consumer
// label "notification-router" (consistent with processed_events semantics:
// dedup is per (event_id, consumer), not per queue).
//
// Prune is the only method that is NOT a transaction owner — it is a batch
// maintenance operation that runs outside any event-processing transaction.
type InboxRepository struct {
	pool   *pgcommon.Pool
	events port.EventPublisher // injected into fn's ctx via port.WithEventPublisher
	mu     sync.Mutex
	stores map[string]*inbox.Store
}

var _ port.Inbox = (*InboxRepository)(nil)
var _ port.InboxPruner = (*InboxRepository)(nil)

// NewInboxRepository constructs an InboxRepository. evtPub is bound into
// fn's txCtx (via port.WithEventPublisher) exactly as TxRunner does, so
// ProcessOnce callers can call port.EventPublisherFromContext(txCtx) to
// enqueue outbox events atomically within the same transaction (ATOMIC-1).
// Pass nil for evtPub during bootstrap paths where no outbox writes occur.
func NewInboxRepository(pool *pgcommon.Pool, evtPub port.EventPublisher) *InboxRepository {
	return &InboxRepository{pool: pool, events: evtPub, stores: make(map[string]*inbox.Store)}
}

// ProcessOnce implements port.Inbox via platform-events' inbox.Store.Process.
// On first delivery fn runs inside the inbox's transaction and duplicate=false
// is returned. On redelivery fn is not called and duplicate=true is returned.
//
// The callback pattern matches iam-org-membership's InboxRepository.ProcessOnce
// exactly: inbox.Store.Process opens the transaction, the callback stores the
// tx with port.WithTx and the publisher with port.WithEventPublisher so fn's
// inner repository calls join the same connection.
func (r *InboxRepository) ProcessOnce(ctx context.Context, consumer, eventID, eventType string, fn func(txCtx context.Context) error) (bool, error) {
	store, err := r.getStore(consumer)
	if err != nil {
		return false, err
	}
	env := events.Envelope[json.RawMessage]{ID: eventID, Type: eventType}
	ran := false
	err = store.Process(ctx, env, func(ctx context.Context, tx pgcommon.Tx) error {
		ran = true
		txCtx := port.WithTx(ctx, tx)
		if r.events != nil {
			txCtx = port.WithEventPublisher(txCtx, r.events)
		}
		return fn(txCtx)
	})
	if err != nil {
		return false, wrapConnErr(err)
	}
	return !ran, nil // !ran == duplicate: fn was not called because the event was already processed
}

// Prune removes processed_events rows older than retention for consumer, in
// batches of batch rows, using platform-events' own batch-loop implementation.
func (r *InboxRepository) Prune(ctx context.Context, consumer string, retention time.Duration, batch int) (int64, error) {
	store, err := r.getStore(consumer)
	if err != nil {
		return 0, err
	}
	n, err := store.Prune(ctx, retention, batch)
	return n, wrapConnErr(err)
}

func (r *InboxRepository) getStore(consumer string) (*inbox.Store, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if s, ok := r.stores[consumer]; ok {
		return s, nil
	}
	s, err := inbox.NewStore(r.pool, consumer)
	if err != nil {
		return nil, err
	}
	r.stores[consumer] = s
	return s, nil
}
