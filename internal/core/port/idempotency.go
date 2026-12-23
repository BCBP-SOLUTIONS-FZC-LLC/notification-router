package port

import (
	"context"
	"time"
)

// Inbox is the exactly-once consumer port backed by platform-events/v2
// pkg/inbox and the processed_events table (DEDUP-1).
//
// ProcessOnce is the transaction owner: it opens a pgcommon-managed
// transaction through the pool, inserts the idempotency claim as the first
// write, and runs fn inside that same transaction. All repository calls and
// EventPublisher.EnqueueOrdered inside fn join the transaction through
// port.TxFromContext, so the claim, the notification/delivery inserts, and
// the outbox insert all commit atomically (DEDUP-1, ATOMIC-1).
//
// Two concurrent SQS deliveries of the same message race to INSERT the
// (event_id, consumer) row; the loser blocks on the unique-index lock and,
// once the winner commits, observes a conflict and returns duplicate=true —
// fn is not called a second time.
//
// All nine intake queues share one InboxRepository instance keyed on the
// consumer name "notification-router".
type Inbox interface {
	// ProcessOnce claims eventID for consumer. On first delivery, fn is called
	// inside the inbox's transaction and (false, nil) is returned. On a
	// redelivery (processed_events already contains the pair), fn is not called
	// and (true, nil) is returned. Any database error returns (false, err).
	//
	// fn receives a txCtx that carries:
	//   - the active pgx.Tx via port.TxFromContext (for repository helpers)
	//   - the EventPublisher via port.EventPublisherFromContext (for outbox inserts)
	//
	// consumer is the queue label — "notification-router" for all nine queues.
	// eventType is used by platform-events for per-type dedup metrics.
	ProcessOnce(ctx context.Context, consumer, eventID, eventType string, fn func(txCtx context.Context) error) (duplicate bool, err error)
}

// InboxPruner deletes processed_events rows older than retention for a given
// consumer, in batches of batch rows. Called by the notification-jobs prune
// CronJob — not by this service binary (OUTBOX-1 scope). Defined here so the
// same port package is usable by jobs without duplicating the interface.
type InboxPruner interface {
	// Prune removes stale processed_events rows for consumer that are older
	// than retention. It deletes in batches of batch rows and returns the total
	// number of rows deleted. Callers should loop until the returned count is
	// zero or an error is returned.
	Prune(ctx context.Context, consumer string, retention time.Duration, batch int) (int64, error)
}
