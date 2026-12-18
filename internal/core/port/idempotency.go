package port

import (
	"context"
	"time"
)

// Inbox is the exactly-once consumer port backed by the processed_events table
// (DEDUP-1). The concrete implementation wraps platform-events/v2 pkg/inbox
// and is shared by all nine SQS consumers via a single InboxRepository
// instance keyed on the consumer name "notification-router".
//
// The idempotency claim is the first write in every processing transaction:
// two concurrent deliveries of the same SQS message race to INSERT the
// (event_id, consumer) row; the loser blocks on the row lock and observes a
// duplicate on retry, so the projection is never applied twice (DEDUP-1).
type Inbox interface {
	// Process attempts to claim the event for the given consumer. If the claim
	// succeeds (first delivery), claimed is true and the event should be
	// processed. If the event was already processed (duplicate SQS delivery),
	// claimed is false and the caller must ack without processing.
	//
	// The claim INSERT must be the first statement in the RunInTx closure so
	// that a concurrent delivery blocks on the same row lock rather than
	// passing a pre-check and proceeding in parallel (DEDUP-1).
	//
	// eventID must be the CloudEvents id field from the envelope (a UUID
	// string). consumer identifies the logical consumer; "notification-router"
	// is used for all nine intake queues in this service.
	Process(ctx context.Context, eventID, consumer string) (claimed bool, err error)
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
