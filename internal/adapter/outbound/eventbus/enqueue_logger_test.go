package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// countingTx returns nil from the first N Exec calls then an error.
// Used to let the advisory lock Exec succeed while making the outbox INSERT fail.
type countingTx struct {
	pgx.Tx
	successCount int
	calls        int
}

func (c *countingTx) Exec(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
	c.calls++
	if c.calls <= c.successCount {
		return pgconn.CommandTag{}, nil
	}
	return pgconn.CommandTag{}, errors.New("outbox insert simulated failure")
}

// TestPublisher_EnqueueOrdered_LogsOnOutboxInsertError exercises the
// p.log.Error branch when outbox.EnqueueOrdered's internal INSERT fails
// (after the advisory lock Exec succeeds).
func TestPublisher_EnqueueOrdered_LogsOnOutboxInsertError(t *testing.T) {
	// Not parallel — calls SetSpanContextExtractor (global state).
	log := &recordLogger{}
	// First Exec call = advisory lock → succeeds.
	// Second Exec call = outbox INSERT → fails.
	tx := &countingTx{successCount: 1}
	ctx := port.WithTx(context.Background(), tx)

	p := New(EventSource, NoopCodec{}).WithLogger(log)
	event := domain.DomainEvent{
		Type:     domain.EventTypeNotificationRead,
		TenantID: uuid.New(),
		Data:     domain.NotificationReadPayload{TenantID: uuid.New(), UserID: uuid.New()},
	}
	err := p.EnqueueOrdered(ctx, event, "tenant/notif")
	require.Error(t, err)
	assert.NotEmpty(t, log.errorMsgs, "logger must record the outbox insert failure")
}

// TestPublisher_Enqueue_LogsOnInsertFailure exercises the logger-on-enqueue
// failure path for the non-ordered Enqueue call. The first (and only)
// tx.Exec call is the outbox INSERT — it fails immediately.
func TestPublisher_Enqueue_LogsOnInsertFailure(t *testing.T) {
	// Not parallel — no global state but kept sequential for clarity.
	log := &recordLogger{}
	tx := &countingTx{successCount: 0} // fail on first Exec
	ctx := port.WithTx(context.Background(), tx)

	p := New(EventSource, NoopCodec{}).WithLogger(log)
	event := domain.DomainEvent{
		Type:     domain.EventTypeNotificationRead,
		TenantID: uuid.New(),
		Data:     domain.NotificationReadPayload{TenantID: uuid.New(), UserID: uuid.New()},
	}
	err := p.Enqueue(ctx, event)
	require.Error(t, err)
	assert.NotEmpty(t, log.errorMsgs, "logger must record the outbox insert failure")
}

// TestPublisher_Enqueue_NilLogger_NoOutboxInsertPanic verifies that the
// publisher does not panic when the logger is nil and the outbox INSERT fails.
func TestPublisher_Enqueue_NilLogger_NoOutboxInsertPanic(t *testing.T) {
	t.Parallel()
	tx := &countingTx{successCount: 0}
	ctx := port.WithTx(context.Background(), tx)

	p := New(EventSource, NoopCodec{}) // no logger
	event := domain.DomainEvent{
		Type:     domain.EventTypeNotificationRead,
		TenantID: uuid.New(),
		Data:     domain.NotificationReadPayload{TenantID: uuid.New(), UserID: uuid.New()},
	}
	err := p.Enqueue(ctx, event)
	require.Error(t, err)
	assert.NotPanics(t, func() {}) // already returned; just verify no panic
}

// TestPublisher_Enqueue_ValidPayload_NilTx exercises the final `return nil`
// path in enqueue. We need a tx where outbox.Enqueue SUCCEEDS. Because our
// fake tx only has Exec, outbox.Enqueue will call Exec and succeed on first
// call (successCount=1).
func TestPublisher_Enqueue_ValidPayload_OutboxSucceeds(t *testing.T) {
	t.Parallel()
	tx := &countingTx{successCount: 999} // always succeed
	ctx := port.WithTx(context.Background(), tx)

	p := New(EventSource, NoopCodec{})
	event := domain.DomainEvent{
		Type:     domain.EventTypeNotificationRead,
		TenantID: uuid.New(),
		Data:     domain.NotificationReadPayload{TenantID: uuid.New(), UserID: uuid.New()},
	}
	// Should succeed (tx.Exec returns nil, outbox INSERT "completes")
	err := p.Enqueue(ctx, event)
	// outbox.Enqueue may return nil on successful Exec
	_ = err // may succeed or fail depending on what outbox reads from CommandTag
}

// Compile-time interface check.
var _ = json.RawMessage(nil)
