//go:build integration

// Package postgres_test verifies the InboxRepository (port.Inbox / port.InboxPruner)
// against a real Postgres 16 container via testcontainers-go.
//
// DEDUP-1: the inbox claim (processed_events INSERT) is the first write inside
// every processing transaction. ProcessOnce guarantees exactly-once delivery by
// locking the (event_id, consumer) row; a concurrent second delivery blocks
// until the winner commits, then observes the conflict and returns
// duplicate=true without calling fn a second time.
package postgres_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/postgres"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// captureOutbox — fake port.EventPublisher for test isolation
// ---------------------------------------------------------------------------

// captureOutbox records every Enqueue / EnqueueOrdered call without
// performing any real outbox write. Tests inject it into NewInboxRepository
// so that fn can call port.EventPublisherFromContext(txCtx) without an error,
// and callers can assert on recorded calls when needed.
type captureOutbox struct {
	mu    sync.Mutex
	calls []capturedEnqueue
}

type capturedEnqueue struct {
	event    domain.DomainEvent
	orderKey string // empty for Enqueue, non-empty for EnqueueOrdered
}

func (c *captureOutbox) Enqueue(_ context.Context, evt domain.DomainEvent) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, capturedEnqueue{event: evt})
	return nil
}

func (c *captureOutbox) EnqueueOrdered(_ context.Context, evt domain.DomainEvent, orderKey string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls = append(c.calls, capturedEnqueue{event: evt, orderKey: orderKey})
	return nil
}

//nolint:unused // helper available for future inbox assertions
func (c *captureOutbox) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.calls)
}

var _ port.EventPublisher = (*captureOutbox)(nil)

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

// TestIDEMP_UUIDv5_ReplayNoopOnConflict verifies DEDUP-1:
//
//   - First ProcessOnce call with event1: fn runs, duplicate=false.
//   - Second ProcessOnce call with same event1: fn NOT run, duplicate=true.
//   - processed_events has exactly 1 row for (event1, "notification-router").
func TestIDEMP_UUIDv5_ReplayNoopOnConflict(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)
	pub := &captureOutbox{}
	repo := postgres.NewInboxRepository(appPool, pub)

	eventID := uuid.New().String()
	consumer := "notification-router"
	eventType := "iam.auth.events/PasswordReset"

	// First delivery — fn must run, duplicate must be false.
	fnRuns := 0
	dup, err := repo.ProcessOnce(ctx, consumer, eventID, eventType, func(_ context.Context) error {
		fnRuns++
		return nil
	})
	require.NoError(t, err, "first ProcessOnce must not error")
	assert.False(t, dup, "first delivery must not be a duplicate")
	assert.Equal(t, 1, fnRuns, "fn must have run exactly once on first delivery")

	// Second delivery — fn must NOT run, duplicate must be true.
	dup, err = repo.ProcessOnce(ctx, consumer, eventID, eventType, func(_ context.Context) error {
		fnRuns++
		return nil
	})
	require.NoError(t, err, "second ProcessOnce must not error")
	assert.True(t, dup, "second delivery of same event must be a duplicate")
	assert.Equal(t, 1, fnRuns, "fn must NOT have run again on replay (DEDUP-1)")

	// Assert exactly 1 row in processed_events for (eventID, consumer).
	var rowCount int
	err = rawPool.QueryRow(ctx,
		`SELECT COUNT(*) FROM processed_events WHERE event_id = $1 AND consumer = $2`,
		eventID, consumer,
	).Scan(&rowCount)
	require.NoError(t, err, "count processed_events")
	assert.Equal(t, 1, rowCount, "processed_events must have exactly 1 row for (eventID, consumer)")
}

// TestIDEMP_DifferentConsumers verifies that the same event_id with different
// consumer labels produces two independent processed_events rows — dedup is
// per (event_id, consumer), not per event_id alone (DEDUP-1 scope).
func TestIDEMP_DifferentConsumers(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)
	pub := &captureOutbox{}
	repo := postgres.NewInboxRepository(appPool, pub)

	eventID := uuid.New().String()
	eventType := "iam.membership.events/UserProvisioned"
	consumerA := "notification-router"
	consumerB := "notification-router-jobs" // hypothetical second consumer label

	runsA, runsB := 0, 0

	// Consumer A claims the event.
	dupA, err := repo.ProcessOnce(ctx, consumerA, eventID, eventType, func(_ context.Context) error {
		runsA++
		return nil
	})
	require.NoError(t, err)
	assert.False(t, dupA, "consumer A: first delivery must not be a duplicate")
	assert.Equal(t, 1, runsA)

	// Consumer B claims the same event independently — must not be a duplicate.
	dupB, err := repo.ProcessOnce(ctx, consumerB, eventID, eventType, func(_ context.Context) error {
		runsB++
		return nil
	})
	require.NoError(t, err)
	assert.False(t, dupB, "consumer B: different consumer must not be a duplicate for same event_id")
	assert.Equal(t, 1, runsB)

	// Both rows must exist.
	var rowCount int
	err = rawPool.QueryRow(ctx,
		`SELECT COUNT(*) FROM processed_events WHERE event_id = $1`,
		eventID,
	).Scan(&rowCount)
	require.NoError(t, err)
	assert.Equal(t, 2, rowCount, "processed_events must have one row per consumer")
}

// TestIDEMP_ConcurrentRace verifies DEDUP-1 under concurrent delivery:
// two goroutines race to ProcessOnce the same event; exactly one fn invocation
// must win. The loser blocks on the unique-index lock and observes a conflict.
func TestIDEMP_ConcurrentRace(t *testing.T) {
	t.Parallel()

	appPool, _, ctx := setupTestDB(t)
	pub := &captureOutbox{}
	repo := postgres.NewInboxRepository(appPool, pub)

	eventID := uuid.New().String()
	consumer := "notification-router"
	eventType := "tender.events/TenderReceived"

	var fnCallCount atomic.Int32
	var wg sync.WaitGroup
	wg.Add(2)

	// Two goroutines race to claim the same event.
	for range 2 {
		go func() {
			defer wg.Done()
			_, _ = repo.ProcessOnce(ctx, consumer, eventID, eventType, func(_ context.Context) error {
				fnCallCount.Add(1)
				// Small delay to widen the lock-contention window.
				time.Sleep(5 * time.Millisecond)
				return nil
			})
		}()
	}
	wg.Wait()

	assert.Equal(t, int32(1), fnCallCount.Load(),
		"exactly one goroutine must have executed fn (DEDUP-1 concurrent race)")
}

// TestInboxRepository_Prune verifies port.InboxPruner.Prune:
//   - rows older than retention are deleted.
//   - rows younger than retention are kept.
func TestInboxRepository_Prune(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)
	pub := &captureOutbox{}
	repo := postgres.NewInboxRepository(appPool, pub)

	consumer := "notification-router"
	retention := 7 * 24 * time.Hour // 7 days

	// Seed old rows (15 days ago) directly via rawPool — these must be pruned.
	for range 3 {
		oldEventID := uuid.New().String()
		_, err := rawPool.Exec(ctx,
			`INSERT INTO processed_events (event_id, consumer, processed_at)
			 VALUES ($1, $2, now() - interval '15 days')`,
			oldEventID, consumer,
		)
		require.NoError(t, err, "seed old processed_events row")
	}

	// Seed a fresh row via ProcessOnce — this must NOT be pruned.
	freshEventID := uuid.New().String()
	_, err := repo.ProcessOnce(ctx, consumer, freshEventID, "tender.events/TenderWon", func(_ context.Context) error {
		return nil
	})
	require.NoError(t, err, "ProcessOnce for fresh event")

	// Count total rows before prune.
	var beforeCount int
	err = rawPool.QueryRow(ctx,
		`SELECT COUNT(*) FROM processed_events WHERE consumer = $1`, consumer,
	).Scan(&beforeCount)
	require.NoError(t, err)
	assert.Equal(t, 4, beforeCount, "expect 3 old + 1 fresh rows before prune")

	// Prune with batch=10 — should remove the 3 old rows.
	deleted, err := repo.Prune(ctx, consumer, retention, 10)
	require.NoError(t, err, "Prune must not error")
	assert.Equal(t, int64(3), deleted, "Prune must delete exactly the 3 old rows")

	// Fresh row must still exist.
	var afterCount int
	err = rawPool.QueryRow(ctx,
		`SELECT COUNT(*) FROM processed_events WHERE consumer = $1`, consumer,
	).Scan(&afterCount)
	require.NoError(t, err)
	assert.Equal(t, 1, afterCount, "fresh row must survive Prune")
}
