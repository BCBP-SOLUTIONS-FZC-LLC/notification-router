//go:build integration

package postgres_test

// txrunner_test.go — Postgres integration tests for TxRunner, wrapConnErr,
// and LoggerAdapter (internal/adapter/outbound/postgres/db.go and
// logger_adapter.go).
//
// Each test calls setupTestDB(t), which spins its own testcontainers Postgres
// and applies schema.sql before returning (see harness_test.go). All tests
// call t.Parallel() — the harness isolates them via separate containers.
//
// Coverage targets (LLD §14 / ATOMIC-1):
//
//	TestTxRunner_RunInTx_HappyPath          — commit path; row visible after fn returns nil
//	TestTxRunner_RunInTx_Rollback           — fn error rolls back; row absent
//	TestTxRunner_RunInTx_InjectsEventPublisher — publisher stored in txCtx
//	TestTxRunner_RunInTx_InjectsTx          — pgx.Tx usable via TxFromContext
//	TestWrapConnErr_DeadlineExceeded        — expired deadline → "request deadline exceeded"
//	TestWrapConnErr_Canceled                — cancelled context  → "request deadline exceeded"
//	TestWrapConnErr_NilPassthrough          — nil fn error → nil RunInTx error
//	TestWrapConnErr_BusinessError           — domain error passes through unchanged
//	TestLoggerAdapter_AllLevels             — Debug/Info/Warn/Error delegate to port.Logger

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/postgres"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/google/uuid"
	pgxv5 "github.com/jackc/pgx/v5"
)

// ---------------------------------------------------------------------------
// TestTxRunner_RunInTx_HappyPath (ATOMIC-1)
// ---------------------------------------------------------------------------
// fn inserts a processed_events row and returns nil → transaction commits.
// The row must be visible outside the transaction through the superuser pool.

func TestTxRunner_RunInTx_HappyPath(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)
	runner := postgres.NewTxRunner(appPool, nil)

	eventID := uuid.New().String()
	consumer := "notification-router"

	err := runner.RunInTx(ctx, func(txCtx context.Context) error {
		tx, ok := port.TxFromContext(txCtx)
		require.True(t, ok, "TxFromContext must return a tx inside RunInTx closure")

		_, execErr := tx.Exec(txCtx,
			"INSERT INTO processed_events (event_id, consumer) VALUES ($1, $2)",
			eventID, consumer,
		)
		return execErr
	})
	require.NoError(t, err)

	// Assert the committed row is visible via the superuser pool (bypasses RLS).
	var count int
	row := rawPool.QueryRow(ctx,
		"SELECT COUNT(*) FROM processed_events WHERE event_id = $1 AND consumer = $2",
		eventID, consumer,
	)
	require.NoError(t, row.Scan(&count))
	assert.Equal(t, 1, count, "committed row must be visible after RunInTx returns")
}

// ---------------------------------------------------------------------------
// TestTxRunner_RunInTx_Rollback (ATOMIC-1)
// ---------------------------------------------------------------------------
// fn inserts a row then returns a non-nil error → RunInTx rolls the
// transaction back. The row must NOT be visible after RunInTx returns.

func TestTxRunner_RunInTx_Rollback(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)
	runner := postgres.NewTxRunner(appPool, nil)

	eventID := uuid.New().String()
	consumer := "notification-router"
	boom := errors.New("intentional rollback trigger")

	err := runner.RunInTx(ctx, func(txCtx context.Context) error {
		tx, ok := port.TxFromContext(txCtx)
		require.True(t, ok)

		if _, execErr := tx.Exec(txCtx,
			"INSERT INTO processed_events (event_id, consumer) VALUES ($1, $2)",
			eventID, consumer,
		); execErr != nil {
			return execErr
		}
		return boom // trigger rollback
	})

	require.ErrorIs(t, err, boom, "RunInTx must surface fn's error")

	// The row must have been rolled back.
	var count int
	row := rawPool.QueryRow(ctx,
		"SELECT COUNT(*) FROM processed_events WHERE event_id = $1 AND consumer = $2",
		eventID, consumer,
	)
	require.NoError(t, row.Scan(&count))
	assert.Equal(t, 0, count, "rolled-back row must not be visible")
}

// ---------------------------------------------------------------------------
// TestTxRunner_RunInTx_InjectsEventPublisher
// ---------------------------------------------------------------------------
// When an EventPublisher is passed to NewTxRunner, RunInTx stores it on
// txCtx so fn can retrieve it via port.EventPublisherFromContext.

func TestTxRunner_RunInTx_InjectsEventPublisher(t *testing.T) {
	t.Parallel()

	appPool, _, ctx := setupTestDB(t)

	pub := &fakeEventPublisher{}
	runner := postgres.NewTxRunner(appPool, pub)

	var gotPub port.EventPublisher
	var gotOK bool

	err := runner.RunInTx(ctx, func(txCtx context.Context) error {
		gotPub, gotOK = port.EventPublisherFromContext(txCtx)
		return nil
	})

	require.NoError(t, err)
	require.True(t, gotOK,
		"EventPublisherFromContext must find the publisher injected by RunInTx")
	assert.Same(t, pub, gotPub,
		"retrieved publisher must be the identical instance passed to NewTxRunner")
}

// ---------------------------------------------------------------------------
// TestTxRunner_RunInTx_InjectsTx
// ---------------------------------------------------------------------------
// RunInTx stores the active pgx.Tx on txCtx. port.TxFromContext must return
// a usable transaction; using it directly must have the same commit semantics
// as returning nil from fn.

func TestTxRunner_RunInTx_InjectsTx(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)
	runner := postgres.NewTxRunner(appPool, nil)

	eventID := uuid.New().String()
	consumer := "notification-router"

	var capturedTx pgxv5.Tx
	var txOK bool

	err := runner.RunInTx(ctx, func(txCtx context.Context) error {
		capturedTx, txOK = port.TxFromContext(txCtx)
		if !txOK {
			return errors.New("TxFromContext returned false inside RunInTx")
		}
		// Use the injected tx directly — proves it is a live, usable transaction.
		_, execErr := capturedTx.Exec(txCtx,
			"INSERT INTO processed_events (event_id, consumer) VALUES ($1, $2)",
			eventID, consumer,
		)
		return execErr
	})

	require.NoError(t, err)
	require.True(t, txOK, "TxFromContext must return true inside RunInTx")
	assert.NotNil(t, capturedTx, "injected tx must not be nil")

	// Row must have been committed.
	var count int
	row := rawPool.QueryRow(ctx,
		"SELECT COUNT(*) FROM processed_events WHERE event_id = $1 AND consumer = $2",
		eventID, consumer,
	)
	require.NoError(t, row.Scan(&count))
	assert.Equal(t, 1, count)
}

// ---------------------------------------------------------------------------
// TestWrapConnErr_DeadlineExceeded
// ---------------------------------------------------------------------------
// wrapConnErr is package-internal. We exercise it indirectly by passing an
// already-expired context to RunInTx so the pool checkout fails with
// context.DeadlineExceeded and wrapConnErr wraps the error. The resulting
// message must start with "request deadline exceeded".

func TestWrapConnErr_DeadlineExceeded(t *testing.T) {
	t.Parallel()

	appPool, _, _ := setupTestDB(t)
	runner := postgres.NewTxRunner(appPool, nil)

	// Use a deadline that is already in the past so pool.Acquire fails
	// immediately with context.DeadlineExceeded.
	ctx, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Millisecond))
	defer cancel()

	err := runner.RunInTx(ctx, func(_ context.Context) error { return nil })

	require.Error(t, err)
	assert.True(t,
		errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled),
		"expected a deadline/cancel error, got: %v", err,
	)
	assert.Contains(t, err.Error(), "request deadline exceeded",
		"wrapConnErr must prepend 'request deadline exceeded' to the message")
}

// ---------------------------------------------------------------------------
// TestWrapConnErr_Canceled
// ---------------------------------------------------------------------------
// Same classification rule as DeadlineExceeded but driven by context.Canceled.

func TestWrapConnErr_Canceled(t *testing.T) {
	t.Parallel()

	appPool, _, _ := setupTestDB(t)
	runner := postgres.NewTxRunner(appPool, nil)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // cancel before RunInTx acquires a connection

	err := runner.RunInTx(ctx, func(_ context.Context) error { return nil })

	require.Error(t, err)
	assert.True(t,
		errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded),
		"expected a cancel/deadline error, got: %v", err,
	)
	assert.Contains(t, err.Error(), "request deadline exceeded",
		"wrapConnErr must prepend 'request deadline exceeded' to the message")
}

// ---------------------------------------------------------------------------
// TestWrapConnErr_NilPassthrough
// ---------------------------------------------------------------------------
// A nil error from fn must result in RunInTx returning nil — wrapConnErr must
// not introduce any wrapping when there is no error.

func TestWrapConnErr_NilPassthrough(t *testing.T) {
	t.Parallel()

	appPool, _, ctx := setupTestDB(t)
	runner := postgres.NewTxRunner(appPool, nil)

	err := runner.RunInTx(ctx, func(_ context.Context) error { return nil })
	assert.NoError(t, err, "nil fn error must yield nil RunInTx result")
}

// ---------------------------------------------------------------------------
// TestWrapConnErr_BusinessError
// ---------------------------------------------------------------------------
// A plain domain/business error returned by fn must pass through wrapConnErr
// unchanged — the message must not carry any infrastructure prefix.

func TestWrapConnErr_BusinessError(t *testing.T) {
	t.Parallel()

	appPool, _, ctx := setupTestDB(t)
	runner := postgres.NewTxRunner(appPool, nil)

	bizErr := fmt.Errorf("business rule: quota exceeded for tenant %s", uuid.New())

	err := runner.RunInTx(ctx, func(_ context.Context) error { return bizErr })

	require.Error(t, err)
	assert.ErrorIs(t, err, bizErr,
		"plain business errors must be returned unchanged by wrapConnErr")
	assert.NotContains(t, err.Error(), "request deadline exceeded")
	assert.NotContains(t, err.Error(), "concurrent update conflict")
	assert.NotContains(t, err.Error(), "database unavailable")
}

// ---------------------------------------------------------------------------
// TestLoggerAdapter_AllLevels
// ---------------------------------------------------------------------------
// LoggerAdapter (postgres.NewLoggerAdapter) wraps a port.Logger and must
// forward every log level — Debug, Info, Warn, Error — to the underlying
// logger with the correct message.

func TestLoggerAdapter_AllLevels(t *testing.T) {
	t.Parallel()

	rec := &recordingLogger{}
	adapter := postgres.NewLoggerAdapter(rec)

	// Drive the adapter through its pgdomain.Logger interface. The adapter
	// accepts variadic pgdomain.Field; we pass none to keep the test focused
	// on level delegation rather than field mapping (which is a pure-unit concern
	// tested in the package-internal suite).
	adapter.Debug("debug message")
	adapter.Info("info message")
	adapter.Warn("warn message")
	adapter.Error("error message")

	require.Len(t, rec.calls, 4, "all four log levels must produce exactly one call each")

	assert.Equal(t, "debug", rec.calls[0].level)
	assert.Equal(t, "debug message", rec.calls[0].msg)

	assert.Equal(t, "info", rec.calls[1].level)
	assert.Equal(t, "info message", rec.calls[1].msg)

	assert.Equal(t, "warn", rec.calls[2].level)
	assert.Equal(t, "warn message", rec.calls[2].msg)

	assert.Equal(t, "error", rec.calls[3].level)
	assert.Equal(t, "error message", rec.calls[3].msg)
}

// ---------------------------------------------------------------------------
// Fakes
// ---------------------------------------------------------------------------

// fakeEventPublisher is a minimal port.EventPublisher that records calls but
// performs no outbox writes. Used to verify RunInTx injects the publisher into
// txCtx without exercising the full outbox path.
type fakeEventPublisher struct {
	enqueueCalls        int
	enqueueOrderedCalls int
}

// Compile-time guard: fakeEventPublisher must satisfy port.EventPublisher.
var _ port.EventPublisher = (*fakeEventPublisher)(nil)

func (s *fakeEventPublisher) Enqueue(_ context.Context, _ domain.DomainEvent) error {
	s.enqueueCalls++
	return nil
}

func (s *fakeEventPublisher) EnqueueOrdered(_ context.Context, _ domain.DomainEvent, _ string) error {
	s.enqueueOrderedCalls++
	return nil
}

// recordingLogger records every port.Logger call so TestLoggerAdapter_AllLevels
// can assert that the adapter delegates correctly at every log level.
type recordingLogger struct {
	calls []logCall
}

type logCall struct {
	level  string
	msg    string
	fields map[string]any
}

func (r *recordingLogger) Debug(msg string, fields map[string]any) {
	r.calls = append(r.calls, logCall{level: "debug", msg: msg, fields: fields})
}

func (r *recordingLogger) Info(msg string, fields map[string]any) {
	r.calls = append(r.calls, logCall{level: "info", msg: msg, fields: fields})
}

func (r *recordingLogger) Warn(msg string, fields map[string]any) {
	r.calls = append(r.calls, logCall{level: "warn", msg: msg, fields: fields})
}

func (r *recordingLogger) Error(msg string, fields map[string]any) {
	r.calls = append(r.calls, logCall{level: "error", msg: msg, fields: fields})
}
