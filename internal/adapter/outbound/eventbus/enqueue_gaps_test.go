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
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// ── errExecTx — fake pgx.Tx that returns an error from Exec ──────────────────

var errFakeExec = errors.New("fake tx exec error")

// errExecTx implements pgx.Tx with Exec returning execErr and all other
// methods returning no-ops. Used to trigger the advisory-lock-failure path
// in Publisher.EnqueueOrdered.
type errExecTx struct {
	pgx.Tx  // embed for unimplemented methods
	execErr error
}

func (e *errExecTx) Exec(_ context.Context, _ string, _ ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, e.execErr
}

// ── Publisher.enqueue — SpanContext propagation ───────────────────────────────

func TestPublisher_Enqueue_WithSpanContext(t *testing.T) {
	port.SetSpanContextExtractor(func(_ context.Context) port.SpanContext {
		return port.SpanContext{
			TraceID: "aabb00112233445566778899aabbccdd",
			SpanID:  "0011223344556677",
		}
	})
	t.Cleanup(func() { port.SetSpanContextExtractor(nil) })

	p := New(EventSource, NoopCodec{})
	event := domain.DomainEvent{
		Type:     domain.EventTypeNotificationRead,
		TenantID: uuid.New(),
		Data:     domain.NotificationReadPayload{TenantID: uuid.New(), UserID: uuid.New()},
	}
	// No tx — still returns error, but the trace propagation code path is executed.
	err := p.Enqueue(context.Background(), event)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "event enqueue requires")
}

// ── Publisher.enqueue — advisory lock error propagates correctly ──────────────

func TestPublisher_EnqueueOrdered_AdvisoryLockError_Propagates(t *testing.T) {
	t.Parallel()
	failTx := &errExecTx{execErr: errFakeExec}
	ctx := port.WithTx(context.Background(), failTx)

	p := New(EventSource, NoopCodec{})
	event := domain.DomainEvent{
		Type:     domain.EventTypeNotificationRead,
		TenantID: uuid.New(),
		Data:     domain.NotificationReadPayload{TenantID: uuid.New(), UserID: uuid.New()},
	}
	// Non-empty orderKey → advisory lock via tx.Exec → fails.
	// Error wraps "lock ordering key" before returning.
	err := p.EnqueueOrdered(ctx, event, "tenant/notif")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "lock ordering key")
}

// ── GlueCodec.Encode — prependGlueHeader invalid UUID in cache ───────────────

func TestGlueCodec_Encode_InvalidCachedUUID_ReturnsError(t *testing.T) {
	t.Parallel()
	c := &GlueCodec{
		client:       &fakeGlueClient{},
		registryName: "test",
		versionCache: map[string]string{"NotificationCreated": "not-a-uuid"},
		schemas:      schemasFS,
	}
	_, _, err := c.Encode(context.Background(), "NotificationCreated", json.RawMessage(`{}`))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "parse schema version UUID")
}

// ── appendLaneFailures — *events.BatchError branch ───────────────────────────

func TestAppendLaneFailures_BatchError_MergesPerMessageFailures(t *testing.T) {
	t.Parallel()
	batchErr := &events.BatchError{
		Failures: []events.BatchFailure{
			{ID: "id1", Code: "err", Message: "fail", Retryable: false},
			{ID: "id2", Code: "err", Message: "fail", Retryable: true},
		},
	}
	batch := []events.Envelope[json.RawMessage]{{ID: "id1"}, {ID: "id2"}}

	failures := appendLaneFailures(nil, batch, batchErr)

	require.Len(t, failures, 2)
	assert.Equal(t, "id1", failures[0].ID)
	assert.Equal(t, "id2", failures[1].ID)
}
