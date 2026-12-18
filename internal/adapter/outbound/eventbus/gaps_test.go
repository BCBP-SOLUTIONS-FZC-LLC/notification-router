package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
	"github.com/google/uuid"
)

// ── Publisher.enqueue — logger set, enqueue fails ────────────────────────────

type recordLogger struct {
	errorMsgs []string
}

func (r *recordLogger) Debug(_ string, _ map[string]any) {}
func (r *recordLogger) Info(_ string, _ map[string]any)  {}
func (r *recordLogger) Warn(_ string, _ map[string]any)  {}
func (r *recordLogger) Error(msg string, _ map[string]any) {
	r.errorMsgs = append(r.errorMsgs, msg)
}

func TestPublisher_Enqueue_LoggerSetNoTx_NoPanic(t *testing.T) {
	t.Parallel()
	log := &recordLogger{}
	p := New(EventSource, NoopCodec{}).WithLogger(log)

	event := domain.DomainEvent{
		Type:     domain.EventTypeNotificationRead,
		TenantID: uuid.New(),
		Data:     domain.NotificationReadPayload{TenantID: uuid.New(), UserID: uuid.New()},
	}
	// No tx in context → error; logger must not panic.
	err := p.Enqueue(context.Background(), event)
	require.Error(t, err)
	// Logger is wired — the publisher must have stored it.
	assert.NotNil(t, p.log)
}

// ── routing_publisher — appendLaneFailures non-BatchError branch ──────────────

func TestAppendLaneFailures_NonBatchError_MarksAllRetryable(t *testing.T) {
	t.Parallel()
	batch := []events.Envelope[json.RawMessage]{
		{ID: uuid.NewString()},
		{ID: uuid.NewString()},
	}
	failures := appendLaneFailures(nil, batch, context.Canceled)

	require.Len(t, failures, 2)
	for _, f := range failures {
		assert.True(t, f.Retryable, "context.Canceled must produce retryable failures")
	}
}

func TestAppendLaneFailures_NonRetryableError(t *testing.T) {
	t.Parallel()
	batch := []events.Envelope[json.RawMessage]{
		{ID: uuid.NewString()},
	}
	failures := appendLaneFailures(nil, batch, errors.New("permanent error"))

	require.Len(t, failures, 1)
	assert.False(t, failures[0].Retryable, "plain error must produce non-retryable failure")
}

func TestAppendLaneFailures_ErrRetryable(t *testing.T) {
	t.Parallel()
	batch := []events.Envelope[json.RawMessage]{{ID: uuid.NewString()}}
	failures := appendLaneFailures(nil, batch, events.ErrRetryable)
	require.Len(t, failures, 1)
	assert.True(t, failures[0].Retryable)
}

// ── validating_codec — ErrNoSchema for unknown types ─────────────────────────

func TestValidatingCodec_ValidateUnknownType_ErrNoSchema(t *testing.T) {
	t.Parallel()
	codec, err := NewValidatingCodec(NoopCodec{})
	require.NoError(t, err)
	err = codec.Validate("CompletelyUnknownType", json.RawMessage(`{}`))
	require.Error(t, err)
	assert.True(t, errors.Is(err, ErrNoSchema))
}

// ── AllSchemaNames — only produced events ────────────────────────────────────

func TestAllSchemaNames_OnlyProducedEvents(t *testing.T) {
	t.Parallel()
	names, err := AllSchemaNames()
	require.NoError(t, err)
	for _, name := range names {
		assert.True(t, domain.IsProducedEvent(name),
			"AllSchemaNames returned non-produced event %q", name)
	}
}
