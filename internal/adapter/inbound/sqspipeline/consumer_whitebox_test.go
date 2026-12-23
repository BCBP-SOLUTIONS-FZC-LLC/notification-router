package sqspipeline

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	eventcfg "github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/config"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
)

// ── stub DLQ publisher ────────────────────────────────────────────────────────

type stubDLQ struct {
	resolved   string
	resolveErr error
	sendCalled bool
}

func (s *stubDLQ) ResolveDLQ(_ context.Context, queueURL string) (string, error) {
	if s.resolveErr != nil {
		return "", s.resolveErr
	}
	if s.resolved != "" {
		return s.resolved, nil
	}
	return queueURL + "-dlq", nil
}

func (s *stubDLQ) SendToDLQ(_ context.Context, _ string, _ []byte, _ map[string]string, _ string) error {
	s.sendCalled = true
	return nil
}

// ── stub Logger ───────────────────────────────────────────────────────────────

type stubSQSLogger struct{}

func (s *stubSQSLogger) Debug(_ string, _ map[string]any) {}
func (s *stubSQSLogger) Info(_ string, _ map[string]any)  {}
func (s *stubSQSLogger) Warn(_ string, _ map[string]any)  {}
func (s *stubSQSLogger) Error(_ string, _ map[string]any) {}

var _ port.Logger = (*stubSQSLogger)(nil)

// ── requireDLQ ────────────────────────────────────────────────────────────────

func TestRequireDLQ_HappyPath(t *testing.T) {
	t.Parallel()
	dlq := &stubDLQ{resolved: "https://sqs.us-east-1.amazonaws.com/123/my-queue-dlq"}
	log := &stubSQSLogger{}

	err := requireDLQ(context.Background(), dlq, "https://sqs.us-east-1.amazonaws.com/123/my-queue", log)

	require.NoError(t, err)
}

func TestRequireDLQ_NoDLQConfigured_ReturnsError(t *testing.T) {
	t.Parallel()
	dlq := &stubDLQ{resolveErr: events.ErrDLQNotConfigured}
	log := &stubSQSLogger{}

	err := requireDLQ(context.Background(), dlq, "https://sqs.us-east-1.amazonaws.com/123/my-queue", log)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "no usable RedrivePolicy")
}

func TestRequireDLQ_InvalidRedrivePolicy_ReturnsError(t *testing.T) {
	t.Parallel()
	dlq := &stubDLQ{resolveErr: events.ErrDLQInvalidRedrivePolicy}
	log := &stubSQSLogger{}

	err := requireDLQ(context.Background(), dlq, "https://sqs.us-east-1.amazonaws.com/123/my-queue", log)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "no usable RedrivePolicy")
}

func TestRequireDLQ_TransientError_ReturnsNil(t *testing.T) {
	t.Parallel()
	// A transient network error at startup must NOT abort startup — the DLQ
	// publisher resolves again on the first forward.
	dlq := &stubDLQ{resolveErr: errors.New("network timeout")}
	log := &stubSQSLogger{}

	err := requireDLQ(context.Background(), dlq, "https://sqs.us-east-1.amazonaws.com/123/my-queue", log)

	require.NoError(t, err, "transient DLQ resolution error must not abort startup")
}

func TestRequireDLQ_NilLog_NoPanic(t *testing.T) {
	t.Parallel()
	dlq := &stubDLQ{resolved: "dlq-url"}

	err := requireDLQ(context.Background(), dlq, "queue-url", nil)

	assert.NoError(t, err)
}

// ── dlqReason ─────────────────────────────────────────────────────────────────

func TestDLQReason_SchemaViolation(t *testing.T) {
	t.Parallel()
	reason, ok := dlqReason(errSchemaViolation)
	assert.True(t, ok)
	assert.Equal(t, schemaViolationReason, reason)
}

func TestDLQReason_WrappedSchemaViolation(t *testing.T) {
	t.Parallel()
	wrapped := errors.Join(errSchemaViolation, errors.New("extra context"))
	reason, ok := dlqReason(wrapped)
	assert.True(t, ok)
	assert.Equal(t, schemaViolationReason, reason)
}

func TestDLQReason_UnknownError(t *testing.T) {
	t.Parallel()
	_, ok := dlqReason(errors.New("some other error"))
	assert.False(t, ok)
}

func TestDLQReason_NilError(t *testing.T) {
	t.Parallel()
	_, ok := dlqReason(nil)
	assert.False(t, ok)
}

// ── sqsEnvForQueue ────────────────────────────────────────────────────────────

func TestSQSEnvForQueue_AppliesDefaults(t *testing.T) {
	t.Parallel()
	base := eventcfg.SQSConfigEnv{}
	env := sqsEnvForQueue(base, "https://sqs.amazonaws.com/123/q", 4)

	assert.Equal(t, "https://sqs.amazonaws.com/123/q", env.QueueURL)
	assert.Equal(t, 4, env.Concurrency)
	assert.Equal(t, dlqForwardReceiveCount, env.MaxReceiveCount)
	assert.Equal(t, sqsDrainTimeout, env.DrainTimeout)
	assert.Equal(t, sqsHandlerTimeout, env.HandlerTimeout)
	assert.Equal(t, sqsQueueDepthInterval, env.QueueDepthInterval)
}

func TestSQSEnvForQueue_RespectsExistingValues(t *testing.T) {
	t.Parallel()
	base := eventcfg.SQSConfigEnv{
		MaxReceiveCount:    7,
		DrainTimeout:       30 * time.Second,
		HandlerTimeout:     25 * time.Second,
		QueueDepthInterval: 120 * time.Second,
	}
	env := sqsEnvForQueue(base, "https://sqs.amazonaws.com/123/q", 0)

	// Existing non-zero values must NOT be overwritten.
	assert.Equal(t, 7, env.MaxReceiveCount)
	assert.Equal(t, 30*time.Second, env.DrainTimeout)
	assert.Equal(t, 25*time.Second, env.HandlerTimeout)
	assert.Equal(t, 120*time.Second, env.QueueDepthInterval)
	// Zero concurrency must not be set (stays 0 from the caller).
	assert.Equal(t, 0, env.Concurrency)
}

// ── validateConsumed ─────────────────────────────────────────────────────────

func TestValidateConsumed_ValidPayloadCallsHandler(t *testing.T) {
	t.Parallel()
	var handlerCalled bool
	h := func(_ context.Context, _ events.Envelope[json.RawMessage]) error {
		handlerCalled = true
		return nil
	}
	v := ValidatorFunc(func(_ string, _ []byte) error { return nil })
	wrapped := validateConsumed(h, v, nil)

	env := events.Envelope[json.RawMessage]{Type: "TestEvent", Payload: json.RawMessage(`{}`)}
	err := wrapped(context.Background(), env)

	require.NoError(t, err)
	assert.True(t, handlerCalled)
}

func TestValidateConsumed_InvalidPayloadSkipsHandler(t *testing.T) {
	t.Parallel()
	var handlerCalled bool
	h := func(_ context.Context, _ events.Envelope[json.RawMessage]) error {
		handlerCalled = true
		return nil
	}
	v := ValidatorFunc(func(_ string, _ []byte) error {
		return errors.New("schema violation")
	})
	wrapped := validateConsumed(h, v, nil)

	env := events.Envelope[json.RawMessage]{Type: "TestEvent", Payload: json.RawMessage(`{}`)}
	err := wrapped(context.Background(), env)

	require.Error(t, err)
	assert.ErrorIs(t, err, errSchemaViolation)
	assert.False(t, handlerCalled)
}

// ── Public wrappers ───────────────────────────────────────────────────────────

// TestRequireDLQ_PublicWrapper verifies the exported RequireDLQ function
// delegates to requireDLQ and covers the public API line.
func TestRequireDLQ_PublicWrapper_HappyPath(t *testing.T) {
	t.Parallel()
	dlq := &stubDLQ{resolved: "https://sqs.us-east-1.amazonaws.com/123/my-queue-dlq"}
	log := &stubSQSLogger{}
	err := RequireDLQ(context.Background(), dlq, "https://sqs.us-east-1.amazonaws.com/123/my-queue", log)
	require.NoError(t, err)
}

func TestRequireDLQ_PublicWrapper_NoDLQ(t *testing.T) {
	t.Parallel()
	dlq := &stubDLQ{resolveErr: events.ErrDLQNotConfigured}
	err := RequireDLQ(context.Background(), dlq, "queue-url", nil)
	require.Error(t, err)
}
