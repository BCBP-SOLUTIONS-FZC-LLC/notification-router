package sqspipeline

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
)

// ── routeRejectsToDLQ — DLQ send failure path ─────────────────────────────────

func TestRouteRejectsToDLQ_DLQSendFails_ReturnsOriginalError(t *testing.T) {
	t.Parallel()
	origErr := errSchemaViolation
	h := func(_ context.Context, _ events.Envelope[json.RawMessage]) error { return origErr }
	failingDLQ := &failDLQSend{sendErr: errors.New("DLQ send failed")}
	log := &stubSQSLogger{}
	wrapped := routeRejectsToDLQ(h, failingDLQ, log)

	env := events.Envelope[json.RawMessage]{Type: "TestEvent"}
	err := wrapped(context.Background(), env)

	// Original error returned — message stays on queue for retry.
	require.Error(t, err)
	assert.ErrorIs(t, err, errSchemaViolation)
}

// failDLQSend resolves DLQ successfully but fails on SendToDLQ.
type failDLQSend struct{ sendErr error }

func (f *failDLQSend) ResolveDLQ(_ context.Context, queueURL string) (string, error) {
	return queueURL + "-dlq", nil
}

func (f *failDLQSend) SendToDLQ(_ context.Context, _ string, _ []byte, _ map[string]string, _ string) error {
	return f.sendErr
}

// ── validateConsumed — nil log branch ────────────────────────────────────────

func TestValidateConsumed_NilLog_NoPanic(t *testing.T) {
	t.Parallel()
	v := ValidatorFunc(func(_ string, _ []byte) error {
		return errors.New("validation error")
	})
	h := func(_ context.Context, _ events.Envelope[json.RawMessage]) error { return nil }
	// nil log must not panic when a schema violation is detected.
	wrapped := validateConsumed(h, v, nil)

	env := events.Envelope[json.RawMessage]{Type: "TestEvent", Payload: json.RawMessage(`{}`)}
	err := wrapped(context.Background(), env)

	require.Error(t, err)
	assert.ErrorIs(t, err, errSchemaViolation)
}

// ── dlqReason — domain.ErrSchemaInvalid ──────────────────────────────────────

func TestDLQReason_DomainErrSchemaInvalid(t *testing.T) {
	t.Parallel()
	// domain.ErrSchemaInvalid (returned by the service when schema validation
	// fails at the inbox level) must also route to DLQ.
	reason, ok := dlqReason(domain.ErrSchemaInvalid)
	assert.True(t, ok)
	assert.Equal(t, schemaViolationReason, reason)
}

// ── instrumentedHandler ───────────────────────────────────────────────────────

// TestInstrumentedHandler_HappyPath verifies that instrumentedHandler wraps
// the inner handler: the inner handler is called and its nil return propagates.
// WrapConsumerSpan is a no-op when no ConsumerSpanFunc is installed (default
// in unit tests), so this requires no OTel setup.
func TestInstrumentedHandler_HappyPath(t *testing.T) {
	t.Parallel()
	var called bool
	inner := func(_ context.Context, _ events.Envelope[json.RawMessage]) error {
		called = true
		return nil
	}
	wrapped := instrumentedHandler("auth-notification-q", inner)
	env := events.Envelope[json.RawMessage]{
		Type:    "PasswordReset",
		Payload: json.RawMessage(`{}`),
	}
	err := wrapped(context.Background(), env)
	require.NoError(t, err)
	assert.True(t, called, "inner handler must be invoked by instrumentedHandler")
}

// TestInstrumentedHandler_PropagatesError verifies that instrumentedHandler
// forwards non-nil errors from the inner handler unchanged.
func TestInstrumentedHandler_PropagatesError(t *testing.T) {
	t.Parallel()
	handlerErr := errors.New("handler error")
	inner := func(_ context.Context, _ events.Envelope[json.RawMessage]) error {
		return handlerErr
	}
	wrapped := instrumentedHandler("auth-notification-q", inner)
	env := events.Envelope[json.RawMessage]{Type: "PasswordReset"}
	err := wrapped(context.Background(), env)
	require.Error(t, err)
	assert.ErrorIs(t, err, handlerErr)
}

// ── inboundHandler ────────────────────────────────────────────────────────────

// TestInboundHandler_ValidPayload_CallsInner verifies the full pipeline
// composition: a valid payload reaches the inner handler.
func TestInboundHandler_ValidPayload_CallsInner(t *testing.T) {
	t.Parallel()
	var innerCalled bool
	inner := func(_ context.Context, _ events.Envelope[json.RawMessage]) error {
		innerCalled = true
		return nil
	}
	v := ValidatorFunc(func(_ string, _ []byte) error { return nil })
	dlq := &stubDLQ{resolved: "https://sqs.us-east-1.amazonaws.com/123/q-dlq"}
	log := &stubSQSLogger{}

	h := inboundHandler("auth-notification-q", inner, v, dlq, log)
	env := events.Envelope[json.RawMessage]{
		Type:    "PasswordReset",
		Payload: json.RawMessage(`{}`),
	}
	err := h(context.Background(), env)
	require.NoError(t, err)
	assert.True(t, innerCalled)
}

// TestInboundHandler_SchemaViolation_NoDLQSend verifies that a schema-invalid
// payload does NOT reach the inner handler. Without a source message in context
// the DLQ send is skipped and the original errSchemaViolation is returned.
func TestInboundHandler_SchemaViolation_NoDLQSend(t *testing.T) {
	t.Parallel()
	inner := func(_ context.Context, _ events.Envelope[json.RawMessage]) error {
		t.Fatal("inner handler must not be called on schema violation")
		return nil
	}
	v := ValidatorFunc(func(_ string, _ []byte) error {
		return errors.New("schema violation")
	})
	dlq := &stubDLQ{}
	log := &stubSQSLogger{}

	h := inboundHandler("auth-notification-q", inner, v, dlq, log)
	env := events.Envelope[json.RawMessage]{
		Type:    "PasswordReset",
		Payload: json.RawMessage(`{}`),
	}
	err := h(context.Background(), env)
	require.Error(t, err)
	assert.ErrorIs(t, err, errSchemaViolation)
	assert.False(t, dlq.sendCalled, "DLQ send must not be called without source message in context")
}

// ── Handler (public wrapper) ──────────────────────────────────────────────────

// TestHandler_PublicWrapper_ValidPayload verifies the exported Handler function
// delegates to inboundHandler, covering the public API line.
func TestHandler_PublicWrapper_ValidPayload(t *testing.T) {
	t.Parallel()
	var innerCalled bool
	inner := func(_ context.Context, _ events.Envelope[json.RawMessage]) error {
		innerCalled = true
		return nil
	}
	v := ValidatorFunc(func(_ string, _ []byte) error { return nil })
	dlq := &stubDLQ{resolved: "https://sqs.us-east-1.amazonaws.com/123/q-dlq"}
	log := &stubSQSLogger{}

	h := Handler("auth-notification-q", inner, v, dlq, log)
	env := events.Envelope[json.RawMessage]{
		Type:    "PasswordReset",
		Payload: json.RawMessage(`{}`),
	}
	err := h(context.Background(), env)
	require.NoError(t, err)
	assert.True(t, innerCalled)
}

// TestHandler_PublicWrapper_SchemaViolation verifies that Handler rejects
// schema-invalid payloads (the full pipeline is wired, not bypassed).
func TestHandler_PublicWrapper_SchemaViolation(t *testing.T) {
	t.Parallel()
	v := ValidatorFunc(func(_ string, _ []byte) error {
		return errors.New("bad payload")
	})
	inner := func(_ context.Context, _ events.Envelope[json.RawMessage]) error { return nil }
	dlq := &stubDLQ{}

	h := Handler("auth-notification-q", inner, v, dlq, nil)
	env := events.Envelope[json.RawMessage]{
		Type:    "PasswordReset",
		Payload: json.RawMessage(`{}`),
	}
	err := h(context.Background(), env)
	require.Error(t, err)
	assert.ErrorIs(t, err, errSchemaViolation)
}
