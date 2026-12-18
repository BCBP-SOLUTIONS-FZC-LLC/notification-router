package sqspipeline

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events/mock"
	"github.com/google/uuid"
)

// TestRouteRejectsToDLQ_WithSourceMessage_SendsAndReturnsNil exercises the
// full DLQ-send path in routeRejectsToDLQ:
//
//  1. Handler returns errSchemaViolation (a DLQ-able error).
//  2. events.SourceMessageFromContext succeeds (source message injected by
//     mock.Consumer.Inject).
//  3. dlq.SendToDLQ succeeds.
//  4. routeRejectsToDLQ returns nil (message is acked after DLQ send).
func TestRouteRejectsToDLQ_WithSourceMessage_SendsAndReturnsNil(t *testing.T) {
	t.Parallel()
	dlq := &stubDLQ{resolved: "https://sqs.amazonaws.com/123/test-dlq"}
	log := &stubSQSLogger{}

	// inner handler always returns errSchemaViolation so routeRejectsToDLQ
	// will attempt a DLQ send.
	inner := func(_ context.Context, _ events.Envelope[json.RawMessage]) error {
		return errSchemaViolation
	}
	wrapped := routeRejectsToDLQ(inner, dlq, log)

	// Use mock.Consumer to inject a source message into context, which is what
	// routeRejectsToDLQ needs for events.SourceMessageFromContext to return ok=true.
	consumer := mock.Consumer{}
	consumer.SetHandler(wrapped)

	env := events.Envelope[json.RawMessage]{
		ID:      uuid.NewString(),
		Type:    "TestEvent",
		Source:  "notification-router",
		Payload: json.RawMessage(`{}`),
	}
	// Inject calls the handler with source message in context.
	// routeRejectsToDLQ sees: handler err → DLQ-able → SourceMessageFromContext OK
	// → dlq.SendToDLQ → succeeds → return nil.
	err := consumer.Inject(env)

	// nil return: message is acked after successful DLQ forwarding.
	require.NoError(t, err, "routeRejectsToDLQ must return nil when DLQ send succeeds")
	assert.True(t, dlq.sendCalled, "DLQ must be called with the source message")
}

// TestRouteRejectsToDLQ_WithSourceMessage_SendFails exercises the path where
// source message IS available but dlq.SendToDLQ fails: the original error must
// be returned and a Warn must be logged.
func TestRouteRejectsToDLQ_WithSourceMessage_SendFails(t *testing.T) {
	t.Parallel()
	var warnCalled bool
	warnLog := &captureWarnLogger{fn: func() { warnCalled = true }}
	failDLQ := &failDLQSend2{resolved: "https://sqs.amazonaws.com/123/test-dlq", sendErr: stubDLQErr}

	inner := func(_ context.Context, _ events.Envelope[json.RawMessage]) error {
		return errSchemaViolation
	}
	wrapped := routeRejectsToDLQ(inner, failDLQ, warnLog)

	consumer := mock.Consumer{}
	consumer.SetHandler(wrapped)

	env := events.Envelope[json.RawMessage]{
		ID:      uuid.NewString(),
		Type:    "TestEvent",
		Source:  "notification-router",
		Payload: json.RawMessage(`{}`),
	}
	err := consumer.Inject(env)

	// SendToDLQ failed → original error returned.
	require.Error(t, err)
	assert.True(t, warnCalled, "Warn must be logged when DLQ send fails")
}

// stubDLQErr is a sentinel error for the DLQ send failure test.
var stubDLQErr = errSentinelDLQ("stub dlq send error")

type errSentinelDLQ string

func (e errSentinelDLQ) Error() string { return string(e) }

type captureWarnLogger struct{ fn func() }

func (c *captureWarnLogger) Debug(_ string, _ map[string]any) {}
func (c *captureWarnLogger) Info(_ string, _ map[string]any)  {}
func (c *captureWarnLogger) Warn(_ string, _ map[string]any)  { c.fn() }
func (c *captureWarnLogger) Error(_ string, _ map[string]any) {}

// failDLQSend resolves DLQ successfully but fails on SendToDLQ.
// (resolved is set by the test; sendErr is the error to return from SendToDLQ)
type failDLQSend2 struct {
	resolved string
	sendErr  error
}

func (f *failDLQSend2) ResolveDLQ(_ context.Context, _ string) (string, error) {
	return f.resolved, nil
}

func (f *failDLQSend2) SendToDLQ(_ context.Context, _ string, _ []byte, _ map[string]string, _ string) error {
	return f.sendErr
}
