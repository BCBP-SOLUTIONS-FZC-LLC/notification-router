package unit_test

// sqspipeline_test.go exercises the sqspipeline package functions:
//   - ValidatorFunc.Validate
//   - Handler (the full inbound pipeline: DLQ routing → span → schema
//     validation → consumer handle)
//   - validateConsumed behaviour: validator nil → handler called; validator
//     error → handler NOT called, errSchemaViolation returned
//   - routeRejectsToDLQ behaviour: non-DLQ error → propagated; schema-
//     violation error → DLQ publisher called (via mock.Consumer.Inject)
//   - EnvForQueue: QueueURL and Concurrency set; defaults applied for
//     unset fields
//
// All tests are parallel. No Docker, no network, no Postgres required.

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/inbound/sqspipeline"
	eventcfg "github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/config"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
	eventsmock "github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events/mock"
)

// ── helpers ───────────────────────────────────────────────────────────────────

// newRawEnv builds a minimal events.Envelope[json.RawMessage].
// Unlike newEnv in consumer_test.go, Source is set to "sqspipeline-test" so
// mock.Consumer.Inject does not reject it (it requires a non-empty Source).
func newRawEnv(eventType string) events.Envelope[json.RawMessage] {
	return events.Envelope[json.RawMessage]{
		ID:        "sqspipeline-" + eventType,
		Type:      eventType,
		Source:    "sqspipeline-test",
		TenantID:  "00000000-0000-0000-0000-000000000002",
		Timestamp: time.Now().UTC(),
		Payload:   json.RawMessage(`{"test":true}`),
	}
}

// ── ValidatorFunc ─────────────────────────────────────────────────────────────

func TestValidatorFunc_Validate_Nil(t *testing.T) {
	t.Parallel()
	// A ValidatorFunc that always returns nil.
	var vf sqspipeline.ValidatorFunc = func(eventType string, payload []byte) error {
		return nil
	}
	err := vf.Validate("SomeEvent", []byte(`{}`))
	require.NoError(t, err)
}

func TestValidatorFunc_Validate_Error(t *testing.T) {
	t.Parallel()
	sentinel := errors.New("schema mismatch")
	var vf sqspipeline.ValidatorFunc = func(eventType string, payload []byte) error {
		return sentinel
	}
	err := vf.Validate("SomeEvent", []byte(`{}`))
	require.ErrorIs(t, err, sentinel)
}

func TestValidatorFunc_Validate_PassesArguments(t *testing.T) {
	t.Parallel()
	var capturedType string
	var capturedPayload []byte

	var vf sqspipeline.ValidatorFunc = func(eventType string, payload []byte) error {
		capturedType = eventType
		capturedPayload = append([]byte(nil), payload...)
		return nil
	}

	_ = vf.Validate("PasswordReset", []byte(`{"user":"alice"}`))
	assert.Equal(t, "PasswordReset", capturedType)
	assert.Equal(t, `{"user":"alice"}`, string(capturedPayload))
}

// ── EnvForQueue ───────────────────────────────────────────────────────────────

// TestEnvForQueue_SetsQueueURL verifies that EnvForQueue stamps the queue URL
// onto the returned config.
func TestEnvForQueue_SetsQueueURL(t *testing.T) {
	t.Parallel()
	base := eventcfg.SQSConfigEnv{}
	got := sqspipeline.EnvForQueue(base, "https://sqs.example.com/queue/my-q", 2)
	assert.Equal(t, "https://sqs.example.com/queue/my-q", got.QueueURL)
}

// TestEnvForQueue_SetsConcurrency verifies that a positive concurrency is
// applied unchanged.
func TestEnvForQueue_SetsConcurrency(t *testing.T) {
	t.Parallel()
	base := eventcfg.SQSConfigEnv{}
	got := sqspipeline.EnvForQueue(base, "https://sqs.example.com/queue/x", 5)
	assert.Equal(t, 5, got.Concurrency)
}

// TestEnvForQueue_KeepsBaseConcurrencyWhenZeroGiven verifies that a zero
// concurrency argument does not override a base concurrency that is already set.
func TestEnvForQueue_KeepsBaseConcurrencyWhenZeroGiven(t *testing.T) {
	t.Parallel()
	base := eventcfg.SQSConfigEnv{Concurrency: 3}
	got := sqspipeline.EnvForQueue(base, "https://sqs.example.com/queue/y", 0)
	// concurrency <= 0 is not applied; base value is preserved.
	assert.Equal(t, 3, got.Concurrency)
}

// TestEnvForQueue_AppliesDefaultMaxReceiveCount verifies that an unset
// MaxReceiveCount (zero) is replaced with the service default (4).
func TestEnvForQueue_AppliesDefaultMaxReceiveCount(t *testing.T) {
	t.Parallel()
	base := eventcfg.SQSConfigEnv{} // MaxReceiveCount == 0
	got := sqspipeline.EnvForQueue(base, "https://sqs.example.com/queue/z", 1)
	assert.Equal(t, 4, got.MaxReceiveCount, "default dlqForwardReceiveCount should be 4")
}

// TestEnvForQueue_PreservesExistingMaxReceiveCount verifies that an explicitly
// set MaxReceiveCount is not overwritten.
func TestEnvForQueue_PreservesExistingMaxReceiveCount(t *testing.T) {
	t.Parallel()
	base := eventcfg.SQSConfigEnv{MaxReceiveCount: 2}
	got := sqspipeline.EnvForQueue(base, "https://sqs.example.com/queue/z", 1)
	assert.Equal(t, 2, got.MaxReceiveCount)
}

// TestEnvForQueue_AppliesDefaultDrainTimeout verifies that a zero DrainTimeout
// is replaced with the service default (15s).
func TestEnvForQueue_AppliesDefaultDrainTimeout(t *testing.T) {
	t.Parallel()
	base := eventcfg.SQSConfigEnv{} // DrainTimeout == 0
	got := sqspipeline.EnvForQueue(base, "https://sqs.example.com/queue/a", 1)
	assert.Equal(t, 15*time.Second, got.DrainTimeout)
}

// TestEnvForQueue_AppliesDefaultHandlerTimeout verifies the 20s handler timeout
// default.
func TestEnvForQueue_AppliesDefaultHandlerTimeout(t *testing.T) {
	t.Parallel()
	base := eventcfg.SQSConfigEnv{}
	got := sqspipeline.EnvForQueue(base, "https://sqs.example.com/queue/b", 1)
	assert.Equal(t, 20*time.Second, got.HandlerTimeout)
}

// TestEnvForQueue_AppliesDefaultQueueDepthInterval verifies the 60s queue-depth
// sampling default.
func TestEnvForQueue_AppliesDefaultQueueDepthInterval(t *testing.T) {
	t.Parallel()
	base := eventcfg.SQSConfigEnv{}
	got := sqspipeline.EnvForQueue(base, "https://sqs.example.com/queue/c", 1)
	assert.Equal(t, 60*time.Second, got.QueueDepthInterval)
}

// TestEnvForQueue_InheritsBaseFields verifies that fields not explicitly
// overridden by sqsEnvForQueue (Region, EndpointURL, etc.) are copied from base.
func TestEnvForQueue_InheritsBaseFields(t *testing.T) {
	t.Parallel()
	base := eventcfg.SQSConfigEnv{
		Region:      "eu-west-1",
		EndpointURL: "http://localhost:4566",
	}
	got := sqspipeline.EnvForQueue(base, "https://sqs.example.com/queue/d", 1)
	assert.Equal(t, "eu-west-1", got.Region)
	assert.Equal(t, "http://localhost:4566", got.EndpointURL)
}

// ── validateConsumed behaviour (via Handler) ──────────────────────────────────
//
// validateConsumed is unexported. We exercise it through the exported Handler
// function which composes: routeRejectsToDLQ → instrumentedHandler →
// validateConsumed → consumer handle. We inject via mock.Consumer.Inject so
// the context carries a source message (required for routeRejectsToDLQ to
// forward to DLQ instead of returning the error).

// TestHandler_ValidatorNil_HandlerCalled confirms that a nil-returning validator
// lets the inner handler run.
func TestHandler_ValidatorNil_HandlerCalled(t *testing.T) {
	t.Parallel()
	handlerCalled := false
	innerHandler := func(ctx context.Context, env events.Envelope[json.RawMessage]) error {
		handlerCalled = true
		return nil
	}

	alwaysValid := sqspipeline.ValidatorFunc(func(string, []byte) error { return nil })
	dlqPub := &eventsmock.DLQPublisher{}
	pipeline := sqspipeline.Handler("test-queue", innerHandler, alwaysValid, dlqPub, nil)

	mc := &eventsmock.Consumer{}
	mc.SetHandler(pipeline)
	err := mc.Inject(newRawEnv("SomeEvent"))

	require.NoError(t, err)
	assert.True(t, handlerCalled, "inner handler should be called when validator passes")
}

// TestHandler_ValidatorError_HandlerNotCalled confirms that a validator error
// prevents the inner handler from running (validateConsumed short-circuits).
func TestHandler_ValidatorError_HandlerNotCalled(t *testing.T) {
	t.Parallel()
	handlerCalled := false
	innerHandler := func(ctx context.Context, env events.Envelope[json.RawMessage]) error {
		handlerCalled = true
		return nil
	}

	alwaysInvalid := sqspipeline.ValidatorFunc(func(string, []byte) error {
		return errors.New("payload violates schema")
	})
	dlqPub := &eventsmock.DLQPublisher{}
	pipeline := sqspipeline.Handler("test-queue", innerHandler, alwaysInvalid, dlqPub, nil)

	mc := &eventsmock.Consumer{}
	mc.SetHandler(pipeline)
	// Inject returns nil when DLQ send succeeded (mock.Consumer adjusts return)
	// or the DLQ send was not needed. The important assertion is handler not called.
	_ = mc.Inject(newRawEnv("SomeEvent"))

	assert.False(t, handlerCalled, "inner handler must NOT be called when validator returns an error")
}

// TestHandler_ValidatorError_DLQPublisherCalled confirms that a schema-violation
// routes the message to the DLQ publisher (routeRejectsToDLQ path).
func TestHandler_ValidatorError_DLQPublisherCalled(t *testing.T) {
	t.Parallel()
	innerHandler := func(ctx context.Context, env events.Envelope[json.RawMessage]) error {
		return nil // should not be reached
	}

	alwaysInvalid := sqspipeline.ValidatorFunc(func(string, []byte) error {
		return errors.New("payload does not match schema")
	})
	dlqPub := &eventsmock.DLQPublisher{}
	pipeline := sqspipeline.Handler("test-queue", innerHandler, alwaysInvalid, dlqPub, nil)

	mc := &eventsmock.Consumer{}
	mc.SetHandler(pipeline)
	err := mc.Inject(newRawEnv("SchemaViolatingEvent"))

	// mock.Consumer.Inject returns nil when the DLQ send was recorded (the message
	// was successfully dead-lettered — this is the production outcome).
	require.NoError(t, err, "Inject should return nil after a successful DLQ forward")

	sent := dlqPub.Sent()
	require.Len(t, sent, 1, "DLQ publisher should have received exactly one message")
	assert.Equal(t, "schema_invalid", sent[0].Reason)
}

// ── routeRejectsToDLQ behaviour ───────────────────────────────────────────────

// TestHandler_NonDLQError_Propagated verifies that an arbitrary (non-schema)
// error from the inner handler is returned as-is without touching the DLQ.
func TestHandler_NonDLQError_Propagated(t *testing.T) {
	t.Parallel()
	boom := errors.New("transient db error")
	innerHandler := func(ctx context.Context, env events.Envelope[json.RawMessage]) error {
		return boom
	}
	alwaysValid := sqspipeline.ValidatorFunc(func(string, []byte) error { return nil })
	dlqPub := &eventsmock.DLQPublisher{}
	pipeline := sqspipeline.Handler("test-queue", innerHandler, alwaysValid, dlqPub, nil)

	mc := &eventsmock.Consumer{}
	mc.SetHandler(pipeline)
	err := mc.Inject(newRawEnv("SomeKnownEvent"))

	require.Error(t, err)
	assert.True(t, errors.Is(err, boom), "non-DLQ error should be propagated unchanged")
	assert.Empty(t, dlqPub.Sent(), "DLQ publisher should NOT be called for a transient error")
}

// TestHandler_NonDLQError_DLQNotCalled is a focused assertion that
// errors that are not schema_invalid never trigger DLQ forwarding.
func TestHandler_NonDLQError_DLQNotCalled(t *testing.T) {
	t.Parallel()
	innerHandler := func(ctx context.Context, env events.Envelope[json.RawMessage]) error {
		return errors.New("some processing error that is not schema_invalid")
	}
	alwaysValid := sqspipeline.ValidatorFunc(func(string, []byte) error { return nil })
	dlqPub := &eventsmock.DLQPublisher{}
	pipeline := sqspipeline.Handler("test-queue", innerHandler, alwaysValid, dlqPub, nil)

	mc := &eventsmock.Consumer{}
	mc.SetHandler(pipeline)
	_ = mc.Inject(newRawEnv("BillingEvent"))

	assert.Empty(t, dlqPub.Sent())
}

// TestHandler_ErrSchemaInvalid_PlainStringNotDLQ confirms that a plain string
// error containing "schema_invalid" is NOT matched by dlqReason (errors.Is is
// required; string matching is not performed). This prevents accidental DLQ
// routing for errors that happen to contain the sentinel text.
func TestHandler_ErrSchemaInvalid_PlainStringNotDLQ(t *testing.T) {
	t.Parallel()
	// Use a validator that checks for the domain sentinel so dlqReason fires.
	// Since domain.ErrSchemaInvalid travels from the inner handler, we need
	// validateConsumed to pass through (validator returns nil) so the handler runs.
	alwaysValid := sqspipeline.ValidatorFunc(func(string, []byte) error { return nil })
	dlqPub := &eventsmock.DLQPublisher{}

	// Build a pipeline where the inner handler returns a plain string error
	// that is NOT domain.ErrSchemaInvalid — it must NOT trigger DLQ routing.
	handlerWithSchemaErr := func(ctx context.Context, env events.Envelope[json.RawMessage]) error {
		// errors.Join with plain strings does not satisfy errors.Is(err, domain.ErrSchemaInvalid).
		return errors.Join(errors.New("codec decode failed"), errors.New("schema_invalid"))
	}
	pipeline := sqspipeline.Handler("test-queue", handlerWithSchemaErr, alwaysValid, dlqPub, nil)

	mc := &eventsmock.Consumer{}
	mc.SetHandler(pipeline)
	// The error is not recognised as ErrSchemaInvalid by errors.Is unless we
	// use the actual domain sentinel. We test via validateConsumed path instead
	// (see TestHandler_ValidatorError_DLQPublisherCalled above). Here we confirm
	// the DLQ is NOT called for a plain string "schema_invalid" error (it must
	// be matched by errors.Is(err, domain.ErrSchemaInvalid) or errSchemaViolation).
	err := mc.Inject(newRawEnv("SomeEvent"))
	// The error is propagated as a non-DLQ error (not matched by dlqReason).
	require.Error(t, err)
	assert.Empty(t, dlqPub.Sent(), "plain string error should not trigger DLQ; errors.Is required")
}

// ── Handler: handler records calls ───────────────────────────────────────────

// TestHandler_InnerHandlerReceivesEnvelope verifies that the inner handler
// receives the same envelope type that was injected.
func TestHandler_InnerHandlerReceivesEnvelope(t *testing.T) {
	t.Parallel()
	var receivedType string
	innerHandler := func(ctx context.Context, env events.Envelope[json.RawMessage]) error {
		receivedType = env.Type
		return nil
	}
	alwaysValid := sqspipeline.ValidatorFunc(func(string, []byte) error { return nil })
	dlqPub := &eventsmock.DLQPublisher{}
	pipeline := sqspipeline.Handler("test-queue", innerHandler, alwaysValid, dlqPub, nil)

	mc := &eventsmock.Consumer{}
	mc.SetHandler(pipeline)
	err := mc.Inject(newRawEnv("PasswordReset"))

	require.NoError(t, err)
	assert.Equal(t, "PasswordReset", receivedType)
}

// TestHandler_MultipleEventsSequential verifies that the pipeline can process
// multiple sequential messages correctly, each calling the inner handler once.
func TestHandler_MultipleEventsSequential(t *testing.T) {
	t.Parallel()
	var calls []string
	innerHandler := func(ctx context.Context, env events.Envelope[json.RawMessage]) error {
		calls = append(calls, env.Type)
		return nil
	}
	alwaysValid := sqspipeline.ValidatorFunc(func(string, []byte) error { return nil })
	dlqPub := &eventsmock.DLQPublisher{}
	pipeline := sqspipeline.Handler("test-queue", innerHandler, alwaysValid, dlqPub, nil)

	mc := &eventsmock.Consumer{}
	mc.SetHandler(pipeline)

	for _, evtType := range []string{"PasswordReset", "MFAEnrolled", "AccountLockedOut"} {
		env := newRawEnv(evtType)
		err := mc.Inject(env)
		require.NoError(t, err)
	}

	assert.Equal(t, []string{"PasswordReset", "MFAEnrolled", "AccountLockedOut"}, calls)
}

// TestHandler_ValidatorCalledWithCorrectArgs verifies that the validator
// receives the event type and payload from the envelope.
func TestHandler_ValidatorCalledWithCorrectArgs(t *testing.T) {
	t.Parallel()
	var validatedType string
	var validatedPayload []byte

	validator := sqspipeline.ValidatorFunc(func(eventType string, payload []byte) error {
		validatedType = eventType
		validatedPayload = append([]byte(nil), payload...)
		return nil
	})

	innerHandler := func(ctx context.Context, env events.Envelope[json.RawMessage]) error { return nil }
	dlqPub := &eventsmock.DLQPublisher{}
	pipeline := sqspipeline.Handler("test-queue", innerHandler, validator, dlqPub, nil)

	env := newRawEnv("TenderReceived")
	mc := &eventsmock.Consumer{}
	mc.SetHandler(pipeline)
	err := mc.Inject(env)

	require.NoError(t, err)
	assert.Equal(t, "TenderReceived", validatedType)
	assert.NotEmpty(t, validatedPayload, "validator should receive a non-empty payload")
}

// ── Handler with nil DLQ ──────────────────────────────────────────────────────

// TestHandler_NilDLQ_ErrorPropagated verifies that when no DLQ publisher is
// configured, non-schema errors are still propagated correctly.
func TestHandler_NilDLQ_ErrorPropagated(t *testing.T) {
	t.Parallel()
	boom := errors.New("handler-error")
	innerHandler := func(ctx context.Context, env events.Envelope[json.RawMessage]) error {
		return boom
	}
	alwaysValid := sqspipeline.ValidatorFunc(func(string, []byte) error { return nil })
	// nil DLQ is allowed by sqspipeline.Handler
	pipeline := sqspipeline.Handler("test-queue", innerHandler, alwaysValid, nil, nil)

	// Without a DLQ we cannot use mock.Consumer (it needs a source message
	// context). Call the handler directly.
	env := newRawEnv("PasswordReset")
	err := pipeline(context.Background(), env)

	require.Error(t, err)
	assert.True(t, errors.Is(err, boom))
}

// TestHandler_NilDLQ_SuccessPassesThrough verifies that successful processing
// returns nil when no DLQ is set.
func TestHandler_NilDLQ_SuccessPassesThrough(t *testing.T) {
	t.Parallel()
	innerHandler := func(ctx context.Context, env events.Envelope[json.RawMessage]) error { return nil }
	alwaysValid := sqspipeline.ValidatorFunc(func(string, []byte) error { return nil })
	pipeline := sqspipeline.Handler("test-queue", innerHandler, alwaysValid, nil, nil)

	env := newRawEnv("PasswordReset")
	err := pipeline(context.Background(), env)

	require.NoError(t, err)
}
