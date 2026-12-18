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
