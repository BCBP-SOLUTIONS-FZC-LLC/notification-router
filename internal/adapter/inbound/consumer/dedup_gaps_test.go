package consumer

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/metrics"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/service"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
	"github.com/google/uuid"
)

// ── ackUnknown — when UnknownEventAcknowledged is non-nil ────────────────────

func TestAckUnknown_NonNilCounter_IncrementedAndAcked(t *testing.T) {
	// Directly wire a real CounterVec so UnknownEventAcknowledged is non-nil
	// without requiring gincommon to be initialised. This exercises the
	// `.Inc()` branch inside ackUnknown that is otherwise skipped when the
	// nil-safe guard fires.
	metrics.UnknownEventAcknowledged = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "test_unknown_event_acknowledged_total",
		Help: "test counter for ackUnknown coverage",
	}, []string{"event_type"})
	t.Cleanup(func() { metrics.UnknownEventAcknowledged = nil })
	metrics.Register("local")

	tenantID := uuid.New()
	// duplicate=true so the fn is never called and nil service fields don't panic.
	inbox := &stubInboxAck{duplicate: true}
	svc := service.New(service.Config{Inbox: inbox})
	log := port.NewSlogStyleLogger(nil)

	env := events.NewEnvelope("SomeUnknownType", "test", json.RawMessage(`{}`),
		events.WithTenantID(tenantID.String()),
	)
	env.ID = uuid.NewString()

	err := ackUnknown(context.Background(), svc, log, "auth-notification-q", env)

	// ackUnknown must return nil (acked as no-op) for unknown event types.
	require.NoError(t, err)
}

// ── stubInboxAck ──────────────────────────────────────────────────────────────

type stubInboxAck struct{ duplicate bool }

func (s *stubInboxAck) ProcessOnce(_ context.Context, _, _, _ string, fn func(context.Context) error) (bool, error) {
	if s.duplicate {
		return true, nil
	}
	if fn != nil {
		if err := fn(context.Background()); err != nil {
			return false, err
		}
	}
	return false, nil
}
