package consumer

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/metrics"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/service"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
)

// processOnce calls svc.ProcessEvent exactly once per (consumer, env.ID).
// The service handles the inbox claim as the first write inside its
// RunInTx closure (DEDUP-1). A domain.ErrDedup return means the event was
// already processed — it is counted and silently acked. Any other error
// is returned to platform-events for redelivery.
func processOnce(ctx context.Context, svc *service.RouterService, log port.SlogStyleLogger, consumer string, env events.Envelope[json.RawMessage]) error {
	err := svc.ProcessEvent(ctx, consumer, env)
	if errors.Is(err, domain.ErrDedup) {
		metrics.IncDuplicate(ctx, consumer, env.Type)
		return nil
	}
	return err
}

// ackUnknown is the forward-compat path: an event type with no wired
// handler is counted, logged, and recorded in processed_events so
// redelivery does not storm the same unknown type.
func ackUnknown(ctx context.Context, svc *service.RouterService, log port.SlogStyleLogger, consumer string, env events.Envelope[json.RawMessage]) error {
	if metrics.UnknownEventAcknowledged != nil {
		metrics.UnknownEventAcknowledged.WithLabelValues(env.Type).Inc()
	}
	log.Info("unknown event type — silently acknowledging",
		"event_id", env.ID, "event_type", env.Type)
	return processOnce(ctx, svc, log, consumer, env)
}
