package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
)

// RoutingPublisher sits at the outbox-runner boundary. It receives every
// envelope pulled from outbox_events and dispatches it to one of two
// destination SNS publishers based on the event type (§7.3):
//   - notification.events for NotificationCreated, NotificationRead,
//     NotificationDeliveryFailed
//   - notification-dispatch for EmailDeliveryRequested,
//     PushDeliveryRequested, SlackDeliveryRequested, TeamsDeliveryRequested
//
// This two-topic routing mirrors the IAM Org Membership service's
// RoutingPublisher pattern for iam.membership.events vs iam.tenant.events.
type RoutingPublisher struct {
	notification events.Publisher // notification.events
	dispatch     events.Publisher // notification-dispatch
}

// NewRoutingPublisher constructs a two-topic publisher. Pass nil for either
// argument to disable that lane in dev — an envelope routed to the nil lane
// returns a descriptive error so misconfiguration is caught loudly.
func NewRoutingPublisher(notification, dispatch events.Publisher) *RoutingPublisher {
	return &RoutingPublisher{notification: notification, dispatch: dispatch}
}

// Publish dispatches env to the correct topic per domain.TopicForEvent.
func (r *RoutingPublisher) Publish(ctx context.Context, env events.Envelope[json.RawMessage]) error {
	pub, topic := r.pubForType(env.Type)
	if pub == nil {
		return fmt.Errorf("eventbus: no publisher wired for topic %q (event type %q)", topic, env.Type)
	}
	return pub.Publish(ctx, env)
}

// PublishBatch splits envs by topic and publishes each lane through its
// own publisher's batch API (SNS cannot batch across topics). Both lanes
// are always attempted; their outcomes are merged into one *events.BatchError
// so the outbox runner gets an authoritative per-message result.
func (r *RoutingPublisher) PublishBatch(ctx context.Context, envs []events.Envelope[json.RawMessage]) error {
	notifBatch := make([]events.Envelope[json.RawMessage], 0, len(envs))
	dispatchBatch := make([]events.Envelope[json.RawMessage], 0, len(envs))
	for _, e := range envs {
		switch domain.TopicForEvent(e.Type) {
		case domain.TopicNotificationDispatch:
			dispatchBatch = append(dispatchBatch, e)
		default:
			notifBatch = append(notifBatch, e)
		}
	}
	switch {
	case len(notifBatch) == 0 && len(dispatchBatch) == 0:
		return nil
	case len(dispatchBatch) == 0:
		return publishLane(ctx, r.notification, domain.TopicNotificationEvents, notifBatch)
	case len(notifBatch) == 0:
		return publishLane(ctx, r.dispatch, domain.TopicNotificationDispatch, dispatchBatch)
	}

	var failures []events.BatchFailure
	failures = appendLaneFailures(failures, notifBatch,
		publishLane(ctx, r.notification, domain.TopicNotificationEvents, notifBatch))
	failures = appendLaneFailures(failures, dispatchBatch,
		publishLane(ctx, r.dispatch, domain.TopicNotificationDispatch, dispatchBatch))
	if len(failures) == 0 {
		return nil
	}
	return &events.BatchError{Failures: failures}
}

func publishLane(ctx context.Context, pub events.Publisher, topic string, batch []events.Envelope[json.RawMessage]) error {
	if pub == nil {
		return fmt.Errorf("eventbus: no publisher wired for topic %q", topic)
	}
	return pub.PublishBatch(ctx, batch)
}

func appendLaneFailures(failures []events.BatchFailure, batch []events.Envelope[json.RawMessage], err error) []events.BatchFailure {
	if err == nil {
		return failures
	}
	var batchErr *events.BatchError
	if errors.As(err, &batchErr) {
		return append(failures, batchErr.Failures...)
	}
	retryable := errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, events.ErrRetryable)
	for _, e := range batch {
		failures = append(failures, events.BatchFailure{ID: e.ID, Code: "LaneError", Message: err.Error(), Retryable: retryable})
	}
	return failures
}

func (r *RoutingPublisher) pubForType(eventType string) (events.Publisher, string) {
	topic := domain.TopicForEvent(eventType)
	switch topic {
	case domain.TopicNotificationDispatch:
		return r.dispatch, topic
	default:
		return r.notification, topic
	}
}

// NoopPublisher silently discards envelopes. The composition root wires
// this when the corresponding SNS_TOPIC_*_ARN env var is unset (dev/test
// with no broker running).
type NoopPublisher struct{}

func (NoopPublisher) Publish(_ context.Context, _ events.Envelope[json.RawMessage]) error {
	return nil
}
func (NoopPublisher) PublishBatch(_ context.Context, _ []events.Envelope[json.RawMessage]) error {
	return nil
}
