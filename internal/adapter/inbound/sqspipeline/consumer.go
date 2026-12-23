// Package sqspipeline is the inbound SQS pipeline every queue of this
// service runs: consumer construction with its defaults (DLQ forwarding,
// receive count, drain/handler timeouts, queue-depth sampling, Glue decode),
// the permanent-reject DLQ shortcut (schema_invalid), consumed-schema
// validation, and the consumer span. It lives outside cmd/router so
// integration tests can run the production pipeline against a real SQS (floci).
package sqspipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"time"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/metrics"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	eventcfg "github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/config"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
)

// DLQ reason labels for permanent rejects. They travel as the forwarded
// message's DLQReason attribute and as the reason label of
// notification_router_consumed_event_rejected_total, counted at each reject
// site.
const (
	// schemaViolationReason marks a consumed payload that fails its embedded
	// JSON Schema. The same bytes fail on every redelivery, so the message
	// is forwarded straight to DLQ rather than burning the retry budget.
	schemaViolationReason = "schema_invalid"
)

// errSchemaViolation is the sentinel returned by validateConsumed. It is
// recognised by dlqReason so routeRejectsToDLQ can forward it immediately.
var errSchemaViolation = errors.New("consumed event payload violates its embedded schema")

// dlqForwardReceiveCount is the consumer-side delivery threshold applied
// when SQS_MAX_RECEIVE_COUNT is unset. Must be strictly below the queue's
// RedrivePolicy maxReceiveCount (5 for every inbound queue) so the library
// forwards the message before SQS moves it.
const dlqForwardReceiveCount = 4

// Consumer defaults applied when the env leaves them unset.
const (
	// sqsDrainTimeout bounds each consumer's Stop during graceful shutdown.
	sqsDrainTimeout = 15 * time.Second
	// sqsHandlerTimeout bounds one handler call, below the 30s SQS
	// visibility timeout so a hung handler fails and is retried.
	sqsHandlerTimeout = 20 * time.Second
	// sqsQueueDepthInterval enables the queue/DLQ depth sampler.
	sqsQueueDepthInterval = 60 * time.Second
	// dlqStartupTimeout bounds the DLQ preflight per queue.
	dlqStartupTimeout = 5 * time.Second
)

// ── Validator ─────────────────────────────────────────────────────────────────

// Validator checks a consumed payload against this service's embedded schema
// for eventType. It returns nil for a valid payload AND for an event type with
// no embedded schema — the composition root adapts *eventbus.ValidatingCodec
// (whose ErrNoSchema means "not modelled") with ValidatorFunc, so this inbound
// package never imports an outbound one.
type Validator interface {
	Validate(eventType string, payload []byte) error
}

// ValidatorFunc adapts a function to Validator.
type ValidatorFunc func(eventType string, payload []byte) error

// Validate calls f.
func (f ValidatorFunc) Validate(eventType string, payload []byte) error { return f(eventType, payload) }

// ── Consumer pipeline ─────────────────────────────────────────────────────────

// sqsEnvForQueue copies the shared LoadSQS() values onto one inbound queue,
// then overlays that queue's URL and concurrency. Missing fields fall back to
// the package defaults above.
func sqsEnvForQueue(base eventcfg.SQSConfigEnv, queueURL string, concurrency int) eventcfg.SQSConfigEnv {
	env := base
	env.QueueURL = queueURL
	if concurrency > 0 {
		env.Concurrency = concurrency
	}
	if env.MaxReceiveCount <= 0 {
		env.MaxReceiveCount = dlqForwardReceiveCount
	}
	if env.DrainTimeout <= 0 {
		env.DrainTimeout = sqsDrainTimeout
	}
	if env.HandlerTimeout <= 0 {
		env.HandlerTimeout = sqsHandlerTimeout
	}
	if env.QueueDepthInterval <= 0 {
		env.QueueDepthInterval = sqsQueueDepthInterval
	}
	return env
}

// buildSQSConsumer constructs a platform-events SQS consumer with
// events.GlueDecodeCodec (strips the 18-byte Glue header; no registry client
// required) and optional DLQ forwarding. Without a DLQ a malformed body is
// deleted and only logged, silently dropping a lifecycle event. dlq is nil
// only in tests that exercise decoding alone.
func buildSQSConsumer(env eventcfg.SQSConfigEnv, client events.SQSClientLike, handler events.Handler, dlq events.DLQPublisher, log port.Logger) (events.Consumer, error) {
	opts := append(eventcfg.SQSConsumerOptions(env), events.WithConsumerCodec(events.GlueDecodeCodec{}))
	if dlq != nil {
		opts = append(opts, events.WithDLQForwarding(dlq))
	}
	return events.NewSQSConsumerWithClient(eventcfg.SQSConfigFromEnv(env, log), client, handler, opts...)
}

// instrumentedHandler wraps an SQS handler in a "consumer.<event_type>" span
// (OBS-7/OBS-9), a child of platform-events' sqs.receive consumer span. The
// publish span belongs to the outbox runner; this span adds a link to the
// originating request using the trace_id/correlation_id stamped on the envelope
// by eventbus/publisher.go. queue is the messaging.destination.name attribute.
func instrumentedHandler(queue string, h events.Handler) events.Handler {
	return func(ctx context.Context, env events.Envelope[json.RawMessage]) error {
		link := port.SpanContext{TraceID: env.TraceID, SpanID: env.CorrelationID}
		ctx, endSpan := port.WrapConsumerSpan(ctx, "consumer."+env.Type, queue, link)
		err := h(ctx, env)
		endSpan(err)
		return err
	}
}

// validateConsumed checks each inbound envelope's (already Glue-decoded)
// payload against the embedded schema for env.Type before h runs. This is
// the consumer's own contract — what this service's asyncapi.yaml says it
// relies on — not the producer's Glue schema, so it needs no Glue call and
// keeps working through a Glue outage.
//
// An event type with no embedded schema passes through untouched (the
// Validator returns nil for it), so ackUnknown's forward-compat path still
// sees it. A violation is logged, counted as
// notification_router_consumed_event_rejected_total{reason="schema_invalid"},
// and returned as errSchemaViolation for the DLQ router.
func validateConsumed(h events.Handler, v Validator, log port.Logger) events.Handler {
	return func(ctx context.Context, env events.Envelope[json.RawMessage]) error {
		err := v.Validate(env.Type, env.Payload)
		if err == nil {
			return h(ctx, env)
		}
		metrics.IncConsumedEventRejected(env.Type, schemaViolationReason)
		if log != nil {
			log.Warn("consumed event violates its embedded schema — rejecting to DLQ",
				map[string]any{
					"event_id":   env.ID,
					"event_type": env.Type,
					"source":     env.Source,
					"error":      err.Error(),
				})
		}
		return fmt.Errorf("%w: %w", errSchemaViolation, err)
	}
}

// dlqReason reports whether err is a permanent reject that belongs in the
// DLQ now rather than after maxReceiveCount retries, and under which reason.
func dlqReason(err error) (string, bool) {
	switch {
	case errors.Is(err, errSchemaViolation):
		return schemaViolationReason, true
	case errors.Is(err, domain.ErrSchemaInvalid):
		return schemaViolationReason, true
	default:
		return "", false
	}
}

// routeRejectsToDLQ forwards a message whose handler returned a permanent
// reject (see dlqReason) straight to its queue's DLQ and acks it, instead of
// burning the full retry budget. What is forwarded is the original transport
// message (raw body and message attributes, from
// events.SourceMessageFromContext) so the DLQ copy can be redriven unchanged.
// platform-events counts the forward in platform_dlq_messages_total.
//
// If the source message is unavailable or the DLQ send fails, the original
// error is returned, so the message stays on the queue: the consumer's own
// over-threshold forwarding and SQS redrive remain the backstop.
func routeRejectsToDLQ(h events.Handler, dlq events.DLQPublisher, log port.Logger) events.Handler {
	return func(ctx context.Context, env events.Envelope[json.RawMessage]) error {
		err := h(ctx, env)
		reason, ok := dlqReason(err)
		if !ok {
			return err
		}
		src, ok := events.SourceMessageFromContext(ctx)
		if !ok {
			return err
		}
		if sErr := dlq.SendToDLQ(ctx, src.QueueURL, src.Body, maps.Clone(src.Attributes), reason); sErr != nil {
			if log != nil {
				log.Warn("DLQ send failed — message stays on the queue for retry and redrive",
					map[string]any{
						"event_id":   env.ID,
						"event_type": env.Type,
						"reason":     reason,
						"queue_url":  src.QueueURL,
						"error":      sErr.Error(),
					})
			}
			return err
		}
		return nil
	}
}

// requireDLQ resolves queueURL's DLQ at startup. A queue with no usable
// RedrivePolicy is a deployment error — without a DLQ dead-letters are lost.
// A transient failure is logged and startup continues; the publisher resolves
// again on the first forward.
func requireDLQ(ctx context.Context, dlq events.DLQPublisher, queueURL string, log port.Logger) error {
	rctx, cancel := context.WithTimeout(ctx, dlqStartupTimeout)
	defer cancel()
	dlqURL, err := dlq.ResolveDLQ(rctx, queueURL)
	switch {
	case err == nil:
		if log != nil {
			log.Info("DLQ forwarding wired", map[string]any{"queue_url": queueURL, "dlq_url": dlqURL})
		}
		return nil
	case errors.Is(err, events.ErrDLQNotConfigured), errors.Is(err, events.ErrDLQInvalidRedrivePolicy):
		return fmt.Errorf("queue %s has no usable RedrivePolicy, so dead-lettered messages would be lost: %w", queueURL, err)
	default:
		if log != nil {
			log.Warn("could not resolve DLQ at startup; forwards will resolve it again",
				map[string]any{"queue_url": queueURL, "error": err.Error()})
		}
		return nil
	}
}

// inboundHandler composes the full inbound pipeline for one queue, outermost
// first: DLQ routing (permanent rejects → DLQ + ack) → consumer span +
// queue context (instrumentedHandler) → consumed-schema validation → the
// consumer's own Handle. platform-events' consumer counts every delivery in
// platform_messages_*. A permanent reject is counted once at the reject site
// (notification_router_consumed_event_rejected_total{reason}) and its forward
// once by platform-events (platform_dlq_messages_total).
func inboundHandler(queue string, h events.Handler, v Validator, dlq events.DLQPublisher, log port.Logger) events.Handler {
	return routeRejectsToDLQ(instrumentedHandler(queue, validateConsumed(h, v, log)), dlq, log)
}

// ── Public API ────────────────────────────────────────────────────────────────

// EnvForQueue is sqsEnvForQueue: one queue's consumer env with this service's
// defaults.
func EnvForQueue(base eventcfg.SQSConfigEnv, queueURL string, concurrency int) eventcfg.SQSConfigEnv {
	return sqsEnvForQueue(base, queueURL, concurrency)
}

// NewConsumer is buildSQSConsumer: a platform-events SQS consumer with this
// service's codec and DLQ forwarding.
func NewConsumer(env eventcfg.SQSConfigEnv, client events.SQSClientLike, handler events.Handler, dlq events.DLQPublisher, log port.Logger) (events.Consumer, error) {
	return buildSQSConsumer(env, client, handler, dlq, log)
}

// Handler is the full inbound pipeline for one queue: DLQ routing →
// consumer span → consumed-schema validation → the consumer's Handle.
// Every call site in cmd/router/main.go must use this, never a bare
// consumer.Handle, so schema validation and DLQ routing are never omitted.
func Handler(queue string, h events.Handler, v Validator, dlq events.DLQPublisher, log port.Logger) events.Handler {
	return inboundHandler(queue, h, v, dlq, log)
}

// RequireDLQ resolves queueURL's DLQ at startup and returns an error when
// no usable RedrivePolicy is configured.
func RequireDLQ(ctx context.Context, dlq events.DLQPublisher, queueURL string, log port.Logger) error {
	return requireDLQ(ctx, dlq, queueURL, log)
}
