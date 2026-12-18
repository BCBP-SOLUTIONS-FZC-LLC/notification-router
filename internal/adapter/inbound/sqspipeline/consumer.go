// Package sqspipeline is the inbound SQS pipeline every queue of this
// service runs: consumer construction with its defaults (DLQ forwarding,
// receive count, drain/handler timeouts, queue-depth sampling, Glue decode),
// the permanent-reject DLQ shortcut, and the consumer span. It lives outside
// cmd/router so integration tests can run the production pipeline against a
// real SQS (floci).
package sqspipeline

import (
	"context"
	"encoding/json"
	"time"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	eventcfg "github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/config"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
)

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
	// visibility timeout so a hung handler fails and is retried instead of
	// hiding its message indefinitely.
	sqsHandlerTimeout = 20 * time.Second
	// sqsQueueDepthInterval enables platform-events' queue/DLQ depth sampler
	// (one GetQueueAttributes per queue per replica per interval).
	sqsQueueDepthInterval = 60 * time.Second
)

// sqsEnvForQueue copies the shared LoadSQS() values onto one inbound queue,
// then overlays that queue's URL and concurrency. An unset max receive count
// becomes dlqForwardReceiveCount; unset drain and handler timeouts become
// their package defaults; the queue-depth sampler runs every
// sqsQueueDepthInterval.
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
// events.GlueDecodeCodec (strips the 18-byte Glue header; no registry
// client required) and optional DLQ forwarding. Without a DLQ a malformed
// body is deleted and only logged, silently dropping a lifecycle event.
// dlq is nil only in tests that exercise decoding alone.
func buildSQSConsumer(env eventcfg.SQSConfigEnv, client events.SQSClientLike, handler events.Handler, dlq events.DLQPublisher, log port.Logger) (events.Consumer, error) {
	opts := append(eventcfg.SQSConsumerOptions(env), events.WithConsumerCodec(events.GlueDecodeCodec{}))
	if dlq != nil {
		opts = append(opts, events.WithDLQForwarding(dlq))
	}
	return events.NewSQSConsumerWithClient(eventcfg.SQSConfigFromEnv(env, log), client, handler, opts...)
}

// instrumentedHandler wraps an SQS handler in a "consumer.<event_type>"
// span, a child of platform-events' sqs.receive consumer span. The
// publish span belongs to the outbox runner; this span adds a link to the
// originating request using the trace_id/correlation_id stamped on the
// envelope by eventbus/publisher.go. queue is the
// messaging.destination.name attribute.
func instrumentedHandler(queue string, h events.Handler) events.Handler {
	return func(ctx context.Context, env events.Envelope[json.RawMessage]) error {
		link := port.SpanContext{TraceID: env.TraceID, SpanID: env.CorrelationID}
		ctx, endSpan := port.WrapConsumerSpan(ctx, "consumer."+env.Type, queue, link)
		err := h(ctx, env)
		endSpan(err)
		return err
	}
}

// EnvForQueue is sqsEnvForQueue: one queue's consumer env with this
// service's defaults.
func EnvForQueue(base eventcfg.SQSConfigEnv, queueURL string, concurrency int) eventcfg.SQSConfigEnv {
	return sqsEnvForQueue(base, queueURL, concurrency)
}

// NewConsumer is buildSQSConsumer: a platform-events SQS consumer with this
// service's codec and DLQ forwarding.
func NewConsumer(env eventcfg.SQSConfigEnv, client events.SQSClientLike, handler events.Handler, dlq events.DLQPublisher, log port.Logger) (events.Consumer, error) {
	return buildSQSConsumer(env, client, handler, dlq, log)
}

// InstrumentedHandler is instrumentedHandler: wraps a handler in a
// consumer OTel span.
func InstrumentedHandler(queue string, h events.Handler) events.Handler {
	return instrumentedHandler(queue, h)
}
