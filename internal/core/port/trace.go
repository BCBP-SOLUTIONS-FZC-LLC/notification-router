package port

import (
	"context"
	"sync/atomic"
)

// SpanContext holds the OTel trace and span IDs of the active span as plain
// hex strings. Outbound adapters that need to stamp correlation IDs on
// outbox envelopes (eventbus/publisher.go) use this type instead of importing
// the OTel trace API — the concrete extraction is installed by the composition
// root (cmd/) after gincommon.InitTracingWithConfig.
type SpanContext struct {
	TraceID string // 32-hex trace ID; empty when no active span
	SpanID  string // 16-hex span ID; empty when no active span
}

// spanContextExtractorPtr stores the extractor atomically so concurrent reads
// and writes (e.g. during tests) are safe.
var spanContextExtractorPtr atomic.Pointer[func(context.Context) SpanContext]

// SetSpanContextExtractor installs the OTel span-context extractor. Call
// once from cmd/router/main.go after gincommon.InitTracingWithConfig has
// installed the global tracer provider. Safe for concurrent use.
func SetSpanContextExtractor(fn func(context.Context) SpanContext) {
	if fn == nil {
		spanContextExtractorPtr.Store(nil)
	} else {
		spanContextExtractorPtr.Store(&fn)
	}
}

// SpanContextFromContext returns the active OTel span context for ctx as
// plain strings. Returns a zero SpanContext when no extractor is installed
// or when there is no active span.
func SpanContextFromContext(ctx context.Context) SpanContext {
	if p := spanContextExtractorPtr.Load(); p != nil {
		return (*p)(ctx)
	}
	return SpanContext{}
}

// ConsumerSpanFunc wraps one SQS message handler invocation in a trace span.
// name is the span name (e.g. "consumer.PasswordReset"), queue is the
// messaging.destination.name attribute, and link carries the publisher's
// trace/span IDs to link back to the originating request. The returned
// context carries the new child span; calling end(err) records the error
// (if non-nil) and closes the span.
//
// The concrete implementation is installed by cmd/router after
// gincommon.InitTracingWithConfig, keeping the OTel trace API out of
// internal adapters.
type ConsumerSpanFunc func(ctx context.Context, name, queue string, link SpanContext) (context.Context, func(error))

// consumerSpanPtr stores the ConsumerSpanFunc atomically.
var consumerSpanPtr atomic.Pointer[ConsumerSpanFunc]

// SetConsumerSpanFunc installs the OTel span wrapper for SQS consumer
// handlers. Call once from cmd/router/main.go after
// gincommon.InitTracingWithConfig. Safe for concurrent use.
func SetConsumerSpanFunc(fn ConsumerSpanFunc) {
	if fn == nil {
		consumerSpanPtr.Store(nil)
	} else {
		consumerSpanPtr.Store(&fn)
	}
}

// WrapConsumerSpan starts a trace span for one SQS handler invocation and
// returns the enriched context plus an end function. When no
// ConsumerSpanFunc is installed (tests), ctx is returned unchanged and end
// is a no-op.
func WrapConsumerSpan(ctx context.Context, name, queue string, link SpanContext) (context.Context, func(error)) {
	if p := consumerSpanPtr.Load(); p != nil {
		return (*p)(ctx, name, queue, link)
	}
	return ctx, func(error) {}
}
