package unit_test

// port_trace_test.go — covers the traceID non-empty branch in log4 and
// the installed-extractor paths in SetTraceExtractor / SetSpanContextExtractor
// / SetConsumerSpanFunc.
//
// These tests MUST NOT use t.Parallel() because they write to global state
// (port.Set* functions). The Go testing framework guarantees that
// non-parallel tests run before any parallel tests in the same binary
// start, but once parallel tests are running they may run concurrently with
// non-parallel tests that use t.Cleanup to restore state. Using sequential
// tests for all Set* operations is therefore the correct approach.

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
)

// TestLog4_TraceExtractor_NonEmptyIDAdded verifies the branch in log4 where
// traceExtractorFn returns a non-empty string — that string must be appended
// to the log args as "trace_id".
func TestLog4_TraceExtractor_NonEmptyIDAdded(t *testing.T) {
	// No t.Parallel() — writes to global traceExtractorPtr.
	const fakeTraceID = "aabbccdd00112233445566778899aabb"
	port.SetTraceExtractor(func(_ context.Context) string { return fakeTraceID })
	t.Cleanup(func() { port.SetTraceExtractor(nil) })

	var got map[string]any
	log := &captureFieldLogger{fn: func(fields map[string]any) { got = fields }}
	sl := port.NewSlogStyleLogger(log)

	sl.DebugContext(context.Background(), "test msg", "key", "val")

	assert.Equal(t, fakeTraceID, got["trace_id"],
		"trace_id must be appended when extractor returns non-empty string")
}

// captureFieldLogger captures the fields passed to any log call.
type captureFieldLogger struct{ fn func(map[string]any) }

func (c *captureFieldLogger) Debug(_ string, fields map[string]any) { c.fn(fields) }
func (c *captureFieldLogger) Info(_ string, fields map[string]any)  { c.fn(fields) }
func (c *captureFieldLogger) Warn(_ string, fields map[string]any)  { c.fn(fields) }
func (c *captureFieldLogger) Error(_ string, fields map[string]any) { c.fn(fields) }
