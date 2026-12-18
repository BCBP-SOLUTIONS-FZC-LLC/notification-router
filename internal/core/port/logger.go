package port

import (
	"context"
	"log/slog"
	"sync/atomic"
)

// Logger is the structured logging port used throughout the notification-router
// service: core services, SQS consumers, outbound HTTP clients, and the outbox
// relay all write through this interface. Its shape matches platform-gincommon's
// own Logger exactly (Debug/Info/Warn/Error(msg, fields)) so the single
// Zap-backed logger built once in cmd/router/main.go via
// platform-gincommon/v2's logger.NewLogger satisfies it directly — no adapter
// needed at the composition root.
type Logger interface {
	Debug(msg string, fields map[string]any)
	Info(msg string, fields map[string]any)
	Warn(msg string, fields map[string]any)
	Error(msg string, fields map[string]any)
}

// traceExtractorFn is installed once at startup by cmd/router/main.go via
// SetTraceExtractor, after gincommon.InitTracingWithConfig has registered the
// global OTel tracer provider. The function extracts a trace ID string from a
// context the OTel tracer has already populated, so the OTel import stays in
// cmd/ and not in this package. The nil zero value is safe — *Context log
// variants simply omit the trace_id field.
// traceExtractorPtr stores the traceExtractorFn as a pointer so it can be
// read and written atomically, making SetTraceExtractor / traceExtractorFn
// reads safe for concurrent use in tests (and in production during graceful
// shutdown). The zero value (nil pointer) means no extractor is installed.
var traceExtractorPtr atomic.Pointer[func(context.Context) string]

// traceExtractorFn reads the current extractor without a race.
func traceExtractorFn(ctx context.Context) string {
	if p := traceExtractorPtr.Load(); p != nil {
		return (*p)(ctx)
	}
	return ""
}

// SetTraceExtractor installs the function used by all SlogStyleLogger
// instances to enrich *Context log calls with a trace_id field. Call once from
// cmd/router/main.go after gincommon.InitTracingWithConfig. Safe for concurrent
// use; the update is atomic.
func SetTraceExtractor(fn func(context.Context) string) {
	if fn == nil {
		traceExtractorPtr.Store(nil)
	} else {
		traceExtractorPtr.Store(&fn)
	}
}

// SlogStyleLogger adapts a Logger to log/slog's call conventions — both the
// plain (msg, "key", val, ...) and *Context (ctx, msg, "key", val, ...) forms
// — so every call site written against *slog.Logger keeps its existing syntax
// after switching from slog.Default() to a shared Logger. The *Context
// variants additionally attach the request's OTel trace_id, when present, as
// a field, via the traceExtractorFn injected by SetTraceExtractor.
//
// The zero value is safe and is a no-op — log calls never fall through to
// slog.Default(). Production wiring always injects the Zap logger from
// platform-gincommon's logger.NewLogger. Tests that omit a logger emit nothing.
type SlogStyleLogger struct {
	log Logger
}

// NewSlogStyleLogger wraps log for slog-style call sites. A nil log behaves
// exactly like the zero value (no-op; never delegates to slog.Default()).
func NewSlogStyleLogger(log Logger) SlogStyleLogger {
	return SlogStyleLogger{log: log}
}

func (s SlogStyleLogger) Debug(msg string, args ...any) {
	s.log4(context.Background(), slog.LevelDebug, msg, args, false)
}
func (s SlogStyleLogger) Info(msg string, args ...any) {
	s.log4(context.Background(), slog.LevelInfo, msg, args, false)
}
func (s SlogStyleLogger) Warn(msg string, args ...any) {
	s.log4(context.Background(), slog.LevelWarn, msg, args, false)
}
func (s SlogStyleLogger) Error(msg string, args ...any) {
	s.log4(context.Background(), slog.LevelError, msg, args, false)
}

func (s SlogStyleLogger) DebugContext(ctx context.Context, msg string, args ...any) {
	s.log4(ctx, slog.LevelDebug, msg, args, true)
}
func (s SlogStyleLogger) InfoContext(ctx context.Context, msg string, args ...any) {
	s.log4(ctx, slog.LevelInfo, msg, args, true)
}
func (s SlogStyleLogger) WarnContext(ctx context.Context, msg string, args ...any) {
	s.log4(ctx, slog.LevelWarn, msg, args, true)
}
func (s SlogStyleLogger) ErrorContext(ctx context.Context, msg string, args ...any) {
	s.log4(ctx, slog.LevelError, msg, args, true)
}

func (s SlogStyleLogger) log4(ctx context.Context, level slog.Level, msg string, args []any, withCtx bool) {
	if withCtx {
		if id := traceExtractorFn(ctx); id != "" {
			args = append(append([]any{}, args...), "trace_id", id)
		}
	}
	if s.log == nil {
		return
	}
	fields := kvToFields(args)
	switch level {
	case slog.LevelDebug:
		s.log.Debug(msg, fields)
	case slog.LevelInfo:
		s.log.Info(msg, fields)
	case slog.LevelWarn:
		s.log.Warn(msg, fields)
	case slog.LevelError:
		s.log.Error(msg, fields)
	default:
		s.log.Error(msg, fields)
	}
}

// Fields pairs slog-style key/value args into the map shape Logger expects.
// Used by outbound adapters that write Warn("msg", "k", v) while holding a
// gincommon Zap logger.
func Fields(kv ...any) map[string]any {
	return kvToFields(kv)
}

// kvToFields pairs alternating string-key/value slog-style args into a map.
// A trailing unpaired argument or a non-string key is dropped rather than
// panicking.
func kvToFields(args []any) map[string]any {
	fields := make(map[string]any, len(args)/2)
	for i := 0; i+1 < len(args); i += 2 {
		if key, ok := args[i].(string); ok {
			fields[key] = args[i+1]
		}
	}
	return fields
}
