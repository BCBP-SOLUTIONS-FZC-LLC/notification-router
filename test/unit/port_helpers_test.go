package unit_test

import (
	"context"
	"strings"
	"testing"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// fakeTx — minimal pgx.Tx stub for context-round-trip tests
// ---------------------------------------------------------------------------

// fakeTx implements pgx.Tx with all methods as no-ops. It is used only to
// verify that WithTx / TxFromContext can store and retrieve a pgx.Tx value.
type fakeTx struct{}

func (f *fakeTx) Begin(ctx context.Context) (pgx.Tx, error) { return f, nil }
func (f *fakeTx) Commit(ctx context.Context) error          { return nil }
func (f *fakeTx) Rollback(ctx context.Context) error        { return nil }
func (f *fakeTx) Conn() *pgx.Conn                           { return nil }
func (f *fakeTx) LargeObjects() pgx.LargeObjects            { return pgx.LargeObjects{} }
func (f *fakeTx) Prepare(ctx context.Context, name, sql string) (*pgconn.StatementDescription, error) {
	return nil, nil
}
func (f *fakeTx) Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error) {
	return pgconn.CommandTag{}, nil
}
func (f *fakeTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	return nil, nil
}
func (f *fakeTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	return nil
}
func (f *fakeTx) CopyFrom(ctx context.Context, tableName pgx.Identifier, columnNames []string, rowSrc pgx.CopyFromSource) (int64, error) {
	return 0, nil
}
func (f *fakeTx) SendBatch(ctx context.Context, b *pgx.Batch) pgx.BatchResults {
	return nil
}

// ---------------------------------------------------------------------------
// fakePublisher — minimal EventPublisher stub
// ---------------------------------------------------------------------------

type fakePublisher struct{}

func (f *fakePublisher) Enqueue(_ context.Context, _ domain.DomainEvent) error { return nil }
func (f *fakePublisher) EnqueueOrdered(_ context.Context, _ domain.DomainEvent, _ string) error {
	return nil
}

// ---------------------------------------------------------------------------
// WithTx / TxFromContext
// ---------------------------------------------------------------------------

func TestWithTx_RoundTrip(t *testing.T) {
	t.Parallel()

	tx := &fakeTx{}
	ctx := port.WithTx(context.Background(), tx)

	got, ok := port.TxFromContext(ctx)
	require.True(t, ok, "TxFromContext must return ok=true when tx was stored")
	assert.Same(t, tx, got.(*fakeTx), "TxFromContext must return the exact tx stored by WithTx")
}

func TestWithTx_MissingReturnsFalse(t *testing.T) {
	t.Parallel()

	got, ok := port.TxFromContext(context.Background())
	assert.False(t, ok, "TxFromContext must return ok=false when no tx is stored")
	assert.Nil(t, got, "TxFromContext must return nil tx when none stored")
}

func TestWithTx_ChildContextInherits(t *testing.T) {
	t.Parallel()

	tx := &fakeTx{}
	parent := port.WithTx(context.Background(), tx)
	child := context.WithValue(parent, struct{ k string }{"other"}, "val")

	got, ok := port.TxFromContext(child)
	require.True(t, ok)
	assert.Same(t, tx, got.(*fakeTx))
}

func TestWithTx_OverrideReplacesValue(t *testing.T) {
	t.Parallel()

	tx1 := &fakeTx{}
	tx2 := &fakeTx{}
	ctx := port.WithTx(context.Background(), tx1)
	ctx = port.WithTx(ctx, tx2)

	got, ok := port.TxFromContext(ctx)
	require.True(t, ok)
	assert.Same(t, tx2, got.(*fakeTx), "second WithTx must shadow the first")
}

// ---------------------------------------------------------------------------
// WithTenant / TenantFromContext
// ---------------------------------------------------------------------------

func TestWithTenant_RoundTrip(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()
	ctx := port.WithTenant(context.Background(), tenantID)

	got, ok := port.TenantFromContext(ctx)
	require.True(t, ok, "TenantFromContext must return ok=true when tenant was stored")
	assert.Equal(t, tenantID, got)
}

func TestWithTenant_MissingReturnsNilAndFalse(t *testing.T) {
	t.Parallel()

	got, ok := port.TenantFromContext(context.Background())
	assert.False(t, ok, "TenantFromContext must return ok=false when no tenant is stored")
	assert.Equal(t, uuid.Nil, got, "TenantFromContext must return uuid.Nil when none stored")
}

func TestWithTenant_NilUUIDIsStored(t *testing.T) {
	t.Parallel()

	// Storing uuid.Nil is valid — the caller is responsible for passing a
	// meaningful ID; the context key mechanism must not special-case uuid.Nil.
	ctx := port.WithTenant(context.Background(), uuid.Nil)

	got, ok := port.TenantFromContext(ctx)
	require.True(t, ok, "uuid.Nil should still result in ok=true")
	assert.Equal(t, uuid.Nil, got)
}

func TestWithTenant_OverrideReplacesValue(t *testing.T) {
	t.Parallel()

	id1 := uuid.New()
	id2 := uuid.New()
	ctx := port.WithTenant(context.Background(), id1)
	ctx = port.WithTenant(ctx, id2)

	got, ok := port.TenantFromContext(ctx)
	require.True(t, ok)
	assert.Equal(t, id2, got, "second WithTenant must shadow the first")
}

// ---------------------------------------------------------------------------
// WithEventPublisher / EventPublisherFromContext
// ---------------------------------------------------------------------------

func TestWithEventPublisher_RoundTrip(t *testing.T) {
	t.Parallel()

	pub := &fakePublisher{}
	ctx := port.WithEventPublisher(context.Background(), pub)

	got, ok := port.EventPublisherFromContext(ctx)
	require.True(t, ok, "EventPublisherFromContext must return ok=true when publisher was stored")
	assert.Equal(t, pub, got)
}

func TestWithEventPublisher_MissingReturnsNilAndFalse(t *testing.T) {
	t.Parallel()

	got, ok := port.EventPublisherFromContext(context.Background())
	assert.False(t, ok, "EventPublisherFromContext must return ok=false when none stored")
	assert.Nil(t, got)
}

func TestWithEventPublisher_OverrideReplacesValue(t *testing.T) {
	t.Parallel()

	pub1 := &fakePublisher{}
	pub2 := &fakePublisher{}
	ctx := port.WithEventPublisher(context.Background(), pub1)
	ctx = port.WithEventPublisher(ctx, pub2)

	got, ok := port.EventPublisherFromContext(ctx)
	require.True(t, ok)
	assert.Equal(t, pub2, got, "second WithEventPublisher must shadow the first")
}

// ---------------------------------------------------------------------------
// SetTraceExtractor / traceExtractorFn
// ---------------------------------------------------------------------------

func TestSetTraceExtractor_NilExtractorIsSafe(t *testing.T) {

	// Install nil — subsequent SlogStyleLogger calls must not panic.
	port.SetTraceExtractor(nil)

	log := port.NewSlogStyleLogger(nil)
	assert.NotPanics(t, func() {
		log.DebugContext(context.Background(), "msg", "k", "v")
		log.InfoContext(context.Background(), "msg")
		log.WarnContext(context.Background(), "msg")
		log.ErrorContext(context.Background(), "msg")
	})
}

// ---------------------------------------------------------------------------
// SetConsumerSpanFunc / WrapConsumerSpan
// ---------------------------------------------------------------------------

func TestWrapConsumerSpan_NilFuncReturnsUnchangedCtxAndNoop(t *testing.T) {

	port.SetConsumerSpanFunc(nil)

	base := context.Background()
	got, end := port.WrapConsumerSpan(base, "consumer.Test", "test-queue", port.SpanContext{})

	assert.Equal(t, base, got, "ctx must be returned unchanged when no ConsumerSpanFunc installed")
	require.NotNil(t, end, "end func must never be nil")
	assert.NotPanics(t, func() { end(nil) }, "noop end must not panic on nil error")
	assert.NotPanics(t, func() { end(assert.AnError) }, "noop end must not panic on non-nil error")
}

func TestWrapConsumerSpan_InstalledFuncIsCalled(t *testing.T) {

	called := false
	port.SetConsumerSpanFunc(func(ctx context.Context, name, queue string, link port.SpanContext) (context.Context, func(error)) {
		called = true
		assert.Equal(t, "consumer.PasswordReset", name)
		assert.Equal(t, "auth-notification-q", queue)
		return ctx, func(error) {}
	})

	t.Cleanup(func() { port.SetConsumerSpanFunc(nil) })

	_, end := port.WrapConsumerSpan(context.Background(), "consumer.PasswordReset", "auth-notification-q", port.SpanContext{})
	require.NotNil(t, end)
	assert.True(t, called, "installed ConsumerSpanFunc must be called by WrapConsumerSpan")
}

// ---------------------------------------------------------------------------
// SetSpanContextExtractor / SpanContextFromContext
// ---------------------------------------------------------------------------

func TestSpanContextFromContext_NilExtractorReturnsZero(t *testing.T) {

	port.SetSpanContextExtractor(nil)

	sc := port.SpanContextFromContext(context.Background())
	assert.Equal(t, port.SpanContext{}, sc, "nil extractor must return zero SpanContext")
	assert.Empty(t, sc.TraceID)
	assert.Empty(t, sc.SpanID)
}

func TestSpanContextFromContext_InstalledExtractorIsCalled(t *testing.T) {

	want := port.SpanContext{TraceID: "aabbccdd" + strings.Repeat("0", 24), SpanID: "1122334455667788"}
	port.SetSpanContextExtractor(func(_ context.Context) port.SpanContext {
		return want
	})

	t.Cleanup(func() { port.SetSpanContextExtractor(nil) })

	got := port.SpanContextFromContext(context.Background())
	assert.Equal(t, want, got)
}

// ---------------------------------------------------------------------------
// SlogStyleLogger — no panic contract
// ---------------------------------------------------------------------------

// captureLogger is a Logger implementation that records calls for assertions.
type captureLogger struct {
	debugCalls []string
	infoCalls  []string
	warnCalls  []string
	errorCalls []string
}

func (c *captureLogger) Debug(msg string, _ map[string]any) { c.debugCalls = append(c.debugCalls, msg) }
func (c *captureLogger) Info(msg string, _ map[string]any)  { c.infoCalls = append(c.infoCalls, msg) }
func (c *captureLogger) Warn(msg string, _ map[string]any)  { c.warnCalls = append(c.warnCalls, msg) }
func (c *captureLogger) Error(msg string, _ map[string]any) { c.errorCalls = append(c.errorCalls, msg) }

func TestSlogStyleLogger_NilLogNoPanic(t *testing.T) {
	t.Parallel()

	log := port.NewSlogStyleLogger(nil)

	assert.NotPanics(t, func() {
		log.Debug("debug msg")
		log.Info("info msg", "k", "v")
		log.Warn("warn msg", "a", 1, "b", 2)
		log.Error("error msg")
		log.DebugContext(context.Background(), "debug ctx")
		log.InfoContext(context.Background(), "info ctx", "key", "val")
		log.WarnContext(context.Background(), "warn ctx")
		log.ErrorContext(context.Background(), "error ctx")
	})
}

func TestSlogStyleLogger_DelegatesLevelsCorrectly(t *testing.T) {
	t.Parallel()

	cap := &captureLogger{}
	log := port.NewSlogStyleLogger(cap)

	log.Debug("d")
	log.Info("i")
	log.Warn("w")
	log.Error("e")

	require.Len(t, cap.debugCalls, 1)
	require.Len(t, cap.infoCalls, 1)
	require.Len(t, cap.warnCalls, 1)
	require.Len(t, cap.errorCalls, 1)
	assert.Equal(t, "d", cap.debugCalls[0])
	assert.Equal(t, "i", cap.infoCalls[0])
	assert.Equal(t, "w", cap.warnCalls[0])
	assert.Equal(t, "e", cap.errorCalls[0])
}

func TestSlogStyleLogger_ContextMethodsDelegateCorrectly(t *testing.T) {
	t.Parallel()

	cap := &captureLogger{}
	log := port.NewSlogStyleLogger(cap)
	ctx := context.Background()

	log.DebugContext(ctx, "dc")
	log.InfoContext(ctx, "ic")
	log.WarnContext(ctx, "wc")
	log.ErrorContext(ctx, "ec")

	require.Len(t, cap.debugCalls, 1)
	require.Len(t, cap.infoCalls, 1)
	require.Len(t, cap.warnCalls, 1)
	require.Len(t, cap.errorCalls, 1)
}

func TestSlogStyleLogger_TraceExtractorAddsTraceID(t *testing.T) {
	// No t.Parallel() — SetTraceExtractor mutates global state.
	const traceID = "trace-abc-123"
	port.SetTraceExtractor(func(_ context.Context) string { return traceID })
	t.Cleanup(func() { port.SetTraceExtractor(nil) })

	var capturedFields map[string]any
	log := port.NewSlogStyleLogger(&capturingLogger{fn: func(fields map[string]any) {
		capturedFields = fields
	}})

	log.InfoContext(context.Background(), "msg with trace")
	require.NotNil(t, capturedFields)
	assert.Equal(t, traceID, capturedFields["trace_id"],
		"trace_id must be injected when trace extractor returns non-empty string")
}

func TestSlogStyleLogger_TraceExtractorEmptyIDNotAdded(t *testing.T) {
	// No t.Parallel() — SetTraceExtractor mutates global state.
	port.SetTraceExtractor(func(_ context.Context) string { return "" })
	t.Cleanup(func() { port.SetTraceExtractor(nil) })

	var capturedFields map[string]any
	log := port.NewSlogStyleLogger(&capturingLogger{fn: func(fields map[string]any) {
		capturedFields = fields
	}})

	log.InfoContext(context.Background(), "msg without trace")
	assert.NotContains(t, capturedFields, "trace_id",
		"trace_id must not be added when extractor returns empty string")
}

func TestSlogStyleLogger_PlainCallNoTraceID(t *testing.T) {
	// No t.Parallel() — SetTraceExtractor mutates global state.
	// Even with a trace extractor installed, plain (non-Context) calls must
	// not add trace_id.
	port.SetTraceExtractor(func(_ context.Context) string { return "some-trace" })
	t.Cleanup(func() { port.SetTraceExtractor(nil) })

	var capturedFields map[string]any
	log := port.NewSlogStyleLogger(&capturingLogger{fn: func(fields map[string]any) {
		capturedFields = fields
	}})

	log.Info("plain msg", "foo", "bar")
	assert.NotContains(t, capturedFields, "trace_id",
		"plain Info must not inject trace_id even when extractor is installed")
}

// capturingLogger is a Logger that invokes fn for every log call with the
// fields map, enabling assertions on what fields were forwarded.
type capturingLogger struct {
	fn func(map[string]any)
}

func (c *capturingLogger) Debug(_ string, f map[string]any) { c.fn(f) }
func (c *capturingLogger) Info(_ string, f map[string]any)  { c.fn(f) }
func (c *capturingLogger) Warn(_ string, f map[string]any)  { c.fn(f) }
func (c *capturingLogger) Error(_ string, f map[string]any) { c.fn(f) }

// ---------------------------------------------------------------------------
// port.Fields helper
// ---------------------------------------------------------------------------

func TestFields_BuildsMapCorrectly(t *testing.T) {
	t.Parallel()

	got := port.Fields("a", 1, "b", "two", "c", true)
	assert.Equal(t, map[string]any{
		"a": 1,
		"b": "two",
		"c": true,
	}, got)
}

func TestFields_EmptyArgsReturnsEmptyMap(t *testing.T) {
	t.Parallel()

	got := port.Fields()
	assert.NotNil(t, got)
	assert.Empty(t, got)
}

func TestFields_OddArgDropsTrailing(t *testing.T) {
	t.Parallel()

	// "a" has a value but "orphan" has no pair — it must be silently dropped.
	got := port.Fields("a", 42, "orphan")
	assert.Equal(t, map[string]any{"a": 42}, got,
		"trailing unpaired arg must be dropped, not panic")
}

func TestFields_NonStringKeyDropped(t *testing.T) {
	t.Parallel()

	// 123 (int) is not a valid string key — the pair must be skipped.
	got := port.Fields(123, "skipped", "valid", "kept")
	assert.Equal(t, map[string]any{"valid": "kept"}, got,
		"non-string key pair must be dropped, not panic")
}

// ---------------------------------------------------------------------------
// Cache key helpers
// ---------------------------------------------------------------------------

func TestCacheKey_TenantCacheKey(t *testing.T) {
	t.Parallel()

	id := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	key := port.TenantCacheKey(id)

	assert.True(t, strings.HasPrefix(key, "notif:tenant:"),
		"TenantCacheKey must start with notif:tenant:")
	assert.Contains(t, key, id.String())
}

func TestCacheKey_RosterCacheKey(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()

	tests := []struct{ role, suffix string }{
		{"admin", "admin"},
		{"billing_manager", "billing_manager"},
		{"dept:abc-123", "dept:abc-123"},
	}

	for _, tc := range tests {
		t.Run(tc.role, func(t *testing.T) {
			t.Parallel()
			key := port.RosterCacheKey(tenantID, tc.role)
			assert.True(t, strings.HasPrefix(key, "notif:roster:"),
				"RosterCacheKey must start with notif:roster:")
			assert.Contains(t, key, tenantID.String())
			assert.Contains(t, key, tc.suffix)
		})
	}
}

func TestCacheKey_ContactCacheKey(t *testing.T) {
	t.Parallel()

	userID := uuid.New()
	key := port.ContactCacheKey(userID)

	assert.True(t, strings.HasPrefix(key, "notif:contact:"),
		"ContactCacheKey must start with notif:contact:")
	assert.Contains(t, key, userID.String())
}

func TestCacheKey_PrefsCacheKey(t *testing.T) {
	t.Parallel()

	userID := uuid.New()
	key := port.PrefsCacheKey(userID)

	assert.True(t, strings.HasPrefix(key, "notif:prefs:"),
		"PrefsCacheKey must start with notif:prefs:")
	assert.Contains(t, key, userID.String())
}

func TestCacheKey_BillingContactCacheKey(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()
	key := port.BillingContactCacheKey(tenantID)

	assert.True(t, strings.HasPrefix(key, "notif:billing-contact:"),
		"BillingContactCacheKey must start with notif:billing-contact:")
	assert.Contains(t, key, tenantID.String())
}

func TestCacheKey_UserTenantsCacheKey(t *testing.T) {
	t.Parallel()

	userID := uuid.New()
	key := port.UserTenantsCacheKey(userID)

	assert.True(t, strings.HasPrefix(key, "notif:user-tenants:"),
		"UserTenantsCacheKey must start with notif:user-tenants:")
	assert.Contains(t, key, userID.String())
}

func TestCacheKey_CascadeHoldKey(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()
	userID := uuid.New()
	key := port.CascadeHoldKey(tenantID, userID)

	assert.True(t, strings.HasPrefix(key, "notif:cascade:"),
		"CascadeHoldKey must start with notif:cascade:")
	assert.Contains(t, key, tenantID.String())
	assert.Contains(t, key, userID.String())
}

func TestCacheKey_UnreadKey(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()
	userID := uuid.New()
	key := port.UnreadKey(tenantID, userID)

	assert.True(t, strings.HasPrefix(key, "notif:unread:"),
		"UnreadKey must start with notif:unread:")
	assert.Contains(t, key, tenantID.String())
	assert.Contains(t, key, userID.String())
}

func TestCacheKey_DedupDeferKey(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()
	const workflowInstanceID = "wf-instance-xyz"
	const deptID = "dept-abc"
	key := port.DedupDeferKey(tenantID, workflowInstanceID, deptID)

	assert.True(t, strings.HasPrefix(key, "notif:dedup:defer:"),
		"DedupDeferKey must start with notif:dedup:defer:")
	assert.Contains(t, key, tenantID.String())
	assert.Contains(t, key, workflowInstanceID)
	assert.Contains(t, key, deptID)
}

// ---------------------------------------------------------------------------
// Cache key uniqueness — different inputs must not collide
// ---------------------------------------------------------------------------

func TestCacheKey_NoCollisionsBetweenFamilies(t *testing.T) {
	t.Parallel()

	id := uuid.MustParse("ffffffff-ffff-ffff-ffff-ffffffffffff")

	keys := []string{
		port.TenantCacheKey(id),
		port.ContactCacheKey(id),
		port.PrefsCacheKey(id),
		port.BillingContactCacheKey(id),
		port.UserTenantsCacheKey(id),
	}

	seen := make(map[string]struct{}, len(keys))
	for _, k := range keys {
		_, dup := seen[k]
		assert.False(t, dup, "cache key %q collides with another family key", k)
		seen[k] = struct{}{}
	}
}

func TestCacheKey_TenantVsUserIDSegregation(t *testing.T) {
	t.Parallel()

	// Using the same UUID for both tenantID and userID must still produce distinct
	// keys for the two-argument helpers (CascadeHoldKey, UnreadKey).
	id := uuid.New()

	cascadeKey := port.CascadeHoldKey(id, id)
	unreadKey := port.UnreadKey(id, id)

	assert.NotEqual(t, cascadeKey, unreadKey,
		"CascadeHoldKey and UnreadKey must not collide even with identical UUID args")
}

func TestCacheKey_RosterKeysDifferByRole(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()
	k1 := port.RosterCacheKey(tenantID, "admin")
	k2 := port.RosterCacheKey(tenantID, "viewer")

	assert.NotEqual(t, k1, k2,
		"RosterCacheKey must produce different keys for different roles")
}

func TestCacheKey_DedupDeferKeyDiffersByWorkflow(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()
	k1 := port.DedupDeferKey(tenantID, "wf-1", "dept-a")
	k2 := port.DedupDeferKey(tenantID, "wf-2", "dept-a")

	assert.NotEqual(t, k1, k2,
		"DedupDeferKey must produce different keys for different workflow instance IDs")
}

// ---------------------------------------------------------------------------
// SpanContext zero value
// ---------------------------------------------------------------------------

func TestSpanContext_ZeroValue(t *testing.T) {
	t.Parallel()

	var sc port.SpanContext
	assert.Empty(t, sc.TraceID, "zero SpanContext.TraceID must be empty")
	assert.Empty(t, sc.SpanID, "zero SpanContext.SpanID must be empty")
}
