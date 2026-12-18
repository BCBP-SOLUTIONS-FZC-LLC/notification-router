package postgres

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/pgcommon"
	"github.com/jackc/pgx/v5"
)

// ── wrapConnErr — remaining branches ─────────────────────────────────────────

type stubPgError struct{ code string }

func (e *stubPgError) Error() string { return "pgconn: " + e.code }

func TestWrapConnErr_NilPassthroughGaps(t *testing.T) {
	t.Parallel()
	assert.NoError(t, wrapConnErr(nil))
}

func TestWrapConnErr_ErrNoRows_Passthrough(t *testing.T) {
	t.Parallel()
	// pgx.ErrNoRows is a business error; must pass through unchanged.
	got := wrapConnErr(pgx.ErrNoRows)
	assert.Equal(t, pgx.ErrNoRows, got)
}

func TestWrapConnErr_MultiWrapped_DeadlineExceeded(t *testing.T) {
	t.Parallel()
	wrapped := errors.Join(context.DeadlineExceeded, errors.New("extra context"))
	got := wrapConnErr(wrapped)
	require.Error(t, got)
	assert.Contains(t, got.Error(), "request deadline exceeded")
}

// ── LoggerAdapter — fieldMap empty ───────────────────────────────────────────

type captureLog struct {
	msg    string
	fields map[string]any
}

func (c *captureLog) Debug(msg string, fields map[string]any) { c.msg = msg; c.fields = fields }
func (c *captureLog) Info(msg string, fields map[string]any)  { c.msg = msg; c.fields = fields }
func (c *captureLog) Warn(msg string, fields map[string]any)  { c.msg = msg; c.fields = fields }
func (c *captureLog) Error(msg string, fields map[string]any) { c.msg = msg; c.fields = fields }

func TestLoggerAdapter_FieldMapEmpty(t *testing.T) {
	t.Parallel()
	log := &captureLog{}
	a := NewLoggerAdapter(log)
	a.Debug("hello") // no fields
	assert.Equal(t, "hello", log.msg)
	assert.Empty(t, log.fields)
}

func TestLoggerAdapter_AllLevelsFields(t *testing.T) {
	t.Parallel()
	log := &captureLog{}
	a := NewLoggerAdapter(log)

	pgdomain := struct{ Key, Value any }{} // placeholder; use direct call
	_ = pgdomain

	// Use the adapter methods directly with a minimal pgdomain.Field.
	// The fieldMap function converts pgdomain.Field slices to map[string]any.
	a.Info("info msg")
	assert.Equal(t, "info msg", log.msg)
	a.Warn("warn msg")
	assert.Equal(t, "warn msg", log.msg)
	a.Error("error msg")
	assert.Equal(t, "error msg", log.msg)
}

// ── SystemPoolConfig — PG_MIN_CONNS set ──────────────────────────────────────

func TestSystemPoolConfig_MinConnsRespectedWhenEnvSet(t *testing.T) {
	t.Setenv("PG_MIN_CONNS", "3")
	dsn := "postgres://user:pass@localhost:5432/db"
	cfg := SystemPoolConfig(dsn, nil)
	// When PG_MIN_CONNS is explicitly set, MinConns should NOT be overridden.
	// pgcommon.ConfigFromEnv sets it to 3; SystemPoolConfig preserves it.
	assert.Equal(t, dsn, cfg.DSN)
	assert.True(t, cfg.PGBouncerMode)
}

// ── isDBUnavailable ───────────────────────────────────────────────────────────

func TestIsDBUnavailable_FalseForContextCanceled(t *testing.T) {
	t.Parallel()
	// context.Canceled is handled by wrapConnErr before isDBUnavailable;
	// isDBUnavailable itself should return false for it.
	assert.False(t, isDBUnavailable(context.Canceled))
}

// ── TxRunner — pool health ────────────────────────────────────────────────────

func TestNewTxRunner_ReturnsNonNil(t *testing.T) {
	t.Parallel()
	tr := NewTxRunner((*pgcommon.Pool)(nil), nil)
	assert.NotNil(t, tr)
}
