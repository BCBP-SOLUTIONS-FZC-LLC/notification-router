package postgres

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ── DSNFromEnv ────────────────────────────────────────────────────────────────

func TestDSNFromEnv_UsesEnvVars(t *testing.T) {
	// DSNFromEnv reads DATABASE_URL / PG_HOST etc. via pgcommon.ConfigFromEnv.
	// Without any env set, it still returns a string (possibly empty or a
	// default). The important assertion is that it doesn't panic.
	t.Setenv("DATABASE_URL", "postgres://user:pass@localhost:5432/testdb?sslmode=disable")
	dsn := DSNFromEnv()
	assert.Contains(t, dsn, "localhost", "DSN must include the host from DATABASE_URL")
}

func TestDSNFromEnv_ReturnsNonPanickingValue(t *testing.T) {
	// Without DATABASE_URL the function still returns a non-panicking string.
	t.Setenv("DATABASE_URL", "")
	assert.NotPanics(t, func() { _ = DSNFromEnv() })
}

// ── SystemDSNFromEnv ──────────────────────────────────────────────────────────

func TestSystemDSNFromEnv_UsesSystemDatabaseURL(t *testing.T) {
	t.Setenv("SYSTEM_DATABASE_URL", "postgres://sysuser:syspass@syshost:5432/sysdb")
	t.Setenv("DATABASE_URL", "postgres://appuser:apppass@apphost:5432/appdb")

	dsn := SystemDSNFromEnv()
	assert.Contains(t, dsn, "syshost", "SYSTEM_DATABASE_URL must take precedence")
}

func TestSystemDSNFromEnv_FallsBackToAppDSN(t *testing.T) {
	t.Setenv("SYSTEM_DATABASE_URL", "")
	t.Setenv("DATABASE_URL", "postgres://user:pass@apphost:5432/appdb")

	dsn := SystemDSNFromEnv()
	assert.Contains(t, dsn, "apphost", "must fall back to DSNFromEnv when SYSTEM_DATABASE_URL is unset")
}

// ── MigrationDSNFromEnv ───────────────────────────────────────────────────────

func TestMigrationDSNFromEnv_ReturnsString(t *testing.T) {
	t.Setenv("DATABASE_URL", "postgres://user:pass@localhost:5432/migdb?sslmode=disable")
	dsn := MigrationDSNFromEnv()
	// pgcommon.MigrationDSNFromEnv returns MIGRATION_DATABASE_URL or falls back
	// to the app DSN. Either way it must be non-empty.
	assert.NotEmpty(t, dsn)
}

// ── wrapConnErr ───────────────────────────────────────────────────────────────

func TestWrapConnErr_NilPassthrough(t *testing.T) {
	t.Parallel()
	assert.NoError(t, wrapConnErr(nil))
}

func TestWrapConnErr_BusinessErrorPassthrough(t *testing.T) {
	t.Parallel()
	sentinel := errors.New("some business error")
	got := wrapConnErr(sentinel)
	assert.Equal(t, sentinel, got, "plain errors must pass through unchanged")
}

func TestWrapConnErr_DeadlineExceeded(t *testing.T) {
	t.Parallel()
	got := wrapConnErr(context.DeadlineExceeded)
	require.Error(t, got)
	assert.Contains(t, got.Error(), "request deadline exceeded")
	assert.ErrorIs(t, got, context.DeadlineExceeded)
}

func TestWrapConnErr_Canceled(t *testing.T) {
	t.Parallel()
	got := wrapConnErr(context.Canceled)
	require.Error(t, got)
	assert.Contains(t, got.Error(), "request deadline exceeded")
	assert.ErrorIs(t, got, context.Canceled)
}

// ── isDBUnavailable ───────────────────────────────────────────────────────────

func TestIsDBUnavailable_FalseForNil(t *testing.T) {
	t.Parallel()
	assert.False(t, isDBUnavailable(nil))
}

func TestIsDBUnavailable_FalseForBusinessError(t *testing.T) {
	t.Parallel()
	assert.False(t, isDBUnavailable(errors.New("some business error")))
}

// ── SystemPoolConfig ──────────────────────────────────────────────────────────

func TestSystemPoolConfig_SetsCorrectFields(t *testing.T) {
	dsn := "postgres://user:pass@localhost:5432/db"
	cfg := SystemPoolConfig(dsn, nil)

	assert.Equal(t, dsn, cfg.DSN)
	assert.Equal(t, SystemPoolName, cfg.PoolName)
	assert.Nil(t, cfg.GUCProvider, "system pool must have no GUCProvider")
	assert.True(t, cfg.PGBouncerMode, "system pool must force PGBouncerMode")
}

func TestSystemPoolConfig_SetsMinConnsToZeroWhenEnvNotSet(t *testing.T) {
	// Ensure PG_MIN_CONNS is not set.
	_ = os.Unsetenv("PG_MIN_CONNS")
	dsn := "postgres://user:pass@localhost:5432/db"
	cfg := SystemPoolConfig(dsn, nil)
	assert.Equal(t, int32(0), cfg.MinConns, "MinConns must be 0 when PG_MIN_CONNS not set")
}
