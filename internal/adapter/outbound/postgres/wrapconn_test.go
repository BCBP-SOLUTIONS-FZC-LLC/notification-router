package postgres

import (
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// wrapConnErr gap tests — cover the deadlock/serialization and
// query-canceled/lock-timeout branches that require pgconn SQLSTATE errors.

func TestWrapConnErr_Deadlock(t *testing.T) {
	t.Parallel()
	// SQLSTATE 40P01 — deadlock_detected
	err := &pgconn.PgError{Code: "40P01", Message: "deadlock detected"}
	got := wrapConnErr(err)
	require.Error(t, got)
	assert.Contains(t, got.Error(), "concurrent update conflict")
}

func TestWrapConnErr_SerializationFailure(t *testing.T) {
	t.Parallel()
	// SQLSTATE 40001 — serialization_failure
	err := &pgconn.PgError{Code: "40001", Message: "could not serialize access"}
	got := wrapConnErr(err)
	require.Error(t, got)
	assert.Contains(t, got.Error(), "concurrent update conflict")
}

func TestWrapConnErr_QueryCanceled(t *testing.T) {
	t.Parallel()
	// SQLSTATE 57014 — query_canceled (statement_timeout)
	err := &pgconn.PgError{Code: "57014", Message: "canceling statement due to statement timeout"}
	got := wrapConnErr(err)
	require.Error(t, got)
	assert.Contains(t, got.Error(), "statement or lock timeout")
}

func TestWrapConnErr_ConnectionException(t *testing.T) {
	t.Parallel()
	// SQLSTATE 08006 — connection_failure (class 08)
	err := &pgconn.PgError{Code: "08006", Message: "connection failure"}
	got := wrapConnErr(err)
	require.Error(t, got)
	assert.Contains(t, got.Error(), "database unavailable")
}
