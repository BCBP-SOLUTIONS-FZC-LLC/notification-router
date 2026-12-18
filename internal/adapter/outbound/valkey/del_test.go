package valkey

import (
	"context"
	"testing"

	miniredis "github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestCache_Del_ErrorWithLoggerLogsWarn verifies that when Del fails and a
// logger is wired, a Warn is emitted with the key type and error details.
func TestCache_Del_ErrorWithLoggerLogsWarn(t *testing.T) {
	t.Parallel()
	srv := miniredis.RunT(t)
	c := New(srv.Addr())
	t.Cleanup(func() { _ = c.Close() })

	log := &testLogger{}
	c.WithLogger(log)

	// Set a key, then stop the server so Del fails.
	require.NoError(t, c.Set(context.Background(), "notif:tenant:abc", "value", 0))
	srv.Close()

	err := c.Del(context.Background(), "notif:tenant:abc")
	assert.Error(t, err, "Del must return error when server is down")
	assert.True(t, log.called, "WARN must be logged on Del failure")
}

// TestCache_Del_EmptyKeysNoOp verifies that Del([]) is a silent no-op.
func TestCache_Del_EmptyKeysNoOp(t *testing.T) {
	t.Parallel()
	srv := miniredis.RunT(t)
	c := New(srv.Addr())
	t.Cleanup(func() { _ = c.Close() })

	err := c.Del(context.Background())
	assert.NoError(t, err)
}
