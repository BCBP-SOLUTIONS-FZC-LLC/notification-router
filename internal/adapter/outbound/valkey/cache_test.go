package valkey

import (
	"errors"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// White-box tests for private helpers. These live in package valkey (not
// valkey_test) so they can call unexported functions directly without the
// valkeytest indirection. The public Cache methods are tested end-to-end in
// test/unit/cache_test.go via miniredis.

// ── keyType ───────────────────────────────────────────────────────────────────

func TestKeyType_KnownFamilies(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		key  string
		want string
	}{
		{"notif:tenant:abc", "tenant"},
		{"notif:roster:tenantid:role", "roster"},
		{"notif:contact:userid", "contact"},
		{"notif:prefs:userid", "prefs"},
		{"notif:billing-contact:tenantid", "billing-contact"},
		{"notif:user-tenants:userid", "user-tenants"},
		{"notif:cascade:tenantid:userid", "cascade"},
		{"notif:unread:tenantid:userid", "unread"},
		{"notif:dedup:defer:tenantid:wfid:deptid", "dedup"},
	} {
		tc := tc
		t.Run(tc.key, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tc.want, keyType(tc.key))
		})
	}
}

func TestKeyType_UnknownFamilyReturnsOther(t *testing.T) {
	t.Parallel()
	for _, key := range []string{
		"other:thing:value",
		"session:abc",
		"notif:unknown-family:data",
		"justaplainkey",
		"",
	} {
		assert.Equal(t, "other", keyType(key), "key=%q", key)
	}
}

// ── logKeys ───────────────────────────────────────────────────────────────────

func TestLogKeys_UnderLimit(t *testing.T) {
	t.Parallel()
	keys := []string{"k1", "k2", "k3"}
	got := logKeys(keys)
	assert.Equal(t, strings.Join(keys, ","), got)
}

func TestLogKeys_ExactlyAtLimit(t *testing.T) {
	t.Parallel()
	keys := make([]string, maxLoggedKeys)
	for i := range keys {
		keys[i] = "k"
	}
	got := logKeys(keys)
	assert.NotContains(t, got, "more")
}

func TestLogKeys_OverLimit(t *testing.T) {
	t.Parallel()
	keys := make([]string, maxLoggedKeys+5)
	for i := range keys {
		keys[i] = "k"
	}
	got := logKeys(keys)
	assert.Contains(t, got, "(+5 more)")
}

func TestLogKeys_Empty(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "", logKeys([]string{}))
}

func TestLogKeys_SingleKey(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "only", logKeys([]string{"only"}))
}

// ── cacheErr ──────────────────────────────────────────────────────────────────

func TestCacheErr_NilReturnsNil(t *testing.T) {
	t.Parallel()
	assert.NoError(t, cacheErr("get", nil))
}

func TestCacheErr_NonNilReturnsErr(t *testing.T) {
	t.Parallel()
	sentinel := errors.New("redis: connection refused")
	got := cacheErr("set", sentinel)
	assert.Equal(t, sentinel, got, "cacheErr must return err unchanged")
}

// ── WithLogger ────────────────────────────────────────────────────────────────

type testLogger struct{ called bool }

func (l *testLogger) Debug(_ string, _ map[string]any) {}
func (l *testLogger) Info(_ string, _ map[string]any)  {}
func (l *testLogger) Warn(_ string, _ map[string]any)  { l.called = true }
func (l *testLogger) Error(_ string, _ map[string]any) {}

func TestCache_WithLogger_SetsLogger(t *testing.T) {
	t.Parallel()
	c := &Cache{}
	log := &testLogger{}
	c2 := c.WithLogger(log)
	assert.Same(t, c, c2, "WithLogger returns receiver")
	assert.Equal(t, log, c.logger)
}
