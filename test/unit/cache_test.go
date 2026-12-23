package unit_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	miniredis "github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	valkeyAdapter "github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/valkey"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/valkey/valkeytest"
)

// ----------------------------------------------------------------------------
// helpers
// ----------------------------------------------------------------------------

// newCache starts a miniredis server and returns both the Cache under test and
// the server so individual tests can stop/manipulate the server.
func newCache(t *testing.T) (*valkeyAdapter.Cache, *miniredis.Miniredis) {
	t.Helper()
	srv := miniredis.RunT(t)
	c := valkeyAdapter.New(srv.Addr())
	t.Cleanup(func() { _ = c.Close() })
	return c, srv
}

// ----------------------------------------------------------------------------
// 1. New
// ----------------------------------------------------------------------------

func TestCache_New_CreatesClientSuccessfully(t *testing.T) {
	t.Parallel()
	srv := miniredis.RunT(t)

	c := valkeyAdapter.New(srv.Addr())
	require.NotNil(t, c)

	// Verify the client can actually talk to the server.
	ctx := context.Background()
	err := c.Health(ctx)
	assert.NoError(t, err)
	_ = c.Close()
}

func TestCache_New_AcceptsRedisURL(t *testing.T) {
	t.Parallel()
	srv := miniredis.RunT(t)

	url := fmt.Sprintf("redis://%s", srv.Addr())
	c := valkeyAdapter.New(url)
	require.NotNil(t, c)

	err := c.Health(context.Background())
	assert.NoError(t, err)
	_ = c.Close()
}

// ----------------------------------------------------------------------------
// 2. Get
// ----------------------------------------------------------------------------

func TestCache_Get_ReturnsValueWhenKeyExists(t *testing.T) {
	t.Parallel()
	c, srv := newCache(t)

	require.NoError(t, srv.Set("mykey", "hello"))

	val, err := c.Get(context.Background(), "mykey")
	require.NoError(t, err)
	assert.Equal(t, "hello", val)
}

func TestCache_Get_ReturnsMissOnAbsentKey(t *testing.T) {
	t.Parallel()
	c, _ := newCache(t)

	val, err := c.Get(context.Background(), "does-not-exist")
	assert.NoError(t, err, "cache miss must return nil error")
	assert.Equal(t, "", val, "cache miss must return empty string")
}

func TestCache_Get_ReturnsErrorOnServerFailure(t *testing.T) {
	t.Parallel()
	c, srv := newCache(t)
	srv.Close() // take the server down

	val, err := c.Get(context.Background(), "anykey")
	assert.Error(t, err, "downed server must return an error")
	assert.Equal(t, "", val, "error path must return empty string")
}

// ----------------------------------------------------------------------------
// 3. Set
// ----------------------------------------------------------------------------

func TestCache_Set_StoresValueWithTTL(t *testing.T) {
	t.Parallel()
	c, srv := newCache(t)
	ctx := context.Background()

	err := c.Set(ctx, "k1", "v1", time.Minute)
	require.NoError(t, err)

	got, err := c.Get(ctx, "k1")
	require.NoError(t, err)
	assert.Equal(t, "v1", got)

	// TTL must be recorded.
	ttl := srv.TTL("k1")
	assert.True(t, ttl > 0, "key should have a positive TTL, got %s", ttl)
}

func TestCache_Set_ValueRetrievableViaGet(t *testing.T) {
	t.Parallel()
	c, _ := newCache(t)
	ctx := context.Background()

	require.NoError(t, c.Set(ctx, "greeting", "world", time.Hour))

	got, err := c.Get(ctx, "greeting")
	require.NoError(t, err)
	assert.Equal(t, "world", got)
}

func TestCache_Set_ZeroTTLMeansNoExpiry(t *testing.T) {
	t.Parallel()
	c, srv := newCache(t)
	ctx := context.Background()

	require.NoError(t, c.Set(ctx, "permanent", "yes", 0))

	// TTL should be -1 (no expiry) in miniredis.
	ttl := srv.TTL("permanent")
	assert.Equal(t, time.Duration(0), ttl, "zero TTL should mean no expiry (miniredis returns 0 for no-expiry keys)")
}

// ----------------------------------------------------------------------------
// 4. SetNX
// ----------------------------------------------------------------------------

func TestCache_SetNX_ReturnsTrueWhenKeyAbsent(t *testing.T) {
	t.Parallel()
	c, _ := newCache(t)

	ok, err := c.SetNX(context.Background(), "nx-key", "value", time.Minute)
	require.NoError(t, err)
	assert.True(t, ok, "SetNX should succeed when key is absent")
}

func TestCache_SetNX_ReturnsFalseWhenKeyExists(t *testing.T) {
	t.Parallel()
	c, _ := newCache(t)
	ctx := context.Background()

	ok1, err := c.SetNX(ctx, "nx-key2", "first", time.Minute)
	require.NoError(t, err)
	require.True(t, ok1)

	ok2, err := c.SetNX(ctx, "nx-key2", "second", time.Minute)
	require.NoError(t, err)
	assert.False(t, ok2, "SetNX must return false when key already exists")

	// Value must not have been overwritten.
	got, err := c.Get(ctx, "nx-key2")
	require.NoError(t, err)
	assert.Equal(t, "first", got)
}

func TestCache_SetNX_ReturnsErrorOnServerFailure(t *testing.T) {
	t.Parallel()
	c, srv := newCache(t)
	srv.Close()

	_, err := c.SetNX(context.Background(), "anykey", "anyval", time.Minute)
	assert.Error(t, err)
}

// ----------------------------------------------------------------------------
// 5. Del
// ----------------------------------------------------------------------------

func TestCache_Del_RemovesExistingKey(t *testing.T) {
	t.Parallel()
	c, _ := newCache(t)
	ctx := context.Background()

	require.NoError(t, c.Set(ctx, "del-key", "v", time.Minute))

	err := c.Del(ctx, "del-key")
	require.NoError(t, err)

	got, err := c.Get(ctx, "del-key")
	require.NoError(t, err)
	assert.Equal(t, "", got, "deleted key must be a miss")
}

func TestCache_Del_RemovesMultipleKeys(t *testing.T) {
	t.Parallel()
	c, _ := newCache(t)
	ctx := context.Background()

	require.NoError(t, c.Set(ctx, "k-a", "1", time.Minute))
	require.NoError(t, c.Set(ctx, "k-b", "2", time.Minute))

	require.NoError(t, c.Del(ctx, "k-a", "k-b"))

	v1, _ := c.Get(ctx, "k-a")
	v2, _ := c.Get(ctx, "k-b")
	assert.Equal(t, "", v1)
	assert.Equal(t, "", v2)
}

func TestCache_Del_IgnoresEmptyKeysList(t *testing.T) {
	t.Parallel()
	c, _ := newCache(t)

	err := c.Del(context.Background())
	assert.NoError(t, err, "Del with no keys must be a no-op and return nil")
}

func TestCache_Del_ReturnsErrorOnServerFailure(t *testing.T) {
	t.Parallel()
	c, srv := newCache(t)
	srv.Close()

	err := c.Del(context.Background(), "somekey")
	assert.Error(t, err)
}

// ----------------------------------------------------------------------------
// 6. Incr
// ----------------------------------------------------------------------------

func TestCache_Incr_StartsAtOneForNonExistentKey(t *testing.T) {
	t.Parallel()
	c, _ := newCache(t)

	val, err := c.Incr(context.Background(), "ctr-new")
	require.NoError(t, err)
	assert.Equal(t, int64(1), val)
}

func TestCache_Incr_IncrementsExistingIntegerKey(t *testing.T) {
	t.Parallel()
	c, _ := newCache(t)
	ctx := context.Background()

	require.NoError(t, c.Set(ctx, "ctr-exist", "5", 0))

	val, err := c.Incr(ctx, "ctr-exist")
	require.NoError(t, err)
	assert.Equal(t, int64(6), val)
}

func TestCache_Incr_MonotonicallyIncreasing(t *testing.T) {
	t.Parallel()
	c, _ := newCache(t)
	ctx := context.Background()

	for i := int64(1); i <= 5; i++ {
		got, err := c.Incr(ctx, "ctr-mono")
		require.NoError(t, err)
		assert.Equal(t, i, got)
	}
}

func TestCache_Incr_ReturnsErrorOnServerFailure(t *testing.T) {
	t.Parallel()
	c, srv := newCache(t)
	srv.Close()

	_, err := c.Incr(context.Background(), "ctr-fail")
	assert.Error(t, err)
}

// ----------------------------------------------------------------------------
// 7. Health
// ----------------------------------------------------------------------------

func TestCache_Health_ReturnsNilWhenServerUp(t *testing.T) {
	t.Parallel()
	c, _ := newCache(t)

	err := c.Health(context.Background())
	assert.NoError(t, err)
}

func TestCache_Health_ReturnsErrorWhenServerDown(t *testing.T) {
	t.Parallel()
	c, srv := newCache(t)
	srv.Close()

	err := c.Health(context.Background())
	assert.Error(t, err, "Health must fail when the server is unreachable")
}

// ----------------------------------------------------------------------------
// 8. Close
// ----------------------------------------------------------------------------

func TestCache_Close_ClosesClientCleanly(t *testing.T) {
	t.Parallel()
	srv := miniredis.RunT(t)
	c := valkeyAdapter.New(srv.Addr())

	err := c.Close()
	assert.NoError(t, err, "Close should not return an error")
}

func TestCache_Close_IdempotentCallDoesNotPanic(t *testing.T) {
	t.Parallel()
	srv := miniredis.RunT(t)
	c := valkeyAdapter.New(srv.Addr())

	assert.NotPanics(t, func() {
		_ = c.Close()
		// A second close is not guaranteed to return nil by go-redis, but it
		// must not panic.
		_ = c.Close()
	})
}

// ----------------------------------------------------------------------------
// 9. keyType (private helper via export_test.go)
// ----------------------------------------------------------------------------

func TestKeyType_KnownPrefixTenant(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "tenant", valkeytest.KeyType("notif:tenant:some-uuid"))
}

func TestKeyType_KnownPrefixRoster(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "roster", valkeytest.KeyType("notif:roster:tenant-id:role"))
}

func TestKeyType_KnownPrefixContact(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "contact", valkeytest.KeyType("notif:contact:user-id"))
}

func TestKeyType_KnownPrefixPrefs(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "prefs", valkeytest.KeyType("notif:prefs:user-id"))
}

func TestKeyType_KnownPrefixBillingContact(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "billing-contact", valkeytest.KeyType("notif:billing-contact:tenant-id"))
}

func TestKeyType_KnownPrefixUserTenants(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "user-tenants", valkeytest.KeyType("notif:user-tenants:user-id"))
}

func TestKeyType_KnownPrefixCascade(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "cascade", valkeytest.KeyType("notif:cascade:tenant-id:user-id"))
}

func TestKeyType_KnownPrefixUnread(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "unread", valkeytest.KeyType("notif:unread:tenant-id:user-id"))
}

func TestKeyType_KnownPrefixDedup(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "dedup", valkeytest.KeyType("notif:dedup:defer:tenant-id:wf-id:dept-id"))
}

func TestKeyType_UnknownPrefixReturnsOther(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "other", valkeytest.KeyType("other:key"))
}

func TestKeyType_NonNotifNamespaceReturnsOther(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "other", valkeytest.KeyType("session:abc"))
}

func TestKeyType_NotifWithUnknownFamilyReturnsOther(t *testing.T) {
	t.Parallel()
	// "notif:" prefix but family is not in knownKeyTypes.
	assert.Equal(t, "other", valkeytest.KeyType("notif:unknown-family:data"))
}

func TestKeyType_BareKeyReturnsOther(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "other", valkeytest.KeyType("justaplainkey"))
}

func TestKeyType_EmptyStringReturnsOther(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "other", valkeytest.KeyType(""))
}

// ----------------------------------------------------------------------------
// 10. logKeys (private helper via export_test.go)
// ----------------------------------------------------------------------------

func TestLogKeys_FewKeysNoTruncation(t *testing.T) {
	t.Parallel()
	keys := []string{"a", "b", "c"}
	got := valkeytest.LogKeys(keys)
	assert.Equal(t, "a,b,c", got)
}

func TestLogKeys_ExactlyTenKeysNoTruncation(t *testing.T) {
	t.Parallel()
	keys := make([]string, 10)
	for i := range keys {
		keys[i] = fmt.Sprintf("key%d", i)
	}
	got := valkeytest.LogKeys(keys)
	assert.Equal(t, strings.Join(keys, ","), got)
	assert.NotContains(t, got, "more")
}

func TestLogKeys_ElevenKeysTruncatesWithMoreSuffix(t *testing.T) {
	t.Parallel()
	keys := make([]string, 11)
	for i := range keys {
		keys[i] = fmt.Sprintf("key%d", i)
	}
	got := valkeytest.LogKeys(keys)
	assert.Contains(t, got, "(+1 more)")
	// First 10 keys must be present.
	for i := 0; i < 10; i++ {
		assert.Contains(t, got, keys[i])
	}
	// 11th key must NOT appear in the output.
	assert.NotContains(t, got, keys[10]+",")
}

func TestLogKeys_ManyKeysTruncatesCorrectly(t *testing.T) {
	t.Parallel()
	keys := make([]string, 25)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%d", i)
	}
	got := valkeytest.LogKeys(keys)
	assert.Contains(t, got, "(+15 more)")
}

func TestLogKeys_EmptySliceReturnsEmptyString(t *testing.T) {
	t.Parallel()
	got := valkeytest.LogKeys([]string{})
	assert.Equal(t, "", got)
}

func TestLogKeys_SingleKeyReturnsKey(t *testing.T) {
	t.Parallel()
	got := valkeytest.LogKeys([]string{"only"})
	assert.Equal(t, "only", got)
}

// ----------------------------------------------------------------------------
// 11. cacheErr (private helper via export_test.go)
// ----------------------------------------------------------------------------

func TestCacheErr_ReturnsNilWhenErrIsNil(t *testing.T) {
	t.Parallel()
	got := valkeytest.CacheErr("get", nil)
	assert.NoError(t, got)
}

func TestCacheErr_ReturnsErrUnchangedWhenNonNil(t *testing.T) {
	t.Parallel()
	sentinel := errors.New("some cache failure")
	got := valkeytest.CacheErr("set", sentinel)
	assert.Equal(t, sentinel, got, "cacheErr must return the original error unchanged")
}

func TestCacheErr_DoesNotWrapOrAlterError(t *testing.T) {
	t.Parallel()
	original := errors.New("original error")
	returned := valkeytest.CacheErr("del", original)
	assert.True(t, errors.Is(returned, original), "errors.Is must still match — cacheErr must not wrap the error")
}

func TestCacheErr_MultipleOpsWithNilDoNotPanic(t *testing.T) {
	t.Parallel()
	ops := []string{"get", "set", "setnx", "del", "incr"}
	for _, op := range ops {
		assert.NotPanics(t, func() {
			_ = valkeytest.CacheErr(op, nil)
		})
	}
}
