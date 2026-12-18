package port

import (
	"context"
	"time"

	"github.com/google/uuid"
)

// Cache is the advisory Valkey cache interface. All reads and writes are
// best-effort: a miss or outage MUST degrade gracefully to a live call, never
// a hard failure (CACHE-1). The exception is the cascade-hold key
// (CascadeHoldKey), which falls back to a synchronous DB check when Valkey is
// unavailable (§6.4).
//
// Get returns ("", nil) on a cache miss so callers can distinguish a miss from
// an error without a sentinel value.
type Cache interface {
	// Get retrieves the string value stored at key. Returns ("", nil) on a cache
	// miss and ("", err) on a Valkey error.
	Get(ctx context.Context, key string) (string, error)

	// Set stores value at key with the given TTL. A zero TTL means no expiry.
	Set(ctx context.Context, key string, value string, ttl time.Duration) error

	// SetNX stores value at key only when the key does not already exist (atomic
	// SET if Not eXists). Returns true when the key was set, false when it
	// already existed. Used for cascade-hold markers (HOLD-2) where concurrent
	// MembershipRevoked events must not reset the TTL on a live marker.
	SetNX(ctx context.Context, key string, value string, ttl time.Duration) (bool, error)

	// Del removes one or more keys. Errors are non-fatal for advisory keys but
	// must be logged (§6.3 — cache eviction on UserUpdated).
	Del(ctx context.Context, keys ...string) error

	// Incr atomically increments the integer stored at key by 1 and returns the
	// new value. Used exclusively for notif:unread counters (CACHE-2). Failure
	// is non-fatal — the counter self-corrects on the next notification-api read.
	Incr(ctx context.Context, key string) (int64, error)

	// Health checks Valkey connectivity. Used by the /healthz probe.
	Health(ctx context.Context) error

	// Close releases the underlying connection pool. Called during graceful
	// shutdown (SIGTERM → 75 s drain sequence, cmd/router/main.go).
	Close() error
}

// Cache key helpers — single authoritative definitions for every key family
// used by the notification-router. All keys share the "notif:" namespace to
// avoid collisions with other services sharing the same Valkey instance.
// Definitions here must stay in sync with §6.1 of the LLD.

// TenantCacheKey returns the cache key for a tenant's status and settings,
// populated from IAM I-17. TTL: 300 s.
func TenantCacheKey(tenantID uuid.UUID) string {
	return "notif:tenant:" + tenantID.String()
}

// RosterCacheKey returns the cache key for a role-based member roster within a
// tenant, populated from IAM I-21. TTL: 60 s.
func RosterCacheKey(tenantID uuid.UUID, role string) string {
	return "notif:roster:" + tenantID.String() + ":" + role
}

// ContactCacheKey returns the cache key for a user's contact information
// (email, locale, status) from the User Profile service. TTL: 300 s.
// Evicted explicitly on UserUpdated.
func ContactCacheKey(userID uuid.UUID) string {
	return "notif:contact:" + userID.String()
}

// PrefsCacheKey returns the cache key for a user's per-channel notification
// preferences from the User Profile service. TTL: 60 s.
// Evicted explicitly on UserUpdated.
func PrefsCacheKey(userID uuid.UUID) string {
	return "notif:prefs:" + userID.String()
}

// BillingContactCacheKey returns the cache key for the KMS-encrypted billing
// contact address for a tenant, populated from Billing B-I2. TTL: 300 s.
func BillingContactCacheKey(tenantID uuid.UUID) string {
	return "notif:billing-contact:" + tenantID.String()
}

// UserTenantsCacheKey returns the cache key for the set of tenant IDs a user
// belongs to, populated from IAM I-8. TTL: 60 s. Used by user-event consumers
// (UserUpdated, UserDeleted, UserStatusChanged) which carry no tenant_id.
func UserTenantsCacheKey(userID uuid.UUID) string {
	return "notif:user-tenants:" + userID.String()
}

// CascadeHoldKey returns the cache key for the cascade-hold marker set when a
// MembershipRevoked event is processed. The marker's presence causes subsequent
// delivery rows for the removed user to be written as status='held' (HOLD-1).
// TTL: CASCADE_HOLD_TTL_SECONDS (default 2 min — HOLD-2). The TTL must always
// be >= CASCADE_HOLD_TTL_SECONDS (CACHE-3).
func CascadeHoldKey(tenantID, userID uuid.UUID) string {
	return "notif:cascade:" + tenantID.String() + ":" + userID.String()
}

// UnreadKey returns the cache key for a user's unread notification counter.
// This key has no TTL — it is incremented after each successful WriteTx
// (CACHE-2) and decremented by notification-api on mark-read. It is never
// TTL-evicted; counter drift is corrected by notification-api on the next read.
func UnreadKey(tenantID, userID uuid.UUID) string {
	return "notif:unread:" + tenantID.String() + ":" + userID.String()
}

// DedupDeferKey returns the cache key for the WorkflowTaskDeferred marker used
// to suppress or reclassify a subsequent WorkflowTaskCreated as
// work.task_deferred_back (DEDUP-2). TTL: 7 days (CACHE-4 — must exceed SQS
// maximum message retention period of 4 days).
func DedupDeferKey(tenantID uuid.UUID, workflowInstanceID, deptID string) string {
	return "notif:dedup:defer:" + tenantID.String() + ":" + workflowInstanceID + ":" + deptID
}
