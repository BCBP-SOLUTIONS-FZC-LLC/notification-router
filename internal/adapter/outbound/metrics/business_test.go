package metrics

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
)

// White-box tests for private helpers that don't require gincommon to be
// initialized. Tests that call Register() must be in this package so they
// can reset registerDone between tests.

// ── eventLabel ────────────────────────────────────────────────────────────────

func TestEventLabel_Normal(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "PasswordReset", eventLabel("PasswordReset"))
}

func TestEventLabel_Empty(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "unknown", eventLabel(""))
}

func TestEventLabel_Oversized(t *testing.T) {
	t.Parallel()
	big := make([]byte, 129)
	for i := range big {
		big[i] = 'x'
	}
	assert.Equal(t, "__oversized__", eventLabel(string(big)))
}

func TestEventLabel_ExactlyAtLimit(t *testing.T) {
	t.Parallel()
	exact := make([]byte, 128)
	for i := range exact {
		exact[i] = 'x'
	}
	// 128 bytes is not over the limit — returns the string as-is.
	assert.Equal(t, string(exact), eventLabel(string(exact)))
}

// ── nil-safe Inc* helpers (before Register is called) ────────────────────────

func TestIncDuplicate_NilSafe(t *testing.T) {
	t.Parallel()
	// Must not panic when ProcessedEventsDuplicatesTotal is nil.
	assert.NotPanics(t, func() {
		IncDuplicate(context.Background(), "auth-notification-q", "PasswordReset")
	})
}

func TestIncConsumedEventRejected_NilSafe(t *testing.T) {
	t.Parallel()
	assert.NotPanics(t, func() {
		IncConsumedEventRejected("PasswordReset", "schema_invalid")
	})
}

func TestIncNotificationWritten_NilSafe(t *testing.T) {
	t.Parallel()
	assert.NotPanics(t, func() { IncNotificationWritten("auth.password_reset", "high") })
}

func TestIncDeliveryWritten_NilSafe(t *testing.T) {
	t.Parallel()
	assert.NotPanics(t, func() { IncDeliveryWritten("in_app", "pending") })
}

func TestIncCollapse_NilSafe(t *testing.T) {
	t.Parallel()
	assert.NotPanics(t, func() { IncCollapse("auth.password_reset") })
}

func TestIncTenantGate_NilSafe(t *testing.T) {
	t.Parallel()
	assert.NotPanics(t, func() { IncTenantGate("tender.received") })
}

func TestIncUserGate_NilSafe(t *testing.T) {
	t.Parallel()
	assert.NotPanics(t, func() { IncUserGate("tender.received") })
}

func TestIncCacheError_NilSafe(t *testing.T) {
	t.Parallel()
	assert.NotPanics(t, func() { IncCacheError("get") })
}

func TestObserveDependencyCall_NilSafe(t *testing.T) {
	t.Parallel()
	assert.NotPanics(t, func() { ObserveDependencyCall("iam", "get_tenant_status", 0.025) })
}

func TestIncRecipientUnresolved_NilSafe(t *testing.T) {
	t.Parallel()
	assert.NotPanics(t, func() { IncRecipientUnresolved("security.password_changed", "no_roster") })
}

func TestIncHoldCreated_NilSafe(t *testing.T) {
	t.Parallel()
	assert.NotPanics(t, func() { IncHoldCreated("access.removed_from_tenant") })
}

func TestIncOutboxRelayPublished_NilSafe(t *testing.T) {
	t.Parallel()
	assert.NotPanics(t, func() { IncOutboxRelayPublished("NotificationCreated", "notification.events") })
}

func TestObserveOutboxRelayLag_NilSafe(t *testing.T) {
	t.Parallel()
	assert.NotPanics(t, func() { ObserveOutboxRelayLag(0.5) })
}

func TestIncConsumerStall_NilSafe(t *testing.T) {
	t.Parallel()
	assert.NotPanics(t, func() { IncConsumerStall("auth-notification-q") })
}
