package metrics

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/gincommon"
)

// registerOnce guards the global gincommon + metrics init so parallel tests
// that all call initForTest() share one initialisation without races.
var (
	registerOnce  sync.Once
	registerSetup struct{ err error }
)

// initForTest calls gincommon.ObservabilityMiddlewares (which fixes the
// {domain, service, environment} const-label identity required by
// gincommon.NewCounterVec / NewHistogramVec) and then calls Register so
// all package-level collectors become non-nil.
//
// Must be called before any test that exercises the non-nil branch of the
// Inc* helpers. Using sync.Once so the global state is set up exactly once
// per test binary run.
func initForTest(t *testing.T) {
	t.Helper()
	registerOnce.Do(func() {
		cfg := gincommon.Config{
			ServiceName: "notification-router",
			Domain:      "notifications", // must be a registered domain in gincommon's vocabulary
			Environment: "local",
		}
		// ObservabilityMiddlewares seeds gincommon's internal registerer and
		// const-label map; Register reads those labels to build collectors.
		_ = gincommon.ObservabilityMiddlewares(cfg)
		Register("local")
	})
	require.NoError(t, registerSetup.err)
}

// ── Register idempotency ──────────────────────────────────────────────────────

func TestRegister_Idempotent(t *testing.T) {
	initForTest(t)
	// Calling Register a second time must not panic or re-register collectors.
	assert.NotPanics(t, func() { Register("local") })
}

func TestRegister_AllCollectorsNonNil(t *testing.T) {
	initForTest(t)

	assert.NotNil(t, DuplicateMessages, "DuplicateMessages must be non-nil after Register")
	assert.NotNil(t, DLQMessages, "DLQMessages must be non-nil after Register")
	assert.NotNil(t, DependencyRequestSeconds, "DependencyRequestSeconds must be non-nil after Register")
	assert.NotNil(t, ProcessedEventsDuplicatesTotal)
	assert.NotNil(t, DependencyCallDurationSeconds)
	assert.NotNil(t, ConsumedEventRejected)
	assert.NotNil(t, UnknownEventAcknowledged)
	assert.NotNil(t, NotificationsWrittenTotal)
	assert.NotNil(t, DeliveriesWrittenTotal)
	assert.NotNil(t, CollapseTotal)
	assert.NotNil(t, TenantGateTotal)
	assert.NotNil(t, UserGateTotal)
	assert.NotNil(t, CacheErrors)
	assert.NotNil(t, RecipientUnresolvedTotal)
	assert.NotNil(t, HoldCreatedTotal)
	assert.NotNil(t, OutboxRelayPublishedTotal)
	assert.NotNil(t, OutboxRelayLagSeconds)
	assert.NotNil(t, ConsumerStallTotal)
}

// ── Inc* helpers — non-nil branch ─────────────────────────────────────────────

func TestIncDuplicate_NonNil(t *testing.T) {
	initForTest(t)
	assert.NotPanics(t, func() {
		IncDuplicate(context.Background(), "auth-notification-q", "PasswordReset")
	})
}

func TestIncConsumedEventRejected_NonNil(t *testing.T) {
	initForTest(t)
	assert.NotPanics(t, func() {
		IncConsumedEventRejected("PasswordReset", "schema_invalid")
	})
}

func TestIncNotificationWritten_NonNil(t *testing.T) {
	initForTest(t)
	assert.NotPanics(t, func() { IncNotificationWritten("auth.password_reset", "high") })
}

func TestIncDeliveryWritten_NonNil(t *testing.T) {
	initForTest(t)
	assert.NotPanics(t, func() { IncDeliveryWritten("in_app", "pending") })
}

func TestIncCollapse_NonNil(t *testing.T) {
	initForTest(t)
	assert.NotPanics(t, func() { IncCollapse("auth.password_reset") })
}

func TestIncTenantGate_NonNil(t *testing.T) {
	initForTest(t)
	assert.NotPanics(t, func() { IncTenantGate("tender.received") })
}

func TestIncUserGate_NonNil(t *testing.T) {
	initForTest(t)
	assert.NotPanics(t, func() { IncUserGate("tender.received") })
}

func TestIncCacheError_NonNil(t *testing.T) {
	initForTest(t)
	assert.NotPanics(t, func() { IncCacheError("get") })
}

func TestObserveDependencyCall_NonNil(t *testing.T) {
	initForTest(t)
	assert.NotPanics(t, func() { ObserveDependencyCall("iam", "get_tenant_status", 0.025) })
}

func TestUnknownEventAcknowledged_NonNil(t *testing.T) {
	initForTest(t)
	assert.NotNil(t, UnknownEventAcknowledged)
	assert.NotPanics(t, func() {
		UnknownEventAcknowledged.WithLabelValues("SomeUnknownEvent").Inc()
	})
}

func TestIncRecipientUnresolved_NonNil(t *testing.T) {
	initForTest(t)
	assert.NotPanics(t, func() { IncRecipientUnresolved("security.password_changed", "no_roster") })
}

func TestIncHoldCreated_NonNil(t *testing.T) {
	initForTest(t)
	assert.NotPanics(t, func() { IncHoldCreated("access.removed_from_tenant") })
}

func TestIncOutboxRelayPublished_NonNil(t *testing.T) {
	initForTest(t)
	assert.NotPanics(t, func() { IncOutboxRelayPublished("NotificationCreated", "notification.events") })
}

func TestObserveOutboxRelayLag_NonNil(t *testing.T) {
	initForTest(t)
	assert.NotPanics(t, func() { ObserveOutboxRelayLag(0.5) })
}

func TestIncConsumerStall_NonNil(t *testing.T) {
	initForTest(t)
	assert.NotPanics(t, func() { IncConsumerStall("auth-notification-q") })
}
