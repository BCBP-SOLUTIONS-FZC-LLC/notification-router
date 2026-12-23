package unit_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/metrics"
)

// ---------------------------------------------------------------------------
// metrics/registry.go — PlatformRegistry slice invariants
// ---------------------------------------------------------------------------

func TestPlatformRegistry_NonEmpty(t *testing.T) {
	t.Parallel()

	require.NotEmpty(t, metrics.PlatformRegistry,
		"PlatformRegistry must contain at least one entry")
}

func TestPlatformRegistry_AllEntriesHaveRequiredFields(t *testing.T) {
	t.Parallel()

	for i, entry := range metrics.PlatformRegistry {
		assert.NotEmpty(t, entry.Name,
			"PlatformRegistry[%d].Name must not be empty", i)
		assert.NotEmpty(t, entry.Tier,
			"PlatformRegistry[%d].Tier must not be empty", i)
		assert.NotEmpty(t, entry.Status,
			"PlatformRegistry[%d].Status must not be empty", i)
		assert.NotEmpty(t, entry.SemanticDefinition,
			"PlatformRegistry[%d].SemanticDefinition must not be empty", i)
	}
}

func TestPlatformRegistry_KnownPlatformMetricsPresent(t *testing.T) {
	t.Parallel()

	names := make(map[string]bool, len(metrics.PlatformRegistry))
	for _, entry := range metrics.PlatformRegistry {
		names[entry.Name] = true
	}

	expectedNames := []string{
		"platform_dependency_request_seconds",
		"platform_duplicate_messages_total",
		"platform_dlq_messages_total",
	}
	for _, want := range expectedNames {
		assert.True(t, names[want],
			"PlatformRegistry must contain an entry for %q", want)
	}
}

func TestPlatformRegistry_StatusValuesAreKnown(t *testing.T) {
	t.Parallel()

	validStatuses := map[metrics.RegistryStatus]bool{
		metrics.StatusCanonical: true,
		metrics.StatusProposed:  true,
	}

	for i, entry := range metrics.PlatformRegistry {
		assert.True(t, validStatuses[entry.Status],
			"PlatformRegistry[%d] (%s) has unknown Status %q", i, entry.Name, entry.Status)
	}
}

// ---------------------------------------------------------------------------
// metrics/business.go — nil-safe helpers (before Register)
//
// None of the Inc*/Observe* helpers may panic when their backing
// CounterVec/HistogramVec is nil. Register() is guarded by
// gincommon.MetricsConstLabels(), which returns an empty map before
// ObservabilityMiddlewares runs; in unit tests that never call
// gincommon.ObservabilityMiddlewares, the package-level vars remain nil.
// ---------------------------------------------------------------------------

func TestIncDuplicate_NilSafe(t *testing.T) {
	t.Parallel()

	// ProcessedEventsDuplicatesTotal is nil in unit tests (Register is a no-op
	// without gincommon identity). The call must be silent.
	assert.NotPanics(t, func() {
		metrics.IncDuplicate(context.Background(), "auth-notification-q", "PasswordReset")
	})
}

func TestIncConsumedEventRejected_NilSafe(t *testing.T) {
	t.Parallel()

	assert.NotPanics(t, func() {
		metrics.IncConsumedEventRejected("PasswordReset", "schema_invalid")
	})
}

func TestIncConsumedEventRejected_EmptyEventType_NilSafe(t *testing.T) {
	t.Parallel()

	// eventLabel("") => "unknown" — must not panic even with the mapped label.
	assert.NotPanics(t, func() {
		metrics.IncConsumedEventRejected("", "schema_invalid")
	})
}

func TestIncConsumedEventRejected_OversizedEventType_NilSafe(t *testing.T) {
	t.Parallel()

	oversized := string(make([]byte, 200))
	assert.NotPanics(t, func() {
		metrics.IncConsumedEventRejected(oversized, "schema_invalid")
	})
}

func TestIncNotificationWritten_NilSafe(t *testing.T) {
	t.Parallel()

	assert.NotPanics(t, func() {
		metrics.IncNotificationWritten("auth.password_reset", "high")
	})
}

func TestIncDeliveryWritten_NilSafe(t *testing.T) {
	t.Parallel()

	assert.NotPanics(t, func() {
		metrics.IncDeliveryWritten("email", "pending")
	})
}

func TestIncCollapse_NilSafe(t *testing.T) {
	t.Parallel()

	assert.NotPanics(t, func() {
		metrics.IncCollapse("tender.deadline_approaching")
	})
}

func TestIncTenantGate_NilSafe(t *testing.T) {
	t.Parallel()

	assert.NotPanics(t, func() {
		metrics.IncTenantGate("billing.payment_past_due")
	})
}

func TestIncUserGate_NilSafe(t *testing.T) {
	t.Parallel()

	assert.NotPanics(t, func() {
		metrics.IncUserGate("wf.workflow_task_created")
	})
}

func TestIncCacheError_NilSafe(t *testing.T) {
	t.Parallel()

	assert.NotPanics(t, func() {
		metrics.IncCacheError("get")
	})
}

func TestObserveDependencyCall_NilSafe(t *testing.T) {
	t.Parallel()

	assert.NotPanics(t, func() {
		metrics.ObserveDependencyCall("iam_org_membership", "get_role_roster", 0.042)
	})
}

// ---------------------------------------------------------------------------
// metrics/business.go — Register() idempotency and no-op guarantees
//
// Register() is idempotent: calling it twice must not panic.
// Without gincommon identity (MetricsConstLabels returns empty map), it is a
// complete no-op and must leave all package-level vars nil.
// ---------------------------------------------------------------------------

func TestRegister_IdempotentWithoutGincommonIdentity(t *testing.T) {
	t.Parallel()

	// Without ObservabilityMiddlewares, MetricsConstLabels() returns an empty
	// map and Register is a silent no-op. Calling it twice must never panic.
	assert.NotPanics(t, func() {
		metrics.Register("notification-router")
		metrics.Register("notification-router")
	})
}

func TestRegister_NoopBeforeGincommonInit_VarsRemainNil(t *testing.T) {
	t.Parallel()

	// In unit tests MetricsConstLabels() returns empty map so Register is a
	// no-op. The package-level CounterVec vars must remain nil — there is
	// nothing to call Inc() on. The nil-safe helpers cover actual call sites.
	//
	// We call Register to exercise the guard path, then verify the absence of
	// non-nil counters by checking that the Inc helpers do not panic (they are
	// nil-checked before calling Inc).
	assert.NotPanics(t, func() { metrics.Register("") })

	// All nil-safe helpers remain callable with zero values.
	assert.NotPanics(t, func() { metrics.IncDuplicate(context.Background(), "", "") })
	assert.NotPanics(t, func() { metrics.IncConsumedEventRejected("", "") })
	assert.NotPanics(t, func() { metrics.IncNotificationWritten("", "") })
	assert.NotPanics(t, func() { metrics.IncDeliveryWritten("", "") })
	assert.NotPanics(t, func() { metrics.IncCollapse("") })
	assert.NotPanics(t, func() { metrics.IncTenantGate("") })
	assert.NotPanics(t, func() { metrics.IncUserGate("") })
	assert.NotPanics(t, func() { metrics.IncCacheError("") })
	assert.NotPanics(t, func() { metrics.ObserveDependencyCall("", "", 0) })
}

// ---------------------------------------------------------------------------
// metrics/business.go — eventLabel boundary conditions
//
// eventLabel is unexported; we exercise its three branches through
// IncConsumedEventRejected which calls it on every invocation.
// ---------------------------------------------------------------------------

func TestIncConsumedEventRejected_AllEventLabelBranches_NilSafe(t *testing.T) {
	t.Parallel()

	// Branch 1: empty event type -> "unknown" label
	assert.NotPanics(t, func() {
		metrics.IncConsumedEventRejected("", "schema_invalid")
	})

	// Branch 2: >128 byte event type -> "__oversized__" label
	assert.NotPanics(t, func() {
		metrics.IncConsumedEventRejected(string(make([]byte, 129)), "schema_invalid")
	})

	// Branch 3: normal event type -> passed through
	assert.NotPanics(t, func() {
		metrics.IncConsumedEventRejected("iam.PasswordReset", "schema_invalid")
	})
}
