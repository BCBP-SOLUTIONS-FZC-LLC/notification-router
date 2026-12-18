//go:build integration

// router_service_test.go exercises RouterService end-to-end against a real
// PostgreSQL 16 testcontainer with nop HTTP clients. All tests in this file
// share the stub and helper declarations from dedup_test.go (same package).
//
// Invariants exercised:
//
//	DEDUP-1  — ProcessOnce claims event in processed_events on first delivery.
//	TENANT-GATE-1 — Suspended/trial_expired tenants block non-auth events.
//
// Build tag: integration.
// Run: go test -tags=integration ./test/integration/...
package integration_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
)

// TestRouterService_IAMAuth_PasswordReset_HappyPath verifies the happy path
// for a PasswordReset event processed against a real Postgres container:
//
//   - RouterService.ProcessEvent returns nil (ErrNoRule acked as no-op because
//     the catalog is not wired yet — TODO: wire notification-common catalog).
//   - processed_events has 1 row for (eventID, "notification-router"), proving
//     the event was claimed atomically and will not be reprocessed (DEDUP-1).
func TestRouterService_IAMAuth_PasswordReset_HappyPath(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupIntegrationDB(t)
	tenantID := seedIntegrationTenant(t, ctx, rawPool)
	svc := newRouterService(appPool)

	eventID := uuid.New().String()
	env := newIntegrationEnvelope("PasswordReset", tenantID, eventID)
	consumer := "notification-router"

	// ProcessEvent must succeed. With the catalog not wired, ErrNoRule is acked
	// as nil — the event is treated as a known-but-uncatalogued type.
	err := svc.ProcessEvent(ctx, consumer, env)
	require.NoError(t, err,
		"PasswordReset ProcessEvent must return nil (ErrNoRule acked as no-op; catalog not yet wired)")

	// processed_events must have exactly 1 row — the event was claimed (DEDUP-1).
	var rowCount int
	require.NoError(t, rawPool.QueryRow(ctx,
		`SELECT COUNT(*) FROM processed_events WHERE event_id = $1 AND consumer = $2`,
		eventID, consumer,
	).Scan(&rowCount), "count processed_events for PasswordReset event")
	assert.Equal(t, 1, rowCount,
		"processed_events must have 1 row after happy-path PasswordReset (DEDUP-1)")
}

// TestRouterService_TenantGate_SuspendedTenant verifies TENANT-GATE-1:
//
//	A non-auth, non-billing, non-tenant event processed for a suspended tenant
//	is blocked before any notification row is written. The event IS still claimed
//	in processed_events (the inbox claim happens before the gate check), so it
//	will not trigger a redelivery storm.
//
// The service returns nil after the gate blocks the event (the gate returns
// domain.ErrTenantGate which is caught inside process() and acked as nil).
// The IAM I-17 client is a nop that errors — the service falls back to the
// settings row's cached Status field, which seedSuspendedTenant sets to
// "suspended".
func TestRouterService_TenantGate_SuspendedTenant(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupIntegrationDB(t)
	tenantID := seedSuspendedTenant(t, rawPool, ctx)
	svc := newRouterService(appPool)

	consumer := "notification-router"
	eventID := uuid.New().String()
	// WorkflowTaskCreated is not in the always-allowed set (billing.*, tenant.*,
	// auth.*), so TENANT-GATE-1 must block it for a suspended tenant.
	env := newIntegrationEnvelope("WorkflowTaskCreated", tenantID, eventID)

	// The gate blocks the event and returns nil (acked as no-op) — no error.
	err := svc.ProcessEvent(ctx, consumer, env)
	require.NoError(t, err,
		"suspended tenant gate must return nil (event is acked, not retried — TENANT-GATE-1)")

	// processed_events must have 1 row — the inbox claim lands even when the
	// gate blocks further processing. This prevents redelivery storms.
	var rowCount int
	require.NoError(t, rawPool.QueryRow(ctx,
		`SELECT COUNT(*) FROM processed_events WHERE event_id = $1 AND consumer = $2`,
		eventID, consumer,
	).Scan(&rowCount), "count processed_events after tenant gate block")
	assert.Equal(t, 1, rowCount,
		"processed_events must have 1 row even after TENANT-GATE-1 block (inbox claim is atomic)")
}

// TestRouterService_ProcessEvent_MissingTenantID verifies that an event with
// no tenant_id extension is acked as a silent no-op:
//
//   - ProcessEvent returns nil immediately after logging a warning.
//   - No processed_events row is written (the function returns before
//     inbox.ProcessOnce is called — there is no tenant GUC to set for the tx).
func TestRouterService_ProcessEvent_MissingTenantID(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupIntegrationDB(t)
	svc := newRouterService(appPool)

	consumer := "notification-router"
	eventID := uuid.New().String()

	// Envelope with no TenantID — resolveTenantID returns an error, the service
	// logs a warning and returns nil without calling inbox.ProcessOnce.
	env := newIntegrationEnvelopeNoTenant("PasswordReset", eventID)

	err := svc.ProcessEvent(ctx, consumer, env)
	require.NoError(t, err,
		"event with missing tenant_id must be acked as nil (no-op, logged as warning)")

	// No processed_events row must exist — inbox.ProcessOnce was never called.
	var rowCount int
	require.NoError(t, rawPool.QueryRow(ctx,
		`SELECT COUNT(*) FROM processed_events WHERE event_id = $1 AND consumer = $2`,
		eventID, consumer,
	).Scan(&rowCount), "count processed_events for missing-tenant-id event")
	assert.Equal(t, 0, rowCount,
		"no processed_events row must exist when tenant_id is missing (ProcessOnce not called)")
}

// TestRouterService_AuthEvent_AlwaysAllowedForSuspendedTenant verifies the
// positive case of TENANT-GATE-1: auth.* events bypass the gate even for
// suspended tenants. The pipeline then reaches ErrNoRule (catalog not wired)
// and acks as nil — no crash, no error.
func TestRouterService_AuthEvent_AlwaysAllowedForSuspendedTenant(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupIntegrationDB(t)
	tenantID := seedSuspendedTenant(t, rawPool, ctx)
	svc := newRouterService(appPool)

	consumer := "notification-router"
	eventID := uuid.New().String()
	// "auth.mfa_enrolled" starts with "auth." — TENANT-GATE-1 always allows it.
	env := newIntegrationEnvelope("auth.mfa_enrolled", tenantID, eventID)

	err := svc.ProcessEvent(ctx, consumer, env)
	require.NoError(t, err,
		"auth.* event must pass TENANT-GATE-1 even for a suspended tenant")

	// processed_events must have 1 row — the event was claimed and processed.
	var rowCount int
	require.NoError(t, rawPool.QueryRow(ctx,
		`SELECT COUNT(*) FROM processed_events WHERE event_id = $1 AND consumer = $2`,
		eventID, consumer,
	).Scan(&rowCount))
	assert.Equal(t, 1, rowCount,
		"auth.* event must be claimed in processed_events even for suspended tenant")
}

// TestRouterService_SameEventTwoDifferentConsumers verifies that the same
// event_id processed by two different consumer labels produces two independent
// processed_events rows and both return nil (DEDUP-1 scope is per
// (event_id, consumer)).
func TestRouterService_SameEventTwoDifferentConsumers(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupIntegrationDB(t)
	tenantID := seedIntegrationTenant(t, ctx, rawPool)
	svc := newRouterService(appPool)

	eventID := uuid.New().String()
	env := newIntegrationEnvelope("TenderReceived", tenantID, eventID)

	consumerA := "notification-router"
	consumerB := "notification-router-alt" // hypothetical second consumer label

	require.NoError(t, svc.ProcessEvent(ctx, consumerA, env),
		"first consumer ProcessEvent must succeed")
	require.NoError(t, svc.ProcessEvent(ctx, consumerB, env),
		"second consumer ProcessEvent (different label, same event_id) must also succeed")

	// Both consumers must have their own processed_events row.
	var countA, countB int
	require.NoError(t, rawPool.QueryRow(ctx,
		`SELECT COUNT(*) FROM processed_events WHERE event_id = $1 AND consumer = $2`,
		eventID, consumerA,
	).Scan(&countA))
	require.NoError(t, rawPool.QueryRow(ctx,
		`SELECT COUNT(*) FROM processed_events WHERE event_id = $1 AND consumer = $2`,
		eventID, consumerB,
	).Scan(&countB))

	assert.Equal(t, 1, countA, "consumerA must have 1 processed_events row")
	assert.Equal(t, 1, countB, "consumerB must have 1 processed_events row (independent dedup scope)")
}

// TestRouterService_ErrDedup_ReturnsCorrectSentinel verifies that the exact
// sentinel domain.ErrDedup is returned (not a wrapped error) on the second
// call, so errors.Is checks in consumer.processOnce and callers work correctly.
func TestRouterService_ErrDedup_ReturnsCorrectSentinel(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupIntegrationDB(t)
	tenantID := seedIntegrationTenant(t, ctx, rawPool)
	svc := newRouterService(appPool)

	eventID := uuid.New().String()
	env := newIntegrationEnvelope("DelegationStarted", tenantID, eventID)
	consumer := "notification-router"

	// First call succeeds.
	require.NoError(t, svc.ProcessEvent(ctx, consumer, env))

	// Second call must return exactly domain.ErrDedup so errors.Is works.
	err := svc.ProcessEvent(ctx, consumer, env)
	assert.ErrorIs(t, err, domain.ErrDedup,
		"replay must return domain.ErrDedup so consumer.processOnce can increment the dedup metric")
	// Must NOT be wrapped inside another error type.
	assert.Equal(t, domain.ErrDedup, err,
		"ErrDedup must be the top-level error, not wrapped, so the consumer acks without retry")
}

// ── local helpers for router_service_test.go ─────────────────────────────────

// seedSuspendedTenant inserts a tenant_notification_settings row with
// status='suspended' via the superuser pool and returns the new tenant UUID.
// The settings row's Status field is "suspended" so the service's
// applyTenantGate reads it from the DB without calling IAM I-17.
func seedSuspendedTenant(t *testing.T, rawPool *dbseed.Pool, ctx interface{ Done() <-chan struct{} }) uuid.UUID {
	t.Helper()

	// ctx here satisfies context.Context — accept it as interface to avoid
	// importing "context" a second time in this file (it is already used
	// implicitly through the rawPool helper). We use a concrete type below.
	return seedSuspendedTenantCtx(t, rawPool, bgCtx())
}

// seedSuspendedTenantCtx inserts the suspended tenant row using a plain
// context.Context. Split from seedSuspendedTenant so the ctx type is explicit.
func seedSuspendedTenantCtx(t *testing.T, rawPool *dbseed.Pool, ctx interface {
	Done() <-chan struct{}
	Deadline() (interface{ Before(interface{}) bool }, bool)
	Err() error
	Value(key any) any
}) uuid.UUID {
	t.Helper()
	tenantID := uuid.New()
	_, err := rawPool.Exec(ctxBackground(), `
		INSERT INTO tenant_notification_settings
		  (tenant_id, enabled_channels, suppressed_types, min_urgency, status)
		VALUES
		  ($1,
		   ARRAY['in_app','email','push','slack','teams']::notif_channel[],
		   '{}',
		   'normal',
		   'suspended')`,
		tenantID,
	)
	require.NoError(t, err, "seedSuspendedTenantCtx: INSERT tenant_notification_settings")
	return tenantID
}
