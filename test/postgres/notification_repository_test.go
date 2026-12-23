//go:build integration

package postgres_test

// notification_repository_test.go exercises NotificationRepository against a
// real PostgreSQL instance spun up by setupTestDB (harness_test.go). Each test
// function calls t.Parallel() and creates its own throwaway container so tests
// can run fully in parallel (TEST_POSTGRES_PARALLEL=4 in the Makefile) without
// sharing state.
//
// Invariant coverage:
//   IDEMP-1   — deterministic UUIDv5 PK, ON CONFLICT DO NOTHING makes replay a no-op
//   COLLAPSE-1 — InsertOrCollapse increments collapse_count on the locked row
//   COLLAPSE-2 — FindForCollapse holds FOR UPDATE to serialize concurrent inserts
//   RLS-6     — app.tenant_id GUC is scoped to the transaction; cross-tenant
//               inserts are blocked by the tenant_isolation policy

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pgadapter "github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/postgres"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
)

// newNotification builds a minimal Notification for use in notification
// repository tests. CollapseKey is left empty by default; set it on the
// returned struct when collapse behaviour is under test.
//
// CreatedAt is truncated to microsecond precision to match the timestamptz
// resolution PostgreSQL stores.
func newNotification(tenantID, userID uuid.UUID, typeCode string) *domain.Notification {
	sourceEventID := uuid.New()
	return &domain.Notification{
		ID:            domain.NewNotificationID(sourceEventID, userID, typeCode),
		TenantID:      tenantID,
		UserID:        userID,
		TypeCode:      typeCode,
		Urgency:       domain.UrgencyNormal,
		CollapseKey:   "",
		CollapseCount: 1,
		Title:         "Test notification",
		DeepLink:      "/test",
		SourceEventID: sourceEventID,
		CreatedAt:     time.Now().UTC().Truncate(time.Microsecond),
	}
}

// ── tests ─────────────────────────────────────────────────────────────────────

// TestNotifRepo_InsertOrCollapse_HappyPath verifies that inserting a new
// notification for the first time returns inserted=true and that exactly one
// row appears in the notifications table (verified via the superuser rawPool).
func TestNotifRepo_InsertOrCollapse_HappyPath(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)

	tenantID := uuid.New()
	userID := uuid.New()

	repo := pgadapter.NewNotificationRepository(appPool)
	n := newNotification(tenantID, userID, "auth.password_reset")

	txCtx := withTenant(ctx, tenantID)
	inserted, err := repo.InsertOrCollapse(txCtx, n)

	require.NoError(t, err)
	assert.True(t, inserted, "first insert must return inserted=true")

	// Assert exactly one row in the DB via the superuser pool (no RLS filter).
	var count int
	err = rawPool.QueryRow(ctx,
		`SELECT COUNT(*) FROM notifications WHERE id = $1`, n.ID,
	).Scan(&count)
	require.NoError(t, err)
	assert.Equal(t, 1, count, "exactly one notifications row must exist after insert")
}

// TestNotifRepo_InsertOrCollapse_IdempotentReplay tests IDEMP-1: inserting the
// same notification twice (same deterministic UUIDv5 ID and created_at) must be
// a no-op — the second call returns inserted=false and only one row exists.
func TestNotifRepo_InsertOrCollapse_IdempotentReplay(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)

	tenantID := uuid.New()
	userID := uuid.New()

	repo := pgadapter.NewNotificationRepository(appPool)
	n := newNotification(tenantID, userID, "auth.password_reset")

	txCtx := withTenant(ctx, tenantID)

	// First insert — must succeed.
	inserted1, err := repo.InsertOrCollapse(txCtx, n)
	require.NoError(t, err)
	require.True(t, inserted1, "first call must return inserted=true")

	// Second insert — same ID, same created_at: ON CONFLICT DO NOTHING (IDEMP-1).
	inserted2, err := repo.InsertOrCollapse(txCtx, n)
	require.NoError(t, err)
	assert.False(t, inserted2, "idempotent replay must return inserted=false (IDEMP-1)")

	// Exactly one row in the DB — the second write must be a no-op.
	var count int
	err = rawPool.QueryRow(ctx,
		`SELECT COUNT(*) FROM notifications WHERE id = $1`, n.ID,
	).Scan(&count)
	require.NoError(t, err)
	assert.Equal(t, 1, count, "only one row must exist after idempotent replay (IDEMP-1)")
}

// TestNotifRepo_InsertOrCollapse_CollapseExisting tests COLLAPSE-1: when a
// matching unread notification exists and is locked by FindForCollapse, a second
// InsertOrCollapse must increment collapse_count and return inserted=false.
//
// The seed notification is inserted via the superuser rawPool to bypass RLS on
// the initial write; subsequent repository calls use the app pool (RLS enforced).
func TestNotifRepo_InsertOrCollapse_CollapseExisting(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)

	tenantID := uuid.New()
	userID := uuid.New()
	const collapseKey = "workflow.task.assigned"

	// Seed an existing unread notification with a known collapse_key via the
	// superuser pool so we can bypass RLS on the initial write.
	seedSourceEventID := uuid.New()
	seedCreatedAt := time.Now().UTC().Add(-1 * time.Minute).Truncate(time.Microsecond)
	seedID := domain.NewNotificationID(seedSourceEventID, userID, "workflow.task.assigned")
	_, err := rawPool.Exec(ctx, `
		INSERT INTO notifications
			(id, tenant_id, user_id, type_code, urgency, collapse_key, collapse_count,
			 title, deep_link, source_event_id, created_at)
		VALUES ($1,$2,$3,'workflow.task.assigned','normal',$4,1,'Existing','/',$5,$6)`,
		seedID, tenantID, userID, collapseKey, seedSourceEventID, seedCreatedAt,
	)
	require.NoError(t, err, "seed existing unread notification")

	repo := pgadapter.NewNotificationRepository(appPool)
	txCtx := withTenant(ctx, tenantID)
	window := 10 * time.Minute

	// FindForCollapse must find and lock the existing row (COLLAPSE-2).
	candidate, err := repo.FindForCollapse(txCtx, tenantID, userID, collapseKey, window)
	require.NoError(t, err)
	require.NotNil(t, candidate, "FindForCollapse must return the existing unread row")
	assert.Equal(t, seedID, candidate.ID)

	// Build the new notification with the same collapse_key.
	n := newNotification(tenantID, userID, "workflow.task.assigned")
	n.CollapseKey = collapseKey

	// InsertOrCollapse must collapse into the existing row (COLLAPSE-1).
	inserted, err := repo.InsertOrCollapse(txCtx, n)
	require.NoError(t, err)
	assert.False(t, inserted, "collapse must return inserted=false (COLLAPSE-1)")

	// Verify collapse_count was incremented on the existing row.
	var collapseCount int
	err = rawPool.QueryRow(ctx,
		`SELECT collapse_count FROM notifications WHERE id = $1`, seedID,
	).Scan(&collapseCount)
	require.NoError(t, err)
	assert.Equal(t, 2, collapseCount, "collapse_count must be incremented to 2 (COLLAPSE-1)")

	// The new notification must NOT have been inserted as a separate row.
	var newCount int
	err = rawPool.QueryRow(ctx,
		`SELECT COUNT(*) FROM notifications WHERE id = $1`, n.ID,
	).Scan(&newCount)
	require.NoError(t, err)
	assert.Equal(t, 0, newCount, "collapsed notification must not produce a new row")
}

// TestNotifRepo_InsertOrCollapse_NoCollapseWhenRead verifies that a candidate
// notification that has already been read (read_at IS NOT NULL) is not collapsed
// into — InsertOrCollapse falls through to INSERT and returns inserted=true.
func TestNotifRepo_InsertOrCollapse_NoCollapseWhenRead(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)

	tenantID := uuid.New()
	userID := uuid.New()
	const collapseKey = "billing.payment.past_due"

	// Seed a read notification (read_at set) with the same collapse_key.
	readAt := time.Now().UTC().Add(-2 * time.Minute).Truncate(time.Microsecond)
	seedCreatedAt := time.Now().UTC().Add(-5 * time.Minute).Truncate(time.Microsecond)
	seedSourceEventID := uuid.New()
	seedID := domain.NewNotificationID(seedSourceEventID, userID, "billing.payment.past_due")
	_, err := rawPool.Exec(ctx, `
		INSERT INTO notifications
			(id, tenant_id, user_id, type_code, urgency, collapse_key, collapse_count,
			 title, deep_link, source_event_id, created_at, read_at)
		VALUES ($1,$2,$3,'billing.payment.past_due','normal',$4,1,'Read notif','/',$5,$6,$7)`,
		seedID, tenantID, userID, collapseKey, seedSourceEventID, seedCreatedAt, readAt,
	)
	require.NoError(t, err, "seed read notification")

	repo := pgadapter.NewNotificationRepository(appPool)
	txCtx := withTenant(ctx, tenantID)

	// FindForCollapse must return nil — the candidate is read (read_at IS NOT NULL).
	candidate, err := repo.FindForCollapse(txCtx, tenantID, userID, collapseKey, 10*time.Minute)
	require.NoError(t, err)
	assert.Nil(t, candidate, "FindForCollapse must return nil for a read notification")

	// InsertOrCollapse must fall through to INSERT because there is no unread candidate.
	n := newNotification(tenantID, userID, "billing.payment.past_due")
	n.CollapseKey = collapseKey

	inserted, err := repo.InsertOrCollapse(txCtx, n)
	require.NoError(t, err)
	assert.True(t, inserted, "must insert new row when candidate is read")

	// New row must exist.
	var count int
	err = rawPool.QueryRow(ctx,
		`SELECT COUNT(*) FROM notifications WHERE id = $1`, n.ID,
	).Scan(&count)
	require.NoError(t, err)
	assert.Equal(t, 1, count, "new notification row must be inserted when candidate is read")
}

// TestNotifRepo_FindForCollapse_ReturnsNilWhenNoCandidateExists verifies that
// FindForCollapse returns (nil, nil) when no matching unread row exists in the
// notifications table.
func TestNotifRepo_FindForCollapse_ReturnsNilWhenNoCandidateExists(t *testing.T) {
	t.Parallel()

	appPool, _, ctx := setupTestDB(t)

	tenantID := uuid.New()
	userID := uuid.New()

	repo := pgadapter.NewNotificationRepository(appPool)
	txCtx := withTenant(ctx, tenantID)

	candidate, err := repo.FindForCollapse(txCtx, tenantID, userID, "nonexistent.collapse.key", 10*time.Minute)

	require.NoError(t, err, "FindForCollapse must not error when no candidate exists")
	assert.Nil(t, candidate, "FindForCollapse must return nil when no candidate exists")
}

// TestNotifRepo_FindForCollapse_ReturnsNilAfterWindow verifies that
// FindForCollapse returns nil when a matching unread notification exists but its
// created_at is older than the collapse window (COLLAPSE-1 window boundary).
func TestNotifRepo_FindForCollapse_ReturnsNilAfterWindow(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)

	tenantID := uuid.New()
	userID := uuid.New()
	const collapseKey = "tender.deadline.approaching"

	// Seed a notification that is 30 minutes old — outside a 10-minute window.
	oldCreatedAt := time.Now().UTC().Add(-30 * time.Minute).Truncate(time.Microsecond)
	seedSourceEventID := uuid.New()
	seedID := domain.NewNotificationID(seedSourceEventID, userID, "tender.deadline.approaching")
	_, err := rawPool.Exec(ctx, `
		INSERT INTO notifications
			(id, tenant_id, user_id, type_code, urgency, collapse_key, collapse_count,
			 title, deep_link, source_event_id, created_at)
		VALUES ($1,$2,$3,'tender.deadline.approaching','normal',$4,1,'Old notif','/',$5,$6)`,
		seedID, tenantID, userID, collapseKey, seedSourceEventID, oldCreatedAt,
	)
	require.NoError(t, err, "seed old notification outside window")

	repo := pgadapter.NewNotificationRepository(appPool)
	txCtx := withTenant(ctx, tenantID)

	// 10-minute window — the 30-minute-old row must not be found.
	candidate, err := repo.FindForCollapse(txCtx, tenantID, userID, collapseKey, 10*time.Minute)

	require.NoError(t, err, "FindForCollapse must not error")
	assert.Nil(t, candidate,
		"FindForCollapse must return nil when candidate is outside the collapse window")
}

// TestNotifRepo_InsertOrCollapse_RLS_BlocksCrossTenant verifies RLS-6 / IDEMP-1
// cross-tenant isolation: when the GUC app.tenant_id is set to tenantA but the
// notification row carries tenantB, the INSERT must be blocked by the
// tenant_isolation RLS policy and an error must be returned.
//
// This exercises the WITH CHECK clause of the policy on the notifications table:
//
//	WITH CHECK (rls_check_tenant(tenant_id, 'notifications'))
//
// which compares current_setting('app.tenant_id', true) against the row's
// tenant_id column.
func TestNotifRepo_InsertOrCollapse_RLS_BlocksCrossTenant(t *testing.T) {
	t.Parallel()

	appPool, _, ctx := setupTestDB(t)

	tenantA := uuid.New()
	tenantB := uuid.New()
	userID := uuid.New()

	repo := pgadapter.NewNotificationRepository(appPool)

	// Set GUC to tenantA — the pool will issue SET LOCAL app.tenant_id = tenantA.
	txCtx := withTenant(ctx, tenantA)

	// Build a notification that belongs to tenantB (mismatched tenant_id).
	n := newNotification(tenantB, userID, "auth.password_reset")

	// InsertOrCollapse must fail because the RLS WITH CHECK policy blocks the
	// INSERT: app.tenant_id (tenantA) != row.tenant_id (tenantB).
	_, err := repo.InsertOrCollapse(txCtx, n)

	require.Error(t, err,
		"InsertOrCollapse must return an error when app.tenant_id != row.tenant_id (RLS-6)")
}
