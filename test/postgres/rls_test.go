//go:build integration

package postgres_test

// rls_test.go — Postgres integration tests for Row-Level Security invariants
// RLS-1 through RLS-6 (database-schema.md).
//
// Every test spins its own testcontainers Postgres via setupTestDB(t) so they
// can run in parallel without schema or data leaking between them.
//
// RLS policy recap (schema.sql):
//
//	notifications            — ENABLE + FORCE RLS; policy tenant_isolation uses
//	                           rls_check_tenant(tenant_id, 'notifications') for
//	                           both USING and WITH CHECK.
//	notification_deliveries  — ENABLE + FORCE RLS; policy checks via JOIN on
//	                           notifications.tenant_id.
//
//	rls_check_tenant(tid, tbl) = current_setting('app.tenant_id', true) = tid::text
//
// The app pool (notification_router_test role) is opened with
// GUCProvider = pgcommon.GUCSetFromContext. requestctx.WithTenant sets both
// the pgcommon GUC key and port.WithTenant so every pool checkout issues
// SET LOCAL app.tenant_id = <tenantID> (RLS-6).
//
// Tests:
//
//	TestRLS_RouterService_NoCrossTenantLeak    — RLS-1/RLS-3: tenantB cannot read tenantA rows
//	TestRLS_GUCSetFromContext_Sets_app_tenant_id — RLS-6: withTenant → GUC wired correctly
//	TestRLS_BlocksInsertForWrongTenant         — RLS-2/WITH CHECK: insert with mismatched tenant_id rejected
//	TestRLS_SameTransactionIsolation           — RLS-4: two tenants in one test, each sees only its own rows

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/postgres"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/google/uuid"
)

// ---------------------------------------------------------------------------
// TestRLS_RouterService_NoCrossTenantLeak (RLS-1, RLS-3)
// ---------------------------------------------------------------------------
// 1. Seed a notification for tenantA via the superuser pool (bypasses RLS).
// 2. Open a RunInTx scoped to tenantB via withTenant(ctx, tenantB).
// 3. SELECT from notifications filtering by tenantA.tenant_id → must return
//    0 rows because the USING clause of the tenant_isolation policy hides rows
//    whose tenant_id does not match app.tenant_id (FORCE ROW LEVEL SECURITY).

func TestRLS_RouterService_NoCrossTenantLeak(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)

	tenantA := uuid.New()
	tenantB := uuid.New()
	userA := uuid.New()

	// Seed tenantA settings so the INSERT below succeeds (FK not enforced here,
	// but the row is useful for realistic seeds in future tests).
	seedTenant(t, ctx, rawPool, "tenantA")

	// Insert a notifications row for tenantA as superuser (bypasses RLS).
	now := time.Now().UTC().Truncate(time.Microsecond)
	_, err := rawPool.Exec(ctx, `
		INSERT INTO notifications
		  (id, tenant_id, user_id, type_code, urgency,
		   collapse_key, collapse_count, title, deep_link,
		   source_event_id, created_at)
		VALUES
		  ($1, $2, $3, 'PasswordReset', 'normal', 'PasswordReset', 1, 'title', '', $4, $5)`,
		uuid.New(), tenantA, userA, uuid.New(), now,
	)
	require.NoError(t, err, "superuser seed for tenantA notification")

	// Confirm the row exists via superuser (RLS bypassed).
	var superCount int
	require.NoError(t,
		rawPool.QueryRow(ctx,
			"SELECT COUNT(*) FROM notifications WHERE tenant_id = $1", tenantA,
		).Scan(&superCount),
	)
	require.Equal(t, 1, superCount, "superuser must see the seeded tenantA row")

	// Open a transaction scoped to tenantB — GUC = tenantB.String().
	// Under FORCE RLS, every SELECT is filtered by tenant_isolation USING clause.
	runner := postgres.NewTxRunner(appPool, nil)
	ctxB := withTenant(ctx, tenantB)

	var appCount int
	readErr := runner.RunInTx(ctxB, func(txCtx context.Context) error {
		tx, ok := port.TxFromContext(txCtx)
		require.True(t, ok)
		return tx.QueryRow(txCtx,
			"SELECT COUNT(*) FROM notifications WHERE tenant_id = $1", tenantA,
		).Scan(&appCount)
	})

	require.NoError(t, readErr,
		"SELECT as tenantB must not error — RLS silently returns 0 rows, not an error")
	assert.Equal(t, 0, appCount,
		"RLS-1/RLS-3: tenantB must see 0 rows from tenantA's notifications (FORCE ROW LEVEL SECURITY)")
}

// ---------------------------------------------------------------------------
// TestRLS_GUCSetFromContext_Sets_app_tenant_id (RLS-6)
// ---------------------------------------------------------------------------
// requestctx.WithTenant stores tenantID in the pgcommon GUCSet. The app pool's
// GUCProvider (pgcommon.GUCSetFromContext) reads the GUCSet on every checkout
// and issues SET LOCAL app.tenant_id = '<tenantID>'. This test verifies the
// full chain end-to-end:
//
//  1. withTenant(ctx, tenantA) sets GUCSet.TenantID.
//  2. RunInTx acquires a connection → GUCProvider fires → GUC is SET LOCAL.
//  3. current_setting('app.tenant_id', true) inside the tx must equal
//     tenantA.String().
//  4. INSERT for tenantA with the matching GUC must succeed (WITH CHECK passes).

func TestRLS_GUCSetFromContext_Sets_app_tenant_id(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)

	tenantA := uuid.New()
	seedTenant(t, ctx, rawPool, "tenantA")

	ctxA := withTenant(ctx, tenantA)
	runner := postgres.NewTxRunner(appPool, nil)

	var gucValue string
	var insertedID uuid.UUID

	err := runner.RunInTx(ctxA, func(txCtx context.Context) error {
		tx, ok := port.TxFromContext(txCtx)
		require.True(t, ok)

		// 1. Read the GUC the pool checkout set.
		if scanErr := tx.QueryRow(txCtx,
			"SELECT current_setting('app.tenant_id', true)",
		).Scan(&gucValue); scanErr != nil {
			return scanErr
		}

		// 2. INSERT a notification for tenantA — WITH CHECK must accept it because
		//    tenant_id = $1 matches current_setting('app.tenant_id', true).
		insertedID = uuid.New()
		now := time.Now().UTC().Truncate(time.Microsecond)
		_, execErr := tx.Exec(txCtx, `
			INSERT INTO notifications
			  (id, tenant_id, user_id, type_code, urgency,
			   collapse_key, collapse_count, title, deep_link,
			   source_event_id, created_at)
			VALUES
			  ($1, $2, $3, 'PasswordReset', 'normal', 'PasswordReset', 1, '', '', $4, $5)`,
			insertedID, tenantA, uuid.New(), uuid.New(), now,
		)
		return execErr
	})

	require.NoError(t, err,
		"RunInTx with tenantA GUC must succeed: GUC matches tenant_id in both USING and WITH CHECK")
	assert.Equal(t, tenantA.String(), gucValue,
		"RLS-6: app.tenant_id GUC must equal tenantA.String() inside the transaction")

	// Confirm the row is committed and visible via superuser.
	var count int
	require.NoError(t,
		rawPool.QueryRow(ctx,
			"SELECT COUNT(*) FROM notifications WHERE id = $1", insertedID,
		).Scan(&count),
	)
	assert.Equal(t, 1, count, "tenantA notification must be committed and visible")
}

// ---------------------------------------------------------------------------
// TestRLS_BlocksInsertForWrongTenant (RLS-2, WITH CHECK)
// ---------------------------------------------------------------------------
// When the GUC is set to tenantA but the INSERT row carries tenant_id = tenantB,
// the WITH CHECK clause of the tenant_isolation policy must reject the write.
//
// RLS-2: "An INSERT by notification_router role with tenant_id ≠ GUC must
// be rejected (ERROR 42501 insufficient_privilege or equivalent)."
//
// Two acceptable outcomes:
//   - RunInTx returns a non-nil error (most likely: Postgres raises 42501).
//   - RunInTx returns nil but the row is absent (RLS silently dropped it —
//     less common for WITH CHECK violations, but we guard against it).

func TestRLS_BlocksInsertForWrongTenant(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)

	tenantA := uuid.New()
	tenantB := uuid.New()
	seedTenant(t, ctx, rawPool, "tenantA")
	seedTenant(t, ctx, rawPool, "tenantB")

	// GUC = tenantA; row tenant_id = tenantB — deliberate mismatch.
	ctxA := withTenant(ctx, tenantA)
	runner := postgres.NewTxRunner(appPool, nil)

	var rowID uuid.UUID

	err := runner.RunInTx(ctxA, func(txCtx context.Context) error {
		tx, ok := port.TxFromContext(txCtx)
		require.True(t, ok)

		rowID = uuid.New()
		now := time.Now().UTC().Truncate(time.Microsecond)
		_, execErr := tx.Exec(txCtx, `
			INSERT INTO notifications
			  (id, tenant_id, user_id, type_code, urgency,
			   collapse_key, collapse_count, title, deep_link,
			   source_event_id, created_at)
			VALUES
			  ($1, $2, $3, 'PasswordReset', 'normal', 'PasswordReset', 1, '', '', $4, $5)`,
			rowID, tenantB, uuid.New(), uuid.New(), now,
		)
		return execErr
	})

	if err != nil {
		// Most likely path: Postgres raises ERROR 42501 (new_row_violates_row_level_security_policy).
		assert.Error(t, err,
			"RLS-2: INSERT with tenant_id ≠ GUC must be rejected by WITH CHECK policy")
	} else {
		// Guard path: if Postgres did not error, the row must still be absent.
		var count int
		require.NoError(t,
			rawPool.QueryRow(ctx,
				"SELECT COUNT(*) FROM notifications WHERE id = $1", rowID,
			).Scan(&count),
		)
		assert.Equal(t, 0, count,
			"RLS-2: even without an explicit error, the cross-tenant row must not persist")
	}
}

// ---------------------------------------------------------------------------
// TestRLS_SameTransactionIsolation (RLS-4)
// ---------------------------------------------------------------------------
// Two tenants receive notifications in the same test run. Using separate
// RunInTx calls with per-tenant GUC contexts, each tenant must see only its
// own rows. The superuser sees both rows throughout.
//
// Flow:
//  1. Seed notification for tenantA (superuser).
//  2. Seed notification for tenantB (superuser).
//  3. Read as tenantA via app pool → sees 1 own row, 0 tenantB rows.
//  4. Read as tenantB via app pool → sees 1 own row, 0 tenantA rows.

func TestRLS_SameTransactionIsolation(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)

	tenantA := uuid.New()
	tenantB := uuid.New()
	userA := uuid.New()
	userB := uuid.New()

	seedTenant(t, ctx, rawPool, "tenantA")
	seedTenant(t, ctx, rawPool, "tenantB")

	// Seed one notification per tenant via superuser (bypasses RLS).
	seedNotification(t, ctx, rawPool, tenantA, userA, "PasswordReset")
	seedNotification(t, ctx, rawPool, tenantB, userB, "PasswordReset")

	// Sanity: superuser sees both rows.
	var totalCount int
	require.NoError(t,
		rawPool.QueryRow(ctx, "SELECT COUNT(*) FROM notifications").Scan(&totalCount),
	)
	require.Equal(t, 2, totalCount, "superuser must see both seeded rows")

	runner := postgres.NewTxRunner(appPool, nil)

	// --- Read as tenantA ---
	ctxA := withTenant(ctx, tenantA)
	var countA, countAseesB int

	require.NoError(t, runner.RunInTx(ctxA, func(txCtx context.Context) error {
		tx, ok := port.TxFromContext(txCtx)
		require.True(t, ok)

		if err := tx.QueryRow(txCtx,
			"SELECT COUNT(*) FROM notifications WHERE tenant_id = $1", tenantA,
		).Scan(&countA); err != nil {
			return err
		}
		return tx.QueryRow(txCtx,
			"SELECT COUNT(*) FROM notifications WHERE tenant_id = $1", tenantB,
		).Scan(&countAseesB)
	}))

	assert.Equal(t, 1, countA, "RLS-4: tenantA must see its own 1 row")
	assert.Equal(t, 0, countAseesB,
		"RLS-4: tenantA must see 0 rows belonging to tenantB")

	// --- Read as tenantB ---
	ctxB := withTenant(ctx, tenantB)
	var countB, countBseesA int

	require.NoError(t, runner.RunInTx(ctxB, func(txCtx context.Context) error {
		tx, ok := port.TxFromContext(txCtx)
		require.True(t, ok)

		if err := tx.QueryRow(txCtx,
			"SELECT COUNT(*) FROM notifications WHERE tenant_id = $1", tenantB,
		).Scan(&countB); err != nil {
			return err
		}
		return tx.QueryRow(txCtx,
			"SELECT COUNT(*) FROM notifications WHERE tenant_id = $1", tenantA,
		).Scan(&countBseesA)
	}))

	assert.Equal(t, 1, countB, "RLS-4: tenantB must see its own 1 row")
	assert.Equal(t, 0, countBseesA,
		"RLS-4: tenantB must see 0 rows belonging to tenantA")
}
