//go:build integration

// Package postgres_test verifies DeliveryRepository (port.DeliveryRepository)
// against a real Postgres 16 container via testcontainers-go.
//
// IDEMP-2: notification_deliveries.id is a deterministic UUIDv5 derived from
// (notification_id, channel, target_ref). ON CONFLICT (id, notification_created_at)
// DO NOTHING makes every InsertBatch replay a safe no-op.
package postgres_test

import (
	"context"
	"testing"
	"time"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/postgres"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/test/dbseed"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// Helpers local to delivery_repository_test.go
// ---------------------------------------------------------------------------

// seedNotificationWithTime inserts a minimal notifications row via the
// superuser rawPool (bypasses RLS) and returns both the notification UUID and
// its created_at timestamp. Used by delivery tests that need the partition key
// (notification_created_at) to build Delivery structs.
//
// Unlike the harness-level seedNotification, this variant also returns
// created_at so callers can pass the exact partition-key value to InsertBatch.
func seedNotificationWithTime(
	t testing.TB,
	ctx context.Context,
	rawPool *dbseed.Pool,
	tenantID, userID uuid.UUID,
	typeCode string,
) (uuid.UUID, time.Time) {
	t.Helper()
	if typeCode == "" {
		typeCode = "auth.password_reset"
	}
	sourceEventID := uuid.New()
	notifID := domain.NewNotificationID(sourceEventID, userID, typeCode)
	createdAt := time.Now().UTC().Truncate(time.Microsecond)

	_, err := rawPool.Exec(ctx, `
		INSERT INTO notifications
			(id, tenant_id, user_id, type_code, urgency, collapse_key, collapse_count,
			 title, deep_link, source_event_id, created_at)
		VALUES ($1, $2, $3, $4, 'normal', '', 1, $4, '', $5, $6)`,
		notifID, tenantID, userID, typeCode, sourceEventID, createdAt,
	)
	require.NoError(t, err, "seedNotificationWithTime: INSERT INTO notifications")
	return notifID, createdAt
}

// makeDelivery builds a *domain.Delivery with deterministic IDEMP-2 ID.
func makeDelivery(
	notifID uuid.UUID,
	notifCreatedAt time.Time,
	channel domain.Channel,
	targetRef string,
	status domain.DeliveryStatus,
) *domain.Delivery {
	return &domain.Delivery{
		ID:                    domain.NewDeliveryID(notifID, channel, targetRef),
		NotificationID:        notifID,
		NotificationCreatedAt: notifCreatedAt,
		Channel:               channel,
		TargetRef:             targetRef,
		Status:                status,
		RecipientKind:         domain.RecipientKindUser,
	}
}

// countDeliveries returns the row count in notification_deliveries for the
// given notification_id using the superuser rawPool (bypasses RLS).
func countDeliveries(t testing.TB, ctx context.Context, rawPool *dbseed.Pool, notifID uuid.UUID) int {
	t.Helper()
	var n int
	err := rawPool.QueryRow(ctx,
		`SELECT COUNT(*) FROM notification_deliveries WHERE notification_id = $1`,
		notifID,
	).Scan(&n)
	require.NoError(t, err, "countDeliveries")
	return n
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

// TestDeliveryRepo_InsertBatch_HappyPath inserts 3 deliveries and asserts
// that exactly 3 rows appear in notification_deliveries.
func TestDeliveryRepo_InsertBatch_HappyPath(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)

	tenantID := uuid.New()
	userID := uuid.New()
	notifID, createdAt := seedNotificationWithTime(t, ctx, rawPool, tenantID, userID, "auth.password_reset")

	repo := postgres.NewDeliveryRepository(appPool)
	tenantCtx := withTenant(ctx, tenantID)

	deliveries := []*domain.Delivery{
		makeDelivery(notifID, createdAt, domain.ChannelEmail, "user@example.com", domain.StatusPending),
		makeDelivery(notifID, createdAt, domain.ChannelPush, "device-token-abc", domain.StatusPending),
		makeDelivery(notifID, createdAt, domain.ChannelSlack, "U012AB3CD", domain.StatusPending),
	}

	err := repo.InsertBatch(tenantCtx, deliveries)
	require.NoError(t, err, "InsertBatch must not error")

	got := countDeliveries(t, ctx, rawPool, notifID)
	assert.Equal(t, 3, got, "InsertBatch must write exactly 3 delivery rows")
}

// TestDeliveryRepo_InsertBatch_Idempotent verifies IDEMP-2: inserting the
// same batch twice must still result in exactly 3 rows (ON CONFLICT DO NOTHING).
func TestDeliveryRepo_InsertBatch_Idempotent(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)

	tenantID := uuid.New()
	userID := uuid.New()
	notifID, createdAt := seedNotificationWithTime(t, ctx, rawPool, tenantID, userID, "auth.password_reset")

	repo := postgres.NewDeliveryRepository(appPool)
	tenantCtx := withTenant(ctx, tenantID)

	deliveries := []*domain.Delivery{
		makeDelivery(notifID, createdAt, domain.ChannelEmail, "alice@example.com", domain.StatusPending),
		makeDelivery(notifID, createdAt, domain.ChannelPush, "token-xyz", domain.StatusPending),
		makeDelivery(notifID, createdAt, domain.ChannelTeams, "teams-user-ref-1", domain.StatusPending),
	}

	// First insert.
	require.NoError(t, repo.InsertBatch(tenantCtx, deliveries), "first InsertBatch")
	// Second insert of the same rows — must be a no-op (IDEMP-2).
	require.NoError(t, repo.InsertBatch(tenantCtx, deliveries), "second InsertBatch (replay)")

	got := countDeliveries(t, ctx, rawPool, notifID)
	assert.Equal(t, 3, got, "IDEMP-2: replay must not create duplicate delivery rows")
}

// TestDeliveryRepo_InsertBatch_Empty verifies that an empty slice is a no-op
// and returns nil without touching the database.
func TestDeliveryRepo_InsertBatch_Empty(t *testing.T) {
	t.Parallel()

	appPool, _, ctx := setupTestDB(t)
	repo := postgres.NewDeliveryRepository(appPool)

	err := repo.InsertBatch(ctx, nil)
	assert.NoError(t, err, "InsertBatch(nil) must be a no-op")

	err = repo.InsertBatch(ctx, []*domain.Delivery{})
	assert.NoError(t, err, "InsertBatch([]) must be a no-op")
}

// TestDeliveryRepo_InsertBatch_HeldDelivery verifies that a cascade-hold
// delivery (status=held, hold_until set) is inserted correctly (HOLD-1).
func TestDeliveryRepo_InsertBatch_HeldDelivery(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)

	tenantID := uuid.New()
	userID := uuid.New()
	notifID, createdAt := seedNotificationWithTime(t, ctx, rawPool, tenantID, userID, "iam.membership.events/MembershipRevoked")

	repo := postgres.NewDeliveryRepository(appPool)
	tenantCtx := withTenant(ctx, tenantID)

	holdUntil := time.Now().UTC().Add(2 * time.Minute).Truncate(time.Microsecond)
	heldDelivery := makeDelivery(notifID, createdAt, domain.ChannelEmail, "held@example.com", domain.StatusHeld)
	heldDelivery.HoldUntil = &holdUntil

	err := repo.InsertBatch(tenantCtx, []*domain.Delivery{heldDelivery})
	require.NoError(t, err, "InsertBatch with held delivery must not error")

	// Assert row is present with status='held' and hold_until set.
	var status string
	var holdUntilDB *time.Time
	err = rawPool.QueryRow(ctx,
		`SELECT status, hold_until FROM notification_deliveries WHERE id = $1 AND notification_created_at = $2`,
		heldDelivery.ID, createdAt,
	).Scan(&status, &holdUntilDB)
	require.NoError(t, err, "query held delivery row")
	assert.Equal(t, "held", status, "held delivery must have status='held' (HOLD-1)")
	require.NotNil(t, holdUntilDB, "hold_until must be set for a held delivery")
	assert.WithinDuration(t, holdUntil, *holdUntilDB, time.Millisecond,
		"hold_until must be stored correctly")
}

// TestDeliveryRepo_CancelHeldForUser seeds held deliveries for a user and
// verifies that CancelHeldForUser sets their status to 'cancelled'.
func TestDeliveryRepo_CancelHeldForUser(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)

	tenantID := uuid.New()
	userID := uuid.New()
	collapseKey := "auth.membership_revoked"

	// Seed a notification with the collapse key via rawPool (bypass RLS).
	sourceEventID := uuid.New()
	notifID := domain.NewNotificationID(sourceEventID, userID, "iam.membership.events/MembershipRevoked")
	createdAt := time.Now().UTC().Truncate(time.Microsecond)
	_, err := rawPool.Exec(ctx, `
		INSERT INTO notifications
			(id, tenant_id, user_id, type_code, urgency, collapse_key, collapse_count,
			 title, deep_link, source_event_id, created_at)
		VALUES ($1, $2, $3, 'iam.membership.events/MembershipRevoked', 'normal', $4, 1,
		        'Membership Revoked', '', $5, $6)`,
		notifID, tenantID, userID, collapseKey, sourceEventID, createdAt,
	)
	require.NoError(t, err, "seed notification with collapse key")

	// Seed held delivery rows via rawPool (bypass RLS for setup).
	holdUntil := time.Now().UTC().Add(2 * time.Minute).Truncate(time.Microsecond)
	emailDeliveryID := domain.NewDeliveryID(notifID, domain.ChannelEmail, "user@example.com")
	pushDeliveryID := domain.NewDeliveryID(notifID, domain.ChannelPush, "push-token-abc")

	for _, row := range []struct {
		id      uuid.UUID
		channel string
		target  string
	}{
		{emailDeliveryID, "email", "user@example.com"},
		{pushDeliveryID, "push", "push-token-abc"},
	} {
		_, err = rawPool.Exec(ctx, `
			INSERT INTO notification_deliveries
				(id, notification_id, notification_created_at, channel, target_ref,
				 status, hold_until, recipient_kind)
			VALUES ($1, $2, $3, $4, $5, 'held', $6, 'user')`,
			row.id, notifID, createdAt, row.channel, row.target, holdUntil,
		)
		require.NoError(t, err, "seed held delivery row: %s", row.channel)
	}

	// CancelHeldForUser must set status='cancelled' on both rows.
	repo := postgres.NewDeliveryRepository(appPool)
	tenantCtx := withTenant(ctx, tenantID)
	err = repo.CancelHeldForUser(tenantCtx, tenantID, userID, collapseKey)
	require.NoError(t, err, "CancelHeldForUser must not error")

	// Assert both delivery rows are now cancelled.
	var cancelledCount int
	err = rawPool.QueryRow(ctx,
		`SELECT COUNT(*) FROM notification_deliveries
		  WHERE notification_id = $1 AND status = 'cancelled'`,
		notifID,
	).Scan(&cancelledCount)
	require.NoError(t, err)
	assert.Equal(t, 2, cancelledCount,
		"CancelHeldForUser must cancel all held deliveries for the user+collapseKey")
}

// TestDeliveryRepo_CancelHeldForUser_IgnoresDifferentCollapseKey verifies that
// CancelHeldForUser only affects deliveries whose linked notification has the
// matching collapse_key; deliveries linked to a different collapse key are not
// touched.
func TestDeliveryRepo_CancelHeldForUser_IgnoresDifferentCollapseKey(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)

	tenantID := uuid.New()
	userID := uuid.New()
	targetCollapseKey := "auth.membership_revoked"
	otherCollapseKey := "tender.workflow_assigned"

	holdUntil := time.Now().UTC().Add(2 * time.Minute).Truncate(time.Microsecond)
	createdAt := time.Now().UTC().Truncate(time.Microsecond)

	// seedHeldNotif inserts a notification+delivery pair with the given collapseKey.
	seedHeldNotif := func(collapseKey, typeCode string) uuid.UUID {
		srcEvt := uuid.New()
		nid := domain.NewNotificationID(srcEvt, userID, typeCode)
		_, e := rawPool.Exec(ctx, `
			INSERT INTO notifications
				(id, tenant_id, user_id, type_code, urgency, collapse_key, collapse_count,
				 title, deep_link, source_event_id, created_at)
			VALUES ($1, $2, $3, $4, 'normal', $5, 1, $4, '', $6, $7)`,
			nid, tenantID, userID, typeCode, collapseKey, srcEvt, createdAt,
		)
		require.NoError(t, e, "seedHeldNotif: INSERT notifications")

		dlvID := domain.NewDeliveryID(nid, domain.ChannelEmail, "user@example.com")
		_, e = rawPool.Exec(ctx, `
			INSERT INTO notification_deliveries
				(id, notification_id, notification_created_at, channel, target_ref,
				 status, hold_until, recipient_kind)
			VALUES ($1, $2, $3, 'email', 'user@example.com', 'held', $4, 'user')`,
			dlvID, nid, createdAt, holdUntil,
		)
		require.NoError(t, e, "seedHeldNotif: INSERT notification_deliveries")
		return nid
	}

	targetNotifID := seedHeldNotif(targetCollapseKey, "iam.membership.events/MembershipRevoked")
	otherNotifID := seedHeldNotif(otherCollapseKey, "tender.events/WorkflowAssigned")

	repo := postgres.NewDeliveryRepository(appPool)
	tenantCtx := withTenant(ctx, tenantID)
	err := repo.CancelHeldForUser(tenantCtx, tenantID, userID, targetCollapseKey)
	require.NoError(t, err, "CancelHeldForUser must not error")

	// Target notification's delivery must be cancelled.
	var targetStatus string
	err = rawPool.QueryRow(ctx,
		`SELECT status FROM notification_deliveries WHERE notification_id = $1`,
		targetNotifID,
	).Scan(&targetStatus)
	require.NoError(t, err)
	assert.Equal(t, "cancelled", targetStatus,
		"target collapse key delivery must be cancelled")

	// Other notification's delivery must remain 'held'.
	var otherStatus string
	err = rawPool.QueryRow(ctx,
		`SELECT status FROM notification_deliveries WHERE notification_id = $1`,
		otherNotifID,
	).Scan(&otherStatus)
	require.NoError(t, err)
	assert.Equal(t, "held", otherStatus,
		"delivery with different collapse key must not be cancelled")
}

// TestDeliveryRepo_MarkNotificationArchived seeds a notification row and
// verifies that MarkNotificationArchived sets both read_at and archived_at.
func TestDeliveryRepo_MarkNotificationArchived(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)

	tenantID := uuid.New()
	userID := uuid.New()
	notifID, createdAt := seedNotificationWithTime(t, ctx, rawPool, tenantID, userID, "auth.password_reset")

	// Confirm read_at and archived_at are initially NULL.
	var readAt, archivedAt *time.Time
	err := rawPool.QueryRow(ctx,
		`SELECT read_at, archived_at FROM notifications WHERE id = $1 AND created_at = $2`,
		notifID, createdAt,
	).Scan(&readAt, &archivedAt)
	require.NoError(t, err)
	assert.Nil(t, readAt, "read_at must be NULL before MarkNotificationArchived")
	assert.Nil(t, archivedAt, "archived_at must be NULL before MarkNotificationArchived")

	before := time.Now().UTC().Add(-time.Second)

	repo := postgres.NewDeliveryRepository(appPool)
	tenantCtx := withTenant(ctx, tenantID)
	err = repo.MarkNotificationArchived(tenantCtx, notifID, createdAt)
	require.NoError(t, err, "MarkNotificationArchived must not error")

	after := time.Now().UTC().Add(time.Second)

	// Confirm read_at and archived_at are now set.
	err = rawPool.QueryRow(ctx,
		`SELECT read_at, archived_at FROM notifications WHERE id = $1 AND created_at = $2`,
		notifID, createdAt,
	).Scan(&readAt, &archivedAt)
	require.NoError(t, err)
	require.NotNil(t, readAt, "read_at must be set after MarkNotificationArchived")
	require.NotNil(t, archivedAt, "archived_at must be set after MarkNotificationArchived")
	assert.True(t, readAt.After(before) && readAt.Before(after),
		"read_at must be approximately now()")
	assert.True(t, archivedAt.After(before) && archivedAt.Before(after),
		"archived_at must be approximately now()")
}
