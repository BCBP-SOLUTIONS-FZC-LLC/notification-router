//go:build integration

package postgres_test

// target_resolver_test.go exercises TargetResolver.ResolveTargets against a
// real PostgreSQL instance spun up with testcontainers-go. Each test creates
// its own throwaway container via setupTestDB (defined in harness_test.go) so
// tests run fully in parallel (TEST_POSTGRES_PARALLEL=4 in the Makefile)
// without sharing state.
//
// Invariant coverage:
//   USER-GATE-1 — ResolveTargets returns an empty slice (not an error) when
//                 no targets exist; the caller skips writing a delivery row.
//   Push  — active push_devices rows yield one Target per device_token_hash.
//           Revoked devices (revoked_at IS NOT NULL) are excluded.
//   Slack — chat_user_links joined with chat_integrations on platform='slack';
//           revoked links or revoked integrations are excluded.
//   Teams — same join logic, platform='teams'.
//   Email — returns nil targets; email address comes from UserProfile client.

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pgadapter "github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/postgres"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
)

// ── push channel ─────────────────────────────────────────────────────────────

// TestTargetResolver_Push_ReturnsTokenHashesForUser seeds two active
// push_devices rows for the same user and verifies that ResolveTargets returns
// two Targets, one per device_token_hash. Order is not asserted (the query
// returns newest first but callers must not rely on order).
func TestTargetResolver_Push_ReturnsTokenHashesForUser(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)
	resolver := pgadapter.NewTargetResolver(appPool)

	tenantID := uuid.New()
	userID := uuid.New()

	hash1 := "device-token-hash-alpha"
	hash2 := "device-token-hash-beta"

	for _, hash := range []string{hash1, hash2} {
		_, err := rawPool.Exec(ctx, `
			INSERT INTO push_devices
			  (tenant_id, user_id, device_token_hash, revoked_at, created_at)
			VALUES ($1, $2, $3, NULL, now())`,
			tenantID, userID, hash,
		)
		require.NoError(t, err, "seed push_devices row hash=%s", hash)
	}

	targets, err := resolver.ResolveTargets(ctx, tenantID, userID, domain.ChannelPush)
	require.NoError(t, err)
	require.Len(t, targets, 2, "two active devices must yield two targets")

	refs := make([]string, len(targets))
	for i, tgt := range targets {
		refs[i] = tgt.TargetRef
	}
	assert.ElementsMatch(t, []string{hash1, hash2}, refs)
}

// TestTargetResolver_Push_ExcludesRevokedDevices seeds one active and one
// revoked device for the same user and verifies that only the active device
// is returned.
func TestTargetResolver_Push_ExcludesRevokedDevices(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)
	resolver := pgadapter.NewTargetResolver(appPool)

	tenantID := uuid.New()
	userID := uuid.New()

	activeHash := "active-device-hash"
	revokedHash := "revoked-device-hash"
	revokedAt := time.Now().Add(-24 * time.Hour)

	_, err := rawPool.Exec(ctx, `
		INSERT INTO push_devices
		  (tenant_id, user_id, device_token_hash, revoked_at, created_at)
		VALUES
		  ($1, $2, $3, NULL, now()),
		  ($1, $2, $4, $5,  now() - interval '1 day')`,
		tenantID, userID, activeHash, revokedHash, revokedAt,
	)
	require.NoError(t, err, "seed push_devices: 1 active + 1 revoked")

	targets, err := resolver.ResolveTargets(ctx, tenantID, userID, domain.ChannelPush)
	require.NoError(t, err)
	require.Len(t, targets, 1, "only the active device must be returned")
	assert.Equal(t, activeHash, targets[0].TargetRef)
}

// TestTargetResolver_Slack_ReturnsChannelRef seeds one active chat_integration
// (platform=slack) and one chat_user_link pointing at it, then verifies that
// ResolveTargets returns the channel_user_ref from the link.
func TestTargetResolver_Slack_ReturnsChannelRef(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)
	resolver := pgadapter.NewTargetResolver(appPool)

	tenantID := uuid.New()
	userID := uuid.New()
	integrationID := uuid.New()
	channelUserRef := "U012AB3CD" // typical Slack user ID format

	// Seed the integration.
	_, err := rawPool.Exec(ctx, `
		INSERT INTO chat_integrations (id, tenant_id, platform, revoked_at, created_at)
		VALUES ($1, $2, 'slack', NULL, now())`,
		integrationID, tenantID,
	)
	require.NoError(t, err, "seed chat_integrations (slack)")

	// Seed the user link.
	_, err = rawPool.Exec(ctx, `
		INSERT INTO chat_user_links
		  (tenant_id, user_id, integration_id, channel_user_ref, revoked_at, created_at)
		VALUES ($1, $2, $3, $4, NULL, now())`,
		tenantID, userID, integrationID, channelUserRef,
	)
	require.NoError(t, err, "seed chat_user_links (slack)")

	targets, err := resolver.ResolveTargets(ctx, tenantID, userID, domain.ChannelSlack)
	require.NoError(t, err)
	require.Len(t, targets, 1, "one active Slack link must yield one target")
	assert.Equal(t, channelUserRef, targets[0].TargetRef)
}

// TestTargetResolver_Teams_ReturnsChannelRef mirrors the Slack test but uses
// platform='teams', verifying that the Teams code path returns the correct
// channel_user_ref.
func TestTargetResolver_Teams_ReturnsChannelRef(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)
	resolver := pgadapter.NewTargetResolver(appPool)

	tenantID := uuid.New()
	userID := uuid.New()
	integrationID := uuid.New()
	channelUserRef := "29:1abc-teams-user-ref"

	_, err := rawPool.Exec(ctx, `
		INSERT INTO chat_integrations (id, tenant_id, platform, revoked_at, created_at)
		VALUES ($1, $2, 'teams', NULL, now())`,
		integrationID, tenantID,
	)
	require.NoError(t, err, "seed chat_integrations (teams)")

	_, err = rawPool.Exec(ctx, `
		INSERT INTO chat_user_links
		  (tenant_id, user_id, integration_id, channel_user_ref, revoked_at, created_at)
		VALUES ($1, $2, $3, $4, NULL, now())`,
		tenantID, userID, integrationID, channelUserRef,
	)
	require.NoError(t, err, "seed chat_user_links (teams)")

	targets, err := resolver.ResolveTargets(ctx, tenantID, userID, domain.ChannelTeams)
	require.NoError(t, err)
	require.Len(t, targets, 1, "one active Teams link must yield one target")
	assert.Equal(t, channelUserRef, targets[0].TargetRef)
}

// TestTargetResolver_Email_ReturnsNil verifies that ResolveTargets for the
// email channel returns nil targets without error. Email addresses are
// resolved via the UserProfile client, not the database, so this service
// intentionally stores no email targets.
func TestTargetResolver_Email_ReturnsNil(t *testing.T) {
	t.Parallel()

	appPool, _, ctx := setupTestDB(t)
	resolver := pgadapter.NewTargetResolver(appPool)

	tenantID := uuid.New()
	userID := uuid.New()

	targets, err := resolver.ResolveTargets(ctx, tenantID, userID, domain.ChannelEmail)
	require.NoError(t, err)
	assert.Nil(t, targets,
		"email channel must return nil targets (address comes from UserProfile client)")
}

// TestTargetResolver_Push_Empty verifies that when a user has no push_devices
// rows, ResolveTargets returns an empty slice (not nil) and no error.
// The caller (WriteTx) skips creating a delivery row in this case (USER-GATE-1).
func TestTargetResolver_Push_Empty(t *testing.T) {
	t.Parallel()

	appPool, _, ctx := setupTestDB(t)
	resolver := pgadapter.NewTargetResolver(appPool)

	tenantID := uuid.New()
	userID := uuid.New()

	targets, err := resolver.ResolveTargets(ctx, tenantID, userID, domain.ChannelPush)
	require.NoError(t, err, "no devices must not error (USER-GATE-1)")
	// nil is acceptable; the caller checks len(targets) == 0 to skip delivery.
	assert.Empty(t, targets,
		"user with no push devices must return an empty (or nil) slice")
}

// TestTargetResolver_RevokedIntegration_Excluded verifies that a
// chat_user_link is not returned when the referenced chat_integration has
// been revoked (revoked_at IS NOT NULL on the integration row), even though
// the user link itself is still active.
func TestTargetResolver_RevokedIntegration_Excluded(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)
	resolver := pgadapter.NewTargetResolver(appPool)

	tenantID := uuid.New()
	userID := uuid.New()
	integrationID := uuid.New()
	revokedAt := time.Now().Add(-1 * time.Hour)

	// Seed a REVOKED integration.
	_, err := rawPool.Exec(ctx, `
		INSERT INTO chat_integrations (id, tenant_id, platform, revoked_at, created_at)
		VALUES ($1, $2, 'slack', $3, now() - interval '2 hours')`,
		integrationID, tenantID, revokedAt,
	)
	require.NoError(t, err, "seed revoked chat_integrations")

	// Seed an active user link pointing at the revoked integration.
	_, err = rawPool.Exec(ctx, `
		INSERT INTO chat_user_links
		  (tenant_id, user_id, integration_id, channel_user_ref, revoked_at, created_at)
		VALUES ($1, $2, $3, 'U999REVOKED', NULL, now())`,
		tenantID, userID, integrationID,
	)
	require.NoError(t, err, "seed active chat_user_links for revoked integration")

	targets, err := resolver.ResolveTargets(ctx, tenantID, userID, domain.ChannelSlack)
	require.NoError(t, err)
	assert.Empty(t, targets,
		"revoked integration must exclude the user link even if the link itself is active")
}
