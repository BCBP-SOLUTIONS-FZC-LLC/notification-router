//go:build integration

package postgres_test

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pgadapter "github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/postgres"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
)

// TestTargetResolver_Slack_EmptyChannelUserRef verifies that a chat_user_links
// row with an empty channel_user_ref is filtered out (the `if ref == ""`
// branch in resolveChatTargets).
func TestTargetResolver_Slack_EmptyChannelUserRef(t *testing.T) {
	t.Parallel()
	appPool, rawPool, ctx := setupTestDB(t)
	tenantID := uuid.New()
	userID := uuid.New()

	// Seed a chat_integration and a chat_user_link with an empty channel_user_ref.
	var integID uuid.UUID
	err := rawPool.QueryRow(ctx, `
		INSERT INTO chat_integrations (id, tenant_id, platform)
		VALUES (gen_random_uuid(), $1, 'slack')
		RETURNING id`, tenantID).Scan(&integID)
	require.NoError(t, err)

	_, err = rawPool.Exec(ctx, `
		INSERT INTO chat_user_links (id, tenant_id, user_id, integration_id, channel_user_ref)
		VALUES (gen_random_uuid(), $1, $2, $3, '')`,
		tenantID, userID, integID)
	require.NoError(t, err)

	resolver := pgadapter.NewTargetResolver(appPool)
	targets, err := resolver.ResolveTargets(withTenant(ctx, tenantID), tenantID, userID, domain.ChannelSlack)

	require.NoError(t, err)
	assert.Empty(t, targets, "empty channel_user_ref must be filtered out")
}

// TestTargetResolver_Push_RowsErrPath covers the rows.Err() call after
// iterating push_devices. With a valid (empty) result set rows.Err() returns
// nil — this exercises the code path that returns nil from rows.Err().
func TestTargetResolver_Push_RowsErrNil(t *testing.T) {
	t.Parallel()
	appPool, _, ctx := setupTestDB(t)
	tenantID := uuid.New()
	userID := uuid.New()

	resolver := pgadapter.NewTargetResolver(appPool)
	targets, err := resolver.ResolveTargets(withTenant(ctx, tenantID), tenantID, userID, domain.ChannelPush)

	require.NoError(t, err)
	assert.Empty(t, targets)
}
