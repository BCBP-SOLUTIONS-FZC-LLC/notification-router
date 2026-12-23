//go:build integration

package postgres_test

// settings_repository_test.go exercises SettingsRepository against a real
// PostgreSQL instance spun up with testcontainers-go. Each test creates its
// own throwaway container via setupTestDB (defined in harness_test.go) so
// tests run fully in parallel (TEST_POSTGRES_PARALLEL=4 in the Makefile)
// without sharing state.
//
// Invariant coverage:
//   GetTenantSettings — returns all-channels-enabled defaults when no row
//   exists (a valid state for a newly provisioned tenant). When a row exists
//   it reflects the stored channels, min_urgency, and suppressed_types verbatim.

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pgadapter "github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/postgres"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
)

// TestSettingsRepo_GetTenantSettings_DefaultWhenNoRow verifies that querying
// a tenant that has no row in tenant_notification_settings returns a
// fully-populated default: all five channels enabled, MinUrgency=normal, and
// an empty SuppressedTypes slice (not nil, per port.TenantSettings contract).
func TestSettingsRepo_GetTenantSettings_DefaultWhenNoRow(t *testing.T) {
	t.Parallel()

	appPool, _, ctx := setupTestDB(t)
	repo := pgadapter.NewSettingsRepository(appPool)

	tenantID := uuid.New()

	settings, err := repo.GetTenantSettings(ctx, tenantID)
	require.NoError(t, err)
	require.NotNil(t, settings)

	assert.Equal(t, tenantID, settings.TenantID)
	assert.Equal(t, domain.UrgencyNormal, settings.MinUrgency)

	// All five channels must be present in the defaults.
	wantChannels := []domain.Channel{
		domain.ChannelInApp,
		domain.ChannelEmail,
		domain.ChannelPush,
		domain.ChannelSlack,
		domain.ChannelTeams,
	}
	assert.ElementsMatch(t, wantChannels, settings.EnabledChannels,
		"default: all five channels must be enabled")

	// SuppressedTypes must be nil (or empty) — no types are suppressed by default.
	assert.Empty(t, settings.SuppressedTypes,
		"default: no suppressed types expected")
}

// TestSettingsRepo_GetTenantSettings_ReturnsStoredRow verifies that when a
// tenant_notification_settings row exists, GetTenantSettings reflects the
// stored channels, min_urgency, and suppressed_types accurately.
func TestSettingsRepo_GetTenantSettings_ReturnsStoredRow(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)
	repo := pgadapter.NewSettingsRepository(appPool)

	tenantID := uuid.New()

	// Seed a row with limited channels, non-default urgency, and a suppressed type.
	_, err := rawPool.Exec(ctx, `
		INSERT INTO tenant_notification_settings
		  (tenant_id, enabled_channels, suppressed_types, min_urgency, status)
		VALUES
		  ($1,
		   ARRAY['in_app','email']::notif_channel[],
		   ARRAY['billing.payment_due'],
		   'high',
		   'active')`,
		tenantID,
	)
	require.NoError(t, err, "seed tenant_notification_settings row")

	settings, err := repo.GetTenantSettings(ctx, tenantID)
	require.NoError(t, err)
	require.NotNil(t, settings)

	assert.Equal(t, tenantID, settings.TenantID)
	assert.Equal(t, domain.UrgencyHigh, settings.MinUrgency)

	wantChannels := []domain.Channel{
		domain.ChannelInApp,
		domain.ChannelEmail,
	}
	assert.ElementsMatch(t, wantChannels, settings.EnabledChannels,
		"stored channels must match what was inserted")

	assert.Equal(t, []string{"billing.payment_due"}, settings.SuppressedTypes,
		"stored suppressed_types must be returned verbatim")
}

// TestSettingsRepo_GetTenantSettings_SuppressedTypes verifies that a tenant
// row that lists one or more suppressed type_codes in suppressed_types has
// those values returned unchanged by GetTenantSettings.
func TestSettingsRepo_GetTenantSettings_SuppressedTypes(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)
	repo := pgadapter.NewSettingsRepository(appPool)

	tenantID := uuid.New()

	// Seed row with a single suppressed type code (the billing.payment_due
	// example from the CLAUDE.md test spec).
	_, err := rawPool.Exec(ctx, `
		INSERT INTO tenant_notification_settings
		  (tenant_id, enabled_channels, suppressed_types, min_urgency, status)
		VALUES
		  ($1,
		   ARRAY['in_app','email','push','slack','teams']::notif_channel[],
		   ARRAY['billing.payment_due'],
		   'normal',
		   'active')`,
		tenantID,
	)
	require.NoError(t, err, "seed row with suppressed_types")

	settings, err := repo.GetTenantSettings(ctx, tenantID)
	require.NoError(t, err)
	require.NotNil(t, settings)

	require.Len(t, settings.SuppressedTypes, 1,
		"exactly one suppressed type expected")
	assert.Equal(t, "billing.payment_due", settings.SuppressedTypes[0])
}
