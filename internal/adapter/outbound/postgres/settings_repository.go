package postgres

import (
	"context"
	"errors"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/pgcommon"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// SettingsRepository implements port.SettingsRepository against the
// tenant_notification_settings table (SELECT-only for the app role).
type SettingsRepository struct {
	pool *pgcommon.Pool
}

var _ port.SettingsRepository = (*SettingsRepository)(nil)

// NewSettingsRepository constructs a SettingsRepository.
func NewSettingsRepository(pool *pgcommon.Pool) *SettingsRepository {
	return &SettingsRepository{pool: pool}
}

// GetTenantSettings returns the per-tenant notification settings row.
// Returns a default-populated TenantSettings when no row exists — a missing
// settings row is a valid state for a newly provisioned tenant.
func (r *SettingsRepository) GetTenantSettings(ctx context.Context, tenantID uuid.UUID) (*port.TenantSettings, error) {
	var out *port.TenantSettings
	err := withPool(ctx, r.pool, func(tx pgx.Tx) error {
		var enabledChannels []string
		var suppressedTypes []string
		var minUrgency string
		row := tx.QueryRow(ctx, `
			SELECT enabled_channels::text[], suppressed_types::text[], min_urgency
			  FROM tenant_notification_settings
			 WHERE tenant_id = $1`,
			tenantID,
		)
		err := row.Scan(&enabledChannels, &suppressedTypes, &minUrgency)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				out = defaultSettings(tenantID)
				return nil
			}
			return err
		}
		channels := make([]domain.Channel, len(enabledChannels))
		for i, c := range enabledChannels {
			channels[i] = domain.Channel(c)
		}
		out = &port.TenantSettings{
			TenantID:        tenantID,
			EnabledChannels: channels,
			SuppressedTypes: suppressedTypes,
			MinUrgency:      domain.Urgency(minUrgency),
		}
		return nil
	})
	return out, err
}

// defaultSettings returns all-channels-enabled, no suppressed types, normal
// min urgency for a tenant with no explicit settings row.
func defaultSettings(tenantID uuid.UUID) *port.TenantSettings {
	return &port.TenantSettings{
		TenantID: tenantID,
		EnabledChannels: []domain.Channel{
			domain.ChannelInApp,
			domain.ChannelEmail,
			domain.ChannelPush,
			domain.ChannelSlack,
			domain.ChannelTeams,
		},
		SuppressedTypes: nil,
		MinUrgency:      domain.UrgencyNormal,
	}
}
