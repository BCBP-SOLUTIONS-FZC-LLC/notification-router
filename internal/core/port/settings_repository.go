package port

import (
	"context"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/google/uuid"
)

// SettingsRepository is the read-only port for the
// tenant_notification_settings table. The notification_router application
// role holds SELECT on this table only — no INSERT, UPDATE, or DELETE.
type SettingsRepository interface {
	// GetTenantSettings returns the per-tenant notification settings row.
	// Returns a default-populated TenantSettings (all channels enabled, no
	// suppressed types, MinUrgency=normal) when no row exists for the tenant
	// rather than an error — a missing settings row is a valid state for a
	// newly provisioned tenant.
	GetTenantSettings(ctx context.Context, tenantID uuid.UUID) (*TenantSettings, error)
}

// TenantSettings is the read model for the tenant_notification_settings row.
// It is populated by GetTenantSettings and consumed by ApplyTenantPolicy and
// ApplyUrgencyGate in the processing pipeline.
type TenantSettings struct {
	TenantID uuid.UUID

	// EnabledChannels is the set of channels the tenant administrator has
	// opted in to. in_app is always present — it cannot be disabled.
	EnabledChannels []domain.Channel

	// SuppressedTypes is the list of type_code values the tenant has silenced
	// globally (tenant-level suppression, independent of per-user preferences).
	SuppressedTypes []string

	// MinUrgency is the minimum urgency a notification must have to be
	// delivered. Notifications below this threshold are dropped at the
	// ApplyUrgencyGate pipeline step.
	MinUrgency domain.Urgency

	// Status mirrors the tenant's billing/lifecycle status as cached from
	// IAM I-17. The router reads this field to enforce TENANT-GATE-1.
	// Values: "active" | "suspended" | "trial_expired" | "cancelled".
	Status string
}
