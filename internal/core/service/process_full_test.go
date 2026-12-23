package service

// process_full_test.go — covers the writeRecipient loop inside process()
// and the settings-error branch. These require all repos wired together.

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
)

// TestProcess_HappyPath_FullPipeline exercises the full process() loop:
// settings → gate → resolve → writeRecipient → return nil.
// All repos are wired with stubs so the happy path runs end-to-end
// in the whitebox test without Docker.
func TestProcess_HappyPath_FullPipeline(t *testing.T) {
	t.Parallel()
	tenantID := uuid.New()
	userID := uuid.New()

	pub := &stubEventPub{}
	ctx := port.WithEventPublisher(context.Background(), pub)

	svc := &RouterService{
		settings: &gapsSettingsRepo{settings: &port.TenantSettings{
			TenantID:        tenantID,
			Status:          "active",
			EnabledChannels: []domain.Channel{domain.ChannelInApp},
			MinUrgency:      domain.UrgencyNormal,
		}},
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) {
			return &domain.CatalogRule{
				TypeCode:          "auth.password_reset",
				Urgency:           domain.UrgencyHigh,
				RecipientSelector: domain.SelectorPayloadUserID,
				DefaultChannels:   []domain.Channel{domain.ChannelInApp},
			}, true
		},
		notifRepo: &stubNotifRepo{inserted: true},
		delivRepo: &stubDelivRepo{},
		cache:     stubCache{},
		suppr:     &stubSuppr{},
		targets:   &stubTargets{},
	}

	env := events.NewEnvelope(
		"auth.password_reset", "test", json.RawMessage(`{}`),
		events.WithTenantID(tenantID.String()),
		events.WithSubject(userID.String()),
	)
	env.ID = uuid.NewString()

	err := svc.process(ctx, tenantID, env)

	require.NoError(t, err)
	// NotificationCreated must have been enqueued.
	assert.GreaterOrEqual(t, pub.calls, 1, "process must enqueue at least NotificationCreated")
}

// TestProcess_SettingsError_Propagates covers the settings-repo error branch.
func TestProcess_SettingsError_Propagates(t *testing.T) {
	t.Parallel()
	tenantID := uuid.New()
	settingsErr := errors.New("settings repo unavailable")

	svc := &RouterService{
		settings: &gapsSettingsRepo{err: settingsErr},
		cache:    stubCache{},
	}

	env := events.NewEnvelope("auth.password_reset", "test", json.RawMessage(`{}`))
	err := svc.process(context.Background(), tenantID, env)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "get tenant settings")
}

// TestProcess_WriteRecipientError_Propagates covers the error return from
// the writeRecipient loop iteration inside process().
func TestProcess_WriteRecipientError_Propagates(t *testing.T) {
	t.Parallel()
	tenantID := uuid.New()
	userID := uuid.New()

	// notifRepo returns an error so writeRecipient propagates it.
	notifErr := errors.New("notification insert failed")

	svc := &RouterService{
		settings: &gapsSettingsRepo{settings: &port.TenantSettings{
			TenantID:        tenantID,
			Status:          "active",
			EnabledChannels: []domain.Channel{domain.ChannelInApp},
			MinUrgency:      domain.UrgencyNormal,
		}},
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) {
			return &domain.CatalogRule{
				TypeCode:          "auth.password_reset",
				RecipientSelector: domain.SelectorPayloadUserID,
				DefaultChannels:   []domain.Channel{domain.ChannelInApp},
			}, true
		},
		notifRepo: &stubNotifRepo{inserted: false, err: notifErr},
		cache:     stubCache{},
	}

	env := events.NewEnvelope(
		"auth.password_reset", "test", json.RawMessage(`{}`),
		events.WithTenantID(tenantID.String()),
		events.WithSubject(userID.String()),
	)
	env.ID = uuid.NewString()

	err := svc.process(context.Background(), tenantID, env)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "insert notification")
}
