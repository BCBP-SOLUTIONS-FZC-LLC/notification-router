package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
)

// errTargets returns an error from ResolveTargets.
type errTargets struct{ err error }

func (e *errTargets) ResolveTargets(_ context.Context, _, _ uuid.UUID, _ domain.Channel) ([]port.Target, error) {
	return nil, e.err
}

var _ port.TargetResolver = (*errTargets)(nil)

// TestBuildDeliveries_TargetResolveError_WithLogger covers the
// `s.log.Warn(...)` + `continue` branch in buildDeliveries:
// when ResolveTargets returns an error AND the service has a logger,
// the warning is emitted and the channel is skipped (no delivery row).
func TestBuildDeliveries_TargetResolveError_WithLogger(t *testing.T) {
	t.Parallel()
	log := &captureLogger{}
	svc := &RouterService{
		suppr:   &stubSuppr{},
		targets: &errTargets{err: errors.New("push targets unavailable")},
		log:     log,
	}
	settings := &port.TenantSettings{
		EnabledChannels: []domain.Channel{domain.ChannelPush},
	}
	rule := &domain.CatalogRule{
		TypeCode:        "auth.password_reset",
		DefaultChannels: []domain.Channel{domain.ChannelPush},
	}
	n := &domain.Notification{ID: uuid.New(), CreatedAt: time.Now()}
	r := port.UserContact{UserID: uuid.New(), Status: "active"}

	deliveries, err := svc.buildDeliveries(context.Background(), uuid.New(), r, rule, n, settings, false, false)

	require.NoError(t, err, "target resolution error must be non-fatal (skips channel)")
	assert.Empty(t, deliveries, "failed channel must produce no delivery row")
	assert.True(t, log.warnCalled, "Warn must be logged when target resolution fails")
}
