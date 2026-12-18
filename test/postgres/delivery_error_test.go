//go:build integration

package postgres_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"

	pgadapter "github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/postgres"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
)

// TestDeliveryRepo_InsertBatch_InvalidEnum covers the error-return path in
// InsertBatch when the INSERT fails due to an invalid enum value
// (channel is not in the notif_channel enum → PostgreSQL error).
func TestDeliveryRepo_InsertBatch_InvalidEnum(t *testing.T) {
	t.Parallel()
	appPool, rawPool, ctx := setupTestDB(t)
	tenantID := uuid.New()
	userID := uuid.New()

	notifID := seedNotification(t, ctx, rawPool, tenantID, userID, "auth.password_reset")
	now := time.Now().UTC().Truncate(time.Microsecond)

	repo := pgadapter.NewDeliveryRepository(appPool)
	deliveries := []*domain.Delivery{
		{
			ID:                    uuid.New(),
			NotificationID:        notifID,
			NotificationCreatedAt: now,
			Channel:               domain.Channel("bad_channel_value"), // invalid enum
			TargetRef:             userID.String(),
			Status:                domain.StatusPending,
			RecipientKind:         domain.RecipientKindUser,
		},
	}
	err := repo.InsertBatch(withTenant(ctx, tenantID), deliveries)
	// Invalid enum value causes a PostgreSQL error which InsertBatch propagates.
	require.Error(t, err, "InsertBatch must propagate INSERT error from invalid enum")
}
