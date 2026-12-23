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

// TargetResolver implements port.TargetResolver against the push_devices,
// chat_user_links, and chat_integrations tables. The notification_router
// application role holds SELECT on all three tables. Queries run through
// withPool so they join the caller's pgcommon-managed transaction if one is
// active (RLS is enforced via the GUC on the pool connection).
type TargetResolver struct {
	pool *pgcommon.Pool
}

var _ port.TargetResolver = (*TargetResolver)(nil)

// NewTargetResolver constructs a TargetResolver.
func NewTargetResolver(pool *pgcommon.Pool) *TargetResolver {
	return &TargetResolver{pool: pool}
}

// ResolveTargets returns the delivery targets for userID/channel in tenantID.
// Returns an empty slice (not an error) when no registered targets exist
// (USER-GATE-1 — the caller skips writing a delivery row).
func (r *TargetResolver) ResolveTargets(ctx context.Context, tenantID, userID uuid.UUID, channel domain.Channel) ([]port.Target, error) {
	switch channel {
	case domain.ChannelPush:
		return r.resolvePushTargets(ctx, tenantID, userID)
	case domain.ChannelSlack:
		return r.resolveSlackTargets(ctx, tenantID, userID)
	case domain.ChannelTeams:
		return r.resolveTeamsTargets(ctx, tenantID, userID)
	case domain.ChannelInApp, domain.ChannelEmail:
		// in_app and email do not require target resolution — the target is the
		// user's own inbox (in_app) or is resolved from the User Profile contact
		// data already loaded before buildDeliveries is called (email).
		return nil, nil
	default:
		return nil, nil
	}
}

// resolvePushTargets queries push_devices for active device tokens belonging
// to userID within tenantID. Each active row yields one Target whose
// TargetRef is the hashed device token used for IDEMP-2 delivery ID
// derivation.
func (r *TargetResolver) resolvePushTargets(ctx context.Context, tenantID, userID uuid.UUID) ([]port.Target, error) {
	var targets []port.Target
	err := withPool(ctx, r.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT device_token_hash
			  FROM push_devices
			 WHERE tenant_id = $1
			   AND user_id   = $2
			   AND revoked_at IS NULL
			 ORDER BY created_at DESC`,
			tenantID, userID,
		)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var tokenHash string
			if err := rows.Scan(&tokenHash); err != nil {
				return err
			}
			targets = append(targets, port.Target{TargetRef: tokenHash})
		}
		return rows.Err()
	})
	return targets, err
}

// resolveSlackTargets joins chat_user_links with chat_integrations to produce
// one Target per active Slack workspace/user-link pair.
func (r *TargetResolver) resolveSlackTargets(ctx context.Context, tenantID, userID uuid.UUID) ([]port.Target, error) {
	return r.resolveChatTargets(ctx, tenantID, userID, "slack")
}

// resolveTeamsTargets joins chat_user_links with chat_integrations to produce
// one Target per active Teams workspace/user-link pair.
func (r *TargetResolver) resolveTeamsTargets(ctx context.Context, tenantID, userID uuid.UUID) ([]port.Target, error) {
	return r.resolveChatTargets(ctx, tenantID, userID, "teams")
}

// resolveChatTargets is the common implementation for Slack and Teams. It
// joins chat_user_links (per-user channel handle) with chat_integrations
// (per-tenant workspace credential) on (tenant_id, integration_id), filtering
// to the given platform. TargetRef is the user's channel handle (Slack/Teams
// user ID) used for IDEMP-2 delivery ID derivation.
func (r *TargetResolver) resolveChatTargets(ctx context.Context, tenantID, userID uuid.UUID, platform string) ([]port.Target, error) {
	var targets []port.Target
	err := withPool(ctx, r.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			SELECT ul.channel_user_ref
			  FROM chat_user_links ul
			  JOIN chat_integrations ci
			    ON ci.id = ul.integration_id
			   AND ci.tenant_id = ul.tenant_id
			 WHERE ul.tenant_id = $1
			   AND ul.user_id   = $2
			   AND ci.platform  = $3
			   AND ul.revoked_at IS NULL
			   AND ci.revoked_at IS NULL
			 ORDER BY ul.created_at DESC`,
			tenantID, userID, platform,
		)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var ref string
			if err := rows.Scan(&ref); err != nil {
				return err
			}
			if ref == "" {
				continue
			}
			targets = append(targets, port.Target{TargetRef: ref})
		}
		return rows.Err()
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return targets, nil
}
