// Package requestctx provides context helpers that must be shared between
// the core service layer and the postgres adapter. It wraps pgcommon's GUC
// context storage so that port.WithTenant calls automatically propagate the
// tenant ID into pgcommon's pool checkout hook (GUCProvider). Without this
// wrapping, the app pool's SET LOCAL app.tenant_id never fires and every
// INSERT violates the notifications / notification_deliveries RLS policy
// (RLS-6).
//
// This is the ONLY place in the notification-router that calls both
// pgcommon.WithGUCSet and port.WithTenant. Every other call site uses
// requestctx.WithTenant so they never need to import pgcommon directly.
package requestctx

import (
	"context"

	"github.com/google/uuid"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/pgcommon"
)

// WithTenant stores tenantID in ctx for two independent consumers:
//
//  1. pgcommon's GUC key (pgcommon.WithGUCSet) — the app pool's
//     GUCProvider (pgcommon.GUCSetFromContext) reads this on every pool
//     checkout and issues SET LOCAL app.tenant_id = <id>, scoping the
//     connection to the right tenant for the duration of the transaction
//     (RLS-6).
//
//  2. port.WithTenant — TxFromContext-aware paths (eventbus/publisher.go,
//     tx_runner.go) read this via port.TenantFromContext so they can carry
//     the tenant ID through internal context chains without importing pgcommon.
//
// Call once per event, before TxRunner.RunInTx, so the GUC is set at
// pool checkout and all repository writes inside the transaction are
// RLS-compliant (RLS-6).
func WithTenant(ctx context.Context, tenantID uuid.UUID) context.Context {
	g, _ := pgcommon.GUCSetFromContext(ctx)
	g.TenantID = tenantID.String()
	ctx = pgcommon.WithGUCSet(ctx, g)
	return port.WithTenant(ctx, tenantID)
}
