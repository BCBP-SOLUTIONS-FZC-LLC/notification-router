package port

import (
	"context"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// TxRunner is the seam service-layer code uses to run notification writes and
// outbox enqueues atomically (ATOMIC-1). The concrete implementation wraps
// platform-pgcommon/v2's RunInTxWithRetryOpts, which retries on serialization
// failures (SQLSTATE 40001) and deadlocks (40P01) up to three times before
// propagating the error to SQS for redelivery.
//
// Services never touch pgx directly. All repository calls and EventPublisher
// enqueues inside fn join the same transaction through the context key set by
// the concrete adapter (WithTx). The outbox insert is always the last write
// before commit to ensure ATOMIC-1 and EVENT-2 ordering.
type TxRunner interface {
	// RunInTx executes fn inside a single pgx transaction. The context passed
	// to fn carries the active pgx.Tx (readable via TxFromContext) and the
	// tenant GUC binding (readable via TenantFromContext). If fn returns an
	// error the transaction is rolled back and the error is returned to the
	// caller. On serialization failure the runtime retries fn up to three times
	// before giving up.
	RunInTx(ctx context.Context, fn func(ctx context.Context) error) error
}

// txKey is the unexported context key used by WithTx and TxFromContext to
// carry the active pgx.Tx. It lives here — not in the postgres adapter — so
// that the eventbus Publisher adapter can read the transaction via
// TxFromContext without importing another outbound adapter, which go-arch-lint
// forbids.
type txKey struct{}

// WithTx stores tx in ctx so repository helpers and EventPublisher.Enqueue
// join the same transaction without being passed the tx explicitly.
func WithTx(ctx context.Context, tx pgx.Tx) context.Context {
	return context.WithValue(ctx, txKey{}, tx)
}

// TxFromContext retrieves the active pgx.Tx stored by WithTx, if any.
// The eventbus Publisher adapter calls this to append outbox rows to the
// caller's transaction instead of opening a new one.
func TxFromContext(ctx context.Context) (pgx.Tx, bool) {
	tx, ok := ctx.Value(txKey{}).(pgx.Tx)
	return tx, ok
}

// tenantKey is the unexported context key used by WithTenant and
// TenantFromContext. It is defined here alongside TxRunner because both
// context values are set by the TxRunner implementation in the same adapter.
type tenantKey struct{}

// WithTenant stores tenantID in ctx as the SET LOCAL app.tenant_id GUC
// binding for Row-Level Security (RLS-6). It must be called per-recipient
// inside a RunInTx closure. The pgcommon GUCProvider reads this value on
// every pool checkout and issues SET LOCAL app.tenant_id = <tenantID>, which
// is transaction-scoped and cannot leak across PgBouncer backends.
func WithTenant(ctx context.Context, tenantID uuid.UUID) context.Context {
	return context.WithValue(ctx, tenantKey{}, tenantID)
}

// TenantFromContext retrieves the tenant UUID stored by WithTenant. The
// pgcommon GUCProvider (wired as GUCSetFromContext in cmd/router/main.go)
// calls this on every pool checkout to bind the RLS GUC.
func TenantFromContext(ctx context.Context) (uuid.UUID, bool) {
	id, ok := ctx.Value(tenantKey{}).(uuid.UUID)
	return id, ok
}
