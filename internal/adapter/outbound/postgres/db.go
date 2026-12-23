// Package postgres implements the outbound repository ports backed by
// PostgreSQL through platform-pgcommon. TxRunner is the seam that binds the
// transaction-local RLS GUC and tx-bound outbox publisher onto every write.
// All pool creation, transaction management, and error classification go
// through pgcommon — the service layer never touches pgx directly.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/pgcommon"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// DSNFromEnv builds a PostgreSQL connection URL for the application pool.
// pgcommon.ConfigFromEnv assembles the DSN from DATABASE_URL / PG_HOST /
// PG_PORT / PG_USER / PG_PASSWORD / PG_DBNAME / PG_SSLMODE — the single
// source of truth so main.go and DSNFromEnv can never drift.
func DSNFromEnv() string {
	cfg, _ := pgcommon.ConfigFromEnv()
	return cfg.DSN
}

// SystemPoolName is the pool metric label of the BYPASSRLS system pool, so
// its platform_db_* series stay separate from the app pool's.
const SystemPoolName = "system"

// SystemPoolConfig returns pgcommon.Config for the BYPASSRLS system pool.
// The system pool has no GUCProvider — cross-tenant queries run under the
// notification_migrator role (BYPASSRLS) — but still connects through
// PgBouncer in production, so PGBouncerMode is forced true unconditionally.
// Pool sizing, lifetimes, SlowQueryThreshold, and StatementTimeout are
// copied from ConfigFromEnv so both pools share one env-driven source of
// truth (mirrors iam-org-membership's SystemPoolConfig).
func SystemPoolConfig(dsn string, log port.Logger) pgcommon.Config {
	cfg, _ := pgcommon.ConfigFromEnv()
	cfg.DSN = dsn
	cfg.PoolName = SystemPoolName
	cfg.GUCProvider = nil
	cfg.PGBouncerMode = true
	// ConfigFromEnv chose MinConns=2 for the PG_BOUNCER_MODE it read; zero it
	// unless PG_MIN_CONNS is explicitly set so we don't pin idle conns through
	// the pooler.
	if _, set := os.LookupEnv("PG_MIN_CONNS"); !set {
		cfg.MinConns = 0
	}
	cfg.Tracer = nil
	if log != nil {
		cfg.Logger = NewLoggerAdapter(log)
	} else {
		cfg.Logger = nil
	}
	return cfg
}

// SystemDSNFromEnv returns the DSN for the privileged cross-tenant pool used
// by any future reconciler/jobs binary. Falls back to DSNFromEnv() for local
// dev (cross-tenant queries will RLS-filter to zero rows — safe no-op).
func SystemDSNFromEnv() string {
	if dsn := os.Getenv("SYSTEM_DATABASE_URL"); dsn != "" {
		return dsn
	}
	return DSNFromEnv()
}

// MigrationDSNFromEnv returns the DSN for schema migrations. Migrations MUST
// bypass PgBouncer because the migration runner acquires pg_advisory_lock,
// which is session-scoped and breaks under transaction pooling (CONFIG-2).
// pgcommon.MigrationDSNFromEnv reads MIGRATION_DATABASE_URL, falling back to
// DATABASE_URL/PG_*.
//
// Note: this service always starts with RUN_MIGRATIONS=false. Schema
// migrations are owned by notification-common and run by notification-api's
// Helm hook. This function is provided for local dev and test tooling only.
func MigrationDSNFromEnv() string {
	return pgcommon.MigrationDSNFromEnv()
}

// TxRunner wraps pgcommon.Pool to implement port.TxRunner. The EventPublisher
// is injected into the tx context via port.WithEventPublisher so services can
// enqueue outbox events atomically without importing this package (ATOMIC-1).
type TxRunner struct {
	pool   *pgcommon.Pool
	events port.EventPublisher
}

// NewTxRunner constructs a TxRunner. Pass nil for events during bootstrap
// paths where no outbox writes occur.
func NewTxRunner(pool *pgcommon.Pool, events port.EventPublisher) *TxRunner {
	return &TxRunner{pool: pool, events: events}
}

var _ port.TxRunner = (*TxRunner)(nil)

// writeRetryOpts is pgcommon's high-throughput OLTP preset.
// Deadlock (40P01) and serialization failure (40001) retry with exponential
// backoff + jitter before the error is propagated to the SQS consumer.
var writeRetryOpts = pgcommon.RetryOptions{
	MaxAttempts:    3,
	InitialWait:    10 * time.Millisecond,
	MaxWait:        500 * time.Millisecond,
	Multiplier:     2.0,
	JitterFraction: 0.25,
}

// RunInTx executes fn inside a pgcommon-managed transaction with exponential
// retry on deadlock/serialization failure (ATOMIC-1). The EventPublisher is
// injected into txCtx so fn can call port.EventPublisherFromContext(txCtx)
// to enqueue outbox rows in the same transaction.
func (r *TxRunner) RunInTx(ctx context.Context, fn func(ctx context.Context) error) error {
	return wrapConnErr(pgcommon.RunInTxWithRetryOpts(ctx, r.pool, pgx.TxOptions{}, writeRetryOpts, func(ctx context.Context, tx pgx.Tx) error {
		txCtx := port.WithTx(ctx, tx)
		if r.events != nil {
			txCtx = port.WithEventPublisher(txCtx, r.events)
		}
		return fn(txCtx)
	}))
}

// withPool runs fn inside a transaction, joining an existing one if present
// in ctx via port.TxFromContext. Used by all repository helpers so a read
// outside a service-level RunInTx still goes through pgcommon rather than
// opening a bare pgx connection. The GUCProvider on the pool fires at the
// start of any new checkout to issue SET LOCAL app.tenant_id (RLS-6);
// an in-progress tx carries the GUC already.
func withPool(ctx context.Context, pool *pgcommon.Pool, fn func(pgx.Tx) error) error {
	if tx, ok := port.TxFromContext(ctx); ok {
		return wrapConnErr(fn(tx))
	}
	return wrapConnErr(pgcommon.RunInTx(ctx, pool, pgx.TxOptions{}, func(ctx context.Context, tx pgx.Tx) error {
		return fn(tx)
	}))
}

// wrapConnErr maps low-level pgconn / pgcommon errors to domain-neutral
// error strings so the SQS consumer gets a consistent shape regardless of
// whether the failure is a deadlock, a timeout, or a lost connection.
//
// Classification rules (pgcommon is the sole authority — no raw SQLSTATE
// inspection here):
//   - Deadline/cancel context → "request deadline exceeded"
//   - Deadlock (40P01) or serialization failure (40001) after all retries
//     exhausted → "concurrent update conflict"
//   - Query canceled (57014) or lock timeout (55P03) → "statement/lock timeout"
//   - Connection exception (08), insufficient resources (53),
//     operator intervention (57 not 57014), system error (58),
//     closed pool, or unreachable host → "database unavailable"
//   - Everything else (business-level SQL errors, explicit fn errors) passes
//     through unchanged so the service layer can distinguish them.
func wrapConnErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return fmt.Errorf("request deadline exceeded during a database operation: %w", err)
	}
	if pgcommon.IsDeadlock(err) || pgcommon.IsSerializationFailure(err) {
		return fmt.Errorf("concurrent update conflict — retry the request: %w", err)
	}
	if pgcommon.IsQueryCanceled(err) || pgcommon.IsLockNotAvailable(err) {
		return fmt.Errorf("database statement or lock timeout: %w", err)
	}
	if isDBUnavailable(err) {
		return fmt.Errorf("database unavailable: %w", err)
	}
	return err
}

// isDBUnavailable reports whether err is a database availability failure that
// should be surfaced as a transient 503 rather than a business error:
//   - SQLSTATE class 08 (connection exception) — pgcommon.IsConnectionException
//   - SQLSTATE class 53 (insufficient resources) — pgcommon.IsInsufficientResources
//   - SQLSTATE class 57 except 57014 (operator intervention, not query_canceled)
//   - SQLSTATE class 58 (system error) — pgcommon.IsSystemError
//   - Closed pool sentinel — pgcommon.IsPoolClosed
//   - Connect error (*pgconn.ConnectError: refused, unreachable, TLS/auth failure)
func isDBUnavailable(err error) bool {
	var connectErr *pgconn.ConnectError
	return pgcommon.IsConnectionException(err) ||
		pgcommon.IsInsufficientResources(err) ||
		pgcommon.IsOperatorIntervention(err) ||
		pgcommon.IsSystemError(err) ||
		pgcommon.IsPoolClosed(err) ||
		errors.As(err, &connectErr)
}
