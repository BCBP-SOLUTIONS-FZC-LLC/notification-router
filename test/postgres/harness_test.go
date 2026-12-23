//go:build integration

// Package postgres_test is the Postgres integration test suite for
// notification-router (LLD §14 "Postgres (RLS)" / "Postgres (partition)"
// rows). A fresh PostgreSQL 16 testcontainer is spun per test via
// setupTestDB(t); all schema objects are applied from the embedded
// test/postgres/schema.sql (the same DDL notification-common owns in
// production — migrations are NOT run here: RUN_MIGRATIONS is always false
// for this binary).
//
// Two pools are returned per test:
//
//	appPool — pgcommon.Pool bound as notification_router_test (NOBYPASSRLS),
//	          GUCProvider wired to pgcommon.GUCSetFromContext so every
//	          checkout issues SET LOCAL app.tenant_id as in production (RLS-6).
//	rawPool — *dbseed.Pool bound as the postgres superuser; used only to
//	          seed rows and assert state — bypasses RLS naturally.
//
// Requires Docker. Build tag: integration.
// Run: go test -tags=integration ./test/postgres/...
package postgres_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/test/dbseed"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/pgcommon"
)

const (
	// appRolePassword is the test-only password for the notification_router_test
	// role created by schema.sql (PASSWORD 'test'). Never used in production.
	appRolePassword = "test"

	// testDBName is the logical database name inside the testcontainer.
	testDBName = "notification_test"
)

// setupTestDB spins up a PostgreSQL 16 testcontainer, applies the full schema
// DDL from test/postgres/schema.sql (which also creates the
// notification_router_test role), and returns:
//
//   - appPool — pgcommon.Pool configured as notification_router_test with
//     GUCProvider = pgcommon.GUCSetFromContext (RLS-6).
//   - rawPool — *dbseed.Pool configured as the postgres superuser, used only
//     for seed/assert SQL that must bypass RLS.
//   - ctx — a context valid for the lifetime of the test (Background).
//
// Retries up to 3 times on transient container/port-mapping failures.
// Skips the test when -short is passed (Docker not required in short mode).
// Skips the migration step when RUN_MIGRATIONS=false (always the case for
// this binary; the schema SQL is itself the migration equivalent).
func setupTestDB(t *testing.T) (appPool *pgcommon.Pool, rawPool *dbseed.Pool, ctx context.Context) {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping postgres integration test: -short flag is set (Docker not required)")
	}
	ctx = context.Background()

	const maxAttempts = 3
	var pgc *tcpostgres.PostgresContainer
	var superDSN string
	var err error

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		pgc, err = tcpostgres.Run(ctx,
			"postgres:16-alpine",
			tcpostgres.WithDatabase(testDBName),
			tcpostgres.WithUsername("postgres"),
			tcpostgres.WithPassword("testpassword"),
			// Wait for the log message AND the listening port: the log-only
			// strategy can fire before Docker finishes binding the host port,
			// causing "connection refused" on the first pool acquire.
			testcontainers.WithWaitStrategy(
				wait.ForAll(
					wait.ForLog("database system is ready to accept connections").
						WithOccurrence(2).
						WithStartupTimeout(90*time.Second),
					wait.ForListeningPort("5432/tcp").
						WithStartupTimeout(90*time.Second),
				),
			),
		)
		if err == nil {
			superDSN, err = pgc.ConnectionString(ctx, "sslmode=disable")
			if err == nil {
				break
			}
			_ = pgc.Terminate(ctx) //nolint:errcheck // half-started container; best-effort cleanup before retry
			pgc = nil
		}
		t.Logf("setupTestDB: attempt %d/%d failed: %v", attempt, maxAttempts, err)
		time.Sleep(time.Duration(attempt) * 500 * time.Millisecond)
	}
	require.NoError(t, err, "postgres container failed after %d attempts", maxAttempts)

	t.Cleanup(func() {
		if pgc != nil {
			if termErr := pgc.Terminate(context.Background()); termErr != nil {
				t.Logf("terminate postgres container: %v", termErr)
			}
		}
	})

	// Apply schema (DDL + role + GRANTs) unless the caller explicitly opts out.
	// RUN_MIGRATIONS=false is the production default for this binary; the schema
	// SQL is used directly in tests as the migration equivalent.
	if os.Getenv("RUN_MIGRATIONS") != "false" {
		applySchema(t, ctx, superDSN)
	}

	// Open the superuser seed pool.
	raw, err := dbseed.New(ctx, superDSN)
	require.NoError(t, err, "dbseed.New (superuser pool)")
	t.Cleanup(raw.Close)

	// Build the app DSN by swapping credentials in the superuser DSN.
	appDSN := withUser(superDSN, "notification_router_test", appRolePassword)

	// Open the app pool with GUCProvider so every checkout fires
	// SET LOCAL app.tenant_id = <tenantID> (RLS-6).
	var app *pgcommon.Pool
	for attempt := 1; attempt <= 3; attempt++ {
		app, err = pgcommon.NewPool(ctx, pgcommon.Config{
			DSN:           appDSN,
			PoolName:      "app",
			MaxConns:      4,
			PGBouncerMode: false, // direct Postgres in tests (no PgBouncer)
			GUCProvider:   pgcommon.GUCSetFromContext,
		})
		if err == nil {
			break
		}
		time.Sleep(time.Duration(attempt) * 300 * time.Millisecond)
	}
	require.NoError(t, err, "pgcommon.NewPool (notification_router_test)")
	t.Cleanup(app.Close)

	return app, raw, ctx
}

// applySchema executes the full DDL from test/postgres/schema.sql against
// superDSN. The schema.sql file creates all tables, enums, functions, RLS
// policies, and the notification_router_test role with its GRANTs — exactly
// the objects notification-common migrations produce in production.
func applySchema(t *testing.T, ctx context.Context, superDSN string) {
	t.Helper()

	raw, err := dbseed.New(ctx, superDSN)
	require.NoError(t, err, "applySchema: open superuser pool")
	defer raw.Close()

	ddl, err := os.ReadFile("schema.sql")
	require.NoError(t, err, "applySchema: read schema.sql")

	_, err = raw.Exec(ctx, string(ddl))
	require.NoError(t, err, "applySchema: execute schema.sql")
}

// withUser rewrites the user:password@ segment of a postgres:// DSN.
// Testcontainers returns DSNs of the form:
//
//	postgres://postgres:testpassword@host:port/dbname?sslmode=disable
//
// This helper swaps in a different user/password pair so callers can build
// role-specific connection strings without manual string surgery.
func withUser(dsn, user, password string) string {
	// Find the authority prefix after "postgres://" and strip up to "@".
	const proto = "postgres://"
	if len(dsn) <= len(proto) {
		panic(fmt.Sprintf("withUser: unexpected DSN format: %q", dsn))
	}
	rest := dsn[len(proto):]
	atIdx := -1
	for i, ch := range rest {
		if ch == '@' {
			atIdx = i
			break
		}
	}
	if atIdx < 0 {
		panic(fmt.Sprintf("withUser: no '@' found in DSN: %q", dsn))
	}
	return fmt.Sprintf("%s%s:%s@%s", proto, user, password, rest[atIdx+1:])
}

// withTenant returns a context that carries tenantID as the RLS GUC value.
// The app pool's GUCProvider (pgcommon.GUCSetFromContext) reads this on every
// pool checkout and issues SET LOCAL app.tenant_id = <tenantID> (RLS-6).
//
// Call this before any appPool operation that must be scoped to a tenant.
func withTenant(ctx context.Context, tenantID uuid.UUID) context.Context {
	g, _ := pgcommon.GUCSetFromContext(ctx)
	g.TenantID = tenantID.String()
	return pgcommon.WithGUCSet(ctx, g)
}

// seedTenant inserts a tenant_notification_settings row via the superuser pool
// (bypasses RLS) and returns the tenant UUID. The tenant is active with all
// default channel settings. slug is used only to give callers a human-readable
// identifier; the tenant_id is a new UUIDv4.
func seedTenant(t *testing.T, ctx context.Context, rawPool *dbseed.Pool, slug string) {
	t.Helper()
	tenantID := uuid.New()
	_, err := rawPool.Exec(ctx, `
		INSERT INTO tenant_notification_settings
		  (tenant_id, enabled_channels, suppressed_types, min_urgency, status)
		VALUES
		  ($1,
		   ARRAY['in_app','email','push','slack','teams']::notif_channel[],
		   '{}',
		   'normal',
		   'active')`,
		tenantID,
	)
	require.NoError(t, err, "seedTenant %s", slug)
}

// seedNotification inserts a minimal notifications row via the superuser pool
// (bypasses RLS) and returns the notification UUID. typeCode defaults to
// "PasswordReset" when empty. created_at is set to the current UTC time.
//
// The notification id is computed as the production service would compute it
// (a new UUIDv4 for simplicity in tests — deterministic UUIDv5 is exercised
// by IDEMP tests).
func seedNotification(
	t *testing.T,
	ctx context.Context,
	rawPool *dbseed.Pool,
	tenantID uuid.UUID,
	userID uuid.UUID,
	typeCode string,
) uuid.UUID {
	t.Helper()
	if typeCode == "" {
		typeCode = "PasswordReset"
	}
	notifID := uuid.New()
	now := time.Now().UTC().Truncate(time.Microsecond)
	_, err := rawPool.Exec(ctx, `
		INSERT INTO notifications
		  (id, tenant_id, user_id, type_code, urgency,
		   collapse_key, collapse_count, title, deep_link,
		   source_event_id, created_at)
		VALUES
		  ($1, $2, $3, $4, 'normal',
		   $4, 1, $4, '',
		   $5, $6)`,
		notifID, tenantID, userID, typeCode, uuid.New(), now,
	)
	require.NoError(t, err, "seedNotification tenant=%s user=%s type=%s", tenantID, userID, typeCode)
	return notifID
}

// mkEnvelope constructs a minimal events.Envelope[json.RawMessage] for use
// in consumer/service tests. eventID defaults to a new UUIDv7 string when
// empty. tenantID is set as the envelope TenantID field. The payload is an
// empty JSON object ({}).
//
//nolint:unused // pre-written infrastructure for future postgres tests
func mkEnvelope(
	t *testing.T,
	eventType string,
	tenantID uuid.UUID,
	eventID string,
) events.Envelope[json.RawMessage] {
	t.Helper()
	if eventID == "" {
		eventID = uuid.Must(uuid.NewV7()).String()
	}
	payload := json.RawMessage(`{}`)
	env := events.NewEnvelope(
		eventType,
		"test-harness",
		payload,
		events.WithTenantID(tenantID.String()),
	)
	env.ID = eventID
	return env
}

// asTenantCtx is a convenience wrapper that returns a Background context
// with tenantID bound as the RLS GUC. Equivalent to:
//
//	withTenant(context.Background(), tenantID)
//
// Useful when the caller does not hold an existing context.
//
//nolint:unused // pre-written infrastructure for future postgres tests
func asTenantCtx(tenantID uuid.UUID) context.Context {
	return pgcommon.WithGUCSet(context.Background(), domain.GUCSet{TenantID: tenantID.String()})
}
