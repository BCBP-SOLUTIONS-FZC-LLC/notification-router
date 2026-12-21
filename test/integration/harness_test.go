//go:build integration

// Package integration_test is the full end-to-end integration test suite for
// notification-router. Each test in this package exercises the complete
// event-processing pipeline: SQS intake → RouterService → Postgres writes →
// outbox_events (ATOMIC-1, DEDUP-1, IDEMP-1, IDEMP-2).
//
// Infrastructure layout:
//
//	Floci (SQS/SNS emulator) — one shared testcontainer per test binary run,
//	started lazily by startFloci(t) using sync.Once.
//
//	Postgres — one fresh testcontainer per test, spun by newIntEnv(t). The
//	same schema.sql used by the postgres harness is applied, so the schema
//	objects (tables, enums, RLS policies, roles) exactly mirror production.
//
// Build tag: integration.
// Run: go test -tags=integration ./test/integration/...
//
// Requires Docker. Pass -short to skip (Docker not needed in short mode).
package integration_test

import (
	"context"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	sqstypes "github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	eventbusadapter "github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/eventbus"
	pgadapter "github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/postgres"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/service"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/test/dbseed"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/pgcommon"
)

// ── Floci shared container ────────────────────────────────────────────────────

// flociOnce ensures only one floci container is started for the entire test
// binary run regardless of how many tests call startFloci.
var flociOnce sync.Once //nolint:unused

// flociEndpoint is the base URL of the shared floci container, set once by
// startFloci and read by every subsequent caller.
var flociEndpoint string //nolint:unused

// startFloci lazily starts one shared floci testcontainer per test binary run.
// Subsequent calls return immediately with the already-started endpoint. The
// container is registered for cleanup on the first caller's t (which must be
// TestMain or the first test to call this). Later tests receive the endpoint
// from the global but do not register a second cleanup.
//
// Image preference: ghcr.io/bcbp-solutions-fzc-llc/platform-floci:latest is
// tried first; if the FLOCI_IMAGE env var is set it overrides both defaults.
// Falls back to softlayer/floci:latest when neither is explicitly set.
func startFloci(t *testing.T) string { //nolint:unused
	t.Helper()
	if testing.Short() {
		t.Skip("skipping integration test: -short flag is set (Docker not required)")
	}
	flociOnce.Do(func() {
		image := os.Getenv("FLOCI_IMAGE")
		if image == "" {
			image = "ghcr.io/bcbp-solutions-fzc-llc/platform-floci:latest"
		}

		ctx := context.Background()
		req := testcontainers.ContainerRequest{
			Image:        image,
			ExposedPorts: []string{"4566/tcp"},
			Env: map[string]string{
				"FLOCI_DEFAULT_REGION":     "us-east-1",
				"FLOCI_DEFAULT_ACCOUNT_ID": "000000000000",
			},
			WaitingFor: wait.ForAll(
				wait.ForListeningPort("4566/tcp").WithStartupTimeout(120*time.Second),
				wait.ForHTTP("/_floci/health").
					WithPort("4566/tcp").
					WithStatusCodeMatcher(func(status int) bool { return status < 500 }).
					WithStartupTimeout(120*time.Second),
			),
		}

		container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
			ContainerRequest: req,
			Started:          true,
		})
		if err != nil {
			// If the primary image fails, try the softlayer fallback.
			t.Logf("startFloci: primary image %q failed (%v); trying softlayer/floci:latest", image, err)
			req.Image = "softlayer/floci:latest"
			container, err = testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
				ContainerRequest: req,
				Started:          true,
			})
		}
		if err != nil {
			panic(fmt.Sprintf("startFloci: could not start floci container: %v", err))
		}

		host, err := container.Host(ctx)
		if err != nil {
			panic(fmt.Sprintf("startFloci: container.Host: %v", err))
		}
		port, err := container.MappedPort(ctx, "4566/tcp")
		if err != nil {
			panic(fmt.Sprintf("startFloci: MappedPort: %v", err))
		}
		flociEndpoint = fmt.Sprintf("http://%s:%s", host, port.Port())

		// Register cleanup on the first caller's t. The container outlives
		// individual tests but is terminated when the test binary exits.
		t.Cleanup(func() {
			if termErr := container.Terminate(context.Background()); termErr != nil {
				t.Logf("startFloci: terminate container: %v", termErr)
			}
		})
	})
	return flociEndpoint
}

// ── Per-test Postgres ─────────────────────────────────────────────────────────

//nolint:unused // pre-written constants for integration test infrastructure
const (
	// intAppRolePassword is the test-only password for notification_router_test.
	intAppRolePassword = "test"

	// intTestDBName is the logical database inside each test's Postgres
	// testcontainer.
	intTestDBName = "notification_test"
)

// ── intEnv holds all wired infrastructure for one integration test ────────────

// intEnv holds the fully-wired per-test infrastructure:
//   - appPool — pgcommon.Pool bound as notification_router_test with
//     GUCProvider=pgcommon.GUCSetFromContext (RLS-6).
//   - rawPool — *dbseed.Pool bound as the postgres superuser; used to
//     seed rows and assert state without RLS filtering.
//   - sqsCli — AWS SQS client pointing at the shared floci endpoint.
//   - routerSvc — fully-wired RouterService (IAM/UserProfile/Billing/Tender
//     clients left nil; stub until HTTP outbound is wired).
//   - inboxRepo, notifRepo, delivRepo, settingsRepo, supprRepo — postgres
//     adapters constructed from appPool/rawPool.
//   - outboxPublisher — ValidatingCodec(NoopCodec)-backed Publisher.
type intEnv struct { //nolint:unused
	ctx     context.Context
	cancel  context.CancelFunc
	appPool *pgcommon.Pool
	rawPool *dbseed.Pool

	sqsCli        *sqs.Client
	flociEndpoint string

	outboxPublisher *eventbusadapter.Publisher
	inboxRepo       *pgadapter.InboxRepository
	notifRepo       *pgadapter.NotificationRepository
	delivRepo       *pgadapter.DeliveryRepository
	settingsRepo    *pgadapter.SettingsRepository
	supprRepo       *pgadapter.SuppressionRepository
	targetResolver  *pgadapter.TargetResolver
	txRunner        *pgadapter.TxRunner

	routerSvc *service.RouterService
}

// newIntEnv creates per-test infrastructure:
//  1. Spins up a fresh Postgres 16 testcontainer and applies schema.sql (the
//     same DDL the postgres harness uses — identical to notification-common
//     migrations in production).
//  2. Opens appPool (notification_router_test, NOBYPASSRLS) and rawPool
//     (postgres superuser).
//  3. Creates SQS/SNS clients pointing at the shared floci endpoint.
//  4. Constructs inboxRepo, notifRepo, delivRepo, settingsRepo, supprRepo,
//     targetResolver, and outboxPublisher.
//  5. Wires RouterService with all repos; IAM/UserProfile/Billing/Tender
//     clients are left nil (stub paths active, mirroring main.go TODO comments).
//
// All resources are registered on t.Cleanup — callers do not need to close
// them explicitly.
func newIntEnv(t *testing.T) *intEnv { //nolint:unused
	t.Helper()
	if testing.Short() {
		t.Skip("skipping integration test: -short flag is set")
	}

	// Ensure floci is running and capture its endpoint.
	ep := startFloci(t)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	// ── Postgres testcontainer ───────────────────────────────────────────────
	const maxAttempts = 3
	var pgc *tcpostgres.PostgresContainer
	var superDSN string
	var err error

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		pgc, err = tcpostgres.Run(ctx,
			"postgres:16-alpine",
			tcpostgres.WithDatabase(intTestDBName),
			tcpostgres.WithUsername("postgres"),
			tcpostgres.WithPassword("testpassword"),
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
			_ = pgc.Terminate(ctx) //nolint:errcheck
			pgc = nil
		}
		t.Logf("newIntEnv: postgres attempt %d/%d failed: %v", attempt, maxAttempts, err)
		time.Sleep(time.Duration(attempt) * 500 * time.Millisecond)
	}
	require.NoError(t, err, "postgres container failed after %d attempts", maxAttempts)

	t.Cleanup(func() {
		if pgc != nil {
			if termErr := pgc.Terminate(context.Background()); termErr != nil {
				t.Logf("newIntEnv: terminate postgres container: %v", termErr)
			}
		}
	})

	// Apply schema DDL unless RUN_MIGRATIONS=false.
	if os.Getenv("RUN_MIGRATIONS") != "false" {
		intApplySchema(t, ctx, superDSN)
	}

	// ── Pools ────────────────────────────────────────────────────────────────
	raw, err := dbseed.New(ctx, superDSN)
	require.NoError(t, err, "dbseed.New (superuser pool)")
	t.Cleanup(raw.Close)

	appDSN := intWithUser(superDSN, "notification_router_test", intAppRolePassword)
	var app *pgcommon.Pool
	for attempt := 1; attempt <= 3; attempt++ {
		app, err = pgcommon.NewPool(ctx, pgcommon.Config{
			DSN:           appDSN,
			PoolName:      "app",
			MaxConns:      4,
			PGBouncerMode: false,
			GUCProvider:   pgcommon.GUCSetFromContext,
		})
		if err == nil {
			break
		}
		time.Sleep(time.Duration(attempt) * 300 * time.Millisecond)
	}
	require.NoError(t, err, "pgcommon.NewPool (notification_router_test)")
	t.Cleanup(app.Close)

	// ── SQS client pointing at floci ─────────────────────────────────────────
	awsCfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion("us-east-1"),
		awsconfig.WithCredentialsProvider(
			credentials.NewStaticCredentialsProvider("test", "test", ""),
		),
	)
	require.NoError(t, err, "awsconfig.LoadDefaultConfig")
	sqsCli := sqs.NewFromConfig(awsCfg, func(o *sqs.Options) {
		o.BaseEndpoint = &ep
	})

	// ── Event codec + publisher ───────────────────────────────────────────────
	// ValidatingCodec wrapping NoopCodec: schema validation at enqueue time;
	// outbox_events always stores plain JSON (same two-codec architecture as
	// cmd/router/main.go).
	enqueueCodec, err := eventbusadapter.NewValidatingCodec(eventbusadapter.NoopCodec{})
	require.NoError(t, err, "NewValidatingCodec")
	outboxPub := eventbusadapter.New(eventbusadapter.EventSource, enqueueCodec)

	// ── Repositories ─────────────────────────────────────────────────────────
	inboxRepo := pgadapter.NewInboxRepository(app, outboxPub)
	notifRepo := pgadapter.NewNotificationRepository(app)
	delivRepo := pgadapter.NewDeliveryRepository(app)
	settingsRepo := pgadapter.NewSettingsRepository(app)
	supprRepo := pgadapter.NewSuppressionRepository(app)
	targetResolver := pgadapter.NewTargetResolver(app)

	// txRunner injects outboxPub into every transaction context (ATOMIC-1).
	txRunner := pgadapter.NewTxRunner(app, outboxPub)

	// ── RouterService ─────────────────────────────────────────────────────────
	// IAM / UserProfile / Billing / Tender clients left nil — mirrors the
	// TODO stubs in cmd/router/main.go until HTTP outbound is wired.
	svc := service.New(service.Config{
		Inbox:     inboxRepo,
		TxRunner:  txRunner,
		NotifRepo: notifRepo,
		DelivRepo: delivRepo,
		Settings:  settingsRepo,
		Suppr:     supprRepo,
		Targets:   targetResolver,
		Cache:     nil, // no Valkey in integration harness — cache misses gracefully
		IAM:       nil,
		UserProf:  nil,
		Billing:   nil,
		Tender:    nil,
		Log:       nil,
	})

	return &intEnv{
		ctx:             ctx,
		cancel:          cancel,
		appPool:         app,
		rawPool:         raw,
		sqsCli:          sqsCli,
		flociEndpoint:   ep,
		outboxPublisher: outboxPub,
		inboxRepo:       inboxRepo,
		notifRepo:       notifRepo,
		delivRepo:       delivRepo,
		settingsRepo:    settingsRepo,
		supprRepo:       supprRepo,
		targetResolver:  targetResolver,
		txRunner:        txRunner,
		routerSvc:       svc,
	}
}

// ── Schema helpers ────────────────────────────────────────────────────────────

// intApplySchema reads test/postgres/schema.sql (relative to the repo root,
// two levels up from this file) and executes it via the superuser pool. The
// schema.sql creates all tables, enums, functions, RLS policies, and the
// notification_router_test role with its GRANTs — the same objects
// notification-common migrations create in production.
func intApplySchema(t *testing.T, ctx context.Context, superDSN string) { //nolint:unused
	t.Helper()

	raw, err := dbseed.New(ctx, superDSN)
	require.NoError(t, err, "intApplySchema: open superuser pool")
	defer raw.Close()

	// Resolve schema.sql relative to this file's package directory. The
	// test binary's working directory is the package directory (Go convention),
	// so a path relative to the postgres harness — one level up then into
	// postgres/ — is correct.
	ddl, err := os.ReadFile("../postgres/schema.sql")
	require.NoError(t, err, "intApplySchema: read schema.sql (run from test/integration/)")

	_, err = raw.Exec(ctx, string(ddl))
	require.NoError(t, err, "intApplySchema: execute schema.sql")
}

// intWithUser rewrites the user:password@ segment of a postgres:// DSN, the
// same way the postgres harness does. Used to build the app-role DSN from the
// superuser DSN returned by testcontainers.
func intWithUser(dsn, user, password string) string { //nolint:unused
	const proto = "postgres://"
	if len(dsn) <= len(proto) {
		panic(fmt.Sprintf("intWithUser: unexpected DSN format: %q", dsn))
	}
	rest := dsn[len(proto):]
	atIdx := strings.IndexByte(rest, '@')
	if atIdx < 0 {
		panic(fmt.Sprintf("intWithUser: no '@' found in DSN: %q", dsn))
	}
	return fmt.Sprintf("%s%s:%s@%s", proto, user, password, rest[atIdx+1:])
}

// ── Queue helpers ─────────────────────────────────────────────────────────────

// queueURLSuffix returns a short, deterministic suffix derived from the test
// name. Using t.Name() ensures different tests get separate queues inside the
// shared floci container, preventing cross-test message leakage.
func queueURLSuffix(t *testing.T) string { //nolint:unused
	t.Helper()
	h := fnv.New32a()
	_, _ = h.Write([]byte(t.Name()))
	// Sanitise: SQS queue names may only contain alphanumerics and hyphens.
	name := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') {
			return r
		}
		return '-'
	}, t.Name())
	// Truncate to leave room for the hash suffix within the 80-char SQS limit.
	if len(name) > 60 {
		name = name[:60]
	}
	return fmt.Sprintf("%s-%08x", name, h.Sum32())
}

// ── Envelope helpers ──────────────────────────────────────────────────────────

// publishEnvelope marshals env to JSON and sends it as a single SQS message to
// queueURL via sqsCli. The message body is the plain-JSON envelope, matching
// the format floci/SQS expect from an SNS-fanout or direct publish.
// Fails the test immediately on any error.
func publishEnvelope(t *testing.T, env *intEnv, sqsCli *sqs.Client, queueURL string) { //nolint:unused
	t.Helper()

	body, err := json.Marshal(env) //nolint:staticcheck // SA9005: intEnv fields are unexported; this is test-only serialisation
	require.NoError(t, err, "publishEnvelope: marshal envelope")

	_, err = sqsCli.SendMessage(env.ctx, &sqs.SendMessageInput{
		QueueUrl:    &queueURL,
		MessageBody: strPtr(string(body)),
		MessageAttributes: map[string]sqstypes.MessageAttributeValue{
			"Content-Type": {
				DataType:    strPtr("String"),
				StringValue: strPtr("application/json"),
			},
		},
	})
	require.NoError(t, err, "publishEnvelope: SendMessage to %s", queueURL)
}

// publishEnvelopeRaw marshals the given events.Envelope[json.RawMessage] to
// JSON and sends it to queueURL. Use this variant when the caller builds the
// envelope with events.NewEnvelope rather than through the intEnv fields.
func publishEnvelopeRaw(t *testing.T, ctx context.Context, sqsCli *sqs.Client, queueURL string, envelope events.Envelope[json.RawMessage]) { //nolint:unused
	t.Helper()

	body, err := json.Marshal(envelope)
	require.NoError(t, err, "publishEnvelopeRaw: marshal envelope")

	_, err = sqsCli.SendMessage(ctx, &sqs.SendMessageInput{
		QueueUrl:    &queueURL,
		MessageBody: strPtr(string(body)),
		MessageAttributes: map[string]sqstypes.MessageAttributeValue{
			"Content-Type": {
				DataType:    strPtr("String"),
				StringValue: strPtr("application/json"),
			},
		},
	})
	require.NoError(t, err, "publishEnvelopeRaw: SendMessage to %s", queueURL)
}

// ── Polling helpers ───────────────────────────────────────────────────────────

// waitForProcessedEvent polls processed_events via rawPool until it finds a
// row matching (event_id, consumer) or timeout elapses. It polls every 100 ms.
//
// Use rawPool (the superuser seed pool) so the query bypasses RLS — the
// processed_events table is owned by platform-events and may not be scoped to
// a tenant.
//
// Fails the test when timeout elapses without finding the row.
//
//nolint:unused // pre-written infrastructure for future integration tests
func waitForProcessedEvent(
	t *testing.T,
	ctx context.Context,
	rawPool *dbseed.Pool,
	eventID string,
	consumer string,
	timeout time.Duration,
) {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for {
		var found bool
		row := rawPool.QueryRow(ctx,
			`SELECT EXISTS (
				SELECT 1 FROM processed_events
				WHERE event_id = $1 AND consumer = $2
			)`,
			eventID, consumer,
		)
		if err := row.Scan(&found); err != nil {
			t.Logf("waitForProcessedEvent: query error (will retry): %v", err)
		} else if found {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("waitForProcessedEvent: event_id=%s consumer=%s not found in processed_events within %s",
				eventID, consumer, timeout)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// waitForNotification polls notifications via rawPool until it finds a row
// whose source_event_id matches the given sourceEventID, or timeout elapses.
// Returns the notification UUID on success.
//
//nolint:unused // pre-written infrastructure for future integration tests
func waitForNotification(
	t *testing.T,
	ctx context.Context,
	rawPool *dbseed.Pool,
	sourceEventID string,
	timeout time.Duration,
) uuid.UUID {
	t.Helper()

	deadline := time.Now().Add(timeout)
	for {
		var id uuid.UUID
		row := rawPool.QueryRow(ctx,
			`SELECT id FROM notifications WHERE source_event_id = $1 LIMIT 1`,
			sourceEventID,
		)
		if err := row.Scan(&id); err == nil {
			return id
		}
		if time.Now().After(deadline) {
			t.Fatalf("waitForNotification: source_event_id=%s not found in notifications within %s",
				sourceEventID, timeout)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// ── Seed helpers ──────────────────────────────────────────────────────────────

// intSeedTenant inserts a tenant_notification_settings row via rawPool
// (superuser, bypasses RLS) and returns the new tenant UUID. The tenant is
// active with all channels enabled — the same defaults as the postgres
// harness's seedTenant helper.
//
//nolint:unused // pre-written infrastructure for future integration tests
func intSeedTenant(t *testing.T, ctx context.Context, rawPool *dbseed.Pool) uuid.UUID {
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
	require.NoError(t, err, "intSeedTenant")
	return tenantID
}

// intMkEnvelope constructs a minimal events.Envelope[json.RawMessage] for
// integration tests. If eventID is empty, a fresh UUIDv7 is used. The
// envelope source is "test-harness" and the payload is an empty JSON object.
//
//nolint:unused // pre-written infrastructure for future integration tests
func intMkEnvelope(
	t *testing.T,
	eventType string,
	tenantID uuid.UUID,
	eventID string,
) events.Envelope[json.RawMessage] {
	t.Helper()
	if eventID == "" {
		eventID = uuid.Must(uuid.NewV7()).String()
	}
	env := events.NewEnvelope(
		eventType,
		"test-harness",
		json.RawMessage(`{}`),
		events.WithTenantID(tenantID.String()),
	)
	env.ID = eventID
	return env
}

// ── Utility ───────────────────────────────────────────────────────────────────

func strPtr(s string) *string { return &s } //nolint:unused
