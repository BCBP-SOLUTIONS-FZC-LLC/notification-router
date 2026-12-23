// Package main is the composition root for the notification-router service.
// It wires platform-gincommon for observability (logger, tracing, metrics),
// pgcommon for the connection pool with transaction-local RLS GUC (RLS-6),
// the two-topic RoutingPublisher, and starts the nine SQS consumers plus the
// outbox runner. The service has no HTTP ingress port for user traffic — the
// only inbound HTTP surface is the metrics scrape endpoint (METRICS_PORT).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	consumeradapter "github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/inbound/consumer"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/inbound/sqspipeline"
	billingadapter "github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/billing"
	eventbusadapter "github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/eventbus"
	iamorgmadapter "github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/iamorgm"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/metrics"
	pgadapter "github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/postgres"
	tenderadapter "github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/tender"
	uprofadapter "github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/userprofile"
	valkeyadapter "github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/valkey"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/service"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	eventcfg "github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/config"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/outbox"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/gincommon"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/logger"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/pgcommon"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/pgmetrics"
)

// buildVersion is injected by -ldflags at build time (Dockerfile / Makefile).
var buildVersion = "dev"

// initLibraryMetrics registers platform-events' and platform-pgcommon's
// platform_* metrics on gincommon's registerer with gincommon's identity.
// Call after metrics.Register() and before any pgcommon.NewPool.
func initLibraryMetrics(log port.Logger) {
	identity := gincommon.MetricsConstLabels()
	evWarnings, err := events.InitMetrics(events.MetricsIdentityFromLabels(identity), gincommon.MetricsRegisterer())
	for _, w := range evWarnings {
		log.Warn("platform-events metric disabled", map[string]any{"metric": w.Metric, "error": w.Error()})
	}
	if err != nil {
		panic(fmt.Sprintf("init platform-events metrics: %v", err))
	}
	pgWarnings, err := pgmetrics.InitWithIdentity(pgmetrics.IdentityFromLabels(identity), gincommon.MetricsRegisterer())
	for _, w := range pgWarnings {
		log.Warn("platform-pgcommon metric disabled", map[string]any{"metric": w.Metric, "error": w.Error()})
	}
	if err != nil {
		panic(fmt.Sprintf("init platform-pgcommon metrics: %v", err))
	}
}

func main() {
	appEnv := resolveAppEnv()

	// ── 1. Logger — Zap via platform-gincommon ───────────────────────────────
	log, err := logger.NewLogger(loggerEnv(appEnv))
	if err != nil {
		panic("init logger: " + err.Error())
	}

	cfg := gincommon.Config{
		Logger:       log,
		ServiceName:  envOr("APP_NAME", "notification-router"),
		BuildVersion: envOr("BUILD_VERSION", buildVersion),
		// Notifications domain (vocabulary: "notifications"). Environment is
		// passed explicitly so metrics, traces and logs all carry the same value.
		Domain:      "notifications",
		Environment: appEnv,
	}

	// ── 2. Tracing — always install gincommon's TracerProvider so in-process
	// spans get valid trace IDs even when OTEL_EXPORTER_OTLP_ENDPOINT is unset.
	// Same identity as metrics: service, version, domain, environment.
	shutdownTracing, err := gincommon.InitTracingWithConfig(gincommon.TracingConfig{
		ServiceName:  cfg.ServiceName,
		BuildVersion: cfg.BuildVersion,
		Domain:       cfg.Domain,
		Environment:  cfg.Environment,
		Logger:       log,
	})
	if err != nil {
		panic("init tracing: " + err.Error())
	}
	defer shutdownTracing()

	// All three port.Set* calls below are the ONLY places in this binary that
	// touch the OTel trace API directly. Every other trace interaction goes
	// through gincommon (InitTracingWithConfig, NewSpanTracer in pgcommon) or
	// through the port.Wrap*/port.*FromContext helpers wired here.
	// All three must run after InitTracingWithConfig so the provider is live.

	// SetTraceExtractor: enriches port.SlogStyleLogger *Context variants with
	// the active trace ID.
	port.SetTraceExtractor(func(ctx context.Context) string {
		sc := trace.SpanFromContext(ctx).SpanContext()
		if !sc.IsValid() {
			return ""
		}
		return sc.TraceID().String()
	})

	// SetSpanContextExtractor: provides both trace and span IDs to the outbox
	// publisher so it can stamp correlation IDs on envelopes without importing
	// the OTel trace API itself.
	port.SetSpanContextExtractor(func(ctx context.Context) port.SpanContext {
		sc := trace.SpanFromContext(ctx).SpanContext()
		if !sc.IsValid() {
			return port.SpanContext{}
		}
		return port.SpanContext{
			TraceID: sc.TraceID().String(),
			SpanID:  sc.SpanID().String(),
		}
	})

	// SetConsumerSpanFunc: wires the OTel consumer-span wrapper (OBS-7/OBS-9).
	// Each SQS handler invocation gets an internal "consumer.<event_type>" span
	// linked to the originating publish span via the envelope's trace/span IDs.
	// sqspipeline/consumer.go delegates to port.WrapConsumerSpan so it never
	// imports the OTel trace API directly.
	consumerTracer := gincommon.NewTracer(cfg.ServiceName)
	port.SetConsumerSpanFunc(func(ctx context.Context, name, queue string, link port.SpanContext) (context.Context, func(error)) {
		spanOpts := []trace.SpanStartOption{
			trace.WithSpanKind(trace.SpanKindInternal),
			trace.WithAttributes(attribute.String("messaging.destination.name", queue)),
		}
		if link.TraceID != "" && link.SpanID != "" {
			tid, err1 := trace.TraceIDFromHex(link.TraceID)
			sid, err2 := trace.SpanIDFromHex(link.SpanID)
			if err1 == nil && err2 == nil {
				sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: tid, SpanID: sid, Remote: true})
				if sc.IsValid() {
					spanOpts = append(spanOpts, trace.WithLinks(trace.Link{SpanContext: sc}))
				}
			}
		}
		ctx, span := consumerTracer.Start(ctx, name, spanOpts...)
		return ctx, func(err error) {
			if err != nil {
				span.RecordError(err)
			}
			span.End()
		}
	})

	// ObservabilityMiddlewares is gincommon's public metrics-init API. Call
	// it here (before any collector registration) so business / events /
	// pgcommon metrics land on gincommon.MetricsRegisterer() with matching
	// {domain, service, environment} const labels.
	_ = gincommon.ObservabilityMiddlewares(cfg)

	// Business metrics BEFORE events.InitMetrics: the registry-shared
	// platform_* collectors (DLQ, duplicates, dependency calls) are created
	// here and reused by platform-events instead of conflicting with it.
	metrics.Register(appEnv)

	// platform-events and platform-pgcommon share gincommon's registerer so a
	// single /metrics scrape (gincommon.MetricsHandler on METRICS_PORT) serves
	// business + outbox + pg collectors together. pgmetrics must be initialised
	// before NewPool so the pool connection gauges register.
	initLibraryMetrics(log)

	// ── 3. Database ──────────────────────────────────────────────────────────
	pgCfg, pgWarnings := pgcommon.ConfigFromEnv()
	for _, w := range pgWarnings {
		log.Warn("postgres config warning", map[string]any{"key": w.Key, "reason": w.Reason})
	}
	pgCfg.DSN = pgadapter.DSNFromEnv()
	// pgcommon.GUCSetFromContext reads the GUC settings stored by
	// requestctx.WithTenant (via pgcommon.WithGUCSet) and issues
	// SET LOCAL app.tenant_id = <id> at transaction start — transaction-
	// scoped, cannot leak across PgBouncer backends (RLS-6).
	// pkg/requestctx.WithTenant is called in the service layer before
	// TxRunner.RunInTx so the GUC is set at pool checkout.
	pgCfg.GUCProvider = pgcommon.GUCSetFromContext
	pgCfg.Logger = pgadapter.NewLoggerAdapter(log)
	// db.query spans export through the TracerProvider
	// gincommon.InitTracingWithConfig installed above.
	pgCfg.Tracer = gincommon.NewSpanTracer(cfg.ServiceName)

	pool, err := pgcommon.NewPool(context.Background(), pgCfg)
	if err != nil {
		panic(fmt.Sprintf("connect to postgres: %v", err))
	}
	defer pool.Close()

	// ── 4. Cache ─────────────────────────────────────────────────────────────
	cache := valkeyadapter.New(envOr("VALKEY_URL", "localhost:6379")).WithLogger(log)
	defer func() {
		if cerr := cache.Close(); cerr != nil {
			log.Error("valkey close error", map[string]any{"error": cerr.Error()})
		}
	}()

	// ── 5. AWS clients ────────────────────────────────────────────────────────
	ctx, cancelBackground := context.WithCancel(context.Background())
	defer cancelBackground()

	awsCfg, err := awsconfig.LoadDefaultConfig(ctx,
		awsconfig.WithRegion(envOr("AWS_REGION", "ap-south-1")),
	)
	if err != nil {
		panic(fmt.Sprintf("load aws config: %v", err))
	}

	var sqsOpts []func(*sqs.Options)
	var glueOpts []func(*glue.Options)
	if ep := os.Getenv("AWS_ENDPOINT_URL"); ep != "" {
		sqsOpts = append(sqsOpts, func(o *sqs.Options) { o.BaseEndpoint = &ep })
		glueOpts = append(glueOpts, func(o *glue.Options) { o.BaseEndpoint = &ep })
	}
	sqsClient := sqs.NewFromConfig(awsCfg, sqsOpts...)
	dlqPublisher, err := events.NewSQSDLQPublisherWithClient(events.DLQConfig{
		ConsumerName: envOr("APP_NAME", "notification-router"),
		Logger:       log,
	}, sqsClient)
	if err != nil {
		panic(fmt.Sprintf("build DLQ publisher: %v", err))
	}
	glueClient := glue.NewFromConfig(awsCfg, glueOpts...)

	// ── 6. Event codec + outbox publisher ────────────────────────────────────
	// Two-codec architecture:
	//   enqueueCodec — schema validation only (ValidatingCodec wrapping
	//                  NoopCodec). The outbox always stores plain JSON.
	//   snsCodec     — Glue wire encoding applied transiently by the SNS
	//                  publisher immediately before publish (events.WithCodec).
	enqueueCodec, err := eventbusadapter.NewValidatingCodec(eventbusadapter.NoopCodec{})
	if err != nil {
		panic(fmt.Sprintf("init validating codec: %v", err))
	}
	outboxPublisher := eventbusadapter.New(eventbusadapter.EventSource, enqueueCodec).WithLogger(log)

	// consumedValidator checks inbound payloads against the same embedded
	// schemas. ErrNoSchema → pass through to ackUnknown forward-compat path.
	consumedValidator := sqspipeline.ValidatorFunc(func(eventType string, payload []byte) error {
		if err := enqueueCodec.Validate(eventType, payload); !errors.Is(err, eventbusadapter.ErrNoSchema) {
			return err
		}
		return nil
	})

	// txRunner injects tx-bound publisher into ctx so services can call
	// port.EventPublisherFromContext(ctx).EnqueueOrdered inside RunInTx —
	// state write + outbox insert commit together (ATOMIC-1).
	txRunner := pgadapter.NewTxRunner(pool, outboxPublisher)

	// ── 7. RoutingPublisher — notification.events vs notification-dispatch ────
	allSchemaNames, err := eventbusadapter.AllSchemaNames()
	if err != nil {
		panic(fmt.Sprintf("list embedded event schemas: %v", err))
	}
	var notifSchemas, dispatchSchemas []string
	for _, name := range allSchemaNames {
		if domain.TopicForEvent(name) == domain.TopicNotificationDispatch {
			dispatchSchemas = append(dispatchSchemas, name)
		} else {
			notifSchemas = append(notifSchemas, name)
		}
	}
	notifCodec, err := buildTopicCodec(ctx, glueClient, os.Getenv("GLUE_REGISTRY_NOTIFICATION_EVENTS_NAME"), notifSchemas)
	if err != nil {
		panic(fmt.Sprintf("init notification.events glue codec: %v", err))
	}
	dispatchCodec, err := buildTopicCodec(ctx, glueClient, os.Getenv("GLUE_REGISTRY_NOTIFICATION_DISPATCH_NAME"), dispatchSchemas)
	if err != nil {
		panic(fmt.Sprintf("init notification-dispatch glue codec: %v", err))
	}
	notifPub, err := buildTopicPublisher(os.Getenv("SNS_TOPIC_NOTIFICATION_EVENTS_ARN"), notifCodec, log)
	if err != nil {
		panic(fmt.Sprintf("build notification.events publisher: %v", err))
	}
	dispatchPub, err := buildTopicPublisher(os.Getenv("SNS_TOPIC_NOTIFICATION_DISPATCH_ARN"), dispatchCodec, log)
	if err != nil {
		panic(fmt.Sprintf("build notification-dispatch publisher: %v", err))
	}
	routingPublisher := eventbusadapter.NewRoutingPublisher(notifPub, dispatchPub)

	// ── 8. Outbox runner ─────────────────────────────────────────────────────
	// OUTBOX-1: only this service binary runs the outbox runner.
	outboxEnv := eventcfg.LoadOutbox()
	eventcfg.LogWarningsTo(log, outboxEnv.Warnings)
	outboxRunner, err := outbox.NewRunner(eventcfg.RunnerConfigFromEnv(outboxEnv, pool, routingPublisher, log))
	if err != nil {
		panic(fmt.Sprintf("create outbox runner: %v", err))
	}
	go func() {
		if err := outboxRunner.Start(ctx); err != nil {
			log.Error("outbox runner stopped", map[string]any{"error": err.Error()})
		}
	}()

	// ── 9. Repositories + service ────────────────────────────────────────────
	// NewInboxRepository takes outboxPublisher so inbox.ProcessOnce can inject
	// it into fn's txCtx via port.WithEventPublisher — outbox inserts and all
	// notification/delivery writes commit in the same inbox-owned transaction
	// (ATOMIC-1). No second connection is needed.
	inboxRepo := pgadapter.NewInboxRepository(pool, outboxPublisher)
	notifRepo := pgadapter.NewNotificationRepository(pool)
	delivRepo := pgadapter.NewDeliveryRepository(pool)
	settingsRepo := pgadapter.NewSettingsRepository(pool)
	supprRepo := pgadapter.NewSuppressionRepository(pool)

	// ── 9a. Outbound HTTP clients ─────────────────────────────────────────────
	// All four fail open — an upstream outage degrades notification content but
	// never fails the commit or causes data loss. Env vars for each:
	//   IAM_ORG_MEMBERSHIP_BASE_URL / IAM_ORG_MEMBERSHIP_TIMEOUT_MS
	//   USER_PROFILE_BASE_URL       / USER_PROFILE_TIMEOUT_MS
	//   BILLING_BASE_URL            / BILLING_TIMEOUT_MS
	//   TENDER_BASE_URL             / TENDER_TIMEOUT_MS
	iamClient := iamorgmadapter.New(log)
	uprofClient := uprofadapter.New(log)
	billingClient := billingadapter.New(log)
	tenderClient := tenderadapter.New(log)

	svc := service.New(service.Config{
		Inbox:     inboxRepo,
		TxRunner:  txRunner,
		NotifRepo: notifRepo,
		DelivRepo: delivRepo,
		Settings:  settingsRepo,
		Suppr:     supprRepo,
		Targets:   pgadapter.NewTargetResolver(pool),
		Cache:     cache,
		IAM:       iamClient,
		UserProf:  uprofClient,
		Billing:   billingClient,
		Tender:    tenderClient,
		Log:       log,
	})

	// ── 10. Inbound SQS consumers ─────────────────────────────────────────────
	sqsEnv := eventcfg.LoadSQS()
	eventcfg.LogWarningsTo(log, sqsEnv.Warnings)

	type wiredConsumer struct {
		cons  events.Consumer
		queue string
	}
	var sqsConsumers []wiredConsumer

	type queueDef struct {
		envVar      string
		concurrency int
		name        string
		handler     events.Handler
	}
	queueDefs := []queueDef{
		{
			envVar:      "SQS_AUTH_NOTIFICATION_QUEUE_URL",
			concurrency: envInt("SQS_AUTH_NOTIFICATION_CONCURRENCY", 2),
			name:        "auth-notification-q",
			handler:     consumeradapter.NewAuthConsumer(svc, log).Handle,
		},
		{
			envVar:      "SQS_MEMBERSHIP_NOTIFICATION_QUEUE_URL",
			concurrency: envInt("SQS_MEMBERSHIP_NOTIFICATION_CONCURRENCY", 4),
			name:        "membership-notification-q",
			handler:     consumeradapter.NewMembershipConsumer(svc, log).Handle,
		},
		{
			envVar:      "SQS_TENANT_NOTIFICATION_QUEUE_URL",
			concurrency: envInt("SQS_TENANT_NOTIFICATION_CONCURRENCY", 2),
			name:        "tenant-notification-q",
			handler:     consumeradapter.NewTenantConsumer(svc, log).Handle,
		},
		{
			envVar:      "SQS_USER_NOTIFICATION_QUEUE_URL",
			concurrency: envInt("SQS_USER_NOTIFICATION_CONCURRENCY", 2),
			name:        "user-notification-q",
			handler:     consumeradapter.NewUserConsumer(svc, log).Handle,
		},
		{
			envVar:      "SQS_DELEGATION_NOTIFICATION_QUEUE_URL",
			concurrency: envInt("SQS_DELEGATION_NOTIFICATION_CONCURRENCY", 2),
			name:        "delegation-notification-q",
			handler:     consumeradapter.NewDelegationConsumer(svc, log).Handle,
		},
		{
			envVar:      "SQS_WORKFLOW_NOTIFICATION_QUEUE_URL",
			concurrency: envInt("SQS_WORKFLOW_NOTIFICATION_CONCURRENCY", 4),
			name:        "wf-workflow-notification-q",
			handler:     consumeradapter.NewWorkflowConsumer(svc, log).Handle,
		},
		{
			envVar:      "SQS_TENDER_NOTIFICATION_QUEUE_URL",
			concurrency: envInt("SQS_TENDER_NOTIFICATION_CONCURRENCY", 4),
			name:        "tender-notification-q",
			handler:     consumeradapter.NewTenderConsumer(svc, log).Handle,
		},
		{
			envVar:      "SQS_BILLING_NOTIFICATION_QUEUE_URL",
			concurrency: envInt("SQS_BILLING_NOTIFICATION_CONCURRENCY", 2),
			name:        "billing-notification-q",
			handler:     consumeradapter.NewBillingConsumer(svc, log).Handle,
		},
		{
			envVar:      "SQS_LLM_NOTIFICATION_QUEUE_URL",
			concurrency: envInt("SQS_LLM_NOTIFICATION_CONCURRENCY", 2),
			name:        "llm-notification-q",
			handler:     consumeradapter.NewLLMConsumer(svc, log).Handle,
		},
	}

	for _, qd := range queueDefs {
		url := os.Getenv(qd.envVar)
		if url == "" {
			log.Warn(qd.envVar+" unset — "+qd.name+" consumer disabled", nil)
			continue
		}
		if err := sqspipeline.RequireDLQ(ctx, dlqPublisher, url, log); err != nil {
			panic(fmt.Sprintf("DLQ preflight %s: %v", qd.name, err))
		}
		cons, err := sqspipeline.NewConsumer(
			sqspipeline.EnvForQueue(sqsEnv, url, qd.concurrency),
			sqsClient,
			sqspipeline.Handler(qd.name, qd.handler, consumedValidator, dlqPublisher, log),
			dlqPublisher,
			log,
		)
		if err != nil {
			panic(fmt.Sprintf("build %s consumer: %v", qd.name, err))
		}
		sqsConsumers = append(sqsConsumers, wiredConsumer{cons: cons, queue: qd.name})
		log.Info(qd.name+" consumer wired", map[string]any{"queue_url": url})
	}

	for _, wc := range sqsConsumers {
		go func() {
			defer func() {
				if r := recover(); r != nil {
					log.Error("SQS consumer panic — pod restart required",
						map[string]any{"queue": wc.queue, "panic": fmt.Sprintf("%v", r)})
				}
			}()
			if err := wc.cons.Start(ctx); err != nil && !errors.Is(err, context.Canceled) {
				log.Error("SQS consumer stopped", map[string]any{"queue": wc.queue, "error": err.Error()})
			}
		}()
	}

	// ── 11. Metrics server — dedicated port, separate from any future API
	// surface. NetworkPolicy can grant the monitoring namespace scrape access
	// without also granting it access to the message-bus surface.
	metricsMux := http.NewServeMux()
	metricsMux.Handle("/metrics", gincommon.MetricsHandler())

	// /healthz — liveness probe used by Kubernetes. Checks app Postgres pool and
	// Valkey. Pool check uses a 2-second deadline; Valkey uses a 1-second deadline.
	// A healthy response is 200 {"status":"ok"}; unhealthy is 503 {"status":"degraded","checks":{...}}.
	metricsMux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		type checkResult struct {
			Status string `json:"status"`
			Error  string `json:"error,omitempty"`
		}
		type response struct {
			Status string                 `json:"status"`
			Checks map[string]checkResult `json:"checks,omitempty"`
		}

		checks := make(map[string]checkResult)
		healthy := true

		hctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		hs := pool.Health(hctx)
		if !hs.Healthy {
			checks["postgres"] = checkResult{Status: "fail", Error: "pool health check failed"}
			healthy = false
		} else {
			checks["postgres"] = checkResult{Status: "ok"}
		}

		if err := cache.Health(hctx); err != nil {
			// Valkey failure is degraded, not down — pool still serves requests.
			checks["valkey"] = checkResult{Status: "degraded", Error: err.Error()}
		} else {
			checks["valkey"] = checkResult{Status: "ok"}
		}

		resp := response{Checks: checks}
		if healthy {
			resp.Status = "ok"
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
		} else {
			resp.Status = "degraded"
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
		}
		_ = json.NewEncoder(w).Encode(resp)
	})
	metricsServer := &http.Server{
		Addr:              ":" + envOr("METRICS_PORT", "9090"),
		Handler:           metricsMux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		log.Info("metrics server starting", map[string]any{"addr": metricsServer.Addr})
		if err := metricsServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("metrics server error", map[string]any{"error": err.Error()})
		}
	}()

	// ── 11b. Gauge exporters (§11.2 — LLD) ───────────────────────────────────
	// Two 5-min ticker goroutines. See exporters.go.
	// outbox_pending: defer to notification-jobs' outbox-prune gauge for now;
	// platform_outbox_* from platform-events/v2 covers relay lag alerts.
	// dlq_depth: covered by platform_dlq_messages_total alert in app-alerts.yml.
	// Both stubs are intentional until a GaugeRepository is added to pgadapter.
	runNotificationExporters(ctx,
		func() (int64, error) { return 0, nil },
		func() (int64, error) { return 0, nil },
		log,
	)

	log.Info("service starting", map[string]any{
		"service":   cfg.ServiceName,
		"version":   cfg.BuildVersion,
		"env":       appEnv,
		"consumers": len(sqsConsumers),
	})

	// ── 12. Graceful shutdown ─────────────────────────────────────────────────
	// Order (must fit in terminationGracePeriodSeconds = 75s):
	//   1. Stop all SQS consumers in parallel (each ≤ SQS_DRAIN_TIMEOUT, 15s)
	//   2. Stop outbox runner (≤ OUTBOX_DRAIN_TIMEOUT, 30s — after consumers
	//      so none can enqueue past the drain)
	//   3. cancelBackground — pool drains on its own budget (10s)
	// max(15) + 30 + 10 = 55s, leaving a 20s buffer.
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Info("shutdown signal received — draining", nil)

	var drain sync.WaitGroup
	for _, wc := range sqsConsumers {
		drain.Add(1)
		go func() {
			defer drain.Done()
			if err := wc.cons.Stop(); err != nil && !errors.Is(err, context.Canceled) {
				log.Warn("SQS consumer stop error", map[string]any{"queue": wc.queue, "error": err.Error()})
			}
		}()
	}
	drain.Wait()

	if err := outboxRunner.Stop(); err != nil {
		log.Warn("outbox runner stop error", map[string]any{"error": err.Error()})
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := metricsServer.Shutdown(shutdownCtx); err != nil {
		log.Warn("metrics server shutdown error", map[string]any{"error": err.Error()})
	}

	cancelBackground()
	log.Info("shutdown complete", nil)
}

// ── Helpers ───────────────────────────────────────────────────────────────────

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		n, err := strconv.Atoi(v)
		if err == nil {
			return n
		}
	}
	return def
}

// loggerEnv, resolveAppEnv, buildTopicCodec, buildTopicPublisher live in
// identity.go and wiring.go respectively (extracted for readability).
