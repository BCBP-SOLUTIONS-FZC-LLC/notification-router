// Package metrics registers Prometheus counters and histograms for the
// notification-router service, per the Platform Observability Standard's
// three-tier hierarchy:
//
//   - Tier 1 — platform_* : concepts common across MULTIPLE DOMAINS with
//     identical semantics (message-consumption lifecycle, cross-service
//     dependency calls). "domain", "service", "environment" are injected
//     centrally as ConstLabels by gincommon, never at the call site.
//   - Tier 3 — notifications_notification_router_* : behaviour unique to this service.
//
// Tier-1 platform_* collectors come from the central Platform Observability
// Registry via gincommon.NewSharedCounterVec / NewSharedHistogramVec, so
// their name, help, label set and buckets are exactly the registry's.
// platform-events registers the same names on the same registerer; it adopts
// these collectors rather than re-registering them. Registration order is
// therefore load-bearing: Register must run after
// gincommon.ObservabilityMiddlewares and before events.InitMetrics.
//
// Every counter ends in _total; every histogram ends in _seconds.
// The "domain"/"service"/"environment" ConstLabels are injected once by
// gincommon's constructors — instrumentation callers never supply them.
package metrics

import (
	"context"
	"sync"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/pkg/gincommon"
)

var (
	// ── Tier 1 — platform_* (shared across domains) ─────────────────────────

	// DuplicateMessages (platform_duplicate_messages_total{queue,event_type},
	// Proposed) counts SQS redeliveries filtered by processed_events (DEDUP-1).
	// queue comes from the consumer label passed to IncDuplicate.
	DuplicateMessages *prometheus.CounterVec

	// DLQMessages (platform_dlq_messages_total{operation,event_type,reason},
	// Canonical) is shared with platform-events, which records every dead-letter
	// exactly once. This service does not increment it directly; platform-events
	// counts the forwarded message on behalf of the sqspipeline DLQ router.
	DLQMessages *prometheus.CounterVec

	// DependencyRequestSeconds (platform_dependency_request_seconds{dependency,
	// operation,outcome}, Proposed) times the synchronous cross-service calls.
	// Shared with platform-events, which records its SNS/SQS/codec calls here.
	DependencyRequestSeconds *prometheus.HistogramVec

	// ── Tier 3 — notifications_notification_router_* ──────────────────────────────────────

	// ProcessedEventsDuplicatesTotal counts redeliveries filtered by inbox
	// (DEDUP-1) by consumer name. Authoritative Tier-3 source until
	// DuplicateMessages is ratified.
	ProcessedEventsDuplicatesTotal *prometheus.CounterVec

	// DependencyCallDurationSeconds is the Tier-3 predecessor of
	// DependencyRequestSeconds — this repo's actual alerting/SLO source until
	// ratification.
	DependencyCallDurationSeconds *prometheus.HistogramVec

	// ConsumedEventRejected counts consumed events this service permanently
	// rejects (schema_invalid) before forwarding to DLQ, labelled by
	// {event_type, reason}.
	ConsumedEventRejected *prometheus.CounterVec

	// UnknownEventAcknowledged counts event types with no wired handler.
	// A sustained non-zero rate signals a new event type the router hasn't
	// registered yet.
	UnknownEventAcknowledged *prometheus.CounterVec

	// NotificationsWrittenTotal counts successful inbox rows written (one per
	// recipient per event). Collapsed rows do not increment this counter.
	NotificationsWrittenTotal *prometheus.CounterVec

	// DeliveriesWrittenTotal counts delivery rows written per channel and status.
	DeliveriesWrittenTotal *prometheus.CounterVec

	// CollapseTotal counts events whose notification was merged into an existing
	// unread row (COLLAPSE-1) rather than creating a new one.
	CollapseTotal *prometheus.CounterVec

	// TenantGateTotal counts events blocked by TENANT-GATE-1.
	TenantGateTotal *prometheus.CounterVec

	// UserGateTotal counts events where all recipients were filtered by
	// USER-GATE-1 (no active users).
	UserGateTotal *prometheus.CounterVec

	// CacheErrors counts failed Valkey operations (not misses) by op
	// (get, set, setnx, del, incr). Every one degrades to a Postgres read or
	// skipped write; a sustained non-zero rate means the cache is down.
	CacheErrors *prometheus.CounterVec

	// RecipientUnresolvedTotal counts events where recipient resolution returned
	// zero eligible recipients. Labels: type_code, reason.
	RecipientUnresolvedTotal *prometheus.CounterVec

	// HoldCreatedTotal counts cascade-held deliveries written (HOLD-1).
	// Labels: type_code.
	HoldCreatedTotal *prometheus.CounterVec

	// OutboxRelayPublishedTotal counts events published by the outbox runner.
	// Labels: event_type, topic.
	OutboxRelayPublishedTotal *prometheus.CounterVec

	// OutboxRelayLagSeconds observes the time between outbox row creation and
	// publish (the relay lag SLO: p99 ≤ 5 s).
	OutboxRelayLagSeconds *prometheus.HistogramVec

	// ConsumerStallTotal counts increments when a consumer has not polled
	// successfully for more than 2× SQS_QUEUE_DEPTH_INTERVAL. Labels: queue.
	ConsumerStallTotal *prometheus.CounterVec
)

var (
	registerMu   sync.Mutex
	registerDone bool
)

// Register builds and registers every collector this service owns onto
// gincommon's registerer (the same registry as the platform metrics). Call
// it after gincommon.ObservabilityMiddlewares (which fixes the {domain,
// service, environment} identity) and before events.InitMetrics (so
// platform-events adopts the registry-shared Tier-1 collectors instead of
// registering its own). Idempotent. No-op until gincommon is initialised.
func Register(_ string) {
	registerMu.Lock()
	defer registerMu.Unlock()
	if registerDone || len(gincommon.MetricsConstLabels()) == 0 {
		return
	}
	registerShared()
	registerServiceMetrics()
	registerDone = true
}

// registerShared builds the registry-owned Tier-1 collectors. A collector
// platform-events already holds is adopted rather than duplicated.
func registerShared() {
	DuplicateMessages = mustShared(gincommon.NewSharedCounterVec(nil, "platform_duplicate_messages_total"))
	DLQMessages = mustShared(gincommon.NewSharedCounterVec(nil, "platform_dlq_messages_total"))
	DependencyRequestSeconds = mustShared(gincommon.NewSharedHistogramVec(nil, "platform_dependency_request_seconds"))
}

// mustShared returns the collector gincommon built, or — when an identical
// collector is already registered (platform-events registered it first) —
// the existing one. Any other error panics like MustRegister.
func mustShared[C prometheus.Collector](c C, err error) C {
	if err == nil {
		return c
	}
	var alreadyReg prometheus.AlreadyRegisteredError
	if asErr, ok := err.(prometheus.AlreadyRegisteredError); ok {
		alreadyReg = asErr
		if existing, ok := alreadyReg.ExistingCollector.(C); ok {
			return existing
		}
	}
	panic("metrics: register shared collector: " + err.Error())
}

// registerServiceMetrics builds the Tier-3 notifications_notification_router_* collectors.
// gincommon.NewCounterVec signature: (Registerer, name, help, labels...)
// gincommon.NewHistogramVec signature: (Registerer, name, help, buckets, labels...)
func registerServiceMetrics() {
	ProcessedEventsDuplicatesTotal = mustTier3(gincommon.NewCounterVec(nil,
		"notifications_notification_router_processed_events_duplicates_total",
		"Total redelivered SQS messages skipped by the processed_events inbox (DEDUP-1).",
		"consumer"))

	DependencyCallDurationSeconds = mustTier3(gincommon.NewHistogramVec(nil,
		"notifications_notification_router_dependency_call_duration_seconds",
		"Client-observed wall time of one outbound peer call.",
		prometheus.DefBuckets,
		"target_service", "endpoint"))

	ConsumedEventRejected = mustTier3(gincommon.NewCounterVec(nil,
		"notifications_notification_router_consumed_event_rejected_total",
		"Total consumed events permanently rejected and forwarded to DLQ.",
		"event_type", "reason"))

	UnknownEventAcknowledged = mustTier3(gincommon.NewCounterVec(nil,
		"notifications_notification_router_unknown_event_acknowledged_total",
		"Total events silently acked because no handler is registered for their type.",
		"event_type"))

	NotificationsWrittenTotal = mustTier3(gincommon.NewCounterVec(nil,
		"notifications_notification_router_notifications_written_total",
		"Total notification rows inserted into the notifications table.",
		"type_code", "urgency"))

	DeliveriesWrittenTotal = mustTier3(gincommon.NewCounterVec(nil,
		"notifications_notification_router_deliveries_written_total",
		"Total delivery rows inserted into the notification_deliveries table.",
		"channel", "status"))

	CollapseTotal = mustTier3(gincommon.NewCounterVec(nil,
		"notifications_notification_router_collapse_total",
		"Total events collapsed into an existing unread notification (COLLAPSE-1).",
		"type_code"))

	TenantGateTotal = mustTier3(gincommon.NewCounterVec(nil,
		"notifications_notification_router_tenant_gate_total",
		"Total events blocked by TENANT-GATE-1 (suspended/trial_expired tenant).",
		"type_code"))

	UserGateTotal = mustTier3(gincommon.NewCounterVec(nil,
		"notifications_notification_router_user_gate_total",
		"Total events blocked by USER-GATE-1 (no active recipients after filtering).",
		"type_code"))

	CacheErrors = mustTier3(gincommon.NewCounterVec(nil,
		"notifications_notification_router_cache_errors_total",
		"Total failed Valkey cache operations (excludes cache misses).",
		"operation"))

	RecipientUnresolvedTotal = mustTier3(gincommon.NewCounterVec(nil,
		"notifications_notification_router_recipient_unresolved_total",
		"Events where recipient resolution returned zero eligible recipients",
		"type_code", "reason",
	))

	HoldCreatedTotal = mustTier3(gincommon.NewCounterVec(nil,
		"notifications_notification_router_hold_created_total",
		"Delivery rows written with status=held (cascade hold HOLD-1)",
		"type_code",
	))

	OutboxRelayPublishedTotal = mustTier3(gincommon.NewCounterVec(nil,
		"notifications_notification_router_outbox_relay_published_total",
		"Events published by the outbox runner to SNS",
		"event_type", "topic",
	))

	OutboxRelayLagSeconds = mustTier3Hist(gincommon.NewHistogramVec(nil,
		"notifications_notification_router_outbox_relay_lag_seconds",
		"Outbox relay lag: time between row created_at and SNS publish",
		[]float64{0.1, 0.5, 1, 2, 5, 10},
	))

	ConsumerStallTotal = mustTier3(gincommon.NewCounterVec(nil,
		"notifications_notification_router_consumer_stall_total",
		"Consumer stall increments (> 2× SQS_QUEUE_DEPTH_INTERVAL without poll)",
		"queue",
	))
}

// mustTier3 panics on any registration error. Tier-3 metrics are
// service-exclusive so an AlreadyRegisteredError is a programming error
// (called twice), not an adopt-existing situation.
func mustTier3[C prometheus.Collector](c C, err error) C {
	if err != nil {
		panic("metrics: register tier-3 collector: " + err.Error())
	}
	return c
}

// mustTier3Hist is mustTier3 specialised for HistogramVec, following the same
// panic-on-error semantics.
func mustTier3Hist(h *prometheus.HistogramVec, err error) *prometheus.HistogramVec {
	if err != nil {
		panic("metrics: register tier-3 histogram: " + err.Error())
	}
	return h
}

// ── Nil-safe helpers ─────────────────────────────────────────────────────────
// All helpers are nil-safe: before Register() runs (unit tests that never
// call it) the package-level vars are nil and all calls are silent no-ops.

// IncDuplicate records one redelivery filtered by processed_events on the
// authoritative Tier-3 counter. The Tier-1 platform_duplicate_messages_total
// is recorded by platform-events' inbox on the same duplicate.
func IncDuplicate(_ context.Context, consumer, _ string) {
	if ProcessedEventsDuplicatesTotal != nil {
		ProcessedEventsDuplicatesTotal.WithLabelValues(consumer).Inc()
	}
}

// IncConsumedEventRejected records one permanent reject before DLQ forwarding.
// reason must be one of the sqspipeline DLQ reason constants.
func IncConsumedEventRejected(eventType, reason string) {
	if ConsumedEventRejected != nil {
		ConsumedEventRejected.WithLabelValues(eventLabel(eventType), reason).Inc()
	}
}

// IncNotificationWritten records one notification row inserted.
func IncNotificationWritten(typeCode, urgency string) {
	if NotificationsWrittenTotal != nil {
		NotificationsWrittenTotal.WithLabelValues(typeCode, urgency).Inc()
	}
}

// IncDeliveryWritten records one delivery row inserted.
func IncDeliveryWritten(channel, status string) {
	if DeliveriesWrittenTotal != nil {
		DeliveriesWrittenTotal.WithLabelValues(channel, status).Inc()
	}
}

// IncCollapse records one event collapsed into an existing unread row.
func IncCollapse(typeCode string) {
	if CollapseTotal != nil {
		CollapseTotal.WithLabelValues(typeCode).Inc()
	}
}

// IncTenantGate records one event blocked by TENANT-GATE-1.
func IncTenantGate(typeCode string) {
	if TenantGateTotal != nil {
		TenantGateTotal.WithLabelValues(typeCode).Inc()
	}
}

// IncUserGate records one event blocked by USER-GATE-1.
func IncUserGate(typeCode string) {
	if UserGateTotal != nil {
		UserGateTotal.WithLabelValues(typeCode).Inc()
	}
}

// IncCacheError records one failed Valkey operation (not a miss).
func IncCacheError(op string) {
	if CacheErrors != nil {
		CacheErrors.WithLabelValues(op).Inc()
	}
}

// ObserveDependencyCall records one outbound peer call's duration on the
// Tier-3 histogram. Nil-safe.
func ObserveDependencyCall(targetService, endpoint string, seconds float64) {
	if DependencyCallDurationSeconds != nil {
		DependencyCallDurationSeconds.WithLabelValues(targetService, endpoint).Observe(seconds)
	}
}

// IncRecipientUnresolved increments RecipientUnresolvedTotal.
func IncRecipientUnresolved(typeCode, reason string) {
	if RecipientUnresolvedTotal != nil {
		RecipientUnresolvedTotal.WithLabelValues(typeCode, reason).Inc()
	}
}

// IncHoldCreated increments HoldCreatedTotal.
func IncHoldCreated(typeCode string) {
	if HoldCreatedTotal != nil {
		HoldCreatedTotal.WithLabelValues(typeCode).Inc()
	}
}

// IncOutboxRelayPublished increments OutboxRelayPublishedTotal.
func IncOutboxRelayPublished(eventType, topic string) {
	if OutboxRelayPublishedTotal != nil {
		OutboxRelayPublishedTotal.WithLabelValues(eventType, topic).Inc()
	}
}

// ObserveOutboxRelayLag records one outbox relay duration.
func ObserveOutboxRelayLag(seconds float64) {
	if OutboxRelayLagSeconds != nil {
		OutboxRelayLagSeconds.WithLabelValues().Observe(seconds)
	}
}

// IncConsumerStall increments ConsumerStallTotal.
func IncConsumerStall(queue string) {
	if ConsumerStallTotal != nil {
		ConsumerStallTotal.WithLabelValues(queue).Inc()
	}
}

// eventLabel bounds an event_type label value: "unknown" when empty,
// "__oversized__" past 128 bytes.
func eventLabel(eventType string) string {
	switch {
	case eventType == "":
		return "unknown"
	case len(eventType) > 128:
		return "__oversized__"
	default:
		return eventType
	}
}
