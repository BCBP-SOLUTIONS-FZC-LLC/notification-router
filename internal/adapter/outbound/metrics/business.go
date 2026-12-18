package metrics

import (
	"context"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// Tier-3 service-specific counters — authoritative for alerting and SLOs
// until the corresponding PlatformRegistry entries reach StatusCanonical.

var (
	// duplicatesTotal counts redelivered SQS messages skipped by the
	// processed_events inbox (DEDUP-1). Superseded by
	// platform_duplicate_messages_total once ratified.
	duplicatesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "notification_router_processed_events_duplicates_total",
		Help: "Total redelivered SQS messages skipped by the processed_events inbox.",
	}, []string{"consumer", "event_type"})

	// UnknownEventAcknowledged counts event types with no wired handler.
	// A sustained non-zero rate indicates a new event type in a producer
	// that this service hasn't registered a handler for yet.
	UnknownEventAcknowledged = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "notification_router_unknown_event_acknowledged_total",
		Help: "Total events silently acked because no handler is registered for their type.",
	}, []string{"event_type"})

	// notificationsWritten counts successful inbox rows written (one per
	// recipient per event). Collapsed rows do not increment this counter.
	notificationsWritten = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "notification_router_notifications_written_total",
		Help: "Total notification rows inserted into the notifications table.",
	}, []string{"type_code", "urgency"})

	// deliveriesWritten counts delivery rows written (one per channel per
	// recipient per event).
	deliveriesWritten = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "notification_router_deliveries_written_total",
		Help: "Total delivery rows inserted into the notification_deliveries table.",
	}, []string{"channel", "status"})

	// collapseTotal counts events whose notification was merged into an
	// existing unread row (COLLAPSE-1) rather than creating a new one.
	collapseTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "notification_router_collapse_total",
		Help: "Total events collapsed into an existing unread notification.",
	}, []string{"type_code"})

	// tenantGateTotal counts events blocked by TENANT-GATE-1.
	tenantGateTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "notification_router_tenant_gate_total",
		Help: "Total events blocked by TENANT-GATE-1 (suspended/trial_expired tenant).",
	}, []string{"type_code"})

	// userGateTotal counts events where all recipients were filtered by
	// USER-GATE-1 (no active users remain after filtering).
	userGateTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "notification_router_user_gate_total",
		Help: "Total events blocked by USER-GATE-1 (no active recipients).",
	}, []string{"type_code"})

	// cacheErrors counts failed cache operations (not misses).
	cacheErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "notification_router_cache_errors_total",
		Help: "Total failed Valkey cache operations (excludes misses).",
	}, []string{"operation"})
)

// IncDuplicate increments the duplicate counter for the given consumer and
// event type. Called by consumer/dedup.go when domain.ErrDedup is returned
// by the service.
func IncDuplicate(_ context.Context, consumer, eventType string) {
	duplicatesTotal.WithLabelValues(consumer, eventType).Inc()
}

// IncNotificationWritten increments the notifications written counter.
func IncNotificationWritten(typeCode, urgency string) {
	notificationsWritten.WithLabelValues(typeCode, urgency).Inc()
}

// IncDeliveryWritten increments the deliveries written counter.
func IncDeliveryWritten(channel, status string) {
	deliveriesWritten.WithLabelValues(channel, status).Inc()
}

// IncCollapse increments the collapse counter for the given type code.
func IncCollapse(typeCode string) {
	collapseTotal.WithLabelValues(typeCode).Inc()
}

// IncTenantGate increments the tenant-gate counter.
func IncTenantGate(typeCode string) {
	tenantGateTotal.WithLabelValues(typeCode).Inc()
}

// IncUserGate increments the user-gate counter.
func IncUserGate(typeCode string) {
	userGateTotal.WithLabelValues(typeCode).Inc()
}

// IncCacheError increments the cache error counter for the given operation.
func IncCacheError(op string) {
	cacheErrors.WithLabelValues(op).Inc()
}
