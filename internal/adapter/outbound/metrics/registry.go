package metrics

// RegistryStatus is this service's local mirror of a metric's status in the
// Platform Observability Registry — the Enterprise Platform Observability
// Standard's governance body for every platform_* and domain-shared metric
// name and label vocabulary.
type RegistryStatus string

const (
	// StatusCanonical marks a metric already ratified by the registry.
	StatusCanonical RegistryStatus = "canonical"

	// StatusProposed marks a metric submitted for ratification but not yet
	// approved. Per rule 12, a Proposed metric MUST be shadow-emitted only —
	// no alert, dashboard, recording rule, SLO, or HPA may treat it as
	// authoritative until its status flips to Canonical.
	StatusProposed RegistryStatus = "proposed"
)

// RegistryEntry documents one platform_*/domain-shared metric this service
// emits or proposes, carrying the full ratification packet (semantic
// definition, label vocabulary, cardinality justification, aggregation
// expectations) the standard's Registry Ratification Requirement calls for.
type RegistryEntry struct {
	Name               string
	Tier               string
	Status             RegistryStatus
	SemanticDefinition string
	RequiredLabels     []string
	ApprovedLabels     []string
	LabelValues        map[string][]string
	Cardinality        string
	AggregationNotes   string
	SupersedesTier3    []string
}

// PlatformRegistry lists every platform_*/domain-shared metric this service
// writes. Their names, help texts, label sets, and buckets are owned by the
// central Platform Observability Registry and built from it with
// gincommon.NewShared*Vec (business.go registerShared). Proposed entries are
// not yet wired into this repo's alerts, recording rules, SLOs, or HPA
// references; their Tier-3 counterparts stay authoritative until real
// observability governance approves them. Flip an entry's Status to
// StatusCanonical only once the central registry does.
//
// platform_messages_{received,processed,failed}_total and the outbox / SQS /
// SNS platform_* metrics are written by platform-events, not by this service,
// and are not listed here.
var PlatformRegistry = []RegistryEntry{
	{
		Name:               "platform_dependency_request_seconds",
		Tier:               "platform",
		Status:             StatusProposed,
		SemanticDefinition: "Client-observed wall time of one call to an external dependency, by outcome. This service records its synchronous REST calls to peer services; platform-events records SNS/SQS/codec calls on the same collector. The _count series counts calls.",
		RequiredLabels:     []string{"domain", "service", "environment"},
		ApprovedLabels:     []string{"dependency", "operation", "outcome"},
		LabelValues: map[string][]string{
			"dependency": {"iam_org_membership", "iam_user_profile", "billing", "tender"},
			"operation":  {"get_tenant_status", "get_role_roster", "get_dept_roster", "get_all_members", "get_user_tenants", "get_notification_context", "get_billing_contact", "get_tender_context"},
			"outcome":    {"success", "error"},
		},
		Cardinality:      "Bounded — 4 peers × handful of endpoints × 2 outcomes; no request/session/tenant identifier is ever a label value.",
		AggregationNotes: "Error ratio per dependency: sum by (domain, service, environment, dependency) (rate(platform_dependency_request_seconds_count{outcome=\"error\"}[w])) / sum by (domain, service, environment, dependency) (rate(platform_dependency_request_seconds_count[w])).",
		SupersedesTier3:  []string{"notification_router_dependency_call_duration_seconds", "notification_router_dependency_call_failures_total"},
	},
	{
		Name:               "platform_duplicate_messages_total",
		Tier:               "platform",
		Status:             StatusProposed,
		SemanticDefinition: "A redelivered message acknowledged without running its handler because the consumer's dedup ledger (processed_events) had already recorded its event ID.",
		RequiredLabels:     []string{"domain", "service", "environment"},
		ApprovedLabels:     []string{"queue", "event_type"},
		LabelValues: map[string][]string{
			"queue":      {"auth-notification-q", "membership-notification-q", "tenant-notification-q", "user-notification-q", "delegation-notification-q", "wf-workflow-notification-q", "tender-notification-q", "billing-notification-q", "llm-notification-q", "unknown"},
			"event_type": {"the consumed envelope type (bounded by the event catalogue)"},
		},
		Cardinality:      "Bounded — 9 queues × the handled event catalogue; no message/event identifier is ever a label value.",
		AggregationNotes: "Platform-wide redelivery-rate board: sum by (domain, service, environment) (rate(platform_duplicate_messages_total[w])).",
		SupersedesTier3:  []string{"notification_router_processed_events_duplicates_total"},
	},
	{
		Name:               "platform_dlq_messages_total",
		Tier:               "platform",
		Status:             StatusCanonical,
		SemanticDefinition: "A message moved to dead-letter storage.",
		RequiredLabels:     []string{"domain", "service", "environment"},
		ApprovedLabels:     []string{"operation", "event_type", "reason"},
		LabelValues: map[string][]string{
			"operation":  {"consume"},
			"event_type": {"the consumed envelope type"},
			"reason":     {"schema_invalid", "tenant_gate", "user_gate"},
		},
		Cardinality:      "Bounded — 1 operation × the handled event catalogue × 3 reasons.",
		AggregationNotes: "Dead-letter inflow: sum by (domain, service, environment, operation, reason) (increase(platform_dlq_messages_total[15m])). Any sustained non-zero rate needs attention.",
	},
}
