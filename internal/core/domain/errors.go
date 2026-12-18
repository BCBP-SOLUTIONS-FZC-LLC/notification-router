package domain

import "errors"

var (
	// ErrSchemaInvalid is returned when the inbound event payload fails Glue
	// schema validation. The event is forwarded to the DLQ and never retried.
	ErrSchemaInvalid = errors.New("schema_invalid")

	// ErrDedup is returned when processed_events already contains a claim for
	// the event id. The event is acked without further processing.
	ErrDedup = errors.New("dedup_skip")

	// ErrNoRule is returned when the notification-common catalog has no entry
	// for the event's type_code. The event is acked (not an error condition).
	ErrNoRule = errors.New("no_rule")

	// ErrTenantGate is returned when TENANT-GATE-1 blocks the event for a
	// suspended or trial_expired tenant. The event is acked.
	ErrTenantGate = errors.New("tenant_gate")

	// ErrUserGate is returned when all resolved recipients are filtered out by
	// USER-GATE-1 (no active users remain). The event is acked.
	ErrUserGate = errors.New("user_gate")

	// ErrDeferMarked is returned when a WorkflowTaskDeferred event sets the
	// notif:dedup:defer marker and no notification row should be written.
	ErrDeferMarked = errors.New("defer_marked")
)
