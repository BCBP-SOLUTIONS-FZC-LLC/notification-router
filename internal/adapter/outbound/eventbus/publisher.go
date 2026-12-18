package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/outbox"
)

// Publisher implements port.EventPublisher. It JSON-marshals the event
// payload, validates it via the configured Codec (schema validation only —
// no wire encoding), wraps it as plain JSON in an events.Envelope, and
// inserts it into outbox_events on the transaction attached to ctx — atomic
// with the notification and delivery writes (ATOMIC-1).
//
// Glue/wire encoding is NOT performed here. It is deferred to the SNS
// publisher (outbox runner publish path) via events.WithCodec so the outbox
// stores human-readable plain JSON for observability and replay.
type Publisher struct {
	source string
	codec  Codec
	log    port.Logger
}

// EventSource is the envelope Source every event this service produces
// carries. platform-events requires one stable Source per service; it is
// also sent as the SNS Source attribute that downstream subscription filter
// policies match on.
const EventSource = "notification-router"

// New creates a Publisher with the given source label (EventSource) and
// Codec. The Codec is used for JSON schema validation only; it must wrap a
// NoopCodec so that outbox_events always stores plain JSON.
func New(source string, codec Codec) *Publisher {
	return &Publisher{source: source, codec: codec}
}

// WithLogger injects the shared logger so enqueue diagnostics flow through
// the same sink as consumer and adapter logs. Optional — a nil logger
// skips debug/error lines (no slog.Default() fallback).
func (p *Publisher) WithLogger(log port.Logger) *Publisher {
	p.log = log
	return p
}

var _ port.EventPublisher = (*Publisher)(nil)

// Enqueue validates and writes one plain-JSON envelope into outbox_events
// on the transaction stored in ctx. Glue encoding is deferred to the outbox
// runner's SNS publisher.
func (p *Publisher) Enqueue(ctx context.Context, event domain.DomainEvent) error {
	return p.enqueue(ctx, event, "")
}

// EnqueueOrdered validates and writes one plain-JSON envelope into
// outbox_events with the given ordering key. The outbox runner publishes
// rows with the same key in insertion order, guaranteeing NotificationCreated
// is relayed before any DeliveryRequested for the same notification
// (OUTBOX-2, EVENT-2).
func (p *Publisher) EnqueueOrdered(ctx context.Context, event domain.DomainEvent, orderKey string) error {
	return p.enqueue(ctx, event, orderKey)
}

func (p *Publisher) enqueue(ctx context.Context, event domain.DomainEvent, orderKey string) error {
	raw, err := json.Marshal(event.Data)
	if err != nil {
		return fmt.Errorf("marshal event payload: %w", err)
	}
	// Schema validation only — codec must wrap NoopCodec so no wire encoding
	// occurs here. The returned bytes are discarded; we always store raw JSON.
	if _, _, err := p.codec.Encode(ctx, event.Type, raw); err != nil {
		return fmt.Errorf("validate event %s: %w", event.Type, err)
	}
	opts := []events.EnvelopeOpt{
		events.WithSchemaVersion("1"),
	}
	if event.TenantID != [16]byte{} {
		opts = append(opts, events.WithTenantID(event.TenantID.String()))
	}
	// Propagate OTel trace / span IDs from the calling request context.
	if sc := port.SpanContextFromContext(ctx); sc.TraceID != "" {
		opts = append(opts, events.WithTraceID(sc.TraceID))
		opts = append(opts, events.WithCorrelationID(sc.SpanID))
	}
	env := events.NewEnvelope(event.Type, p.source, json.RawMessage(raw), opts...)
	tx, ok := port.TxFromContext(ctx)
	if !ok {
		return errors.New("event enqueue requires an open RunInTx transaction")
	}
	var enqErr error
	if orderKey != "" {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`, "outbox-order:"+orderKey); err != nil {
			return fmt.Errorf("lock ordering key: %w", err)
		}
		enqErr = outbox.EnqueueOrdered(ctx, tx, env, orderKey)
	} else {
		enqErr = outbox.Enqueue(ctx, tx, env)
	}
	if enqErr != nil {
		if p.log != nil {
			p.log.Error("outbox.Enqueue failed", map[string]any{"type": event.Type, "error": enqErr.Error()})
		}
		return enqErr
	}
	return nil
}

// orderingLockSQL takes a transaction-scoped advisory lock on the ordering
// key so two transactions enqueuing for the same key never interleave their
// outbox inserts.
const orderingLockSQL = `SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`

func enqueueOrdered(ctx context.Context, tx pgx.Tx, env events.Envelope[json.RawMessage], key string) error {
	if _, err := tx.Exec(ctx, orderingLockSQL, "outbox-order:"+key); err != nil {
		return fmt.Errorf("lock ordering key: %w", err)
	}
	return outbox.EnqueueOrdered(ctx, tx, env, key)
}
