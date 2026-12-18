// Package eventbus implements the outbound event publishing adapters: the
// transactional outbox Publisher, two-topic RoutingPublisher, and the Glue
// Schema Registry codec used at SNS-publish time.
package eventbus

import (
	"context"
	"encoding/json"
)

// Codec is the outbox-enqueue-stage codec interface. It is intentionally
// encode-only: the Publisher calls Encode for schema validation before
// inserting into outbox_events; inbound decoding (Glue header stripping)
// is handled by events.GlueDecodeCodec{} from platform-events directly.
// Mirrors iam-org-membership's local eventbus.Codec.
//
// Encode returns (encodedBytes, schemaVersionID, error). A ValidatingCodec
// wrapping a NoopCodec returns the payload unchanged (schema-only
// validation). A GlueCodec prepends the 18-byte Glue wire-format header
// (SNS-publish stage only — the outbox always stores plain JSON).
type Codec interface {
	Encode(ctx context.Context, schemaName string, payload json.RawMessage) ([]byte, string, error)
}

// NoopCodec passes payloads through without modification. The composition
// root wires this as the inner codec of ValidatingCodec at the outbox-
// enqueue stage so outbox_events always stores plain, human-readable JSON
// regardless of the SNS-side Glue codec.
type NoopCodec struct{}

var _ Codec = NoopCodec{}

func (NoopCodec) Encode(_ context.Context, _ string, payload json.RawMessage) ([]byte, string, error) {
	return payload, "", nil
}

// Decode passes encoded through unchanged. This satisfies platform-events'
// events.Codec interface so NoopCodec can be passed to events.WithCodec at
// the SNS-publish stage (dev/test when no Glue registry is configured).
func (NoopCodec) Decode(_ context.Context, _ string, encoded []byte) (json.RawMessage, error) {
	return encoded, nil
}
