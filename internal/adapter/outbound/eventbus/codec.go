// Package eventbus implements the outbound event publishing adapters: the
// transactional outbox Publisher, two-topic RoutingPublisher, and the Glue
// Schema Registry codec used at SNS-publish time.
package eventbus

import (
	"context"
	"encoding/json"
)

// Codec validates and/or encodes an event payload before it enters the
// outbox or is published to SNS. The interface matches platform-events'
// events.Codec so concrete implementations (ValidatingCodec, GlueCodec)
// can be used interchangeably at different pipeline stages.
//
// Encode returns (encodedBytes, schemaVersionID, error). At the outbox-
// enqueue stage, a ValidatingCodec wrapping a NoopCodec returns the
// original payload unchanged (schema-only validation). At the SNS-publish
// stage, a GlueCodec prepends the 18-byte Glue wire-format header.
type Codec interface {
	Encode(ctx context.Context, schemaName string, payload json.RawMessage) ([]byte, string, error)
	Decode(ctx context.Context, schemaID string, encoded []byte) (json.RawMessage, error)
}

// NoopCodec passes payloads through without modification. Used when
// wrapping a ValidatingCodec at the outbox-enqueue stage so outbox_events
// always stores plain, human-readable JSON.
type NoopCodec struct{}

var _ Codec = NoopCodec{}

func (NoopCodec) Encode(_ context.Context, _ string, payload json.RawMessage) ([]byte, string, error) {
	return payload, "", nil
}
func (NoopCodec) Decode(_ context.Context, _ string, encoded []byte) (json.RawMessage, error) {
	return encoded, nil
}
