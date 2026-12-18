package eventbus

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNoopCodec_Decode exercises the Decode method (required so NoopCodec
// satisfies platform-events' events.Codec interface for events.WithCodec).
func TestNoopCodec_Decode_PassesThrough(t *testing.T) {
	t.Parallel()
	payload := json.RawMessage(`{"key":"value"}`)
	got, err := NoopCodec{}.Decode(context.Background(), "any-schema-id", payload)
	require.NoError(t, err)
	assert.Equal(t, payload, got)
}

func TestNoopCodec_Decode_EmptyPayload(t *testing.T) {
	t.Parallel()
	got, err := NoopCodec{}.Decode(context.Background(), "", json.RawMessage{})
	require.NoError(t, err)
	assert.Equal(t, json.RawMessage{}, got)
}
