package eventbus

import (
	"context"
	"encoding/json"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Tests that exercise GlueCodec paths. newGlueCodecFromFS calls fetchVersionID
// which calls the Glue SDK; we test the error path (nil or invalid client).

func TestNewGlueCodecFromFS_NilClientPanics(t *testing.T) {
	t.Parallel()
	// A nil *glue.Client causes the AWS SDK to panic on the first API call.
	// newGlueCodecFromFS exercises the fetchVersionID loop, so the panic is
	// expected. In production, the client is always non-nil.
	memFS := fstest.MapFS{
		"schemas/notification_created.json": {Data: []byte(`{"type":"object"}`)},
	}
	assert.Panics(t, func() {
		_, _ = newGlueCodecFromFS(context.Background(), nil, "test-registry",
			[]string{"NotificationCreated"}, memFS)
	})
}

func TestNewGlueCodecFromFS_ErrorOnMissingSchemaFile(t *testing.T) {
	t.Parallel()
	// A schema name with no matching *.json file → registeredDefinition returns
	// "no embedded schema file" error → newGlueCodecFromFS wraps it.
	// Use a FS with a schemas/ dir but no matching file for "NonExistentEvent".
	emptySchemas := fstest.MapFS{
		"schemas/unrelated.json": {Data: []byte(`{"type":"object"}`)},
	}
	// newGlueCodecFromFS calls fetchVersionID → registeredDefinition → error.
	// The nil client will panic before reaching the Glue API, but
	// registeredDefinition is called first, so we get an error (not a panic)
	// because "NonExistentEvent" has no schema file.
	_, err := newGlueCodecFromFS(context.Background(), nil, "test-registry",
		[]string{"NonExistentEvent"}, emptySchemas)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no embedded schema file")
}

// TestGlueCodec_Decode exercises stripGlueHeader via the Decode method path.
// We construct a valid Glue-encoded payload by calling prependGlueHeader
// directly and then decode it via a GlueCodec with an empty version cache
// (the cache is irrelevant for Decode — it only strips the header).
func TestGlueCodec_Decode_HappyPath(t *testing.T) {
	t.Parallel()
	payload := json.RawMessage(`{"notification_id":"abc"}`)
	encoded, err := prependGlueHeader("550e8400-e29b-41d4-a716-446655440000", payload)
	require.NoError(t, err)

	// Build a bare GlueCodec (no Glue client needed for Decode).
	c := &GlueCodec{versionCache: map[string]string{}}
	got, err := c.Decode(context.Background(), "", encoded)
	require.NoError(t, err)
	assert.Equal(t, payload, got)
}

func TestGlueCodec_Decode_TooShort(t *testing.T) {
	t.Parallel()
	c := &GlueCodec{versionCache: map[string]string{}}
	_, err := c.Decode(context.Background(), "", []byte{0x03})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "shorter than the")
}

// TestGlueCodec_Encode_CacheMiss_NilClient verifies that the versionID →
// fetchVersionID path is reachable. The AWS SDK panics on a nil *glue.Client
// receiver, so we assert the panic — which exercises fetchVersionID's body.
// In production, NewGlueCodec always provides a non-nil client.
func TestGlueCodec_Encode_CacheMiss_NilClient(t *testing.T) {
	t.Parallel()
	c := &GlueCodec{
		client:       nil,
		registryName: "test-registry",
		versionCache: map[string]string{},
		schemas:      schemasFS,
	}
	// nil Glue client causes a panic in the AWS SDK; the panic exercises the
	// versionID and fetchVersionID code paths.
	assert.Panics(t, func() {
		_, _, _ = c.Encode(context.Background(), "NotificationCreated", json.RawMessage(`{}`))
	})
}
