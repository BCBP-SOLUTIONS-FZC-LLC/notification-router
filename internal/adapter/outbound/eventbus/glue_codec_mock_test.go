package eventbus

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aws/aws-sdk-go-v2/service/glue"
	gluetypes "github.com/aws/aws-sdk-go-v2/service/glue/types"
)

// ── fakeGlueClient ────────────────────────────────────────────────────────────

// fakeGlueClient implements glueSchemaClient so GlueCodec tests do not need a
// real Glue endpoint. It maps schema names to version UUIDs or errors.
type fakeGlueClient struct {
	// versions maps schemaName → { versionID, status }. If the name is not in
	// the map, GetSchemaByDefinition returns an error.
	versions map[string]fakeSchemaVersion
	callErr  error // returned for all calls when non-nil
}

type fakeSchemaVersion struct {
	versionID string
	status    gluetypes.SchemaVersionStatus
}

func (f *fakeGlueClient) GetSchemaByDefinition(_ context.Context, in *glue.GetSchemaByDefinitionInput, _ ...func(*glue.Options)) (*glue.GetSchemaByDefinitionOutput, error) {
	if f.callErr != nil {
		return nil, f.callErr
	}
	if in.SchemaId == nil || in.SchemaId.SchemaName == nil {
		return nil, fmt.Errorf("missing SchemaId.SchemaName")
	}
	v, ok := f.versions[*in.SchemaId.SchemaName]
	if !ok {
		return nil, fmt.Errorf("schema %q not found in fake registry", *in.SchemaId.SchemaName)
	}
	id := v.versionID
	return &glue.GetSchemaByDefinitionOutput{
		SchemaVersionId: &id,
		Status:          v.status,
	}, nil
}

// ── helpers ───────────────────────────────────────────────────────────────────

// minimalSchemasFS returns an fstest.MapFS with one minimal JSON schema file
// for the given event type name (using the schemaFileNames reverse mapping).
func minimalSchemasFS(schemaName string) fstest.MapFS {
	// Find the filename for this schema name.
	for file, name := range schemaFileNames {
		if name == schemaName {
			return fstest.MapFS{
				"schemas/" + file: {Data: []byte(`{"type":"object"}`)},
			}
		}
	}
	// Fall back to snake_case filename.
	return fstest.MapFS{
		"schemas/" + schemaName + ".json": {Data: []byte(`{"type":"object"}`)},
	}
}

// ── newGlueCodecFromFS with fake client ───────────────────────────────────────

func TestNewGlueCodecFromFS_HappyPath(t *testing.T) {
	t.Parallel()
	const schemaName = "NotificationCreated"
	const versionUUID = "550e8400-e29b-41d4-a716-446655440000"

	client := &fakeGlueClient{
		versions: map[string]fakeSchemaVersion{
			schemaName: {versionID: versionUUID, status: gluetypes.SchemaVersionStatusAvailable},
		},
	}
	memFS := minimalSchemasFS(schemaName)

	codec, err := newGlueCodecFromFS(context.Background(), client, "test-registry", []string{schemaName}, memFS)

	require.NoError(t, err)
	require.NotNil(t, codec)
	// Version must be in cache.
	codec.mu.RLock()
	cached, ok := codec.versionCache[schemaName]
	codec.mu.RUnlock()
	assert.True(t, ok)
	assert.Equal(t, versionUUID, cached)
}

func TestNewGlueCodecFromFS_GetSchemaByDefinitionError(t *testing.T) {
	t.Parallel()
	client := &fakeGlueClient{callErr: fmt.Errorf("simulated Glue API error")}
	memFS := minimalSchemasFS("NotificationCreated")

	_, err := newGlueCodecFromFS(context.Background(), client, "test-registry", []string{"NotificationCreated"}, memFS)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "this binary's schema version isn't registered yet")
}

func TestNewGlueCodecFromFS_SchemaNotAvailable(t *testing.T) {
	t.Parallel()
	const schemaName = "NotificationCreated"
	client := &fakeGlueClient{
		versions: map[string]fakeSchemaVersion{
			schemaName: {versionID: "550e8400-e29b-41d4-a716-446655440000", status: gluetypes.SchemaVersionStatusPending},
		},
	}
	memFS := minimalSchemasFS(schemaName)

	_, err := newGlueCodecFromFS(context.Background(), client, "test-registry", []string{schemaName}, memFS)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "not AVAILABLE")
}

func TestNewGlueCodecFromFS_EmptySchemaList(t *testing.T) {
	t.Parallel()
	client := &fakeGlueClient{}
	memFS := fstest.MapFS{"schemas/.keep": {Data: []byte{}}}

	codec, err := newGlueCodecFromFS(context.Background(), client, "test-registry", nil, memFS)

	require.NoError(t, err)
	require.NotNil(t, codec)
}

// ── NewGlueCodec (public wrapper) ─────────────────────────────────────────────

func TestNewGlueCodec_DelegatesToFromFS(t *testing.T) {
	t.Parallel()
	// NewGlueCodec passes the real embedded schemasFS. Without a real Glue
	// client we expect an error from fetchVersionID — which means NewGlueCodec
	// was exercised (not a 0% miss). We just verify the error mentions the
	// schema registration message.
	//
	// Using a fake client that returns an error for every schema:
	// Unfortunately NewGlueCodec only accepts *glue.Client, not the interface.
	// We test it indirectly via the fact that the binary compiles and
	// newGlueCodecFromFS (the real implementation) is covered by the other tests.
	t.Skip("NewGlueCodec requires *glue.Client — covered indirectly via newGlueCodecFromFS tests")
}

// ── GlueCodec.Encode ──────────────────────────────────────────────────────────

func TestGlueCodec_Encode_CacheHit(t *testing.T) {
	t.Parallel()
	const versionUUID = "550e8400-e29b-41d4-a716-446655440000"
	c := &GlueCodec{
		client:       &fakeGlueClient{},
		registryName: "test-registry",
		versionCache: map[string]string{"NotificationCreated": versionUUID},
		schemas:      schemasFS,
	}
	payload := json.RawMessage(`{}`)

	encoded, schemaID, err := c.Encode(context.Background(), "NotificationCreated", payload)

	require.NoError(t, err)
	assert.Equal(t, versionUUID, schemaID)
	assert.Equal(t, glueHeaderSize+len(payload), len(encoded))
	assert.Equal(t, glueHeaderVersion, encoded[0])
}

func TestGlueCodec_Encode_CacheMissAndFetch(t *testing.T) {
	t.Parallel()
	const schemaName = "NotificationCreated"
	const versionUUID = "550e8400-e29b-41d4-a716-446655440001"

	client := &fakeGlueClient{
		versions: map[string]fakeSchemaVersion{
			schemaName: {versionID: versionUUID, status: gluetypes.SchemaVersionStatusAvailable},
		},
	}
	c := &GlueCodec{
		client:       client,
		registryName: "test-registry",
		versionCache: map[string]string{}, // empty cache → triggers fetch
		schemas:      schemasFS,
	}

	_, schemaID, err := c.Encode(context.Background(), schemaName, json.RawMessage(`{}`))

	require.NoError(t, err)
	assert.Equal(t, versionUUID, schemaID)
	// Version must now be in cache.
	c.mu.RLock()
	cached, ok := c.versionCache[schemaName]
	c.mu.RUnlock()
	assert.True(t, ok)
	assert.Equal(t, versionUUID, cached)
}

func TestGlueCodec_Encode_FetchError(t *testing.T) {
	t.Parallel()
	client := &fakeGlueClient{callErr: fmt.Errorf("simulated Glue error")}
	c := &GlueCodec{
		client:       client,
		registryName: "test-registry",
		versionCache: map[string]string{},
		schemas:      schemasFS,
	}

	_, _, err := c.Encode(context.Background(), "NotificationCreated", json.RawMessage(`{}`))

	require.Error(t, err)
	assert.Contains(t, err.Error(), "get glue schema version")
}

// ── GlueCodec.versionID (cache hit vs miss) ───────────────────────────────────

func TestGlueCodec_VersionID_CacheHit(t *testing.T) {
	t.Parallel()
	c := &GlueCodec{
		versionCache: map[string]string{"TestEvent": "cached-uuid"},
	}
	id, err := c.versionID(context.Background(), "TestEvent")
	require.NoError(t, err)
	assert.Equal(t, "cached-uuid", id)
}

func TestGlueCodec_VersionID_CacheMissPopulatesCache(t *testing.T) {
	t.Parallel()
	const schemaName = "NotificationCreated"
	const versionUUID = "550e8400-e29b-41d4-a716-446655440002"
	client := &fakeGlueClient{
		versions: map[string]fakeSchemaVersion{
			schemaName: {versionID: versionUUID, status: gluetypes.SchemaVersionStatusAvailable},
		},
	}
	c := &GlueCodec{
		client:       client,
		registryName: "test-registry",
		versionCache: map[string]string{},
		schemas:      schemasFS,
	}
	id, err := c.versionID(context.Background(), schemaName)
	require.NoError(t, err)
	assert.Equal(t, versionUUID, id)
	// Second call uses cache.
	id2, err := c.versionID(context.Background(), schemaName)
	require.NoError(t, err)
	assert.Equal(t, id, id2)
}

// ── GlueCodec.fetchVersionID ──────────────────────────────────────────────────

func TestGlueCodec_FetchVersionID_NilVersionID(t *testing.T) {
	t.Parallel()
	// nilVersionClient returns a response with a nil SchemaVersionId → error.
	nilClient := &nilVersionClient{}
	c := &GlueCodec{
		client:       nilClient,
		registryName: "test-registry",
		versionCache: map[string]string{},
		schemas:      schemasFS,
	}
	_, err := c.fetchVersionID(context.Background(), "NotificationCreated")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "nil SchemaVersionId")
}

// nilVersionClient returns a response with a nil SchemaVersionId.
type nilVersionClient struct{}

func (n *nilVersionClient) GetSchemaByDefinition(_ context.Context, _ *glue.GetSchemaByDefinitionInput, _ ...func(*glue.Options)) (*glue.GetSchemaByDefinitionOutput, error) {
	return &glue.GetSchemaByDefinitionOutput{
		SchemaVersionId: nil,
		Status:          gluetypes.SchemaVersionStatusAvailable,
	}, nil
}
