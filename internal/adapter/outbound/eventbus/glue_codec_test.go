package eventbus

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io/fs"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ── stripGlueHeader ───────────────────────────────────────────────────────────

func TestStripGlueHeader_HappyPath(t *testing.T) {
	t.Parallel()
	payload := []byte(`{"key":"value"}`)
	encoded := make([]byte, glueHeaderSize+len(payload))
	encoded[0] = glueHeaderVersion
	encoded[1] = glueNoCompression
	copy(encoded[glueHeaderSize:], payload)

	got, err := stripGlueHeader(encoded)
	require.NoError(t, err)
	assert.Equal(t, json.RawMessage(payload), got)
}

func TestStripGlueHeader_TooShort(t *testing.T) {
	t.Parallel()
	_, err := stripGlueHeader([]byte{0x03, 0x00}) // only 2 bytes, need 18
	require.Error(t, err)
	assert.Contains(t, err.Error(), "shorter than the")
}

func TestStripGlueHeader_WrongVersion(t *testing.T) {
	t.Parallel()
	encoded := make([]byte, glueHeaderSize+5)
	encoded[0] = 0xFF // wrong version
	_, err := stripGlueHeader(encoded)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unexpected header version")
}

// ── asciiEscape ───────────────────────────────────────────────────────────────

func TestAsciiEscape_ASCIIOnly(t *testing.T) {
	t.Parallel()
	input := `{"hello":"world"}`
	assert.Equal(t, input, asciiEscape([]byte(input)))
}

func TestAsciiEscape_NonASCIIEscaped(t *testing.T) {
	t.Parallel()
	// U+00E9 (é) must become the literal é escape sequence, matching
	// Python's json.dumps(ensure_ascii=True) behaviour.
	got := asciiEscape([]byte("caf\xc3\xa9")) // UTF-8 encoding of 'café'
	assert.Equal(t, "caf\\u00e9", got)
}

func TestAsciiEscape_SurrogatePairAboveU10000(t *testing.T) {
	t.Parallel()
	// U+1F600 (😀) → surrogate pair 😀
	got := asciiEscape([]byte("😀"))
	assert.Contains(t, got, `\ud83d`)
	assert.Contains(t, got, `\ude00`)
}

func TestAsciiEscape_Empty(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "", asciiEscape([]byte{}))
}

// ── prependGlueHeader ─────────────────────────────────────────────────────────

func TestPrependGlueHeader_HappyPath(t *testing.T) {
	t.Parallel()
	uuid := "550e8400-e29b-41d4-a716-446655440000"
	payload := []byte(`{}`)

	out, err := prependGlueHeader(uuid, payload)
	require.NoError(t, err)
	assert.Equal(t, glueHeaderSize+len(payload), len(out))
	assert.Equal(t, glueHeaderVersion, out[0])
	assert.Equal(t, glueNoCompression, out[1])
	assert.Equal(t, payload, out[glueHeaderSize:])
}

func TestPrependGlueHeader_InvalidUUID(t *testing.T) {
	t.Parallel()
	_, err := prependGlueHeader("not-a-uuid", []byte(`{}`))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "parse schema version UUID")
}

// ── allSchemaNamesFromFS ──────────────────────────────────────────────────────

func TestAllSchemaNamesFromFS_ReturnsNamesForJsonFiles(t *testing.T) {
	t.Parallel()
	memFS := fstest.MapFS{
		"schemas/notification_created.json":     {Data: []byte(`{}`)},
		"schemas/email_delivery_requested.json": {Data: []byte(`{}`)},
		"schemas/not_a_json.txt":                {Data: []byte(`ignored`)},
	}
	names, err := allSchemaNamesFromFS(memFS)
	require.NoError(t, err)
	// notification_created.json → "NotificationCreated" (via schemaFileNames map)
	// email_delivery_requested.json → "EmailDeliveryRequested"
	assert.Contains(t, names, "NotificationCreated")
	assert.Contains(t, names, "EmailDeliveryRequested")
	assert.NotContains(t, names, "not_a_json.txt")
}

func TestAllSchemaNamesFromFS_ReadDirError(t *testing.T) {
	t.Parallel()
	// Empty FS with no "schemas" directory — allSchemaNamesFromFS propagates the
	// error from fs.ReadDir so callers can decide how to handle it. The soft-fail
	// (nilerr) lives in newValidatingCodecFromFS, not here.
	emptyFS := fstest.MapFS{}
	names, err := allSchemaNamesFromFS(emptyFS)
	assert.Nil(t, names)
	assert.Error(t, err, "ReadDir on a missing directory must return an error")
}

// ── eventTypeFromSchemaFile ───────────────────────────────────────────────────

func TestEventTypeFromSchemaFile_KnownFileName(t *testing.T) {
	t.Parallel()
	for file, want := range schemaFileNames {
		assert.Equal(t, want, eventTypeFromSchemaFile(file), "file: %s", file)
	}
}

func TestEventTypeFromSchemaFile_UnknownFileName(t *testing.T) {
	t.Parallel()
	got := eventTypeFromSchemaFile("some_unknown_event.json")
	// Falls back to stem without extension
	assert.Equal(t, "some_unknown_event", got)
}

// ── registeredDefinition ─────────────────────────────────────────────────────

func TestRegisteredDefinition_KnownSchemaReturnsCompactASCII(t *testing.T) {
	t.Parallel()
	// Use the real embedded schemasFS.
	for file, name := range schemaFileNames {
		name, file := name, file
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			def, err := registeredDefinition(schemasFS, name)
			require.NoError(t, err, "file=%s", file)
			assert.True(t, len(def) > 0)
			// Must be valid JSON
			var v any
			require.NoError(t, json.Unmarshal([]byte(def), &v))
			// Must be compact (no leading/trailing spaces)
			var buf bytes.Buffer
			require.NoError(t, json.Compact(&buf, []byte(def)))
			assert.Equal(t, def, buf.String(), "must be compact JSON")
		})
	}
}

func TestRegisteredDefinition_UnknownSchemaReturnsError(t *testing.T) {
	t.Parallel()
	_, err := registeredDefinition(schemasFS, "NonExistentSchema")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "no embedded schema file")
}

func TestRegisteredDefinition_ReadFileError(t *testing.T) {
	t.Parallel()
	// FS where ReadDir works but ReadFile fails for the target file.
	badFS := badReadFileFS{
		name: "notification_created.json",
		inner: fstest.MapFS{
			"schemas/notification_created.json": {Data: []byte(`{"$schema":""}`)},
		},
	}
	_, err := registeredDefinition(badFS, "NotificationCreated")
	require.Error(t, err)
}

// badReadFileFS wraps an fs.FS and returns an error on ReadFile for one file.
type badReadFileFS struct {
	name  string
	inner fs.FS
}

func (b badReadFileFS) Open(name string) (fs.File, error) { return b.inner.Open(name) }
func (b badReadFileFS) ReadDir(name string) ([]fs.DirEntry, error) {
	type dirReaderFS interface {
		ReadDir(string) ([]fs.DirEntry, error)
	}
	if dr, ok := b.inner.(dirReaderFS); ok {
		return dr.ReadDir(name)
	}
	return nil, fmt.Errorf("ReadDir not supported")
}
func (b badReadFileFS) ReadFile(name string) ([]byte, error) {
	if name == "schemas/"+b.name {
		return nil, fmt.Errorf("simulated read error")
	}
	type fileReaderFS interface{ ReadFile(string) ([]byte, error) }
	if fr, ok := b.inner.(fileReaderFS); ok {
		return fr.ReadFile(name)
	}
	return nil, fmt.Errorf("ReadFile not supported")
}

// ── AllSchemaNames ────────────────────────────────────────────────────────────

func TestAllSchemaNames_ReturnsOnlyProducedEvents(t *testing.T) {
	t.Parallel()
	names, err := AllSchemaNames()
	require.NoError(t, err)
	assert.NotEmpty(t, names)
	// All returned names must be produced events.
	for _, n := range names {
		assert.Contains(t,
			[]string{
				"NotificationCreated", "NotificationRead",
				"EmailDeliveryRequested", "PushDeliveryRequested",
				"SlackDeliveryRequested", "TeamsDeliveryRequested",
				"NotificationDeliveryFailed",
			},
			n,
			"AllSchemaNames returned an unexpected name: %s", n,
		)
	}
}
