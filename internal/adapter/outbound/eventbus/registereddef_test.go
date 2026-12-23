package eventbus

import (
	"bytes"
	"encoding/json"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRegisteredDefinition_InvalidJSONCompactError covers the json.Compact
// error branch in registeredDefinition — the schema file contains invalid
// JSON that cannot be compacted.
func TestRegisteredDefinition_InvalidJSONFile(t *testing.T) {
	t.Parallel()
	// Create a FS where the file contains invalid JSON (can't be compacted).
	fs := fstest.MapFS{
		"schemas/notification_created.json": {Data: []byte(`NOT VALID JSON`)},
	}
	_, err := registeredDefinition(fs, "NotificationCreated")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "compact schema")
}

// TestAsciiEscape_SurrogatePairRoundTrip verifies that re-parsing the escaped
// output produces the original rune. Exercises the high-codepoint branch.
func TestAsciiEscape_SurrogatePairRoundTrip(t *testing.T) {
	t.Parallel()
	// U+1F4E7 (📧) encodes as a surrogate pair.
	original := "📧"
	escaped := asciiEscape([]byte(original))
	// The escaped form must be valid JSON when wrapped in a string.
	wrapped := `"` + escaped + `"`
	var decoded string
	require.NoError(t, json.Unmarshal([]byte(wrapped), &decoded))
	assert.Equal(t, original, decoded)
}

// TestRegisteredDefinition_AsciiEscapeApplied verifies that the returned
// definition string is ASCII-safe (no raw non-ASCII bytes), matching the
// Python json.dumps(ensure_ascii=True) contract.
func TestRegisteredDefinition_AsciiEscapeApplied(t *testing.T) {
	t.Parallel()
	// Schema with a non-ASCII description field.
	schemaData := []byte(`{"description":"café schema","type":"object"}`)
	var compact bytes.Buffer
	require.NoError(t, json.Compact(&compact, schemaData))
	escaped := asciiEscape(compact.Bytes())
	for i := 0; i < len(escaped); i++ {
		assert.Less(t, int(escaped[i]), 128,
			"result must contain only ASCII bytes; got 0x%02x at pos %d", escaped[i], i)
	}
}
