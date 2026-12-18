package eventbus

import (
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestNewValidatingCodecFromFS_ReadFileError covers the ReadFile error branch
// in newValidatingCodecFromFS — when a .json file exists in the directory
// listing but cannot be read.
func TestNewValidatingCodecFromFS_ReadFileError(t *testing.T) {
	t.Parallel()
	fs := badReadFileFS{
		name: "notification_created.json",
		inner: fstest.MapFS{
			"schemas/notification_created.json": {Data: []byte(`{"type":"object"}`)},
		},
	}
	_, err := newValidatingCodecFromFS(NoopCodec{}, fs)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "read schema")
}

// TestNewValidatingCodecFromFS_InvalidJSON covers the json.Unmarshal error
// branch when a schema file contains invalid JSON.
func TestNewValidatingCodecFromFS_InvalidJSON(t *testing.T) {
	t.Parallel()
	fs := fstest.MapFS{
		"schemas/notification_created.json": {Data: []byte(`NOT VALID JSON`)},
	}
	_, err := newValidatingCodecFromFS(NoopCodec{}, fs)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "parse schema")
}

// TestNewValidatingCodecFromFS_NonJsonFileSkipped verifies that non-.json
// files in the schemas/ directory are skipped without error.
func TestNewValidatingCodecFromFS_NonJsonFileSkipped(t *testing.T) {
	t.Parallel()
	fs := fstest.MapFS{
		"schemas/readme.txt": {Data: []byte(`ignored`)},
	}
	codec, err := newValidatingCodecFromFS(NoopCodec{}, fs)
	require.NoError(t, err)
	assert.NotNil(t, codec)
}
