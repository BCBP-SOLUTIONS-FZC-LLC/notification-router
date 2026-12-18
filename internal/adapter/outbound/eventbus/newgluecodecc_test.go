package eventbus

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/aws/aws-sdk-go-v2/service/glue"
)

// TestNewGlueCodec_NilClientEmptySchemas exercises the public NewGlueCodec
// wrapper with a nil *glue.Client and an empty schema list. The nil pointer
// is stored as the glueSchemaClient interface value. Because schemaNames is
// empty, fetchVersionID is never called, so there is no nil-dereference panic.
func TestNewGlueCodec_NilClientEmptySchemas(t *testing.T) {
	t.Parallel()
	codec, err := NewGlueCodec(context.Background(), (*glue.Client)(nil), "test-registry", nil)
	require.NoError(t, err)
	assert.NotNil(t, codec)
}

// TestNewGlueCodec_NilClientNonEmptySchemas panics because fetchVersionID
// calls GetSchemaByDefinition on the nil *glue.Client receiver.
func TestNewGlueCodec_NilClientNonEmptySchemas_Panics(t *testing.T) {
	t.Parallel()
	assert.Panics(t, func() {
		_, _ = NewGlueCodec(context.Background(), (*glue.Client)(nil), "test-registry",
			[]string{"NotificationCreated"})
	})
}
