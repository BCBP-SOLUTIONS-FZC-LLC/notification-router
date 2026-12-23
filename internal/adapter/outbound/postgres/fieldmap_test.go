package postgres

import (
	"testing"

	"github.com/stretchr/testify/assert"

	pgdomain "github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/domain"
)

// TestFieldMap_NonEmptyFields covers the loop body in fieldMap.
// gap: empty-fields case is exercised by TestLoggerAdapter_FieldMapEmpty but
// the loop body (m[f.Key] = f.Value) is only hit when at least one field
// is provided.
func TestFieldMap_NonEmptyFields(t *testing.T) {
	t.Parallel()
	fields := []pgdomain.Field{
		{Key: "query", Value: "SELECT 1"},
		{Key: "duration_ms", Value: 42},
	}
	result := fieldMap(fields)
	assert.Equal(t, "SELECT 1", result["query"])
	assert.Equal(t, 42, result["duration_ms"])
}
