package sqspipeline

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
)

// TestValidateConsumed_NonNilLogger_LogsOnViolation exercises the
// log.Warn(...) branch inside validateConsumed: when the validator rejects
// the payload AND a logger is wired, the warning must be emitted.
func TestValidateConsumed_NonNilLogger_LogsOnViolation(t *testing.T) {
	t.Parallel()
	var warnMessages []string
	log := &warnLogger{fn: func(msg string) { warnMessages = append(warnMessages, msg) }}

	v := ValidatorFunc(func(_ string, _ []byte) error {
		return errors.New("schema violation in test")
	})
	h := func(_ context.Context, _ events.Envelope[json.RawMessage]) error { return nil }
	wrapped := validateConsumed(h, v, log)

	env := events.Envelope[json.RawMessage]{Type: "TestEvent", Payload: json.RawMessage(`{}`)}
	err := wrapped(context.Background(), env)

	require.Error(t, err)
	assert.ErrorIs(t, err, errSchemaViolation)
	assert.NotEmpty(t, warnMessages, "logger.Warn must be called when schema violation is detected")
}

// warnLogger records Warn calls.
type warnLogger struct{ fn func(string) }

func (w *warnLogger) Debug(_ string, _ map[string]any) {}
func (w *warnLogger) Info(_ string, _ map[string]any)  {}
func (w *warnLogger) Warn(msg string, _ map[string]any) {
	if w.fn != nil {
		w.fn(msg)
	}
}
func (w *warnLogger) Error(_ string, _ map[string]any) {}
