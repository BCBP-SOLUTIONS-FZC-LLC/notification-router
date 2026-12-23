package postgres

import (
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	pgdomain "github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/domain"
)

// LoggerAdapter implements platform-pgcommon's pkg/domain.Logger
// (Debug/Info/Warn/Error(msg, ...domain.Field)) on top of port.Logger, so
// pgcommon's slow-query logging and pool diagnostics flow into the same
// gincommon-backed sink as the rest of the service's logs.
type LoggerAdapter struct {
	log port.Logger
}

var _ pgdomain.Logger = LoggerAdapter{}

// NewLoggerAdapter wraps log as a pgcommon domain.Logger.
func NewLoggerAdapter(log port.Logger) LoggerAdapter {
	return LoggerAdapter{log: log}
}

func (a LoggerAdapter) Debug(msg string, fields ...pgdomain.Field) {
	a.log.Debug(msg, fieldMap(fields))
}
func (a LoggerAdapter) Info(msg string, fields ...pgdomain.Field) {
	a.log.Info(msg, fieldMap(fields))
}
func (a LoggerAdapter) Warn(msg string, fields ...pgdomain.Field) {
	a.log.Warn(msg, fieldMap(fields))
}
func (a LoggerAdapter) Error(msg string, fields ...pgdomain.Field) {
	a.log.Error(msg, fieldMap(fields))
}

func fieldMap(fields []pgdomain.Field) map[string]any {
	m := make(map[string]any, len(fields))
	for _, f := range fields {
		m[f.Key] = f.Value
	}
	return m
}
