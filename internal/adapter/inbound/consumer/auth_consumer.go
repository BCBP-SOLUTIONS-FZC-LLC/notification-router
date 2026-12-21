package consumer

import (
	"context"
	"encoding/json"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/service"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
)

// authQueue is the SQS queue name for the auth-notification intake queue.
// Matches the queue URL suffix set in cmd/router/main.go.
const authQueue = "auth-notification-q"

// AuthConsumer handles events from auth-notification-q (iam.auth.events):
// PasswordReset, MFAEnrolled, MFAReset, AccountLockedOut.
type AuthConsumer struct {
	svc *service.RouterService
	log port.SlogStyleLogger
}

// NewAuthConsumer constructs an AuthConsumer.
func NewAuthConsumer(svc *service.RouterService, log port.Logger) *AuthConsumer {
	return &AuthConsumer{svc: svc, log: port.NewSlogStyleLogger(log)}
}

// Handle is the platform-events handler called once per SQS message.
func (c *AuthConsumer) Handle(ctx context.Context, env events.Envelope[json.RawMessage]) error {
	switch env.Type {
	case "PasswordReset", "MFAEnrolled", "MFAReset", "AccountLockedOut":
		return processOnce(ctx, c.svc, c.log, authQueue, env)
	default:
		return ackUnknown(ctx, c.svc, c.log, authQueue, env)
	}
}
