package consumer

import (
	"context"
	"encoding/json"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/service"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
)

const userQueue = "user-notification-q"

// UserConsumer handles events from user-notification-q (iam.user.events):
// UserUpdated (email changed), UserProvisioned, UserDeleted, UserStatusChanged.
type UserConsumer struct {
	svc *service.RouterService
	log port.SlogStyleLogger
}

// NewUserConsumer constructs a UserConsumer.
func NewUserConsumer(svc *service.RouterService, log port.Logger) *UserConsumer {
	return &UserConsumer{svc: svc, log: port.NewSlogStyleLogger(log)}
}

// Handle is the platform-events handler called once per SQS message.
func (c *UserConsumer) Handle(ctx context.Context, env events.Envelope[json.RawMessage]) error {
	switch env.Type {
	case "UserUpdated", "UserProvisioned", "UserDeleted", "UserStatusChanged":
		return processOnce(ctx, c.svc, c.log, userQueue, env)
	default:
		return ackUnknown(ctx, c.svc, c.log, userQueue, env)
	}
}
