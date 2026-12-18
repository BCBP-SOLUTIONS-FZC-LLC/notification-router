package consumer

import (
	"context"
	"encoding/json"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/service"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
)

const delegationQueue = "delegation-notification-q"

// DelegationConsumer handles events from delegation-notification-q
// (iam.delegation.events): DelegationStarted, DelegationEnded,
// DelegationReviewRequested, DelegationEscalationRequested.
type DelegationConsumer struct {
	svc *service.RouterService
	log port.SlogStyleLogger
}

// NewDelegationConsumer constructs a DelegationConsumer.
func NewDelegationConsumer(svc *service.RouterService, log port.Logger) *DelegationConsumer {
	return &DelegationConsumer{svc: svc, log: port.NewSlogStyleLogger(log)}
}

// Handle is the platform-events handler called once per SQS message.
func (c *DelegationConsumer) Handle(ctx context.Context, env events.Envelope[json.RawMessage]) error {
	switch env.Type {
	case "DelegationStarted", "DelegationEnded",
		"DelegationReviewRequested", "DelegationEscalationRequested":
		return processOnce(ctx, c.svc, c.log, delegationQueue, env)
	default:
		return ackUnknown(ctx, c.svc, c.log, delegationQueue, env)
	}
}
