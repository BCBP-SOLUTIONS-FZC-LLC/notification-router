package consumer

import (
	"context"
	"encoding/json"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/service"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
)

const membershipQueue = "membership-notification-q"

// MembershipConsumer handles events from membership-notification-q
// (iam.membership.events): DeptMembership*, TenantRole*, MembershipRevoked,
// UserProvisioned.
type MembershipConsumer struct {
	svc *service.RouterService
	log port.SlogStyleLogger
}

// NewMembershipConsumer constructs a MembershipConsumer.
func NewMembershipConsumer(svc *service.RouterService, log port.Logger) *MembershipConsumer {
	return &MembershipConsumer{svc: svc, log: port.NewSlogStyleLogger(log)}
}

// Handle is the platform-events handler called once per SQS message.
func (c *MembershipConsumer) Handle(ctx context.Context, env events.Envelope[json.RawMessage]) error {
	switch env.Type {
	case "DeptMembershipGranted", "DeptMembershipRevoked", "DeptMembershipLevelChanged",
		"TenantRoleGranted", "TenantRoleRevoked",
		"MembershipRevoked", "UserProvisioned":
		return processOnce(ctx, c.svc, c.log, membershipQueue, env)
	default:
		return ackUnknown(ctx, c.svc, c.log, membershipQueue, env)
	}
}
