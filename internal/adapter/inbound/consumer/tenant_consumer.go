package consumer

import (
	"context"
	"encoding/json"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/service"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
)

const tenantQueue = "tenant-notification-q"

// TenantConsumer handles events from tenant-notification-q
// (iam.tenant.events): TrialStarted, TrialExpired, TenantSuspended,
// TenantReactivated, TenantCreated, TenantConverted, DirectPaidSignup,
// TenantSettingChanged.
type TenantConsumer struct {
	svc *service.RouterService
	log port.SlogStyleLogger
}

// NewTenantConsumer constructs a TenantConsumer.
func NewTenantConsumer(svc *service.RouterService, log port.Logger) *TenantConsumer {
	return &TenantConsumer{svc: svc, log: port.NewSlogStyleLogger(log)}
}

// Handle is the platform-events handler called once per SQS message.
func (c *TenantConsumer) Handle(ctx context.Context, env events.Envelope[json.RawMessage]) error {
	switch env.Type {
	case "TrialStarted", "TrialExpired",
		"TenantCreated", "TenantSuspended", "TenantReactivated",
		"TenantConverted", "DirectPaidSignup", "TenantSettingChanged":
		return processOnce(ctx, c.svc, c.log, tenantQueue, env)
	default:
		return ackUnknown(ctx, c.svc, c.log, tenantQueue, env)
	}
}
