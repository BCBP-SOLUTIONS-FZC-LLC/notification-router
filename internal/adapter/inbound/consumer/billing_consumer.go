package consumer

import (
	"context"
	"encoding/json"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/service"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
)

const billingQueue = "billing-notification-q"

// BillingConsumer handles events from billing-notification-q
// (billing.events + usage.events): TenantPaymentPastDue,
// TenantSubscriptionCancelled, TenantReactivated, TenantPlanChanged,
// TenantSeatsChanged, TenantQuotaWarning, TenantQuotaExceeded,
// TenantQuotaRestored.
type BillingConsumer struct {
	svc *service.RouterService
	log port.SlogStyleLogger
}

// NewBillingConsumer constructs a BillingConsumer.
func NewBillingConsumer(svc *service.RouterService, log port.Logger) *BillingConsumer {
	return &BillingConsumer{svc: svc, log: port.NewSlogStyleLogger(log)}
}

// Handle is the platform-events handler called once per SQS message.
func (c *BillingConsumer) Handle(ctx context.Context, env events.Envelope[json.RawMessage]) error {
	switch env.Type {
	case "TenantPaymentPastDue", "TenantSubscriptionCancelled",
		"TenantReactivated", "TenantPlanChanged", "TenantSeatsChanged",
		"TenantQuotaWarning", "TenantQuotaExceeded", "TenantQuotaRestored":
		return processOnce(ctx, c.svc, c.log, billingQueue, env)
	default:
		return ackUnknown(ctx, c.svc, c.log, billingQueue, env)
	}
}
