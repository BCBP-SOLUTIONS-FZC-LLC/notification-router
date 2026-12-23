package consumer

import (
	"context"
	"encoding/json"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/service"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
)

const tenderQueue = "tender-notification-q"

// TenderConsumer handles events from tender-notification-q (tender.events):
// TenderReceived, TenderWon, TenderLost, TenderDeadlineApproaching,
// TenderDeadlineMoved, TenderAddendumReceived, TenderAccessGranted,
// TenderDecisionRecorded, TenderSubmissionIssued, TenderSubmissionResponseReceived,
// TenderClarificationIssued, TenderClarificationAnswered, TenderGrantRequired,
// TenderStageTriggerMet, TenderStageStartFailed, TenderRevisionStarted,
// TenderRecommendationReady, TenderTenantExportReady.
type TenderConsumer struct {
	svc *service.RouterService
	log port.SlogStyleLogger
}

// NewTenderConsumer constructs a TenderConsumer.
func NewTenderConsumer(svc *service.RouterService, log port.Logger) *TenderConsumer {
	return &TenderConsumer{svc: svc, log: port.NewSlogStyleLogger(log)}
}

// Handle is the platform-events handler called once per SQS message.
func (c *TenderConsumer) Handle(ctx context.Context, env events.Envelope[json.RawMessage]) error {
	switch env.Type {
	case "TenderReceived", "TenderWon", "TenderLost",
		"TenderDeadlineApproaching", "TenderDeadlineMoved",
		"TenderAddendumReceived",
		"TenderAccessGranted",
		"TenderDecisionRecorded",
		"TenderSubmissionIssued", "TenderSubmissionResponseReceived",
		"TenderClarificationIssued", "TenderClarificationAnswered",
		"TenderGrantRequired",
		"TenderStageTriggerMet", "TenderStageStartFailed", "TenderRevisionStarted",
		"TenderRecommendationReady", "TenderTenantExportReady":
		return processOnce(ctx, c.svc, c.log, tenderQueue, env)
	default:
		return ackUnknown(ctx, c.svc, c.log, tenderQueue, env)
	}
}
