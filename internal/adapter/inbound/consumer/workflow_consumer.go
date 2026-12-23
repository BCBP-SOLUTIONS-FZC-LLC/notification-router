package consumer

import (
	"context"
	"encoding/json"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/service"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
)

const workflowQueue = "wf-workflow-notification-q"

// WorkflowConsumer handles events from wf-workflow-notification-q
// (wf-workflow-events): WorkflowTaskCreated, WorkflowTaskReassigned,
// WorkflowTaskSlaWarning, WorkflowTaskSlaBreached, WorkflowInstanceFinished,
// WorkflowTaskDeferred.
type WorkflowConsumer struct {
	svc *service.RouterService
	log port.SlogStyleLogger
}

// NewWorkflowConsumer constructs a WorkflowConsumer.
func NewWorkflowConsumer(svc *service.RouterService, log port.Logger) *WorkflowConsumer {
	return &WorkflowConsumer{svc: svc, log: port.NewSlogStyleLogger(log)}
}

// Handle is the platform-events handler called once per SQS message.
func (c *WorkflowConsumer) Handle(ctx context.Context, env events.Envelope[json.RawMessage]) error {
	switch env.Type {
	case "WorkflowTaskCreated", "WorkflowTaskReassigned",
		"WorkflowTaskSlaWarning", "WorkflowTaskSlaBreached",
		"WorkflowInstanceFinished", "WorkflowTaskDeferred":
		return processOnce(ctx, c.svc, c.log, workflowQueue, env)
	default:
		return ackUnknown(ctx, c.svc, c.log, workflowQueue, env)
	}
}
