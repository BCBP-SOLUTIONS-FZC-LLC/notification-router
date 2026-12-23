package consumer

import (
	"context"
	"encoding/json"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/service"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
)

const llmQueue = "llm-notification-q"

// LLMConsumer handles events from llm-notification-q
// (llm.generation.events): OutlineReady, GenerationCompleted,
// GenerationFailed, GenerationSuspended, ArtefactRegenerated.
type LLMConsumer struct {
	svc *service.RouterService
	log port.SlogStyleLogger
}

// NewLLMConsumer constructs an LLMConsumer.
func NewLLMConsumer(svc *service.RouterService, log port.Logger) *LLMConsumer {
	return &LLMConsumer{svc: svc, log: port.NewSlogStyleLogger(log)}
}

// Handle is the platform-events handler called once per SQS message.
func (c *LLMConsumer) Handle(ctx context.Context, env events.Envelope[json.RawMessage]) error {
	switch env.Type {
	case "OutlineReady", "GenerationCompleted", "GenerationFailed",
		"GenerationSuspended", "ArtefactRegenerated":
		return processOnce(ctx, c.svc, c.log, llmQueue, env)
	default:
		return ackUnknown(ctx, c.svc, c.log, llmQueue, env)
	}
}
