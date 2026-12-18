package sqspipeline

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	eventcfg "github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/config"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"

	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

// ── minimal SQS client stub ───────────────────────────────────────────────────

// fakeSQSClient implements events.SQSClientLike with no-op methods.
// It is passed to buildSQSConsumer / NewConsumer to exercise those code paths
// without a real SQS endpoint.
type fakeSQSClient struct{}

func (f *fakeSQSClient) ReceiveMessage(_ context.Context, _ *sqs.ReceiveMessageInput, _ ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	return &sqs.ReceiveMessageOutput{}, nil
}
func (f *fakeSQSClient) DeleteMessage(_ context.Context, _ *sqs.DeleteMessageInput, _ ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error) {
	return &sqs.DeleteMessageOutput{}, nil
}
func (f *fakeSQSClient) ChangeMessageVisibility(_ context.Context, _ *sqs.ChangeMessageVisibilityInput, _ ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityOutput, error) {
	return &sqs.ChangeMessageVisibilityOutput{}, nil
}
func (f *fakeSQSClient) SendMessage(_ context.Context, _ *sqs.SendMessageInput, _ ...func(*sqs.Options)) (*sqs.SendMessageOutput, error) {
	return &sqs.SendMessageOutput{}, nil
}
func (f *fakeSQSClient) GetQueueAttributes(_ context.Context, _ *sqs.GetQueueAttributesInput, _ ...func(*sqs.Options)) (*sqs.GetQueueAttributesOutput, error) {
	return &sqs.GetQueueAttributesOutput{}, nil
}

var _ events.SQSClientLike = (*fakeSQSClient)(nil)

// ── buildSQSConsumer ──────────────────────────────────────────────────────────

func TestBuildSQSConsumer_HappyPath(t *testing.T) {
	t.Parallel()
	env := eventcfg.SQSConfigEnv{
		QueueURL:        "https://sqs.us-east-1.amazonaws.com/123/test-queue",
		MaxReceiveCount: 4,
	}
	h := func(_ context.Context, _ events.Envelope[json.RawMessage]) error { return nil }
	log := &stubSQSLogger{}

	cons, err := buildSQSConsumer(env, &fakeSQSClient{}, h, nil, log)

	require.NoError(t, err)
	assert.NotNil(t, cons)
}

func TestBuildSQSConsumer_WithDLQ(t *testing.T) {
	t.Parallel()
	env := eventcfg.SQSConfigEnv{
		QueueURL:        "https://sqs.us-east-1.amazonaws.com/123/test-queue",
		MaxReceiveCount: 4,
	}
	h := func(_ context.Context, _ events.Envelope[json.RawMessage]) error { return nil }
	dlq := &stubDLQ{resolved: "https://sqs.us-east-1.amazonaws.com/123/test-queue-dlq"}
	log := &stubSQSLogger{}

	cons, err := buildSQSConsumer(env, &fakeSQSClient{}, h, dlq, log)

	require.NoError(t, err)
	assert.NotNil(t, cons)
}

// ── NewConsumer (public wrapper) ──────────────────────────────────────────────

func TestNewConsumer_HappyPath(t *testing.T) {
	t.Parallel()
	env := EnvForQueue(eventcfg.SQSConfigEnv{}, "https://sqs.us-east-1.amazonaws.com/123/q", 2)
	h := func(_ context.Context, _ events.Envelope[json.RawMessage]) error { return nil }
	var log port.Logger = &stubSQSLogger{}

	cons, err := NewConsumer(env, &fakeSQSClient{}, h, nil, log)

	require.NoError(t, err)
	assert.NotNil(t, cons)
}
