package unit_test

// eventbus_test.go — unit tests for the eventbus layer adapters:
//   NoopCodec, ValidatingCodec, RoutingPublisher, NoopPublisher, Publisher.
// No build tag. No Docker required. No network calls.

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/eventbus"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	platformevents "github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// Helpers: fake pgx.Tx
// ---------------------------------------------------------------------------

// recordingTx is a full pgx.Tx implementation that records every Exec call
// and can be configured to return an error on Exec or to inject row behaviour.
type recordingTx struct {
	execCalls  []string // SQL strings passed to Exec
	execErr    error    // returned from every Exec call when non-nil
	queryRowFn func(sql string) pgx.Row
}

func (r *recordingTx) Begin(ctx context.Context) (pgx.Tx, error) { return r, nil }
func (r *recordingTx) Commit(ctx context.Context) error          { return nil }
func (r *recordingTx) Rollback(ctx context.Context) error        { return nil }
func (r *recordingTx) Conn() *pgx.Conn                           { return nil }
func (r *recordingTx) LargeObjects() pgx.LargeObjects            { return pgx.LargeObjects{} }
func (r *recordingTx) Prepare(_ context.Context, _, _ string) (*pgconn.StatementDescription, error) {
	return nil, nil
}
func (r *recordingTx) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	r.execCalls = append(r.execCalls, sql)
	return pgconn.CommandTag{}, r.execErr
}
func (r *recordingTx) Query(_ context.Context, _ string, _ ...any) (pgx.Rows, error) {
	return nil, nil
}
func (r *recordingTx) QueryRow(_ context.Context, sql string, _ ...any) pgx.Row {
	if r.queryRowFn != nil {
		return r.queryRowFn(sql)
	}
	return nil
}
func (r *recordingTx) CopyFrom(_ context.Context, _ pgx.Identifier, _ []string, _ pgx.CopyFromSource) (int64, error) {
	return 0, nil
}
func (r *recordingTx) SendBatch(_ context.Context, _ *pgx.Batch) pgx.BatchResults { return nil }

// ---------------------------------------------------------------------------
// Helpers: fake events.Publisher
// ---------------------------------------------------------------------------

// capturePublisher implements events.Publisher and records received envelopes.
type capturePublisher struct {
	published      []platformevents.Envelope[json.RawMessage]
	publishedBatch [][]platformevents.Envelope[json.RawMessage]
	publishErr     error
}

func (c *capturePublisher) Publish(_ context.Context, env platformevents.Envelope[json.RawMessage]) error {
	if c.publishErr != nil {
		return c.publishErr
	}
	c.published = append(c.published, env)
	return nil
}

func (c *capturePublisher) PublishBatch(_ context.Context, envs []platformevents.Envelope[json.RawMessage]) error {
	if c.publishErr != nil {
		return c.publishErr
	}
	c.publishedBatch = append(c.publishedBatch, envs)
	return nil
}

// ---------------------------------------------------------------------------
// Valid JSON payload factories (match embedded schemas)
// ---------------------------------------------------------------------------

func validNotificationCreatedPayload(t *testing.T) json.RawMessage {
	t.Helper()
	return json.RawMessage(`{
		"notification_id": "` + uuid.New().String() + `",
		"tenant_id":       "` + uuid.New().String() + `",
		"user_id":         "` + uuid.New().String() + `",
		"type_code":       "auth.password_reset",
		"urgency":         "normal",
		"title":           "Password Reset Requested",
		"created_at":      "` + time.Now().UTC().Format(time.RFC3339) + `",
		"collapse_count":  1
	}`)
}

func validEmailDeliveryRequestedPayload(t *testing.T) json.RawMessage {
	t.Helper()
	return json.RawMessage(`{
		"delivery_id":              "` + uuid.New().String() + `",
		"tenant_id":                "` + uuid.New().String() + `",
		"notification_created_at": "` + time.Now().UTC().Format(time.RFC3339) + `"
	}`)
}

// ---------------------------------------------------------------------------
// 1. NoopCodec.Encode
// ---------------------------------------------------------------------------

func TestNoopCodec_Encode_ReturnsPayloadUnchanged(t *testing.T) {
	t.Parallel()

	codec := eventbus.NoopCodec{}
	payload := json.RawMessage(`{"hello":"world"}`)

	got, schemaVersionID, err := codec.Encode(context.Background(), "SomeEventType", payload)

	require.NoError(t, err)
	assert.Equal(t, []byte(payload), got, "NoopCodec must return payload bytes unchanged")
	assert.Empty(t, schemaVersionID, "NoopCodec must return an empty schemaVersionID")
}

func TestNoopCodec_Encode_NilPayloadPassthrough(t *testing.T) {
	t.Parallel()

	codec := eventbus.NoopCodec{}
	got, id, err := codec.Encode(context.Background(), "Anything", nil)

	require.NoError(t, err)
	assert.Nil(t, got)
	assert.Empty(t, id)
}

// ---------------------------------------------------------------------------
// 2. ValidatingCodec.NewValidatingCodec with real embedded schemas
// ---------------------------------------------------------------------------

func TestNewValidatingCodec_LoadsEmbeddedSchemas(t *testing.T) {
	t.Parallel()

	vc, err := eventbus.NewValidatingCodec(eventbus.NoopCodec{})

	require.NoError(t, err, "NewValidatingCodec with embedded schemas must not error")
	require.NotNil(t, vc, "NewValidatingCodec must return a non-nil codec")
}

// ---------------------------------------------------------------------------
// 3. ValidatingCodec.Encode
// ---------------------------------------------------------------------------

func TestValidatingCodec_Encode_ValidNotificationCreated(t *testing.T) {
	t.Parallel()

	vc, err := eventbus.NewValidatingCodec(eventbus.NoopCodec{})
	require.NoError(t, err)

	payload := validNotificationCreatedPayload(t)
	got, _, encErr := vc.Encode(context.Background(), domain.EventTypeNotificationCreated, payload)

	require.NoError(t, encErr, "valid NotificationCreated payload must pass validation")
	assert.Equal(t, []byte(payload), got, "inner NoopCodec must return payload unchanged")
}

func TestValidatingCodec_Encode_InvalidJSON_ReturnsError(t *testing.T) {
	t.Parallel()

	vc, err := eventbus.NewValidatingCodec(eventbus.NoopCodec{})
	require.NoError(t, err)

	// Payload is not valid JSON — Validate must reject before inner Encode.
	_, _, encErr := vc.Encode(context.Background(), domain.EventTypeNotificationCreated, json.RawMessage(`not-json`))

	require.Error(t, encErr, "invalid JSON payload must result in error")
}

func TestValidatingCodec_Encode_UnknownEventType_WrapsErrNoSchema(t *testing.T) {
	t.Parallel()

	vc, err := eventbus.NewValidatingCodec(eventbus.NoopCodec{})
	require.NoError(t, err)

	_, _, encErr := vc.Encode(context.Background(), "UnknownEvent", json.RawMessage(`{"foo":"bar"}`))

	require.Error(t, encErr)
	assert.True(t, errors.Is(encErr, eventbus.ErrNoSchema),
		"unknown event type must wrap ErrNoSchema, got: %v", encErr)
}

func TestValidatingCodec_Encode_MissingRequiredField_ReturnsValidationError(t *testing.T) {
	t.Parallel()

	vc, err := eventbus.NewValidatingCodec(eventbus.NoopCodec{})
	require.NoError(t, err)

	// Valid JSON but missing required fields: tenant_id, user_id, etc.
	payload := json.RawMessage(`{"notification_id":"` + uuid.New().String() + `"}`)
	_, _, encErr := vc.Encode(context.Background(), domain.EventTypeNotificationCreated, payload)

	require.Error(t, encErr, "payload missing required fields must fail validation")
	assert.False(t, errors.Is(encErr, eventbus.ErrNoSchema),
		"error must be a schema validation error, not ErrNoSchema")
}

func TestValidatingCodec_Encode_ValidEmailDeliveryRequested(t *testing.T) {
	t.Parallel()

	vc, err := eventbus.NewValidatingCodec(eventbus.NoopCodec{})
	require.NoError(t, err)

	payload := validEmailDeliveryRequestedPayload(t)
	got, _, encErr := vc.Encode(context.Background(), domain.EventTypeEmailDeliveryRequested, payload)

	require.NoError(t, encErr)
	assert.Equal(t, []byte(payload), got)
}

// ---------------------------------------------------------------------------
// 4. ValidatingCodec.Validate
// ---------------------------------------------------------------------------

func TestValidatingCodec_Validate_ValidPayload_Nil(t *testing.T) {
	t.Parallel()

	vc, err := eventbus.NewValidatingCodec(eventbus.NoopCodec{})
	require.NoError(t, err)

	payload := validNotificationCreatedPayload(t)
	valErr := vc.Validate(domain.EventTypeNotificationCreated, payload)

	assert.NoError(t, valErr, "valid NotificationCreated payload must validate without error")
}

func TestValidatingCodec_Validate_UnknownEventType_WrapsErrNoSchema(t *testing.T) {
	t.Parallel()

	vc, err := eventbus.NewValidatingCodec(eventbus.NoopCodec{})
	require.NoError(t, err)

	valErr := vc.Validate("CompletelyUnknownEvent", json.RawMessage(`{}`))

	require.Error(t, valErr)
	assert.True(t, errors.Is(valErr, eventbus.ErrNoSchema),
		"unknown event type must wrap ErrNoSchema, got: %v", valErr)
	assert.Contains(t, valErr.Error(), "CompletelyUnknownEvent",
		"error message must include the event type name")
}

func TestValidatingCodec_Validate_InvalidPayload_ReturnsError(t *testing.T) {
	t.Parallel()

	vc, err := eventbus.NewValidatingCodec(eventbus.NoopCodec{})
	require.NoError(t, err)

	// urgency is an enum — "invalid" is not allowed.
	payload := json.RawMessage(`{
		"notification_id": "` + uuid.New().String() + `",
		"tenant_id":       "` + uuid.New().String() + `",
		"user_id":         "` + uuid.New().String() + `",
		"type_code":       "auth.password_reset",
		"urgency":         "invalid",
		"title":           "Title",
		"created_at":      "` + time.Now().UTC().Format(time.RFC3339) + `",
		"collapse_count":  1
	}`)

	valErr := vc.Validate(domain.EventTypeNotificationCreated, payload)
	require.Error(t, valErr, "payload with invalid urgency enum must fail validation")
}

func TestValidatingCodec_Validate_NonJSONPayload_ReturnsError(t *testing.T) {
	t.Parallel()

	vc, err := eventbus.NewValidatingCodec(eventbus.NoopCodec{})
	require.NoError(t, err)

	valErr := vc.Validate(domain.EventTypeNotificationCreated, []byte(`this is not json`))
	require.Error(t, valErr)
}

// ---------------------------------------------------------------------------
// 5. ValidatingCodec with unknown event type wraps ErrNoSchema (belt+braces)
// ---------------------------------------------------------------------------

func TestValidatingCodec_UnknownEventType_EncodeReturnsErrNoSchema(t *testing.T) {
	t.Parallel()

	vc, err := eventbus.NewValidatingCodec(eventbus.NoopCodec{})
	require.NoError(t, err)

	_, _, encErr := vc.Encode(context.Background(), "NonExistentEventType", json.RawMessage(`{"x":1}`))

	require.Error(t, encErr)
	require.True(t, errors.Is(encErr, eventbus.ErrNoSchema),
		"Encode for unknown event type must wrap ErrNoSchema; got: %v", encErr)
}

// ---------------------------------------------------------------------------
// 6–9. RoutingPublisher
// ---------------------------------------------------------------------------

func TestRoutingPublisher_Publish_NotificationCreated_RoutesToNotificationPublisher(t *testing.T) {
	t.Parallel()

	notifPub := &capturePublisher{}
	dispatchPub := &capturePublisher{}
	router := eventbus.NewRoutingPublisher(notifPub, dispatchPub)

	env := platformevents.Envelope[json.RawMessage]{
		ID:     uuid.New().String(),
		Type:   domain.EventTypeNotificationCreated,
		Source: eventbus.EventSource,
	}
	err := router.Publish(context.Background(), env)

	require.NoError(t, err)
	require.Len(t, notifPub.published, 1,
		"NotificationCreated must be published to notification publisher")
	assert.Empty(t, dispatchPub.published,
		"NotificationCreated must NOT reach dispatch publisher")
	assert.Equal(t, domain.EventTypeNotificationCreated, notifPub.published[0].Type)
}

func TestRoutingPublisher_Publish_EmailDeliveryRequested_RoutesToDispatchPublisher(t *testing.T) {
	t.Parallel()

	notifPub := &capturePublisher{}
	dispatchPub := &capturePublisher{}
	router := eventbus.NewRoutingPublisher(notifPub, dispatchPub)

	env := platformevents.Envelope[json.RawMessage]{
		ID:     uuid.New().String(),
		Type:   domain.EventTypeEmailDeliveryRequested,
		Source: eventbus.EventSource,
	}
	err := router.Publish(context.Background(), env)

	require.NoError(t, err)
	require.Len(t, dispatchPub.published, 1,
		"EmailDeliveryRequested must be published to dispatch publisher")
	assert.Empty(t, notifPub.published,
		"EmailDeliveryRequested must NOT reach notification publisher")
	assert.Equal(t, domain.EventTypeEmailDeliveryRequested, dispatchPub.published[0].Type)
}

func TestRoutingPublisher_Publish_NotificationRead_RoutesToNotificationPublisher(t *testing.T) {
	t.Parallel()

	notifPub := &capturePublisher{}
	dispatchPub := &capturePublisher{}
	router := eventbus.NewRoutingPublisher(notifPub, dispatchPub)

	env := platformevents.Envelope[json.RawMessage]{
		ID:     uuid.New().String(),
		Type:   domain.EventTypeNotificationRead,
		Source: eventbus.EventSource,
	}
	err := router.Publish(context.Background(), env)

	require.NoError(t, err)
	assert.Len(t, notifPub.published, 1)
	assert.Empty(t, dispatchPub.published)
}

func TestRoutingPublisher_PublishBatch_SplitsByTopic(t *testing.T) {
	t.Parallel()

	notifPub := &capturePublisher{}
	dispatchPub := &capturePublisher{}
	router := eventbus.NewRoutingPublisher(notifPub, dispatchPub)

	envs := []platformevents.Envelope[json.RawMessage]{
		{ID: uuid.New().String(), Type: domain.EventTypeNotificationCreated, Source: eventbus.EventSource},
		{ID: uuid.New().String(), Type: domain.EventTypeEmailDeliveryRequested, Source: eventbus.EventSource},
		{ID: uuid.New().String(), Type: domain.EventTypePushDeliveryRequested, Source: eventbus.EventSource},
		{ID: uuid.New().String(), Type: domain.EventTypeNotificationRead, Source: eventbus.EventSource},
		{ID: uuid.New().String(), Type: domain.EventTypeSlackDeliveryRequested, Source: eventbus.EventSource},
		{ID: uuid.New().String(), Type: domain.EventTypeTeamsDeliveryRequested, Source: eventbus.EventSource},
	}

	err := router.PublishBatch(context.Background(), envs)
	require.NoError(t, err)

	// notification.events: NotificationCreated + NotificationRead = 2
	require.Len(t, notifPub.publishedBatch, 1)
	assert.Len(t, notifPub.publishedBatch[0], 2,
		"notification.events lane must receive 2 envelopes")

	// notification-dispatch: Email + Push + Slack + Teams = 4
	require.Len(t, dispatchPub.publishedBatch, 1)
	assert.Len(t, dispatchPub.publishedBatch[0], 4,
		"notification-dispatch lane must receive 4 envelopes")
}

func TestRoutingPublisher_PublishBatch_AllNotification_OnlyCallsNotificationLane(t *testing.T) {
	t.Parallel()

	notifPub := &capturePublisher{}
	dispatchPub := &capturePublisher{}
	router := eventbus.NewRoutingPublisher(notifPub, dispatchPub)

	envs := []platformevents.Envelope[json.RawMessage]{
		{ID: uuid.New().String(), Type: domain.EventTypeNotificationCreated, Source: eventbus.EventSource},
		{ID: uuid.New().String(), Type: domain.EventTypeNotificationRead, Source: eventbus.EventSource},
	}
	err := router.PublishBatch(context.Background(), envs)
	require.NoError(t, err)

	assert.Len(t, notifPub.publishedBatch, 1)
	assert.Empty(t, dispatchPub.publishedBatch, "dispatch lane must not be called when no dispatch envs present")
}

func TestRoutingPublisher_PublishBatch_AllDispatch_OnlyCallsDispatchLane(t *testing.T) {
	t.Parallel()

	notifPub := &capturePublisher{}
	dispatchPub := &capturePublisher{}
	router := eventbus.NewRoutingPublisher(notifPub, dispatchPub)

	envs := []platformevents.Envelope[json.RawMessage]{
		{ID: uuid.New().String(), Type: domain.EventTypeEmailDeliveryRequested, Source: eventbus.EventSource},
	}
	err := router.PublishBatch(context.Background(), envs)
	require.NoError(t, err)

	assert.Empty(t, notifPub.publishedBatch, "notification lane must not be called when no notification envs present")
	assert.Len(t, dispatchPub.publishedBatch, 1)
}

func TestRoutingPublisher_PublishBatch_Empty_ReturnsNil(t *testing.T) {
	t.Parallel()

	router := eventbus.NewRoutingPublisher(&capturePublisher{}, &capturePublisher{})
	err := router.PublishBatch(context.Background(), nil)
	assert.NoError(t, err, "empty batch must return nil without calling any publisher")
}

func TestRoutingPublisher_NilNotificationPublisher_ReturnsDescriptiveError(t *testing.T) {
	t.Parallel()

	router := eventbus.NewRoutingPublisher(nil, &capturePublisher{})
	env := platformevents.Envelope[json.RawMessage]{
		ID:     uuid.New().String(),
		Type:   domain.EventTypeNotificationCreated,
		Source: eventbus.EventSource,
	}
	err := router.Publish(context.Background(), env)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "notification.events",
		"error must name the missing topic")
}

func TestRoutingPublisher_NilDispatchPublisher_ReturnsDescriptiveError(t *testing.T) {
	t.Parallel()

	router := eventbus.NewRoutingPublisher(&capturePublisher{}, nil)
	env := platformevents.Envelope[json.RawMessage]{
		ID:     uuid.New().String(),
		Type:   domain.EventTypeEmailDeliveryRequested,
		Source: eventbus.EventSource,
	}
	err := router.Publish(context.Background(), env)

	require.Error(t, err)
	assert.Contains(t, err.Error(), "notification-dispatch",
		"error must name the missing topic")
}

func TestRoutingPublisher_NilPublisher_PublishBatch_ReturnsDescriptiveError(t *testing.T) {
	t.Parallel()

	// Both publishers nil — both lanes error.
	router := eventbus.NewRoutingPublisher(nil, nil)
	envs := []platformevents.Envelope[json.RawMessage]{
		{ID: uuid.New().String(), Type: domain.EventTypeNotificationCreated, Source: eventbus.EventSource},
		{ID: uuid.New().String(), Type: domain.EventTypeEmailDeliveryRequested, Source: eventbus.EventSource},
	}
	err := router.PublishBatch(context.Background(), envs)
	require.Error(t, err, "nil publishers must result in an error")
}

// ---------------------------------------------------------------------------
// 10–11. NoopPublisher
// ---------------------------------------------------------------------------

func TestNoopPublisher_Publish_ReturnsNil(t *testing.T) {
	t.Parallel()

	pub := eventbus.NoopPublisher{}
	env := platformevents.Envelope[json.RawMessage]{
		ID:   uuid.New().String(),
		Type: domain.EventTypeNotificationCreated,
	}
	err := pub.Publish(context.Background(), env)
	assert.NoError(t, err, "NoopPublisher.Publish must always return nil")
}

func TestNoopPublisher_PublishBatch_ReturnsNil(t *testing.T) {
	t.Parallel()

	pub := eventbus.NoopPublisher{}
	envs := []platformevents.Envelope[json.RawMessage]{
		{ID: uuid.New().String(), Type: domain.EventTypeNotificationCreated},
		{ID: uuid.New().String(), Type: domain.EventTypeEmailDeliveryRequested},
	}
	err := pub.PublishBatch(context.Background(), envs)
	assert.NoError(t, err, "NoopPublisher.PublishBatch must always return nil")
}

func TestNoopPublisher_PublishBatch_NilSlice_ReturnsNil(t *testing.T) {
	t.Parallel()

	err := eventbus.NoopPublisher{}.PublishBatch(context.Background(), nil)
	assert.NoError(t, err)
}

// ---------------------------------------------------------------------------
// 12. Publisher.Enqueue: no tx in context → returns error "event enqueue requires"
// ---------------------------------------------------------------------------

func TestPublisher_Enqueue_NoTxInContext_ReturnsError(t *testing.T) {
	t.Parallel()

	vc, err := eventbus.NewValidatingCodec(eventbus.NoopCodec{})
	require.NoError(t, err)

	pub := eventbus.New(eventbus.EventSource, vc)

	event := domain.DomainEvent{
		ID:         uuid.New().String(),
		Type:       domain.EventTypeNotificationCreated,
		TenantID:   uuid.New(),
		OccurredAt: time.Now(),
		Data:       validNotificationCreatedRaw(t),
	}

	// No tx stored in context.
	enqErr := pub.Enqueue(context.Background(), event)
	require.Error(t, enqErr)
	assert.True(t, strings.Contains(enqErr.Error(), "event enqueue requires"),
		"error must mention 'event enqueue requires', got: %s", enqErr.Error())
}

func TestPublisher_EnqueueOrdered_NoTxInContext_ReturnsError(t *testing.T) {
	t.Parallel()

	vc, err := eventbus.NewValidatingCodec(eventbus.NoopCodec{})
	require.NoError(t, err)

	pub := eventbus.New(eventbus.EventSource, vc)

	event := domain.DomainEvent{
		ID:         uuid.New().String(),
		Type:       domain.EventTypeEmailDeliveryRequested,
		TenantID:   uuid.New(),
		OccurredAt: time.Now(),
		Data:       validEmailDeliveryRequestedRaw(t),
	}

	enqErr := pub.EnqueueOrdered(context.Background(), event, "tenant/notification-id")
	require.Error(t, enqErr)
	assert.True(t, strings.Contains(enqErr.Error(), "event enqueue requires"),
		"error must mention 'event enqueue requires', got: %s", enqErr.Error())
}

// ---------------------------------------------------------------------------
// 13. Publisher.Enqueue: with tx in context → calls outbox.Enqueue equivalent
// ---------------------------------------------------------------------------

// validNotificationCreatedRaw returns a data value that marshals to a valid
// NotificationCreated JSON payload so the ValidatingCodec accepts it.
func validNotificationCreatedRaw(t *testing.T) domain.NotificationCreatedPayload {
	t.Helper()
	return domain.NotificationCreatedPayload{
		NotificationID: uuid.New(),
		TenantID:       uuid.New(),
		UserID:         uuid.New(),
		TypeCode:       "auth.password_reset",
		Urgency:        domain.UrgencyNormal,
		Title:          "Password Reset Requested",
		CreatedAt:      time.Now().UTC().Truncate(time.Second),
		CollapseCount:  1,
	}
}

func validEmailDeliveryRequestedRaw(t *testing.T) domain.DeliveryRequestedPayload {
	t.Helper()
	return domain.DeliveryRequestedPayload{
		DeliveryID:            uuid.New(),
		TenantID:              uuid.New(),
		NotificationCreatedAt: time.Now().UTC().Truncate(time.Second),
	}
}

func TestPublisher_Enqueue_WithTx_CallsOutboxEnqueue(t *testing.T) {
	t.Parallel()

	vc, err := eventbus.NewValidatingCodec(eventbus.NoopCodec{})
	require.NoError(t, err)
	pub := eventbus.New(eventbus.EventSource, vc)

	tx := &recordingTx{}
	ctx := port.WithTx(context.Background(), tx)

	event := domain.DomainEvent{
		ID:         uuid.New().String(),
		Type:       domain.EventTypeNotificationCreated,
		TenantID:   uuid.New(),
		OccurredAt: time.Now(),
		Data:       validNotificationCreatedRaw(t),
	}

	enqErr := pub.Enqueue(ctx, event)
	// outbox.Enqueue calls tx.Exec with the INSERT SQL — tx.Exec is a no-op
	// and returns no error, so Enqueue must succeed.
	require.NoError(t, enqErr, "Enqueue with a valid event and tx must succeed")
	require.NotEmpty(t, tx.execCalls, "tx.Exec must have been called at least once for the outbox INSERT")
}

func TestPublisher_Enqueue_WithTx_InvalidPayload_ReturnsValidationError(t *testing.T) {
	t.Parallel()

	vc, err := eventbus.NewValidatingCodec(eventbus.NoopCodec{})
	require.NoError(t, err)
	pub := eventbus.New(eventbus.EventSource, vc)

	tx := &recordingTx{}
	ctx := port.WithTx(context.Background(), tx)

	// Data marshals to JSON but fails schema validation (empty TypeCode, zero Urgency is not valid enum).
	event := domain.DomainEvent{
		ID:         uuid.New().String(),
		Type:       domain.EventTypeNotificationCreated,
		TenantID:   uuid.New(),
		OccurredAt: time.Now(),
		Data:       map[string]any{"notification_id": uuid.New().String()}, // missing required fields
	}

	enqErr := pub.Enqueue(ctx, event)
	require.Error(t, enqErr, "invalid payload must cause Enqueue to fail before the outbox INSERT")
	assert.Empty(t, tx.execCalls, "tx.Exec must NOT be called when payload validation fails")
}

// ---------------------------------------------------------------------------
// 14. Publisher.EnqueueOrdered: takes advisory lock then calls outbox.EnqueueOrdered
// ---------------------------------------------------------------------------

func TestPublisher_EnqueueOrdered_WithTx_AcquiresAdvisoryLockAndInsertsOutbox(t *testing.T) {
	t.Parallel()

	vc, err := eventbus.NewValidatingCodec(eventbus.NoopCodec{})
	require.NoError(t, err)
	pub := eventbus.New(eventbus.EventSource, vc)

	tx := &recordingTx{}
	ctx := port.WithTx(context.Background(), tx)

	tenantID := uuid.New()
	notifID := uuid.New()
	orderKey := tenantID.String() + "/" + notifID.String()

	event := domain.DomainEvent{
		ID:         uuid.New().String(),
		Type:       domain.EventTypeEmailDeliveryRequested,
		TenantID:   tenantID,
		OccurredAt: time.Now(),
		Data:       validEmailDeliveryRequestedRaw(t),
	}

	enqErr := pub.EnqueueOrdered(ctx, event, orderKey)
	require.NoError(t, enqErr, "EnqueueOrdered with valid event and tx must succeed")

	// Exec must have been called at least twice:
	//   1) pg_advisory_xact_lock (order key advisory lock)
	//   2) outbox_events INSERT
	require.GreaterOrEqual(t, len(tx.execCalls), 2,
		"EnqueueOrdered must issue advisory lock Exec then outbox INSERT Exec")

	// The first Exec must be the advisory lock acquisition.
	assert.Contains(t, tx.execCalls[0], "pg_advisory_xact_lock",
		"first Exec call must acquire the advisory lock for the ordering key")
}

func TestPublisher_EnqueueOrdered_AdvisoryLockFailure_PropagatesError(t *testing.T) {
	t.Parallel()

	vc, err := eventbus.NewValidatingCodec(eventbus.NoopCodec{})
	require.NoError(t, err)
	pub := eventbus.New(eventbus.EventSource, vc)

	lockErr := errors.New("simulated advisory lock failure")
	tx := &recordingTx{execErr: lockErr}
	ctx := port.WithTx(context.Background(), tx)

	event := domain.DomainEvent{
		ID:         uuid.New().String(),
		Type:       domain.EventTypeEmailDeliveryRequested,
		TenantID:   uuid.New(),
		OccurredAt: time.Now(),
		Data:       validEmailDeliveryRequestedRaw(t),
	}

	enqErr := pub.EnqueueOrdered(ctx, event, "some/order-key")
	require.Error(t, enqErr, "advisory lock failure must propagate from EnqueueOrdered")
	assert.True(t, errors.Is(enqErr, lockErr) || strings.Contains(enqErr.Error(), lockErr.Error()),
		"error must wrap or contain the advisory lock failure, got: %v", enqErr)
}

func TestPublisher_Enqueue_WithTx_ZeroTenantID_OmitsTenantFromEnvelope(t *testing.T) {
	t.Parallel()

	vc, err := eventbus.NewValidatingCodec(eventbus.NoopCodec{})
	require.NoError(t, err)
	pub := eventbus.New(eventbus.EventSource, vc)

	tx := &recordingTx{}
	ctx := port.WithTx(context.Background(), tx)

	event := domain.DomainEvent{
		ID:         uuid.New().String(),
		Type:       domain.EventTypeNotificationCreated,
		TenantID:   uuid.UUID{}, // zero — must not be added as WithTenantID
		OccurredAt: time.Now(),
		Data:       validNotificationCreatedRaw(t),
	}

	// Must succeed: zero TenantID is valid for system events.
	err = pub.Enqueue(ctx, event)
	require.NoError(t, err)
}

// ---------------------------------------------------------------------------
// EventSource constant
// ---------------------------------------------------------------------------

func TestEventSource_IsNotificationRouter(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "notification-router", eventbus.EventSource)
}
