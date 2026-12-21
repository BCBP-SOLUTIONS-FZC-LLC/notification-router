package service

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
)

// White-box tests for the service package. They live in package service (not
// service_test) so they can reach unexported helpers: deliveryEventType, min,
// writeRecipient, buildDeliveries, resolveRecipients.

// ── deliveryEventType ─────────────────────────────────────────────────────────

func TestDeliveryEventType_AllChannels(t *testing.T) {
	t.Parallel()
	assert.Equal(t, domain.EventTypeEmailDeliveryRequested, deliveryEventType(domain.ChannelEmail))
	assert.Equal(t, domain.EventTypePushDeliveryRequested, deliveryEventType(domain.ChannelPush))
	assert.Equal(t, domain.EventTypeSlackDeliveryRequested, deliveryEventType(domain.ChannelSlack))
	assert.Equal(t, domain.EventTypeTeamsDeliveryRequested, deliveryEventType(domain.ChannelTeams))
}

func TestDeliveryEventType_InApp_ReturnsEmpty(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "", deliveryEventType(domain.ChannelInApp))
}

func TestDeliveryEventType_UnknownChannel_ReturnsEmpty(t *testing.T) {
	t.Parallel()
	assert.Equal(t, "", deliveryEventType("sms"))
}

// ── min ───────────────────────────────────────────────────────────────────────

func TestMin_ReturnsSmaller(t *testing.T) {
	t.Parallel()
	assert.Equal(t, 3, min(3, 5))
	assert.Equal(t, 3, min(5, 3))
	assert.Equal(t, 0, min(0, 1))
	assert.Equal(t, -1, min(-1, 0))
}

func TestMin_EqualInputs(t *testing.T) {
	t.Parallel()
	assert.Equal(t, 7, min(7, 7))
}

// ── resolveRecipients ─────────────────────────────────────────────────────────

func TestResolveRecipients_NilCatalogFn_ReturnsErrNoRule(t *testing.T) {
	t.Parallel()
	svc := &RouterService{catalogRuleFn: nil}
	tenantID := uuid.New()
	env := events.NewEnvelope("auth.password_reset", "test", json.RawMessage(`{}`))

	recipients, rule, err := svc.resolveRecipients(context.Background(), tenantID, env)

	assert.ErrorIs(t, err, domain.ErrNoRule)
	assert.Nil(t, recipients)
	assert.Nil(t, rule)
}

func TestResolveRecipients_UnknownEventType_ReturnsErrNoRule(t *testing.T) {
	t.Parallel()
	svc := &RouterService{
		catalogRuleFn: func(typeCode string) (*domain.CatalogRule, bool) {
			return nil, false // no rule for this type
		},
	}
	tenantID := uuid.New()
	env := events.NewEnvelope("unknown.type", "test", json.RawMessage(`{}`))

	_, _, err := svc.resolveRecipients(context.Background(), tenantID, env)
	assert.ErrorIs(t, err, domain.ErrNoRule)
}

func TestResolveRecipients_PayloadUserIDSelector_HappyPath(t *testing.T) {
	t.Parallel()
	userID := uuid.New()
	rule := &domain.CatalogRule{
		TypeCode:          "auth.password_reset",
		Urgency:           domain.UrgencyHigh,
		RecipientSelector: domain.SelectorPayloadUserID,
		DefaultChannels:   []domain.Channel{domain.ChannelInApp},
	}
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
	}
	tenantID := uuid.New()
	env := events.NewEnvelope("auth.password_reset", "test", json.RawMessage(`{}`),
		events.WithSubject(userID.String()),
	)

	recipients, gotRule, err := svc.resolveRecipients(context.Background(), tenantID, env)

	require.NoError(t, err)
	require.Equal(t, rule, gotRule)
	require.Len(t, recipients, 1)
	assert.Equal(t, userID, recipients[0].UserID)
	assert.Equal(t, "active", recipients[0].Status)
}

func TestResolveRecipients_PayloadUserIDSelector_MissingSubject(t *testing.T) {
	t.Parallel()
	rule := &domain.CatalogRule{
		TypeCode:          "auth.password_reset",
		RecipientSelector: domain.SelectorPayloadUserID,
	}
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
	}
	env := events.NewEnvelope("auth.password_reset", "test", json.RawMessage(`{}`)) // no subject

	_, _, err := svc.resolveRecipients(context.Background(), uuid.New(), env)
	assert.ErrorIs(t, err, domain.ErrUserGate)
}

func TestResolveRecipients_PayloadUserIDSelector_InvalidUUIDSubject(t *testing.T) {
	t.Parallel()
	rule := &domain.CatalogRule{
		TypeCode:          "auth.password_reset",
		RecipientSelector: domain.SelectorPayloadUserID,
	}
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
	}
	env := events.NewEnvelope("auth.password_reset", "test", json.RawMessage(`{}`),
		events.WithSubject("not-a-uuid"),
	)

	_, _, err := svc.resolveRecipients(context.Background(), uuid.New(), env)
	assert.ErrorIs(t, err, domain.ErrUserGate)
}

func TestResolveRecipients_TenderContext_MissingTenderID_ReturnsErrUserGate(t *testing.T) {
	t.Parallel()
	rule := &domain.CatalogRule{
		TypeCode:          "tender.received",
		RecipientSelector: domain.SelectorTenderContext,
	}
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
	}
	// Payload without tender_id → tenderIDFromPayload fails → ErrUserGate
	env := events.NewEnvelope("tender.received", "test", json.RawMessage(`{}`))

	_, _, err := svc.resolveRecipients(context.Background(), uuid.New(), env)
	assert.ErrorIs(t, err, domain.ErrUserGate)
}

// ── writeRecipient ────────────────────────────────────────────────────────────

// stubInboxForService is a minimal port.Inbox that always claims and calls fn.
type stubInboxForService struct{}

func (s *stubInboxForService) ProcessOnce(_ context.Context, _, _, _ string, fn func(context.Context) error) (bool, error) {
	return false, fn(context.Background())
}

// stubNotifRepo records InsertOrCollapse calls.
type stubNotifRepo struct {
	inserted bool
	err      error
}

func (r *stubNotifRepo) InsertOrCollapse(_ context.Context, n *domain.Notification) (bool, error) {
	return r.inserted, r.err
}
func (r *stubNotifRepo) FindForCollapse(_ context.Context, _, _ uuid.UUID, _ string, _ time.Duration) (*domain.Notification, error) {
	return nil, nil
}

// stubDelivRepo records InsertBatch calls.
type stubDelivRepo struct {
	batchCalled bool
	err         error
}

func (r *stubDelivRepo) InsertBatch(_ context.Context, _ []*domain.Delivery) error {
	r.batchCalled = true
	return r.err
}
func (r *stubDelivRepo) CancelHeldForUser(_ context.Context, _, _ uuid.UUID, _ string) error {
	return nil
}
func (r *stubDelivRepo) MarkNotificationArchived(_ context.Context, _ uuid.UUID, _ time.Time) error {
	return nil
}

// stubEventPub records Enqueue calls.
type stubEventPub struct {
	calls int
}

func (e *stubEventPub) Enqueue(_ context.Context, _ domain.DomainEvent) error {
	e.calls++
	return nil
}
func (e *stubEventPub) EnqueueOrdered(_ context.Context, _ domain.DomainEvent, _ string) error {
	e.calls++
	return nil
}

// stubCache is a no-op port.Cache.
type stubCache struct{}

func (stubCache) Get(_ context.Context, _ string) (string, error)           { return "", nil }
func (stubCache) Set(_ context.Context, _, _ string, _ time.Duration) error { return nil }
func (stubCache) SetNX(_ context.Context, _, _ string, _ time.Duration) (bool, error) {
	return false, nil
}
func (stubCache) Del(_ context.Context, _ ...string) error        { return nil }
func (stubCache) Incr(_ context.Context, _ string) (int64, error) { return 0, nil }
func (stubCache) Health(_ context.Context) error                  { return nil }
func (stubCache) Close() error                                    { return nil }

func TestWriteRecipient_InactiveUserIsSkipped(t *testing.T) {
	t.Parallel()
	notifRepo := &stubNotifRepo{inserted: false}
	svc := &RouterService{
		notifRepo: notifRepo,
		cache:     stubCache{},
	}
	settings := &port.TenantSettings{
		EnabledChannels: []domain.Channel{domain.ChannelInApp},
		MinUrgency:      domain.UrgencyNormal,
	}
	rule := &domain.CatalogRule{
		TypeCode:        "auth.password_reset",
		Urgency:         domain.UrgencyNormal,
		DefaultChannels: []domain.Channel{domain.ChannelInApp},
	}
	recipient := port.UserContact{UserID: uuid.New(), Status: "suspended"}

	env := events.NewEnvelope("auth.password_reset", "test", json.RawMessage(`{}`))
	err := svc.writeRecipient(context.Background(), uuid.New(), recipient, rule, settings, env)

	assert.NoError(t, err)
	// InsertOrCollapse must NOT be called for inactive users.
	assert.False(t, notifRepo.inserted)
}

func TestWriteRecipient_ActiveUser_InboxFalse_DoesNotInsertDelivery(t *testing.T) {
	t.Parallel()
	notifRepo := &stubNotifRepo{inserted: true}
	delivRepo := &stubDelivRepo{}
	pub := &stubEventPub{}
	ctx := port.WithEventPublisher(context.Background(), pub)

	svc := &RouterService{
		notifRepo: notifRepo,
		delivRepo: delivRepo,
		cache:     stubCache{},
	}
	settings := &port.TenantSettings{
		EnabledChannels: []domain.Channel{domain.ChannelInApp},
		MinUrgency:      domain.UrgencyNormal,
	}
	rule := &domain.CatalogRule{
		TypeCode:        "access.removed",
		Urgency:         domain.UrgencyNormal,
		DefaultChannels: []domain.Channel{domain.ChannelInApp},
		InboxFalse:      true, // inbox:false → no delivery rows, no outbox event
	}
	recipient := port.UserContact{UserID: uuid.New(), Status: "active"}

	env := events.NewEnvelope("access.removed", "test", json.RawMessage(`{}`))
	err := svc.writeRecipient(ctx, uuid.New(), recipient, rule, settings, env)

	assert.NoError(t, err)
	assert.False(t, delivRepo.batchCalled, "inbox:false must skip delivery row writes")
}

func TestWriteRecipient_InApp_EnqueuesNotificationCreated(t *testing.T) {
	t.Parallel()
	notifRepo := &stubNotifRepo{inserted: true}
	delivRepo := &stubDelivRepo{}
	pub := &stubEventPub{}
	ctx := port.WithEventPublisher(context.Background(), pub)

	svc := &RouterService{
		notifRepo: notifRepo,
		delivRepo: delivRepo,
		cache:     stubCache{},
	}
	settings := &port.TenantSettings{
		EnabledChannels: []domain.Channel{domain.ChannelInApp},
		MinUrgency:      domain.UrgencyNormal,
	}
	rule := &domain.CatalogRule{
		TypeCode:        "auth.password_reset",
		Urgency:         domain.UrgencyHigh,
		DefaultChannels: []domain.Channel{domain.ChannelInApp},
	}
	recipient := port.UserContact{UserID: uuid.New(), Status: "active"}

	env := events.NewEnvelope("auth.password_reset", "test", json.RawMessage(`{}`))
	err := svc.writeRecipient(ctx, uuid.New(), recipient, rule, settings, env)

	require.NoError(t, err)
	assert.True(t, delivRepo.batchCalled, "in_app delivery must be inserted")
	assert.GreaterOrEqual(t, pub.calls, 1, "NotificationCreated must be enqueued")
}

// ── buildDeliveries ───────────────────────────────────────────────────────────

type stubSuppr struct{ suppressed bool }

func (s *stubSuppr) IsSuppressed(_ context.Context, _ string) (bool, error) {
	return s.suppressed, nil
}

type stubTargets struct{ targets []port.Target }

func (s *stubTargets) ResolveTargets(_ context.Context, _, _ uuid.UUID, _ domain.Channel) ([]port.Target, error) {
	return s.targets, nil
}

func TestBuildDeliveries_InAppAlwaysAdded(t *testing.T) {
	t.Parallel()
	svc := &RouterService{suppr: &stubSuppr{}, targets: &stubTargets{}}
	settings := &port.TenantSettings{
		EnabledChannels: []domain.Channel{domain.ChannelInApp},
	}
	rule := &domain.CatalogRule{
		DefaultChannels: []domain.Channel{domain.ChannelInApp},
	}
	n := &domain.Notification{ID: uuid.New(), CreatedAt: time.Now()}
	r := port.UserContact{UserID: uuid.New(), Status: "active"}

	deliveries, err := svc.buildDeliveries(context.Background(), uuid.New(), r, rule, n, settings, false, false)

	require.NoError(t, err)
	require.Len(t, deliveries, 1)
	assert.Equal(t, domain.ChannelInApp, deliveries[0].Channel)
}

func TestBuildDeliveries_EmailAdded_NotSuppressed(t *testing.T) {
	t.Parallel()
	svc := &RouterService{suppr: &stubSuppr{suppressed: false}, targets: &stubTargets{}}
	settings := &port.TenantSettings{
		EnabledChannels: []domain.Channel{domain.ChannelInApp, domain.ChannelEmail},
	}
	rule := &domain.CatalogRule{
		DefaultChannels: []domain.Channel{domain.ChannelEmail},
	}
	n := &domain.Notification{ID: uuid.New(), CreatedAt: time.Now()}
	r := port.UserContact{UserID: uuid.New(), Email: "user@example.com", Status: "active"}

	deliveries, err := svc.buildDeliveries(context.Background(), uuid.New(), r, rule, n, settings, false, false)

	require.NoError(t, err)
	require.Len(t, deliveries, 1)
	assert.Equal(t, domain.ChannelEmail, deliveries[0].Channel)
}

func TestBuildDeliveries_EmailSkipped_Suppressed(t *testing.T) {
	t.Parallel()
	svc := &RouterService{suppr: &stubSuppr{suppressed: true}, targets: &stubTargets{}}
	settings := &port.TenantSettings{
		EnabledChannels: []domain.Channel{domain.ChannelEmail},
	}
	rule := &domain.CatalogRule{DefaultChannels: []domain.Channel{domain.ChannelEmail}}
	n := &domain.Notification{ID: uuid.New(), CreatedAt: time.Now()}
	r := port.UserContact{UserID: uuid.New(), Email: "suppressed@example.com", Status: "active"}

	deliveries, err := svc.buildDeliveries(context.Background(), uuid.New(), r, rule, n, settings, false, false)
	require.NoError(t, err)
	assert.Empty(t, deliveries, "suppressed email must not produce a delivery row")
}

func TestBuildDeliveries_EmailSkipped_EmptyAddress(t *testing.T) {
	t.Parallel()
	svc := &RouterService{suppr: &stubSuppr{suppressed: false}, targets: &stubTargets{}}
	settings := &port.TenantSettings{
		EnabledChannels: []domain.Channel{domain.ChannelEmail},
	}
	rule := &domain.CatalogRule{DefaultChannels: []domain.Channel{domain.ChannelEmail}}
	n := &domain.Notification{ID: uuid.New(), CreatedAt: time.Now()}
	r := port.UserContact{UserID: uuid.New(), Email: "", Status: "active"} // no email

	deliveries, err := svc.buildDeliveries(context.Background(), uuid.New(), r, rule, n, settings, false, false)
	require.NoError(t, err)
	assert.Empty(t, deliveries)
}

func TestBuildDeliveries_PushAdded(t *testing.T) {
	t.Parallel()
	token := "device-token-hash"
	svc := &RouterService{
		suppr:   &stubSuppr{},
		targets: &stubTargets{targets: []port.Target{{TargetRef: token}}},
	}
	settings := &port.TenantSettings{EnabledChannels: []domain.Channel{domain.ChannelPush}}
	rule := &domain.CatalogRule{DefaultChannels: []domain.Channel{domain.ChannelPush}}
	n := &domain.Notification{ID: uuid.New(), CreatedAt: time.Now()}
	r := port.UserContact{UserID: uuid.New(), Status: "active"}

	deliveries, err := svc.buildDeliveries(context.Background(), uuid.New(), r, rule, n, settings, false, false)
	require.NoError(t, err)
	require.Len(t, deliveries, 1)
	assert.Equal(t, domain.ChannelPush, deliveries[0].Channel)
	assert.Equal(t, token, deliveries[0].TargetRef)
}

func TestBuildDeliveries_ChannelNotEnabled_Skipped(t *testing.T) {
	t.Parallel()
	svc := &RouterService{suppr: &stubSuppr{}, targets: &stubTargets{}}
	settings := &port.TenantSettings{
		EnabledChannels: []domain.Channel{domain.ChannelInApp}, // push NOT enabled
	}
	rule := &domain.CatalogRule{DefaultChannels: []domain.Channel{domain.ChannelPush}}
	n := &domain.Notification{ID: uuid.New(), CreatedAt: time.Now()}
	r := port.UserContact{UserID: uuid.New(), Status: "active"}

	deliveries, err := svc.buildDeliveries(context.Background(), uuid.New(), r, rule, n, settings, false, false)
	require.NoError(t, err)
	assert.Empty(t, deliveries, "push must be skipped when not in enabled channels")
}

// ── compile-time interface checks ─────────────────────────────────────────────

var _ port.NotificationRepository = (*stubNotifRepo)(nil)
var _ port.DeliveryRepository = (*stubDelivRepo)(nil)
var _ port.EventPublisher = (*stubEventPub)(nil)
var _ port.Cache = stubCache{}
var _ port.SuppressionRepository = (*stubSuppr)(nil)
var _ port.TargetResolver = (*stubTargets)(nil)
