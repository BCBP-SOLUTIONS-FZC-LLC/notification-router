package unit_test

import (
	"testing"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// NewNotificationID (IDEMP-1)
// ---------------------------------------------------------------------------

func TestNewNotificationID_Deterministic(t *testing.T) {
	t.Parallel()

	sourceID := uuid.MustParse("11111111-1111-1111-1111-111111111111")
	userID := uuid.MustParse("22222222-2222-2222-2222-222222222222")
	typeCode := "auth.password_reset"

	id1 := domain.NewNotificationID(sourceID, userID, typeCode)
	id2 := domain.NewNotificationID(sourceID, userID, typeCode)

	assert.Equal(t, id1, id2, "same inputs must always produce the same UUIDv5")
	assert.NotEqual(t, uuid.Nil, id1, "result must not be uuid.Nil")
}

func TestNewNotificationID_DifferentInputsDifferentIDs(t *testing.T) {
	t.Parallel()

	sourceID := uuid.MustParse("aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	userA := uuid.MustParse("bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")
	userB := uuid.MustParse("cccccccc-cccc-cccc-cccc-cccccccccccc")
	typeCode := "auth.password_reset"

	tests := []struct {
		name  string
		srcA  uuid.UUID
		userA uuid.UUID
		typeA string
		srcB  uuid.UUID
		userB uuid.UUID
		typeB string
	}{
		{
			name: "different_user_id",
			srcA: sourceID, userA: userA, typeA: typeCode,
			srcB: sourceID, userB: userB, typeB: typeCode,
		},
		{
			name: "different_source_event_id",
			srcA: sourceID, userA: userA, typeA: typeCode,
			srcB: uuid.MustParse("dddddddd-dddd-dddd-dddd-dddddddddddd"), userB: userA, typeB: typeCode,
		},
		{
			name: "different_type_code",
			srcA: sourceID, userA: userA, typeA: typeCode,
			srcB: sourceID, userB: userA, typeB: "auth.mfa_enrolled",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			idA := domain.NewNotificationID(tc.srcA, tc.userA, tc.typeA)
			idB := domain.NewNotificationID(tc.srcB, tc.userB, tc.typeB)
			assert.NotEqual(t, idA, idB, "different inputs must produce different IDs")
		})
	}
}

func TestNewNotificationID_IsVersion5(t *testing.T) {
	t.Parallel()

	id := domain.NewNotificationID(
		uuid.MustParse("11111111-1111-1111-1111-111111111111"),
		uuid.MustParse("22222222-2222-2222-2222-222222222222"),
		"auth.password_reset",
	)

	// UUID version 5 is encoded in bits 12-15 of the time_hi_and_version field.
	assert.Equal(t, byte(5), id[6]>>4, "NewNotificationID must produce a version-5 UUID")
}

// ---------------------------------------------------------------------------
// NewDeliveryID (IDEMP-2)
// ---------------------------------------------------------------------------

func TestNewDeliveryID_Deterministic(t *testing.T) {
	t.Parallel()

	notifID := uuid.MustParse("33333333-3333-3333-3333-333333333333")
	channel := domain.ChannelEmail
	target := "user@example.com"

	id1 := domain.NewDeliveryID(notifID, channel, target)
	id2 := domain.NewDeliveryID(notifID, channel, target)

	assert.Equal(t, id1, id2, "same inputs must always produce the same UUIDv5")
	assert.NotEqual(t, uuid.Nil, id1, "result must not be uuid.Nil")
}

func TestNewDeliveryID_DifferentInputsDifferentIDs(t *testing.T) {
	t.Parallel()

	notifID := uuid.MustParse("33333333-3333-3333-3333-333333333333")
	altID := uuid.MustParse("44444444-4444-4444-4444-444444444444")

	tests := []struct {
		name    string
		notifA  uuid.UUID
		chanA   domain.Channel
		targetA string
		notifB  uuid.UUID
		chanB   domain.Channel
		targetB string
	}{
		{
			name:   "different_notification_id",
			notifA: notifID, chanA: domain.ChannelEmail, targetA: "a@example.com",
			notifB: altID, chanB: domain.ChannelEmail, targetB: "a@example.com",
		},
		{
			name:   "different_channel",
			notifA: notifID, chanA: domain.ChannelEmail, targetA: "a@example.com",
			notifB: notifID, chanB: domain.ChannelPush, targetB: "a@example.com",
		},
		{
			name:   "different_target_ref",
			notifA: notifID, chanA: domain.ChannelEmail, targetA: "a@example.com",
			notifB: notifID, chanB: domain.ChannelEmail, targetB: "b@example.com",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			idA := domain.NewDeliveryID(tc.notifA, tc.chanA, tc.targetA)
			idB := domain.NewDeliveryID(tc.notifB, tc.chanB, tc.targetB)
			assert.NotEqual(t, idA, idB, "different inputs must produce different IDs")
		})
	}
}

func TestNewDeliveryID_IsVersion5(t *testing.T) {
	t.Parallel()

	id := domain.NewDeliveryID(
		uuid.MustParse("33333333-3333-3333-3333-333333333333"),
		domain.ChannelEmail,
		"user@example.com",
	)

	assert.Equal(t, byte(5), id[6]>>4, "NewDeliveryID must produce a version-5 UUID")
}

func TestNewDeliveryID_IndependentFromNotificationID(t *testing.T) {
	t.Parallel()

	// Delivery IDs and notification IDs for the same underlying data must differ.
	sourceID := uuid.MustParse("11111111-1111-1111-1111-111111111111")
	userID := uuid.MustParse("22222222-2222-2222-2222-222222222222")
	typeCode := "auth.password_reset"

	notifID := domain.NewNotificationID(sourceID, userID, typeCode)
	delivID := domain.NewDeliveryID(notifID, domain.ChannelEmail, "user@example.com")

	assert.NotEqual(t, notifID, delivID, "notification and delivery IDs must be distinct")
}

// ---------------------------------------------------------------------------
// TopicForEvent
// ---------------------------------------------------------------------------

func TestTopicForEvent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		eventType     string
		expectedTopic string
	}{
		// Dispatch events → notification-dispatch
		{domain.EventTypeEmailDeliveryRequested, domain.TopicNotificationDispatch},
		{domain.EventTypePushDeliveryRequested, domain.TopicNotificationDispatch},
		{domain.EventTypeSlackDeliveryRequested, domain.TopicNotificationDispatch},
		{domain.EventTypeTeamsDeliveryRequested, domain.TopicNotificationDispatch},
		// Notification events → notification.events
		{domain.EventTypeNotificationCreated, domain.TopicNotificationEvents},
		{domain.EventTypeNotificationRead, domain.TopicNotificationEvents},
		{domain.EventTypeNotificationDeliveryFailed, domain.TopicNotificationEvents},
		// Unknown event type falls back to notification.events (default branch)
		{"UnknownEventType", domain.TopicNotificationEvents},
		{"", domain.TopicNotificationEvents},
	}

	for _, tc := range tests {
		t.Run(tc.eventType, func(t *testing.T) {
			t.Parallel()
			got := domain.TopicForEvent(tc.eventType)
			assert.Equal(t, tc.expectedTopic, got,
				"TopicForEvent(%q) should return %q", tc.eventType, tc.expectedTopic)
		})
	}
}

// ---------------------------------------------------------------------------
// IsProducedEvent
// ---------------------------------------------------------------------------

func TestIsProducedEvent_ProducedReturnTrue(t *testing.T) {
	t.Parallel()

	producedTypes := []string{
		domain.EventTypeNotificationCreated,
		domain.EventTypeNotificationRead,
		domain.EventTypeEmailDeliveryRequested,
		domain.EventTypePushDeliveryRequested,
		domain.EventTypeSlackDeliveryRequested,
		domain.EventTypeTeamsDeliveryRequested,
		domain.EventTypeNotificationDeliveryFailed,
	}

	for _, et := range producedTypes {
		t.Run(et, func(t *testing.T) {
			t.Parallel()
			assert.True(t, domain.IsProducedEvent(et),
				"IsProducedEvent(%q) should return true", et)
		})
	}
}

func TestIsProducedEvent_UnknownReturnFalse(t *testing.T) {
	t.Parallel()

	unknown := []string{
		"",
		"PasswordReset",
		"WorkflowTaskCreated",
		"TenderReceived",
		"notificationcreated",  // wrong case
		"notification_created", // wrong form
		"EmailDeliveryRequested.v2",
	}

	for _, et := range unknown {
		t.Run(et+"_unknown", func(t *testing.T) {
			t.Parallel()
			assert.False(t, domain.IsProducedEvent(et),
				"IsProducedEvent(%q) should return false for unknown event type", et)
		})
	}
}

// ---------------------------------------------------------------------------
// Urgency enum values
// ---------------------------------------------------------------------------

func TestUrgency_Values(t *testing.T) {
	t.Parallel()

	require.Equal(t, domain.Urgency("normal"), domain.UrgencyNormal)
	require.Equal(t, domain.Urgency("high"), domain.UrgencyHigh)
	require.Equal(t, domain.Urgency("critical"), domain.UrgencyCritical)
}

func TestUrgency_AllDistinct(t *testing.T) {
	t.Parallel()

	values := []domain.Urgency{
		domain.UrgencyNormal,
		domain.UrgencyHigh,
		domain.UrgencyCritical,
	}

	seen := make(map[domain.Urgency]struct{}, len(values))
	for _, v := range values {
		_, dup := seen[v]
		assert.False(t, dup, "urgency value %q appears more than once", v)
		seen[v] = struct{}{}
	}
}

// ---------------------------------------------------------------------------
// Channel enum values
// ---------------------------------------------------------------------------

func TestChannel_Values(t *testing.T) {
	t.Parallel()

	require.Equal(t, domain.Channel("in_app"), domain.ChannelInApp)
	require.Equal(t, domain.Channel("email"), domain.ChannelEmail)
	require.Equal(t, domain.Channel("push"), domain.ChannelPush)
	require.Equal(t, domain.Channel("slack"), domain.ChannelSlack)
	require.Equal(t, domain.Channel("teams"), domain.ChannelTeams)
}

func TestChannel_AllDistinct(t *testing.T) {
	t.Parallel()

	values := []domain.Channel{
		domain.ChannelInApp,
		domain.ChannelEmail,
		domain.ChannelPush,
		domain.ChannelSlack,
		domain.ChannelTeams,
	}

	seen := make(map[domain.Channel]struct{}, len(values))
	for _, v := range values {
		_, dup := seen[v]
		assert.False(t, dup, "channel value %q appears more than once", v)
		seen[v] = struct{}{}
	}
}

// ---------------------------------------------------------------------------
// DeliveryStatus enum values
// ---------------------------------------------------------------------------

func TestDeliveryStatus_Values(t *testing.T) {
	t.Parallel()

	require.Equal(t, domain.DeliveryStatus("pending"), domain.StatusPending)
	require.Equal(t, domain.DeliveryStatus("held"), domain.StatusHeld)
	require.Equal(t, domain.DeliveryStatus("sent"), domain.StatusSent)
	require.Equal(t, domain.DeliveryStatus("delivered"), domain.StatusDelivered)
	require.Equal(t, domain.DeliveryStatus("failed"), domain.StatusFailed)
	require.Equal(t, domain.DeliveryStatus("suppressed"), domain.StatusSuppressed)
	require.Equal(t, domain.DeliveryStatus("cancelled"), domain.StatusCancelled)
}

func TestDeliveryStatus_AllDistinct(t *testing.T) {
	t.Parallel()

	values := []domain.DeliveryStatus{
		domain.StatusPending,
		domain.StatusHeld,
		domain.StatusSent,
		domain.StatusDelivered,
		domain.StatusFailed,
		domain.StatusSuppressed,
		domain.StatusCancelled,
	}

	seen := make(map[domain.DeliveryStatus]struct{}, len(values))
	for _, v := range values {
		_, dup := seen[v]
		assert.False(t, dup, "delivery status value %q appears more than once", v)
		seen[v] = struct{}{}
	}
}

// ---------------------------------------------------------------------------
// RecipientSelector enum values
// ---------------------------------------------------------------------------

func TestRecipientSelector_Values(t *testing.T) {
	t.Parallel()

	require.Equal(t, domain.RecipientSelector("payload_user_id"), domain.SelectorPayloadUserID)
	require.Equal(t, domain.RecipientSelector("payload_recipient_ids"), domain.SelectorPayloadRecipientIDs)
	require.Equal(t, domain.RecipientSelector("role_roster"), domain.SelectorRoleRoster)
	require.Equal(t, domain.RecipientSelector("dept_roster"), domain.SelectorDeptRoster)
	require.Equal(t, domain.RecipientSelector("all_users"), domain.SelectorAllUsers)
	require.Equal(t, domain.RecipientSelector("billing_contact"), domain.SelectorBillingContact)
	require.Equal(t, domain.RecipientSelector("tender_context"), domain.SelectorTenderContext)
}

func TestRecipientSelector_AllDistinct(t *testing.T) {
	t.Parallel()

	values := []domain.RecipientSelector{
		domain.SelectorPayloadUserID,
		domain.SelectorPayloadRecipientIDs,
		domain.SelectorRoleRoster,
		domain.SelectorDeptRoster,
		domain.SelectorAllUsers,
		domain.SelectorBillingContact,
		domain.SelectorTenderContext,
	}

	seen := make(map[domain.RecipientSelector]struct{}, len(values))
	for _, v := range values {
		_, dup := seen[v]
		assert.False(t, dup, "recipient selector value %q appears more than once", v)
		seen[v] = struct{}{}
	}
}

// ---------------------------------------------------------------------------
// RecipientKind enum values
// ---------------------------------------------------------------------------

func TestRecipientKind_Values(t *testing.T) {
	t.Parallel()

	require.Equal(t, domain.RecipientKind("user"), domain.RecipientKindUser)
	require.Equal(t, domain.RecipientKind("address"), domain.RecipientKindAddress)
}

func TestRecipientKind_AllDistinct(t *testing.T) {
	t.Parallel()

	values := []domain.RecipientKind{
		domain.RecipientKindUser,
		domain.RecipientKindAddress,
	}

	seen := make(map[domain.RecipientKind]struct{}, len(values))
	for _, v := range values {
		_, dup := seen[v]
		assert.False(t, dup, "recipient kind value %q appears more than once", v)
		seen[v] = struct{}{}
	}
}

// ---------------------------------------------------------------------------
// Topic constants
// ---------------------------------------------------------------------------

func TestTopicConstants_Values(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "notification.events", domain.TopicNotificationEvents)
	assert.Equal(t, "notification-dispatch", domain.TopicNotificationDispatch)
	assert.NotEqual(t, domain.TopicNotificationEvents, domain.TopicNotificationDispatch,
		"the two SNS topic names must be distinct")
}

// ---------------------------------------------------------------------------
// Event type constant values — guard against typos / accidental renames
// ---------------------------------------------------------------------------

func TestEventTypeConstants_Values(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "NotificationCreated", domain.EventTypeNotificationCreated)
	assert.Equal(t, "NotificationRead", domain.EventTypeNotificationRead)
	assert.Equal(t, "EmailDeliveryRequested", domain.EventTypeEmailDeliveryRequested)
	assert.Equal(t, "PushDeliveryRequested", domain.EventTypePushDeliveryRequested)
	assert.Equal(t, "SlackDeliveryRequested", domain.EventTypeSlackDeliveryRequested)
	assert.Equal(t, "TeamsDeliveryRequested", domain.EventTypeTeamsDeliveryRequested)
	assert.Equal(t, "NotificationDeliveryFailed", domain.EventTypeNotificationDeliveryFailed)
}

func TestEventTypeConstants_AllDistinct(t *testing.T) {
	t.Parallel()

	values := []string{
		domain.EventTypeNotificationCreated,
		domain.EventTypeNotificationRead,
		domain.EventTypeEmailDeliveryRequested,
		domain.EventTypePushDeliveryRequested,
		domain.EventTypeSlackDeliveryRequested,
		domain.EventTypeTeamsDeliveryRequested,
		domain.EventTypeNotificationDeliveryFailed,
	}

	seen := make(map[string]struct{}, len(values))
	for _, v := range values {
		_, dup := seen[v]
		assert.False(t, dup, "event type constant %q appears more than once", v)
		seen[v] = struct{}{}
	}
}
