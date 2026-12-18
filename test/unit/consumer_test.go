package unit_test

// consumer_test.go exercises the nine SQS consumer Handle() methods, the
// dedup.go processOnce helper, and the known_sources.go constants.
//
// All tests in this file are pure-unit (no Docker, no network, no DB).
// They drive the consumers through a *service.RouterService wired with a
// fake Inbox whose ProcessOnce behaviour is fully controlled by the test.
//
// Design note: RouterService is a concrete struct, not an interface, so we
// cannot swap it out. Instead we wire it with a fakeInbox whose ProcessOnce
// method ignores the fn callback and returns whatever the test configures.
// This lets us exercise:
//   - processOnce returning nil      → fakeInbox returns (false, nil) with fn skipped
//   - processOnce returning nil      → fakeInbox returns (true, nil)  → ErrDedup path
//   - processOnce propagating error  → fakeInbox returns (false, err)
//
// The envelope must carry a valid TenantID (UUID) so that resolveTenantID in
// RouterService does not short-circuit with an ack-as-no-op before calling the
// inbox.

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/inbound/consumer"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/service"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
)

// ── fakeInbox ─────────────────────────────────────────────────────────────────

// fakeInbox implements port.Inbox. ProcessOnce records the call metadata and
// returns the pre-configured (duplicate, err) pair without calling fn.
// Setting callFn=true makes it call fn so tests can verify callback paths.
type fakeInbox struct {
	duplicate bool
	err       error
	callFn    bool

	calls []inboxCall
}

// Compile-time guard: fakeInbox must satisfy port.Inbox.
var _ port.Inbox = (*fakeInbox)(nil)

type inboxCall struct {
	consumer  string
	eventID   string
	eventType string
}

func (s *fakeInbox) ProcessOnce(ctx context.Context, consumerName, eventID, eventType string, fn func(txCtx context.Context) error) (bool, error) {
	s.calls = append(s.calls, inboxCall{
		consumer:  consumerName,
		eventID:   eventID,
		eventType: eventType,
	})
	if s.err != nil {
		return false, s.err
	}
	if s.callFn && fn != nil {
		if err := fn(ctx); err != nil {
			return false, err
		}
	}
	return s.duplicate, nil
}

// ── helpers ───────────────────────────────────────────────────────────────────

// newRouterSvc constructs a *service.RouterService wired with a fake inbox.
// All other port dependencies are left nil — they are never reached when the
// fakeInbox does not call fn.
func newRouterSvc(inbox *fakeInbox) *service.RouterService {
	return service.New(service.Config{
		Inbox: inbox,
	})
}

// newEnv builds a minimal events.Envelope[json.RawMessage] with a valid
// tenant_id so resolveTenantID does not ack-as-no-op.
func newEnv(eventType string) events.Envelope[json.RawMessage] {
	return events.Envelope[json.RawMessage]{
		ID:        "evt-" + eventType,
		Type:      eventType,
		Source:    "test",
		TenantID:  "00000000-0000-0000-0000-000000000001",
		Timestamp: time.Now().UTC(),
		Payload:   json.RawMessage(`{}`),
	}
}

// ── auth consumer ──────────────────────────────────────────────────────────────

func TestAuthConsumer_Handle_EachKnownEventType(t *testing.T) {
	t.Parallel()
	knownTypes := []string{"PasswordReset", "MFAEnrolled", "AccountLockedOut"}
	for _, evtType := range knownTypes {
		evtType := evtType
		t.Run(evtType, func(t *testing.T) {
			t.Parallel()
			inbox := &fakeInbox{duplicate: false, err: nil}
			svc := newRouterSvc(inbox)
			c := consumer.NewAuthConsumer(svc, nil)
			env := newEnv(evtType)

			err := c.Handle(context.Background(), env)

			require.NoError(t, err)
			require.Len(t, inbox.calls, 1, "processOnce should have called inbox.ProcessOnce once")
			assert.Equal(t, evtType, inbox.calls[0].eventType)
		})
	}
}

func TestAuthConsumer_Handle_KnownTypes(t *testing.T) {
	t.Parallel()
	knownTypes := []string{"PasswordReset", "MFAEnrolled", "AccountLockedOut"}
	for _, evtType := range knownTypes {
		evtType := evtType
		t.Run(evtType, func(t *testing.T) {
			t.Parallel()
			inbox := &fakeInbox{duplicate: false, err: nil}
			svc := newRouterSvc(inbox)
			c := consumer.NewAuthConsumer(svc, nil)
			env := newEnv(evtType)

			err := c.Handle(context.Background(), env)

			require.NoError(t, err)
			require.Len(t, inbox.calls, 1, "processOnce should have called inbox.ProcessOnce once")
			assert.Equal(t, evtType, inbox.calls[0].eventType)
		})
	}
}

func TestAuthConsumer_Handle_UnknownType(t *testing.T) {
	t.Parallel()
	inbox := &fakeInbox{duplicate: false, err: nil}
	svc := newRouterSvc(inbox)
	c := consumer.NewAuthConsumer(svc, nil)
	env := newEnv("UnknownAuthEvent")

	err := c.Handle(context.Background(), env)

	// ackUnknown calls processOnce internally, so inbox is still hit once and
	// Handle returns nil.
	require.NoError(t, err)
	require.Len(t, inbox.calls, 1)
}

// ── BillingConsumer ───────────────────────────────────────────────────────────

func TestBillingConsumer_Handle_KnownTypes(t *testing.T) {
	t.Parallel()
	knownTypes := []string{
		"TenantPaymentPastDue",
		"TenantSubscriptionCancelled",
		"TenantReactivated",
		"TenantPlanChanged",
		"TenantSeatsChanged",
		"TenantQuotaWarning",
		"TenantQuotaExceeded",
		"TenantQuotaRestored",
	}
	for _, evtType := range knownTypes {
		evtType := evtType
		t.Run(evtType, func(t *testing.T) {
			t.Parallel()
			inbox := &fakeInbox{duplicate: false, err: nil}
			svc := newRouterSvc(inbox)
			c := consumer.NewBillingConsumer(svc, nil)
			env := newEnv(evtType)

			err := c.Handle(context.Background(), env)

			require.NoError(t, err)
			require.Len(t, inbox.calls, 1)
			assert.Equal(t, evtType, inbox.calls[0].eventType)
		})
	}
}

func TestBillingConsumer_Handle_UnknownType(t *testing.T) {
	t.Parallel()
	inbox := &fakeInbox{duplicate: false, err: nil}
	svc := newRouterSvc(inbox)
	c := consumer.NewBillingConsumer(svc, nil)
	env := newEnv("BillingEventDoesNotExist")

	err := c.Handle(context.Background(), env)

	require.NoError(t, err)
	require.Len(t, inbox.calls, 1)
}

// ── DelegationConsumer ────────────────────────────────────────────────────────

func TestDelegationConsumer_Handle_KnownTypes(t *testing.T) {
	t.Parallel()
	knownTypes := []string{
		"DelegationStarted",
		"DelegationEnded",
		"DelegationReviewRequested",
		"DelegationEscalationRequested",
	}
	for _, evtType := range knownTypes {
		evtType := evtType
		t.Run(evtType, func(t *testing.T) {
			t.Parallel()
			inbox := &fakeInbox{duplicate: false, err: nil}
			svc := newRouterSvc(inbox)
			c := consumer.NewDelegationConsumer(svc, nil)
			env := newEnv(evtType)

			err := c.Handle(context.Background(), env)

			require.NoError(t, err)
			require.Len(t, inbox.calls, 1)
			assert.Equal(t, evtType, inbox.calls[0].eventType)
		})
	}
}

func TestDelegationConsumer_Handle_UnknownType(t *testing.T) {
	t.Parallel()
	inbox := &fakeInbox{duplicate: false, err: nil}
	svc := newRouterSvc(inbox)
	c := consumer.NewDelegationConsumer(svc, nil)
	env := newEnv("DelegationNotAReal")

	err := c.Handle(context.Background(), env)

	require.NoError(t, err)
	require.Len(t, inbox.calls, 1)
}

// ── LLMConsumer ───────────────────────────────────────────────────────────────

func TestLLMConsumer_Handle_KnownTypes(t *testing.T) {
	t.Parallel()
	knownTypes := []string{
		"OutlineReady",
		"GenerationCompleted",
		"GenerationFailed",
		"GenerationSuspended",
		"ArtefactRegenerated",
	}
	for _, evtType := range knownTypes {
		evtType := evtType
		t.Run(evtType, func(t *testing.T) {
			t.Parallel()
			inbox := &fakeInbox{duplicate: false, err: nil}
			svc := newRouterSvc(inbox)
			c := consumer.NewLLMConsumer(svc, nil)
			env := newEnv(evtType)

			err := c.Handle(context.Background(), env)

			require.NoError(t, err)
			require.Len(t, inbox.calls, 1)
			assert.Equal(t, evtType, inbox.calls[0].eventType)
		})
	}
}

func TestLLMConsumer_Handle_UnknownType(t *testing.T) {
	t.Parallel()
	inbox := &fakeInbox{duplicate: false, err: nil}
	svc := newRouterSvc(inbox)
	c := consumer.NewLLMConsumer(svc, nil)
	env := newEnv("LLMEventUnknown")

	err := c.Handle(context.Background(), env)

	require.NoError(t, err)
	require.Len(t, inbox.calls, 1)
}

// ── MembershipConsumer ────────────────────────────────────────────────────────

func TestMembershipConsumer_Handle_KnownTypes(t *testing.T) {
	t.Parallel()
	knownTypes := []string{
		"DeptMembershipGranted",
		"DeptMembershipRevoked",
		"DeptMembershipLevelChanged",
		"TenantRoleGranted",
		"TenantRoleRevoked",
		"MembershipRevoked",
		"UserProvisioned",
	}
	for _, evtType := range knownTypes {
		evtType := evtType
		t.Run(evtType, func(t *testing.T) {
			t.Parallel()
			inbox := &fakeInbox{duplicate: false, err: nil}
			svc := newRouterSvc(inbox)
			c := consumer.NewMembershipConsumer(svc, nil)
			env := newEnv(evtType)

			err := c.Handle(context.Background(), env)

			require.NoError(t, err)
			require.Len(t, inbox.calls, 1)
			assert.Equal(t, evtType, inbox.calls[0].eventType)
		})
	}
}

func TestMembershipConsumer_Handle_UnknownType(t *testing.T) {
	t.Parallel()
	inbox := &fakeInbox{duplicate: false, err: nil}
	svc := newRouterSvc(inbox)
	c := consumer.NewMembershipConsumer(svc, nil)
	env := newEnv("MembershipUnknownEvent")

	err := c.Handle(context.Background(), env)

	require.NoError(t, err)
	require.Len(t, inbox.calls, 1)
}

// ── TenantConsumer ────────────────────────────────────────────────────────────

func TestTenantConsumer_Handle_KnownTypes(t *testing.T) {
	t.Parallel()
	knownTypes := []string{
		"TrialStarted",
		"TenantSuspended",
		"TenantReactivated",
	}
	for _, evtType := range knownTypes {
		evtType := evtType
		t.Run(evtType, func(t *testing.T) {
			t.Parallel()
			inbox := &fakeInbox{duplicate: false, err: nil}
			svc := newRouterSvc(inbox)
			c := consumer.NewTenantConsumer(svc, nil)
			env := newEnv(evtType)

			err := c.Handle(context.Background(), env)

			require.NoError(t, err)
			require.Len(t, inbox.calls, 1)
			assert.Equal(t, evtType, inbox.calls[0].eventType)
		})
	}
}

func TestTenantConsumer_Handle_UnknownType(t *testing.T) {
	t.Parallel()
	inbox := &fakeInbox{duplicate: false, err: nil}
	svc := newRouterSvc(inbox)
	c := consumer.NewTenantConsumer(svc, nil)
	env := newEnv("TenantUnknownEvent")

	err := c.Handle(context.Background(), env)

	require.NoError(t, err)
	require.Len(t, inbox.calls, 1)
}

// ── TenderConsumer ────────────────────────────────────────────────────────────

func TestTenderConsumer_Handle_KnownTypes(t *testing.T) {
	t.Parallel()
	knownTypes := []string{
		"TenderReceived",
		"TenderWon",
		"TenderLost",
		"TenderDeadlineApproaching",
		"TenderDeadlineChanged",
		"TenderAddendumPublished",
		"TenderAccessGranted",
		"TenderAccessRevoked",
		"TenderDecisionRecorded",
		"TenderSubmissionReceived",
		"TenderClarificationRequested",
		"TenderClarificationAnswered",
		"TenderGrantAwarded",
		"TenderStageChanged",
		"TenderRecommendationAdded",
		"TenderExportReady",
	}
	for _, evtType := range knownTypes {
		evtType := evtType
		t.Run(evtType, func(t *testing.T) {
			t.Parallel()
			inbox := &fakeInbox{duplicate: false, err: nil}
			svc := newRouterSvc(inbox)
			c := consumer.NewTenderConsumer(svc, nil)
			env := newEnv(evtType)

			err := c.Handle(context.Background(), env)

			require.NoError(t, err)
			require.Len(t, inbox.calls, 1)
			assert.Equal(t, evtType, inbox.calls[0].eventType)
		})
	}
}

func TestTenderConsumer_Handle_UnknownType(t *testing.T) {
	t.Parallel()
	inbox := &fakeInbox{duplicate: false, err: nil}
	svc := newRouterSvc(inbox)
	c := consumer.NewTenderConsumer(svc, nil)
	env := newEnv("TenderUnknownEvent")

	err := c.Handle(context.Background(), env)

	require.NoError(t, err)
	require.Len(t, inbox.calls, 1)
}

// ── UserConsumer ──────────────────────────────────────────────────────────────

func TestUserConsumer_Handle_KnownTypes(t *testing.T) {
	t.Parallel()
	t.Run("UserUpdated", func(t *testing.T) {
		t.Parallel()
		inbox := &fakeInbox{duplicate: false, err: nil}
		svc := newRouterSvc(inbox)
		c := consumer.NewUserConsumer(svc, nil)
		env := newEnv("UserUpdated")

		err := c.Handle(context.Background(), env)

		require.NoError(t, err)
		require.Len(t, inbox.calls, 1)
		assert.Equal(t, "UserUpdated", inbox.calls[0].eventType)
	})
}

func TestUserConsumer_Handle_UnknownType(t *testing.T) {
	t.Parallel()
	inbox := &fakeInbox{duplicate: false, err: nil}
	svc := newRouterSvc(inbox)
	c := consumer.NewUserConsumer(svc, nil)
	env := newEnv("UserDeleted")

	err := c.Handle(context.Background(), env)

	require.NoError(t, err)
	require.Len(t, inbox.calls, 1)
}

// ── WorkflowConsumer ──────────────────────────────────────────────────────────

func TestWorkflowConsumer_Handle_KnownTypes(t *testing.T) {
	t.Parallel()
	knownTypes := []string{
		"WorkflowTaskCreated",
		"WorkflowTaskReassigned",
		"WorkflowTaskSLABreached",
		"WorkflowTaskFinished",
		"WorkflowTaskDeferred",
	}
	for _, evtType := range knownTypes {
		evtType := evtType
		t.Run(evtType, func(t *testing.T) {
			t.Parallel()
			inbox := &fakeInbox{duplicate: false, err: nil}
			svc := newRouterSvc(inbox)
			c := consumer.NewWorkflowConsumer(svc, nil)
			env := newEnv(evtType)

			err := c.Handle(context.Background(), env)

			require.NoError(t, err)
			require.Len(t, inbox.calls, 1)
			assert.Equal(t, evtType, inbox.calls[0].eventType)
		})
	}
}

func TestWorkflowConsumer_Handle_UnknownType(t *testing.T) {
	t.Parallel()
	inbox := &fakeInbox{duplicate: false, err: nil}
	svc := newRouterSvc(inbox)
	c := consumer.NewWorkflowConsumer(svc, nil)
	env := newEnv("WorkflowUnknownEvent")

	err := c.Handle(context.Background(), env)

	require.NoError(t, err)
	require.Len(t, inbox.calls, 1)
}

// TestAllConsumers_UnknownEventType_AckedAsNoOp is a table-driven test that
// verifies every one of the 9 consumers silently acks an unknown event type
// (returns nil, hits inbox exactly once).
func TestAllConsumers_UnknownEventType_AckedAsNoOp(t *testing.T) {
	t.Parallel()

	type consumerCase struct {
		name    string
		factory func(svc *service.RouterService) interface {
			Handle(context.Context, events.Envelope[json.RawMessage]) error
		}
	}

	cases := []consumerCase{
		{
			name: "auth",
			factory: func(svc *service.RouterService) interface {
				Handle(context.Context, events.Envelope[json.RawMessage]) error
			} {
				return consumer.NewAuthConsumer(svc, nil)
			},
		},
		{
			name: "billing",
			factory: func(svc *service.RouterService) interface {
				Handle(context.Context, events.Envelope[json.RawMessage]) error
			} {
				return consumer.NewBillingConsumer(svc, nil)
			},
		},
		{
			name: "delegation",
			factory: func(svc *service.RouterService) interface {
				Handle(context.Context, events.Envelope[json.RawMessage]) error
			} {
				return consumer.NewDelegationConsumer(svc, nil)
			},
		},
		{
			name: "llm",
			factory: func(svc *service.RouterService) interface {
				Handle(context.Context, events.Envelope[json.RawMessage]) error
			} {
				return consumer.NewLLMConsumer(svc, nil)
			},
		},
		{
			name: "membership",
			factory: func(svc *service.RouterService) interface {
				Handle(context.Context, events.Envelope[json.RawMessage]) error
			} {
				return consumer.NewMembershipConsumer(svc, nil)
			},
		},
		{
			name: "tenant",
			factory: func(svc *service.RouterService) interface {
				Handle(context.Context, events.Envelope[json.RawMessage]) error
			} {
				return consumer.NewTenantConsumer(svc, nil)
			},
		},
		{
			name: "tender",
			factory: func(svc *service.RouterService) interface {
				Handle(context.Context, events.Envelope[json.RawMessage]) error
			} {
				return consumer.NewTenderConsumer(svc, nil)
			},
		},
		{
			name: "user",
			factory: func(svc *service.RouterService) interface {
				Handle(context.Context, events.Envelope[json.RawMessage]) error
			} {
				return consumer.NewUserConsumer(svc, nil)
			},
		},
		{
			name: "workflow",
			factory: func(svc *service.RouterService) interface {
				Handle(context.Context, events.Envelope[json.RawMessage]) error
			} {
				return consumer.NewWorkflowConsumer(svc, nil)
			},
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			inbox := &fakeInbox{duplicate: false, err: nil}
			svc := newRouterSvc(inbox)
			c := tc.factory(svc)
			env := newEnv("CompletelyUnknownEventType")

			err := c.Handle(context.Background(), env)

			require.NoError(t, err, "consumer %s must ack unknown event types as no-op", tc.name)
			require.Len(t, inbox.calls, 1, "consumer %s must call inbox exactly once for unknown events", tc.name)
		})
	}
}

// ── dedup behaviour ────────────────────────────────────────────────────────────

// TestProcessOnce_NilOnSuccess asserts that Handle returns nil when
// ProcessEvent succeeds (inbox returns duplicate=false, err=nil).
func TestProcessOnce_NilOnSuccess(t *testing.T) {
	t.Parallel()
	// fakeInbox: not duplicate, no error → ProcessEvent returns nil.
	inbox := &fakeInbox{duplicate: false, err: nil}
	svc := newRouterSvc(inbox)
	c := consumer.NewAuthConsumer(svc, nil)

	err := c.Handle(context.Background(), newEnv("PasswordReset"))

	require.NoError(t, err)
	assert.Len(t, inbox.calls, 1)
}

// TestProcessOnce_NilOnErrDedup asserts that Handle returns nil and silently
// acks when the inbox reports a duplicate (DEDUP-1). The metrics.IncDuplicate
// call is a no-op in tests (Prometheus vars are nil) so there is no panic.
func TestProcessOnce_NilOnErrDedup(t *testing.T) {
	t.Parallel()
	// fakeInbox: duplicate=true → ProcessEvent returns domain.ErrDedup.
	inbox := &fakeInbox{duplicate: true, err: nil}
	svc := newRouterSvc(inbox)
	c := consumer.NewAuthConsumer(svc, nil)

	err := c.Handle(context.Background(), newEnv("MFAEnrolled"))

	// processOnce converts ErrDedup to nil — the message is silently acked.
	require.NoError(t, err)
	assert.Len(t, inbox.calls, 1)
}

// TestProcessOnce_PropagatesOtherErrors asserts that Handle propagates any
// non-ErrDedup error returned by ProcessEvent so platform-events retries it.
func TestProcessOnce_PropagatesOtherErrors(t *testing.T) {
	t.Parallel()
	boom := errors.New("transient db error")
	inbox := &fakeInbox{duplicate: false, err: boom}
	svc := newRouterSvc(inbox)
	c := consumer.NewAuthConsumer(svc, nil)

	err := c.Handle(context.Background(), newEnv("AccountLockedOut"))

	require.Error(t, err)
	assert.True(t, errors.Is(err, boom), "expected the original error to be wrapped or returned")
}

// TestProcessOnce_ErrDedupIsNotPropagated makes the same assertion as
// TestProcessOnce_NilOnErrDedup but via a BillingConsumer to confirm the
// behaviour is not consumer-specific.
func TestProcessOnce_ErrDedupIsNotPropagated(t *testing.T) {
	t.Parallel()
	inbox := &fakeInbox{duplicate: true, err: nil}
	svc := newRouterSvc(inbox)
	c := consumer.NewBillingConsumer(svc, nil)

	err := c.Handle(context.Background(), newEnv("TenantPaymentPastDue"))

	require.NoError(t, err)
}

// TestProcessOnce_PropagatesErrorFromLLMConsumer confirms error propagation
// for a different consumer so the test is not tied to auth alone.
func TestProcessOnce_PropagatesErrorFromLLMConsumer(t *testing.T) {
	t.Parallel()
	sentinel := errors.New("sentinel-llm-error")
	inbox := &fakeInbox{duplicate: false, err: sentinel}
	svc := newRouterSvc(inbox)
	c := consumer.NewLLMConsumer(svc, nil)

	err := c.Handle(context.Background(), newEnv("GenerationCompleted"))

	require.Error(t, err)
	assert.True(t, errors.Is(err, sentinel))
}

// ── Handle with no TenantID (ack-as-no-op path) ──────────────────────────────

// TestHandle_MissingTenantID verifies that an envelope without a tenant_id
// extension is acked silently (ProcessEvent returns nil without calling inbox).
// This covers the resolveTenantID early-return in RouterService.ProcessEvent.
func TestHandle_MissingTenantID(t *testing.T) {
	t.Parallel()
	inbox := &fakeInbox{duplicate: false, err: nil}
	svc := newRouterSvc(inbox)
	c := consumer.NewAuthConsumer(svc, nil)

	env := events.Envelope[json.RawMessage]{
		ID:        "evt-no-tenant",
		Type:      "PasswordReset",
		Source:    "test",
		TenantID:  "", // deliberately empty
		Timestamp: time.Now().UTC(),
		Payload:   json.RawMessage(`{}`),
	}

	err := c.Handle(context.Background(), env)

	// No tenant → acked as no-op; inbox is never called.
	require.NoError(t, err)
	assert.Empty(t, inbox.calls, "inbox should not be called when tenant_id is missing")
}

// ── known_sources constants ─────────────────────────────────────────────────

// knownSourceConstants is a snapshot of the exported constants in known_sources.go.
// Tests assert each is non-empty and that all are distinct strings.
//
// We import the consumer package to reach the constants; they are package-level
// const (not exported via the consumer types), so we reference them directly.
func TestKnownSources_NonEmpty(t *testing.T) {
	t.Parallel()
	sources := []struct {
		name  string
		value string
	}{
		{"SourceIAMAuth", consumer.SourceIAMAuth},
		{"SourceIAMMembership", consumer.SourceIAMMembership},
		{"SourceIAMTenant", consumer.SourceIAMTenant},
		{"SourceIAMUser", consumer.SourceIAMUser},
		{"SourceIAMDelegation", consumer.SourceIAMDelegation},
		{"SourceWorkflow", consumer.SourceWorkflow},
		{"SourceTender", consumer.SourceTender},
		{"SourceCommercialBilling", consumer.SourceCommercialBilling},
		{"SourceCommercialUsageMetering", consumer.SourceCommercialUsageMetering},
		{"SourceLLM", consumer.SourceLLM},
	}

	for _, s := range sources {
		s := s
		t.Run(s.name, func(t *testing.T) {
			t.Parallel()
			assert.NotEmpty(t, s.value, "source constant %s must not be empty", s.name)
		})
	}
}

// TestKnownSources_Distinct asserts that no two conceptually-different sources
// share the same string value. SourceIAMTenant sharing "iam-org-membership"
// with SourceIAMMembership is intentional (they publish to the same bus) —
// this test does NOT assert global uniqueness but rather documents which values
// are intentionally shared.
//
// The authoritative intent: every source that maps to a distinct upstream
// service team should have a distinct string. Unknown-event forward-compat
// routing is not broken by collisions between tenant/membership because both
// queues are consumed independently.
func TestKnownSources_Distinct_ExceptIntentionalCollisions(t *testing.T) {
	t.Parallel()

	// Groups of sources that intentionally share the same value because they
	// come from the same upstream service. Any value appearing outside these
	// groups and duplicated is a bug.
	intentionalShared := map[string]bool{
		consumer.SourceIAMMembership: true, // shared with SourceIAMTenant
	}

	type entry struct {
		name  string
		value string
	}
	sources := []entry{
		{"SourceIAMAuth", consumer.SourceIAMAuth},
		{"SourceIAMUser", consumer.SourceIAMUser},
		{"SourceIAMDelegation", consumer.SourceIAMDelegation},
		{"SourceWorkflow", consumer.SourceWorkflow},
		{"SourceTender", consumer.SourceTender},
		{"SourceCommercialBilling", consumer.SourceCommercialBilling},
		{"SourceCommercialUsageMetering", consumer.SourceCommercialUsageMetering},
		{"SourceLLM", consumer.SourceLLM},
	}

	seen := make(map[string]string) // value → first name
	for _, s := range sources {
		if first, dup := seen[s.value]; dup && !intentionalShared[s.value] {
			t.Errorf("SourceIAM constant collision: %s and %s share value %q — add to intentionalShared if deliberate", first, s.name, s.value)
		}
		seen[s.value] = s.name
	}
}

// TestKnownSources_ErrDedupSentinel documents that domain.ErrDedup is a
// non-nil sentinel (defensive sanity check for the dedup path).
func TestKnownSources_ErrDedupSentinel(t *testing.T) {
	t.Parallel()
	assert.NotNil(t, domain.ErrDedup)
	assert.NotEmpty(t, domain.ErrDedup.Error())
}

// TestKnownSources_AllDistinctNonEmpty verifies that every source constant is a
// non-empty string and that no two constants from distinct upstream services
// share the same value. Constants that intentionally share a value (because
// they map to the same upstream service bus) are listed in intentionalShared.
func TestKnownSources_AllDistinctNonEmpty(t *testing.T) {
	t.Parallel()

	all := []struct {
		name  string
		value string
	}{
		{"SourceIAMAuth", consumer.SourceIAMAuth},
		{"SourceIAMMembership", consumer.SourceIAMMembership},
		{"SourceIAMTenant", consumer.SourceIAMTenant},
		{"SourceIAMUser", consumer.SourceIAMUser},
		{"SourceIAMDelegation", consumer.SourceIAMDelegation},
		{"SourceWorkflow", consumer.SourceWorkflow},
		{"SourceTender", consumer.SourceTender},
		{"SourceCommercialBilling", consumer.SourceCommercialBilling},
		{"SourceCommercialUsageMetering", consumer.SourceCommercialUsageMetering},
		{"SourceLLM", consumer.SourceLLM},
	}

	// Values intentionally shared because they originate from the same upstream
	// service bus (SourceIAMMembership and SourceIAMTenant both use the IAM
	// membership topic).
	intentionalShared := map[string]bool{
		consumer.SourceIAMMembership: true,
	}

	seen := make(map[string]string) // value → first constant name
	for _, s := range all {
		assert.NotEmpty(t, s.value, "source constant %s must not be empty", s.name)
		if first, dup := seen[s.value]; dup && !intentionalShared[s.value] {
			t.Errorf("unexpected collision: %s and %s both have value %q — add to intentionalShared if deliberate", first, s.name, s.value)
		}
		seen[s.value] = s.name
	}
}
