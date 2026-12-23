package service

// router_service_selectors_test.go — white-box unit tests for the helper
// functions added to router_service.go:
//   hasPrefix, recipientIDsFromPayload, deptIDFromPayload,
//   tenderIDFromPayload, parseUUIDList, encodeUUIDList, actorIDFromEnv,
//   applyUrgencyGate, loadContactsWithCache, resolveRecipients (new selectors).
//
// All tests are in-package (package service) so they can call unexported helpers.

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
)

// ── hasPrefix ────────────────────────────────────────────────────────────────

func TestHasPrefix_Match(t *testing.T) {
	t.Parallel()
	assert.True(t, hasPrefix("security.mfa_reset", "security."))
}

func TestHasPrefix_NoMatch(t *testing.T) {
	t.Parallel()
	assert.False(t, hasPrefix("billing.past_due", "work."))
}

func TestHasPrefix_EmptyString(t *testing.T) {
	t.Parallel()
	assert.False(t, hasPrefix("", "security."))
}

func TestHasPrefix_TooShort(t *testing.T) {
	t.Parallel()
	// "sec" is shorter than "security." (9 chars) — must return false.
	assert.False(t, hasPrefix("sec", "security."))
}

func TestHasPrefix_ExactMatch(t *testing.T) {
	t.Parallel()
	// String equals prefix exactly — returns true.
	assert.True(t, hasPrefix("billing.", "billing."))
}

func TestHasPrefix_EmptyPrefix(t *testing.T) {
	t.Parallel()
	// Empty prefix matches everything.
	assert.True(t, hasPrefix("any.thing", ""))
}

// ── recipientIDsFromPayload ───────────────────────────────────────────────────

func mkEnv(t *testing.T, payload string) events.Envelope[json.RawMessage] {
	t.Helper()
	return events.NewEnvelope("test.event", "test", json.RawMessage(payload))
}

func TestRecipientIDsFromPayload_AssigneeUserIDs(t *testing.T) {
	t.Parallel()
	id1 := uuid.New()
	id2 := uuid.New()
	env := mkEnv(t, fmt.Sprintf(`{"assignee_user_ids":[%q,%q]}`, id1, id2))

	ids, err := recipientIDsFromPayload(env)

	require.NoError(t, err)
	require.Len(t, ids, 2)
	assert.Equal(t, id1, ids[0])
	assert.Equal(t, id2, ids[1])
}

func TestRecipientIDsFromPayload_RecipientIDs(t *testing.T) {
	t.Parallel()
	id := uuid.New()
	env := mkEnv(t, fmt.Sprintf(`{"recipient_ids":[%q]}`, id))

	ids, err := recipientIDsFromPayload(env)

	require.NoError(t, err)
	require.Len(t, ids, 1)
	assert.Equal(t, id, ids[0])
}

func TestRecipientIDsFromPayload_UserIDs(t *testing.T) {
	t.Parallel()
	id := uuid.New()
	env := mkEnv(t, fmt.Sprintf(`{"user_ids":[%q]}`, id))

	ids, err := recipientIDsFromPayload(env)

	require.NoError(t, err)
	require.Len(t, ids, 1)
	assert.Equal(t, id, ids[0])
}

func TestRecipientIDsFromPayload_NoRecipientField_ReturnsError(t *testing.T) {
	t.Parallel()
	env := mkEnv(t, `{"other_field":"value"}`)

	_, err := recipientIDsFromPayload(env)

	require.Error(t, err)
}

func TestRecipientIDsFromPayload_InvalidJSON_ReturnsError(t *testing.T) {
	t.Parallel()
	// Craft an Envelope whose Payload is malformed JSON.
	env := events.Envelope[json.RawMessage]{
		ID:      uuid.NewString(),
		Type:    "test.event",
		Source:  "test",
		Payload: json.RawMessage(`{invalid`),
	}

	_, err := recipientIDsFromPayload(env)

	require.Error(t, err)
}

func TestRecipientIDsFromPayload_MixedValidInvalid_SkipsInvalid(t *testing.T) {
	t.Parallel()
	id := uuid.New()
	// One valid UUID, one non-UUID string — only the valid one is returned.
	env := mkEnv(t, fmt.Sprintf(`{"assignee_user_ids":[%q,"not-a-uuid"]}`, id))

	ids, err := recipientIDsFromPayload(env)

	require.NoError(t, err)
	require.Len(t, ids, 1)
	assert.Equal(t, id, ids[0])
}

func TestRecipientIDsFromPayload_AllInvalid_ReturnsError(t *testing.T) {
	t.Parallel()
	// All entries are non-UUIDs → ids slice is empty → function returns error.
	env := mkEnv(t, `{"assignee_user_ids":["bad","worse"]}`)

	_, err := recipientIDsFromPayload(env)

	require.Error(t, err)
}

// ── deptIDFromPayload ─────────────────────────────────────────────────────────

func TestDeptIDFromPayload_DeptID(t *testing.T) {
	t.Parallel()
	deptID := uuid.New()
	env := mkEnv(t, fmt.Sprintf(`{"dept_id":%q}`, deptID))

	got, err := deptIDFromPayload(env)

	require.NoError(t, err)
	assert.Equal(t, deptID, got)
}

func TestDeptIDFromPayload_DepartmentID(t *testing.T) {
	t.Parallel()
	deptID := uuid.New()
	env := mkEnv(t, fmt.Sprintf(`{"department_id":%q}`, deptID))

	got, err := deptIDFromPayload(env)

	require.NoError(t, err)
	assert.Equal(t, deptID, got)
}

func TestDeptIDFromPayload_NoDeptField_ReturnsError(t *testing.T) {
	t.Parallel()
	env := mkEnv(t, `{"other":"value"}`)

	_, err := deptIDFromPayload(env)

	require.Error(t, err)
}

func TestDeptIDFromPayload_InvalidUUID_ReturnsError(t *testing.T) {
	t.Parallel()
	env := mkEnv(t, `{"dept_id":"not-a-uuid"}`)

	_, err := deptIDFromPayload(env)

	require.Error(t, err)
}

// ── tenderIDFromPayload ───────────────────────────────────────────────────────

func TestTenderIDFromPayload_HappyPath(t *testing.T) {
	t.Parallel()
	tenderID := uuid.New()
	env := mkEnv(t, fmt.Sprintf(`{"tender_id":%q}`, tenderID))

	got, err := tenderIDFromPayload(env)

	require.NoError(t, err)
	assert.Equal(t, tenderID, got)
}

func TestTenderIDFromPayload_Missing_ReturnsError(t *testing.T) {
	t.Parallel()
	env := mkEnv(t, `{"other":"value"}`)

	_, err := tenderIDFromPayload(env)

	require.Error(t, err)
}

func TestTenderIDFromPayload_InvalidUUID_ReturnsError(t *testing.T) {
	t.Parallel()
	env := mkEnv(t, `{"tender_id":"not-a-uuid"}`)

	_, err := tenderIDFromPayload(env)

	require.Error(t, err)
}

// ── parseUUIDList ─────────────────────────────────────────────────────────────

func TestParseUUIDList_Valid(t *testing.T) {
	t.Parallel()
	id1 := uuid.New()
	id2 := uuid.New()
	s := fmt.Sprintf(`[%q,%q]`, id1, id2)

	ids, err := parseUUIDList(s)

	require.NoError(t, err)
	require.Len(t, ids, 2)
	assert.Equal(t, id1, ids[0])
	assert.Equal(t, id2, ids[1])
}

func TestParseUUIDList_Empty(t *testing.T) {
	t.Parallel()
	ids, err := parseUUIDList("[]")

	require.NoError(t, err)
	assert.Empty(t, ids)
}

func TestParseUUIDList_InvalidJSON_ReturnsError(t *testing.T) {
	t.Parallel()
	_, err := parseUUIDList("{notjson}")

	require.Error(t, err)
}

func TestParseUUIDList_MixedValidInvalid_SkipsInvalid(t *testing.T) {
	t.Parallel()
	id := uuid.New()
	s := fmt.Sprintf(`[%q,"bad-uuid"]`, id)

	ids, err := parseUUIDList(s)

	require.NoError(t, err)
	require.Len(t, ids, 1)
	assert.Equal(t, id, ids[0])
}

// ── encodeUUIDList ────────────────────────────────────────────────────────────

func TestEncodeUUIDList_TwoUUIDs(t *testing.T) {
	t.Parallel()
	id1 := uuid.New()
	id2 := uuid.New()

	encoded, err := encodeUUIDList([]uuid.UUID{id1, id2})

	require.NoError(t, err)
	// Roundtrip via parseUUIDList.
	got, err2 := parseUUIDList(encoded)
	require.NoError(t, err2)
	require.Len(t, got, 2)
	assert.Equal(t, id1, got[0])
	assert.Equal(t, id2, got[1])
}

func TestEncodeUUIDList_Empty(t *testing.T) {
	t.Parallel()
	encoded, err := encodeUUIDList(nil)

	require.NoError(t, err)
	assert.Equal(t, "[]", encoded)
}

// ── actorIDFromEnv ────────────────────────────────────────────────────────────

func TestActorIDFromEnv_ValidActor(t *testing.T) {
	t.Parallel()
	actorID := uuid.New()
	env := events.NewEnvelope("test.event", "test", json.RawMessage(`{}`),
		events.WithActor(actorID.String()),
	)

	got := actorIDFromEnv(env)

	assert.Equal(t, actorID, got)
}

func TestActorIDFromEnv_EmptyActor_ReturnsNil(t *testing.T) {
	t.Parallel()
	env := events.NewEnvelope("test.event", "test", json.RawMessage(`{}`))
	// No WithActor opt — Actor field is empty.

	got := actorIDFromEnv(env)

	assert.Equal(t, uuid.Nil, got)
}

func TestActorIDFromEnv_InvalidActorString_ReturnsNil(t *testing.T) {
	t.Parallel()
	env := events.NewEnvelope("test.event", "test", json.RawMessage(`{}`),
		events.WithActor("not-a-uuid"),
	)

	got := actorIDFromEnv(env)

	assert.Equal(t, uuid.Nil, got)
}

// ── applyUrgencyGate ──────────────────────────────────────────────────────────

func TestApplyUrgencyGate_NoMinUrgency_AlwaysPasses(t *testing.T) {
	t.Parallel()
	svc := &RouterService{}
	rule := &domain.CatalogRule{Urgency: domain.UrgencyNormal}
	settings := &port.TenantSettings{MinUrgency: ""}

	err := svc.applyUrgencyGate(rule, settings)

	assert.NoError(t, err)
}

func TestApplyUrgencyGate_MinNormal_NormalUrgency_Passes(t *testing.T) {
	t.Parallel()
	svc := &RouterService{}
	rule := &domain.CatalogRule{Urgency: domain.UrgencyNormal}
	settings := &port.TenantSettings{MinUrgency: domain.UrgencyNormal}

	err := svc.applyUrgencyGate(rule, settings)

	// MinUrgency == normal → gate is effectively disabled (early-return in impl).
	assert.NoError(t, err)
}

func TestApplyUrgencyGate_MinHigh_NormalUrgency_Blocked(t *testing.T) {
	t.Parallel()
	svc := &RouterService{}
	rule := &domain.CatalogRule{Urgency: domain.UrgencyNormal}
	settings := &port.TenantSettings{MinUrgency: domain.UrgencyHigh}

	err := svc.applyUrgencyGate(rule, settings)

	assert.ErrorIs(t, err, domain.ErrUserGate)
}

func TestApplyUrgencyGate_MinHigh_HighUrgency_Passes(t *testing.T) {
	t.Parallel()
	svc := &RouterService{}
	rule := &domain.CatalogRule{Urgency: domain.UrgencyHigh}
	settings := &port.TenantSettings{MinUrgency: domain.UrgencyHigh}

	err := svc.applyUrgencyGate(rule, settings)

	assert.NoError(t, err)
}

func TestApplyUrgencyGate_MinHigh_CriticalUrgency_Passes(t *testing.T) {
	t.Parallel()
	svc := &RouterService{}
	rule := &domain.CatalogRule{Urgency: domain.UrgencyCritical}
	settings := &port.TenantSettings{MinUrgency: domain.UrgencyHigh}

	err := svc.applyUrgencyGate(rule, settings)

	assert.NoError(t, err)
}

func TestApplyUrgencyGate_MinCritical_NormalUrgency_Blocked(t *testing.T) {
	t.Parallel()
	svc := &RouterService{}
	rule := &domain.CatalogRule{Urgency: domain.UrgencyNormal}
	settings := &port.TenantSettings{MinUrgency: domain.UrgencyCritical}

	err := svc.applyUrgencyGate(rule, settings)

	assert.ErrorIs(t, err, domain.ErrUserGate)
}

// ── loadContactsWithCache ─────────────────────────────────────────────────────

// fakeUserProfileClient is an inline implementation of port.UserProfileClient.
type fakeUserProfileClient struct {
	response []port.UserContact
	err      error
}

func (f *fakeUserProfileClient) GetNotificationContext(_ context.Context, _ []uuid.UUID) ([]port.UserContact, error) {
	return f.response, f.err
}

var _ port.UserProfileClient = (*fakeUserProfileClient)(nil)

// hitCache is a port.Cache that returns a pre-set value for one specific key
// and delegates everything else to stubCache.
type hitCache struct {
	stubCache
	key   string
	value string
}

func (h hitCache) Get(_ context.Context, key string) (string, error) {
	if key == h.key {
		return h.value, nil
	}
	return "", nil
}

func TestLoadContactsWithCache_NilUpClient_ReturnsStubs(t *testing.T) {
	t.Parallel()
	id1 := uuid.New()
	id2 := uuid.New()
	svc := &RouterService{
		upClient: nil,
		cache:    stubCache{},
	}

	contacts := svc.loadContactsWithCache(context.Background(), []uuid.UUID{id1, id2})

	require.Len(t, contacts, 2)
	assert.Equal(t, id1, contacts[0].UserID)
	assert.Equal(t, "active", contacts[0].Status)
	assert.Equal(t, id2, contacts[1].UserID)
	assert.Equal(t, "active", contacts[1].Status)
}

func TestLoadContactsWithCache_UpClientReturnsContacts(t *testing.T) {
	t.Parallel()
	id := uuid.New()
	expectedContact := port.UserContact{UserID: id, Status: "active", Email: "user@example.com"}
	svc := &RouterService{
		upClient: &fakeUserProfileClient{response: []port.UserContact{expectedContact}},
		cache:    stubCache{},
	}

	contacts := svc.loadContactsWithCache(context.Background(), []uuid.UUID{id})

	require.Len(t, contacts, 1)
	assert.Equal(t, id, contacts[0].UserID)
	assert.Equal(t, "user@example.com", contacts[0].Email)
}

func TestLoadContactsWithCache_UpClientError_ReturnsStub(t *testing.T) {
	t.Parallel()
	id := uuid.New()
	svc := &RouterService{
		upClient: &fakeUserProfileClient{err: fmt.Errorf("upstream unavailable")},
		cache:    stubCache{},
	}

	contacts := svc.loadContactsWithCache(context.Background(), []uuid.UUID{id})

	// On error, the user still gets an active stub (fail-open USER-GATE-1).
	require.Len(t, contacts, 1)
	assert.Equal(t, id, contacts[0].UserID)
	assert.Equal(t, "active", contacts[0].Status)
}

func TestLoadContactsWithCache_EmptyUserIDs_ReturnsEmpty(t *testing.T) {
	t.Parallel()
	svc := &RouterService{
		upClient: &fakeUserProfileClient{},
		cache:    stubCache{},
	}

	contacts := svc.loadContactsWithCache(context.Background(), []uuid.UUID{})

	assert.Empty(t, contacts)
}

func TestLoadContactsWithCache_CacheHit_SkipsUpstream(t *testing.T) {
	t.Parallel()
	id := uuid.New()
	cached := port.UserContact{UserID: id, Status: "active", Email: "cached@example.com"}
	b, _ := json.Marshal(cached)
	cacheKey := port.ContactCacheKey(id)

	// upClient returns a different email to prove it is NOT called.
	upClient := &fakeUserProfileClient{
		response: []port.UserContact{{UserID: id, Status: "active", Email: "live@example.com"}},
	}

	svc := &RouterService{
		upClient: upClient,
		cache:    hitCache{key: cacheKey, value: string(b)},
	}

	contacts := svc.loadContactsWithCache(context.Background(), []uuid.UUID{id})

	require.Len(t, contacts, 1)
	// Must come from cache, not from upClient.
	assert.Equal(t, "cached@example.com", contacts[0].Email)
}

// ── resolveRecipients — new selectors ────────────────────────────────────────

// fakeIAMForSelector is a focused stub for the IAM roster methods used by
// resolveRecipients. Only the methods exercised in selector tests do real work.
type fakeIAMForSelector struct {
	members []port.RosterMember
	err     error
}

func (f *fakeIAMForSelector) GetTenantStatus(_ context.Context, tenantID uuid.UUID) (*port.TenantStatus, error) {
	return &port.TenantStatus{TenantID: tenantID, Status: "active"}, nil
}
func (f *fakeIAMForSelector) GetRoleRoster(_ context.Context, _ uuid.UUID, _ string) ([]port.RosterMember, error) {
	return f.members, f.err
}
func (f *fakeIAMForSelector) GetDeptRoster(_ context.Context, _ uuid.UUID, _ uuid.UUID) ([]port.RosterMember, error) {
	return f.members, f.err
}
func (f *fakeIAMForSelector) GetAllMembers(_ context.Context, _ uuid.UUID) ([]port.RosterMember, error) {
	return f.members, f.err
}
func (f *fakeIAMForSelector) GetUserTenants(_ context.Context, _ uuid.UUID) ([]uuid.UUID, error) {
	return nil, nil
}

var _ port.IAMOrgMClient = (*fakeIAMForSelector)(nil)

// fakeBillingForSelector implements port.BillingClient.
type fakeBillingForSelector struct {
	contact *port.BillingContact
	err     error
}

func (f *fakeBillingForSelector) GetBillingContact(_ context.Context, _ uuid.UUID) (*port.BillingContact, error) {
	return f.contact, f.err
}

var _ port.BillingClient = (*fakeBillingForSelector)(nil)

// fakeTenderForSelector implements port.TenderClient.
type fakeTenderForSelector struct {
	ctx *port.TenderNotificationContext
	err error
}

func (f *fakeTenderForSelector) GetNotificationContext(_ context.Context, _ uuid.UUID) (*port.TenderNotificationContext, error) {
	return f.ctx, f.err
}

var _ port.TenderClient = (*fakeTenderForSelector)(nil)

// recordingCache is a cache that tracks Set calls so tests can verify caching.
type recordingCache struct {
	stubCache
	setCalls map[string]string
}

func newRecordingCache() *recordingCache {
	return &recordingCache{setCalls: make(map[string]string)}
}

func (r *recordingCache) Set(_ context.Context, key, value string, _ time.Duration) error {
	r.setCalls[key] = value
	return nil
}

func TestResolveRecipients_PayloadRecipientIDs_HappyPath(t *testing.T) {
	t.Parallel()
	recipientID := uuid.New()
	rule := &domain.CatalogRule{
		TypeCode:          "work.task_assigned",
		RecipientSelector: domain.SelectorPayloadRecipientIDs,
	}
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
		cache:         stubCache{},
	}
	env := mkEnv(t, fmt.Sprintf(`{"assignee_user_ids":[%q]}`, recipientID))
	env.Type = "work.task_assigned"

	recipients, gotRule, err := svc.resolveRecipients(context.Background(), uuid.New(), env)

	require.NoError(t, err)
	require.Equal(t, rule, gotRule)
	require.Len(t, recipients, 1)
	assert.Equal(t, recipientID, recipients[0].UserID)
}

func TestResolveRecipients_PayloadRecipientIDs_EmptyPayload_ReturnsErrUserGate(t *testing.T) {
	t.Parallel()
	rule := &domain.CatalogRule{
		TypeCode:          "work.task_assigned",
		RecipientSelector: domain.SelectorPayloadRecipientIDs,
	}
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
		cache:         stubCache{},
	}
	env := mkEnv(t, `{}`) // no recipient field
	env.Type = "work.task_assigned"

	_, _, err := svc.resolveRecipients(context.Background(), uuid.New(), env)

	assert.ErrorIs(t, err, domain.ErrUserGate)
}

func TestResolveRecipients_RoleRoster_HappyPath(t *testing.T) {
	t.Parallel()
	memberID := uuid.New()
	rule := &domain.CatalogRule{
		TypeCode:          "tenant.trial_started",
		RecipientSelector: domain.SelectorRoleRoster,
		RecipientRole:     "tenant_owner",
	}
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
		iamClient:     &fakeIAMForSelector{members: []port.RosterMember{{UserID: memberID, Status: "active"}}},
		cache:         stubCache{},
	}
	env := events.NewEnvelope("tenant.trial_started", "test", json.RawMessage(`{}`))

	recipients, gotRule, err := svc.resolveRecipients(context.Background(), uuid.New(), env)

	require.NoError(t, err)
	require.Equal(t, rule, gotRule)
	require.Len(t, recipients, 1)
	assert.Equal(t, memberID, recipients[0].UserID)
}

func TestResolveRecipients_RoleRoster_InactiveMembersFiltered(t *testing.T) {
	t.Parallel()
	activeID := uuid.New()
	rule := &domain.CatalogRule{
		TypeCode:          "tenant.trial_started",
		RecipientSelector: domain.SelectorRoleRoster,
		RecipientRole:     "tenant_owner",
	}
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
		iamClient: &fakeIAMForSelector{members: []port.RosterMember{
			{UserID: activeID, Status: "active"},
			{UserID: uuid.New(), Status: "suspended"},
		}},
		cache: stubCache{},
	}
	env := events.NewEnvelope("tenant.trial_started", "test", json.RawMessage(`{}`))

	recipients, _, err := svc.resolveRecipients(context.Background(), uuid.New(), env)

	require.NoError(t, err)
	require.Len(t, recipients, 1)
	assert.Equal(t, activeID, recipients[0].UserID)
}

func TestResolveRecipients_RoleRoster_ResultCached(t *testing.T) {
	t.Parallel()
	memberID := uuid.New()
	rule := &domain.CatalogRule{
		TypeCode:          "tenant.trial_started",
		RecipientSelector: domain.SelectorRoleRoster,
		RecipientRole:     "tenant_owner",
	}
	cache := newRecordingCache()
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
		iamClient:     &fakeIAMForSelector{members: []port.RosterMember{{UserID: memberID, Status: "active"}}},
		cache:         cache,
	}
	env := events.NewEnvelope("tenant.trial_started", "test", json.RawMessage(`{}`))
	tenantID := uuid.New()

	_, _, err := svc.resolveRecipients(context.Background(), tenantID, env)

	require.NoError(t, err)
	expectedKey := port.RosterCacheKey(tenantID, "tenant_owner")
	_, wasCached := cache.setCalls[expectedKey]
	assert.True(t, wasCached, "roster result should be cached under notif:roster:<tenant>:<role>")
}

func TestResolveRecipients_RoleRoster_IAMError_ReturnsErrUserGate(t *testing.T) {
	t.Parallel()
	rule := &domain.CatalogRule{
		TypeCode:          "tenant.trial_started",
		RecipientSelector: domain.SelectorRoleRoster,
		RecipientRole:     "tenant_owner",
	}
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
		iamClient:     &fakeIAMForSelector{err: fmt.Errorf("IAM unavailable")},
		cache:         stubCache{},
	}
	env := events.NewEnvelope("tenant.trial_started", "test", json.RawMessage(`{}`))

	_, _, err := svc.resolveRecipients(context.Background(), uuid.New(), env)

	assert.ErrorIs(t, err, domain.ErrUserGate)
}

func TestResolveRecipients_RoleRoster_DefaultRole_TenantOwner(t *testing.T) {
	t.Parallel()
	memberID := uuid.New()
	// RecipientRole is empty → impl defaults to "tenant_owner".
	rule := &domain.CatalogRule{
		TypeCode:          "tenant.trial_started",
		RecipientSelector: domain.SelectorRoleRoster,
		RecipientRole:     "",
	}
	cache := newRecordingCache()
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
		iamClient:     &fakeIAMForSelector{members: []port.RosterMember{{UserID: memberID, Status: "active"}}},
		cache:         cache,
	}
	env := events.NewEnvelope("tenant.trial_started", "test", json.RawMessage(`{}`))
	tenantID := uuid.New()

	recipients, _, err := svc.resolveRecipients(context.Background(), tenantID, env)

	require.NoError(t, err)
	require.Len(t, recipients, 1)
	// Cache key must use the default role "tenant_owner".
	expectedKey := port.RosterCacheKey(tenantID, "tenant_owner")
	_, wasCached := cache.setCalls[expectedKey]
	assert.True(t, wasCached, "default role 'tenant_owner' must be used for cache key")
}

func TestResolveRecipients_DeptRoster_HappyPath(t *testing.T) {
	t.Parallel()
	memberID := uuid.New()
	deptID := uuid.New()
	rule := &domain.CatalogRule{
		TypeCode:          "membership.dept_member_added",
		RecipientSelector: domain.SelectorDeptRoster,
	}
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
		iamClient:     &fakeIAMForSelector{members: []port.RosterMember{{UserID: memberID, Status: "active"}}},
		cache:         stubCache{},
	}
	env := mkEnv(t, fmt.Sprintf(`{"dept_id":%q}`, deptID))
	env.Type = "membership.dept_member_added"

	recipients, gotRule, err := svc.resolveRecipients(context.Background(), uuid.New(), env)

	require.NoError(t, err)
	require.Equal(t, rule, gotRule)
	require.Len(t, recipients, 1)
	assert.Equal(t, memberID, recipients[0].UserID)
}

func TestResolveRecipients_DeptRoster_MissingDeptID_ReturnsErrUserGate(t *testing.T) {
	t.Parallel()
	rule := &domain.CatalogRule{
		TypeCode:          "membership.dept_member_added",
		RecipientSelector: domain.SelectorDeptRoster,
	}
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
		iamClient:     &fakeIAMForSelector{},
		cache:         stubCache{},
	}
	env := mkEnv(t, `{}`) // no dept_id
	env.Type = "membership.dept_member_added"

	_, _, err := svc.resolveRecipients(context.Background(), uuid.New(), env)

	assert.ErrorIs(t, err, domain.ErrUserGate)
}

func TestResolveRecipients_AllUsers_HappyPath(t *testing.T) {
	t.Parallel()
	id1 := uuid.New()
	id2 := uuid.New()
	rule := &domain.CatalogRule{
		TypeCode:          "tenant.welcome_paid",
		RecipientSelector: domain.SelectorAllUsers,
	}
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
		iamClient: &fakeIAMForSelector{members: []port.RosterMember{
			{UserID: id1, Status: "active"},
			{UserID: id2, Status: "active"},
		}},
		cache: stubCache{},
	}
	env := events.NewEnvelope("tenant.welcome_paid", "test", json.RawMessage(`{}`))

	recipients, gotRule, err := svc.resolveRecipients(context.Background(), uuid.New(), env)

	require.NoError(t, err)
	require.Equal(t, rule, gotRule)
	require.Len(t, recipients, 2)
}

func TestResolveRecipients_AllUsers_ResultCached(t *testing.T) {
	t.Parallel()
	rule := &domain.CatalogRule{
		TypeCode:          "tenant.welcome_paid",
		RecipientSelector: domain.SelectorAllUsers,
	}
	cache := newRecordingCache()
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
		iamClient:     &fakeIAMForSelector{members: []port.RosterMember{{UserID: uuid.New(), Status: "active"}}},
		cache:         cache,
	}
	env := events.NewEnvelope("tenant.welcome_paid", "test", json.RawMessage(`{}`))
	tenantID := uuid.New()

	_, _, err := svc.resolveRecipients(context.Background(), tenantID, env)

	require.NoError(t, err)
	expectedKey := port.RosterCacheKey(tenantID, "all")
	_, wasCached := cache.setCalls[expectedKey]
	assert.True(t, wasCached, "all-users roster must be cached under notif:roster:<tenant>:all")
}

func TestResolveRecipients_BillingContact_HappyPath(t *testing.T) {
	t.Parallel()
	encAddr := []byte("enc-billing-email")
	rule := &domain.CatalogRule{
		TypeCode:          "billing.payment_past_due",
		RecipientSelector: domain.SelectorBillingContact,
	}
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
		billing: &fakeBillingForSelector{
			contact: &port.BillingContact{
				TenantID:         uuid.New(),
				TargetAddressEnc: encAddr,
			},
		},
		cache: stubCache{},
	}
	env := events.NewEnvelope("billing.payment_past_due", "test", json.RawMessage(`{}`))

	recipients, gotRule, err := svc.resolveRecipients(context.Background(), uuid.New(), env)

	require.NoError(t, err)
	require.Equal(t, rule, gotRule)
	require.Len(t, recipients, 1)
	assert.Equal(t, uuid.Nil, recipients[0].UserID, "billing contact has no user ID")
	assert.Equal(t, encAddr, recipients[0].TargetAddressEnc)
}

func TestResolveRecipients_BillingContact_ClientError_ReturnsErrUserGate(t *testing.T) {
	t.Parallel()
	rule := &domain.CatalogRule{
		TypeCode:          "billing.payment_past_due",
		RecipientSelector: domain.SelectorBillingContact,
	}
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
		billing:       &fakeBillingForSelector{err: fmt.Errorf("billing unavailable")},
		cache:         stubCache{},
	}
	env := events.NewEnvelope("billing.payment_past_due", "test", json.RawMessage(`{}`))

	_, _, err := svc.resolveRecipients(context.Background(), uuid.New(), env)

	assert.ErrorIs(t, err, domain.ErrUserGate)
}

func TestResolveRecipients_BillingContact_NilContact_ReturnsErrUserGate(t *testing.T) {
	t.Parallel()
	rule := &domain.CatalogRule{
		TypeCode:          "billing.payment_past_due",
		RecipientSelector: domain.SelectorBillingContact,
	}
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
		billing:       &fakeBillingForSelector{contact: nil},
		cache:         stubCache{},
	}
	env := events.NewEnvelope("billing.payment_past_due", "test", json.RawMessage(`{}`))

	_, _, err := svc.resolveRecipients(context.Background(), uuid.New(), env)

	assert.ErrorIs(t, err, domain.ErrUserGate)
}

func TestResolveRecipients_TenderContext_HappyPath(t *testing.T) {
	t.Parallel()
	tenderID := uuid.New()
	recipientID := uuid.New()
	rule := &domain.CatalogRule{
		TypeCode:          "tender.received",
		RecipientSelector: domain.SelectorTenderContext,
	}
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
		tender: &fakeTenderForSelector{ctx: &port.TenderNotificationContext{
			TenderID:   tenderID,
			Recipients: []uuid.UUID{recipientID},
		}},
		cache: stubCache{},
	}
	env := mkEnv(t, fmt.Sprintf(`{"tender_id":%q}`, tenderID))
	env.Type = "tender.received"

	recipients, gotRule, err := svc.resolveRecipients(context.Background(), uuid.New(), env)

	require.NoError(t, err)
	require.Equal(t, rule, gotRule)
	require.Len(t, recipients, 1)
	assert.Equal(t, recipientID, recipients[0].UserID)
}

func TestResolveRecipients_TenderContext_ClientError_ReturnsErrUserGate(t *testing.T) {
	t.Parallel()
	tenderID := uuid.New()
	rule := &domain.CatalogRule{
		TypeCode:          "tender.received",
		RecipientSelector: domain.SelectorTenderContext,
	}
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
		tender:        &fakeTenderForSelector{err: fmt.Errorf("tender service unavailable")},
		cache:         stubCache{},
	}
	env := mkEnv(t, fmt.Sprintf(`{"tender_id":%q}`, tenderID))
	env.Type = "tender.received"

	_, _, err := svc.resolveRecipients(context.Background(), uuid.New(), env)

	assert.ErrorIs(t, err, domain.ErrUserGate)
}

func TestResolveRecipients_TenderContext_NilContext_ReturnsErrUserGate(t *testing.T) {
	t.Parallel()
	tenderID := uuid.New()
	rule := &domain.CatalogRule{
		TypeCode:          "tender.received",
		RecipientSelector: domain.SelectorTenderContext,
	}
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
		tender:        &fakeTenderForSelector{ctx: nil},
		cache:         stubCache{},
	}
	env := mkEnv(t, fmt.Sprintf(`{"tender_id":%q}`, tenderID))
	env.Type = "tender.received"

	_, _, err := svc.resolveRecipients(context.Background(), uuid.New(), env)

	assert.ErrorIs(t, err, domain.ErrUserGate)
}

func TestResolveRecipients_UnknownSelector_ReturnsErrNoRule(t *testing.T) {
	t.Parallel()
	rule := &domain.CatalogRule{
		TypeCode:          "unknown.event",
		RecipientSelector: "unknown_selector",
	}
	svc := &RouterService{
		catalogRuleFn: func(_ string) (*domain.CatalogRule, bool) { return rule, true },
		cache:         stubCache{},
	}
	env := events.NewEnvelope("unknown.event", "test", json.RawMessage(`{}`))

	_, _, err := svc.resolveRecipients(context.Background(), uuid.New(), env)

	assert.ErrorIs(t, err, domain.ErrNoRule)
}
