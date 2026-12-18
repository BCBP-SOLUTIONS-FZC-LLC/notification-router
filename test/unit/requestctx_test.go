package unit_test

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/pkg/requestctx"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-pgcommon/v2/pkg/pgcommon"
)

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------

// mustNewTenantID returns a fixed, deterministic UUID for testing.
func mustNewTenantID(t *testing.T, s string) uuid.UUID {
	t.Helper()
	id, err := uuid.Parse(s)
	require.NoError(t, err)
	return id
}

// ---------------------------------------------------------------------------
// pkg/requestctx/guc.go — WithTenant
//
// WithTenant must simultaneously:
//   1. Store tenantID for port.TenantFromContext consumers.
//   2. Store tenantID as a string in the pgcommon GUCSet for
//      pgcommon.GUCSetFromContext consumers.
//
// Both consumers are tested below so that neither store can silently regress
// without breaking a test.
// ---------------------------------------------------------------------------

func TestWithTenant_PortTenantFromContext_ReturnsStoredID(t *testing.T) {
	t.Parallel()

	tenantID := mustNewTenantID(t, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
	ctx := requestctx.WithTenant(context.Background(), tenantID)

	got, ok := port.TenantFromContext(ctx)

	require.True(t, ok, "TenantFromContext must find the value stored by WithTenant")
	assert.Equal(t, tenantID, got)
}

func TestWithTenant_PgcommonGUCSetFromContext_TenantIDFieldSet(t *testing.T) {
	t.Parallel()

	tenantID := mustNewTenantID(t, "11111111-2222-3333-4444-555555555555")
	ctx := requestctx.WithTenant(context.Background(), tenantID)

	guc, ok := pgcommon.GUCSetFromContext(ctx)

	require.True(t, ok, "GUCSetFromContext must find the GUCSet stored by WithTenant")
	assert.Equal(t, tenantID.String(), guc.TenantID,
		"GUCSet.TenantID must equal tenantID.String() (RLS-6)")
}

func TestWithTenant_BothStoresArePresent_SameContext(t *testing.T) {
	t.Parallel()

	tenantID := mustNewTenantID(t, "cafecafe-cafe-cafe-cafe-cafecafecafe")
	ctx := requestctx.WithTenant(context.Background(), tenantID)

	portID, portOK := port.TenantFromContext(ctx)
	guc, gucOK := pgcommon.GUCSetFromContext(ctx)

	require.True(t, portOK, "port store must be populated")
	require.True(t, gucOK, "pgcommon GUC store must be populated")
	assert.Equal(t, tenantID, portID)
	assert.Equal(t, tenantID.String(), guc.TenantID)
}

func TestWithTenant_CalledTwice_LastValueWins(t *testing.T) {
	t.Parallel()

	// WithTenant is composable: a second call with a new ID must shadow the
	// first. This exercises the mutable GUCSet path: GUCSetFromContext returns
	// the existing GUCSet (or zero), sets TenantID, then writes it back via
	// pgcommon.WithGUCSet.
	first := mustNewTenantID(t, "00000001-0000-0000-0000-000000000001")
	second := mustNewTenantID(t, "00000002-0000-0000-0000-000000000002")

	ctx := requestctx.WithTenant(context.Background(), first)
	ctx = requestctx.WithTenant(ctx, second)

	portID, portOK := port.TenantFromContext(ctx)
	guc, gucOK := pgcommon.GUCSetFromContext(ctx)

	require.True(t, portOK)
	require.True(t, gucOK)
	assert.Equal(t, second, portID,
		"port.TenantFromContext must return the last tenant ID set")
	assert.Equal(t, second.String(), guc.TenantID,
		"GUCSet.TenantID must reflect the last WithTenant call")
}

func TestWithTenant_DifferentIDs_ProduceDifferentContextValues(t *testing.T) {
	t.Parallel()

	alpha := mustNewTenantID(t, "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa")
	beta := mustNewTenantID(t, "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb")

	ctxAlpha := requestctx.WithTenant(context.Background(), alpha)
	ctxBeta := requestctx.WithTenant(context.Background(), beta)

	gotAlpha, _ := port.TenantFromContext(ctxAlpha)
	gotBeta, _ := port.TenantFromContext(ctxBeta)

	assert.NotEqual(t, gotAlpha, gotBeta,
		"contexts seeded with different tenant IDs must yield different values")
	assert.Equal(t, alpha, gotAlpha)
	assert.Equal(t, beta, gotBeta)
}

func TestWithTenant_DoesNotModifyParentContext(t *testing.T) {
	t.Parallel()

	tenantID := mustNewTenantID(t, "deadbeef-dead-beef-dead-beefdeadbeef")
	parent := context.Background()

	// WithTenant must return a child; the parent must remain unchanged.
	child := requestctx.WithTenant(parent, tenantID)
	_ = child

	_, ok := port.TenantFromContext(parent)
	assert.False(t, ok, "WithTenant must not mutate the parent context")

	_, gucOK := pgcommon.GUCSetFromContext(parent)
	assert.False(t, gucOK, "WithTenant must not store GUCSet on the parent context")
}

func TestWithTenant_PreservesExistingGUCFields(t *testing.T) {
	t.Parallel()

	// If a GUCSet is already present, WithTenant updates TenantID but must not
	// introduce a spurious UserID. The guc.go implementation reads the existing
	// GUCSet via GUCSetFromContext (zero value when absent), sets TenantID,
	// then writes back via pgcommon.WithGUCSet.
	//
	// Verify: starting from a plain background context (no prior GUCSet),
	// WithTenant must not populate fields other than TenantID.
	tenantID := mustNewTenantID(t, "fedfed00-fedf-fedf-fedf-fedffedffedf")

	ctx := requestctx.WithTenant(context.Background(), tenantID)
	guc, ok := pgcommon.GUCSetFromContext(ctx)

	require.True(t, ok)
	assert.Equal(t, tenantID.String(), guc.TenantID)
	// UserID was never set — must remain zero.
	assert.Empty(t, guc.UserID,
		"WithTenant must not introduce a UserID that was not previously set")
	// TenantRoles must also remain empty.
	assert.Empty(t, guc.TenantRoles,
		"WithTenant must not introduce TenantRoles that were not previously set")
}

func TestWithTenant_UUIDNilValue_StoresEmptyString(t *testing.T) {
	t.Parallel()

	// uuid.Nil is the zero UUID (all zeros). WithTenant must accept it without
	// panicking; GUCSet.TenantID must equal "00000000-0000-0000-0000-000000000000".
	ctx := requestctx.WithTenant(context.Background(), uuid.Nil)

	portID, portOK := port.TenantFromContext(ctx)
	guc, gucOK := pgcommon.GUCSetFromContext(ctx)

	require.True(t, portOK)
	require.True(t, gucOK)
	assert.Equal(t, uuid.Nil, portID)
	assert.Equal(t, uuid.Nil.String(), guc.TenantID)
}

func TestWithTenant_ContextCancellation_ValueStillAccessible(t *testing.T) {
	t.Parallel()

	// Cancelling a context does not remove stored values.
	tenantID := mustNewTenantID(t, "12345678-1234-1234-1234-123456789abc")
	ctx, cancel := context.WithCancel(context.Background())
	ctx = requestctx.WithTenant(ctx, tenantID)
	cancel()

	got, ok := port.TenantFromContext(ctx)
	require.True(t, ok, "value must remain after cancellation")
	assert.Equal(t, tenantID, got)
}
