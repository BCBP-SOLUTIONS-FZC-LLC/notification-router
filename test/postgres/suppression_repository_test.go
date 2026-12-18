//go:build integration

package postgres_test

// suppression_repository_test.go exercises SuppressionRepository.IsSuppressed
// against a real PostgreSQL instance spun up with testcontainers-go. Each test
// creates its own throwaway container via setupTestDB (defined in
// harness_test.go) so tests run fully in parallel without sharing state.
//
// The suppression check goes through the SECURITY DEFINER function
// email_suppression_find, so the notification_router_test role never needs a
// direct SELECT grant on email_suppressions — the same design as production.

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	pgadapter "github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/postgres"
)

// TestSuppressionRepo_IsSuppressed_False verifies that querying an email
// address not present in email_suppressions returns (false, nil).
func TestSuppressionRepo_IsSuppressed_False(t *testing.T) {
	t.Parallel()

	appPool, _, ctx := setupTestDB(t)
	repo := pgadapter.NewSuppressionRepository(appPool)

	suppressed, err := repo.IsSuppressed(ctx, "not-suppressed@example.com")
	require.NoError(t, err)
	assert.False(t, suppressed, "address not in table must return false")
}

// TestSuppressionRepo_IsSuppressed_True verifies that an email address
// inserted into email_suppressions is returned as suppressed.
func TestSuppressionRepo_IsSuppressed_True(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)
	repo := pgadapter.NewSuppressionRepository(appPool)

	email := "bounced-user@example.com"

	// Seed the suppression row via the superuser pool (bypasses any grants).
	_, err := rawPool.Exec(ctx,
		`INSERT INTO email_suppressions (email, reason) VALUES ($1, 'bounce')`,
		email,
	)
	require.NoError(t, err, "seed email_suppressions row")

	suppressed, err := repo.IsSuppressed(ctx, email)
	require.NoError(t, err)
	assert.True(t, suppressed, "seeded email must be returned as suppressed")
}

// TestSuppressionRepo_IsSuppressed_CaseExact verifies that the suppression
// lookup is an exact string match: an address that differs only by case from
// a seeded row is treated as a distinct address (not suppressed).
//
// Note: the SECURITY DEFINER function uses a simple equality check; production
// normalisation (lower-casing before storage) is the responsibility of the
// caller — this test documents the raw behaviour of IsSuppressed so callers
// know they must normalise before calling.
func TestSuppressionRepo_IsSuppressed_CaseExact(t *testing.T) {
	t.Parallel()

	appPool, rawPool, ctx := setupTestDB(t)
	repo := pgadapter.NewSuppressionRepository(appPool)

	// Seed a lower-case variant.
	seededEmail := "case-test@example.com"
	_, err := rawPool.Exec(ctx,
		`INSERT INTO email_suppressions (email, reason) VALUES ($1, 'manual')`,
		seededEmail,
	)
	require.NoError(t, err, "seed email_suppressions row")

	// The seeded address itself must be found.
	suppressed, err := repo.IsSuppressed(ctx, seededEmail)
	require.NoError(t, err)
	assert.True(t, suppressed, "exact-match address must be suppressed")

	// An upper-cased variant must NOT be found (no case folding in the function).
	suppressedUpper, err := repo.IsSuppressed(ctx, "CASE-TEST@EXAMPLE.COM")
	require.NoError(t, err)
	assert.False(t, suppressedUpper,
		"upper-case variant must not match the lower-case seeded row (exact match only)")
}
