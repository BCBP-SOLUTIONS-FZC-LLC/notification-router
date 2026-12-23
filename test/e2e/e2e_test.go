//go:build e2e

// Package e2e contains end-to-end tests that exercise the full event-to-inbox
// projection pipeline against a live environment. Unlike the integration tests
// in test/integration/ (which spin up testcontainers), e2e tests target a
// running notification-router deployment.
//
// Run with: go test -tags=e2e ./test/e2e/... -v
//
// The e2e suite is intentionally sparse for a service with no REST surface —
// all meaningful end-to-end coverage lives in test/integration/ where floci
// provides SQS/SNS/Glue emulation and testcontainers-go provides Postgres and
// Valkey. These tests are reserved for post-deploy smoke validation in a real
// environment (see .github/scripts/smoke-tests.sh for the CI-only equivalent).
package e2e

import (
	"testing"
)

// TestE2E_Placeholder is a marker test that keeps the package non-empty until
// real e2e tests are added. It passes unconditionally.
func TestE2E_Placeholder(t *testing.T) {
	t.Skip("no e2e tests defined yet — real end-to-end coverage is in test/integration/")
}
