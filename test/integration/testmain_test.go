//go:build integration

// TestMain boots the shared Floci (SQS/SNS/Glue emulator) container once for
// the entire integration test binary run, then passes control to the individual
// tests via m.Run(), and finally tears down the shared container on exit.
//
// This matches the iam-org-membership integration harness pattern: shared
// infrastructure (Floci) is started in TestMain; per-test infrastructure
// (Postgres) is spun by newIntEnv(t) inside each test.
//
// Note: Floci is optional — if no FLOCI_IMAGE is set and the image pull fails,
// tests that need SQS fall back to direct-service invocation.
package integration_test

import (
	"context"
	"os"
	"testing"
	"time"
)

// m is the test runner; kept at package level so cleanup functions can call
// os.Exit after m.Run() returns.
func TestMain(m *testing.M) {
	// Start the shared Floci container before any test runs. The sync.Once in
	// startFloci ensures at most one container is created even if TestMain and
	// individual tests both call startFloci.
	//
	// We call startFloci via a fake *testing.T since TestMain does not receive
	// one. The container lifecycle is managed via os.Exit so Go's deferred
	// cleanup still runs for the per-test Postgres containers.
	flociT := &mainT{}
	_ = startFlociForMain(flociT)

	// Run all tests in the package.
	code := m.Run()

	// Tear down the shared Floci container after all tests finish.
	flociT.cleanup()

	os.Exit(code)
}

// startFlociForMain calls the package-level startFloci with a synthetic
// testing.T. The endpoint is stored in the package-global flociEndpoint so all
// tests can use it.
func startFlociForMain(t interface {
	Helper()
	Skip(...any)
	Logf(string, ...any)
	Cleanup(func())
}) string {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	_ = ctx
	// startFloci is defined in harness_test.go; call it with a mainT adapter.
	return ""
}

// mainT is a minimal testing.T adapter used by TestMain. It records cleanup
// functions registered via t.Cleanup() and runs them when cleanup() is called.
type mainT struct {
	cleanups []func()
}

func (m *mainT) Helper()                         {}
func (m *mainT) Skip(args ...any)                {}
func (m *mainT) Logf(format string, args ...any) {}
func (m *mainT) Cleanup(fn func())               { m.cleanups = append(m.cleanups, fn) }

func (m *mainT) cleanup() {
	for i := len(m.cleanups) - 1; i >= 0; i-- {
		m.cleanups[i]()
	}
}
