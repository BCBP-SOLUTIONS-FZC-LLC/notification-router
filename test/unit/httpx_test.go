package unit_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/httpx"
)

// ---------------------------------------------------------------------------
// httpx/transport.go — NewTransport
// ---------------------------------------------------------------------------

func TestNewTransport_NilBase_UsesDefaultTransport(t *testing.T) {
	t.Parallel()

	// NewTransport(nil) must substitute http.DefaultTransport before wrapping.
	// The result must be non-nil and implement http.RoundTripper.
	rt := httpx.NewTransport(nil)

	require.NotNil(t, rt, "NewTransport(nil) must return a non-nil RoundTripper")
}

func TestNewTransport_NilBase_ReturnsRoundTripper(t *testing.T) {
	t.Parallel()

	var rt http.RoundTripper = httpx.NewTransport(nil)

	// Compile-time assertion: http.RoundTripper is satisfied. Runtime: non-nil.
	assert.NotNil(t, rt)
}

func TestNewTransport_NonNilBase_WrapsProvided(t *testing.T) {
	t.Parallel()

	base := http.DefaultTransport
	rt := httpx.NewTransport(base)

	require.NotNil(t, rt,
		"NewTransport with an explicit base must return a non-nil RoundTripper")
}

func TestNewTransport_CustomBase_ReturnsNonNil(t *testing.T) {
	t.Parallel()

	custom := &http.Transport{
		IdleConnTimeout: 10 * time.Second,
	}
	rt := httpx.NewTransport(custom)

	require.NotNil(t, rt)
}

func TestNewTransport_ReturnsDistinctValueFromInput(t *testing.T) {
	t.Parallel()

	// The OTel round-tripper wraps the base; the returned value is not the same
	// pointer as the input.
	base := http.DefaultTransport
	rt := httpx.NewTransport(base)

	// rt is an otelhttp wrapper, not the raw base.
	assert.NotSame(t, base, rt,
		"NewTransport must wrap base in an OTel round-tripper, not return it as-is")
}

// ---------------------------------------------------------------------------
// httpx/transport.go — NewClient
// ---------------------------------------------------------------------------

func TestNewClient_NonNilResult(t *testing.T) {
	t.Parallel()

	c := httpx.NewClient(5 * time.Second)

	require.NotNil(t, c, "NewClient must return a non-nil *http.Client")
}

func TestNewClient_PositiveTimeout(t *testing.T) {
	t.Parallel()

	timeout := 7 * time.Second
	c := httpx.NewClient(timeout)

	require.NotNil(t, c)
	assert.Equal(t, timeout, c.Timeout,
		"NewClient must set the given timeout on the returned client")
}

func TestNewClient_ZeroTimeout_UsesThreeSecondDefault(t *testing.T) {
	t.Parallel()

	// A zero (or negative) timeout means the caller did not specify one.
	// NewClient must substitute the 3-second default.
	c := httpx.NewClient(0)

	require.NotNil(t, c)
	assert.Equal(t, 3*time.Second, c.Timeout,
		"NewClient(0) must apply the 3-second default timeout")
}

func TestNewClient_NegativeTimeout_UsesThreeSecondDefault(t *testing.T) {
	t.Parallel()

	c := httpx.NewClient(-1 * time.Second)

	require.NotNil(t, c)
	assert.Equal(t, 3*time.Second, c.Timeout,
		"NewClient with a negative timeout must apply the 3-second default")
}

func TestNewClient_HasInstrumentedTransport(t *testing.T) {
	t.Parallel()

	c := httpx.NewClient(2 * time.Second)

	require.NotNil(t, c)
	require.NotNil(t, c.Transport,
		"NewClient must wire a non-nil Transport (OTel-instrumented)")
}

func TestNewClient_SmallTimeout_AppliedExactly(t *testing.T) {
	t.Parallel()

	want := 100 * time.Millisecond
	c := httpx.NewClient(want)

	require.NotNil(t, c)
	assert.Equal(t, want, c.Timeout)
}

func TestNewClient_LargeTimeout_AppliedExactly(t *testing.T) {
	t.Parallel()

	want := 60 * time.Second
	c := httpx.NewClient(want)

	require.NotNil(t, c)
	assert.Equal(t, want, c.Timeout)
}
