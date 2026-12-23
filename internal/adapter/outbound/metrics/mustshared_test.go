package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// White-box tests for mustShared and mustTier3 — both are only called after
// gincommon is initialised, but we can exercise their error branches directly.

func TestMustShared_NilError_ReturnsCollector(t *testing.T) {
	t.Parallel()
	cv := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "must_shared_nil_total", Help: "h"}, []string{})
	result := mustShared(cv, nil)
	assert.Same(t, cv, result)
}

func TestMustShared_AlreadyRegisteredCompatible_ReturnsExisting(t *testing.T) {
	t.Parallel()
	// When the SAME descriptor is registered twice, Prometheus returns an
	// AlreadyRegisteredError whose ExistingCollector field holds the first one.
	// mustShared must return the existing collector rather than panicking.
	cv := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "must_shared_already_total",
		Help: "h",
	}, []string{})
	alreadyErr := prometheus.AlreadyRegisteredError{
		ExistingCollector: cv,
		NewCollector:      cv,
	}
	result := mustShared(cv, alreadyErr)
	assert.Same(t, cv, result)
}

func TestMustShared_AlreadyRegisteredIncompatibleType_Panics(t *testing.T) {
	t.Parallel()
	// When ExistingCollector has a different type than the requested C,
	// mustShared must panic (the descriptor collision is a programming error).
	cv := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "must_shared_mismatch_total",
		Help: "h",
	}, []string{})
	gauge := prometheus.NewGauge(prometheus.GaugeOpts{Name: "g", Help: "g"})
	alreadyErr := prometheus.AlreadyRegisteredError{
		ExistingCollector: gauge, // different type!
		NewCollector:      cv,
	}
	assert.Panics(t, func() {
		mustShared(cv, alreadyErr)
	})
}

func TestMustTier3_NilError_ReturnsCollector(t *testing.T) {
	t.Parallel()
	cv := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "must_tier3_total", Help: "h"}, []string{})
	result := mustTier3(cv, nil)
	require.NotNil(t, result)
}

func TestMustTier3_NonNilError_Panics(t *testing.T) {
	t.Parallel()
	cv := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "must_tier3_err_total", Help: "h"}, []string{})
	assert.Panics(t, func() {
		mustTier3(cv, prometheus.AlreadyRegisteredError{
			ExistingCollector: cv,
			NewCollector:      cv,
		})
	})
}

// ── mustTier3Hist ─────────────────────────────────────────────────────────────

func TestMustTier3Hist_NilError_ReturnsHistogram(t *testing.T) {
	t.Parallel()
	hv := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "must_tier3_hist_total",
		Help:    "h",
		Buckets: prometheus.DefBuckets,
	}, []string{})
	result := mustTier3Hist(hv, nil)
	require.NotNil(t, result)
	assert.Same(t, hv, result)
}

func TestMustTier3Hist_NonNilError_Panics(t *testing.T) {
	t.Parallel()
	hv := prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "must_tier3_hist_err_total",
		Help:    "h",
		Buckets: prometheus.DefBuckets,
	}, []string{})
	assert.Panics(t, func() {
		mustTier3Hist(hv, prometheus.AlreadyRegisteredError{
			ExistingCollector: hv,
			NewCollector:      hv,
		})
	})
}
