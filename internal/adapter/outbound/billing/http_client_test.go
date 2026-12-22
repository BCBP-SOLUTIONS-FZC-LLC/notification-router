package billing_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/billing"
)

// ── GetBillingContact ─────────────────────────────────────────────────────────

func TestGetBillingContact_HappyPath(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Contains(t, r.URL.Path, tenantID.String())
		assert.Contains(t, r.URL.Path, "billing-contact")

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"tenant_id": tenantID.String(),
			"email":     "billing@company.com",
			"name":      "Acme Billing",
		})
	}))
	defer srv.Close()

	client := billing.NewHTTPClient(srv.URL, 3*time.Second, nil)
	result, err := client.GetBillingContact(context.Background(), tenantID)

	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, tenantID, result.TenantID)
	// TargetAddressEnc carries the raw email bytes pre-KMS (§10.4)
	assert.Equal(t, []byte("billing@company.com"), result.TargetAddressEnc)
}

func TestGetBillingContact_EmailInTargetAddressEnc(t *testing.T) {
	t.Parallel()

	// Verify that the raw email is passed through as TargetAddressEnc bytes
	// (service layer does KMS encryption — this adapter just returns the plaintext).
	tenantID := uuid.New()
	const email = "finance@tenant.example"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"tenant_id": tenantID.String(),
			"email":     email,
			"name":      "Finance Team",
		})
	}))
	defer srv.Close()

	client := billing.NewHTTPClient(srv.URL, 3*time.Second, nil)
	result, err := client.GetBillingContact(context.Background(), tenantID)

	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, []byte(email), result.TargetAddressEnc)
}

func TestGetBillingContact_NotFound(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	client := billing.NewHTTPClient(srv.URL, 3*time.Second, nil)
	result, err := client.GetBillingContact(context.Background(), uuid.New())

	require.NoError(t, err)
	assert.Nil(t, result)
}

func TestGetBillingContact_ServerError(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	client := billing.NewHTTPClient(srv.URL, 3*time.Second, nil)
	result, err := client.GetBillingContact(context.Background(), uuid.New())

	require.NoError(t, err)
	assert.Nil(t, result)
}

func TestGetBillingContact_ServiceUnavailable(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	client := billing.NewHTTPClient(srv.URL, 3*time.Second, nil)
	result, err := client.GetBillingContact(context.Background(), uuid.New())

	require.NoError(t, err)
	assert.Nil(t, result)
}

func TestGetBillingContact_EmptyBaseURL(t *testing.T) {
	t.Parallel()

	client := billing.NewHTTPClient("", 3*time.Second, nil)
	result, err := client.GetBillingContact(context.Background(), uuid.New())

	require.NoError(t, err)
	assert.Nil(t, result)
}

func TestGetBillingContact_URLContainsTenantID(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()
	var requestPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"tenant_id": tenantID.String(),
			"email":     "admin@test.com",
			"name":      "Test",
		})
	}))
	defer srv.Close()

	client := billing.NewHTTPClient(srv.URL, 3*time.Second, nil)
	_, _ = client.GetBillingContact(context.Background(), tenantID)

	assert.Contains(t, requestPath, tenantID.String())
	assert.Contains(t, requestPath, "billing-contact")
}

// ── Mesh headers ──────────────────────────────────────────────────────────────

func TestGetBillingContact_MeshHeaders(t *testing.T) {
	t.Parallel()

	var gotUserID, gotTenantRoles string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUserID = r.Header.Get("x-user-id")
		gotTenantRoles = r.Header.Get("x-tenant-roles")
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"tenant_id": uuid.New().String(),
			"email":     "billing@example.com",
			"name":      "Test",
		})
	}))
	defer srv.Close()

	client := billing.NewHTTPClient(srv.URL, 3*time.Second, nil)
	_, _ = client.GetBillingContact(context.Background(), uuid.New())

	assert.Equal(t, "notification-system", gotUserID)
	assert.Equal(t, "notification-system", gotTenantRoles)
}
