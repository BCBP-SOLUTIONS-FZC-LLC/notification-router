package tender_test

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

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/tender"
)

// ── GetNotificationContext ────────────────────────────────────────────────────

func TestGetNotificationContext_HappyPath(t *testing.T) {
	t.Parallel()

	tenderID := uuid.New()
	recipient1, recipient2 := uuid.New(), uuid.New()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Contains(t, r.URL.Path, tenderID.String())
		assert.Contains(t, r.URL.Path, "notifications/context")

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"tender_id":  tenderID.String(),
			"recipients": []string{recipient1.String(), recipient2.String()},
		})
	}))
	defer srv.Close()

	client := tender.NewHTTPClient(srv.URL, 3*time.Second, nil)
	result, err := client.GetNotificationContext(context.Background(), tenderID)

	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, tenderID, result.TenderID)
	require.Len(t, result.Recipients, 2)
	assert.Contains(t, result.Recipients, recipient1)
	assert.Contains(t, result.Recipients, recipient2)
}

func TestGetNotificationContext_EmptyRecipients(t *testing.T) {
	t.Parallel()

	// Non-restricted tenders return an empty recipients list; router falls back
	// to catalog rule's RecipientSelector (§18.4).
	tenderID := uuid.New()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"tender_id":  tenderID.String(),
			"recipients": []string{},
		})
	}))
	defer srv.Close()

	client := tender.NewHTTPClient(srv.URL, 3*time.Second, nil)
	result, err := client.GetNotificationContext(context.Background(), tenderID)

	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, tenderID, result.TenderID)
	assert.Empty(t, result.Recipients)
}

func TestGetNotificationContext_NullRecipients(t *testing.T) {
	t.Parallel()

	tenderID := uuid.New()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"tender_id":  tenderID.String(),
			"recipients": nil,
		})
	}))
	defer srv.Close()

	client := tender.NewHTTPClient(srv.URL, 3*time.Second, nil)
	result, err := client.GetNotificationContext(context.Background(), tenderID)

	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Nil(t, result.Recipients)
}

func TestGetNotificationContext_Non2xx(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	client := tender.NewHTTPClient(srv.URL, 3*time.Second, nil)
	result, err := client.GetNotificationContext(context.Background(), uuid.New())

	require.NoError(t, err)
	assert.Nil(t, result)
}

func TestGetNotificationContext_NotFound(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	client := tender.NewHTTPClient(srv.URL, 3*time.Second, nil)
	result, err := client.GetNotificationContext(context.Background(), uuid.New())

	require.NoError(t, err)
	assert.Nil(t, result)
}

func TestGetNotificationContext_EmptyBaseURL(t *testing.T) {
	t.Parallel()

	client := tender.NewHTTPClient("", 3*time.Second, nil)
	result, err := client.GetNotificationContext(context.Background(), uuid.New())

	require.NoError(t, err)
	assert.Nil(t, result)
}

func TestGetNotificationContext_URLContainsTenderID(t *testing.T) {
	t.Parallel()

	tenderID := uuid.New()
	var requestPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestPath = r.URL.Path
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"tender_id":  tenderID.String(),
			"recipients": []string{},
		})
	}))
	defer srv.Close()

	client := tender.NewHTTPClient(srv.URL, 3*time.Second, nil)
	_, _ = client.GetNotificationContext(context.Background(), tenderID)

	assert.Contains(t, requestPath, tenderID.String())
}

func TestGetNotificationContext_SingleRecipient(t *testing.T) {
	t.Parallel()

	tenderID := uuid.New()
	recipientID := uuid.New()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"tender_id":  tenderID.String(),
			"recipients": []string{recipientID.String()},
		})
	}))
	defer srv.Close()

	client := tender.NewHTTPClient(srv.URL, 3*time.Second, nil)
	result, err := client.GetNotificationContext(context.Background(), tenderID)

	require.NoError(t, err)
	require.NotNil(t, result)
	require.Len(t, result.Recipients, 1)
	assert.Equal(t, recipientID, result.Recipients[0])
}

// ── Mesh headers ──────────────────────────────────────────────────────────────

func TestGetNotificationContext_MeshHeaders(t *testing.T) {
	t.Parallel()

	var gotUserID, gotTenantRoles string
	tenderID := uuid.New()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUserID = r.Header.Get("x-user-id")
		gotTenantRoles = r.Header.Get("x-tenant-roles")
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"tender_id":  tenderID.String(),
			"recipients": []string{},
		})
	}))
	defer srv.Close()

	client := tender.NewHTTPClient(srv.URL, 3*time.Second, nil)
	_, _ = client.GetNotificationContext(context.Background(), tenderID)

	assert.Equal(t, "notification-system", gotUserID)
	assert.Equal(t, "notification-system", gotTenantRoles)
}
