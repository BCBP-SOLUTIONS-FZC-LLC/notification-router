package userprofile_test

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

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/userprofile"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
)

// ── GetNotificationContext ────────────────────────────────────────────────────

func TestGetNotificationContext_HappyPath(t *testing.T) {
	t.Parallel()

	userID := uuid.New()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "/internal/users/notification-context", r.URL.Path)
		assert.Equal(t, "application/json", r.Header.Get("Content-Type"))

		// Decode request body to verify correct user IDs are sent
		var body map[string]any
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		ids, ok := body["user_ids"].([]any)
		require.True(t, ok)
		require.Len(t, ids, 1)
		assert.Equal(t, userID.String(), ids[0])

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"users": []map[string]any{
				{
					"user_id": userID.String(),
					"email":   "a@b.com",
					"locale":  "en",
					"status":  "active",
					"preferences": map[string]bool{
						"email": true,
						"push":  false,
					},
				},
			},
		})
	}))
	defer srv.Close()

	client := userprofile.NewHTTPClient(srv.URL, 3*time.Second, nil)
	contacts, err := client.GetNotificationContext(context.Background(), []uuid.UUID{userID})

	require.NoError(t, err)
	require.Len(t, contacts, 1)

	c := contacts[0]
	assert.Equal(t, userID, c.UserID)
	assert.Equal(t, "a@b.com", c.Email)
	assert.Equal(t, "en", c.Locale)
	assert.Equal(t, "active", c.Status)
	require.NotNil(t, c.Preferences)
	assert.True(t, c.Preferences[domain.ChannelEmail])
	assert.False(t, c.Preferences[domain.ChannelPush])
}

func TestGetNotificationContext_MultipleUsers(t *testing.T) {
	t.Parallel()

	user1, user2 := uuid.New(), uuid.New()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		ids := body["user_ids"].([]any)
		assert.Len(t, ids, 2)

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"users": []map[string]any{
				{
					"user_id":     user1.String(),
					"email":       "user1@example.com",
					"locale":      "en",
					"status":      "active",
					"preferences": map[string]bool{"email": true},
				},
				{
					"user_id":     user2.String(),
					"email":       "user2@example.com",
					"locale":      "fr",
					"status":      "active",
					"preferences": map[string]bool{"email": false, "push": true},
				},
			},
		})
	}))
	defer srv.Close()

	client := userprofile.NewHTTPClient(srv.URL, 3*time.Second, nil)
	contacts, err := client.GetNotificationContext(context.Background(), []uuid.UUID{user1, user2})

	require.NoError(t, err)
	require.Len(t, contacts, 2)
}

func TestGetNotificationContext_EmptyUserIDs(t *testing.T) {
	t.Parallel()

	// no server started — empty slice should short-circuit before any network call
	client := userprofile.NewHTTPClient("http://127.0.0.1:0", 3*time.Second, nil)
	contacts, err := client.GetNotificationContext(context.Background(), []uuid.UUID{})

	require.NoError(t, err)
	assert.Nil(t, contacts)
}

func TestGetNotificationContext_NilUserIDs(t *testing.T) {
	t.Parallel()

	client := userprofile.NewHTTPClient("http://127.0.0.1:0", 3*time.Second, nil)
	contacts, err := client.GetNotificationContext(context.Background(), nil)

	require.NoError(t, err)
	assert.Nil(t, contacts)
}

func TestGetNotificationContext_Non2xx(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	client := userprofile.NewHTTPClient(srv.URL, 3*time.Second, nil)
	contacts, err := client.GetNotificationContext(context.Background(), []uuid.UUID{uuid.New()})

	require.NoError(t, err)
	assert.Nil(t, contacts)
}

func TestGetNotificationContext_EmptyBaseURL(t *testing.T) {
	t.Parallel()

	client := userprofile.NewHTTPClient("", 3*time.Second, nil)
	contacts, err := client.GetNotificationContext(context.Background(), []uuid.UUID{uuid.New()})

	require.NoError(t, err)
	assert.Nil(t, contacts)
}

func TestGetNotificationContext_EmptyUsersArray(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"users": []map[string]any{},
		})
	}))
	defer srv.Close()

	client := userprofile.NewHTTPClient(srv.URL, 3*time.Second, nil)
	contacts, err := client.GetNotificationContext(context.Background(), []uuid.UUID{uuid.New()})

	require.NoError(t, err)
	assert.Empty(t, contacts)
}

func TestGetNotificationContext_PreferencesMappedToChannel(t *testing.T) {
	t.Parallel()

	userID := uuid.New()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"users": []map[string]any{
				{
					"user_id": userID.String(),
					"email":   "test@example.com",
					"locale":  "en",
					"status":  "active",
					"preferences": map[string]bool{
						"email": true,
						"push":  false,
						"slack": true,
						"teams": false,
					},
				},
			},
		})
	}))
	defer srv.Close()

	client := userprofile.NewHTTPClient(srv.URL, 3*time.Second, nil)
	contacts, err := client.GetNotificationContext(context.Background(), []uuid.UUID{userID})

	require.NoError(t, err)
	require.Len(t, contacts, 1)

	prefs := contacts[0].Preferences
	assert.True(t, prefs[domain.ChannelEmail])
	assert.False(t, prefs[domain.ChannelPush])
	assert.True(t, prefs[domain.ChannelSlack])
	assert.False(t, prefs[domain.ChannelTeams])
}

// ── Mesh headers ──────────────────────────────────────────────────────────────

func TestGetNotificationContext_MeshHeaders(t *testing.T) {
	t.Parallel()

	var gotUserID, gotTenantRoles string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUserID = r.Header.Get("x-user-id")
		gotTenantRoles = r.Header.Get("x-tenant-roles")
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"users": []map[string]any{},
		})
	}))
	defer srv.Close()

	client := userprofile.NewHTTPClient(srv.URL, 3*time.Second, nil)
	_, _ = client.GetNotificationContext(context.Background(), []uuid.UUID{uuid.New()})

	assert.Equal(t, "notification-system", gotUserID)
	assert.Equal(t, "notification-system", gotTenantRoles)
}
