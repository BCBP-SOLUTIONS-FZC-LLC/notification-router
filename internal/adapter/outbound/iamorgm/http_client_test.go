package iamorgm_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/iamorgm"
)

// ── GetTenantStatus ───────────────────────────────────────────────────────────

func TestGetTenantStatus_HappyPath(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Contains(t, r.URL.Path, tenantID.String())
		assert.Contains(t, r.URL.Path, "plan-context")
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"tenant_id": tenantID.String(),
			"status":    "active",
		})
	}))
	defer srv.Close()

	client := iamorgm.NewHTTPClient(srv.URL, 3*time.Second, nil)
	result, err := client.GetTenantStatus(context.Background(), tenantID)

	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, tenantID, result.TenantID)
	assert.Equal(t, "active", result.Status)
}

func TestGetTenantStatus_Non2xx(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	client := iamorgm.NewHTTPClient(srv.URL, 3*time.Second, nil)
	result, err := client.GetTenantStatus(context.Background(), uuid.New())

	require.NoError(t, err)
	assert.Nil(t, result)
}

func TestGetTenantStatus_EmptyBaseURL(t *testing.T) {
	t.Parallel()

	client := iamorgm.NewHTTPClient("", 3*time.Second, nil)
	result, err := client.GetTenantStatus(context.Background(), uuid.New())

	require.NoError(t, err)
	assert.Nil(t, result)
}

func TestGetTenantStatus_ServerError(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	client := iamorgm.NewHTTPClient(srv.URL, 3*time.Second, nil)
	result, err := client.GetTenantStatus(context.Background(), uuid.New())

	require.NoError(t, err)
	assert.Nil(t, result)
}

func TestGetTenantStatus_SuspendedStatus(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"tenant_id": tenantID.String(),
			"status":    "suspended",
		})
	}))
	defer srv.Close()

	client := iamorgm.NewHTTPClient(srv.URL, 3*time.Second, nil)
	result, err := client.GetTenantStatus(context.Background(), tenantID)

	require.NoError(t, err)
	require.NotNil(t, result)
	assert.Equal(t, "suspended", result.Status)
}

// ── GetRoleRoster ─────────────────────────────────────────────────────────────

func TestGetRoleRoster_HappyPath(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()
	memberID := uuid.New()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "admin", r.URL.Query().Get("tenant_role"))
		assert.Equal(t, "active", r.URL.Query().Get("status"))
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"members": []map[string]any{
				{"user_id": memberID.String(), "status": "active"},
			},
			"next_cursor": nil,
		})
	}))
	defer srv.Close()

	client := iamorgm.NewHTTPClient(srv.URL, 3*time.Second, nil)
	members, err := client.GetRoleRoster(context.Background(), tenantID, "admin")

	require.NoError(t, err)
	require.Len(t, members, 1)
	assert.Equal(t, memberID, members[0].UserID)
	assert.Equal(t, "active", members[0].Status)
}

func TestGetRoleRoster_Paginated(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()
	user1 := uuid.New()
	user2 := uuid.New()

	var callCount atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := callCount.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if n == 1 {
			// First page — return cursor
			json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
				"members": []map[string]any{
					{"user_id": user1.String(), "status": "active"},
				},
				"next_cursor": "page2cursor",
			})
		} else {
			// Second page — no cursor
			assert.Equal(t, "page2cursor", r.URL.Query().Get("cursor"))
			json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
				"members": []map[string]any{
					{"user_id": user2.String(), "status": "active"},
				},
				"next_cursor": "",
			})
		}
	}))
	defer srv.Close()

	client := iamorgm.NewHTTPClient(srv.URL, 3*time.Second, nil)
	members, err := client.GetRoleRoster(context.Background(), tenantID, "manager")

	require.NoError(t, err)
	require.Len(t, members, 2)
	assert.Equal(t, user1, members[0].UserID)
	assert.Equal(t, user2, members[1].UserID)
	assert.Equal(t, int32(2), callCount.Load())
}

func TestGetRoleRoster_EmptyBaseURL(t *testing.T) {
	t.Parallel()

	client := iamorgm.NewHTTPClient("", 3*time.Second, nil)
	members, err := client.GetRoleRoster(context.Background(), uuid.New(), "admin")

	require.NoError(t, err)
	assert.Nil(t, members)
}

func TestGetRoleRoster_Non2xx(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	client := iamorgm.NewHTTPClient(srv.URL, 3*time.Second, nil)
	members, err := client.GetRoleRoster(context.Background(), uuid.New(), "admin")

	require.NoError(t, err)
	// fail-open: empty slice, not nil, is acceptable; just verify no error
	assert.Empty(t, members)
}

// ── GetDeptRoster ─────────────────────────────────────────────────────────────

func TestGetDeptRoster_HappyPath(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()
	deptID := uuid.New()
	memberID := uuid.New()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, deptID.String(), r.URL.Query().Get("department_id"))
		assert.Equal(t, "active", r.URL.Query().Get("status"))
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"members": []map[string]any{
				{"user_id": memberID.String(), "status": "active"},
			},
			"next_cursor": "",
		})
	}))
	defer srv.Close()

	client := iamorgm.NewHTTPClient(srv.URL, 3*time.Second, nil)
	members, err := client.GetDeptRoster(context.Background(), tenantID, deptID)

	require.NoError(t, err)
	require.Len(t, members, 1)
	assert.Equal(t, memberID, members[0].UserID)
	assert.Equal(t, "active", members[0].Status)
}

func TestGetDeptRoster_EmptyBaseURL(t *testing.T) {
	t.Parallel()

	client := iamorgm.NewHTTPClient("", 3*time.Second, nil)
	members, err := client.GetDeptRoster(context.Background(), uuid.New(), uuid.New())

	require.NoError(t, err)
	assert.Nil(t, members)
}

func TestGetDeptRoster_MultipleMembers(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()
	user1, user2, user3 := uuid.New(), uuid.New(), uuid.New()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"members": []map[string]any{
				{"user_id": user1.String(), "status": "active"},
				{"user_id": user2.String(), "status": "active"},
				{"user_id": user3.String(), "status": "active"},
			},
			"next_cursor": "",
		})
	}))
	defer srv.Close()

	client := iamorgm.NewHTTPClient(srv.URL, 3*time.Second, nil)
	members, err := client.GetDeptRoster(context.Background(), tenantID, uuid.New())

	require.NoError(t, err)
	assert.Len(t, members, 3)
}

// ── GetAllMembers ─────────────────────────────────────────────────────────────

func TestGetAllMembers_HappyPath(t *testing.T) {
	t.Parallel()

	tenantID := uuid.New()
	user1, user2 := uuid.New(), uuid.New()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Equal(t, "active", r.URL.Query().Get("status"))
		// no tenant_role or department_id filter
		assert.Empty(t, r.URL.Query().Get("tenant_role"))
		assert.Empty(t, r.URL.Query().Get("department_id"))
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"members": []map[string]any{
				{"user_id": user1.String(), "status": "active"},
				{"user_id": user2.String(), "status": "active"},
			},
			"next_cursor": "",
		})
	}))
	defer srv.Close()

	client := iamorgm.NewHTTPClient(srv.URL, 3*time.Second, nil)
	members, err := client.GetAllMembers(context.Background(), tenantID)

	require.NoError(t, err)
	require.Len(t, members, 2)
	ids := []uuid.UUID{members[0].UserID, members[1].UserID}
	assert.Contains(t, ids, user1)
	assert.Contains(t, ids, user2)
}

func TestGetAllMembers_EmptyBaseURL(t *testing.T) {
	t.Parallel()

	client := iamorgm.NewHTTPClient("", 3*time.Second, nil)
	members, err := client.GetAllMembers(context.Background(), uuid.New())

	require.NoError(t, err)
	assert.Nil(t, members)
}

func TestGetAllMembers_EmptyRoster(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"members":     []map[string]any{},
			"next_cursor": "",
		})
	}))
	defer srv.Close()

	client := iamorgm.NewHTTPClient(srv.URL, 3*time.Second, nil)
	members, err := client.GetAllMembers(context.Background(), uuid.New())

	require.NoError(t, err)
	assert.Empty(t, members)
}

// ── GetUserTenants ────────────────────────────────────────────────────────────

func TestGetUserTenants_HappyPath(t *testing.T) {
	t.Parallel()

	userID := uuid.New()
	tenant1, tenant2 := uuid.New(), uuid.New()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodGet, r.Method)
		assert.Contains(t, r.URL.Path, userID.String())
		assert.Contains(t, r.URL.Path, "memberships")
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"tenant_ids": []string{tenant1.String(), tenant2.String()},
		})
	}))
	defer srv.Close()

	client := iamorgm.NewHTTPClient(srv.URL, 3*time.Second, nil)
	tenants, err := client.GetUserTenants(context.Background(), userID)

	require.NoError(t, err)
	require.Len(t, tenants, 2)
	assert.Contains(t, tenants, tenant1)
	assert.Contains(t, tenants, tenant2)
}

func TestGetUserTenants_EmptyResponse(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"tenant_ids": []string{},
		})
	}))
	defer srv.Close()

	client := iamorgm.NewHTTPClient(srv.URL, 3*time.Second, nil)
	tenants, err := client.GetUserTenants(context.Background(), uuid.New())

	require.NoError(t, err)
	assert.Empty(t, tenants)
}

func TestGetUserTenants_EmptyBaseURL(t *testing.T) {
	t.Parallel()

	client := iamorgm.NewHTTPClient("", 3*time.Second, nil)
	tenants, err := client.GetUserTenants(context.Background(), uuid.New())

	require.NoError(t, err)
	assert.Nil(t, tenants)
}

func TestGetUserTenants_Non2xx(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()

	client := iamorgm.NewHTTPClient(srv.URL, 3*time.Second, nil)
	tenants, err := client.GetUserTenants(context.Background(), uuid.New())

	require.NoError(t, err)
	assert.Nil(t, tenants)
}

// ── Mesh headers ──────────────────────────────────────────────────────────────

func TestMeshHeaders_GetTenantStatus(t *testing.T) {
	t.Parallel()

	var gotUserID, gotTenantRoles string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUserID = r.Header.Get("x-user-id")
		gotTenantRoles = r.Header.Get("x-tenant-roles")
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"tenant_id": uuid.New().String(),
			"status":    "active",
		})
	}))
	defer srv.Close()

	client := iamorgm.NewHTTPClient(srv.URL, 3*time.Second, nil)
	_, _ = client.GetTenantStatus(context.Background(), uuid.New())

	assert.Equal(t, "notification-system", gotUserID)
	assert.Equal(t, "notification-system", gotTenantRoles)
}

func TestMeshHeaders_GetRoleRoster(t *testing.T) {
	t.Parallel()

	var gotUserID, gotTenantRoles string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUserID = r.Header.Get("x-user-id")
		gotTenantRoles = r.Header.Get("x-tenant-roles")
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"members":     []map[string]any{},
			"next_cursor": "",
		})
	}))
	defer srv.Close()

	client := iamorgm.NewHTTPClient(srv.URL, 3*time.Second, nil)
	_, _ = client.GetRoleRoster(context.Background(), uuid.New(), "admin")

	assert.Equal(t, "notification-system", gotUserID)
	assert.Equal(t, "notification-system", gotTenantRoles)
}

func TestMeshHeaders_GetUserTenants(t *testing.T) {
	t.Parallel()

	var gotUserID, gotTenantRoles string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUserID = r.Header.Get("x-user-id")
		gotTenantRoles = r.Header.Get("x-tenant-roles")
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{ //nolint:errcheck
			"tenant_ids": []string{},
		})
	}))
	defer srv.Close()

	client := iamorgm.NewHTTPClient(srv.URL, 3*time.Second, nil)
	_, _ = client.GetUserTenants(context.Background(), uuid.New())

	assert.Equal(t, "notification-system", gotUserID)
	assert.Equal(t, "notification-system", gotTenantRoles)
}
