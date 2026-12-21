// Package iamorgm is the outbound HTTP client for the iam-org-membership
// internal API, covering three integration points used by notification-router:
//
//   - IAM I-8: cross-tenant user lookup
//     GET /api/v1/internal/users/:id/memberships
//   - IAM I-17: tenant plan/status context
//     GET /api/v1/internal/tenants/:id/plan-context
//   - IAM I-21: member roster by role, department, or all
//     GET /api/v1/internal/tenants/:id/members
//
// Timeout via IAM_ORG_MEMBERSHIP_TIMEOUT_MS (default 2000 ms).
//
// All calls are fail-open: an unconfigured base URL or any transport/HTTP
// error returns a nil/empty value with a nil error after logging a Warn.
// Resilience (tenant gate skip, empty roster → user_gate) is enforced at
// the service layer, not here (§18.0, §18.1).
package iamorgm

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/httpx"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/metrics"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
)

// xsvcService is this client's target_service label value for
// notifications_notification_router_dependency_call_duration_seconds (§11.2).
const xsvcService = "iam"

// HTTPClient implements port.IAMOrgMClient over mesh mTLS.
type HTTPClient struct {
	baseURL string
	client  *http.Client
	log     port.Logger
}

var _ port.IAMOrgMClient = (*HTTPClient)(nil)

// NewHTTPClient is the testable constructor. baseURL may be empty (fail-open).
func NewHTTPClient(baseURL string, timeout time.Duration, log port.Logger) *HTTPClient {
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	return &HTTPClient{
		baseURL: baseURL,
		client:  httpx.NewClient(timeout),
		log:     log,
	}
}

// New reads IAM_ORG_MEMBERSHIP_BASE_URL and IAM_ORG_MEMBERSHIP_TIMEOUT_MS
// from the environment and returns a ready HTTPClient. log may be nil.
func New(log port.Logger) *HTTPClient {
	baseURL := envOr("IAM_ORG_MEMBERSHIP_BASE_URL", "")
	timeout := envDurationMs("IAM_ORG_MEMBERSHIP_TIMEOUT_MS", 2*time.Second)
	return NewHTTPClient(baseURL, timeout, log)
}

func (c *HTTPClient) warn(msg string, kv ...any) {
	if c.log != nil {
		c.log.Warn(msg, port.Fields(kv...))
	}
}

// ── IAM I-17 ─────────────────────────────────────────────────────────────────

// planContextResponse mirrors iam-org-membership's plan-context DTO (I-17).
type planContextResponse struct {
	TenantID uuid.UUID `json:"tenant_id"`
	Status   string    `json:"status"`
}

// GetTenantStatus calls IAM I-17: GET /api/v1/internal/tenants/:id/plan-context.
// Returns nil, nil on any failure (fail-open — TENANT-GATE-1 is skipped at the
// service layer when this returns nil).
func (c *HTTPClient) GetTenantStatus(ctx context.Context, tenantID uuid.UUID) (*port.TenantStatus, error) {
	const endpoint = "get_tenant_status"
	if c.baseURL == "" {
		c.warn("iamorgm: baseURL not configured — skipping GetTenantStatus", "tenant_id", tenantID)
		return nil, nil
	}
	rawURL := fmt.Sprintf("%s/api/v1/internal/tenants/%s/plan-context", c.baseURL, tenantID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		c.warn("iamorgm: GetTenantStatus build request error", "error", err.Error(), "tenant_id", tenantID)
		return nil, nil
	}
	c.setMeshHeaders(req)

	start := time.Now()
	resp, err := c.client.Do(req)
	metrics.ObserveDependencyCall(xsvcService, endpoint, time.Since(start).Seconds())
	if err != nil {
		c.warn("iamorgm: GetTenantStatus transport error", "error", err.Error(), "tenant_id", tenantID)
		return nil, nil
	}
	defer resp.Body.Close() //nolint:errcheck
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		c.warn("iamorgm: GetTenantStatus non-2xx", "status", resp.StatusCode, "tenant_id", tenantID)
		return nil, nil
	}
	var out planContextResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&out); err != nil {
		c.warn("iamorgm: GetTenantStatus decode error", "error", err.Error(), "tenant_id", tenantID)
		return nil, nil
	}
	return &port.TenantStatus{
		TenantID: out.TenantID,
		Status:   out.Status,
	}, nil
}

// ── IAM I-21 — paginated roster helpers ─────────────────────────────────────

// membersResponse mirrors iam-org-membership's paginated members DTO (I-21).
type membersResponse struct {
	Members []struct {
		UserID uuid.UUID `json:"user_id"`
		Status string    `json:"status"`
	} `json:"members"`
	NextCursor string `json:"next_cursor"`
}

// fetchRoster paginates GET /api/v1/internal/tenants/:id/members with the
// given query params until NextCursor is empty. Fail-open: returns whatever
// rows were collected before any error.
func (c *HTTPClient) fetchRoster(ctx context.Context, endpoint, tenantID string, params url.Values) []port.RosterMember {
	var members []port.RosterMember
	params.Set("limit", "50")
	cursor := ""
	for {
		p := url.Values{}
		for k, vs := range params {
			p[k] = vs
		}
		if cursor != "" {
			p.Set("cursor", cursor)
		}
		rawURL := fmt.Sprintf("%s/api/v1/internal/tenants/%s/members?%s", c.baseURL, tenantID, p.Encode())
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
		if err != nil {
			c.warn("iamorgm: fetchRoster build request error", "error", err.Error(), "endpoint", endpoint)
			return members
		}
		c.setMeshHeaders(req)

		start := time.Now()
		resp, err := c.client.Do(req)
		metrics.ObserveDependencyCall(xsvcService, endpoint, time.Since(start).Seconds())
		if err != nil {
			c.warn("iamorgm: fetchRoster transport error", "error", err.Error(), "endpoint", endpoint)
			return members
		}
		func() {
			defer resp.Body.Close() //nolint:errcheck
			if resp.StatusCode < 200 || resp.StatusCode >= 300 {
				c.warn("iamorgm: fetchRoster non-2xx", "status", resp.StatusCode, "endpoint", endpoint)
				return
			}
			var out membersResponse
			if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out); err != nil {
				c.warn("iamorgm: fetchRoster decode error", "error", err.Error(), "endpoint", endpoint)
				return
			}
			for _, m := range out.Members {
				members = append(members, port.RosterMember{
					UserID: m.UserID,
					Status: m.Status,
				})
			}
			cursor = out.NextCursor
		}()
		if cursor == "" {
			break
		}
	}
	return members
}

// GetRoleRoster calls IAM I-21 filtered by tenant_role and status=active.
// Returns an empty slice on any failure (fail-open — USER-GATE-1 at service layer).
func (c *HTTPClient) GetRoleRoster(ctx context.Context, tenantID uuid.UUID, role string) ([]port.RosterMember, error) {
	if c.baseURL == "" {
		c.warn("iamorgm: baseURL not configured — skipping GetRoleRoster", "tenant_id", tenantID, "role", role)
		return nil, nil
	}
	params := url.Values{}
	params.Set("tenant_role", role)
	params.Set("status", "active")
	members := c.fetchRoster(ctx, "get_role_roster", tenantID.String(), params)
	return members, nil
}

// GetDeptRoster calls IAM I-21 filtered by department_id and status=active.
// Returns an empty slice on any failure (fail-open).
func (c *HTTPClient) GetDeptRoster(ctx context.Context, tenantID uuid.UUID, deptID uuid.UUID) ([]port.RosterMember, error) {
	if c.baseURL == "" {
		c.warn("iamorgm: baseURL not configured — skipping GetDeptRoster", "tenant_id", tenantID, "dept_id", deptID)
		return nil, nil
	}
	params := url.Values{}
	params.Set("department_id", deptID.String())
	params.Set("status", "active")
	members := c.fetchRoster(ctx, "get_dept_roster", tenantID.String(), params)
	return members, nil
}

// GetAllMembers calls IAM I-21 for all active members of the tenant.
// Returns an empty slice on any failure (fail-open).
func (c *HTTPClient) GetAllMembers(ctx context.Context, tenantID uuid.UUID) ([]port.RosterMember, error) {
	if c.baseURL == "" {
		c.warn("iamorgm: baseURL not configured — skipping GetAllMembers", "tenant_id", tenantID)
		return nil, nil
	}
	params := url.Values{}
	params.Set("status", "active")
	members := c.fetchRoster(ctx, "get_all_members", tenantID.String(), params)
	return members, nil
}

// ── IAM I-8 ──────────────────────────────────────────────────────────────────

// membershipsResponse mirrors iam-org-membership's user memberships DTO (I-8).
type membershipsResponse struct {
	TenantIDs []uuid.UUID `json:"tenant_ids"`
}

// GetUserTenants calls IAM I-8: GET /api/v1/internal/users/:id/memberships.
// Returns nil, nil on any failure (fail-open — caller treats nil as user_gate).
func (c *HTTPClient) GetUserTenants(ctx context.Context, userID uuid.UUID) ([]uuid.UUID, error) {
	const endpoint = "get_user_tenants"
	if c.baseURL == "" {
		c.warn("iamorgm: baseURL not configured — skipping GetUserTenants", "user_id", userID)
		return nil, nil
	}
	rawURL := fmt.Sprintf("%s/api/v1/internal/users/%s/memberships", c.baseURL, userID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		c.warn("iamorgm: GetUserTenants build request error", "error", err.Error(), "user_id", userID)
		return nil, nil
	}
	c.setMeshHeaders(req)

	start := time.Now()
	resp, err := c.client.Do(req)
	metrics.ObserveDependencyCall(xsvcService, endpoint, time.Since(start).Seconds())
	if err != nil {
		c.warn("iamorgm: GetUserTenants transport error", "error", err.Error(), "user_id", userID)
		return nil, nil
	}
	defer resp.Body.Close() //nolint:errcheck
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		c.warn("iamorgm: GetUserTenants non-2xx", "status", resp.StatusCode, "user_id", userID)
		return nil, nil
	}
	var out membershipsResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&out); err != nil {
		c.warn("iamorgm: GetUserTenants decode error", "error", err.Error(), "user_id", userID)
		return nil, nil
	}
	return out.TenantIDs, nil
}

// ── Mesh identity headers ─────────────────────────────────────────────────────

// setMeshHeaders stamps the notification-system mesh identity on the request
// (§10.2 — `notificationSystemAllowedRoutes` on the IAM side).
func (c *HTTPClient) setMeshHeaders(req *http.Request) {
	req.Header.Set("x-user-id", "notification-system")
	req.Header.Set("x-tenant-roles", "notification-system")
}

// ── Env helpers ───────────────────────────────────────────────────────────────

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func envDurationMs(key string, def time.Duration) time.Duration {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return time.Duration(n) * time.Millisecond
		}
		if d, err := time.ParseDuration(v); err == nil && d > 0 {
			return d
		}
	}
	return def
}
