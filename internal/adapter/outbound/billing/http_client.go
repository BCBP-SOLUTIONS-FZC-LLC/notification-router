// Package billing is the outbound HTTP client for the billing-service B-I2
// billing contact endpoint (§18.3):
//
//   - GET /internal/tenants/:id/billing-contact
//
// Timeout via BILLING_TIMEOUT_MS (default 2000 ms).
//
// Fail-open: any transport error or non-2xx response logs a Warn and returns
// nil, nil. A nil result causes the billing-contact delivery row to be skipped
// for the current event (§9.3 "billing_unavailable").
package billing

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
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
const xsvcService = "billing"

// HTTPClient implements port.BillingClient over mesh mTLS.
type HTTPClient struct {
	baseURL string
	client  *http.Client
	log     port.Logger
}

var _ port.BillingClient = (*HTTPClient)(nil)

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

// New reads BILLING_BASE_URL and BILLING_TIMEOUT_MS from the environment and
// returns a ready HTTPClient. log may be nil.
func New(log port.Logger) *HTTPClient {
	baseURL := envOr("BILLING_BASE_URL", "")
	timeout := envDurationMs("BILLING_TIMEOUT_MS", 2*time.Second)
	return NewHTTPClient(baseURL, timeout, log)
}

func (c *HTTPClient) warn(msg string, kv ...any) {
	if c.log != nil {
		c.log.Warn(msg, port.Fields(kv...))
	}
}

// ── Request / response DTOs ───────────────────────────────────────────────────

// billingContactResponse mirrors billing-service's B-I2 response DTO (§18.3).
// The service returns the plaintext email and name; the router KMS-encrypts the
// email before writing target_address_enc (§10.4). We carry both fields so the
// caller can derive the SHA-256 target_ref from the plaintext value.
type billingContactResponse struct {
	TenantID uuid.UUID `json:"tenant_id"`
	Email    string    `json:"email"`
	Name     string    `json:"name"`
}

// ── GetBillingContact ─────────────────────────────────────────────────────────

// GetBillingContact calls GET /internal/tenants/:id/billing-contact and returns
// the billing contact for the tenant. The returned BillingContact.TargetAddressEnc
// carries the raw email bytes; KMS encryption is applied by the service layer
// (§10.4) before the value is stored in notification_deliveries.target_address_enc.
// Returns nil, nil on any failure (fail-open — §9.3 "billing_unavailable").
func (c *HTTPClient) GetBillingContact(ctx context.Context, tenantID uuid.UUID) (*port.BillingContact, error) {
	const endpoint = "get_billing_contact"
	if c.baseURL == "" {
		c.warn("billing: baseURL not configured — skipping GetBillingContact", "tenant_id", tenantID)
		return nil, nil
	}
	rawURL := fmt.Sprintf("%s/internal/tenants/%s/billing-contact", c.baseURL, tenantID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		c.warn("billing: GetBillingContact build request error", "error", err.Error(), "tenant_id", tenantID)
		return nil, nil
	}
	c.setMeshHeaders(req)

	start := time.Now()
	resp, err := c.client.Do(req)
	metrics.ObserveDependencyCall(xsvcService, endpoint, time.Since(start).Seconds())
	if err != nil {
		c.warn("billing: GetBillingContact transport error", "error", err.Error(), "tenant_id", tenantID)
		return nil, nil
	}
	defer resp.Body.Close() //nolint:errcheck
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		c.warn("billing: GetBillingContact non-2xx", "status", resp.StatusCode, "tenant_id", tenantID)
		return nil, nil
	}

	var out billingContactResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&out); err != nil {
		c.warn("billing: GetBillingContact decode error", "error", err.Error(), "tenant_id", tenantID)
		return nil, nil
	}

	// Pass the plaintext email bytes through. The service layer (§10.4)
	// KMS-encrypts this before writing notification_deliveries.target_address_enc.
	// The router never stores or logs the plaintext email.
	return &port.BillingContact{
		TenantID:         out.TenantID,
		TargetAddressEnc: []byte(out.Email),
	}, nil
}

// ── Mesh identity headers ─────────────────────────────────────────────────────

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
