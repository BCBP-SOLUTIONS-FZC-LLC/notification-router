// Package tender is the outbound HTTP client for the tender-service
// notification-context endpoint (§18.4):
//
//   - GET /internal/notifications/context/:tender_id
//
// No response cache — called once per tender event. Timeout via
// TENDER_TIMEOUT_MS (default 2000 ms).
//
// Fail-open: any transport error or non-2xx response logs a Warn and returns
// nil, nil. A nil result causes notifications.subject_ref to be written as {}
// and the notification to still be created (§18.4).
package tender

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
const xsvcService = "tender"

// HTTPClient implements port.TenderClient over mesh mTLS.
type HTTPClient struct {
	baseURL string
	client  *http.Client
	log     port.Logger
}

var _ port.TenderClient = (*HTTPClient)(nil)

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

// New reads TENDER_BASE_URL and TENDER_TIMEOUT_MS from the environment and
// returns a ready HTTPClient. log may be nil.
func New(log port.Logger) *HTTPClient {
	baseURL := envOr("TENDER_BASE_URL", "")
	timeout := envDurationMs("TENDER_TIMEOUT_MS", 2*time.Second)
	return NewHTTPClient(baseURL, timeout, log)
}

func (c *HTTPClient) warn(msg string, kv ...any) {
	if c.log != nil {
		c.log.Warn(msg, port.Fields(kv...))
	}
}

// ── Request / response DTOs ───────────────────────────────────────────────────

// tenderContextResponse mirrors tender-service's notification-context DTO
// (§18.4). The Recipients list is non-empty only for restricted tenders; it is
// used by the router for recipient resolution instead of the catalog rule's
// RecipientSelector.
type tenderContextResponse struct {
	TenderID   uuid.UUID   `json:"tender_id"`
	Recipients []uuid.UUID `json:"recipients"`
}

// ── GetNotificationContext ────────────────────────────────────────────────────

// GetNotificationContext calls GET /internal/notifications/context/:tender_id.
// Returns nil, nil on any failure (fail-open — §18.4 "subject_ref written as {}").
func (c *HTTPClient) GetNotificationContext(ctx context.Context, tenderID uuid.UUID) (*port.TenderNotificationContext, error) {
	const endpoint = "get_tender_context"
	if c.baseURL == "" {
		c.warn("tender: baseURL not configured — skipping GetNotificationContext", "tender_id", tenderID)
		return nil, nil
	}
	rawURL := fmt.Sprintf("%s/internal/notifications/context/%s", c.baseURL, tenderID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		c.warn("tender: GetNotificationContext build request error", "error", err.Error(), "tender_id", tenderID)
		return nil, nil
	}
	c.setMeshHeaders(req)

	start := time.Now()
	resp, err := c.client.Do(req)
	metrics.ObserveDependencyCall(xsvcService, endpoint, time.Since(start).Seconds())
	if err != nil {
		c.warn("tender: GetNotificationContext transport error", "error", err.Error(), "tender_id", tenderID)
		return nil, nil
	}
	defer resp.Body.Close() //nolint:errcheck
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		c.warn("tender: GetNotificationContext non-2xx", "status", resp.StatusCode, "tender_id", tenderID)
		return nil, nil
	}

	var out tenderContextResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&out); err != nil {
		c.warn("tender: GetNotificationContext decode error", "error", err.Error(), "tender_id", tenderID)
		return nil, nil
	}

	return &port.TenderNotificationContext{
		TenderID:   out.TenderID,
		Recipients: out.Recipients,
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
