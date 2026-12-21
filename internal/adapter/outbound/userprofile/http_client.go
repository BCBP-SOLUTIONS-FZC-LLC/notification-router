// Package userprofile is the outbound HTTP client for the iam-user-profile
// notification-context batch endpoint (§18.2):
//
//   - POST /internal/users/notification-context
//
// Batches at most 100 user IDs per request (§21.2). Timeout via
// USER_PROFILE_TIMEOUT_MS (default 2000 ms).
//
// Fail-open: any transport error or non-2xx response logs a Warn and returns
// an empty slice with a nil error. Users with no contact data receive no
// channel delivery rows, but their inbox row is still written.
package userprofile

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/httpx"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/metrics"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
)

// xsvcService is this client's target_service label value for
// notifications_notification_router_dependency_call_duration_seconds (§11.2).
const xsvcService = "user_profile"

// HTTPClient implements port.UserProfileClient over mesh mTLS.
type HTTPClient struct {
	baseURL string
	client  *http.Client
	log     port.Logger
}

var _ port.UserProfileClient = (*HTTPClient)(nil)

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

// New reads USER_PROFILE_BASE_URL and USER_PROFILE_TIMEOUT_MS from the
// environment and returns a ready HTTPClient. log may be nil.
func New(log port.Logger) *HTTPClient {
	baseURL := envOr("USER_PROFILE_BASE_URL", "")
	timeout := envDurationMs("USER_PROFILE_TIMEOUT_MS", 2*time.Second)
	return NewHTTPClient(baseURL, timeout, log)
}

func (c *HTTPClient) warn(msg string, kv ...any) {
	if c.log != nil {
		c.log.Warn(msg, port.Fields(kv...))
	}
}

// ── Request / response DTOs ───────────────────────────────────────────────────

type notificationContextRequest struct {
	UserIDs []uuid.UUID `json:"user_ids"`
}

// notificationContextResponse mirrors iam-user-profile's notification-context
// DTO (§18.2). preferences keys are raw channel strings from the wire.
type notificationContextResponse struct {
	Users []struct {
		UserID      uuid.UUID       `json:"user_id"`
		Email       string          `json:"email"`
		Locale      string          `json:"locale"`
		Status      string          `json:"status"`
		Preferences map[string]bool `json:"preferences"`
	} `json:"users"`
}

// ── GetNotificationContext ────────────────────────────────────────────────────

// GetNotificationContext calls POST /internal/users/notification-context with
// up to 100 user IDs (§21.2). Returns an empty slice on any failure (fail-open).
func (c *HTTPClient) GetNotificationContext(ctx context.Context, userIDs []uuid.UUID) ([]port.UserContact, error) {
	const endpoint = "get_notification_context"
	if c.baseURL == "" {
		c.warn("userprofile: baseURL not configured — skipping GetNotificationContext")
		return nil, nil
	}
	if len(userIDs) == 0 {
		return nil, nil
	}

	body, err := json.Marshal(notificationContextRequest{UserIDs: userIDs})
	if err != nil {
		c.warn("userprofile: GetNotificationContext marshal error", "error", err.Error())
		return nil, nil
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		c.baseURL+"/internal/users/notification-context",
		bytes.NewReader(body))
	if err != nil {
		c.warn("userprofile: GetNotificationContext build request error", "error", err.Error())
		return nil, nil
	}
	req.Header.Set("Content-Type", "application/json")
	c.setMeshHeaders(req)

	start := time.Now()
	resp, err := c.client.Do(req)
	metrics.ObserveDependencyCall(xsvcService, endpoint, time.Since(start).Seconds())
	if err != nil {
		c.warn("userprofile: GetNotificationContext transport error", "error", err.Error())
		return nil, nil
	}
	defer resp.Body.Close() //nolint:errcheck
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		c.warn("userprofile: GetNotificationContext non-2xx", "status", resp.StatusCode)
		return nil, nil
	}

	var out notificationContextResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out); err != nil {
		c.warn("userprofile: GetNotificationContext decode error", "error", err.Error())
		return nil, nil
	}

	contacts := make([]port.UserContact, 0, len(out.Users))
	for _, u := range out.Users {
		prefs := make(map[domain.Channel]bool, len(u.Preferences))
		for ch, enabled := range u.Preferences { //nolint:mapsloop // key type conversion string→domain.Channel required; maps.Copy not applicable
			prefs[domain.Channel(ch)] = enabled
		}
		contacts = append(contacts, port.UserContact{
			UserID:      u.UserID,
			Email:       u.Email,
			Locale:      u.Locale,
			Status:      u.Status,
			Preferences: prefs,
		})
	}
	return contacts, nil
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
