// Package valkey implements port.Cache backed by Valkey (Redis-compatible).
// Cache is advisory-only — every miss, timeout, or outage must fall through to
// Postgres; /readyz stays ready ("cache degraded") while Postgres is healthy
// even if the cache is down.
package valkey

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/metrics"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/port"
	"github.com/redis/go-redis/v9"
)

// Cache implements port.Cache.
type Cache struct {
	client *redis.Client
	logger port.Logger
}

var _ port.Cache = (*Cache)(nil)

// Timeouts are tight so a slow Valkey degrades to a fast miss rather than
// stalling the event processing pipeline. Retries are off — the cache is
// advisory (CACHE-9): one failed attempt is just a miss that falls through
// to Postgres.
const (
	dialTimeout   = 100 * time.Millisecond
	readTimeout   = 50 * time.Millisecond
	writeTimeout  = 50 * time.Millisecond
	maxRetries    = -1 // go-redis: -1 disables command retries
	dialerRetries = 1  // go-redis: one dial attempt, no backoff sleep
)

// New creates a Cache from addr. addr may be plain host:port or a full URL
// (redis://user:pass@host or rediss://... for TLS — required in production).
func New(addr string) *Cache {
	opts, err := redis.ParseURL(addr)
	if err != nil {
		opts = &redis.Options{Addr: addr}
	}
	if opts.DialTimeout == 0 {
		opts.DialTimeout = dialTimeout
	}
	if opts.ReadTimeout == 0 {
		opts.ReadTimeout = readTimeout
	}
	if opts.WriteTimeout == 0 {
		opts.WriteTimeout = writeTimeout
	}
	if opts.MaxRetries == 0 {
		opts.MaxRetries = maxRetries
	}
	if opts.DialerRetries == 0 {
		opts.DialerRetries = dialerRetries
	}
	return &Cache{client: redis.NewClient(opts)}
}

// WithLogger sets the logger used for failed-operation WARN lines.
func (c *Cache) WithLogger(log port.Logger) *Cache {
	c.logger = log
	return c
}

// cacheErr counts a failed cache operation and returns err unchanged.
func cacheErr(op string, err error) error {
	if err != nil {
		metrics.IncCacheError(op)
	}
	return err
}

// knownKeyTypes bounds the key_type label to the notif:* families built by
// the service; anything else is reported as "other".
var knownKeyTypes = map[string]bool{
	"tenant": true, "roster": true, "contact": true, "prefs": true,
	"billing-contact": true, "user-tenants": true, "cascade": true,
	"unread": true, "dedup": true,
}

// keyType returns the family of a notif:{type}:... key.
func keyType(key string) string {
	parts := strings.SplitN(key, ":", 3)
	if len(parts) >= 2 && parts[0] == "notif" && knownKeyTypes[parts[1]] {
		return parts[1]
	}
	return "other"
}

const maxLoggedKeys = 10

func logKeys(keys []string) string {
	if len(keys) <= maxLoggedKeys {
		return strings.Join(keys, ",")
	}
	return fmt.Sprintf("%s (+%d more)", strings.Join(keys[:maxLoggedKeys], ","), len(keys)-maxLoggedKeys)
}

// Get returns ("", nil) on cache miss.
func (c *Cache) Get(ctx context.Context, key string) (string, error) {
	val, err := c.client.Get(ctx, key).Result()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return "", nil
		}
		return "", cacheErr("get", err)
	}
	return val, nil
}

func (c *Cache) Set(ctx context.Context, key string, value string, ttl time.Duration) error {
	return cacheErr("set", c.client.Set(ctx, key, value, ttl).Err())
}

func (c *Cache) SetNX(ctx context.Context, key string, value string, ttl time.Duration) (bool, error) {
	ok, err := c.client.SetNX(ctx, key, value, ttl).Result()
	return ok, cacheErr("setnx", err)
}

// Del is the single choke point for every cache invalidation. A failed
// DEL is logged here so the lost invalidation is visible.
func (c *Cache) Del(ctx context.Context, keys ...string) error {
	if len(keys) == 0 {
		return nil
	}
	err := cacheErr("del", c.client.Del(ctx, keys...).Err())
	if err != nil && c.logger != nil {
		types := make([]string, 0, len(keys))
		seen := make(map[string]bool, len(keys))
		for _, k := range keys {
			kt := keyType(k)
			if !seen[kt] {
				seen[kt] = true
				types = append(types, kt)
			}
		}
		c.logger.Warn("valkey: cache invalidation failed — entries may be served stale until TTL expiry", map[string]any{
			"key_types": strings.Join(types, ","),
			"keys":      logKeys(keys),
			"error":     err.Error(),
		})
	}
	return err
}

// Incr atomically increments the integer stored at key by 1 and returns the
// new value. Used exclusively for notif:unread counters (CACHE-2).
func (c *Cache) Incr(ctx context.Context, key string) (int64, error) {
	val, err := c.client.Incr(ctx, key).Result()
	return val, cacheErr("incr", err)
}

func (c *Cache) Health(ctx context.Context) error {
	return c.client.Ping(ctx).Err()
}

func (c *Cache) Close() error {
	return c.client.Close()
}
