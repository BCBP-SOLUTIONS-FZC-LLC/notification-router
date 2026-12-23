// Package valkeytest re-exports private helpers from the parent valkey package
// so external test suites (e.g. test/unit) can call them without breaking the
// package's encapsulation in production code.
//
// This file is NOT tagged with a build constraint: it lives under internal/ so
// only packages within this module can import it. It is compiled into every
// test binary that imports it, contributing zero bytes to the production binary
// (the valkeytest package is never imported by cmd/ or non-test adapter code).
package valkeytest

import (
	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/outbound/valkey"
)

// KeyType exposes the unexported keyType helper.
//
// keyType returns the family portion of a notif:{family}:... cache key, or
// "other" when the key does not match a known notif: prefix.
func KeyType(key string) string {
	return valkey.ExportedKeyType(key)
}

// LogKeys exposes the unexported logKeys helper.
//
// logKeys formats a slice of cache keys for log output, truncating at 10
// entries with a "(+N more)" suffix.
func LogKeys(keys []string) string {
	return valkey.ExportedLogKeys(keys)
}

// CacheErr exposes the unexported cacheErr helper.
//
// cacheErr increments the cache-error metric for op when err is non-nil and
// returns err unchanged (nil or non-nil).
func CacheErr(op string, err error) error {
	return valkey.ExportedCacheErr(op, err)
}
