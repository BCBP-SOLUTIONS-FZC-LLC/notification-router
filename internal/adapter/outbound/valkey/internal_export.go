// Package valkey – thin wrappers that expose private helpers to the companion
// valkeytest package (which re-exports them to test/unit).
//
// These wrappers are only imported by valkeytest, which lives under internal/
// and is therefore unreachable from cmd/ or any production import path.
// Using distinct Exported* names makes the indirection explicit and auditable.
package valkey

// ExportedKeyType delegates to the private keyType helper.
func ExportedKeyType(key string) string { return keyType(key) }

// ExportedLogKeys delegates to the private logKeys helper.
func ExportedLogKeys(keys []string) string { return logKeys(keys) }

// ExportedCacheErr delegates to the private cacheErr helper.
func ExportedCacheErr(op string, err error) error { return cacheErr(op, err) }
