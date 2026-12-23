// Package api embeds this service's machine-readable event contract so the
// running binary carries it without depending on the source tree being present
// at runtime. Used by make schema-verify and schema governance tooling.
package api

import _ "embed"

// AsyncAPISpec is the verbatim contents of asyncapi.yaml, embedded at
// compile time. Used by cmd/router/main.go to pass the spec to schema
// governance tooling and by the schema-verify Makefile target.
//
//go:embed asyncapi.yaml
var AsyncAPISpec []byte
