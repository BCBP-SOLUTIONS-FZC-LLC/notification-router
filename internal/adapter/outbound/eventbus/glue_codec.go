package eventbus

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"path"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/core/domain"
	"github.com/BCBP-SOLUTIONS-FZC-LLC/platform-events/v2/pkg/events"
	"github.com/aws/aws-sdk-go-v2/service/glue"
	gluetypes "github.com/aws/aws-sdk-go-v2/service/glue/types"
	"github.com/google/uuid"
)

const (
	glueHeaderVersion byte = 0x03
	glueNoCompression byte = 0x00
	glueHeaderSize         = 18
)

// glueSchemaClient is the subset of *glue.Client used by GlueCodec, extracted
// as an interface so unit tests can substitute a fake without spinning up a
// real AWS Glue endpoint. The concrete type is *glue.Client in production;
// NewGlueCodec accepts the concrete type and stores it as this interface.
type glueSchemaClient interface {
	GetSchemaByDefinition(ctx context.Context, params *glue.GetSchemaByDefinitionInput, optFns ...func(*glue.Options)) (*glue.GetSchemaByDefinitionOutput, error)
}

// GlueCodec implements platform-events' events.Codec directly. It is
// injected per-topic via events.WithCodec at the SNS-publish step (see
// cmd/router/main.go's buildTopicPublisher), not at outbox-enqueue time:
// the transactional outbox always stores plain, validated JSON (codec.go
// NoopCodec / ValidatingCodec job); wire-format encoding is applied
// transiently by the SNS publisher immediately before publish.
//
// Version resolution is by content, not by recency: each schema version UUID
// is looked up with GetSchemaByDefinition using this binary's own embedded
// schemas/*.json. The UUID is fixed for the life of the process. A definition
// not registered yet fails startup, so a deploy that outruns schema-registry.yml
// CrashLoops until registration lands.
//
// One GlueCodec instance covers exactly one Glue registry. This service uses
// two registries — one per SNS topic. Construct one per topic with the schema
// names belonging to that topic.
type GlueCodec struct {
	client       glueSchemaClient
	registryName string
	schemas      fs.FS
	mu           sync.RWMutex
	versionCache map[string]string // schema name → schema version UUID
}

var _ events.Codec = (*GlueCodec)(nil)

// NewGlueCodec creates a GlueCodec and resolves, for each name in
// schemaNames, the Glue schema version whose definition matches this
// binary's embedded schema file. Fails fast at startup if any definition
// isn't registered (and AVAILABLE) in registryName. client must be a
// non-nil *glue.Client; it is accepted as the concrete type to keep the
// public API stable and stored as the internal glueSchemaClient interface.
func NewGlueCodec(ctx context.Context, client *glue.Client, registryName string, schemaNames []string) (*GlueCodec, error) {
	return newGlueCodecFromFS(ctx, client, registryName, schemaNames, schemasFS)
}

func newGlueCodecFromFS(ctx context.Context, client glueSchemaClient, registryName string, schemaNames []string, schemas fs.FS) (*GlueCodec, error) {
	c := &GlueCodec{
		client:       client,
		registryName: registryName,
		schemas:      schemas,
		versionCache: make(map[string]string, len(schemaNames)),
	}
	for _, name := range schemaNames {
		id, err := c.fetchVersionID(ctx, name)
		if err != nil {
			return nil, fmt.Errorf(
				"resolve glue schema %q in registry %q by definition: %w — "+
					"this binary's schema version isn't registered yet: wait for "+
					"schema-registry.yml to register it, or run `make schema-verify`",
				name, registryName, err,
			)
		}
		c.versionCache[name] = id
	}
	return c, nil
}

// Encode prepends the 18-byte Glue wire-format header to payload.
func (g *GlueCodec) Encode(ctx context.Context, schemaName string, payload json.RawMessage) ([]byte, string, error) {
	versionID, err := g.versionID(ctx, schemaName)
	if err != nil {
		return nil, "", fmt.Errorf("get glue schema version %q: %w", schemaName, err)
	}
	out, err := prependGlueHeader(versionID, payload)
	if err != nil {
		return nil, "", err
	}
	return out, versionID, nil
}

// Decode strips the 18-byte Glue wire-format header from encoded.
func (g *GlueCodec) Decode(_ context.Context, _ string, encoded []byte) (json.RawMessage, error) {
	return stripGlueHeader(encoded)
}

func stripGlueHeader(encoded []byte) (json.RawMessage, error) {
	if len(encoded) < glueHeaderSize {
		return nil, fmt.Errorf("glue codec: encoded payload is %d bytes — shorter than the %d-byte Glue header", len(encoded), glueHeaderSize)
	}
	if encoded[0] != glueHeaderVersion {
		return nil, fmt.Errorf("glue codec: unexpected header version byte 0x%02x — want 0x%02x", encoded[0], glueHeaderVersion)
	}
	return json.RawMessage(encoded[glueHeaderSize:]), nil
}

func (g *GlueCodec) versionID(ctx context.Context, schemaName string) (string, error) {
	g.mu.RLock()
	id, ok := g.versionCache[schemaName]
	g.mu.RUnlock()
	if ok {
		return id, nil
	}
	id, err := g.fetchVersionID(ctx, schemaName)
	if err != nil {
		return "", err
	}
	g.mu.Lock()
	g.versionCache[schemaName] = id
	g.mu.Unlock()
	return id, nil
}

func (g *GlueCodec) fetchVersionID(ctx context.Context, schemaName string) (string, error) {
	definition, err := registeredDefinition(g.schemas, schemaName)
	if err != nil {
		return "", err
	}
	out, err := g.client.GetSchemaByDefinition(ctx, &glue.GetSchemaByDefinitionInput{
		SchemaId: &gluetypes.SchemaId{
			SchemaName:   &schemaName,
			RegistryName: &g.registryName,
		},
		SchemaDefinition: &definition,
	})
	if err != nil {
		return "", err
	}
	if out.SchemaVersionId == nil {
		return "", fmt.Errorf("nil SchemaVersionId for schema %q in registry %q", schemaName, g.registryName)
	}
	if out.Status != gluetypes.SchemaVersionStatusAvailable {
		return "", fmt.Errorf("schema %q version %s in registry %q is %s, not AVAILABLE", schemaName, *out.SchemaVersionId, g.registryName, out.Status)
	}
	return *out.SchemaVersionId, nil
}

func registeredDefinition(schemas fs.FS, schemaName string) (string, error) {
	entries, err := fs.ReadDir(schemas, "schemas")
	if err != nil {
		return "", err
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") || eventTypeFromSchemaFile(e.Name()) != schemaName {
			continue
		}
		raw, err := fs.ReadFile(schemas, path.Join("schemas", e.Name()))
		if err != nil {
			return "", err
		}
		var compact bytes.Buffer
		if err := json.Compact(&compact, raw); err != nil {
			return "", fmt.Errorf("compact schema %s: %w", e.Name(), err)
		}
		return asciiEscape(compact.Bytes()), nil
	}
	return "", fmt.Errorf("no embedded schema file for %q", schemaName)
}

func asciiEscape(b []byte) string {
	var out strings.Builder
	out.Grow(len(b))
	for len(b) > 0 {
		r, size := utf8.DecodeRune(b)
		b = b[size:]
		switch {
		case r < utf8.RuneSelf:
			out.WriteRune(r)
		case r > 0xFFFF:
			r -= 0x10000
			fmt.Fprintf(&out, "\\u%04x\\u%04x", 0xD800+(r>>10), 0xDC00+(r&0x3FF))
		default:
			fmt.Fprintf(&out, "\\u%04x", r)
		}
	}
	return out.String()
}

func prependGlueHeader(schemaVersionID string, payload []byte) ([]byte, error) {
	id, err := uuid.Parse(schemaVersionID)
	if err != nil {
		return nil, fmt.Errorf("parse schema version UUID %q: %w", schemaVersionID, err)
	}
	out := make([]byte, glueHeaderSize+len(payload))
	out[0] = glueHeaderVersion
	out[1] = glueNoCompression
	copy(out[2:18], id[:])
	copy(out[glueHeaderSize:], payload)
	return out, nil
}

// AllSchemaNames returns the PascalCase Glue / envelope.type name for every
// produced event schema embedded under schemas/. Consumed (producer-owned)
// extracts are omitted so Glue prefetch cannot request schemas this service
// does not register.
func AllSchemaNames() ([]string, error) {
	names, err := allSchemaNamesFromFS(schemasFS)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(names))
	for _, name := range names {
		if domain.IsProducedEvent(name) {
			out = append(out, name)
		}
	}
	return out, nil
}

func allSchemaNamesFromFS(schemas fs.FS) ([]string, error) {
	entries, err := fs.ReadDir(schemas, "schemas")
	if err != nil {
		return nil, err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		names = append(names, eventTypeFromSchemaFile(e.Name()))
	}
	return names, nil
}

// schemaFileNames maps every embedded schemas/*.json filename (snake_case
// from schema-gov extract) to its PascalCase Glue schema name / envelope.type.
// A new produced event needs one entry added here.
var schemaFileNames = map[string]string{
	"notification_created.json":         domain.EventTypeNotificationCreated,
	"notification_read.json":            domain.EventTypeNotificationRead,
	"email_delivery_requested.json":     domain.EventTypeEmailDeliveryRequested,
	"push_delivery_requested.json":      domain.EventTypePushDeliveryRequested,
	"slack_delivery_requested.json":     domain.EventTypeSlackDeliveryRequested,
	"teams_delivery_requested.json":     domain.EventTypeTeamsDeliveryRequested,
	"notification_delivery_failed.json": domain.EventTypeNotificationDeliveryFailed,
}

func eventTypeFromSchemaFile(filename string) string {
	if name, ok := schemaFileNames[filename]; ok {
		return name
	}
	return strings.TrimSuffix(filename, ".json")
}
