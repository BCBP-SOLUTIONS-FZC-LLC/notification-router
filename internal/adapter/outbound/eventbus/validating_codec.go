package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"strings"
	"sync"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

// ValidatingCodec wraps another Codec and validates the payload JSON against
// the embedded JSON Schema for its event type before delegating to the inner
// Encode. A validation failure fails the outbox insert (ATOMIC-1) — a
// malformed event is rejected at the source rather than discovered by a
// downstream consumer. Mirrors iam-org-membership's ValidatingCodec.
type ValidatingCodec struct {
	inner   Codec
	schemas map[string]*jsonschema.Schema
	mu      sync.RWMutex
}

// NewValidatingCodec loads every schemas/*.json file at construction and
// caches the compiled schemas. Encode fails closed: a payload for an event
// type with no compiled schema is rejected so an event type added without a
// matching schema-gov extract can never reach the outbox.
func NewValidatingCodec(inner Codec) (*ValidatingCodec, error) {
	return newValidatingCodecFromFS(inner, schemasFS)
}

func newValidatingCodecFromFS(inner Codec, schemas fs.FS) (*ValidatingCodec, error) {
	c := &ValidatingCodec{inner: inner, schemas: make(map[string]*jsonschema.Schema)}
	entries, err := fs.ReadDir(schemas, "schemas")
	if err != nil {
		// Zero embedded files → nothing to load. Validation is a no-op until
		// real event schemas land. Intentional soft-fail so scaffolding boots
		// without Phase-3 artefacts.
		return c, nil //nolint:nilerr
	}
	compiler := jsonschema.NewCompiler()
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		data, rerr := fs.ReadFile(schemas, path.Join("schemas", e.Name()))
		if rerr != nil {
			return nil, fmt.Errorf("read schema %s: %w", e.Name(), rerr)
		}
		name := eventTypeFromSchemaFile(e.Name())
		var doc any
		if err := json.Unmarshal(data, &doc); err != nil {
			return nil, fmt.Errorf("parse schema %s: %w", e.Name(), err)
		}
		if err := compiler.AddResource(name, doc); err != nil {
			return nil, fmt.Errorf("register schema %s: %w", e.Name(), err)
		}
		sch, err := compiler.Compile(name)
		if err != nil {
			return nil, fmt.Errorf("compile schema %s: %w", e.Name(), err)
		}
		c.schemas[name] = sch
	}
	return c, nil
}

// ErrNoSchema is returned (wrapped) by Validate when no embedded schema
// exists for the event type. The inbound consumer treats it as pass-through
// so an event type this service doesn't model yet still reaches ackUnknown.
var ErrNoSchema = errors.New("no compiled schema registered for this event type")

// Encode validates payload against the schema registered for eventType, then
// delegates to the inner codec. Fails closed: an eventType with no compiled
// schema is an error so a new event type shipped without a matching embedded
// schema can never reach the outbox unvalidated.
func (c *ValidatingCodec) Encode(ctx context.Context, eventType string, payload json.RawMessage) ([]byte, string, error) {
	if err := c.Validate(eventType, payload); err != nil {
		return nil, "", err
	}
	return c.inner.Encode(ctx, eventType, payload)
}

// Decode delegates to the inner codec unchanged.
func (c *ValidatingCodec) Decode(ctx context.Context, schemaID string, encoded []byte) (json.RawMessage, error) {
	return c.inner.Decode(ctx, schemaID, encoded)
}

// Validate checks payload against the embedded schema for eventType. It
// backs both Encode (produced events, before the outbox insert) and the
// inbound SQS consumer's schema check (consumed events, before Handle).
// Returns an error wrapping ErrNoSchema when eventType has no schema.
func (c *ValidatingCodec) Validate(eventType string, payload []byte) error {
	c.mu.RLock()
	sch, ok := c.schemas[eventType]
	c.mu.RUnlock()
	if !ok {
		return fmt.Errorf("validate %s: %w", eventType, ErrNoSchema)
	}
	var doc any
	if err := json.Unmarshal(payload, &doc); err != nil {
		return fmt.Errorf("validate %s: payload is not JSON: %w", eventType, err)
	}
	if err := sch.Validate(doc); err != nil {
		return fmt.Errorf("validate %s: %w", eventType, err)
	}
	return nil
}
