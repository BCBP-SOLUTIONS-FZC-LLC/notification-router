package eventbus

import "embed"

// schemasFS holds the JSON Schema definitions for every event this service
// produces. These files are matched against the Glue Schema Registry by
// content at startup via GetSchemaByDefinition (GlueCodec.NewGlueCodec) —
// a definition not registered as AVAILABLE causes a startup failure.
//
// File naming convention: snake_case filename → PascalCase Glue schema name
// via the schemaFileNames map in glue_codec.go (e.g. notification_created.json
// → NotificationCreated). Add one entry to schemaFileNames for each new file.
//
//go:embed schemas/*.json
var schemasFS embed.FS
