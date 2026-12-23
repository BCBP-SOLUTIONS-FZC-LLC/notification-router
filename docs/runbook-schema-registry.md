# Runbook: AWS Glue Schema Registry

## The contract

`notification-router` publishes to two SNS topics, each backed by its own AWS
Glue Schema Registry (SCHEMA-7, LLD §7.3). At startup, `eventbus.NewGlueCodec`
(one per registry) resolves each produced schema's version UUID **by definition**:
`glue:GetSchemaByDefinition` with this binary's own embedded `schemas/*.json` file.
The version must be `AVAILABLE`.

- Each build stamps the version that actually describes its payloads — never
  merely the registry's latest.
- The UUID is fixed for the life of the pod. There is **no background refresher**.
- Startup fails fast if any produced schema's definition isn't registered — the
  pod CrashLoops. Stamping events with a wrong version is worse than not starting.

### Registries

| Registry env var | SNS topic | Events |
|---|---|---|
| `GLUE_REGISTRY_NOTIFICATION_EVENTS_NAME` | `notification.events` | NotificationCreated, NotificationRead, NotificationDeliveryFailed |
| `GLUE_REGISTRY_NOTIFICATION_DISPATCH_NAME` | `notification-dispatch` | Email/Push/Slack/TeamsDeliveryRequested |

### Schema files

`internal/adapter/outbound/eventbus/schemas/` holds 7 JSON Schema files (all
produced). The file → Glue schema name mapping is hand-maintained in two places:

- `schemaFileNames` in `glue_codec.go` (runtime: embedding, validation, Glue lookup)
- `.github/scripts/stage-produced-event-schemas.sh` (CI: stages produced subset, renamed to PascalCase, per registry lane)

## Symptoms of schema problems

| Symptom | Likely cause |
|---|---|
| Pod CrashLoops with "resolve glue schema" panic | Schema not registered or not `AVAILABLE` in Glue |
| `platform_dlq_messages_total{reason="schema_invalid"}` rising | Consumed event payload violates embedded schema |
| `NotificationRouterSchemaValidationErrors` alert | Schema mismatch between producer and this service's embedded schema |

## Diagnosing a startup failure

1. Check the panic message — it names the schema (e.g. `NotificationCreated`) and the registry.
2. Run `make schema-verify` to list what is registered:
   ```bash
   GLUE_REGISTRY_NOTIFICATION_EVENTS_NAME=notification-events \
   GLUE_REGISTRY_NOTIFICATION_DISPATCH_NAME=notification-dispatch \
   make schema-verify
   ```
3. If the definition isn't registered, trigger `schema-registry.yml` CI workflow:
   ```bash
   gh workflow run schema-registry.yml
   ```
4. If the definition differs from every registered version, the embedded schema
   was changed without registering the new version. Fix the schema and re-register.

## Lifting a schema freeze

If `SCHEMA_FREEZE=true` is set in the environment, schema registration is blocked:
```bash
# Check freeze status
gh api repos/${REPO}/environments/staging/variables/SCHEMA_FREEZE

# Lift the freeze
gh variable delete SCHEMA_FREEZE --env staging
```

The `freeze-watchdog.yml` CI workflow fires daily and alerts if the freeze has
been active for more than 24h (warning) or 72h (critical).

## Registering a new schema version

1. Bump the schema JSON in `internal/adapter/outbound/eventbus/schemas/`.
2. Push to `main` — `schema-registry.yml` CI workflow registers it automatically
   after the test suite passes.
3. Wait for the registration to complete, then deploy. Pods will resolve the new
   version UUID at startup.

## Recovery from outbox dead-letters caused by schema mismatch

See [`runbook-outbox-dead-letter.md`](runbook-outbox-dead-letter.md) for the
replay procedure. Schema-related dead-letters have
`last_error` containing `SchemaVersionId` or `ValidationException`.
