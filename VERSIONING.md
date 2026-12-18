# Versioning

## SemVer policy

`notification-router` uses [Semantic Versioning 2.0.0](https://semver.org/).

| Bump | When |
|---|---|
| **PATCH** (`0.1.x`) | Bug fixes, performance improvements, documentation corrections, metric additions — no behaviour change visible to producers or consumers |
| **MINOR** (`0.x.0`) | New notification types consumed, new channels supported, new outbound dependencies added, new Valkey cache keys introduced — backward-compatible with producers |
| **MAJOR** (`x.0.0`) | Breaking changes to the event processing contract (e.g. dropping a queue, changing dedup semantics, restructuring the outbox relay topic routing) — requires coordination with all producers and notification-dispatcher |

The service has no REST API surface, so there is no REST versioning concern. The event contract versioning follows the Glue Schema Registry governance model — schema changes must be backward-compatible within the same major schema version.

## Release train

`notification-router` releases are **coupled to `notification-common`**. When `notification-common` ships a new catalog version (new `type_code`, changed channel rules, new ST-* query), `notification-router` must be updated and released in the same sprint. The dependency version is pinned in `go.mod` and bumped explicitly — never use `latest` or a floating pseudo-version in production.

## LLD version

The LLD (`docs/lld/lld-notification-router.md`) carries its own revision number (starting at `v0.1.0`) independent of the service SemVer. LLD revisions are recorded in the LLD's own revision history table (§1). Where LLD and HLD disagree, the HLD (`Notification HLD v0.32`) is authoritative.

## Deployment gating

This service has never been deployed. The first deployment (`v0.1.0`) is blocked until:

1. `notification-common` schema migrations have been applied to the target environment (via `notification-api`'s Helm pre-install hook).
2. All 8 SQS intake queues and their DLQs are provisioned and have a valid `RedrivePolicy` (checked at startup via `RequireDLQ`).
3. Both SNS outbound topics (`notification.events`, `notification-dispatch`) are provisioned.
4. IAM Org & Membership has admitted the `notification-system` principal on routes I-9, I-17, I-21 (confirmed in its access-matrix test `TestNotificationSystemAllowedRoutes_StableKeys`).
5. User Profile has admitted the `notification-system` principal on the batch notification-context endpoint.
