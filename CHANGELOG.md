# Changelog

All notable changes to this service are documented here. Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versioning aligned with SemVer (see `VERSIONING.md`).

This service has never been deployed to any environment — there is no released version yet, so everything lives under `[Unreleased]`. The file tracks what is currently designed, not a phase-by-phase build history; the full development diary is available via `git log`.

---

## [Unreleased]

### Added (2026-12-16 — LLD v0.1.0 initial design)

- **LLD v0.1.0** `docs/lld/lld-notification-router.md` — comprehensive 20-section low-level design covering event consumption, deduplication, catalog lookup, recipient resolution, preference loading, tenant policy, collapse rules, cascade holds, transactional write, outbox relay, and Valkey counter management.
- **`.claude/`** documentation suite — `CLAUDE.md`, `architecture.md`, `database-schema.md`, `key-files.md`, `operations.md`, `request-flows.md`, `intake-queues-events.md`, agent definitions, hook scripts, and `settings.json`.
- **`.github/`** CI workflows — `ci.yml` (tidy, fmt-check, vet, lint, arch-lint, test, build, schema-check), `changelog-check.yml`, issue templates, PR template, security policy.
- **`docs/observability/`** — three-tier metric implementation README, generated metric registry, and per-alert runbooks (DLQ spike, outbox lag, recipient unresolved, schema invalid spike).
- **`docs/errors.md`** — error code catalogue for the router's non-HTTP event-processing errors.
- **Root files** — `ARCHITECTURE.md`, `CONTRIBUTING.md`, `VERSIONING.md`, `.env-example`, updated `.gitignore`.

---

## [0.1.0] — not yet released

Initial LLD draft. No code, no deployment.

---

[Unreleased]: https://github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/compare/HEAD...HEAD
[0.1.0]: https://github.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/releases/tag/v0.1.0
