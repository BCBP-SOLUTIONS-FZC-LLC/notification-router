# Versioning and releases

This repository is a **deployed Go microservice**, not a library other services `go get` — `pkg/requestctx` is an internal helper for this process, and the `go.mod` module path exists so this repo's own code compiles, not for import by sibling repos. What gets versioned here is the **container image** (`ghcr.io/bcbp-solutions-fzc-llc/notification-router`) and the **Helm chart** (`deploy/helm/`) that deploys it, plus the runtime contract `notification-dispatcher`, `notification-api`, `notification-jobs`, and the 9 upstream event producers depend on. Versions are published with **Git tags** and described in [CHANGELOG.md](./CHANGELOG.md).

This document follows the same SemVer / image-tag / maintainer-process layout as [`iam-org-membership/VERSIONING.md`](https://github.com/BCBP-SOLUTIONS-FZC-LLC/iam-org-membership/blob/main/VERSIONING.md).

## Semantic versioning (SemVer)

We use [SemVer 2.0.0](https://semver.org/): `MAJOR.MINOR.PATCH` (e.g. `v1.2.3`).

| Bump | When you change | Examples |
|------|-----------------|----------|
| **MAJOR** | Breaking change in the runtime contract (§ below) | Dropping or renaming an intake queue, changing `processed_events.consumer` values, restructuring outbox topic routing, removing a produced event `type` or its frozen payload field names, a required env var rename, an incompatible `values.yaml` restructure |
| **MINOR** | New backward-compatible capability | A new notification type consumed from an existing queue, a new outbound channel, a new optional env var / Helm value, a new produced event type, a new Valkey key family, a new `notifications_notification_router_*` metric, an additive payload field |
| **PATCH** | Backward-compatible fix | Bug fix (e.g. a consumer reading the wrong payload field name), performance improvement, dependency bump with no observable behaviour change, documentation-only correction |

### What counts as the runtime contract

This service has no REST API surface and no Go package for another service to import — its "public API" is the wire/deployment contract every caller and operator depends on. Treat the following as frozen in the same spirit `iam-org-membership`'s endpoint catalogue intends:

| In scope (SemVer applies) | Out of scope (may change without MAJOR) |
|---------------------------|------------------------------------------|
| The 9 intake queue names (`auth-notification-q`, `membership-notification-q`, `tenant-notification-q`, `user-notification-q`, `delegation-notification-q`, `wf-workflow-notification-q`, `tender-notification-q`, `billing-notification-q`, `llm-notification-q`) and the event types consumed from each | `internal/*` package structure, exported Go identifiers, file layout — nothing here is imported by another module |
| The 7 produced event `type` names and their payload fields — 3 on `notification.events` (`NotificationCreated`, `NotificationRead`, `NotificationDeliveryFailed`), 4 on `notification-dispatch` (`EmailDeliveryRequested`, `PushDeliveryRequested`, `SlackDeliveryRequested`, `TeamsDeliveryRequested`) — (`internal/core/domain/event.go`'s `Event*` constants) | Envelope field order / JSON key sort; the Glue wire-format header internals |
| `processed_events.consumer` values — the queue name string per consumer (e.g. `"auth-notification-q"`) | Internal dedup implementation details (`port.Inbox` over platform-events' inbox) |
| Domain error **codes** (`internal/core/domain/errors.go` sentinels, e.g. `ErrDedup`, `ErrTenantGate`, `ErrUserGate`) — these affect DLQ classification and metric labels | Exact error `message` wording |
| Required env var **names and semantics** (`.env-example`; genuinely required outside dev: `PG_*`, `VALKEY_URL`, all 9 `SQS_*_QUEUE_URL`, `SNS_NOTIFICATION_EVENTS_TOPIC_ARN`, `SNS_NOTIFICATION_DISPATCH_TOPIC_ARN`, `GLUE_REGISTRY_NOTIFICATION_EVENTS_NAME`, `GLUE_REGISTRY_NOTIFICATION_DISPATCH_NAME`) | Env var **defaults** (`COLLAPSE_WINDOW_SECONDS=300`, `CASCADE_HOLD_TTL_SECONDS=120`, etc.) — tunable without a MAJOR bump unless the new default itself breaks a documented invariant |
| `deploy/helm/values.yaml` top-level key names and shapes consumers actually set (`image.*`, `env`, `envFromSecret`, `cronjobs`, `autoscaling`, `service.*`, `networkPolicy.*`) | Chart internals (`_helpers.tpl`, template structure) not exposed as a `values.yaml` key |
| Prometheus metric **names** (`internal/adapter/outbound/metrics/business.go`, three-tier hierarchy) — `platform_*`, `notifications_notification_router_*`; dashboards and alert rules key off these exact names | Metric **label cardinality** beyond what's documented, histogram bucket boundaries |

### Guarantees

- **Pre-`v1.0.0` (current status):** per [SemVer §4](https://semver.org/#spec-item-4), anything may change at any time while the major version is `0` — this service has never been deployed to any environment (per [CHANGELOG.md](CHANGELOG.md)'s own statement) and has not yet committed to a stable *service* contract via a Git tag. The table above still indicates what's *more* disruptive within `v0.x`.
- **MAJOR (once `v1` ships):** we avoid breaking changes to the runtime contract within `v1.x`. A breaking change ships as `v2.0.0` with migration notes in the CHANGELOG.
- **MINOR:** safe to redeploy without changing intake queue subscriptions, event type filters, or Helm values, unless you opt into a new capability.
- **PATCH:** drop-in image replacement; upgrade recommended for security fixes.

## Supported releases

| Version | Status | Image tag | Notes |
|---------|--------|-----------|-------|
| *(none tagged)* | **Unreleased** | — | [CHANGELOG.md](CHANGELOG.md) lives entirely under `[Unreleased]`. Helm chart `version` is `0.1.0-phase0` (`appVersion` currently `"0.1.0"` — bump both, and normalize the `-phase0` suffix away, in lockstep with the first Git tag). No live deployment yet, so no support window has started |
| `< v0.1.0` | — | — | No tagged Git releases |

**This service is not yet safe to release even once `make ci` is green.** The first deployment is blocked until the deployment gating prerequisites below are verified in the target environment:

1. `notification-common` schema migrations have been applied (via `notification-api`'s Helm pre-install hook).
2. All 9 SQS intake queues and their DLQs are provisioned and have a valid `RedrivePolicy` (checked at startup via `RequireDLQ`).
3. Both SNS outbound topics (`notification.events`, `notification-dispatch`) are provisioned.
4. Both Glue Schema Registries (`notification-events`, `notification-dispatch`) are provisioned and all 7 produced schemas are `AVAILABLE` (`make schema-verify`).
5. IAM Org & Membership has admitted the `notification-system` principal on routes I-9, I-17, I-21 (confirmed in its access-matrix test `TestNotificationSystemAllowedRoutes_StableKeys`).
6. User Profile has admitted the `notification-system` principal on the batch notification-context endpoint.

This service has no formal support-window policy yet, since nothing is running in production against a tagged release. Once a `v1.0.0` ships, security fixes will follow the same platform convention as `iam-org-membership`: security-only fixes for a period the platform team sets (typically ~6 months after the next major).

## Consume a release

This service is **not** consumed via `go get` — do not add this module as a dependency of another Go service. It is consumed as a **container image** on the mesh (metrics port 9090 only; no HTTP API), via the **Helm chart** in `deploy/helm/`. Downstream services consume its outbox events by subscribing to `notification.events` or `notification-dispatch` SNS topics.

### Pull and verify the image

Once a tag exists:

```bash
docker pull ghcr.io/bcbp-solutions-fzc-llc/notification-router:v0.1.0
```

**Today** only `main`-branch images are published. Every image pushed from `ci.yml` is signed keylessly via Sigstore/Cosign — verify before deploying:

```bash
# main-branch builds (current — signed by ci.yml's push job)
cosign verify \
  --certificate-identity-regexp "^https://github\.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/.github/workflows/.*@refs/heads/(main|master)$" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  ghcr.io/bcbp-solutions-fzc-llc/notification-router@<digest>
```

Tagged releases, published by `.github/workflows/release.yml`, use `@refs/tags/` in the identity regexp:

```bash
# tagged releases (signed by release.yml's docker job)
cosign verify \
  --certificate-identity-regexp "^https://github\.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/.github/workflows/.*@refs/tags/.*$" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  ghcr.io/bcbp-solutions-fzc-llc/notification-router@<digest>
```

### Image tag scheme

`release.yml`'s `docker/metadata-action` step produces, per tag push:

| Tag pattern | Produced for | Example (from `v1.2.3`) |
|-------------|--------------|--------------------------|
| `vMAJOR.MINOR.PATCH` | Every release | `v1.2.3` |
| `vMAJOR.MINOR` | Every release | `v1.2` |
| `vMAJOR` | Every release | `v1` |
| `latest` | Stable releases only (no pre-release suffix) | `latest` |

Separately, `ci.yml` pushes the image on every merge to `main` with git SHA / branch tags — pin production by a **release tag or digest**, not `latest` or an untagged `main` build.

| Pin style | Use when |
|-----------|----------|
| `vMAJOR.MINOR.PATCH` | Production; exact reproducibility (recommended) |
| `vMAJOR.MINOR` | Accept PATCH updates automatically |
| `vMAJOR` | Accept MINOR/PATCH updates automatically — not recommended before `v1.0.0` |
| `latest` / untagged `main` | Local/dev experiments only; never production |

### Deploy via Helm

```bash
helm upgrade notification-router ./deploy/helm \
  --install \
  --namespace notification \
  --set image.tag=v0.1.0
```

`image.tag` (`deploy/helm/values.yaml`) defaults to the chart's own `appVersion` (`Chart.yaml`) when unset. Chart `version`/`appVersion` are bumped manually alongside the Git tag; they are **not** derived automatically from the tag by any workflow today.

The chart deploys **one** `Deployment` (the `notification-router` binary — 9 SQS consumers + outbox runner + metrics mux, all in-process) plus **one** `CronJob` (`processed-events-prune`, daily), from the same image.

## Maintainer release process

`.github/workflows/release.yml` implements the validate → build → docker (CVE scan/sign) → publish pipeline, modeled on sibling `iam-org-membership`'s release workflow.

When cutting a tagged release:

1. **Merge** all changes for the release to `main`. Confirm the deployment gating prerequisites in the Supported Releases section above are resolved before proceeding.

2. **Update `CHANGELOG.md`:** move `[Unreleased]` entries into a new `## [X.Y.Z] - YYYY-MM-DD` section. `release.yml`'s `build` job runs `.github/scripts/verify-changelog-entry.sh`, which fails the release if this section is missing.

3. **Bump `deploy/helm/Chart.yaml`'s `version`/`appVersion`** to match `X.Y.Z` (and drop the current `-phase0` suffix on `version` for the first real tag). Nothing does this automatically.

4. **Run `make ci` locally** to confirm everything is green before tagging:
   ```bash
   make ci   # tidy + fmt-check + vet + lint + arch-lint + test-ci + build
   ```

5. **Run `make schema-verify`** to confirm all 7 produced schemas are `AVAILABLE` in both Glue registries:
   ```bash
   make schema-verify
   ```

6. **Create and push an annotated tag** — this is what triggers `release.yml`:
   ```bash
   git tag -a v0.1.0 -m "v0.1.0"
   git push origin v0.1.0
   ```

7. **The release workflow** (`.github/workflows/release.yml`) runs:
   - `validate-test` / `validate-quality` — the same reusable gates `ci.yml` uses, re-run at the exact tagged commit. `validate-test.yml`'s coverage gate defaults to a **97% threshold**.
   - `build` — verifies the tag matches HEAD, verifies the CHANGELOG entry exists, compiles the single `notification-router` binary for 5 platforms.
   - `docker` — builds and pushes the semver-tagged image, CVE-scans it (fails on CRITICAL/HIGH), generates a CycloneDX SBOM and SLSA provenance, signs with Cosign, then verifies the signature.
   - `publish` — creates the GitHub Release with the CHANGELOG section as notes, plus the binaries/checksums/SBOM/provenance attached.

8. **Notify consumers** — `notification-dispatcher` (subscribes to `notification-dispatch`), `notification-api` (reads `notif:unread:*` counters), and whoever owns the Helm deployment — with upgrade notes if MINOR or MAJOR. Coordinate anything that touches an event `type` name, a queue name, or the `processed_events.consumer` value first — those are the highest-blast-radius parts of this contract.

### Pre-release tags (optional)

| Tag pattern | Meaning |
|-------------|---------|
| `v1.1.0-rc.1` | Release candidate; not for production unless approved |
| `v1.1.0-beta.1` | Early integration testing |

Both should produce a signed, scanned image — but never a `latest` tag.

## Compatibility matrix

| notification-router | Go (`go.mod`) | Shared platform libraries | `platform-schemagov` (`schema-gov` CLI) |
|---|---|---|---|
| Unreleased (`main`) | `1.26.12` | `platform-gincommon/v2` v2.12.0+, `platform-events/v2` v2.5.0+, `platform-pgcommon/v2` v2.2.1+ | `0.4` (`SCHEMA_GOV_IMAGE` in `.env-example`) |

None of those libraries is re-exported — a consumer of this *service* never needs them as a direct dependency of *this* module. Callers depend on the event contract and Valkey key shapes, not on any Go package here.

**Release train coupling:** `notification-router` releases are **coupled to `notification-common`**. When `notification-common` ships a new catalog version (new `type_code`, changed channel rules, new ST-* query), `notification-router` must be updated and released in the same sprint. The dependency version is pinned in `go.mod` and bumped explicitly — never use `latest` or a floating pseudo-version in production.

## Related files

| File | Purpose |
|------|---------|
| [CHANGELOG.md](./CHANGELOG.md) | User-facing history per version — currently entirely `[Unreleased]` |
| [README.md](./README.md) | Mental model, event overview, local dev, CI/CD summary |
| [CONTRIBUTING.md](./CONTRIBUTING.md#deployment) | Deployment pipeline as it exists today (`ci.yml`) |
| [docs/lld/lld-notification-router.md](./docs/lld/lld-notification-router.md) | The runtime contract in full — §16 open-question register, §17 error taxonomy, §18 cross-service dependencies |
| [ARCHITECTURE.md](./ARCHITECTURE.md) | Layer model, ports, failure domains, invariants, threat model |
| [.github/workflows/ci.yml](./.github/workflows/ci.yml) | Current image build / Trivy / Cosign-on-`main` pipeline |
| [.github/workflows/release.yml](./.github/workflows/release.yml) | Tag-triggered release pipeline (validate → build → docker → publish) |
| [deploy/helm/Chart.yaml](./deploy/helm/Chart.yaml) | Helm chart version / app version |
| [go.mod](./go.mod) | Module path and minimum Go version — not a consumable package |
