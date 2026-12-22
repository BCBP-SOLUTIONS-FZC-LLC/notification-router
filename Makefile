# -----------------------------
# CONFIG
# -----------------------------
-include .env

APP_NAME      ?= notification-router
APP_ENV       ?= dev
GO            ?= go
BUILD_VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo "dev")

# Private modules — resolved via SSH (git@github.com:) using the global URL
# rewrite. No tokens needed for local dev; an SSH key registered with the
# BCBP-SOLUTIONS-FZC-LLC org is required.
export GOPRIVATE  ?= github.com/BCBP-SOLUTIONS-FZC-LLC/*
export GONOSUMDB  ?= github.com/BCBP-SOLUTIONS-FZC-LLC/*

# Docker socket for testcontainers-go (Mac Docker Desktop uses a user socket).
DOCKER_SOCKET     := $(shell [ -S /Users/$(USER)/.docker/run/docker.sock ] && echo "unix:///Users/$(USER)/.docker/run/docker.sock" || echo "unix:///var/run/docker.sock")
export DOCKER_HOST ?= $(DOCKER_SOCKET)

export APP_NAME APP_ENV BUILD_VERSION

# Test package groups (explicit to handle per-group build tags cleanly).
TEST_UNIT_PKGS     := ./test/unit/...
TEST_POSTGRES_PKGS := ./test/postgres/...
TEST_INT_PKGS      := ./test/integration/...

# Every test/postgres/*.go test func calls t.Parallel() and spins its own
# testcontainers Postgres (create+migrate+grant, ~1-2s) — capped, not
# GOMAXPROCS-wide, so we don't spin 10+ containers at once on a dev machine
# and reintroduce Docker resource-contention flakes. Override on the CLI
# (e.g. `make test-postgres TEST_POSTGRES_PARALLEL=8`) on a bigger box.
TEST_POSTGRES_PARALLEL ?= 4

# Every build tag the test/ tree declares.
ALL_TEST_TAGS := integration

# White-box (package-internal) tests included in unit runs.
TEST_INTERNAL_PKGS := ./cmd/router/... \
                      ./internal/adapter/inbound/consumer/... \
                      ./internal/adapter/outbound/billing/... \
                      ./internal/adapter/outbound/eventbus/... \
                      ./internal/adapter/outbound/httpx/... \
                      ./internal/adapter/outbound/iamorgm/... \
                      ./internal/adapter/outbound/metrics/... \
                      ./internal/adapter/outbound/postgres/... \
                      ./internal/adapter/outbound/tender/... \
                      ./internal/adapter/outbound/userprofile/... \
                      ./internal/adapter/outbound/valkey/... \
                      ./internal/core/port/... \
                      ./internal/core/service/... \
                      ./pkg/...

COVER_PKG_LIST := $(shell $(GO) list ./internal/... ./pkg/... 2>/dev/null | tr '\n' ',' | sed 's/,$$//')

SCHEMA_GOV_IMAGE    ?= ghcr.io/bcbp-solutions-fzc-llc/platform-schemagov:0.4
# Image is published linux/amd64 only; Apple Silicon needs this for pull/run.
SCHEMA_GOV_PLATFORM ?= linux/amd64

# trivy: local mirror of the CI CVE scan gate — build the amd64 image, then
# fail on CRITICAL/HIGH/UNKNOWN CVEs that have a fix (.trivyignore applies
# automatically). The Dockerfile needs the go_private_token build secret:
# GO_PRIVATE_TOKEN from the environment, else `gh auth token`.
TRIVY_IMAGE ?= notification-router-trivy
GO_PRIVATE_TOKEN ?= $(shell gh auth token 2>/dev/null)
export GO_PRIVATE_TOKEN

# -----------------------------
# SETUP
# -----------------------------

.PHONY: setup
setup:
	@test -f .env || cp .env-example .env
	@mkdir -p .git/hooks
	@test -f .githooks/pre-commit && cp .githooks/pre-commit .git/hooks/pre-commit && chmod +x .git/hooks/pre-commit || true
	@test -f .githooks/pre-push && cp .githooks/pre-push .git/hooks/pre-push && chmod +x .git/hooks/pre-push || true
	@echo "Environment ready (.env)"

.PHONY: install-hooks
install-hooks:
	@mkdir -p .git/hooks
	@cp .githooks/pre-commit .git/hooks/pre-commit
	@cp .githooks/pre-push .git/hooks/pre-push
	@chmod +x .git/hooks/pre-commit .git/hooks/pre-push
	@echo "Installed git hooks"

# godoc: serve package documentation locally using pkgsite.
# Opens http://localhost:8080 — browse to the module path in the UI.
.PHONY: godoc
godoc:
	@echo "Starting pkgsite at http://localhost:8080 — press Ctrl-C to stop"
	$(GO) run golang.org/x/pkgsite/cmd/pkgsite@latest -open .

# pin-base-images: fetch and pin the current SHA digests for Dockerfile base
# images. Writes the digests both to the Dockerfile FROM lines and to
# .docker-digests (a checked-in provenance recordmak). CI verifies the two match.
.PHONY: pin-base-images
pin-base-images:
	@echo "Fetching SHA digests for Dockerfile base images..."
	@GOLANG_DIGEST=$$(docker buildx imagetools inspect golang:1.26.12-alpine --format '{{.Manifest.Digest}}') && \
	 DEBIAN_DIGEST=$$(docker buildx imagetools inspect debian:bookworm-slim --format '{{.Manifest.Digest}}') && \
	 DISTROLESS_DIGEST=$$(docker buildx imagetools inspect gcr.io/distroless/static-debian12:nonroot --format '{{.Manifest.Digest}}') && \
	 sed -i.bak -E \
	   -e "s|^FROM golang:1.26.12-alpine(@sha256:[0-9a-f]+)?|FROM golang:1.26.12-alpine@$$GOLANG_DIGEST|" \
	   -e "s|^FROM debian:bookworm-slim(@sha256:[0-9a-f]+)?|FROM debian:bookworm-slim@$$DEBIAN_DIGEST|" \
	   -e "s|^FROM gcr.io/distroless/static-debian12:nonroot(@sha256:[0-9a-f]+)?|FROM gcr.io/distroless/static-debian12:nonroot@$$DISTROLESS_DIGEST|" \
	   Dockerfile && rm -f Dockerfile.bak && \
	 echo "golang:1.26.12-alpine $$GOLANG_DIGEST" > .docker-digests && \
	 echo "gcr.io/distroless/static-debian12:nonroot $$DISTROLESS_DIGEST" >> .docker-digests && \
	 echo "debian:bookworm-slim $$DEBIAN_DIGEST" >> .docker-digests && \
	 echo "Digests written to .docker-digests — commit both Dockerfile and .docker-digests"

.PHONY: help
help:
	@echo "Available commands:"
	@echo "  make setup              - copy .env-example to .env if missing; install .githooks/pre-commit + pre-push"
	@echo "  make install-hooks      - (re)install .githooks/pre-commit + pre-push into .git/hooks"
	@echo "  make tidy               - go mod tidy"
	@echo "  make fmt                - go fmt ./..."
	@echo "  make fmt-check          - verify gofmt formatting (mirrors CI)"
	@echo "  make vet                - go vet (default build + every test build tag)"
	@echo "  make lint               - run golangci-lint (default build + every test build tag)"
	@echo "  make arch-lint          - run go-arch-lint against .go-arch-lint.yml"
	@echo "  make metrics-lint       - platform-gincommon metricslint on /metrics scrape"
	@echo "  make metrics-inventory  - regenerate docs/observability/metric-registry.md"
	@echo "  make test               - unit + postgres + integration tests (requires Docker)"
	@echo "  make test-ci            - test with race detector + coverage (used in CI)"
	@echo "  make test-unit          - unit tests only (no Docker required)"
	@echo "  make test-postgres      - Postgres + RLS integration tests (requires Docker)"
	@echo "  make test-integration   - cross-layer integration tests (SNS/SQS/Glue via floci)"
	@echo "  make test-smoke         - CI-only image gate: size <=100MB + startup-gate check"
	@echo "  make race               - all tests with -race flag"
	@echo "  make run                - start the binary locally (sources .env; requires docker-up first)"
	@echo "  make docs-serve         - open AsyncAPI Studio for api/asyncapi.yaml (requires npx)"
	@echo "  make build              - compile bin/notification-router"
	@echo "  make cover              - coverage HTML report"
	@echo "  make cover-func         - coverage summary by function"
	@echo "  make ci                 - tidy + fmt-check + vet + lint + arch-lint + test-ci + build"
	@echo "  make helm-check         - helm lint + template + kubeconform (mirrors validate-helm.yml)"
	@echo "  make test-e2e           - end-to-end tests (requires Docker)"
	@echo "  make trivy              - build the image and Trivy-scan it like CI (CRITICAL/HIGH/UNKNOWN, fixed only)"
	@echo "  make godoc              - serve local godoc/pkgsite at http://localhost:8080"
	@echo "  make pin-base-images    - fetch + pin SHA digests for Dockerfile base images"
	@echo "  make docker-up          - start local PG + PgBouncer + Valkey + floci + floci-ui"
	@echo "  make docker-down        - stop local containers"
	@echo "  make mod-verify         - go mod verify"
	@echo "  make vuln-check         - govulncheck on internal + pkg"
	@echo "  make clean              - remove build artefacts"
	@echo ""
	@echo "Schema governance (platform-schemagov 0.4):"
	@echo "  make schema-pull        - pull the schema-gov Docker image"
	@echo "  make schema-extract     - derive internal/adapter/outbound/eventbus/schemas/*.json from api/asyncapi.yaml"
	@echo "  make schema-validate    - validate AsyncAPI + event schemas (no AWS needed)"
	@echo "  make schema-diff        - diff two schemas: CURRENT=<path> PROPOSED=<path>"
	@echo "  make schema-register    - register event schemas to both Glue registries (requires AWS)"
	@echo "  make schema-verify      - pre-deploy check: each schema AVAILABLE in both Glue registries (requires AWS)"
	@echo "  make schema-prune       - dry-run: list orphaned Glue schemas across both registries"

# -----------------------------
# GO BASICS
# -----------------------------

.PHONY: tidy
tidy:
	$(GO) mod tidy

.PHONY: fmt
fmt:
	@gofmt -l -w .

.PHONY: vet
vet:
	$(GO) vet ./...
	$(GO) vet -tags=$(ALL_TEST_TAGS) ./...

.PHONY: fmt-check
fmt-check:
	@unformatted=$$(gofmt -l . 2>/dev/null); \
	if [ -n "$$unformatted" ]; then \
		echo "FAIL: unformatted files:"; \
		echo "$$unformatted"; \
		exit 1; \
	fi
	@echo "gofmt: all files formatted"

.PHONY: mod-verify
mod-verify:
	$(GO) mod verify

.PHONY: vuln-check
vuln-check:
	$(GO) run golang.org/x/vuln/cmd/govulncheck@latest ./internal/... ./pkg/...

# -----------------------------
# LINT
# -----------------------------

.PHONY: lint
lint:
	@echo "Running linter..."
	$(GO) tool golangci-lint run ./...
	$(GO) tool golangci-lint run --build-tags=$(ALL_TEST_TAGS) ./...

# metrics-lint: platform-gincommon's metricslint over a real /metrics scrape
# and the alert/dashboard/runbook references (same script CI runs).
.PHONY: metrics-lint
metrics-lint:
	bash .github/scripts/metricslint.sh

# metrics-inventory: regenerate docs/observability/metric-registry.md from the
# pinned registry and a real scrape (metrics-lint fails when it is stale).
.PHONY: metrics-inventory
metrics-inventory:
	METRICS_INVENTORY_WRITE=1 bash .github/scripts/metricslint.sh

# arch-lint: enforce .go-arch-lint.yml component boundaries — the same script
# CI's validate-test.yml runs.
.PHONY: arch-lint
arch-lint:
	bash .github/scripts/arch-lint.sh

# trivy: local mirror of ci.yml's "Trivy CVE scan" gate — build the amd64
# image, then fail on CRITICAL/HIGH/UNKNOWN CVEs that have a fix (.trivyignore
# applies automatically). The Dockerfile needs the go_private_token build
# secret: GO_PRIVATE_TOKEN from the environment, else `gh auth token`.
# The pre-push hook runs it; skip once with `SKIP_TRIVY=1 git push`.
.PHONY: trivy
trivy:
	@command -v trivy >/dev/null || { echo "trivy not found (brew install trivy)"; exit 1; }
	@test -n "$$GO_PRIVATE_TOKEN" || { echo "GO_PRIVATE_TOKEN is empty: export it or run 'gh auth login'"; exit 1; }
	docker build --platform linux/amd64 \
	  --secret id=go_private_token,env=GO_PRIVATE_TOKEN \
	  -t $(TRIVY_IMAGE) .
	trivy image --severity CRITICAL,HIGH,UNKNOWN --ignore-unfixed --exit-code 1 $(TRIVY_IMAGE)

# -----------------------------
# TESTS
# -----------------------------

.PHONY: _test-unit
_test-unit: | .coverage
	$(GO) test $(TEST_UNIT_PKGS) $(TEST_INTERNAL_PKGS) \
	  -race -count=1 -timeout 120s \
	  -coverpkg=$(COVER_PKG_LIST) \
	  -coverprofile=.coverage/unit.out

.PHONY: _test-postgres
_test-postgres: | .coverage
	{ $(GO) test $(TEST_POSTGRES_PKGS) \
	  -tags=integration -race -count=1 -timeout 1500s -parallel $(TEST_POSTGRES_PARALLEL) \
	  -coverpkg=$(COVER_PKG_LIST) \
	  -coverprofile=.coverage/postgres.out \
	  RUN_MIGRATIONS=false \
	  2>&1; echo $$? >.coverage/postgres.exitcode; } | tee .coverage/postgres.raw; \
	_exit=$$(cat .coverage/postgres.exitcode 2>/dev/null || echo 1); \
	[ "$$_exit" = "0" ] || { \
	  printf '\n\n=== FAILING POSTGRES TESTS (see full log above for details) ===\n'; \
	  grep '^--- FAIL:' .coverage/postgres.raw || printf '(no --- FAIL lines — check for DATA RACE or panic above)\n'; \
	  printf '=============================================================\n\n'; \
	}; \
	exit "$$_exit"

.PHONY: _test-integration
_test-integration: | .coverage
	$(GO) test $(TEST_INT_PKGS) \
	  -tags=integration -race -count=1 -timeout 300s \
	  -coverpkg=$(COVER_PKG_LIST) \
	  -coverprofile=.coverage/integration.out

.PHONY: test
test:
	$(MAKE) -j3 _test-unit-plain _test-postgres-plain _test-integration-plain

.PHONY: _test-unit-plain _test-postgres-plain _test-integration-plain
_test-unit-plain:
	$(GO) test $(TEST_UNIT_PKGS) $(TEST_INTERNAL_PKGS) -count=1 -timeout 120s -v
_test-postgres-plain:
	RUN_MIGRATIONS=false $(GO) test $(TEST_POSTGRES_PKGS) -tags=integration -count=1 -timeout 900s -parallel $(TEST_POSTGRES_PARALLEL) -v
_test-integration-plain:
	RUN_MIGRATIONS=false $(GO) test $(TEST_INT_PKGS) -tags=integration -count=1 -timeout 300s -v

# Merge the three per-suite profiles into a single coverage.out (max-count
# strategy — any suite covering a block wins).
.PHONY: _merge-coverage
_merge-coverage:
	@python3 scripts/merge_coverage.py \
	  .coverage/unit.out .coverage/postgres.out .coverage/integration.out \
	  > coverage.out
	@echo "==> coverage.out merged from all suites (max-count strategy)"

.PHONY: test-ci
test-ci: | .coverage
	$(MAKE) -j3 _test-unit _test-postgres _test-integration
	$(MAKE) _merge-coverage

.PHONY: test-unit
test-unit:
	$(GO) test $(TEST_UNIT_PKGS) $(TEST_INTERNAL_PKGS) -count=1 -timeout 60s -v

.PHONY: test-postgres
test-postgres:
	RUN_MIGRATIONS=false $(GO) test $(TEST_POSTGRES_PKGS) -tags=integration -count=1 -timeout 900s -parallel $(TEST_POSTGRES_PARALLEL) -v

.PHONY: test-integration
test-integration:
	RUN_MIGRATIONS=false $(GO) test $(TEST_INT_PKGS) -tags=integration -count=1 -timeout 300s -v

.PHONY: test-smoke
test-smoke:
	bash .github/scripts/smoke-tests.sh

.PHONY: race
race:
	$(MAKE) -j3 _test-unit _test-postgres _test-integration

# -----------------------------
# RUN
# -----------------------------

# run: start notification-router locally (pure SQS consumer — no HTTP port for
# user traffic). Sources .env so VALKEY_URL, SQS_* queue URLs, and all outbox
# vars are picked up. Requires `make docker-up` first to have PG + Valkey +
# floci running. The binary serves /metrics and /healthz on METRICS_PORT (9090).
.PHONY: run
run:
	bash -c 'set -a && source .env && set +a && BUILD_VERSION=$(BUILD_VERSION) $(GO) run ./cmd/router'

# docs-serve: render api/asyncapi.yaml in AsyncAPI Studio (browser-based).
# notification-router has no REST API and therefore no Swagger UI — the only
# documentation surface is the AsyncAPI spec for the 9 intake queues and 7
# produced events. Requires npx (Node 18+): npm install -g @asyncapi/cli, or
# run `npx @asyncapi/cli start studio` directly after `make docker-up`.
.PHONY: docs-serve
docs-serve:
	@echo "Opening AsyncAPI Studio at http://localhost:3000"
	@echo "  api/asyncapi.yaml — 9 intake queues, 7 produced events"
	npx @asyncapi/cli start studio api/asyncapi.yaml

# -----------------------------
# BUILD
# -----------------------------

.PHONY: build
build:
	@echo "Building binary..."
	@mkdir -p bin
	$(GO) build -ldflags "-X main.buildVersion=$(BUILD_VERSION)" -o bin/$(APP_NAME) ./cmd/router
	@echo "Verifying library packages compile..."
	$(GO) build ./internal/... ./pkg/...

# -----------------------------
# DOCKER
# -----------------------------

.PHONY: docker-up
docker-up:
	@echo "Starting local PostgreSQL + PgBouncer + Valkey + floci (SNS/SQS/Glue) + floci-ui (http://localhost:4500)..."
	docker compose up -d postgres pgbouncer redis floci floci-ui

.PHONY: docker-down
docker-down:
	@echo "Stopping local containers..."
	docker compose down

# -----------------------------
# CI
# -----------------------------

.PHONY: ci
ci: tidy fmt-check vet lint arch-lint test-ci build

# helm-check: lint, render all values combos, and kubeconform-validate the
# Helm chart. Mirrors what validate-helm.yml runs in CI. Requires helm on PATH.
# Run after any change to deploy/helm/.
.PHONY: helm-check
helm-check:
	bash .github/scripts/helm-check.sh

# test-e2e: end-to-end tests (build tag: e2e). Currently a placeholder;
# real end-to-end coverage lives in test/integration/ where floci and
# testcontainers-go provide the full infrastructure stack. Run once a
# deployed environment is available.
.PHONY: test-e2e
test-e2e:
	$(GO) test -tags=e2e -count=1 -timeout 300s -v ./test/e2e/...

# -----------------------------
# COVERAGE
# -----------------------------

.PHONY: cover
cover: test-ci
	$(GO) tool cover -html=coverage.out

.PHONY: cover-func
cover-func: test-ci
	$(GO) tool cover -func=coverage.out

# -----------------------------
# SCHEMA GOVERNANCE
# -----------------------------

.PHONY: schema-pull
schema-pull:
	docker pull --platform "$(SCHEMA_GOV_PLATFORM)" "$(SCHEMA_GOV_IMAGE)"

.PHONY: schema-extract
schema-extract:
	@echo "Extracting event schemas from api/asyncapi.yaml..."
	docker run --rm --platform "$(SCHEMA_GOV_PLATFORM)" \
	  -v "$(CURDIR)":/workspace \
	  "$(SCHEMA_GOV_IMAGE)" extract \
	  --asyncapi   api/asyncapi.yaml \
	  --schema-dir internal/adapter/outbound/eventbus/schemas
	@echo "Done. Run 'git add internal/adapter/outbound/eventbus/schemas/' to stage."

.PHONY: schema-validate
schema-validate: schema-extract
	docker run --rm --platform "$(SCHEMA_GOV_PLATFORM)" \
	  -v "$(CURDIR)":/workspace \
	  "$(SCHEMA_GOV_IMAGE)" validate \
	  --asyncapi   api/asyncapi.yaml \
	  --schema-dir internal/adapter/outbound/eventbus/schemas

.PHONY: schema-diff
schema-diff:
	@test -n "$(CURRENT)" && test -n "$(PROPOSED)" || { \
	  echo "Usage: make schema-diff CURRENT=<current.json> PROPOSED=<proposed.json>"; \
	  exit 1; \
	}
	docker run --rm --platform "$(SCHEMA_GOV_PLATFORM)" \
	  -v "$(CURDIR)":/workspace \
	  "$(SCHEMA_GOV_IMAGE)" diff \
	  --current     "$(CURRENT)" \
	  --proposed    "$(PROPOSED)" \
	  --schema-name "$(or $(SCHEMA_NAME),$(notdir $(basename $(PROPOSED))))"

# schema-register: register event schemas to BOTH Glue registries (SCHEMA-7).
# notification-events: NotificationCreated, NotificationRead, NotificationDeliveryFailed.
# notification-dispatch: EmailDeliveryRequested, PushDeliveryRequested,
#   SlackDeliveryRequested, TeamsDeliveryRequested.
# Note: `make docker-up` already registers all 7 schemas via scripts/init-floci.sh —
# this target is for re-registering after a schema change without a full container restart,
# or for registering against real AWS.
.PHONY: schema-register
schema-register:
	@test -n "$(GLUE_REGISTRY_NOTIFICATION_EVENTS_NAME)" || { \
	  echo "GLUE_REGISTRY_NOTIFICATION_EVENTS_NAME is not set — add it to .env"; \
	  exit 1; \
	}
	@test -n "$(GLUE_REGISTRY_NOTIFICATION_DISPATCH_NAME)" || { \
	  echo "GLUE_REGISTRY_NOTIFICATION_DISPATCH_NAME is not set — add it to .env"; \
	  exit 1; \
	}
	@rm -rf .tmp/glue-events .tmp/glue-dispatch; \
	bash .github/scripts/stage-produced-event-schemas.sh .tmp/glue-events events; \
	bash .github/scripts/stage-produced-event-schemas.sh .tmp/glue-dispatch dispatch; \
	echo "Registering schemas -> $(GLUE_REGISTRY_NOTIFICATION_EVENTS_NAME)"; \
	docker run --rm --platform "$(SCHEMA_GOV_PLATFORM)" \
	  -v "$(CURDIR)":/workspace \
	  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN \
	  -e AWS_REGION="$(AWS_REGION)" \
	  -e AWS_ENDPOINT_URL="$(AWS_ENDPOINT_URL)" \
	  "$(SCHEMA_GOV_IMAGE)" register \
	  --registry   "$(GLUE_REGISTRY_NOTIFICATION_EVENTS_NAME)" \
	  --schema-dir .tmp/glue-events || exit 1; \
	echo "Registering schemas -> $(GLUE_REGISTRY_NOTIFICATION_DISPATCH_NAME)"; \
	docker run --rm --platform "$(SCHEMA_GOV_PLATFORM)" \
	  -v "$(CURDIR)":/workspace \
	  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN \
	  -e AWS_REGION="$(AWS_REGION)" \
	  -e AWS_ENDPOINT_URL="$(AWS_ENDPOINT_URL)" \
	  "$(SCHEMA_GOV_IMAGE)" register \
	  --registry   "$(GLUE_REGISTRY_NOTIFICATION_DISPATCH_NAME)" \
	  --schema-dir .tmp/glue-dispatch

# schema-verify: fail unless every produced schema has an AVAILABLE version
# whose definition matches this checkout's file, in its own registry — the
# exact lookup GlueCodec does at startup (GetSchemaByDefinition).
# Surfaces "pod would CrashLoop on NewGlueCodec" pre-deploy.
# Requires GLUE_REGISTRY_NOTIFICATION_EVENTS_NAME/GLUE_REGISTRY_NOTIFICATION_DISPATCH_NAME,
# AWS credentials (or AWS_ENDPOINT_URL for floci) and python3.
.PHONY: schema-verify
schema-verify:
	@test -n "$(GLUE_REGISTRY_NOTIFICATION_EVENTS_NAME)" || { \
	  echo "GLUE_REGISTRY_NOTIFICATION_EVENTS_NAME is not set — add it to .env"; \
	  exit 1; \
	}
	@test -n "$(GLUE_REGISTRY_NOTIFICATION_DISPATCH_NAME)" || { \
	  echo "GLUE_REGISTRY_NOTIFICATION_DISPATCH_NAME is not set — add it to .env"; \
	  exit 1; \
	}
	@rm -rf .tmp/verify-events .tmp/verify-dispatch
	@bash .github/scripts/stage-produced-event-schemas.sh .tmp/verify-events events >/dev/null
	@bash .github/scripts/stage-produced-event-schemas.sh .tmp/verify-dispatch dispatch >/dev/null
	@failed=""; count=0; \
	for pair in "$(GLUE_REGISTRY_NOTIFICATION_EVENTS_NAME):.tmp/verify-events" "$(GLUE_REGISTRY_NOTIFICATION_DISPATCH_NAME):.tmp/verify-dispatch"; do \
	  registry=$${pair%%:*}; dir=$${pair#*:}; \
	  for file in $$dir/*.json; do \
	    name=$$(basename "$$file" .json); count=$$((count + 1)); \
	    def=$$(python3 -c 'import json,sys; sys.stdout.write(json.dumps(json.load(open(sys.argv[1])), separators=(",", ":")))' "$$file"); \
	    status=$$(aws glue get-schema-by-definition \
	        --schema-id "RegistryName=$$registry,SchemaName=$$name" \
	        --schema-definition "$$def" \
	        --region "$(AWS_REGION)" --query Status --output text 2>/dev/null); \
	    if [ "$$status" != "AVAILABLE" ]; then \
	      failed="$$failed $$registry:$$name($${status:-not-registered})"; \
	    fi; \
	  done; \
	done; \
	rm -rf .tmp/verify-events .tmp/verify-dispatch; \
	if [ -n "$$failed" ]; then \
	  echo "FAIL: this checkout's schema definition is not registered+AVAILABLE:$$failed"; \
	  echo "     run 'make schema-register' (or wait for schema-registry.yml) to register it"; \
	  exit 1; \
	fi; \
	echo "OK: all $$count schema definitions registered and AVAILABLE across both registries"

# schema-prune: dry-run scan for orphaned Glue schemas in BOTH registries
# (exist in Glue, no matching produced schema here). EXECUTE=true archives +
# deletes. Requires GLUE_REGISTRY_* vars and AWS credentials or AWS_ENDPOINT_URL.
.PHONY: schema-prune
schema-prune:
	@test -n "$(GLUE_REGISTRY_NOTIFICATION_EVENTS_NAME)" || { echo "GLUE_REGISTRY_NOTIFICATION_EVENTS_NAME is not set"; exit 1; }
	@test -n "$(GLUE_REGISTRY_NOTIFICATION_DISPATCH_NAME)" || { echo "GLUE_REGISTRY_NOTIFICATION_DISPATCH_NAME is not set"; exit 1; }
	@rm -rf .tmp/prune-events .tmp/prune-dispatch
	@bash .github/scripts/stage-produced-event-schemas.sh .tmp/prune-events events >/dev/null
	@bash .github/scripts/stage-produced-event-schemas.sh .tmp/prune-dispatch dispatch >/dev/null
	@for pair in "$(GLUE_REGISTRY_NOTIFICATION_EVENTS_NAME):.tmp/prune-events" "$(GLUE_REGISTRY_NOTIFICATION_DISPATCH_NAME):.tmp/prune-dispatch"; do \
	  registry=$${pair%%:*}; dir=$${pair#*:}; \
	  execute="$(if $(filter true,$(EXECUTE)),--execute,)"; \
	  echo "Pruning orphaned schemas -> $$registry"; \
	  docker run --rm --platform "$(SCHEMA_GOV_PLATFORM)" \
	    -v "$(CURDIR)":/workspace \
	    -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN \
	    -e AWS_REGION="$(AWS_REGION)" \
	    -e AWS_ENDPOINT_URL="$(AWS_ENDPOINT_URL)" \
	    "$(SCHEMA_GOV_IMAGE)" prune \
	    --registry "$$registry" \
	    --schema-dir "$$dir" \
	    $$execute || exit 1; \
	done

# -----------------------------
# CLEAN
# -----------------------------

.coverage:
	@mkdir -p .coverage

.PHONY: clean
clean:
	rm -rf bin .coverage
	rm -f coverage.out coverage.html
