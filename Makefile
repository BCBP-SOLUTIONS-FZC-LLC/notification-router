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
                      ./internal/adapter/outbound/eventbus/... \
                      ./internal/adapter/outbound/postgres/... \
                      ./internal/adapter/outbound/valkey/... \
                      ./internal/adapter/outbound/httpx/... \
                      ./internal/adapter/outbound/metrics/... \
                      ./internal/core/port/... \
                      ./internal/core/service/... \
                      ./pkg/...

COVER_PKG_LIST := $(shell $(GO) list ./internal/... ./pkg/... 2>/dev/null | tr '\n' ',' | sed 's/,$$//')

SCHEMA_GOV_IMAGE    ?= ghcr.io/bcbp-solutions-fzc-llc/platform-schemagov:0.4
# Image is published linux/amd64 only; Apple Silicon needs this for pull/run.
SCHEMA_GOV_PLATFORM ?= linux/amd64

# -----------------------------
# SETUP
# -----------------------------

.PHONY: setup
setup:
	@test -f .env || cp .env-example .env
	@echo "Environment ready (.env)"

.PHONY: help
help:
	@echo "Available commands:"
	@echo "  make setup              - copy .env-example to .env if missing"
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
	@echo "  make race               - all tests with -race flag"
	@echo "  make build              - compile bin/notification-router"
	@echo "  make cover              - coverage HTML report"
	@echo "  make ci                 - tidy + fmt-check + vet + lint + arch-lint + test-ci + build"
	@echo "  make schema-verify      - pre-deploy check: each schema AVAILABLE in Glue registry"
	@echo "  make schema-extract     - derive internal/adapter/outbound/eventbus/schemas/*.json"
	@echo "  make schema-register    - register event schemas to Glue (requires AWS)"
	@echo "  make schema-diff        - diff two schemas: CURRENT=<path> PROPOSED=<path>"
	@echo "  make docker-up          - start local PG + PgBouncer + Valkey + floci"
	@echo "  make docker-down        - stop local containers"
	@echo "  make mod-verify         - go mod verify"
	@echo "  make vuln-check         - govulncheck on internal + pkg"
	@echo "  make clean              - remove build artefacts"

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

.PHONY: race
race:
	$(MAKE) -j3 _test-unit _test-postgres _test-integration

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
	docker compose up -d postgres pgbouncer valkey floci floci-ui

.PHONY: docker-down
docker-down:
	@echo "Stopping local containers..."
	docker compose down

# -----------------------------
# CI
# -----------------------------

.PHONY: ci
ci: tidy fmt-check vet lint arch-lint test-ci build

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

.PHONY: schema-register
schema-register:
	@test -n "$(GLUE_REGISTRY_ARN)" || { \
	  echo "GLUE_REGISTRY_ARN is not set — add it to .env"; \
	  exit 1; \
	}
	@echo "Registering schemas -> notification-events"
	docker run --rm --platform "$(SCHEMA_GOV_PLATFORM)" \
	  -v "$(CURDIR)":/workspace \
	  -e AWS_ACCESS_KEY_ID -e AWS_SECRET_ACCESS_KEY -e AWS_SESSION_TOKEN \
	  -e AWS_REGION="$(AWS_REGION)" \
	  -e AWS_ENDPOINT_URL="$(AWS_ENDPOINT_URL)" \
	  "$(SCHEMA_GOV_IMAGE)" register \
	  --registry   notification-events \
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

# schema-verify: fail unless every produced schema has an AVAILABLE version
# in the Glue registry — the exact lookup GlueCodec does at startup.
# Surfaces "pod would CrashLoop on NewGlueCodec" pre-deploy.
.PHONY: schema-verify
schema-verify:
	@test -n "$(AWS_REGION)" || { \
	  echo "AWS_REGION is not set — add it to .env"; \
	  exit 1; \
	}
	@failed=""; count=0; \
	for file in internal/adapter/outbound/eventbus/schemas/*.json; do \
	  name=$$(basename "$$file" .json); count=$$((count + 1)); \
	  def=$$(python3 -c 'import json,sys; sys.stdout.write(json.dumps(json.load(open(sys.argv[1])), separators=(",", ":")))' "$$file"); \
	  status=$$(aws glue get-schema-by-definition \
	      --schema-id "RegistryName=notification-events,SchemaName=$$name" \
	      --schema-definition "$$def" \
	      --region "$(AWS_REGION)" --query Status --output text 2>/dev/null); \
	  if [ "$$status" != "AVAILABLE" ]; then \
	    failed="$$failed notification-events:$$name($${status:-not-registered})"; \
	  fi; \
	done; \
	if [ -n "$$failed" ]; then \
	  echo "FAIL: this checkout's schema definition is not registered+AVAILABLE:$$failed"; \
	  echo "     run 'make schema-register' to register it"; \
	  exit 1; \
	fi; \
	echo "OK: all $$count schema definitions registered and AVAILABLE"

# -----------------------------
# CLEAN
# -----------------------------

.coverage:
	@mkdir -p .coverage

.PHONY: clean
clean:
	rm -rf bin .coverage
	rm -f coverage.out coverage.html
