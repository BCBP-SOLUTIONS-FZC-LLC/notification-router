#!/usr/bin/env bash
# platform-gincommon metricslint: validates metrics served on METRICS_PORT
# against the registry rules and label vocabulary.
#
# Requires the notification-router binary to be running (e.g. via make run or
# make docker-up). Skips gracefully if the endpoint is not reachable so CI
# does not fail when the full Docker stack is unavailable.
# Run 'make docker-up && make metrics-lint' locally for the full scrape check.
set -euo pipefail

METRICS_PORT="${METRICS_PORT:-9090}"

echo "::group::metrics-lint"

if ! curl -sf --max-time 2 "http://localhost:${METRICS_PORT}/metrics" >/dev/null 2>&1; then
  echo "::warning::metrics endpoint not reachable on :${METRICS_PORT} — skipping live metricslint."
  echo "  Run 'make docker-up && make metrics-lint' locally for the full scrape check."
  echo "::endgroup::"
  exit 0
fi

go run github.com/BCBP-SOLUTIONS-FZC-LLC/platform-gincommon/v2/cmd/metricslint \
  --registry docs/observability/metric-registry.md \
  --port "${METRICS_PORT}" 2>&1 || {
  echo "::error::metrics-lint failed — run 'make metrics-lint' locally to identify violations"
  echo "::endgroup::"
  exit 1
}

echo "::endgroup::"
