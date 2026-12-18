#!/usr/bin/env bash
# platform-gincommon metricslint: validates metrics served on METRICS_PORT
# against the registry rules and label vocabulary.
# Runs the service binary with METRICS_INVENTORY_WRITE=1 to scrape /metrics,
# then validates against docs/observability/metric-registry.md.
set -euo pipefail

METRICS_PORT="${METRICS_PORT:-9090}"

echo "::group::metrics-lint"
if ! command -v make &>/dev/null; then
  echo "::warning::make not found — skipping metricslint (run 'make metrics-lint' locally)"
  exit 0
fi

make metrics-lint || {
  echo "::error::metrics-lint failed — run 'make metrics-lint' locally to identify violations"
  exit 1
}
echo "::endgroup::"
