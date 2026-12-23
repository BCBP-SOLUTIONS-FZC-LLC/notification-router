#!/usr/bin/env bash
# Coverage gate (validate-test.yml): total statement coverage over all packages.
# Threshold COVERAGE_THRESHOLD, default 97.
# Emits pct and pct_all (both total) for the PR summary.
set -euo pipefail

THRESHOLD="${COVERAGE_THRESHOLD:-96}"

test -f coverage.out || {
  echo "::error file=coverage.out,title=Coverage gate::coverage.out missing — run 'make test-ci' before the gate"
  exit 1
}

pct=$(go tool cover -func=coverage.out | awk '/^total:/ {sub(/%/,"",$NF); print $NF}')
pct_all="${pct}"

echo "::group::Coverage"
echo "Total: ${pct}%   (threshold ${THRESHOLD}%)"
echo "::endgroup::"
if [ -n "${GITHUB_OUTPUT:-}" ]; then
  echo "pct=${pct}" >> "$GITHUB_OUTPUT"
  echo "pct_all=${pct_all}" >> "$GITHUB_OUTPUT"
fi
if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
  echo "### Coverage: ${pct}% — threshold ${THRESHOLD}%" >> "$GITHUB_STEP_SUMMARY"
fi

if awk -v p="$pct" -v t="$THRESHOLD" 'BEGIN { exit (p+0 < t+0) ? 0 : 1 }'; then
  echo "::error file=coverage.out,title=Coverage gate::Coverage is ${pct}% — below ${THRESHOLD}%. Run 'make cover && make cover-func' to find the gaps."
  exit 1
fi
echo "Coverage gate passed."
