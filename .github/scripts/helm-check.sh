#!/usr/bin/env bash
# Helm chart check (LLD §13.1):
#   1. helm lint --strict and helm template + kubeconform for base, dev,
#      staging and prod values (namespace notification). Base, staging and
#      prod are rendered with values.yaml only (no pipeline-specific overrides
#      needed — notification-router has no inbound HTTP routes).
#   2. promtool on the alert and SLO rules.
# CRD kinds (AuthorizationPolicy, ServiceMonitor, PrometheusRule,
# ExternalSecret) have no upstream schema; kubeconform skips them and the
# contract tests cover them. Kubernetes >= 1.30 (preStop sleep action).
set -euo pipefail
cd "$(dirname "$0")/../.."

CHART=deploy/helm
command -v helm >/dev/null || { echo "helm is required (v3.19+)"; exit 2; }
command -v kubeconform >/dev/null || go install github.com/yannh/kubeconform/cmd/kubeconform@v0.6.7
command -v promtool >/dev/null || { echo "promtool is required"; exit 2; }

fail=0
for vf in "" values-dev.yaml values-staging.yaml values-prod.yaml; do
  args=(--namespace notification -f test/helm/testdata/values-pipeline.yaml)
  [[ -n "$vf" ]] && args+=(-f "$CHART/$vf")
  echo "── ${vf:-base}"
  helm lint --strict "$CHART" "${args[@]}" >/dev/null || { fail=1; helm lint --strict "$CHART" "${args[@]}"; }
  helm template notification-router "$CHART" "${args[@]}" |
    kubeconform -strict -kubernetes-version 1.31.0 -ignore-missing-schemas -summary || fail=1
done

promtool check rules \
  deploy/monitoring/app-alerts.yml \
  deploy/monitoring/slo-rules.yml \
  deploy/monitoring/schema-registry-alerts.yml || fail=1

if [[ $fail -ne 0 ]]; then echo "helm-check FAILED"; exit 1; fi
echo "helm-check passed"
