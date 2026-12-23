#!/usr/bin/env bash
# Enterprise Platform Observability Standard governance rules 11/12:
# a Proposed (unratified) platform_* metric (PlatformRegistry,
# internal/adapter/outbound/metrics/registry.go) may never source a
# live alert/recording-rule/SLO expression.
set -euo pipefail

REGISTRY="internal/adapter/outbound/metrics/registry.go"
RUNBOOKS="docs/observability/runbooks.md"

[ -f "$REGISTRY" ] || { echo "  ✔  registry.go not found — skipping (no metrics registered yet)"; exit 0; }

python3 - <<'PYEOF'
import re, sys
from pathlib import Path

registry = Path("internal/adapter/outbound/metrics/registry.go").read_text()
proposed = set(re.findall(r'Name:s*"([^"]+)"', registry))
proposed = {n for n in proposed if re.search(r'StatusProposed', registry.split(f'Name:.*{re.escape(n)}')[0][-500:] if f'Name:.*{re.escape(n)}' in registry else '')}

alert_sources = []
for f in Path("docs/observability").rglob("*.md"):
    text = f.read_text()
    for metric in proposed:
        if metric in text:
            alert_sources.append(f"{f}:{metric}")

if alert_sources:
    for a in alert_sources:
        print(f"::error::{a}: Proposed metric referenced in runbook/alert — only Canonical metrics may source alerts/SLOs/dashboards")
    sys.exit(1)

print("  ✔  no Proposed metrics referenced in alert/runbook expressions")
PYEOF
