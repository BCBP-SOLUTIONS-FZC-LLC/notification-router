#!/usr/bin/env bash
# PreToolUse guard (Edit|Write|MultiEdit): blocks edits that CI would reject later.
#
# Guarded invariants:
#   1. .env — local secrets/config; edit .env-example instead.
#   2. MIG-NO-EDIT — this service owns NO migration files; migrations are in notification-common.
#      Block any attempt to edit or create a file at internal/adapter/outbound/postgres/migrations/.
#   3. RLS-6 — a non-LOCAL SET app.tenant_id (validate-quality.yml CI gate).
#   4. check-database-access — database/sql, pgxpool.New*/Connect, pgx.Connect in production Go.
#   5. check-forbidden-events-bypass — the AWS SNS/SQS SDK imported outside cmd/router/main.go.
#   6. check-events-platform — outbox.Enqueue* outside internal/adapter/outbound/eventbus/publisher.go.
#   7. arch-lint — internal/core/* importing an adapter (service may import only
#      internal/adapter/outbound/metrics).
#
# Only the text being written is checked (Write content, Edit new_string).
# Fails closed: any unexpected error (missing jq, bad JSON) blocks the edit.
# Best-effort only — file changes via Bash are not seen; CI is the gate.
set -euo pipefail
trap 'echo "guard-invariants.sh failed unexpectedly (line $LINENO); edit blocked. Install jq or fix the hook." >&2; exit 2' ERR

command -v jq >/dev/null || { echo "guard-invariants.sh needs jq (brew install jq); edit blocked." >&2; exit 2; }

input=$(cat)
file=$(jq -r '.tool_input.file_path // empty' <<<"$input")
[ -z "$file" ] && exit 0

# Normalise path: absolute, symlinks resolved on existing parent dir.
case "$file" in /*) ;; *) file="${CLAUDE_PROJECT_DIR:-$PWD}/$file" ;; esac
dir=$(dirname "$file")
while [ ! -d "$dir" ]; do dir=$(dirname "$dir"); done
file="$(cd "$dir" && pwd -P)${file#"$dir"}"
path="/${file#/}"
base=$(basename "$path")

content=$(jq -r '[.tool_input.content, .tool_input.new_string, (.tool_input.edits // [] | .[].new_string)] | map(select(. != null)) | join("\n")' <<<"$input")

block() { echo "Blocked ($1): $2" >&2; exit 2; }

# 1. .env
[[ "$base" == ".env" ]] && block ".env" ".env holds local config/secrets and is not edited by Claude. Edit .env-example instead, or ask the user to change .env."

# 2. MIG-NO-EDIT: notification-router owns no migration files.
if [[ "$path" == */internal/adapter/outbound/postgres/migrations/* ]]; then
  block "MIG-NO-EDIT" "notification-router does not own schema migrations. Migrations are owned by notification-common and run by notification-api's Helm hook. Add or edit migrations in the notification-common repo instead."
fi

is_prod_go=false
if [[ "$path" == *.go && "$path" != *_test.go && ( "$path" == */cmd/* || "$path" == */internal/* || "$path" == */pkg/* ) && "$path" != */test/* ]]; then
  is_prod_go=true
fi

# 3. RLS-6: non-LOCAL SET app.tenant_id.
if [[ ( "$path" == *.go || "$path" == *.sql ) && ( "$path" == */cmd/* || "$path" == */internal/* ) ]] \
  && grep -E '\bSET[[:space:]]+("?app\.tenant_id"?)[[:space:]]*=' <<<"$content" | grep -v 'SET LOCAL' | grep -qv 'set_config'; then
  block "RLS-6" "a session-level SET app.tenant_id leaks the tenant across PgBouncer backends. Bind the GUC with pgcommon.WithGUCSet / requestctx.WithTenant and run inside RunInTx (SET LOCAL)."
fi

if $is_prod_go; then
  # 4. check-database-access
  if grep -q '"database/sql"' <<<"$content"; then
    block "check-database-access" "database/sql bypasses the pgcommon pool, GUC binding and tracing. Use pgx through pgcommon (internal/adapter/outbound/postgres)."
  fi
  if grep -Eq '\bpgxpool\.(New|NewWithConfig|Connect)[[:space:]]*\(|\bpgx\.Connect(Config)?[[:space:]]*\(' <<<"$content"; then
    block "check-database-access" "construct pools only via pgcommon.NewPool (cmd/router/main.go)."
  fi

  # 5. check-forbidden-events-bypass: SNS/SQS SDK outside cmd/router/main.go
  if [[ "$path" != */cmd/router/main.go ]] \
    && grep -Eq '"github\.com/aws/aws-sdk-go-v2/service/(sns|sqs)(/[a-z0-9]+)*"' <<<"$content"; then
    block "events-bypass" "only cmd/router/main.go may import the SNS/SQS SDK. Publish via port.EventPublisher; consume via the registered platform-events handler."
  fi

  # 6. check-events-platform: outbox.Enqueue* outside eventbus/publisher.go
  if [[ "$path" != */internal/adapter/outbound/eventbus/publisher.go ]] \
    && grep -v '^[[:space:]]*//' <<<"$content" | grep -Eq '\boutbox\.(Enqueue|EnqueueOrdered)[[:space:]]*\('; then
    block "events-platform" "outbox writes go only through eventbus.Publisher.Enqueue (internal/adapter/outbound/eventbus/publisher.go). Use port.EventPublisher from the tx context."
  fi

  # 7. Clean Architecture: core never imports an adapter.
  if [[ "$path" == */internal/core/* ]]; then
    hits=$(grep -Eo '"github\.com/BCBP-SOLUTIONS-FZC-LLC/notification-router/internal/adapter/[^"]*"' <<<"$content" || true)
    if [[ "$path" == */internal/core/service/* ]]; then
      hits=$(grep -v '/internal/adapter/outbound/metrics"' <<<"$hits" || true)
    fi
    if [ -n "$hits" ]; then
      block "arch-lint" "internal/core must not import adapters ($(tr '\n' ' ' <<<"$hits")). Add a port interface in internal/core/port and implement it in the adapter."
    fi
  fi
fi

exit 0
