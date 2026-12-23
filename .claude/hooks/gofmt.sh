#!/usr/bin/env bash
# PostToolUse hook (Edit|Write|MultiEdit): runs gofmt -w on each edited Go file.
# Runs after every file edit so the workspace always stays gofmt-clean.
# Exit 0 always — gofmt failure is logged but does not block the edit.
set -euo pipefail

input=$(cat)
# Collect all file paths from the tool input (file_path, plus edits[].path for MultiEdit)
files=$(echo "$input" | jq -r '[
  .tool_input.file_path,
  (.tool_input.edits // [] | .[].path)
] | map(select(. != null and (. | endswith(".go")))) | .[]' 2>/dev/null || true)

[ -z "$files" ] && exit 0

while IFS= read -r f; do
  [ -f "$f" ] || continue
  gofmt -w "$f" 2>/dev/null || echo "gofmt failed on $f (non-fatal)" >&2
done <<< "$files"

exit 0
