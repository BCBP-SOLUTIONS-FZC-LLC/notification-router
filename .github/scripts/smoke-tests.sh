#!/usr/bin/env bash
# Image size + startup gate smoke tests for the CI-built Docker image.
set -euo pipefail

echo "::group::Image size check (linux/amd64)"
MAX_MB=100
size=$(docker image inspect notification-router-ci-test --format='{{.Size}}')
mb=$((size / 1024 / 1024))
echo "Image size: ${mb} MB (limit: ${MAX_MB} MB)"
[ "${mb}" -le "${MAX_MB}" ] &
P1=$!
echo "::endgroup::"

echo "::group::Startup gate"
# Binary must exit non-zero on missing required env vars.
exit_code=0
timeout 10s docker run --rm notification-router-ci-test 2>/dev/null || exit_code=$?
echo "Container exit code: ${exit_code} (expected non-zero)"
[ "${exit_code}" -ne 0 ] &
P2=$!
echo "::endgroup::"

wait $P1 || {
  echo "::error file=Dockerfile,title=Image size::Image is ${mb} MB, exceeds ${MAX_MB} MB limit"
  exit 1
}
wait $P2 || {
  echo "::error file=cmd/router/main.go,title=Startup gate::Router exited 0 on missing env vars — startup validation must exit non-zero"
  exit 1
}
echo "  ✔  smoke tests passed: size=${mb}MB, startup gate OK"
