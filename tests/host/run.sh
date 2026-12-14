#!/usr/bin/env bash
set -euo pipefail
HERE=$(cd -- "$(dirname -- "$0")" && pwd)
REPO=$(cd -- "$HERE/../.." && pwd)
ROOT=$(mktemp -d /tmp/pi-processes-host-XXXXXX)
cleanup() {
  local status=$?
  trap - EXIT
  env -i PATH="$PATH" HOME="$ROOT/home" node "$HERE/sweep.mjs" "$ROOT" || status=1
  rm -rf -- "$ROOT"
  exit "$status"
}
trap cleanup EXIT
mkdir -p "$ROOT/home" "$ROOT/agent" "$ROOT/work"
# Explicit opt-in runner: no source discovery, inherited keys, or user settings.
cd -- "$ROOT/work"
env -i PATH="$PATH" HOME="$ROOT/home" PI_CODING_AGENT_DIR="$ROOT/agent" \
  HOST_TEST_ROOT="$ROOT" HOST_TEST_REPO="$REPO" \
  timeout --signal=TERM --kill-after=5s 180s node --test --test-concurrency=1 "$@" "$HERE"/*.test.mjs
