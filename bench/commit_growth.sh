#!/usr/bin/env bash
# S3 and catalog requests, and duration, of one floe batch after 10, 100, 500 and 1000 commits.
# Counts are real (bench/count_proxy.py sits in front of both servers); durations skip the proxy.
# Needs docker. Starts the stack of scripts/e2e-local.sh on other ports with storage in memory, and
# removes it at the end. One variant per run, one to three minutes after the build:
#   bench/commit_growth.sh                          # this tree
#   FLOE_REV=<git rev> bench/commit_growth.sh       # floe at another revision, same harness
set -euo pipefail
cd "$(dirname "$0")/.."
root=$PWD
src=$root
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$root/target}" FLOE_S3_PORT=9300 FLOE_REST_PORT=8381
stack=(docker compose -p floe-bench -f crates/floe/docker-compose.yml -f bench/compose.tmpfs.yml)
proxy=
cleanup() {
  [[ -z "$proxy" ]] || kill "$proxy"
  "${stack[@]}" down -v >/dev/null 2>&1
  [[ "$src" == "$root" ]] || git worktree remove --force "$src"
}
trap cleanup EXIT

CARGO=(env CARGO_BUILD_JOBS=4 cargo)
if command -v systemd-run >/dev/null && systemd-run --user --scope -q true 2>/dev/null; then
  CARGO=(systemd-run --user --scope -q -p MemoryMax=7G -p MemorySwapMax=0 "${CARGO[@]}")
fi
if [[ -n "${FLOE_REV:-}" ]]; then
  src=$(mktemp -d)
  # Its own target dir: cargo takes the same crate at another path for the same build, so sharing one
  # can run the wrong revision.
  export CARGO_TARGET_DIR="$CARGO_TARGET_DIR/commit-growth-rev"
  git worktree add -q --detach "$src" "$FLOE_REV"
  mkdir -p "$src/crates/floe/examples"
  cp crates/floe/examples/commit_growth.rs "$src/crates/floe/examples/"
fi
run=(--manifest-path "$src/Cargo.toml" --release -p floe --example commit_growth)
"${CARGO[@]}" build -q "${run[@]}"

"${stack[@]}" up -d >/dev/null 2>&1
python3 -I bench/count_proxy.py &
proxy=$!
for _ in $(seq 30); do
  curl -sf http://127.0.0.1:8381/v1/config >/dev/null && break
  sleep 1
done
curl -sf -X PUT --aws-sigv4 "aws:amz:us-east-1:s3" -u admin:password http://127.0.0.1:9300/warehouse
"${CARGO[@]}" run -q "${run[@]}" | sed -n 's/^RESULT //p'
