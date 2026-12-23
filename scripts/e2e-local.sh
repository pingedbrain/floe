#!/usr/bin/env bash
# Local E2E (design 5.4): stack up -> ignored cargo tests -> pyiceberg verify per dataset.
# Needs RustFS on :9000 and the iceberg REST catalog on :8181 (crates/floe/docker-compose.yml).
# Set E2E_COMPOSE=1 on a fresh machine to start that stack and create the bucket first.
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ "${E2E_COMPOSE:-0}" == 1 ]]; then
  docker compose -f crates/floe/docker-compose.yml up -d
  # Until the storage answers: the bucket is created, or it was there already (409).
  for _ in $(seq 60); do
    code=$(curl -s -o /dev/null -w '%{http_code}' -X PUT --aws-sigv4 "aws:amz:us-east-1:s3" -u admin:password http://localhost:9000/warehouse || true)
    [[ "$code" == 200 || "$code" == 409 ]] && break
    sleep 1
  done
  until curl -sf http://localhost:8181/v1/config >/dev/null; do sleep 1; done
fi

# One cargo at a time.
CARGO=(env CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}" cargo)
# Local dev host: cap memory (systemd-run). CI sets E2E_MEMORY_MAX=infinity.
if command -v systemd-run >/dev/null && systemd-run --user --scope -q true 2>/dev/null; then
  CARGO=(systemd-run --user --scope -q -p MemoryMax="${E2E_MEMORY_MAX:-4G}" -p MemorySwapMax=0 "${CARGO[@]}")
fi

out=$(mktemp)
trap 'rm -f "$out"' EXIT
"${CARGO[@]}" test -p floe --features test-hooks --test e2e_local --test backfill_local --test reconcile_local -- --ignored --nocapture --test-threads=1 | tee "$out"

# Each E2E dataset prints: E2E_VERIFY namespace=<ns> table=<t> rows=<n> data_files=<f>
# Not always at the start of a line: libtest prints "test <name> ... " before it.
grep -oP 'E2E_VERIFY \K.*' "$out" | while read -r line; do
  eval "$(echo "$line" | tr ' ' '\n' | sed -E 's/^([a-z_]+)=(.*)$/\1="\2"/')"
  echo "verify.py namespace=$namespace table=$table rows=$rows data_files=$data_files"
  uv run --no-project --with 'pyiceberg[pyarrow,s3fs]' python -I crates/floe/tests/verify.py \
    "$namespace" "$table" "$rows" "$data_files"
done
