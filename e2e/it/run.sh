#!/usr/bin/env bash
# RestLake integration tests against a real Lakekeeper: brings up the
# compose stack (project cdcell-it), bootstraps Lakekeeper, creates the
# warehouse `it` (MinIO, STS-vended credentials, as e2e/scripts/cdc-up.sh
# does for `cdc`), runs `cargo test --test lake_rest_it -- --ignored`, and
# tears the stack down (IT_KEEP=1 keeps it).
#
#   e2e/it/run.sh [test name filter]
#
# By default cargo runs in the dev container (scripts/cargo.sh) joined to
# the stack's network. IT_CARGO=cargo runs it on the host instead (CI),
# reaching Lakekeeper and MinIO through the loopback ports.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
REPO="$(cd "$HERE/../.." && pwd)"
export IT_LAKEKEEPER_PORT="${IT_LAKEKEEPER_PORT:-18381}"
export IT_MINIO_PORT="${IT_MINIO_PORT:-19300}"
LK="http://127.0.0.1:$IT_LAKEKEEPER_PORT"
S3="http://127.0.0.1:$IT_MINIO_PORT"
dc() { docker compose -p cdcell-it -f "$HERE/compose.yml" "$@"; }

cleanup() {
  if [ "${IT_KEEP:-0}" = 1 ]; then
    echo "== kept the stack (dc down -v: docker compose -p cdcell-it -f $HERE/compose.yml down -v)"
  else
    dc down -v --remove-orphans >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

echo "== services"
dc up -d --wait

echo "== bucket"
code=$(curl -s -o /dev/null -w '%{http_code}' -X PUT "$S3/warehouse" \
  --aws-sigv4 "aws:amz:us-east-1:s3" --user minioadmin:minioadmin)
case "$code" in 200|409) ;; *) echo "create bucket: HTTP $code" >&2; exit 1;; esac

echo "== lakekeeper bootstrap"
curl -s -o /dev/null -X POST "$LK/management/v1/bootstrap" \
  -H 'Content-Type: application/json' -d '{"accept-terms-of-use": true}' || true

echo "== warehouse it"
if ! curl -sf "$LK/management/v1/warehouse" | grep -q '"name":"it"'; then
  curl -sf -X POST "$LK/management/v1/warehouse" -H 'Content-Type: application/json' -d '{
    "warehouse-name": "it",
    "project-id": "00000000-0000-0000-0000-000000000000",
    "storage-profile": {
      "type": "s3", "bucket": "warehouse", "key-prefix": "it",
      "endpoint": "http://minio-it:9000", "sts-endpoint": "http://minio-it:9000",
      "region": "us-east-1", "path-style-access": true,
      "flavor": "s3-compat", "sts-enabled": true
    },
    "storage-credential": {
      "type": "s3", "credential-type": "access-key",
      "access-key-id": "minioadmin", "secret-access-key": "minioadmin"
    }
  }' >/dev/null
fi
curl -sf "$LK/catalog/v1/config?warehouse=it" >/dev/null

echo "== tests"
export CDCELL_IT_WAREHOUSE=it
TEST=(test -p cdcell --locked --test lake_rest_it -j "${IT_JOBS:-2}" -- --ignored ${1:+"$1"})
cd "$REPO"
if [ "${IT_CARGO:-}" = cargo ]; then
  # the host: the catalog vends minio-it:9000, unreachable here, so the
  # static endpoint overrides it (the CDCELL_LAKE_S3_ENDPOINT path)
  CDCELL_IT_CATALOG="$LK/catalog" CDCELL_IT_LAKE_S3_ENDPOINT="$S3" cargo "${TEST[@]}"
else
  CDCELL_IT_CATALOG="http://lakekeeper:8181/catalog" RUST_NET=cdcell-it_default \
    "$REPO/scripts/cargo.sh" "${TEST[@]}"
fi
