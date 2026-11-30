#!/bin/sh
# Bootstrap Lakekeeper and create the Iceberg warehouse `cdc` in bucket
# `lake`. Lakekeeper vends short-lived MinIO credentials (STS) to readers
# and writers, so DuckDB and cdcell need only the catalog URL.
set -eu
LK=${LAKEKEEPER_URL:-http://lakekeeper:8181}
code=$(curl -s -o /dev/null -w '%{http_code}' -X POST "$LK/management/v1/bootstrap" \
  -H 'Content-Type: application/json' -d '{"accept-terms-of-use": true}')
case "$code" in
  2*) echo "lakekeeper bootstrapped" ;;
  *) echo "bootstrap HTTP $code (already bootstrapped is fine)" ;;
esac
if curl -sf "$LK/management/v1/warehouse" | grep -q '"name":"cdc"'; then
  echo "warehouse cdc exists"
else
  curl -sf -X POST "$LK/management/v1/warehouse" -H 'Content-Type: application/json' -d '{
    "warehouse-name": "cdc",
    "project-id": "00000000-0000-0000-0000-000000000000",
    "storage-profile": {
      "type": "s3", "bucket": "lake", "key-prefix": "cdc",
      "endpoint": "http://minio:9000", "sts-endpoint": "http://minio:9000",
      "region": "us-east-1", "path-style-access": true,
      "flavor": "s3-compat", "sts-enabled": true
    },
    "storage-credential": {
      "type": "s3", "credential-type": "access-key",
      "access-key-id": "'"$LAKE_ACCESS_KEY"'", "secret-access-key": "'"$LAKE_SECRET_KEY"'"
    }
  }' >/dev/null
  echo "warehouse cdc created (s3://lake/cdc)"
fi
curl -sf "$LK/catalog/v1/config?warehouse=cdc"; echo
