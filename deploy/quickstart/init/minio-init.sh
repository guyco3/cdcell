#!/bin/bash
# Buckets and the bucket notification rule. MinIO's NATS target itself is
# configured by MINIO_NOTIFY_NATS_* on the minio service (no admin restart).
#   celld        the celld fleet bucket                    (bronze)
#   lake         Iceberg data and metadata (warehouse cdc) (silver)
#   cdcell-state cdcell's private state under _cdcell/
set -euo pipefail
export MC_CONFIG_DIR=/tmp/mc
mc alias set qs http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
for b in celld lake cdcell-state; do mc mb --ignore-existing "qs/$b" >/dev/null; done
mc ls qs

# The target ID comes from the env suffix (MINIO_NOTIFY_NATS_*_CDCELL).
ARN=arn:minio:sqs::CDCELL:nats
# Required by cdcell: every object created under cells/ with suffix .ltx
# (batch-design §9). Bundles under log/ matter only with CDCELL_TAIL=on.
if mc event ls qs/celld "$ARN" 2>/dev/null | grep -q 'cells/'; then
  echo "notification rule exists"
else
  mc event add qs/celld "$ARN" --event put --prefix cells/ --suffix .ltx
fi
mc event ls qs/celld
