#!/bin/sh
# JetStream stream that MinIO publishes bucket notifications into, and that
# cdcell reads. Retention must exceed cdcell's longest outage (batch-design §9).
set -eu
S="-s ${NATS_URL:-nats://nats:4222}"
if nats $S stream info CELLD >/dev/null 2>&1; then
  echo "stream CELLD exists"
else
  nats $S stream add CELLD --subjects celld.objects \
    --storage file --retention limits --max-age 14d --discard old \
    --replicas 1 --dupe-window 2m --defaults >/dev/null
  echo "stream CELLD created (subject celld.objects)"
fi
nats $S stream ls
