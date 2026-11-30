#!/bin/sh
# `celld deploy` the demo Worker into the fleet bucket. celld writes
# deploy/current.json; the running node adopts the version in place, and
# cdcell reads the script name from it. The project is copied first because
# the mount is read-only.
set -eu
rm -rf /tmp/worker && cp -r /worker /tmp/worker
status=0
celld deploy /tmp/worker --bucket s3://celld --endpoint http://minio:9000 --region us-east-1 \
  >/tmp/deploy.log 2>&1 || status=$?
grep -vE "jemalloc|allocator will not" /tmp/deploy.log || true
exit "$status"
