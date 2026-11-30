#!/usr/bin/env bash
# cdcell quickstart: the whole pipeline on one machine, Docker only.
# Walkthrough: docs/quickstart.md.
#
#   scripts/quickstart.sh up        build, start, wait for health, print next steps
#                                   (CDCELL=1 also starts the cdcell batch job)
#   scripts/quickstart.sh load [N]  send N extra random mutations at full speed (default 500)
#   scripts/quickstart.sh status    deployment, objects in the bucket, notifications, tables
#   scripts/quickstart.sh query [FILE.sql | 'SQL']   canned DuckDB queries, or your own
#   scripts/quickstart.sh sql       an interactive DuckDB shell with the catalog attached
#   scripts/quickstart.sh logs [SERVICE...]
#   scripts/quickstart.sh down      stop and delete everything, data included
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
SQL=deploy/quickstart/sql
WORKER="http://127.0.0.1:${QS_WORKER_PORT:-8480}"

command -v docker >/dev/null || { echo "quickstart needs Docker (Docker Desktop on a Mac)" >&2; exit 1; }
docker compose version >/dev/null 2>&1 || { echo "quickstart needs Docker Compose v2 (docker compose)" >&2; exit 1; }

profiles=()
if [ "${CDCELL:-0}" = 1 ]; then profiles+=(--profile cdcell); fi
dc() { docker compose -f compose.quickstart.yml "${profiles[@]+"${profiles[@]}"}" "$@"; }
dcq() { docker compose -f compose.quickstart.yml --profile query "$@"; }

# mc and nats run inside the stack's own images, so the host needs neither.
mc() { dc exec -T -e MC_CONFIG_DIR=/tmp/mc minio sh -c \
  'mc alias set qs http://127.0.0.1:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null && mc "$@"' mc "$@"; }
nats() { dc run --rm --no-deps -T --entrypoint nats nats-init -s nats://nats:4222 "$@"; }

duck() {   # duck FILE... : run SQL files (after the ATTACH) in DuckDB
  { cat "$SQL/00_attach.sql"; for f in "$@"; do echo; cat "$f"; done; } \
    | dcq run --rm --no-deps -T duckdb -bail
}

tables() {   # "namespace<TAB>table" for every table in the warehouse (REST walk)
  dc run --rm --no-deps -T --entrypoint /bin/sh lakekeeper-init /init/list-tables.sh 2>/dev/null
}

counts_sql() {   # a row count per table, for the tables listed on stdin
  local first=1 ns t
  while IFS=$'\t' read -r ns t; do
    [ -n "$t" ] || continue
    if [ $first = 1 ]; then echo ".print 'Silver: change-log tables in warehouse cdc'"; else echo "UNION ALL"; fi
    echo "SELECT '$ns' AS namespace, '$t' AS table_name, count(*) AS rows FROM lake.\"$ns\".\"$t\""
    first=0
  done
  [ $first = 1 ] || echo "ORDER BY namespace, table_name;"
}

wait_for_worker() {
  for _ in $(seq 1 90); do
    curl -sf -m 5 "$WORKER/?shop=shop-0&op=dump" >/dev/null 2>&1 && return 0
    sleep 2
  done
  echo "the Worker did not answer at $WORKER; see: scripts/quickstart.sh logs celld celld-deploy" >&2
  return 1
}

cmd_up() {
  echo "== build images (first run: a minute or two; the cdcell image takes longer)"
  dc build
  echo "== start the stack"
  dc up -d --wait --wait-timeout 300 \
    nats minio lakekeeper-db lakekeeper lakekeeper-init celld "${CDCELL_SERVICE[@]+"${CDCELL_SERVICE[@]}"}"
  dc up -d loadgen
  echo "== wait for the demo Worker"
  wait_for_worker
  echo
  dc logs --no-log-prefix celld-deploy | tail -n 3
  cat <<EOF

The stack is up.
  Worker (demo "shop" Durable Objects)  $WORKER/?shop=shop-1&op=dump
  MinIO console (minioadmin/minioadmin) http://127.0.0.1:${QS_CONSOLE_PORT:-9401}
  Lakekeeper UI                         http://127.0.0.1:${QS_CATALOG_PORT:-8481}/ui
  loadgen is sending ~2 random mutations/s to 8 shops.

Next:
  scripts/quickstart.sh status     LTX objects in the celld bucket (bronze), notifications, tables
  scripts/quickstart.sh load 500   a burst of writes
  scripts/quickstart.sh query      DuckDB: change logs (silver), current state + history (gold)
EOF
  if [ "${CDCELL:-0}" != 1 ]; then
    cat <<EOF

cdcell itself is not running: start the batch job with
  CDCELL=1 scripts/quickstart.sh up
(its first build compiles cdcell from source: ~10-20 min on a laptop)
EOF
  else
    echo
    echo "cdcell commits a batch every ${CDCELL_RUN_INTERVAL:-1m}: scripts/quickstart.sh logs cdcell"
  fi
}

cmd_status() {
  echo "== celld deployment (deploy/current.json)"
  mc cat qs/celld/deploy/current.json 2>/dev/null || echo "(not deployed yet)"
  echo
  echo "== bronze: LTX objects under cells/ in bucket celld"
  local n
  n=$(mc ls --recursive qs/celld/cells/ 2>/dev/null | grep -c '\.ltx$' || true)
  echo "$n .ltx objects; newest:"
  mc ls --recursive qs/celld/cells/ 2>/dev/null | grep '\.ltx$' | sort | tail -n 5 || true
  echo
  echo "== notifications: JetStream stream CELLD"
  nats stream info CELLD 2>/dev/null | grep -E '^ +(Messages|Bytes|Last Sequence):' || echo "(stream missing)"
  echo
  echo "== cdcell state (bucket cdcell-state, prefix _cdcell/)"
  mc ls --recursive qs/cdcell-state/_cdcell/ 2>/dev/null | tail -n 5 || true
  echo
  echo "== silver: tables in warehouse cdc"
  local t; t=$(tables | tr '\t' '.')
  if [ -n "$t" ]; then echo "$t"; else echo "(none yet: cdcell has not committed; is it running? CDCELL=1 scripts/quickstart.sh up)"; fi
}

cmd_query() {
  if [ $# -gt 0 ]; then
    if [ -f "$1" ]; then
      { cat "$SQL/00_attach.sql"; cat "$1"; } | dcq run --rm --no-deps -T duckdb
    else
      { cat "$SQL/00_attach.sql"; printf '%s\n' "$1"; } | dcq run --rm --no-deps -T duckdb
    fi
    return
  fi
  local list; list=$(tables)
  if ! printf '%s\n' "$list" | grep -q $'^cdcell\.shop\.shop\torders$'; then
    echo "Tables in warehouse cdc: $(printf '%s\n' "$list" | tr '\t' '.' | tr '\n' ' ')"
    cat <<EOF

The catalog is reachable, but cdcell has not committed the shop tables yet.
Start the batch job (CDCELL=1 scripts/quickstart.sh up) and wait for one
run (CDCELL_RUN_INTERVAL, 1 minute), then query again.
EOF
    return 0
  fi
  local counts="${TMPDIR:-/tmp}/cdcell-quickstart-counts.$$.sql"
  printf '%s\n' "$list" | counts_sql > "$counts"
  duck "$counts" "$SQL/20_recent_changes.sql" "$SQL/30_current_state.sql" "$SQL/40_history.sql" "$SQL/50_freshness.sql" || { rm -f "$counts"; return 1; }
  rm -f "$counts"
}

cmd_sql() {
  dcq run --rm --no-deps duckdb -init /sql/00_attach.sql
}

cmd_load() {
  local n="${1:-500}"
  dc run --rm --no-deps -e LOAD_COUNT="$n" -e LOAD_INTERVAL=0 loadgen
}

cmd_down() {
  docker compose -f compose.quickstart.yml --profile cdcell --profile query down -v --remove-orphans
}

CDCELL_SERVICE=()
if [ "${CDCELL:-0}" = 1 ]; then CDCELL_SERVICE=(cdcell); fi

case "${1:-}" in
  up) shift; cmd_up "$@" ;;
  load) shift; cmd_load "$@" ;;
  status) shift; cmd_status ;;
  query) shift; cmd_query "$@" ;;
  sql) shift; cmd_sql ;;
  logs) shift; dc logs -f --tail 100 "$@" ;;
  down) shift; cmd_down ;;
  *) sed -n '2,13p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
esac
