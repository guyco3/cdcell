#!/bin/sh
# Drive the demo Worker: random mutations (create/update/delete/bulk/attach/
# retouch/kv) spread over LOAD_SHOPS Durable Objects named shop-0..N-1.
#   LOAD_COUNT     requests to send; 0 = forever (default 0)
#   LOAD_SHOPS     number of shops (default 8)
#   LOAD_INTERVAL  seconds between requests (default 0.5)
#   LOAD_URL       Worker URL (default http://celld:8080)
set -u
URL=${LOAD_URL:-http://celld:8080}
N=${LOAD_SHOPS:-8}
COUNT=${LOAD_COUNT:-0}
SLEEP=${LOAD_INTERVAL:-0.5}
until curl -sf -m 10 "$URL/?shop=shop-0&op=create" >/dev/null; do
  echo "waiting for the Worker at $URL ..."; sleep 2
done
echo "loadgen: $([ "$COUNT" = 0 ] && echo forever || echo "$COUNT requests") over $N shops, every ${SLEEP}s"
i=0 ok=0 fail=0
while [ "$COUNT" = 0 ] || [ "$i" -lt "$COUNT" ]; do
  i=$((i + 1))
  shop="shop-$(( $(od -An -N2 -tu2 /dev/urandom) % N ))"
  if curl -sf -m 10 -o /dev/null "$URL/?shop=$shop&op=random"; then ok=$((ok + 1)); else fail=$((fail + 1)); fi
  [ $((i % 100)) -eq 0 ] && echo "loadgen: $i sent, $ok ok, $fail failed"
  [ "$SLEEP" = 0 ] || sleep "$SLEEP"
done
echo "loadgen: done, $i sent, $ok ok, $fail failed"
[ "$fail" -eq 0 ]
