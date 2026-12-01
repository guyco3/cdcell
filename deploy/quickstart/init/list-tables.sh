#!/bin/sh
# Every table in the warehouse, as "namespace<TAB>table", walking nested
# namespaces through the Iceberg REST API (cdcell uses cdcell.<script>.<class>,
# and DuckDB lists only top-level namespaces).
set -eu
LK=${LAKEKEEPER_URL:-http://lakekeeper:8181}
P=$(curl -sf "$LK/catalog/v1/config?warehouse=${WAREHOUSE:-cdc}" | jq -r .defaults.prefix)
walk() {
  if [ -n "$1" ]; then q="?parent=$1"; else q=""; fi
  curl -sf "$LK/catalog/v1/$P/namespaces$q" | jq -r '.namespaces[] | map(@uri) | join("%1F")' |
  while read -r ns; do
    curl -sf "$LK/catalog/v1/$P/namespaces/$ns/tables" |
      jq -r '.identifiers[] | (.namespace | join(".")) + "\t" + .name'
    walk "$ns"
  done
}
walk ""
