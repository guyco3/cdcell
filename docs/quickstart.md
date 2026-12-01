# Quickstart: cdcell on your laptop in five minutes

One command starts the whole pipeline in Docker: Durable Objects on celld
write to a bucket, cdcell turns those writes into Iceberg change logs every
minute, and DuckDB queries them as current state and as history.

You need **only Docker** (Docker Desktop on a Mac, 4 GiB for its VM is
enough). The host needs no Rust, Xcode, celld, esbuild, `mc` or Python. Every
tool runs in a container.

```sh
scripts/quickstart.sh up            # build, start, wait, print the URLs
scripts/quickstart.sh status        # what is in each layer right now
scripts/quickstart.sh query         # DuckDB: change logs, current state, history
scripts/quickstart.sh down          # stop and delete everything
```

> **Status.** The batch runner (`cdcell run` repeating every
> `CDCELL_RUN_INTERVAL`, v1 PRs 5-7) is still being built, so the `cdcell`
> service is behind a compose profile. `up` starts everything around it.
> `CDCELL=1 scripts/quickstart.sh up` builds and starts it. Today's
> `cdcell run` (the streaming runner) already works end to end in this
> stack. It commits every `CDCELL_COMMIT_INTERVAL_S` (60 s). The service is
> wired to the contract in
> [The cdcell run environment](#the-cdcell-run-environment).

## What runs

```
loadgen ──HTTP──► celld (1 node, demo Worker "shop", one Durable Object per shop)
                    │ per-cell LTX objects under cells/
                    ▼
  ┌───────────── MinIO bucket celld ─────────────┐   BRONZE  celld's own bucket, untouched
  │ notification: every cells/**/*.ltx PUT        │
  └──────────────────────┬────────────────────────┘
                         ▼
              NATS JetStream stream CELLD (subject celld.objects, 14 d retention)
                         │
              cdcell run, every CDCELL_RUN_INTERVAL = 1m      (profile cdcell)
                         │  state under s3://cdcell-state/_cdcell/
                         ▼
  Lakekeeper (Iceberg REST catalog, Postgres) ──► warehouse cdc in s3://lake/cdc
                                                    SILVER  append-only change logs
                         │
              DuckDB: ATTACH the catalog, SCD1 / SCD2 views   GOLD  what your users query
```

| Layer | Where | What |
|---|---|---|
| Bronze | bucket `celld`, `cells/<cell>/ltx/e<epoch>/<level>/<txids>.ltx` | celld's page images, written by celld for its own durability. cdcell only reads them. |
| Silver | Iceberg tables `cdcell.shop.shop.{orders,items,attachments,_cdcell_kv}` | one append-only change log per SQLite table: `__cell_id`, `__epoch`, `__txid`, `__op`, `__key`, `__ts`, … then the row ([consumer guide](consumer-guide.md)) |
| Gold | DuckDB views (`deploy/quickstart/sql/`) | current state (SCD type 1) and history (SCD type 2), built from silver at query time |

Services, all from pinned images:

| Service | Image | Role | mem_limit |
|---|---|---|---|
| `celld` | built: celld v0.6.3 release binary + esbuild (`deploy/quickstart/celld.Dockerfile`) | one celld node | 512m |
| `celld-deploy` (init) | same | `celld deploy e2e/worker/shop` into the bucket | 256m |
| `minio` | `bitnamilegacy/minio:2025.7.23-debian-12-r5` | buckets `celld`, `lake`, `cdcell-state`; notifications to NATS | 384m |
| `minio-init` (init) | same | buckets + notification rule (`mc`) | 128m |
| `nats` | `nats:2.10.29-alpine` | JetStream | 128m |
| `nats-init` (init) | `natsio/nats-box:0.18.1` | stream `CELLD` | 64m |
| `lakekeeper-db` | `postgres:17.11-alpine` | catalog database | 192m |
| `lakekeeper-migrate` (init), `lakekeeper` | `quay.io/lakekeeper/catalog:v0.15.0` | Iceberg REST catalog | 128m / 192m |
| `lakekeeper-init` (init) | `natsio/nats-box:0.18.1` | bootstrap + warehouse `cdc` | 64m |
| `loadgen` | `natsio/nats-box:0.18.1` | ~2 random mutations/s over 8 shops | 32m |
| `cdcell` (profile `cdcell`) | built from the repo `Dockerfile` | the batch job | 512m |
| `duckdb` (on demand) | `duckdb/duckdb:1.5.6` | queries | 512m |

Host ports (override with `QS_*_PORT`): 8480 Worker, 9400 MinIO S3,
9401 MinIO console (minioadmin/minioadmin), 8481 Lakekeeper (UI at `/ui`),
8422 NATS monitoring, 9464 cdcell metrics.

## Walkthrough

**1. Start it.** `scripts/quickstart.sh up`. The first run pulls about 1 GB
of images and builds the small celld image (a minute or two). Later runs
take about 30 s. When it returns, the demo Worker answers:

```sh
curl 'http://127.0.0.1:8480/?shop=shop-1&op=dump'     # one shop's real state
curl 'http://127.0.0.1:8480/?shop=shop-1&op=create'   # write to it yourself
```

`loadgen` is already sending creates, updates, deletes, bulk updates, blob
attachments and KV writes to `shop-0` … `shop-7`.

**2. Bronze.** `scripts/quickstart.sh status` shows the deployment pointer
celld wrote (`deploy/current.json`), the LTX objects under `cells/` and the
number of notifications in the stream. The two counts track each other: one
message per object. You can also browse the bucket in the MinIO console.
Each shop is a directory `cells/Shop:<64 hex>/`. Level `0000` holds one
object per write pass. Level `0001` holds folds of 16 captures.

**3. Silver.** Start cdcell:

```sh
CDCELL=1 scripts/quickstart.sh up      # first time: compiles cdcell (~11 min at -j 2)
scripts/quickstart.sh logs cdcell
```

Every minute a batch reads the notifications, decodes the new LTX objects,
and commits one Iceberg snapshot per table. `status` then lists
`cdcell.shop.shop.orders`, `items`, `attachments` and `_cdcell_kv`. The
Lakekeeper UI shows the snapshots.

**4. Gold.** `scripts/quickstart.sh query` runs the canned SQL:

| File | Shows |
|---|---|
| `00_attach.sql` | `ATTACH 'cdc' AS lake (TYPE iceberg, ENDPOINT 'http://lakekeeper:8181/catalog', AUTHORIZATION_TYPE 'none')`. Lakekeeper vends S3 credentials, so there is no S3 secret. |
| *(generated)* | row count per table, from a REST walk of the nested namespaces |
| `20_recent_changes.sql` | silver: the latest changes, and changes by `__op` |
| `30_current_state.sql` | gold SCD1: view `orders_current`, the latest version per `(__cell_id, __key)` by `(__epoch, __txid)`, deletes removed |
| `40_history.sql` | gold SCD2: view `orders_history` with `valid_from` / `valid_to` / `is_current`, deduplicated on `(__cell_id, __key, __epoch, __txid)` |
| `50_freshness.sql` | how far the lake is behind the Durable Objects |

Run your own SQL, or open a shell with the catalog attached:

```sh
scripts/quickstart.sh query 'SELECT count(*) FROM lake."cdcell.shop.shop".items'
scripts/quickstart.sh query my.sql
scripts/quickstart.sh sql                       # interactive DuckDB
```

The nested namespace is one quoted identifier: `lake."cdcell.shop.shop".orders`.

Compare gold with the truth. `?shop=shop-1&op=dump` is that Durable
Object's live state. Within one run interval, `orders_current` filtered to
that shop's `__cell_id` matches it.

**5. More load.** `scripts/quickstart.sh load 2000` sends 2000 mutations as
fast as one client can. Watch the next batch pick them up.

**6. Clean up.** `scripts/quickstart.sh down` removes containers and
volumes. The built images stay; remove them with `docker image rm
cdcell-quickstart/celld:v0.6.3 cdcell-quickstart/cdcell:local`.

## What to expect

- **Freshness.** A change shows up in silver after the next batch:
  about `CDCELL_RUN_INTERVAL` (1 min) plus the batch time. celld is tuned
  for this (batch-design §5). `CELLD_DURABILITY=bucket` makes each write
  pass land as a per-cell object at once. `CELLD_IDLE_EVICT_S=30` folds and
  evicts an idle shop. `CELLD_LTX_COMPACTION_MIN_TXIDS=16` folds busy
  shops often. Production defaults are larger. The trade-offs are in
  [batch-design.md §5](batch-design.md).
- **History detail.** One version per celld capture, not per SQL statement.
  A capture merges the commits since the previous one.
- **Duplicates.** After a cdcell crash a batch may be re-emitted. The SCD
  SQL is written to tolerate this (version guard, dedup on the four key
  columns).
- **Shop names.** `__cell_id` is `Shop:<hash of the name>`. The consumer
  guide shows how to derive it from `shop-1`.

## Memory

Measured on Docker Desktop (arm64, 3.8 GiB VM) with loadgen running:

| | RSS |
|---|---|
| minio | 180-240 MiB |
| lakekeeper-db | ~70 MiB |
| celld | 45-50 MiB |
| lakekeeper | ~36 MiB |
| nats | ~8 MiB |
| loadgen | ~2 MiB |
| **always-on total** | **~350-410 MiB** |
| cdcell (streaming runner, during a commit) | 15-60 MiB |
| **with cdcell** | **~540 MiB** |

The limits add up to about 1.4 GiB for the always-on set. With `cdcell`
(512m) and a DuckDB query (512m), the total stays under 2.5 GiB, which fits
an 8 GB Mac with Docker's default 4 GiB VM. If Docker is short on memory,
lower `CDCELL_MEMORY_MB` or the loadgen rate (`LOAD_INTERVAL=2
scripts/quickstart.sh up`).

The cdcell image build is the heavy step. `CARGO_BUILD_JOBS=2` (the default)
and lld keep it inside a 4 GiB VM. Use `CARGO_BUILD_JOBS=8` on a bigger
machine.

## Troubleshooting

| Symptom | Check |
|---|---|
| `up` times out waiting | `scripts/quickstart.sh logs celld celld-deploy minio`. A port already in use: set `QS_WORKER_PORT=…` and the like. |
| Worker returns errors after the Mac slept | celld's 10 s lease lapsed and the node self-fenced (exit 3). Compose restarts it, and the shops start a new epoch. `caffeinate -i` prevents this. |
| `status` shows objects but 0 messages | The notification rule is missing. Rerun `docker compose -f compose.quickstart.yml up minio-init` and check `MINIO_NOTIFY_NATS_*` on `minio`. Events wait in MinIO's queue dir while NATS is down. |
| `query` says no shop tables | cdcell has not committed yet: `CDCELL=1 …up`, wait one interval, `logs cdcell`. |
| DuckDB `HTTP 403` / S3 errors | Lakekeeper vends MinIO STS credentials for endpoint `http://minio:9000`. That host resolves only inside the compose network, so query through `scripts/quickstart.sh`, not a host DuckDB. |
| DuckDB extension download fails | The first query downloads the `iceberg`, `httpfs` and `avro` extensions from extensions.duckdb.org. They are cached in volume `duckdb-home`. |
| Start over | `scripts/quickstart.sh down` (removes all data), then `up`. |

Why stock MinIO, and not the custom build in `e2e/minio`: MinIO stopped
publishing images, so e2e builds it from source. Nothing in it is custom,
and NATS JetStream notifications are built into MinIO. The quickstart uses
the pinned, multi-arch Bitnami legacy build, which pulls in seconds and
ships `mc`. One MinIO holds all three buckets to save memory. In production
the celld bucket, the lake and the cdcell state are separate buckets with
separate IAM.

Why celld is built from release binaries: `ghcr.io/denoland/celld` is not
anonymously pullable yet. The image downloads the v0.6.3 release binary and
esbuild 0.28.2 from the npm registry, with pinned SHA-256s.

## The cdcell run environment

The `cdcell` service in `compose.quickstart.yml` sets the variables below.
**Existing** variables are read today by `Config::from_env` in
`crates/cdcell/src/run.rs` (the streaming runner), with the same names and
meanings. **Assumed** variables are what the batch runner (PRs 5-8) is
expected to read, taken from `docs/batch-design.md` /
`docs/batch-implementation-plan.md`, or new here. **The runner PR should
match these names, or update this file and the compose file.**

| Variable | Quickstart value | Status |
|---|---|---|
| `CDCELL_NATS_URL` | `nats://nats:4222` | existing |
| `CDCELL_STREAM` | `CELLD` | existing |
| `CDCELL_CONSUMER` | `cdcell` | existing (durable pull consumer) |
| `CDCELL_SOURCE_ENDPOINT` / `_BUCKET` / `_PREFIX` | `http://minio:9000` / `celld` / `""` | existing |
| `CDCELL_SOURCE_ACCESS_KEY` / `_SECRET_KEY` | minioadmin | existing |
| `CDCELL_STATE_ENDPOINT` / `_BUCKET` / `_PREFIX` | `http://minio:9000` / `cdcell-state` / `_cdcell/` | existing |
| `CDCELL_STATE_ACCESS_KEY` / `_SECRET_KEY` | minioadmin | existing |
| `CDCELL_CATALOG` | `http://lakekeeper:8181/catalog` | existing (the catalog URI) |
| `CDCELL_WAREHOUSE` | `cdc` | existing |
| `CDCELL_COMMIT_INTERVAL_S` | `60` | existing (streaming runner's commit cadence) |
| `CDCELL_METRICS_ADDR` | `0.0.0.0:9464` | existing |
| `CDCELL_RUN_INTERVAL` | `1m` | **assumed** (design §8: duration, default `3h`) |
| `CDCELL_STATE_URL` | `s3://cdcell-state/_cdcell/` | **assumed** (plan: replaces `CDCELL_STATE_BUCKET`/`_PREFIX`; endpoint and keys still from `CDCELL_STATE_*`) |
| `CDCELL_PARTITIONS` | `4` | **assumed** (plan default 16; 4 for a laptop) |
| `CDCELL_MEMORY_MB` | `256` | **assumed** (plan: global byte budget) |
| `CDCELL_TAIL` | `off` | **assumed** (design §2.4; default off) |
| `CDCELL_SUBJECT` | `celld.objects` | **new, assumed**: the subject, if the JetStream adapter filters or creates the stream |
| `CDCELL_SOURCE_REGION`, `CDCELL_STATE_REGION` | `us-east-1` | **new, assumed** (v1-plan P4: S3 region) |
| `CDCELL_LAKE_ENDPOINT`, `_REGION`, `_ACCESS_KEY`, `_SECRET_KEY`, `_PATH_STYLE` | MinIO, `true` | **new, assumed** (v1-plan P4: static lake S3 fallback for catalogs that do not vend credentials; unused with Lakekeeper) |

The command is `cdcell run` (repeat every `CDCELL_RUN_INTERVAL`).
`restart: on-failure` covers a non-zero exit. The service starts after the
stream, buckets, notification rule, Worker deployment and warehouse exist.
