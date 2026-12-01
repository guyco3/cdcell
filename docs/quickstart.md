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

> **Status.** `cdcell run` is the batch runner (v1 PR 7): every
> `CDCELL_RUN_INTERVAL` (1 minute here) it drains the broker, stages every
> notified cell and commits one fenced, exactly-once batch per Iceberg
> commit (`_cdcell_progress.batch` is the batch seq). The `cdcell` service
> is still behind a compose profile while the runner gains its ops
> features (PR 8): `CDCELL=1 scripts/quickstart.sh up` builds and starts
> it. The rev-5 streaming runner is still in the binary as `cdcell stream`
> until PR 10 removes it. The service is wired to the contract in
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
                         │  state under s3://cdcell-state/ (_cdcell/, snapshots/)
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

`cdcell run` reads these variables (`BatchConfig::from_env` in
`crates/cdcell/src/batch/config.rs`, the catalog ones through
`RestConfig::from_env` in `crates/cdcell/src/lake/rest.rs`). A missing
**required** variable stops it at start with an error naming every missing
one; a malformed value does too.

| Variable | Quickstart value | Default / meaning |
|---|---|---|
| `CDCELL_NATS_URL` | `nats://nats:4222` | **required**: the JetStream server |
| `CDCELL_STREAM` | `CELLD` | `CELLD` |
| `CDCELL_CONSUMER` | `cdcell` | `cdcell` (durable pull consumer, created if missing) |
| `CDCELL_SUBJECT` | `celld.objects` | optional subject filter |
| `CDCELL_ACK_WAIT` | | `5m`: redelivery timeout of drained, unacked messages |
| `CDCELL_SOURCE_BUCKET` | `celld` | **required**: the celld bucket (read only) |
| `CDCELL_SOURCE_ENDPOINT` / `_PREFIX` / `_REGION` | `http://minio:9000` / `""` / `us-east-1` | AWS endpoint, no prefix, `us-east-1` |
| `CDCELL_SOURCE_ACCESS_KEY` / `_SECRET_KEY` | minioadmin | the AWS credential chain when unset |
| `CDCELL_STATE_URL` | `s3://cdcell-state/` | **required**: cdcell's state (`s3://bucket/prefix`; `memory://` for tests) |
| `CDCELL_STATE_ENDPOINT` / `_REGION` / `_ACCESS_KEY` / `_SECRET_KEY` | MinIO, minioadmin | for an S3-compatible state store; AWS chain when unset |
| `CDCELL_CATALOG` | `http://lakekeeper:8181/catalog` | **required**: Iceberg REST catalog URI |
| `CDCELL_WAREHOUSE` | `cdc` | **required** |
| `CDCELL_CATALOG_TOKEN`, `CDCELL_CATALOG_CREDENTIAL`, `_SCOPE`, `_OAUTH2_URI`, `_PROPS`, `_TIMEOUT_S` | | catalog auth (token or OAuth2 client credentials), extra properties, timeout (60 s) |
| `CDCELL_LAKE_S3_ENDPOINT`, `_REGION`, `_ACCESS_KEY_ID`, `_SECRET_ACCESS_KEY`, `_SESSION_TOKEN`, `_PATH_STYLE` | unset (Lakekeeper vends credentials) | static lake storage settings. They override what the catalog vends, so set them only for a catalog that vends none. Static keys mixed with a vended session token are rejected (403) |
| `CDCELL_SCRIPT` | | the Worker script; else `deploy/current.json` in the celld bucket |
| `CDCELL_RUN_INTERVAL` | `1m` | `3h`; `30s`, `1m`, `3h`, `1d` (ignored by `cdcell run --once`) |
| `CDCELL_PARTITIONS` | `4` | `16`, a power of two, pinned in `_cdcell/layout.json` |
| `CDCELL_MEMORY_MB` | `256` | `1024`: the global byte budget of a stage |
| `CDCELL_BATCH_CELLS` | | `100000` cells per batch; the rest wait in the pending sets |
| `CDCELL_MAX_BATCHES` | | `64` sequential batches per run |
| `CDCELL_DRAIN_MAX` | | `50000` notifications per batch |
| `CDCELL_CELL_CONCURRENCY` | | `16` cells at once |
| `CDCELL_SNAPSHOT_EVERY`, `CDCELL_GAP_LISTS`, `CDCELL_MAX_ROUNDS` | | `8`, `3`, planner default |
| `CDCELL_PARTITION`, `CDCELL_PARTITION_<table>` | | `day(__ts)` |
| `CELLD_LTX_RETENTION_SECS`, `CELLD_LTX_PAGED_MIN_MB` | | celld's settings, if changed there (`0`, `256`) |
| `CDCELL_LEASE_TTL` | | `10m` (renewed during a run) |
| `CDCELL_OWNER` | | `<hostname>-<pid>` |
| `CDCELL_TAIL` | `off` | only `off` is supported |
| `CDCELL_METRICS_ADDR` | `0.0.0.0:9464` | unset: no metrics endpoint |

`cdcell run` repeats every `CDCELL_RUN_INTERVAL`; `cdcell run --once` runs
once for an external scheduler. A failed run exits non-zero
(`restart: on-failure` restarts it; the next run rolls forward or replans).
SIGTERM stops at the next batch boundary and releases the run lease. The
service starts after the stream, buckets, notification rule, Worker
deployment and warehouse exist.
