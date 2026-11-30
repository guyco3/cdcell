# cdcell v1: plan to a working, deployable batch release

Status: draft, 2026-11-29. This plan covers the rest of the PR stack in
[batch-implementation-plan.md](batch-implementation-plan.md) and the work around it
needed to ship. Where the two documents disagree on signatures or the executor loop,
`batch/plan.rs` is the authority (see §6).

## 1. Goal

A full working cdcell that:

- the owner can run locally as a laptop demo with one command and only Docker on the host;
- customers can deploy right away, from a handful of cells up to billions.

Architecture (medallion):

```
bronze: celld bucket (cells/<cell>/ltx/…, own.json)   ← written by celld, read-only to cdcell
   │   broker notifications (JetStream / SQS)
   ▼
batch job: cdcell run   plan → stage → commit, every CDCELL_RUN_INTERVAL (default 3h)
   │   one fenced, exactly-once Iceberg commit per batch
   ▼
silver: Iceberg change logs, one table per (script, class, SQLite table), + _cdcell_progress
   │
   ▼
gold: built by the customer (SCD1 / SCD2 in their own engine), or they use silver as is
```

## 2. Decisions made

| Decision | Consequence |
|---|---|
| No rev-5 streaming deployment is in production | No checkpoint seeding and no spec migration. PR 10 deletes the streaming code outright. |
| Scale ranges from the laptop demo (P=1) to billions of cells; customers choose P | Defaults stay tiny. The checkpoint must be **segmented**: a batch rewrites only the segments containing changed cells, never a whole partition shard. No step may cost O(total cells) per run. `repartition` must be designed in now and ship soon after v1. |
| Single-process `run_once` for v1 | Splitting plan/stage/commit across machines is deferred. Schema changes are serialized in-process, so `evolve` stays, with an `assert-current-schema-id` check added. |
| Tail off | The live tail and its journal are deferred. |

## 3. Open decisions (owner)

1. **Files per partition vs per task.** A file shared by several partitions can't be committed in part.
   - Recommend: one file per (table, partition value, task), and a task commits all-or-nothing.
2. **Round bound.** Pick one bound on planner rounds (the plan doc says 3, the model allows 200) and enforce it in the executor.
   - Recommend: a configurable `CDCELL_MAX_ROUNDS` (default 16). If exceeded, park the cell `Unproven` with its keys pending.
3. **Snapshot opener diff kind.** Emit ordinary c/u/d rows (a collapsed net change), or a separate kind? Should resync diffs be marked?
4. **Snapshot 404 mid-cell.** Replan in the same run as `StateAvail::Missing` (recommended), or pend the keys to the next run?
5. **`live_keys` lake scan.** Allowed inside stage (simplest for single-process v1, recommended), or precomputed in plan?
6. **Rerun hash mismatch.** If a rerun produces different bytes, abandon the whole batch (recommended for v1) or just that task?
7. **Wording in design §3.3.** Change "reuse staged files and manifests" to "reuse data files" (manifests are rewritten on a 409).
8. **Checkpoint segment format.** The options:
   - (a) sorted zstd JSON/CBOR segments keyed by cell-hash range, with a manifest written by CAS;
   - (b) an Iceberg table `_cdcell_cells` updated in the same commit.
   - Recommend (a) for v1: no catalog dependency for state, and simple to reason about under CAS.

## 4. Correctness rules that must hold (from the audit)

- **Pending rule.** pending(cell) = every notified key with `max > head` that is not in `Proven.dropped`. A parked cell keeps all its keys. Put this in `plan.rs` as a pure helper, otherwise keys above a partial advance are acked and lost.
- **Broker ack.** The broker is acked only after the keys files are durable.
- **Round stamping.** It must match the real LIST order: concurrent LISTs share a round, sequential LISTs get their own.
- **`Proven::truncate(n)`.** It recomputes head, `last_l0`, gap memo and leftover keys together, for when an executor caps a cell.
- **Snapshots with epoch GC on.** If celld epoch GC is enabled, snapshot every changed cell, because the objects needed to rebuild may be gone.
- **Deterministic reruns.** `committed_at` = `planned_at`. File names are `b<seq>-t<i>-NNNNN`. Rows are sorted by the table sort order.
- **Orphan snapshots.** Snapshots written by abandoned batches need a `maintain` rule.

## 5. PR stack and critical path

Critical path: **2 → 3 → 5 → 7 → 7d → 9 → 10** (about 6–7k LOC). PRs 4 and 6 run in parallel off the path.
Platform work (P-series) starts immediately and is independent.

| PR | Contents | Size | Depends on |
|---|---|---|---|
| **2 finish** (#12) | Round stamping (done; tautology fixed). Turn the 3 proptest seeds into named tests and commit the regressions file. Add: model op for an L9 in a paged epoch, `Proven::truncate`, the pending-keys helper, the documented round bound, a debug assertion against fetched-only cuts. | ~300 | — |
| **3 state** | `source.rs`: `list_after`, `list_dirs`, `get_range`, `from_url`. `batch/state.rs`: layout, lease (lifted from `pipeline.rs`, with renewal checks), seq, run plan, keys files (with object sizes), **segmented checkpoint**, pending, `commit.json`, snapshots (zstd page image). `clock.rs`. `FaultyStore` with an op log and crash at op N. | ~1,400 | 2 |
| **4 lake seam** | `Lake` trait, `lake/layout.rs` (partition spec, sort order, deterministic names), `MemLake` (replaces `MemSink`). | ~1,000 | — |
| **5 cell executor** | `process_cell`: port `Exec::run` from `tests/plan_model.rs`. Order: LIST, record rounds, GET steps (header-only GETs for probes), *then* `own.json`, `prove`, replan on resync/Unproven, apply via the decoder, emit, snapshot, pending set. Reuses `assemble`/`image_of`, `resync.rs`, `emit.rs`. Kit primitives from the spike. | ~1,800 | 3 |
| **6 REST lake** | `lake/rest.rs` against Lakekeeper: create-only data files (size and sha256 checks), one `/transactions/commit` with the fence ref and progress rows. Catalog auth (token, OAuth2 client credentials). | ~800 | 4 |
| **7 run_once** (7a–c merged) | Broker seam (`broker/jetstream.rs`, `MemBroker`). Plan: lease, fence, roll forward, seq, drain, keys files, ack. Stage: under the memory budget. Commit: `commit.json`, commit, classify by fence head, finish (CAS segments and pending), loop while there is work. | ~1,500 | 3, 4, 5 |
| **7d harness** | Random celld histories (64 seeds), and crash at every op index against the type-1 oracle. | ~800 | 7 |
| **8 ops** | See §7. | ~1,000 | 7 |
| **9 gates and deploy** | b2–b5 e2e gates, deploy examples, `docs/deploy.md`, `docs/cost.md`. | ~600 + infra | 6, 7, 8 |
| **10 remove streaming** | Delete `pipeline.rs`, `run.rs` (old), `intake.rs`, `out.rs`, `tests/{resync,fleet,schema}.rs`, and the m2–m5 gates. Rewrite the README and consumer guide; mark `design.md` superseded. | −4k | 9 |
| **v0.1.0** | First tagged release once all gates are green. | — | 10 |

## 6. Doc drift to fix (batch-implementation-plan.md vs code)

- The types changed in PR 2:
  - `StateAvail` is `Present | Missing`.
  - `Base` is `Cursor | Rebuild | Bootstrap | Resync`.
  - `Step` is `Apply | Opener | Marker`.
  - `prove` takes `(&Plan, &[Fetched], &Listed, Option<u64>, &PlanSettings)`.
- The executor loop is bounded by rounds, not by "≤3 `plan_cell` calls".
- Checkpoint fields: `cursor, last_l0, gap, parked, snapshot, replay`. "boundary" is `last_l0`.
- `source.rs` already has `put_new` and `put_if`.
- "M8" refers to nothing: `invariants.md` uses IDs A–I.

## 7. Platform: local demo and customer deployment

**P1. Git dependency** (being done in platform PR 1). `celld-ltx = { git = "https://github.com/denoland/celld", tag = "v0.6.3" }`, with a local `[patch]` in a gitignored `.cargo/config.toml` for co-development. This unblocks CI and distribution. The celld repo is public, so no vendoring is needed.

**P2. CI** (`.github/workflows/`):
- `ci.yml` (being done in platform PR 1) runs in `rust:1.98.1-bookworm`: fmt, clippy `-D warnings`, `test --locked`.
- `it.yml` runs Lakekeeper and Postgres as services.
- `e2e.yml` runs nightly.
- `release.yml` is modelled on celld's: multi-arch GHCR images with provenance.

**P3. Runtime image.** A multi-stage `Dockerfile`: build in `rust:1.98.1-bookworm`, run on `debian:bookworm-slim` as non-root, for amd64 and arm64.

**P4. Config hardening** (in PR 8):
- Required production vars with no `minioadmin` or compose-host defaults; fail fast.
- S3 region, endpoint, virtual-host style, and the standard credential chain (IRSA, ECS role, instance profile).
- Catalog OAuth2 and token auth.
- A static lake S3 fallback when the catalog doesn't vend credentials.
- `cdcell config check`, `--version`, `--help`.
- Exit codes suited to CronJob/ECS retries; graceful SIGTERM at a batch boundary; JSON logs.
- The run report at `_cdcell/runs/<seq>.json`, plus an optional Pushgateway/OTLP push.

**P5. Quickstart** (`compose.quickstart.yml` and `scripts/quickstart.sh`, Docker only):
- Source side: one celld node, MinIO and NATS.
- Init containers that set up bucket notifications and run `celld deploy`, so the host needs no `celld`/`esbuild`/`mc`.
- Lake side: minio-cdc, Lakekeeper and Postgres.
- cdcell on a 1-minute interval, plus a loadgen container.
- **DuckDB** attached to the REST catalog, with canned SCD1/SCD2 queries.

**P6. Deploy kit** (in PR 9):
- `deploy/k8s/cronjob.yaml` (`concurrencyPolicy: Forbid`, IRSA), `deploy/ecs/`, `deploy/systemd/`.
- `deploy/terraform/aws`: S3 → SQS notifications, a queue with a DLQ, IAM.
- A parameterized read-only celld policy trimmed to `cells/*`, plus state and lake policies.
- **SQS adapter** (`aws-sdk-sqs`, behind a feature flag).
- `docs/deploy.md`: schedulers, IAM, broker retention longer than the longest outage, celld settings, catalog setup (Lakekeeper, Polaris, Glue REST, S3 Tables), upgrade/rollback rules, and alert recipes.

**P7. Dev without Xcode.** `scripts/cargo.sh` already builds in Docker. Add `scripts/dev.sh {build,test,lint,e2e,quickstart}` and a `tools` image (python, pyiceberg, mc, nats-box) so e2e needs nothing on the host.

## 8. Order of work

1. Finish PR 2 (#12) and merge it. In parallel: P1 git dependency and P2 CI.
2. PR 3 and PR 4 in parallel; P3 Dockerfile.
3. PR 5 (highest risk) with PR 6 in parallel. PR 6 is the main external unknown, so start it early.
4. PR 7, then 7d.
5. PR 8 with P4; then P5 quickstart.
6. PR 9 with P6; then PR 10; then tag v0.1.0.

## 9. Top risks

1. **The PR 5 executor loop.** A wrong round stamp or a wrong GET-then-`own.json` order silently weakens the phantom guarantee. Mitigation: port `Exec::run` as is, and use the model test as the oracle.
2. **The checkpoint at billions of cells.** It needs the segmented format from day one, and a benchmark at 10^8 synthetic cells before v0.1.0.
3. **DataFile across the stage/commit boundary (PR 6).** The spec id is not in the DataFile JSON, and bounds need the schema. Store both alongside the file.
4. **Memory budget on the first run after an outage.** Object sizes are needed in the keys files, plus batch caps and the multi-batch loop.
5. **The celld-ltx pin drifting from the celld version under test.** Keep the git tag and `CELLD_IMAGE` in step, checked in CI.
