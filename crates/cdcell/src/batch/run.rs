// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! `run_once` (design §3.1): one single-process run, plan → stage →
//! commit → finish, looped over sequential batches while work remains.
//!
//! ```text
//! lease          take _cdcell/lease.json (never another holder's unexpired one)
//! roll forward   fence head's last committed seq → finish it from its
//!                commit.json (idempotent; a `finished` marker skips it)
//! per batch:
//!   drain        up to CDCELL_DRAIN_MAX notifications (held, not acked)
//!   idle?        nothing drained, no pending keys, no open plan → done
//!   fence        first batch of the run: take the fence branch (empty
//!                snapshot, id from the last batch and the lease epoch)
//!   seq          create _cdcell/batches/<seq>.json create-only
//!   keys files   drained ∪ pending ∪ open plans' unmerged keys files, by
//!                partition, cursors frozen from the checkpoint; then mark
//!                the merged ones; THEN ack the broker
//!   stage        process_cell for every cell (concurrently, under the
//!                global byte budget; past CDCELL_BATCH_CELLS cells wait as
//!                pending); per partition k and table: registry stamp,
//!                ensure_table / evolve_spec, ensure_columns, write_files
//!                (task k); p<k>.json create-only
//!   commit         commit.json (partitions + sha256, fence_new_id derived
//!                from the seq) create-only, then one commit_batch with the
//!                progress rows; any error → reload the fence head:
//!                = new → committed; = expected → resend (Rejected:
//!                abandon); else → fenced, stop
//!   finish       from commit.json only: one Checkpoint::update per
//!                partition, update_pending, delete superseded snapshots
//! ```
//!
//! A failure anywhere before the commit abandons the batch: its keys files
//! stay and the next run merges them under a new seq. A failure after the
//! commit is finished by the next run's roll forward.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use async_trait::async_trait;
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use super::budget::{Budget, CellCaps};
use super::cell::{
    process_cell, CellInput, CellIo, CellOutcome, CellSettings, CellSource, LiveKeys,
    SnapshotStore, TableRows,
};
use super::obj::{Obj, Pos};
use super::partition::partition_of;
use super::registry::Registry;
use super::state::{
    decode, encode, sha256_hex, CellCkpt, CellKeys, CommitJson, KeysFile, Lease, LeaseTry, RunPlan,
    SegLimits, SizedObj, State,
};
use crate::broker::Broker;
use crate::clock::now_us;
use crate::iceberg_out::{OutRow, OutValue};
use crate::lake::{
    ensure_columns, layout, BatchCommit, CommitErr, FenceHead, Lake, PartitionCfg, StagedFile,
    TableAppend, TableMeta, TableName, TableSpec, Writer,
};

/// Everything a run needs besides its I/O.
#[derive(Clone, Debug)]
pub struct RunSettings {
    /// Partition count (`CDCELL_PARTITIONS`), pinned in `layout.json`.
    pub p: u32,
    /// The Worker script (the change-log namespace).
    pub script: String,
    /// This runner's lease owner id.
    pub owner: String,
    pub lease_ttl: Duration,
    pub partitions: layout::PartitionSettings,
    pub cell: CellSettings,
    /// `CDCELL_MEMORY_MB` in bytes: the global byte budget of a stage.
    pub memory_bytes: u64,
    pub caps: CellCaps,
    /// `CDCELL_BATCH_CELLS`: cells processed per batch; the rest wait in
    /// their pending sets for the next batch.
    pub batch_cells: usize,
    /// `CDCELL_MAX_BATCHES`: sequential batches per run.
    pub max_batches: usize,
    /// `CDCELL_DRAIN_MAX`: notifications drained per batch.
    pub drain_max: usize,
    /// Cells processed at once (the budget bounds their bytes).
    pub concurrency: usize,
    pub seg: SegLimits,
    /// Commit sends per batch (conflicts and ambiguous outcomes resend).
    pub commit_attempts: u32,
}

impl Default for RunSettings {
    fn default() -> Self {
        RunSettings {
            p: 16,
            script: "app".into(),
            owner: "cdcell".into(),
            lease_ttl: Duration::from_secs(600),
            partitions: layout::PartitionSettings::default(),
            cell: CellSettings::default(),
            memory_bytes: 1 << 30,
            caps: CellCaps::default(),
            batch_cells: 100_000,
            max_batches: 64,
            drain_max: 50_000,
            concurrency: 16,
            seg: SegLimits::default(),
            commit_attempts: 8,
        }
    }
}

/// The run's I/O.
#[derive(Clone, Copy)]
pub struct RunIo<'a> {
    pub state: &'a State,
    pub source: &'a dyn CellSource,
    pub snapshots: &'a dyn SnapshotStore,
    pub lake: &'a dyn Lake,
    pub broker: &'a dyn Broker,
    /// Set (e.g. by SIGTERM) to stop at the next batch boundary.
    pub stop: Option<&'a AtomicBool>,
}

/// One batch of a run.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct BatchReport {
    pub seq: u64,
    /// Cells in the batch's keys files.
    pub cells: usize,
    /// Cells whose cursor moved.
    pub advanced: usize,
    pub failed: usize,
    /// Cells left for the next batch by `CDCELL_BATCH_CELLS`.
    pub deferred: usize,
    /// Cells with keys still pending after the batch.
    pub pending_cells: usize,
    pub rows: u64,
    pub files: usize,
    /// False when nothing changed (the batch was dropped, not committed).
    pub committed: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct RunReport {
    /// Another runner holds the lease: nothing was done.
    pub blocked_by: Option<String>,
    /// A batch committed by an earlier run and finished by this one.
    pub rolled_forward: Option<u64>,
    pub batches: Vec<BatchReport>,
    /// The broker was drained.
    pub notes: usize,
    /// Stopped early on request.
    pub stopped: bool,
}

impl RunReport {
    pub fn committed(&self) -> impl Iterator<Item = &BatchReport> {
        self.batches.iter().filter(|b| b.committed)
    }
}

// ---- formats ----

/// One cell's result in `p<k>.json`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedCell {
    /// The cursor frozen in the keys file.
    #[serde(default)]
    pub from: Option<CellCkpt>,
    /// The new checkpoint entry (equal to `from` when nothing moved).
    #[serde(default)]
    pub ckpt: Option<CellCkpt>,
    #[serde(default)]
    pub pending: Vec<SizedObj>,
    /// Capture time of the cell's newest row (the progress row's
    /// `captured_at`).
    #[serde(default)]
    pub captured_at_us: i64,
    #[serde(default)]
    pub rows: u64,
    #[serde(default)]
    pub snapshot_delete: Option<Pos>,
    #[serde(default)]
    pub failed: Option<String>,
    #[serde(default)]
    pub deferred: bool,
}

impl StagedCell {
    /// The new cursor, when it moved.
    pub fn advanced_to(&self) -> Option<Pos> {
        let to = self.ckpt.as_ref()?.cursor?;
        let from = self.from.as_ref().and_then(|c| c.cursor);
        (Some(to) != from).then_some(to)
    }

    fn ckpt_changed(&self) -> bool {
        self.ckpt.is_some() && self.ckpt != self.from
    }
}

/// One table's data files written by a partition's task.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TableFiles {
    pub table: TableName,
    pub files: Vec<StagedFile>,
}

/// `_cdcell/batches/<seq>/p<k>.json`: a partition's staged result.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct StagedPart {
    pub seq: u64,
    pub partition: u32,
    pub planned_at_us: i64,
    pub cells: BTreeMap<String, StagedCell>,
    pub files: Vec<TableFiles>,
}

/// The fence snapshot id a batch commit sets: derived from the seq only,
/// so `commit.json` fixes it and a reload of the head tells whether the
/// commit applied. Disjoint from [`take_fence_id`].
pub fn commit_fence_id(seq: u64) -> i64 {
    (1i64 << 62) | (seq as i64 & ((1i64 << 61) - 1))
}

/// The fence snapshot id a run's take sets: from the last committed batch
/// and the lease epoch (bumped on every take), so it is fresh.
pub fn take_fence_id(last_committed: u64, lease_epoch: u64) -> i64 {
    (1i64 << 61)
        | ((last_committed as i64 & 0xFF_FFFF_FFFF) << 20)
        | (lease_epoch as i64 & 0xF_FFFF)
}

fn finished_key(seq: u64) -> String {
    format!("_cdcell/batches/{seq:020}/finished")
}

fn stopped(io: &RunIo<'_>) -> bool {
    io.stop.is_some_and(|s| s.load(Ordering::SeqCst))
}

/// [`LiveKeys`] over a `dyn Lake`.
struct LakeKeys<'a>(&'a dyn Lake);

#[async_trait]
impl LiveKeys for LakeKeys<'_> {
    async fn live_keys(&self, table: &TableName, cell: &str) -> Result<BTreeSet<String>> {
        self.0
            .live_keys(table, cell)
            .await
            .map_err(|e| anyhow!("live_keys {table}: {e}"))
    }
}

// ---- the run ----

/// One run (see the module doc). Returns `blocked_by` without doing
/// anything when another runner holds the lease. The lease is released at
/// the end, on success or error.
pub async fn run_once(s: &RunSettings, io: RunIo<'_>) -> Result<RunReport> {
    let mut report = RunReport::default();
    let mut lease = match Lease::try_acquire(io.state.store(), &s.owner, s.lease_ttl).await? {
        LeaseTry::Acquired(l) => l,
        LeaseTry::Held { owner, expires_ms } => {
            info!(%owner, expires_ms, "another cdcell run holds the lease; skipping this run");
            report.blocked_by = Some(owner);
            return Ok(report);
        }
    };
    let res = Run {
        s,
        io,
        lease: &mut lease,
        report: &mut report,
    }
    .go()
    .await;
    if res.is_err() {
        io.broker.abandon().await;
    }
    let released = lease.release().await;
    res?;
    if let Err(e) = released {
        warn!(%e, "could not release the run lease");
    }
    Ok(report)
}

struct Run<'r, 'a> {
    s: &'r RunSettings,
    io: RunIo<'a>,
    lease: &'r mut Lease,
    report: &'r mut RunReport,
}

/// Cells of one batch, by partition.
type Work = BTreeMap<u32, BTreeMap<String, Vec<SizedObj>>>;

impl Run<'_, '_> {
    fn fence(&self) -> TableName {
        layout::fence_table(&self.s.script)
    }

    async fn renew(&mut self) -> Result<()> {
        self.lease.renew().await
    }

    async fn go(&mut self) -> Result<()> {
        let (s, io) = (self.s, self.io);
        io.state.ensure_layout(s.p).await?;
        io.lake.ensure_table(&TableSpec::fence(&s.script)?).await?;
        let progress = io
            .lake
            .ensure_table(&TableSpec::progress(&s.script)?)
            .await?;
        let fence = self.fence();

        // Roll forward the last committed batch.
        let mut head = io.lake.fence_head(&fence).await?;
        let mut last = head.last_committed().unwrap_or(0);
        if let Some(seq) = head.last_committed() {
            if let Some(cj) = io.state.commit_json(seq).await? {
                if self.finish(&cj).await? {
                    info!(seq, "rolled forward a committed batch");
                    self.report.rolled_forward = Some(seq);
                }
            } else {
                warn!(seq, "the fence names batch {seq} but it has no commit.json");
            }
        }

        let mut fence_cur: Option<i64> = None;
        for _ in 0..s.max_batches.max(1) {
            if stopped(&io) {
                self.report.stopped = true;
                break;
            }
            self.renew().await?;
            let notes = io.broker.drain(s.drain_max).await?;
            let full = s.drain_max > 0 && notes.len() >= s.drain_max;
            self.report.notes += notes.len();
            let mut work: Work = BTreeMap::new();
            for n in &notes {
                if let Some((cell, obj)) = Obj::from_key(&n.key) {
                    let k = partition_of(&cell, s.p);
                    work.entry(k)
                        .or_default()
                        .entry(cell)
                        .or_default()
                        .push(SizedObj { obj, size: n.size });
                }
            }
            let open = io.state.run_plans_after(last).await?;
            let mut old_pending: BTreeMap<u32, BTreeMap<String, Vec<SizedObj>>> = BTreeMap::new();
            for k in 0..s.p {
                let ps = io.state.pending(k).await?;
                if !ps.cells.is_empty() {
                    old_pending.insert(k, ps.cells);
                }
            }
            // Unmerged keys files of plans that never committed.
            let mut merged: BTreeMap<u32, Vec<u64>> = BTreeMap::new();
            for &o in &open {
                for k in 0..s.p {
                    if io.state.keys_merged(o, k).await? {
                        continue;
                    }
                    if let Some(f) = io.state.keys_file(o, k).await? {
                        for (cell, ck) in f.cells {
                            work.entry(k)
                                .or_default()
                                .entry(cell)
                                .or_default()
                                .extend(ck.keys);
                        }
                        merged.entry(k).or_default().push(o);
                    }
                }
            }
            if work.is_empty() && old_pending.is_empty() {
                // Nothing but noise (own.json, test events): drop it.
                io.broker.ack().await?;
                break;
            }

            // The fence, once per run, before the first seq.
            let fence_expect = match fence_cur {
                Some(id) => id,
                None => {
                    let id = take_fence_id(last, self.lease.epoch());
                    match io.lake.take_fence(&fence, &head, id, &s.owner).await {
                        Ok(_) => {}
                        Err(e) => {
                            let h = io.lake.fence_head(&fence).await?;
                            if h.snapshot_id != Some(id) {
                                bail!("could not take the fence: {e} (now {h})");
                            }
                        }
                    }
                    id
                }
            };

            let plan = io
                .state
                .allocate_seq(
                    last,
                    RunPlan {
                        planned_at_us: now_us(),
                        p: s.p,
                        tasks: s.p,
                        lease_epoch: self.lease.epoch(),
                        fence_expect: Some(fence_expect),
                        ..RunPlan::default()
                    },
                )
                .await?
                .context("another run allocated the same seq: stopping")?;
            let seq = plan.seq;

            // Keys files: drained ∪ pending ∪ unmerged keys of open plans.
            for (k, cells) in &old_pending {
                for (cell, keys) in cells {
                    work.entry(*k)
                        .or_default()
                        .entry(cell.clone())
                        .or_default()
                        .extend(keys.iter().copied());
                }
            }
            let mut files = Vec::new();
            for (&k, cells) in &mut work {
                let names: Vec<String> = cells.keys().cloned().collect();
                let ckpts = io.state.checkpoint(k, s.seg).get(&names).await?;
                let mut kf = KeysFile {
                    seq,
                    partition: k,
                    merged: merged.get(&k).cloned().unwrap_or_default(),
                    cells: BTreeMap::new(),
                };
                for (cell, keys) in cells.iter_mut() {
                    norm(keys);
                    kf.cells.insert(
                        cell.clone(),
                        CellKeys {
                            from: ckpts.get(cell).cloned(),
                            keys: keys.clone(),
                        },
                    );
                }
                if !io.state.put_keys_file(&kf).await? {
                    bail!("keys file of batch {seq} partition {k} already exists");
                }
                files.push(kf);
            }
            for (k, seqs) in &merged {
                for &o in seqs {
                    io.state.mark_keys_merged(o, *k).await?;
                }
            }
            // The keys are durable: acknowledge.
            io.broker.ack().await?;

            // Stage.
            let (parts, deferred) = self.stage(&plan, &files).await?;
            let mut br = BatchReport {
                seq,
                cells: files.iter().map(|f| f.cells.len()).sum(),
                deferred,
                ..BatchReport::default()
            };
            for p in &parts {
                for c in p.cells.values() {
                    br.advanced += c.advanced_to().is_some() as usize;
                    br.failed += c.failed.is_some() as usize;
                    br.pending_cells += !c.pending.is_empty() as usize;
                    br.rows += c.rows;
                }
                br.files += p.files.iter().map(|t| t.files.len()).sum::<usize>();
            }
            let changed = parts.iter().any(|p| {
                let old = old_pending.get(&p.partition);
                p.cells.iter().any(|(cell, c)| {
                    c.rows > 0 || c.ckpt_changed() || {
                        let mut was = old.and_then(|o| o.get(cell)).cloned().unwrap_or_default();
                        norm(&mut was);
                        was != c.pending
                    }
                })
            });
            if !changed {
                // Every key is pending already or obsolete: nothing to
                // commit. Mark the keys merged so later plans skip them.
                for f in &files {
                    io.state.mark_keys_merged(seq, f.partition).await?;
                }
                info!(seq, cells = br.cells, "nothing changed; batch dropped");
                self.report.batches.push(br);
                break;
            }

            // p<k>.json, then commit.json, then the commit.
            let mut hashes = BTreeMap::new();
            for p in &parts {
                let body = encode(p);
                hashes.insert(p.partition, sha256_hex(&body));
                if !io.state.put_staged(seq, p.partition, body).await? {
                    bail!("p{}.json of batch {seq} already exists", p.partition);
                }
            }
            let cj = CommitJson {
                seq,
                partitions: hashes,
                fence_new_id: commit_fence_id(seq),
            };
            if !io.state.put_commit_json(&cj).await? {
                bail!("commit.json of batch {seq} already exists");
            }
            self.renew().await?;
            self.commit(&plan, &parts, &progress, fence_expect, cj.fence_new_id)
                .await?;
            fence_cur = Some(cj.fence_new_id);
            last = seq;
            head = FenceHead {
                snapshot_id: Some(cj.fence_new_id),
                batch: Some(seq),
                last_batch: Some(seq),
                owner: Some(s.owner.clone()),
            };
            br.committed = true;
            info!(
                seq,
                cells = br.cells,
                advanced = br.advanced,
                rows = br.rows,
                files = br.files,
                failed = br.failed,
                "batch committed"
            );
            self.report.batches.push(br);
            self.renew().await?;
            self.finish(&cj).await?;
            if deferred == 0 && !full {
                break;
            }
        }
        Ok(())
    }

    /// Processes every cell of the keys files and writes the data files.
    /// Returns the partitions' staged results and the deferred cell count.
    async fn stage(
        &mut self,
        plan: &RunPlan,
        files: &[KeysFile],
    ) -> Result<(Vec<StagedPart>, usize)> {
        let (s, io) = (self.s, self.io);
        let budget = Budget::new(s.memory_bytes, s.caps);
        let keys = LakeKeys(io.lake);
        let cio = CellIo {
            source: io.source,
            snapshots: io.snapshots,
            lake: &keys,
            budget: &budget,
        };
        let mut cs = s.cell.clone();
        cs.script = s.script.clone();

        let mut items: Vec<(u32, &String, &CellKeys)> = Vec::new();
        let mut parts: BTreeMap<u32, StagedPart> = BTreeMap::new();
        let mut deferred = 0;
        for f in files {
            let part = parts.entry(f.partition).or_insert_with(|| StagedPart {
                seq: plan.seq,
                partition: f.partition,
                planned_at_us: plan.planned_at_us,
                ..StagedPart::default()
            });
            for (cell, ck) in &f.cells {
                if items.len() < s.batch_cells.max(1) {
                    items.push((f.partition, cell, ck));
                } else {
                    deferred += 1;
                    part.cells.insert(
                        cell.clone(),
                        StagedCell {
                            from: ck.from.clone(),
                            ckpt: ck.from.clone(),
                            pending: ck.keys.clone(),
                            deferred: true,
                            ..StagedCell::default()
                        },
                    );
                }
            }
        }

        let planned_at = plan.planned_at_us;
        let mut outs = futures::stream::iter(items.iter().map(|&(k, cell, ck)| {
            let (cio, cs) = (&cio, &cs);
            async move {
                let input = CellInput {
                    cell,
                    ckpt: ck.from.as_ref(),
                    notified: &ck.keys,
                    planned_at_us: planned_at,
                };
                (k, cell, ck, process_cell(&input, cio, cs).await)
            }
        }))
        .buffer_unordered(s.concurrency.max(1));
        let mut rows: BTreeMap<u32, Vec<(String, CellOutcome)>> = BTreeMap::new();
        let renew_every = s.lease_ttl / 3;
        let mut last_renew = tokio::time::Instant::now();
        while let Some((k, cell, ck, out)) = outs.next().await {
            if last_renew.elapsed() >= renew_every {
                self.lease.renew().await?;
                last_renew = tokio::time::Instant::now();
            }
            let mut pending = out.pending.clone();
            norm(&mut pending);
            let sc = StagedCell {
                from: ck.from.clone(),
                ckpt: out.ckpt.clone().or_else(|| ck.from.clone()),
                pending,
                captured_at_us: newest_ts(&out).unwrap_or(planned_at),
                rows: out.rows.values().map(|t| t.rows.len() as u64).sum(),
                snapshot_delete: out.snapshot_delete,
                failed: out.failed.clone(),
                deferred: false,
            };
            parts
                .get_mut(&k)
                .expect("part")
                .cells
                .insert(cell.clone(), sc);
            if out.failed.is_none() {
                rows.entry(k).or_default().push((cell.clone(), out));
            }
        }
        drop(outs);

        // Data files, per partition (task k) and table.
        let registry = Registry::new(io.state.store().clone());
        let mut metas: BTreeMap<TableName, TableMeta> = BTreeMap::new();
        for (k, outs) in rows {
            let mut by_table: BTreeMap<TableName, (TableRows, String)> = BTreeMap::new();
            for (cell, out) in outs {
                let class = cell.split(':').next().unwrap_or("").to_string();
                for (name, t) in out.rows {
                    if t.rows.is_empty() {
                        continue;
                    }
                    let tn = layout::change_table(&s.script, &class, &name);
                    let e = by_table
                        .entry(tn)
                        .or_insert_with(|| (TableRows::default(), class.clone()));
                    if t.info.is_some() {
                        e.0.info = t.info;
                    }
                    e.0.rows.extend(t.rows);
                }
            }
            let mut written = Vec::new();
            for (tn, (mut t, class)) in by_table {
                if !metas.contains_key(&tn) {
                    self.prepare_table(&tn, &class, t.info.as_ref()).await?;
                }
                registry.stamp(&tn, &mut t.rows).await?;
                let meta = ensure_columns(io.lake, &tn, &mut t.rows)
                    .await
                    .map_err(|e| anyhow!("{tn}: {e}"))?;
                let spec_id = meta.spec_id();
                metas.insert(tn.clone(), meta);
                let f = io
                    .lake
                    .write_files(plan.seq, Writer::Task(k), &tn, spec_id, t.rows)
                    .await
                    .map_err(|e| anyhow!("write {tn}: {e}"))?;
                written.push(TableFiles {
                    table: tn,
                    files: f,
                });
            }
            parts.get_mut(&k).expect("part").files = written;
        }
        Ok((parts.into_values().collect(), deferred))
    }

    /// Creates the table if missing and brings its default spec and sort
    /// order to the configured ones (before any file of the batch is
    /// written for it).
    async fn prepare_table(
        &self,
        tn: &TableName,
        class: &str,
        info: Option<&cdcell_core::schema::TableInfo>,
    ) -> Result<TableMeta> {
        let (s, lake) = (self.s, self.io.lake);
        let part: PartitionCfg = s.partitions.for_table(&tn.name).clone();
        let spec = if tn.name == layout::KV_TABLE {
            TableSpec::kv(&s.script, class, part.clone())?
        } else {
            let info = info.with_context(|| format!("{tn}: rows without a table schema"))?;
            TableSpec::change(&s.script, class, info, part.clone())?
        };
        let meta = lake
            .ensure_table(&spec)
            .await
            .map_err(|e| anyhow!("{tn}: {e}"))?;
        let change = layout::spec_change(&meta.schema, &meta.spec, &meta.sort, &part, &spec.sort)?;
        if change.is_none() {
            return Ok(meta);
        }
        info!(table = %tn, "evolving the partition spec / sort order");
        lake.evolve_spec(tn, &part, &spec.sort)
            .await
            .map_err(|e| anyhow!("{tn}: {e}"))
    }

    /// The fenced commit of one batch, classified by the fence head
    /// (design §3.3).
    async fn commit(
        &mut self,
        plan: &RunPlan,
        parts: &[StagedPart],
        progress: &TableMeta,
        fence_expect: i64,
        fence_new: i64,
    ) -> Result<()> {
        let (s, io) = (self.s, self.io);
        let seq = plan.seq;
        let mut by_table: BTreeMap<TableName, Vec<StagedFile>> = BTreeMap::new();
        let mut prows: Vec<OutRow> = Vec::new();
        for p in parts {
            for t in &p.files {
                by_table
                    .entry(t.table.clone())
                    .or_default()
                    .extend(t.files.iter().cloned());
            }
            for (cell, c) in &p.cells {
                if let Some(to) = c.advanced_to() {
                    prows.push(layout::progress_row(
                        cell,
                        to,
                        c.captured_at_us,
                        plan.planned_at_us,
                        seq,
                    ));
                }
            }
        }
        let registry = Registry::new(io.state.store().clone());
        let mut tables = Vec::new();
        for (table, files) in by_table {
            let reg = registry.get(&table).await?;
            let mut properties = BTreeMap::new();
            if !reg.is_empty() {
                properties.insert(
                    layout::PROP_SCHEMAS.to_string(),
                    serde_json::to_string(&reg)?,
                );
            }
            tables.push(TableAppend {
                table,
                files,
                properties,
            });
        }
        let pfiles = io
            .lake
            .write_files(
                seq,
                Writer::Committer,
                &progress.table,
                progress.spec_id(),
                prows,
            )
            .await
            .map_err(|e| anyhow!("write progress: {e}"))?;
        if !pfiles.is_empty() {
            tables.push(TableAppend {
                table: progress.table.clone(),
                files: pfiles,
                properties: BTreeMap::new(),
            });
        }
        let c = BatchCommit {
            seq,
            fence: self.fence(),
            fence_expect,
            fence_new,
            owner: s.owner.clone(),
            tables,
        };
        let mut attempt = 0;
        loop {
            attempt += 1;
            let err: CommitErr = match io.lake.commit_batch(&c).await {
                Ok(()) => return Ok(()),
                Err(e) => e,
            };
            let head = io.lake.fence_head(&c.fence).await?;
            if head.snapshot_id == Some(fence_new) {
                info!(seq, %err, "commit reported an error but applied");
                return Ok(());
            }
            if head.snapshot_id != Some(fence_expect) {
                bail!("batch {seq}: another run took the fence ({head}); stopping: {err}");
            }
            if let CommitErr::Rejected(m) = &err {
                bail!("batch {seq} rejected, abandoned (the next run restages): {m}");
            }
            if attempt >= s.commit_attempts {
                bail!("batch {seq}: not committed after {attempt} attempts: {err}");
            }
            warn!(seq, attempt, %err, "commit not applied; resending");
            let jitter = (now_us() as u64 % 100) + 50 * (1 << attempt.min(6)) as u64;
            tokio::time::sleep(Duration::from_millis(jitter)).await;
            self.lease.renew().await?;
        }
    }

    /// Finishes a committed batch from its `commit.json` only: checkpoint
    /// (once per partition), pending set, superseded snapshots. Idempotent
    /// (seq-guarded CAS); `false` when it was already finished.
    async fn finish(&mut self, cj: &CommitJson) -> Result<bool> {
        let (s, io) = (self.s, self.io);
        let seq = cj.seq;
        let store = io.state.store();
        if store.get(&finished_key(seq)).await?.is_some() {
            return Ok(false);
        }
        for (&k, sha) in &cj.partitions {
            let body = io
                .state
                .staged(seq, k)
                .await?
                .with_context(|| format!("batch {seq}: p{k}.json is missing"))?;
            if &sha256_hex(&body) != sha {
                bail!("batch {seq}: p{k}.json does not match commit.json");
            }
            let part: StagedPart = decode(&format!("batch {seq} p{k}.json"), &body)?;
            let changes: BTreeMap<String, Option<CellCkpt>> = part
                .cells
                .iter()
                .filter(|(_, c)| c.ckpt_changed())
                .map(|(cell, c)| (cell.clone(), c.ckpt.clone()))
                .collect();
            if !changes.is_empty() {
                io.state.checkpoint(k, s.seg).update(seq, &changes).await?;
            }
            io.state
                .update_pending(k, seq, |m| {
                    for (cell, c) in &part.cells {
                        if c.pending.is_empty() {
                            m.remove(cell);
                        } else {
                            m.insert(cell.clone(), c.pending.clone());
                        }
                    }
                })
                .await?;
            for (cell, c) in &part.cells {
                if let Some(p) = c.snapshot_delete {
                    io.snapshots.delete(cell, p).await?;
                }
            }
        }
        store.put_new(&finished_key(seq), b"{}".to_vec()).await?;
        Ok(true)
    }
}

/// Sorted, one entry per object (the largest size seen).
fn norm(keys: &mut Vec<SizedObj>) {
    keys.sort();
    keys.dedup_by(|a, b| {
        let same = a.obj == b.obj;
        if same {
            b.size = b.size.max(a.size);
        }
        same
    });
}

/// The newest `__ts` of a cell's rows.
fn newest_ts(out: &CellOutcome) -> Option<i64> {
    out.rows
        .values()
        .flat_map(|t| t.rows.iter())
        .filter_map(|r| match r.get("__ts") {
            Some(OutValue::Ts(v)) => Some(*v),
            _ => None,
        })
        .max()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fence_ids_disjoint_and_positive() {
        let c = commit_fence_id(7);
        let t = take_fence_id(7, 3);
        assert!(c > 0 && t > 0);
        assert_ne!(c, t);
        assert_eq!(c, commit_fence_id(7));
        assert_ne!(take_fence_id(7, 3), take_fence_id(7, 4));
        assert_ne!(take_fence_id(7, 3), take_fence_id(8, 3));
        assert_eq!(c >> 61, 2);
        assert_eq!(t >> 61, 1);
    }
}
