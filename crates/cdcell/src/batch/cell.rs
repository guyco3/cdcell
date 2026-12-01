// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! The cell executor (design §2.1-2.3): one cell, one run. It drives the
//! pure planner ([`plan_cell`], [`prove`]) against the bucket and turns
//! the proven steps into change-log rows.
//!
//! The loop is the one `tests/plan_model.rs` (`Exec::run`) checks:
//!
//! ```text
//! for round in 0..MAX_ROUNDS:
//!   plan_cell(view)
//!   Idle | Park  → done (keys past the cursor stay pending)
//!   List(reqs)   → LIST them concurrently, record_batch as ONE round
//!   Fetch(plan)  → GET the steps (bodies up to the caps, headers of
//!                  marker candidates past them and of the probes)
//!                  THEN read own.json (strictly after every GET: the
//!                  proof rule, D5/D6)
//!                  prove → resync: replan once with resync
//!                        → Unproven with a new own epoch: replan with
//!                          own_hint
//!                  caps → Proven::truncate
//!                  restore the state (snapshot + replay, a rebuild, or
//!                  empty), apply the proven steps, emit rows
//!                  snapshot, checkpoint, pending → done
//! after MAX_ROUNDS: park Unproven, keys pending
//! ```
//!
//! Step semantics: `Apply` → [`Decoder::apply`] (the net change from the
//! previous step); `Opener` → the full image applied onto the state at the
//! last proven point (its exact diff; on a bootstrap the state is empty
//! and the rows are `r`); `Marker` → nothing; `Base::Rebuild` → the
//! objects folded into an image, emitting nothing; `Base::Resync` → the
//! opener diffed against the restored state at the cursor, or, when that
//! cannot be restored, its rows as updates plus deletes for the keys the
//! change log still holds ([`LiveKeys`]).
//!
//! Row kinds: a snapshot opener after the cursor is an ordinary `c`/`u`/`d`
//! net change ([`Kind::Streamed`]). A resync is [`Kind::Synthetic`]; emit
//! writes the same op codes for it today (it has no separate column), so
//! the mark is internal until emit grows one.
//!
//! I/O goes through narrow seams defined here ([`CellSource`],
//! [`SnapshotStore`], [`LiveKeys`]) so the executor does not depend on the
//! state-prefix layer; [`ObjectCellSource`] and [`ObjectSnapshots`] are the
//! object_store-backed implementations.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use anyhow::{anyhow, bail, Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::ObjectStore;
use tracing::{debug, warn};

use cdcell_core::btree::Pages;
use cdcell_core::ltx::{decode_file, Unit};
use cdcell_core::schema::{is_internal, TableInfo};
use cdcell_core::{Decoder, Op, RowChange};

use super::budget::Budget;
use super::obj::{Obj, Pos};
use super::plan::{
    pending, plan_cell, prove, start_after_key, Base, CellView, Decision, Fetched, GapMemo,
    ListReq, Listed, ParkReason, PlanSettings, Proven, StateAvail, Step, MAX_ROUNDS,
};
use crate::emit::{self, Kind};
use crate::iceberg_out::OutRow;
use crate::lake::{layout, Lake, TableName};

// ---- Inputs and outputs ----

/// A per-cell object with its size in bytes (from the notification or the
/// LIST), the unit of keys files and the pending set.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct SizedObj {
    pub obj: Obj,
    pub size: u64,
}

/// One cell's committed state (design §2.3), as the checkpoint keeps it.
/// Field for field the checkpoint entry of `batch/state.rs` (PR 3).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CellCkpt {
    /// The committed `(epoch, txid)`.
    pub cursor: Pos,
    /// The highest L0 end (or marker) at or below the cursor, in the
    /// cursor's epoch ([`CellView::last_l0`]).
    pub last_l0: Option<Pos>,
    pub gap: Option<GapMemo>,
    pub parked: Option<ParkReason>,
    /// The position of the cell snapshot, if one is kept.
    pub snapshot: Option<Pos>,
    /// celld objects to apply on top of the snapshot (or, without one, on
    /// top of the first, a full image) to reach the cursor.
    pub replay: Vec<Obj>,
}

impl CellCkpt {
    /// Whether the pages at the cursor can be restored without celld's
    /// chain (a snapshot, or a replay list from a full image).
    pub fn state(&self) -> StateAvail {
        if self.snapshot.is_some() || !self.replay.is_empty() {
            StateAvail::Present
        } else {
            StateAvail::Missing
        }
    }
}

/// One cell's work in this run.
#[derive(Clone, Copy, Debug)]
pub struct CellInput<'a> {
    pub cell: &'a str,
    /// `None` on first sight.
    pub ckpt: Option<&'a CellCkpt>,
    /// Keys from the broker and the pending set (any order, duplicates).
    pub notified: &'a [SizedObj],
    /// The run's planned time: every row's `__ingested_at` (deterministic
    /// reruns).
    pub planned_at_us: i64,
}

/// The I/O the executor uses.
#[derive(Clone, Copy)]
pub struct CellIo<'a> {
    pub source: &'a dyn CellSource,
    pub snapshots: &'a dyn SnapshotStore,
    pub lake: &'a dyn LiveKeys,
    pub budget: &'a Budget,
}

#[derive(Clone, Debug)]
pub struct CellSettings {
    pub plan: PlanSettings,
    /// The script name (change-log table namespace, for [`LiveKeys`]).
    pub script: String,
    /// `CDCELL_SNAPSHOT_EVERY`: snapshot once the replay list is longer.
    pub snapshot_every: usize,
    /// celld epoch GC is on (`CELLD_LTX_RETENTION_SECS > 0`): snapshot every
    /// changed cell, since the objects to rebuild it may be deleted.
    pub epoch_gc: bool,
    /// `CELLD_LTX_PAGED_MIN_MB` in bytes: a database at least this large
    /// (or one whose chain has a paged marker) is snapshotted every run
    /// that changes it.
    pub paged_min_bytes: u64,
    /// Bound on `plan_cell` calls per cell per run.
    pub max_rounds: u32,
    /// Concurrent GETs per cell.
    pub get_concurrency: usize,
}

impl Default for CellSettings {
    fn default() -> Self {
        CellSettings {
            plan: PlanSettings::default(),
            script: String::new(),
            snapshot_every: 8,
            epoch_gc: false,
            paged_min_bytes: 256 << 20,
            max_rounds: MAX_ROUNDS,
            get_concurrency: 8,
        }
    }
}

/// The rows of one change-log table: the SQLite table's schema (`None` for
/// `_cdcell_kv`) and the rows in step order.
#[derive(Clone, Debug, Default)]
pub struct TableRows {
    pub info: Option<TableInfo>,
    pub rows: Vec<OutRow>,
}

/// What the run did, for metrics and tests.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CellStats {
    /// `plan_cell` calls.
    pub rounds: u32,
    /// LIST rounds and requests.
    pub list_rounds: u32,
    pub lists: u32,
    /// Full GETs of celld objects (steps, rebuild, replay).
    pub gets: u32,
    /// Header-only GETs.
    pub head_gets: u32,
    pub own_reads: u32,
    pub snapshot_gets: u32,
    pub snapshot_puts: u32,
    /// Replans after `prove` (resync, Unproven with a new own epoch, lost
    /// state).
    pub replans: u32,
    pub steps: u32,
    pub dropped: u32,
    pub rows: u64,
    pub resync: bool,
    /// The resync had no restored state and used the change log's keys.
    pub resync_live_keys: bool,
    pub rebuilt: bool,
    /// The saved state was gone (snapshot or replay object 404): replanned
    /// as [`StateAvail::Missing`].
    pub state_lost: bool,
    /// A cap stopped the cell before its proven head.
    pub truncated: bool,
}

/// The result of one cell's run. On failure (`failed`), nothing is
/// emitted, the checkpoint entry is unchanged and every key past the
/// cursor is pending.
#[derive(Clone, Debug, Default)]
pub struct CellOutcome {
    /// SQLite table name (or `_cdcell_kv`) → rows.
    pub rows: BTreeMap<String, TableRows>,
    /// The new checkpoint entry; `None` while the cell has no cursor.
    pub ckpt: Option<CellCkpt>,
    /// Keys still owed: written to the pending set before the broker ack.
    pub pending: Vec<SizedObj>,
    /// A snapshot written at the new cursor (already durable).
    pub snapshot_put: Option<Pos>,
    /// A snapshot no longer referenced: delete it only after the new
    /// checkpoint is durable.
    pub snapshot_delete: Option<Pos>,
    pub parked: Option<ParkReason>,
    pub failed: Option<String>,
    pub stats: CellStats,
}

// ---- I/O seams ----

/// One LIST's result: the epochs of a delimiter listing, or a level's
/// objects (already filtered to the cell, sorted).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Listing {
    pub epochs: Vec<u64>,
    pub objs: Vec<SizedObj>,
}

/// The celld bucket, read-only, as the executor needs it.
#[async_trait]
pub trait CellSource: Send + Sync {
    /// One LIST ([`ListReq::EpochDirs`]: a delimiter listing of
    /// `cells/<cell>/ltx/`; a level: its objects, from TXID 0 or after
    /// [`start_after_key`]).
    async fn list(&self, cell: &str, req: &ListReq) -> Result<Listing>;
    /// The whole object; `None` if it does not exist.
    async fn get(&self, cell: &str, obj: &Obj) -> Result<Option<Bytes>>;
    /// At least the first [`HEADER_LEN`] bytes (a ranged GET); `None` if it
    /// does not exist.
    async fn get_head(&self, cell: &str, obj: &Obj) -> Result<Option<Bytes>>;
    /// `cells/<cell>/own.json`'s epoch; `None` if missing or unparseable.
    async fn own_epoch(&self, cell: &str) -> Result<Option<u64>>;
}

/// Cell snapshots (`<state>/snapshots/…`): full database images at a
/// cursor, immutable.
#[async_trait]
pub trait SnapshotStore: Send + Sync {
    async fn get(&self, cell: &str, at: Pos) -> Result<Option<Vec<u8>>>;
    async fn put(&self, cell: &str, at: Pos, image: &[u8]) -> Result<()>;
    async fn delete(&self, cell: &str, at: Pos) -> Result<()>;
}

/// The change log's live keys of a cell (a resync without restored state).
#[async_trait]
pub trait LiveKeys: Send + Sync {
    async fn live_keys(&self, table: &TableName, cell: &str) -> Result<BTreeSet<String>>;
}

#[async_trait]
impl<L: Lake + ?Sized> LiveKeys for L {
    async fn live_keys(&self, table: &TableName, cell: &str) -> Result<BTreeSet<String>> {
        Lake::live_keys(self, table, cell)
            .await
            .map_err(|e| anyhow!("live_keys {}: {e}", table.name))
    }
}

/// LTX header length.
pub const HEADER_LEN: usize = 100;

/// The fields of an LTX header the proof needs (big-endian, celld-ltx
/// `Header::parse`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Head {
    min: u64,
    max: u64,
    wal_size: i64,
}

fn parse_head(b: &[u8]) -> Result<Head> {
    let h = celld_ltx::ltx::Header::parse(b).map_err(|e| anyhow!("ltx header: {e}"))?;
    Ok(Head {
        min: h.min_txid.0,
        max: h.max_txid.0,
        wal_size: h.wal_size,
    })
}

/// [`CellSource`] over an object store holding celld's bucket.
#[derive(Clone)]
pub struct ObjectCellSource {
    store: Arc<dyn ObjectStore>,
    prefix: String,
}

impl ObjectCellSource {
    /// `prefix`: the fleet key prefix (`""` for none), ending in `/`.
    pub fn new(store: Arc<dyn ObjectStore>, prefix: &str) -> ObjectCellSource {
        ObjectCellSource {
            store,
            prefix: prefix.to_string(),
        }
    }

    fn path(&self, key: &str) -> Path {
        Path::from(format!("{}{}", self.prefix, key))
    }

    fn strip<'k>(&self, key: &'k str) -> &'k str {
        key.strip_prefix(self.prefix.as_str()).unwrap_or(key)
    }

    async fn get_opt(
        &self,
        key: &str,
        range: Option<std::ops::Range<u64>>,
    ) -> Result<Option<Bytes>> {
        let p = self.path(key);
        let r = match range {
            Some(r) => self.store.get_range(&p, r).await,
            None => match self.store.get(&p).await {
                Ok(g) => g.bytes().await,
                Err(e) => Err(e),
            },
        };
        match r {
            Ok(b) => Ok(Some(b)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e).with_context(|| format!("GET {key}")),
        }
    }
}

#[async_trait]
impl CellSource for ObjectCellSource {
    async fn list(&self, cell: &str, req: &ListReq) -> Result<Listing> {
        crate::metrics::inc(&crate::metrics::M.s3_list);
        match *req {
            ListReq::EpochDirs => {
                let p = self.path(&format!("cells/{cell}/ltx/"));
                let r = self
                    .store
                    .list_with_delimiter(Some(&p))
                    .await
                    .with_context(|| format!("LIST cells/{cell}/ltx/"))?;
                let mut epochs: Vec<u64> = r
                    .common_prefixes
                    .iter()
                    .filter_map(|d| d.filename())
                    .filter_map(parse_epoch_dir)
                    .collect();
                epochs.sort();
                epochs.dedup();
                Ok(Listing {
                    epochs,
                    objs: Vec::new(),
                })
            }
            ListReq::Level {
                epoch,
                level,
                start_after,
            } => {
                let dir = format!("cells/{cell}/ltx/e{epoch}/{level:04x}/");
                let p = self.path(&dir);
                let metas: Vec<object_store::ObjectMeta> = match start_after {
                    None => self.store.list(Some(&p)).try_collect().await,
                    Some(s) => {
                        let off = self.path(&start_after_key(cell, epoch, s));
                        self.store
                            .list_with_offset(Some(&p), &off)
                            .try_collect()
                            .await
                    }
                }
                .with_context(|| format!("LIST {dir}"))?;
                let mut objs: Vec<SizedObj> = metas
                    .iter()
                    .filter_map(|m| {
                        let (c, obj) = Obj::from_key(self.strip(m.location.as_ref()))?;
                        (c == cell && obj.epoch == epoch && obj.level == level)
                            .then_some(SizedObj { obj, size: m.size })
                    })
                    .filter(|so| start_after.is_none_or(|s| so.obj.min > s))
                    .collect();
                objs.sort();
                objs.dedup();
                Ok(Listing {
                    epochs: Vec::new(),
                    objs,
                })
            }
        }
    }

    async fn get(&self, cell: &str, obj: &Obj) -> Result<Option<Bytes>> {
        crate::metrics::inc(&crate::metrics::M.s3_get);
        self.get_opt(&obj.key(cell), None).await
    }

    async fn get_head(&self, cell: &str, obj: &Obj) -> Result<Option<Bytes>> {
        crate::metrics::inc(&crate::metrics::M.s3_get);
        self.get_opt(&obj.key(cell), Some(0..HEADER_LEN as u64))
            .await
    }

    async fn own_epoch(&self, cell: &str) -> Result<Option<u64>> {
        crate::metrics::inc(&crate::metrics::M.s3_get);
        let b = self
            .get_opt(&format!("cells/{cell}/own.json"), None)
            .await?;
        Ok(b.and_then(|b| parse_own(&b)))
    }
}

/// `own.json`'s epoch; `None` if unparseable.
pub fn parse_own(b: &[u8]) -> Option<u64> {
    serde_json::from_slice::<serde_json::Value>(b)
        .ok()?
        .get("epoch")?
        .as_u64()
}

/// `e<epoch>` as celld spells it (unpadded decimal).
fn parse_epoch_dir(name: &str) -> Option<u64> {
    let d = name.strip_prefix('e')?;
    let e: u64 = d.parse().ok()?;
    (e.to_string() == d).then_some(e)
}

/// The snapshot key of a cell at a position: under `snapshots/`, never
/// under `cells/`, with the cell id percent-encoded so ids never nest.
/// (PR 3's `state::snapshot::snapshot_key` stores zstd as `.zst`; this
/// seam stores the raw image.)
pub fn snapshot_key(cell: &str, at: Pos) -> String {
    const CELL: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'_')
        .remove(b'.');
    format!(
        "snapshots/{}/{:020}-{:020}.img",
        percent_encoding::utf8_percent_encode(cell, CELL),
        at.epoch,
        at.txid
    )
}

/// [`SnapshotStore`] over an object store (the state prefix).
#[derive(Clone)]
pub struct ObjectSnapshots {
    store: Arc<dyn ObjectStore>,
    prefix: String,
}

impl ObjectSnapshots {
    pub fn new(store: Arc<dyn ObjectStore>, prefix: &str) -> ObjectSnapshots {
        ObjectSnapshots {
            store,
            prefix: prefix.to_string(),
        }
    }

    fn path(&self, cell: &str, at: Pos) -> Path {
        Path::from(format!("{}{}", self.prefix, snapshot_key(cell, at)))
    }
}

#[async_trait]
impl SnapshotStore for ObjectSnapshots {
    async fn get(&self, cell: &str, at: Pos) -> Result<Option<Vec<u8>>> {
        match self.store.get(&self.path(cell, at)).await {
            Ok(g) => Ok(Some(g.bytes().await?.to_vec())),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    async fn put(&self, cell: &str, at: Pos, image: &[u8]) -> Result<()> {
        self.store
            .put(&self.path(cell, at), image.to_vec().into())
            .await?;
        Ok(())
    }

    async fn delete(&self, cell: &str, at: Pos) -> Result<()> {
        match self.store.delete(&self.path(cell, at)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(e) => Err(e.into()),
        }
    }
}

// ---- The executor ----

/// A fetch that could not complete: the object is gone, or an error.
enum Miss {
    Gone(Obj),
    Err(anyhow::Error),
}

impl From<anyhow::Error> for Miss {
    fn from(e: anyhow::Error) -> Self {
        Miss::Err(e)
    }
}

/// Where the state before the first step comes from.
enum Start {
    /// The checkpoint's (snapshot + replay) or a rebuild.
    State(Decoder),
    /// Empty (bootstrap).
    Empty,
    /// A resync without restorable state: the change log's keys.
    LiveKeys,
}

struct Run<'a> {
    input: &'a CellInput<'a>,
    io: &'a CellIo<'a>,
    s: &'a CellSettings,
    out: CellOutcome,
    sizes: BTreeMap<Obj, u64>,
    /// Objects found gone this run: never pended again.
    gone: BTreeSet<Obj>,
}

/// Processes one cell for one run (see the module doc).
pub async fn process_cell(input: &CellInput<'_>, io: &CellIo<'_>, s: &CellSettings) -> CellOutcome {
    let mut sizes = BTreeMap::new();
    for n in input.notified {
        sizes.insert(n.obj, n.size);
    }
    let mut run = Run {
        input,
        io,
        s,
        out: CellOutcome {
            ckpt: input.ckpt.cloned(),
            parked: input.ckpt.and_then(|c| c.parked),
            ..CellOutcome::default()
        },
        sizes,
        gone: BTreeSet::new(),
    };
    match run.go().await {
        Ok(()) => run.out,
        Err(e) => {
            warn!(cell = input.cell, error = %e, "cell failed; its keys stay pending");
            run.fail(e.to_string())
        }
    }
}

impl Run<'_> {
    fn cell(&self) -> &str {
        self.input.cell
    }

    fn cursor(&self) -> Option<Pos> {
        self.input.ckpt.map(|c| c.cursor)
    }

    fn notified(&self) -> Vec<Obj> {
        self.input.notified.iter().map(|n| n.obj).collect()
    }

    fn size(&self, o: &Obj) -> u64 {
        self.io.budget.caps.size(o, &self.sizes)
    }

    /// The pending set for `got` (with sizes), without keys found gone.
    fn pending_for(&self, got: &Proven) -> Vec<SizedObj> {
        pending(&self.notified(), got)
            .into_iter()
            .filter(|o| !self.gone.contains(o))
            .map(|obj| SizedObj {
                obj,
                size: self.sizes.get(&obj).copied().unwrap_or(0),
            })
            .collect()
    }

    /// Every key past the cursor stays pending.
    fn pending_all(&self) -> Vec<SizedObj> {
        self.pending_for(&Proven {
            head: self.cursor(),
            ..Proven::default()
        })
    }

    fn fail(mut self, why: String) -> CellOutcome {
        self.out.rows.clear();
        self.out.ckpt = self.input.ckpt.cloned();
        self.out.parked = self.input.ckpt.and_then(|c| c.parked);
        self.out.snapshot_put = None;
        self.out.snapshot_delete = None;
        self.out.pending = self.pending_all();
        self.out.failed = Some(why);
        self.out
    }

    fn park(&mut self, r: ParkReason) {
        debug!(cell = self.cell(), reason = ?r, "parked");
        if let Some(c) = self.out.ckpt.as_mut() {
            c.parked = Some(r);
        }
        self.out.parked = Some(r);
        self.out.pending = self.pending_all();
    }

    async fn go(&mut self) -> Result<()> {
        let notified = self.notified();
        let ckpt = self.input.ckpt.cloned().unwrap_or_default();
        let mut listed = Listed::default();
        let mut own_hint: Option<u64> = None;
        let mut parked = self.input.ckpt.and_then(|c| c.parked);
        let mut resync = false;
        let mut state = ckpt.state();
        // Plan objects the last proof dropped into an opener: they need no
        // body, so they do not count against the caps.
        let mut skip: BTreeSet<Obj> = BTreeSet::new();
        for round in 0..self.s.max_rounds {
            self.out.stats.rounds = round + 1;
            let view = CellView {
                cursor: self.cursor(),
                state,
                notified: &notified,
                listed: &listed,
                gap: ckpt.gap,
                parked,
                last_l0: ckpt.last_l0,
                own_hint,
                resync,
            };
            let plan = match plan_cell(&view, &self.s.plan) {
                Decision::Idle => {
                    self.out.pending = self.pending_all();
                    return Ok(());
                }
                Decision::Park(r) => {
                    self.park(r);
                    return Ok(());
                }
                Decision::List(reqs) => {
                    self.list(&mut listed, &reqs).await?;
                    continue;
                }
                Decision::Fetch(plan) => plan,
            };

            // ---- GETs, then own.json ----
            let steps: Vec<Obj> = plan.steps.iter().map(Step::obj).collect();
            let need: Vec<Obj> = steps
                .iter()
                .filter(|o| !skip.contains(o))
                .copied()
                .collect();
            let k = self.io.budget.caps.prefix(&need, &self.sizes);
            let bodies_for: BTreeSet<Obj> = need[..k].iter().copied().collect();
            let mut want: u64 = bodies_for.iter().map(|o| self.size(o)).sum();
            if let Base::Rebuild(objs) = &plan.base {
                want += objs.iter().map(|o| self.size(o)).sum::<u64>();
            }
            let _held = self.io.budget.acquire(want).await;
            let (bodies, fetched) = match self.fetch(&steps, &bodies_for, &plan.probes).await {
                Ok(x) => x,
                Err(Miss::Gone(o)) => return Err(self.gone_err(o)),
                Err(Miss::Err(e)) => return Err(e),
            };
            // Strictly after every GET above has completed (D5, D6).
            self.out.stats.own_reads += 1;
            let own = self.io.source.own_epoch(self.cell()).await?;
            let got = prove(&plan, &fetched, &listed, own, &self.s.plan);

            if got.resync {
                self.out.stats.resync = true;
                if resync {
                    // The model never sees this; park rather than loop.
                    warn!(cell = self.cell(), "resync twice in one run");
                    self.park(ParkReason::Unproven);
                    return Ok(());
                }
                resync = true;
                self.out.stats.replans += 1;
                continue;
            }
            if got.parked == Some(ParkReason::Unproven) && own.is_some() && own_hint != own {
                own_hint = own;
                parked = got.parked;
                self.out.stats.replans += 1;
                continue;
            }

            // ---- Caps: only steps whose bodies are here ----
            let n = got
                .steps
                .iter()
                .take_while(|st| bodies.contains_key(&st.obj()))
                .count();
            if n < got.steps.len()
                && skip.is_empty()
                && got.dropped.iter().any(|o| bodies_for.contains(o))
            {
                // The caps were spent on objects the proof dropped: fetch
                // again without them (a fresh proof, own.json after the
                // GETs again).
                skip = got.dropped.iter().copied().collect();
                self.out.stats.replans += 1;
                continue;
            }
            let got = if n < got.steps.len() {
                self.out.stats.truncated = true;
                got.truncate(&plan, n, &self.s.plan)
            } else {
                got
            };

            // ---- Restore the state at the cursor ----
            let applies = !got.steps.is_empty();
            let start = match &plan.base {
                Base::Cursor if applies => match self.restore(&ckpt).await? {
                    Some(d) => Start::State(d),
                    None => {
                        if state == StateAvail::Missing {
                            bail!("state lost after a rebuild");
                        }
                        // Snapshot or replay object 404: replan this run.
                        self.out.stats.state_lost = true;
                        self.out.stats.replans += 1;
                        state = StateAvail::Missing;
                        continue;
                    }
                },
                Base::Cursor => Start::Empty,
                Base::Rebuild(objs) => {
                    let d = match self.rebuild(objs).await {
                        Ok(d) => d,
                        Err(Miss::Gone(o)) => return Err(self.gone_err(o)),
                        Err(Miss::Err(e)) => return Err(e),
                    };
                    self.out.stats.rebuilt = true;
                    Start::State(d)
                }
                Base::Bootstrap => Start::Empty,
                Base::Resync if applies => match self.input.ckpt {
                    Some(c) if c.state() == StateAvail::Present => match self.restore(c).await? {
                        Some(d) => Start::State(d),
                        None => Start::LiveKeys,
                    },
                    _ => Start::LiveKeys,
                },
                Base::Resync => Start::Empty,
            };
            self.apply(&plan, got, start, bodies, &ckpt).await?;
            return Ok(());
        }
        // The round bound: keys pending, replan next run.
        warn!(
            cell = self.cell(),
            rounds = self.s.max_rounds,
            "round bound reached"
        );
        self.park(ParkReason::Unproven);
        Ok(())
    }

    fn gone_err(&mut self, o: Obj) -> anyhow::Error {
        self.gone.insert(o);
        anyhow!("{} is gone (404)", o.key(self.input.cell))
    }

    /// Runs one LIST decision: its requests concurrently, recorded as one
    /// round.
    async fn list(&mut self, listed: &mut Listed, reqs: &[ListReq]) -> Result<()> {
        self.out.stats.list_rounds += 1;
        self.out.stats.lists += reqs.len() as u32;
        let cell = self.input.cell;
        let src = self.io.source;
        let results: Vec<Listing> =
            futures::future::try_join_all(reqs.iter().map(|r| src.list(cell, r))).await?;
        for l in &results {
            for so in &l.objs {
                self.sizes.insert(so.obj, so.size);
            }
        }
        let objs: Vec<Vec<Obj>> = results
            .iter()
            .map(|l| l.objs.iter().map(|so| so.obj).collect())
            .collect();
        listed.record_batch(
            reqs.iter()
                .zip(&results)
                .zip(&objs)
                .map(|((r, l), o)| (r, l.epochs.as_slice(), o.as_slice())),
        );
        Ok(())
    }

    /// GETs `bodies_for` in full and probes the rest (header only, and only
    /// marker candidates); every GET has completed when this returns.
    async fn fetch(
        &mut self,
        steps: &[Obj],
        bodies_for: &BTreeSet<Obj>,
        probes: &[Obj],
    ) -> std::result::Result<(HashMap<Obj, Unit>, Vec<Fetched>), Miss> {
        enum Got {
            Body(Unit),
            Probe(bool),
        }
        /// What one GET gave, with its full and header GET counts.
        type One = std::result::Result<(Got, u32, u32), Miss>;
        let mut todo: Vec<(Obj, bool)> =
            steps.iter().map(|o| (*o, bodies_for.contains(o))).collect();
        todo.extend(probes.iter().map(|o| (*o, false)));
        let cell = self.input.cell;
        let src = self.io.source;
        let results: Vec<(Obj, One)> = futures::stream::iter(todo)
            .map(|(o, body)| async move {
                let r: One = async {
                    if body {
                        let u = get_unit(src, cell, &o).await?;
                        return Ok((Got::Body(u), 1, 0));
                    }
                    let (m, gets, heads) = probe(src, cell, &o).await?;
                    Ok((Got::Probe(m), gets, heads))
                }
                .await;
                (o, r)
            })
            .buffered(self.s.get_concurrency.max(1))
            .collect()
            .await;
        let mut bodies = HashMap::new();
        let mut fetched = Vec::new();
        for (o, r) in results {
            let (g, gets, heads) = r?;
            self.out.stats.gets += gets;
            self.out.stats.head_gets += heads;
            match g {
                Got::Body(u) => {
                    fetched.push(Fetched::from_unit(o, &u));
                    bodies.insert(o, u);
                }
                Got::Probe(m) => fetched.push(Fetched {
                    obj: o,
                    is_marker: m,
                }),
            }
        }
        Ok((bodies, fetched))
    }

    /// The state at the cursor from the checkpoint: the snapshot plus the
    /// replay objects; `None` when one of them is gone.
    async fn restore(&mut self, c: &CellCkpt) -> Result<Option<Decoder>> {
        let base = match c.snapshot {
            Some(at) => {
                self.out.stats.snapshot_gets += 1;
                match self.io.snapshots.get(self.cell(), at).await? {
                    Some(img) => Some(Pages::from_image(&img).context("snapshot image")?),
                    None => {
                        warn!(cell = self.cell(), ?at, "snapshot gone");
                        return Ok(None);
                    }
                }
            }
            None if c.replay.is_empty() => return Ok(None),
            None => None,
        };
        let mut units = Vec::with_capacity(c.replay.len());
        for o in &c.replay {
            self.out.stats.gets += 1;
            match get_unit(self.io.source, self.input.cell, o).await {
                Ok(u) => units.push(u),
                Err(Miss::Gone(o)) => {
                    warn!(cell = self.cell(), ?o, "replay object gone");
                    return Ok(None);
                }
                Err(Miss::Err(e)) => return Err(e),
            }
        }
        let img = fold_image(base, &units)?;
        Ok(Some(Decoder::from_image(&img)?))
    }

    async fn rebuild(&mut self, objs: &[Obj]) -> std::result::Result<Decoder, Miss> {
        let mut units = Vec::with_capacity(objs.len());
        for o in objs {
            self.out.stats.gets += 1;
            units.push(get_unit(self.io.source, self.input.cell, o).await?);
        }
        let img = fold_image(None, &units)?;
        Ok(Decoder::from_image(&img).map_err(anyhow::Error::from)?)
    }

    /// Applies the proven steps, emits their rows, and sets the new
    /// checkpoint entry, snapshot and pending set.
    async fn apply(
        &mut self,
        plan: &super::plan::Plan,
        mut got: Proven,
        start: Start,
        mut bodies: HashMap<Obj, Unit>,
        ckpt: &CellCkpt,
    ) -> Result<()> {
        let cell = self.input.cell;
        let rebuilt = matches!(plan.base, Base::Rebuild(_));
        let (mut snapshot, mut replay) = match &plan.base {
            Base::Rebuild(objs) => (None, objs.clone()),
            Base::Cursor => (ckpt.snapshot, ckpt.replay.clone()),
            Base::Bootstrap | Base::Resync => (None, Vec::new()),
        };
        let (mut dec, mut live) = match start {
            Start::State(d) => (Some(d), false),
            Start::Empty => (None, false),
            Start::LiveKeys => (None, true),
        };
        let mut paged = false;
        let mut applied = 0usize;
        let total = got.steps.len();
        for (i, st) in got.steps.clone().iter().enumerate() {
            let o = st.obj();
            if let Step::Marker(_) = st {
                // Moves the position into the paged epoch; no pages.
                paged = true;
                applied += 1;
                continue;
            }
            let unit = bodies
                .remove(&o)
                .ok_or_else(|| anyhow!("no body for proven step {o:?}"))?;
            let first = i == 0;
            let kind = match (&plan.base, st, first) {
                (Base::Bootstrap, Step::Opener(_), true) => Kind::Bootstrap,
                (Base::Resync, Step::Opener(_), true) => Kind::Synthetic,
                (Base::Bootstrap | Base::Resync, _, true) => {
                    bail!("{:?} plan does not start with an opener", plan.base)
                }
                _ => Kind::Streamed,
            };
            let ctx = emit::Ctx {
                cell,
                epoch: o.epoch,
                txid: o.max,
                capture_ms: unit.timestamp_ms,
                now_us: self.input.planned_at_us,
                kind,
            };
            if matches!(st, Step::Opener(_)) {
                snapshot = None;
                replay.clear();
            }
            replay.push(o);
            if live {
                // A resync without restored state: the image's rows, and
                // deletes for keys the change log still holds.
                live = false;
                let d = Decoder::from_image(&image_of(&unit))?;
                self.resync_rows(&ctx, &d).await?;
                self.out.stats.resync_live_keys = true;
                dec = Some(d);
            } else {
                let d = dec.get_or_insert_with(Decoder::new);
                let changes = d.apply(unit.pages, unit.commit)?;
                let n = emit_changes(&mut self.out.rows, d, &ctx, changes.rows);
                self.out.stats.rows += n as u64;
            }
            applied += 1;
            if self.out.stats.rows >= self.io.budget.caps.max_rows as u64 && i + 1 < total {
                self.out.stats.truncated = true;
                got = got.truncate(plan, i + 1, &self.s.plan);
                break;
            }
        }
        debug_assert_eq!(applied, got.steps.len());
        self.out.stats.steps = got.steps.len() as u32;
        self.out.stats.dropped = got.dropped.len() as u32;

        let Some(head) = got.head else {
            // First sight and nothing proven: no cursor yet.
            self.out.ckpt = None;
            self.out.parked = got.parked;
            self.out.pending = self.pending_for(&got);
            return Ok(());
        };
        // ---- Snapshot ----
        let changed = applied > 0 || rebuilt;
        let mut snapshot_put = None;
        if let (Some(d), true) = (&dec, changed) {
            let p = d.pages();
            let bytes = p.page_size as u64 * p.commit as u64;
            paged |= bytes >= self.s.paged_min_bytes;
            if replay.len() > self.s.snapshot_every || self.s.epoch_gc || paged {
                let img = p.to_image();
                self.out.stats.snapshot_puts += 1;
                match self.io.snapshots.put(cell, head, &img).await {
                    Ok(()) => {
                        snapshot = Some(head);
                        replay.clear();
                        snapshot_put = Some(head);
                    }
                    Err(e) => warn!(cell, error = %e, "snapshot PUT failed; keeping the replay"),
                }
            }
        }
        let old = self.input.ckpt.and_then(|c| c.snapshot);
        self.out.snapshot_put = snapshot_put;
        self.out.snapshot_delete = old.filter(|o| Some(*o) != snapshot);
        self.out.ckpt = Some(CellCkpt {
            cursor: head,
            last_l0: got.last_l0,
            gap: got.gap,
            parked: got.parked,
            snapshot,
            replay,
        });
        self.out.parked = got.parked;
        self.out.pending = self.pending_for(&got);
        Ok(())
    }

    /// A resync from a full image without the state at the cursor: every
    /// row of the image as an update, plus a delete for each key live in
    /// the cell's change log but absent from the image (design §6). Tables
    /// the image no longer has are not visited (the change log cannot be
    /// enumerated per cell through this seam).
    async fn resync_rows(&mut self, ctx: &emit::Ctx<'_>, dec: &Decoder) -> Result<()> {
        let cell = self.input.cell;
        let class = cell.split(':').next().unwrap_or("");
        let infos: Vec<TableInfo> = dec
            .tables()
            .filter(|t| t.name == "_cf_KV" || !is_internal(&t.name))
            .cloned()
            .collect();
        for info in &infos {
            let kv = info.name == "_cf_KV";
            let changes: Vec<RowChange> = dec
                .rows(&info.name)?
                .into_values()
                .map(|(key, row)| RowChange {
                    table: info.name.clone(),
                    op: Op::Update,
                    key,
                    before: None,
                    after: Some(row),
                })
                .collect();
            let emitted = if kv {
                emit::kv_rows(ctx, &changes)
            } else {
                emit::rows(ctx, &|t| dec.table_info(t).cloned(), &changes)
            };
            let image_keys: BTreeSet<String> = emitted
                .iter()
                .filter_map(|(_, r)| match r.get("__key") {
                    Some(crate::iceberg_out::OutValue::Str(s)) => Some(s.clone()),
                    _ => None,
                })
                .collect();
            let (table, fp) = if kv {
                (emit::KV_TABLE.to_string(), "kv-v1".to_string())
            } else {
                (info.name.clone(), emit::fingerprint(info))
            };
            let name = layout::change_table(&self.s.script, class, &table);
            let live = self.io.lake.live_keys(&name, cell).await?;
            let entry = self.out.rows.entry(table.clone()).or_default();
            if !kv {
                entry.info = Some(info.clone());
            }
            for k in crate::resync::owed_deletes(&live, &image_keys) {
                let cols = if kv {
                    crate::resync::key_values(&k)
                        .into_iter()
                        .last()
                        .flatten()
                        .map(|v| vec![("k".to_string(), v)])
                        .unwrap_or_default()
                } else {
                    crate::resync::key_columns(info, &k)
                };
                entry.rows.push(emit::delete_row(ctx, &k, &fp, cols));
                self.out.stats.rows += 1;
            }
            self.out.stats.rows += emitted.len() as u64;
            entry.rows.extend(emitted.into_iter().map(|(_, r)| r));
        }
        Ok(())
    }
}

/// GETs and decodes one object; its header must match its key.
async fn get_unit(src: &dyn CellSource, cell: &str, o: &Obj) -> std::result::Result<Unit, Miss> {
    let b = src.get(cell, o).await?.ok_or(Miss::Gone(*o))?;
    let u = decode_file(&b).with_context(|| format!("decode {}", o.key(cell)))?;
    if u.min_txid != o.min || u.max_txid != o.max {
        return Err(Miss::Err(anyhow!(
            "{} holds TXIDs {}-{}",
            o.key(cell),
            u.min_txid,
            u.max_txid
        )));
    }
    Ok(u)
}

/// Whether `o` is a paged marker, reading as little as possible: only a
/// single-TXID L0 above 1 can be one; its header decides unless it has
/// `wal_size == 0`, in which case the (tiny) object is read whole to count
/// its pages. Returns (is_marker, full GETs, header GETs).
async fn probe(
    src: &dyn CellSource,
    cell: &str,
    o: &Obj,
) -> std::result::Result<(bool, u32, u32), Miss> {
    if !(o.level == 0 && o.min == o.max && o.min > 1) {
        // Cannot be a marker; never applied this run (past the caps).
        return Ok((false, 0, 0));
    }
    let b = src.get_head(cell, o).await?.ok_or(Miss::Gone(*o))?;
    let h = parse_head(&b)?;
    if h.min != o.min || h.max != o.max {
        return Err(Miss::Err(anyhow!(
            "{} holds TXIDs {}-{}",
            o.key(cell),
            h.min,
            h.max
        )));
    }
    if h.wal_size != 0 {
        return Ok((false, 0, 1));
    }
    let u = get_unit(src, cell, o).await?;
    Ok((Fetched::from_unit(*o, &u).is_marker, 1, 1))
}

/// The pages of `units` applied in order onto `base` (or onto the first
/// unit, which must then be a full image), as a database image.
fn fold_image(base: Option<Pages>, units: &[Unit]) -> Result<Vec<u8>> {
    let mut p = match base {
        Some(p) => p,
        None => {
            let first = units.first().ok_or_else(|| anyhow!("nothing to fold"))?;
            if first.min_txid != 1 {
                bail!("fold does not start at a full image ({})", first.min_txid);
            }
            Pages {
                page_size: first.page_size as usize,
                ..Pages::default()
            }
        }
    };
    for u in units {
        for (n, d) in &u.pages {
            p.pages.insert(*n, d.clone());
        }
        p.commit = u.commit;
    }
    let commit = p.commit;
    p.pages.retain(|n, _| *n <= commit);
    Ok(p.to_image())
}

/// A unit's pages (up to its commit) as a database image.
fn image_of(u: &Unit) -> Vec<u8> {
    let mut p = Pages {
        page_size: u.page_size as usize,
        commit: u.commit,
        ..Pages::default()
    };
    for (n, d) in &u.pages {
        if *n <= u.commit {
            p.pages.insert(*n, d.clone());
        }
    }
    p.to_image()
}

/// Change-log rows for one step's changes (internal tables skipped,
/// `_cf_KV` → `_cdcell_kv`); returns how many.
fn emit_changes(
    out: &mut BTreeMap<String, TableRows>,
    dec: &Decoder,
    ctx: &emit::Ctx<'_>,
    changes: Vec<RowChange>,
) -> usize {
    let (kv, plain): (Vec<_>, Vec<_>) = changes
        .into_iter()
        .filter(|c| !is_internal(&c.table))
        .partition(|c| c.table == "_cf_KV");
    let mut rows = emit::rows(ctx, &|t| dec.table_info(t).cloned(), &plain);
    rows.extend(emit::kv_rows(ctx, &kv));
    let n = rows.len();
    for (table, row) in rows {
        let e = out.entry(table.clone()).or_default();
        if table != emit::KV_TABLE {
            if let Some(i) = dec.table_info(&table) {
                e.info = Some(i.clone());
            }
        }
        e.rows.push(row);
    }
    n
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn epoch_dirs_parse_only_celld_spelling() {
        assert_eq!(parse_epoch_dir("e12"), Some(12));
        assert_eq!(parse_epoch_dir("e0"), Some(0));
        assert_eq!(parse_epoch_dir("e012"), None);
        assert_eq!(parse_epoch_dir("e+1"), None);
        assert_eq!(parse_epoch_dir("x1"), None);
    }

    #[test]
    fn own_json_epoch() {
        assert_eq!(parse_own(br#"{"node":"n1","epoch":7}"#), Some(7));
        assert_eq!(parse_own(br#"{"node":"n1"}"#), None);
        assert_eq!(parse_own(b"garbage"), None);
    }

    #[test]
    fn snapshot_key_is_urlencoded_non_nesting() {
        let k = snapshot_key("Shop:a/b", Pos { epoch: 2, txid: 17 });
        assert_eq!(
            k,
            "snapshots/Shop%3Aa%2Fb/00000000000000000002-00000000000000000017.img"
        );
        assert!(!k.starts_with("cells/"));
    }

    #[test]
    fn ckpt_state_needs_a_snapshot_or_replay() {
        let mut c = CellCkpt::default();
        assert_eq!(c.state(), StateAvail::Missing);
        c.replay.push(Obj {
            epoch: 1,
            level: 0,
            min: 1,
            max: 1,
        });
        assert_eq!(c.state(), StateAvail::Present);
        c.replay.clear();
        c.snapshot = Some(Pos { epoch: 1, txid: 1 });
        assert_eq!(c.state(), StateAvail::Present);
    }
}
