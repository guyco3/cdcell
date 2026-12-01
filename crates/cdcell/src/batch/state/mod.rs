// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! cdcell's own state under `CDCELL_STATE_URL` (design §3, "State prefix"):
//!
//! ```text
//! _cdcell/layout.json                          create-only {version, p}
//! _cdcell/lease.json                           CAS {owner, epoch, expires_ms}
//! _cdcell/batches/<seq:020>.json               run plan, create-only
//! _cdcell/batches/<seq:020>/p<k>.keys.json     keys + frozen cursors, create-only
//! _cdcell/batches/<seq:020>/p<k>.keys.merged   marker: merged into a later seq
//! _cdcell/batches/<seq:020>/p<k>.json          staged result, create-only
//! _cdcell/batches/<seq:020>/commit.json        create-only
//! _cdcell/p<k>/checkpoint.json                 checkpoint manifest, CAS (ckpt.rs)
//! _cdcell/p<k>/ckpt/<lo>-<seq>-<hash>.zst      checkpoint segments, create-only
//! _cdcell/p<k>/pending.json                    CAS {seq, cells}
//! snapshots/<urlenc(cell)>/<epoch:020>-<txid:020>.zst   (snapshot.rs)
//! ```
//!
//! Every JSON document carries `"version"`; a reader rejects any version
//! it does not know, so an older cdcell never misreads a newer layout.
//! CAS writes carry the batch `seq` and are never applied over a document
//! with an equal or higher one (a stale finisher cannot regress state).

pub mod ckpt;
pub mod snapshot;

use std::collections::BTreeMap;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use object_store::UpdateVersion;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::obj::{Obj, Pos};
use super::plan::{GapMemo, ParkReason};
use crate::clock::now_ms;
use crate::source::Store;

pub use ckpt::{cell_hash, Checkpoint, Manifest, SegLimits, SegRef, UpdateOutcome};

/// The format version of every state document this cdcell writes and the
/// only one it reads.
pub const VERSION: u32 = 1;

/// How many times a CAS read-modify-write is retried on a lost race.
const CAS_ATTEMPTS: usize = 8;

pub const LAYOUT_KEY: &str = "_cdcell/layout.json";
pub const LEASE_KEY: &str = "_cdcell/lease.json";
const BATCHES: &str = "_cdcell/batches";

pub fn run_plan_key(seq: u64) -> String {
    format!("{BATCHES}/{seq:020}.json")
}
pub fn keys_file_key(seq: u64, k: u32) -> String {
    format!("{BATCHES}/{seq:020}/p{k}.keys.json")
}
pub fn keys_merged_key(seq: u64, k: u32) -> String {
    format!("{BATCHES}/{seq:020}/p{k}.keys.merged")
}
pub fn staged_key(seq: u64, k: u32) -> String {
    format!("{BATCHES}/{seq:020}/p{k}.json")
}
pub fn commit_key(seq: u64) -> String {
    format!("{BATCHES}/{seq:020}/commit.json")
}
pub fn pending_key(k: u32) -> String {
    format!("_cdcell/p{k}/pending.json")
}

/// Serialized as `{"version": VERSION, ...body}`.
#[derive(Serialize)]
struct Out<'a, T> {
    version: u32,
    #[serde(flatten)]
    body: &'a T,
}

pub(crate) fn encode<T: Serialize>(body: &T) -> Vec<u8> {
    serde_json::to_vec(&Out {
        version: VERSION,
        body,
    })
    .expect("state documents serialize")
}

/// Parses a versioned document; an unknown or missing version is an
/// error, never a guess.
pub(crate) fn decode<T: DeserializeOwned>(what: &str, bytes: &[u8]) -> Result<T> {
    #[derive(Deserialize)]
    struct V {
        version: Option<u32>,
    }
    let v: V = serde_json::from_slice(bytes).with_context(|| format!("{what}: not JSON"))?;
    match v.version {
        Some(VERSION) => {}
        Some(n) => {
            bail!("{what}: format version {n} is not supported (this cdcell reads {VERSION})")
        }
        None => bail!("{what}: no format version"),
    }
    serde_json::from_slice(bytes).with_context(|| format!("{what}: malformed"))
}

/// sha256 hex of a document (commit.json pins each `p<k>.json` by it).
pub fn sha256_hex(bytes: &[u8]) -> String {
    let d = Sha256::digest(bytes);
    d.iter().map(|b| format!("{b:02x}")).collect()
}

/// The result of a seq-guarded CAS write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Write {
    Written,
    /// The stored document already carries this seq or a higher one:
    /// nothing written.
    Stale {
        at: u64,
    },
}

/// One notified object with its size (bytes), for the memory budget.
/// Serialized as `[epoch, level, min, max, size]`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(from = "(u64, u32, u64, u64, u64)", into = "(u64, u32, u64, u64, u64)")]
pub struct SizedObj {
    pub obj: Obj,
    pub size: u64,
}

impl From<(u64, u32, u64, u64, u64)> for SizedObj {
    fn from((epoch, level, min, max, size): (u64, u32, u64, u64, u64)) -> SizedObj {
        SizedObj {
            obj: Obj {
                epoch,
                level,
                min,
                max,
            },
            size,
        }
    }
}

impl From<SizedObj> for (u64, u32, u64, u64, u64) {
    fn from(s: SizedObj) -> Self {
        (s.obj.epoch, s.obj.level, s.obj.min, s.obj.max, s.size)
    }
}

/// One cell's committed state (design §2.3): where it is, what the planner
/// carries between runs, and how to restore its pages.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CellCkpt {
    /// The committed `(epoch, txid)`; `None` for a cell seen but not yet
    /// started (it parked on first sight, so only its park and gap
    /// state are kept).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<Pos>,
    /// The highest L0 end (or marker) known at or below the cursor, in the
    /// cursor's epoch: the safe `StartAfter` (`CellView::last_l0`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_l0: Option<Pos>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gap: Option<GapMemo>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parked: Option<ParkReason>,
    /// The cell snapshot's position (its key is
    /// [`snapshot::snapshot_key`]`(cell, pos)`), if one is kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<Pos>,
    /// celld objects to apply on top of the snapshot (or, with none, on
    /// top of the first one, a full image) to reach the cursor.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub replay: Vec<Obj>,
}

impl CellCkpt {
    /// Whether the pages at the cursor can be restored without celld's
    /// chain (a snapshot, or a replay list from a full image).
    pub fn state(&self) -> super::plan::StateAvail {
        if self.snapshot.is_some() || !self.replay.is_empty() {
            super::plan::StateAvail::Present
        } else {
            super::plan::StateAvail::Missing
        }
    }
}

/// `_cdcell/layout.json`: the partition count every command must agree on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Layout {
    pub p: u32,
}

/// The run plan, `_cdcell/batches/<seq>.json` (design §3.1 step 4).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunPlan {
    pub seq: u64,
    /// Wall clock µs: `__ingested_at` of every row of the batch.
    pub planned_at_us: i64,
    pub p: u32,
    pub tasks: u32,
    pub lease_epoch: u64,
    /// Each change-log table's default partition spec id at plan time.
    #[serde(default)]
    pub spec_ids: BTreeMap<String, i32>,
    /// The fence branch head this run expects (`None`: branch absent).
    pub fence_expect: Option<i64>,
}

/// One cell's work in a keys file: its cursor frozen at plan time (`None`
/// on first sight) and the keys to process (with sizes).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CellKeys {
    pub from: Option<CellCkpt>,
    pub keys: Vec<SizedObj>,
}

/// `_cdcell/batches/<seq>/p<k>.keys.json`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KeysFile {
    pub seq: u64,
    pub partition: u32,
    /// Earlier uncommitted seqs whose keys files were merged into this one.
    #[serde(default)]
    pub merged: Vec<u64>,
    pub cells: BTreeMap<String, CellKeys>,
}

/// `_cdcell/batches/<seq>/commit.json` (design §3.1 step 6).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommitJson {
    pub seq: u64,
    /// Included partitions → sha256 hex of their `p<k>.json`.
    pub partitions: BTreeMap<u32, String>,
    /// The fence snapshot id this commit sets.
    pub fence_new_id: i64,
}

/// `_cdcell/p<k>/pending.json`: keys of parked or failed cells carried to
/// the next run, as of batch `seq`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingSet {
    pub seq: u64,
    pub cells: BTreeMap<String, Vec<SizedObj>>,
}

/// The state prefix.
#[derive(Clone)]
pub struct State {
    store: Store,
}

impl State {
    pub fn new(store: Store) -> State {
        State { store }
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    /// Partition `k`'s segmented checkpoint.
    pub fn checkpoint(&self, k: u32, limits: SegLimits) -> Checkpoint {
        Checkpoint::new(self.store.clone(), k, limits)
    }

    async fn get_doc<T: DeserializeOwned>(&self, key: &str) -> Result<Option<T>> {
        match self.store.get(key).await? {
            Some(b) => Ok(Some(decode(key, &b)?)),
            None => Ok(None),
        }
    }

    async fn get_doc_v<T: DeserializeOwned>(
        &self,
        key: &str,
    ) -> Result<Option<(T, UpdateVersion)>> {
        match self.store.get_versioned(key).await? {
            Some((b, v)) => Ok(Some((decode(key, &b)?, v))),
            None => Ok(None),
        }
    }

    // ---- layout ----

    /// Reads `layout.json`, writing it (create-only) on first use, and
    /// refuses to run when its P differs from `p` (or its version is
    /// unknown). Changing P is `cdcell repartition`'s job.
    pub async fn ensure_layout(&self, p: u32) -> Result<Layout> {
        if !p.is_power_of_two() {
            bail!("partition count {p} is not a power of two");
        }
        for _ in 0..CAS_ATTEMPTS {
            if let Some(l) = self.get_doc::<Layout>(LAYOUT_KEY).await? {
                if l.p != p {
                    bail!(
                        "the state prefix was laid out with P={} but this run has P={p}; \
                         run `cdcell repartition` or fix the setting",
                        l.p
                    );
                }
                return Ok(l);
            }
            let l = Layout { p };
            if self.store.put_new(LAYOUT_KEY, encode(&l)).await? {
                return Ok(l);
            }
        }
        bail!("{LAYOUT_KEY}: could not read or create it")
    }

    pub async fn layout(&self) -> Result<Option<Layout>> {
        self.get_doc(LAYOUT_KEY).await
    }

    // ---- seq and run plan ----

    /// Seqs of run plans above `after` (the last committed batch), sorted:
    /// the abandoned or in-flight batches whose keys files a new plan
    /// merges. One LIST starting after `after`, so it never walks the
    /// committed history.
    pub async fn run_plans_after(&self, after: u64) -> Result<Vec<u64>> {
        let keys = self
            .store
            .list_after(BATCHES, &format!("{BATCHES}/{after:020}/~"))
            .await?;
        let mut seqs: Vec<u64> = keys
            .iter()
            .filter_map(|k| {
                let name = k.strip_prefix(BATCHES)?.strip_prefix('/')?;
                let digits = name.strip_suffix(".json")?;
                (digits.len() == 20 && digits.bytes().all(|b| b.is_ascii_digit()))
                    .then(|| digits.parse().ok())
                    .flatten()
            })
            .filter(|&s| s > after)
            .collect();
        seqs.sort_unstable();
        seqs.dedup();
        Ok(seqs)
    }

    /// Allocates the next seq: `max(run plans above after, after) + 1`,
    /// claimed by creating its run plan (create-only). `None` when another
    /// plan created that seq first: of two concurrent plans one wins, and
    /// the loser stops before draining the broker.
    pub async fn allocate_seq(&self, after: u64, mut plan: RunPlan) -> Result<Option<RunPlan>> {
        let seq = self
            .run_plans_after(after)
            .await?
            .last()
            .copied()
            .unwrap_or(after)
            + 1;
        plan.seq = seq;
        Ok(self
            .store
            .put_new(&run_plan_key(seq), encode(&plan))
            .await?
            .then_some(plan))
    }

    pub async fn run_plan(&self, seq: u64) -> Result<Option<RunPlan>> {
        self.get_doc(&run_plan_key(seq)).await
    }

    // ---- keys files ----

    /// Create-only; `false` if this seq already has partition `k`'s keys.
    pub async fn put_keys_file(&self, f: &KeysFile) -> Result<bool> {
        self.store
            .put_new(&keys_file_key(f.seq, f.partition), encode(f))
            .await
    }

    pub async fn keys_file(&self, seq: u64, k: u32) -> Result<Option<KeysFile>> {
        self.get_doc(&keys_file_key(seq, k)).await
    }

    /// Marks `seq`'s keys for partition `k` as merged into a later seq
    /// (create-only, idempotent).
    pub async fn mark_keys_merged(&self, seq: u64, k: u32) -> Result<()> {
        self.store
            .put_new(&keys_merged_key(seq, k), encode(&serde_json::json!({})))
            .await?;
        Ok(())
    }

    pub async fn keys_merged(&self, seq: u64, k: u32) -> Result<bool> {
        Ok(self.store.get(&keys_merged_key(seq, k)).await?.is_some())
    }

    // ---- staged results and commit.json ----

    /// Partition `k`'s staged result (`p<k>.json`, format owned by the
    /// stage step), create-only.
    pub async fn put_staged(&self, seq: u64, k: u32, body: Vec<u8>) -> Result<bool> {
        self.store.put_new(&staged_key(seq, k), body).await
    }

    pub async fn staged(&self, seq: u64, k: u32) -> Result<Option<bytes::Bytes>> {
        self.store.get(&staged_key(seq, k)).await
    }

    /// Create-only; `false` if the seq already has one (compare it with
    /// [`State::commit_json`]).
    pub async fn put_commit_json(&self, c: &CommitJson) -> Result<bool> {
        self.store.put_new(&commit_key(c.seq), encode(c)).await
    }

    pub async fn commit_json(&self, seq: u64) -> Result<Option<CommitJson>> {
        self.get_doc(&commit_key(seq)).await
    }

    // ---- pending ----

    pub async fn pending(&self, k: u32) -> Result<PendingSet> {
        Ok(self.get_doc(&pending_key(k)).await?.unwrap_or_default())
    }

    /// Read-modify-write of partition `k`'s pending set for batch `seq`
    /// (ETag CAS, retried on a lost race). A set already at `seq` or higher
    /// is left alone ([`Write::Stale`]).
    pub async fn update_pending(
        &self,
        k: u32,
        seq: u64,
        f: impl Fn(&mut BTreeMap<String, Vec<SizedObj>>),
    ) -> Result<Write> {
        let key = pending_key(k);
        for _ in 0..CAS_ATTEMPTS {
            let cur = self.get_doc_v::<PendingSet>(&key).await?;
            let (mut set, ver) = match cur {
                Some((s, _)) if s.seq >= seq => return Ok(Write::Stale { at: s.seq }),
                Some((s, v)) => (s, Some(v)),
                None => (PendingSet::default(), None),
            };
            f(&mut set.cells);
            set.cells.retain(|_, keys| !keys.is_empty());
            set.seq = seq;
            let ok = match ver {
                Some(v) => self.store.put_if(&key, encode(&set), v).await?,
                None => self.store.put_new(&key, encode(&set)).await?,
            };
            if ok {
                return Ok(Write::Written);
            }
        }
        bail!("{key}: lost the CAS race {CAS_ATTEMPTS} times")
    }
}

// ---- lease ----

#[derive(Clone, Debug, Serialize, Deserialize)]
struct LeaseDoc {
    owner: String,
    epoch: u64,
    expires_ms: i64,
}

/// The run lease (`_cdcell/lease.json`, design §3.1 step 1): one run at a
/// time. Taken only when absent, expired, or already ours; renewed and
/// released by ETag CAS, so a holder that was taken over finds out on its
/// next renewal. The lease is an optimization: the fence in the catalog
/// commit is what actually rejects a stale run (§3.4).
#[derive(Debug)]
pub struct Lease {
    store: Store,
    owner: String,
    epoch: u64,
    expires_ms: i64,
    ttl: Duration,
    version: UpdateVersion,
}

/// The outcome of [`Lease::try_acquire`].
#[derive(Debug)]
pub enum LeaseTry {
    Acquired(Lease),
    /// Another holder's lease is unexpired.
    Held {
        owner: String,
        expires_ms: i64,
    },
}

impl Lease {
    /// Takes the lease if it is absent, expired, or held by `owner`
    /// (each take bumps `epoch`). Never takes another holder's unexpired
    /// lease.
    pub async fn try_acquire(store: &Store, owner: &str, ttl: Duration) -> Result<LeaseTry> {
        for _ in 0..CAS_ATTEMPTS {
            let now = now_ms();
            let doc = |epoch| LeaseDoc {
                owner: owner.to_string(),
                epoch,
                expires_ms: now + ttl.as_millis() as i64,
            };
            let (d, put) = match store.get_versioned(LEASE_KEY).await? {
                None => {
                    let d = doc(1);
                    let v = store.put_new_v(LEASE_KEY, encode(&d)).await?;
                    (d, v)
                }
                Some((b, ver)) => {
                    let cur: LeaseDoc = decode(LEASE_KEY, &b)?;
                    if cur.expires_ms > now && cur.owner != owner {
                        return Ok(LeaseTry::Held {
                            owner: cur.owner,
                            expires_ms: cur.expires_ms,
                        });
                    }
                    let d = doc(cur.epoch + 1);
                    let v = store.put_if_v(LEASE_KEY, encode(&d), ver).await?;
                    (d, v)
                }
            };
            if let Some(version) = put {
                return Ok(LeaseTry::Acquired(Lease {
                    store: store.clone(),
                    owner: d.owner,
                    epoch: d.epoch,
                    expires_ms: d.expires_ms,
                    ttl,
                    version,
                }));
            }
        }
        bail!("{LEASE_KEY}: lost the CAS race {CAS_ATTEMPTS} times")
    }

    /// [`Lease::try_acquire`], polling every `poll` while another holder's
    /// lease is unexpired.
    pub async fn acquire(
        store: &Store,
        owner: &str,
        ttl: Duration,
        poll: Duration,
    ) -> Result<Lease> {
        loop {
            match Lease::try_acquire(store, owner, ttl).await? {
                LeaseTry::Acquired(l) => return Ok(l),
                LeaseTry::Held { owner: holder, .. } => {
                    tracing::warn!(%holder, "another cdcell run holds the lease; waiting");
                    tokio::time::sleep(poll).await;
                }
            }
        }
    }

    pub fn owner(&self) -> &str {
        &self.owner
    }

    /// Bumped on every take: the fence owner tag of this run.
    pub fn epoch(&self) -> u64 {
        self.epoch
    }

    pub fn expires_ms(&self) -> i64 {
        self.expires_ms
    }

    /// Errors once the lease has expired by our clock: another run may
    /// have taken it, so nothing more may be written under it.
    pub fn check(&self) -> Result<()> {
        let now = now_ms();
        if now >= self.expires_ms {
            bail!(
                "the run lease (epoch {}) expired {} ms ago",
                self.epoch,
                now - self.expires_ms
            );
        }
        Ok(())
    }

    /// Extends the lease by its TTL. Fails if it already expired (by our
    /// clock) or if the stored lease changed since our last write (taken
    /// over): the run must stop.
    pub async fn renew(&mut self) -> Result<()> {
        self.check()?;
        let d = LeaseDoc {
            owner: self.owner.clone(),
            epoch: self.epoch,
            expires_ms: now_ms() + self.ttl.as_millis() as i64,
        };
        match self
            .store
            .put_if_v(LEASE_KEY, encode(&d), self.version.clone())
            .await?
        {
            Some(v) => {
                self.version = v;
                self.expires_ms = d.expires_ms;
                Ok(())
            }
            None => bail!(
                "lost the run lease (epoch {}): another run took it over",
                self.epoch
            ),
        }
    }

    /// Gives the lease up (expires it now) so the next run need not wait.
    pub async fn release(self) -> Result<()> {
        let d = LeaseDoc {
            owner: self.owner.clone(),
            epoch: self.epoch,
            expires_ms: 0,
        };
        if self
            .store
            .put_if_v(LEASE_KEY, encode(&d), self.version)
            .await?
            .is_none()
        {
            bail!(
                "lost the run lease (epoch {}) before releasing it",
                self.epoch
            );
        }
        Ok(())
    }
}
