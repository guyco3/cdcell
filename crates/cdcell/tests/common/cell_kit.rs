// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! Test kit for the cell executor: a fake celld writing REAL LTX objects
//! (celld's encoder, celld's key layout) into an in-memory object store,
//! with the write shapes of the PR 0 spike (`docs/spikes/pr0.md`):
//! per-TXID L0 uploads, `fold_l1_next` (keeps L0s), `drain_l0_from`,
//! handoff L9s, paged and snapshot activations (`own_bump` then a restore),
//! fenced owners' writes (`zombie_put`), deletes (`delete_l0s`, epoch GC).
//!
//! **The oracle.** Every point of the owner's lineage `(epoch, txid)` is
//! recorded with the rows of table `t` at that point ([`Kit::history`]).
//! An emitted row version is valid iff its `(epoch, txid)` is a lineage
//! point and the row matches the state there; a fenced owner's writes are
//! never recorded.
//!
//! Every method is synchronous (the in-memory store needs no reactor), so
//! a test can run kit operations from inside an I/O hook (a takeover that
//! races the executor's GETs and its `own.json` read).

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use cdcell::batch::cell::SizedObj;
use cdcell::batch::obj::{Obj, Pos};
use celld_ltx::ltx::{encode_file, Header, HEADER_FLAG_NO_CHECKSUM, VERSION};
use celld_ltx::TXID;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::ObjectStore;
use rusqlite::Connection;

pub const PAGE_SIZE: u32 = 4096;
pub const DDL: &str = "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)";
static DIRS: AtomicU64 = AtomicU64::new(0);

/// `t`'s rows: `__key` (`[id]`) → `v`.
pub type Rows = BTreeMap<String, String>;

#[derive(Clone)]
struct Cap {
    pages: Vec<(u32, Vec<u8>)>,
    commit: u32,
    ts: i64,
}

struct Sim {
    conn: Connection,
    path: PathBuf,
    /// The owner's epoch (after `own_bump`, before its restore).
    epoch: u64,
    /// Whether the owner of `epoch` has restored (written its opener).
    restored: bool,
    /// Last captured TXID of the owner.
    txid: u64,
    /// The epoch's first TXID (1, or the marker's).
    base: u64,
    image: Vec<u8>,
    /// Captures of the current epoch by TXID (for merged objects).
    caps: BTreeMap<u64, Cap>,
    /// The replica's last uploaded L0 position (spike §1).
    replica_pos: u64,
    /// Last TXID folded into an L1.
    l1_end: u64,
    hist: BTreeMap<Pos, Rows>,
    images: BTreeMap<Pos, Vec<u8>>,
}

pub struct Kit {
    pub store: Arc<InMemory>,
    cells: BTreeMap<String, Sim>,
    dir: PathBuf,
    ts: i64,
    /// Notifications not yet taken.
    notes: Vec<SizedObj>,
    /// The same notifications as full keys with sizes (a broker's view).
    keyed: Vec<(String, u64)>,
}

fn block<F: std::future::Future>(f: F) -> F::Output {
    futures::executor::block_on(f)
}

fn header(min: u64, max: u64, commit: u32, ts: i64, wal_offset: i64, wal_size: i64) -> Header {
    Header {
        version: VERSION,
        flags: HEADER_FLAG_NO_CHECKSUM,
        page_size: PAGE_SIZE,
        commit,
        min_txid: TXID(min),
        max_txid: TXID(max),
        timestamp: ts,
        pre_apply_checksum: 0,
        wal_offset,
        wal_size,
        wal_salt1: 0,
        wal_salt2: 0,
        node_id: 0,
    }
}

/// A capture's L0 (`wal_size > 0`, as real captures: spike §2), or a
/// merged / full-image object (`wal_size == 0`).
fn encode(
    min: u64,
    max: u64,
    commit: u32,
    ts: i64,
    pages: &[(u32, Vec<u8>)],
    capture: bool,
) -> Vec<u8> {
    let wal = if capture {
        (pages.len() as i64) * (PAGE_SIZE as i64 + 24)
    } else {
        0
    };
    encode_file(&header(min, max, commit, ts, 32, wal), pages, 0).expect("encode LTX")
}

fn pages_of(image: &[u8]) -> Vec<(u32, Vec<u8>)> {
    image
        .chunks(PAGE_SIZE as usize)
        .enumerate()
        .map(|(i, p)| (i as u32 + 1, p.to_vec()))
        .collect()
}

fn diff(old: &[u8], new: &[u8]) -> Vec<(u32, Vec<u8>)> {
    let ps = PAGE_SIZE as usize;
    new.chunks(ps)
        .enumerate()
        .filter(|(i, p)| old.get(i * ps..(i + 1) * ps) != Some(*p))
        .map(|(i, p)| (i as u32 + 1, p.to_vec()))
        .collect()
}

fn rows_of(conn: &Connection) -> Rows {
    let mut st = conn.prepare("SELECT id, v FROM t").unwrap();
    let mut out = Rows::new();
    let mut rows = st.query([]).unwrap();
    while let Some(r) = rows.next().unwrap() {
        let id: i64 = r.get(0).unwrap();
        let v: Option<String> = r.get(1).unwrap();
        out.insert(format!("[{id}]"), v.unwrap_or_else(|| "null".into()));
    }
    out
}

fn hex(s: &str) -> String {
    s.bytes().map(|b| format!("{b:02x}")).collect()
}

impl Default for Kit {
    fn default() -> Self {
        Kit::new()
    }
}

impl Kit {
    pub fn new() -> Kit {
        let dir = std::env::temp_dir().join(format!(
            "cdcell-cellkit-{}-{}",
            std::process::id(),
            DIRS.fetch_add(1, Ordering::SeqCst)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        Kit {
            store: Arc::new(InMemory::new()),
            cells: BTreeMap::new(),
            dir,
            ts: 1_700_000_000_000,
            notes: Vec::new(),
            keyed: Vec::new(),
        }
    }

    fn tick(&mut self) -> i64 {
        self.ts += 1;
        self.ts
    }

    /// PUTs an object and notifies it.
    fn put_obj(&mut self, cell: &str, o: Obj, body: Vec<u8>) {
        let size = body.len() as u64;
        block(self.store.put(&Path::from(o.key(cell)), body.into())).unwrap();
        self.notes.push(SizedObj { obj: o, size });
        self.keyed.push((o.key(cell), size));
    }

    fn put_own(&mut self, cell: &str, epoch: u64) {
        let own = serde_json::to_vec(&serde_json::json!({"node": "n1", "epoch": epoch})).unwrap();
        block(
            self.store
                .put(&Path::from(format!("cells/{cell}/own.json")), own.into()),
        )
        .unwrap();
    }

    /// Takes the notifications sent so far as `(key, size)` (independent
    /// of [`Kit::notes`]).
    pub fn take_keys(&mut self) -> Vec<(String, u64)> {
        std::mem::take(&mut self.keyed)
    }

    /// Takes the notifications sent so far.
    pub fn notes(&mut self) -> Vec<SizedObj> {
        std::mem::take(&mut self.notes)
    }

    /// A new cell `Shop:<hex name>` with table `t`, epoch 1, TXID 1 = its
    /// full image (an L0 opener).
    pub fn create(&mut self, name: &str) -> String {
        let cell = format!("Shop:{:0>64}", hex(name));
        let path = self.dir.join(format!("{}.db", hex(name)));
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(&format!(
            "PRAGMA page_size={PAGE_SIZE}; PRAGMA journal_mode=DELETE; {DDL};"
        ))
        .unwrap();
        let image = std::fs::read(&path).unwrap();
        self.cells.insert(
            cell.clone(),
            Sim {
                conn,
                path,
                epoch: 1,
                restored: false,
                txid: 0,
                base: 1,
                image,
                caps: BTreeMap::new(),
                replica_pos: 0,
                l1_end: 0,
                hist: BTreeMap::new(),
                images: BTreeMap::new(),
            },
        );
        self.put_own(&cell, 1);
        self.restore_snapshot(&cell, None, false);
        cell
    }

    fn sim(&mut self, cell: &str) -> &mut Sim {
        self.cells.get_mut(cell).expect("cell")
    }

    fn record(&mut self, cell: &str) {
        let s = self.sim(cell);
        let at = Pos {
            epoch: s.epoch,
            txid: s.txid,
        };
        let rows = rows_of(&s.conn);
        let img = s.image.clone();
        s.hist.insert(at, rows);
        s.images.insert(at, img);
    }

    /// Runs `sql` as one transaction and captures its pages as the next
    /// TXID (not uploaded: a bundle row, until a fold or drain).
    pub fn capture(&mut self, cell: &str, sql: &str) -> u64 {
        let ts = self.tick();
        let s = self.sim(cell);
        assert!(s.restored, "the owner has not restored");
        s.conn
            .execute_batch(&format!("BEGIN; {sql}; COMMIT;"))
            .unwrap();
        let now = std::fs::read(&s.path).unwrap();
        let pages = diff(&s.image, &now);
        assert!(!pages.is_empty(), "no-op transaction");
        s.image = now;
        s.txid += 1;
        let commit = (s.image.len() / PAGE_SIZE as usize) as u32;
        let t = s.txid;
        s.caps.insert(t, Cap { pages, commit, ts });
        self.record(cell);
        t
    }

    /// Bucket mode: one transaction, uploaded at once as L0 `n-n`.
    pub fn exec(&mut self, cell: &str, sql: &str) -> Obj {
        let t = self.capture(cell, sql);
        let s = self.sim(cell);
        let c = s.caps[&t].clone();
        let o = Obj {
            epoch: s.epoch,
            level: 0,
            min: t,
            max: t,
        };
        s.replica_pos = t;
        self.put_obj(cell, o, encode(t, t, c.commit, c.ts, &c.pages, true));
        o
    }

    /// The pages of captures `from..=to` merged, with the last commit.
    fn merged(&self, cell: &str, from: u64, to: u64) -> (Vec<(u32, Vec<u8>)>, u32, i64) {
        let s = &self.cells[cell];
        let mut pages: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
        let mut last = None;
        for (_, c) in s.caps.range(from..=to) {
            for (p, d) in &c.pages {
                pages.insert(*p, d.clone());
            }
            last = Some((c.commit, c.ts));
        }
        let (commit, ts) = last.expect("captures to merge");
        (
            pages.into_iter().filter(|(p, _)| *p <= commit).collect(),
            commit,
            ts,
        )
    }

    /// celld's compactor: L1 `max(prev L1 end + 1, base)..=txid`, keeping
    /// the L0s.
    pub fn fold_l1_next(&mut self, cell: &str) -> Obj {
        let s = &self.cells[cell];
        let from = (s.l1_end + 1).max(s.base);
        let to = s.txid;
        let (pages, commit, ts) = if from == 1 {
            (pages_of(&s.image_at(to)), self.commit_at(cell, to), self.ts)
        } else {
            self.merged(cell, from, to)
        };
        let s = self.sim(cell);
        s.l1_end = to;
        let o = Obj {
            epoch: s.epoch,
            level: 1,
            min: from,
            max: to,
        };
        self.put_obj(cell, o, encode(from, to, commit, ts, &pages, false));
        o
    }

    fn commit_at(&self, cell: &str, t: u64) -> u32 {
        (self.cells[cell].image_at(t).len() / PAGE_SIZE as usize) as u32
    }

    /// celld's `sync_cell` drain: one merged L0 from `from` (default the
    /// replica's position + 1) to the last capture (n-n when one row).
    pub fn drain_l0_from(&mut self, cell: &str, from: Option<u64>) -> Obj {
        let s = &self.cells[cell];
        let from = from.unwrap_or(s.replica_pos + 1);
        let to = s.txid;
        let single = from == to;
        let (pages, commit, ts) = self.merged(cell, from, to);
        let s = self.sim(cell);
        s.replica_pos = to;
        let o = Obj {
            epoch: s.epoch,
            level: 0,
            min: from,
            max: to,
        };
        self.put_obj(cell, o, encode(from, to, commit, ts, &pages, single));
        o
    }

    /// A handoff L9 `1..=txid`: the full image.
    pub fn l9(&mut self, cell: &str) -> Obj {
        let ts = self.tick();
        let s = self.sim(cell);
        let o = Obj {
            epoch: s.epoch,
            level: 9,
            min: 1,
            max: s.txid,
        };
        let commit = (s.image.len() / PAGE_SIZE as usize) as u32;
        let body = encode(1, s.txid, commit, ts, &pages_of(&s.image), false);
        self.put_obj(cell, o, body);
        o
    }

    /// A new activation CASes `own.json` to the next epoch; it restores
    /// (writes its opener or marker) only on `restore_*`.
    pub fn own_bump(&mut self, cell: &str) -> u64 {
        let s = self.sim(cell);
        assert!(
            s.caps
                .range(s.replica_pos.max(s.l1_end) + 1..)
                .next()
                .is_none(),
            "captures not in any per-cell object would be lost"
        );
        s.epoch += 1;
        s.restored = false;
        let e = s.epoch;
        self.put_own(cell, e);
        e
    }

    /// The new owner restores the whole lineage and opens a paged epoch:
    /// a zero-page marker at `txid + 1` (D2).
    pub fn restore_paged(&mut self, cell: &str) -> Obj {
        let ts = self.tick();
        let s = self.sim(cell);
        assert!(!s.restored);
        let m = s.txid + 1;
        let commit = (s.image.len() / PAGE_SIZE as usize) as u32;
        s.restored = true;
        s.txid = m;
        s.base = m;
        s.caps.clear();
        s.replica_pos = m;
        s.l1_end = m - 1;
        let o = Obj {
            epoch: s.epoch,
            level: 0,
            min: m,
            max: m,
        };
        let body = encode_file(&header(m, m, commit, ts, 32, 0), &[], 0).unwrap();
        self.record(cell);
        self.put_obj(cell, o, body);
        o
    }

    /// The new owner opens a snapshot epoch: TXID 1 is its full image,
    /// including its first writes `sql` (D1); an L0 in bucket mode, an L1
    /// fold in fleet mode (D15).
    pub fn restore_snapshot(&mut self, cell: &str, sql: Option<&str>, fleet: bool) -> Obj {
        let ts = self.tick();
        let s = self.sim(cell);
        assert!(!s.restored);
        if let Some(sql) = sql {
            s.conn
                .execute_batch(&format!("BEGIN; {sql}; COMMIT;"))
                .unwrap();
            s.image = std::fs::read(&s.path).unwrap();
        }
        s.restored = true;
        s.txid = 1;
        s.base = 1;
        s.caps.clear();
        let commit = (s.image.len() / PAGE_SIZE as usize) as u32;
        let pages = pages_of(&s.image);
        s.caps.insert(
            1,
            Cap {
                pages: pages.clone(),
                commit,
                ts,
            },
        );
        s.replica_pos = if fleet { 0 } else { 1 };
        s.l1_end = if fleet { 1 } else { 0 };
        let o = Obj {
            epoch: s.epoch,
            level: if fleet { 1 } else { 0 },
            min: 1,
            max: 1,
        };
        self.record(cell);
        self.put_obj(cell, o, encode(1, 1, commit, ts, &pages, false));
        o
    }

    pub fn takeover_paged(&mut self, cell: &str) -> Obj {
        self.own_bump(cell);
        self.restore_paged(cell)
    }

    pub fn takeover_snapshot(&mut self, cell: &str, sql: Option<&str>, fleet: bool) -> Obj {
        self.own_bump(cell);
        self.restore_snapshot(cell, sql, fleet)
    }

    /// A fenced owner of `epoch` writes one more TXID after its successor
    /// restored (D10): built on its last lineage state, never history.
    pub fn zombie_put(&mut self, cell: &str, epoch: u64, sql: &str) -> Obj {
        let ts = self.tick();
        let s = &self.cells[cell];
        assert!(
            s.epoch > epoch && s.restored,
            "the successor must have restored"
        );
        let (&at, img) = s
            .images
            .range(
                Pos { epoch, txid: 0 }..=Pos {
                    epoch,
                    txid: u64::MAX,
                },
            )
            .next_back()
            .expect("the zombie's epoch");
        let path = self
            .dir
            .join(format!("zombie-{}.db", DIRS.fetch_add(1, Ordering::SeqCst)));
        std::fs::write(&path, img).unwrap();
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(&format!(
            "PRAGMA journal_mode=DELETE; BEGIN; {sql}; COMMIT;"
        ))
        .unwrap();
        drop(conn);
        let now = std::fs::read(&path).unwrap();
        let pages = diff(img, &now);
        let t = at.txid + 1;
        let commit = (now.len() / PAGE_SIZE as usize) as u32;
        let o = Obj {
            epoch,
            level: 0,
            min: t,
            max: t,
        };
        self.put_obj(cell, o, encode(t, t, commit, ts, &pages, true));
        o
    }

    pub fn delete(&mut self, cell: &str, o: &Obj) {
        block(self.store.delete(&Path::from(o.key(cell)))).unwrap();
    }

    fn keys_under(&self, prefix: &str) -> Vec<Path> {
        use futures::TryStreamExt;
        block(
            self.store
                .list(Some(&Path::from(prefix)))
                .map_ok(|m| m.location)
                .try_collect::<Vec<_>>(),
        )
        .unwrap()
    }

    /// Deletes the L0s of an epoch.
    pub fn delete_l0s(&mut self, cell: &str, epoch: u64) {
        for p in self.keys_under(&format!("cells/{cell}/ltx/e{epoch}/0000/")) {
            block(self.store.delete(&p)).unwrap();
        }
    }

    /// celld's epoch GC: deletes an epoch prefix.
    pub fn gc_epoch(&mut self, cell: &str, epoch: u64) {
        for p in self.keys_under(&format!("cells/{cell}/ltx/e{epoch}/")) {
            block(self.store.delete(&p)).unwrap();
        }
    }

    /// The lineage: every history point and `t`'s rows there.
    pub fn history(&self, cell: &str) -> &BTreeMap<Pos, Rows> {
        &self.cells[cell].hist
    }

    /// The owner's current position.
    pub fn head(&self, cell: &str) -> Pos {
        let s = &self.cells[cell];
        Pos {
            epoch: s.epoch,
            txid: s.txid,
        }
    }
}

impl Sim {
    /// The image after TXID `t` of the current epoch.
    fn image_at(&self, t: u64) -> Vec<u8> {
        self.images[&Pos {
            epoch: self.epoch,
            txid: t,
        }]
            .clone()
    }
}
