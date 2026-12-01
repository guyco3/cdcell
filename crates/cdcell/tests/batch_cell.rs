// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! The cell executor (`batch/cell.rs`) against a fake celld writing real
//! LTX objects ([`cell_kit`]). Every run's rows are checked against the
//! owner's lineage: each emitted version is valid history (no phantom), and
//! the type-1 view of everything emitted equals the lineage at the cursor.

#[path = "common/cell_kit.rs"]
mod cell_kit;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use anyhow::Result;
use async_trait::async_trait;
use bytes::Bytes;
use cdcell::batch::budget::{Budget, CellCaps};
use cdcell::batch::cell::{
    process_cell, CellCkpt, CellInput, CellIo, CellOutcome, CellSettings, CellSource, Listing,
    LiveKeys, ObjectCellSource, ObjectSnapshots, SizedObj, SnapshotStore,
};
use cdcell::batch::obj::{Obj, Pos};
use cdcell::batch::plan::{ListReq, ParkReason};
use cdcell::iceberg_out::{OutRow, OutValue};
use cdcell::lake::TableName;
use cell_kit::{Kit, Rows};
use object_store::memory::InMemory;

const PLANNED_AT: i64 = 1_800_000_000_000_000;

#[derive(Clone, Debug, PartialEq, Eq)]
enum IoOp {
    List(ListReq),
    Get(Obj),
    Head(Obj),
    Own,
}

type Hook = Box<dyn FnOnce() + Send>;

/// The real object-store source, with an op log and hooks that run just
/// before an `own.json` read (a takeover racing the proof).
struct Spy {
    inner: ObjectCellSource,
    ops: Mutex<Vec<IoOp>>,
    before_own: Mutex<Vec<Hook>>,
}

#[async_trait]
impl CellSource for Spy {
    async fn list(&self, cell: &str, req: &ListReq) -> Result<Listing> {
        self.ops.lock().unwrap().push(IoOp::List(*req));
        self.inner.list(cell, req).await
    }
    async fn get(&self, cell: &str, obj: &Obj) -> Result<Option<Bytes>> {
        let r = self.inner.get(cell, obj).await;
        self.ops.lock().unwrap().push(IoOp::Get(*obj));
        r
    }
    async fn get_head(&self, cell: &str, obj: &Obj) -> Result<Option<Bytes>> {
        let r = self.inner.get_head(cell, obj).await;
        self.ops.lock().unwrap().push(IoOp::Head(*obj));
        r
    }
    async fn own_epoch(&self, cell: &str) -> Result<Option<u64>> {
        let hook = self.before_own.lock().unwrap().pop();
        if let Some(h) = hook {
            h();
        }
        self.ops.lock().unwrap().push(IoOp::Own);
        self.inner.own_epoch(cell).await
    }
}

/// Everything emitted so far (the committed change log).
#[derive(Default)]
struct Log(Mutex<Vec<OutRow>>);

fn s(r: &OutRow, c: &str) -> String {
    match r.get(c) {
        Some(OutValue::Str(v)) => v.clone(),
        Some(OutValue::Long(v)) => v.to_string(),
        Some(OutValue::Ts(v)) => v.to_string(),
        _ => String::new(),
    }
}

fn l(r: &OutRow, c: &str) -> u64 {
    match r.get(c) {
        Some(OutValue::Long(v)) => *v as u64,
        _ => panic!("{c} missing"),
    }
}

fn at(r: &OutRow) -> Pos {
    Pos {
        epoch: l(r, "__epoch"),
        txid: l(r, "__txid"),
    }
}

#[async_trait]
impl LiveKeys for Log {
    async fn live_keys(&self, table: &TableName, cell: &str) -> Result<BTreeSet<String>> {
        if table.name != "t" {
            return Ok(BTreeSet::new());
        }
        let rows = self.0.lock().unwrap();
        Ok(cdcell::resync::live_keys(
            rows.iter().filter(|r| s(r, "__cell_id") == cell).map(|r| {
                (
                    s(r, "__key"),
                    s(r, "__op"),
                    at(r).epoch as i64,
                    at(r).txid as i64,
                )
            }),
        ))
    }
}

impl Log {
    /// Type 1: the latest version of each key.
    fn type1(&self) -> Rows {
        let rows = self.0.lock().unwrap();
        let mut latest: BTreeMap<String, (Pos, String, String)> = BTreeMap::new();
        for r in rows.iter() {
            let k = s(r, "__key");
            let v = (at(r), s(r, "__op"), s(r, "v"));
            if latest.get(&k).is_none_or(|e| e.0 <= v.0) {
                latest.insert(k, v);
            }
        }
        latest
            .into_iter()
            .filter(|(_, (_, op, _))| op != "d")
            .map(|(k, (_, _, v))| (k, v))
            .collect()
    }
}

struct Runner {
    kit: Arc<Mutex<Kit>>,
    cell: String,
    spy: Arc<Spy>,
    snaps_store: Arc<InMemory>,
    snaps: ObjectSnapshots,
    log: Log,
    ckpt: Option<CellCkpt>,
    pending: Vec<SizedObj>,
    settings: CellSettings,
    budget: Budget,
}

impl Runner {
    fn new() -> Runner {
        let mut kit = Kit::new();
        let cell = kit.create("a");
        let store = kit.store.clone();
        let snaps_store = Arc::new(InMemory::new());
        Runner {
            kit: Arc::new(Mutex::new(kit)),
            cell,
            spy: Arc::new(Spy {
                inner: ObjectCellSource::new(store, ""),
                ops: Mutex::new(Vec::new()),
                before_own: Mutex::new(Vec::new()),
            }),
            snaps: ObjectSnapshots::new(snaps_store.clone(), ""),
            snaps_store,
            log: Log::default(),
            ckpt: None,
            pending: Vec::new(),
            settings: CellSettings {
                script: "app".into(),
                ..CellSettings::default()
            },
            budget: Budget::default(),
        }
    }

    fn kit(&self) -> std::sync::MutexGuard<'_, Kit> {
        self.kit.lock().unwrap()
    }

    fn exec(&self, sql: &str) -> Obj {
        let c = self.cell.clone();
        self.kit().exec(&c, sql)
    }

    fn notes(&self) -> Vec<SizedObj> {
        self.kit().notes()
    }

    fn ops(&self) -> Vec<IoOp> {
        std::mem::take(&mut *self.spy.ops.lock().unwrap())
    }

    /// One run with `notes` (plus the pending set); checks every emitted
    /// version against the lineage, then "commits" the outcome.
    async fn run(&mut self, notes: Vec<SizedObj>) -> CellOutcome {
        let mut notified = std::mem::take(&mut self.pending);
        notified.extend(notes);
        let input = CellInput {
            cell: &self.cell,
            ckpt: self.ckpt.as_ref(),
            notified: &notified,
            planned_at_us: PLANNED_AT,
        };
        let io = CellIo {
            source: self.spy.as_ref(),
            snapshots: &self.snaps,
            lake: &self.log,
            budget: &self.budget,
        };
        let out = process_cell(&input, &io, &self.settings).await;
        self.check(&out);
        if out.failed.is_none() {
            let mut log = self.log.0.lock().unwrap();
            for t in out.rows.values() {
                log.extend(t.rows.iter().cloned());
            }
        }
        self.ckpt = out.ckpt.clone();
        self.pending = out.pending.clone();
        if let Some(p) = out.snapshot_delete {
            self.snaps.delete(&self.cell, p).await.unwrap();
        }
        out
    }

    /// No phantom: every version is a lineage point and matches it.
    fn check(&self, out: &CellOutcome) {
        let kit = self.kit();
        let hist = kit.history(&self.cell);
        for (table, t) in &out.rows {
            assert_eq!(table, "t", "only table t has rows");
            for r in &t.rows {
                let p = at(r);
                let rows = hist
                    .get(&p)
                    .unwrap_or_else(|| panic!("phantom version {p:?}: {r:?}"));
                let k = s(r, "__key");
                match s(r, "__op").as_str() {
                    "d" => assert!(!rows.contains_key(&k), "delete of live {k} at {p:?}"),
                    _ => assert_eq!(rows.get(&k), Some(&s(r, "v")), "{k} at {p:?}"),
                }
                assert_eq!(s(r, "__ingested_at"), PLANNED_AT.to_string());
                assert_eq!(s(r, "__cell_id"), self.cell);
            }
        }
    }

    /// The type-1 view of the change log equals the lineage at the cursor.
    fn assert_type1(&self) {
        let c = self.ckpt.as_ref().and_then(|c| c.cursor).expect("a cursor");
        let kit = self.kit();
        let want = kit
            .history(&self.cell)
            .get(&c)
            .expect("cursor on the lineage");
        assert_eq!(&self.log.type1(), want, "type 1 at {c:?}");
    }

    fn cursor(&self) -> Pos {
        self.ckpt.as_ref().and_then(|c| c.cursor).expect("cursor")
    }

    fn head(&self) -> Pos {
        self.kit().head(&self.cell)
    }
}

/// The emitted versions of `t`, sorted.
fn versions(out: &CellOutcome) -> Vec<(Pos, String, String)> {
    let mut v: Vec<(Pos, String, String)> = out
        .rows
        .get("t")
        .map(|t| {
            t.rows
                .iter()
                .map(|r| (at(r), s(r, "__op"), s(r, "__key")))
                .collect()
        })
        .unwrap_or_default();
    v.sort();
    v
}

fn p(epoch: u64, txid: u64) -> Pos {
    Pos { epoch, txid }
}

fn lists(ops: &[IoOp]) -> usize {
    ops.iter().filter(|o| matches!(o, IoOp::List(_))).count()
}

/// Bootstraps the runner's cell with two rows (TXIDs 2, 3).
async fn bootstrapped() -> Runner {
    let mut r = Runner::new();
    r.exec("INSERT INTO t VALUES (1, 'a')");
    r.exec("INSERT INTO t VALUES (2, 'b')");
    let n = r.notes();
    let out = r.run(n).await;
    assert_eq!(out.failed, None);
    assert_eq!(r.cursor(), p(1, 3));
    r.ops();
    r
}

#[tokio::test]
async fn bootstrap_emits_r_rows_from_newest_full_image() {
    let mut r = Runner::new();
    r.exec("INSERT INTO t VALUES (1, 'a')");
    r.exec("INSERT INTO t VALUES (2, 'b')");
    let c = r.cell.clone();
    r.kit().l9(&c);
    r.exec("INSERT INTO t VALUES (3, 'c')");
    let n = r.notes();
    let out = r.run(n).await;
    assert_eq!(
        versions(&out),
        vec![
            (p(1, 3), "r".into(), "[1]".into()),
            (p(1, 3), "r".into(), "[2]".into()),
            (p(1, 4), "c".into(), "[3]".into()),
        ]
    );
    assert_eq!(r.cursor(), p(1, 4));
    assert!(out.pending.is_empty());
    assert_eq!(lists(&r.ops()), 0, "a TXID-1 opener needs no LIST");
    r.assert_type1();
}

#[tokio::test]
async fn incremental_one_version_per_object_no_list() {
    let mut r = bootstrapped().await;
    r.exec("UPDATE t SET v = 'a2' WHERE id = 1");
    r.exec("DELETE FROM t WHERE id = 2");
    r.exec("INSERT INTO t VALUES (3, 'c')");
    let n = r.notes();
    let out = r.run(n).await;
    assert_eq!(
        versions(&out),
        vec![
            (p(1, 4), "u".into(), "[1]".into()),
            (p(1, 5), "d".into(), "[2]".into()),
            (p(1, 6), "c".into(), "[3]".into()),
        ]
    );
    let ops = r.ops();
    assert_eq!(lists(&ops), 0, "the normal path does no LIST");
    // own.json is read after every GET of the plan.
    let own = ops.iter().position(|o| *o == IoOp::Own).unwrap();
    assert_eq!(
        ops[..own]
            .iter()
            .filter(|o| matches!(o, IoOp::Get(_)))
            .count(),
        3
    );
    assert!(out.ckpt.as_ref().unwrap().snapshot.is_none());
    r.assert_type1();
}

#[tokio::test]
async fn gap_list_finds_missing_object() {
    let mut r = bootstrapped().await;
    r.exec("INSERT INTO t VALUES (3, 'c')");
    r.exec("INSERT INTO t VALUES (4, 'd')");
    r.exec("INSERT INTO t VALUES (5, 'e')");
    let mut n = r.notes();
    n.remove(1); // the notification for TXID 5 is lost
    let out = r.run(n).await;
    assert_eq!(r.cursor(), p(1, 6));
    assert_eq!(versions(&out).len(), 3);
    let ops = r.ops();
    // L1 and L9 in full, L0 after the last known L0 end: one round.
    assert_eq!(lists(&ops), 3, "{ops:?}");
    assert!(ops.contains(&IoOp::List(ListReq::Level {
        epoch: 1,
        level: 0,
        start_after: Some(4)
    })));
    r.assert_type1();
}

#[tokio::test]
async fn missing_end_advances_to_last_provable_then_continues() {
    let mut r = bootstrapped().await;
    r.exec("INSERT INTO t VALUES (3, 'c')");
    r.exec("INSERT INTO t VALUES (4, 'd')");
    let mut n = r.notes();
    let late = n.pop().unwrap();
    r.run(n).await;
    assert_eq!(r.cursor(), p(1, 4));
    assert_eq!(lists(&r.ops()), 0);
    r.run(vec![late]).await;
    assert_eq!(r.cursor(), p(1, 5));
    r.assert_type1();
}

#[tokio::test]
async fn paged_cut_from_fetched_marker_header() {
    let mut r = bootstrapped().await;
    let c = r.cell.clone();
    let m = r.kit().takeover_paged(&c);
    assert_eq!(
        m,
        Obj {
            epoch: 2,
            level: 0,
            min: 4,
            max: 4
        }
    );
    r.exec("UPDATE t SET v = 'z' WHERE id = 1");
    let n = r.notes();
    let out = r.run(n).await;
    assert_eq!(versions(&out), vec![(p(2, 5), "u".into(), "[1]".into())]);
    assert_eq!(r.cursor(), p(2, 5));
    assert_eq!(lists(&r.ops()), 0, "the marker's header proves the cut");
    assert!(out.snapshot_put.is_some(), "a paged cell is snapshotted");
    r.assert_type1();
}

#[tokio::test]
async fn fenced_owner_tail_never_emitted_paged() {
    let mut r = bootstrapped().await;
    let c = r.cell.clone();
    r.kit().takeover_paged(&c);
    // The fenced owner of epoch 1 writes TXID 4 after the successor's
    // marker at 4: never history.
    let z = r
        .kit()
        .zombie_put(&c, 1, "INSERT INTO t VALUES (99, 'phantom')");
    r.exec("INSERT INTO t VALUES (3, 'c')");
    let n = r.notes();
    let out = r.run(n).await;
    assert_eq!(r.cursor(), p(2, 5));
    assert!(versions(&out).iter().all(|v| v.2 != "[99]"));
    assert!(!out.pending.iter().any(|so| so.obj == z), "below the head");
    r.assert_type1();
}

#[tokio::test]
async fn snapshot_epoch_restart_collapses_tail_into_one_diff() {
    let mut r = bootstrapped().await;
    // Epoch 1 writes 4 and 5, which the next activation restores; it
    // opens a snapshot epoch with its first write folded in (D1).
    let t4 = r.exec("UPDATE t SET v = 'a2' WHERE id = 1");
    let t5 = r.exec("DELETE FROM t WHERE id = 2");
    let c = r.cell.clone();
    r.kit()
        .takeover_snapshot(&c, Some("INSERT INTO t VALUES (3, 'c')"), false);
    r.exec("INSERT INTO t VALUES (4, 'd')");
    let n = r.notes();
    let out = r.run(n).await;
    // 4 and 5 cannot be proven (epoch 2 proves no cut): dropped into the
    // opener's net change at (2, 1).
    assert_eq!(
        versions(&out),
        vec![
            (p(2, 1), "c".into(), "[3]".into()),
            (p(2, 1), "d".into(), "[2]".into()),
            (p(2, 1), "u".into(), "[1]".into()),
            (p(2, 2), "c".into(), "[4]".into()),
        ]
    );
    assert_eq!(r.cursor(), p(2, 2));
    assert_eq!(out.stats.dropped, 2);
    // dropped_keys_not_pended
    assert!(out.pending.is_empty(), "{:?}", out.pending);
    let _ = (t4, t5);
    r.assert_type1();
}

#[tokio::test]
async fn fenced_owner_tail_never_emitted_snapshot_fleet_opener() {
    let mut r = bootstrapped().await;
    let c = r.cell.clone();
    // Fleet mode: the opener is an L1 1-1 (D15).
    r.kit().takeover_snapshot(&c, None, true);
    let z = r
        .kit()
        .zombie_put(&c, 1, "INSERT INTO t VALUES (99, 'phantom')");
    let n = r.notes();
    let out = r.run(n).await;
    assert!(versions(&out).iter().all(|v| v.2 != "[99]"));
    assert_eq!(r.cursor(), p(2, 1));
    assert!(
        !out.pending.iter().any(|so| so.obj == z),
        "dropped, not pended"
    );
    r.assert_type1();
}

#[tokio::test]
async fn own_json_read_after_gets_racing_a_takeover() {
    let mut r = bootstrapped().await;
    r.exec("INSERT INTO t VALUES (3, 'c')");
    let n = r.notes();
    // Between the GET of TXID 4 and the own.json read, a successor takes
    // over (its restore includes 4) and opens a paged epoch.
    let kit = r.kit.clone();
    let c = r.cell.clone();
    r.spy.before_own.lock().unwrap().push(Box::new(move || {
        kit.lock().unwrap().takeover_paged(&c);
    }));
    let out = r.run(n).await;
    assert_eq!(out.failed, None);
    // own.json says 2: 4 is proven only through epoch 2's cut (a replan
    // lists epoch 2 and finds the marker).
    assert!(out.stats.replans >= 1, "{:?}", out.stats);
    assert_eq!(r.cursor(), p(2, 5));
    let ops = r.ops();
    let first_own = ops.iter().position(|o| *o == IoOp::Own).unwrap();
    assert!(ops[..first_own].contains(&IoOp::Get(Obj {
        epoch: 1,
        level: 0,
        min: 4,
        max: 4
    })));
    r.assert_type1();
}

#[tokio::test]
async fn own_json_read_after_gets_racing_a_zombie() {
    let mut r = bootstrapped().await;
    let c = r.cell.clone();
    r.kit().takeover_paged(&c);
    let _ = r.notes(); // the marker's notification is late
    let z = r
        .kit()
        .zombie_put(&c, 1, "INSERT INTO t VALUES (99, 'phantom')");
    let n = r.notes();
    let out = r.run(n).await;
    assert!(versions(&out).iter().all(|v| v.2 != "[99]"));
    assert_eq!(r.cursor(), p(2, 4), "listed the marker, moved into epoch 2");
    assert!(!out.pending.iter().any(|so| so.obj == z));
    r.assert_type1();
}

#[tokio::test]
async fn rebuild_without_snapshot_from_celld_chain_emits_nothing() {
    let mut r = bootstrapped().await;
    // The state is lost.
    let ck = r.ckpt.as_mut().unwrap();
    ck.snapshot = None;
    ck.replay.clear();
    r.exec("INSERT INTO t VALUES (3, 'c')");
    let n = r.notes();
    let out = r.run(n).await;
    assert!(out.stats.rebuilt);
    assert_eq!(versions(&out), vec![(p(1, 4), "c".into(), "[3]".into())]);
    assert!(lists(&r.ops()) > 0, "a rebuild lists the cursor's epoch");
    r.assert_type1();
}

#[tokio::test]
async fn snapshot_written_after_snapshot_every_objects_and_restored() {
    let mut r = Runner::new();
    r.settings.snapshot_every = 3;
    r.exec("INSERT INTO t VALUES (1, 'a')");
    let n = r.notes();
    let out = r.run(n).await;
    assert_eq!(out.snapshot_put, None);
    assert_eq!(out.ckpt.as_ref().unwrap().replay.len(), 2);
    r.exec("INSERT INTO t VALUES (2, 'b')");
    r.exec("INSERT INTO t VALUES (3, 'c')");
    let n = r.notes();
    let out = r.run(n).await;
    assert_eq!(out.snapshot_put, Some(p(1, 4)));
    let ck = out.ckpt.clone().unwrap();
    assert_eq!((ck.snapshot, ck.replay.len()), (Some(p(1, 4)), 0));
    r.ops();
    // The next run restores from the snapshot: no replay GETs.
    r.exec("INSERT INTO t VALUES (4, 'd')");
    let n = r.notes();
    let out = r.run(n).await;
    assert_eq!(out.stats.snapshot_gets, 1);
    assert_eq!(out.stats.gets, 1, "only the new object");
    assert_eq!(versions(&out), vec![(p(1, 5), "c".into(), "[4]".into())]);
    r.assert_type1();
}

#[tokio::test]
async fn snapshot_404_replans_as_missing() {
    let mut r = Runner::new();
    r.settings.snapshot_every = 0;
    r.exec("INSERT INTO t VALUES (1, 'a')");
    let n = r.notes();
    let out = r.run(n).await;
    let snap = out.snapshot_put.expect("snapshot");
    r.snaps.delete(&r.cell, snap).await.unwrap();
    assert!(r.snaps.get(&r.cell, snap).await.unwrap().is_none());
    let _ = &r.snaps_store;
    r.exec("UPDATE t SET v = 'a2' WHERE id = 1");
    let n = r.notes();
    let out = r.run(n).await;
    assert_eq!(out.failed, None);
    assert!(out.stats.state_lost && out.stats.rebuilt, "{:?}", out.stats);
    assert_eq!(versions(&out), vec![(p(1, 3), "u".into(), "[1]".into())]);
    r.assert_type1();
}

#[tokio::test]
async fn resync_after_epoch_gc_diffs_restored_state() {
    let mut r = Runner::new();
    r.settings.snapshot_every = 0;
    r.exec("INSERT INTO t VALUES (1, 'a')");
    r.exec("INSERT INTO t VALUES (2, 'b')");
    let n = r.notes();
    r.run(n).await;
    // Unseen writes, a snapshot activation, then epoch 1 is GC'd.
    r.exec("DELETE FROM t WHERE id = 1");
    let c = r.cell.clone();
    r.kit().takeover_snapshot(&c, None, false);
    r.kit().gc_epoch(&c, 1);
    let n: Vec<SizedObj> = r
        .notes()
        .into_iter()
        .filter(|so| so.obj.epoch == 2)
        .collect();
    let out = r.run(n).await;
    assert_eq!(versions(&out), vec![(p(2, 1), "d".into(), "[1]".into())]);
    assert!(!out.stats.resync_live_keys);
    r.assert_type1();
}

#[tokio::test]
async fn resync_without_state_uses_live_keys() {
    let mut r = bootstrapped().await;
    r.exec("DELETE FROM t WHERE id = 1");
    let c = r.cell.clone();
    r.kit()
        .takeover_snapshot(&c, Some("INSERT INTO t VALUES (3, 'c')"), false);
    r.kit().gc_epoch(&c, 1);
    // ... and the state is lost too.
    let ck = r.ckpt.as_mut().unwrap();
    ck.snapshot = None;
    ck.replay.clear();
    let n: Vec<SizedObj> = r
        .notes()
        .into_iter()
        .filter(|so| so.obj.epoch == 2)
        .collect();
    let out = r.run(n).await;
    assert_eq!(out.failed, None);
    assert!(out.stats.resync_live_keys, "{:?}", out.stats);
    let v = versions(&out);
    assert!(v.contains(&(p(2, 1), "d".into(), "[1]".into())), "{v:?}");
    assert!(v.contains(&(p(2, 1), "u".into(), "[2]".into())), "{v:?}");
    assert!(v.contains(&(p(2, 1), "u".into(), "[3]".into())), "{v:?}");
    r.assert_type1();
}

#[tokio::test]
async fn cap_truncation_leaves_pending_keys_and_next_run_continues() {
    let mut r = bootstrapped().await;
    r.budget = Budget::new(
        1 << 30,
        CellCaps {
            max_objects: 2,
            ..CellCaps::default()
        },
    );
    for i in 3..8 {
        r.exec(&format!("INSERT INTO t VALUES ({i}, 'x')"));
    }
    let n = r.notes();
    let out = r.run(n).await;
    assert!(out.stats.truncated);
    assert_eq!(r.cursor(), p(1, 5));
    assert_eq!(out.pending.len(), 3);
    r.assert_type1();
    let out = r.run(Vec::new()).await;
    assert_eq!(r.cursor(), p(1, 7));
    assert_eq!(out.pending.len(), 1);
    let out = r.run(Vec::new()).await;
    assert_eq!(r.cursor(), r.head());
    assert!(out.pending.is_empty());
    r.assert_type1();
}

#[tokio::test]
async fn row_cap_stops_after_the_step_that_reaches_it() {
    let mut r = bootstrapped().await;
    r.budget = Budget::new(
        1 << 30,
        CellCaps {
            max_rows: 2,
            ..CellCaps::default()
        },
    );
    for i in 3..7 {
        r.exec(&format!("INSERT INTO t VALUES ({i}, 'x')"));
    }
    let n = r.notes();
    let out = r.run(n).await;
    assert_eq!(versions(&out).len(), 2);
    assert_eq!(r.cursor(), p(1, 5));
    assert_eq!(out.pending.len(), 2);
    r.run(Vec::new()).await;
    assert_eq!(r.cursor(), r.head());
    r.assert_type1();
}

#[tokio::test]
async fn object_404_pends_cell_and_drops_the_gone_key() {
    let mut r = bootstrapped().await;
    let gone = r.exec("INSERT INTO t VALUES (3, 'c')");
    let c = r.cell.clone();
    r.kit().delete(&c, &gone);
    let n = r.notes();
    let out = r.run(n).await;
    assert!(out.failed.is_some());
    assert!(out.rows.is_empty());
    assert_eq!(r.cursor(), p(1, 3), "cursor unchanged");
    assert!(out.pending.is_empty(), "a gone key is not pended");
}

#[tokio::test]
async fn get_error_leaves_cursor_and_pends_keys() {
    struct Broken;
    #[async_trait]
    impl CellSource for Broken {
        async fn list(&self, _: &str, _: &ListReq) -> Result<Listing> {
            anyhow::bail!("down")
        }
        async fn get(&self, _: &str, _: &Obj) -> Result<Option<Bytes>> {
            anyhow::bail!("down")
        }
        async fn get_head(&self, _: &str, _: &Obj) -> Result<Option<Bytes>> {
            anyhow::bail!("down")
        }
        async fn own_epoch(&self, _: &str) -> Result<Option<u64>> {
            anyhow::bail!("down")
        }
    }
    let r = bootstrapped().await;
    r.exec("INSERT INTO t VALUES (3, 'c')");
    let n = r.notes();
    let log = Log::default();
    let input = CellInput {
        cell: &r.cell,
        ckpt: r.ckpt.as_ref(),
        notified: &n,
        planned_at_us: PLANNED_AT,
    };
    let io = CellIo {
        source: &Broken,
        snapshots: &r.snaps,
        lake: &log,
        budget: &r.budget,
    };
    let out = process_cell(&input, &io, &r.settings).await;
    assert!(out.failed.is_some());
    assert_eq!(out.ckpt, r.ckpt);
    assert_eq!(out.pending, n);
}

#[tokio::test]
async fn own_missing_parks_awaiting_opener_with_keys_pending() {
    let mut r = bootstrapped().await;
    r.exec("INSERT INTO t VALUES (3, 'c')");
    let c = r.cell.clone();
    {
        let kit = r.kit();
        futures::executor::block_on(object_store::ObjectStore::delete(
            kit.store.as_ref(),
            &object_store::path::Path::from(format!("cells/{c}/own.json")),
        ))
        .unwrap();
    }
    let n = r.notes();
    let out = r.run(n.clone()).await;
    assert_eq!(out.parked, Some(ParkReason::AwaitingOpener));
    assert!(out.rows.is_empty());
    assert_eq!(r.cursor(), p(1, 3));
    assert_eq!(out.pending, n);
}

#[tokio::test]
async fn first_sight_in_paged_epoch_bootstraps_and_snapshots() {
    let mut r = Runner::new();
    r.exec("INSERT INTO t VALUES (1, 'a')");
    let c = r.cell.clone();
    r.kit().l9(&c);
    r.kit().takeover_paged(&c);
    r.exec("INSERT INTO t VALUES (2, 'b')");
    // Only the paged epoch's keys are notified: the chain is listed.
    let n: Vec<SizedObj> = r
        .notes()
        .into_iter()
        .filter(|so| so.obj.epoch == 2)
        .collect();
    let out = r.run(n).await;
    assert_eq!(out.failed, None);
    assert_eq!(r.cursor(), p(2, 4));
    assert_eq!(
        versions(&out),
        vec![
            (p(1, 2), "r".into(), "[1]".into()),
            (p(2, 4), "c".into(), "[2]".into()),
        ]
    );
    assert!(
        out.snapshot_put.is_some(),
        "paged: snapshotted on first sight"
    );
    r.assert_type1();
}

#[tokio::test]
async fn l1_fold_and_drain_straddle_apply_exactly() {
    let mut r = bootstrapped().await;
    let c = r.cell.clone();
    // Bundle rows folded into an L1, then a drain L0 from the replica's
    // position straddling it.
    for i in 3..6 {
        r.kit()
            .capture(&c, &format!("INSERT INTO t VALUES ({i}, 'x')"));
    }
    let l1 = r.kit().fold_l1_next(&c);
    r.kit().capture(&c, "UPDATE t SET v = 'y' WHERE id = 3");
    let d = r.kit().drain_l0_from(&c, None);
    assert_eq!((l1.min, l1.max, d.min, d.max), (1, 6, 4, 7));
    let n = r.notes();
    let out = r.run(n).await;
    assert_eq!(r.cursor(), p(1, 7));
    // Finest grain: the L1, then the straddling drain from 6.
    let at: BTreeSet<Pos> = versions(&out).iter().map(|v| v.0).collect();
    assert_eq!(at, BTreeSet::from([p(1, 6), p(1, 7)]));
    assert_eq!(lists(&r.ops()), 0);
    r.assert_type1();
}

#[tokio::test]
async fn object_source_lists_dirs_offsets_and_headers() {
    let r = bootstrapped().await;
    let c = r.cell.clone();
    r.kit().takeover_paged(&c);
    r.exec("INSERT INTO t VALUES (3, 'c')");
    let src = ObjectCellSource::new(r.kit().store.clone(), "");
    let dirs = src.list(&c, &ListReq::EpochDirs).await.unwrap();
    assert_eq!(dirs.epochs, vec![1, 2]);
    let l0 = src
        .list(
            &c,
            &ListReq::Level {
                epoch: 1,
                level: 0,
                start_after: Some(1),
            },
        )
        .await
        .unwrap();
    let got: Vec<(u64, u64)> = l0.objs.iter().map(|so| (so.obj.min, so.obj.max)).collect();
    assert_eq!(got, vec![(2, 2), (3, 3)]);
    assert!(l0.objs.iter().all(|so| so.size > 0));
    let m = Obj {
        epoch: 2,
        level: 0,
        min: 4,
        max: 4,
    };
    let h = src.get_head(&c, &m).await.unwrap().unwrap();
    assert_eq!(h.len(), 100);
    assert_eq!(src.own_epoch(&c).await.unwrap(), Some(2));
    let missing = Obj {
        min: 9,
        max: 9,
        ..m
    };
    assert!(src.get(&c, &missing).await.unwrap().is_none());
}
