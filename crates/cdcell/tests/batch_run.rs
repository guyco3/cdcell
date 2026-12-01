// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! `run_once` end to end (design §3.1): a fake celld writing real LTX
//! ([`cell_kit`]) → [`MemBroker`] → plan / stage / commit / finish →
//! [`MemLake`], with the state prefix on a [`FaultyStore`].
//!
//! Checked after every run: the type-1 view of the change log equals the
//! owner's lineage at the committed cursor, no row is committed twice, and
//! the progress table agrees with the data (consistent read, §1.1).

#[path = "common/cell_kit.rs"]
mod cell_kit;
#[path = "common/store.rs"]
mod store;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use cdcell::batch::cell::{ObjectCellSource, ObjectSnapshots};
use cdcell::batch::obj::Pos;
use cdcell::batch::partition::partition_of;
use cdcell::batch::run::{run_once, RunIo, RunReport, RunSettings};
use cdcell::batch::state::{Lease, LeaseTry, SegLimits, State};
use cdcell::broker::{MemBroker, Note};
use cdcell::iceberg_out::{OutRow, OutValue};
use cdcell::lake::layout;
use cdcell::lake::mem::{Fault, MemLake};
use cdcell::lake::{Lake, TableName};
use cdcell::source::Store;
use cell_kit::{Kit, Rows};
use store::{CrashMode, FaultyStore, OpKind};

const SCRIPT: &str = "app";

struct H {
    kit: Kit,
    faulty: Arc<FaultyStore>,
    state: State,
    lake: MemLake,
    broker: MemBroker,
    s: RunSettings,
    cells: Vec<String>,
}

fn s(r: &OutRow, c: &str) -> String {
    match r.get(c) {
        Some(OutValue::Str(v)) => v.clone(),
        Some(OutValue::Long(v)) => v.to_string(),
        _ => String::new(),
    }
}

fn l(r: &OutRow, c: &str) -> u64 {
    match r.get(c) {
        Some(OutValue::Long(v)) => *v as u64,
        _ => panic!("{c} missing in {r:?}"),
    }
}

impl H {
    fn new(p: u32) -> H {
        let faulty = FaultyStore::new();
        let store = Store::new(faulty.clone(), "");
        let mut s = RunSettings {
            p,
            script: SCRIPT.into(),
            owner: "runner-a".into(),
            lease_ttl: Duration::from_secs(60),
            seg: SegLimits {
                max_cells: 4,
                merge_below: 1,
            },
            ..RunSettings::default()
        };
        s.cell.script = SCRIPT.into();
        H {
            kit: Kit::new(),
            faulty,
            state: State::new(store),
            lake: MemLake::new(),
            broker: MemBroker::new(),
            s,
            cells: Vec::new(),
        }
    }

    fn create(&mut self, n: usize) {
        for i in 0..n {
            let c = self.kit.create(&format!("shop-{}-{i}", self.cells.len()));
            self.cells.push(c);
        }
    }

    /// Some writes to every cell (inserts, an update, a delete).
    fn write(&mut self, round: u32) {
        for c in self.cells.clone() {
            let base = round * 10;
            self.kit
                .exec(&c, &format!("INSERT INTO t VALUES ({base}, 'a{round}')"));
            self.kit.exec(
                &c,
                &format!("INSERT INTO t VALUES ({}, 'b{round}')", base + 1),
            );
            self.kit.exec(
                &c,
                &format!("UPDATE t SET v = 'u{round}' WHERE id = {base}"),
            );
            if round > 0 {
                self.kit
                    .exec(&c, &format!("DELETE FROM t WHERE id = {}", base - 9));
            }
        }
    }

    fn publish(&mut self) {
        for (k, size) in self.kit.take_keys() {
            self.broker.publish(Note::new(k, size));
        }
    }

    async fn run(&self) -> Result<RunReport> {
        let source = ObjectCellSource::new(self.kit.store.clone(), "");
        let snaps = ObjectSnapshots::from_store(self.state.store().clone());
        run_once(
            &self.s,
            RunIo {
                state: &self.state,
                source: &source,
                snapshots: &snaps,
                lake: &self.lake,
                broker: &self.broker,
                stop: None,
            },
        )
        .await
    }

    fn table(&self) -> TableName {
        layout::change_table(SCRIPT, "Shop", "t")
    }

    fn rows(&self) -> Vec<OutRow> {
        self.lake.rows(&self.table())
    }

    fn progress(&self) -> Vec<OutRow> {
        self.lake.rows(&layout::progress_table(SCRIPT))
    }

    /// Type 1 of the committed change log for `cell`.
    fn type1(&self, cell: &str) -> Rows {
        let mut latest: BTreeMap<String, (Pos, String, String)> = BTreeMap::new();
        for r in self.rows().iter().filter(|r| s(r, "__cell_id") == cell) {
            let p = Pos {
                epoch: l(r, "__epoch"),
                txid: l(r, "__txid"),
            };
            let k = s(r, "__key");
            if latest.get(&k).is_none_or(|e| e.0 <= p) {
                latest.insert(k, (p, s(r, "__op"), s(r, "v")));
            }
        }
        latest
            .into_iter()
            .filter(|(_, (_, op, _))| op != "d")
            .map(|(k, (_, _, v))| (k, v))
            .collect()
    }

    async fn cursor(&self, cell: &str) -> Option<Pos> {
        let k = partition_of(cell, self.s.p);
        self.state
            .checkpoint(k, self.s.seg)
            .get(&[cell.to_string()])
            .await
            .unwrap()
            .get(cell)
            .and_then(|c| c.cursor)
    }

    /// The newest progress row of each cell: (batch, pos).
    fn progress_heads(&self) -> BTreeMap<String, (u64, Pos)> {
        let mut out: BTreeMap<String, (u64, Pos)> = BTreeMap::new();
        for r in self.progress() {
            let b = l(&r, "batch");
            let p = Pos {
                epoch: l(&r, "_epoch"),
                txid: l(&r, "_txid"),
            };
            let c = s(&r, "_cell_id");
            if out.get(&c).is_none_or(|e| e.0 < b) {
                out.insert(c, (b, p));
            }
        }
        out
    }

    /// Every invariant: type 1 equals the lineage at the cursor (which is
    /// the owner's head once everything is processed), no duplicate row,
    /// consistent read against the progress table.
    async fn check(&self, caught_up: bool) {
        let rows = self.rows();
        let mut seen = BTreeSet::new();
        for r in &rows {
            let id = (
                s(r, "__cell_id"),
                s(r, "__key"),
                l(r, "__epoch"),
                l(r, "__txid"),
                s(r, "__op"),
            );
            assert!(seen.insert(id.clone()), "duplicate row {id:?}");
        }
        let heads = self.progress_heads();
        for c in &self.cells {
            let cur = self.cursor(c).await;
            if caught_up {
                assert_eq!(cur, Some(self.kit.head(c)), "{c} not caught up");
            }
            let Some(cur) = cur else { continue };
            let want = self.kit.history(c).get(&cur).expect("lineage point");
            assert_eq!(&self.type1(c), want, "type 1 of {c} at {cur:?}");
            // consistent read: the progress row is the cursor and bounds
            // every row of the cell
            let (_, p) = heads.get(c).expect("a progress row");
            assert_eq!(*p, cur, "{c}: progress row != checkpoint");
            for r in rows.iter().filter(|r| s(r, "__cell_id") == *c) {
                let at = Pos {
                    epoch: l(r, "__epoch"),
                    txid: l(r, "__txid"),
                };
                assert!(at <= *p, "{c}: row at {at:?} above progress {p:?}");
            }
        }
    }

    /// State writes other than the lease since op `from`.
    fn state_writes_since(&self, from: usize) -> Vec<String> {
        self.faulty
            .ops_since(from)
            .into_iter()
            .filter(|o| o.kind.is_write() && o.key != "_cdcell/lease.json")
            .map(|o| format!("{:?} {}", o.kind, o.key))
            .collect()
    }
}

fn seqs(r: &RunReport) -> Vec<u64> {
    r.committed().map(|b| b.seq).collect()
}

#[tokio::test]
async fn run_once_end_to_end_type1_equals_oracle() {
    let mut h = H::new(1);
    h.create(3);
    h.write(0);
    h.publish();
    let r = h.run().await.unwrap();
    assert_eq!(seqs(&r), vec![1]);
    assert_eq!(h.broker.unacked(), 0, "acked after the keys files");
    h.check(true).await;
    let b = &r.batches[0];
    assert_eq!((b.cells, b.advanced, b.failed), (3, 3, 0));
    assert!(h.rows().iter().any(|r| s(r, "__op") == "u"));

    h.write(1);
    h.publish();
    let r = h.run().await.unwrap();
    assert_eq!(seqs(&r), vec![2]);
    h.check(true).await;
    assert!(h.rows().iter().any(|r| s(r, "__op") == "d"));
    // the progress table holds one row per cell per batch
    let p = h.progress();
    assert_eq!(p.len(), 6);
    assert!(p.iter().all(|r| [1, 2].contains(&l(r, "batch"))));
    // every row carries the batch's planned_at
    let ingested: BTreeSet<String> = h.rows().iter().map(|r| s(r, "__ingested_at")).collect();
    assert!(!ingested.is_empty());
}

#[tokio::test]
async fn consistent_read_invariant() {
    let mut h = H::new(2);
    h.create(4);
    for round in 0..4 {
        h.write(round);
        h.publish();
        h.run().await.unwrap();
        h.check(true).await;
        // every committed seq has a fence head that names it
        let head = h
            .lake
            .fence_head(&layout::fence_table(SCRIPT))
            .await
            .unwrap();
        assert_eq!(head.last_committed(), Some(round as u64 + 1));
    }
}

#[tokio::test]
async fn idle_run_is_a_no_op() {
    let mut h = H::new(2);
    h.create(2);
    h.write(0);
    h.publish();
    h.run().await.unwrap();
    let commits = h.lake.commits();
    let ops = h.faulty.op_count();
    let r = h.run().await.unwrap();
    assert!(r.batches.is_empty(), "{r:?}");
    assert_eq!(h.lake.commits(), commits, "no lake commit");
    assert_eq!(h.state_writes_since(ops), Vec::<String>::new());
    // noise only (own.json, a test event's absence): still idle, acked
    h.broker
        .publish(Note::new(format!("cells/{}/own.json", h.cells[0]), 10));
    let r = h.run().await.unwrap();
    assert!(r.batches.is_empty());
    assert_eq!(h.broker.unacked(), 0);
    assert_eq!(h.lake.commits(), commits);
}

#[tokio::test]
async fn ambiguous_take_and_commit_lost_response_finish_exactly_once() {
    let mut h = H::new(1);
    h.create(2);
    h.write(0);
    h.publish();
    // take: applied, response lost; commit: applied, response lost
    h.lake.fail_next_commit(Fault::LostResponse);
    h.lake.fail_next_commit(Fault::LostResponse);
    let r = h.run().await.unwrap();
    assert_eq!(seqs(&r), vec![1]);
    assert_eq!(h.lake.commits(), 2, "one take, one batch");
    h.check(true).await;
    // a lost request is resent once
    h.write(1);
    h.publish();
    h.lake.fail_next_commit(Fault::LostResponse);
    h.lake.fail_next_commit(Fault::LostRequest);
    let r = h.run().await.unwrap();
    assert_eq!(seqs(&r), vec![2]);
    h.check(true).await;
}

#[tokio::test]
async fn rerun_after_crash_at_commit_finishes_exactly_once() {
    let mut h = H::new(1);
    h.create(2);
    h.write(0);
    h.publish();
    // the commit applies but the response is lost, then the process dies
    // before the checkpoint is written
    h.lake.fail_next_commit(Fault::LostResponse);
    h.lake.fail_next_commit(Fault::LostResponse);
    h.faulty
        .fail_next(Some(OpKind::PutCreate), "*/checkpoint.json", 1);
    assert!(h.run().await.is_err());
    assert_eq!(h.broker.unacked(), 0, "keys were durable before the crash");
    let rows = h.rows().len();
    assert!(rows > 0, "the batch is committed");
    assert_eq!(h.cursor(&h.cells[0]).await, None, "not finished");

    let r = h.run().await.unwrap();
    assert_eq!(r.rolled_forward, Some(1));
    assert!(r.batches.is_empty(), "nothing new: {r:?}");
    assert_eq!(h.rows().len(), rows, "nothing committed twice");
    h.check(true).await;

    // and the next batch continues from the rolled-forward cursors
    h.write(1);
    h.publish();
    let r = h.run().await.unwrap();
    assert_eq!(seqs(&r), vec![2]);
    assert_eq!(r.rolled_forward, None);
    h.check(true).await;
}

#[tokio::test]
async fn crash_before_commit_keys_carried_to_next_run() {
    let mut h = H::new(2);
    h.create(3);
    h.write(0);
    h.publish();
    // the run dies writing commit.json: the batch did not happen
    h.faulty
        .fail_next(Some(OpKind::PutCreate), "*/commit.json", 1);
    assert!(h.run().await.is_err());
    assert!(h.rows().is_empty());
    assert_eq!(h.broker.unacked(), 0, "acked: the keys are in keys files");
    // the next run merges the abandoned keys files under a new seq
    let r = h.run().await.unwrap();
    assert_eq!(seqs(&r), vec![2]);
    h.check(true).await;
    // and a later run does not merge them again
    let r = h.run().await.unwrap();
    assert!(r.batches.is_empty(), "{r:?}");
}

#[tokio::test]
async fn multi_partition_p4() {
    let mut h = H::new(4);
    h.create(16);
    h.write(0);
    h.publish();
    let r = h.run().await.unwrap();
    assert_eq!(seqs(&r), vec![1]);
    let parts: BTreeSet<u32> = h.cells.iter().map(|c| partition_of(c, 4)).collect();
    assert_eq!(parts.len(), 4, "the cells cover every partition");
    // one task per partition: files b1-t<k>-…
    let tasks: BTreeSet<String> = h
        .lake
        .files()
        .iter()
        .filter(|f| f.contains("/b1-t"))
        .map(|f| f.rsplit('/').next().unwrap()[..5].to_string())
        .collect();
    assert_eq!(tasks.len(), 4, "{tasks:?}");
    h.check(true).await;
    h.write(1);
    h.publish();
    h.run().await.unwrap();
    h.check(true).await;
}

#[tokio::test]
async fn pending_keys_carried_across_runs() {
    let mut h = H::new(2);
    h.s.batch_cells = 2;
    h.s.max_batches = 1;
    h.create(5);
    h.write(0);
    h.publish();
    let r = h.run().await.unwrap();
    assert_eq!(r.batches[0].deferred, 3);
    assert_eq!(r.batches[0].advanced, 2);
    h.check(false).await;
    // no new notifications: the pending sets carry the rest
    let r = h.run().await.unwrap();
    assert_eq!(r.batches[0].advanced, 2);
    h.check(false).await;
    let r = h.run().await.unwrap();
    assert_eq!(r.batches[0].advanced, 1);
    h.check(true).await;
    let r = h.run().await.unwrap();
    assert!(r.batches.is_empty(), "{r:?}");
}

#[tokio::test]
async fn outage_backlog_splits_into_sequential_batches() {
    let mut h = H::new(2);
    h.s.batch_cells = 2;
    h.create(5);
    h.write(0);
    h.publish();
    let r = h.run().await.unwrap();
    assert_eq!(seqs(&r), vec![1, 2, 3]);
    h.check(true).await;
}

#[tokio::test]
async fn second_concurrent_runner_blocked_by_lease() {
    let mut h = H::new(1);
    h.create(1);
    h.write(0);
    h.publish();
    let other = match Lease::try_acquire(h.state.store(), "runner-b", Duration::from_secs(60))
        .await
        .unwrap()
    {
        LeaseTry::Acquired(l) => l,
        LeaseTry::Held { .. } => panic!("lease free"),
    };
    let r = h.run().await.unwrap();
    assert_eq!(r.blocked_by.as_deref(), Some("runner-b"));
    assert!(r.batches.is_empty());
    assert_eq!(h.broker.drains(), 0, "a blocked run does not drain");
    assert_eq!(h.lake.commits(), 0);
    other.release().await.unwrap();
    let r = h.run().await.unwrap();
    assert_eq!(seqs(&r), vec![1]);
    h.check(true).await;
}

#[tokio::test]
async fn takeover_after_foreign_fence_take_keeps_last_batch() {
    let mut h = H::new(1);
    h.create(1);
    h.write(0);
    h.publish();
    h.run().await.unwrap();
    // a new holder takes the fence behind our back (a stale lease)
    let fence = layout::fence_table(SCRIPT);
    let head = h.lake.fence_head(&fence).await.unwrap();
    h.lake
        .take_fence(&fence, &head, 42, "intruder")
        .await
        .unwrap();
    h.write(1);
    h.publish();
    // the intruder's take copied last-batch, so the next run rolls
    // nothing forward twice, takes the fence back and commits seq 2
    let r = h.run().await.unwrap();
    assert_eq!(seqs(&r), vec![2]);
    h.check(true).await;
}

/// A crash at every state-store op of one batch, then reruns until done:
/// the same invariants (a small sweep; the full one is PR 7d).
#[tokio::test]
async fn crash_at_every_op_of_one_batch_converges() {
    let probe = {
        let mut h = H::new(2);
        h.create(3);
        h.write(0);
        h.publish();
        h.run().await.unwrap();
        h.faulty.op_count()
    };
    for n in 0..probe {
        for mode in [CrashMode::Before, CrashMode::After] {
            let mut h = H::new(2);
            h.create(3);
            h.write(0);
            h.publish();
            h.faulty.crash_at(n, mode);
            let _ = h.run().await;
            h.faulty.heal();
            let mut done = false;
            for _ in 0..4 {
                h.run()
                    .await
                    .unwrap_or_else(|e| panic!("crash at {n} {mode:?}: rerun: {e:#}"));
                if h.broker.unacked() == 0 {
                    done = true;
                }
            }
            assert!(done);
            h.check(true).await;
        }
    }
}

#[tokio::test]
async fn redelivered_keys_drop_the_batch_then_idle() {
    let mut h = H::new(1);
    h.create(2);
    h.write(0);
    let keys = h.kit.take_keys();
    for (k, size) in &keys {
        h.broker.publish(Note::new(k.clone(), *size));
    }
    h.run().await.unwrap();
    let commits = h.lake.commits();
    // the broker redelivers everything (at least once)
    for (k, size) in &keys {
        h.broker.publish(Note::new(k.clone(), *size));
    }
    let r = h.run().await.unwrap();
    assert_eq!(r.batches.len(), 1);
    assert!(!r.batches[0].committed, "nothing changed: {r:?}");
    // only the run's fence take reached the lake
    assert_eq!(h.lake.commits(), commits + 1);
    let head = h
        .lake
        .fence_head(&layout::fence_table(SCRIPT))
        .await
        .unwrap();
    assert_eq!(head.last_committed(), Some(1));
    h.check(true).await;
    // the dropped plan is not picked up again
    let ops = h.faulty.op_count();
    let r = h.run().await.unwrap();
    assert!(r.batches.is_empty(), "{r:?}");
    assert_eq!(h.state_writes_since(ops), Vec::<String>::new());
}
