// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! The state prefix (`batch::state`): formats, create-only and CAS rules,
//! the lease, the segmented checkpoint (O(k) rewrites, crash safety),
//! snapshots, and the `Store` additions and `FaultyStore` they rely on.

#[path = "common/store.rs"]
mod store;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use cdcell::batch::obj::{Obj, Pos};
use cdcell::batch::plan::{GapMemo, ParkReason};
use cdcell::batch::state::snapshot::{self, snapshot_key};
use cdcell::batch::state::{
    self, sha256_hex, CellCkpt, CellKeys, Checkpoint, CommitJson, KeysFile, Lease, LeaseTry,
    RunPlan, SegLimits, SizedObj, State, UpdateOutcome, Write,
};
use cdcell::source::Store;
use object_store::path::Path;
use object_store::{ObjectStore, PutPayload};
use store::{glob_match, CrashMode, FaultyStore, OpKind};

fn faulty() -> (Arc<FaultyStore>, Store) {
    let f = FaultyStore::new();
    let s = Store::new(f.clone(), "");
    (f, s)
}

fn healthy(f: &FaultyStore) -> Store {
    Store::new(f.healthy(), "")
}

fn pos(epoch: u64, txid: u64) -> Pos {
    Pos { epoch, txid }
}

fn obj(epoch: u64, level: u32, min: u64, max: u64) -> Obj {
    Obj {
        epoch,
        level,
        min,
        max,
    }
}

fn ck(txid: u64) -> CellCkpt {
    CellCkpt {
        cursor: Some(pos(1, txid)),
        last_l0: Some(pos(1, txid)),
        ..Default::default()
    }
}

fn changes(
    cells: impl IntoIterator<Item = (String, Option<CellCkpt>)>,
) -> BTreeMap<String, Option<CellCkpt>> {
    cells.into_iter().collect()
}

fn small() -> SegLimits {
    SegLimits {
        max_cells: 8,
        merge_below: 3,
    }
}

async fn raw_put(s: &Store, key: &str, body: &str) {
    s.put(key, body.as_bytes().to_vec()).await.unwrap();
}

// ---- Store additions ----

#[tokio::test]
async fn list_after_skips_keys_at_or_before_and_sorts() {
    let s = Store::memory();
    for k in ["d/5", "d/1", "d/3", "d/4", "d/2", "e/1"] {
        raw_put(&s, k, "x").await;
    }
    assert_eq!(s.list_after("d", "d/3").await.unwrap(), vec!["d/4", "d/5"]);
    assert_eq!(s.list_after("d", "d/0").await.unwrap().len(), 5);
    assert!(s.list_after("d", "d/5").await.unwrap().is_empty());
}

#[tokio::test]
async fn list_dirs_returns_every_epoch() {
    let s = Store::memory();
    // Unpadded decimal dirs: string order is not numeric order.
    for e in [1u64, 2, 10, 9, 100, 1500] {
        raw_put(&s, &format!("cells/a/ltx/e{e}/0000/x.ltx"), "x").await;
    }
    raw_put(&s, "cells/a/ltx/retired.json", "x").await;
    let dirs = s.list_dirs("cells/a/ltx").await.unwrap();
    assert_eq!(dirs, vec!["e1", "e10", "e100", "e1500", "e2", "e9"]);
}

#[tokio::test]
async fn get_range_reads_a_prefix_and_clamps() {
    let s = Store::memory();
    raw_put(&s, "o", "0123456789").await;
    assert_eq!(&s.get_range("o", 0..4).await.unwrap().unwrap()[..], b"0123");
    assert_eq!(&s.get_range("o", 8..100).await.unwrap().unwrap()[..], b"89");
    assert!(s.get_range("missing", 0..4).await.unwrap().is_none());
}

#[tokio::test]
async fn from_url_memory_file_and_prefix() {
    let m = Store::from_url("memory:///state/x").unwrap();
    assert!(m.put_new("a", b"1".to_vec()).await.unwrap());
    assert_eq!(m.list("").await.unwrap(), vec!["a"]);

    let dir = std::env::temp_dir().join(format!("cdcell-state-{}", std::process::id()));
    let f = Store::from_url(&format!("file://{}", dir.display())).unwrap();
    assert!(f.put_new("k/v.json", b"1".to_vec()).await.unwrap());
    assert!(!f.put_new("k/v.json", b"2".to_vec()).await.unwrap());
    assert_eq!(&f.get("k/v.json").await.unwrap().unwrap()[..], b"1");
    // No If-Match on a local directory: CAS state refuses clearly.
    let (_, v) = f.get_versioned("k/v.json").await.unwrap().unwrap();
    assert!(f.put_if("k/v.json", b"3".to_vec(), v).await.is_err());
    std::fs::remove_dir_all(&dir).unwrap();

    assert!(Store::from_url("gs://b/x").is_err());
    assert!(Store::from_url("s3:///x").is_err());
}

// ---- layout, seq, create-only documents ----

#[tokio::test]
async fn layout_written_once_mismatch_refuses_to_run() {
    let st = State::new(Store::memory());
    assert_eq!(st.ensure_layout(16).await.unwrap().p, 16);
    assert_eq!(st.ensure_layout(16).await.unwrap().p, 16);
    let e = st.ensure_layout(32).await.unwrap_err().to_string();
    assert!(e.contains("P=16"), "{e}");
    assert!(st.ensure_layout(12).await.is_err());
    assert_eq!(st.layout().await.unwrap().unwrap().p, 16);
}

#[tokio::test]
async fn seq_allocation_create_only_one_wins() {
    let st = State::new(Store::memory());
    let plan = RunPlan {
        p: 4,
        tasks: 1,
        ..Default::default()
    };
    let a = st.allocate_seq(0, plan.clone()).await.unwrap().unwrap();
    assert_eq!(a.seq, 1);
    let b = st.allocate_seq(0, plan.clone()).await.unwrap().unwrap();
    assert_eq!(b.seq, 2);
    // Keys files under a seq dir do not confuse the listing.
    let kf = KeysFile {
        seq: 2,
        partition: 3,
        ..Default::default()
    };
    assert!(st.put_keys_file(&kf).await.unwrap());
    assert_eq!(st.run_plans_after(0).await.unwrap(), vec![1, 2]);
    assert_eq!(st.run_plans_after(1).await.unwrap(), vec![2]);
    assert!(st.run_plans_after(2).await.unwrap().is_empty());
    // The last committed batch is above every plan: start after it.
    assert_eq!(
        st.allocate_seq(7, plan.clone()).await.unwrap().unwrap().seq,
        8
    );

    // Two plans racing for the same seq: the other plan creates seq 9
    // between our LIST and our create-only PUT. We lose and stop.
    let (f, s) = faulty();
    let st = State::new(s);
    st.allocate_seq(7, plan.clone()).await.unwrap().unwrap();
    let n = f.op_count();
    let inner = f.healthy();
    let theirs = plan.clone();
    f.before_op(n + 1, move |_| {
        let other = State::new(Store::new(inner, ""));
        let won = futures::executor::block_on(other.allocate_seq(8, theirs)).unwrap();
        assert_eq!(won.unwrap().seq, 9);
    });
    assert!(st.allocate_seq(8, plan.clone()).await.unwrap().is_none());
    assert_eq!(f.ops()[n + 1].kind, OpKind::PutCreate);
    // The next attempt moves on to seq 10.
    assert_eq!(st.allocate_seq(8, plan).await.unwrap().unwrap().seq, 10);
    assert_eq!(st.run_plan(9).await.unwrap().unwrap().seq, 9);
}

#[tokio::test]
async fn run_plan_keys_files_commit_json_are_create_only() {
    let st = State::new(Store::memory());
    let mut cells = BTreeMap::new();
    cells.insert(
        "Shop:a".to_string(),
        CellKeys {
            from: Some(ck(5)),
            keys: vec![SizedObj {
                obj: obj(1, 0, 6, 9),
                size: 4096,
            }],
        },
    );
    cells.insert("Shop:new".to_string(), CellKeys::default());
    let kf = KeysFile {
        seq: 3,
        partition: 1,
        merged: vec![2],
        cells,
    };
    assert!(st.put_keys_file(&kf).await.unwrap());
    let mut other = kf.clone();
    other.cells.clear();
    assert!(!st.put_keys_file(&other).await.unwrap());
    assert_eq!(st.keys_file(3, 1).await.unwrap().unwrap(), kf);
    assert!(st.keys_file(3, 0).await.unwrap().is_none());

    assert!(!st.keys_merged(3, 1).await.unwrap());
    st.mark_keys_merged(3, 1).await.unwrap();
    st.mark_keys_merged(3, 1).await.unwrap();
    assert!(st.keys_merged(3, 1).await.unwrap());

    let c = CommitJson {
        seq: 3,
        partitions: BTreeMap::from([(1, "ab".into())]),
        fence_new_id: 42,
    };
    assert!(st.put_commit_json(&c).await.unwrap());
    let mut c2 = c.clone();
    c2.fence_new_id = 43;
    assert!(!st.put_commit_json(&c2).await.unwrap());
    assert_eq!(st.commit_json(3).await.unwrap().unwrap(), c);

    let plan = st
        .allocate_seq(0, RunPlan::default())
        .await
        .unwrap()
        .unwrap();
    assert!(!st
        .store()
        .put_new(&state::run_plan_key(plan.seq), b"{}".to_vec())
        .await
        .unwrap());
}

#[tokio::test]
async fn commit_json_hashes_partition_records() {
    let st = State::new(Store::memory());
    let staged = br#"{"version":1,"files":[]}"#.to_vec();
    assert!(st.put_staged(4, 2, staged.clone()).await.unwrap());
    assert!(!st.put_staged(4, 2, b"other".to_vec()).await.unwrap());
    let got = st.staged(4, 2).await.unwrap().unwrap();
    let c = CommitJson {
        seq: 4,
        partitions: BTreeMap::from([(2, sha256_hex(&got))]),
        fence_new_id: 1,
    };
    st.put_commit_json(&c).await.unwrap();
    let back = st.commit_json(4).await.unwrap().unwrap();
    assert_eq!(back.partitions[&2], sha256_hex(&staged));
    assert_eq!(back.partitions[&2].len(), 64);
}

#[tokio::test]
async fn unknown_versions_are_rejected() {
    let s = Store::memory();
    let st = State::new(s.clone());
    raw_put(&s, state::LAYOUT_KEY, r#"{"version":2,"p":16}"#).await;
    let e = st.ensure_layout(16).await.unwrap_err().to_string();
    assert!(e.contains("version 2"), "{e}");
    raw_put(&s, state::LAYOUT_KEY, r#"{"p":16}"#).await;
    assert!(st.ensure_layout(16).await.is_err());

    raw_put(
        &s,
        &state::keys_file_key(1, 0),
        r#"{"version":9,"seq":1,"partition":0,"cells":{}}"#,
    )
    .await;
    assert!(st.keys_file(1, 0).await.is_err());
    raw_put(&s, &state::commit_key(1), r#"{"version":0}"#).await;
    assert!(st.commit_json(1).await.is_err());
    raw_put(
        &s,
        &state::pending_key(0),
        r#"{"version":3,"seq":1,"cells":{}}"#,
    )
    .await;
    assert!(st.pending(0).await.is_err());
    assert!(st.update_pending(0, 2, |_| {}).await.is_err());
    raw_put(
        &s,
        state::LEASE_KEY,
        r#"{"version":2,"owner":"x","epoch":1,"expires_ms":0}"#,
    )
    .await;
    assert!(Lease::try_acquire(&s, "me", Duration::from_secs(1))
        .await
        .is_err());

    let c = Checkpoint::new(s.clone(), 0, small());
    raw_put(
        &s,
        &c.manifest_key(),
        r#"{"version":2,"seq":1,"partition":0,"segments":[]}"#,
    )
    .await;
    assert!(c.manifest().await.is_err());
    assert!(c
        .update(5, &changes([("a".into(), Some(ck(1)))]))
        .await
        .is_err());

    // A segment with an unknown version.
    let c = Checkpoint::new(s.clone(), 1, small());
    c.update(1, &changes([("a".into(), Some(ck(1)))]))
        .await
        .unwrap();
    let name = c.manifest().await.unwrap().unwrap().segments[0]
        .name
        .clone();
    let body = zstd::stream::encode_all(&br#"{"version":2,"cells":[]}"#[..], 3).unwrap();
    s.put(&c.segment_key(&name), body).await.unwrap();
    assert!(c.get(&["a".to_string()]).await.is_err());

    // A snapshot with an unknown version.
    let key = snapshot_key("a", pos(1, 1));
    s.put(&key, b"cdsnap\x00\x02junk".to_vec()).await.unwrap();
    assert!(snapshot::get_snapshot(&s, "a", pos(1, 1)).await.is_err());
    s.put(&key, b"not a snapshot".to_vec()).await.unwrap();
    assert!(snapshot::get_snapshot(&s, "a", pos(1, 1)).await.is_err());
}

// ---- pending ----

#[tokio::test]
async fn pending_cas_seq_guard_and_lost_race() {
    let (f, s) = faulty();
    let st = State::new(s);
    let key = |n| SizedObj {
        obj: obj(1, 0, n, n),
        size: 10,
    };
    assert_eq!(
        st.update_pending(0, 1, |c| {
            c.insert("a".into(), vec![key(1)]);
        })
        .await
        .unwrap(),
        Write::Written
    );
    // A stale finisher (lower or equal seq) writes nothing.
    assert_eq!(
        st.update_pending(0, 1, |c| c.clear()).await.unwrap(),
        Write::Stale { at: 1 }
    );
    assert_eq!(st.pending(0).await.unwrap().cells.len(), 1);

    // A concurrent writer lands between our read and our CAS: we lose the
    // race, reread, and apply our change on top of theirs.
    let start = f.op_count();
    let inner = f.healthy();
    f.before_op(start + 1, move |_| {
        let st = State::new(Store::new(inner, ""));
        futures::executor::block_on(st.update_pending(0, 2, |c| {
            c.insert("b".into(), vec![key(2)]);
        }))
        .unwrap();
    });
    assert_eq!(
        st.update_pending(0, 3, |c| {
            c.insert("c".into(), vec![key(3)]);
        })
        .await
        .unwrap(),
        Write::Written
    );
    let p = st.pending(0).await.unwrap();
    assert_eq!(p.seq, 3);
    assert_eq!(p.cells.keys().collect::<Vec<_>>(), vec!["a", "b", "c"]);
    assert!(
        f.ops_since(start)
            .iter()
            .filter(|o| o.kind == OpKind::PutUpdate)
            .count()
            >= 1
    );
    // Emptied cells are dropped.
    st.update_pending(0, 4, |c| {
        c.get_mut("a").unwrap().clear();
    })
    .await
    .unwrap();
    assert!(!st.pending(0).await.unwrap().cells.contains_key("a"));
}

// ---- lease ----

#[tokio::test(start_paused = true)]
async fn lease_never_taken_while_unexpired_and_taken_when_expired() {
    cdcell::clock::use_test_clock();
    let s = Store::memory();
    let ttl = Duration::from_secs(60);
    let LeaseTry::Acquired(a) = Lease::try_acquire(&s, "run-a", ttl).await.unwrap() else {
        panic!("first take");
    };
    assert_eq!(a.epoch(), 1);
    tokio::time::advance(Duration::from_secs(30)).await;
    match Lease::try_acquire(&s, "run-b", ttl).await.unwrap() {
        LeaseTry::Held { owner, .. } => assert_eq!(owner, "run-a"),
        LeaseTry::Acquired(_) => panic!("took an unexpired lease"),
    }
    tokio::time::advance(Duration::from_secs(31)).await;
    let LeaseTry::Acquired(b) = Lease::try_acquire(&s, "run-b", ttl).await.unwrap() else {
        panic!("expired lease not taken");
    };
    assert_eq!(b.epoch(), 2);
    assert_eq!(b.owner(), "run-b");
}

#[tokio::test(start_paused = true)]
async fn lease_renew_extends_and_fails_after_takeover_or_expiry() {
    cdcell::clock::use_test_clock();
    let s = Store::memory();
    let ttl = Duration::from_secs(60);
    let LeaseTry::Acquired(mut a) = Lease::try_acquire(&s, "run-a", ttl).await.unwrap() else {
        panic!()
    };
    let first = a.expires_ms();
    tokio::time::advance(Duration::from_secs(40)).await;
    a.renew().await.unwrap();
    assert!(a.expires_ms() >= first + 39_000);
    a.check().unwrap();
    // Still held by a after 40 + 40 s: renewal moved expiry.
    tokio::time::advance(Duration::from_secs(40)).await;
    assert!(matches!(
        Lease::try_acquire(&s, "run-b", ttl).await.unwrap(),
        LeaseTry::Held { .. }
    ));
    // a pauses past expiry; b takes over; a's renewal fails.
    tokio::time::advance(Duration::from_secs(30)).await;
    assert!(a.check().is_err());
    let LeaseTry::Acquired(mut b) = Lease::try_acquire(&s, "run-b", ttl).await.unwrap() else {
        panic!()
    };
    assert!(a.renew().await.is_err());
    // b renews fine; then b's renewal after a takeover by c fails on CAS
    // even though b's own clock says unexpired.
    b.renew().await.unwrap();
    let s2 = s.clone();
    let (_, v) = s2.get_versioned(state::LEASE_KEY).await.unwrap().unwrap();
    s2.put_if(
        state::LEASE_KEY,
        br#"{"version":1,"owner":"run-c","epoch":9,"expires_ms":0}"#.to_vec(),
        v,
    )
    .await
    .unwrap();
    assert!(b
        .renew()
        .await
        .unwrap_err()
        .to_string()
        .contains("took it over"));
}

#[tokio::test(start_paused = true)]
async fn lease_release_lets_the_next_run_in() {
    cdcell::clock::use_test_clock();
    let s = Store::memory();
    let ttl = Duration::from_secs(3600);
    let LeaseTry::Acquired(a) = Lease::try_acquire(&s, "run-a", ttl).await.unwrap() else {
        panic!()
    };
    a.release().await.unwrap();
    let b = Lease::acquire(&s, "run-b", ttl, Duration::from_secs(1))
        .await
        .unwrap();
    assert_eq!(b.epoch(), 2);
}

// ---- segmented checkpoint ----

#[tokio::test]
async fn checkpoint_round_trips_last_l0_gap_parked() {
    let c = Checkpoint::new(Store::memory(), 3, SegLimits::default());
    let full = CellCkpt {
        cursor: Some(pos(4, 300)),
        last_l0: Some(pos(4, 256)),
        gap: Some(GapMemo {
            at: pos(4, 300),
            lists: 2,
        }),
        parked: Some(ParkReason::Hole),
        snapshot: Some(pos(4, 200)),
        replay: vec![obj(4, 0, 201, 256), obj(4, 1, 257, 300)],
    };
    let bare = CellCkpt {
        cursor: Some(pos(1, 1)),
        ..Default::default()
    };
    let first_sight = CellCkpt {
        cursor: None,
        gap: Some(GapMemo {
            at: pos(0, 0),
            lists: 1,
        }),
        parked: Some(ParkReason::AwaitingOpener),
        ..Default::default()
    };
    let mut ch = changes([
        ("Shop:first".into(), Some(first_sight)),
        ("Shop:a".into(), Some(full.clone())),
        ("Shop:b".into(), Some(bare.clone())),
    ]);
    for (i, r) in [ParkReason::AwaitingOpener, ParkReason::Unproven]
        .into_iter()
        .enumerate()
    {
        ch.insert(
            format!("Shop:p{i}"),
            Some(CellCkpt {
                parked: Some(r),
                ..bare.clone()
            }),
        );
    }
    assert!(matches!(
        c.update(1, &ch).await.unwrap(),
        UpdateOutcome::Written { .. }
    ));
    let names: Vec<String> = ch
        .keys()
        .cloned()
        .chain(["Shop:none".to_string()])
        .collect();
    let got = c.get(&names).await.unwrap();
    assert_eq!(got.len(), 5);
    for (k, v) in &ch {
        assert_eq!(&got[k], v.as_ref().unwrap(), "{k}");
    }
    let m = c.manifest().await.unwrap().unwrap();
    assert_eq!((m.seq, m.partition, m.cells()), (1, 3, 5));
}

#[tokio::test]
async fn stale_finisher_cannot_regress_checkpoint() {
    let c = Checkpoint::new(Store::memory(), 0, small());
    c.update(5, &changes([("a".into(), Some(ck(50)))]))
        .await
        .unwrap();
    for seq in [4, 5] {
        assert_eq!(
            c.update(seq, &changes([("a".into(), Some(ck(40)))]))
                .await
                .unwrap(),
            UpdateOutcome::Stale { at: 5 }
        );
    }
    assert_eq!(c.get(&["a".into()]).await.unwrap()["a"], ck(50));
    c.update(6, &changes([("a".into(), Some(ck(60)))]))
        .await
        .unwrap();
    assert_eq!(c.get(&["a".into()]).await.unwrap()["a"], ck(60));
}

#[tokio::test]
async fn checkpoint_lost_cas_rereads_and_stops_when_overtaken() {
    let (f, s) = faulty();
    let c = Checkpoint::new(s, 0, small());
    c.update(1, &changes([("a".into(), Some(ck(1)))]))
        .await
        .unwrap();
    // Another finisher commits seq 3 between our manifest read and CAS.
    let start = f.op_count();
    let inner = f.healthy();
    f.before_op(start + 1, move |_| {
        let other = Checkpoint::new(Store::new(inner, ""), 0, small());
        futures::executor::block_on(other.update(3, &changes([("b".into(), Some(ck(3)))])))
            .unwrap();
    });
    assert_eq!(
        c.update(2, &changes([("a".into(), Some(ck(2)))]))
            .await
            .unwrap(),
        UpdateOutcome::Stale { at: 3 }
    );
    let got = c.get(&["a".into(), "b".into()]).await.unwrap();
    assert_eq!(got["a"], ck(1));
    assert_eq!(got["b"], ck(3));
}

fn cells(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("Shop:{i}")).collect()
}

async fn check_segments(c: &Checkpoint, lim: SegLimits) {
    let m = c.manifest().await.unwrap().unwrap();
    assert_eq!(m.segments.first().map(|s| s.lo), Some(0));
    for w in m.segments.windows(2) {
        assert!(w[0].lo < w[1].lo);
    }
    for s in &m.segments {
        assert!(s.cells as usize <= lim.max_cells, "{s:?}");
        assert!(s.cells > 0);
    }
    // Each cell sits in the segment covering its hash, in order.
    let all = c.scan().await.unwrap();
    let mut prev = None;
    for (cell, _) in &all {
        let k = (state::cell_hash(cell), cell.clone());
        assert!(prev.as_ref() < Some(&k));
        prev = Some(k);
    }
    assert_eq!(all.len() as u64, m.cells());
}

#[tokio::test]
async fn segments_split_when_full_and_merge_when_emptied() {
    let lim = small();
    let c = Checkpoint::new(Store::memory(), 0, lim);
    let names = cells(100);
    c.update(1, &changes(names.iter().map(|n| (n.clone(), Some(ck(1))))))
        .await
        .unwrap();
    let m = c.manifest().await.unwrap().unwrap();
    assert!(
        m.segments.len() >= 100 / lim.max_cells,
        "{}",
        m.segments.len()
    );
    check_segments(&c, lim).await;
    assert_eq!(c.get(&names).await.unwrap().len(), 100);

    // Grow one by one: splits keep every segment within the limit.
    for (i, n) in cells(140).into_iter().enumerate().skip(100) {
        c.update(i as u64, &changes([(n, Some(ck(2)))]))
            .await
            .unwrap();
    }
    check_segments(&c, lim).await;
    assert_eq!(c.scan().await.unwrap().len(), 140);

    // Remove most cells: emptied segments vanish, small ones merge.
    let before = c.manifest().await.unwrap().unwrap().segments.len();
    let keep: Vec<String> = cells(140).into_iter().step_by(10).collect();
    let gone = cells(140).into_iter().filter(|n| !keep.contains(n));
    c.update(1000, &changes(gone.map(|n| (n, None))))
        .await
        .unwrap();
    check_segments(&c, lim).await;
    let after = c.manifest().await.unwrap().unwrap();
    assert!(
        after.segments.len() < before / 2,
        "{before} -> {}",
        after.segments.len()
    );
    let got = c.scan().await.unwrap();
    assert_eq!(got.len(), keep.len());
    assert_eq!(c.get(&keep).await.unwrap().len(), keep.len());

    // Remove everything: an empty manifest, still readable.
    c.update(1001, &changes(keep.iter().map(|n| (n.clone(), None))))
        .await
        .unwrap();
    assert!(c.manifest().await.unwrap().unwrap().segments.is_empty());
    assert!(c.scan().await.unwrap().is_empty());
    c.update(1002, &changes([("x".into(), Some(ck(1)))]))
        .await
        .unwrap();
    assert_eq!(c.scan().await.unwrap().len(), 1);
}

#[tokio::test]
async fn batch_touching_k_cells_rewrites_o_k_segments() {
    let (f, s) = faulty();
    let lim = SegLimits {
        max_cells: 64,
        merge_below: 16,
    };
    let c = Checkpoint::new(s, 0, lim);
    let names = cells(5000);
    c.update(1, &changes(names.iter().map(|n| (n.clone(), Some(ck(1))))))
        .await
        .unwrap();
    let total = c.manifest().await.unwrap().unwrap().segments.len();
    assert!(total >= 5000 / lim.max_cells, "{total}");

    for k in [1usize, 3, 10] {
        let start = f.op_count();
        let touched: Vec<String> = names.iter().step_by(487).take(k).cloned().collect();
        let out = c
            .update(
                10 + k as u64,
                &changes(touched.iter().map(|n| (n.clone(), Some(ck(9))))),
            )
            .await
            .unwrap();
        let ops = f.ops_since(start);
        let seg_puts = ops
            .iter()
            .filter(|o| o.kind == OpKind::PutCreate && glob_match("_cdcell/p0/ckpt/*", &o.key))
            .count();
        let seg_gets = ops
            .iter()
            .filter(|o| o.kind == OpKind::Get && glob_match("_cdcell/p0/ckpt/*", &o.key))
            .count();
        let manifest_puts = ops
            .iter()
            .filter(|o| o.kind.is_write() && o.key.ends_with("checkpoint.json"))
            .count();
        // Each touched segment is rewritten once (no splits or merges at
        // this size), plus one manifest CAS.
        assert!(seg_puts <= k, "k={k}: {seg_puts} segment PUTs of {total}");
        assert!(seg_gets <= 2 * k, "k={k}: {seg_gets} segment GETs");
        assert_eq!(manifest_puts, 1);
        assert!(matches!(out, UpdateOutcome::Written { written, .. } if written == seg_puts));
        // Reading k cells GETs at most k segments.
        let start = f.op_count();
        assert_eq!(c.get(&touched).await.unwrap().len(), k);
        assert!(f.ops_since(start).len() <= 1 + k);
    }
    assert_eq!(c.get(&names).await.unwrap().len(), 5000);
}

/// Builds the same two-version checkpoint on a fresh FaultyStore (so the
/// next update also deletes the first version's retired segments).
async fn base_store() -> (Arc<FaultyStore>, Checkpoint) {
    let (f, s) = faulty();
    let c = Checkpoint::new(s, 0, small());
    c.update(1, &changes(cells(30).into_iter().map(|n| (n, Some(ck(1))))))
        .await
        .unwrap();
    c.update(
        2,
        &changes(cells(30).into_iter().step_by(7).map(|n| (n, Some(ck(2))))),
    )
    .await
    .unwrap();
    (f, c)
}

fn next_change() -> BTreeMap<String, Option<CellCkpt>> {
    let mut ch: BTreeMap<String, Option<CellCkpt>> = cells(30)
        .into_iter()
        .step_by(3)
        .map(|n| (n, Some(ck(3))))
        .collect();
    ch.insert("Shop:5".into(), None);
    for n in cells(45).into_iter().skip(30) {
        ch.insert(n, Some(ck(3)));
    }
    ch
}

async fn snapshot_of(c: &Checkpoint) -> (u64, BTreeMap<String, CellCkpt>) {
    let seq = c.manifest().await.unwrap().unwrap().seq;
    (seq, c.scan().await.unwrap().into_iter().collect())
}

#[tokio::test]
async fn crash_at_every_op_of_a_checkpoint_update_leaves_old_or_new() {
    let (f, c) = base_store().await;
    let old = snapshot_of(&c).await;
    let start = f.op_count();
    c.update(3, &next_change()).await.unwrap();
    let new = snapshot_of(&c).await;
    let n_ops = f.op_count() - start;
    assert_ne!(old, new);
    assert!(n_ops >= 4, "{n_ops}");

    for mode in [CrashMode::Before, CrashMode::After] {
        for n in 0..n_ops {
            let (f, c) = base_store().await;
            f.crash_at(f.op_count() + n, mode);
            let r = c.update(3, &next_change()).await;
            f.heal();
            let after = Checkpoint::new(healthy(&f), 0, small());
            let seen = snapshot_of(&after).await;
            assert!(
                seen == old || seen == new,
                "{mode:?} at op {n}: torn state (seq {})",
                seen.0
            );
            if r.is_ok() {
                assert_eq!(seen, new, "{mode:?} at op {n}: Ok but not applied");
            }
            // The restarted finisher completes the update (or sees it done).
            c.update(3, &next_change()).await.unwrap();
            assert_eq!(snapshot_of(&after).await, new, "{mode:?} at op {n}: retry");
        }
    }
}

#[tokio::test]
async fn transient_segment_get_error_fails_update_without_change() {
    let (f, c) = base_store().await;
    let old = snapshot_of(&c).await;
    f.fail_next(Some(OpKind::Get), "_cdcell/p0/ckpt/*", 1);
    assert!(c.update(3, &next_change()).await.is_err());
    assert_eq!(snapshot_of(&c).await, old);
    c.update(3, &next_change()).await.unwrap();
}

// ---- snapshots ----

fn sqlite_image() -> Vec<u8> {
    static N: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let n = N.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("cdcell-snap-{}-{n}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("db.sqlite");
    let _ = std::fs::remove_file(&path);
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch(
        "PRAGMA journal_mode=DELETE;
         CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);
         CREATE TABLE u (k TEXT PRIMARY KEY, n INTEGER) WITHOUT ROWID;",
    )
    .unwrap();
    for i in 0..500 {
        db.execute(
            "INSERT INTO t (v) VALUES (?1)",
            [format!("value {i} {}", "x".repeat(i % 50))],
        )
        .unwrap();
        db.execute(
            "INSERT INTO u VALUES (?1, ?2)",
            rusqlite::params![format!("k{i}"), i],
        )
        .unwrap();
    }
    drop(db);
    let img = std::fs::read(&path).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    img
}

#[tokio::test]
async fn snapshot_round_trip_restores_decoder() {
    let s = Store::memory();
    let img = sqlite_image();
    let d = cdcell_core::Decoder::from_image(&img).unwrap();
    let image = snapshot::image_of(&d);
    let n = snapshot::put_snapshot(&s, "Shop:a", pos(2, 77), &image)
        .await
        .unwrap();
    assert!(n < image.len() as u64);
    let back = snapshot::get_snapshot(&s, "Shop:a", pos(2, 77))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(back, image);
    let d2 = snapshot::load_decoder(&s, "Shop:a", pos(2, 77))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot::image_of(&d2), image);
    let tables = |d: &cdcell_core::Decoder| {
        let mut t: Vec<String> = d.tables().map(|t| format!("{t:?}")).collect();
        t.sort();
        t
    };
    assert_eq!(tables(&d2), tables(&d));
    assert_eq!(tables(&d).len(), 2);
    assert!(snapshot::get_snapshot(&s, "Shop:a", pos(2, 78))
        .await
        .unwrap()
        .is_none());
}

#[test]
fn snapshot_key_is_urlencoded_non_nesting() {
    assert_eq!(
        snapshot_key("Shop:ab", pos(3, 10)),
        "snapshots/Shop%3Aab/00000000000000000003-00000000000000000010.zst"
    );
    let parent = snapshot_key("a", pos(1, 1));
    let facet = snapshot_key("a/facets/b", pos(1, 1));
    assert!(facet.starts_with("snapshots/a%2Ffacets%2Fb/"), "{facet}");
    let parent_dir = parent.rsplit_once('/').unwrap().0;
    assert_eq!(parent_dir, "snapshots/a");
    assert!(!facet.starts_with("snapshots/a/"), "{facet}");
    assert_eq!(
        snapshot_key("..", pos(1, 1)).split('/').nth(1),
        Some("%2E%2E")
    );
}

#[tokio::test]
async fn snapshot_gc_deletes_only_previous_key() {
    let (f, s) = faulty();
    let img = snapshot::image_of(&cdcell_core::Decoder::from_image(&sqlite_image()).unwrap());
    for p in [pos(1, 10), pos(1, 20)] {
        snapshot::put_snapshot(&s, "c", p, &img).await.unwrap();
    }
    snapshot::put_snapshot(&s, "c/facets/x", pos(1, 10), &img)
        .await
        .unwrap();
    let start = f.op_count();
    snapshot::delete_snapshot(&s, "c", pos(1, 10))
        .await
        .unwrap();
    let ops = f.ops_since(start);
    assert_eq!(ops.len(), 1);
    assert_eq!(ops[0].kind, OpKind::Delete);
    assert!(snapshot::get_snapshot(&s, "c", pos(1, 10))
        .await
        .unwrap()
        .is_none());
    assert!(snapshot::get_snapshot(&s, "c", pos(1, 20))
        .await
        .unwrap()
        .is_some());
    assert!(snapshot::get_snapshot(&s, "c/facets/x", pos(1, 10))
        .await
        .unwrap()
        .is_some());
    // Deleting a missing key is fine; no LIST ever happens.
    snapshot::delete_snapshot(&s, "c", pos(1, 10))
        .await
        .unwrap();
    assert_eq!(
        f.count(OpKind::List, "*") + f.count(OpKind::ListDelim, "*"),
        0
    );
}

// ---- FaultyStore ----

#[tokio::test]
async fn faulty_store_records_op_order() {
    let (f, s) = faulty();
    s.put_new("a/1", b"x".to_vec()).await.unwrap();
    s.get("a/1").await.unwrap();
    let (_, v) = s.get_versioned("a/1").await.unwrap().unwrap();
    s.put_if("a/1", b"y".to_vec(), v).await.unwrap();
    s.list("a").await.unwrap();
    s.list_dirs("a").await.unwrap();
    s.delete("a/1").await.unwrap();
    let kinds: Vec<OpKind> = f.ops().iter().map(|o| o.kind).collect();
    use OpKind::*;
    assert_eq!(
        kinds,
        vec![PutCreate, Get, Get, PutUpdate, List, ListDelim, Delete]
    );
    assert!(f.ops().iter().all(|o| !o.failed));
    assert_eq!(f.ops()[0].key, "a/1");
}

#[tokio::test]
async fn faulty_store_injects_by_op_and_key_glob() {
    let (f, s) = faulty();
    f.fail_next(Some(OpKind::PutCreate), "_cdcell/*/checkpoint.json", 2);
    assert!(s
        .put_new("_cdcell/p0/checkpoint.json", b"1".to_vec())
        .await
        .is_err());
    assert!(s
        .put_new("_cdcell/p1/other.json", b"1".to_vec())
        .await
        .unwrap());
    assert!(s
        .put_new("_cdcell/p1/checkpoint.json", b"1".to_vec())
        .await
        .is_err());
    assert!(s
        .put_new("_cdcell/p0/checkpoint.json", b"1".to_vec())
        .await
        .unwrap());
    assert_eq!(f.ops().iter().filter(|o| o.failed).count(), 2);

    // Crash at op N: N and everything after fail; Before has no effect.
    let n = f.op_count();
    f.crash_at(n + 1, CrashMode::Before);
    assert!(s.put_new("x/1", b"1".to_vec()).await.unwrap());
    assert!(s.put_new("x/2", b"1".to_vec()).await.is_err());
    assert!(s.get("x/1").await.is_err());
    f.heal();
    assert!(s.get("x/2").await.unwrap().is_none());

    // After: the op lands, then reports an error (ambiguous).
    f.crash_at(f.op_count(), CrashMode::After);
    assert!(s.put_new("x/3", b"1".to_vec()).await.is_err());
    f.heal();
    assert!(s.get("x/3").await.unwrap().is_some());

    // Hooks run against the backing store before the op.
    f.before_op(f.op_count(), |m| {
        futures::executor::block_on(m.put(&Path::from("x/4"), PutPayload::from_static(b"h")))
            .unwrap();
    });
    assert!(!s.put_new("x/4", b"1".to_vec()).await.unwrap());

    assert!(glob_match("a*c", "abbbc"));
    assert!(glob_match("*", ""));
    assert!(!glob_match("a*c", "ab"));
    assert!(glob_match("_cdcell/*/ckpt/*", "_cdcell/p0/ckpt/x.zst"));
}
