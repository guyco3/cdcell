// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! Model-based test of the cell planner and proof against a simulated
//! celld that evolves over time, with runs interleaved (and racing) with
//! its writes.
//!
//! The simulator follows celld's write rules: every activation CASes
//! `own.json` to a new epoch, then (maybe much later: a stalled activation)
//! restores with a fresh LIST ([`epoch_chain`] over the epochs below its
//! own), then writes a paged marker at the chain's end + 1 or a TXID-1
//! snapshot opener (an L0 in bucket mode, an L1 fold in fleet mode, D15).
//! Fenced owners keep writing into their epochs (D10, A2), and a stalled
//! activation may restore and write its opener after newer epochs exist
//! (a late snapshot or a late marker). Bucket-mode owners may hold
//! captured TXIDs they upload only after being fenced; fleet-mode owners
//! have their bundle tail folded by recovery before the successor's CAS
//! (D6).
//!
//! **Ground truth.** The cell's restorable history is the lineage of the
//! current owner: the chain its restore read (computed now if it has not
//! restored yet), then its own writes; a snapshot epoch's history is
//! preceded by the chain its owner restored, recursively. Histories in
//! which celld itself would restore through a late writer's epoch (a TXID
//! coincidence the `ends exactly at the cut` rule cannot tell apart) are
//! discarded: there celld's own restore is the phantom.
//!
//! **Safety:** every proven step is an object inside the lineage, steps
//! are contiguous, an epoch is left only at exactly its lineage end into
//! the next lineage epoch (or by a snapshot opener), a rebuild lands on
//! the cursor, the cursor never goes back, and no cursor on the lineage is
//! sent to resync. **Liveness:** a final run with every key delivered and
//! `own.json` current reaches the lineage's head, or parks when the owner's
//! epoch is empty. Runs may stop a cell early at a cap
//! ([`cdcell::batch::plan::Proven::truncate`]); the keys past the head carry
//! to later runs as the pending set ([`pending`]). **Termination:** no LIST
//! repeats a listing in hand, and every run decides within [`MAX_ROUNDS`].
//! **Determinism:** the decision does not depend on notification order or
//! duplicates.

use std::collections::{BTreeMap, BTreeSet};

use cdcell::batch::chain::{epoch_chain, ChainEpoch, Grain};
use cdcell::batch::obj::{Obj, Pos};
use cdcell::batch::plan::{
    pending, plan_cell, prove, Base, CellView, Decision, Fetched, GapMemo, ListReq, Listed,
    ParkReason, PlanSettings, StateAvail, Step, MAX_ROUNDS,
};
use proptest::prelude::*;

#[derive(Clone, Copy, Debug)]
enum WOp {
    /// Capture 1..=n TXIDs (not yet in any per-cell object).
    Capture(u8),
    /// Bucket mode: upload the captured TXIDs as L0s, one per TXID or
    /// merged.
    Upload { singles: bool },
    /// A fold (L1) over TXIDs not yet folded.
    Fold(u8),
    /// A drain: one L0 from the replica's last uploaded position.
    Drain,
    /// A handoff or eviction L9 `1-end`: a full image, in snapshot and
    /// paged epochs alike (in a paged epoch celld's chain then counts the
    /// epoch as opening at TXID 1).
    Handoff,
}

#[derive(Clone, Debug)]
enum Op {
    /// The current owner writes.
    Own(WOp),
    /// A new activation: CAS `own.json`, then restore (unless it stalls).
    Takeover {
        paged: bool,
        fleet: bool,
        stall: bool,
    },
    /// A stalled activation restores now and writes its opener or marker.
    LateRestore(u8),
    /// A fenced owner writes.
    Zombie(u8, WOp),
    /// A cdcell run.
    Run(RunGen),
}

#[derive(Clone, Debug)]
struct RunGen {
    seed: u64,
    /// Rounds of the run before which the next celld op lands.
    mid: u16,
    lose_state: bool,
    own_unreadable: bool,
}

#[derive(Clone, Debug)]
struct Act {
    epoch: u64,
    paged: bool,
    fleet: bool,
    /// `None`: stalled before its restore. `Some(None)`: restored a fresh
    /// cell. `Some(Some(chain))`: restored this chain.
    restored: Option<Option<Vec<ChainEpoch>>>,
    /// First TXID (1, or the marker's).
    lo: u64,
    /// Last captured TXID (`lo - 1` before the first capture).
    end: u64,
    /// The replica's last uploaded L0 position.
    l0_end: u64,
    /// Last folded TXID.
    fold_end: u64,
    wrote: bool,
    /// Its first object landed after a newer epoch was CASed.
    late_first: bool,
}

#[derive(Default)]
struct Sim {
    bucket: BTreeSet<Obj>,
    markers: BTreeSet<Obj>,
    own: Option<u64>,
    acts: BTreeMap<u64, Act>,
    /// Every PUT, in order (the broker's messages).
    log: Vec<Obj>,
}

impl Sim {
    fn by_epoch_below(&self, epoch: u64) -> BTreeMap<u64, Vec<Obj>> {
        let mut by: BTreeMap<u64, Vec<Obj>> = BTreeMap::new();
        for o in self.bucket.iter().filter(|o| o.epoch < epoch) {
            by.entry(o.epoch).or_default().push(*o);
        }
        by
    }

    fn put(&mut self, epoch: u64, level: u32, min: u64, max: u64, marker: bool) {
        let o = Obj {
            epoch,
            level,
            min,
            max,
        };
        let own = self.own.unwrap_or(0);
        let a = self.acts.get_mut(&epoch).expect("act");
        if !a.wrote && own > epoch {
            a.late_first = true;
        }
        a.wrote = true;
        if self.bucket.insert(o) {
            self.log.push(o);
        }
        if marker {
            self.markers.insert(o);
        }
    }

    fn restore(&mut self, epoch: u64) {
        let chain = epoch_chain(&self.by_epoch_below(epoch));
        let a = self.acts.get_mut(&epoch).expect("act");
        if a.restored.is_some() {
            return;
        }
        let end = chain.as_ref().map(|c| {
            c.last()
                .expect("chain")
                .objs
                .iter()
                .map(|o| o.max)
                .max()
                .expect("objs")
        });
        let paged = a.paged && end.is_some();
        a.paged = paged;
        a.restored = Some(chain);
        if paged {
            let m = end.expect("chain") + 1;
            a.lo = m;
            a.end = m;
            a.l0_end = m;
            a.fold_end = m - 1;
            self.put(epoch, 0, m, m, true);
        } else {
            a.lo = 1;
            a.end = 0;
            a.l0_end = 0;
            a.fold_end = 0;
        }
    }

    fn write(&mut self, epoch: u64, op: WOp) {
        let Some(a) = self.acts.get(&epoch).cloned() else {
            return;
        };
        if a.restored.is_none() {
            return;
        }
        match op {
            WOp::Capture(n) => {
                let a = self.acts.get_mut(&epoch).expect("act");
                a.end += 1 + u64::from(n % 4);
                // Fleet mode: TXID 1 goes to a bundle, its per-cell object
                // is the first fold (D15). Bucket mode uploads it with the
                // next pass.
            }
            WOp::Upload { singles } => {
                if a.fleet || a.end <= a.l0_end {
                    return;
                }
                if singles {
                    for t in a.l0_end + 1..=a.end {
                        self.put(epoch, 0, t, t, false);
                    }
                } else {
                    self.put(epoch, 0, a.l0_end + 1, a.end, false);
                }
                self.acts.get_mut(&epoch).expect("act").l0_end = a.end;
            }
            WOp::Fold(k) => {
                // Bucket mode folds uploaded L0s; fleet mode folds bundle
                // rows (anything captured).
                let top = if a.fleet { a.end } else { a.l0_end };
                if top < a.fold_end + 2 {
                    return;
                }
                let x = a.fold_end + 2 + u64::from(k) % (top - a.fold_end - 1);
                self.put(epoch, 1, a.fold_end + 1, x, false);
                self.acts.get_mut(&epoch).expect("act").fold_end = x;
            }
            WOp::Drain => {
                if a.end <= a.l0_end {
                    return;
                }
                self.put(epoch, 0, a.l0_end + 1, a.end, false);
                let a = self.acts.get_mut(&epoch).expect("act");
                a.l0_end = a.end;
            }
            WOp::Handoff => {
                // A paged epoch's end starts at its marker, so it always
                // has an image to write.
                if a.end < 1 {
                    return;
                }
                self.put(epoch, 9, 1, a.end, false);
            }
        }
    }

    /// D6: before the successor's CAS, recovery folds the owner's bundle
    /// tail (fleet mode) into its epoch.
    fn recover(&mut self, epoch: u64) {
        let Some(a) = self.acts.get(&epoch).cloned() else {
            return;
        };
        if a.restored.is_none() || !a.fleet {
            return;
        }
        let covered = self
            .bucket
            .iter()
            .filter(|o| o.epoch == epoch)
            .map(|o| o.max)
            .max()
            .unwrap_or(a.lo - 1);
        if a.end > covered {
            self.put(epoch, 1, a.fold_end + 1, a.end, false);
            self.acts.get_mut(&epoch).expect("act").fold_end = a.end;
        }
    }

    fn takeover(&mut self, paged: bool, fleet: bool, stall: bool) {
        let epoch = self.acts.keys().next_back().map_or(1, |e| e + 1);
        if let Some(own) = self.own {
            self.recover(own);
        }
        self.acts.insert(
            epoch,
            Act {
                epoch,
                paged,
                fleet,
                restored: None,
                lo: 1,
                end: 0,
                l0_end: 0,
                fold_end: 0,
                wrote: false,
                late_first: false,
            },
        );
        self.own = Some(epoch);
        if !stall {
            self.restore(epoch);
        }
    }

    fn apply(&mut self, op: &Op) {
        match *op {
            Op::Own(w) => {
                if let Some(own) = self.own {
                    self.write(own, w);
                }
            }
            Op::Takeover {
                paged,
                fleet,
                stall,
            } => self.takeover(paged, fleet, stall),
            Op::LateRestore(i) => {
                let stalled: Vec<u64> = self
                    .acts
                    .values()
                    .filter(|a| a.restored.is_none() && Some(a.epoch) != self.own)
                    .map(|a| a.epoch)
                    .collect();
                if !stalled.is_empty() {
                    let e = stalled[i as usize % stalled.len()];
                    self.restore(e);
                }
            }
            Op::Zombie(i, w) => {
                let old: Vec<u64> = self
                    .acts
                    .values()
                    .filter(|a| a.restored.is_some() && Some(a.epoch) != self.own)
                    .map(|a| a.epoch)
                    .collect();
                if !old.is_empty() {
                    let e = old[i as usize % old.len()];
                    self.write(e, w);
                }
            }
            Op::Run(_) => {}
        }
    }

    /// The history spans `(epoch, lo, end)` a restored chain stands on. A
    /// span's `lo` is where the epoch's own TXIDs start (its marker in a
    /// paged epoch), even when an L9 there makes celld's chain stop at it:
    /// the L9 is a full image of a state that continues the parent chain.
    fn hist(&self, chain: &[ChainEpoch], out: &mut Vec<(u64, u64, u64)>) {
        if let Some(first) = chain.first().filter(|c| c.lo == 1) {
            if let Some(Some(parent)) = &self.acts[&first.epoch].restored {
                self.hist(parent, out);
            }
        }
        out.extend(chain.iter().map(|c| {
            (
                c.epoch,
                c.lo.max(self.acts[&c.epoch].lo),
                c.objs.iter().map(|o| o.max).max().expect("objs"),
            )
        }));
    }

    /// The owner's lineage, oldest first; `None` when celld itself would
    /// restore through a late writer's epoch.
    fn lineage(&self) -> Option<Vec<(u64, u64, u64)>> {
        let own = self.own?;
        let a = &self.acts[&own];
        let chain = match &a.restored {
            Some(c) => c.clone(),
            None => epoch_chain(&self.by_epoch_below(own)),
        };
        let mut out = Vec::new();
        if let Some(c) = &chain {
            self.hist(c, &mut out);
        }
        // An activation's own span (a stalled one has none).
        let ends = self
            .bucket
            .iter()
            .filter(|o| o.epoch == own)
            .map(|o| o.max)
            .max();
        if let (Some(end), true) = (ends, a.restored.is_some()) {
            out.push((own, a.lo, end));
        }
        // celld's restore now (over the whole bucket) may differ from the
        // lineage only by linking a late writer's epoch whose TXIDs happen
        // to end at a cut: celld's own phantom.
        let now = epoch_chain(&self.by_epoch_below(u64::MAX)).unwrap_or_default();
        if out
            .iter()
            .map(|(e, ..)| e)
            .chain(now.iter().map(|c| &c.epoch))
            .any(|e| self.acts[e].late_first)
        {
            return None;
        }
        // Nor may a late writer's object end exactly at a lineage cut below
        // it: celld's chain (and a rebuild over today's bucket) would link
        // it there instead.
        for &(e, lo, _) in out.iter().filter(|l| l.1 > 1) {
            if self
                .bucket
                .iter()
                .any(|o| o.epoch < e && o.max == lo - 1 && self.acts[&o.epoch].late_first)
            {
                return None;
            }
        }
        Some(out)
    }
}

/// What a simulation exercised (for the coverage test).
#[derive(Clone, Debug, Default)]
struct Stats {
    cases: u32,
    discarded: u32,
    epochs: u32,
    markers: u32,
    openers_after_cursor: u32,
    cross_epoch: u32,
    dropped: u32,
    rebuilds: u32,
    replans: u32,
    lists: u32,
    awaiting: u32,
    holes: u32,
    late_writers: u32,
    zombie_objs: u32,
    truncated: u32,
    max_rounds: u32,
    /// L9s written in paged epochs.
    paged_l9: u32,
    /// Proven steps on an L9 of a paged epoch.
    paged_l9_steps: u32,
}

/// What one run proved, checked against the final lineage.
#[derive(Clone, Debug)]
struct Record {
    from: Option<Pos>,
    base: Base,
    steps: Vec<Step>,
    head: Option<Pos>,
    resync_from: Option<Pos>,
}

#[derive(Clone, Debug, Default)]
struct Cell {
    cursor: Option<Pos>,
    last_l0: Option<Pos>,
    gap: Option<GapMemo>,
    parked: Option<ParkReason>,
    missing: bool,
    /// Keys owed from earlier runs ([`pending`]): always redelivered.
    pending: Vec<Obj>,
}

fn mix(seed: u64, i: u64) -> u64 {
    let mut x = seed ^ i.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    x ^= x >> 31;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^ (x >> 29)
}

fn answer(sim: &Sim, listed: &mut Listed, r: &ListReq) {
    let epochs: Vec<u64> = sim.bucket.iter().map(|o| o.epoch).collect();
    let objs: Vec<Obj> = sim.bucket.iter().copied().collect();
    listed.record(r, &epochs, &objs);
}

fn covered(listed: &Listed, r: &ListReq) -> bool {
    match *r {
        ListReq::EpochDirs => listed.epochs.is_some(),
        ListReq::Level {
            epoch,
            level,
            start_after,
        } => listed.covers(epoch, level, start_after),
    }
}

struct Exec<'a> {
    sim: &'a mut Sim,
    ops: &'a [Op],
    next: usize,
    s: PlanSettings,
    records: Vec<Record>,
    stats: Stats,
}

impl Exec<'_> {
    /// Applies the next celld op (not a run), racing the executor.
    fn race(&mut self) {
        while self.next < self.ops.len() {
            let op = self.ops[self.next].clone();
            self.next += 1;
            if !matches!(op, Op::Run(_)) {
                self.sim.apply(&op);
                return;
            }
        }
    }

    fn run(&mut self, cell: &mut Cell, notified: &[Obj], g: &RunGen) {
        let mut listed = Listed::default();
        let mut own_hint = None;
        let mut parked = cell.parked;
        let mut resync = false;
        let mut asked: BTreeMap<ListReq, u32> = BTreeMap::new();
        let state = if cell.missing {
            StateAvail::Missing
        } else {
            StateAvail::Present
        };
        // The same keys in another order, with duplicates.
        let mut shuffled: Vec<Obj> = notified.iter().rev().copied().collect();
        shuffled.extend(notified.iter().step_by(3).copied());
        for round in 0..MAX_ROUNDS {
            self.stats.max_rounds = self.stats.max_rounds.max(round + 1);
            if g.mid & (1 << (round % 16)) != 0 && round < 16 {
                self.race();
            }
            let view = CellView {
                cursor: cell.cursor,
                state,
                notified,
                listed: &listed,
                gap: cell.gap,
                parked,
                last_l0: cell.last_l0,
                own_hint,
                resync,
            };
            let d = plan_cell(&view, &self.s);
            let d2 = plan_cell(
                &CellView {
                    notified: &shuffled,
                    ..view
                },
                &self.s,
            );
            assert_eq!(d, d2, "decision depends on notification order");
            match d {
                Decision::Idle => return,
                Decision::Park(r) => {
                    match r {
                        ParkReason::AwaitingOpener => self.stats.awaiting += 1,
                        ParkReason::Hole => self.stats.holes += 1,
                        ParkReason::Unproven => {}
                    }
                    cell.parked = Some(r);
                    return;
                }
                Decision::List(reqs) => {
                    assert!(!reqs.is_empty(), "empty LIST");
                    self.stats.lists += 1;
                    for r in &reqs {
                        // A listing in hand is asked for again only when it
                        // is older than a cut it must be checked against: at
                        // most once per epoch walked, never in a loop.
                        let n = asked.entry(*r).or_insert(0u32);
                        *n += 1;
                        let bound = 2 + self.sim.acts.len() as u32;
                        assert!(
                            *n <= bound || !covered(&listed, r),
                            "LIST {r:?} asked {n} times"
                        );
                        answer(self.sim, &mut listed, r);
                    }
                }
                Decision::Fetch(plan) => {
                    let fetched: Vec<Fetched> = plan
                        .steps
                        .iter()
                        .map(Step::obj)
                        .chain(plan.probes.iter().copied())
                        .map(|obj| {
                            assert!(self.sim.bucket.contains(&obj), "GET of a missing {obj:?}");
                            Fetched {
                                obj,
                                is_marker: self.sim.markers.contains(&obj),
                            }
                        })
                        .collect();
                    // An op may land between the GETs and the own.json read.
                    if g.mid & (1 << 15) != 0 {
                        self.race();
                    }
                    let own = if g.own_unreadable && round == 0 {
                        None
                    } else {
                        self.sim.own
                    };
                    let got = prove(&plan, &fetched, &listed, own, &self.s);
                    if got.resync {
                        self.records.push(Record {
                            from: cell.cursor,
                            base: plan.base.clone(),
                            steps: Vec::new(),
                            head: cell.cursor,
                            resync_from: cell.cursor,
                        });
                        assert!(!resync, "resync twice in a run");
                        resync = true;
                        continue;
                    }
                    if got.parked == Some(ParkReason::Unproven) && own.is_some() && own_hint != own
                    {
                        own_hint = own;
                        parked = got.parked;
                        self.stats.replans += 1;
                        continue;
                    }
                    // A cap (rows, bytes, objects) may stop the cell before
                    // its proven head. Never in the final run (seed 0).
                    let got = if g.seed != 0
                        && mix(g.seed, 0xca9).is_multiple_of(4)
                        && !got.steps.is_empty()
                    {
                        let n = (mix(g.seed, 0xca7) % got.steps.len() as u64) as usize;
                        self.stats.truncated += 1;
                        got.truncate(&plan, n, &self.s)
                    } else {
                        got
                    };
                    cell.pending = pending(notified, &got);
                    for o in &cell.pending {
                        assert!(!got.dropped.contains(o), "dropped {o:?} pended");
                        assert!(
                            got.head.is_none_or(|h| Pos {
                                epoch: o.epoch,
                                txid: o.max
                            } > h),
                            "{o:?} at or below the head {:?} pended",
                            got.head
                        );
                    }
                    self.records.push(Record {
                        from: cell.cursor,
                        base: plan.base.clone(),
                        steps: got.steps.clone(),
                        head: got.head,
                        resync_from: None,
                    });
                    for (k, st) in got.steps.iter().enumerate() {
                        let prev = if k == 0 {
                            cell.cursor.map(|c| c.epoch)
                        } else {
                            Some(got.steps[k - 1].obj().epoch)
                        };
                        match st {
                            Step::Marker(_) => self.stats.markers += 1,
                            Step::Opener(_) if cell.cursor.is_some() => {
                                self.stats.openers_after_cursor += 1
                            }
                            _ => {}
                        }
                        if !matches!(st, Step::Opener(_))
                            && prev.is_some_and(|e| e != st.obj().epoch)
                        {
                            self.stats.cross_epoch += 1;
                        }
                    }
                    self.stats.dropped += got.dropped.len() as u32;
                    if matches!(plan.base, Base::Rebuild(_)) {
                        self.stats.rebuilds += 1;
                    }
                    if matches!(plan.base, Base::Rebuild(_)) || !got.steps.is_empty() {
                        cell.missing = false;
                    }
                    cell.cursor = got.head;
                    cell.last_l0 = got.last_l0;
                    cell.gap = got.gap;
                    cell.parked = got.parked;
                    return;
                }
            }
        }
        panic!("no decision after {MAX_ROUNDS} rounds");
    }
}

/// Checks every record against the lineage.
fn check(lineage: &[(u64, u64, u64)], records: &[Record], markers: &BTreeSet<Obj>) {
    let span = |e: u64| lineage.iter().position(|l| l.0 == e);
    let on =
        |p: Pos| span(p.epoch).is_some_and(|i| lineage[i].1 <= p.txid && p.txid <= lineage[i].2);
    // A full image (an L9 `1-max`, also in a paged epoch) is history up to
    // its max: it is the epoch's state there.
    let real = |o: &Obj| {
        span(o.epoch).is_some_and(|i| {
            (lineage[i].1 <= o.min || (o.min <= 1 && o.level == 9)) && o.max <= lineage[i].2
        })
    };
    // `o` applies exactly at `p`: same epoch, or `p` is its epoch's end
    // and `o` opens the next lineage epoch.
    let applies = |p: Pos, o: &Obj| -> bool {
        if !(o.min <= p.txid + 1 && p.txid < o.max) {
            return false;
        }
        if o.epoch == p.epoch {
            return true;
        }
        let (Some(i), Some(j)) = (span(p.epoch), span(o.epoch)) else {
            return false;
        };
        j == i + 1 && p.txid == lineage[i].2 && o.min == p.txid + 1 && lineage[j].1 == o.min
    };
    let mut last: Option<Pos> = None;
    for r in records {
        if let Some(c) = r.resync_from {
            assert!(
                !on(c),
                "cursor {c:?} on the lineage {lineage:?} sent to resync"
            );
            continue;
        }
        if let Some(c) = r.from {
            assert!(on(c), "cursor {c:?} off the lineage {lineage:?}");
        }
        let mut pos = match &r.base {
            Base::Bootstrap | Base::Resync => None,
            Base::Cursor => r.from,
            Base::Rebuild(objs) => {
                let mut at: Option<Pos> = None;
                for o in objs {
                    assert!(real(o), "rebuild from {o:?} outside {lineage:?}");
                    match at {
                        None => assert!(o.min <= 1, "rebuild starts at {o:?}"),
                        Some(p) => assert!(applies(p, o), "rebuild {o:?} at {p:?}"),
                    }
                    at = Some(Pos {
                        epoch: o.epoch,
                        txid: o.max,
                    });
                }
                assert_eq!(at, r.from, "rebuild lands on the cursor");
                r.from
            }
        };
        for st in &r.steps {
            let o = st.obj();
            assert!(real(&o), "phantom {st:?} outside {lineage:?} ({r:?})");
            match st {
                Step::Opener(_) => {
                    let i = span(o.epoch).expect("real");
                    assert!(o.min <= 1 && (lineage[i].1 == 1 || o.level == 9), "{st:?}");
                    assert!(
                        pos.is_none_or(|p| o.epoch > p.epoch),
                        "{st:?} after {pos:?}"
                    );
                }
                _ => {
                    let p = pos.expect("first step is an opener");
                    assert!(applies(p, &o), "{st:?} at {p:?} ({lineage:?})");
                    if let Step::Marker(_) = st {
                        assert!(markers.contains(&o), "{o:?} is no marker");
                    }
                }
            }
            pos = Some(Pos {
                epoch: o.epoch,
                txid: o.max,
            });
        }
        if !r.steps.is_empty() {
            assert_eq!(r.head, pos, "{r:?}");
        } else {
            assert_eq!(r.head, r.from, "{r:?}");
        }
        if let Some(h) = r.head {
            assert!(on(h), "head {h:?} off the lineage {lineage:?}");
            assert!(
                last.is_none_or(|l| l <= h),
                "cursor went back {last:?} -> {h:?}"
            );
            last = Some(h);
        }
    }
}

fn arb_wop() -> impl Strategy<Value = WOp> {
    prop_oneof![
        4 => any::<u8>().prop_map(WOp::Capture),
        3 => any::<bool>().prop_map(|singles| WOp::Upload { singles }),
        2 => any::<u8>().prop_map(WOp::Fold),
        1 => Just(WOp::Drain),
        1 => Just(WOp::Handoff),
    ]
}

fn arb_op() -> impl Strategy<Value = Op> {
    prop_oneof![
        10 => arb_wop().prop_map(Op::Own),
        3 => (any::<bool>(), any::<bool>(), prop::bool::weighted(0.15))
            .prop_map(|(paged, fleet, stall)| Op::Takeover { paged, fleet, stall }),
        1 => any::<u8>().prop_map(Op::LateRestore),
        3 => (any::<u8>(), arb_wop()).prop_map(|(i, w)| Op::Zombie(i, w)),
        3 => (any::<u64>(), any::<u16>(), prop::bool::weighted(0.15), prop::bool::weighted(0.1))
            .prop_map(|(seed, mid, lose_state, own_unreadable)| Op::Run(RunGen {
                seed,
                mid,
                lose_state,
                own_unreadable,
            })),
    ]
}

fn simulate(
    ops: &[Op],
    grain: Grain,
    gap_lists: u32,
    keep: u8,
    stats: &mut Stats,
) -> Result<(), TestCaseError> {
    stats.cases += 1;
    let mut sim = Sim::default();
    let s = PlanSettings { grain, gap_lists };
    let mut cell = Cell::default();
    let mut records = Vec::new();
    let mut i = 0;
    // The broker's keys still undelivered or pending (any order).
    while i < ops.len() {
        let op = ops[i].clone();
        i += 1;
        let Op::Run(g) = op else {
            sim.apply(&op);
            continue;
        };
        // A random subset of the PUTs so far, at least once each over
        // time is not required (lost keys are recovered by gap LISTs).
        // Or only a suffix of them (older notifications lost or delayed):
        // the low objects of an epoch go missing together, so a later
        // single-TXID L0 looks like its marker.
        let from = match mix(g.seed, u64::MAX) % 3 {
            0 => (mix(g.seed, 1) % (sim.log.len() as u64 + 1)) as usize,
            _ => 0,
        };
        let mut notified: Vec<Obj> = sim
            .log
            .iter()
            .enumerate()
            .skip(from)
            .filter(|(k, _)| from > 0 || mix(g.seed, *k as u64) % 4 < u64::from(keep % 4 + 1))
            .map(|(_, o)| *o)
            .collect();
        notified.extend(cell.pending.iter().copied());
        if g.lose_state && cell.cursor.is_some() {
            cell.missing = true;
        }
        let mut ex = Exec {
            sim: &mut sim,
            ops,
            next: i,
            s,
            records: Vec::new(),
            stats: std::mem::take(stats),
        };
        ex.run(&mut cell, &notified, &g);
        i = ex.next;
        records.extend(ex.records);
        *stats = ex.stats;
    }
    // Every key delivered, own.json current, nothing racing.
    let notified = sim.log.clone();
    let mut ex = Exec {
        sim: &mut sim,
        ops: &[],
        next: 0,
        s,
        records: Vec::new(),
        stats: std::mem::take(stats),
    };
    ex.run(
        &mut cell,
        &notified,
        &RunGen {
            seed: 0,
            mid: 0,
            lose_state: false,
            own_unreadable: false,
        },
    );
    records.extend(ex.records);
    *stats = ex.stats;

    stats.epochs += sim.acts.len() as u32;
    stats.late_writers += sim.acts.values().filter(|a| a.late_first).count() as u32;
    stats.paged_l9 += sim
        .bucket
        .iter()
        .filter(|o| o.level == 9 && sim.acts[&o.epoch].lo > 1)
        .count() as u32;
    stats.paged_l9_steps += records
        .iter()
        .flat_map(|r| &r.steps)
        .filter(|st| st.obj().level == 9 && sim.acts[&st.obj().epoch].lo > 1)
        .count() as u32;
    let Some(lineage) = sim.lineage() else {
        // celld itself restores through a late writer here.
        stats.discarded += 1;
        return Ok(());
    };
    stats.zombie_objs += sim
        .bucket
        .iter()
        .filter(|o| {
            !lineage
                .iter()
                .any(|l| l.0 == o.epoch && l.1 <= o.min && o.max <= l.2)
        })
        .count() as u32;
    check(&lineage, &records, &sim.markers);
    // Liveness: the head, or parked on an empty owner epoch.
    let own = sim.own;
    let head = lineage.last().filter(|l| Some(l.0) == own).map(|l| Pos {
        epoch: l.0,
        txid: l.2,
    });
    match head {
        Some(h) => prop_assert_eq!(
            cell.cursor,
            Some(h),
            "lineage {:?} cell {:?}",
            lineage,
            cell
        ),
        None => prop_assert!(
            own.is_none() || matches!(cell.parked, Some(ParkReason::AwaitingOpener)) || {
                // Nothing past the cursor at all.
                cell.cursor
                    == lineage.last().map(|l| Pos {
                        epoch: l.0,
                        txid: l.2,
                    })
            },
            "lineage {:?} cell {:?}",
            lineage,
            cell
        ),
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(1024))]

    #[test]
    fn prop_model_safety_liveness(
        ops in prop::collection::vec(arb_op(), 1..60),
        fold in any::<bool>(),
        gap_lists in 1u32..4,
        keep in any::<u8>(),
    ) {
        let grain = if fold { Grain::Fold } else { Grain::Finest };
        simulate(&ops, grain, gap_lists, keep, &mut Stats::default())?;
    }
}

// ---- Shrunk failures (plan_model.proptest-regressions), named ----
//
// Seed 1 is `stale_full_listing_never_skips_an_epoch_below_a_later_cut` in
// plan.rs. Seeds 2 and 3 are replayed here op for op.

fn takeover(paged: bool) -> Op {
    Op::Takeover {
        paged,
        fleet: false,
        stall: false,
    }
}

fn own_cap(n: u8) -> Op {
    Op::Own(WOp::Capture(n))
}

fn run_gen(seed: u64, mid: u16, lose_state: bool) -> Op {
    Op::Run(RunGen {
        seed,
        mid,
        lose_state,
        own_unreadable: false,
    })
}

/// Replays a shrunk case (`fold = false`, `gap_lists = 1`).
fn replay(ops: &[Op], keep: u8) -> Stats {
    let mut st = Stats::default();
    simulate(ops, Grain::Finest, 1, keep, &mut st).expect("case");
    st
}

/// Seed 2. Epochs 3 (`1-1`), 4 (paged, marker 2) and 7 (paged, marker 3,
/// over empty epochs 5 and 6 at its restore) form the chain; then fenced
/// epoch 5 uploads a late L0 `1-2` that ends exactly at the cut epoch 7's
/// marker sets, and fenced epoch 1 writes a late L9. A run in between loses
/// its state (rebuild of `(4, 2)`) and another is cut short (truncate).
/// Over today's bucket the walk down from epoch 7 cannot tell epoch 5's
/// `1-2` from epoch 4's link (a TXID coincidence celld's own restore shares),
/// so the model discards the lineage. What still holds: the rebuild and
/// every proven step stay on objects that exist, decisions are
/// order-independent, no LIST loops, every run decides within
/// `MAX_ROUNDS`, and pending keys are past the head.
#[test]
fn late_fenced_l0_ending_at_a_paged_cut_is_celld_own_phantom() {
    let ops = [
        takeover(false),
        own_cap(0),
        own_cap(0),
        own_cap(0),
        own_cap(0),
        own_cap(0),
        takeover(false),
        own_cap(0),
        own_cap(0),
        takeover(false),
        Op::Zombie(0, WOp::Drain),
        own_cap(108),
        Op::Own(WOp::Upload { singles: false }),
        takeover(true),
        Op::Zombie(0, WOp::Handoff),
        takeover(false),
        takeover(false),
        takeover(true),
        run_gen(1795633161941427245, 3264, false),
        Op::LateRestore(0),
        own_cap(0),
        takeover(false),
        own_cap(0),
        Op::Own(WOp::Drain),
        takeover(false),
        Op::Zombie(92, WOp::Capture(17)),
        takeover(false),
        run_gen(0, 0, true),
        Op::Zombie(229, WOp::Upload { singles: false }),
    ];
    let st = replay(&ops, 21);
    assert_eq!(st.discarded, 1, "{st:?}");
    assert!(st.rebuilds >= 1 && st.truncated >= 1, "{st:?}");
}

/// Seed 3. Fenced epoch 1 writes a late L9 `1-4` and L0s; epoch 2 writes
/// `1-1`; epoch 3 restores to epoch 2 and uploads singles `1..=14`; epoch 4
/// writes nothing; paged epoch 5's marker `15` links across the empty
/// epoch 4 to epoch 3's end. A first sight must bootstrap from epoch 3's
/// opener through the marker to `(5, 15)`, never through epoch 1.
#[test]
fn bootstrap_links_paged_marker_across_empty_epoch_past_fenced_late_l9() {
    let ops = [
        takeover(false),
        own_cap(3),
        takeover(false),
        Op::Zombie(0, WOp::Handoff),
        Op::Zombie(0, WOp::Drain),
        own_cap(0),
        Op::Own(WOp::Drain),
        Op::Zombie(0, WOp::Capture(189)),
        takeover(false),
        own_cap(58),
        own_cap(1),
        own_cap(42),
        own_cap(1),
        Op::Zombie(30, WOp::Upload { singles: false }),
        own_cap(3),
        Op::Own(WOp::Upload { singles: true }),
        takeover(false),
        takeover(true),
        run_gen(11203628833732313704, 0, false),
        own_cap(0),
        own_cap(0),
        own_cap(0),
        own_cap(0),
    ];
    let st = replay(&ops, 0);
    assert_eq!(st.discarded, 0, "the case must check a lineage: {st:?}");
    assert!(st.markers >= 1 && st.late_writers >= 1, "{st:?}");
}

/// The model reaches the cases it is meant to attack: markers, openers
/// over a dropped tail, cross-epoch steps, rebuilds, Unproven replans,
/// parks, late writers and objects outside the lineage, and most cases are
/// not discarded.
#[test]
fn model_coverage() {
    use proptest::strategy::ValueTree;
    use proptest::test_runner::{Config, RngAlgorithm, TestRng, TestRunner};
    let mut runner = TestRunner::new_with_rng(
        Config::default(),
        TestRng::from_seed(RngAlgorithm::ChaCha, &[7; 32]),
    );
    let strat = (
        prop::collection::vec(arb_op(), 1..60),
        any::<bool>(),
        1u32..4,
        any::<u8>(),
    );
    let mut st = Stats::default();
    for _ in 0..400 {
        let (ops, fold, gap_lists, keep) = strat.new_tree(&mut runner).expect("tree").current();
        let grain = if fold { Grain::Fold } else { Grain::Finest };
        simulate(&ops, grain, gap_lists, keep, &mut st).expect("case");
    }
    eprintln!("{st:?} (MAX_ROUNDS {MAX_ROUNDS})");
    assert!(st.discarded * 10 < st.cases * 3, "{st:?}");
    for (what, n) in [
        ("markers", st.markers),
        ("openers_after_cursor", st.openers_after_cursor),
        ("cross_epoch", st.cross_epoch),
        ("dropped", st.dropped),
        ("rebuilds", st.rebuilds),
        ("replans", st.replans),
        ("awaiting", st.awaiting),
        ("late_writers", st.late_writers),
        ("zombie_objs", st.zombie_objs),
        ("truncated", st.truncated),
        ("paged_l9", st.paged_l9),
        ("paged_l9_steps", st.paged_l9_steps),
    ] {
        assert!(n >= 10, "{what}: {st:?}");
    }
}
