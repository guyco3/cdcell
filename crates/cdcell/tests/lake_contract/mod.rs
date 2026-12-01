// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! The behavioral contract of a [`Lake`] (design §3.3, §3.4, §6), one
//! suite run against every implementation: `tests/lake_mem.rs`
//! ([`MemLake`]) and `tests/lake_rest_it.rs` (`RestLake` on a real
//! Lakekeeper). A test takes a fresh lake and a script name of its own (so
//! REST tests do not share tables). [`Harness`] is what a test needs beyond
//! the trait: fault injection, and reading back what was committed.

#![allow(dead_code)]

use std::collections::{BTreeMap, BTreeSet};

use async_trait::async_trait;
use cdcell::batch::obj::Pos;
use cdcell::iceberg_out::{OutRow, OutValue};
use cdcell::lake::layout::{self, TableName, Writer};
use cdcell::lake::mem::MemLake;
use cdcell::lake::{
    ensure_columns, AddColumns, BatchCommit, CommitErr, Fault, FenceHead, Lake, LakeError,
    PartitionCfg, StagedFile, TableAppend, TableMeta, TableSpec,
};
use cdcell_core::schema::{Affinity, Column, TableInfo};
use cdcell_core::{Op, RowChange, Value};
use iceberg::spec::PrimitiveType;

/// A main-branch snapshot: its summary and the data files it added.
#[derive(Clone, Debug)]
pub struct Snap {
    pub summary: BTreeMap<String, String>,
    pub files: Vec<String>,
}

#[async_trait]
pub trait Harness: Lake {
    /// The next commit-like call fails as `fault` ([`Fault`]).
    fn fail_next_commit(&self, fault: Fault);
    /// Lands the requests held by [`Fault::LandsLate`].
    async fn land_late(&self) -> Vec<Result<(), CommitErr>>;
    /// The committed rows of the table (current snapshot, any order).
    async fn rows(&self, table: &TableName) -> Vec<OutRow>;
    /// Main-branch snapshots, oldest first.
    async fn snapshots(&self, table: &TableName) -> Vec<Snap>;
    /// The bytes at a data file path.
    async fn file(&self, table: &TableName, path: &str) -> Option<Vec<u8>>;
    /// Replaces a staged file's bytes (storage changed under it).
    async fn corrupt_file(&self, table: &TableName, path: &str);
    /// Another writer (`maintain`, a compaction) commits a snapshot that
    /// adds no rows to the table's main branch.
    async fn external_commit(&self, table: &TableName);
}

#[async_trait]
impl Harness for MemLake {
    fn fail_next_commit(&self, fault: Fault) {
        MemLake::fail_next_commit(self, fault)
    }
    async fn land_late(&self) -> Vec<Result<(), CommitErr>> {
        MemLake::land_late(self)
    }
    async fn rows(&self, table: &TableName) -> Vec<OutRow> {
        MemLake::rows(self, table)
    }
    async fn snapshots(&self, table: &TableName) -> Vec<Snap> {
        MemLake::snapshots(self, table)
            .into_iter()
            .map(|s| Snap {
                summary: s.summary,
                files: s.files,
            })
            .collect()
    }
    async fn file(&self, _: &TableName, path: &str) -> Option<Vec<u8>> {
        MemLake::file(self, path)
    }
    async fn corrupt_file(&self, _: &TableName, path: &str) {
        MemLake::corrupt_file(self, path)
    }
    async fn external_commit(&self, table: &TableName) {
        MemLake::external_commit(self, table).unwrap()
    }
}

/// Generates one `#[tokio::test]` per contract test, each calling
/// `lake_contract::<name>(&lake, &script)` with `(lake, script) = $make.await`.
macro_rules! lake_contract_suite {
    ($make:expr $(, #[$m:meta])*) => {
        lake_contract_suite!(@tests $make, [$(#[$m])*],
            ensure_table_declares_spec_and_sort_and_is_idempotent,
            write_files_deterministic_sorted_one_file_per_partition,
            write_files_create_only_same_bytes_ok_different_fails,
            write_files_rejects_unknown_column_and_stale_spec,
            round_trip_emit_rows_progress_and_fence,
            commit_all_tables_or_none,
            stale_fence_rejects_whole_transaction,
            take_fence_copies_last_batch,
            take_fence_invalidates_older_holder,
            ambiguous_fault_classified_by_fence_head,
            ambiguous_late_apply_then_resend_409_is_committed,
            late_take_fences_off_commit,
            conflict_then_rebuild_succeeds_with_same_files,
            non_default_spec_file_rejected,
            add_existing_column_errors,
            add_columns_stale_schema_conflicts,
            ensure_columns_recomputes_after_conflict,
            properties_set_in_commit
        );
    };
    (@tests $make:expr, $attrs:tt, $($name:ident),*) => {
        $( lake_contract_suite!(@one $make, $attrs, $name); )*
    };
    (@one $make:expr, [$($attr:tt)*], $name:ident) => {
        $($attr)*
        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn $name() {
            let (lake, script) = $make.await;
            lake_contract::$name(&lake, &script).await;
        }
    };
}

// ---------------------------------------------------------------------------
// Fixture

const CLASS: &str = "Room";
const DAY_US: i64 = 86_400_000_000;
pub const PLANNED_AT: i64 = 1_800_000_000_000_000;

pub fn info(name: &str) -> TableInfo {
    let col = |name: &str, decl: &str, affinity| Column {
        name: name.into(),
        decl_type: decl.into(),
        affinity,
        not_null: false,
        default: Value::Null,
        generated: None,
    };
    TableInfo {
        name: name.into(),
        root: 2,
        sql: format!("CREATE TABLE {name}(id INTEGER PRIMARY KEY, note TEXT)"),
        without_rowid: false,
        columns: vec![
            col("id", "INTEGER", Affinity::Integer),
            col("note", "TEXT", Affinity::Text),
        ],
        record_order: vec![0, 1],
        rowid_alias: Some(0),
        pk: vec![0],
    }
}

/// emit-shaped rows for `cell` at `(epoch, txid)`: inserts of `ids`,
/// captured on day `day`, the fingerprint mapped to version 1.
pub fn emit_rows(cell: &str, epoch: u64, txid: u64, day: i64, ids: &[i64]) -> Vec<OutRow> {
    let ctx = cdcell::emit::Ctx {
        cell,
        epoch,
        txid,
        capture_ms: day * DAY_US / 1000 + 5,
        now_us: PLANNED_AT,
        kind: cdcell::emit::Kind::Streamed,
    };
    let changes: Vec<RowChange> = ids
        .iter()
        .map(|&id| RowChange {
            table: "orders".into(),
            op: Op::Insert,
            key: vec![Value::Integer(id)],
            before: None,
            after: Some(vec![
                ("id".into(), Value::Integer(id)),
                ("note".into(), Value::Text(format!("n{id}"))),
            ]),
        })
        .collect();
    cdcell::emit::rows(&ctx, &|t| (t == "orders").then(|| info(t)), &changes)
        .into_iter()
        .map(|(_, mut r)| {
            r.remove(cdcell::emit::FINGERPRINT);
            r.insert("__schema_version".into(), OutValue::Long(1));
            r
        })
        .collect()
}

pub fn delete_row(cell: &str, epoch: u64, txid: u64, id: i64) -> OutRow {
    let mut r = emit_rows(cell, epoch, txid, 0, &[id]).remove(0);
    r.insert("__op".into(), OutValue::Str("d".into()));
    r.remove("note");
    r
}

/// Rows without null values (an absent column reads back as null), sorted
/// by the change-log order.
pub fn normalized(rows: Vec<OutRow>, sort: &[&str]) -> Vec<OutRow> {
    let mut rows: Vec<OutRow> = rows
        .into_iter()
        .map(|r| {
            r.into_iter()
                .filter(|(_, v)| !matches!(v, OutValue::Null))
                .collect()
        })
        .collect();
    layout::sort_rows(&mut rows, sort);
    rows
}

pub struct Fx<'a, L: Harness> {
    pub lake: &'a L,
    pub orders: TableMeta,
    pub items: TableMeta,
    pub progress: TableMeta,
    pub fence: TableName,
    pub head: i64,
}

pub async fn fx<'a, L: Harness>(lake: &'a L, script: &str) -> Fx<'a, L> {
    let part: PartitionCfg = layout::DEFAULT_PARTITION.parse().unwrap();
    let orders = lake
        .ensure_table(&TableSpec::change(script, CLASS, &info("orders"), part.clone()).unwrap())
        .await
        .unwrap();
    let items = lake
        .ensure_table(&TableSpec::change(script, CLASS, &info("items"), part).unwrap())
        .await
        .unwrap();
    let progress = lake
        .ensure_table(&TableSpec::progress(script).unwrap())
        .await
        .unwrap();
    let fence = lake
        .ensure_table(&TableSpec::fence(script).unwrap())
        .await
        .unwrap()
        .table;
    let head = lake
        .take_fence(&fence, &FenceHead::default(), 1, "run-a")
        .await
        .unwrap()
        .snapshot_id
        .unwrap();
    Fx {
        lake,
        orders,
        items,
        progress,
        fence,
        head,
    }
}

impl<L: Harness> Fx<'_, L> {
    pub async fn stage(&self, seq: u64, t: &TableMeta, rows: Vec<OutRow>) -> Vec<StagedFile> {
        self.lake
            .write_files(seq, Writer::Task(0), &t.table, t.spec_id(), rows)
            .await
            .unwrap()
    }

    pub fn commit(
        &self,
        seq: u64,
        fence_new: i64,
        parts: Vec<(&TableMeta, Vec<StagedFile>)>,
    ) -> BatchCommit {
        BatchCommit {
            seq,
            fence: self.fence.clone(),
            fence_expect: self.head,
            fence_new,
            owner: "run-a".into(),
            tables: parts
                .into_iter()
                .map(|(t, files)| TableAppend {
                    table: t.table.clone(),
                    files,
                    properties: BTreeMap::new(),
                })
                .collect(),
        }
    }

    /// A batch: orders rows for `cell`, plus its progress file.
    pub async fn batch(&self, seq: u64, fence_new: i64, cell: &str, ids: &[i64]) -> BatchCommit {
        let files = self
            .stage(seq, &self.orders, emit_rows(cell, 1, seq, 0, ids))
            .await;
        let prog = self
            .lake
            .write_files(
                seq,
                Writer::Committer,
                &self.progress.table,
                self.progress.spec_id(),
                vec![layout::progress_row(
                    cell,
                    Pos {
                        epoch: 1,
                        txid: seq,
                    },
                    0,
                    PLANNED_AT,
                    seq,
                )],
            )
            .await
            .unwrap();
        self.commit(
            seq,
            fence_new,
            vec![(&self.orders, files), (&self.progress, prog)],
        )
    }

    pub async fn head(&self) -> FenceHead {
        self.lake.fence_head(&self.fence).await.unwrap()
    }

    pub async fn rows(&self, t: &TableMeta) -> Vec<OutRow> {
        self.lake.rows(&t.table).await
    }
}

// ---------------------------------------------------------------------------
// The suite

pub async fn ensure_table_declares_spec_and_sort_and_is_idempotent<L: Harness>(
    lake: &L,
    script: &str,
) {
    let f = fx(lake, script).await;
    assert_eq!(f.orders.spec.fields().len(), 1);
    assert_eq!(f.orders.spec.fields()[0].name, "__ts_day");
    assert_eq!(f.orders.sort_columns(), layout::CHANGE_SORT);
    assert_eq!(f.progress.sort_columns(), layout::PROGRESS_SORT);
    assert_eq!(f.progress.spec.fields()[0].name, "committed_at_day");
    assert_eq!(f.orders.properties["cdcell.original-name"], "orders");
    assert_eq!(f.orders.schema_id(), 0);
    // existing table: returned as is, its spec untouched
    let again = lake
        .ensure_table(
            &TableSpec::change(
                script,
                CLASS,
                &info("orders"),
                "month(__ts)".parse().unwrap(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(again.spec, f.orders.spec);
    assert_eq!(
        lake.load_table(&f.orders.table)
            .await
            .unwrap()
            .unwrap()
            .spec,
        f.orders.spec
    );
    let missing = TableName::new(f.orders.table.ns.clone(), "nope");
    assert!(lake.load_table(&missing).await.unwrap().is_none());
    assert!(matches!(
        lake.fence_head(&missing).await,
        Err(LakeError::NoSuchTable(_))
    ));
}

pub async fn write_files_deterministic_sorted_one_file_per_partition<L: Harness>(
    lake: &L,
    script: &str,
) {
    let f = fx(lake, script).await;
    let mut rows = emit_rows("b", 1, 2, 1, &[2, 1]);
    rows.extend(emit_rows("a", 1, 3, 0, &[3]));
    rows.extend(emit_rows("a", 1, 2, 1, &[9]));
    let files = f.stage(7, &f.orders, rows.clone()).await;
    let names: Vec<_> = files
        .iter()
        .map(|s| s.path.rsplit_once("/data/").unwrap().1.to_string())
        .collect();
    assert_eq!(
        names,
        [
            "__ts_day=1970-01-01/b7-t0-00000.parquet",
            "__ts_day=1970-01-02/b7-t0-00000.parquet"
        ]
    );
    assert_eq!(files[0].partition, "__ts_day=1970-01-01");
    assert_eq!(files[1].rows, 3);
    assert!(files.iter().all(|s| s.spec_id == 0 && s.schema_id == 0));
    // the rerun: same paths, same bytes, accepted
    let mut shuffled = rows.clone();
    shuffled.reverse();
    let again = f.stage(7, &f.orders, shuffled).await;
    assert!(files.iter().zip(&again).all(|(a, b)| a.same_file(b)));
    // the file's rows are in sort order, and the bytes are real Parquet
    let bytes = lake.file(&f.orders.table, &files[1].path).await.unwrap();
    assert_eq!(bytes.len() as u64, files[1].size);
    let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
        bytes::Bytes::from(bytes),
    )
    .unwrap();
    assert_eq!(
        reader.metadata().file_metadata().created_by(),
        Some(layout::CREATED_BY)
    );
    let batches: Vec<_> = reader.build().unwrap().map(|b| b.unwrap()).collect();
    use arrow_array::cast::AsArray;
    let cells: Vec<String> = batches
        .iter()
        .flat_map(|b| {
            let c = b
                .column_by_name("__cell_id")
                .unwrap()
                .as_string::<i32>()
                .clone();
            let k = b
                .column_by_name("__key")
                .unwrap()
                .as_string::<i32>()
                .clone();
            (0..b.num_rows())
                .map(move |i| format!("{}{}", c.value(i), k.value(i)))
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(cells, ["a[9]", "b[1]", "b[2]"]);
    // nothing is visible before a commit
    assert!(f.rows(&f.orders).await.is_empty());
}

pub async fn write_files_create_only_same_bytes_ok_different_fails<L: Harness>(
    lake: &L,
    script: &str,
) {
    let f = fx(lake, script).await;
    f.stage(3, &f.orders, emit_rows("a", 1, 1, 0, &[1])).await;
    f.stage(3, &f.orders, emit_rows("a", 1, 1, 0, &[1])).await;
    let err = lake
        .write_files(
            3,
            Writer::Task(0),
            &f.orders.table,
            0,
            emit_rows("a", 1, 1, 0, &[2]),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, LakeError::FileExists { .. }), "{err}");
    // another task or seq writes its own paths
    f.stage(4, &f.orders, emit_rows("a", 1, 1, 0, &[2])).await;
    lake.write_files(
        3,
        Writer::Task(1),
        &f.orders.table,
        0,
        emit_rows("a", 1, 1, 0, &[2]),
    )
    .await
    .unwrap();
    assert!(f.stage(3, &f.orders, vec![]).await.is_empty());
}

pub async fn write_files_rejects_unknown_column_and_stale_spec<L: Harness>(lake: &L, script: &str) {
    let f = fx(lake, script).await;
    let mut rows = emit_rows("a", 1, 1, 0, &[1]);
    rows[0].insert("extra".into(), OutValue::Long(1));
    let err = lake
        .write_files(1, Writer::Task(0), &f.orders.table, 0, rows)
        .await
        .unwrap_err();
    assert!(matches!(err, LakeError::UnknownColumn { ref column, .. } if column == "extra"));
    let err = lake
        .write_files(
            1,
            Writer::Task(0),
            &f.orders.table,
            5,
            emit_rows("a", 1, 1, 0, &[1]),
        )
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        LakeError::SpecChanged {
            expected: 5,
            actual: 0,
            ..
        }
    ));
}

pub async fn round_trip_emit_rows_progress_and_fence<L: Harness>(lake: &L, script: &str) {
    let f = fx(lake, script).await;
    let c = f.batch(1, 11, "Room:aa", &[2, 1]).await;
    lake.commit_batch(&c).await.unwrap();
    let rows = normalized(f.rows(&f.orders).await, &layout::CHANGE_SORT);
    let want = normalized(emit_rows("Room:aa", 1, 1, 0, &[2, 1]), &layout::CHANGE_SORT);
    assert_eq!(rows, want);
    let prog = f.rows(&f.progress).await;
    assert_eq!(prog.len(), 1);
    assert_eq!(prog[0]["committed_at"], OutValue::Ts(PLANNED_AT));
    assert_eq!(prog[0]["batch"], OutValue::Long(1));
    let snaps = lake.snapshots(&f.orders.table).await;
    assert_eq!(snaps.len(), 1);
    assert_eq!(snaps[0].summary[layout::SUMMARY_BATCH], "1");
    assert_eq!(
        f.head().await,
        FenceHead {
            snapshot_id: Some(11),
            batch: Some(1),
            last_batch: Some(1),
            owner: Some("run-a".into())
        }
    );
    let live = lake.live_keys(&f.orders.table, "Room:aa").await.unwrap();
    assert_eq!(live, BTreeSet::from(["[1]".to_string(), "[2]".to_string()]));
    // a later delete hides the key; other cells are not affected
    let files = f
        .stage(2, &f.orders, vec![delete_row("Room:aa", 1, 5, 1)])
        .await;
    let c2 = BatchCommit {
        fence_expect: 11,
        ..f.commit(2, 12, vec![(&f.orders, files)])
    };
    lake.commit_batch(&c2).await.unwrap();
    let live = lake.live_keys(&f.orders.table, "Room:aa").await.unwrap();
    assert_eq!(live, BTreeSet::from(["[2]".to_string()]));
    assert!(lake
        .live_keys(&f.orders.table, "Room:bb")
        .await
        .unwrap()
        .is_empty());
    assert!(lake
        .live_keys(&f.items.table, "Room:aa")
        .await
        .unwrap()
        .is_empty());
    let missing = TableName::new(f.orders.table.ns.clone(), "nope");
    assert!(lake
        .live_keys(&missing, "Room:aa")
        .await
        .unwrap()
        .is_empty());
}

pub async fn commit_all_tables_or_none<L: Harness>(lake: &L, script: &str) {
    let f = fx(lake, script).await;
    let o = f.stage(1, &f.orders, emit_rows("a", 1, 1, 0, &[1])).await;
    let mut i = f.stage(1, &f.items, emit_rows("a", 1, 1, 0, &[1])).await;
    // the second table's file does not match its record
    lake.corrupt_file(&f.items.table, &i[0].path).await;
    let c = f.commit(1, 11, vec![(&f.orders, o.clone()), (&f.items, i.clone())]);
    let err = lake.commit_batch(&c).await.unwrap_err();
    assert!(matches!(err, CommitErr::Rejected(_)), "{err}");
    assert!(err.definitely_not_applied());
    assert!(
        f.rows(&f.orders).await.is_empty(),
        "first table not applied"
    );
    assert_eq!(f.head().await.snapshot_id, Some(f.head));
    // a missing file, a duplicate table: rejected too, nothing applied
    i[0].path.push_str(".missing");
    let c = f.commit(1, 11, vec![(&f.orders, o.clone()), (&f.items, i)]);
    let err = lake.commit_batch(&c).await.unwrap_err();
    assert!(matches!(err, CommitErr::Rejected(_)), "{err}");
    let c = f.commit(1, 11, vec![(&f.orders, o.clone()), (&f.orders, o.clone())]);
    let err = lake.commit_batch(&c).await.unwrap_err();
    assert!(matches!(err, CommitErr::Rejected(_)), "{err}");
    assert!(f.rows(&f.orders).await.is_empty());
    // the valid part alone commits
    lake.commit_batch(&f.commit(1, 11, vec![(&f.orders, o.clone())]))
        .await
        .unwrap();
    assert_eq!(f.rows(&f.orders).await.len(), 1);
    // re-adding a committed file is rejected (no duplicate rows)
    let c = BatchCommit {
        fence_expect: 11,
        ..f.commit(2, 12, vec![(&f.orders, o)])
    };
    let err = lake.commit_batch(&c).await.unwrap_err();
    assert!(matches!(err, CommitErr::Rejected(_)), "{err}");
    assert_eq!(f.rows(&f.orders).await.len(), 1);
    assert_eq!(f.head().await.snapshot_id, Some(11));
}

pub async fn stale_fence_rejects_whole_transaction<L: Harness>(lake: &L, script: &str) {
    let f = fx(lake, script).await;
    let c = f.batch(1, 11, "a", &[1]).await;
    let stale = BatchCommit {
        fence_expect: 999,
        ..c.clone()
    };
    let err = lake.commit_batch(&stale).await.unwrap_err();
    assert!(matches!(err, CommitErr::Conflict(_)), "{err}");
    assert!(f.rows(&f.orders).await.is_empty());
    assert!(f.rows(&f.progress).await.is_empty());
    // a reused fence snapshot id is rejected
    let reused = BatchCommit {
        fence_new: f.head,
        ..c.clone()
    };
    let err = lake.commit_batch(&reused).await.unwrap_err();
    assert!(matches!(err, CommitErr::Rejected(_)), "{err}");
    lake.commit_batch(&c).await.unwrap();
    // the same commit again: the fence moved, 409, still applied once
    let err = lake.commit_batch(&c).await.unwrap_err();
    assert!(matches!(err, CommitErr::Conflict(_)), "{err}");
    assert_eq!(f.rows(&f.orders).await.len(), 1);
}

pub async fn take_fence_copies_last_batch<L: Harness>(lake: &L, script: &str) {
    let f = fx(lake, script).await;
    // first take: branch absent, no last batch
    let h = f.head().await;
    assert_eq!(h.snapshot_id, Some(1));
    assert_eq!(h.last_committed(), None);
    assert_eq!(h.owner.as_deref(), Some("run-a"));
    lake.commit_batch(&f.batch(4, 11, "a", &[1]).await)
        .await
        .unwrap();
    let h = f.head().await;
    let taken = lake.take_fence(&f.fence, &h, 21, "run-b").await.unwrap();
    assert_eq!(taken.snapshot_id, Some(21));
    assert_eq!(taken.batch, None);
    assert_eq!(taken.last_batch, Some(4));
    assert_eq!(taken.last_committed(), Some(4));
    assert_eq!(taken.owner.as_deref(), Some("run-b"));
    assert_eq!(f.head().await, taken);
    // a take over a take keeps it
    let again = lake
        .take_fence(&f.fence, &taken, 22, "run-c")
        .await
        .unwrap();
    assert_eq!(again.last_committed(), Some(4));
    assert_eq!(f.head().await, again);
    // a take with a stale expectation conflicts
    let err = lake
        .take_fence(&f.fence, &taken, 23, "run-d")
        .await
        .unwrap_err();
    assert!(matches!(err, CommitErr::Conflict(_)), "{err}");
    // a first take over an existing branch conflicts too
    let err = lake
        .take_fence(&f.fence, &FenceHead::default(), 24, "run-e")
        .await
        .unwrap_err();
    assert!(matches!(err, CommitErr::Conflict(_)), "{err}");
}

pub async fn take_fence_invalidates_older_holder<L: Harness>(lake: &L, script: &str) {
    let f = fx(lake, script).await;
    let c = f.batch(1, 11, "a", &[1]).await;
    // a new holder takes the fence while run-a is paused before its commit
    let h = f.head().await;
    lake.take_fence(&f.fence, &h, 21, "run-b").await.unwrap();
    let err = lake.commit_batch(&c).await.unwrap_err();
    assert!(matches!(err, CommitErr::Conflict(_)), "{err}");
    assert!(f.rows(&f.orders).await.is_empty());
    // run-a classifies: the head is neither its new id nor its expected one
    let head = f.head().await.snapshot_id;
    assert!(head != Some(c.fence_new) && head != Some(c.fence_expect));
}

pub async fn ambiguous_fault_classified_by_fence_head<L: Harness>(lake: &L, script: &str) {
    let f = fx(lake, script).await;
    let c = f.batch(1, 11, "a", &[1]).await;
    lake.fail_next_commit(Fault::LostResponse);
    let err = lake.commit_batch(&c).await.unwrap_err();
    assert!(!err.definitely_not_applied());
    // classify by the fence head: our new id → committed
    assert_eq!(f.head().await.snapshot_id, Some(c.fence_new));
    assert_eq!(f.rows(&f.orders).await.len(), 1);
    // a lost request: nothing applied, the head is still ours → resend
    let c = BatchCommit {
        fence_expect: 11,
        ..f.batch(2, 12, "a", &[2]).await
    };
    lake.fail_next_commit(Fault::LostRequest);
    let err = lake.commit_batch(&c).await.unwrap_err();
    assert!(matches!(err, CommitErr::Ambiguous(_)), "{err}");
    assert_eq!(f.head().await.snapshot_id, Some(c.fence_expect));
    lake.commit_batch(&c).await.unwrap();
    assert_eq!(f.head().await.snapshot_id, Some(12));
    assert_eq!(f.rows(&f.orders).await.len(), 2);
}

pub async fn ambiguous_late_apply_then_resend_409_is_committed<L: Harness>(lake: &L, script: &str) {
    // design §3.3: an ambiguous commit that lands late, followed by a
    // resend that gets 409, is still committed (once)
    let f = fx(lake, script).await;
    let c = f.batch(1, 11, "a", &[1, 2]).await;
    lake.fail_next_commit(Fault::LandsLate);
    let err = lake.commit_batch(&c).await.unwrap_err();
    assert!(matches!(err, CommitErr::Ambiguous(_)), "{err}");
    // the committer reloads: still the expected head, so it resends; the
    // held request lands first
    assert_eq!(f.head().await.snapshot_id, Some(c.fence_expect));
    let landed = lake.land_late().await;
    assert!(matches!(landed[..], [Ok(())]), "{landed:?}");
    let err = lake.commit_batch(&c).await.unwrap_err();
    assert!(matches!(err, CommitErr::Conflict(_)), "{err}");
    assert_eq!(f.head().await.snapshot_id, Some(c.fence_new), "committed");
    assert_eq!(f.rows(&f.orders).await.len(), 2, "rows appear once");
    assert_eq!(f.rows(&f.progress).await.len(), 1);

    // the other order: the resend wins, the late request is fenced off
    let c = BatchCommit {
        fence_expect: 11,
        ..f.batch(2, 12, "a", &[3, 4]).await
    };
    lake.fail_next_commit(Fault::LandsLate);
    assert!(lake.commit_batch(&c).await.is_err());
    lake.commit_batch(&c).await.unwrap();
    let late = lake.land_late().await;
    assert!(
        matches!(late[..], [Err(CommitErr::Conflict(_))]),
        "{late:?}"
    );
    assert_eq!(f.rows(&f.orders).await.len(), 4, "rows appear once");
}

pub async fn late_take_fences_off_commit<L: Harness>(lake: &L, script: &str) {
    let f = fx(lake, script).await;
    let h = f.head().await;
    lake.fail_next_commit(Fault::LandsLate);
    let err = lake
        .take_fence(&f.fence, &h, 21, "run-b")
        .await
        .unwrap_err();
    assert!(matches!(err, CommitErr::Ambiguous(_)), "{err}");
    // run-a commits before the take lands; the late take then conflicts
    lake.commit_batch(&f.batch(1, 11, "a", &[1]).await)
        .await
        .unwrap();
    let late = lake.land_late().await;
    assert!(
        matches!(late[..], [Err(CommitErr::Conflict(_))]),
        "{late:?}"
    );
    assert_eq!(f.head().await.snapshot_id, Some(11));
}

pub async fn conflict_then_rebuild_succeeds_with_same_files<L: Harness>(lake: &L, script: &str) {
    let f = fx(lake, script).await;
    let c = f.batch(1, 11, "a", &[1]).await;
    // maintain commits to the table; our commit gets a 409
    lake.external_commit(&f.orders.table).await;
    lake.fail_next_commit(Fault::Conflict);
    let err = lake.commit_batch(&c).await.unwrap_err();
    assert!(matches!(err, CommitErr::Conflict(_)) && err.definitely_not_applied());
    // head still ours → the 409 was another table: resend, same files
    assert_eq!(f.head().await.snapshot_id, Some(c.fence_expect));
    lake.commit_batch(&c).await.unwrap();
    let snaps = lake.snapshots(&f.orders.table).await;
    assert_eq!(snaps.len(), 2);
    assert_eq!(snaps[1].files, vec![c.tables[0].files[0].path.clone()]);
    assert_eq!(snaps[1].summary[layout::SUMMARY_BATCH], "1");
    assert_eq!(f.rows(&f.orders).await.len(), 1);
}

pub async fn non_default_spec_file_rejected<L: Harness>(lake: &L, script: &str) {
    let f = fx(lake, script).await;
    let files = f.stage(1, &f.orders, emit_rows("a", 1, 1, 0, &[1])).await;
    let sort: Vec<String> = layout::CHANGE_SORT.iter().map(|c| c.to_string()).collect();
    let m = lake
        .evolve_spec(&f.orders.table, &"month(__ts)".parse().unwrap(), &sort)
        .await
        .unwrap();
    assert_eq!(m.spec_id(), 1);
    assert_eq!(m.spec.fields()[0].name, "__ts_month");
    assert_eq!(m.sort.fields, f.orders.sort.fields, "sort unchanged");
    // idempotent
    let again = lake
        .evolve_spec(&f.orders.table, &"month(__ts)".parse().unwrap(), &sort)
        .await
        .unwrap();
    assert_eq!(again.spec_id(), 1);
    let err = lake
        .commit_batch(&f.commit(1, 11, vec![(&f.orders, files)]))
        .await
        .unwrap_err();
    assert!(matches!(err, CommitErr::Rejected(_)), "{err}");
    assert!(matches!(
        lake.write_files(
            2,
            Writer::Task(0),
            &f.orders.table,
            0,
            emit_rows("a", 1, 1, 0, &[1])
        )
        .await,
        Err(LakeError::SpecChanged { .. })
    ));
    // restaged under the new spec: commits
    let files = f.stage(2, &m, emit_rows("a", 1, 1, 0, &[1])).await;
    assert!(
        files[0].path.contains("/__ts_month=0/"),
        "{}",
        files[0].path
    );
    lake.commit_batch(&f.commit(2, 11, vec![(&m, files)]))
        .await
        .unwrap();
    assert_eq!(f.rows(&f.orders).await.len(), 1);
}

pub async fn add_existing_column_errors<L: Harness>(lake: &L, script: &str) {
    let f = fx(lake, script).await;
    let t = &f.orders.table;
    let r = lake
        .add_columns(t, 0, &[("note".into(), PrimitiveType::String)])
        .await;
    assert!(matches!(r, Err(LakeError::ColumnExists { ref column, .. }) if column == "note"));
    let AddColumns::Applied(m) = lake
        .add_columns(t, 0, &[("v".into(), PrimitiveType::Long)])
        .await
        .unwrap()
    else {
        panic!("not applied")
    };
    assert_eq!(m.schema_id(), 1);
    assert!(m.schema.field_by_name("v").is_some_and(|f| !f.required));
    assert_eq!(lake.load_table(t).await.unwrap().unwrap().schema_id(), 1);
}

pub async fn add_columns_stale_schema_conflicts<L: Harness>(lake: &L, script: &str) {
    let f = fx(lake, script).await;
    let t = &f.orders.table;
    let AddColumns::Applied(_) = lake
        .add_columns(t, 0, &[("v".into(), PrimitiveType::Long)])
        .await
        .unwrap()
    else {
        panic!("not applied")
    };
    // stale expected schema id: conflict, nothing applied
    let AddColumns::Conflict(cur) = lake
        .add_columns(t, 0, &[("w".into(), PrimitiveType::Long)])
        .await
        .unwrap()
    else {
        panic!("no conflict")
    };
    assert_eq!(cur.schema_id(), 1);
    assert!(cur.schema.field_by_name("w").is_none());
    assert!(cur.schema.field_by_name("v").is_some());
    // retried against the current schema: applied
    let AddColumns::Applied(m) = lake
        .add_columns(t, cur.schema_id(), &[("w".into(), PrimitiveType::Long)])
        .await
        .unwrap()
    else {
        panic!("not applied")
    };
    assert_eq!(m.schema_id(), 2);
    let ids: BTreeSet<i32> = m.schema.as_struct().fields().iter().map(|f| f.id).collect();
    assert_eq!(ids.len(), m.schema.as_struct().fields().len(), "fresh ids");
}

pub async fn ensure_columns_recomputes_after_conflict<L: Harness>(lake: &L, script: &str) {
    let f = fx(lake, script).await;
    let t = f.orders.table.clone();
    let mut rows = emit_rows("a", 1, 1, 0, &[1]);
    rows[0].insert("v".into(), OutValue::Long(7));
    // another task adds `v` as a string first
    lake.add_columns(&t, 0, &[("v".into(), PrimitiveType::String)])
        .await
        .unwrap();
    let m = ensure_columns(lake, &t, &mut rows).await.unwrap();
    assert_eq!(rows[0].get("v__long"), Some(&OutValue::Long(7)));
    assert!(!rows[0].contains_key("v"));
    assert!(m.schema.field_by_name("v__long").is_some());
    // the files are written with the new schema id, and commit
    let files = f.stage(1, &m, rows.clone()).await;
    assert_eq!(files[0].schema_id, m.schema_id());
    lake.commit_batch(&f.commit(1, 11, vec![(&m, files)]))
        .await
        .unwrap();
    let got = f.rows(&f.orders).await;
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].get("v__long"), Some(&OutValue::Long(7)));
    // nothing missing: no schema change
    let before = m.schema_id();
    let m = ensure_columns(lake, &t, &mut rows).await.unwrap();
    assert_eq!(m.schema_id(), before);
}

pub async fn properties_set_in_commit<L: Harness>(lake: &L, script: &str) {
    let f = fx(lake, script).await;
    let mut c = f.batch(1, 11, "a", &[1]).await;
    c.tables[0]
        .properties
        .insert(layout::PROP_SCHEMAS.into(), r#"{"fp":1}"#.into());
    // a table with only properties: no snapshot
    c.tables.push(TableAppend {
        table: f.items.table.clone(),
        files: Vec::new(),
        properties: BTreeMap::from([(layout::PROP_SCHEMAS.into(), r#"{"fp":2}"#.into())]),
    });
    lake.commit_batch(&c).await.unwrap();
    let m = lake.load_table(&f.orders.table).await.unwrap().unwrap();
    assert_eq!(m.properties[layout::PROP_SCHEMAS], r#"{"fp":1}"#);
    let m = lake.load_table(&f.items.table).await.unwrap().unwrap();
    assert_eq!(m.properties[layout::PROP_SCHEMAS], r#"{"fp":2}"#);
    assert!(lake.snapshots(&f.items.table).await.is_empty());
}
