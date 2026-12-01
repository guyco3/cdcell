// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! `RestLake` against a real Iceberg REST catalog (Lakekeeper): the same
//! contract suite as `MemLake` (`lake_contract`), plus REST-only cases
//! (real sequence-number 409s, data files committed from another process,
//! the fence's manifest list).
//!
//! `#[ignore]`d: run with `e2e/it/run.sh` (brings up Lakekeeper, Postgres
//! and MinIO, runs `cargo test --test lake_rest_it -- --ignored`, tears
//! down). Settings are the `RestConfig::from_env` variables with
//! `CDCELL_IT_` in place of `CDCELL_` (`CDCELL_IT_CATALOG`,
//! `CDCELL_IT_WAREHOUSE`, `CDCELL_IT_LAKE_S3_ENDPOINT`, ...).

#[macro_use]
mod lake_contract;

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU32, Ordering};

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
use async_trait::async_trait;
use bytes::Bytes;
use cdcell::iceberg_out::{OutRow, OutValue};
use cdcell::lake::layout::{self, TableName};
use cdcell::lake::rest::{RestConfig, RestLake};
use cdcell::lake::{AddColumns, BatchCommit, CommitErr, Fault, Lake};
use futures::TryStreamExt;
use iceberg::spec::PrimitiveType;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use lake_contract::{emit_rows, fx, Harness, Snap};

fn config() -> RestConfig {
    RestConfig::from_vars(|k| std::env::var(k.replacen("CDCELL_", "CDCELL_IT_", 1)).ok())
        .expect("CDCELL_IT_CATALOG and CDCELL_IT_WAREHOUSE (see e2e/it/run.sh)")
}

/// A script name no other test (or earlier run) uses.
fn script() -> String {
    static N: AtomicU32 = AtomicU32::new(0);
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros();
    format!("it{now}x{}", N.fetch_add(1, Ordering::Relaxed))
}

async fn rest() -> (RestLake, String) {
    (RestLake::connect(&config()).await.unwrap(), script())
}

lake_contract_suite!(rest(), #[ignore = "needs a REST catalog: e2e/it/run.sh"]);

async fn table(lake: &RestLake, t: &TableName) -> iceberg::table::Table {
    lake.table(t).await.unwrap().expect("table exists")
}

async fn file_paths(t: &iceberg::table::Table, snapshot: i64) -> Vec<String> {
    let tasks: Vec<_> = t
        .scan()
        .snapshot_id(snapshot)
        .build()
        .unwrap()
        .plan_files()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    tasks.into_iter().map(|t| t.data_file_path).collect()
}

/// One Arrow value as an [`OutValue`] (the types cdcell writes).
fn value(col: &dyn Array, i: usize) -> OutValue {
    if col.is_null(i) {
        return OutValue::Null;
    }
    match col.data_type() {
        DataType::Int64 => {
            OutValue::Long(col.as_primitive::<arrow_array::types::Int64Type>().value(i))
        }
        DataType::Int32 => {
            OutValue::Long(col.as_primitive::<arrow_array::types::Int32Type>().value(i) as i64)
        }
        DataType::Float64 => OutValue::Double(
            col.as_primitive::<arrow_array::types::Float64Type>()
                .value(i),
        ),
        DataType::Utf8 => OutValue::Str(col.as_string::<i32>().value(i).to_string()),
        DataType::LargeUtf8 => OutValue::Str(col.as_string::<i64>().value(i).to_string()),
        DataType::Binary => OutValue::Bin(col.as_binary::<i32>().value(i).to_vec()),
        DataType::LargeBinary => OutValue::Bin(col.as_binary::<i64>().value(i).to_vec()),
        DataType::Timestamp(TimeUnit::Microsecond, _) => OutValue::Ts(
            col.as_primitive::<arrow_array::types::TimestampMicrosecondType>()
                .value(i),
        ),
        DataType::Map(..) => {
            let m = col.as_map().value(i);
            let (k, v) = (m.column(0), m.column(1));
            OutValue::Map(
                (0..m.len())
                    .map(|j| match (value(k.as_ref(), j), value(v.as_ref(), j)) {
                        (OutValue::Str(k), OutValue::Str(v)) => (k, v),
                        other => panic!("map entry {other:?}"),
                    })
                    .collect(),
            )
        }
        other => panic!("unexpected arrow type {other:?}"),
    }
}

fn to_rows(batches: &[RecordBatch]) -> Vec<OutRow> {
    let mut out = Vec::new();
    for b in batches {
        for i in 0..b.num_rows() {
            out.push(
                b.schema()
                    .fields()
                    .iter()
                    .zip(b.columns())
                    .map(|(f, c)| (f.name().clone(), value(c.as_ref(), i)))
                    .collect(),
            );
        }
    }
    out
}

#[async_trait]
impl Harness for RestLake {
    fn fail_next_commit(&self, fault: Fault) {
        RestLake::fail_next_commit(self, fault)
    }
    async fn land_late(&self) -> Vec<Result<(), CommitErr>> {
        RestLake::land_late(self).await
    }
    async fn rows(&self, t: &TableName) -> Vec<OutRow> {
        let Some(t) = self.table(t).await.unwrap() else {
            return Vec::new();
        };
        if t.metadata().current_snapshot().is_none() {
            return Vec::new();
        }
        let batches: Vec<RecordBatch> = t
            .scan()
            .select_all()
            .build()
            .unwrap()
            .to_arrow()
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        to_rows(&batches)
    }
    async fn snapshots(&self, name: &TableName) -> Vec<Snap> {
        let t = table(self, name).await;
        let m = t.metadata();
        let mut chain = Vec::new();
        let mut cur = m.current_snapshot().cloned();
        while let Some(s) = cur {
            cur = s
                .parent_snapshot_id()
                .and_then(|p| m.snapshot_by_id(p).cloned());
            chain.push(s);
        }
        chain.reverse();
        let mut out = Vec::new();
        for s in &chain {
            let mut files = file_paths(&t, s.snapshot_id()).await;
            if let Some(p) = s.parent_snapshot_id() {
                let before = file_paths(&t, p).await;
                files.retain(|f| !before.contains(f));
            }
            files.sort();
            let mut summary: BTreeMap<String, String> = s
                .summary()
                .additional_properties
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            summary.insert(
                "operation".into(),
                format!("{:?}", s.summary().operation).to_lowercase(),
            );
            out.push(Snap { summary, files });
        }
        out
    }
    async fn file(&self, t: &TableName, path: &str) -> Option<Vec<u8>> {
        let store = self.data_store(t).await.unwrap();
        store.get(path).await.unwrap().map(|b| b.to_vec())
    }
    async fn corrupt_file(&self, t: &TableName, path: &str) {
        let store = self.data_store(t).await.unwrap();
        let mut bytes = store.get(path).await.unwrap().expect("file").to_vec();
        bytes.push(0);
        store.put_overwrite(path, Bytes::from(bytes)).await.unwrap();
    }
    async fn external_commit(&self, name: &TableName) {
        // an append of no files: a new main snapshot, as a compaction
        // commit would make (the table's sequence number moves)
        let t = table(self, name).await;
        let tx = Transaction::new(&t);
        let tx = tx
            .fast_append()
            .set_snapshot_properties(HashMap::from([(
                "cdcell.test".to_string(),
                "external".to_string(),
            )]))
            .apply(tx)
            .unwrap();
        tx.commit(self.catalog().as_ref()).await.unwrap();
    }
}

// ---------------------------------------------------------------------------
// REST only

/// A request built before another writer moved the table lands after it:
/// Lakekeeper rejects the whole transaction with a 409 (sequence number /
/// `assert-ref-snapshot-id(main)`), nothing applies, the fence head is
/// still ours, and the rebuilt resend commits the same files.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a REST catalog: e2e/it/run.sh"]
async fn it_sequence_conflict_409_then_rebuild() {
    let (lake, s) = rest().await;
    let f = fx(&lake, &s).await;
    let c = f.batch(1, 11, "a", &[1]).await;
    lake.fail_next_commit(Fault::LandsLate);
    assert!(matches!(
        lake.commit_batch(&c).await,
        Err(CommitErr::Ambiguous(_))
    ));
    lake.external_commit(&f.orders.table).await;
    let late = Harness::land_late(&lake).await;
    assert!(
        matches!(late[..], [Err(CommitErr::Conflict(_))]),
        "{late:?}"
    );
    assert_eq!(f.head().await.snapshot_id, Some(c.fence_expect));
    assert!(f.rows(&f.progress).await.is_empty(), "nothing applied");
    lake.commit_batch(&c).await.unwrap();
    assert_eq!(f.head().await.snapshot_id, Some(11));
    assert_eq!(f.rows(&f.orders).await.len(), 1);
    let snaps = lake.snapshots(&f.orders.table).await;
    assert_eq!(snaps.len(), 2);
    assert_eq!(snaps[1].files, vec![c.tables[0].files[0].path.clone()]);
}

/// Files staged by one process (their `StagedFile` serialized as the stage
/// task's `p<k>.json` would carry it) commit from another, after the
/// schema moved on (bounds decoded with the staged schema id).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a REST catalog: e2e/it/run.sh"]
async fn it_data_file_json_across_processes_evolved_schema() {
    let (stager, s) = rest().await;
    let f = fx(&stager, &s).await;
    let staged = f.batch(1, 11, "a", &[1, 2]).await;
    let json =
        serde_json::to_string(&staged.tables.iter().map(|t| &t.files).collect::<Vec<_>>()).unwrap();
    let AddColumns::Applied(m) = stager
        .add_columns(&f.orders.table, 0, &[("later".into(), PrimitiveType::Long)])
        .await
        .unwrap()
    else {
        panic!("not applied")
    };
    assert_eq!(m.schema_id(), 1);

    let committer = RestLake::connect(&config()).await.unwrap();
    let files: Vec<Vec<cdcell::lake::StagedFile>> = serde_json::from_str(&json).unwrap();
    let c = BatchCommit {
        tables: staged
            .tables
            .iter()
            .zip(files)
            .map(|(t, files)| cdcell::lake::TableAppend { files, ..t.clone() })
            .collect(),
        ..staged.clone()
    };
    assert!(c.tables[0].files.iter().all(|f| f.schema_id == 0));
    committer.commit_batch(&c).await.unwrap();
    assert_eq!(committer.fence_head(&f.fence).await.unwrap().batch, Some(1));
    let rows = f.rows(&f.orders).await;
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|r| r.get("later") == Some(&OutValue::Null)));
    // the manifest keeps the column bounds: a filtered scan prunes by them
    let t = table(&committer, &f.orders.table).await;
    let tasks: Vec<_> = t
        .scan()
        .with_filter(
            iceberg::expr::Reference::new("__cell_id").equal_to(iceberg::spec::Datum::string("zz")),
        )
        .build()
        .unwrap()
        .plan_files()
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert!(tasks.is_empty(), "pruned by __cell_id bounds");
    assert_eq!(
        committer
            .live_keys(&f.orders.table, "a")
            .await
            .unwrap()
            .len(),
        2
    );
}

/// The fence snapshots carry the verified shapes: on branch `run` (main
/// untouched), with a readable empty manifest list and the summaries.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a REST catalog: e2e/it/run.sh"]
async fn it_fence_branch_snapshots() {
    let (lake, s) = rest().await;
    let f = fx(&lake, &s).await;
    lake.commit_batch(&f.batch(3, 11, "a", &[1]).await)
        .await
        .unwrap();
    let t = table(&lake, &f.fence).await;
    let m = t.metadata();
    assert!(m.current_snapshot().is_none(), "main branch untouched");
    let head = m.snapshot_for_ref(layout::FENCE_BRANCH).unwrap();
    assert_eq!(head.snapshot_id(), 11);
    assert_eq!(head.parent_snapshot_id(), Some(1));
    let p = &head.summary().additional_properties;
    assert_eq!(p[layout::SUMMARY_BATCH], "3");
    assert_eq!(p[layout::SUMMARY_LAST_BATCH], "3");
    assert_eq!(p[layout::SUMMARY_FENCE_OWNER], "run-a");
    let bytes = t
        .file_io()
        .new_input(head.manifest_list())
        .unwrap()
        .read()
        .await
        .unwrap();
    let list = iceberg::spec::ManifestList::parse_with_version(&bytes, m.format_version()).unwrap();
    assert!(list.entries().is_empty());
    // the data tables' snapshots carry the batch
    let o = table(&lake, &f.orders.table).await;
    let snap = o.metadata().current_snapshot().unwrap();
    assert_eq!(
        snap.summary().additional_properties[layout::SUMMARY_BATCH],
        "3"
    );
}

/// `connect` fails fast on a warehouse the catalog does not know.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a REST catalog: e2e/it/run.sh"]
async fn it_connect_rejects_unknown_warehouse() {
    let cfg = RestConfig {
        warehouse: "no-such-warehouse-cdcell".into(),
        ..config()
    };
    let err = RestLake::connect(&cfg).await.err().expect("fails");
    assert!(format!("{err:#}").contains("/v1/config"), "{err:#}");
}

/// The rows written match the emitted ones (types round-trip).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs a REST catalog: e2e/it/run.sh"]
async fn it_rows_round_trip_types() {
    let (lake, s) = rest().await;
    let f = fx(&lake, &s).await;
    let mut rows = emit_rows("a", 1, 1, 0, &[5]);
    rows[0].insert(
        "__raw".into(),
        OutValue::Map(vec![("x".into(), "1".into())]),
    );
    let files = f.stage(1, &f.orders, rows.clone()).await;
    lake.commit_batch(&f.commit(1, 11, vec![(&f.orders, files)]))
        .await
        .unwrap();
    let got = lake_contract::normalized(f.rows(&f.orders).await, &layout::CHANGE_SORT);
    assert_eq!(got, lake_contract::normalized(rows, &layout::CHANGE_SORT));
}
