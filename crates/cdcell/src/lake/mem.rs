// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! [`MemLake`]: an in-memory [`Lake`] with the commit semantics the
//! exactly-once argument relies on (design §3.3, §3.4):
//!
//! - tables with schemas, partition specs, sort orders and snapshots
//!   (summaries included);
//! - create-only data files holding real Parquet bytes (rewriting a path
//!   with other bytes fails);
//! - the fence branch, with optimistic concurrency on its head;
//! - atomic multi-table commits: every requirement is checked before
//!   anything is applied;
//! - fault injection for commit classification: rejected (409), lost
//!   request, lost response (applied), and a request that lands late.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use iceberg::spec::{NestedField, PartitionSpec, PrimitiveType, Schema, Struct, Type};

use super::layout::{self, TableName, Writer};
use super::{
    check_columns, encode_parquet, sha256_hex, AddColumns, BatchCommit, CommitErr, FenceHead, Lake,
    LakeError, PartitionCfg, StagedFile, TableMeta, TableSpec,
};
use crate::iceberg_out::{OutRow, OutValue};

/// How the next commit-like call ([`Lake::commit_batch`],
/// [`Lake::take_fence`]) fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// Rejected as a 409 [`CommitErr::Conflict`] (e.g. a table's sequence
    /// number moved): nothing applied.
    Conflict,
    /// The request is lost: nothing applied, [`CommitErr::Ambiguous`].
    LostRequest,
    /// The response is lost: applied, then [`CommitErr::Ambiguous`].
    LostResponse,
    /// [`CommitErr::Ambiguous`] now; the request is held and lands (its
    /// requirements checked then) at [`MemLake::land_late`].
    LandsLate,
}

/// A committed snapshot of one table (or a fence branch snapshot).
#[derive(Clone, Debug)]
pub struct MemSnapshot {
    pub id: i64,
    pub summary: BTreeMap<String, String>,
    /// Data files added by this snapshot.
    pub files: Vec<String>,
}

struct MemTable {
    meta: TableMeta,
    location: String,
    schemas: BTreeMap<i32, Arc<Schema>>,
    specs: BTreeMap<i32, PartitionSpec>,
    /// Main-branch snapshots, oldest first.
    snapshots: Vec<MemSnapshot>,
    /// Branch snapshots (the fence's `run`), and branch heads.
    branch_snapshots: Vec<MemSnapshot>,
    refs: BTreeMap<String, i64>,
}

impl MemTable {
    fn has_file(&self, path: &str) -> bool {
        self.snapshots
            .iter()
            .any(|s| s.files.iter().any(|f| f == path))
    }
    fn has_snapshot(&self, id: i64) -> bool {
        self.snapshots
            .iter()
            .chain(&self.branch_snapshots)
            .any(|s| s.id == id)
    }
}

struct MemFile {
    bytes: Vec<u8>,
    /// The rows the bytes encode (read back without a Parquet reader).
    rows: Vec<OutRow>,
}

enum Held {
    Commit(BatchCommit),
    Take {
        fence: TableName,
        expect: FenceHead,
        new_id: i64,
        owner: String,
    },
}

#[derive(Default)]
struct State {
    tables: BTreeMap<TableName, MemTable>,
    files: BTreeMap<String, MemFile>,
    faults: VecDeque<Fault>,
    held: Vec<Held>,
    /// Applied commit-like calls (batch commits, takes, external commits).
    commits: u64,
    next_snapshot_id: i64,
}

/// An in-memory lake. Cheap to share: wrap in an `Arc`.
#[derive(Default)]
pub struct MemLake {
    st: Mutex<State>,
}

fn table_err(t: &TableName) -> LakeError {
    LakeError::NoSuchTable(t.clone())
}

impl MemLake {
    pub fn new() -> MemLake {
        MemLake::default()
    }

    /// Makes the next commit-like call fail as `fault` (queued in order).
    pub fn fail_next_commit(&self, fault: Fault) {
        self.st.lock().unwrap().faults.push_back(fault);
    }

    /// Lands every request held by [`Fault::LandsLate`], in order, each
    /// checked against the lake as it is now; returns their outcomes.
    pub fn land_late(&self) -> Vec<Result<(), CommitErr>> {
        let mut st = self.st.lock().unwrap();
        let held = std::mem::take(&mut st.held);
        held.into_iter()
            .map(|h| match h {
                Held::Commit(c) => st.commit(&c),
                Held::Take {
                    fence,
                    expect,
                    new_id,
                    owner,
                } => st.take(&fence, &expect, new_id, &owner).map(|_| ()),
            })
            .collect()
    }

    /// Another writer (`maintain`, a customer's compaction) commits an
    /// empty snapshot to the table's main branch.
    pub fn external_commit(&self, table: &TableName) -> Result<(), LakeError> {
        let mut st = self.st.lock().unwrap();
        let id = st.snapshot_id();
        let t = st.tables.get_mut(table).ok_or_else(|| table_err(table))?;
        t.snapshots.push(MemSnapshot {
            id,
            summary: BTreeMap::from([("operation".into(), "replace".into())]),
            files: Vec::new(),
        });
        st.commits += 1;
        Ok(())
    }

    /// Applied commit-like calls so far.
    pub fn commits(&self) -> u64 {
        self.st.lock().unwrap().commits
    }

    /// Every table, by name.
    pub fn tables(&self) -> Vec<TableName> {
        self.st.lock().unwrap().tables.keys().cloned().collect()
    }

    /// Committed rows of the table: snapshots in commit order, each file's
    /// rows in file order. Empty for a missing table.
    pub fn rows(&self, table: &TableName) -> Vec<OutRow> {
        let st = self.st.lock().unwrap();
        st.committed_rows(table).cloned().collect()
    }

    /// Main-branch snapshots of the table, oldest first.
    pub fn snapshots(&self, table: &TableName) -> Vec<MemSnapshot> {
        let st = self.st.lock().unwrap();
        st.tables
            .get(table)
            .map(|t| t.snapshots.clone())
            .unwrap_or_default()
    }

    /// The bytes at a data file path, committed or not.
    pub fn file(&self, path: &str) -> Option<Vec<u8>> {
        self.st
            .lock()
            .unwrap()
            .files
            .get(path)
            .map(|f| f.bytes.clone())
    }

    /// Every data file path written, committed or not.
    pub fn files(&self) -> Vec<String> {
        self.st.lock().unwrap().files.keys().cloned().collect()
    }

    /// Written files no snapshot references (abandoned batches, §6.3).
    pub fn orphan_files(&self) -> Vec<String> {
        let st = self.st.lock().unwrap();
        st.files
            .keys()
            .filter(|p| !st.tables.values().any(|t| t.has_file(p)))
            .cloned()
            .collect()
    }

    /// Replaces a file's bytes (a test hook: storage that changed under a
    /// staged file, which the commit must reject).
    pub fn corrupt_file(&self, path: &str) {
        if let Some(f) = self.st.lock().unwrap().files.get_mut(path) {
            f.bytes.push(0);
        }
    }
}

impl State {
    fn snapshot_id(&mut self) -> i64 {
        // well away from the ids tests pick for the fence
        self.next_snapshot_id += 1;
        1_000_000 + self.next_snapshot_id
    }

    fn table(&self, t: &TableName) -> Result<&MemTable, LakeError> {
        self.tables.get(t).ok_or_else(|| table_err(t))
    }

    fn committed_rows<'a>(&'a self, table: &TableName) -> impl Iterator<Item = &'a OutRow> + 'a {
        self.tables
            .get(table)
            .into_iter()
            .flat_map(|t| t.snapshots.iter())
            .flat_map(|s| s.files.iter())
            .filter_map(|p| self.files.get(p))
            .flat_map(|f| f.rows.iter())
    }

    fn fence_head(&self, fence: &TableName) -> Result<FenceHead, LakeError> {
        let t = self.table(fence)?;
        let Some(&id) = t.refs.get(layout::FENCE_BRANCH) else {
            return Ok(FenceHead::default());
        };
        let s = t
            .branch_snapshots
            .iter()
            .find(|s| s.id == id)
            .expect("branch head snapshot");
        let num = |k: &str| s.summary.get(k).and_then(|v| v.parse().ok());
        Ok(FenceHead {
            snapshot_id: Some(id),
            batch: num(layout::SUMMARY_BATCH),
            last_batch: num(layout::SUMMARY_LAST_BATCH),
            owner: s.summary.get(layout::SUMMARY_FENCE_OWNER).cloned(),
        })
    }

    /// Checks the fence requirement: branch head == `expect`, `new_id`
    /// fresh.
    fn check_fence(
        &self,
        fence: &TableName,
        expect: Option<i64>,
        new_id: i64,
    ) -> Result<(), CommitErr> {
        let t = self
            .tables
            .get(fence)
            .ok_or_else(|| CommitErr::Rejected(format!("no fence table {fence}")))?;
        let head = t.refs.get(layout::FENCE_BRANCH).copied();
        if head != expect {
            return Err(CommitErr::Conflict(format!(
                "{fence}: branch {} is at {head:?}, expected {expect:?}",
                layout::FENCE_BRANCH
            )));
        }
        if t.has_snapshot(new_id) {
            return Err(CommitErr::Rejected(format!(
                "{fence}: snapshot id {new_id} already exists"
            )));
        }
        Ok(())
    }

    fn push_fence(&mut self, fence: &TableName, id: i64, summary: BTreeMap<String, String>) {
        let t = self.tables.get_mut(fence).expect("checked");
        t.branch_snapshots.push(MemSnapshot {
            id,
            summary,
            files: Vec::new(),
        });
        t.refs.insert(layout::FENCE_BRANCH.to_string(), id);
    }

    fn take(
        &mut self,
        fence: &TableName,
        expect: &FenceHead,
        new_id: i64,
        owner: &str,
    ) -> Result<FenceHead, CommitErr> {
        self.check_fence(fence, expect.snapshot_id, new_id)?;
        let mut summary =
            BTreeMap::from([(layout::SUMMARY_FENCE_OWNER.to_string(), owner.to_string())]);
        if let Some(b) = expect.last_committed() {
            summary.insert(layout::SUMMARY_LAST_BATCH.to_string(), b.to_string());
        }
        self.push_fence(fence, new_id, summary);
        self.commits += 1;
        Ok(self.fence_head(fence).expect("fence table"))
    }

    /// Every requirement of a batch commit, checked before anything applies.
    fn check_commit(&self, c: &BatchCommit) -> Result<(), CommitErr> {
        self.check_fence(&c.fence, Some(c.fence_expect), c.fence_new)?;
        let mut seen = BTreeSet::new();
        for a in &c.tables {
            let rej = |m: String| CommitErr::Rejected(format!("{}: {m}", a.table));
            if !seen.insert(&a.table) {
                return Err(rej("table appears twice".into()));
            }
            let t = self
                .tables
                .get(&a.table)
                .ok_or_else(|| rej("no such table".into()))?;
            let mut paths = BTreeSet::new();
            for f in &a.files {
                if f.spec_id != t.meta.spec_id() {
                    // iceberg fast_append: "Data file partition spec id does
                    // not match table default partition spec id"
                    return Err(rej(format!(
                        "file {} has spec {}, the default is {}",
                        f.path,
                        f.spec_id,
                        t.meta.spec_id()
                    )));
                }
                if !t.schemas.contains_key(&f.schema_id) {
                    return Err(rej(format!(
                        "file {}: unknown schema {}",
                        f.path, f.schema_id
                    )));
                }
                if !f.path.starts_with(&format!("{}/", t.location)) {
                    return Err(rej(format!("file {} is outside the table", f.path)));
                }
                match self.files.get(&f.path) {
                    None => return Err(rej(format!("file {} does not exist", f.path))),
                    Some(m)
                        if m.bytes.len() as u64 != f.size || sha256_hex(&m.bytes) != f.sha256 =>
                    {
                        return Err(rej(format!("file {} does not match its record", f.path)))
                    }
                    Some(_) => {}
                }
                if t.has_file(&f.path) || !paths.insert(&f.path) {
                    // iceberg check_duplicate
                    return Err(rej(format!("file {} is already in the table", f.path)));
                }
            }
        }
        Ok(())
    }

    fn commit(&mut self, c: &BatchCommit) -> Result<(), CommitErr> {
        self.check_commit(c)?;
        let batch = c.seq.to_string();
        for a in &c.tables {
            let id = self.snapshot_id();
            let t = self.tables.get_mut(&a.table).expect("checked");
            for (k, v) in &a.properties {
                t.meta.properties.insert(k.clone(), v.clone());
            }
            if !a.files.is_empty() {
                t.snapshots.push(MemSnapshot {
                    id,
                    summary: BTreeMap::from([
                        ("operation".into(), "append".into()),
                        (layout::SUMMARY_BATCH.to_string(), batch.clone()),
                    ]),
                    files: a.files.iter().map(|f| f.path.clone()).collect(),
                });
            }
        }
        self.push_fence(
            &c.fence,
            c.fence_new,
            BTreeMap::from([
                (layout::SUMMARY_BATCH.to_string(), batch.clone()),
                (layout::SUMMARY_LAST_BATCH.to_string(), batch),
                (layout::SUMMARY_FENCE_OWNER.to_string(), c.owner.clone()),
            ]),
        );
        self.commits += 1;
        Ok(())
    }

    /// Takes the next fault for a commit-like call; `Err` when it decides
    /// the outcome before anything is checked.
    fn pre_fault(&mut self, held: impl FnOnce() -> Held) -> Result<Option<Fault>, CommitErr> {
        match self.faults.pop_front() {
            Some(Fault::Conflict) => Err(CommitErr::Conflict("injected: 409".into())),
            Some(Fault::LostRequest) => Err(CommitErr::Ambiguous("injected: request lost".into())),
            Some(Fault::LandsLate) => {
                self.held.push(held());
                Err(CommitErr::Ambiguous("injected: request delayed".into()))
            }
            f => Ok(f),
        }
    }
}

fn lost_response() -> CommitErr {
    CommitErr::Ambiguous("injected: applied, response lost".into())
}

#[async_trait]
impl Lake for MemLake {
    async fn ensure_table(&self, spec: &TableSpec) -> Result<TableMeta, LakeError> {
        let mut st = self.st.lock().unwrap();
        if let Some(t) = st.tables.get(&spec.table) {
            return Ok(t.meta.clone());
        }
        let schema = Arc::new(
            spec.schema
                .clone()
                .into_builder()
                .with_schema_id(0)
                .build()?,
        );
        let pspec = layout::bind_spec(&spec.partition, &schema, 0)?;
        let sort = layout::sort_order(&schema, &spec.sort)?;
        let mut properties = spec.properties.clone();
        properties.insert("format-version".into(), "2".into());
        let meta = TableMeta {
            table: spec.table.clone(),
            schema: schema.clone(),
            spec: pspec.clone(),
            sort,
            properties,
        };
        let location = format!("mem://lake/{}/{}", spec.table.ns.join("/"), spec.table.name);
        st.tables.insert(
            spec.table.clone(),
            MemTable {
                meta: meta.clone(),
                location,
                schemas: BTreeMap::from([(0, schema)]),
                specs: BTreeMap::from([(0, pspec)]),
                snapshots: Vec::new(),
                branch_snapshots: Vec::new(),
                refs: BTreeMap::new(),
            },
        );
        Ok(meta)
    }

    async fn load_table(&self, table: &TableName) -> Result<Option<TableMeta>, LakeError> {
        Ok(self
            .st
            .lock()
            .unwrap()
            .tables
            .get(table)
            .map(|t| t.meta.clone()))
    }

    async fn evolve_spec(
        &self,
        table: &TableName,
        partition: &PartitionCfg,
        sort: &[String],
    ) -> Result<TableMeta, LakeError> {
        let mut st = self.st.lock().unwrap();
        let t = st.tables.get_mut(table).ok_or_else(|| table_err(table))?;
        let m = &t.meta;
        let Some(ch) = layout::spec_change(&m.schema, &m.spec, &m.sort, partition, sort)? else {
            return Ok(t.meta.clone());
        };
        if let Some(unbound) = ch.spec {
            let id = t.specs.keys().max().copied().unwrap_or(-1) + 1;
            let spec = unbound.with_spec_id(id).bind(t.meta.schema.clone())?;
            t.specs.insert(id, spec.clone());
            t.meta.spec = spec;
        }
        if let Some(order) = ch.sort {
            let id = t.meta.sort.order_id.max(0) + 1;
            t.meta.sort = order.with_order_id(id);
        }
        Ok(t.meta.clone())
    }

    async fn add_columns(
        &self,
        table: &TableName,
        expect_schema_id: i32,
        cols: &[(String, PrimitiveType)],
    ) -> Result<AddColumns, LakeError> {
        let mut st = self.st.lock().unwrap();
        let t = st.tables.get_mut(table).ok_or_else(|| table_err(table))?;
        if t.meta.schema_id() != expect_schema_id {
            return Ok(AddColumns::Conflict(t.meta.clone()));
        }
        let cur = t.meta.schema.clone();
        let mut fields: Vec<_> = cur.as_struct().fields().to_vec();
        let mut id = cur.highest_field_id();
        for (name, ty) in cols {
            if fields.iter().any(|f| &f.name == name) {
                return Err(LakeError::ColumnExists {
                    table: table.clone(),
                    column: name.clone(),
                });
            }
            id += 1;
            fields.push(Arc::new(NestedField::optional(
                id,
                name,
                Type::Primitive(ty.clone()),
            )));
        }
        let schema_id = expect_schema_id + 1;
        let schema = Arc::new(
            Schema::builder()
                .with_schema_id(schema_id)
                .with_fields(fields)
                .build()?,
        );
        t.schemas.insert(schema_id, schema.clone());
        t.meta.schema = schema;
        Ok(AddColumns::Applied(t.meta.clone()))
    }

    async fn write_files(
        &self,
        seq: u64,
        writer: Writer,
        table: &TableName,
        spec_id: i32,
        mut rows: Vec<OutRow>,
    ) -> Result<Vec<StagedFile>, LakeError> {
        let mut st = self.st.lock().unwrap();
        let t = st.table(table)?;
        let meta = t.meta.clone();
        let location = t.location.clone();
        if meta.spec_id() != spec_id {
            return Err(LakeError::SpecChanged {
                table: table.clone(),
                expected: spec_id,
                actual: meta.spec_id(),
            });
        }
        check_columns(table, &meta.schema, &rows)?;
        layout::sort_rows(&mut rows, &meta.sort_columns());
        let mut groups: BTreeMap<String, (Struct, Vec<OutRow>)> = BTreeMap::new();
        for row in rows {
            let (path, value) = layout::partition_of(&meta.spec, &meta.schema, &row)?;
            groups
                .entry(path)
                .or_insert_with(|| (value, Vec::new()))
                .1
                .push(row);
        }
        let mut out = Vec::with_capacity(groups.len());
        for (partition, (_value, rows)) in groups {
            let refs: Vec<&OutRow> = rows.iter().collect();
            let bytes = encode_parquet(&meta.schema, &refs)?;
            let path = format!(
                "{location}/{}",
                layout::data_file_path(&partition, seq, writer, 0)
            );
            let file = StagedFile {
                path: path.clone(),
                size: bytes.len() as u64,
                sha256: sha256_hex(&bytes),
                rows: rows.len() as u64,
                spec_id,
                schema_id: meta.schema_id(),
                partition: partition.clone(),
                data_file: serde_json::json!({"partition": partition, "rows": rows.len()})
                    .to_string(),
            };
            match st.files.get(&path) {
                Some(f) if f.bytes == bytes => {}
                Some(_) => return Err(LakeError::FileExists { path }),
                None => {
                    st.files.insert(path, MemFile { bytes, rows });
                }
            }
            out.push(file);
        }
        Ok(out)
    }

    async fn fence_head(&self, fence: &TableName) -> Result<FenceHead, LakeError> {
        self.st.lock().unwrap().fence_head(fence)
    }

    async fn take_fence(
        &self,
        fence: &TableName,
        expect: &FenceHead,
        new_id: i64,
        owner: &str,
    ) -> Result<FenceHead, CommitErr> {
        let mut st = self.st.lock().unwrap();
        let fault = st.pre_fault(|| Held::Take {
            fence: fence.clone(),
            expect: expect.clone(),
            new_id,
            owner: owner.to_string(),
        })?;
        let head = st.take(fence, expect, new_id, owner)?;
        match fault {
            Some(Fault::LostResponse) => Err(lost_response()),
            _ => Ok(head),
        }
    }

    async fn commit_batch(&self, commit: &BatchCommit) -> Result<(), CommitErr> {
        let mut st = self.st.lock().unwrap();
        let fault = st.pre_fault(|| Held::Commit(commit.clone()))?;
        st.commit(commit)?;
        match fault {
            Some(Fault::LostResponse) => Err(lost_response()),
            _ => Ok(()),
        }
    }

    async fn live_keys(
        &self,
        table: &TableName,
        cell: &str,
    ) -> Result<BTreeSet<String>, LakeError> {
        let st = self.st.lock().unwrap();
        let s = |r: &OutRow, c: &str| match r.get(c) {
            Some(OutValue::Str(v)) => v.clone(),
            _ => String::new(),
        };
        let l = |r: &OutRow, c: &str| match r.get(c) {
            Some(OutValue::Long(v)) => *v,
            _ => 0,
        };
        let rows = st
            .committed_rows(table)
            .filter(|r| s(r, "__cell_id") == cell)
            .map(|r| (s(r, "__key"), s(r, "__op"), l(r, "__epoch"), l(r, "__txid")));
        Ok(crate::resync::live_keys(rows))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::obj::Pos;
    use crate::lake::{ensure_columns, TableAppend};
    use cdcell_core::schema::{Affinity, Column, TableInfo};
    use cdcell_core::{Op, RowChange, Value};

    const SCRIPT: &str = "app";
    const CLASS: &str = "Room";
    const DAY_US: i64 = 86_400_000_000;
    const PLANNED_AT: i64 = 1_800_000_000_000_000;

    fn info(name: &str) -> TableInfo {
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
    fn emit_rows(cell: &str, epoch: u64, txid: u64, day: i64, ids: &[i64]) -> Vec<OutRow> {
        let ctx = crate::emit::Ctx {
            cell,
            epoch,
            txid,
            capture_ms: day * DAY_US / 1000 + 5,
            now_us: PLANNED_AT,
            kind: crate::emit::Kind::Streamed,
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
        crate::emit::rows(&ctx, &|t| (t == "orders").then(|| info(t)), &changes)
            .into_iter()
            .map(|(_, mut r)| {
                r.remove(crate::emit::FINGERPRINT);
                r.insert("__schema_version".into(), OutValue::Long(1));
                r
            })
            .collect()
    }

    fn delete_row(cell: &str, epoch: u64, txid: u64, id: i64) -> OutRow {
        let mut r = emit_rows(cell, epoch, txid, 0, &[id]).remove(0);
        r.insert("__op".into(), OutValue::Str("d".into()));
        r.remove("note");
        r
    }

    struct Fx {
        lake: MemLake,
        orders: TableMeta,
        items: TableMeta,
        progress: TableMeta,
        fence: TableName,
        head: i64,
    }

    async fn fx() -> Fx {
        let lake = MemLake::new();
        let part: PartitionCfg = layout::DEFAULT_PARTITION.parse().unwrap();
        let orders = lake
            .ensure_table(&TableSpec::change(SCRIPT, CLASS, &info("orders"), part.clone()).unwrap())
            .await
            .unwrap();
        let items = lake
            .ensure_table(&TableSpec::change(SCRIPT, CLASS, &info("items"), part).unwrap())
            .await
            .unwrap();
        let progress = lake
            .ensure_table(&TableSpec::progress(SCRIPT).unwrap())
            .await
            .unwrap();
        let fence = lake
            .ensure_table(&TableSpec::fence(SCRIPT).unwrap())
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

    impl Fx {
        async fn stage(&self, seq: u64, t: &TableMeta, rows: Vec<OutRow>) -> Vec<StagedFile> {
            self.lake
                .write_files(seq, Writer::Task(0), &t.table, t.spec_id(), rows)
                .await
                .unwrap()
        }

        fn commit(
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
        async fn batch(&self, seq: u64, fence_new: i64, cell: &str, ids: &[i64]) -> BatchCommit {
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

        async fn head(&self) -> FenceHead {
            self.lake.fence_head(&self.fence).await.unwrap()
        }
    }

    #[tokio::test]
    async fn ensure_table_declares_spec_and_sort_and_is_idempotent() {
        let f = fx().await;
        assert_eq!(f.orders.spec.fields().len(), 1);
        assert_eq!(f.orders.spec.fields()[0].name, "__ts_day");
        assert_eq!(f.orders.sort_columns(), layout::CHANGE_SORT);
        assert_eq!(f.progress.sort_columns(), layout::PROGRESS_SORT);
        assert_eq!(f.progress.spec.fields()[0].name, "committed_at_day");
        assert_eq!(f.orders.properties["cdcell.original-name"], "orders");
        // existing table: returned as is, its spec untouched
        let again = f
            .lake
            .ensure_table(
                &TableSpec::change(
                    SCRIPT,
                    CLASS,
                    &info("orders"),
                    "month(__ts)".parse().unwrap(),
                )
                .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(again.spec, f.orders.spec);
    }

    #[tokio::test]
    async fn write_files_deterministic_sorted_one_file_per_partition() {
        let f = fx().await;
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
        assert_eq!(files[1].rows, 3);
        assert!(files.iter().all(|s| s.spec_id == 0 && s.schema_id == 0));
        // the rerun: same paths, same bytes, accepted
        let mut shuffled = rows.clone();
        shuffled.reverse();
        let again = f.stage(7, &f.orders, shuffled).await;
        assert!(files.iter().zip(&again).all(|(a, b)| a.same_file(b)));
        // the file's rows are in sort order, and the bytes are real Parquet
        let bytes = f.lake.file(&files[1].path).unwrap();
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
        assert!(f.lake.rows(&f.orders.table).is_empty());
        assert_eq!(f.lake.orphan_files().len(), 2);
    }

    #[tokio::test]
    async fn write_files_create_only_same_bytes_ok_different_fails() {
        let f = fx().await;
        f.stage(3, &f.orders, emit_rows("a", 1, 1, 0, &[1])).await;
        f.stage(3, &f.orders, emit_rows("a", 1, 1, 0, &[1])).await;
        let err = f
            .lake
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
        f.lake
            .write_files(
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

    #[tokio::test]
    async fn write_files_rejects_unknown_column_and_stale_spec() {
        let f = fx().await;
        let mut rows = emit_rows("a", 1, 1, 0, &[1]);
        rows[0].insert("extra".into(), OutValue::Long(1));
        let err = f
            .lake
            .write_files(1, Writer::Task(0), &f.orders.table, 0, rows)
            .await
            .unwrap_err();
        assert!(matches!(err, LakeError::UnknownColumn { ref column, .. } if column == "extra"));
        let err = f
            .lake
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

    #[tokio::test]
    async fn round_trip_emit_rows_progress_and_fence() {
        let f = fx().await;
        let c = f.batch(1, 11, "Room:aa", &[2, 1]).await;
        f.lake.commit_batch(&c).await.unwrap();
        let rows = f.lake.rows(&f.orders.table);
        let mut want = emit_rows("Room:aa", 1, 1, 0, &[2, 1]);
        layout::sort_rows(&mut want, &layout::CHANGE_SORT);
        assert_eq!(rows, want);
        let prog = f.lake.rows(&f.progress.table);
        assert_eq!(prog.len(), 1);
        assert_eq!(prog[0]["committed_at"], OutValue::Ts(PLANNED_AT));
        let snaps = f.lake.snapshots(&f.orders.table);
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
        assert!(f.lake.orphan_files().is_empty());
        let live = f.lake.live_keys(&f.orders.table, "Room:aa").await.unwrap();
        assert_eq!(live, BTreeSet::from(["[1]".to_string(), "[2]".to_string()]));
        // a later delete hides the key; other cells are not affected
        let files = f
            .stage(2, &f.orders, vec![delete_row("Room:aa", 1, 5, 1)])
            .await;
        let c2 = BatchCommit {
            fence_expect: 11,
            ..f.commit(2, 12, vec![(&f.orders, files)])
        };
        f.lake.commit_batch(&c2).await.unwrap();
        let live = f.lake.live_keys(&f.orders.table, "Room:aa").await.unwrap();
        assert_eq!(live, BTreeSet::from(["[2]".to_string()]));
        assert!(f
            .lake
            .live_keys(&f.orders.table, "Room:bb")
            .await
            .unwrap()
            .is_empty());
        assert!(f
            .lake
            .live_keys(&f.items.table, "Room:aa")
            .await
            .unwrap()
            .is_empty());
    }

    #[tokio::test]
    async fn commit_all_tables_or_none() {
        let f = fx().await;
        let o = f.stage(1, &f.orders, emit_rows("a", 1, 1, 0, &[1])).await;
        let mut i = f.stage(1, &f.items, emit_rows("a", 1, 1, 0, &[1])).await;
        // the second table's file does not match its record
        f.lake.corrupt_file(&i[0].path);
        let c = f.commit(1, 11, vec![(&f.orders, o.clone()), (&f.items, i.clone())]);
        let err = f.lake.commit_batch(&c).await.unwrap_err();
        assert!(matches!(err, CommitErr::Rejected(_)), "{err}");
        assert!(err.definitely_not_applied());
        assert!(
            f.lake.rows(&f.orders.table).is_empty(),
            "first table not applied"
        );
        assert_eq!(f.head().await.snapshot_id, Some(f.head));
        // a missing file, a duplicate table: rejected too, nothing applied
        i[0].path.push_str(".missing");
        let c = f.commit(1, 11, vec![(&f.orders, o.clone()), (&f.items, i)]);
        assert!(matches!(
            f.lake.commit_batch(&c).await,
            Err(CommitErr::Rejected(_))
        ));
        let c = f.commit(1, 11, vec![(&f.orders, o.clone()), (&f.orders, o.clone())]);
        assert!(matches!(
            f.lake.commit_batch(&c).await,
            Err(CommitErr::Rejected(_))
        ));
        assert!(f.lake.rows(&f.orders.table).is_empty());
        // the valid part alone commits
        f.lake
            .commit_batch(&f.commit(1, 11, vec![(&f.orders, o.clone())]))
            .await
            .unwrap();
        assert_eq!(f.lake.rows(&f.orders.table).len(), 1);
        // re-adding a committed file is rejected (no duplicate rows)
        let c = BatchCommit {
            fence_expect: 11,
            ..f.commit(2, 12, vec![(&f.orders, o)])
        };
        assert!(matches!(
            f.lake.commit_batch(&c).await,
            Err(CommitErr::Rejected(_))
        ));
        assert_eq!(f.lake.rows(&f.orders.table).len(), 1);
    }

    #[tokio::test]
    async fn stale_fence_rejects_whole_transaction() {
        let f = fx().await;
        let c = f.batch(1, 11, "a", &[1]).await;
        let stale = BatchCommit {
            fence_expect: 999,
            ..c.clone()
        };
        let err = f.lake.commit_batch(&stale).await.unwrap_err();
        assert!(matches!(err, CommitErr::Conflict(_)), "{err}");
        assert!(f.lake.rows(&f.orders.table).is_empty());
        assert!(f.lake.rows(&f.progress.table).is_empty());
        // a reused fence snapshot id is rejected
        let reused = BatchCommit {
            fence_new: f.head,
            ..c.clone()
        };
        assert!(matches!(
            f.lake.commit_batch(&reused).await,
            Err(CommitErr::Rejected(_))
        ));
        f.lake.commit_batch(&c).await.unwrap();
        // the same commit again: the fence moved, 409, still applied once
        assert!(matches!(
            f.lake.commit_batch(&c).await,
            Err(CommitErr::Conflict(_))
        ));
        assert_eq!(f.lake.rows(&f.orders.table).len(), 1);
    }

    #[tokio::test]
    async fn take_fence_copies_last_batch() {
        let f = fx().await;
        // first take: branch absent, no last batch
        let h = f.head().await;
        assert_eq!(h.snapshot_id, Some(1));
        assert_eq!(h.last_committed(), None);
        f.lake
            .commit_batch(&f.batch(4, 11, "a", &[1]).await)
            .await
            .unwrap();
        let h = f.head().await;
        let taken = f.lake.take_fence(&f.fence, &h, 21, "run-b").await.unwrap();
        assert_eq!(taken.snapshot_id, Some(21));
        assert_eq!(taken.batch, None);
        assert_eq!(taken.last_batch, Some(4));
        assert_eq!(taken.last_committed(), Some(4));
        assert_eq!(taken.owner.as_deref(), Some("run-b"));
        // a take over a take keeps it
        let again = f
            .lake
            .take_fence(&f.fence, &taken, 22, "run-c")
            .await
            .unwrap();
        assert_eq!(again.last_committed(), Some(4));
        assert_eq!(f.head().await, again);
        // a take with a stale expectation conflicts
        let err = f
            .lake
            .take_fence(&f.fence, &taken, 23, "run-d")
            .await
            .unwrap_err();
        assert!(matches!(err, CommitErr::Conflict(_)));
    }

    #[tokio::test]
    async fn take_fence_invalidates_older_holder() {
        let f = fx().await;
        let c = f.batch(1, 11, "a", &[1]).await;
        // a new holder takes the fence while run-a is paused before its commit
        let h = f.head().await;
        f.lake.take_fence(&f.fence, &h, 21, "run-b").await.unwrap();
        let err = f.lake.commit_batch(&c).await.unwrap_err();
        assert!(matches!(err, CommitErr::Conflict(_)));
        assert!(f.lake.rows(&f.orders.table).is_empty());
        // run-a classifies: the head is neither its new id nor its expected one
        let head = f.head().await.snapshot_id;
        assert!(head != Some(c.fence_new) && head != Some(c.fence_expect));
    }

    #[tokio::test]
    async fn ambiguous_fault_applies_but_errors() {
        let f = fx().await;
        let c = f.batch(1, 11, "a", &[1]).await;
        f.lake.fail_next_commit(Fault::LostResponse);
        let err = f.lake.commit_batch(&c).await.unwrap_err();
        assert!(!err.definitely_not_applied());
        // classify by the fence head: our new id → committed
        assert_eq!(f.head().await.snapshot_id, Some(c.fence_new));
        assert_eq!(f.lake.rows(&f.orders.table).len(), 1);
        // a lost request: nothing applied, the head is still ours → resend
        let f = fx().await;
        let c = f.batch(1, 11, "a", &[1]).await;
        f.lake.fail_next_commit(Fault::LostRequest);
        assert!(matches!(
            f.lake.commit_batch(&c).await,
            Err(CommitErr::Ambiguous(_))
        ));
        assert_eq!(f.head().await.snapshot_id, Some(c.fence_expect));
        f.lake.commit_batch(&c).await.unwrap();
        assert_eq!(f.lake.rows(&f.orders.table).len(), 1);
    }

    #[tokio::test]
    async fn memlake_ambiguous_late_apply() {
        // design §3.3: an ambiguous commit that lands late, followed by a
        // resend that gets 409, is still committed (once)
        let f = fx().await;
        let c = f.batch(1, 11, "a", &[1, 2]).await;
        f.lake.fail_next_commit(Fault::LandsLate);
        assert!(matches!(
            f.lake.commit_batch(&c).await,
            Err(CommitErr::Ambiguous(_))
        ));
        // the committer reloads: still the expected head, so it resends; the
        // held request lands first
        assert_eq!(f.head().await.snapshot_id, Some(c.fence_expect));
        assert_eq!(f.lake.land_late().len(), 1);
        let err = f.lake.commit_batch(&c).await.unwrap_err();
        assert!(matches!(err, CommitErr::Conflict(_)), "{err}");
        assert_eq!(f.head().await.snapshot_id, Some(c.fence_new), "committed");
        assert_eq!(f.lake.rows(&f.orders.table).len(), 2, "rows appear once");
        assert_eq!(f.lake.rows(&f.progress.table).len(), 1);

        // the other order: the resend wins, the late request is fenced off
        let f = fx().await;
        let c = f.batch(1, 11, "a", &[1, 2]).await;
        f.lake.fail_next_commit(Fault::LandsLate);
        assert!(f.lake.commit_batch(&c).await.is_err());
        f.lake.commit_batch(&c).await.unwrap();
        let late = f.lake.land_late();
        assert!(matches!(late[..], [Err(CommitErr::Conflict(_))]));
        assert_eq!(f.lake.rows(&f.orders.table).len(), 2, "rows appear once");
    }

    #[tokio::test]
    async fn late_take_fences_off_commit() {
        let f = fx().await;
        let h = f.head().await;
        f.lake.fail_next_commit(Fault::LandsLate);
        assert!(matches!(
            f.lake.take_fence(&f.fence, &h, 21, "run-b").await,
            Err(CommitErr::Ambiguous(_))
        ));
        // run-a commits before the take lands; the late take then conflicts
        f.lake
            .commit_batch(&f.batch(1, 11, "a", &[1]).await)
            .await
            .unwrap();
        assert!(matches!(
            f.lake.land_late()[..],
            [Err(CommitErr::Conflict(_))]
        ));
        assert_eq!(f.head().await.snapshot_id, Some(11));
    }

    #[tokio::test]
    async fn conflict_fault_then_rebuild_succeeds_with_same_files() {
        let f = fx().await;
        let c = f.batch(1, 11, "a", &[1]).await;
        // maintain commits to the table; our commit gets a 409
        f.lake.external_commit(&f.orders.table).unwrap();
        f.lake.fail_next_commit(Fault::Conflict);
        let err = f.lake.commit_batch(&c).await.unwrap_err();
        assert!(matches!(err, CommitErr::Conflict(_)) && err.definitely_not_applied());
        // head still ours → the 409 was another table: resend, same files
        assert_eq!(f.head().await.snapshot_id, Some(c.fence_expect));
        f.lake.commit_batch(&c).await.unwrap();
        let snaps = f.lake.snapshots(&f.orders.table);
        assert_eq!(snaps.len(), 2);
        assert_eq!(snaps[1].files, vec![c.tables[0].files[0].path.clone()]);
        assert_eq!(f.lake.rows(&f.orders.table).len(), 1);
    }

    #[tokio::test]
    async fn non_default_spec_file_rejected() {
        let f = fx().await;
        let files = f.stage(1, &f.orders, emit_rows("a", 1, 1, 0, &[1])).await;
        let sort: Vec<String> = layout::CHANGE_SORT.iter().map(|c| c.to_string()).collect();
        let m = f
            .lake
            .evolve_spec(&f.orders.table, &"month(__ts)".parse().unwrap(), &sort)
            .await
            .unwrap();
        assert_eq!(m.spec_id(), 1);
        assert_eq!(m.spec.fields()[0].name, "__ts_month");
        assert_eq!(m.sort.fields, f.orders.sort.fields, "sort unchanged");
        // idempotent
        let again = f
            .lake
            .evolve_spec(&f.orders.table, &"month(__ts)".parse().unwrap(), &sort)
            .await
            .unwrap();
        assert_eq!(again.spec_id(), 1);
        let err = f
            .lake
            .commit_batch(&f.commit(1, 11, vec![(&f.orders, files)]))
            .await
            .unwrap_err();
        assert!(matches!(err, CommitErr::Rejected(_)), "{err}");
        assert!(matches!(
            f.lake
                .write_files(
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
        assert!(files[0].path.contains("/__ts_month=0/"));
        f.lake
            .commit_batch(&f.commit(2, 11, vec![(&m, files)]))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn add_existing_column_errors() {
        let f = fx().await;
        let t = &f.orders.table;
        let r = f
            .lake
            .add_columns(t, 0, &[("note".into(), PrimitiveType::String)])
            .await;
        assert!(matches!(r, Err(LakeError::ColumnExists { ref column, .. }) if column == "note"));
        let AddColumns::Applied(m) = f
            .lake
            .add_columns(t, 0, &[("v".into(), PrimitiveType::Long)])
            .await
            .unwrap()
        else {
            panic!("not applied")
        };
        assert_eq!(m.schema_id(), 1);
        assert!(m.schema.field_by_name("v").is_some_and(|f| !f.required));
        // stale expected schema id: conflict, nothing applied
        let AddColumns::Conflict(cur) = f
            .lake
            .add_columns(t, 0, &[("w".into(), PrimitiveType::Long)])
            .await
            .unwrap()
        else {
            panic!("no conflict")
        };
        assert_eq!(cur.schema_id(), 1);
        assert!(cur.schema.field_by_name("w").is_none());
    }

    #[tokio::test]
    async fn ensure_columns_recomputes_after_conflict() {
        let f = fx().await;
        let t = f.orders.table.clone();
        let mut rows = emit_rows("a", 1, 1, 0, &[1]);
        rows[0].insert("v".into(), OutValue::Long(7));
        // another task adds `v` as a string first
        f.lake
            .add_columns(&t, 0, &[("v".into(), PrimitiveType::String)])
            .await
            .unwrap();
        let m = ensure_columns(&f.lake, &t, &mut rows).await.unwrap();
        assert_eq!(rows[0].get("v__long"), Some(&OutValue::Long(7)));
        assert!(!rows[0].contains_key("v"));
        assert!(m.schema.field_by_name("v__long").is_some());
        // the files are written with the new schema id
        let files = f.stage(1, &m, rows.clone()).await;
        assert_eq!(files[0].schema_id, m.schema_id());
        // nothing missing: no schema change
        let before = m.schema_id();
        let m = ensure_columns(&f.lake, &t, &mut rows).await.unwrap();
        assert_eq!(m.schema_id(), before);
    }

    #[tokio::test]
    async fn properties_set_in_commit() {
        let f = fx().await;
        let mut c = f.batch(1, 11, "a", &[1]).await;
        c.tables[0]
            .properties
            .insert(layout::PROP_SCHEMAS.into(), r#"{"fp":1}"#.into());
        f.lake.commit_batch(&c).await.unwrap();
        let m = f.lake.load_table(&f.orders.table).await.unwrap().unwrap();
        assert_eq!(m.properties[layout::PROP_SCHEMAS], r#"{"fp":1}"#);
    }

    #[tokio::test]
    async fn rerun_after_abandoned_batch_reuses_files_orphans_listed() {
        let f = fx().await;
        // seq 1 staged, never committed (crash): its files are orphans
        f.batch(1, 11, "a", &[1]).await;
        assert_eq!(f.lake.orphan_files().len(), 2);
        // the next plan uses a new seq; committing it leaves seq 1's orphans
        f.lake
            .commit_batch(&f.batch(2, 11, "a", &[1]).await)
            .await
            .unwrap();
        let orphans = f.lake.orphan_files();
        assert_eq!(orphans.len(), 2);
        assert!(orphans.iter().all(|p| {
            let name = p.rsplit('/').next().unwrap();
            matches!(layout::parse_data_file_name(name), Some((1, _, 0)))
        }));
    }
}
