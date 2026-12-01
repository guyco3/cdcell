// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! The lake seam: what the batch pipeline needs from Iceberg (design §3,
//! §6), as an async trait.
//!
//! - [`layout`] (PURE): table names, partition specs, sort order,
//!   deterministic data file names, progress rows;
//! - [`mem::MemLake`]: in memory, with the same commit semantics and fault
//!   injection, for exactly-once tests;
//! - [`rest::RestLake`]: an Iceberg REST catalog (Lakekeeper; any catalog
//!   with `POST /v1/{prefix}/transactions/commit`) through iceberg-rust,
//!   committing with one multi-table transaction built from captured table
//!   commits ([`crate::capture`]) plus the hand-built fence advance.
//!
//! The batch flow over this trait (design §3.1):
//!
//! ```text
//! plan:   ensure_table / evolve_spec (spec changes only here), fence_head,
//!         take_fence (new run holder)
//! stage:  ensure_columns (add_columns, retry on Conflict), write_files
//!         (create-only, deterministic names); never commits data
//! commit: write_files(Writer::Committer) for the progress rows,
//!         commit_batch (one atomic transaction incl. the fence); on an
//!         error, classify with fence_head (§3.3)
//! resync: live_keys
//! ```

pub mod layout;
pub mod mem;
pub mod rest;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use iceberg::spec::{PartitionSpec, PrimitiveType, Schema, SortOrder, Type};
use serde::{Deserialize, Serialize};

use crate::iceberg_out::{OutRow, OutValue};
pub use layout::{PartitionCfg, TableName, Writer};

/// What a table should look like (design §6). The schema's field ids are
/// only a proposal: catalogs renumber them at create, so everything that
/// needs ids (partition and sort source ids, file schemas) is taken from
/// the loaded [`TableMeta`].
#[derive(Clone, Debug)]
pub struct TableSpec {
    pub table: TableName,
    pub schema: Schema,
    /// Default partition spec at create (and the target of
    /// [`Lake::evolve_spec`]).
    pub partition: PartitionCfg,
    /// Declared sort order columns (ascending, nulls first); empty =
    /// unsorted. Data files are written in this order.
    pub sort: Vec<String>,
    pub properties: BTreeMap<String, String>,
}

impl TableSpec {
    /// A change-log table of one SQLite table (`partition` from
    /// [`layout::PartitionSettings::for_table`]).
    pub fn change(
        script: &str,
        class: &str,
        info: &cdcell_core::schema::TableInfo,
        partition: PartitionCfg,
    ) -> anyhow::Result<TableSpec> {
        Ok(TableSpec {
            table: layout::change_table(script, class, &info.name),
            schema: crate::iceberg_out::change_schema(info)?,
            partition,
            sort: sort_cols(&layout::CHANGE_SORT),
            properties: BTreeMap::from([(
                layout::PROP_ORIGINAL_NAME.to_string(),
                info.name.clone(),
            )]),
        })
    }

    /// `_cdcell_kv` of one class.
    pub fn kv(script: &str, class: &str, partition: PartitionCfg) -> anyhow::Result<TableSpec> {
        Ok(TableSpec {
            table: layout::change_table(script, class, layout::KV_TABLE),
            schema: crate::iceberg_out::kv_schema()?,
            partition,
            sort: sort_cols(&layout::CHANGE_SORT),
            properties: BTreeMap::new(),
        })
    }

    /// `_cdcell_progress`: `day(committed_at)`, sorted by `_cell_id`.
    pub fn progress(script: &str) -> anyhow::Result<TableSpec> {
        Ok(TableSpec {
            table: layout::progress_table(script),
            schema: crate::iceberg_out::progress_schema()?,
            partition: PartitionCfg::progress(),
            sort: sort_cols(&layout::PROGRESS_SORT),
            properties: BTreeMap::new(),
        })
    }

    /// `_cdcell_fence`: no data, only the `run` branch (design §3.4). The
    /// schema is a placeholder (a table needs one).
    pub fn fence(script: &str) -> anyhow::Result<TableSpec> {
        let schema = Schema::builder()
            .with_fields(vec![Arc::new(iceberg::spec::NestedField::optional(
                1,
                "unused",
                Type::Primitive(PrimitiveType::Long),
            ))])
            .build()?;
        Ok(TableSpec {
            table: layout::fence_table(script),
            schema,
            partition: PartitionCfg::default(),
            sort: Vec::new(),
            properties: BTreeMap::new(),
        })
    }
}

fn sort_cols(cols: &[&str]) -> Vec<String> {
    cols.iter().map(|c| c.to_string()).collect()
}

/// A table as currently committed: its current schema, default partition
/// spec and default sort order (field ids as the catalog assigned them).
#[derive(Clone, Debug)]
pub struct TableMeta {
    pub table: TableName,
    pub schema: Arc<Schema>,
    pub spec: PartitionSpec,
    pub sort: SortOrder,
    pub properties: BTreeMap<String, String>,
}

impl TableMeta {
    pub fn schema_id(&self) -> i32 {
        self.schema.schema_id()
    }
    pub fn spec_id(&self) -> i32 {
        self.spec.spec_id()
    }
    /// The declared sort columns, by name.
    pub fn sort_columns(&self) -> Vec<String> {
        self.sort
            .fields
            .iter()
            .filter_map(|f| self.schema.field_by_id(f.source_id))
            .map(|f| f.name.clone())
            .collect()
    }
}

/// Result of [`Lake::add_columns`].
#[derive(Clone, Debug)]
pub enum AddColumns {
    /// The columns were added; the new current table.
    Applied(TableMeta),
    /// The current schema is not the expected one (another writer changed
    /// it first, Iceberg 409 on `assert-current-schema-id`): nothing was
    /// applied. The current table, to recompute against.
    Conflict(TableMeta),
}

/// One data file a stage task (or the committer) wrote, recorded in
/// `p<k>.json` and carried to the commit (possibly across processes).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StagedFile {
    /// Full path (table location + [`layout::data_file_path`]).
    pub path: String,
    /// Byte size and hex sha256 of the file: the create-only identity.
    pub size: u64,
    pub sha256: String,
    pub rows: u64,
    /// The partition spec the file was written for (not in Iceberg's
    /// DataFile JSON, spike pr0 §4); must be the table's default at commit.
    pub spec_id: i32,
    /// The schema the file was written with (decodes the DataFile's
    /// bounds, spike pr0 §4).
    pub schema_id: i32,
    /// Partition path segment (`__ts_day=2026-11-29`; empty when
    /// unpartitioned).
    pub partition: String,
    /// Implementation-specific descriptor needed to add the file to a
    /// snapshot (REST: iceberg `serialize_data_file_to_json`). Its text is
    /// not deterministic: never hash or compare it; compare
    /// [`StagedFile::same_file`].
    pub data_file: String,
}

impl StagedFile {
    /// Same path and same bytes.
    pub fn same_file(&self, other: &StagedFile) -> bool {
        self.path == other.path && self.size == other.size && self.sha256 == other.sha256
    }
}

/// The fence branch head (design §3.4).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FenceHead {
    /// Snapshot id the `run` branch points at; `None` before the first take.
    pub snapshot_id: Option<i64>,
    /// `cdcell.batch` of the head: set by a batch commit, absent on a take.
    pub batch: Option<u64>,
    /// `cdcell.last-batch` of the head: the last committed batch (a take
    /// copies it forward, a commit sets it to its seq).
    pub last_batch: Option<u64>,
    /// `cdcell.fence-owner` of the head.
    pub owner: Option<String>,
}

impl FenceHead {
    /// The last committed batch this head records (roll forward, §3.3).
    pub fn last_committed(&self) -> Option<u64> {
        self.batch.or(self.last_batch)
    }
}

/// One table's part of a batch commit.
#[derive(Clone, Debug)]
pub struct TableAppend {
    pub table: TableName,
    /// Appended in one snapshot (summary `cdcell.batch=<seq>`). May be
    /// empty when only `properties` change.
    pub files: Vec<StagedFile>,
    /// Table properties set in the same transaction (e.g. the schema
    /// registry `cdcell.schemas`, design §3.1 step 6).
    pub properties: BTreeMap<String, String>,
}

/// One atomic multi-table commit (design §3.1 step 6, §3.4): every
/// touched change-log table, the `_cdcell_progress` file (a [`TableAppend`]
/// like any other, written with [`Writer::Committer`]), and the fence
/// advance. All of it applies or none does.
#[derive(Clone, Debug)]
pub struct BatchCommit {
    pub seq: u64,
    pub fence: TableName,
    /// The fence head this committer last wrote (its take, or its previous
    /// batch): `assert-ref-snapshot-id(run, fence_expect)`.
    pub fence_expect: i64,
    /// The new fence snapshot id, fixed in `commit.json` before sending, so
    /// a reload of the head tells whether this commit applied.
    pub fence_new: i64,
    pub owner: String,
    pub tables: Vec<TableAppend>,
}

/// A test hook shared by the implementations ([`mem::MemLake::fail_next_commit`],
/// [`rest::RestLake::fail_next_commit`]): how the next commit-like call
/// ([`Lake::commit_batch`], [`Lake::take_fence`]) fails. `RestLake` injects
/// it at the transport, around the real `/transactions/commit` request.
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
    /// requirements checked then) at `land_late`: `MemLake` re-checks the
    /// commit against the lake as it is then; `RestLake` sends the request
    /// it built at the time, as a delayed packet would land.
    LandsLate,
}

/// Lake errors other than commit outcomes.
#[derive(Debug, thiserror::Error)]
pub enum LakeError {
    #[error("table {0} does not exist")]
    NoSuchTable(TableName),
    /// A create-only data file exists with other bytes (a rerun that does
    /// not reproduce its files, design §3.2): the task fails.
    #[error("data file {path} exists with different contents")]
    FileExists { path: String },
    /// The table's default spec moved since the plan recorded it: the
    /// batch is abandoned and the next run restages (design §3.1 step 6).
    #[error("table {table}: partition spec {expected} planned, the default is {actual}")]
    SpecChanged {
        table: TableName,
        expected: i32,
        actual: i32,
    },
    /// Adding an existing column is an error in Iceberg, never a no-op
    /// (design §3.2).
    #[error("table {table}: column {column} already exists")]
    ColumnExists { table: TableName, column: String },
    /// A row value has no column in the table's schema (add columns first).
    #[error("table {table}: no column {column} in schema {schema_id}")]
    UnknownColumn {
        table: TableName,
        column: String,
        schema_id: i32,
    },
    #[error(transparent)]
    Other(#[from] anyhow::Error),
}

impl From<iceberg::Error> for LakeError {
    fn from(e: iceberg::Error) -> Self {
        LakeError::Other(e.into())
    }
}

/// Why [`Lake::commit_batch`] failed, classified by whether it can have
/// applied. The committer resolves every case by reloading the fence head
/// (design §3.3): equal to `fence_new` → committed; still `fence_expect` →
/// not applied (rebuild over the new table heads and resend); anything else
/// → another run took the fence.
#[derive(Debug, thiserror::Error)]
pub enum CommitErr {
    /// The catalog rejected the whole transaction on a requirement (HTTP
    /// 409: a stale fence assert, or a table's sequence number moved under
    /// `maintain` / a customer compaction). This request applied nothing,
    /// but an earlier ambiguous attempt may have landed since.
    #[error("commit conflict: {0}")]
    Conflict(String),
    /// Rejected before or by the catalog for a reason resending will not
    /// fix (a file whose spec is not the default, a missing file, a
    /// malformed request): nothing applied.
    #[error("commit rejected: {0}")]
    Rejected(String),
    /// Outcome unknown (timeout, connection lost, 5xx): it may have
    /// applied, possibly after this error was returned.
    #[error("commit outcome unknown: {0}")]
    Ambiguous(String),
}

impl CommitErr {
    /// Whether the transaction is certainly not applied by this request.
    pub fn definitely_not_applied(&self) -> bool {
        !matches!(self, CommitErr::Ambiguous(_))
    }
}

/// The Iceberg side of a batch run. Implementations: [`mem::MemLake`],
/// [`rest::RestLake`]. Both pass the same behavioral suite
/// (`tests/lake_contract`).
#[async_trait]
pub trait Lake: Send + Sync {
    /// Creates the table (and its namespaces) if missing, with the spec's
    /// schema, default partition spec, declared sort order, properties and
    /// format v2; returns the current table. An existing table is returned
    /// as is: neither its schema nor its spec is changed (that is
    /// [`Lake::add_columns`] / [`Lake::evolve_spec`]). Safe under
    /// concurrent creates (the loser loads the winner's table).
    async fn ensure_table(&self, spec: &TableSpec) -> Result<TableMeta, LakeError>;

    /// The current table, `None` if it does not exist.
    async fn load_table(&self, table: &TableName) -> Result<Option<TableMeta>, LakeError>;

    /// Makes the table's default partition spec and sort order the given
    /// ones ([`layout::spec_change`]) in one commit under
    /// `assert-default-spec-id` / `assert-default-sort-order-id`; on a
    /// conflict it reloads and re-checks (idempotent). Only `plan` calls
    /// it, before any staging (design §3.1 step 3): files staged for the
    /// old default spec can no longer be committed.
    async fn evolve_spec(
        &self,
        table: &TableName,
        partition: &PartitionCfg,
        sort: &[String],
    ) -> Result<TableMeta, LakeError>;

    /// Adds optional columns in a schema-only commit under
    /// `assert-current-schema-id(expect_schema_id)` (design §3.2).
    /// [`AddColumns::Conflict`] when the schema moved (nothing applied):
    /// recompute against the returned table and retry with the
    /// still-missing columns ([`ensure_columns`] does this). Naming a
    /// column the expected schema already has is
    /// [`LakeError::ColumnExists`].
    async fn add_columns(
        &self,
        table: &TableName,
        expect_schema_id: i32,
        cols: &[(String, PrimitiveType)],
    ) -> Result<AddColumns, LakeError>;

    /// Writes `rows` of one batch `seq` by `writer` into the table's data
    /// files, without committing anything (design §3.1 step 5):
    /// - rows are emit-shaped ([`crate::emit`]) with `__schema_version`
    ///   set and every column present in the current schema (see
    ///   [`ensure_columns`]); an unknown column is
    ///   [`LakeError::UnknownColumn`];
    /// - rows are sorted by the table's sort order and grouped by partition
    ///   value under its default spec, which must be `spec_id` (the plan's;
    ///   else [`LakeError::SpecChanged`]); one file per partition value
    ///   (more only past the target file size), named
    ///   [`layout::data_file_path`];
    /// - writes are create-only: an existing path with the same size and
    ///   sha256 is reused (a rerun), other bytes are
    ///   [`LakeError::FileExists`]. Same rows, same schema and spec → same
    ///   paths and bytes. So one writer calls this once per (seq, table).
    ///
    /// Returns the files in partition path order; empty for no rows.
    async fn write_files(
        &self,
        seq: u64,
        writer: Writer,
        table: &TableName,
        spec_id: i32,
        rows: Vec<OutRow>,
    ) -> Result<Vec<StagedFile>, LakeError>;

    /// The fence branch head; `FenceHead::default()` before the first take
    /// (the fence table must exist: `ensure_table(TableSpec::fence(..))`).
    async fn fence_head(&self, fence: &TableName) -> Result<FenceHead, LakeError>;

    /// A new run holder takes the fence (design §3.1 step 1, §3.4): commits
    /// an empty snapshot `new_id` to the `run` branch under
    /// `assert-ref-snapshot-id(run, expect.snapshot_id)` (`None`: branch
    /// absent), copying `expect.last_committed()` into `cdcell.last-batch`.
    /// Every older holder's pending commit then fails as a whole. Errors
    /// classify like [`Lake::commit_batch`].
    async fn take_fence(
        &self,
        fence: &TableName,
        expect: &FenceHead,
        new_id: i64,
        owner: &str,
    ) -> Result<FenceHead, CommitErr>;

    /// One atomic multi-table commit (design §3.1 step 6): for each
    /// [`TableAppend`], a snapshot over the table's current head adding its
    /// files (summary `cdcell.batch=<seq>`) and setting its properties; and
    /// the fence advance from `fence_expect` to `fence_new` (summary
    /// `cdcell.batch` and `cdcell.last-batch` = seq). Stateless: each call
    /// rebuilds snapshots and manifests over the tables' current heads from
    /// the staged files, so the same [`BatchCommit`] can be resent after a
    /// conflict. A file whose spec is not the table's default is
    /// [`CommitErr::Rejected`] (the batch is abandoned).
    async fn commit_batch(&self, commit: &BatchCommit) -> Result<(), CommitErr>;

    /// Keys of `cell` whose latest change-log row is not a delete (resync,
    /// design §6); empty when the table does not exist.
    async fn live_keys(&self, table: &TableName, cell: &str)
        -> Result<BTreeSet<String>, LakeError>;
}

/// The additive evolution a stage task runs before writing (design §3.2):
/// adds the columns `rows` need ([`crate::iceberg_out::plan_columns`]; a
/// value whose type conflicts with its column moves to `<col>__<type>`)
/// and retries on [`AddColumns::Conflict`], recomputing from the original
/// rows against the fresh schema (so the outcome depends only on the final
/// schema, never on the race). Returns the table the rows now fit.
pub async fn ensure_columns(
    lake: &dyn Lake,
    table: &TableName,
    rows: &mut Vec<OutRow>,
) -> Result<TableMeta, LakeError> {
    const ATTEMPTS: usize = 16;
    let original = rows.clone();
    let mut meta = lake
        .load_table(table)
        .await?
        .ok_or_else(|| LakeError::NoSuchTable(table.clone()))?;
    for _ in 0..ATTEMPTS {
        rows.clone_from(&original);
        let schema = meta.schema.clone();
        let add = crate::iceberg_out::plan_columns(
            &|name: &str| schema.field_by_name(name).map(|f| (*f.field_type).clone()),
            rows,
        );
        if add.is_empty() {
            return Ok(meta);
        }
        let cols: Vec<(String, PrimitiveType)> = add.into_iter().collect();
        match lake.add_columns(table, meta.schema_id(), &cols).await? {
            AddColumns::Applied(m) => return Ok(m),
            AddColumns::Conflict(m) => meta = m,
        }
    }
    Err(anyhow::anyhow!("table {table}: schema kept changing over {ATTEMPTS} attempts").into())
}

/// Checks that every non-null value of `rows` has a column in `schema`.
pub(crate) fn check_columns(
    table: &TableName,
    schema: &Schema,
    rows: &[OutRow],
) -> Result<(), LakeError> {
    for row in rows {
        for (k, v) in row {
            if !matches!(v, OutValue::Null) && schema.field_by_name(k).is_none() {
                return Err(LakeError::UnknownColumn {
                    table: table.clone(),
                    column: k.clone(),
                    schema_id: schema.schema_id(),
                });
            }
        }
    }
    Ok(())
}

/// Encodes rows (already sorted) as one Parquet file under `schema` with
/// [`layout::writer_properties`]: same rows and schema, same bytes.
pub(crate) fn encode_parquet(schema: &Schema, rows: &[&OutRow]) -> anyhow::Result<Vec<u8>> {
    let arrow = Arc::new(iceberg::arrow::schema_to_arrow_schema(schema)?);
    let batch = crate::iceberg_out::to_batch(&arrow, rows)?;
    let mut buf = Vec::new();
    let mut w = parquet::arrow::ArrowWriter::try_new(
        &mut buf,
        arrow.clone(),
        Some(layout::writer_properties()),
    )?;
    w.write(&batch)?;
    w.close()?;
    Ok(buf)
}

/// Hex sha256.
pub(crate) fn sha256_hex(bytes: &[u8]) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(bytes)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

impl fmt::Display for FenceHead {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "fence head {:?} (batch {:?}, last batch {:?})",
            self.snapshot_id, self.batch, self.last_batch
        )
    }
}
