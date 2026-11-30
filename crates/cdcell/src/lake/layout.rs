// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! How cdcell lays out its Iceberg tables (design §6). PURE: no I/O.
//!
//! - table naming: `cdcell.<script>.<class>.<table>` change logs,
//!   `cdcell.<script>._cdcell_progress`, `cdcell.<script>._cdcell_fence`;
//! - partition specs: configurable, default `day(__ts)` (§6.1), parsed from
//!   `CDCELL_PARTITION` / `CDCELL_PARTITION_<table>`;
//! - sort order `__cell_id, __key, __epoch, __txid, __op` (§6.1; `__op`
//!   breaks ties so the order is total and reruns write identical rows);
//! - deterministic data file names `b<seq>-t<task>-NNNNN.parquet` (§3.1
//!   step 5), so a rerun of a stage task writes the same paths;
//! - the rows of `_cdcell_progress`, with `committed_at = planned_at` so a
//!   rerun writes identical bytes.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;

use iceberg::spec::{
    Datum, Literal, NullOrder, PartitionSpec, Schema, SortDirection, SortField, SortOrder, Struct,
    Transform, UnboundPartitionSpec,
};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use serde::{Deserialize, Serialize};

use crate::batch::obj::Pos;
use crate::iceberg_out::{ident, OutRow, OutValue};

/// Root namespace of every cdcell table.
pub const ROOT_NS: &str = "cdcell";
/// The per-script progress table (design §1.1, §6.2).
pub const PROGRESS_TABLE: &str = "_cdcell_progress";
/// The per-script fence table (design §3.4): no data, one branch.
pub const FENCE_TABLE: &str = "_cdcell_fence";
/// The fence table's branch.
pub const FENCE_BRANCH: &str = "run";
/// The KV table name (design §2), kept verbatim (never [`ident`]-mapped).
pub const KV_TABLE: &str = crate::emit::KV_TABLE;

/// Snapshot summary: the batch a snapshot belongs to (every table and the
/// fence, design §3.1 step 6).
pub const SUMMARY_BATCH: &str = "cdcell.batch";
/// Fence snapshot summary: the last committed batch, copied forward by a
/// fence take (design §3.1 step 1).
pub const SUMMARY_LAST_BATCH: &str = "cdcell.last-batch";
/// Fence snapshot summary: who wrote the fence snapshot (diagnostics).
pub const SUMMARY_FENCE_OWNER: &str = "cdcell.fence-owner";
/// Table property: schema registry for readers (fingerprint → version).
pub const PROP_SCHEMAS: &str = "cdcell.schemas";
/// Table property: the SQLite table's original name.
pub const PROP_ORIGINAL_NAME: &str = "cdcell.original-name";

/// Sort order of change-log tables (design §6.1).
pub const CHANGE_SORT: [&str; 5] = ["__cell_id", "__key", "__epoch", "__txid", "__op"];
/// Sort order of `_cdcell_progress` (design §6.2; one row per cell per batch).
pub const PROGRESS_SORT: [&str; 1] = ["_cell_id"];
/// Default partition setting (design §6.1).
pub const DEFAULT_PARTITION: &str = "day(__ts)";
/// Parquet `created_by`, pinned so a rerun writes identical bytes across
/// library upgrades (design §6.1, spike pr0 §4).
pub const CREATED_BY: &str = "cdcell";

// ---------------------------------------------------------------------------
// Table names

/// A table's namespace and name. Ordered so it can key maps
/// deterministically.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct TableName {
    pub ns: Vec<String>,
    pub name: String,
}

impl TableName {
    pub fn new(ns: Vec<String>, name: impl Into<String>) -> TableName {
        TableName {
            ns,
            name: name.into(),
        }
    }

    pub fn to_ident(&self) -> iceberg::Result<iceberg::TableIdent> {
        Ok(iceberg::TableIdent::new(
            iceberg::NamespaceIdent::from_vec(self.ns.clone())?,
            self.name.clone(),
        ))
    }
}

impl fmt::Display for TableName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for n in &self.ns {
            write!(f, "{n}.")?;
        }
        write!(f, "{}", self.name)
    }
}

/// `cdcell.<script>`: where the progress and fence tables live.
pub fn script_ns(script: &str) -> Vec<String> {
    vec![ROOT_NS.to_string(), ident(script)]
}

/// `cdcell.<script>.<class>`: where a class's change logs live.
pub fn class_ns(script: &str, class: &str) -> Vec<String> {
    vec![ROOT_NS.to_string(), ident(script), ident(class)]
}

/// The change-log table of one SQLite table (or `_cdcell_kv`, kept
/// verbatim).
pub fn change_table(script: &str, class: &str, sqlite_table: &str) -> TableName {
    let name = if sqlite_table == KV_TABLE {
        KV_TABLE.to_string()
    } else {
        ident(sqlite_table)
    };
    TableName::new(class_ns(script, class), name)
}

pub fn progress_table(script: &str) -> TableName {
    TableName::new(script_ns(script), PROGRESS_TABLE)
}

pub fn fence_table(script: &str) -> TableName {
    TableName::new(script_ns(script), FENCE_TABLE)
}

// ---------------------------------------------------------------------------
// Partition specs

/// A partition transform cdcell supports.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartTransform {
    Year,
    Month,
    Day,
    Hour,
    Bucket(u32),
}

impl PartTransform {
    pub fn to_iceberg(self) -> Transform {
        match self {
            PartTransform::Year => Transform::Year,
            PartTransform::Month => Transform::Month,
            PartTransform::Day => Transform::Day,
            PartTransform::Hour => Transform::Hour,
            PartTransform::Bucket(n) => Transform::Bucket(n),
        }
    }

    fn is_time(self) -> bool {
        !matches!(self, PartTransform::Bucket(_))
    }

    /// Iceberg's default partition field name suffix (`__ts_day`,
    /// `__cell_id_bucket`).
    fn suffix(self) -> &'static str {
        match self {
            PartTransform::Year => "year",
            PartTransform::Month => "month",
            PartTransform::Day => "day",
            PartTransform::Hour => "hour",
            PartTransform::Bucket(_) => "bucket",
        }
    }
}

/// One partition field: a transform of a source column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartField {
    pub transform: PartTransform,
    pub column: String,
}

impl PartField {
    /// The partition field's name (Iceberg's convention).
    pub fn name(&self) -> String {
        format!("{}_{}", self.column, self.transform.suffix())
    }
}

/// A partition spec by column name (bound to a schema's field ids only
/// when used, since catalogs renumber field ids at create, spike pr0 §3).
/// Empty = unpartitioned.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PartitionCfg(pub Vec<PartField>);

/// Time columns a configured spec may partition by (design §6.1).
const TIME_COLUMNS: [&str; 2] = ["__ts", "__ingested_at"];
/// Columns a configured spec may bucket by.
const BUCKET_COLUMNS: [&str; 2] = ["__cell_id", "__key"];

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[error("partition setting {setting:?}: {reason}")]
pub struct PartitionParseError {
    pub setting: String,
    pub reason: String,
}

impl FromStr for PartitionCfg {
    type Err = PartitionParseError;

    /// `day(__ts)`, `month(__ts),bucket(8,__cell_id)`, `hour(__ingested_at)`,
    /// `none` (or empty) for unpartitioned. Whitespace is ignored; at most
    /// one time field, and only over `__ts` / `__ingested_at`; buckets only
    /// over `__cell_id` / `__key`, with N ≥ 1.
    fn from_str(s: &str) -> Result<PartitionCfg, PartitionParseError> {
        let err = |reason: String| PartitionParseError {
            setting: s.to_string(),
            reason,
        };
        let compact: String = s.chars().filter(|c| !c.is_whitespace()).collect();
        let compact = compact.to_ascii_lowercase();
        if compact.is_empty() || compact == "none" {
            return Ok(PartitionCfg::default());
        }
        // split on commas outside parentheses
        let mut parts = Vec::new();
        let (mut depth, mut start) = (0i32, 0usize);
        for (i, c) in compact.char_indices() {
            match c {
                '(' => depth += 1,
                ')' => depth -= 1,
                ',' if depth == 0 => {
                    parts.push(&compact[start..i]);
                    start = i + 1;
                }
                _ => {}
            }
            if depth < 0 {
                return Err(err("unbalanced parentheses".into()));
            }
        }
        if depth != 0 {
            return Err(err("unbalanced parentheses".into()));
        }
        parts.push(&compact[start..]);
        let mut fields = Vec::new();
        for p in parts {
            let (func, args) = p
                .strip_suffix(')')
                .and_then(|p| p.split_once('('))
                .ok_or_else(|| err(format!("{p:?} is not transform(column)")))?;
            let args: Vec<&str> = args.split(',').collect();
            let field = match (func, args.as_slice()) {
                ("year" | "month" | "day" | "hour", [col]) => {
                    let transform = match func {
                        "year" => PartTransform::Year,
                        "month" => PartTransform::Month,
                        "day" => PartTransform::Day,
                        _ => PartTransform::Hour,
                    };
                    if !TIME_COLUMNS.contains(col) {
                        return Err(err(format!(
                            "{func} needs a time column ({}), not {col:?}",
                            TIME_COLUMNS.join(", ")
                        )));
                    }
                    PartField {
                        transform,
                        column: col.to_string(),
                    }
                }
                ("bucket", [n, col]) => {
                    let n: u32 = n
                        .parse()
                        .ok()
                        .filter(|n| *n >= 1)
                        .ok_or_else(|| err(format!("bucket count {n:?}")))?;
                    if !BUCKET_COLUMNS.contains(col) {
                        return Err(err(format!(
                            "bucket needs one of {}, not {col:?}",
                            BUCKET_COLUMNS.join(", ")
                        )));
                    }
                    PartField {
                        transform: PartTransform::Bucket(n),
                        column: col.to_string(),
                    }
                }
                _ => return Err(err(format!("unknown transform {p:?}"))),
            };
            if field.transform.is_time() && fields.iter().any(|f: &PartField| f.transform.is_time())
            {
                return Err(err("more than one time transform".into()));
            }
            if fields.iter().any(|f: &PartField| f.name() == field.name()) {
                return Err(err(format!("{} given twice", field.name())));
            }
            fields.push(field);
        }
        Ok(PartitionCfg(fields))
    }
}

impl fmt::Display for PartitionCfg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_empty() {
            return write!(f, "none");
        }
        for (i, p) in self.0.iter().enumerate() {
            if i > 0 {
                write!(f, ",")?;
            }
            match p.transform {
                PartTransform::Bucket(n) => write!(f, "bucket({n},{})", p.column)?,
                t => write!(f, "{}({})", t.suffix(), p.column)?,
            }
        }
        Ok(())
    }
}

impl PartitionCfg {
    /// `_cdcell_progress`: `day(committed_at)` (design §6.2). Not
    /// configurable, so it skips the column checks of [`FromStr`].
    pub fn progress() -> PartitionCfg {
        PartitionCfg(vec![PartField {
            transform: PartTransform::Day,
            column: "committed_at".into(),
        }])
    }

    /// The unbound spec, with source ids looked up by name in `schema`
    /// (the table's loaded schema: catalogs renumber ids at create).
    pub fn unbound(&self, schema: &Schema) -> iceberg::Result<UnboundPartitionSpec> {
        let mut b = UnboundPartitionSpec::builder();
        for p in &self.0 {
            let src = schema.field_by_name(&p.column).ok_or_else(|| {
                iceberg::Error::new(
                    iceberg::ErrorKind::DataInvalid,
                    format!("partition source column {} not in schema", p.column),
                )
            })?;
            b = b.add_partition_field(src.id, p.name(), p.transform.to_iceberg())?;
        }
        Ok(b.build())
    }
}

/// `CDCELL_PARTITION` (every change-log table) and `CDCELL_PARTITION_<table>`
/// (one table, by its Iceberg name; matched case-insensitively, since env
/// names are conventionally upper case).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartitionSettings {
    pub default: PartitionCfg,
    pub per_table: BTreeMap<String, PartitionCfg>,
}

impl Default for PartitionSettings {
    fn default() -> Self {
        PartitionSettings {
            default: DEFAULT_PARTITION.parse().expect("default partition"),
            per_table: BTreeMap::new(),
        }
    }
}

impl PartitionSettings {
    /// From environment-style pairs (e.g. `std::env::vars()`); other names
    /// are ignored.
    pub fn from_vars(
        vars: impl IntoIterator<Item = (String, String)>,
    ) -> Result<PartitionSettings, PartitionParseError> {
        let mut s = PartitionSettings::default();
        for (k, v) in vars {
            if k == "CDCELL_PARTITION" {
                s.default = v.parse()?;
            } else if let Some(t) = k.strip_prefix("CDCELL_PARTITION_") {
                s.per_table.insert(t.to_ascii_lowercase(), v.parse()?);
            }
        }
        Ok(s)
    }

    /// The spec for a change-log table (by its Iceberg table name).
    pub fn for_table(&self, name: &str) -> &PartitionCfg {
        self.per_table
            .get(&name.to_ascii_lowercase())
            .unwrap_or(&self.default)
    }
}

/// Binds `cfg` to `schema` as spec `spec_id`.
pub fn bind_spec(
    cfg: &PartitionCfg,
    schema: &Arc<Schema>,
    spec_id: i32,
) -> iceberg::Result<PartitionSpec> {
    cfg.unbound(schema)?
        .with_spec_id(spec_id)
        .bind(schema.clone())
}

/// A row's partition: its path segment (`__ts_day=2026-11-29`, empty when
/// unpartitioned; distinct values give distinct paths) and its value struct
/// (for the data file's metadata).
pub fn partition_of(
    spec: &PartitionSpec,
    schema: &Arc<Schema>,
    row: &OutRow,
) -> iceberg::Result<(String, Struct)> {
    if spec.fields().is_empty() {
        return Ok((String::new(), Struct::empty()));
    }
    let mut lits = Vec::with_capacity(spec.fields().len());
    for f in spec.fields() {
        let src = schema.field_by_id(f.source_id).ok_or_else(|| {
            iceberg::Error::new(
                iceberg::ErrorKind::DataInvalid,
                format!("partition source field {} not in schema", f.source_id),
            )
        })?;
        let datum = match row.get(&src.name) {
            Some(OutValue::Ts(us)) => Datum::timestamptz_micros(*us),
            Some(OutValue::Str(s)) => Datum::string(s),
            Some(OutValue::Long(v)) => Datum::long(*v),
            other => {
                return Err(iceberg::Error::new(
                    iceberg::ErrorKind::DataInvalid,
                    format!("partition source {} has value {other:?}", src.name),
                ))
            }
        };
        let out = iceberg::transform::create_transform_function(&f.transform)?
            .transform_literal(&datum)?;
        lits.push(out.map(|d| Literal::Primitive(d.literal().clone())));
    }
    let data = Struct::from_iter(lits);
    let path = spec.partition_to_path(&data, schema.clone());
    Ok((path, data))
}

// ---------------------------------------------------------------------------
// Sort order

/// The declared sort order over `columns` (all ascending, nulls first),
/// source ids looked up by name in `schema`; unsorted when `columns` is
/// empty.
pub fn sort_order(schema: &Schema, columns: &[String]) -> iceberg::Result<SortOrder> {
    let mut b = SortOrder::builder();
    for c in columns {
        let src = schema.field_by_name(c).ok_or_else(|| {
            iceberg::Error::new(
                iceberg::ErrorKind::DataInvalid,
                format!("sort column {c} not in schema"),
            )
        })?;
        b.with_sort_field(
            SortField::builder()
                .source_id(src.id)
                .transform(Transform::Identity)
                .direction(SortDirection::Ascending)
                .null_order(NullOrder::First)
                .build(),
        );
    }
    if columns.is_empty() {
        return Ok(SortOrder::unsorted_order());
    }
    b.with_order_id(1).build(schema)
}

/// Whether two sort orders sort the same way (ignoring order ids).
pub fn same_sort(a: &SortOrder, b: &SortOrder) -> bool {
    a.fields == b.fields
}

/// Total order of [`OutValue`]s, matching the declared order: nulls first,
/// then by value (strings by UTF-8 bytes, as Parquet and Iceberg compare
/// them; doubles by `total_cmp`). Values of different kinds (never in one
/// column) compare by kind.
pub fn cmp_value(a: Option<&OutValue>, b: Option<&OutValue>) -> Ordering {
    use OutValue::*;
    fn rank(v: Option<&OutValue>) -> u8 {
        match v {
            None | Some(Null) => 0,
            Some(Long(_)) => 1,
            Some(Double(_)) => 2,
            Some(Str(_)) => 3,
            Some(Bin(_)) => 4,
            Some(Ts(_)) => 5,
            Some(Map(_)) => 6,
        }
    }
    match (a, b) {
        (Some(Long(x)), Some(Long(y))) | (Some(Ts(x)), Some(Ts(y))) => x.cmp(y),
        (Some(Double(x)), Some(Double(y))) => x.total_cmp(y),
        (Some(Str(x)), Some(Str(y))) => x.as_bytes().cmp(y.as_bytes()),
        (Some(Bin(x)), Some(Bin(y))) => x.cmp(y),
        (Some(Map(x)), Some(Map(y))) => x.cmp(y),
        _ => rank(a).cmp(&rank(b)),
    }
}

/// Sorts rows by `columns` (stable, so rows equal on every sort column keep
/// their input order; for change logs the five columns are unique per row).
pub fn sort_rows<S: AsRef<str>>(rows: &mut [OutRow], columns: &[S]) {
    rows.sort_by(|a, b| {
        columns
            .iter()
            .map(|c| cmp_value(a.get(c.as_ref()), b.get(c.as_ref())))
            .find(|o| o.is_ne())
            .unwrap_or(Ordering::Equal)
    });
}

/// What a spec evolution must change on a table (design §3.1 step 3; spike
/// pr0 §3): one commit with `add-spec` + `set-default-spec(-1)` and/or
/// `add-sort-order` + `set-default-sort-order(-1)`, under
/// `assert-default-spec-id` / `assert-default-sort-order-id`.
#[derive(Clone, Debug, PartialEq)]
pub struct SpecChange {
    /// The new default partition spec (no spec id: the catalog assigns it).
    pub spec: Option<UnboundPartitionSpec>,
    /// The new default sort order.
    pub sort: Option<SortOrder>,
}

/// The spec evolution that brings a table from its current default spec
/// and sort order to the wanted ones, `None` when it already has them.
/// Compares by source column, field name and transform (field and spec ids
/// are ignored), so it is idempotent: re-running after the change applied
/// returns `None`.
pub fn spec_change(
    schema: &Arc<Schema>,
    current_spec: &PartitionSpec,
    current_sort: &SortOrder,
    want: &PartitionCfg,
    want_sort: &[String],
) -> iceberg::Result<Option<SpecChange>> {
    let wanted = bind_spec(want, schema, current_spec.spec_id())?;
    let spec = (!wanted.is_compatible_with(current_spec)).then(|| want.unbound(schema));
    let sort = sort_order(schema, want_sort)?;
    let sort = (!same_sort(&sort, current_sort)).then_some(sort);
    match (spec, sort) {
        (None, None) => Ok(None),
        (spec, sort) => Ok(Some(SpecChange {
            spec: spec.transpose()?,
            sort,
        })),
    }
}

// ---------------------------------------------------------------------------
// Data files

/// Who writes a data file: a stage task, or the committer (the progress
/// rows, design §3.1 step 6).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum Writer {
    Task(u32),
    Committer,
}

/// `b<seq>-t<task>-NNNNN.parquet` (committer: `b<seq>-c-NNNNN.parquet`).
/// `n` numbers the files one writer writes into one partition of one
/// table in one batch, from 0 (more than one only when a file rolls over at
/// the target size).
pub fn data_file_name(seq: u64, writer: Writer, n: u32) -> String {
    match writer {
        Writer::Task(t) => format!("b{seq}-t{t}-{n:05}.parquet"),
        Writer::Committer => format!("b{seq}-c-{n:05}.parquet"),
    }
}

/// Inverse of [`data_file_name`] (for orphan removal, design §6.3); `None`
/// for any other name.
pub fn parse_data_file_name(name: &str) -> Option<(u64, Writer, u32)> {
    let rest = name.strip_prefix('b')?.strip_suffix(".parquet")?;
    let (seq, rest) = rest.split_once('-')?;
    let (w, n) = rest.split_once('-')?;
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if !digits(seq) || !digits(n) || n.len() < 5 {
        return None;
    }
    let writer = match w {
        "c" => Writer::Committer,
        t => {
            let t = t.strip_prefix('t')?;
            if !digits(t) {
                return None;
            }
            Writer::Task(t.parse().ok()?)
        }
    };
    let parsed = (seq.parse().ok()?, writer, n.parse().ok()?);
    // only the canonical spelling (no leading zeros in seq / task)
    (data_file_name(parsed.0, parsed.1, parsed.2) == name).then_some(parsed)
}

/// A data file's path relative to the table location:
/// `data/<partition path>/<name>` (`data/<name>` when unpartitioned).
pub fn data_file_path(partition_path: &str, seq: u64, writer: Writer, n: u32) -> String {
    let name = data_file_name(seq, writer, n);
    if partition_path.is_empty() {
        format!("data/{name}")
    } else {
        format!("data/{partition_path}/{name}")
    }
}

/// Parquet writer properties: zstd, `created_by` pinned (design §6.1).
pub fn writer_properties() -> WriterProperties {
    WriterProperties::builder()
        .set_created_by(CREATED_BY.to_string())
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build()
}

// ---------------------------------------------------------------------------
// Progress rows

/// One `_cdcell_progress` row (design §2, §6.2): the cell's new cursor in
/// batch `seq`. `committed_at` is the batch's `planned_at`, so a rerun of
/// the commit writes identical bytes (v1-plan §4).
pub fn progress_row(
    cell: &str,
    to: Pos,
    captured_at_us: i64,
    planned_at_us: i64,
    seq: u64,
) -> OutRow {
    OutRow::from([
        ("_cell_id".into(), OutValue::Str(cell.to_string())),
        ("_epoch".into(), OutValue::Long(to.epoch as i64)),
        ("_txid".into(), OutValue::Long(to.txid as i64)),
        ("captured_at".into(), OutValue::Ts(captured_at_us)),
        ("committed_at".into(), OutValue::Ts(planned_at_us)),
        ("batch".into(), OutValue::Long(seq as i64)),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iceberg_out::{change_schema, progress_schema};
    use cdcell_core::schema::{Affinity, Column, TableInfo};

    fn s(v: &str) -> OutValue {
        OutValue::Str(v.into())
    }

    fn change_row(cell: &str, key: &str, e: i64, t: i64, op: &str, ts_us: i64) -> OutRow {
        OutRow::from([
            ("__cell_id".into(), s(cell)),
            ("__key".into(), s(key)),
            ("__epoch".into(), OutValue::Long(e)),
            ("__txid".into(), OutValue::Long(t)),
            ("__op".into(), s(op)),
            ("__ts".into(), OutValue::Ts(ts_us)),
        ])
    }

    pub(crate) fn info() -> TableInfo {
        let col = |name: &str, decl: &str, affinity| Column {
            name: name.into(),
            decl_type: decl.into(),
            affinity,
            not_null: false,
            default: cdcell_core::Value::Null,
            generated: None,
        };
        TableInfo {
            name: "orders".into(),
            root: 2,
            sql: "CREATE TABLE orders(id INTEGER PRIMARY KEY, note TEXT)".into(),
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

    fn schema() -> Arc<Schema> {
        Arc::new(change_schema(&info()).unwrap())
    }

    const DAY_US: i64 = 86_400_000_000;

    #[test]
    fn parse_partition_spec_variants() {
        let p: PartitionCfg = "day(__ts)".parse().unwrap();
        assert_eq!(
            p.0,
            vec![PartField {
                transform: PartTransform::Day,
                column: "__ts".into()
            }]
        );
        let p: PartitionCfg = " Month(__ts) , bucket( 8 , __cell_id )".parse().unwrap();
        assert_eq!(p.to_string(), "month(__ts),bucket(8,__cell_id)");
        assert_eq!(p.0[1].name(), "__cell_id_bucket");
        assert_eq!(
            "hour(__ingested_at)".parse::<PartitionCfg>().unwrap().0[0].name(),
            "__ingested_at_hour"
        );
        assert_eq!(
            "year(__ts)".parse::<PartitionCfg>().unwrap().to_string(),
            "year(__ts)"
        );
        assert_eq!(
            "none".parse::<PartitionCfg>().unwrap(),
            PartitionCfg::default()
        );
        assert_eq!("".parse::<PartitionCfg>().unwrap(), PartitionCfg::default());
        // round trip
        for s in [
            "day(__ts)",
            "month(__ts),bucket(8,__cell_id)",
            "bucket(4,__key)",
            "none",
        ] {
            assert_eq!(s.parse::<PartitionCfg>().unwrap().to_string(), s);
        }
        for bad in [
            "day(v)",
            "day(__cell_id)",
            "bucket(0,__cell_id)",
            "bucket(x,__cell_id)",
            "bucket(8,__ts)",
            "day(__ts),hour(__ts)",
            "bucket(8,__cell_id),bucket(4,__cell_id)",
            "identity(__cell_id)",
            "day(__ts",
            "day__ts)",
            "truncate(4,__key)",
        ] {
            assert!(bad.parse::<PartitionCfg>().is_err(), "{bad} parsed");
        }
    }

    #[test]
    fn per_table_setting_overrides_default() {
        let vars = [
            ("CDCELL_PARTITION", "month(__ts)"),
            ("CDCELL_PARTITION_ORDERS", "hour(__ts),bucket(8,__cell_id)"),
            ("UNRELATED", "x"),
        ]
        .map(|(k, v)| (k.to_string(), v.to_string()));
        let s = PartitionSettings::from_vars(vars).unwrap();
        assert_eq!(
            s.for_table("orders").to_string(),
            "hour(__ts),bucket(8,__cell_id)"
        );
        assert_eq!(s.for_table("items").to_string(), "month(__ts)");
        // no settings: the design default
        let d = PartitionSettings::from_vars([]).unwrap();
        assert_eq!(d.for_table("orders").to_string(), "day(__ts)");
        // a bad value is an error, not a silent default
        assert!(PartitionSettings::from_vars([(
            "CDCELL_PARTITION_X".to_string(),
            "day(v)".to_string()
        )])
        .is_err());
    }

    #[test]
    fn spec_binds_by_name_and_partitions_rows() {
        let schema = schema();
        let spec = bind_spec(&"day(__ts)".parse().unwrap(), &schema, 0).unwrap();
        assert_eq!(spec.fields().len(), 1);
        assert_eq!(spec.fields()[0].name, "__ts_day");
        assert_eq!(
            spec.fields()[0].source_id,
            schema.field_by_name("__ts").unwrap().id
        );
        let at = |us| change_row("c", "[1]", 1, 1, "c", us);
        let (p0, _) = partition_of(&spec, &schema, &at(0)).unwrap();
        let (p1, _) = partition_of(&spec, &schema, &at(DAY_US - 1)).unwrap();
        let (p2, v2) = partition_of(&spec, &schema, &at(DAY_US)).unwrap();
        assert_eq!(p0, "__ts_day=1970-01-01");
        assert_eq!(p0, p1);
        assert_eq!(p2, "__ts_day=1970-01-02");
        assert_eq!(v2.fields().len(), 1);
        // bucket: deterministic, within range
        let spec = bind_spec(
            &"month(__ts),bucket(4,__cell_id)".parse().unwrap(),
            &schema,
            1,
        )
        .unwrap();
        let (p, _) = partition_of(&spec, &schema, &change_row("a", "[1]", 1, 1, "c", 0)).unwrap();
        assert!(p.starts_with("__ts_month=0/__cell_id_bucket="), "{p}");
        let b: u32 = p.rsplit('=').next().unwrap().parse().unwrap();
        assert!(b < 4);
        // unpartitioned
        let none = bind_spec(&PartitionCfg::default(), &schema, 0).unwrap();
        assert_eq!(partition_of(&none, &schema, &at(0)).unwrap().0, "");
        // a row without the source column is an error
        let mut row = at(0);
        row.remove("__ts");
        assert!(partition_of(&spec, &schema, &row).is_err());
        // progress: day(committed_at)
        let ps = Arc::new(progress_schema().unwrap());
        let spec = bind_spec(&PartitionCfg::progress(), &ps, 0).unwrap();
        let row = progress_row("c", Pos { epoch: 1, txid: 2 }, 5, DAY_US * 3, 7);
        assert_eq!(
            partition_of(&spec, &ps, &row).unwrap().0,
            "committed_at_day=1970-01-04"
        );
    }

    #[test]
    fn sort_rows_total_order_with_op_tiebreak() {
        let mut rows = vec![
            change_row("b", "[1]", 1, 1, "c", 0),
            change_row("a", "[2]", 1, 1, "c", 0),
            change_row("a", "[1]", 2, 1, "c", 0),
            change_row("a", "[1]", 1, 9, "u", 0),
            change_row("a", "[1]", 1, 10, "c", 0),
            change_row("a", "[1]", 1, 9, "d", 0),
        ];
        let mut rev = rows.clone();
        rev.reverse();
        sort_rows(&mut rows, &CHANGE_SORT);
        sort_rows(&mut rev, &CHANGE_SORT);
        assert_eq!(rows, rev, "order does not depend on input order");
        let k = |r: &OutRow| {
            CHANGE_SORT
                .iter()
                .map(|c| match &r[*c] {
                    OutValue::Str(s) => s.clone(),
                    OutValue::Long(v) => v.to_string(),
                    _ => unreachable!(),
                })
                .collect::<Vec<_>>()
                .join("/")
        };
        let got: Vec<String> = rows.iter().map(k).collect();
        assert_eq!(
            got,
            [
                "a/[1]/1/9/d", // __op breaks the (cell, key, epoch, txid) tie
                "a/[1]/1/9/u",
                "a/[1]/1/10/c", // txid compares numerically, not as text
                "a/[1]/2/1/c",
                "a/[2]/1/1/c",
                "b/[1]/1/1/c",
            ]
        );
        // nulls first
        let mut v = [Some(s("x")), None, Some(OutValue::Null)];
        v.sort_by(|a, b| cmp_value(a.as_ref(), b.as_ref()));
        assert_eq!(v[2], Some(s("x")));
    }

    #[test]
    fn sort_order_declared_by_name() {
        let schema = schema();
        let cols: Vec<String> = CHANGE_SORT.iter().map(|c| c.to_string()).collect();
        let o = sort_order(&schema, &cols).unwrap();
        assert_eq!(o.order_id, 1);
        let ids: Vec<i32> = o.fields.iter().map(|f| f.source_id).collect();
        let want: Vec<i32> = CHANGE_SORT
            .iter()
            .map(|c| schema.field_by_name(c).unwrap().id)
            .collect();
        assert_eq!(ids, want);
        assert!(o
            .fields
            .iter()
            .all(|f| f.direction == SortDirection::Ascending && f.null_order == NullOrder::First));
        assert!(sort_order(&schema, &[]).unwrap().is_unsorted());
        assert!(sort_order(&schema, &["nope".to_string()]).is_err());
    }

    #[test]
    fn spec_evolution_updates_for_rev5_table() {
        let schema = schema();
        let cols: Vec<String> = CHANGE_SORT.iter().map(|c| c.to_string()).collect();
        // a rev-5 table: day(__ts), bucket(16, __cell_id), unsorted
        let rev5 = bind_spec(
            &"day(__ts),bucket(16,__cell_id)".parse().unwrap(),
            &schema,
            0,
        )
        .unwrap();
        let ch = spec_change(
            &schema,
            &rev5,
            &SortOrder::unsorted_order(),
            &"day(__ts)".parse().unwrap(),
            &cols,
        )
        .unwrap()
        .expect("a change");
        let spec = ch.spec.expect("add-spec");
        assert_eq!(spec.fields().len(), 1);
        assert_eq!(spec.fields()[0].name, "__ts_day");
        assert_eq!(spec.spec_id(), None, "the catalog assigns the spec id");
        assert_eq!(ch.sort.expect("add-sort-order").fields.len(), 5);
        // after the change: nothing to do (idempotent), whatever the spec id
        let now = bind_spec(&"day(__ts)".parse().unwrap(), &schema, 1).unwrap();
        let sorted = sort_order(&schema, &cols).unwrap();
        assert_eq!(
            spec_change(&schema, &now, &sorted, &"day(__ts)".parse().unwrap(), &cols).unwrap(),
            None
        );
        // only the sort order missing
        let ch = spec_change(
            &schema,
            &now,
            &SortOrder::unsorted_order(),
            &"day(__ts)".parse().unwrap(),
            &cols,
        )
        .unwrap()
        .unwrap();
        assert!(ch.spec.is_none() && ch.sort.is_some());
    }

    #[test]
    fn file_name_is_b_seq_t_i() {
        assert_eq!(
            data_file_name(42, Writer::Task(3), 0),
            "b42-t3-00000.parquet"
        );
        assert_eq!(
            data_file_name(7, Writer::Committer, 12),
            "b7-c-00012.parquet"
        );
        assert_eq!(
            data_file_path("__ts_day=2026-11-29", 42, Writer::Task(0), 1),
            "data/__ts_day=2026-11-29/b42-t0-00001.parquet"
        );
        assert_eq!(
            data_file_path("", 1, Writer::Task(0), 0),
            "data/b1-t0-00000.parquet"
        );
        for (seq, w, n) in [
            (1, Writer::Task(0), 0),
            (u64::MAX, Writer::Task(u32::MAX), 99_999),
            (5, Writer::Committer, 100_000),
        ] {
            assert_eq!(
                parse_data_file_name(&data_file_name(seq, w, n)),
                Some((seq, w, n))
            );
        }
        for bad in [
            "b1-t0-0000.parquet",
            "b01-t0-00000.parquet",
            "b1-t00-00000.parquet",
            "b1-x0-00000.parquet",
            "b1-t0-00000.avro",
            "1-t0-00000.parquet",
            "b-t0-00000.parquet",
            "cdcell-123-0.parquet",
        ] {
            assert_eq!(parse_data_file_name(bad), None, "{bad}");
        }
    }

    #[test]
    fn table_names() {
        assert_eq!(
            change_table("My-App", "Room", "Orders").to_string(),
            format!("cdcell.{}.room.orders", ident("My-App"))
        );
        assert_eq!(
            change_table("app", "Room", KV_TABLE).to_string(),
            "cdcell.app.room._cdcell_kv"
        );
        // a user table that collides with a reserved name is moved away
        assert_eq!(
            change_table("app", "Room", "_cdcell_progress").name,
            "u__cdcell_progress"
        );
        assert_eq!(
            progress_table("app").to_string(),
            "cdcell.app._cdcell_progress"
        );
        assert_eq!(fence_table("app").to_string(), "cdcell.app._cdcell_fence");
    }

    #[test]
    fn progress_row_committed_at_is_planned_at() {
        let r = progress_row("c", Pos { epoch: 3, txid: 9 }, 11, 22, 5);
        assert_eq!(r["committed_at"], OutValue::Ts(22));
        assert_eq!(r["captured_at"], OutValue::Ts(11));
        assert_eq!(r["batch"], OutValue::Long(5));
        assert_eq!(r["_epoch"], OutValue::Long(3));
        assert_eq!(r["_txid"], OutValue::Long(9));
    }
}
