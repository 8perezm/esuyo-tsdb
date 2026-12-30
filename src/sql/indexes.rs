//! Secondary indexes (`CREATE [UNIQUE] INDEX`, see
//! <https://tsdb.esuyo.com/docs/model/indexes/>, "Indexes").
//!
//! An index definition is a small immutable record ([`IndexDef`])
//! kept in the engine registry, persisted as canonical SQL text in
//! `<root>/.indexes/<name>.sql` (atomic temp-file + rename + fsync,
//! like `.views/`), and replicated as WAL kinds 31/32
//! (`crate::repl::record`). The definition is the only durable
//! state: every derived structure is rebuilt or validated from the
//! partition data itself, so a stale or torn derived file can never
//! produce wrong answers — in doubt, the planner falls back to a
//! scan.
//!
//! Two acceleration mechanisms share one definition:
//!
//! * A single-column SYMBOL index reuses the existing grouped
//!   (`g#`) machinery: `CREATE INDEX` eagerly calls
//!   [`crate::Partition::group_index`] per disk partition (which
//!   builds and persists `.gidx`, validating positions on load),
//!   and the executor's grouped-symbol branch in `attr_selection`
//!   seeks through it. This path also serves LATEST ON /
//!   GROUP BY candidates on unclustered tables.
//! * Every other index (non-symbol single-column and all
//!   multi-column indexes) is served by sorted `(encoded_key,
//!   position)` entries per partition. Keys use an
//!   order-preserving encoding (NULL first, sign-flipped integers
//!   BE, total-order floats BE, length-prefixed text), so equality
//!   and IN resolve as prefix ranges and single-column ranges on
//!   orderable types resolve as byte intervals — both by binary
//!   search. Entries persist in a per-partition sidecar file
//!   (`<index>.sidx` beside the partition data: magic + generation
//!   + row count + FNV-1a checksum header, atomic tmp+rename+
//!     fsync like `.gidx`) and are cached in memory as a sorted main
//!     run plus an unsorted append tail (reads materialize the tail
//!     by merge; writes never touch the cache). Cache validity is a
//!     fingerprint of the partition snapshot (row count +
//!     generation/overlay identity), never blind trust: unchanged
//!     fingerprints reuse, pure-append fingerprints extend by tail,
//!     anything else rebuilds from the live column slices (which
//!     already reflect UPDATE overlays). The executor always
//!     re-evaluates the full WHERE over candidates (the selection's
//!     enforced-mask stays all-false), and a ≤10% selectivity gate
//!     declines unselective seeks, so the cache can only ever be a
//!     superset hint — never a correctness input.
//!
//! Builds run on background threads (per partition): after CREATE
//! INDEX, at engine open for partitions whose sidecar is missing
//! or stale, and lazily when a query first meets an unbuilt
//! partition. Until a partition's index is ready, queries fall
//! back to scans for it and EXPLAIN says "building"; the table
//! stays readable and writable throughout — appends landing
//! during a build are picked up by the tail/extend path.
//!
//! UNIQUE indexes are enforced at the write seams (INSERT in
//! `exec::append_partitioned`, COPY accumulation in
//! `CopyTxState`, UPDATE old/new key multisets) by sort-merge /
//! galloping membership in the index (batch keys are encoded once
//! straight from the typed column vectors, sorted, and merged
//! against the sorted runs — the append tail stays a sorted
//! prefix plus a bounded unsorted suffix, never re-materialised
//! for one probe), under the same
//! delete+commit guards that serialize writers on the table, so
//! check + WAL append are atomic w.r.t. other writers. While an
//! index is not yet ready the check falls back to the older
//! scan-based canonical-key comparison (correct, slower) — never
//! to skipping. Rows with a NULL key component are exempt
//! (PostgreSQL NULLS DISTINCT semantics). Enforcement runs on the
//! leader before anything is logged; followers apply rows
//! identically and the index definition replicates, so every node
//! converges on the same constraint.

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::decimal::Decimal;
use crate::error::{Error, Result};
use crate::partition::{DeletedState, UpdatedState};
use crate::types::{
    numeric_scale, ColumnData, ColumnDef, ColumnSlice, ColumnType, Date, INT_NULL, LONG_NULL,
    NUMERIC16_NULL, NUMERIC8_NULL, SHORT_NULL, SYMBOL_NULL, TIMESTAMP_NULL, UUID_NULL,
};

use super::catalog::{PartitionSource, SymSnapshot, TableHandle};
use super::expr::{BinaryOp, Expr};
use super::keyed::quote_ident;
use super::value::Value;

// ---------------------------------------------------------------------------
// Definition
// ---------------------------------------------------------------------------

/// One `CREATE [UNIQUE] INDEX` definition. Names are normalized
/// (unquoted folds to lowercase) exactly like table/view names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IndexDef {
    /// Index name (normalized).
    pub name: String,
    /// Owning table name (normalized).
    pub table: String,
    /// Indexed column names (canonical schema names), in key order.
    pub columns: Vec<String>,
    /// `UNIQUE` was given.
    pub unique: bool,
    /// Per-column `DESC` flags, parallel to `columns` (empty when
    /// every column is ASC, the historical spelling). Direction does
    /// not affect equality seeks, but PostgreSQL records it in
    /// `pg_index.indoption` and client reflection (pgjdbc
    /// `getIndexInfo` ASC_OR_DESC) reads it back, so the canonical
    /// definition SQL carries it.
    pub descending: Vec<bool>,
}

impl IndexDef {
    /// Canonical definition SQL: the text persisted to
    /// `<root>/.indexes/<name>.sql` and shipped in WAL kind 31.
    pub(crate) fn definition_sql(&self) -> String {
        format!(
            "CREATE {}INDEX {} ON {} ({})",
            if self.unique { "UNIQUE " } else { "" },
            quote_ident(&self.name),
            quote_ident(&self.table),
            self.columns
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    if self.descending.get(i).copied().unwrap_or(false)
                        && self.descending.len() == self.columns.len()
                    {
                        format!("{} DESC", quote_ident(c))
                    } else {
                        quote_ident(c)
                    }
                })
                .collect::<Vec<_>>()
                .join(", ")
        )
    }

    /// `pg_index.indoption` text (int2vector spelling): per column,
    /// 3 for DESC (the DESC bit plus PostgreSQL's default
    /// NULLS FIRST for DESC) and 0 for ASC (NULLS LAST).
    pub(crate) fn indoption_sql(&self) -> String {
        self.columns
            .iter()
            .enumerate()
            .map(|(i, _)| {
                if self.descending.get(i).copied().unwrap_or(false) {
                    "3"
                } else {
                    "0"
                }
            })
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// Parse a canonical definition (see [`Self::definition_sql`])
    /// back into a definition. Used at engine open (`.indexes/`
    /// load) and when applying a replicated CREATE INDEX record.
    pub(crate) fn parse_definition(sql: &str) -> Result<Self> {
        use sqlparser::ast as sast;
        let dialect = sqlparser::dialect::GenericDialect {};
        let mut stmts = sqlparser::parser::Parser::parse_sql(&dialect, sql)
            .map_err(|e| Error::TypeError(format!("invalid index definition {sql:?}: {e}")))?;
        if stmts.len() != 1 {
            return Err(Error::TypeError(format!(
                "invalid index definition {sql:?}: expected one statement"
            )));
        }
        let stmt = stmts.pop().expect("len checked");
        let sast::Statement::CreateIndex(ci) = stmt else {
            return Err(Error::TypeError(format!(
                "invalid index definition {sql:?}: not a CREATE INDEX"
            )));
        };
        if ci.concurrently || ci.predicate.is_some() || !ci.include.is_empty() {
            return Err(Error::TypeError(format!(
                "invalid index definition {sql:?}: unsupported modifiers"
            )));
        }
        let name = match &ci.name {
            Some(n) => super::plan::object_name_last(n)?,
            None => return Err(Error::TypeError("index definition has no name".into())),
        };
        let table = super::plan::object_name_last(&ci.table_name)?;
        let mut columns = Vec::with_capacity(ci.columns.len());
        let mut descending = Vec::with_capacity(ci.columns.len());
        for ic in &ci.columns {
            match &ic.column.expr {
                sast::Expr::Identifier(id) => columns.push(super::plan::norm_ident(id)),
                other => {
                    return Err(Error::TypeError(format!(
                        "invalid index definition {sql:?}: non-identifier column {other}"
                    )))
                }
            }
            descending.push(matches!(
                ic.column.options.sort,
                Some(sast::OrderBySort::Desc)
            ));
        }
        if columns.is_empty() {
            return Err(Error::TypeError(format!(
                "invalid index definition {sql:?}: no columns"
            )));
        }
        Ok(IndexDef {
            name,
            table,
            columns,
            unique: ci.unique,
            descending,
        })
    }

    /// Schema column indexes for `self.columns` (canonical names
    /// matched case-insensitively), or `None` when any column no
    /// longer exists (e.g. dropped by ALTER — the definition then
    /// stays inert; see USER-GUIDE limitations).
    pub(crate) fn column_indexes(&self, schema: &[ColumnDef]) -> Option<Vec<usize>> {
        let mut out = Vec::with_capacity(self.columns.len());
        for col in &self.columns {
            let pos = schema
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(col))?;
            out.push(pos);
        }
        Some(out)
    }
}

/// The `UniqueViolation` error for an index, PostgreSQL-shaped:
/// `duplicate key value violates unique constraint "<index>"`.
pub(crate) fn unique_violation_index(def: &IndexDef) -> Error {
    let detail = if def.columns.len() == 1 {
        format!(" ({}) already exists", def.columns[0])
    } else {
        format!(" ({}) already exists", def.columns.join(", "))
    };
    Error::UniqueViolation(format!("{:?}{detail}", def.name))
}

/// Whether any of `idxs` in `row` is NULL (NULLS DISTINCT: such a
/// row is exempt from a unique index).
pub(crate) fn has_null_component(row: &[Value], idxs: &[usize]) -> bool {
    idxs.iter()
        .any(|&i| matches!(row.get(i), Some(Value::Null) | None))
}

/// Canonical equality keys of `rows` over `idxs`, skipping
/// NULL-component rows (NULLS DISTINCT). Restored for the
/// explicit-transaction disk-DML commit validation
/// (`explicit_tx.rs`), which compares effective disk rows against
/// staged inserts in one internal equality set; main removed the
/// helper when its other callers migrated to ordered keys.
pub(crate) fn canonical_keys(rows: &[Vec<Value>], idxs: &[usize]) -> Vec<Vec<u8>> {
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        if has_null_component(row, idxs) {
            continue;
        }
        out.push(super::keyed::encode_key(row, idxs));
    }
    out
}

/// Validate that the live data of `def.table` satisfies the unique
/// index (CREATE UNIQUE INDEX over existing data). NULL-component
/// rows are exempt. Sort-based: one ordered encoding per live row,
/// sorted, duplicates are adjacent.
pub(crate) fn validate_existing_unique(engine: &crate::Engine, def: &IndexDef) -> Result<()> {
    let schema_cols = def.columns.clone();
    let rows = super::keyed::scan_rows(engine, &def.table, &schema_cols)?;
    let idxs: Vec<usize> = (0..def.columns.len()).collect();
    let mut keys: Vec<Vec<u8>> = rows
        .iter()
        .filter_map(|row| ordered_key_of(row, &idxs))
        .collect();
    // Limits-batch: charge the materialised key set like
    // `existing_ordered_keys` does. The inner scan's own charge only
    // covers the scanned rows; the encoded `Vec<Vec<u8>>` retained
    // for the sort/duplicate check was previously uncharged, so a
    // `CREATE UNIQUE INDEX` over a large table retained megabytes
    // past a small per-query budget. A no-op without a statement
    // guard (background builds, library callers outside `execute`).
    let bytes: u64 = keys
        .iter()
        .map(|k| k.len() as u64 + UNIQUE_KEY_OVERHEAD_BYTES)
        .sum();
    super::mem_budget::charge(bytes)?;
    keys.sort();
    if keys.windows(2).any(|w| w[0] == w[1]) {
        return Err(unique_violation_index(def));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Order-preserving key encoding (secondary cache)
// ---------------------------------------------------------------------------

/// Append one component's order-preserving encoding to `out`.
/// Layout: NULL `[0]`; bool `[1, b]`; integers/timestamps
/// `[2, sign-flipped BE]`; floats `[3, total-order BE]`; text
/// `[4, len BE, bytes]`; numeric `[5, len BE, canonical text]`;
/// uuid `[6, bytes]`; interval `[7, sign-flipped BE months,
/// sign-flipped BE days, sign-flipped BE ns]` (canonical binary,
/// never styled text — a key built under one session
/// `intervalstyle` must match under any other). Every component
/// is prefix-free, so equality on a leading column is a byte-prefix
/// range and multi-column keys concatenate unambiguously.
fn push_len_prefixed(out: &mut Vec<u8>, tag: u8, payload: &[u8]) {
    out.push(tag);
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(payload);
}

fn push_i64_component(out: &mut Vec<u8>, n: i64) {
    out.push(2);
    out.extend_from_slice(&((n as u64) ^ 0x8000_0000_0000_0000).to_be_bytes());
}

/// Order-preserving float component. NaN encodes as the NULL bucket
/// `[0]` (storage NaN is the float NULL sentinel; a NaN constant in
/// a predicate simply matches those NULL rows as candidates, and the
/// executor's WHERE re-evaluation drops them).
fn push_ordered_float(out: &mut Vec<u8>, f: f64) {
    if f.is_nan() {
        out.push(0);
    } else {
        let f = if f == 0.0 { 0.0 } else { f }; // -0.0 == 0.0
        let bits = f.to_bits();
        let ordered = if bits >> 63 == 1 {
            !bits
        } else {
            bits | (1u64 << 63)
        };
        out.push(3);
        out.extend_from_slice(&ordered.to_be_bytes());
    }
}

fn encode_ordered_component(out: &mut Vec<u8>, v: &Value) {
    match v {
        Value::Null => out.push(0),
        Value::Bool(b) => {
            out.push(1);
            out.push(u8::from(*b));
        }
        Value::Long(n)
        | Value::Timestamp(n)
        | Value::Date(n)
        | Value::Time(n)
        | Value::TimestampTz(n) => push_i64_component(out, *n),
        Value::Float(f) => push_ordered_float(out, *f),
        Value::Text(s) => push_len_prefixed(out, 4, s.as_bytes()),
        Value::Numeric(d) => {
            push_len_prefixed(out, 5, super::keyed::decimal_key_string(d).as_bytes())
        }
        Value::Uuid(u) => {
            out.push(6);
            out.extend_from_slice(u.as_bytes());
        }
        Value::Interval(iv) => {
            // Normalised total (1 month = 30 days, 1 day = 24 hours),
            // sign-flipped BE i128 so the component is
            // order-preserving in the PostgreSQL interval order and
            // equal totals share a key (#282). Never styled text:
            // the session `intervalstyle` must not change key
            // bytes (#271).
            out.push(7);
            let total = iv.total_ns_pg();
            out.extend_from_slice(&((total as u128) ^ (1u128 << 127)).to_be_bytes());
        }
    }
}

/// Order-preserving encoding of `values` (one index key, in column
/// order) — the cache entry key form.
fn encode_ordered_key(values: &[Value]) -> Vec<u8> {
    let mut out = Vec::with_capacity(values.len() * 9);
    for v in values {
        encode_ordered_component(&mut out, v);
    }
    out
}

/// Whether a range bound on this constant is meaningful in the
/// order-preserving encoding: only orderable scalar types (text
/// length-prefixing and numeric text are equality-only), and never
/// NaN (its encoding is the NULL bucket).
fn range_usable(v: &Value) -> bool {
    match v {
        Value::Bool(_)
        | Value::Long(_)
        | Value::Timestamp(_)
        | Value::Date(_)
        | Value::Time(_)
        | Value::TimestampTz(_)
        | Value::Interval(_)
        | Value::Uuid(_) => true,
        Value::Float(f) => !f.is_nan(),
        _ => false,
    }
}

/// Value at `pos` of `slice`, or `None` when the slice cannot
/// answer faithfully (symbol id missing from the dictionary
/// snapshot, out-of-range position) — cache builds abort on `None`
/// and the planner falls back to a scan. Mirrors the executor's
/// `slice_value_at`, including typmod re-tagging for timestamps.
fn slice_value_checked(
    slice: ColumnSlice<'_>,
    pos: usize,
    dict: &SymSnapshot,
    def: &ColumnDef,
) -> Option<Value> {
    Some(match slice {
        ColumnSlice::Bool(v) => Value::Bool(*v.get(pos)? != 0),
        ColumnSlice::Short(v) => match v.get(pos) {
            Some(x) if *x != SHORT_NULL => Value::Long(i64::from(*x)),
            Some(_) => Value::Null,
            None => return None,
        },
        ColumnSlice::Int(v) => match v.get(pos) {
            Some(x) if *x != INT_NULL => Value::Long(i64::from(*x)),
            Some(_) => Value::Null,
            None => return None,
        },
        ColumnSlice::Long(v) => match v.get(pos) {
            Some(x) if *x != LONG_NULL => Value::Long(*x),
            Some(_) => Value::Null,
            None => return None,
        },
        ColumnSlice::Real(v) => match v.get(pos) {
            Some(x) if !x.is_nan() => Value::Float(f64::from(*x)),
            Some(_) => Value::Null,
            None => return None,
        },
        ColumnSlice::Float(v) => match v.get(pos) {
            Some(x) if !x.is_nan() => Value::Float(*x),
            Some(_) => Value::Null,
            None => return None,
        },
        ColumnSlice::Symbol(v) => match v.get(pos) {
            Some(x) if *x != SYMBOL_NULL => Value::Text(dict.get(*x)?),
            Some(_) => Value::Null,
            None => return None,
        },
        ColumnSlice::Timestamp(v) => match v.get(pos) {
            Some(x) if *x != TIMESTAMP_NULL => {
                if def.is_time() {
                    Value::Time(*x)
                } else if def.is_timestamptz() {
                    Value::TimestampTz(*x)
                } else if def.is_date() {
                    Value::Date(*x)
                } else {
                    Value::Timestamp(*x)
                }
            }
            Some(_) => Value::Null,
            None => return None,
        },
        ColumnSlice::Numeric8 { coeff, scale } => match coeff.get(pos) {
            Some(c) if *c != NUMERIC8_NULL => Value::Numeric(Decimal::from_coeff8(*c, scale)),
            Some(_) => Value::Null,
            None => return None,
        },
        ColumnSlice::Numeric16 { coeff, scale } => match coeff.get(pos) {
            Some(c) if *c != NUMERIC16_NULL => Value::Numeric(Decimal::from_coeff16(*c, scale)),
            Some(_) => Value::Null,
            None => return None,
        },
        ColumnSlice::NumericVar { offsets, blob } => {
            match super::exec::var_decimal_at(offsets, blob, pos) {
                Some(d) => Value::Numeric(d),
                None => Value::Null,
            }
        }
        ColumnSlice::TextVar { offsets, blob, .. } => {
            match super::exec::text_var_at(offsets, blob, pos) {
                Some(s) => Value::Text(s),
                None => {
                    // NULL span or undecodable record: distinguish by
                    // span shape (NULL answers faithfully; anything
                    // else aborts the cache build like a missing id).
                    let span_ok =
                        offsets
                            .get(pos)
                            .zip(offsets.get(pos + 1))
                            .is_some_and(|(lo, hi)| {
                                blob.get(*lo as usize..*hi as usize)
                                    .is_some_and(|s| s.is_empty())
                            });
                    if span_ok {
                        Value::Null
                    } else {
                        return None;
                    }
                }
            }
        }
        ColumnSlice::Uuid(v) => match v.get(pos) {
            Some(u) if !u.is_null() => Value::Uuid(*u),
            Some(_) => Value::Null,
            None => return None,
        },
    })
}

// ---------------------------------------------------------------------------
// Per-partition cache
// ---------------------------------------------------------------------------

/// Fingerprint base identifying the exact partition data a cache
/// was built from. Disk: generation name plus the `Arc` identities
/// of the pinned tombstone/UPDATE overlays (immutable snapshots —
/// a pointer change means the data changed). Mem: the table's
/// rewrite generation (appends do not move it; UPDATE/DELETE/seal
/// do). Combined with the row count this decides reuse / extend /
/// rebuild; anything unrecognized rebuilds.
enum FpBase {
    Disk {
        generation: String,
        /// Strong refs keep the pinned overlay states alive while the
        /// cache entry exists: address-only fingerprints could ABA
        /// when a freed Arc is reused by a newer state (HIGH-2).
        deleted: Option<Arc<DeletedState>>,
        updated: Option<Arc<UpdatedState>>,
    },
    Mem {
        rewrite_gen: u64,
    },
}

fn same_state<T>(a: &Option<Arc<T>>, b: &Option<Arc<T>>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(x), Some(y)) => Arc::ptr_eq(x, y),
        _ => false,
    }
}

impl PartialEq for FpBase {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (
                FpBase::Disk {
                    generation: g1,
                    deleted: d1,
                    updated: u1,
                },
                FpBase::Disk {
                    generation: g2,
                    deleted: d2,
                    updated: u2,
                },
            ) => g1 == g2 && same_state(d1, d2) && same_state(u1, u2),
            (FpBase::Mem { rewrite_gen: a }, FpBase::Mem { rewrite_gen: b }) => a == b,
            _ => false,
        }
    }
}

impl Eq for FpBase {}

/// Sorted `(encoded_key, position)` entries for one partition,
/// plus the fingerprint and row count they cover. `entries` is the
/// sorted main run covering rows `[0, rows - tail.len())`; `tail`
/// holds entries for rows appended after the main run was built,
/// as a sorted prefix (`tail[..tail_sorted]`) plus an unsorted
/// suffix of recently appended rows. Reads materialize the tail
/// (merge into `entries`) before searching; the UNIQUE membership
/// check searches main + sorted prefix by binary/galloping search
/// and the (bounded) suffix by scan/hash, merging into the main
/// run only geometrically — never a full re-materialisation for a
/// single-row probe.
struct PartitionCache {
    base: FpBase,
    rows: usize,
    entries: Vec<(Vec<u8>, u32)>,
    tail: Vec<(Vec<u8>, u32)>,
    /// Length of the sorted prefix of `tail` (invariant:
    /// `tail[..tail_sorted]` is sorted; appends only extend the
    /// unsorted suffix).
    tail_sorted: usize,
}

/// Unsorted-suffix length that forces consolidation into the
/// sorted tail prefix on the write path.
const SUFFIX_CONSOLIDATE_AT: usize = 1024;

/// Minimum tail length that forces an amortized merge into the
/// sorted main run on the write path (geometric above this:
/// `entries.len() / 8`).
const MAIN_MERGE_MIN_TAIL: usize = 65536;

/// Owned build input captured at schedule time (no `&TableHandle`
/// or `&Engine` crosses the thread boundary).
enum BuildTarget {
    Disk(super::catalog::DiskSnapshot),
    Mem(Arc<super::catalog::MemTable>),
}

/// Partition dates currently present in `handle`'s table.
fn dates_of(handle: &TableHandle) -> Vec<Date> {
    if handle.is_in_memory() {
        match handle.mem_guard() {
            Some(guard) => guard.keys().copied().collect(),
            None => Vec::new(),
        }
    } else {
        handle.list_dates().unwrap_or_default()
    }
}

/// A registered secondary index: its definition plus the
/// per-partition entry caches (keyed by partition date), build
/// bookkeeping, and `pg_stat_user_indexes`-style counters.
pub(crate) struct SecondaryIndex {
    pub(crate) def: IndexDef,
    cache: Mutex<BTreeMap<Date, PartitionCache>>,
    /// Partition dates whose entries are built (in `cache`, or —
    /// for single-column SYMBOL indexes — whose `.gidx` exists).
    ready: Mutex<HashSet<Date>>,
    /// Partition dates with a background build currently running.
    building: Mutex<HashSet<Date>>,
    /// Index scans served (per partition seek), cumulative.
    idx_scans: AtomicU64,
    /// Candidate tuples returned by seeks, cumulative.
    idx_tup_read: AtomicU64,
}

impl SecondaryIndex {
    pub(crate) fn new(def: IndexDef) -> Self {
        SecondaryIndex {
            def,
            cache: Mutex::new(BTreeMap::new()),
            ready: Mutex::new(HashSet::new()),
            building: Mutex::new(HashSet::new()),
            idx_scans: AtomicU64::new(0),
            idx_tup_read: AtomicU64::new(0),
        }
    }

    /// Cumulative `(idx_scan, idx_tup_read)` for `pg_stat_user_indexes`.
    pub(crate) fn stats(&self) -> (u64, u64) {
        (
            self.idx_scans.load(Ordering::Relaxed),
            self.idx_tup_read.load(Ordering::Relaxed),
        )
    }

    /// Whether `col_indexes` is the single-column SYMBOL shape
    /// served by the `.gidx` grouped machinery instead of entry
    /// caches/sidecars.
    fn is_grouped_symbol(&self, schema: &[ColumnDef]) -> bool {
        match self.def.column_indexes(schema) {
            Some(idxs) => idxs.len() == 1 && schema[idxs[0]].ty == ColumnType::Symbol,
            None => false,
        }
    }

    /// Fingerprint base of `source` under `handle`, or `None` when
    /// the source kind cannot be fingerprinted (empty pseudo-row).
    fn fingerprint(handle: &TableHandle, source: &PartitionSource<'_>) -> Option<FpBase> {
        match source {
            PartitionSource::Disk {
                partition, deleted, ..
            } => {
                let deleted = deleted.clone();
                let updated = partition.updated_state().cloned();
                Some(FpBase::Disk {
                    generation: partition.generation_name(),
                    deleted,
                    updated,
                })
            }
            PartitionSource::Mem { .. } => {
                let mem = handle.mem_table_arc()?;
                Some(FpBase::Mem {
                    rewrite_gen: mem.rewrite_generation(),
                })
            }
            PartitionSource::Empty { .. } => None,
        }
    }

    /// Encode entries for rows `[start, rows)` of `source`.
    /// `None` on any unfaithful slice (caller falls back to scan).
    fn encode_range(
        schema: &[ColumnDef],
        source: &PartitionSource<'_>,
        col_indexes: &[usize],
        dict: &SymSnapshot,
        start: usize,
        rows: usize,
    ) -> Option<Vec<(Vec<u8>, u32)>> {
        let mut slices: Vec<ColumnSlice<'_>> = Vec::with_capacity(col_indexes.len());
        for &idx in col_indexes {
            slices.push(source.column_slice(schema, idx).ok()?);
        }
        let mut out: Vec<(Vec<u8>, u32)> = Vec::with_capacity(rows.saturating_sub(start));
        let mut values: Vec<Value> = Vec::with_capacity(col_indexes.len());
        let deleted = source.deleted_state();
        for pos in start..rows {
            // Tombstoned rows are absent from queries: leave them out
            // of the cache so a deleted key does not block a later
            // re-insert as a false 23505 (HIGH-2).
            if deleted.is_some_and(|state| state.is_deleted(pos)) {
                continue;
            }
            values.clear();
            for (slot, &idx) in col_indexes.iter().enumerate() {
                values.push(slice_value_checked(slices[slot], pos, dict, &schema[idx])?);
            }
            out.push((encode_ordered_key(&values), pos as u32));
        }
        Some(out)
    }

    /// Content stamp for a sidecar (issue #560 round 5): FNV
    /// over the index definition, the covered row count, and the
    /// CRC32C of every source column file's covered prefix
    /// (variable columns contribute their offsets prefix and the
    /// blob prefix it bounds), plus the dictionary identity when
    /// a key column is a symbol column (sidecar keys encode
    /// symbol TEXT, so the same IDs under a different dictionary
    /// assignment must not validate). A sidecar is a function of
    /// the bytes its entries were encoded from — wherever the
    /// file came from, it loads only against those exact bytes
    /// (certified sidecar CRCs make sealed partitions O(1);
    /// uncertified ones stream the covered prefixes once).
    /// `None` when a needed CRC cannot be produced (missing /
    /// short source file): loads reject, writes skip.
    fn sidecar_stamp(
        &self,
        partition: &crate::Partition,
        schema: &[ColumnDef],
        rows: usize,
    ) -> Option<u64> {
        use std::io::{Read as _, Seek as _, SeekFrom};
        let storage = partition.storage_dir();
        let mut parts: Vec<Vec<u8>> = Vec::new();
        parts.push(self.def.definition_sql().into_bytes());
        parts.push((rows as u64).to_le_bytes().to_vec());
        let col_indexes = self.def.column_indexes(schema)?;
        let mut any_symbol = false;
        for &idx in &col_indexes {
            let def = &schema[idx];
            any_symbol |= def.ty == ColumnType::Symbol;
            let stem = crate::types::column_file_name(&def.name);
            let file_crc = |stem: &crate::types::FileStem, len: u64| -> Option<u32> {
                partition.certified_crc_for_stem(stem, len).or_else(|| {
                    crate::partition::crc32c_of_prefix(&storage.join(stem.as_str()), len).ok()
                })
            };
            if def.is_var_blob_storage() {
                // Offsets file: first `rows + 1` entries; blob:
                // the prefix the covered offsets bound.
                let off_len = (rows as u64 + 1) * 8;
                let off_crc = file_crc(&stem, off_len)?;
                let mut f = std::fs::File::open(storage.join(stem.as_str())).ok()?;
                f.seek(SeekFrom::Start(rows as u64 * 8)).ok()?;
                let mut raw = [0u8; 8];
                f.read_exact(&mut raw).ok()?;
                let blob_len = u64::from_le_bytes(raw);
                let blob_stem = crate::types::FileStem::from_encoded(&stem.var_blob_name());
                let blob_crc = file_crc(&blob_stem, blob_len)?;
                parts.push(def.name.as_bytes().to_vec());
                parts.push(off_crc.to_le_bytes().to_vec());
                parts.push(blob_crc.to_le_bytes().to_vec());
            } else {
                let len = rows as u64 * def.width() as u64;
                let crc = file_crc(&stem, len)?;
                parts.push(def.name.as_bytes().to_vec());
                parts.push(crc.to_le_bytes().to_vec());
            }
        }
        if any_symbol {
            // Symbol keys encode dictionary TEXT: bind the whole
            // dictionary (replicated content, `usize::MAX` span)
            // so the same IDs under another assignment reject.
            match crate::attributes::dictionary_identity(storage, usize::MAX) {
                Some((dict_hash, eff, full)) => {
                    parts.push(dict_hash.to_le_bytes().to_vec());
                    parts.push(eff.to_le_bytes().to_vec());
                    parts.push((full as u64).to_le_bytes().to_vec());
                }
                None => parts.push(vec![0xdb, 0x00]),
            }
        }
        let refs: Vec<&[u8]> = parts.iter().map(Vec::as_slice).collect();
        let h = Self::fnv1a64(&refs);
        Some(if h == 0 { 1 } else { h })
    }

    // -- sidecar persistence -------------------------------------
    //
    // `<partition-dir>/<index>.sidx`, mirroring `.gidx`: atomic
    // temp-file + rename + fsync-file + fsync-dir publish. Layout
    // (little-endian): magic `ESUYOIX1` (8) | version u32 (=4;
    // v1 keys carried styled interval text, v2 had no stamp, v3
    // stamped path/generation identity — all rejected on sight) |
    // header_len u32 (=52+gen_len) | rows_covered u64 |
    // gen_len u32 | checksum u64 | payload_len u64 | stamp u64 |
    // generation bytes | payload (per entry: key_len u32, key
    // bytes, pos u32; entries sorted by (key, pos)). Checksum is
    // FNV-1a-64 over stamp bytes + generation bytes + payload.
    // A file whose magic, lengths, generation, stamp, row
    // coverage, or checksum do not validate is treated as absent
    // (rebuilt in background, never trusted).

    fn sidecar_path(dir: &std::path::Path, index_name: &str) -> std::path::PathBuf {
        // Escaped stem (#565/#566): an index name becomes a file
        // stem the same way a column name does.
        dir.join(format!(
            "{}.sidx",
            crate::types::column_file_name(index_name)
        ))
    }

    fn fnv1a64(parts: &[&[u8]]) -> u64 {
        let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
        for part in parts {
            for &b in part.iter() {
                hash ^= u64::from(b);
                hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
            }
        }
        hash
    }

    /// Persist `entries` (must be sorted by (key, pos)) for
    /// generation `generation` covering `rows` rows into the
    /// partition's directory. Best-effort durability ordering
    /// mirrors `.gidx` save. When the content stamp cannot be
    /// produced (missing/short source file) nothing is written —
    /// the in-memory entries still serve this process.
    fn write_sidecar(
        &self,
        partition: &crate::Partition,
        schema: &[ColumnDef],
        generation: &str,
        rows: usize,
        entries: &[(Vec<u8>, u32)],
    ) -> Result<()> {
        let dir = partition.path();
        let index_name = &self.def.name;
        let mut payload: Vec<u8> = Vec::new();
        for (key, pos) in entries {
            payload.extend_from_slice(&(key.len() as u32).to_le_bytes());
            payload.extend_from_slice(key);
            payload.extend_from_slice(&pos.to_le_bytes());
        }
        let Some(stamp) = self.sidecar_stamp(partition, schema, rows) else {
            return Ok(());
        };
        let stamp_bytes = stamp.to_le_bytes();
        let checksum = Self::fnv1a64(&[&stamp_bytes, generation.as_bytes(), &payload]);
        let header_len = 52u32 + generation.len() as u32;
        let mut bytes: Vec<u8> = Vec::with_capacity(header_len as usize + payload.len());
        bytes.extend_from_slice(b"ESUYOIX1");
        bytes.extend_from_slice(&4u32.to_le_bytes());
        bytes.extend_from_slice(&header_len.to_le_bytes());
        bytes.extend_from_slice(&(rows as u64).to_le_bytes());
        bytes.extend_from_slice(&(generation.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&checksum.to_le_bytes());
        bytes.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        bytes.extend_from_slice(&stamp_bytes);
        bytes.extend_from_slice(generation.as_bytes());
        bytes.extend_from_slice(&payload);
        let tmp = dir.join(format!(
            "{}.sidx.tmp",
            crate::types::column_file_name(index_name)
        ));
        {
            use std::io::Write as _;
            let mut f = std::fs::File::create(&tmp)?;
            f.write_all(&bytes)?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, Self::sidecar_path(dir, index_name))?;
        crate::partition::sync_dir(dir)?;
        Ok(())
    }

    /// Load and fully validate the sidecar for `generation`
    /// covering at most `avail_rows` rows. `None` on any mismatch
    /// (missing file, bad magic/lengths/checksum, generation or
    /// coverage mismatch, unsorted or out-of-range entries).
    #[allow(clippy::type_complexity)]
    fn load_sidecar(
        &self,
        partition: &crate::Partition,
        schema: &[ColumnDef],
        generation: &str,
        avail_rows: usize,
    ) -> Option<(usize, Vec<(Vec<u8>, u32)>)> {
        let dir = partition.path();
        let index_name = &self.def.name;
        let bytes = std::fs::read(Self::sidecar_path(dir, index_name)).ok()?;
        if bytes.len() < 52 || bytes.get(0..8)? != b"ESUYOIX1" {
            return None;
        }
        let version = u32::from_le_bytes(bytes.get(8..12)?.try_into().ok()?);
        let header_len = u32::from_le_bytes(bytes.get(12..16)?.try_into().ok()?) as usize;
        let rows = u64::from_le_bytes(bytes.get(16..24)?.try_into().ok()?) as usize;
        let gen_len = u32::from_le_bytes(bytes.get(24..28)?.try_into().ok()?) as usize;
        let checksum = u64::from_le_bytes(bytes.get(28..36)?.try_into().ok()?);
        let payload_len = u64::from_le_bytes(bytes.get(36..44)?.try_into().ok()?) as usize;
        let stamp = u64::from_le_bytes(bytes.get(44..52)?.try_into().ok()?);
        if version != 4 || header_len != 52 + gen_len {
            return None;
        }
        // Content gate (issue #560 round 5): the stamp must match
        // the index definition + covered rows + source-column
        // CRCs of THIS partition's live bytes. Foreign, stale or
        // pre-v4 sidecars are rejected here; sealed partitions
        // resolve the CRCs from the certified sidecar in O(1).
        let expected = self.sidecar_stamp(partition, schema, rows)?;
        if stamp == 0 || stamp != expected {
            return None;
        }
        let gen_end = header_len;
        let payload_end = gen_end.checked_add(payload_len)?;
        if bytes.len() != payload_end || rows > avail_rows {
            return None;
        }
        let gen_bytes = bytes.get(52..gen_end)?;
        if gen_bytes != generation.as_bytes() {
            return None;
        }
        let payload = bytes.get(gen_end..payload_end)?;
        let stamp_bytes = stamp.to_le_bytes();
        if Self::fnv1a64(&[&stamp_bytes, gen_bytes, payload]) != checksum {
            return None;
        }
        let mut entries: Vec<(Vec<u8>, u32)> = Vec::with_capacity(rows);
        let mut at = 0usize;
        while at < payload.len() {
            let klen = u32::from_le_bytes(payload.get(at..at + 4)?.try_into().ok()?) as usize;
            at += 4;
            let key = payload.get(at..at + klen)?.to_vec();
            at += klen;
            let pos = u32::from_le_bytes(payload.get(at..at + 4)?.try_into().ok()?);
            at += 4;
            if pos as usize >= rows {
                return None;
            }
            // Entries must be strictly sorted by (key, pos).
            if let Some((pk, pp)) = entries.last() {
                if key.as_slice() < pk.as_slice() || (key == *pk && pos <= *pp) {
                    return None;
                }
            }
            entries.push((key, pos));
        }
        if entries.len() != rows {
            return None;
        }
        Some((rows, entries))
    }

    /// Total on-disk bytes of this index's sidecars (and `.gidx`
    /// for grouped-symbol indexes) across `handle`'s partitions —
    /// the `pg_indexes_size`/`pg_relation_size` answer. Bytes that
    /// exist but are stale still count (they occupy disk); missing
    /// files count 0.
    pub(crate) fn disk_bytes(&self, handle: &TableHandle) -> u64 {
        let schema = handle.schema();
        let mut total: u64 = 0;
        if self.is_grouped_symbol(schema) {
            let col = &self.def.columns[0];
            if let Ok(dates) = handle.list_dates() {
                for date in dates {
                    if let Ok(snap) = handle.disk_snapshot(date) {
                        let p =
                            crate::attributes::GroupIndex::file_path(snap.partition.path(), col);
                        total += std::fs::metadata(&p).map_or(0, |m| m.len());
                    }
                }
            }
            return total;
        }
        if let Ok(dates) = handle.list_dates() {
            for date in dates {
                if let Ok(snap) = handle.disk_snapshot(date) {
                    let p = Self::sidecar_path(snap.partition.path(), &self.def.name);
                    total += std::fs::metadata(&p).map_or(0, |m| m.len());
                }
            }
        }
        total
    }

    // -- background builds ----------------------------------------

    /// Schedule a background build of `date`'s partition if one is
    /// not already running or done. The thread captures owned
    /// snapshots only (`DiskSnapshot`/`MemTable` arcs via the
    /// handle at schedule time) plus the schema/dictionary taken
    /// now; appends landing after the snapshot are covered by the
    /// tail/extend path on the next read.
    pub(crate) fn spawn_build_date(
        self: &Arc<Self>,
        handle: &TableHandle,
        date: Date,
        dict: Arc<SymSnapshot>,
    ) {
        {
            if self
                .ready
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .contains(&date)
            {
                return;
            }
            let mut building = self.building.lock().unwrap_or_else(|p| p.into_inner());
            if !building.insert(date) {
                return;
            }
        }
        let index = Arc::clone(self);
        let schema = handle.schema().to_vec();
        // Re-resolve the handle inside the thread is impossible
        // (no Arc<Engine> here), so capture what the build needs:
        // for disk, the pinned snapshot; for mem, the MemTable arc
        // plus a stand-in handle-free build (see build_mem_date).
        let target: BuildTarget = if handle.is_in_memory() {
            match handle.mem_table_arc() {
                Some(mem) => BuildTarget::Mem(mem),
                None => {
                    index
                        .building
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .remove(&date);
                    return;
                }
            }
        } else {
            match handle.disk_snapshot(date) {
                Ok(snap) => BuildTarget::Disk(snap),
                Err(_) => {
                    index
                        .building
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .remove(&date);
                    return;
                }
            }
        };
        std::thread::spawn(move || {
            let built = index.build_from_target(&target, date, &schema, &dict);
            if !built {
                // Leave the partition unready; the next query
                // re-schedules. (build_from_target marks ready.)
            }
            index
                .building
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(&date);
        });
    }

    /// Schedule background builds for every current partition.
    pub(crate) fn spawn_build_all(self: &Arc<Self>, handle: &TableHandle, dict: Arc<SymSnapshot>) {
        for date in dates_of(handle) {
            self.spawn_build_date(handle, date, Arc::clone(&dict));
        }
    }

    /// Thread body for [`Self::spawn_build_date`]: build from the
    /// captured target without a &TableHandle.
    fn build_from_target(
        &self,
        target: &BuildTarget,
        date: Date,
        schema: &[ColumnDef],
        dict: &SymSnapshot,
    ) -> bool {
        let Some(col_indexes) = self.def.column_indexes(schema) else {
            return false;
        };
        match target {
            BuildTarget::Disk(snap) => {
                if self.is_grouped_symbol(schema) {
                    let ok = snap
                        .partition
                        .group_index(&schema[col_indexes[0]].name)
                        .is_ok();
                    if ok {
                        self.ready
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .insert(date);
                    }
                    return ok;
                }
                let source = PartitionSource::Disk {
                    partition: &snap.partition,
                    row_count: snap.row_count,
                    deleted: snap.deleted.clone(),
                };
                let Some(base) = Self::fingerprint_disk(&source) else {
                    return false;
                };
                let free = snap.deleted.is_none() && snap.updated.is_none();
                if free {
                    // Issue #560 round 2: `load_sidecar` verifies the
                    // writer-side identity stamp in O(1); a foreign
                    // sidecar is rejected there and falls through to
                    // the faithful rebuild (and rewrite) below.
                    if let Some((covered, entries)) = self.load_sidecar(
                        &snap.partition,
                        schema,
                        &snap.partition.generation_name(),
                        snap.row_count,
                    ) {
                        self.cache.lock().unwrap_or_else(|p| p.into_inner()).insert(
                            date,
                            PartitionCache {
                                base,
                                rows: covered,
                                entries,
                                tail: Vec::new(),
                                tail_sorted: 0,
                            },
                        );
                        self.ready
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .insert(date);
                        return true;
                    }
                }
                let Some(mut entries) =
                    Self::encode_range(schema, &source, &col_indexes, dict, 0, snap.row_count)
                else {
                    return false;
                };
                entries.sort();
                if free {
                    let _ = self.write_sidecar(
                        &snap.partition,
                        schema,
                        &snap.partition.generation_name(),
                        snap.row_count,
                        &entries,
                    );
                }
                self.cache.lock().unwrap_or_else(|p| p.into_inner()).insert(
                    date,
                    PartitionCache {
                        base,
                        rows: snap.row_count,
                        entries,
                        tail: Vec::new(),
                        tail_sorted: 0,
                    },
                );
                self.ready
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(date);
                true
            }
            BuildTarget::Mem(mem) => {
                if self.is_grouped_symbol(schema) {
                    // Mem grouped indexes (`mem_group_index`) cache
                    // per (handle, col_idx) inside the handle and
                    // build lazily on the query path; there is no
                    // entry cache to fill here. Marking ready is
                    // honest for the query path: the grouped branch
                    // serves (and builds) synchronously.
                    self.ready
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .insert(date);
                    return true;
                }
                let guard = mem.read();
                let Some(cols) = guard.get(&date) else {
                    return false;
                };
                let rows = cols.first().map_or(0, |c| c.len());
                let source = PartitionSource::Mem {
                    columns: cols,
                    row_count: rows,
                };
                let base = FpBase::Mem {
                    rewrite_gen: mem.rewrite_generation(),
                };
                let Some(mut entries) =
                    Self::encode_range(schema, &source, &col_indexes, dict, 0, rows)
                else {
                    return false;
                };
                entries.sort();
                self.cache.lock().unwrap_or_else(|p| p.into_inner()).insert(
                    date,
                    PartitionCache {
                        base,
                        rows,
                        entries,
                        tail: Vec::new(),
                        tail_sorted: 0,
                    },
                );
                self.ready
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(date);
                true
            }
        }
    }

    /// Disk fingerprint of `source` (see [`Self::fingerprint`]).
    fn fingerprint_disk(source: &PartitionSource<'_>) -> Option<FpBase> {
        match source {
            PartitionSource::Disk {
                partition, deleted, ..
            } => {
                let deleted = deleted.clone();
                let updated = partition.updated_state().cloned();
                Some(FpBase::Disk {
                    generation: partition.generation_name(),
                    deleted,
                    updated,
                })
            }
            _ => None,
        }
    }

    /// Merge `c.tail` into the sorted main run (tail emptied).
    /// Caller holds the cache lock.
    fn merge_tail(c: &mut PartitionCache) {
        if c.tail.is_empty() {
            return;
        }
        let mut tail = std::mem::take(&mut c.tail);
        c.tail_sorted = 0;
        tail.sort();
        if c.entries.is_empty() {
            c.entries = tail;
            return;
        }
        let mut merged = Vec::with_capacity(c.entries.len() + tail.len());
        let mut fif = tail.into_iter().peekable();
        let mut old = std::mem::take(&mut c.entries).into_iter().peekable();
        loop {
            match (old.peek(), fif.peek()) {
                (Some(o), Some(f)) if f.0 < o.0 || (f.0 == o.0 && f.1 < o.1) => {
                    merged.push(fif.next().expect("peeked"));
                }
                (Some(_), _) => merged.push(old.next().expect("peeked")),
                (None, Some(_)) => merged.push(fif.next().expect("peeked")),
                (None, None) => break,
            }
        }
        c.entries = merged;
    }

    /// Try to populate the cache for `date` from a valid sidecar
    /// (disk sources without overlays only). Returns whether an
    /// entry is now present. No cache lock is held during file IO.
    fn try_load_sidecar(
        &self,
        handle: &TableHandle,
        date: Date,
        schema: &[ColumnDef],
        source: &PartitionSource<'_>,
        _dict: &SymSnapshot,
    ) -> bool {
        let _ = handle;
        let PartitionSource::Disk {
            partition, deleted, ..
        } = source
        else {
            return false;
        };
        if deleted.is_some() || partition.updated_state().is_some() {
            return false;
        }
        // Grouped-symbol indexes are served by `.gidx` (verified in
        // `Partition::group_index`), never by entry sidecars.
        if self.is_grouped_symbol(schema) {
            return false;
        }
        if self.def.column_indexes(schema).is_none() {
            return false;
        }
        let Some(base) = Self::fingerprint_disk(source) else {
            return false;
        };
        // Issue #560 round 2: the v3 header stamp binds this exact
        // directory/index/generation and is verified inside
        // `load_sidecar`; a foreign sidecar falls back to the
        // background rebuild below.
        let Some((covered, entries)) = self.load_sidecar(
            partition,
            schema,
            &partition.generation_name(),
            source.row_count(),
        ) else {
            return false;
        };
        let mut cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        cache.entry(date).or_insert(PartitionCache {
            base,
            rows: covered,
            entries,
            tail: Vec::new(),
            tail_sorted: 0,
        });
        self.ready
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(date);
        true
    }

    /// Ensure the cache entry for `date` covers `source` (tail
    /// extension for pure appends; stale entries dropped; sidecar
    /// load attempted when absent), then run `search` under the
    /// cache lock. When `materialize` is set the tail is merged
    /// into the sorted run first (query path); otherwise the tail
    /// stays as sorted prefix + bounded unsorted suffix (write-path
    /// membership checks consolidate/merge only geometrically).
    /// Returns `None` when no
    /// faithful entries are available (not built yet — the caller
    /// schedules a background build and falls back to a scan).
    fn with_entries<R>(
        &self,
        handle: &TableHandle,
        date: Date,
        schema: &[ColumnDef],
        source: &PartitionSource<'_>,
        col_indexes: &[usize],
        dict: &SymSnapshot,
        materialize: bool,
        search: impl FnOnce(&PartitionCache) -> R,
    ) -> Option<R> {
        let base = Self::fingerprint(handle, source)?;
        let rows = source.row_count();
        // Fast path + stale-drop under the lock; absent/stale
        // falls through to a lock-free sidecar load attempt.
        let have = {
            let mut cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
            match cache.get_mut(&date) {
                Some(c) if c.base == base && c.rows <= rows => true,
                Some(_) => {
                    cache.remove(&date);
                    self.ready
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .remove(&date);
                    false
                }
                None => false,
            }
        };
        // The sidecar load inserts under the cache lock; the
        // fingerprint could in principle differ if a concurrent
        // publish raced us — re-validate below via base check.
        if !have && !self.try_load_sidecar(handle, date, schema, source, dict) {
            return None;
        }
        let mut cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        let c = cache.get_mut(&date)?;
        if c.base != base || c.rows > rows {
            // Raced stale entry (or a sidecar for another base):
            // drop and report not-ready; the background builder
            // (scheduled by the caller) will rebuild faithfully.
            cache.remove(&date);
            return None;
        }
        if c.rows < rows {
            // Pure append under an unchanged base: encode only the
            // new segment into the unsorted tail (cheap; writes
            // never merge).
            let Some(fresh) = Self::encode_range(schema, source, col_indexes, dict, c.rows, rows)
            else {
                // A failed encode (unfaithful slice) must not
                // silently truncate coverage: the snapshot cannot be
                // indexed faithfully.
                cache.remove(&date);
                return None;
            };
            c.tail.extend(fresh);
            c.rows = rows;
        }
        if materialize {
            Self::merge_tail(c);
        } else {
            // Write path: keep the tail as sorted-prefix + bounded
            // unsorted suffix. Consolidate a long suffix into the
            // prefix (sort suffix, merge runs), and merge into the
            // main run only geometrically — a single-row probe must
            // never re-materialise the whole sorted run.
            if c.tail.len() - c.tail_sorted > SUFFIX_CONSOLIDATE_AT {
                c.tail[c.tail_sorted..].sort();
                if c.tail_sorted > 0 {
                    let suffix = c.tail.split_off(c.tail_sorted);
                    let mut prefix = std::mem::take(&mut c.tail).into_iter().peekable();
                    let merged_cap = prefix.len() + suffix.len();
                    let mut merged = Vec::with_capacity(merged_cap);
                    // Both runs are sorted; move entries out of the
                    // owned vecs (no key clones).
                    let mut suf_owned = suffix.into_iter().peekable();
                    loop {
                        match (prefix.peek(), suf_owned.peek()) {
                            (Some(p), Some(s)) if s.0 < p.0 || (s.0 == p.0 && s.1 < p.1) => {
                                merged.push(suf_owned.next().expect("peeked"));
                            }
                            (Some(_), _) => merged.push(prefix.next().expect("peeked")),
                            (None, Some(_)) => merged.push(suf_owned.next().expect("peeked")),
                            (None, None) => break,
                        }
                    }
                    c.tail = merged;
                }
                c.tail_sorted = c.tail.len();
            }
            let merge_at = (c.entries.len() / 8).max(MAIN_MERGE_MIN_TAIL);
            if c.tail.len() > merge_at {
                Self::merge_tail(c);
            }
        }
        Some(search(c))
    }

    /// Whether any of `keys` (order-encoded full index keys,
    /// sorted ascending — the batch callers sort once) is present
    /// in `date`'s partition, or `None` when the partition is not
    /// ready (caller falls back to a scan-based check or schedules
    /// a build). Searches the sorted main run and the sorted tail
    /// prefix with galloping/merge probes and the bounded unsorted
    /// tail suffix by scan or one hash-set per call.
    pub(crate) fn contains_keys<K: AsRef<[u8]>>(
        &self,
        handle: &TableHandle,
        date: Date,
        schema: &[ColumnDef],
        source: &PartitionSource<'_>,
        col_indexes: &[usize],
        dict: &SymSnapshot,
        keys: &[K],
        cancel: Option<&super::cancel::CancelToken>,
    ) -> Option<bool> {
        if keys.is_empty() {
            return Some(false);
        }
        // `None` from the search means "cancelled while probing"
        // (indistinguishable from not-ready here; every caller
        // re-checks its token on the `None` arm before falling back).
        let cancelled = std::cell::Cell::new(false);
        let found = self.with_entries(
            handle,
            date,
            schema,
            source,
            col_indexes,
            dict,
            false,
            |c: &PartitionCache| {
                match contains_in_sorted_run(&c.entries, keys, cancel) {
                    Some(true) => return true,
                    Some(false) => {}
                    None => {
                        cancelled.set(true);
                        return false;
                    }
                }
                let (sorted_tail, suffix) = c.tail.split_at(c.tail_sorted);
                match contains_in_sorted_run(sorted_tail, keys, cancel) {
                    Some(true) => return true,
                    Some(false) => {}
                    None => {
                        cancelled.set(true);
                        return false;
                    }
                }
                if suffix.is_empty() {
                    return false;
                }
                if super::cancel::check_token(cancel).is_err() {
                    cancelled.set(true);
                    return false;
                }
                if keys.len() <= 8 {
                    keys.iter()
                        .any(|k| suffix.iter().any(|(ek, _)| ek.as_slice() == k.as_ref()))
                } else {
                    let set: HashSet<&[u8]> = suffix.iter().map(|(k, _)| k.as_slice()).collect();
                    keys.iter().any(|k| set.contains(k.as_ref()))
                }
            },
        )?;
        if cancelled.get() {
            return None;
        }
        Some(found)
    }
}

/// Whether any sorted `keys` batch key occurs in a sorted entry
/// run. Dense batches merge-scan both runs once; sparse batches
/// gallop from the previous hit position (keys are ascending, so
/// the lower bound only moves forward). `None` = cancelled
/// mid-probe (the caller re-checks its token and fails the
/// statement; a membership answer must never be guessed).
fn contains_in_sorted_run<K: AsRef<[u8]>>(
    entries: &[(Vec<u8>, u32)],
    keys: &[K],
    cancel: Option<&super::cancel::CancelToken>,
) -> Option<bool> {
    if entries.is_empty() || keys.is_empty() {
        return Some(false);
    }
    if keys.len() > 64 && keys.len() > entries.len() / 64 {
        let (mut i, mut j) = (0usize, 0usize);
        while i < entries.len() && j < keys.len() {
            if i & 8191 == 0 && super::cancel::check_token(cancel).is_err() {
                return None;
            }
            match entries[i].0.as_slice().cmp(keys[j].as_ref()) {
                std::cmp::Ordering::Less => i += 1,
                std::cmp::Ordering::Equal => return Some(true),
                std::cmp::Ordering::Greater => j += 1,
            }
        }
        return Some(false);
    }
    let mut cursor = 0usize;
    for (ki, key) in keys.iter().enumerate() {
        if ki & 1023 == 0 && super::cancel::check_token(cancel).is_err() {
            return None;
        }
        cursor = lower_bound_from(entries, key.as_ref(), cursor);
        if cursor < entries.len() && entries[cursor].0.as_slice() == key.as_ref() {
            return Some(true);
        }
    }
    Some(false)
}

/// First index `>= key` in `entries`, searching from `start`
/// (invariant: `entries[..start]` are all `< key`, valid because
/// batch keys arrive ascending and the cursor is the previous
/// lower bound). Exponential gallop + binary search in the window.
fn lower_bound_from(entries: &[(Vec<u8>, u32)], key: &[u8], start: usize) -> usize {
    let mut lo = start.min(entries.len());
    let mut step = 1usize;
    while lo + step < entries.len() && entries[lo + step].0.as_slice() < key {
        lo += step;
        step = step.saturating_mul(2);
    }
    let hi = (lo + step).min(entries.len());
    lo + entries[lo..hi].partition_point(|(k, _)| k.as_slice() < key)
}

/// First index whose key is `>= bound`.
fn lower_bound(entries: &[(Vec<u8>, u32)], bound: &[u8]) -> usize {
    entries.partition_point(|(k, _)| k.as_slice() < bound)
}

/// First index whose key is `> bound`.
fn upper_bound(entries: &[(Vec<u8>, u32)], bound: &[u8]) -> usize {
    entries.partition_point(|(k, _)| k.as_slice() <= bound)
}

/// First index whose key is neither `< bound` nor prefixed by it
/// (the end of a prefix-equality window).
fn prefix_end(entries: &[(Vec<u8>, u32)], prefix: &[u8]) -> usize {
    entries.partition_point(|(k, _)| k.as_slice() < prefix || k.starts_with(prefix))
}

// ---------------------------------------------------------------------------
// Conjunct parsing → candidate positions
// ---------------------------------------------------------------------------

/// Per-column predicate facts extracted from WHERE conjuncts.
#[derive(Default)]
struct ColBounds {
    eq: Option<Value>,
    in_list: Option<Vec<Value>>,
    lo: Option<(Value, bool)>, // (value, inclusive)
    hi: Option<(Value, bool)>,
    impossible: bool,
}

/// Normalized `column <op> const` for one binary conjunct, with the
/// operator flipped when the constant is on the left. `None` when
/// neither side is the plain column or the other side is not a
/// constant.
fn normalized_cmp(
    op: &BinaryOp,
    left: &Expr,
    right: &Expr,
    dict: &SymSnapshot,
    now_ns: i64,
) -> Option<(usize, BinaryOp, Value)> {
    let col = |e: &Expr| match e {
        Expr::Column { idx, .. } => Some(*idx),
        _ => None,
    };
    if let Some(idx) = col(left) {
        if let Some(v) = super::exec::const_value(right, dict, now_ns) {
            return Some((idx, *op, v));
        }
    }
    if let Some(idx) = col(right) {
        if let Some(v) = super::exec::const_value(left, dict, now_ns) {
            let flipped = match op {
                BinaryOp::Gt => BinaryOp::Lt,
                BinaryOp::Lt => BinaryOp::Gt,
                BinaryOp::GtEq => BinaryOp::LtEq,
                BinaryOp::LtEq => BinaryOp::GtEq,
                other => *other,
            };
            return Some((idx, flipped, v));
        }
    }
    None
}

/// Normalize a predicate constant to the storage representation of
/// `def`'s column, or `None` when the constant's type cannot take
/// part in an exact bound (the caller then drops the bound and the
/// planner falls back to a scan — never a wrong answer). The
/// planner coerces text literals and numeric-vs-float pairs, but
/// not e.g. an integer literal against a DOUBLE column
/// (`px = 7`), whose storage encoding (`[3]…`) differs from the
/// literal's (`[2]…`); without this step the seek would miss rows.
/// Conversions are accepted only when lossless, so range bounds
/// stay exact. The timestamp family (Timestamp/Date/Time/
/// TimestampTz) shares one encoding, so only the nanoseconds —
/// and, for DATE/TIME columns, the variant — are pinned.
fn normalize_const(val: Value, def: &ColumnDef) -> Option<Value> {
    use crate::types::ColumnType as CT;
    match def.ty {
        CT::Bool => match val {
            Value::Bool(_) => Some(val),
            _ => None,
        },
        CT::Short | CT::Int | CT::Long => match val {
            Value::Long(_) => Some(val),
            Value::Float(f)
                if f.fract() == 0.0 && f >= i64::MIN as f64 && f < -(i64::MIN as f64) =>
            {
                Some(Value::Long(f as i64))
            }
            _ => None,
        },
        CT::Real | CT::Float => match val {
            Value::Float(_) => Some(val),
            Value::Long(n) if n.abs() < (1i64 << 53) => Some(Value::Float(n as f64)),
            _ => None,
        },
        CT::Symbol => match val {
            Value::Text(_) => Some(val),
            _ => None,
        },
        CT::Timestamp => {
            if def.is_date() {
                match val {
                    Value::Date(_) => Some(val),
                    Value::Text(s) => super::value::parse_date_ns(&s).ok().map(Value::Date),
                    _ => None,
                }
            } else if def.is_time() {
                match val {
                    Value::Time(_) => Some(val),
                    Value::Text(s) => super::value::parse_time_ns(&s).ok().map(Value::Time),
                    _ => None,
                }
            } else if def.is_timestamptz() {
                match val {
                    Value::TimestampTz(_) | Value::Timestamp(_) | Value::Date(_) => Some(val),
                    Value::Text(s) => {
                        super::value::parse_timestamptz_ns(&s, super::tz::current_zone())
                            .ok()
                            .map(Value::TimestampTz)
                    }
                    _ => None,
                }
            } else {
                match val {
                    Value::Timestamp(_) | Value::Date(_) | Value::TimestampTz(_) => Some(val),
                    Value::Text(s) => super::value::parse_timestamp_ns(&s)
                        .ok()
                        .map(Value::Timestamp),
                    _ => None,
                }
            }
        }
        CT::Numeric => match val {
            Value::Numeric(_) => Some(val),
            Value::Long(n) => Some(Value::Numeric(Decimal::from_i64(n))),
            Value::Text(s) => Decimal::parse(&s).ok().map(Value::Numeric),
            _ => None,
        },
        CT::Uuid => match val {
            Value::Uuid(_) => Some(val),
            _ => None,
        },
    }
}

/// Extract per-schema-column bounds from `conjuncts`. Non-constant
/// or NULL comparisons are ignored (they simply do not bound the
/// search); contradictory equalities mark the column impossible.
/// Constants are normalized to each column's storage type (see
/// [`normalize_const`]); a conjunct whose constant cannot be
/// normalized exactly drops its bound.
fn collect_bounds(
    conjuncts: &[Expr],
    schema: &[ColumnDef],
    dict: &SymSnapshot,
    now_ns: i64,
) -> Vec<ColBounds> {
    let mut bounds: Vec<ColBounds> = schema.iter().map(|_| ColBounds::default()).collect();
    for conjunct in conjuncts {
        match conjunct {
            Expr::Binary {
                op, left, right, ..
            } => {
                let Some((idx, op, val)) = normalized_cmp(op, left, right, dict, now_ns) else {
                    continue;
                };
                if val.is_null() {
                    continue; // UNKNOWN for every row: never a bound
                }
                let Some(val) = bounds
                    .get(idx)
                    .and_then(|_| normalize_const(val, &schema[idx]))
                else {
                    continue; // type cannot bound exactly — scan instead
                };
                let Some(b) = bounds.get_mut(idx) else {
                    continue;
                };
                match op {
                    BinaryOp::Eq => match &b.eq {
                        None => b.eq = Some(val),
                        Some(prev) => {
                            if encode_ordered_key(std::slice::from_ref(prev))
                                != encode_ordered_key(std::slice::from_ref(&val))
                            {
                                b.impossible = true;
                            }
                        }
                    },
                    BinaryOp::Gt => {
                        let cand = (val, false);
                        if b.lo.as_ref().is_none_or(|_| {
                            encode_ordered_key(std::slice::from_ref(&cand.0))
                                >= encode_ordered_key(std::slice::from_ref(
                                    &b.lo.as_ref().unwrap().0,
                                ))
                        }) {
                            b.lo = Some(cand);
                        }
                    }
                    BinaryOp::GtEq => {
                        let cand = (val, true);
                        if b.lo.as_ref().is_none_or(|_| {
                            encode_ordered_key(std::slice::from_ref(&cand.0))
                                >= encode_ordered_key(std::slice::from_ref(
                                    &b.lo.as_ref().unwrap().0,
                                ))
                        }) {
                            b.lo = Some(cand);
                        }
                    }
                    BinaryOp::Lt => {
                        let cand = (val, false);
                        if b.hi.as_ref().is_none_or(|_| {
                            encode_ordered_key(std::slice::from_ref(&cand.0))
                                <= encode_ordered_key(std::slice::from_ref(
                                    &b.hi.as_ref().unwrap().0,
                                ))
                        }) {
                            b.hi = Some(cand);
                        }
                    }
                    BinaryOp::LtEq => {
                        let cand = (val, true);
                        if b.hi.as_ref().is_none_or(|_| {
                            encode_ordered_key(std::slice::from_ref(&cand.0))
                                <= encode_ordered_key(std::slice::from_ref(
                                    &b.hi.as_ref().unwrap().0,
                                ))
                        }) {
                            b.hi = Some(cand);
                        }
                    }
                    _ => {}
                }
            }
            Expr::InList {
                expr,
                list,
                negated: false,
            } => {
                let Expr::Column { idx, .. } = expr.as_ref() else {
                    continue;
                };
                let mut values: Vec<Value> = Vec::new();
                let mut usable = true;
                for elem in list {
                    match super::exec::const_value(elem, dict, now_ns) {
                        Some(v) if !v.is_null() => match normalize_const(v, &schema[*idx]) {
                            Some(v) => values.push(v),
                            None => {
                                usable = false;
                                break;
                            }
                        },
                        Some(_) => {}
                        None => {
                            usable = false;
                            break;
                        }
                    }
                }
                if usable {
                    if let Some(b) = bounds.get_mut(*idx) {
                        b.in_list = Some(values);
                    }
                }
            }
            Expr::Between {
                expr,
                low,
                high,
                negated: false,
            } => {
                let Expr::Column { idx, .. } = expr.as_ref() else {
                    continue;
                };
                let (Some(lo), Some(hi)) = (
                    super::exec::const_value(low, dict, now_ns),
                    super::exec::const_value(high, dict, now_ns),
                ) else {
                    continue;
                };
                if lo.is_null() || hi.is_null() {
                    continue;
                }
                let (Some(lo), Some(hi)) = (
                    normalize_const(lo, &schema[*idx]),
                    normalize_const(hi, &schema[*idx]),
                ) else {
                    continue;
                };
                if let Some(b) = bounds.get_mut(*idx) {
                    b.lo = Some((lo, true));
                    b.hi = Some((hi, true));
                }
            }
            _ => {}
        }
    }
    bounds
}

/// Cartesian product of per-column candidate values (eq is a
/// singleton, IN its list), capped — returns `None` past the cap
/// so pathological IN lists decline to a scan.
fn value_combinations(per_col: &[Vec<Value>], cap: usize) -> Option<Vec<Vec<Value>>> {
    let mut combos: Vec<Vec<Value>> = vec![Vec::new()];
    for col in per_col {
        if col.is_empty() {
            return Some(Vec::new());
        }
        if combos.len().saturating_mul(col.len()) > cap {
            return None;
        }
        let mut next: Vec<Vec<Value>> = Vec::with_capacity(combos.len() * col.len());
        for combo in &combos {
            for v in col {
                let mut c = combo.clone();
                c.push(v.clone());
                next.push(c);
            }
        }
        combos = next;
    }
    Some(combos)
}

/// Candidate positions for one index under `bounds` (aligned with
/// the schema), or `None` when the conjuncts cannot bound it.
/// On success the positions are a superset of the matching rows
/// (the executor re-evaluates the full WHERE), sorted, deduplicated,
/// and already gate-checked by the caller.
fn def_positions(
    col_indexes: &[usize],
    bounds: &[ColBounds],
    entries: &[(Vec<u8>, u32)],
) -> Option<Vec<u32>> {
    let cols_bounds: Vec<&ColBounds> = col_indexes.iter().map(|&i| &bounds[i]).collect();
    if cols_bounds.iter().any(|b| b.impossible) {
        return Some(Vec::new());
    }
    // Longest eq/IN prefix.
    let mut prefix_len = 0usize;
    for b in &cols_bounds {
        if b.eq.is_some() || b.in_list.is_some() {
            prefix_len += 1;
        } else {
            break;
        }
    }
    let range_col = if prefix_len < cols_bounds.len() {
        let b = cols_bounds[prefix_len];
        (b.lo.is_some() || b.hi.is_some()).then_some(prefix_len)
    } else {
        None
    };
    if prefix_len == 0 && range_col.is_none() {
        return None;
    }
    // A standalone range (no prefix) is only sound on a
    // single-column index: on a multi-column index the leading
    // column is unconstrained, so its interval is meaningless.
    if prefix_len == 0 && cols_bounds.len() != 1 {
        return None;
    }
    if let Some(rc) = range_col {
        let b = cols_bounds[rc];
        let bad = [&b.lo, &b.hi]
            .iter()
            .filter_map(|o| o.as_ref())
            .any(|(v, _)| !range_usable(v));
        if bad {
            return None;
        }
    }
    // Prefix value combinations (eq = singleton).
    let per_col: Vec<Vec<Value>> = (0..prefix_len)
        .map(|i| match (&cols_bounds[i].eq, &cols_bounds[i].in_list) {
            (Some(v), _) => vec![v.clone()],
            (None, Some(list)) => list.clone(),
            (None, None) => Vec::new(),
        })
        .collect();
    let combos = value_combinations(&per_col, 8192)?;
    let mut positions: Vec<u32> = Vec::new();
    let push_window = |positions: &mut Vec<u32>, start: usize, end: usize| {
        for &(_, pos) in entries.get(start..end).unwrap_or(&[]) {
            positions.push(pos);
        }
    };
    for combo in &combos {
        let prefix = encode_ordered_key(combo);
        match range_col {
            None => {
                let (s, e) = (lower_bound(entries, &prefix), prefix_end(entries, &prefix));
                push_window(&mut positions, s, e);
            }
            Some(rc) => {
                let b = &cols_bounds[rc];
                let (start, end) = match (&b.lo, &b.hi) {
                    (Some((lo, lo_inc)), Some((hi, hi_inc))) => {
                        let mut lo_bytes = prefix.clone();
                        encode_ordered_component(&mut lo_bytes, lo);
                        let mut hi_bytes = prefix.clone();
                        encode_ordered_component(&mut hi_bytes, hi);
                        let s = if *lo_inc {
                            lower_bound(entries, &lo_bytes)
                        } else {
                            upper_bound(entries, &lo_bytes)
                        };
                        let e = if *hi_inc {
                            prefix_end(entries, &hi_bytes)
                        } else {
                            lower_bound(entries, &hi_bytes)
                        };
                        (s, e)
                    }
                    (Some((lo, lo_inc)), None) => {
                        let mut lo_bytes = prefix.clone();
                        encode_ordered_component(&mut lo_bytes, lo);
                        let s = if *lo_inc {
                            lower_bound(entries, &lo_bytes)
                        } else {
                            upper_bound(entries, &lo_bytes)
                        };
                        // Stop at the end of the equality-prefix block
                        // (for a single-column index the prefix is empty
                        // and this is the whole run).
                        (s, prefix_end(entries, &prefix))
                    }
                    (None, Some((hi, hi_inc))) => {
                        let mut hi_bytes = prefix.clone();
                        encode_ordered_component(&mut hi_bytes, hi);
                        let e = if *hi_inc {
                            prefix_end(entries, &hi_bytes)
                        } else {
                            lower_bound(entries, &hi_bytes)
                        };
                        (lower_bound(entries, &prefix), e)
                    }
                    (None, None) => unreachable!("range_col implies a bound"),
                };
                if end > start {
                    push_window(&mut positions, start, end);
                }
            }
        }
    }
    positions.sort_unstable();
    positions.dedup();
    Some(positions)
}

/// The index access path EXPLAIN reports. Derived from the *same*
/// decision the executor makes ([`secondary_seek_decision`]), so a plan
/// can never name an index whose selectivity gate declined and always
/// names the index execution will actually seek through.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ExplainIndex {
    /// Plain sequential scan: no index will be used.
    None,
    /// A usable index is not built yet: `(index … building)`.
    Building(String),
    /// The index whose gate passed: `Index Scan using … (ready)`.
    Scan(String),
}

/// Read-only outcome of probing the registered secondary indexes for
/// one partition. `seek` is the first index (in registration order)
/// whose candidate positions pass the ≤10% selectivity gate — exactly
/// the index the executor seeks through. `misses` are the indexes
/// probed before a seek was found whose entries were not ready *or*
/// could not bound the conjuncts: the executor has always scheduled a
/// background build for either case. `building` is the subset of
/// misses that are genuinely usable (leading column bounded), which is
/// the only case EXPLAIN should annotate with `(index … building)`.
pub(crate) struct SeekDecision {
    pub seek: Option<(Arc<SecondaryIndex>, Vec<u32>)>,
    pub misses: Vec<Arc<SecondaryIndex>>,
    pub building: Vec<Arc<SecondaryIndex>>,
}

/// The single decision shared by EXPLAIN and the executor: which
/// registered non-symbol index (if any) will actually be sought for
/// `conjuncts` on partition `date`, using the very same cheap
/// binary-search probe over the index cache that execution uses (never
/// a separate heuristic). No counters and no background builds are
/// touched here — the executor's wrapper records the seek and schedules
/// any missing builds; EXPLAIN calls this read-only to name the access
/// path. Single-column SYMBOL indexes are skipped: the grouped-symbol
/// branch (`.gidx`) serves those with positions in storage order.
pub(crate) fn secondary_seek_decision(
    engine: &crate::Engine,
    handle: &TableHandle,
    date: Date,
    schema: &[ColumnDef],
    source: &PartitionSource<'_>,
    conjuncts: &[Expr],
    dict: &SymSnapshot,
    now_ns: i64,
) -> SeekDecision {
    let mut out = SeekDecision {
        seek: None,
        misses: Vec::new(),
        building: Vec::new(),
    };
    let indexes = engine.indexes_for_table(handle.name());
    if indexes.is_empty() || conjuncts.is_empty() {
        return out;
    }
    let rows = source.row_count();
    if rows == 0 {
        return out;
    }
    let mut bounds = collect_bounds(conjuncts, schema, dict, now_ns);
    // Distinct encodings per IN list so duplicate literals do not
    // produce duplicate windows (positions are deduped anyway; this
    // only bounds work).
    for b in &mut bounds {
        if let Some(list) = &mut b.in_list {
            let mut seen: HashSet<Vec<u8>> = HashSet::new();
            list.retain(|v| seen.insert(encode_ordered_key(std::slice::from_ref(v))));
            if list.len() > 8192 {
                b.in_list = None;
            }
        }
    }
    for index in &indexes {
        let def = &index.def;
        let Some(col_indexes) = def.column_indexes(schema) else {
            continue;
        };
        if col_indexes.len() == 1 && schema[col_indexes[0]].ty == ColumnType::Symbol {
            continue; // grouped-symbol branch serves these
        }
        let found = index.with_entries(
            handle,
            date,
            schema,
            source,
            &col_indexes,
            dict,
            true,
            |c: &PartitionCache| def_positions(&col_indexes, &bounds, &c.entries),
        );
        let Some(positions) = found.flatten() else {
            // Not built yet (or stale), or no bound on this index's
            // columns. The executor schedules a build for either case;
            // EXPLAIN only reports "building" for a usable index. Keep
            // the usability check off the successful-seek path so seeks
            // do no extra work.
            out.misses.push(Arc::clone(index));
            if def_usable_for_explain(def, schema, conjuncts, dict, now_ns) {
                out.building.push(Arc::clone(index));
            }
            continue;
        };
        // Selectivity gate (same 10% rule as the grouped branch).
        if positions.len().saturating_mul(10) <= rows {
            out.seek = Some((Arc::clone(index), positions));
            return out;
        }
    }
    out
}

/// Executor wrapper around the shared decision: replay the build side
/// effects execution has always performed, record the seek in
/// `pg_stat_user_indexes`, and hand the candidate positions back. The
/// query decision itself lives in [`secondary_seek_decision`] so EXPLAIN
/// and execution can never disagree.
pub(crate) fn secondary_positions(
    engine: &crate::Engine,
    handle: &TableHandle,
    date: Date,
    schema: &[ColumnDef],
    source: &PartitionSource<'_>,
    conjuncts: &[Expr],
    dict: &SymSnapshot,
    now_ns: i64,
) -> Option<Vec<u32>> {
    let decision = secondary_seek_decision(
        engine, handle, date, schema, source, conjuncts, dict, now_ns,
    );
    for index in &decision.misses {
        index.spawn_build_date(handle, date, engine.symbol_snapshot());
    }
    match decision.seek {
        Some((index, positions)) => {
            index.idx_scans.fetch_add(1, Ordering::Relaxed);
            index
                .idx_tup_read
                .fetch_add(positions.len() as u64, Ordering::Relaxed);
            Some(positions)
        }
        None => None,
    }
}

/// Whether any conjunct can bound `def`'s leading column — the
/// EXPLAIN-time usability test (no data access).
pub(crate) fn def_usable_for_explain(
    def: &IndexDef,
    schema: &[ColumnDef],
    conjuncts: &[Expr],
    dict: &SymSnapshot,
    now_ns: i64,
) -> bool {
    let Some(col_indexes) = def.column_indexes(schema) else {
        return false;
    };
    let Some(&first) = col_indexes.first() else {
        return false;
    };
    let bounds = collect_bounds(conjuncts, schema, dict, now_ns);
    let b = &bounds[first];
    if b.eq.is_some() || b.in_list.is_some() {
        return true;
    }
    // A standalone range bounds the search only on a single-column
    // index (mirrors `def_positions`), and only on orderable types.
    col_indexes.len() == 1
        && (b.lo.is_some() || b.hi.is_some())
        && [&b.lo, &b.hi]
            .iter()
            .filter_map(|o| o.as_ref())
            .all(|(v, _)| range_usable(v))
}

/// EXPLAIN's view of the executor's index choice. Probes the same
/// partitions through the same cheap index cache the executor uses, so
/// the plan can never claim an index whose selectivity gate declined,
/// and names the same index that execution seeks through. Read-only:
/// no counters are touched and no background builds are scheduled.
pub(crate) fn explain_index_decision(
    engine: &crate::Engine,
    table: &str,
    schema: &[ColumnDef],
    conjuncts: &[Expr],
    dict: &SymSnapshot,
    now_ns: i64,
) -> ExplainIndex {
    let Ok(handle) = engine.lookup_table(table) else {
        return ExplainIndex::None;
    };
    let mut scan: Option<String> = None;
    let mut building: Option<String> = None;
    let mut probe = |date: Date, source: &PartitionSource<'_>| {
        if scan.is_some() {
            return;
        }
        let decision = secondary_seek_decision(
            engine, &handle, date, schema, source, conjuncts, dict, now_ns,
        );
        if let Some((index, _)) = decision.seek {
            scan = Some(index.def.name.clone());
            return;
        }
        if building.is_none() {
            building = decision.building.first().map(|i| i.def.name.clone());
        }
    };
    if handle.is_in_memory() {
        if let Some(guard) = handle.mem_guard() {
            for date in dates_of(&handle) {
                let Some(cols) = guard.get(&date) else {
                    continue;
                };
                let rows = cols.first().map_or(0, |c| c.len());
                if rows == 0 {
                    continue;
                }
                probe(
                    date,
                    &PartitionSource::Mem {
                        columns: cols,
                        row_count: rows,
                    },
                );
            }
        }
    } else if let Ok(dates) = handle.list_dates() {
        for date in dates {
            let Ok(snap) = handle.disk_snapshot(date) else {
                continue;
            };
            if snap.row_count == 0 {
                continue;
            }
            probe(
                date,
                &PartitionSource::Disk {
                    partition: &snap.partition,
                    row_count: snap.row_count,
                    deleted: snap.deleted.clone(),
                },
            );
        }
    }
    if let Some(name) = scan {
        ExplainIndex::Scan(name)
    } else if let Some(name) = building {
        ExplainIndex::Building(name)
    } else {
        ExplainIndex::None
    }
}

// ---------------------------------------------------------------------------
// Index-accelerated UNIQUE membership
// ---------------------------------------------------------------------------

/// Order-encoded index key of the `idxs` components of a
/// schema-aligned `row`, or `None` when any component is NULL
/// (exempt from UNIQUE) or missing.
pub(crate) fn ordered_key_of(row: &[Value], idxs: &[usize]) -> Option<Vec<u8>> {
    if has_null_component(row, idxs) {
        return None;
    }
    let mut out = Vec::with_capacity(idxs.len() * 8);
    for &i in idxs {
        encode_ordered_component(&mut out, &row[i]);
    }
    Some(out)
}

/// Live order-encoded keys of `def`'s columns in `table`, sorted
/// ascending, scanned through the SELECT executor (tombstones /
/// UPDATE patches already applied), skipping NULL-component rows.
/// The scan fallback for batch UNIQUE checks (index not ready yet).
pub(crate) fn existing_ordered_keys(
    engine: &crate::Engine,
    table: &str,
    def: &IndexDef,
) -> Result<Vec<Vec<u8>>> {
    let schema_cols = def.columns.to_vec();
    let rows = super::keyed::scan_rows(engine, table, &schema_cols)?;
    // `scan_rows` returns rows in `def.columns` order; encode with
    // positional indexes over that projection.
    let idxs: Vec<usize> = (0..def.columns.len()).collect();
    let mut keys: Vec<Vec<u8>> = rows
        .iter()
        .filter_map(|row| ordered_key_of(row, &idxs))
        .collect();
    // Charge the materialised key set to the statement budget like
    // every other retained structure (MED-1): key bytes plus a
    // per-key ownership overhead. A no-op when no statement guard
    // is installed on this thread (background builds, library
    // callers outside `execute`).
    let bytes: u64 = keys
        .iter()
        .map(|k| k.len() as u64 + UNIQUE_KEY_OVERHEAD_BYTES)
        .sum();
    super::mem_budget::charge(bytes)?;
    keys.sort();
    Ok(keys)
}

/// Per-key ownership overhead estimate used when charging index
/// key materialisations (Vec header/allocation + hash-set slot).
pub(crate) const UNIQUE_KEY_OVERHEAD_BYTES: u64 = 56;

/// Whether two ascending key slices share any key (merge scan),
/// with periodic cancellation checks: `Err` is the statement's
/// cancellation error, never a guessed `false`.
pub(crate) fn sorted_sets_intersect_cancel<K: AsRef<[u8]>, L: AsRef<[u8]>>(
    a: &[K],
    b: &[L],
    cancel: Option<&super::cancel::CancelToken>,
) -> Result<bool> {
    let (mut i, mut j) = (0usize, 0usize);
    while i < a.len() && j < b.len() {
        if (i + j) & 8191 == 0 {
            super::cancel::check_token(cancel)?;
        }
        match a[i].as_ref().cmp(b[j].as_ref()) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Equal => return Ok(true),
            std::cmp::Ordering::Greater => j += 1,
        }
    }
    Ok(false)
}

/// Encode one key component straight from a typed column vector
/// (mirrors `keyed::column_data_rows` sentinel semantics exactly,
/// without materialising [`Value`] rows or cloning strings).
/// `Ok(false)` means NULL component (row exempt from UNIQUE).
fn encode_column_component(
    out: &mut Vec<u8>,
    def: &ColumnDef,
    col: &ColumnData,
    row: usize,
    symbols: &SymSnapshot,
) -> Result<bool> {
    Ok(match (def.ty, col) {
        (ColumnType::Bool, ColumnData::Bool(v)) => match v.get(row) {
            Some(b) => {
                out.push(1);
                out.push(u8::from(*b != 0));
                true
            }
            None => false,
        },
        (ColumnType::Short, ColumnData::Short(v)) => match v.get(row) {
            Some(x) if *x != SHORT_NULL => {
                push_i64_component(out, i64::from(*x));
                true
            }
            _ => false,
        },
        (ColumnType::Int, ColumnData::Int(v)) => match v.get(row) {
            Some(x) if *x != INT_NULL => {
                push_i64_component(out, i64::from(*x));
                true
            }
            _ => false,
        },
        (ColumnType::Long, ColumnData::Long(v)) => match v.get(row) {
            Some(x) if *x != LONG_NULL => {
                push_i64_component(out, *x);
                true
            }
            _ => false,
        },
        (ColumnType::Real, ColumnData::Real(v)) => match v.get(row) {
            Some(x) if !x.is_nan() => {
                push_ordered_float(out, f64::from(*x));
                true
            }
            _ => false,
        },
        (ColumnType::Float, ColumnData::Float(v)) => match v.get(row) {
            Some(x) if !x.is_nan() => {
                push_ordered_float(out, *x);
                true
            }
            _ => false,
        },
        (ColumnType::Symbol, ColumnData::SymbolStr(v)) => match v.get(row) {
            Some(Some(s)) => {
                push_len_prefixed(out, 4, s.as_bytes());
                true
            }
            _ => false,
        },
        (ColumnType::Symbol, ColumnData::Symbol(v)) => {
            let idx = v.get(row).copied().unwrap_or(SYMBOL_NULL);
            if idx == SYMBOL_NULL {
                false
            } else {
                match symbols.get_str(idx) {
                    Some(s) => {
                        push_len_prefixed(out, 4, s.as_bytes());
                        true
                    }
                    None => {
                        return Err(Error::TypeError(format!(
                            "internal: symbol index {idx} in keyed append is unresolvable"
                        )))
                    }
                }
            }
        }
        (ColumnType::Timestamp, ColumnData::Timestamp(v)) => match v.get(row) {
            Some(x) if *x != TIMESTAMP_NULL => {
                push_i64_component(out, *x);
                true
            }
            _ => false,
        },
        (ColumnType::Numeric, ColumnData::Numeric8(v)) => match v.get(row) {
            Some(c) if *c != NUMERIC8_NULL => {
                let d = Decimal::from_coeff8(*c, numeric_scale(def.typmod) as i32);
                push_len_prefixed(out, 5, super::keyed::decimal_key_string(&d).as_bytes());
                true
            }
            _ => false,
        },
        (ColumnType::Numeric, ColumnData::Numeric16(v)) => match v.get(row) {
            Some(c) if *c != NUMERIC16_NULL => {
                let d = Decimal::from_coeff16(*c, numeric_scale(def.typmod) as i32);
                push_len_prefixed(out, 5, super::keyed::decimal_key_string(&d).as_bytes());
                true
            }
            _ => false,
        },
        (ColumnType::Numeric, ColumnData::NumericVar(v)) => match v.get(row) {
            Some(Some(d)) => {
                push_len_prefixed(out, 5, super::keyed::decimal_key_string(d).as_bytes());
                true
            }
            _ => false,
        },
        (ColumnType::Uuid, ColumnData::Uuid(v)) => match v.get(row) {
            Some(u) if *u != UUID_NULL => {
                out.push(6);
                out.extend_from_slice(u.as_bytes());
                true
            }
            _ => false,
        },
        _ => {
            return Err(Error::TypeError(format!(
                "internal: column {:?} type mismatch in keyed append",
                def.name
            )))
        }
    })
}

/// Order-encoded keys of the `idxs` components of every row of one
/// partition's typed `columns` (schema order), skipping
/// NULL-component rows. One allocation per key, no [`Value`]
/// materialisation and no string clones (symbol ids encode from
/// the dictionary snapshot in place).
pub(crate) fn ordered_keys_of_columns(
    schema: &[ColumnDef],
    columns: &[ColumnData],
    idxs: &[usize],
    symbols: &SymSnapshot,
) -> Result<Vec<Vec<u8>>> {
    let nrows = columns.first().map_or(0, ColumnData::len);
    if columns.len() != schema.len() {
        return Err(Error::TypeError(format!(
            "internal: keyed append has {} column vectors for {} schema columns",
            columns.len(),
            schema.len()
        )));
    }
    let mut out: Vec<Vec<u8>> = Vec::with_capacity(nrows);
    for r in 0..nrows {
        let mut key = Vec::with_capacity(idxs.len() * 9);
        let mut null = false;
        for &idx in idxs {
            if !encode_column_component(&mut key, &schema[idx], &columns[idx], r, symbols)? {
                null = true;
                break;
            }
        }
        if !null {
            out.push(key);
        }
    }
    Ok(out)
}

/// Whether any of `keys` (order-encoded full index keys for `def`,
/// sorted ascending) already exists in `handle`'s table, answered
/// from the built index entries (galloping/merge search per
/// partition). `None` when any partition is not ready yet — the
/// caller re-schedules the background build and falls back to the
/// scan-based ordered-key check (never to skipping).
pub(crate) fn index_contains_any<K: AsRef<[u8]>>(
    engine: &crate::Engine,
    handle: &TableHandle,
    def: &IndexDef,
    keys: &[K],
    cancel: Option<&super::cancel::CancelToken>,
) -> Option<bool> {
    if keys.is_empty() {
        return Some(false);
    }
    let arc = engine
        .indexes_for_table(handle.name())
        .into_iter()
        .find(|i| i.def.name == def.name)?;
    let schema = handle.schema();
    let col_indexes = def.column_indexes(schema)?;
    // Grouped-symbol indexes have no entry cache: membership goes
    // through the `.gidx` path in the caller (scan fallback there
    // is the grouped branch's own seek for queries; for UNIQUE we
    // keep the canonical scan fallback by returning None).
    if arc.is_grouped_symbol(schema) {
        return None;
    }
    let dict = engine.symbol_snapshot();
    if handle.is_in_memory() {
        let guard = handle.mem_guard()?;
        for date in dates_of(handle) {
            let Some(cols) = guard.get(&date) else {
                continue;
            };
            let rows = cols.first().map_or(0, |c| c.len());
            let source = PartitionSource::Mem {
                columns: cols,
                row_count: rows,
            };
            match arc.contains_keys(
                handle,
                date,
                schema,
                &source,
                &col_indexes,
                &dict,
                keys,
                cancel,
            ) {
                Some(true) => return Some(true),
                Some(false) => {}
                None => return None,
            }
        }
        return Some(false);
    }
    for date in handle.list_dates().ok()? {
        if super::cancel::check_token(cancel).is_err() {
            return None;
        }
        let snap = handle.disk_snapshot(date).ok()?;
        let source = PartitionSource::Disk {
            partition: &snap.partition,
            row_count: snap.row_count,
            deleted: snap.deleted.clone(),
        };
        match arc.contains_keys(
            handle,
            date,
            schema,
            &source,
            &col_indexes,
            &dict,
            keys,
            cancel,
        ) {
            Some(true) => return Some(true),
            Some(false) => {}
            None => {
                arc.spawn_build_date(handle, date, Arc::clone(&dict));
                return None;
            }
        }
    }
    Some(false)
}

/// UNIQUE check of one UPDATE statement against the built index
/// (see `exec::enforce_unique_update` for the semantics): `pairs`
/// holds per matched row the old/new values of `def`'s columns.
/// Returns `None` when the index is not ready (caller falls back
/// to the scan-based multiset check).
pub(crate) fn update_unique_via_index(
    engine: &crate::Engine,
    handle: &TableHandle,
    def: &IndexDef,
    pairs: &[(Vec<Value>, Vec<Value>)],
) -> Option<Result<()>> {
    let key_of = |vals: &[Value]| -> Option<Vec<u8>> {
        if vals.iter().any(|v| v.is_null()) {
            None
        } else {
            Some(encode_ordered_key(vals))
        }
    };
    let mut old_counts: std::collections::HashMap<Vec<u8>, usize> =
        std::collections::HashMap::new();
    for (old, _) in pairs {
        if let Some(k) = key_of(old) {
            *old_counts.entry(k).or_insert(0) += 1;
        }
    }
    let mut seen: HashSet<Vec<u8>> = HashSet::new();
    let mut to_check: Vec<Vec<u8>> = Vec::new();
    for (_, new) in pairs {
        let Some(k) = key_of(new) else { continue };
        if let Some(c) = old_counts.get_mut(&k) {
            if *c > 0 {
                *c -= 1;
                continue;
            }
        }
        if !seen.insert(k.clone()) {
            return Some(Err(unique_violation_index(def)));
        }
        to_check.push(k);
    }
    to_check.sort();
    // Charge the materialised probe keys like other retained
    // structures (MED-1); a no-op without a statement guard.
    let bytes: u64 = to_check
        .iter()
        .map(|k| k.len() as u64 + UNIQUE_KEY_OVERHEAD_BYTES)
        .sum();
    if let Err(e) = super::mem_budget::charge(bytes) {
        return Some(Err(e));
    }
    match index_contains_any(engine, handle, def, &to_check, None) {
        Some(true) => Some(Err(unique_violation_index(def))),
        Some(false) => Some(Ok(())),
        None => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sql::tz::{IntervalStyle, PgInterval};

    /// #271: ordered index keys for INTERVAL must be byte-identical
    /// under every session `intervalstyle` (a key built at insert
    /// time must be found at lookup time under a different style),
    /// and distinct triples must not collide.
    #[test]
    fn interval_ordered_keys_are_style_independent() {
        let iv = PgInterval {
            months: 14,
            days: 3,
            ns: 14_706_000_000_000,
        };
        let row = [Value::Interval(iv)];
        let mut keys = Vec::new();
        for style in [
            IntervalStyle::Postgres,
            IntervalStyle::SqlStandard,
            IntervalStyle::Iso8601,
            IntervalStyle::PostgresVerbose,
        ] {
            let _g = super::super::tz::enter_interval_style(style);
            keys.push(ordered_key_of(&row, &[0]).expect("non-null key"));
        }
        assert!(
            keys.windows(2).all(|w| w[0] == w[1]),
            "ordered interval keys must not depend on intervalstyle: {keys:?}"
        );
        // Why (changed after #282): equal PostgreSQL totals must
        // share a key even when the triples differ ('1 mon' =
        // '30 days'); before #282 distinct triples were distinct.
        // Genuinely different totals stay distinct, and a trailing
        // column keeps keys unambiguous.
        let mon = [Value::Interval(PgInterval {
            months: 1,
            days: 0,
            ns: 0,
        })];
        let days = [Value::Interval(PgInterval {
            months: 0,
            days: 30,
            ns: 0,
        })];
        assert_eq!(
            ordered_key_of(&mon, &[0]),
            ordered_key_of(&days, &[0]),
            "equal interval totals must produce equal keys (#282)"
        );
        let days31 = [Value::Interval(PgInterval {
            months: 0,
            days: 31,
            ns: 0,
        })];
        assert_ne!(
            ordered_key_of(&mon, &[0]),
            ordered_key_of(&days31, &[0]),
            "different interval totals must produce distinct keys"
        );
        let comp_a = [Value::Interval(iv), Value::Long(1)];
        let comp_b = [Value::Interval(iv), Value::Long(2)];
        assert_ne!(
            ordered_key_of(&comp_a, &[0, 1]),
            ordered_key_of(&comp_b, &[0, 1])
        );
        // Fixed-width component: exactly one leading tag byte plus
        // 16 binary bytes (sign-flipped i128 total) — never styled
        // text. (Was 24 bytes for the raw triple before #282.)
        assert_eq!(keys[0].len(), 17);
        assert_eq!(keys[0][0], 7);
    }
}
