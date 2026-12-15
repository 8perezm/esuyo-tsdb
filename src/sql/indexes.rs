//! Secondary indexes (`CREATE [UNIQUE] INDEX`, see
//! `docs/USER-GUIDE.md`, "Indexes").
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
//!   multi-column indexes) is served by an in-memory per-partition
//!   cache of sorted `(encoded_key, position)` entries. Keys use an
//!   order-preserving encoding (NULL first, sign-flipped integers
//!   BE, total-order floats BE, length-prefixed text), so equality
//!   and IN resolve as prefix ranges and single-column ranges on
//!   orderable types resolve as byte intervals — both by binary
//!   search. Cache validity is a fingerprint of the partition
//!   snapshot (row count + generation/overlay identity), never
//!   blind trust: unchanged fingerprints reuse, pure-append
//!   fingerprints extend, anything else rebuilds from the live
//!   column slices (which already reflect UPDATE overlays). The
//!   executor always re-evaluates the full WHERE over candidates
//!   (the selection's enforced-mask stays all-false), and a ≤10%
//!   selectivity gate declines unselective seeks, so the cache can
//!   only ever be a superset hint — never a correctness input.
//!
//! UNIQUE indexes are enforced by scan-based checks at the write
//! seams (INSERT in `exec::append_partitioned`, COPY accumulation
//! in `CopyTxState`, UPDATE old/new key multisets), skipping rows
//! with a NULL key component (PostgreSQL NULLS DISTINCT semantics).
//! Enforcement runs on the leader before anything is logged;
//! followers apply rows identically and the index definition
//! replicates, so every node converges on the same constraint.
//! The scan-based check is O(table) per writing statement — a
//! documented v1 cost (see USER-GUIDE).

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};

use crate::decimal::Decimal;
use crate::error::{Error, Result};
use crate::types::{
    ColumnDef, ColumnSlice, ColumnType, Date, INT_NULL, LONG_NULL, NUMERIC16_NULL, NUMERIC8_NULL,
    SHORT_NULL, SYMBOL_NULL, TIMESTAMP_NULL,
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
                .map(|c| quote_ident(c))
                .collect::<Vec<_>>()
                .join(", ")
        )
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
        for ic in &ci.columns {
            match &ic.column.expr {
                sast::Expr::Identifier(id) => columns.push(super::plan::norm_ident(id)),
                other => {
                    return Err(Error::TypeError(format!(
                        "invalid index definition {sql:?}: non-identifier column {other}"
                    )))
                }
            }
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

/// Canonical (equality) keys of `rows` over `idxs`, skipping
/// NULL-component rows.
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

/// Live canonical keys of `def`'s columns in `handle`'s table,
/// scanned through the SELECT executor (tombstones/UPDATE patches
/// already applied), skipping NULL-component rows.
pub(crate) fn existing_canonical_keys(
    engine: &crate::Engine,
    table: &str,
    def: &IndexDef,
) -> Result<HashSet<Vec<u8>>> {
    let schema_cols = def.columns.to_vec();
    let rows = super::keyed::scan_rows(engine, table, &schema_cols)?;
    // `scan_rows` returns rows in `def.columns` order; re-encode with
    // positional indexes over that projection.
    let idxs: Vec<usize> = (0..def.columns.len()).collect();
    Ok(canonical_keys(&rows, &idxs).into_iter().collect())
}

/// Validate that the live data of `def.table` satisfies the unique
/// index (CREATE UNIQUE INDEX over existing data). NULL-component
/// rows are exempt.
pub(crate) fn validate_existing_unique(engine: &crate::Engine, def: &IndexDef) -> Result<()> {
    let schema_cols = def.columns.clone();
    let rows = super::keyed::scan_rows(engine, &def.table, &schema_cols)?;
    let idxs: Vec<usize> = (0..def.columns.len()).collect();
    let mut seen: HashSet<Vec<u8>> = HashSet::with_capacity(rows.len());
    for row in &rows {
        if has_null_component(row, &idxs) {
            continue;
        }
        if !seen.insert(super::keyed::encode_key(row, &idxs)) {
            return Err(unique_violation_index(def));
        }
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
/// uuid `[6, bytes]`; interval `[7, len BE, text]`. Every component
/// is prefix-free, so equality on a leading column is a byte-prefix
/// range and multi-column keys concatenate unambiguously.
fn encode_ordered_component(out: &mut Vec<u8>, v: &Value) {
    fn push_len_prefixed(out: &mut Vec<u8>, tag: u8, payload: &[u8]) {
        out.push(tag);
        out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        out.extend_from_slice(payload);
    }
    fn push_i64(out: &mut Vec<u8>, n: i64) {
        out.push(2);
        out.extend_from_slice(&((n as u64) ^ 0x8000_0000_0000_0000).to_be_bytes());
    }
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
        | Value::TimestampTz(n) => push_i64(out, *n),
        Value::Float(f) => {
            if f.is_nan() {
                // Storage NaN is the float NULL sentinel; a NaN
                // constant in a predicate simply matches those NULL
                // rows as candidates, and the executor's WHERE
                // re-evaluation (unknown for NaN) drops them.
                out.push(0);
            } else {
                let f = if *f == 0.0 { 0.0 } else { *f }; // -0.0 == 0.0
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
        Value::Text(s) => push_len_prefixed(out, 4, s.as_bytes()),
        Value::Numeric(d) => {
            push_len_prefixed(out, 5, super::keyed::decimal_key_string(d).as_bytes())
        }
        Value::Uuid(u) => {
            out.push(6);
            out.extend_from_slice(u.as_bytes());
        }
        Value::Interval(iv) => {
            push_len_prefixed(out, 7, super::tz::format_interval_pg(*iv).as_bytes())
        }
    }
}

/// Order-preserving encoding of `values` (one index key, in column
/// order) — the cache entry key form.
fn encode_ordered_key(values: &[Value]) -> Vec<u8> {
    let mut out = Vec::with_capacity(values.len() * 8);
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
#[derive(PartialEq, Eq)]
enum FpBase {
    Disk {
        generation: String,
        deleted_ptr: usize,
        updated_ptr: usize,
    },
    Mem {
        rewrite_gen: u64,
    },
}

/// Sorted `(encoded_key, position)` entries for one partition,
/// plus the fingerprint and row count they cover.
struct PartitionCache {
    base: FpBase,
    rows: usize,
    entries: Vec<(Vec<u8>, u32)>,
}

/// A registered secondary index: its definition plus the lazy
/// per-partition entry caches (keyed by partition date).
pub(crate) struct SecondaryIndex {
    pub(crate) def: IndexDef,
    cache: Mutex<BTreeMap<Date, PartitionCache>>,
}

impl SecondaryIndex {
    pub(crate) fn new(def: IndexDef) -> Self {
        SecondaryIndex {
            def,
            cache: Mutex::new(BTreeMap::new()),
        }
    }

    /// Fingerprint base of `source` under `handle`, or `None` when
    /// the source kind cannot be fingerprinted (empty pseudo-row).
    fn fingerprint(handle: &TableHandle, source: &PartitionSource<'_>) -> Option<FpBase> {
        match source {
            PartitionSource::Disk {
                partition, deleted, ..
            } => {
                let deleted_ptr = deleted.as_ref().map_or(0, |a| Arc::as_ptr(a) as usize);
                let updated_ptr = partition
                    .updated_state()
                    .map_or(0, |a| Arc::as_ptr(a) as usize);
                Some(FpBase::Disk {
                    generation: partition.generation_name(),
                    deleted_ptr,
                    updated_ptr,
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
        for pos in start..rows {
            values.clear();
            for (slot, &idx) in col_indexes.iter().enumerate() {
                values.push(slice_value_checked(slices[slot], pos, dict, &schema[idx])?);
            }
            out.push((encode_ordered_key(&values), pos as u32));
        }
        Some(out)
    }

    /// Ensure the cache for `date` covers `source`'s snapshot and
    /// run `search` over its entries while holding the cache lock.
    /// Returns `None` when the cache cannot be built faithfully.
    #[allow(clippy::too_many_arguments)]
    fn with_entries<R>(
        &self,
        handle: &TableHandle,
        date: Date,
        schema: &[ColumnDef],
        source: &PartitionSource<'_>,
        col_indexes: &[usize],
        dict: &SymSnapshot,
        search: impl FnOnce(&[(Vec<u8>, u32)]) -> R,
    ) -> Option<R> {
        let base = Self::fingerprint(handle, source)?;
        let rows = source.row_count();
        let mut cache = self.cache.lock().unwrap_or_else(|p| p.into_inner());
        let stale = match cache.get(&date) {
            Some(c) => c.base != base || c.rows > rows,
            None => true,
        };
        if stale {
            let mut entries = Self::encode_range(schema, source, col_indexes, dict, 0, rows)?;
            entries.sort();
            cache.insert(
                date,
                PartitionCache {
                    base,
                    rows,
                    entries,
                },
            );
        } else if let Some(c) = cache.get_mut(&date) {
            if c.rows < rows {
                // Pure append under an unchanged base: encode only
                // the new segment, sort it, and merge it into the
                // sorted run. (encode_range emits position order;
                // the merge below requires key order.)
                let mut fresh =
                    Self::encode_range(schema, source, col_indexes, dict, c.rows, rows)?;
                fresh.sort();
                if fresh.is_empty() {
                    c.rows = rows;
                } else {
                    let mut merged = Vec::with_capacity(c.entries.len() + fresh.len());
                    let mut fif = fresh.into_iter().peekable();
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
                    c.rows = rows;
                }
            }
        }
        let cache = cache.get(&date)?;
        Some(search(&cache.entries))
    }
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

/// Index-driven candidate positions for one partition source, or
/// `None` when no registered index can bound the conjuncts (or
/// every usable index fails the ≤10% selectivity gate) — the
/// caller then falls back to the ordinary selections. Single-column
/// SYMBOL indexes are skipped here: the grouped-symbol branch
/// (`.gidx`) already serves them with positions in storage order.
#[allow(clippy::too_many_arguments)]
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
    let indexes = engine.indexes_for_table(handle.name());
    if indexes.is_empty() || conjuncts.is_empty() {
        return None;
    }
    let bounds = collect_bounds(conjuncts, schema, dict, now_ns);
    let rows = source.row_count();
    if rows == 0 {
        return None;
    }
    // Distinct encodings per IN list so duplicate literals do not
    // produce duplicate windows (positions are deduped anyway; this
    // only bounds work).
    let mut bounds = bounds;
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
            |entries| def_positions(&col_indexes, &bounds, entries),
        );
        let Some(Some(positions)) = found else {
            continue;
        };
        // Selectivity gate (same 10% rule as the grouped branch).
        if positions.len().saturating_mul(10) <= rows {
            return Some(positions);
        }
    }
    None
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
