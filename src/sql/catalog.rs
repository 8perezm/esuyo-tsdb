//! Table catalog and storage sources for the SQL engine.
//!
//! One executor serves both backends through [`PartitionSource`], which
//! yields borrowed typed column slices per partition:
//!
//! * on-disk partitions borrow the Phase 1 lazy-mmap [`crate::Partition`]
//!   (only referenced columns are opened — column pruning), and
//! * in-memory partitions borrow owned column vectors.
//!
//! Locking discipline (the [`crate::Engine`] is `Send + Sync` and shared
//! across threads): the catalog is an `RwLock` held only long enough to
//! clone an `Arc<TableHandle>`; each table then synchronizes on its own
//! lock (a `Mutex` for on-disk writers, an `RwLock` for in-memory data),
//! so a long scan of one table never blocks work on another table.

use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex, RwLock};

use crate::database::Database;
use crate::decimal::{Decimal, FixedCoeff};
use crate::error::{Error, Result};
use crate::partition::{DeletedBitmap, DeletedState, Partition, UpdatedState};
use crate::table::Table;
use crate::types::{
    checked_int, checked_long, checked_short, Batch, ColumnData, ColumnDef, ColumnSlice,
    ColumnType, Date, FLOAT_NULL, INT_NULL, LONG_NULL, NUMERIC16_NULL, NUMERIC8_NULL, REAL_NULL,
    SHORT_NULL, SYMBOL_NULL, TIMESTAMP_NULL,
};

use super::catalog_meta::{ConstraintStore, EnforcementState, TableConstraint, TableStats};
use super::value::Value;

/// One partition's sparse UPDATE patches for the in-memory publish
/// path: `(date, snapshot_end, [(col_idx, positions, sparse values)])`.
pub(crate) type MemUpdateChange = (Date, usize, Vec<(usize, Vec<u32>, ColumnData)>);
/// All partitions of one in-memory UPDATE (see [`MemUpdateChange`]).
pub(crate) type MemUpdateChanges = Vec<MemUpdateChange>;

// ---------------------------------------------------------------------------
// Symbol dictionary (in-memory backend) and snapshots (both backends)
// ---------------------------------------------------------------------------

/// Mutable symbol dictionary for in-memory engines (interning on INSERT).
/// Backed by the shared append-only arena, so snapshots are O(1).
pub struct MemSymbols {
    shared: Arc<crate::symbol::SharedSymbols>,
}

impl MemSymbols {
    /// An empty dictionary.
    pub fn new() -> Self {
        MemSymbols {
            shared: Arc::new(crate::symbol::SharedSymbols::new()),
        }
    }

    /// Intern `symbol`, returning its index.
    pub fn intern(&self, symbol: &str) -> Result<u32> {
        self.shared.intern(symbol)
    }

    /// Resolve a symbol string to its index, if interned.
    pub fn resolve(&self, symbol: &str) -> Option<u32> {
        self.shared.resolve(symbol)
    }

    /// Immutable snapshot for one query (taken once, shared by all tasks;
    /// symbols interned mid-query by a concurrent writer simply do not
    /// resolve in that query — snapshot semantics). O(1): shares the
    /// append-only arena plus a length watermark.
    pub fn snapshot(&self) -> Arc<SymSnapshot> {
        Arc::new(SymSnapshot::from_shared(
            Arc::clone(&self.shared),
            self.shared.len(),
        ))
    }

    /// O(1) snapshot ingredients (shared arena + length watermark),
    /// mirroring `Database::symbol_snapshot_parts`.
    pub fn parts(&self) -> (Arc<crate::symbol::SharedSymbols>, usize) {
        (Arc::clone(&self.shared), self.shared.len())
    }
}

impl Default for MemSymbols {
    fn default() -> Self {
        Self::new()
    }
}

/// Immutable string->index / index->string view of a symbol dictionary,
/// captured once per query.
///
/// The snapshot is O(1) to take regardless of dictionary size: it holds
/// an `Arc` to the shared append-only arena (chunked `Arc<str>`s plus a
/// persistent hash map maintained incrementally on intern) and a length
/// watermark taken at snapshot time. Interning new symbols stays
/// O(new symbols); readers never block writers beyond a brief arena
/// lock, and always see a consistent prefix of the dictionary.
/// Tag bit marking a detached (arena/overlay) symbol id in a dual
/// snapshot. Untagged ids are live database
/// ids; tagged ids are `ARENA_TAG | overlay_index`. The two id spaces
/// overlap numerically (`base_len` is where both continue), so without
/// the tag a single snapshot cannot resolve both correctly — the tag
/// makes the wrong resolution unrepresentable: [`SymSnapshot::get_str`]
/// and [`SymSnapshot::resolve`] are the only id↔text conversions, and
/// both dispatch on the tag. Detached ids never reach disk or WAL
/// records (records carry strings; apply interns in log order).
pub(crate) const ARENA_TAG: u32 = 1 << 31;

pub struct SymSnapshot {
    shared: Arc<crate::symbol::SharedSymbols>,
    /// Database dictionary watermark: ids `< len` are database ids.
    len: usize,
    /// Dual mode: untagged ids resolve in `shared` up to
    /// `len` (the CURRENT live watermark at snapshot creation, not a
    /// frozen BEGIN base), tagged ids resolve in `overlay`. In
    /// non-dual merged mode, overlay index `i` surfaces as `len + i`.
    dual: bool,
    /// Detached overlay arena holding virtual-catalog strings that
    /// must never enter the database dictionary (query-driven
    /// interning would diverge node dictionaries — see
    /// `pg_compat::refresh`). Overlay index `i` surfaces in this
    /// snapshot's merged id space as `len + i`; database strings
    /// always resolve to their database id first. `None` on every
    /// ordinary (non-catalog) query.
    overlay: Option<Arc<crate::symbol::SharedSymbols>>,
    /// Frozen overlay length (the overlay arena is never mutated
    /// after the merged snapshot is built).
    overlay_len: usize,
}

impl SymSnapshot {
    /// Build a snapshot from a symbol list in index order.
    pub fn from_list(list: Vec<String>) -> Self {
        let len = list.len();
        SymSnapshot {
            shared: Arc::new(crate::symbol::SharedSymbols::from_list(&list)),
            len,
            dual: false,
            overlay: None,
            overlay_len: 0,
        }
    }

    /// O(1) snapshot over a shared arena with an explicit watermark.
    pub fn from_shared(shared: Arc<crate::symbol::SharedSymbols>, len: usize) -> Self {
        SymSnapshot {
            shared,
            len,
            dual: false,
            overlay: None,
            overlay_len: 0,
        }
    }

    /// Merged snapshot: database ids `0..base_len` from `base_shared`
    /// (watermarked at `base_len`), then overlay-only strings at
    /// `base_len + overlay_index`. The overlay arena must be fully
    /// built before this call and never mutated afterwards.
    pub fn merged(
        base_shared: Arc<crate::symbol::SharedSymbols>,
        base_len: usize,
        overlay: Arc<crate::symbol::SharedSymbols>,
    ) -> Self {
        let overlay_len = overlay.len();
        SymSnapshot {
            shared: base_shared,
            len: base_len,
            dual: false,
            overlay: Some(overlay),
            overlay_len,
        }
    }

    /// Dual snapshot: `shared`/`live_len` are the CURRENT
    /// live dictionary (fresh watermark — rows committed after a
    /// transaction's BEGIN resolve through it), while detached
    /// overlay strings resolve only via tagged ids
    /// (`ARENA_TAG | overlay_index`). `resolve` returns the live id
    /// for live-present strings and a tagged id for overlay-only
    /// strings; `get_str` dispatches on the tag. This is the single
    /// resolver for every in-block read path: committed cells carry
    /// untagged live ids, this session's staged/patched cells carry
    /// tagged arena ids, and neither can alias the other.
    pub fn dual_merged(
        live_shared: Arc<crate::symbol::SharedSymbols>,
        live_len: usize,
        overlay: Arc<crate::symbol::SharedSymbols>,
    ) -> Self {
        let overlay_len = overlay.len();
        if overlay_len == 0 {
            // An empty overlay can mint no tagged ids, so
            // the dual view is semantically identical to the plain
            // live snapshot (`resolve`/`get_str`/`len` all agree) —
            // return the plain snapshot so read paths keep their
            // O(1)/dictionary-encoded fast paths. This is the
            // in-block read case: a transaction that has staged no
            // new symbols of its own. (Taking the dual path for every
            // in-block read in this case is measurably slower.)
            // Callers that hold a snapshot across
            // statements re-derive it per statement, and an arena
            // that later grows is picked up by the next snapshot;
            // tagged ids minted earlier imply a non-empty overlay
            // here (arenas are append-only), so none can be missed.
            return SymSnapshot::from_shared(live_shared, live_len);
        }
        SymSnapshot {
            shared: live_shared,
            len: live_len,
            dual: true,
            overlay: Some(overlay),
            overlay_len,
        }
    }

    /// Whether this is a tagged dual snapshot: untagged
    /// ids are live, tagged ids (`ARENA_TAG | overlay_index`) are
    /// overlay. Dense slot arrays indexed by raw id must decline
    /// when this is true — a tagged id would index out of bounds.
    pub fn is_dual(&self) -> bool {
        self.dual
    }

    /// Whether this snapshot carries a virtual-catalog overlay.
    /// Overlay ids are meaningless in the database arena, so
    /// dictionary-encoded result columns must not carry them
    /// ([`super::value::ResultColumn::from_symbol_ids`] materialises
    /// to text instead).
    pub fn has_overlay(&self) -> bool {
        self.overlay.is_some()
    }

    /// The database watermark alone (overlay ids start here).
    pub fn base_len(&self) -> usize {
        self.len
    }

    /// Resolve a symbol string to its dictionary index. Database
    /// strings win their database id; overlay-only strings resolve
    /// into the merged space above the database watermark.
    pub fn resolve(&self, symbol: &str) -> Option<u32> {
        if let Some(idx) = self.shared.resolve_within(symbol, self.len) {
            return Some(idx);
        }
        let overlay = self.overlay.as_ref()?;
        let rel = overlay.resolve_within(symbol, self.overlay_len)?;
        if self.dual {
            return rel.checked_add(ARENA_TAG);
        }
        u32::try_from(self.len).ok()?.checked_add(rel)
    }

    /// O(1) resolvability test for a dictionary index, with exactly
    /// the semantics of `get_str(index).is_some()` but no dictionary
    /// lock or string touch: ids are dense in their
    /// spaces — plain/merged ids below `len + overlay_len`, dual
    /// untagged ids below the live watermark `len`, dual tagged ids
    /// by overlay-relative index — so the tag decode is pure
    /// arithmetic per row. Hot per-row callers (GROUP BY/SAMPLE BY
    /// canonicalisation, ORDER BY rank building) use this instead
    /// of a locked `get_str` per row; text is still fetched through
    /// `get_str`, once per distinct id.
    pub fn resolves_id(&self, index: u32) -> bool {
        if index == SYMBOL_NULL {
            return false;
        }
        if self.dual {
            if index & ARENA_TAG != 0 {
                ((index & !ARENA_TAG) as usize) < self.overlay_len
            } else {
                (index as usize) < self.len
            }
        } else {
            (index as usize) < self.len + self.overlay_len
        }
    }

    /// Resolve a dictionary index to its string (borrowed).
    pub fn get_str(&self, index: u32) -> Option<&str> {
        if index == SYMBOL_NULL {
            return None;
        }
        if self.dual && index & ARENA_TAG != 0 {
            let overlay = self.overlay.as_ref()?;
            return overlay.get_str_within(index & !ARENA_TAG, self.overlay_len);
        }
        let idx = index as usize;
        if idx < self.len {
            return self.shared.get_str_within(index, self.len);
        }
        if self.dual {
            // Untagged id at/above the live watermark: not resolvable
            // here (a later live snapshot may know it). Never fall
            // through to the overlay — that would alias the id to an
            // unrelated overlay string.
            return None;
        }
        let overlay = self.overlay.as_ref()?;
        let rel = u32::try_from(idx.checked_sub(self.len)?).ok()?;
        overlay.get_str_within(rel, self.overlay_len)
    }

    /// Resolve a dictionary index to an owned string.
    pub fn get(&self, index: u32) -> Option<String> {
        self.get_str(index).map(ToOwned::to_owned)
    }

    /// All symbols in index order (owned; only used off hot paths).
    pub fn list(&self) -> Vec<String> {
        let mut out = self.shared.collect_within(self.len);
        if let Some(overlay) = &self.overlay {
            out.extend(overlay.collect_within(self.overlay_len));
        }
        out
    }

    /// Number of symbols in the snapshot, overlay included.
    pub fn len(&self) -> usize {
        self.len + self.overlay_len
    }

    /// The shared append-only DATABASE arena behind this snapshot
    /// (for carrying dictionary-encoded result columns: arena +
    /// watermark reproduce the database part of this snapshot's view
    /// exactly). Only meaningful when [`has_overlay`](Self::has_overlay)
    /// is false — overlay ids do not exist in this arena.
    pub fn shared_arena(&self) -> Arc<crate::symbol::SharedSymbols> {
        Arc::clone(&self.shared)
    }

    /// Whether the dictionary snapshot is empty.
    pub fn is_empty(&self) -> bool {
        self.len == 0 && self.overlay_len == 0
    }
}

// ---------------------------------------------------------------------------
// In-memory table storage
// ---------------------------------------------------------------------------

/// One owned column vector of an in-memory partition.
#[derive(Debug, Clone)]
pub enum MemColumn {
    /// Bool bytes (0/1).
    Bool(Vec<u8>),
    /// Short values (`i16::MIN` is NULL).
    Short(Vec<i16>),
    /// Int values (`i32::MIN` is NULL).
    Int(Vec<i32>),
    /// Long values (`i64::MIN` is NULL).
    Long(Vec<i64>),
    /// Real values (NaN is NULL).
    Real(Vec<f32>),
    /// Float values (NaN is NULL).
    Float(Vec<f64>),
    /// Symbol dictionary indexes (`u32::MAX` is NULL).
    Symbol(Vec<u32>),
    /// Timestamp values (ns since epoch; `i64::MIN` is NULL).
    Timestamp(Vec<i64>),
    /// Fixed-tier numeric coefficients (p<=18), scale from typmod.
    Numeric8 { coeff: Vec<i64>, scale: i32 },
    /// Fixed-tier numeric coefficients (p<=38), scale from typmod.
    Numeric16 { coeff: Vec<i128>, scale: i32 },
    /// Variable-tier numeric values (unbounded; owned exact decimals).
    /// `pair` lazily materialises the `(offsets, blob)` pair backing
    /// `as_slice()` — in-memory tables have no file constraint, but the
    /// query engine consumes [`ColumnSlice::NumericVar`].
    NumericVar {
        values: Vec<Option<crate::decimal::Decimal>>,
        pair: std::sync::OnceLock<(Vec<u64>, Vec<u8>)>,
    },
    /// UUID values (`UUID_NULL` is NULL).
    Uuid(Vec<crate::uuid::Uuid>),
}

impl MemColumn {
    /// Number of values.
    pub fn len(&self) -> usize {
        match self {
            MemColumn::Bool(v) => v.len(),
            MemColumn::Short(v) => v.len(),
            MemColumn::Int(v) => v.len(),
            MemColumn::Long(v) => v.len(),
            MemColumn::Real(v) => v.len(),
            MemColumn::Float(v) => v.len(),
            MemColumn::Symbol(v) => v.len(),
            MemColumn::Timestamp(v) => v.len(),
            MemColumn::Numeric8 { coeff, .. } => coeff.len(),
            MemColumn::Numeric16 { coeff, .. } => coeff.len(),
            MemColumn::NumericVar { values, .. } => values.len(),
            MemColumn::Uuid(v) => v.len(),
        }
    }

    /// Lazily build the `(offsets, blob)` pair for a variable numeric
    /// column. NULL values contribute a zero-length span (equal
    /// offsets), the on-disk convention (design §5.4, task N6).
    fn var_pair(&self) -> Option<(&[u64], &[u8])> {
        let MemColumn::NumericVar { values, pair } = self else {
            return None;
        };
        let built = pair.get_or_init(|| {
            let mut offsets = Vec::with_capacity(values.len() + 1);
            let mut blob = Vec::new();
            offsets.push(0u64);
            for value in values {
                if let Some(d) = value {
                    blob.extend_from_slice(&d.to_var_blob());
                }
                offsets.push(blob.len() as u64);
            }
            (offsets, blob)
        });
        Some((&built.0, &built.1))
    }

    fn invalidate_var_pair(&mut self) {
        if let MemColumn::NumericVar { values, pair } = self {
            if pair.get().is_some() {
                *pair = std::sync::OnceLock::new();
                let _ = values;
            }
        }
    }

    /// Borrow this vector as a [`ColumnSlice`].
    pub fn as_slice(&self) -> ColumnSlice<'_> {
        match self {
            MemColumn::Bool(v) => ColumnSlice::Bool(v),
            MemColumn::Short(v) => ColumnSlice::Short(v),
            MemColumn::Int(v) => ColumnSlice::Int(v),
            MemColumn::Long(v) => ColumnSlice::Long(v),
            MemColumn::Real(v) => ColumnSlice::Real(v),
            MemColumn::Float(v) => ColumnSlice::Float(v),
            MemColumn::Symbol(v) => ColumnSlice::Symbol(v),
            MemColumn::Timestamp(v) => ColumnSlice::Timestamp(v),
            MemColumn::Numeric8 { coeff, scale } => ColumnSlice::Numeric8 {
                coeff,
                scale: *scale,
            },
            MemColumn::Numeric16 { coeff, scale } => ColumnSlice::Numeric16 {
                coeff,
                scale: *scale,
            },
            MemColumn::NumericVar { .. } => {
                let (offsets, blob) = self.var_pair().expect("numeric-var pair");
                ColumnSlice::NumericVar { offsets, blob }
            }
            MemColumn::Uuid(v) => ColumnSlice::Uuid(v),
        }
    }

    /// Copy reordered by `perm` (`out[i] = in[perm[i]]`).
    pub fn permuted(&self, perm: &[u32]) -> MemColumn {
        match self {
            MemColumn::Bool(v) => MemColumn::Bool(perm.iter().map(|&i| v[i as usize]).collect()),
            MemColumn::Short(v) => MemColumn::Short(perm.iter().map(|&i| v[i as usize]).collect()),
            MemColumn::Int(v) => MemColumn::Int(perm.iter().map(|&i| v[i as usize]).collect()),
            MemColumn::Long(v) => MemColumn::Long(perm.iter().map(|&i| v[i as usize]).collect()),
            MemColumn::Real(v) => MemColumn::Real(perm.iter().map(|&i| v[i as usize]).collect()),
            MemColumn::Float(v) => MemColumn::Float(perm.iter().map(|&i| v[i as usize]).collect()),
            MemColumn::Symbol(v) => {
                MemColumn::Symbol(perm.iter().map(|&i| v[i as usize]).collect())
            }
            MemColumn::Timestamp(v) => {
                MemColumn::Timestamp(perm.iter().map(|&i| v[i as usize]).collect())
            }
            MemColumn::Numeric8 { coeff, scale } => MemColumn::Numeric8 {
                coeff: perm.iter().map(|&i| coeff[i as usize]).collect(),
                scale: *scale,
            },
            MemColumn::Numeric16 { coeff, scale } => MemColumn::Numeric16 {
                coeff: perm.iter().map(|&i| coeff[i as usize]).collect(),
                scale: *scale,
            },
            MemColumn::NumericVar { values, .. } => MemColumn::NumericVar {
                values: perm.iter().map(|&i| values[i as usize].clone()).collect(),
                pair: std::sync::OnceLock::new(),
            },
            MemColumn::Uuid(v) => MemColumn::Uuid(perm.iter().map(|&i| v[i as usize]).collect()),
        }
    }

    fn extend_from(&mut self, other: MemColumn) {
        match (&mut *self, other) {
            (MemColumn::Bool(a), MemColumn::Bool(b)) => a.extend(b),
            (MemColumn::Short(a), MemColumn::Short(b)) => a.extend(b),
            (MemColumn::Int(a), MemColumn::Int(b)) => a.extend(b),
            (MemColumn::Long(a), MemColumn::Long(b)) => a.extend(b),
            (MemColumn::Real(a), MemColumn::Real(b)) => a.extend(b),
            (MemColumn::Float(a), MemColumn::Float(b)) => a.extend(b),
            (MemColumn::Symbol(a), MemColumn::Symbol(b)) => a.extend(b),
            (MemColumn::Timestamp(a), MemColumn::Timestamp(b)) => a.extend(b),
            (MemColumn::Numeric8 { coeff: a, .. }, MemColumn::Numeric8 { coeff: b, .. }) => {
                a.extend(b)
            }
            (MemColumn::Numeric16 { coeff: a, .. }, MemColumn::Numeric16 { coeff: b, .. }) => {
                a.extend(b)
            }
            (MemColumn::NumericVar { values: a, .. }, MemColumn::NumericVar { values: b, .. }) => {
                a.extend(b)
            }
            (MemColumn::Uuid(a), MemColumn::Uuid(b)) => a.extend(b),
            _ => {}
        }
        self.invalidate_var_pair();
    }

    fn empty_for_def(def: &ColumnDef) -> Self {
        if def.ty == ColumnType::Numeric {
            if def.is_variable_numeric() {
                return MemColumn::NumericVar {
                    values: Vec::new(),
                    pair: std::sync::OnceLock::new(),
                };
            }
            let scale = i32::from(def.scale());
            return match def.precision() {
                Some(p) if p >= 19 => MemColumn::Numeric16 {
                    coeff: Vec::new(),
                    scale,
                },
                _ => MemColumn::Numeric8 {
                    coeff: Vec::new(),
                    scale,
                },
            };
        }
        Self::empty_for(def.ty)
    }

    fn empty_for(ty: ColumnType) -> Self {
        match ty {
            ColumnType::Bool => MemColumn::Bool(Vec::new()),
            ColumnType::Short => MemColumn::Short(Vec::new()),
            ColumnType::Int => MemColumn::Int(Vec::new()),
            ColumnType::Long => MemColumn::Long(Vec::new()),
            ColumnType::Real => MemColumn::Real(Vec::new()),
            ColumnType::Float => MemColumn::Float(Vec::new()),
            ColumnType::Symbol => MemColumn::Symbol(Vec::new()),
            ColumnType::Timestamp => MemColumn::Timestamp(Vec::new()),
            // Tier/scale unknown from the bare type; schema-driven
            // callers use `empty_for_def`.
            ColumnType::Numeric => MemColumn::Numeric8 {
                coeff: Vec::new(),
                scale: 0,
            },
            ColumnType::Uuid => MemColumn::Uuid(Vec::new()),
        }
    }

    /// `n` copies of the type NULL sentinel (symbol: `symbol_idx`
    /// when given — an interned default — else `SYMBOL_NULL`).
    /// ALTER ADD COLUMN / missing-column fill for mem tables (§4.6).
    pub(crate) fn filled(def: &ColumnDef, n: usize, symbol_idx: Option<u32>) -> Self {
        match def.ty {
            ColumnType::Bool => MemColumn::Bool(vec![crate::types::BOOL_NULL; n]),
            ColumnType::Short => MemColumn::Short(vec![crate::types::SHORT_NULL; n]),
            ColumnType::Int => MemColumn::Int(vec![crate::types::INT_NULL; n]),
            ColumnType::Long => MemColumn::Long(vec![crate::types::LONG_NULL; n]),
            ColumnType::Real => MemColumn::Real(vec![crate::types::REAL_NULL; n]),
            ColumnType::Float => MemColumn::Float(vec![crate::types::FLOAT_NULL; n]),
            ColumnType::Symbol => {
                MemColumn::Symbol(vec![symbol_idx.unwrap_or(crate::types::SYMBOL_NULL); n])
            }
            ColumnType::Timestamp => MemColumn::Timestamp(vec![crate::types::TIMESTAMP_NULL; n]),
            ColumnType::Numeric => {
                if def.is_variable_numeric() {
                    return MemColumn::NumericVar {
                        values: vec![None; n],
                        pair: std::sync::OnceLock::new(),
                    };
                }
                let scale = i32::from(def.scale());
                match def.precision() {
                    Some(p) if p >= 19 => MemColumn::Numeric16 {
                        coeff: vec![NUMERIC16_NULL; n],
                        scale,
                    },
                    _ => MemColumn::Numeric8 {
                        coeff: vec![NUMERIC8_NULL; n],
                        scale,
                    },
                }
            }
            ColumnType::Uuid => MemColumn::Uuid(vec![crate::types::UUID_NULL; n]),
        }
    }
}

/// Write sparse cell `i` of `values` into mem column `col` at `row`
/// (UPDATE publish; variant pairs must agree — a mismatch is a
/// corrupt WAL patch, never a silent skip). Symbol strings intern
/// through `symbols` (the publishing node's dictionary).
fn set_mem_cell(
    col: &mut MemColumn,
    row: usize,
    values: &ColumnData,
    i: usize,
    symbols: Option<&MemSymbols>,
) -> Result<()> {
    match (col, values) {
        (MemColumn::Bool(v), ColumnData::Bool(src)) => {
            if let Some(x) = src.get(i) {
                v[row] = *x;
            }
        }
        (MemColumn::Short(v), ColumnData::Short(src)) => {
            if let Some(x) = src.get(i) {
                v[row] = *x;
            }
        }
        (MemColumn::Int(v), ColumnData::Int(src)) => {
            if let Some(x) = src.get(i) {
                v[row] = *x;
            }
        }
        (MemColumn::Long(v), ColumnData::Long(src)) => {
            if let Some(x) = src.get(i) {
                v[row] = *x;
            }
        }
        (MemColumn::Real(v), ColumnData::Real(src)) => {
            if let Some(x) = src.get(i) {
                v[row] = *x;
            }
        }
        (MemColumn::Float(v), ColumnData::Float(src)) => {
            if let Some(x) = src.get(i) {
                v[row] = *x;
            }
        }
        (MemColumn::Symbol(v), ColumnData::SymbolStr(src)) => match src.get(i) {
            Some(Some(s)) => {
                let symbols = symbols.ok_or_else(|| {
                    Error::TypeError("UPDATE symbol patch without a symbol dictionary".into())
                })?;
                v[row] = symbols.intern(s)?;
            }
            Some(None) => v[row] = crate::types::SYMBOL_NULL,
            None => {}
        },
        (MemColumn::Symbol(v), ColumnData::Symbol(src)) => {
            if let Some(x) = src.get(i) {
                v[row] = *x;
            }
        }
        (MemColumn::Timestamp(v), ColumnData::Timestamp(src)) => {
            if let Some(x) = src.get(i) {
                v[row] = *x;
            }
        }
        (MemColumn::Numeric8 { coeff, .. }, ColumnData::Numeric8(src)) => {
            if let Some(x) = src.get(i) {
                coeff[row] = *x;
            }
        }
        (MemColumn::Numeric16 { coeff, .. }, ColumnData::Numeric16(src)) => {
            if let Some(x) = src.get(i) {
                coeff[row] = *x;
            }
        }
        (MemColumn::NumericVar { values: vals, .. }, ColumnData::NumericVar(src)) => {
            if let Some(x) = src.get(i) {
                vals[row] = x.clone();
            }
        }
        (MemColumn::Uuid(v), ColumnData::Uuid(src)) => {
            if let Some(x) = src.get(i) {
                v[row] = *x;
            }
        }
        _ => {
            return Err(Error::TypeError(
                "UPDATE patch column variant does not match the column type".into(),
            ));
        }
    }
    Ok(())
}

/// In-memory table data: partitions by date. A table may hold several
/// daily partitions (keyed by the designated timestamp's UTC date, exactly
/// like on-disk tables) or just one.
pub struct MemTable {
    partitions: RwLock<BTreeMap<Date, Vec<MemColumn>>>,
    /// `sorted` attribute per partition date (designated ts column),
    /// maintained incrementally on append like the on-disk `.attrs`.
    sorted: RwLock<std::collections::HashMap<Date, bool>>,
    last_ts: RwLock<std::collections::HashMap<Date, i64>>,
    /// Cached grouped indexes per (date, column); invalidated on append.
    gidx_cache:
        RwLock<std::collections::HashMap<(Date, usize), Arc<crate::attributes::GroupIndex>>>,
    /// Parted indexes per (date, cluster column idx) after a seal;
    /// appends afterwards form the tail `[body_rows, total)`.
    parted_cache:
        RwLock<std::collections::HashMap<(Date, usize), Arc<crate::attributes::PartedIndex>>>,
    /// Serializes every *structural* mutation of this table (append,
    /// seal, DELETE publish, truncate) so a DELETE's clone-then-publish
    /// cannot interleave with an append's incremental attribute update
    /// (design §16). Query reads take only `partitions.read()` and never
    /// touch this lock, so tables with no DELETE pay no read cost.
    mut_lock: Mutex<()>,
    /// Bumped by every structural rewrite (seal, DELETE publish,
    /// truncate) but **not** by appends. A DELETE snapshot taken at this
    /// generation is discarded at publish if it moved (§16, `SchemaChanged`).
    rewrite_gen: std::sync::atomic::AtomicU64,
    /// Highest DELETE txid applied to this table; a replay of the same
    /// commit is a no-op (WAL applied_seq is the primary idempotency guard).
    applied_deletes: Mutex<std::collections::HashSet<u64>>,
    /// UPDATE txids applied to this table (UPDATE design §8): replay
    /// idempotency for in-place cell patches, mirroring `applied_deletes`.
    applied_updates: Mutex<std::collections::HashSet<u64>>,
    /// Shared with the owning `TableHandle` so `pg_stat_user_tables`
    /// counts in-memory DELETEs/UPDATEs too (no separate bookkeeping).
    stats: Arc<TableStats>,
}

impl MemTable {
    /// An empty in-memory table.
    pub fn new() -> Self {
        MemTable {
            partitions: RwLock::new(BTreeMap::new()),
            sorted: RwLock::new(std::collections::HashMap::new()),
            last_ts: RwLock::new(std::collections::HashMap::new()),
            gidx_cache: RwLock::new(std::collections::HashMap::new()),
            parted_cache: RwLock::new(std::collections::HashMap::new()),
            mut_lock: Mutex::new(()),
            rewrite_gen: std::sync::atomic::AtomicU64::new(0),
            applied_deletes: Mutex::new(Default::default()),
            applied_updates: Mutex::new(Default::default()),
            stats: Arc::new(TableStats::default()),
        }
    }

    /// A table pre-populated with transformed partitions (ALTER
    /// mem build, design §4.6): caches start empty; the sorted
    /// attribute and last-ts tail state are recomputed over the
    /// designated timestamp column so later appends maintain them
    /// incrementally from the correct base.
    pub(crate) fn from_partitions(
        schema: &[ColumnDef],
        partitions: BTreeMap<Date, Vec<MemColumn>>,
    ) -> Self {
        let mt = MemTable::new();
        let ts_idx = schema.iter().position(|c| c.is_timestamp_column());
        {
            let mut sorted = match mt.sorted.write() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            let mut last_ts = match mt.last_ts.write() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            for (date, cols) in &partitions {
                if let Some(idx) = ts_idx {
                    if let Some(MemColumn::Timestamp(v)) = cols.get(idx) {
                        sorted.insert(*date, crate::attributes::is_sorted(v));
                        if let Some(&last) = v.last() {
                            last_ts.insert(*date, last);
                        }
                    }
                }
            }
        }
        *mt.write() = partitions;
        mt
    }

    /// Replace every in-memory partition with `partitions`
    /// (transactional shadow publish / savepoint restore). Resets
    /// positional caches and recomputes the designated-timestamp
    /// sorted attribute and append-tail state so later appends stay
    /// incremental and exact.
    pub(crate) fn replace_partitions(
        &self,
        schema: &[ColumnDef],
        partitions: BTreeMap<Date, Vec<MemColumn>>,
    ) {
        let _m = crate::lock(&self.mut_lock);
        let ts_idx = schema.iter().position(|c| c.is_timestamp_column());
        {
            let mut sorted = match self.sorted.write() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            let mut last_ts = match self.last_ts.write() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            sorted.clear();
            last_ts.clear();
            for (date, cols) in &partitions {
                if let Some(idx) = ts_idx {
                    if let Some(MemColumn::Timestamp(v)) = cols.get(idx) {
                        sorted.insert(*date, crate::attributes::is_sorted(v));
                        if let Some(&last) = v.last() {
                            last_ts.insert(*date, last);
                        }
                    }
                }
            }
        }
        {
            let mut gidx = match self.gidx_cache.write() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            gidx.clear();
            let mut parted = match self.parted_cache.write() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            parted.clear();
        }
        *self.write() = partitions;
        self.bump_rewrite_generation();
    }

    /// Clone every partition (shadow table construction / savepoint).
    pub(crate) fn snapshot_partitions(&self) -> BTreeMap<Date, Vec<MemColumn>> {
        self.read().clone()
    }

    /// Overwrite the maintained `sorted` attribute for every
    /// partition (ALTER `DROP SORTED` on a mem table: the recomputed
    /// flag from `from_partitions` must yield to the explicit clear,
    /// design §4.4/§4.6).
    pub(crate) fn set_sorted_flags(&self, value: bool) {
        let dates: Vec<Date> = self.read().keys().copied().collect();
        let mut sorted = match self.sorted.write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        for date in dates {
            sorted.insert(date, value);
        }
    }

    /// Tuple counters shared with the catalog handle.
    pub(crate) fn stats(&self) -> &Arc<TableStats> {
        &self.stats
    }

    pub(crate) fn read(&self) -> std::sync::RwLockReadGuard<'_, BTreeMap<Date, Vec<MemColumn>>> {
        match self.partitions.read() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, BTreeMap<Date, Vec<MemColumn>>> {
        match self.partitions.write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    fn dates(&self) -> Vec<Date> {
        self.read().keys().copied().collect()
    }

    // --- DELETE support (design §16) ---------------------------------------

    /// Current structural-rewrite generation. Appends do not move it.
    pub(crate) fn rewrite_generation(&self) -> u64 {
        self.rewrite_gen.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn bump_rewrite_generation(&self) {
        self.rewrite_gen
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    /// Clone the affected partitions under one brief read hold. The clone
    /// is the DELETE statement snapshot (design §16): its column lengths
    /// are the `snapshot_end` values, and no lock is held while the
    /// predicate is evaluated against it.
    pub(crate) fn clone_delete_snapshot(&self, dates: &[Date]) -> BTreeMap<Date, Vec<MemColumn>> {
        let guard = self.read();
        dates
            .iter()
            .filter_map(|d| guard.get(d).map(|cols| (*d, cols.clone())))
            .collect()
    }

    /// Publish one DELETE's filtered partitions under a single write hold,
    /// so a reader sees either all of the DELETE or none of it (§2.3).
    ///
    /// `changes` is `(date, snapshot_end, bitmap_bytes)`: an empty bitmap
    /// means whole-partition mode (every row below `snapshot_end` is
    /// deleted). Rows at `>= snapshot_end` are the concurrent-append tail
    /// and are kept verbatim (§2.2). `expected_gen` (standalone) pins the
    /// snapshot's rewrite generation; a seal/DELETE that moved it makes
    /// the whole publish fail with `Ok(false)` (caller maps to 40001).
    /// `txid == 0` disables the replay idempotency guard (local publish).
    /// `verify` runs inside the lock so a catalog/ALTER swap cannot race
    /// the publish.
    pub(crate) fn publish_delete<F>(
        &self,
        schema: &[ColumnDef],
        expected_gen: Option<u64>,
        txid: u64,
        changes: &[(Date, usize, Vec<u8>)],
        verify: F,
    ) -> Result<bool>
    where
        F: FnOnce() -> Result<()>,
    {
        let deleted: usize = changes
            .iter()
            .map(|(_, end, bits)| {
                if bits.is_empty() {
                    *end // whole-partition mode
                } else {
                    bits.iter().map(|b| b.count_ones() as usize).sum()
                }
            })
            .sum();
        self.stats.record_deletes(deleted, txid);
        let _m = crate::lock(&self.mut_lock);
        verify()?;
        if expected_gen.is_some_and(|g| g != self.rewrite_generation()) {
            return Ok(false);
        }
        // Ids are not ordered across processes, so remember each one.
        if txid != 0 && crate::lock(&self.applied_deletes).contains(&txid) {
            return Ok(false); // replay of an already-applied commit
        }

        // Build every replacement off the shared state first, then swap
        // them all in under one short write hold. `keep` is a permutation
        // of the surviving positions, so `MemColumn::permuted` handles all
        // column types uniformly.
        let mut replacements: Vec<(Date, Vec<MemColumn>)> = Vec::with_capacity(changes.len());
        {
            let guard = self.read();
            for (date, snapshot_end, bits) in changes {
                let Some(cols) = guard.get(date) else {
                    continue;
                };
                let bitmap = if bits.is_empty() {
                    None
                } else {
                    Some(DeletedBitmap::from_bytes(bits.clone(), *snapshot_end)?)
                };
                let rows = cols.first().map_or(0, MemColumn::len);
                let keep: Vec<u32> = (0..rows)
                    .filter(|&i| {
                        // An empty bitmap is whole-partition mode: every
                        // row below `snapshot_end` goes; only the tail
                        // appended during the scan survives.
                        i >= *snapshot_end || bitmap.as_ref().is_some_and(|bm| !bm.is_set(i))
                    })
                    .map(|i| i as u32)
                    .collect();
                replacements.push((*date, cols.iter().map(|c| c.permuted(&keep)).collect()));
            }
        }
        {
            let mut guard = self.write();
            for (date, cols) in replacements.iter() {
                if let Some(slot) = guard.get_mut(date) {
                    *slot = cols.clone();
                }
            }
        }

        // Positional caches name old row positions; drop them (§16).
        // `sorted` is preserved by filtering a non-decreasing ts column,
        // but recomputing it (and the append-tail last_ts) is cheap and
        // keeps the incremental append state exact.
        for (date, _) in replacements.iter() {
            let mut gidx = match self.gidx_cache.write() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            gidx.remove(&(*date, 0));
            gidx.retain(|(d, _), _| d != date);
            let mut parted = match self.parted_cache.write() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            parted.retain(|(d, _), _| d != date);
        }
        let ts_idx = schema.iter().position(|c| c.is_timestamp_column());
        if let Some(ts_idx) = ts_idx {
            let mut sorted = match self.sorted.write() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            let mut last_ts = match self.last_ts.write() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            let guard = self.read();
            for (date, _) in replacements.iter() {
                if let Some(MemColumn::Timestamp(v)) =
                    guard.get(date).and_then(|cols| cols.get(ts_idx))
                {
                    sorted.insert(*date, crate::attributes::is_sorted(v));
                    if let Some(&last) = v.last() {
                        last_ts.insert(*date, last);
                    } else {
                        last_ts.remove(date);
                    }
                }
            }
        }

        self.bump_rewrite_generation();
        if txid != 0 {
            crate::lock(&self.applied_deletes).insert(txid);
        }
        Ok(true)
    }

    /// Publish one UPDATE's cell patches under a single write hold
    /// (UPDATE design §8): replacements are built off the shared
    /// state first (each patched column cloned, cells overwritten
    /// below each `snapshot_end`), then swapped in at once, so a
    /// reader sees either all of the UPDATE or none of it (§2.3).
    /// Rows at `>= snapshot_end` are the concurrent-append tail and
    /// are never touched (§2.2).
    ///
    /// `changes` is `(date, snapshot_end, [(col_idx, positions,
    /// values)])` with `values` a sparse [`ColumnData`] aligned with
    /// `positions` (symbol strings interned through `symbols` here,
    /// on the publishing node). `expected_gen` pins the standalone
    /// snapshot's rewrite generation; `txid == 0` disables replay
    /// idempotency. Returns `Ok(false)` when the publish must be
    /// discarded (generation moved, or this txid already applied).
    pub(crate) fn publish_update<F>(
        &self,
        _schema: &[ColumnDef],
        expected_gen: Option<u64>,
        txid: u64,
        symbols: Option<&MemSymbols>,
        changes: &MemUpdateChanges,
        verify: F,
    ) -> Result<bool>
    where
        F: FnOnce() -> Result<()>,
    {
        // Every updated row has at least one column patch; the first
        // patch's positions are the row set (later patches repeat them).
        let updated: usize = changes
            .iter()
            .map(|(_, _, patches)| patches.first().map_or(0, |(_, pos, _)| pos.len()))
            .sum();
        self.stats.record_updates(updated, txid);
        let _m = crate::lock(&self.mut_lock);
        verify()?;
        if expected_gen.is_some_and(|g| g != self.rewrite_generation()) {
            return Ok(false);
        }
        if txid != 0 && crate::lock(&self.applied_updates).contains(&txid) {
            return Ok(false); // replay of an already-applied commit
        }
        let mut replacements: Vec<(Date, Vec<MemColumn>)> = Vec::with_capacity(changes.len());
        {
            let guard = self.read();
            for (date, snapshot_end, patches) in changes {
                let Some(cols) = guard.get(date) else {
                    continue;
                };
                let mut next = cols.clone();
                for (col_idx, positions, values) in patches {
                    let Some(col) = next.get_mut(*col_idx) else {
                        continue;
                    };
                    for (i, &row) in positions.iter().enumerate() {
                        let row = row as usize;
                        if row >= *snapshot_end || row >= col.len() {
                            continue;
                        }
                        set_mem_cell(col, row, values, i, symbols)?;
                    }
                    col.invalidate_var_pair();
                }
                replacements.push((*date, next));
            }
        }
        {
            let mut guard = self.write();
            for (date, cols) in replacements.iter() {
                if let Some(slot) = guard.get_mut(date) {
                    *slot = cols.clone();
                }
            }
        }
        // Positional caches name row positions/values; drop them for
        // the touched partitions (mirrors the DELETE publish).
        for (date, _) in replacements.iter() {
            let mut gidx = match self.gidx_cache.write() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            gidx.retain(|(d, _), _| d != date);
            let mut parted = match self.parted_cache.write() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            parted.retain(|(d, _), _| d != date);
        }
        self.bump_rewrite_generation();
        if txid != 0 {
            crate::lock(&self.applied_updates).insert(txid);
        }
        Ok(true)
    }

    fn append(&self, schema: &[ColumnDef], date: Date, columns: Vec<MemColumn>) {
        // Serialize against DELETE publishes / seals: their filter and
        // this incremental attribute update must not interleave (§16).
        let _m = crate::lock(&self.mut_lock);
        // Maintain the sorted attribute for the designated ts column
        // in O(batch) before moving the columns in.
        let designated = schema.iter().position(|c| c.is_timestamp_column());
        if let Some(ts_idx) = designated {
            if let Some(MemColumn::Timestamp(values)) = columns.get(ts_idx) {
                if !values.is_empty() {
                    let mut sorted_map = match self.sorted.write() {
                        Ok(g) => g,
                        Err(p) => p.into_inner(),
                    };
                    let mut last_map = match self.last_ts.write() {
                        Ok(g) => g,
                        Err(p) => p.into_inner(),
                    };
                    let mut ok = sorted_map.get(&date).copied().unwrap_or(true);
                    if ok {
                        if let Some(&last) = last_map.get(&date) {
                            if let Some(&first) = values.first() {
                                if first < last {
                                    ok = false;
                                }
                            }
                        }
                        if ok {
                            for w in values.windows(2) {
                                if w[0] > w[1] {
                                    ok = false;
                                    break;
                                }
                            }
                        }
                    }
                    sorted_map.insert(date, ok);
                    if let Some(&last) = values.last() {
                        last_map.insert(date, last);
                    }
                    drop(last_map);
                    drop(sorted_map);
                }
            }
        }
        {
            let mut cache = match self.gidx_cache.write() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            cache.retain(|(d, _), _| *d != date);
        }
        let mut partitions = self.write();
        let entry = partitions
            .entry(date)
            .or_insert_with(|| schema.iter().map(MemColumn::empty_for_def).collect());
        for (dst, src) in entry.iter_mut().zip(columns) {
            dst.extend_from(src);
        }
    }

    /// Truncate partition `date` to `keep_rows` rows (leader rollback
    /// of a partially applied replicated statement; mirrors the disk
    /// `Table::truncate_partition_to`). Cached indexes for the date
    /// are dropped and the ts tail state is recomputed over the
    /// retained prefix (a prefix of a sorted column stays sorted, so
    /// the persisted sorted flag remains valid).
    fn truncate_to(&self, schema: &[ColumnDef], date: Date, keep_rows: usize) {
        let _m = crate::lock(&self.mut_lock);
        let last_ts = {
            let mut partitions = self.write();
            let Some(cols) = partitions.get_mut(&date) else {
                return;
            };
            for col in cols.iter_mut() {
                match col {
                    MemColumn::Bool(v) => v.truncate(keep_rows),
                    MemColumn::Short(v) => v.truncate(keep_rows),
                    MemColumn::Int(v) => v.truncate(keep_rows),
                    MemColumn::Long(v) => v.truncate(keep_rows),
                    MemColumn::Real(v) => v.truncate(keep_rows),
                    MemColumn::Float(v) => v.truncate(keep_rows),
                    MemColumn::Symbol(v) => v.truncate(keep_rows),
                    MemColumn::Timestamp(v) => v.truncate(keep_rows),
                    MemColumn::Numeric8 { coeff, .. } => coeff.truncate(keep_rows),
                    MemColumn::Numeric16 { coeff, .. } => coeff.truncate(keep_rows),
                    MemColumn::NumericVar { values, .. } => values.truncate(keep_rows),
                    MemColumn::Uuid(v) => v.truncate(keep_rows),
                }
            }
            let ts_idx = schema.iter().position(|c| c.is_timestamp_column());
            match ts_idx.and_then(|i| cols.get(i)) {
                Some(MemColumn::Timestamp(v)) => v.last().copied(),
                _ => None,
            }
        };
        {
            let mut cache = match self.gidx_cache.write() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            cache.retain(|(d, _), _| *d != date);
        }
        {
            let mut cache = match self.parted_cache.write() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            cache.retain(|(d, _), _| *d != date);
        }
        {
            let mut lm = match self.last_ts.write() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            match last_ts {
                Some(v) => {
                    lm.insert(date, v);
                }
                None => {
                    lm.remove(&date);
                }
            }
        }
        self.bump_rewrite_generation();
    }

    /// `sorted` attribute for `date` (in-memory). Unknown dates are
    /// treated as sorted (empty partitions are trivially sorted).
    fn sorted_flag(&self, date: Date) -> bool {
        match self.sorted.read() {
            Ok(g) => g.get(&date).copied().unwrap_or(true),
            Err(p) => p.into_inner().get(&date).copied().unwrap_or(true),
        }
    }

    /// Grouped index for one in-memory column (cached until append).
    fn group_index_cached(
        &self,
        date: Date,
        col_idx: usize,
        symbols: &[u32],
    ) -> Option<Arc<crate::attributes::GroupIndex>> {
        {
            let cache = match self.gidx_cache.read() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            if let Some(gi) = cache.get(&(date, col_idx)) {
                return Some(Arc::clone(gi));
            }
        }
        // F-13: a build failure (position beyond the u32 format)
        // degrades to no index; callers fall back to scanning.
        let gi = Arc::new(crate::attributes::GroupIndex::build(symbols).ok()?);
        let mut cache = match self.gidx_cache.write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if let Some(existing) = cache.get(&(date, col_idx)) {
            return Some(Arc::clone(existing));
        }
        cache.insert((date, col_idx), Arc::clone(&gi));
        Some(gi)
    }

    /// Parted index for a sealed in-memory partition, if any.
    pub(crate) fn parted_index(
        &self,
        date: Date,
        col_idx: usize,
    ) -> Option<Arc<crate::attributes::PartedIndex>> {
        let cache = match self.parted_cache.read() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        cache.get(&(date, col_idx)).map(Arc::clone)
    }

    /// Seal one in-memory partition clustered by column `col_idx`
    /// (must be a Symbol column): reorder every column vector by
    /// `(sym, ts, old_pos)` and record the parted index. Later
    /// appends form the tail. Returns `(rows, symbols)`.
    pub(crate) fn seal_partition(
        &self,
        schema: &[ColumnDef],
        date: Date,
        col_idx: usize,
    ) -> Result<(usize, usize)> {
        // A seal reorders vectors: it is a structural rewrite (§16), so
        // it takes the same mutation lock as append/DELETE publish and
        // bumps the generation an in-flight DELETE snapshot must match.
        let _m = crate::lock(&self.mut_lock);
        let symbols: Vec<u32> = {
            let partitions = self.read();
            let cols = partitions
                .get(&date)
                .ok_or_else(|| Error::TypeError(format!("no in-memory partition {date}")))?;
            match cols.get(col_idx) {
                Some(MemColumn::Symbol(v)) => v.clone(),
                _ => {
                    return Err(Error::ColumnTypeMismatch {
                        column: schema
                            .get(col_idx)
                            .map(|c| c.name.clone())
                            .unwrap_or_default(),
                        expected: ColumnType::Symbol,
                        found: schema
                            .get(col_idx)
                            .map(|c| c.ty)
                            .unwrap_or(ColumnType::Long),
                    })
                }
            }
        };
        let timestamps: Vec<i64> = {
            let partitions = self.read();
            let cols = partitions.get(&date).expect("partition checked above");
            match schema
                .iter()
                .position(|c| c.is_timestamp_column())
                .and_then(|i| cols.get(i))
            {
                Some(MemColumn::Timestamp(v)) => v.clone(),
                _ => Vec::new(),
            }
        };
        let rows = symbols.len();
        // Idempotent: already sealed over exactly these rows.
        if let Some(existing) = self.parted_index(date, col_idx) {
            if existing.body_rows() == rows {
                return Ok((rows, existing.num_symbols()));
            }
        }
        let (perm, offsets, num_symbols) = crate::cluster::compute_perm(&symbols, &timestamps)?;
        let parted = Arc::new(
            crate::attributes::PartedIndex::new(offsets, rows, num_symbols)
                .ok_or_else(|| Error::CorruptColumnFile("internal: parted offsets".into()))?,
        );
        {
            let mut partitions = self.write();
            let cols = partitions.get_mut(&date).expect("partition checked above");
            for col in cols.iter_mut() {
                *col = col.permuted(&perm);
            }
            // Publish the parted index UNDER the same partitions
            // write lock, atomically with the permuted columns:
            // overlap verification holds one read guard across its
            // index probe and its row reads and must never see
            // permuted columns under the previous index (#224).
            // Lock order partitions -> parted_cache, matching the
            // verifier; standalone parted_cache users hold no
            // partitions lock, so no cycle forms.
            {
                let mut cache = match self.parted_cache.write() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                cache.insert((date, col_idx), Arc::clone(&parted));
            }
            // Recompute sorted/last_ts over the rewritten storage.
            if let Some(ts_idx) = schema.iter().position(|c| c.is_timestamp_column()) {
                if let Some(MemColumn::Timestamp(v)) = cols.get(ts_idx) {
                    let sorted = crate::attributes::is_sorted(v);
                    let last = v.last().copied();
                    drop(partitions);
                    {
                        let mut sm = match self.sorted.write() {
                            Ok(g) => g,
                            Err(p) => p.into_inner(),
                        };
                        sm.insert(date, sorted);
                    }
                    {
                        let mut lm = match self.last_ts.write() {
                            Ok(g) => g,
                            Err(p) => p.into_inner(),
                        };
                        match last {
                            Some(vv) => {
                                lm.insert(date, vv);
                            }
                            None => {
                                lm.remove(&date);
                            }
                        }
                    }
                }
            }
        }
        {
            let mut cache = match self.gidx_cache.write() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            cache.retain(|(d, _), _| *d != date);
        }
        self.bump_rewrite_generation();
        Ok((rows, num_symbols))
    }
}

impl Default for MemTable {
    fn default() -> Self {
        Self::new()
    }
}

/// On-disk table handle: the Phase 1 [`Table`] behind a writer mutex,
/// plus a per-table partition cache (LRU by last use, bounded by
/// `EngineOptions::partition_cache_capacity`). Cached templates share
/// lazily-mapped columns and grouped indexes across queries; each query
/// takes a snapshot clone with a row-count watermark, so appends after
/// the snapshot are invisible to it. Writers bump the per-date
/// generation on append; snapshot acquisition validates generation +
/// live row count + closed flag and refreshes (extending cached grouped
/// indexes over the appended segment) when they diverge.
/// Buffer-only move flush hook for one [`DiskTable`] (R1): flushes and
/// drops the cached writer for the moving date without fsyncing the
/// source column files. See [`crate::tiering::MoveBufferHook`].
struct DiskMoveBufferHook {
    writers: std::sync::Weak<std::sync::Mutex<crate::table::WritersState>>,
}

impl crate::tiering::MoveBufferHook for DiskMoveBufferHook {
    fn drop_writer_buffers(&self, date: Date) -> Result<()> {
        // Lock discipline (deadlock fix): take ONLY the writer-cache
        // lock, never the owning `Mutex<Table>`. A writer blocked in
        // `TierRegistry::begin_write` on this date's finalization
        // fence still holds the table lock (catalog appends lock the
        // table before `Table::append` fences), while the mover is
        // inside that fence waiting for this hook to run — taking
        // the table lock here wedged both sides. The writer-cache
        // lock alone serializes against in-flight appends (they
        // hold it across their write), and a fenced writer has
        // written nothing yet, so dropping its cached writer here
        // is exact: its append reopens at the new tier location
        // once the fence opens. The date is marked dirty-evicted
        // (as `Table::drop_writer_for_date` did) so the next
        // `Table::flush` fsyncs the flushed column files by path;
        // a missing partition dir is a no-op there.
        let Some(writers) = self.writers.upgrade() else {
            return Ok(());
        };
        let mut state = crate::lock(&writers);
        if let Some(mut writer) = state.remove(date) {
            let flushed = writer.flush_buffers();
            state.mark_dirty(date);
            flushed?;
        }
        Ok(())
    }

    fn alive(&self) -> bool {
        self.writers.strong_count() > 0
    }
}

pub struct DiskTable {
    table: std::sync::Mutex<Table>,
    /// Tier registry captured at wrap time (R5): `Table::set_tiers`
    /// only runs before a `DiskTable` is built, so snapshots and
    /// tier lookups read this `Arc` directly instead of locking the
    /// table and cloning the whole `Table` per call. `None` for
    /// handles built outside a `Database`.
    tiers: Option<std::sync::Arc<crate::tiering::TierRegistry>>,
    cache: std::sync::Mutex<PartitionCacheState>,
    capacity: usize,
    /// Published (visible) row count per partition date — the atomic
    /// INSERT visibility watermark (design §2.3/§3.6). Seeded from
    /// physical column lengths at open (after recovery) and advanced
    /// only at statement/record publish points; physical rows beyond
    /// the watermark are invisible to snapshots. Physical storage is
    /// append-only between publishes, so `physical >= visible` is an
    /// invariant snapshots validate. Absent entry = not yet loaded:
    /// the first reader/writer lazy-loads it from physical lengths
    /// (writers pre-insert it before their first bytes land, so a
    /// concurrent reader can never lazy-load a mid-append tail).
    visible: std::sync::Mutex<HashMap<Date, usize>>,
    /// Live tombstone state per partition (design §4.3/DELETE):
    /// sibling of `visible`. `Some(None)` = seeded absent (pointer
    /// absent or inert); an absent entry = not yet loaded (lazy load
    /// on first snapshot, like `visible`). Read-only handles refresh
    /// via pointer-compare on every snapshot (§4.3 D13). DELETE
    /// itself never moves `visible` — physical positions are stable.
    deleted: std::sync::Mutex<HashMap<Date, Option<Arc<DeletedState>>>>,
    /// Published UPDATE overlay per partition (UPDATE design §4.3):
    /// the mirror of `deleted` — seeded lazily on first snapshot,
    /// refreshed by pointer-compare in read-only mode, swapped
    /// atomically by `publish_updated_batch` under the publish gate.
    updated: std::sync::Mutex<HashMap<Date, Option<Arc<UpdatedState>>>>,
    /// Opened read-only (another process holds the writer lock):
    /// snapshots refresh the visible watermark from physical lengths
    /// on every read, preserving the pre-A1 serving semantics (the
    /// writer process's publish state is not shared with this one).
    read_only: bool,
    /// Partitions recovery skipped as damaged (#468), captured at
    /// wrap time like `tiers`: the snapshot fast path must never
    /// reuse a cached template for a newly-registered damaged
    /// partition (the refresh path refuses via `Table::partition`).
    damaged: Option<std::sync::Arc<crate::database::DamagedRegistry>>,
}

#[derive(Default)]
struct PartitionCacheState {
    entries: HashMap<Date, CachedPartition>,
    generations: HashMap<Date, u64>,
    clock: u64,
    /// Cached `Table::partitions()` listing (Phase 7c Q12: a
    /// `read_dir` per query cost tens of µs even when warm). Cleared
    /// on every append/seal/invalidation — all catalog write paths
    /// bump generations there — and on cache clear. Partition dirs
    /// added by another process while the engine runs are picked up
    /// on reopen (single-writer contract).
    dates: Option<Vec<Date>>,
}

struct CachedPartition {
    template: Arc<Partition>,
    row_count: usize,
    generation: u64,
    closed: bool,
    /// Tier-registry epoch at template build time: a tier switch
    /// bumps it, forcing a refresh (the template's path — and its
    /// reader pin — belong to the old tier location).
    tier_epoch: u64,
    last_used: u64,
}

// ---------------------------------------------------------------------------
// Test/fault-inject pause hook for reader-vs-SEAL races (design §11).
// When armed, a grouped snapshot acquisition pauses deterministically
// right after it has captured AND pinned every snapshot, so a test can
// SEAL in that window and prove the in-flight statement still reads its
// own generation instead of failing on a removed file. One-shot and
// table-scoped so parallel tests cannot consume each other's arm; a
// 60 s safety timeout keeps a wedged test from hanging the suite.
// ---------------------------------------------------------------------------

#[cfg(any(test, feature = "fault-inject"))]
static SNAPSHOT_PAUSE_ARMED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static SNAPSHOT_PAUSE_REACHED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static SNAPSHOT_PAUSE_RELEASE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static SNAPSHOT_PAUSE_TABLE: Mutex<Option<String>> = Mutex::new(None);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn arm_snapshot_pause_for(table: &str) {
    SNAPSHOT_PAUSE_RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    SNAPSHOT_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
    *crate::lock(&SNAPSHOT_PAUSE_TABLE) = Some(table.to_string());
    SNAPSHOT_PAUSE_ARMED.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn snapshot_pause_reached() -> bool {
    SNAPSHOT_PAUSE_REACHED.load(std::sync::atomic::Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn release_snapshot_pause() {
    SNAPSHOT_PAUSE_RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
fn snapshot_pause_after_acquire(table: &str) {
    if !SNAPSHOT_PAUSE_ARMED.load(std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&SNAPSHOT_PAUSE_TABLE);
        if armed_for.as_deref() != Some(table) {
            return; // armed for another statement; leave the arm in place
        }
    }
    if !SNAPSHOT_PAUSE_ARMED.swap(false, std::sync::atomic::Ordering::SeqCst) {
        return;
    }
    SNAPSHOT_PAUSE_REACHED.store(true, std::sync::atomic::Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !SNAPSHOT_PAUSE_RELEASE.load(std::sync::atomic::Ordering::SeqCst) {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    SNAPSHOT_PAUSE_REACHED.store(false, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn snapshot_pause_after_acquire(_table: &str) {}

/// A consistent on-disk partition snapshot for one query.
pub(crate) struct DiskSnapshot {
    pub partition: Arc<Partition>,
    pub row_count: usize,
    /// Tombstone state pinned with this snapshot (design §10.1):
    /// the query sees exactly this bitmap for its whole duration,
    /// even if a DELETE publishes newer tombstones mid-query.
    /// `None` = no live `.deleted` pointer (pre-DELETE behaviour).
    /// Physical (replication-verification) snapshots always carry
    /// `None` — they read stored rows, tombstoned or not.
    pub deleted: Option<Arc<DeletedState>>,
    /// UPDATE overlay pinned with this snapshot (UPDATE design §4.3):
    /// the query sees exactly this patch set for its whole duration.
    /// `None` = no live `.updated` pointer; physical snapshots always
    /// carry `None` (they read stored rows, patched or not).
    pub updated: Option<Arc<UpdatedState>>,
}

fn watermark_mix(h: &mut u64, v: u64) {
    *h ^= v.wrapping_add(0x9e37_79b9_7f4a_7c15);
    *h = h.wrapping_mul(0x0000_0100_0000_01b3);
}

fn watermark_mix_bytes(h: &mut u64, bytes: &[u8]) {
    for &b in bytes {
        watermark_mix(h, u64::from(b));
    }
}

/// Mix a table's schema identity into a matview source fingerprint.
/// Any column add/drop/rename/retype/typmod change must move the
/// fingerprint even when the physical rewrite generation resets.
fn watermark_mix_schema(h: &mut u64, schema: &[ColumnDef], schema_version: u64) {
    watermark_mix(h, schema_version);
    watermark_mix(h, schema.len() as u64);
    for col in schema {
        watermark_mix_bytes(h, col.name.as_bytes());
        watermark_mix_bytes(h, col.ty.as_str().as_bytes());
        watermark_mix(h, u64::from(col.id));
        watermark_mix(h, u64::from(col.typmod as u32));
    }
}

// Fault hook (test/fault-inject only): park the first stable-count
// attempt for one partition root between resolving its storage
// directory and reading the count, so a test can flip the generation
// (a background-seal publish) inside that window deterministically.
// Root-scoped like the bg-seal pause: the state is process-global, so
// only counts under the armed root park.
#[cfg(any(test, feature = "fault-inject"))]
static LIVE_COUNT_PAUSE_ROOT: Mutex<Option<std::path::PathBuf>> = Mutex::new(None);
#[cfg(any(test, feature = "fault-inject"))]
static LIVE_COUNT_PAUSE_REACHED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static LIVE_COUNT_PAUSE_RELEASE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

/// Arm the stable-count window pause for partition roots under `root`.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub(crate) fn arm_live_count_pause(root: &Path) {
    use std::sync::atomic::Ordering::SeqCst;
    *crate::lock(&LIVE_COUNT_PAUSE_ROOT) = Some(root.to_path_buf());
    LIVE_COUNT_PAUSE_RELEASE.store(false, SeqCst);
    LIVE_COUNT_PAUSE_REACHED.store(false, SeqCst);
}

/// Wait until a stable count parks inside the window (30 s safety).
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub(crate) fn wait_live_count_pause(timeout: std::time::Duration) -> bool {
    use std::sync::atomic::Ordering::SeqCst;
    let deadline = std::time::Instant::now() + timeout;
    while std::time::Instant::now() < deadline {
        if LIVE_COUNT_PAUSE_REACHED.load(SeqCst) {
            return true;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    false
}

/// Release a parked stable count.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub(crate) fn release_live_count_pause() {
    LIVE_COUNT_PAUSE_RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
fn pause_live_count_window(root: &Path, attempt: u32) {
    use std::sync::atomic::Ordering::SeqCst;
    if attempt != 0 {
        return;
    }
    let applies = {
        let scoped = crate::lock(&LIVE_COUNT_PAUSE_ROOT);
        scoped.as_ref().is_some_and(|t| root.starts_with(t))
    };
    if !applies {
        return;
    }
    LIVE_COUNT_PAUSE_REACHED.store(true, SeqCst);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while !LIVE_COUNT_PAUSE_RELEASE.load(SeqCst) && std::time::Instant::now() < deadline {
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn pause_live_count_window(_root: &Path, _attempt: u32) {}

impl DiskTable {
    fn lock(&self) -> std::sync::MutexGuard<'_, Table> {
        crate::lock(&self.table)
    }

    fn note_append(&self, date: Date) {
        let mut cache = crate::lock(&self.cache);
        *cache.generations.entry(date).or_insert(0) += 1;
        cache.dates = None;
    }

    fn clear_cache(&self) {
        {
            let mut cache = crate::lock(&self.cache);
            cache.entries.clear();
            cache.generations.clear();
            cache.dates = None;
        }
        crate::lock(&self.deleted).clear();
        crate::lock(&self.updated).clear();
    }

    fn invalidate_date(&self, date: Date) {
        {
            let mut cache = crate::lock(&self.cache);
            cache.entries.remove(&date);
            *cache.generations.entry(date).or_insert(0) += 1;
            cache.dates = None;
        }
        crate::lock(&self.deleted).remove(&date);
        crate::lock(&self.updated).remove(&date);
    }

    /// Tombstone state for `date` at `physical_rows` (design §4.3):
    /// seeded map hit in writable mode; lazy validated load on first
    /// use; pointer-compare refresh in read-only mode (the `.deleted`
    /// file is re-stated on every snapshot so a second writer's
    /// publish becomes visible without a restart — D13). Corrupt
    /// live pointers propagate as [`Error::CorruptColumnFile`].
    fn deleted_state_for(
        &self,
        date: Date,
        partition_root: &Path,
        physical_rows: usize,
    ) -> Result<Option<Arc<DeletedState>>> {
        let seeded = crate::lock(&self.deleted).get(&date).cloned();
        let loaded = if self.read_only {
            // §5.2 step 4: with a strict manifest, the certified
            // overlay (reconstructed from its recorded pointer
            // bytes) is authoritative and the on-disk pointer —
            // possibly newer/uncertified — is ignored entirely.
            // #459: a strict manifest with a missing/corrupt
            // certified payload refuses here — never the uncertified
            // on-disk pointer fallback below.
            let view = match crate::types::read_schema_file(&partition_root.join(".schema")) {
                Ok(schema) => crate::manifest_recovery::read_only_manifest_view(
                    partition_root,
                    &crate::partition::resolve_storage_dir(partition_root),
                    &schema,
                )?,
                Err(_) => None,
            };
            match view {
                Some(v) => v.deleted,
                None => {
                    let cached = seeded.as_ref().and_then(|s| s.as_ref());
                    crate::partition::load_deleted_state_cached(
                        partition_root,
                        physical_rows as u64,
                        cached,
                    )?
                }
            }
        } else if let Some(state) = seeded {
            match &state {
                None => return Ok(state),
                Some(s) => {
                    // A layout event that bypassed this handle's
                    // invalidation (Table-level auto-seal flips
                    // CURRENT without a catalog generation bump)
                    // leaves the seeded state bound to the old
                    // generation/layout: its bits would tombstone
                    // the wrong rows in the new layout. Re-validate
                    // the binding on every seeded hit and reload
                    // from disk when it moved (the seal filters
                    // tombstones, so the reload normally finds the
                    // pointer gone/inert). Cost: one CURRENT read +
                    // one `.layout`/`.parted` derivation, only on
                    // partitions that carry tombstones.
                    let live_gen = crate::partition::live_generation_name(partition_root);
                    let layout = crate::partition::current_layout_desc(partition_root)?;
                    if s.gen_name == live_gen && s.layout == layout {
                        return Ok(state);
                    }
                    crate::partition::load_deleted_state(partition_root, physical_rows as u64)?
                }
            }
        } else {
            crate::partition::load_deleted_state(partition_root, physical_rows as u64)?
        };
        crate::lock(&self.deleted).insert(date, loaded.clone());
        Ok(loaded)
    }

    /// UPDATE overlay state for `date` at `physical_rows` (UPDATE
    /// design §4.3): the exact mirror of [`Self::deleted_state_for`]
    /// over the `updated` map — seeded hit with live gen/layout
    /// revalidation in writable mode, pointer-compare refresh in
    /// read-only mode, lazy validated load on first use.
    fn updated_state_for(
        &self,
        date: Date,
        partition_root: &Path,
        physical_rows: usize,
        schema: &[ColumnDef],
    ) -> Result<Option<Arc<UpdatedState>>> {
        let seeded = crate::lock(&self.updated).get(&date).cloned();
        let loaded = if self.read_only {
            // §5.2 step 4: certified manifest overlay wins over
            // the on-disk pointer (mirrors `deleted_state_for`).
            // #459: missing certified payload refuses (`?`), never
            // the uncertified on-disk fallback.
            let view = crate::manifest_recovery::read_only_manifest_view(
                partition_root,
                &crate::partition::resolve_storage_dir(partition_root),
                schema,
            )?;
            match view {
                Some(v) => v.updated,
                None => {
                    let cached = seeded.as_ref().and_then(|s| s.as_ref());
                    crate::partition::load_updated_state_cached(
                        partition_root,
                        physical_rows as u64,
                        schema,
                        cached,
                    )?
                }
            }
        } else if let Some(state) = seeded {
            match &state {
                None => return Ok(state),
                Some(s) => {
                    let live_gen = crate::partition::live_generation_name(partition_root);
                    let layout = crate::partition::current_layout_desc(partition_root)?;
                    if s.gen_name == live_gen && s.layout == layout {
                        return Ok(state);
                    }
                    crate::partition::load_updated_state(
                        partition_root,
                        physical_rows as u64,
                        schema,
                    )?
                }
            }
        } else {
            crate::partition::load_updated_state(partition_root, physical_rows as u64, schema)?
        };
        crate::lock(&self.updated).insert(date, loaded.clone());
        Ok(loaded)
    }

    /// Live row count of `date` read from a single resolved generation.
    ///
    /// A background-seal publish flips `CURRENT` and deletes the
    /// superseded generation's files without holding the table lock,
    /// so a plain construct-then-stat can resolve the old generation,
    /// lose its files to the publish, and read 0 for a healthy
    /// partition (missing column files stat as empty). Re-resolve
    /// after the read: if the generation moved under us, retry on
    /// the new one. Publishes are one-shot flips, so a few attempts
    /// converge; persistent flipping errors rather than guessing.
    fn stable_live_row_count(&self, date: Date) -> Result<usize> {
        for attempt in 0..8 {
            let part = {
                let table = self.lock();
                table.partition(date)?
            };
            let resolved_at_open = part.storage_dir().to_path_buf();
            let root = part.path().to_path_buf();
            pause_live_count_window(&root, attempt);
            let rc = part.live_row_count()?;
            if crate::partition::resolve_storage_dir(&root) == resolved_at_open {
                return Ok(rc);
            }
            if attempt + 1 < 8 {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
        Err(Error::TypeError(
            "partition generation changed repeatedly during row count".into(),
        ))
    }

    /// Current published row count for `date`, lazy-loading it from
    /// physical lengths when absent (the caller holds the handle's
    /// publish-read lock, or no publish is in flight). Read-only
    /// handles refresh from physical lengths on every call. Errors
    /// propagate: a lazy load against a corrupt partition must not
    /// silently publish a guessed count.
    fn visible_count(&self, date: Date) -> Result<usize> {
        // Live files only ever hold committed rows (the COPY
        // frontend lands Segment files and merges at commit), so
        // physical lengths are the visibility truth here.
        if self.read_only {
            let physical = self.stable_live_row_count(date)?;
            crate::lock(&self.visible).insert(date, physical);
            return Ok(physical);
        }
        if let Some(v) = crate::lock(&self.visible).get(&date).copied() {
            return Ok(v);
        }
        let seeded = self.stable_live_row_count(date)?;
        let mut visible = crate::lock(&self.visible);
        Ok(*visible.entry(date).or_insert(seeded))
    }

    /// Pre-insert the visible entry for `date` (lazy-loading the
    /// pre-append count when absent) and return it. Writers call this
    /// BEFORE their first bytes land so a concurrent reader observes
    /// the pre-append watermark instead of lazy-loading a tail.
    fn ensure_visible_entry(&self, date: Date) -> Result<usize> {
        self.visible_count(date)
    }

    /// Publish `rows` as the visible count for `date` (monotonic: a
    /// publish never lowers the watermark — idempotent replay of an
    /// already-covered append must not hide later rows; rollback via
    /// `truncate_partition_date` sets the absolute count instead).
    /// Caller holds the handle's publish-write lock. Bumps the cache
    /// generation so cached templates refresh at the new watermark.
    fn publish_visible_inner(&self, date: Date, rows: usize) {
        {
            let mut visible = crate::lock(&self.visible);
            let entry = visible.entry(date).or_insert(rows);
            *entry = (*entry).max(rows);
        }
        self.note_append(date);
    }

    /// Set the visible count for `date` absolutely (rollback/truncate
    /// paths, where physical rows were just cut to match). Caller
    /// holds the handle's publish-write lock.
    fn set_visible_inner(&self, date: Date, rows: usize) {
        crate::lock(&self.visible).insert(date, rows);
    }

    /// Snapshot of the visible-watermark map (ALTER handle swap
    /// carries watermarks over verbatim — row counts never change
    /// under ALTER, design §4.3 step 5).
    pub(crate) fn visible_map_snapshot(&self) -> HashMap<Date, usize> {
        crate::lock(&self.visible).clone()
    }

    /// Replace the visible-watermark map (ALTER swap seeding: the
    /// old handle's published counts, not a fresh physical scan —
    /// an unpublished in-place tail must stay invisible).
    pub(crate) fn seed_visible_map(&self, map: HashMap<Date, usize>) {
        *crate::lock(&self.visible) = map;
    }

    /// Snapshot of the seeded tombstone-state map (ALTER handle swap
    /// carries it over verbatim, exactly like the visible watermarks:
    /// row positions and tombstone bits do not change under ALTER,
    /// and `deleted_state_for` revalidates gen/layout on use).
    pub(crate) fn deleted_map_snapshot(&self) -> HashMap<Date, Option<Arc<DeletedState>>> {
        crate::lock(&self.deleted).clone()
    }

    /// Replace the seeded tombstone-state map (ALTER swap seeding).
    /// Without this the replacement handle starts with no tombstones
    /// seeded, so `live_row_count_fast` counts deleted rows as live
    /// until the first snapshot lazy-loads them (#230 review, #249
    /// follow-up: 5/600 ALTER-swap overcounts).
    pub(crate) fn seed_deleted_map(&self, map: HashMap<Date, Option<Arc<DeletedState>>>) {
        *crate::lock(&self.deleted) = map;
    }

    /// Set individual visible-watermark entries absolutely
    /// (snapshot-install seeding from the manifest's `visible`
    /// section, design §5.4): entries for dates not listed keep
    /// their physical-scan seeding.
    pub(crate) fn seed_visible_entries(&self, entries: &[(Date, usize)]) {
        let mut visible = crate::lock(&self.visible);
        for &(date, rows) in entries {
            visible.insert(date, rows);
        }
    }

    /// Flush and drop every cached column writer (ALTER/RENAME
    /// publish: writers hold old-generation paths open — on Windows
    /// they would block renames/deletes, and a stale writer could
    /// otherwise append into a superseded generation).
    pub(crate) fn drop_all_writers(&self) {
        self.lock().drop_all_writers();
    }

    /// Physical (watermark-bypassing) snapshot for `date`: a fresh,
    /// uncached partition at the live physical row count. Replication
    /// overlap verification reads through this so rows appended
    /// earlier in the same record (physical but not yet published)
    /// verify correctly. Caller holds the publish-read lock.
    fn snapshot_physical_inner(&self, date: Date) -> Result<DiskSnapshot> {
        let table = self.lock();
        let p = table.partition(date)?;
        let rc = p.live_row_count()?;
        // Pin the generation's files/metadata while the table lock is
        // held: a concurrent SEAL removes the superseded files under
        // this same lock, so a later lazy column open in the scan would
        // otherwise fail with CorruptColumnFile.
        p.pin_snapshot_state();
        drop(table);
        p.set_row_count_hint(rc);
        Ok(DiskSnapshot {
            partition: Arc::new(p),
            row_count: rc,
            // Physical snapshot: replication verification reads
            // stored rows verbatim, tombstoned or not (§10.3
            // covers SQL readers; internal verification is not one).
            deleted: None,
            updated: None,
        })
    }

    /// Partition dates, cached across queries (Phase 7c Q12: a
    /// `read_dir` per query dominated point lookups). Invalidated on
    /// every catalog write path above; see `PartitionCacheState::dates`.
    fn dates(&self) -> Result<Vec<Date>> {
        {
            let cache = crate::lock(&self.cache);
            if let Some(dates) = &cache.dates {
                return Ok(dates.clone());
            }
        }
        let dates = self.lock().partitions()?;
        let mut cache = crate::lock(&self.cache);
        // A concurrent write may have invalidated while we listed;
        // only populate when still empty.
        if cache.dates.is_none() {
            cache.dates = Some(dates.clone());
        }
        Ok(dates)
    }

    /// Snapshot `date` at the published watermark (`physical_only =
    /// false`, the query path) or at the live physical row count
    /// (`true`, replication verification). The caller holds the
    /// handle's publish-read lock (single `disk_snapshot`, or one
    /// grouped acquisition for a whole query) so the watermark cannot
    /// advance mid-acquisition. Cache entries keep tracking PHYSICAL
    /// row counts (template freshness); only the returned snapshot
    /// watermark is the visible count.
    /// Current tier-registry epoch for `date` (0 without tiering).
    /// R5: reads the registry captured at wrap time, and a hot-only
    /// registry (no tier to switch to, so the epoch never moves)
    /// answers 0 without touching the epochs lock — no tiering
    /// configured stays off every snapshot's lock path.
    fn tier_epoch(&self, date: Date) -> u64 {
        match &self.tiers {
            Some(registry) if !registry.is_hot_only() => registry.epoch(date),
            _ => 0,
        }
    }

    fn snapshot_inner(&self, date: Date, physical_only: bool) -> Result<DiskSnapshot> {
        let visible = if physical_only {
            None
        } else {
            Some(self.visible_count(date)?)
        };
        let watermark = |physical: usize, part_path: &Path| -> Result<usize> {
            match visible {
                Some(v) if v > physical => {
                    // L2/H4: a missing partition directory is media loss
                    // / a missing tier root, not "corrupt column files".
                    if !part_path.is_dir() {
                        return Err(Error::TierUnavailable(format!(
                            "partition directory {} for {date} is missing (tier root \
                             missing/unmounted or data removed externally); visible rows \
                             {v} but no partition files are present",
                            part_path.display()
                        )));
                    }
                    Err(Error::CorruptColumnFile(format!(
                        "visible rows {v} exceed physical rows {physical} for partition {date} \
                         (column files truncated outside the publish path?)"
                    )))
                }
                Some(v) => Ok(v),
                None => Ok(physical),
            }
        };
        if self.capacity == 0 {
            // Hold the disk lock across the row-count read: unlocked,
            // it can race a concurrent column flush and observe torn
            // file lengths (Phase 7e flake).
            let table = self.lock();
            let mut p = table.partition(date)?;
            let rc_physical = p.scan_row_count(physical_only)?;
            p.pin_snapshot_state();
            drop(table);
            let rc = watermark(rc_physical, p.path())?;
            let deleted = if physical_only {
                None
            } else {
                self.deleted_state_for(date, p.path(), rc_physical)?
            };
            let updated = if physical_only {
                None
            } else {
                let schema = p.schema().to_vec();
                self.updated_state_for(date, p.path(), rc_physical, &schema)?
            };
            p.set_deleted_state(deleted.clone());
            p.set_updated_state(updated.clone());
            p.set_row_count_hint(rc);
            return Ok(DiskSnapshot {
                partition: Arc::new(p),
                row_count: rc,
                deleted,
                updated,
            });
        }
        // Fast path: cached template still current.
        let tier_epoch = self.tier_epoch(date);
        {
            let mut cache = crate::lock(&self.cache);
            let gen = cache.generations.get(&date).copied().unwrap_or(0);
            cache.clock += 1;
            let used = cache.clock;
            if let Some(entry) = cache.entries.get_mut(&date) {
                // Closed partitions are immutable under the engine
                // contract: appends to them fail, and every in-process
                // seal/close bumps this date's generation via
                // `invalidate_date`, so a closed entry at the current
                // generation needs no metadata revalidation (Phase 7c
                // Q12: per-column metadata + `.closed` probe cost
                // ~150-260µs/query warm). The CURRENT/storage_dir
                // check stays even for closed entries: a background
                // seal queued by a since-dropped engine can flip the
                // generation without bumping THIS handle's generation
                // (see the refresh-path reuse check below). Open
                // partitions keep the full check below (also catches
                // the Table-level auto-seal, which flips CURRENT for
                // older partitions without a catalog generation bump).
                let closed_current = entry.closed
                    && entry.generation == gen
                    && entry.tier_epoch == tier_epoch
                    && crate::partition::resolve_storage_dir(entry.template.path())
                        == entry.template.storage_dir();
                // `storage_dir` check: a seal flips CURRENT to a new
                // generation under the same row count — the template
                // must be refreshed when the live generation moved.
                // F3: visible snapshots never reuse a template whose
                // sidecar verdict failed — closed shortcut included.
                // #468: likewise never reuse a template for a
                // partition registered damaged since (the refresh
                // path below refuses via `Table::partition`).
                let damaged_cached = self
                    .damaged
                    .as_ref()
                    .is_some_and(|r| r.contains_raw(entry.template.path()));
                if !damaged_cached
                    && (closed_current
                        || (entry.generation == gen
                            && entry.tier_epoch == tier_epoch
                            && crate::partition::resolve_storage_dir(entry.template.path())
                                == entry.template.storage_dir()
                            && entry.template.scan_row_count(physical_only).ok()
                                == Some(entry.row_count)
                            && entry.template.is_closed() == entry.closed))
                    && (physical_only || entry.template.live_row_count().is_ok())
                {
                    entry.last_used = used;
                    let cached_path = entry.template.path().to_path_buf();
                    let rc = watermark(entry.row_count, &cached_path)?;
                    let deleted = if physical_only {
                        None
                    } else {
                        self.deleted_state_for(date, entry.template.path(), entry.row_count)?
                    };
                    let updated = if physical_only {
                        None
                    } else {
                        let schema = entry.template.schema().to_vec();
                        self.updated_state_for(
                            date,
                            entry.template.path(),
                            entry.row_count,
                            &schema,
                        )?
                    };
                    let mut snap = entry.template.snapshot_clone(rc);
                    snap.set_deleted_state(deleted.clone());
                    snap.set_updated_state(updated.clone());
                    return Ok(DiskSnapshot {
                        partition: Arc::new(snap),
                        row_count: rc,
                        deleted,
                        updated,
                    });
                }
            }
        }
        // Refresh path: flush writers and build a new template.
        // The row count is read while still holding the disk lock —
        // after `partition()` returns the lock would be dropped and
        // the unlocked length read could race a concurrent flush
        // (torn lengths, Phase 7e flake).
        let (mut fresh, rc) = {
            let table = self.lock();
            let fresh = table.partition(date)?;
            // F3: scan_row_count so a memoized sidecar bit-rot
            // verdict refuses visible snapshots here too (physical
            // snapshots keep pure metadata counts for replay).
            let rc = fresh.scan_row_count(physical_only)?;
            // Pin under the table lock so a SEAL cannot remove a column
            // file before the scan opens it, and cannot change `.attrs`
            // out from under this generation's row order.
            fresh.pin_snapshot_state();
            (fresh, rc)
        };
        let closed = fresh.is_closed();
        let mut cache = crate::lock(&self.cache);
        let gen = cache.generations.get(&date).copied().unwrap_or(0);
        if let Some(entry) = cache.entries.get(&date) {
            // `storage_dir` must match the freshly resolved template's:
            // a seal can flip CURRENT under the same row count /
            // cache generation / closed flag (e.g. a bg-seal job queued
            // by a dropped engine publishing after reopen, which
            // invalidates the OLD handle only). Reusing the pre-flip
            // template then scans rows in stale coordinates.
            if entry.row_count == rc
                && entry.generation == gen
                && entry.tier_epoch == tier_epoch
                && entry.closed == closed
                && entry.template.storage_dir() == fresh.storage_dir()
            {
                cache.clock += 1;
                let used = cache.clock;
                let entry = cache.entries.get_mut(&date).ok_or_else(|| {
                    Error::TypeError("internal: partition cache entry vanished".into())
                })?;
                entry.last_used = used;
                let cached_path2 = entry.template.path().to_path_buf();
                let rc_visible = watermark(rc, &cached_path2)?;
                let deleted = if physical_only {
                    None
                } else {
                    self.deleted_state_for(date, entry.template.path(), rc)?
                };
                let updated = if physical_only {
                    None
                } else {
                    let schema = entry.template.schema().to_vec();
                    self.updated_state_for(date, entry.template.path(), rc, &schema)?
                };
                let mut snap = entry.template.snapshot_clone(rc_visible);
                snap.set_deleted_state(deleted.clone());
                snap.set_updated_state(updated.clone());
                return Ok(DiskSnapshot {
                    partition: Arc::new(snap),
                    row_count: rc_visible,
                    deleted,
                    updated,
                });
            }
            if !closed
                && !entry.closed
                && rc >= entry.row_count
                && entry.template.storage_dir() == fresh.storage_dir()
            {
                let old_rows = entry.row_count;
                for (col, gi) in entry.template.cached_group_indexes() {
                    if gi.row_count() != old_rows {
                        continue;
                    }
                    if rc == old_rows {
                        fresh.seed_group_index(&col, gi);
                    } else if let Ok(syms) = fresh.symbol_column(&col) {
                        let seg = &syms[old_rows..rc.min(syms.len())];
                        if seg.len() == rc - old_rows {
                            if let Ok(extended) = gi.extended(seg, old_rows) {
                                fresh.seed_group_index(&col, Arc::new(extended));
                            }
                        }
                    }
                }
            }
        }
        let deleted = if physical_only {
            None
        } else {
            self.deleted_state_for(date, fresh.path(), rc)?
        };
        let updated = if physical_only {
            None
        } else {
            let schema = fresh.schema().to_vec();
            self.updated_state_for(date, fresh.path(), rc, &schema)?
        };
        fresh.set_deleted_state(deleted.clone());
        fresh.set_updated_state(updated.clone());
        fresh.set_row_count_hint(rc);
        let fresh_path = fresh.path().to_path_buf();
        let template = Arc::new(fresh);
        cache.clock += 1;
        let used = cache.clock;
        cache.entries.insert(
            date,
            CachedPartition {
                template: Arc::clone(&template),
                row_count: rc,
                generation: gen,
                closed,
                tier_epoch,
                last_used: used,
            },
        );
        while cache.entries.len() > self.capacity {
            let lru = cache
                .entries
                .iter()
                .min_by_key(|(_, e)| e.last_used)
                .map(|(d, _)| *d);
            match lru {
                Some(d) => {
                    cache.entries.remove(&d);
                }
                None => break,
            }
        }
        let rc_visible = watermark(rc, &fresh_path)?;
        let snap = template.snapshot_clone(rc_visible);
        Ok(DiskSnapshot {
            partition: Arc::new(snap),
            row_count: rc_visible,
            deleted,
            updated,
        })
    }
}

/// The storage kind behind a [`TableHandle`].
pub enum TableKind {
    /// Owned column vectors.
    Mem(Arc<MemTable>),
    /// Phase 1 mmap column files.
    Disk(Arc<DiskTable>),
}

/// A catalog entry: a table name, its schema and its storage.
pub struct TableHandle {
    name: String,
    schema: Vec<ColumnDef>,
    kind: TableKind,
    /// `CLUSTER BY` symbol column (Phase 7a), when configured.
    cluster_by: Option<String>,
    /// PRIMARY KEY column names, in key order (empty = unkeyed table).
    /// Keyed-table uniqueness/upsert design: see `src/sql/keyed.rs`
    /// and `docs/USER-GUIDE.md`. Persisted on disk as the stable
    /// column ids in the table-level `<root>/<table>.primarykey`
    /// file (beside `<table>.cluster`) and in the WAL `CreateTable`
    /// payload (trailing ids, keyed tables only); loaded at
    /// discovery/apply. Tables without a key pay only this
    /// empty-vec check on the append seam.
    primary_key: Vec<String>,
    /// In-memory live-key index for keyed tables (canonical key
    /// encodings → membership), so enforcement costs O(batch)
    /// instead of a full scan per statement. Shared (`Arc`) across
    /// handle swaps: ALTER/RENAME publish hands this same index to
    /// the successor handle, so it stays exact without a rebuild.
    /// Unkeyed tables hold an always-empty index. See
    /// `super::keyed::PkIndex` for the maintenance seams and bounds.
    pk_index: std::sync::Arc<super::keyed::PkIndex>,
    /// Schema version (design §4.1): 1 at CREATE, +1 per ALTER.
    /// Loaded from the `.schema` `#version` header at discovery;
    /// in-memory/virtual handles are version 1 until ALTER swaps
    /// the handle (B5).
    schema_version: u64,
    /// Stable table id (design §4.1 `#table` header); `0` = unset
    /// (virtual handles). Advisory identity — names stay primary.
    table_id: u64,
    /// Serializes whole-statement writers on this table (standalone
    /// appends, seal, close, direct `append_rows`): statement-level
    /// atomicity needs one writer at a time so publish targets are
    /// computed against a stable pre-statement watermark. Replicated
    /// apply is serialized by the engine repl write lock instead and
    /// does not take this lock (except seal/close apply, which keeps
    /// the standalone ordering identical in both modes). Reentrant
    /// because layered paths re-acquire it on the same thread
    /// (standalone `SEAL`/`ALTER` publish wrapping per-partition
    /// helpers that take it themselves), design §2.5.
    /// so the standalone COPY commit can hold it across segment
    /// allocation + journal + the apply-time merge (which re-takes
    /// it): INSERTs then wait only for that short commit window,
    /// never for streaming.
    commit_lock: std::sync::Arc<parking_lot::ReentrantMutex<()>>,
    /// Serializes DELETE vs DELETE on this table (design §6.1/§12):
    /// held for the whole standalone DELETE statement (scan +
    /// commit). INSERT/COPY/SELECT never take it, so a long scan
    /// never stalls appends — their rows simply land beyond the
    /// DELETE's statement snapshot and survive (§2.2). Reentrant
    /// since keyed-table upserts (`ON CONFLICT DO UPDATE`) hold it
    /// across their internal UPDATE calls on the same thread; the
    /// lock order is always delete_lock before commit_lock.
    delete_lock: parking_lot::ReentrantMutex<()>,
    /// Set when this handle is superseded in the catalog (ALTER /
    /// RENAME swap, design §2.5): snapshot acquisition on a retired
    /// handle fails `SchemaChanged` instead of reading the old
    /// generation under the new schema (or vice versa). In-flight
    /// snapshots already acquired keep reading the old generation.
    retired: std::sync::atomic::AtomicBool,
    /// In-place layout generation (review N2): bumped by
    /// operations that replace the table's row contents without
    /// swapping the handle (TRUNCATE). Explicit transactions record
    /// this at statement/staging time and reject a COMMIT with
    /// `SchemaChanged` (40001) if it changed, rather than silently
    /// committing writes that no longer match the table contents.
    layout_generation: std::sync::atomic::AtomicU64,
    /// Publish gate for the visible-row watermark (design §3.6):
    /// snapshot acquisition takes it read-shared (grouped, once per
    /// query, so a multi-partition query cannot straddle a publish);
    /// publishing takes it write-exclusive briefly to advance the
    /// watermark map. Held only for map/cache bookkeeping — never
    /// across appends, flushes or scans.
    ///
    /// F-08 / #414: the read hold ends when a `DiskSnapshot` is
    /// built, so a concurrent rollback truncate
    /// (`truncate_partition_date`, write hold) could shorten column
    /// files under mmaps an in-flight query still holds via
    /// `Arc<Mmap>` — the SIGBUS-class window the audit describes.
    /// Closed without copy-on-write by the #414 invariant: a live
    /// cut refuses `keep_rows < W` (the published watermark, see
    /// `check_live_cut_above_published`), and published readers
    /// only touch bytes below `W`; the one cut shape that goes
    /// below `W` (boot heal / torn-tail replay) runs only at node
    /// start, after the previous incarnation fully drained its
    /// in-flight applies (`RaftRuntime::shutdown`), so no mapping
    /// from that incarnation exists. Holding the read gate inside
    /// `DiskSnapshot` for its lifetime would instead serialize
    /// every publish/rollback behind long scans, violating
    /// live-INSERT priority.
    publish_gate: PublishGate,
    /// Subscription cursor watermark (PUBSUB design §5.1). Advanced
    /// *inside* the publish gate write hold that makes rows visible,
    /// so a baseline captured under one gate read sees exactly the
    /// commits with `seq <= publish_seq`. `applied_seq` advances after
    /// the gate is released and must not be used as this cursor.
    pub(crate) publish_seq: std::sync::atomic::AtomicU64,
    /// Live subscription ring for this table (PUBSUB design §5.2).
    /// Server-only: subscriptions are a server feature; the engine
    /// library has no feed and leaves this uninitialised.
    #[cfg(feature = "server")]
    pub(crate) subscription_hub: Arc<super::subscription::SubscriptionHub>,
    /// Declared table constraints, as seen by the `information_schema`
    /// and `pg_constraint` views. Empty until the keyed-table branch
    /// calls `set_constraints` — never invented from column types.
    constraints: ConstraintStore,
    /// Cumulative tuple counters behind `pg_stat_user_tables`. Lock-free:
    /// the INSERT path pays one relaxed atomic add per batch. Shared with
    /// the in-memory table so its DELETE/UPDATE publishes bump the same
    /// counters the catalog view reads.
    stats: Arc<TableStats>,
}

/// Writer-preferring read/write gate for atomic publish (design
/// §3.6). Readers share; the (brief) publisher takes it exclusively.
/// Once a writer is QUEUED, new readers block instead of barging in
/// ahead of it: on Windows `SRWLOCK` (std `RwLock`) a steady stream
/// of staggered readers can starve a waiting writer indefinitely —
/// measured in the Raft visibility test, where three polling
/// readers repeatedly delayed the state-machine apply's publish
/// under parallel-suite load until entry replies timed out far
/// downstream. Writers among themselves are not FIFO (publishers
/// are effectively serialized upstream: standalone by
/// `commit_lock`, replicated by the apply order), but every queued
/// writer eventually wins ahead of any new reader.
pub(crate) struct PublishGate {
    state: Mutex<PublishGateState>,
    available: Condvar,
}

#[derive(Default)]
struct PublishGateState {
    readers: usize,
    writer_active: bool,
    writers_waiting: usize,
}

/// Shared (read) hold on a [`PublishGate`]; released on drop.
struct PublishReadGuard<'a> {
    gate: &'a PublishGate,
}

/// Exclusive (write) hold on a [`PublishGate`]; released on drop.
pub(crate) struct PublishWriteGuard<'a> {
    gate: &'a PublishGate,
}

impl PublishGate {
    fn new() -> Self {
        PublishGate {
            state: Mutex::new(PublishGateState::default()),
            available: Condvar::new(),
        }
    }

    /// Lock the gate state, recovering the guard if a previous
    /// holder panicked (same poison discipline as [`crate::lock`]).
    fn lock_state(&self) -> std::sync::MutexGuard<'_, PublishGateState> {
        crate::lock(&self.state)
    }

    fn wait<'a>(
        &self,
        guard: std::sync::MutexGuard<'a, PublishGateState>,
    ) -> std::sync::MutexGuard<'a, PublishGateState> {
        match self.available.wait(guard) {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    /// Acquire a shared hold, blocking while a writer is active OR
    /// waiting (writer preference — no reader barging).
    fn read(&self) -> PublishReadGuard<'_> {
        let mut state = self.lock_state();
        while state.writer_active || state.writers_waiting > 0 {
            state = self.wait(state);
        }
        state.readers += 1;
        PublishReadGuard { gate: self }
    }

    /// Acquire the exclusive hold, blocking until all current
    /// readers drain and any earlier writer finishes.
    pub(crate) fn write(&self) -> PublishWriteGuard<'_> {
        let mut state = self.lock_state();
        state.writers_waiting += 1;
        while state.writer_active || state.readers > 0 {
            state = self.wait(state);
        }
        state.writers_waiting -= 1;
        state.writer_active = true;
        PublishWriteGuard { gate: self }
    }
}

impl Drop for PublishReadGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.gate.lock_state();
        state.readers -= 1;
        if state.readers == 0 {
            // Wake a queued writer (readers cannot barge ahead of
            // it); harmless when nobody waits.
            self.gate.available.notify_all();
        }
    }
}

impl Drop for PublishWriteGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.gate.lock_state();
        state.writer_active = false;
        self.gate.available.notify_all();
    }
}

/// RAII wrapper around a per-table commit/delete guard that registers
/// the holder with the runtime watchdog (`crate::rt_watchdog`) for its
/// whole lifetime and unregisters on drop.  Guards are used purely as
/// RAII tokens at every call site (held, option-wrapped, vec-collected,
/// explicitly dropped — never inspected), so the wrapper is a drop-in
/// replacement for the raw `parking_lot` guard while making the holder
/// of a wedged guard identifiable by kind, table, thread and site.
pub(crate) struct TrackedGuard<'a> {
    inner: parking_lot::ReentrantMutexGuard<'a, ()>,
    id: u64,
}

impl<'a> std::ops::Deref for TrackedGuard<'a> {
    type Target = parking_lot::ReentrantMutexGuard<'a, ()>;
    fn deref(&self) -> &Self::Target {
        &self.inner
    }
}

impl Drop for TrackedGuard<'_> {
    fn drop(&mut self) {
        crate::rt_watchdog::unregister_guard(self.id);
    }
}

/// #414 live-cut invariant (see `TableHandle::truncate_partition_date`):
/// refuse `keep_rows < W`, where `W` is this handle's published
/// (visible) row count for `date` when one has been published.
/// An absent entry means no reader ever snapshot this partition
/// through this handle, so there is no published watermark to
/// strand; the lazy-load in `visible_count` would only restate
/// the physical length, which a legitimate rollback of an
/// unpublished tail is exactly entitled to cut below.
///
/// This is a returned error, deliberately NOT a panic (#414
/// production-hit review): a panic here unwinds through rollback
/// cleanup that callers only complete on the `Err` path
/// (auto-seal holds, WAL poison/outcome-unknown handling) and
/// kills the connection or SM-apply task; the locks themselves
/// would survive (`crate::lock` recovers poison, the publish
/// gate guard drops cleanly), but the torn caller state would
/// not. `Err` keeps the refusal loud (callers poison/log) with
/// the partition untouched — the check runs before any cut.
fn check_live_cut_above_published(
    disk: &DiskTable,
    table: &str,
    date: Date,
    keep_rows: u64,
) -> Result<()> {
    if let Some(w) = crate::lock(&disk.visible).get(&date).copied() {
        if keep_rows < w as u64 {
            return Err(Error::CorruptColumnFile(format!(
                "#414: live cut to {keep_rows} rows goes below the published \
                 row count {w} for table {table:?} partition {date}; cuts below \
                 the published watermark are boot-only (previous incarnation \
                 drained, no mapping exists) and must use \
                 truncate_partition_date_at_boot"
            )));
        }
    }
    Ok(())
}

impl TableHandle {
    /// Table name (as created; lookups are case-insensitive).
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Table schema, in column order.
    pub fn schema(&self) -> &[ColumnDef] {
        &self.schema
    }

    /// Whether this is an in-memory table.
    pub fn is_in_memory(&self) -> bool {
        matches!(self.kind, TableKind::Mem(_))
    }

    /// The shared in-memory table behind this handle, if any
    /// (ALTER mem transform reads it; RENAME mem shares it under
    /// the new name, design §4.6/§4.8).
    pub(crate) fn mem_table_arc(&self) -> Option<Arc<MemTable>> {
        match &self.kind {
            TableKind::Mem(mem) => Some(Arc::clone(mem)),
            TableKind::Disk(_) => None,
        }
    }

    /// Clone this in-memory table into a private session shadow
    /// (explicit-transaction staging for UPDATE/DELETE/INSERT).
    /// `None` for disk tables.
    pub(crate) fn clone_mem_shadow(&self) -> Option<Arc<TableHandle>> {
        let TableKind::Mem(mem) = &self.kind else {
            return None;
        };
        let partitions = mem.snapshot_partitions();
        let shadow_mem = Arc::new(MemTable::from_partitions(&self.schema, partitions));
        let stats = Arc::clone(shadow_mem.stats());
        Some(Arc::new(TableHandle {
            name: self.name.clone(),
            schema: self.schema.clone(),
            kind: TableKind::Mem(shadow_mem),
            cluster_by: self.cluster_by.clone(),
            primary_key: self.primary_key.clone(),
            pk_index: super::keyed::PkIndex::new(),
            schema_version: self.schema_version,
            table_id: self.table_id,
            commit_lock: std::sync::Arc::new(parking_lot::ReentrantMutex::new(())),
            delete_lock: parking_lot::ReentrantMutex::new(()),
            retired: std::sync::atomic::AtomicBool::new(false),
            // Merge: main added `layout_generation` to TableHandle;
            // a shadow inherits the base table's generation at clone
            // time (commit prechecks use shadow_meta separately).
            layout_generation: std::sync::atomic::AtomicU64::new(self.layout_generation()),
            publish_gate: PublishGate::new(),
            publish_seq: std::sync::atomic::AtomicU64::new(0),
            #[cfg(feature = "server")]
            subscription_hub: Arc::new(super::subscription::SubscriptionHub::new()),
            constraints: self.constraints.clone(),
            stats,
        }))
    }

    /// Snapshot every partition of an in-memory table (savepoints).
    pub(crate) fn mem_partitions_snapshot(&self) -> Option<BTreeMap<Date, Vec<MemColumn>>> {
        match &self.kind {
            TableKind::Mem(mem) => Some(mem.snapshot_partitions()),
            TableKind::Disk(_) => None,
        }
    }

    /// Structural rewrite generation of an in-memory table (conflict
    /// detection at COMMIT); `None` for disk tables.
    pub(crate) fn mem_rewrite_generation(&self) -> Option<u64> {
        match &self.kind {
            TableKind::Mem(mem) => Some(mem.rewrite_generation()),
            TableKind::Disk(_) => None,
        }
    }

    /// Published row count per date of an in-memory table.
    pub(crate) fn mem_row_counts(&self) -> Option<BTreeMap<Date, usize>> {
        match &self.kind {
            TableKind::Mem(mem) => {
                let guard = mem.read();
                Some(
                    guard
                        .iter()
                        .map(|(d, cols)| (*d, cols.first().map_or(0, MemColumn::len)))
                        .collect(),
                )
            }
            TableKind::Disk(_) => None,
        }
    }

    /// Restore an in-memory table's partitions (savepoint rollback).
    pub(crate) fn replace_mem_partitions(
        &self,
        partitions: BTreeMap<Date, Vec<MemColumn>>,
    ) -> bool {
        match &self.kind {
            TableKind::Mem(mem) => {
                mem.replace_partitions(&self.schema, partitions);
                true
            }
            TableKind::Disk(_) => false,
        }
    }

    /// Copy a shadow's partition image into this live in-memory handle
    /// (explicit-transaction COMMIT).
    pub(crate) fn publish_mem_shadow(&self, shadow: &TableHandle) -> Result<()> {
        let (TableKind::Mem(dst), TableKind::Mem(src)) = (&self.kind, &shadow.kind) else {
            return Err(Error::Unsupported(
                "publish_mem_shadow on a non-memory table".to_string(),
            ));
        };
        dst.replace_partitions(&self.schema, src.snapshot_partitions());
        Ok(())
    }

    /// The `CLUSTER BY` symbol column, when configured.
    pub fn cluster_by(&self) -> Option<&str> {
        self.cluster_by.as_deref()
    }

    /// PRIMARY KEY column names in key order (empty = unkeyed).
    pub fn primary_key(&self) -> &[String] {
        &self.primary_key
    }

    /// Whether this table carries a PRIMARY KEY.
    pub fn is_keyed(&self) -> bool {
        !self.primary_key.is_empty()
    }

    /// The PRIMARY KEY constraint name: the declared
    /// `CONSTRAINT <name>` when one was given, else PostgreSQL's
    /// default `<table>_pkey`. Used in duplicate-key error messages
    /// and ON CONFLICT ON CONSTRAINT resolution.
    pub fn pk_constraint_name(&self) -> String {
        self.enforcement()
            .pk_name
            .unwrap_or_else(|| super::keyed::pk_constraint_name(&self.name))
    }

    /// Schema indexes of the PRIMARY KEY columns, in key order.
    /// Columns missing from the schema (a stale handle across an
    /// ALTER that we refuse for keyed tables) are skipped, never
    /// panicked on.
    pub fn primary_key_indexes(&self) -> Vec<usize> {
        self.primary_key
            .iter()
            .filter_map(|name| self.schema.iter().position(|c| &c.name == name))
            .collect()
    }

    /// This keyed table's in-memory live-key index (empty for
    /// unkeyed tables, which never consult it).
    pub(crate) fn pk_index(&self) -> &std::sync::Arc<super::keyed::PkIndex> {
        &self.pk_index
    }

    /// Schema version (design §4.1): 1 at CREATE, +1 per ALTER.
    pub fn schema_version(&self) -> u64 {
        self.schema_version
    }

    /// Stable table id (design §4.1); `0` when unset (virtual
    /// handles).
    pub fn table_id(&self) -> u64 {
        self.table_id
    }

    /// Declared constraints, as reported by `information_schema` and
    /// `pg_constraint`. Empty until the keyed-table branch populates them.
    pub fn constraints(&self) -> Vec<TableConstraint> {
        self.constraints.all()
    }

    /// Replace the declared constraints (called by the keyed-table
    /// branch at CREATE/ALTER time). One small change there is enough for
    /// every client-introspection view to report real PRIMARY KEYs.
    pub fn set_constraints(&self, constraints: Vec<TableConstraint>) {
        self.constraints.set_for_table(&self.name, constraints);
    }

    /// Enforced NOT NULL / CHECK / expression-default / generated
    /// state of this table (see `catalog_meta::EnforcementState`).
    pub fn enforcement(&self) -> EnforcementState {
        self.constraints.enforcement()
    }

    /// Whether this table carries any enforced constraints or
    /// expression defaults (the insert/COPY fast-path gate).
    pub fn has_enforcement(&self) -> bool {
        self.constraints.has_enforcement()
    }

    /// Replace the enforcement state (CREATE/ALTER publish, WAL
    /// apply of kind 37, discovery load from `<table>.constraints`).
    pub fn set_enforcement_state(&self, state: EnforcementState) {
        self.constraints.set_enforcement(state);
    }

    /// Cumulative tuple counters behind `pg_stat_user_tables`.
    pub fn table_stats(&self) -> &TableStats {
        self.stats.as_ref()
    }

    /// Number of date partitions currently holding data.
    ///
    /// Uses `list_dates_with_rows` (not `list_dates`) so the internal
    /// empty `1970.01.01` partition materialised at CREATE is not
    /// reported to clients as if it held data: the user-facing count
    /// must match the dates a query can actually return rows for.
    pub fn partition_count(&self) -> usize {
        self.list_dates_with_rows().map_or(0, |d| d.len())
    }

    /// Clone of the underlying disk `Table` for the background seal
    /// worker (shares the writers mutex, dictionary and holds). `None`
    /// for in-memory handles.
    pub(crate) fn disk_table_clone(&self) -> Option<Table> {
        match &self.kind {
            TableKind::Disk(disk) => Some(disk.lock().clone()),
            TableKind::Mem(_) => None,
        }
    }

    /// The storage-tier registry backing this handle (`None` for
    /// in-memory tables or non-tiered databases).
    pub(crate) fn tier_registry(&self) -> Option<Arc<crate::tiering::TierRegistry>> {
        // R5: the wrap-time capture on `DiskTable` — avoids cloning
        // the whole `Table` (lock + schema clone) per lookup.
        match &self.kind {
            TableKind::Disk(disk) => disk.tiers.clone(),
            TableKind::Mem(_) => None,
        }
    }

    /// Drop cached partition state after a background seal flip so the
    /// next reader resolves the new generation (mirrors the inline path's
    /// `disk.invalidate_date`).
    pub(crate) fn invalidate_date_bg(&self, date: Date) {
        if let TableKind::Disk(disk) = &self.kind {
            disk.invalidate_date(date);
        }
    }

    /// Index of the cluster column in the schema, when configured.
    pub fn cluster_col_idx(&self) -> Option<usize> {
        let col = self.cluster_by.as_ref()?;
        self.schema.iter().position(|c| &c.name == col)
    }

    /// Parted index of a sealed partition (cluster column), in
    /// memory or on disk. `None` = partition not (yet) clustered.
    pub fn parted_index_for(
        &self,
        date: Date,
    ) -> Result<Option<Arc<crate::attributes::PartedIndex>>> {
        let Some(col_idx) = self.cluster_col_idx() else {
            // Offline-converted partitions: detect via `.attrs`
            // cluster line on disk even without table config.
            return match &self.kind {
                TableKind::Disk(_) => {
                    let snap = self.disk_snapshot(date)?;
                    Ok(snap.partition.cluster_parted_index()?.map(|(_, pi)| pi))
                }
                TableKind::Mem(_) => Ok(None),
            };
        };
        match &self.kind {
            TableKind::Mem(mem) => Ok(mem.parted_index(date, col_idx)),
            TableKind::Disk(_) => {
                let col = self.cluster_by.clone().expect("checked above");
                let snap = self.disk_snapshot(date)?;
                Ok(snap.partition.parted_index(&col)?)
            }
        }
    }

    /// Effective `CLUSTER BY` column for sealing `date`: the table
    /// config, else (disk only) the partition's persisted `.attrs`
    /// cluster line. `None` = not sealable. Unvalidated.
    pub(crate) fn seal_column_for_date(&self, date: Date) -> Option<String> {
        match &self.kind {
            TableKind::Mem(_) => self.cluster_by.clone(),
            TableKind::Disk(disk) => disk.lock().seal_column_for_date(date),
        }
    }

    /// Hold (or release) the `append`-triggered auto-seal of `date`
    /// on disk tables (in-memory tables never auto-seal: no-op).
    /// See `Table::set_auto_seal_hold`.
    pub(crate) fn set_auto_seal_hold(&self, date: Date, held: bool) {
        if let TableKind::Disk(disk) = &self.kind {
            disk.lock().set_auto_seal_hold(date, held);
        }
    }

    /// Whether `date` is auto-seal-held (in-place COPY tail open).
    /// See `Table::auto_seal_hold`.
    pub(crate) fn auto_seal_hold(&self, date: Date) -> bool {
        match &self.kind {
            TableKind::Mem(_) => false,
            TableKind::Disk(disk) => disk.lock().auto_seal_hold(date),
        }
    }

    /// Hold (or release) the `append`-triggered auto-seal of `date`
    /// for an in-flight standalone DELETE scan (design §12:
    /// auto-seal *defers* partitions with an open DELETE instead
    /// of discarding it like an explicit SEAL). Refcounted on the
    /// `Table`, so it composes with `auto_seal_holds`. Disk only.
    pub(crate) fn set_delete_hold(&self, date: Date, held: bool) {
        if let TableKind::Disk(disk) = &self.kind {
            disk.lock().set_delete_hold(date, held);
        }
    }

    /// Leader-only auto-seal preflight (design §8.4.3 rule 2): the
    /// newest touched date that should trigger one logged seal round.
    pub(crate) fn leader_auto_seal_trigger(&self, dates: &[Date], term: u64) -> Option<Date> {
        if let TableKind::Disk(disk) = &self.kind {
            disk.lock().leader_auto_seal_trigger(dates, term)
        } else {
            None
        }
    }

    /// Dates an auto-seal round triggered by `before` would rewrite
    /// (unsealed, unclosed, unheld, strictly older than `before`).
    /// The internal schema-stamp sentinel (`1970.01.01`, created empty
    /// at `CREATE TABLE`) is not a data partition and must never
    /// consume an auto-seal round / `SealPartition` record.
    pub(crate) fn auto_seal_targets(&self, before: Date) -> Vec<Date> {
        if let TableKind::Disk(disk) = &self.kind {
            disk.lock()
                .auto_seal_targets(before)
                .into_iter()
                .filter(|d| !crate::tiering::is_schema_stamp_date(*d))
                .collect()
        } else {
            Vec::new()
        }
    }

    /// Background variant of `auto_seal_older` for the SQL INSERT/COPY
    /// paths: schedule `SealPartition` jobs on the handle so the worker
    /// can also fix the visible watermark when a seal vacuums
    /// tombstones. `Table::append` delegates here when a handle owns it.
    pub(crate) fn auto_seal_older_bg(self: &Arc<Self>, before: Date) {
        for date in self.auto_seal_targets(before) {
            let _ = crate::bg_seal::schedule_handle_auto(Arc::clone(self), date);
        }
    }

    /// Check that `col` names an existing `SYMBOL` column: the same
    /// requirement `seal_partition_date` apply enforces.
    pub(crate) fn validate_seal_column(&self, col: &str) -> Result<()> {
        match self.schema.iter().find(|c| c.name == col) {
            Some(def) if def.ty == ColumnType::Symbol => Ok(()),
            Some(def) => Err(Error::ColumnTypeMismatch {
                column: col.to_string(),
                expected: ColumnType::Symbol,
                found: def.ty,
            }),
            None => Err(Error::UnknownColumn(col.to_string())),
        }
    }

    /// Validate that sealing `date` can succeed cluster-wise,
    /// mirroring exactly what [`Self::seal_partition_date`] needs
    /// (a configured column, or a disk partition's own persisted
    /// cluster line, naming a symbol column). Leader paths run this
    /// BEFORE logging/proposing a `SealPartition`, and apply runs it
    /// to turn already-logged invalid records into warned no-ops.
    pub(crate) fn validate_sealable(&self, date: Date) -> Result<()> {
        let col = self.seal_column_for_date(date).ok_or_else(|| {
            Error::Unsupported(format!(
                "table {:?} has no CLUSTER BY column configured",
                self.name
            ))
        })?;
        self.validate_seal_column(&col)
    }

    /// Seal one partition clustered by the table's `CLUSTER BY`
    /// column (no-op outcome on in-memory tables without one).
    pub fn seal_partition_date(&self, date: Date) -> Result<crate::cluster::SealOutcome> {
        match &self.kind {
            TableKind::Mem(mem) => {
                let col_idx = self.cluster_col_idx().ok_or_else(|| {
                    Error::Unsupported(format!(
                        "table {:?} has no CLUSTER BY column configured",
                        self.name
                    ))
                })?;
                // Missing partition: sealing an absent date is a
                // no-op success (mirrors disk behaviour for empty
                // partitions created by SEAL).
                if !mem.dates().contains(&date) {
                    return Ok(crate::cluster::SealOutcome {
                        date: Some(date),
                        rows: 0,
                        symbols: 0,
                        generation: "mem".to_string(),
                        already_sealed: true,
                        elapsed_ms: 0,
                    });
                }
                let already = mem.parted_index(date, col_idx).is_some_and(|pi| {
                    pi.body_rows()
                        == mem
                            .read()
                            .get(&date)
                            .and_then(|c| c.first())
                            .map_or(0, MemColumn::len)
                });
                let (rows, symbols) = mem.seal_partition(&self.schema, date, col_idx)?;
                Ok(crate::cluster::SealOutcome {
                    date: Some(date),
                    rows,
                    symbols,
                    generation: "mem".to_string(),
                    already_sealed: already,
                    elapsed_ms: 0,
                })
            }
            TableKind::Disk(disk) => {
                // #307: sealing a date with no partition (or zero
                // physical rows) is a no-op that creates nothing,
                // success with 0 rows — mirroring the in-memory
                // arm's missing-date no-op above.
                if self.physical_row_count_for_date(date)? == 0 {
                    return Ok(crate::cluster::SealOutcome {
                        date: Some(date),
                        rows: 0,
                        symbols: 0,
                        generation: String::new(),
                        already_sealed: true,
                        elapsed_ms: 0,
                    });
                }
                // Vacuum-on-seal accounting (design §9.1): capture
                // the tombstoned-below-visible count BEFORE the
                // seal filters those rows out of the body, so the
                // watermark can drop by exactly that many after.
                let (visible_before, deleted_below) = {
                    let snap = self.disk_snapshot(date)?;
                    let below = snap
                        .deleted
                        .as_ref()
                        .map_or(0, |s| s.deleted_below(snap.row_count));
                    (snap.row_count, below)
                };
                // Serialize against whole-statement writers: the seal
                // rewrites the partition under the writer, so no
                // standalone append may interleave with it. Sealing
                // permutes rows; with tombstones it also filters
                // them, which the watermark adjustment below owns.
                let _commit = self.commit_guard();
                // Phase 7f Bug #19: drop this partition's cached
                // template BEFORE sealing. A scan-warmed cache
                // holds every opened column mmap (plus grouped
                // indexes) resident; the seal then re-mmaps the
                // same source files column by column, double-
                // counting resident pages toward peak RSS (dev-02
                // @100M rows: 3.58 GB scan-warmed SQL seal vs
                // 1.16 GB offline). Dropping the cache entry first
                // bounds the seal to its own streaming mmaps (one
                // column at a time, dropped per column inside
                // `seal_partition_dir`), like `admin cluster`.
                // In-flight snapshots keep their own clones of the
                // old generation; the CURRENT flip remains the
                // single commit point.
                disk.invalidate_date(date);
                let outcome = {
                    let table = disk.lock();
                    table.seal_partition(date)?
                };
                disk.invalidate_date(date);
                if deleted_below > 0 {
                    self.set_visible_count(date, visible_before - deleted_below);
                }
                Ok(outcome)
            }
        }
    }

    /// Validate that `date` can be compressed (closed, no live
    /// tombstone) and return its source layout descriptor (`None`
    /// when already compressed). Leader paths run this BEFORE
    /// logging; in-memory tables are refused.
    pub(crate) fn validate_compressible(
        &self,
        date: Date,
    ) -> Result<Option<crate::partition::LayoutDesc>> {
        match &self.kind {
            TableKind::Mem(_) => Err(Error::Unsupported(
                "COMPRESS TABLE requires a disk-backed table".into(),
            )),
            TableKind::Disk(disk) => disk.lock().compress_source_desc(date),
        }
    }

    /// Like [`Self::validate_compressible`] but tolerates an open
    /// partition (`None` still means already compressed). SQL
    /// `COMPRESS TABLE` uses it for older-than-newest dates it closes
    /// itself as part of the command.
    pub(crate) fn validate_compressible_maybe_open(
        &self,
        date: Date,
    ) -> Result<Option<crate::partition::LayoutDesc>> {
        match &self.kind {
            TableKind::Mem(_) => Err(Error::Unsupported(
                "COMPRESS TABLE requires a disk-backed table".into(),
            )),
            TableKind::Disk(disk) => disk.lock().compress_source_desc_maybe_open(date),
        }
    }

    /// Whether `date`'s live generation is already column-compressed.
    pub(crate) fn partition_is_compressed(&self, date: Date) -> bool {
        match &self.kind {
            TableKind::Mem(_) => false,
            TableKind::Disk(disk) => disk.lock().partition_generation_is_compressed(date),
        }
    }

    /// Whether `date` carries a live tombstone pointer.
    pub(crate) fn partition_has_live_tombstone(&self, date: Date) -> Result<bool> {
        match &self.kind {
            TableKind::Mem(_) => Ok(false),
            TableKind::Disk(disk) => disk.lock().has_live_tombstone(date),
        }
    }

    /// Flush `date` and return its `(root, schema)` for a lock-free
    /// compression build/prediction (see `Table::prepare_compress`).
    pub(crate) fn prepare_compress_date(
        &self,
        date: Date,
    ) -> Result<(std::path::PathBuf, Vec<ColumnDef>)> {
        match &self.kind {
            TableKind::Mem(_) => Err(Error::Unsupported(
                "COMPRESS TABLE requires a disk-backed table".into(),
            )),
            TableKind::Disk(disk) => disk.lock().prepare_compress(date),
        }
    }

    /// Current layout descriptor of `date` (replication fence checks).
    pub(crate) fn current_layout_desc_for_date(
        &self,
        date: Date,
    ) -> Result<crate::partition::LayoutDesc> {
        match &self.kind {
            TableKind::Mem(_) => Ok(crate::partition::LayoutDesc::default()),
            TableKind::Disk(disk) => disk.lock().layout_desc_for(date),
        }
    }

    /// Compress one partition (standalone SQL path): flushes under
    /// the table lock, encodes lock-free, publishes under the commit
    /// lock (via `opts.publish_lock`), then invalidates the cached
    /// partition handle so readers re-resolve the new generation.
    pub fn compress_partition_date(
        &self,
        date: Date,
        opts: &crate::compression::CompressOptions,
    ) -> Result<crate::compression::CompressOutcome> {
        match &self.kind {
            TableKind::Mem(_) => Err(Error::Unsupported(
                "COMPRESS TABLE requires a disk-backed table".into(),
            )),
            TableKind::Disk(disk) => {
                // #307: compressing a date with no partition (or
                // zero physical rows) is a no-op that creates
                // nothing, success with 0 rows affected.
                if self.physical_row_count_for_date(date)? == 0 {
                    return Ok(crate::compression::CompressOutcome {
                        rows: 0,
                        generation: String::new(),
                        codec_crc: 0,
                        already_compressed: true,
                        elapsed_ms: 0,
                    });
                }
                // Fence the WHOLE compress (#250): prepare (flush),
                // the lock-free encode on the returned root and the
                // publish all run under this guard, so a MOVE can
                // only switch after the compressed generation has
                // published (its catch-up mirrors it). Standalone
                // SQL COMPRESS additionally holds layout guards
                // (guard order layout -> write -> commit at
                // publish); the guard is reentrant with
                // `prepare_compress`'s own.
                let _tier_guard = match self.tier_registry() {
                    Some(reg) if !reg.is_hot_only() => Some(reg.begin_write(date)?),
                    _ => None,
                };
                let (root, schema) = self.prepare_compress_date(date)?;
                // #480: hold the publish gate across the compress
                // publish phase so the flip cannot interleave with a
                // reader's snapshot pinning (bg seal/vacuum do the
                // same); the encode itself stays lock-free.
                let outcome = crate::compression::compress_partition_dir_gated(
                    &root,
                    &schema,
                    opts,
                    Some(&self.publish_gate),
                )?;
                disk.invalidate_date(date);
                Ok(outcome)
            }
        }
    }

    /// Log-position fence for a replicated vacuum of `date`
    /// (#404 F1; `None` = in-memory or nothing reclaimable).
    pub(crate) fn vacuum_record_fence_for_date(
        &self,
        date: Date,
    ) -> Result<Option<crate::vacuum::VacuumRecordFence>> {
        match &self.kind {
            TableKind::Mem(_) => Ok(None),
            TableKind::Disk(disk) => disk.lock().vacuum_record_fence(date),
        }
    }

    /// Flush `date` and return `(root, schema)` for a lock-free
    /// vacuum build/prediction.
    pub(crate) fn prepare_vacuum_date(
        &self,
        date: Date,
    ) -> Result<(std::path::PathBuf, Vec<ColumnDef>)> {
        match &self.kind {
            TableKind::Mem(_) => Err(Error::Unsupported(
                "VACUUM requires a disk-backed table".into(),
            )),
            TableKind::Disk(disk) => disk.lock().prepare_vacuum(date),
        }
    }

    /// Partition root + schema for `date` without flushing (sweep /
    /// prediction reads files directly).
    pub(crate) fn vacuum_root_schema(
        &self,
        date: Date,
    ) -> Option<(std::path::PathBuf, Vec<ColumnDef>)> {
        let table = self.disk_table_clone()?;
        Some((table.partition_path_bg(date).ok()?, self.schema.clone()))
    }

    /// Waste stats for the auto-vacuum sweep: `(physical, deleted, bytes)`.
    pub(crate) fn vacuum_waste_for_date(&self, date: Date) -> Option<Result<(usize, usize, u64)>> {
        match &self.kind {
            TableKind::Mem(_) => None,
            TableKind::Disk(_) => {
                let (root, schema) = self.vacuum_root_schema(date)?;
                if !root.is_dir() {
                    return None;
                }
                Some(crate::vacuum::vacuum_waste(&root, &schema))
            }
        }
    }

    /// Whether `date` carries a live UPDATE overlay (explicit
    /// VACUUM schedules a bake rewrite for it even when no rows
    /// were deleted; UPDATE design §4.5).
    pub(crate) fn partition_has_live_update(&self, date: Date) -> Result<bool> {
        match &self.kind {
            TableKind::Mem(_) => Ok(false),
            TableKind::Disk(_) => {
                let Some((root, schema)) = self.vacuum_root_schema(date) else {
                    return Ok(false);
                };
                if !root.is_dir() {
                    return Ok(false);
                }
                let rows = crate::partition::live_partition_rows(&root, &schema);
                Ok(crate::partition::load_updated_state(&root, rows as u64, &schema)?.is_some())
            }
        }
    }

    /// Synchronously vacuum one partition (standalone paths that do
    /// not go through the background worker). Adjusts the visible
    /// watermark by the tombstones removed.
    pub fn vacuum_partition_date(&self, date: Date) -> Result<crate::vacuum::VacuumOutcome> {
        match &self.kind {
            TableKind::Mem(_) => Ok(crate::vacuum::VacuumOutcome {
                rows: self.row_count_for_date(date).unwrap_or(0),
                generation: "mem".to_string(),
                deleted_removed: 0,
                elapsed_ms: 0,
                already_vacuumed: true,
                superseded_cleanup: Vec::new(),
            }),
            TableKind::Disk(disk) => {
                let _commit = self.commit_guard();
                let outcome = disk.lock().vacuum_partition(date)?;
                disk.invalidate_date(date);
                self.stats.note_vacuum(super::value::now_ns());
                if outcome.deleted_removed > 0 {
                    if let Ok(cur) = self.row_count_for_date_gated(date) {
                        self.set_visible_count_gated(
                            date,
                            cur.saturating_sub(outcome.deleted_removed),
                        );
                    }
                }
                Ok(outcome)
            }
        }
    }

    /// Index of the designated timestamp column: the table's first
    /// `TIMESTAMP` column, which keys the daily partitions.
    pub fn designated_ts_index(&self) -> Option<usize> {
        self.schema.iter().position(|c| c.is_timestamp_column())
    }

    /// Existing partition dates, ascending.
    pub fn list_dates(&self) -> Result<Vec<Date>> {
        match &self.kind {
            TableKind::Mem(mem) => Ok(mem.dates()),
            TableKind::Disk(disk) => disk.dates(),
        }
    }

    /// Partition dates holding at least one row, ascending. Unlike
    /// [`Self::list_dates`] this leaves out the empty `1970.01.01`
    /// partition materialised at CREATE (and any other zero-row
    /// partition). Use this for counts/lists shown to users; scans,
    /// snapshots and recovery must keep using `list_dates` so an
    /// empty table is still durable.
    pub fn list_dates_with_rows(&self) -> Result<Vec<Date>> {
        let mut dates = Vec::new();
        for date in self.list_dates()? {
            if self.row_count_for_date(date)? > 0 {
                dates.push(date);
            }
        }
        Ok(dates)
    }

    /// Hold the in-memory partitions read lock for a whole query scan
    /// (in-memory tables only). The guard borrows the table's partitions;
    /// writers block until the scan finishes, giving snapshot reads.
    pub(crate) fn mem_guard(
        &self,
    ) -> Option<std::sync::RwLockReadGuard<'_, BTreeMap<Date, Vec<MemColumn>>>> {
        match &self.kind {
            TableKind::Mem(mem) => Some(mem.read()),
            TableKind::Disk(_) => None,
        }
    }

    /// Materialized-view watermark for one partition date:
    /// `(visible rows, generation fingerprint)`. The fingerprint
    /// moves on every non-append structural change (in-memory:
    /// the rewrite generation bumped by DELETE/UPDATE/seal/truncate
    /// publishes; on disk: a hash of the live generation name +
    /// layout descriptor + tombstone/update-overlay presence, so a
    /// seal flip, a DELETE publish or an UPDATE publish all move
    /// it while plain appends to the tail do not). Both arms also
    /// hash the schema identity (schema version + column layout):
    /// an ALTER swaps in a fresh physical handle / MemTable whose
    /// rewrite generation resets, so without it an ADD/DROP COLUMN
    /// that preserved row count would look append-only and an
    /// explicit REFRESH could republish stale results. Incremental
    /// matview refresh compares fingerprints and falls back to a
    /// full refresh on any mismatch.
    pub(crate) fn matview_watermark(&self, date: Date) -> Result<Option<(u64, u64)>> {
        match &self.kind {
            TableKind::Mem(mem) => {
                let guard = mem.read();
                Ok(match guard.get(&date) {
                    Some(cols) => {
                        let rows = cols.first().map_or(0, MemColumn::len) as u64;
                        let mut h: u64 = 0xcbf2_9ce4_8422_2325;
                        watermark_mix_bytes(&mut h, self.name.as_bytes());
                        watermark_mix_schema(&mut h, &self.schema, self.schema_version);
                        watermark_mix(
                            &mut h,
                            mem.rewrite_generation().wrapping_add(0x9e37_79b9_7f4a_7c15),
                        );
                        Some((rows, h))
                    }
                    None => None,
                })
            }
            TableKind::Disk(_) => {
                let snaps = self.disk_snapshots_grouped(&[date]);
                let Some(snap) = snaps.into_iter().next() else {
                    return Ok(None);
                };
                let snap = snap?;
                let root = snap.partition.path();
                let gen_name = crate::partition::live_generation_name(root);
                let layout = crate::partition::current_layout_desc(root)?;
                let mut h: u64 = 0xcbf2_9ce4_8422_2325;
                // The physical handle name identifies the generation a
                // matview-over-matview source was republished from.
                watermark_mix_bytes(&mut h, self.name.as_bytes());
                watermark_mix_schema(&mut h, &self.schema, self.schema_version);
                watermark_mix_bytes(&mut h, gen_name.as_bytes());
                watermark_mix(&mut h, layout.epoch);
                watermark_mix(&mut h, layout.body_rows);
                watermark_mix(&mut h, u64::from(layout.parted_crc));
                watermark_mix(&mut h, u64::from(layout.body_crc));
                watermark_mix(&mut h, u64::from(layout.codec_crc));
                watermark_mix(&mut h, snap.row_count as u64);
                // Overlay identity + content, not just presence: a
                // second UPDATE/DELETE over an already-overlaid
                // partition must move the fingerprint (otherwise an
                // incremental refresh would append only the new tail
                // and silently serve stale rows for rewritten ones).
                if let Some(del) = &snap.deleted {
                    watermark_mix(&mut h, 0xdcc1_0001);
                    watermark_mix(&mut h, del.txid);
                    watermark_mix(&mut h, del.snapshot_end as u64);
                    watermark_mix(&mut h, del.deleted_count as u64);
                    watermark_mix(&mut h, del.deleted_below(snap.row_count) as u64);
                    watermark_mix_bytes(&mut h, &del.bitmap);
                }
                if let Some(upd) = &snap.updated {
                    watermark_mix(&mut h, 0xdcc1_0002);
                    watermark_mix(&mut h, upd.txid);
                    watermark_mix(&mut h, upd.snapshot_end as u64);
                    watermark_mix(&mut h, upd.file_len);
                    watermark_mix(&mut h, u64::from(upd.file_crc32c));
                }
                let visible_rows = snap
                    .deleted
                    .as_ref()
                    .map_or(snap.row_count, |d| d.live_below(snap.row_count));
                Ok(Some((visible_rows as u64, h)))
            }
        }
    }

    /// Raw designated-timestamp values for rows `[from_row, ..)` of
    /// one partition (materialized-view incremental tail scan).
    /// Rows are in physical storage order — the same order the
    /// watermark row counts address. Callers gate on fingerprint
    /// equality, which excludes tombstone/update/seal rewrites.
    pub(crate) fn matview_tail_timestamps(
        &self,
        date: Date,
        from_row: usize,
        ts_idx: usize,
    ) -> Result<Vec<i64>> {
        match &self.kind {
            TableKind::Mem(mem) => {
                let guard = mem.read();
                let Some(cols) = guard.get(&date) else {
                    return Ok(Vec::new());
                };
                Ok(match cols.get(ts_idx) {
                    Some(MemColumn::Timestamp(v)) if from_row < v.len() => v[from_row..].to_vec(),
                    _ => Vec::new(),
                })
            }
            TableKind::Disk(_) => {
                let snaps = self.disk_snapshots_grouped(&[date]);
                let Some(snap) = snaps.into_iter().next() else {
                    return Ok(Vec::new());
                };
                let snap = snap?;
                let source = PartitionSource::Disk {
                    partition: snap.partition.as_ref(),
                    row_count: snap.row_count,
                    deleted: snap.deleted.clone(),
                };
                Ok(match source.column_slice(&self.schema, ts_idx)? {
                    ColumnSlice::Timestamp(v) if from_row < v.len() => v[from_row..].to_vec(),
                    _ => Vec::new(),
                })
            }
        }
    }

    /// Statement-writer serialization lock for this table (see the
    /// `commit_lock` field docs).
    #[track_caller]
    pub(crate) fn commit_guard(&self) -> TrackedGuard<'_> {
        let inner = self.commit_lock.lock();
        let id = crate::rt_watchdog::register_guard(
            "commit",
            self.name(),
            std::panic::Location::caller(),
        );
        TrackedGuard { inner, id }
    }

    /// Owned handle to the commit lock, for builders that must hold
    /// it only around their publish phase (compression flip).
    pub(crate) fn commit_lock_arc(&self) -> std::sync::Arc<parking_lot::ReentrantMutex<()>> {
        std::sync::Arc::clone(&self.commit_lock)
    }

    /// The per-table DELETE lock (design §6.1), acquired
    /// cancellably: a statement cancelled while queued behind
    /// another DELETE errors before touching any state.
    #[track_caller]
    pub(crate) fn delete_guard(
        &self,
        cancel: Option<&super::cancel::CancelToken>,
    ) -> Result<TrackedGuard<'_>> {
        // `ReentrantMutex` has no timed try-lock in parking_lot 0.12;
        // spin on `try_lock` (immediate success for the owning
        // thread, which is what keyed upserts' nested UPDATEs need)
        // with the same cancellation cadence as before.
        loop {
            if let Some(inner) = self.delete_lock.try_lock() {
                super::cancel::check_token(cancel)?;
                let id = crate::rt_watchdog::register_guard(
                    "delete",
                    self.name(),
                    std::panic::Location::caller(),
                );
                return Ok(TrackedGuard { inner, id });
            }
            super::cancel::check_token(cancel)?;
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    /// Exclusive publish-gate hold (ALTER/RENAME publish, design
    /// §4.3 step 5/§4.8): blocks NEW snapshot acquisitions on this
    /// handle while generation flips / directory renames land, so a
    /// reader starting mid-publish either waits and then fails the
    /// retired-handle check, or already holds a snapshot of the old
    /// generation.
    pub(crate) fn publish_write_guard(&self) -> PublishWriteGuard<'_> {
        self.publish_gate.write()
    }

    /// Whether this handle has been superseded in the catalog
    /// (design §2.5 stale-handle rule).
    pub(crate) fn is_retired(&self) -> bool {
        self.retired.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Mark this handle superseded (catalog swap, design §2.5).
    /// Takes the publish gate exclusively so a reader that already
    /// passed the retired check (under the read gate) finishes or
    /// sees a consistent pre/post state, and no snapshot can slip
    /// between retirement and a concurrent file cleanup.
    ///
    /// Callers that already hold this handle's [`PublishWriteGuard`]
    /// (disk ALTER publish) must use [`Self::mark_retired_gate_held`]
    /// instead: [`PublishGate`] is non-reentrant, so re-acquiring the
    /// write hold deadlocks the writer against itself.
    pub(crate) fn mark_retired(&self) {
        let _gate = self.publish_gate.write();
        self.mark_retired_gate_held();
    }

    /// [`Self::mark_retired`] for callers that already hold this
    /// handle's publish write guard (the guard already excludes and
    /// drains snapshot readers, so no second acquisition is needed).
    fn mark_retired_gate_held(&self) {
        self.retired
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Monotonic layout generation for in-place rewrites (TRUNCATE).
    pub(crate) fn layout_generation(&self) -> u64 {
        self.layout_generation
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Record an in-place rewrite of the table's contents (TRUNCATE).
    pub(crate) fn bump_layout_generation(&self) {
        self.layout_generation
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }

    /// Snapshot-acquisition guard for the retired-handle rule:
    /// retired handles fail `SchemaChanged` (40001) so a reader
    /// holding a pre-swap handle never mixes schemas.
    fn check_not_retired(&self) -> Result<()> {
        if self.is_retired() {
            return Err(Error::SchemaChanged(format!(
                "table {:?} schema changed (stale handle); retry the statement",
                self.name
            )));
        }
        Ok(())
    }

    /// Publish `rows` as the visible row count of `date` (disk tables
    /// only; in-memory tables are a no-op — their publish discipline
    /// lands with task B5, design §4.6). Monotonic, brief: the
    /// publish-write lock is held only to advance the watermark map
    /// and bump the cache generation.
    pub(crate) fn publish_visible(&self, date: Date, rows: usize) {
        self.publish_visible_batch(&[(date, rows)]);
    }

    /// Publish a whole statement's watermarks under ONE publish-write
    /// hold. This is what makes multi-partition publish atomic: a
    /// reader's grouped acquisition (one read hold) runs either
    /// entirely before the batch or entirely after it — per-partition
    /// publish acquisitions would let a reader legitimately start
    /// between partitions and observe a mixed watermark set.
    pub(crate) fn publish_visible_batch(&self, targets: &[(Date, usize)]) {
        self.publish_visible_batch_at(targets, 0);
    }

    /// As [`Self::publish_visible_batch`], but also advances the
    /// subscription cursor `publish_seq` to `seq` inside the same
    /// write hold and feeds the live ring (after the hold is released).
    /// `seq == 0` means "no durable seq" (embedded/no-WAL writes): the
    /// watermark is left unchanged and live-only seqs are allocated by
    /// [`Self::allocate_live_seq`] at the call site instead.
    pub(crate) fn publish_visible_batch_at(&self, targets: &[(Date, usize)], seq: u64) {
        self.publish_visible_batch_inner(targets, seq, true);
    }

    /// [`Self::publish_visible_batch_at`] for standalone live-only
    /// writes: allocates a process-local live seq, publishes the
    /// watermarks and advances `publish_seq` inside the same gate hold
    /// (so a baseline captured under one gate read sees exactly the
    /// commits with `seq <= publish_seq`), but does NOT feed the hub —
    /// the caller pushes the rows tick (or a seq-only/overflow marker)
    /// itself once its row payload is decided. Returns the seq.
    #[cfg(feature = "server")]
    pub(crate) fn publish_visible_batch_live(&self, targets: &[(Date, usize)]) -> u64 {
        let seq = self.allocate_live_seq();
        self.publish_visible_batch_inner(targets, seq, false);
        seq
    }

    fn publish_visible_batch_inner(&self, targets: &[(Date, usize)], seq: u64, feed_hub: bool) {
        if let TableKind::Disk(disk) = &self.kind {
            {
                let _gate = self.publish_gate.write();
                for &(date, rows) in targets {
                    disk.publish_visible_inner(date, rows);
                }
                if seq != 0 {
                    self.advance_publish_seq(seq);
                }
            }
            #[cfg(feature = "server")]
            if seq != 0 && feed_hub {
                self.subscription_hub.publish(seq);
            }
        } else if seq != 0 {
            self.advance_publish_seq(seq);
            #[cfg(feature = "server")]
            if feed_hub {
                self.subscription_hub.publish(seq);
            }
        }
    }

    /// Publish one explicit transaction's disk-DML effects on this
    /// table under ONE publish-write hold: new visible row counts for
    /// staged inserts plus tombstone and update overlay successors.
    /// Readers see either the pre-transaction table or the whole
    /// transaction's effect for this table, never a prefix.
    pub(crate) fn publish_tx_dml_batch_at(
        &self,
        visible: &[(Date, usize)],
        deleted: &[(Date, Arc<DeletedState>)],
        updated: &[(Date, Arc<UpdatedState>)],
        seq: u64,
    ) {
        if !deleted.is_empty() {
            let n: usize = deleted.iter().map(|(_, s)| s.deleted_count).sum();
            let txid = deleted.first().map_or(0, |(_, s)| s.txid);
            self.stats.record_deletes(n, txid);
        }
        if !updated.is_empty() {
            let n: usize = updated
                .iter()
                .map(|(_, s)| s.patches.first().map_or(0, |p| p.positions.len()))
                .sum();
            let txid = updated.first().map_or(0, |(_, s)| s.txid);
            self.stats.record_updates(n, txid);
        }
        if let TableKind::Disk(disk) = &self.kind {
            {
                let _gate = self.publish_gate.write();
                for &(date, rows) in visible {
                    disk.publish_visible_inner(date, rows);
                }
                for (date, state) in deleted {
                    crate::lock(&disk.deleted).insert(*date, Some(Arc::clone(state)));
                }
                for (date, state) in updated {
                    crate::lock(&disk.updated).insert(*date, Some(Arc::clone(state)));
                }
                if seq != 0 {
                    self.advance_publish_seq(seq);
                }
            }
            #[cfg(feature = "server")]
            if seq != 0 {
                self.subscription_hub.publish(seq);
            }
        } else if seq != 0 {
            self.advance_publish_seq(seq);
            #[cfg(feature = "server")]
            self.subscription_hub.publish(seq);
        }
    }

    /// Advance the subscription cursor to at least `seq` (monotonic).
    /// Data publishes call this under the publish gate write hold to
    /// stay coherent with a grouped baseline snapshot; meta-record
    /// horizon advances (apply path) only ever move it forward to a
    /// seq whose rows are already published, so the same coherence
    /// argument applies.
    pub(crate) fn advance_publish_seq(&self, seq: u64) {
        let p = &self.publish_seq;
        let mut cur = p.load(std::sync::atomic::Ordering::Relaxed);
        while cur < seq {
            match p.compare_exchange_weak(
                cur,
                seq,
                std::sync::atomic::Ordering::Release,
                std::sync::atomic::Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Current subscription cursor value (may be read without the gate;
    /// a coherent `(rows, seq)` pair requires
    /// [`Self::baseline_snapshot`]).
    pub(crate) fn publish_seq(&self) -> u64 {
        self.publish_seq.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Capture a coherent `(publish_seq, snapshots)` pair under ONE
    /// publish gate read hold (PUBSUB design §6.3). Callers must use
    /// this helper rather than taking two separate holds, which would
    /// reopen the baseline/replay straddle window.
    ///
    /// Retained for in-band baseline emission (PUBSUB §6.3 follow-up);
    /// v1 subscriptions with a stale cursor fail explicitly instead of
    /// silently skipping rows, so this coherent-scan primitive is not
    /// yet on the live path.
    #[allow(dead_code)]
    pub(crate) fn baseline_snapshot(&self, dates: &[Date]) -> Result<(u64, Vec<DiskSnapshot>)> {
        self.check_not_retired()?;
        match &self.kind {
            TableKind::Disk(disk) => {
                let _gate = self.publish_gate.read();
                self.check_not_retired()?;
                let seq = self.publish_seq.load(std::sync::atomic::Ordering::Acquire);
                let mut out = Vec::with_capacity(dates.len());
                for date in dates {
                    out.push(disk.snapshot_inner(*date, false)?);
                }
                Ok((seq, out))
            }
            TableKind::Mem(_) => Err(Error::Unsupported(
                "in-memory table has no disk snapshot".into(),
            )),
        }
    }

    /// Process-local seq for live-only (no durable WAL) writes. Used by
    /// `:memory:` subscriptions, which have no replay-after-restart but a
    /// monotonic in-process counter.
    #[cfg(feature = "server")]
    pub(crate) fn allocate_live_seq(&self) -> u64 {
        static LIVE_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        LIVE_SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1
    }

    /// Whether any subscription producer is attached to this handle.
    /// Standalone writers check this under the commit lock to decide
    /// whether to decode/retain live rows at all.
    #[cfg(feature = "server")]
    pub(crate) fn has_live_subscribers(&self) -> bool {
        self.subscription_hub.subscriber_count() > 0
    }

    /// Feed a live-only (no-WAL) commit: allocate a process-local seq,
    /// advance the cursor and enqueue the decoded rows. Returns the seq.
    #[cfg(feature = "server")]
    pub(crate) fn publish_live_kind(
        &self,
        kind: super::subscription::TickKind,
        rows: Vec<super::subscription::TickRow>,
    ) -> u64 {
        let seq = self.allocate_live_seq();
        self.advance_publish_seq(seq);
        self.subscription_hub.publish_kind(seq, kind, rows);
        seq
    }

    /// Wake live-only subscribers pinned to this (about-to-be-retired /
    /// removed) handle with an `Invalidated` tick, so they emit their
    /// control row and end instead of parking forever on a dead hub.
    /// WAL-mode producers ignore hub rows and read the durable
    /// Alter/Rename/Drop record instead. Uses `publish_seq + 1` without
    /// advancing `publish_seq` (the handle is going away; a WAL seq
    /// watermark must never be overwritten by a live seq).
    #[cfg(feature = "server")]
    pub(crate) fn publish_invalidated_live(&self) {
        let seq = self.publish_seq().saturating_add(1);
        self.subscription_hub.publish_kind(
            seq,
            super::subscription::TickKind::Invalidated,
            Vec::new(),
        );
    }

    /// Set the visible watermark of `date` absolutely (gate-held).
    /// Used only where physical rows legitimately shrink under
    /// the watermark: vacuum-on-seal filtering tombstoned rows
    /// out of the sealed body (design §9.1) drops physical rows,
    /// so the watermark must drop by exactly the tombstoned count
    /// below it — `visible > physical` would otherwise (and does,
    /// loudly, in snapshot acquisition) read as corruption.
    pub(crate) fn set_visible_count(&self, date: Date, rows: usize) {
        if let TableKind::Disk(disk) = &self.kind {
            let _gate = self.publish_gate.write();
            disk.set_visible_inner(date, rows);
        }
    }

    /// Like [`Self::set_visible_count`] but for callers already
    /// holding the publish-write gate (the bg-seal publish path,
    /// which holds it across flip + invalidate + adjust so a
    /// snapshot acquisition can never straddle the flip).
    pub(crate) fn set_visible_count_gated(&self, date: Date, rows: usize) {
        if let TableKind::Disk(disk) = &self.kind {
            disk.set_visible_inner(date, rows);
        }
    }

    /// [`Self::row_count_for_date`] for callers already holding the
    /// publish-write gate (the bg-seal publish adjustment).
    pub(crate) fn row_count_for_date_gated(&self, date: Date) -> Result<usize> {
        match &self.kind {
            TableKind::Mem(mem) => {
                let guard = mem.read();
                Ok(guard
                    .get(&date)
                    .map(|cols| cols.first().map_or(0, MemColumn::len))
                    .unwrap_or(0))
            }
            TableKind::Disk(disk) => disk.visible_count(date),
        }
    }

    /// Reconcile watermarks after a `Table::append`-triggered
    /// auto-seal of partitions older than `before`. Auto-seal
    /// rewrites via `seal_partition_dir` below the catalog, so a
    /// vacuum-filtering seal leaves `visible > physical` stale.
    /// Auto-seal only targets held-free older partitions, whose
    /// visible watermark equals physical at seal time (an
    /// unpublished tail would be auto-seal-held), so resetting
    /// to the post-seal physical count is exact. The count comes
    /// from `stable_live_row_count`, so a concurrent background
    /// publish flipping the generation mid-read cannot make a
    /// healthy partition look empty (which would reset its
    /// watermark to 0 permanently). Seeded-absent entries
    /// lazy-load physical and need nothing.
    fn reconcile_auto_sealed_visible(&self, before: Date) {
        if self.cluster_by.is_none() {
            return;
        }
        let TableKind::Disk(disk) = &self.kind else {
            return;
        };
        let Ok(dates) = disk.dates() else {
            return;
        };
        for date in dates {
            if date >= before {
                continue;
            }
            let Some(visible) = crate::lock(&disk.visible).get(&date).copied() else {
                continue;
            };
            let physical = match disk.stable_live_row_count(date) {
                Ok(rc) => rc,
                Err(_) => continue,
            };
            if visible > physical {
                self.set_visible_count(date, physical);
            }
        }
    }

    /// Publish a whole DELETE statement's tombstone states under
    /// ONE publish-write hold (design §4.3/§6.2 step 5): a reader's
    /// grouped snapshot acquisition runs either entirely before
    /// the batch (pre-delete state pinned) or entirely after it,
    /// so no reader ever observes a prefix of a DELETE (§2.3).
    /// `visible` never moves — DELETE changes no physical counts.
    pub(crate) fn publish_deleted_batch(&self, targets: &[(Date, Arc<DeletedState>)]) {
        self.publish_deleted_batch_at(targets, 0);
    }

    /// As [`Self::publish_deleted_batch`], advancing `publish_seq` and
    /// feeding the live ring at the delete commit's durable seq (PUBSUB
    /// design §9 DELETE consistency).
    pub(crate) fn publish_deleted_batch_at(&self, targets: &[(Date, Arc<DeletedState>)], seq: u64) {
        let deleted: usize = targets.iter().map(|(_, s)| s.deleted_count).sum();
        let txid = targets.first().map_or(0, |(_, s)| s.txid);
        self.stats.record_deletes(deleted, txid);
        if let TableKind::Disk(disk) = &self.kind {
            {
                let _gate = self.publish_gate.write();
                for (date, state) in targets {
                    crate::lock(&disk.deleted).insert(*date, Some(Arc::clone(state)));
                }
                if seq != 0 {
                    self.advance_publish_seq(seq);
                }
            }
            #[cfg(feature = "server")]
            if seq != 0 {
                self.subscription_hub.publish(seq);
            }
        } else if seq != 0 {
            self.advance_publish_seq(seq);
            #[cfg(feature = "server")]
            self.subscription_hub.publish(seq);
        }
    }

    /// Publish a whole UPDATE statement's overlay states under ONE
    /// publish-write hold (UPDATE design §4.3): a reader's grouped
    /// snapshot acquisition runs either entirely before the batch
    /// (pre-update image pinned) or entirely after it, so no reader
    /// ever observes a prefix of an UPDATE (§2.3). `visible` never
    /// moves — UPDATE changes no physical counts.
    pub(crate) fn publish_updated_batch(&self, targets: &[(Date, Arc<UpdatedState>)]) {
        self.publish_updated_batch_at(targets, 0);
    }

    /// As [`Self::publish_updated_batch`], advancing `publish_seq` and
    /// feeding the live ring at the update commit's durable seq.
    pub(crate) fn publish_updated_batch_at(&self, targets: &[(Date, Arc<UpdatedState>)], seq: u64) {
        let updated: usize = targets
            .iter()
            .map(|(_, s)| s.patches.first().map_or(0, |p| p.positions.len()))
            .sum();
        let txid = targets.first().map_or(0, |(_, s)| s.txid);
        self.stats.record_updates(updated, txid);
        if let TableKind::Disk(disk) = &self.kind {
            {
                let _gate = self.publish_gate.write();
                for (date, state) in targets {
                    crate::lock(&disk.updated).insert(*date, Some(Arc::clone(state)));
                }
                if seq != 0 {
                    self.advance_publish_seq(seq);
                }
            }
            #[cfg(feature = "server")]
            if seq != 0 {
                self.subscription_hub.publish(seq);
            }
        } else if seq != 0 {
            self.advance_publish_seq(seq);
            #[cfg(feature = "server")]
            self.subscription_hub.publish(seq);
        }
    }

    /// Current seeded `updated`-overlay map entry for `date`
    /// (`None` = no entry; `Some(None)` = entry present, no overlay).
    /// Used by the record-capture undo path (see `sql::keyed`) to
    /// snapshot and later restore the exact pre-statement entry.
    pub(crate) fn updated_entry(
        &self,
        date: Date,
    ) -> Option<Option<std::sync::Arc<crate::partition::UpdatedState>>> {
        match &self.kind {
            TableKind::Disk(disk) => crate::lock(&disk.updated).get(&date).cloned(),
            TableKind::Mem(_) => None,
        }
    }

    /// Restore a seeded `updated`-overlay entry previously taken with
    /// [`Self::updated_entry`] (removing the entry when `prev` is
    /// `None`). Takes the publish-write gate so grouped snapshots
    /// observe the restore atomically.
    pub(crate) fn restore_updated_entry(
        &self,
        date: Date,
        prev: Option<Option<std::sync::Arc<crate::partition::UpdatedState>>>,
    ) {
        if let TableKind::Disk(disk) = &self.kind {
            let _gate = self.publish_gate.write();
            let mut map = crate::lock(&disk.updated);
            match prev {
                Some(entry) => {
                    map.insert(date, entry);
                }
                None => {
                    map.remove(&date);
                }
            }
        }
    }

    /// Whether any partition of this (disk) table carries a live
    /// tombstone pointer with at least one deleted row. Retained for
    /// diagnostics: ALTER/REPAIR no longer refuse while this holds
    /// (they carry committed tombstones forward, design §22.2).
    #[allow(dead_code)]
    pub(crate) fn has_live_tombstones(&self) -> Result<bool> {
        if self.is_in_memory() {
            return Ok(false);
        }
        let dates = self.list_dates()?;
        for snap in self.disk_snapshots_grouped(&dates) {
            let snap = snap?;
            if snap.deleted.as_ref().is_some_and(|s| s.deleted_count > 0) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Flush and drop the cached partition writer for `date`
    /// (zero-copy segment publish must close writers that hold the
    /// replaced inode open; see `Table::drop_writer_for_date`).
    pub(crate) fn drop_partition_writer(&self, date: Date) -> Result<()> {
        match &self.kind {
            TableKind::Disk(disk) => disk.lock().drop_writer_for_date(date),
            TableKind::Mem(_) => Ok(()),
        }
    }

    /// Open a consistent snapshot [`Partition`] for `date` (on-disk
    /// tables only), via the per-table partition cache when enabled.
    /// The table mutex is held only for the call itself (which flushes
    /// buffered appends for that date first). The snapshot is
    /// truncated to the partition's published watermark, acquired
    /// under the publish-read lock.
    pub(crate) fn disk_snapshot(&self, date: Date) -> Result<DiskSnapshot> {
        self.check_not_retired()?;
        match &self.kind {
            TableKind::Disk(disk) => {
                let _gate = self.publish_gate.read();
                // Re-check under the gate: a swap retiring this
                // handle publishes under the same gate discipline,
                // so a snapshot starting after the swap fails loud
                // instead of opening the old generation.
                self.check_not_retired()?;
                let mut snap = disk.snapshot_inner(date, false)?;
                self.apply_disk_tx_overlay(date, &mut snap);
                Ok(snap)
            }
            TableKind::Mem(_) => Err(Error::Unsupported(
                "in-memory table has no disk partition".into(),
            )),
        }
    }

    /// Merge the calling session's uncommitted disk DML overlay for
    /// (`self.name`, `date`) into a committed snapshot. Tombstone
    /// successors replace the committed deleted state; sparse update
    /// patches replace the committed updated state. The partition
    /// template is cloned so the shared cached template is never
    /// mutated. No-op outside an explicit transaction or when the
    /// session staged nothing for this partition.
    fn apply_disk_tx_overlay(&self, date: Date, snap: &mut DiskSnapshot) {
        let Some((deleted, updated)) =
            crate::sql::explicit_tx::disk_overlay_lookup(&self.name, date)
        else {
            return;
        };
        if let Some(d) = deleted {
            snap.deleted = Some(d);
        }
        if let Some(u) = updated {
            snap.updated = Some(u);
        }
        let mut part = snap.partition.snapshot_clone(snap.row_count);
        part.set_deleted_state(snap.deleted.clone());
        part.set_updated_state(snap.updated.clone());
        snap.partition = Arc::new(part);
    }

    /// Snapshots for `dates` acquired under ONE publish-read hold, so
    /// a multi-partition query observes one statement boundary: the
    /// watermark map cannot advance between partitions (per-partition
    /// acquisition alone would let a query straddle a publish and
    /// mix pre/post-statement partitions). Results align with
    /// `dates` order; per-date errors are returned in-band so callers
    /// keep their existing fallback semantics.
    pub(crate) fn disk_snapshots_grouped(&self, dates: &[Date]) -> Vec<Result<DiskSnapshot>> {
        let out = match &self.kind {
            TableKind::Disk(disk) => {
                let _gate = self.publish_gate.read();
                if self.is_retired() {
                    let msg = format!(
                        "table {:?} schema changed (stale handle); retry the statement",
                        self.name
                    );
                    dates
                        .iter()
                        .map(|_| Err(Error::SchemaChanged(msg.clone())))
                        .collect()
                } else {
                    dates
                        .iter()
                        .map(|date| {
                            let mut snap = disk.snapshot_inner(*date, false)?;
                            self.apply_disk_tx_overlay(*date, &mut snap);
                            Ok(snap)
                        })
                        .collect()
                }
            }
            TableKind::Mem(_) => dates
                .iter()
                .map(|_| {
                    Err(Error::Unsupported(
                        "in-memory table has no disk partition".into(),
                    ))
                })
                .collect(),
        };
        // Publish-read hold is released here; a test may now SEAL the
        // table while the caller still works from these pinned snapshots.
        snapshot_pause_after_acquire(&self.name);
        out
    }

    /// Physical (watermark-bypassing) snapshot for `date`: live
    /// physical row count, uncached. Replication overlap verification
    /// reads stored rows through this (rows appended earlier in the
    /// same record are physical but not yet published).
    pub(crate) fn disk_snapshot_physical(&self, date: Date) -> Result<DiskSnapshot> {
        match &self.kind {
            TableKind::Disk(disk) => {
                let _gate = self.publish_gate.read();
                disk.snapshot_physical_inner(date)
            }
            TableKind::Mem(_) => Err(Error::Unsupported(
                "in-memory table has no disk partition".into(),
            )),
        }
    }

    /// Live physical row count of `date` (all rows present in the
    /// column files, published or not; 0 when absent). Positional
    /// replication reserves and validates `start_row` against this —
    /// never the visible watermark, which lags physical storage by
    /// design mid-statement. Errors propagate (a corrupt partition
    /// must not reserve a guessed position).
    pub fn physical_row_count_for_date(&self, date: Date) -> Result<usize> {
        match &self.kind {
            TableKind::Mem(mem) => {
                let guard = mem.read();
                Ok(guard
                    .get(&date)
                    .map(|cols| cols.first().map_or(0, MemColumn::len))
                    .unwrap_or(0))
            }
            TableKind::Disk(disk) => {
                let table = disk.lock();
                // Fast path: a cached writer tracks the physical
                // count in memory (seeded at open, bumped per
                // batch). Positional replication asks this on
                // every INSERT (reserve seed + apply validation);
                // without it each ask re-read `.schema`, resolved
                // `CURRENT`, probed `.compression` and statted
                // every column file — several opens/stats per
                // statement under the pipeline submit lock. Every
                // path that rewrites the live files drops the
                // writer first, so a cached count is authoritative;
                // a cold partition (no writer) keeps the exact
                // metadata behaviour below.
                if let Some(n) = table.writer_row_count(date) {
                    return Ok(n);
                }
                table.row_count(date)
            }
        }
    }

    /// In-memory `sorted` attribute for `date` (designated ts column).
    /// On-disk handles report via `Partition::sorted_attr` instead.
    pub fn mem_sorted_flag(&self, date: Date) -> bool {
        match &self.kind {
            TableKind::Mem(mem) => mem.sorted_flag(date),
            TableKind::Disk(_) => true,
        }
    }

    /// Grouped index over an in-memory symbol column slice (cached).
    pub fn mem_group_index(
        &self,
        date: Date,
        col_idx: usize,
        symbols: &[u32],
    ) -> Option<Arc<crate::attributes::GroupIndex>> {
        match &self.kind {
            TableKind::Mem(mem) => mem.group_index_cached(date, col_idx, symbols),
            TableKind::Disk(_) => None,
        }
    }

    /// Whether the partition for `date` is sealed (on-disk only; in-memory
    /// partitions are never closed).
    pub fn is_closed(&self, date: Date) -> bool {
        match &self.kind {
            TableKind::Mem(_) => false,
            TableKind::Disk(disk) => disk.lock().is_closed(date),
        }
    }

    /// Build a virtual in-memory table (used for `pg_catalog` /
    /// `information_schema` compatibility views). `rows` are
    /// schema-ordered [`Value`] rows; text/symbol values are interned
    /// through `intern` so indexes match the active query dictionary.
    pub fn virtual_mem<F>(
        name: String,
        mut schema: Vec<ColumnDef>,
        rows: Vec<Vec<Value>>,
        intern: F,
    ) -> Result<Arc<TableHandle>>
    where
        F: Fn(&str) -> Result<u32>,
    {
        crate::types::normalize_column_ids(&mut schema);
        let columns = build_mem_columns_interner(&schema, &rows, &intern)?;
        let mem = Arc::new(MemTable::new());
        if !rows.is_empty() || !columns.is_empty() {
            let date = Date::new(2026, 1, 1)?;
            mem.append(&schema, date, columns);
        }
        let stats = Arc::clone(mem.stats());
        Ok(Arc::new(TableHandle {
            name,
            schema,
            kind: TableKind::Mem(mem),
            cluster_by: None,
            primary_key: Vec::new(),
            pk_index: super::keyed::PkIndex::new(),
            schema_version: 1,
            table_id: 0,
            commit_lock: std::sync::Arc::new(parking_lot::ReentrantMutex::new(())),
            delete_lock: parking_lot::ReentrantMutex::new(()),
            retired: std::sync::atomic::AtomicBool::new(false),
            layout_generation: std::sync::atomic::AtomicU64::new(0),
            publish_gate: PublishGate::new(),
            publish_seq: std::sync::atomic::AtomicU64::new(0),
            #[cfg(feature = "server")]
            subscription_hub: Arc::new(super::subscription::SubscriptionHub::new()),
            constraints: ConstraintStore::default(),
            stats,
        }))
    }

    /// Live row count from this handle's in-memory published
    /// watermarks and seeded tombstone states only — no snapshot
    /// construction and no column-file stats. Explicit-tx BEGIN
    /// needs a per-table count for every table on every BEGIN, and
    /// snapshotting each partition there made a one-row transaction
    /// pay milliseconds of file I/O at its BEGIN statement before
    /// any row was staged (measured ~0.9 ms median at 10M rows,
    /// #230). Partitions with no seeded watermark count 0: they
    /// were empty or absent when this handle was seeded, and any
    /// later append publishes a watermark here. Tombstones come
    /// from the seeded deleted states (loaded at handle creation,
    /// maintained by every delete publish, and carried across
    /// ALTER/RENAME handle swaps by `seed_deleted_map`). If a
    /// visible partition has NO seeded tombstone entry at all
    /// (not yet loaded), the fast sum cannot know its deletions,
    /// so this falls back to the exact [`Self::row_count_total`]
    /// for the whole table rather than overstating — exactness
    /// first, speed on every seeded handle (the common case).
    /// The count feeds only the `n_live_tup` estimate correction
    /// at ROLLBACK, whose after-count is also exact.
    pub(crate) fn live_row_count_fast(&self) -> usize {
        match &self.kind {
            TableKind::Mem(mem) => {
                let guard = mem.read();
                guard
                    .values()
                    .map(|cols| cols.first().map_or(0, MemColumn::len))
                    .sum()
            }
            TableKind::Disk(disk) => {
                // Clone both maps, then sum lock-free: no nested
                // lock hold against a concurrent publish.
                let visible = crate::lock(&disk.visible).clone();
                let deleted = crate::lock(&disk.deleted).clone();
                // A visible partition with no seeded tombstone entry
                // may carry deletions we cannot see in memory (e.g. a
                // freshly swapped handle before its first snapshot, or
                // after a cache clear). Fall back to the exact count
                // (no map locks held here) instead of overstating.
                if visible.keys().any(|d| !deleted.contains_key(d)) {
                    return self.row_count_total();
                }
                let mut total = 0usize;
                for (date, &rows) in &visible {
                    let live = match deleted.get(date) {
                        Some(Some(state)) => state.live_below(rows),
                        _ => rows,
                    };
                    total = total.saturating_add(live);
                }
                total
            }
        }
    }

    /// Best-effort total row count across partitions (0 on error).
    pub fn row_count_total(&self) -> usize {
        match &self.kind {
            TableKind::Mem(mem) => {
                let guard = mem.read();
                guard
                    .values()
                    .map(|cols| cols.first().map_or(0, MemColumn::len))
                    .sum()
            }
            TableKind::Disk(disk) => {
                let dates = match disk.dates() {
                    Ok(d) => d,
                    Err(_) => return 0,
                };
                let mut total = 0usize;
                for snap in self.disk_snapshots_grouped(&dates).into_iter().flatten() {
                    // User-facing total: live rows (§4.4), not the
                    // physical watermark (snapshot manifests use
                    // `row_count_for_date` directly and stay physical).
                    let live = match &snap.deleted {
                        Some(state) => state.live_below(snap.row_count),
                        None => snap.row_count,
                    };
                    total = total.saturating_add(live);
                }
                total
            }
        }
    }

    /// Append fully-materialized, schema-ordered `rows` to the partition
    /// for `date`, creating it if needed. Returns the row count appended.
    /// On-disk appends go through Phase 1 [`Table::append`] and are then
    /// flushed to the OS so a subsequent read on this engine sees them.
    pub fn append_rows(
        &self,
        date: Date,
        rows: &[Vec<Value>],
        mem_symbols: Option<&MemSymbols>,
    ) -> Result<usize> {
        self.check_not_retired()?;
        if rows.is_empty() {
            return Ok(0);
        }
        let appended = match &self.kind {
            TableKind::Disk(disk) => {
                // Single-partition direct append: serialize against
                // whole-statement writers, pre-insert the watermark,
                // then publish immediately (one partition = atomic
                // by itself). A streaming COPY never touches live
                // files, so nothing waits here except a commit
                // merge briefly holding the same lock.
                let _commit = self.commit_guard();
                let visible_before = disk.ensure_visible_entry(date)?;
                let columns = build_disk_columns(&self.schema, rows)?;
                let (appended, first_for_date) = {
                    let mut table = disk.lock();
                    let first_for_date = !table.has_writer(date);
                    let appended = table.append(date, Batch::new(columns))?;
                    table.flush_partition_buffers_and_symbols(date)?;
                    (appended, first_for_date)
                };
                self.publish_visible(date, visible_before + appended);
                // The append may have triggered a Table-level
                // auto-seal of older partitions (below the
                // catalog): reconcile any watermark a
                // vacuum-filtering seal left above physical. Only
                // a first-for-date append can trigger that seal
                // (`append_inner` gates on the same test), so the
                // sweep over every older partition runs at most
                // once per writer open instead of per INSERT.
                if first_for_date {
                    self.reconcile_auto_sealed_visible(date);
                }
                appended
            }
            TableKind::Mem(mem) => {
                let symbols = mem_symbols.ok_or_else(|| {
                    Error::TypeError("internal: in-memory append without a symbol store".into())
                })?;
                let columns = build_mem_columns(&self.schema, rows, symbols)?;
                mem.append(&self.schema, date, columns);
                #[cfg(feature = "server")]
                {
                    // No subscribers: never clone rows into ticks. Still
                    // advance the live seq and leave a seq-only marker so
                    // a later explicit resume fails loudly instead of
                    // silently skipping this commit.
                    if self.has_live_subscribers() {
                        let ticks = rows
                            .iter()
                            .enumerate()
                            .map(|(i, v)| super::subscription::TickRow {
                                ordinal: i as u64,
                                values: v.clone(),
                            })
                            .collect();
                        self.publish_live_kind(super::subscription::TickKind::Rows, ticks);
                    } else {
                        let seq = self.publish_visible_batch_live(&[]);
                        self.subscription_hub.publish(seq);
                    }
                }
                rows.len()
            }
        };
        // One relaxed atomic per user-facing INSERT/COPY batch. Apply-side
        // appends (`append_columns_data*`) are deliberately NOT counted:
        // the leader applies its own WAL records too, so counting both
        // would double-report every replicated insert.
        self.stats.record_inserts(appended);
        Ok(appended)
    }

    /// Published (visible) row count of one partition (0 when
    /// absent). This is the count queries observe; rows appended by
    /// an in-flight statement are not included until it publishes.
    /// Positional replication positions use
    /// [`Self::physical_row_count_for_date`] instead — the Phase 7f F
    /// error-propagation contract lives there now (this value would
    /// be wrong as a `start_row` mid-statement by design). Errors
    /// propagate on the lazy-load path (absent watermark entry
    /// against a corrupt partition).
    pub fn row_count_for_date(&self, date: Date) -> Result<usize> {
        match &self.kind {
            TableKind::Mem(mem) => {
                let guard = mem.read();
                Ok(guard
                    .get(&date)
                    .map(|cols| cols.first().map_or(0, MemColumn::len))
                    .unwrap_or(0))
            }
            TableKind::Disk(disk) => {
                let _gate = self.publish_gate.read();
                disk.visible_count(date)
            }
        }
    }

    /// Live (post-tombstone) row count of one partition (design
    /// §4.4): `visible − deleted_below(visible)` under the snapshot's
    /// pinned tombstone state. This is the count user-facing stats
    /// and `count(*)`-style reporting observe; [`Self::row_count_for_date`]
    /// stays the PHYSICAL published watermark for snapshot manifests,
    /// TX publish and positional replication. 0 when absent.
    pub fn live_row_count_for_date(&self, date: Date) -> Result<usize> {
        match &self.kind {
            TableKind::Mem(_) => self.row_count_for_date(date),
            TableKind::Disk(disk) => {
                if !disk.dates()?.contains(&date) {
                    return Ok(0);
                }
                let snap = self.disk_snapshot(date)?;
                Ok(match &snap.deleted {
                    Some(state) => state.live_below(snap.row_count),
                    None => snap.row_count,
                })
            }
        }
    }

    /// Append typed column vectors directly (replication positional apply).
    /// Symbols arrive as `SymbolStr` (or raw validated indexes).
    /// Disk appends are NOT published here — the caller publishes the
    /// whole statement/record at its end (see the disk branch).
    /// Crate-private: the publish counterpart is crate-private too, so
    /// external callers could append rows no reader could ever see.
    pub(crate) fn append_columns_data(
        &self,
        date: Date,
        columns: Vec<ColumnData>,
        mem_symbols: Option<&MemSymbols>,
    ) -> Result<usize> {
        // DELETE §11 adaptive scan: record that a per-statement INSERT is
        // flowing so an in-flight DELETE can pick the gentle scan pool
        // instead of starving this append.  Bulk seeds use `Table::append`
        // directly and deliberately do not touch this signal.
        let rows = columns.first().map_or(0, ColumnData::len);
        crate::delete_sched::note_append();
        crate::delete_sched::note_writer_rows(rows as u64);
        self.check_not_retired()?;
        if columns.is_empty() {
            return Err(Error::TypeError("append with no columns".into()));
        }
        let appended = match &self.kind {
            TableKind::Disk(disk) => {
                // Pre-insert the watermark BEFORE bytes land so no
                // reader can lazy-load a mid-append tail. Deliberately
                // NO publish and NO cache note here: the caller
                // publishes the whole statement/record once every
                // partition landed (`append_partitioned` standalone,
                // `apply_log_record_inner` in replication).
                disk.ensure_visible_entry(date)?;
                let (appended, first_for_date) = {
                    let mut table = disk.lock();
                    let first_for_date = !table.has_writer(date);
                    // #381: pre-append physical rows, so a failure of
                    // the flush AFTER a successful append (the
                    // append's own bytes already reached the files)
                    // rolls the partition back to exactly its
                    // pre-statement lengths instead of leaving an
                    // unpublished tail that later appends splice
                    // onto. `Table::append_inner` already rolls back
                    // its own write/flush failures; this covers the
                    // second flush (symbol dictionary + buffers).
                    let pre_rows = table
                        .writer_row_count(date)
                        .map(|n| n as u64)
                        .or_else(|| table.row_count(date).ok().map(|n| n as u64))
                        .unwrap_or(0);
                    let a = table.append(date, Batch::new(columns))?;
                    match table.flush_partition_buffers_and_symbols(date) {
                        Ok(()) => (a, first_for_date),
                        Err(fe) => {
                            let rolled = table.truncate_partition_to(date, pre_rows);
                            drop(table);
                            disk.invalidate_date(date);
                            return match rolled {
                                Ok(()) => Err(fe),
                                Err(rb) => Err(Error::OutcomeUnknown(format!(
                                    "append flushed-partition rollback to {pre_rows} rows failed ({rb}) after flush error ({fe}); outcome unknown"
                                ))),
                            };
                        }
                    }
                };
                // `Table::append` may have auto-sealed older
                // partitions below the catalog; a vacuum-filtering
                // seal leaves `visible > physical` stale there.
                // Unpublished statement tails have physical >=
                // visible, so reconcile is a no-op for them. Only a
                // first-for-date append can trigger the seal, so
                // skip the sweep on every subsequent append (the
                // single-row INSERT hot path under load).
                if first_for_date {
                    self.reconcile_auto_sealed_visible(date);
                }
                appended
            }
            TableKind::Mem(mem) => {
                let symbols = mem_symbols.ok_or_else(|| {
                    Error::TypeError("internal: in-memory append without a symbol store".into())
                })?;
                let mem_cols = data_to_mem_columns(&self.schema, columns, symbols)?;
                mem.append(&self.schema, date, mem_cols);
                rows
            }
        };
        self.stats.record_inserts(appended);
        Ok(appended)
    }

    /// Borrowed-slice counterpart of [`Self::append_columns_data`]
    /// for replication apply's no-overlap case: the record's columns
    /// are written without deep-cloning them first (the owned path
    /// used to `columns.to_vec()` — every inner `Vec` and every
    /// `SymbolStr` `String` copied — only for the disk writer to
    /// replace the symbol columns with interned indexes anyway).
    /// Disk tables append straight from the borrowed slice via
    /// [`Table::append_borrowed`]; the in-memory branch still hands
    /// `data_to_mem_columns` an owned clone (mem tables are the
    /// cheap no-WAL control path, not the disk write path this
    /// exists for). Same publish contract as the owned variant:
    /// disk appends are NOT published here.
    pub(crate) fn append_columns_data_borrowed(
        &self,
        date: Date,
        columns: &[ColumnData],
        mem_symbols: Option<&MemSymbols>,
    ) -> Result<usize> {
        let rows = columns.first().map_or(0, ColumnData::len);
        crate::delete_sched::note_append();
        crate::delete_sched::note_writer_rows(rows as u64);
        self.check_not_retired()?;
        if columns.is_empty() {
            return Err(Error::TypeError("append with no columns".into()));
        }
        let appended = match &self.kind {
            TableKind::Disk(disk) => {
                disk.ensure_visible_entry(date)?;
                let (appended, first_for_date) = {
                    let mut table = disk.lock();
                    let first_for_date = !table.has_writer(date);
                    // #381: see `append_columns_data` — roll the
                    // physical append back on a post-append flush
                    // failure so no unpublished tail survives.
                    let pre_rows = table
                        .writer_row_count(date)
                        .map(|n| n as u64)
                        .or_else(|| table.row_count(date).ok().map(|n| n as u64))
                        .unwrap_or(0);
                    let a = table.append_borrowed(date, columns)?;
                    match table.flush_partition_buffers_and_symbols(date) {
                        Ok(()) => (a, first_for_date),
                        Err(fe) => {
                            let rolled = table.truncate_partition_to(date, pre_rows);
                            drop(table);
                            disk.invalidate_date(date);
                            return match rolled {
                                Ok(()) => Err(fe),
                                Err(rb) => Err(Error::OutcomeUnknown(format!(
                                    "append flushed-partition rollback to {pre_rows} rows failed ({rb}) after flush error ({fe}); outcome unknown"
                                ))),
                            };
                        }
                    }
                };
                if first_for_date {
                    self.reconcile_auto_sealed_visible(date);
                }
                appended
            }
            TableKind::Mem(mem) => {
                let symbols = mem_symbols.ok_or_else(|| {
                    Error::TypeError("internal: in-memory append without a symbol store".into())
                })?;
                let mem_cols = data_to_mem_columns(&self.schema, columns.to_vec(), symbols)?;
                mem.append(&self.schema, date, mem_cols);
                rows
            }
        };
        self.stats.record_inserts(appended);
        Ok(appended)
    }

    /// Preflight for replicated appends: ensure writers for `date`
    /// can be opened (creating the partition if needed) so `EMFILE` /
    /// schema errors surface before the statement is WAL-logged.
    /// In-memory tables need no files and always succeed. Closed
    /// partitions fail with [`Error::PartitionClosed`].
    pub fn ensure_partition_writer(&self, date: Date) -> Result<()> {
        match &self.kind {
            TableKind::Mem(_) => {
                if self.is_closed(date) {
                    return Err(Error::PartitionClosed(date));
                }
                Ok(())
            }
            TableKind::Disk(disk) => {
                {
                    let table = disk.lock();
                    table.ensure_partition_writer(date)?;
                }
                // Pre-insert the watermark before any apply bytes can
                // land for this partition (leader preflight).
                disk.ensure_visible_entry(date)?;
                disk.note_append(date);
                Ok(())
            }
        }
    }

    /// Roll back partition `date` to `keep_rows` rows (leader-side
    /// rollback of a partially applied statement). Disk partitions
    /// truncate their column files; in-memory partitions truncate
    /// their vectors. Returns the row count now present.
    ///
    /// #414 invariant: a LIVE cut never goes below the published
    /// row count `W` (the visible watermark readers snapshot
    /// against). Readers only touch bytes below `W`, so cutting to
    /// `keep_rows >= W` cannot strand a pinned mmap; every live
    /// caller here is a rollback to the pre-append/pre-tx start,
    /// which is exactly `W`. Cuts below `W` are boot-only (startup
    /// heal, torn-tail replay), where no mapping from a previous
    /// incarnation can exist once that incarnation has drained
    /// (`RaftRuntime::shutdown`); they go through
    /// [`Self::truncate_partition_date_at_boot`]. Tx Segment
    /// rollbacks (`_for_txid` / `_for_commit_record`) are exempt
    /// from the visible-map check: there `keep_rows` is the tx's
    /// allocated start (proven by the txid/commit-record evidence),
    /// i.e. exactly the pre-tx watermark, while the visible map
    /// already counts the tx's own tail.
    pub fn truncate_partition_date(&self, date: Date, keep_rows: u64) -> Result<usize> {
        self.truncate_partition_date_for_txid(date, keep_rows, None)
    }

    /// `truncate_partition_date` for the COPY Segment rollback
    /// (`src/sql/tx.rs`): `rollback_txid` is the transaction being
    /// rolled back, passed down so a missing live column at
    /// `keep_rows == 0` is legitimized only by that txid's complete
    /// segments plus its `--start` meta (#287 round 3). All other
    /// callers use `truncate_partition_date` (strict, no txid).
    /// `truncate_partition_date` for the replicated COPY Segment
    /// rollback (#287 round 4): allocation evidence is the commit
    /// record's recorded start for `txid` (`committed_start`), not a
    /// `--start` meta file. Legitimizes only when
    /// `committed_start == keep_rows`; txid correlation and segment
    /// completeness checks are unchanged.
    pub(crate) fn truncate_partition_date_for_commit_record(
        &self,
        date: Date,
        keep_rows: u64,
        txid: u64,
        committed_start: u64,
    ) -> Result<usize> {
        match &self.kind {
            TableKind::Mem(mem) => {
                mem.truncate_to(&self.schema, date, keep_rows as usize);
                self.row_count_for_date(date)
            }
            TableKind::Disk(disk) => {
                let _gate = self.publish_gate.write();
                // #464: drop the cached template BEFORE the cut
                // decides COW vs in-place, under the write gate (no
                // new snapshot can re-pin in between: acquisition
                // takes the read gate). A snapshot clone that is
                // still live keeps the cells — and their registry
                // pins — alive, so a truly live reader still forces
                // COW; a merely cached template no longer does.
                disk.invalidate_date(date);
                // No visible-map check here (#414): this is a tx
                // rollback to the tx's allocated start recorded in
                // the commit record (`committed_start == keep_rows`
                // is enforced by the proof checks below), and the
                // visible map at this point includes the tx's own
                // segment-merged tail — the pre-tx watermark the
                // invariant names is `keep_rows` itself, by
                // construction of the proof, not the current map.
                {
                    let table = disk.lock();
                    table.truncate_partition_to_for_commit_record(
                        date,
                        keep_rows,
                        txid,
                        committed_start,
                    )?;
                }
                let actual = {
                    let table = disk.lock();
                    table.row_count(date)?
                };
                disk.set_visible_inner(date, actual);
                disk.invalidate_date(date);
                Ok(actual)
            }
        }
    }

    pub(crate) fn truncate_partition_date_for_txid(
        &self,
        date: Date,
        keep_rows: u64,
        rollback_txid: Option<u64>,
    ) -> Result<usize> {
        // Tx Segment rollback (`Some(txid)`): exempt from the
        // visible-map assert for the same reason as the
        // commit-record variant — `keep_rows` is the tx's allocated
        // start (the pre-tx watermark), while the visible map
        // already counts this tx's merged tail. The strict
        // statement-rollback path (`None`) keeps the assert.
        let allow_below_published = rollback_txid.is_some();
        self.truncate_partition_date_for_txid_inner(
            date,
            keep_rows,
            rollback_txid,
            allow_below_published,
        )
    }

    /// Boot-only cut below the published watermark (#414): startup
    /// heal and torn-tail replay, run before this incarnation
    /// serves readers and after the previous incarnation has fully
    /// drained (`RaftRuntime::shutdown` waits for its in-flight
    /// applies), so no pinned mapping from a previous incarnation
    /// can exist. Live rollbacks must use
    /// [`Self::truncate_partition_date`] (refuses `keep_rows < W`).
    pub(crate) fn truncate_partition_date_at_boot(
        &self,
        date: Date,
        keep_rows: u64,
    ) -> Result<usize> {
        self.truncate_partition_date_for_txid_inner(date, keep_rows, None, true)
    }

    fn truncate_partition_date_for_txid_inner(
        &self,
        date: Date,
        keep_rows: u64,
        rollback_txid: Option<u64>,
        allow_below_published: bool,
    ) -> Result<usize> {
        match &self.kind {
            TableKind::Mem(mem) => {
                mem.truncate_to(&self.schema, date, keep_rows as usize);
                self.row_count_for_date(date)
            }
            TableKind::Disk(disk) => {
                // Hold the publish gate across truncate + watermark
                // reset: a concurrent snapshot must never observe
                // the physical cut against the pre-truncate watermark
                // (it would fail `physical >= visible` or, worse,
                // serve rows being cut). The watermark is set
                // absolutely (not monotonic publish): physical rows
                // were just cut to `keep_rows`.
                let _gate = self.publish_gate.write();
                if !allow_below_published {
                    check_live_cut_above_published(disk, &self.name, date, keep_rows)?;
                }
                // #464: drop the cached template before the cut
                // decides COW vs in-place (see the commit-record
                // variant): cached-template pins must not force a
                // prefix copy when no live reader exists. Still
                // under the write gate, so no new pin can land
                // between this and the writer-guarded cut below.
                disk.invalidate_date(date);
                {
                    let table = disk.lock();
                    match rollback_txid {
                        None => table.truncate_partition_to(date, keep_rows)?,
                        Some(txid) => {
                            table.truncate_partition_to_for_txid(date, keep_rows, Some(txid))?
                        }
                    }
                }
                // Watermark follows the ACTUAL post-truncate physical
                // count (a missing partition truncates to a no-op 0,
                // never to `keep_rows`). F-08/#414: live cuts refuse
                // `keep_rows < W` above, so this in-place cut never
                // strands a published reader's mmap (see the note on
                // `publish_gate`); boot cuts use the exempt variant.
                let actual = {
                    let table = disk.lock();
                    table.row_count(date)?
                };
                disk.set_visible_inner(date, actual);
                disk.invalidate_date(date);
                Ok(actual)
            }
        }
    }

    /// Ensure an (empty) epoch partition exists so a created table is
    /// discoverable on disk after reopen/snapshot even with zero rows.
    pub fn ensure_epoch_partition(&self) -> Result<()> {
        let epoch = Date::new(1970, 1, 1)?;
        match &self.kind {
            TableKind::Disk(disk) => {
                // Always go through `ensure_partition_writer` (which
                // creates `.schema` + empty column files via
                // `open_writer`, and rewrites an empty/torn `.schema`)
                // instead of an empty `Table::append`: batch validation
                // rejects NUMERIC columns (no `ColumnData` variant maps
                // to them yet), and a torn epoch *directory* without a
                // readable `.schema` must be healed, not mistaken for
                // an existing partition via `dates()`.
                disk.ensure_visible_entry(epoch)?;
                match self.ensure_partition_writer(epoch) {
                    Ok(()) => {}
                    Err(Error::PartitionClosed(_)) => {
                        // A sealed epoch partition already carries a
                        // readable `.schema`; nothing to heal.
                        return Ok(());
                    }
                    Err(e) => return Err(e),
                }
                {
                    let table = disk.lock();
                    table.flush_buffers()?;
                }
                disk.note_append(epoch);
                Ok(())
            }
            TableKind::Mem(mem) => {
                let guard = mem.read();
                if guard.contains_key(&epoch) {
                    return Ok(());
                }
                drop(guard);
                let empty: Vec<MemColumn> =
                    self.schema.iter().map(MemColumn::empty_for_def).collect();
                mem.append(&self.schema, epoch, empty);
                Ok(())
            }
        }
    }

    /// Seal one partition (replication `ClosePartition` apply).
    /// Row counts are unchanged by closing (flush + `.closed`
    /// marker), so the visible watermark needs no adjustment; the
    /// commit lock only serializes against statement writers.
    pub fn close_partition_date(&self, date: Date) -> Result<()> {
        match &self.kind {
            TableKind::Mem(_) => Ok(()),
            TableKind::Disk(disk) => {
                // Clustered close seals first (§13.3) — with
                // tombstones that seal vacuum-filters (§9.1), so
                // capture the below-visible tombstone count for
                // the watermark adjustment, as in seal_partition_date.
                let (visible_before, deleted_below) = {
                    let snap = self.disk_snapshot(date)?;
                    let below = snap
                        .deleted
                        .as_ref()
                        .map_or(0, |s| s.deleted_below(snap.row_count));
                    (snap.row_count, below)
                };
                let _commit = self.commit_guard();
                {
                    let table = disk.lock();
                    table.close_partition(date)?;
                }
                disk.invalidate_date(date);
                if deleted_below > 0 {
                    self.set_visible_count(date, visible_before - deleted_below);
                }
                Ok(())
            }
        }
    }

    /// Close without sealing (replication `ClosePartition` replay
    /// whose log position precedes overlay commits already on disk;
    /// see `DiskTable::close_partition_no_seal`). No vacuum happens,
    /// so no visible-watermark adjustment applies.
    pub(crate) fn close_partition_date_no_seal(&self, date: Date) -> Result<()> {
        match &self.kind {
            TableKind::Mem(_) => Ok(()),
            TableKind::Disk(disk) => {
                let _commit = self.commit_guard();
                {
                    let table = disk.lock();
                    table.close_partition_no_seal(date)?;
                }
                disk.invalidate_date(date);
                Ok(())
            }
        }
    }

    pub(crate) fn flush_disk(&self) -> Result<()> {
        match &self.kind {
            TableKind::Mem(_) => Ok(()),
            TableKind::Disk(disk) => disk.lock().flush(),
        }
    }

    /// Visible-watermark map of a disk handle (empty for mem).
    pub(crate) fn visible_map_snapshot(&self) -> HashMap<Date, usize> {
        match &self.kind {
            TableKind::Mem(_) => HashMap::new(),
            TableKind::Disk(disk) => disk.visible_map_snapshot(),
        }
    }

    /// Overwrite a disk handle's visible-watermark map with the
    /// carried-over map from the superseded handle (ALTER swap).
    pub(crate) fn seed_visible_map(&self, map: HashMap<Date, usize>) {
        if let TableKind::Disk(disk) = &self.kind {
            disk.seed_visible_map(map);
        }
    }

    /// Seeded tombstone-state map of a disk handle (empty for mem).
    pub(crate) fn deleted_map_snapshot(&self) -> HashMap<Date, Option<Arc<DeletedState>>> {
        match &self.kind {
            TableKind::Mem(_) => HashMap::new(),
            TableKind::Disk(disk) => disk.deleted_map_snapshot(),
        }
    }

    /// Overwrite a disk handle's seeded tombstone-state map with the
    /// carried-over map from the superseded handle (ALTER swap), so
    /// `live_row_count_fast` stays exact across the swap.
    pub(crate) fn seed_deleted_map(&self, map: HashMap<Date, Option<Arc<DeletedState>>>) {
        if let TableKind::Disk(disk) = &self.kind {
            disk.seed_deleted_map(map);
        }
    }

    /// Set individual visible-watermark entries absolutely (disk
    /// tables only; no-op for mem tables). Used by snapshot install
    /// to apply the manifest's `visible` section (design §5.4).
    pub(crate) fn seed_visible_entries(&self, entries: &[(Date, usize)]) {
        if let TableKind::Disk(disk) = &self.kind {
            disk.seed_visible_entries(entries);
        }
    }

    /// Flush + drop all cached disk writers (ALTER/RENAME publish).
    pub(crate) fn drop_disk_writers(&self) {
        if let TableKind::Disk(disk) = &self.kind {
            disk.drop_all_writers();
        }
    }

    /// Flush one partition's writers + symbols to the OS (ALTER
    /// build snapshot / delta-copy freshness).
    pub(crate) fn flush_disk_date(&self, date: Date) -> Result<()> {
        match &self.kind {
            TableKind::Mem(_) => Ok(()),
            TableKind::Disk(disk) => disk.lock().flush_partition_buffers_and_symbols(date),
        }
    }

    pub(crate) fn clear_disk_cache(&self) {
        if let TableKind::Disk(disk) = &self.kind {
            disk.clear_cache();
        }
    }

    /// Remove every on-disk partition directory of this table (DROP TABLE).
    /// In-memory tables are a no-op here (dropping the handle drops the data).
    ///
    /// Deferred removal (issue #240): physical deletion must never fail
    /// the DROP. In-flight readers hold snapshots/mmaps of the dropped
    /// table's files, background seal/vacuum publishes can land files
    /// mid-deletion, and writers flush on their own schedule — a
    /// `remove_dir_all` racing any of them can fail (`Directory not
    /// empty`, a mapped file on Windows, …), and the old code turned
    /// that into an apply error that poisoned the whole node. Instead:
    ///
    /// 1. write the durable DROP marker (crash backstop, as before);
    /// 2. drop writers/cache, then RENAME each `<date>/<table>` dir to
    ///    a unique `.drop-trash-*` sibling in whichever tier root
    ///    holds that date, under `begin_layout_dates` guards (so a
    ///    racing MOVE either finished first — we detach in the new
    ///    root — or cannot snapshot-copy mid-detach, and a later MOVE
    ///    skips the dot-named trash so it cannot resurrect the table)
    ///    — the rename atomically detaches the name (a same-name
    ///    CREATE gets a fresh directory and never sees old files)
    ///    while pinned readers keep their inodes;
    /// 3. delete the trash best-effort; failures stay on disk under
    ///    the trash name (invisible to discovery) and are retried by
    ///    `sweep_drop_trash` at the next pending-drop resolution and
    ///    at every startup (`complete_pending_drops`);
    /// 4. remove the config files, then the marker — the marker is
    ///    retained only while an original dir could not be detached
    ///    or a config file could not be removed, so startup/CREATE
    ///    resolution retries exactly those leftovers. The marker must
    ///    NOT be retained merely because trash deletion is pending:
    ///    a same-name CREATE may already be live under the detached
    ///    name, and startup marker completion would delete ITS dirs.
    ///
    /// This function therefore never returns an IO error for removal
    /// trouble: every failure is logged and deferred. The catalog
    /// change is the durable commit point (WAL record / catalog
    /// removal by the caller); garbage collection of the bytes is
    /// opportunistic and node-local.
    pub fn remove_disk_partitions(&self, root: &Path) -> Result<()> {
        match &self.kind {
            TableKind::Mem(_) => Ok(()),
            TableKind::Disk(disk) => {
                // Release cached templates (and their mmaps) before
                // detaching directories: on Windows a mapped file cannot
                // be deleted. In-flight query snapshots hold their own
                // `Arc`s and are unaffected (they keep their inodes
                // across the rename on POSIX). Drop open writers too:
                // their buffered files would also block deletion, and a
                // lingering writer must never recreate the partition
                // after the DROP.
                // Write a durable root marker BEFORE detaching anything:
                // a crash mid-detach leaves the marker behind, and the
                // next writable open finishes the job
                // (`complete_pending_drops`) before discovering tables.
                // Without this, a leftover partition can be discovered
                // from its surviving `.schema` and WAL replay fails on
                // the missing rows.
                let marker = crate::database::drop_marker_path(root, &self.name);
                let marker_tmp = {
                    let mut tmp = marker.clone().into_os_string();
                    tmp.push(".tmp");
                    std::path::PathBuf::from(tmp)
                };
                let marker_write: Result<()> = (|| {
                    use std::io::Write as _;
                    let mut f = std::fs::OpenOptions::new()
                        .create(true)
                        .write(true)
                        .truncate(true)
                        .open(&marker_tmp)?;
                    f.write_all(self.name.as_bytes())?;
                    f.sync_all()?;
                    drop(f);
                    std::fs::rename(&marker_tmp, &marker)?;
                    crate::partition::sync_dir(root)
                })();
                if let Err(e) = marker_write {
                    // Not fatal: the rename-detach below is itself
                    // atomic, and trash generations are swept at
                    // startup. Log loudly and proceed — returning the
                    // error here poisoned the node (issue #240).
                    eprintln!(
                        "warning: cannot write DROP marker for {:?} ({}): {e}; \
                         proceeding with detached removal",
                        self.name,
                        marker.display()
                    );
                }

                self.drop_disk_writers();
                disk.clear_cache();
                // Tier-aware detach under layout guards (main's tiering
                // semantics × issue #240 deferred removal): resolve
                // each date's directory in whichever tier root holds
                // it, holding `begin_layout_dates` guards for the whole
                // detach so a MOVE of any of these dates either
                // completed before (we then resolve the NEW root) or
                // cannot snapshot-copy while we detach (a later MOVE
                // enumerates live dirs only — the detached generation
                // sits under a dot-name it skips — so it can neither
                // resurrect nor strand the dropped table). Physical
                // deletion still never fails the DROP: trash deletion
                // failure defers, and even the parent-dir journal sync
                // below only retains the marker instead of erroring.
                let mut sync_ok = true;
                let (_detached, leftover) = match self.list_dates() {
                    Ok(dates) => {
                        let _layouts = self.tier_registry().map(|t| t.begin_layout_dates(&dates));
                        // #343: a date in an unconfigured tier has no
                        // resolvable dir to detach (never the hot
                        // root); physical deletion never fails DROP.
                        let date_dirs: Vec<std::path::PathBuf> = dates
                            .iter()
                            .map(|date| match self.tier_registry() {
                                Some(tiers) => tiers.date_root(*date),
                                None => crate::tiering::date_root_on_disk(root, *date),
                            })
                            .filter_map(|r| r.ok())
                            .collect();
                        let (detached, leftover) =
                            crate::database::detach_dropped_table_dirs_at(&date_dirs, &self.name);
                        // Journal every detach in its PARENT date
                        // directory (main's rule: fsyncing only the
                        // root leaves entry removals pending on power
                        // loss). A sync failure retains the marker
                        // (startup/CREATE resolution redoes it) — it
                        // must not fail the apply (issue #240).
                        let mut touched: Vec<std::path::PathBuf> = Vec::new();
                        for p in detached.iter().chain(leftover.iter()) {
                            if let Some(parent) = p.parent() {
                                touched.push(parent.to_path_buf());
                            }
                        }
                        touched.sort();
                        touched.dedup();
                        for date_dir in &touched {
                            if let Err(e) = crate::partition::sync_dir(date_dir) {
                                eprintln!(
                                    "warning: cannot sync date dir {} after DROP of {:?}: \
                                     {e} (marker retained, retried at resolution)",
                                    date_dir.display(),
                                    self.name
                                );
                                sync_ok = false;
                            }
                        }
                        let _still_pinned = crate::database::try_remove_drop_trash(&detached);
                        (detached, leftover)
                    }
                    Err(e) => {
                        // Listing failed: fall back to the disk scan
                        // across every tier root (hot + persisted
                        // tiers). Unguarded against a concurrent MOVE
                        // of an unlisted date, but the scan-by-shape
                        // detach still cannot resurrect: whatever it
                        // misses keeps the marker (below) only if a
                        // leftover is reported — log loudly.
                        eprintln!(
                            "warning: cannot list dates for DROP of {:?}: {e}; \
                             falling back to tier-root disk scan",
                            self.name
                        );
                        let (detached, leftover) =
                            crate::database::detach_dropped_table_dirs(root, &self.name);
                        let _still_pinned = crate::database::try_remove_drop_trash(&detached);
                        (detached, leftover)
                    }
                };
                // The CLUSTER BY config file must not survive the
                // DROP: a later CREATE of the same name without
                // CLUSTER BY would otherwise resurrect the stale
                // cluster setting on reopen. Same for the PRIMARY KEY
                // config: a later unkeyed CREATE must not resurrect a
                // key. Failures retain the marker (below) so startup /
                // CREATE resolution retries them; they never fail here.
                let mut configs_ok = true;
                for path in [
                    root.join(format!("{}.cluster", self.name)),
                    root.join(format!("{}.cluster.tmp", self.name)),
                    root.join(format!("{}.primarykey", self.name)),
                    root.join(format!("{}.primarykey.tmp", self.name)),
                ] {
                    match std::fs::remove_file(&path) {
                        Ok(()) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => {
                            eprintln!(
                                "warning: cannot remove config of dropped table {:?} \
                                 ({}): {e} (deferred)",
                                self.name,
                                path.display()
                            );
                            configs_ok = false;
                        }
                    }
                }
                // Marker last: removed only once every original dir is
                // detached, the parent date dirs are journaled, and
                // the configs are gone — i.e. once the name is fully
                // free for a fresh CREATE. Pending trash deletion does
                // not retain it (see fn docs).
                if leftover.is_empty() && configs_ok && sync_ok {
                    match std::fs::remove_file(&marker) {
                        Ok(()) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => {
                            eprintln!(
                                "warning: cannot remove DROP marker {}: {e} (deferred)",
                                marker.display()
                            );
                        }
                    }
                    if let Err(e) = crate::partition::sync_dir(root) {
                        eprintln!(
                            "warning: cannot sync root after DROP of {:?}: {e}",
                            self.name
                        );
                    }
                } else {
                    eprintln!(
                        "warning: DROP of {:?} partially deferred ({} dir(s) not \
                         detached, configs_ok={configs_ok}, sync_ok={sync_ok}); \
                         marker retained for startup/CREATE resolution",
                        self.name,
                        leftover.len()
                    );
                }
                Ok(())
            }
        }
    }
}

pub(crate) fn data_to_mem_columns(
    schema: &[ColumnDef],
    columns: Vec<ColumnData>,
    symbols: &MemSymbols,
) -> Result<Vec<MemColumn>> {
    if columns.len() != schema.len() {
        return Err(Error::TypeError(format!(
            "column count {} does not match schema {}",
            columns.len(),
            schema.len()
        )));
    }
    let mut out = Vec::with_capacity(columns.len());
    for (def, col) in schema.iter().zip(columns) {
        let mem = match (def.ty, col) {
            (ColumnType::Bool, ColumnData::Bool(v)) => MemColumn::Bool(v),
            (ColumnType::Short, ColumnData::Short(v)) => MemColumn::Short(v),
            (ColumnType::Int, ColumnData::Int(v)) => MemColumn::Int(v),
            (ColumnType::Long, ColumnData::Long(v)) => MemColumn::Long(v),
            (ColumnType::Real, ColumnData::Real(v)) => MemColumn::Real(v),
            (ColumnType::Float, ColumnData::Float(v)) => MemColumn::Float(v),
            (ColumnType::Timestamp, ColumnData::Timestamp(v)) => MemColumn::Timestamp(v),
            (ColumnType::Symbol, ColumnData::Symbol(v)) => MemColumn::Symbol(v),
            (ColumnType::Numeric, ColumnData::Numeric8(v)) => MemColumn::Numeric8 {
                coeff: v,
                scale: i32::from(def.scale()),
            },
            (ColumnType::Numeric, ColumnData::Numeric16(v)) => MemColumn::Numeric16 {
                coeff: v,
                scale: i32::from(def.scale()),
            },
            (ColumnType::Numeric, ColumnData::NumericVar(v)) => MemColumn::NumericVar {
                values: v,
                pair: std::sync::OnceLock::new(),
            },
            (ColumnType::Uuid, ColumnData::Uuid(v)) => MemColumn::Uuid(v),
            (ColumnType::Symbol, ColumnData::SymbolStr(v)) => {
                // Per-batch repeat cache (Phase 7b): ingest batches
                // repeat a small symbol set heavily; a capped linear
                // cache avoids a dictionary lock+hash per row. Misses
                // fall through to the shared dictionary intern.
                let mut cache: Vec<(&str, u32)> = Vec::new();
                let mut indexes = Vec::with_capacity(v.len());
                for item in &v {
                    match item {
                        Some(s) => {
                            let idx = match cache.iter().find(|(c, _)| *c == s.as_str()) {
                                Some((_, idx)) => *idx,
                                None => {
                                    let idx = symbols.intern(s)?;
                                    if cache.len() < 64 {
                                        cache.push((s.as_str(), idx));
                                    }
                                    idx
                                }
                            };
                            indexes.push(idx);
                        }
                        None => indexes.push(SYMBOL_NULL),
                    }
                }
                MemColumn::Symbol(indexes)
            }
            _ => {
                return Err(Error::TypeError(format!(
                    "column {:?} type mismatch in replication apply",
                    def.name
                )))
            }
        };
        out.push(mem);
    }
    Ok(out)
}

pub(crate) fn build_disk_columns(
    schema: &[ColumnDef],
    rows: &[Vec<Value>],
) -> Result<Vec<ColumnData>> {
    let mut columns = Vec::with_capacity(schema.len());
    for (idx, def) in schema.iter().enumerate() {
        let column = match def.ty {
            ColumnType::Bool => ColumnData::Bool(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Bool(b) => Ok(crate::types::bool_to_stored(Some(*b))),
                        Value::Null => Ok(crate::types::BOOL_NULL),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into BOOLEAN column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<u8>>>()?,
            ),
            ColumnType::Short => ColumnData::Short(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(SHORT_NULL),
                        Value::Long(v) => checked_short(*v),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into SMALLINT column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<i16>>>()?,
            ),
            ColumnType::Int => ColumnData::Int(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(INT_NULL),
                        Value::Long(v) => checked_int(*v),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into INTEGER column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<i32>>>()?,
            ),
            ColumnType::Long => ColumnData::Long(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(LONG_NULL),
                        Value::Long(v) => checked_long(*v),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into LONG column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<i64>>>()?,
            ),
            ColumnType::Real => ColumnData::Real(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(REAL_NULL),
                        Value::Float(f) => Ok(if f.is_nan() { REAL_NULL } else { *f as f32 }),
                        Value::Long(v) => Ok(*v as f32),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into REAL column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<f32>>>()?,
            ),
            ColumnType::Float => ColumnData::Float(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(FLOAT_NULL),
                        Value::Float(v) => Ok(*v),
                        Value::Long(v) => Ok(*v as f64),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into DOUBLE column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<f64>>>()?,
            ),
            ColumnType::Symbol => ColumnData::SymbolStr(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(None),
                        Value::Text(s) => Ok(Some(s.clone())),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into SYMBOL column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<Option<String>>>>()?,
            ),
            ColumnType::Timestamp => ColumnData::Timestamp(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(TIMESTAMP_NULL),
                        Value::Timestamp(v) => Ok(*v),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into TIMESTAMP column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<i64>>>()?,
            ),
            ColumnType::Uuid => ColumnData::Uuid(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(crate::types::UUID_NULL),
                        Value::Uuid(u) => u.checked(),
                        Value::Text(s) => crate::uuid::Uuid::parse(s)?.checked(),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into UUID column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<_>>>()?,
            ),
            ColumnType::Numeric => {
                let decimals: Vec<Option<Decimal>> = rows
                    .iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(None),
                        other => Ok(Some(value_to_decimal(other)?)),
                    })
                    .collect::<Result<Vec<Option<Decimal>>>>()?;
                if def.is_variable_numeric() {
                    // Variable tier keeps exact decimals; rounding through
                    // `to_fixed_coeff` would error for unconstrained / p>38
                    // typmods (and silently lose digits otherwise).
                    ColumnData::NumericVar(decimals)
                } else {
                    match def.precision() {
                        Some(p) if p >= 19 => ColumnData::Numeric16(
                            decimals
                                .iter()
                                .map(|d| match d {
                                    None => Ok(NUMERIC16_NULL),
                                    Some(d) => match d.to_fixed_coeff(def.typmod)? {
                                        FixedCoeff::F16(c) => Ok(c),
                                        FixedCoeff::F8(c) => Ok(i128::from(c)),
                                    },
                                })
                                .collect::<Result<Vec<i128>>>()?,
                        ),
                        _ => ColumnData::Numeric8(
                            decimals
                                .iter()
                                .map(|d| match d {
                                    None => Ok(NUMERIC8_NULL),
                                    Some(d) => match d.to_fixed_coeff(def.typmod)? {
                                        FixedCoeff::F8(c) => Ok(c),
                                        FixedCoeff::F16(_) => {
                                            Err(Error::Overflow("numeric field overflow".into()))
                                        }
                                    },
                                })
                                .collect::<Result<Vec<i64>>>()?,
                        ),
                    }
                }
            }
        };
        columns.push(column);
    }
    Ok(columns)
}

fn build_mem_columns(
    schema: &[ColumnDef],
    rows: &[Vec<Value>],
    symbols: &MemSymbols,
) -> Result<Vec<MemColumn>> {
    build_mem_columns_interner(schema, rows, &|s: &str| symbols.intern(s))
}

fn build_mem_columns_interner(
    schema: &[ColumnDef],
    rows: &[Vec<Value>],
    intern: &dyn Fn(&str) -> Result<u32>,
) -> Result<Vec<MemColumn>> {
    let mut columns = Vec::with_capacity(schema.len());
    for (idx, def) in schema.iter().enumerate() {
        let column = match def.ty {
            ColumnType::Bool => MemColumn::Bool(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Bool(b) => Ok(crate::types::bool_to_stored(Some(*b))),
                        Value::Null => Ok(crate::types::BOOL_NULL),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into BOOLEAN column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<u8>>>()?,
            ),
            ColumnType::Short => MemColumn::Short(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(SHORT_NULL),
                        Value::Long(v) => checked_short(*v),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into SMALLINT column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<i16>>>()?,
            ),
            ColumnType::Int => MemColumn::Int(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(INT_NULL),
                        Value::Long(v) => checked_int(*v),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into INTEGER column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<i32>>>()?,
            ),
            ColumnType::Long => MemColumn::Long(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(LONG_NULL),
                        Value::Long(v) => checked_long(*v),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into LONG column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<i64>>>()?,
            ),
            ColumnType::Real => MemColumn::Real(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(REAL_NULL),
                        Value::Float(f) => Ok(if f.is_nan() { REAL_NULL } else { *f as f32 }),
                        Value::Long(v) => Ok(*v as f32),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into REAL column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<f32>>>()?,
            ),
            ColumnType::Float => MemColumn::Float(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(FLOAT_NULL),
                        Value::Float(v) => Ok(*v),
                        Value::Long(v) => Ok(*v as f64),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into DOUBLE column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<f64>>>()?,
            ),
            ColumnType::Symbol => {
                let mut indexes = Vec::with_capacity(rows.len());
                for row in rows {
                    match &row[idx] {
                        Value::Null => indexes.push(SYMBOL_NULL),
                        Value::Text(s) => indexes.push(intern(s)?),
                        other => {
                            return Err(Error::TypeError(format!(
                                "cannot insert {} into SYMBOL column {:?}",
                                value_desc(other),
                                def.name
                            )))
                        }
                    }
                }
                MemColumn::Symbol(indexes)
            }
            ColumnType::Timestamp => MemColumn::Timestamp(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(TIMESTAMP_NULL),
                        Value::Timestamp(v) => Ok(*v),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into TIMESTAMP column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<i64>>>()?,
            ),
            ColumnType::Uuid => MemColumn::Uuid(
                rows.iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(crate::types::UUID_NULL),
                        Value::Uuid(u) => u.checked(),
                        Value::Text(s) => crate::uuid::Uuid::parse(s)?.checked(),
                        other => Err(Error::TypeError(format!(
                            "cannot insert {} into UUID column {:?}",
                            value_desc(other),
                            def.name
                        ))),
                    })
                    .collect::<Result<Vec<_>>>()?,
            ),
            ColumnType::Numeric => {
                let scale = i32::from(def.scale());
                let decimals: Vec<Option<Decimal>> = rows
                    .iter()
                    .map(|row| match &row[idx] {
                        Value::Null => Ok(None),
                        other => Ok(Some(value_to_decimal(other)?)),
                    })
                    .collect::<Result<Vec<Option<Decimal>>>>()?;
                match def.precision() {
                    Some(p) if p >= 19 => MemColumn::Numeric16 {
                        coeff: decimals
                            .iter()
                            .map(|d| match d {
                                None => Ok(NUMERIC16_NULL),
                                Some(d) => match d.to_fixed_coeff(def.typmod)? {
                                    FixedCoeff::F16(c) => Ok(c),
                                    FixedCoeff::F8(c) => Ok(i128::from(c)),
                                },
                            })
                            .collect::<Result<Vec<i128>>>()?,
                        scale,
                    },
                    _ => MemColumn::Numeric8 {
                        coeff: decimals
                            .iter()
                            .map(|d| match d {
                                None => Ok(NUMERIC8_NULL),
                                Some(d) => match d.to_fixed_coeff(def.typmod)? {
                                    FixedCoeff::F8(c) => Ok(c),
                                    FixedCoeff::F16(_) => {
                                        Err(Error::Overflow("numeric field overflow".into()))
                                    }
                                },
                            })
                            .collect::<Result<Vec<i64>>>()?,
                        scale,
                    },
                }
            }
        };
        columns.push(column);
    }
    Ok(columns)
}

fn value_desc(v: &Value) -> &'static str {
    match v {
        Value::Null => "NULL",
        Value::Bool(_) => "boolean",
        Value::Long(_) => "long",
        Value::Float(_) => "double",
        Value::Text(_) => "text",
        Value::Timestamp(_) => "timestamp",
        Value::Date(_) => "date",
        Value::Time(_) => "time",
        Value::TimestampTz(_) => "timestamptz",
        Value::Interval(_) => "interval",
        Value::Numeric(_) => "numeric",
        Value::Uuid(_) => "uuid",
    }
}

/// Exact decimal view of a legacy row-builder value.
fn value_to_decimal(v: &Value) -> Result<Decimal> {
    Ok(match v {
        Value::Long(x) => Decimal::from_i64(*x),
        Value::Float(f) => Decimal::from_f64(*f),
        Value::Numeric(d) => d.clone(),
        Value::Text(t) => Decimal::parse(t)?,
        _ => return Err(Error::TypeError("cannot insert into NUMERIC column".into())),
    })
}

// ---------------------------------------------------------------------------
// Partition sources: the column-slice abstraction over both backends
// ---------------------------------------------------------------------------

/// A borrowed view of one partition's columns, used by the executor's
/// 64Ki-row chunk tasks. On-disk variants borrow a fresh
/// [`Partition`] created per query (so rows appended since the last query
/// are visible even though earlier queries mmap'd the same files);
/// slices are truncated to the row-count snapshot taken when the
/// partition was prepared, so a concurrent append cannot tear a scan.
pub enum PartitionSource<'a> {
    /// On-disk mmap partition.
    Disk {
        /// The partition (lazy per-column mmaps).
        partition: &'a Partition,
        /// Row-count snapshot for this scan.
        row_count: usize,
        /// Tombstone state pinned with the row-count snapshot
        /// (design §10.1); `None` = never deleted from.
        deleted: Option<Arc<DeletedState>>,
    },
    /// In-memory owned columns (guard held by the caller for the scan).
    Mem {
        /// Schema-ordered column vectors.
        columns: &'a [MemColumn],
        /// Rows in the partition.
        row_count: usize,
    },
    /// The single pseudo-row of a `FROM`-less SELECT.
    Empty {
        /// Always 1.
        row_count: usize,
    },
}

impl<'a> PartitionSource<'a> {
    /// Rows available in this snapshot.
    pub fn row_count(&self) -> usize {
        match self {
            PartitionSource::Disk { row_count, .. } => *row_count,
            PartitionSource::Mem { row_count, .. } => *row_count,
            PartitionSource::Empty { row_count } => *row_count,
        }
    }

    /// Tombstone state pinned to this source's snapshot (§10.1);
    /// `None` for in-memory/empty sources and never-deleted disk
    /// partitions. The §10.2 gate reads `any_deleted_in(range)` on it.
    pub fn deleted_state(&self) -> Option<&Arc<DeletedState>> {
        match self {
            PartitionSource::Disk { deleted, .. } => deleted.as_ref(),
            _ => None,
        }
    }

    /// Borrow schema column `idx` as a typed slice (truncated to the
    /// snapshot row count). On disk this opens (mmaps) exactly that one
    /// column file — the column-pruning hook.
    pub fn column_slice(&self, schema: &[ColumnDef], idx: usize) -> Result<ColumnSlice<'a>> {
        let truncate = self.row_count();
        let slice = match self {
            PartitionSource::Disk { partition, .. } => {
                let def = schema.get(idx).ok_or_else(|| {
                    Error::UnknownColumn(format!("column index {idx} out of range"))
                })?;
                partition.column(&def.name)?
            }
            PartitionSource::Mem { columns, .. } => {
                let column = columns.get(idx).ok_or_else(|| {
                    Error::UnknownColumn(format!("column index {idx} out of range"))
                })?;
                column.as_slice()
            }
            PartitionSource::Empty { .. } => {
                return Err(Error::UnknownColumn(format!("column index {idx}")));
            }
        };
        Ok(truncate_slice(slice, truncate))
    }

    /// Opened column files so far (on-disk sources; empty otherwise).
    pub fn opened_columns(&self) -> Vec<String> {
        match self {
            PartitionSource::Disk { partition, .. } => partition.opened_columns(),
            _ => Vec::new(),
        }
    }
}

fn truncate_slice(slice: ColumnSlice<'_>, n: usize) -> ColumnSlice<'_> {
    match slice {
        ColumnSlice::Bool(v) => ColumnSlice::Bool(&v[..n.min(v.len())]),
        ColumnSlice::Short(v) => ColumnSlice::Short(&v[..n.min(v.len())]),
        ColumnSlice::Int(v) => ColumnSlice::Int(&v[..n.min(v.len())]),
        ColumnSlice::Long(v) => ColumnSlice::Long(&v[..n.min(v.len())]),
        ColumnSlice::Real(v) => ColumnSlice::Real(&v[..n.min(v.len())]),
        ColumnSlice::Float(v) => ColumnSlice::Float(&v[..n.min(v.len())]),
        ColumnSlice::Symbol(v) => ColumnSlice::Symbol(&v[..n.min(v.len())]),
        ColumnSlice::Timestamp(v) => ColumnSlice::Timestamp(&v[..n.min(v.len())]),
        ColumnSlice::Numeric8 { coeff, scale } => ColumnSlice::Numeric8 {
            coeff: &coeff[..n.min(coeff.len())],
            scale,
        },
        ColumnSlice::Numeric16 { coeff, scale } => ColumnSlice::Numeric16 {
            coeff: &coeff[..n.min(coeff.len())],
            scale,
        },
        ColumnSlice::NumericVar { offsets, blob } => ColumnSlice::NumericVar {
            offsets: &offsets[..(n + 1).min(offsets.len())],
            blob,
        },
        ColumnSlice::TextVar {
            offsets,
            blob,
            dense,
        } => ColumnSlice::TextVar {
            offsets: &offsets[..(n + 1).min(offsets.len())],
            blob,
            dense: dense.map(|d| crate::types::TextVarDense {
                ids: &d.ids[..n.min(d.ids.len())],
                dict: d.dict,
                index: d.index,
                dict_bytes: d.dict_bytes,
            }),
        },
        ColumnSlice::Uuid(v) => ColumnSlice::Uuid(&v[..n.min(v.len())]),
    }
}

/// Engine backend: in-memory-only or on-disk (wrapping a Phase 1
/// [`Database`]). An engine never mixes the two.
pub(crate) enum Backend {
    /// In-memory tables plus their symbol dictionary.
    Mem {
        /// Shared symbol dictionary.
        symbols: Arc<MemSymbols>,
    },
    /// On-disk tables under a database root.
    Disk {
        /// The Phase 1 database.
        db: Database,
    },
}

impl Backend {
    pub(crate) fn is_disk(&self) -> bool {
        matches!(self, Backend::Disk { .. })
    }

    pub(crate) fn root(&self) -> Option<&Path> {
        match self {
            Backend::Disk { db } => Some(db.root()),
            Backend::Mem { .. } => None,
        }
    }
}

impl crate::Engine {
    pub(crate) fn lookup_table(&self, name: &str) -> Result<Arc<TableHandle>> {
        if let Some(shadow) = super::explicit_tx::shadow_table_lookup(name) {
            return Ok(shadow);
        }
        self.lookup_table_real(name)
    }

    /// Resolve the catalog handle, bypassing the calling session's
    /// explicit-transaction shadow (used by commit/rollback internals).
    pub(crate) fn lookup_table_real(&self, name: &str) -> Result<Arc<TableHandle>> {
        let key = name.to_ascii_lowercase();
        let catalog = match self.catalog().read() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        catalog
            .get(&key)
            .cloned()
            .ok_or_else(|| Error::TableNotFound(name.to_string()))
    }

    pub(crate) fn table_exists(&self, name: &str) -> bool {
        let key = name.to_ascii_lowercase();
        let catalog = match self.catalog().read() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        catalog.contains_key(&key)
    }

    /// Register a freshly built handle unless the name is taken.
    /// Returns `false` when the table already existed.
    pub(crate) fn register_table(&self, handle: Arc<TableHandle>) -> bool {
        let key = handle.name().to_ascii_lowercase();
        let mut catalog = match self.catalog().write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if catalog.contains_key(&key) {
            return false;
        }
        catalog.insert(key, handle);
        true
    }

    /// Prepare a same-name CREATE after a DROP whose physical
    /// removal was deferred (issue #240): retry the deferred trash
    /// sweep, and if a DROP marker for `name` is still pending,
    /// resolve it (detach leftovers, remove configs + marker) so the
    /// CREATE gets a fresh directory and never reuses the dropped
    /// generation's files. Fails (retryable) only when the pending
    /// DROP still cannot be detached — creating over the leftover
    /// files would resurrect the old generation's rows/config.
    pub(crate) fn resolve_pending_drop_for_create(&self, name: &str) -> Result<()> {
        if let Some(root) = self.root() {
            let root = root.to_path_buf();
            let _ = crate::database::sweep_drop_trash(&root);
            if crate::database::drop_marker_path(&root, name).exists()
                && !crate::database::resolve_pending_drop(&root, name)
            {
                return Err(Error::SchemaChanged(format!(
                    "pending DROP of table {name:?} is not resolved yet; retry CREATE"
                )));
            }
        }
        Ok(())
    }

    pub(crate) fn remove_table(&self, name: &str) -> Option<Arc<TableHandle>> {
        let key = name.to_ascii_lowercase();
        let removed = {
            let mut catalog = match self.catalog().write() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            catalog.remove(&key)
        };
        if let Some(h) = &removed {
            // A removed table is gone for new snapshot acquisitions
            // (review N2): in-flight statements racing DROP /
            // CREATE OR REPLACE see a retired handle and fail with
            // retryable SchemaChanged (40001) instead of a schema or
            // lookup error.
            h.mark_retired();
            #[cfg(feature = "server")]
            h.publish_invalidated_live();
        }
        // Secondary indexes die with their table (PostgreSQL
        // semantics): definitions, persisted files and caches go.
        // RENAME paths retarget definitions to the new name BEFORE
        // their handle swap reaches this function, so a rename never
        // trips this cleanup.
        if removed.is_some() {
            self.remove_indexes_for_table(name);
        }
        removed
    }

    /// Remove only the catalog *name mapping* for `name`, leaving the
    /// handle it pointed at untouched (not retired, not invalidated).
    ///
    /// This is for the materialized-view publish path: the staging
    /// table's `Arc` is promoted into the catalog under the logical
    /// view name by [`Self::swap_table_handle`] immediately before this
    /// call. The staging key must disappear so no racing statement can
    /// still resolve the rows under a junk name, but the very same
    /// `Arc` is now the live view — calling [`Self::remove_table`]
    /// here would `mark_retired()` it and make every subsequent read
    /// fail with `40001 schema changed (stale handle)` (round-2 R2-H1).
    /// Only handles that genuinely leave service are retired; a handle
    /// that merely changes name keeps serving.
    pub(crate) fn remove_table_name_only(&self, name: &str) -> Option<Arc<TableHandle>> {
        let key = name.to_ascii_lowercase();
        let mut catalog = match self.catalog().write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        catalog.remove(&key)
    }

    /// Atomically supersede the handle registered under `name`
    /// (ALTER/RENAME publish, design §4.3 step 5/§4.8): the old
    /// handle is retired first (new snapshot acquisitions on it
    /// fail `SchemaChanged`), then the new handle is inserted under
    /// the catalog write lock. Returns the retired handle.
    pub(crate) fn swap_table_handle(
        &self,
        name: &str,
        new_handle: Arc<TableHandle>,
    ) -> Option<Arc<TableHandle>> {
        self.swap_table_handle_inner(name, new_handle, None)
    }

    /// [`Self::swap_table_handle`] for callers that already hold the
    /// superseded handle's publish write guard (disk ALTER publish):
    /// retiring that exact handle must not re-acquire its non-reentrant
    /// gate. If the catalog entry is some other handle than the
    /// pre-gated one, fall back to the normal gated retirement.
    pub(crate) fn swap_table_handle_pregated(
        &self,
        name: &str,
        new_handle: Arc<TableHandle>,
        pre_gated: &Arc<TableHandle>,
    ) -> Option<Arc<TableHandle>> {
        self.swap_table_handle_inner(name, new_handle, Some(pre_gated))
    }

    fn swap_table_handle_inner(
        &self,
        name: &str,
        new_handle: Arc<TableHandle>,
        pre_gated: Option<&Arc<TableHandle>>,
    ) -> Option<Arc<TableHandle>> {
        let key = name.to_ascii_lowercase();
        let mut catalog = match self.catalog().write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        // The subscription cursor horizon carries over the swap: a
        // fresh handle's publish_seq is 0, which would make a LIVE
        // resubscribe replay the whole WAL (duplicates) or trip the
        // retention check. Seed from the retired handle; the apply
        // path then advances to the alter record's own seq.
        if let Some(old) = catalog.get(&key) {
            // Re-publishing the exact handle already registered is a
            // no-op (Raft restart / replicated publish fallback can
            // resolve the logical name back to the same Arc). Retiring
            // it here would poison the live handle for every reader.
            if Arc::ptr_eq(old, &new_handle) {
                return None;
            }
            new_handle.advance_publish_seq(old.publish_seq());
        }
        let old = catalog.insert(key, new_handle);
        if let Some(old) = &old {
            if pre_gated.is_some_and(|p| Arc::ptr_eq(p, old)) {
                old.mark_retired_gate_held();
            } else {
                old.mark_retired();
            }
            #[cfg(feature = "server")]
            old.publish_invalidated_live();
        }
        old
    }

    /// Build a handle over an existing in-memory table (ALTER mem
    /// transform / RENAME mem: the transformed/shared `MemTable`
    /// replaces the constructor's empty one). Disk backends fall
    /// back to the standard constructor (the mem table is unused).
    #[allow(dead_code)] // kept as the unkeyed convenience constructor
    pub(crate) fn make_table_handle_with_mem(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        table_id: u64,
        schema_version: u64,
        mem: Arc<MemTable>,
    ) -> Result<Arc<TableHandle>> {
        self.make_table_handle_with_mem_pk(
            name,
            schema,
            cluster_by,
            Vec::new(),
            table_id,
            schema_version,
            mem,
        )
    }

    /// [`Self::make_table_handle_with_mem`] with an explicit PRIMARY
    /// KEY (ALTER/RENAME publish of a keyed table preserves the key).
    pub(crate) fn make_table_handle_with_mem_pk(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        primary_key: Vec<String>,
        table_id: u64,
        schema_version: u64,
        mem: Arc<MemTable>,
    ) -> Result<Arc<TableHandle>> {
        self.make_table_handle_with_mem_pk_index(
            name,
            schema,
            cluster_by,
            primary_key,
            table_id,
            schema_version,
            mem,
            None,
        )
    }

    /// [`Self::make_table_handle_with_mem_pk`] with an explicit
    /// prebuilt PRIMARY KEY index (ALTER/RENAME publish transfers
    /// the predecessor handle's index so enforcement stays exact
    /// across the swap).
    pub(crate) fn make_table_handle_with_mem_pk_index(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        primary_key: Vec<String>,
        table_id: u64,
        schema_version: u64,
        mem: Arc<MemTable>,
        pk_index: Option<std::sync::Arc<super::keyed::PkIndex>>,
    ) -> Result<Arc<TableHandle>> {
        match self.backend() {
            Backend::Mem { .. } => {
                let mut schema = schema;
                crate::types::normalize_column_ids(&mut schema);
                let stats = Arc::clone(mem.stats());
                Ok(Arc::new(TableHandle {
                    name,
                    schema,
                    kind: TableKind::Mem(mem),
                    cluster_by,
                    primary_key,
                    pk_index: pk_index.unwrap_or_else(super::keyed::PkIndex::new),
                    schema_version,
                    table_id,
                    commit_lock: std::sync::Arc::new(parking_lot::ReentrantMutex::new(())),
                    delete_lock: parking_lot::ReentrantMutex::new(()),
                    retired: std::sync::atomic::AtomicBool::new(false),
                    layout_generation: std::sync::atomic::AtomicU64::new(0),
                    publish_gate: PublishGate::new(),
                    publish_seq: std::sync::atomic::AtomicU64::new(0),
                    #[cfg(feature = "server")]
                    subscription_hub: Arc::new(super::subscription::SubscriptionHub::new()),
                    constraints: ConstraintStore::default(),
                    stats,
                }))
            }
            Backend::Disk { .. } => self.make_table_handle_cluster_versioned_pk_index(
                name,
                schema,
                cluster_by,
                primary_key,
                table_id,
                schema_version,
                true,
                pk_index,
            ),
        }
    }

    #[allow(dead_code)] // kept as the unclustered convenience constructor
    pub(crate) fn make_table_handle(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
    ) -> Result<Arc<TableHandle>> {
        self.make_table_handle_cluster(name, schema, None)
    }

    pub(crate) fn make_table_handle_cluster(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
    ) -> Result<Arc<TableHandle>> {
        let table_id = crate::types::stable_table_id(&name);
        self.make_table_handle_cluster_versioned(name, schema, cluster_by, table_id, 1)
    }

    /// Like [`Self::make_table_handle_cluster`] with an explicit
    /// schema identity (discovery from a v2 `.schema` header,
    /// design §4.1). `table_id == 0` means unset (name-derived on
    /// disk, `0` in memory).
    pub(crate) fn make_table_handle_cluster_versioned(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        table_id: u64,
        schema_version: u64,
    ) -> Result<Arc<TableHandle>> {
        self.make_table_handle_cluster_versioned_pk(
            name,
            schema,
            cluster_by,
            Vec::new(),
            table_id,
            schema_version,
            true,
        )
    }

    /// [`Self::make_table_handle_cluster_versioned`] with an explicit
    /// PRIMARY KEY (CREATE/apply/discovery of a keyed table).
    pub(crate) fn make_table_handle_cluster_versioned_pk(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        primary_key: Vec<String>,
        table_id: u64,
        schema_version: u64,
        persist_cluster: bool,
    ) -> Result<Arc<TableHandle>> {
        self.make_table_handle_cluster_versioned_pk_index(
            name,
            schema,
            cluster_by,
            primary_key,
            table_id,
            schema_version,
            persist_cluster,
            None,
        )
    }

    /// [`Self::make_table_handle_cluster_versioned_pk`] with an
    /// explicit prebuilt PRIMARY KEY index (ALTER/RENAME publish).
    pub(crate) fn make_table_handle_cluster_versioned_pk_index(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        primary_key: Vec<String>,
        table_id: u64,
        schema_version: u64,
        persist_cluster: bool,
        pk_index: Option<std::sync::Arc<super::keyed::PkIndex>>,
    ) -> Result<Arc<TableHandle>> {
        self.make_table_handle_inner(
            name,
            schema,
            cluster_by,
            primary_key,
            table_id,
            schema_version,
            persist_cluster,
            pk_index,
        )
    }

    /// [`Self::make_table_handle_cluster`] with an explicit PRIMARY
    /// KEY (replicated CREATE apply).
    pub(crate) fn make_table_handle_cluster_pk(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        primary_key: Vec<String>,
    ) -> Result<Arc<TableHandle>> {
        let table_id = crate::types::stable_table_id(&name);
        self.make_table_handle_cluster_versioned_pk(
            name,
            schema,
            cluster_by,
            primary_key,
            table_id,
            1,
            true,
        )
    }

    /// Like [`Self::make_table_handle_cluster_versioned`] but does
    /// not persist the `<table>.cluster` file (disk): ALTER/RENAME
    /// publish owns that file with an atomic rewrite of its own, and
    /// a second non-atomic write here could tear it in a crash
    /// window after the flips (design §4.3 step 5).
    #[allow(dead_code)] // kept as the unkeyed convenience constructor
    pub(crate) fn make_table_handle_cluster_versioned_unpersisted(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        table_id: u64,
        schema_version: u64,
    ) -> Result<Arc<TableHandle>> {
        self.make_table_handle_cluster_versioned_pk(
            name,
            schema,
            cluster_by,
            Vec::new(),
            table_id,
            schema_version,
            false,
        )
    }

    /// [`Self::make_table_handle_cluster_versioned_unpersisted`]
    /// with an explicit PRIMARY KEY (ALTER/RENAME publish).
    pub(crate) fn make_table_handle_cluster_versioned_unpersisted_pk(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        primary_key: Vec<String>,
        table_id: u64,
        schema_version: u64,
    ) -> Result<Arc<TableHandle>> {
        self.make_table_handle_cluster_versioned_unpersisted_pk_index(
            name,
            schema,
            cluster_by,
            primary_key,
            table_id,
            schema_version,
            None,
        )
    }

    /// [`Self::make_table_handle_cluster_versioned_unpersisted_pk`]
    /// with an explicit prebuilt PRIMARY KEY index.
    pub(crate) fn make_table_handle_cluster_versioned_unpersisted_pk_index(
        &self,
        name: String,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        primary_key: Vec<String>,
        table_id: u64,
        schema_version: u64,
        pk_index: Option<std::sync::Arc<super::keyed::PkIndex>>,
    ) -> Result<Arc<TableHandle>> {
        self.make_table_handle_cluster_versioned_pk_index(
            name,
            schema,
            cluster_by,
            primary_key,
            table_id,
            schema_version,
            false,
            pk_index,
        )
    }

    fn make_table_handle_inner(
        &self,
        name: String,
        mut schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
        primary_key: Vec<String>,
        table_id: u64,
        schema_version: u64,
        persist_cluster: bool,
        pk_index: Option<std::sync::Arc<super::keyed::PkIndex>>,
    ) -> Result<Arc<TableHandle>> {
        crate::types::normalize_column_ids(&mut schema);
        let (kind, stats) = match self.backend() {
            Backend::Mem { .. } => {
                let mem = Arc::new(MemTable::new());
                let stats = Arc::clone(mem.stats());
                (TableKind::Mem(mem), stats)
            }
            Backend::Disk { db } => {
                let mut table = if persist_cluster {
                    db.create_table_with_options(&name, schema.clone(), cluster_by.clone())?
                } else {
                    let mut t = db.create_table(&name, schema.clone())?;
                    t.set_cluster_by(cluster_by.clone())?;
                    t
                };
                table.set_schema_header(table_id, schema_version);
                // Seed the visible watermark from physical lengths
                // (open runs after torn-append recovery, so physical
                // = published for every healthy partition). A damaged
                // partition is skipped with a warning — its error
                // re-surfaces on access via the lazy-load path, the
                // same contract as recovery/discovery skipping.
                let mut visible: HashMap<Date, usize> = HashMap::new();
                // Seed tombstone states in the same pass (§4.3):
                // pointers are validated exactly as recovery does
                // (§18 step 4). Unlike a damaged column file (warn +
                // resurface on access), a corrupt LIVE pointer
                // propagates: silently seeding "absent" would
                // resurrect acked deletions.
                let mut deleted: HashMap<Date, Option<Arc<DeletedState>>> = HashMap::new();
                let read_only = db.is_read_only();
                // Replacement handles (ALTER/RENAME: the unpersisted
                // callers) copy the old handle's counts, and until publish
                // the partitions do not match the new schema: scanning
                // them would only log false "damaged partition" warnings.
                let listed = if persist_cluster {
                    table.partitions()
                } else {
                    Ok(Vec::new())
                };
                match listed {
                    Ok(dates) => {
                        for date in dates {
                            match table.partition(date) {
                                Ok(partition) => {
                                    let physical = partition.physical_min_row_count();
                                    visible.insert(date, physical);
                                    // F7 deferral twin: recovery may have
                                    // deferred this pointer to WAL replay
                                    // (snapshot_end past physical rows
                                    // after a crash mid-DROP). Don't
                                    // re-raise it here — skipping the seed
                                    // leaves the lazy load to fence loudly
                                    // on access if replay never resolves it.
                                    // §5.2 step 4: a read-only handle
                                    // seeds the certified manifest
                                    // overlay, never the on-disk pointer.
                                    let view = if read_only {
                                        // #459: strict-manifest payload
                                        // damage is a load error (the
                                        // Err arm below propagates it,
                                        // refusing this table's seeding
                                        // instead of trusting on-disk
                                        // pointers).
                                        crate::manifest_recovery::read_only_manifest_view(
                                            partition.path(),
                                            partition.storage_dir(),
                                            partition.schema(),
                                        )
                                    } else {
                                        Ok(None)
                                    };
                                    let load_result = match view {
                                        Ok(Some(v)) => Ok(v.deleted.clone()),
                                        Ok(None) => crate::partition::load_deleted_state(
                                            partition.path(),
                                            physical as u64,
                                        ),
                                        Err(e) => Err(e),
                                    };
                                    match load_result {
                                        Ok(state) => {
                                            deleted.insert(date, state);
                                        }
                                        Err(e)
                                            if crate::partition::deleted_pointer_deferred(
                                                partition.path(),
                                                physical as u64,
                                            ) =>
                                        {
                                            eprintln!(
                                                "warning: deferring tombstone validation for \
                                                 partition {date} of table {name:?} to WAL \
                                                 replay: {e}"
                                            );
                                        }
                                        Err(e) => return Err(e),
                                    }
                                }
                                Err(e) => {
                                    eprintln!(
                                        "warning: skipping damaged partition {date} of \
                                         table {name:?} when loading visible rows: {e}"
                                    );
                                }
                            }
                        }
                    }
                    Err(e) => {
                        eprintln!(
                            "warning: could not list partitions of table {name:?} when \
                             loading visible rows: {e}"
                        );
                    }
                }
                table.delegate_bg_seal();
                let tier_registry = table.tier_registry().cloned();
                let damaged_registry = table.damaged_registry().cloned();
                let writers_state = table.writers_state();
                let disk = Arc::new(DiskTable {
                    tiers: tier_registry.clone(),
                    table: std::sync::Mutex::new(table),
                    cache: std::sync::Mutex::new(PartitionCacheState::default()),
                    capacity: self.options.partition_cache_capacity,
                    visible: std::sync::Mutex::new(visible),
                    deleted: std::sync::Mutex::new(deleted),
                    updated: std::sync::Mutex::new(HashMap::new()),
                    read_only,
                    damaged: damaged_registry,
                });
                // R1: a MOVE's short finalization fence flushes this
                // handle's cached writer via `Table::drop_writer_for_date`
                // (userspace buffers only, no source fsync); the legacy
                // sync hook then finds no writer for the date.
                if let Some(reg) = tier_registry {
                    reg.register_move_buffer_hook(Arc::new(DiskMoveBufferHook {
                        writers: std::sync::Arc::downgrade(&writers_state),
                    }));
                }
                (TableKind::Disk(disk), Arc::new(TableStats::default()))
            }
        };
        let handle = Arc::new(TableHandle {
            name,
            schema,
            kind,
            cluster_by,
            primary_key,
            pk_index: pk_index.unwrap_or_else(super::keyed::PkIndex::new),
            schema_version,
            table_id,
            commit_lock: std::sync::Arc::new(parking_lot::ReentrantMutex::new(())),
            delete_lock: parking_lot::ReentrantMutex::new(()),
            retired: std::sync::atomic::AtomicBool::new(false),
            layout_generation: std::sync::atomic::AtomicU64::new(0),
            publish_gate: PublishGate::new(),
            publish_seq: std::sync::atomic::AtomicU64::new(0),
            #[cfg(feature = "server")]
            subscription_hub: Arc::new(super::subscription::SubscriptionHub::new()),
            constraints: ConstraintStore::default(),
            stats,
        });
        // Let standalone (Table-target) vacuum publishes adjust this
        // handle's visible watermark (see `bg_seal::register_handle`).
        crate::bg_seal::register_handle(&handle);
        Ok(handle)
    }

    /// Symbol dictionary snapshot for one query.
    pub(crate) fn symbol_snapshot(&self) -> Arc<SymSnapshot> {
        match self.backend() {
            Backend::Mem { symbols } => symbols.snapshot(),
            Backend::Disk { db } => {
                let (shared, len) = db.symbol_snapshot_parts();
                Arc::new(SymSnapshot::from_shared(shared, len))
            }
        }
    }

    /// O(1) snapshot ingredients for one query: the shared append-only
    /// arena plus the current length watermark.
    pub(crate) fn symbol_snapshot_parts(
        &self,
    ) -> (std::sync::Arc<crate::symbol::SharedSymbols>, usize) {
        match self.backend() {
            Backend::Mem { symbols } => symbols.parts(),
            Backend::Disk { db } => db.symbol_snapshot_parts(),
        }
    }

    /// Snapshot plus a detached overlay carrying the `extra` strings
    /// that do not yet resolve in the live dictionary. The overlay is
    /// node-local and never interned into the live dictionary, so a
    /// replicated leader can resolve execution-time strings (staged
    /// explicit-transaction rows, staged RETURNING captures) without
    /// assigning them live dictionary ids ahead of their log position
    /// — followers intern in log order at apply, and any leader-side
    /// early interning would make the two dictionaries diverge (the
    /// COMPRESS layout-CRC fail-stop). Strings already in the live
    /// dictionary keep their database ids; overlay-only strings get
    /// tagged detached ids (`ARENA_TAG | overlay_index` in a dual
    /// snapshot), meaningful only inside the returned snapshot
    /// (or a statement overlay extended append-only from it).
    pub(crate) fn symbol_snapshot_with_overlay(
        &self,
        extra: &[String],
    ) -> std::sync::Arc<SymSnapshot> {
        let (shared, len) = self.symbol_snapshot_parts();
        let mut overlay_strings: Vec<String> = Vec::new();
        let mut seen: std::collections::HashSet<&str> = std::collections::HashSet::new();
        for s in extra {
            if shared.resolve_within(s, len).is_none() && seen.insert(s.as_str()) {
                overlay_strings.push(s.clone());
            }
        }
        if overlay_strings.is_empty() {
            return std::sync::Arc::new(SymSnapshot::from_shared(shared, len));
        }
        let overlay =
            std::sync::Arc::new(crate::symbol::SharedSymbols::from_list(&overlay_strings));
        std::sync::Arc::new(SymSnapshot::dual_merged(shared, len, overlay))
    }

    pub(crate) fn mem_symbols(&self) -> Option<Arc<MemSymbols>> {
        match self.backend() {
            Backend::Mem { symbols } => Some(Arc::clone(symbols)),
            Backend::Disk { .. } => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Engine;
    use std::io::Write as _;

    /// `build_disk_columns` must keep variable-tier decimals exact for both
    /// unconstrained NUMERIC and precision > 38. Forcing these through
    /// `to_fixed_coeff` either errors ("numeric field overflow") or silently
    /// truncates digits — both are data loss on the `append_rows` path.
    #[test]
    fn build_disk_columns_preserves_variable_numeric() {
        let wide = "1234567890123456789012345678901234567890.01";
        let mut wide_typmod = ColumnDef::new("w", ColumnType::Numeric).expect("w");
        wide_typmod.typmod = crate::types::encode_numeric_typmod(100, 2);
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
            ColumnDef::new("v", ColumnType::Numeric).expect("v"),
            wide_typmod,
        ];
        let rows = vec![
            vec![Value::Timestamp(1), Value::Text(wide.into()), Value::Null],
            vec![Value::Timestamp(2), Value::Null, Value::Text(wide.into())],
        ];
        let cols = build_disk_columns(&schema, &rows).expect("var columns");
        let ColumnData::NumericVar(v) = &cols[1] else {
            panic!(
                "unconstrained NUMERIC must build NumericVar, got {:?}",
                cols[1]
            );
        };
        assert_eq!(
            v[0].as_ref().map(ToString::to_string).as_deref(),
            Some(wide),
            "unconstrained var value lost digits"
        );
        assert!(v[1].is_none());
        let ColumnData::NumericVar(w) = &cols[2] else {
            panic!("p>38 NUMERIC must build NumericVar, got {:?}", cols[2]);
        };
        assert!(w[0].is_none());
        assert_eq!(
            w[1].as_ref().map(ToString::to_string).as_deref(),
            Some(wide),
            "p>38 var value lost digits"
        );
    }

    /// Merged (database + overlay) snapshot semantics: database
    /// strings keep database ids, overlay-only strings resolve above
    /// the watermark, and both directions round-trip.
    #[test]
    fn merged_snapshot_id_spaces() {
        let base = SymSnapshot::from_list(vec!["a".to_string(), "b".to_string()]);
        let overlay = std::sync::Arc::new(crate::symbol::SharedSymbols::from_list(&[
            "x".to_string(),
            "a".to_string(),
        ]));
        let merged = SymSnapshot::merged(base.shared_arena(), base.len(), overlay);
        assert!(merged.has_overlay());
        assert!(!base.has_overlay());
        assert_eq!(merged.base_len(), 2);
        assert_eq!(merged.len(), 4);
        assert_eq!(merged.resolve("a"), Some(0), "database string keeps its id");
        assert_eq!(merged.resolve("b"), Some(1));
        assert_eq!(
            merged.resolve("x"),
            Some(2),
            "overlay-only string above watermark"
        );
        assert_eq!(merged.resolve("missing"), None);
        assert_eq!(merged.get_str(0), Some("a"));
        assert_eq!(merged.get_str(1), Some("b"));
        assert_eq!(merged.get_str(2), Some("x"));
        assert_eq!(
            merged.get_str(3),
            Some("a"),
            "overlay slot 1 (shadowed by db id 0)"
        );
        assert_eq!(merged.get_str(4), None);
        assert_eq!(merged.list(), vec!["a", "b", "x", "a"]);
        assert!(!merged.is_empty());
        assert!(SymSnapshot::from_list(vec![]).is_empty());
    }

    /// `resolves_id` (O(1) tag decode) must agree with
    /// `get_str(..).is_some()` on every snapshot kind and id class
    /// (live, merged-overlay, dual untagged, dual tagged, boundary,
    /// out-of-range, NULL sentinel).
    #[test]
    fn resolves_id_matches_get_str_everywhere() {
        let base = SymSnapshot::from_list(vec!["a".to_string(), "b".to_string(), "c".to_string()]);
        let overlay = std::sync::Arc::new(crate::symbol::SharedSymbols::from_list(&[
            "x".to_string(),
            "y".to_string(),
        ]));
        let snaps = [
            SymSnapshot::from_list(vec!["a".to_string(), "b".to_string(), "c".to_string()]),
            SymSnapshot::merged(
                base.shared_arena(),
                base.len(),
                std::sync::Arc::clone(&overlay),
            ),
            SymSnapshot::dual_merged(base.shared_arena(), base.len(), overlay),
        ];
        let tag = ARENA_TAG;
        let mut ids: Vec<u32> = (0..8).collect();
        ids.extend([tag, tag + 1, tag + 2, u32::MAX, 1_000_000]);
        for snap in &snaps {
            for id in &ids {
                assert_eq!(
                    snap.resolves_id(*id),
                    snap.get_str(*id).is_some(),
                    "dual={} id={id}",
                    snap.is_dual()
                );
            }
        }
        assert!(snaps[2].resolves_id(tag));
        assert!(snaps[2].resolves_id(tag + 1));
        assert!(!snaps[2].resolves_id(tag + 2));
        assert!(!snaps[2].resolves_id(3), "untagged at live watermark");
        assert!(snaps[1].resolves_id(4), "merged overlay slot");
        assert!(!snaps[0].resolves_id(u32::MAX));
    }

    /// `dual_merged` with an empty overlay is the plain
    /// live snapshot (no tagged ids can exist), while a non-empty
    /// overlay keeps the dual view.
    #[test]
    fn dual_merged_empty_overlay_is_plain() {
        let base = SymSnapshot::from_list(vec!["a".to_string()]);
        let empty = SymSnapshot::dual_merged(
            base.shared_arena(),
            base.len(),
            std::sync::Arc::new(crate::symbol::SharedSymbols::new()),
        );
        assert!(!empty.is_dual());
        assert!(!empty.has_overlay());
        assert_eq!(empty.len(), 1);
        assert_eq!(empty.resolve("a"), Some(0));
        assert_eq!(empty.resolve("nope"), None);
        assert_eq!(empty.get_str(ARENA_TAG), None);
        let overlay =
            std::sync::Arc::new(crate::symbol::SharedSymbols::from_list(&["x".to_string()]));
        let dual = SymSnapshot::dual_merged(base.shared_arena(), base.len(), overlay);
        assert!(dual.is_dual());
        assert!(dual.has_overlay());
        assert_eq!(dual.resolve("x"), Some(ARENA_TAG));
        assert_eq!(dual.get_str(ARENA_TAG), Some("x"));
        assert_eq!(dual.get_str(0), Some("a"));
    }

    /// `list_dates_with_rows` leaves out the empty epoch partition
    /// while `list_dates` keeps it (zero-row durability), on both
    /// backends.
    #[test]
    fn list_dates_with_rows_excludes_empty_epoch() {
        let dir = tempfile::tempdir().expect("tempdir");
        for engine in [Engine::in_memory(), Engine::open(dir.path()).expect("open")] {
            engine
                .execute("CREATE TABLE m (ts TIMESTAMP, n LONG)")
                .expect("create");
            engine
                .execute(
                    "INSERT INTO m VALUES ('2026-12-11 10:00:00', 1), \
                                          ('2026-12-12 10:00:00', 2)",
                )
                .expect("insert");
            let handle = engine.lookup_table("m").expect("lookup");
            assert_eq!(handle.list_dates().expect("dates").len(), 3);
            assert_eq!(
                handle.list_dates_with_rows().expect("dates with rows"),
                vec![
                    Date::new(2026, 12, 11).expect("date"),
                    Date::new(2026, 12, 12).expect("date")
                ]
            );
        }
    }

    /// Filtering a non-decreasing ts column keeps it sorted, so a mem
    /// DELETE must preserve the `sorted` attribute while dropping the
    /// positional caches (design §16). A query after the DELETE must
    /// see the rebuilt cache rather than stale row positions.
    #[test]
    fn mem_delete_applies_a_commit_with_a_lower_txid() {
        let engine = Engine::in_memory();
        engine
            .execute("CREATE TABLE m (ts TIMESTAMP, n LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO m VALUES ('2026-12-11 10:00:00', 1), \
                 ('2026-12-11 10:00:01', 2), ('2026-12-11 10:00:02', 3)",
            )
            .expect("insert");
        let handle = engine.lookup_table("m").expect("lookup");
        let date = Date::new(2026, 12, 11).expect("date");
        let mem = handle.mem_table_arc().expect("mem table");
        let delete_first = |txid: u64, rows: usize| {
            mem.publish_delete(
                handle.schema(),
                None,
                txid,
                &[(date, rows, vec![1])],
                || Ok(()),
            )
            .expect("publish")
        };
        assert!(delete_first(900, 3));
        // From a later process, whose ids happen to start lower.
        assert!(delete_first(5, 2));
        assert!(!delete_first(5, 1), "the same commit applies once");
        assert_eq!(handle.row_count_for_date(date).expect("count"), 1);
    }

    #[test]
    fn mem_delete_preserves_sorted_and_rebuilds_cache() {
        let engine = Engine::in_memory();
        engine
            .execute("CREATE TABLE m (ts TIMESTAMP, sym SYMBOL, n LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO m VALUES \
                 ('2026-12-11 10:00:00', 'A', 1), \
                 ('2026-12-11 10:00:01', 'A', 2), \
                 ('2026-12-11 10:00:02', 'B', 3)",
            )
            .expect("insert");
        let handle = engine.lookup_table("m").expect("lookup");
        let date = Date::new(2026, 12, 11).expect("date");
        assert!(handle.mem_sorted_flag(date));
        // Build the grouped cache before the DELETE.
        engine
            .execute("SELECT sym, count(*) FROM m GROUP BY sym")
            .expect("group query");
        engine.execute("DELETE FROM m WHERE n = 2").expect("delete");
        assert!(
            handle.mem_sorted_flag(date),
            "DELETE must keep the sorted attribute (design §16)"
        );
        assert_eq!(handle.row_count_for_date(date).expect("count"), 2);
        match engine
            .execute("SELECT count(*) FROM m WHERE sym = 'A'")
            .expect("query")
        {
            crate::QueryResult::Rows(rs) => {
                assert_eq!(rs.rows()[0][0], Value::Long(1));
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    /// Phase 7f F, updated for the visible-watermark design (§2.3):
    /// `row_count_for_date` returns the PUBLISHED count (the map is
    /// authoritative once loaded — live corruption introduced after
    /// open does not change what readers may see), while
    /// `physical_row_count_for_date` — the value positional apply
    /// uses as `start_row`/`current` — must still propagate disk
    /// errors instead of masking them as 0, where a silent 0 against
    /// a corrupt partition would corrupt replication positions.
    /// Absent partitions still report `Ok(0)` from both.
    #[test]
    fn row_count_for_date_visible_physical_propagates_corruption() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let date = Date::new(2026, 12, 11).expect("date");
        let absent = Date::new(2026, 12, 12).expect("date");
        {
            let engine = Engine::open(&root).expect("open");
            engine
                .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
                .expect("create");
            engine
                .execute(
                    "INSERT INTO trades VALUES \
                     ('2026-12-11 10:00:00', 1), ('2026-12-11 10:00:01', 2)",
                )
                .expect("insert");
            let handle = engine.lookup_table("trades").expect("lookup");
            assert_eq!(handle.row_count_for_date(date).expect("count ok"), 2);
            assert_eq!(
                handle
                    .physical_row_count_for_date(date)
                    .expect("physical ok"),
                2
            );
            assert_eq!(
                handle.row_count_for_date(absent).expect("absent ok"),
                0,
                "absent partition must still report 0 visible"
            );
            assert_eq!(
                handle
                    .physical_row_count_for_date(absent)
                    .expect("absent physical ok"),
                0,
                "absent partition must still report 0 physical"
            );
        }
        let engine = Engine::open(&root).expect("reopen");
        let handle = engine.lookup_table("trades").expect("lookup");
        // Corrupt AFTER reopen: open-time torn-append recovery would
        // (correctly) truncate the stray byte on the next open, so the
        // corruption must be introduced live. The visible watermark
        // (loaded at open) is authoritative and unchanged; the
        // physical count surfaces the damage.
        let counted = {
            let col = root.join(date.to_string()).join("trades").join("ts");
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&col)
                .unwrap_or_else(|e| panic!("open {}: {e}", col.display()));
            f.write_all(&[0u8]).expect("append stray byte");
            drop(f);
            handle.physical_row_count_for_date(date)
        };
        assert!(
            matches!(counted, Err(Error::CorruptColumnFile(_))),
            "corrupt physical count must propagate, got {counted:?}"
        );
        assert_eq!(
            handle.row_count_for_date(date).expect("visible ok"),
            2,
            "visible watermark is authoritative once loaded"
        );
        // Absent partitions are unaffected by the corruption.
        assert_eq!(handle.row_count_for_date(absent).expect("absent ok"), 0);
    }

    /// The writer-cached physical count (the fast path positional
    /// replication reserves/applies against) must agree with the
    /// files after every INSERT, must not go stale across a
    /// rollback truncate (which drops the writer), and must
    /// reseed correctly on the next append.
    #[test]
    fn physical_row_count_tracks_inserts_truncate_and_reseed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Engine::open(dir.path()).expect("open");
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
            .expect("create");
        let handle = engine.lookup_table("trades").expect("lookup");
        let date = Date::new(2026, 12, 11).expect("date");
        engine
            .execute(
                "INSERT INTO trades VALUES \
                 ('2026-12-11 10:00:00', 1), ('2026-12-11 10:00:01', 2)",
            )
            .expect("insert 2");
        assert_eq!(
            handle.physical_row_count_for_date(date).expect("physical"),
            2
        );
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:02', 3)")
            .expect("insert 1 more");
        assert_eq!(
            handle.physical_row_count_for_date(date).expect("physical"),
            3,
            "cached writer count must bump per append"
        );
        // Rollback-style truncate: writer dropped, count must
        // reflect the truncated files, not the stale cache. This
        // manual cut to 1 goes below the published count (3), which
        // #414 reserves for boot heals — production live rollbacks
        // cut to the pre-append watermark — so it uses the boot
        // variant explicitly.
        assert_eq!(
            handle
                .truncate_partition_date_at_boot(date, 1)
                .expect("truncate"),
            1
        );
        assert_eq!(
            handle.physical_row_count_for_date(date).expect("physical"),
            1,
            "truncate must not leave a stale cached count"
        );
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:03', 4)")
            .expect("insert after truncate");
        assert_eq!(
            handle.physical_row_count_for_date(date).expect("physical"),
            2,
            "reopened writer reseeds from the truncated files"
        );
        assert_eq!(handle.row_count_for_date(date).expect("visible"), 2);
    }

    /// #414 invariant: a LIVE cut below the published watermark
    /// `W` is refused with an error (readers pin mmaps up to `W`;
    /// a panic here would unwind through rollback cleanup, see
    /// `check_live_cut_above_published`); the boot variant is the
    /// only sanctioned below-`W` cut. N=1 partition, published 3
    /// rows: cut to W=3 succeeds, live cut to 1 returns Err and
    /// leaves rows intact, boot cut to 1 succeeds.
    #[test]
    fn live_cut_below_published_watermark_refused_414() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Engine::open(dir.path()).expect("open");
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
            .expect("create");
        let handle = engine.lookup_table("trades").expect("lookup");
        let date = Date::new(2026, 12, 11).expect("date");
        engine
            .execute(
                "INSERT INTO trades VALUES \
                 ('2026-12-11 10:00:00', 1), ('2026-12-11 10:00:01', 2), \
                 ('2026-12-11 10:00:02', 3)",
            )
            .expect("insert 3 published");
        assert_eq!(handle.row_count_for_date(date).expect("visible W"), 3);
        // Live rollback shape first: cut to W itself is allowed
        // (no-op at the watermark) — proves the refusal is about
        // going BELOW W, not about cutting at all.
        assert_eq!(
            handle.truncate_partition_date(date, 3).expect("cut to W"),
            3
        );
        // Live cut below W: returned error, nothing cut, no panic.
        let err = handle
            .truncate_partition_date(date, 1)
            .expect_err("live cut below W must be refused (#414)");
        let text = err.to_string();
        assert!(
            text.contains("#414: live cut to 1 rows goes below the published"),
            "refusal must name the invariant, got: {text}"
        );
        assert_eq!(
            handle.row_count_for_date(date).expect("visible intact"),
            3,
            "refused live cut leaves published rows intact"
        );
        // Boot variant is the sanctioned below-W cut.
        assert_eq!(
            handle
                .truncate_partition_date_at_boot(date, 1)
                .expect("boot cut below W"),
            1
        );
    }

    /// #464/#458: a merely CACHED query template must not force
    /// the COW copy on rollback cuts. Warming the template with
    /// SELECTs pins its cells; the truncate dispatch invalidates
    /// the template under the write gate BEFORE the cut decides,
    /// so with no live snapshot the cut is in-place (inode kept).
    /// A snapshot still held across the cut keeps its cells (and
    /// pins) alive, so that cut COWs and the snapshot keeps its
    /// 520 rows. N=1 partition each phase.
    #[test]
    fn cut420_template_invalidation_restores_in_place() {
        use std::os::unix::fs::MetadataExt as _;
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Engine::open(dir.path()).expect("open");
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
            .expect("create");
        let handle = engine.lookup_table("trades").expect("lookup");
        let date = Date::new(2026, 12, 11).expect("date");
        let base_ts = 1_767_225_600_000_000_000i64;
        let append_rows = |from: i64, count: i64| {
            handle
                .append_columns_data(
                    date,
                    vec![
                        crate::types::ColumnData::Timestamp(
                            (0..count).map(|i| base_ts + from + i).collect(),
                        ),
                        crate::types::ColumnData::Long((0..count).map(|i| from + i).collect()),
                    ],
                    None,
                )
                .expect("append")
        };
        assert_eq!(append_rows(0, 520), 520);
        handle.publish_visible(date, 520);
        let storage = crate::partition::resolve_storage_dir(
            &dir.path().join(date.to_string()).join("trades"),
        );
        let ts_path = storage.join("ts");
        let ino = |p: &std::path::Path| std::fs::metadata(p).expect("meta").ino();
        // Warm the cached template (pins every column cell).
        for _ in 0..3 {
            engine
                .execute("SELECT count(*), sum(n) FROM trades")
                .expect("warm query");
        }
        let ino_warm = ino(&ts_path);
        // Rollback cut (txid-exempt, the A4 shape): cached template
        // dropped pre-decision -> in-place, inode preserved.
        assert_eq!(
            handle
                .truncate_partition_date_for_txid(date, 512, Some(1))
                .expect("rollback cut"),
            512
        );
        assert_eq!(
            ino(&ts_path),
            ino_warm,
            "cached-template pins must not force COW after pre-cut invalidation (#464)"
        );
        assert_eq!(std::fs::metadata(&ts_path).expect("meta").len(), 4096);
        // Regrow + warm again, then hold a live snapshot across the
        // next rollback: its cells keep pins alive -> COW, snapshot
        // still sees its 520 rows intact.
        assert_eq!(append_rows(512, 8), 8);
        handle.publish_visible(date, 520);
        engine
            .execute("SELECT count(*), sum(n) FROM trades")
            .expect("warm query B");
        let snap = handle.disk_snapshot(date).expect("live snapshot");
        assert_eq!(
            snap.partition.timestamp_column("ts").expect("ts").len(),
            520
        );
        let ino_before_b = ino(&ts_path);
        assert_eq!(
            handle
                .truncate_partition_date_for_txid(date, 512, Some(2))
                .expect("rollback cut B"),
            512
        );
        assert_ne!(
            ino(&ts_path),
            ino_before_b,
            "a truly live snapshot must still force COW"
        );
        let pinned = snap.partition.timestamp_column("ts").expect("ts after cut");
        assert_eq!(pinned.len(), 520, "live snapshot keeps its rows");
        assert_eq!(pinned[519], base_ts + 519);
        println!("cut420_template_invalidation_restores_in_place N=1 inplace_after_warm=True cow_with_live_reader=True");
    }

    /// Public write-path audit (A1 continuation): every catalog write
    /// path must leave readers seeing correct data.
    /// `append_rows` publishes its single partition immediately;
    /// `append_columns_data` deliberately does NOT publish (its
    /// caller — standalone statement append or record apply —
    /// publishes the whole statement/record; it is crate-private
    /// because external callers have no publish counterpart), so
    /// its rows are invisible until the publish lands.
    #[test]
    fn append_rows_publishes_append_columns_data_does_not() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Engine::open(dir.path()).expect("open");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
            .expect("create");
        let handle = engine.lookup_table("t").expect("lookup");
        let date = Date::new(2026, 12, 11).expect("date");
        // ns for 2026-12-11 10:00:00 / 10:00:01 via a probe insert.
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 0)")
            .expect("probe");
        let base_ns = {
            let handle2 = engine.lookup_table("t").expect("lookup");
            let snap = handle2.disk_snapshot(date).expect("snapshot");
            let col = snap.partition.timestamp_column("ts").expect("ts col");
            col[0]
        };

        // append_rows: visible immediately after return.
        let rows = vec![
            vec![Value::Timestamp(base_ns + 1_000_000_000), Value::Long(1)],
            vec![Value::Timestamp(base_ns + 2_000_000_000), Value::Long(2)],
        ];
        assert_eq!(
            handle.append_rows(date, &rows, None).expect("append_rows"),
            2
        );
        assert_eq!(handle.row_count_for_date(date).expect("visible"), 3);
        assert_eq!(
            handle.disk_snapshot(date).expect("snapshot").row_count,
            3,
            "readers must see append_rows rows at once"
        );

        // append_columns_data: physical only until publish.
        let appended = handle
            .append_columns_data(
                date,
                vec![
                    ColumnData::Timestamp(vec![base_ns + 3_000_000_000]),
                    ColumnData::Long(vec![3]),
                ],
                None,
            )
            .expect("append_columns_data");
        assert_eq!(appended, 1);
        assert_eq!(
            handle.physical_row_count_for_date(date).expect("physical"),
            4
        );
        assert_eq!(
            handle.row_count_for_date(date).expect("visible"),
            3,
            "unpublished append must stay invisible"
        );
        handle.publish_visible(date, 4);
        assert_eq!(handle.row_count_for_date(date).expect("visible"), 4);
        assert_eq!(handle.disk_snapshot(date).expect("snapshot").row_count, 4);
    }

    /// `append_columns_data_borrowed` (replication apply's no-clone
    /// path) keeps the owned variant's contract on both backends:
    /// disk rows land physically but stay invisible until publish,
    /// mem rows are visible at once with symbols interned through
    /// the caller's store, the source batch is untouched, and
    /// empty / wrong-shape batches are refused without writing.
    #[test]
    fn append_columns_data_borrowed_disk_and_mem() {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = Engine::open(dir.path()).expect("open");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
            .expect("create");
        let handle = engine.lookup_table("t").expect("lookup");
        let date = Date::new(2026, 12, 11).expect("date");
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 0)")
            .expect("probe");
        let base_ns = {
            let snap = handle.disk_snapshot(date).expect("snapshot");
            snap.partition.timestamp_column("ts").expect("ts col")[0]
        };

        // Disk branch: physical now, visible after publish.
        let cols = vec![
            ColumnData::Timestamp(vec![base_ns + 1_000_000_000, base_ns + 2_000_000_000]),
            ColumnData::Long(vec![9, 10]),
        ];
        assert_eq!(
            handle
                .append_columns_data_borrowed(date, &cols, None)
                .expect("borrowed disk append"),
            2
        );
        assert!(
            matches!(cols[1], ColumnData::Long(ref v) if v.as_slice() == [9, 10]),
            "source untouched"
        );
        assert_eq!(
            handle.physical_row_count_for_date(date).expect("physical"),
            3
        );
        assert_eq!(
            handle.row_count_for_date(date).expect("visible"),
            1,
            "borrowed disk append must not publish early"
        );
        handle.publish_visible(date, 3);
        assert_eq!(handle.row_count_for_date(date).expect("visible"), 3);
        // Refusals write nothing.
        assert!(
            handle
                .append_columns_data_borrowed(date, &[], None)
                .is_err(),
            "empty batch refused"
        );
        assert!(
            handle
                .append_columns_data_borrowed(date, &[ColumnData::Long(vec![1])], None)
                .is_err(),
            "wrong column count refused"
        );
        assert_eq!(
            handle.physical_row_count_for_date(date).expect("physical"),
            3,
            "refused borrowed appends wrote nothing"
        );

        // Mem branch: visible immediately, symbols interned in the
        // caller's store in first-seen order.
        let engine = Engine::in_memory();
        engine
            .execute("CREATE TABLE m (ts TIMESTAMP, sym SYMBOL, n LONG)")
            .expect("create mem");
        engine
            .execute("INSERT INTO m VALUES ('2026-12-11 10:00:00', 'ZZ', 0)")
            .expect("mem probe");
        let mhandle = engine.lookup_table("m").expect("lookup mem");
        let symbols = MemSymbols::new();
        let mcols = vec![
            ColumnData::Timestamp(vec![base_ns + 1_000_000_000, base_ns + 2_000_000_000]),
            ColumnData::SymbolStr(vec![Some("MSFT".to_string()), Some("AAPL".to_string())]),
            ColumnData::Long(vec![1, 2]),
        ];
        assert_eq!(
            mhandle
                .append_columns_data_borrowed(date, &mcols, Some(&symbols))
                .expect("borrowed mem append"),
            2
        );
        assert_eq!(
            mhandle.row_count_for_date(date).expect("mem visible"),
            3,
            "mem appends are visible immediately (probe + 2)"
        );
        assert_eq!(symbols.resolve("MSFT"), Some(0));
        assert_eq!(symbols.resolve("AAPL"), Some(1));
        assert!(
            matches!(mcols[1], ColumnData::SymbolStr(_)),
            "mem borrowed append leaves the source batch as strings"
        );
        // Mem branch without a symbol store is an error, not a panic.
        assert!(mhandle
            .append_columns_data_borrowed(date, &mcols, None)
            .is_err());
        assert_eq!(mhandle.row_count_for_date(date).expect("mem visible"), 3);
    }

    /// The publish gate is writer-preferring: once a publisher is
    /// queued, NEW readers must block behind it instead of barging
    /// (std `RwLock` on Windows is an SRWLOCK, where staggered
    /// readers can starve a waiting writer indefinitely — the raft
    /// visibility test measured exactly that stall downstream as
    /// apply replies timing out). Concurrent readers still share
    /// when no writer waits.
    #[test]
    fn publish_gate_writer_preference_blocks_new_readers() {
        use std::sync::mpsc;
        use std::time::{Duration, Instant};

        let gate = Arc::new(PublishGate::new());
        // Shared acquisition: a second reader joins freely.
        {
            let _r1 = gate.read();
            let _r2 = gate.read();
        }

        // Hold one read; queue a writer behind it.
        let first = gate.read();
        let (tx_w, rx_w) = mpsc::channel::<&str>();
        let gate_w = Arc::clone(&gate);
        let writer = std::thread::spawn(move || {
            let _g = gate_w.write();
            tx_w.send("writer").expect("report writer");
            std::thread::sleep(Duration::from_millis(50));
        });
        // Deterministic rendezvous: wait until the writer is queued.
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if gate.lock_state().writers_waiting == 1 {
                break;
            }
            assert!(Instant::now() < deadline, "writer never queued");
            std::thread::sleep(Duration::from_millis(1));
        }

        // A new reader must NOT barge ahead of the queued writer.
        let (tx_r, rx_r) = mpsc::channel::<&str>();
        let gate_r = Arc::clone(&gate);
        let reader = std::thread::spawn(move || {
            let _g = gate_r.read();
            tx_r.send("reader").expect("report reader");
        });
        assert!(
            rx_r.recv_timeout(Duration::from_millis(200)).is_err(),
            "new reader barged ahead of a queued writer"
        );

        // Draining the current reader lets the writer in FIRST.
        drop(first);
        assert_eq!(
            rx_w.recv_timeout(Duration::from_secs(5)),
            Ok("writer"),
            "queued writer must acquire before any new reader"
        );
        assert_eq!(rx_r.recv_timeout(Duration::from_secs(5)), Ok("reader"));
        writer.join().expect("writer thread");
        reader.join().expect("reader thread");
    }

    /// Seed a 5-row disk `trades(ts, n)` partition (n = 10..50) and
    /// return its date. The engine is dropped (lock released) so the
    /// caller can hand-build tombstone files and reopen.
    fn seed_trades_table(root: &std::path::Path) -> Date {
        let date = Date::new(2026, 12, 11).expect("date");
        let engine = Engine::open(root).expect("open");
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, n LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO trades VALUES \
                 ('2026-12-11 10:00:00', 10), ('2026-12-11 10:00:01', 20), \
                 ('2026-12-11 10:00:02', 30), ('2026-12-11 10:00:03', 40), \
                 ('2026-12-11 10:00:04', 50)",
            )
            .expect("insert");
        drop(engine);
        date
    }

    fn tombstone_partition(
        root: &std::path::Path,
        date: Date,
        txid: u64,
        snapshot_end: usize,
        deleted: &[usize],
        gen_name: &str,
    ) -> crate::partition::DeletedPointer {
        use crate::partition::{DeletedBitmap, DeletedPointer};
        let part_root = root.join(date.to_string()).join("trades");
        let mut bm = DeletedBitmap::new(snapshot_end);
        for &row in deleted {
            bm.set(row);
        }
        crate::partition::write_deleted_bitmap(&part_root, txid, bm.as_bytes())
            .expect("write bitmap");
        let ptr = DeletedPointer::from_bitmap(
            txid,
            gen_name.to_string(),
            crate::partition::current_layout_desc(&part_root).expect("layout"),
            &bm,
        );
        ptr.write_atomic(&part_root).expect("write pointer");
        ptr
    }

    #[test]
    fn deleted_seeding_live_counts_and_physical_snapshot() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let date = seed_trades_table(&root);
        tombstone_partition(&root, date, 71, 5, &[1, 4], "-");

        let engine = Engine::open(&root).expect("reopen seeds tombstones");
        let handle = engine.lookup_table("trades").expect("lookup");
        let snap = handle.disk_snapshot(date).expect("snapshot");
        let state = snap.deleted.clone().expect("seeded deleted state");
        assert_eq!(state.deleted_count, 2);
        assert!(state.is_deleted(1) && state.is_deleted(4) && !state.is_deleted(0));
        // §4.4: physical watermark unchanged; live count subtracts.
        assert_eq!(handle.row_count_for_date(date).expect("physical"), 5);
        assert_eq!(handle.live_row_count_for_date(date).expect("live"), 3);
        assert_eq!(handle.row_count_total(), 3, "user-facing total is live");
        // Physical snapshots carry no tombstone state (repl verify).
        let phys = handle.disk_snapshot_physical(date).expect("physical snap");
        assert!(phys.deleted.is_none());
        assert_eq!(phys.row_count, 5);
    }

    #[test]
    fn inert_pointer_is_gcd_at_open() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let date = seed_trades_table(&root);
        // Pointer bound to a generation that is not live => inert.
        tombstone_partition(&root, date, 72, 5, &[0, 1], "gen-000001");
        let part_root = root.join(date.to_string()).join("trades");
        assert!(part_root.join(".deleted").exists());

        let engine = Engine::open(&root).expect("reopen");
        let handle = engine.lookup_table("trades").expect("lookup");
        let snap = handle.disk_snapshot(date).expect("snapshot");
        assert!(snap.deleted.is_none(), "inert pointer seeds absent");
        assert_eq!(handle.live_row_count_for_date(date).expect("live"), 5);
        assert!(!part_root.join(".deleted").exists(), "inert pointer GC'd");
        assert!(
            !part_root
                .join(crate::partition::deleted_bitmap_file_name(72))
                .exists(),
            "inert bitmap GC'd"
        );
    }

    #[test]
    fn corrupt_live_pointer_is_hard_open_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let date = seed_trades_table(&root);
        tombstone_partition(&root, date, 73, 5, &[2], "-");
        let bm_path = root
            .join(date.to_string())
            .join("trades")
            .join(crate::partition::deleted_bitmap_file_name(73));
        let mut bytes = std::fs::read(&bm_path).expect("bitmap");
        bytes[0] ^= 0b100;
        std::fs::write(&bm_path, &bytes).expect("corrupt bitmap");
        assert!(
            matches!(Engine::open(&root), Err(Error::CorruptColumnFile(_))),
            "corrupt committed bitmap must fail the open loudly"
        );
    }

    #[test]
    fn read_only_deleted_refresh_sees_external_flip() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let date = seed_trades_table(&root);
        let part_root = root.join(date.to_string()).join("trades");
        let db = Database::open(&root).expect("db");
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("ts def"),
            ColumnDef::new("n", ColumnType::Long).expect("n def"),
        ];
        let table = db
            .create_table_with_options("trades", schema, None)
            .expect("table");
        let disk = DiskTable {
            tiers: None,
            table: Mutex::new(table),
            cache: Mutex::new(PartitionCacheState::default()),
            capacity: 1024,
            visible: Mutex::new(HashMap::new()),
            deleted: Mutex::new(HashMap::new()),
            updated: Mutex::new(HashMap::new()),
            read_only: true,
            damaged: None,
        };
        assert!(disk
            .deleted_state_for(date, &part_root, 5)
            .expect("absent")
            .is_none());
        // Simulated second writer flips a pointer: the read-only
        // handle observes it on the next refresh (D13).
        tombstone_partition(&root, date, 74, 5, &[2], "-");
        let first = disk
            .deleted_state_for(date, &part_root, 5)
            .expect("load")
            .expect("flipped in");
        assert_eq!(first.txid, 74);
        // Unchanged pointer: pointer-compare reuses the Arc.
        let again = disk
            .deleted_state_for(date, &part_root, 5)
            .expect("cached")
            .expect("state");
        assert!(Arc::ptr_eq(&first, &again));
        tombstone_partition(&root, date, 75, 5, &[2, 4], "-");
        let flipped = disk
            .deleted_state_for(date, &part_root, 5)
            .expect("reload")
            .expect("state");
        assert_eq!(flipped.txid, 75);
        assert!(flipped.is_deleted(4));
    }

    #[test]
    fn snapshot_pin_survives_simulated_publish() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let date = seed_trades_table(&root);
        let engine = Engine::open(&root).expect("open");
        let handle = engine.lookup_table("trades").expect("lookup");
        let pre = handle.disk_snapshot(date).expect("pre snapshot");
        assert!(pre.deleted.is_none());
        assert!(pre.partition.deleted_state().is_none());

        // Hand-build tombstones, then simulate the executor publish:
        // swap the DiskTable map entry (future task 5 does this under
        // the publish gate; the pinning property is what matters).
        tombstone_partition(&root, date, 76, 5, &[0, 1], "-");
        let part_root = root.join(date.to_string()).join("trades");
        let loaded = crate::partition::load_deleted_state(&part_root, 5)
            .expect("load")
            .expect("state");
        let TableKind::Disk(disk) = &handle.kind else {
            panic!("expected disk handle");
        };
        disk.invalidate_date(date);
        crate::lock(&disk.deleted).insert(date, Some(loaded));

        let post = handle.disk_snapshot(date).expect("post snapshot");
        assert_eq!(
            post.deleted.as_ref().expect("post state").txid,
            76,
            "next snapshot sees the publish"
        );
        assert!(
            pre.deleted.is_none(),
            "in-flight snapshot keeps its pre-publish pin (§10.1)"
        );
        assert!(
            pre.partition.deleted_state().is_none(),
            "snapshot clone partition pin is immutable too"
        );
        assert_eq!(pre.row_count, 5);
    }

    /// Issue #240: DROP TABLE must succeed even when physical
    /// removal fails (reader snapshot pinned, files in use). The
    /// generation is detached to a trash name, the DROP is acked,
    /// a same-name CREATE gets a fresh directory (none of the old
    /// rows), and the deferred trash deletion is retried — here by
    /// the CREATE-side sweep — once it can succeed. The fault is
    /// root-scoped and consumed once, so the "trash still present
    /// after DROP" assertion proves the fault really fired (on the
    /// pre-fix code the DROP itself returned the removal error).
    #[test]
    fn drop_defers_failed_removal_and_same_name_create_is_fresh() {
        use std::path::PathBuf;
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open");
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1), \
                 ('2026-12-11 10:00:01', 2)",
            )
            .expect("insert");
        let date = Date::new(2026, 12, 11).expect("date");
        let handle = engine.lookup_table("t").expect("lookup");
        // A reader snapshot pins the generation across the DROP.
        let pinned = handle.disk_snapshot(date).expect("reader snapshot");
        assert_eq!(pinned.row_count, 2);

        let date_dir = root.join("2026.12.11");
        // Scan every date dir: the fault fires on the first deletion
        // (the 1970.01.01 epoch partition), so exactly one trash dir
        // survives the DROP across all date dirs.
        let trash_dirs = |root: &Path| -> Vec<PathBuf> {
            let mut out = Vec::new();
            if let Ok(rd) = std::fs::read_dir(root) {
                for d in rd.flatten() {
                    if !d.path().is_dir() {
                        continue;
                    }
                    if let Ok(rd2) = std::fs::read_dir(d.path()) {
                        for e in rd2.flatten() {
                            if e.file_name()
                                .to_string_lossy()
                                .starts_with(crate::database::DROP_TRASH_PREFIX)
                            {
                                out.push(e.path());
                            }
                        }
                    }
                }
            }
            out.sort();
            out
        };
        assert!(trash_dirs(&root).is_empty(), "no trash before DROP");

        crate::database::arm_drop_trash_delete_fault(&root);
        engine
            .execute("DROP TABLE t")
            .expect("DROP succeeds despite failed physical removal");
        assert!(
            !date_dir.join("t").exists(),
            "name detached: no directory at the live path"
        );
        let trash = trash_dirs(&root);
        assert_eq!(
            trash.len(),
            1,
            "faulted deletion leaves exactly one deferred trash generation \
             (fault proof); marker must be gone even though bytes remain"
        );
        assert!(
            !crate::database::drop_marker_path(&root, "t").exists(),
            "marker removed once detached (a same-name CREATE is live-safe)"
        );

        // Fresh CREATE of the same name: fresh directory, zero old rows.
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
            .expect("same-name CREATE after deferred DROP");
        let fresh = engine.lookup_table("t").expect("lookup fresh");
        assert_eq!(
            fresh.row_count_for_date(date).expect("fresh count"),
            0,
            "fresh generation sees none of the dropped rows"
        );
        assert!(
            trash_dirs(&root).is_empty(),
            "CREATE-side sweep retried and removed the deferred trash"
        );
        engine
            .execute("INSERT INTO t VALUES ('2026-12-11 10:00:02', 99)")
            .expect("insert into fresh generation");
        assert_eq!(fresh.row_count_for_date(date).expect("count"), 1);
        drop(pinned);
    }

    fn drop240_tiered_engine(hot: &Path, warm: &Path) -> Engine {
        Engine::open_with_options(
            hot,
            crate::EngineOptions {
                tiers: vec![("warm".to_string(), warm.to_path_buf())],
                ..Default::default()
            },
        )
        .expect("open tiered engine")
    }

    fn drop240_trash_dirs(roots: &[&Path]) -> Vec<std::path::PathBuf> {
        let mut out = Vec::new();
        for root in roots {
            if let Ok(rd) = std::fs::read_dir(root) {
                for d in rd.flatten() {
                    if !d.path().is_dir() {
                        continue;
                    }
                    if let Ok(rd2) = std::fs::read_dir(d.path()) {
                        for e in rd2.flatten() {
                            if e.file_name()
                                .to_string_lossy()
                                .starts_with(crate::database::DROP_TRASH_PREFIX)
                            {
                                out.push(e.path());
                            }
                        }
                    }
                }
            }
        }
        out.sort();
        out
    }

    fn drop240_live_table_dirs(roots: &[&Path], table: &str) -> Vec<std::path::PathBuf> {
        let mut out = Vec::new();
        for root in roots {
            if let Ok(rd) = std::fs::read_dir(root) {
                for d in rd.flatten() {
                    let p = d.path().join(table);
                    if p.is_dir() {
                        out.push(p);
                    }
                }
            }
        }
        out
    }

    /// Round 2 (tiering merge): DROP of a table with partitions in hot
    /// AND warm roots detaches every generation in its own root under
    /// the layout guards, acked despite a faulted first deletion; a
    /// same-name CREATE is fresh in both placements and its sweep
    /// retry removes the deferred trash.
    #[test]
    fn drop_detaches_partitions_across_tiers_and_create_is_fresh() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hot = dir.path().join("db");
        let warm = dir.path().join("warm");
        let engine = drop240_tiered_engine(&hot, &warm);
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
            .expect("create");
        engine
            .execute(
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1), \
                 ('2026-12-12 10:00:00', 2)",
            )
            .expect("insert");
        engine
            .execute("MOVE PARTITION '2026-12-12' TO TIER warm")
            .expect("move 12th to warm");
        assert!(
            warm.join("2026.12.12").join("t").is_dir(),
            "12th lives in warm"
        );
        assert!(
            !hot.join("2026.12.12").join("t").exists(),
            "12th no longer in hot"
        );
        let date12 = Date::new(2026, 12, 12).expect("date");
        let handle = engine.lookup_table("t").expect("lookup");
        let pinned = handle.disk_snapshot(date12).expect("warm reader snapshot");
        assert_eq!(pinned.row_count, 1);

        // Fault the first trash deletion under the hot root (the
        // 1970.01.01 epoch generation): DROP must still ack.
        crate::database::arm_drop_trash_delete_fault(&hot);
        engine
            .execute("DROP TABLE t")
            .expect("tiered DROP succeeds despite faulted removal");
        assert!(
            drop240_live_table_dirs(&[&hot, &warm], "t").is_empty(),
            "every generation detached from its live path in both roots"
        );
        assert!(
            !crate::database::drop_marker_path(&hot, "t").exists(),
            "marker gone once detached (trash deletion may still pend)"
        );
        let trash = drop240_trash_dirs(&[&hot, &warm]);
        assert_eq!(
            trash.len(),
            1,
            "fault proof: exactly the epoch trash remains deferred; got {trash:?}"
        );

        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
            .expect("same-name CREATE after tiered DROP");
        assert!(
            drop240_trash_dirs(&[&hot, &warm]).is_empty(),
            "CREATE-side sweep (all tier roots) removed deferred trash"
        );
        let fresh = engine.lookup_table("t").expect("lookup fresh");
        assert_eq!(fresh.row_count_for_date(date12).expect("count"), 0);
        engine
            .execute("INSERT INTO t VALUES ('2026-12-12 10:00:01', 99)")
            .expect("insert into fresh generation (warm placement)");
        assert_eq!(fresh.row_count_for_date(date12).expect("count"), 1);
        assert!(
            warm.join("2026.12.12").join("t").is_dir(),
            "fresh warm-placement partition recreated under the live name"
        );
        drop(pinned);
    }

    /// Round 2: crash (engine dropped with no cleanup, the tiering
    /// crash-test idiom) between detach and sweep, with the deferred
    /// generation sitting in the WARM root: the next open's startup
    /// sweep must find it via the persisted tier roots, remove it,
    /// and never resurrect the dropped table. N=35 seeded rows.
    #[test]
    fn drop_trash_in_warm_root_swept_at_startup_after_crash() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hot = dir.path().join("db");
        let warm = dir.path().join("warm");
        let engine = drop240_tiered_engine(&hot, &warm);
        engine
            .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
            .expect("create");
        let vals = |day: &str, n: i64, base: i64| -> String {
            (0..n)
                .map(|j| format!("('{day} 10:00:{:02}', {})", j % 60, base + j))
                .collect::<Vec<_>>()
                .join(", ")
        };
        engine
            .execute(&format!(
                "INSERT INTO t VALUES {}",
                vals("2026-12-11", 15, 0)
            ))
            .expect("insert hot rows");
        engine
            .execute(&format!(
                "INSERT INTO t VALUES {}",
                vals("2026-12-12", 20, 100)
            ))
            .expect("insert warm-bound rows");
        engine
            .execute("MOVE PARTITION '2026-12-12' TO TIER warm")
            .expect("move 12th to warm");
        engine
            .execute("CREATE TABLE keep (id LONG)")
            .expect("create keep");
        engine
            .execute("INSERT INTO keep VALUES (7)")
            .expect("insert keep");

        // Fault the first deletion under the WARM root so the warm
        // generation's trash survives the DROP.
        crate::database::arm_drop_trash_delete_fault(&warm);
        engine
            .execute("DROP TABLE t")
            .expect("DROP acks with warm trash deferred");
        let warm_trash = drop240_trash_dirs(&[&warm]);
        assert_eq!(warm_trash.len(), 1, "warm trash deferred (fault proof)");
        assert!(
            drop240_live_table_dirs(&[&hot, &warm], "t").is_empty(),
            "no live t dir anywhere before the crash"
        );
        drop(engine); // simulated kill: no cleanup runs
                      // #355/#346 remedy: wait for the dropped engine's background
                      // holders to release the writer lock so this reopen is the
                      // writer — a read-only reopen skips recovery and the
                      // startup sweep asserted below (condition wait, 60s bound).
        {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
            loop {
                match crate::Database::lock_data_dir(&hot) {
                    Ok(guard) => {
                        drop(guard);
                        break;
                    }
                    Err(_) => {
                        assert!(
                            std::time::Instant::now() < deadline,
                            "data dir stayed locked"
                        );
                        std::thread::sleep(std::time::Duration::from_millis(20));
                    }
                }
            }
        }

        let engine = drop240_tiered_engine(&hot, &warm);
        assert!(!engine.is_read_only(), "reopen must be the writer");
        assert!(
            engine.lookup_table("t").is_err(),
            "dropped table not resurrected at reopen"
        );
        assert!(
            drop240_trash_dirs(&[&hot, &warm]).is_empty(),
            "startup sweep removed warm-root trash (persisted tier roots)"
        );
        assert!(
            !crate::database::drop_marker_path(&hot, "t").exists(),
            "no pending-drop marker after startup resolution"
        );
        let keep = engine.lookup_table("keep").expect("keep survives");
        assert_eq!(
            keep.row_count_for_date(Date::new(1970, 1, 1).expect("epoch"))
                .expect("keep rows"),
            1
        );
    }

    /// Round 2: a MOVE racing a DROP must neither resurrect nor strand
    /// the table. The layout guards serialize detach vs move-copy per
    /// date; every interleaving must end with the table gone from the
    /// catalog, no live `t` dir in any root, and no trash after a
    /// sweep. 6 rounds, deterministic seed per round.
    #[test]
    fn drop_racing_move_never_resurrects_or_strands() {
        use std::sync::Arc;
        for round in 0..6 {
            let dir = tempfile::tempdir().expect("tempdir");
            let hot = dir.path().join("db");
            let warm = dir.path().join("warm");
            let engine = Arc::new(drop240_tiered_engine(&hot, &warm));
            engine
                .execute("CREATE TABLE t (ts TIMESTAMP, n LONG)")
                .expect("create");
            engine
                .execute(
                    "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1), \
                     ('2026-12-12 10:00:00', 2)",
                )
                .expect("insert");
            let mover = {
                let e = Arc::clone(&engine);
                std::thread::spawn(move || {
                    // Outcome is timing-dependent (move may fail once
                    // the DROP lands); what matters is the end state.
                    let _ = e.execute("MOVE PARTITION '2026-12-12' TO TIER warm");
                })
            };
            engine
                .execute("DROP TABLE t")
                .unwrap_or_else(|e| panic!("round {round}: DROP must ack during race: {e}"));
            mover.join().expect("mover thread");
            assert!(
                engine.lookup_table("t").is_err(),
                "round {round}: table stays dropped"
            );
            assert!(
                drop240_live_table_dirs(&[&hot, &warm], "t").is_empty(),
                "round {round}: no live t dir stranded in any root"
            );
            let _ = crate::database::sweep_drop_trash(&hot);
            assert!(
                drop240_trash_dirs(&[&hot, &warm]).is_empty(),
                "round {round}: no trash stranded in any root"
            );
        }
    }
}
