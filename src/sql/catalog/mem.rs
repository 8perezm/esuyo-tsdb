use super::*;

/// One partition's sparse UPDATE patches for the in-memory publish
/// path: `(date, snapshot_end, [(col_idx, positions, sparse values)])`.
pub(crate) type MemUpdateChange = (Date, usize, Vec<(usize, Vec<u32>, ColumnData)>);
/// All partitions of one in-memory UPDATE (see [`MemUpdateChange`]).
pub(crate) type MemUpdateChanges = Vec<MemUpdateChange>;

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

    pub(super) fn empty_for_def(def: &ColumnDef) -> Self {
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
    pub(super) partitions: RwLock<BTreeMap<Date, Vec<MemColumn>>>,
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
    pub(super) stats: Arc<TableStats>,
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

    pub(super) fn write(&self) -> std::sync::RwLockWriteGuard<'_, BTreeMap<Date, Vec<MemColumn>>> {
        match self.partitions.write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    pub(super) fn dates(&self) -> Vec<Date> {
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

    pub(super) fn append(&self, schema: &[ColumnDef], date: Date, columns: Vec<MemColumn>) {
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
    pub(super) fn truncate_to(&self, schema: &[ColumnDef], date: Date, keep_rows: usize) {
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
    pub(super) fn sorted_flag(&self, date: Date) -> bool {
        match self.sorted.read() {
            Ok(g) => g.get(&date).copied().unwrap_or(true),
            Err(p) => p.into_inner().get(&date).copied().unwrap_or(true),
        }
    }

    /// Grouped index for one in-memory column (cached until append).
    pub(super) fn group_index_cached(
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

pub(super) fn build_mem_columns(
    schema: &[ColumnDef],
    rows: &[Vec<Value>],
    symbols: &MemSymbols,
) -> Result<Vec<MemColumn>> {
    build_mem_columns_interner(schema, rows, &|s: &str| symbols.intern(s))
}

pub(super) fn build_mem_columns_interner(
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
