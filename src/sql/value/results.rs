use super::*;

/// One typed result column, column-wise with `None` for NULLs.
#[derive(Debug, Clone)]
pub enum ResultColumn {
    /// Boolean column.
    Bool(Vec<Option<bool>>),
    /// Smallint column (`i16` values; `None` is NULL).
    Short(Vec<Option<i16>>),
    /// Integer column (`i32` values; `None` is NULL).
    Int(Vec<Option<i32>>),
    /// Long column.
    Long(Vec<Option<i64>>),
    /// Real column (`f32` values; NaN is stored as `None`).
    Real(Vec<Option<f32>>),
    /// Float column. `None` is NULL; a computed NaN is stored as
    /// `Some(NaN)` (storage-originated NULLs never reach here as NaN).
    Float(Vec<Option<f64>>),
    /// Text column (symbol columns land here when their values are
    /// computed text rather than dictionary references).
    Text(Vec<Option<String>>),
    /// Dictionary-encoded symbol column: one dictionary index per row
    /// (`None` is NULL) plus the shared append-only arena and length
    /// watermark of the query snapshot that produced the ids. Text is
    /// resolved only on demand ([`ResultColumn::text_at`],
    /// [`ResultSet::rows`], [`ResultSet::to_text_rows`], wire/COPY
    /// encoders), so a result with millions of symbol cells performs
    /// no per-row string allocation. Ids at or beyond `len` (interned
    /// after the snapshot) resolve as NULL, exactly as the previous
    /// owned-text representation materialised them.
    Symbol {
        /// Dictionary indexes per row (`None` is NULL).
        ids: Vec<Option<u32>>,
        /// Shared append-only symbol arena.
        symbols: Arc<SharedSymbols>,
        /// Snapshot watermark: only ids `< len` resolve.
        len: usize,
    },
    /// Timestamp column (ns since epoch).
    Timestamp(Vec<Option<i64>>),
    /// Date column (UTC-midnight ns since epoch; rendered as `YYYY-MM-DD`).
    Date(Vec<Option<i64>>),
    /// Time column (ns since midnight; rendered `HH:MM:SS.ffffff`).
    Time(Vec<Option<i64>>),
    /// Timestamptz column (UTC instant ns; rendered in the session zone).
    TimestampTz(Vec<Option<i64>>),
    /// Interval column (expression results; rendered PG-style).
    Interval(Vec<Option<crate::sql::tz::PgInterval>>),
    /// Exact decimal column.
    Numeric(Vec<Option<Decimal>>),
    /// UUID/GUID column (`None` is the all-null sentinel).
    Uuid(Vec<Option<Uuid>>),
}

impl PartialEq for ResultColumn {
    /// Representation-insensitive equality: a [`Symbol`](Self::Symbol)
    /// column equals a [`Text`](Self::Text) column (or another symbol
    /// column over a different snapshot) when every resolved text
    /// matches, so results compare identically regardless of how the
    /// executor chose to carry symbol values.
    fn eq(&self, other: &Self) -> bool {
        use ResultColumn as RC;
        // Numeric-family columns compare by value across widths
        // (a widened Long column equals the same smallint values in a
        // Short column), so intermediate widening never changes
        // observable equality — the wire format still depends on the
        // concrete variant.
        if is_numeric_column(self) && is_numeric_column(other) {
            if matches!(self, RC::Numeric(_)) || matches!(other, RC::Numeric(_)) {
                return decimal_columns_eq(self, other);
            }
            return numeric_columns_eq(self, other);
        }
        match (self, other) {
            (
                RC::Symbol {
                    ids: a,
                    symbols: sa,
                    len: la,
                },
                RC::Symbol {
                    ids: b,
                    symbols: sb,
                    len: lb,
                },
            ) => {
                if Arc::ptr_eq(sa, sb) && la == lb {
                    return a == b;
                }
                a.len() == b.len()
                    && a.iter()
                        .zip(b.iter())
                        .all(|(x, y)| symbol_text_at(sa, *la, *x) == symbol_text_at(sb, *lb, *y))
            }
            (RC::Symbol { ids, symbols, len }, RC::Text(texts)) => {
                symbol_texts_eq(ids, symbols, *len, texts)
            }
            (RC::Text(texts), RC::Symbol { ids, symbols, len }) => {
                symbol_texts_eq(ids, symbols, *len, texts)
            }
            (RC::Bool(a), RC::Bool(b)) => a == b,
            (RC::Long(a), RC::Long(b)) => a == b,
            (RC::Float(a), RC::Float(b)) => a == b,
            (RC::Text(a), RC::Text(b)) => a == b,
            (RC::Timestamp(a), RC::Timestamp(b)) => a == b,
            (RC::Date(a), RC::Date(b)) => a == b,
            (RC::Time(a), RC::Time(b)) => a == b,
            (RC::TimestampTz(a), RC::TimestampTz(b)) => a == b,
            (RC::Interval(a), RC::Interval(b)) => a == b,
            (RC::Uuid(a), RC::Uuid(b)) => a == b,
            _ => false,
        }
    }
}

/// Whether this column is one of the numeric-family result columns.
fn is_numeric_column(col: &ResultColumn) -> bool {
    matches!(
        col,
        ResultColumn::Short(_)
            | ResultColumn::Int(_)
            | ResultColumn::Long(_)
            | ResultColumn::Real(_)
            | ResultColumn::Float(_)
            | ResultColumn::Numeric(_)
    )
}

/// One numeric-family cell as an exact `Decimal` (outer `None` for
/// non-numeric columns; float NaN cells read as NULL, mirroring
/// [`numeric_cell`]).
fn decimal_cell(col: &ResultColumn, i: usize) -> Option<Option<Decimal>> {
    use ResultColumn as RC;
    let cell = match col {
        RC::Short(v) => v
            .get(i)
            .copied()
            .flatten()
            .map(|x| Decimal::from_i64(i64::from(x))),
        RC::Int(v) => v
            .get(i)
            .copied()
            .flatten()
            .map(|x| Decimal::from_i64(i64::from(x))),
        RC::Long(v) => v.get(i).copied().flatten().map(Decimal::from_i64),
        RC::Real(v) => v
            .get(i)
            .copied()
            .flatten()
            .filter(|x| !x.is_nan())
            .map(Decimal::from_f32),
        RC::Float(v) => v
            .get(i)
            .copied()
            .flatten()
            .filter(|x| !x.is_nan())
            .map(Decimal::from_f64),
        RC::Numeric(v) => v.get(i).cloned().flatten(),
        _ => return None,
    };
    Some(cell)
}

fn decimal_columns_eq(a: &ResultColumn, b: &ResultColumn) -> bool {
    a.len() == b.len()
        && (0..a.len()).all(|i| decimal_cell(a, i).flatten() == decimal_cell(b, i).flatten())
}

/// One numeric cell widened for cross-width comparison: integers exact
/// in `i64`, reals/doubles in `f64` (an `f32` widens exactly).
#[derive(Clone, Copy, PartialEq)]
enum NumCell {
    I(i64),
    F(f64),
}

fn numeric_cell(col: &ResultColumn, i: usize) -> Option<Option<NumCell>> {
    use ResultColumn as RC;
    let cell = match col {
        RC::Short(v) => v
            .get(i)
            .copied()
            .flatten()
            .map(|x| NumCell::I(i64::from(x))),
        RC::Int(v) => v
            .get(i)
            .copied()
            .flatten()
            .map(|x| NumCell::I(i64::from(x))),
        RC::Long(v) => v.get(i).copied().flatten().map(NumCell::I),
        RC::Real(v) => v
            .get(i)
            .copied()
            .flatten()
            .filter(|x| !x.is_nan())
            .map(|x| NumCell::F(f64::from(x))),
        RC::Float(v) => v
            .get(i)
            .copied()
            .flatten()
            .filter(|x| !x.is_nan())
            .map(NumCell::F),
        _ => return None,
    };
    Some(cell)
}

fn numeric_cells_eq(a: Option<NumCell>, b: Option<NumCell>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(NumCell::I(x)), Some(NumCell::I(y))) => x == y,
        (Some(NumCell::F(x)), Some(NumCell::F(y))) => x == y,
        (Some(NumCell::I(x)), Some(NumCell::F(y))) | (Some(NumCell::F(y)), Some(NumCell::I(x))) => {
            // Exact for integral floats in i64 range (mirrors
            // `compare_long_float` in expr.rs); else compare in f64.
            if y == y.trunc()
                && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&y)
            {
                x == y as i64
            } else {
                x as f64 == y
            }
        }
        _ => false,
    }
}

fn numeric_columns_eq(a: &ResultColumn, b: &ResultColumn) -> bool {
    a.len() == b.len()
        && (0..a.len())
            .all(|i| numeric_cells_eq(numeric_cell(a, i).flatten(), numeric_cell(b, i).flatten()))
}

/// Resolve one stored symbol cell (`None` = NULL) within a snapshot
/// watermark; `None` also covers ids at/beyond the watermark.
pub(crate) fn symbol_text_at(symbols: &SharedSymbols, len: usize, id: Option<u32>) -> Option<&str> {
    id.and_then(|idx| symbols.get_str_within(idx, len))
}

fn symbol_texts_eq(
    ids: &[Option<u32>],
    symbols: &SharedSymbols,
    len: usize,
    texts: &[Option<String>],
) -> bool {
    ids.len() == texts.len()
        && ids
            .iter()
            .zip(texts.iter())
            .all(|(id, t)| symbol_text_at(symbols, len, *id) == t.as_deref())
}

impl ResultColumn {
    /// An empty column of the kind backing `ty` (`Symbol`/`Text`/`Null`
    /// all use the text backing).
    pub fn empty_for_type(ty: SqlType) -> Self {
        match ty {
            SqlType::Bool => ResultColumn::Bool(Vec::new()),
            SqlType::Short => ResultColumn::Short(Vec::new()),
            SqlType::Int => ResultColumn::Int(Vec::new()),
            SqlType::Long => ResultColumn::Long(Vec::new()),
            SqlType::Real => ResultColumn::Real(Vec::new()),
            SqlType::Float => ResultColumn::Float(Vec::new()),
            SqlType::Numeric(_) => ResultColumn::Numeric(Vec::new()),
            SqlType::Uuid => ResultColumn::Uuid(Vec::new()),
            SqlType::Timestamp => ResultColumn::Timestamp(Vec::new()),
            SqlType::Date => ResultColumn::Date(Vec::new()),
            SqlType::Time => ResultColumn::Time(Vec::new()),
            SqlType::TimestampTz => ResultColumn::TimestampTz(Vec::new()),
            SqlType::Interval => ResultColumn::Interval(Vec::new()),
            SqlType::Symbol
            | SqlType::Text
            | SqlType::TypedText(_, _)
            | SqlType::Null
            | SqlType::Json
            | SqlType::Jsonb
            | SqlType::Array(_) => ResultColumn::Text(Vec::new()),
        }
    }

    /// Build a dictionary-encoded symbol column from raw storage ids
    /// (`SYMBOL_NULL` cells are passed through as `None` by callers
    /// mapping sentinels; ids are stored as given).
    ///
    /// When `dict` carries a virtual-catalog overlay, ids may belong
    /// to the detached overlay arena, which a `Symbol` column (with
    /// its arena and watermark) cannot represent — materialise to
    /// owned text via the merged snapshot instead, so no `Symbol`
    /// column ever carries overlay ids. Dual snapshots
    /// stay encoded over the live arena when no cell carries a
    /// tagged arena id; a tagged cell forces the text path.
    pub fn from_symbol_ids(ids: Vec<Option<u32>>, dict: &SymSnapshot) -> Self {
        if dict.is_dual() {
            // A dual snapshot's result stays
            // dictionary-encoded over the LIVE arena (watermark =
            // `base_len`, so untagged ids render exactly as the dual
            // snapshot renders them) unless some cell actually
            // carries a tagged arena id, which only the overlay can
            // render — those results materialise to text as before.
            // `SYMBOL_NULL` (u32::MAX) carries the tag bit but is
            // the NULL sentinel, not an arena id.
            let any_tagged = ids
                .iter()
                .flatten()
                .any(|&i| i != u32::MAX && i & crate::sql::catalog::ARENA_TAG != 0);
            if !any_tagged {
                return ResultColumn::Symbol {
                    ids,
                    symbols: dict.shared_arena(),
                    len: dict.base_len(),
                };
            }
            return ResultColumn::Text(ids.iter().map(|id| id.and_then(|i| dict.get(i))).collect());
        }
        if dict.has_overlay() {
            return ResultColumn::Text(ids.iter().map(|id| id.and_then(|i| dict.get(i))).collect());
        }
        ResultColumn::Symbol {
            ids,
            symbols: dict.shared_arena(),
            len: dict.len(),
        }
    }

    /// Borrowed text of cell `i` for text/symbol columns: outer
    /// `None` when this is not a text-like column, inner `None` for a
    /// NULL (or out-of-snapshot) cell. Never allocates.
    pub(crate) fn as_text_at(&self, i: usize) -> Option<Option<&str>> {
        match self {
            ResultColumn::Text(v) => Some(v.get(i).and_then(|o| o.as_deref())),
            ResultColumn::Symbol { ids, symbols, len } => {
                Some(symbol_text_at(symbols, *len, ids.get(i).copied().flatten()))
            }
            _ => None,
        }
    }

    /// Borrowed text of cell `i`, or `None` for NULL cells and
    /// non-text columns. Never allocates.
    pub fn text_at(&self, i: usize) -> Option<&str> {
        self.as_text_at(i).flatten()
    }

    /// Number of values in the column.
    pub fn len(&self) -> usize {
        match self {
            ResultColumn::Bool(v) => v.len(),
            ResultColumn::Short(v) => v.len(),
            ResultColumn::Int(v) => v.len(),
            ResultColumn::Long(v) => v.len(),
            ResultColumn::Real(v) => v.len(),
            ResultColumn::Float(v) => v.len(),
            ResultColumn::Text(v) => v.len(),
            ResultColumn::Symbol { ids, .. } => ids.len(),
            ResultColumn::Timestamp(v) => v.len(),
            ResultColumn::Date(v) => v.len(),
            ResultColumn::Time(v) => v.len(),
            ResultColumn::TimestampTz(v) => v.len(),
            ResultColumn::Interval(v) => v.len(),
            ResultColumn::Numeric(v) => v.len(),
            ResultColumn::Uuid(v) => v.len(),
        }
    }

    /// Whether the column has no values.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Reserve capacity for `additional` more values (avoids repeated
    /// realloc-copy growth when building from known-size rows).
    pub fn reserve(&mut self, additional: usize) {
        match self {
            ResultColumn::Bool(v) => v.reserve(additional),
            ResultColumn::Short(v) => v.reserve(additional),
            ResultColumn::Int(v) => v.reserve(additional),
            ResultColumn::Long(v) => v.reserve(additional),
            ResultColumn::Real(v) => v.reserve(additional),
            ResultColumn::Float(v) => v.reserve(additional),
            ResultColumn::Text(v) => v.reserve(additional),
            ResultColumn::Symbol { ids, .. } => ids.reserve(additional),
            ResultColumn::Timestamp(v) => v.reserve(additional),
            ResultColumn::Date(v) => v.reserve(additional),
            ResultColumn::Time(v) => v.reserve(additional),
            ResultColumn::TimestampTz(v) => v.reserve(additional),
            ResultColumn::Interval(v) => v.reserve(additional),
            ResultColumn::Numeric(v) => v.reserve(additional),
            ResultColumn::Uuid(v) => v.reserve(additional),
        }
    }

    /// Append one value, converting between compatible numeric types and
    /// mapping float NaN / timestamp `i64::MIN` sentinels to NULLs.
    pub fn append_value(&mut self, value: Value) -> Result<()> {
        column_append(self, value)
    }
}

/// A query result set: column names plus column-wise typed data.
#[derive(Debug, Clone, PartialEq)]
pub struct ResultSet {
    /// Output column names, in order.
    pub column_names: Vec<String>,
    /// Column-wise data, aligned with `column_names`.
    pub columns: Vec<ResultColumn>,
    /// Declared output types (aligned with `column_names` when
    /// non-empty; carries numeric typmods to the wire layer).
    pub column_types: Vec<SqlType>,
    /// Per-column PostgreSQL wire OID overrides from catalog view
    /// definitions (`None` = derive the OID from the result column's
    /// logical/storage type as before). This carries catalog OIDs such as
    /// oid=26, name=19, int2vector=22 through to RowDescription.
    pub column_oids: Vec<Option<u32>>,
}

impl ResultSet {
    /// Build a result set from row-wise values (used after sorting,
    /// distinct/group finalization, and by tests).
    pub fn from_rows(
        column_names: Vec<String>,
        types: &[SqlType],
        rows: Vec<Vec<Value>>,
    ) -> Result<Self> {
        let mut columns: Vec<ResultColumn> = types
            .iter()
            .map(|ty| ResultColumn::empty_for_type(*ty))
            .collect();
        for column in &mut columns {
            column.reserve(rows.len());
        }
        for row in &rows {
            if row.len() != columns.len() {
                return Err(Error::TypeError(format!(
                    "result row has {} values but {} columns were declared",
                    row.len(),
                    columns.len()
                )));
            }
            for (column, value) in columns.iter_mut().zip(row.iter()) {
                column_append(column, value.clone())?;
            }
        }
        Ok(ResultSet {
            column_names,
            columns,
            column_types: types.to_vec(),
            column_oids: Vec::new(),
        })
    }

    /// [`ResultSet::from_rows`] consuming the rows: values move into
    /// the columns instead of cloning (text values would otherwise be
    /// allocated twice — once building the row, once here). Phase 7c
    /// Q11: on 100k-row results the extra clone pass was measurable.
    pub(crate) fn from_owned_rows(
        column_names: Vec<String>,
        types: &[SqlType],
        rows: Vec<Vec<Value>>,
    ) -> Result<Self> {
        let mut columns: Vec<ResultColumn> = types
            .iter()
            .map(|ty| ResultColumn::empty_for_type(*ty))
            .collect();
        for column in &mut columns {
            column.reserve(rows.len());
        }
        for row in rows {
            if row.len() != columns.len() {
                return Err(Error::TypeError(format!(
                    "result row has {} values but {} columns were declared",
                    row.len(),
                    columns.len()
                )));
            }
            for (column, value) in columns.iter_mut().zip(row) {
                column_append(column, value)?;
            }
        }
        Ok(ResultSet {
            column_names,
            columns,
            column_types: types.to_vec(),
            column_oids: Vec::new(),
        })
    }

    /// An empty result set with the given shape.
    pub fn empty(column_names: Vec<String>, types: &[SqlType]) -> Self {
        ResultSet {
            columns: types
                .iter()
                .map(|ty| ResultColumn::empty_for_type(*ty))
                .collect(),
            column_names,
            column_types: types.to_vec(),
            column_oids: Vec::new(),
        }
    }

    /// Number of rows.
    pub fn row_count(&self) -> usize {
        self.columns.first().map_or(0, ResultColumn::len)
    }

    /// Number of columns.
    pub fn column_count(&self) -> usize {
        self.columns.len()
    }

    /// Column names.
    pub fn column_names(&self) -> &[String] {
        &self.column_names
    }

    /// Column-wise data.
    pub fn column_data(&self) -> &[ResultColumn] {
        &self.columns
    }

    /// Materialize the result row-wise as [`Value`]s.
    pub fn rows(&self) -> Vec<Vec<Value>> {
        let n = self.row_count();
        let mut rows = Vec::with_capacity(n);
        for i in 0..n {
            let mut row = Vec::with_capacity(self.columns.len());
            for column in &self.columns {
                row.push(column_value(column, i));
            }
            rows.push(row);
        }
        rows
    }

    /// Render every value Postgres-style: bools as `t`/`f`, timestamps as
    /// `YYYY-MM-DD HH:MM:SS.ffffff`, NULL as `None`.
    pub fn to_text_rows(&self) -> Vec<Vec<Option<String>>> {
        self.to_text_rows_with_precision(6)
    }

    /// [`Self::to_text_rows`] with an explicit timestamp precision.
    pub fn to_text_rows_with_precision(&self, digits: usize) -> Vec<Vec<Option<String>>> {
        let n = self.row_count();
        let mut rows = Vec::with_capacity(n);
        for i in 0..n {
            let mut row = Vec::with_capacity(self.columns.len());
            for column in &self.columns {
                // Real cells render from the `f32` value itself (the
                // widened `Value::Float` route would print the exact
                // binary expansion, e.g. `0.10000000149011612`).
                if let ResultColumn::Real(v) = column {
                    row.push(v.get(i).copied().flatten().map(format_real));
                    continue;
                }
                // Borrowed-text fast path: the previous route cloned
                // the stored `String` into a `Value` and cloned it
                // again in `to_text` (two allocations per text cell);
                // one clone from the borrowed slice is exact.
                if let crate::ResultColumn::Timestamp(v) = column {
                    row.push(
                        v.get(i)
                            .copied()
                            .flatten()
                            .map(|ns| format_timestamp_ns_precision(ns, digits)),
                    );
                    continue;
                }
                match column.as_text_at(i) {
                    Some(text) => row.push(text.map(str::to_string)),
                    None => row.push(column_value(column, i).to_text()),
                }
            }
            rows.push(row);
        }
        rows
    }
}

pub(crate) fn column_value(column: &ResultColumn, i: usize) -> Value {
    match column {
        ResultColumn::Bool(v) => match v.get(i) {
            Some(Some(b)) => Value::Bool(*b),
            _ => Value::Null,
        },
        ResultColumn::Short(v) => match v.get(i) {
            Some(Some(x)) => Value::Long(i64::from(*x)),
            _ => Value::Null,
        },
        ResultColumn::Int(v) => match v.get(i) {
            Some(Some(x)) => Value::Long(i64::from(*x)),
            _ => Value::Null,
        },
        ResultColumn::Long(v) => match v.get(i) {
            Some(Some(x)) => Value::Long(*x),
            _ => Value::Null,
        },
        ResultColumn::Real(v) => match v.get(i) {
            Some(Some(x)) => Value::Float(f64::from(*x)),
            _ => Value::Null,
        },
        ResultColumn::Float(v) => match v.get(i) {
            Some(Some(x)) => Value::Float(*x),
            _ => Value::Null,
        },
        ResultColumn::Text(v) => match v.get(i) {
            Some(Some(s)) => Value::Text(s.clone()),
            _ => Value::Null,
        },
        ResultColumn::Symbol { ids, symbols, len } => {
            match symbol_text_at(symbols, *len, ids.get(i).copied().flatten()) {
                Some(s) => Value::Text(s.to_string()),
                None => Value::Null,
            }
        }
        ResultColumn::Timestamp(v) => match v.get(i) {
            Some(Some(x)) => Value::Timestamp(*x),
            _ => Value::Null,
        },
        ResultColumn::Date(v) => match v.get(i) {
            Some(Some(x)) => Value::Date(*x),
            _ => Value::Null,
        },
        ResultColumn::Time(v) => match v.get(i) {
            Some(Some(x)) => Value::Time(*x),
            _ => Value::Null,
        },
        ResultColumn::TimestampTz(v) => match v.get(i) {
            Some(Some(x)) => Value::TimestampTz(*x),
            _ => Value::Null,
        },
        ResultColumn::Interval(v) => match v.get(i) {
            Some(Some(x)) => Value::Interval(*x),
            _ => Value::Null,
        },
        ResultColumn::Numeric(v) => match v.get(i) {
            Some(Some(d)) => Value::Numeric(d.clone()),
            _ => Value::Null,
        },
        ResultColumn::Uuid(v) => match v.get(i) {
            Some(Some(u)) => Value::Uuid(*u),
            _ => Value::Null,
        },
    }
}

pub(crate) fn column_append(column: &mut ResultColumn, value: Value) -> Result<()> {
    match column {
        ResultColumn::Bool(v) => match value {
            Value::Null => v.push(None),
            Value::Bool(b) => v.push(Some(b)),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a boolean result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Short(v) => match value {
            Value::Null => v.push(None),
            Value::Long(x) => v.push(Some(checked_short(x)?)),
            Value::Float(f) => v.push(Some(checked_short(float_to_i64_round(f)?)?)),
            Value::Numeric(d) => v.push(Some(checked_short(decimal_to_i64_round(&d)?)?)),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a smallint result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Int(v) => match value {
            Value::Null => v.push(None),
            Value::Long(x) => v.push(Some(checked_int(x)?)),
            Value::Float(f) => v.push(Some(checked_int(float_to_i64_round(f)?)?)),
            Value::Numeric(d) => v.push(Some(checked_int(decimal_to_i64_round(&d)?)?)),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in an integer result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Long(v) => match value {
            Value::Null => v.push(None),
            // `i64::MIN` is a genuine long value here (the result column
            // is `Option`-based); the storage-slice sentinel only applies
            // to borrowed column data.
            Value::Long(x) => v.push(Some(x)),
            Value::Float(f) => v.push(Some(float_to_i64_round(f)?)),
            Value::Numeric(d) => v.push(Some(decimal_to_i64_round(&d)?)),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a long result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Real(v) => match value {
            Value::Null => v.push(None),
            Value::Float(f) => v.push(Some(f as f32)),
            Value::Long(x) => v.push(Some(x as f32)),
            Value::Numeric(d) => {
                let f = d.to_f64() as f32;
                v.push(Some(f))
            }
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a real result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Float(v) => match value {
            Value::Null => v.push(None),
            // Computed NaN is a genuine value (H7); storage NULLs
            // arrive as Value::Null.
            Value::Float(f) => v.push(Some(f)),
            Value::Long(x) => v.push(Some(x as f64)),
            Value::Numeric(d) => {
                let f = d.to_f64();
                v.push(Some(f))
            }
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a float result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Text(v) => match value {
            Value::Null => v.push(None),
            Value::Text(s) => v.push(Some(s)),
            // Any other value rendered as text (defensive; the executor
            // normally produces Text here already).
            other => v.push(other.to_text()),
        },
        ResultColumn::Symbol { ids, symbols, len } => match value {
            Value::Null => ids.push(None),
            Value::Text(s) => match symbols.resolve_within(&s, *len) {
                Some(id) => ids.push(Some(id)),
                None => {
                    return Err(Error::TypeError(format!(
                        "cannot store text {s:?} in a symbol result column: \
                         not in the dictionary snapshot"
                    )))
                }
            },
            // Any other value rendered as text, then resolved like the
            // Text arm above (defensive; executor paths that build
            // symbol columns from ids never reach this).
            other => match other
                .to_text()
                .and_then(|t| symbols.resolve_within(&t, *len))
            {
                Some(id) => ids.push(Some(id)),
                None => {
                    return Err(Error::TypeError(
                        "cannot store value in a symbol result column: \
                         not in the dictionary snapshot"
                            .to_string(),
                    ))
                }
            },
        },
        ResultColumn::Timestamp(v) => match value {
            Value::Null => v.push(None),
            Value::Timestamp(x) => v.push(if x == i64::MIN { None } else { Some(x) }),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a timestamp result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Date(v) => match value {
            Value::Null => v.push(None),
            Value::Date(x) => v.push(if x == i64::MIN { None } else { Some(x) }),
            // Sort/group/join paths that carry dates in the type-erased
            // timestamp vector re-tag here. Truncate to midnight so a
            // time-of-day can never leak into a DATE result.
            Value::Timestamp(ns) => v.push(if ns == i64::MIN {
                None
            } else {
                Some(start_of_day_ns(ns))
            }),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a date result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Time(v) => match value {
            Value::Null => v.push(None),
            // Preserve the distinct parsed 24:00:00 value (PG).
            Value::Time(x) => v.push(Some(if x == NS_PER_DAY {
                x
            } else {
                x.rem_euclid(NS_PER_DAY)
            })),
            // `TimestampVec` erases the TIME tag, so a
            // `Timestamp(NS_PER_DAY)` arriving here (e.g. via
            // DISTINCT/ORDER BY row materialisation of a TIME
            // vector) is the preserved 24:00 case; genuine
            // timestamp->time casts already wrapped to
            // `Value::Time(0)` at the scalar cast stage.
            Value::Timestamp(ns) => v.push(if ns == i64::MIN {
                None
            } else if ns == NS_PER_DAY {
                Some(ns)
            } else {
                Some(ns.rem_euclid(NS_PER_DAY))
            }),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a time result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::TimestampTz(v) => match value {
            Value::Null => v.push(None),
            Value::TimestampTz(x) => v.push(if x == i64::MIN { None } else { Some(x) }),
            Value::Timestamp(x) => v.push(if x == i64::MIN { None } else { Some(x) }),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a timestamptz result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Interval(v) => match value {
            Value::Null => v.push(None),
            Value::Interval(iv) => v.push(Some(iv)),
            Value::Long(ns) => v.push(Some(crate::sql::tz::PgInterval {
                months: 0,
                days: 0,
                ns,
            })),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in an interval result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Numeric(v) => match value {
            Value::Null => v.push(None),
            Value::Numeric(d) => v.push(Some(d)),
            Value::Long(x) => v.push(Some(Decimal::from_i64(x))),
            Value::Float(f) => v.push(Some(Decimal::from_f64(f))),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a numeric result column",
                    value_kind(&other)
                )))
            }
        },
        ResultColumn::Uuid(v) => match value {
            Value::Null => v.push(None),
            Value::Uuid(u) => v.push(Some(u)),
            Value::Text(s) => v.push(Some(Uuid::parse(&s)?.checked()?)),
            other => {
                return Err(Error::TypeError(format!(
                    "cannot store {} value in a uuid result column",
                    value_kind(&other)
                )))
            }
        },
    }
    Ok(())
}

/// Numeric→bigint conversion (PG `numeric_int8`): round half away
/// from zero, then range-check. Specials are `42804`-class type
/// errors (message wording avoids "overflow"/"division by zero" so
/// the SQLSTATE mapping stays a plain type error, as in PG the
/// *cast* of Inf fails with "cannot convert infinity to bigint"—
/// here surfaced as a type error).
pub(crate) fn decimal_to_i64_round(d: &Decimal) -> Result<i64> {
    if d.is_special() {
        return Err(Error::TypeError(format!(
            "cannot cast numeric {d} to bigint"
        )));
    }
    let rounded = d.round(0);
    let c = rounded
        .coeff_i128_at_scale(0)
        .ok_or_else(|| Error::Overflow("bigint out of range".into()))?;
    i64::try_from(c).map_err(|_| Error::Overflow("bigint out of range".into()))
}

fn value_kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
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

/// Truncating float->long conversion with range/finiteness checks.
/// Retained only for the internal `round()`/`trunc()` function paths,
/// whose operand has already been rounded/truncated to an integral
/// float before conversion; user-visible casts use
/// [`float_to_i64_round`].
pub(crate) fn float_to_i64_trunc(f: f64) -> Result<i64> {
    if !f.is_finite() {
        // PostgreSQL: float->int of NaN/±Inf is 22003 (out of range).
        return Err(Error::Overflow("bigint out of range".into()));
    }
    // 2^63 is exactly representable; -2^63 is i64::MIN.
    if f >= 9_223_372_036_854_775_808.0 || f < -9_223_372_036_854_775_808.0 {
        return Err(Error::Overflow(format!("double {f} is out of long range")));
    }
    Ok(f.trunc() as i64)
}

/// PostgreSQL float8->int8 conversion (`dtoi8` in PG's `float.c`):
/// round to nearest, ties to even (`rint()`), then range-check the
/// *rounded* value so a value just outside the range that rounds back
/// in is accepted. NaN and infinities are errors (`rint` passes them
/// through and the range check rejects them).
pub(crate) fn float_to_i64_round(f: f64) -> Result<i64> {
    if !f.is_finite() {
        // PostgreSQL: float->int of NaN/±Inf is 22003 (out of range).
        return Err(Error::Overflow("bigint out of range".into()));
    }
    let r = f.round_ties_even();
    // 2^63 is exactly representable; -2^63 is i64::MIN.
    if r >= 9_223_372_036_854_775_808.0 || r < -9_223_372_036_854_775_808.0 {
        return Err(Error::Overflow(format!("double {f} is out of long range")));
    }
    Ok(r as i64)
}

/// The result of [`crate::Engine::execute`]: either a result set or a
/// command completion tag (Postgres-style, e.g. `INSERT`).
#[derive(Debug, Clone, PartialEq)]
pub enum QueryResult {
    /// A `SELECT` (or `INSERT... SELECT`'s inner query) result.
    Rows(ResultSet),
    /// A DDL/DML statement that produces no rows.
    Command {
        /// Command tag, e.g. `CREATE TABLE`, `INSERT`, `DROP TABLE`.
        tag: String,
        /// Rows affected (rows inserted for `INSERT`; 0 for DDL).
        rows_affected: u64,
    },
}

impl QueryResult {
    /// Rows affected for a command result, `None` for a row result.
    pub fn rows_affected(&self) -> Option<u64> {
        match self {
            QueryResult::Rows(_) => None,
            QueryResult::Command { rows_affected, .. } => Some(*rows_affected),
        }
    }

    /// The result set, if this is a row result.
    pub fn as_rows(&self) -> Option<&ResultSet> {
        match self {
            QueryResult::Rows(rs) => Some(rs),
            QueryResult::Command { .. } => None,
        }
    }
}

/// Observability for one query execution, returned by
/// [`crate::Engine::execute_with_stats`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExecStats {
    /// Partitions existing for the scanned table before pruning.
    pub partitions_total: usize,
    /// Partitions actually scanned after date-range pruning (0 when an
    /// unknown-symbol predicate short-circuits the scan).
    pub partitions_scanned: usize,
    /// Rows across the scanned partitions (before filtering).
    pub rows_scanned: u64,
    /// Column files opened (on-disk tables), in first-open order, deduped.
    /// For in-memory tables this lists the referenced columns instead.
    pub columns_opened: Vec<String>,
    /// Rows materialised into a full join-output relation by the
    /// materialised join executor. Zero when the streaming join
    /// pipeline handled every join in the query (its memory is bounded
    /// by chunk size plus the build side, never by probe rows).
    pub materialised_join_rows: u64,
    /// Rows skipped by binary-search timestamp narrowing (sorted
    /// attribute) in scanned partitions.
    pub rows_skipped_by_ts_search: u64,
    /// Rows skipped by the grouped symbol index (`sym = 'X'` /
    /// `sym IN (...)` fast path) in scanned partitions.
    pub rows_skipped_by_group_index: u64,
    /// Right-side rows examined by an ASOF/LT join (binary-search probes
    /// plus candidates checked). On the direct on-disk path this stays
    /// far below the right table's row count for a small left side.
    pub asof_right_rows_examined: u64,
    /// Cooperative-cancellation token for this statement (`None` on
    /// the default library path). Internal plumbing: `ExecStats` is
    /// the mutable context already threaded through every executor
    /// entry point, so executors read the per-statement token from
    /// here instead of threading a new parameter through dozens of
    /// internal signatures. Not part of the reported statistics.
    pub(crate) cancel_token: Option<Arc<CancelToken>>,
}

impl ExecStats {
    /// The statement's cancellation token, if any.
    pub(crate) fn cancel_token(&self) -> Option<&CancelToken> {
        self.cancel_token.as_deref()
    }

    /// Fail with [`Error::Cancelled`] when the statement token was
    /// cancelled or its deadline passed. Call at chunk granularity
    /// (per partition / per chunk task), never per row.
    pub(crate) fn check_cancel(&self) -> Result<()> {
        check_token(self.cancel_token.as_deref())
    }
}
