use super::*;

/// Whether `values` is a wire-valid representation for a column of
/// `def` shape (mirrors the apply path's variant acceptance).
/// `allow_raw_symbol` is true for UPDATE patch columns (apply accepts
/// raw dictionary indexes there); Append records only carry
/// `SymbolStr` (raw indexes are node-local and rejected).
pub(super) fn column_data_variant_matches_def(
    def: &ColumnDef,
    values: &ColumnData,
    allow_raw_symbol: bool,
) -> bool {
    if def.is_text_var_column() {
        // Text-var columns travel as owned strings (issue #226);
        // raw dictionary indexes are never valid for them.
        return matches!(values, ColumnData::SymbolStr(_));
    }
    if def.is_variable_numeric() {
        return matches!(values, ColumnData::NumericVar(_));
    }
    match (def.ty, values) {
        (ColumnType::Bool, ColumnData::Bool(_))
        | (ColumnType::Short, ColumnData::Short(_))
        | (ColumnType::Int, ColumnData::Int(_))
        | (ColumnType::Long, ColumnData::Long(_))
        | (ColumnType::Real, ColumnData::Real(_))
        | (ColumnType::Float, ColumnData::Float(_))
        | (ColumnType::Timestamp, ColumnData::Timestamp(_))
        | (ColumnType::Numeric, ColumnData::Numeric8(_) | ColumnData::Numeric16(_))
        | (ColumnType::Uuid, ColumnData::Uuid(_)) => true,
        (ColumnType::Symbol, ColumnData::SymbolStr(_)) => true,
        (ColumnType::Symbol, ColumnData::Symbol(_)) => allow_raw_symbol,
        _ => false,
    }
}

pub(super) fn empty_column_data(ct: ColumnType) -> ColumnData {
    match ct {
        ColumnType::Bool => ColumnData::Bool(Vec::new()),
        ColumnType::Short => ColumnData::Short(Vec::new()),
        ColumnType::Int => ColumnData::Int(Vec::new()),
        ColumnType::Long => ColumnData::Long(Vec::new()),
        ColumnType::Real => ColumnData::Real(Vec::new()),
        ColumnType::Float => ColumnData::Float(Vec::new()),
        ColumnType::Symbol => ColumnData::Symbol(Vec::new()),
        ColumnType::Timestamp => ColumnData::Timestamp(Vec::new()),
        ColumnType::Numeric => ColumnData::NumericVar(Vec::new()),
        ColumnType::Uuid => ColumnData::Uuid(Vec::new()),
    }
}

/// Empty column with the same variant as `col` (staged insert columns
/// use e.g. `SymbolStr`/`NumericVar` variants that differ from
/// `empty_column_data`'s defaults).
pub(super) fn empty_like_column_data(col: &ColumnData) -> ColumnData {
    match col {
        ColumnData::Bool(_) => ColumnData::Bool(Vec::new()),
        ColumnData::Short(_) => ColumnData::Short(Vec::new()),
        ColumnData::Int(_) => ColumnData::Int(Vec::new()),
        ColumnData::Long(_) => ColumnData::Long(Vec::new()),
        ColumnData::Real(_) => ColumnData::Real(Vec::new()),
        ColumnData::Float(_) => ColumnData::Float(Vec::new()),
        ColumnData::Symbol(_) => ColumnData::Symbol(Vec::new()),
        ColumnData::SymbolStr(_) => ColumnData::SymbolStr(Vec::new()),
        ColumnData::Timestamp(_) => ColumnData::Timestamp(Vec::new()),
        ColumnData::Numeric8(_) => ColumnData::Numeric8(Vec::new()),
        ColumnData::Numeric16(_) => ColumnData::Numeric16(Vec::new()),
        ColumnData::NumericVar(_) => ColumnData::NumericVar(Vec::new()),
        ColumnData::Uuid(_) => ColumnData::Uuid(Vec::new()),
    }
}

/// Keep only `keep` row positions in a staged-insert column vector.
pub(super) fn filter_column_data_rows(col: &ColumnData, keep: &[usize]) -> ColumnData {
    macro_rules! filt {
        ($v:expr) => {
            keep.iter()
                .filter_map(|&p| $v.get(p).cloned())
                .collect::<Vec<_>>()
        };
    }
    match col {
        ColumnData::Bool(v) => {
            ColumnData::Bool(keep.iter().filter_map(|&p| v.get(p).copied()).collect())
        }
        ColumnData::Short(v) => ColumnData::Short(filt!(v)),
        ColumnData::Int(v) => ColumnData::Int(filt!(v)),
        ColumnData::Long(v) => ColumnData::Long(filt!(v)),
        ColumnData::Real(v) => ColumnData::Real(filt!(v)),
        ColumnData::Float(v) => ColumnData::Float(filt!(v)),
        ColumnData::Symbol(v) => ColumnData::Symbol(filt!(v)),
        ColumnData::SymbolStr(v) => ColumnData::SymbolStr(filt!(v)),
        ColumnData::Timestamp(v) => ColumnData::Timestamp(filt!(v)),
        ColumnData::Numeric8(v) => ColumnData::Numeric8(filt!(v)),
        ColumnData::Numeric16(v) => ColumnData::Numeric16(filt!(v)),
        ColumnData::NumericVar(v) => ColumnData::NumericVar(filt!(v)),
        ColumnData::Uuid(v) => ColumnData::Uuid(filt!(v)),
    }
}

pub(crate) fn extend_column_data(dst: &mut ColumnData, src: &ColumnData) {
    match (dst, src) {
        (ColumnData::Bool(d), ColumnData::Bool(s)) => d.extend_from_slice(s),
        (ColumnData::Short(d), ColumnData::Short(s)) => d.extend_from_slice(s),
        (ColumnData::Int(d), ColumnData::Int(s)) => d.extend_from_slice(s),
        (ColumnData::Long(d), ColumnData::Long(s)) => d.extend_from_slice(s),
        (ColumnData::Real(d), ColumnData::Real(s)) => d.extend_from_slice(s),
        (ColumnData::Float(d), ColumnData::Float(s)) => d.extend_from_slice(s),
        (ColumnData::Symbol(d), ColumnData::Symbol(s)) => d.extend_from_slice(s),
        (ColumnData::SymbolStr(d), ColumnData::SymbolStr(s)) => d.extend_from_slice(s),
        (ColumnData::Timestamp(d), ColumnData::Timestamp(s)) => d.extend_from_slice(s),
        (ColumnData::Numeric8(d), ColumnData::Numeric8(s)) => d.extend_from_slice(s),
        (ColumnData::Numeric16(d), ColumnData::Numeric16(s)) => d.extend_from_slice(s),
        (ColumnData::NumericVar(d), ColumnData::NumericVar(s)) => d.extend_from_slice(s),
        (ColumnData::Uuid(d), ColumnData::Uuid(s)) => d.extend_from_slice(s),
        // A mismatched pair can only come from a bug in the caller (the
        // accumulator is built from the same schema types as `src`).
        _ => {}
    }
}

/// Convert an owned [`RawScalar`] (a resolved column default) to a
/// [`Value`] so the successor merge treats defaults like expressions.
pub(super) fn raw_scalar_to_value(v: RawScalar<'_>) -> Value {
    match v {
        RawScalar::Null | RawScalar::Default => Value::Null,
        RawScalar::Bool(b) => Value::Bool(b),
        RawScalar::Long(n) => Value::Long(n),
        RawScalar::Float(f) => Value::Float(f),
        RawScalar::Timestamp(ns) => Value::Timestamp(ns),
        RawScalar::TimestampTz(ns) => Value::TimestampTz(ns),
        RawScalar::Date(ns) => Value::Date(ns),
        RawScalar::Text(s) => Value::Text(s.to_string()),
        RawScalar::OwnedText(s) => Value::Text(s),
        RawScalar::Numeric(d) => Value::Numeric(d),
        RawScalar::Uuid(u) => Value::Uuid(u),
    }
}

/// Old-row value at `idx` of a storage slice as a [`Value`] (RETURNING
/// capture; symbol ids resolve through `dict`).
pub(crate) fn slice_value_at(
    slice: ColumnSlice<'_>,
    idx: usize,
    dict: &SymSnapshot,
    def: &ColumnDef,
) -> Value {
    match slice {
        ColumnSlice::Bool(v) => match v.get(idx) {
            Some(b) => crate::types::bool_from_stored(*b)
                .map(Value::Bool)
                .unwrap_or(Value::Null),
            None => Value::Null,
        },
        ColumnSlice::Short(v) => match v.get(idx) {
            Some(x) if *x != SHORT_NULL => Value::Long(i64::from(*x)),
            _ => Value::Null,
        },
        ColumnSlice::Int(v) => match v.get(idx) {
            Some(x) if *x != INT_NULL => Value::Long(i64::from(*x)),
            _ => Value::Null,
        },
        ColumnSlice::Long(v) => match v.get(idx) {
            Some(x) if *x != LONG_NULL => Value::Long(*x),
            _ => Value::Null,
        },
        ColumnSlice::Real(v) => match v.get(idx) {
            Some(x) if !x.is_nan() => Value::Float(f64::from(*x)),
            _ => Value::Null,
        },
        ColumnSlice::Float(v) => match v.get(idx) {
            Some(x) if !x.is_nan() => Value::Float(*x),
            _ => Value::Null,
        },
        ColumnSlice::Symbol(v) => match v.get(idx) {
            Some(x) if *x != SYMBOL_NULL => match dict.get(*x) {
                Some(s) => Value::Text(s),
                None => Value::Null,
            },
            _ => Value::Null,
        },
        ColumnSlice::Timestamp(v) => match v.get(idx) {
            Some(x) if *x != TIMESTAMP_NULL => {
                // Re-tag typmod-marked TIME/TIMESTAMPTZ/DATE storage so
                // patch/RETURNING consumers see the seeded value kind.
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
            _ => Value::Null,
        },
        ColumnSlice::Numeric8 { coeff, scale } => match coeff.get(idx) {
            Some(c) if *c != NUMERIC8_NULL => Value::Numeric(Decimal::from_coeff8(*c, scale)),
            _ => Value::Null,
        },
        ColumnSlice::Numeric16 { coeff, scale } => match coeff.get(idx) {
            Some(c) if *c != NUMERIC16_NULL => Value::Numeric(Decimal::from_coeff16(*c, scale)),
            _ => Value::Null,
        },
        ColumnSlice::NumericVar { offsets, blob } => match var_decimal_at(offsets, blob, idx) {
            Some(d) => Value::Numeric(d),
            None => Value::Null,
        },
        ColumnSlice::TextVar { offsets, blob, .. } => match text_var_at(offsets, blob, idx) {
            Some(s) => Value::Text(s),
            None => Value::Null,
        },
        ColumnSlice::Uuid(v) => match v.get(idx) {
            Some(u) if !u.is_null() => Value::Uuid(*u),
            _ => Value::Null,
        },
    }
}

/// One fixed-width raw patch cell as a [`Value`].
pub(super) fn raw_cell_value(def: &ColumnDef, cell: &[u8], dict: &SymSnapshot) -> Result<Value> {
    let take = |n: usize| -> Result<&[u8]> {
        cell.get(..n).ok_or_else(|| {
            Error::CorruptColumnFile(format!("UPDATE patch cell for {:?} is short", def.name))
        })
    };
    Ok(match def.ty {
        ColumnType::Bool => crate::types::bool_from_stored(take(1)?[0])
            .map(Value::Bool)
            .unwrap_or(Value::Null),
        ColumnType::Short => {
            let x = i16::from_le_bytes(take(2)?.try_into().expect("2 bytes"));
            if x == SHORT_NULL {
                Value::Null
            } else {
                Value::Long(i64::from(x))
            }
        }
        ColumnType::Int => {
            let x = i32::from_le_bytes(take(4)?.try_into().expect("4 bytes"));
            if x == INT_NULL {
                Value::Null
            } else {
                Value::Long(i64::from(x))
            }
        }
        ColumnType::Long => {
            let x = i64::from_le_bytes(take(8)?.try_into().expect("8 bytes"));
            if x == LONG_NULL {
                Value::Null
            } else {
                Value::Long(x)
            }
        }
        ColumnType::Real => {
            let x = f32::from_bits(u32::from_le_bytes(take(4)?.try_into().expect("4 bytes")));
            if x.is_nan() {
                Value::Null
            } else {
                Value::Float(f64::from(x))
            }
        }
        ColumnType::Float => {
            let x = f64::from_bits(u64::from_le_bytes(take(8)?.try_into().expect("8 bytes")));
            if x.is_nan() {
                Value::Null
            } else {
                Value::Float(x)
            }
        }
        ColumnType::Symbol => {
            let x = u32::from_le_bytes(take(4)?.try_into().expect("4 bytes"));
            if x == SYMBOL_NULL {
                Value::Null
            } else {
                match dict.get(x) {
                    Some(s) => Value::Text(s),
                    None => {
                        return Err(Error::CorruptColumnFile(format!(
                            "UPDATE patch symbol id {x} for {:?} does not resolve",
                            def.name
                        )));
                    }
                }
            }
        }
        ColumnType::Timestamp => {
            let x = i64::from_le_bytes(take(8)?.try_into().expect("8 bytes"));
            if x == TIMESTAMP_NULL {
                Value::Null
            } else if def.is_time() {
                // Typmod-marked TIME/TIMESTAMPTZ/DATE storage: re-tag so
                // successor-patch consumers keep the seeded value kind.
                Value::Time(x)
            } else if def.is_timestamptz() {
                Value::TimestampTz(x)
            } else if def.is_date() {
                Value::Date(x)
            } else {
                Value::Timestamp(x)
            }
        }
        ColumnType::Numeric => {
            if cell.len() == 16 {
                let x = i128::from_le_bytes(take(16)?.try_into().expect("16 bytes"));
                if x == NUMERIC16_NULL {
                    Value::Null
                } else {
                    Value::Numeric(Decimal::from_coeff16(x, i32::from(def.scale())))
                }
            } else {
                let x = i64::from_le_bytes(take(8)?.try_into().expect("8 bytes"));
                if x == NUMERIC8_NULL {
                    Value::Null
                } else {
                    Value::Numeric(Decimal::from_coeff8(x, i32::from(def.scale())))
                }
            }
        }
        ColumnType::Uuid => {
            let bytes: [u8; 16] = take(16)?.try_into().expect("16 bytes");
            let u = crate::uuid::Uuid::from_bytes(bytes);
            if u.is_null() {
                Value::Null
            } else {
                Value::Uuid(u)
            }
        }
    })
}

// ---------------------------------------------------------------------------
// Phase 7b: typed ingest builder + shared append path
// ---------------------------------------------------------------------------

/// One scalar input value for the typed ingest builder (INSERT fast
/// path, COPY). Borrows text where the source allows it so numeric
/// columns never allocate; symbol columns clone at push time.
#[derive(Debug, Clone)]
pub(crate) enum RawScalar<'a> {
    Null,
    /// The SQL `DEFAULT` keyword in an INSERT cell: `push_row` replaces
    /// it with the target column's declared default (serial `nextval`
    /// allocated there, just like an omitted column).
    Default,
    Bool(bool),
    Long(i64),
    Float(f64),
    /// Plain TIMESTAMP wall-clock ns (no zone attached). TIME values
    /// also travel here (ns since midnight), as before: no assignment
    /// conversion distinguishes them at the ingest funnel.
    Timestamp(i64),
    /// TIMESTAMPTZ instant ns: tagged so the ingest funnel
    /// (`push_typed`/`partition_date`) can apply the session-zone
    /// assignment cast when the target is a plain TIMESTAMP/DATE/TIME
    /// column. Untagged instants were indistinguishable from wall
    /// times — the root cause of the bound-parameter bug.
    TimestampTz(i64),
    /// DATE calendar-day ns (UTC-midnight encoding of the date);
    /// tagged like `TimestampTz` so assignment into a TIMESTAMPTZ
    /// column reads midnight in the session zone.
    Date(i64),
    Text(&'a str),
    OwnedText(String),
    /// Exact decimal (owned; expression/COPY-decoded values).
    Numeric(Decimal),
    /// UUID/GUID (owned copy; 16 bytes).
    Uuid(crate::uuid::Uuid),
}

impl<'a> RawScalar<'a> {
    #[inline]
    pub(crate) fn from_value(v: &'a Value) -> Self {
        match v {
            Value::Null => RawScalar::Null,
            Value::Bool(b) => RawScalar::Bool(*b),
            Value::Long(n) => RawScalar::Long(*n),
            Value::Float(f) => RawScalar::Float(*f),
            Value::Text(s) => RawScalar::Text(s.as_str()),
            Value::Timestamp(ns) => RawScalar::Timestamp(*ns),
            // TIMESTAMPTZ/DATE keep their tag so `push_typed` can
            // apply the assignment cast; TIME travels as its storage
            // ns (no tagged variant, as before).
            Value::TimestampTz(ns) => RawScalar::TimestampTz(*ns),
            Value::Date(ns) => RawScalar::Date(*ns),
            Value::Time(ns) => RawScalar::Timestamp(*ns),
            // INTERVAL has no storage column; render PG text so uses
            // against typed columns fail with a type error, not a
            // silent zero.
            Value::Interval(iv) => {
                RawScalar::OwnedText(crate::sql::tz::format_interval_postgres(*iv))
            }
            Value::Numeric(d) => RawScalar::Numeric(d.clone()),
            Value::Uuid(u) => RawScalar::Uuid(*u),
        }
    }

    /// Tag a temporal `Value` by its *planned* type, not its
    /// variant: TIMESTAMPTZ/DATE/TIME results frequently travel as
    /// `Value::Timestamp` storage ns, so the variant alone cannot
    /// drive the assignment cast in `push_typed`. Non-temporal types
    /// fall back to [`Self::from_value`].
    #[inline]
    pub(crate) fn from_value_typed(v: &'a Value, ty: SqlType) -> Self {
        match v {
            Value::Timestamp(ns) | Value::TimestampTz(ns) | Value::Date(ns) | Value::Time(ns) => {
                match ty {
                    SqlType::TimestampTz => RawScalar::TimestampTz(*ns),
                    SqlType::Date => RawScalar::Date(*ns),
                    SqlType::Timestamp | SqlType::Time => RawScalar::Timestamp(*ns),
                    _ => Self::from_value(v),
                }
            }
            _ => Self::from_value(v),
        }
    }

    /// Tag a temporal `Value` that already holds *target storage* ns
    /// by the target column's temporal kind, so `push_typed`'s
    /// assignment cast is the identity for it. Used where storage
    /// values (successor/capture/proposed rows) re-enter ingest:
    /// tagging by variant would misread a TIMESTAMPTZ column's
    /// instant (which travels as `Value::Timestamp`) as wall time.
    #[inline]
    pub(crate) fn from_value_for_def(v: &'a Value, def: &ColumnDef) -> Self {
        match v {
            Value::Timestamp(ns) | Value::TimestampTz(ns) | Value::Date(ns) | Value::Time(ns)
                if def.ty == ColumnType::Timestamp =>
            {
                if def.is_timestamptz() {
                    RawScalar::TimestampTz(*ns)
                } else if def.is_date() {
                    RawScalar::Date(*ns)
                } else {
                    RawScalar::Timestamp(*ns)
                }
            }
            _ => Self::from_value(v),
        }
    }

    /// Convert one typed result cell straight into a borrowed scalar,
    /// skipping the `Value` + `String` round-trip of
    /// `RawScalar::from_value(&column_value(col, i))`. Every arm mirrors
    /// that pair exactly (Date widens to Timestamp, NULL sentinels and
    /// out-of-range cells become NULL, text is borrowed from the column
    /// arena), so INSERT..SELECT can push 10M rows without allocating a
    /// `Vec<Value>`, a `Vec<RawScalar>` or a cloned text `String` per row.
    pub(crate) fn from_result_column(col: &'a crate::ResultColumn, i: usize) -> Self {
        use crate::ResultColumn as RC;
        match col {
            RC::Bool(v) => match v.get(i) {
                Some(Some(b)) => RawScalar::Bool(*b),
                _ => RawScalar::Null,
            },
            RC::Short(v) => match v.get(i) {
                Some(Some(x)) => RawScalar::Long(i64::from(*x)),
                _ => RawScalar::Null,
            },
            RC::Int(v) => match v.get(i) {
                Some(Some(x)) => RawScalar::Long(i64::from(*x)),
                _ => RawScalar::Null,
            },
            RC::Long(v) => match v.get(i) {
                Some(Some(x)) => RawScalar::Long(*x),
                _ => RawScalar::Null,
            },
            RC::Real(v) => match v.get(i) {
                Some(Some(x)) => RawScalar::Float(f64::from(*x)),
                _ => RawScalar::Null,
            },
            RC::Float(v) => match v.get(i) {
                Some(Some(x)) => RawScalar::Float(*x),
                _ => RawScalar::Null,
            },
            RC::Text(v) => match v.get(i) {
                Some(Some(s)) => RawScalar::Text(s.as_str()),
                _ => RawScalar::Null,
            },
            RC::Symbol { .. } => match col.as_text_at(i) {
                Some(Some(s)) => RawScalar::Text(s),
                _ => RawScalar::Null,
            },
            RC::Timestamp(v) => match v.get(i) {
                Some(Some(x)) => RawScalar::Timestamp(*x),
                _ => RawScalar::Null,
            },
            // DATE/TIMESTAMPTZ keep their tag so the ingest
            // funnel applies the assignment cast; TIME travels as
            // its storage ns, like `Value::Time`.
            RC::Date(v) => match v.get(i) {
                Some(Some(x)) => RawScalar::Date(*x),
                _ => RawScalar::Null,
            },
            RC::TimestampTz(v) => match v.get(i) {
                Some(Some(x)) => RawScalar::TimestampTz(*x),
                _ => RawScalar::Null,
            },
            RC::Time(v) => match v.get(i) {
                Some(Some(x)) => RawScalar::Timestamp(*x),
                _ => RawScalar::Null,
            },
            // INTERVAL has no storage column; render PG text so a
            // typed target column fails with a type error, not a zero.
            RC::Interval(v) => match v.get(i) {
                Some(Some(iv)) => RawScalar::OwnedText(crate::sql::tz::format_interval_pg(*iv)),
                _ => RawScalar::Null,
            },
            RC::Numeric(v) => match v.get(i) {
                Some(Some(d)) => RawScalar::Numeric(d.clone()),
                _ => RawScalar::Null,
            },
            RC::Uuid(v) => match v.get(i) {
                Some(Some(u)) => RawScalar::Uuid(*u),
                _ => RawScalar::Null,
            },
        }
    }

    pub(super) fn kind(&self) -> &'static str {
        match self {
            RawScalar::Null => "null",
            RawScalar::Default => "default",
            RawScalar::Bool(_) => "boolean",
            RawScalar::Long(_) => "long",
            RawScalar::Float(_) => "double",
            RawScalar::Text(_) | RawScalar::OwnedText(_) => "text",
            RawScalar::Timestamp(_) | RawScalar::TimestampTz(_) | RawScalar::Date(_) => "timestamp",
            RawScalar::Numeric(_) => "numeric",
            RawScalar::Uuid(_) => "uuid",
        }
    }

    pub(super) fn as_str(&self) -> Option<&str> {
        match self {
            RawScalar::Text(s) => Some(s),
            RawScalar::OwnedText(s) => Some(s.as_str()),
            _ => None,
        }
    }

    /// Text rendering matching `Value::to_text` (used when a non-text
    /// scalar lands in a symbol/text column, as the old cast path did).
    pub(super) fn to_text_string(&self) -> String {
        match self {
            RawScalar::Null | RawScalar::Default => String::new(),
            RawScalar::Bool(b) => if *b { "t" } else { "f" }.to_string(),
            RawScalar::Long(v) => v.to_string(),
            RawScalar::Float(f) => format_float(*f),
            RawScalar::Timestamp(ns) | RawScalar::TimestampTz(ns) | RawScalar::Date(ns) => {
                format_timestamp_ns(*ns)
            }
            RawScalar::Text(s) => (*s).to_string(),
            RawScalar::OwnedText(s) => s.clone(),
            RawScalar::Numeric(d) => d.to_display_string(),
            RawScalar::Uuid(u) => u.to_string(),
        }
    }
}

/// Materialise a column default as an owned scalar for omission
/// fill (design §4.1). Symbol defaults own their text.
fn default_raw_scalar(default: &ColumnDefault) -> RawScalar<'static> {
    match default {
        ColumnDefault::Bool(b) => RawScalar::Bool(*b),
        ColumnDefault::Short(n) => RawScalar::Long(*n as i64),
        ColumnDefault::Int(n) => RawScalar::Long(*n as i64),
        ColumnDefault::Long(n) => RawScalar::Long(*n),
        ColumnDefault::Real(f) => RawScalar::Float(*f as f64),
        ColumnDefault::Float(f) => RawScalar::Float(*f),
        ColumnDefault::Timestamp(ns) => RawScalar::Timestamp(*ns),
        ColumnDefault::Symbol(s) => RawScalar::OwnedText(s.clone()),
        ColumnDefault::Numeric(d) => RawScalar::Numeric(d.clone()),
        ColumnDefault::Uuid(u) => RawScalar::Uuid(*u),
        // Serial defaults are allocated by `PartitionedColumns::push_row`
        // with the leader's sequence allocator; this fallback is never
        // used for a serial column (it could become a timestamp only if a
        // serial type were designated, which is impossible).
        ColumnDefault::NextVal(_) => RawScalar::Null,
    }
}

/// [`empty_column`] for a full column definition: picks the numeric
/// tier from the typmod (precision ≤ 18 → 8-byte coefficients).
pub(crate) fn empty_column_for_def(def: &ColumnDef) -> ColumnData {
    if def.ty == ColumnType::Numeric {
        if def.is_variable_numeric() {
            return ColumnData::NumericVar(Vec::new());
        }
        return match def.precision() {
            Some(p) if p >= 19 => ColumnData::Numeric16(Vec::new()),
            _ => ColumnData::Numeric8(Vec::new()),
        };
    }
    empty_column(def.ty)
}

/// Exact-decimal view of an ingest scalar (`None` for SQL NULL).
/// Text parses per PG `numeric_in`; bool/timestamp are type errors.
pub(super) fn raw_to_decimal(v: &RawScalar<'_>) -> Result<Option<Decimal>> {
    Ok(match v {
        RawScalar::Null => None,
        RawScalar::Default => {
            return Err(Error::TypeError(
                "DEFAULT is not a numeric value (only valid in INSERT VALUES)".into(),
            ))
        }
        RawScalar::Long(n) => Some(Decimal::from_i64(*n)),
        RawScalar::Float(f) => Some(Decimal::from_f64(*f)),
        RawScalar::Numeric(d) => Some(d.clone()),
        RawScalar::Text(_) | RawScalar::OwnedText(_) => {
            Some(Decimal::parse(v.as_str().unwrap_or_default())?)
        }
        RawScalar::Bool(_) => {
            return Err(Error::TypeError(
                "cannot insert boolean into NUMERIC column".into(),
            ))
        }
        RawScalar::Timestamp(_) | RawScalar::TimestampTz(_) | RawScalar::Date(_) => {
            return Err(Error::TypeError(
                "cannot insert timestamp into NUMERIC column".into(),
            ))
        }
        RawScalar::Uuid(_) => {
            return Err(Error::TypeError(
                "cannot insert uuid into NUMERIC column".into(),
            ))
        }
    })
}

pub(super) fn column_len(col: &ColumnData) -> usize {
    match col {
        ColumnData::Bool(v) => v.len(),
        ColumnData::Short(v) => v.len(),
        ColumnData::Int(v) => v.len(),
        ColumnData::Long(v) => v.len(),
        ColumnData::Real(v) => v.len(),
        ColumnData::Float(v) => v.len(),
        ColumnData::SymbolStr(v) => v.len(),
        ColumnData::Symbol(v) => v.len(),
        ColumnData::Timestamp(v) => v.len(),
        ColumnData::Numeric8(v) => v.len(),
        ColumnData::Numeric16(v) => v.len(),
        ColumnData::NumericVar(v) => v.len(),
        ColumnData::Uuid(v) => v.len(),
    }
}

/// Resolve a column's declared default into a concrete scalar.
/// Serial defaults are allocated from the leader's sequence allocator
/// here (the same place untargeted columns are filled), so an explicit
/// `DEFAULT` cell consumes a sequence value exactly like an omission.
/// A free function over disjoint fields keeps `push_row`'s mutable
/// borrow of `by_date` intact.
pub(super) fn resolve_default_scalar(
    schema: &[ColumnDef],
    sequences: Option<&Arc<SequenceAllocator>>,
    idx: usize,
) -> Result<Option<RawScalar<'static>>> {
    let def = match schema.get(idx) {
        Some(def) => def,
        None => return Ok(None),
    };
    match &def.default {
        Some(ColumnDefault::NextVal(seq_id)) => match sequences {
            Some(alloc) => Ok(Some(RawScalar::Long(alloc.next_value(*seq_id, def.ty)?))),
            // Unit-test scratch builders have no allocator; production
            // builders always carry the engine's allocator.
            None => Ok(Some(RawScalar::Null)),
        },
        other => Ok(other.as_ref().map(default_raw_scalar).map(|s| {
            // a frozen `ColumnDefault::Timestamp` already holds
            // target-storage ns (converted at DDL by `push_typed`), so
            // re-tag it by the target kind — `push_typed`'s cast then
            // stays the identity instead of re-reading an instant as
            // wall time (or vice versa).
            match s {
                RawScalar::Timestamp(ns) if def.is_timestamptz() => RawScalar::TimestampTz(ns),
                RawScalar::Timestamp(ns) if def.is_date() => RawScalar::Date(ns),
                other => other,
            }
        })),
    }
}

/// Owned counterpart of `RawScalar::from_value` for computed
/// VOLATILE DEFAULT / GENERATED values that must outlive a local.
pub(super) fn value_to_owned_scalar(v: Value) -> RawScalar<'static> {
    match v {
        Value::Null => RawScalar::Null,
        Value::Bool(b) => RawScalar::Bool(b),
        Value::Long(n) => RawScalar::Long(n),
        Value::Float(f) => RawScalar::Float(f),
        Value::Text(s) => RawScalar::OwnedText(s),
        Value::Timestamp(ns) | Value::Time(ns) => RawScalar::Timestamp(ns),
        Value::TimestampTz(ns) => RawScalar::TimestampTz(ns),
        Value::Date(ns) => RawScalar::Date(ns),
        Value::Interval(iv) => RawScalar::OwnedText(super::super::tz::format_interval_postgres(iv)),
        Value::Numeric(d) => RawScalar::Numeric(d),
        Value::Uuid(u) => RawScalar::Uuid(u),
    }
}

pub(super) fn slice_columns_range(
    columns: &[ColumnData],
    start: usize,
    end: usize,
) -> Vec<ColumnData> {
    columns
        .iter()
        .map(|c| match c {
            ColumnData::Bool(v) => ColumnData::Bool(v.get(start..end).unwrap_or(&[]).to_vec()),
            ColumnData::Short(v) => ColumnData::Short(v.get(start..end).unwrap_or(&[]).to_vec()),
            ColumnData::Int(v) => ColumnData::Int(v.get(start..end).unwrap_or(&[]).to_vec()),
            ColumnData::Real(v) => ColumnData::Real(v.get(start..end).unwrap_or(&[]).to_vec()),
            ColumnData::Long(v) => ColumnData::Long(v.get(start..end).unwrap_or(&[]).to_vec()),
            ColumnData::Float(v) => ColumnData::Float(v.get(start..end).unwrap_or(&[]).to_vec()),
            ColumnData::Symbol(v) => ColumnData::Symbol(v.get(start..end).unwrap_or(&[]).to_vec()),
            ColumnData::SymbolStr(v) => {
                ColumnData::SymbolStr(v.get(start..end).unwrap_or(&[]).to_vec())
            }
            ColumnData::Timestamp(v) => {
                ColumnData::Timestamp(v.get(start..end).unwrap_or(&[]).to_vec())
            }
            ColumnData::Numeric8(v) => {
                ColumnData::Numeric8(v.get(start..end).unwrap_or(&[]).to_vec())
            }
            ColumnData::Numeric16(v) => {
                ColumnData::Numeric16(v.get(start..end).unwrap_or(&[]).to_vec())
            }
            ColumnData::NumericVar(v) => {
                ColumnData::NumericVar(v.get(start..end).unwrap_or(&[]).to_vec())
            }
            ColumnData::Uuid(v) => ColumnData::Uuid(v.get(start..end).unwrap_or(&[]).to_vec()),
        })
        .collect()
}

/// Value of column `idx` at local row `li` of a mutation chunk.
pub(super) fn chunk_value_at(
    chunk: &ChunkView<'_>,
    schema: &[ColumnDef],
    idx: usize,
    li: usize,
    dict: &SymSnapshot,
) -> Result<Value> {
    match chunk.slices.get(idx).and_then(|s| s.as_ref()) {
        Some(ChunkCol::Storage(slice)) => Ok(slice_value_at(*slice, li, dict, &schema[idx])),
        Some(_) => Ok(chunk.column_vector(idx)?.get_value(li, dict)),
        None => Err(Error::UnknownColumn(format!("column index {idx}"))),
    }
}

/// Convert one decoded bind parameter (+ client OID hint) to a raw
/// scalar, mirroring `pg_compat::value_to_ast_expr` + `cast_scalar`.
pub(crate) fn param_value_to_raw(value: &Value, hint: Option<u32>) -> Result<RawScalar<'static>> {
    const OID_BOOL: u32 = 16;
    const OID_INT: [u32; 4] = [21, 23, 20, 26];
    const OID_FLOAT: [u32; 2] = [700, 701];
    const OID_TEXT: [u32; 5] = [25, 1043, 1042, 19, 18];
    const OID_TS: [u32; 3] = [1114, 1184, 1082];
    const OID_TIMESTAMPTZ: u32 = 1184;
    const OID_DATE: u32 = 1082;
    const OID_TIME: u32 = 1083;
    Ok(match value {
        Value::Null => RawScalar::Null,
        Value::Bool(b) => RawScalar::Bool(*b),
        Value::Long(n) => {
            if matches!(hint, Some(o) if OID_TEXT.contains(&o)) {
                RawScalar::OwnedText(n.to_string())
            } else {
                RawScalar::Long(*n)
            }
        }
        Value::Float(f) => {
            if matches!(hint, Some(o) if OID_TEXT.contains(&o)) {
                RawScalar::OwnedText(format_float(*f))
            } else {
                RawScalar::Float(*f)
            }
        }
        Value::Text(s) => {
            if hint == Some(OID_TIMESTAMPTZ) {
                // Offset-less text into a timestamptz parameter reads
                // in the session zone, as PostgreSQL.
                RawScalar::TimestampTz(parse_timestamptz_ns(s, super::super::tz::current_zone())?)
            } else if hint == Some(OID_DATE) {
                RawScalar::Date(parse_date_ns(s)?)
            } else if hint == Some(OID_TIME) {
                RawScalar::Timestamp(parse_time_ns(s)?)
            } else if matches!(hint, Some(o) if OID_TS.contains(&o)) {
                RawScalar::Timestamp(parse_timestamp_ns(s)?)
            } else if matches!(hint, Some(o) if OID_INT.contains(&o)) {
                RawScalar::Long(s.trim().parse::<i64>().map_err(|_| {
                    Error::TypeError(format!("invalid long literal: {:?}", s.trim()))
                })?)
            } else if matches!(hint, Some(o) if OID_FLOAT.contains(&o)) {
                RawScalar::Float(s.trim().parse::<f64>().map_err(|_| {
                    Error::TypeError(format!("invalid double literal: {:?}", s.trim()))
                })?)
            } else if hint == Some(1700) {
                RawScalar::Numeric(Decimal::parse(s.trim())?)
            } else if hint == Some(2950) {
                RawScalar::Uuid(crate::uuid::Uuid::parse(s.trim())?.checked()?)
            } else if hint == Some(OID_BOOL) {
                match parse_bool_text(s) {
                    Some(b) => RawScalar::Bool(b),
                    None => {
                        return Err(Error::TypeError(format!(
                            "invalid boolean literal: {:?}",
                            s.trim().to_ascii_lowercase()
                        )))
                    }
                }
            } else {
                RawScalar::OwnedText(s.clone())
            }
        }
        Value::Timestamp(ns) => RawScalar::Timestamp(*ns),
        // keep the decoded kind — this is the fix for the
        // fast INSERT / executemany path: a naive TIMESTAMP param
        // (OID 1114, binary or inferred) is wall time, a TIMESTAMPTZ
        // param (OID 1184) is an instant, a DATE is a calendar day.
        Value::Date(ns) => RawScalar::Date(*ns),
        Value::Time(ns) => RawScalar::Timestamp(*ns),
        Value::TimestampTz(ns) => RawScalar::TimestampTz(*ns),
        Value::Interval(iv) => RawScalar::OwnedText(crate::sql::tz::format_interval_postgres(*iv)),
        Value::Numeric(d) => RawScalar::Numeric(d.clone()),
        Value::Uuid(u) => RawScalar::Uuid(*u),
    })
}

/// Resolve one deferred numeric literal now that its target type is
/// known. Cast operands are always resolved to `Decimal` so an explicit
/// `::numeric` / `::float` keeps exact N5 semantics.
pub(super) fn resolve_fast_value(value: &mut FastValue, ty: Option<ColumnType>) -> Result<()> {
    match value {
        FastValue::Number(raw) => {
            // A bare numeric literal is `numeric` in PostgreSQL, so a
            // negative zero is unsigned by the time it reaches a DOUBLE
            // column (`INSERT... VALUES (-0.0)` stores +0.0; verified
            // against PG 18.7). `float_number`/`Decimal::parse` both
            // canonicalise the zero sign, matching that cast.
            let resolved = match ty {
                Some(ColumnType::Float) | Some(ColumnType::Real) => {
                    match FastCursor::float_number(raw) {
                        Some(f) => FastValue::Float(f),
                        // Exotic literal the numeric path would
                        // reject: let `Decimal::parse` give the same
                        // error.
                        None => FastValue::Numeric(Decimal::parse(raw)?),
                    }
                }
                _ => FastValue::Numeric(Decimal::parse(raw)?),
            };
            *value = resolved;
        }
        FastValue::Cast(inner, _) => resolve_fast_value(inner, None)?,
        _ => {}
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Partition pruning
// ---------------------------------------------------------------------------

/// Constant value of a planned expression, if it has no column references
/// (used for pruning bounds and the unknown-symbol shortcut).
pub(crate) fn const_value(expr: &Expr, dict: &SymSnapshot, now_ns: i64) -> Option<Value> {
    eval_group_expr(expr, &[], &[], &[], dict, now_ns).ok()
}

pub(super) fn float_value(f: f64) -> Value {
    // Computed results carry genuine NaN (PostgreSQL semantics); only
    // storage slices use NaN as their NULL sentinel.
    Value::Float(f)
}

/// Exact-decimal view of an aggregate input value.
pub(super) fn value_to_decimal(value: &Value) -> Result<Decimal> {
    Ok(match value {
        Value::Long(x) => Decimal::from_i64(*x),
        Value::Float(f) => Decimal::from_f64(*f),
        Value::Numeric(d) => d.clone(),
        _ => return Err(Error::TypeError("expected a numeric value".into())),
    })
}

pub(super) fn float_value_to_i128(f: f64) -> Result<i128> {
    if !f.is_finite() {
        return Err(Error::TypeError(format!(
            "cannot accumulate non-finite double {f} in an integer aggregate"
        )));
    }
    Ok(f.trunc() as i128)
}

/// Key values reconstructed from a `GroupKey::Vals` rep whose
/// producer left `key_values` empty (round 3, #226: the
/// single-TEXT-dense path). Only exactly-invertible Text/Null reps
/// qualify; anything else returns `None` and the caller keeps the
/// meta's (empty) key values, matching the pre-existing behaviour
/// for every other producer.
pub(super) fn rep_key_values(rep: &GroupKey) -> Option<Vec<Value>> {
    match rep {
        GroupKey::Vals(vals) => {
            let mut out = Vec::with_capacity(vals.len());
            for v in vals {
                out.push(match v {
                    KeyVal::Text(s) => Value::Text(s.clone()),
                    KeyVal::Null => Value::Null,
                    _ => return None,
                });
            }
            Some(out)
        }
        _ => None,
    }
}

pub(super) fn sym_slot_key_values(slot: usize, dict_len: usize, dict: &SymSnapshot) -> Vec<Value> {
    if slot == dict_len {
        vec![Value::Null]
    } else {
        vec![dict
            .get_str(slot as u32)
            .map_or(Value::Null, |s| Value::Text(s.to_string()))]
    }
}

/// `Vector::get_value` with a one-entry run memo for symbol
/// scalars (Phase 7d item 5): resolving a symbol id takes two
/// RwLock read locks in the dictionary arena per call, and result
/// columns are typically constant or long runs of one id (a
/// filtered symbol, a clustered slice), so consecutive repeats
/// reuse the previous string instead of re-locking. The memo is a
/// plain local slot — no cross-query state.
pub(super) fn get_value_run_memo(
    v: &Vector<'_>,
    i: usize,
    dict: &SymSnapshot,
    slot: &mut Option<(u32, Value)>,
) -> Value {
    match v.get_scalar(i, dict) {
        ScalarRef::Symbol(idx) => {
            if let Some((id, val)) = slot.as_ref() {
                if *id == idx {
                    return val.clone();
                }
            }
            let val = dict.get(idx).map_or(Value::Null, Value::Text);
            *slot = Some((idx, val.clone()));
            val
        }
        s => s.to_value(dict),
    }
}

/// Copy rows `[start, start+n)` of `rs` into a standalone `ResultSet`.
/// The pending batch is index-addressed (never drained from the front):
/// `Vec::drain(..n)` would shift the whole remaining batch on every
/// emitted chunk and dominated large scans.
pub(super) fn clone_result_slice(rs: &ResultSet, start: usize, n: usize) -> ResultSet {
    use crate::ResultColumn as RC;
    let end = start.saturating_add(n).min(rs.row_count());
    let columns = rs
        .columns
        .iter()
        .map(|col| match col {
            RC::Bool(v) => RC::Bool(v[start..end].to_vec()),
            RC::Short(v) => RC::Short(v[start..end].to_vec()),
            RC::Int(v) => RC::Int(v[start..end].to_vec()),
            RC::Long(v) => RC::Long(v[start..end].to_vec()),
            RC::Real(v) => RC::Real(v[start..end].to_vec()),
            RC::Float(v) => RC::Float(v[start..end].to_vec()),
            RC::Timestamp(v) => RC::Timestamp(v[start..end].to_vec()),
            RC::Date(v) => RC::Date(v[start..end].to_vec()),
            RC::Time(v) => RC::Time(v[start..end].to_vec()),
            RC::TimestampTz(v) => RC::TimestampTz(v[start..end].to_vec()),
            RC::Interval(v) => RC::Interval(v[start..end].to_vec()),
            RC::Numeric(v) => RC::Numeric(v[start..end].to_vec()),
            RC::Uuid(v) => RC::Uuid(v[start..end].to_vec()),
            RC::Text(v) => RC::Text(v[start..end].to_vec()),
            RC::Symbol { ids, symbols, len } => RC::Symbol {
                ids: ids[start..end].to_vec(),
                symbols: symbols.clone(),
                len: *len,
            },
        })
        .collect();
    ResultSet {
        column_names: rs.column_names.clone(),
        columns,
        column_types: rs.column_types.clone(),
        column_oids: rs.column_oids.clone(),
    }
}

/// Approximate retained bytes of one value buffered by a collecting
/// aggregate. `median` and the ordered-set percentiles keep one `Value`
/// per non-NULL input row (rather than a fixed-size accumulator), so a
/// single-group query over a large table must charge that collection to
/// the statement's memory budget — otherwise it ignores
/// `esuyo_query_memory_limit` and can exhaust the server (review F1).
/// 48 bytes is conservative: `Value` is at most 32 bytes inline and
/// `Vec` growth/heap overhead is not otherwise counted.
pub(super) const COLLECTED_VALUE_BYTES: u64 = 48;

/// Rough retained bytes of one column, for the memory guard. Fixed
/// per-cell costs are used for text (no per-row string scan) — the
/// guard is deliberately conservative, not an allocator trace.
pub(super) fn estimated_column_bytes(col: &ResultColumn) -> u64 {
    let n = col.len() as u64;
    let per = match col {
        ResultColumn::Bool(_) => 2,
        ResultColumn::Short(_) => 4,
        ResultColumn::Int(_) => 8,
        ResultColumn::Long(_)
        | ResultColumn::Timestamp(_)
        | ResultColumn::Date(_)
        | ResultColumn::Time(_)
        | ResultColumn::TimestampTz(_) => 16,
        ResultColumn::Interval(_) => 40,
        ResultColumn::Real(_) => 8,
        ResultColumn::Float(_) => 16,
        ResultColumn::Numeric(_) => 32,
        ResultColumn::Text(_) => 64,
        ResultColumn::Symbol { .. } => 8,
        ResultColumn::Uuid(_) => 24,
    };
    n.saturating_mul(per)
}

/// Convert up to `n` elements of a relation column slice in
/// `CHUNK_ROWS` units, observing the cancel token between units. The
/// derived-table fast path (`try_plain_relation_result`) used to do a
/// single O(n) `collect()` per column with no token at all, so a
/// cancel arriving during that conversion returned the full result.
pub(super) fn convert_slice_checked<T, U, F>(
    src: &[T],
    n: usize,
    cancel: Option<&CancelToken>,
    mut f: F,
) -> Result<Vec<U>>
where
    F: FnMut(&T) -> U,
{
    let src = &src[..n.min(src.len())];
    let mut out = Vec::with_capacity(src.len());
    for chunk in src.chunks(CHUNK_ROWS) {
        check_token(cancel)?;
        for x in chunk {
            out.push(f(x));
        }
    }
    check_token(cancel)?;
    Ok(out)
}

/// Fault in the page holding element `pos` of a column slice
/// (Phase 7d item 5, LATEST ON cold): a volatile read the
/// compiler cannot elide. Prefetching slice-tail / winner pages
/// in parallel turns the serial per-symbol page-fault chain of a
/// cold clustered LATEST into overlapped IO; the touch itself is
/// read-only and changes no results.
pub(super) fn touch_slice_at(slice: &ColumnSlice<'_>, pos: usize) {
    let (len, ptr, stride): (usize, *const u8, usize) = match slice {
        ColumnSlice::Bool(v) => (v.len(), v.as_ptr().cast::<u8>(), std::mem::size_of::<u8>()),
        ColumnSlice::Short(v) => (v.len(), v.as_ptr().cast::<u8>(), std::mem::size_of::<i16>()),
        ColumnSlice::Int(v) => (v.len(), v.as_ptr().cast::<u8>(), std::mem::size_of::<i32>()),
        ColumnSlice::Long(v) => (v.len(), v.as_ptr().cast::<u8>(), std::mem::size_of::<i64>()),
        ColumnSlice::Real(v) => (v.len(), v.as_ptr().cast::<u8>(), std::mem::size_of::<f32>()),
        ColumnSlice::Float(v) => (v.len(), v.as_ptr().cast::<u8>(), std::mem::size_of::<f64>()),
        ColumnSlice::Symbol(v) => (v.len(), v.as_ptr().cast::<u8>(), std::mem::size_of::<u32>()),
        ColumnSlice::Timestamp(v) => (v.len(), v.as_ptr().cast::<u8>(), std::mem::size_of::<i64>()),
        ColumnSlice::Numeric8 { coeff, .. } => (
            coeff.len(),
            coeff.as_ptr().cast::<u8>(),
            std::mem::size_of::<i64>(),
        ),
        ColumnSlice::Numeric16 { coeff, .. } => (
            coeff.len(),
            coeff.as_ptr().cast::<u8>(),
            std::mem::size_of::<i128>(),
        ),
        // No zero-copy stride: prefetch is a no-op for the var tier.
        ColumnSlice::NumericVar { .. } | ColumnSlice::TextVar { .. } => {
            (0, std::ptr::NonNull::<u8>::dangling().as_ptr(), 1)
        }
        ColumnSlice::Uuid(v) => (v.len(), v.as_ptr().cast::<u8>(), 16),
    };
    if pos < len {
        // SAFETY: `pos` is in bounds for the borrowed slice, so
        // the computed offset stays inside the same allocation.
        unsafe {
            std::hint::black_box(std::ptr::read_volatile(ptr.add(pos * stride)));
        }
    }
}

/// Literal for a rewritten scalar-subquery value, cast when its runtime
/// kind does not already match the planned type.
pub(super) fn literal_for_type(value: Value, ty: SqlType) -> Expr {
    if value.is_null() {
        // Preserve the planned type: a bare NULL literal types as
        // `unknown` (varchar on the wire), but `(SELECT int_col...)`
        // must report int4 even when the value is NULL.
        return if ty == SqlType::Null {
            Expr::Literal(Value::Null)
        } else {
            Expr::Cast {
                expr: Box::new(Expr::Literal(Value::Null)),
                target: ty,
            }
        };
    }
    let fits = matches!(
        (ty, &value),
        (SqlType::Bool, Value::Bool(_))
            | (SqlType::Long, Value::Long(_))
            | (SqlType::Float, Value::Float(_))
            | (SqlType::Text, Value::Text(_))
            | (SqlType::Symbol, Value::Text(_))
            | (SqlType::TypedText(_, _), Value::Text(_))
            | (SqlType::Timestamp, Value::Timestamp(_))
            | (SqlType::Null, _)
    );
    if fits {
        Expr::Literal(value)
    } else {
        Expr::Cast {
            expr: Box::new(Expr::Literal(value)),
            target: ty,
        }
    }
}

pub(super) fn value_to_ts(v: &Value) -> Option<i64> {
    match v {
        Value::Timestamp(ns) => Some(*ns),
        Value::Long(x) => Some(*x),
        Value::Text(t) => parse_timestamp_ns(t).ok(),
        _ => None,
    }
}

/// Push the `pos`-th value of a storage slice onto a relation column.
pub(super) fn push_slice_at(col: &mut RelCol, slice: &ColumnSlice<'_>, pos: usize) {
    match (&mut *col, slice) {
        (RelCol::Bool(out), ColumnSlice::Bool(v)) => {
            out.push(v.get(pos).and_then(|&b| crate::types::bool_from_stored(b)))
        }
        (RelCol::Long(out), ColumnSlice::Long(v)) => {
            out.push(v.get(pos).copied().unwrap_or(LONG_NULL))
        }
        (RelCol::Long(out), ColumnSlice::Short(v)) => {
            out.push(v.get(pos).map(|&x| widen_short(x)).unwrap_or(LONG_NULL))
        }
        (RelCol::Long(out), ColumnSlice::Int(v)) => {
            out.push(v.get(pos).map(|&x| widen_int(x)).unwrap_or(LONG_NULL))
        }
        (RelCol::Float(out), ColumnSlice::Float(v)) => out.push(
            v.get(pos)
                .map(|&x| storage_float_to_rel(x))
                .unwrap_or(f64::NAN),
        ),
        (RelCol::Float(out), ColumnSlice::Real(v)) => out.push(
            v.get(pos)
                .map(|&x| storage_float_to_rel(x as f64))
                .unwrap_or(f64::NAN),
        ),
        (RelCol::Symbol(out), ColumnSlice::Symbol(v)) => {
            out.push(v.get(pos).copied().unwrap_or(SYMBOL_NULL))
        }
        (RelCol::Timestamp(out), ColumnSlice::Timestamp(v)) => {
            out.push(v.get(pos).copied().unwrap_or(i64::MIN))
        }
        (RelCol::Numeric(out), ColumnSlice::Numeric8 { coeff, scale }) => out.push(
            coeff
                .get(pos)
                .and_then(|&x| (x != NUMERIC8_NULL).then(|| Decimal::from_coeff8(x, *scale))),
        ),
        (RelCol::Numeric(out), ColumnSlice::Numeric16 { coeff, scale }) => out.push(
            coeff
                .get(pos)
                .and_then(|&x| (x != NUMERIC16_NULL).then(|| Decimal::from_coeff16(x, *scale))),
        ),
        (RelCol::Numeric(out), ColumnSlice::NumericVar { offsets, blob }) => {
            out.push(var_decimal_at(offsets, blob, pos))
        }
        (RelCol::Uuid(out), ColumnSlice::Uuid(v)) => out.push(
            v.get(pos)
                .copied()
                .and_then(|u| (!u.is_null()).then_some(u)),
        ),
        _ => col.extend_nulls(1),
    }
}
