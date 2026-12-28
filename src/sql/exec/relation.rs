use super::*;

/// Compare two sort keys under one `ORDER BY` item.
pub(super) fn compare_key(
    a: &Value,
    b: &Value,
    item: &OrderItem,
    dict: &SymSnapshot,
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let nulls_first = item.nulls_first.unwrap_or(item.desc);
    match (a.is_null(), b.is_null()) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            let ord = compare_values(a, b, dict);
            if item.desc {
                ord.reverse()
            } else {
                ord
            }
        }
    }
}

/// Fixed-size packed group key: up to four 64-bit words plus a NULL
/// bitmask and the arity. Single Long/Timestamp/Bool keys hash their
/// value word directly; multi-key grouping packs each key's word here.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct PackedKey {
    pub(super) w: [u64; 4],
    pub(super) nulls: u32,
    pub(super) len: u32,
}

/// Typed group-key column view (mirrors `Vector::get_scalar` null
/// semantics per variant).
pub(super) enum KeyCol<'a> {
    Sym(&'a [u32]),
    I(I64Col<'a>),
    F(F64Col<'a>),
    B(BoolCol<'a>),
    Text(&'a [Option<String>]),
    /// Declared TEXT/VARCHAR storage slice (round 2, #226): group
    /// identity by dictionary-reference target / resolved bytes.
    /// Round 3 (#226): `dense` carries the partition dense ids when
    /// available, grouping exactly like the symbol arm.
    TextVar {
        offsets: &'a [u64],
        blob: &'a [u8],
        dense: Option<crate::types::TextVarDense<'a>>,
    },
    /// Fixed-tier numeric coefficients at the column scale
    /// (`NUMERIC8_NULL` / `NUMERIC16_NULL` are NULL). The scale is
    /// constant per vector, so the coefficient alone is an exact
    /// within-chunk group identity.
    Num8(&'a [i64], i32),
    Num16(&'a [i128], i32),
    /// Materialised exact decimals (`None` is NULL); scales may
    /// vary row to row, so grouping keys on the value-normalised
    /// `(coeff, scale)` pair (see `num_gid_key`).
    NumDec(&'a [Option<Decimal>]),
    Any(&'a Vector<'a>),
}

pub(super) fn key_col<'a>(v: &'a Vector<'a>) -> KeyCol<'a> {
    match v {
        Vector::SymbolSlice(s) => KeyCol::Sym(s),
        Vector::TextVec(s) => KeyCol::Text(s),
        Vector::TextSlice(s) => KeyCol::Text(s),
        Vector::TextVarSlice {
            offsets,
            blob,
            dense,
        } => KeyCol::TextVar {
            offsets,
            blob,
            dense: *dense,
        },
        Vector::Numeric8Slice { coeff, scale } => KeyCol::Num8(coeff, *scale),
        Vector::Numeric16Slice { coeff, scale } => KeyCol::Num16(coeff, *scale),
        Vector::NumericVec(s) => KeyCol::NumDec(s),
        Vector::NumericOptSlice(s) => KeyCol::NumDec(s),
        _ => {
            if let Some(c) = i64_col(v) {
                KeyCol::I(c)
            } else if let Some(c) = f64_col(v) {
                KeyCol::F(c)
            } else if let Some(c) = bool_col(v) {
                KeyCol::B(c)
            } else {
                KeyCol::Any(v)
            }
        }
    }
}

impl KeyCol<'_> {
    /// Packed grouping word for row `i`: `(word, is_null)`. `None` for
    /// text keys, which take the dedicated text path (single key).
    pub(super) fn try_word(&self, i: usize, dict: &SymSnapshot) -> Option<(u64, bool)> {
        match self {
            KeyCol::Sym(s) => match s.get(i) {
                Some(&idx) if canon_symbol(idx, dict) != SYMBOL_NULL => {
                    Some((u64::from(idx), false))
                }
                _ => Some((0, true)),
            },
            KeyCol::I(c) => match c.get(i) {
                Some(v) => Some((v as u64, false)),
                None => Some((0, true)),
            },
            KeyCol::F(c) => match c.get(i) {
                Some(f) => Some((f64_key_word(f), false)),
                None => Some((0, true)),
            },
            KeyCol::B(c) => match c.get(i) {
                Some(b) => Some((u64::from(b), false)),
                None => Some((0, true)),
            },
            // 8-byte-tier coefficients pack losslessly (the column
            // scale is fixed); 16-byte coefficients and materialised
            // decimals decline and use their dedicated single-key /
            // canonical-text paths in `compute_gids`.
            KeyCol::Num8(s, _) => match s.get(i) {
                Some(&v) if v != NUMERIC8_NULL => Some((v as u64, false)),
                _ => Some((0, true)),
            },
            KeyCol::Num16(..) | KeyCol::NumDec(_) => None,
            KeyCol::Text(_) | KeyCol::TextVar { .. } => None,
            KeyCol::Any(v) => match v.get_scalar(i, dict) {
                ScalarRef::Null => Some((0, true)),
                ScalarRef::Long(x) | ScalarRef::Timestamp(x) => Some((x as u64, false)),
                ScalarRef::Float(f) => Some((f64_key_word(f), false)),
                ScalarRef::Bool(b) => Some((u64::from(b), false)),
                ScalarRef::Symbol(idx) => {
                    if canon_symbol(idx, dict) != SYMBOL_NULL {
                        Some((u64::from(idx), false))
                    } else {
                        Some((0, true))
                    }
                }
                ScalarRef::Text(_) => None,
                // Numeric/UUID/interval keys decline the packed-gid fast path.
                ScalarRef::Numeric8(..)
                | ScalarRef::Numeric16(..)
                | ScalarRef::Decimal(_)
                | ScalarRef::Uuid(_)
                | ScalarRef::Interval(_) => None,
            },
        }
    }

    /// Canonical text form of row `i`, used when the key set cannot be
    /// packed (a TEXT or exact-numeric key reached the multi-key path).
    /// Values are type-prefixed so different SQL types cannot collide.
    pub(super) fn key_text(&self, i: usize, dict: &SymSnapshot) -> String {
        match self {
            KeyCol::Sym(s) => match s.get(i) {
                Some(&idx) if canon_symbol(idx, dict) != SYMBOL_NULL => {
                    format!("s:{}", dict.get_str(idx).unwrap_or("<unknown>"))
                }
                _ => "n".to_string(),
            },
            KeyCol::I(c) => c
                .get(i)
                .map_or_else(|| "n".to_string(), |v| format!("i:{v}")),
            KeyCol::F(c) => c
                .get(i)
                .map_or_else(|| "n".to_string(), |v| format!("f:{}", f64_key_word(v))),
            KeyCol::B(c) => c
                .get(i)
                .map_or_else(|| "n".to_string(), |b| format!("b:{b}")),
            KeyCol::Num8(s, scale) => match s.get(i) {
                Some(&v) if v != NUMERIC8_NULL => {
                    format!("d:{}", Decimal::from_coeff8(v, *scale).canonical_key())
                }
                _ => "n".to_string(),
            },
            KeyCol::Num16(s, scale) => match s.get(i) {
                Some(&v) if v != NUMERIC16_NULL => {
                    format!("d:{}", Decimal::from_coeff16(v, *scale).canonical_key())
                }
                _ => "n".to_string(),
            },
            KeyCol::NumDec(s) => match s.get(i) {
                Some(Some(d)) => format!("d:{}", d.canonical_key()),
                _ => "n".to_string(),
            },
            KeyCol::Text(t) => t
                .get(i)
                .and_then(|o| o.as_ref())
                .map_or_else(|| "n".to_string(), |s| format!("t:{s}")),
            KeyCol::TextVar { offsets, blob, .. } => {
                match crate::sql::expr::text_var_scalar_at(offsets, blob, i) {
                    Some(s) => format!("t:{s}"),
                    None => "n".to_string(),
                }
            }
            // Exact numerics key by value, not representation: the
            // `Debug` form would split `1.0` from `1.00` into two
            // groups. Everything else keeps the Debug rendering.
            KeyCol::Any(v) => match v.get_value(i, dict) {
                Value::Numeric(d) => format!("d:{}", d.canonical_key()),
                // Float keys fold -0.0 into 0.0 and every NaN payload
                // into the canonical bits, as the packed paths do;
                // the `Debug` form would split both.
                Value::Float(f) => format!("f:{}", f64_key_word(f)),
                value => format!("v:{value:?}"),
            },
        }
    }
}

pub(super) fn vector_to_result_column(
    v: &Vector<'_>,
    ty: SqlType,
    len: usize,
    dict: &SymSnapshot,
) -> ResultColumn {
    let expected_text = matches!(
        ty,
        SqlType::Symbol | SqlType::Text | SqlType::TypedText(_, _) | SqlType::Null
    );
    let col = match v {
        Vector::Const(value) => {
            let mut col = ResultColumn::empty_for_type(ty);
            col.reserve(len);
            for _ in 0..len {
                // append_value cannot fail for a well-typed const;
                // keep the row alignment whatever happens.
                let _ = col.append_value(value.clone());
            }
            return col;
        }
        Vector::BoolSlice(s) => ResultColumn::Bool(
            s.iter()
                .map(|&b| crate::types::bool_from_stored(b))
                .collect(),
        ),
        Vector::BoolVec(s) => ResultColumn::Bool(s.clone()),
        Vector::BoolOptSlice(s) => ResultColumn::Bool(s.to_vec()),
        Vector::ShortSlice(s) => ResultColumn::Short(
            s.iter()
                .map(|&x| if x == SHORT_NULL { None } else { Some(x) })
                .collect(),
        ),
        Vector::IntSlice(s) => ResultColumn::Int(
            s.iter()
                .map(|&x| if x == INT_NULL { None } else { Some(x) })
                .collect(),
        ),
        Vector::LongSlice(s) => ResultColumn::Long(
            s.iter()
                .map(|&x| if x == LONG_NULL { None } else { Some(x) })
                .collect(),
        ),
        Vector::LongVec(s) => ResultColumn::Long(s.clone()),
        Vector::RealSlice(s) => ResultColumn::Real(
            s.iter()
                .map(|&x| if x.is_nan() { None } else { Some(x) })
                .collect(),
        ),
        Vector::FloatSlice(s) => ResultColumn::Float(
            s.iter()
                .map(|&x| {
                    if rel_float_is_null(x) {
                        None
                    } else {
                        Some(rel_float_read(x))
                    }
                })
                .collect(),
        ),
        Vector::FloatVec(s) => ResultColumn::Float(s.clone()),
        Vector::TimestampSlice(s) => {
            let vals: Vec<Option<i64>> = s
                .iter()
                .map(|&x| if x == i64::MIN { None } else { Some(x) })
                .collect();
            match ty {
                SqlType::Date => ResultColumn::Date(vals),
                SqlType::Time => ResultColumn::Time(vals),
                SqlType::TimestampTz => ResultColumn::TimestampTz(vals),
                _ => ResultColumn::Timestamp(vals),
            }
        }
        Vector::TimestampVec(s) => match ty {
            SqlType::Date => ResultColumn::Date(s.clone()),
            SqlType::Time => ResultColumn::Time(s.clone()),
            SqlType::TimestampTz => ResultColumn::TimestampTz(s.clone()),
            _ => ResultColumn::Timestamp(s.clone()),
        },
        Vector::Numeric8Slice { coeff, scale } => ResultColumn::Numeric(
            coeff
                .iter()
                .map(|&c| (c != NUMERIC8_NULL).then(|| Decimal::from_coeff8(c, *scale)))
                .collect(),
        ),
        Vector::Numeric16Slice { coeff, scale } => ResultColumn::Numeric(
            coeff
                .iter()
                .map(|&c| (c != NUMERIC16_NULL).then(|| Decimal::from_coeff16(c, *scale)))
                .collect(),
        ),
        Vector::NumericVec(s) => ResultColumn::Numeric(s.clone()),
        Vector::NumericOptSlice(s) => ResultColumn::Numeric(s.to_vec()),
        Vector::NumericVar { .. } => ResultColumn::Numeric(
            (0..len)
                .map(|i| match v.get_scalar(i, dict) {
                    ScalarRef::Decimal(d) => Some(d.clone()),
                    _ => None,
                })
                .collect(),
        ),
        Vector::SymbolSlice(s) => symbol_slice_to_column(s, dict),
        Vector::TextVec(s) => ResultColumn::Text(s.clone()),
        Vector::TextSlice(s) => ResultColumn::Text(s.to_vec()),
        Vector::TextVarSlice { offsets, blob, .. } => ResultColumn::Text(
            (0..offsets.len().saturating_sub(1))
                .map(|i| {
                    crate::sql::expr::text_var_scalar_at(offsets, blob, i).map(|s| s.to_string())
                })
                .collect(),
        ),
        Vector::UuidSlice(s) => {
            ResultColumn::Uuid(s.iter().map(|&u| (!u.is_null()).then_some(u)).collect())
        }
        Vector::UuidVec(s) => ResultColumn::Uuid(s.clone()),
        Vector::UuidOptSlice(s) => ResultColumn::Uuid(s.to_vec()),
        Vector::IntervalVec(s) => ResultColumn::Interval(s.clone()),
        Vector::IntervalSlice(s) => ResultColumn::Interval(s.to_vec()),
    };
    let kind_ok = match (&col, ty) {
        (ResultColumn::Bool(_), SqlType::Bool) => true,
        (ResultColumn::Short(_), SqlType::Short) => true,
        (ResultColumn::Int(_), SqlType::Int) => true,
        (ResultColumn::Long(_), SqlType::Long) => true,
        (ResultColumn::Real(_), SqlType::Real) => true,
        (ResultColumn::Float(_), SqlType::Float) => true,
        (ResultColumn::Timestamp(_), SqlType::Timestamp) => true,
        (ResultColumn::Date(_), SqlType::Date) => true,
        (ResultColumn::Time(_), SqlType::Time) => true,
        (ResultColumn::TimestampTz(_), SqlType::TimestampTz) => true,
        (ResultColumn::Interval(_), SqlType::Interval) => true,
        (ResultColumn::Numeric(_), SqlType::Numeric(_)) => true,
        (ResultColumn::Uuid(_), SqlType::Uuid) => true,
        (ResultColumn::Text(_), _) => expected_text,
        (ResultColumn::Symbol { .. }, _) => expected_text,
        _ => false,
    };
    if kind_ok {
        col
    } else {
        // Rare unification fallback: rebuild via values (same
        // conversions as the Entry path's column_append).
        let mut out = ResultColumn::empty_for_type(ty);
        out.reserve(len);
        for i in 0..len {
            let _ = out.append_value(v.get_value(i, dict));
        }
        out
    }
}

/// Keep only `mask`-true rows of a freshly built column (in-place
/// compaction through a fresh vec; only used on filtered chunks).
pub(super) fn compact_result_column(col: &mut ResultColumn, mask: &[bool], kept: usize) {
    match col {
        ResultColumn::Bool(v) => {
            let mut out = Vec::with_capacity(kept);
            for (i, &x) in v.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(x);
                }
            }
            *v = out;
        }
        ResultColumn::Long(v) => {
            let mut out = Vec::with_capacity(kept);
            for (i, &x) in v.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(x);
                }
            }
            *v = out;
        }
        ResultColumn::Short(v) => {
            let mut out = Vec::with_capacity(kept);
            for (i, &x) in v.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(x);
                }
            }
            *v = out;
        }
        ResultColumn::Int(v) => {
            let mut out = Vec::with_capacity(kept);
            for (i, &x) in v.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(x);
                }
            }
            *v = out;
        }
        ResultColumn::Real(v) => {
            let mut out = Vec::with_capacity(kept);
            for (i, &x) in v.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(x);
                }
            }
            *v = out;
        }
        ResultColumn::Float(v) => {
            let mut out = Vec::with_capacity(kept);
            for (i, &x) in v.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(x);
                }
            }
            *v = out;
        }
        ResultColumn::Timestamp(v)
        | ResultColumn::Date(v)
        | ResultColumn::Time(v)
        | ResultColumn::TimestampTz(v) => {
            let mut out = Vec::with_capacity(kept);
            for (i, &x) in v.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(x);
                }
            }
            *v = out;
        }
        ResultColumn::Interval(v) => {
            let mut out = Vec::with_capacity(kept);
            for (i, x) in v.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(*x);
                }
            }
            *v = out;
        }
        ResultColumn::Text(v) => {
            let mut out = Vec::with_capacity(kept);
            for (i, x) in v.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(x.clone());
                }
            }
            *v = out;
        }
        ResultColumn::Symbol { ids, .. } => {
            let mut out = Vec::with_capacity(kept);
            for (i, x) in ids.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(*x);
                }
            }
            *ids = out;
        }
        ResultColumn::Numeric(v) => {
            let mut out = Vec::with_capacity(kept);
            for (i, x) in v.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(x.clone());
                }
            }
            *v = out;
        }
        ResultColumn::Uuid(v) => {
            let mut out = Vec::with_capacity(kept);
            for (i, &x) in v.iter().enumerate() {
                if mask.get(i).copied().unwrap_or(false) {
                    out.push(x);
                }
            }
            *v = out;
        }
    }
}

/// Append `src` columns onto `dst` (same projection), moving storage.
pub(super) fn append_result_columns(
    dst: &mut Vec<ResultColumn>,
    src: Vec<ResultColumn>,
) -> Result<()> {
    if dst.is_empty() {
        dst.extend(src);
        return Ok(());
    }
    if dst.len() != src.len() {
        return Err(Error::TypeError(
            "internal: direct chunk column count mismatch".into(),
        ));
    }
    for (d, s) in dst.iter_mut().zip(src) {
        // Symbol destination meeting a text (or differently-watermarked
        // symbol) chunk: fall back to a materialised text column for
        // the merged column rather than dropping unresolvable texts
        // to NULL. Same-query chunks share one snapshot, so this is
        // only a defensive path.
        let symbol_to_text = match (&*d, &s) {
            (
                ResultColumn::Symbol {
                    symbols: sa,
                    len: la,
                    ..
                },
                ResultColumn::Symbol {
                    symbols: sb,
                    len: lb,
                    ..
                },
            ) => !(Arc::ptr_eq(sa, sb) && la == lb),
            (ResultColumn::Symbol { .. }, ResultColumn::Text(_)) => true,
            _ => false,
        };
        if symbol_to_text {
            let old = std::mem::replace(d, ResultColumn::Bool(Vec::new()));
            let mut texts: Vec<Option<String>> = match old {
                ResultColumn::Symbol { ids, symbols, len } => ids
                    .iter()
                    .map(|id| {
                        id.and_then(|i| symbols.get_str_within(i, len))
                            .map(str::to_string)
                    })
                    .collect(),
                _ => unreachable!(),
            };
            match s {
                ResultColumn::Text(b) => texts.extend(b),
                ResultColumn::Symbol { ids, symbols, len } => texts.extend(ids.iter().map(|id| {
                    id.and_then(|i| symbols.get_str_within(i, len))
                        .map(str::to_string)
                })),
                _ => unreachable!(),
            }
            *d = ResultColumn::Text(texts);
            continue;
        }
        match (d, s) {
            (ResultColumn::Bool(a), ResultColumn::Bool(mut b)) => a.append(&mut b),
            (ResultColumn::Short(a), ResultColumn::Short(mut b)) => a.append(&mut b),
            (ResultColumn::Int(a), ResultColumn::Int(mut b)) => a.append(&mut b),
            (ResultColumn::Long(a), ResultColumn::Long(mut b)) => a.append(&mut b),
            (ResultColumn::Real(a), ResultColumn::Real(mut b)) => a.append(&mut b),
            (ResultColumn::Float(a), ResultColumn::Float(mut b)) => a.append(&mut b),
            (ResultColumn::Timestamp(a), ResultColumn::Timestamp(mut b)) => a.append(&mut b),
            (ResultColumn::Date(a), ResultColumn::Date(mut b)) => a.append(&mut b),
            (ResultColumn::Time(a), ResultColumn::Time(mut b)) => a.append(&mut b),
            (ResultColumn::TimestampTz(a), ResultColumn::TimestampTz(mut b)) => a.append(&mut b),
            (ResultColumn::Interval(a), ResultColumn::Interval(mut b)) => a.append(&mut b),
            (ResultColumn::Numeric(a), ResultColumn::Numeric(mut b)) => a.append(&mut b),
            (ResultColumn::Uuid(a), ResultColumn::Uuid(mut b)) => a.append(&mut b),
            (ResultColumn::Text(a), ResultColumn::Text(mut b)) => a.append(&mut b),
            (ResultColumn::Symbol { ids: a, .. }, ResultColumn::Symbol { ids: b, .. }) => {
                a.extend(b)
            }
            (
                ResultColumn::Text(a),
                ResultColumn::Symbol {
                    ids: b,
                    symbols: sb,
                    len: lb,
                },
            ) => {
                for id in b.iter() {
                    a.push(
                        id.and_then(|i| sb.get_str_within(i, lb))
                            .map(str::to_string),
                    );
                }
            }
            _ => {
                return Err(Error::TypeError(
                    "internal: direct chunk column kind mismatch".into(),
                ))
            }
        }
    }
    Ok(())
}

/// Drop `offset` rows from every column and cap at `limit`.
pub(super) fn slice_result_columns(cols: &mut [ResultColumn], offset: usize, limit: Option<usize>) {
    for col in cols.iter_mut() {
        match col {
            ResultColumn::Bool(v) => {
                if offset > 0 {
                    v.drain(0..offset.min(v.len()));
                }
                if let Some(l) = limit {
                    v.truncate(l);
                }
            }
            ResultColumn::Long(v) => {
                if offset > 0 {
                    v.drain(0..offset.min(v.len()));
                }
                if let Some(l) = limit {
                    v.truncate(l);
                }
            }
            ResultColumn::Short(v) => {
                if offset > 0 {
                    v.drain(0..offset.min(v.len()));
                }
                if let Some(l) = limit {
                    v.truncate(l);
                }
            }
            ResultColumn::Int(v) => {
                if offset > 0 {
                    v.drain(0..offset.min(v.len()));
                }
                if let Some(l) = limit {
                    v.truncate(l);
                }
            }
            ResultColumn::Real(v) => {
                if offset > 0 {
                    v.drain(0..offset.min(v.len()));
                }
                if let Some(l) = limit {
                    v.truncate(l);
                }
            }
            ResultColumn::Float(v) => {
                if offset > 0 {
                    v.drain(0..offset.min(v.len()));
                }
                if let Some(l) = limit {
                    v.truncate(l);
                }
            }
            ResultColumn::Timestamp(v)
            | ResultColumn::Date(v)
            | ResultColumn::Time(v)
            | ResultColumn::TimestampTz(v) => {
                if offset > 0 {
                    v.drain(0..offset.min(v.len()));
                }
                if let Some(l) = limit {
                    v.truncate(l);
                }
            }
            ResultColumn::Interval(v) => {
                if offset > 0 {
                    v.drain(0..offset.min(v.len()));
                }
                if let Some(l) = limit {
                    v.truncate(l);
                }
            }
            ResultColumn::Text(v) => {
                if offset > 0 {
                    v.drain(0..offset.min(v.len()));
                }
                if let Some(l) = limit {
                    v.truncate(l);
                }
            }
            ResultColumn::Symbol { ids, .. } => {
                if offset > 0 {
                    ids.drain(0..offset.min(ids.len()));
                }
                if let Some(l) = limit {
                    ids.truncate(l);
                }
            }
            ResultColumn::Numeric(v) => {
                if offset > 0 {
                    v.drain(0..offset.min(v.len()));
                }
                if let Some(l) = limit {
                    v.truncate(l);
                }
            }
            ResultColumn::Uuid(v) => {
                if offset > 0 {
                    v.drain(0..offset.min(v.len()));
                }
                if let Some(l) = limit {
                    v.truncate(l);
                }
            }
        }
    }
}

/// Compare two `DirectKey` cells under one ORDER BY item, mirroring the
/// mixed-column comparison in [`finalize_direct_chunks`] (symbols resolve
/// to borrowed text, so rank-based and text-based comparison agree).
pub(super) fn cmp_direct_key(
    a: &DirectKey,
    b: &DirectKey,
    item: &OrderItem,
    dict: &SymSnapshot,
    dense_parts: &[std::sync::Arc<Vec<Box<[u8]>>>],
) -> std::cmp::Ordering {
    let td_bytes = |cell: &DirectKey| -> Option<Value> {
        match cell {
            DirectKey::TextDense { part, id } => Some(
                id.and_then(|i| {
                    dense_parts
                        .get(*part as usize)
                        .and_then(|d| d.get(i as usize))
                        .and_then(|b| std::str::from_utf8(b).ok())
                        .map(|s| Value::Text(s.to_string()))
                })
                .unwrap_or(Value::Null),
            ),
            _ => None,
        }
    };
    match (a, b) {
        (DirectKey::TextDense { .. }, DirectKey::TextDense { .. }) => {
            let ba = match a {
                DirectKey::TextDense { part, id: Some(id) } => dense_parts
                    .get(*part as usize)
                    .and_then(|d| d.get(*id as usize))
                    .map(|x| &x[..]),
                _ => None,
            };
            let bb = match b {
                DirectKey::TextDense { part, id: Some(id) } => dense_parts
                    .get(*part as usize)
                    .and_then(|d| d.get(*id as usize))
                    .map(|x| &x[..]),
                _ => None,
            };
            cmp_ordered_opt(ba, bb, item)
        }
        (DirectKey::TextDense { .. }, DirectKey::Val(vb)) => {
            compare_key(&td_bytes(a).expect("textdense"), vb, item, dict)
        }
        (DirectKey::Val(va), DirectKey::TextDense { .. }) => {
            compare_key(va, &td_bytes(b).expect("textdense"), item, dict)
        }
        (DirectKey::TextDense { .. }, DirectKey::Sym(ib)) => {
            let vb = ib
                .and_then(|i| dict.get_str(i))
                .map_or(Value::Null, |s| Value::Text(s.to_string()));
            compare_key(&td_bytes(a).expect("textdense"), &vb, item, dict)
        }
        (DirectKey::Sym(ia), DirectKey::TextDense { .. }) => {
            let va = ia
                .and_then(|i| dict.get_str(i))
                .map_or(Value::Null, |s| Value::Text(s.to_string()));
            compare_key(&va, &td_bytes(b).expect("textdense"), item, dict)
        }
        (DirectKey::Val(va), DirectKey::Val(vb)) => compare_key(va, vb, item, dict),
        (DirectKey::Sym(ia), DirectKey::Sym(ib)) => cmp_ordered_opt(
            ia.and_then(|i| dict.get_str(i)),
            ib.and_then(|i| dict.get_str(i)),
            item,
        ),
        (DirectKey::Sym(ia), DirectKey::Val(vb)) => {
            let va = ia
                .and_then(|i| dict.get_str(i))
                .map_or(Value::Null, |s| Value::Text(s.to_string()));
            compare_key(&va, vb, item, dict)
        }
        (DirectKey::Val(va), DirectKey::Sym(ib)) => {
            let vb = ib
                .and_then(|i| dict.get_str(i))
                .map_or(Value::Null, |s| Value::Text(s.to_string()));
            compare_key(va, &vb, item, dict)
        }
    }
}

/// One chunk task's output (row mode, generic aggregates, typed aggregates).
pub(super) enum TaskOutput {
    Rows(Vec<Entry>),
    Direct(DirectChunk),
    Agg(AggChunk),
    Typed(TypedChunk),
}

impl TaskOutput {
    /// Conservative retained bytes for this chunk, charged to the
    /// statement's memory budget as soon as the chunk is built.
    pub(super) fn estimated_bytes(&self) -> u64 {
        match self {
            TaskOutput::Rows(entries) => entries
                .iter()
                .map(|e| {
                    (e.values.len() as u64 + e.keys.len() as u64)
                        .saturating_mul(24)
                        .saturating_add(64)
                })
                .sum(),
            TaskOutput::Direct(c) => (c.keys.len() as u64)
                .saturating_mul(16)
                .saturating_add(c.cols.iter().map(estimated_column_bytes).sum()),
            // A group is not a fixed 512 bytes when one of its
            // aggregates collects every input value (median,
            // percentile_*). Charge those buffers too, otherwise a
            // one-group median over 20M rows bypasses the budget.
            TaskOutput::Agg(c) => {
                c.groups
                    .values()
                    .fold((c.groups.len() as u64).saturating_mul(512), |acc, g| {
                        acc.saturating_add(g.states.iter().map(collected_state_bytes).sum::<u64>())
                    })
            }
            // A typed group carries key values plus one accumulator per
            // aggregate. Calibrated against the baseline measurements:
            // 256 per meta and per accumulator keeps a 1M-group result
            // (~750 MB peak) under the 1 GiB default, while a 1M-group
            // merge over 4M rows (~1.4 GB peak) is refused.
            TaskOutput::Typed(c) => (c.metas.len() as u64)
                .saturating_add(c.accs.len() as u64)
                .saturating_mul(256),
        }
    }
}

/// Run a (possibly transformed) plan over a materialised relation.
/// Whether a [`RelCol`] kind converts 1:1 to a result column of
/// declared type `ty` (mirrors the kind checks in
/// [`vector_to_result_column`]).
fn relcol_matches_ty(col: &RelCol, ty: SqlType) -> bool {
    matches!(
        (col, ty),
        (RelCol::Bool(_), SqlType::Bool)
            | (
                RelCol::Long(_),
                SqlType::Long | SqlType::Short | SqlType::Int
            )
            | (RelCol::Float(_), SqlType::Float | SqlType::Real)
            | (RelCol::Timestamp(_), SqlType::Timestamp)
            | (
                RelCol::Symbol(_),
                SqlType::Symbol | SqlType::Text | SqlType::TypedText(_, _) | SqlType::Null
            )
            | (
                RelCol::Text(_),
                SqlType::Symbol | SqlType::Text | SqlType::TypedText(_, _) | SqlType::Null
            )
            | (RelCol::Numeric(_), SqlType::Numeric(_))
            | (RelCol::Uuid(_), SqlType::Uuid)
            | (RelCol::Interval(_), SqlType::Interval)
    )
}

/// Typed [`RelCol`] -> [`ResultColumn`] conversion for
/// [`try_plain_relation_result`]; `Ok(None)` on a kind mismatch.
/// `n` caps the converted prefix (the caller converts only the
/// rows the OFFSET/LIMIT slice can keep, after its keep-all and
/// already-ordered checks over the full relation have passed).
/// Every conversion observes `cancel` per chunk of rows.
fn relcol_to_result_column(
    col: &RelCol,
    ty: SqlType,
    dict: &SymSnapshot,
    n: usize,
    cancel: Option<&CancelToken>,
) -> Result<Option<ResultColumn>> {
    let out =
        match (col, ty) {
            (RelCol::Bool(v), SqlType::Bool) => {
                ResultColumn::Bool(convert_slice_checked(v, n, cancel, |&x| x)?)
            }
            (RelCol::Long(v), SqlType::Long) => {
                ResultColumn::Long(convert_slice_checked(v, n, cancel, |&x| {
                    if x == LONG_NULL {
                        None
                    } else {
                        Some(x)
                    }
                })?)
            }
            (RelCol::Float(v), SqlType::Float) => {
                // Canonical NaN bits = NULL; an escaped computed
                // NaN is a genuine value.
                ResultColumn::Float(convert_slice_checked(v, n, cancel, |&x| {
                    if rel_float_is_null(x) {
                        None
                    } else {
                        Some(rel_float_read(x))
                    }
                })?)
            }
            // Widened materialised columns convert back to the narrow
            // result types (range-checked; out-of-range declines so the
            // caller falls back to the checked generic path).
            (RelCol::Long(v), SqlType::Short) => {
                let mut out = Vec::with_capacity(n.min(v.len()));
                let mut ok = true;
                for chunk in v[..n.min(v.len())].chunks(CHUNK_ROWS) {
                    check_token(cancel)?;
                    for &x in chunk {
                        if x == LONG_NULL {
                            out.push(None);
                        } else if let Ok(y) = checked_short(x) {
                            out.push(Some(y));
                        } else {
                            ok = false;
                            break;
                        }
                    }
                    if !ok {
                        break;
                    }
                }
                if !ok {
                    return Ok(None);
                }
                ResultColumn::Short(out)
            }
            (RelCol::Long(v), SqlType::Int) => {
                let mut out = Vec::with_capacity(n.min(v.len()));
                let mut ok = true;
                for chunk in v[..n.min(v.len())].chunks(CHUNK_ROWS) {
                    check_token(cancel)?;
                    for &x in chunk {
                        if x == LONG_NULL {
                            out.push(None);
                        } else if let Ok(y) = checked_int(x) {
                            out.push(Some(y));
                        } else {
                            ok = false;
                            break;
                        }
                    }
                    if !ok {
                        break;
                    }
                }
                if !ok {
                    return Ok(None);
                }
                ResultColumn::Int(out)
            }
            // The branch side widened f32 results as SqlType::Real (R2
            // parameter typing); keep that arm alongside main's f64 Float.
            (RelCol::Float(v), SqlType::Real) => {
                ResultColumn::Real(convert_slice_checked(v, n, cancel, |&x| {
                    if rel_float_is_null(x) {
                        None
                    } else {
                        Some(rel_float_read(x) as f32)
                    }
                })?)
            }
            (RelCol::Timestamp(v), SqlType::Timestamp) => {
                ResultColumn::Timestamp(convert_slice_checked(v, n, cancel, |&x| {
                    if x == i64::MIN {
                        None
                    } else {
                        Some(x)
                    }
                })?)
            }
            (RelCol::Timestamp(v), SqlType::Date) => {
                ResultColumn::Date(convert_slice_checked(v, n, cancel, |&x| {
                    if x == i64::MIN {
                        None
                    } else {
                        Some(x)
                    }
                })?)
            }
            (RelCol::Timestamp(v), SqlType::Time) => {
                ResultColumn::Time(convert_slice_checked(v, n, cancel, |&x| {
                    if x == i64::MIN {
                        None
                    } else {
                        Some(x)
                    }
                })?)
            }
            (RelCol::Timestamp(v), SqlType::TimestampTz) => {
                ResultColumn::TimestampTz(convert_slice_checked(v, n, cancel, |&x| {
                    if x == i64::MIN {
                        None
                    } else {
                        Some(x)
                    }
                })?)
            }
            // TypedText carries the wire OID/typmod (R6/R7); it is backed
            // by a Symbol/Text column just like the untyped variants.
            (
                RelCol::Symbol(v),
                SqlType::Symbol | SqlType::Text | SqlType::TypedText(_, _) | SqlType::Null,
            ) => {
                ResultColumn::from_symbol_ids(
                    convert_slice_checked(v, n, cancel, |&x| {
                        if x == SYMBOL_NULL {
                            None
                        } else {
                            Some(x)
                        }
                    })?,
                    dict,
                )
            }
            (
                RelCol::Text(v),
                SqlType::Symbol | SqlType::Text | SqlType::TypedText(_, _) | SqlType::Null,
            ) => ResultColumn::Text(convert_slice_checked(v, n, cancel, |s| s.clone())?),
            (RelCol::Numeric(v), SqlType::Numeric(_)) => {
                ResultColumn::Numeric(convert_slice_checked(v, n, cancel, |v| v.clone())?)
            }
            (RelCol::Uuid(v), SqlType::Uuid) => {
                ResultColumn::Uuid(convert_slice_checked(v, n, cancel, |&v| v)?)
            }
            (RelCol::Interval(v), SqlType::Interval) => {
                ResultColumn::Interval(convert_slice_checked(v, n, cancel, |&v| v)?)
            }
            _ => return Ok(None),
        };
    check_token(cancel)?;
    Ok(Some(out))
}

/// Typed [`compare_key`] over two rows of one relation column
/// (same NULL placement and DESC handling).
fn relcol_key_cmp(
    col: &RelCol,
    a: usize,
    b: usize,
    item: &OrderItem,
    dict: &SymSnapshot,
) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    let (a_null, b_null, ord) = match col {
        RelCol::Bool(v) => {
            let va = v.get(a).copied().flatten();
            let vb = v.get(b).copied().flatten();
            (va.is_none(), vb.is_none(), va.cmp(&vb))
        }
        RelCol::Long(v) => {
            let va = v.get(a).copied().filter(|&x| x != LONG_NULL);
            let vb = v.get(b).copied().filter(|&x| x != LONG_NULL);
            (va.is_none(), vb.is_none(), va.cmp(&vb))
        }
        RelCol::Float(v) => {
            let va = v.get(a).copied().filter(|x| !rel_float_is_null(*x));
            let vb = v.get(b).copied().filter(|x| !rel_float_is_null(*x));
            // PostgreSQL ordering: NaN is greater than every
            // non-NaN value and equal to itself (a computed NaN in
            // the column is a value, not a NULL).
            let ord = match (va, vb) {
                (Some(x), Some(y)) => {
                    if x.is_nan() && y.is_nan() {
                        Ordering::Equal
                    } else if x.is_nan() {
                        Ordering::Greater
                    } else if y.is_nan() {
                        Ordering::Less
                    } else {
                        x.partial_cmp(&y).unwrap_or(Ordering::Equal)
                    }
                }
                _ => Ordering::Equal,
            };
            (va.is_none(), vb.is_none(), ord)
        }
        RelCol::Timestamp(v) => {
            let va = v.get(a).copied().filter(|&x| x != i64::MIN);
            let vb = v.get(b).copied().filter(|&x| x != i64::MIN);
            (va.is_none(), vb.is_none(), va.cmp(&vb))
        }
        RelCol::Symbol(v) => {
            let va = v.get(a).copied().filter(|&x| x != SYMBOL_NULL);
            let vb = v.get(b).copied().filter(|&x| x != SYMBOL_NULL);
            let ord = match (va, vb) {
                (Some(x), Some(y)) if x == y => Ordering::Equal,
                (Some(x), Some(y)) => match (dict.get_str(x), dict.get_str(y)) {
                    (Some(sx), Some(sy)) => sx.cmp(sy),
                    _ => x.cmp(&y),
                },
                _ => Ordering::Equal,
            };
            (va.is_none(), vb.is_none(), ord)
        }
        RelCol::Text(v) => {
            let va = v.get(a).and_then(|o| o.as_ref());
            let vb = v.get(b).and_then(|o| o.as_ref());
            let ord = match (va, vb) {
                (Some(x), Some(y)) => x.cmp(y),
                _ => Ordering::Equal,
            };
            (va.is_none(), vb.is_none(), ord)
        }
        RelCol::Numeric(v) => {
            let va = v.get(a).and_then(|o| o.as_ref());
            let vb = v.get(b).and_then(|o| o.as_ref());
            let ord = match (va, vb) {
                (Some(x), Some(y)) => x.cmp(y),
                _ => Ordering::Equal,
            };
            (va.is_none(), vb.is_none(), ord)
        }
        RelCol::Uuid(v) => {
            let va = v.get(a).copied().flatten();
            let vb = v.get(b).copied().flatten();
            (va.is_none(), vb.is_none(), va.cmp(&vb))
        }
        RelCol::Interval(v) => {
            // PostgreSQL interval order is by normalised total
            // (1 month = 30 days, 1 day = 24 hours), #282.
            let va = v.get(a).and_then(|o| o.map(|iv| iv.total_ns_pg()));
            let vb = v.get(b).and_then(|o| o.map(|iv| iv.total_ns_pg()));
            (va.is_none(), vb.is_none(), va.cmp(&vb))
        }
    };
    let nulls_first = item.nulls_first.unwrap_or(item.desc);
    match (a_null, b_null) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            if item.desc {
                ord.reverse()
            } else {
                ord
            }
        }
    }
}

/// Single-key already-ordered check over a typed `i64` slice
/// (Long / Timestamp; both sentinels are `i64::MIN`), replicating
/// [`relcol_key_cmp`] for one key: ordered iff no adjacent pair is
/// strictly greater under the item's NULL placement / DESC.
fn rel_slice_ordered_i64(
    vals: &[i64],
    item: &OrderItem,
    cancel: Option<&CancelToken>,
) -> Result<bool> {
    let nulls_first = item.nulls_first.unwrap_or(item.desc);
    for (pair, w) in vals.windows(2).enumerate() {
        if pair & (CHUNK_ROWS - 1) == 0 {
            check_token(cancel)?;
        }
        let (a, b) = (w[0], w[1]);
        let a_null = a == i64::MIN;
        let b_null = b == i64::MIN;
        match (a_null, b_null) {
            (true, true) => {}
            (true, false) => {
                if !nulls_first {
                    return Ok(false);
                }
            }
            (false, true) => {
                if nulls_first {
                    return Ok(false);
                }
            }
            (false, false) => {
                if item.desc {
                    if b > a {
                        return Ok(false);
                    }
                } else if b < a {
                    return Ok(false);
                }
            }
        }
    }
    Ok(true)
}

/// Float variant of [`rel_slice_ordered_i64`] (NaN = NULL);
/// non-NaN comparison matches [`relcol_key_cmp`]'s `partial_cmp`
/// (including `-0.0 == 0.0`).
fn rel_slice_ordered_f64(
    vals: &[f64],
    item: &OrderItem,
    cancel: Option<&CancelToken>,
) -> Result<bool> {
    let nulls_first = item.nulls_first.unwrap_or(item.desc);
    for (pair, w) in vals.windows(2).enumerate() {
        if pair & (CHUNK_ROWS - 1) == 0 {
            check_token(cancel)?;
        }
        let (a, b) = (w[0], w[1]);
        let a_null = rel_float_is_null(a);
        let b_null = rel_float_is_null(b);
        match (a_null, b_null) {
            (true, true) => {}
            (true, false) => {
                if !nulls_first {
                    return Ok(false);
                }
            }
            (false, true) => {
                if nulls_first {
                    return Ok(false);
                }
            }
            (false, false) => {
                // NaN is the greatest value (PostgreSQL ordering).
                let bad = if a.is_nan() || b.is_nan() {
                    let ord = if a.is_nan() && b.is_nan() {
                        std::cmp::Ordering::Equal
                    } else if a.is_nan() {
                        std::cmp::Ordering::Greater
                    } else {
                        std::cmp::Ordering::Less
                    };
                    if item.desc {
                        ord == std::cmp::Ordering::Less
                    } else {
                        ord == std::cmp::Ordering::Greater
                    }
                } else if item.desc {
                    b > a
                } else {
                    b < a
                };
                if bad {
                    return Ok(false);
                }
            }
        }
    }
    Ok(true)
}

/// Plain-column row-result shortcut over a materialised relation
/// (Phase 7d item 5): when the projection and ORDER BY are plain
/// columns whose kinds convert directly, the WHERE clause keeps
/// every row (pushdown already applied it in the shapes reaching
/// here — verified here, never assumed), and the rows are already
/// in ORDER BY order (one typed adjacent-pair pass, mirroring
/// [`finalize_direct_chunks`]' identity shortcut), build the
/// [`ResultSet`] straight from the relation columns. This skips
/// the per-row `Entry`/`Value` materialisation, ORDER BY key
/// vectors, and the generic sort in `finalize_task_outputs` —
/// the dominant cost of window (Q11) and ASOF-materialised
/// (Q10mat) row results. Any shape mismatch declines (`Ok(None)`)
/// and the caller runs the existing chunk pipeline unchanged.
pub(super) fn try_plain_relation_result(
    plan: &SelectPlan,
    rel: &Relation,
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<Option<ResultSet>> {
    check_token(cancel)?;
    if plan.is_aggregate || plan.distinct || plan.having.is_some() || plan.projection.is_empty() {
        return Ok(None);
    }
    let plain_idx = |e: &Expr| match e {
        Expr::Column { idx, .. } => Some(*idx),
        _ => None,
    };
    let mut proj_idx: Vec<usize> = Vec::with_capacity(plan.projection.len());
    for item in &plan.projection {
        match plain_idx(&item.expr) {
            Some(idx) => proj_idx.push(idx),
            None => return Ok(None),
        }
    }
    let mut order_idx: Vec<usize> = Vec::with_capacity(plan.order_by.len());
    for item in &plan.order_by {
        match plain_idx(&item.expr) {
            Some(idx) => order_idx.push(idx),
            None => return Ok(None),
        }
    }
    for (item, &idx) in plan.projection.iter().zip(&proj_idx) {
        match rel.cols.get(idx) {
            Some(col) if relcol_matches_ty(col, item.expr.ty()) => {}
            _ => return Ok(None),
        }
    }
    for &idx in &order_idx {
        if rel.cols.get(idx).is_none() {
            return Ok(None);
        }
    }
    // WHERE must keep every row; a dropping row declines so the
    // generic path applies the filter with compaction.
    if plan.where_expr.is_some() {
        let mut start = 0;
        while start < rel.len {
            check_token(cancel)?;
            let end = (start + CHUNK_ROWS).min(rel.len);
            let chunk = relation_chunk(rel, start..end, dict, now_ns);
            let mask = where_mask(plan.where_expr.as_ref(), &chunk)?;
            if mask.iter().any(|&k| !k) {
                return Ok(None);
            }
            start = end;
        }
    }
    // Already-ordered check over typed values (identity perm).
    // Single Long/Timestamp/Float key: tight typed slice scan;
    // anything else keeps the generic per-pair `relcol_key_cmp`.
    if !order_idx.is_empty() && rel.len > 1 {
        let mut handled = false;
        if order_idx.len() == 1 {
            let item = &plan.order_by[0];
            match &rel.cols[order_idx[0]] {
                RelCol::Long(v) if v.len() >= rel.len => {
                    handled = true;
                    if !rel_slice_ordered_i64(&v[..rel.len], item, cancel)? {
                        return Ok(None);
                    }
                }
                RelCol::Timestamp(v) if v.len() >= rel.len => {
                    handled = true;
                    if !rel_slice_ordered_i64(&v[..rel.len], item, cancel)? {
                        return Ok(None);
                    }
                }
                RelCol::Float(v) if v.len() >= rel.len => {
                    handled = true;
                    if !rel_slice_ordered_f64(&v[..rel.len], item, cancel)? {
                        return Ok(None);
                    }
                }
                _ => {}
            }
        }
        if !handled {
            for pair in 0..rel.len - 1 {
                if pair % CHUNK_ROWS == 0 {
                    check_token(cancel)?;
                }
                for (oi, &idx) in order_idx.iter().enumerate() {
                    let ord =
                        relcol_key_cmp(&rel.cols[idx], pair, pair + 1, &plan.order_by[oi], dict);
                    if ord == std::cmp::Ordering::Greater {
                        return Ok(None);
                    }
                    if ord != std::cmp::Ordering::Equal {
                        break;
                    }
                }
            }
        }
    }
    // Convert only the prefix the OFFSET/LIMIT slice can keep: the
    // keep-all WHERE and already-ordered checks above ran over the
    // full relation, so the first `take` rows are exactly the rows
    // `slice_result_columns` would retain after a full conversion.
    let take = match plan.limit {
        Some(l) => plan.offset.saturating_add(l).min(rel.len),
        None => rel.len,
    };
    let mut cols: Vec<ResultColumn> = Vec::with_capacity(proj_idx.len());
    for (item, &idx) in plan.projection.iter().zip(&proj_idx) {
        match relcol_to_result_column(&rel.cols[idx], item.expr.ty(), dict, take, cancel)? {
            Some(col) => cols.push(col),
            None => return Ok(None),
        }
    }
    if plan.offset > 0 || plan.limit.is_some() {
        slice_result_columns(&mut cols, plan.offset, plan.limit);
    }
    // Never report success once the deadline/cancel has fired, even
    // if every in-loop check above passed before it expired during
    // the conversion itself.
    check_token(cancel)?;
    Ok(Some(ResultSet {
        column_names: plan.output_names(),
        columns: cols,
        column_types: plan.output_types(),
        column_oids: wire_oids_for_query(&plan.output_names(), &plan.output_types()),
    }))
}

pub(super) fn run_plan_over_relation(
    plan: &SelectPlan,
    rel: &Relation,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<ResultSet> {
    check_token(cancel)?;
    let dict_ref: &SymSnapshot = dict.as_ref();
    if let Some(rs) = try_plain_relation_result(plan, rel, dict_ref, now_ns, cancel)? {
        return Ok(rs);
    }
    let mode = if plan.is_aggregate {
        agg_mode(plan)
    } else {
        AggMode::Generic
    };
    let mut ranges: Vec<std::ops::Range<usize>> = Vec::new();
    let mut start = 0;
    while start < rel.len {
        let end = (start + CHUNK_ROWS).min(rel.len);
        ranges.push(start..end);
        start = end;
    }
    let prof = exec_profile_enabled();
    let t_chunks = prof.then(std::time::Instant::now);
    let stmt_ctx = super::super::stmt_context::StmtContext::capture();
    let collected: Vec<Result<TaskOutput>> = ranges
        .par_iter()
        .map(|range| -> Result<TaskOutput> {
            let _ctx_guard = stmt_ctx.enter();
            check_token(cancel)?;
            let chunk = relation_chunk(rel, range.clone(), dict_ref, now_ns);
            if plan.is_aggregate {
                let fl = FlOrd::for_chunk(plan, &chunk, false, range.start as u64);
                Ok(match mode {
                    AggMode::Typed => TaskOutput::Typed(run_agg_chunk_typed(plan, &chunk, &fl)?),
                    AggMode::Generic => TaskOutput::Agg(run_agg_chunk(plan, &chunk, &fl)?),
                })
            } else if !plan.distinct {
                Ok(TaskOutput::Direct(run_row_chunk_direct(plan, &chunk)?))
            } else {
                Ok(TaskOutput::Rows(run_row_chunk(plan, &chunk)?))
            }
        })
        .collect();
    let outputs: Vec<TaskOutput> = collect_first_error(collected)?;
    if prof {
        crate::log_line!(
            "[exec-profile] relation_chunks ms={:.3} chunks={}",
            t_chunks.map_or(0.0, |t| t.elapsed().as_secs_f64() * 1e3),
            outputs.len()
        );
    }
    finalize_task_outputs(plan, outputs, mode, dict_ref, now_ns, cancel)
}

/// Materialise the plan's base rows (source output or single table),
/// already filtered by `WHERE` (via pushed predicates).
pub(super) fn materialize_base_relation(
    engine: &crate::Engine,
    plan: &SelectPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<Relation> {
    if let Some(src) = &plan.source {
        let needed: std::collections::HashSet<usize> =
            plan.referenced_columns.iter().copied().collect();
        let preds = where_conjuncts(plan);
        return execute_source(engine, src, &needed, &preds, dict, now_ns, stats);
    }
    match &plan.table {
        Some(name) => {
            let needed: std::collections::HashSet<usize> =
                plan.referenced_columns.iter().copied().collect();
            let preds = where_conjuncts(plan);
            materialize_table(engine, name, &needed, &preds, dict, now_ns, stats, None)
        }
        None => Ok(Relation {
            cols: Vec::new(),
            len: 1,
        }),
    }
}

pub(super) fn relcol_from_values(vals: &[Value], ty: SqlType) -> RelCol {
    match ty {
        SqlType::Bool => RelCol::Bool(
            vals.iter()
                .map(|v| match v {
                    Value::Bool(b) => Some(*b),
                    _ => None,
                })
                .collect(),
        ),
        SqlType::Short | SqlType::Int | SqlType::Long | SqlType::Null => RelCol::Long(
            vals.iter()
                .map(|v| match v {
                    Value::Long(x) => *x,
                    Value::Float(f) => *f as i64,
                    // N5: a numeric literal used as e.g. a LEAD/LAG
                    // default against a float/int window must still
                    // convert, not silently become NULL.
                    Value::Numeric(d) => decimal_to_i64_round(d).unwrap_or(LONG_NULL),
                    _ => LONG_NULL,
                })
                .collect(),
        ),
        SqlType::Real => RelCol::Float(
            vals.iter()
                .map(|v| match v {
                    Value::Float(f) => rel_float_store(f64::from(*f as f32)),
                    Value::Long(x) => f64::from(*x as f32),
                    Value::Numeric(d) => rel_float_store(f64::from(d.to_f64() as f32)),
                    _ => f64::NAN,
                })
                .collect(),
        ),
        SqlType::Float => RelCol::Float(
            vals.iter()
                .map(|v| match v {
                    Value::Float(f) => rel_float_store(*f),
                    Value::Long(x) => *x as f64,
                    Value::Numeric(d) => rel_float_store(d.to_f64()),
                    _ => f64::NAN,
                })
                .collect(),
        ),
        SqlType::Timestamp | SqlType::Date | SqlType::Time | SqlType::TimestampTz => {
            RelCol::Timestamp(
                vals.iter()
                    .map(|v| match v {
                        Value::Timestamp(ns)
                        | Value::Date(ns)
                        | Value::Time(ns)
                        | Value::TimestampTz(ns) => *ns,
                        Value::Long(x) => *x,
                        _ => i64::MIN,
                    })
                    .collect(),
            )
        }
        SqlType::Interval => RelCol::Interval(
            vals.iter()
                .map(|v| match v {
                    Value::Interval(iv) => Some(*iv),
                    Value::Null => None,
                    // A text spelling arriving here (bind params and
                    // other text carriers) parses back to the triple
                    // so identity stays interval-typed (#282).
                    Value::Text(s) => crate::sql::tz::parse_interval_full(s),
                    _ => None,
                })
                .collect(),
        ),
        SqlType::Symbol
        | SqlType::Text
        | SqlType::TypedText(_, _)
        | SqlType::Json
        | SqlType::Jsonb
        | SqlType::Array(_) => RelCol::Text(
            vals.iter()
                .map(|v| match v {
                    Value::Text(s) => Some(s.clone()),
                    Value::Null => None,
                    other => other.to_text(),
                })
                .collect(),
        ),
        SqlType::Numeric(_) => RelCol::Numeric(
            vals.iter()
                .map(|v| match v {
                    Value::Numeric(d) => Some(d.clone()),
                    Value::Long(x) => Some(Decimal::from_i64(*x)),
                    Value::Float(f) => Some(Decimal::from_f64(*f)),
                    _ => None,
                })
                .collect(),
        ),
        SqlType::Uuid => RelCol::Uuid(
            vals.iter()
                .map(|v| match v {
                    Value::Uuid(u) => Some(*u),
                    _ => None,
                })
                .collect(),
        ),
    }
}

/// Escaped payload for a *computed* NaN held in a `RelCol::Float`
/// (executor-only sentinel scheme, round-3 fix): relation NULLs
/// use the canonical quiet-NaN bits ([`FLOAT_NULL_BITS`], i.e.
/// plain `f64::NAN`, so every existing NULL-fill site stays
/// correct), while a genuine computed NaN is stored with this
/// payload so readers can tell it from NULL. Storage slices never
/// carry this payload into a relation: load sites normalise any
/// stored NaN to the canonical pattern ([`storage_float_to_rel`]),
/// preserving the accepted parity choice that a *stored* NaN
/// reads as NULL. See the FLOAT-NULL-VS-NAN design notes.
const REL_FLOAT_NAN_BITS: u64 = 0x7ff8_0000_0000_0001;

/// A `RelCol::Float` cell is NULL iff it holds the canonical
/// quiet-NaN bits exactly.
#[inline(always)]
pub(super) fn rel_float_is_null(x: f64) -> bool {
    x.to_bits() == FLOAT_NULL_BITS
}

/// Escape a computed value for storage in a `RelCol::Float`:
/// canonical NaN (what arithmetic produces) becomes the escaped
/// payload; everything else (including other NaN payloads, which
/// can only arrive from genuine computed values) passes through.
#[inline(always)]
pub(super) fn rel_float_store(x: f64) -> f64 {
    if x.to_bits() == FLOAT_NULL_BITS {
        f64::from_bits(REL_FLOAT_NAN_BITS)
    } else {
        x
    }
}

/// Read a `RelCol::Float` cell as a scalar value: NULL cells are
/// filtered by the caller; a genuine NaN (any payload) reads as
/// canonical `f64::NAN`.
#[inline(always)]
pub(super) fn rel_float_read(x: f64) -> f64 {
    if x.is_nan() {
        f64::NAN
    } else {
        x
    }
}

/// A materialised relation: column vectors plus row count.
#[derive(Clone)]
pub(super) struct Relation {
    pub(super) cols: Vec<RelCol>,
    pub(super) len: usize,
}

impl Relation {
    pub(super) fn empty_with_types(types: &[SqlType]) -> Relation {
        Relation {
            cols: types.iter().map(|&t| RelCol::empty_like(t)).collect(),
            len: 0,
        }
    }
}

/// Build a relation from row-wise values with declared types. Symbol
/// outputs become text columns (their ids would not index the query
/// dictionary); `Null`-typed outputs become text columns of NULLs.
pub(super) fn relation_from_rows(rows: &[Vec<Value>], types: &[SqlType]) -> Relation {
    let mut cols: Vec<RelCol> = types.iter().map(|&t| RelCol::empty_like(t)).collect();
    for row in rows {
        for (j, col) in cols.iter_mut().enumerate() {
            let value = row.get(j).cloned().unwrap_or(Value::Null);
            match (col, value) {
                (RelCol::Bool(v), Value::Bool(b)) => v.push(Some(b)),
                (RelCol::Bool(v), _) => v.push(None),
                (RelCol::Long(v), Value::Long(x)) => v.push(x),
                (RelCol::Long(v), Value::Float(f)) => v.push(f.round_ties_even() as i64),
                (RelCol::Long(v), _) => v.push(LONG_NULL),
                (RelCol::Float(v), Value::Float(f)) => v.push(rel_float_store(f)),
                (RelCol::Float(v), Value::Long(x)) => v.push(x as f64),
                (RelCol::Float(v), _) => v.push(f64::NAN),
                (RelCol::Symbol(v), Value::Text(_)) => {
                    // Unreachable: Symbol outputs map to Text below.
                    v.push(SYMBOL_NULL)
                }
                (RelCol::Symbol(v), _) => v.push(SYMBOL_NULL),
                (RelCol::Timestamp(v), Value::Timestamp(ns)) => v.push(ns),
                // DATEs are stored as start-of-day nanoseconds, exactly
                // like TIMESTAMPs (and TIME / TIMESTAMPTZ): without these
                // arms a DATE projected by a derived table / DISTINCT ON
                // rewrite silently became NULL.
                (RelCol::Timestamp(v), Value::Date(ns))
                | (RelCol::Timestamp(v), Value::Time(ns))
                | (RelCol::Timestamp(v), Value::TimestampTz(ns)) => v.push(ns),
                (RelCol::Timestamp(v), Value::Long(x)) => v.push(x),
                (RelCol::Timestamp(v), _) => v.push(i64::MIN),
                (RelCol::Text(v), Value::Text(s)) => v.push(Some(s)),
                (RelCol::Text(v), Value::Null) => v.push(None),
                (RelCol::Text(v), other) => v.push(other.to_text()),
                (RelCol::Numeric(v), Value::Numeric(d)) => v.push(Some(d.clone())),
                (RelCol::Numeric(v), Value::Long(x)) => v.push(Some(Decimal::from_i64(x))),
                (RelCol::Numeric(v), Value::Float(f)) => v.push(Some(Decimal::from_f64(f))),
                (RelCol::Numeric(v), _) => v.push(None),
                (RelCol::Uuid(v), Value::Uuid(u)) => v.push(Some(u)),
                (RelCol::Uuid(v), _) => v.push(None),
                (RelCol::Interval(v), Value::Interval(iv)) => v.push(Some(iv)),
                (RelCol::Interval(v), Value::Text(s)) => {
                    v.push(crate::sql::tz::parse_interval_full(&s))
                }
                (RelCol::Interval(v), _) => v.push(None),
            }
        }
    }
    // Symbol-typed outputs were built as Symbol columns above only if
    // `empty_like` chose Symbol; rebuild them as Text from the rows.
    for (j, ty) in types.iter().enumerate() {
        if *ty == SqlType::Symbol {
            let mut v: Vec<Option<String>> = Vec::with_capacity(rows.len());
            for row in rows {
                match row.get(j) {
                    Some(Value::Text(s)) => v.push(Some(s.clone())),
                    _ => v.push(None),
                }
            }
            cols[j] = RelCol::Text(v);
        }
    }
    Relation {
        len: rows.len(),
        cols,
    }
}

/// Chunk view over a slice of a materialised relation.
pub(super) fn relation_chunk<'a>(
    rel: &'a Relation,
    range: std::ops::Range<usize>,
    dict: &'a SymSnapshot,
    now_ns: i64,
) -> ChunkView<'a> {
    fn clamp<'a, T>(v: &'a [T], range: &std::ops::Range<usize>) -> &'a [T] {
        let start = range.start.min(v.len());
        let end = range.end.min(v.len()).max(start);
        v.get(start..end).unwrap_or(&[])
    }
    let len = range.end.saturating_sub(range.start);
    let mut slices: Vec<Option<ChunkCol<'a>>> = Vec::with_capacity(rel.cols.len());
    for col in &rel.cols {
        slices.push(Some(match col {
            RelCol::Bool(v) => ChunkCol::BoolOpt(clamp(v, &range)),
            RelCol::Long(v) => ChunkCol::Storage(ColumnSlice::Long(clamp(v, &range))),
            RelCol::Float(v) => ChunkCol::Storage(ColumnSlice::Float(clamp(v, &range))),
            RelCol::Symbol(v) => ChunkCol::Storage(ColumnSlice::Symbol(clamp(v, &range))),
            RelCol::Timestamp(v) => ChunkCol::Storage(ColumnSlice::Timestamp(clamp(v, &range))),
            RelCol::Text(v) => ChunkCol::Text(clamp(v, &range)),
            RelCol::Numeric(v) => ChunkCol::Numeric(clamp(v, &range)),
            RelCol::Uuid(v) => ChunkCol::Uuid(clamp(v, &range)),
            RelCol::Interval(v) => ChunkCol::Interval(clamp(v, &range)),
        }));
    }
    ChunkView {
        slices,
        len,
        deleted: None,
        base_row: 0,
        dict,
        now_ns,
    }
}

/// Keep only rows where every predicate evaluates to `true`.
pub(super) fn filter_relation(
    rel: &Relation,
    preds: &[Expr],
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<Relation> {
    check_token(cancel)?;
    if preds.is_empty() {
        return Ok(rel.clone());
    }
    let mut keep: Vec<Option<usize>> = Vec::with_capacity(rel.len);
    let mut start = 0;
    while start < rel.len {
        check_token(cancel)?;
        let end = (start + CHUNK_ROWS).min(rel.len);
        let chunk = relation_chunk(rel, start..end, dict, now_ns);
        let mut mask = vec![true; chunk.len];
        for pred in preds {
            let tri = eval_tri(pred, &chunk)?;
            for (i, t) in tri.iter().enumerate() {
                if *t != 1 {
                    mask[i] = false;
                }
            }
        }
        for (i, &k) in mask.iter().enumerate() {
            keep.push(if k { Some(start + i) } else { None });
        }
        start = end;
    }
    let kept: Vec<usize> = keep.into_iter().flatten().collect();
    let opt: Vec<Option<usize>> = kept.iter().map(|&i| Some(i)).collect();
    Ok(Relation {
        len: kept.len(),
        cols: rel.cols.iter().map(|c| c.gather(&opt)).collect(),
    })
}

/// Append the kept rows of one storage slice to a relation column.
pub(super) fn append_slice_rows(
    col: &mut RelCol,
    slice: &ColumnSlice<'_>,
    mask: Option<&[bool]>,
    dict: &SymSnapshot,
) {
    let n = match slice {
        ColumnSlice::Bool(v) => v.len(),
        ColumnSlice::Short(v) => v.len(),
        ColumnSlice::Int(v) => v.len(),
        ColumnSlice::Long(v) => v.len(),
        ColumnSlice::Real(v) => v.len(),
        ColumnSlice::Float(v) => v.len(),
        ColumnSlice::Symbol(v) => v.len(),
        ColumnSlice::Timestamp(v) => v.len(),
        ColumnSlice::Numeric8 { coeff, .. } => coeff.len(),
        ColumnSlice::Numeric16 { coeff, .. } => coeff.len(),
        ColumnSlice::NumericVar { offsets, .. } => offsets.len().saturating_sub(1),
        ColumnSlice::TextVar { offsets, .. } => offsets.len().saturating_sub(1),
        ColumnSlice::Uuid(v) => v.len(),
    };
    let keep_all = mask.is_none_or(|m| m.iter().all(|&k| k));
    match (&mut *col, slice) {
        (RelCol::Bool(out), ColumnSlice::Bool(v)) => {
            if keep_all {
                out.extend(v.iter().map(|&b| crate::types::bool_from_stored(b)));
            } else {
                let m = mask.unwrap_or(&[]);
                for (i, &b) in v.iter().enumerate() {
                    if m.get(i).copied().unwrap_or(false) {
                        out.push(crate::types::bool_from_stored(b));
                    }
                }
            }
        }
        (RelCol::Long(out), ColumnSlice::Long(v)) => {
            if keep_all {
                out.extend_from_slice(v);
            } else {
                let m = mask.unwrap_or(&[]);
                for (i, &x) in v.iter().enumerate() {
                    if m.get(i).copied().unwrap_or(false) {
                        out.push(x);
                    }
                }
            }
        }
        (RelCol::Float(out), ColumnSlice::Float(v)) => {
            // Storage load: normalise any NaN payload to the
            // canonical NULL pattern (stored NaN = NULL parity).
            // The no-NaN fast path keeps the bulk copy a memcpy
            // (round-3 SPEED: a per-element branch on the whole
            // column measurably slowed float scans).
            if keep_all {
                if v.iter().any(|x| x.is_nan()) {
                    out.extend(v.iter().map(|&x| storage_float_to_rel(x)));
                } else {
                    out.extend_from_slice(v);
                }
            } else {
                let m = mask.unwrap_or(&[]);
                for (i, &x) in v.iter().enumerate() {
                    if m.get(i).copied().unwrap_or(false) {
                        out.push(storage_float_to_rel(x));
                    }
                }
            }
        }
        // Narrow storage widened into the executor's scratch
        // representations (sentinel-mapped); the typed Short/Int/
        // Real relation columns arrive with the SQL layer (task N2).
        (RelCol::Long(out), ColumnSlice::Short(v)) => {
            let m = mask.unwrap_or(&[]);
            for (i, &x) in v.iter().enumerate() {
                if keep_all || m.get(i).copied().unwrap_or(false) {
                    out.push(widen_short(x));
                }
            }
        }
        (RelCol::Long(out), ColumnSlice::Int(v)) => {
            let m = mask.unwrap_or(&[]);
            for (i, &x) in v.iter().enumerate() {
                if keep_all || m.get(i).copied().unwrap_or(false) {
                    out.push(widen_int(x));
                }
            }
        }
        (RelCol::Float(out), ColumnSlice::Real(v)) => {
            let m = mask.unwrap_or(&[]);
            for (i, &x) in v.iter().enumerate() {
                if keep_all || m.get(i).copied().unwrap_or(false) {
                    out.push(storage_float_to_rel(x as f64));
                }
            }
        }
        (RelCol::Numeric(out), ColumnSlice::Numeric8 { coeff, scale }) => {
            let m = mask.unwrap_or(&[]);
            for (i, &x) in coeff.iter().enumerate() {
                if keep_all || m.get(i).copied().unwrap_or(false) {
                    out.push((x != NUMERIC8_NULL).then(|| Decimal::from_coeff8(x, *scale)));
                }
            }
        }
        (RelCol::Numeric(out), ColumnSlice::Numeric16 { coeff, scale }) => {
            let m = mask.unwrap_or(&[]);
            for (i, &x) in coeff.iter().enumerate() {
                if keep_all || m.get(i).copied().unwrap_or(false) {
                    out.push((x != NUMERIC16_NULL).then(|| Decimal::from_coeff16(x, *scale)));
                }
            }
        }
        (RelCol::Numeric(out), ColumnSlice::NumericVar { offsets, blob }) => {
            let m = mask.unwrap_or(&[]);
            for i in 0..offsets.len().saturating_sub(1) {
                if keep_all || m.get(i).copied().unwrap_or(false) {
                    out.push(var_decimal_at(offsets, blob, i));
                }
            }
        }
        (RelCol::Symbol(out), ColumnSlice::Symbol(v)) => {
            if keep_all {
                out.extend_from_slice(v);
            } else {
                let m = mask.unwrap_or(&[]);
                for (i, &x) in v.iter().enumerate() {
                    if m.get(i).copied().unwrap_or(false) {
                        out.push(x);
                    }
                }
            }
        }
        // Declared TEXT/VARCHAR columns are physically stored as
        // symbol ids (declared types are kept on
        // the plan while storage stays Symbol). Resolve ids through the
        // query dictionary when materialising into a text relation.
        (RelCol::Text(out), ColumnSlice::Symbol(v)) => {
            if keep_all {
                out.extend(v.iter().map(|&x| decode_symbol_text(x, dict)));
            } else {
                let m = mask.unwrap_or(&[]);
                for (i, &x) in v.iter().enumerate() {
                    if m.get(i).copied().unwrap_or(false) {
                        out.push(decode_symbol_text(x, dict));
                    }
                }
            }
        }
        (RelCol::Text(out), ColumnSlice::TextVar { offsets, blob, .. }) => {
            let m = mask.unwrap_or(&[]);
            for i in 0..offsets.len().saturating_sub(1) {
                if keep_all || m.get(i).copied().unwrap_or(false) {
                    out.push(text_var_at(offsets, blob, i));
                }
            }
        }
        (RelCol::Timestamp(out), ColumnSlice::Timestamp(v)) => {
            if keep_all {
                out.extend_from_slice(v);
            } else {
                let m = mask.unwrap_or(&[]);
                for (i, &x) in v.iter().enumerate() {
                    if m.get(i).copied().unwrap_or(false) {
                        out.push(x);
                    }
                }
            }
        }
        (RelCol::Uuid(out), ColumnSlice::Uuid(v)) => {
            let m = mask.unwrap_or(&[]);
            for (i, &u) in v.iter().enumerate() {
                if keep_all || m.get(i).copied().unwrap_or(false) {
                    out.push((!u.is_null()).then_some(u));
                }
            }
        }
        _ => {
            // Type-mismatched storage (should not happen for base
            // tables): fill NULLs for the kept rows.
            let kept = match mask {
                None => n,
                Some(m) => m.iter().filter(|&&k| k).count(),
            };
            col.extend_nulls(kept);
        }
    }
}

/// Convert one result column into the relation column
/// [`relation_from_rows`] would build from the same cells (after
/// [`ResultSet::rows`] renders them as `Value` s). Returns `None` for
/// a (declared type, column variant) pair with no exact typed
/// conversion; the caller then falls back to the row-wise path, so
/// observable semantics never change. Symbol-typed outputs resolve
/// to text columns here directly, mirroring the rebuild at the end
/// of `relation_from_rows`.
fn result_column_to_relcol(col: &ResultColumn, ty: SqlType) -> Option<RelCol> {
    use ResultColumn as RC;
    Some(match (ty, col) {
        (SqlType::Bool, RC::Bool(v)) => RelCol::Bool(v.clone()),
        (SqlType::Short | SqlType::Int | SqlType::Long | SqlType::Null, RC::Long(v)) => {
            RelCol::Long(v.iter().map(|o| o.unwrap_or(LONG_NULL)).collect())
        }
        (SqlType::Short | SqlType::Int | SqlType::Long | SqlType::Null, RC::Short(v)) => {
            RelCol::Long(v.iter().map(|o| o.map_or(LONG_NULL, i64::from)).collect())
        }
        (SqlType::Short | SqlType::Int | SqlType::Long | SqlType::Null, RC::Int(v)) => {
            RelCol::Long(v.iter().map(|o| o.map_or(LONG_NULL, i64::from)).collect())
        }
        (SqlType::Short | SqlType::Int | SqlType::Long | SqlType::Null, RC::Float(v)) => {
            RelCol::Long(
                v.iter()
                    .map(|o| o.map_or(LONG_NULL, |f| f.round_ties_even() as i64))
                    .collect(),
            )
        }
        (SqlType::Short | SqlType::Int | SqlType::Long | SqlType::Null, RC::Real(v)) => {
            RelCol::Long(
                v.iter()
                    .map(|o| o.map_or(LONG_NULL, |f| f64::from(f).round_ties_even() as i64))
                    .collect(),
            )
        }
        // Numeric columns under a Long-typed declaration decline:
        // the row-wise path maps them to LONG_NULL, not a rounded
        // conversion, so only the fallback reproduces it exactly.
        (SqlType::Real | SqlType::Float, RC::Float(v)) => RelCol::Float(
            v.iter()
                .map(|o| o.map_or(f64::NAN, rel_float_store))
                .collect(),
        ),
        (SqlType::Real | SqlType::Float, RC::Real(v)) => RelCol::Float(
            v.iter()
                .map(|o| o.map_or(f64::NAN, |f| rel_float_store(f64::from(f))))
                .collect(),
        ),
        (SqlType::Real | SqlType::Float, RC::Long(v)) => {
            RelCol::Float(v.iter().map(|o| o.map_or(f64::NAN, |x| x as f64)).collect())
        }
        (SqlType::Real | SqlType::Float, RC::Short(v)) => {
            RelCol::Float(v.iter().map(|o| o.map_or(f64::NAN, f64::from)).collect())
        }
        (SqlType::Real | SqlType::Float, RC::Int(v)) => {
            RelCol::Float(v.iter().map(|o| o.map_or(f64::NAN, f64::from)).collect())
        }
        // Numeric columns under a Float-typed declaration likewise
        // decline (row-wise path maps them to NaN).
        (SqlType::Timestamp | SqlType::Date, RC::Timestamp(v) | RC::Date(v)) => {
            RelCol::Timestamp(v.iter().map(|o| o.unwrap_or(i64::MIN)).collect())
        }
        (SqlType::Timestamp | SqlType::Date, RC::Long(v)) => {
            RelCol::Timestamp(v.iter().map(|o| o.unwrap_or(i64::MIN)).collect())
        }
        (SqlType::Text | SqlType::Json | SqlType::Jsonb | SqlType::Array(_), RC::Text(v)) => {
            RelCol::Text(v.clone())
        }
        (
            SqlType::Text | SqlType::Json | SqlType::Jsonb | SqlType::Array(_) | SqlType::Symbol,
            RC::Symbol { ids, symbols, len },
        ) => RelCol::Text(
            ids.iter()
                .map(|o| symbol_text_at(symbols, *len, *o).map(str::to_string))
                .collect(),
        ),
        (SqlType::Symbol, RC::Text(v)) => RelCol::Text(v.clone()),
        (SqlType::Numeric(_), RC::Numeric(v)) => RelCol::Numeric(v.clone()),
        (SqlType::Numeric(_), RC::Long(v)) => {
            RelCol::Numeric(v.iter().map(|o| o.map(Decimal::from_i64)).collect())
        }
        (SqlType::Numeric(_), RC::Short(v)) => RelCol::Numeric(
            v.iter()
                .map(|o| o.map(|x| Decimal::from_i64(i64::from(x))))
                .collect(),
        ),
        (SqlType::Numeric(_), RC::Int(v)) => RelCol::Numeric(
            v.iter()
                .map(|o| o.map(|x| Decimal::from_i64(i64::from(x))))
                .collect(),
        ),
        (SqlType::Numeric(_), RC::Float(v)) => {
            RelCol::Numeric(v.iter().map(|o| o.map(Decimal::from_f64)).collect())
        }
        (SqlType::Numeric(_), RC::Real(v)) => RelCol::Numeric(
            v.iter()
                .map(|o| o.map(|f| Decimal::from_f64(f64::from(f))))
                .collect(),
        ),
        (SqlType::Uuid, RC::Uuid(v)) => RelCol::Uuid(v.clone()),
        (SqlType::Interval, RC::Interval(v)) => RelCol::Interval(v.clone()),
        _ => return None,
    })
}

/// Columnar [`relation_from_rows`] over an executed result set:
/// converts each typed result column directly, avoiding the
/// row-wise `Value` materialisation (one heap row per result row)
/// that `rs.rows()` + `relation_from_rows` would pay for derived /
/// CTE bodies. Falls back to the row-wise path on any shape the
/// typed conversion does not cover exactly.
fn relation_from_result_set(rs: &ResultSet, types: &[SqlType]) -> Relation {
    if rs.columns.len() == types.len() {
        let n = rs.row_count();
        if rs.columns.iter().all(|c| c.len() == n) {
            let mut cols: Vec<RelCol> = Vec::with_capacity(types.len());
            let mut covered = true;
            for (col, ty) in rs.columns.iter().zip(types.iter()) {
                match result_column_to_relcol(col, *ty) {
                    Some(c) => cols.push(c),
                    None => {
                        covered = false;
                        break;
                    }
                }
            }
            if covered {
                return Relation { len: n, cols };
            }
        }
    }
    relation_from_rows(&rs.rows(), types)
}

/// Materialise a derived table / CTE body by executing its query.
pub(super) fn materialize_query_relation(
    engine: &crate::Engine,
    query: &QueryPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<Relation> {
    let rs = execute_query(engine, query, dict, now_ns, stats)?;
    let types = query.output_types();
    Ok(relation_from_result_set(&rs, &types))
}

/// Keys for one key expression over one relation (typed column fast
/// path; generic expression evaluation only for non-column keys).
pub(super) fn extract_col_keys(
    rel: &Relation,
    expr: &Expr,
    mode: KeyMode,
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<Vec<Option<JoinKey>>> {
    check_token(cancel)?;
    if let Expr::Column { idx, .. } = expr {
        if let Some(col) = rel.cols.get(*idx) {
            let fast: Option<Vec<Option<JoinKey>>> = match (col, mode) {
                (RelCol::Long(v), KeyMode::I64) => Some(
                    v.iter()
                        .map(|&x| (x != LONG_NULL).then_some(JoinKey::I(x)))
                        .collect(),
                ),
                (RelCol::Timestamp(v), KeyMode::I64) => Some(
                    v.iter()
                        .map(|&x| (x != i64::MIN).then_some(JoinKey::I(x)))
                        .collect(),
                ),
                (RelCol::Long(v), KeyMode::F64) => Some(
                    v.iter()
                        .map(|&x| (x != LONG_NULL).then_some(JoinKey::F(f64_key_word(x as f64))))
                        .collect(),
                ),
                (RelCol::Timestamp(v), KeyMode::F64) => Some(
                    v.iter()
                        .map(|&x| (x != i64::MIN).then_some(JoinKey::F(f64_key_word(x as f64))))
                        .collect(),
                ),
                (RelCol::Float(v), KeyMode::F64) => Some(
                    v.iter()
                        .map(|&x| {
                            (!rel_float_is_null(x))
                                .then_some(JoinKey::F(f64_key_word(rel_float_read(x))))
                        })
                        .collect(),
                ),
                (RelCol::Bool(v), KeyMode::BoolK) => {
                    Some(v.iter().map(|o| o.map(JoinKey::B)).collect())
                }
                (RelCol::Symbol(v), KeyMode::SymRaw) => Some(
                    v.iter()
                        .map(|&x| (x != SYMBOL_NULL).then_some(JoinKey::S(x)))
                        .collect(),
                ),
                (RelCol::Symbol(v), KeyMode::Str) => Some(
                    v.iter()
                        .map(|&x| {
                            if x == SYMBOL_NULL {
                                None
                            } else {
                                dict.get_str(x).map(|s| JoinKey::T(s.to_string()))
                            }
                        })
                        .collect(),
                ),
                (RelCol::Text(v), KeyMode::Str) => Some(
                    v.iter()
                        .map(|o| o.as_ref().map(|s| JoinKey::T(s.clone())))
                        .collect(),
                ),
                // `key_mode_for_cols` maps NUMERIC pairs to `KeyMode::Str`;
                // hash by canonical decimal value so the materialised
                // join never drops every row or compares through `f64`.
                (RelCol::Numeric(v), KeyMode::Str) => Some(
                    v.iter()
                        .map(|o| o.as_ref().map(|d| JoinKey::N(d.canonical_key())))
                        .collect(),
                ),
                (RelCol::Uuid(v), KeyMode::Uuid) => Some(
                    v.iter()
                        .map(|o| (*o).and_then(|u| (!u.is_null()).then_some(JoinKey::Uuid(u))))
                        .collect(),
                ),
                (RelCol::Interval(v), KeyMode::IntervalK) => Some(
                    v.iter()
                        .map(|o| o.map(|iv| JoinKey::Interval(iv.total_ns_pg())))
                        .collect(),
                ),
                _ => None,
            };
            if let Some(v) = fast {
                return Ok(v);
            }
        }
    }
    // Generic fallback for exotic key expressions: evaluate per chunk
    // and convert scalars (never a `Value` per row on column keys).
    let mut out: Vec<Option<JoinKey>> = Vec::with_capacity(rel.len);
    let mut start = 0;
    while start < rel.len {
        check_token(cancel)?;
        let end = (start + CHUNK_ROWS).min(rel.len);
        let chunk = relation_chunk(rel, start..end, dict, now_ns);
        let vector = eval_expr(expr, &chunk)?;
        for i in 0..chunk.len {
            let scalar = vector.get_scalar(i, dict);
            out.push(match (mode, scalar) {
                (KeyMode::I64, super::super::expr::ScalarRef::Long(x))
                | (KeyMode::I64, super::super::expr::ScalarRef::Timestamp(x)) => {
                    Some(JoinKey::I(x))
                }
                (KeyMode::I64, super::super::expr::ScalarRef::Float(f)) => {
                    Some(JoinKey::I(f as i64))
                }
                (KeyMode::F64, super::super::expr::ScalarRef::Long(x)) => {
                    Some(JoinKey::F(f64_key_word(x as f64)))
                }
                (KeyMode::F64, super::super::expr::ScalarRef::Timestamp(x)) => {
                    Some(JoinKey::F(f64_key_word(x as f64)))
                }
                (KeyMode::F64, super::super::expr::ScalarRef::Float(f)) => {
                    Some(JoinKey::F(f64_key_word(f)))
                }
                (KeyMode::BoolK, super::super::expr::ScalarRef::Bool(b)) => Some(JoinKey::B(b)),
                (KeyMode::SymRaw, super::super::expr::ScalarRef::Symbol(idx)) => {
                    (idx != SYMBOL_NULL).then_some(JoinKey::S(idx))
                }
                (KeyMode::Uuid, super::super::expr::ScalarRef::Uuid(u)) => Some(JoinKey::Uuid(u)),
                (KeyMode::IntervalK, super::super::expr::ScalarRef::Interval(iv)) => {
                    Some(JoinKey::Interval(iv.total_ns_pg()))
                }
                (KeyMode::IntervalK, super::super::expr::ScalarRef::Text(s)) => {
                    crate::sql::tz::parse_interval_full(s)
                        .map(|iv| JoinKey::Interval(iv.total_ns_pg()))
                }
                (KeyMode::Str, super::super::expr::ScalarRef::Numeric8(c, scale)) => {
                    Some(JoinKey::N(Decimal::from_coeff8(c, scale).canonical_key()))
                }
                (KeyMode::Str, super::super::expr::ScalarRef::Numeric16(c, scale)) => {
                    Some(JoinKey::N(Decimal::from_coeff16(c, scale).canonical_key()))
                }
                (KeyMode::Str, super::super::expr::ScalarRef::Decimal(d)) => {
                    Some(JoinKey::N(d.canonical_key()))
                }
                (KeyMode::Str, super::super::expr::ScalarRef::Text(s)) => {
                    Some(JoinKey::T(s.to_string()))
                }
                (KeyMode::Str, super::super::expr::ScalarRef::Symbol(idx)) => {
                    if idx == SYMBOL_NULL {
                        None
                    } else {
                        dict.get_str(idx).map(|s| JoinKey::T(s.to_string()))
                    }
                }
                _ => None,
            });
        }
        start = end;
    }
    Ok(out)
}

/// Relation of candidate pairs (`left` rows then `right` rows), for
/// evaluating `ON` / residual predicates over the temp schema.
pub(super) fn pair_relation(
    left: &Relation,
    right: &Relation,
    pairs: &[(usize, usize)],
) -> Relation {
    let lidx: Vec<Option<usize>> = pairs.iter().map(|&(l, _)| Some(l)).collect();
    let ridx: Vec<Option<usize>> = pairs.iter().map(|&(_, r)| Some(r)).collect();
    let mut cols: Vec<RelCol> = left.cols.iter().map(|c| c.gather(&lidx)).collect();
    cols.extend(right.cols.iter().map(|c| c.gather(&ridx)));
    Relation {
        len: pairs.len(),
        cols,
    }
}

/// Row mask of `expr` over a whole relation.
pub(super) fn eval_mask_relation(
    rel: &Relation,
    expr: &Expr,
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<Vec<bool>> {
    check_token(cancel)?;
    let mut out = Vec::with_capacity(rel.len);
    let mut start = 0;
    while start < rel.len {
        check_token(cancel)?;
        let end = (start + CHUNK_ROWS).min(rel.len);
        let chunk = relation_chunk(rel, start..end, dict, now_ns);
        let tri = eval_tri(expr, &chunk)?;
        out.extend(tri.iter().map(|t| *t == 1));
        start = end;
    }
    Ok(out)
}

fn rel_key_word(col: &RelCol, row: usize, mode: KeyMode, dict: &SymSnapshot) -> Option<u64> {
    Some(match (col, mode) {
        (RelCol::Long(v), KeyMode::I64) => {
            let x = *v.get(row)?;
            if x == LONG_NULL {
                return None;
            }
            x as u64
        }
        (RelCol::Timestamp(v), KeyMode::I64) => {
            let x = *v.get(row)?;
            if x == i64::MIN {
                return None;
            }
            x as u64
        }
        (RelCol::Long(v), KeyMode::F64) => {
            let x = *v.get(row)?;
            if x == LONG_NULL {
                return None;
            }
            f64_key_word(x as f64)
        }
        (RelCol::Timestamp(v), KeyMode::F64) => {
            let x = *v.get(row)?;
            if x == i64::MIN {
                return None;
            }
            f64_key_word(x as f64)
        }
        (RelCol::Float(v), KeyMode::F64) => {
            let x = *v.get(row)?;
            if rel_float_is_null(x) {
                return None;
            }
            f64_key_word(rel_float_read(x))
        }
        (RelCol::Bool(v), KeyMode::BoolK) => u64::from(v.get(row).copied().flatten()?),
        (RelCol::Uuid(v), KeyMode::Uuid) => {
            let u = v.get(row).copied().flatten()?;
            stream_hash_raw(u.as_bytes())
        }
        (RelCol::Symbol(v), KeyMode::SymRaw) => {
            let x = *v.get(row)?;
            if x == SYMBOL_NULL {
                return None;
            }
            u64::from(x)
        }
        (RelCol::Symbol(v), KeyMode::Str) => {
            let x = *v.get(row)?;
            if x == SYMBOL_NULL {
                return None;
            }
            stream_hash_bytes(dict.get_str(x)?)
        }
        (RelCol::Text(v), KeyMode::Str) => stream_hash_bytes(v.get(row).and_then(|o| o.as_ref())?),
        (RelCol::Interval(v), KeyMode::IntervalK) => {
            let iv = v.get(row).and_then(|o| *o)?;
            stream_hash_raw(&iv.total_ns_pg().to_be_bytes())
        }
        _ => return None,
    })
}

pub(super) fn rel_key_str<'x>(
    col: &'x RelCol,
    row: usize,
    dict: &'x SymSnapshot,
) -> Option<&'x str> {
    match col {
        RelCol::Text(v) => v.get(row).and_then(|o| o.as_deref()),
        RelCol::Symbol(v) => {
            let x = *v.get(row)?;
            if x == SYMBOL_NULL {
                None
            } else {
                dict.get_str(x)
            }
        }
        _ => None,
    }
}

/// Open-addressing build index: power-of-two slots keyed by the
/// combined key hash (linear probing), each slot heading a chain
/// (`next`) of build rows with exactly that hash in insertion order,
/// verified by exact key comparison at probe time. One hash probe per
/// probe row; no per-row allocation. For a single raw-symbol key a
/// dense `Vec<i32>` indexed directly by dictionary id replaces the
/// hash table (exact by construction, so no verification either);
/// `build_words` caches each build row's encoded key words so
/// verification is a plain slice comparison.
pub(super) struct BuildTable {
    pub(super) slots: Vec<Option<BuildSlot>>,
    pub(super) mask: usize,
    pub(super) next: Vec<i32>,
    dense: Option<Vec<i32>>,
    pub(super) build_words: Vec<u64>,
    pub(super) nkeys: usize,
}

impl BuildTable {
    pub(super) fn build(
        rel: &Relation,
        keys: &[StreamKey],
        dict: &SymSnapshot,
        cancel: Option<&CancelToken>,
    ) -> Result<BuildTable> {
        let cap = (rel.len.saturating_mul(2).max(16)).next_power_of_two();
        let mask = cap - 1;
        let mut slots: Vec<Option<BuildSlot>> = vec![None; cap];
        let mut next: Vec<i32> = vec![-1; rel.len];
        let nkeys = keys.len();
        let mut build_words: Vec<u64> = vec![0; rel.len * nkeys];
        // Dense direct-index fast path for a single raw-symbol key
        // when the dictionary is not absurdly large.
        let mut dense: Option<Vec<i32>> = if nkeys == 1
            && keys[0].mode == KeyMode::SymRaw
            && dict.len() <= (1 << 20)
            && dict.len() <= rel.len.saturating_mul(4).saturating_add(8192)
        {
            Some(vec![-1; dict.len()])
        } else {
            None
        };
        let mut dense_tails: Vec<i32> = match &dense {
            Some(d) => vec![-1; d.len()],
            None => Vec::new(),
        };
        let mut words: Vec<u64> = vec![0; nkeys];
        for row in 0..rel.len {
            if row & (CHUNK_ROWS - 1) == 0 {
                check_token(cancel)?;
            }
            let mut ok = true;
            for (i, k) in keys.iter().enumerate() {
                match rel
                    .cols
                    .get(k.build_pos)
                    .and_then(|c| rel_key_word(c, row, k.mode, dict))
                {
                    Some(w) => words[i] = w,
                    None => {
                        ok = false;
                        break;
                    }
                }
            }
            if !ok {
                continue;
            }
            build_words[row * nkeys..row * nkeys + nkeys].copy_from_slice(&words);
            if let Some(d) = dense.as_mut() {
                let sym = words[0] as usize;
                if sym < d.len() {
                    // Append at the chain tail (build order preserved).
                    if dense_tails[sym] < 0 {
                        d[sym] = row as i32;
                    } else {
                        next[dense_tails[sym] as usize] = row as i32;
                    }
                    dense_tails[sym] = row as i32;
                    continue;
                }
                // Out-of-range symbol id: fall through to the hash
                // table for this row (head_for_words checks dense
                // bounds first, so keep the hash path consistent by
                // also inserting there).
            }
            let h = stream_combine(&words);
            let mut idx = build_slot_index(h, mask);
            loop {
                match &mut slots[idx] {
                    None => {
                        slots[idx] = Some(BuildSlot {
                            hash: h,
                            head: row as i32,
                            tail: row as i32,
                        });
                        break;
                    }
                    Some(s) if s.hash == h => {
                        next[s.tail as usize] = row as i32;
                        s.tail = row as i32;
                        break;
                    }
                    Some(_) => idx = (idx + 1) & mask,
                }
            }
        }
        Ok(BuildTable {
            slots,
            mask,
            next,
            dense,
            build_words,
            nkeys,
        })
    }

    /// Head of the build-row chain for these probe key words, plus
    /// whether membership already implies exact key equality (dense
    /// single-symbol-key path; hash-path hits still verify).
    pub(super) fn head_for_words(&self, words: &[u64]) -> (Option<i32>, bool) {
        if let Some(d) = &self.dense {
            let sym = words[0];
            if sym < d.len() as u64 {
                let h = d[sym as usize];
                return ((h >= 0).then_some(h), true);
            }
            // Out-of-range ids were inserted into the hash table.
        }
        let hash = stream_combine(words);
        let mut idx = build_slot_index(hash, self.mask);
        loop {
            match &self.slots[idx] {
                None => return (None, false),
                Some(s) if s.hash == hash => return (Some(s.head), false),
                Some(_) => idx = (idx + 1) & self.mask,
            }
        }
    }
}

/// Evaluate `expr` over every row of `rel` (chunked), collecting values.
pub(super) fn eval_over_relation(
    rel: &Relation,
    expr: &Expr,
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<Vec<Value>> {
    check_token(cancel)?;
    let mut out = Vec::with_capacity(rel.len);
    let mut start = 0;
    while start < rel.len {
        check_token(cancel)?;
        let end = (start + CHUNK_ROWS).min(rel.len);
        let chunk = relation_chunk(rel, start..end, dict, now_ns);
        let vec = eval_expr(expr, &chunk)?;
        for i in 0..chunk.len {
            out.push(vec.get_value(i, dict));
        }
        start = end;
    }
    Ok(out)
}

/// One cell of a relation column as a `Value` (sentinels become NULL).
pub(super) fn relcol_get_value(col: &RelCol, i: usize, dict: &SymSnapshot) -> Value {
    match col {
        RelCol::Bool(v) => v
            .get(i)
            .copied()
            .flatten()
            .map(Value::Bool)
            .unwrap_or(Value::Null),
        RelCol::Long(v) => match v.get(i).copied() {
            Some(x) if x != LONG_NULL => Value::Long(x),
            _ => Value::Null,
        },
        RelCol::Float(v) => match v.get(i).copied() {
            // Canonical bits = NULL; an escaped computed NaN is a
            // genuine value (stored columns are normalised to the
            // canonical pattern on load, so stored NaN stays NULL).
            Some(f) if !rel_float_is_null(f) => Value::Float(rel_float_read(f)),
            _ => Value::Null,
        },
        RelCol::Symbol(v) => match v.get(i).copied() {
            Some(idx) if idx != SYMBOL_NULL => dict
                .get_str(idx)
                .map(|s| Value::Text(s.to_string()))
                .unwrap_or(Value::Null),
            _ => Value::Null,
        },
        RelCol::Timestamp(v) => match v.get(i).copied() {
            Some(ns) if ns != i64::MIN => Value::Timestamp(ns),
            _ => Value::Null,
        },
        RelCol::Text(v) => v
            .get(i)
            .cloned()
            .flatten()
            .map(Value::Text)
            .unwrap_or(Value::Null),
        RelCol::Numeric(v) => v
            .get(i)
            .cloned()
            .flatten()
            .map(Value::Numeric)
            .unwrap_or(Value::Null),
        RelCol::Uuid(v) => v
            .get(i)
            .copied()
            .flatten()
            .map(Value::Uuid)
            .unwrap_or(Value::Null),
        RelCol::Interval(v) => v
            .get(i)
            .copied()
            .flatten()
            .map(Value::Interval)
            .unwrap_or(Value::Null),
    }
}

/// Append one chunk column onto its accumulator (same-variant extend).
pub(super) fn merge_result_column(dst: &mut ResultColumn, src: ResultColumn) -> Result<()> {
    match (dst, src) {
        (ResultColumn::Bool(a), ResultColumn::Bool(b)) => a.extend(b),
        (ResultColumn::Short(a), ResultColumn::Short(b)) => a.extend(b),
        (ResultColumn::Int(a), ResultColumn::Int(b)) => a.extend(b),
        (ResultColumn::Long(a), ResultColumn::Long(b)) => a.extend(b),
        (ResultColumn::Real(a), ResultColumn::Real(b)) => a.extend(b),
        (ResultColumn::Float(a), ResultColumn::Float(b)) => a.extend(b),
        (ResultColumn::Text(a), ResultColumn::Text(b)) => a.extend(b),
        (ResultColumn::Timestamp(a), ResultColumn::Timestamp(b)) => a.extend(b),
        (ResultColumn::Numeric(a), ResultColumn::Numeric(b)) => a.extend(b),
        (ResultColumn::Uuid(a), ResultColumn::Uuid(b)) => a.extend(b),
        (ResultColumn::Symbol { ids: a, .. }, ResultColumn::Symbol { ids: b, .. }) => a.extend(b),
        _ => {
            return Err(Error::TypeError(
                "internal: result column chunk variant mismatch".into(),
            ))
        }
    }
    Ok(())
}
