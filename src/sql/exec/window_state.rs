use super::*;

/// Typed view over one aggregate argument vector.
pub(super) enum ArgCol<'a> {
    I(I64Col<'a>),
    F(F64Col<'a>),
    B(BoolCol<'a>),
    Sym(&'a [u32]),
    Text(&'a [Option<String>]),
    /// Fixed-tier numeric coefficients borrowed from storage
    /// (`NUMERIC8_NULL` is NULL) at the column scale.
    Num8(&'a [i64], i32),
    /// 16-byte fixed-tier numeric coefficients (`NUMERIC16_NULL`).
    Num16(&'a [i128], i32),
    /// Materialised exact decimals (`None` is NULL) — the
    /// SAMPLE BY materialised-route and derived-column shape.
    NumDec(&'a [Option<Decimal>]),
    Any(&'a Vector<'a>),
}

pub(super) fn arg_col<'a>(v: &'a Vector<'a>) -> ArgCol<'a> {
    match v {
        Vector::Numeric8Slice { coeff, scale } => return ArgCol::Num8(coeff, *scale),
        Vector::Numeric16Slice { coeff, scale } => return ArgCol::Num16(coeff, *scale),
        Vector::NumericVec(s) => return ArgCol::NumDec(s),
        Vector::NumericOptSlice(s) => return ArgCol::NumDec(s),
        _ => {}
    }
    if let Some(c) = i64_col(v) {
        return ArgCol::I(c);
    }
    if let Some(c) = f64_col(v) {
        return ArgCol::F(c);
    }
    if let Some(c) = bool_col(v) {
        return ArgCol::B(c);
    }
    if let Some(s) = v.as_symbol_slice() {
        return ArgCol::Sym(s);
    }
    match v {
        Vector::TextVec(s) => ArgCol::Text(s),
        Vector::TextSlice(s) => ArgCol::Text(s),
        _ => ArgCol::Any(v),
    }
}

/// Extract one f64 operand from a typed argument column (NULL/NaN → None).
#[inline(always)]
pub(super) fn wf_val(col: &ArgCol<'_>, i: usize) -> Option<f64> {
    match col {
        ArgCol::F(c) => c.get(i),
        ArgCol::I(c) => c.get(i).map(|v| v as f64),
        _ => None,
    }
}

/// Build the exact Decimal pair for one fixed-tier numeric weighted row.
#[inline(always)]
pub(super) fn wnum_dec(col: &ArgCol<'_>, i: usize) -> Option<Result<Decimal>> {
    match col {
        ArgCol::Num8(s, scale) => match s.get(i) {
            Some(&v) if v != NUMERIC8_NULL => Some(Ok(Decimal::from_coeff8(v, *scale))),
            _ => None,
        },
        ArgCol::Num16(s, scale) => match s.get(i) {
            Some(&v) if v != NUMERIC16_NULL => Some(Ok(Decimal::from_coeff16(v, *scale))),
            _ => None,
        },
        ArgCol::NumDec(s) => match s.get(i) {
            Some(Some(d)) => Some(Ok(d.clone())),
            _ => None,
        },
        _ => None,
    }
}

/// Exact-decimal typed weighted kernel, mirroring
/// `FinAggState::WeightedDec` (`sum(w*v)` and `sum(w)` with Decimal adds).
pub(super) fn kern_wnum<F: Fn(usize) -> Option<Result<(Decimal, Decimal)>>>(
    get: F,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    if gids.is_none() {
        let idx = di;
        for i in 0..len {
            if !kept(mask, i) {
                continue;
            }
            if let Some((w, v)) = get(i).transpose()? {
                match acc_at(accs, idx)? {
                    Acc::WNum { swv, sw, n, .. } => {
                        *swv = swv.add(&w.mul(&v)?)?;
                        *sw = sw.add(&w)?;
                        *n += 1;
                    }
                    _ => return Err(internal_err("weighted numeric accumulator mismatch")),
                }
            }
        }
        return Ok(());
    }
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        if let Some((w, v)) = get(i).transpose()? {
            match acc_at(accs, gid_at(gids, i) * stride + di)? {
                Acc::WNum { swv, sw, n, .. } => {
                    *swv = swv.add(&w.mul(&v)?)?;
                    *sw = sw.add(&w)?;
                    *n += 1;
                }
                _ => return Err(internal_err("weighted numeric accumulator mismatch")),
            }
        }
    }
    Ok(())
}

/// Typed scalar extracted from a window argument/key column.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum WVal {
    Null,
    I(i64),
    F(f64),
    B(bool),
    S(u32),
    T(i64),
    /// Exact decimal result `(coefficient, display scale)` for numeric
    /// window sums/averages over integer inputs. `Decimal` is not
    /// `Copy`, so its two `i128`/`i16` parts ride in a `Copy` scalar
    /// through the typed window kernels; the numeric sink rebuilds it.
    D(i128, i16),
}

pub(super) fn win_set(out: &mut RelCol, row: usize, v: WVal) {
    match out {
        RelCol::Bool(o) => {
            if let Some(slot) = o.get_mut(row) {
                *slot = match v {
                    WVal::B(b) => Some(b),
                    _ => None,
                };
            }
        }
        RelCol::Long(o) => {
            if let Some(slot) = o.get_mut(row) {
                *slot = match v {
                    WVal::I(x) | WVal::T(x) => x,
                    _ => LONG_NULL,
                };
            }
        }
        RelCol::Float(o) => {
            if let Some(slot) = o.get_mut(row) {
                *slot = match v {
                    WVal::F(x) => rel_float_store(x),
                    WVal::I(x) | WVal::T(x) => x as f64,
                    _ => f64::NAN,
                };
            }
        }
        RelCol::Symbol(o) => {
            if let Some(slot) = o.get_mut(row) {
                *slot = match v {
                    WVal::S(x) => x,
                    _ => SYMBOL_NULL,
                };
            }
        }
        RelCol::Timestamp(o) => {
            if let Some(slot) = o.get_mut(row) {
                *slot = match v {
                    WVal::T(x) => x,
                    _ => i64::MIN,
                };
            }
        }
        RelCol::Text(o) => {
            if let Some(slot) = o.get_mut(row) {
                *slot = None;
            }
        }
        RelCol::Numeric(o) => {
            if let Some(slot) = o.get_mut(row) {
                *slot = match v {
                    WVal::I(x) => Some(Decimal::from_i64(x)),
                    WVal::F(x) => Some(Decimal::from_f64(x)),
                    WVal::D(m, s) => Some(Decimal::from_coeff16(m, i32::from(s))),
                    _ => None,
                };
            }
        }
        RelCol::Uuid(o) => {
            if let Some(slot) = o.get_mut(row) {
                *slot = None;
            }
        }
        RelCol::Interval(o) => {
            if let Some(slot) = o.get_mut(row) {
                *slot = None;
            }
        }
    }
}

/// Borrowed typed view of a plain relation column (window fast path).
pub(super) enum WinCol<'a> {
    F(&'a [f64]),
    I(&'a [i64]),
    T(&'a [i64]),
    S(&'a [u32]),
    B(&'a [Option<bool>]),
}

impl WinCol<'_> {
    pub(super) fn from_rel(rel: &Relation, idx: usize) -> Option<WinCol<'_>> {
        match rel.cols.get(idx)? {
            RelCol::Float(v) => Some(WinCol::F(v)),
            RelCol::Long(v) => Some(WinCol::I(v)),
            RelCol::Timestamp(v) => Some(WinCol::T(v)),
            RelCol::Symbol(v) => Some(WinCol::S(v)),
            RelCol::Bool(v) => Some(WinCol::B(v)),
            RelCol::Text(_) => None,
            RelCol::Numeric(_) => None,
            RelCol::Uuid(_) => None,
            RelCol::Interval(_) => None,
        }
    }

    pub(super) fn is_null(&self, row: usize) -> bool {
        match self {
            WinCol::F(v) => v.get(row).is_none_or(|x| rel_float_is_null(*x)),
            WinCol::I(v) => v.get(row).is_none_or(|&x| x == LONG_NULL),
            WinCol::T(v) => v.get(row).is_none_or(|&x| x == i64::MIN),
            WinCol::S(v) => v.get(row).is_none_or(|&x| x == SYMBOL_NULL),
            WinCol::B(v) => v.get(row).is_none_or(|o| o.is_none()),
        }
    }

    /// Packed (order-preserving for numerics) key; `None` = NULL.
    pub(super) fn packed(&self, row: usize) -> Option<u64> {
        match self {
            WinCol::F(v) => v.get(row).and_then(|x| {
                if rel_float_is_null(*x) {
                    None
                } else {
                    // Genuine NaN canonicalised so every NaN payload
                    // packs to the same (greatest) key; -0.0/+0.0 are
                    // peers via `float_ordered_bits`.
                    Some(float_ordered_bits(rel_float_read(*x)))
                }
            }),
            WinCol::I(v) => v
                .get(row)
                .map(|&x| (x as u64) ^ (1u64 << 63))
                .filter(|_| !self.is_null(row)),
            WinCol::T(v) => v
                .get(row)
                .map(|&x| (x as u64) ^ (1u64 << 63))
                .filter(|_| !self.is_null(row)),
            WinCol::S(v) => v
                .get(row)
                .copied()
                .filter(|&x| x != SYMBOL_NULL)
                .map(u64::from),
            WinCol::B(v) => v.get(row).copied().flatten().map(u64::from),
        }
    }

    pub(super) fn scalar(&self, row: usize) -> WVal {
        match self {
            WinCol::F(v) => match v.get(row) {
                Some(&x) if !rel_float_is_null(x) => WVal::F(rel_float_read(x)),
                _ => WVal::Null,
            },
            WinCol::I(v) => match v.get(row) {
                Some(&x) if x != LONG_NULL => WVal::I(x),
                _ => WVal::Null,
            },
            WinCol::T(v) => match v.get(row) {
                Some(&x) if x != i64::MIN => WVal::T(x),
                _ => WVal::Null,
            },
            WinCol::S(v) => match v.get(row) {
                Some(&x) if x != SYMBOL_NULL => WVal::S(x),
                _ => WVal::Null,
            },
            WinCol::B(v) => match v.get(row).copied().flatten() {
                Some(b) => WVal::B(b),
                None => WVal::Null,
            },
        }
    }

    pub(super) fn num_f64(&self, row: usize) -> (f64, u64) {
        match self {
            WinCol::F(v) => match v.get(row) {
                Some(&x) if !rel_float_is_null(x) => (rel_float_read(x), 1),
                _ => (0.0, 0),
            },
            WinCol::I(v) => match v.get(row) {
                Some(&x) if x != LONG_NULL => (x as f64, 1),
                _ => (0.0, 0),
            },
            WinCol::T(v) => match v.get(row) {
                Some(&x) if x != i64::MIN => (x as f64, 1),
                _ => (0.0, 0),
            },
            _ => (0.0, 0),
        }
    }

    pub(super) fn num_i128(&self, row: usize) -> (i128, u64) {
        match self {
            WinCol::F(v) => match v.get(row) {
                Some(&x) if !rel_float_is_null(x) => (rel_float_read(x) as i128, 1),
                _ => (0, 0),
            },
            WinCol::I(v) => match v.get(row) {
                Some(&x) if x != LONG_NULL => (i128::from(x), 1),
                _ => (0, 0),
            },
            WinCol::T(v) => match v.get(row) {
                Some(&x) if x != i64::MIN => (i128::from(x), 1),
                _ => (0, 0),
            },
            _ => (0, 0),
        }
    }
}

pub(super) fn win_plain_column(e: &Expr) -> Option<usize> {
    match e {
        Expr::Column { idx, .. } => Some(*idx),
        _ => None,
    }
}

pub(super) fn wval_cmp(a: WVal, b: WVal) -> std::cmp::Ordering {
    match (a, b) {
        (WVal::F(x), WVal::F(y)) => x.partial_cmp(&y).unwrap_or(std::cmp::Ordering::Equal),
        (WVal::I(x) | WVal::T(x), WVal::I(y) | WVal::T(y)) => x.cmp(&y),
        (WVal::S(x), WVal::S(y)) => x.cmp(&y),
        (WVal::B(x), WVal::B(y)) => x.cmp(&y),
        _ => std::cmp::Ordering::Equal,
    }
}

impl WVal {
    pub(super) fn is_null_like(&self) -> bool {
        matches!(self, WVal::Null)
    }
}

pub(super) fn as_f64_wval(v: WVal) -> f64 {
    match v {
        WVal::F(x) => x,
        WVal::I(x) | WVal::T(x) => x as f64,
        _ => f64::NAN,
    }
}

/// PostgreSQL `ntile` bucket (1-based) for 0-based `pos` in a
/// partition of `m` rows split into `n` buckets as equally as
/// possible: the first `m % n` buckets get one extra row. `n > m`
/// gives every row its own bucket.
pub(super) fn ntile_bucket(pos: usize, m: usize, n: usize) -> usize {
    if n == 0 || m == 0 {
        return 1;
    }
    if n >= m {
        return pos + 1;
    }
    let (base, rem) = (m / n, m % n);
    let big_span = rem * (base + 1);
    if pos < big_span {
        pos / (base + 1) + 1
    } else {
        rem + (pos - big_span) / base + 1
    }
}

/// Typed right-side aggregate argument column for the WINDOW JOIN
/// executor (one value per right-relation row, evaluated once).
pub(super) enum WArg {
    Long(Vec<Option<i64>>),
    Float(Vec<Option<f64>>),
    Ts(Vec<Option<i64>>),
    Bool(Vec<Option<bool>>),
    Text(Vec<Option<String>>),
    Num(Vec<Option<Decimal>>),
    /// `count(*)` (no argument).
    None,
}

impl WArg {
    pub(super) fn is_null(&self, i: usize) -> bool {
        match self {
            WArg::Long(v) => v.get(i).map(|o| o.is_none()).unwrap_or(true),
            WArg::Float(v) => v.get(i).map(|o| o.is_none()).unwrap_or(true),
            WArg::Ts(v) => v.get(i).map(|o| o.is_none()).unwrap_or(true),
            WArg::Bool(v) => v.get(i).map(|o| o.is_none()).unwrap_or(true),
            WArg::Text(v) => v.get(i).map(|o| o.is_none()).unwrap_or(true),
            WArg::Num(v) => v.get(i).map(|o| o.is_none()).unwrap_or(true),
            WArg::None => true,
        }
    }

    pub(super) fn value(&self, i: usize, dict: &SymSnapshot) -> Value {
        let _ = dict;
        match self {
            WArg::Long(v) => v
                .get(i)
                .copied()
                .flatten()
                .map(Value::Long)
                .unwrap_or(Value::Null),
            WArg::Float(v) => v
                .get(i)
                .copied()
                .flatten()
                .map(float_value)
                .unwrap_or(Value::Null),
            WArg::Ts(v) => v
                .get(i)
                .copied()
                .flatten()
                .map(Value::Timestamp)
                .unwrap_or(Value::Null),
            WArg::Bool(v) => v
                .get(i)
                .copied()
                .flatten()
                .map(Value::Bool)
                .unwrap_or(Value::Null),
            WArg::Text(v) => v
                .get(i)
                .cloned()
                .flatten()
                .map(Value::Text)
                .unwrap_or(Value::Null),
            WArg::Num(v) => v
                .get(i)
                .cloned()
                .flatten()
                .map(Value::Numeric)
                .unwrap_or(Value::Null),
            WArg::None => Value::Null,
        }
    }

    /// Ordering of two non-NULL arguments (for the min/max deques).
    pub(super) fn cmp_at(&self, a: usize, b: usize) -> std::cmp::Ordering {
        use std::cmp::Ordering;
        match self {
            WArg::Long(v) | WArg::Ts(v) => v
                .get(a)
                .copied()
                .flatten()
                .cmp(&v.get(b).copied().flatten()),
            WArg::Float(v) => match (v.get(a).copied().flatten(), v.get(b).copied().flatten()) {
                (Some(x), Some(y)) => x.partial_cmp(&y).unwrap_or(Ordering::Equal),
                _ => Ordering::Equal,
            },
            WArg::Bool(v) => v
                .get(a)
                .copied()
                .flatten()
                .cmp(&v.get(b).copied().flatten()),
            WArg::Text(v) => v
                .get(a)
                .and_then(|o| o.as_ref())
                .cmp(&v.get(b).and_then(|o| o.as_ref())),
            WArg::Num(v) => v
                .get(a)
                .cloned()
                .flatten()
                .cmp(&v.get(b).cloned().flatten()),
            WArg::None => Ordering::Equal,
        }
    }
}

/// Evaluate `expr` over `rel` into a typed [`WArg`] column (chunked,
/// mirroring [`eval_over_relation`] but without per-row `Value` s for
/// the common numeric/timestamp/bool shapes).
pub(super) fn eval_warg(
    rel: &Relation,
    expr: &Expr,
    ty: SqlType,
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Result<WArg> {
    let mut out = match ty {
        SqlType::Float | SqlType::Real => WArg::Float(Vec::with_capacity(rel.len)),
        SqlType::Timestamp => WArg::Ts(Vec::with_capacity(rel.len)),
        SqlType::Bool => WArg::Bool(Vec::with_capacity(rel.len)),
        SqlType::Symbol | SqlType::Text | SqlType::TypedText(_, _) | SqlType::Null => {
            WArg::Text(Vec::with_capacity(rel.len))
        }
        SqlType::Numeric(_) => WArg::Num(Vec::with_capacity(rel.len)),
        _ => WArg::Long(Vec::with_capacity(rel.len)),
    };
    let mut start = 0;
    while start < rel.len {
        check_token(cancel)?;
        let end = (start + CHUNK_ROWS).min(rel.len);
        let chunk = relation_chunk(rel, start..end, dict, now_ns);
        let vec = eval_expr(expr, &chunk)?;
        for i in 0..chunk.len {
            let s = vec.get_scalar(i, dict);
            match &mut out {
                WArg::Long(v) => v.push(match s {
                    ScalarRef::Long(x) | ScalarRef::Timestamp(x) => Some(x),
                    ScalarRef::Float(f) if f.is_finite() => Some(f.trunc() as i64),
                    _ => match s.to_value(dict) {
                        Value::Long(x) | Value::Timestamp(x) => Some(x),
                        _ => None,
                    },
                }),
                WArg::Ts(v) => v.push(match s {
                    ScalarRef::Timestamp(x) | ScalarRef::Long(x) => Some(x),
                    _ => match s.to_value(dict) {
                        Value::Timestamp(x) | Value::Long(x) => Some(x),
                        _ => None,
                    },
                }),
                WArg::Float(v) => v.push(match s {
                    ScalarRef::Float(f) => Some(f),
                    ScalarRef::Long(x) => Some(x as f64),
                    ScalarRef::Timestamp(x) => Some(x as f64),
                    ScalarRef::Numeric8(c, scale) => Some(Decimal::from_coeff8(c, scale).to_f64()),
                    ScalarRef::Numeric16(c, scale) => {
                        Some(Decimal::from_coeff16(c, scale).to_f64())
                    }
                    ScalarRef::Decimal(d) => Some(d.to_f64()),
                    _ => None,
                }),
                WArg::Bool(v) => v.push(match s {
                    ScalarRef::Bool(b) => Some(b),
                    _ => match s.to_value(dict) {
                        Value::Bool(b) => Some(b),
                        _ => None,
                    },
                }),
                WArg::Text(v) => v.push(match s {
                    ScalarRef::Text(t) => Some(t.to_string()),
                    ScalarRef::Symbol(idx) => dict.get(idx).map(|t| t.to_string()),
                    _ => match s.to_value(dict) {
                        Value::Text(t) => Some(t),
                        _ => None,
                    },
                }),
                WArg::Num(v) => v.push(match s {
                    ScalarRef::Long(x) => Some(Decimal::from_i64(x)),
                    ScalarRef::Float(f) => Some(Decimal::from_f64(f)),
                    ScalarRef::Numeric8(c, scale) => Some(Decimal::from_coeff8(c, scale)),
                    ScalarRef::Numeric16(c, scale) => Some(Decimal::from_coeff16(c, scale)),
                    ScalarRef::Decimal(d) => Some(d.clone()),
                    _ => None,
                }),
                WArg::None => {}
            }
        }
        start = end;
    }
    Ok(out)
}

fn warg_i128(arg: &WArg, row: usize) -> Result<Option<i128>> {
    Ok(match arg {
        WArg::Long(v) | WArg::Ts(v) => v.get(row).copied().flatten().map(i128::from),
        WArg::Float(v) => match v.get(row).copied().flatten() {
            Some(f) => Some(float_value_to_i128(f)?),
            None => None,
        },
        WArg::Num(v) => match v.get(row).cloned().flatten() {
            Some(d) => Some(float_value_to_i128(d.to_f64())?),
            None => None,
        },
        _ => None,
    })
}

fn warg_f64(arg: &WArg, row: usize) -> Option<f64> {
    match arg {
        WArg::Long(v) | WArg::Ts(v) => v.get(row).copied().flatten().map(|x| x as f64),
        WArg::Float(v) => v.get(row).copied().flatten(),
        WArg::Num(v) => v.get(row).cloned().flatten().map(|d| d.to_f64()),
        _ => None,
    }
}

fn warg_decimal(arg: &WArg, row: usize) -> Option<Decimal> {
    match arg {
        WArg::Long(v) | WArg::Ts(v) => v.get(row).copied().flatten().map(Decimal::from_i64),
        WArg::Float(v) => v.get(row).copied().flatten().map(Decimal::from_f64),
        WArg::Num(v) => v.get(row).cloned().flatten(),
        _ => None,
    }
}

/// Sliding-window state for one aggregate in a WINDOW JOIN sweep.
pub(super) enum WState {
    Count(u64),
    SumLong(i128, u64),
    /// Compensated float sum + count (sliding window, add/remove).
    SumFloat(CompensatedSum, u64),
    SumDec(Decimal, u64),
    AvgLong(i128, u64),
    /// Compensated float sum + count (sliding window, add/remove).
    AvgFloat(CompensatedSum, u64),
    AvgDec(Decimal, u64),
    /// Monotone deque of right-relation row indexes in segment order;
    /// the front is the current extremum.
    MinMax(VecDeque<usize>, bool),
    /// Queue of the segment's non-NULL right-relation row indexes, in
    /// segment order; front/back answer FIRST/LAST.
    FirstLast(VecDeque<usize>),
    /// No sliding maintenance: rescanned per left row at finalize.
    Fallback,
}

pub(super) fn wstate_new(def: &AggregateDef) -> WState {
    if def.distinct {
        return WState::Fallback;
    }
    match def.func {
        AggFunc::Count => WState::Count(0),
        AggFunc::Sum => {
            if matches!(def.ty, SqlType::Float | SqlType::Real) {
                WState::SumFloat(CompensatedSum::default(), 0)
            } else if matches!(def.arg.as_ref().map(|a| a.ty()), Some(SqlType::Numeric(_))) {
                WState::SumDec(Decimal::zero(0), 0)
            } else {
                WState::SumLong(0, 0)
            }
        }
        AggFunc::Avg => {
            if matches!(
                def.arg.as_ref().map(|a| a.ty()),
                Some(SqlType::Float) | Some(SqlType::Real)
            ) {
                WState::AvgFloat(CompensatedSum::default(), 0)
            } else if matches!(def.arg.as_ref().map(|a| a.ty()), Some(SqlType::Numeric(_))) {
                WState::AvgDec(Decimal::zero(0), 0)
            } else {
                WState::AvgLong(0, 0)
            }
        }
        AggFunc::Min => WState::MinMax(VecDeque::new(), false),
        AggFunc::Max => WState::MinMax(VecDeque::new(), true),
        AggFunc::First | AggFunc::Last => WState::FirstLast(VecDeque::new()),
        _ => WState::Fallback,
    }
}

/// Whether a row passes an aggregate's trailing FILTER flag operand
/// (`first()`/`last()` carry `FILTER (WHERE p)` as a trailing boolean
/// argument — see `plan_aggregate`). Mirrors the generic kernel in
/// `update_agg`: no flag operand means every row competes; a flag
/// that is not TRUE (FALSE or NULL) rejects the row outright. The
/// planner types the flag Bool/Null, and `eval_warg` materialises a
/// Null-typed flag as a non-Bool column whose rows never read TRUE,
/// which is exactly the NULL-flag rejection.
fn warg_flag_passes(extras: &[WArg], row: usize) -> bool {
    match extras.first() {
        None => true,
        Some(WArg::Bool(v)) => matches!(v.get(row), Some(Some(true))),
        Some(_) => false,
    }
}

pub(super) fn wstate_add(
    st: &mut WState,
    def: &AggregateDef,
    arg: &WArg,
    extras: &[WArg],
    row: usize,
    _pos: usize,
) -> Result<()> {
    use std::cmp::Ordering;
    match st {
        WState::Count(n) => {
            if def.star || !arg.is_null(row) {
                *n += 1;
            }
        }
        WState::SumLong(sum, n) => {
            if let Some(x) = warg_i128(arg, row)? {
                *sum = sum
                    .checked_add(x)
                    .ok_or_else(|| Error::Overflow("sum overflowed".into()))?;
                *n += 1;
            }
        }
        WState::SumFloat(sum, n) => {
            if let Some(x) = warg_f64(arg, row) {
                sum.push(x);
                *n += 1;
            }
        }
        WState::SumDec(sum, n) => {
            if let Some(d) = warg_decimal(arg, row) {
                *sum = sum.add(&d)?;
                *n += 1;
            }
        }
        WState::AvgLong(sum, n) => {
            if let Some(x) = warg_i128(arg, row)? {
                *sum = sum
                    .checked_add(x)
                    .ok_or_else(|| Error::Overflow("avg sum overflowed".into()))?;
                *n += 1;
            }
        }
        WState::AvgFloat(sum, n) => {
            if let Some(x) = warg_f64(arg, row) {
                sum.push(x);
                *n += 1;
            }
        }
        WState::AvgDec(sum, n) => {
            if let Some(d) = warg_decimal(arg, row) {
                *sum = sum.add(&d)?;
                *n += 1;
            }
        }
        WState::MinMax(deque, is_max) => {
            if !arg.is_null(row) {
                while let Some(&back) = deque.back() {
                    let ord = arg.cmp_at(back, row);
                    let pop = if *is_max {
                        ord == Ordering::Less
                    } else {
                        ord == Ordering::Greater
                    };
                    if !pop {
                        break;
                    }
                    deque.pop_back();
                }
                deque.push_back(row);
            }
        }
        WState::FirstLast(queue) => {
            // Every passing row queues, NULL-valued rows included:
            // the extremal row wins even when its value is NULL
            // (#293). A row rejected by FILTER (issue #365) never
            // queues, so it can never win first/last; the queue
            // removal side needs no matching check because a
            // rejected row was never queued.
            if warg_flag_passes(extras, row) {
                queue.push_back(row);
            }
        }
        WState::Fallback => {}
    }
    Ok(())
}

pub(super) fn wstate_remove(
    st: &mut WState,
    def: &AggregateDef,
    arg: &WArg,
    row: usize,
    _pos: usize,
) -> Result<()> {
    match st {
        WState::Count(n) => {
            if def.star || !arg.is_null(row) {
                *n = n.saturating_sub(1);
            }
        }
        WState::SumLong(sum, n) => {
            if let Some(x) = warg_i128(arg, row)? {
                *sum = sum
                    .checked_sub(x)
                    .ok_or_else(|| Error::Overflow("sum overflowed".into()))?;
                *n = n.saturating_sub(1);
            }
        }
        WState::SumFloat(sum, n) => {
            if let Some(x) = warg_f64(arg, row) {
                // Compensated subtraction; a plain `-= x` would lose the
                // low-order bits the matching `push(x)` retained.
                sum.remove(x);
                *n = n.saturating_sub(1);
            }
        }
        WState::SumDec(sum, n) => {
            if let Some(d) = warg_decimal(arg, row) {
                *sum = sum.sub(&d)?;
                *n = n.saturating_sub(1);
            }
        }
        WState::AvgLong(sum, n) => {
            if let Some(x) = warg_i128(arg, row)? {
                *sum = sum
                    .checked_sub(x)
                    .ok_or_else(|| Error::Overflow("avg sum overflowed".into()))?;
                *n = n.saturating_sub(1);
            }
        }
        WState::AvgFloat(sum, n) => {
            if let Some(x) = warg_f64(arg, row) {
                sum.remove(x);
                *n = n.saturating_sub(1);
            }
        }
        WState::AvgDec(sum, n) => {
            if let Some(d) = warg_decimal(arg, row) {
                *sum = sum.sub(&d)?;
                *n = n.saturating_sub(1);
            }
        }
        WState::MinMax(deque, _) => {
            if deque.front() == Some(&row) {
                deque.pop_front();
            }
        }
        WState::FirstLast(queue) => {
            if queue.front() == Some(&row) {
                queue.pop_front();
            }
        }
        WState::Fallback => {}
    }
    Ok(())
}

/// Finalize one sliding state over the current segment (`seg` holds
/// right-relation row indexes in segment order; fallback aggregates
/// rescan it).
pub(super) fn wstate_finalize(
    st: &WState,
    def: &AggregateDef,
    arg: &WArg,
    extras: &[WArg],
    seg: &[usize],
    dict: &SymSnapshot,
) -> Result<Value> {
    let state = match st {
        WState::Count(n) => AggState {
            kind: AggKind::Count(*n),
            seen: None,
        },
        WState::SumLong(sum, n) => AggState {
            kind: AggKind::SumLong(*sum, *n),
            seen: None,
        },
        WState::SumFloat(sum, n) => AggState {
            kind: AggKind::SumFloat(*sum, *n),
            seen: None,
        },
        WState::SumDec(sum, n) => AggState {
            kind: AggKind::SumDecimal(sum.clone(), *n),
            seen: None,
        },
        WState::AvgLong(sum, n) => AggState {
            kind: AggKind::AvgLong(*sum, *n),
            seen: None,
        },
        WState::AvgFloat(sum, n) => AggState {
            kind: AggKind::AvgFloat(*sum, *n),
            seen: None,
        },
        WState::AvgDec(sum, n) => AggState {
            kind: AggKind::AvgDecimal(sum.clone(), *n),
            seen: None,
        },
        WState::MinMax(deque, is_max) => {
            let best = deque.front().map(|&r| arg.value(r, dict));
            AggState {
                kind: AggKind::MinMax(best, *is_max),
                seen: None,
            }
        }
        WState::FirstLast(queue) => {
            let picked = match def.func {
                AggFunc::Last => queue.back().map(|&r| arg.value(r, dict)),
                _ => queue.front().map(|&r| arg.value(r, dict)),
            };
            AggState {
                kind: match def.func {
                    AggFunc::Last => AggKind::Last(picked.map(|value| FlVal { ord: None, value })),
                    _ => AggKind::First(picked.map(|value| FlVal { ord: None, value })),
                },
                seen: None,
            }
        }
        WState::Fallback => {
            let mut state = fresh_agg_state(def);
            for &r in seg {
                let v = arg.value(r, dict);
                // Financial aggregates carry a second operand (the
                // weight/value or the percentile fraction) in
                // `extra_args`; feed every operand, exactly like the
                // GROUP BY path (`run_agg_chunk`). Passing only the
                // primary argument would silently skip every row
                // (`wavg`/`vwap`/`weighted_sum`) or lose the fraction
                // (`percentile_*` -> always NULL).
                let extra_vals: Vec<Value> = extras.iter().map(|e| e.value(r, dict)).collect();
                let mut args: Vec<Option<&Value>> = Vec::with_capacity(1 + extra_vals.len());
                args.push(Some(&v));
                args.extend(extra_vals.iter().map(Some));
                // Window-join segments are (time, storage)-sorted:
                // positional first/last (`None` ord) is exact here.
                update_agg(&mut state, def, &args, &[], dict, None)?;
            }
            return finalize_agg(&state, def, dict);
        }
    };
    finalize_agg(&state, def, dict)
}
