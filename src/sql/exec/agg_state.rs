use super::*;

/// Numerically stable Welford update of `(n, mean, m2)` with one
/// value, accumulated on deviations from `shift` (the first sample).
/// Shifting keeps the running mean small, so values clustered around
/// a large offset (e.g. 1e9) keep full precision — unshifted Welford
/// still loses ~ulp(offset) per step in the mean.
/// One PostgreSQL float8 variance transition (fitted against PG
/// 18.7; see `pgfit` notes in the round-3 report): the running sum
/// `sum_x` carries the mean (`mean = sum_x / n`, recomputed per
/// step), and the M2 term is `((delta * delta) * (n - 1)) / n`
/// evaluated left-to-right — so the *intermediate* overflow of
/// that product is a 22003 even when the final variance would be
/// finite (e.g. `{0, 0, 1e154}`, `{1e154, -1e154}`), a sum overflow
/// is a 22003 (`{1e308, 1e308}`), and whichever of {overflow,
/// non-finite input} happens first in sequence decides the result
/// (overflow errors immediately; a non-finite input poisons to
/// NaN and suppresses later overflow).
pub(super) fn welford_push(
    n: &mut u64,
    mean: &mut f64,
    m2: &mut f64,
    sum_x: &mut f64,
    nonfinite: &mut bool,
    overflow: &mut bool,
    x: f64,
) {
    if *overflow {
        *n += 1;
        return;
    }
    *n += 1;
    if *nonfinite {
        return;
    }
    if !x.is_finite() {
        // PG: variance over any non-finite input is NaN (H3/F2),
        // even a computed NaN input (the previous NaN-as-NULL
        // sentinel swallowed those before this point — fixed by
        // the escaped computed-NaN payload in relation columns).
        *nonfinite = true;
        *mean = f64::NAN;
        *m2 = f64::NAN;
        return;
    }
    let sum_old = *sum_x;
    *sum_x += x;
    if sum_x.is_infinite() {
        *overflow = true;
        *mean = f64::NAN;
        *m2 = f64::NAN;
        return;
    }
    if *n == 1 {
        *mean = x;
        return;
    }
    let mean_old = sum_old / (*n - 1) as f64;
    let delta = x - mean_old;
    *mean = *sum_x / *n as f64;
    // Left-to-right evaluation is load-bearing (PG par: the
    // product `delta*delta*(n-1)` overflowing is the 22003, even
    // though dividing by `n` afterwards could have recovered).
    let term = (delta * delta * (*n - 1) as f64) / *n as f64;
    *m2 += term;
    if m2.is_infinite() {
        *overflow = true;
        *mean = f64::NAN;
        *m2 = f64::NAN;
    }
}

/// Final variance/stddev value from Welford state: `22003` when
/// the recurrence overflowed (F3), NaN when any non-finite input
/// was seen first (PostgreSQL), else the value. The caller handles
/// the too-few-inputs NULL case.
pub(super) fn welford_finalize(
    m2: f64,
    denom: u64,
    nonfinite: bool,
    overflow: bool,
    sqrt: bool,
) -> Result<Value> {
    if overflow {
        return Err(Error::Overflow("value out of range: overflow".into()));
    }
    if nonfinite {
        return Ok(float_value(f64::NAN));
    }
    let var = clamp_var(m2 / denom as f64);
    Ok(float_value(if sqrt { var.sqrt() } else { var }))
}

/// Chan et al. parallel merge of Welford state `b` into `a`.
/// Precedence follows the sequential transition: an overflow or
/// a non-finite input in `a` decides before `b` is examined;
/// within `b`, overflow likewise precedes non-finite.
fn welford_merge(
    an: &mut u64,
    amean: &mut f64,
    am2: &mut f64,
    asum_x: &mut f64,
    anonfinite: &mut bool,
    aoverflow: &mut bool,
    bn: u64,
    bmean: f64,
    bm2: f64,
    bsum_x: f64,
    bnonfinite: bool,
    boverflow: bool,
) {
    if bn == 0 {
        return;
    }
    if *an == 0 {
        *an = bn;
        *amean = bmean;
        *am2 = bm2;
        *asum_x = bsum_x;
        *anonfinite = bnonfinite;
        *aoverflow = boverflow;
        return;
    }
    let total = *an + bn;
    if *aoverflow || *anonfinite {
        *an = total;
        return;
    }
    if boverflow {
        *aoverflow = true;
        *amean = f64::NAN;
        *am2 = f64::NAN;
        *an = total;
        return;
    }
    if bnonfinite {
        *anonfinite = true;
        *amean = f64::NAN;
        *am2 = f64::NAN;
        *an = total;
        return;
    }
    let sum_x = *asum_x + bsum_x;
    if sum_x.is_infinite() {
        *aoverflow = true;
        *amean = f64::NAN;
        *am2 = f64::NAN;
        *an = total;
        return;
    }
    let delta = bmean - *amean;
    if !delta.is_finite() {
        *aoverflow = true;
        *amean = f64::NAN;
        *am2 = f64::NAN;
        *an = total;
        return;
    }
    let term = (delta * delta * (*an as f64 * bn as f64)) / total as f64;
    let merged = *am2 + bm2 + term;
    if merged.is_infinite() {
        *aoverflow = true;
        *amean = f64::NAN;
        *am2 = f64::NAN;
        *an = total;
        return;
    }
    *am2 = merged;
    *asum_x = sum_x;
    *amean = sum_x / total as f64;
    *an = total;
}

/// Accumulator kind for a non-distinct aggregate; also the fold
/// target for [`AggKind::DistinctValues`] at finalize.
pub(super) fn plain_accum_kind(def: &AggregateDef) -> AggKind {
    match def.func {
        AggFunc::Count => AggKind::Count(0),
        AggFunc::Sum => {
            // sum(real) accumulates in f64 and rounds to f32 at
            // finalize/append (§8.3 D16 deviation); sum(float) in f64;
            // integer-family sums accumulate i128 (PG widens to bigint,
            // and sum(bigint) finalizes to numeric via the def type);
            // numeric arguments accumulate exact Decimals (§11.4).
            if matches!(def.ty, SqlType::Float | SqlType::Real) {
                AggKind::SumFloat(CompensatedSum::default(), 0)
            } else if matches!(def.arg.as_ref().map(|a| a.ty()), Some(SqlType::Numeric(_))) {
                AggKind::SumDecimal(Decimal::zero(0), 0)
            } else {
                AggKind::SumLong(0, 0)
            }
        }
        AggFunc::Avg => {
            if matches!(
                def.arg.as_ref().map(|a| a.ty()),
                Some(SqlType::Float) | Some(SqlType::Real)
            ) {
                AggKind::AvgFloat(CompensatedSum::default(), 0)
            } else if matches!(def.arg.as_ref().map(|a| a.ty()), Some(SqlType::Numeric(_))) {
                AggKind::AvgDecimal(Decimal::zero(0), 0)
            } else {
                AggKind::AvgLong(0, 0)
            }
        }
        AggFunc::Min => AggKind::MinMax(None, false),
        AggFunc::Max => AggKind::MinMax(None, true),
        AggFunc::First => AggKind::First(None),
        AggFunc::Last => AggKind::Last(None),
        AggFunc::StddevSamp | AggFunc::StddevPop | AggFunc::VarSamp | AggFunc::VarPop => {
            AggKind::Welford {
                n: 0,
                mean: 0.0,
                m2: 0.0,
                sum_x: 0.0,
                nonfinite: false,
                overflow: false,
                sample: matches!(def.func, AggFunc::StddevSamp | AggFunc::VarSamp),
                sqrt: matches!(def.func, AggFunc::StddevSamp | AggFunc::StddevPop),
            }
        }
        AggFunc::Median => AggKind::Median(Vec::new()),
        AggFunc::ArrayAgg => AggKind::List(Vec::new()),
        AggFunc::StringAgg => AggKind::StrList(Vec::new(), def.delim.clone()),
        AggFunc::PercentileCont
        | AggFunc::PercentileDisc
        | AggFunc::WAvg
        | AggFunc::VWap
        | AggFunc::WeightedSum
        | AggFunc::CovarSamp
        | AggFunc::CovarPop
        | AggFunc::Corr => AggKind::Financial(FinAggState::new(def)),
        AggFunc::Ext(ext) => AggKind::Ext(ExtAggState::new(ext, def)),
    }
}

pub(super) fn merge_agg(dst: &mut AggState, src: AggState, dict: &SymSnapshot) -> Result<()> {
    // Collecting distinct aggregates (`DistinctValues`, and the
    // `array_agg`/`string_agg` lists under DISTINCT) must drop src
    // values already present in dst, so snapshot dst's seen set
    // before the union below.
    let dst_seen_before: Option<HashSet<KeyVal>> = if dst.seen.is_some()
        && matches!(
            (&dst.kind, &src.kind),
            (AggKind::DistinctValues(_), AggKind::DistinctValues(_))
                | (AggKind::List(_), AggKind::List(_))
                | (AggKind::StrList(_, _), AggKind::StrList(_, _))
        ) {
        dst.seen.clone()
    } else {
        None
    };
    if let (Some(dst_seen), Some(src_seen)) = (&mut dst.seen, &src.seen) {
        dst_seen.extend(src_seen.iter().cloned());
    }
    // For COUNT(DISTINCT..) the merged count is the size of the union,
    // not the sum of per-chunk counts.
    let distinct_count = dst.seen.as_ref().map(|seen| seen.len() as u64);
    match (&mut dst.kind, src.kind) {
        (AggKind::Count(n), AggKind::Count(m)) => {
            *n = distinct_count.unwrap_or(*n + m);
        }
        (AggKind::SumLong(a, x), AggKind::SumLong(b, y)) => {
            *a = a
                .checked_add(b)
                .ok_or_else(|| Error::Overflow("sum overflowed".into()))?;
            *x += y;
        }
        (AggKind::SumFloat(a, x), AggKind::SumFloat(b, y)) => {
            a.merge(b);
            *x += y;
        }
        (AggKind::AvgLong(a, x), AggKind::AvgLong(b, y)) => {
            *a = a
                .checked_add(b)
                .ok_or_else(|| Error::Overflow("avg sum overflowed".into()))?;
            *x += y;
        }
        (AggKind::AvgFloat(a, x), AggKind::AvgFloat(b, y)) => {
            a.merge(b);
            *x += y;
        }
        (AggKind::SumDecimal(a, x), AggKind::SumDecimal(b, y)) => {
            *a = a.add(&b)?;
            *x += y;
        }
        (AggKind::AvgDecimal(a, x), AggKind::AvgDecimal(b, y)) => {
            *a = a.add(&b)?;
            *x += y;
        }
        (AggKind::MinMax(dst_best, is_max), AggKind::MinMax(src_best, _)) => {
            if let Some(candidate) = src_best {
                let replace = match dst_best {
                    None => true,
                    Some(current) => {
                        let ord = compare_values(&candidate, current, dict);
                        if *is_max {
                            ord == std::cmp::Ordering::Greater
                        } else {
                            ord == std::cmp::Ordering::Less
                        }
                    }
                };
                if replace {
                    *dst_best = Some(candidate);
                }
            }
        }
        (AggKind::First(dst_slot), AggKind::First(src_slot)) => {
            // Partial merge by the same (ts, seq) comparison as the
            // per-row update, so parallel chunks merge exactly.
            let replace = match (&dst_slot, &src_slot) {
                (None, Some(_)) => true,
                (Some(d), Some(s)) => match (d.ord, s.ord) {
                    (Some(dc), Some(sc)) => sc < dc,
                    _ => false,
                },
                _ => false,
            };
            if replace {
                *dst_slot = src_slot;
            }
        }
        (AggKind::Last(dst_slot), AggKind::Last(src_slot)) => {
            let replace = match (&dst_slot, &src_slot) {
                (None, Some(_)) => true,
                (Some(d), Some(s)) => match (d.ord, s.ord) {
                    (Some(dc), Some(sc)) => sc >= dc,
                    _ => true,
                },
                _ => false,
            };
            if replace {
                *dst_slot = src_slot;
            }
        }
        (
            AggKind::Welford {
                n,
                mean,
                m2,
                sum_x,
                nonfinite,
                overflow,
                ..
            },
            AggKind::Welford {
                n: bn,
                mean: bmean,
                m2: bm2,
                sum_x: bsum_x,
                nonfinite: bnonfinite,
                overflow: boverflow,
                ..
            },
        ) => {
            welford_merge(
                n, mean, m2, sum_x, nonfinite, overflow, bn, bmean, bm2, bsum_x, bnonfinite,
                boverflow,
            );
        }
        (AggKind::Median(dst), AggKind::Median(mut src)) => {
            dst.append(&mut src);
        }
        (AggKind::DistinctValues(dst_vals), AggKind::DistinctValues(src_vals)) => {
            match &dst_seen_before {
                Some(before) => {
                    for v in src_vals {
                        if !before.contains(&KeyVal::of(&v)) {
                            dst_vals.push(v);
                        }
                    }
                }
                None => dst_vals.extend(src_vals),
            }
        }
        (AggKind::List(dst), AggKind::List(mut src)) => {
            if let Some(before) = &dst_seen_before {
                src.retain(|(v, _)| !before.contains(&KeyVal::of(v)));
            }
            dst.append(&mut src);
        }
        (AggKind::StrList(dst, _), AggKind::StrList(mut src, _)) => {
            if let Some(before) = &dst_seen_before {
                src.retain(|(v, _)| !before.contains(&KeyVal::of(v)));
            }
            dst.append(&mut src);
        }
        (AggKind::Financial(dst), AggKind::Financial(src)) => {
            dst.merge(src)?;
        }
        (AggKind::Ext(dst), AggKind::Ext(src)) => {
            dst.merge(src, dict)?;
        }
        _ => {
            return Err(Error::TypeError(
                "aggregate state kind mismatch while merging (internal)".into(),
            ))
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Typed aggregate kernels (fast path)
// ---------------------------------------------------------------------------

/// Odd-count median element: Longs report as float, everything else
/// is taken as-is (matching the planned `median` result type).
fn median_odd_value(v: &Value) -> Value {
    match v {
        Value::Long(v) => float_value(*v as f64),
        other => other.clone(),
    }
}

/// Even-count median of the two middle values: numeric/timestamp
/// inputs average the middles, everything else takes the lower one.
fn median_even_values(a: &Value, b: &Value) -> Result<Value> {
    Ok(match (a, b) {
        // Split before adding so even the extremes of f64 cannot overflow
        // the intermediate sum. Longs are exact integers but the result is
        // a float, so route them through f64 as before (i64 -> f64 cannot
        // overflow); i128 is used where an integer result is required.
        (Value::Long(x), Value::Long(y)) => float_value((*x as f64) / 2.0 + (*y as f64) / 2.0),
        (Value::Float(x), Value::Float(y)) => float_value(x / 2.0 + y / 2.0),
        (Value::Long(x), Value::Float(y)) => float_value((*x as f64) / 2.0 + y / 2.0),
        (Value::Float(x), Value::Long(y)) => float_value(x / 2.0 + (*y as f64) / 2.0),
        (Value::Timestamp(x), Value::Timestamp(y)) => Value::Timestamp(ns_midpoint(*x, *y)),
        (Value::Date(x), Value::Date(y)) => Value::Date(ns_midpoint(*x, *y)),
        (Value::Time(x), Value::Time(y)) => Value::Time(ns_midpoint(*x, *y)),
        (Value::TimestampTz(x), Value::TimestampTz(y)) => Value::TimestampTz(ns_midpoint(*x, *y)),
        (Value::Numeric(x), Value::Numeric(y)) => {
            Value::Numeric(x.add(y)?.div(&Decimal::from_i64(2))?)
        }
        _ => a.clone(),
    })
}

/// Median of collected non-NULL values: odd n takes the middle value,
/// even n averages the two middles for numeric/timestamp inputs and
/// takes the lower middle otherwise. Long middles report as float
/// (matching the planned `median` result type).
///
/// Homogeneous `Float`/`Long`/`Timestamp`/`Date` inputs (the shape a
/// single typed column produces) are selected with
/// `select_nth_unstable` (introselect, O(n) average) on the raw
/// scalars instead of sorting `Value` s: the comparator is the exact
/// total order the sort would have used (`f64::partial_cmp` on
/// non-NaN values, integer order otherwise), and the even-count
/// averaging arithmetic is identical. NaN or `-0.0` floats, NULLs and
/// mixed/non-numeric inputs keep the original sorted-`Value` path
/// for small inputs and a `compare_values` quickselect for large
/// ones, so their results are unchanged.
pub(crate) fn median_value(values: &[Value], dict: &SymSnapshot) -> Result<Value> {
    if values.is_empty() {
        return Ok(Value::Null);
    }
    // One classification pass: a homogeneous family we can select on
    // raw scalars, or `None` for shapes that keep the `Value` path
    // (mixed families, NULLs, NaN/`-0.0` floats whose sorted position
    // among equals is observable in the result).
    #[derive(Clone, Copy, PartialEq)]
    enum Fam {
        Float,
        Long,
        Timestamp,
        Date,
    }
    let mut fam: Option<Fam> = None;
    let mut raw_ok = true;
    for v in values {
        let f = match v {
            Value::Float(x) => {
                if x.is_nan() || (*x == 0.0 && x.is_sign_negative()) {
                    raw_ok = false;
                }
                Fam::Float
            }
            Value::Long(_) => Fam::Long,
            Value::Timestamp(_) => Fam::Timestamp,
            Value::Date(_) => Fam::Date,
            _ => {
                raw_ok = false;
                Fam::Float
            }
        };
        match fam {
            None => fam = Some(f),
            Some(cur) if cur == f => {}
            Some(_) => raw_ok = false,
        }
        if !raw_ok {
            break;
        }
    }
    if raw_ok {
        match fam {
            Some(Fam::Float) => {
                let mut xs: Vec<f64> = values
                    .iter()
                    .map(|v| match v {
                        Value::Float(x) => *x,
                        _ => unreachable!("classified float"),
                    })
                    .collect();
                return Ok(median_f64_slice(&mut xs));
            }
            Some(Fam::Long) => {
                let mut xs: Vec<i64> = values
                    .iter()
                    .map(|v| match v {
                        Value::Long(x) => *x,
                        _ => unreachable!("classified long"),
                    })
                    .collect();
                let n = xs.len();
                let mid = n / 2;
                if n % 2 == 1 {
                    let v = kth_i64(&mut xs, mid);
                    return Ok(float_value(v as f64));
                }
                let (a, b) = kth_pair_i64(&mut xs, mid - 1);
                return Ok(float_value(a as f64 / 2.0 + b as f64 / 2.0));
            }
            Some(Fam::Timestamp) => {
                let mut xs: Vec<i64> = values
                    .iter()
                    .map(|v| match v {
                        Value::Timestamp(x) => *x,
                        _ => unreachable!("classified timestamp"),
                    })
                    .collect();
                let n = xs.len();
                let mid = n / 2;
                if n % 2 == 1 {
                    return Ok(Value::Timestamp(kth_i64(&mut xs, mid)));
                }
                let (a, b) = kth_pair_i64(&mut xs, mid - 1);
                return Ok(Value::Timestamp(ns_midpoint(a, b)));
            }
            Some(Fam::Date) => {
                let mut xs: Vec<i64> = values
                    .iter()
                    .map(|v| match v {
                        Value::Date(x) => *x,
                        _ => unreachable!("classified date"),
                    })
                    .collect();
                let n = xs.len();
                let mid = n / 2;
                if n % 2 == 1 {
                    return Ok(Value::Date(kth_i64(&mut xs, mid)));
                }
                let (a, b) = kth_pair_i64(&mut xs, mid - 1);
                return Ok(Value::Date(ns_midpoint(a, b)));
            }
            None => unreachable!("non-empty input classified"),
        }
    }
    // Generic `Value` path: full sort for small inputs (byte-identical
    // to the historical behaviour), introselect for large ones.
    let mut sorted: Vec<Value> = values.to_vec();
    let n = sorted.len();
    let mid = n / 2;
    if n <= 128 {
        sorted.sort_by(|a, b| compare_values(a, b, dict));
        if n % 2 == 1 {
            return Ok(median_odd_value(&sorted[mid]));
        }
        return median_even_values(&sorted[mid - 1], &sorted[mid]);
    }
    let cmp = |a: &Value, b: &Value| compare_values(a, b, dict);
    if n % 2 == 1 {
        let (_, picked, _) = sorted.select_nth_unstable_by(mid, cmp);
        return Ok(median_odd_value(picked));
    }
    let (_, lo, hi) = sorted.select_nth_unstable_by(mid - 1, cmp);
    let lo = lo.clone();
    let hi = hi
        .iter()
        .min_by(|a, b| cmp(a, b))
        .expect("right partition non-empty")
        .clone();
    median_even_values(&lo, &hi)
}

/// Median of a mutable float buffer (no NaNs): middle value for odd
/// counts, `a / 2 + b / 2` of the two middles for even counts — the
/// same split-before-add arithmetic [`median_even_values`] uses.
pub(super) fn median_f64_slice(xs: &mut [f64]) -> Value {
    let n = xs.len();
    let mid = n / 2;
    if n % 2 == 1 {
        return float_value(kth_f64(xs, mid));
    }
    let (a, b) = kth_pair_f64(xs, mid - 1);
    float_value(a / 2.0 + b / 2.0)
}

/// Open-addressing single-word key table for the one-key packed
/// grouping path: 16-byte slots, linear probing, one Fx-style mix per
/// probe. The NULL flag rides in the top bit of the stored gid
/// (`u32::MAX` marks an empty slot; real gids are far below 2^31).
#[derive(Clone, Copy)]
pub(super) struct SingleSlot {
    pub(super) word: u64,
    pub(super) gid: u32,
}

/// SoA-friendly per-group accumulator for the typed path. First/Last
/// hold a chunk row index during accumulation and are materialized to
/// `Val` once per distinct group at chunk end.
#[derive(Clone)]
pub(super) enum Acc {
    Count(u64),
    SumLong(i128, u64),
    /// Compensated float sum + count (typed fast path).
    SumFloat(CompensatedSum, u64),
    AvgLong(i128, u64),
    /// Compensated float sum + count (typed fast path).
    AvgFloat(CompensatedSum, u64),
    /// Typed same-scale numeric sum/avg over fixed-tier columns
    /// (design §11.4): coefficients accumulate in `i128` (promoting
    /// to exact `Decimal` on overflow or scale change) instead of
    /// per-row `Decimal` adds. Finalisation reproduces the generic
    /// path's scale/dscale exactly (see `num_dec_at_scale`).
    SumNum(NumSumState),
    AvgNum(NumSumState),
    /// Typed weighted accumulator for `wavg`/`vwap`/`weighted_sum`
    /// over float/real/integer columns: `sum(w*v)` and `sum(w)`,
    /// accumulated in f64 exactly like the generic `FinAggState::Weighted`
    /// so results stay bit-identical regardless of chunk/thread layout.
    /// Compensated weighted accumulators `sum(w*v)` and `sum(w)` for
    /// wavg/vwap/weighted_sum, mirroring the compensated `FinAggState::Weighted`.
    WFloat {
        swv: CompensatedSum,
        sw: CompensatedSum,
        n: u64,
        sum_only: bool,
    },
    /// Exact-decimal weighted accumulator for fixed-tier NUMERIC
    /// columns, mirroring the generic `FinAggState::WeightedDec`.
    WNum {
        swv: Decimal,
        sw: Decimal,
        n: u64,
        sum_only: bool,
    },
    /// Typed numeric min/max: the winning coefficient at the locked
    /// scale, or the winning original `Decimal` once scales mix.
    MinMaxNum {
        scale: i32,
        locked: bool,
        best: Option<NumBest>,
        is_max: bool,
    },
    MinMaxI(Option<i64>, bool),
    MinMaxTS(Option<i64>, bool),
    MinMaxF(Option<f64>, bool),
    MinMaxB(Option<u8>, bool),
    FirstIdx(Option<usize>),
    LastIdx(Option<usize>),
    /// Materialized first/last candidate carrying its winning
    /// `(ts, storage seq)` key (comparison mode, issue #313).
    FirstVal {
        ord: (i64, u64),
        value: Option<Value>,
    },
    LastVal {
        ord: (i64, u64),
        value: Option<Value>,
    },
    /// Materialized first/last value (post-chunk-end).
    Val(Option<Value>),
    /// Welford running state `(n, mean, m2)` for stddev/variance.
    Welford {
        /// Non-NULL count.
        n: u64,
        /// Running mean.
        mean: f64,
        /// Sum of squared deviations from the mean (Welford M2).
        m2: f64,
        /// Running sum of inputs (`mean` = `sum_x / n`).
        sum_x: f64,
        /// Any non-finite input seen (result NaN, PostgreSQL).
        nonfinite: bool,
        /// Finite inputs overflowed (result 22003).
        overflow: bool,
        /// `true` = sample (n-1), `false` = population (n).
        sample: bool,
        /// `true` = stddev (sqrt), `false` = variance.
        sqrt: bool,
    },
}

#[derive(Clone)]
pub(super) struct NumSumState {
    /// Scale locked by the first value (`scale` in
    /// `value = coeff × 10^-scale`).
    pub(super) scale: i32,
    locked: bool,
    pub(super) sum: NumSum,
    pub(super) n: u64,
}

impl NumSumState {
    pub(super) fn new(scale: i32) -> Self {
        NumSumState {
            scale,
            locked: false,
            sum: NumSum::I(0),
            n: 0,
        }
    }
}

/// The generic path's partial sum for `coeff × 10^-scale` terms:
/// it starts from `Decimal::zero(0)` (scale 0), so a negative column
/// scale ends at scale 0 with the coefficient scaled up, while a
/// non-negative scale ends at that scale with
/// `dscale = max(scale, 0)`. Reproduce that construction exactly so
/// typed results are textually identical to the generic path.
pub(super) fn num_dec_at_scale(coeff: i128, scale: i32) -> Result<Decimal> {
    let d = Decimal::from_coeff16(coeff, scale);
    if scale < 0 {
        d.add(&Decimal::zero(0))
    } else {
        Ok(d)
    }
}

fn num_sum_to_dec(st: &NumSumState) -> Result<Decimal> {
    match &st.sum {
        NumSum::I(c) => num_dec_at_scale(*c, st.scale),
        NumSum::Dec(d) => Ok(d.clone()),
    }
}

/// Expected display scale of a fixed-tier-style decimal at `scale`
/// (`from_coeff8/16` construction). The integer fast path is only
/// used while every value satisfies this invariant; anything else
/// promotes to exact `Decimal` adds, mirroring the generic path's
/// `dscale = max(dscale)` tracking.
fn num_expected_dscale(scale: i32) -> i16 {
    scale.max(0).min(i16::MAX as i32) as i16
}

pub(super) fn num_sum_push_coeff(st: &mut NumSumState, coeff: i128, scale: i32) -> Result<()> {
    if !st.locked {
        st.locked = true;
        st.scale = scale;
        st.sum = NumSum::I(coeff);
        st.n += 1;
        return Ok(());
    }
    let cur_i = match &st.sum {
        NumSum::I(c) => Some(*c),
        NumSum::Dec(_) => None,
    };
    if let Some(cur) = cur_i {
        if scale == st.scale {
            match cur.checked_add(coeff) {
                Some(v) => st.sum = NumSum::I(v),
                None => {
                    let d = num_dec_at_scale(cur, st.scale)?
                        .add(&Decimal::from_coeff16(coeff, scale))?;
                    st.sum = NumSum::Dec(d);
                }
            }
        } else {
            let d = num_dec_at_scale(cur, st.scale)?.add(&Decimal::from_coeff16(coeff, scale))?;
            st.sum = NumSum::Dec(d);
        }
    } else if let NumSum::Dec(d) = &mut st.sum {
        *d = d.add(&Decimal::from_coeff16(coeff, scale))?;
    }
    st.n += 1;
    Ok(())
}

fn num_sum_push_dec_generic(st: &mut NumSumState, d: &Decimal) -> Result<()> {
    if !st.locked {
        st.locked = true;
        st.scale = d.scale();
        st.sum = NumSum::Dec(Decimal::zero(0).add(d)?);
    } else {
        let cur = num_sum_to_dec(st)?;
        st.sum = NumSum::Dec(cur.add(d)?);
    }
    st.n += 1;
    Ok(())
}

pub(super) fn num_sum_push_dec(st: &mut NumSumState, d: &Decimal) -> Result<()> {
    // Integer fast path: finite, fits `i128` at its own scale, and
    // carries the fixed-tier dscale invariant (see
    // `num_expected_dscale`).
    if !d.is_special() && d.dscale() == num_expected_dscale(d.scale()) {
        if let Some(c) = d.coeff_i128() {
            if !st.locked {
                st.locked = true;
                st.scale = d.scale();
                st.sum = NumSum::I(c);
                st.n += 1;
                return Ok(());
            }
            if d.scale() == st.scale {
                if let NumSum::I(cur) = &mut st.sum {
                    match cur.checked_add(c) {
                        Some(v) => {
                            *cur = v;
                            st.n += 1;
                            return Ok(());
                        }
                        None => return num_sum_push_dec_generic(st, d),
                    }
                }
            }
        }
    }
    num_sum_push_dec_generic(st, d)
}

fn num_sum_push_cand(st: &mut NumSumState, cand: &NumCand) -> Result<()> {
    match cand {
        NumCand::Coeff(c, s) => num_sum_push_coeff(st, *c, *s),
        NumCand::Dec(d) => num_sum_push_dec(st, d),
    }
}

/// Merge a same-scale partial total (one lane/run) into `st`.
pub(super) fn num_sum_add_total(
    st: &mut NumSumState,
    total: i128,
    scale: i32,
    n: u64,
) -> Result<()> {
    if n == 0 {
        return Ok(());
    }
    if !st.locked {
        st.locked = true;
        st.scale = scale;
        st.sum = NumSum::I(total);
        st.n += n;
        return Ok(());
    }
    let cur_i = match &st.sum {
        NumSum::I(c) => Some(*c),
        NumSum::Dec(_) => None,
    };
    if let Some(cur) = cur_i {
        if scale == st.scale {
            match cur.checked_add(total) {
                Some(v) => {
                    st.sum = NumSum::I(v);
                    st.n += n;
                    return Ok(());
                }
                None => {
                    let d =
                        num_dec_at_scale(cur, st.scale)?.add(&num_dec_at_scale(total, scale)?)?;
                    st.sum = NumSum::Dec(d);
                    st.n += n;
                    return Ok(());
                }
            }
        }
    }
    let cur = num_sum_to_dec(st)?;
    let d = cur.add(&num_dec_at_scale(total, scale)?)?;
    st.sum = NumSum::Dec(d);
    st.n += n;
    Ok(())
}

fn num_sum_merge(dst: &mut NumSumState, src: NumSumState) -> Result<()> {
    if src.n == 0 {
        return Ok(());
    }
    if !dst.locked {
        dst.scale = src.scale;
        dst.locked = src.locked;
        dst.sum = src.sum;
        dst.n += src.n;
        return Ok(());
    }
    // Both-integer same-scale merge stays exact in `i128` when it fits.
    if dst.scale == src.scale {
        if let (NumSum::I(a), NumSum::I(b)) = (&dst.sum, &src.sum) {
            if let Some(v) = a.checked_add(*b) {
                dst.sum = NumSum::I(v);
                dst.n += src.n;
                return Ok(());
            }
        }
    }
    let d = num_sum_to_dec(dst)?.add(&num_sum_to_dec(&src)?)?;
    dst.sum = NumSum::Dec(d);
    dst.n += src.n;
    Ok(())
}

fn num_best_to_dec(best: &NumBest, scale: i32) -> Result<Decimal> {
    match best {
        NumBest::Coeff(c) => num_dec_at_scale(*c, scale),
        NumBest::Dec(d) => Ok(d.clone()),
    }
}

pub(super) fn num_minmax_push_coeff(
    scale: &mut i32,
    locked: &mut bool,
    best: &mut Option<NumBest>,
    is_max: bool,
    coeff: i128,
    cand_scale: i32,
) -> Result<()> {
    if !*locked {
        *locked = true;
        *scale = cand_scale;
        *best = Some(NumBest::Coeff(coeff));
        return Ok(());
    }
    match best {
        None => {
            *best = Some(NumBest::Coeff(coeff));
        }
        Some(NumBest::Coeff(cur)) if cand_scale == *scale => {
            let replace = if is_max { coeff > *cur } else { coeff < *cur };
            if replace {
                *best = Some(NumBest::Coeff(coeff));
            }
        }
        Some(current) => {
            let cur_dec = num_best_to_dec(current, *scale)?;
            let cand_dec = num_dec_at_scale(coeff, cand_scale)?;
            let replace = if is_max {
                cand_dec > cur_dec
            } else {
                cand_dec < cur_dec
            };
            if replace {
                *best = Some(NumBest::Dec(cand_dec));
            } else if matches!(current, NumBest::Coeff(_)) {
                *best = Some(NumBest::Dec(cur_dec));
            }
        }
    }
    Ok(())
}

pub(super) fn num_minmax_push_dec(
    scale: &mut i32,
    locked: &mut bool,
    best: &mut Option<NumBest>,
    is_max: bool,
    d: &Decimal,
) -> Result<()> {
    if !*locked {
        *locked = true;
        *scale = d.scale();
        *best = Some(NumBest::Dec(d.clone()));
        return Ok(());
    }
    match best {
        None => {
            *best = Some(NumBest::Dec(d.clone()));
        }
        Some(current) => {
            let cur_dec = num_best_to_dec(current, *scale)?;
            let replace = if is_max { *d > cur_dec } else { *d < cur_dec };
            if replace {
                *best = Some(NumBest::Dec(d.clone()));
            } else if matches!(current, NumBest::Coeff(_)) {
                *best = Some(NumBest::Dec(cur_dec));
            }
        }
    }
    Ok(())
}

pub(super) fn num_minmax_push_cand(
    scale: &mut i32,
    locked: &mut bool,
    best: &mut Option<NumBest>,
    is_max: bool,
    cand: &NumCand,
) -> Result<()> {
    match cand {
        NumCand::Coeff(c, s) => num_minmax_push_coeff(scale, locked, best, is_max, *c, *s),
        NumCand::Dec(d) => num_minmax_push_dec(scale, locked, best, is_max, d),
    }
}

fn num_minmax_merge(
    scale: &mut i32,
    locked: &mut bool,
    best: &mut Option<NumBest>,
    is_max: bool,
    src_best: Option<NumBest>,
    src_scale: i32,
) -> Result<()> {
    match src_best {
        None => Ok(()),
        Some(NumBest::Coeff(c)) => num_minmax_push_coeff(scale, locked, best, is_max, c, src_scale),
        Some(NumBest::Dec(d)) => num_minmax_push_dec(scale, locked, best, is_max, &d),
    }
}

pub(super) fn fresh_acc(def: &AggregateDef) -> Acc {
    match def.func {
        AggFunc::Count => Acc::Count(0),
        AggFunc::Sum => {
            if let Some(scale) = numeric_agg_scale(def) {
                Acc::SumNum(NumSumState::new(scale))
            } else if matches!(def.arg.as_ref().map(|a| a.ty()), Some(SqlType::Numeric(_))) {
                // Unconstrained numeric sum: scale 0 is only the
                // unlocked placeholder; the first push locks the
                // true scale (or promotes to exact Decimal adds).
                Acc::SumNum(NumSumState::new(0))
            } else if matches!(def.ty, SqlType::Float | SqlType::Real) {
                Acc::SumFloat(CompensatedSum::default(), 0)
            } else {
                Acc::SumLong(0, 0)
            }
        }
        AggFunc::Avg => {
            if let Some(scale) = numeric_agg_scale(def) {
                Acc::AvgNum(NumSumState::new(scale))
            } else if matches!(def.arg.as_ref().map(|a| a.ty()), Some(SqlType::Numeric(_))) {
                // Unconstrained numeric avg (e.g. `int * <decimal
                // literal>`): scale 0 is the unlocked placeholder, as
                // for Sum above; the first push locks the true scale.
                Acc::AvgNum(NumSumState::new(0))
            } else if matches!(
                def.arg.as_ref().map(|a| a.ty()),
                Some(SqlType::Float) | Some(SqlType::Real)
            ) {
                Acc::AvgFloat(CompensatedSum::default(), 0)
            } else {
                Acc::AvgLong(0, 0)
            }
        }
        AggFunc::Min => {
            if numeric_agg_scale(def).is_some()
                || matches!(def.arg.as_ref().map(|a| a.ty()), Some(SqlType::Numeric(_)))
            {
                Acc::MinMaxNum {
                    scale: 0,
                    locked: false,
                    best: None,
                    is_max: false,
                }
            } else {
                match def.ty {
                    SqlType::Float | SqlType::Real => Acc::MinMaxF(None, false),
                    SqlType::Timestamp | SqlType::Date | SqlType::Time | SqlType::TimestampTz => {
                        Acc::MinMaxTS(None, false)
                    }
                    SqlType::Bool => Acc::MinMaxB(None, false),
                    _ => Acc::MinMaxI(None, false),
                }
            }
        }
        AggFunc::Max => {
            if numeric_agg_scale(def).is_some()
                || matches!(def.arg.as_ref().map(|a| a.ty()), Some(SqlType::Numeric(_)))
            {
                Acc::MinMaxNum {
                    scale: 0,
                    locked: false,
                    best: None,
                    is_max: true,
                }
            } else {
                match def.ty {
                    SqlType::Float | SqlType::Real => Acc::MinMaxF(None, true),
                    SqlType::Timestamp | SqlType::Date | SqlType::Time | SqlType::TimestampTz => {
                        Acc::MinMaxTS(None, true)
                    }
                    SqlType::Bool => Acc::MinMaxB(None, true),
                    _ => Acc::MinMaxI(None, true),
                }
            }
        }
        AggFunc::First => Acc::FirstIdx(None),
        AggFunc::Last => Acc::LastIdx(None),
        AggFunc::StddevSamp | AggFunc::StddevPop | AggFunc::VarSamp | AggFunc::VarPop => {
            Acc::Welford {
                n: 0,
                mean: 0.0,
                m2: 0.0,
                sum_x: 0.0,
                nonfinite: false,
                overflow: false,
                sample: matches!(def.func, AggFunc::StddevSamp | AggFunc::VarSamp),
                sqrt: matches!(def.func, AggFunc::StddevSamp | AggFunc::StddevPop),
            }
        }
        AggFunc::WAvg | AggFunc::VWap | AggFunc::WeightedSum => {
            // `agg_mode` only routes eligible weighted aggregates here.
            let sum_only = def.func == AggFunc::WeightedSum;
            if matches!(def.ty, SqlType::Numeric(_)) {
                Acc::WNum {
                    swv: Decimal::zero(0),
                    sw: Decimal::zero(0),
                    n: 0,
                    sum_only,
                }
            } else {
                Acc::WFloat {
                    swv: CompensatedSum::default(),
                    sw: CompensatedSum::default(),
                    n: 0,
                    sum_only,
                }
            }
        }
        // Extension aggregates are routed to the generic path by
        // `agg_mode`; these arms are only used by the empty-group fallback,
        // where regr_count (like count) must report 0.
        AggFunc::Ext(ExtAggFunc::RegrCount) => Acc::Count(0),
        AggFunc::Ext(_) => Acc::Val(None),
        // Median/array_agg/percentiles/covariance are routed to the
        // generic path by `agg_mode`; this arm is unreachable in practice.
        AggFunc::Median
        | AggFunc::ArrayAgg
        | AggFunc::StringAgg
        | AggFunc::PercentileCont
        | AggFunc::PercentileDisc
        | AggFunc::CovarSamp
        | AggFunc::CovarPop
        | AggFunc::Corr => Acc::Val(None),
    }
}

pub(super) fn finalize_acc(acc: &Acc, def: &AggregateDef) -> Result<Value> {
    Ok(match acc {
        Acc::Count(n) => Value::Long(i64::try_from(*n).unwrap_or(i64::MAX)),
        Acc::SumLong(sum, n) => {
            if *n == 0 {
                Value::Null
            } else if matches!(def.ty, SqlType::Numeric(_)) {
                Value::Numeric(Decimal::from_i128(*sum))
            } else {
                Value::Long(
                    i64::try_from(*sum)
                        .map_err(|_| Error::Overflow("sum overflowed i64".into()))?,
                )
            }
        }
        Acc::SumFloat(sum, n) => {
            if *n == 0 {
                Value::Null
            } else {
                float_value(sum.total())
            }
        }
        Acc::AvgLong(sum, n) => {
            if *n == 0 {
                Value::Null
            } else if matches!(def.ty, SqlType::Numeric(_)) {
                Value::Numeric(Decimal::from_i128(*sum).div(&Decimal::from_i64(*n as i64))?)
            } else {
                float_value(*sum as f64 / *n as f64)
            }
        }
        Acc::AvgFloat(sum, n) => {
            if *n == 0 {
                Value::Null
            } else {
                float_value(sum.total() / *n as f64)
            }
        }
        Acc::SumNum(st) => {
            if st.n == 0 {
                Value::Null
            } else {
                Value::Numeric(num_sum_to_dec(st)?)
            }
        }
        Acc::AvgNum(st) => {
            if st.n == 0 {
                Value::Null
            } else {
                // One exact division per group/finalize, exactly the
                // generic `AvgDecimal` construction (PG
                // `select_div_scale` inside `Decimal::div`).
                Value::Numeric(num_sum_to_dec(st)?.div(&Decimal::from_i64(st.n as i64))?)
            }
        }
        Acc::MinMaxNum { scale, best, .. } => match best {
            None => Value::Null,
            Some(b) => Value::Numeric(num_best_to_dec(b, *scale)?),
        },
        Acc::MinMaxI(best, _) => best.map_or(Value::Null, Value::Long),
        // MIN/MAX over DATE uses the timestamp accumulator (midnight ns);
        // re-tag the final value with the planned DATE type.
        Acc::MinMaxTS(best, _) => {
            let wrap = match def.ty {
                SqlType::Date => Value::Date,
                SqlType::Time => Value::Time,
                SqlType::TimestampTz => Value::TimestampTz,
                _ => Value::Timestamp,
            };
            best.map_or(Value::Null, wrap)
        }
        Acc::MinMaxF(best, _) => best.map_or(Value::Null, float_value),
        Acc::MinMaxB(best, _) => best
            .and_then(crate::types::bool_from_stored)
            .map(Value::Bool)
            .unwrap_or(Value::Null),
        Acc::WFloat {
            swv,
            sw,
            n,
            sum_only,
            ..
        } => {
            if *n == 0 {
                Value::Null
            } else if *sum_only {
                float_value(swv.total())
            } else if sw.total() == 0.0 {
                Value::Null
            } else {
                float_value(swv.total() / sw.total())
            }
        }
        Acc::WNum {
            swv,
            sw,
            n,
            sum_only,
            ..
        } => {
            if *n == 0 {
                Value::Null
            } else if *sum_only {
                Value::Numeric(swv.clone())
            } else if sw.is_zero() {
                Value::Null
            } else {
                Value::Numeric(swv.div(sw)?)
            }
        }
        Acc::Val(v) => v.clone().unwrap_or(Value::Null),
        Acc::FirstVal { value, .. } | Acc::LastVal { value, .. } => {
            value.clone().unwrap_or(Value::Null)
        }
        Acc::FirstIdx(_) | Acc::LastIdx(_) => Value::Null,
        Acc::Welford {
            n,
            m2,
            sum_x: _,
            nonfinite,
            overflow,
            sample,
            sqrt,
            ..
        } => {
            let denom = if *sample { (*n).saturating_sub(1) } else { *n };
            if *n == 0 || denom == 0 {
                Value::Null
            } else {
                welford_finalize(*m2, denom, *nonfinite, *overflow, *sqrt)?
            }
        }
    })
}

pub(super) fn merge_acc(
    dst: &mut Acc,
    src: Acc,
    def: &AggregateDef,
    dict: &SymSnapshot,
) -> Result<()> {
    match (dst, src) {
        (Acc::Count(n), Acc::Count(m)) => {
            *n += m;
        }
        (Acc::SumLong(a, x), Acc::SumLong(b, y)) => {
            *a = a
                .checked_add(b)
                .ok_or_else(|| Error::Overflow("sum overflowed".into()))?;
            *x += y;
        }
        (Acc::SumFloat(a, x), Acc::SumFloat(b, y)) => {
            a.merge(b);
            *x += y;
        }
        (Acc::AvgLong(a, x), Acc::AvgLong(b, y)) => {
            *a = a
                .checked_add(b)
                .ok_or_else(|| Error::Overflow("avg sum overflowed".into()))?;
            *x += y;
        }
        (Acc::AvgFloat(a, x), Acc::AvgFloat(b, y)) => {
            a.merge(b);
            *x += y;
        }
        (Acc::SumNum(a), Acc::SumNum(b)) | (Acc::AvgNum(a), Acc::AvgNum(b)) => {
            num_sum_merge(a, b)?;
        }
        (
            Acc::MinMaxNum {
                scale: ds,
                locked: dl,
                best: db,
                is_max: mx,
            },
            Acc::MinMaxNum {
                scale: ss,
                best: sb,
                ..
            },
        ) => {
            num_minmax_merge(ds, dl, db, *mx, sb, ss)?;
        }
        (Acc::MinMaxI(db, mx), Acc::MinMaxI(sb, _)) => merge_best_i(db, *mx, sb),
        (Acc::MinMaxTS(db, mx), Acc::MinMaxTS(sb, _)) => merge_best_i(db, *mx, sb),
        (Acc::MinMaxF(db, mx), Acc::MinMaxF(sb, _)) => {
            if let Some(c) = sb {
                let replace = match db {
                    None => true,
                    Some(cur) => {
                        if *mx {
                            crate::sql::expr::cmp_f64_pg(c, *cur) == std::cmp::Ordering::Greater
                        } else {
                            crate::sql::expr::cmp_f64_pg(c, *cur) == std::cmp::Ordering::Less
                        }
                    }
                };
                if replace {
                    *db = Some(c);
                }
            }
        }
        (Acc::MinMaxB(db, mx), Acc::MinMaxB(sb, _)) => {
            if let Some(c) = sb {
                let replace = match db {
                    None => true,
                    Some(cur) => {
                        if *mx {
                            c > *cur
                        } else {
                            c < *cur
                        }
                    }
                };
                if replace {
                    *db = Some(c);
                }
            }
        }
        (
            Acc::Welford {
                n,
                mean,
                m2,
                sum_x,
                nonfinite,
                overflow,
                ..
            },
            Acc::Welford {
                n: bn,
                mean: bmean,
                m2: bm2,
                sum_x: bsum_x,
                nonfinite: bnonfinite,
                overflow: boverflow,
                ..
            },
        ) => {
            welford_merge(
                n, mean, m2, sum_x, nonfinite, overflow, bn, bmean, bm2, bsum_x, bnonfinite,
                boverflow,
            );
        }
        (
            Acc::WFloat { swv, sw, n, .. },
            Acc::WFloat {
                swv: owv,
                sw: ow,
                n: on,
                ..
            },
        ) => {
            // Deterministic task-order compensated fold, exactly like
            // SumFloat's partial merge: identical at any rayon thread count.
            swv.merge(owv);
            sw.merge(ow);
            *n += on;
        }
        (
            Acc::WNum { swv, sw, n, .. },
            Acc::WNum {
                swv: owv,
                sw: ow,
                n: on,
                ..
            },
        ) => {
            *swv = swv.add(&owv)?;
            *sw = sw.add(&ow)?;
            *n += on;
        }
        (
            Acc::FirstVal {
                ord: dord,
                value: d,
            },
            Acc::FirstVal {
                ord: sord,
                value: s,
            },
        ) => {
            // Presence is "a candidate row was seen", not "a
            // non-NULL value was seen": a NULL extremal value wins
            // its merge exactly like any other value (#293).
            let s_present = s.is_some();
            let d_present = d.is_some();
            if s_present && (!d_present || sord < *dord) {
                *dord = sord;
                *d = s;
            }
        }
        (
            Acc::LastVal {
                ord: dord,
                value: d,
            },
            Acc::LastVal {
                ord: sord,
                value: s,
            },
        ) => {
            let s_present = s.is_some();
            let d_present = d.is_some();
            if s_present && (!d_present || sord >= *dord) {
                *dord = sord;
                *d = s;
            }
        }
        (Acc::Val(d), Acc::Val(s)) => match def.func {
            AggFunc::First => {
                if d.is_none() {
                    *d = s;
                }
            }
            AggFunc::Last => {
                if s.is_some() {
                    *d = s;
                }
            }
            AggFunc::Min | AggFunc::Max => {
                if let Some(candidate) = s {
                    let is_max = def.func == AggFunc::Max;
                    let replace = match d {
                        None => true,
                        Some(cur) => {
                            let ord = compare_values(&candidate, cur, dict);
                            if is_max {
                                ord == std::cmp::Ordering::Greater
                            } else {
                                ord == std::cmp::Ordering::Less
                            }
                        }
                    };
                    if replace {
                        *d = Some(candidate);
                    }
                }
            }
            _ => return Err(internal_err("unexpected materialized accumulator")),
        },
        _ => return Err(internal_err("accumulator kind mismatch while merging")),
    }
    Ok(())
}

#[inline(always)]
pub(super) fn acc_at(accs: &mut [Acc], idx: usize) -> Result<&mut Acc> {
    accs.get_mut(idx)
        .ok_or_else(|| internal_err("accumulator index out of range"))
}

/// Ungrouped `count(*)` under a fused single-comparison filter.
#[allow(clippy::eq_op)] // `v != v` is the NaN test the `>`/`>=` arms need
fn count_star_pred(mask: &MaskPred<'_>, len: usize) -> u64 {
    match mask {
        MaskPred::Pred(FusedPred::CmpF64(keys, Some(c), op)) => {
            // PostgreSQL float ordering (NaN = NaN, NaN greatest),
            // mirroring `FusedPred::test`. A NaN constant is
            // dispatched once here; the hot arms use plain IEEE
            // compares (plus `v != v` for `>`/`>=`) mirroring
            // `cmp_f64_const_hit`, so the count loop vectorises.
            let keys = &keys[..len.min(keys.len())];
            if c.is_nan() {
                return match op {
                    BinaryOp::Eq | BinaryOp::GtEq => {
                        count_filtered(keys, |v| !rel_float_is_null(v) && v.is_nan())
                    }
                    BinaryOp::NotEq | BinaryOp::Lt => {
                        count_filtered(keys, |v| !rel_float_is_null(v) && !v.is_nan())
                    }
                    BinaryOp::LtEq => count_filtered(keys, |v| !rel_float_is_null(v)),
                    _ => 0,
                };
            }
            // (A clean-chunk prescan fast path was measured and
            // rejected: on whole-segment slices the extra pass
            // costs more RAM traffic than it saves.)
            match op {
                BinaryOp::Eq => count_filtered(keys, |v| !rel_float_is_null(v) & (v == *c)),
                BinaryOp::NotEq => count_filtered(keys, |v| !rel_float_is_null(v) & (v != *c)),
                BinaryOp::Lt => count_filtered(keys, |v| !rel_float_is_null(v) & (v < *c)),
                BinaryOp::LtEq => count_filtered(keys, |v| !rel_float_is_null(v) & (v <= *c)),
                BinaryOp::Gt => {
                    count_filtered(keys, |v| !rel_float_is_null(v) & ((v > *c) | (v != v)))
                }
                BinaryOp::GtEq => {
                    count_filtered(keys, |v| !rel_float_is_null(v) & ((v >= *c) | (v != v)))
                }
                _ => 0,
            }
        }
        MaskPred::Pred(FusedPred::CmpI64(keys, Some(c), op)) => match op {
            BinaryOp::Eq => {
                count_filtered(&keys[..len.min(keys.len())], |v| v != LONG_NULL && v == *c)
            }
            BinaryOp::NotEq => {
                count_filtered(&keys[..len.min(keys.len())], |v| v != LONG_NULL && v != *c)
            }
            BinaryOp::Lt => {
                count_filtered(&keys[..len.min(keys.len())], |v| v != LONG_NULL && v < *c)
            }
            BinaryOp::LtEq => {
                count_filtered(&keys[..len.min(keys.len())], |v| v != LONG_NULL && v <= *c)
            }
            BinaryOp::Gt => {
                count_filtered(&keys[..len.min(keys.len())], |v| v != LONG_NULL && v > *c)
            }
            BinaryOp::GtEq => {
                count_filtered(&keys[..len.min(keys.len())], |v| v != LONG_NULL && v >= *c)
            }
            _ => 0,
        },
        MaskPred::Pred(FusedPred::CmpI16(keys, Some(c), op)) => match op {
            BinaryOp::Eq => count_filtered(&keys[..len.min(keys.len())], |v| {
                v != SHORT_NULL && i64::from(v) == i64::from(*c)
            }),
            BinaryOp::NotEq => count_filtered(&keys[..len.min(keys.len())], |v| {
                v != SHORT_NULL && i64::from(v) != i64::from(*c)
            }),
            BinaryOp::Lt => count_filtered(&keys[..len.min(keys.len())], |v| {
                v != SHORT_NULL && i64::from(v) < i64::from(*c)
            }),
            BinaryOp::LtEq => count_filtered(&keys[..len.min(keys.len())], |v| {
                v != SHORT_NULL && i64::from(v) <= i64::from(*c)
            }),
            BinaryOp::Gt => count_filtered(&keys[..len.min(keys.len())], |v| {
                v != SHORT_NULL && i64::from(v) > i64::from(*c)
            }),
            BinaryOp::GtEq => count_filtered(&keys[..len.min(keys.len())], |v| {
                v != SHORT_NULL && i64::from(v) >= i64::from(*c)
            }),
            _ => 0,
        },
        MaskPred::Pred(FusedPred::CmpI32(keys, Some(c), op)) => match op {
            BinaryOp::Eq => count_filtered(&keys[..len.min(keys.len())], |v| {
                v != INT_NULL && i64::from(v) == i64::from(*c)
            }),
            BinaryOp::NotEq => count_filtered(&keys[..len.min(keys.len())], |v| {
                v != INT_NULL && i64::from(v) != i64::from(*c)
            }),
            BinaryOp::Lt => count_filtered(&keys[..len.min(keys.len())], |v| {
                v != INT_NULL && i64::from(v) < i64::from(*c)
            }),
            BinaryOp::LtEq => count_filtered(&keys[..len.min(keys.len())], |v| {
                v != INT_NULL && i64::from(v) <= i64::from(*c)
            }),
            BinaryOp::Gt => count_filtered(&keys[..len.min(keys.len())], |v| {
                v != INT_NULL && i64::from(v) > i64::from(*c)
            }),
            BinaryOp::GtEq => count_filtered(&keys[..len.min(keys.len())], |v| {
                v != INT_NULL && i64::from(v) >= i64::from(*c)
            }),
            _ => 0,
        },
        MaskPred::Pred(FusedPred::CmpNum8(keys, Some(c), op)) => match op {
            BinaryOp::Eq => count_filtered(&keys[..len.min(keys.len())], |v| {
                v != NUMERIC8_NULL && v == *c
            }),
            BinaryOp::NotEq => count_filtered(&keys[..len.min(keys.len())], |v| {
                v != NUMERIC8_NULL && v != *c
            }),
            BinaryOp::Lt => count_filtered(&keys[..len.min(keys.len())], |v| {
                v != NUMERIC8_NULL && v < *c
            }),
            BinaryOp::LtEq => count_filtered(&keys[..len.min(keys.len())], |v| {
                v != NUMERIC8_NULL && v <= *c
            }),
            BinaryOp::Gt => count_filtered(&keys[..len.min(keys.len())], |v| {
                v != NUMERIC8_NULL && v > *c
            }),
            BinaryOp::GtEq => count_filtered(&keys[..len.min(keys.len())], |v| {
                v != NUMERIC8_NULL && v >= *c
            }),
            _ => 0,
        },
        MaskPred::Pred(FusedPred::CmpBool(keys, Some(c), op)) => match op {
            BinaryOp::Eq => count_filtered(&keys[..len.min(keys.len())], |v| {
                crate::types::bool_from_stored(v).is_some_and(|v| v == *c)
            }),
            BinaryOp::NotEq => count_filtered(&keys[..len.min(keys.len())], |v| {
                crate::types::bool_from_stored(v).is_some_and(|v| v != *c)
            }),
            BinaryOp::Lt => count_filtered(&keys[..len.min(keys.len())], |v| {
                crate::types::bool_from_stored(v).is_some_and(|v| !v && *c)
            }),
            BinaryOp::LtEq => count_filtered(&keys[..len.min(keys.len())], |v| {
                crate::types::bool_from_stored(v).is_some_and(|v| v <= *c)
            }),
            BinaryOp::Gt => count_filtered(&keys[..len.min(keys.len())], |v| {
                crate::types::bool_from_stored(v).is_some_and(|v| v && !*c)
            }),
            BinaryOp::GtEq => count_filtered(&keys[..len.min(keys.len())], |v| {
                crate::types::bool_from_stored(v).is_some_and(|v| v >= *c)
            }),
            _ => 0,
        },
        MaskPred::Pred(FusedPred::SymCmp(keys, kind, negated)) => keys
            .iter()
            .take(len)
            .filter(|&&k| {
                k != SYMBOL_NULL
                    && match kind {
                        SymConst::NullConst => false,
                        SymConst::Known(r) => (k == *r) != *negated,
                        SymConst::Unknown => *negated,
                    }
            })
            .count() as u64,
        _ => (0..len).filter(|&i| mask.test(i)).count() as u64,
    }
}

pub(super) fn kern_count_star(
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    if gids.is_none() {
        let add = match mask {
            // Unfiltered count(*): the chunk length, no per-row loop.
            MaskPred::All => len as u64,
            MaskPred::Tri(m) => m.iter().filter(|&&t| t == 1).count() as u64,
            MaskPred::Pred(_) => count_star_pred(mask, len),
            MaskPred::Deleted(state, base) => {
                (len - (state.deleted_below(*base + len) - state.deleted_below(*base))) as u64
            }
            MaskPred::PredDeleted(pred, _, _) => {
                // Word-at-a-time (§19): tombstone-free blocks take
                // the fused count over the sub-slice, fully
                // tombstoned blocks are skipped, mixed blocks test
                // predicate + word bit per row.
                let mut add: u64 = 0;
                let mut i = 0usize;
                while i < len {
                    let blen = (len - i).min(64);
                    let bmask = deleted_block_mask(blen);
                    let word = mask.deleted_word_at(i, blen);
                    if word == bmask {
                        // every row in the block is tombstoned
                    } else if word == 0 {
                        let sub = fused_pred_subslice(pred, i, blen);
                        add += count_star_pred(&MaskPred::Pred(sub), blen);
                    } else {
                        for j in 0..blen {
                            if ((word >> j) & 1) == 0 && pred.test(i + j) {
                                add += 1;
                            }
                        }
                    }
                    i += blen;
                }
                add
            }
        };
        match acc_at(accs, di)? {
            Acc::Count(n) => *n += add,
            _ => return Err(internal_err("count accumulator mismatch")),
        }
        return Ok(());
    }
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        match acc_at(accs, gid_at(gids, i) * stride + di)? {
            Acc::Count(n) => *n += 1,
            _ => return Err(internal_err("count accumulator mismatch")),
        }
    }
    Ok(())
}

pub(super) fn kern_count_first_last<F: Fn(usize) -> bool>(
    func: AggFunc,
    is_null: F,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
    fl_ts: Option<&[i64]>,
) -> Result<()> {
    for i in 0..len {
        // COUNT skips NULL arguments; first()/last() do not: the
        // extremal row wins even when its value is NULL (#293).
        if !kept(mask, i) || (func == AggFunc::Count && is_null(i)) {
            continue;
        }
        match acc_at(accs, gid_at(gids, i) * stride + di)? {
            Acc::Count(n) if func == AggFunc::Count => *n += 1,
            Acc::FirstIdx(slot) if func == AggFunc::First => {
                // Comparison mode (`fl_ts` present): keep the row
                // with the earliest timestamp; equal timestamps keep
                // the incumbent (earliest stored, `i` ascending here
                // is storage order). Positional mode: first wins.
                let replace = match (*slot, fl_ts) {
                    (None, _) => true,
                    (Some(best), Some(ts)) => {
                        ts.get(i).copied().unwrap_or(i64::MIN)
                            < ts.get(best).copied().unwrap_or(i64::MAX)
                    }
                    (Some(_), None) => false,
                };
                if replace {
                    *slot = Some(i);
                }
            }
            Acc::LastIdx(slot) if func == AggFunc::Last => {
                // Comparison mode: latest timestamp wins, equal
                // timestamps take the later-stored row (`>=`).
                let replace = match (*slot, fl_ts) {
                    (_, None) => true,
                    (None, Some(_)) => true,
                    (Some(best), Some(ts)) => {
                        ts.get(i).copied().unwrap_or(i64::MIN)
                            >= ts.get(best).copied().unwrap_or(i64::MIN)
                    }
                };
                if replace {
                    *slot = Some(i);
                }
            }
            _ => return Err(internal_err("count/first/last accumulator mismatch")),
        }
    }
    Ok(())
}

/// FILTERed twin of [`kern_count_first_last`]: identical except
/// rows whose FILTER flag is not TRUE never compete (#598/#621).
/// Kept separate so the unfiltered kernel above compiles exactly
/// as on main — no flag predicate in its hot loop (#626).
pub(super) fn kern_count_first_last_filtered<F: Fn(usize) -> bool, G: Fn(usize) -> bool>(
    func: AggFunc,
    is_null: F,
    flag_ok: G,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
    fl_ts: Option<&[i64]>,
) -> Result<()> {
    for i in 0..len {
        // COUNT skips NULL arguments; first()/last() do not: the
        // extremal row wins even when its value is NULL (#293).
        // A row rejected by a FILTER flag never competes at all
        // (#598).
        if !kept(mask, i) || !flag_ok(i) || (func == AggFunc::Count && is_null(i)) {
            continue;
        }
        match acc_at(accs, gid_at(gids, i) * stride + di)? {
            Acc::Count(n) if func == AggFunc::Count => *n += 1,
            Acc::FirstIdx(slot) if func == AggFunc::First => {
                let replace = match (*slot, fl_ts) {
                    (None, _) => true,
                    (Some(best), Some(ts)) => {
                        ts.get(i).copied().unwrap_or(i64::MIN)
                            < ts.get(best).copied().unwrap_or(i64::MAX)
                    }
                    (Some(_), None) => false,
                };
                if replace {
                    *slot = Some(i);
                }
            }
            Acc::LastIdx(slot) if func == AggFunc::Last => {
                // Comparison mode: latest timestamp wins, equal
                // timestamps take the later-stored row (`>=`).
                let replace = match (*slot, fl_ts) {
                    (_, None) => true,
                    (None, Some(_)) => true,
                    (Some(best), Some(ts)) => {
                        ts.get(i).copied().unwrap_or(i64::MIN)
                            >= ts.get(best).copied().unwrap_or(i64::MIN)
                    }
                };
                if replace {
                    *slot = Some(i);
                }
            }
            _ => return Err(internal_err("count/first/last accumulator mismatch")),
        }
    }
    Ok(())
}

/// Branchless masked i64 sum over zipped key/value slices (fused
/// single-comparison filter; the operator is matched once by the
/// caller, which passes the comparison as `keep`).
/// Fused-filter long sum over a float key slice vs a constant:
/// `None` for non-comparison operators (mirrors the match sites).
/// PostgreSQL ordering in branch-free form (a NaN constant is
/// dispatched once; see `count_star_pred`), identical to round-4
/// `cmp_f64_pg` semantics.
#[allow(clippy::eq_op)] // `v != v` is the NaN test the `>`/`>=` arms need
pub(super) fn sum_long_f64_const_filtered(
    vals: &[i64],
    keys: &[f64],
    c: f64,
    op: BinaryOp,
) -> Option<(i128, u64)> {
    if c.is_nan() {
        return Some(match op {
            BinaryOp::Eq | BinaryOp::GtEq => {
                sum_long_f64_filtered(vals, keys, |v| !rel_float_is_null(v) && v.is_nan())
            }
            BinaryOp::NotEq | BinaryOp::Lt => {
                sum_long_f64_filtered(vals, keys, |v| !rel_float_is_null(v) && !v.is_nan())
            }
            BinaryOp::LtEq => sum_long_f64_filtered(vals, keys, |v| !rel_float_is_null(v)),
            BinaryOp::Gt => (0, 0),
            _ => return None,
        });
    }
    Some(match op {
        BinaryOp::Eq => sum_long_f64_filtered(vals, keys, |v| !rel_float_is_null(v) & (v == c)),
        BinaryOp::NotEq => sum_long_f64_filtered(vals, keys, |v| !rel_float_is_null(v) & (v != c)),
        BinaryOp::Lt => sum_long_f64_filtered(vals, keys, |v| !rel_float_is_null(v) & (v < c)),
        BinaryOp::LtEq => sum_long_f64_filtered(vals, keys, |v| !rel_float_is_null(v) & (v <= c)),
        BinaryOp::Gt => {
            sum_long_f64_filtered(vals, keys, |v| !rel_float_is_null(v) & ((v > c) | (v != v)))
        }
        BinaryOp::GtEq => sum_long_f64_filtered(vals, keys, |v| {
            !rel_float_is_null(v) & ((v >= c) | (v != v))
        }),
        _ => return None,
    })
}

pub(super) fn num_sum_state_at(accs: &mut [Acc], idx: usize) -> Result<&mut NumSumState> {
    match acc_at(accs, idx)? {
        Acc::SumNum(st) | Acc::AvgNum(st) => Ok(st),
        _ => Err(internal_err("numeric sum accumulator mismatch")),
    }
}

/// Generic typed-numeric sum kernel over normalised candidates
/// (materialised decimals and exotic derived columns). The slice
/// kernels above cover the storage shapes; this path keeps every
/// other numeric shape exact without plan-level fallbacks.
pub(super) fn kern_sum_num_cand<F: Fn(usize) -> Option<Result<NumCand>>>(
    get: F,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    if gids.is_none() {
        let st = num_sum_state_at(accs, di)?;
        for i in 0..len {
            if !kept(mask, i) {
                continue;
            }
            if let Some(cand) = get(i) {
                num_sum_push_cand(st, &cand?)?;
            }
        }
        return Ok(());
    }
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        if let Some(cand) = get(i) {
            let cand = cand?;
            let st = num_sum_state_at(accs, gid_at(gids, i) * stride + di)?;
            num_sum_push_cand(st, &cand)?;
        }
    }
    Ok(())
}

pub(super) fn kern_minmax_num8_slice(
    slice: &[i64],
    scale: i32,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    if gids.is_none() {
        let is_max = match accs.get(di) {
            Some(Acc::MinMaxNum { is_max, .. }) => *is_max,
            _ => return Err(internal_err("numeric min/max accumulator mismatch")),
        };
        let lim = len.min(slice.len());
        let mut best: Option<i64> = None;
        if mask.is_all() {
            for &v in &slice[..lim] {
                if v != NUMERIC8_NULL {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if is_max {
                                v > cur
                            } else {
                                v < cur
                            }
                        }
                    };
                    if replace {
                        best = Some(v);
                    }
                }
            }
        } else {
            for (i, &v) in slice.iter().enumerate().take(lim) {
                if !kept(mask, i) || v == NUMERIC8_NULL {
                    continue;
                }
                let replace = match best {
                    None => true,
                    Some(cur) => {
                        if is_max {
                            v > cur
                        } else {
                            v < cur
                        }
                    }
                };
                if replace {
                    best = Some(v);
                }
            }
        }
        match accs.get_mut(di) {
            Some(Acc::MinMaxNum {
                scale: s,
                locked,
                best: b,
                is_max: mx,
            }) => {
                if let Some(v) = best {
                    return num_minmax_push_coeff(s, locked, b, *mx, i128::from(v), scale);
                }
            }
            _ => return Err(internal_err("numeric min/max accumulator mismatch")),
        }
        return Ok(());
    }
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        let v = match slice.get(i) {
            Some(&v) if v != NUMERIC8_NULL => v,
            _ => continue,
        };
        match acc_at(accs, gid_at(gids, i) * stride + di)? {
            Acc::MinMaxNum {
                scale: s,
                locked,
                best: b,
                is_max,
            } => num_minmax_push_coeff(s, locked, b, *is_max, i128::from(v), scale)?,
            _ => return Err(internal_err("numeric min/max accumulator mismatch")),
        }
    }
    Ok(())
}

pub(super) fn kern_minmax_num16_slice(
    slice: &[i128],
    scale: i32,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    if gids.is_none() {
        let is_max = match accs.get(di) {
            Some(Acc::MinMaxNum { is_max, .. }) => *is_max,
            _ => return Err(internal_err("numeric min/max accumulator mismatch")),
        };
        let lim = len.min(slice.len());
        let mut best: Option<i128> = None;
        if mask.is_all() {
            for &v in &slice[..lim] {
                if v != NUMERIC16_NULL {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if is_max {
                                v > cur
                            } else {
                                v < cur
                            }
                        }
                    };
                    if replace {
                        best = Some(v);
                    }
                }
            }
        } else {
            for (i, &v) in slice.iter().enumerate().take(lim) {
                if !kept(mask, i) || v == NUMERIC16_NULL {
                    continue;
                }
                let replace = match best {
                    None => true,
                    Some(cur) => {
                        if is_max {
                            v > cur
                        } else {
                            v < cur
                        }
                    }
                };
                if replace {
                    best = Some(v);
                }
            }
        }
        match accs.get_mut(di) {
            Some(Acc::MinMaxNum {
                scale: s,
                locked,
                best: b,
                is_max: mx,
            }) => {
                if let Some(v) = best {
                    return num_minmax_push_coeff(s, locked, b, *mx, v, scale);
                }
            }
            _ => return Err(internal_err("numeric min/max accumulator mismatch")),
        }
        return Ok(());
    }
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        let v = match slice.get(i) {
            Some(&v) if v != NUMERIC16_NULL => v,
            _ => continue,
        };
        match acc_at(accs, gid_at(gids, i) * stride + di)? {
            Acc::MinMaxNum {
                scale: s,
                locked,
                best: b,
                is_max,
            } => num_minmax_push_coeff(s, locked, b, *is_max, v, scale)?,
            _ => return Err(internal_err("numeric min/max accumulator mismatch")),
        }
    }
    Ok(())
}

/// Generic typed-numeric min/max kernel over normalised candidates.
pub(super) fn kern_minmax_num_cand<F: Fn(usize) -> Option<NumCand>>(
    get: F,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        if let Some(cand) = get(i) {
            match acc_at(accs, gid_at(gids, i) * stride + di)? {
                Acc::MinMaxNum {
                    scale: s,
                    locked,
                    best: b,
                    is_max,
                } => num_minmax_push_cand(s, locked, b, *is_max, &cand)?,
                _ => return Err(internal_err("numeric min/max accumulator mismatch")),
            }
        }
    }
    Ok(())
}

pub(super) fn kern_minmax_i<F: Fn(usize) -> Option<i64>>(
    get: F,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        if let Some(v) = get(i) {
            match acc_at(accs, gid_at(gids, i) * stride + di)? {
                Acc::MinMaxI(best, is_max) | Acc::MinMaxTS(best, is_max) => {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if *is_max {
                                v > *cur
                            } else {
                                v < *cur
                            }
                        }
                    };
                    if replace {
                        *best = Some(v);
                    }
                }
                _ => return Err(internal_err("min/max accumulator mismatch")),
            }
        }
    }
    Ok(())
}

pub(super) fn kern_minmax_f<F: Fn(usize) -> Option<f64>>(
    get: F,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        if let Some(v) = get(i) {
            match acc_at(accs, gid_at(gids, i) * stride + di)? {
                Acc::MinMaxF(best, is_max) => {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if *is_max {
                                crate::sql::expr::cmp_f64_pg(v, *cur) == std::cmp::Ordering::Greater
                            } else {
                                crate::sql::expr::cmp_f64_pg(v, *cur) == std::cmp::Ordering::Less
                            }
                        }
                    };
                    if replace {
                        *best = Some(v);
                    }
                }
                _ => return Err(internal_err("min/max accumulator mismatch")),
            }
        }
    }
    Ok(())
}

pub(super) fn kern_minmax_b<F: Fn(usize) -> Option<u8>>(
    get: F,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        if let Some(v) = get(i) {
            match acc_at(accs, gid_at(gids, i) * stride + di)? {
                Acc::MinMaxB(best, is_max) => {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if *is_max {
                                v > *cur
                            } else {
                                v < *cur
                            }
                        }
                    };
                    if replace {
                        *best = Some(v);
                    }
                }
                _ => return Err(internal_err("min/max accumulator mismatch")),
            }
        }
    }
    Ok(())
}

/// Direct-slice float min/max kernel: monomorphised element
/// conversion (no per-row column-view dispatch). Ungrouped keeps the
/// running best in a register and stores once; grouped scatters per
/// row exactly like [`kern_minmax_f`] but reads the slice directly.
/// NaN is NULL (storage sentinel), matching `F64Col::get`.
pub(super) fn kern_minmax_f_values<T: Copy, F: Fn(T) -> Option<f64>>(
    vals: &[T],
    conv: F,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    let lim = len.min(vals.len());
    if gids.is_none() {
        let is_max = match accs.get(di) {
            Some(Acc::MinMaxF(_, mx)) => *mx,
            _ => return Err(internal_err("min/max accumulator mismatch")),
        };
        let mut best: Option<f64> = None;
        if mask.is_all() {
            for &raw in &vals[..lim] {
                if let Some(v) = conv(raw) {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if is_max {
                                crate::sql::expr::cmp_f64_pg(v, cur) == std::cmp::Ordering::Greater
                            } else {
                                crate::sql::expr::cmp_f64_pg(v, cur) == std::cmp::Ordering::Less
                            }
                        }
                    };
                    if replace {
                        best = Some(v);
                    }
                }
            }
        } else {
            for (i, &raw) in vals.iter().enumerate().take(lim) {
                if !kept(mask, i) {
                    continue;
                }
                if let Some(v) = conv(raw) {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if is_max {
                                crate::sql::expr::cmp_f64_pg(v, cur) == std::cmp::Ordering::Greater
                            } else {
                                crate::sql::expr::cmp_f64_pg(v, cur) == std::cmp::Ordering::Less
                            }
                        }
                    };
                    if replace {
                        best = Some(v);
                    }
                }
            }
        }
        if let Some(c) = best {
            match acc_at(accs, di)? {
                Acc::MinMaxF(cur_best, mx) => {
                    let replace = match cur_best {
                        None => true,
                        Some(cur) => {
                            if *mx {
                                crate::sql::expr::cmp_f64_pg(c, *cur) == std::cmp::Ordering::Greater
                            } else {
                                crate::sql::expr::cmp_f64_pg(c, *cur) == std::cmp::Ordering::Less
                            }
                        }
                    };
                    if replace {
                        *cur_best = Some(c);
                    }
                }
                _ => return Err(internal_err("min/max accumulator mismatch")),
            }
        }
        return Ok(());
    }
    for (i, &raw) in vals.iter().enumerate().take(lim) {
        if !kept(mask, i) {
            continue;
        }
        if let Some(v) = conv(raw) {
            match acc_at(accs, gid_at(gids, i) * stride + di)? {
                Acc::MinMaxF(best, is_max) => {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if *is_max {
                                crate::sql::expr::cmp_f64_pg(v, *cur) == std::cmp::Ordering::Greater
                            } else {
                                crate::sql::expr::cmp_f64_pg(v, *cur) == std::cmp::Ordering::Less
                            }
                        }
                    };
                    if replace {
                        *best = Some(v);
                    }
                }
                _ => return Err(internal_err("min/max accumulator mismatch")),
            }
        }
    }
    Ok(())
}

/// Direct-slice integer/timestamp min/max kernel (see
/// [`kern_minmax_f_values`]); the conversion supplies the NULL test
/// (`LONG_NULL` sentinel for storage slices, NaN for float slices
/// converted with `as i64` truncation, as in [`kern_minmax_i`]).
pub(super) fn kern_minmax_i_values<T: Copy, F: Fn(T) -> Option<i64>>(
    vals: &[T],
    conv: F,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    let lim = len.min(vals.len());
    if gids.is_none() {
        let is_max = match accs.get(di) {
            Some(Acc::MinMaxI(_, mx)) | Some(Acc::MinMaxTS(_, mx)) => *mx,
            _ => return Err(internal_err("min/max accumulator mismatch")),
        };
        let mut best: Option<i64> = None;
        if mask.is_all() {
            for &raw in &vals[..lim] {
                if let Some(v) = conv(raw) {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if is_max {
                                v > cur
                            } else {
                                v < cur
                            }
                        }
                    };
                    if replace {
                        best = Some(v);
                    }
                }
            }
        } else {
            for (i, &raw) in vals.iter().enumerate().take(lim) {
                if !kept(mask, i) {
                    continue;
                }
                if let Some(v) = conv(raw) {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if is_max {
                                v > cur
                            } else {
                                v < cur
                            }
                        }
                    };
                    if replace {
                        best = Some(v);
                    }
                }
            }
        }
        if let Some(c) = best {
            match acc_at(accs, di)? {
                Acc::MinMaxI(cur_best, mx) | Acc::MinMaxTS(cur_best, mx) => {
                    let replace = match cur_best {
                        None => true,
                        Some(cur) => {
                            if *mx {
                                c > *cur
                            } else {
                                c < *cur
                            }
                        }
                    };
                    if replace {
                        *cur_best = Some(c);
                    }
                }
                _ => return Err(internal_err("min/max accumulator mismatch")),
            }
        }
        return Ok(());
    }
    for (i, &raw) in vals.iter().enumerate().take(lim) {
        if !kept(mask, i) {
            continue;
        }
        if let Some(v) = conv(raw) {
            match acc_at(accs, gid_at(gids, i) * stride + di)? {
                Acc::MinMaxI(best, is_max) | Acc::MinMaxTS(best, is_max) => {
                    let replace = match best {
                        None => true,
                        Some(cur) => {
                            if *is_max {
                                v > *cur
                            } else {
                                v < *cur
                            }
                        }
                    };
                    if replace {
                        *best = Some(v);
                    }
                }
                _ => return Err(internal_err("min/max accumulator mismatch")),
            }
        }
    }
    Ok(())
}

/// Run one aggregate definition's typed kernel over a chunk. `accs` is
/// the flat per-group accumulator array (stride = number of defs);
/// `gids` is `None` for the ungrouped single-group case.
/// Welford kernel: fold a numeric argument column into per-group
/// `(n, mean, m2)` accumulators without per-row `Value` s.
pub(super) fn kern_welford<F: Fn(usize) -> Option<f64>>(
    get: F,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        let Some(x) = get(i) else { continue };
        let gid = gid_at(gids, i);
        let slot = di + gid * stride;
        let acc = acc_at(accs, slot)?;
        match acc {
            Acc::Welford {
                n,
                mean,
                m2,
                sum_x,
                nonfinite,
                overflow,
                ..
            } => welford_push(n, mean, m2, sum_x, nonfinite, overflow, x),
            _ => return Err(internal_err("stddev/variance accumulator mismatch")),
        }
    }
    Ok(())
}

pub(super) fn num_gid_key(d: &Decimal) -> NumGidKey {
    if d.is_special() {
        return NumGidKey::S(d.canonical_key());
    }
    if d.is_zero() {
        return NumGidKey::I(0, 0);
    }
    let mut coeff = match d {
        Decimal::Small { coeff, .. } => i128::from(*coeff),
        Decimal::Wide { coeff, .. } => *coeff,
        _ => return NumGidKey::S(d.canonical_key()),
    };
    let mut scale = d.scale();
    while coeff % 10 == 0 {
        coeff /= 10;
        scale -= 1;
    }
    NumGidKey::I(coeff, scale)
}

/// Replace first/last row-index accumulators with materialized values
/// (once per distinct group). In comparison mode the candidate keeps
/// its `(ts, seq)` key so the cross-chunk merge compares keys
/// exactly; positional mode keeps the plain value.
pub(super) fn materialise_first_last(
    accs: &mut [Acc],
    stride: usize,
    ngroups: usize,
    arg_vecs: &[Option<Vector<'_>>],
    dict: &SymSnapshot,
    fl: &FlOrd<'_>,
) {
    if stride == 0 {
        return;
    }
    for g in 0..ngroups {
        for di in 0..stride {
            let idx = g * stride + di;
            let (row, is_first) = match accs.get(idx) {
                Some(Acc::FirstIdx(r)) => (*r, true),
                Some(Acc::LastIdx(r)) => (*r, false),
                _ => continue,
            };
            let value = row.and_then(|r| {
                arg_vecs
                    .get(di)
                    .and_then(|o| o.as_ref())
                    .map(|v| v.get_value(r, dict))
            });
            let ord = row.and_then(|r| fl.key(r));
            if let Some(slot) = accs.get_mut(idx) {
                *slot = match ord {
                    Some(ord) if is_first => Acc::FirstVal { ord, value },
                    Some(ord) => Acc::LastVal { ord, value },
                    // Comparison mode with no candidate row in this
                    // chunk: an absent ord-carrying candidate, so
                    // cross-chunk merges stay uniform (a present
                    // candidate always replaces it).
                    None if !fl.positional && fl.ts.is_some() && value.is_none() => {
                        if is_first {
                            Acc::FirstVal {
                                ord: (i64::MAX, u64::MAX),
                                value: None,
                            }
                        } else {
                            Acc::LastVal {
                                ord: (i64::MIN, 0),
                                value: None,
                            }
                        }
                    }
                    None => Acc::Val(value),
                };
            }
        }
    }
}

/// Caps for the dense slot-indexed typed paths (perf-queries Q6):
/// accumulator budget per chunk, and dictionary slots the dense
/// finalize merge will index directly.
pub(super) const DENSE_AGG_ACC_CAP: usize = 262_144;

/// Typed column kinds supported by the dense keyless SAMPLE BY kernel.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum NkColKind {
    F64,
    F32,
    I64,
    I32,
    I16,
    Timestamp,
}

pub(super) enum NkAcc {
    /// Counters (CountStar / CountArg).
    C(Vec<u64>),
    /// Float First/Last/Min/Max; `f64::NAN` marks "no non-NULL value"
    /// (stored NaN values are NULL and never enter the array).
    F(Vec<f64>),
    /// Integer/timestamp First/Last/Min/Max; `i64::MIN` is the unset
    /// marker (NULL sentinels were skipped before insertion).
    I(Vec<i64>),
}
