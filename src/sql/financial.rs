//! Financial aggregates: ordered-set percentiles, weighted aggregates,
//! covariance/correlation, and the EMA window kernel.
//!
//! These are "collecting" aggregates (like `median`): the executor's
//! generic path feeds them one typed `Value` per argument per row and
//! merges per-chunk states in task order. The state itself is scalar
//! (`f64` / [`Decimal`] accumulators, plus an ordered value list for
//! percentiles) — no per-row allocation beyond the list required by
//! exact percentile semantics — and both the weighted accumulators and
//! the percentile collector are associative/order-independent, so the
//! result is unchanged at any rayon thread count.
//!
//! PostgreSQL semantics followed here:
//! * `percentile_cont(p) WITHIN GROUP (ORDER BY x)` interpolates
//!   linearly at `p * (N-1)` over the non-NULL `x` values;
//! * `percentile_disc(p)` returns the first sorted value whose cumulative
//!   distribution reaches `p` (`ceil(p*N)-1`, clamped);
//! * `wavg`/`vwap` skip pairs where either operand is NULL and return
//!   NULL when the total weight is zero; `weighted_sum` is `sum(w*v)`;
//! * `covar_samp`/`covar_pop`/`corr` skip pairs where either operand is
//!   NULL, accumulate shifted cross-products (associative merge), and
//!   return NULL when there are too few pairs or a variance is zero;
//! * `ema(x, n)` seeds with the first non-NULL value and uses
//!   `alpha = 2/(n+1)` recursively, carrying the average over NULLs.

use crate::decimal::Decimal;
use crate::error::{Error, Result};

use super::cancel::check_token;
use super::cancel::CancelToken;
use super::catalog::SymSnapshot;
use super::compensated::CompensatedSum;
use super::expr::{compare_values, AggFunc};
use super::plan::{AggregateDef, WindowDef, WindowFunc};
use super::value::{SqlType, Value};

/// Mutable per-group state shared by the generic aggregate executor.
#[derive(Clone)]
pub(crate) enum FinAggState {
    /// Compensated float accumulators for `wavg`/`vwap`/`weighted_sum`.
    Weighted {
        sum_wv: CompensatedSum,
        sum_w: CompensatedSum,
        n: u64,
        sum_only: bool,
    },
    /// Exact decimal accumulators when either operand is `NUMERIC`.
    WeightedDec {
        sum_wv: Decimal,
        sum_w: Decimal,
        n: u64,
        sum_only: bool,
    },
    /// Collected fraction + non-NULL order values for `percentile_*`.
    Percentile {
        fraction: Option<Value>,
        values: Vec<Value>,
        discrete: bool,
        numeric: bool,
    },
    /// Shifted cross-product sums for `covar_samp`/`covar_pop`/`corr`.
    /// Sums are taken relative to the first finite sample of each
    /// variable so values clustered around a large offset keep their
    /// precision; merging rebases one state's sums onto the other's
    /// shift. Non-finite operands are counted per variable (#190)
    /// instead of silently skipped: `n_pair` counts every
    /// both-non-NULL pair, `sx`/`sxx` sum the finite x of every pair
    /// (likewise `sy`/`syy`; `sxy` only both-finite pairs), so the
    /// finite counts are `n_pair - nfx` / `n_pair - nfy` by
    /// subtraction, and the finaliser applies PostgreSQL's float8
    /// rules (a variable that is non-finite anywhere has a NaN
    /// centered sum; the cross sum is NaN if either variable is),
    /// matching the window kernel in `exec::window`.
    Moment {
        n_pair: u64,
        nfx: u64,
        nfy: u64,
        shift_x: f64,
        shift_y: f64,
        sx: f64,
        sy: f64,
        sxx: f64,
        syy: f64,
        sxy: f64,
        kind: MomentKind,
    },
}

/// Which second-order statistic a [`FinAggState::Moment`] finalizes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MomentKind {
    CovarPop,
    CovarSamp,
    Corr,
}

/// Small helper for percentile finalisation. For small groups a full
/// stable sort is cheapest; for large groups we only ever need the one or
/// two order statistics at the fraction's positions, so we keep the
/// values unsorted and use std's introselect (`select_nth_unstable_by`,
/// O(n) average) per requested index instead of an O(n log n) full sort.
enum ValueOrder {
    Sorted(Vec<Value>),
    Selected(Vec<Value>),
}

impl ValueOrder {
    const SELECT_THRESHOLD: usize = 128;

    fn new(values: &[Value], dict: &SymSnapshot) -> Self {
        if values.len() <= Self::SELECT_THRESHOLD {
            let mut sorted = values.to_vec();
            sorted.sort_by(|a, b| compare_values(a, b, dict));
            ValueOrder::Sorted(sorted)
        } else {
            ValueOrder::Selected(values.to_vec())
        }
    }

    fn at(&mut self, k: usize, dict: &SymSnapshot) -> Value {
        match self {
            ValueOrder::Sorted(sorted) => sorted[k].clone(),
            ValueOrder::Selected(values) => {
                let (_, mid, _) =
                    values.select_nth_unstable_by(k, |a, b| compare_values(a, b, dict));
                mid.clone()
            }
        }
    }

    /// `(element at k, element at k + 1)` for `k + 1 < len`: one
    /// introselect at `k` plus the minimum of the right partition,
    /// instead of two full introselects. The pair is exactly the two
    /// adjacent sorted elements percentile interpolation needs.
    fn pair(&mut self, k: usize, dict: &SymSnapshot) -> (Value, Value) {
        match self {
            ValueOrder::Sorted(sorted) => (sorted[k].clone(), sorted[k + 1].clone()),
            ValueOrder::Selected(values) => {
                let (_, mid, right) =
                    values.select_nth_unstable_by(k, |a, b| compare_values(a, b, dict));
                let a = mid.clone();
                let b = right
                    .iter()
                    .min_by(|x, y| compare_values(x, y, dict))
                    .expect("right partition non-empty")
                    .clone();
                (a, b)
            }
        }
    }
}

impl FinAggState {
    /// Build a fresh state from the planned aggregate definition.
    pub(crate) fn new(def: &AggregateDef) -> Self {
        if def.func.is_moment() {
            let kind = match def.func {
                AggFunc::CovarPop => MomentKind::CovarPop,
                AggFunc::CovarSamp => MomentKind::CovarSamp,
                _ => MomentKind::Corr,
            };
            FinAggState::Moment {
                n_pair: 0,
                nfx: 0,
                nfy: 0,
                shift_x: 0.0,
                shift_y: 0.0,
                sx: 0.0,
                sy: 0.0,
                sxx: 0.0,
                syy: 0.0,
                sxy: 0.0,
                kind,
            }
        } else if def.func.is_weighted() {
            let sum_only = def.func == AggFunc::WeightedSum;
            if matches!(def.ty, SqlType::Numeric(_)) {
                FinAggState::WeightedDec {
                    sum_wv: Decimal::zero(0),
                    sum_w: Decimal::zero(0),
                    n: 0,
                    sum_only,
                }
            } else {
                FinAggState::Weighted {
                    sum_wv: CompensatedSum::default(),
                    sum_w: CompensatedSum::default(),
                    n: 0,
                    sum_only,
                }
            }
        } else {
            FinAggState::Percentile {
                fraction: None,
                values: Vec::new(),
                discrete: def.func == AggFunc::PercentileDisc,
                numeric: matches!(def.ty, SqlType::Numeric(_)),
            }
        }
    }

    /// Add one input row. `args[0]` is the primary argument (weight or
    /// `ORDER BY` value), `args[1]` the extra argument (value / fraction).
    pub(crate) fn update(&mut self, args: &[Option<&Value>]) -> Result<()> {
        let first = args.first().copied().flatten();
        let second = args.get(1).copied().flatten();
        match self {
            FinAggState::Weighted {
                sum_wv, sum_w, n, ..
            } => {
                let (Some(a), Some(b)) = (first, second) else {
                    return Ok(());
                };
                if a.is_null() || b.is_null() {
                    return Ok(());
                }
                let a = as_f64(a)?;
                let b = as_f64(b)?;
                if a.is_nan() || b.is_nan() {
                    return Ok(());
                }
                sum_wv.push(a * b);
                sum_w.push(a);
                *n += 1;
            }
            FinAggState::WeightedDec {
                sum_wv, sum_w, n, ..
            } => {
                let (Some(a), Some(b)) = (first, second) else {
                    return Ok(());
                };
                if a.is_null() || b.is_null() {
                    return Ok(());
                }
                let da = as_decimal(a)?;
                let db = as_decimal(b)?;
                if da.is_special() || db.is_special() {
                    return Ok(());
                }
                *sum_wv = sum_wv.add(&da.mul(&db)?)?;
                *sum_w = sum_w.add(&da)?;
                *n += 1;
            }
            FinAggState::Moment {
                n_pair,
                nfx,
                nfy,
                shift_x,
                shift_y,
                sx,
                sy,
                sxx,
                syy,
                sxy,
                ..
            } => {
                let (Some(a), Some(b)) = (first, second) else {
                    return Ok(());
                };
                if a.is_null() || b.is_null() {
                    return Ok(());
                }
                let (x, y) = (as_f64(a)?, as_f64(b)?);
                // #190: non-finite operands count toward the pair
                // (and poison the affected centered sums at
                // finalise), as in PostgreSQL, instead of being
                // silently dropped. A finite operand still feeds
                // its own variable's sums for this pair. (No
                // finite sample of a variable yet exactly when
                // every prior pair's that operand was non-finite:
                // `n_pair == nfx` before this pair is counted.)
                // The both-finite fast path below is the pre-#190
                // body verbatim (shift set only on the very first
                // pair), so finite data pays nothing for #190.
                // If non-finite pairs came first, a variable's
                // shift may still be the initial 0.0 when its
                // first finite sample arrives here: centered sums
                // and means are shift-invariant, so sums relative
                // to 0.0 stay correct (only the large-offset
                // precision benefit is lost for that variable,
                // matching unshifted PostgreSQL); the slow path
                // sets a missed shift only when no finite sample
                // of that variable has been seen yet, so one
                // state's sums never mix two shifts.
                if x.is_finite() && y.is_finite() {
                    if *n_pair == 0 {
                        *shift_x = x;
                        *shift_y = y;
                    }
                    let dx = x - *shift_x;
                    let dy = y - *shift_y;
                    *sx += dx;
                    *sy += dy;
                    *sxx += dx * dx;
                    *syy += dy * dy;
                    *sxy += dx * dy;
                    *n_pair += 1;
                } else {
                    let x_fin = x.is_finite();
                    let y_fin = y.is_finite();
                    if x_fin {
                        if *n_pair == *nfx {
                            *shift_x = x;
                        }
                        let dx = x - *shift_x;
                        *sx += dx;
                        *sxx += dx * dx;
                    } else {
                        *nfx += 1;
                    }
                    if y_fin {
                        if *n_pair == *nfy {
                            *shift_y = y;
                        }
                        let dy = y - *shift_y;
                        *sy += dy;
                        *syy += dy * dy;
                    } else {
                        *nfy += 1;
                    }
                    *n_pair += 1;
                }
            }
            FinAggState::Percentile {
                fraction, values, ..
            } => {
                if let Some(v) = first {
                    if !v.is_null() {
                        values.push(v.clone());
                    }
                }
                if fraction.is_none() {
                    if let Some(f) = second {
                        if !f.is_null() {
                            *fraction = Some(f.clone());
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Merge another per-chunk state into this one.
    pub(crate) fn merge(&mut self, mut other: FinAggState) -> Result<()> {
        match (self, &mut other) {
            (
                FinAggState::Weighted {
                    sum_wv, sum_w, n, ..
                },
                FinAggState::Weighted {
                    sum_wv: owv,
                    sum_w: ow,
                    n: on,
                    ..
                },
            ) => {
                sum_wv.merge(*owv);
                sum_w.merge(*ow);
                *n += *on;
            }
            (
                FinAggState::WeightedDec {
                    sum_wv, sum_w, n, ..
                },
                FinAggState::WeightedDec {
                    sum_wv: owv,
                    sum_w: ow,
                    n: on,
                    ..
                },
            ) => {
                *sum_wv = sum_wv.add(owv)?;
                *sum_w = sum_w.add(ow)?;
                *n += *on;
            }
            (
                FinAggState::Moment {
                    n_pair,
                    nfx,
                    nfy,
                    shift_x,
                    shift_y,
                    sx,
                    sy,
                    sxx,
                    syy,
                    sxy,
                    kind,
                },
                FinAggState::Moment {
                    n_pair: on_pair,
                    nfx: onfx,
                    nfy: onfy,
                    shift_x: osx,
                    shift_y: osy,
                    sx: os,
                    sy: ot,
                    sxx: oss,
                    syy: ott,
                    sxy: ost,
                    kind: okind,
                },
            ) => {
                if *kind != *okind {
                    return Err(Error::TypeError(
                        "covariance state kind mismatch while merging".into(),
                    ));
                }
                if *on_pair == 0 {
                    return Ok(());
                }
                // Per-variable finite sums, rebased onto this
                // state's shift (adopted wholesale while this state
                // has no finite sample of that variable yet: every
                // pair so far had that operand non-finite). For
                // every row, x_A' = x_B' + dx and y_A' = y_B' + dy.
                // Finite counts are derived: `n_pair - nfx`.
                let on_x_fin = *on_pair - *onfx;
                if on_x_fin > 0 {
                    if *n_pair == *nfx {
                        *shift_x = *osx;
                        *sx = *os;
                        *sxx = *oss;
                    } else {
                        let dx = *osx - *shift_x;
                        let bn = on_x_fin as f64;
                        *sxx += *oss + 2.0 * dx * *os + bn * dx * dx;
                        *sx += *os + bn * dx;
                    }
                }
                let on_y_fin = *on_pair - *onfy;
                if on_y_fin > 0 {
                    if *n_pair == *nfy {
                        *shift_y = *osy;
                        *sy = *ot;
                        *syy = *ott;
                    } else {
                        let dy = *osy - *shift_y;
                        let bn = on_y_fin as f64;
                        *syy += *ott + 2.0 * dy * *ot + bn * dy * dy;
                        *sy += *ot + bn * dy;
                    }
                }
                // Cross sum, rebased onto the (possibly
                // just-adopted) shifts above using the other
                // state's per-variable sums. That rebase is exact
                // whenever the merged cross sum can be observed:
                // if either operand was non-finite anywhere, the
                // merged counters force a NaN cross sum at
                // finalise regardless of `sxy`; if nothing was
                // non-finite anywhere, every constituent state's
                // per-variable sums are its both-finite sums.
                {
                    let dx = *osx - *shift_x;
                    let dy = *osy - *shift_y;
                    let bn = *on_pair as f64;
                    *sxy += *ost + dx * *ot + dy * *os + bn * dx * dy;
                }
                *n_pair += *on_pair;
                *nfx += *onfx;
                *nfy += *onfy;
            }
            (
                FinAggState::Percentile {
                    fraction, values, ..
                },
                FinAggState::Percentile {
                    fraction: of,
                    values: ov,
                    ..
                },
            ) => {
                if fraction.is_none() {
                    *fraction = of.take();
                }
                values.append(ov);
            }
            _ => {
                return Err(Error::TypeError(
                    "financial aggregate state kind mismatch while merging".into(),
                ))
            }
        }
        Ok(())
    }

    /// Produce the final SQL value for a group.
    pub(crate) fn finalize(&self, dict: &SymSnapshot) -> Result<Value> {
        match self {
            FinAggState::Weighted {
                sum_wv, sum_w, n, ..
            } => {
                if *n == 0 {
                    return Ok(Value::Null);
                }
                let sum_only = matches!(self, FinAggState::Weighted { sum_only: true, .. });
                let value = if sum_only {
                    sum_wv.total()
                } else if sum_w.total() == 0.0 {
                    return Ok(Value::Null);
                } else {
                    sum_wv.total() / sum_w.total()
                };
                Ok(float_value(value))
            }
            FinAggState::WeightedDec {
                sum_wv, sum_w, n, ..
            } => {
                if *n == 0 {
                    return Ok(Value::Null);
                }
                let sum_only = matches!(self, FinAggState::WeightedDec { sum_only: true, .. });
                if sum_only {
                    Ok(Value::Numeric(sum_wv.clone()))
                } else if sum_w.is_zero() {
                    Ok(Value::Null)
                } else {
                    Ok(Value::Numeric(sum_wv.div(sum_w)?))
                }
            }
            FinAggState::Moment {
                n_pair,
                nfx,
                nfy,
                sx,
                sy,
                sxx,
                syy,
                sxy,
                kind,
                ..
            } => {
                if *n_pair == 0 {
                    return Ok(Value::Null);
                }
                // PostgreSQL float8 finals (#190), mirroring the
                // window kernel: a variable that is non-finite in
                // any pair has a NaN centered sum, and the cross
                // sum is NaN when either variable is. Centered sums
                // are invariant to the shift used during
                // accumulation: cxy = Σ(x-x̄)(y-ȳ), etc.
                let centered = |s2: f64, s1: f64, nn: u64| -> f64 {
                    let raw = s2 - s1 * s1 / nn as f64;
                    if raw.is_finite() {
                        raw.max(0.0)
                    } else {
                        raw
                    }
                };
                let cxx = if *nfx > 0 {
                    f64::NAN
                } else {
                    centered(*sxx, *sx, *n_pair - *nfx)
                };
                let cyy = if *nfy > 0 {
                    f64::NAN
                } else {
                    centered(*syy, *sy, *n_pair - *nfy)
                };
                let cxy = if *nfx > 0 || *nfy > 0 {
                    f64::NAN
                } else {
                    *sxy - *sx * *sy / *n_pair as f64
                };
                match kind {
                    MomentKind::CovarPop => Ok(float_value(cxy / *n_pair as f64)),
                    MomentKind::CovarSamp => {
                        if *n_pair < 2 {
                            Ok(Value::Null)
                        } else {
                            Ok(float_value(cxy / (*n_pair - 1) as f64))
                        }
                    }
                    MomentKind::Corr => {
                        // The zero guard applies to the centered
                        // sums themselves (a one-pair frame, or a
                        // constant variable, is NULL; a NaN sum is
                        // not zero and propagates).
                        if cxx == 0.0 || cyy == 0.0 {
                            return Ok(Value::Null);
                        }
                        let prod = cxx * cyy;
                        let denom = if prod.is_finite() {
                            prod.max(0.0).sqrt()
                        } else {
                            prod.sqrt()
                        };
                        let corr = cxy / denom;
                        Ok(float_value(if corr.is_finite() {
                            corr.clamp(-1.0, 1.0)
                        } else {
                            corr
                        }))
                    }
                }
            }
            FinAggState::Percentile {
                fraction,
                values,
                discrete,
                numeric,
            } => {
                let Some(fraction) = fraction else {
                    return Ok(Value::Null);
                };
                let p = fraction_to_f64(fraction)?;
                if !(0.0..=1.0).contains(&p) {
                    return Err(Error::TypeError(
                        "percentile fraction must be between 0 and 1".into(),
                    ));
                }
                if values.is_empty() || fraction.is_null() {
                    return Ok(Value::Null);
                }
                let n = values.len();
                let mut ord = ValueOrder::new(values, dict);
                if *discrete {
                    let idx = ((p * n as f64).ceil() as i64 - 1).clamp(0, n as i64 - 1);
                    return Ok(ord.at(idx as usize, dict));
                }
                if *numeric {
                    let frac = if let Value::Numeric(d) = fraction {
                        d.clone()
                    } else {
                        Decimal::from_f64(p)
                    };
                    if n == 1 {
                        let v = ord.at(0, dict);
                        return Ok(match v {
                            Value::Date(ns) => Value::Timestamp(ns),
                            other => other,
                        });
                    }
                    let pos = frac.mul(&Decimal::from_i64(n as i64 - 1))?;
                    let lo_dec = pos.trunc(0);
                    let lo = lo_dec.to_f64() as usize;
                    let weight = pos.sub(&lo_dec)?;
                    if lo + 1 >= n || weight.is_zero() {
                        return Ok(Value::Numeric(as_decimal(&ord.at(lo, dict))?));
                    }
                    let (av, bv) = ord.pair(lo, dict);
                    let a = as_decimal(&av)?;
                    let b = as_decimal(&bv)?;
                    let interpolated = a.add(&weight.mul(&b.sub(&a)?)?)?;
                    Ok(Value::Numeric(interpolated))
                } else {
                    // Temporal/interval inputs interpolate in their own
                    // type; date promotes to timestamp.
                    let temporal = |v: &Value| -> Option<Value> { interp_temporal_single(v) };
                    if n == 1 {
                        let v = ord.at(0, dict);
                        if let Some(t) = temporal(&v) {
                            return Ok(t);
                        }
                        return Ok(float_value(as_f64(&v)?));
                    }
                    let pos = p * (n - 1) as f64;
                    let lo = pos.floor() as usize;
                    let frac = pos - lo as f64;
                    if lo + 1 >= n || frac == 0.0 {
                        let v = ord.at(lo, dict);
                        if let Some(t) = temporal(&v) {
                            return Ok(t);
                        }
                        return Ok(float_value(as_f64(&v)?));
                    }
                    let (av, bv) = ord.pair(lo, dict);
                    if let Some(t) = interp_temporal_pair(&av, &bv, frac) {
                        return Ok(t);
                    }
                    let a = as_f64(&av)?;
                    let b = as_f64(&bv)?;
                    Ok(float_value(a + frac * (b - a)))
                }
            }
        }
    }
}

fn interp_ns(a: i64, b: i64, frac: f64) -> i64 {
    let delta = (b as i128) - (a as i128);
    let v = (a as i128) + (frac * delta as f64).round() as i128;
    v.clamp(i64::MIN as i128, i64::MAX as i128) as i64
}

fn interp_temporal_single(v: &Value) -> Option<Value> {
    Some(match v {
        Value::Date(ns) => Value::Timestamp(*ns),
        Value::Timestamp(_) | Value::TimestampTz(_) | Value::Time(_) | Value::Interval(_) => {
            v.clone()
        }
        _ => return None,
    })
}

fn interp_temporal_pair(a: &Value, b: &Value, frac: f64) -> Option<Value> {
    let li = |x: i64, y: i64| interp_ns(x, y, frac);
    Some(match (a, b) {
        (Value::Timestamp(x), Value::Timestamp(y)) => Value::Timestamp(li(*x, *y)),
        (Value::TimestampTz(x), Value::TimestampTz(y)) => Value::TimestampTz(li(*x, *y)),
        (Value::Date(x), Value::Date(y)) => Value::Timestamp(li(*x, *y)),
        (Value::Time(x), Value::Time(y)) => Value::Time(li(*x, *y)),
        (Value::Interval(x), Value::Interval(y)) => Value::Interval(crate::sql::tz::PgInterval {
            // Difference in f64: `y - x` in i64 would overflow (panic)
            // for opposite-extreme fields (#548 audit).
            months: ((x.months as f64) + frac * (y.months as f64 - x.months as f64)).round() as i64,
            days: ((x.days as f64) + frac * (y.days as f64 - x.days as f64)).round() as i64,
            ns: li(x.ns, y.ns),
        }),
        _ => return None,
    })
}

fn float_value(f: f64) -> Value {
    // Computed results carry genuine NaN (PostgreSQL semantics); only
    // storage slices use NaN as their NULL sentinel.
    Value::Float(f)
}

fn as_f64(value: &Value) -> Result<f64> {
    match value {
        Value::Long(x) => Ok(*x as f64),
        Value::Float(x) => Ok(*x),
        Value::Numeric(d) => Ok(d.to_f64()),
        Value::Timestamp(ns) => Ok(*ns as f64),
        _ => Err(Error::TypeError("expected a numeric value".into())),
    }
}

fn as_decimal(value: &Value) -> Result<Decimal> {
    Ok(match value {
        Value::Long(x) => Decimal::from_i64(*x),
        Value::Float(x) => Decimal::from_f64(*x),
        Value::Numeric(d) => d.clone(),
        _ => return Err(Error::TypeError("expected a numeric value".into())),
    })
}

fn fraction_to_f64(value: &Value) -> Result<f64> {
    match value {
        Value::Float(x) => Ok(*x),
        Value::Long(x) => Ok(*x as f64),
        Value::Numeric(d) => Ok(d.to_f64()),
        _ => Err(Error::TypeError(
            "percentile fraction must be numeric".into(),
        )),
    }
}

/// Generic (Value-based) implementation of the financial window
/// functions for one partition segment. `sorted` holds row indexes in
/// window order; results are written back to their original row positions.
pub(crate) fn compute_window_generic(
    def: &WindowDef,
    arg_vals: &[Value],
    sorted: &[usize],
    result: &mut [Value],
    dict: &SymSnapshot,
    cancel: Option<&CancelToken>,
    base: usize,
) -> Result<()> {
    check_token(cancel)?;
    let m = sorted.len();
    if m == 0 {
        return Ok(());
    }
    let win = (def.offset as usize).min(m).max(1);
    let checked = |p: usize| -> Result<()> {
        if p & 255 == 0 {
            check_token(cancel)?;
        }
        Ok(())
    };
    let value_at = |p: usize| -> &Value { &arg_vals[sorted[p]] };
    let num = |v: &Value| -> Option<f64> {
        match v {
            Value::Long(x) => Some(*x as f64),
            // A computed NaN is a genuine numeric input here (it can
            // only arrive as a `Value`, never as a storage sentinel):
            // moving sums/averages over it are NaN, as in PostgreSQL,
            // instead of silently skipping the row. Stored NaNs never
            // reach this kernel — storage loads map them to NULL.
            Value::Float(x) => Some(*x),
            Value::Numeric(d) if !d.is_special() => Some(d.to_f64()),
            Value::Timestamp(ns) => Some(*ns as f64),
            _ => None,
        }
    };

    match &def.func {
        WindowFunc::Moving(func) => match func {
            AggFunc::Sum | AggFunc::Avg => {
                let is_avg = *func == AggFunc::Avg;
                if matches!(def.ty, SqlType::Numeric(_)) {
                    let mut pref = vec![Decimal::zero(0); m + 1];
                    let mut cnt = vec![0u64; m + 1];
                    for i in 0..m {
                        checked(base + i)?;
                        pref[i + 1] = pref[i].clone();
                        cnt[i + 1] = cnt[i];
                        if matches!(
                            value_at(i),
                            Value::Long(_) | Value::Float(_) | Value::Numeric(_)
                        ) {
                            let d = as_decimal(value_at(i))?;
                            if !d.is_special() {
                                pref[i + 1] = pref[i].add(&d)?;
                                cnt[i + 1] += 1;
                            }
                        }
                    }
                    for pos in 0..m {
                        checked(base + pos)?;
                        let l = pos.saturating_sub(win - 1);
                        let c = cnt[pos + 1] - cnt[l];
                        let v = if c == 0 {
                            Value::Null
                        } else {
                            let s = pref[pos + 1].sub(&pref[l])?;
                            if is_avg {
                                Value::Numeric(s.div(&Decimal::from_i64(c as i64))?)
                            } else {
                                Value::Numeric(s)
                            }
                        };
                        result[sorted[pos]] = v;
                    }
                } else {
                    // Sliding compensated window sum: add the entering row
                    // and compensated-subtract the leaving row. A prefix-sum
                    // difference (`pref[pos+1] - pref[l]`) is itself lossy
                    // when large prefixes cancel, so keep a compensated
                    // running sum of just the current window instead.
                    let mut acc = CompensatedSum::default();
                    let mut c: u64 = 0;
                    for pos in 0..m {
                        checked(base + pos)?;
                        if let Some(x) = num(value_at(pos)) {
                            acc.push(x);
                            c += 1;
                        }
                        if pos >= win {
                            if let Some(x) = num(value_at(pos - win)) {
                                acc.remove(x);
                                c -= 1;
                            }
                        }
                        let v = if c == 0 {
                            Value::Null
                        } else {
                            let s = acc.total();
                            if is_avg {
                                Value::Float(s / c as f64)
                            } else if matches!(
                                def.ty,
                                SqlType::Long | SqlType::Int | SqlType::Short
                            ) {
                                Value::Long(s.clamp(i64::MIN as f64, i64::MAX as f64) as i64)
                            } else {
                                Value::Float(s)
                            }
                        };
                        result[sorted[pos]] = v;
                    }
                }
            }
            AggFunc::Count => {
                let mut pref = vec![0u64; m + 1];
                for i in 0..m {
                    checked(base + i)?;
                    let keep = def.star || !value_at(i).is_null();
                    pref[i + 1] = pref[i] + u64::from(keep);
                }
                for pos in 0..m {
                    checked(base + pos)?;
                    let l = pos.saturating_sub(win - 1);
                    result[sorted[pos]] = Value::Long((pref[pos + 1] - pref[l]) as i64);
                }
            }
            AggFunc::Min | AggFunc::Max => {
                let want_min = *func == AggFunc::Min;
                let mut deque: std::collections::VecDeque<usize> =
                    std::collections::VecDeque::new();
                let mut inserted = 0usize;
                for pos in 0..m {
                    checked(base + pos)?;
                    while inserted <= pos {
                        let p = inserted;
                        if !value_at(p).is_null() {
                            let v = value_at(p);
                            while let Some(&back) = deque.back() {
                                let ord = compare_values(value_at(back), v, dict);
                                let worse = if want_min {
                                    ord == std::cmp::Ordering::Greater
                                } else {
                                    ord == std::cmp::Ordering::Less
                                };
                                if worse {
                                    deque.pop_back();
                                } else {
                                    break;
                                }
                            }
                            deque.push_back(p);
                        }
                        inserted += 1;
                    }
                    let l = pos.saturating_sub(win - 1);
                    while matches!(deque.front(), Some(&f) if f < l) {
                        deque.pop_front();
                    }
                    result[sorted[pos]] = match deque.front() {
                        Some(&f) if f >= l => value_at(f).clone(),
                        _ => Value::Null,
                    };
                }
            }
            AggFunc::StddevSamp => {
                // Shift by the first finite input (a leading NaN/Inf
                // must not poison finite frames after it leaves the
                // window); non-finite inputs count toward `cnt` but
                // contribute 0 to the prefix sums, and any frame
                // containing one is NaN — the typed kernel's rule.
                let shift = (0..m)
                    .find_map(|i| num(value_at(i)).filter(|x| x.is_finite()))
                    .unwrap_or(0.0);
                let mut s1 = vec![0f64; m + 1];
                let mut s2 = vec![0f64; m + 1];
                let mut cnt = vec![0u64; m + 1];
                let mut nfin = vec![0u64; m + 1];
                for i in 0..m {
                    checked(base + i)?;
                    let raw = num(value_at(i));
                    let v = match raw {
                        Some(x) if x.is_finite() => x - shift,
                        _ => 0.0,
                    };
                    s1[i + 1] = s1[i] + v;
                    s2[i + 1] = s2[i] + v * v;
                    cnt[i + 1] = cnt[i] + u64::from(raw.is_some());
                    nfin[i + 1] = nfin[i] + u64::from(raw.is_some_and(|x| !x.is_finite()));
                }
                for pos in 0..m {
                    checked(base + pos)?;
                    let l = pos.saturating_sub(win - 1);
                    let c = cnt[pos + 1] - cnt[l];
                    result[sorted[pos]] = if c < 2 {
                        Value::Null
                    } else if nfin[pos + 1] > nfin[l] {
                        Value::Float(f64::NAN)
                    } else {
                        let a = s1[pos + 1] - s1[l];
                        let b = s2[pos + 1] - s2[l];
                        let var_raw = (b - a * a / c as f64) / (c - 1) as f64;
                        let var = if var_raw.is_finite() {
                            var_raw.max(0.0)
                        } else {
                            var_raw
                        };
                        Value::Float(var.sqrt())
                    };
                }
            }
            AggFunc::Median => {
                // `mmed(x, n)`: median (same rule as the `median`
                // aggregate) of the non-NULL values in the trailing
                // `n`-row window; NULL when the window has none.
                for pos in 0..m {
                    checked(base + pos)?;
                    let l = pos.saturating_sub(win - 1);
                    let vals: Vec<Value> = (l..=pos)
                        .map(|p| value_at(p).clone())
                        .filter(|v| !v.is_null() && !matches!(v, Value::Float(f) if f.is_nan()))
                        .collect();
                    result[sorted[pos]] = super::exec::median_value(&vals, dict)?;
                }
            }
            _ => {
                return Err(Error::Unsupported(format!(
                    "moving window aggregate {}",
                    func.as_str()
                )))
            }
        },
        WindowFunc::Ema => {
            // Span-based exponential moving average: alpha = 2/(n+1),
            // seeded with the first non-NULL value and recursively
            // e[i] = alpha*x[i] + (1-alpha)*e[i-1]. NULL inputs are
            // skipped (the previous average is carried forward).
            let alpha = 2.0 / ((def.offset.max(1) as f64) + 1.0);
            let beta = 1.0 - alpha;
            let mut ema: Option<f64> = None;
            for (pos, &row) in sorted.iter().enumerate() {
                checked(base + pos)?;
                if let Some(x) = num(&arg_vals[row]) {
                    ema = Some(match ema {
                        Some(prev) => alpha * x + beta * prev,
                        None => x,
                    });
                }
                result[row] = ema.map(Value::Float).unwrap_or(Value::Null);
            }
        }
        WindowFunc::Deltas => {
            let mut prev: Option<&Value> = None;
            for (pos, &row) in sorted.iter().enumerate() {
                checked(base + pos)?;
                let cur = &arg_vals[row];
                result[row] = match prev {
                    Some(p) if !p.is_null() && !cur.is_null() => {
                        if matches!(def.ty, SqlType::Long | SqlType::Int | SqlType::Short) {
                            let a = as_decimal(p)?.to_f64();
                            let b = as_decimal(cur)?.to_f64();
                            Value::Long((b - a).clamp(i64::MIN as f64, i64::MAX as f64) as i64)
                        } else {
                            match (num(p), num(cur)) {
                                (Some(a), Some(b)) => Value::Float(b - a),
                                _ => Value::Null,
                            }
                        }
                    }
                    _ => Value::Null,
                };
                prev = Some(cur);
            }
        }
        WindowFunc::Ratios => {
            let mut prev: Option<&Value> = None;
            for (pos, &row) in sorted.iter().enumerate() {
                checked(base + pos)?;
                let cur = &arg_vals[row];
                result[row] = match prev.and_then(num).zip(num(cur)) {
                    Some((d, x)) if d != 0.0 => Value::Float(x / d),
                    _ => Value::Null,
                };
                prev = Some(cur);
            }
        }
        WindowFunc::Fills => {
            let mut last = Value::Null;
            for &pos in sorted {
                checked(base + pos)?;
                let cur = &arg_vals[pos];
                if !cur.is_null() {
                    last = cur.clone();
                }
                result[pos] = last.clone();
            }
        }
        WindowFunc::Prds => {
            // Running product over the partition prefix (kdb+
            // `prds`). A NULL (or NaN/special) input poisons the
            // running product from that row on: the product with a
            // NULL is NULL, and every later cumulative product
            // includes it. Integer products accumulate in i128 and
            // overflow is an error, never a clamped value.
            let is_nullish = |v: &Value| {
                v.is_null()
                    || matches!(v, Value::Float(f) if f.is_nan())
                    || matches!(v, Value::Numeric(d) if d.is_special())
            };
            if matches!(def.ty, SqlType::Numeric(_)) {
                let mut acc: Option<Decimal> = None;
                let mut poisoned = false;
                for (pos, &row) in sorted.iter().enumerate() {
                    checked(base + pos)?;
                    let cur = &arg_vals[row];
                    if poisoned || is_nullish(cur) {
                        poisoned = true;
                        result[row] = Value::Null;
                        continue;
                    }
                    let d = as_decimal(cur)?;
                    acc = Some(match acc {
                        None => d,
                        Some(a) => a.mul(&d)?,
                    });
                    result[row] = Value::Numeric(acc.clone().expect("just set"));
                }
            } else if matches!(def.ty, SqlType::Long) {
                let mut acc: Option<i128> = None;
                let mut poisoned = false;
                for (pos, &row) in sorted.iter().enumerate() {
                    checked(base + pos)?;
                    let cur = &arg_vals[row];
                    if poisoned || is_nullish(cur) {
                        poisoned = true;
                        result[row] = Value::Null;
                        continue;
                    }
                    let x: i128 = match cur {
                        Value::Long(v) => i128::from(*v),
                        Value::Numeric(d) => d.coeff_i128_at_scale(0).ok_or_else(|| {
                            Error::TypeError(
                                "prds integer argument has a non-integral value".into(),
                            )
                        })?,
                        Value::Float(f) if f.fract() == 0.0 && f.is_finite() => *f as i128,
                        _ => {
                            return Err(Error::TypeError(
                                "prds integer argument has a non-integral value".into(),
                            ));
                        }
                    };
                    let next = match acc {
                        None => x,
                        Some(a) => a.checked_mul(x).ok_or_else(|| {
                            Error::Overflow("prds running product overflowed i128".into())
                        })?,
                    };
                    acc = Some(next);
                    result[row] = if next >= i128::from(i64::MIN) && next <= i128::from(i64::MAX) {
                        Value::Long(next as i64)
                    } else {
                        return Err(Error::Overflow(
                            "prds running product overflowed bigint".into(),
                        ));
                    };
                }
            } else {
                let mut acc: Option<f64> = None;
                let mut poisoned = false;
                for (pos, &row) in sorted.iter().enumerate() {
                    checked(base + pos)?;
                    let cur = &arg_vals[row];
                    if poisoned || is_nullish(cur) {
                        poisoned = true;
                        result[row] = Value::Null;
                        continue;
                    }
                    let x = num(cur)
                        .ok_or_else(|| Error::TypeError("prds argument must be numeric".into()))?;
                    acc = Some(match acc {
                        None => x,
                        Some(a) => a * x,
                    });
                    result[row] = float_value(acc.expect("just set"));
                }
            }
        }
        WindowFunc::Differ => {
            // `true` for the first row of the partition and wherever
            // the value differs from the previous row (`IS DISTINCT
            // FROM`: NULL vs value differs, NULL vs NULL does not).
            let nullish = |v: &Value| v.is_null() || matches!(v, Value::Float(f) if f.is_nan());
            let mut prev: Option<Value> = None;
            for (pos, &row) in sorted.iter().enumerate() {
                checked(base + pos)?;
                let cur = &arg_vals[row];
                result[row] = Value::Bool(match &prev {
                    None => true,
                    Some(p) => {
                        if nullish(p) || nullish(cur) {
                            nullish(p) != nullish(cur)
                        } else {
                            compare_values(p, cur, dict) != std::cmp::Ordering::Equal
                        }
                    }
                });
                prev = Some(cur.clone());
            }
        }
        _ => {
            return Err(Error::Unsupported("financial window function".into()));
        }
    }
    Ok(())
}
