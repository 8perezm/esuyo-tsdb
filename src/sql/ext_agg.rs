//! Extension aggregates that are not part of the original financial kernel
//! set: boolean reduction (`bool_and`/`bool_or`/`every`), keyed extrema
//! (`max_by`/`min_by`), `mode`, `product`, `twap`, the `regr_*` family,
//! `skewness`/`kurtosis` and `bit_and`/`bit_or`.
//!
//! These are "collecting" aggregates: the executor's generic path feeds
//! them one typed `Value` per argument per row and merges per-chunk states
//! in task order. Every state here is associative and commutative, so a
//! query returns the same answer at every rayon thread count and under
//! any partitioning, with one exception: `max_by`/`min_by` resolve equal
//! keys in favour of the row earliest in (timestamp, storage) order
//! (reference-engine-B semantics, mirroring its timestamp-ordered
//! scan; on sources without a designated timestamp, storage order).
//! NULL inputs are skipped (PostgreSQL convention),
//! except that `max_by`/`min_by` keep a NULL value at the extremal
//! key (issue #293); an empty group returns NULL except for
//! `count_if`/`regr_count` (0).
//!
//! Conventions (also documented in <https://esuyo.com/tsdb/docs/query/aggregates/>):
//! * `bool_and`/`every` = true iff every non-NULL input is true;
//!   `bool_or` = true iff at least one non-NULL input is true.
//! * `max_by(v, k)` / `min_by(v, k)` return `v` from the row with the
//!   largest / smallest key `k`, even when that `v` is NULL (rows
//!   with a NULL key never win); equal keys keep the `v` of the row
//!   earliest in (timestamp, storage) order (issue #293).
//! * `twap(ts, px)` uses the *piecewise-constant, previous-observation*
//!   convention: after sorting by `ts`, each price `p_i` is weighted by
//!   `t_i - t_{i-1}` (the first price has weight zero), so
//!   `twap = Σ(t_i-t_{i-1})*p_i / Σ(t_i-t_{i-1})`. When all timestamps
//!   are equal the price at the greatest timestamp (smallest value on a
//!   tie) is returned. Prices are accumulated with exact `Decimal`
//!   arithmetic when the price argument is NUMERIC.
//! * `regr_*` follow PostgreSQL's `(Y, X)` argument order: the **first**
//!   argument is the dependent variable Y, the **second** the independent
//!   variable X. `regr_slope = cov(X,Y)/var_pop(X)`.
//! * `skewness` and `kurtosis` are the bias-corrected **sample** estimators
//!   used by PostgreSQL, pandas and Excel: skewness scales the third
//!   central moment by `sqrt(n(n-1))/(n-2)` and kurtosis is the sample
//!   excess kurtosis with the `(n-1)/(n-2)/(n-3)` corrections. NULL when
//!   the required higher moment is undefined (n < 3 / n < 4 or m2 == 0).

use std::collections::HashMap;
use std::hash::Hash;

use crate::decimal::Decimal;
use crate::error::{Error, Result};

use super::catalog::SymSnapshot;
use super::compensated::CompensatedSum;
use super::expr::compare_values;
use super::mem_budget::charge;
use super::plan::AggregateDef;
use super::value::{SqlType, Value};

/// The function carried by [`super::expr::AggFunc::Ext`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum ExtAggFunc {
    BoolAnd,
    BoolOr,
    CountIf,
    MaxBy,
    MinBy,
    Mode,
    Product,
    Twap,
    RegrSlope,
    RegrIntercept,
    RegrCount,
    RegrAvgx,
    RegrAvgy,
    RegrSxx,
    RegrSyy,
    RegrSxy,
    RegrR2,
    Skewness,
    Kurtosis,
    BitAnd,
    BitOr,
    JsonAgg,
    JsonbAgg,
    JsonObjectAgg,
    JsonbObjectAgg,
}

impl ExtAggFunc {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            ExtAggFunc::BoolAnd => "bool_and",
            ExtAggFunc::BoolOr => "bool_or",
            ExtAggFunc::CountIf => "count_if",
            ExtAggFunc::MaxBy => "max_by",
            ExtAggFunc::MinBy => "min_by",
            ExtAggFunc::Mode => "mode",
            ExtAggFunc::Product => "product",
            ExtAggFunc::Twap => "twap",
            ExtAggFunc::RegrSlope => "regr_slope",
            ExtAggFunc::RegrIntercept => "regr_intercept",
            ExtAggFunc::RegrCount => "regr_count",
            ExtAggFunc::RegrAvgx => "regr_avgx",
            ExtAggFunc::RegrAvgy => "regr_avgy",
            ExtAggFunc::RegrSxx => "regr_sxx",
            ExtAggFunc::RegrSyy => "regr_syy",
            ExtAggFunc::RegrSxy => "regr_sxy",
            ExtAggFunc::RegrR2 => "regr_r2",
            ExtAggFunc::Skewness => "skewness",
            ExtAggFunc::Kurtosis => "kurtosis",
            ExtAggFunc::BitAnd => "bit_and",
            ExtAggFunc::BitOr => "bit_or",
            ExtAggFunc::JsonAgg => "json_agg",
            ExtAggFunc::JsonbAgg => "jsonb_agg",
            ExtAggFunc::JsonObjectAgg => "json_object_agg",
            ExtAggFunc::JsonbObjectAgg => "jsonb_object_agg",
        }
    }

    /// Every name (canonical and alias spellings) that
    /// [`ExtAggFunc::from_name`] resolves (review N3 registry).
    #[allow(dead_code)] // registry API (review N3); used via AggFunc::all_names
    pub(crate) fn all_names() -> Vec<&'static str> {
        vec![
            "bool_and",
            "every",
            "bool_or",
            "count_if",
            "max_by",
            "arg_max",
            "min_by",
            "arg_min",
            "mode",
            "product",
            "prd",
            "twap",
            "regr_slope",
            "regr_intercept",
            "regr_count",
            "regr_avgx",
            "regr_avgy",
            "regr_sxx",
            "regr_syy",
            "regr_sxy",
            "regr_r2",
            "skewness",
            "kurtosis",
            "bit_and",
            "bit_or",
            "json_agg",
            "jsonb_agg",
            "json_object_agg",
            "jsonb_object_agg",
        ]
    }

    /// Resolve a lower-cased function name. `every` is the SQL-standard
    /// alias of `bool_and`, `arg_max`/`arg_min` the kdb-style aliases of
    /// `max_by`/`min_by`, and `prd` the kdb alias of `product`.
    /// `weighted_avg` is an alias of the existing `wavg` and is handled
    /// in `AggFunc::from_name`, not here.
    pub(crate) fn from_name(name: &str) -> Option<Self> {
        Some(match name {
            "bool_and" | "every" => ExtAggFunc::BoolAnd,
            "bool_or" => ExtAggFunc::BoolOr,
            "count_if" => ExtAggFunc::CountIf,
            "max_by" | "arg_max" => ExtAggFunc::MaxBy,
            "min_by" | "arg_min" => ExtAggFunc::MinBy,
            "mode" => ExtAggFunc::Mode,
            "product" | "prd" => ExtAggFunc::Product,
            "twap" => ExtAggFunc::Twap,
            "regr_slope" => ExtAggFunc::RegrSlope,
            "regr_intercept" => ExtAggFunc::RegrIntercept,
            "regr_count" => ExtAggFunc::RegrCount,
            "regr_avgx" => ExtAggFunc::RegrAvgx,
            "regr_avgy" => ExtAggFunc::RegrAvgy,
            "regr_sxx" => ExtAggFunc::RegrSxx,
            "regr_syy" => ExtAggFunc::RegrSyy,
            "regr_sxy" => ExtAggFunc::RegrSxy,
            "regr_r2" => ExtAggFunc::RegrR2,
            "skewness" => ExtAggFunc::Skewness,
            "kurtosis" => ExtAggFunc::Kurtosis,
            "bit_and" => ExtAggFunc::BitAnd,
            "bit_or" => ExtAggFunc::BitOr,
            "json_agg" => ExtAggFunc::JsonAgg,
            "jsonb_agg" => ExtAggFunc::JsonbAgg,
            "json_object_agg" => ExtAggFunc::JsonObjectAgg,
            "jsonb_object_agg" => ExtAggFunc::JsonbObjectAgg,
            _ => return None,
        })
    }

    /// Number of SQL arguments (all of these are fixed-arity).
    pub(crate) fn argc(self) -> usize {
        match self {
            ExtAggFunc::MaxBy
            | ExtAggFunc::MinBy
            | ExtAggFunc::Twap
            | ExtAggFunc::RegrSlope
            | ExtAggFunc::RegrIntercept
            | ExtAggFunc::RegrCount
            | ExtAggFunc::RegrAvgx
            | ExtAggFunc::RegrAvgy
            | ExtAggFunc::RegrSxx
            | ExtAggFunc::RegrSyy
            | ExtAggFunc::RegrSxy
            | ExtAggFunc::RegrR2
            | ExtAggFunc::JsonObjectAgg
            | ExtAggFunc::JsonbObjectAgg => 2,
            _ => 1,
        }
    }
}

/// Hashable key for `mode`'s frequency map. Mirrors the executor's
/// `KeyVal` but lives here so it can be used from this module.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) enum ModeKey {
    Bool(bool),
    Long(i64),
    Float(u64),
    Text(String),
    Timestamp(i64),
    Numeric(String),
    Uuid(crate::uuid::Uuid),
    /// Normalised interval total in nanoseconds (#271, #282).
    Interval(i128),
}

impl ModeKey {
    fn of(v: &Value) -> Option<Self> {
        Some(match v {
            Value::Null => return None,
            Value::Bool(b) => ModeKey::Bool(*b),
            Value::Long(x) => ModeKey::Long(*x),
            Value::Float(f) => ModeKey::Float(if *f == 0.0 {
                0.0f64.to_bits()
            } else {
                f.to_bits()
            }),
            Value::Text(s) => ModeKey::Text(s.clone()),
            Value::Timestamp(ns) | Value::Date(ns) | Value::Time(ns) | Value::TimestampTz(ns) => {
                ModeKey::Timestamp(*ns)
            }
            Value::Interval(iv) => ModeKey::Interval(iv.total_ns_pg()),
            Value::Numeric(d) => ModeKey::Numeric(d.canonical_key()),
            Value::Uuid(u) => ModeKey::Uuid(*u),
        })
    }
}

#[derive(Clone)]
pub(crate) enum ExtAggState {
    /// `bool_and` / `bool_or`.
    Bool {
        n: u64,
        any_true: bool,
        any_false: bool,
        is_and: bool,
    },
    /// `max_by` / `min_by`: best (value, key) pair so far, plus
    /// the winner's first/last ordering key `(ts, storage seq)`
    /// (issue #293 tie rule; `None` on positional paths).
    ByKey {
        value: Option<Value>,
        key: Option<Value>,
        ord: Option<(i64, u64)>,
        want_max: bool,
    },
    /// `mode`: value -> frequency.
    Mode(HashMap<ModeKey, (u64, Value)>),
    /// Exact decimal product (NUMERIC inputs).
    ProductDec(Option<Decimal>),
    /// i128 product (integer inputs).
    ProductInt(Option<i128>),
    /// f64 product (real/double inputs).
    ProductFloat(Option<f64>),
    /// `twap`: collected (timestamp ns, price) pairs.
    Twap(Vec<(i64, Value)>),
    /// Shifted power sums for skewness / kurtosis.
    Moments4 {
        n: u64,
        shift: f64,
        s1: f64,
        s2: f64,
        s3: f64,
        s4: f64,
    },
    /// `(Y, X)` moment state for the `regr_*` family, with shifted
    /// cross-products so values around a large offset keep precision.
    /// Non-finite operands are counted per variable (#190), as in
    /// the `Moment` state: `n_pair` counts every both-non-NULL pair
    /// (that is `regr_count`), `sx`/`sxx` sum the finite x of every
    /// pair (likewise `sy`/`syy`; `sxy` only both-finite pairs), so
    /// the finite counts are `n_pair - nfx` / `n_pair - nfy` by
    /// subtraction, and `nan_*`/`sinf_*` describe the non-finite
    /// operands so the means follow PostgreSQL's float8 rules (NaN
    /// poisons, opposite infinities cancel to NaN, a single
    /// infinity sign wins), matching the window kernel.
    Regr {
        n_pair: u64,
        nfx: u64,
        nfy: u64,
        nan_x: u64,
        nan_y: u64,
        sinf_x: i64,
        sinf_y: i64,
        shift_x: f64,
        shift_y: f64,
        sx: f64,
        sy: f64,
        sxx: f64,
        syy: f64,
        sxy: f64,
    },
    /// `bit_and` / `bit_or` over integer inputs.
    Bits { acc: Option<i128>, is_and: bool },
    /// JSON aggregates (see `sql::json_agg`).
    Json(super::json_agg::JsonAggState),
}

impl ExtAggState {
    pub(crate) fn new(func: ExtAggFunc, def: &AggregateDef) -> Self {
        match func {
            ExtAggFunc::BoolAnd | ExtAggFunc::BoolOr => ExtAggState::Bool {
                n: 0,
                any_true: false,
                any_false: false,
                is_and: func == ExtAggFunc::BoolAnd,
            },
            ExtAggFunc::MaxBy | ExtAggFunc::MinBy => ExtAggState::ByKey {
                value: None,
                key: None,
                ord: None,
                want_max: func == ExtAggFunc::MaxBy,
            },
            ExtAggFunc::CountIf => {
                // The planner rewrites count_if into count(CASE ...),
                // never reaching this state; keep a reachable default.
                ExtAggState::Bool {
                    n: 0,
                    any_true: false,
                    any_false: false,
                    is_and: true,
                }
            }
            ExtAggFunc::Mode => ExtAggState::Mode(HashMap::new()),
            ExtAggFunc::Product => match def.ty {
                SqlType::Numeric(_) => ExtAggState::ProductDec(None),
                SqlType::Float | SqlType::Real => ExtAggState::ProductFloat(None),
                _ => ExtAggState::ProductInt(None),
            },
            ExtAggFunc::Twap => ExtAggState::Twap(Vec::new()),
            ExtAggFunc::Skewness | ExtAggFunc::Kurtosis => ExtAggState::Moments4 {
                n: 0,
                shift: 0.0,
                s1: 0.0,
                s2: 0.0,
                s3: 0.0,
                s4: 0.0,
            },
            ExtAggFunc::RegrSlope
            | ExtAggFunc::RegrIntercept
            | ExtAggFunc::RegrCount
            | ExtAggFunc::RegrAvgx
            | ExtAggFunc::RegrAvgy
            | ExtAggFunc::RegrSxx
            | ExtAggFunc::RegrSyy
            | ExtAggFunc::RegrSxy
            | ExtAggFunc::RegrR2 => ExtAggState::Regr {
                n_pair: 0,
                nfx: 0,
                nfy: 0,
                nan_x: 0,
                nan_y: 0,
                sinf_x: 0,
                sinf_y: 0,
                shift_x: 0.0,
                shift_y: 0.0,
                sx: 0.0,
                sy: 0.0,
                sxx: 0.0,
                syy: 0.0,
                sxy: 0.0,
            },
            ExtAggFunc::BitAnd | ExtAggFunc::BitOr => ExtAggState::Bits {
                acc: None,
                is_and: func == ExtAggFunc::BitAnd,
            },
            ExtAggFunc::JsonAgg
            | ExtAggFunc::JsonbAgg
            | ExtAggFunc::JsonObjectAgg
            | ExtAggFunc::JsonbObjectAgg => {
                ExtAggState::Json(super::json_agg::JsonAggState::new(func, def))
            }
        }
    }

    /// Add one row. `args[0]` is the primary SQL argument; `args[1]` the
    /// second operand (key / price / X), where applicable.
    pub(crate) fn update(
        &mut self,
        args: &[Option<&Value>],
        order_vals: &[Value],
        dict: &SymSnapshot,
        ord: Option<(i64, u64)>,
    ) -> Result<()> {
        let first = args.first().copied().flatten();
        let second = args.get(1).copied().flatten();
        match self {
            ExtAggState::Json(st) => st.update(args, order_vals)?,
            ExtAggState::Bool {
                n,
                any_true,
                any_false,
                ..
            } => {
                let Some(v) = first else { return Ok(()) };
                match v {
                    Value::Bool(true) => *any_true = true,
                    Value::Bool(false) => *any_false = true,
                    Value::Null => return Ok(()),
                    _ => {
                        return Err(Error::TypeError(format!(
                            "{} requires a boolean argument",
                            "bool_and/bool_or"
                        )))
                    }
                }
                *n += 1;
            }
            ExtAggState::ByKey {
                value,
                key,
                ord: bord,
                want_max,
            } => {
                let (Some(v), Some(k)) = (first, second) else {
                    return Ok(());
                };
                // A NULL key cannot be extremal and is skipped, but
                // a NULL value at the extremal key wins and yields
                // NULL (issue #293, reference-engine-B semantics).
                if k.is_null() {
                    return Ok(());
                }
                let replace = match (value.as_ref(), key.as_ref()) {
                    (Some(_), Some(bk)) => {
                        let key_ord = compare_values(k, bk, dict);
                        let better = if *want_max {
                            key_ord == std::cmp::Ordering::Greater
                        } else {
                            key_ord == std::cmp::Ordering::Less
                        };
                        // Equal keys: the row earliest in the #313
                        // (ts, storage seq) order wins; on
                        // positional paths (no ord) the incumbent
                        // (first encountered) keeps the tie.
                        better
                            || (key_ord == std::cmp::Ordering::Equal
                                && matches!((*bord, ord), (Some(b), Some(n)) if n < b))
                    }
                    _ => true,
                };
                if replace {
                    *value = Some(v.clone());
                    *key = Some(k.clone());
                    *bord = ord;
                }
            }
            ExtAggState::Mode(counts) => {
                let Some(v) = first else { return Ok(()) };
                let Some(key) = ModeKey::of(v) else {
                    return Ok(());
                };
                match counts.get_mut(&key) {
                    Some((n, _)) => *n += 1,
                    None => {
                        charge(96)?;
                        counts.insert(key, (1, v.clone()));
                    }
                }
            }
            ExtAggState::ProductDec(product) => {
                let Some(v) = first else { return Ok(()) };
                if v.is_null() {
                    return Ok(());
                }
                let d = as_decimal(v)?;
                if d.is_special() {
                    return Ok(());
                }
                *product = Some(match product.take() {
                    None => d,
                    Some(p) => p.mul(&d)?,
                });
            }
            ExtAggState::ProductInt(product) => {
                let Some(v) = first else { return Ok(()) };
                if v.is_null() {
                    return Ok(());
                }
                let x = as_i128(v)?;
                *product = Some(product.map_or(x, |p| p.saturating_mul(x)));
            }
            ExtAggState::ProductFloat(product) => {
                let Some(v) = first else { return Ok(()) };
                if v.is_null() {
                    return Ok(());
                }
                let x = as_f64(v)?;
                if x.is_nan() {
                    return Ok(());
                }
                *product = Some(product.map_or(x, |p| p * x));
            }
            ExtAggState::Twap(pairs) => {
                let (Some(ts), Some(px)) = (first, second) else {
                    return Ok(());
                };
                if ts.is_null() || px.is_null() {
                    return Ok(());
                }
                let ns = match ts {
                    Value::Timestamp(ns) | Value::Date(ns) => *ns,
                    Value::Long(ns) => *ns,
                    _ => {
                        return Err(Error::TypeError(
                            "twap requires a timestamp first argument".into(),
                        ))
                    }
                };
                charge(32)?;
                pairs.push((ns, px.clone()));
            }
            ExtAggState::Moments4 {
                n,
                shift,
                s1,
                s2,
                s3,
                s4,
            } => {
                let Some(v) = first else { return Ok(()) };
                if v.is_null() {
                    return Ok(());
                }
                let x = as_f64(v)?;
                if !x.is_finite() {
                    return Ok(());
                }
                if *n == 0 {
                    *shift = x;
                }
                let d = x - *shift;
                let d2 = d * d;
                let d3 = d2 * d;
                *n += 1;
                *s1 += d;
                *s2 += d2;
                *s3 += d3;
                *s4 += d3 * d;
            }
            ExtAggState::Regr {
                n_pair,
                nfx,
                nfy,
                nan_x,
                nan_y,
                sinf_x,
                sinf_y,
                shift_x,
                shift_y,
                sx,
                sy,
                sxx,
                syy,
                sxy,
            } => {
                // PostgreSQL argument order is regr_*(Y, X): the first
                // SQL argument is Y (dependent), the second is X.
                let (Some(yv), Some(xv)) = (first, second) else {
                    return Ok(());
                };
                if yv.is_null() || xv.is_null() {
                    return Ok(());
                }
                let x = as_f64(xv)?;
                let y = as_f64(yv)?;
                // #190: count the pair and track non-finite
                // operands per variable instead of silently
                // dropping the pair; a finite operand still feeds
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
                        if x.is_nan() {
                            *nan_x += 1;
                        } else if x > 0.0 {
                            *sinf_x += 1;
                        } else {
                            *sinf_x -= 1;
                        }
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
                        if y.is_nan() {
                            *nan_y += 1;
                        } else if y > 0.0 {
                            *sinf_y += 1;
                        } else {
                            *sinf_y -= 1;
                        }
                    }
                    *n_pair += 1;
                }
            }
            ExtAggState::Bits { acc, is_and } => {
                let Some(v) = first else { return Ok(()) };
                if v.is_null() {
                    return Ok(());
                }
                let x = as_i128(v)?;
                *acc = Some(match acc.take() {
                    None => x,
                    Some(a) if *is_and => a & x,
                    Some(a) => a | x,
                });
            }
        }
        Ok(())
    }

    pub(crate) fn merge(&mut self, other: ExtAggState, dict: &SymSnapshot) -> Result<()> {
        match (self, other) {
            (ExtAggState::Json(dst), ExtAggState::Json(src)) => dst.merge(src)?,
            (
                ExtAggState::Bool {
                    n,
                    any_true,
                    any_false,
                    ..
                },
                ExtAggState::Bool {
                    n: on,
                    any_true: ot,
                    any_false: of,
                    ..
                },
            ) => {
                *n += on;
                *any_true |= ot;
                *any_false |= of;
            }
            (
                ExtAggState::ByKey {
                    value,
                    key,
                    ord: bord,
                    want_max,
                },
                ExtAggState::ByKey {
                    value: ov,
                    key: ok,
                    ord: oo,
                    ..
                },
            ) => {
                if let (Some(_), Some(bk), Some(v), Some(k)) =
                    (value.as_ref(), key.as_ref(), ov.as_ref(), ok.as_ref())
                {
                    // Strictly better keys replace; equal keys go
                    // to the smaller (ts, storage seq) ord, and on
                    // positional paths to the destination (earlier
                    // in merge/storage order) row (#293).
                    let key_ord = compare_values(k, bk, dict);
                    let better = if *want_max {
                        key_ord == std::cmp::Ordering::Greater
                    } else {
                        key_ord == std::cmp::Ordering::Less
                    };
                    let tie_wins = key_ord == std::cmp::Ordering::Equal
                        && matches!((*bord, oo), (Some(b), Some(n)) if n < b);
                    if better || tie_wins {
                        *value = Some(v.clone());
                        *key = Some(k.clone());
                        *bord = oo;
                    }
                } else if value.is_none() {
                    *value = ov;
                    *key = ok;
                    *bord = oo;
                }
            }
            (ExtAggState::Mode(dst), ExtAggState::Mode(src)) => {
                for (k, (on, ov)) in src {
                    match dst.get_mut(&k) {
                        Some((n, _)) => *n += on,
                        None => {
                            dst.insert(k, (on, ov));
                        }
                    }
                }
            }
            (ExtAggState::ProductDec(dst), ExtAggState::ProductDec(src)) => {
                *dst = match (dst.take(), src) {
                    (None, o) | (o, None) => o,
                    (Some(a), Some(b)) => Some(a.mul(&b)?),
                };
            }
            (ExtAggState::ProductInt(dst), ExtAggState::ProductInt(src)) => {
                *dst = match (dst.take(), src) {
                    (None, o) | (o, None) => o,
                    (Some(a), Some(b)) => Some(a.saturating_mul(b)),
                };
            }
            (ExtAggState::ProductFloat(dst), ExtAggState::ProductFloat(src)) => {
                *dst = match (dst.take(), src) {
                    (None, o) | (o, None) => o,
                    (Some(a), Some(b)) => Some(a * b),
                };
            }
            (ExtAggState::Twap(dst), ExtAggState::Twap(mut src)) => {
                charge((src.len() as u64).saturating_mul(32))?;
                dst.append(&mut src);
            }
            (
                ExtAggState::Moments4 {
                    n,
                    shift,
                    s1,
                    s2,
                    s3,
                    s4,
                },
                ExtAggState::Moments4 {
                    n: on,
                    shift: os,
                    s1: o1,
                    s2: o2,
                    s3: o3,
                    s4: o4,
                },
            ) => {
                if on == 0 {
                    return Ok(());
                }
                if *n == 0 {
                    *n = on;
                    *shift = os;
                    *s1 = o1;
                    *s2 = o2;
                    *s3 = o3;
                    *s4 = o4;
                    return Ok(());
                }
                let d = os - *shift;
                let d2 = d * d;
                let d3 = d2 * d;
                let d4 = d3 * d;
                *s4 += o4 + 4.0 * d * o3 + 6.0 * d2 * o2 + 4.0 * d3 * o1 + on as f64 * d4;
                *s3 += o3 + 3.0 * d * o2 + 3.0 * d2 * o1 + on as f64 * d3;
                *s2 += o2 + 2.0 * d * o1 + on as f64 * d2;
                *s1 += o1 + on as f64 * d;
                *n += on;
            }
            (
                ExtAggState::Regr {
                    n_pair,
                    nfx,
                    nfy,
                    nan_x,
                    nan_y,
                    sinf_x,
                    sinf_y,
                    shift_x,
                    shift_y,
                    sx,
                    sy,
                    sxx,
                    syy,
                    sxy,
                },
                ExtAggState::Regr {
                    n_pair: on_pair,
                    nfx: onfx,
                    nfy: onfy,
                    nan_x: onan_x,
                    nan_y: onan_y,
                    sinf_x: osinf_x,
                    sinf_y: osinf_y,
                    shift_x: osx,
                    shift_y: osy,
                    sx: os,
                    sy: ot,
                    sxx: oss,
                    syy: ott,
                    sxy: ost,
                },
            ) => {
                if on_pair == 0 {
                    return Ok(());
                }
                // Per-variable finite sums, rebased onto this
                // state's shift (adopted wholesale while this
                // state has no finite sample of that variable).
                // Finite counts are derived: `n_pair - nfx`.
                let on_x_fin = on_pair - onfx;
                if on_x_fin > 0 {
                    if *n_pair == *nfx {
                        *shift_x = osx;
                        *sx = os;
                        *sxx = oss;
                    } else {
                        let dx = osx - *shift_x;
                        let bn = on_x_fin as f64;
                        *sxx += oss + 2.0 * dx * os + bn * dx * dx;
                        *sx += os + bn * dx;
                    }
                }
                let on_y_fin = on_pair - onfy;
                if on_y_fin > 0 {
                    if *n_pair == *nfy {
                        *shift_y = osy;
                        *sy = ot;
                        *syy = ott;
                    } else {
                        let dy = osy - *shift_y;
                        let bn = on_y_fin as f64;
                        *syy += ott + 2.0 * dy * ot + bn * dy * dy;
                        *sy += ot + bn * dy;
                    }
                }
                // Cross sum, rebased onto the (possibly
                // just-adopted) shifts above using the other
                // state's per-variable sums. Exact whenever the
                // merged cross sum can be observed (see the
                // Moment merge in financial.rs): any non-finite
                // operand anywhere forces a NaN cross sum at
                // finalise, and with none anywhere the
                // per-variable sums are the both-finite sums.
                {
                    let dx = osx - *shift_x;
                    let dy = osy - *shift_y;
                    let bn = on_pair as f64;
                    *sxy += ost + dx * ot + dy * os + bn * dx * dy;
                }
                *n_pair += on_pair;
                *nfx += onfx;
                *nfy += onfy;
                *nan_x += onan_x;
                *nan_y += onan_y;
                *sinf_x += osinf_x;
                *sinf_y += osinf_y;
            }
            (ExtAggState::Bits { acc, is_and }, ExtAggState::Bits { acc: oa, .. }) => {
                *acc = match (acc.take(), oa) {
                    (None, o) | (o, None) => o,
                    (Some(a), Some(b)) if *is_and => Some(a & b),
                    (Some(a), Some(b)) => Some(a | b),
                };
            }
            _ => {
                return Err(Error::TypeError(
                    "extension aggregate state kind mismatch while merging".into(),
                ))
            }
        }
        Ok(())
    }

    pub(crate) fn finalize(
        &self,
        func: ExtAggFunc,
        def: &AggregateDef,
        dict: &SymSnapshot,
    ) -> Result<Value> {
        match self {
            ExtAggState::Json(st) => st.finalize(dict),
            ExtAggState::Bool {
                n,
                any_true,
                any_false,
                is_and,
            } => {
                if *n == 0 {
                    Ok(Value::Null)
                } else if *is_and {
                    Ok(Value::Bool(!*any_false))
                } else {
                    Ok(Value::Bool(*any_true))
                }
            }
            ExtAggState::ByKey { value, .. } => Ok(value.clone().unwrap_or(Value::Null)),
            ExtAggState::Mode(counts) => {
                let mut best: Option<(&Value, u64)> = None;
                for (cnt, val) in counts.values() {
                    let replace = match best {
                        None => true,
                        Some((bv, bn)) => {
                            *cnt > bn
                                || (*cnt == bn
                                    && compare_values(val, bv, dict) == std::cmp::Ordering::Less)
                        }
                    };
                    if replace {
                        best = Some((val, *cnt));
                    }
                }
                Ok(best.map_or(Value::Null, |(v, _)| v.clone()))
            }
            ExtAggState::ProductDec(p) => Ok(p
                .as_ref()
                .map_or(Value::Null, |d| Value::Numeric(d.clone()))),
            ExtAggState::ProductInt(p) => Ok(match p {
                None => Value::Null,
                Some(v) if matches!(def.ty, SqlType::Numeric(_)) => {
                    Value::Numeric(Decimal::from_i128(*v))
                }
                Some(v) => Value::Long(*v as i64),
            }),
            ExtAggState::ProductFloat(p) => Ok(p.map_or(Value::Null, float_value)),
            ExtAggState::Twap(pairs) => finalize_twap(pairs, def, dict),
            ExtAggState::Moments4 {
                n, s1, s2, s3, s4, ..
            } => {
                if *n == 0 {
                    return Ok(Value::Null);
                }
                let nf = *n as f64;
                let mean = *s1 / nf;
                let m2_raw = *s2 / nf - mean * mean;
                let m2 = if m2_raw.is_finite() {
                    m2_raw.max(0.0)
                } else {
                    m2_raw
                };
                if m2 == 0.0 || !m2.is_finite() {
                    return Ok(Value::Null);
                }
                let m3 = *s3 / nf - 3.0 * mean * (*s2 / nf) + 2.0 * mean * mean * mean;
                let m4 = *s4 / nf - 4.0 * mean * (*s3 / nf) + 6.0 * mean * mean * (*s2 / nf)
                    - 3.0 * mean.powi(4);
                // PostgreSQL, pandas and Excel report the *sample*
                // (bias-corrected) standardized moments, not the population
                // ones. With sample stddev s = sqrt(m2 * n / (n - 1)) and
                // population central moments m2/m3/m4 (moments divided by n):
                //
                //   skew = [n / ((n-1)(n-2))] * Σ((x-mean)/s)^3
                //        = (m3 / m2^1.5) * sqrt(n(n-1)) / (n-2)
                //   kurt = [n(n+1) / ((n-1)(n-2)(n-3))] * Σ((x-mean)/s)^4
                //          - 3(n-1)^2 / ((n-2)(n-3))
                //        = (m4 / m2^2) * (n+1)(n-1) / ((n-2)(n-3))
                //          - 3(n-1)^2 / ((n-2)(n-3))
                //
                // m3/m4 above are per-row moments; multiply by n to get the
                // sums Σ(x-mean)^3 / Σ(x-mean)^4 used by those formulas.
                let s = (m2 * nf / (nf - 1.0)).sqrt();
                let s2 = s * s;
                let s3 = s2 * s;
                let s4 = s2 * s2;
                let value = match func {
                    ExtAggFunc::Skewness if *n >= 3 => {
                        nf / ((nf - 1.0) * (nf - 2.0)) * (nf * m3) / s3
                    }
                    ExtAggFunc::Kurtosis if *n >= 4 => {
                        nf * (nf + 1.0) / ((nf - 1.0) * (nf - 2.0) * (nf - 3.0)) * (nf * m4) / s4
                            - 3.0 * (nf - 1.0) * (nf - 1.0) / ((nf - 2.0) * (nf - 3.0))
                    }
                    _ => return Ok(Value::Null),
                };
                Ok(float_value(value))
            }
            ExtAggState::Regr {
                n_pair,
                nfx,
                nfy,
                nan_x,
                nan_y,
                sinf_x,
                sinf_y,
                shift_x,
                shift_y,
                sx,
                sy,
                sxx,
                syy,
                sxy,
            } => {
                // regr_count counts every both-non-NULL pair,
                // including non-finite ones (#190); it is 0 on an
                // empty group, like count(col).
                if func == ExtAggFunc::RegrCount {
                    return Ok(Value::Long(*n_pair as i64));
                }
                if *n_pair == 0 {
                    return Ok(Value::Null);
                }
                // PostgreSQL float8 finals (#190), mirroring the
                // window kernel: a variable that is non-finite in
                // any pair has a NaN centered sum; the cross sum
                // is NaN when either variable is. Centered sums
                // are invariant to the shift used during
                // accumulation.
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
                // Means over all pairs: NaN poisons, opposite
                // infinities cancel to NaN, a single infinity sign
                // wins (the finite part is the shifted sum over
                // the finite samples of that variable).
                let mean_pg =
                    |n_fin: u64, n_nan: u64, sinf: i64, shift: f64, s: f64, n_nonfin: u64| -> f64 {
                        if n_nan > 0 {
                            f64::NAN
                        } else {
                            let total_inf = n_nonfin as i64 - n_nan as i64;
                            let npos = (total_inf + sinf) / 2;
                            let nneg = (total_inf - sinf) / 2;
                            if npos > 0 && nneg > 0 {
                                f64::NAN
                            } else if npos > 0 {
                                f64::INFINITY
                            } else if nneg > 0 {
                                f64::NEG_INFINITY
                            } else {
                                shift + s / n_fin as f64
                            }
                        }
                    };
                let avgx = mean_pg(*n_pair - *nfx, *nan_x, *sinf_x, *shift_x, *sx, *nfx);
                let avgy = mean_pg(*n_pair - *nfy, *nan_y, *sinf_y, *shift_y, *sy, *nfy);
                Ok(match func {
                    ExtAggFunc::RegrCount => Value::Long(*n_pair as i64),
                    ExtAggFunc::RegrAvgx => float_value(avgx),
                    ExtAggFunc::RegrAvgy => float_value(avgy),
                    ExtAggFunc::RegrSxx => float_value(cxx),
                    ExtAggFunc::RegrSyy => float_value(cyy),
                    ExtAggFunc::RegrSxy => float_value(cxy),
                    ExtAggFunc::RegrSlope | ExtAggFunc::RegrIntercept => {
                        // The Sxx = 0 guard applies to the centered
                        // sum itself (one finite pair is NULL; a NaN
                        // Sxx propagates instead), as in the window
                        // kernel and PostgreSQL.
                        if cxx == 0.0 {
                            Value::Null
                        } else {
                            let slope = cxy / cxx;
                            let value = if func == ExtAggFunc::RegrSlope {
                                slope
                            } else {
                                avgy - slope * avgx
                            };
                            float_value(value)
                        }
                    }
                    ExtAggFunc::RegrR2 => {
                        if cxx == 0.0 {
                            Value::Null
                        } else if cyy == 0.0 {
                            Value::Float(1.0)
                        } else {
                            let r = cxy / (cxx * cyy).sqrt();
                            float_value(
                                (if r.is_finite() { r.clamp(-1.0, 1.0) } else { r }).powi(2),
                            )
                        }
                    }
                    _ => Value::Null,
                })
            }
            ExtAggState::Bits { acc, .. } => Ok(match acc {
                None => Value::Null,
                Some(v) if matches!(def.ty, SqlType::Numeric(_)) => {
                    Value::Numeric(Decimal::from_i128(*v))
                }
                Some(v) => Value::Long(*v as i64),
            }),
        }
    }
}

fn finalize_twap(pairs: &[(i64, Value)], def: &AggregateDef, dict: &SymSnapshot) -> Result<Value> {
    if pairs.is_empty() {
        return Ok(Value::Null);
    }
    let mut sorted: Vec<(i64, &Value)> = pairs.iter().map(|(t, v)| (*t, v)).collect();
    sorted.sort_by_key(|a| a.0);
    let numeric = matches!(def.ty, SqlType::Numeric(_));
    if numeric {
        let mut weighted: Option<Decimal> = None;
        let mut total: i128 = 0;
        for w in sorted.windows(2) {
            let delta = (w[1].0 as i128) - (w[0].0 as i128);
            if delta <= 0 {
                continue;
            }
            let px = as_decimal(w[0].1)?;
            if px.is_special() {
                continue;
            }
            weighted = Some(match weighted.take() {
                None => px.mul(&Decimal::from_i128(delta))?,
                Some(s) => s.add(&px.mul(&Decimal::from_i128(delta))?)?,
            });
            total += delta;
        }
        if total == 0 {
            return Ok(tie_price(&sorted, dict));
        }
        let d = weighted.unwrap_or_else(|| Decimal::zero(0));
        Ok(Value::Numeric(d.div(&Decimal::from_i128(total))?))
    } else {
        let mut weighted = CompensatedSum::default();
        let mut total = CompensatedSum::default();
        for w in sorted.windows(2) {
            let delta = (w[1].0 as f64) - (w[0].0 as f64);
            if delta <= 0.0 {
                continue;
            }
            let px = as_f64(w[0].1)?;
            if px.is_nan() {
                continue;
            }
            weighted.push(px * delta);
            total.push(delta);
        }
        let (weighted, total) = (weighted.total(), total.total());
        if total == 0.0 {
            return Ok(tie_price(&sorted, dict));
        }
        Ok(float_value(weighted / total))
    }
}

/// Price to return when every timestamp is equal (zero total weight):
/// the value at the greatest timestamp, smallest value on a tie, so the
/// result is independent of task order.
fn tie_price(sorted: &[(i64, &Value)], dict: &SymSnapshot) -> Value {
    let Some(max_ts) = sorted.iter().map(|(t, _)| *t).max() else {
        return Value::Null;
    };
    let mut best: Option<&Value> = None;
    for (t, v) in sorted {
        if *t == max_ts
            && best.is_none_or(|b| compare_values(v, b, dict) == std::cmp::Ordering::Less)
        {
            best = Some(v);
        }
    }
    best.map_or(Value::Null, |v| v.clone())
}

fn float_value(f: f64) -> Value {
    // Computed results carry genuine NaN/±Inf (PostgreSQL semantics).
    Value::Float(f)
}

fn as_f64(v: &Value) -> Result<f64> {
    Ok(match v {
        Value::Long(x) => *x as f64,
        Value::Float(x) => *x,
        Value::Numeric(d) => d.to_f64(),
        Value::Timestamp(ns) | Value::Date(ns) => *ns as f64,
        _ => return Err(Error::TypeError("expected a numeric value".into())),
    })
}

fn as_decimal(v: &Value) -> Result<Decimal> {
    Ok(match v {
        Value::Long(x) => Decimal::from_i64(*x),
        Value::Float(x) => Decimal::from_f64(*x),
        Value::Numeric(d) => d.clone(),
        _ => return Err(Error::TypeError("expected a numeric value".into())),
    })
}

fn as_i128(v: &Value) -> Result<i128> {
    Ok(match v {
        Value::Long(x) => i128::from(*x),
        Value::Numeric(d) => {
            let f = d.to_f64();
            if !f.is_finite() {
                return Err(Error::TypeError(
                    "integer aggregate got a non-integer value".into(),
                ));
            }
            f.trunc() as i128
        }
        Value::Float(x) => x.trunc() as i128,
        _ => return Err(Error::TypeError("expected an integer value".into())),
    })
}
