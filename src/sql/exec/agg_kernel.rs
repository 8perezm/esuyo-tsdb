use super::*;

/// Row filter for the typed aggregate kernels: either unfiltered,
/// a materialized tri-state mask, or a fused single-comparison
/// predicate evaluated inline in the kernel loop.
pub(super) enum MaskPred<'a> {
    All,
    Tri(Vec<i8>),
    Pred(FusedPred<'a>),
    /// Tombstone-only filter (no `WHERE`): consult the chunk's bitmap
    /// directly instead of materialising a per-row tri mask. The typed
    /// slice kernels then pay one cache-resident bit test per row (§3.5)
    /// and keep their unfiltered column shape, so a full scan over a
    /// tombstoned partition stays near baseline. Holds an owned `Arc`
    /// (one refcount bump per 64Ki-row chunk) so the mask never borrows
    /// past the chunk view's anonymous lifetime.
    Deleted(std::sync::Arc<crate::partition::DeletedState>, usize),
    /// Fused single-comparison predicate ANDed with the chunk's
    /// tombstone bitmap (design §19): a filtered scan over a
    /// tombstoned chunk keeps the fused kernel shape — no per-row
    /// tri-state materialisation — and the slice kernels apply the
    /// bitmap a 64-row word at a time (whole words with no
    /// tombstones run the unmodified fused loop, whole words of
    /// tombstones are skipped). `base` is the chunk's physical
    /// `base_row`.
    PredDeleted(
        FusedPred<'a>,
        std::sync::Arc<crate::partition::DeletedState>,
        usize,
    ),
}

impl MaskPred<'_> {
    #[inline]
    pub(super) fn test(&self, i: usize) -> bool {
        match self {
            MaskPred::All => true,
            MaskPred::Tri(m) => m.get(i).copied().unwrap_or(0) == 1,
            MaskPred::Pred(p) => p.test(i),
            MaskPred::Deleted(state, base) => !state.is_deleted(base + i),
            MaskPred::PredDeleted(p, state, base) => p.test(i) && !state.is_deleted(base + i),
        }
    }

    #[inline]
    pub(super) fn is_all(&self) -> bool {
        matches!(self, MaskPred::All)
    }

    /// The tombstone state + chunk base when this mask carries a
    /// bitmap (`Deleted` / `PredDeleted`), else `None`.
    fn deleted_state_base(&self) -> Option<(&crate::partition::DeletedState, usize)> {
        match self {
            MaskPred::Deleted(state, base) => Some((state, *base)),
            MaskPred::PredDeleted(_, state, base) => Some((state, *base)),
            _ => None,
        }
    }

    /// Tombstone bits for the 64-row block starting at local row
    /// `i` (`i` a multiple of 64 in the word-at-a-time kernels),
    /// masked to `block_len` rows. Zero for masks without a bitmap.
    #[inline]
    pub(super) fn deleted_word_at(&self, i: usize, block_len: usize) -> u64 {
        match self.deleted_state_base() {
            Some((state, base)) => state.deleted_word(base + i) & deleted_block_mask(block_len),
            None => 0,
        }
    }
}

pub(crate) fn push_typed(col: &mut ColumnData, def: &ColumnDef, v: &RawScalar<'_>) -> Result<()> {
    match (def.ty, col) {
        (ColumnType::Bool, ColumnData::Bool(out)) => match v {
            RawScalar::Null => out.push(crate::types::BOOL_NULL),
            RawScalar::Bool(b) => out.push(crate::types::bool_to_stored(Some(*b))),
            RawScalar::Long(n) => out.push(crate::types::bool_to_stored(Some(*n != 0))),
            RawScalar::Text(_) | RawScalar::OwnedText(_) => {
                let t = v.as_str().unwrap_or_default();
                match parse_bool_text(t) {
                    Some(b) => out.push(crate::types::bool_to_stored(Some(b))),
                    None => {
                        return Err(Error::TypeError(format!(
                            "invalid boolean literal: {:?}",
                            t.trim().to_ascii_lowercase()
                        )))
                    }
                }
            }
            other => {
                return Err(Error::TypeError(format!(
                    "cannot insert {} into BOOLEAN column {:?}",
                    other.kind(),
                    def.name
                )))
            }
        },
        // Integer targets (Short/Int/Long) share one shape. The
        // `checked_*` calls enforce design §5.1 on this write path:
        // a genuine minimum value (or anything out of range) is
        // `22003`, never a silent NULL; only `RawScalar::Null`
        // writes the sentinel.
        (ColumnType::Short, ColumnData::Short(out)) => match v {
            RawScalar::Null => out.push(SHORT_NULL),
            RawScalar::Long(n) => out.push(checked_short(*n)?),
            RawScalar::Float(f) => out.push(checked_short(float_to_i64_round(*f)?)?),
            RawScalar::Numeric(d) => out.push(checked_short(decimal_to_i64_round(d)?)?),
            RawScalar::Text(_) | RawScalar::OwnedText(_) => {
                let t = v.as_str().unwrap_or_default().trim();
                match t.parse::<i64>() {
                    Ok(n) => out.push(checked_short(n)?),
                    Err(_) => {
                        return Err(Error::TypeError(format!("invalid smallint literal: {t:?}")))
                    }
                }
            }
            other => {
                return Err(Error::TypeError(format!(
                    "cannot insert {} into SMALLINT column {:?}",
                    other.kind(),
                    def.name
                )))
            }
        },
        (ColumnType::Int, ColumnData::Int(out)) => match v {
            RawScalar::Null => out.push(INT_NULL),
            RawScalar::Long(n) => out.push(checked_int(*n)?),
            RawScalar::Float(f) => out.push(checked_int(float_to_i64_round(*f)?)?),
            RawScalar::Numeric(d) => out.push(checked_int(decimal_to_i64_round(d)?)?),
            RawScalar::Text(_) | RawScalar::OwnedText(_) => {
                let t = v.as_str().unwrap_or_default().trim();
                match t.parse::<i64>() {
                    Ok(n) => out.push(checked_int(n)?),
                    Err(_) => {
                        return Err(Error::TypeError(format!("invalid integer literal: {t:?}")))
                    }
                }
            }
            other => {
                return Err(Error::TypeError(format!(
                    "cannot insert {} into INTEGER column {:?}",
                    other.kind(),
                    def.name
                )))
            }
        },
        (ColumnType::Long, ColumnData::Long(out)) => match v {
            RawScalar::Null => out.push(LONG_NULL),
            RawScalar::Long(n) => out.push(checked_long(*n)?),
            RawScalar::Float(f) => out.push(checked_long(float_to_i64_round(*f)?)?),
            RawScalar::Numeric(d) => out.push(checked_long(decimal_to_i64_round(d)?)?),
            RawScalar::Text(_) | RawScalar::OwnedText(_) => {
                let t = v.as_str().unwrap_or_default().trim();
                match t.parse::<i64>() {
                    Ok(n) => out.push(checked_long(n)?),
                    Err(_) => return Err(Error::TypeError(format!("invalid long literal: {t:?}"))),
                }
            }
            other => {
                return Err(Error::TypeError(format!(
                    "cannot insert {} into LONG column {:?}",
                    other.kind(),
                    def.name
                )))
            }
        },
        (ColumnType::Real, ColumnData::Real(out)) => match v {
            RawScalar::Null => out.push(REAL_NULL),
            RawScalar::Float(f) => out.push(if f.is_nan() { REAL_NULL } else { *f as f32 }),
            RawScalar::Long(n) => out.push(*n as f32),
            RawScalar::Numeric(d) => {
                let f = d.to_f64() as f32;
                out.push(if f.is_nan() { REAL_NULL } else { f })
            }
            RawScalar::Text(_) | RawScalar::OwnedText(_) => {
                let t = v.as_str().unwrap_or_default().trim();
                match t.parse::<f32>() {
                    Ok(f) => out.push(if f.is_nan() { REAL_NULL } else { f }),
                    Err(_) => return Err(Error::TypeError(format!("invalid real literal: {t:?}"))),
                }
            }
            other => {
                return Err(Error::TypeError(format!(
                    "cannot insert {} into REAL column {:?}",
                    other.kind(),
                    def.name
                )))
            }
        },
        (ColumnType::Float, ColumnData::Float(out)) => match v {
            RawScalar::Null => out.push(FLOAT_NULL),
            RawScalar::Float(f) => out.push(*f),
            RawScalar::Long(n) => out.push(*n as f64),
            RawScalar::Numeric(d) => out.push(d.to_f64()),
            RawScalar::Text(_) | RawScalar::OwnedText(_) => {
                let t = v.as_str().unwrap_or_default().trim();
                match t.parse::<f64>() {
                    Ok(f) => out.push(f),
                    Err(_) => {
                        return Err(Error::TypeError(format!("invalid double literal: {t:?}")))
                    }
                }
            }
            other => {
                return Err(Error::TypeError(format!(
                    "cannot insert {} into DOUBLE column {:?}",
                    other.kind(),
                    def.name
                )))
            }
        },
        (ColumnType::Symbol, ColumnData::SymbolStr(out)) => match v {
            RawScalar::Null => out.push(None),
            RawScalar::Text(t) => out.push(Some((*t).to_string())),
            RawScalar::OwnedText(s) => out.push(Some(s.clone())),
            _ => out.push(Some(v.to_text_string())),
        },
        (ColumnType::Timestamp, ColumnData::Timestamp(out)) => match v {
            RawScalar::Null => out.push(TIMESTAMP_NULL),
            // the tagged source kind drives the session-zone
            // assignment cast, centrally, for every ingest path.
            // the funnel-identity (source, target) pairs push
            // the ns directly, as pristine main did — the funnel
            // returns `ns` unchanged for exactly these pairs
            // (TimestampTz->timestamptz, Timestamp/Date->plain
            // timestamp; the NULL sentinel rides along as the ns
            // value itself). Converting pairs keep the funnel.
            RawScalar::Timestamp(ns)
                if !def.is_timestamptz() && !def.is_date() && !def.is_time() =>
            {
                out.push(*ns)
            }
            RawScalar::Timestamp(ns) => out.push(convert_temporal_ns(SqlType::Timestamp, *ns, def)),
            RawScalar::TimestampTz(ns) if def.is_timestamptz() => out.push(*ns),
            RawScalar::TimestampTz(ns) => {
                out.push(convert_temporal_ns(SqlType::TimestampTz, *ns, def))
            }
            RawScalar::Date(ns) if !def.is_timestamptz() && !def.is_date() && !def.is_time() => {
                out.push(*ns)
            }
            RawScalar::Date(ns) => out.push(convert_temporal_ns(SqlType::Date, *ns, def)),
            RawScalar::Text(_) | RawScalar::OwnedText(_) => {
                // Typmod-marked TIME/TIMESTAMPTZ columns parse their
                // text form (session zone for offset-less tstz);
                // plain TIMESTAMP (and DATE) keep timestamp parsing.
                let text = v.as_str().unwrap_or_default();
                let ns = if def.is_time() {
                    parse_time_ns(text)?
                } else if def.is_timestamptz() {
                    parse_timestamptz_ns(text, super::super::tz::current_zone())?
                } else {
                    parse_timestamp_ns(text)?
                };
                out.push(ns)
            }
            other => {
                return Err(Error::TypeError(format!(
                    "cannot insert {} into TIMESTAMP column {:?}",
                    other.kind(),
                    def.name
                )))
            }
        },
        // Fixed-tier numeric targets (§5.3): the typmod round+check
        // happens in `to_fixed_coeff`; specials overflow here (the
        // fixed tiers have no special encoding until the variable
        // tier, documented deviation).
        (ColumnType::Numeric, ColumnData::Numeric8(out)) => push_numeric8(out, def, v)?,
        (ColumnType::Numeric, ColumnData::Numeric16(out)) => push_numeric16(out, def, v)?,
        // Variable tier (p > 38 / unconstrained): keep the exact value.
        // A constrained column applies its typmod (round to scale,
        // check |coeff| < 10^p) and rejects specials like PG; an
        // unconstrained column stores NaN/±Infinity as-is.
        (ColumnType::Numeric, ColumnData::NumericVar(out)) => match raw_to_decimal(v)? {
            None => out.push(None),
            Some(d) => {
                if let Some(p) = def.precision() {
                    if d.is_special() {
                        return Err(Error::Overflow("numeric field overflow".into()));
                    }
                    out.push(Some(d.apply_precision_scale(Some(p), def.scale())?));
                } else {
                    out.push(Some(d));
                }
            }
        },
        (ColumnType::Uuid, ColumnData::Uuid(out)) => match v {
            RawScalar::Null => out.push(UUID_NULL),
            RawScalar::Uuid(u) => out.push(u.checked()?),
            RawScalar::Text(_) | RawScalar::OwnedText(_) => {
                let t = v.as_str().unwrap_or_default().trim();
                out.push(crate::uuid::Uuid::parse(t)?.checked()?);
            }
            other => {
                return Err(Error::TypeError(format!(
                    "cannot insert {} into UUID column {:?}",
                    other.kind(),
                    def.name
                )))
            }
        },
        _ => {
            return Err(Error::TypeError(format!(
                "internal: column {:?} type mismatch in typed ingest",
                def.name
            )))
        }
    }
    Ok(())
}

pub(super) fn apply_distinct(entries: Vec<Entry>) -> Vec<Entry> {
    let mut seen: HashSet<Vec<KeyVal>> = HashSet::new();
    let mut out = Vec::with_capacity(entries.len());
    for entry in entries {
        let key: Vec<KeyVal> = entry.values.iter().map(KeyVal::of).collect();
        if seen.insert(key) {
            out.push(entry);
        }
    }
    out
}

#[derive(Clone)]
pub(super) enum AggKind {
    Count(u64),
    SumLong(i128, u64),
    /// Compensated float sum + count (generic and fast paths).
    SumFloat(CompensatedSum, u64),
    /// Exact decimal sum for numeric arguments (generic path;
    /// `agg_mode` routes numeric-arg aggregates here).
    SumDecimal(Decimal, u64),
    AvgLong(i128, u64),
    /// Compensated float sum + count (generic and fast paths).
    AvgFloat(CompensatedSum, u64),
    /// Exact decimal sum+count for numeric-argument averages.
    AvgDecimal(Decimal, u64),
    MinMax(Option<Value>, bool),
    First(Option<FlVal>),
    Last(Option<FlVal>),
    /// Welford running state `(n, mean, M2)` for stddev/variance;
    /// `sample` selects the n-1 denominator.
    Welford {
        /// Non-NULL count.
        n: u64,
        /// Running mean.
        mean: f64,
        /// Sum of squared deviations from the mean (Welford M2).
        m2: f64,
        /// Running sum of inputs; `mean` is maintained as
        /// `sum_x / n` (PostgreSQL's transition form), and a sum
        /// overflow is PostgreSQL's 22003.
        sum_x: f64,
        /// Any non-finite input seen (result is NaN, PostgreSQL).
        nonfinite: bool,
        /// Finite inputs overflowed the recurrence (result 22003).
        overflow: bool,
        /// `true` = sample (n-1), `false` = population (n).
        sample: bool,
        /// `true` = stddev (sqrt), `false` = variance.
        sqrt: bool,
    },
    /// Collected deduplicated non-NULL values for `DISTINCT`
    /// `Sum`/`Avg`/stddev/variance (generic path only). Per-chunk
    /// partial sums cannot be merged across chunks — the same value
    /// appearing in two chunks would be summed twice — so the fold
    /// into the plain accumulator is deferred to finalize.
    DistinctValues(Vec<Value>),
    /// Collected non-NULL values for `median` (generic path only).
    Median(Vec<Value>),
    /// Collected values (NULLs included) for `array_agg` (generic path).
    /// Each value carries its inline-ORDER BY keys (empty when unordered).
    List(Vec<(Value, Vec<Value>)>),
    /// Collected non-NULL values + literal delimiter for `string_agg`,
    /// with inline-ORDER BY keys per value.
    StrList(Vec<(Value, Vec<Value>)>, Option<String>),
    /// Ordered-set / weighted aggregates (see `sql::financial`).
    Financial(FinAggState),
    /// Extension aggregates (see `sql::ext_agg`).
    Ext(ExtAggState),
}

#[derive(Clone)]
pub(super) struct AggState {
    pub(super) kind: AggKind,
    /// Distinct-value set, when the aggregate is `DISTINCT`.
    pub(super) seen: Option<HashSet<KeyVal>>,
}

pub(super) fn fresh_agg_state(def: &AggregateDef) -> AggState {
    // DISTINCT sum/avg/stddev/variance collect their deduplicated
    // values instead of accumulating: per-chunk partial sums cannot
    // be merged across chunks (a value present in two chunks would
    // be summed twice), so `merge_agg` union-dedups the collections
    // and `finalize_agg` folds them through the plain accumulator.
    // (`COUNT(DISTINCT)` merges via the seen-set size and min/max
    // are idempotent across chunks, so they keep their plain kinds.)
    let kind = if def.distinct
        && matches!(
            def.func,
            AggFunc::Sum
                | AggFunc::Avg
                | AggFunc::StddevSamp
                | AggFunc::StddevPop
                | AggFunc::VarSamp
                | AggFunc::VarPop
        ) {
        AggKind::DistinctValues(Vec::new())
    } else {
        plain_accum_kind(def)
    };
    AggState {
        kind,
        seen: if def.distinct {
            Some(HashSet::new())
        } else {
            None
        },
    }
}

/// The constrained-typmod scale of a numeric aggregate argument when
/// it is eligible for the typed kernels (fixed tiers, p=1..=38).
pub(super) fn numeric_agg_scale(def: &AggregateDef) -> Option<i32> {
    let SqlType::Numeric(typmod) = def.arg.as_ref()?.ty() else {
        return None;
    };
    let p = numeric_precision(typmod)?;
    (1..=38)
        .contains(&p)
        .then(|| i32::from(numeric_scale(typmod)))
}

/// Whether a numeric-argument aggregate may use the typed kernels:
/// plain column argument with a fixed-tier typmod for
/// Sum/Avg/Min/Max (Count/First/Last handle any width, including
/// the variable tier and derived columns, through their generic
/// null-checked kernels). Stddev/variance over numeric stay on the
/// generic path, as do unconstrained/expression arguments.
pub(super) fn numeric_typed_ok(def: &AggregateDef) -> bool {
    match def.arg.as_ref().map(|a| a.ty()) {
        // The typed/fused kernels read fixed-width views into `RunView`.
        // A UUID column has no `RunView` variant: the direct SAMPLE BY
        // kernel would map it to `RunView::None`, which counts all rows
        // (including all-zero NULLs) and reports MIN/MAX as NULL. Route
        // UUID aggregates to the generic Value path, which sees the real
        // values through `ScalarRef::Uuid` / `KeyVal::Uuid`.
        Some(SqlType::Uuid) => false,
        // INTERVAL has no typed-slice accumulator (fresh_acc would
        // default to MinMaxI and silently drop interval values, e.g.
        // `max(ts - ts)` after TIMESTAMP-TIMESTAMP became interval):
        // route to the generic Value path like UUID above.
        Some(SqlType::Interval) => false,
        Some(SqlType::Numeric(_)) => match def.func {
            // Sum over a plain numeric column may run typed even
            // without a fixed-tier typmod: the `SumNum` accumulator
            // locks its scale from the first value and promotes to
            // exact `Decimal` adds on any scale/cell surprise,
            // reproducing the generic `SumDecimal` arithmetic
            // (see `num_sum_push_dec`). Avg/Min/Max keep requiring
            // the typmod scale.
            AggFunc::Sum => matches!(def.arg, Some(Expr::Column { .. })),
            AggFunc::Avg | AggFunc::Min | AggFunc::Max => {
                matches!(def.arg, Some(Expr::Column { .. })) && numeric_agg_scale(def).is_some()
            }
            AggFunc::Count | AggFunc::First | AggFunc::Last => true,
            _ => false,
        },
        _ => true,
    }
}

/// `agg_mode` eligibility that also admits supported arithmetic expression
/// arguments (the streaming kernels in `agg_expr`). Numeric expression
/// arguments are the only shape `numeric_typed_ok` rejects here; float /
/// real / integer expressions were already eligible.
fn numeric_typed_ok_or_expr(def: &AggregateDef) -> bool {
    if numeric_typed_ok(def) {
        return true;
    }
    !def.distinct
        && matches!(
            def.func,
            AggFunc::Sum | AggFunc::Avg | AggFunc::Min | AggFunc::Max | AggFunc::Count
        )
        && def.arg.as_ref().is_some_and(agg_expr::shape_ok)
        // Unconstrained numeric expressions have no packed accumulator
        // scale; they stay on the exact generic path.
        && (def.func == AggFunc::Count
            || !matches!(def.arg.as_ref().map(|a| a.ty()), Some(SqlType::Numeric(_)))
            || numeric_agg_scale(def).is_some()
            // `int_col * <decimal literal>`: the result typmod is
            // unconstrained (the literal has no precision), but the
            // product is an exact i128 coefficient at the literal's
            // scale, which the typed kernels consume directly.
            || def
                .arg
                .as_ref()
                .is_some_and(agg_expr::int_dec_const_shape))
}

/// Whether a weighted aggregate (`wavg`/`vwap`/`weighted_sum`) can run
/// on the typed columnar kernels. Both operands must be plain columns
/// of the kind implied by the aggregate's result type: non-NUMERIC
/// (float/real/integer) for the f64 kernel, fixed-tier NUMERIC for the
/// exact-decimal kernel. Everything else stays on the generic
/// collecting path.
fn weighted_typed_ok(def: &AggregateDef) -> bool {
    if !def.func.is_weighted() {
        return false;
    }
    let numeric = matches!(def.ty, SqlType::Numeric(_));
    let column_kind = |e: Option<&Expr>| match e {
        Some(Expr::Column { .. }) => {
            matches!(e.map(Expr::ty), Some(SqlType::Numeric(_))) == numeric
        }
        _ => false,
    };
    if !column_kind(def.arg.as_ref()) || !column_kind(def.extra_args.first()) {
        return false;
    }
    if numeric {
        return [def.arg.as_ref(), def.extra_args.first()]
            .into_iter()
            .flatten()
            .all(|e| match e.ty() {
                SqlType::Numeric(tm) => {
                    numeric_precision(tm).is_some_and(|p| (1..=38).contains(&p))
                }
                _ => false,
            });
    }
    true
}

/// Dispatch count/first/last to the plain kernel when the
/// aggregate carries no FILTER flag operand, and to its FILTERed
/// twin otherwise. The unfiltered call instantiates exactly
/// main's `kern_count_first_last` — no flag predicate enters its
/// hot loop (#626).
macro_rules! kern_fl {
    (
        $is_null:expr, $extra:expr, $func:expr, $flag_ok:expr, $accs:expr, $di:expr,
        $stride:expr, $gids:expr, $mask:expr, $len:expr, $fl_ts:expr
    ) => {
        if $extra.is_none() {
            kern_count_first_last(
                $func, $is_null, $accs, $di, $stride, $gids, $mask, $len, $fl_ts,
            )
        } else {
            kern_count_first_last_filtered(
                $func, $is_null, $flag_ok, $accs, $di, $stride, $gids, $mask, $len, $fl_ts,
            )
        }
    };
}

pub(super) fn apply_kernel(
    def: &AggregateDef,
    arg: Option<&ArgCol<'_>>,
    extra: Option<&ArgCol<'_>>,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
    dict: &SymSnapshot,
    fl_ts: Option<&[i64]>,
) -> Result<()> {
    match def.func {
        AggFunc::WAvg | AggFunc::VWap | AggFunc::WeightedSum => match (arg, extra) {
            (Some(a), Some(b)) if matches!(def.ty, SqlType::Numeric(_)) => kern_wnum(
                |i| match (wnum_dec(a, i), wnum_dec(b, i)) {
                    (Some(Ok(w)), Some(Ok(v))) => Some(Ok((w, v))),
                    (Some(Err(e)), _) | (_, Some(Err(e))) => Some(Err(e)),
                    _ => None,
                },
                accs,
                di,
                stride,
                gids,
                mask,
                len,
            ),
            (Some(a), Some(b)) => kern_wfloat(a, b, accs, di, stride, gids, mask, len),
            // Typed routing (`weighted_typed_ok` in `agg_mode`) admits a
            // weighted aggregate only when both operands are plain
            // columns, and `run_agg_chunk_typed` evaluates both for
            // every chunk, so a missing operand here can only occur on
            // a chunk with no kept rows (e.g. an empty partition a
            // concurrent COPY has just published, or a chunk a filter
            // rejects wholesale).  Nothing accumulates from such a
            // chunk: succeed instead of surfacing an internal error to
            // a reader.  A missing operand with kept rows would be a
            // planner-shape bug; report it as an ordinary type error,
            // never as an internal one.
            _ if (0..len).all(|i| !kept(mask, i)) => Ok(()),
            _ => Err(Error::TypeError(
                "weighted aggregate requires two arguments".into(),
            )),
        },
        AggFunc::Count if def.star => kern_count_star(accs, di, stride, gids, mask, len),
        AggFunc::Count | AggFunc::First | AggFunc::Last => {
            // FILTER flag operand (first/last carry `FILTER (WHERE
            // p)` as a trailing boolean): a row whose flag is not
            // TRUE never competes, unlike a genuine NULL value
            // (#293/#598). No flag operand means every row competes.
            // A constant-NULL flag arrives as `ArgCol::I` (arg_col
            // tries i64_col before bool_col, and i64_col claims
            // `Vector::Const(Value::Null)`); like every other
            // non-boolean flag shape it never reads TRUE (#621).
            let flag_ok = |i: usize| -> bool {
                match extra {
                    None => true,
                    Some(ArgCol::B(c)) => matches!(c.get(i), Some(true)),
                    Some(ArgCol::Any(v)) => matches!(v.get_value(i, dict), Value::Bool(true)),
                    Some(_) => false,
                }
            };
            match arg {
                Some(ArgCol::I(c)) => kern_fl!(
                    |i| c.get(i).is_none(),
                    extra,
                    def.func,
                    flag_ok,
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                    fl_ts
                ),
                Some(ArgCol::F(c)) => kern_fl!(
                    |i| c.get(i).is_none(),
                    extra,
                    def.func,
                    flag_ok,
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                    fl_ts
                ),
                Some(ArgCol::B(c)) => kern_fl!(
                    |i| c.get(i).is_none(),
                    extra,
                    def.func,
                    flag_ok,
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                    fl_ts
                ),
                Some(ArgCol::Sym(s)) => kern_fl!(
                    |i| s.get(i).is_none_or(|&x| x == SYMBOL_NULL),
                    extra,
                    def.func,
                    flag_ok,
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                    fl_ts
                ),
                Some(ArgCol::Text(s)) => kern_fl!(
                    |i| s.get(i).is_none_or(|o| o.is_none()),
                    extra,
                    def.func,
                    flag_ok,
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                    fl_ts
                ),
                Some(ArgCol::Num8(s, _)) => {
                    kern_fl!(
                        |i| s.get(i).is_none_or(|&x| x == NUMERIC8_NULL),
                        extra,
                        def.func,
                        flag_ok,
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                        fl_ts
                    )
                }
                Some(ArgCol::Num16(s, _)) => {
                    kern_fl!(
                        |i| s.get(i).is_none_or(|&x| x == NUMERIC16_NULL),
                        extra,
                        def.func,
                        flag_ok,
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                        fl_ts
                    )
                }
                Some(ArgCol::NumDec(s)) => kern_fl!(
                    |i| s.get(i).is_none_or(|o| o.is_none()),
                    extra,
                    def.func,
                    flag_ok,
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                    fl_ts
                ),
                Some(ArgCol::Any(v)) => kern_fl!(
                    |i| v.get_scalar(i, dict).is_null(),
                    extra,
                    def.func,
                    flag_ok,
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                    fl_ts
                ),
                None => Err(internal_err("aggregate argument missing")),
            }
        }
        AggFunc::Sum | AggFunc::Avg => {
            let is_avg = def.func == AggFunc::Avg;
            if matches!(accs.get(di), Some(Acc::SumNum(..) | Acc::AvgNum(..))) {
                return match arg {
                    Some(ArgCol::Num8(s, scale)) => {
                        kern_sum_num8_slice(s, *scale, accs, di, stride, gids, mask, len)
                    }
                    Some(ArgCol::Num16(s, scale)) => {
                        kern_sum_num16_slice(s, *scale, accs, di, stride, gids, mask, len)
                    }
                    Some(ArgCol::NumDec(s)) => kern_sum_num_cand(
                        |i| {
                            s.get(i)
                                .and_then(|o| o.as_ref())
                                .map(|d| Ok(NumCand::Dec(d.clone())))
                        },
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    ),
                    Some(ArgCol::Any(v)) => kern_sum_num_cand(
                        |i| match v.get_scalar(i, dict) {
                            ScalarRef::Numeric8(c, s) => Some(Ok(NumCand::Coeff(i128::from(c), s))),
                            ScalarRef::Numeric16(c, s) => Some(Ok(NumCand::Coeff(c, s))),
                            ScalarRef::Decimal(d) => Some(Ok(NumCand::Dec(d.clone()))),
                            ScalarRef::Long(x) => Some(Ok(NumCand::Dec(Decimal::from_i64(x)))),
                            ScalarRef::Float(f) => Some(Ok(NumCand::Dec(Decimal::from_f64(f)))),
                            ScalarRef::Null => None,
                            _ => Some(Err(Error::TypeError("expected a numeric value".into()))),
                        },
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    ),
                    Some(ArgCol::I(c)) => kern_sum_num_cand(
                        |i| c.get(i).map(|v| Ok(NumCand::Dec(Decimal::from_i64(v)))),
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    ),
                    Some(ArgCol::F(c)) => kern_sum_num_cand(
                        |i| c.get(i).map(|v| Ok(NumCand::Dec(Decimal::from_f64(v)))),
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    ),
                    _ => Err(internal_err("numeric aggregate argument has no typed view")),
                };
            }
            let float_acc = matches!(accs.get(di), Some(Acc::SumFloat(..) | Acc::AvgFloat(..)));
            if float_acc {
                if let Some(ArgCol::F(F64Col::Slice(s))) = arg {
                    return kern_sum_float_slice(s, accs, di, stride, gids, mask, len);
                }
                if let Some(ArgCol::F(F64Col::Opt(s))) = arg {
                    return kern_sum_float_opt(s, accs, di, stride, gids, mask, len);
                }
                match arg {
                    Some(ArgCol::I(c)) => kern_sum_float(
                        |i| c.get(i).map(|v| Ok(v as f64)),
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    ),
                    Some(ArgCol::F(c)) => {
                        kern_sum_float(|i| c.get(i).map(Ok), accs, di, stride, gids, mask, len)
                    }
                    Some(ArgCol::Any(v)) => kern_sum_float(
                        |i| match v.get_scalar(i, dict) {
                            ScalarRef::Long(x) => Some(Ok(x as f64)),
                            ScalarRef::Float(f) => Some(Ok(f)),
                            ScalarRef::Null => None,
                            _ => Some(Err(Error::TypeError("expected a numeric value".into()))),
                        },
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    ),
                    _ => Err(internal_err("numeric aggregate argument has no typed view")),
                }
            } else {
                if let Some(ArgCol::I(I64Col::Slice(s))) = arg {
                    return kern_sum_long_slice(s, is_avg, accs, di, stride, gids, mask, len);
                }
                if let Some(ArgCol::I(I64Col::Short(s))) = arg {
                    return kern_sum_narrow_slice(
                        s, SHORT_NULL, is_avg, accs, di, stride, gids, mask, len,
                    );
                }
                if let Some(ArgCol::I(I64Col::Int(s))) = arg {
                    return kern_sum_narrow_slice(
                        s, INT_NULL, is_avg, accs, di, stride, gids, mask, len,
                    );
                }
                match arg {
                    Some(ArgCol::I(c)) => kern_sum_long(
                        |i| c.get(i).map(|v| Ok(i128::from(v))),
                        is_avg,
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    ),
                    Some(ArgCol::F(c)) => kern_sum_long(
                        |i| c.get(i).map(float_value_to_i128),
                        is_avg,
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    ),
                    Some(ArgCol::Any(v)) => kern_sum_long(
                        |i| match v.get_scalar(i, dict) {
                            ScalarRef::Long(x) | ScalarRef::Timestamp(x) => Some(Ok(i128::from(x))),
                            ScalarRef::Float(f) => Some(float_value_to_i128(f)),
                            ScalarRef::Null => None,
                            _ => Some(Err(Error::TypeError("sum requires numeric values".into()))),
                        },
                        is_avg,
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    ),
                    _ => Err(internal_err("numeric aggregate argument has no typed view")),
                }
            }
        }
        AggFunc::StddevSamp | AggFunc::StddevPop | AggFunc::VarSamp | AggFunc::VarPop => {
            match arg {
                Some(ArgCol::I(c)) => kern_welford(
                    |i| c.get(i).map(|v| v as f64),
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                Some(ArgCol::F(c)) => kern_welford(|i| c.get(i), accs, di, stride, gids, mask, len),
                Some(ArgCol::Any(v)) => kern_welford(
                    |i| match v.get_scalar(i, dict) {
                        ScalarRef::Long(x) => Some(x as f64),
                        ScalarRef::Float(f) => Some(f),
                        ScalarRef::Null => None,
                        _ => None,
                    },
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                _ => Err(internal_err("stddev/variance argument has no typed view")),
            }
        }
        // Median is routed to the generic path by `agg_mode`; reaching
        // here would require collecting values per group.
        AggFunc::Median => Err(internal_err("median reached the typed kernel")),
        AggFunc::ArrayAgg => Err(internal_err("array_agg reached the typed kernel")),
        AggFunc::StringAgg => Err(internal_err("string_agg reached the typed kernel")),
        AggFunc::Min | AggFunc::Max if matches!(accs.get(di), Some(Acc::MinMaxNum { .. })) => {
            match arg {
                Some(ArgCol::Num8(s, scale)) => {
                    kern_minmax_num8_slice(s, *scale, accs, di, stride, gids, mask, len)
                }
                Some(ArgCol::Num16(s, scale)) => {
                    kern_minmax_num16_slice(s, *scale, accs, di, stride, gids, mask, len)
                }
                Some(ArgCol::NumDec(s)) => kern_minmax_num_cand(
                    |i| {
                        s.get(i)
                            .and_then(|o| o.as_ref())
                            .map(|d| NumCand::Dec(d.clone()))
                    },
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                Some(ArgCol::Any(v)) => kern_minmax_num_cand(
                    |i| match v.get_scalar(i, dict) {
                        ScalarRef::Numeric8(c, s) => Some(NumCand::Coeff(i128::from(c), s)),
                        ScalarRef::Numeric16(c, s) => Some(NumCand::Coeff(c, s)),
                        ScalarRef::Decimal(d) => Some(NumCand::Dec(d.clone())),
                        ScalarRef::Long(x) => Some(NumCand::Dec(Decimal::from_i64(x))),
                        ScalarRef::Float(f) => Some(NumCand::Dec(Decimal::from_f64(f))),
                        _ => None,
                    },
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                Some(ArgCol::I(c)) => kern_minmax_num_cand(
                    |i| c.get(i).map(|v| NumCand::Dec(Decimal::from_i64(v))),
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                Some(ArgCol::F(c)) => kern_minmax_num_cand(
                    |i| c.get(i).map(|v| NumCand::Dec(Decimal::from_f64(v))),
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                _ => Err(internal_err("min/max argument has no typed view")),
            }
        }
        AggFunc::Min | AggFunc::Max => match accs.get(di) {
            Some(Acc::MinMaxF(..)) => match arg {
                Some(ArgCol::F(F64Col::Slice(s))) => kern_minmax_f_values(
                    s,
                    |v: f64| (!rel_float_is_null(v)).then_some(v),
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                Some(ArgCol::I(I64Col::Slice(s))) => kern_minmax_f_values(
                    s,
                    |v: i64| (v != LONG_NULL).then_some(v as f64),
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                Some(ArgCol::F(c)) => {
                    kern_minmax_f(|i| c.get(i), accs, di, stride, gids, mask, len)
                }
                Some(ArgCol::I(c)) => kern_minmax_f(
                    |i| c.get(i).map(|v| v as f64),
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                Some(ArgCol::Any(v)) => kern_minmax_f(
                    |i| match v.get_scalar(i, dict) {
                        ScalarRef::Long(x) => Some(x as f64),
                        ScalarRef::Float(f) => Some(f),
                        _ => None,
                    },
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                _ => Err(internal_err("min/max argument has no typed view")),
            },
            Some(Acc::MinMaxB(..)) => match arg {
                Some(ArgCol::B(c)) => kern_minmax_b(
                    |i| c.get(i).map(u8::from),
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                Some(ArgCol::Any(v)) => kern_minmax_b(
                    |i| match v.get_scalar(i, dict) {
                        ScalarRef::Bool(b) => Some(u8::from(b)),
                        _ => None,
                    },
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                _ => Err(internal_err("min/max argument has no typed view")),
            },
            _ => match arg {
                Some(ArgCol::I(I64Col::Slice(s))) => kern_minmax_i_values(
                    s,
                    |v: i64| (v != LONG_NULL).then_some(v),
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                Some(ArgCol::F(F64Col::Slice(s))) => kern_minmax_i_values(
                    s,
                    |v: f64| (!rel_float_is_null(v)).then_some(v as i64),
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                Some(ArgCol::I(c)) => {
                    kern_minmax_i(|i| c.get(i), accs, di, stride, gids, mask, len)
                }
                Some(ArgCol::F(c)) => kern_minmax_i(
                    |i| c.get(i).map(|f| f as i64),
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                Some(ArgCol::Any(v)) => kern_minmax_i(
                    |i| match v.get_scalar(i, dict) {
                        ScalarRef::Long(x) | ScalarRef::Timestamp(x) => Some(x),
                        ScalarRef::Float(f) => Some(f as i64),
                        _ => None,
                    },
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ),
                _ => Err(internal_err("min/max argument has no typed view")),
            },
        },
        AggFunc::PercentileCont | AggFunc::PercentileDisc => {
            Err(internal_err("percentile reached the typed kernel"))
        }
        AggFunc::CovarSamp | AggFunc::CovarPop | AggFunc::Corr => {
            Err(internal_err("covariance reached the typed kernel"))
        }
        AggFunc::Ext(_) => Err(internal_err("extension aggregate reached the typed kernel")),
    }
}

/// One group of a [`TypedChunk`]: identity plus (except for the
/// single-symbol placeholder case below) its materialised key values.
/// For a single symbol key the producer deliberately leaves
/// `key_values` empty: the dictionary text is reconstructed from
/// `rep` once per *final* group at merge time instead of paying a
/// dictionary lookup + string clone per group per chunk.
pub(super) struct TypedGroupMeta {
    pub(super) rep: GroupKey,
    pub(super) key_values: Vec<Value>,
}

/// Per-chunk typed aggregate partials: group metadata plus one flat
/// accumulator array (`accs[gid * stride + di]`, stride = number of
/// aggregate defs). When `dense_slots` is `Some(nslots)` the array is
/// indexed directly by dictionary slot (raw symbol id, slot
/// `nslots - 1` = the NULL group) instead of by compact group id, and
/// `metas[i]` describes the slot at its first-seen position `i`.
pub(super) struct TypedChunk {
    pub(super) metas: Vec<TypedGroupMeta>,
    pub(super) accs: Vec<Acc>,
    pub(super) dense_slots: Option<usize>,
    /// Round 4 (#226): per-partition identity for a single
    /// TEXT-dense key chunk. When present, `dense_present[i]` is
    /// group `i`'s dense id in its source partition (`TEXT_DENSE_NULL`
    /// for the NULL group) and `metas[i].rep` is a placeholder the
    /// finalize merge must not hash: finalize folds groups of the
    /// same partition by dense id (an array index) and resolves the
    /// string once per distinct per partition from `dict`.
    pub(super) text_part: Option<TextPart>,
    pub(super) dense_present: Vec<u32>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum AggMode {
    Typed,
    Generic,
}

/// Static typed/generic routing for one aggregate query. The generic
/// path remains the fallback for distinct aggregates, text min/max,
/// wide grouping, and multi-key grouping with a text key.
pub(super) fn agg_mode(plan: &SelectPlan) -> AggMode {
    if plan.aggregates.iter().any(|d| d.distinct) {
        return AggMode::Generic;
    }
    // first()/last() with a FILTER flag operand stay on the typed
    // path: `apply_kernel` folds the flag into the first/last
    // kernel's row test, so a rejected row never competes (issue
    // #598) while unfiltered first/last keep the typed speed.
    // Median/array_agg/string_agg and ordered-set percentiles collect
    // values per group in the generic path. Weighted aggregates use the
    // typed columnar kernels when both operands are eligible plain
    // columns (`weighted_typed_ok`); otherwise they fall back to the
    // generic collecting state.
    if plan.aggregates.iter().any(|d| {
        d.func.is_ext()
            || matches!(
                d.func,
                AggFunc::Median
                    | AggFunc::ArrayAgg
                    | AggFunc::StringAgg
                    | AggFunc::PercentileCont
                    | AggFunc::PercentileDisc
                    | AggFunc::CovarSamp
                    | AggFunc::CovarPop
                    | AggFunc::Corr
            )
            || (d.func.is_weighted() && !weighted_typed_ok(d))
    }) {
        return AggMode::Generic;
    }
    if plan.aggregates.iter().any(|d| {
        matches!(d.func, AggFunc::Min | AggFunc::Max)
            && matches!(
                d.ty,
                SqlType::Text | SqlType::Symbol | SqlType::TypedText(_, _)
            )
    }) {
        return AggMode::Generic;
    }
    // Numeric-argument aggregates: fixed-tier plain-column
    // Sum/Avg/Min/Max run the typed coefficient kernels
    // (`numeric_typed_ok`); Count/First/Last handle any numeric
    // width. Unconstrained (variable-tier) typmods, numeric
    // expressions, and stddev-family numeric arguments stay on the
    // generic exact-Decimal path. sum(bigint)/avg(int) keep their
    // i128 typed kernels and finalize to numeric via the def type.
    if plan.aggregates.iter().any(|d| !numeric_typed_ok_or_expr(d)) {
        return AggMode::Generic;
    }
    // Numeric group keys run the typed path: `compute_gids` keys them
    // by exact fixed-tier coefficients (Num8 packed word, Num16
    // coefficient) or by value-normalised materialised decimals, and
    // cross-chunk merging canonicalises through `KeyVal`. UUID keys
    // still decline (no packed-word representation).
    if plan.group_by.iter().any(|e| e.ty() == SqlType::Uuid) {
        return AggMode::Generic;
    }
    if plan.group_by.len() > 4 {
        return AggMode::Generic;
    }
    if plan.group_by.len() > 1 && plan.group_by.iter().any(is_textish_key) {
        return AggMode::Generic;
    }
    AggMode::Typed
}

/// Whether every aggregate in `plan` can run in the fused
/// single-pass kernel (Phase 7a B2): Count/Sum/Avg/Min/Max over
/// plain typed column views — no Welford stddev, no first/last, no
/// mul-operand fusion (that has its own kernel), no text/Any args.
pub(super) fn fused_agg_eligible(
    plan: &SelectPlan,
    argcols: &[Option<ArgCol<'_>>],
    mul_arg_vecs: &[Option<(Vector<'_>, Vector<'_>)>],
) -> bool {
    if mul_arg_vecs.iter().any(|m| m.is_some()) {
        return false;
    }
    plan.aggregates.iter().enumerate().all(|(di, def)| {
        if def.distinct {
            return false;
        }
        let arg = argcols.get(di).and_then(|o| o.as_ref());
        match def.func {
            AggFunc::Count => {
                def.star
                    || matches!(
                        arg,
                        Some(
                            ArgCol::I(_)
                                | ArgCol::F(_)
                                | ArgCol::B(_)
                                | ArgCol::Sym(_)
                                | ArgCol::Num8(..)
                                | ArgCol::Num16(..)
                                | ArgCol::NumDec(_)
                        )
                    )
            }
            AggFunc::Sum | AggFunc::Avg => match fresh_acc(def) {
                Acc::SumFloat(..) | Acc::AvgFloat(..) => {
                    matches!(arg, Some(ArgCol::F(_) | ArgCol::I(_)))
                }
                Acc::SumNum(..) | Acc::AvgNum(..) => matches!(
                    arg,
                    Some(ArgCol::Num8(..) | ArgCol::Num16(..) | ArgCol::NumDec(_))
                ),
                _ => matches!(arg, Some(ArgCol::I(_) | ArgCol::F(_))),
            },
            AggFunc::Min | AggFunc::Max => match fresh_acc(def) {
                Acc::MinMaxF(..) => matches!(arg, Some(ArgCol::F(_) | ArgCol::I(_))),
                Acc::MinMaxB(..) => matches!(arg, Some(ArgCol::B(_))),
                Acc::MinMaxNum { .. } => matches!(
                    arg,
                    Some(ArgCol::Num8(..) | ArgCol::Num16(..) | ArgCol::NumDec(_))
                ),
                _ => matches!(arg, Some(ArgCol::I(_) | ArgCol::F(_))),
            },
            _ => false,
        }
    })
}

pub(super) fn run_agg_chunk_typed(
    plan: &SelectPlan,
    chunk: &ChunkView<'_>,
    fl: &FlOrd<'_>,
) -> Result<TypedChunk> {
    let dict = chunk.dict;
    let len = chunk.len;
    let mask = where_mask_pred(plan.where_expr.as_ref(), chunk)?;
    let mask_ref = &mask;
    let stride = plan.aggregates.len();

    let mut group_vecs = Vec::with_capacity(plan.group_by.len());
    for expr in &plan.group_by {
        group_vecs.push(eval_expr_for_rows(expr, chunk, &|i| kept(mask_ref, i))?);
    }
    let mut arg_vecs: Vec<Option<Vector<'_>>> = Vec::with_capacity(stride);
    // Fused `sum(col * col)` / `avg(col * col)` over float slices (see
    // `kern_sum_float_mul_slice`): when both operands evaluate to
    // float slices the operands are kept here alongside a `None` arg
    // vector (the first/last materialisation only reads arg vectors
    // for First/Last defs, never Sum/Avg).
    let mut mul_arg_vecs: Vec<Option<(Vector<'_>, Vector<'_>)>> = Vec::with_capacity(stride);
    // Generalised arithmetic arguments: compiled into typed column views and
    // folded straight into the accumulator (no full-length temporary vector).
    // The float x float multiply fusion above stays in place for its tighter
    // 4-wide kernel; everything else supported goes through `agg_expr`.
    let mut arith_exprs: Vec<Option<agg_expr::Compiled<'_>>> = Vec::with_capacity(stride);
    for def in &plan.aggregates {
        let fused: Option<(Vector<'_>, Vector<'_>)> = match (&def.func, &def.arg) {
            (
                AggFunc::Sum | AggFunc::Avg,
                Some(Expr::Binary {
                    op: BinaryOp::Multiply,
                    left,
                    right,
                    ty: SqlType::Float,
                }),
            ) if !def.distinct
                && matches!(**left, Expr::Column { .. })
                && matches!(**right, Expr::Column { .. }) =>
            {
                let lv = eval_expr(left, chunk)?;
                let rv = eval_expr(right, chunk)?;
                if matches!(lv, Vector::FloatSlice(_)) && matches!(rv, Vector::FloatSlice(_)) {
                    Some((lv, rv))
                } else {
                    None
                }
            }
            _ => None,
        };
        let can_arith = !def.distinct
            && matches!(
                def.func,
                AggFunc::Sum | AggFunc::Avg | AggFunc::Min | AggFunc::Max | AggFunc::Count
            )
            && def.arg.as_ref().is_some_and(|e| {
                // Plain columns / literals already have tighter dedicated
                // slice kernels; only compound expressions use `agg_expr`.
                matches!(e, Expr::Binary { .. } | Expr::Unary { .. }) && agg_expr::shape_ok(e)
            });
        let compiled = if fused.is_none() && can_arith {
            agg_expr::compile(def.arg.as_ref().expect("arith arg"), chunk)?
        } else {
            None
        };
        match compiled {
            Some(c) => {
                arith_exprs.push(Some(c));
                arg_vecs.push(None);
            }
            None => {
                arith_exprs.push(None);
                if fused.is_some() {
                    arg_vecs.push(None);
                } else {
                    match &def.arg {
                        Some(arg) => arg_vecs.push(Some(eval_expr_for_rows(arg, chunk, &|i| {
                            kept(mask_ref, i)
                        })?)),
                        None => arg_vecs.push(None),
                    }
                }
            }
        }
        mul_arg_vecs.push(fused);
    }
    // Second operand for weighted aggregates (percentile fraction for
    // ordered-set ones, value for wavg/vwap/weighted_sum).
    let mut extra_vecs: Vec<Option<Vector<'_>>> = Vec::with_capacity(stride);
    for def in &plan.aggregates {
        match def.extra_args.first() {
            Some(extra) => extra_vecs.push(Some(eval_expr_for_rows(extra, chunk, &|i| {
                kept(mask_ref, i)
            })?)),
            None => extra_vecs.push(None),
        }
    }
    let argcols: Vec<Option<ArgCol<'_>>> =
        arg_vecs.iter().map(|o| o.as_ref().map(arg_col)).collect();
    let extra_argcols: Vec<Option<ArgCol<'_>>> =
        extra_vecs.iter().map(|o| o.as_ref().map(arg_col)).collect();
    // NOTE (Phase 7a B2 A/B): a dispatch-per-row fused kernel was
    // measured 2-4x slower than the per-aggregate slice kernels
    // below on the laptop (chunk working sets fit in cache, so
    // extra passes are cheap and autovectorize, while per-row
    // match dispatch on (func, Acc, ArgCol) does not). The fused
    // per-row updater is retained only for the parted SAMPLE BY
    // path, where per-bucket Acc accumulation is inherent.

    if plan.group_by.is_empty() {
        let mut accs: Vec<Acc> = plan.aggregates.iter().map(fresh_acc).collect();
        // Column-fused one-pass kernels for defs sharing one plain
        // slice column (unfiltered only): the dispatch happens once
        // per column group, unlike the per-row fused updater above.
        let mut fused_done = vec![false; stride];
        if mask_ref.is_all() && stride > 1 {
            // (column idx, is_float_slice, member def indices)
            let mut groups: Vec<(usize, bool, Vec<usize>)> = Vec::new();
            for (di, def) in plan.aggregates.iter().enumerate() {
                if mul_arg_vecs.get(di).and_then(|o| o.as_ref()).is_some() {
                    continue;
                }
                let Some(Expr::Column { idx, .. }) = def.arg.as_ref() else {
                    continue;
                };
                if !matches!(
                    def.func,
                    AggFunc::Sum | AggFunc::Avg | AggFunc::Min | AggFunc::Max | AggFunc::Count
                ) {
                    continue;
                }
                let is_float = match argcols.get(di).and_then(|o| o.as_ref()) {
                    Some(ArgCol::F(F64Col::Slice(_)))
                        if matches!(
                            fresh_acc(def),
                            Acc::SumFloat(..)
                                | Acc::AvgFloat(..)
                                | Acc::MinMaxF(..)
                                | Acc::Count(_)
                        ) =>
                    {
                        true
                    }
                    Some(ArgCol::I(I64Col::Slice(_)))
                        if matches!(
                            fresh_acc(def),
                            Acc::SumLong(..)
                                | Acc::AvgLong(..)
                                | Acc::MinMaxI(..)
                                | Acc::MinMaxTS(..)
                                | Acc::Count(_)
                        ) =>
                    {
                        false
                    }
                    _ => continue,
                };
                match groups
                    .iter_mut()
                    .find(|(c, f, _)| *c == *idx && *f == is_float)
                {
                    Some((_, _, members)) => members.push(di),
                    None => groups.push((*idx, is_float, vec![di])),
                }
            }
            for (_, is_float, members) in &groups {
                if members.len() < 2 {
                    continue;
                }
                let mem: Vec<(usize, &AggregateDef)> = members
                    .iter()
                    .map(|&di| (di, &plan.aggregates[di]))
                    .collect();
                if *is_float {
                    if let Some(Some(ArgCol::F(F64Col::Slice(s)))) =
                        argcols.get(members[0]).map(|o| o.as_ref())
                    {
                        let s: &[f64] = s;
                        kern_fused_float_slice(s, &mem, &mut accs)?;
                    } else {
                        continue;
                    }
                } else if let Some(Some(ArgCol::I(I64Col::Slice(s)))) =
                    argcols.get(members[0]).map(|o| o.as_ref())
                {
                    let s: &[i64] = s;
                    kern_fused_long_slice(s, &mem, &mut accs)?;
                } else {
                    continue;
                }
                for &di in members {
                    fused_done[di] = true;
                }
            }
        }
        for (di, def) in plan.aggregates.iter().enumerate() {
            if fused_done[di] {
                continue;
            }
            if let Some((Vector::FloatSlice(x), Vector::FloatSlice(y))) =
                mul_arg_vecs.get(di).and_then(|o| o.as_ref())
            {
                kern_sum_float_mul_slice(x, y, &mut accs, di, stride, None, mask_ref, len)?;
                continue;
            }
            if let Some(c) = arith_exprs.get(di).and_then(|o| o.as_ref()) {
                agg_expr::apply(c, def, &mut accs, di, stride, None, mask_ref, len)?;
                continue;
            }
            apply_kernel(
                def,
                argcols.get(di).and_then(|o| o.as_ref()),
                extra_argcols.get(di).and_then(|o| o.as_ref()),
                &mut accs,
                di,
                stride,
                None,
                mask_ref,
                len,
                dict,
                fl.kernel_ts(),
            )?;
        }
        materialise_first_last(&mut accs, stride, 1, &arg_vecs, dict, fl);
        return Ok(TypedChunk {
            metas: vec![TypedGroupMeta {
                rep: GroupKey::Empty,
                key_values: Vec::new(),
            }],
            accs,
            dense_slots: None,
            text_part: None,
            dense_present: Vec::new(),
        });
    }

    let keycols: Vec<KeyCol<'_>> = group_vecs.iter().map(key_col).collect();
    // Dense slot-indexed single-symbol grouping (perf-queries Q6):
    // when the dictionary is small enough that a slot-indexed
    // accumulator array fits the budget, group ids *are* dictionary
    // slots (raw id, trailing slot = NULL group) instead of compact
    // first-seen ids. The kernels/run detection are unchanged (they
    // index accumulators by gid), but the chunk partial needs no
    // per-group key materialisation at all: present slots in
    // first-seen order plus the slot-indexed flat accumulators are
    // the whole output, and the finalize merge is a direct-index
    // fold instead of a hash merge over per-group allocations.
    let dict_len = dict.len();
    let sym_slice: Option<&[u32]> = if keycols.len() == 1 {
        match &keycols[0] {
            KeyCol::Sym(s) => Some(s),
            _ => None,
        }
    } else {
        None
    };
    let dense_nslots: Option<usize> = sym_slice.and_then(|_| {
        let nslots = dict_len + 1;
        if !dict.is_dual()
            && dict_len <= DENSE_SYMBOL_LIMIT
            && dict_len <= len.saturating_mul(4).saturating_add(8192)
            && nslots.saturating_mul(stride) <= DENSE_AGG_ACC_CAP
        {
            Some(nslots)
        } else {
            None
        }
    });
    // (gids for the kernels, accumulator group count, dense slot
    // count, present slots in first-seen order for the dense path,
    // representative rows for the compact path)
    let (gids, acc_groups, dense_slots, present_slots, reps): (
        Vec<u32>,
        usize,
        Option<usize>,
        Vec<u32>,
        Vec<usize>,
    ) = if let Some(nslots) = dense_nslots {
        let slice = sym_slice.unwrap_or(&[]);
        // Decide the layout from a short prefix of kept rows. Each
        // branch then assigns gids in a single pass, so neither plain
        // nor clustered chunks pay a second remap scan.
        let mut seen = vec![false; nslots];
        let mut prefix_rows = 0usize;
        let mut prefix_distinct = 0usize;
        for i in 0..len.min(256) {
            if !kept(mask_ref, i) {
                continue;
            }
            prefix_rows += 1;
            let raw = slice.get(i).copied().unwrap_or(SYMBOL_NULL);
            let slot = if canon_symbol(raw, dict) != SYMBOL_NULL {
                raw as usize
            } else {
                dict_len
            };
            if !seen[slot] {
                seen[slot] = true;
                prefix_distinct += 1;
            }
        }
        if dense_slot_path_worth_prefix(prefix_distinct, prefix_rows, nslots) {
            seen.fill(false);
            // Dense (plain/interleaved): gids are raw slots, ready to
            // index slot-based accumulators with no remap.
            let mut gids = vec![0u32; len];
            let mut present: Vec<u32> = Vec::new();
            for (i, gid_slot) in gids.iter_mut().enumerate().take(len) {
                if !kept(mask_ref, i) {
                    continue;
                }
                let raw = slice.get(i).copied().unwrap_or(SYMBOL_NULL);
                let slot = if canon_symbol(raw, dict) != SYMBOL_NULL {
                    raw as usize
                } else {
                    dict_len
                };
                *gid_slot = slot as u32;
                if !seen[slot] {
                    seen[slot] = true;
                    present.push(slot as u32);
                }
            }
            (gids, nslots, Some(nslots), present, Vec::new())
        } else {
            // Sparse / clustered: assign compact ids directly in the
            // one scan, exactly as the ordinary path does.
            let mut slot_to_gid = vec![u32::MAX; nslots];
            let mut gids = vec![0u32; len];
            let mut present: Vec<u32> = Vec::new();
            for (i, gid_slot) in gids.iter_mut().enumerate().take(len) {
                if !kept(mask_ref, i) {
                    continue;
                }
                let raw = slice.get(i).copied().unwrap_or(SYMBOL_NULL);
                let slot = if canon_symbol(raw, dict) != SYMBOL_NULL {
                    raw as usize
                } else {
                    dict_len
                };
                let gid = match slot_to_gid[slot] {
                    u32::MAX => {
                        let gid = present.len() as u32;
                        slot_to_gid[slot] = gid;
                        present.push(slot as u32);
                        gid
                    }
                    gid => gid,
                };
                *gid_slot = gid;
            }
            (gids, present.len(), None, present, Vec::new())
        }
    } else {
        let GidResult { gids, reps } = compute_gids(plan, &keycols, mask_ref, len, dict)?;
        let n = reps.len();
        (gids, n, None, Vec::new(), reps)
    };
    let ngroups = acc_groups;

    let mut accs: Vec<Acc> = Vec::with_capacity(ngroups * stride);
    for _ in 0..ngroups {
        for def in &plan.aggregates {
            accs.push(fresh_acc(def));
        }
    }
    // Run-based grouped kernels: long constant-gid runs (clustered
    // slices, sorted keys) accumulate per run instead of scattering
    // per row. Only under an all-pass mask (every gid live); the
    // capped scan falls back to per-row kernels on interleaved keys.
    let runs: Option<Vec<(u32, std::ops::Range<usize>)>> = if mask_ref.is_all() && len >= 16 {
        gid_runs_capped(&gids, len, (len / 8).max(1))
    } else {
        None
    };
    for (di, def) in plan.aggregates.iter().enumerate() {
        if let Some((Vector::FloatSlice(x), Vector::FloatSlice(y))) =
            mul_arg_vecs.get(di).and_then(|o| o.as_ref())
        {
            kern_sum_float_mul_slice(x, y, &mut accs, di, stride, Some(&gids), mask_ref, len)?;
            continue;
        }
        if let Some(c) = arith_exprs.get(di).and_then(|o| o.as_ref()) {
            agg_expr::apply(c, def, &mut accs, di, stride, Some(&gids), mask_ref, len)?;
            continue;
        }
        if let Some(runs) = &runs {
            if let Some(res) = kern_grouped_runs(
                def,
                argcols.get(di).and_then(|o| o.as_ref()),
                &mut accs,
                di,
                stride,
                runs,
            ) {
                res?;
                continue;
            }
        }
        apply_kernel(
            def,
            argcols.get(di).and_then(|o| o.as_ref()),
            extra_argcols.get(di).and_then(|o| o.as_ref()),
            &mut accs,
            di,
            stride,
            Some(&gids),
            mask_ref,
            len,
            dict,
            fl.kernel_ts(),
        )?;
    }
    materialise_first_last(&mut accs, stride, ngroups, &arg_vecs, dict, fl);

    // Metadata only: accumulators stay in the one flat array (the
    // old per-group `Vec<Acc>` segment collect allocated once per
    // group per chunk). For a single symbol key, `key_values` stays
    // empty — finalize reconstructs it from `rep` per final group.
    let single_sym = sym_slice.is_some();
    let mut metas: Vec<TypedGroupMeta> = Vec::with_capacity(if dense_slots.is_some() {
        present_slots.len()
    } else {
        reps.len()
    });
    // Round 4 (#226): filled by the single-TEXT-dense branch below
    // when the partition carries shared dictionary bytes.
    let mut text_part: Option<TextPart> = None;
    let mut dense_present: Vec<u32> = Vec::new();
    if dense_slots.is_some() || !present_slots.is_empty() {
        // Both the dense and the compact (sparse/clustered) variants
        // of the single-symbol path carry their groups as slots in
        // `present_slots`; the compact variant assigns gids in that
        // same order, so `mi` is its accumulator base at merge.
        for &slot in &present_slots {
            metas.push(TypedGroupMeta {
                rep: GroupKey::Sym(if slot as usize == dict_len {
                    SYMBOL_NULL
                } else {
                    slot
                }),
                key_values: Vec::new(),
            });
        }
    } else {
        // Round 3 (#226): a single TEXT-dense key carries its string
        // once per distinct per chunk — in `rep` only, with
        // `key_values` empty (finalize reconstructs them per final
        // group, mirroring the single-symbol placeholder). Saves the
        // second owned String + the `Vec<Value>` per group per chunk.
        let single_text_dense: Option<(&[u8], &crate::types::TextVarDense<'_>)> =
            if keycols.len() == 1 {
                match &keycols[0] {
                    KeyCol::TextVar {
                        blob,
                        dense: Some(dense),
                        ..
                    } if dense.ids.len() >= len => Some((*blob, dense)),
                    _ => None,
                }
            } else {
                None
            };
        // Round 4 (#226): when shared dictionary bytes are present
        // and valid UTF-8, carry partition identity + dense ids
        // instead of one owned String per distinct per chunk; the
        // finalize merge folds by dense id per partition and
        // resolves each string once per distinct per partition.
        let part_dense: Option<&crate::types::TextVarDense<'_>> =
            single_text_dense.map(|(_, d)| d).filter(|d| {
                d.dict_bytes
                    .is_some_and(|v| v.iter().all(|b| std::str::from_utf8(b).is_ok()))
            });
        if let Some(dense) = part_dense {
            let dict_arc = dense.dict_bytes.expect("checked above").clone();
            text_part = Some(TextPart {
                key: std::sync::Arc::as_ptr(&dict_arc) as usize,
                dict: dict_arc,
                dict_len: dense.dict.len(),
            });
        }
        for &rep_row in &reps {
            if let Some(dense) = part_dense {
                let id = dense
                    .ids
                    .get(rep_row)
                    .copied()
                    .unwrap_or(crate::types::TEXT_DENSE_NULL);
                dense_present.push(id);
                metas.push(TypedGroupMeta {
                    // Placeholder: finalize uses `text_part` +
                    // `dense_present`, never this rep, for these
                    // chunks.
                    rep: GroupKey::Vals(vec![KeyVal::Null]),
                    key_values: Vec::new(),
                });
                continue;
            }
            if let Some((blob, dense)) = single_text_dense {
                let id = dense
                    .ids
                    .get(rep_row)
                    .copied()
                    .unwrap_or(crate::types::TEXT_DENSE_NULL);
                if id != crate::types::TEXT_DENSE_NULL {
                    if let Some(bytes) = dense.bytes_at(blob, id) {
                        if let Ok(s) = std::str::from_utf8(bytes) {
                            metas.push(TypedGroupMeta {
                                rep: GroupKey::Vals(vec![KeyVal::Text(s.to_string())]),
                                key_values: Vec::new(),
                            });
                            continue;
                        }
                    }
                }
            }
            let key_values: Vec<Value> = if single_sym {
                Vec::new()
            } else {
                group_vecs
                    .iter()
                    .map(|v| v.get_value(rep_row, dict))
                    .collect()
            };
            let rep_key = if keycols.len() == 1 {
                if let KeyCol::Sym(slice) = &keycols[0] {
                    let raw = slice.get(rep_row).copied().unwrap_or(SYMBOL_NULL);
                    GroupKey::Sym(canon_symbol(raw, dict))
                } else {
                    GroupKey::Vals(key_values.iter().map(KeyVal::of).collect())
                }
            } else {
                GroupKey::Vals(key_values.iter().map(KeyVal::of).collect())
            };
            metas.push(TypedGroupMeta {
                rep: rep_key,
                key_values,
            });
        }
    }
    Ok(TypedChunk {
        metas,
        accs,
        dense_slots,
        text_part,
        dense_present,
    })
}

// ---------------------------------------------------------------------------
// Chunk tasks
// ---------------------------------------------------------------------------

pub(super) struct AggGroup {
    pub(super) key_values: Vec<Value>,
    pub(super) states: Vec<AggState>,
}

#[derive(Default)]
pub(super) struct AggChunk {
    pub(super) order: Vec<GroupKey>,
    pub(super) groups: HashMap<GroupKey, AggGroup>,
}

pub(super) fn run_agg_chunk(
    plan: &SelectPlan,
    chunk: &ChunkView<'_>,
    fl: &FlOrd<'_>,
) -> Result<AggChunk> {
    let dict = chunk.dict;
    let mask = where_mask(plan.where_expr.as_ref(), chunk)?;

    let keep_mask = |i: usize| mask.get(i).copied().unwrap_or(false);
    let mut group_vectors = Vec::with_capacity(plan.group_by.len());
    for expr in &plan.group_by {
        group_vectors.push(eval_expr_for_rows(expr, chunk, &keep_mask)?);
    }
    let mut arg_vectors: Vec<Vec<Option<super::super::expr::Vector<'_>>>> =
        Vec::with_capacity(plan.aggregates.len());
    for def in &plan.aggregates {
        let mut vectors = Vec::with_capacity(1 + def.extra_args.len());
        match &def.arg {
            Some(arg) => vectors.push(Some(eval_expr_for_rows(arg, chunk, &keep_mask)?)),
            None => vectors.push(None),
        }
        for extra in &def.extra_args {
            vectors.push(Some(eval_expr_for_rows(extra, chunk, &keep_mask)?));
        }
        arg_vectors.push(vectors);
    }
    // Inline ORDER BY keys for collecting aggregates (array_agg/string_agg).
    let mut order_vectors: Vec<Vec<super::super::expr::Vector<'_>>> =
        Vec::with_capacity(plan.aggregates.len());
    for def in &plan.aggregates {
        let mut vecs = Vec::with_capacity(def.order_by.len());
        for o in &def.order_by {
            vecs.push(eval_expr_for_rows(&o.expr, chunk, &keep_mask)?);
        }
        order_vectors.push(vecs);
    }

    // Single-symbol-column fast path: group on raw dictionary indexes.
    let sym_slice: Option<&[u32]> = if plan.group_by.len() == 1
        && matches!(
            &plan.group_by[0],
            Expr::Column {
                ty: SqlType::Symbol,
                ..
            }
        ) {
        group_vectors[0].as_symbol_slice()
    } else {
        None
    };

    let mut result = AggChunk::default();

    // A GROUP BY-less aggregate always has its single group, even for an
    // empty chunk.
    if plan.group_by.is_empty() {
        ensure_group(plan, GroupKey::Empty, Vec::new(), &mut result);
    }

    for (i, &keep) in mask.iter().enumerate() {
        if !keep {
            continue;
        }
        let (key, key_values) = if let Some(symbols) = sym_slice {
            let idx = symbols.get(i).copied().unwrap_or(SYMBOL_NULL);
            let value = group_vectors[0].get_value(i, dict);
            (GroupKey::Sym(idx), vec![value])
        } else if plan.group_by.is_empty() {
            (GroupKey::Empty, Vec::new())
        } else {
            let values: Vec<Value> = group_vectors.iter().map(|v| v.get_value(i, dict)).collect();
            let key = GroupKey::Vals(values.iter().map(KeyVal::of).collect());
            (key, values)
        };
        let group = ensure_group(plan, key, key_values, &mut result);
        for (aidx, (def, (state, vectors))) in plan
            .aggregates
            .iter()
            .zip(group.states.iter_mut().zip(arg_vectors.iter()))
            .enumerate()
        {
            // Fixed stack array: every planned aggregate has at most two
            // operands, so the generic path never allocates per row.
            let mut owned: [Option<Value>; 2] = [None, None];
            for (k, vector) in vectors.iter().enumerate().take(2) {
                owned[k] = vector.as_ref().map(|v| v.get_value(i, dict));
            }
            let args = [owned[0].as_ref(), owned[1].as_ref()];
            let order_vals: Vec<Value> = order_vectors[aidx]
                .iter()
                .map(|v| v.get_value(i, dict))
                .collect();
            update_agg(state, def, &args, &order_vals, dict, fl.key(i))?;
        }
    }
    Ok(result)
}

/// Synthetic aggregate values for NULL/CONST/PREV fills in the
/// generic grid path (`prev` = previous observed bucket, if any).
pub(super) fn generic_synth_agg(
    sample: &SamplePlan,
    aggregates: &[AggregateDef],
    prev: Option<&[Value]>,
) -> Vec<Value> {
    match &sample.fill {
        FillSpec::Null => aggregates
            .iter()
            .map(|d| {
                if d.func == AggFunc::Count {
                    Value::Long(0)
                } else {
                    Value::Null
                }
            })
            .collect(),
        FillSpec::Const(v) => aggregates
            .iter()
            .map(|d| {
                if d.func == AggFunc::Count {
                    Value::Long(0)
                } else {
                    v.clone()
                }
            })
            .collect(),
        FillSpec::Prev => match prev {
            Some(p) => p.to_vec(),
            None => vec![Value::Null; aggregates.len()],
        },
        _ => Vec::new(),
    }
}

/// Aggregate plans the dense keyless kernel evaluates directly on typed
/// slices. Only order-insensitive / order-preserving aggregates are
/// listed: Count, First, Last, Min, Max. Float SUM/AVG are declined so
/// the compensated-sum accumulation order stays on the generic path.
#[derive(Clone, Copy)]
pub(super) enum NkAggPlan {
    CountStar,
    CountArg(usize, NkColKind),
    First(usize, NkColKind),
    Last(usize, NkColKind),
    Min(usize, NkColKind),
    Max(usize, NkColKind),
}

impl NkAggPlan {
    pub(super) fn arg(self) -> Option<(usize, NkColKind)> {
        match self {
            NkAggPlan::CountStar => None,
            NkAggPlan::CountArg(i, k)
            | NkAggPlan::First(i, k)
            | NkAggPlan::Last(i, k)
            | NkAggPlan::Min(i, k)
            | NkAggPlan::Max(i, k) => Some((i, k)),
        }
    }
}
