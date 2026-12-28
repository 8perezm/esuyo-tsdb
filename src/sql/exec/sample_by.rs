use super::*;

// --- Calendar / offset / FROM-anchored SAMPLE BY grids (issue #256) ---
//
// Fixed-width epoch grids keep the paths above and in the bucket
// kernels. Variable-width calendar buckets (months/years/ISO
// weeks), `WITH OFFSET` shifts and `FROM ... TO ...` anchored grids
// are computed in wall-clock space here: a label wall is floored or
// stepped in wall time, then converted to an instant occurrence-
// awarely (repeated fall-back wall = two labels, spring gap wall =
// the transition instant).

type SampleCalendar = crate::sql::ts_syntax::SampleCalendar;

fn sample_calendar_months(cal: SampleCalendar) -> Option<i64> {
    cal.months()
}

/// `FROM` grid anchor wall (FROM wall + offset), when present.
fn sample_from_anchor_wall(sample: &SamplePlan) -> Option<i64> {
    sample
        .from_wall_ns
        .map(|f| f.saturating_add(sample.offset_ns))
}

pub(super) fn sample_from_instant(
    sample: &SamplePlan,
    zone: Option<&crate::sql::tz::Zone>,
) -> Option<i64> {
    sample_from_anchor_wall(sample).map(|w| resolve_wall_instant(zone, w))
}

pub(super) fn sample_to_instant(
    sample: &SamplePlan,
    zone: Option<&crate::sql::tz::Zone>,
) -> Option<i64> {
    sample
        .to_wall_ns
        .map(|t| resolve_wall_instant(zone, t.saturating_add(sample.offset_ns)))
}

/// Wall-space bucket label for instant `ts`. `anchor_wall` carries
/// the per-group first-observation wall for `ALIGN TO FIRST
/// OBSERVATION` calendar grids (callers derive it from the anchor
/// instant); FROM-anchored and calendar-aligned grids ignore it.
fn sample_label_wall(
    sample: &SamplePlan,
    zone: Option<&crate::sql::tz::Zone>,
    ts: i64,
    anchor_wall: Option<i64>,
) -> i64 {
    let wall_ts = match zone {
        Some(z) => z.utc_to_wall(ts),
        None => ts,
    };
    if let Some(anchor) = sample_from_anchor_wall(sample) {
        return match sample.calendar {
            Some(cal) => match sample_calendar_months(cal) {
                Some(nm) => anchored_calendar_label_wall(anchor, wall_ts, nm),
                None => anchored_fixed_label_wall(
                    anchor,
                    wall_ts,
                    weeks_step_ns(match cal {
                        SampleCalendar::Weeks(n) => n,
                        _ => 0,
                    }),
                ),
            },
            None => anchored_fixed_label_wall(anchor, wall_ts, sample.interval_ns),
        };
    }
    if sample.align_first {
        if let Some(cal) = sample.calendar {
            if let Some(nm) = sample_calendar_months(cal) {
                let anchor = anchor_wall.unwrap_or(wall_ts);
                return anchored_calendar_label_wall(anchor, wall_ts, nm);
            }
        }
        // Fixed-width align-first buckets are instant-spaced; the
        // caller uses `bucket_start_ns` directly for the label.
        // Wall form (only used to seed fill enumeration): treat the
        // anchor wall as the grid anchor.
        let anchor = anchor_wall.unwrap_or(wall_ts);
        return anchored_fixed_label_wall(anchor, wall_ts, sample.interval_ns);
    }
    match sample.calendar {
        Some(cal) => match cal {
            SampleCalendar::Months(n) => calendar_aligned_label_wall(wall_ts, sample.offset_ns, n),
            SampleCalendar::Years(n) => {
                calendar_aligned_label_wall(wall_ts, sample.offset_ns, n.saturating_mul(12))
            }
            SampleCalendar::Weeks(n) => {
                if sample.offset_ns != 0 {
                    // Offset weeks ride the fixed epoch (Thursday)
                    // grid shifted by the offset.
                    anchored_fixed_label_wall(sample.offset_ns, wall_ts, weeks_step_ns(n))
                } else {
                    monday_week_label_wall(wall_ts, n)
                }
            }
        },
        None => anchored_fixed_label_wall(sample.offset_ns, wall_ts, sample.interval_ns),
    }
}

/// Bucket label instant for a row at `ts` under `sample`.
/// `anchor_instant` is the per-group first-observation instant for
/// align-first shapes (ignored otherwise).
fn sample_bucket_label(
    sample: &SamplePlan,
    zone: Option<&crate::sql::tz::Zone>,
    ts: i64,
    anchor_instant: i64,
) -> i64 {
    if sample.from_wall_ns.is_none() && sample.align_first && sample.calendar.is_none() {
        return bucket_start_ns(ts, sample.interval_ns, anchor_instant);
    }
    let anchor_wall = if sample.align_first && sample.calendar.is_some() {
        Some(match zone {
            Some(z) => z.utc_to_wall(anchor_instant),
            None => anchor_instant,
        })
    } else {
        None
    };
    let label_wall = sample_label_wall(sample, zone, ts, anchor_wall);
    wall_label_to_instant(zone, label_wall, ts)
}

/// Next label wall after `label_wall` (`anchor_wall` = derived
/// align-first anchor wall, when applicable).
fn sample_next_label_wall(sample: &SamplePlan, label_wall: i64, anchor_wall: Option<i64>) -> i64 {
    sample_step_label_wall(sample, label_wall, anchor_wall, 1)
}

fn sample_prev_label_wall(sample: &SamplePlan, label_wall: i64, anchor_wall: Option<i64>) -> i64 {
    sample_step_label_wall(sample, label_wall, anchor_wall, -1)
}

fn sample_step_label_wall(
    sample: &SamplePlan,
    label_wall: i64,
    anchor_wall: Option<i64>,
    dir: i64,
) -> i64 {
    let anchor = sample_from_anchor_wall(sample).or(anchor_wall);
    if let Some(anchor) = anchor {
        return match sample.calendar {
            Some(cal) => match sample_calendar_months(cal) {
                Some(nm) => {
                    let idx = months_between_walls(anchor, label_wall);
                    add_months_clamped_wall(anchor, idx.saturating_add(dir.saturating_mul(nm)))
                }
                None => label_wall.saturating_add(dir.saturating_mul(weeks_step_ns(match cal {
                    SampleCalendar::Weeks(n) => n,
                    _ => 0,
                }))),
            },
            None => label_wall.saturating_add(dir.saturating_mul(sample.interval_ns)),
        };
    }
    match sample.calendar {
        Some(cal) => match cal {
            SampleCalendar::Months(n) => add_months_clamped_wall(label_wall, dir.saturating_mul(n)),
            SampleCalendar::Years(n) => {
                add_months_clamped_wall(label_wall, dir.saturating_mul(n).saturating_mul(12))
            }
            SampleCalendar::Weeks(n) => {
                label_wall.saturating_add(dir.saturating_mul(weeks_step_ns(n)))
            }
        },
        None => label_wall.saturating_add(dir.saturating_mul(sample.interval_ns)),
    }
}

/// All bucket-label instants in `[a, b]` under the sample grid.
/// `None` when the walk would exceed the fill cap.
pub(super) fn sample_labels_between(
    sample: &SamplePlan,
    zone: Option<&crate::sql::tz::Zone>,
    a: i64,
    b: i64,
    anchor_wall: Option<i64>,
) -> Option<Vec<i64>> {
    if b < a {
        return Some(Vec::new());
    }
    // Walk one step before `a`'s wall and one past `b`'s so gap
    // transition labels and repeated fall-back walls are covered
    // (same slack as `zoned_boundaries_between`).
    let wall_a = sample_label_wall(sample, zone, a, anchor_wall);
    let wall_b = sample_label_wall(sample, zone, b, anchor_wall);
    let mut wall = sample_prev_label_wall(sample, wall_a, anchor_wall);
    let end_wall = sample_next_label_wall(sample, wall_b, anchor_wall);
    let mut out: Vec<i64> = Vec::new();
    let mut iter: u64 = 0;
    loop {
        iter += 1;
        if iter > 5_000_002 {
            return None;
        }
        for inst in wall_label_instants(zone, wall) {
            if inst >= a && inst <= b {
                out.push(inst);
            }
        }
        if wall >= end_wall {
            break;
        }
        let next = sample_next_label_wall(sample, wall, anchor_wall);
        if next <= wall {
            break;
        }
        wall = next;
    }
    out.sort_unstable();
    out.dedup();
    Some(out)
}

/// All `FROM..TO` grid-label instants: anchor + k steps while the
/// label instant is `< TO`. `None` when over the fill cap.
pub(super) fn sample_range_labels(
    sample: &SamplePlan,
    zone: Option<&crate::sql::tz::Zone>,
) -> Option<Vec<i64>> {
    let anchor_wall = sample_from_anchor_wall(sample)?;
    let to_wall = sample.to_wall_ns?.saturating_add(sample.offset_ns);
    let from_inst = resolve_wall_instant(zone, anchor_wall);
    let to_inst = resolve_wall_instant(zone, to_wall);
    let mut out: Vec<i64> = Vec::new();
    let mut wall = anchor_wall;
    let mut iter: u64 = 0;
    loop {
        iter += 1;
        if iter > 5_000_002 {
            return None;
        }
        for inst in wall_label_instants(zone, wall) {
            if inst >= from_inst && inst < to_inst {
                out.push(inst);
            }
        }
        if wall >= to_wall {
            break;
        }
        let next = sample_next_label_wall(sample, wall, None);
        if next <= wall {
            break;
        }
        wall = next;
    }
    out.sort_unstable();
    out.dedup();
    Some(out)
}

/// Build the synthetic SAMPLE BY aggregate plan pieces: bucket
/// expression (over the appended bucket column at `bucket_idx`), the
/// synthetic `group_by` ([bucket, key cols...]) and the output plan
/// (projection/order/having with the ts column replaced by the bucket).
fn sample_synthetic_parts(
    plan: &SelectPlan,
    sample: &SamplePlan,
    bucket_idx: usize,
) -> (String, Expr, Vec<Expr>, SelectPlan) {
    let ts_name = plan
        .columns
        .get(sample.ts_idx)
        .map(|c| c.name.clone())
        .unwrap_or_else(|| "ts".to_string());
    // F4: the bucket column keeps the designated column's type —
    // a TIMESTAMPTZ source yields a timestamptz bucket (OID 1184,
    // rendered in the session zone), not a naive timestamp.
    let bucket_ty = plan
        .columns
        .get(sample.ts_idx)
        .map(|c| c.ty)
        .filter(|t| matches!(t, SqlType::Timestamp | SqlType::TimestampTz))
        .unwrap_or(SqlType::Timestamp);
    let bucket_expr = Expr::Column {
        idx: bucket_idx,
        name: ts_name.clone(),
        ty: bucket_ty,
    };
    let replace_ts = |e: &Expr| -> Expr {
        rewrite_expr_nodes(e, &|node| match node {
            Expr::Column { idx, .. } if *idx == sample.ts_idx => Some(bucket_expr.clone()),
            _ => None,
        })
    };
    let mut group_by: Vec<Expr> = vec![bucket_expr.clone()];
    for &ci in &sample.key_cols {
        if let Some(col) = plan.columns.get(ci) {
            group_by.push(Expr::Column {
                idx: ci,
                name: col.name.clone(),
                ty: col.ty,
            });
        }
    }
    let mut out_plan = plan.clone();
    out_plan.where_expr = None;
    out_plan.group_by = group_by.clone();
    out_plan.columns.push(CombinedColumn {
        qualifier: String::new(),
        underlying: None,
        name: ts_name.clone(),
        physical_name: ts_name.clone(),
        ty: bucket_ty,
    });
    for item in &mut out_plan.projection {
        let e = item.expr.clone();
        item.expr = replace_ts(&e);
    }
    for item in &mut out_plan.order_by {
        let e = item.expr.clone();
        item.expr = replace_ts(&e);
    }
    if let Some(h) = &out_plan.having {
        let h2 = replace_ts(h);
        out_plan.having = Some(h2);
    }
    out_plan.sample_by = None;
    out_plan.windows = Vec::new();
    // #312: the synthetic output plan keeps every aggregate's own
    // result type under LINEAR, matching the wire layer.
    (ts_name, bucket_expr, group_by, out_plan)
}

/// Build one output column directly from sorted SAMPLE BY rows at
/// `pos` (perf-queries Q9all finish): exact-type arms mirror
/// `column_append` (computed NaN preserved as a value, `Long`
/// widening into numeric columns); any other value kind returns
/// `None` so the
/// caller falls back to the generic Entry path, which then handles
/// (or errors on) the conversion exactly as before.
pub(super) fn build_sample_column(
    rows: &[Vec<Value>],
    pos: usize,
    ty: SqlType,
) -> Option<ResultColumn> {
    match ty {
        SqlType::Bool => rows
            .iter()
            .map(|row| match row.get(pos) {
                None | Some(Value::Null) => Some(None),
                Some(Value::Bool(b)) => Some(Some(*b)),
                _ => None,
            })
            .collect::<Option<Vec<Option<bool>>>>()
            .map(ResultColumn::Bool),
        SqlType::Short => rows
            .iter()
            .map(|row| match row.get(pos) {
                None | Some(Value::Null) => Some(None),
                Some(Value::Long(x)) => checked_short(*x).ok().map(Some),
                _ => None,
            })
            .collect::<Option<Vec<Option<i16>>>>()
            .map(ResultColumn::Short),
        SqlType::Int => rows
            .iter()
            .map(|row| match row.get(pos) {
                None | Some(Value::Null) => Some(None),
                Some(Value::Long(x)) => checked_int(*x).ok().map(Some),
                _ => None,
            })
            .collect::<Option<Vec<Option<i32>>>>()
            .map(ResultColumn::Int),
        SqlType::Long => rows
            .iter()
            .map(|row| match row.get(pos) {
                None | Some(Value::Null) => Some(None),
                Some(Value::Long(x)) => Some(Some(*x)),
                _ => None,
            })
            .collect::<Option<Vec<Option<i64>>>>()
            .map(ResultColumn::Long),
        SqlType::Real => rows
            .iter()
            .map(|row| match row.get(pos) {
                None | Some(Value::Null) => Some(None),
                Some(Value::Float(f)) => Some(Some(*f as f32)),
                Some(Value::Long(x)) => Some(Some(*x as f32)),
                _ => None,
            })
            .collect::<Option<Vec<Option<f32>>>>()
            .map(ResultColumn::Real),
        SqlType::Float => rows
            .iter()
            .map(|row| match row.get(pos) {
                None | Some(Value::Null) => Some(None),
                Some(Value::Float(f)) => Some(Some(*f)),
                Some(Value::Long(x)) => Some(Some(*x as f64)),
                _ => None,
            })
            .collect::<Option<Vec<Option<f64>>>>()
            .map(ResultColumn::Float),
        SqlType::Numeric(_) => rows
            .iter()
            .map(|row| match row.get(pos) {
                None | Some(Value::Null) => Some(None),
                Some(Value::Numeric(d)) => Some(Some(d.clone())),
                Some(Value::Long(x)) => Some(Some(Decimal::from_i64(*x))),
                Some(Value::Float(f)) => Some(Some(Decimal::from_f64(*f))),
                _ => None,
            })
            .collect::<Option<Vec<Option<Decimal>>>>()
            .map(ResultColumn::Numeric),
        SqlType::Timestamp => rows
            .iter()
            .map(|row| match row.get(pos) {
                None | Some(Value::Null) => Some(None),
                Some(Value::Timestamp(x)) | Some(Value::TimestampTz(x)) => {
                    Some(if *x == i64::MIN { None } else { Some(*x) })
                }
                _ => None,
            })
            .collect::<Option<Vec<Option<i64>>>>()
            .map(ResultColumn::Timestamp),
        SqlType::Date => rows
            .iter()
            .map(|row| match row.get(pos) {
                None | Some(Value::Null) => Some(None),
                Some(Value::Date(x)) => Some(if *x == i64::MIN { None } else { Some(*x) }),
                _ => None,
            })
            .collect::<Option<Vec<Option<i64>>>>()
            .map(ResultColumn::Date),
        SqlType::Time => rows
            .iter()
            .map(|row| match row.get(pos) {
                None | Some(Value::Null) => Some(None),
                Some(Value::Time(x)) => Some(if *x == i64::MIN { None } else { Some(*x) }),
                _ => None,
            })
            .collect::<Option<Vec<Option<i64>>>>()
            .map(ResultColumn::Time),
        SqlType::TimestampTz => rows
            .iter()
            .map(|row| match row.get(pos) {
                None | Some(Value::Null) => Some(None),
                // SAMPLE BY bucket rows carry the instant as
                // Value::Timestamp regardless of the bucket type.
                Some(Value::TimestampTz(x)) | Some(Value::Timestamp(x)) => {
                    Some(if *x == i64::MIN { None } else { Some(*x) })
                }
                _ => None,
            })
            .collect::<Option<Vec<Option<i64>>>>()
            .map(ResultColumn::TimestampTz),
        SqlType::Interval => rows
            .iter()
            .map(|row| match row.get(pos) {
                None | Some(Value::Null) => Some(None),
                Some(Value::Interval(iv)) => Some(Some(*iv)),
                _ => None,
            })
            .collect::<Option<Vec<Option<crate::sql::tz::PgInterval>>>>()
            .map(ResultColumn::Interval),
        SqlType::Symbol
        | SqlType::Text
        | SqlType::TypedText(_, _)
        | SqlType::Null
        | SqlType::Json
        | SqlType::Jsonb
        | SqlType::Array(_) => rows
            .iter()
            .map(|row| match row.get(pos) {
                None | Some(Value::Null) => Some(None),
                Some(Value::Text(s)) => Some(Some(s.clone())),
                _ => None,
            })
            .collect::<Option<Vec<Option<String>>>>()
            .map(ResultColumn::Text),
        SqlType::Uuid => rows
            .iter()
            .map(|row| match row.get(pos) {
                None | Some(Value::Null) => Some(None),
                Some(Value::Uuid(u)) => Some(Some(*u)),
                _ => None,
            })
            .collect::<Option<Vec<Option<crate::uuid::Uuid>>>>()
            .map(ResultColumn::Uuid),
    }
}

/// Bucket rows for one parted slice via gallop bucket boundaries +
/// [`parted_direct_agg`] (Phase 7c Q9all): no per-chunk `make_chunk` /
/// `eval_expr` / mask, no per-row fused dispatch. Semantics match
/// the fused path it replaces for the eligible shapes (see
/// `parted_sample_direct_ok`). Defs sharing one F/I column are fused
/// into a single sequential stats pass per run; all other shapes
/// fall back to per-def [`parted_direct_agg`].
fn parted_sample_direct_rows(
    plan: &SelectPlan,
    schema: &[ColumnDef],
    source: &PartitionSource<'_>,
    ts_all: &[i64],
    range: std::ops::Range<usize>,
    key_value: &Value,
    interval: i64,
) -> Result<Vec<Vec<Value>>> {
    let mut arg_slices: Vec<Option<ColumnSlice<'_>>> = Vec::with_capacity(plan.aggregates.len());
    let mut arg_tys: Vec<Option<SqlType>> = Vec::with_capacity(plan.aggregates.len());
    for def in &plan.aggregates {
        match &def.arg {
            Some(Expr::Column { idx, .. }) => {
                arg_slices.push(Some(source.column_slice(schema, *idx)?));
                arg_tys.push(Some(
                    def.arg.as_ref().map(|a| a.ty()).unwrap_or(SqlType::Null),
                ));
            }
            _ => {
                arg_slices.push(None);
                arg_tys.push(None);
            }
        }
    }
    // `sum(a * b)` operands are kept as two plain slices so the product
    // can be folded into the accumulator without a temporary vector.
    let mut mul_slices: Vec<Option<(ColumnSlice<'_>, ColumnSlice<'_>)>> =
        vec![None; plan.aggregates.len()];
    for (di, def) in plan.aggregates.iter().enumerate() {
        if !mul_pair_shape(def) {
            continue;
        }
        if let Some(Expr::Binary { left, right, .. }) = &def.arg {
            if let (Expr::Column { idx: li, .. }, Expr::Column { idx: ri, .. }) =
                (left.as_ref(), right.as_ref())
            {
                mul_slices[di] = Some((
                    source.column_slice(schema, *li)?,
                    source.column_slice(schema, *ri)?,
                ));
            }
        }
    }
    // Fused groups (computed once, not per bucket run): defs sharing
    // one F/I column share one stats pass per run. Groups with <2
    // members and all other shapes use parted_direct_agg as before.
    // (col_idx, is_float_view, null_sentinel, need_i128, need_f, need_sum)
    let mut groups: Vec<(usize, bool, i64, bool, bool, bool)> = Vec::new();
    let mut group_of: Vec<Option<usize>> = vec![None; plan.aggregates.len()];
    for (di, def) in plan.aggregates.iter().enumerate() {
        if !matches!(
            def.func,
            AggFunc::Count
                | AggFunc::Sum
                | AggFunc::Avg
                | AggFunc::Min
                | AggFunc::Max
                | AggFunc::First
                | AggFunc::Last
        ) {
            continue;
        }
        if (matches!(def.func, AggFunc::Min | AggFunc::Max)) && def.ty == SqlType::Bool {
            continue;
        }
        let (Some(Expr::Column { idx, .. }), Some(Some(slice_ref))) =
            (&def.arg, arg_slices.get(di))
        else {
            continue;
        };
        let (is_float, null) = match slice_ref {
            ColumnSlice::Float(_) => (true, 0i64),
            ColumnSlice::Long(_) => (false, LONG_NULL),
            ColumnSlice::Timestamp(_) => (false, i64::MIN),
            _ => continue,
        };
        let arg_ty = arg_tys.get(di).copied().flatten();
        let need_i = def_needs_i128(def, arg_ty, is_float);
        let need_f = match def.func {
            AggFunc::Sum => def.ty == SqlType::Float,
            AggFunc::Avg => arg_ty == Some(SqlType::Float),
            AggFunc::Min | AggFunc::Max => def.ty == SqlType::Float,
            _ => false,
        };
        // Only pay for compensated accumulation when some def in the
        // group actually reads the float sum (SUM/AVG); MIN/MAX/FIRST/
        // LAST groups skip it entirely.
        let need_sum = match def.func {
            AggFunc::Sum => matches!(def.ty, SqlType::Float | SqlType::Real),
            AggFunc::Avg => matches!(arg_ty, Some(SqlType::Float | SqlType::Real)),
            _ => false,
        };
        match groups
            .iter_mut()
            .position(|(c, f, _, _, _, _)| *c == *idx && *f == is_float)
        {
            Some(gi) => {
                groups[gi].3 |= need_i;
                groups[gi].4 |= need_f;
                groups[gi].5 |= need_sum;
                group_of[di] = Some(gi);
            }
            None => {
                groups.push((*idx, is_float, null, need_i, need_f, need_sum));
                group_of[di] = Some(groups.len() - 1);
            }
        }
    }
    let mut group_counts: Vec<usize> = vec![0; groups.len()];
    for g in group_of.iter().flatten() {
        group_counts[*g] += 1;
    }
    let fused_groups: Vec<bool> = group_counts.iter().map(|&c| c >= 2).collect();
    // Representative def per group (first member).
    let mut group_rep: Vec<usize> = vec![0; groups.len()];
    for (gi, rep) in group_rep.iter_mut().enumerate() {
        *rep = group_of.iter().position(|&g| g == Some(gi)).unwrap_or(0);
    }
    let mut group_stats: Vec<Option<ColStats>> = (0..groups.len()).map(|_| None).collect();
    let mut out_rows: Vec<Vec<Value>> = Vec::new();
    let mut pos = range.start;
    while pos < range.end {
        let ts = ts_all.get(pos).copied().unwrap_or(i64::MIN);
        let bucket = if ts == i64::MIN {
            i64::MIN
        } else {
            bucket_start_ns(ts, interval, 0)
        };
        // Gallop to the run end: ts is ascending in the slice and
        // buckets are epoch-aligned [bucket, bucket+interval) runs.
        let rest = ts_all.get(pos..range.end).unwrap_or(&[]);
        let mut run_end = if ts == i64::MIN {
            pos + rest.partition_point(|&t| t == i64::MIN)
        } else if bucket > i64::MAX - interval {
            pos + rest.partition_point(|&t| bucket_start_ns(t, interval, 0) == bucket)
        } else {
            pos + rest.partition_point(|&t| t < bucket + interval)
        };
        if run_end <= pos {
            run_end = pos + 1;
        }
        let run = pos..run_end;
        let mut row: Vec<Value> = Vec::with_capacity(2 + plan.aggregates.len());
        row.push(if bucket == i64::MIN {
            Value::Null
        } else {
            Value::Timestamp(bucket)
        });
        row.push(key_value.clone());
        for slot in group_stats.iter_mut() {
            *slot = None;
        }
        for (di, def) in plan.aggregates.iter().enumerate() {
            let gi = group_of[di].filter(|&g| fused_groups[g]);
            let value = if let Some((l, r)) = mul_slices.get(di).and_then(|o| o.as_ref()) {
                parted_direct_mul_sum(l, r, &run, def)?
            } else if let Some(gi) = gi {
                if group_stats[gi].is_none() {
                    let (_, is_float, null, need_i, need_f, need_sum) = groups[gi];
                    let rep = group_rep[gi];
                    let _ = is_float;
                    let stats = match arg_slices.get(rep).and_then(|s| s.as_ref()) {
                        Some(ColumnSlice::Float(v)) => {
                            col_stats_f(v.get(run.clone()).unwrap_or(&[]), need_i, need_sum)?
                        }
                        Some(ColumnSlice::Long(v)) => {
                            col_stats_i(v.get(run.clone()).unwrap_or(&[]), null, need_f, need_sum)
                        }
                        Some(ColumnSlice::Timestamp(v)) => {
                            col_stats_i(v.get(run.clone()).unwrap_or(&[]), null, need_f, need_sum)
                        }
                        _ => unreachable!("fused group view changed"),
                    };
                    group_stats[gi] = Some(stats);
                }
                finalize_from_stats(
                    def,
                    arg_tys.get(di).copied().flatten(),
                    group_stats[gi].as_ref().unwrap(),
                )?
            } else {
                parted_direct_agg(
                    def,
                    arg_tys.get(di).copied().flatten(),
                    arg_slices.get(di).and_then(|s| s.as_ref()),
                    &run,
                )?
            };
            row.push(value);
        }
        out_rows.push(row);
        pos = run_end;
    }
    Ok(out_rows)
}

/// Eligibility for the direct parted SAMPLE BY kernel: every WHERE
/// conjunct must be provably discharged by partition pruning
/// (ts range bounds), slice intersection, or the grouped-symbol
/// slice filter — the things the fused path's per-row mask would
/// re-check. Anything else (extra predicates, non-const bounds,
/// IN-list on ts, `IS NULL`, negations) stays on the fused path.
fn parted_sample_direct_ok(
    plan: &SelectPlan,
    ts_idx: usize,
    key_idx: usize,
    dict: &SymSnapshot,
    now_ns: i64,
    sym_filter_captured: bool,
) -> bool {
    let conjuncts = where_conjuncts(plan);
    let mut key_refs = 0usize;
    for conj in &conjuncts {
        if matches!(conj, Expr::Literal(Value::Bool(true))) {
            continue;
        }
        let cols = expr_column_set(conj);
        if cols.is_empty() {
            return false;
        }
        if cols.iter().any(|&c| c != ts_idx && c != key_idx) {
            return false;
        }
        if cols.contains(&key_idx) {
            key_refs += 1;
            if key_refs > 1 || !sym_filter_captured {
                return false;
            }
            let ok_form = match conj {
                Expr::Binary {
                    op: BinaryOp::Eq,
                    left,
                    right,
                    ..
                } => {
                    let other = if matches!(left.as_ref(), Expr::Column { idx, .. } if *idx == key_idx)
                    {
                        Some(right.as_ref())
                    } else if matches!(right.as_ref(), Expr::Column { idx, .. } if *idx == key_idx)
                    {
                        Some(left.as_ref())
                    } else {
                        None
                    };
                    matches!(
                        other.and_then(|o| const_value(o, dict, now_ns)),
                        Some(Value::Text(_))
                    )
                }
                Expr::InList {
                    expr,
                    list,
                    negated: false,
                } if matches!(expr.as_ref(), Expr::Column { idx, .. } if *idx == key_idx) => {
                    list.iter().all(|e| {
                        matches!(
                            const_value(e, dict, now_ns),
                            Some(Value::Text(_)) | Some(Value::Null)
                        )
                    })
                }
                _ => false,
            };
            if !ok_form {
                return false;
            }
        }
        if cols.contains(&ts_idx) {
            let ok_form = match conj {
                Expr::Binary {
                    op, left, right, ..
                } if matches!(
                    op,
                    BinaryOp::Eq | BinaryOp::Gt | BinaryOp::GtEq | BinaryOp::Lt | BinaryOp::LtEq
                ) =>
                {
                    normalize_cmp(op, left, right, ts_idx, dict, now_ns)
                        .0
                        .is_some()
                }
                Expr::Between {
                    expr,
                    low,
                    high,
                    negated: false,
                } if matches!(expr.as_ref(), Expr::Column { idx, .. } if *idx == ts_idx) => {
                    const_timestamp(low, dict, now_ns).is_some()
                        && const_timestamp(high, dict, now_ns).is_some()
                }
                _ => false,
            };
            if !ok_form {
                return false;
            }
        }
    }
    true
}

/// Partition-prefix early stop for the parted SAMPLE BY kernel
/// (#436 residual): with `ORDER BY <bucket ts> ASC, <key> ASC
/// LIMIT k` (NULL buckets last), no HAVING/DISTINCT/FILL, the answer
/// is fully determined once the earliest day partitions have emitted
/// `k` non-NULL-bucket groups: every later partition's buckets are
/// strictly greater (buckets divide the day and partitions are
/// day-disjoint), so no later group can rank inside the first `k`,
/// and NULL-bucket groups rank after every non-NULL group wherever
/// they live. Returns the group count that must be reached, or
/// `None` when the shape is not provably prefix-safe.
fn sampleby_prefix_stop_k(plan: &SelectPlan, sample: &SamplePlan) -> Option<usize> {
    if plan.having.is_some() || plan.distinct {
        return None;
    }
    let limit = plan.limit?;
    if limit == 0 {
        return None;
    }
    let k = plan.offset.saturating_add(limit);
    if k == 0 || k > TOPK_K_CAP {
        return None;
    }
    if plan.order_by.len() != 2 {
        return None;
    }
    let (ts_item, key_item) = (&plan.order_by[0], &plan.order_by[1]);
    if ts_item.desc || key_item.desc {
        return None;
    }
    if ts_item.nulls_first.unwrap_or(false) || key_item.nulls_first.unwrap_or(false) {
        return None;
    }
    let on_ts = matches!(&ts_item.expr, Expr::Column { idx, .. } if *idx == sample.ts_idx);
    let on_key = sample.key_cols.len() == 1
        && matches!(&key_item.expr, Expr::Column { idx, .. } if *idx == sample.key_cols[0]);
    if !on_ts || !on_key {
        return None;
    }
    Some(k)
}

/// Parted SAMPLE BY (Phase 7a): every scanned partition is
/// symbol-clustered with an empty tail and the key is the cluster
/// column, so each symbol slice is ts-ascending and bucket runs are
/// contiguous within a slice. Slices process in parallel; each
/// emits (bucket, sym, aggs) rows via the fused Acc kernel.
/// `finish_sample_by` imposes the documented (bucket, key) order.
fn try_sample_by_parted(
    engine: &crate::Engine,
    plan: &SelectPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Option<Result<ResultSet>> {
    #[cfg(feature = "fault-inject")]
    if !bars_fastpath_enabled() {
        return None;
    }
    let dict_ref: &SymSnapshot = dict.as_ref();
    let sample = plan.sample_by.as_ref()?;
    if sample.align_first
        || sample.calendar.is_some()
        || sample.offset_ns != 0
        || sample.from_wall_ns.is_some()
        || plan.source.is_some()
        || !plan.windows.is_empty()
        || !matches!(sample.fill, FillSpec::None)
    {
        return None;
    }
    if sample.key_cols.len() != 1 {
        return None;
    }
    // This kernel emits one finished row per (partition, symbol)
    // slice.  A bucket that is not contained in a single day —
    // any interval that does not divide a day, e.g. 1w — can span
    // several day partitions and would be emitted once per
    // partition instead of merged.  Decline those shapes and let
    // the generic path handle them.
    if sample.interval_ns <= 0 || crate::sql::value::NS_PER_DAY % sample.interval_ns != 0 {
        return None;
    }
    let key_idx = sample.key_cols[0];
    // Fused-kernel shape: Count/Sum/Avg/Min/Max over plain columns.
    // Fixed-tier numeric plain columns run the typed coefficient
    // kernels (`numeric_typed_ok`); variable-tier numeric declines
    // to the generic SAMPLE BY path.
    let fused_shape = plan.aggregates.iter().all(|d| {
        !d.distinct
            && d.extra_args.is_empty()
            && matches!(
                d.func,
                AggFunc::Count
                    | AggFunc::Sum
                    | AggFunc::Avg
                    | AggFunc::Min
                    | AggFunc::Max
                    | AggFunc::First
                    | AggFunc::Last
            )
            && numeric_typed_ok(d)
            && match &d.arg {
                None => d.func == AggFunc::Count,
                Some(Expr::Column { .. }) => true,
                // `sum(a * b)` over two plain numeric columns is
                // folded by the direct weighted kernel without
                // materialising the product.
                Some(Expr::Binary {
                    op: BinaryOp::Multiply,
                    ..
                }) => d.func == AggFunc::Sum && mul_pair_shape(d),
                _ => false,
            }
    });
    if !fused_shape {
        return None;
    }
    let table_name = plan.table.as_ref()?;
    let handle = match engine.lookup_table(table_name) {
        Ok(h) => h,
        Err(e) => return Some(Err(e)),
    };
    let schema = handle.schema().to_vec();
    // FIRST/LAST need a materialised `Value` from the slice; only the
    // fixed-width numeric/timestamp/bool column kinds are supported by
    // the direct kernel (symbols need the dictionary, numerics need
    // coefficient decoding). Other shapes stay on the generic path.
    if plan.aggregates.iter().any(|d| {
        matches!(d.func, AggFunc::First | AggFunc::Last)
            && !matches!(&d.arg, Some(Expr::Column { idx, .. })
            if matches!(
                schema.get(*idx).map(|c| c.ty),
                Some(ColumnType::Long)
                    | Some(ColumnType::Int)
                    | Some(ColumnType::Short)
                    | Some(ColumnType::Float)
                    | Some(ColumnType::Real)
                    | Some(ColumnType::Bool)
                    | Some(ColumnType::Timestamp)
            ))
    }) {
        return None;
    }
    if handle.designated_ts_index() != Some(sample.ts_idx) {
        return None;
    }
    if schema
        .get(sample.ts_idx)
        .is_some_and(|c| !c.is_timestamp_column())
    {
        return None;
    }
    // Staged rows have no parted index: decline to the generic
    // SAMPLE BY path, which includes the read-your-own overlay.
    if engine.explicit_tx_has_staged_current(handle.name()) {
        return None;
    }
    if schema.get(key_idx).map(|c| c.ty) != Some(ColumnType::Symbol) {
        return None;
    }
    let saved_stats = stats.clone();
    let all_dates = match handle.list_dates() {
        Ok(d) => d,
        Err(e) => return Some(Err(e)),
    };
    let pruning = prune_partitions(plan, Some(sample.ts_idx), dict_ref, now_ns);
    if pruning.unknown_symbol {
        return None; // streaming path owns the empty-result shortcut
    }
    let scanned_dates: Vec<Date> = all_dates
        .iter()
        .copied()
        .filter(|date| date_in_pruning(*date, &pruning))
        .collect();

    // Gather sources + per-source parted indexes (all must qualify).
    let mut snapshots: Vec<Arc<crate::Partition>> = Vec::new();
    let mut snap_rows: Vec<usize> = Vec::new();
    let mem_guard;
    let mut sources: Vec<PartitionSource<'_>> = Vec::new();
    let mut parteds: Vec<std::sync::Arc<crate::attributes::PartedIndex>> = Vec::new();
    // Partitions without a complete parted index (an unsealed tail)
    // cannot use the slice kernel; they are computed by the generic
    // path and merged with the sealed partitions' rows below.
    let mut plain_dates: Vec<Date> = Vec::new();
    // Per scanned-date source index (`Some`) or plain/generic date
    // (`None`), aligned with `scanned_dates` (ascending). The
    // prefix-stop path walks this in order.
    let mut date_source: Vec<Option<usize>> = vec![None; scanned_dates.len()];
    // Row count for plain (generic-path) dates, aligned with
    // `scanned_dates`. Zero-row plain dates (empty epoch partitions
    // from `list_dates`) contribute no rows or groups, so the
    // prefix-stop path can skip their generic recompute entirely
    // instead of paying a full generic execution per empty date.
    let mut plain_rows: Vec<usize> = vec![0; scanned_dates.len()];
    let key_name = schema[key_idx].name.clone();
    if handle.is_in_memory() {
        mem_guard = handle.mem_guard();
        let guard = mem_guard.as_ref()?;
        for (di, date) in scanned_dates.iter().enumerate() {
            let Some(pi) = handle.parted_index_for(*date).ok().flatten() else {
                plain_dates.push(*date);
                plain_rows[di] = guard
                    .get(date)
                    .and_then(|c| c.first())
                    .map_or(0, super::super::catalog::MemColumn::len);
                continue;
            };
            if let Some(columns) = guard.get(date) {
                let row_count = columns
                    .first()
                    .map_or(0, super::super::catalog::MemColumn::len);
                if pi.body_rows() != row_count {
                    plain_dates.push(*date);
                    plain_rows[di] = row_count;
                    continue;
                }
                date_source[di] = Some(sources.len());
                sources.push(PartitionSource::Mem { columns, row_count });
                parteds.push(pi);
            }
        }
    } else {
        mem_guard = None;
        for (di, (date, snap)) in scanned_dates
            .iter()
            .zip(handle.disk_snapshots_grouped(&scanned_dates))
            .enumerate()
        {
            let snap = match snap {
                Ok(s) => s,
                Err(e) => return Some(Err(e)),
            };
            let pi = match snap.partition.parted_index(&key_name) {
                Ok(Some(pi)) if pi.body_rows() == snap.row_count => pi,
                _ => {
                    plain_dates.push(*date);
                    plain_rows[di] = snap.row_count;
                    continue;
                }
            };
            date_source[di] = Some(parteds.len());
            snap_rows.push(snap.row_count);
            snapshots.push(Arc::clone(&snap.partition));
            parteds.push(pi);
        }
        for (part, &rc) in snapshots.iter().zip(snap_rows.iter()) {
            sources.push(PartitionSource::Disk {
                partition: part.as_ref(),
                row_count: rc,
                deleted: part.deleted_state().cloned(),
            });
        }
    }
    let _ = &mem_guard;
    if sources.len() != parteds.len() || sources.is_empty() {
        *stats = saved_stats;
        return None;
    }
    // Direct slice kernels ignore row masks (§10.2): decline to the
    // generic SAMPLE BY path (materialized, tombstone-filtered)
    // whenever any scanned partition carries tombstones.
    if sources.iter().any(|s| {
        s.deleted_state()
            .is_some_and(|d| d.any_deleted_in(0..s.row_count()))
    }) {
        *stats = saved_stats;
        return None;
    }
    stats.partitions_total += all_dates.len();
    // `partitions_scanned` is charged where the slices actually run
    // below (all sources, or only the prefix dates the early stop
    // reaches).

    // Symbol eq/in conjunct on the key column restricts which
    // slices are processed at all (e.g. Q9one's `sym = 'S0042'`
    // must not scan every symbol's slice); the WHERE mask still
    // applies to rows inside kept slices.
    let sym_filter_ids: Option<std::collections::HashSet<u32>> = {
        let conjuncts = where_conjuncts(plan);
        match grouped_symbol_ids(&conjuncts, &schema, dict_ref, now_ns) {
            Some((gcol, _, ids)) if gcol == key_idx => Some(ids.into_iter().collect()),
            _ => None,
        }
    };
    // Direct typed-slice kernel when every predicate is discharged
    // by pruning + slice selection (Phase 7c Q9all); otherwise the
    // fused per-row masked path below runs unchanged.
    let direct_ok = parted_sample_direct_ok(
        plan,
        sample.ts_idx,
        key_idx,
        dict_ref,
        now_ns,
        sym_filter_ids.is_some(),
    );
    // The fused per-row branch below only implements Count/Sum/Avg/Min/Max.
    // FIRST/LAST and the mul-fusion need the direct slice kernel, so a
    // filter that is not fully discharged by pruning/slice selection has
    // to stay on the materialised generic path (same results, no error).
    if !direct_ok
        && plan
            .aggregates
            .iter()
            .any(|d| mul_pair_shape(d) || matches!(d.func, AggFunc::First | AggFunc::Last))
    {
        *stats = saved_stats;
        return None;
    }

    // Slice work items: (source idx, sym slot (dict id or num_symbols
    // for NULL), ts-windowed range).
    #[derive(Clone)]
    struct SliceWork {
        source: usize,
        sym_slot: usize,
        range: std::ops::Range<usize>,
    }
    let mut work: Vec<SliceWork> = Vec::new();
    let mut scanned_rows: u64 = 0;
    // Per-source (work slice range, rows) so the prefix-stop path can
    // run and charge one partition at a time.
    let mut work_spans: Vec<(std::ops::Range<usize>, u64)> = Vec::with_capacity(sources.len());
    for (si, (source, pi)) in sources.iter().zip(parteds.iter()).enumerate() {
        let span_start = work.len();
        let span_rows_start = scanned_rows;
        let ts_all: &[i64] = match source.column_slice(&schema, sample.ts_idx) {
            Ok(ColumnSlice::Timestamp(v)) => v,
            _ => {
                *stats = saved_stats;
                return None;
            }
        };
        let total = source.row_count();
        for (slot, w) in pi.offsets().windows(2).enumerate() {
            if let Some(ids) = &sym_filter_ids {
                if slot >= pi.num_symbols() || !ids.contains(&(slot as u32)) {
                    continue;
                }
            }
            let full = w[0] as usize..(w[1] as usize).min(total);
            if full.end <= full.start {
                continue;
            }
            let range = slice_ts_intersect(ts_all, full.clone(), pruning.lo, pruning.hi);
            if range.end > range.start {
                scanned_rows += (range.end - range.start) as u64;
                work.push(SliceWork {
                    source: si,
                    sym_slot: slot,
                    range,
                });
            }
        }
        work_spans.push((span_start..work.len(), scanned_rows - span_rows_start));
    }

    let interval = sample.interval_ns;
    let null_slot = |pi: &crate::attributes::PartedIndex| pi.num_symbols();
    let cancel_token = stats.cancel_token.clone();
    let stmt_ctx = super::super::stmt_context::StmtContext::capture();
    let run_slices = |items: &[SliceWork]| -> Result<Vec<Vec<Value>>> {
        let per_partition: Vec<Vec<Vec<Value>>> = items
            .par_iter()
            .map(|w| -> Result<Vec<Vec<Value>>> {
                let _ctx_guard = stmt_ctx.enter();
                check_token(cancel_token.as_deref())?;
                let source = &sources[w.source];
                let pi = &parteds[w.source];
                let ts_all: &[i64] = match source.column_slice(&schema, sample.ts_idx) {
                    Ok(ColumnSlice::Timestamp(v)) => v,
                    _ => return Err(internal_err("sample ts unavailable")),
                };
                let key_value = if w.sym_slot == null_slot(pi) {
                    Value::Null
                } else {
                    match dict_ref.get_str(w.sym_slot as u32) {
                        Some(s) => Value::Text(s.to_string()),
                        None => Value::Null,
                    }
                };
                if direct_ok {
                    return parted_sample_direct_rows(
                        plan,
                        &schema,
                        source,
                        ts_all,
                        w.range.clone(),
                        &key_value,
                        interval,
                    );
                }
                let mut out_rows: Vec<Vec<Value>> = Vec::new();
                let mut cur_bucket: Option<i64> = None;
                let mut accs: Vec<Acc> = plan.aggregates.iter().map(fresh_acc).collect();
                let flush = |out_rows: &mut Vec<Vec<Value>>,
                             accs: &mut Vec<Acc>,
                             bucket: i64,
                             key_value: &Value|
                 -> Result<()> {
                    let mut row: Vec<Value> = Vec::with_capacity(2 + accs.len());
                    row.push(if bucket == i64::MIN {
                        Value::Null
                    } else {
                        Value::Timestamp(bucket)
                    });
                    row.push(key_value.clone());
                    for (acc, def) in accs.iter().zip(plan.aggregates.iter()) {
                        row.push(finalize_acc(acc, def)?);
                    }
                    out_rows.push(row);
                    for (slot, def) in accs.iter_mut().zip(plan.aggregates.iter()) {
                        *slot = fresh_acc(def);
                    }
                    Ok(())
                };
                let mut start = w.range.start;
                while start < w.range.end {
                    check_token(cancel_token.as_deref())?;
                    let end = (start + CHUNK_ROWS).min(w.range.end);
                    let chunk = make_chunk(plan, source, start..end, dict_ref, now_ns)?;
                    // No-WHERE slices skip mask allocation entirely.
                    let mask: Option<Vec<bool>> = match &plan.where_expr {
                        None => None,
                        Some(w) => Some(where_mask(Some(w), &chunk)?),
                    };
                    let mut arg_vecs: Vec<Option<Vector<'_>>> =
                        Vec::with_capacity(plan.aggregates.len());
                    for def in &plan.aggregates {
                        match &def.arg {
                            Some(a) => arg_vecs.push(Some(eval_expr_for_rows(a, &chunk, &|i| {
                                mask.as_ref()
                                    .is_none_or(|m| m.get(i).copied().unwrap_or(false))
                            })?)),
                            None => arg_vecs.push(None),
                        }
                    }
                    let argcols: Vec<Option<ArgCol<'_>>> =
                        arg_vecs.iter().map(|o| o.as_ref().map(arg_col)).collect();
                    if !fused_agg_eligible(plan, &argcols, &[]) {
                        return Err(internal_err("parted SAMPLE BY arg shape changed"));
                    }
                    for i in 0..chunk.len {
                        let keep = mask
                            .as_ref()
                            .is_none_or(|m| m.get(i).copied().unwrap_or(false));
                        if !keep {
                            continue;
                        }
                        let ts = ts_all.get(start + i).copied().unwrap_or(i64::MIN);
                        let bucket = if ts == i64::MIN {
                            i64::MIN
                        } else {
                            bucket_start_ns(ts, interval, 0)
                        };
                        match cur_bucket {
                            None => cur_bucket = Some(bucket),
                            Some(cb) if cb == bucket => {}
                            Some(cb) => {
                                flush(&mut out_rows, &mut accs, cb, &key_value)?;
                                cur_bucket = Some(bucket);
                            }
                        }
                        for (di, def) in plan.aggregates.iter().enumerate() {
                            if let Some(acc) = accs.get_mut(di) {
                                fused_acc_update(
                                    acc,
                                    def,
                                    argcols.get(di).and_then(|o| o.as_ref()),
                                    i,
                                )?;
                            }
                        }
                    }
                    start = end;
                }
                if let Some(cb) = cur_bucket {
                    flush(&mut out_rows, &mut accs, cb, &key_value)?;
                }
                Ok(out_rows)
            })
            .collect::<Result<Vec<Vec<Vec<Value>>>>>()?;
        Ok(per_partition.into_iter().flatten().collect())
    };
    // Unsealed-tail recompute through the generic SAMPLE BY path with
    // a date-scoped WHERE. Allowed bucket widths divide a day, so a
    // bucket never spans two partitions and the row sets are disjoint.
    let tail_rows_for = |dates: &[Date], stats: &mut ExecStats| -> Result<Vec<Vec<Value>>> {
        let mut tail_plan = plan.clone();
        let ts_expr = Expr::Column {
            idx: sample.ts_idx,
            name: schema[sample.ts_idx].name.clone(),
            ty: SqlType::Timestamp,
        };
        let mut scoped: Option<Expr> = None;
        for date in dates {
            let lo = day_start_ns(*date);
            let range_pred = Expr::Binary {
                op: BinaryOp::And,
                left: Box::new(Expr::Binary {
                    op: BinaryOp::GtEq,
                    left: Box::new(ts_expr.clone()),
                    right: Box::new(Expr::Literal(Value::Timestamp(lo))),
                    ty: SqlType::Bool,
                }),
                right: Box::new(Expr::Binary {
                    op: BinaryOp::Lt,
                    left: Box::new(ts_expr.clone()),
                    right: Box::new(Expr::Literal(Value::Timestamp(
                        lo.saturating_add(crate::sql::value::NS_PER_DAY),
                    ))),
                    ty: SqlType::Bool,
                }),
                ty: SqlType::Bool,
            };
            scoped = Some(match scoped {
                None => range_pred,
                Some(prev) => Expr::Binary {
                    op: BinaryOp::Or,
                    left: Box::new(prev),
                    right: Box::new(range_pred),
                    ty: SqlType::Bool,
                },
            });
        }
        if let Some(scoped) = scoped {
            tail_plan.where_expr = Some(match &plan.where_expr {
                None => scoped,
                Some(existing) => Expr::Binary {
                    op: BinaryOp::And,
                    left: Box::new(existing.clone()),
                    right: Box::new(scoped),
                    ty: SqlType::Bool,
                },
            });
        }
        let (tail_rows, _, _) =
            sample_by_materialized_rows(engine, &tail_plan, sample, dict, now_ns, stats)?;
        Ok(tail_rows)
    };

    let nonnull_groups = |rows: &[Vec<Value>]| {
        rows.iter()
            .filter(|r| r.first().is_some_and(|v| !matches!(v, Value::Null)))
            .count()
    };
    let mut rows_out: Vec<Vec<Value>> = Vec::new();
    match sampleby_prefix_stop_k(plan, sample) {
        None => {
            stats.partitions_scanned += sources.len();
            stats.rows_scanned += scanned_rows;
            rows_out = match run_slices(&work) {
                Ok(r) => r,
                Err(e) => return Some(Err(e)),
            };
            if !plain_dates.is_empty() {
                match tail_rows_for(&plain_dates, stats) {
                    Ok(r) => rows_out.extend(r),
                    Err(e) => return Some(Err(e)),
                }
            }
        }
        Some(stop_k) => {
            // Walk partitions in ascending date order and stop once
            // `stop_k` non-NULL-bucket groups exist (see
            // `sampleby_prefix_stop_k`); later partitions cannot
            // contribute to the first `stop_k` ordered groups.
            // Dates run in waves (enough slice tasks to saturate the
            // pool) so the prefix scan keeps the parted kernel's
            // parallelism; a wave may overshoot the needed prefix by
            // less than one wave, never by a later partition's groups
            // ranking inside the answer.
            // Cap the wave so the prefix overshoot stays bounded on
            // many-thread hosts: 64 slice tasks already saturate
            // typical pools (4+ tasks per thread) without walking
            // far past the needed groups.
            let wave_target_slices = std::thread::available_parallelism()
                .map(|n| n.get().saturating_mul(4))
                .unwrap_or(32)
                .clamp(16, 64);
            let mut tail_rows: Vec<Vec<Value>> = Vec::new();
            let mut groups = 0usize;
            let mut processed = 0usize;
            let mut di = 0usize;
            while di < scanned_dates.len() && groups < stop_k {
                let mut wave_slices: Vec<SliceWork> = Vec::new();
                let mut wave_plain: Vec<usize> = Vec::new();
                while di < scanned_dates.len() {
                    match date_source[di] {
                        Some(si) => {
                            let (wrange, wrows) = &work_spans[si];
                            stats.rows_scanned += *wrows;
                            wave_slices.extend(work[wrange.clone()].iter().cloned());
                            processed += 1;
                        }
                        None => wave_plain.push(di),
                    }
                    di += 1;
                    // Round 3: plain-only stretches must also form
                    // waves. With no slice work the slice target is
                    // never reached, so the collector previously ran
                    // to the last date and the stop never applied on
                    // the generic path (20 per-date generic
                    // executions over the whole table where main
                    // pays one bulk execution: +2.1% on
                    // sampleby_tail). Mini-waves of 4 plain dates
                    // bound the per-execution fixed overhead while
                    // stopping within one wave of the needed prefix.
                    if wave_slices.len() >= wave_target_slices || wave_plain.len() >= 4 {
                        break;
                    }
                }
                let slice_rows = match run_slices(&wave_slices) {
                    Ok(r) => r,
                    Err(e) => return Some(Err(e)),
                };
                groups += nonnull_groups(&slice_rows);
                rows_out.extend(slice_rows);
                // Per-date generic recomputes (date-scoped so the
                // generic scan trims to that date; one bulk OR-scoped
                // call would scan the whole table). Zero-row plain
                // dates are skipped: they cannot contribute rows or
                // groups, and each generic execution's fixed overhead
                // (plan clone, partition opens) otherwise costs more
                // than the prefix saves on small/sealed tables.
                for pdi in &wave_plain {
                    processed += 1;
                    if plain_rows[*pdi] == 0 {
                        continue;
                    }
                    let rows = match tail_rows_for(&[scanned_dates[*pdi]], stats) {
                        Ok(r) => r,
                        Err(e) => return Some(Err(e)),
                    };
                    groups += nonnull_groups(&rows);
                    tail_rows.extend(rows);
                    if groups >= stop_k {
                        break;
                    }
                }
            }
            stats.partitions_scanned += processed;
            rows_out.extend(tail_rows);
        }
    }
    if handle.is_in_memory() {
        stats.columns_opened = plan
            .referenced_columns
            .iter()
            .filter_map(|&idx| plan.schema.get(idx))
            .map(|c| c.name.clone())
            .collect();
    } else {
        let mut opened: Vec<String> = Vec::new();
        for partition in &snapshots {
            for name in partition.opened_columns() {
                if !opened.contains(&name) {
                    opened.push(name);
                }
            }
        }
        stats.columns_opened = opened;
    }
    let (_, _, group_by, out_plan) = sample_synthetic_parts(plan, sample, plan.columns.len());
    Some(finish_sample_by(
        plan,
        sample,
        &group_by,
        &out_plan,
        rows_out,
        dict_ref,
        now_ns,
        stats.cancel_token(),
    ))
}

/// Streaming SAMPLE BY for the covered shape: single base table,
/// calendar alignment, sorted designated-ts partitions, no key columns
/// or one plain symbol key. Rows stream in storage order (bucket runs
/// are contiguous), accumulating per (bucket, symbol) with dense
/// per-symbol slots — no relation materialisation, no bucket column,
/// no per-row grouping hash. Anything else returns `None` (stats are
/// restored) so the caller keeps the materialised executor.
fn try_sample_by_streaming(
    engine: &crate::Engine,
    plan: &SelectPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Option<Result<ResultSet>> {
    #[cfg(feature = "fault-inject")]
    if !bars_fastpath_enabled() {
        return None;
    }
    let dict_ref: &SymSnapshot = dict.as_ref();
    let sample = plan.sample_by.as_ref()?;
    if sample.align_first
        || sample.calendar.is_some()
        || sample.offset_ns != 0
        || sample.from_wall_ns.is_some()
        || plan.source.is_some()
        || !plan.windows.is_empty()
    {
        return None;
    }
    // DISTINCT needs per-group value deduplication, which neither the
    // fused nor the per-slot streaming kernel performs; let the
    // materialised generic path handle it.
    if plan.aggregates.iter().any(|d| d.distinct) {
        return None;
    }
    // Compound arithmetic arguments are folded by the streaming typed
    // kernels on the materialised route (the per-slot loop here only
    // handles plain operand columns). Plain columns/literals keep this
    // faster path unchanged.
    if plan.aggregates.iter().any(|d| {
        d.arg.as_ref().is_some_and(|e| {
            agg_expr::shape_ok(e) && !matches!(e, Expr::Column { .. } | Expr::Literal(_))
        })
    }) {
        return None;
    }
    // Numeric Sum/Avg/Min/Max stream through generic `AggState`
    // here; decline those shapes so the materialised route runs
    // the typed coefficient kernels instead (correct either way).
    // Weighted aggregates have two operands: the per-slot streaming
    // loop is single-operand, so let the materialised route run their
    // typed two-column kernels as well.
    if plan.aggregates.iter().any(|d| {
        (matches!(
            d.func,
            AggFunc::Sum | AggFunc::Avg | AggFunc::Min | AggFunc::Max
        ) && matches!(d.arg.as_ref().map(|a| a.ty()), Some(SqlType::Numeric(_))))
            || d.func.is_weighted()
    }) {
        return None;
    }
    // Parallel segments are per-partition ranges: a bucket must be
    // contained in one day partition for groups to stay whole inside
    // a segment. Intervals that do not divide a day (e.g. 1w) can
    // span partitions — the serial scan merged those via carried
    // bucket state, segments cannot — so decline to the generic
    // path (same gate as the parted path).
    if sample.interval_ns <= 0 || crate::sql::value::NS_PER_DAY % sample.interval_ns != 0 {
        return None;
    }
    let table_name = plan.table.as_ref()?;
    let handle = match engine.lookup_table(table_name) {
        Ok(h) => h,
        Err(e) => return Some(Err(e)),
    };
    let schema = handle.schema().to_vec();
    if handle.designated_ts_index() != Some(sample.ts_idx) {
        return None;
    }
    if schema
        .get(sample.ts_idx)
        .is_some_and(|c| !c.is_timestamp_column())
    {
        return None;
    }
    // Staged rows are not in the sorted committed partitions this
    // kernel streams: decline to the generic SAMPLE BY path.
    if engine.explicit_tx_has_staged_current(handle.name()) {
        return None;
    }
    let key_idx: Option<usize> = match sample.key_cols.len() {
        0 => None,
        1 => {
            let k = sample.key_cols[0];
            if schema.get(k).map(|c| c.ty) != Some(ColumnType::Symbol) {
                return None;
            }
            Some(k)
        }
        _ => return None,
    };
    let ts_name = schema[sample.ts_idx].name.clone();

    // Snapshot stats so an abort can fall back cleanly.
    let saved_stats = stats.clone();

    let all_dates = match handle.list_dates() {
        Ok(d) => d,
        Err(e) => return Some(Err(e)),
    };
    let pruning = prune_partitions(plan, Some(sample.ts_idx), dict_ref, now_ns);
    stats.partitions_total += all_dates.len();
    if pruning.unknown_symbol {
        stats.partitions_scanned += 0;
        stats.rows_scanned += 0;
        stats.columns_opened = plan
            .referenced_columns
            .iter()
            .filter_map(|&idx| plan.schema.get(idx))
            .map(|c| c.name.clone())
            .collect();
        let (_, _, group_by, out_plan) = sample_synthetic_parts(plan, sample, plan.columns.len());
        return Some(finish_sample_by(
            plan,
            sample,
            &group_by,
            &out_plan,
            Vec::new(),
            dict_ref,
            now_ns,
            stats.cancel_token(),
        ));
    }
    let scanned_dates: Vec<Date> = all_dates
        .iter()
        .copied()
        .filter(|date| date_in_pruning(*date, &pruning))
        .collect();

    // Gather sources (sorted partitions only; checked before scanning).
    let mut snapshots: Vec<Arc<crate::Partition>> = Vec::new();
    let mut snap_rows: Vec<usize> = Vec::new();
    let mem_guard;
    let mut sources: Vec<PartitionSource<'_>> = Vec::new();
    if handle.is_in_memory() {
        mem_guard = handle.mem_guard();
        let guard = mem_guard.as_ref()?;
        for date in &scanned_dates {
            if !handle.mem_sorted_flag(*date) {
                *stats = saved_stats;
                return None;
            }
            if let Some(columns) = guard.get(date) {
                let row_count = columns
                    .first()
                    .map_or(0, super::super::catalog::MemColumn::len);
                sources.push(PartitionSource::Mem { columns, row_count });
            }
        }
    } else {
        mem_guard = None;
        for (date, snap) in scanned_dates
            .iter()
            .zip(handle.disk_snapshots_grouped(&scanned_dates))
        {
            let snap = match snap {
                Ok(s) => s,
                Err(e) => return Some(Err(e)),
            };
            let _ = date;
            match snap.partition.sorted_attr(&ts_name) {
                Ok(true) => {}
                _ => {
                    *stats = saved_stats;
                    return None;
                }
            }
            snap_rows.push(snap.row_count);
            snapshots.push(Arc::clone(&snap.partition));
        }
        for (part, &rc) in snapshots.iter().zip(snap_rows.iter()) {
            sources.push(PartitionSource::Disk {
                partition: part.as_ref(),
                row_count: rc,
                deleted: part.deleted_state().cloned(),
            });
        }
    }
    let _ = &mem_guard;
    stats.partitions_scanned += sources.len();

    // Dense per-symbol accumulator slots (slot dict_len = NULL key).
    let num_slots = match key_idx {
        Some(_) => dict_ref.len() + 1,
        None => 1,
    };
    let interval = sample.interval_ns;
    let cancel_token_stream = stats.cancel_token.clone();

    // Emit one finished row per touched slot for `bucket`. Slot state
    // reset is deferred to next activation (stamp-based, see the
    // segment loop), so flushing only reads.
    fn flush_bucket(
        rows_out: &mut Vec<Vec<Value>>,
        states: &[Option<Vec<AggState>>],
        touched: &[usize],
        bucket: i64,
        has_key: bool,
        null_slot: usize,
        dict: &SymSnapshot,
        defs: &[AggregateDef],
    ) -> Result<()> {
        for &slot in touched.iter() {
            let Some(slot_states) = states.get(slot).and_then(|s| s.as_ref()) else {
                continue;
            };
            let mut row: Vec<Value> = Vec::with_capacity(1 + slot_states.len() + 1);
            row.push(if bucket == i64::MIN {
                Value::Null
            } else {
                Value::Timestamp(bucket)
            });
            if has_key {
                if slot == null_slot {
                    row.push(Value::Null);
                } else {
                    row.push(match dict.get_str(slot as u32) {
                        Some(s) => Value::Text(s.to_string()),
                        None => Value::Null,
                    });
                }
            }
            for (st, def) in slot_states.iter().zip(defs.iter()) {
                row.push(finalize_agg(st, def, dict)?);
            }
            rows_out.push(row);
        }
        Ok(())
    }

    #[inline]
    fn bucket_of_ts(ts: i64, interval: i64) -> i64 {
        if ts == i64::MIN {
            i64::MIN
        } else {
            bucket_start_ns(ts, interval, 0)
        }
    }

    // Pre-pass (serial, stats exactly as the old scan): per-source
    // ts/key slices and the pruned row range. Bail-outs restore stats.
    if let Err(e) = stats.check_cancel() {
        return Some(Err(e));
    }
    struct SourceInfo<'a> {
        ts_all: &'a [i64],
        key_all: Option<&'a [u32]>,
        range: std::ops::Range<usize>,
    }
    let mut infos: Vec<SourceInfo<'_>> = Vec::with_capacity(sources.len());
    for source in &sources {
        let ts_all: &[i64] = match source.column_slice(&schema, sample.ts_idx) {
            Ok(ColumnSlice::Timestamp(v)) => v,
            _ => {
                *stats = saved_stats;
                return None;
            }
        };
        let rows_total = source.row_count();
        let range: std::ops::Range<usize> = if pruning.lo.is_some() || pruning.hi.is_some() {
            let r = crate::attributes::binary_search_range(
                ts_all,
                pruning.lo.unwrap_or(i64::MIN),
                pruning.hi.unwrap_or(i64::MAX),
            );
            if r.len() < rows_total {
                stats.rows_skipped_by_ts_search += (rows_total - r.len()) as u64;
            }
            r
        } else {
            0..rows_total
        };
        stats.rows_scanned += range.len() as u64;
        let key_all: Option<&[u32]> = match key_idx {
            Some(k) => match source.column_slice(&schema, k) {
                Ok(ColumnSlice::Symbol(v)) => Some(v),
                _ => {
                    *stats = saved_stats;
                    return None;
                }
            },
            None => None,
        };
        infos.push(SourceInfo {
            ts_all,
            key_all,
            range,
        });
    }

    // Segment planning (perf-queries Q9all plain-layout parallelism):
    // each source range is cut into pieces whose interior boundaries
    // snap forward to the end of the boundary row's bucket, so every
    // (bucket, symbol) group lies wholly inside one segment and sees
    // its rows in exactly the serial scan order (bit-identical float
    // and first/last semantics). A huge dictionary keeps one segment
    // per source, bounding per-segment slot-state allocation.
    struct Segment {
        source_idx: usize,
        range: std::ops::Range<usize>,
    }
    let total_rows: usize = infos.iter().map(|i| i.range.len()).sum();
    let threads = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let target_total: usize = (total_rows / CHUNK_ROWS).clamp(1, 96).max(threads.min(96));
    let single_per_source = num_slots > 65_536;
    let mut segments: Vec<Segment> = Vec::new();
    for (si, info) in infos.iter().enumerate() {
        let src_len = info.range.len();
        if src_len == 0 {
            continue;
        }
        let pieces = if single_per_source {
            1
        } else {
            (target_total.saturating_mul(src_len) / total_rows.max(1))
                .max(1)
                .min(src_len)
        };
        let mut bounds: Vec<usize> = vec![info.range.start];
        if pieces > 1 {
            let approx = src_len.div_ceil(pieces);
            let mut b = info.range.start + approx;
            while b < info.range.end {
                let prev_bucket = bucket_of_ts(info.ts_all[b - 1], interval);
                let mut nb = b;
                while nb < info.range.end && bucket_of_ts(info.ts_all[nb], interval) == prev_bucket
                {
                    nb += 1;
                }
                if nb < info.range.end {
                    bounds.push(nb);
                }
                if nb >= info.range.end {
                    break;
                }
                b = nb + approx;
            }
        }
        bounds.push(info.range.end);
        for w in bounds.windows(2) {
            if w[1] > w[0] {
                segments.push(Segment {
                    source_idx: si,
                    range: w[0]..w[1],
                });
            }
        }
    }

    // Parallel segment scan. Each segment runs the old serial loop
    // verbatim over its range (chunking, mask, arg evaluation, bucket
    // caching, decline conditions); outcomes are collected in segment
    // order, so the first decline/error in scan order decides the
    // result exactly as the serial loop did, and concatenated rows
    // are byte-identical to the serial emission order. Slot states
    // are stamp-activated and reset in place on activation, avoiding
    // a Vec<AggState> alloc/drop per (bucket, symbol).
    let stmt_ctx = super::super::stmt_context::StmtContext::capture();
    let outcomes: Vec<Result<Option<Vec<Vec<Value>>>>> = segments
        .par_iter()
        .map(|seg| -> Result<Option<Vec<Vec<Value>>>> {
            let _ctx_guard = stmt_ctx.enter();
            check_token(cancel_token_stream.as_deref())?;
            let source = &sources[seg.source_idx];
            let info = &infos[seg.source_idx];
            let ts_all = info.ts_all;
            let key_all = info.key_all;
            let defs = &plan.aggregates;
            let mut slots: Vec<Option<Vec<AggState>>> = (0..num_slots).map(|_| None).collect();
            let mut stamps: Vec<u32> = vec![0; num_slots];
            let mut cur_stamp: u32 = 1;
            let mut touched: Vec<usize> = Vec::new();
            let mut rows_out: Vec<Vec<Value>> = Vec::new();
            let mut cur_bucket: Option<i64> = None;
            let mut cur_next: i64 = i64::MIN;
            let mut start = seg.range.start;
            while start < seg.range.end {
                check_token(cancel_token_stream.as_deref())?;
                let end = (start + CHUNK_ROWS).min(seg.range.end);
                let chunk = make_chunk(plan, source, start..end, dict_ref, now_ns)?;
                let mask = where_mask(plan.where_expr.as_ref(), &chunk)?;
                let mut arg_vecs: Vec<Vec<Option<Vector<'_>>>> = Vec::with_capacity(defs.len());
                for def in defs.iter() {
                    let mut vectors = Vec::with_capacity(1 + def.extra_args.len());
                    match &def.arg {
                        Some(a) => vectors.push(Some(eval_expr_for_rows(a, &chunk, &|i| {
                            mask.get(i).copied().unwrap_or(false)
                        })?)),
                        None => vectors.push(None),
                    }
                    for extra in &def.extra_args {
                        vectors.push(Some(eval_expr_for_rows(extra, &chunk, &|i| {
                            mask.get(i).copied().unwrap_or(false)
                        })?));
                    }
                    arg_vecs.push(vectors);
                }
                let ts_sub = ts_all.get(start..end).unwrap_or(&[]);
                let key_sub: &[u32] = match key_all {
                    Some(v) => v.get(start..end).unwrap_or(&[]),
                    None => &[],
                };
                for (i, &keep) in mask.iter().enumerate().take(chunk.len) {
                    if !keep {
                        continue;
                    }
                    let ts = ts_sub.get(i).copied().unwrap_or(i64::MIN);
                    let bucket = if ts == i64::MIN {
                        i64::MIN
                    } else if let Some(cb) = cur_bucket {
                        if ts >= cb && ts < cur_next {
                            cb
                        } else {
                            bucket_start_ns(ts, interval, 0)
                        }
                    } else {
                        bucket_start_ns(ts, interval, 0)
                    };
                    if Some(bucket) != cur_bucket {
                        if let Some(cb) = cur_bucket {
                            if bucket < cb {
                                return Ok(None);
                            }
                            flush_bucket(
                                &mut rows_out,
                                &slots,
                                &touched,
                                cb,
                                key_idx.is_some(),
                                num_slots - 1,
                                dict_ref,
                                defs,
                            )?;
                            touched.clear();
                            cur_stamp += 1;
                            if cur_stamp == u32::MAX {
                                for s in stamps.iter_mut() {
                                    *s = 0;
                                }
                                cur_stamp = 1;
                            }
                        }
                        cur_bucket = Some(bucket);
                        cur_next = bucket.saturating_add(interval);
                    }
                    let slot = match key_idx {
                        None => 0,
                        Some(_) => {
                            let id = key_sub.get(i).copied().unwrap_or(SYMBOL_NULL);
                            if id == SYMBOL_NULL {
                                num_slots - 1
                            } else if (id as usize) < num_slots - 1 {
                                id as usize
                            } else {
                                return Ok(None);
                            }
                        }
                    };
                    if stamps[slot] != cur_stamp {
                        stamps[slot] = cur_stamp;
                        if slots[slot].is_none() {
                            slots[slot] = Some(defs.iter().map(fresh_agg_state).collect());
                        } else if let Some(existing) = slots[slot].as_mut() {
                            for (st, def) in existing.iter_mut().zip(defs.iter()) {
                                *st = fresh_agg_state(def);
                            }
                        }
                        touched.push(slot);
                    }
                    if let Some(slot_states) = slots[slot].as_mut() {
                        for (j, def) in defs.iter().enumerate() {
                            let mut owned: [Option<Value>; 2] = [None, None];
                            if let Some(vectors) = arg_vecs.get(j) {
                                for (k, vector) in vectors.iter().enumerate().take(2) {
                                    owned[k] = vector.as_ref().map(|v| v.get_value(i, dict_ref));
                                }
                            }
                            let args = [owned[0].as_ref(), owned[1].as_ref()];
                            if let Some(state) = slot_states.get_mut(j) {
                                // SAMPLE BY path: inline ORDER BY collecting
                                // aggregates are not expanded here; the
                                // generic GROUP BY path carries their keys.
                                // Partitions here are sorted-checked, so
                                // scan order is timestamp order and the
                                // positional (None ord) first/last is exact.
                                update_agg(state, def, &args, &[], dict_ref, None)?;
                            }
                        }
                    }
                }
                start = end;
            }
            if let Some(cb) = cur_bucket {
                flush_bucket(
                    &mut rows_out,
                    &slots,
                    &touched,
                    cb,
                    key_idx.is_some(),
                    num_slots - 1,
                    dict_ref,
                    defs,
                )?;
            }
            Ok(Some(rows_out))
        })
        .collect();
    let mut rows_out: Vec<Vec<Value>> = Vec::new();
    for outcome in outcomes {
        match outcome {
            Err(e) => return Some(Err(e)),
            Ok(None) => {
                *stats = saved_stats;
                return None;
            }
            Ok(Some(mut seg_rows)) => rows_out.append(&mut seg_rows),
        }
    }

    // Column-opened evidence.
    if handle.is_in_memory() {
        stats.columns_opened = plan
            .referenced_columns
            .iter()
            .filter_map(|&idx| plan.schema.get(idx))
            .map(|c| c.name.clone())
            .collect();
    } else {
        let mut opened: Vec<String> = Vec::new();
        for source in &sources {
            for name in source.opened_columns() {
                if !opened.contains(&name) {
                    opened.push(name);
                }
            }
        }
        stats.columns_opened = opened;
    }

    let (_, _, group_by, out_plan) = sample_synthetic_parts(plan, sample, plan.columns.len());
    Some(finish_sample_by(
        plan,
        sample,
        &group_by,
        &out_plan,
        rows_out,
        dict_ref,
        now_ns,
        stats.cancel_token(),
    ))
}

/// Materialised SAMPLE BY rows in the intermediate [bucket, key..., aggs...]
/// shape. Shared by the normal finish path and by the hybrid merge for an
/// unsealed tail, so both compute aggregates in exactly the same order.
fn sample_by_materialized_rows(
    engine: &crate::Engine,
    plan: &SelectPlan,
    sample: &SamplePlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<(Vec<Vec<Value>>, Vec<Expr>, SelectPlan)> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    let mut rel = materialize_base_relation(engine, plan, dict, now_ns, stats)?;

    // Per-row timestamp / key values from the materialised base.
    let ts_vals: Vec<Option<i64>> = (0..rel.len)
        .map(|i| match rel.cols.get(sample.ts_idx) {
            Some(RelCol::Timestamp(v)) => match v.get(i).copied() {
                Some(ns) if ns != i64::MIN => Some(ns),
                _ => None,
            },
            Some(c) => value_to_ts(&relcol_get_value(c, i, dict_ref)),
            None => None,
        })
        .collect();
    // Bucket anchors for ALIGN TO FIRST OBSERVATION: per key group, the
    // minimum observed timestamp.
    let mut anchors: HashMap<Vec<KeyVal>, i64> = HashMap::new();
    if sample.align_first {
        for (i, ts_opt) in ts_vals.iter().copied().enumerate() {
            if i & (CHUNK_ROWS - 1) == 0 {
                stats.check_cancel()?;
            }
            if let Some(ts) = ts_opt {
                let key: Vec<KeyVal> = sample
                    .key_cols
                    .iter()
                    .map(|&ci| match rel.cols.get(ci) {
                        Some(c) => asof_key_val(&relcol_get_value(c, i, dict_ref)),
                        None => KeyVal::Null,
                    })
                    .collect();
                anchors
                    .entry(key)
                    .and_modify(|cur| *cur = (*cur).min(ts))
                    .or_insert(ts);
            }
        }
    }
    let sample_zone = sample
        .zone
        .as_deref()
        .and_then(|n| crate::sql::tz::parse_zone(n).ok());
    // Plain fixed-width shapes keep the exact pre-calendar per-row
    // labelling below (no per-row grid dispatch), so their speed is
    // unchanged; only calendar/offset/FROM shapes take the generic
    // wall-space label path.
    let plain_fixed =
        sample.calendar.is_none() && sample.offset_ns == 0 && sample.from_wall_ns.is_none();
    let mut buckets: Vec<i64> = Vec::with_capacity(rel.len);
    for (i, ts_opt) in ts_vals.iter().copied().enumerate() {
        if i & (CHUNK_ROWS - 1) == 0 {
            stats.check_cancel()?;
        }
        match ts_opt {
            None => buckets.push(i64::MIN),
            Some(ts) => {
                let anchor = if sample.align_first {
                    let key: Vec<KeyVal> = sample
                        .key_cols
                        .iter()
                        .map(|&ci| match rel.cols.get(ci) {
                            Some(c) => asof_key_val(&relcol_get_value(c, i, dict_ref)),
                            None => KeyVal::Null,
                        })
                        .collect();
                    anchors.get(&key).copied().unwrap_or(ts)
                } else {
                    0
                };
                // ALIGN TO FIRST OBSERVATION with a zone buckets in
                // absolute instant space from the anchor instant
                // (the non-zoned align-first rule): a wall-space
                // grid mis-buckets rows after a spring-forward gap
                // (defect #7). Plain fixed shapes keep the original
                // match; calendar / offset / FROM shapes take
                // `sample_bucket_label`'s wall-space grids.
                if plain_fixed {
                    buckets.push(match sample_zone.as_ref() {
                        Some(_) if sample.align_first => {
                            bucket_start_ns(ts, sample.interval_ns, anchor)
                        }
                        Some(zone) => {
                            let wall = zone.utc_to_wall(ts);
                            wall_label_to_instant(
                                Some(zone),
                                bucket_start_ns(wall, sample.interval_ns, 0),
                                ts,
                            )
                        }
                        None => bucket_start_ns(ts, sample.interval_ns, anchor),
                    });
                } else {
                    buckets.push(sample_bucket_label(
                        sample,
                        sample_zone.as_ref(),
                        ts,
                        anchor,
                    ));
                }
            }
        }
    }
    let bucket_idx = rel.cols.len();
    rel.cols.push(RelCol::Timestamp(buckets));

    let (ts_name, _bucket_expr, group_by, out_plan) =
        sample_synthetic_parts(plan, sample, bucket_idx);

    // Synthetic identity plan: [group keys..., aggregates...], HAVING
    // applied by finalize before FILL (observed groups only).
    let mut synthetic = out_plan.clone();
    synthetic.projection = group_by
        .iter()
        .enumerate()
        .map(|(i, e)| ProjectionItem {
            expr: e.clone(),
            name: if i == 0 {
                ts_name.clone()
            } else {
                format!("__key_{i}")
            },
        })
        .collect();
    for (id, def) in plan.aggregates.iter().enumerate() {
        synthetic.projection.push(ProjectionItem {
            expr: Expr::Aggregate { id, ty: def.ty },
            name: format!("__agg_{id}"),
        });
    }
    synthetic.order_by = Vec::new();
    synthetic.distinct = false;
    synthetic.limit = None;
    synthetic.offset = 0;
    synthetic.is_aggregate = true;

    let rs = run_plan_over_relation(&synthetic, &rel, dict, now_ns, stats.cancel_token())?;
    Ok((rs.rows(), group_by, out_plan))
}

/// Dense, partition-parallel keyless SAMPLE BY fast path.
///
/// Every scanned day partition owns a disjoint range of bucket labels
/// (the interval divides a day), so each partition can bucket its rows
/// independently into dense slot arrays and emit rows in bucket order;
/// no cross-partition merge is needed and the result is identical to
/// the serial BTreeMap/AggState kernel for the supported aggregate
/// set (Count/First/Last/Min/Max over plain numeric/timestamp
/// columns, no WHERE). First/Last track the winning (timestamp,
/// storage) key per bucket (issue #313), so they answer by
/// timestamp order with storage tie-breaking exactly like every
/// other SAMPLE BY kernel.
/// Cancellation is checked every
/// `CHUNK_ROWS` rows in each partition. Returns `None` for anything
/// outside the covered shape so the serial kernel keeps ownership.
fn try_sample_by_nokey_dense_rows(
    plan: &SelectPlan,
    schema: &[ColumnDef],
    sources: &[PartitionSource<'_>],
    dates: &[Date],
    sample: &SamplePlan,
    cancel: Option<&CancelToken>,
) -> Option<Result<Vec<Vec<Value>>>> {
    if plan.where_expr.is_some() || sources.len() != dates.len() || sources.is_empty() {
        return None;
    }
    let interval = sample.interval_ns;
    if interval <= 0 || crate::sql::value::NS_PER_DAY % interval != 0 {
        return None;
    }
    let plans = nk_plan(plan, schema)?;
    let nb_u64 = crate::sql::value::NS_PER_DAY / interval;
    if nb_u64 <= 0 || nb_u64 > 4_000_000 {
        return None;
    }
    let nb = nb_u64 as usize;
    let slots = nb.checked_add(1)?;
    if slots.checked_mul(plans.len())? > 32_000_000 {
        return None;
    }
    for date in dates {
        if day_start_ns(*date).rem_euclid(interval) != 0 {
            return None;
        }
    }
    if let Err(e) = check_token(cancel) {
        return Some(Err(e));
    }
    // Charge the dense slot arrays to the statement budget
    // (MED-1): per partition, `slots` present bytes plus one
    // 8-byte slot per accumulator (count u64 / f64 / i64 lanes).
    // Captured here because rayon workers carry no thread-local
    // guard; an over-limit charge fails the statement with 53200
    // instead of silently allocating past the configured bound.
    let mem = crate::sql::mem_budget::current();
    // First/last winners also carry their best timestamp per slot
    // (issue #313), one extra i64 lane per first/last plan.
    let fl_lanes = plans
        .iter()
        .filter(|p| matches!(p, NkAggPlan::First(..) | NkAggPlan::Last(..)))
        .count() as u64;
    let per_part_bytes: u64 = (slots as u64)
        .saturating_mul(1u64.saturating_add(8u64.saturating_mul((plans.len() as u64) + fl_lanes)));
    let per_part: Vec<Result<Option<Vec<Vec<Value>>>>> = dates
        .par_iter()
        .zip(sources.par_iter())
        .map(|(date, source)| -> Result<Option<Vec<Vec<Value>>>> {
            check_token(cancel)?;
            if let Some(m) = &mem {
                m.charge(per_part_bytes)?;
            }
            let date = *date;
            let nrows = source.row_count();
            let ts_all: &[i64] = match source.column_slice(schema, sample.ts_idx) {
                Ok(ColumnSlice::Timestamp(v)) => v,
                _ => return Ok(None),
            };
            if ts_all.len() < nrows {
                return Ok(None);
            }
            let mut cols: Vec<Option<NkCol<'_>>> = Vec::with_capacity(plans.len());
            for p in &plans {
                if let Some((idx, kind)) = p.arg() {
                    let slice = match source.column_slice(schema, idx) {
                        Ok(s) => s,
                        Err(_) => return Ok(None),
                    };
                    if slice.len() < nrows {
                        return Ok(None);
                    }
                    let col = match nk_col(slice, kind) {
                        Some(c) => c,
                        None => return Ok(None),
                    };
                    cols.push(Some(col));
                } else {
                    cols.push(None);
                }
            }
            let day_start = day_start_ns(date);
            let mut present = vec![0u8; slots];
            // Positional first pass over the partition. If the scan
            // turns out to be out of timestamp order and the query
            // carries first/last, redo once in comparison mode
            // (issue #313); in-order partitions never pay for the
            // per-row best-timestamp tracking.
            let mut compare_mode = false;
            let mut accs: Vec<NkAcc>;
            let mut fl_best: Vec<Option<Vec<i64>>>;
            // Per-slot "a first/last candidate row was seen" flags
            // (issue #293): the accumulator sentinel (NaN / i64::MIN)
            // doubles as the NULL value, so positional mode needs
            // this to keep a NULL extremal row instead of letting a
            // later non-NULL row win.
            let mut fl_seen: Vec<Vec<u8>>;
            'nk_pass: loop {
                accs = plans
                    .iter()
                    .map(|p| match p {
                        NkAggPlan::CountStar | NkAggPlan::CountArg(..) => NkAcc::C(vec![0; slots]),
                        NkAggPlan::First(_, k)
                        | NkAggPlan::Last(_, k)
                        | NkAggPlan::Min(_, k)
                        | NkAggPlan::Max(_, k) => match k {
                            NkColKind::F64 | NkColKind::F32 => NkAcc::F(vec![f64::NAN; slots]),
                            _ => NkAcc::I(vec![i64::MIN; slots]),
                        },
                    })
                    .collect();
                // Winning timestamp per slot for first/last, allocated
                // only in comparison mode (rows are visited in storage
                // order, so equal timestamps keep the earliest-stored
                // for first and take the latest-stored for last via the
                // `<` / `>=` comparisons below).
                fl_best = if compare_mode {
                    plans
                        .iter()
                        .map(|p| match p {
                            NkAggPlan::First(..) => Some(vec![i64::MAX; slots]),
                            NkAggPlan::Last(..) => Some(vec![i64::MIN; slots]),
                            _ => None,
                        })
                        .collect()
                } else {
                    Vec::new()
                };
                fl_seen = plans
                    .iter()
                    .map(|p| match p {
                        NkAggPlan::First(..) => vec![0u8; slots],
                        _ => Vec::new(),
                    })
                    .collect();
                let mut sorted_seen = true;
                let mut prev_ts = i64::MIN;
                for (i, &ts) in ts_all.iter().take(nrows).enumerate() {
                    if i & (CHUNK_ROWS - 1) == 0 {
                        check_token(cancel)?;
                    }
                    // NULL timestamps all share the i64::MIN bucket across
                    // partitions; leave that rare shape to the serial
                    // kernel which merges it globally.
                    if ts == i64::MIN {
                        return Ok(None);
                    }
                    if ts < prev_ts {
                        sorted_seen = false;
                    }
                    prev_ts = ts;
                    let delta = match ts.checked_sub(day_start) {
                        Some(d) => d,
                        None => return Ok(None),
                    };
                    if !(0..crate::sql::value::NS_PER_DAY).contains(&delta) {
                        return Ok(None);
                    }
                    let bidx = (delta / interval) as usize;
                    present[bidx] = 1;
                    for (pi, acc) in accs.iter_mut().enumerate() {
                        match (plans[pi], acc) {
                            (NkAggPlan::CountStar, NkAcc::C(c)) => c[bidx] += 1,
                            (NkAggPlan::CountArg(_, _), NkAcc::C(c)) => {
                                let Some(col) = cols[pi].as_ref() else {
                                    return Ok(None);
                                };
                                if nk_present(col, i) {
                                    c[bidx] += 1;
                                }
                            }
                            (NkAggPlan::First(_, _), NkAcc::F(a)) => {
                                let Some(col) = cols[pi].as_ref() else {
                                    return Ok(None);
                                };
                                // Candidate rows count even when the
                                // value is NULL (#293): nk_f None is
                                // stored as the NaN sentinel.
                                let x = nk_f(col, i).unwrap_or(f64::NAN);
                                if compare_mode {
                                    let best = fl_best[pi].as_mut().expect("first best ts");
                                    if ts < best[bidx] {
                                        a[bidx] = x;
                                        best[bidx] = ts;
                                    }
                                } else if fl_seen[pi][bidx] == 0 {
                                    a[bidx] = x;
                                    fl_seen[pi][bidx] = 1;
                                }
                            }
                            (NkAggPlan::First(_, _), NkAcc::I(a)) => {
                                let Some(col) = cols[pi].as_ref() else {
                                    return Ok(None);
                                };
                                let x = nk_i(col, i).unwrap_or(i64::MIN);
                                if compare_mode {
                                    let best = fl_best[pi].as_mut().expect("first best ts");
                                    if ts < best[bidx] {
                                        a[bidx] = x;
                                        best[bidx] = ts;
                                    }
                                } else if fl_seen[pi][bidx] == 0 {
                                    a[bidx] = x;
                                    fl_seen[pi][bidx] = 1;
                                }
                            }
                            (NkAggPlan::Last(_, _), NkAcc::F(a)) => {
                                let Some(col) = cols[pi].as_ref() else {
                                    return Ok(None);
                                };
                                let x = nk_f(col, i).unwrap_or(f64::NAN);
                                if compare_mode {
                                    let best = fl_best[pi].as_mut().expect("last best ts");
                                    if ts >= best[bidx] {
                                        a[bidx] = x;
                                        best[bidx] = ts;
                                    }
                                } else {
                                    a[bidx] = x;
                                }
                            }
                            (NkAggPlan::Last(_, _), NkAcc::I(a)) => {
                                let Some(col) = cols[pi].as_ref() else {
                                    return Ok(None);
                                };
                                let x = nk_i(col, i).unwrap_or(i64::MIN);
                                if compare_mode {
                                    let best = fl_best[pi].as_mut().expect("last best ts");
                                    if ts >= best[bidx] {
                                        a[bidx] = x;
                                        best[bidx] = ts;
                                    }
                                } else {
                                    a[bidx] = x;
                                }
                            }
                            (NkAggPlan::Min(_, _), NkAcc::F(a)) => {
                                let Some(col) = cols[pi].as_ref() else {
                                    return Ok(None);
                                };
                                if let Some(x) = nk_f(col, i) {
                                    let cur = a[bidx];
                                    if cur.is_nan() || x < cur {
                                        a[bidx] = x;
                                    }
                                }
                            }
                            (NkAggPlan::Min(_, _), NkAcc::I(a)) => {
                                let Some(col) = cols[pi].as_ref() else {
                                    return Ok(None);
                                };
                                if let Some(x) = nk_i(col, i) {
                                    let cur = a[bidx];
                                    if cur == i64::MIN || x < cur {
                                        a[bidx] = x;
                                    }
                                }
                            }
                            (NkAggPlan::Max(_, _), NkAcc::F(a)) => {
                                let Some(col) = cols[pi].as_ref() else {
                                    return Ok(None);
                                };
                                if let Some(x) = nk_f(col, i) {
                                    let cur = a[bidx];
                                    if cur.is_nan() || x > cur {
                                        a[bidx] = x;
                                    }
                                }
                            }
                            (NkAggPlan::Max(_, _), NkAcc::I(a)) => {
                                let Some(col) = cols[pi].as_ref() else {
                                    return Ok(None);
                                };
                                if let Some(x) = nk_i(col, i) {
                                    let cur = a[bidx];
                                    if cur == i64::MIN || x > cur {
                                        a[bidx] = x;
                                    }
                                }
                            }
                            _ => return Ok(None),
                        }
                    }
                }
                if sorted_seen || compare_mode || fl_lanes == 0 {
                    break 'nk_pass;
                }
                // Out-of-order partition with first/last aggregates:
                // redo this partition comparing (ts, storage) keys.
                compare_mode = true;
                present.fill(0);
            }
            let mut count = 0usize;
            for &p in present.iter() {
                count += usize::from(p != 0);
            }
            // Charge the materialised output rows (bucket + one
            // Value per aggregate, with Vec overhead) like other
            // retained result structures (MED-1).
            if let Some(m) = &mem {
                m.charge(
                    (count as u64)
                        .saturating_mul((plans.len() as u64).saturating_add(1))
                        .saturating_mul(48),
                )?;
            }
            let mut rows: Vec<Vec<Value>> = Vec::with_capacity(count);
            if present[nb] != 0 {
                let mut row = Vec::with_capacity(1 + plans.len());
                row.push(Value::Null);
                for (pi, acc) in accs.iter().enumerate() {
                    row.push(nk_finalize(plans[pi], acc, nb));
                }
                rows.push(row);
            }
            for (bidx, &p) in present.iter().enumerate().take(nb) {
                if bidx & (CHUNK_ROWS - 1) == 0 {
                    check_token(cancel)?;
                }
                if p == 0 {
                    continue;
                }
                let mut row = Vec::with_capacity(1 + plans.len());
                row.push(Value::Timestamp(day_start + (bidx as i64) * interval));
                for (pi, acc) in accs.iter().enumerate() {
                    row.push(nk_finalize(plans[pi], acc, bidx));
                }
                rows.push(row);
            }
            Ok(Some(rows))
        })
        .collect();
    let mut out: Vec<Vec<Value>> = Vec::new();
    for res in per_part {
        match res {
            Err(e) => return Some(Err(e)),
            Ok(None) => return None,
            Ok(Some(rows)) => out.extend(rows),
        }
    }
    Some(Ok(out))
}

/// Keyless bucket kernel for clustered (symbol-partitioned) tables.
///
/// `try_sample_by_parted` needs a single symbol key and
/// `try_sample_by_streaming` needs globally ts-sorted partitions, so a
/// plain `GROUP BY date_trunc('hour', ts)` over symbol-clustered data
/// would otherwise materialise the entire relation. This kernel scans the
/// sealed partitions directly in storage order and accumulates into a
/// small `BTreeMap` keyed by bucket index. Rows are visited in exactly the
/// same order as the generic GROUP BY executor (partition order, then
/// storage row order), using the same `AggState`/`update_agg` accumulators,
/// so results -- including FIRST/LAST and compensated float sums -- are
/// bit-identical to the generic path. Anything it cannot prove equivalent
/// returns `None` and leaves the generic path untouched.
fn try_sample_by_parted_nokey(
    engine: &crate::Engine,
    plan: &SelectPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Option<Result<ResultSet>> {
    #[cfg(feature = "fault-inject")]
    if !bars_fastpath_enabled() {
        return None;
    }
    let dict_ref: &SymSnapshot = dict.as_ref();
    let sample = plan.sample_by.as_ref()?;
    if !sample.key_cols.is_empty()
        || sample.align_first
        || sample.calendar.is_some()
        || sample.offset_ns != 0
        || sample.from_wall_ns.is_some()
        || plan.source.is_some()
        || !plan.windows.is_empty()
        || !matches!(sample.fill, FillSpec::None)
        || plan.aggregates.is_empty()
    {
        return None;
    }
    if sample.interval_ns <= 0 || crate::sql::value::NS_PER_DAY % sample.interval_ns != 0 {
        return None;
    }
    // Plain column (or count(*)) aggregates over built-in types only.
    if plan.aggregates.iter().any(|d| {
        d.distinct
            || !d.extra_args.is_empty()
            || !matches!(
                d.func,
                AggFunc::Count
                    | AggFunc::Sum
                    | AggFunc::Avg
                    | AggFunc::Min
                    | AggFunc::Max
                    | AggFunc::First
                    | AggFunc::Last
            )
            || !matches!(&d.arg, None | Some(Expr::Column { .. }))
    }) {
        return None;
    }
    let table = plan.table.as_ref()?;
    let handle = match engine.lookup_table(table) {
        Ok(h) => h,
        Err(e) => return Some(Err(e)),
    };
    // In-memory tables and staged overlay rows have no sealed snapshot
    // this kernel can trust; the generic path handles both.
    if handle.is_in_memory() || engine.explicit_tx_has_staged_current(handle.name()) {
        return None;
    }
    if handle.designated_ts_index() != Some(sample.ts_idx) {
        return None;
    }
    let schema = handle.schema().to_vec();
    // Defense in depth: a direct UTC bucket scan is only equivalent for
    // plain TIMESTAMP. TIMESTAMPTZ needs zone-aware truncation and the
    // timestamptz result type, which this kernel cannot produce.
    if !schema
        .get(sample.ts_idx)
        .is_some_and(|c| c.is_timestamp_column() && !c.is_timestamptz())
    {
        return None;
    }
    let saved_stats = stats.clone();
    let all_dates = match handle.list_dates() {
        Ok(d) => d,
        Err(e) => return Some(Err(e)),
    };
    let pruning = prune_partitions(plan, Some(sample.ts_idx), dict_ref, now_ns);
    // An unresolved symbol in WHERE makes the correct result empty; that
    // case is decided by the generic path, not by a direct column scan.
    if pruning.unknown_symbol {
        *stats = saved_stats;
        return None;
    }
    let scanned_dates: Vec<Date> = all_dates
        .iter()
        .copied()
        .filter(|date| date_in_pruning(*date, &pruning))
        .collect();
    let mut sources: Vec<PartitionSource<'_>> = Vec::new();
    // Keep the partitions alive for the whole scan: `PartitionSource`
    // borrows them, while `disk_snapshots_grouped` yields owned handles.
    let mut snapshots: Vec<Arc<crate::Partition>> = Vec::new();
    let mut snap_rows: Vec<usize> = Vec::new();
    for snap in handle.disk_snapshots_grouped(&scanned_dates) {
        let snap = match snap {
            Ok(s) => s,
            Err(e) => return Some(Err(e)),
        };
        // Tombstones are applied by the generic path's mask, which this
        // direct column scan does not consult.
        if snap
            .partition
            .deleted_state()
            .is_some_and(|d| d.any_deleted_in(0..snap.row_count))
        {
            *stats = saved_stats;
            return None;
        }
        snap_rows.push(snap.row_count);
        snapshots.push(Arc::clone(&snap.partition));
    }
    for (part, &rc) in snapshots.iter().zip(snap_rows.iter()) {
        sources.push(PartitionSource::Disk {
            partition: part.as_ref(),
            row_count: rc,
            deleted: part.deleted_state().cloned(),
        });
    }
    if sources.is_empty() {
        *stats = saved_stats;
        return None;
    }

    let dense_rows = try_sample_by_nokey_dense_rows(
        plan,
        &schema,
        &sources,
        &scanned_dates,
        sample,
        stats.cancel_token(),
    );

    let run = || -> Result<Vec<Vec<Value>>> {
        let mut grouped: std::collections::BTreeMap<i64, Vec<AggState>> =
            std::collections::BTreeMap::new();
        let defs = &plan.aggregates;
        // Global storage sequence across sources, for first/last
        // tie-breaking (issue #313).
        let mut seq_base: u64 = 0;
        for source in &sources {
            let ts_all: &[i64] = match source.column_slice(&schema, sample.ts_idx) {
                Ok(ColumnSlice::Timestamp(v)) => v,
                _ => return Err(internal_err("keyless sample: designated ts unavailable")),
            };
            let mut start = 0usize;
            while start < source.row_count() {
                stats.check_cancel()?;
                let end = (start + CHUNK_ROWS).min(source.row_count());
                let chunk = make_chunk(plan, source, start..end, dict_ref, now_ns)?;
                let mask = where_mask(plan.where_expr.as_ref(), &chunk)?;
                let mut arg_vecs: Vec<Option<Vector<'_>>> = Vec::with_capacity(defs.len());
                for def in defs.iter() {
                    match &def.arg {
                        Some(a) => arg_vecs.push(Some(eval_expr(a, &chunk)?)),
                        None => arg_vecs.push(None),
                    }
                }
                for i in 0..chunk.len {
                    if !mask.get(i).copied().unwrap_or(false) {
                        continue;
                    }
                    let ts = ts_all.get(start + i).copied().unwrap_or(i64::MIN);
                    let bucket = if ts == i64::MIN {
                        i64::MIN
                    } else {
                        bucket_start_ns(ts, sample.interval_ns, 0)
                    };
                    let states = grouped
                        .entry(bucket)
                        .or_insert_with(|| defs.iter().map(fresh_agg_state).collect());
                    for (j, def) in defs.iter().enumerate() {
                        let mut owned: [Option<Value>; 2] = [None, None];
                        if let Some(v) = arg_vecs.get(j) {
                            if let Some(vector) = v.as_ref() {
                                owned[0] = Some(vector.get_value(i, dict_ref));
                            }
                        }
                        let args = [owned[0].as_ref(), owned[1].as_ref()];
                        if let Some(state) = states.get_mut(j) {
                            update_agg(
                                state,
                                def,
                                &args,
                                &[],
                                dict_ref,
                                Some((ts, seq_base + (start + i) as u64)),
                            )?;
                        }
                    }
                }
                start = end;
            }
            seq_base += source.row_count() as u64;
        }
        let mut rows: Vec<Vec<Value>> = Vec::with_capacity(grouped.len());
        for (bucket, states) in grouped {
            let mut row: Vec<Value> = Vec::with_capacity(1 + states.len());
            row.push(if bucket == i64::MIN {
                Value::Null
            } else {
                Value::Timestamp(bucket)
            });
            for (state, def) in states.iter().zip(defs.iter()) {
                row.push(finalize_agg(state, def, dict_ref)?);
            }
            rows.push(row);
        }
        Ok(rows)
    };

    let rows_out = match dense_rows {
        Some(Ok(rows)) => rows,
        Some(Err(e)) => return Some(Err(e)),
        None => match run() {
            Ok(r) => r,
            Err(e) => return Some(Err(e)),
        },
    };
    stats.partitions_total += all_dates.len();
    stats.partitions_scanned += sources.len();
    if handle.is_in_memory() {
        stats.columns_opened = plan
            .referenced_columns
            .iter()
            .filter_map(|&idx| plan.schema.get(idx))
            .map(|c| c.name.clone())
            .collect();
    } else {
        let mut opened: Vec<String> = Vec::new();
        for source in &sources {
            for name in source.opened_columns() {
                if !opened.contains(&name) {
                    opened.push(name);
                }
            }
        }
        stats.columns_opened = opened;
    }
    let (_, _, group_by, out_plan) = sample_synthetic_parts(plan, sample, plan.columns.len());
    Some(finish_sample_by(
        plan,
        sample,
        &group_by,
        &out_plan,
        rows_out,
        dict_ref,
        now_ns,
        stats.cancel_token(),
    ))
}

pub(super) fn execute_sample_by(
    engine: &crate::Engine,
    plan: &SelectPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<ResultSet> {
    let dict_ref: &SymSnapshot = dict.as_ref();
    let sample = plan
        .sample_by
        .clone()
        .ok_or_else(|| internal_err("SAMPLE BY plan missing"))?;
    // Parted (clustered) path first: per-slice parallel bucketing.
    // Zone-aligned buckets are generic-path only (local calendar days
    // are not fixed-width epoch buckets). Calendar / offset /
    // FROM-anchored grids likewise stay on the generic path, so the
    // fixed-width kernels below are untouched (and unslowed).
    if sample.zone.is_none()
        && sample.calendar.is_none()
        && sample.offset_ns == 0
        && sample.from_wall_ns.is_none()
    {
        if let Some(result) = try_sample_by_parted(engine, plan, dict, now_ns, stats) {
            #[cfg(feature = "fault-inject")]
            note_bars_fastpath_hit();
            return result;
        }
        // Keyless buckets over clustered (symbol-partitioned) partitions.
        if let Some(result) = try_sample_by_parted_nokey(engine, plan, dict, now_ns, stats) {
            #[cfg(feature = "fault-inject")]
            note_bars_fastpath_hit();
            return result;
        }
        // Streaming path for the covered shape (single base table,
        // calendar alignment, sorted partitions, <=1 symbol key).
        if let Some(result) = try_sample_by_streaming(engine, plan, dict, now_ns, stats) {
            return result;
        }
    }
    let (rows, group_by, out_plan) =
        sample_by_materialized_rows(engine, plan, &sample, dict, now_ns, stats)?;
    finish_sample_by(
        plan,
        &sample,
        &group_by,
        &out_plan,
        rows,
        dict_ref,
        now_ns,
        stats.cancel_token(),
    )
}

/// Per-call counter mixed into unseeded TABLESAMPLE seeds so two
/// unseeded scans in the same nanosecond-bucketed statement still
/// draw different samples.
static TABLESAMPLE_CALL_COUNTER: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

/// Deterministic uniform draw in [0, 1) from a seed and a position,
/// via the splitmix64 finalizer. `REPEATABLE(seed)` scans get the
/// same bits for the same row position on every run; the row *set* a
/// seeded sample returns is stable for a given table state but is
/// not (and cannot be) PostgreSQL's set — only the 0%/100% extremes
/// and the seeded reproducibility are contractual.
fn tablesample_uniform(seed_bits: u64, pos: u64) -> f64 {
    let mut z = seed_bits ^ pos.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    z ^= z >> 31;
    ((z >> 11) as f64) / ((1u64 << 53) as f64)
}

/// Apply one `TABLESAMPLE` clause to a materialised base-table
/// relation: BERNOULLI draws per row, SYSTEM draws per 256-row block
/// (our materialisation block). PostgreSQL draws its blocks from
/// physical page layout, which we do not model; the methods agree
/// on the percentage contract, not on which rows land in the sample.
pub(super) fn filter_tablesample(
    rel: &Relation,
    sample: &TableSamplePlan,
    now_ns: i64,
) -> Relation {
    if sample.percent >= 100.0 {
        return rel.clone();
    }
    if sample.percent <= 0.0 {
        let none: Vec<Option<usize>> = Vec::new();
        return Relation {
            len: 0,
            cols: rel.cols.iter().map(|c| c.gather(&none)).collect(),
        };
    }
    let seed_bits = match sample.seed {
        Some(seed) => seed.to_bits(),
        None => {
            let n = TABLESAMPLE_CALL_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            (now_ns as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15)
                ^ n.wrapping_mul(0xBF58_476D_1CE4_E5B9)
        }
    };
    let threshold = sample.percent / 100.0;
    let mut keep: Vec<Option<usize>> = Vec::with_capacity(rel.len);
    for i in 0..rel.len {
        let pos = if sample.system {
            (i / 256) as u64
        } else {
            i as u64
        };
        keep.push(if tablesample_uniform(seed_bits, pos) < threshold {
            Some(i)
        } else {
            None
        });
    }
    let kept: Vec<usize> = keep.into_iter().flatten().collect();
    let opt: Vec<Option<usize>> = kept.iter().map(|&i| Some(i)).collect();
    Relation {
        len: kept.len(),
        cols: rel.cols.iter().map(|c| c.gather(&opt)).collect(),
    }
}
