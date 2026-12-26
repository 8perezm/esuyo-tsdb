use super::*;

#[derive(Clone, Copy)]
struct SampleCfg {
    label: &'static str,
    ns: i64,
}

const INTERVALS: [SampleCfg; 7] = [
    SampleCfg {
        label: "5m",
        ns: 300 * NS_SEC,
    },
    SampleCfg {
        label: "15m",
        ns: 900 * NS_SEC,
    },
    SampleCfg {
        label: "30m",
        ns: 1800 * NS_SEC,
    },
    SampleCfg {
        label: "1h",
        ns: 3600 * NS_SEC,
    },
    SampleCfg {
        label: "2h",
        ns: 7200 * NS_SEC,
    },
    SampleCfg {
        label: "1d",
        ns: NS_DAY,
    },
    SampleCfg {
        label: "1w",
        ns: 7 * NS_DAY,
    },
];

/// (key values, [(bucket, aggregate values)]) per SAMPLE BY key.
type PerKeyGroups = Vec<(Vec<Value>, Vec<(i64, Vec<Value>)>)>;
/// (sym, qty) groups for the GROUP BY sym, qty template.
pub(super) type SymQtyGroups<'a> = Vec<((Option<String>, Option<i64>), Vec<&'a Row>)>;
/// (left ts, left id, right ts, right id, output row) sort keys for
/// the JOIN templates (right parts are None on LEFT JOIN misses).
pub(super) type JoinKeyedRow = (i64, i64, Option<i64>, Option<i64>, Vec<Value>);

#[derive(Clone, Copy, PartialEq, Eq)]
enum SampleKey {
    NoneK,
    Sym,
    Qty,
    SymQty,
}

impl SampleKey {
    pub(super) fn of(self, r: &Row) -> Vec<Value> {
        match self {
            SampleKey::NoneK => Vec::new(),
            SampleKey::Sym => vec![v_sym(&r.sym)],
            SampleKey::Qty => vec![v_opt_long(r.qty)],
            SampleKey::SymQty => vec![v_sym(&r.sym), v_opt_long(r.qty)],
        }
    }
    fn sql_cols(self) -> &'static str {
        match self {
            SampleKey::NoneK => "",
            SampleKey::Sym => "sym, ",
            SampleKey::Qty => "qty, ",
            SampleKey::SymQty => "sym, qty, ",
        }
    }
    fn order_sql(self) -> &'static str {
        match self {
            SampleKey::NoneK => "",
            SampleKey::Sym => ", sym",
            SampleKey::Qty => ", qty",
            SampleKey::SymQty => ", sym, qty",
        }
    }
}

fn cmp_value_vec(a: &[Value], b: &[Value]) -> Ordering {
    for (x, y) in a.iter().zip(b.iter()) {
        let o = x.cmp_value(y);
        if o != Ordering::Equal {
            return o;
        }
    }
    Ordering::Equal
}

pub(super) fn keys_eq(a: &[Value], b: &[Value]) -> bool {
    a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| values_eq(x, y))
}

fn sample_groups(
    filtered: &[&Row],
    interval: i64,
    align_first: bool,
    key_mode: SampleKey,
) -> Vec<(i64, Vec<Value>, Aggs)> {
    // Anchors per key group for ALIGN TO FIRST OBSERVATION.
    let mut anchors: Vec<(Vec<Value>, i64)> = Vec::new();
    if align_first {
        for r in filtered {
            let key = key_mode.of(r);
            match anchors.iter_mut().find(|(k, _)| keys_eq(k, &key)) {
                Some((_, a)) => *a = (*a).min(r.ts),
                None => anchors.push((key, r.ts)),
            }
        }
    }
    let mut groups: Vec<(i64, Vec<Value>, Vec<&Row>)> = Vec::new();
    for r in filtered {
        let key = key_mode.of(r);
        let anchor = if align_first {
            anchors
                .iter()
                .find(|(k, _)| keys_eq(k, &key))
                .map(|(_, a)| *a)
                .unwrap_or(r.ts)
        } else if interval % (7 * NS_DAY) == 0 {
            // Calendar weeks are ISO Monday weeks anchored at
            // 1969-12-29 (epoch day -3), not epoch-Thursday grids.
            -3 * NS_DAY
        } else {
            0
        };
        let bucket = anchor + (r.ts - anchor).div_euclid(interval) * interval;
        match groups
            .iter_mut()
            .find(|(b, k, _)| *b == bucket && keys_eq(k, &key))
        {
            Some((_, _, rows)) => rows.push(r),
            None => groups.push((bucket, key, vec![r])),
        }
    }
    let mut out: Vec<(i64, Vec<Value>, Aggs)> = groups
        .into_iter()
        .map(|(b, k, rows)| (b, k, Aggs::of(&rows)))
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| cmp_value_vec(&a.1, &b.1)));
    out
}

fn sample_agg_values(aggs: &Aggs) -> Vec<Value> {
    vec![
        aggs.count_star(),
        aggs.count_px(),
        aggs.sum_qty(),
        aggs.avg_px(),
        aggs.min_px(),
        aggs.max_px(),
    ]
}

const SAMPLE_AGG_SQL: &str = "count(*), count(px), sum(qty), avg(px), min(px), max(px)";

pub(super) fn template_sample(ds: &Dataset, rng: &mut Rng) -> Query {
    let cfg = *rng.pick(&INTERVALS);
    let key_mode = match rng.below(10) {
        0..=5 => SampleKey::Sym,
        6..=7 => SampleKey::NoneK,
        8 => SampleKey::Qty,
        _ => SampleKey::SymQty,
    };
    let pred: Option<Pred> = match rng.below(5) {
        0 => None,
        1 => Some(Pred::TsBetween(day_start(0), day_start(2))),
        2 => Some(Pred::SymIn(vec!["AAA".to_string(), "CCC".to_string()])),
        3 => Some(Pred::PxGt(15.0)),
        _ => Some(Pred::SymEq("ZZZ".to_string())),
    };
    // Occasionally: no ORDER BY (documented default bucket,key order)
    // or a descending bucket order.
    let order_variant = rng.below(4);
    let align_first = rng.chance(25) && matches!(key_mode, SampleKey::Sym | SampleKey::NoneK);
    let filtered = filter_rows(&ds.trades, &pred);
    let groups = sample_groups(&filtered, cfg.ns, align_first, key_mode);
    let mut expected: Vec<Vec<Value>> = Vec::new();
    for (bucket, keys, aggs) in &groups {
        let mut row = vec![Value::Timestamp(*bucket)];
        row.extend(keys.iter().cloned());
        row.extend(sample_agg_values(aggs));
        expected.push(row);
    }
    if order_variant == 2 {
        // ORDER BY ts DESC, keys ASC: sort by bucket desc, keys asc.
        let nkeys = key_mode
            .of(&Row {
                ts: 0,
                sym: None,
                px: Px::Null,
                qty: None,
                id: 0,
            })
            .len();
        expected.sort_by(|a, b| {
            b[0].cmp_value(&a[0])
                .then_with(|| cmp_value_vec(&a[1..1 + nkeys], &b[1..1 + nkeys]))
        });
    }
    let order_sql = match order_variant {
        2 => " ORDER BY ts DESC".to_string() + key_mode.order_sql(),
        1 => String::new(), // default order: bucket, then keys
        _ => " ORDER BY ts".to_string() + key_mode.order_sql(),
    };
    let limit_sql = if order_variant == 1 && rng.chance(50) {
        // LIMIT applies after the default-order sort.  Trim expected
        // to the first 3 rows to match.
        expected.truncate(3);
        " LIMIT 3"
    } else {
        ""
    };
    let align_sql = if align_first {
        " ALIGN TO FIRST OBSERVATION"
    } else {
        ""
    };
    let sql = format!(
        "SELECT ts, {}{SAMPLE_AGG_SQL} FROM trades{} SAMPLE BY {}{}{}{}",
        key_mode.sql_cols(),
        where_sql(&pred),
        cfg.label,
        align_sql,
        order_sql,
        limit_sql
    );
    Query {
        name: format!("sample_{}", cfg.label),
        sql,
        expected,
        unordered: false,
    }
}

fn div_round_half_away(num: i128, den: i128) -> i128 {
    if num >= 0 {
        (num + den / 2) / den
    } else {
        -((-num + den / 2) / den)
    }
}

/// Mirror of the engine's `interp_decimal_fill` (exec.rs): exact
/// i128 coefficient arithmetic at the common anchor scale when it
/// fits, else exact `Decimal` arithmetic rounded to that scale.
fn interp_decimal_oracle(a: &Decimal, b: &Decimal, step: i128, total: i128) -> Option<Decimal> {
    let s = a.scale().max(b.scale());
    if let (Some(ai), Some(bi)) = (a.coeff_i128_at_scale(s), b.coeff_i128_at_scale(s)) {
        let adj = div_round_half_away(bi.checked_sub(ai)?.checked_mul(step)?, total);
        return Some(Decimal::from_coeff16(ai.checked_add(adj)?, s));
    }
    let delta = b
        .sub(a)
        .ok()?
        .mul(&Decimal::from_i128(step))
        .ok()?
        .div(&Decimal::from_i128(total))
        .ok()?;
    Some(a.add(&delta).ok()?.round(s))
}

/// #312 oracle form: integer `Numeric` anchors interpolate
/// truncated toward zero to scale 0 (mirrors the engine helper).
fn interp_decimal_trunc_oracle(
    a: &Decimal,
    b: &Decimal,
    step: i128,
    total: i128,
) -> Option<Decimal> {
    let s = a.scale().max(b.scale());
    if let (Some(ai), Some(bi)) = (a.coeff_i128_at_scale(s), b.coeff_i128_at_scale(s)) {
        if total <= 0 {
            return Some(a.trunc(0));
        }
        let num = ai
            .checked_mul(total - step)?
            .checked_add(bi.checked_mul(step)?)?;
        return Some(Decimal::from_coeff16(num / total, s).trunc(0));
    }
    let delta = b
        .sub(a)
        .ok()?
        .mul(&Decimal::from_i128(step))
        .ok()?
        .div(&Decimal::from_i128(total))
        .ok()?;
    Some(a.add(&delta).ok()?.trunc(0))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FillKind {
    Null,
    Prev,
    Linear,
    Const0,
}

impl FillKind {
    pub(super) fn sql(self) -> &'static str {
        match self {
            FillKind::Null => "FILL(NULL)",
            FillKind::Prev => "FILL(PREV)",
            FillKind::Linear => "FILL(LINEAR)",
            FillKind::Const0 => "FILL(0)",
        }
    }
}

/// LINEAR fill at `bucket`: interpolate each column between its
/// nearest numeric non-NULL anchors either side of the bucket
/// (constant-extend when only one side exists; fall back to the
/// previous observed value when a column has no anchors at all).
fn linear_fill_values(
    anchors: &[Vec<(i64, Value)>],
    prev: &[Value],
    bucket: i64,
    interval: i64,
) -> Vec<Value> {
    prev.iter()
        .enumerate()
        .map(|(j, pv)| {
            let col = &anchors[j];
            let pa = col.iter().rev().find(|(b, _)| *b < bucket);
            let na = col.iter().find(|(b, _)| *b > bucket);
            match (pa, na) {
                (Some((pb, pvv)), Some((nb, nvv))) => {
                    let step = (i128::from(bucket) - i128::from(*pb)) / i128::from(interval);
                    let total = (i128::from(*nb) - i128::from(*pb)) / i128::from(interval);
                    match (pvv, nvv) {
                        // #312: sum(qty) is the only Numeric column
                        // here and it is an integer aggregate:
                        // truncate toward zero to scale 0.
                        (Value::Numeric(a), Value::Numeric(b)) => {
                            interp_decimal_trunc_oracle(a, b, step, total)
                                .map(Value::Numeric)
                                .unwrap_or_else(|| pvv.clone())
                        }
                        (Value::Long(a), Value::Numeric(b)) => {
                            interp_decimal_oracle(&Decimal::from_i64(*a), b, step, total)
                                .map(Value::Numeric)
                                .unwrap_or_else(|| pvv.clone())
                        }
                        (Value::Numeric(a), Value::Long(b)) => {
                            interp_decimal_oracle(a, &Decimal::from_i64(*b), step, total)
                                .map(Value::Numeric)
                                .unwrap_or_else(|| pvv.clone())
                        }
                        (Value::Float(a), Value::Numeric(b)) => {
                            Value::Float(a + (b.to_f64() - a) * step as f64 / total as f64)
                        }
                        (Value::Numeric(a), Value::Float(b)) => {
                            Value::Float(a.to_f64() + (b - a.to_f64()) * step as f64 / total as f64)
                        }
                        // #312: integral columns (counts) stay
                        // integer; interpolate truncated toward zero.
                        (Value::Long(a), Value::Long(b)) => Value::Long(
                            ((*a as i128 * (total - step) + *b as i128 * step) / total) as i64,
                        ),
                        (Value::Float(a), Value::Float(b)) => {
                            Value::Float(a + (b - a) * step as f64 / total as f64)
                        }
                        (Value::Long(a), Value::Float(b)) => {
                            Value::Float(*a as f64 + (b - *a as f64) * step as f64 / total as f64)
                        }
                        (Value::Float(a), Value::Long(b)) => {
                            Value::Float(a + (*b as f64 - a) * step as f64 / total as f64)
                        }
                        _ => pvv.clone(),
                    }
                }
                (Some((_, pvv)), None) => pvv.clone(),
                (None, Some((_, nvv))) => nvv.clone(),
                (None, None) => pv.clone(),
            }
        })
        .collect()
}

fn fill_values(
    kind: FillKind,
    prev: &[Value],
    next: &[Value],
    step: i128,
    total: i128,
) -> Vec<Value> {
    const COUNT_IDX: [usize; 2] = [0, 1];
    match kind {
        FillKind::Null => prev
            .iter()
            .enumerate()
            .map(|(i, _)| {
                if COUNT_IDX.contains(&i) {
                    Value::Long(0)
                } else {
                    Value::Null
                }
            })
            .collect(),
        FillKind::Const0 => prev
            .iter()
            .map(|pv| match pv {
                // Engine fills with a zero of the column's result
                // type (sum(qty) is numeric since task N3).
                Value::Float(_) => Value::Float(0.0),
                Value::Numeric(_) => Value::Numeric(Decimal::from_i64(0)),
                _ => Value::Long(0),
            })
            .collect(),
        FillKind::Prev => prev.to_vec(),
        FillKind::Linear => prev
            .iter()
            .enumerate()
            .map(|(i, pv)| {
                let nv = next.get(i).cloned().unwrap_or(Value::Null);
                match (pv, &nv) {
                    // #312: counts truncate toward zero.
                    (Value::Long(a), Value::Long(b)) => Value::Long(
                        ((*a as i128 * (total - step) + *b as i128 * step) / total) as i64,
                    ),
                    (Value::Float(a), Value::Float(b)) => {
                        Value::Float(a + (b - a) * step as f64 / total as f64)
                    }
                    (Value::Long(a), Value::Float(b)) => {
                        Value::Float(*a as f64 + (b - *a as f64) * step as f64 / total as f64)
                    }
                    (Value::Float(a), Value::Long(b)) => {
                        Value::Float(a + (*b as f64 - a) * step as f64 / total as f64)
                    }
                    // Endpoint NULL (bucket with no usable values):
                    // the engine carries the previous value; keep the
                    // same convention here (see the report's
                    // convention notes).
                    _ => pv.clone(),
                }
            })
            .collect(),
    }
}

pub(super) fn template_sample_fill(ds: &Dataset, rng: &mut Rng) -> Query {
    let cfg = *rng.pick(&INTERVALS[1..]);
    let kind = *rng.pick(&[
        FillKind::Null,
        FillKind::Prev,
        FillKind::Linear,
        FillKind::Const0,
    ]);
    let with_sym = rng.chance(75);
    let align_first = rng.chance(40);
    let pred: Option<Pred> = match rng.below(3) {
        0 => Some(Pred::TsBetween(day_start(0), day_start(2))),
        1 => Some(Pred::TsGe(day_start(0))),
        _ => None,
    };
    let filtered = filter_rows(&ds.trades, &pred);
    let key_mode = if with_sym {
        SampleKey::Sym
    } else {
        SampleKey::NoneK
    };
    let groups = sample_groups(&filtered, cfg.ns, align_first, key_mode);
    // Per key group, fill gaps between first and last observed bucket.
    let mut expected: Vec<Vec<Value>> = Vec::new();
    let mut per_key: PerKeyGroups = Vec::new();
    for (bucket, keys, aggs) in &groups {
        match per_key.iter_mut().find(|(k, _)| keys_eq(k, keys)) {
            Some((_, grows)) => grows.push((*bucket, sample_agg_values(aggs))),
            None => per_key.push((keys.clone(), vec![(*bucket, sample_agg_values(aggs))])),
        }
    }
    for (sym_keys, mut grows) in per_key {
        let sym = text_of(sym_keys.first().unwrap_or(&Value::Null));
        grows.sort_by_key(|(b, _)| *b);
        // #312: under LINEAR the count / integer-sum columns keep
        // their integer types, observed rows included; only the
        // interpolated values truncate toward zero (in
        // `linear_fill_values`).
        // LINEAR anchors (engine semantics, see README): per
        // aggregate column, observed numeric non-NULL values; a
        // NULL aggregate is "no measurement" and is skipped as an
        // interpolation endpoint.
        let nagg = grows.first().map_or(0, |(_, v)| v.len());
        let anchors: Vec<Vec<(i64, Value)>> = (0..nagg)
            .map(|j| {
                grows
                    .iter()
                    .filter_map(|(b, vals)| {
                        let v = vals.get(j)?.clone();
                        let numeric = match &v {
                            Value::Long(_) | Value::Float(_) => true,
                            Value::Numeric(d) => !d.is_special(),
                            _ => false,
                        };
                        numeric.then_some((*b, v))
                    })
                    .collect()
            })
            .collect();
        for seg in 0..grows.len() {
            if seg > 0 {
                let (pb, prev_agg) = &grows[seg - 1];
                let (nb, next_agg) = &grows[seg];
                let total = (nb - pb) / cfg.ns;
                let mut s: i64 = 1;
                while s < total {
                    let bucket = pb + s * cfg.ns;
                    let mut row = vec![Value::Timestamp(bucket)];
                    if with_sym {
                        row.push(v_sym(&sym));
                    }
                    if kind == FillKind::Linear {
                        row.extend(linear_fill_values(&anchors, prev_agg, bucket, cfg.ns));
                    } else {
                        row.extend(fill_values(
                            kind,
                            prev_agg,
                            next_agg,
                            i128::from(s),
                            i128::from(total),
                        ));
                    }
                    expected.push(row);
                    s += 1;
                }
            }
            let mut row = vec![Value::Timestamp(grows[seg].0)];
            if with_sym {
                row.push(v_sym(&sym));
            }
            row.extend(grows[seg].1.iter().cloned());
            expected.push(row);
        }
    }
    expected.sort_by(|a, b| {
        let o = a[0].cmp_value(&b[0]);
        if o != Ordering::Equal {
            return o;
        }
        if with_sym {
            cmp_opt(&text_of(&a[1]), &text_of(&b[1]), false)
        } else {
            Ordering::Equal
        }
    });
    let sym_sql = if with_sym { "sym, " } else { "" };
    let align_sql = if align_first {
        " ALIGN TO FIRST OBSERVATION"
    } else {
        ""
    };
    let sql = format!(
        "SELECT ts, {sym_sql}{SAMPLE_AGG_SQL} FROM trades{} SAMPLE BY {} {}{} ORDER BY ts{}",
        where_sql(&pred),
        cfg.label,
        kind.sql(),
        align_sql,
        if with_sym { ", sym" } else { "" }
    );
    Query {
        name: format!("sample_fill_{}_{}", cfg.label, kind.sql()),
        sql,
        expected,
        unordered: false,
    }
}

pub(super) fn template_latest(ds: &Dataset, rng: &mut Rng) -> Query {
    let by_qty = rng.chance(35);
    let pred: Option<Pred> = match rng.below(4) {
        0 => None,
        1 => Some(Pred::QtyGe(3)),
        2 => Some(Pred::TsLt(day_start(2))),
        _ => Some(Pred::PxGt(20.0)),
    };
    let filtered = filter_rows(&ds.trades, &pred);
    // Winner per partition key: max ts, tie -> largest id (last stored).
    let mut best: BTreeMap<(Option<String>, Option<i64>), &Row> = BTreeMap::new();
    for r in &filtered {
        let key = (r.sym.clone(), if by_qty { r.qty } else { None });
        match best.get(&key) {
            Some(cur) if (cur.ts, cur.id) >= (r.ts, r.id) => {}
            _ => {
                best.insert(key, r);
            }
        }
    }
    let mut winners: Vec<&Row> = best.into_values().collect();
    winners.sort_by(|a, b| {
        let o = cmp_opt(&a.sym, &b.sym, false);
        if o != Ordering::Equal {
            return o;
        }
        if by_qty {
            cmp_opt(&a.qty, &b.qty, false)
        } else {
            Ordering::Equal
        }
    });
    // LATEST queries select (sym, ts, px, qty, id).
    let expected: Vec<Vec<Value>> = winners
        .iter()
        .map(|r| {
            vec![
                v_sym(&r.sym),
                Value::Timestamp(r.ts),
                v_opt_f64(r.px.opt()),
                v_opt_long(r.qty),
                Value::Long(r.id),
            ]
        })
        .collect();
    let part_sql = if by_qty {
        "PARTITION BY sym, qty"
    } else {
        "PARTITION BY sym"
    };
    let order_sql = if by_qty { "sym, qty" } else { "sym" };
    // WHERE placement for LATEST ON is after the clause (see .test files).
    let where_after = match &pred {
        None => String::new(),
        Some(p) => format!(" WHERE {}", p.sql()),
    };
    let sql = format!(
        "SELECT sym, ts, px, qty, id FROM trades LATEST ON ts {part_sql}{where_after} ORDER BY {order_sql}"
    );
    Query {
        name: "latest_on".to_string(),
        sql,
        expected,
        unordered: false,
    }
}

fn asof_match<'a>(
    left: &Row,
    quotes: &'a [Row],
    strict: bool,
    tol_ns: Option<i64>,
) -> Option<&'a Row> {
    let mut best: Option<&Row> = None;
    for q in quotes {
        let sym_eq = match (&left.sym, &q.sym) {
            (Some(a), Some(b)) => a == b,
            _ => false,
        };
        if !sym_eq {
            continue;
        }
        let ok = if strict {
            q.ts < left.ts
        } else {
            q.ts <= left.ts
        };
        if !ok {
            continue;
        }
        if let Some(tol) = tol_ns {
            if left.ts - q.ts > tol {
                continue;
            }
        }
        match best {
            Some(cur) if (cur.ts, cur.id) >= (q.ts, q.id) => {}
            _ => best = Some(q),
        }
    }
    best
}

pub(super) fn template_asof(ds: &Dataset, rng: &mut Rng) -> Query {
    let variant = rng.below(5);
    let (strict, tol): (bool, Option<i64>) = match variant {
        0 => (false, None),
        1 => (
            false,
            Some(*rng.pick(&[60 * NS_SEC, 300 * NS_SEC, 3600 * NS_SEC])),
        ),
        2 => (true, None),
        3 => (false, Some(0)),
        _ => (false, Some(900 * NS_SEC)),
    };
    let agg_only = rng.chance(25);
    // Joined pairs (left row, maybe right row) in reference form.
    let mut pairs: Vec<(&Row, Option<&Row>)> = Vec::new();
    for l in &ds.trades {
        pairs.push((l, asof_match(l, &ds.quotes, strict, tol)));
    }
    if agg_only {
        let mut cnt_star: i64 = 0;
        let mut cnt_bid: i64 = 0;
        let mut sum_bid: Option<f64> = None;
        let mut diffs: Vec<f64> = Vec::new();
        for (l, m) in &pairs {
            cnt_star += 1;
            if let Some(q) = m {
                if let Some(b) = q.px.opt() {
                    cnt_bid += 1;
                    sum_bid = Some(sum_bid.map_or(b, |s| s + b));
                }
                if let (Some(lp), Some(bp)) = (l.px.opt(), q.px.opt()) {
                    diffs.push(lp - bp);
                }
            }
        }
        let expected = vec![vec![
            Value::Long(cnt_star),
            Value::Long(cnt_bid),
            v_opt_f64(sum_bid),
            if diffs.is_empty() {
                Value::Null
            } else {
                Value::Float(diffs.iter().sum::<f64>() / diffs.len() as f64)
            },
        ]];
        let join_sql = if strict {
            "LT JOIN quotes q ON (t.sym = q.sym)"
        } else {
            "ASOF JOIN quotes q ON (t.sym = q.sym)"
        };
        let tol_sql = match tol {
            Some(0) => " TOLERANCE 0s",
            Some(t) if t == 60 * NS_SEC => " TOLERANCE 1m",
            Some(t) if t == 300 * NS_SEC => " TOLERANCE 5m",
            Some(t) if t == 900 * NS_SEC => " TOLERANCE 15m",
            Some(_) => " TOLERANCE 1h",
            None => "",
        };
        let sql = format!(
            "SELECT count(*), count(q.px), sum(q.px), avg(t.px - q.px) \
             FROM trades t {join_sql}{tol_sql}"
        );
        // LT JOIN ignores tol in our variants (tol None when strict).
        return Query {
            name: "asof_agg".to_string(),
            sql,
            expected,
            unordered: false,
        };
    }
    let mut joined: Vec<Vec<Value>> = Vec::new();
    for (l, m) in &pairs {
        let mut row = vec![
            Value::Long(l.id),
            v_sym(&l.sym),
            Value::Timestamp(l.ts),
            v_opt_f64(l.px.opt()),
        ];
        match m {
            Some(q) => row.extend([v_opt_f64(q.px.opt()), Value::Long(q.id), v_opt_long(q.qty)]),
            None => row.extend([Value::Null, Value::Null, Value::Null]),
        }
        joined.push(row);
    }
    joined.sort_by(|a, b| {
        let o = a[2].cmp_value(&b[2]);
        if o != Ordering::Equal {
            return o;
        }
        let o = cmp_opt(&text_of(&a[1]), &text_of(&b[1]), false);
        if o != Ordering::Equal {
            return o;
        }
        a[0].cmp_value(&b[0])
    });
    let join_sql = if strict {
        "LT JOIN quotes q ON (t.sym = q.sym)"
    } else if variant == 2 {
        "ASOF JOIN quotes q ON (t.sym = q.sym AND q.ts < t.ts)"
    } else {
        "ASOF JOIN quotes q ON (t.sym = q.sym)"
    };
    let tol_sql = match tol {
        Some(0) => " TOLERANCE 0s",
        Some(t) if t == 60 * NS_SEC => " TOLERANCE 1m",
        Some(t) if t == 300 * NS_SEC => " TOLERANCE 5m",
        Some(t) if t == 900 * NS_SEC => " TOLERANCE 15m",
        Some(_) => " TOLERANCE 1h",
        None => "",
    };
    let sql = format!(
        "SELECT t.id, t.sym, t.ts, t.px, q.px, q.id, q.qty FROM trades t {join_sql}{tol_sql} \
         ORDER BY t.ts, t.sym, t.id"
    );
    Query {
        name: if strict {
            "lt_join".to_string()
        } else {
            "asof_join".to_string()
        },
        sql,
        expected: joined,
        unordered: false,
    }
}
