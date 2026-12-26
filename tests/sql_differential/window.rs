use super::*;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Bound {
    UnbPrec,
    Prec(i64),
    Curr,
    Foll(i64),
    UnbFoll,
}

impl Bound {
    pub(super) fn sql(self) -> String {
        match self {
            Bound::UnbPrec => "UNBOUNDED PRECEDING".to_string(),
            Bound::Prec(n) => format!("{n} PRECEDING"),
            Bound::Curr => "CURRENT ROW".to_string(),
            Bound::Foll(n) => format!("{n} FOLLOWING"),
            Bound::UnbFoll => "UNBOUNDED FOLLOWING".to_string(),
        }
    }
    fn start(self, i: i64, n: i64) -> i64 {
        match self {
            Bound::UnbPrec => 0,
            Bound::Prec(k) => i - k,
            Bound::Curr => i,
            Bound::Foll(k) => i + k,
            Bound::UnbFoll => n,
        }
    }
    fn end(self, i: i64, n: i64) -> i64 {
        // Inclusive end index.
        match self {
            Bound::UnbPrec => -1,
            Bound::Prec(k) => i - k,
            Bound::Curr => i,
            Bound::Foll(k) => i + k,
            Bound::UnbFoll => n - 1,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WinOrder {
    TsAscIdAsc,
    TsDescIdDesc,
    TsDescIdAsc,
    PxAscIdAsc,
    PxDescIdAsc,
}

impl WinOrder {
    pub(super) fn sql(self) -> &'static str {
        match self {
            WinOrder::TsAscIdAsc => "ts, id",
            WinOrder::TsDescIdDesc => "ts DESC, id DESC",
            WinOrder::TsDescIdAsc => "ts DESC, id",
            WinOrder::PxAscIdAsc => "px, id",
            WinOrder::PxDescIdAsc => "px DESC, id",
        }
    }
    pub(super) fn cmp(self, a: &Row, b: &Row) -> Ordering {
        match self {
            WinOrder::TsAscIdAsc => a.ts.cmp(&b.ts).then(a.id.cmp(&b.id)),
            WinOrder::TsDescIdDesc => b.ts.cmp(&a.ts).then(b.id.cmp(&a.id)),
            WinOrder::TsDescIdAsc => b.ts.cmp(&a.ts).then(a.id.cmp(&b.id)),
            WinOrder::PxAscIdAsc => cmp_px(&a.px.opt(), &b.px.opt(), false).then(a.id.cmp(&b.id)),
            WinOrder::PxDescIdAsc => cmp_px(&a.px.opt(), &b.px.opt(), true).then(a.id.cmp(&b.id)),
        }
    }
}

fn win_agg(kind: &str, frame: &[&Row]) -> Value {
    let aggs = Aggs::of(frame);
    match kind {
        "sum(px)" => aggs.sum_px(),
        "avg(px)" => aggs.avg_px(),
        "count(px)" => aggs.count_px(),
        "count(*)" => aggs.count_star(),
        "min(px)" => aggs.min_px(),
        "max(px)" => aggs.max_px(),
        "sum(qty)" => aggs.sum_qty(),
        "first_value(px)" => match frame.first() {
            Some(r) => v_opt_f64(r.px.opt()),
            None => Value::Null,
        },
        "last_value(px)" => match frame.last() {
            Some(r) => v_opt_f64(r.px.opt()),
            None => Value::Null,
        },
        _ => unreachable!(),
    }
}

fn part_key(mode: u64, r: &Row) -> Vec<Value> {
    match mode {
        0 => vec![v_sym(&r.sym)],
        1 => vec![v_opt_long(r.qty)],
        3 => vec![v_sym(&r.sym), v_opt_long(r.qty)],
        _ => Vec::new(),
    }
}

fn part_sql(mode: u64) -> &'static str {
    match mode {
        0 => "PARTITION BY sym ",
        1 => "PARTITION BY qty ",
        3 => "PARTITION BY sym, qty ",
        _ => "",
    }
}

fn window_compute(
    filtered: &[&Row],
    part_mode: u64,
    order: WinOrder,
    lo: Bound,
    hi: Bound,
    func: &str,
) -> BTreeMap<i64, Value> {
    let mut parts: Vec<(Vec<Value>, Vec<&Row>)> = Vec::new();
    for r in filtered {
        let key = part_key(part_mode, r);
        match parts.iter_mut().find(|(k, _)| keys_eq(k, &key)) {
            Some((_, rows)) => rows.push(r),
            None => parts.push((key, vec![r])),
        }
    }
    let mut out: BTreeMap<i64, Value> = BTreeMap::new();
    for (_k, mut rows) in parts {
        rows.sort_by(|a, b| order.cmp(a, b));
        let n = rows.len() as i64;
        for (i, r) in rows.iter().enumerate() {
            let ii = i as i64;
            let s = lo.start(ii, n).max(0);
            let e = hi.end(ii, n).min(n - 1);
            let frame: Vec<&Row> = if s <= e && e >= 0 && s < n {
                rows[s as usize..=(e as usize)].to_vec()
            } else {
                Vec::new()
            };
            out.insert(r.id, win_agg(func, &frame));
        }
    }
    out
}

pub(super) fn template_window_rows(ds: &Dataset, rng: &mut Rng) -> Query {
    let frames: [(Bound, Bound); 7] = [
        (Bound::UnbPrec, Bound::Curr),
        (Bound::Prec(2), Bound::Prec(1)),
        (Bound::Prec(1), Bound::Foll(1)),
        (Bound::Curr, Bound::UnbFoll),
        (Bound::UnbPrec, Bound::UnbFoll),
        (Bound::Prec(3), Bound::Foll(2)),
        (Bound::Curr, Bound::Foll(1)),
    ];
    let (lo, hi) = *rng.pick(&frames);
    let funcs_all = [
        "sum(px)",
        "avg(px)",
        "count(px)",
        "count(*)",
        "min(px)",
        "max(px)",
        "sum(qty)",
        "first_value(px)",
        "last_value(px)",
    ];
    let f1 = *rng.pick(&funcs_all);
    let mut f2 = *rng.pick(&funcs_all);
    while f2 == f1 {
        f2 = *rng.pick(&funcs_all);
    }
    let order = *rng.pick(&[
        WinOrder::TsAscIdAsc,
        WinOrder::TsDescIdDesc,
        WinOrder::TsDescIdAsc,
        WinOrder::PxAscIdAsc,
        WinOrder::PxDescIdAsc,
    ]);
    let pred: Option<Pred> = match rng.below(3) {
        0 => None,
        1 => Some(Pred::SymIn(vec!["AAA".to_string(), "BBB".to_string()])),
        _ => Some(Pred::PxGt(15.0)),
    };
    let filtered = filter_rows(&ds.trades, &pred);
    let part_mode = *rng.pick(&[0u64, 0, 1, 2, 3]);
    let multi_partition = rng.chance(45);
    let part2_mode = if multi_partition {
        *rng.pick(&[0u64, 1, 2, 3])
    } else {
        part_mode
    };
    let w1_by_id = window_compute(&filtered, part_mode, order, lo, hi, f1);
    let w2_by_id = window_compute(&filtered, part2_mode, order, lo, hi, f2);
    let mut expected: Vec<Vec<Value>> = Vec::new();
    for r in &filtered {
        let w1 = w1_by_id[&r.id].clone();
        let w2 = w2_by_id[&r.id].clone();
        expected.push(vec![
            v_sym(&r.sym),
            Value::Long(r.id),
            Value::Timestamp(r.ts),
            v_opt_f64(r.px.opt()),
            w1,
            w2,
        ]);
    }
    expected.sort_by(|a, b| {
        let o = cmp_opt(&text_of(&a[0]), &text_of(&b[0]), false);
        if o != Ordering::Equal {
            return o;
        }
        let o = a[2].cmp_value(&b[2]);
        if o != Ordering::Equal {
            return o;
        }
        a[1].cmp_value(&b[1])
    });
    let sql = format!(
        "SELECT sym, id, ts, px, {f1} OVER ({}ORDER BY {} ROWS BETWEEN {} AND {}) AS w1, \
         {f2} OVER ({}ORDER BY {} ROWS BETWEEN {} AND {}) AS w2 \
         FROM trades{} ORDER BY sym, ts, id",
        part_sql(part_mode),
        order.sql(),
        lo.sql(),
        hi.sql(),
        part_sql(part2_mode),
        order.sql(),
        lo.sql(),
        hi.sql(),
        where_sql(&pred)
    );
    Query {
        name: "window_rows".to_string(),
        sql,
        expected,
        unordered: false,
    }
}

pub(super) fn template_window_rank_lag(ds: &Dataset, rng: &mut Rng) -> Query {
    let variant = rng.below(4);
    let desc = rng.chance(35);
    let order_sql = if desc { "ts DESC" } else { "ts" };
    let mut parts: BTreeMap<Option<String>, Vec<&Row>> = BTreeMap::new();
    for r in &ds.trades {
        parts.entry(r.sym.clone()).or_default().push(r);
    }
    let mut computed: BTreeMap<i64, (Value, Value)> = BTreeMap::new();
    for (_s, mut rows) in parts {
        // Stable sort by ts only: ties keep id (insertion) order.
        if desc {
            rows.sort_by(|a, b| b.ts.cmp(&a.ts).then(a.id.cmp(&b.id)));
        } else {
            rows.sort_by(|a, b| a.ts.cmp(&b.ts).then(a.id.cmp(&b.id)));
        }
        match variant {
            0 => {
                // row_number / rank / dense_rank over ts (desc inverts ts ranks below).
                let mut prev_ts: Option<i64> = None;
                let mut rank: i64 = 0;
                let mut dense: i64 = 0;
                for (i, r) in rows.iter().enumerate() {
                    if prev_ts != Some(r.ts) {
                        dense += 1;
                        rank = i as i64 + 1;
                        prev_ts = Some(r.ts);
                    }
                    let _ = &rows;
                    computed.insert(r.id, (Value::Long(i as i64 + 1), Value::Long(rank)));
                    // dense stored in a side map below via second pass.
                    let _ = dense;
                }
                // dense_rank separate pass
                let mut prev_ts: Option<i64> = None;
                let mut dense: i64 = 0;
                for r in &rows {
                    if prev_ts != Some(r.ts) {
                        dense += 1;
                        prev_ts = Some(r.ts);
                    }
                    let e = computed.get_mut(&r.id).expect("ranked");
                    // Overwrite second value with dense for this variant?
                    // We keep (rn, rank) above; variant 0 selects rn+dense.
                    e.1 = Value::Long(dense);
                }
            }
            1 => {
                // Default frame: cumulative sum/avg over peers (same ts).
                let mut i = 0;
                while i < rows.len() {
                    let mut j = i;
                    while j + 1 < rows.len() && rows[j + 1].ts == rows[i].ts {
                        j += 1;
                    }
                    let frame: Vec<&Row> = rows[..=j].to_vec();
                    let sv = win_agg("sum(px)", &frame);
                    let av = win_agg("avg(px)", &frame);
                    for r in &rows[i..=j] {
                        computed.insert(r.id, (sv.clone(), av.clone()));
                    }
                    i = j + 1;
                }
            }
            3 => {
                // lag/lead with offset 0: the row itself.
                for r in &rows {
                    let own = v_opt_f64(r.px.opt());
                    computed.insert(r.id, (own.clone(), own));
                }
            }
            _ => {
                for (i, r) in rows.iter().enumerate() {
                    let lag = if i == 0 {
                        Value::Null
                    } else {
                        v_opt_f64(rows[i - 1].px.opt())
                    };
                    let lead = rows
                        .get(i + 2)
                        .map_or(Value::Float(-1.0), |x| v_opt_f64(x.px.opt()));
                    computed.insert(r.id, (lag, lead));
                }
            }
        }
    }
    let mut expected: Vec<Vec<Value>> = Vec::new();
    for r in &ds.trades {
        let (a, b) = computed[&r.id].clone();
        expected.push(vec![v_sym(&r.sym), Value::Long(r.id), a, b]);
    }
    expected.sort_by(|x, y| {
        let o = cmp_opt(&text_of(&x[0]), &text_of(&y[0]), false);
        if o != Ordering::Equal {
            return o;
        }
        x[1].cmp_value(&y[1])
    });
    let (name, sql) = match variant {
        0 => (
            "window_rank",
            format!(
                "SELECT sym, id, row_number() OVER (PARTITION BY sym ORDER BY {order_sql}) AS rn, \
                 dense_rank() OVER (PARTITION BY sym ORDER BY {order_sql}) AS dr \
                 FROM trades ORDER BY sym, id"
            ),
        ),
        1 => (
            "window_default_frame",
            format!(
                "SELECT sym, id, sum(px) OVER (PARTITION BY sym ORDER BY {order_sql}) AS s, \
                 avg(px) OVER (PARTITION BY sym ORDER BY {order_sql}) AS a \
                 FROM trades ORDER BY sym, id"
            ),
        ),
        3 => (
            "window_lag_lead_zero",
            format!(
                "SELECT sym, id, lag(px, 0) OVER (PARTITION BY sym ORDER BY {order_sql}) AS lg, \
                 lead(px, 0) OVER (PARTITION BY sym ORDER BY {order_sql}) AS ld \
                 FROM trades ORDER BY sym, id"
            ),
        ),
        _ => (
            "window_lag_lead",
            format!(
                "SELECT sym, id, lag(px) OVER (PARTITION BY sym ORDER BY {order_sql}) AS lg, \
                 lead(px, 2, -1.0) OVER (PARTITION BY sym ORDER BY {order_sql}) AS ld \
                 FROM trades ORDER BY sym, id"
            ),
        ),
    };
    Query {
        name: name.to_string(),
        sql,
        expected,
        unordered: false,
    }
}

pub(super) fn template_order_limit(ds: &Dataset, rng: &mut Rng) -> Query {
    let variant = rng.below(4);
    let k = rng.below(9) as i64;
    let off = rng.below(4) as i64;
    let mut rows: Vec<&Row> = ds.trades.iter().collect();
    let (order_sql, name) = match variant {
        0 => {
            rows.sort_by(|a, b| b.ts.cmp(&a.ts).then(b.id.cmp(&a.id)));
            ("ts DESC, id DESC", "order_limit_ts_desc")
        }
        1 => {
            rows.sort_by(|a, b| cmp_px(&a.px.opt(), &b.px.opt(), true).then(a.id.cmp(&b.id)));
            ("px DESC, id", "order_limit_px_desc")
        }
        2 => {
            rows.sort_by(|a, b| {
                cmp_opt(&a.sym, &b.sym, true)
                    .then(a.ts.cmp(&b.ts))
                    .then(a.id.cmp(&b.id))
            });
            ("sym DESC, ts, id", "order_limit_sym_desc")
        }
        _ => {
            rows.sort_by(|a, b| cmp_px(&a.px.opt(), &b.px.opt(), false).then(a.id.cmp(&b.id)));
            ("px, id", "order_limit_px_asc")
        }
    };
    let expected: Vec<Vec<Value>> = rows
        .iter()
        .skip(off as usize)
        .take(k as usize)
        .map(|r| row_trade(r))
        .collect();
    let sql = format!(
        "SELECT ts, sym, px, qty, id FROM trades ORDER BY {order_sql} LIMIT {k} OFFSET {off}"
    );
    Query {
        name: name.to_string(),
        sql,
        expected,
        unordered: false,
    }
}

pub(super) fn template_topk_single(ds: &Dataset, rng: &mut Rng) -> Query {
    // Single-key ORDER BY ts: exact across layouts only with unique ts.
    let desc = rng.chance(50);
    let k = 1 + rng.below(6) as i64;
    let off = if rng.chance(30) {
        rng.below(3) as i64
    } else {
        0
    };
    let mut rows: Vec<&Row> = ds.trades.iter().collect();
    if desc {
        rows.sort_by(|a, b| b.ts.cmp(&a.ts).then(a.id.cmp(&b.id)));
    } else {
        rows.sort_by(|a, b| a.ts.cmp(&b.ts).then(a.id.cmp(&b.id)));
    }
    let expected: Vec<Vec<Value>> = rows
        .iter()
        .skip(off as usize)
        .take(k as usize)
        .map(|r| row_trade(r))
        .collect();
    let sql = format!(
        "SELECT ts, sym, px, qty, id FROM trades ORDER BY ts {} LIMIT {k} OFFSET {off}",
        if desc { "DESC" } else { "ASC" }
    );
    Query {
        name: "topk_single_ts".to_string(),
        sql,
        expected,
        unordered: false,
    }
}

fn median_of(vals: &[f64]) -> Option<f64> {
    if vals.is_empty() {
        return None;
    }
    let mut v = vals.to_vec();
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(Ordering::Equal));
    let n = v.len();
    if n % 2 == 1 {
        Some(v[n / 2])
    } else {
        Some((v[n / 2 - 1] + v[n / 2]) / 2.0)
    }
}

pub(super) fn template_groupby_ext(ds: &Dataset, rng: &mut Rng) -> Query {
    let variant = rng.below(5);
    match variant {
        0 => {
            // GROUP BY sym, qty (both nullable keys).
            let mut groups: SymQtyGroups<'_> = Vec::new();
            for r in &ds.trades {
                let key = (r.sym.clone(), r.qty);
                match groups.iter_mut().find(|(k, _)| *k == key) {
                    Some((_, rows)) => rows.push(r),
                    None => groups.push((key, vec![r])),
                }
            }
            groups.sort_by(|a, b| {
                cmp_opt(&a.0 .0, &b.0 .0, false).then_with(|| cmp_opt(&a.0 .1, &b.0 .1, false))
            });
            let expected: Vec<Vec<Value>> = groups
                .iter()
                .map(|(k, rows)| {
                    let a = Aggs::of(rows);
                    vec![
                        v_sym(&k.0),
                        v_opt_long(k.1),
                        a.count_star(),
                        a.sum_px(),
                        a.avg_px(),
                    ]
                })
                .collect();
            Query {
                name: "groupby_sym_qty".to_string(),
                sql: "SELECT sym, qty, count(*), sum(px), avg(px) FROM trades \
                      GROUP BY sym, qty ORDER BY sym, qty"
                    .to_string(),
                expected,
                unordered: false,
            }
        }
        1 => {
            // GROUP BY date_trunc('hour', ts).
            let hour_ns = 3600 * NS_SEC;
            let mut groups: BTreeMap<i64, Vec<&Row>> = BTreeMap::new();
            for r in &ds.trades {
                let h = r.ts - r.ts.rem_euclid(hour_ns);
                groups.entry(h).or_default().push(r);
            }
            let expected: Vec<Vec<Value>> = groups
                .iter()
                .map(|(h, rows)| {
                    let a = Aggs::of(rows);
                    vec![
                        Value::Timestamp(*h),
                        a.count_star(),
                        a.sum_px(),
                        a.avg_px(),
                        a.count_px(),
                    ]
                })
                .collect();
            Query {
                name: "groupby_trunc_hour".to_string(),
                sql: "SELECT date_trunc('hour', ts) AS h, count(*), sum(px), avg(px), count(px) \
                      FROM trades GROUP BY h ORDER BY h"
                    .to_string(),
                expected,
                unordered: false,
            }
        }
        2 => {
            // Distinct counts, population stddev/variance, median by sym.
            let mut groups: BTreeMap<Option<String>, Vec<&Row>> = BTreeMap::new();
            for r in &ds.trades {
                groups.entry(r.sym.clone()).or_default().push(r);
            }
            let mut expected: Vec<Vec<Value>> = Vec::new();
            for (sym, aggs) in group_agg_rows(&groups) {
                let distinct_qty = {
                    let mut seen: Vec<i64> = Vec::new();
                    for r in &groups[&sym] {
                        if let (Some(_), Some(q)) = (r.px.opt(), r.qty) {
                            if !seen.contains(&q) {
                                seen.push(q);
                            }
                        }
                    }
                    // count(distinct qty): null qty rows skipped; the
                    // qty above is paired with non-null px only in this
                    // loop guard -- recompute properly below.
                    let _ = seen;
                    let mut s: Vec<i64> = Vec::new();
                    for r in &groups[&sym] {
                        if let Some(q) = r.qty {
                            if !s.contains(&q) {
                                s.push(q);
                            }
                        }
                    }
                    s.len() as i64
                };
                let distinct_px = {
                    let mut s: Vec<f64> = Vec::new();
                    for r in &groups[&sym] {
                        if let Some(p) = r.px.opt() {
                            if !s.contains(&p) {
                                s.push(p);
                            }
                        }
                    }
                    s.len() as i64
                };
                let (var_pop, std_pop) = if aggs.px_vals.is_empty() {
                    (Value::Null, Value::Null)
                } else {
                    let mean = aggs.px_vals.iter().sum::<f64>() / aggs.px_vals.len() as f64;
                    let var = aggs
                        .px_vals
                        .iter()
                        .map(|x| (x - mean) * (x - mean))
                        .sum::<f64>()
                        / aggs.px_vals.len() as f64;
                    (Value::Float(var), Value::Float(var.sqrt()))
                };
                expected.push(vec![
                    v_sym(&sym),
                    Value::Long(distinct_px),
                    Value::Long(distinct_qty),
                    var_pop,
                    std_pop,
                    v_opt_f64(median_of(&aggs.px_vals)),
                ]);
            }
            Query {
                name: "groupby_distinct_stats".to_string(),
                sql: "SELECT sym, count(DISTINCT px), count(DISTINCT qty), var_pop(px), \
                      stddev_pop(px), median(px) FROM trades GROUP BY sym ORDER BY sym"
                    .to_string(),
                expected,
                unordered: false,
            }
        }
        4 => {
            // GROUP BY date_trunc(unit, ts), PostgreSQL semantics
            // (week = ISO Monday).  Hand-computed boundary cases
            // live in `date_trunc_calendar_boundaries`.
            let unit = *rng.pick(&["day", "week", "month", "quarter", "year"]);
            let trunc_ref = |ts: i64| -> i64 {
                let days = ts.div_euclid(NS_DAY);
                match unit {
                    "week" => {
                        let dow = (days + 3).rem_euclid(7);
                        (days - dow) * NS_DAY
                    }
                    "month" | "quarter" | "year" => {
                        let (y, m, _) = civil_from_days(days);
                        let tm = match unit {
                            "year" => 1,
                            "quarter" => (i64::from(m) - 1) / 3 * 3 + 1,
                            _ => i64::from(m),
                        };
                        days_from_civil(y, tm, 1) * NS_DAY
                    }
                    _ => ts - ts.rem_euclid(NS_DAY),
                }
            };
            let mut groups: BTreeMap<i64, Vec<&Row>> = BTreeMap::new();
            for r in &ds.trades {
                let d = trunc_ref(r.ts);
                groups.entry(d).or_default().push(r);
            }
            let expected: Vec<Vec<Value>> = groups
                .iter()
                .map(|(d, rows)| {
                    let a = Aggs::of(rows);
                    vec![
                        Value::Timestamp(*d),
                        a.count_star(),
                        a.sum_px(),
                        a.count_px(),
                    ]
                })
                .collect();
            Query {
                name: format!("groupby_trunc_{unit}"),
                sql: format!(
                    "SELECT date_trunc('{unit}', ts) AS d, count(*), sum(px), count(px) \
                     FROM trades GROUP BY d ORDER BY d"
                ),
                expected,
                unordered: false,
            }
        }
        _ => {
            // GROUP BY qty only.
            let mut groups: Vec<(Option<i64>, Vec<&Row>)> = Vec::new();
            for r in &ds.trades {
                match groups.iter_mut().find(|(k, _)| *k == r.qty) {
                    Some((_, rows)) => rows.push(r),
                    None => groups.push((r.qty, vec![r])),
                }
            }
            groups.sort_by(|a, b| cmp_opt(&a.0, &b.0, false));
            let expected: Vec<Vec<Value>> = groups
                .iter()
                .map(|(k, rows)| {
                    let a = Aggs::of(rows);
                    vec![v_opt_long(*k), a.count_star(), a.sum_qty(), a.avg_px()]
                })
                .collect();
            Query {
                name: "groupby_qty".to_string(),
                sql: "SELECT qty, count(*), sum(qty), avg(px) FROM trades \
                      GROUP BY qty ORDER BY qty"
                    .to_string(),
                expected,
                unordered: false,
            }
        }
    }
}
