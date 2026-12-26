use super::*;

fn asof_match_filtered<'a>(
    left: &Row,
    quotes: &'a [Row],
    strict: bool,
    tol_ns: Option<i64>,
    residual: &dyn Fn(&Row, &Row) -> bool,
    with_sym_key: bool,
) -> Option<&'a Row> {
    let mut best: Option<&Row> = None;
    for q in quotes {
        if with_sym_key {
            let sym_eq = match (&left.sym, &q.sym) {
                (Some(a), Some(b)) => a == b,
                _ => false,
            };
            if !sym_eq {
                continue;
            }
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
        if !residual(left, q) {
            continue;
        }
        match best {
            Some(cur) if (cur.ts, cur.id) >= (q.ts, q.id) => {}
            _ => best = Some(q),
        }
    }
    best
}

fn template_asof_extra(ds: &Dataset, rng: &mut Rng) -> Query {
    let variant = rng.below(4);
    match variant {
        0 => {
            // Residual right-side predicate.
            let strict = rng.chance(30);
            let pairs: Vec<(&Row, Option<&Row>)> = ds
                .trades
                .iter()
                .map(|l| {
                    (
                        l,
                        asof_match_filtered(
                            l,
                            &ds.quotes,
                            strict,
                            None,
                            &|_, q| q.qty.is_some_and(|x| x >= 3),
                            true,
                        ),
                    )
                })
                .collect();
            let mut joined: Vec<Vec<Value>> = pairs
                .iter()
                .map(|(l, m)| {
                    let mut row = vec![
                        Value::Long(l.id),
                        Value::Timestamp(l.ts),
                        v_opt_f64(l.px.opt()),
                    ];
                    match m {
                        Some(q) => row.extend([v_opt_f64(q.px.opt()), Value::Long(q.id)]),
                        None => row.extend([Value::Null, Value::Null]),
                    }
                    row
                })
                .collect();
            joined.sort_by(|a, b| a[1].cmp_value(&b[1]).then(a[0].cmp_value(&b[0])));
            let join = if strict {
                "LT JOIN quotes q ON (t.sym = q.sym AND q.qty >= 3)"
            } else {
                "ASOF JOIN quotes q ON (t.sym = q.sym AND q.qty >= 3)"
            };
            Query {
                name: "asof_residual".to_string(),
                sql: format!(
                    "SELECT t.id, t.ts, t.px, q.px, q.id FROM trades t {join} ORDER BY t.ts, t.id"
                ),
                expected: joined,
                unordered: false,
            }
        }
        1 => {
            // Extra equality key on qty.
            let pairs: Vec<(&Row, Option<&Row>)> = ds
                .trades
                .iter()
                .map(|l| {
                    (
                        l,
                        asof_match_filtered(
                            l,
                            &ds.quotes,
                            false,
                            None,
                            &|l, q| matches!((l.qty, q.qty), (Some(a), Some(b)) if a == b),
                            true,
                        ),
                    )
                })
                .collect();
            let mut joined: Vec<Vec<Value>> = pairs
                .iter()
                .map(|(l, m)| {
                    let mut row = vec![Value::Long(l.id), v_sym(&l.sym), Value::Timestamp(l.ts)];
                    match m {
                        Some(q) => row.extend([v_opt_f64(q.px.opt()), Value::Long(q.id)]),
                        None => row.extend([Value::Null, Value::Null]),
                    }
                    row
                })
                .collect();
            joined.sort_by(|a, b| {
                a[2].cmp_value(&b[2])
                    .then_with(|| cmp_opt(&text_of(&a[1]), &text_of(&b[1]), false))
                    .then(a[0].cmp_value(&b[0]))
            });
            Query {
                name: "asof_qty_key".to_string(),
                sql: "SELECT t.id, t.sym, t.ts, q.px, q.id FROM trades t \
                      ASOF JOIN quotes q ON (t.sym = q.sym AND t.qty = q.qty) \
                      ORDER BY t.ts, t.sym, t.id"
                    .to_string(),
                expected: joined,
                unordered: false,
            }
        }
        2 => {
            // ASOF aggregate grouped by left sym.
            let mut groups: BTreeMap<Option<String>, Vec<(f64, Option<f64>)>> = BTreeMap::new();
            for l in &ds.trades {
                let m = asof_match_filtered(
                    l,
                    &ds.quotes,
                    false,
                    Some(3600 * NS_SEC),
                    &|_, _| true,
                    true,
                );
                let bid = m.and_then(|q| q.px.opt());
                groups
                    .entry(l.sym.clone())
                    .or_default()
                    .push((l.px.opt().unwrap_or(0.0), bid));
            }
            let mut keys: Vec<Option<String>> = groups.keys().cloned().collect();
            keys.sort_by(|a, b| cmp_opt(a, b, false));
            let expected: Vec<Vec<Value>> = keys
                .iter()
                .map(|k| {
                    let rows = &groups[k];
                    let cnt_bid = rows.iter().filter(|(_, b)| b.is_some()).count() as i64;
                    let sum_bid: Option<f64> =
                        rows.iter().filter_map(|(_, b)| *b).reduce(|a, b| a + b);
                    vec![
                        v_sym(k),
                        Value::Long(rows.len() as i64),
                        Value::Long(cnt_bid),
                        v_opt_f64(sum_bid),
                    ]
                })
                .collect();
            Query {
                name: "asof_groupby_sym".to_string(),
                sql: "SELECT t.sym, count(*), count(q.px), sum(q.px) FROM trades t \
                      ASOF JOIN quotes q ON (t.sym = q.sym) TOLERANCE 1h \
                      GROUP BY t.sym ORDER BY t.sym"
                    .to_string(),
                expected,
                unordered: false,
            }
        }
        _ => {
            // Latest-on with an unknown-symbol filter: empty result.
            Query {
                name: "latest_empty".to_string(),
                sql: "SELECT sym, ts, px, qty, id FROM trades LATEST ON ts \
                      PARTITION BY sym WHERE sym = 'ZZZ' ORDER BY sym"
                    .to_string(),
                expected: Vec::new(),
                unordered: false,
            }
        }
    }
}

fn template_empty_shapes(_ds: &Dataset, rng: &mut Rng) -> Query {
    // Impossible filter ('ZZZ' never inserted): SAMPLE BY (with or
    // without FILL) and GROUP BY must return zero rows.  The
    // ungrouped-aggregate-on-empty case is covered by
    // template_global_agg.
    match rng.below(3) {
        0 => Query {
            name: "sample_empty".to_string(),
            sql: "SELECT ts, sym, count(*), sum(px) FROM trades WHERE sym = 'ZZZ' \
                  SAMPLE BY 15m ORDER BY ts, sym"
                .to_string(),
            expected: Vec::new(),
            unordered: false,
        },
        1 => Query {
            name: "sample_fill_empty".to_string(),
            sql: "SELECT ts, sym, count(*), sum(px) FROM trades WHERE sym = 'ZZZ' \
                  SAMPLE BY 15m FILL(NULL) ORDER BY ts, sym"
                .to_string(),
            expected: Vec::new(),
            unordered: false,
        },
        _ => Query {
            name: "groupby_empty".to_string(),
            sql: "SELECT sym, count(*), sum(px) FROM trades WHERE sym = 'ZZZ' \
                  GROUP BY sym ORDER BY sym"
                .to_string(),
            expected: Vec::new(),
            unordered: false,
        },
    }
}

/// Round-half-to-even for the CAST(float AS LONG) reference
/// (PostgreSQL `rint` semantics, matching the engine).
fn rint_i64(x: f64) -> i64 {
    x.round_ties_even() as i64
}

fn template_join(ds: &Dataset, rng: &mut Rng) -> Query {
    let variant = rng.below(4);
    let left = variant >= 2;
    let residual: Option<f64> = match variant {
        1 => Some(*rng.pick(&[15.0, 40.0, 100.0])),
        3 => Some(*rng.pick(&[15.0, 40.0])),
        _ => None,
    };
    // (t.ts, t.id, q.ts, q.id, row) — q parts None for LEFT misses.
    let mut keyed: Vec<JoinKeyedRow> = Vec::new();
    for t in &ds.trades {
        let mut matched = false;
        for q in &ds.quotes {
            let sym_eq = matches!((&t.sym, &q.sym), (Some(a), Some(b)) if a == b);
            if !sym_eq {
                continue;
            }
            if let Some(thr) = residual {
                if !q.px.opt().is_some_and(|p| p > thr) {
                    continue;
                }
            }
            matched = true;
            keyed.push((
                t.ts,
                t.id,
                Some(q.ts),
                Some(q.id),
                vec![
                    Value::Long(t.id),
                    v_sym(&t.sym),
                    Value::Timestamp(t.ts),
                    v_opt_f64(t.px.opt()),
                    Value::Long(q.id),
                    v_sym(&q.sym),
                    Value::Timestamp(q.ts),
                    v_opt_f64(q.px.opt()),
                ],
            ));
        }
        if left && !matched {
            keyed.push((
                t.ts,
                t.id,
                None,
                None,
                vec![
                    Value::Long(t.id),
                    v_sym(&t.sym),
                    Value::Timestamp(t.ts),
                    v_opt_f64(t.px.opt()),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Null,
                ],
            ));
        }
    }
    keyed.sort_by(|a, b| {
        a.0.cmp(&b.0)
            .then(a.1.cmp(&b.1))
            .then_with(|| cmp_opt(&a.2, &b.2, false))
            .then_with(|| cmp_opt(&a.3, &b.3, false))
    });
    let expected: Vec<Vec<Value>> = keyed.into_iter().map(|(_, _, _, _, r)| r).collect();
    let join_kw = if left { "LEFT JOIN" } else { "JOIN" };
    let res_sql = match residual {
        Some(thr) => format!(" AND q.px > {thr}"),
        None => String::new(),
    };
    Query {
        name: format!("join_{}", if left { "left" } else { "inner" }),
        sql: format!(
            "SELECT t.id, t.sym, t.ts, t.px, q.id, q.sym, q.ts, q.px \
             FROM trades t {join_kw} quotes q ON t.sym = q.sym{res_sql} \
             ORDER BY t.ts, t.id, q.ts, q.id"
        ),
        expected,
        unordered: false,
    }
}

fn template_subquery(ds: &Dataset, rng: &mut Rng) -> Query {
    match rng.below(4) {
        0 => {
            // Scalar subquery in WHERE (avg over one symbol).
            let sym = *rng.pick(&["AAA", "BBB", "CCC", "ZZZ"]);
            let vals: Vec<f64> = ds
                .trades
                .iter()
                .filter(|r| r.sym.as_deref() == Some(sym))
                .filter_map(|r| r.px.opt())
                .collect();
            let avg: Option<f64> = if vals.is_empty() {
                None
            } else {
                Some(vals.iter().sum::<f64>() / vals.len() as f64)
            };
            let mut keyed: Vec<(i64, i64, Vec<Value>)> = Vec::new();
            for r in &ds.trades {
                if let (Some(px), Some(a)) = (r.px.opt(), avg) {
                    if px > a {
                        keyed.push((r.ts, r.id, vec![Value::Long(r.id), Value::Float(px)]));
                    }
                }
            }
            keyed.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
            Query {
                name: "subq_scalar_where".to_string(),
                sql: format!(
                    "SELECT id, px FROM trades WHERE px > \
                     (SELECT avg(px) FROM trades WHERE sym = '{sym}') ORDER BY ts, id"
                ),
                expected: keyed.into_iter().map(|(_, _, r)| r).collect(),
                unordered: false,
            }
        }
        1 => {
            // IN / NOT IN subquery with full 3VL (quotes may hold a
            // NULL sym, which makes NOT IN never-true).
            let negated = rng.chance(50);
            let thr = *rng.pick(&[15.0, 25.0, 40.0, 100.0]);
            let set_syms: Vec<Option<String>> = ds
                .quotes
                .iter()
                .filter(|q| q.px.opt().is_some_and(|p| p > thr))
                .map(|q| q.sym.clone())
                .collect();
            let has_null = set_syms.iter().any(Option::is_none);
            let mut keyed: Vec<(i64, i64, Vec<Value>)> = Vec::new();
            for r in &ds.trades {
                let keep = match &r.sym {
                    Some(s) => {
                        let eq = set_syms.iter().any(|x| x.as_ref() == Some(s));
                        if negated {
                            !eq && !has_null
                        } else {
                            eq
                        }
                    }
                    None => false,
                };
                if keep {
                    keyed.push((r.ts, r.id, vec![Value::Long(r.id)]));
                }
            }
            keyed.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
            Query {
                name: if negated {
                    "subq_not_in".to_string()
                } else {
                    "subq_in".to_string()
                },
                sql: format!(
                    "SELECT id FROM trades WHERE sym {}IN \
                     (SELECT sym FROM quotes WHERE px > {thr}) ORDER BY ts, id",
                    if negated { "NOT " } else { "" }
                ),
                expected: keyed.into_iter().map(|(_, _, r)| r).collect(),
                unordered: false,
            }
        }
        2 => {
            // FROM-subquery (grouped) with an outer filter.
            let k = rng.below(4) as i64;
            let mut groups: BTreeMap<Option<String>, Vec<&Row>> = BTreeMap::new();
            for r in &ds.trades {
                groups.entry(r.sym.clone()).or_default().push(r);
            }
            let expected: Vec<Vec<Value>> = group_agg_rows(&groups)
                .into_iter()
                .filter(|(_, a)| matches!(a.count_star(), Value::Long(c) if c >= k))
                .map(|(sym, a)| vec![v_sym(&sym), a.count_star(), a.sum_px()])
                .collect();
            Query {
                name: "subq_from".to_string(),
                sql: format!(
                    "SELECT sym, c, s FROM (SELECT sym, count(*) AS c, sum(px) AS s \
                     FROM trades GROUP BY sym) d WHERE c >= {k} ORDER BY sym"
                ),
                expected,
                unordered: false,
            }
        }
        _ => {
            // Scalar subquery in the SELECT list.
            let mx = ds.quotes.iter().filter_map(|q| q.px.opt()).reduce(f64::max);
            let mut rows_sorted: Vec<&Row> = ds.trades.iter().collect();
            rows_sorted.sort_by_key(|r| r.id);
            let expected: Vec<Vec<Value>> = rows_sorted
                .iter()
                .map(|r| vec![Value::Long(r.id), v_opt_f64(mx)])
                .collect();
            Query {
                name: "subq_scalar_select".to_string(),
                sql: "SELECT id, (SELECT max(px) FROM quotes) AS mx FROM trades ORDER BY id"
                    .to_string(),
                expected,
                unordered: false,
            }
        }
    }
}

fn template_cte(ds: &Dataset, rng: &mut Rng) -> Query {
    match rng.below(2) {
        0 => {
            let k = 1 + rng.below(3) as i64;
            let mut groups: BTreeMap<Option<String>, Vec<&Row>> = BTreeMap::new();
            for r in &ds.trades {
                groups.entry(r.sym.clone()).or_default().push(r);
            }
            let expected: Vec<Vec<Value>> = group_agg_rows(&groups)
                .into_iter()
                .filter(|(_, a)| matches!(a.count_star(), Value::Long(c) if c >= k))
                .map(|(sym, a)| vec![v_sym(&sym), a.count_star()])
                .collect();
            Query {
                name: "cte_groupby".to_string(),
                sql: format!(
                    "WITH a AS (SELECT sym, count(*) AS c FROM trades GROUP BY sym) \
                     SELECT sym, c FROM a WHERE c >= {k} ORDER BY sym"
                ),
                expected,
                unordered: false,
            }
        }
        _ => {
            let thr = *rng.pick(&[15.0, 30.0, 40.0, 100.0]);
            let mut keyed: Vec<(i64, i64, Vec<Value>)> = Vec::new();
            for r in &ds.trades {
                if r.px.opt().is_some_and(|p| p >= thr) {
                    keyed.push((r.ts, r.id, vec![Value::Long(r.id)]));
                }
            }
            keyed.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.cmp(&b.1)));
            Query {
                name: "cte_filter".to_string(),
                sql: format!(
                    "WITH big AS (SELECT sym, px, ts, id FROM trades WHERE px >= {thr}) \
                     SELECT id FROM big ORDER BY ts, id"
                ),
                expected: keyed.into_iter().map(|(_, _, r)| r).collect(),
                unordered: false,
            }
        }
    }
}

fn template_distinct(ds: &Dataset, rng: &mut Rng) -> Query {
    match rng.below(3) {
        0 => {
            let mut vals: Vec<Option<String>> = ds.trades.iter().map(|r| r.sym.clone()).collect();
            vals.sort_by(|a, b| cmp_opt(a, b, false));
            vals.dedup();
            Query {
                name: "distinct_sym".to_string(),
                sql: "SELECT DISTINCT sym FROM trades ORDER BY sym".to_string(),
                expected: vals.iter().map(|s| vec![v_sym(s)]).collect(),
                unordered: false,
            }
        }
        1 => {
            let mut vals: Vec<(Option<String>, Option<i64>)> =
                ds.trades.iter().map(|r| (r.sym.clone(), r.qty)).collect();
            vals.sort_by(|a, b| {
                cmp_opt(&a.0, &b.0, false).then_with(|| cmp_opt(&a.1, &b.1, false))
            });
            vals.dedup();
            Query {
                name: "distinct_sym_qty".to_string(),
                sql: "SELECT DISTINCT sym, qty FROM trades ORDER BY sym, qty".to_string(),
                expected: vals
                    .iter()
                    .map(|(s, q)| vec![v_sym(s), v_opt_long(*q)])
                    .collect(),
                unordered: false,
            }
        }
        _ => {
            let mut vals: Vec<Option<f64>> = ds.trades.iter().map(|r| r.px.opt()).collect();
            vals.sort_by(|a, b| match (a, b) {
                (None, None) => Ordering::Equal,
                (None, Some(_)) => Ordering::Greater,
                (Some(_), None) => Ordering::Less,
                (Some(x), Some(y)) => x.partial_cmp(y).unwrap_or(Ordering::Equal),
            });
            vals.dedup_by(|a, b| match (a, b) {
                (Some(x), Some(y)) => x == y,
                (None, None) => true,
                _ => false,
            });
            Query {
                name: "distinct_px".to_string(),
                sql: "SELECT DISTINCT px FROM trades ORDER BY px".to_string(),
                expected: vals.iter().map(|p| vec![v_opt_f64(*p)]).collect(),
                unordered: false,
            }
        }
    }
}

fn template_having(ds: &Dataset, rng: &mut Rng) -> Query {
    match rng.below(4) {
        0 => {
            let k = 1 + rng.below(5) as i64;
            let mut groups: BTreeMap<Option<String>, Vec<&Row>> = BTreeMap::new();
            for r in &ds.trades {
                groups.entry(r.sym.clone()).or_default().push(r);
            }
            let expected: Vec<Vec<Value>> = group_agg_rows(&groups)
                .into_iter()
                .filter(|(_, a)| matches!(a.count_star(), Value::Long(c) if c >= k))
                .map(|(sym, a)| vec![v_sym(&sym), a.count_star()])
                .collect();
            Query {
                name: "having_count".to_string(),
                sql: format!(
                    "SELECT sym, count(*) FROM trades GROUP BY sym \
                     HAVING count(*) >= {k} ORDER BY sym"
                ),
                expected,
                unordered: false,
            }
        }
        1 => {
            let mut groups: BTreeMap<Option<String>, Vec<&Row>> = BTreeMap::new();
            for r in &ds.trades {
                groups.entry(r.sym.clone()).or_default().push(r);
            }
            let expected: Vec<Vec<Value>> = group_agg_rows(&groups)
                .into_iter()
                .filter(|(_, a)| a.sum_px() != Value::Null)
                .map(|(sym, a)| vec![v_sym(&sym), a.sum_px()])
                .collect();
            Query {
                name: "having_sum_not_null".to_string(),
                sql: "SELECT sym, sum(px) FROM trades GROUP BY sym \
                      HAVING sum(px) IS NOT NULL ORDER BY sym"
                    .to_string(),
                expected,
                unordered: false,
            }
        }
        2 => {
            let k = rng.below((ds.trades.len() + 3) as u64) as i64;
            let expected: Vec<Vec<Value>> = if (ds.trades.len() as i64) > k {
                vec![vec![Value::Long(ds.trades.len() as i64)]]
            } else {
                Vec::new()
            };
            Query {
                name: "having_ungrouped".to_string(),
                sql: format!("SELECT count(*) FROM trades HAVING count(*) > {k}"),
                expected,
                unordered: false,
            }
        }
        _ => {
            let thr = *rng.pick(&[10.0, 25.0, 40.0, 75.0]);
            let mut groups: BTreeMap<Option<String>, Vec<&Row>> = BTreeMap::new();
            for r in &ds.trades {
                groups.entry(r.sym.clone()).or_default().push(r);
            }
            let expected: Vec<Vec<Value>> = group_agg_rows(&groups)
                .into_iter()
                .filter(|(_, a)| matches!(a.avg_px(), Value::Float(x) if x >= thr))
                .map(|(sym, a)| vec![v_sym(&sym), a.avg_px()])
                .collect();
            Query {
                name: "having_avg".to_string(),
                sql: format!(
                    "SELECT sym, avg(px) FROM trades GROUP BY sym \
                     HAVING avg(px) >= {thr} ORDER BY sym"
                ),
                expected,
                unordered: false,
            }
        }
    }
}

fn template_expr(ds: &Dataset, _rng: &mut Rng) -> Query {
    let mut rows_sorted: Vec<&Row> = ds.trades.iter().collect();
    rows_sorted.sort_by_key(|r| r.id);
    let expected: Vec<Vec<Value>> = rows_sorted
        .iter()
        .map(|r| {
            let px = r.px.opt();
            let px_qty: Value = match (px, r.qty) {
                (Some(p), Some(q)) => Value::Float(p + q as f64),
                _ => Value::Null,
            };
            let qty_half: Value = r.qty.map_or(Value::Null, |q| Value::Long(q / 2));
            let coalesce_px = px.map_or(Value::Float(-1.0), Value::Float);
            let coalesce_qty = Value::Long(r.qty.unwrap_or(-1));
            let upper: Value = match &r.sym {
                Some(s) => Value::Text(s.to_uppercase()),
                None => Value::Null,
            };
            let len: Value = r
                .sym
                .as_ref()
                .map_or(Value::Null, |s| Value::Long(s.chars().count() as i64));
            let cast_d: Value = r.qty.map_or(Value::Null, |q| Value::Float(q as f64));
            let cast_l: Value = px.map_or(Value::Null, |p| Value::Long(rint_i64(p)));
            let concat: Value = match &r.sym {
                Some(s) => Value::Text(format!("{s}!")),
                None => Value::Null,
            };
            let (greatest, least): (Value, Value) = {
                let mut vs: Vec<f64> = Vec::new();
                if let Some(p) = px {
                    vs.push(p);
                }
                if let Some(q) = r.qty {
                    vs.push(q as f64);
                }
                match vs.iter().copied().reduce(f64::max) {
                    Some(mx) => {
                        let mn = vs.iter().copied().reduce(f64::min).unwrap_or(mx);
                        (Value::Float(mx), Value::Float(mn))
                    }
                    None => (Value::Null, Value::Null),
                }
            };
            let case_v: Value = Value::Text(if r.qty.is_none() {
                "none".to_string()
            } else {
                "some".to_string()
            });
            vec![
                Value::Long(r.id),
                px_qty,
                qty_half,
                coalesce_px,
                coalesce_qty,
                upper,
                len,
                cast_d,
                cast_l,
                concat,
                greatest,
                least,
                case_v,
            ]
        })
        .collect();
    Query {
        name: "expr_mixed".to_string(),
        sql: "SELECT id, px + qty, qty / 2, coalesce(px, -1.0), coalesce(qty, -1), \
              upper(sym), length(sym), CAST(qty AS DOUBLE), CAST(px AS LONG), \
              sym || '!', greatest(px, qty), least(px, qty), \
              CASE WHEN qty IS NULL THEN 'none' ELSE 'some' END \
              FROM trades ORDER BY id"
            .to_string(),
        expected,
        unordered: false,
    }
}

fn template_null_order(ds: &Dataset, rng: &mut Rng) -> Query {
    // Explicit NULLS FIRST/LAST + LIMIT/OFFSET over a nullable key.
    let col = *rng.pick(&["px", "qty", "sym"]);
    let desc = rng.chance(50);
    let nulls_first: Option<bool> = match rng.below(3) {
        0 => None,
        1 => Some(true),
        _ => Some(false),
    };
    let limit = rng.below(14) as i64;
    let offset = rng.below(7) as i64;
    let nulls_is_first = match nulls_first {
        Some(v) => v,
        None => desc, // PG default: DESC -> NULLS FIRST
    };
    let mut rows: Vec<&Row> = ds.trades.iter().collect();
    let key_of = |r: &Row| -> Value {
        match col {
            "px" => v_opt_f64(r.px.opt()),
            "qty" => v_opt_long(r.qty),
            _ => v_sym(&r.sym),
        }
    };
    rows.sort_by(|a, b| {
        let (ka, kb) = (key_of(a), key_of(b));
        let o = match (&ka, &kb) {
            (Value::Null, Value::Null) => Ordering::Equal,
            (Value::Null, _) => {
                if nulls_is_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (_, Value::Null) => {
                if nulls_is_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            _ => {
                let c = ka.cmp_value(&kb);
                if desc {
                    c.reverse()
                } else {
                    c
                }
            }
        };
        o.then(a.id.cmp(&b.id))
    });
    let total = rows.len() as i64;
    let lo = (offset.min(total)) as usize;
    let hi = ((offset + limit).min(total)) as usize;
    let expected: Vec<Vec<Value>> = rows[lo..hi]
        .iter()
        .map(|r| vec![Value::Long(r.id), key_of(r)])
        .collect();
    let dir_sql = if desc { " DESC" } else { "" };
    let nulls_sql = match nulls_first {
        Some(true) => " NULLS FIRST",
        Some(false) => " NULLS LAST",
        None => "",
    };
    Query {
        name: format!("null_order_{col}"),
        sql: format!(
            "SELECT id, {col} FROM trades ORDER BY {col}{dir_sql}{nulls_sql}, id \
             LIMIT {limit} OFFSET {offset}"
        ),
        expected,
        unordered: false,
    }
}

pub(super) fn queries_for(ds: &Dataset, case: u64) -> Vec<Query> {
    let mut rng = Rng::new(ds.seed ^ 0xABCD_EF01_2345_6789);
    let mut out = Vec::new();
    // Rotating core templates: every case runs 4-5 distinct shapes.
    let slot = case % 12;
    match slot {
        0 => out.push(template_groupby(ds, &mut rng)),
        1 => out.push(template_sample(ds, &mut rng)),
        2 => out.push(template_sample_fill(ds, &mut rng)),
        3 => out.push(template_asof(ds, &mut rng)),
        4 => out.push(template_latest(ds, &mut rng)),
        5 => out.push(template_window_rows(ds, &mut rng)),
        6 => out.push(template_window_rank_lag(ds, &mut rng)),
        7 => out.push(template_order_limit(ds, &mut rng)),
        8 => out.push(template_where_order(ds, &mut rng)),
        9 => out.push(template_global_agg(ds, &mut rng)),
        10 => out.push(template_sample_fill(ds, &mut rng)),
        _ => out.push(template_window_rows(ds, &mut rng)),
    }
    // A second, case-dependent shape.
    match (case / 12) % 8 {
        0 => out.push(template_sample(ds, &mut rng)),
        1 => out.push(template_asof(ds, &mut rng)),
        2 => out.push(template_groupby(ds, &mut rng)),
        3 => out.push(template_latest(ds, &mut rng)),
        4 => out.push(template_window_rank_lag(ds, &mut rng)),
        5 => out.push(template_groupby_ext(ds, &mut rng)),
        6 => out.push(template_asof_extra(ds, &mut rng)),
        _ => out.push(template_where_order(ds, &mut rng)),
    }
    if case.is_multiple_of(11) {
        out.push(template_groupby_ext(ds, &mut rng));
    }
    if case.is_multiple_of(13) {
        out.push(template_asof_extra(ds, &mut rng));
    }
    if case.is_multiple_of(17) {
        out.push(template_empty_shapes(ds, &mut rng));
    }
    if case.is_multiple_of(50) {
        // Large case: ASOF at gallop scale + a SAMPLE BY.
        out.push(template_asof(ds, &mut rng));
        out.push(template_sample_fill(ds, &mut rng));
    }
    if ds.unique_ts {
        out.push(template_topk_single(ds, &mut rng));
    } else if case.is_multiple_of(3) {
        out.push(template_order_limit(ds, &mut rng));
    }
    if case.is_multiple_of(7) {
        out.push(template_global_agg(ds, &mut rng));
    }
    // surface: joins, subqueries, CTEs, DISTINCT, HAVING,
    // mixed-type expressions and explicit NULL ordering.
    if case % 5 == 2 {
        out.push(template_join(ds, &mut rng));
    }
    if case % 6 == 3 {
        out.push(template_subquery(ds, &mut rng));
    }
    if case % 7 == 4 {
        out.push(template_distinct(ds, &mut rng));
    }
    if case % 9 == 5 {
        out.push(template_having(ds, &mut rng));
    }
    if case % 10 == 6 {
        out.push(template_expr(ds, &mut rng));
    }
    if case % 11 == 7 {
        out.push(template_null_order(ds, &mut rng));
    }
    if case % 12 == 8 {
        out.push(template_cte(ds, &mut rng));
    }
    out
}

// ---------------------------------------------------------------------
// Comparison
// ---------------------------------------------------------------------

fn fmt_val(v: &Value) -> String {
    match v {
        Value::Null => "NULL".to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Long(x) => x.to_string(),
        Value::Float(x) => {
            if x.is_nan() {
                "NaN".to_string()
            } else {
                format!("{x}")
            }
        }
        Value::Text(s) => s.clone(),
        Value::Timestamp(ns) => fmt_ts(*ns),
        Value::Date(_) | Value::Time(_) | Value::TimestampTz(_) | Value::Interval(_) => {
            v.to_text().unwrap_or_else(|| "NULL".to_string())
        }
        Value::Numeric(d) => d.to_display_string(),
        Value::Uuid(u) => u.to_string(),
    }
}

pub(super) fn fmt_rows(rows: &[Vec<Value>]) -> String {
    rows.iter()
        .map(|r| r.iter().map(fmt_val).collect::<Vec<_>>().join("\t"))
        .collect::<Vec<_>>()
        .join("\n")
}

pub(super) fn values_eq(a: &Value, b: &Value) -> bool {
    fn close(x: f64, y: f64) -> bool {
        if x.is_nan() && y.is_nan() {
            return true;
        }
        (x - y).abs() <= 1e-9 * (1.0 + x.abs().max(y.abs()))
    }
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Bool(x), Value::Bool(y)) => x == y,
        (Value::Long(x), Value::Long(y)) => x == y,
        (Value::Float(x), Value::Float(y)) => close(*x, *y),
        (Value::Long(x), Value::Float(y)) => close(*x as f64, *y),
        (Value::Float(x), Value::Long(y)) => close(*x, *y as f64),
        (Value::Text(x), Value::Text(y)) => x == y,
        (Value::Timestamp(x), Value::Timestamp(y)) => x == y,
        (Value::Time(x), Value::Time(y)) => x == y,
        (Value::TimestampTz(x), Value::TimestampTz(y)) => x == y,
        (Value::Interval(x), Value::Interval(y)) => x == y,
        (Value::Numeric(x), Value::Numeric(y)) => x == y,
        (Value::Long(x), Value::Numeric(y)) => *y == Decimal::from_i64(*x),
        (Value::Numeric(x), Value::Long(y)) => *x == Decimal::from_i64(*y),
        _ => false,
    }
}

pub(super) fn rows_eq(a: &[Vec<Value>], b: &[Vec<Value>]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b.iter()).all(|(x, y)| {
            x.len() == y.len() && x.iter().zip(y.iter()).all(|(u, v)| values_eq(u, v))
        })
}

pub(super) fn sort_rows_for_compare(rows: &mut [Vec<Value>]) {
    rows.sort_by(|a, b| {
        for (x, y) in a.iter().zip(b.iter()) {
            let o = match (x, y) {
                (Value::Null, Value::Null) => Ordering::Equal,
                (Value::Null, _) => Ordering::Greater,
                (_, Value::Null) => Ordering::Less,
                (Value::Timestamp(p), Value::Timestamp(q)) => p.cmp(q),
                (Value::Text(p), Value::Text(q)) => p.cmp(q),
                (Value::Long(p), Value::Long(q)) => p.cmp(q),
                (Value::Float(p), Value::Float(q)) => p.partial_cmp(q).unwrap_or(Ordering::Equal),
                (Value::Long(p), Value::Float(q)) => {
                    (*p as f64).partial_cmp(q).unwrap_or(Ordering::Equal)
                }
                (Value::Float(p), Value::Long(q)) => {
                    p.partial_cmp(&(*q as f64)).unwrap_or(Ordering::Equal)
                }
                (Value::Bool(p), Value::Bool(q)) => p.cmp(q),
                (Value::Numeric(p), Value::Numeric(q)) => p.cmp(q),
                _ => Ordering::Equal,
            };
            if o != Ordering::Equal {
                return o;
            }
        }
        Ordering::Equal
    });
}

pub(super) struct Failure {
    pub(super) case: u64,
    pub(super) msg: String,
}
