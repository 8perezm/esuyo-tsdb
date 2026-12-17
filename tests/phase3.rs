#![allow(dead_code)]

//! Phase 3 tests: SAMPLE BY / LATEST ON / ASOF JOIN / window functions
//! checked against naive O(n*m) Rust reference implementations over
//! seeded generated data, on both backends, with attributes on/off and
//! sorted/unsorted storage; plus attribute stats, persistence,
//! concurrency, and dictionary-size timing checks.

mod common;

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::Arc;

use common::ticks::{fmt_ts, gen_ticks, Tick, NS_PER_DAY, NS_PER_SEC};
use esuyo_tsdb::{
    Batch, ColumnData, ColumnDef, ColumnType, Database, Date, Decimal, Engine, EngineOptions,
    Error, QueryResult, Value,
};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn value_rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn val_close(exp: &Value, act: &Value) -> bool {
    match (exp, act) {
        (Value::Null, Value::Null) => true,
        (Value::Float(_), Value::Float(_))
        | (Value::Float(_), Value::Long(_))
        | (Value::Long(_), Value::Float(_))
        | (Value::Float(_), Value::Numeric(_))
        | (Value::Numeric(_), Value::Float(_)) => {
            let (x, y) = numeric_pair(exp, act);
            let tol = 1e-9 * x.abs().max(y.abs()).max(1.0);
            (x - y).abs() <= tol
        }
        (Value::Long(a), Value::Long(b)) => a == b,
        // Task N3 (§11.4): sum(bigint) now returns exact `Numeric`;
        // the reference computes it as `Long`.
        (Value::Numeric(a), Value::Numeric(b)) => a == b,
        (Value::Long(a), Value::Numeric(b)) => *b == Decimal::from_i64(*a),
        (Value::Numeric(a), Value::Long(b)) => *a == Decimal::from_i64(*b),
        (Value::Timestamp(a), Value::Timestamp(b)) => a == b,
        (Value::Text(a), Value::Text(b)) => a == b,
        (Value::Bool(a), Value::Bool(b)) => a == b,
        _ => {
            let _ = (exp, act);
            false
        }
    }
}

fn numeric_pair(a: &Value, b: &Value) -> (f64, f64) {
    let to_f = |v: &Value| match v {
        Value::Float(f) => *f,
        Value::Long(n) => *n as f64,
        Value::Numeric(d) => d.to_f64(),
        _ => f64::NAN,
    };
    (to_f(a), to_f(b))
}

fn assert_rows_close(expected: &[Vec<Value>], actual: &[Vec<Value>], ctx: &str) {
    assert_eq!(
        expected.len(),
        actual.len(),
        "{ctx}: row count mismatch\nexpected: {expected:?}\nactual: {actual:?}"
    );
    for (i, (erow, arow)) in expected.iter().zip(actual.iter()).enumerate() {
        assert_eq!(erow.len(), arow.len(), "{ctx} row {i}: width mismatch");
        for (j, (e, a)) in erow.iter().zip(arow.iter()).enumerate() {
            assert!(
                val_close(e, a),
                "{ctx} row {i} col {j}: expected {e:?}, got {a:?}\nexpected row: {erow:?}\nactual row: {arow:?}"
            );
        }
    }
}

fn px_val(px: Option<f64>) -> Value {
    match px {
        Some(v) => Value::Float(v),
        None => Value::Null,
    }
}

fn load_ticks(engine: &Engine, table: &str, rows: &[Tick]) {
    ok(
        engine,
        &format!("CREATE TABLE {table} (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)"),
    );
    const BATCH: usize = 500;
    for chunk in rows.chunks(BATCH) {
        let mut sql = format!("INSERT INTO {table} VALUES ");
        for (i, t) in chunk.iter().enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }
            let px = match t.px {
                Some(v) => format!("{v}"),
                None => "NULL".to_string(),
            };
            sql.push_str(&format!(
                "('{}', '{}', {px}, {})",
                fmt_ts(t.ts_ns),
                t.sym,
                t.qty
            ));
        }
        ok(engine, &sql);
    }
}

// ---------------------------------------------------------------------------
// Naive references
// ---------------------------------------------------------------------------

/// Naive ASOF: for each trade (storage order), scan every quote.
/// Tie on equal quote ts -> last in storage order wins.
fn ref_asof(
    trades: &[Tick],
    quotes: &[Tick],
    keyed: bool,
    strict: bool,
    tolerance_ns: Option<i64>,
) -> Vec<Option<usize>> {
    let mut out = Vec::with_capacity(trades.len());
    for t in trades {
        let mut best: Option<usize> = None;
        for (qi, q) in quotes.iter().enumerate() {
            if keyed && q.sym != t.sym {
                continue;
            }
            let time_ok = if strict {
                q.ts_ns < t.ts_ns
            } else {
                q.ts_ns <= t.ts_ns
            };
            if !time_ok {
                continue;
            }
            if let Some(tol) = tolerance_ns {
                if t.ts_ns - q.ts_ns > tol {
                    continue;
                }
            }
            match best {
                None => best = Some(qi),
                Some(bi) => {
                    if q.ts_ns >= quotes[bi].ts_ns {
                        best = Some(qi);
                    }
                }
            }
        }
        out.push(best);
    }
    out
}

fn sort_key_ts_sym(idx: usize, tick: &Tick) -> (i64, String, usize) {
    (tick.ts_ns, tick.sym.clone(), idx)
}

#[derive(Clone, Copy, PartialEq)]
enum Fill {
    None,
    Null,
    Prev,
    Linear,
    Const(f64),
}

/// Naive SAMPLE BY over (bucket, sym) with AVG(px), COUNT(*), SUM(qty),
/// MIN(px), MAX(px). Returns rows sorted by (bucket, sym):
/// [ts bucket, sym, avg, count, sum, min, max].
fn ref_sample(
    rows: &[Tick],
    interval_ns: i64,
    fill: Fill,
    align_first: bool,
    where_qty_gt: Option<i64>,
) -> Vec<Vec<Value>> {
    let filtered: Vec<&Tick> = rows
        .iter()
        .filter(|t| where_qty_gt.is_none_or(|q| t.qty > q))
        .collect();
    let anchor_of = |sym: &str| -> i64 {
        if align_first {
            filtered
                .iter()
                .filter(|t| t.sym == sym)
                .map(|t| t.ts_ns)
                .min()
                .unwrap_or(0)
        } else {
            0
        }
    };
    let bucket = |t: &Tick| -> i64 {
        let anchor = anchor_of(&t.sym);
        anchor + (t.ts_ns - anchor).div_euclid(interval_ns) * interval_ns
    };
    let mut groups: HashMap<(i64, String), Vec<&Tick>> = HashMap::new();
    let mut syms: Vec<String> = Vec::new();
    for t in &filtered {
        let key = (bucket(t), t.sym.clone());
        if !groups.contains_key(&key) && !syms.contains(&t.sym) {
            syms.push(t.sym.clone());
        }
        groups.entry(key).or_default().push(t);
    }
    let agg = |members: &[&Tick]| -> Vec<Value> {
        let pxs: Vec<f64> = members.iter().filter_map(|t| t.px).collect();
        let avg = if pxs.is_empty() {
            Value::Null
        } else {
            Value::Float(pxs.iter().sum::<f64>() / pxs.len() as f64)
        };
        let min = pxs
            .iter()
            .copied()
            .reduce(f64::min)
            .map_or(Value::Null, Value::Float);
        let max = pxs
            .iter()
            .copied()
            .reduce(f64::max)
            .map_or(Value::Null, Value::Float);
        vec![
            avg,
            Value::Long(members.len() as i64),
            Value::Long(members.iter().map(|t| t.qty).sum()),
            min,
            max,
        ]
    };
    let mut out: Vec<Vec<Value>> = Vec::new();
    syms.sort();
    for sym in &syms {
        let mut buckets: Vec<i64> = groups
            .keys()
            .filter(|(_, s)| s == sym)
            .map(|(b, _)| *b)
            .collect();
        buckets.sort_unstable();
        if buckets.is_empty() {
            continue;
        }
        // LINEAR anchors (engine semantics, see README): per
        // aggregate column, observed numeric non-NULL values; a
        // NULL aggregate is skipped as an interpolation endpoint.
        let anchors: Vec<Vec<(i64, Value)>> = (0..5)
            .map(|j| {
                buckets
                    .iter()
                    .filter_map(|&b| {
                        let a = agg(&groups[&(b, sym.clone())]);
                        let v = a.get(j)?.clone();
                        // W1: integral columns (count, sum(qty)) are
                        // float8 under LINEAR, observed rows included.
                        let v = match v {
                            Value::Long(x) if matches!(fill, Fill::Linear) => {
                                Value::Float(x as f64)
                            }
                            v => v,
                        };
                        let numeric = match &v {
                            Value::Long(_) => true,
                            Value::Float(f) => !f.is_nan(),
                            _ => false,
                        };
                        numeric.then_some((b, v))
                    })
                    .collect()
            })
            .collect();
        let mut prev_agg: Option<Vec<Value>> = None;
        let mut prev_bucket = 0i64;
        for &b in &buckets {
            if !matches!(fill, Fill::None) {
                if let Some(prev) = &prev_agg {
                    let steps = (b - prev_bucket) / interval_ns;
                    for s in 1..steps {
                        let fb = prev_bucket + s * interval_ns;
                        let _next_agg = agg(&groups[&(b, sym.clone())]);
                        let fill_agg: Vec<Value> = match fill {
                            Fill::Null => vec![
                                Value::Null,
                                Value::Long(0),
                                Value::Null,
                                Value::Null,
                                Value::Null,
                            ],
                            Fill::Const(c) => {
                                vec![
                                    Value::Float(c),
                                    Value::Long(0),
                                    Value::Float(c),
                                    Value::Float(c),
                                    Value::Float(c),
                                ]
                            }
                            Fill::Prev => prev.clone(),
                            Fill::Linear => linear_interp_anchors(&anchors, prev, fb, interval_ns),
                            Fill::None => unreachable!(),
                        };
                        let mut row = vec![Value::Timestamp(fb), Value::Text(sym.clone())];
                        row.extend(fill_agg);
                        out.push(row);
                    }
                }
            }
            let members = &groups[&(b, sym.clone())];
            let a = agg(members);
            let a: Vec<Value> = a
                .into_iter()
                .map(|v| match v {
                    Value::Long(x) if matches!(fill, Fill::Linear) => Value::Float(x as f64),
                    v => v,
                })
                .collect();
            let mut row = vec![Value::Timestamp(b), Value::Text(sym.clone())];
            row.extend(a.iter().cloned());
            out.push(row);
            prev_agg = Some(a);
            prev_bucket = b;
        }
    }
    // Default SAMPLE BY order: bucket, then keys. For ORDER BY ts, sym
    // the same order results.
    out.sort_by(|a, b| {
        let ka = (
            match a[0] {
                Value::Timestamp(n) => n,
                _ => 0,
            },
            match &a[1] {
                Value::Text(s) => s.clone(),
                _ => String::new(),
            },
        );
        let kb = (
            match b[0] {
                Value::Timestamp(n) => n,
                _ => 0,
            },
            match &b[1] {
                Value::Text(s) => s.clone(),
                _ => String::new(),
            },
        );
        ka.cmp(&kb)
    });
    out
}

fn linear_interp_anchors(
    anchors: &[Vec<(i64, Value)>],
    prev: &[Value],
    bucket: i64,
    interval_ns: i64,
) -> Vec<Value> {
    let num = |v: &Value| -> Option<f64> {
        match v {
            Value::Float(f) => Some(*f),
            Value::Long(x) => Some(*x as f64),
            _ => None,
        }
    };
    prev.iter()
        .enumerate()
        .map(|(j, p)| {
            let col = &anchors[j];
            let pa = col.iter().rev().find(|(b, _)| *b < bucket);
            let na = col.iter().find(|(b, _)| *b > bucket);
            match (pa, na) {
                (Some((pb, pv)), Some((nb, nv))) => {
                    let step = ((bucket - pb) / interval_ns) as i128;
                    let total = ((nb - pb) / interval_ns) as i128;
                    match (pv, nv) {
                        (Value::Long(a), Value::Long(b)) => {
                            // W1: integral columns interpolate in
                            // float (1.5 stays 1.5; no integer rounding).
                            Value::Float(
                                *a as f64 + (*b as f64 - *a as f64) * step as f64 / total as f64,
                            )
                        }
                        _ => match (num(pv), num(nv)) {
                            (Some(pf), Some(nf)) => {
                                Value::Float(pf + (nf - pf) * step as f64 / total as f64)
                            }
                            _ => pv.clone(),
                        },
                    }
                }
                (Some((_, pv)), None) => pv.clone(),
                (None, Some((_, nv))) => nv.clone(),
                (None, None) => p.clone(),
            }
        })
        .collect()
}

/// Naive LATEST ON: per key, max (ts, storage index) after WHERE.
fn ref_latest(rows: &[Tick], nkeys: usize, where_qty_gt: Option<i64>) -> Vec<Vec<Value>> {
    let mut best: HashMap<Vec<String>, (i64, usize)> = HashMap::new();
    for (i, t) in rows.iter().enumerate() {
        if where_qty_gt.is_some_and(|q| t.qty <= q) {
            continue;
        }
        let key: Vec<String> = match nkeys {
            0 => Vec::new(),
            1 => vec![t.sym.clone()],
            _ => vec![t.sym.clone(), t.qty.to_string()],
        };
        match best.get(&key) {
            Some(&(bts, _)) if t.ts_ns < bts => {}
            _ => {
                best.insert(key, (t.ts_ns, i));
            }
        }
    }
    let mut picked: Vec<usize> = best.values().map(|&(_, i)| i).collect();
    picked.sort_unstable_by_key(|&i| rows[i].sym.clone());
    if nkeys == 2 {
        picked.sort_by(|&a, &b| {
            rows[a]
                .sym
                .cmp(&rows[b].sym)
                .then(rows[a].qty.cmp(&rows[b].qty))
        });
    }
    picked
        .iter()
        .map(|&i| {
            let t = &rows[i];
            match nkeys {
                0 => vec![
                    Value::Timestamp(t.ts_ns),
                    Value::Text(t.sym.clone()),
                    px_val(t.px),
                ],
                1 => vec![
                    Value::Text(t.sym.clone()),
                    Value::Timestamp(t.ts_ns),
                    px_val(t.px),
                    Value::Long(t.qty),
                ],
                _ => vec![
                    Value::Text(t.sym.clone()),
                    Value::Long(t.qty),
                    Value::Timestamp(t.ts_ns),
                    px_val(t.px),
                ],
            }
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Full comparison battery (run on each backend/options combination)
// ---------------------------------------------------------------------------

fn run_battery(engine: &Engine, trades: &[Tick], quotes: &[Tick], label: &str) {
    // ---- ASOF JOIN (keyed) ----
    let matched = ref_asof(trades, quotes, true, false, None);
    let mut order: Vec<usize> = (0..trades.len()).collect();
    order.sort_by_key(|&i| sort_key_ts_sym(i, &trades[i]));
    let expected: Vec<Vec<Value>> = order
        .iter()
        .map(|&i| {
            let t = &trades[i];
            let qpx = matched[i].map_or(Value::Null, |qi| px_val(quotes[qi].px));
            vec![Value::Text(t.sym.clone()), Value::Timestamp(t.ts_ns), qpx]
        })
        .collect();
    let actual = value_rows(
        engine,
        "SELECT t.sym, t.ts, q.px FROM trades t \
         ASOF JOIN quotes q ON (t.sym = q.sym) ORDER BY t.ts, t.sym",
    );
    assert_rows_close(&expected, &actual, &format!("{label} asof keyed"));

    // ---- ASOF JOIN with tolerance ----
    let tol = 30 * 60 * NS_PER_SEC;
    let matched_tol = ref_asof(trades, quotes, true, false, Some(tol));
    let expected_tol: Vec<Vec<Value>> = order
        .iter()
        .map(|&i| {
            let t = &trades[i];
            let qpx = matched_tol[i].map_or(Value::Null, |qi| px_val(quotes[qi].px));
            vec![Value::Text(t.sym.clone()), Value::Timestamp(t.ts_ns), qpx]
        })
        .collect();
    let actual_tol = value_rows(
        engine,
        "SELECT t.sym, t.ts, q.px FROM trades t \
         ASOF JOIN quotes q ON (t.sym = q.sym) TOLERANCE 30m ORDER BY t.ts, t.sym",
    );
    assert_rows_close(
        &expected_tol,
        &actual_tol,
        &format!("{label} asof tolerance"),
    );

    // ---- LT JOIN (strict) ----
    let matched_lt = ref_asof(trades, quotes, true, true, None);
    let expected_lt: Vec<Vec<Value>> = order
        .iter()
        .map(|&i| {
            let t = &trades[i];
            let qpx = matched_lt[i].map_or(Value::Null, |qi| px_val(quotes[qi].px));
            vec![Value::Text(t.sym.clone()), Value::Timestamp(t.ts_ns), qpx]
        })
        .collect();
    let actual_lt = value_rows(
        engine,
        "SELECT t.sym, t.ts, q.px FROM trades t \
         LT JOIN quotes q ON (t.sym = q.sym) ORDER BY t.ts, t.sym",
    );
    assert_rows_close(&expected_lt, &actual_lt, &format!("{label} lt join"));

    // ---- ASOF JOIN (time only, no key) ----
    let matched_nk = ref_asof(trades, quotes, false, false, None);
    let expected_nk: Vec<Vec<Value>> = order
        .iter()
        .map(|&i| {
            let t = &trades[i];
            match matched_nk[i] {
                Some(qi) => vec![
                    Value::Timestamp(t.ts_ns),
                    Value::Timestamp(quotes[qi].ts_ns),
                    px_val(quotes[qi].px),
                ],
                None => vec![Value::Timestamp(t.ts_ns), Value::Null, Value::Null],
            }
        })
        .collect();
    let actual_nk = value_rows(
        engine,
        "SELECT t.ts, q.ts, q.px FROM trades t \
         ASOF JOIN quotes q ON (q.ts <= t.ts) ORDER BY t.ts, t.sym",
    );
    assert_rows_close(&expected_nk, &actual_nk, &format!("{label} asof no-key"));

    // ---- Aggregate over ASOF ----
    let matched_count = matched.iter().filter(|m| m.is_some()).count() as i64;
    let agg = value_rows(
        engine,
        "SELECT COUNT(*), COUNT(q.px) FROM trades t \
         ASOF JOIN quotes q ON (t.sym = q.sym)",
    );
    assert_rows_close(
        &[vec![
            Value::Long(trades.len() as i64),
            Value::Long(
                matched
                    .iter()
                    .filter(|m| m.is_some_and(|qi| quotes[qi].px.is_some()))
                    .count() as i64,
            ),
        ]],
        &agg,
        &format!("{label} asof aggregate (matched={matched_count})"),
    );

    // ---- SAMPLE BY plain / fills / align / where ----
    let hour = 3600 * NS_PER_SEC;
    let cases: Vec<(&str, String, Vec<Vec<Value>>)> = vec![
        (
            "sample plain 1h",
            "SELECT ts, sym, AVG(px), COUNT(*), SUM(qty), MIN(px), MAX(px) \
             FROM trades SAMPLE BY 1h ORDER BY ts, sym"
                .to_string(),
            ref_sample(trades, hour, Fill::None, false, None),
        ),
        (
            "sample fill null",
            "SELECT ts, sym, AVG(px), COUNT(*), SUM(qty), MIN(px), MAX(px) \
             FROM trades SAMPLE BY 1h FILL(NULL) ORDER BY ts, sym"
                .to_string(),
            ref_sample(trades, hour, Fill::Null, false, None),
        ),
        (
            "sample fill prev",
            "SELECT ts, sym, AVG(px), COUNT(*), SUM(qty), MIN(px), MAX(px) \
             FROM trades SAMPLE BY 1h FILL(PREV) ORDER BY ts, sym"
                .to_string(),
            ref_sample(trades, hour, Fill::Prev, false, None),
        ),
        (
            "sample fill linear",
            "SELECT ts, sym, AVG(px), COUNT(*), SUM(qty), MIN(px), MAX(px) \
             FROM trades SAMPLE BY 1h FILL(LINEAR) ORDER BY ts, sym"
                .to_string(),
            ref_sample(trades, hour, Fill::Linear, false, None),
        ),
        (
            "sample fill const",
            "SELECT ts, sym, AVG(px), COUNT(*), SUM(qty), MIN(px), MAX(px) \
             FROM trades SAMPLE BY 1h FILL(0) ORDER BY ts, sym"
                .to_string(),
            ref_sample(trades, hour, Fill::Const(0.0), false, None),
        ),
        (
            "sample align first",
            "SELECT ts, sym, AVG(px), COUNT(*), SUM(qty), MIN(px), MAX(px) \
             FROM trades SAMPLE BY 1h ALIGN TO FIRST OBSERVATION ORDER BY ts, sym"
                .to_string(),
            ref_sample(trades, hour, Fill::None, true, None),
        ),
        (
            "sample where",
            "SELECT ts, sym, AVG(px), COUNT(*), SUM(qty), MIN(px), MAX(px) \
             FROM trades WHERE qty > 300 SAMPLE BY 1h ORDER BY ts, sym"
                .to_string(),
            ref_sample(trades, hour, Fill::None, false, Some(300)),
        ),
    ];
    for (name, sql, expected) in &cases {
        let actual = value_rows(engine, sql);
        assert_rows_close(expected, &actual, &format!("{label} {name}"));
    }

    // SAMPLE BY with no extra key (15m buckets over all rows).
    let quarter: Vec<Vec<Value>> = {
        let mut groups: HashMap<i64, Vec<&Tick>> = HashMap::new();
        for t in trades {
            let b = t.ts_ns.div_euclid(900 * NS_PER_SEC) * 900 * NS_PER_SEC;
            groups.entry(b).or_default().push(t);
        }
        let mut keys: Vec<i64> = groups.keys().copied().collect();
        keys.sort_unstable();
        keys.iter()
            .map(|b| {
                let m = &groups[b];
                vec![
                    Value::Timestamp(*b),
                    Value::Long(m.len() as i64),
                    Value::Long(m.iter().map(|t| t.qty).sum()),
                ]
            })
            .collect()
    };
    let actual_q = value_rows(
        engine,
        "SELECT ts, COUNT(*), SUM(qty) FROM trades SAMPLE BY 15m ORDER BY ts",
    );
    assert_rows_close(&quarter, &actual_q, &format!("{label} sample no-key 15m"));

    // ---- LATEST ON ----
    let latest1 = ref_latest(trades, 1, None);
    let actual_l1 = value_rows(
        engine,
        "SELECT sym, ts, px, qty FROM trades LATEST ON ts PARTITION BY sym ORDER BY sym",
    );
    assert_rows_close(&latest1, &actual_l1, &format!("{label} latest 1 key"));

    let latest_where = ref_latest(trades, 1, Some(500));
    let actual_lw = value_rows(
        engine,
        "SELECT sym, ts, px, qty FROM trades LATEST ON ts PARTITION BY sym \
         WHERE qty > 500 ORDER BY sym",
    );
    assert_rows_close(&latest_where, &actual_lw, &format!("{label} latest where"));

    let latest2 = ref_latest(trades, 2, None);
    let actual_l2 = value_rows(
        engine,
        "SELECT sym, qty, ts, px FROM trades LATEST ON ts PARTITION BY sym, qty \
         ORDER BY sym, qty",
    );
    assert_rows_close(&latest2, &actual_l2, &format!("{label} latest 2 keys"));

    // ---- Windows ----
    run_window_battery(engine, trades, label);
}

fn run_window_battery(engine: &Engine, trades: &[Tick], label: &str) {
    // Per-symbol rows sorted by (ts, storage index).
    let mut by_sym: HashMap<String, Vec<usize>> = HashMap::new();
    for (i, t) in trades.iter().enumerate() {
        by_sym.entry(t.sym.clone()).or_default().push(i);
    }
    let mut expected: Vec<Vec<Value>> = Vec::new();
    let mut syms: Vec<String> = by_sym.keys().cloned().collect();
    syms.sort();
    for sym in &syms {
        let mut idxs = by_sym[sym].clone();
        idxs.sort_by_key(|&i| (trades[i].ts_ns, i));
        for (pos, &i) in idxs.iter().enumerate() {
            let t = &trades[i];
            let prev_px = if pos == 0 {
                Value::Null
            } else {
                px_val(trades[idxs[pos - 1]].px)
            };
            let next_px = if pos + 1 < idxs.len() {
                px_val(trades[idxs[pos + 1]].px)
            } else {
                Value::Float(0.0)
            };
            let lo = pos.saturating_sub(2);
            let window_px: Vec<f64> = idxs[lo..=pos]
                .iter()
                .filter_map(|&j| trades[j].px)
                .collect();
            let ma = if window_px.is_empty() {
                Value::Null
            } else {
                Value::Float(window_px.iter().sum::<f64>() / window_px.len() as f64)
            };
            expected.push(vec![
                Value::Text(t.sym.clone()),
                Value::Timestamp(t.ts_ns),
                px_val(t.px),
                Value::Long(pos as i64 + 1),
                prev_px,
                next_px,
                ma,
            ]);
        }
    }
    let actual = value_rows(
        engine,
        "SELECT sym, ts, px, \
         ROW_NUMBER() OVER (PARTITION BY sym ORDER BY ts) AS rn, \
         LAG(px) OVER (PARTITION BY sym ORDER BY ts) AS prev_px, \
         LEAD(px, 1, 0.0) OVER (PARTITION BY sym ORDER BY ts) AS next_px, \
         AVG(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS ma \
         FROM trades ORDER BY sym, ts",
    );
    assert_rows_close(&expected, &actual, &format!("{label} windows lag/lead/ma"));

    // Running sum (default RANGE frame incl. peers), rank by ts,
    // dense_rank by qty, and MAX over a centred ROWS frame.
    let mut all_by_ts: Vec<usize> = (0..trades.len()).collect();
    all_by_ts.sort_by_key(|&i| (trades[i].ts_ns, i));
    let mut rank_of: HashMap<usize, i64> = HashMap::new();
    {
        let mut p = 0;
        while p < all_by_ts.len() {
            let mut e = p + 1;
            while e < all_by_ts.len() && trades[all_by_ts[e]].ts_ns == trades[all_by_ts[p]].ts_ns {
                e += 1;
            }
            for &idx in &all_by_ts[p..e] {
                rank_of.insert(idx, p as i64 + 1);
            }
            p = e;
        }
    }
    let mut by_qty: Vec<usize> = (0..trades.len()).collect();
    by_qty.sort_by_key(|&i| (trades[i].qty, i));
    let mut dense_of: HashMap<usize, i64> = HashMap::new();
    {
        let mut d: i64 = 0;
        let mut p = 0;
        while p < by_qty.len() {
            d += 1;
            let mut e = p + 1;
            while e < by_qty.len() && trades[by_qty[e]].qty == trades[by_qty[p]].qty {
                e += 1;
            }
            for &idx in &by_qty[p..e] {
                dense_of.insert(idx, d);
            }
            p = e;
        }
    }
    let mut expected2: Vec<Vec<Value>> = Vec::new();
    for sym in &syms {
        let mut idxs = by_sym[sym].clone();
        idxs.sort_by_key(|&i| (trades[i].ts_ns, i));
        // Peer-group cumulative qty.
        let mut cum = 0i64;
        let mut cum_of: HashMap<usize, i64> = HashMap::new();
        {
            let mut p = 0;
            while p < idxs.len() {
                let mut e = p + 1;
                while e < idxs.len() && trades[idxs[e]].ts_ns == trades[idxs[p]].ts_ns {
                    e += 1;
                }
                for k in p..e {
                    cum += trades[idxs[k]].qty;
                }
                for &idx in &idxs[p..e] {
                    cum_of.insert(idx, cum);
                }
                p = e;
            }
        }
        for (pos, &i) in idxs.iter().enumerate() {
            let t = &trades[i];
            let lo = pos.saturating_sub(1);
            let hi = (pos + 1).min(idxs.len() - 1);
            let mx = idxs[lo..=hi]
                .iter()
                .filter_map(|&j| trades[j].px)
                .reduce(f64::max)
                .map_or(Value::Null, Value::Float);
            expected2.push(vec![
                Value::Text(t.sym.clone()),
                Value::Timestamp(t.ts_ns),
                Value::Long(t.qty),
                Value::Long(cum_of[&i]),
                Value::Long(rank_of[&i]),
                Value::Long(dense_of[&i]),
                mx,
            ]);
        }
    }
    let actual2 = value_rows(
        engine,
        "SELECT sym, ts, qty, \
         SUM(qty) OVER (PARTITION BY sym ORDER BY ts) AS cum, \
         RANK() OVER (ORDER BY ts) AS rnk, \
         DENSE_RANK() OVER (ORDER BY qty) AS dr, \
         MAX(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS mx \
         FROM trades ORDER BY sym, ts",
    );
    assert_rows_close(
        &expected2,
        &actual2,
        &format!("{label} windows rank/cum/max"),
    );
}

#[test]
fn phase3_batteries_all_backends_and_options() {
    let trades = gen_ticks(42, 3, 50, 400, false);
    let quotes = gen_ticks(7, 3, 50, 400, false);

    let mem = Engine::in_memory();
    load_ticks(&mem, "trades", &trades);
    load_ticks(&mem, "quotes", &quotes);
    run_battery(&mem, &trades, &quotes, "mem");

    let mem_noattr = Engine::in_memory_with_options(EngineOptions {
        use_attributes: false,
        partition_cache_capacity: 128,
        replication: None,
        ..Default::default()
    });
    load_ticks(&mem_noattr, "trades", &trades);
    load_ticks(&mem_noattr, "quotes", &quotes);
    run_battery(&mem_noattr, &trades, &quotes, "mem-noattr");

    let dir = tempfile::tempdir().expect("tempdir");
    let disk = Engine::open(dir.path()).expect("open disk");
    load_ticks(&disk, "trades", &trades);
    load_ticks(&disk, "quotes", &quotes);
    run_battery(&disk, &trades, &quotes, "disk");
}

#[test]
fn phase3_unsorted_storage_matches_reference() {
    let trades = gen_ticks(99, 3, 40, 400, true);
    let quotes = gen_ticks(5, 3, 40, 400, true);
    let mem = Engine::in_memory();
    load_ticks(&mem, "trades", &trades);
    load_ticks(&mem, "quotes", &quotes);
    run_battery(&mem, &trades, &quotes, "mem-unsorted");
}

#[test]
fn phase3_error_cases() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAPL', 1.5, 2)",
    );
    ok(&engine, "CREATE TABLE nots (sym SYMBOL, px DOUBLE)");
    ok(&engine, "INSERT INTO nots VALUES ('AAPL', 1.5)");

    // Window functions are not allowed in WHERE / GROUP BY.
    assert!(matches!(
        engine.execute("SELECT * FROM t WHERE ROW_NUMBER() OVER (ORDER BY ts) > 1"),
        Err(Error::Unsupported(_))
    ));
    assert!(matches!(
        engine.execute("SELECT SUM(px) OVER (PARTITION BY sym) FROM t GROUP BY sym"),
        Err(Error::Unsupported(_))
    ));
    // SAMPLE BY needs a designated timestamp.
    assert!(engine
        .execute("SELECT px, COUNT(*) FROM nots SAMPLE BY 1h")
        .is_err());
    // LATEST ON must name the timestamp column.
    assert!(engine
        .execute("SELECT * FROM t LATEST ON qty PARTITION BY sym")
        .is_err());
    // SAMPLE BY with an explicit GROUP BY is unsupported.
    assert!(matches!(
        engine.execute("SELECT ts, sym, COUNT(*) FROM t GROUP BY ts, sym SAMPLE BY 1h"),
        Err(Error::Unsupported(_))
    ));
    // Keywords inside strings/comments/quoted identifiers do not fire.
    let rows = value_rows(
        &engine,
        "SELECT 'SAMPLE BY 1h LATEST ON ts ASOF JOIN' FROM t",
    );
    assert_eq!(
        rows,
        vec![vec![Value::Text(
            "SAMPLE BY 1h LATEST ON ts ASOF JOIN".to_string()
        )]]
    );
    let rows = value_rows(&engine, "SELECT px FROM t /* SAMPLE BY 9d */ WHERE qty = 2");
    assert_eq!(rows, vec![vec![Value::Float(1.5)]]);
    let rows = value_rows(&engine, "SELECT px FROM t WHERE qty = 2 -- LATEST ON ts\n");
    assert_eq!(rows, vec![vec![Value::Float(1.5)]]);
}

// ---------------------------------------------------------------------------
// Attribute fast-path statistics
// ---------------------------------------------------------------------------

fn load_uniform(engine: &Engine, rows: usize, n_syms: usize) {
    ok(
        engine,
        "CREATE TABLE m (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    let step = NS_PER_DAY / rows as i64;
    const BATCH: usize = 2000;
    let mut done = 0usize;
    while done < rows {
        let mut sql = String::from("INSERT INTO m VALUES ");
        for k in 0..BATCH.min(rows - done) {
            let i = done + k;
            let ts = common::ticks::BASE_NS + i as i64 * step;
            if k > 0 {
                sql.push_str(", ");
            }
            sql.push_str(&format!(
                "('{}', 'S{:04}', {}, {})",
                fmt_ts(ts),
                i % n_syms,
                100.0 + (i % 97) as f64 * 0.01,
                (i % 1000) as i64
            ));
        }
        ok(engine, &sql);
        done += BATCH.min(rows - done);
    }
}

#[test]
fn attribute_stats_ts_window_and_symbol() {
    let rows = 200_000usize;
    let engine = Engine::in_memory();
    load_uniform(&engine, rows, 100);

    // 1% timestamp window: only ~1% of rows should be scanned.
    let day_pct = |frac: f64| fmt_ts(common::ticks::BASE_NS + (NS_PER_DAY as f64 * frac) as i64);
    let (result, stats) = engine
        .execute_with_stats(&format!(
            "SELECT COUNT(*) FROM m WHERE ts >= '{}' AND ts < '{}'",
            day_pct(0.50),
            day_pct(0.51)
        ))
        .expect("ts window query");
    let scanned = stats.rows_scanned as usize;
    assert!(
        scanned > rows / 200 && scanned < rows / 20,
        "ts window: scanned {scanned} of {rows} (stats {stats:?})"
    );
    assert!(
        stats.rows_skipped_by_ts_search > (rows * 9 / 10) as u64,
        "ts window: rows_skipped_by_ts_search too small (stats {stats:?})"
    );
    match result {
        QueryResult::Rows(rs) => {
            assert_eq!(rs.rows(), vec![vec![Value::Long((rows / 100) as i64)]])
        }
        other => panic!("expected rows, got {other:?}"),
    }

    // Selective symbol: ~1/100 of rows scanned via the grouped index.
    let (result, stats) = engine
        .execute_with_stats("SELECT COUNT(*) FROM m WHERE sym = 'S0042'")
        .expect("symbol query");
    let scanned = stats.rows_scanned as usize;
    assert!(
        scanned > 0 && scanned < rows / 20,
        "symbol query: scanned {scanned} of {rows} (stats {stats:?})"
    );
    assert!(
        stats.rows_skipped_by_group_index > (rows * 9 / 10) as u64,
        "symbol query: rows_skipped_by_group_index too small (stats {stats:?})"
    );
    match result {
        QueryResult::Rows(rs) => {
            assert_eq!(rs.rows(), vec![vec![Value::Long((rows / 100) as i64)]])
        }
        other => panic!("expected rows, got {other:?}"),
    }

    // Attributes off: full scan, identical result.
    let plain = Engine::in_memory_with_options(EngineOptions {
        use_attributes: false,
        partition_cache_capacity: 128,
        replication: None,
        ..Default::default()
    });
    load_uniform(&plain, rows, 100);
    let (_, stats_plain) = plain
        .execute_with_stats("SELECT COUNT(*) FROM m WHERE sym = 'S0042'")
        .expect("plain symbol query");
    assert_eq!(stats_plain.rows_scanned, rows as u64);
    assert_eq!(stats_plain.rows_skipped_by_group_index, 0);
}

/// Release-only scale check (5M rows, 1 day): run with
/// `cargo test --release -- --ignored phase3`.
#[test]
#[ignore = "release-only scale check"]
fn attribute_stats_5m_release_only() {
    let rows = 5_000_000usize;
    let engine = Engine::in_memory();
    load_uniform(&engine, rows, 100);
    let (_, stats) = engine
        .execute_with_stats("SELECT COUNT(*) FROM m WHERE sym = 'S0042'")
        .expect("symbol query");
    assert!(stats.rows_scanned < (rows / 20) as u64, "stats {stats:?}");
    assert!(stats.rows_skipped_by_group_index > (rows * 9 / 10) as u64);
}

#[test]
fn asof_direct_path_examines_few_right_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk");
    let quotes = gen_ticks(11, 1, 20, 20_000, false);
    // Trades: a handful of rows spread through the day.
    let mut trades: Vec<Tick> = Vec::new();
    for i in 0..10 {
        trades.push(Tick {
            ts_ns: common::ticks::BASE_NS + (i as i64) * 3600 * NS_PER_SEC,
            sym: "S0003".to_string(),
            px: Some(1.0),
            qty: 1,
        });
    }
    // Sort quotes by ts for the direct (sorted-right) path.
    let mut quotes_sorted = quotes.clone();
    quotes_sorted.sort_by_key(|t| t.ts_ns);
    load_ticks(&engine, "quotes", &quotes_sorted);
    load_ticks(&engine, "trades", &trades);
    let (_, stats) = engine
        .execute_with_stats("SELECT t.ts, q.px FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym)")
        .expect("asof query");
    assert!(
        stats.asof_right_rows_examined < 1_000,
        "expected few right rows examined, stats {stats:?}"
    );
    assert!(
        stats.asof_right_rows_examined < (quotes_sorted.len() / 100) as u64,
        "stats {stats:?}"
    );
}

// ---------------------------------------------------------------------------
// Persistence of .attrs / .gidx (Phase 1 API)
// ---------------------------------------------------------------------------

fn phase1_table(root: &std::path::Path) -> Database {
    Database::open(root).expect("open db")
}

#[test]
fn attrs_and_gidx_persist_and_corrupt_gidx_rebuilds() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let day = Date::new(2026, 12, 11).expect("date");
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("col"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("col"),
        ColumnDef::new("px", ColumnType::Float).expect("col"),
    ];
    {
        let db = phase1_table(&root);
        let mut table = db.create_table("trades", schema.clone()).expect("create");
        let aapl = db.intern_symbol("AAPL").expect("intern");
        let msft = db.intern_symbol("MSFT").expect("intern");
        table
            .append(
                day,
                Batch::new(vec![
                    ColumnData::Timestamp(vec![
                        common::ticks::BASE_NS,
                        common::ticks::BASE_NS + NS_PER_SEC,
                        common::ticks::BASE_NS + 2 * NS_PER_SEC,
                        common::ticks::BASE_NS + 3 * NS_PER_SEC,
                    ]),
                    ColumnData::Symbol(vec![aapl, msft, aapl, aapl]),
                    ColumnData::Float(vec![1.0, 2.0, 3.0, 4.0]),
                ]),
            )
            .expect("append");
        table.flush().expect("flush");
        table.close_partition(day).expect("close partition");
    }
    let pdir = root.join("2026.12.11").join("trades");
    let attrs = std::fs::read_to_string(pdir.join(".attrs")).expect(".attrs persisted");
    assert!(attrs.contains("sorted ts 1"), ".attrs content: {attrs}");

    // First handle builds (and persists) the grouped index.
    {
        let db = phase1_table(&root);
        let table = db.table("trades").expect("table reopen");
        let part = table.partition(day).expect("partition");
        assert!(part.sorted_attr("ts").expect("sorted attr"));
        let gi = part.group_index("sym").expect("group index");
        assert_eq!(
            part.group_index_build_count(),
            1,
            "closed partition should build once"
        );
        assert_eq!(gi.positions(0), &[0, 2, 3]);
        assert_eq!(gi.positions(1), &[1]);
        assert!(pdir.join("sym.gidx").exists(), ".gidx persisted");
    }
    // Reopened handle loads the persisted index without rebuilding.
    {
        let db = phase1_table(&root);
        let table = db.table("trades").expect("table reopen");
        let part = table.partition(day).expect("partition");
        let gi = part.group_index("sym").expect("group index");
        assert_eq!(
            part.group_index_build_count(),
            0,
            "persisted .gidx must be reused"
        );
        assert_eq!(gi.positions(0), &[0, 2, 3]);
    }
    // Corrupt .gidx is detected, rebuilt, and re-persisted.
    std::fs::write(pdir.join("sym.gidx"), b"not a valid index").expect("corrupt");
    {
        let db = phase1_table(&root);
        let table = db.table("trades").expect("table reopen");
        let part = table.partition(day).expect("partition");
        let gi = part
            .group_index("sym")
            .expect("group index after corruption");
        assert_eq!(
            part.group_index_build_count(),
            1,
            "corrupt .gidx must be rebuilt"
        );
        assert_eq!(gi.positions(0), &[0, 2, 3]);
    }
    {
        let db = phase1_table(&root);
        let table = db.table("trades").expect("table reopen");
        let part = table.partition(day).expect("partition");
        let _ = part.group_index("sym").expect("group index");
        assert_eq!(
            part.group_index_build_count(),
            0,
            "rebuilt .gidx must load cleanly"
        );
    }
}

#[test]
fn sorted_flag_maintained_across_appends_after_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let day = Date::new(2026, 12, 11).expect("date");
    let schema = vec![
        ColumnDef::new("ts", ColumnType::Timestamp).expect("col"),
        ColumnDef::new("sym", ColumnType::Symbol).expect("col"),
    ];
    let base = common::ticks::BASE_NS;
    {
        let db = phase1_table(&root);
        let mut table = db.create_table("trades", schema.clone()).expect("create");
        let a = db.intern_symbol("A").expect("intern");
        table
            .append(
                day,
                Batch::new(vec![
                    ColumnData::Timestamp(vec![base, base + NS_PER_SEC]),
                    ColumnData::Symbol(vec![a, a]),
                ]),
            )
            .expect("append sorted");
        table.flush().expect("flush");
    }
    {
        // Reopen and append a later (still sorted) row: flag stays 1.
        let db = phase1_table(&root);
        let mut table = db.table("trades").expect("reopen");
        let a = db.intern_symbol("A").expect("intern");
        table
            .append(
                day,
                Batch::new(vec![
                    ColumnData::Timestamp(vec![base + 2 * NS_PER_SEC]),
                    ColumnData::Symbol(vec![a]),
                ]),
            )
            .expect("append sorted 2");
        table.flush().expect("flush");
        let part = table.partition(day).expect("partition");
        assert!(
            part.sorted_attr("ts").expect("sorted"),
            "sorted appends keep flag"
        );
    }
    {
        // Append an earlier row after reopen: flag flips to 0 and persists.
        let db = phase1_table(&root);
        let mut table = db.table("trades").expect("reopen");
        let a = db.intern_symbol("A").expect("intern");
        table
            .append(
                day,
                Batch::new(vec![
                    ColumnData::Timestamp(vec![base - NS_PER_SEC]),
                    ColumnData::Symbol(vec![a]),
                ]),
            )
            .expect("append unsorted");
        table.flush().expect("flush");
    }
    {
        let db = phase1_table(&root);
        let table = db.table("trades").expect("reopen");
        let part = table.partition(day).expect("partition");
        assert!(
            !part.sorted_attr("ts").expect("sorted"),
            "out-of-order append clears flag"
        );
        let attrs = std::fs::read_to_string(root.join("2026.12.11/trades/.attrs")).expect(".attrs");
        assert!(attrs.contains("sorted ts 0"), ".attrs content: {attrs}");
    }
}

// ---------------------------------------------------------------------------
// Concurrency: readers run Phase 3 queries while a writer inserts
// ---------------------------------------------------------------------------

#[test]
fn phase3_queries_concurrent_with_writer() {
    let engine = Arc::new(Engine::in_memory());
    ok(
        &engine,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    ok(
        &engine,
        "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    ok(
        &engine,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAPL', 1.5, 2), \
         ('2026-12-11 10:01:00', 'MSFT', 2.5, 3)",
    );
    ok(
        &engine,
        "INSERT INTO quotes VALUES ('2026-12-11 10:00:30', 'AAPL', 1.6, 1)",
    );
    let stop = Arc::new(AtomicBool::new(false));
    let queries = [
        "SELECT t.sym, q.px FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym)",
        "SELECT ts, sym, COUNT(*) FROM trades SAMPLE BY 1h",
        "SELECT sym, ts FROM trades LATEST ON ts PARTITION BY sym",
        "SELECT sym, ROW_NUMBER() OVER (PARTITION BY sym ORDER BY ts) FROM trades",
        "SELECT COUNT(*) FROM trades WHERE sym = 'AAPL'",
    ];
    let mut handles = Vec::new();
    for _ in 0..3 {
        let engine = Arc::clone(&engine);
        let stop = Arc::clone(&stop);
        handles.push(std::thread::spawn(move || {
            while !stop.load(AtomicOrdering::Relaxed) {
                for q in queries {
                    let _ = engine.execute(q);
                }
            }
        }));
    }
    for batch in 0..200 {
        let ts = common::ticks::BASE_NS + batch as i64 * NS_PER_SEC + 3600 * NS_PER_SEC;
        let _ = engine.execute(&format!(
            "INSERT INTO trades VALUES ('{}', 'AAPL', 1.0, 1)",
            fmt_ts(ts)
        ));
    }
    stop.store(true, AtomicOrdering::Relaxed);
    for h in handles {
        h.join().expect("reader thread panicked");
    }
    let rows = value_rows(&engine, "SELECT COUNT(*) FROM trades");
    assert_eq!(rows, vec![vec![Value::Long(202)]]);
}

// ---------------------------------------------------------------------------
// Step 0: dictionary size must not slow tiny queries
// ---------------------------------------------------------------------------

#[test]
fn dict_size_does_not_slow_tiny_queries() {
    use std::time::Instant;

    fn build_engine(n_symbols: usize, prefix: &str) -> (tempfile::TempDir, Engine) {
        let dir = tempfile::tempdir().expect("tempdir");
        {
            let db = Database::open(dir.path()).expect("open db");
            for i in 0..n_symbols {
                db.intern_symbol(&format!("{prefix}{i}")).expect("intern");
            }
            db.flush().expect("flush dict");
        }
        let engine = Engine::open(dir.path()).expect("open engine");
        ok(
            &engine,
            "CREATE TABLE tiny (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        );
        ok(
            &engine,
            &format!(
                "INSERT INTO tiny VALUES ('2026-12-11 10:00:00', '{prefix}1', 1.5), \
                 ('2026-12-11 10:01:00', '{prefix}2', 2.5)"
            ),
        );
        (dir, engine)
    }

    let (_d1, small) = build_engine(1_000, "S");
    let (_d2, large) = build_engine(1_000_000, "W");

    let time_min = |engine: &Engine| -> std::time::Duration {
        for _ in 0..5 {
            let _ = engine.execute("SELECT COUNT(*) FROM tiny").expect("query");
        }
        let mut best = std::time::Duration::MAX;
        for _ in 0..15 {
            let start = Instant::now();
            let _ = engine.execute("SELECT COUNT(*) FROM tiny").expect("query");
            best = best.min(start.elapsed());
        }
        best
    };
    let t_small = time_min(&small);
    let t_large = time_min(&large);
    let ratio = t_large.as_secs_f64() / t_small.as_secs_f64().max(1e-9);
    assert!(
        ratio < 5.0,
        "1M-symbol dictionary tiny query {t_large:?} vs 1k {t_small:?} (ratio {ratio:.2})"
    );
}

// ---------------------------------------------------------------------------
// Follow-up: streaming ASOF aggregates, scope-keyed ASOF specs,
// partition cache behaviour
// ---------------------------------------------------------------------------

fn tick_at(sec: i64, sym: &str, px: f64) -> Tick {
    Tick {
        ts_ns: common::ticks::BASE_NS + sec * NS_PER_SEC,
        sym: sym.to_string(),
        px: Some(px),
        qty: 1,
    }
}

#[test]
fn asof_streaming_agg_materialises_no_join_rows() {
    let trades = vec![
        tick_at(10, "A", 1.0),
        tick_at(20, "A", 1.0),
        tick_at(30, "B", 1.0),
        tick_at(40, "B", 1.0),
    ];
    // Sorted by ts; ASOF matches: A@10->10, A@20->11, B@30->20, B@40->21.
    let quotes_sorted = vec![
        tick_at(0, "A", 10.0),
        tick_at(5, "B", 20.0),
        tick_at(15, "A", 11.0),
        tick_at(25, "A", 12.0),
        tick_at(35, "B", 21.0),
    ];
    let agg_sql = "SELECT t.sym, COUNT(*), SUM(q.px) FROM trades t \
                   ASOF JOIN quotes q ON (t.sym = q.sym) GROUP BY t.sym ORDER BY t.sym";
    let expected = vec![
        vec![
            Value::Text("A".to_string()),
            Value::Long(2),
            Value::Float(21.0),
        ],
        vec![
            Value::Text("B".to_string()),
            Value::Long(2),
            Value::Float(41.0),
        ],
    ];

    // Sorted right side: the streaming aggregate path must run and
    // never materialise joined rows.
    let sorted_engine = Engine::in_memory();
    load_ticks(&sorted_engine, "trades", &trades);
    load_ticks(&sorted_engine, "quotes", &quotes_sorted);
    let (result, stats) = sorted_engine
        .execute_with_stats(agg_sql)
        .expect("streaming asof aggregate");
    let rows = match result {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows, got {other:?}"),
    };
    assert_rows_close(&expected, &rows, "streaming asof aggregate");
    assert_eq!(
        stats.materialised_join_rows, 0,
        "streaming ASOF aggregate must not materialise joined rows (stats {stats:?})"
    );
    assert!(
        stats.asof_right_rows_examined > 0,
        "direct matcher should have examined right rows (stats {stats:?})"
    );

    // Unsorted right side: falls back to the materialised executor and
    // must produce identical aggregate results.
    let mut quotes_unsorted = quotes_sorted.clone();
    quotes_unsorted.reverse();
    let plain_engine = Engine::in_memory();
    load_ticks(&plain_engine, "trades", &trades);
    load_ticks(&plain_engine, "quotes", &quotes_unsorted);
    let plain_rows = value_rows(&plain_engine, agg_sql);
    assert_rows_close(&expected, &plain_rows, "materialised asof aggregate");
}

#[test]
fn asof_tolerances_are_scope_keyed_inner_before_outer() {
    // One trade at t=100s/A; one quote at t=94s/A px=333.
    // Outer ASOF tolerance 3s: quote is 6s old -> no match (NULL).
    // Inner (projection subquery, textually first) tolerance 7s: match.
    // If specs were consumed in planner order instead of textual scope
    // order, the tolerances would swap and both values would flip.
    let engine = Engine::in_memory();
    load_ticks(&engine, "trades", &[tick_at(100, "A", 1.0)]);
    load_ticks(&engine, "quotes", &[tick_at(94, "A", 333.0)]);
    let rows = value_rows(
        &engine,
        "SELECT t.sym, q.px, \
         (SELECT y.px FROM trades x ASOF JOIN quotes y ON (x.sym = y.sym) TOLERANCE 7s LIMIT 1) \
         FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym) TOLERANCE 3s",
    );
    assert_rows_close(
        &[vec![
            Value::Text("A".to_string()),
            Value::Null,
            Value::Float(333.0),
        ]],
        &rows,
        "scope-keyed asof tolerances",
    );
}

#[test]
fn partition_cache_append_after_query_visible_and_index_extended() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk");
    let rows = 50_000usize;
    load_uniform(&engine, rows, 100);

    let count_sql = "SELECT COUNT(*) FROM m WHERE sym = 'S0042'";
    let (result, stats) = engine.execute_with_stats(count_sql).expect("query 1");
    match result {
        QueryResult::Rows(rs) => {
            assert_eq!(rs.rows(), vec![vec![Value::Long((rows / 100) as i64)]])
        }
        other => panic!("expected rows, got {other:?}"),
    }
    assert!(
        stats.rows_skipped_by_group_index > (rows * 9 / 10) as u64,
        "first query should use the grouped index (stats {stats:?})"
    );

    // Append 200 more S0042 rows into the same (still open) day
    // partition, then re-query: the cache generation bump must make
    // the new rows visible and the grouped index must be extended
    // (not rebuilt from scratch / stale).
    // Timestamps in the final 200 seconds of the same day (after every
    // loaded row, so the partition stays in-day and sorted).
    let mut tuples: Vec<String> = Vec::with_capacity(200);
    for k in 0..200i64 {
        let ts = fmt_ts(common::ticks::BASE_NS + NS_PER_DAY - (200 - k) * NS_PER_SEC);
        tuples.push(format!("('{ts}', 'S0042', 100.0, 1)"));
    }
    for batch in tuples.chunks(100) {
        ok(
            &engine,
            &format!("INSERT INTO m VALUES {}", batch.join(", ")),
        );
    }

    let (result, stats) = engine.execute_with_stats(count_sql).expect("query 2");
    match result {
        QueryResult::Rows(rs) => assert_eq!(
            rs.rows(),
            vec![vec![Value::Long((rows / 100 + 200) as i64)]],
            "appended rows must be visible through the cache"
        ),
        other => panic!("expected rows, got {other:?}"),
    }
    assert!(
        stats.rows_scanned < 5_000,
        "extended grouped index should still prune the scan (stats {stats:?})"
    );
    assert!(
        stats.rows_skipped_by_group_index > (rows * 9 / 10) as u64,
        "second query should still use the grouped index (stats {stats:?})"
    );
}

#[test]
fn partition_cache_closed_partition_repeated_selective_queries() {
    let dir = tempfile::tempdir().expect("tempdir");
    let rows = 50_000usize;
    // Load open, then seal the day partition before any SQL query so
    // the first engine query loads/persists .gidx and later queries
    // reuse the cached template.
    {
        let engine = Engine::open(dir.path()).expect("open disk");
        load_uniform(&engine, rows, 100);
    }
    let pdir = dir.path().join("2026.12.11").join("m");
    assert!(pdir.is_dir(), "partition dir missing: {}", pdir.display());
    std::fs::write(pdir.join(".closed"), b"").expect("write .closed marker");

    let engine = Engine::open(dir.path()).expect("reopen disk");
    let day_pct = |frac: f64| fmt_ts(common::ticks::BASE_NS + (NS_PER_DAY as f64 * frac) as i64);
    let sql = format!(
        "SELECT COUNT(*) FROM m WHERE sym = 'S0042' AND ts >= '{}' AND ts < '{}'",
        day_pct(0.50),
        day_pct(0.51)
    );
    // Window [0.50, 0.51) of the day at 50k rows: 500 rows, 5 of sym S0042.
    for attempt in 1..=3 {
        let (result, stats) = engine.execute_with_stats(&sql).expect("closed query");
        match result {
            QueryResult::Rows(rs) => {
                assert_eq!(rs.rows(), vec![vec![Value::Long(5)]], "attempt {attempt}")
            }
            other => panic!("expected rows, got {other:?}"),
        }
        let skipped = stats.rows_skipped_by_ts_search + stats.rows_skipped_by_group_index;
        assert!(
            stats.rows_scanned <= 1_000,
            "attempt {attempt}: selective query should prune on closed partition (stats {stats:?})"
        );
        assert!(
            skipped > (rows * 9 / 10) as u64,
            "attempt {attempt}: attributes should skip most rows (stats {stats:?})"
        );
    }
}

#[test]
fn drop_table_after_queries_then_recreate() {
    // On Windows, removing partition directories fails while cached
    // partition mmaps are still held; DROP must clear the cache first.
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    );
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAPL', 1.5), \
         ('2026-12-11 10:01:00', 'MSFT', 2.5), \
         ('2026-12-11 10:02:00', 'AAPL', 3.5)",
    );
    // Populate the partition cache with a selective attribute query.
    let rows = value_rows(&engine, "SELECT COUNT(*) FROM t WHERE sym = 'AAPL'");
    assert_eq!(rows, vec![vec![Value::Long(2)]]);
    let _ = value_rows(&engine, "SELECT COUNT(*) FROM t WHERE sym = 'AAPL'");

    ok(&engine, "DROP TABLE t");
    let pdir = dir.path().join("2026.12.11").join("t");
    assert!(
        !pdir.exists(),
        "dropped table partition dir should be removed: {}",
        pdir.display()
    );

    // Recreate under the same name and use it normally.
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    );
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 11:00:00', 'NVDA', 9.5)",
    );
    let rows = value_rows(&engine, "SELECT COUNT(*) FROM t WHERE sym = 'NVDA'");
    assert_eq!(rows, vec![vec![Value::Long(1)]]);
    let rows = value_rows(&engine, "SELECT COUNT(*) FROM t");
    assert_eq!(rows, vec![vec![Value::Long(1)]]);
}

/// Release-only: median wall-clock of a tiny 10-row query over a
/// 1M-symbol dictionary must stay under 0.5ms (dictionary snapshot is
/// O(1); per-query work must not scale with dictionary size).
/// Run with `cargo test --release -- --ignored phase3`.
#[test]
#[cfg_attr(debug_assertions, ignore = "release-only timing check")]
fn tiny_query_median_under_half_ms_release_only() {
    use std::time::Instant;

    let dir = tempfile::tempdir().expect("tempdir");
    {
        let db = Database::open(dir.path()).expect("open db");
        for i in 0..1_000_000 {
            db.intern_symbol(&format!("W{i}")).expect("intern");
        }
        db.flush().expect("flush dict");
    }
    let engine = Engine::open(dir.path()).expect("open engine");
    ok(
        &engine,
        "CREATE TABLE tiny (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    );
    let mut sql = String::from("INSERT INTO tiny VALUES ");
    for i in 0..10 {
        if i > 0 {
            sql.push_str(", ");
        }
        sql.push_str(&format!("('2026-12-11 10:0{i}:00', 'W{i}', 1.5)"));
    }
    ok(&engine, &sql);

    for _ in 0..5 {
        let _ = engine.execute("SELECT COUNT(*) FROM tiny").expect("warmup");
    }
    let mut samples: Vec<std::time::Duration> = Vec::with_capacity(21);
    for _ in 0..21 {
        let start = Instant::now();
        let _ = engine.execute("SELECT COUNT(*) FROM tiny").expect("query");
        samples.push(start.elapsed());
    }
    samples.sort();
    let median = samples[samples.len() / 2];
    assert!(
        median < std::time::Duration::from_micros(500),
        "tiny query median {median:?} over 1M-symbol dictionary exceeds 0.5ms"
    );
}
