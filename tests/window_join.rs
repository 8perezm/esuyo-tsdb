//! WINDOW JOIN (`wj`/`wj1`) differential test against a naive
//! nested-loop reference (design the WINDOW-JOIN design notes).
//!
//! The reference is deliberately simple: for each trade (in storage
//! order) it scans every quote, keeps the same-key rows inside
//! `[ts+lo, ts+hi]` (sorted by `(time, storage order)`), prepends the
//! single prevailing row for `WJ`, and aggregates by plain loops.
//! Generated data exercises duplicate timestamps, NULL keys/
//! prices/quantities, symbols present on one side only, an empty day
//! partition, and windows wider than the data. Every query runs on
//! in-memory, on-disk partitioned and CLUSTER BY sealed layouts,
//! before/after DELETE and ALTER TABLE ADD COLUMN, and the headline
//! query also runs under rayon pools of 1, 2 and 4 threads.
//! Prices are multiples of 0.5 so float sums are exact and the
//! sliding executor must agree with the naive sums bit-for-bit.

#![allow(dead_code)]

mod common;

use std::collections::HashSet;
use std::sync::Arc;

use esuyo_tsdb::{CancelToken, Decimal, Engine, Error, QueryResult, Value};

use common::ticks::{fmt_ts, XorShift64, BASE_NS, NS_PER_DAY, NS_PER_SEC};

const BASE: i64 = BASE_NS; // 2026-12-11 00:00:00 UTC
const DAY_OFFSETS: &[i64] = &[0, 1, 2, 4]; // day 3 is an empty partition
const MIN_NS: i64 = 60 * NS_PER_SEC;

#[derive(Clone, Debug)]
struct Row {
    id: i64,
    ts: Option<i64>,
    sym: Option<String>,
    src: Option<String>,
    px: Option<f64>,
    qty: Option<i64>,
}

fn gen(seed: u64, left: bool, per_day: usize) -> Vec<Row> {
    let mut rng = XorShift64::new(seed);
    let mut out = Vec::new();
    for &day in DAY_OFFSETS {
        let day_start = BASE + day * NS_PER_DAY;
        for _ in 0..per_day {
            // 50% minute-quantised (duplicates), 30% second-quantised,
            // 20% arbitrary microseconds. (The designated timestamp
            // column rejects NULL inserts, so times are always present
            // here; NULL-time handling is defensive in the executor.)
            let ts = if rng.chance(0.50) {
                Some(day_start + (rng.below(12 * 60) as i64) * MIN_NS)
            } else if rng.chance(0.60) {
                Some(day_start + (rng.below(12 * 3600) as i64) * NS_PER_SEC)
            } else {
                Some(
                    day_start
                        + rng.below(12 * 3600) as i64 * NS_PER_SEC
                        + rng.below(1_000_000) as i64 * 1_000,
                )
            };
            let sym = if rng.chance(0.08) {
                None
            } else {
                let names: &[&str] = if left {
                    &["A", "B", "C"]
                } else {
                    &["A", "B", "D"]
                };
                Some(names[rng.below(names.len() as u64) as usize].to_string())
            };
            let src = if rng.chance(0.10) {
                None
            } else if rng.chance(0.5) {
                Some("X".to_string())
            } else {
                Some("Y".to_string())
            };
            let px = if rng.chance(0.15) {
                None
            } else {
                // Multiples of 0.5 in [90, 130]: exact in f64.
                Some((180 + rng.below(80) as i64) as f64 / 2.0)
            };
            let qty = if rng.chance(0.10) {
                None
            } else {
                Some((rng.below(9) + 1) as i64)
            };
            out.push(Row {
                id: out.len() as i64 + 1,
                ts,
                sym,
                src,
                px,
                qty,
            });
        }
    }
    out
}

// ---------------------------------------------------------------------------
// Naive reference
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
struct WindowSpec {
    lo: Option<i64>,
    hi: Option<i64>,
    prevailing: bool,
    multi_key: bool,
    global: bool,
}

/// The reference set for one trade: right rows sorted by
/// `(time, storage order)` in the window, with the prevailing row
/// prepended for `WJ`. Returns indexes into `quotes` (post-filter).
fn ref_set<'a>(trade: &Row, quotes: &'a [Row], spec: &WindowSpec) -> Vec<&'a Row> {
    let (Some(tts), true) = (trade.ts, !trade.sym.is_none() || spec.global) else {
        return Vec::new();
    };
    if spec.multi_key && trade.src.is_none() {
        return Vec::new();
    }
    let lo = spec.lo.map(|o| tts.saturating_add(o)).unwrap_or(i64::MIN);
    let hi = spec.hi.map(|o| tts.saturating_add(o)).unwrap_or(i64::MAX);
    let mut sorted: Vec<&Row> = quotes
        .iter()
        .filter(|q| {
            q.ts.is_some()
                && (spec.global || (q.sym == trade.sym && (!spec.multi_key || q.src == trade.src)))
        })
        .collect();
    // Stable sort by time keeps storage (vector) order within ties.
    sorted.sort_by_key(|q| q.ts.unwrap_or(i64::MIN));
    let mut set: Vec<&Row> = Vec::new();
    if spec.prevailing && spec.lo.is_some() {
        if let Some(prev) = sorted.iter().rev().find(|q| q.ts.unwrap_or(i64::MAX) < lo) {
            set.push(prev);
        }
    }
    set.extend(sorted.into_iter().filter(|q| {
        let t = q.ts.unwrap_or(i64::MIN);
        t >= lo && t <= hi
    }));
    set
}

fn fsum(vals: impl Iterator<Item = Option<f64>>) -> Option<f64> {
    let mut acc: Option<f64> = None;
    for x in vals.flatten() {
        acc = Some(acc.unwrap_or(0.0) + x);
    }
    acc
}

fn ref_row(trade: &Row, quotes: &[Row], spec: &WindowSpec) -> Vec<Value> {
    let set = ref_set(trade, quotes, spec);
    let count_star = Value::Long(set.len() as i64);
    let count_px = Value::Long(set.iter().filter(|q| q.px.is_some()).count() as i64);
    let sum_px = fsum(set.iter().map(|q| q.px));
    let n_px = set.iter().filter(|q| q.px.is_some()).count();
    let avg_px = sum_px.map(|s| Value::Float(s / n_px as f64));
    let min_px = set
        .iter()
        .filter_map(|q| q.px)
        .fold(None::<f64>, |a, x| Some(a.map_or(x, |a| a.min(x))));
    let max_px = set
        .iter()
        .filter_map(|q| q.px)
        .fold(None::<f64>, |a, x| Some(a.map_or(x, |a| a.max(x))));
    // Issue #293: FIRST/LAST keep the frame's extremal row even
    // when its px is NULL (no longer the first/last non-NULL px).
    let first_px = set.first().and_then(|q| q.px);
    let last_px = set.last().and_then(|q| q.px);
    let sum_qty: Option<i64> = {
        let mut acc: Option<i128> = None;
        for q in &set {
            if let Some(x) = q.qty {
                acc = Some(acc.unwrap_or(0) + x as i128);
            }
        }
        acc.and_then(|s| i64::try_from(s).ok())
    };
    let weighted = match (
        fsum(set.iter().map(|q| match (q.px, q.qty) {
            (Some(p), Some(k)) => Some(p * k as f64),
            _ => None,
        })),
        sum_qty,
    ) {
        (Some(num), Some(den)) if den != 0 => Some(Value::Float(num / den as f64)),
        _ => None,
    };
    vec![
        Value::Long(trade.id),
        count_star,
        count_px,
        sum_px.map_or(Value::Null, Value::Float),
        avg_px.unwrap_or(Value::Null),
        min_px.map_or(Value::Null, Value::Float),
        max_px.map_or(Value::Null, Value::Float),
        first_px.map_or(Value::Null, Value::Float),
        last_px.map_or(Value::Null, Value::Float),
        // SUM over a LONG column returns NUMERIC in this engine.
        sum_qty.map_or(Value::Null, |s| Value::Numeric(Decimal::from_i64(s))),
        weighted.unwrap_or(Value::Null),
    ]
}

fn ref_median_row(trade: &Row, quotes: &[Row], spec: &WindowSpec) -> Vec<Value> {
    let set = ref_set(trade, quotes, spec);
    let mut vals: Vec<f64> = set.iter().filter_map(|q| q.px).collect();
    vals.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let median = if vals.is_empty() {
        Value::Null
    } else if vals.len() % 2 == 1 {
        Value::Float(vals[vals.len() / 2])
    } else {
        Value::Float((vals[vals.len() / 2 - 1] + vals[vals.len() / 2]) / 2.0)
    };
    let distinct: HashSet<u64> = set
        .iter()
        .filter_map(|q| q.px)
        .map(|p| p.to_bits())
        .collect();
    vec![
        Value::Long(trade.id),
        median,
        Value::Long(distinct.len() as i64),
    ]
}

// ---------------------------------------------------------------------------
// Engine helpers
// ---------------------------------------------------------------------------

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn create(engine: &Engine, table: &str, cluster: bool) {
    let suffix = if cluster { " CLUSTER BY (sym)" } else { "" };
    ok(
        engine,
        &format!(
            "CREATE TABLE {table} (id LONG, ts TIMESTAMP, sym SYMBOL, src SYMBOL, px DOUBLE, qty LONG){suffix}"
        ),
    );
}

fn insert(engine: &Engine, table: &str, data: &[Row]) {
    for chunk in data.chunks(150) {
        let vals: Vec<String> = chunk
            .iter()
            .map(|r| {
                let ts =
                    r.ts.map_or("NULL".to_string(), |t| format!("'{}'", fmt_ts(t)));
                let sym = r.sym.as_ref().map_or("NULL".into(), |s| format!("'{s}'"));
                let src = r.src.as_ref().map_or("NULL".into(), |s| format!("'{s}'"));
                let px = r.px.map_or("NULL".into(), |p| format!("{p}"));
                let qty = r.qty.map_or("NULL".into(), |k| k.to_string());
                format!("({}, {}, {}, {}, {}, {})", r.id, ts, sym, src, px, qty)
            })
            .collect();
        ok(
            engine,
            &format!("INSERT INTO {table} VALUES {}", vals.join(", ")),
        );
    }
}

/// PG float equality for result comparison: NaN equals NaN
/// (computed NaN floats are genuine values, so `f64 ==` would
/// report a spurious mismatch when both paths produce NaN).
fn values_match(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Float(x), Value::Float(y)) => x == y || (x.is_nan() && y.is_nan()),
        _ => a == b,
    }
}

fn rows_match(expected: &[Vec<Value>], actual: &[Vec<Value>]) -> bool {
    expected.len() == actual.len()
        && expected
            .iter()
            .zip(actual)
            .all(|(e, a)| e.len() == a.len() && e.iter().zip(a).all(|(u, v)| values_match(u, v)))
}

fn compare(
    label: &str,
    sql: &str,
    expected: &[Vec<Value>],
    actual: &[Vec<Value>],
    failures: &mut Vec<String>,
) {
    if rows_match(expected, actual) {
        return;
    }
    let mut msg = format!(
        "{label}: mismatch for {sql}\nexpected {} rows, got {} rows\n",
        expected.len(),
        actual.len()
    );
    for (i, (e, a)) in expected.iter().zip(actual.iter()).enumerate() {
        if !rows_match(std::slice::from_ref(e), std::slice::from_ref(a)) {
            msg.push_str(&format!("row {i}:\n  expected {e:?}\n  actual   {a:?}\n"));
            if msg.lines().count() > 40 {
                break;
            }
        }
    }
    failures.push(msg);
}

const AGG_COLS: &str =
    "COUNT(*), COUNT(q.px), SUM(q.px), AVG(q.px), MIN(q.px), MAX(q.px), FIRST(q.px), LAST(q.px), SUM(q.qty), SUM(q.px * q.qty) / SUM(q.qty)";

/// Plain-column aggregates only (no expression arguments): the shape
/// the direct typed executor (`try_window_join_direct`) serves.
/// Columns match the first ten of `ref_row` (which appends the
/// weighted-average column for the expression battery).
const PLAIN_AGG_COLS: &str =
    "COUNT(*), COUNT(q.px), SUM(q.px), AVG(q.px), MIN(q.px), MAX(q.px), FIRST(q.px), LAST(q.px), SUM(q.qty)";

fn run_battery(
    label: &str,
    engine: &Engine,
    trades: &[Row],
    quotes: &[Row],
    failures: &mut Vec<String>,
) {
    // Sorted-by-id expectation follows the ORDER BY t.id in each query.
    let mut by_id: Vec<&Row> = trades.iter().collect();
    by_id.sort_by_key(|t| t.id);

    let cases: Vec<(&str, WindowSpec, Vec<Row>, Vec<Row>)> = vec![
        (
            "WJ 5m/5m",
            WindowSpec {
                lo: Some(-5 * MIN_NS),
                hi: Some(5 * MIN_NS),
                prevailing: true,
                multi_key: false,
                global: false,
            },
            trades.to_vec(),
            quotes.to_vec(),
        ),
        (
            "WJ1 current/1h",
            WindowSpec {
                lo: Some(0),
                hi: Some(3600 * NS_PER_SEC),
                prevailing: false,
                multi_key: false,
                global: false,
            },
            trades.to_vec(),
            quotes.to_vec(),
        ),
        (
            "WJ unbounded/10m (prevailing impossible)",
            WindowSpec {
                lo: None,
                hi: Some(10 * MIN_NS),
                prevailing: true,
                multi_key: false,
                global: false,
            },
            trades.to_vec(),
            quotes.to_vec(),
        ),
        (
            "WJ wider than the data",
            WindowSpec {
                lo: Some(-30 * NS_PER_DAY),
                hi: Some(30 * NS_PER_DAY),
                prevailing: true,
                multi_key: false,
                global: false,
            },
            trades.to_vec(),
            quotes.to_vec(),
        ),
    ];
    for (name, spec, tr, qu) in &cases {
        let mode = if spec.prevailing { "WJ" } else { "WJ1" };
        let (lo_sql, hi_sql) = match (spec.lo, spec.hi) {
            (Some(l), Some(h)) => {
                let b = |o: i64| {
                    if o < 0 {
                        format!("{}s PRECEDING", -o / NS_PER_SEC)
                    } else if o == 0 {
                        "CURRENT ROW".to_string()
                    } else {
                        format!("{}s FOLLOWING", o / NS_PER_SEC)
                    }
                };
                (b(l), b(h))
            }
            (None, Some(h)) => (
                "UNBOUNDED PRECEDING".to_string(),
                format!("{}s FOLLOWING", h / NS_PER_SEC),
            ),
            _ => unreachable!("battery bounds"),
        };
        let sql = format!(
            "SELECT t.id, {AGG_COLS} FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
             RANGE BETWEEN {lo_sql} AND {hi_sql} {mode} ORDER BY t.id"
        );
        let exp: Vec<Vec<Value>> = by_id.iter().map(|t| ref_row(t, qu, spec)).collect();
        compare(
            &format!("{label} [{name}]"),
            &sql,
            &exp,
            &rows(engine, &sql),
            failures,
        );
        let _ = (tr, name);
    }

    // Right-side WHERE filter (applies before grouping/prevailing)
    // plus a left-side filter.
    let spec = WindowSpec {
        lo: Some(-5 * MIN_NS),
        hi: Some(5 * MIN_NS),
        prevailing: true,
        multi_key: false,
        global: false,
    };
    let sql = format!(
        "SELECT t.id, {AGG_COLS} FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ WHERE t.qty >= 4 AND q.px > 100 ORDER BY t.id"
    );
    let kept_trades: Vec<Row> = trades
        .iter()
        .filter(|t| t.qty.is_some_and(|k| k >= 4))
        .cloned()
        .collect();
    let kept_quotes: Vec<Row> = quotes
        .iter()
        .filter(|q| q.px.is_some_and(|p| p > 100.0))
        .cloned()
        .collect();
    let mut kept_sorted: Vec<&Row> = kept_trades.iter().collect();
    kept_sorted.sort_by_key(|t| t.id);
    let exp: Vec<Vec<Value>> = kept_sorted
        .iter()
        .map(|t| ref_row(t, &kept_quotes, &spec))
        .collect();
    compare(
        &format!("{label} [where-filters]"),
        &sql,
        &exp,
        &rows(engine, &sql),
        failures,
    );

    // Global (no ON) join, WJ1.
    let gspec = WindowSpec {
        lo: Some(-2 * MIN_NS),
        hi: Some(2 * MIN_NS),
        prevailing: false,
        multi_key: false,
        global: true,
    };
    let sql = format!(
        "SELECT t.id, {AGG_COLS} FROM trades t WINDOW JOIN quotes q \
         RANGE BETWEEN 2m PRECEDING AND 2m FOLLOWING WJ1 ORDER BY t.id"
    );
    let exp: Vec<Vec<Value>> = by_id.iter().map(|t| ref_row(t, quotes, &gspec)).collect();
    compare(
        &format!("{label} [global]"),
        &sql,
        &exp,
        &rows(engine, &sql),
        failures,
    );

    // Multi-key join.
    let mspec = WindowSpec {
        lo: Some(-5 * MIN_NS),
        hi: Some(5 * MIN_NS),
        prevailing: true,
        multi_key: true,
        global: false,
    };
    let sql = format!(
        "SELECT t.id, {AGG_COLS} FROM trades t WINDOW JOIN quotes q \
         ON (t.sym = q.sym AND t.src = q.src) RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id"
    );
    let exp: Vec<Vec<Value>> = by_id.iter().map(|t| ref_row(t, quotes, &mspec)).collect();
    compare(
        &format!("{label} [multi-key]"),
        &sql,
        &exp,
        &rows(engine, &sql),
        failures,
    );

    // Explicit TIME (same semantics as the designated timestamps).
    let sql = format!(
        "SELECT t.id, {AGG_COLS} FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
         TIME (t.ts, q.ts) RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id"
    );
    let exp: Vec<Vec<Value>> = by_id.iter().map(|t| ref_row(t, quotes, &spec)).collect();
    compare(
        &format!("{label} [explicit-time]"),
        &sql,
        &exp,
        &rows(engine, &sql),
        failures,
    );

    // Fallback aggregates (per-window rescan): median + distinct count.
    let sql = "SELECT t.id, MEDIAN(q.px), COUNT(DISTINCT q.px) FROM trades t \
               WINDOW JOIN quotes q ON (t.sym = q.sym) \
               RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id";
    let exp: Vec<Vec<Value>> = by_id
        .iter()
        .map(|t| ref_median_row(t, quotes, &spec))
        .collect();
    compare(
        &format!("{label} [fallback-aggs]"),
        sql,
        &exp,
        &rows(engine, sql),
        failures,
    );

    // Plain-column aggregates only: the direct typed executor's
    // shape. Where the layout admits it (time-sorted partitions,
    // sealed CLUSTER BY) this exercises the sliding kernels
    // (incl. the MIN/MAX/FIRST/LAST deques and prevailing-row
    // removal); elsewhere it still guards the fallback.
    run_plain_battery(label, engine, trades, quotes, failures);
}

/// WINDOW JOIN with plain-column aggregates over several windows,
/// compared against the naive reference (first ten columns).
fn run_plain_battery(
    label: &str,
    engine: &Engine,
    trades: &[Row],
    quotes: &[Row],
    failures: &mut Vec<String>,
) {
    let mut by_id: Vec<&Row> = trades.iter().collect();
    by_id.sort_by_key(|t| t.id);
    let cases: Vec<(&str, WindowSpec, &str)> = vec![
        (
            "plain WJ 5m/5m",
            WindowSpec {
                lo: Some(-5 * MIN_NS),
                hi: Some(5 * MIN_NS),
                prevailing: true,
                multi_key: false,
                global: false,
            },
            "5m PRECEDING AND 5m FOLLOWING WJ",
        ),
        (
            "plain WJ1 current/1h",
            WindowSpec {
                lo: Some(0),
                hi: Some(3600 * NS_PER_SEC),
                prevailing: false,
                multi_key: false,
                global: false,
            },
            "CURRENT ROW AND 3600s FOLLOWING WJ1",
        ),
        (
            "plain WJ unbounded/10m",
            WindowSpec {
                lo: None,
                hi: Some(10 * MIN_NS),
                prevailing: true,
                multi_key: false,
                global: false,
            },
            "UNBOUNDED PRECEDING AND 10m FOLLOWING WJ",
        ),
        (
            "plain WJ 5m/unbounded",
            WindowSpec {
                lo: Some(-5 * MIN_NS),
                hi: None,
                prevailing: true,
                multi_key: false,
                global: false,
            },
            "5m PRECEDING AND UNBOUNDED FOLLOWING WJ",
        ),
        (
            "plain WJ wider than the data",
            WindowSpec {
                lo: Some(-30 * NS_PER_DAY),
                hi: Some(30 * NS_PER_DAY),
                prevailing: true,
                multi_key: false,
                global: false,
            },
            "2592000s PRECEDING AND 2592000s FOLLOWING WJ",
        ),
    ];
    for (name, spec, range_sql) in &cases {
        let sql = format!(
            "SELECT t.id, {PLAIN_AGG_COLS} FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
             RANGE BETWEEN {range_sql} ORDER BY t.id"
        );
        let exp: Vec<Vec<Value>> = by_id
            .iter()
            .map(|t| ref_row(t, quotes, spec)[..10].to_vec())
            .collect();
        compare(
            &format!("{label} [{name}]"),
            &sql,
            &exp,
            &rows(engine, &sql),
            failures,
        );
    }
}

fn seal_all(engine: &Engine, table: &str) {
    for d in DAY_OFFSETS {
        let date = fmt_ts(BASE + d * NS_PER_DAY);
        ok(
            engine,
            &format!(
                "SEAL TABLE {table} FOR DATE '{}'",
                date.split(' ').next().unwrap()
            ),
        );
    }
}

fn delete_qty_ge(engine: &Engine, table: &str, data: &mut Vec<Row>) {
    ok(engine, &format!("DELETE FROM {table} WHERE qty >= 7"));
    data.retain(|r| r.qty.is_none_or(|k| k < 7));
}

fn delete_first_day(engine: &Engine, table: &str, data: &mut Vec<Row>) {
    ok(
        engine,
        &format!("DELETE FROM {table} WHERE ts < '2026-12-12 00:00:00'"),
    );
    let bound = BASE + NS_PER_DAY;
    data.retain(|r| r.ts.is_none_or(|t| t >= bound));
}

#[test]
fn window_join_matches_naive_reference() {
    let mut failures: Vec<String> = Vec::new();

    // ---------------- In-memory (+ ALTER stage) ----------------
    let trades = gen(11, true, 60);
    let quotes = gen(29, false, 45);
    let mem = Engine::in_memory();
    create(&mem, "trades", false);
    create(&mem, "quotes", false);
    insert(&mem, "trades", &trades);
    insert(&mem, "quotes", &quotes);
    run_battery("mem", &mem, &trades, &quotes, &mut failures);
    ok(&mem, "ALTER TABLE trades ADD COLUMN note LONG DEFAULT 9");
    ok(&mem, "ALTER TABLE quotes ADD COLUMN note LONG DEFAULT 9");
    run_battery("mem-alter", &mem, &trades, &quotes, &mut failures);

    // ---------------- Thread-count independence ----------------
    let headline = format!(
        "SELECT t.id, {AGG_COLS} FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id"
    );
    let spec = WindowSpec {
        lo: Some(-5 * MIN_NS),
        hi: Some(5 * MIN_NS),
        prevailing: true,
        multi_key: false,
        global: false,
    };
    let mut by_id: Vec<&Row> = trades.iter().collect();
    by_id.sort_by_key(|t| t.id);
    let exp: Vec<Vec<Value>> = by_id.iter().map(|t| ref_row(t, &quotes, &spec)).collect();
    for threads in [1usize, 2, 4] {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .build()
            .expect("rayon pool");
        let actual = pool.install(|| rows(&mem, &headline));
        compare(
            &format!("mem-threads-{threads}"),
            &headline,
            &exp,
            &actual,
            &mut failures,
        );
    }

    // ---------------- On-disk partitioned (+ DELETE stages) ----------------
    let mut trades = gen(11, true, 60);
    let mut quotes = gen(29, false, 45);
    let dir = tempfile::tempdir().expect("tempdir");
    let disk = Engine::open(dir.path()).expect("open disk");
    create(&disk, "trades", false);
    create(&disk, "quotes", false);
    insert(&disk, "trades", &trades);
    insert(&disk, "quotes", &quotes);
    run_battery("disk", &disk, &trades, &quotes, &mut failures);
    ok(&disk, "ALTER TABLE trades ADD COLUMN note LONG DEFAULT 9");
    ok(&disk, "ALTER TABLE quotes ADD COLUMN note LONG DEFAULT 9");
    run_battery("disk-alter", &disk, &trades, &quotes, &mut failures);
    delete_qty_ge(&disk, "trades", &mut trades);
    delete_qty_ge(&disk, "quotes", &mut quotes);
    run_battery("disk-delete-qty", &disk, &trades, &quotes, &mut failures);
    delete_first_day(&disk, "trades", &mut trades);
    delete_first_day(&disk, "quotes", &mut quotes);
    run_battery("disk-delete-day", &disk, &trades, &quotes, &mut failures);

    // ---------------- CLUSTER BY (sealed) ----------------
    let mut trades = gen(77, true, 60);
    let mut quotes = gen(53, false, 45);
    let cdir = tempfile::tempdir().expect("tempdir");
    let cluster = Engine::open(cdir.path()).expect("open clustered disk");
    create(&cluster, "trades", true);
    create(&cluster, "quotes", true);
    insert(&cluster, "trades", &trades);
    insert(&cluster, "quotes", &quotes);
    run_battery("cluster", &cluster, &trades, &quotes, &mut failures);
    seal_all(&cluster, "trades");
    seal_all(&cluster, "quotes");
    run_battery("cluster-sealed", &cluster, &trades, &quotes, &mut failures);
    delete_qty_ge(&cluster, "trades", &mut trades);
    delete_qty_ge(&cluster, "quotes", &mut quotes);
    run_battery("cluster-delete", &cluster, &trades, &quotes, &mut failures);
    seal_all(&cluster, "trades");
    seal_all(&cluster, "quotes");
    ok(
        &cluster,
        "ALTER TABLE trades ADD COLUMN note LONG DEFAULT 9",
    );
    ok(
        &cluster,
        "ALTER TABLE quotes ADD COLUMN note LONG DEFAULT 9",
    );
    run_battery("cluster-alter", &cluster, &trades, &quotes, &mut failures);

    assert!(
        failures.is_empty(),
        "{} window-join reference mismatches:\n{}",
        failures.len(),
        failures.join("\n\n")
    );
}

/// Direct typed executor coverage: the data is inserted in
/// timestamp order, so partitions are time-sorted and the direct
/// path (grouped index over sorted storage, or the parted index on
/// the sealed clustered layout) is eligible on every layout below —
/// unlike the random-order battery above, where it usually declines
/// to the materialised path. Plain-column aggregates are compared
/// against the naive reference, including under rayon pools of
/// 1/2/4 threads (results must be thread-count independent).
#[test]
fn window_join_direct_path_matches_naive_reference() {
    let mut failures: Vec<String> = Vec::new();
    let sorted = |mut v: Vec<Row>| -> Vec<Row> {
        // Stable sort: storage order = timestamp order, ties keep
        // generation order (the reference's tie-break).
        v.sort_by_key(|r| r.ts.unwrap_or(i64::MIN));
        v
    };
    let trades = sorted(gen(101, true, 60));
    let quotes = sorted(gen(202, false, 45));

    // ---------------- In-memory (time-sorted) ----------------
    let mem = Engine::in_memory();
    create(&mem, "trades", false);
    create(&mem, "quotes", false);
    insert(&mem, "trades", &trades);
    insert(&mem, "quotes", &quotes);
    run_plain_battery("direct-mem", &mem, &trades, &quotes, &mut failures);

    let headline = format!(
        "SELECT t.id, {PLAIN_AGG_COLS} FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id"
    );
    let spec = WindowSpec {
        lo: Some(-5 * MIN_NS),
        hi: Some(5 * MIN_NS),
        prevailing: true,
        multi_key: false,
        global: false,
    };
    let mut by_id: Vec<&Row> = trades.iter().collect();
    by_id.sort_by_key(|t| t.id);
    let exp: Vec<Vec<Value>> = by_id
        .iter()
        .map(|t| ref_row(t, &quotes, &spec)[..10].to_vec())
        .collect();
    for threads in [1usize, 2, 4] {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .build()
            .expect("rayon pool");
        let actual = pool.install(|| rows(&mem, &headline));
        compare(
            &format!("direct-mem-threads-{threads}"),
            &headline,
            &exp,
            &actual,
            &mut failures,
        );
    }

    // ---------------- On-disk plain (time-sorted) ----------------
    let dir = tempfile::tempdir().expect("tempdir");
    let disk = Engine::open(dir.path()).expect("open disk");
    create(&disk, "trades", false);
    create(&disk, "quotes", false);
    insert(&disk, "trades", &trades);
    insert(&disk, "quotes", &quotes);
    run_plain_battery("direct-disk", &disk, &trades, &quotes, &mut failures);

    // ---------------- CLUSTER BY sealed ----------------
    let cdir = tempfile::tempdir().expect("tempdir");
    let cluster = Engine::open(cdir.path()).expect("open clustered disk");
    create(&cluster, "trades", true);
    create(&cluster, "quotes", true);
    insert(&cluster, "trades", &trades);
    insert(&cluster, "quotes", &quotes);
    seal_all(&cluster, "trades");
    seal_all(&cluster, "quotes");
    run_plain_battery(
        "direct-cluster-sealed",
        &cluster,
        &trades,
        &quotes,
        &mut failures,
    );

    assert!(
        failures.is_empty(),
        "{} direct-path reference mismatches:\n{}",
        failures.len(),
        failures.join("\n\n")
    );
}

#[test]
fn window_join_rejections() {
    let engine = Engine::in_memory();
    create(&engine, "trades", false);
    create(&engine, "quotes", false);
    let cases = [
        // Bare right column outside an aggregate.
        "SELECT q.px FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING",
        // Left column inside an aggregate argument.
        "SELECT SUM(t.px) FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING",
        // Non-equality ON conjunct.
        "SELECT COUNT(*) FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym AND t.ts > q.ts) RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING",
        // Mixed WHERE conjunct.
        "SELECT COUNT(*) FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING WHERE t.sym = q.sym",
        // GROUP BY in the same SELECT.
        "SELECT t.sym, COUNT(*) FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING GROUP BY t.sym",
        // Window join not outermost (joined further within one SELECT).
        "SELECT COUNT(*) FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING JOIN trades t2 ON (q.sym = t2.sym)",
        // Malformed RANGE (start after end).
        "SELECT COUNT(*) FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) RANGE BETWEEN 1m FOLLOWING AND 1m PRECEDING",
        // Window function in the same SELECT.
        "SELECT COUNT(*) OVER () FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING",
        // Financial-aggregate second operands may not reference the
        // left side either (they are per-right-row values).
        "SELECT WAvg(q.qty, t.px) FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING",
        "SELECT VWap(t.px, q.qty) FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING",
    ];
    for sql in cases {
        assert!(engine.execute(sql).is_err(), "expected rejection: {sql}");
    }
    // The derived-table wrap of the same query is accepted.
    ok(
        &engine,
        "SELECT COUNT(*) FROM (SELECT t.sym AS s, COUNT(*) AS n FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) RANGE BETWEEN 1m PRECEDING AND 1m FOLLOWING)", // inner has GROUP BY-free shape; outer aggregates
    );
}

// ---------------------------------------------------------------------------
// Direct-vs-generic differential helpers
//
// The oracle for these tests is A/B equality on the same engine and
// the same stored data: the query as written (which the direct typed
// executor may serve) versus the same query with a right-side
// tautology conjunct appended to WHERE. A non-empty right-side
// predicate list makes `try_window_join_direct` decline, so the
// second run always takes the generic materialised path. Both paths
// use sliding add/subtract accumulation in segment order, so results
// must be bit-identical (rows() equality) and textually identical
// (to_text_rows() equality, which also catches -0.0 / REAL rendering
// differences). Float cases therefore deliberately do NOT compare
// against a from-scratch naive sum, whose last-bit result
// legitimately differs from any sliding implementation.
// ---------------------------------------------------------------------------

type Outcome = std::result::Result<(Vec<Vec<Value>>, Vec<Vec<Option<String>>>), Error>;

fn run_outcome(engine: &Engine, sql: &str) -> Outcome {
    match engine.execute(sql) {
        Ok(QueryResult::Rows(rs)) => Ok((rs.rows(), rs.to_text_rows())),
        Ok(other) => panic!("expected rows for {sql}, got {other:?}"),
        Err(e) => Err(e),
    }
}

fn texts(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

/// Force the generic materialised path: a right-side tautology
/// conjunct (`q.src IS NULL OR q.src IS NOT NULL`, true for every
/// right row including NULL-src rows) makes the direct executor
/// decline. Merged into an existing WHERE when there is one,
/// otherwise inserted as a new WHERE before HAVING/ORDER/LIMIT.
fn force_generic(sql: &str) -> String {
    let taut = "(q.src IS NULL OR q.src IS NOT NULL)";
    if let Some(pos) = sql.find(" WHERE ") {
        let mut s = sql.to_string();
        s.insert_str(pos + " WHERE ".len(), &format!("{taut} AND "));
        return s;
    }
    let mut cut = sql.len();
    for kw in [" HAVING", " ORDER BY", " LIMIT", " OFFSET"] {
        if let Some(p) = sql.find(kw) {
            cut = cut.min(p);
        }
    }
    let mut s = sql.to_string();
    s.insert_str(cut, &format!(" WHERE {taut}"));
    s
}

fn ab_compare(label: &str, engine: &Engine, sql: &str, failures: &mut Vec<String>) {
    let direct = run_outcome(engine, sql);
    let generic_sql = force_generic(sql);
    let generic = run_outcome(engine, &generic_sql);
    match (direct, generic) {
        (Ok((dr, dt)), Ok((gr, gt))) => {
            compare(label, sql, &dr, &gr, failures);
            for (i, (d, g)) in dt.iter().zip(gt.iter()).enumerate() {
                if d != g {
                    failures.push(format!(
                        "{label}: text mismatch row {i} for {sql}\n  direct  {d:?}\n  generic {g:?}"
                    ));
                    break;
                }
            }
        }
        (Err(de), Err(ge)) => {
            if de.to_string() != ge.to_string() {
                failures.push(format!(
                    "{label}: error mismatch for {sql}\n  direct:  {de}\n  generic: {ge}"
                ));
            }
        }
        (Ok(_), Err(ge)) => {
            failures.push(format!(
                "{label}: direct succeeded but generic failed ({ge}) for {sql}"
            ));
        }
        (Err(de), Ok(_)) => {
            failures.push(format!(
                "{label}: direct failed ({de}) but generic succeeded for {sql}"
            ));
        }
    }
}

fn ab_expect_both_err(label: &str, engine: &Engine, sql: &str, failures: &mut Vec<String>) {
    let direct = engine.execute(sql);
    let generic = engine.execute(&force_generic(sql));
    if !direct.is_err() || !generic.is_err() {
        failures.push(format!(
            "{label}: expected both paths to error for {sql}\n  direct:  {direct:?}\n  generic: {generic:?}"
        ));
    }
}

fn pick<'a>(rng: &mut XorShift64, pool: &'a [&'a str]) -> &'a str {
    pool[rng.below(pool.len() as u64) as usize]
}

// ---------------------------------------------------------------------------
// Type-matrix differential test: every column type the direct path
// accepts (SMALLINT/INTEGER/LONG/REAL/DOUBLE plain-column aggregates)
// plus every neighbouring type it must decline (NUMERIC, UUID,
// BOOLEAN, TEXT, non-designated TIMESTAMP), over extreme values,
// NULLs, NaN (the float NULL sentinel) and -0.0. Run on memory,
// disk-plain, and sealed CLUSTER BY layouts (the clustered layouts
// insert in (sym, ts) order so sealing builds the parted index the
// direct path's contiguous-segment route needs).
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct Q2Row {
    ts: i64,
    sym: Option<String>,
    tuple: String,
}

fn gen_matrix() -> (Vec<String>, Vec<Q2Row>) {
    let mut rng = XorShift64::new(0xC0FF_EE12_3456_789A);
    // Note: the integer type minima are the storage NULL sentinels
    // (checked_long/checked_short reject them on insert), so the
    // pools use -(max) / MIN+1 style extremes instead.
    let s_pool = ["NULL", "-32767", "-1", "0", "1", "7", "32767", "12345"];
    let i_pool = [
        "NULL",
        "-2147483647",
        "-100000",
        "0",
        "1",
        "999",
        "2147483647",
    ];
    let l_pool = [
        "NULL",
        "-9223372036854775807",
        "-1000000000000",
        "-1",
        "0",
        "1",
        "9007199254740993", // 2^53+1: exact int, rounds as f64
        "9223372036854775807",
    ];
    let r_pool = [
        "NULL",
        "-0.0",
        "0.0",
        "1.5",
        "-2.25",
        "3.4028235e38",
        "1e-30",
        "123456.0",
        "'NaN'::REAL",
    ];
    let f_pool = [
        "NULL",
        "-0.0",
        "0.0",
        "1.0",
        "-1.0",
        "1e308",
        "-1e308",
        "2.5",
        "1e-308",
        "5e-324",
        "'NaN'::DOUBLE",
    ];
    let n_pool = [
        "NULL",
        "0.00",
        "-1.25",
        "9999999999.99",
        "0.01",
        "123456789.12",
    ];
    let u_pool = [
        "NULL",
        "'00000000-0000-0000-0000-000000000001'",
        "'ffffffff-ffff-ffff-ffff-ffffffffffff'",
        "'123e4567-e89b-12d3-a456-426614174000'",
    ];
    // BOOLEAN columns reject NULL inserts in this engine, so the
    // pool is TRUE/FALSE only (COUNT(q.b) then equals COUNT(*)).
    let b_pool = ["TRUE", "FALSE"];
    let txt_pool = ["NULL", "''", "'a'", "'hello world'", "'quote''s'"];
    let srcs = ["X", "Y"];

    let mut quotes: Vec<Q2Row> = Vec::new();
    let mut qid = 0i64;
    for day in 0..3i64 {
        for slot in 0..140i64 {
            let ts = BASE + day * NS_PER_DAY + (slot * 300 + (slot % 3) * 7) * NS_PER_SEC;
            // 1-3 quotes per slot; slots share timestamps when the
            // count exceeds one (duplicate-timestamp coverage).
            let n = 1 + (slot % 3 == 0) as usize + (slot % 11 == 0) as usize;
            for _ in 0..n {
                qid += 1;
                let sym = if rng.chance(0.04) {
                    None
                } else {
                    Some(pick(&mut rng, &["A", "A", "B", "B", "C", "D"]).to_string())
                };
                let src = if rng.chance(0.10) {
                    "NULL".to_string()
                } else {
                    format!("'{}'", pick(&mut rng, &srcs))
                };
                let ts2 = if rng.chance(0.2) {
                    "NULL".to_string()
                } else {
                    format!("'{}'", fmt_ts(ts + 30 * NS_PER_SEC))
                };
                let sym_lit = sym
                    .as_ref()
                    .map_or("NULL".to_string(), |s| format!("'{s}'"));
                let tuple = format!(
                    "({qid}, '{}', {sym_lit}, {src}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {ts2})",
                    fmt_ts(ts),
                    pick(&mut rng, &s_pool),
                    pick(&mut rng, &i_pool),
                    pick(&mut rng, &l_pool),
                    pick(&mut rng, &r_pool),
                    pick(&mut rng, &f_pool),
                    pick(&mut rng, &n_pool),
                    pick(&mut rng, &u_pool),
                    pick(&mut rng, &b_pool),
                    pick(&mut rng, &txt_pool),
                );
                quotes.push(Q2Row { ts, sym, tuple });
            }
        }
    }

    let mut trades: Vec<String> = Vec::new();
    for k in 0..90i64 {
        let day = k / 30;
        let slot = k % 30;
        let ts = BASE + day * NS_PER_DAY + (slot * 780 + (slot % 4) * 53) * NS_PER_SEC;
        let sym = if rng.chance(0.05) {
            "NULL".to_string()
        } else {
            format!("'{}'", pick(&mut rng, &["A", "B", "C", "E"]))
        };
        let src = if rng.chance(0.10) {
            "NULL".to_string()
        } else {
            format!("'{}'", pick(&mut rng, &srcs))
        };
        // LONG left time: usually the ns timestamp, sometimes NULL
        // (empty set), saturating extremes, or plain 0 (1970).
        let lts = if rng.chance(0.10) {
            "NULL".to_string()
        } else if k % 37 == 0 {
            "9223372036854775807".to_string()
        } else if k % 29 == 0 {
            "0".to_string()
        } else {
            ts.to_string()
        };
        trades.push(format!(
            "({}, '{}', {sym}, {src}, {lts})",
            k + 1,
            fmt_ts(ts)
        ));
    }
    (trades, quotes)
}

fn create2(engine: &Engine, cluster: bool) {
    let suffix = if cluster { " CLUSTER BY (sym)" } else { "" };
    ok(
        engine,
        &format!("CREATE TABLE trades2 (id LONG, ts TIMESTAMP, sym SYMBOL, src SYMBOL, lts LONG){suffix}"),
    );
    ok(
        engine,
        &format!(
            "CREATE TABLE quotes2 (id LONG, ts TIMESTAMP, sym SYMBOL, src SYMBOL, \
             s SMALLINT, i INTEGER, l LONG, r REAL, f DOUBLE, n NUMERIC(12,2), \
             u UUID, b BOOLEAN, txt TEXT, ts2 TIMESTAMP){suffix}"
        ),
    );
}

fn insert_t2(engine: &Engine, trades: &[String]) {
    for chunk in trades.chunks(120) {
        ok(
            engine,
            &format!("INSERT INTO trades2 VALUES {}", chunk.join(", ")),
        );
    }
}

fn insert_q2(engine: &Engine, quotes: &[Q2Row], by_sym_ts: bool) {
    let mut v: Vec<&Q2Row> = quotes.iter().collect();
    if by_sym_ts {
        v.sort_by(|a, b| a.sym.cmp(&b.sym).then_with(|| a.ts.cmp(&b.ts)));
    } else {
        v.sort_by_key(|r| r.ts);
    }
    for chunk in v.chunks(120) {
        let tuples: Vec<&str> = chunk.iter().map(|r| r.tuple.as_str()).collect();
        ok(
            engine,
            &format!("INSERT INTO quotes2 VALUES {}", tuples.join(", ")),
        );
    }
}

fn run_matrix_battery(label: &str, engine: &Engine, failures: &mut Vec<String>) {
    // Every direct-eligible plain-column aggregate over all five
    // accepted storage types, in one query per window shape.
    let mut num_cols = String::from("COUNT(*)");
    for c in ["s", "i", "l", "r", "f"] {
        num_cols.push_str(&format!(
            ", COUNT(q.{c}), SUM(q.{c}), AVG(q.{c}), MIN(q.{c}), MAX(q.{c}), FIRST(q.{c}), LAST(q.{c})"
        ));
    }
    let ranges = [
        "5m PRECEDING AND 5m FOLLOWING WJ",
        "CURRENT ROW AND 1h FOLLOWING WJ1",
        "UNBOUNDED PRECEDING AND 10m FOLLOWING WJ",
        "10m PRECEDING AND UNBOUNDED FOLLOWING WJ1",
        "UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING WJ1",
        "100000d PRECEDING AND 100000d FOLLOWING WJ",
        "1s PRECEDING AND 90s FOLLOWING WJ",
        "90s PRECEDING AND 1s FOLLOWING WJ1",
    ];
    for range in ranges {
        let sql = format!(
            "SELECT t.id, {num_cols} FROM trades2 t WINDOW JOIN quotes2 q ON (t.sym = q.sym) \
             RANGE BETWEEN {range} ORDER BY t.id"
        );
        ab_compare(&format!("{label} [{range}]"), engine, &sql, failures);
    }

    let queries: Vec<String> = vec![
        // Types the direct path must decline (NUMERIC/UUID/BOOL/TEXT/
        // second TIMESTAMP): A/B equality proves the decline is clean.
        "SELECT t.id, COUNT(q.n), SUM(q.n), AVG(q.n), MIN(q.n), MAX(q.n), \
         COUNT(q.u), MIN(q.u), MAX(q.u), FIRST(q.u), LAST(q.u), \
         COUNT(q.b), MIN(q.b), MAX(q.b), \
         COUNT(q.txt), MIN(q.txt), MAX(q.txt), \
         COUNT(q.ts2), MIN(q.ts2), MAX(q.ts2), FIRST(q.ts2), LAST(q.ts2) \
         FROM trades2 t WINDOW JOIN quotes2 q ON (t.sym = q.sym) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id"
            .to_string(),
        // Global (no ON): direct requires exactly one key.
        "SELECT t.id, COUNT(*), SUM(q.f), MIN(q.f), MAX(q.f) FROM trades2 t \
         WINDOW JOIN quotes2 q RANGE BETWEEN 2m PRECEDING AND 2m FOLLOWING WJ1 ORDER BY t.id"
            .to_string(),
        // Multi-key: direct requires a single symbol key.
        "SELECT t.id, COUNT(*), SUM(q.f), AVG(q.l), MIN(q.s) FROM trades2 t \
         WINDOW JOIN quotes2 q ON (t.sym = q.sym AND t.src = q.src) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id"
            .to_string(),
        // Explicit designated times (direct-eligible shape).
        "SELECT t.id, COUNT(*), SUM(q.l), MIN(q.f), MAX(q.r) FROM trades2 t \
         WINDOW JOIN quotes2 q ON (t.sym = q.sym) TIME (t.ts, q.ts) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id"
            .to_string(),
        // LONG left time (direct TimeCol::Long route; NULL/extreme lts rows).
        "SELECT t.id, COUNT(*), SUM(q.l), MIN(q.f), MAX(q.f), FIRST(q.l), LAST(q.l) FROM trades2 t \
         WINDOW JOIN quotes2 q ON (t.sym = q.sym) TIME (t.lts, q.ts) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id"
            .to_string(),
        "SELECT t.id, COUNT(*), SUM(q.f) FROM trades2 t \
         WINDOW JOIN quotes2 q ON (t.sym = q.sym) TIME (t.lts, q.ts) \
         RANGE BETWEEN CURRENT ROW AND 1h FOLLOWING WJ1 ORDER BY t.id"
            .to_string(),
        // Non-designated right time: direct must decline.
        "SELECT t.id, COUNT(*), SUM(q.f), FIRST(q.s), LAST(q.s) FROM trades2 t \
         WINDOW JOIN quotes2 q ON (t.sym = q.sym) TIME (t.ts, q.ts2) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id"
            .to_string(),
        // Left-only WHERE.
        "SELECT t.id, COUNT(*), SUM(q.f) FROM trades2 t WINDOW JOIN quotes2 q ON (t.sym = q.sym) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ WHERE t.sym = 'A' AND t.id > 3 ORDER BY t.id"
            .to_string(),
        // Separate left and right WHERE conjuncts.
        "SELECT t.id, COUNT(*), SUM(q.f), SUM(q.l) FROM trades2 t WINDOW JOIN quotes2 q ON (t.sym = q.sym) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ \
         WHERE q.s >= 0 AND t.id > 3 AND q.txt IS NOT NULL ORDER BY t.id"
            .to_string(),
        // HAVING over the window aggregates.
        "SELECT t.id, COUNT(*), MAX(q.l) FROM trades2 t WINDOW JOIN quotes2 q ON (t.sym = q.sym) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ \
         HAVING COUNT(*) >= 2 AND MAX(q.l) IS NOT NULL ORDER BY t.id"
            .to_string(),
        // ORDER BY an aggregate, with LIMIT/OFFSET.
        "SELECT t.id, COUNT(*), SUM(q.f) FROM trades2 t WINDOW JOIN quotes2 q ON (t.sym = q.sym) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ \
         ORDER BY SUM(q.f) DESC, t.id LIMIT 17 OFFSET 5"
            .to_string(),
        "SELECT t.id, COUNT(*), SUM(q.l) FROM trades2 t WINDOW JOIN quotes2 q ON (t.sym = q.sym) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ1 ORDER BY t.id DESC LIMIT 23 OFFSET 7"
            .to_string(),
        // LIMIT/OFFSET without ORDER BY (typed finish must keep the
        // same row order as the generic Entry path on this layout).
        "SELECT t.id, COUNT(*), SUM(q.f) FROM trades2 t WINDOW JOIN quotes2 q ON (t.sym = q.sym) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ LIMIT 19 OFFSET 3"
            .to_string(),
        // DISTINCT over per-left rows.
        "SELECT DISTINCT t.sym, COUNT(*) FROM trades2 t WINDOW JOIN quotes2 q ON (t.sym = q.sym) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.sym"
            .to_string(),
        // No aggregates at all: bare left columns + literals.
        "SELECT t.id, t.sym, t.lts, 42, 'wj' FROM trades2 t WINDOW JOIN quotes2 q ON (t.sym = q.sym) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id"
            .to_string(),
        // Expression and cast arguments (direct declines; generic only).
        "SELECT t.id, SUM(q.f * q.l), SUM(CAST(q.r AS DOUBLE)), SUM(q.s + q.i), AVG(q.f + 1.0) \
         FROM trades2 t WINDOW JOIN quotes2 q ON (t.sym = q.sym) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id"
            .to_string(),
        // Fallback aggregates (per-window rescan in the generic path).
        "SELECT t.id, MEDIAN(q.f), STDDEV_POP(q.f), MEDIAN(q.l), \
         COUNT(DISTINCT q.i), ARRAY_AGG(q.s), STRING_AGG(q.txt, ';') \
         FROM trades2 t WINDOW JOIN quotes2 q ON (t.sym = q.sym) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id"
            .to_string(),
    ];
    for sql in &queries {
        ab_compare(label, engine, sql, failures);
    }

    // Errors must match in kind: inverted bounds are rejected before
    // either executor runs; a mixed WHERE conjunct is rejected by the
    // generic executor after the direct path has declined on the
    // inverted/mixed shape.
    ab_expect_both_err(
        &format!("{label} [inverted-range]"),
        engine,
        "SELECT t.id, COUNT(*) FROM trades2 t WINDOW JOIN quotes2 q ON (t.sym = q.sym) \
         RANGE BETWEEN 1m FOLLOWING AND 1m PRECEDING ORDER BY t.id",
        failures,
    );
    ab_compare(
        &format!("{label} [mixed-where]"),
        engine,
        "SELECT t.id, COUNT(*) FROM trades2 t WINDOW JOIN quotes2 q ON (t.sym = q.sym) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ WHERE t.sym = q.sym ORDER BY t.id",
        failures,
    );
}

#[test]
fn window_join_type_matrix_direct_vs_generic() {
    let (trades_sql, quotes) = gen_matrix();
    let mut failures: Vec<String> = Vec::new();
    for (label, disk, cluster, by_sym_ts) in [
        ("mem", false, false, false),
        ("mem-cluster-sealed", false, true, true),
        ("disk", true, false, false),
        ("disk-cluster-sealed", true, true, true),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = if disk {
            Engine::open(dir.path()).expect("open disk engine")
        } else {
            Engine::in_memory()
        };
        create2(&engine, cluster);
        insert_t2(&engine, &trades_sql);
        insert_q2(&engine, &quotes, by_sym_ts);
        if cluster {
            seal_all(&engine, "trades2");
            seal_all(&engine, "quotes2");
        }
        run_matrix_battery(label, &engine, &mut failures);
    }
    assert!(
        failures.is_empty(),
        "{} type-matrix direct/generic mismatches:\n{}",
        failures.len(),
        failures.join("\n\n")
    );
}

// ---------------------------------------------------------------------------
// Handcrafted extremes: sliding float cancellation (1e308, 1.0,
// -1e308), f32-max REAL sums, i64::MAX integer sums, -0.0 min/max
// ordering, NaN-as-NULL, duplicate timestamps, a max-range left row
// (2262, the largest representable timestamp; saturating bound
// arithmetic), LONG left times at i64::MAX / i64::MIN+1 / NULL,
// NUMERIC(38,0) big sums (Decimal is arbitrary-precision: 2*9e37
// fits), and exact SUM(LONG) past i64 (two i64::MAX rows). A/B
// equality is the
// oracle for the float cases (both paths slide in segment order).
// ---------------------------------------------------------------------------

#[test]
fn window_join_extremes_direct_vs_generic() {
    let mut failures: Vec<String> = Vec::new();
    for disk in [false, true] {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = if disk {
            Engine::open(dir.path()).expect("open disk engine")
        } else {
            Engine::in_memory()
        };
        let label = if disk {
            "extremes-disk"
        } else {
            "extremes-mem"
        };
        ok(
            &engine,
            "CREATE TABLE t_e (id LONG, ts TIMESTAMP, sym SYMBOL, lts LONG)",
        );
        ok(
            &engine,
            "CREATE TABLE q_e (id LONG, ts TIMESTAMP, sym SYMBOL, src SYMBOL, f DOUBLE, r REAL, l LONG)",
        );
        ok(
            &engine,
            "INSERT INTO q_e VALUES \
             (1, '2026-12-11 00:00:00', 'A', 'X', 1e308, 3.4028235e38, 9223372036854775807), \
             (2, '2026-12-11 00:03:20', 'A', 'X', 1.0, 1.5, 1), \
             (3, '2026-12-11 00:06:40', 'A', 'X', -1e308, -3.4028235e38, -1), \
             (4, '2026-12-11 00:10:00', 'A', NULL, -0.0, -0.0, NULL), \
             (5, '2026-12-11 00:13:20', 'A', 'X', 0.0, 0.0, 9223372036854775807), \
             (6, '2026-12-11 00:16:40', 'A', 'X', 'NaN'::DOUBLE, 'NaN'::REAL, 7), \
             (7, '2026-12-11 00:20:00', 'A', 'X', 2.5, 2.5, 8), \
             (8, '2026-12-11 00:20:00', 'A', 'X', -2.5, -2.5, 9), \
             (9, '2026-12-11 00:23:20', NULL, 'X', 100.0, 100.0, 100), \
             (10, '2026-12-11 00:26:40', 'B', 'X', 5.0, 5.0, 5)",
        );
        ok(
            &engine,
            "INSERT INTO t_e VALUES \
             (1, '2026-12-11 00:05:00', 'A', NULL), \
             (2, '2026-12-11 00:10:00', 'A', 9223372036854775807), \
             (3, '2026-12-11 00:21:40', 'A', 0), \
             (4, '2262-04-11 23:47:16', 'A', 1796947200000000000), \
             (5, '2026-12-11 00:10:00', NULL, 1796947200000000000), \
             (6, '2026-12-11 00:10:00', 'ZZZ', 1796947200000000000), \
             (7, '2026-12-11 00:16:40', 'A', -9223372036854775807)",
        );
        let cols =
            "COUNT(*), COUNT(q.f), SUM(q.f), AVG(q.f), MIN(q.f), MAX(q.f), FIRST(q.f), LAST(q.f), \
                    SUM(q.r), AVG(q.r), MIN(q.r), MAX(q.r), \
                    SUM(q.l), AVG(q.l), MIN(q.l), MAX(q.l), FIRST(q.l), LAST(q.l)";
        for range in [
            "5m PRECEDING AND 5m FOLLOWING WJ",
            "5m PRECEDING AND 5m FOLLOWING WJ1",
            "CURRENT ROW AND CURRENT ROW WJ1",
            "250s PRECEDING AND CURRENT ROW WJ1",
            "CURRENT ROW AND 250s FOLLOWING WJ",
            "100000d PRECEDING AND 100000d FOLLOWING WJ",
        ] {
            let sql = format!(
                "SELECT t.id, {cols} FROM t_e t WINDOW JOIN q_e q ON (t.sym = q.sym) \
                 RANGE BETWEEN {range} ORDER BY t.id"
            );
            ab_compare(&format!("{label} [{range}]"), &engine, &sql, &mut failures);
        }
        // LONG left times at the extremes (saturating bound math).
        let sql = "SELECT t.id, COUNT(*), SUM(q.l), SUM(q.f), MIN(q.f), MAX(q.f) FROM t_e t \
                   WINDOW JOIN q_e q ON (t.sym = q.sym) TIME (t.lts, q.ts) \
                   RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id";
        ab_compare(&format!("{label} [long-time]"), &engine, sql, &mut failures);

        // NUMERIC(38,0): two 9e37 rows in one window sum to 1.8e38.
        // Decimal coefficients are arbitrary-precision, so this is
        // representable — both paths must return it identically. A
        // CURRENT ROW window sees one row at a time.
        ok(
            &engine,
            "CREATE TABLE t_n (id LONG, ts TIMESTAMP, sym SYMBOL)",
        );
        ok(
            &engine,
            "CREATE TABLE q_n (id LONG, ts TIMESTAMP, sym SYMBOL, src SYMBOL, v NUMERIC(38,0))",
        );
        let big = format!("9{}", "0".repeat(37));
        ok(
            &engine,
            &format!(
                "INSERT INTO q_n VALUES \
                 (1, '2026-12-11 00:00:00', 'A', 'X', {big}), \
                 (2, '2026-12-11 00:00:10', 'A', 'X', {big}), \
                 (3, '2026-12-11 01:00:00', 'A', 'X', {big})"
            ),
        );
        ok(
            &engine,
            "INSERT INTO t_n VALUES \
             (1, '2026-12-11 00:00:00', 'A'), \
             (2, '2026-12-11 01:00:00', 'A')",
        );
        ab_compare(
            &format!("{label} [numeric38-bigsum]"),
            &engine,
            "SELECT t.id, SUM(q.v) FROM t_n t WINDOW JOIN q_n q ON (t.sym = q.sym) \
             RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id",
            &mut failures,
        );
        // Exactness past i64: SUM(LONG) finalizes to NUMERIC (PG
        // sum(bigint) -> numeric) with i128 accumulation, so a
        // window holding two i64::MAX rows (trade 2: the prevailing
        // row 1 plus row 5, plus 1 and -1 inside) must return the
        // exact value on both paths, never wrap negative. (A
        // Long-typed sum overflow would need >4e9 INTEGER rows —
        // infeasible; the i128 kernels checked_add in the direct
        // path guard the same invariant.)
        ab_compare(
            &format!("{label} [cast-long-exact]"),
            &engine,
            "SELECT t.id, SUM(CAST(q.l AS LONG)), SUM(q.l) FROM t_e t WINDOW JOIN q_e q ON (t.sym = q.sym) \
             RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id",
            &mut failures,
        );
        ab_compare(
            &format!("{label} [numeric38-single]"),
            &engine,
            "SELECT t.id, SUM(q.v), AVG(q.v), MIN(q.v), MAX(q.v) FROM t_n t \
             WINDOW JOIN q_n q ON (t.sym = q.sym) \
             RANGE BETWEEN CURRENT ROW AND CURRENT ROW WJ1 ORDER BY t.id",
            &mut failures,
        );
    }
    assert!(
        failures.is_empty(),
        "{} extremes direct/generic mismatches:\n{}",
        failures.len(),
        failures.join("\n\n")
    );
}

/// Financial aggregates in a WINDOW JOIN take their second operand
/// from `extra_args`. The generic materialised path once fed only
/// the primary argument to the aggregate state machine, so `wavg`/
/// `vwap`/`weighted_sum` skipped every row and `percentile_*` lost
/// its fraction — every such column came back NULL. This test pins
/// hand-computed values (not just A/B equality, which cannot catch a
/// bug shared through the same fallback code path).
#[test]
fn window_join_financial_aggregates_use_extra_args() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE ft (id LONG, ts TIMESTAMP, sym SYMBOL)",
    );
    ok(
        &engine,
        "CREATE TABLE fq (id LONG, ts TIMESTAMP, sym SYMBOL, src SYMBOL, px DOUBLE, qty LONG)",
    );
    ok(
        &engine,
        "INSERT INTO fq VALUES \
         (1, '2026-12-11 09:00:00', 'A', 'X', 10.0, 2), \
         (2, '2026-12-11 09:01:00', 'A', 'X', 20.0, 3), \
         (3, '2026-12-11 10:00:00', 'A', 'X', 99.0, 5)",
    );
    ok(
        &engine,
        "INSERT INTO ft VALUES \
         (1, '2026-12-11 09:00:30', 'A'), \
         (2, '2026-12-11 12:00:00', 'A'), \
         (3, '2026-12-11 08:00:00', 'B')",
    );
    let sql = "SELECT t.id, COUNT(*), wavg(q.qty, q.px), vwap(q.px, q.qty), \
               weighted_sum(q.qty, q.px), \
               percentile_cont(0.5) WITHIN GROUP (ORDER BY q.px), \
               percentile_disc(0.5) WITHIN GROUP (ORDER BY q.px), \
               median(q.px), stddev_pop(q.px), var_pop(q.px) \
               FROM ft t WINDOW JOIN fq q ON (t.sym = q.sym) \
               RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id";
    let cell = |s: &str| Some(s.to_string());
    let expected: Vec<Vec<Option<String>>> = vec![
        // Window = rows 1-2: weighted avg (2*10+3*20)/5 = 16,
        // weighted sum 80, cont median 15, disc(0.5) = 10.
        vec![
            cell("1"),
            cell("2"),
            cell("16"),
            cell("16"),
            cell("80"),
            cell("15"),
            cell("10"),
            cell("15"),
            cell("5"),
            cell("25"),
        ],
        // WJ prevailing row only (row 3: px 99, qty 5).
        vec![
            cell("2"),
            cell("1"),
            cell("99"),
            cell("99"),
            cell("495"),
            cell("99"),
            cell("99"),
            cell("99"),
            cell("0"),
            cell("0"),
        ],
        // Empty window: counts 0, everything else NULL.
        vec![
            cell("3"),
            cell("0"),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
        ],
    ];
    assert_eq!(texts(&engine, sql), expected, "financial WJ values");
    // The forced-generic run must agree too.
    assert_eq!(texts(&engine, &force_generic(sql)), expected);
}

/// Staged mutations over direct-eligible (time-sorted) data: late
/// rows appended out of order, DELETE (disk tombstones / mem
/// physical filter), ALTER ADD COLUMN, and ALTER COLUMN retype.
/// The naive reference guards the stages whose semantics it models
/// (px/qty unchanged); after the retype only A/B equality is
/// meaningful, since SUM(qty) changes type with the column.
#[test]
fn window_join_staged_mutations() {
    let mut failures: Vec<String> = Vec::new();
    for disk in [false, true] {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = if disk {
            Engine::open(dir.path()).expect("open disk engine")
        } else {
            Engine::in_memory()
        };
        let label = if disk { "staged-disk" } else { "staged-mem" };
        let sorted = |mut v: Vec<Row>| -> Vec<Row> {
            v.sort_by_key(|r| r.ts.unwrap_or(i64::MIN));
            v
        };
        let mut trades = sorted(gen(301, true, 70));
        let mut quotes = sorted(gen(302, false, 55));
        create(&engine, "trades", false);
        create(&engine, "quotes", false);
        insert(&engine, "trades", &trades);
        insert(&engine, "quotes", &quotes);
        run_plain_battery(
            &format!("{label}-baseline"),
            &engine,
            &trades,
            &quotes,
            &mut failures,
        );

        // Late rows: appended at the end of storage with timestamps
        // in the middle of the existing range. Partitions stop
        // being whole-sorted, so the direct path must decline (or
        // stay correct) — the naive reference (storage = vector
        // order) still models the semantics exactly.
        let late_trades = vec![
            Row {
                id: 10001,
                ts: Some(BASE + 3600 * NS_PER_SEC),
                sym: Some("A".into()),
                src: None,
                px: Some(5.0),
                qty: Some(3),
            },
            Row {
                id: 10002,
                ts: Some(BASE + 7200 * NS_PER_SEC),
                sym: Some("B".into()),
                src: Some("X".into()),
                px: None,
                qty: None,
            },
        ];
        let late_quotes = vec![
            Row {
                id: 20001,
                ts: Some(BASE + 1800 * NS_PER_SEC),
                sym: Some("A".into()),
                src: None,
                px: Some(7.5),
                qty: Some(4),
            },
            Row {
                id: 20002,
                ts: Some(BASE + 9000 * NS_PER_SEC),
                sym: Some("C".into()),
                src: None,
                px: Some(9.5),
                qty: Some(2),
            },
            Row {
                id: 20003,
                ts: Some(BASE + 1800 * NS_PER_SEC),
                sym: Some("A".into()),
                src: None,
                px: Some(8.5),
                qty: Some(6),
            },
        ];
        insert(&engine, "trades", &late_trades);
        trades.extend(late_trades);
        insert(&engine, "quotes", &late_quotes);
        quotes.extend(late_quotes);
        run_plain_battery(
            &format!("{label}-late"),
            &engine,
            &trades,
            &quotes,
            &mut failures,
        );

        // DELETE stage (disk tombstones must decline the direct
        // path; mem filters physically).
        delete_qty_ge(&engine, "trades", &mut trades);
        delete_qty_ge(&engine, "quotes", &mut quotes);
        run_plain_battery(
            &format!("{label}-delete"),
            &engine,
            &trades,
            &quotes,
            &mut failures,
        );

        // ADD COLUMN stage: the new column is in no plain-battery
        // query, plus one direct A/B query over it (old disk
        // partitions lack the column entirely).
        ok(&engine, "ALTER TABLE trades ADD COLUMN note LONG DEFAULT 9");
        ok(&engine, "ALTER TABLE quotes ADD COLUMN note LONG DEFAULT 9");
        run_plain_battery(
            &format!("{label}-addcol"),
            &engine,
            &trades,
            &quotes,
            &mut failures,
        );
        ab_compare(
            &format!("{label}-addcol-note"),
            &engine,
            "SELECT t.id, COUNT(*), SUM(q.note), AVG(q.note), MIN(q.note), MAX(q.note), FIRST(q.note), LAST(q.note) \
             FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
             RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id",
            &mut failures,
        );

        // Retype stage: qty LONG -> DOUBLE (x10). SUM(qty) changes
        // result type, so only A/B equality is checked from here.
        ok(
            &engine,
            "ALTER TABLE quotes ALTER COLUMN qty SET DATA TYPE DOUBLE USING qty * 10",
        );
        ab_compare(
            &format!("{label}-retype"),
            &engine,
            &format!(
                "SELECT t.id, {PLAIN_AGG_COLS} FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
                 RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id"
            ),
            &mut failures,
        );
        ab_compare(
            &format!("{label}-retype-expr"),
            &engine,
            "SELECT t.id, SUM(q.px * q.qty) / SUM(q.qty) FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
             RANGE BETWEEN CURRENT ROW AND 1h FOLLOWING WJ1 ORDER BY t.id",
            &mut failures,
        );
    }
    assert!(
        failures.is_empty(),
        "{} staged-mutation mismatches:\n{}",
        failures.len(),
        failures.join("\n\n")
    );
}

/// Many distinct symbols: the direct path's symbol-id counting
/// scatter is sized by the dictionary; at 2,000 symbols it must
/// stay eligible and agree with the generic hash-grouped path
/// (including left-only symbols, NULL keys, and rayon 1/4 pools).
#[test]
fn window_join_many_symbols_direct_vs_generic() {
    let engine = Engine::in_memory();
    create(&engine, "trades", false);
    create(&engine, "quotes", false);
    // 40k quotes over 2,000 symbols, inserted in ts order so the
    // memory partitions are time-sorted (direct-eligible).
    let mut tuples: Vec<String> = Vec::with_capacity(500);
    for i in 0..40_000i64 {
        let ts = BASE + i * 1000 * NS_PER_SEC / 20; // 50ms apart, ~33 min span
        tuples.push(format!(
            "({}, '{}', 'S{:04}', 'X', {}, {})",
            i + 1,
            fmt_ts(ts),
            i % 2000,
            (i % 97) as f64 * 0.5,
            i % 9 + 1
        ));
        if tuples.len() == 500 {
            ok(
                &engine,
                &format!("INSERT INTO quotes VALUES {}", tuples.join(", ")),
            );
            tuples.clear();
        }
    }
    if !tuples.is_empty() {
        ok(
            &engine,
            &format!("INSERT INTO quotes VALUES {}", tuples.join(", ")),
        );
    }
    let mut trades: Vec<String> = Vec::new();
    for s in 0..2000i64 {
        let ts = BASE + (s * 20 + 10) * NS_PER_SEC;
        trades.push(format!(
            "({}, '{}', 'S{:04}', 'X', 1.0, 1)",
            s + 1,
            fmt_ts(ts),
            s
        ));
    }
    for k in 0..5i64 {
        trades.push(format!(
            "({}, '{}', NULL, 'X', 1.0, 1)",
            2001 + k,
            fmt_ts(BASE + k * NS_PER_SEC)
        ));
        trades.push(format!(
            "({}, '{}', 'ONLYLEFT', 'X', 1.0, 1)",
            2101 + k,
            fmt_ts(BASE + k * NS_PER_SEC)
        ));
    }
    for chunk in trades.chunks(500) {
        ok(
            &engine,
            &format!("INSERT INTO trades VALUES {}", chunk.join(", ")),
        );
    }

    let sql = format!(
        "SELECT t.id, {PLAIN_AGG_COLS} FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id"
    );
    let mut failures: Vec<String> = Vec::new();
    ab_compare("many-symbols", &engine, &sql, &mut failures);
    let (base_rows, base_text) = match run_outcome(&engine, &sql) {
        Ok(v) => v,
        Err(e) => panic!("many-symbols query failed: {e}"),
    };
    for threads in [1usize, 4] {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .build()
            .expect("rayon pool");
        match pool.install(|| run_outcome(&engine, &sql)) {
            Ok((r, t)) => {
                assert_eq!(
                    r, base_rows,
                    "many-symbols rows differ at {threads} threads"
                );
                assert_eq!(
                    t, base_text,
                    "many-symbols text differs at {threads} threads"
                );
            }
            Err(e) => panic!("many-symbols query failed at {threads} threads: {e}"),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}

/// One hot key with a 200k-row window: exercises the direct MIN/MAX
/// and FIRST/LAST deque compaction paths (head drain past 65,536
/// entries) against both the generic path and a from-scratch oracle
/// computed from the generated series. Decreasing qty makes MIN
/// churn the deque back on every add while MAX/FIRST/LAST queues
/// grow to window size.
#[test]
fn window_join_big_window_deque_stress() {
    let engine = Engine::in_memory();
    create(&engine, "trades", false);
    create(&engine, "quotes", false);
    let n: i64 = 300_000;
    let mut tuples: Vec<String> = Vec::with_capacity(1000);
    for i in 0..n {
        tuples.push(format!(
            "({}, '{}', 'A', 'X', {}, {})",
            i + 1,
            fmt_ts(BASE + i * 1_000_000), // 1ms apart
            i % 13,
            n - i // decreasing: 300000 .. 1
        ));
        if tuples.len() == 1000 {
            ok(
                &engine,
                &format!("INSERT INTO quotes VALUES {}", tuples.join(", ")),
            );
            tuples.clear();
        }
    }
    if !tuples.is_empty() {
        ok(
            &engine,
            &format!("INSERT INTO quotes VALUES {}", tuples.join(", ")),
        );
    }
    ok(
        &engine,
        "INSERT INTO trades VALUES \
         (1, '2026-12-11 00:01:40', 'A', 'X', 0.0, 1), \
         (2, '2026-12-11 00:02:30', 'A', 'X', 0.0, 1), \
         (3, '2026-12-11 00:03:20', 'A', 'X', 0.0, 1), \
         (4, '2026-12-11 00:04:10', 'A', 'X', 0.0, 1)",
    );
    let sql = "SELECT t.id, COUNT(*), SUM(q.qty), AVG(q.qty), MIN(q.qty), MAX(q.qty), \
               FIRST(q.qty), LAST(q.qty), SUM(q.px) \
               FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
               RANGE BETWEEN 100s PRECEDING AND 100s FOLLOWING WJ ORDER BY t.id";
    let mut failures: Vec<String> = Vec::new();
    ab_compare("big-window", &engine, sql, &mut failures);

    // From-scratch oracle for trade 2 (t = 150_000ms): the ±100s
    // window covers quote indexes 50_000..=250_000 inclusive, plus
    // the WJ prevailing row at 49_999 (one extra, at the segment
    // front: it is both FIRST and MAX for the decreasing series).
    let (rows, text_rows) = match run_outcome(&engine, sql) {
        Ok(v) => v,
        Err(e) => panic!("big-window query failed: {e}"),
    };
    let lo: i64 = 50_000;
    let hi: i64 = 250_000;
    let seg_lo: i64 = lo - 1; // prevailing row
    let sum_qty: i128 = (seg_lo..=hi).map(|i| i128::from(n - i)).sum();
    let sum_px: f64 = (seg_lo..=hi).map(|i| (i % 13) as f64).sum();
    let row = &rows[1];
    assert_eq!(row[0], Value::Long(2));
    assert_eq!(row[1], Value::Long(hi - seg_lo + 1), "count");
    assert_eq!(
        text_rows[1][2].as_deref(),
        Some(sum_qty.to_string().as_str()),
        "sum qty"
    );
    assert_eq!(row[4], Value::Long(n - hi), "min qty");
    assert_eq!(row[5], Value::Long(n - seg_lo), "max qty");
    assert_eq!(row[6], Value::Long(n - seg_lo), "first qty");
    assert_eq!(row[7], Value::Long(n - hi), "last qty");
    assert_eq!(
        text_rows[1][8].as_deref(),
        Some(format!("{sum_px}").as_str()),
        "sum px"
    );

    // Rayon thread count must not change results.
    for threads in [1usize, 4] {
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .build()
            .expect("rayon pool");
        match pool.install(|| run_outcome(&engine, sql)) {
            Ok((r, t)) => {
                assert_eq!(r, rows, "big-window rows differ at {threads} threads");
                assert_eq!(t, text_rows, "big-window text differs at {threads} threads");
            }
            Err(e) => panic!("big-window query failed at {threads} threads: {e}"),
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n\n"));
}

/// Prepared statements (parameters in WHERE / HAVING / LIMIT) and
/// cancellation must behave identically on the direct and generic
/// paths. The pre-cancelled case is the sharp edge: with no keyed
/// left rows the direct counting/sweep loops might never observe
/// the token, so cancellation is also checked at direct-path entry
/// (and, in fact, at execute_query entry and again after the SELECT
/// returns — this test pins the contract end to end).
#[test]
fn window_join_prepared_and_cancellation() {
    let sorted = |mut v: Vec<Row>| -> Vec<Row> {
        v.sort_by_key(|r| r.ts.unwrap_or(i64::MIN));
        v
    };
    let engine = Engine::in_memory();
    create(&engine, "trades", false);
    create(&engine, "quotes", false);
    insert(&engine, "trades", &sorted(gen(401, true, 30)));
    insert(&engine, "quotes", &sorted(gen(402, false, 30)));

    let with_params = |engine: &Engine, sql: &str, params: &[Value]| -> Vec<Vec<Option<String>>> {
        match engine.execute_params(sql, params) {
            Ok(QueryResult::Rows(rs)) => rs.to_text_rows(),
            other => panic!("prepared query failed for {sql}: {other:?}"),
        }
    };

    // $1 in a left-side WHERE predicate.
    let sql_p =
        "SELECT t.id, COUNT(*), SUM(q.px) FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
                 RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ WHERE t.qty >= $1 ORDER BY t.id";
    let prep = engine.prepare(sql_p).expect("prepare WJ with $1");
    assert_eq!(prep.param_count, 1);
    let via_params = with_params(&engine, sql_p, &[Value::Long(4)]);
    let via_literal = texts(
        &engine,
        "SELECT t.id, COUNT(*), SUM(q.px) FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ WHERE t.qty >= 4 ORDER BY t.id",
    );
    assert_eq!(via_params, via_literal, "prepared WHERE param vs literal");
    let via_generic = with_params(&engine, &force_generic(sql_p), &[Value::Long(4)]);
    assert_eq!(via_params, via_generic, "prepared direct vs generic");

    // $1 in HAVING.
    let sql_h = "SELECT t.id, COUNT(*) FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
                 RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ HAVING COUNT(*) >= $1 ORDER BY t.id";
    let via_params = with_params(&engine, sql_h, &[Value::Long(3)]);
    let via_literal = texts(
        &engine,
        "SELECT t.id, COUNT(*) FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ HAVING COUNT(*) >= 3 ORDER BY t.id",
    );
    assert_eq!(via_params, via_literal, "prepared HAVING param vs literal");

    // $1 in LIMIT.
    let sql_l = "SELECT t.id, COUNT(*) FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
                 RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id LIMIT $1";
    let via_params = with_params(&engine, sql_l, &[Value::Long(7)]);
    let via_literal = texts(
        &engine,
        "SELECT t.id, COUNT(*) FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id LIMIT 7",
    );
    assert_eq!(via_params, via_literal, "prepared LIMIT param vs literal");

    // Pre-cancelled token: direct-eligible query on sorted data.
    let direct_sql =
        "SELECT t.id, COUNT(*), SUM(q.px) FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
                      RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id";
    let token = Arc::new(CancelToken::new());
    token.cancel();
    let res = engine.execute_with_cancel(direct_sql, token);
    assert!(
        matches!(res, Err(Error::Cancelled("user request"))),
        "pre-cancelled direct WJ must be Cancelled, got {res:?}"
    );

    // All-NULL left keys: no left row is keyed, so no sweep runs;
    // cancellation must still win over returning rows.
    let null_engine = Engine::in_memory();
    create(&null_engine, "trades", false);
    create(&null_engine, "quotes", false);
    let null_trades: Vec<Row> = (0..3)
        .map(|k| Row {
            id: k + 1,
            ts: Some(BASE + k * 60 * NS_PER_SEC),
            sym: None,
            src: None,
            px: Some(1.0),
            qty: Some(1),
        })
        .collect();
    insert(&null_engine, "trades", &null_trades);
    insert(&null_engine, "quotes", &sorted(gen(403, false, 5)));
    let token = Arc::new(CancelToken::new());
    token.cancel();
    let res = null_engine.execute_with_cancel(direct_sql, token);
    assert!(
        matches!(res, Err(Error::Cancelled("user request"))),
        "pre-cancelled all-null-keys WJ must be Cancelled, got {res:?}"
    );
    // And uncancelled, the same query returns empty-set aggregates.
    let rows = rows(
        &null_engine,
        "SELECT t.id, COUNT(*), SUM(q.px) FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
         RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING WJ ORDER BY t.id",
    );
    assert_eq!(
        rows,
        vec![
            vec![Value::Long(1), Value::Long(0), Value::Null],
            vec![Value::Long(2), Value::Long(0), Value::Null],
            vec![Value::Long(3), Value::Long(0), Value::Null],
        ]
    );
}

// ---------------------------------------------------------------------------
// Transpose + partition-skip coverage for the direct executor.
//
// The grouped-partition transpose (per-key contiguous owned
// buffers) only engages when a partition holds >= 1024 right rows
// and >= 4 distinct left keys are present — shapes the batteries
// above (3 symbols, ~45-60 rows/day) never reach. The partition
// skip only engages when every left row's windows miss whole
// right partitions. Both are pinned against the naive reference
// (and, for the skip, direct-vs-generic A/B) below.
// ---------------------------------------------------------------------------

fn gen_wide(seed: u64, per_day: usize, names: &[&str]) -> Vec<Row> {
    let mut rng = XorShift64::new(seed);
    let mut out = Vec::new();
    for &day in DAY_OFFSETS {
        let day_start = BASE + day * NS_PER_DAY;
        for _ in 0..per_day {
            let ts = if rng.chance(0.50) {
                Some(day_start + (rng.below(12 * 60) as i64) * MIN_NS)
            } else if rng.chance(0.60) {
                Some(day_start + (rng.below(12 * 3600) as i64) * NS_PER_SEC)
            } else {
                Some(
                    day_start
                        + rng.below(12 * 3600) as i64 * NS_PER_SEC
                        + rng.below(1_000_000) as i64 * 1_000,
                )
            };
            let sym = if rng.chance(0.08) {
                None
            } else {
                Some(names[rng.below(names.len() as u64) as usize].to_string())
            };
            let src = if rng.chance(0.10) {
                None
            } else if rng.chance(0.5) {
                Some("X".to_string())
            } else {
                Some("Y".to_string())
            };
            let px = if rng.chance(0.15) {
                None
            } else {
                Some((180 + rng.below(80) as i64) as f64 / 2.0)
            };
            let qty = if rng.chance(0.10) {
                None
            } else {
                Some((rng.below(9) + 1) as i64)
            };
            out.push(Row {
                id: out.len() as i64 + 1,
                ts,
                sym,
                src,
                px,
                qty,
            });
        }
    }
    out
}

fn sorted_rows(mut v: Vec<Row>) -> Vec<Row> {
    // Stable sort: storage order = timestamp order, ties keep
    // generation order (the reference's tie-break) — this makes
    // the partitions time-sorted so the direct path is eligible.
    v.sort_by_key(|r| r.ts.unwrap_or(i64::MIN));
    v
}

#[test]
fn window_join_transpose_matches_naive_reference() {
    let mut failures: Vec<String> = Vec::new();
    // >= 4 distinct left keys (A-E) and >= 1024 quote rows per
    // partition-day, so the transposed contiguous-segment route
    // serves these queries on both layouts.
    let mut trades = sorted_rows(gen_wide(707, 400, &["A", "B", "C", "D", "E"]));
    let mut quotes = sorted_rows(gen_wide(808, 1300, &["A", "B", "C", "D", "E", "F"]));
    // Deterministic tie/NULL edge rows: three quotes at one
    // timestamp for one symbol (middle px NULL, last qty NULL)
    // and a trade at exactly that timestamp.
    let edge_ts = BASE + NS_PER_DAY + 3600 * NS_PER_SEC;
    let next_id = |rows: &[Row]| rows.iter().map(|r| r.id).max().unwrap_or(0) + 1;
    for (px, qty) in [(Some(50.0), Some(2)), (None, Some(3)), (Some(100.0), None)] {
        let id = next_id(&quotes);
        quotes.push(Row {
            id,
            ts: Some(edge_ts),
            sym: Some("A".to_string()),
            src: Some("X".to_string()),
            px,
            qty,
        });
    }
    let tid = next_id(&trades);
    trades.push(Row {
        id: tid,
        ts: Some(edge_ts),
        sym: Some("A".to_string()),
        src: None,
        px: None,
        qty: None,
    });
    let trades = sorted_rows(trades);
    let quotes = sorted_rows(quotes);

    let mem = Engine::in_memory();
    create(&mem, "trades", false);
    create(&mem, "quotes", false);
    insert(&mem, "trades", &trades);
    insert(&mem, "quotes", &quotes);
    run_plain_battery("transpose-mem", &mem, &trades, &quotes, &mut failures);

    let dir = tempfile::tempdir().expect("tempdir");
    let disk = Engine::open(dir.path()).expect("open disk");
    create(&disk, "trades", false);
    create(&disk, "quotes", false);
    insert(&disk, "trades", &trades);
    insert(&disk, "quotes", &quotes);
    run_plain_battery("transpose-disk", &disk, &trades, &quotes, &mut failures);

    assert!(
        failures.is_empty(),
        "{} transpose-path reference mismatches:\n{}",
        failures.len(),
        failures.join("\n\n")
    );
}

#[test]
fn window_join_partition_skip_matches_reference() {
    let mut failures: Vec<String> = Vec::new();
    let trades_all = sorted_rows(gen(909, true, 60));
    let quotes = sorted_rows(gen(111, false, 60));
    // Trades only on the second day (offset 1): day-0 right
    // partitions lie before every window (skippable for WJ1, and
    // the prevailing-candidate source for WJ) and day-2/day-4
    // partitions lie after every window.
    let day_lo = BASE + NS_PER_DAY;
    let day_hi = BASE + 2 * NS_PER_DAY;
    let trades: Vec<Row> = trades_all
        .iter()
        .filter(|t| t.ts.is_some_and(|ts| ts >= day_lo && ts < day_hi))
        .cloned()
        .collect();
    assert!(!trades.is_empty(), "subset must keep day-1 trades");

    {
        let engine = Engine::in_memory();
        create(&engine, "trades", false);
        create(&engine, "quotes", false);
        insert(&engine, "trades", &trades);
        insert(&engine, "quotes", &quotes);
        run_plain_battery("skip-mem", &engine, &trades, &quotes, &mut failures);
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let disk = Engine::open(dir.path()).expect("open disk");
    create(&disk, "trades", false);
    create(&disk, "quotes", false);
    insert(&disk, "trades", &trades);
    insert(&disk, "quotes", &quotes);
    run_plain_battery("skip-disk", &disk, &trades, &quotes, &mut failures);

    // Direct (skipping) vs generic (full right side) must agree
    // bit-for-bit on both boundary semantics.
    for (name, mode) in [("skip-ab-wj", "WJ"), ("skip-ab-wj1", "WJ1")] {
        let sql = format!(
            "SELECT t.id, {PLAIN_AGG_COLS} FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
             RANGE BETWEEN 5m PRECEDING AND 5m FOLLOWING {mode} ORDER BY t.id"
        );
        ab_compare(name, &disk, &sql, &mut failures);
    }

    assert!(
        failures.is_empty(),
        "{} partition-skip mismatches:\n{}",
        failures.len(),
        failures.join("\n\n")
    );
}

/// Issue #365: WINDOW JOIN `first()`/`last()` with a `FILTER` clause
/// must honour the filter on every kernel (the direct typed queues
/// and the materialised sliding queue), exactly like the plain /
/// GROUP BY / SAMPLE BY paths since #293. Rows rejected by FILTER
/// never compete — including the WJ prevailing row — while a genuine
/// NULL value whose row passes the filter still wins (#293).
#[test]
fn window_join_first_last_filter_honoured() {
    let engine = Engine::in_memory();
    create(&engine, "trades", false);
    create(&engine, "quotes", false);
    ok(
        &engine,
        "INSERT INTO quotes VALUES \
         (1, '2026-12-11 10:00:00', 'A', 'X', 100.0, 1), \
         (2, '2026-12-11 10:01:00', 'A', 'X', 101.0, 5), \
         (3, '2026-12-11 10:02:00', 'A', 'X', NULL, 5), \
         (4, '2026-12-11 10:03:00', 'A', 'X', 103.0, 1), \
         (5, '2026-12-11 10:04:00', 'A', 'X', 104.0, 5), \
         (6, '2026-12-11 10:05:00', 'B', 'X', 999.0, 9)",
    );
    ok(
        &engine,
        "INSERT INTO trades VALUES \
         (1, '2026-12-11 10:02:00', 'A', 'X', 0.0, 1), \
         (2, '2026-12-11 10:20:00', 'A', 'X', 0.0, 1)",
    );
    let cell = |s: &str| Some(s.to_string());

    // WJ1 window around trade 1 covers quotes 1..5 (all 'A').
    // FILTER (qty > 1) keeps rows 2, 3 (NULL px) and 5.
    let sql = "SELECT t.id, \
               first(q.px) FILTER (WHERE q.qty > 1), \
               last(q.px) FILTER (WHERE q.qty > 1), \
               first(q.px), last(q.px), \
               first(q.qty) FILTER (WHERE q.px IS NULL), \
               last(q.qty) FILTER (WHERE q.qty > 100), \
               sum(q.px) FILTER (WHERE q.qty > 1), \
               first(q.px) FILTER (WHERE q.qty > 1 AND q.px IS NULL) \
               FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
               RANGE BETWEEN 10m PRECEDING AND 10m FOLLOWING WJ1 \
               WHERE t.id = 1 ORDER BY t.id";
    let expected = vec![vec![
        cell("1"),
        cell("101"), // first passing row, not filtered row 1 (100)
        cell("104"), // last passing row (row 5; row 4's 103 filtered)
        cell("100"), // unfiltered control
        cell("104"), // unfiltered control
        cell("5"),   // only row 3 passes (px NULL); its qty wins
        None,        // every row filtered out -> NULL, not an extremal row
        cell("205"), // 101 + 104 (NULL skipped); already worked pre-fix
        None,        // row 3 passes and its px is genuinely NULL (#293)
    ]];
    assert_eq!(
        texts(&engine, sql),
        expected,
        "direct WJ1 FILTER first/last"
    );
    assert_eq!(
        texts(&engine, &force_generic(sql)),
        expected,
        "materialised WJ1 FILTER first/last"
    );

    // Prevailing row (WJ): trade 2's window is empty, so the set is
    // the single prevailing quote (row 5, qty 5, px 104). A FILTER
    // rejecting it must leave first/last NULL; a passing FILTER
    // returns its px.
    let sql2 = "SELECT t.id, \
                first(q.px) FILTER (WHERE q.qty > 100), \
                last(q.px) FILTER (WHERE q.qty > 100), \
                first(q.px) FILTER (WHERE q.qty > 1), \
                last(q.px) \
                FROM trades t WINDOW JOIN quotes q ON (t.sym = q.sym) \
                RANGE BETWEEN 2m PRECEDING AND 2m FOLLOWING WJ \
                WHERE t.id = 2 ORDER BY t.id";
    let expected2 = vec![vec![cell("2"), None, None, cell("104"), cell("104")]];
    assert_eq!(
        texts(&engine, sql2),
        expected2,
        "direct WJ prevailing FILTER first/last"
    );
    assert_eq!(
        texts(&engine, &force_generic(sql2)),
        expected2,
        "materialised WJ prevailing FILTER first/last"
    );
}
