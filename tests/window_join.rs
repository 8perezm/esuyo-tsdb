//! WINDOW JOIN (`wj`/`wj1`) differential test against a naive
//! nested-loop reference (design `docs/design/WINDOW-JOIN.md` §6).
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

use esuyo_tsdb::{Decimal, Engine, QueryResult, Value};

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
    let first_px = set.iter().find_map(|q| q.px);
    let last_px = set.iter().rev().find_map(|q| q.px);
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

fn compare(
    label: &str,
    sql: &str,
    expected: &[Vec<Value>],
    actual: &[Vec<Value>],
    failures: &mut Vec<String>,
) {
    if expected == actual {
        return;
    }
    let mut msg = format!(
        "{label}: mismatch for {sql}\nexpected {} rows, got {} rows\n",
        expected.len(),
        actual.len()
    );
    for (i, (e, a)) in expected.iter().zip(actual.iter()).enumerate() {
        if e != a {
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
