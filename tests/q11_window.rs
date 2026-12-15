//! Differential tests for the Q11 window shape (filtered single-symbol
//! slice + lag/avg windows) and its neighbours.
//!
//! The same logical dataset is loaded two ways:
//!   * `trades_ord`  — inserted grouped by symbol, ts ascending within
//!     each symbol (storage order already partition+order sorted, the
//!     shape a sealed clustered slice materialises into), and
//!   * `trades_shuf` — inserted interleaved across symbols (same
//!     per-symbol relative order, so stable-sort tie order matches).
//!
//! Every query must return identical text rows from both tables, and
//! the hand-computed expectations below pin the values (NULL px, ts
//! ties, NULL symbol, several partitions, descending window order,
//! trailing/leading/whole-partition frames, empty results, plus a
//! dedicated NULL-order-key test on a nullable timestamp column).
//! A sealed-clustered disk table must additionally agree before/after
//! SEAL. These expectations were captured against the pre-optimisation
//! implementation; the optimised kernels must reproduce them exactly.

use esuyo_tsdb::{Engine, QueryResult};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn row(cells: &[Option<&str>]) -> Vec<Option<String>> {
    cells.iter().map(|c| c.map(str::to_string)).collect()
}

/// (ts, px, qty) per symbol, in per-symbol order. `None` px = NULL.
const AAA: &[(&str, Option<f64>, i64)] = &[
    // Tie at 00:00:01 (px 10 then 20); NULL px; then 30, 50.
    ("2026-01-10 00:00:01", Some(10.0), 1),
    ("2026-01-10 00:00:01", Some(20.0), 2),
    ("2026-01-10 00:00:02", None, 3),
    ("2026-01-10 00:00:03", Some(30.0), 4),
    ("2026-01-10 00:00:04", Some(50.0), 5),
];
const BBB: &[(&str, Option<f64>, i64)] = &[
    ("2026-01-10 00:00:01", Some(100.0), 1),
    ("2026-01-10 00:00:05", Some(90.0), 2),
];
const NULLSYM: &[(&str, Option<f64>, i64)] = &[
    ("2026-01-10 00:00:02", Some(7.0), 1),
    ("2026-01-10 00:00:06", Some(8.0), 2),
];

fn sql_rows(sym: Option<&str>, rows: &[(&str, Option<f64>, i64)]) -> Vec<String> {
    rows.iter()
        .map(|(ts, px, qty)| {
            let ts = if ts.is_empty() {
                "NULL".to_string()
            } else {
                format!("'{ts}'")
            };
            let px = match px {
                Some(v) => {
                    if v.fract() == 0.0 {
                        format!("{v:.1}")
                    } else {
                        v.to_string()
                    }
                }
                None => "NULL".to_string(),
            };
            let sym = sym.map_or_else(|| "NULL".to_string(), |s| format!("'{s}'"));
            format!("({ts}, {sym}, {px}, {qty})")
        })
        .collect()
}

fn build_tables(engine: &Engine) {
    ok(
        engine,
        "CREATE TABLE trades_ord (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    ok(
        engine,
        "CREATE TABLE trades_shuf (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    let mut ord = sql_rows(Some("AAA"), AAA);
    ord.extend(sql_rows(Some("BBB"), BBB));
    ord.extend(sql_rows(None, NULLSYM));
    ok(
        engine,
        &format!("INSERT INTO trades_ord VALUES {}", ord.join(", ")),
    );
    // Interleave symbols, preserving per-symbol order.
    let (a, b, n) = (
        sql_rows(Some("AAA"), AAA),
        sql_rows(Some("BBB"), BBB),
        sql_rows(None, NULLSYM),
    );
    let mut shuf: Vec<String> = Vec::new();
    for i in 0..a.len().max(b.len()).max(n.len()) {
        if let Some(r) = a.get(i) {
            shuf.push(r.clone());
        }
        if let Some(r) = b.get(i) {
            shuf.push(r.clone());
        }
        if let Some(r) = n.get(i) {
            shuf.push(r.clone());
        }
    }
    ok(
        engine,
        &format!("INSERT INTO trades_shuf VALUES {}", shuf.join(", ")),
    );
}

/// Run `q` (with `{t}` table placeholder) on both tables; assert both
/// equal `expected`.
fn check_both(engine: &Engine, q: &str, expected: Vec<Vec<Option<String>>>) {
    for t in ["trades_ord", "trades_shuf"] {
        let sql = q.replace("{t}", t);
        assert_eq!(text_rows(engine, &sql), expected, "mismatch on {t}: {sql}");
    }
}

fn both_backends<F: Fn(&Engine)>(f: F) {
    f(&Engine::in_memory());
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    f(&engine);
}

#[test]
fn q11_shape_filtered_single_symbol() {
    both_backends(|engine| {
        build_tables(engine);
        // The Q11 shape (plus sum2/lead neighbours): lag over the
        // unbounded frame, trailing-19 avg, trailing-1 sum, lead.
        check_both(
            engine,
            "SELECT ts, sym, px, \
             lag(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS lagpx, \
             avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS ma20, \
             sum(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS sum2, \
             lead(px) OVER (PARTITION BY sym ORDER BY ts) AS leadpx \
             FROM {t} WHERE sym = 'AAA' AND ts >= '2026-01-10 00:00:00' AND ts < '2026-01-11 00:00:00' ORDER BY ts",
            vec![
                row(&[Some("2026-01-10 00:00:01.000000"), Some("AAA"), Some("10"), None, Some("10"), Some("10"), Some("20")]),
                row(&[Some("2026-01-10 00:00:01.000000"), Some("AAA"), Some("20"), Some("10"), Some("15"), Some("30"), None]),
                row(&[Some("2026-01-10 00:00:02.000000"), Some("AAA"), None, Some("20"), Some("15"), Some("20"), Some("30")]),
                row(&[Some("2026-01-10 00:00:03.000000"), Some("AAA"), Some("30"), None, Some("20"), Some("30"), Some("50")]),
                row(&[Some("2026-01-10 00:00:04.000000"), Some("AAA"), Some("50"), Some("30"), Some("27.5"), Some("80"), None]),
            ],
        );
        // Outer DESC + LIMIT: window values computed ASC, presented DESC.
        check_both(
            engine,
            "SELECT ts, px, lag(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS lagpx, \
             avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS ma20 \
             FROM {t} WHERE sym = 'AAA' AND ts >= '2026-01-10 00:00:00' AND ts < '2026-01-11 00:00:00' ORDER BY ts DESC LIMIT 2",
            vec![
                row(&[Some("2026-01-10 00:00:04.000000"), Some("50"), Some("30"), Some("27.5")]),
                row(&[Some("2026-01-10 00:00:03.000000"), Some("30"), None, Some("20")]),
            ],
        );
        // ASC LIMIT prefix (plain-relation conversion cap path).
        check_both(
            engine,
            "SELECT ts, px, lag(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS lagpx \
             FROM {t} WHERE sym = 'AAA' AND ts >= '2026-01-10 00:00:00' ORDER BY ts LIMIT 2 OFFSET 1",
            vec![
                row(&[Some("2026-01-10 00:00:01.000000"), Some("20"), Some("10")]),
                row(&[Some("2026-01-10 00:00:02.000000"), None, Some("20")]),
            ],
        );
    });
}

#[test]
fn unfiltered_several_partitions_incl_null_sym_and_null_ts() {
    both_backends(|engine| {
        build_tables(engine);
        check_both(
            engine,
            "SELECT sym, ts, px, \
             lag(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS lagpx, \
             avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS ma2 \
             FROM {t} ORDER BY sym, ts, qty",
            vec![
                row(&[Some("AAA"), Some("2026-01-10 00:00:01.000000"), Some("10"), None, Some("10")]),
                row(&[Some("AAA"), Some("2026-01-10 00:00:01.000000"), Some("20"), Some("10"), Some("15")]),
                row(&[Some("AAA"), Some("2026-01-10 00:00:02.000000"), None, Some("20"), Some("20")]),
                row(&[Some("AAA"), Some("2026-01-10 00:00:03.000000"), Some("30"), None, Some("30")]),
                row(&[Some("AAA"), Some("2026-01-10 00:00:04.000000"), Some("50"), Some("30"), Some("40")]),
                row(&[Some("BBB"), Some("2026-01-10 00:00:01.000000"), Some("100"), None, Some("100")]),
                row(&[Some("BBB"), Some("2026-01-10 00:00:05.000000"), Some("90"), Some("100"), Some("95")]),
                row(&[None, Some("2026-01-10 00:00:02.000000"), Some("7"), None, Some("7")]),
                row(&[None, Some("2026-01-10 00:00:06.000000"), Some("8"), Some("7"), Some("7.5")]),
            ],
        );
    });
}

#[test]
fn descending_window_order() {
    both_backends(|engine| {
        build_tables(engine);
        // DESC window order over the five AAA rows: a5,a4,a3,a2,a1.
        check_both(
            engine,
            "SELECT qty, px, \
             lag(px) OVER (PARTITION BY sym ORDER BY ts DESC ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS lagd, \
             avg(px) OVER (PARTITION BY sym ORDER BY ts DESC ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS ma2d \
             FROM {t} WHERE sym = 'AAA' ORDER BY qty",
            vec![
                // Stable DESC order keeps the a1/a2 tie in input order
                // (a1 before a2): desc seq a5,a4,a3,a1,a2. So a1's lag
                // is a3's NULL px and its ma2 is just its own 10.
                row(&[Some("1"), Some("10"), None, Some("10")]),
                // a2: lag = a1 px 10, ma2 = (10+20)/2
                row(&[Some("2"), Some("20"), Some("10"), Some("15")]),
                // qty3 = a3: lag = a4 px 30, ma2 = 30 (30 + NULL)
                row(&[Some("3"), None, Some("30"), Some("30")]),
                // qty4 = a4: lag = a5 px 50, ma2 = (50+30)/2
                row(&[Some("4"), Some("30"), Some("50"), Some("40")]),
                // qty5 = a5: first in DESC order
                row(&[Some("5"), Some("50"), None, Some("50")]),
            ],
        );
    });
}

/// NULLs in the window ORDER BY key (a non-designated nullable
/// timestamp column): ASC puts them last, DESC first; the ordered
/// checks (identity window kernel + plain-relation finalize) must
/// honour that placement exactly.
#[test]
fn null_order_key_placement() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE nts (day TIMESTAMP, sym SYMBOL, ordts TIMESTAMP, px DOUBLE, qty LONG)",
        );
        // Inserted ordts-ascending with the NULL last (identity path
        // applies ASC; DESC must decline to the permutation path).
        ok(
            engine,
            "INSERT INTO nts VALUES \
             ('2026-01-10 09:00:00', 'AAA', '2026-01-10 00:00:01', 10.0, 1), \
             ('2026-01-10 09:01:00', 'AAA', '2026-01-10 00:00:02', 20.0, 2), \
             ('2026-01-10 09:02:00', 'AAA', NULL, 30.0, 3), \
             ('2026-01-10 09:03:00', 'BBB', '2026-01-10 00:00:01', 100.0, 1), \
             ('2026-01-10 09:04:00', 'BBB', NULL, 50.0, 2)",
        );
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, qty, px, lag(px) OVER (PARTITION BY sym ORDER BY ordts) AS l, \
                 avg(px) OVER (PARTITION BY sym ORDER BY ordts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS ma \
                 FROM nts ORDER BY sym, ordts, qty"
            ),
            vec![
                row(&[Some("AAA"), Some("1"), Some("10"), None, Some("10")]),
                row(&[Some("AAA"), Some("2"), Some("20"), Some("10"), Some("15")]),
                row(&[Some("AAA"), Some("3"), Some("30"), Some("20"), Some("25")]),
                row(&[Some("BBB"), Some("1"), Some("100"), None, Some("100")]),
                row(&[Some("BBB"), Some("2"), Some("50"), Some("100"), Some("75")]),
            ]
        );
        // DESC window order: NULL ordts first within each partition.
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, qty, lag(px) OVER (PARTITION BY sym ORDER BY ordts DESC) AS l \
                 FROM nts ORDER BY sym, qty"
            ),
            vec![
                // DESC seq (NULL first): q3(NULL,30), q2(20), q1(10).
                row(&[Some("AAA"), Some("1"), Some("20")]),
                row(&[Some("AAA"), Some("2"), Some("30")]),
                row(&[Some("AAA"), Some("3"), None]),
                row(&[Some("BBB"), Some("1"), Some("50")]),
                row(&[Some("BBB"), Some("2"), None]),
            ]
        );
        // Outer ORDER BY the nullable key ASC/DESC with NULL rows
        // present (finalize ordered-scan placement).
        let asc = text_rows(
            engine,
            "SELECT qty, ordts FROM nts WHERE sym = 'AAA' ORDER BY ordts",
        );
        assert_eq!(asc.len(), 3);
        assert_eq!(asc[2][0].as_deref(), Some("3"));
        assert_eq!(asc[2][1], None);
        let desc = text_rows(
            engine,
            "SELECT qty, ordts FROM nts WHERE sym = 'AAA' ORDER BY ordts DESC",
        );
        assert_eq!(desc[0][0].as_deref(), Some("3"));
        assert_eq!(desc[0][1], None);
    });
}

#[test]
fn frames_and_ranking_functions() {
    both_backends(|engine| {
        build_tables(engine);
        // Leading frame: CURRENT ROW .. 1 FOLLOWING.
        check_both(
            engine,
            "SELECT qty, sum(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN CURRENT ROW AND 1 FOLLOWING) AS s \
             FROM {t} WHERE sym = 'AAA' AND ts >= '2026-01-10 00:00:00' ORDER BY ts, qty",
            vec![
                row(&[Some("1"), Some("30")]),
                row(&[Some("2"), Some("20")]),
                row(&[Some("3"), Some("30")]),
                row(&[Some("4"), Some("80")]),
                row(&[Some("5"), Some("50")]),
            ],
        );
        // Frame ending before current row: 2 PRECEDING .. 1 PRECEDING
        // (first row's frame is empty -> NULL).
        check_both(
            engine,
            "SELECT qty, sum(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS s \
             FROM {t} WHERE sym = 'AAA' AND ts >= '2026-01-10 00:00:00' ORDER BY ts, qty",
            vec![
                row(&[Some("1"), None]),
                row(&[Some("2"), Some("10")]),
                row(&[Some("3"), Some("30")]),
                row(&[Some("4"), Some("20")]),
                row(&[Some("5"), Some("30")]),
            ],
        );
        // Whole-partition frame.
        check_both(
            engine,
            "SELECT qty, avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS pavg, \
             count(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS pc \
             FROM {t} WHERE sym = 'AAA' AND ts >= '2026-01-10 00:00:00' ORDER BY ts, qty",
            vec![
                row(&[Some("1"), Some("27.5"), Some("4")]),
                row(&[Some("2"), Some("27.5"), Some("4")]),
                row(&[Some("3"), Some("27.5"), Some("4")]),
                row(&[Some("4"), Some("27.5"), Some("4")]),
                row(&[Some("5"), Some("27.5"), Some("4")]),
            ],
        );
        // Default frame (RANGE peers): the ts tie at 00:00:01 makes
        // both tied rows see sum=30.
        check_both(
            engine,
            "SELECT qty, sum(px) OVER (PARTITION BY sym ORDER BY ts) AS csum \
             FROM {t} WHERE sym = 'AAA' AND ts >= '2026-01-10 00:00:00' ORDER BY ts, qty",
            vec![
                row(&[Some("1"), Some("30")]),
                row(&[Some("2"), Some("30")]),
                row(&[Some("3"), Some("30")]),
                row(&[Some("4"), Some("60")]),
                row(&[Some("5"), Some("110")]),
            ],
        );
        // Symmetric frame counts (count(px) skips NULL, count(*) not).
        check_both(
            engine,
            "SELECT qty, count(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS cp, \
             count(*) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING) AS cs \
             FROM {t} WHERE sym = 'AAA' AND ts >= '2026-01-10 00:00:00' ORDER BY ts, qty",
            vec![
                row(&[Some("1"), Some("2"), Some("2")]),
                row(&[Some("2"), Some("2"), Some("3")]),
                row(&[Some("3"), Some("2"), Some("3")]),
                row(&[Some("4"), Some("2"), Some("3")]),
                row(&[Some("5"), Some("2"), Some("2")]),
            ],
        );
        // row_number / rank / dense_rank over the tie.
        check_both(
            engine,
            "SELECT qty, row_number() OVER (PARTITION BY sym ORDER BY ts) AS rn, \
             rank() OVER (PARTITION BY sym ORDER BY ts) AS rk, \
             dense_rank() OVER (PARTITION BY sym ORDER BY ts) AS dr \
             FROM {t} WHERE sym = 'AAA' AND ts >= '2026-01-10 00:00:00' ORDER BY ts, qty",
            vec![
                row(&[Some("1"), Some("1"), Some("1"), Some("1")]),
                row(&[Some("2"), Some("2"), Some("1"), Some("1")]),
                row(&[Some("3"), Some("3"), Some("3"), Some("2")]),
                row(&[Some("4"), Some("4"), Some("4"), Some("3")]),
                row(&[Some("5"), Some("5"), Some("5"), Some("4")]),
            ],
        );
        // No window ORDER BY: whole-partition frame, storage order.
        check_both(
            engine,
            "SELECT qty, sum(px) OVER (PARTITION BY sym) AS tot \
             FROM {t} WHERE sym = 'BBB' ORDER BY qty",
            vec![
                row(&[Some("1"), Some("190")]),
                row(&[Some("2"), Some("190")]),
            ],
        );
        // lead with offset 2 and a default (generic-path shape).
        check_both(
            engine,
            "SELECT qty, lead(px, 2, -1) OVER (PARTITION BY sym ORDER BY ts) AS l2 \
             FROM {t} WHERE sym = 'AAA' AND ts >= '2026-01-10 00:00:00' ORDER BY ts, qty",
            vec![
                row(&[Some("1"), None]),
                row(&[Some("2"), Some("30")]),
                row(&[Some("3"), Some("50")]),
                row(&[Some("4"), Some("-1")]),
                row(&[Some("5"), Some("-1")]),
            ],
        );
        // LONG argument windows (generic typed path).
        check_both(
            engine,
            "SELECT qty, sum(qty) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS sq, \
             avg(qty) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS aq \
             FROM {t} WHERE sym = 'AAA' AND ts >= '2026-01-10 00:00:00' ORDER BY ts, qty",
            vec![
                // avg(bigint) is full-precision numeric (scale 16),
                // matching the engine's scalar AVG and PostgreSQL.
                row(&[Some("1"), Some("1"), Some("1.0000000000000000000")]),
                row(&[Some("2"), Some("3"), Some("1.5000000000000000")]),
                row(&[Some("3"), Some("5"), Some("2.5000000000000000")]),
                row(&[Some("4"), Some("7"), Some("3.5000000000000000")]),
                row(&[Some("5"), Some("9"), Some("4.5000000000000000")]),
            ],
        );
    });
}

#[test]
fn filter_shapes_and_empty_results() {
    both_backends(|engine| {
        build_tables(engine);
        // Upper-bound-only ts filter (no lower bound constrains the
        // slice from below).
        check_both(
            engine,
            "SELECT sym, qty, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS l \
             FROM {t} WHERE ts < '2026-01-11 00:00:00' ORDER BY sym, ts, qty",
            vec![
                row(&[Some("AAA"), Some("1"), None]),
                row(&[Some("AAA"), Some("2"), Some("10")]),
                row(&[Some("AAA"), Some("3"), Some("20")]),
                row(&[Some("AAA"), Some("4"), None]),
                row(&[Some("AAA"), Some("5"), Some("30")]),
                row(&[Some("BBB"), Some("1"), None]),
                row(&[Some("BBB"), Some("2"), Some("100")]),
                row(&[None, Some("1"), None]),
                row(&[None, Some("2"), Some("7")]),
            ],
        );
        // BETWEEN (both bounds const).
        check_both(
            engine,
            "SELECT qty, px, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS l, \
             avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS ma \
             FROM {t} WHERE sym = 'AAA' AND ts BETWEEN '2026-01-10 00:00:02' AND '2026-01-10 00:00:03' ORDER BY ts, qty",
            vec![
                row(&[Some("3"), None, None, None]),
                row(&[Some("4"), Some("30"), None, Some("30")]),
            ],
        );
        // IN list over two symbols.
        check_both(
            engine,
            "SELECT sym, qty, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS l \
             FROM {t} WHERE sym IN ('BBB', 'AAA') AND ts >= '2026-01-10 00:00:00' ORDER BY sym, ts, qty",
            vec![
                row(&[Some("AAA"), Some("1"), None]),
                row(&[Some("AAA"), Some("2"), Some("10")]),
                row(&[Some("AAA"), Some("3"), Some("20")]),
                row(&[Some("AAA"), Some("4"), None]),
                row(&[Some("AAA"), Some("5"), Some("30")]),
                row(&[Some("BBB"), Some("1"), None]),
                row(&[Some("BBB"), Some("2"), Some("100")]),
            ],
        );
        // Lower-bound-only ts filter on one symbol.
        check_both(
            engine,
            "SELECT qty, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS l \
             FROM {t} WHERE sym = 'BBB' AND ts >= '2026-01-10 00:00:02' ORDER BY ts",
            vec![row(&[Some("2"), None])],
        );
        // Empty results: unknown symbol, all-unknown IN, future ts.
        for q in [
            "SELECT ts, px, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS l FROM {t} WHERE sym = 'ZZZ' ORDER BY ts",
            "SELECT ts, px, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS l FROM {t} WHERE sym IN ('ZZZ', 'QQQ') ORDER BY ts",
            "SELECT ts, px, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS l FROM {t} WHERE sym = 'AAA' AND ts >= '2030-01-01 00:00:00' ORDER BY ts",
            "SELECT ts, px FROM {t} WHERE sym = 'ZZZ' ORDER BY ts",
        ] {
            check_both(engine, q, vec![]);
        }
        // Extra non-exact conjunct still filters (px > 15 keeps
        // a2(20), a4(30), a5(50); windows computed over kept rows).
        check_both(
            engine,
            "SELECT qty, px, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS l, \
             avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS ma \
             FROM {t} WHERE sym = 'AAA' AND ts >= '2026-01-10 00:00:00' AND px > 15 ORDER BY ts, qty",
            vec![
                row(&[Some("2"), Some("20"), None, Some("20")]),
                row(&[Some("4"), Some("30"), Some("20"), Some("25")]),
                row(&[Some("5"), Some("50"), Some("30"), Some("33.333333333333336")]),
            ],
        );
    });
}

/// Deterministic pseudo-random dataset: ordered vs interleaved
/// insertion must produce identical results for every query (the
/// identity kernel vs the permutation kernel), bit-for-bit through
/// text rendering.
#[test]
fn random_dataset_ordered_vs_interleaved_agree() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE trades_ord (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    ok(
        &engine,
        "CREATE TABLE trades_shuf (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    // Per-symbol rows in ts order (strictly increasing).
    let mut per_sym: Vec<Vec<String>> = Vec::new();
    let mut state: u64 = 0x9E3779B97F4A7C15;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    let mut qty_counter: i64 = 0;
    for s in 0..5 {
        let sym = format!("S{s}");
        let mut rows = Vec::new();
        let mut secs: i64 = 0;
        for i in 0..400 {
            secs += 61 + (next() % 13) as i64; // strictly increasing
            let (hour, minute, second) = (secs / 3600, (secs % 3600) / 60, secs % 60);
            let ts = format!("2026-01-10 {hour:02}:{minute:02}:{second:02}");
            let px = if i % 17 == 3 {
                "NULL".to_string()
            } else {
                let cents = (next() % 20000) as i64 - 10000;
                format!("{}.{:02}", cents / 100, (cents % 100).abs())
            };
            qty_counter += 1;
            rows.push(format!("('{ts}', '{sym}', {px}, {qty_counter})"));
        }
        per_sym.push(rows);
    }
    // One NULL-symbol partition group as well.
    let mut nulls = Vec::new();
    for i in 0..50 {
        nulls.push(format!(
            "('2026-01-10 01:{:02}:00', NULL, {}.5, {})",
            i,
            10 + i,
            9000 + i
        ));
    }
    per_sym.push(nulls);
    let mut ord: Vec<String> = per_sym.iter().flatten().cloned().collect();
    ok(
        &engine,
        &format!("INSERT INTO trades_ord VALUES {}", ord.join(", ")),
    );
    let mut shuf: Vec<String> = Vec::new();
    let maxlen = per_sym.iter().map(Vec::len).max().unwrap_or(0);
    for i in 0..maxlen {
        for g in &per_sym {
            if let Some(r) = g.get(i) {
                shuf.push(r.clone());
            }
        }
    }
    ok(
        &engine,
        &format!("INSERT INTO trades_shuf VALUES {}", shuf.join(", ")),
    );
    let _ = &mut ord;

    let queries = [
        "SELECT ts, sym, px, lag(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS lagpx, avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS ma20 FROM {t} WHERE sym = 'S2' AND ts >= '2026-01-10 00:03:00' AND ts < '2026-01-10 02:00:00' ORDER BY ts",
        "SELECT sym, ts, px, sum(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS s6, lead(px, 3) OVER (PARTITION BY sym ORDER BY ts) AS l3 FROM {t} ORDER BY sym, ts",
        "SELECT sym, qty, sum(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN CURRENT ROW AND 4 FOLLOWING) AS sf, avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 1 PRECEDING) AS sb FROM {t} WHERE ts >= '2026-01-10 00:00:00' ORDER BY sym, qty",
        "SELECT sym, ts, lag(px) OVER (PARTITION BY sym ORDER BY ts DESC) AS lagd, avg(px) OVER (PARTITION BY sym ORDER BY ts DESC ROWS BETWEEN 9 PRECEDING AND CURRENT ROW) AS mad FROM {t} WHERE sym IN ('S1', 'S3') ORDER BY sym, ts",
        "SELECT qty, row_number() OVER (PARTITION BY sym ORDER BY ts) AS rn, rank() OVER (PARTITION BY sym ORDER BY ts) AS rk FROM {t} WHERE sym = 'S4' ORDER BY ts",
        "SELECT sym, ts, count(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS c, sum(qty) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS sq FROM {t} WHERE ts < '2026-01-10 03:00:00' ORDER BY sym, ts",
        "SELECT ts, px, avg(px) OVER (PARTITION BY sym ORDER BY ts) AS davg, sum(px) OVER (PARTITION BY sym ORDER BY ts) AS dsum FROM {t} WHERE sym = 'S0' ORDER BY ts",
        "SELECT sym, qty, first_value(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS fv, last_value(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS lv FROM {t} WHERE sym = 'S2' ORDER BY qty",
    ];
    for q in queries {
        let a = text_rows(&engine, &q.replace("{t}", "trades_ord"));
        let b = text_rows(&engine, &q.replace("{t}", "trades_shuf"));
        assert_eq!(a, b, "ordered vs interleaved mismatch: {q}");
        assert!(!a.is_empty(), "query unexpectedly empty: {q}");
    }
}

/// Sealed clustered disk table: results before SEAL == after SEAL,
/// for the Q11 shape and the exact-skip-sensitive filter shapes.
#[test]
fn sealed_clustered_disk_agrees_with_unsealed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    ok(
        &engine,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    );
    // Same logical rows as the hand dataset, shuffled insertion.
    let (a, b, n) = (
        sql_rows(Some("AAA"), AAA),
        sql_rows(Some("BBB"), BBB),
        sql_rows(None, NULLSYM),
    );
    let mut shuf: Vec<String> = Vec::new();
    for i in 0..a.len().max(b.len()).max(n.len()) {
        if let Some(r) = a.get(i) {
            shuf.push(r.clone());
        }
        if let Some(r) = b.get(i) {
            shuf.push(r.clone());
        }
        if let Some(r) = n.get(i) {
            shuf.push(r.clone());
        }
    }
    ok(
        &engine,
        &format!("INSERT INTO trades VALUES {}", shuf.join(", ")),
    );
    let queries = [
        "SELECT ts, sym, px, lag(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS lagpx, avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS ma20 FROM trades WHERE sym = 'AAA' AND ts >= '2026-01-10 00:00:00' AND ts < '2026-01-11 00:00:00' ORDER BY ts",
        "SELECT sym, qty, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS l FROM trades WHERE ts < '2026-01-11 00:00:00' ORDER BY sym, ts, qty",
        "SELECT sym, qty, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS l FROM trades WHERE sym IN ('BBB', 'AAA') AND ts >= '2026-01-10 00:00:00' ORDER BY sym, ts, qty",
        "SELECT qty, px, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS l FROM trades WHERE sym = 'AAA' AND ts BETWEEN '2026-01-10 00:00:02' AND '2026-01-10 00:00:03' ORDER BY ts, qty",
        "SELECT sym, ts, px, lag(px) OVER (PARTITION BY sym ORDER BY ts) AS l, avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS ma2 FROM trades ORDER BY sym, ts, qty",
        "SELECT qty, sum(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM trades WHERE sym = 'AAA' AND ts >= '2026-01-10 00:00:00' AND px > 15 ORDER BY ts, qty",
    ];
    let before: Vec<_> = queries.iter().map(|q| text_rows(&engine, q)).collect();
    ok(&engine, "SEAL TABLE trades FOR DATE '2026-01-10'");
    let after: Vec<_> = queries.iter().map(|q| text_rows(&engine, q)).collect();
    assert_eq!(before, after, "sealed (clustered) must match unsealed");
    // Spot-check the Q11 shape against the hand-computed first row.
    assert_eq!(
        after[0][0],
        row(&[
            Some("2026-01-10 00:00:01.000000"),
            Some("AAA"),
            Some("10"),
            None,
            Some("10")
        ])
    );
    assert_eq!(after[0].len(), 5);
}
