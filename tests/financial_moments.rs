//! Independent verification of the financial aggregates added for v1:
//! `covar_samp`/`covar_pop`/`corr` and the `ema(...)` window, plus a
//! re-check of the already-present `first`/`last`/`stddev`/`variance`.
//!
//! Every expected number is computed by the small reference implementation
//! below from the same dataset inserted into the engine. The reference never
//! calls the engine. Both storage backends, two insertion layouts, NULLs,
//! tombstones, daily partitions, grouped and `SAMPLE BY` shapes, and every
//! named storage form (clustered, sealed, compressed, updated, in-memory)
//! are covered.

use esuyo_tsdb::{Engine, QueryResult};
use std::collections::BTreeMap;

// ---------------------------------------------------------------------------
// Independent reference implementation
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct Row {
    idx: usize,
    sym: &'static str,
    ts_sec: i64,
    px: Option<f64>,
    qty: Option<i64>,
    deleted: bool,
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn dataset(n: usize) -> Vec<Row> {
    let mut rng = Rng(0x5EED_C0FF_EE15_2026);
    let syms = ["AAA", "BBB", "CCC"];
    (0..n)
        .map(|idx| {
            let day = (idx / 60) as i64;
            let ts_sec = day * 86_400 + 9 * 3600 + ((idx % 60) * 60) as i64;
            let px = if rng.below(7) == 0 {
                None
            } else {
                Some((rng.below(20_000) as f64) / 100.0 + 1.0)
            };
            let qty = if rng.below(6) == 0 {
                None
            } else {
                Some((rng.below(500) as i64) + 1)
            };
            Row {
                idx,
                sym: syms[rng.below(3) as usize],
                ts_sec,
                px,
                qty,
                deleted: idx % 19 == 0,
            }
        })
        .collect()
}

fn ts_text(sec: i64) -> String {
    let day = sec / 86_400;
    let sod = sec % 86_400;
    format!(
        "2026-01-{:02} {:02}:{:02}:{:02}",
        1 + day,
        sod / 3600,
        (sod / 60) % 60,
        sod % 60
    )
}

fn live(rows: &[Row]) -> Vec<&Row> {
    rows.iter().filter(|r| !r.deleted).collect()
}

/// Two-pass covariance pieces: `(n, centered_xx, centered_yy, centered_xy)`.
fn cov_parts(xs: &[f64], ys: &[f64]) -> Option<(usize, f64, f64, f64)> {
    if xs.is_empty() || xs.len() != ys.len() {
        return None;
    }
    let n = xs.len();
    let mx = xs.iter().sum::<f64>() / n as f64;
    let my = ys.iter().sum::<f64>() / n as f64;
    let mut cxx = 0.0;
    let mut cyy = 0.0;
    let mut cxy = 0.0;
    for (&x, &y) in xs.iter().zip(ys) {
        let dx = x - mx;
        let dy = y - my;
        cxx += dx * dx;
        cyy += dy * dy;
        cxy += dx * dy;
    }
    Some((n, cxx, cyy, cxy))
}

fn cov_samp(xs: &[f64], ys: &[f64]) -> Option<f64> {
    cov_parts(xs, ys).and_then(|(n, _, _, cxy)| (n >= 2).then_some(cxy / (n - 1) as f64))
}

fn cov_pop(xs: &[f64], ys: &[f64]) -> Option<f64> {
    cov_parts(xs, ys).map(|(n, _, _, cxy)| cxy / n as f64)
}

fn corr(xs: &[f64], ys: &[f64]) -> Option<f64> {
    cov_parts(xs, ys).and_then(|(n, cxx, cyy, cxy)| {
        let denom = (cxx * cyy).sqrt();
        (n >= 2 && denom > 0.0).then_some((cxy / denom).clamp(-1.0, 1.0))
    })
}

fn stddev(xs: &[f64], sample: bool) -> Option<f64> {
    cov_parts(xs, xs).and_then(|(n, cxx, _, _)| {
        let denom = if sample { n - 1 } else { n };
        (n > 0 && denom > 0).then_some((cxx / denom as f64).sqrt())
    })
}

fn variance(xs: &[f64], sample: bool) -> Option<f64> {
    cov_parts(xs, xs).and_then(|(n, cxx, _, _)| {
        let denom = if sample { n - 1 } else { n };
        (n > 0 && denom > 0).then_some(cxx / denom as f64)
    })
}

/// Span-n EMA: alpha = 2/(n+1), first non-NULL seed, NULLs skipped.
fn ema_ref(vals: &[Option<f64>], n: usize) -> Vec<Option<f64>> {
    let alpha = 2.0 / (n as f64 + 1.0);
    let mut e: Option<f64> = None;
    vals.iter()
        .map(|&v| {
            if let Some(x) = v {
                e = Some(match e {
                    Some(prev) => alpha * x + (1.0 - alpha) * prev,
                    None => x,
                });
            }
            e
        })
        .collect()
}

fn ordered<'a>(rows: &'a [&'a Row]) -> Vec<&'a Row> {
    let mut out = rows.to_vec();
    out.sort_by_key(|r| (r.ts_sec, r.idx));
    out
}

// ---------------------------------------------------------------------------
// Engine helpers (same text-comparison strategy as financial_aggregates.rs)
// ---------------------------------------------------------------------------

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

fn cell(row: &[Option<String>], col: usize) -> Option<&str> {
    row.get(col).and_then(|c| c.as_deref())
}

fn close(actual: Option<&str>, expected: Option<&str>, ctx: &str) {
    match (actual, expected) {
        (None, None) => {}
        (Some(a), Some(e)) => match (a.parse::<f64>(), e.parse::<f64>()) {
            (Ok(a), Ok(e)) => {
                let tol = 1e-8 * (1.0 + a.abs().max(e.abs()));
                assert!(
                    (a - e).abs() <= tol,
                    "{ctx}: got {a}, expected {e} (tol {tol})"
                );
            }
            _ => assert_eq!(a, e, "{ctx}"),
        },
        (a, e) => panic!("{ctx}: got {a:?}, expected {e:?}"),
    }
}

fn close_rows(actual: &[Vec<Option<String>>], expected: &[Vec<Option<String>>], ctx: &str) {
    assert_eq!(actual.len(), expected.len(), "{ctx}: row count");
    for (i, (a, e)) in actual.iter().zip(expected.iter()).enumerate() {
        assert_eq!(a.len(), e.len(), "{ctx}: column count at row {i}");
        for (j, (av, ev)) in a.iter().zip(e.iter()).enumerate() {
            close(
                av.as_deref(),
                ev.as_deref(),
                &format!("{ctx} row {i} col {j}"),
            );
        }
    }
}

fn cell_as_i64(v: Option<&str>) -> Option<i64> {
    v.and_then(|s| s.parse().ok())
}

fn expected_cell(v: Option<f64>) -> Option<String> {
    v.map(|x| x.to_string())
}

fn build(engine: &Engine, rows: &[Row], interleave: bool) {
    ok(
        engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    let mut order: Vec<usize> = (0..rows.len()).collect();
    if interleave {
        let mut rng = Rng(0x1234_5678_9ABC_DEF0);
        for i in (1..order.len()).rev() {
            let j = rng.below(i as u64 + 1) as usize;
            order.swap(i, j);
        }
    }
    for chunk in order.chunks(17) {
        let values: Vec<String> = chunk
            .iter()
            .map(|&i| {
                let r = &rows[i];
                let px = r.px.map_or_else(|| "NULL".into(), |v| v.to_string());
                let qty = r.qty.map_or_else(|| "NULL".into(), |v| v.to_string());
                format!("('{}', '{}', {}, {})", ts_text(r.ts_sec), r.sym, px, qty)
            })
            .collect();
        ok(
            engine,
            &format!("INSERT INTO t VALUES {}", values.join(", ")),
        );
    }
    for r in rows.iter().filter(|r| r.deleted) {
        ok(
            engine,
            &format!("DELETE FROM t WHERE ts = '{}'", ts_text(r.ts_sec)),
        );
    }
}

fn both_backends(rows: &[Row], f: impl Fn(&Engine, &str)) {
    let mem = Engine::in_memory();
    build(&mem, rows, false);
    f(&mem, "mem/ordered");
    let mem = Engine::in_memory();
    build(&mem, rows, true);
    f(&mem, "mem/interleaved");

    let dir = tempfile::tempdir().expect("tempdir");
    let disk = Engine::open(dir.path()).expect("open disk engine");
    build(&disk, rows, false);
    f(&disk, "disk/ordered");
    let dir2 = tempfile::tempdir().expect("tempdir");
    let disk2 = Engine::open(dir2.path()).expect("open disk engine");
    build(&disk2, rows, true);
    f(&disk2, "disk/interleaved");
}

fn pairs(rows: &[&Row]) -> (Vec<f64>, Vec<f64>) {
    let mut xs = Vec::new();
    let mut ys = Vec::new();
    for r in rows {
        if let (Some(q), Some(p)) = (r.qty, r.px) {
            xs.push(q as f64);
            ys.push(p);
        }
    }
    (xs, ys)
}

// ---------------------------------------------------------------------------
// Plain / grouped / SAMPLE BY covariance and correlation
// ---------------------------------------------------------------------------

fn check_moments(engine: &Engine, rows: &[Row], label: &str) {
    let lr = live(rows);

    // Plain, with a WHERE filter that keeps only complete pairs.
    let got = text_rows(
        engine,
        "SELECT covar_samp(qty, px), covar_pop(qty, px), corr(qty, px) \
         FROM t WHERE px IS NOT NULL AND qty IS NOT NULL",
    );
    let (xs, ys) = pairs(&lr);
    let expected = vec![vec![
        expected_cell(cov_samp(&xs, &ys)),
        expected_cell(cov_pop(&xs, &ys)),
        expected_cell(corr(&xs, &ys)),
    ]];
    close_rows(&got, &expected, &format!("{label}: plain moments"));

    // Grouped by symbol (NULL operands are skipped per pair).
    let got = text_rows(
        engine,
        "SELECT sym, covar_samp(qty, px), covar_pop(qty, px), corr(qty, px) \
         FROM t GROUP BY sym ORDER BY sym",
    );
    let mut expected = Vec::new();
    for sym in ["AAA", "BBB", "CCC"] {
        let g: Vec<&Row> = lr.iter().copied().filter(|r| r.sym == sym).collect();
        let (xs, ys) = pairs(&g);
        expected.push(vec![
            Some(sym.to_string()),
            expected_cell(cov_samp(&xs, &ys)),
            expected_cell(cov_pop(&xs, &ys)),
            expected_cell(corr(&xs, &ys)),
        ]);
    }
    close_rows(&got, &expected, &format!("{label}: grouped moments"));

    // SAMPLE BY 1h buckets (materialised and streaming routes).
    let got = text_rows(
        engine,
        "SELECT ts, covar_samp(qty, px), covar_pop(qty, px), corr(qty, px) \
         FROM t SAMPLE BY 1h ORDER BY ts",
    );
    let mut buckets: BTreeMap<i64, Vec<&Row>> = BTreeMap::new();
    for r in &lr {
        buckets.entry(r.ts_sec / 3600 * 3600).or_default().push(r);
    }
    let mut expected = Vec::new();
    for (bucket, g) in buckets {
        let (xs, ys) = pairs(&g);
        expected.push(vec![
            Some(format!("{}.000000", ts_text(bucket))),
            expected_cell(cov_samp(&xs, &ys)),
            expected_cell(cov_pop(&xs, &ys)),
            expected_cell(corr(&xs, &ys)),
        ]);
    }
    close_rows(&got, &expected, &format!("{label}: SAMPLE BY moments"));
}

#[test]
fn covariance_correlation_differential() {
    let rows = dataset(240);
    both_backends(&rows, |engine, label| check_moments(engine, &rows, label));
}

// ---------------------------------------------------------------------------
// EMA window
// ---------------------------------------------------------------------------

fn check_ema(engine: &Engine, rows: &[Row], label: &str) {
    for n in [2usize, 3, 5] {
        let sql = format!(
            "SELECT sym, ts, ema(px, {n}) OVER (PARTITION BY sym ORDER BY ts) \
             FROM t ORDER BY sym, ts"
        );
        let got = text_rows(engine, &sql);
        let mut expected: Vec<Vec<Option<String>>> = Vec::new();
        for sym in ["AAA", "BBB", "CCC"] {
            let g: Vec<&Row> = live(rows).into_iter().filter(|r| r.sym == sym).collect();
            let ord = ordered(&g);
            let vals: Vec<Option<f64>> = ord.iter().map(|r| r.px).collect();
            let emas = ema_ref(&vals, n);
            for (r, e) in ord.iter().zip(emas) {
                expected.push(vec![
                    Some(sym.to_string()),
                    Some(format!("{}.000000", ts_text(r.ts_sec))),
                    expected_cell(e),
                ]);
            }
        }
        close_rows(&got, &expected, &format!("{label}: ema(px, {n})"));
    }

    // Integer value column, no partition (one global window), with a
    // leading NULL run: leading NULLs stay NULL, later NULLs carry.
    let got = text_rows(
        engine,
        "SELECT ema(qty, 4) OVER (ORDER BY ts, sym) FROM t ORDER BY ts, sym",
    );
    let lr = live(rows);
    let ord = ordered(&lr);
    let vals: Vec<Option<f64>> = ord.iter().map(|r| r.qty.map(|q| q as f64)).collect();
    let expected: Vec<Vec<Option<String>>> = ema_ref(&vals, 4)
        .into_iter()
        .map(|e| vec![expected_cell(e)])
        .collect();
    close_rows(&got, &expected, &format!("{label}: ema(qty, 4) global"));
}

#[test]
fn ema_window_differential() {
    let rows = dataset(180);
    both_backends(&rows, |engine, label| check_ema(engine, &rows, label));
}

// ---------------------------------------------------------------------------
// Verification of the capabilities already marked present
// ---------------------------------------------------------------------------

#[test]
fn first_last_stddev_variance_verified() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE v (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    // Explicit insertion order so `first`/`last` (storage order) are exact.
    ok(
        &engine,
        "INSERT INTO v VALUES
         ('2026-01-01 09:00:00', 'AAA', 10, 1),
         ('2026-01-01 09:01:00', 'AAA', NULL, 2),
         ('2026-01-01 09:02:00', 'AAA', 30, 3),
         ('2026-01-01 09:03:00', 'BBB', 7, 4),
         ('2026-01-01 09:04:00', 'BBB', 9, 5),
         ('2026-01-01 10:00:00', 'AAA', 40, 6)",
    );

    // first/last skip NULLs and use storage (insertion) order.
    let got = text_rows(
        &engine,
        "SELECT first(px), last(px), first(qty), last(qty) FROM v",
    );
    close_rows(
        &got,
        &[vec![
            expected_cell(Some(10.0)),
            expected_cell(Some(40.0)),
            expected_cell(Some(1.0)),
            expected_cell(Some(6.0)),
        ]],
        "first/last plain",
    );

    // stddev/variance, sample and population, plain and grouped.
    let got = text_rows(
        &engine,
        "SELECT stddev(px), stddev_pop(px), variance(px), var_pop(px) FROM v \
         WHERE px IS NOT NULL",
    );
    let px = [10.0_f64, 30.0, 7.0, 9.0, 40.0];
    close_rows(
        &got,
        &[vec![
            expected_cell(stddev(&px, true)),
            expected_cell(stddev(&px, false)),
            expected_cell(variance(&px, true)),
            expected_cell(variance(&px, false)),
        ]],
        "stddev/variance plain",
    );

    let got = text_rows(
        &engine,
        "SELECT sym, stddev(px), variance(qty) FROM v GROUP BY sym ORDER BY sym",
    );
    let aaa_px = [10.0_f64, 30.0, 40.0];
    let bbb_px = [7.0_f64, 9.0];
    let aaa_q = [1.0_f64, 2.0, 3.0, 6.0];
    let bbb_q = [4.0_f64, 5.0];
    close_rows(
        &got,
        &[
            vec![
                Some("AAA".into()),
                expected_cell(stddev(&aaa_px, true)),
                expected_cell(variance(&aaa_q, true)),
            ],
            vec![
                Some("BBB".into()),
                expected_cell(stddev(&bbb_px, true)),
                expected_cell(variance(&bbb_q, true)),
            ],
        ],
        "stddev/variance grouped",
    );

    // SAMPLE BY: 09:00 bucket has AAA {10,30} and BBB {7,9}.
    let got = text_rows(
        &engine,
        "SELECT ts, stddev(px), variance(qty) FROM v SAMPLE BY 1h ORDER BY ts",
    );
    let b1_px = [10.0_f64, 30.0, 7.0, 9.0];
    let b1_q = [1.0_f64, 2.0, 3.0, 4.0, 5.0];
    let b2_px = [40.0_f64];
    let b2_q = [6.0_f64];
    close_rows(
        &got,
        &[
            vec![
                Some("2026-01-01 09:00:00.000000".into()),
                expected_cell(stddev(&b1_px, true)),
                expected_cell(variance(&b1_q, true)),
            ],
            vec![
                Some("2026-01-01 10:00:00.000000".into()),
                expected_cell(stddev(&b2_px, true)),
                expected_cell(variance(&b2_q, true)),
            ],
        ],
        "stddev/variance SAMPLE BY",
    );

    // first/last also work inside SAMPLE BY (first/last non-NULL in the
    // bucket) — verify the 09:00 bucket explicitly.
    let got = text_rows(
        &engine,
        "SELECT ts, first(px), last(px) FROM v SAMPLE BY 1h ORDER BY ts",
    );
    assert_eq!(got.len(), 2);
    close(cell(&got[0], 1), Some("10"), "sample-by first(px)");
    close(cell(&got[0], 2), Some("9"), "sample-by last(px)");
}

// ---------------------------------------------------------------------------
// All named storage forms
// ---------------------------------------------------------------------------

#[test]
fn moments_and_ema_over_clustered_sealed_compressed_updated_data() {
    let rows = dataset(120);
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    );
    // Two daily partitions: day 0 (index / 60 == 0) and day 1.
    let order: Vec<usize> = (0..rows.len()).collect();
    for chunk in order.chunks(13) {
        let values: Vec<String> = chunk
            .iter()
            .map(|&i| {
                let r = &rows[i];
                let px = r.px.map_or_else(|| "NULL".into(), |v| v.to_string());
                let qty = r.qty.map_or_else(|| "NULL".into(), |v| v.to_string());
                format!("('{}', '{}', {}, {})", ts_text(r.ts_sec), r.sym, px, qty)
            })
            .collect();
        ok(
            &engine,
            &format!("INSERT INTO t VALUES {}", values.join(", ")),
        );
    }
    for r in rows.iter().filter(|r| r.deleted) {
        ok(
            &engine,
            &format!("DELETE FROM t WHERE ts = '{}'", ts_text(r.ts_sec)),
        );
    }

    let query = "SELECT covar_samp(qty, px), covar_pop(qty, px), corr(qty, px) FROM t";
    let before = text_rows(&engine, query);
    let ema_sql = "SELECT sym, ts, ema(px, 3) OVER (PARTITION BY sym ORDER BY ts) \
                   FROM t ORDER BY sym, ts";
    let ema_before = text_rows(&engine, ema_sql);

    // Seal + compress the first (older) day: results must be unchanged.
    ok(&engine, "SEAL TABLE t FOR DATE '2026-01-01'");
    ok(&engine, "COMPRESS TABLE t FOR DATE '2026-01-01'");
    close_rows(
        &text_rows(&engine, query),
        &before,
        "moments over clustered/sealed/compressed data",
    );
    close_rows(
        &text_rows(&engine, ema_sql),
        &ema_before,
        "ema over clustered/sealed/compressed data",
    );

    // Update a column on the still-open day, then check against a reference
    // computed from the same logical post-update dataset.
    ok(&engine, "UPDATE t SET px = px + 1 WHERE sym = 'AAA'");
    let mut updated = rows.clone();
    for r in updated.iter_mut() {
        if r.sym == "AAA" {
            if let Some(p) = r.px.as_mut() {
                *p += 1.0;
            }
        }
    }
    let lr = live(&updated);
    let (xs, ys) = pairs(&lr);
    close_rows(
        &text_rows(&engine, query),
        &[vec![
            expected_cell(cov_samp(&xs, &ys)),
            expected_cell(cov_pop(&xs, &ys)),
            expected_cell(corr(&xs, &ys)),
        ]],
        "moments over updated data",
    );

    // EMA after update: rebuild the expected sequence from live rows.
    let mut expected: Vec<Vec<Option<String>>> = Vec::new();
    for sym in ["AAA", "BBB", "CCC"] {
        let g: Vec<&Row> = lr.iter().copied().filter(|r| r.sym == sym).collect();
        let ord = ordered(&g);
        let vals: Vec<Option<f64>> = ord.iter().map(|r| r.px).collect();
        for (r, e) in ord.iter().zip(ema_ref(&vals, 3)) {
            expected.push(vec![
                Some(sym.to_string()),
                Some(format!("{}.000000", ts_text(r.ts_sec))),
                expected_cell(e),
            ]);
        }
    }
    close_rows(
        &text_rows(&engine, ema_sql),
        &expected,
        "ema over updated data",
    );

    // Reopen: compressed generation and updates survive a restart.
    drop(engine);
    let engine = Engine::open(dir.path()).expect("reopen");
    close_rows(
        &text_rows(&engine, query),
        &[vec![
            expected_cell(cov_samp(&xs, &ys)),
            expected_cell(cov_pop(&xs, &ys)),
            expected_cell(corr(&xs, &ys)),
        ]],
        "moments after reopen",
    );
}

// ---------------------------------------------------------------------------
// Edge cases and invalid arguments
// ---------------------------------------------------------------------------

#[test]
fn moments_and_ema_edge_cases() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE e (ts TIMESTAMP, px DOUBLE, qty LONG)",
    );

    // Empty table: every aggregate is NULL; an empty window yields no rows.
    let got = text_rows(
        &engine,
        "SELECT covar_samp(qty, px), covar_pop(qty, px), corr(qty, px) FROM e",
    );
    assert_eq!(got, vec![vec![None, None, None]]);
    assert!(text_rows(&engine, "SELECT ema(px, 3) OVER (ORDER BY ts) FROM e").is_empty());

    ok(
        &engine,
        "INSERT INTO e VALUES
         ('2026-01-01 00:00:00', NULL, NULL),
         ('2026-01-01 00:01:00', 5, 2)",
    );
    // All-incomplete pairs: NULL; covar_pop needs at least one pair.
    let got = text_rows(
        &engine,
        "SELECT covar_samp(qty, px), corr(qty, px) FROM e WHERE qty IS NULL",
    );
    assert_eq!(got, vec![vec![None, None]]);

    // A single complete pair: sample covariance / corr are NULL, population
    // covariance is 0.
    let got = text_rows(
        &engine,
        "SELECT covar_samp(qty, px), covar_pop(qty, px), corr(qty, px) \
         FROM e WHERE px IS NOT NULL AND qty IS NOT NULL",
    );
    close(cell(&got[0], 0), None, "single-pair covar_samp");
    close(cell(&got[0], 1), Some("0"), "single-pair covar_pop");
    close(cell(&got[0], 2), None, "single-pair corr");

    // Constant first operand: correlation is undefined (NULL).
    ok(
        &engine,
        "INSERT INTO e VALUES
         ('2026-01-01 00:02:00', 10, 7),
         ('2026-01-01 00:03:00', 20, 7)",
    );
    let got = text_rows(&engine, "SELECT corr(qty, px) FROM e WHERE px IN (10, 20)");
    assert_eq!(got, vec![vec![None]]);

    // EMA carries over NULLs; leading NULLs remain NULL. Compare against
    // the same independent reference used by the differential test.
    let got = text_rows(
        &engine,
        "SELECT ema(px, 2) OVER (ORDER BY ts) FROM e ORDER BY ts",
    );
    assert_eq!(got.len(), 4);
    let expected = ema_ref(&[None, Some(5.0), Some(10.0), Some(20.0)], 2);
    for (i, e) in expected.iter().enumerate() {
        close(cell(&got[i], 0), expected_cell(*e).as_deref(), "ema carry");
    }
    assert_eq!(cell(&got[0], 0), None, "leading NULL stays NULL");

    // Invalid argument shapes are rejected.
    for sql in [
        "SELECT covar_samp(px) FROM e",
        "SELECT corr(px) FROM e",
        "SELECT covar_samp(px, qty, px) FROM e",
        "SELECT corr(sym, px) FROM e",
        "SELECT ema(px) OVER (ORDER BY ts) FROM e",
        "SELECT ema(px, 0) OVER (ORDER BY ts) FROM e",
        "SELECT ema(px, 2) OVER (ORDER BY ts ROWS 1 PRECEDING) FROM e",
        "SELECT covar_samp(px, qty) WITHIN GROUP (ORDER BY px) FROM e",
    ] {
        assert!(engine.execute(sql).is_err(), "expected an error for {sql}");
    }
}

#[test]
fn moments_parallel_digest() {
    if std::env::var_os("MOMENTS_CHILD").is_some() {
        let rows = dataset(120);
        let engine = Engine::in_memory();
        build(&engine, &rows, true);
        let mut digest = String::from("DIGEST:");
        for row in text_rows(
            &engine,
            "SELECT sym, covar_samp(qty, px), covar_pop(qty, px), corr(qty, px) \
             FROM t GROUP BY sym ORDER BY sym",
        ) {
            for c in row {
                digest.push_str(c.as_deref().unwrap_or("NULL"));
                digest.push('|');
            }
            digest.push('\n');
        }
        println!("{digest}");
        return;
    }
    let exe = std::env::current_exe().expect("current exe");
    let mut digests = Vec::new();
    for threads in ["1", "4"] {
        let out = std::process::Command::new(&exe)
            .arg("--exact")
            .arg("moments_parallel_digest")
            .arg("--nocapture")
            .env("MOMENTS_CHILD", "1")
            .env("RAYON_NUM_THREADS", threads)
            .output()
            .expect("spawn child");
        assert!(
            out.status.success(),
            "child failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let digest = String::from_utf8_lossy(&out.stdout)
            .lines()
            .find(|l| l.starts_with("DIGEST:"))
            .expect("child digest")
            .to_string();
        digests.push(digest);
    }
    assert_eq!(digests[0], digests[1], "results differ by thread count");
}

#[test]
fn empty_group_and_cell_sanity() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE z (ts TIMESTAMP, px DOUBLE, qty LONG)",
    );
    ok(
        &engine,
        "INSERT INTO z VALUES ('2026-01-01 00:00:00', NULL, 1)",
    );
    let got = text_rows(&engine, "SELECT covar_pop(qty, px) FROM z");
    assert_eq!(got, vec![vec![None]]);
    assert_eq!(cell_as_i64(cell(&got[0], 0)), None);
}
