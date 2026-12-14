//! Release-mode performance gate for the typed weighted aggregates.
//!
//! Run explicitly (heavy: generates tens of millions of rows):
//!   cargo test --release --all-features --test financial_perf -- \
//!       --ignored --nocapture
//!
//! Dataset size is configurable with `FIN_PERF_DAYS` / `FIN_PERF_ROWS`
//! (defaults: 4 days x 5,000,000 rows = 20M rows). The gate asserts
//! `vwap(px, qty)` is within 1.2x of `sum(px*qty)/sum(qty)`, and that
//! `sum(px*qty)` (streaming typed arithmetic) is within 2x of `sum(px)`.
//! It prints every pre-existing aggregate kernel's timing so a >3%
//! regression is visible.

#![allow(dead_code)]

include!("../examples/bench_1b.rs");

use std::path::PathBuf;

fn text(e: &Engine, sql: &str) -> String {
    match e.execute(sql).unwrap_or_else(|err| panic!("{sql}: {err}")) {
        QueryResult::Rows(rs) => rs
            .to_text_rows()
            .into_iter()
            .flatten()
            .flatten()
            .collect::<Vec<_>>()
            .join(","),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

/// Best of `reps` cold-ish executions; the first run primes the plan/IO
/// caches and is discarded.
fn timed(e: &Engine, sql: &str, reps: usize) -> f64 {
    let _ = e.execute(sql).unwrap();
    let mut best = f64::INFINITY;
    for _ in 0..reps {
        let t = Instant::now();
        let _ = e.execute(sql).unwrap();
        best = best.min(t.elapsed().as_secs_f64());
    }
    best
}

#[test]
#[ignore = "heavy release-only performance gate; run with --ignored"]
fn vwap_typed_kernel_perf_gate() {
    let days: usize = std::env::var("FIN_PERF_DAYS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(4);
    let rows: usize = std::env::var("FIN_PERF_ROWS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(5_000_000);
    let root =
        std::env::temp_dir().join(format!("fin-perf-{}-{}x{}", std::process::id(), days, rows));
    let root_s = root.to_string_lossy().into_owned();
    let gen_args: Vec<String> = vec![
        "gen".into(),
        root_s.clone(),
        "--days".into(),
        days.to_string(),
        "--rows-per-day".into(),
        rows.to_string(),
        "--quotes-per-day".into(),
        "0".into(),
        "--chunk".into(),
        "1_000_000".into(),
    ];
    let t_gen = Instant::now();
    gen(&gen_args);
    let gen_secs = t_gen.elapsed().as_secs_f64();
    let engine = Engine::open(PathBuf::from(&root)).expect("open generated db");

    let queries = [
        ("vwap", "SELECT vwap(px, qty) FROM trades"),
        ("expr", "SELECT sum(px*qty)/sum(qty) FROM trades"),
        ("expr_sum", "SELECT sum(px*qty) FROM trades"),
        ("sum_px", "SELECT sum(px) FROM trades"),
        ("sum_qty", "SELECT sum(qty) FROM trades"),
        ("avg_px", "SELECT avg(px) FROM trades"),
        ("min_px", "SELECT min(px) FROM trades"),
        ("max_px", "SELECT max(px) FROM trades"),
        ("count", "SELECT count(*) FROM trades"),
        ("wsum", "SELECT weighted_sum(qty, px) FROM trades"),
        (
            "wavg_grouped",
            "SELECT sym, wavg(qty, px) FROM trades GROUP BY sym",
        ),
    ];
    let mut times: Vec<(String, f64)> = Vec::new();
    for (name, sql) in queries {
        let secs = timed(&engine, sql, 3);
        println!("FIN_PERF {name} {secs:.6}");
        times.push((name.to_string(), secs));
    }
    let get = |name: &str| -> f64 {
        times
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, t)| *t)
            .unwrap_or(f64::NAN)
    };
    let t_vwap = get("vwap");
    let t_expr = get("expr");
    let t_sum_px = get("sum_px");
    let t_expr_sum = get("expr_sum");
    let ratio = t_vwap / t_expr;
    let expr_vs_sum = t_expr / t_sum_px;
    let expr_sum_vs_sum = t_expr_sum / t_sum_px;
    println!(
        "FIN_PERF_DETAIL rows={} gen_secs={:.3} vwap/expr={:.4} expr/sum_px={:.4} sum_expr/sum_px={:.4}",
        days * rows,
        gen_secs,
        ratio,
        expr_vs_sum,
        expr_sum_vs_sum
    );

    // The typed kernel must not be more than 20% slower than the
    // hand-written expression on the same dataset.
    assert!(
        ratio <= 1.2,
        "vwap {t_vwap:.6}s vs expression {t_expr:.6}s (ratio {ratio:.3} > 1.2)"
    );
    // Gate: SUM(px*qty) (the streaming typed-arithmetic kernel) stays
    // within 2x of SUM(px). Everything else is reported so a >3%
    // regression in the pre-existing kernels is visible.
    assert!(
        expr_sum_vs_sum <= 2.0,
        "sum(px*qty) {t_expr_sum:.6}s vs sum(px) {t_sum_px:.6}s (ratio {expr_sum_vs_sum:.3} > 2.0)"
    );
    // Sanity: the expression itself is reported relative to sum(px).
    assert!(expr_vs_sum.is_finite() && expr_vs_sum > 0.0);
    // Correctness spot-check: vwap and the expression agree numerically.
    let a: f64 = text(&engine, queries[0].1).parse().unwrap();
    let b: f64 = text(&engine, queries[1].1).parse().unwrap();
    assert!(
        (a - b).abs() <= 1e-8 * (1.0 + a.abs().max(b.abs())),
        "vwap {a} != expression {b}"
    );
}
