//! Phase 2b + Phase 3 benchmark driver (adds SAMPLE BY, LATEST ON,
//! ASOF JOIN, moving-average window, and attributes on/off selective
//! queries).
//!
//! Usage: `cargo run --release --example bench -- [rows]`
//!   * no argument  -> 50,000,000 trades rows
//!   * `--quick`    -> 1,000,000 trades rows
//!   * `[rows]`     -> that many trades rows
//!
//! Builds a `trades` table (1000 symbols) and a `wide` table with
//! 1,000,000 distinct symbols for the high-cardinality group-by case,
//! then times a fixed set of queries plus a naive regenerated-loop
//! baseline, printing a markdown table.

use std::time::Instant;

use esuyo_tsdb::*;

/// xorshift64* step, shared by ingest and the naive baseline so both
/// see the identical value sequence.
fn step(x: &mut u64) -> u64 {
    *x ^= *x << 13;
    *x ^= *x >> 7;
    *x ^= *x << 17;
    *x
}

fn cpu_label() -> String {
    std::env::var("PROCESSOR_IDENTIFIER").unwrap_or_else(|_| "unknown CPU".to_string())
}

/// Time one SQL query; returns (seconds, result row count).
fn timed(engine: &Engine, sql: &str) -> (f64, usize) {
    // One warmup run (page/cache warmup), then the timed run.
    let _ = engine.execute(sql).unwrap();
    let t0 = Instant::now();
    let r = engine.execute(sql).unwrap();
    let dt = t0.elapsed().as_secs_f64();
    let n = match &r {
        QueryResult::Rows(rs) => rs.row_count(),
        _ => 0,
    };
    (dt, n)
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let quick = args.iter().any(|a| a == "--quick");
    let rows: usize = if quick {
        1_000_000
    } else if let Some(arg) = args.iter().find(|a| !a.starts_with("--")) {
        arg.parse().expect("rows argument must be a number")
    } else {
        50_000_000
    };

    let threads = rayon::current_num_threads();
    println!("# esuyo-tsdb benchmark");
    println!();
    println!("- trades rows: {rows}");
    println!("- quick mode: {quick}");
    println!("- CPU: {}", cpu_label());
    println!("- rayon threads: {threads}");
    println!();

    let dir = std::env::temp_dir().join(format!("esuyo_bench_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Database::open(&dir).unwrap();

    // ---- build trades -------------------------------------------------------
    let t_ingest = Instant::now();
    let mut trades = db
        .create_table(
            "trades",
            vec![
                ColumnDef::new("ts", ColumnType::Timestamp).unwrap(),
                ColumnDef::new("sym", ColumnType::Symbol).unwrap(),
                ColumnDef::new("px", ColumnType::Float).unwrap(),
                ColumnDef::new("qty", ColumnType::Long).unwrap(),
            ],
        )
        .unwrap();
    let syms: Vec<u32> = (0..1000)
        .map(|i| db.intern_symbol(&format!("S{i:04}")).unwrap())
        .collect();
    let day = Date::new(2026, 12, 11).unwrap();
    let base: i64 = 1_796_947_200_000_000_000;
    let chunk = 1_000_000usize;
    let mut x: u64 = 88172645463325252;
    let mut done = 0usize;
    while done < rows {
        let n = chunk.min(rows - done);
        let mut ts = Vec::with_capacity(n);
        let mut sy = Vec::with_capacity(n);
        let mut px = Vec::with_capacity(n);
        let mut q = Vec::with_capacity(n);
        for i in 0..n {
            let v = step(&mut x);
            ts.push(base + (done + i) as i64 * 1000);
            sy.push(syms[(v % 1000) as usize]);
            px.push((v % 100000) as f64 / 100.0);
            q.push((v % 1000) as i64);
        }
        trades
            .append(
                day,
                Batch::new(vec![
                    ColumnData::Timestamp(ts),
                    ColumnData::Symbol(sy),
                    ColumnData::Float(px),
                    ColumnData::Long(q),
                ]),
            )
            .unwrap();
        done += n;
    }
    trades.flush().unwrap();

    // ---- build dim (join partner) --------------------------------------------
    let mut dim = db
        .create_table(
            "dim",
            vec![
                ColumnDef::new("sym", ColumnType::Symbol).unwrap(),
                ColumnDef::new("mult", ColumnType::Float).unwrap(),
            ],
        )
        .unwrap();
    dim.append(
        day,
        Batch::new(vec![
            ColumnData::Symbol(syms.clone()),
            ColumnData::Float((0..1000).map(|i| 1.0 + (i % 7) as f64 * 0.5).collect()),
        ]),
    )
    .unwrap();
    dim.flush().unwrap();

    // ---- build quotes (ASOF JOIN partner, 1/10 the trades rate) ----------------
    let mut quotes = db
        .create_table(
            "quotes",
            vec![
                ColumnDef::new("ts", ColumnType::Timestamp).unwrap(),
                ColumnDef::new("sym", ColumnType::Symbol).unwrap(),
                ColumnDef::new("px", ColumnType::Float).unwrap(),
                ColumnDef::new("qty", ColumnType::Long).unwrap(),
            ],
        )
        .unwrap();
    {
        let n_quotes = (rows / 10).max(1_000);
        let mut xq: u64 = 1442695040888963407;
        let mut qts = Vec::with_capacity(n_quotes);
        let mut qsy = Vec::with_capacity(n_quotes);
        let mut qpx = Vec::with_capacity(n_quotes);
        let mut qq = Vec::with_capacity(n_quotes);
        for i in 0..n_quotes {
            let v = step(&mut xq);
            qts.push(base + (i as i64) * 10_000);
            qsy.push(syms[(v % 1000) as usize]);
            qpx.push((v % 100000) as f64 / 100.0);
            qq.push((v % 1000) as i64);
        }
        quotes
            .append(
                day,
                Batch::new(vec![
                    ColumnData::Timestamp(qts),
                    ColumnData::Symbol(qsy),
                    ColumnData::Float(qpx),
                    ColumnData::Long(qq),
                ]),
            )
            .unwrap();
    }
    quotes.flush().unwrap();

    // ---- build wide: 1M distinct symbols --------------------------------------
    let wide_rows = 1_000_000usize;
    let mut wide = db
        .create_table(
            "wide",
            vec![
                ColumnDef::new("ts", ColumnType::Timestamp).unwrap(),
                ColumnDef::new("sym", ColumnType::Symbol).unwrap(),
                ColumnDef::new("px", ColumnType::Float).unwrap(),
            ],
        )
        .unwrap();
    {
        let mut xs = Vec::with_capacity(wide_rows);
        let mut ys = Vec::with_capacity(wide_rows);
        let mut ps = Vec::with_capacity(wide_rows);
        for i in 0..wide_rows {
            xs.push(base + i as i64 * 1000);
            ys.push(db.intern_symbol(&format!("W{i:07}")).unwrap());
            ps.push((i % 1000) as f64);
        }
        wide.append(
            day,
            Batch::new(vec![
                ColumnData::Timestamp(xs),
                ColumnData::Symbol(ys),
                ColumnData::Float(ps),
            ]),
        )
        .unwrap();
    }
    wide.flush().unwrap();
    db.flush().unwrap();
    let ingest_secs = t_ingest.elapsed().as_secs_f64();

    let engine = Engine::open(&dir).unwrap();

    // ---- naive baseline: regenerated sequence + plain sum loop ---------------
    let t0 = Instant::now();
    let mut nx: u64 = 88172645463325252;
    let mut naive_sum = 0.0f64;
    for _ in 0..rows {
        naive_sum += (step(&mut nx) % 100000) as f64 / 100.0;
    }
    let naive_secs = t0.elapsed().as_secs_f64();
    std::hint::black_box(naive_sum);

    // GB/s helper: bytes scanned = bytes-per-row * rows scanned.
    let gb =
        |bytes_per_row: f64, scanned: usize, secs: f64| bytes_per_row * scanned as f64 / secs / 1e9;

    // (label, sql, rows scanned, bytes-per-row scanned)
    let mut benches: Vec<(&str, &str, usize, f64)> = vec![
        ("sum(px) full scan", "SELECT SUM(px) FROM trades", rows, 8.0),
        (
            "sum(px) where sym = 'S0042'",
            "SELECT SUM(px) FROM trades WHERE sym = 'S0042'",
            rows,
            12.0,
        ),
        (
            "sum(qty) where px > 500",
            "SELECT SUM(qty) FROM trades WHERE px > 500.0",
            rows,
            16.0,
        ),
        (
            "group by sym (1k groups)",
            "SELECT sym, SUM(px), COUNT(*) FROM trades GROUP BY sym",
            rows,
            12.0,
        ),
        (
            "join dim on sym + sum(px*mult)",
            "SELECT SUM(t.px * d.mult) FROM trades t JOIN dim d ON t.sym = d.sym",
            rows,
            12.0,
        ),
        (
            "join dim on sym + count(*)",
            "SELECT COUNT(*) FROM trades t JOIN dim d ON t.sym = d.sym",
            rows,
            4.0,
        ),
        (
            "join dim on sym + sum(px)",
            "SELECT SUM(t.px) FROM trades t JOIN dim d ON t.sym = d.sym",
            rows,
            12.0,
        ),
        (
            "join dim on sym + group by mult",
            "SELECT d.mult, SUM(t.px), COUNT(*) FROM trades t JOIN dim d ON t.sym = d.sym GROUP BY d.mult",
            rows,
            12.0,
        ),
        (
            "left join dim on sym + count(d.sym)",
            "SELECT COUNT(d.sym) FROM trades t LEFT JOIN dim d ON t.sym = d.sym",
            rows,
            4.0,
        ),
        (
            "group by sym (1M groups)",
            "SELECT sym, COUNT(*) FROM wide GROUP BY sym",
            wide_rows,
            4.0,
        ),
        (
            "sample by 1m avg,count",
            "SELECT ts, sym, AVG(px), COUNT(*) FROM trades SAMPLE BY 1m",
            rows,
            12.0,
        ),
        (
            "latest on ts partition by sym",
            "SELECT sym, ts, px FROM trades LATEST ON ts PARTITION BY sym",
            rows,
            12.0,
        ),
        (
            "asof join trades->quotes count",
            "SELECT COUNT(*) FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym)",
            rows,
            12.0,
        ),
        (
            "asof join + sum(q.px)",
            "SELECT SUM(q.px) FROM trades t ASOF JOIN quotes q ON (t.sym = q.sym)",
            rows,
            20.0,
        ),
        (
            "selective sym + ts range (attrs)",
            "SELECT SUM(px) FROM trades WHERE sym = 'S0042' AND ts >= '2026-12-11 00:00:00' AND ts < '2026-12-11 00:01:00'",
            rows,
            12.0,
        ),
    ];
    // The moving-average window materialises one output row per input
    // row; only include it at sizes where that stays reasonable.
    if rows <= 2_000_000 {
        benches.push((
            "moving avg window (100 rows)",
            "SELECT sym, ts, AVG(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 99 PRECEDING AND CURRENT ROW) AS ma FROM trades",
            rows,
            12.0,
        ));
    }

    println!("ingest: {ingest_secs:.1} s for {rows} trades rows + {wide_rows} wide rows");
    println!();
    println!("| benchmark | rows | time (ms) | Mrows/s | GB/s | result rows |");
    println!("|---|---:|---:|---:|---:|---:|");

    let mut sum_secs = f64::NAN;
    let mut join_secs: Vec<(&str, f64)> = Vec::new();
    for (label, sql, scanned, bpr) in &benches {
        let (secs, nres) = timed(&engine, sql);
        if label.starts_with("sum(px) full") {
            sum_secs = secs;
        }
        if label.contains("join") {
            join_secs.push((label, secs));
        }
        println!(
            "| {label} | {scanned} | {:.1} | {:.1} | {:.2} | {nres} |",
            secs * 1e3,
            *scanned as f64 / secs / 1e6,
            gb(*bpr, *scanned, secs)
        );
    }
    println!(
        "| naive regen+sum loop (baseline) | {rows} | {:.1} | {:.1} | {:.2} | - |",
        naive_secs * 1e3,
        rows as f64 / naive_secs / 1e6,
        gb(8.0, rows, naive_secs)
    );
    println!();
    println!(
        "overhead sum(px) vs naive: {:.2}x  (engine {:.1} ms, naive {:.1} ms)",
        sum_secs / naive_secs,
        sum_secs * 1e3,
        naive_secs * 1e3
    );
    for (label, secs) in &join_secs {
        println!(
            "ratio {label} vs sum(px) full scan: {:.2}x  ({:.1} ms vs {:.1} ms)",
            secs / sum_secs,
            secs * 1e3,
            sum_secs * 1e3
        );
    }
    // Selective query with attributes on vs off (same data, same root).
    {
        let selective = "SELECT SUM(px) FROM trades WHERE sym = 'S0042' \
                         AND ts >= '2026-12-11 00:00:00' AND ts < '2026-12-11 00:01:00'";
        let plain = Engine::open_with_options(
            &dir,
            EngineOptions {
                use_attributes: false,
                partition_cache_capacity: 128,
                replication: None,
                ..Default::default()
            },
        )
        .unwrap();
        let time_stats = |e: &Engine| -> (f64, u64, u64, u64) {
            let _ = e.execute(selective).unwrap();
            let t0 = Instant::now();
            let (_, stats) = e.execute_with_stats(selective).unwrap();
            (
                t0.elapsed().as_secs_f64(),
                stats.rows_scanned,
                stats.rows_skipped_by_ts_search,
                stats.rows_skipped_by_group_index,
            )
        };
        let (secs_attrs, scanned_attrs, skip_ts_attrs, skip_grp_attrs) = time_stats(&engine);
        let (secs_plain, scanned_plain, skip_ts_plain, skip_grp_plain) = time_stats(&plain);
        println!();
        println!(
            "selective `WHERE sym = 'S0042' AND ts in [00:00, 00:01)` (trades rows = {rows}):"
        );
        println!(
            "  attributes on : {:.1} ms, rows_scanned={scanned_attrs}, skipped_by_ts_search={skip_ts_attrs}, skipped_by_group_index={skip_grp_attrs}, {:.2}x vs plain scan",
            secs_attrs * 1e3,
            secs_attrs / sum_secs
        );
        println!(
            "  attributes off: {:.1} ms, rows_scanned={scanned_plain}, skipped_by_ts_search={skip_ts_plain}, skipped_by_group_index={skip_grp_plain}, {:.2}x vs plain scan",
            secs_plain * 1e3,
            secs_plain / sum_secs
        );
        println!(
            "  attributes speedup: {:.2}x",
            secs_plain / secs_attrs.max(1e-9)
        );
        // Timestamp-window-only selective query: the sorted attribute
        // narrows by binary search with no index-build cost.
        let windowed = "SELECT SUM(px) FROM trades \
                        WHERE ts >= '2026-12-11 00:00:00' AND ts < '2026-12-11 00:00:00.010000'";
        let time_window = |e: &Engine| -> (f64, u64, u64) {
            let _ = e.execute(windowed).unwrap();
            let t0 = Instant::now();
            let (_, stats) = e.execute_with_stats(windowed).unwrap();
            (
                t0.elapsed().as_secs_f64(),
                stats.rows_scanned,
                stats.rows_skipped_by_ts_search,
            )
        };
        let (w_attrs, w_scanned_attrs, w_skip_attrs) = time_window(&engine);
        let (w_plain, w_scanned_plain, w_skip_plain) = time_window(&plain);
        println!("ts-window `WHERE ts in [00:00:00, 00:00:00.01)` (1% of span):");
        println!(
            "  attributes on : {:.1} ms, rows_scanned={w_scanned_attrs}, skipped_by_ts_search={w_skip_attrs}, {:.2}x vs plain scan",
            w_attrs * 1e3,
            w_attrs / sum_secs
        );
        println!(
            "  attributes off: {:.1} ms, rows_scanned={w_scanned_plain}, skipped_by_ts_search={w_skip_plain}, {:.2}x vs plain scan",
            w_plain * 1e3,
            w_plain / sum_secs
        );
        println!(
            "  ts-window attributes speedup: {:.2}x",
            w_plain / w_attrs.max(1e-9)
        );
    }
    println!("queries:");
    for (_, sql, _, _) in &benches {
        println!("- `{sql}`");
    }
    println!("- naive baseline: xorshift-regenerated px sequence summed in a plain loop");
    println!();
    println!("note: timings are single timed runs after one warmup run, on disk-backed tables.");

    let _ = std::fs::remove_dir_all(&dir);
}
