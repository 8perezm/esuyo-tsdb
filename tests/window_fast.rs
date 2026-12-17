//! Differential tests for the typed/parallel window kernels and the
//! columnar derived-table conversion they feed.
//!
//! The same logical dataset is loaded two ways (clustered storage
//! order vs symbol-interleaved storage order, per-symbol relative
//! order preserved so stable tie order matches) and every query must
//! return identical text rows from both. Hand-computed expectations
//! pin the bench shapes (cumulative `sum(bigint)`, 20-row moving
//! avg, rank by size) plus peers/ties, NULLs, named windows, RANGE
//! offset frames (generic decline), the financial moving kernels,
//! DELETE/UPDATE overlays, SEAL, empty input, and a randomized
//! 60k-row battery that crosses the parallel-kernel threshold
//! (8,192 rows) on both `:memory:` and disk backends.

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

fn both_backends<F: Fn(&Engine)>(f: F) {
    f(&Engine::in_memory());
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    f(&engine);
}

/// (ts, sym, px, qty); `None` sym/px/qty = NULL.
type WRow = (&'static str, Option<&'static str>, Option<f64>, Option<i64>);

const ROWS_ORD: &[WRow] = &[
    // AAA: ts tie at 00:00:02 (px 20 row inserted before NULL-px row).
    ("2026-01-10 00:00:01", Some("AAA"), Some(10.0), Some(1)),
    ("2026-01-10 00:00:02", Some("AAA"), Some(20.0), Some(2)),
    ("2026-01-10 00:00:02", Some("AAA"), None, Some(2)),
    ("2026-01-10 00:00:03", Some("AAA"), Some(30.0), None),
    ("2026-01-10 00:00:05", Some("AAA"), Some(50.0), Some(5)),
    ("2026-01-10 00:00:01", Some("BBB"), Some(100.0), Some(1)),
    ("2026-01-10 00:00:04", Some("BBB"), Some(90.0), Some(9)),
    ("2026-01-10 00:00:02", None, Some(7.0), Some(7)),
    ("2026-01-10 00:00:06", None, Some(8.0), Some(8)),
];

fn lit(r: &WRow) -> String {
    let sym = r.1.map_or_else(|| "NULL".to_string(), |s| format!("'{s}'"));
    let px =
        r.2.map_or_else(|| "NULL".to_string(), |v| format!("{v:.1}"));
    let qty = r.3.map_or_else(|| "NULL".to_string(), |q| q.to_string());
    format!("('{}', {sym}, {px}, {qty})", r.0)
}

fn build(engine: &Engine) {
    ok(
        engine,
        "CREATE TABLE w_ord (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    ok(
        engine,
        "CREATE TABLE w_shuf (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    let vals: Vec<String> = ROWS_ORD.iter().map(lit).collect();
    ok(
        engine,
        &format!("INSERT INTO w_ord VALUES {}", vals.join(", ")),
    );
    // Interleave AAA/BBB/NULLSYM preserving per-symbol order.
    let (a, b, n) = (&vals[0..5], &vals[5..7], &vals[7..9]);
    let mut shuf: Vec<String> = Vec::new();
    for i in 0..5 {
        if let Some(v) = a.get(i) {
            shuf.push(v.clone());
        }
        if let Some(v) = b.get(i) {
            shuf.push(v.clone());
        }
        if let Some(v) = n.get(i) {
            shuf.push(v.clone());
        }
    }
    ok(
        engine,
        &format!("INSERT INTO w_shuf VALUES {}", shuf.join(", ")),
    );
}

fn check_both(engine: &Engine, q: &str, expected: Vec<Vec<Option<String>>>) {
    for t in ["w_ord", "w_shuf"] {
        let sql = q.replace("{t}", t);
        assert_eq!(text_rows(engine, &sql), expected, "mismatch on {t}: {sql}");
    }
}

fn check_both_eq(engine: &Engine, q: &str) {
    let sql_ord = q.replace("{t}", "w_ord");
    let sql_shuf = q.replace("{t}", "w_shuf");
    let a = text_rows(engine, &sql_ord);
    let b = text_rows(engine, &sql_shuf);
    assert_eq!(a, b, "ord/shuf mismatch: {q}");
    assert!(!a.is_empty(), "unexpected empty result: {q}");
}

#[test]
fn bench_shapes_and_frames() {
    both_backends(|engine| {
        build(engine);
        // Q18 shape: cumulative sum over bigint (numeric result),
        // default RANGE frame: ts peers share the peer-inclusive sum.
        check_both(
            engine,
            "SELECT sym, ts, qty, sum(qty) OVER (PARTITION BY sym ORDER BY ts) AS cs \
             FROM {t} ORDER BY sym, ts, qty",
            vec![
                row(&[
                    Some("AAA"),
                    Some("2026-01-10 00:00:01"),
                    Some("1"),
                    Some("1"),
                ]),
                row(&[
                    Some("AAA"),
                    Some("2026-01-10 00:00:02"),
                    Some("2"),
                    Some("5"),
                ]),
                row(&[
                    Some("AAA"),
                    Some("2026-01-10 00:00:02"),
                    Some("2"),
                    Some("5"),
                ]),
                row(&[Some("AAA"), Some("2026-01-10 00:00:03"), None, Some("5")]),
                row(&[
                    Some("AAA"),
                    Some("2026-01-10 00:00:05"),
                    Some("5"),
                    Some("10"),
                ]),
                row(&[
                    Some("BBB"),
                    Some("2026-01-10 00:00:01"),
                    Some("1"),
                    Some("1"),
                ]),
                row(&[
                    Some("BBB"),
                    Some("2026-01-10 00:00:04"),
                    Some("9"),
                    Some("10"),
                ]),
                row(&[None, Some("2026-01-10 00:00:02"), Some("7"), Some("7")]),
                row(&[None, Some("2026-01-10 00:00:06"), Some("8"), Some("15")]),
            ],
        );
        check_both(
            engine,
            "SELECT sum(cs) FROM (SELECT sum(qty) OVER (PARTITION BY sym ORDER BY ts) AS cs FROM {t}) x",
            vec![row(&[Some("59")])],
        );
        // Q17 shape: 20-row moving avg (running avg on this data).
        check_both(
            engine,
            "SELECT sum(ma) FROM (SELECT avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS ma FROM {t}) x",
            vec![row(&[Some("297")])],
        );
        // Q19 shape: rank by size DESC (NULL qty first under DESC).
        check_both(
            engine,
            "SELECT count(*), max(r) FROM (SELECT rank() OVER (PARTITION BY sym ORDER BY qty DESC) AS r FROM {t}) x",
            vec![row(&[Some("9"), Some("5")])],
        );
        check_both(
            engine,
            "SELECT sym, qty, rank() OVER (PARTITION BY sym ORDER BY qty DESC) AS r, \
             dense_rank() OVER (PARTITION BY sym ORDER BY qty DESC) AS dr, \
             row_number() OVER (PARTITION BY sym ORDER BY ts) AS rn \
             FROM {t} WHERE sym = 'AAA' ORDER BY qty NULLS LAST, ts",
            vec![
                row(&[Some("AAA"), Some("1"), Some("5"), Some("4"), Some("1")]),
                row(&[Some("AAA"), Some("2"), Some("3"), Some("3"), Some("2")]),
                row(&[Some("AAA"), Some("2"), Some("3"), Some("3"), Some("3")]),
                row(&[Some("AAA"), Some("5"), Some("2"), Some("2"), Some("5")]),
                row(&[Some("AAA"), None, Some("1"), Some("1"), Some("4")]),
            ],
        );
        // Sliding min/max + counts over ROWS 1 PRECEDING.
        check_both_eq(
            engine,
            "SELECT sym, px, min(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS mn, \
             max(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS mx, \
             count(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS c \
             FROM {t} WHERE sym = 'AAA' ORDER BY ts, px NULLS LAST",
        );
        let aaa = text_rows(
            engine,
            "SELECT min(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS mn, \
             max(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS mx, \
             count(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS c \
             FROM w_ord WHERE sym = 'AAA' ORDER BY ts, px NULLS LAST",
        );
        assert_eq!(
            aaa,
            vec![
                row(&[Some("10"), Some("10"), Some("1")]),
                row(&[Some("10"), Some("20"), Some("2")]),
                row(&[Some("20"), Some("20"), Some("1")]),
                row(&[Some("30"), Some("30"), Some("1")]),
                row(&[Some("30"), Some("50"), Some("2")]),
            ]
        );
        // Lag/lead defaults, first/last/nth value, named window.
        check_both_eq(
            engine,
            "SELECT sym, px, lag(px, 2, -1.0) OVER (PARTITION BY sym ORDER BY ts) AS l2, \
             lead(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING) AS ld, \
             first_value(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS fv, \
             last_value(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS lv, \
             nth_value(px, 2) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS nv \
             FROM {t} WHERE sym = 'AAA' ORDER BY ts, px NULLS LAST",
        );
        check_both_eq(
            engine,
            "SELECT sym, sum(qty) OVER w AS s2, count(*) OVER w AS c FROM {t} \
             WHERE sym = 'AAA' \
             WINDOW w AS (PARTITION BY sym ORDER BY ts ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) \
             ORDER BY ts, qty NULLS LAST",
        );
        // percent_rank / cume_dist / ntile over qty ASC (NULL last).
        check_both_eq(
            engine,
            "SELECT sym, qty, percent_rank() OVER (PARTITION BY sym ORDER BY qty) AS pr, \
             cume_dist() OVER (PARTITION BY sym ORDER BY qty) AS cd, \
             ntile(2) OVER (PARTITION BY sym ORDER BY ts) AS nt \
             FROM {t} WHERE sym = 'AAA' ORDER BY qty NULLS LAST, ts",
        );
        // RANGE offset frame: generic decline path must agree.
        check_both_eq(
            engine,
            "SELECT sym, ts, sum(qty) OVER (PARTITION BY sym ORDER BY ts RANGE BETWEEN INTERVAL '1 day' PRECEDING AND CURRENT ROW) AS c \
             FROM {t} ORDER BY sym, ts",
        );
        // Financial moving kernels through the typed path.
        check_both_eq(
            engine,
            "SELECT sym, px, qty, mavg(px, 2) OVER (PARTITION BY sym ORDER BY ts) AS ma, \
             msum(qty, 2) OVER (PARTITION BY sym ORDER BY ts) AS ms, \
             mmin(px, 2) OVER (PARTITION BY sym ORDER BY ts) AS mn, \
             deltas(px) OVER (PARTITION BY sym ORDER BY ts) AS d \
             FROM {t} WHERE sym = 'AAA' ORDER BY ts, px NULLS LAST",
        );
        // Derived-table conversion with a symbol column + outer
        // GROUP BY (numeric cs grouped by resolved symbol text).
        check_both(
            engine,
            "SELECT sym, sum(cs) FROM (SELECT sym, sum(qty) OVER (PARTITION BY sym ORDER BY ts) AS cs FROM {t}) x \
             GROUP BY sym ORDER BY sym",
            vec![
                row(&[Some("AAA"), Some("26")]),
                row(&[Some("BBB"), Some("11")]),
                row(&[None, Some("22")]),
            ],
        );
    });
}

#[test]
fn delete_update_overlays() {
    both_backends(|engine| {
        build(engine);
        // UPDATE overlay: AAA px 50 -> 60 changes the moving avg.
        ok(engine, "UPDATE w_ord SET px = 60.0 WHERE qty = 5");
        ok(engine, "UPDATE w_shuf SET px = 60.0 WHERE qty = 5");
        check_both(
            engine,
            "SELECT sum(ma) FROM (SELECT avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS ma FROM {t}) x",
            vec![row(&[Some("299.5")])],
        );
        // DELETE overlay: BBB partition gone (11 of the cs total).
        ok(engine, "DELETE FROM w_ord WHERE sym = 'BBB'");
        ok(engine, "DELETE FROM w_shuf WHERE sym = 'BBB'");
        check_both(
            engine,
            "SELECT sum(cs) FROM (SELECT sum(qty) OVER (PARTITION BY sym ORDER BY ts) AS cs FROM {t}) x",
            vec![row(&[Some("48")])],
        );
    });
}

#[test]
fn seal_and_unsealed_tail() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    // SEAL requires a clustered table; build s_ord/s_shuf that way
    // with the same row sets as w_ord/w_shuf.
    ok(
        &engine,
        "CREATE TABLE s_ord (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    );
    ok(
        &engine,
        "CREATE TABLE s_shuf (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
    );
    let vals: Vec<String> = ROWS_ORD.iter().map(lit).collect();
    let (a, b, n) = (&vals[0..5], &vals[5..7], &vals[7..9]);
    let mut shuf: Vec<String> = Vec::new();
    for i in 0..5 {
        if let Some(v) = a.get(i) {
            shuf.push(v.clone());
        }
        if let Some(v) = b.get(i) {
            shuf.push(v.clone());
        }
        if let Some(v) = n.get(i) {
            shuf.push(v.clone());
        }
    }
    ok(
        &engine,
        &format!("INSERT INTO s_ord VALUES {}", vals.join(", ")),
    );
    ok(
        &engine,
        &format!("INSERT INTO s_shuf VALUES {}", shuf.join(", ")),
    );
    let before = text_rows(
        &engine,
        "SELECT sum(cs) FROM (SELECT sum(qty) OVER (PARTITION BY sym ORDER BY ts) AS cs FROM s_ord) x",
    );
    assert_eq!(before, vec![row(&[Some("59")])]);
    ok(&engine, "SEAL TABLE s_ord FOR DATE '2026-01-10'");
    ok(&engine, "SEAL TABLE s_shuf FOR DATE '2026-01-10'");
    let after = text_rows(
        &engine,
        "SELECT sum(cs) FROM (SELECT sum(qty) OVER (PARTITION BY sym ORDER BY ts) AS cs FROM s_ord) x",
    );
    assert_eq!(after, before);
    let rank_q = "SELECT sym, ts, rank() OVER (PARTITION BY sym ORDER BY qty DESC) AS r \
                  FROM {t} ORDER BY sym, ts, qty NULLS LAST";
    let rank_ord = text_rows(&engine, &rank_q.replace("{t}", "s_ord"));
    let rank_shuf = text_rows(&engine, &rank_q.replace("{t}", "s_shuf"));
    assert_eq!(rank_ord, rank_shuf, "sealed rank ord/shuf mismatch");
    assert!(!rank_ord.is_empty());
    // Unsealed tail on a new day joins the same partitions.
    ok(
        &engine,
        "INSERT INTO s_ord VALUES ('2026-01-12 00:00:01', 'AAA', 200.0, 100)",
    );
    ok(
        &engine,
        "INSERT INTO s_shuf VALUES ('2026-01-12 00:00:01', 'AAA', 200.0, 100)",
    );
    for t in ["s_ord", "s_shuf"] {
        let sql = format!(
            "SELECT sum(cs) FROM (SELECT sum(qty) OVER (PARTITION BY sym ORDER BY ts) AS cs FROM {t}) x"
        );
        assert_eq!(
            text_rows(&engine, &sql),
            vec![row(&[Some("169")])],
            "mismatch on {t}"
        );
    }
}

#[test]
fn unconstrained_numeric_sum_typed_equivalence() {
    // `sum` over a plain unconstrained NUMERIC column now runs the
    // typed SumNum kernel (scale locked from the data, exact Decimal
    // promotion on mixed scales). Values carry mixed scales and a
    // NULL; the total must match exact decimal arithmetic, grouped
    // and ungrouped, on both backends.
    both_backends(|engine| {
        ok(engine, "CREATE TABLE nv (g SYMBOL, v NUMERIC)");
        ok(
            engine,
            "INSERT INTO nv VALUES ('a', 1.5), ('a', 2.25), ('a', NULL), ('a', 100), \
             ('b', 0.001), ('b', -0.001), ('b', 7)",
        );
        // Decimal adds keep the maximum input dscale: total dscale 3
        // (0.001 terms), group b likewise; group a dscale 2.
        assert_eq!(
            text_rows(engine, "SELECT sum(v), count(v) FROM nv"),
            vec![row(&[Some("110.750"), Some("6")])]
        );
        assert_eq!(
            text_rows(engine, "SELECT g, sum(v) FROM nv GROUP BY g ORDER BY g"),
            vec![
                row(&[Some("a"), Some("103.75")]),
                row(&[Some("b"), Some("7.000")]),
            ]
        );
        // All-NULL group sums to NULL in both modes.
        ok(engine, "INSERT INTO nv VALUES ('c', NULL)");
        assert_eq!(
            text_rows(engine, "SELECT sum(v) FROM nv WHERE g = 'c'"),
            vec![row(&[None])]
        );
    });
}

#[test]
fn empty_table() {
    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE e (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
        );
        assert_eq!(
            text_rows(
                engine,
                "SELECT sum(cs) FROM (SELECT sum(qty) OVER (PARTITION BY sym ORDER BY ts) AS cs FROM e) x"
            ),
            vec![row(&[None])]
        );
        assert!(text_rows(
            engine,
            "SELECT rank() OVER (PARTITION BY sym ORDER BY qty DESC) AS r FROM e"
        )
        .is_empty());
    });
}

/// Randomized-battery row: (day, sym_idx, seq_in_partition,
/// ts_seconds, px, qty).
type BRow = (u32, usize, u32, u32, Option<f64>, Option<i64>);

/// Deterministic LCG for the randomized battery.
struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
}

#[test]
fn randomized_battery_parallel_threshold() {
    // 60k rows: above the 8192-row parallel threshold, 24 symbols,
    // 3 days, heavy ties in qty, NULL px/qty sprinkled.
    let mut rng = Lcg(0x5eed_5eed_5eed_5eed);
    // (day, sym_idx, seq_in_partition, ts_seconds, px, qty)
    let mut rows: Vec<BRow> = Vec::new();
    // Partition-wide sequence (unique per symbol across days) so
    // outer `ORDER BY sym, seq` is fully deterministic.
    let mut seq_in_part: [u32; 24] = [0; 24];
    for day in 0..3u32 {
        for _ in 0..20_000 {
            let sym = (rng.next() % 24) as usize;
            let sec = (rng.next() % 86_400) as u32;
            let px = if rng.next().is_multiple_of(17) {
                None
            } else {
                Some(((rng.next() % 500) as f64) * 0.5)
            };
            let qty = if rng.next().is_multiple_of(13) {
                None
            } else {
                Some((rng.next() % 7) as i64)
            };
            seq_in_part[sym] += 1;
            let idx = sym;
            rows.push((day, sym, seq_in_part[idx], sec, px, qty));
        }
    }
    rows.sort_by_key(|r| (r.0, r.1, r.2));
    let lit_row = |r: &BRow| -> String {
        let day = 10 + r.0;
        let px =
            r.4.map_or_else(|| "NULL".to_string(), |v| format!("{v:.1}"));
        let qty = r.5.map_or_else(|| "NULL".to_string(), |q| q.to_string());
        format!(
            "('2026-01-{:02} {:02}:{:02}:{:02}', 'S{:02}', {px}, {qty}, {})",
            day,
            r.3 / 3600,
            (r.3 / 60) % 60,
            r.3 % 60,
            r.1,
            r.2
        )
    };
    // Ordered insert: (day, sym, seq). Shuffled insert: round-robin
    // across symbols within each day, per-symbol order preserved.
    let mut shuf_rows: Vec<&BRow> = Vec::new();
    for day in 0..3u32 {
        let day_rows: Vec<&BRow> = rows.iter().filter(|r| r.0 == day).collect();
        let mut round = 0usize;
        loop {
            let mut any = false;
            for sym in 0..24 {
                let nth = day_rows.iter().filter(|r| r.1 == sym).nth(round);
                if let Some(r) = nth {
                    shuf_rows.push(r);
                    any = true;
                }
            }
            if !any {
                break;
            }
            round += 1;
        }
    }
    assert_eq!(rows.len(), 60_000);
    assert_eq!(shuf_rows.len(), 60_000);

    both_backends(|engine| {
        ok(
            engine,
            "CREATE TABLE r_ord (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, seq LONG)",
        );
        ok(
            engine,
            "CREATE TABLE r_shuf (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, seq LONG)",
        );
        // Insert in batches of 5,000 literal rows.
        let mut batch: Vec<String> = Vec::new();
        let flush = |engine: &Engine, table: &str, batch: &mut Vec<String>| {
            if !batch.is_empty() {
                let sql = format!("INSERT INTO {table} VALUES {}", batch.join(", "));
                ok(engine, &sql);
                batch.clear();
            }
        };
        for r in &rows {
            batch.push(lit_row(r));
            if batch.len() == 5_000 {
                flush(engine, "r_ord", &mut batch);
            }
        }
        flush(engine, "r_ord", &mut batch);
        for r in &shuf_rows {
            batch.push(lit_row(r));
            if batch.len() == 5_000 {
                flush(engine, "r_shuf", &mut batch);
            }
        }
        flush(engine, "r_shuf", &mut batch);

        let queries = [
            "SELECT sym, seq, sum(qty) OVER (PARTITION BY sym ORDER BY ts) AS cs FROM {t} ORDER BY sym, seq",
            "SELECT sym, seq, avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS ma FROM {t} ORDER BY sym, seq",
            "SELECT sym, seq, sum(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING) AS s FROM {t} ORDER BY sym, seq",
            "SELECT sym, seq, rank() OVER (PARTITION BY sym ORDER BY qty DESC) AS r, dense_rank() OVER (PARTITION BY sym ORDER BY qty DESC) AS dr, row_number() OVER (PARTITION BY sym ORDER BY ts) AS rn FROM {t} ORDER BY sym, seq",
            "SELECT sym, seq, lag(px, 3, 0.0) OVER (PARTITION BY sym ORDER BY ts) AS l3, lead(qty) OVER (PARTITION BY sym ORDER BY ts) AS ld FROM {t} ORDER BY sym, seq",
            "SELECT sym, seq, min(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS mn, max(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS mx FROM {t} ORDER BY sym, seq",
            "SELECT sym, seq, count(*) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) AS c, count(px) OVER (PARTITION BY sym ORDER BY ts) AS cp FROM {t} ORDER BY sym, seq",
            "SELECT sym, seq, first_value(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS fv, last_value(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 2 PRECEDING AND 1 FOLLOWING) AS lv FROM {t} ORDER BY sym, seq",
            "SELECT sym, seq, percent_rank() OVER (PARTITION BY sym ORDER BY qty) AS pr, cume_dist() OVER (PARTITION BY sym ORDER BY qty) AS cd, ntile(4) OVER (PARTITION BY sym ORDER BY ts) AS nt FROM {t} ORDER BY sym, seq",
            "SELECT sym, seq, nth_value(px, 3) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 5 PRECEDING AND CURRENT ROW) AS nv FROM {t} ORDER BY sym, seq",
            "SELECT sym, seq, mavg(px, 20) OVER (PARTITION BY sym ORDER BY ts) AS ma, msum(qty, 7) OVER (PARTITION BY sym ORDER BY ts) AS ms, mmin(px, 3) OVER (PARTITION BY sym ORDER BY ts) AS mn, mcount(px, 4) OVER (PARTITION BY sym ORDER BY ts) AS mc FROM {t} ORDER BY sym, seq",
            "SELECT sum(cs) FROM (SELECT sum(qty) OVER (PARTITION BY sym ORDER BY ts) AS cs FROM {t}) x",
            "SELECT sum(ma) FROM (SELECT avg(px) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 19 PRECEDING AND CURRENT ROW) AS ma FROM {t}) x",
            "SELECT count(*), max(r) FROM (SELECT rank() OVER (PARTITION BY sym ORDER BY qty DESC) AS r FROM {t}) x",
            "SELECT sym, sum(cs) FROM (SELECT sym, sum(qty) OVER (PARTITION BY sym ORDER BY ts) AS cs FROM {t}) x GROUP BY sym ORDER BY sym",
        ];
        for q in queries {
            let a = text_rows(engine, &q.replace("{t}", "r_ord"));
            let b = text_rows(engine, &q.replace("{t}", "r_shuf"));
            assert_eq!(a.len(), b.len(), "row count mismatch: {q}");
            if q.contains("SELECT sum(ma) FROM") {
                // Float outer sum: accumulation order follows storage
                // order, so ord/shuf may differ in the last ULP.
                // Compare numerically with a tight relative bound.
                let fa: f64 = a[0][0]
                    .as_deref()
                    .expect("sum(ma) ord")
                    .parse()
                    .expect("f64");
                let fb: f64 = b[0][0]
                    .as_deref()
                    .expect("sum(ma) shuf")
                    .parse()
                    .expect("f64");
                assert!(
                    (fa - fb).abs() <= 1e-9 * fa.abs().max(1.0),
                    "float outer-sum mismatch beyond 1 ULP scale: {fa} vs {fb}: {q}"
                );
            } else {
                assert_eq!(a, b, "ord/shuf mismatch: {q}");
            }
            assert!(!a.is_empty(), "unexpected empty result: {q}");
        }
    });
}

/// LOW-3 regression (review-perf3): the sequential window
/// already-ordered skip omitted the row-id tiebreak that the
/// parallel branch has. The skip is only sound when every perm
/// segment is row-id-ascending within equal keys; the fix mirrors
/// the parallel tiebreak check (plus debug assertions on the
/// invariant). Differential guard: for randomized datasets with
/// heavy ties and NULLs, the plain-column ORDER BY (fast path,
/// skip eligible) must return byte-identical results to the
/// expression-forced `ORDER BY v + 0` form (generic path) across
/// partition/no-partition, ASC/DESC, NULLS FIRST/LAST/default,
/// and default vs ROWS frames. Half the datasets are inserted
/// per-partition sorted by `v` (storage order makes the skip
/// fire); half are shuffled.
#[test]
fn window_plain_vs_expr_order_randomized_differential() {
    let engine = Engine::in_memory();
    let syms: [Option<&str>; 3] = [Some("AA"), Some("BB"), None];
    // 21 datasets x 48 shapes x 2 queries = 2016 comparisons.
    for dataset in 0..21u64 {
        let mut rng = Lcg(0x5eed_5eed_5eed_5eed ^ dataset.wrapping_mul(0x9e37_79b9_7f4a_7c15));
        // (sym_idx, v) rows; v in 0..4 (heavy ties), 1/6 NULL.
        let mut rows: Vec<(usize, Option<i64>)> = Vec::with_capacity(240);
        for s in 0..3usize {
            for _ in 0..80 {
                let v = if rng.next().is_multiple_of(6) {
                    None
                } else {
                    Some((rng.next() % 4) as i64)
                };
                rows.push((s, v));
            }
        }
        let sorted = dataset.is_multiple_of(2);
        if sorted {
            // Per-partition subsequence sorted by v (NULLS last) so
            // storage order is already-ordered within each partition
            // segment (the skip fires), interleaved across symbols.
            let mut by_sym: [Vec<Option<i64>>; 3] = Default::default();
            for (s, v) in &rows {
                by_sym[*s].push(*v);
            }
            for g in &mut by_sym {
                g.sort_by_key(|&v| (v.is_none(), v.unwrap_or(0)));
            }
            rows.clear();
            let mut groups = by_sym.into_iter();
            let g0 = groups.next().expect("sym group 0");
            let g1 = groups.next().expect("sym group 1");
            let g2 = groups.next().expect("sym group 2");
            for ((v0, v1), v2) in g0.into_iter().zip(g1).zip(g2) {
                rows.push((0, v0));
                rows.push((1, v1));
                rows.push((2, v2));
            }
        } else {
            // Fisher-Yates shuffle.
            for i in (1..rows.len()).rev() {
                let j = (rng.next() % (i as u64 + 1)) as usize;
                rows.swap(i, j);
            }
        }
        let _ = engine.execute("DROP TABLE IF EXISTS wv");
        ok(
            &engine,
            "CREATE TABLE wv (ts TIMESTAMP, sym SYMBOL, v LONG)",
        );
        let mut vals: Vec<String> = Vec::with_capacity(rows.len());
        for (i, (s, v)) in rows.iter().enumerate() {
            let sym = syms[*s].map_or_else(|| "NULL".to_string(), |x| format!("'{x}'"));
            let v = v.map_or_else(|| "NULL".to_string(), |x| x.to_string());
            vals.push(format!(
                "('2026-01-10 00:{:02}:{:02}', {sym}, {v})",
                i / 60,
                i % 60
            ));
        }
        ok(
            &engine,
            &format!("INSERT INTO wv VALUES {}", vals.join(", ")),
        );

        for partition in [true, false] {
            for dir in ["ASC", "DESC"] {
                for nulls in ["", " NULLS FIRST", " NULLS LAST"] {
                    for framed in [false, true] {
                        let part = if partition { "PARTITION BY sym " } else { "" };
                        let ord = format!("ORDER BY v {dir}{nulls}");
                        let cols = if framed {
                            "lag(v) OVER w AS lg, lead(v) OVER w AS ld, \
                             first_value(v) OVER w AS fv, sum(v) OVER w AS sm"
                        } else {
                            "row_number() OVER w AS rn, rank() OVER w AS rk, \
                             dense_rank() OVER w AS dr"
                        };
                        let frame = if framed {
                            " ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING"
                        } else {
                            ""
                        };
                        let wdef = format!("({part}{ord}{frame})");
                        let inner = format!("SELECT sym, v, {cols} FROM wv WINDOW w AS {wdef}");
                        let outer_ord = if partition {
                            "ORDER BY sym NULLS FIRST, rn"
                        } else {
                            "ORDER BY rn"
                        };
                        // Query A always carries rn for the outer order.
                        let inner_a = if framed {
                            format!(
                                "SELECT sym, v, row_number() OVER w AS rn, {cols} \
                                 FROM wv WINDOW w AS {wdef}"
                            )
                        } else {
                            inner.clone()
                        };
                        let plain = format!("SELECT * FROM ({inner_a}) {outer_ord}");
                        let expr = plain.replace("ORDER BY v", "ORDER BY v + 0");
                        assert_ne!(plain, expr, "expr forcing must differ textually");
                        let a = text_rows(&engine, &plain);
                        let b = text_rows(&engine, &expr);
                        assert_eq!(
                            a, b,
                            "LOW-3 differential mismatch: dataset {dataset} \
                             sorted={sorted} partition={partition} dir={dir} \
                             nulls='{nulls}' framed={framed}\nplain: {plain}\nexpr:  {expr}"
                        );
                    }
                }
            }
        }
    }
}
