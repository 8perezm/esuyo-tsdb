//! Differential tests for aggregates over arithmetic expressions.
//!
//! Every "fast" query (`SUM(a*b)` etc.) is compared against the same query
//! with the argument wrapped in an identity `CAST`, which forces the
//! unchanged `eval_expr` + generic typed-kernel path. Both paths therefore
//! see identical data and identical planner result types, so any divergence
//! in NULL handling, overflow, division-by-zero, numeric scale, floating
//! rounding or type promotion shows up as a cell mismatch. Ungrouped,
//! grouped, filtered, SAMPLE BY and tombstoned shapes are covered on both
//! storage backends.

use esuyo_tsdb::{Engine, QueryResult};

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn cell_eq(a: Option<&str>, b: Option<&str>, ctx: &str) {
    match (a, b) {
        (None, None) => {}
        (Some(x), Some(y)) => match (x.parse::<f64>(), y.parse::<f64>()) {
            (Ok(x), Ok(y)) if x == y => {} // includes infinities and -0
            (Ok(x), Ok(y)) => {
                let tol = 1e-9 * (1.0 + x.abs().max(y.abs()));
                assert!((x - y).abs() <= tol, "{ctx}: {x} != {y}");
            }
            _ => assert_eq!(x, y, "{ctx}"),
        },
        _ => panic!("{ctx}: {a:?} != {b:?}"),
    }
}

fn same(engine: &Engine, fast: &str, slow: &str, label: &str) {
    let a = rows(engine, fast);
    let b = rows(engine, slow);
    assert_eq!(a.len(), b.len(), "{label}: row count ({fast} vs {slow})");
    for (i, (ra, rb)) in a.iter().zip(b.iter()).enumerate() {
        assert_eq!(ra.len(), rb.len(), "{label}: column count at row {i}");
        for (j, (ca, cb)) in ra.iter().zip(rb.iter()).enumerate() {
            cell_eq(ca.as_deref(), cb.as_deref(), &format!("{label} r{i}c{j}"));
        }
    }
}

fn build(disk: bool, interleave: bool) -> Engine {
    let engine = if disk {
        let dir = tempfile::tempdir().expect("tempdir");
        // Keep the dir alive by leaking it: the engine owns its files.
        let path = dir.path().to_path_buf();
        std::mem::forget(dir);
        Engine::open(path).expect("open")
    } else {
        Engine::in_memory()
    };
    engine
        .execute(
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, py DOUBLE, \
             qty LONG, i INTEGER, s SMALLINT, r REAL, m NUMERIC(12,4), w NUMERIC(12,4))",
        )
        .unwrap();
    // 240 rows over four daily partitions, deterministic NULL pattern and
    // no zero integer divisors.
    let mut vals = Vec::new();
    for k in 0..240usize {
        let day = k / 60;
        let sod = (k % 60) * 90;
        let ts = format!(
            "2026-01-{:02} {:02}:{:02}:{:02}",
            1 + day,
            9 + sod / 3600,
            (sod / 60) % 60,
            sod % 60
        );
        let sym = ["AAA", "BBB", "CCC"][k % 3];
        let px = if k % 11 == 0 {
            "NULL".into()
        } else {
            format!("{:.4}", 1.0 + (k % 97) as f64 / 7.0)
        };
        let py = if k % 13 == 0 {
            "NULL".into()
        } else {
            format!("{:.4}", 2.0 + (k % 53) as f64 / 3.0)
        };
        let qty = if k % 7 == 0 {
            "NULL".into()
        } else {
            ((k % 89) + 1).to_string()
        };
        let i = if k % 5 == 0 {
            "NULL".into()
        } else {
            ((k % 41) + 1).to_string()
        };
        let s = if k % 6 == 0 {
            "NULL".into()
        } else {
            ((k % 31) + 1).to_string()
        };
        let r = if k % 9 == 0 {
            "NULL".into()
        } else {
            format!("{:.2}", (k % 37) as f64 / 4.0)
        };
        let m = if k % 8 == 0 {
            "NULL".into()
        } else {
            format!("{:.4}", 1.0 + (k % 43) as f64 / 10.0)
        };
        let w = if k % 10 == 0 {
            "NULL".into()
        } else {
            format!("{:.4}", 0.5 + (k % 29) as f64 / 10.0)
        };
        vals.push(format!(
            "('{ts}', '{sym}', {px}, {py}, {qty}, {i}, {s}, {r}, {m}, {w})"
        ));
    }
    if interleave {
        // Reverse chunks so the executor sees a different scan order.
        vals.reverse();
    }
    for chunk in vals.chunks(20) {
        engine
            .execute(&format!("INSERT INTO t VALUES {}", chunk.join(", ")))
            .unwrap();
    }
    // Tombstones: delete every 17th row by its exact timestamp.
    for k in (0..240).step_by(17) {
        let day = k / 60;
        let sod = (k % 60) * 90;
        let ts = format!(
            "2026-01-{:02} {:02}:{:02}:{:02}",
            1 + day,
            9 + sod / 3600,
            (sod / 60) % 60,
            sod % 60
        );
        engine
            .execute(&format!("DELETE FROM t WHERE ts = '{ts}'"))
            .unwrap();
    }
    engine
}

/// (fast expression, identity cast forcing the old path)
const EXPRS: &[(&str, &str)] = &[
    ("px + qty", "CAST(px + qty AS DOUBLE)"),
    ("px - qty", "CAST(px - qty AS DOUBLE)"),
    ("px * qty", "CAST(px * qty AS DOUBLE)"),
    ("px / qty", "CAST(px / qty AS DOUBLE)"),
    ("-px", "CAST(-px AS DOUBLE)"),
    ("-r", "CAST(-r AS REAL)"),
    ("-m", "CAST(-m AS NUMERIC(12,4))"),
    ("r + i", "CAST(r + i AS REAL)"),
    ("i - s", "CAST(i - s AS INTEGER)"),
    ("py * px", "CAST(py * px AS DOUBLE)"),
    ("(px + qty) * 2", "CAST((px + qty) * 2 AS DOUBLE)"),
    ("-(px * qty)", "CAST(-(px * qty) AS DOUBLE)"),
    ("px / (qty + 1)", "CAST(px / (qty + 1) AS DOUBLE)"),
    ("r * 2", "CAST(r * 2 AS REAL)"),
    ("i + 1", "CAST(i + 1 AS INTEGER)"),
    ("s * i", "CAST(s * i AS BIGINT)"),
    ("-i", "CAST(-i AS INTEGER)"),
    ("m * w", "CAST(m * w AS NUMERIC(25,8))"),
    ("m + w", "CAST(m + w AS NUMERIC(13,4))"),
    ("m - w", "CAST(m - w AS NUMERIC(13,4))"),
    ("m / w", "CAST(m / w AS NUMERIC)"),
];

fn all_aggregates(engine: &Engine, label: &str) {
    for (fast, slow) in EXPRS {
        for agg in ["SUM", "AVG", "MIN", "MAX", "COUNT"] {
            let f = format!("SELECT {agg}({fast}) FROM t");
            let s = format!("SELECT {agg}({slow}) FROM t");
            same(engine, &f, &s, &format!("{label}/{agg}({fast})"));
        }
    }
}

fn grouped_shapes(engine: &Engine, label: &str) {
    for (fast, slow) in EXPRS {
        let f = format!("SELECT sym, SUM({fast}), AVG({fast}), MIN({fast}), MAX({fast}), COUNT({fast}) FROM t GROUP BY sym ORDER BY sym");
        let s = format!("SELECT sym, SUM({slow}), AVG({slow}), MIN({slow}), MAX({slow}), COUNT({slow}) FROM t GROUP BY sym ORDER BY sym");
        same(engine, &f, &s, &format!("{label}/grouped/{fast}"));
    }
    // Filtered + grouped with tombstones.
    let f = "SELECT sym, SUM(px*qty), AVG(px*qty), MIN(px-qty), MAX(px+qty), COUNT(px/qty) \
             FROM t WHERE px IS NOT NULL AND qty IS NOT NULL AND px > 2.0 \
             GROUP BY sym ORDER BY sym";
    let s = "SELECT sym, SUM(CAST(px*qty AS DOUBLE)), AVG(CAST(px*qty AS DOUBLE)), \
                    MIN(CAST(px-qty AS DOUBLE)), MAX(CAST(px+qty AS DOUBLE)), COUNT(CAST(px/qty AS DOUBLE)) \
             FROM t WHERE px IS NOT NULL AND qty IS NOT NULL AND px > 2.0 \
             GROUP BY sym ORDER BY sym";
    same(engine, f, s, &format!("{label}/filtered-grouped"));
}

fn sample_by_shape(engine: &Engine, label: &str) {
    let f = "SELECT ts, SUM(px*qty), AVG(px-qty), MIN(px+qty), MAX(px/qty), COUNT(px*qty) \
             FROM t SAMPLE BY 1h ORDER BY ts";
    let s = "SELECT ts, SUM(CAST(px*qty AS DOUBLE)), AVG(CAST(px-qty AS DOUBLE)), \
                    MIN(CAST(px+qty AS DOUBLE)), MAX(CAST(px/qty AS DOUBLE)), COUNT(CAST(px*qty AS DOUBLE)) \
             FROM t SAMPLE BY 1h ORDER BY ts";
    same(engine, f, s, &format!("{label}/sample-by"));
}

fn predicate_shape(engine: &Engine, label: &str) {
    for (op, val) in [(">", "2.0"), ("<=", "5.0"), ("=", "3.0")] {
        let f = format!("SELECT COUNT(*), SUM(px) FROM t WHERE px*qty {op} {val}");
        let s = format!("SELECT COUNT(*), SUM(px) FROM t WHERE CAST(px*qty AS DOUBLE) {op} {val}");
        same(engine, &f, &s, &format!("{label}/pred/{op}"));
        // Constant on the left.
        let f = format!("SELECT COUNT(*) FROM t WHERE {val} < px*qty");
        let s = format!("SELECT COUNT(*) FROM t WHERE {val} < CAST(px*qty AS DOUBLE)");
        same(engine, &f, &s, &format!("{label}/pred/rev/{op}"));
    }
}

#[test]
fn expr_agg_differential_both_backends() {
    for (disk, interleave) in [(false, false), (false, true), (true, false), (true, true)] {
        let engine = build(disk, interleave);
        let label = format!(
            "{}/{}",
            if disk { "disk" } else { "mem" },
            if interleave { "rev" } else { "ord" }
        );
        all_aggregates(&engine, &label);
        grouped_shapes(&engine, &label);
        sample_by_shape(&engine, &label);
        predicate_shape(&engine, &label);
    }
}

#[test]
fn expr_agg_errors_match_current_path() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE e (ts TIMESTAMP, px DOUBLE, qty LONG, i INTEGER)")
        .unwrap();
    engine
        .execute(
            "INSERT INTO e VALUES ('2026-01-01 00:00:00', 1.5, 2, 3), \
                                        ('2026-01-01 00:01:00', 2.5, 0, 4)",
        )
        .unwrap();
    // Float division by zero errors 22012 on both paths (PostgreSQL
    // semantics; qty contains a 0 row).
    let a = engine.execute("SELECT SUM(px/qty), MIN(px/qty), MAX(px/qty) FROM e");
    let b = engine.execute(
        "SELECT SUM(CAST(px/qty AS DOUBLE)), MIN(CAST(px/qty AS DOUBLE)), MAX(CAST(px/qty AS DOUBLE)) FROM e",
    );
    assert!(
        a.is_err() && b.is_err(),
        "float div0 must fail on both paths: {a:?} / {b:?}"
    );
    // Integer division by zero is an error on both paths.
    let a = engine.execute("SELECT SUM(i/0) FROM e");
    let b = engine.execute("SELECT SUM(CAST(i/0 AS BIGINT)) FROM e");
    assert!(
        a.is_err() && b.is_err(),
        "int div0 must fail on both paths: {a:?} / {b:?}"
    );
    // Unary minus over a non-null long is identical.
    same(
        &engine,
        "SELECT SUM(-i), MIN(-i), MAX(-i) FROM e",
        "SELECT SUM(CAST(-i AS BIGINT)), MIN(CAST(-i AS BIGINT)), MAX(CAST(-i AS BIGINT)) FROM e",
        "unary-minus",
    );
}

#[test]
fn expr_agg_null_and_empty() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE n (ts TIMESTAMP, px DOUBLE, qty LONG)")
        .unwrap();
    // Empty table: every aggregate is NULL except count.
    for (fast, slow) in [
        ("px * qty", "CAST(px * qty AS DOUBLE)"),
        ("px + qty", "CAST(px + qty AS DOUBLE)"),
        ("-px", "CAST(-px AS DOUBLE)"),
        ("px / (qty + 1)", "CAST(px / (qty + 1) AS DOUBLE)"),
    ] {
        let f = format!(
            "SELECT SUM({fast}), AVG({fast}), MIN({fast}), MAX({fast}), COUNT({fast}) FROM n"
        );
        let s = format!(
            "SELECT SUM({slow}), AVG({slow}), MIN({slow}), MAX({slow}), COUNT({slow}) FROM n"
        );
        same(&engine, &f, &s, &format!("empty/{fast}"));
    }
    // All-NULL rows stay all-NULL.
    engine
        .execute(
            "INSERT INTO n VALUES ('2026-01-01 00:00:00', NULL, NULL), \
                                        ('2026-01-01 00:01:00', NULL, NULL)",
        )
        .unwrap();
    same(&engine, "SELECT SUM(px*qty), AVG(px*qty), MIN(px*qty), MAX(px*qty), COUNT(px*qty) FROM n",
         "SELECT SUM(CAST(px*qty AS DOUBLE)), AVG(CAST(px*qty AS DOUBLE)), MIN(CAST(px*qty AS DOUBLE)), MAX(CAST(px*qty AS DOUBLE)), COUNT(CAST(px*qty AS DOUBLE)) FROM n",
         "all-null");
}

/// `int_col * <decimal literal>` aggregates must be byte-identical
/// (text equality, scale included) to the same aggregate over the
/// identity-CAST twin, which forces the generic exact-decimal path.
/// Covers zero/negative literals, negative scales, NULLs, extreme
/// integers and a product that overflows i128 (exact fallback).
#[test]
fn int_times_decimal_literal_exact_text_vs_generic() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE d (ts TIMESTAMP, sym SYMBOL, qty LONG, i INTEGER, s SMALLINT)")
        .unwrap();
    engine
        .execute(
            "INSERT INTO d VALUES \
             ('2026-01-01 00:00:00', 'A', 0, 0, 0), \
             ('2026-01-01 00:01:00', 'A', 1, -1, 2), \
             ('2026-01-01 00:02:00', 'B', -1, 2147483647, -32767), \
             ('2026-01-01 00:03:00', 'B', 9223372036854775807, -2147483647, 32767), \
             ('2026-01-01 00:04:00', 'C', -9223372036854775807, 7, -7), \
             ('2026-01-01 00:05:00', 'C', NULL, NULL, NULL), \
             ('2026-01-01 00:06:00', 'A', 123456789, -987654321, 12345)",
        )
        .unwrap();
    let literals = [
        "1.0",
        "0.5",
        "0.0",
        "-1.0",
        "-0.25",
        "2.50",
        "0.1",
        "1e10",
        "1e-10",
        "1000000000000000000000000000000.5",
    ];
    for lit in literals {
        for col in ["qty", "i", "s"] {
            for expr in [format!("{col} * {lit}"), format!("{lit} * {col}")] {
                for agg in ["SUM", "AVG", "MIN", "MAX", "COUNT"] {
                    let fast = format!("SELECT {agg}({expr}) FROM d");
                    let slow = format!("SELECT {agg}(CAST({expr} AS NUMERIC)) FROM d");
                    assert_eq!(
                        rows(&engine, &fast),
                        rows(&engine, &slow),
                        "exact text mismatch for {fast} vs {slow}"
                    );
                }
                let fast = format!(
                    "SELECT sym, SUM({expr}), AVG({expr}) FROM d GROUP BY sym ORDER BY sym"
                );
                let slow = format!(
                    "SELECT sym, SUM(CAST({expr} AS NUMERIC)), AVG(CAST({expr} AS NUMERIC)) \
                     FROM d GROUP BY sym ORDER BY sym"
                );
                assert_eq!(rows(&engine, &fast), rows(&engine, &slow), "grouped {fast}");
                let fast_f = format!("SELECT SUM({expr}) FROM d WHERE qty > 0");
                let slow_f = format!("SELECT SUM(CAST({expr} AS NUMERIC)) FROM d WHERE qty > 0");
                assert_eq!(
                    rows(&engine, &fast_f),
                    rows(&engine, &slow_f),
                    "filtered {fast_f}"
                );
            }
        }
    }
    // Empty input: sum/avg/min/max stay NULL, count stays 0.
    assert_eq!(
        rows(
            &engine,
            "SELECT SUM(qty * 1.0), AVG(qty * 1.0), COUNT(qty * 1.0) FROM d WHERE false"
        ),
        rows(
            &engine,
            "SELECT SUM(CAST(qty * 1.0 AS NUMERIC)), AVG(CAST(qty * 1.0 AS NUMERIC)), \
             COUNT(CAST(qty * 1.0 AS NUMERIC)) FROM d WHERE false"
        ),
    );
}
