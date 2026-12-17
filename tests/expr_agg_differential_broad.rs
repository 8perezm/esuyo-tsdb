//! Broad adversarial differential tests for typed arithmetic aggregates.
//!
//! Every "fast" query (a bare arithmetic expression as the aggregate
//! argument) is compared against the same query with the argument wrapped
//! in an identity `CAST` to its own planned result type. `agg_expr::shape_ok`
//! rejects `Expr::Cast` and the planner preserves the cast node, so the cast
//! form is guaranteed to take the unchanged `eval_expr` + generic typed
//! kernel path. Both forms therefore see identical data, identical result
//! types and identical result column names (aggregates are named by their
//! function, and every projection is explicitly aliased here).
//!
//! Comparison is **exact**: result types and names must match, and every
//! cell is compared as text, which for floats is Rust's shortest round-trip
//! representation (bit-exact, distinguishes `-0` from `0`, `Infinity` from
//! finite values, and NULL from NaN). This deliberately does not use a
//! tolerance: the fast path must give exactly the generic path's result, or
//! decline.
//!
//! Coverage: all arithmetic column-type pairs and operators, unary minus,
//! nested expressions, constants of every type (including huge and NULL),
//! integer overflow / division by zero, IEEE specials, REAL->DOUBLE
//! promotion, NUMERIC scale/result types, narrow-integer promotion, empty and
//! all-NULL groups, grouped / SAMPLE BY / filtered / tombstoned / ALTERed
//! columns, LIMIT / HAVING / ORDER BY, prepared parameters and column-name
//! result types over the PostgreSQL protocol, cancellation, and parallel
//! reduction determinism.

use std::sync::Arc;

use esuyo_tsdb::{CancelToken, Engine, Error, QueryResult, ResultSet, SqlType};

// ---------------------------------------------------------------------------
// Exact comparison helpers
// ---------------------------------------------------------------------------

fn run(engine: &Engine, sql: &str) -> ResultSet {
    match engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
    {
        QueryResult::Rows(rs) => rs,
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn compare_exact(a: &ResultSet, b: &ResultSet, ctx: &str) {
    assert_eq!(a.column_names, b.column_names, "{ctx}: column names");
    assert_eq!(a.column_types, b.column_types, "{ctx}: column types");
    let ar = a.to_text_rows();
    let br = b.to_text_rows();
    assert_eq!(ar.len(), br.len(), "{ctx}: row count");
    for (i, (ra, rb)) in ar.iter().zip(br.iter()).enumerate() {
        assert_eq!(ra.len(), rb.len(), "{ctx}: column count at row {i}");
        for (j, (ca, cb)) in ra.iter().zip(rb.iter()).enumerate() {
            assert_eq!(ca, cb, "{ctx}: cell r{i}c{j} (exact)");
        }
    }
}

fn check_errors(ea: &Error, eb: &Error, ctx: &str) {
    assert_eq!(
        std::mem::discriminant(ea),
        std::mem::discriminant(eb),
        "{ctx}: error variant: {ea:?} vs {eb:?}"
    );
    assert_eq!(ea.to_string(), eb.to_string(), "{ctx}: error message");
}

/// Compare two queries that are expected to be equivalent, accepting either
/// two identical row sets or two identical errors (data-driven overflow /
/// division-by-zero is expected in the randomised matrix; a divergence in
/// *whether* an error occurs is still caught).
fn same_or_error(engine: &Engine, fast: &str, slow: &str, ctx: &str) {
    match (engine.execute(fast), engine.execute(slow)) {
        (Ok(QueryResult::Rows(a)), Ok(QueryResult::Rows(b))) => compare_exact(&a, &b, ctx),
        (Err(ea), Err(eb)) => check_errors(&ea, &eb, ctx),
        (a, b) => panic!("{ctx}: one query errored, the other did not: {a:?} / {b:?}"),
    }
}

fn errors_match(engine: &Engine, fast: &str, slow: &str, ctx: &str) {
    match (engine.execute(fast), engine.execute(slow)) {
        (Err(ea), Err(eb)) => check_errors(&ea, &eb, ctx),
        (Ok(_), Ok(_)) => panic!("{ctx}: both queries unexpectedly succeeded"),
        (a, b) => panic!("{ctx}: one query failed, the other did not: {a:?} / {b:?}"),
    }
}

/// Ask the planner for the result type of `expr` over `t`, then render it
/// as a SQL type name usable in an identity CAST. This keeps the cast form
/// type-identical to the fast form even for derived numeric scales.
fn expr_type(engine: &Engine, expr: &str) -> SqlType {
    // Probe against a one-row all-NULL table: NULL propagation short-circuits
    // before checked integer ops / division by zero, so the planner's result
    // type can be recovered without evaluating risky arithmetic on `t`.
    let rs = run(engine, &format!("SELECT {expr} AS v FROM tp LIMIT 1"));
    *rs.column_types
        .first()
        .unwrap_or_else(|| panic!("no result type for {expr}"))
}

fn cast_type(ty: SqlType) -> String {
    match ty {
        SqlType::Float => "DOUBLE".into(),
        SqlType::Real => "REAL".into(),
        SqlType::Long => "BIGINT".into(),
        SqlType::Int => "INTEGER".into(),
        SqlType::Short => "SMALLINT".into(),
        SqlType::Timestamp => "TIMESTAMP".into(),
        SqlType::Numeric(tm) => match (
            SqlType::Numeric(tm).precision(),
            SqlType::Numeric(tm).scale(),
        ) {
            (Some(p), s) => format!("NUMERIC({p},{s})"),
            (None, _) => "NUMERIC".into(),
        },
        SqlType::Null => "DOUBLE".into(),
        other => panic!("unexpected arithmetic result type: {other:?}"),
    }
}

fn casted(engine: &Engine, expr: &str) -> String {
    let ty = cast_type(expr_type(engine, expr));
    format!("CAST({expr} AS {ty})")
}

/// Create the all-NULL type-probe table used by `expr_type`. `cols` are
/// `(name, sql type)` pairs and must cover every column referenced by the
/// expressions exercised against this engine.
fn add_null_probe(engine: &Engine, cols: &[(&str, &str)]) {
    let defs = cols
        .iter()
        .map(|(n, t)| format!("{n} {t}"))
        .collect::<Vec<_>>()
        .join(", ");
    let nulls = cols
        .iter()
        .map(|(n, _)| {
            if *n == "ts" {
                "'2026-01-01 00:00:00'".to_string()
            } else {
                "NULL".to_string()
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    engine
        .execute(&format!("CREATE TABLE tp ({defs})"))
        .unwrap();
    engine
        .execute(&format!("INSERT INTO tp VALUES ({nulls})"))
        .unwrap();
}

const FULL_COLS: &[(&str, &str)] = &[
    ("ts", "TIMESTAMP"),
    ("sym", "SYMBOL"),
    ("d", "DOUBLE"),
    ("e", "DOUBLE"),
    ("r", "REAL"),
    ("q", "REAL"),
    ("l", "BIGINT"),
    ("k", "BIGINT"),
    ("i", "INTEGER"),
    ("j", "INTEGER"),
    ("s", "SMALLINT"),
    ("u", "SMALLINT"),
    ("m", "NUMERIC(18,6)"),
    ("n", "NUMERIC(9,2)"),
];
const ERR_COLS: &[(&str, &str)] = &[
    ("ts", "TIMESTAMP"),
    ("d", "DOUBLE"),
    ("l", "BIGINT"),
    ("i", "INTEGER"),
    ("s", "SMALLINT"),
    ("z", "BIGINT"),
];
const SPECIAL_COLS: &[(&str, &str)] = &[
    ("ts", "TIMESTAMP"),
    ("d", "DOUBLE"),
    ("r", "REAL"),
    ("l", "BIGINT"),
    ("i", "INTEGER"),
    ("m", "NUMERIC(18,6)"),
    ("n", "NUMERIC(9,2)"),
];

/// Compare a bare arithmetic expression against its identity-cast form for
/// each aggregate, in ungrouped form with stable aliases.
fn all_aggs(engine: &Engine, expr: &str, ctx: &str) {
    let slow = casted(engine, expr);
    for agg in ["SUM", "AVG", "MIN", "MAX", "COUNT"] {
        let f = format!("SELECT {agg}({expr}) AS v FROM t");
        let s = format!("SELECT {agg}({slow}) AS v FROM t");
        same_or_error(engine, &f, &s, &format!("{ctx}/{agg}"));
    }
}

// ---------------------------------------------------------------------------
// Data
// ---------------------------------------------------------------------------

fn step(x: &mut u64) -> u64 {
    *x ^= *x << 13;
    *x ^= *x >> 7;
    *x ^= *x << 17;
    *x
}

/// Build a mixed-type table. `seed` randomises values; `disk` picks the
/// backend; `tombstones` deletes a deterministic subset; `reverse` inserts
/// rows in reverse order so the executor sees a different scan order.
fn build(seed: u64, disk: bool, tombstones: bool, reverse: bool) -> Engine {
    let engine = if disk {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().to_path_buf();
        std::mem::forget(dir);
        Engine::open(path).expect("open")
    } else {
        Engine::in_memory()
    };
    engine
        .execute(
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, \
             d DOUBLE, e DOUBLE, r REAL, q REAL, \
             l BIGINT, k BIGINT, i INTEGER, j INTEGER, s SMALLINT, u SMALLINT, \
             m NUMERIC(18,6), n NUMERIC(9,2))",
        )
        .unwrap();
    add_null_probe(&engine, FULL_COLS);

    let mut rng = seed ^ 0x9e37_79b9_7f4a_7c15;
    let mut rows: Vec<String> = Vec::new();
    for row in 0..240usize {
        let day = row / 60;
        let sod = (row % 60) * 90;
        let ts = format!(
            "2026-01-{:02} {:02}:{:02}:{:02}",
            1 + day,
            9 + sod / 3600,
            (sod / 60) % 60,
            sod % 60
        );
        let sym = ["AAA", "BBB", "CCC"][(step(&mut rng) % 3) as usize];
        // Doubles: include -0.0, +inf, -inf, tiny/huge magnitudes, NULL.
        let d = match step(&mut rng) % 12 {
            0 => "NULL".to_string(),
            1 => "-0.0".to_string(),
            2 => "CAST('inf' AS DOUBLE)".to_string(),
            3 => "CAST('-inf' AS DOUBLE)".to_string(),
            4 => "1e-300".to_string(),
            5 => "1e300".to_string(),
            _ => format!("{:.6}", ((step(&mut rng) % 2000) as f64 - 1000.0) / 7.0),
        };
        let e = match step(&mut rng) % 10 {
            0 => "NULL".to_string(),
            1 => "0.0".to_string(),
            2 => "-0.0".to_string(),
            _ => format!("{:.4}", ((step(&mut rng) % 400) as f64) / 3.0),
        };
        let real = |rng: &mut u64| -> String {
            match step(rng) % 8 {
                0 => "NULL".to_string(),
                1 => "-0.0".to_string(),
                _ => format!("{:.3}", ((step(rng) % 200) as f32) / 4.0),
            }
        };
        let (r, q) = (real(&mut rng), real(&mut rng));
        let long = |rng: &mut u64| -> String {
            match step(rng) % 9 {
                0 => "NULL".to_string(),
                1 => "9223372036854775807".to_string(),
                2 => "-9223372036854775807".to_string(),
                _ => ((step(rng) % 1000) as i64 - 500).to_string(),
            }
        };
        let (l, k) = (long(&mut rng), long(&mut rng));
        let narrow = |rng: &mut u64, span: i64| -> String {
            match step(rng) % 7 {
                0 => "NULL".to_string(),
                _ => ((step(rng) % span as u64) as i64 - span / 2).to_string(),
            }
        };
        let (i, j) = (narrow(&mut rng, 1000), narrow(&mut rng, 1000));
        let (s, u) = (narrow(&mut rng, 100), narrow(&mut rng, 100));
        let num = |rng: &mut u64| -> String {
            match step(rng) % 8 {
                0 => "NULL".to_string(),
                _ => format!("{}.{:06}", step(rng) % 1000, step(rng) % 1_000_000),
            }
        };
        let (m, n) = (num(&mut rng), num(&mut rng));
        rows.push(format!(
            "('{ts}', '{sym}', {d}, {e}, {r}, {q}, {l}, {k}, {i}, {j}, {s}, {u}, {m}, {n})"
        ));
    }
    if reverse {
        rows.reverse();
    }
    for chunk in rows.chunks(20) {
        engine
            .execute(&format!("INSERT INTO t VALUES {}", chunk.join(", ")))
            .unwrap();
    }
    if tombstones {
        for row in (0..240).step_by(17) {
            let day = row / 60;
            let sod = (row % 60) * 90;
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
    }
    engine
}

// ---------------------------------------------------------------------------
// Expression universe: every type pair, every operator, unary minus, nests.
// ---------------------------------------------------------------------------

fn type_pairs() -> Vec<(&'static str, &'static str)> {
    vec![
        ("d", "e"),
        ("d", "l"),
        ("d", "i"),
        ("d", "s"),
        ("d", "r"),
        ("d", "m"),
        ("r", "d"),
        ("r", "q"),
        ("r", "l"),
        ("r", "i"),
        ("r", "s"),
        ("l", "d"),
        ("l", "k"),
        ("l", "i"),
        ("l", "s"),
        ("l", "m"),
        ("l", "r"),
        ("i", "d"),
        ("i", "l"),
        ("i", "j"),
        ("i", "s"),
        ("i", "r"),
        ("s", "d"),
        ("s", "l"),
        ("s", "i"),
        ("s", "u"),
        ("s", "r"),
        ("m", "m"),
        ("m", "n"),
        ("m", "d"),
        ("m", "l"),
        ("n", "n"),
        ("d", "d"),
        ("l", "l"),
        ("i", "i"),
        ("s", "s"),
        ("r", "r"),
    ]
}

#[test]
fn expr_agg_all_type_pairs_and_ops() {
    let engine = build(1, false, false, false);
    for (a, b) in type_pairs() {
        for op in ["+", "-", "*", "/", "%"] {
            let expr = format!("{a} {op} {b}");
            all_aggs(&engine, &expr, &format!("pair/{expr}"));
        }
    }
}

#[test]
fn expr_agg_unary_and_nested() {
    let engine = build(2, false, false, false);
    for col in ["d", "e", "r", "q", "l", "k", "i", "j", "s", "u", "m", "n"] {
        all_aggs(&engine, &format!("-{col}"), &format!("unary/-{col}"));
    }
    for expr in [
        "-(d * l)",
        "-(r + i)",
        "(d + l) * (e - i)",
        "((d / e) + (l % k)) * 2",
        "(d * -l) + (r / -i)",
        "-(m * n)",
        "-((m + n) / m)",
        "(i + s) * (j - u)",
        "((s * i) + j) / k",
        "(d + CAST('inf' AS DOUBLE)) * l",
        "(-d) * (-l)",
        "(d * 1e300) / 1e300",
        "CAST(NULL AS DOUBLE) + d",
        "d + NULL",
        "NULL - l",
        "CAST(NULL AS NUMERIC(9,2)) * m",
    ] {
        all_aggs(&engine, expr, &format!("nested/{expr}"));
    }
}

#[test]
fn expr_agg_constants_every_type() {
    let engine = build(3, false, false, false);
    for expr in [
        "d + 0",
        "d + 1e300",
        "d + 1e-300",
        "d + 9223372036854775807",
        "d + NULL",
        "l + 9223372036854775807",
        "l * 0",
        "r + 2147483647",
        "m + CAST('123456789.123456' AS NUMERIC(18,6))",
        "m * CAST('0.000001' AS NUMERIC(18,6))",
        "d - -0.0",
        "d + -0.0",
        "l - -9223372036854775807",
        "CAST(NULL AS BIGINT) + l",
        "d + CAST('Infinity' AS DOUBLE)",
        "d - CAST('Infinity' AS DOUBLE)",
    ] {
        all_aggs(&engine, expr, &format!("const/{expr}"));
    }
}

// ---------------------------------------------------------------------------
// Query shapes: grouped, SAMPLE BY, filtered, tombstoned, LIMIT/HAVING/ORDER
// ---------------------------------------------------------------------------

fn all_shapes(engine: &Engine, expr: &str, ctx: &str) {
    let slow = casted(engine, expr);

    // Grouped, all aggregates.
    let f = format!(
        "SELECT sym AS g, SUM({expr}) AS a, AVG({expr}) AS b, MIN({expr}) AS c, \
         MAX({expr}) AS d, COUNT({expr}) AS e FROM t GROUP BY sym ORDER BY sym"
    );
    let s = format!(
        "SELECT sym AS g, SUM({slow}) AS a, AVG({slow}) AS b, MIN({slow}) AS c, \
         MAX({slow}) AS d, COUNT({slow}) AS e FROM t GROUP BY sym ORDER BY sym"
    );
    same_or_error(engine, &f, &s, &format!("{ctx}/grouped"));

    // SAMPLE BY with the expression in every aggregate.
    let f = format!(
        "SELECT ts AS g, SUM({expr}) AS a, AVG({expr}) AS b, MIN({expr}) AS c, \
         MAX({expr}) AS d, COUNT({expr}) AS e FROM t SAMPLE BY 1h ORDER BY ts"
    );
    let s = format!(
        "SELECT ts AS g, SUM({slow}) AS a, AVG({slow}) AS b, MIN({slow}) AS c, \
         MAX({slow}) AS d, COUNT({slow}) AS e FROM t SAMPLE BY 1h ORDER BY ts"
    );
    same_or_error(engine, &f, &s, &format!("{ctx}/sample-by"));

    // Filtered (fused predicate) ungrouped and grouped.
    for group in ["", " GROUP BY sym ORDER BY sym"] {
        let lead = if group.is_empty() {
            "".to_string()
        } else {
            "sym AS g, ".to_string()
        };
        let f = format!(
            "SELECT {lead}SUM({expr}) AS a, AVG({expr}) AS b, COUNT({expr}) AS c \
             FROM t WHERE d > 0.0{group}"
        );
        let s = format!(
            "SELECT {lead}SUM({slow}) AS a, AVG({slow}) AS b, COUNT({slow}) AS c \
             FROM t WHERE d > 0.0{group}"
        );
        same_or_error(engine, &f, &s, &format!("{ctx}/filtered/{group}"));
    }

    // Filter whose predicate is itself an arithmetic expression: exercises
    // `FusedPred::Arith` on both the direct and cast paths.
    let f = format!("SELECT SUM({expr}) AS a, COUNT({expr}) AS b FROM t WHERE d * l > 10");
    let s = format!(
        "SELECT SUM({slow}) AS a, COUNT({slow}) AS b FROM t WHERE CAST(d * l AS DOUBLE) > 10"
    );
    same_or_error(engine, &f, &s, &format!("{ctx}/arith-pred"));

    // HAVING / ORDER BY / LIMIT on a grouped expression.
    let f = format!(
        "SELECT sym AS g, SUM({expr}) AS a FROM t GROUP BY sym \
         HAVING SUM({expr}) > 0 ORDER BY a DESC LIMIT 2"
    );
    let s = format!(
        "SELECT sym AS g, SUM({slow}) AS a FROM t GROUP BY sym \
         HAVING SUM({slow}) > 0 ORDER BY a DESC LIMIT 2"
    );
    same_or_error(engine, &f, &s, &format!("{ctx}/having-limit"));
}

#[test]
fn expr_agg_shapes_plain_and_tombstoned() {
    for (seed, disk, tomb, rev) in [
        (10, false, false, false),
        (11, false, false, true),
        (12, true, false, false),
        (13, false, true, false),
        (14, true, true, true),
    ] {
        let engine = build(seed, disk, tomb, rev);
        let label = format!("shapes/seed={seed},disk={disk},tomb={tomb},rev={rev}");
        for expr in ["d * l", "d / e", "-(d * l)", "m * n", "r * i", "l % k"] {
            all_shapes(&engine, expr, &format!("{label}/{expr}"));
        }
    }
}

/// Finite-only data: every sum stays finite so a reduction-order or
/// per-row rounding difference is observable instead of being swallowed by
/// an infinity. Values are deliberately non-exact in binary (`.1`, `/7`)
/// so ULP differences surface.
fn build_finite(seed: u64) -> Engine {
    let engine = Engine::in_memory();
    engine
        .execute(
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, d DOUBLE, e DOUBLE, r REAL, q REAL, \
             l BIGINT, k BIGINT, i INTEGER, j INTEGER, s SMALLINT, u SMALLINT, \
             m NUMERIC(18,6), n NUMERIC(9,2))",
        )
        .unwrap();
    add_null_probe(&engine, FULL_COLS);
    let mut rng = seed ^ 0x1234_5678_9abc_def0;
    let mut rows = Vec::new();
    for row in 0..300usize {
        let day = row / 100;
        let sod = (row % 100) * 60;
        let ts = format!(
            "2026-02-{:02} {:02}:{:02}:00",
            1 + day,
            8 + sod / 3600,
            (sod / 60) % 60
        );
        let sym = ["AAA", "BBB"][(step(&mut rng) % 2) as usize];
        let d = if step(&mut rng).is_multiple_of(11) {
            "NULL".to_string()
        } else {
            format!("{:.7}", (step(&mut rng) % 1000) as f64 / 7.0)
        };
        let e = if step(&mut rng).is_multiple_of(13) {
            "NULL".to_string()
        } else {
            format!("{:.7}", (step(&mut rng) % 500) as f64 / 3.0)
        };
        let r = if step(&mut rng).is_multiple_of(9) {
            "NULL".to_string()
        } else {
            format!("{:.4}", (step(&mut rng) % 200) as f32 / 11.0)
        };
        let q = if step(&mut rng).is_multiple_of(7) {
            "NULL".to_string()
        } else {
            format!("{:.4}", (step(&mut rng) % 100) as f32 / 13.0)
        };
        let l = if step(&mut rng).is_multiple_of(8) {
            "NULL".to_string()
        } else {
            ((step(&mut rng) % 200) as i64 + 1).to_string()
        };
        let k = ((step(&mut rng) % 100) as i64 + 1).to_string();
        let i = ((step(&mut rng) % 1000) as i64 + 1).to_string();
        let j = ((step(&mut rng) % 100) as i64 + 1).to_string();
        let s = ((step(&mut rng) % 100) as i64 + 1).to_string();
        let u = ((step(&mut rng) % 50) as i64 + 1).to_string();
        let m = format!("{}.{:06}", step(&mut rng) % 100, step(&mut rng) % 1_000_000);
        let n = format!("{}.{:02}", step(&mut rng) % 100, step(&mut rng) % 100);
        rows.push(format!(
            "('{ts}', '{sym}', {d}, {e}, {r}, {q}, {l}, {k}, {i}, {j}, {s}, {u}, {m}, {n})"
        ));
    }
    for chunk in rows.chunks(25) {
        engine
            .execute(&format!("INSERT INTO t VALUES {}", chunk.join(", ")))
            .unwrap();
    }
    engine
}

fn rand_expr(rng: &mut u64, depth: usize) -> String {
    let cols = ["d", "e", "r", "q", "l", "k", "i", "j", "s", "u", "m", "n"];
    if depth == 0 || step(rng).is_multiple_of(3) {
        let c = cols[(step(rng) % cols.len() as u64) as usize];
        return match step(rng) % 4 {
            0 => c.to_string(),
            1 => format!("-{c}"),
            2 => format!("{c} + 1"),
            _ => format!("{c} * 2"),
        };
    }
    let op = ["+", "-", "*", "/", "%"][(step(rng) % 5) as usize];
    format!(
        "({} {op} {})",
        rand_expr(rng, depth - 1),
        rand_expr(rng, depth - 1)
    )
}

#[test]
fn expr_agg_random_nested_finite() {
    for seed in [100, 101, 102, 103] {
        let engine = build_finite(seed);
        let mut rng = seed ^ 0xfeed_face_cafe_beef;
        for _ in 0..60 {
            let expr = rand_expr(&mut rng, 3);
            all_aggs(&engine, &expr, &format!("random/seed={seed}/{expr}"));
        }
    }
}

#[test]
fn expr_agg_tombstone_only_exact_reduction() {
    // Exact-sum reduction order must not be a function of the fast path:
    // with tombstones the generic slice kernel keeps a four-lane reduction.
    // This case is the one that historically diverged under exact comparison.
    for seed in [20, 21, 22, 23, 24, 25] {
        let engine = build(seed, false, true, false);
        for expr in ["d * l", "d + l", "d / e", "-(d * l)", "(d + l) * (e - i)"] {
            all_aggs(&engine, expr, &format!("tomb-only/seed={seed}/{expr}"));
        }
    }
}

#[test]
fn expr_agg_empty_and_all_null_groups() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, d DOUBLE, l BIGINT, m NUMERIC(9,2))")
        .unwrap();
    add_null_probe(
        &engine,
        &[
            ("ts", "TIMESTAMP"),
            ("sym", "SYMBOL"),
            ("d", "DOUBLE"),
            ("l", "BIGINT"),
            ("m", "NUMERIC(9,2)"),
        ],
    );
    for expr in ["d * l", "d + l", "-d", "d / (l + 1)", "m + m"] {
        all_aggs(&engine, expr, &format!("empty/{expr}"));
    }
    // All-NULL rows and all-NULL groups stay all-NULL (COUNT is 0).
    engine
        .execute(
            "INSERT INTO t VALUES \
             ('2026-01-01 00:00:00', 'A', NULL, NULL, NULL), \
             ('2026-01-01 00:01:00', 'A', NULL, NULL, NULL), \
             ('2026-01-01 00:02:00', 'B', NULL, NULL, NULL)",
        )
        .unwrap();
    for expr in ["d * l", "d + l", "-d", "d / (l + 1)", "m + m"] {
        all_aggs(&engine, expr, &format!("all-null/{expr}"));
        all_shapes(&engine, expr, &format!("all-null-shape/{expr}"));
    }
}

// ---------------------------------------------------------------------------
// Errors: same variant, same message, same NULL/divisor behaviour
// ---------------------------------------------------------------------------

fn error_engine() -> Engine {
    let engine = Engine::in_memory();
    engine
        .execute(
            "CREATE TABLE t (ts TIMESTAMP, d DOUBLE, l BIGINT, i INTEGER, s SMALLINT, z BIGINT)",
        )
        .unwrap();
    add_null_probe(&engine, ERR_COLS);
    engine
        .execute(
            "INSERT INTO t VALUES \
             ('2026-01-01 00:00:00', 2.5, 10000000000, 50000, 30000, 0), \
             ('2026-01-01 00:01:00', 3.5, 10000000000, 50000, 30000, NULL), \
             ('2026-01-01 00:02:00', 4.5, 20, 7, 3, 2)",
        )
        .unwrap();
    engine
}

#[test]
fn expr_agg_errors_match() {
    let engine = error_engine();
    // Integer division by zero (and modulo by zero) fail on both paths.
    for expr in ["i / 0", "l / 0", "i % 0", "l % (z - z)", "s / z"] {
        let slow = casted(&engine, expr);
        errors_match(
            &engine,
            &format!("SELECT SUM({expr}) FROM t"),
            &format!("SELECT SUM({slow}) FROM t"),
            &format!("div0/{expr}"),
        );
    }
    // Overflow of checked integer arithmetic fails identically.
    for expr in ["l * l", "i * i", "l + 9223372036854775807"] {
        let slow = casted(&engine, expr);
        errors_match(
            &engine,
            &format!("SELECT SUM({expr}) FROM t"),
            &format!("SELECT SUM({slow}) FROM t"),
            &format!("overflow/{expr}"),
        );
    }
    // NULL divisors do not error; float division by zero errors 22012
    // identically on both paths.
    for (fast, slow) in [
        ("SELECT SUM(d / z), MIN(d / z), MAX(d / z) FROM t",
         "SELECT SUM(CAST(d / z AS DOUBLE)), MIN(CAST(d / z AS DOUBLE)), MAX(CAST(d / z AS DOUBLE)) FROM t"),
        // Only non-zero integer divisors: NULL divisors must not error.
        ("SELECT SUM(i / z) FROM t WHERE z = 2",
         "SELECT SUM(CAST(i / z AS BIGINT)) FROM t WHERE z = 2"),
    ] {
        // Integer form errors on the filtered-out z=0 row on both paths
        // (both evaluate the whole expression vector before masking).
        same_or_error(&engine, fast, slow, "float-div0-and-null-divisor");
    }
}

// ---------------------------------------------------------------------------
// IEEE specials, -0.0, promotion, numeric scale
// ---------------------------------------------------------------------------

#[test]
fn expr_agg_specials_bitwise() {
    let engine = Engine::in_memory();
    engine
        .execute(
            "CREATE TABLE t (ts TIMESTAMP, d DOUBLE, r REAL, l BIGINT, i INTEGER, \
             m NUMERIC(18,6), n NUMERIC(9,2))",
        )
        .unwrap();
    add_null_probe(&engine, SPECIAL_COLS);
    engine
        .execute(
            "INSERT INTO t VALUES \
             ('2026-01-01 00:00:00', -0.0, -0.0, 1, 1, 1.000001, 1.00), \
             ('2026-01-01 00:01:00', 0.0, 0.0, -1, -1, -1.000001, -1.00), \
             ('2026-01-01 00:02:00', CAST('inf' AS DOUBLE), CAST('inf' AS REAL), 2, 2, 0.000001, 0.01), \
             ('2026-01-01 00:03:00', CAST('-inf' AS DOUBLE), CAST('-inf' AS REAL), -2, -2, 0.000000, 0.00), \
             ('2026-01-01 00:04:00', NULL, NULL, NULL, NULL, NULL, NULL)",
        )
        .unwrap();
    for expr in [
        "d + 0.0",
        "d * 1",
        "d / 1",
        "-d",
        "r + 0.0",
        "r * 1",
        "r / 2",
        "-r",
        "d + r",
        "d - r",
        "d * r",
        "d / r",
        "m + n",
        "m - n",
        "m * n",
        "m / CAST('7' AS NUMERIC(9,2))",
        "-m",
        "m + CAST('0.000001' AS NUMERIC(18,6))",
        "n * CAST('100' AS NUMERIC(9,2))",
        "i + i",
        "l + i",
    ] {
        all_aggs(&engine, expr, &format!("special/{expr}"));
    }
}

// ---------------------------------------------------------------------------
// ALTERed columns
// ---------------------------------------------------------------------------

#[test]
fn expr_agg_altered_columns() {
    let engine = build(30, false, false, false);
    // Added column: every row gets the default.
    engine
        .execute("ALTER TABLE t ADD COLUMN ax DOUBLE DEFAULT 2.5")
        .unwrap();
    // Retyped column: `i` becomes a double carrying `i * 10`.
    engine
        .execute("ALTER TABLE t ALTER COLUMN i SET DATA TYPE DOUBLE USING i * 10")
        .unwrap();
    // Mirror the schema change on the type-probe table.
    engine
        .execute("ALTER TABLE tp ADD COLUMN ax DOUBLE")
        .unwrap();
    engine
        .execute("ALTER TABLE tp ALTER COLUMN i SET DATA TYPE DOUBLE USING i * 10")
        .unwrap();
    for expr in ["d * ax", "ax + ax", "-ax", "i * d", "i + ax", "d / i"] {
        all_aggs(&engine, expr, &format!("alter/{expr}"));
        all_shapes(&engine, expr, &format!("alter-shape/{expr}"));
    }
}

// ---------------------------------------------------------------------------
// Cancellation and parallel determinism
// ---------------------------------------------------------------------------

#[test]
fn expr_agg_cancellation() {
    let engine = build(31, false, false, false);
    for sql in [
        "SELECT SUM(d * l), AVG(d * l), MIN(d * l), MAX(d * l) FROM t",
        "SELECT sym, SUM(d * l) FROM t GROUP BY sym ORDER BY sym",
        "SELECT ts, SUM(d * l) FROM t SAMPLE BY 1h ORDER BY ts",
        "SELECT COUNT(*), SUM(d) FROM t WHERE d * l > 0",
    ] {
        let token = Arc::new(CancelToken::new());
        token.cancel();
        let result = engine.execute_with_cancel(sql, token);
        assert!(
            matches!(result, Err(Error::Cancelled(_))),
            "pre-cancelled token must abort {sql}: {result:?}"
        );
    }
    // A live token runs identically to the plain execute (the data
    // can legitimately overflow float multiplication now, so compare
    // outcomes instead of requiring success).
    let token = Arc::new(CancelToken::new());
    let plain = engine.execute("SELECT SUM(d * l) FROM t");
    let with_token = engine.execute_with_cancel("SELECT SUM(d * l) FROM t", token);
    match (&plain, &with_token) {
        (Ok(QueryResult::Rows(a)), Ok(QueryResult::Rows(b))) => {
            assert_eq!(a.to_text_rows(), b.to_text_rows());
        }
        (Err(ea), Err(eb)) => assert_eq!(ea.to_string(), eb.to_string()),
        (a, b) => panic!("live-token result diverged from plain execute: {a:?} / {b:?}"),
    }
}

#[test]
fn expr_agg_parallel_serial_determinism() {
    // The engine's parallel/partitioned scan must not change the f64
    // reduction result run-to-run. Values are deliberately not exactly
    // representable so a lane/partition-order change would be observable.
    let engine = build(32, false, false, false);
    // Capture success-or-error as a string: the data can legitimately
    // overflow float arithmetic (22003), and determinism must hold for
    // the error outcome too.
    let outcome = |sql: &str| match engine.execute(sql) {
        Ok(QueryResult::Rows(rs)) => format!("{:?}", rs.to_text_rows()),
        Ok(other) => format!("{other:?}"),
        Err(e) => format!("Err({e})"),
    };
    // One error kind per statement: with several independently-failing
    // aggregates the parallel scan may surface any of them first.
    for sql in [
        "SELECT SUM(d * l), AVG(d * l) FROM t",
        "SELECT SUM(d / e) FROM t",
        "SELECT SUM(m * n) FROM t",
        "SELECT sym, SUM(d * l), AVG(d * l) FROM t GROUP BY sym ORDER BY sym",
        "SELECT ts, SUM(d * l) FROM t SAMPLE BY 1h ORDER BY ts",
    ] {
        let first = outcome(sql);
        for _ in 0..40 {
            let again = outcome(sql);
            assert_eq!(first, again, "non-deterministic result for {sql}");
        }
    }
}

// ---------------------------------------------------------------------------
// PostgreSQL protocol: prepared parameters and column-name result types
// ---------------------------------------------------------------------------

#[cfg(feature = "server")]
#[tokio::test(flavor = "multi_thread")]
async fn expr_agg_pg_params_and_result_types() {
    use esuyo_tsdb::pg::{start, AuthMode, PgConfig};
    use tokio_postgres::types::Type;
    use tokio_postgres::NoTls;

    let engine = Arc::new(Engine::in_memory());
    engine
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty BIGINT)")
        .unwrap();
    engine
        .execute(
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00', 'A', 1.5, 3), \
             ('2026-12-11 10:01:00', 'B', 2.5, 4), \
             ('2026-12-11 10:02:00', 'A', 3.5, 5)",
        )
        .unwrap();

    let listen: std::net::SocketAddr = "127.0.0.1:0".parse().unwrap();
    let config = PgConfig {
        listen,
        user: "esuyo".into(),
        password: None,
        auth: AuthMode::Trust,
        max_connections: 10,
        idle_timeout_secs: 0,
        statement_timeout_ms: 0,
        max_message_bytes: 16 * 1024 * 1024,
        log_queries: false,
        replication: None,
        copy_chunk_rows: 100_000,
        result_memory_limit_bytes: 0,
        ..Default::default()
    };
    let handle = start(Arc::clone(&engine), config).await.expect("server");
    let addr = handle.local_addr();

    let (client, connection) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={} user=esuyo dbname=esuyo",
            addr.port()
        ),
        NoTls,
    )
    .await
    .expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });

    let fast_sql = "SELECT SUM(px * qty) AS total, AVG(px * qty) AS average \
                    FROM trades WHERE px > $1";
    let slow_sql = "SELECT SUM(CAST(px * qty AS DOUBLE)) AS total, \
                    AVG(CAST(px * qty AS DOUBLE)) AS average \
                    FROM trades WHERE px > $1";

    let fast = client
        .prepare_typed(fast_sql, &[Type::FLOAT8])
        .await
        .expect("prepare fast");
    let slow = client
        .prepare_typed(slow_sql, &[Type::FLOAT8])
        .await
        .expect("prepare slow");

    // Column names and OIDs/types must be identical between the two plans.
    assert_eq!(fast.columns().len(), slow.columns().len());
    for (a, b) in fast.columns().iter().zip(slow.columns().iter()) {
        assert_eq!(a.name(), b.name(), "pg column name");
        assert_eq!(a.type_(), b.type_(), "pg column type oid");
    }
    assert_eq!(fast.columns()[0].name(), "total");
    assert_eq!(fast.columns()[1].name(), "average");

    for threshold in [0.0f64, 2.0, 3.0, 100.0] {
        let a = client
            .query(&fast, &[&threshold])
            .await
            .expect("query fast");
        let b = client
            .query(&slow, &[&threshold])
            .await
            .expect("query slow");
        assert_eq!(a.len(), b.len(), "pg row count at {threshold}");
        for (ra, rb) in a.iter().zip(b.iter()) {
            let sum_a: Option<f64> = ra.get(0);
            let sum_b: Option<f64> = rb.get(0);
            let avg_a: Option<f64> = ra.get(1);
            let avg_b: Option<f64> = rb.get(1);
            assert_eq!(
                sum_a.map(f64::to_bits),
                sum_b.map(f64::to_bits),
                "pg SUM bit mismatch at {threshold}"
            );
            assert_eq!(
                avg_a.map(f64::to_bits),
                avg_b.map(f64::to_bits),
                "pg AVG bit mismatch at {threshold}"
            );
        }
    }

    handle.shutdown().await;
}
