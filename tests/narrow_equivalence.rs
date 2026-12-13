//! SMALLINT, INTEGER and REAL columns must answer every query exactly as
//! BIGINT and DOUBLE PRECISION columns holding the same values do. The
//! narrow types have their own storage width, so a reader without an arm
//! for them tends to skip rows silently rather than fail.

use esuyo_tsdb::{Engine, QueryResult};

const ROWS: usize = 240;

/// Every value is small and a multiple of 0.25, so it is exact in all of
/// the types compared and sums do not depend on the float width.
fn values(i: usize) -> String {
    let sym = ["AAA", "BBB", "CCC"][i % 3];
    let a = if i.is_multiple_of(11) {
        "NULL".to_string()
    } else {
        ((i % 7) as i64 - 3).to_string()
    };
    let b = if i.is_multiple_of(13) {
        "NULL".to_string()
    } else {
        ((i % 5) * 4).to_string()
    };
    let c = if i.is_multiple_of(17) {
        "NULL".to_string()
    } else {
        format!("{:.2}", (i % 9) as f64 * 0.25 - 1.0)
    };
    let day = 11 + i / (ROWS / 2);
    let minute = i % (ROWS / 2);
    format!(
        "('2026-12-{day:02} {:02}:{:02}:00', '{sym}', {a}, {b}, {c})",
        9 + minute / 60,
        minute % 60
    )
}

fn load(engine: &Engine, name: &str, a: &str, b: &str, c: &str, cluster: &str) {
    for table in [name.to_string(), format!("{name}_r")] {
        engine
            .execute(&format!(
                "CREATE TABLE {table} (ts TIMESTAMP, sym SYMBOL, a {a}, b {b}, c {c}){cluster}"
            ))
            .expect("create");
    }
    let rows: Vec<String> = (0..ROWS).map(values).collect();
    engine
        .execute(&format!("INSERT INTO {name} VALUES {}", rows.join(", ")))
        .expect("insert");
    // A smaller right side with repeated keys.
    let right: Vec<String> = (0..ROWS).step_by(6).map(values).collect();
    engine
        .execute(&format!("INSERT INTO {name}_r VALUES {}", right.join(", ")))
        .expect("insert right");
}

/// `$t` is the table and `$r` its join partner. Queries without ORDER BY
/// are compared as multisets.
const QUERIES: &[&str] = &[
    "SELECT * FROM $t ORDER BY ts",
    "SELECT ts, a FROM $t WHERE a = 2 ORDER BY ts",
    "SELECT ts, b FROM $t WHERE a > 0 AND b <= 8 ORDER BY ts",
    "SELECT ts, c FROM $t WHERE c >= 0.25 ORDER BY ts",
    "SELECT ts FROM $t WHERE a IN (1, 2, 3) ORDER BY ts",
    "SELECT ts FROM $t WHERE a BETWEEN -1 AND 1 ORDER BY ts",
    "SELECT ts FROM $t WHERE a IS NULL OR c IS NULL ORDER BY ts",
    "SELECT ts FROM $t WHERE NOT (a = 1) ORDER BY ts",
    "SELECT ts FROM $t WHERE a <> b ORDER BY ts",
    "SELECT ts FROM $t WHERE a + b > 5 AND c * 2 < 1 ORDER BY ts",
    "SELECT ts FROM $t WHERE sym = 'BBB' AND a < 0 ORDER BY ts",
    "SELECT ts, a + b, b - a, a * b, -a, abs(a), c * 2 FROM $t ORDER BY ts",
    "SELECT ts, coalesce(a, 0), CASE WHEN a > 0 THEN b ELSE a END FROM $t ORDER BY ts",
    "SELECT count(*), count(a), count(b), count(c), sum(a), sum(b), sum(c) FROM $t",
    "SELECT min(a), max(a), min(b), max(b), min(c), max(c), avg(a), avg(b), avg(c) FROM $t",
    "SELECT first(a), last(b), first(c), last(c) FROM $t",
    "SELECT sym, sum(a), max(b), avg(c), first(a), last(c) FROM $t GROUP BY sym ORDER BY sym",
    "SELECT a, count(*), sum(b), avg(c) FROM $t GROUP BY a ORDER BY a",
    "SELECT b, c, count(*) FROM $t GROUP BY b, c",
    "SELECT sym, a, count(*) FROM $t GROUP BY sym, a",
    "SELECT c, sum(a) FROM $t WHERE b > 0 GROUP BY c",
    "SELECT DISTINCT a FROM $t",
    "SELECT ts, a FROM $t ORDER BY a, ts LIMIT 15",
    "SELECT ts, c FROM $t ORDER BY c DESC, ts LIMIT 15",
    "SELECT ts, sym, sum(a), avg(c), max(b) FROM $t SAMPLE BY 1h ORDER BY ts, sym",
    "SELECT ts, count(a), min(c) FROM $t WHERE a > -2 SAMPLE BY 30m ORDER BY ts",
    "SELECT * FROM $t LATEST ON ts PARTITION BY sym",
    "SELECT ts, sym, a, c FROM $t WHERE a > 0 LATEST ON ts PARTITION BY sym",
    "SELECT ts, sum(a) OVER (PARTITION BY sym ORDER BY ts) FROM $t ORDER BY ts",
    "SELECT ts, avg(c) OVER (PARTITION BY sym ORDER BY ts ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) FROM $t ORDER BY ts",
    "SELECT ts, lag(a) OVER (PARTITION BY sym ORDER BY ts), lead(c) OVER (PARTITION BY sym ORDER BY ts) FROM $t ORDER BY ts",
    "SELECT ts, row_number() OVER (ORDER BY a, ts) FROM $t ORDER BY ts",
    "SELECT ts, max(b) OVER (PARTITION BY a ORDER BY ts) FROM $t ORDER BY ts",
    "SELECT count(*), sum($r.b) FROM $t JOIN $r ON $t.a = $r.a",
    "SELECT $t.ts, $r.ts, $t.a FROM $t JOIN $r ON $t.a = $r.a",
    "SELECT $t.ts, $r.ts FROM $t LEFT JOIN $r ON $t.a = $r.a",
    "SELECT $t.ts, $r.ts FROM $t JOIN $r ON $t.b = $r.b AND $t.sym = $r.sym",
    "SELECT $t.ts, $r.ts FROM $t JOIN $r ON $t.c = $r.c",
    "SELECT $t.ts, $r.ts FROM $t JOIN $r ON $t.a = $r.b",
    "SELECT count(*) FROM $r JOIN $t ON $r.a = $t.a",
    "SELECT $t.a, count(*), sum($r.c) FROM $t JOIN $r ON $t.a = $r.a GROUP BY $t.a",
    "SELECT $t.ts, $r.ts, $r.a, $r.c FROM $t ASOF JOIN $r ON $t.sym = $r.sym ORDER BY $t.ts",
    "SELECT sum($r.a), sum($r.b), sum($r.c) FROM $t ASOF JOIN $r ON $t.sym = $r.sym",
    "SELECT $t.ts, $r.ts FROM $t ASOF JOIN $r ON $t.a = $r.a ORDER BY $t.ts",
];

fn answer(engine: &Engine, query: &str, table: &str) -> Result<Vec<String>, String> {
    let sql = query
        .replace("$t", table)
        .replace("$r", &format!("{table}_r"));
    match engine.execute(&sql) {
        Ok(QueryResult::Rows(rs)) => {
            let mut rows: Vec<String> = rs.rows().iter().map(|r| format!("{r:?}")).collect();
            if !query.contains(" ORDER BY ") {
                rows.sort();
            }
            Ok(rows)
        }
        Ok(other) => Err(format!("not rows: {other:?}")),
        Err(e) => Err(e.to_string().replace(table, "T")),
    }
}

fn check(engine: &Engine, narrow: &str, stage: &str) -> Vec<String> {
    let mut failures = Vec::new();
    for query in QUERIES {
        let wide = answer(engine, query, "wide");
        let got = answer(engine, query, narrow);
        // Matching errors would compare equal and prove nothing.
        if wide != got || wide.is_err() {
            let show = |r: &Result<Vec<String>, String>| match r {
                Ok(rows) => format!("{} rows, first {:?}", rows.len(), rows.first()),
                Err(e) => format!("error: {e}"),
            };
            failures.push(format!(
                "[{stage}] {query}\n    wide:   {}\n    narrow: {}",
                show(&wide),
                show(&got)
            ));
        }
    }
    failures
}

fn run(engine: &Engine, cluster: &str, seal: bool, stage: &str) -> Vec<String> {
    load(
        engine,
        "wide",
        "BIGINT",
        "BIGINT",
        "DOUBLE PRECISION",
        cluster,
    );
    load(engine, "narrow", "SMALLINT", "INTEGER", "REAL", cluster);
    let mut failures = check(engine, "narrow", stage);
    if seal {
        for table in ["wide", "wide_r", "narrow", "narrow_r"] {
            engine
                .execute(&format!("SEAL TABLE {table} FOR DATE '2026-12-11'"))
                .expect("seal");
        }
        failures.extend(check(engine, "narrow", &format!("{stage}, sealed")));
    }
    failures
}

#[test]
fn narrow_columns_answer_like_wide_ones() {
    let mut failures = run(&Engine::in_memory(), "", false, "memory");
    let dir = tempfile::tempdir().expect("tempdir");
    failures.extend(run(
        &Engine::open(dir.path()).expect("open"),
        "",
        false,
        "disk",
    ));
    let dir = tempfile::tempdir().expect("tempdir");
    failures.extend(run(
        &Engine::open(dir.path()).expect("open"),
        " CLUSTER BY (sym)",
        true,
        "disk clustered",
    ));
    assert!(
        failures.is_empty(),
        "{} query shapes differ:\n{}",
        failures.len(),
        failures.join("\n")
    );
}
