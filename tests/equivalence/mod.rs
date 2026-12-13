//! Shared query shapes for differential tests: two tables that must hold
//! the same logical rows have to answer all of them alike.

use esuyo_tsdb::{Engine, QueryResult, Value};

/// `$t` is the table and `$r` its join partner. Queries without ORDER BY
/// are compared as multisets.
pub const QUERIES: &[&str] = &[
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
    "SELECT count(*) FROM $t",
    "SELECT min(ts), max(ts) FROM $t",
    "SELECT sym, count(*) FROM $t GROUP BY sym ORDER BY sym",
    "SELECT count(*) FROM $t WHERE sym = 'AAA'",
    "SELECT * FROM $t ORDER BY ts DESC LIMIT 5",
    "SELECT ts, count(*), sum(b) FROM $t SAMPLE BY 1d ORDER BY ts",
];

/// As in PostgreSQL, `sum` over BIGINT is `numeric` while over the
/// narrower integers it is `bigint`; whole numbers compare by value.
fn whole_as_long(value: &Value) -> Value {
    if let Value::Numeric(d) = value {
        if let Ok(n) = d.to_string().parse::<i64>() {
            return Value::Long(n);
        }
    }
    value.clone()
}

fn answer(engine: &Engine, query: &str, table: &str) -> Result<Vec<String>, String> {
    let sql = query
        .replace("$t", table)
        .replace("$r", &format!("{table}_r"));
    match engine.execute(&sql) {
        Ok(QueryResult::Rows(rs)) => {
            let mut rows: Vec<String> = rs
                .rows()
                .iter()
                .map(|r| format!("{:?}", r.iter().map(whole_as_long).collect::<Vec<_>>()))
                .collect();
            if !query.contains(" ORDER BY ") {
                rows.sort();
            }
            Ok(rows)
        }
        Ok(other) => Err(format!("not rows: {other:?}")),
        Err(e) => Err(e.to_string().replace(table, "T")),
    }
}

/// Run every query on `expected` and `actual` and report differences.
pub fn check(engine: &Engine, expected: &str, actual: &str, stage: &str) -> Vec<String> {
    let mut failures = Vec::new();
    for query in QUERIES {
        let wide = answer(engine, query, expected);
        let got = answer(engine, query, actual);
        // Matching errors would compare equal and prove nothing.
        if wide != got || wide.is_err() {
            let show = |r: &Result<Vec<String>, String>| match r {
                Ok(rows) => format!("{} rows, first {:?}", rows.len(), rows.first()),
                Err(e) => format!("error: {e}"),
            };
            failures.push(format!(
                "[{stage}] {query}\n    expected: {}\n    actual:   {}",
                show(&wide),
                show(&got)
            ));
        }
    }
    failures
}
