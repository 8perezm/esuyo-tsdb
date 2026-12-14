//! Differential test against the exact pre-change executor behaviour.
//! `ESUYO_MUTATION_LEGACY_SCAN=1` forces the old full-range sequential
//! scan in the new binary. This file has a single test (env vars are
//! process-global) and runs in its own test binary, so toggling the knob
//! cannot race with other tests.

use std::path::Path;

use esuyo_tsdb::{Engine, QueryResult};

fn open(dir: &Path) -> Engine {
    Engine::open(dir).expect("open")
}

fn ok(e: &Engine, sql: &str) -> QueryResult {
    e.execute(sql).unwrap_or_else(|err| panic!("{sql}: {err}"))
}

fn text(e: &Engine, sql: &str) -> Vec<Vec<String>> {
    match ok(e, sql) {
        QueryResult::Rows(rs) => rs,
        other => panic!("{sql}: expected rows, got {other:?}"),
    }
    .to_text_rows()
    .into_iter()
    .map(|r| {
        r.into_iter()
            .map(|v| v.unwrap_or_else(|| "NULL".to_string()))
            .collect()
    })
    .collect()
}

fn dump(e: &Engine) -> Vec<Vec<String>> {
    let mut out = text(e, "SELECT ts, sym, px, n FROM t ORDER BY ts, sym, n");
    out.extend(text(
        e,
        "SELECT sym, COUNT(*), SUM(px), SUM(n) FROM t GROUP BY sym ORDER BY sym",
    ));
    out
}

fn seed(e: &Engine) {
    ok(
        e,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG) CLUSTER BY (sym)",
    );
    for day in 11..=13 {
        let mut vals = String::new();
        for i in 0..160i64 {
            if !vals.is_empty() {
                vals.push_str(", ");
            }
            let sym = ["A", "B", "C", "D"][(i % 4) as usize];
            vals.push_str(&format!(
                "('2026-12-{day:02} {:02}:{:02}:00', '{sym}', {}, {})",
                i / 60,
                i % 60,
                i as f64,
                i
            ));
        }
        ok(e, &format!("INSERT INTO t VALUES {vals}"));
    }
    ok(e, "SEAL TABLE t FOR DATE '2026-12-11'");
}

fn statements() -> Vec<&'static str> {
    vec![
        "UPDATE t SET px = px + 1 WHERE sym = 'A'",
        "UPDATE t SET n = n + 10 WHERE ts BETWEEN '2026-12-12 00:00:00' AND '2026-12-12 23:59:59'",
        "DELETE FROM t WHERE sym IN ('B', 'C') AND n > 3",
        "UPDATE t SET sym = 'D' WHERE n = 7",
        "UPDATE t SET px = px - 1 WHERE n = 999999",
        "DELETE FROM t WHERE n = 5",
        "UPDATE t SET n = n + 2",
    ]
}

#[test]
fn new_scan_is_identical_to_legacy_sequential_scan() {
    let legacy_dir = tempfile::tempdir().expect("tempdir");
    let fast_dir = tempfile::tempdir().expect("tempdir");

    // Legacy (pre-change) behaviour in the new binary.
    std::env::set_var("ESUYO_MUTATION_LEGACY_SCAN", "1");
    let legacy = open(legacy_dir.path());
    seed(&legacy);
    let mut legacy_states = Vec::new();
    for sql in statements() {
        ok(&legacy, sql);
        legacy_states.push(dump(&legacy));
    }

    // New index-driven, parallel behaviour.
    std::env::remove_var("ESUYO_MUTATION_LEGACY_SCAN");
    let fast = open(fast_dir.path());
    seed(&fast);
    for (i, sql) in statements().into_iter().enumerate() {
        ok(&fast, sql);
        assert_eq!(
            dump(&fast),
            legacy_states[i],
            "state differs after statement {i}: {sql}"
        );
    }
    std::env::remove_var("ESUYO_MUTATION_LEGACY_SCAN");
}
