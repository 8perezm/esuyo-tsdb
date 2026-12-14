//! Durable tests for the index-driven UPDATE/DELETE scan (the "make
//! UPDATE fast" work): the executor narrows each partition's scan to a
//! candidate superset using the same parted/group symbol indexes and
//! sorted-ts search SELECT uses, and scans partitions in parallel.
//!
//! Invariants asserted here:
//!   1. Results are byte-identical with the index fast path on
//!      (`EngineOptions::use_attributes == true`) and off (the old full
//!      scan, `use_attributes == false`) after every statement, across
//!      plain and clustered/sealed partitions, with tombstones and a
//!      live UPDATE overlay in play.
//!   2. `execute_with_stats` reports rows skipped by the index on the
//!      fast engine — proof the fast path is actually taken, not just
//!      a no-op refactor.

use std::path::Path;

use esuyo_tsdb::{Engine, EngineOptions, QueryResult, ResultSet};

fn open(dir: &Path, use_attributes: bool) -> Engine {
    Engine::open_with_options(
        dir,
        EngineOptions {
            use_attributes,
            ..EngineOptions::default()
        },
    )
    .expect("open")
}

fn ok(e: &Engine, sql: &str) -> QueryResult {
    e.execute(sql).unwrap_or_else(|err| panic!("{sql}: {err}"))
}

fn command(e: &Engine, sql: &str) -> (String, u64) {
    match ok(e, sql) {
        QueryResult::Command { tag, rows_affected } => (tag, rows_affected),
        other => panic!("{sql}: expected command, got {other:?}"),
    }
}

fn rows(e: &Engine, sql: &str) -> ResultSet {
    match ok(e, sql) {
        QueryResult::Rows(rs) => rs,
        other => panic!("{sql}: expected rows, got {other:?}"),
    }
}

fn text(e: &Engine, sql: &str) -> Vec<Vec<String>> {
    rows(e, sql)
        .to_text_rows()
        .into_iter()
        .map(|r| {
            r.into_iter()
                .map(|v| v.unwrap_or_else(|| "NULL".to_string()))
                .collect()
        })
        .collect()
}

/// Full observable state of both tables after a statement.
fn snapshot(e: &Engine) -> Vec<Vec<String>> {
    let mut out = text(e, "SELECT 't', ts, sym, px, n FROM t ORDER BY ts, sym, n");
    out.extend(text(
        e,
        "SELECT 'c', ts, sym, px, n FROM c ORDER BY ts, sym, n",
    ));
    out.extend(text(
        e,
        "SELECT 'agg', sym, COUNT(*), SUM(px), SUM(n) FROM t GROUP BY sym ORDER BY sym",
    ));
    out.extend(text(
        e,
        "SELECT 'cagg', sym, COUNT(*), SUM(px), SUM(n) FROM c GROUP BY sym ORDER BY sym",
    ));
    out
}

fn seed(e: &Engine) {
    ok(
        e,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG)",
    );
    ok(
        e,
        "CREATE TABLE c (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG) CLUSTER BY (sym)",
    );
    // 16 symbols x 2% each per day: a single-symbol slice is ~6.25%
    // of a partition, inside the group index's <=10% selectivity gate.
    for day in 11..=13 {
        let mut vals = String::new();
        for i in 0..320i64 {
            if !vals.is_empty() {
                vals.push_str(", ");
            }
            let sym = format!("S{}", i % 16);
            vals.push_str(&format!(
                "('2026-12-{day:02} {:02}:{:02}:00', '{sym}', {}, {})",
                i / 60,
                i % 60,
                i as f64,
                i
            ));
        }
        ok(e, &format!("INSERT INTO t VALUES {vals}"));
        if day <= 12 {
            ok(e, &format!("INSERT INTO c VALUES {vals}"));
        }
    }
    // Seal the clustered day so its parted index is live.
    ok(e, "SEAL TABLE c FOR DATE '2026-12-11'");
}

#[test]
fn fast_and_index_off_mutation_scans_are_identical() {
    let fast_dir = tempfile::tempdir().expect("tempdir");
    let slow_dir = tempfile::tempdir().expect("tempdir");
    let fast = open(fast_dir.path(), true);
    let slow = open(slow_dir.path(), false);
    seed(&fast);
    seed(&slow);
    assert_eq!(snapshot(&fast), snapshot(&slow), "seed mismatch");

    // Mix of shapes: symbol equality (group index), symbol IN, a ts
    // range (sorted search), a non-indexed numeric predicate (full
    // scan), a patch of the clustering symbol, zero-match predicates,
    // an unknown-symbol short-circuit, and a whole-table update.
    let statements: Vec<&str> = vec![
        "UPDATE t SET px = px + 1 WHERE sym = 'S0'",
        "DELETE FROM t WHERE sym IN ('S1', 'S2') AND n > 3",
        "UPDATE t SET n = n + 10 WHERE ts BETWEEN '2026-12-12 00:00:00' AND '2026-12-12 23:59:59'",
        "UPDATE c SET px = px * 2 WHERE sym = 'S0'",
        "DELETE FROM c WHERE n = 2",
        "UPDATE t SET sym = 'S15' WHERE n = 5",
        "UPDATE t SET px = px + 100 WHERE sym = 'UNKNOWN'",
        "DELETE FROM t WHERE n = 99999",
        "UPDATE c SET n = n + 3 WHERE n = 7",
        "UPDATE t SET px = px - 1",
        "DELETE FROM c WHERE sym = 'S15'",
    ];
    for (i, sql) in statements.iter().enumerate() {
        let (fast_tag, fast_n) = command(&fast, sql);
        let (slow_tag, slow_n) = command(&slow, sql);
        assert_eq!(
            (fast_tag, fast_n),
            (slow_tag, slow_n),
            "tag at step {i}: {sql}"
        );
        assert_eq!(snapshot(&fast), snapshot(&slow), "state at step {i}: {sql}");
    }

    // RETURNING sees the same post-update image on both paths.
    let r_fast = text(
        &fast,
        "UPDATE t SET px = px + 7 WHERE sym = 'S15' RETURNING ts, sym, px, n",
    );
    let r_slow = text(
        &slow,
        "UPDATE t SET px = px + 7 WHERE sym = 'S15' RETURNING ts, sym, px, n",
    );
    assert_eq!(r_fast, r_slow, "RETURNING mismatch");
    assert_eq!(snapshot(&fast), snapshot(&slow), "final state mismatch");
}

#[test]
fn mutation_stats_prove_the_index_fast_path_is_used() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open(dir.path(), true);
    seed(&e);
    let (result, stats) = e
        .execute_with_stats("UPDATE t SET px = px + 1 WHERE sym = 'S0'")
        .expect("indexed update");
    assert!(matches!(result, QueryResult::Command { .. }));
    assert!(
        stats.rows_skipped_by_group_index > 0,
        "symbol equality should skip rows through the group index: {stats:?}"
    );
    let (result, stats) = e
        .execute_with_stats("DELETE FROM t WHERE sym = 'S1'")
        .expect("indexed delete");
    assert!(matches!(result, QueryResult::Command { .. }));
    assert!(
        stats.rows_skipped_by_group_index > 0,
        "DELETE should use the same index: {stats:?}"
    );

    // A ts range on a sealed clustered partition narrows through the
    // parted body (each symbol slice is ts-intersected).
    let (_result, stats) = e
        .execute_with_stats(
            "UPDATE c SET n = n + 1 WHERE ts >= '2026-12-11 00:00:00' AND ts < '2026-12-11 01:00:00'",
        )
        .expect("ts update");
    assert!(
        stats.rows_skipped_by_ts_search > 0 || stats.rows_skipped_by_group_index > 0,
        "ts range should narrow the scan: {stats:?}"
    );
}

/// Reopen must preserve the indexed mutations (overlay files + pointer
/// are durable, and recovery re-validates them).
#[test]
fn reopen_preserves_indexed_mutation_results() {
    let dir = tempfile::tempdir().expect("tempdir");
    let e = open(dir.path(), true);
    seed(&e);
    let before = snapshot(&e);
    ok(&e, "UPDATE t SET px = px + 1 WHERE sym = 'S2'");
    ok(&e, "DELETE FROM c WHERE sym = 'S1'");
    let after = snapshot(&e);

    let reopened = open(dir.path(), true);
    assert_eq!(snapshot(&reopened), after, "reopen changed indexed results");
    assert_ne!(before, after, "the statements must actually change state");
}
