//! Differential tests for the columnar INSERT..SELECT row push.
//!
//! `INSERT INTO t SELECT ...` now feeds the partition builder directly
//! from the typed `ResultSet` columns instead of materialising a
//! `Vec<Value>` (and cloning every text cell) per row. These tests check
//! the result of such inserts across every column kind, including NULLs,
//! symbols that must be interned, dates, negative numbers and floats.

use esuyo_tsdb::{Engine, QueryResult};

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}")) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql}, got {other:?}"),
    }
}

fn ok(engine: &Engine, sql: &str) {
    if let Err(e) = engine.execute(sql) {
        panic!("{sql}: {e}");
    }
}

fn build(engine: &Engine) {
    ok(
        engine,
        "CREATE TABLE src (ts TIMESTAMP, sym SYMBOL, txt TEXT, px DOUBLE, qty LONG, \
         n INTEGER, b BOOLEAN, d DATE, u UUID)",
    );
    ok(
        engine,
        "INSERT INTO src VALUES \
         ('2026-01-07 09:00:00.123456', 'AAA', 'hello', 1.25, 10, 7, true, '2026-01-07', \
          '11111111-1111-1111-1111-111111111111'), \
         ('2026-01-07 09:00:01.000000', NULL, NULL, NULL, NULL, NULL, false, '2026-01-06', \
          '33333333-3333-3333-3333-333333333333'), \
         ('2026-01-07 09:00:02.500000', 'BBB', 'a,b', -0.0, -42, -3, false, '2026-01-06', \
          '22222222-2222-2222-2222-222222222222')",
    );
    ok(
        engine,
        "CREATE TABLE dst (ts TIMESTAMP, sym SYMBOL, txt TEXT, px DOUBLE, qty LONG, \
         n INTEGER, b BOOLEAN, d DATE, u UUID)",
    );
}

#[test]
fn insert_select_preserves_all_column_kinds() {
    let engine = Engine::in_memory();
    build(&engine);
    let expected = rows(&engine, "SELECT * FROM src ORDER BY ts");
    assert_eq!(expected.len(), 3);

    ok(&engine, "INSERT INTO dst SELECT * FROM src");
    let actual = rows(&engine, "SELECT * FROM dst ORDER BY ts");
    assert_eq!(actual, expected, "full row-wise INSERT..SELECT mismatch");
}

#[test]
fn insert_select_projection_and_filter() {
    let engine = Engine::in_memory();
    build(&engine);

    // Fewer output columns than the target uses defaults; ordering and
    // WHERE still produce a consistent ResultSet for the fast push.
    let expected = rows(
        &engine,
        "SELECT ts, sym, px, qty FROM src WHERE qty > 0 ORDER BY ts",
    );
    ok(
        &engine,
        "CREATE TABLE dst2 (ts TIMESTAMP, sym SYMBOL, txt TEXT, px DOUBLE, qty LONG)",
    );
    ok(
        &engine,
        "INSERT INTO dst2 (ts, sym, px, qty) \
         SELECT ts, sym, px, qty FROM src WHERE qty > 0",
    );
    let actual = rows(&engine, "SELECT ts, sym, px, qty FROM dst2 ORDER BY ts");
    assert_eq!(actual, expected, "projection INSERT..SELECT mismatch");
}

#[test]
fn insert_select_bulk_rows_match_source() {
    // Large enough that the inner SELECT uses columnar result columns
    // (including a dictionary-backed SYMBOL column) rather than a tiny
    // literal relation.
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE big (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    for day in 1..=3u32 {
        for i in 0..2000u32 {
            let ts = format!(
                "2026-01-{day:02} {:02}:{:02}:{:02}",
                8 + i / 3600,
                (i / 60) % 60,
                i % 60
            );
            let sym = format!("S{}", i % 25);
            let px = if i % 17 == 0 {
                "NULL".to_string()
            } else {
                format!("{}.25", i % 100)
            };
            ok(
                &engine,
                &format!("INSERT INTO big VALUES ('{ts}', '{sym}', {px}, {i})"),
            );
        }
    }
    ok(
        &engine,
        "CREATE TABLE big2 (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    );
    ok(&engine, "INSERT INTO big2 SELECT * FROM big");
    let src = rows(
        &engine,
        "SELECT ts, sym, px, qty FROM big ORDER BY ts, sym, qty",
    );
    let dst = rows(
        &engine,
        "SELECT ts, sym, px, qty FROM big2 ORDER BY ts, sym, qty",
    );
    assert_eq!(src.len(), 6000);
    assert_eq!(dst, src, "bulk INSERT..SELECT mismatch");
}
