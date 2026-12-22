//! Issue #214: TEXT/VARCHAR/SYMBOL values containing `\n` and `\r`
//! round-trip byte-identically through INSERT/SELECT/UPDATE on a
//! disk-backed engine (disk format v5 length-prefixed dictionary),
//! while NUL remains rejected like PostgreSQL.

use esuyo_tsdb::{Batch, ColumnData, ColumnType, Database, Engine, Error, QueryResult};

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql) {
        Ok(QueryResult::Rows(rs)) => rs.to_text_rows(),
        other => panic!("query {sql:?} returned {other:?}"),
    }
}

fn one(engine: &Engine, sql: &str) -> Option<String> {
    let rows = text_rows(engine, sql);
    assert_eq!(rows.len(), 1, "query {sql:?} -> {rows:?}");
    rows[0][0].clone()
}

#[test]
fn multiline_values_round_trip_through_insert_update_and_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open engine");
    engine
        .execute("CREATE TABLE notes (ts TIMESTAMP, txt TEXT, vc VARCHAR(100), sym SYMBOL, n LONG)")
        .expect("create");

    // Raw SQL literals with embedded LF / CR, plus a chr()-built CRLF.
    engine
        .execute(
            "INSERT INTO notes VALUES \
             ('2026-12-11 10:00:00', 'line1\nline2', 'a\rb', 'sym\nbol', 1)",
        )
        .expect("insert raw multi-line literals");
    engine
        .execute(
            "INSERT INTO notes VALUES \
             ('2026-12-11 10:00:01', 'x' || chr(13) || chr(10) || 'y', 'plain', 'sym\nbol', 2)",
        )
        .expect("insert chr-built CRLF value");
    engine
        .execute(
            "INSERT INTO notes VALUES \
             ('2026-12-11 10:00:02', 'line1\nline2', 'dup', 'other', 3)",
        )
        .expect("insert duplicate multi-line value");

    assert_eq!(
        one(&engine, "SELECT txt FROM notes WHERE n = 1").as_deref(),
        Some("line1\nline2")
    );
    assert_eq!(
        one(&engine, "SELECT vc FROM notes WHERE n = 1").as_deref(),
        Some("a\rb")
    );
    assert_eq!(
        one(&engine, "SELECT sym FROM notes WHERE n = 1").as_deref(),
        Some("sym\nbol")
    );
    assert_eq!(
        one(&engine, "SELECT txt FROM notes WHERE n = 2").as_deref(),
        Some("x\r\ny")
    );

    // Equality on a multi-line value, and GROUP BY over it.
    let rows = text_rows(
        &engine,
        "SELECT n FROM notes WHERE txt = 'line1\nline2' ORDER BY n",
    );
    assert_eq!(
        rows,
        vec![vec![Some("1".to_string())], vec![Some("3".to_string())]]
    );
    let rows = text_rows(
        &engine,
        "SELECT txt, COUNT(*) FROM notes GROUP BY txt ORDER BY txt",
    );
    assert_eq!(
        rows,
        vec![
            vec![Some("line1\nline2".to_string()), Some("2".to_string())],
            vec![Some("x\r\ny".to_string()), Some("1".to_string())],
        ]
    );

    // UPDATE to a multi-line value, then read it back.
    engine
        .execute("UPDATE notes SET txt = 'upd\nated\rrow' WHERE n = 2")
        .expect("update to multi-line value");
    assert_eq!(
        one(&engine, "SELECT txt FROM notes WHERE n = 2").as_deref(),
        Some("upd\nated\rrow")
    );
    drop(engine);

    // Reopen from disk: byte-identical.
    let engine = Engine::open(&root).expect("reopen engine");
    assert_eq!(
        one(&engine, "SELECT txt FROM notes WHERE n = 1").as_deref(),
        Some("line1\nline2")
    );
    assert_eq!(
        one(&engine, "SELECT txt FROM notes WHERE n = 2").as_deref(),
        Some("upd\nated\rrow")
    );
    assert_eq!(
        one(&engine, "SELECT sym FROM notes WHERE n = 3").as_deref(),
        Some("other")
    );
}

#[test]
fn nul_is_still_rejected() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");

    // SQL path: chr(0) builds a NUL-bearing value at execute time.
    let engine = Engine::open(&root).expect("open engine");
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, txt TEXT, n LONG)")
        .expect("create");
    // chr(0) itself is refused at expression evaluation; either way a
    // NUL-bearing value can never land in the column.
    let err = engine
        .execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'a' || chr(0) || 'b', 1)")
        .expect_err("NUL-bearing INSERT must be rejected");
    assert!(
        matches!(err, Error::InvalidSymbol(_) | Error::TypeError(_)),
        "expected a rejection error, got {err:?}"
    );
    assert_eq!(
        one(&engine, "SELECT COUNT(*) FROM t").as_deref(),
        Some("0"),
        "rejected INSERT left no row"
    );
    drop(engine);

    // Library batch path: a NUL in a SymbolStr batch is rejected by
    // validation before anything lands.
    let db = Database::open(&root).expect("open db");
    let mut table = db.table("t").expect("table");
    let err = table
        .append(
            esuyo_tsdb::Date::new(2026, 12, 11).expect("date"),
            Batch::new(vec![
                ColumnData::Timestamp(vec![1_700_000_000_000_000_000]),
                ColumnData::SymbolStr(vec![Some("a\0b".to_string())]),
                ColumnData::Long(vec![1]),
            ]),
        )
        .expect_err("NUL-bearing batch must be rejected");
    assert!(
        matches!(err, Error::InvalidSymbol(_)),
        "expected InvalidSymbol, got {err:?}"
    );
    let _ = ColumnType::Symbol; // (schema type sanity anchor)
}

#[test]
fn multiline_column_default_applies_and_persists() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open engine");
    engine
        .execute("CREATE TABLE d (ts TIMESTAMP, txt TEXT DEFAULT 'def\nault', n LONG)")
        .expect("create with multi-line default");
    engine
        .execute("INSERT INTO d (ts, n) VALUES ('2026-12-11 10:00:00', 7)")
        .expect("insert relying on default");
    assert_eq!(
        one(&engine, "SELECT txt FROM d WHERE n = 7").as_deref(),
        Some("def\nault")
    );
    drop(engine);

    // The percent-encoded .schema default survives a reopen.
    let engine = Engine::open(&root).expect("reopen engine");
    assert_eq!(
        one(&engine, "SELECT txt FROM d WHERE n = 7").as_deref(),
        Some("def\nault")
    );
}
