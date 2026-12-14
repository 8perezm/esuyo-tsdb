//! Robustness / correctness coverage for the SQL `DEFAULT` keyword in
//! `INSERT ... VALUES` and `INSERT ... DEFAULT VALUES`.
//!
//! PostgreSQL semantics: a bare `DEFAULT` cell (or a whole DEFAULT
//! VALUES row) substitutes the target column's declared default, and
//! allocates a fresh id for a serial column. All three execute paths
//! are exercised: the literal fast path, the AST/general path and
//! prepared (parameter-substituted) statements.

use esuyo_tsdb::{Engine, Error, QueryResult, Value};

fn both<F: Fn(&Engine)>(f: F) {
    f(&Engine::in_memory());
    let dir = tempfile::tempdir().expect("tempdir");
    f(&Engine::open(dir.path()).expect("open disk engine"));
}

fn ok(engine: &Engine, sql: &str) {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"));
}

fn rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match engine.execute(sql).expect("select") {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

#[test]
fn default_keyword_in_values_fast_path() {
    both(|engine| {
        ok(
            engine,
            "CREATE TABLE t (id SERIAL, ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        );
        ok(engine, "ALTER TABLE t ALTER COLUMN sym SET DEFAULT 'AAPL'");
        ok(engine, "ALTER TABLE t ALTER COLUMN px SET DEFAULT 1.5");
        // All three DEFAULT cells are literal tokens: the fast path
        // handles the whole statement.
        ok(
            engine,
            "INSERT INTO t VALUES (DEFAULT, '2026-12-11 10:00:00', DEFAULT, DEFAULT)",
        );
        ok(
            engine,
            "INSERT INTO t (ts, px) VALUES ('2026-12-11 11:00:00', 2.5)",
        );
        // A second explicit DEFAULT in a different position still
        // allocates the next serial id (1, 2 already handed out).
        ok(
            engine,
            "INSERT INTO t (id, ts, sym) VALUES (DEFAULT, '2026-12-11 12:00:00', DEFAULT)",
        );
        let got = rows(engine, "SELECT id, sym, px FROM t ORDER BY ts");
        assert_eq!(
            got,
            vec![
                vec![some("1"), some("AAPL"), some("1.5")],
                vec![some("2"), some("AAPL"), some("2.5")],
                vec![some("3"), some("AAPL"), some("1.5")],
            ]
        );
    });
}

#[test]
fn insert_default_values_statement() {
    both(|engine| {
        ok(engine, "CREATE TABLE t (ts TIMESTAMP, qty LONG)");
        ok(
            engine,
            "ALTER TABLE t ALTER COLUMN ts SET DEFAULT '2026-12-11 09:00:00'",
        );
        ok(engine, "ALTER TABLE t ALTER COLUMN qty SET DEFAULT 7");
        ok(engine, "INSERT INTO t DEFAULT VALUES");
        assert_eq!(
            rows(engine, "SELECT ts, qty FROM t"),
            vec![vec![some("2026-12-11 09:00:00.000000"), some("7")]]
        );
    });
}

#[test]
fn default_keyword_without_column_default_is_null() {
    both(|engine| {
        ok(engine, "CREATE TABLE t (ts TIMESTAMP, note SYMBOL)");
        // Only `note` is targeted; its DEFAULT has no declared default,
        // so PostgreSQL stores NULL.
        ok(
            engine,
            "INSERT INTO t (ts, note) VALUES ('2026-12-11 10:00:00', DEFAULT)",
        );
        assert_eq!(rows(engine, "SELECT note FROM t"), vec![vec![None]]);
    });
}

#[test]
fn default_keyword_general_path_with_returning() {
    both(|engine| {
        ok(engine, "CREATE TABLE t (id SERIAL, ts TIMESTAMP)");
        // RETURNING forces the AST path rather than the literal fast
        // path; the serial DEFAULT must still allocate there.
        match engine
            .execute("INSERT INTO t VALUES (DEFAULT, '2026-12-11 10:00:00') RETURNING id")
            .expect("insert returning")
        {
            QueryResult::Rows(rs) => {
                assert_eq!(rs.to_text_rows(), vec![vec![some("1")]]);
            }
            other => panic!("expected RETURNING rows, got {other:?}"),
        }
        assert_eq!(rows(engine, "SELECT id FROM t"), vec![vec![some("1")]]);
    });
}

#[test]
fn default_keyword_prepared_statements() {
    both(|engine| {
        ok(
            engine,
            "CREATE TABLE t (id SERIAL, ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        );
        ok(engine, "ALTER TABLE t ALTER COLUMN sym SET DEFAULT 'IBM'");
        ok(engine, "ALTER TABLE t ALTER COLUMN px SET DEFAULT 4.5");

        // Extended-protocol execute: parameters plus DEFAULT cells go
        // through the fast INSERT template.
        engine
            .execute_params(
                "INSERT INTO t VALUES (DEFAULT, $1, DEFAULT, DEFAULT)",
                &[Value::Timestamp(parse_ts("2026-12-11 10:00:00"))],
            )
            .expect("prepared insert (fast path)");
        // Describe must accept the same statement without executing it.
        let prepared = engine
            .prepare("INSERT INTO t VALUES (DEFAULT, $1, DEFAULT, DEFAULT)")
            .expect("describe");
        assert_eq!(prepared.param_count, 1);

        // Parameter substitution forces the AST path when the statement
        // carries a RETURNING clause; DEFAULT still resolves.
        match engine
            .execute_params(
                "INSERT INTO t (id, ts) VALUES (DEFAULT, $1) RETURNING id",
                &[Value::Timestamp(parse_ts("2026-12-11 11:00:00"))],
            )
            .expect("prepared insert (AST path)")
        {
            QueryResult::Rows(rs) => assert_eq!(rs.to_text_rows(), vec![vec![some("2")]]),
            other => panic!("expected RETURNING rows, got {other:?}"),
        }
        assert_eq!(
            rows(engine, "SELECT id, sym, px FROM t ORDER BY ts"),
            vec![
                vec![some("1"), some("IBM"), some("4.5")],
                vec![some("2"), some("IBM"), some("4.5")],
            ]
        );
    });
}

#[test]
fn explicit_null_serial_still_rejected_but_default_allowed() {
    both(|engine| {
        ok(engine, "CREATE TABLE t (id SERIAL, ts TIMESTAMP)");
        let err = engine
            .execute("INSERT INTO t (id, ts) VALUES (NULL, '2026-12-11 10:00:00')")
            .expect_err("explicit NULL into serial must still fail");
        assert!(matches!(err, Error::NotNull(_)), "got {err:?}");
        ok(
            engine,
            "INSERT INTO t (id, ts) VALUES (DEFAULT, '2026-12-11 10:00:00')",
        );
        assert_eq!(rows(engine, "SELECT id FROM t"), vec![vec![some("1")]]);
    });
}

#[test]
fn quoted_default_is_a_column_reference_not_a_keyword() {
    both(|engine| {
        ok(engine, "CREATE TABLE t (ts TIMESTAMP, note SYMBOL)");
        let err = engine
            .execute("INSERT INTO t (note) VALUES (\"default\")")
            .expect_err("quoted \"default\" must resolve as a column, not the keyword");
        assert!(
            matches!(err, Error::UnknownColumn(_)),
            "expected UnknownColumn, got {err:?}"
        );
    });
}

#[test]
fn default_keyword_case_insensitive_and_multirow() {
    both(|engine| {
        ok(engine, "CREATE TABLE t (id SERIAL, ts TIMESTAMP, qty LONG)");
        ok(engine, "ALTER TABLE t ALTER COLUMN qty SET DEFAULT 9");
        ok(
            engine,
            "INSERT INTO t VALUES (default, '2026-12-11 10:00:00', DEFAULT), \
             (DeFaUlT, '2026-12-11 11:00:00', 3)",
        );
        assert_eq!(
            rows(engine, "SELECT id, qty FROM t ORDER BY ts"),
            vec![vec![some("1"), some("9")], vec![some("2"), some("3")]]
        );
    });
}

fn some(s: &str) -> Option<String> {
    Some(s.to_string())
}

/// Nanoseconds since the Unix epoch for a test timestamp (UTC).
fn parse_ts(text: &str) -> i64 {
    let (date, time) = text.split_once(' ').expect("date time");
    let (y, m, d) = {
        let mut it = date.split('-');
        (
            it.next().unwrap().parse::<i32>().unwrap(),
            it.next().unwrap().parse::<u32>().unwrap(),
            it.next().unwrap().parse::<u32>().unwrap(),
        )
    };
    let (h, min, s) = {
        let mut it = time.split(':');
        (
            it.next().unwrap().parse::<i64>().unwrap(),
            it.next().unwrap().parse::<i64>().unwrap(),
            it.next().unwrap().parse::<i64>().unwrap(),
        )
    };
    let days = civil_days(y, m, d);
    (days * 86400 + h * 3600 + min * 60 + s) * 1_000_000_000
}

/// Days from the Unix epoch (Howard Hinnant's civil calendar algorithm).
fn civil_days(y: i32, m: u32, d: u32) -> i64 {
    let y = y as i64 - if m <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = m as i64 + if m > 2 { -3 } else { 9 };
    let doy = (153 * mp + 2) / 5 + d as i64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
}
