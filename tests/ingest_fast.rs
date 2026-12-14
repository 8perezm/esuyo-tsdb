//! Phase 7b: fast literal/param INSERT template path tests.

use esuyo_tsdb::{Engine, QueryResult, Value};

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

fn some(s: &str) -> Option<String> {
    Some(s.to_string())
}

fn both_backends<F: Fn(&Engine)>(f: F) {
    f(&Engine::in_memory());
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Engine::open(dir.path()).expect("open disk engine");
    f(&engine);
}

const DDL: &str = "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, up BOOLEAN)";

#[test]
fn fast_multirow_literals_and_column_subset() {
    both_backends(|engine| {
        ok(engine, DDL);
        // Column subset in non-schema order; untargeted DOUBLE column
        // is NULL. (BOOL columns have no NULL representation in this
        // storage format, matching the pre-Phase-7b INSERT path.)
        match ok(
            engine,
            "INSERT INTO trades (qty, sym, ts, up) VALUES \
             (100, 'AAPL', '2026-12-11 10:00:00', true), \
             (50, 'MSFT', '2026-12-12 09:30:00', false)",
        ) {
            QueryResult::Command { rows_affected, .. } => assert_eq!(rows_affected, 2),
            other => panic!("{other:?}"),
        }
        assert_eq!(
            text_rows(engine, "SELECT sym, px, qty, up FROM trades ORDER BY ts"),
            vec![
                vec![some("AAPL"), None, some("100"), some("t")],
                vec![some("MSFT"), None, some("50"), some("f")],
            ]
        );
        // E-string escapes + '' doubling + ::cast + typed timestamp.
        ok(
            engine,
            "INSERT INTO trades VALUES \
             (TIMESTAMP '2026-12-13 08:00:00', E'O\\'B\\x52IEN', '1.9'::double, '7'::bigint, TRUE), \
             ('2026-12-13 09:00:00', 'it''s', 2, -3, 'f')",
        );
        let rows = text_rows(
            engine,
            "SELECT sym, px, qty, up FROM trades WHERE ts >= '2026-12-13'",
        );
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0], some("O'BRIEN"));
        assert_eq!(rows[0][1], some("1.9"));
        assert_eq!(rows[0][2], some("7"));
        assert_eq!(rows[0][3], some("t"));
        assert_eq!(rows[1][0], some("it's"));
        assert_eq!(rows[1][2], some("-3"));
        assert_eq!(rows[1][3], some("f"));
    });
}

#[test]
fn fast_insert_bad_row_is_atomic() {
    both_backends(|engine| {
        ok(engine, DDL);
        // Second row has invalid LONG text: whole statement rejected.
        let err = engine
            .execute(
                "INSERT INTO trades VALUES \
                 ('2026-12-11 10:00:00', 'AAPL', 1.0, 100, true), \
                 ('2026-12-11 11:00:00', 'MSFT', 2.0, 'not-a-number', false)",
            )
            .expect_err("bad row must fail");
        assert!(err.to_string().contains("not-a-number"), "{err}");
        assert_eq!(
            text_rows(engine, "SELECT COUNT(*) FROM trades"),
            vec![vec![some("0")]]
        );
        // NULL designated timestamp also rejects atomically.
        assert!(engine
            .execute("INSERT INTO trades VALUES (NULL, 'AAPL', 1.0, 1, true)")
            .is_err());
        assert_eq!(
            text_rows(engine, "SELECT COUNT(*) FROM trades"),
            vec![vec![some("0")]]
        );
    });
}

#[test]
fn fast_insert_sealed_partition_rejected() {
    // A `.closed` partition (via the storage API) must reject the
    // whole statement, including its unsealed partition rows.
    use esuyo_tsdb::{ColumnDef, ColumnType, Database, Date};
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let day = Date::new(2026, 12, 11).expect("date");
    {
        let db = Database::open(&root).expect("db");
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("col"),
            ColumnDef::new("sym", ColumnType::Symbol).expect("col"),
            ColumnDef::new("px", ColumnType::Float).expect("col"),
            ColumnDef::new("qty", ColumnType::Long).expect("col"),
            ColumnDef::new("up", ColumnType::Bool).expect("col"),
        ];
        let table = db.create_table("trades", schema).expect("create");
        table.close_partition(day).expect("close partition");
    }
    let engine = Engine::open(&root).expect("engine");
    let err = engine
        .execute(
            "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAPL', 1.0, 1, true), \
             ('2026-12-12 10:00:00', 'MSFT', 2.0, 2, false)",
        )
        .expect_err("closed partition must fail");
    assert!(
        err.to_string().contains("closed") || err.to_string().contains("2026"),
        "{err}"
    );
    assert_eq!(
        text_rows(&engine, "SELECT COUNT(*) FROM trades"),
        vec![vec![some("0")]]
    );
}

#[test]
fn fast_insert_params_dollar_and_qmark() {
    both_backends(|engine| {
        ok(engine, DDL);
        let r = engine
            .execute_params_typed(
                "INSERT INTO trades VALUES ($1, $2, $3, $4, $5)",
                &[
                    Value::Timestamp(1_796_000_000_000_000_000),
                    Value::Text("AAPL".into()),
                    Value::Float(10.5),
                    Value::Long(3),
                    Value::Bool(true),
                ],
                &[Some(1114), Some(25), Some(701), Some(20), Some(16)],
            )
            .expect("param insert");
        match r {
            QueryResult::Command { rows_affected, .. } => assert_eq!(rows_affected, 1),
            other => panic!("{other:?}"),
        }
        // ? placeholders, text timestamp param with ts hint.
        engine
            .execute_params_typed(
                "INSERT INTO trades VALUES (?, ?, ?, ?, ?)",
                &[
                    Value::Text("2026-12-12 10:00:00".into()),
                    Value::Text("MSFT".into()),
                    Value::Long(42),
                    Value::Text("9".into()),
                    Value::Text("true".into()),
                ],
                &[Some(1114), None, Some(701), Some(20), Some(16)],
            )
            .expect("? insert");
        assert_eq!(
            text_rows(engine, "SELECT sym, px, qty, up FROM trades ORDER BY ts"),
            vec![
                vec![some("AAPL"), some("10.5"), some("3"), some("t")],
                vec![some("MSFT"), some("42"), some("9"), some("t")],
            ]
        );
        // Wrong param count falls back to AST path and errors.
        assert!(engine
            .execute_params_typed(
                "INSERT INTO trades VALUES ($1, $2, $3, $4, $5)",
                &[Value::Null],
                &[],
            )
            .is_err());
    });
}

/// Regression: the fast INSERT intercepts run before planning, so
/// they must reproduce `execute_plan`'s error precedence — a manual
/// replica/fenced node reports `ReadOnlyReplica` (naming the leader)
/// even when the target table does not exist, instead of leaking
/// `TableNotFound` from the fast builder's lookup.
#[test]
fn fast_insert_replica_rejects_before_table_lookup() {
    use std::sync::Arc;

    use esuyo_tsdb::repl::state::Role;
    use esuyo_tsdb::{EngineOptions, Error, ReplConfig, ReplState};

    let dir = tempfile::tempdir().expect("tempdir");
    let rcfg = ReplConfig {
        node_id: "replica-1".to_string(),
        initial_role: Some(Role::Replica),
        ..Default::default()
    };
    let state = ReplState::new(dir.path().to_path_buf(), rcfg).expect("repl state");
    state
        .set_leader_addr(Some("127.0.0.1:5433".to_string()))
        .expect("leader addr");
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine = Engine::open_with_options(dir.path(), opts).expect("open replica engine");

    // Simple-query (literal) fast path, table does not exist.
    let err = engine
        .execute("INSERT INTO t VALUES ('2026-12-11 00:00:00', 1)")
        .expect_err("replica insert must be rejected");
    assert!(
        matches!(err, Error::ReadOnlyReplica(ref m) if m.contains("127.0.0.1:5433")),
        "expected ReadOnlyReplica naming leader, got {err:?}"
    );
    // Prepared (parameterised) fast path, same precedence.
    let err = engine
        .execute_params_typed(
            "INSERT INTO t VALUES ($1, $2)",
            &[Value::Text("2026-12-11 00:00:00".into()), Value::Long(1)],
            &[Some(1114), Some(20)],
        )
        .expect_err("replica param insert must be rejected");
    assert!(
        matches!(err, Error::ReadOnlyReplica(ref m) if m.contains("127.0.0.1:5433")),
        "expected ReadOnlyReplica naming leader, got {err:?}"
    );
}

#[test]
fn fast_insert_fallback_shapes_still_work() {
    both_backends(|engine| {
        ok(engine, DDL);
        // Expression values are outside the template grammar -> AST path.
        ok(
            engine,
            "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAPL', 1.0 + 2.0, 1 + 2, true)",
        );
        // INSERT ... SELECT (refactored onto the typed builder).
        ok(
            engine,
            "CREATE TABLE copy (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, up BOOLEAN)",
        );
        ok(engine, "INSERT INTO copy SELECT * FROM trades");
        assert_eq!(
            text_rows(engine, "SELECT px, qty FROM copy"),
            vec![vec![some("3"), some("3")]]
        );
    });
}

/// Regression (adversarial review): the fast INSERT parser used to
/// accept PostgreSQL text-boolean spellings (`yes`/`on`/`y`/`t` and
/// their false counterparts) as *bare words*, while the AST parser
/// (correctly, like PostgreSQL) treats them as column references.
/// Only TRUE/FALSE are bare-word boolean literals; the wider set is
/// still valid as quoted text boolean input. Both the fast-template
/// shape and an AST-forcing shape (`1 + 0` in another column) must
/// behave identically.
#[test]
fn fast_insert_bare_bool_words_match_ast_path() {
    both_backends(|engine| {
        ok(engine, DDL);
        // Bare TRUE/FALSE are real boolean literals on both paths.
        ok(
            engine,
            "INSERT INTO trades VALUES ('2026-12-11 09:00:00', 'T', 1.0, 1, true), \
             ('2026-12-11 09:01:00', 'F', 1.0, 1, false)",
        );
        for word in ["yes", "y", "on", "t", "no", "n", "off", "f"] {
            // Fast-template shape: simple literal row.
            let fast_sql = format!(
                "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAPL', 1.0, 1, {word})"
            );
            let fast_err = engine
                .execute(&fast_sql)
                .expect_err("bare non-true/false word must not be a boolean literal");
            // AST shape: the `1 + 0` expression forces the AST path.
            let ast_sql = format!(
                "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAPL', 1.0, 1 + 0, {word})"
            );
            let ast_err = engine
                .execute(&ast_sql)
                .expect_err("AST path must agree: bare word is not a boolean literal");
            // Neither path may silently store the word as text ('t'/'f'
            // would be indistinguishable from a real boolean read-back,
            // so the count is the assertion that matters).
            assert_eq!(
                text_rows(engine, "SELECT COUNT(*) FROM trades"),
                vec![vec![some("2")]],
                "word {word:?} must insert nothing (fast err: {fast_err}, ast err: {ast_err})"
            );
        }
        // Quoted text boolean input keeps the full PostgreSQL set.
        ok(
            engine,
            "INSERT INTO trades VALUES \
             ('2026-12-11 11:00:00', 'YES', 1.0, 1, 'yes'), \
             ('2026-12-11 11:01:00', 'NO', 1.0, 1, 'no'), \
             ('2026-12-11 11:02:00', 'ON', 1.0, 1, 'on'), \
             ('2026-12-11 11:03:00', 'OFF', 1.0, 1, 'off'), \
             ('2026-12-11 11:04:00', 'T', 1.0, 1, 't'), \
             ('2026-12-11 11:05:00', 'F', 1.0, 1, 'f')",
        );
        assert_eq!(
            text_rows(
                engine,
                "SELECT sym, up FROM trades WHERE ts >= '2026-12-11 11:00:00' ORDER BY ts"
            ),
            vec![
                vec![some("YES"), some("t")],
                vec![some("NO"), some("f")],
                vec![some("ON"), some("t")],
                vec![some("OFF"), some("f")],
                vec![some("T"), some("t")],
                vec![some("F"), some("f")],
            ]
        );
    });
}

/// Regression: timestamps outside the i64-ns range used to saturate
/// onto the 2262 max (or the NULL sentinel at the low end) instead
/// of erroring, on both the fast and AST INSERT paths.
#[test]
fn insert_timestamp_out_of_range_errors() {
    both_backends(|engine| {
        ok(engine, DDL);
        for (ts, label) in [
            ("9999-01-01 00:00:00", "above max (fast shape)"),
            ("1677-01-01 00:00:00", "below min (fast shape)"),
        ] {
            let sql = format!("INSERT INTO trades VALUES ('{ts}', 'AAPL', 1.0, 1, true)");
            assert!(
                engine.execute(&sql).is_err(),
                "{label}: expected error for {ts}"
            );
        }
        // AST shapes: CAST and the typed TIMESTAMP literal.
        assert!(engine
            .execute(
                "INSERT INTO trades VALUES \
                 (CAST('9999-01-01 00:00:00' AS TIMESTAMP), 'AAPL', 1.0, 1, true)"
            )
            .is_err());
        assert!(engine
            .execute(
                "INSERT INTO trades VALUES \
                 (TIMESTAMP '1677-01-01 00:00:00', 'AAPL', 1.0, 1, true)"
            )
            .is_err());
        assert_eq!(
            text_rows(engine, "SELECT COUNT(*) FROM trades"),
            vec![vec![some("0")]]
        );
        // The exact representable bounds insert fine: i64::MIN + 1 and
        // i64::MAX nanoseconds (formatted at microsecond precision).
        ok(
            engine,
            "INSERT INTO trades VALUES \
             ('1677-09-21 00:12:43.145224193', 'MIN', 1.0, 1, true), \
             ('2262-04-11 23:47:16.854775807', 'MAX', 1.0, 1, true)",
        );
        assert_eq!(
            text_rows(engine, "SELECT sym, ts FROM trades ORDER BY ts"),
            vec![
                vec![some("MIN"), some("1677-09-21 00:12:43.145224")],
                vec![some("MAX"), some("2262-04-11 23:47:16.854775")],
            ]
        );
    });
}

/// Regression: inserting a float into a LONG column must round like
/// a PostgreSQL float8->int8 cast (round half to even), on both the
/// fast and AST paths, and NaN/infinitely-large values must error
/// instead of saturating/truncating.
#[test]
fn insert_float_into_long_rounds_pg() {
    both_backends(|engine| {
        ok(engine, DDL);
        // Fast-template shape: bare float literals into qty (LONG).
        ok(
            engine,
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00', 'A', 1.0, 1.9, true), \
             ('2026-12-11 10:01:00', 'B', 1.0, 2.5, true), \
             ('2026-12-11 10:02:00', 'C', 1.0, 3.5, true), \
             ('2026-12-11 10:03:00', 'D', 1.0, -1.9, true)",
        );
        // AST shape: arithmetic expressions force the CAST/push_typed path.
        ok(
            engine,
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:04:00', 'E', 1.0, 1.9 + 0.0, true), \
             ('2026-12-11 10:05:00', 'F', 1.0, -2.5 + 0.0, true), \
             ('2026-12-11 10:06:00', 'G', 1.0, 0.5 + 0.0, true)",
        );
        // N5 (D4): decimal literals are `numeric` on both the fast
        // template path and the AST path. PG rounds numeric->bigint
        // ties away from zero (double precision would round to even),
        // so B/F/G are 3/-3/1 rather than 2/-2/0.
        assert_eq!(
            text_rows(engine, "SELECT sym, qty FROM trades ORDER BY ts"),
            vec![
                vec![some("A"), some("2")],
                vec![some("B"), some("3")],
                vec![some("C"), some("4")],
                vec![some("D"), some("-2")],
                vec![some("E"), some("2")],
                vec![some("F"), some("-3")],
                vec![some("G"), some("1")],
            ]
        );
        // Non-finite / out-of-range floats error atomically on both paths.
        // (AST NaN is not in the error list: NaN is esuyo's FLOAT NULL
        // sentinel, so CAST('NaN' AS DOUBLE) evaluates to NULL before
        // the LONG conversion -- unlike the fast path, which preserves
        // the NaN float and rejects it here.)
        for sql in [
            // Fast shape: ::double cast of NaN text into LONG.
            "INSERT INTO trades VALUES ('2026-12-11 11:00:00', 'X', 1.0, 'NaN'::double, true)",
            // AST shapes.
            "INSERT INTO trades VALUES ('2026-12-11 11:00:00', 'X', 1.0, CAST('inf' AS DOUBLE), true)",
            "INSERT INTO trades VALUES ('2026-12-11 11:00:00', 'X', 1.0, CAST('1e30' AS DOUBLE), true)",
        ] {
            assert!(engine.execute(sql).is_err(), "expected error for: {sql}");
        }
        assert_eq!(
            text_rows(engine, "SELECT COUNT(*) FROM trades"),
            vec![vec![some("7")]]
        );
    });
}

/// Regression for the zero-clone fast-INSERT literal path: quoted
/// text literals are borrowed from the parsed template straight into
/// the typed builder, while bind parameters still arrive as owned
/// `Value::Text`. Both spellings (including `::` casts and doubled
/// quotes) must land identical, correctly typed rows on both backends.
#[test]
fn fast_insert_borrowed_literals_and_owned_params_match() {
    both_backends(|engine| {
        ok(engine, DDL);
        ok(
            engine,
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00', 'AAPL', '1.25'::double, '7'::bigint, true), \
             ('2026-12-11 11:00:00', 'it''s', 2.5, 8, false)",
        );
        engine
            .execute_params_typed(
                "INSERT INTO trades VALUES ($1, $2, $3, $4, $5)",
                &[
                    Value::Text("2026-12-11 12:00:00".into()),
                    Value::Text("MSFT".into()),
                    Value::Text("3.5".into()),
                    Value::Text("9".into()),
                    Value::Text("true".into()),
                ],
                &[Some(1114), None, Some(701), Some(20), Some(16)],
            )
            .expect("owned param insert");
        assert_eq!(
            text_rows(engine, "SELECT sym, px, qty, up FROM trades ORDER BY ts"),
            vec![
                vec![some("AAPL"), some("1.25"), some("7"), some("t")],
                vec![some("it's"), some("2.5"), some("8"), some("f")],
                vec![some("MSFT"), some("3.5"), some("9"), some("t")],
            ]
        );
    });
}
