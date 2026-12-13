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
