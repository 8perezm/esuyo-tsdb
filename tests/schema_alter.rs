//! Schema v2 / ALTER (design §§4–7): B1 omission-fill tests.
//!
//! A schema carrying `ColumnDefault`s is created through the library
//! `Database` API (so the defaults land in the on-disk `.schema` v2
//! file), then reopened through `Engine`. INSERTs that omit a
//! defaulted column must fill the default; explicitly targeted
//! NULLs and columns without defaults keep the NULL sentinel.

use esuyo_tsdb::repl::record::AlterOp;
use esuyo_tsdb::{
    Batch, ColumnData, ColumnDef, ColumnDefault, ColumnType, Database, Date, Engine, Error,
    LogRecord, QueryResult, RecordKind, Value,
};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn value_rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

fn col_with(name: &str, ty: ColumnType, default: Option<ColumnDefault>) -> ColumnDef {
    ColumnDef {
        name: name.to_string(),
        ty,
        id: 0,
        default,
        typmod: -1,
    }
}

/// 2026-12-11 09:00:00 UTC in nanoseconds (seed/default timestamp).
const TS_2026_12_11_09_00: i64 = 1_796_979_600_000_000_000;

#[test]
fn omission_fill_uses_on_disk_defaults() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let day = Date::new(2026, 12, 11).expect("valid date");
    {
        let db = Database::open(&root).expect("open db");
        let mut table = db
            .create_table(
                "tdef",
                vec![
                    col_with("ts", ColumnType::Timestamp, None),
                    col_with("qty", ColumnType::Long, Some(ColumnDefault::Long(42))),
                    col_with("px", ColumnType::Float, Some(ColumnDefault::Float(1.5))),
                    col_with(
                        "sym",
                        ColumnType::Symbol,
                        Some(ColumnDefault::Symbol("DFLT".to_string())),
                    ),
                    // No default: omissions fill NULL.
                    col_with("plain", ColumnType::Long, None),
                    col_with("up", ColumnType::Bool, Some(ColumnDefault::Bool(true))),
                ],
            )
            .expect("create tdef");
        // Seed row forces the on-disk `.schema` (v2, with defaults).
        table
            .append(
                day,
                Batch::new(vec![
                    ColumnData::Timestamp(vec![TS_2026_12_11_09_00]),
                    ColumnData::Long(vec![999]),
                    ColumnData::Float(vec![9.5]),
                    ColumnData::SymbolStr(vec![Some("SEED".to_string())]),
                    ColumnData::Long(vec![111]),
                    ColumnData::Bool(vec![0]),
                ]),
            )
            .expect("seed append");
        table.flush().expect("flush");
        drop(table);
        drop(db);
    }

    let engine = Engine::open(&root).expect("reopen via engine");

    // Row 1: every non-ts column omitted -> defaults fill, except
    // `plain` (no default) which fills NULL.
    ok(
        &engine,
        "INSERT INTO tdef (ts) VALUES ('2026-12-11 10:00:00')",
    );
    // Row 2: explicit NULL for a defaulted column stays NULL (the
    // default only substitutes *untargeted* columns); `plain` is
    // targeted; the rest still fill from defaults.
    ok(
        &engine,
        "INSERT INTO tdef (ts, qty, plain) VALUES \
         ('2026-12-11 10:01:00', NULL, 7)",
    );
    // Row 3: explicit values beat defaults everywhere targeted.
    ok(
        &engine,
        "INSERT INTO tdef (ts, qty, px, sym, plain, up) VALUES \
         ('2026-12-11 10:02:00', 5, 2.5, 'AAPL', 8, false)",
    );

    let rows = value_rows(
        &engine,
        "SELECT ts, qty, px, sym, plain, up FROM tdef WHERE sym != 'SEED' ORDER BY ts",
    );
    assert_eq!(rows.len(), 3, "rows: {rows:?}");
    assert_eq!(
        rows[0],
        vec![
            Value::Timestamp(1_796_983_200_000_000_000),
            Value::Long(42),
            Value::Float(1.5),
            Value::Text("DFLT".to_string()),
            Value::Null,
            Value::Bool(true),
        ],
        "omitted columns take defaults; no-default column is NULL"
    );
    assert_eq!(
        rows[1],
        vec![
            Value::Timestamp(1_796_983_260_000_000_000),
            Value::Null,
            Value::Float(1.5),
            Value::Text("DFLT".to_string()),
            Value::Long(7),
            Value::Bool(true),
        ],
        "explicit NULL is not replaced by the default"
    );
    assert_eq!(
        rows[2],
        vec![
            Value::Timestamp(1_796_983_320_000_000_000),
            Value::Long(5),
            Value::Float(2.5),
            Value::Text("AAPL".to_string()),
            Value::Long(8),
            Value::Bool(false),
        ],
        "explicit values win over defaults"
    );
}

#[test]
fn omission_fill_designated_ts_default_routes_partition() {
    // An untargeted designated timestamp column with a default
    // routes the row by that default (design §4.1 omission fill).
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let day = Date::new(2026, 12, 11).expect("valid date");
    {
        let db = Database::open(&root).expect("open db");
        let mut table = db
            .create_table(
                "tts",
                vec![
                    col_with(
                        "ts",
                        ColumnType::Timestamp,
                        Some(ColumnDefault::Timestamp(TS_2026_12_11_09_00)),
                    ),
                    col_with("qty", ColumnType::Long, None),
                ],
            )
            .expect("create tts");
        table
            .append(
                day,
                Batch::new(vec![
                    ColumnData::Timestamp(vec![TS_2026_12_11_09_00]),
                    ColumnData::Long(vec![999]),
                ]),
            )
            .expect("seed append");
        table.flush().expect("flush");
        drop(table);
        drop(db);
    }

    let engine = Engine::open(&root).expect("reopen via engine");
    // ts omitted entirely: routing + stored value come from the default.
    ok(&engine, "INSERT INTO tts (qty) VALUES (5)");
    let rows = value_rows(&engine, "SELECT ts, qty FROM tts WHERE qty != 999");
    assert_eq!(
        rows,
        vec![vec![Value::Timestamp(TS_2026_12_11_09_00), Value::Long(5)]]
    );
}

/// B3: valid ALTER statements plan successfully but report
/// `Unsupported` (execution is task B5) — and nothing is applied.
#[test]
fn alter_execute_unsupported_until_b5() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    for sql in [
        "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5",
        "ALTER TABLE t ALTER COLUMN n SET DEFAULT 7",
        "ALTER TABLE t COPY COLUMN n TO sym",
        "ALTER TABLE t REPAIR PARTITIONS",
        "ALTER TABLE t SET SORTED ts",
        "ALTER TABLE t RENAME TO t2",
    ] {
        match engine.execute(sql) {
            Err(Error::Unsupported(msg)) => {
                assert!(msg.contains("B5"), "{sql}: {msg}");
            }
            other => panic!("expected Unsupported(B5) for {sql:?}, got {other:?}"),
        }
    }
    // Schema untouched: inserts still work with the original shape.
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1)",
    );
    let rows = value_rows(&engine, "SELECT n FROM t");
    assert_eq!(rows, vec![vec![Value::Long(1)]]);
    // And the rename really did not happen.
    assert!(matches!(
        engine.execute("SELECT * FROM t2"),
        Err(Error::TableNotFound(_))
    ));
}

/// B3: planner validation matrix — invalid ALTERs fail at plan time
/// with the design §4.4/§4.7 error variants (never reach execution).
#[test]
fn alter_validation_errors() {
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)",
    );
    ok(&engine, "CREATE TABLE tless (a LONG, b SYMBOL)");
    ok(&engine, "CREATE TABLE other (ts TIMESTAMP, n LONG)");

    let err = |sql: &str| match engine.execute(sql) {
        Err(e) => e,
        Ok(r) => panic!("expected error for {sql:?}, got {r:?}"),
    };

    // Existence / duplication.
    assert!(matches!(
        err("ALTER TABLE t ADD COLUMN n LONG"),
        Error::DuplicateColumn(_)
    ));
    assert!(matches!(
        err("ALTER TABLE t DROP COLUMN nope"),
        Error::UnknownColumn(_)
    ));
    assert!(matches!(
        err("ALTER TABLE nope ADD COLUMN x LONG"),
        Error::TableNotFound(_)
    ));
    assert!(matches!(
        err("ALTER TABLE nope RENAME TO x"),
        Error::TableNotFound(_)
    ));
    // IF EXISTS on a missing table plans as a noop (B5 at execute).
    match engine.execute("ALTER TABLE IF EXISTS nope ADD COLUMN x LONG") {
        Err(Error::Unsupported(msg)) => assert!(msg.contains("B5"), "{msg}"),
        other => panic!("expected Unsupported(B5), got {other:?}"),
    }

    // Designated / clustered dependents (design §4.7).
    assert!(matches!(
        err("ALTER TABLE t DROP COLUMN ts"),
        Error::DependentColumn(_)
    ));
    assert!(matches!(
        err("ALTER TABLE t DROP COLUMN sym"),
        Error::DependentColumn(_)
    ));
    assert!(matches!(
        err("ALTER TABLE t ALTER COLUMN sym SET DATA TYPE LONG"),
        Error::DependentColumn(_)
    ));
    assert!(matches!(
        err("ALTER TABLE tless ADD COLUMN ts2 TIMESTAMP"),
        Error::DependentColumn(_)
    ));
    assert!(matches!(
        err("ALTER TABLE t ALTER COLUMN ts SET DATA TYPE LONG"),
        Error::Unsupported(_)
    ));

    // Implicit retype outside the §4.4 matrix: TypeError (42804).
    assert!(matches!(
        err("ALTER TABLE tless ALTER COLUMN b SET DATA TYPE LONG"),
        Error::TypeError(_)
    ));
    assert!(matches!(
        err("ALTER TABLE t ALTER COLUMN n SET DATA TYPE SYMBOL"),
        Error::TypeError(_)
    ));

    // DEFAULT expressions: volatile and bad casts rejected.
    assert!(matches!(
        err("ALTER TABLE t ALTER COLUMN n SET DEFAULT now()"),
        Error::Unsupported(_)
    ));
    assert!(matches!(
        err("ALTER TABLE t ALTER COLUMN n SET DEFAULT 'abc'"),
        Error::TypeError(_)
    ));

    // Custom forms: shape guards.
    assert!(matches!(
        err("ALTER TABLE t REORDER COLUMNS (ts, sym)"),
        Error::InvalidName(_)
    ));
    assert!(matches!(
        err("ALTER TABLE t REORDER COLUMNS (sym, ts, n)"),
        Error::InvalidName(_)
    ));
    assert!(matches!(
        err("ALTER TABLE t SET GROUPED n"),
        Error::InvalidName(_)
    ));
    assert!(matches!(
        err("ALTER TABLE t SET CLUSTERED n"),
        Error::InvalidName(_)
    ));
    assert!(matches!(
        err("ALTER TABLE t SET SORTED n"),
        Error::Unsupported(_)
    ));
    assert!(matches!(
        err("ALTER TABLE t DROP CLUSTERED n"),
        Error::Unsupported(_)
    ));

    // RENAME: mixed operations and existing target.
    assert!(matches!(
        err("ALTER TABLE t RENAME TO t2, ADD COLUMN x LONG"),
        Error::Unsupported(_)
    ));
    assert!(matches!(
        err("ALTER TABLE t RENAME TO other"),
        Error::TableExists(_)
    ));
}

/// §4.9: `pg_attribute.attmissingval`/`atthasdef` and
/// `information_schema.columns.column_default` render SQL literals
/// of the on-disk column defaults.
#[test]
fn pg_catalog_renders_column_defaults() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let day = Date::new(2026, 12, 11).expect("valid date");
    {
        let db = Database::open(&root).expect("open db");
        let mut table = db
            .create_table(
                "tpg",
                vec![
                    col_with("ts", ColumnType::Timestamp, None),
                    col_with("qty", ColumnType::Long, Some(ColumnDefault::Long(42))),
                    col_with("px", ColumnType::Float, Some(ColumnDefault::Float(1.5))),
                    col_with(
                        "pinf",
                        ColumnType::Float,
                        Some(ColumnDefault::Float(f64::INFINITY)),
                    ),
                    col_with(
                        "sym",
                        ColumnType::Symbol,
                        Some(ColumnDefault::Symbol("O'Brien".to_string())),
                    ),
                    col_with("up", ColumnType::Bool, Some(ColumnDefault::Bool(true))),
                    col_with("plain", ColumnType::Long, None),
                ],
            )
            .expect("create tpg");
        table
            .append(
                day,
                Batch::new(vec![
                    ColumnData::Timestamp(vec![TS_2026_12_11_09_00]),
                    ColumnData::Long(vec![1]),
                    ColumnData::Float(vec![0.5]),
                    ColumnData::Float(vec![2.5]),
                    ColumnData::SymbolStr(vec![Some("SEED".to_string())]),
                    ColumnData::Bool(vec![0]),
                    ColumnData::Long(vec![3]),
                ]),
            )
            .expect("seed append");
        table.flush().expect("flush");
        drop(table);
        drop(db);
    }

    let engine = Engine::open(&root).expect("reopen via engine");

    let text = |v: &str| Value::Text(v.to_string());
    let rows = value_rows(
        &engine,
        "SELECT attname, attmissingval, atthasdef FROM pg_attribute \
         WHERE attrelid = 'tpg'::regclass AND attnum > 0 ORDER BY attnum",
    );
    assert_eq!(
        rows,
        vec![
            vec![text("ts"), Value::Null, Value::Bool(false)],
            vec![text("qty"), text("42"), Value::Bool(true)],
            vec![text("px"), text("1.5"), Value::Bool(true)],
            vec![text("pinf"), text("'Infinity'"), Value::Bool(true)],
            vec![text("sym"), text("'O''Brien'"), Value::Bool(true)],
            vec![text("up"), text("true"), Value::Bool(true)],
            vec![text("plain"), Value::Null, Value::Bool(false)],
        ]
    );

    let rows = value_rows(
        &engine,
        "SELECT column_name, column_default FROM information_schema.columns \
         WHERE table_name = 'tpg' ORDER BY ordinal_position",
    );
    assert_eq!(
        rows,
        vec![
            vec![text("ts"), Value::Null],
            vec![text("qty"), text("42")],
            vec![text("px"), text("1.5")],
            vec![text("pinf"), text("'Infinity'")],
            vec![text("sym"), text("'O''Brien'")],
            vec![text("up"), text("true")],
            vec![text("plain"), Value::Null],
        ]
    );
}

/// B2: the WAL kinds exist and round-trip, but applying one is an
/// explicit `Unsupported` until the B4 apply implementation lands —
/// never a silent no-op that would advance past a schema change.
#[test]
fn alter_kinds_apply_unsupported_until_b4() {
    let schema = vec![col_with("n", ColumnType::Long, None)];
    let cases = [
        RecordKind::AlterTable {
            txid: 7,
            table: "t".to_string(),
            expected_version: 1,
            final_schema: schema.clone(),
            final_cluster_by: None,
            ops: vec![AlterOp::AddColumn { id: 1 }],
        },
        RecordKind::RenameTable {
            txid: 8,
            table_id: 12_639_000,
            old_name: "t".to_string(),
            new_name: "t2".to_string(),
        },
        RecordKind::RepairPartitions {
            txid: 9,
            table: "t".to_string(),
            schema_version: 1,
        },
    ];
    for kind in cases {
        let engine = Engine::in_memory();
        let record = LogRecord::new(1, 1, kind);
        match engine.apply_log_record(&record) {
            Err(Error::Unsupported(msg)) => {
                assert!(msg.contains("B4"), "unexpected message: {msg}");
            }
            other => panic!("expected Unsupported, got {other:?}"),
        }
    }
}
