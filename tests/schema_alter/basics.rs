use super::*;

/// Serializes every ALTER-executing test in this file: the ALTER
/// fault hook is process-global, so an armed fault must never be
/// consumed by (or break) a concurrent test's ALTER. Same
/// pattern as `tests/repl_apply.rs::tx_lock`.
static ALTER_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub(super) fn alter_test_lock() -> std::sync::MutexGuard<'static, ()> {
    match ALTER_TEST_LOCK.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

pub(super) fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

pub(super) fn value_rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

pub(super) fn col_with(name: &str, ty: ColumnType, default: Option<ColumnDefault>) -> ColumnDef {
    ColumnDef {
        name: name.to_string(),
        ty,
        id: 0,
        default,
        typmod: -1,
    }
}

/// 2026-12-11 09:00:00 UTC in nanoseconds (seed/default timestamp).
pub(super) const TS_2026_12_11_09_00: i64 = 1_796_979_600_000_000_000;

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

/// B5: ALTER execution applies on mem and disk engines —
/// add/copy/rename-column/retype (USING + implicit)/drop/
/// set-default/reorder/grouped/sorted/rename-table/repair, with
/// data preserved and new-shape inserts working afterwards.
#[test]
fn alter_applies_on_mem_and_disk() {
    let _g = alter_test_lock();
    // ---- mem ----
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1), ('2026-12-11 11:00:00', 'B', 2)",
    );
    ok(&engine, "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5");
    assert_eq!(
        value_rows(&engine, "SELECT px FROM t ORDER BY ts"),
        vec![vec![Value::Float(1.5)], vec![Value::Float(1.5)]]
    );
    ok(&engine, "ALTER TABLE t COPY COLUMN n TO n_copy");
    assert_eq!(
        value_rows(&engine, "SELECT n_copy FROM t ORDER BY ts"),
        vec![vec![Value::Long(1)], vec![Value::Long(2)]]
    );
    ok(&engine, "ALTER TABLE t RENAME COLUMN n TO qty");
    assert_eq!(
        value_rows(&engine, "SELECT qty FROM t ORDER BY ts"),
        vec![vec![Value::Long(1)], vec![Value::Long(2)]]
    );
    ok(
        &engine,
        "ALTER TABLE t ALTER COLUMN qty SET DATA TYPE DOUBLE USING qty * 10",
    );
    assert_eq!(
        value_rows(&engine, "SELECT qty FROM t ORDER BY ts"),
        vec![
            vec![Value::Float(10.0)],
            vec![vec![Value::Float(20.0)]][0].clone()
        ]
    );
    ok(&engine, "ALTER TABLE t ALTER COLUMN px SET DATA TYPE LONG");
    assert_eq!(
        value_rows(&engine, "SELECT px FROM t ORDER BY ts"),
        vec![vec![Value::Long(2)], vec![Value::Long(2)]]
    );
    ok(&engine, "ALTER TABLE t DROP COLUMN n_copy");
    let rows = value_rows(&engine, "SELECT * FROM t ORDER BY ts");
    assert_eq!(rows[0].len(), 4, "dropped column gone: {rows:?}");
    ok(&engine, "ALTER TABLE t ALTER COLUMN px SET DEFAULT 7");
    ok(
        &engine,
        "INSERT INTO t (ts, sym, qty) VALUES ('2026-12-11 12:00:00', 'C', 3.0)",
    );
    assert_eq!(
        value_rows(&engine, "SELECT px FROM t ORDER BY ts"),
        vec![
            vec![Value::Long(2)],
            vec![Value::Long(2)],
            vec![Value::Long(7)]
        ],
        "SET DEFAULT fills future omissions only"
    );

    // ---- disk (standalone) ----
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open");
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1), \
         ('2026-12-11 11:00:00', 'B', 2), ('2026-12-12 10:00:00', 'A', 3)",
    );
    ok(&engine, "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5");
    assert_eq!(
        value_rows(&engine, "SELECT px FROM t ORDER BY ts"),
        vec![vec![Value::Float(1.5)]; 3]
    );
    ok(&engine, "ALTER TABLE t COPY COLUMN n TO n_copy");
    ok(&engine, "ALTER TABLE t RENAME COLUMN n TO qty");
    ok(
        &engine,
        "ALTER TABLE t ALTER COLUMN qty SET DATA TYPE DOUBLE USING qty * 10",
    );
    assert_eq!(
        value_rows(&engine, "SELECT qty FROM t ORDER BY ts"),
        vec![
            vec![Value::Float(10.0)],
            vec![Value::Float(20.0)],
            vec![Value::Float(30.0)]
        ]
    );
    ok(&engine, "ALTER TABLE t ALTER COLUMN px SET DATA TYPE LONG");
    ok(&engine, "ALTER TABLE t DROP COLUMN n_copy");
    assert_eq!(value_rows(&engine, "SELECT * FROM t")[0].len(), 4);
    ok(&engine, "ALTER TABLE t ALTER COLUMN px SET DEFAULT 7");
    ok(
        &engine,
        "INSERT INTO t (ts, sym, qty) VALUES ('2026-12-12 11:00:00', 'C', 4.0)",
    );
    assert_eq!(
        value_rows(&engine, "SELECT px FROM t ORDER BY ts"),
        vec![
            vec![Value::Long(2)],
            vec![Value::Long(2)],
            vec![Value::Long(2)],
            vec![Value::Long(7)]
        ]
    );
    ok(&engine, "ALTER TABLE t ALTER COLUMN px DROP DEFAULT");
    ok(
        &engine,
        "INSERT INTO t (ts, sym, qty) VALUES ('2026-12-12 12:00:00', 'D', 5.0)",
    );
    let rows = value_rows(&engine, "SELECT px FROM t ORDER BY ts");
    assert_eq!(
        rows[4],
        vec![Value::Null],
        "DROP DEFAULT: omission is NULL again"
    );
    // REORDER is metadata-only: SELECT * follows the new order. The
    // designated timestamp must keep its position (design §4.7).
    ok(&engine, "ALTER TABLE t REORDER COLUMNS (ts, sym, px, qty)");
    let rows = value_rows(&engine, "SELECT * FROM t ORDER BY ts");
    assert_eq!(
        rows[0],
        vec![
            Value::Timestamp(1_796_983_200_000_000_000),
            Value::Text("A".to_string()),
            Value::Long(2),
            Value::Float(10.0),
        ]
    );
    // Grouped/sorted attribute ALTERs.
    ok(&engine, "ALTER TABLE t SET GROUPED sym");
    assert!(
        !find_files(&root, "sym.gidx").is_empty(),
        "SET GROUPED persists sym.gidx"
    );
    ok(&engine, "ALTER TABLE t DROP GROUPED sym");
    ok(&engine, "ALTER TABLE t SET SORTED ts");
    ok(&engine, "ALTER TABLE t DROP SORTED ts");
    ok(&engine, "ALTER TABLE t SET SORTED ts");
    // Rename table (post-reorder column order is ts, sym, px, qty).
    ok(&engine, "ALTER TABLE t RENAME TO t2");
    assert!(matches!(
        engine.execute("SELECT * FROM t"),
        Err(Error::TableNotFound(_))
    ));
    ok(
        &engine,
        "INSERT INTO t2 VALUES ('2026-12-13 10:00:00', 'E', 9, 6.0)",
    );
    ok(&engine, "ALTER TABLE t2 REPAIR PARTITIONS");
    assert_eq!(value_rows(&engine, "SELECT sym FROM t2").len(), 6);
    drop(engine);
    // Reopen: discovery sees the final schema from the .schema files.
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(
        value_rows(&engine, "SELECT px FROM t2 ORDER BY ts")[0],
        vec![Value::Long(2)]
    );
    assert_eq!(value_rows(&engine, "SELECT sym FROM t2").len(), 6);
}

/// Walk the db root (bounded depth) collecting files named `name`.
pub(super) fn find_files(root: &Path, name: &str) -> Vec<PathBuf> {
    fn walk(dir: &Path, name: &str, out: &mut Vec<PathBuf>, depth: usize) {
        if depth > 4 {
            return;
        }
        let Ok(rd) = fs::read_dir(dir) else { return };
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                walk(&p, name, out, depth + 1);
            } else if p.file_name().is_some_and(|n| n == name) {
                out.push(p);
            }
        }
    }
    let mut out = Vec::new();
    walk(root, name, &mut out, 0);
    // Sorted, so callers never depend on directory order (#679).
    out.sort();
    out
}

/// B3: planner validation matrix — invalid ALTERs fail at plan time
/// with the design §4.4/§4.7 error variants (never reach execution).
#[test]
fn alter_validation_errors() {
    let _g = alter_test_lock();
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
    // IF EXISTS on a missing table is a noop: B5 execute returns a
    // successful ALTER command without logging or bumping a version.
    match engine.execute("ALTER TABLE IF EXISTS nope ADD COLUMN x LONG") {
        Ok(QueryResult::Command { tag, .. }) => assert_eq!(tag, "ALTER TABLE"),
        other => panic!("expected no-op ALTER command, got {other:?}"),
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

    // DEFAULT expressions: volatile and bad casts rejected at DDL time
    // (volatile default on a matching type is accepted; see constraints).
    assert!(matches!(
        err("ALTER TABLE t ALTER COLUMN n SET DEFAULT now()"),
        Error::TypeError(_)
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
            vec![text("qty"), Value::Null, Value::Bool(true)],
            vec![text("px"), Value::Null, Value::Bool(true)],
            vec![text("pinf"), Value::Null, Value::Bool(true)],
            vec![text("sym"), Value::Null, Value::Bool(true)],
            vec![text("up"), Value::Null, Value::Bool(true)],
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

/// B4: the schema-change WAL kinds now apply (no `Unsupported`) and
/// are idempotent under replay — never a silent no-op that would
/// advance past a schema change, and never a second application.
#[test]
fn alter_kinds_apply_after_b4() {
    // REPAIR_PARTITIONS: applies and replays cleanly.
    {
        let engine = Engine::in_memory();
        ok(&engine, "CREATE TABLE t (n LONG)");
        let rec = LogRecord::new(
            1,
            1,
            RecordKind::RepairPartitions {
                txid: 9,
                table: "t".to_string(),
                schema_version: 1,
            },
        );
        engine.apply_log_record(&rec).expect("repair apply");
        engine.apply_log_record(&rec).expect("repair replay");
    }
    // RENAME_TABLE: applies, replays, and the new name is queryable.
    {
        let engine = Engine::in_memory();
        ok(&engine, "CREATE TABLE t (n LONG)");
        let rec = LogRecord::new(
            1,
            1,
            RecordKind::RenameTable {
                txid: 8,
                table_id: 0,
                old_name: "t".to_string(),
                new_name: "t2".to_string(),
            },
        );
        engine.apply_log_record(&rec).expect("rename apply");
        assert!(matches!(
            engine.execute("SELECT * FROM t"),
            Err(Error::TableNotFound(_))
        ));
        ok(&engine, "SELECT * FROM t2");
        engine.apply_log_record(&rec).expect("rename replay");
    }
    // ALTER_TABLE: applies the new shape, replays as a no-op, and
    // post-ALTER INSERTs use the new shape.
    {
        let engine = Engine::in_memory();
        ok(&engine, "CREATE TABLE t (n LONG)");
        let final_schema = vec![
            col_with("n", ColumnType::Long, None),
            col_with("px", ColumnType::Float, None),
        ];
        let rec = LogRecord::new(
            1,
            1,
            RecordKind::AlterTable {
                txid: 7,
                table: "t".to_string(),
                expected_version: 1,
                final_schema: final_schema.clone(),
                final_cluster_by: None,
                ops: vec![AlterOp::AddColumn { id: 2 }],
            },
        );
        engine.apply_log_record(&rec).expect("alter apply");
        engine.apply_log_record(&rec).expect("alter replay");
        ok(&engine, "INSERT INTO t VALUES (1, 2.5)");
        assert_eq!(
            value_rows(&engine, "SELECT n, px FROM t"),
            vec![vec![Value::Long(1), Value::Float(2.5)]]
        );
    }
}

/// Regression (Raft soak, node3): a committed `RenameTable` record replayed
/// after the renamed table was already dropped must be an idempotent no-op,
/// not a fatal `Error::LogGap`. A fatal apply fail-stops the Raft core and
/// leaves the follower in `ServerState::Shutdown` with its SQL port still
/// listening, permanently removing it from quorum.
#[test]
fn rename_replay_after_drop_is_idempotent_not_fatal() {
    let engine = Engine::in_memory();
    ok(&engine, "CREATE TABLE t (n LONG)");
    let rec = LogRecord::new(
        1,
        1,
        RecordKind::RenameTable {
            txid: 8,
            table_id: 0,
            old_name: "t".to_string(),
            new_name: "t2".to_string(),
        },
    );
    // First apply performs the rename.
    engine.apply_log_record(&rec).expect("rename apply");
    ok(&engine, "SELECT * FROM t2");
    // The renamed table is dropped, so neither old nor new name exists.
    ok(&engine, "DROP TABLE t2");
    // Replaying the old rename must be harmless, not a fatal log gap.
    engine
        .apply_log_record(&rec)
        .expect("rename replay after drop must not fail-stop raft");
}

/// B5: the remaining §4.2 ALTER kinds also apply on the in-memory
/// backend (REORDER, DROP DEFAULT, SET/DROP GROUPED, SET/DROP SORTED,
/// SET/DROP CLUSTERED, REPAIR, RENAME TABLE). They must not disturb the
/// data or leave the table unqueryable.
#[test]
fn alter_mem_remaining_ops() {
    let _g = alter_test_lock();
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)",
    );
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1), ('2026-12-11 11:00:00', 'B', 2)",
    );
    // REORDER keeps the designated ts at position 0.
    ok(&engine, "ALTER TABLE t REORDER COLUMNS (ts, n, sym)");
    assert_eq!(
        value_rows(&engine, "SELECT * FROM t ORDER BY ts")[0],
        vec![
            Value::Timestamp(1_796_983_200_000_000_000),
            Value::Long(1),
            Value::Text("A".to_string()),
        ]
    );
    // DROP DEFAULT / SET DEFAULT round trip.
    ok(&engine, "ALTER TABLE t ALTER COLUMN n SET DEFAULT 7");
    ok(&engine, "ALTER TABLE t ALTER COLUMN n DROP DEFAULT");
    // GROUPED / SORTED / CLUSTERED attribute ops are accepted on mem
    // (no files to rewrite; only the catalog schema/config changes).
    ok(&engine, "ALTER TABLE t SET GROUPED sym");
    ok(&engine, "ALTER TABLE t DROP GROUPED sym");
    ok(&engine, "ALTER TABLE t SET SORTED ts");
    ok(&engine, "ALTER TABLE t DROP SORTED ts");
    ok(&engine, "ALTER TABLE t DROP CLUSTERED sym");
    ok(&engine, "ALTER TABLE t SET CLUSTERED sym");
    // REPAIR and RENAME TABLE work on mem too.
    ok(&engine, "ALTER TABLE t REPAIR PARTITIONS");
    ok(&engine, "ALTER TABLE t RENAME TO t2");
    assert_eq!(value_rows(&engine, "SELECT n FROM t2 ORDER BY ts").len(), 2);
    ok(
        &engine,
        "INSERT INTO t2 VALUES ('2026-12-11 12:00:00', 3, 'C')",
    );
    assert_eq!(value_rows(&engine, "SELECT n FROM t2 ORDER BY ts").len(), 3);
}

/// #308: ALTER RENAME COLUMN must certify the renamed column's
/// files in the staging generation's `.checksums` in the same
/// publish. The flip-time sidecar writer reads the pre-rename
/// `.schema`, so without a post-flip re-certification the renamed
/// TEXT column (`col2` offsets + `col2~var` blob) is absent from
/// `.checksums` until a later checkpoint.
#[test]
fn alter_rename_column_certifies_renamed_sidecars_308() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE tt (ts TIMESTAMP, col TEXT, extra TEXT, n LONG)",
    );
    ok(
        &engine,
        "INSERT INTO tt VALUES \
         ('2026-12-11 10:00:00', 'alpha', 'one', 1), \
         ('2026-12-11 11:00:00', 'beta', 'two', 2), \
         ('2026-12-11 12:00:00', 'alpha', 'one', 3)",
    );
    ok(&engine, "ALTER TABLE tt RENAME COLUMN col TO col2");
    // Answers stay exact after the rename.
    assert_eq!(
        value_rows(&engine, "SELECT col2 FROM tt ORDER BY n"),
        vec![
            vec![Value::Text("alpha".to_string())],
            vec![Value::Text("beta".to_string())],
            vec![Value::Text("alpha".to_string())],
        ]
    );
    drop(engine);

    // Locate the CURRENT generation of tt's partition and require
    // its `.checksums` to list the renamed column's files.
    fn collect(dir: &Path, out: &mut Vec<PathBuf>) {
        if let Ok(rd) = fs::read_dir(dir) {
            for entry in rd.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    collect(&path, out);
                } else if path.file_name().is_some_and(|n| n == "CURRENT") {
                    out.push(path);
                }
            }
        }
    }
    let mut currents = Vec::new();
    collect(&root, &mut currents);
    assert!(!currents.is_empty(), "no CURRENT generation under {root:?}");
    let mut examined = 0usize;
    for current in &currents {
        let part_root = current.parent().expect("partition root");
        let gen = fs::read_to_string(current)
            .expect("read CURRENT")
            .trim()
            .to_string();
        let checksums = part_root.join(&gen).join(".checksums");
        let text = fs::read_to_string(&checksums)
            .unwrap_or_else(|e| panic!("current generation .checksums unreadable: {e}"));
        examined += 1;
        for want in ["col2 ", "col2~var "] {
            assert!(
                text.lines().any(|l| l.starts_with(want)),
                "#308: {checksums:?} must certify {want:?}; got:\n{text}"
            );
        }
        // The pre-rename names must not linger as certified entries.
        assert!(
            !text.lines().any(|l| l.starts_with("col ")),
            "#308: stale `col` entry in {checksums:?}:\n{text}"
        );
    }
    eprintln!("alter-rename certification examined: N={examined}");
}
