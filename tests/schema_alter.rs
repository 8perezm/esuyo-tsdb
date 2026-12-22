//! Schema v2 / ALTER (design §§4–7): B1 omission-fill tests.
//!
//! A schema carrying `ColumnDefault`s is created through the library
//! `Database` API (so the defaults land in the on-disk `.schema` v2
//! file), then reopened through `Engine`. INSERTs that omit a
//! defaulted column must fill the default; explicitly targeted
//! NULLs and columns without defaults keep the NULL sentinel.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::record::AlterOp;
use esuyo_tsdb::repl::state::Role;
#[cfg(feature = "fault-inject")]
use esuyo_tsdb::{
    set_alter_fault, ALTER_FAULT_AFTER_FLIP, ALTER_FAULT_AFTER_MARKER, ALTER_FAULT_MID_BUILD,
    ALTER_FAULT_MID_SCHEMA, ALTER_FAULT_PRE_FLIP,
};
use esuyo_tsdb::{
    Batch, ColumnData, ColumnDef, ColumnDefault, ColumnType, Database, Date, Decimal, Engine,
    EngineOptions, Error, LogRecord, QueryResult, RecordKind, ReplConfig, ReplState, Value,
    FLOAT_NULL, INT_NULL, LONG_NULL, REAL_NULL, SHORT_NULL,
};

/// Serializes every ALTER-executing test in this file: the ALTER
/// fault hook is process-global, so an armed fault must never be
/// consumed by (or break) a concurrent test's ALTER. Same
/// pattern as `tests/repl_apply.rs::tx_lock`.
static ALTER_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn alter_test_lock() -> std::sync::MutexGuard<'static, ()> {
    match ALTER_TEST_LOCK.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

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
fn find_files(root: &Path, name: &str) -> Vec<PathBuf> {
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

// ---------------------------------------------------------------------------
// B4 durability: crash/restart replay after every ALTER kind
// ---------------------------------------------------------------------------

/// A manual-WAL engine whose persisted `applied_seq` stays at 0 while
/// writes happen (set_applied is in-memory only). Dropping and reopening
/// therefore replays the whole log from the original CreateTable — the
// superseded-ancestor hazard from task B4.
fn replicated_engine(root: &Path) -> (Engine, Arc<ReplState>) {
    let cfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), cfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine = Engine::open_with_options(root, opts).expect("replicated engine");
    (engine, state)
}

fn count_rows(engine: &Engine, table: &str) -> i64 {
    match ok(engine, &format!("SELECT COUNT(*) FROM {table}")) {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            other => panic!("unexpected count {other:?}"),
        },
        other => panic!("unexpected {other:?}"),
    }
}

/// Task B4: after each ALTER kind, kill (drop) and restart. Replay
/// reaches the original `CreateTable` while the catalog already holds
/// a later schema generation; replay must recognise it as a superseded
/// ancestor and skip it, not replace the table (which would drop its
/// data). `applied_seq` is persisted only at replay completion, so a
/// fresh root naturally replays from seq 1.
#[test]
fn alter_replay_survives_crash_replicated() {
    let _g = alter_test_lock();
    let cases: &[(&str, &str, &str, &str)] = &[
        (
            "add",
            "t",
            "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5",
            "SELECT px FROM t ORDER BY ts",
        ),
        (
            "drop",
            "t",
            "ALTER TABLE t DROP COLUMN n",
            "SELECT ts, sym FROM t ORDER BY ts",
        ),
        (
            "rename_col",
            "t",
            "ALTER TABLE t RENAME COLUMN n TO qty",
            "SELECT qty FROM t ORDER BY ts",
        ),
        (
            "copy",
            "t",
            "ALTER TABLE t COPY COLUMN n TO n_copy",
            "SELECT n_copy FROM t ORDER BY ts",
        ),
        (
            "retype",
            "t",
            "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE USING n * 10",
            "SELECT n FROM t ORDER BY ts",
        ),
        (
            "set_default",
            "t",
            "ALTER TABLE t ALTER COLUMN n SET DEFAULT 7",
            "SELECT n FROM t ORDER BY ts",
        ),
        (
            "reorder",
            "t",
            "ALTER TABLE t REORDER COLUMNS (ts, n, sym)",
            "SELECT * FROM t ORDER BY ts",
        ),
        (
            "rename_table",
            "t2",
            "ALTER TABLE t RENAME TO t2",
            "SELECT n FROM t2 ORDER BY ts",
        ),
        (
            "repair",
            "t",
            "ALTER TABLE t REPAIR PARTITIONS",
            "SELECT n FROM t ORDER BY ts",
        ),
    ];
    for (name, table, alter, query) in cases {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let (engine, _state) = replicated_engine(&root);
            ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
            ok(
                &engine,
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1), \
                 ('2026-12-11 11:00:00', 'B', 2)",
            );
            ok(&engine, alter);
        } // crash: no explicit persist, so replay restarts at the original CREATE
        let (engine, _state) = replicated_engine(&root);
        assert_eq!(
            count_rows(&engine, table),
            2,
            "{name}: rows lost after replay"
        );
        assert_eq!(
            value_rows(&engine, &format!("SELECT sym FROM {table} ORDER BY ts")),
            vec![
                vec![Value::Text("A".to_string())],
                vec![Value::Text("B".to_string())]
            ],
            "{name}: seed rows changed after replay"
        );
        // The altered column still answers queries with its new shape.
        let altered = value_rows(&engine, query);
        assert_eq!(altered.len(), 2, "{name}: altered column lost after replay");
        // Post-restart INSERTs keep working against the replayed handle.
        ok(
            &engine,
            &format!("INSERT INTO {table} (ts, sym) VALUES ('2026-12-11 12:00:00', 'C')"),
        );
        assert_eq!(
            count_rows(&engine, table),
            3,
            "{name}: post-restart insert failed"
        );
    }
}

/// Standalone twin of the crash test: ALTER journals are deleted after
/// a successful publish, so reopen discovers the final `.schema` and
/// every partition's data generation directly.
#[test]
fn alter_replay_survives_crash_standalone() {
    let _g = alter_test_lock();
    let alters: &[(&str, &str)] = &[
        ("add", "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5"),
        ("drop", "ALTER TABLE t DROP COLUMN n"),
        ("rename_col", "ALTER TABLE t RENAME COLUMN n TO qty"),
        ("copy", "ALTER TABLE t COPY COLUMN n TO n_copy"),
        (
            "retype",
            "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE USING n * 10",
        ),
        ("set_default", "ALTER TABLE t ALTER COLUMN n SET DEFAULT 7"),
        ("reorder", "ALTER TABLE t REORDER COLUMNS (ts, n, sym)"),
        ("rename_table", "ALTER TABLE t RENAME TO t2"),
        ("repair", "ALTER TABLE t REPAIR PARTITIONS"),
    ];
    for (name, alter) in alters {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let engine = Engine::open(&root).expect("open");
            ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
            ok(
                &engine,
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1), \
                 ('2026-12-11 11:00:00', 'B', 2)",
            );
            ok(&engine, alter);
        }
        let table = if *name == "rename_table" { "t2" } else { "t" };
        let engine = Engine::open(&root).expect("reopen");
        assert_eq!(
            count_rows(&engine, table),
            2,
            "{name}: rows lost after restart"
        );
        assert_eq!(
            value_rows(&engine, &format!("SELECT sym FROM {table} ORDER BY ts")),
            vec![
                vec![Value::Text("A".to_string())],
                vec![Value::Text("B".to_string())]
            ],
            "{name}: seed rows changed after restart"
        );
    }
}

/// Task B4: a default-only ALTER has empty ops but is NOT a noop — the
/// new default rides in `final_schema`, so it must be persisted (schema
/// version bump + `.schema` rewrite) and survive a restart.
#[test]
fn default_only_alter_persists_across_restart() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    {
        let engine = Engine::open(&root).expect("open");
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, n LONG)");
        ok(&engine, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)");
        ok(&engine, "ALTER TABLE t ALTER COLUMN n SET DEFAULT 7");
        ok(&engine, "INSERT INTO t (ts) VALUES ('2026-12-11 11:00:00')");
    }
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(
        value_rows(&engine, "SELECT n FROM t ORDER BY ts"),
        vec![vec![Value::Long(1)], vec![Value::Long(7)]],
        "SET DEFAULT with empty ops must be durable"
    );
    // The version bumped: a later DROP COLUMN assigns no new ids, but a
    // subsequent ADD COLUMN gets id 3 (ts=1, n=2 never reused).
    ok(&engine, "ALTER TABLE t DROP COLUMN n");
    ok(&engine, "ALTER TABLE t ADD COLUMN m LONG");
    ok(&engine, "INSERT INTO t (ts) VALUES ('2026-12-11 12:00:00')");
    assert_eq!(
        value_rows(&engine, "SELECT m FROM t ORDER BY ts").last(),
        Some(&vec![Value::Null]),
        "new column after restart has no stale default"
    );
}

/// PG-wire insert storm during an ALTER (review fix 2): a client
/// inserts continuously, alternating simple and extended
/// protocol, while the ALTER publishes. Returns
/// `(first_client_error, inserted_ok, error_count)`; the server
/// must retry SchemaChanged internally so the client sees ZERO
/// errors.
#[cfg(feature = "server")]
async fn pg_insert_storm_during_alter(
    engine: Arc<Engine>,
    replication: Option<Arc<ReplState>>,
    alter_sql: &'static str,
) -> (Option<String>, u64, u64) {
    use std::sync::atomic::AtomicU64;
    use tokio_postgres::NoTls;

    let cfg = esuyo_tsdb::pg::PgConfig {
        listen: "127.0.0.1:0".parse().expect("loopback addr"),
        user: "esuyo".to_string(),
        password: None,
        auth: esuyo_tsdb::pg::AuthMode::Trust,
        max_connections: 100,
        idle_timeout_secs: 0,
        statement_timeout_ms: 0,
        max_message_bytes: 16 * 1024 * 1024,
        log_queries: false,
        replication,
        copy_chunk_rows: 100_000,
        result_memory_limit_bytes: 0,
        ..Default::default()
    };
    let server = esuyo_tsdb::pg::start(Arc::clone(&engine), cfg)
        .await
        .expect("pg server starts");
    let addr = server.local_addr();
    let mut client_cfg = tokio_postgres::Config::new();
    client_cfg.host("127.0.0.1");
    client_cfg.port(addr.port());
    client_cfg.user("esuyo");
    client_cfg.dbname("esuyo");
    let (client, conn) = client_cfg.connect(NoTls).await.expect("pg client connects");
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let stop = Arc::new(AtomicBool::new(false));
    let inserted = Arc::new(AtomicU64::new(0));
    let errors = Arc::new(AtomicU64::new(0));
    let first_error: Arc<std::sync::Mutex<Option<String>>> = Arc::new(std::sync::Mutex::new(None));
    let writer = {
        let stop = Arc::clone(&stop);
        let inserted = Arc::clone(&inserted);
        let errors = Arc::clone(&errors);
        let first_error = Arc::clone(&first_error);
        tokio::spawn(async move {
            let mut i: i64 = 1_000_000;
            let mut simple = true;
            while !stop.load(Ordering::Relaxed) {
                let outcome: Result<(), tokio_postgres::Error> = if simple {
                    let sql = format!(
                        "INSERT INTO t (ts, sym, n) VALUES \
                         ('2026-12-11 12:00:00', 'W', {i})"
                    );
                    client.simple_query(&sql).await.map(|_| ())
                } else {
                    // Extended protocol (Parse/Bind/Execute). Literal
                    // values: the server leaves bind-parameter types
                    // Unknown, which tokio-postgres cannot serialize
                    // Rust types against.
                    let sql = format!(
                        "INSERT INTO t (ts, sym, n) VALUES \
                         ('2026-12-11 12:00:00', 'W', {i})"
                    );
                    client.execute(sql.as_str(), &[]).await.map(|_| ())
                };
                match outcome {
                    Ok(()) => {
                        inserted.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(e) => {
                        errors.fetch_add(1, Ordering::Relaxed);
                        let mut guard = first_error.lock().unwrap();
                        if guard.is_none() {
                            *guard = Some(format!(
                                "{e:?} sqlstate={:?}",
                                e.as_db_error().map(|d| d.code().code().to_string())
                            ));
                        }
                    }
                }
                simple = !simple;
                i += 1;
            }
        })
    };

    let alter_engine = Arc::clone(&engine);
    let alter_res = tokio::task::spawn_blocking(move || alter_engine.execute(alter_sql))
        .await
        .expect("alter task joined");
    alter_res.unwrap_or_else(|e| panic!("ALTER failed: {e}"));
    tokio::time::sleep(Duration::from_millis(150)).await;
    stop.store(true, Ordering::Relaxed);
    let _ = writer.await;
    server.shutdown().await;
    let first = first_error.lock().unwrap().take();
    (
        first,
        inserted.load(Ordering::Relaxed),
        errors.load(Ordering::Relaxed),
    )
}

fn seed_ten_dates(engine: &Engine) {
    ok(engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    // 10 dates x 2000 rows: the publish window (10 flips + schema
    // writes) is wide enough that a continuous writer is
    // guaranteed to arrive mid-publish.
    for d in 11..=20u32 {
        let mut values = String::with_capacity(2000 * 44);
        for i in 0..2000 {
            if i != 0 {
                values.push_str(", ");
            }
            values.push_str(&format!(
                "('2026-12-{d:02} 10:{:02}:{:02}', 'S', {i})",
                i / 60 % 60,
                i % 60
            ));
        }
        ok(engine, &format!("INSERT INTO t VALUES {values}"));
    }
}

/// Task B4 + review fix 2 (standalone): live INSERTs keep flowing
/// during a materialising ALTER through the PG wire, with ZERO
/// errors returned to the client (simple + extended protocol).
#[cfg(feature = "server")]
#[allow(clippy::await_holding_lock)] // test-wide ALTER serialization, intentional
#[tokio::test(flavor = "multi_thread")]
async fn inserts_keep_flowing_during_alter_rewrite() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Arc::new(Engine::open(&root).expect("open"));
    seed_ten_dates(&engine);

    let (first_error, inserted, errors) = pg_insert_storm_during_alter(
        Arc::clone(&engine),
        None,
        "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5",
    )
    .await;

    assert_eq!(
        errors, 0,
        "client saw {errors} errors during ALTER (first: {first_error:?}); \
         SchemaChanged must be retried inside the server"
    );
    assert!(inserted > 0, "no INSERT completed during the ALTER rewrite");
    assert_eq!(
        count_rows(&engine, "t"),
        20_000 + inserted as i64,
        "a row was lost during the rewrite"
    );
    eprintln!("ALTER rewrite (standalone PG): {inserted} concurrent INSERTs, 0 errors");
    assert_eq!(
        value_rows(&engine, "SELECT DISTINCT px FROM t"),
        vec![vec![Value::Float(1.5)]],
        "added-column fill wrong for some rows"
    );
}

/// Review fix 2 (manual WAL mode): same zero-error guarantee
/// through the PG wire while a manual-mode ALTER publishes.
#[cfg(feature = "server")]
#[allow(clippy::await_holding_lock)] // test-wide ALTER serialization, intentional
#[tokio::test(flavor = "multi_thread")]
async fn pg_inserts_no_errors_during_alter_manual() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let (raw_engine, state) = replicated_engine(&root);
    let engine = Arc::new(raw_engine);
    seed_ten_dates(&engine);

    let (first_error, inserted, errors) = pg_insert_storm_during_alter(
        Arc::clone(&engine),
        Some(state),
        "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5",
    )
    .await;

    assert_eq!(
        errors, 0,
        "client saw {errors} errors during ALTER (first: {first_error:?}); \
         SchemaChanged must be retried inside the server"
    );
    assert!(inserted > 0, "no INSERT completed during the ALTER rewrite");
    assert_eq!(
        count_rows(&engine, "t"),
        20_000 + inserted as i64,
        "a row was lost during the rewrite"
    );
    assert_eq!(
        value_rows(&engine, "SELECT DISTINCT px FROM t"),
        vec![vec![Value::Float(1.5)]],
        "added-column fill wrong for some rows"
    );
}

// ---------------------------------------------------------------------------
// Review fix 1: failure partway through publish must not corrupt
// ---------------------------------------------------------------------------

/// Seed `t(ts, sym, n)` with 3 rows in each of 3 dates. `n` encodes
/// the row (`d*10 + r`) and `sym` mirrors it (`S{d}{r}`), so any
/// misalignment is visible as a mismatched pair.
fn seed_three_dates(engine: &Engine) {
    ok(engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    for d in 0..3u32 {
        for r in 0..3i64 {
            ok(
                engine,
                &format!(
                    "INSERT INTO t VALUES ('2026-12-{} 10:0{r}:00', 'S{d}{r}', {})",
                    11 + d,
                    d as i64 * 10 + r
                ),
            );
        }
    }
}

fn expected_seed_pairs() -> Vec<(String, i64)> {
    let mut v: Vec<(String, i64)> = Vec::new();
    for d in 0..3i64 {
        for r in 0..3i64 {
            v.push((format!("S{d}{r}"), d * 10 + r));
        }
    }
    for d in 0..3i64 {
        v.push((format!("P{d}"), 90 + d));
    }
    v.sort_by_key(|(_, n)| *n);
    v
}

fn insert_post_fault_rows(engine: &Engine) {
    for d in 0..3u32 {
        ok(
            engine,
            &format!(
                "INSERT INTO t VALUES ('2026-12-{} 12:00:00', 'P{d}', {})",
                11 + d,
                90 + d as i64
            ),
        );
    }
}

fn assert_pairs(engine: &Engine, ctx: &str) {
    let rows = value_rows(engine, "SELECT sym, n FROM t ORDER BY n");
    let got: Vec<(String, i64)> = rows
        .iter()
        .map(|r| match (&r[0], &r[1]) {
            (Value::Text(s), Value::Long(n)) => (s.clone(), *n),
            other => panic!("{ctx}: unexpected row shape {other:?}"),
        })
        .collect();
    assert_eq!(got, expected_seed_pairs(), "{ctx}: rows missing/misaligned");
}

#[cfg(feature = "fault-inject")]
const PUBLISH_FAULT_POINTS: [u32; 5] = [
    ALTER_FAULT_MID_BUILD,
    ALTER_FAULT_AFTER_MARKER,
    ALTER_FAULT_PRE_FLIP,
    ALTER_FAULT_AFTER_FLIP,
    ALTER_FAULT_MID_SCHEMA,
];

/// Review fix 1 (standalone): inject a fault at EVERY ALTER fault
/// point during publish with >1 partition. The ALTER must fail
/// without corrupting converted partitions: afterwards INSERTs
/// (old shape) into every partition keep working and stay
/// aligned, and after a restart the ALTER, which reported failure,
/// must still not have taken effect.
#[cfg(feature = "fault-inject")]
#[test]
fn alter_publish_fault_rolls_back_standalone() {
    let _g = alter_test_lock();
    for point in PUBLISH_FAULT_POINTS {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let engine = Engine::open(&root).expect("open");
            seed_three_dates(&engine);
            set_alter_fault(point);
            let res = engine.execute("ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5");
            set_alter_fault(0);
            assert!(
                res.is_err(),
                "fault point {point}: ALTER unexpectedly succeeded"
            );
            // Old shape still writable in every partition (rollback
            // left the catalog handle on the old generation).
            insert_post_fault_rows(&engine);
            assert_pairs(&engine, &format!("standalone point {point} in-process"));
        }
        let engine = Engine::open(&root).expect("reopen");
        assert_pairs(&engine, &format!("standalone point {point} after restart"));
        assert!(
            engine.execute("SELECT px FROM t").is_err(),
            "fault point {point}: a failed ALTER took effect at restart"
        );
    }
}

/// Review fix 1 (manual WAL mode): same fault matrix through the
/// replicated apply path. The ALTER record is logged before apply,
/// so after a restart replay rolls it forward; every acknowledged
/// row (seeded + post-fault old-shape inserts) must be present
/// and aligned.
#[cfg(feature = "fault-inject")]
#[test]
fn alter_publish_fault_rolls_back_manual() {
    let _g = alter_test_lock();
    for point in PUBLISH_FAULT_POINTS {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let (engine, _state) = replicated_engine(&root);
            seed_three_dates(&engine);
            set_alter_fault(point);
            let res = engine.execute("ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5");
            set_alter_fault(0);
            assert!(
                res.is_err(),
                "fault point {point}: ALTER unexpectedly succeeded"
            );
            insert_post_fault_rows(&engine);
            assert_pairs(&engine, &format!("manual point {point} in-process"));
        }
        let (engine, _state) = replicated_engine(&root);
        assert_pairs(&engine, &format!("manual point {point} after restart"));
        // Clean rollback + WAL truncation: the ALTER applied
        // nowhere (leader or otherwise), so even after restart the
        // old schema stands and every acknowledged row is intact.
        assert!(
            engine.execute("SELECT px FROM t").is_err(),
            "manual point {point}: rolled-back ALTER must leave the old schema"
        );
    }
}

/// #192 kill-point matrix for DROP COLUMN on a COMPRESSED
/// generation: a fault at EVERY ALTER publish checkpoint must fail
/// the DROP cleanly (standalone rollback, like ADD COLUMN) leaving
/// the old compressed schema readable in-process and after a
/// restart — never a manifest/schema mismatch. Before the fix the
/// DROP was metadata-only and left exactly that mismatch.
#[cfg(feature = "fault-inject")]
#[test]
fn drop_column_on_compressed_publish_fault_rolls_back_standalone() {
    let _g = alter_test_lock();
    for point in PUBLISH_FAULT_POINTS {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let mut expected_count: usize;
        {
            let engine = Engine::open(&root).expect("open");
            ok(
                &engine,
                "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG, px DOUBLE)",
            );
            for start in (0..400).step_by(200) {
                let values: Vec<String> = (start..start + 200)
                    .map(|i| {
                        format!(
                            "('2026-12-11 10:{:02}:{:02}', 'S{}', {}, {:.2})",
                            (i / 60) % 60,
                            i % 60,
                            i % 37,
                            i as i64 - 200,
                            100.0 + (i % 100) as f64 * 0.01
                        )
                    })
                    .collect();
                ok(
                    &engine,
                    &format!("INSERT INTO t VALUES {}", values.join(", ")),
                );
            }
            engine
                .close_partition("t", Date::new(2026, 12, 11).expect("date"))
                .expect("close");
            ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
            let part = root.join("2026.12.11").join("t");
            let gen = fs::read_to_string(part.join("CURRENT")).expect("CURRENT");
            assert!(
                part.join(gen.trim()).join(".compression").is_file(),
                "setup: partition must be compressed before DROP"
            );
            let before = value_rows(&engine, "SELECT ts, sym, n, px FROM t ORDER BY ts, sym, n");
            expected_count = before.len();
            set_alter_fault(point);
            let res = engine.execute("ALTER TABLE t DROP COLUMN px");
            set_alter_fault(0);
            assert!(
                res.is_err(),
                "fault point {point}: DROP unexpectedly succeeded"
            );
            // Old compressed shape still readable in-process.
            let after = value_rows(&engine, "SELECT ts, sym, n, px FROM t ORDER BY ts, sym, n");
            assert_eq!(after, before, "fault point {point}: old rows changed");
            // Old shape still writable (fresh date).
            ok(
                &engine,
                "INSERT INTO t VALUES ('2026-12-12 10:00:00', 'NEW', 1, 1.5)",
            );
            expected_count += 1;
        }
        let engine = Engine::open(&root).expect("reopen");
        let rows = value_rows(&engine, "SELECT px FROM t");
        assert_eq!(
            rows.len(),
            expected_count,
            "fault point {point}: failed DROP changed the schema at restart"
        );
    }
}

// ---------------------------------------------------------------------------
// #205: kill mid-ALTER publish must never brick reopen (replicated WAL)
// ---------------------------------------------------------------------------

fn copy_dir_recursive(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).expect("mkdir copy dst");
    for entry in fs::read_dir(src).expect("read copy src") {
        let entry = entry.expect("copy entry");
        let from = entry.path();
        let to = dst.join(entry.file_name());
        if from.is_dir() {
            copy_dir_recursive(&from, &to);
        } else {
            fs::copy(&from, &to).expect("copy file");
        }
    }
}

/// Seed `t(ts, sym, n, px)` with 2 rows on each of 3 dates; optionally
/// seal+compress the oldest date (the reviewer #205 shape).
fn seed_drop_shape(engine: &Engine, compress_oldest: bool) {
    ok(
        engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG, px DOUBLE)",
    );
    for (d, day) in ["2026-12-11", "2026-12-12", "2026-12-13"]
        .iter()
        .enumerate()
    {
        for r in 0..2i64 {
            ok(
                engine,
                &format!(
                    "INSERT INTO t VALUES ('{day} 10:0{r}:00', 'S{d}{r}', {}, {:.1})",
                    d as i64 * 10 + r,
                    100.0 + d as f64
                ),
            );
        }
    }
    if compress_oldest {
        engine
            .close_partition("t", Date::new(2026, 12, 11).expect("date"))
            .expect("close oldest");
        ok(engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
    }
}

fn seed_syms(engine: &Engine, table: &str) -> Vec<String> {
    value_rows(engine, &format!("SELECT sym FROM {table} ORDER BY sym"))
        .iter()
        .filter_map(|r| match &r[0] {
            Value::Text(s) => Some(s.clone()),
            _ => None,
        })
        .collect()
}

/// #205 deterministic kill-state: run an ALTER to completion, then put
/// ONE partition back to its exact pre-ALTER directory (the state a
/// kill leaves when it lands after earlier partitions published but
/// before this one). The WAL still holds the ALTER record, so reopen
/// must converge to the NEW schema with all rows — never a schema
/// mismatch brick. Before the fix reopen failed replaying the
/// pre-ALTER Append records against the discovered (new) catalog.
#[test]
fn alter_crash_lagging_partition_reopens_replicated() {
    let _g = alter_test_lock();
    // (case, alter SQL, lagging date dir, compress oldest)
    let cases: &[(&str, &str, &str, bool)] = &[
        (
            "drop_open_lagging",
            "ALTER TABLE t DROP COLUMN px",
            "2026.12.13",
            true,
        ),
        (
            "drop_compressed_lagging",
            "ALTER TABLE t DROP COLUMN px",
            "2026.12.11",
            true,
        ),
        (
            "drop_middle_lagging",
            "ALTER TABLE t DROP COLUMN px",
            "2026.12.12",
            false,
        ),
        (
            "add_open_lagging",
            "ALTER TABLE t ADD COLUMN extra DOUBLE DEFAULT 1.5",
            "2026.12.13",
            false,
        ),
        (
            "add_compressed_lagging",
            "ALTER TABLE t ADD COLUMN extra DOUBLE DEFAULT 1.5",
            "2026.12.11",
            true,
        ),
        (
            "rename_col_lagging",
            "ALTER TABLE t RENAME COLUMN n TO qty",
            "2026.12.13",
            false,
        ),
        (
            "retype_using_lagging",
            "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE USING n * 10",
            "2026.12.12",
            false,
        ),
        (
            "set_default_lagging",
            "ALTER TABLE t ALTER COLUMN n SET DEFAULT 7",
            "2026.12.13",
            false,
        ),
        (
            "reorder_lagging",
            "ALTER TABLE t REORDER COLUMNS (ts, n, px, sym)",
            "2026.12.13",
            false,
        ),
    ];
    for (name, alter, lag_date, compress_oldest) in cases {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let saved = dir.path().join("saved-partition");
        {
            let (engine, _state) = replicated_engine(&root);
            seed_drop_shape(&engine, *compress_oldest);
            copy_dir_recursive(&root.join(lag_date).join("t"), &saved);
            ok(&engine, alter);
        } // crash: drop without checkpoint persist; WAL replay restarts at CREATE
          // Recreate the kill state: lagging partition exactly pre-ALTER.
        let victim = root.join(lag_date).join("t");
        fs::remove_dir_all(&victim).expect("remove published partition");
        copy_dir_recursive(&saved, &victim);
        let (engine, _state) = replicated_engine(&root);
        assert_eq!(
            count_rows(&engine, "t"),
            6,
            "{name}: rows lost/divergent after lagging-partition reopen"
        );
        assert_eq!(
            seed_syms(&engine, "t"),
            ["S00", "S01", "S10", "S11", "S20", "S21"],
            "{name}: symbols changed after reopen"
        );
        // The NEW schema must be live on every partition.
        match *name {
            "drop_open_lagging" | "drop_compressed_lagging" | "drop_middle_lagging" => {
                assert!(
                    engine.execute("SELECT px FROM t").is_err(),
                    "{name}: dropped column still readable"
                );
                assert_eq!(value_rows(&engine, "SELECT n FROM t ORDER BY n").len(), 6);
            }
            "add_open_lagging" | "add_compressed_lagging" => {
                let vals = value_rows(&engine, "SELECT DISTINCT extra FROM t");
                assert_eq!(
                    vals,
                    vec![vec![Value::Float(1.5)]],
                    "{name}: added column fill wrong after heal"
                );
            }
            "rename_col_lagging" => {
                assert!(engine.execute("SELECT n FROM t").is_err());
                assert_eq!(
                    value_rows(&engine, "SELECT qty FROM t ORDER BY qty").len(),
                    6
                );
            }
            "retype_using_lagging" => {
                let vals = value_rows(&engine, "SELECT n FROM t ORDER BY n");
                assert_eq!(vals.len(), 6, "{name}: retyped rows missing");
            }
            _ => {}
        }
        // Post-heal inserts work against the new schema.
        ok(
            &engine,
            "INSERT INTO t (ts, sym) VALUES ('2026-12-14 10:00:00', 'POST')",
        );
        assert_eq!(count_rows(&engine, "t"), 7, "{name}: post-heal insert lost");
    }
}

/// #205 flipped-but-schema-pending state for EVERY partition: ALTER
/// completed its generation flips but a kill landed before any
/// `.schema` rewrite (all partitions still carry the old `.schema`
/// beside the new generation + `.alter-complete` marker). Reopen must
/// roll forward to the new schema.
#[test]
fn alter_crash_flipped_schema_pending_reopens_replicated() {
    let _g = alter_test_lock();
    for (name, alter) in [
        ("drop", "ALTER TABLE t DROP COLUMN px"),
        ("add", "ALTER TABLE t ADD COLUMN extra DOUBLE DEFAULT 1.5"),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let mut saved_schemas: Vec<(PathBuf, Vec<u8>)> = Vec::new();
        {
            let (engine, _state) = replicated_engine(&root);
            seed_drop_shape(&engine, true);
            // Every partition `.schema` the tree carries (including any
            // epoch partition CREATE made), so reverting them all
            // leaves catalog-at-old with new generations live.
            for entry in fs::read_dir(&root).expect("read root") {
                let entry = entry.expect("root entry");
                let p = entry.path().join("t").join(".schema");
                if p.is_file() {
                    saved_schemas.push((p.clone(), fs::read(&p).expect("read .schema")));
                }
            }
            ok(&engine, alter);
        }
        // Kill state: new generations live, every `.schema` still old.
        for (p, bytes) in &saved_schemas {
            fs::write(p, bytes).expect("restore old .schema");
        }
        let (engine, _state) = replicated_engine(&root);
        assert_eq!(
            count_rows(&engine, "t"),
            6,
            "{name}: rows lost after flipped-pending reopen"
        );
        assert_eq!(seed_syms(&engine, "t").len(), 6);
        if name == "drop" {
            assert!(engine.execute("SELECT px FROM t").is_err());
        } else {
            assert_eq!(
                value_rows(&engine, "SELECT DISTINCT extra FROM t"),
                vec![vec![Value::Float(1.5)]]
            );
        }
    }
}

/// #205 rename-table twin: a kill mid directory-rename leaves some
/// partition dirs under the old name and some under the new. Reopen
/// must finish the rename (no partition deleted, no rows lost).
#[test]
fn rename_table_partial_dirs_reopen_replicated() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    {
        let (engine, _state) = replicated_engine(&root);
        seed_drop_shape(&engine, false);
        ok(&engine, "ALTER TABLE t RENAME TO t2");
    }
    // Kill state: the newest partition dir is still under the old name.
    let newest_new = root.join("2026.12.13").join("t2");
    let newest_old = root.join("2026.12.13").join("t");
    assert!(newest_new.is_dir(), "setup: renamed partition missing");
    fs::rename(&newest_new, &newest_old).expect("move partition back to old name");
    let (engine, _state) = replicated_engine(&root);
    assert_eq!(
        count_rows(&engine, "t2"),
        6,
        "partial rename lost rows after reopen"
    );
    assert_eq!(seed_syms(&engine, "t2").len(), 6);
    assert!(
        engine.execute("SELECT sym FROM t").is_err(),
        "old name still registered after rename heal"
    );
}

// ---------------------------------------------------------------------------
// #211: mixed schema versions with no usable WAL record must fail open
// loudly (CorruptLog), never open half-broken
// ---------------------------------------------------------------------------

/// Like `replicated_engine`, but returns the open error instead of
/// panicking, so a refusal can be asserted.
fn try_replicated_engine(root: &Path) -> Result<(Engine, Arc<ReplState>), Error> {
    let cfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), cfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    match Engine::open_with_options(root, opts) {
        Ok(engine) => Ok((engine, state)),
        Err(e) => Err(e),
    }
}

fn clear_wal_files(root: &Path) {
    let wal = root.join("wal");
    if let Ok(rd) = fs::read_dir(&wal) {
        for entry in rd.flatten() {
            let p = entry.path();
            if p.is_dir() {
                let _ = fs::remove_dir_all(&p);
            } else {
                let _ = fs::remove_file(&p);
            }
        }
    }
}

/// Seed 3 dates, ALTER to completion, then put the newest partition
/// back to its exact pre-ALTER directory (the #205 kill state).
fn craft_mixed_tree(dir: &Path, alter: &str, compress_oldest: bool) -> PathBuf {
    let root = dir.join("db");
    let saved = dir.join("saved-partition");
    {
        let (engine, _state) = replicated_engine(&root);
        seed_drop_shape(&engine, compress_oldest);
        copy_dir_recursive(&root.join("2026.12.13").join("t"), &saved);
        ok(&engine, alter);
    }
    let victim = root.join("2026.12.13").join("t");
    fs::remove_dir_all(&victim).expect("remove published partition");
    copy_dir_recursive(&saved, &victim);
    root
}

fn assert_mixed_refused(err: &Error, case: &str) {
    let Error::CorruptLog(msg) = err else {
        panic!("{case}: expected CorruptLog refusal, got {err}");
    };
    for needle in [
        "\"t\"",
        "mixed schema versions",
        "[1, 2]",
        "2026.12.13",
        "WAL",
        "restore",
        "offline backup",
    ] {
        assert!(
            msg.contains(needle),
            "{case}: refusal message lacks {needle:?}: {msg}"
        );
    }
}

#[test]
fn mixed_versions_empty_wal_refuses_loudly_replicated() {
    let _g = alter_test_lock();
    for (case, alter, compress) in [
        ("drop_open", "ALTER TABLE t DROP COLUMN px", false),
        ("drop_compressed", "ALTER TABLE t DROP COLUMN px", true),
        (
            "add",
            "ALTER TABLE t ADD COLUMN extra DOUBLE DEFAULT 1.5",
            false,
        ),
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = craft_mixed_tree(dir.path(), alter, compress);
        clear_wal_files(&root);
        match try_replicated_engine(&root) {
            Ok((engine, _state)) => panic!(
                "{case}: mixed tree with empty WAL opened half-broken \
                 (count={:?}); startup must refuse with CorruptLog (#211)",
                engine.execute("SELECT COUNT(*) FROM t")
            ),
            Err(e) => assert_mixed_refused(&e, case),
        }
    }
}

#[test]
fn mixed_versions_empty_wal_refuses_loudly_standalone() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = craft_mixed_tree(dir.path(), "ALTER TABLE t DROP COLUMN px", false);
    clear_wal_files(&root);
    match Engine::open(&root) {
        Ok(engine) => panic!(
            "standalone: mixed tree with empty WAL opened half-broken \
             (count={:?}); startup must refuse with CorruptLog (#211)",
            engine.execute("SELECT COUNT(*) FROM t")
        ),
        Err(e) => assert_mixed_refused(&e, "standalone"),
    }
}

/// A replicated engine with one WAL record per segment, so
/// `compact_before` can drop the ALTER record's segment exactly.
fn replicated_engine_one_record_segments(root: &Path) -> (Engine, Arc<ReplState>) {
    let cfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        wal_segment_bytes: 1,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), cfg).expect("repl state");
    let _ = state.set_role(Role::Leader);
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine = Engine::open_with_options(root, opts).expect("replicated engine");
    (engine, state)
}

#[test]
fn mixed_versions_wal_truncated_before_alter_refuses_loudly() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let saved = dir.path().join("saved-partition");
    {
        let (engine, state) = replicated_engine_one_record_segments(&root);
        seed_drop_shape(&engine, false);
        copy_dir_recursive(&root.join("2026.12.13").join("t"), &saved);
        ok(&engine, "ALTER TABLE t DROP COLUMN px");
        ok(
            &engine,
            "INSERT INTO t (ts, sym, n) VALUES ('2026-12-14 10:00:00', 'POST', 99)",
        );
        // Checkpoint-compact everything before the post-ALTER insert:
        // the retained WAL no longer carries the ALTER record.
        let last = state.wal().expect("wal").last_seq();
        assert!(last > 1, "setup: wal too short to truncate");
        state
            .wal()
            .expect("wal")
            .compact_before(last)
            .expect("compact wal before alter record");
        assert_eq!(
            state.wal().expect("wal").first_seq(),
            last,
            "setup: ALTER record must be compacted away"
        );
    }
    // Recreate the kill state: lagging partition exactly pre-ALTER.
    let victim = root.join("2026.12.13").join("t");
    fs::remove_dir_all(&victim).expect("remove published partition");
    copy_dir_recursive(&saved, &victim);
    match try_replicated_engine(&root) {
        Ok((engine, _state)) => panic!(
            "truncated-wal: mixed tree opened half-broken (count={:?}); \
             startup must refuse with CorruptLog (#211)",
            engine.execute("SELECT COUNT(*) FROM t")
        ),
        Err(e) => assert_mixed_refused(&e, "truncated-wal"),
    }
}

#[test]
fn mixed_versions_other_data_dir_wal_refuses_loudly() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = craft_mixed_tree(dir.path(), "ALTER TABLE t DROP COLUMN px", false);
    // A different data directory's WAL (different table, own seqs).
    let other_dir = tempfile::tempdir().expect("tempdir");
    let other_root = other_dir.path().join("db");
    {
        let (engine, _state) = replicated_engine(&other_root);
        ok(&engine, "CREATE TABLE other (ts TIMESTAMP, v LONG)");
        ok(
            &engine,
            "INSERT INTO other VALUES ('2026-12-11 10:00:00', 1)",
        );
    }
    clear_wal_files(&root);
    copy_dir_recursive(&other_root.join("wal"), &root.join("wal"));
    match try_replicated_engine(&root) {
        Ok((engine, _state)) => panic!(
            "other-wal: mixed tree opened half-broken (count={:?}); \
             startup must refuse with CorruptLog (#211)",
            engine.execute("SELECT COUNT(*) FROM t")
        ),
        Err(e) => assert_mixed_refused(&e, "other-wal"),
    }
}

/// Legitimate shapes must never trip the #211 refusal: a completed
/// ALTER (all partitions at the final version), checkpointed so its
/// WAL record is compacted away or the WAL is gone entirely, reopens
/// and serves every row. Seeded matrix, N=50.
#[test]
fn completed_alter_checkpointed_wal_reopens_seeded() {
    let _g = alter_test_lock();
    const ALTERS: &[&str] = &[
        "ALTER TABLE t DROP COLUMN px",
        "ALTER TABLE t ADD COLUMN extra DOUBLE DEFAULT 1.5",
        "ALTER TABLE t RENAME COLUMN n TO qty",
        "ALTER TABLE t ALTER COLUMN n SET DEFAULT 7",
        "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE USING n * 10",
    ];
    let mut rng: u64 = 0x211_205;
    let mut next = move || {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };
    let mut examined = 0usize;
    for i in 0..50u64 {
        examined += 1;
        let compress = next() % 2 == 0;
        let disposition = i % 3; // 0 keep WAL, 1 delete WAL, 2 compact to head
        let do_alter = i % 10 != 9; // every 10th: fresh tree, no ALTER ever
        let second_alter = do_alter && i % 4 == 0;
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let mut expected_rows: i64 = 6;
        let (engine, state) = replicated_engine_one_record_segments(&root);
        seed_drop_shape(&engine, compress);
        if do_alter {
            ok(&engine, ALTERS[(i as usize) % ALTERS.len()]);
        }
        if second_alter {
            // ALTER finished long ago, then more writes.
            ok(
                &engine,
                "INSERT INTO t (ts, sym) VALUES ('2026-12-15 10:00:00', 'LATE1'), \
                 ('2026-12-15 11:00:00', 'LATE2')",
            );
            expected_rows += 2;
            if i % 8 == 0 {
                ok(&engine, "ALTER TABLE t ADD COLUMN extra2 LONG DEFAULT 3");
            }
        }
        let wal = state.wal().expect("wal");
        let head = wal.last_seq();
        drop(engine);
        drop(state);
        if disposition == 2 {
            // Checkpoint: reopen once so replay persists applied=head,
            // then compact the WAL to the head (ALTER records gone)
            // through a fresh state's WAL handle.
            let (engine2, state2) = replicated_engine_one_record_segments(&root);
            assert_eq!(count_rows(&engine2, "t"), expected_rows, "case {i} phase2");
            let wal2 = state2.wal().expect("wal");
            wal2.compact_before(wal2.last_seq())
                .expect("compact to head");
            drop(engine2);
            drop(state2);
        } else if disposition == 1 {
            // Simulate a fully checkpointed restart first (directly
            // above), then lose the WAL entirely.
            let (engine2, state2) = replicated_engine_one_record_segments(&root);
            assert_eq!(count_rows(&engine2, "t"), expected_rows, "case {i} phase2");
            drop(engine2);
            drop(state2);
            clear_wal_files(&root);
        }
        let _ = head;
        let (engine, _state) = replicated_engine_one_record_segments(&root);
        assert_eq!(
            count_rows(&engine, "t"),
            expected_rows,
            "case {i}: completed-ALTER tree must reopen after WAL disposition {disposition}"
        );
        assert_eq!(
            seed_syms(&engine, "t").len() as i64,
            expected_rows,
            "case {i}: column scan after reopen"
        );
        if do_alter && !second_alter {
            match ALTERS[(i as usize) % ALTERS.len()] {
                s if s.contains("DROP COLUMN") => {
                    assert!(engine.execute("SELECT px FROM t").is_err(), "case {i}");
                }
                s if s.contains("RENAME COLUMN") => {
                    assert_eq!(
                        value_rows(&engine, "SELECT qty FROM t ORDER BY qty").len(),
                        expected_rows as usize,
                        "case {i}"
                    );
                }
                _ => {}
            }
        }
        ok(
            &engine,
            "INSERT INTO t (ts, sym) VALUES ('2026-12-16 10:00:00', 'AFTER')",
        );
        assert_eq!(count_rows(&engine, "t"), expected_rows + 1, "case {i}");
    }
    assert_eq!(examined, 50, "seeded legit matrix must examine N=50 cases");
}

// ---------------------------------------------------------------------------
// Review fix 3: poison-skip replay safety
// ---------------------------------------------------------------------------

fn old_shape_append(seq: u64, date: Date, start_row: u64, rows: &[(i64, &str, i64)]) -> LogRecord {
    LogRecord::new(
        seq,
        1,
        RecordKind::Append {
            table: "t".to_string(),
            date,
            start_row,
            columns: vec![
                ColumnData::Timestamp(rows.iter().map(|r| r.0).collect()),
                ColumnData::SymbolStr(rows.iter().map(|r| Some(r.1.to_string())).collect()),
                ColumnData::Long(rows.iter().map(|r| r.2).collect()),
            ],
        },
    )
}

/// Review fix 3: the poison-skip in `apply_append` may only drop
/// an old-shape Append whose rows are already on disk. A
/// superseded Append whose rows never landed must fail loudly
/// (CorruptLog), never silently lose acknowledged rows — checked
/// for both the column-count and the column-type mismatch
/// branches.
#[test]
fn poison_skip_requires_rows_on_disk() {
    let _g = alter_test_lock();
    let day = Date::new(2026, 12, 11).expect("valid date");
    // Column-count branch: ALTER ADD COLUMN changes the shape.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open");
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
        ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1), \
             ('2026-12-11 11:00:00', 'B', 2)",
        );
        ok(&engine, "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5");
        // Control: replaying the original (already converted) rows
        // old-shape is a safe skip.
        let present = old_shape_append(
            90,
            day,
            0,
            &[
                (1_796_979_600_000_000_000, "A", 1),
                (1_796_983_200_000_000_000, "B", 2),
            ],
        );
        engine
            .apply_log_record(&present)
            .expect("rows already on disk: skip must succeed");
        assert_eq!(count_rows(&engine, "t"), 2);
        // The next old-shape row was never written anywhere:
        // skipping it would drop an acknowledged row silently.
        let missing = old_shape_append(91, day, 2, &[(1_796_986_800_000_000_000, "X", 777)]);
        let res = engine.apply_log_record(&missing);
        assert!(
            matches!(res, Err(Error::CorruptLog(_))),
            "missing-rows append must fail with CorruptLog, got {res:?}"
        );
        assert_eq!(
            count_rows(&engine, "t"),
            2,
            "777 must not appear or vanish silently"
        );
        // Partial overlap (second row missing) must fail too.
        let partial = old_shape_append(
            92,
            day,
            1,
            &[
                (1_796_983_200_000_000_000, "B", 2),
                (1_796_986_800_000_000_000, "X", 777),
            ],
        );
        let res = engine.apply_log_record(&partial);
        assert!(
            matches!(res, Err(Error::CorruptLog(_))),
            "partially-missing append must fail with CorruptLog, got {res:?}"
        );
        assert_eq!(count_rows(&engine, "t"), 2);
    }
    // Column-type branch: ALTER ... TYPE changes a column's type.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open");
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
        ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1)",
        );
        ok(
            &engine,
            "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE USING n * 10",
        );
        // Present row (old LONG shape) skips safely.
        let present = old_shape_append(90, day, 0, &[(1_796_979_600_000_000_000, "A", 1)]);
        engine
            .apply_log_record(&present)
            .expect("rows already on disk: skip must succeed");
        // Missing row in old shape must fail.
        let missing = old_shape_append(91, day, 1, &[(1_796_983_200_000_000_000, "X", 777)]);
        let res = engine.apply_log_record(&missing);
        assert!(
            matches!(res, Err(Error::CorruptLog(_))),
            "missing-rows append must fail with CorruptLog, got {res:?}"
        );
        assert_eq!(count_rows(&engine, "t"), 1);
    }
}

// ---------------------------------------------------------------------------
// Review fix 4: 20M-row INSERT-pause timing (manual, release)
// ---------------------------------------------------------------------------

/// Seed `rows_per_date` rows into each date in `dates` with chunked
/// INSERTs (20k rows per statement). `n` is globally unique.
fn seed_bulk(engine: &Engine, dates: &[u32], rows_per_date: usize) {
    ok(engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    const CHUNK: usize = 20_000;
    for (di, d) in dates.iter().enumerate() {
        let mut i = 0usize;
        while i < rows_per_date {
            let take = CHUNK.min(rows_per_date - i);
            let mut values = String::with_capacity(take * 44);
            for j in 0..take {
                let row = i + j;
                let base = di as i64 * rows_per_date as i64;
                if j != 0 {
                    values.push_str(", ");
                }
                values.push_str(&format!(
                    "('2026-12-{d:02} {:02}:{:02}:{:02}', 'S', {})",
                    (row / 3600) % 24,
                    (row / 60) % 60,
                    row % 60,
                    base + row as i64
                ));
            }
            ok(engine, &format!("INSERT INTO t VALUES {values}"));
            i += take;
        }
    }
}

struct PauseStats {
    inserted: u64,
    max_latency: Duration,
    max_gap: Duration,
    schema_changed_retries: u64,
}

/// One 20M-row timing scenario: continuous single-row INSERT
/// writer (retrying SchemaChanged in-process, mirroring the
/// server-side PG retry) while `alter_sql` runs on the main
/// thread. Reports total ALTER time, the longest client-visible
/// INSERT latency (including retries) and where the time goes
/// (see `ESUYO_ALTER_TIMING` phase logs from prebuild/publish).
fn alter_pause_scenario(
    name: &str,
    dates: &[u32],
    rows_per_date: usize,
    alter_sql: &str,
    check: &dyn Fn(&Engine, i64),
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Arc::new(Engine::open(&root).expect("open"));
    eprintln!(
        "[alter-timing] {name}: seeding {} rows ...",
        dates.len() * rows_per_date
    );
    let seed_started = Instant::now();
    seed_bulk(&engine, dates, rows_per_date);
    eprintln!(
        "[alter-timing] {name}: seeded in {:?}",
        seed_started.elapsed()
    );
    let seeded = (dates.len() * rows_per_date) as i64;
    assert_eq!(count_rows(&engine, "t"), seeded, "{name}: seed count");

    let stop = Arc::new(AtomicBool::new(false));
    // Shared writer-progress counter (#244): the main thread polls
    // this state instead of fixed 200 ms sleeps before/after ALTER.
    let progress = Arc::new(AtomicU64::new(0));
    let writer_engine = Arc::clone(&engine);
    let writer_stop = Arc::clone(&stop);
    let writer_progress = Arc::clone(&progress);
    let dates_owned: Vec<u32> = dates.to_vec();
    let writer = std::thread::spawn(move || {
        let mut inserted: u64 = 0;
        let mut retries: u64 = 0;
        let mut max_latency = Duration::ZERO;
        let mut last_ok = Instant::now();
        let mut max_gap = Duration::ZERO;
        let mut i: i64 = 900_000_000;
        while !writer_stop.load(Ordering::Relaxed) {
            let day = dates_owned[(i.rem_euclid(1_000_000) as usize) % dates_owned.len()];
            let sql = format!(
                "INSERT INTO t (ts, sym, n) VALUES \
                 ('2026-12-{day:02} 12:00:00', 'W', {i})"
            );
            let started = Instant::now();
            loop {
                match writer_engine.execute(&sql) {
                    Ok(_) => break,
                    // In-process mirror of the PG retry (fix 2):
                    // the swap widows this attempt before any write.
                    Err(Error::SchemaChanged(_)) => {
                        retries += 1;
                        if retries.is_multiple_of(1024) {
                            std::thread::yield_now();
                        }
                    }
                    Err(e) => panic!("writer INSERT failed: {e}"),
                }
            }
            let now = Instant::now();
            max_latency = max_latency.max(now.duration_since(started));
            max_gap = max_gap.max(now.duration_since(last_ok));
            last_ok = now;
            inserted += 1;
            writer_progress.store(inserted, Ordering::Relaxed);
            i += 1;
        }
        PauseStats {
            inserted,
            max_latency,
            max_gap,
            schema_changed_retries: retries,
        }
    });

    // Bounded polls on writer progress (state, anti-hang 30 s
    // deadlines only) replacing the old fixed 200 ms sleeps.
    let warm_deadline = Instant::now() + Duration::from_secs(30);
    while progress.load(Ordering::Relaxed) == 0 {
        assert!(
            Instant::now() < warm_deadline,
            "{name}: writer made no progress before ALTER (anti-hang 30s)"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    let before_alter = progress.load(Ordering::Relaxed);
    let alter_started = Instant::now();
    ok(&engine, alter_sql);
    let alter_elapsed = alter_started.elapsed();
    let resume_deadline = Instant::now() + Duration::from_secs(30);
    while progress.load(Ordering::Relaxed) <= before_alter {
        assert!(
            Instant::now() < resume_deadline,
            "{name}: writer made no progress during/after ALTER (anti-hang 30s)"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    stop.store(true, Ordering::Relaxed);
    let stats = writer.join().expect("writer thread");

    eprintln!(
        "[alter-timing] {name}: ALTER total={alter_elapsed:?} \
         concurrent INSERTs={} max_latency={:?} max_gap={:?} \
         schema_changed_retries={}",
        stats.inserted, stats.max_latency, stats.max_gap, stats.schema_changed_retries
    );
    assert!(stats.inserted > 0, "{name}: writer made no progress");
    assert_eq!(
        count_rows(&engine, "t"),
        seeded + stats.inserted as i64,
        "{name}: rows lost"
    );
    check(&engine, seeded);
    // `max_latency`/`max_gap` above are *printed measurements* for
    // this manual, `#[ignore]`d 20M-row benchmark run under
    // `flock -x` — deliberately not asserted (#244): a <500 ms
    // wall-clock bound flakes on any loaded host even when INSERTs
    // demonstrably progress throughout (progress counter above,
    // rows-landed count, and `check`). A human running the ignored
    // benchmark reads the printed pause; the normal suite never
    // sees this helper.
    let _ = alter_elapsed;
}

/// Review fix 4: longest INSERT pause during ADD COLUMN DEFAULT
/// and during a column type change at 20M rows — 1 date and 20
/// dates — under a continuous INSERT client.
///
/// Manual run (release, exclusive lock, phase breakdown via
/// `ESUYO_ALTER_TIMING=1`):
///   ESUYO_ALTER_TIMING=1 cargo test --release --all-features \
///     --test schema_alter alter_pause_timing_20m -- --ignored --nocapture
#[test]
#[ignore = "20M-row timing scenario; run --release --ignored under flock -x"]
fn alter_pause_timing_20m() {
    let _g = alter_test_lock();
    let twenty_m = 20_000_000usize;
    alter_pause_scenario(
        "20M rows/1 date ADD COLUMN DEFAULT",
        &[11],
        twenty_m,
        "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5",
        &|engine, _seeded| {
            assert_eq!(
                value_rows(engine, "SELECT DISTINCT px FROM t"),
                vec![vec![Value::Float(1.5)]],
                "px fill wrong"
            );
        },
    );
    alter_pause_scenario(
        "20M rows/1 date TYPE CHANGE",
        &[11],
        twenty_m,
        "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE",
        &|engine, _seeded| {
            let rows = value_rows(engine, "SELECT n FROM t WHERE n = 1234567.0");
            assert_eq!(rows.len(), 1, "retyped row not found: {rows:?}");
        },
    );
    let twenty_dates: Vec<u32> = (1..=20).collect();
    alter_pause_scenario(
        "20M rows/20 dates ADD COLUMN DEFAULT",
        &twenty_dates,
        twenty_m / 20,
        "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5",
        &|engine, _seeded| {
            assert_eq!(
                value_rows(engine, "SELECT DISTINCT px FROM t"),
                vec![vec![Value::Float(1.5)]],
                "px fill wrong"
            );
        },
    );
    alter_pause_scenario(
        "20M rows/20 dates TYPE CHANGE",
        &twenty_dates,
        twenty_m / 20,
        "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE",
        &|engine, seeded| {
            let rows = value_rows(engine, "SELECT n FROM t WHERE n = 1234567.0");
            assert_eq!(
                rows.len(),
                1,
                "retyped row not found (seeded={seeded}): {rows:?}"
            );
        },
    );
}

// ---------------------------------------------------------------------------
// Narrow numeric types (SHORT/INT/REAL): ALTER on disk and mem tables
// carrying them, seeded through the storage API (SQL DDL has no
// smallint/integer/real names yet). SQL surfaces Short/Int as
// `Value::Long` and Real as `Value::Float` until task N2.
// ---------------------------------------------------------------------------

/// Build a `numeric` column definition from its schema token
/// (`"numeric"`, `"numeric(39,0)"`, ...), typmod included.
fn col_numeric(name: &str, token: &str) -> ColumnDef {
    let (ty, typmod) = ColumnType::parse_with_typmod(token).expect("numeric token");
    let mut def = col_with(name, ty, None);
    def.typmod = typmod;
    def
}

/// Disk table `t(ts, sym, s, i, r, n, x)` with the narrow types
/// seeded via the `Database` API; row count follows `n`.
fn seed_numeric_disk_table(
    root: &Path,
    s: Vec<i16>,
    i: Vec<i32>,
    r: Vec<f32>,
    n: Vec<i64>,
    x: Vec<f64>,
) -> Engine {
    let rows = n.len();
    assert_eq!(s.len(), rows);
    assert_eq!(i.len(), rows);
    assert_eq!(r.len(), rows);
    assert_eq!(x.len(), rows);
    let day = Date::new(2026, 12, 11).expect("valid date");
    {
        let db = Database::open(root).expect("open db");
        let mut table = db
            .create_table(
                "t",
                vec![
                    col_with("ts", ColumnType::Timestamp, None),
                    col_with("sym", ColumnType::Symbol, None),
                    col_with("s", ColumnType::Short, None),
                    col_with("i", ColumnType::Int, None),
                    col_with("r", ColumnType::Real, None),
                    col_with("n", ColumnType::Long, None),
                    col_with("x", ColumnType::Float, None),
                ],
            )
            .expect("create t");
        let ts: Vec<i64> = (0..rows as i64)
            .map(|k| TS_2026_12_11_09_00 + k * 3_600_000_000_000)
            .collect();
        let sym: Vec<Option<String>> = (0..rows).map(|k| Some(format!("S{k}"))).collect();
        table
            .append(
                day,
                Batch::new(vec![
                    ColumnData::Timestamp(ts),
                    ColumnData::SymbolStr(sym),
                    ColumnData::Short(s),
                    ColumnData::Int(i),
                    ColumnData::Real(r),
                    ColumnData::Long(n),
                    ColumnData::Float(x),
                ]),
            )
            .expect("seed append");
        table.flush().expect("flush");
        drop(table);
        drop(db);
    }
    Engine::open(root).expect("reopen via engine")
}

/// The seed schema above with the named columns' types replaced
/// (ids left `0` for positional normalization on apply).
fn numeric_final_schema(retypes: &[(&str, ColumnType)]) -> Vec<ColumnDef> {
    let mut schema = vec![
        col_with("ts", ColumnType::Timestamp, None),
        col_with("sym", ColumnType::Symbol, None),
        col_with("s", ColumnType::Short, None),
        col_with("i", ColumnType::Int, None),
        col_with("r", ColumnType::Real, None),
        col_with("n", ColumnType::Long, None),
        col_with("x", ColumnType::Float, None),
    ];
    for (name, ty) in retypes {
        let col = schema
            .iter_mut()
            .find(|c| c.name == *name)
            .expect("column in seed schema");
        col.ty = *ty;
    }
    schema
}

fn alter_record(
    expected_version: u64,
    final_schema: Vec<ColumnDef>,
    ops: Vec<AlterOp>,
) -> LogRecord {
    // Real ALTER txids are unique per record; reuse across two
    // alters on one engine would let the second publish mistake
    // the first alter's `.alter-complete` marker (txid-keyed) for
    // its own flipped generation. Allocate a fresh txid per
    // constructed record (applying the same record twice keeps it).
    static NEXT_TXID: AtomicU64 = AtomicU64::new(77);
    let txid = NEXT_TXID.fetch_add(1, Ordering::Relaxed);
    LogRecord::new(
        1,
        1,
        RecordKind::AlterTable {
            txid,
            table: "t".to_string(),
            expected_version,
            final_schema,
            final_cluster_by: None,
            ops,
        },
    )
}

/// Column ids in the seed schema (positional): ts=1 sym=2 s=3 i=4
/// r=5 n=6 x=7.
fn retype_op(id: u32, using_sql: Option<&str>) -> AlterOp {
    AlterOp::RetypeColumn {
        id,
        using_sql: using_sql.map(str::to_string),
    }
}

/// Fresh standalone disk engine over a seeded narrow-type table.
fn fresh_numeric_engine(
    s: Vec<i16>,
    i: Vec<i32>,
    r: Vec<f32>,
    n: Vec<i64>,
    x: Vec<f64>,
) -> (tempfile::TempDir, Engine) {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = seed_numeric_disk_table(&root, s, i, r, n, x);
    (dir, engine)
}

/// Stored narrow/wide column values of partition `date` of table
/// `t`, read through the storage API (the `roundtrip.rs` pattern):
/// SQL cannot read Short/Int/Real columns until task N2, so disk
/// ALTER results are verified on disk. The engine must be dropped
/// first (the root lock is exclusive).
fn stored_shorts(root: &Path, date: Date, col: &str) -> Vec<i16> {
    let db = Database::open(root).expect("open db for shorts");
    let table = db.table("t").expect("table t");
    let part = table.partition(date).expect("partition");
    part.short_column(col)
        .unwrap_or_else(|e| panic!("short_column {col:?}: {e}"))
        .to_vec()
}

fn stored_ints(root: &Path, date: Date, col: &str) -> Vec<i32> {
    let db = Database::open(root).expect("open db for ints");
    let table = db.table("t").expect("table t");
    let part = table.partition(date).expect("partition");
    part.int_column(col)
        .unwrap_or_else(|e| panic!("int_column {col:?}: {e}"))
        .to_vec()
}

fn stored_longs(root: &Path, date: Date, col: &str) -> Vec<i64> {
    let db = Database::open(root).expect("open db for longs");
    let table = db.table("t").expect("table t");
    let part = table.partition(date).expect("partition");
    part.long_column(col)
        .unwrap_or_else(|e| panic!("long_column {col:?}: {e}"))
        .to_vec()
}

fn stored_floats(root: &Path, date: Date, col: &str) -> Vec<f64> {
    let db = Database::open(root).expect("open db for floats");
    let table = db.table("t").expect("table t");
    let part = table.partition(date).expect("partition");
    part.float_column(col)
        .unwrap_or_else(|e| panic!("float_column {col:?}: {e}"))
        .to_vec()
}

/// `(name, type)` pairs of table `t`'s stored schema, in order.
fn stored_schema(root: &Path) -> Vec<(String, ColumnType)> {
    let db = Database::open(root).expect("open db for schema");
    let table = db.table("t").expect("table t");
    table
        .schema()
        .iter()
        .map(|c| (c.name.clone(), c.ty))
        .collect()
}

/// Every ALTER kind on a disk table carrying SHORT/INT/REAL
/// columns (seeded via the storage API): add, copy, rename column,
/// implicit retypes, drop, set default (incl. the `-32768`
/// genuine-minimum overflow on the Short column), reorder,
/// grouped/sorted, repair and reopen.
#[test]
fn alter_on_disk_table_with_narrow_types() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let day11 = Date::new(2026, 12, 11).expect("valid date");
    {
        let db = Database::open(&root).expect("open db");
        let mut table = db
            .create_table(
                "t",
                vec![
                    col_with("ts", ColumnType::Timestamp, None),
                    col_with("sym", ColumnType::Symbol, None),
                    col_with("s", ColumnType::Short, None),
                    col_with("i", ColumnType::Int, None),
                    col_with("r", ColumnType::Real, None),
                    col_with("n", ColumnType::Long, None),
                ],
            )
            .expect("create t");
        table
            .append(
                day11,
                Batch::new(vec![
                    ColumnData::Timestamp(vec![
                        TS_2026_12_11_09_00,
                        TS_2026_12_11_09_00 + 3_600_000_000_000,
                    ]),
                    ColumnData::SymbolStr(vec![Some("A".to_string()), Some("B".to_string())]),
                    ColumnData::Short(vec![7, SHORT_NULL]),
                    ColumnData::Int(vec![42, INT_NULL]),
                    ColumnData::Real(vec![1.5, REAL_NULL]),
                    ColumnData::Long(vec![11, 22]),
                ]),
            )
            .expect("seed day 11");
        table
            .append(
                Date::new(2026, 12, 12).expect("valid date"),
                Batch::new(vec![
                    ColumnData::Timestamp(vec![TS_2026_12_11_09_00 + 90_000_000_000_000]),
                    ColumnData::SymbolStr(vec![Some("A".to_string())]),
                    ColumnData::Short(vec![-32767]),
                    ColumnData::Int(vec![100]),
                    ColumnData::Real(vec![-0.25]),
                    ColumnData::Long(vec![33]),
                ]),
            )
            .expect("seed day 12");
        table.flush().expect("flush");
        drop(table);
        drop(db);
    }

    let day12 = Date::new(2026, 12, 12).expect("valid date");
    let day13 = Date::new(2026, 12, 13).expect("valid date");
    // Seeded narrow values on disk (SQL cannot read them until N2).
    assert_eq!(stored_shorts(&root, day11, "s"), vec![7, SHORT_NULL]);
    assert_eq!(stored_ints(&root, day11, "i"), vec![42, INT_NULL]);
    assert_eq!(stored_shorts(&root, day12, "s"), vec![-32767]);

    let engine = Engine::open(&root).expect("reopen via engine");
    // ADD COLUMN (existing SQL type) materialises over every partition.
    ok(&engine, "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5");
    assert_eq!(
        value_rows(&engine, "SELECT px FROM t ORDER BY ts"),
        vec![vec![Value::Float(1.5)]; 3]
    );
    // COPY COLUMN of a Short column (byte copy at width 2; verified
    // on disk at the end) and RENAME COLUMN on the Int column.
    ok(&engine, "ALTER TABLE t COPY COLUMN s TO s_copy");
    ok(&engine, "ALTER TABLE t RENAME COLUMN i TO qty_i");
    // SET DEFAULT with the genuine type minimum: `-32768` on the
    // Short column and `-2147483648` on the Int column are `22003`,
    // never a silent NULL default. The schema must stay unchanged.
    for sql in [
        "ALTER TABLE t ALTER COLUMN s SET DEFAULT -32768",
        "ALTER TABLE t ALTER COLUMN qty_i SET DEFAULT -2147483648",
    ] {
        match engine.execute(sql) {
            Err(Error::Overflow(m)) => {
                assert!(m.contains("out of range"), "{sql}: {m:?}");
            }
            other => panic!("expected Overflow for {sql:?}, got {other:?}"),
        }
    }
    assert_eq!(
        count_rows(&engine, "t"),
        3,
        "failed SET DEFAULT must not change the schema or data"
    );
    ok(&engine, "ALTER TABLE t ALTER COLUMN s SET DEFAULT 7");
    // Omission fills the Short default; untargeted px also fills.
    ok(
        &engine,
        "INSERT INTO t (ts, sym, qty_i, r, n) VALUES \
         ('2026-12-12 11:00:00', 'C', 5, 2.5, 44)",
    );
    // The Short-default fill on omission is verified on disk at the
    // end (day12 `s` gains a trailing 7).
    // Implicit retypes out of the narrow types (existing SQL targets):
    // Real -> LONG rounds half to even, as CAST does; Short -> DOUBLE widens.
    ok(&engine, "ALTER TABLE t ALTER COLUMN r SET DATA TYPE LONG");
    assert_eq!(
        value_rows(&engine, "SELECT r FROM t ORDER BY ts"),
        vec![
            vec![Value::Long(2)],
            vec![Value::Null],
            vec![Value::Long(0)],
            vec![Value::Long(2)]
        ],
        "Real->Long implicit conversion rounds (1.5->2, -0.25->0)"
    );
    ok(
        &engine,
        "ALTER TABLE t ALTER COLUMN s_copy SET DATA TYPE DOUBLE",
    );
    assert_eq!(
        value_rows(&engine, "SELECT s_copy FROM t ORDER BY ts"),
        vec![
            vec![Value::Float(7.0)],
            vec![Value::Null],
            vec![Value::Float(-32767.0)],
            vec![Value::Null]
        ],
        "Short->DOUBLE implicit conversion preserves NULLs"
    );
    // DROP the Int column, then REORDER (ts keeps position 0).
    ok(&engine, "ALTER TABLE t DROP COLUMN qty_i");
    ok(
        &engine,
        "ALTER TABLE t REORDER COLUMNS (ts, n, sym, s, r, px, s_copy)",
    );
    // Reorder is verified through the stored schema below.
    // Grouped/sorted attribute ALTERs + repair over mixed widths.
    ok(&engine, "ALTER TABLE t SET GROUPED sym");
    assert!(
        !find_files(&root, "sym.gidx").is_empty(),
        "SET GROUPED persists sym.gidx"
    );
    ok(&engine, "ALTER TABLE t DROP GROUPED sym");
    ok(&engine, "ALTER TABLE t SET SORTED ts");
    ok(&engine, "ALTER TABLE t DROP SORTED ts");
    ok(&engine, "ALTER TABLE t SET SORTED ts");
    ok(&engine, "ALTER TABLE t REPAIR PARTITIONS");
    assert_eq!(count_rows(&engine, "t"), 4);
    drop(engine);

    // Final stored schema: reorder applied, Int column dropped,
    // narrow types intact, retyped columns at their new types.
    assert_eq!(
        stored_schema(&root),
        vec![
            ("ts".to_string(), ColumnType::Timestamp),
            ("n".to_string(), ColumnType::Long),
            ("sym".to_string(), ColumnType::Symbol),
            ("s".to_string(), ColumnType::Short),
            ("r".to_string(), ColumnType::Long),
            ("px".to_string(), ColumnType::Float),
            ("s_copy".to_string(), ColumnType::Float),
        ],
        "reorder applies: ts, n, sym, s, r, px, s_copy"
    );
    // Short column: original values plus the SET DEFAULT fill (7)
    // on the row inserted by omission.
    assert_eq!(stored_shorts(&root, day11, "s"), vec![7, SHORT_NULL]);
    assert_eq!(stored_shorts(&root, day12, "s"), vec![-32767, 7]);
    // Real -> Long retype landed on disk (rounded).
    assert_eq!(stored_longs(&root, day11, "r"), vec![2, LONG_NULL]);
    assert_eq!(stored_longs(&root, day12, "r"), vec![0, 2]);
    // Short -> DOUBLE copy landed on disk, NULLs preserved.
    let copy11 = stored_floats(&root, day11, "s_copy");
    assert_eq!(copy11[0], 7.0);
    assert!(copy11[1].is_nan(), "copied NULL stays NULL: {copy11:?}");
    let copy12 = stored_floats(&root, day12, "s_copy");
    assert_eq!(copy12[0], -32767.0);
    assert!(copy12[1].is_nan(), "omitted copy is NULL: {copy12:?}");
    assert_eq!(stored_floats(&root, day11, "px"), vec![1.5, 1.5]);

    // Reopen: discovery sees the final schema; a post-restart insert
    // still fills the persisted Short (and Float) defaults.
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(count_rows(&engine, "t"), 4);
    ok(
        &engine,
        "INSERT INTO t (ts, sym) VALUES ('2026-12-13 10:00:00', 'D')",
    );
    drop(engine);
    assert_eq!(stored_shorts(&root, day13, "s"), vec![7]);
    assert_eq!(stored_floats(&root, day13, "px"), vec![1.5]);
    assert_eq!(stored_longs(&root, day13, "n"), vec![LONG_NULL]);
}

/// WAL `AlterTable` retypes between Long/Float/Int/Real and
/// Short/Int on disk: in-range conversions succeed (NULL stays
/// NULL), overflow and genuine-minimum conversions fail `22003`
/// with the schema unchanged.
#[test]
fn alter_wal_retypes_between_narrow_types_disk() {
    let _g = alter_test_lock();
    let day11 = Date::new(2026, 12, 11).expect("valid date");
    let day12 = Date::new(2026, 12, 12).expect("valid date");
    // Long -> Short success, NULL preserved; post-ALTER inserts are
    // range-checked against the new Short column.
    {
        let (_dir, engine) = fresh_numeric_engine(
            vec![1, 2, 3],
            vec![1, 2, 3],
            vec![1.0, 2.0, 3.0],
            vec![11, LONG_NULL, 33],
            vec![1.0, 2.0, 3.0],
        );
        let rec = alter_record(
            1,
            numeric_final_schema(&[("n", ColumnType::Short)]),
            vec![retype_op(6, None)],
        );
        engine.apply_log_record(&rec).expect("long->short apply");
        ok(
            &engine,
            "INSERT INTO t (ts, sym, n) VALUES ('2026-12-12 10:00:00', 'Z', 5)",
        );
        match engine
            .execute("INSERT INTO t (ts, sym, n) VALUES ('2026-12-12 11:00:00', 'Z', 40000)")
        {
            Err(Error::Overflow(m)) => assert!(m.contains("smallint out of range"), "{m:?}"),
            other => panic!("expected smallint Overflow on insert, got {other:?}"),
        }
        drop(engine);
        assert_eq!(
            stored_shorts(&_dir.path().join("db"), day11, "n"),
            vec![11, SHORT_NULL, 33],
            "Long->Short conversion on disk, NULL preserved"
        );
        assert_eq!(
            stored_shorts(&_dir.path().join("db"), day12, "n"),
            vec![5],
            "post-ALTER insert landed in the Short column"
        );
    }
    // Long -> Short overflow (40000): fails, schema unchanged.
    {
        let (_dir, engine) =
            fresh_numeric_engine(vec![1], vec![1], vec![1.0], vec![40000], vec![1.0]);
        let rec = alter_record(
            1,
            numeric_final_schema(&[("n", ColumnType::Short)]),
            vec![retype_op(6, None)],
        );
        match engine.apply_log_record(&rec) {
            Err(Error::Overflow(m)) => assert!(m.contains("smallint out of range"), "{m:?}"),
            other => panic!("expected Overflow, got {other:?}"),
        }
        ok(
            &engine,
            "INSERT INTO t (ts, sym, n) VALUES ('2026-12-12 10:00:00', 'Z', 40000)",
        );
        drop(engine);
        assert_eq!(
            stored_longs(&_dir.path().join("db"), day11, "n"),
            vec![40000],
            "failed retype must leave the Long column in place"
        );
        assert_eq!(
            stored_longs(&_dir.path().join("db"), day12, "n"),
            vec![40000],
            "column still LONG: the same value inserts fine"
        );
    }
    // Long -> Short genuine minimum (-32768 is a value, not NULL,
    // in a Long column): fails `22003`, never a silent NULL.
    {
        let (_dir, engine) =
            fresh_numeric_engine(vec![1], vec![1], vec![1.0], vec![-32768], vec![1.0]);
        let rec = alter_record(
            1,
            numeric_final_schema(&[("n", ColumnType::Short)]),
            vec![retype_op(6, None)],
        );
        match engine.apply_log_record(&rec) {
            Err(Error::Overflow(m)) => assert!(m.contains("smallint out of range"), "{m:?}"),
            other => panic!("expected Overflow, got {other:?}"),
        }
        drop(engine);
        assert_eq!(
            stored_longs(&_dir.path().join("db"), day11, "n"),
            vec![-32768],
            "genuine minimum must not become a silent NULL"
        );
    }
    // Float -> Short rounds half to even, NaN stays NULL.
    {
        let (_dir, engine) = fresh_numeric_engine(
            vec![1, 2, 3],
            vec![1, 2, 3],
            vec![1.0, 2.0, 3.0],
            vec![1, 2, 3],
            vec![1.5, FLOAT_NULL, -0.25],
        );
        let rec = alter_record(
            1,
            numeric_final_schema(&[("x", ColumnType::Short)]),
            vec![retype_op(7, None)],
        );
        engine.apply_log_record(&rec).expect("float->short apply");
        drop(engine);
        assert_eq!(
            stored_shorts(&_dir.path().join("db"), day11, "x"),
            vec![2, SHORT_NULL, 0],
            "Float->Short rounds, NaN stays NULL"
        );
    }
    // Float -> Short overflow and genuine minimum both fail.
    for bad in [40000.0f64, -32768.0, 32768.0] {
        let (_dir, engine) = fresh_numeric_engine(vec![1], vec![1], vec![1.0], vec![1], vec![bad]);
        let rec = alter_record(
            1,
            numeric_final_schema(&[("x", ColumnType::Short)]),
            vec![retype_op(7, None)],
        );
        match engine.apply_log_record(&rec) {
            Err(Error::Overflow(m)) => assert!(m.contains("smallint out of range"), "{m:?}"),
            other => panic!("expected Overflow for x={bad}, got {other:?}"),
        }
        drop(engine);
        assert_eq!(
            stored_floats(&_dir.path().join("db"), day11, "x"),
            vec![bad],
            "failed float->short retype leaves x={bad} unchanged"
        );
    }
    // Int -> Short success, INT_NULL preserved as NULL.
    {
        let (_dir, engine) = fresh_numeric_engine(
            vec![1, 2, 3],
            vec![100, INT_NULL, -32767],
            vec![1.0, 2.0, 3.0],
            vec![1, 2, 3],
            vec![1.0, 2.0, 3.0],
        );
        let rec = alter_record(
            1,
            numeric_final_schema(&[("i", ColumnType::Short)]),
            vec![retype_op(4, None)],
        );
        engine.apply_log_record(&rec).expect("int->short apply");
        drop(engine);
        assert_eq!(
            stored_shorts(&_dir.path().join("db"), day11, "i"),
            vec![100, SHORT_NULL, -32767],
            "Int->Short on disk, INT_NULL preserved as NULL"
        );
    }
    // Int -> Short overflow and genuine minimum both fail.
    for bad in [40000i32, -32768] {
        let (_dir, engine) =
            fresh_numeric_engine(vec![1], vec![bad], vec![1.0], vec![1], vec![1.0]);
        let rec = alter_record(
            1,
            numeric_final_schema(&[("i", ColumnType::Short)]),
            vec![retype_op(4, None)],
        );
        match engine.apply_log_record(&rec) {
            Err(Error::Overflow(m)) => assert!(m.contains("smallint out of range"), "{m:?}"),
            other => panic!("expected Overflow for i={bad}, got {other:?}"),
        }
        drop(engine);
        assert_eq!(
            stored_ints(&_dir.path().join("db"), day11, "i"),
            vec![bad],
            "failed int->short retype leaves i={bad} unchanged"
        );
    }
    // Real -> Int and Real -> Short round half to even, NULL kept.
    for target in [ColumnType::Int, ColumnType::Short] {
        let (_dir, engine) = fresh_numeric_engine(
            vec![1, 2, 3],
            vec![1, 2, 3],
            vec![1.5, REAL_NULL, -0.25],
            vec![1, 2, 3],
            vec![1.0, 2.0, 3.0],
        );
        let rec = alter_record(
            1,
            numeric_final_schema(&[("r", target)]),
            vec![retype_op(5, None)],
        );
        engine
            .apply_log_record(&rec)
            .unwrap_or_else(|e| panic!("real->{target:?} apply: {e}"));
        drop(engine);
        match target {
            ColumnType::Int => assert_eq!(
                stored_ints(&_dir.path().join("db"), day11, "r"),
                vec![2, INT_NULL, 0],
                "Real->Int rounds, NULL kept"
            ),
            ColumnType::Short => assert_eq!(
                stored_shorts(&_dir.path().join("db"), day11, "r"),
                vec![2, SHORT_NULL, 0],
                "Real->Short rounds, NULL kept"
            ),
            other => panic!("unexpected target {other:?}"),
        }
    }
    // Short -> Long widening preserves values and NULL.
    {
        let (_dir, engine) = fresh_numeric_engine(
            vec![7, SHORT_NULL, -32767],
            vec![1, 2, 3],
            vec![1.0, 2.0, 3.0],
            vec![1, 2, 3],
            vec![1.0, 2.0, 3.0],
        );
        let rec = alter_record(
            1,
            numeric_final_schema(&[("s", ColumnType::Long)]),
            vec![retype_op(3, None)],
        );
        engine.apply_log_record(&rec).expect("short->long apply");
        drop(engine);
        assert_eq!(
            stored_longs(&_dir.path().join("db"), day11, "s"),
            vec![7, LONG_NULL, -32767],
            "Short->Long widening preserves values and NULL"
        );
    }
    // USING `n * 2` to Short: overflow fails `22003` ...
    {
        let (_dir, engine) =
            fresh_numeric_engine(vec![1], vec![1], vec![1.0], vec![20000], vec![1.0]);
        let rec = alter_record(
            1,
            numeric_final_schema(&[("n", ColumnType::Short)]),
            vec![retype_op(6, Some("n * 2"))],
        );
        match engine.apply_log_record(&rec) {
            Err(Error::Overflow(m)) => assert!(m.contains("smallint out of range"), "{m:?}"),
            other => panic!("expected Overflow for USING n*2, got {other:?}"),
        }
        drop(engine);
        assert_eq!(
            stored_longs(&_dir.path().join("db"), day11, "n"),
            vec![20000],
            "failed USING retype leaves the schema unchanged"
        );
    }
    // ... and in-range succeeds, with NULL * 2 staying NULL.
    {
        let (_dir, engine) = fresh_numeric_engine(
            vec![1, 2],
            vec![1, 2],
            vec![1.0, 2.0],
            vec![11, LONG_NULL],
            vec![1.0, 2.0],
        );
        let rec = alter_record(
            1,
            numeric_final_schema(&[("n", ColumnType::Short)]),
            vec![retype_op(6, Some("n * 2"))],
        );
        engine.apply_log_record(&rec).expect("USING n*2 apply");
        drop(engine);
        assert_eq!(
            stored_shorts(&_dir.path().join("db"), day11, "n"),
            vec![22, SHORT_NULL],
            "USING n*2 in range; NULL * 2 stays NULL"
        );
    }
}

/// WAL `AlterTable` retypes on the mem engine: Long -> Short, an
/// ADD COLUMN Short with default, and COPY COLUMN of the Short
/// column; overflow leaves the schema unchanged.
#[test]
fn alter_wal_retypes_on_mem_engine() {
    let _g = alter_test_lock();
    let engine = Engine::in_memory();
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG, px DOUBLE)",
    );
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 11, 1.5), \
         ('2026-12-11 11:00:00', 'B', NULL, 2.5)",
    );
    // Retype n LONG -> SHORT (implicit; ids positional 1..4).
    let final_v2 = vec![
        col_with("ts", ColumnType::Timestamp, None),
        col_with("sym", ColumnType::Symbol, None),
        col_with("n", ColumnType::Short, None),
        col_with("px", ColumnType::Float, None),
    ];
    engine
        .apply_log_record(&alter_record(1, final_v2.clone(), vec![retype_op(3, None)]))
        .expect("mem long->short apply");
    // SQL cannot read the Short column until N2; the values are
    // verified below by retyping back to LONG in a later record.
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 12:00:00', 'C', 5, 3.5)",
    );
    // COPY COLUMN n (now Short) TO n_copy.
    let mut final_v3 = final_v2.clone();
    final_v3.push(col_with("n_copy", ColumnType::Short, None));
    engine
        .apply_log_record(&alter_record(
            2,
            final_v3,
            vec![AlterOp::CopyColumn {
                dst_id: 5,
                src_id: 3,
            }],
        ))
        .expect("mem copy short column");
    // ADD COLUMN code SHORT DEFAULT 9 fills existing rows.
    let final_v4 = vec![
        col_with("ts", ColumnType::Timestamp, None),
        col_with("sym", ColumnType::Symbol, None),
        col_with("n", ColumnType::Short, None),
        col_with("px", ColumnType::Float, None),
        col_with("n_copy", ColumnType::Short, None),
        col_with("code", ColumnType::Short, Some(ColumnDefault::Short(9))),
    ];
    engine
        .apply_log_record(&alter_record(
            3,
            final_v4,
            vec![AlterOp::AddColumn { id: 6 }],
        ))
        .expect("mem add short column with default");
    // Omitting `code` on later inserts takes the default too.
    ok(
        &engine,
        "INSERT INTO t (ts, sym, n, px, n_copy) VALUES \
         ('2026-12-11 13:00:00', 'D', 1, 4.5, 1)",
    );
    // Retype all three Short columns back to LONG (one record,
    // three ops) so the mem values become SQL-readable; this proves
    // the Long->Short conversion, the COPY and the ADD-default fill
    // (including the omission fill on the last insert) all landed.
    let final_v5 = vec![
        col_with("ts", ColumnType::Timestamp, None),
        col_with("sym", ColumnType::Symbol, None),
        col_with("n", ColumnType::Long, None),
        col_with("px", ColumnType::Float, None),
        col_with("n_copy", ColumnType::Long, None),
        col_with("code", ColumnType::Long, None),
    ];
    engine
        .apply_log_record(&alter_record(
            4,
            final_v5,
            vec![retype_op(3, None), retype_op(5, None), retype_op(6, None)],
        ))
        .expect("mem short->long retype back");
    assert_eq!(
        value_rows(&engine, "SELECT n, n_copy, code FROM t ORDER BY ts"),
        vec![
            vec![Value::Long(11), Value::Long(11), Value::Long(9)],
            vec![Value::Null, Value::Null, Value::Long(9)],
            vec![Value::Long(5), Value::Long(5), Value::Long(9)],
            vec![Value::Long(1), Value::Long(1), Value::Long(9)],
        ],
        "mem Short values round-trip: convert, copy, add-default, omission fill"
    );

    // Overflow / genuine minimum on mem: schema unchanged.
    for bad in [40000i64, -32768] {
        let engine = Engine::in_memory();
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
        ok(
            &engine,
            &format!("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', {bad})"),
        );
        let final_schema = vec![
            col_with("ts", ColumnType::Timestamp, None),
            col_with("sym", ColumnType::Symbol, None),
            col_with("n", ColumnType::Short, None),
        ];
        match engine.apply_log_record(&alter_record(1, final_schema, vec![retype_op(3, None)])) {
            Err(Error::Overflow(m)) => assert!(m.contains("smallint out of range"), "{m:?}"),
            other => panic!("expected Overflow for mem n={bad}, got {other:?}"),
        }
        assert_eq!(
            value_rows(&engine, "SELECT n FROM t"),
            vec![vec![Value::Long(bad)]],
            "failed mem retype leaves n={bad} unchanged"
        );
        // The column is still LONG: the same value inserts fine.
        ok(
            &engine,
            &format!("INSERT INTO t VALUES ('2026-12-11 11:00:00', 'B', {bad})"),
        );
    }
}

/// Retyping an existing column TO the variable numeric tier in a WAL
/// `AlterTable` succeeds (task N7): the rewrite materialises an
/// `(offsets, ~var)` pair with the converted value, on disk and in
/// memory, instead of dividing by a width of 0 or panicking. Adding a
/// NEW variable column stays an all-NULL pair (task N6).
#[test]
fn alter_variable_numeric_retype_succeeds() {
    let _g = alter_test_lock();
    let apply = |engine: &Engine, final_schema: Vec<ColumnDef>, ops: Vec<AlterOp>| {
        engine.apply_log_record(&alter_record(1, final_schema, ops))
    };
    let two_col = |n_def: ColumnDef| vec![col_with("ts", ColumnType::Timestamp, None), n_def];

    // Disk: retype LONG -> unconstrained numeric.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open");
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, n LONG)");
        ok(&engine, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)");
        let res = apply(
            &engine,
            two_col(col_numeric("n", "numeric")),
            vec![retype_op(2, None)],
        );
        assert!(res.is_ok(), "unconstrained numeric retype: {res:?}");
        assert_eq!(
            value_rows(&engine, "SELECT n FROM t"),
            vec![vec![n7_num("1")]],
            "unconstrained variable retype must keep the exact value"
        );
    }
    // Disk: retype LONG -> numeric(39,0) (variable tier).
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open");
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, n LONG)");
        ok(&engine, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)");
        let res = apply(
            &engine,
            two_col(col_numeric("n", "numeric(39,0)")),
            vec![retype_op(2, None)],
        );
        assert!(res.is_ok(), "numeric(39,0) retype: {res:?}");
        assert_eq!(
            value_rows(&engine, "SELECT n FROM t"),
            vec![vec![n7_num("1")]]
        );
    }
    // Disk: ADD COLUMN numeric(100,2) (variable tier) is supported
    // post-N6: the new column is an empty (offsets, ~var) pair and its
    // existing rows read back as NULL. A variable REWRITE target (the
    // retype cases above) is supported since N7.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open");
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, n LONG)");
        ok(&engine, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)");
        let mut final_schema = two_col(col_with("n", ColumnType::Long, None));
        final_schema.push(col_numeric("amount", "numeric(100,2)"));
        let res = apply(&engine, final_schema, vec![AlterOp::AddColumn { id: 3 }]);
        assert!(res.is_ok(), "add numeric(100,2): {res:?}");
        assert_eq!(
            value_rows(&engine, "SELECT amount FROM t"),
            vec![vec![Value::Null]]
        );
        assert_eq!(
            value_rows(&engine, "SELECT n FROM t"),
            vec![vec![Value::Long(1)]]
        );
    }
    // Disk: retype to a fixed-tier numeric materialises (task N3):
    // LONG -> numeric(10,2) converts in place, and ADD COLUMN on
    // the F16 tier fills its numeric default over existing rows.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open");
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, n LONG)");
        ok(&engine, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)");
        apply(
            &engine,
            two_col(col_numeric("n", "numeric(10,2)")),
            vec![retype_op(2, None)],
        )
        .expect("fixed-tier numeric retype applies");
        assert_eq!(
            value_rows(&engine, "SELECT n FROM t"),
            vec![vec![Value::Numeric(Decimal::parse("1.00").unwrap())]]
        );
        let mut final_schema = two_col(col_numeric("n", "numeric(10,2)"));
        let mut amount = col_numeric("amount", "numeric(20,2)");
        amount.default = Some(ColumnDefault::Numeric(
            Decimal::parse("2.50").expect("default decimal"),
        ));
        final_schema.push(amount);
        engine
            .apply_log_record(&alter_record(
                2,
                final_schema,
                vec![AlterOp::AddColumn { id: 3 }],
            ))
            .expect("add F16 numeric column with default");
        assert_eq!(
            value_rows(&engine, "SELECT amount FROM t"),
            vec![vec![Value::Numeric(Decimal::parse("2.50").unwrap())]]
        );
        // Omission-fill on the mem/disk insert path takes the default.
        ok(
            &engine,
            "INSERT INTO t (ts, n) VALUES ('2026-12-11 11:00:00', 5)",
        );
        assert_eq!(
            value_rows(&engine, "SELECT amount FROM t ORDER BY ts DESC LIMIT 1"),
            vec![vec![Value::Numeric(Decimal::parse("2.50").unwrap())]]
        );
    }
    // Mem: fixed-tier numeric retype + ADD COLUMN execute too.
    {
        let engine = Engine::in_memory();
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, n LONG)");
        ok(&engine, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 7)");
        engine
            .apply_log_record(&alter_record(
                1,
                two_col(col_numeric("n", "numeric(10,2)")),
                vec![retype_op(2, None)],
            ))
            .expect("mem fixed-tier numeric retype applies");
        assert_eq!(
            value_rows(&engine, "SELECT n FROM t"),
            vec![vec![Value::Numeric(Decimal::parse("7.00").unwrap())]]
        );
        let mut final_schema = two_col(col_numeric("n", "numeric(10,2)"));
        let mut amount = col_numeric("amount", "numeric(20,2)");
        amount.default = Some(ColumnDefault::Numeric(
            Decimal::parse("3.25").expect("default decimal"),
        ));
        final_schema.push(amount);
        engine
            .apply_log_record(&alter_record(
                2,
                final_schema,
                vec![AlterOp::AddColumn { id: 3 }],
            ))
            .expect("mem add F16 numeric column with default");
        assert_eq!(
            value_rows(&engine, "SELECT amount FROM t"),
            vec![vec![Value::Numeric(Decimal::parse("3.25").unwrap())]]
        );
    }
    // Mem: retype to unconstrained numeric, and ADD numeric(39,0).
    {
        let engine = Engine::in_memory();
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, n LONG)");
        ok(&engine, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1)");
        let res = apply(
            &engine,
            two_col(col_numeric("n", "numeric")),
            vec![retype_op(2, None)],
        );
        assert!(res.is_ok(), "mem unconstrained numeric retype: {res:?}");
        assert_eq!(
            value_rows(&engine, "SELECT n FROM t"),
            vec![vec![n7_num("1")]]
        );

        let mut final_schema = two_col(col_numeric("n", "numeric"));
        final_schema.push(col_numeric("amount", "numeric(39,0)"));
        // The unconstrained retype above now succeeds, so the catalog is
        // at version 2 and this ADD must expect version 2.
        let res = engine.apply_log_record(&alter_record(
            2,
            final_schema,
            vec![AlterOp::AddColumn { id: 3 }],
        ));
        assert!(res.is_ok(), "mem add numeric(39,0): {res:?}");
        assert_eq!(
            value_rows(&engine, "SELECT amount FROM t"),
            vec![vec![Value::Null]]
        );
        assert_eq!(
            value_rows(&engine, "SELECT n FROM t"),
            vec![vec![n7_num("1")]]
        );
    }
}

// ---------------------------------------------------------------------------
// IF EXISTS / IF NOT EXISTS forms: skip a missing object, keep the error
// without the guard, in memory and on disk (including WAL replay).
// ---------------------------------------------------------------------------

fn column_names(engine: &Engine, table: &str) -> Vec<String> {
    match ok(engine, &format!("SELECT * FROM {table} LIMIT 0")) {
        QueryResult::Rows(rs) => rs.column_names,
        other => panic!("expected rows for {table}: {other:?}"),
    }
}

/// Every IF EXISTS / IF NOT EXISTS form ALTER accepts must skip a
/// missing object (with a successful command), while the unguarded
/// form still errors with 42703 (`Error::UnknownColumn`). The guard
/// must also work inside a multi-action ALTER, where the later
/// actions have to see the schema after the skipped one.
#[test]
fn alter_if_exists_forms_skip_missing_in_memory_and_disk() {
    // The disk sections execute real ALTER publishes, which pass
    // the same fault checkpoints the fault tests arm one-shot:
    // keep the whole test under the lock so it cannot consume (or
    // be failed by) another test's armed fault.
    let _g = alter_test_lock();
    let setup = [
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG, q LONG)",
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1, 2)",
    ];

    // ---- in memory -------------------------------------------------------
    {
        let engine = Engine::in_memory();
        for sql in setup {
            ok(&engine, sql);
        }
        assert!(matches!(
            engine.execute("ALTER TABLE t DROP COLUMN nosuch"),
            Err(Error::UnknownColumn(_))
        ));
        match ok(&engine, "ALTER TABLE t DROP COLUMN IF EXISTS nosuch") {
            QueryResult::Command { tag, .. } => assert_eq!(tag, "ALTER TABLE"),
            other => panic!("expected ALTER command, got {other:?}"),
        }
        assert_eq!(column_names(&engine, "t"), vec!["ts", "sym", "n", "q"]);
        // Multi-action: skip the missing column, drop a present one,
        // then add a new column (fresh id, correct final schema).
        ok(
            &engine,
            "ALTER TABLE t DROP COLUMN IF EXISTS nosuch, DROP COLUMN q, ADD COLUMN p LONG",
        );
        assert_eq!(column_names(&engine, "t"), vec!["ts", "sym", "n", "p"]);
        // The other guarded forms keep their established skip semantics.
        ok(
            &engine,
            "ALTER TABLE t ADD COLUMN IF NOT EXISTS n LONG, ADD COLUMN IF NOT EXISTS r LONG",
        );
        assert_eq!(column_names(&engine, "t"), vec!["ts", "sym", "n", "p", "r"]);
        ok(&engine, "ALTER TABLE IF EXISTS nosuch DROP COLUMN n");
        assert_eq!(count_rows(&engine, "t"), 1);
    }

    // ---- on disk (plain, then reopen) -----------------------------------
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let engine = Engine::open(&root).expect("open");
            for sql in setup {
                ok(&engine, sql);
            }
            assert!(matches!(
                engine.execute("ALTER TABLE t DROP COLUMN nosuch"),
                Err(Error::UnknownColumn(_))
            ));
            ok(&engine, "ALTER TABLE t DROP COLUMN IF EXISTS nosuch");
            ok(
                &engine,
                "ALTER TABLE t DROP COLUMN IF EXISTS nosuch, DROP COLUMN q",
            );
            ok(&engine, "ALTER TABLE t ADD COLUMN IF NOT EXISTS n LONG");
            assert_eq!(column_names(&engine, "t"), vec!["ts", "sym", "n"]);
        }
        let engine = Engine::open(&root).expect("reopen after alter");
        assert_eq!(column_names(&engine, "t"), vec!["ts", "sym", "n"]);
        assert_eq!(count_rows(&engine, "t"), 1);
        // The unguarded error stays an error after reopen too.
        assert!(matches!(
            engine.execute("ALTER TABLE t DROP COLUMN nosuch"),
            Err(Error::UnknownColumn(_))
        ));
    }

    // ---- on disk with WAL: replay must produce the same schema -----------
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let (engine, _state) = replicated_engine(&root);
            for sql in setup {
                ok(&engine, sql);
            }
            ok(
                &engine,
                "ALTER TABLE t DROP COLUMN IF EXISTS nosuch, DROP COLUMN q",
            );
            assert_eq!(column_names(&engine, "t"), vec!["ts", "sym", "n"]);
        }
        // Reopen with a fresh WAL engine: every record is replayed.
        let (engine, _state) = replicated_engine(&root);
        assert_eq!(column_names(&engine, "t"), vec!["ts", "sym", "n"]);
        assert_eq!(count_rows(&engine, "t"), 1);
    }
}

// ---------------------------------------------------------------------------
// N7: ALTER retype across the whole numeric family (§8.4) — including the
// variable offset-pair tier (§5.4) — on disk and in memory, with tombstones,
// typmod preservation, atomic overflow failure, publish faults and a manual
// follower byte comparison.
// ---------------------------------------------------------------------------

fn n7_seed_long(engine: &Engine, vals: &[i64]) {
    ok(engine, "CREATE TABLE t (ts TIMESTAMP, n LONG)");
    for (i, v) in vals.iter().enumerate() {
        ok(
            engine,
            &format!(
                "INSERT INTO t VALUES ('2026-12-11 {:02}:00:00', {v})",
                10 + i
            ),
        );
    }
}

fn n7_num(s: &str) -> Value {
    Value::Numeric(Decimal::parse(s).expect("decimal literal"))
}

/// Mirror of `partition::resolve_storage_dir` (that module is private to
/// the library): `CURRENT` names a `gen-*` directory once the ALTER has
/// flipped a partition; before that the column files sit at the root.
fn n7_storage_dir(part: &Path) -> PathBuf {
    if let Ok(text) = fs::read_to_string(part.join("CURRENT")) {
        let name = text.trim();
        if name
            .strip_prefix("gen-")
            .is_some_and(|d| !d.is_empty() && d.bytes().all(|b| b.is_ascii_digit()))
        {
            return part.join(name);
        }
    }
    part.to_path_buf()
}

fn n7_long_rows(engine: &Engine) -> Vec<Vec<Value>> {
    value_rows(engine, "SELECT n FROM t ORDER BY ts")
}

/// LONG -> variable numeric -> LONG -> fixed F8 -> fixed F16 -> variable
/// (unconstrained). Every tier change must round-trip the exact values,
/// on disk and in memory. The F8 -> F16 step is the design's generation
/// flip with a tier change.
#[test]
fn n7_variable_retype_roundtrip_disk_and_mem() {
    let _g = alter_test_lock();
    let steps: &[(&str, Vec<Vec<Value>>)] = &[
        (
            "NUMERIC(39,2)",
            vec![vec![n7_num("1.00")], vec![n7_num("2.00")]],
        ),
        ("LONG", vec![vec![Value::Long(1)], vec![Value::Long(2)]]),
        (
            "NUMERIC(10,2)",
            vec![vec![n7_num("1.00")], vec![n7_num("2.00")]],
        ),
        // Generation flip F8 -> F16 (precision 19 changes the tier).
        (
            "NUMERIC(20,2)",
            vec![vec![n7_num("1.00")], vec![n7_num("2.00")]],
        ),
        ("NUMERIC", vec![vec![n7_num("1.00")], vec![n7_num("2.00")]]),
    ];
    // Disk.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open");
        n7_seed_long(&engine, &[1, 2]);
        for (ty, want) in steps {
            ok(
                &engine,
                &format!("ALTER TABLE t ALTER COLUMN n SET DATA TYPE {ty}"),
            );
            assert_eq!(n7_long_rows(&engine), *want, "disk retype to {ty}");
        }
    }
    // Disk, sealed: the build reads a sealed `gen-*` generation and
    // flips to a fresh one; the variable pair must survive the seal.
    // A seal needs a CLUSTER BY column, so seed a clustered table and
    // retype the non-cluster column `n`.
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open");
        ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)",
        );
        for (i, v) in [1, 2].iter().enumerate() {
            ok(
                &engine,
                &format!(
                    "INSERT INTO t (ts, sym, n) VALUES ('2026-12-11 {:02}:00:00', 'A', {v})",
                    10 + i
                ),
            );
        }
        ok(&engine, "SEAL TABLE t FOR DATE '2026-12-11'");
        for (ty, want) in steps {
            ok(
                &engine,
                &format!("ALTER TABLE t ALTER COLUMN n SET DATA TYPE {ty}"),
            );
            assert_eq!(n7_long_rows(&engine), *want, "sealed disk retype to {ty}");
        }
    }
    // Memory: same matrix through the mem transform / pair path.
    {
        let engine = Engine::in_memory();
        n7_seed_long(&engine, &[1, 2]);
        for (ty, want) in steps {
            ok(
                &engine,
                &format!("ALTER TABLE t ALTER COLUMN n SET DATA TYPE {ty}"),
            );
            assert_eq!(n7_long_rows(&engine), *want, "mem retype to {ty}");
        }
    }
}

/// USING into a variable column, and PostgreSQL rounding on the way in.
/// `n / 4` on 1, 2, 3 rounds half away from zero to 0.25, 0.50, 0.75.
#[test]
fn n7_variable_retype_using_rounds_pg_style() {
    let _g = alter_test_lock();
    let engine = Engine::in_memory();
    n7_seed_long(&engine, &[1, 2, 3]);
    ok(
        &engine,
        "ALTER TABLE t ALTER COLUMN n SET DATA TYPE NUMERIC(39,2) USING n::numeric / 4",
    );
    assert_eq!(
        n7_long_rows(&engine),
        vec![
            vec![n7_num("0.25")],
            vec![n7_num("0.50")],
            vec![n7_num("0.75")]
        ]
    );
}

/// A retype that overflows any row fails the WHOLE ALTER: the record is
/// not published, the old schema and all old values remain, and a later
/// valid ALTER still works (no half-built generation leaked).
#[test]
fn n7_retype_overflow_fails_whole_alter() {
    let _g = alter_test_lock();
    // integer -> smallint (seed via the storage API: SQL has no SMALLINT
    // literal type yet, but the WAL matrix is the same one SQL drives).
    {
        let (_dir, engine) = fresh_numeric_engine(
            vec![0, 0],
            vec![1, 40_000],
            vec![0.0, 0.0],
            vec![0, 0],
            vec![0.0, 0.0],
        );
        let mut schema = numeric_final_schema(&[("i", ColumnType::Short)]);
        // id 4 = `i` in the seed schema (ts=1 sym=2 s=3 i=4).
        let res =
            engine.apply_log_record(&alter_record(1, schema.clone(), vec![retype_op(4, None)]));
        assert!(
            res.is_err(),
            "integer -> smallint overflow must fail: {res:?}"
        );
        assert_eq!(
            value_rows(&engine, "SELECT i FROM t ORDER BY ts"),
            vec![vec![Value::Long(1)], vec![Value::Long(40_000)]]
        );
        // A valid retype on the same table still applies.
        schema = numeric_final_schema(&[("i", ColumnType::Long)]);
        engine
            .apply_log_record(&alter_record(1, schema, vec![retype_op(4, None)]))
            .expect("identity retype after failed ALTER");
    }
    // numeric(10,2) -> numeric(5,2) overflow (variable-free fixed tiers).
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let engine = Engine::open(&root).expect("open");
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, n NUMERIC(10,2))");
        // 1234.56 needs 6 digits; numeric(5,2) holds at most 5 (3
        // integer + 2 fractional), so the assignment must overflow.
        ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1234.56)",
        );
        let res = engine.execute("ALTER TABLE t ALTER COLUMN n SET DATA TYPE NUMERIC(5,2)");
        assert!(
            res.is_err(),
            "numeric(10,2) -> numeric(5,2) overflow: {res:?}"
        );
        assert_eq!(
            value_rows(&engine, "SELECT n FROM t"),
            vec![vec![n7_num("1234.56")]]
        );
    }
}

/// A DELETE tombstone is carried into the rewritten generation: the
/// retired row never reappears and every survivor keeps its exact value
/// after a retype into the variable tier.
#[test]
fn n7_variable_retype_preserves_delete_tombstones() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open");
    n7_seed_long(&engine, &[1, 2, 3]);
    ok(&engine, "DELETE FROM t WHERE n = 2");
    ok(
        &engine,
        "ALTER TABLE t ALTER COLUMN n SET DATA TYPE NUMERIC(39,2)",
    );
    assert_eq!(
        value_rows(&engine, "SELECT n FROM t ORDER BY n"),
        vec![vec![n7_num("1.00")], vec![n7_num("3.00")]]
    );
    // The tombstone survives a reopen (the pointer is rebound to the
    // flipped generation, not resurrected).
    drop(engine);
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(
        value_rows(&engine, "SELECT n FROM t ORDER BY n"),
        vec![vec![n7_num("1.00")], vec![n7_num("3.00")]]
    );
}

/// Typmod survives a rename + add + drop in one ALTER: the renamed
/// column still reads as numeric(39,2), the added variable column fills
/// default values, and the dropped column is gone.
#[test]
fn n7_typmod_preserved_across_rename_add_drop() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, n NUMERIC(39,2), x LONG)",
    );
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 10:00:00', 12.34, 7)",
    );
    // ids: ts=1, n=2, x=3; add id=4.
    let mut renamed = col_numeric("m", "numeric(39,2)");
    renamed.id = 2;
    let ts = col_with("ts", ColumnType::Timestamp, None);
    let mut amount = col_numeric("amount", "numeric(100,4)");
    amount.id = 4;
    amount.default = Some(ColumnDefault::Numeric(Decimal::parse("9.99").unwrap()));
    engine
        .apply_log_record(&alter_record(
            1,
            vec![ts, renamed, amount],
            vec![AlterOp::DropColumn { id: 3 }, AlterOp::AddColumn { id: 4 }],
        ))
        .expect("rename+add+drop");
    assert_eq!(
        value_rows(&engine, "SELECT m, amount FROM t"),
        vec![vec![n7_num("12.34"), n7_num("9.99")]]
    );
    assert_eq!(column_names(&engine, "t"), vec!["ts", "m", "amount"]);
    // Both typmods are persisted verbatim in the on-disk schema.
    let schema_text = fs::read_to_string(
        dir.path()
            .join("db")
            .join("2026.12.11")
            .join("t")
            .join(".schema"),
    )
    .expect(".schema");
    assert!(schema_text.contains("numeric(39,2)"), "{schema_text}");
    assert!(schema_text.contains("numeric(100,4)"), "{schema_text}");
}

#[cfg(feature = "fault-inject")]
#[test]
fn n7_variable_retype_fault_at_each_publish_step() {
    let _g = alter_test_lock();
    for point in PUBLISH_FAULT_POINTS {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let engine = Engine::open(&root).expect("open");
            n7_seed_long(&engine, &[1, 2]);
            set_alter_fault(point);
            let res = engine.execute("ALTER TABLE t ALTER COLUMN n SET DATA TYPE NUMERIC(39,2)");
            set_alter_fault(0);
            assert!(
                res.is_err(),
                "fault point {point}: ALTER unexpectedly succeeded"
            );
            assert_eq!(
                n7_long_rows(&engine),
                vec![vec![Value::Long(1)], vec![Value::Long(2)]],
                "fault point {point}: values changed in-process"
            );
        }
        let engine = Engine::open(&root).expect("reopen");
        assert_eq!(
            n7_long_rows(&engine),
            vec![vec![Value::Long(1)], vec![Value::Long(2)]],
            "fault point {point}: values changed after restart"
        );
    }
}

/// An ALTER fault stays armed until it is explicitly disarmed. A one-shot
/// fault could be consumed by a background ALTER of a concurrent test
/// before the test that armed it reached its own checkpoint, making that
/// ALTER unexpectedly succeed (the n7 flake). Sticky faults prevent the
/// steal: every matching checkpoint fails until `set_alter_fault(0)`.
#[cfg(feature = "fault-inject")]
#[test]
fn alter_fault_stays_armed_until_disarmed() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open");
    ok(&engine, "CREATE TABLE t (n LONG)");
    ok(&engine, "INSERT INTO t VALUES (1), (2)");

    set_alter_fault(ALTER_FAULT_MID_BUILD);
    assert!(
        engine
            .execute("ALTER TABLE t ADD COLUMN a DOUBLE DEFAULT 1")
            .is_err(),
        "first ALTER must fail at the armed fault"
    );
    assert!(
        engine
            .execute("ALTER TABLE t ADD COLUMN b DOUBLE DEFAULT 2")
            .is_err(),
        "fault must stay armed until explicitly disarmed"
    );
    set_alter_fault(0);
    ok(&engine, "ALTER TABLE t ADD COLUMN c DOUBLE DEFAULT 3");
}

/// Compare the variable pair bytes the leader and a manual-mode follower
/// materialise for the same ALTER: offsets, blob and `.schema` must be
/// byte-identical (the determinism contract for replicated builds).
#[cfg(feature = "server")]
#[allow(clippy::await_holding_lock)] // test-wide ALTER serialization, intentional
#[tokio::test(flavor = "multi_thread")]
async fn n7_manual_follower_byte_comparison_variable_retype() {
    use esuyo_tsdb::repl::net::{start_node, NodeConfig};
    use esuyo_tsdb::AckMode;
    use std::time::Duration;

    let secret = b"n7-byte-compare-secret".to_vec();
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let mk = |root: &Path, role: Role, id: &str| {
        let cfg = ReplConfig {
            node_id: id.to_string(),
            initial_role: Some(role),
            ack_mode: AckMode::Local,
            ..Default::default()
        };
        let state = Arc::new(ReplState::new(root.to_path_buf(), cfg).expect("repl state"));
        let _ = state.set_role(role);
        let opts = EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..EngineOptions::default()
        };
        (
            Arc::new(Engine::open_with_options(root, opts).expect("engine")),
            state,
        )
    };
    // Hold the process-global ALTER lock for the whole test: the
    // follower node applies the retype on its own thread until
    // shutdown, and that apply passes the same fault checkpoints
    // the fault tests arm one-shot — releasing the lock after the
    // leader write lets the follower consume another test's fault.
    let _g = alter_test_lock();
    let (leader, lstate) = {
        let (leader, lstate) = mk(ldir.path(), Role::Leader, "n7-leader");
        n7_seed_long(&leader, &[1, 2, 3]);
        ok(
            &leader,
            "ALTER TABLE t ALTER COLUMN n SET DATA TYPE NUMERIC(39,2)",
        );
        (leader, lstate)
    };

    let lnode = start_node(
        Arc::clone(&leader),
        Arc::clone(&lstate),
        NodeConfig {
            allow_insecure_loopback: false,
            secret: Some(secret.clone()),
            listen_addr: Some("127.0.0.1:0".to_string()),
            follow_addr: None,
        },
    )
    .await
    .expect("leader node");
    let addr = lnode.repl_addr().expect("repl addr").to_string();

    let (follower, fstate) = mk(rdir.path(), Role::Replica, "n7-replica");
    fstate
        .set_leader_addr(Some(addr.clone()))
        .expect("leader addr");
    let fnode = start_node(
        Arc::clone(&follower),
        Arc::clone(&fstate),
        NodeConfig {
            allow_insecure_loopback: false,
            secret: Some(secret),
            listen_addr: Some("127.0.0.1:0".to_string()),
            follow_addr: Some(addr),
        },
    )
    .await
    .expect("follower node");
    let seq = lstate.applied_seq();
    assert!(
        fstate.wait_for_seq(seq, Duration::from_secs(20)),
        "follower did not replay the retype: {:?}",
        fstate.status_rows()
    );
    assert_eq!(
        value_rows(&follower, "SELECT n FROM t ORDER BY ts"),
        vec![
            vec![n7_num("1.00")],
            vec![n7_num("2.00")],
            vec![n7_num("3.00")]
        ]
    );

    let pair_bytes = |root: &Path| {
        let part = root.join("2026.12.11").join("t");
        let live = n7_storage_dir(&part);
        (
            fs::read(live.join("n")).expect("offsets"),
            fs::read(live.join("n~var")).expect("blob"),
            // `.schema` is rewritten at the partition root, not in the
            // flipped generation directory.
            fs::read(part.join(".schema")).expect(".schema"),
        )
    };
    assert_eq!(
        pair_bytes(ldir.path()),
        pair_bytes(rdir.path()),
        "leader/follower variable pair bytes diverged"
    );
    fnode.shutdown();
    lnode.shutdown();
}

/// Issue #210: a cleanly renamed table keeps its genesis `#table`
/// identity, so offline `verify-data` must accept it — through
/// rename chains (t -> t2 -> t3), a rename back, and name reuse
/// (a fresh table created under the original genesis name while
/// the renamed table lives on under its new name). Covers a
/// clustered, multi-partition table with a compressed partition.
#[test]
fn rename_table_verifies_clean_chains_and_recreate() {
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Engine::open(&root).expect("open");
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG) CLUSTER BY (sym)",
    );
    for (day, base) in [("2026-12-11", 0i64), ("2026-12-12", 1000)] {
        let vals: Vec<String> = (0..12)
            .map(|i| {
                format!(
                    "('{day} 10:{:02}:{:02}', 'S{}', {}.5, {})",
                    i / 60,
                    i % 60,
                    i % 3,
                    i as f64,
                    base + i
                )
            })
            .collect();
        ok(
            &engine,
            &format!("INSERT INTO t VALUES {}", vals.join(", ")),
        );
    }
    ok(&engine, "SEAL TABLE t FOR DATE '2026-12-11'");
    ok(&engine, "COMPRESS TABLE t FOR DATE '2026-12-11'");
    // Chain t -> t2 -> t3, then back t3 -> t2, then on t2 -> t4.
    ok(&engine, "ALTER TABLE t RENAME TO t2");
    ok(&engine, "ALTER TABLE t2 RENAME TO t3");
    assert_eq!(value_rows(&engine, "SELECT n FROM t3 ORDER BY n").len(), 24);
    ok(&engine, "ALTER TABLE t3 RENAME TO t2");
    ok(&engine, "ALTER TABLE t2 RENAME TO t4");
    // Name reuse: the genesis name `t` is free again; a fresh table
    // there carries the same genesis id as t4's identity.
    ok(
        &engine,
        "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, n LONG) CLUSTER BY (sym)",
    );
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-13 10:00:00', 'NEW', 1.5, 7777)",
    );
    assert_eq!(value_rows(&engine, "SELECT n FROM t").len(), 1);
    assert_eq!(value_rows(&engine, "SELECT n FROM t4").len(), 24);
    drop(engine);

    // Offline audit: every partition of both tables clean, and no
    // `#table` mismatch anywhere (the #210 failure mode).
    let reports = esuyo_tsdb::verify_data_dir(&root).expect("verify-data");
    assert!(!reports.is_empty(), "expected partition reports");
    for (part, report) in &reports {
        assert!(
            report.is_clean(),
            "partition {part:?} must verify clean after rename chain + recreate: {:?}",
            report.meta_issues
        );
        assert!(
            !report.meta_issues.iter().any(|i| i.contains("#table id")),
            "no #table issue may remain on {part:?}: {:?}",
            report.meta_issues
        );
    }
    eprintln!(
        "rename-verify cases examined: N={} partitions",
        reports.len()
    );
    assert!(
        reports.len() >= 3,
        "expected >= 3 partitions, got {}",
        reports.len()
    );

    // Both tables reopen with their own rows (no conflation).
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(
        value_rows(&engine, "SELECT n FROM t ORDER BY n"),
        vec![vec![Value::Long(7777)]]
    );
    let t4_rows = value_rows(&engine, "SELECT n FROM t4 ORDER BY n");
    assert_eq!(t4_rows.len(), 24);
    assert_eq!(t4_rows[0], vec![Value::Long(0)]);
    assert_eq!(t4_rows[23], vec![Value::Long(1011)]);
}
