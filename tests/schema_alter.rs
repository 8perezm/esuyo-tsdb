//! Schema v2 / ALTER (design §§4–7): B1 omission-fill tests.
//!
//! A schema carrying `ColumnDefault`s is created through the library
//! `Database` API (so the defaults land in the on-disk `.schema` v2
//! file), then reopened through `Engine`. INSERTs that omit a
//! defaulted column must fill the default; explicitly targeted
//! NULLs and columns without defaults keep the NULL sentinel.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::repl::record::AlterOp;
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{
    Batch, ColumnData, ColumnDef, ColumnDefault, ColumnType, Database, Date, Engine, EngineOptions,
    Error, LogRecord, QueryResult, RecordKind, ReplConfig, ReplState, Value,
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
        vec![vec![Value::Long(1)], vec![Value::Long(1)]]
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
            vec![Value::Long(1)],
            vec![Value::Long(1)],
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
            vec![Value::Long(1)],
            vec![Value::Long(1)],
            vec![Value::Long(1)],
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
            Value::Long(1),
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
        vec![Value::Long(1)]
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

/// B5: the remaining §4.2 ALTER kinds also apply on the in-memory
/// backend (REORDER, DROP DEFAULT, SET/DROP GROUPED, SET/DROP SORTED,
/// SET/DROP CLUSTERED, REPAIR, RENAME TABLE). They must not disturb the
/// data or leave the table unqueryable.
#[test]
fn alter_mem_remaining_ops() {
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

/// Task B4: live INSERTs keep flowing during a materialising ALTER
/// (ADD COLUMN with a default rewrites every row). The build runs
/// without `commit_lock`; only the brief publish takes it. Measures
/// the longest gap between consecutive successful INSERTs.
#[test]
fn inserts_keep_flowing_during_alter_rewrite() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let engine = Arc::new(Engine::open(&root).expect("open"));
    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)");
    // Bulk-seed 50k rows in one statement so the materialising build
    // rewrites a real column file (~400 KiB) while the writer below
    // is active.
    let mut values = String::with_capacity(50_000 * 40);
    for i in 0..50_000 {
        if i != 0 {
            values.push_str(", ");
        }
        values.push_str(&format!(
            "('2026-12-11 10:{:02}:{:02}', 'S', {i})",
            i / 60 % 60,
            i % 60
        ));
    }
    ok(&engine, &format!("INSERT INTO t VALUES {values}"));
    let stop = Arc::new(AtomicBool::new(false));
    let writer_engine = Arc::clone(&engine);
    let writer_stop = Arc::clone(&stop);
    let writer = std::thread::spawn(move || {
        let mut last = Instant::now();
        let mut max_gap = Duration::ZERO;
        let mut inserted = 0u64;
        let mut i = 0u64;
        while !writer_stop.load(Ordering::Relaxed) {
            let sql = format!("INSERT INTO t VALUES ('2026-12-12 10:00:00', 'W', {i})");
            match writer_engine.execute(&sql) {
                Ok(_) => {
                    let now = Instant::now();
                    max_gap = max_gap.max(now.duration_since(last));
                    last = now;
                    inserted += 1;
                }
                // A concurrent handle swap invalidates a statement
                // that started on the old handle; retry (40001).
                Err(Error::SchemaChanged(_)) => {}
                Err(e) => panic!("unexpected concurrent INSERT error: {e}"),
            }
            i += 1;
        }
        (inserted, max_gap)
    });

    ok(&engine, "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5");
    stop.store(true, Ordering::Relaxed);
    let (inserted, max_gap) = writer.join().expect("writer thread");

    assert!(inserted > 0, "no INSERT completed during the ALTER rewrite");
    assert_eq!(
        count_rows(&engine, "t"),
        50_000 + inserted as i64,
        "a row was lost during the rewrite"
    );
    eprintln!(
        "ALTER rewrite: {inserted} concurrent INSERTs completed; \
         longest INSERT pause = {:?}",
        max_gap
    );
    // The added column is correct for both the pre-built and the
    // delta-copied rows.
    assert_eq!(
        value_rows(&engine, "SELECT DISTINCT px FROM t"),
        vec![vec![Value::Float(1.5)]],
        "added-column fill wrong for some rows"
    );
}
