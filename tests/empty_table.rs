//! Empty-table durability: an acknowledged `CREATE TABLE` with zero
//! rows must survive reopen (and every metadata path that discovers
//! tables from on-disk partition `.schema` files): standalone
//! restart for every column type incl. CLUSTER BY and fixed-tier
//! DROP, ALTER (add/drop/rename/retype), RENAME,
//! ALTER fault points, standalone ALTER/RENAME journal roll-forward,
//! rows-truncated-to-zero, torn CREATE states, old v1 data dirs,
//! backup/restore, manual replication streaming, WAL replay into a
//! fresh root, snapshot-after-compaction join, and a 1-node Raft
//! snapshot-purge + cold restart.

use std::fs;
use std::path::{Path, PathBuf};

use esuyo_tsdb::{ColumnType, Database, Engine, QueryResult, Value};

fn ok(engine: &Engine, sql: &str) -> QueryResult {
    engine
        .execute(sql)
        .unwrap_or_else(|e| panic!("statement failed: {sql}\nerror: {e}"))
}

fn count(engine: &Engine, table: &str) -> i64 {
    match engine.execute(&format!("SELECT COUNT(*) FROM {table}")) {
        Ok(QueryResult::Rows(rs)) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            other => panic!("unexpected count row for {table}: {other:?}"),
        },
        Err(e) => panic!("count({table}) failed (table missing after restart?): {e}"),
        other => panic!("unexpected result {other:?}"),
    }
}

fn text_rows(engine: &Engine, sql: &str) -> Vec<Vec<Option<String>>> {
    match ok(engine, sql) {
        QueryResult::Rows(rs) => rs.to_text_rows(),
        other => panic!("expected rows for {sql:?}, got {other:?}"),
    }
}

/// Schema (column defs) of a table as discovered from disk.
fn disk_schema(root: &Path, table: &str) -> Vec<esuyo_tsdb::ColumnDef> {
    let db = Database::open(root).expect("open database");
    let t = db.table(table).expect("discovered table");
    t.schema().to_vec()
}

fn wait_data_dir_unlocked(dir: &Path) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    loop {
        match Database::lock_data_dir(dir) {
            Ok(guard) => {
                drop(guard);
                return;
            }
            Err(_) => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "data dir {} stayed locked",
                    dir.display()
                );
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
        }
    }
}

/// Serializes tests that arm the process-global ALTER fault hook or
/// hand-craft standalone journals (recovery runs on Engine::open).
#[allow(dead_code)]
static ALTER_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[allow(dead_code)]
fn alter_test_lock() -> std::sync::MutexGuard<'static, ()> {
    match ALTER_TEST_LOCK.lock() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    }
}

// ---------------------------------------------------------------------
// Standalone CREATE durability
// ---------------------------------------------------------------------

#[test]
fn empty_table_all_types_cluster_survive_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    {
        let engine = Engine::open(&root).expect("open");
        ok(
            &engine,
            "CREATE TABLE t (b BOOLEAN, s SMALLINT, i INTEGER, l LONG, r REAL, \
             f DOUBLE, sym SYMBOL, ts TIMESTAMP, n8 NUMERIC(10,2), n16 NUMERIC(38,4)) \
             CLUSTER BY (sym)",
        );
        assert_eq!(count(&engine, "t"), 0);
    }
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(
        count(&engine, "t"),
        0,
        "empty all-types table lost on restart"
    );
    assert!(text_rows(&engine, "SELECT ts, sym FROM t").is_empty());
    drop(engine);

    // Types and CLUSTER BY as discovered from disk.
    let types: Vec<ColumnType> = disk_schema(&root, "t").iter().map(|c| c.ty).collect();
    assert_eq!(
        types,
        [
            ColumnType::Bool,
            ColumnType::Short,
            ColumnType::Int,
            ColumnType::Long,
            ColumnType::Real,
            ColumnType::Float,
            ColumnType::Symbol,
            ColumnType::Timestamp,
            ColumnType::Numeric,
            ColumnType::Numeric,
        ]
    );
    let precisions: Vec<Option<u32>> = disk_schema(&root, "t")
        .iter()
        .skip(8)
        .map(|c| c.precision().map(u32::from))
        .collect();
    assert_eq!(precisions, [Some(10), Some(38)]);
    let db = Database::open(&root).expect("db");
    assert_eq!(db.table("t").expect("t").cluster_by(), Some("sym"));
    assert!(root.join("t.cluster").exists(), "cluster config persisted");
}

#[test]
fn drop_stays_dropped_and_recreate_gets_fresh_schema() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    {
        let engine = Engine::open(&root).expect("open");
        ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG) CLUSTER BY (sym)",
        );
    }
    {
        let engine = Engine::open(&root).expect("reopen");
        assert_eq!(count(&engine, "t"), 0);
        ok(&engine, "DROP TABLE t");
        assert!(engine.execute("SELECT COUNT(*) FROM t").is_err());
    }
    {
        // Still dropped after restart; same name, different schema,
        // no CLUSTER BY — the stale `.cluster` must not resurrect.
        let engine = Engine::open(&root).expect("reopen2");
        assert!(
            engine.execute("SELECT COUNT(*) FROM t").is_err(),
            "dropped table resurfaced after restart"
        );
        assert!(
            !root.join("t.cluster").exists(),
            ".cluster leaked past DROP"
        );
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, note SYMBOL)");
        assert_eq!(count(&engine, "t"), 0);
    }
    let db = Database::open(&root).expect("db");
    let t = db.table("t").expect("recreated t");
    assert_eq!(t.cluster_by(), None, "stale CLUSTER BY resurrected");
    assert_eq!(t.schema().len(), 2);
    drop(db);
    let engine = Engine::open(&root).expect("reopen3");
    assert_eq!(count(&engine, "t"), 0);
    assert!(engine.execute("SELECT qty FROM t").is_err());
    assert!(text_rows(&engine, "SELECT note FROM t").is_empty());
    // CREATE OR REPLACE on an empty table also lands durably.
    ok(
        &engine,
        "CREATE OR REPLACE TABLE t (ts TIMESTAMP, amt DOUBLE)",
    );
    drop(engine);
    let engine = Engine::open(&root).expect("reopen4");
    assert_eq!(count(&engine, "t"), 0);
    assert!(engine.execute("SELECT note FROM t").is_err());
}

#[test]
fn alter_and_rename_on_empty_table_survive_restart() {
    // The ALTER fault hook is process-global: every ALTER-executing
    // test in this file serializes on the same lock.
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    {
        let engine = Engine::open(&root).expect("open");
        ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)",
        );
        ok(&engine, "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5");
        assert_eq!(count(&engine, "t"), 0);
        assert!(text_rows(&engine, "SELECT px FROM t").is_empty());
    }
    {
        let engine = Engine::open(&root).expect("reopen");
        assert_eq!(count(&engine, "t"), 0);
        assert!(text_rows(&engine, "SELECT px FROM t").is_empty());
        ok(&engine, "ALTER TABLE t DROP COLUMN px");
        ok(&engine, "ALTER TABLE t RENAME COLUMN qty TO amt");
    }
    {
        let engine = Engine::open(&root).expect("reopen2");
        assert_eq!(count(&engine, "t"), 0);
        assert!(engine.execute("SELECT px FROM t").is_err());
        assert!(engine.execute("SELECT qty FROM t").is_err());
        assert!(text_rows(&engine, "SELECT amt FROM t").is_empty());
        // Implicit retype on the empty table.
        ok(
            &engine,
            "ALTER TABLE t ALTER COLUMN amt SET DATA TYPE DOUBLE",
        );
    }
    {
        let engine = Engine::open(&root).expect("reopen3");
        assert_eq!(count(&engine, "t"), 0);
        assert!(text_rows(&engine, "SELECT amt FROM t").is_empty());
        ok(&engine, "ALTER TABLE t RENAME TO t2");
    }
    let engine = Engine::open(&root).expect("reopen4");
    assert_eq!(count(&engine, "t2"), 0);
    assert!(engine.execute("SELECT COUNT(*) FROM t").is_err());
}

#[test]
fn rows_truncated_to_zero_survive_without_epoch_partition() {
    // No SQL DELETE exists yet; simulate rows-all-removed by cutting
    // the data partition's column files to zero and removing the
    // epoch partition, so discovery rests solely on the (empty)
    // data partition's `.schema`.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    {
        let engine = Engine::open(&root).expect("open");
        ok(
            &engine,
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, qty LONG)",
        );
        ok(
            &engine,
            "INSERT INTO t VALUES ('2026-12-11 10:00:00', 'AAPL', 10), \
             ('2026-12-11 10:01:00', 'MSFT', 20)",
        );
        assert_eq!(count(&engine, "t"), 2);
    }
    let part = root.join("2026.12.11").join("t");
    for col in ["ts", "sym", "qty"] {
        let f = fs::OpenOptions::new()
            .write(true)
            .open(part.join(col))
            .expect("col file");
        f.set_len(0).expect("truncate col to zero");
    }
    fs::remove_dir_all(root.join("1970.01.01").join("t")).expect("remove epoch");
    let engine = Engine::open(&root).expect("reopen");
    assert_eq!(count(&engine, "t"), 0, "all-rows-removed table lost");
    ok(
        &engine,
        "INSERT INTO t VALUES ('2026-12-11 11:00:00', 'NVDA', 30)",
    );
    assert_eq!(count(&engine, "t"), 1);
}

#[test]
fn torn_create_states_open_safely_and_heal_on_create() {
    // (a) empty `.schema` only.
    // (b) `.schema.tmp` only (kill between create and rename).
    // (c) valid `.schema` with all column files deleted.
    for case in ["empty-schema", "tmp-only", "schema-no-columns"] {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let part = root.join("1970.01.01").join("t");
        fs::create_dir_all(&part).expect("mkdir");
        match case {
            "empty-schema" => {
                fs::write(part.join(".schema"), b"").expect("write");
            }
            "tmp-only" => {
                fs::write(part.join(".schema.tmp"), b"ts:timestamp\n").expect("write");
            }
            _ => {
                // Build a real empty table, then delete its columns.
                {
                    let engine = Engine::open(&root).expect("open seed");
                    ok(&engine, "CREATE TABLE t (ts TIMESTAMP, qty LONG)");
                }
                for col in ["ts", "qty"] {
                    fs::remove_file(part.join(col)).expect("rm col");
                }
            }
        }
        let engine = Engine::open(&root).unwrap_or_else(|e| panic!("{case}: open failed: {e}"));
        if case == "schema-no-columns" {
            assert_eq!(
                count(&engine, "t"),
                0,
                "{case}: schema-only table must open empty"
            );
        } else {
            assert!(
                engine.execute("SELECT COUNT(*) FROM t").is_err(),
                "{case}: torn create must not discover a table"
            );
            // A fresh CREATE heals the torn directory.
            ok(&engine, "CREATE TABLE t (ts TIMESTAMP, qty LONG)");
            assert_eq!(count(&engine, "t"), 0, "{case}: healed create");
        }
        drop(engine);
        let engine = Engine::open(&root).expect("reopen");
        assert_eq!(count(&engine, "t"), 0, "{case}: after restart");
    }
}

#[test]
fn old_v1_directory_without_epoch_opens_unchanged() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    let part = root.join("2026.01.15").join("old1");
    fs::create_dir_all(&part).expect("mkdir");
    fs::write(part.join(".schema"), "ts:timestamp\nqty:long\n").expect("v1 schema");
    let mut ts_bytes = Vec::new();
    let mut qty_bytes = Vec::new();
    for (ts, qty) in [
        (1_700_000_000_000_000_000i64, 11i64),
        (1_700_000_060_000_000_000i64, 22),
    ] {
        ts_bytes.extend_from_slice(&ts.to_le_bytes());
        qty_bytes.extend_from_slice(&qty.to_le_bytes());
    }
    fs::write(part.join("ts"), &ts_bytes).expect("ts col");
    fs::write(part.join("qty"), &qty_bytes).expect("qty col");
    {
        let engine = Engine::open(&root).expect("open v1");
        assert_eq!(count(&engine, "old1"), 2);
        let rows = text_rows(&engine, "SELECT qty FROM old1 ORDER BY ts");
        assert_eq!(
            rows,
            vec![vec![Some("11".to_string())], vec![Some("22".to_string())]]
        );
    }
    let engine = Engine::open(&root).expect("reopen v1");
    assert_eq!(count(&engine, "old1"), 2);
    assert!(
        !root.join("1970.01.01").exists(),
        "read-only reopen must not invent an epoch partition"
    );
}

// ---------------------------------------------------------------------
// ALTER fault points + standalone journals (crash paths)
// ---------------------------------------------------------------------

#[cfg(feature = "fault-inject")]
#[test]
fn alter_publish_faults_leave_empty_table_intact() {
    use esuyo_tsdb::{
        ALTER_FAULT_AFTER_FLIP, ALTER_FAULT_AFTER_MARKER, ALTER_FAULT_MID_BUILD,
        ALTER_FAULT_MID_SCHEMA, ALTER_FAULT_PRE_FLIP,
    };
    let _g = alter_test_lock();
    for point in [
        ALTER_FAULT_MID_BUILD,
        ALTER_FAULT_AFTER_MARKER,
        ALTER_FAULT_PRE_FLIP,
        ALTER_FAULT_AFTER_FLIP,
        ALTER_FAULT_MID_SCHEMA,
    ] {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        {
            let engine = Engine::open(&root).expect("open");
            ok(&engine, "CREATE TABLE t (ts TIMESTAMP, qty LONG)");
            esuyo_tsdb::set_alter_fault(point);
            let res = engine.execute("ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5");
            esuyo_tsdb::set_alter_fault(0);
            assert!(
                res.is_err(),
                "fault point {point}: ALTER unexpectedly succeeded"
            );
            // Old shape still writable after the failed ALTER.
            ok(&engine, "INSERT INTO t VALUES ('2026-12-11 10:00:00', 7)");
            assert_eq!(count(&engine, "t"), 1);
        }
        let engine = Engine::open(&root).expect("reopen");
        assert_eq!(count(&engine, "t"), 1, "fault point {point}");
        assert!(
            engine.execute("SELECT px FROM t").is_err(),
            "fault point {point}: failed ALTER took effect at restart"
        );
    }
}

#[cfg(feature = "server")]
fn write_journal(root: &Path, prefix: &str, txid: u64, kind: &esuyo_tsdb::RecordKind) {
    use esuyo_tsdb::repl::log::crc32c;
    use esuyo_tsdb::repl::record::{encode_payload, kind_byte_of};
    let tx_dir = root.join(".tx");
    fs::create_dir_all(&tx_dir).expect("tx dir");
    let mut payload = vec![kind_byte_of(kind)];
    payload.extend_from_slice(&encode_payload(kind).expect("encode journal"));
    let mut frame = Vec::with_capacity(8 + payload.len());
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(&crc32c(&payload).to_le_bytes());
    frame.extend_from_slice(&payload);
    fs::write(tx_dir.join(format!("{prefix}-{txid}")), frame).expect("write journal");
}

#[cfg(feature = "server")]
#[test]
fn standalone_alter_journal_rollforward_on_empty_table() {
    use esuyo_tsdb::repl::record::{AlterOp, RecordKind};
    use esuyo_tsdb::ColumnDef;
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    {
        let engine = Engine::open(&root).expect("open");
        ok(&engine, "CREATE TABLE t (ts TIMESTAMP, qty LONG)");
    }
    // Hand-craft the durable standalone journal exactly as a crash
    // after `write_alter_journal` but before publish would leave it.
    let final_schema = vec![
        ColumnDef {
            name: "ts".into(),
            ty: ColumnType::Timestamp,
            id: 1,
            default: None,
            typmod: -1,
        },
        ColumnDef {
            name: "qty".into(),
            ty: ColumnType::Long,
            id: 2,
            default: None,
            typmod: -1,
        },
        ColumnDef {
            name: "px".into(),
            ty: ColumnType::Float,
            id: 3,
            default: None,
            typmod: -1,
        },
    ];
    write_journal(
        &root,
        "alter",
        777_001,
        &RecordKind::AlterTable {
            txid: 777_001,
            table: "t".into(),
            expected_version: 1,
            final_schema,
            final_cluster_by: None,
            ops: vec![AlterOp::AddColumn { id: 3 }],
        },
    );
    let engine = Engine::open(&root).expect("reopen (journal recovery)");
    assert_eq!(count(&engine, "t"), 0);
    assert!(
        text_rows(&engine, "SELECT px FROM t").is_empty(),
        "journal ALTER must roll forward on open"
    );
    assert!(
        !root.join(".tx").join("alter-777001").exists(),
        "processed journal must be deleted"
    );
}

#[cfg(feature = "server")]
#[test]
fn standalone_rename_journal_rollforward_on_empty_table() {
    use esuyo_tsdb::repl::record::RecordKind;
    let _g = alter_test_lock();
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("db");
    {
        let engine = Engine::open(&root).expect("open");
        ok(
            &engine,
            "CREATE TABLE oldt (ts TIMESTAMP, sym SYMBOL) CLUSTER BY (sym)",
        );
    }
    write_journal(
        &root,
        "rename",
        777_002,
        &RecordKind::RenameTable {
            txid: 777_002,
            table_id: 0,
            old_name: "oldt".into(),
            new_name: "newt".into(),
        },
    );
    let engine = Engine::open(&root).expect("reopen (journal recovery)");
    assert_eq!(count(&engine, "newt"), 0);
    assert!(engine.execute("SELECT COUNT(*) FROM oldt").is_err());
    let db = Database::open(&root).expect("db");
    assert_eq!(
        db.table("newt").expect("newt").cluster_by(),
        Some("sym"),
        "CLUSTER BY must follow the rename"
    );
}

// ---------------------------------------------------------------------
// Backup / restore
// ---------------------------------------------------------------------

#[cfg(feature = "server")]
#[test]
fn backup_restore_preserves_empty_tables() {
    use esuyo_tsdb::ops::{backup_data_dir, restore_backup};
    let tmp = tempfile::tempdir().expect("tempdir");
    let data = tmp.path().join("data");
    {
        let engine = Engine::open(&data).expect("open");
        ok(
            &engine,
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)",
        );
        ok(&engine, "CREATE TABLE amounts (amt REAL)");
    }
    wait_data_dir_unlocked(&data);
    let backup = tmp.path().join("backup");
    backup_data_dir(&data, &backup).expect("backup");
    let restored = tmp.path().join("restored");
    restore_backup(&backup, &restored).expect("restore");
    let engine = Engine::open(&restored).expect("open restored");
    assert_eq!(count(&engine, "trades"), 0);
    assert_eq!(count(&engine, "amounts"), 0);
    drop(engine);
    let db = Database::open(&restored).expect("db");
    assert_eq!(
        db.table("trades").expect("trades").cluster_by(),
        Some("sym")
    );
    let amounts = db.table("amounts").expect("amounts");
    assert_eq!(amounts.schema()[0].ty, ColumnType::Real);
}

// ---------------------------------------------------------------------
// Replication: manual pair, WAL replay into a fresh root, snapshot
// ---------------------------------------------------------------------

#[cfg(feature = "server")]
use esuyo_tsdb::repl::state::Role;
#[cfg(feature = "server")]
use esuyo_tsdb::{AckMode, EngineOptions, ReplConfig, ReplState};
#[cfg(feature = "server")]
use std::sync::Arc;
#[cfg(feature = "server")]
use std::time::Duration;

#[cfg(feature = "server")]
fn repl_engine(
    root: &Path,
    role: Role,
    node: &str,
    segment_bytes: u64,
) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        wal_segment_bytes: segment_bytes,
        ack_mode: AckMode::Local,
        ack_timeout_ms: 400,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("state");
    let _ = state.set_role(role);
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine = Engine::open_with_options(root, opts).expect("engine");
    (Arc::new(engine), state)
}

#[cfg(feature = "server")]
fn copy_tree(src: &Path, dst: &Path) {
    fs::create_dir_all(dst).expect("mkdir dst");
    for entry in fs::read_dir(src).expect("read src") {
        let entry = entry.expect("entry");
        let (from, to) = (entry.path(), dst.join(entry.file_name()));
        if from.is_dir() {
            copy_tree(&from, &to);
        } else {
            fs::copy(&from, &to).expect("copy file");
        }
    }
}

#[cfg(feature = "server")]
fn set_persisted_applied_seq(root: &Path, applied: u64) {
    let path = root.join(".repl_state");
    let text = fs::read_to_string(&path).expect(".repl_state");
    let mut out = String::new();
    for line in text.lines() {
        // Strip the stale CRC trailer; a fresh one is recomputed
        // over the rewritten body below (loader requires it).
        if line.starts_with("crc=") {
            continue;
        }
        if let Some(rest) = line.strip_prefix("applied_seq=") {
            let _ = rest;
            out.push_str(&format!("applied_seq={applied}"));
        } else {
            out.push_str(line);
        }
        out.push('\n');
    }
    out.push_str(&format!(
        "crc={:08x}\n",
        esuyo_tsdb::repl::log::crc32c(out.as_bytes())
    ));
    fs::write(&path, out).expect("rewrite .repl_state");
}

#[cfg(feature = "server")]
#[test]
fn wal_replay_into_fresh_root_recreates_empty_table() {
    let adir = tempfile::tempdir().expect("adir");
    let aroot = adir.path().join("a");
    {
        let (engine, state) = repl_engine(&aroot, Role::Leader, "leader", 1 << 20);
        ok(
            &engine,
            "CREATE TABLE empty_t (ts TIMESTAMP, sym SYMBOL, amt REAL) CLUSTER BY (sym)",
        );
        ok(&engine, "CREATE TABLE seed (ts TIMESTAMP, qty LONG)");
        ok(
            &engine,
            "INSERT INTO seed VALUES ('2026-12-11 10:00:00', 1), ('2026-12-11 10:01:00', 2)",
        );
        assert!(state.applied_seq() >= 2);
    }
    // Fresh root B: only the WAL (and a lagging applied watermark,
    // as a crash leaves it) carry over — no data partitions at all.
    let bdir = tempfile::tempdir().expect("bdir");
    let broot = bdir.path().join("b");
    let wal_src = aroot.join("wal");
    assert!(wal_src.is_dir(), "leader WAL must exist");
    copy_tree(&wal_src, &broot.join("wal"));
    fs::copy(aroot.join(".repl_state"), broot.join(".repl_state")).expect("copy state");
    set_persisted_applied_seq(&broot, 0);
    {
        let (engine_b, _state_b) = repl_engine(&broot, Role::Leader, "leader", 1 << 20);
        assert_eq!(
            count(&engine_b, "empty_t"),
            0,
            "WAL replay must recreate the empty table in the fresh root"
        );
        assert_eq!(count(&engine_b, "seed"), 2);
    }
    wait_data_dir_unlocked(&broot);
    // Disk-only survival: plain reopen sees the replayed epoch partition.
    let engine = Engine::open(&broot).expect("plain reopen B");
    assert_eq!(count(&engine, "empty_t"), 0);
    assert_eq!(count(&engine, "seed"), 2);
}

#[cfg(feature = "server")]
#[tokio::test(flavor = "multi_thread")]
async fn manual_streaming_pair_replicates_empty_table() {
    use esuyo_tsdb::repl::net::{start_node, NodeConfig};
    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let secret = b"empty-table-secret".to_vec();
    let (leader, leader_state) = repl_engine(ldir.path(), Role::Leader, "leader", 1 << 20);
    let (replica, replica_state) = repl_engine(rdir.path(), Role::Replica, "replica", 1 << 20);
    let leader_node = start_node(
        Arc::clone(&leader),
        Arc::clone(&leader_state),
        NodeConfig {
            allow_insecure_loopback: false,
            secret: Some(secret.clone()),
            listen_addr: Some("127.0.0.1:0".into()),
            follow_addr: None,
        },
    )
    .await
    .expect("leader node");
    let laddr = leader_node.repl_addr().expect("addr").to_string();
    let replica_node = start_node(
        Arc::clone(&replica),
        Arc::clone(&replica_state),
        NodeConfig {
            allow_insecure_loopback: false,
            secret: Some(secret.clone()),
            listen_addr: Some("127.0.0.1:0".into()),
            follow_addr: Some(laddr),
        },
    )
    .await
    .expect("replica node");

    ok(
        &leader,
        "CREATE TABLE empty_t (ts TIMESTAMP, sym SYMBOL, qty LONG) CLUSTER BY (sym)",
    );
    let seq = leader_state.applied_seq();
    assert!(
        replica_state.wait_for_seq(seq, Duration::from_secs(20)),
        "replica did not apply CREATE: {:?}",
        replica_state.status_rows()
    );
    assert_eq!(count(&replica, "empty_t"), 0);

    replica_node.shutdown();
    leader_node.shutdown();
    // No fixed sleep (#244b): dropping our handles and then polling
    // `wait_data_dir_unlocked` below waits on the actual state —
    // the data-dir writer lock, released when the last node/engine
    // handle (including node threads) is gone.
    drop(replica);
    drop(replica_state);
    drop(leader);
    drop(leader_state);
    wait_data_dir_unlocked(rdir.path());
    let engine = Engine::open(rdir.path()).expect("plain reopen replica");
    assert_eq!(
        count(&engine, "empty_t"),
        0,
        "replica epoch partition must be on disk"
    );
}

#[cfg(feature = "server")]
#[tokio::test(flavor = "multi_thread")]
async fn snapshot_after_wal_compaction_join_preserves_empty_table() {
    use esuyo_tsdb::repl::net::{start_node, NodeConfig};
    let ldir = tempfile::tempdir().expect("ldir");
    let secret = b"empty-snap-secret".to_vec();
    let (leader, leader_state) = repl_engine(ldir.path(), Role::Leader, "leader", 700);
    ok(
        &leader,
        "CREATE TABLE empty_t (ts TIMESTAMP, sym SYMBOL) CLUSTER BY (sym)",
    );
    ok(
        &leader,
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    );
    for i in 0..25 {
        ok(
            &leader,
            &format!(
                "INSERT INTO trades VALUES ('2026-12-11 10:{:02}:{:02}', 'S{}', {})",
                i % 60,
                (i * 7) % 60,
                i % 5,
                100.0 + i as f64
            ),
        );
    }
    let wal = leader_state.wal().expect("wal");
    wal.compact_before(leader_state.applied_seq())
        .expect("compact");
    assert!(
        wal.first_seq() > 1,
        "WAL should be compacted, first={}",
        wal.first_seq()
    );
    drop(wal);

    let rdir = tempfile::tempdir().expect("rdir");
    let (replica, replica_state) = repl_engine(rdir.path(), Role::Replica, "replica", 700);
    let leader_node = start_node(
        Arc::clone(&leader),
        Arc::clone(&leader_state),
        NodeConfig {
            allow_insecure_loopback: false,
            secret: Some(secret.clone()),
            listen_addr: Some("127.0.0.1:0".into()),
            follow_addr: None,
        },
    )
    .await
    .expect("leader node");
    let laddr = leader_node.repl_addr().expect("addr").to_string();
    let replica_node = start_node(
        Arc::clone(&replica),
        Arc::clone(&replica_state),
        NodeConfig {
            allow_insecure_loopback: false,
            secret: Some(secret.clone()),
            listen_addr: Some("127.0.0.1:0".into()),
            follow_addr: Some(laddr),
        },
    )
    .await
    .expect("replica node");
    let seq = leader_state.applied_seq();
    assert!(
        replica_state.wait_for_seq(seq, Duration::from_secs(20)),
        "snapshot catch-up failed: {:?}",
        replica_state.status_rows()
    );
    assert_eq!(count(&replica, "trades"), 25);
    assert_eq!(
        count(&replica, "empty_t"),
        0,
        "empty table must arrive via the snapshot"
    );

    replica_node.shutdown();
    leader_node.shutdown();
    // No fixed sleep (#244b): dropping our handles and then polling
    // `wait_data_dir_unlocked` below waits on the actual state —
    // the data-dir writer lock, released when the last node/engine
    // handle (including node threads) is gone.
    drop(replica);
    drop(replica_state);
    drop(leader);
    drop(leader_state);
    wait_data_dir_unlocked(rdir.path());
    let engine = Engine::open(rdir.path()).expect("plain reopen replica");
    assert_eq!(count(&engine, "empty_t"), 0);
    assert_eq!(count(&engine, "trades"), 25);
}

// ---------------------------------------------------------------------
// Raft: 1-node snapshot purge + cold restart
// ---------------------------------------------------------------------

#[cfg(feature = "server")]
fn raft_free_addr() -> String {
    static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
    let base = 14_000 + (std::process::id() % 200) * 100;
    for _ in 0..2_000 {
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let port = (base + n % 2_000) as u16;
        if std::net::TcpListener::bind(("127.0.0.1", port)).is_ok() {
            return format!("127.0.0.1:{port}");
        }
    }
    panic!("no free test port from {base}");
}

#[cfg(feature = "server")]
fn raft_meta_path(root: &Path) -> PathBuf {
    let parent = root.parent().expect("root parent");
    let name = root.file_name().expect("root name").to_string_lossy();
    parent.join(format!("{name}.raft_meta.json"))
}

#[cfg(feature = "server")]
fn raft_meta_index(text: &str, key: &str) -> Option<u64> {
    let at = text.find(key)?;
    let rest = &text[at + key.len()..];
    let idx_at = rest.find("\"index\":")?;
    let num: String = rest[idx_at + 8..]
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    num.parse().ok()
}

#[cfg(feature = "server")]
#[tokio::test(flavor = "multi_thread")]
async fn raft_snapshot_purge_and_cold_restart_preserve_empty_table() {
    use esuyo_tsdb::repl::net::{start_node, NodeConfig, NodeHandle};
    use esuyo_tsdb::repl::raft::{start_raft_node, FaultControl, RaftConfig, RaftRuntime};
    use esuyo_tsdb::{ReplMode, WalSync};
    use std::collections::BTreeMap;

    const SECRET: &[u8] = b"empty-raft-secret";
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    fs::create_dir_all(&root).expect("root");
    let raft_addr = raft_free_addr();
    let peers = vec![(1u64, raft_addr.clone())];

    fn make_raft_engine(root: &Path) -> (Arc<Engine>, Arc<ReplState>) {
        let rcfg = ReplConfig {
            mode: ReplMode::Raft,
            node_id: "1".to_string(),
            initial_role: Some(Role::Replica),
            wal_sync: WalSync::Batch,
            wal_segment_bytes: 1 << 20,
            ..Default::default()
        };
        let state = ReplState::new(root.to_path_buf(), rcfg).expect("raft state");
        let opts = EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        };
        let engine =
            Engine::open_with_options(root.to_str().expect("root utf8"), opts).expect("engine");
        (Arc::new(engine), state)
    }

    async fn start_raft(
        engine: &Arc<Engine>,
        state: &Arc<ReplState>,
        addr: &str,
        peers: &[(u64, String)],
    ) -> (NodeHandle, Arc<RaftRuntime>) {
        let mut handle = None;
        let mut last_err = String::new();
        for _ in 0..150 {
            match start_node(
                Arc::clone(engine),
                Arc::clone(state),
                NodeConfig {
                    allow_insecure_loopback: false,
                    secret: Some(SECRET.to_vec()),
                    listen_addr: Some(addr.to_string()),
                    follow_addr: None,
                },
            )
            .await
            {
                Ok(h) => {
                    handle = Some(h);
                    break;
                }
                Err(e) => {
                    last_err = e.to_string();
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
            }
        }
        let handle = handle.unwrap_or_else(|| panic!("repl listener {addr}: {last_err}"));
        let runtime = start_raft_node(
            Arc::clone(engine),
            Arc::clone(state),
            RaftConfig {
                raft_id: 1,
                peers: peers.to_vec(),
                dial_overrides: BTreeMap::new(),
                election_timeout_min_ms: 300,
                election_timeout_max_ms: 600,
                heartbeat_ms: 60,
                read_mode: Default::default(),
                write_timeout_ms: 10_000,
                secret: Some(SECRET.to_vec()),
                faults: Arc::new(FaultControl::new()),
            },
        )
        .await
        .expect("start raft node");
        (handle, runtime)
    }

    fn is_leader(runtime: &RaftRuntime) -> bool {
        let rx = runtime.raft_handle().metrics();
        let m = rx.borrow();
        format!("{:?}", m.state) == "Leader" && m.current_leader == Some(1)
    }

    async fn wait_leader(runtime: &RaftRuntime) {
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            if is_leader(runtime) {
                return;
            }
            assert!(std::time::Instant::now() < deadline, "no Raft leader");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    // First boot: create the empty table + enough log entries that a
    // snapshot purge advances well past the CREATE record.
    let (mut engine, mut state) = make_raft_engine(&root);
    let (mut node_handle, mut runtime) = start_raft(&engine, &state, &raft_addr, &peers).await;
    wait_leader(&runtime).await;
    ok(
        &engine,
        "CREATE TABLE empty_t (ts TIMESTAMP, sym SYMBOL, amt REAL) CLUSTER BY (sym)",
    );
    ok(&engine, "CREATE TABLE seed (ts TIMESTAMP, qty LONG)");
    for n in 0..60i64 {
        let sql = format!("INSERT INTO seed VALUES ('2026-12-11 10:00:00', {n})");
        let deadline = std::time::Instant::now() + Duration::from_secs(30);
        loop {
            match engine.execute(&sql) {
                Ok(_) => break,
                Err(esuyo_tsdb::Error::NotLeader(_)) => {}
                Err(e) => panic!("seed insert {n}: {e:?}"),
            }
            assert!(
                std::time::Instant::now() < deadline,
                "seed insert {n} never acked"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    assert_eq!(count(&engine, "empty_t"), 0);
    runtime.trigger_snapshot().await.expect("trigger snapshot");
    let meta = raft_meta_path(&root);
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        if let Ok(text) = fs::read_to_string(&meta) {
            if raft_meta_index(&text, "\"purged\":").is_some_and(|i| i >= 40) {
                break;
            }
        }
        assert!(
            std::time::Instant::now() < deadline,
            "purged never reached 40"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Cold restart: shut the runtime/listener down, drop engine+state,
    // reopen from the same on-disk files.
    runtime.shutdown().await;
    node_handle.shutdown();
    drop(runtime);
    // #617: release the writer claim before drop/reopen (detached
    // net tasks may still hold Arc<Engine> clones).
    engine.abandon_replication();
    drop(engine);
    drop(state);
    // Poll for the actual state (#244b) instead of a fixed 400ms
    // sleep: the data-dir writer lock must be free before reopen.
    // (Listener rebind below is already retried by `start_raft`.)
    wait_data_dir_unlocked(&root);

    let (engine2, state2) = make_raft_engine(&root);
    engine = engine2;
    state = state2;
    let (handle2, runtime2) = start_raft(&engine, &state, &raft_addr, &peers).await;
    node_handle = handle2;
    runtime = runtime2;
    wait_leader(&runtime).await;
    assert_eq!(
        count(&engine, "empty_t"),
        0,
        "empty table lost across Raft snapshot-purge cold restart"
    );
    assert_eq!(count(&engine, "seed"), 60);
    runtime.shutdown().await;
    node_handle.shutdown();
}
