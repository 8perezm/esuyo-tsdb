//! A standalone server replays its write-ahead log on every start. After
//! any sequence of statements, a restart must open the data directory
//! and answer exactly as before. These tests build the engine the way
//! `esuyo-server` does (a replication leader with a WAL); a plain
//! `Engine::open` has no log and cannot see replay problems.

#![cfg(feature = "server")]

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig};
use esuyo_tsdb::repl::net::{start_node, NodeConfig};
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::AckMode;
use esuyo_tsdb::{Database, Engine, EngineOptions, QueryResult, ReplConfig, ReplState, Value};
use futures::SinkExt;

enum Step {
    Sql(&'static str),
    /// Table and tab-separated rows, loaded with COPY over the wire.
    Copy(&'static str, &'static str),
    Restart,
}
use Step::{Copy, Restart, Sql};

fn open(root: &Path) -> (Arc<Engine>, Arc<ReplState>) {
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        match Database::lock_data_dir(root) {
            Ok(guard) => {
                drop(guard);
                break;
            }
            Err(e) => assert!(Instant::now() < deadline, "data dir stayed locked: {e}"),
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    let rcfg = ReplConfig {
        node_id: "leader".to_string(),
        initial_role: Some(Role::Leader),
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).map_err(|e| e.to_string());
    let state = state.expect("repl state");
    let _ = state.set_role(Role::Leader);
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine = match Engine::open_with_options(root, opts) {
        Ok(engine) => engine,
        Err(e) => panic!("restart failed to open the data directory: {e}"),
    };
    (Arc::new(engine), state)
}

async fn copy(engine: &Arc<Engine>, state: &Arc<ReplState>, table: &str, data: &'static str) {
    let server = pg_start(
        Arc::clone(engine),
        PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            user: "esuyo".to_string(),
            password: None,
            auth: AuthMode::Trust,
            max_connections: 5,
            idle_timeout_secs: 0,
            statement_timeout_ms: 0,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication: Some(Arc::clone(state)),
            copy_chunk_rows: 2,
            result_memory_limit_bytes: 0,
            ..Default::default()
        },
    )
    .await
    .expect("pg start");
    let port = server.local_addr().port();
    let (client, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=esuyo dbname=esuyo"),
        tokio_postgres::NoTls,
    )
    .await
    .expect("connect");
    let connection = tokio::spawn(connection);
    let sink = client
        .copy_in::<_, bytes::Bytes>(&format!("COPY {table} FROM STDIN"))
        .await
        .expect("copy");
    tokio::pin!(sink);
    sink.send(bytes::Bytes::from_static(data.as_bytes()))
        .await
        .expect("send");
    sink.finish().await.expect("finish");
    drop(client);
    let _ = connection.await;
    server.shutdown().await;
}

/// Every table's rows, in a stable order.
fn contents(engine: &Engine, tables: &[&str]) -> Vec<String> {
    tables
        .iter()
        .map(|t| match engine.execute(&format!("SELECT * FROM {t}")) {
            Ok(QueryResult::Rows(rs)) => {
                let mut rows: Vec<String> = rs.rows().iter().map(|r| format!("{r:?}")).collect();
                rows.sort();
                format!("{t}: {}", rows.join(" "))
            }
            Ok(other) => format!("{t}: {other:?}"),
            Err(e) => format!("{t}: error {e}"),
        })
        .collect()
}

async fn run(steps: &[Step], tables: &[&str]) {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut engine, mut state) = open(dir.path());
    let mut all: Vec<&Step> = steps.iter().collect();
    // Always finish with two restarts: the first replay must not leave
    // something the second one trips over.
    all.push(&Restart);
    all.push(&Restart);
    for (n, step) in all.into_iter().enumerate() {
        match step {
            Sql(sql) => {
                engine
                    .execute(sql)
                    .unwrap_or_else(|e| panic!("step {n} {sql}: {e}"));
            }
            Copy(table, data) => copy(&engine, &state, table, data).await,
            Restart => {
                let before = contents(&engine, tables);
                // #617: pg session tasks are detached by shutdown();
                // hand the writer claim over before reopening.
                engine.abandon_replication();
                drop(state);
                drop(engine);
                (engine, state) = open(dir.path());
                assert_eq!(
                    contents(&engine, tables),
                    before,
                    "after restart at step {n}"
                );
            }
        }
    }
}

const CREATE: &str = "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)";
const INSERT_A: &str = "INSERT INTO t VALUES ('2026-12-11 09:30:00', 'AAPL', 100.0)";
const INSERT_B: &str = "INSERT INTO t VALUES ('2026-12-11 10:30:00', 'MSFT', 200.0)";
const INSERT_C: &str = "INSERT INTO t VALUES ('2026-12-12 09:30:00', 'IBM', 300.0)";
const ROWS_A: &str = "2026-12-11 11:00:00\tTSLA\t1\n2026-12-11 11:00:01\tAAPL\t2\n\
                      2026-12-11 11:00:02\tMSFT\t3\n";
const ROWS_B: &str = "2026-12-11 12:00:00\tTSLA\t4\n2026-12-12 12:00:00\tIBM\t5\n";

macro_rules! scenario {
    ($name:ident, $tables:expr, $steps:expr) => {
        #[tokio::test(flavor = "multi_thread")]
        async fn $name() {
            run(&$steps, &$tables).await;
        }
    };
}

scenario!(
    appends_only,
    ["t"],
    [
        Sql(CREATE),
        Sql(INSERT_A),
        Restart,
        Sql(INSERT_B),
        Sql(INSERT_C)
    ]
);
scenario!(
    drop_table,
    ["t"],
    [Sql(CREATE), Sql(INSERT_A), Sql("DROP TABLE t")]
);
scenario!(
    drop_then_recreate,
    ["t"],
    [
        Sql(CREATE),
        Sql(INSERT_A),
        Sql("DROP TABLE t"),
        Sql(CREATE),
        Sql(INSERT_B)
    ]
);
scenario!(
    drop_then_recreate_differently,
    ["t"],
    [
        Sql(CREATE),
        Sql(INSERT_A),
        Sql("DROP TABLE t"),
        Sql("CREATE TABLE t (ts TIMESTAMP, qty LONG)"),
        Sql("INSERT INTO t VALUES ('2026-12-11 09:30:00', 7)"),
    ]
);
scenario!(
    create_or_replace,
    ["t"],
    [
        Sql(CREATE),
        Sql(INSERT_A),
        Sql("CREATE OR REPLACE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE)"),
        Sql(INSERT_B),
    ]
);
scenario!(
    copy_then_insert,
    ["t"],
    [Sql(CREATE), Copy("t", ROWS_A), Sql(INSERT_B)]
);
scenario!(
    insert_then_copy_twice,
    ["t"],
    [
        Sql(CREATE),
        Sql(INSERT_A),
        Copy("t", ROWS_A),
        Copy("t", ROWS_B)
    ]
);
scenario!(
    copy_restart_copy,
    ["t"],
    [
        Sql(CREATE),
        Copy("t", ROWS_A),
        Restart,
        Copy("t", ROWS_B),
        Sql(INSERT_A)
    ]
);
scenario!(
    copy_then_drop_then_recreate,
    ["t"],
    [
        Sql(CREATE),
        Copy("t", ROWS_A),
        Sql("DROP TABLE t"),
        Sql(CREATE),
        Copy("t", ROWS_B),
    ]
);
scenario!(
    rename_table,
    ["t", "u"],
    [
        Sql(CREATE),
        Sql(INSERT_A),
        Sql("ALTER TABLE t RENAME TO u"),
        Sql("INSERT INTO u VALUES ('2026-12-11 10:30:00', 'MSFT', 200.0)"),
    ]
);
scenario!(
    rename_then_reuse_the_name,
    ["t", "u"],
    [
        Sql(CREATE),
        Sql(INSERT_A),
        Sql("ALTER TABLE t RENAME TO u"),
        Sql(CREATE),
        Sql(INSERT_B),
    ]
);
scenario!(
    add_column,
    ["t"],
    [
        Sql(CREATE),
        Sql(INSERT_A),
        Sql("ALTER TABLE t ADD COLUMN qty LONG"),
        Sql("INSERT INTO t VALUES ('2026-12-11 10:30:00', 'MSFT', 200.0, 5)"),
    ]
);
scenario!(
    drop_column,
    ["t"],
    [
        Sql(CREATE),
        Sql(INSERT_A),
        Sql("ALTER TABLE t DROP COLUMN px"),
        Sql("INSERT INTO t VALUES ('2026-12-11 10:30:00', 'MSFT')"),
    ]
);
scenario!(
    rename_column_and_retype,
    ["t"],
    [
        Sql(CREATE),
        Sql(INSERT_A),
        Sql("ALTER TABLE t RENAME COLUMN px TO price"),
        Sql("ALTER TABLE t ALTER COLUMN price TYPE REAL"),
        Sql("INSERT INTO t VALUES ('2026-12-11 10:30:00', 'MSFT', 200.0)"),
    ]
);
scenario!(
    copy_then_seal,
    ["t"],
    [
        Sql("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)"),
        Sql(INSERT_A),
        Copy("t", ROWS_A),
        Sql("SEAL TABLE t FOR DATE '2026-12-11'"),
        Sql(INSERT_C),
    ]
);
scenario!(
    copy_then_add_column,
    ["t"],
    [
        Sql(CREATE),
        Copy("t", ROWS_A),
        Sql("ALTER TABLE t ADD COLUMN qty LONG"),
        Sql("INSERT INTO t VALUES ('2026-12-11 13:00:00', 'MSFT', 200.0, 5)"),
    ]
);
scenario!(
    copy_then_retype,
    ["t"],
    [
        Sql(CREATE),
        Copy("t", ROWS_A),
        Sql("ALTER TABLE t ALTER COLUMN px TYPE REAL"),
        Sql(INSERT_B),
    ]
);
scenario!(
    copy_then_rename_then_reuse,
    ["t", "u"],
    [
        Sql(CREATE),
        Copy("t", ROWS_A),
        Sql("ALTER TABLE t RENAME TO u"),
        Sql(CREATE),
        Copy("t", ROWS_B),
    ]
);
scenario!(
    seal_then_insert,
    ["t"],
    [
        Sql("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)"),
        Sql(INSERT_B),
        Sql(INSERT_A),
        Sql("SEAL TABLE t FOR DATE '2026-12-11'"),
        Sql(INSERT_A),
        Restart,
        Sql(INSERT_C),
    ]
);
scenario!(
    later_date_seals_earlier_one,
    ["t"],
    [
        Sql("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)"),
        Sql(INSERT_B),
        Sql(INSERT_A),
        Sql(INSERT_C),
    ]
);

const CREATE_CLUSTERED: &str =
    "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE) CLUSTER BY (sym)";
const SEAL: &str = "SEAL TABLE t FOR DATE '2026-12-11'";

scenario!(
    copy_into_empty_partition_then_seal,
    ["t"],
    [
        Sql(CREATE_CLUSTERED),
        Copy("t", ROWS_A),
        Sql(SEAL),
        Sql(INSERT_C)
    ]
);
scenario!(
    copy_seal_copy,
    ["t"],
    [
        Sql(CREATE_CLUSTERED),
        Copy("t", ROWS_A),
        Sql(SEAL),
        Copy("t", ROWS_B),
        Sql(INSERT_A),
    ]
);
scenario!(
    column_replaced_by_one_of_another_type,
    ["t"],
    [
        Sql(CREATE),
        Sql(INSERT_A),
        Copy("t", ROWS_A),
        Sql("ALTER TABLE t DROP COLUMN px"),
        Sql("ALTER TABLE t ADD COLUMN px LONG"),
        Sql("INSERT INTO t VALUES ('2026-12-11 13:00:00', 'MSFT', 7)"),
    ]
);
scenario!(
    sealed_then_altered,
    ["t"],
    [
        Sql(CREATE_CLUSTERED),
        Sql(INSERT_B),
        Sql(INSERT_A),
        Sql(SEAL),
        Sql("ALTER TABLE t ADD COLUMN qty LONG"),
        Sql("INSERT INTO t VALUES ('2026-12-11 13:00:00', 'MSFT', 200.0, 5)"),
    ]
);
scenario!(
    new_symbols_after_drop,
    ["t", "v"],
    [
        Sql(CREATE),
        Sql(INSERT_A),
        Sql("CREATE TABLE v (ts TIMESTAMP, sym SYMBOL, px DOUBLE)"),
        Sql("INSERT INTO v VALUES ('2026-12-11 09:30:00', 'ORCL', 1.0)"),
        Sql("DROP TABLE t"),
        Sql("INSERT INTO v VALUES ('2026-12-11 09:31:00', 'NVDA', 2.0)"),
    ]
);

// --- DELETE through a server-like (WAL leader) engine -------------------
// Each scenario ends with two restarts (see `run`); the WAL replays over
// whatever the last persisted applied position was, so a lag must never
// resurrect a deleted row or fail to replay a later write.

// DELETE some rows, then more INSERTs (whose rows sit beyond the
// delete snapshot and must survive), with a restart between the two.
scenario!(
    delete_then_more_inserts,
    ["t"],
    [
        Sql(CREATE),
        Sql(INSERT_A),
        Sql(INSERT_B),
        Sql("DELETE FROM t WHERE sym = 'AAPL'"),
        Restart,
        Sql(INSERT_C),
        Sql("INSERT INTO t VALUES ('2026-12-13 09:30:00', 'NVDA', 400.0)"),
    ]
);

// Whole-table DELETE followed by an INSERT: the survivor rows are
// physically above the whole-mode tombstone ceiling.
scenario!(
    delete_everything_then_insert,
    ["t"],
    [
        Sql(CREATE),
        Sql(INSERT_A),
        Sql(INSERT_B),
        Sql("DELETE FROM t"),
        Restart,
        Sql(INSERT_C),
    ]
);

// DELETE then SEAL a clustered partition: the seal filters corpses
// and flips the generation. Replay must never resurrect them.
scenario!(
    delete_then_seal_clustered,
    ["t"],
    [
        Sql(CREATE_CLUSTERED),
        Sql(INSERT_A),
        Sql(INSERT_B),
        Sql(INSERT_C),
        Sql("DELETE FROM t WHERE sym = 'AAPL'"),
        Sql(SEAL),
        Restart,
        Sql(INSERT_A),
    ]
);

// DELETE after a COPY, then COPY again: the second COPY's rows land
// beyond the delete's snapshot and survive replay.
scenario!(
    delete_after_copy_then_copy_again,
    ["t"],
    [
        Sql(CREATE),
        Copy("t", ROWS_A),
        Sql("DELETE FROM t WHERE sym = 'TSLA'"),
        Restart,
        Copy("t", ROWS_B),
        Sql(INSERT_A),
    ]
);

// DELETE then DROP and recreate the table: replay of the old table's
// DELETE must not be applied into the new generation.
scenario!(
    delete_then_drop_and_recreate,
    ["t"],
    [
        Sql(CREATE),
        Sql(INSERT_A),
        Sql(INSERT_B),
        Sql("DELETE FROM t WHERE sym = 'AAPL'"),
        Sql("DROP TABLE t"),
        Restart,
        Sql(CREATE),
        Sql(INSERT_C),
    ]
);

// ALTER carries committed tombstones into the rewritten generation
// (DELETE §22.2): it succeeds on a deleted table and the surviving
// rows still survive every restart.
scenario!(
    delete_then_alter,
    ["t"],
    [
        Sql(CREATE),
        Sql(INSERT_A),
        Sql(INSERT_B),
        Sql("DELETE FROM t WHERE sym = 'AAPL'"),
        Sql("ALTER TABLE t ADD COLUMN qty LONG"),
        // The ALTER added a fourth column; target the original three.
        Sql("INSERT INTO t (ts, sym, px) VALUES ('2026-12-12 09:30:00', 'IBM', 300.0)"),
    ]
);

/// The recorded replay position is held back while a COPY is open, so
/// protection for a dropped and reused name cannot depend on it alone.
/// `statements` run while the COPY is still open, so they must not
/// take AccessExclusive on the COPY's own table (PostgreSQL: that
/// waits for the COPY — see `copy_target_dropped_and_recreated`).
async fn restarts_after_changes_during_a_copy(into: &str, statements: &[&str]) {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = open(dir.path());
    engine.execute(CREATE).expect("create");
    engine
        .execute("CREATE TABLE other (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create other");

    let server = pg_start(
        Arc::clone(&engine),
        PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            user: "esuyo".to_string(),
            password: None,
            auth: AuthMode::Trust,
            max_connections: 5,
            idle_timeout_secs: 0,
            statement_timeout_ms: 0,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication: Some(Arc::clone(&state)),
            copy_chunk_rows: 2,
            result_memory_limit_bytes: 0,
            ..Default::default()
        },
    )
    .await
    .expect("pg start");
    let port = server.local_addr().port();
    let (client, connection) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={port} user=esuyo dbname=esuyo"),
        tokio_postgres::NoTls,
    )
    .await
    .expect("connect");
    let connection = tokio::spawn(connection);
    let sink = client
        .copy_in::<_, bytes::Bytes>(&format!("COPY {into} FROM STDIN"))
        .await
        .expect("copy");
    tokio::pin!(sink);
    sink.send(bytes::Bytes::from_static(ROWS_A.as_bytes()))
        .await
        .expect("send");
    let deadline = Instant::now() + Duration::from_secs(20);
    while state.blocked_before_seq() == 0 {
        assert!(Instant::now() < deadline, "the COPY never began");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    for &sql in statements {
        engine.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    // A COPY whose table was dropped meanwhile fails; that is fine.
    let _ = sink.finish().await;
    drop(client);
    let _ = connection.await;
    server.shutdown().await;

    let tables: Vec<&str> = ["t", "other", "moved"]
        .into_iter()
        .filter(|t| engine.execute(&format!("SELECT * FROM {t}")).is_ok())
        .collect();
    let before = contents(&engine, &tables);
    // #617: pg session tasks are detached by shutdown(); hand the
    // writer claim over before reopening.
    engine.abandon_replication();
    drop(state);
    drop(engine);
    for _ in 0..2 {
        let (engine, state) = open(dir.path());
        assert_eq!(contents(&engine, &tables), before);
        drop(state);
        drop(engine);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn name_reused_while_a_copy_is_open() {
    restarts_after_changes_during_a_copy("other", &[INSERT_A, "DROP TABLE t", CREATE, INSERT_B])
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn renamed_name_reused_while_a_copy_is_open() {
    restarts_after_changes_during_a_copy(
        "other",
        &[INSERT_A, "ALTER TABLE t RENAME TO moved", CREATE, INSERT_B],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn copy_target_dropped_and_recreated() {
    // PostgreSQL semantics (#331/#337): a landing COPY holds
    // RowExclusive on its target table for the whole stream, so DDL
    // on that same table waits — bounded by `lock_timeout` (55P03).
    // The DROP therefore runs after the COPY ends; running it
    // mid-COPY (the pre-#331 shape) deadlocks against the fence.
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = open(dir.path());
    engine.execute(CREATE).expect("create");
    engine
        .execute("CREATE TABLE other (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create other");
    let server = pg_start(
        Arc::clone(&engine),
        PgConfig {
            listen: "127.0.0.1:0".parse().expect("listen"),
            user: "esuyo".to_string(),
            password: None,
            auth: AuthMode::Trust,
            max_connections: 5,
            idle_timeout_secs: 0,
            statement_timeout_ms: 0,
            max_message_bytes: 16 * 1024 * 1024,
            log_queries: false,
            replication: Some(Arc::clone(&state)),
            copy_chunk_rows: 2,
            result_memory_limit_bytes: 0,
            ..Default::default()
        },
    )
    .await
    .expect("pg start");
    let port = server.local_addr().port();
    let url = format!("host=127.0.0.1 port={port} user=esuyo dbname=esuyo");
    let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
        .await
        .expect("connect");
    let connection = tokio::spawn(connection);
    let sink = client
        .copy_in::<_, bytes::Bytes>("COPY t FROM STDIN")
        .await
        .expect("copy");
    tokio::pin!(sink);
    sink.send(bytes::Bytes::from_static(ROWS_A.as_bytes()))
        .await
        .expect("send");
    let deadline = Instant::now() + Duration::from_secs(20);
    while state.blocked_before_seq() == 0 {
        assert!(Instant::now() < deadline, "the COPY never began");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // DDL on the COPY's own table during the open stream: waits,
    // then fails 55P03 under lock_timeout; the COPY is unaffected.
    let (ddl_client, ddl_connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
        .await
        .expect("connect ddl");
    let ddl_connection = tokio::spawn(ddl_connection);
    ddl_client
        .execute("SET lock_timeout = '200ms'", &[])
        .await
        .expect("set lock_timeout");
    let err = ddl_client
        .execute("DROP TABLE t", &[])
        .await
        .expect_err("DROP during open COPY must hit lock_timeout");
    assert_eq!(
        err.as_db_error().map(|e| e.code().code()),
        Some("55P03"),
        "DDL during COPY must fail lock_timeout: {err:?}"
    );
    sink.finish()
        .await
        .expect("copy completes after DDL timeout");
    drop(ddl_client);
    drop(client);
    let _ = connection.await;
    let _ = ddl_connection.await;
    server.shutdown().await;

    // PostgreSQL order: DDL after the COPY ends.
    engine.execute("DROP TABLE t").expect("drop after copy");
    engine.execute(CREATE).expect("recreate");
    engine.execute(INSERT_B).expect("insert b");

    let tables: Vec<&str> = ["t", "other"]
        .into_iter()
        .filter(|t| engine.execute(&format!("SELECT * FROM {t}")).is_ok())
        .collect();
    let before = contents(&engine, &tables);
    // #617: pg session tasks are detached by shutdown(); hand the
    // writer claim over before reopening.
    engine.abandon_replication();
    drop(state);
    drop(engine);
    for _ in 0..2 {
        let (engine, state) = open(dir.path());
        assert_eq!(contents(&engine, &tables), before);
        drop(state);
        drop(engine);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn delete_and_seal_while_a_copy_is_open() {
    restarts_after_changes_during_a_copy(
        "other",
        &[
            "DROP TABLE t",
            CREATE_CLUSTERED,
            INSERT_A,
            INSERT_B,
            INSERT_C,
            "DELETE FROM t WHERE sym = 'a'",
            "SEAL TABLE t",
        ],
    )
    .await;
}

const CREATE_DECIMAL: &str = "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px NUMERIC(10,2), \
     big NUMERIC(38,4)) CLUSTER BY (sym)";
const DECIMALS: &str = "2026-12-11 11:00:00\tTSLA\t1.25\t123456789012345678.5\n\
                        2026-12-11 11:00:01\tAAPL\t2.50\t\\N\n\
                        2026-12-11 11:00:02\tMSFT\t3.75\t-0.0001\n";

scenario!(
    decimals_deleted_sealed_and_retyped,
    ["t"],
    [
        Sql(CREATE_DECIMAL),
        Copy("t", DECIMALS),
        Sql("INSERT INTO t VALUES ('2026-12-11 12:00:00', 'IBM', 4.00, 7)"),
        Sql("DELETE FROM t WHERE px = 2.50"),
        Restart,
        Sql(SEAL),
        Restart,
        Sql("DELETE FROM t WHERE big < 0"),
        Restart,
        Sql(SEAL),
        Sql("ALTER TABLE t ADD COLUMN fee NUMERIC(12,3) DEFAULT 0.125"),
        Sql("INSERT INTO t VALUES ('2026-12-12 09:00:00', 'IBM', 5.00, 8, 1)"),
    ]
);

// --- Serial types / sequences (task N4) ---------------------------------
//
// A server-like engine always runs a WAL and replays it on restart. The
// serial allocator writes a `SeqAlloc` record at every block reservation
// and persists `<root>/.seq` before handing out values; replay is max-set.
// These scenarios prove the concrete ids ride through restarts, COPY with
// an omitted serial column, and DROP/RENAME/CREATE OR REPLACE of the table.

const CREATE_SERIAL: &str = "CREATE TABLE t (id SERIAL, ts TIMESTAMP, sym SYMBOL, px DOUBLE)";
const INSERT_SERIAL: &str =
    "INSERT INTO t (ts, sym, px) VALUES ('2026-12-11 09:30:00', 'AAPL', 100.0)";

scenario!(
    serial_appends_survive_restart,
    ["t"],
    [
        Sql(CREATE_SERIAL),
        Sql(INSERT_SERIAL),
        Restart,
        Sql("INSERT INTO t (ts, sym, px) VALUES ('2026-12-11 10:30:00', 'MSFT', 200.0)"),
        Restart,
        Sql("INSERT INTO t (ts, sym, px) VALUES ('2026-12-11 11:30:00', 'IBM', 300.0)"),
    ]
);

scenario!(
    serial_copy_omitting_column,
    ["t"],
    [
        Sql(CREATE_SERIAL),
        Copy("t (ts, sym, px)", ROWS_A),
        Restart,
        Sql(INSERT_SERIAL),
        Copy("t (ts, sym, px)", ROWS_B),
    ]
);

scenario!(
    serial_drop_and_recreate,
    ["t"],
    [
        Sql(CREATE_SERIAL),
        Sql(INSERT_SERIAL),
        Restart,
        Sql("DROP TABLE t"),
        Sql(CREATE_SERIAL),
        Sql(INSERT_SERIAL),
    ]
);

scenario!(
    serial_rename_then_reuse_name,
    ["t", "u"],
    [
        Sql(CREATE_SERIAL),
        Sql(INSERT_SERIAL),
        Sql("ALTER TABLE t RENAME TO u"),
        Sql("INSERT INTO u (ts, sym, px) VALUES ('2026-12-11 10:30:00', 'MSFT', 200.0)"),
        Restart,
        Sql(CREATE_SERIAL),
        Sql(INSERT_SERIAL),
    ]
);

scenario!(
    serial_create_or_replace,
    ["t"],
    [
        Sql(CREATE_SERIAL),
        Sql(INSERT_SERIAL),
        Sql("CREATE OR REPLACE TABLE t (id SERIAL, ts TIMESTAMP, sym SYMBOL, px DOUBLE)"),
        Sql(INSERT_SERIAL),
        Restart,
    ]
);

/// The concrete serial ids are the thing that must survive a restart: the
/// `contents()` helper only checks stability, not that a value was never
/// handed out twice. This test asserts the actual sequence: after a restart
/// the live 1024-block is discarded (a gap is expected), so ids must jump
/// rather than continue at the pre-restart value.
#[tokio::test(flavor = "multi_thread")]
async fn serial_restart_never_reuses_values() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (engine, state) = open(dir.path());
    engine.execute(CREATE_SERIAL).expect("create");

    fn ids(engine: &Engine) -> Vec<i64> {
        match engine
            .execute("SELECT id FROM t ORDER BY ts")
            .expect("select ids")
        {
            QueryResult::Rows(rs) => rs
                .rows()
                .iter()
                .map(|r| match &r[0] {
                    Value::Long(v) => *v,
                    other => panic!("serial id is not a long: {other:?}"),
                })
                .collect(),
            other => panic!("expected rows, got {other:?}"),
        }
    }

    engine.execute(INSERT_SERIAL).expect("insert 1");
    engine
        .execute("INSERT INTO t (ts, sym, px) VALUES ('2026-12-11 10:30:00', 'MSFT', 200.0)")
        .expect("insert 2");
    assert_eq!(ids(&engine), vec![1, 2]);

    drop(state);
    drop(engine);
    let (engine, state) = open(dir.path());
    // WAL replay must reconstruct the sequence high-water; the first
    // post-restart allocation reserves a fresh block (gap, never reuse).
    engine
        .execute("INSERT INTO t (ts, sym, px) VALUES ('2026-12-11 11:30:00', 'IBM', 300.0)")
        .expect("insert after restart");
    let after = ids(&engine);
    assert_eq!(after.len(), 3);
    assert_eq!(&after[..2], &[1, 2]);
    assert!(
        after[2] > 2,
        "post-restart id {} reuses a handed-out value",
        after[2]
    );

    drop(state);
    drop(engine);
    let (engine, _state) = open(dir.path());
    engine
        .execute("INSERT INTO t (ts, sym, px) VALUES ('2026-12-11 12:30:00', 'ORCL', 400.0)")
        .expect("insert after second restart");
    let final_ids = ids(&engine);
    assert_eq!(&final_ids[..3], &after);
    assert!(
        final_ids[3] > after[2],
        "second-restart id {} reuses a handed-out value",
        final_ids[3]
    );
}

/// Task N4 (design §10.4): a manual WAL follower derives identical
/// serial ids from `SeqAlloc` records. The leader materialises the values;
/// apply never re-allocates, so leader and replica rows match exactly.
#[tokio::test(flavor = "multi_thread")]
async fn serial_replicates_to_manual_follower() {
    fn node(root: &Path, role: Role, id: &str) -> (Arc<Engine>, Arc<ReplState>) {
        let rcfg = ReplConfig {
            node_id: id.to_string(),
            initial_role: Some(role),
            ack_mode: AckMode::Local,
            ..Default::default()
        };
        let state = ReplState::new(root.to_path_buf(), rcfg).expect("repl state");
        let _ = state.set_role(role);
        let opts = EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..EngineOptions::default()
        };
        (
            Arc::new(Engine::open_with_options(root, opts).expect("engine")),
            state,
        )
    }

    let ldir = tempfile::tempdir().expect("ldir");
    let rdir = tempfile::tempdir().expect("rdir");
    let secret = b"serial-follower-secret".to_vec();
    let (leader, lstate) = node(ldir.path(), Role::Leader, "leader");
    let (replica, rstate) = node(rdir.path(), Role::Replica, "replica");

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
    let laddr = lnode.repl_addr().expect("leader addr").to_string();
    rstate
        .set_leader_addr(Some(laddr.clone()))
        .expect("leader addr");
    let _rnode = start_node(
        Arc::clone(&replica),
        Arc::clone(&rstate),
        NodeConfig {
            allow_insecure_loopback: false,
            secret: Some(secret.clone()),
            listen_addr: Some("127.0.0.1:0".to_string()),
            follow_addr: Some(laddr),
        },
    )
    .await
    .expect("replica node");

    leader.execute(CREATE_SERIAL).expect("create");
    leader.execute(INSERT_SERIAL).expect("insert 1");
    leader
        .execute("INSERT INTO t (ts, sym, px) VALUES ('2026-12-11 10:30:00', 'MSFT', 200.0)")
        .expect("insert 2");

    let seq = lstate.applied_seq();
    let deadline = Instant::now() + Duration::from_secs(15);
    while rstate.applied_seq() < seq {
        assert!(
            Instant::now() < deadline,
            "replica did not catch up to {seq}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    fn ids(engine: &Engine) -> Vec<i64> {
        match engine
            .execute("SELECT id FROM t ORDER BY ts")
            .expect("select ids")
        {
            QueryResult::Rows(rs) => rs
                .rows()
                .iter()
                .map(|r| match &r[0] {
                    Value::Long(v) => *v,
                    other => panic!("serial id is not a long: {other:?}"),
                })
                .collect(),
            other => panic!("expected rows, got {other:?}"),
        }
    }
    assert_eq!(ids(&leader), vec![1, 2]);
    assert_eq!(ids(&replica), ids(&leader), "follower ids diverged");
}

/// Task N4 (design §10.4 / §18): a whole-root backup carries `.seq`, so an
/// engine restored from it continues the sequence and never reuses an id
/// that was handed out before the backup point.
#[tokio::test(flavor = "multi_thread")]
async fn serial_backup_restore_continues_sequence() {
    fn copy_tree(src: &Path, dst: &Path) {
        std::fs::create_dir_all(dst).expect("mkdir");
        for entry in std::fs::read_dir(src).expect("read_dir") {
            let entry = entry.expect("entry");
            let to = dst.join(entry.file_name());
            if entry.path().is_dir() {
                copy_tree(&entry.path(), &to);
            } else {
                std::fs::copy(entry.path(), &to).expect("copy file");
            }
        }
    }

    let dir = tempfile::tempdir().expect("dir");
    let backup = tempfile::tempdir().expect("backup");
    {
        let (engine, state) = open(dir.path());
        engine.execute(CREATE_SERIAL).expect("create");
        engine.execute(INSERT_SERIAL).expect("insert");
        // Drop first so all WAL/`.seq`/data writers release their files
        // before the whole-root copy.
        drop(state);
        drop(engine);
    }
    copy_tree(dir.path(), backup.path());

    fn id(engine: &Engine) -> i64 {
        match engine.execute("SELECT id FROM t").expect("select") {
            QueryResult::Rows(rs) => match &rs.rows()[0][0] {
                Value::Long(v) => *v,
                other => panic!("not a long: {other:?}"),
            },
            other => panic!("expected rows, got {other:?}"),
        }
    }
    let (engine, _state) = open(backup.path());
    assert_eq!(id(&engine), 1, "backup must carry the committed row");
    engine.execute(INSERT_SERIAL).expect("insert after restore");
    match engine
        .execute("SELECT id FROM t ORDER BY ts")
        .expect("select")
    {
        QueryResult::Rows(rs) => {
            let ids: Vec<i64> = rs
                .rows()
                .iter()
                .map(|r| match &r[0] {
                    Value::Long(v) => *v,
                    other => panic!("not a long: {other:?}"),
                })
                .collect();
            assert_eq!(ids[0], 1);
            assert!(ids[1] > 1, "restore reused the pre-backup id");
        }
        other => panic!("expected rows, got {other:?}"),
    }
}
