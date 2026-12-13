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
use esuyo_tsdb::repl::state::Role;
use esuyo_tsdb::{Database, Engine, EngineOptions, QueryResult, ReplConfig, ReplState};
use futures::SinkExt;

enum Step {
    Sql(&'static str),
    /// A statement that must be refused (e.g. ALTER while tombstones
    /// are live); the refusal itself must not damage the tree.
    SqlErr(&'static str),
    /// Table and tab-separated rows, loaded with COPY over the wire.
    Copy(&'static str, &'static str),
    Restart,
}
use Step::{Copy, Restart, Sql, SqlErr};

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
            SqlErr(sql) => {
                assert!(
                    engine.execute(sql).is_err(),
                    "step {n} {sql} should be refused"
                );
            }
            Copy(table, data) => copy(&engine, &state, table, data).await,
            Restart => {
                let before = contents(&engine, tables);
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

// ALTER is refused while live tombstones exist (the sanctioned v1
// interim); the refusal is harmless and the tree still restarts.
scenario!(
    delete_then_alter_refused,
    ["t"],
    [
        Sql(CREATE),
        Sql(INSERT_A),
        Sql(INSERT_B),
        Sql("DELETE FROM t WHERE sym = 'AAPL'"),
        SqlErr("ALTER TABLE t ADD COLUMN qty LONG"),
        Sql(INSERT_C),
    ]
);

/// The recorded replay position is held back while a COPY is open, so
/// protection for a dropped and reused name cannot depend on it alone.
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
    restarts_after_changes_during_a_copy("t", &["DROP TABLE t", CREATE, INSERT_B]).await;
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
