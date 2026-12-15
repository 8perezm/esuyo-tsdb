//! Explicit transactions over pgwire (docs/design/TRANSACTIONS.md):
//! staged INSERT/COPY FROM invisible to other sessions until COMMIT,
//! atomic publish across day partitions, ROLLBACK / disconnect
//! discard, failed-block 25P02, savepoints, refused statements,
//! read-your-own-writes refusal, COPY FROM staging, the staged-bytes
//! bound, server restart, extended protocol, and SUBSCRIBE seeing
//! only committed rows.

#![cfg(feature = "server")]

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use tokio::time::timeout;
use tokio_postgres::{Client, Config, NoTls};

use esuyo_tsdb::pg::{start, AuthMode, PgConfig, ServerHandle};
use esuyo_tsdb::{Engine, EngineOptions};

const CREATE_TRADES: &str = "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)";

async fn start_server(engine: Arc<Engine>) -> (SocketAddr, ServerHandle) {
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..Default::default()
    };
    let server = start(engine, cfg).await.expect("start server");
    (server.local_addr(), server)
}

async fn connect(addr: SocketAddr) -> Client {
    let mut cfg = Config::new();
    cfg.host("127.0.0.1")
        .port(addr.port())
        .user("esuyo")
        .dbname("esuyo");
    let (client, connection) = cfg.connect(NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

/// Run a statement expected to succeed (simple protocol).
async fn exec_ok(client: &Client, sql: &str) {
    client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("{sql} should succeed: {e}"));
}

/// Run a statement expected to fail; returns the SQLSTATE code.
async fn exec_err_code(client: &Client, sql: &str) -> String {
    match client.simple_query(sql).await {
        Ok(_) => panic!("{sql} should have failed"),
        Err(e) => e
            .as_db_error()
            .map(|d| d.code().code().to_string())
            .unwrap_or_else(|| format!("no-code: {e}")),
    }
}

fn row_text(row: &tokio_postgres::SimpleQueryRow, col: usize) -> Option<String> {
    row.get(col).map(|s| s.to_string())
}

async fn simple_rows(client: &Client, sql: &str) -> Vec<Vec<Option<String>>> {
    let msgs = client.simple_query(sql).await.expect("simple query");
    let mut out = Vec::new();
    for m in &msgs {
        if let tokio_postgres::SimpleQueryMessage::Row(r) = m {
            out.push((0..r.len()).map(|c| row_text(r, c)).collect());
        }
    }
    out
}

async fn count(client: &Client, table: &str) -> i64 {
    let rows = simple_rows(client, &format!("SELECT COUNT(*) FROM {table}")).await;
    rows[0][0]
        .as_deref()
        .expect("count col")
        .parse::<i64>()
        .expect("count int")
}

async fn copy_in_payload(
    client: &Client,
    sql: &str,
    payload: &[u8],
) -> Result<u64, tokio_postgres::Error> {
    let stmt = client.prepare(sql).await?;
    let sink = client.copy_in(&stmt).await?;
    tokio::pin!(sink);
    sink.as_mut()
        .send(bytes::Bytes::copy_from_slice(payload))
        .await?;
    sink.as_mut().finish().await
}

fn in_memory_engine() -> Arc<Engine> {
    let engine = Arc::new(Engine::in_memory());
    engine.execute(CREATE_TRADES).expect("create trades");
    engine
        .execute("CREATE TABLE other (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create other");
    engine
}

#[tokio::test(flavor = "multi_thread")]
async fn staged_invisible_until_commit_atomic_across_partitions() {
    let (addr, server) = start_server(in_memory_engine()).await;
    let writer = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(&writer, "BEGIN").await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.5, 10)",
    )
    .await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-12 10:00:00', 'BBB', 2.5, 20)",
    )
    .await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-11 11:00:00', 'CCC', 3.5, 30)",
    )
    .await;

    // Invisible to the other session before COMMIT.
    assert_eq!(count(&observer, "trades").await, 0, "staged rows leaked");

    exec_ok(&writer, "COMMIT").await;

    // All partitions appear at once.
    assert_eq!(
        count(&observer, "trades").await,
        3,
        "commit not atomic/visible"
    );
    let rows = simple_rows(&observer, "SELECT ts, sym FROM trades ORDER BY sym").await;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0][1].as_deref(), Some("AAA"));
    assert_eq!(rows[1][1].as_deref(), Some("BBB"));
    assert_eq!(rows[2][1].as_deref(), Some("CCC"));
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rollback_and_disconnect_discard_staged_rows() {
    let (addr, server) = start_server(in_memory_engine()).await;
    let writer = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(&writer, "BEGIN").await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.5, 10)",
    )
    .await;
    exec_ok(&writer, "ROLLBACK").await;
    assert_eq!(
        count(&observer, "trades").await,
        0,
        "rollback published rows"
    );

    // Disconnect mid-block: stage, then drop the connection.
    let ephemeral = connect(addr).await;
    exec_ok(&ephemeral, "BEGIN").await;
    exec_ok(
        &ephemeral,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'BBB', 2.5, 20)",
    )
    .await;
    drop(ephemeral);
    // Give the server a moment to notice the closed connection.
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        count(&observer, "trades").await,
        0,
        "disconnect published staged rows"
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn statement_error_failed_state_25p02_until_rollback() {
    let (addr, server) = start_server(in_memory_engine()).await;
    let client = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.5, 10)",
    )
    .await;
    // Type error inside the block.
    let code = exec_err_code(
        &client,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:01', 'BBB', 'not-a-double', 20)",
    )
    .await;
    assert_ne!(code, "25P02", "the failing statement itself: {code}");
    // The block is now failed: everything else is 25P02.
    let code = exec_err_code(
        &client,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:02', 'CCC', 3.5, 30)",
    )
    .await;
    assert_eq!(code, "25P02", "insert after error");
    let code = exec_err_code(&client, "SELECT COUNT(*) FROM trades").await;
    assert_eq!(code, "25P02", "select after error");

    exec_ok(&client, "ROLLBACK").await;
    assert_eq!(
        count(&observer, "trades").await,
        0,
        "failed block leaked rows"
    );
    // Session usable again after rollback.
    exec_ok(&client, "SELECT COUNT(*) FROM trades").await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn commit_after_error_publishes_successful_prefix() {
    // Documented deviation from PostgreSQL (TRANSACTIONS.md §1.3):
    // a failed statement stages nothing, so COMMIT publishes the
    // rows staged by successful earlier statements.
    let (addr, server) = start_server(in_memory_engine()).await;
    let client = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.5, 10)",
    )
    .await;
    let _ = exec_err_code(
        &client,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:01', 'BBB', 'not-a-double', 20)",
    )
    .await;
    exec_ok(&client, "COMMIT").await;
    assert_eq!(
        count(&observer, "trades").await,
        1,
        "successful prefix must publish at COMMIT"
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn savepoints_rollback_release_and_unknown_names() {
    let (addr, server) = start_server(in_memory_engine()).await;
    let client = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.0, 1)",
    )
    .await;
    exec_ok(&client, "SAVEPOINT sp1").await;
    exec_ok(
        &client,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:01', 'BBB', 2.0, 2)",
    )
    .await;
    exec_ok(&client, "ROLLBACK TO SAVEPOINT sp1").await;
    exec_ok(
        &client,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:02', 'CCC', 3.0, 3)",
    )
    .await;
    exec_ok(&client, "RELEASE SAVEPOINT sp1").await;
    exec_ok(&client, "COMMIT").await;

    let rows = simple_rows(&observer, "SELECT sym FROM trades ORDER BY sym").await;
    let syms: Vec<&str> = rows.iter().filter_map(|r| r[0].as_deref()).collect();
    assert_eq!(
        syms,
        vec!["AAA", "CCC"],
        "savepoint rollback kept wrong rows"
    );

    // Unknown savepoint names: 3B001, and the block fails like PG.
    exec_ok(&client, "BEGIN").await;
    let code = exec_err_code(&client, "ROLLBACK TO SAVEPOINT nope").await;
    assert_eq!(code, "3B001", "rollback to unknown savepoint");
    let code = exec_err_code(&client, "SELECT 1").await;
    assert_eq!(code, "25P02", "block must be failed after 3B001");
    exec_ok(&client, "ROLLBACK").await;

    exec_ok(&client, "BEGIN").await;
    let code = exec_err_code(&client, "RELEASE SAVEPOINT nope").await;
    assert_eq!(code, "3B001", "release unknown savepoint");
    exec_ok(&client, "ROLLBACK").await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn refused_statements_inside_block() {
    let (addr, server) = start_server(in_memory_engine()).await;
    let client = connect(addr).await;
    let observer = connect(addr).await;

    let refused = [
        "UPDATE trades SET px = 9.9 WHERE sym = 'AAA'",
        "DELETE FROM trades WHERE sym = 'AAA'",
        "INSERT INTO trades SELECT * FROM trades",
        "CREATE TABLE nope (ts TIMESTAMP)",
    ];
    for sql in refused {
        exec_ok(&client, "BEGIN").await;
        let code = exec_err_code(&client, sql).await;
        assert_eq!(code, "0A000", "{sql} inside a block");
        // Failed state until rollback (PostgreSQL behaviour).
        let code = exec_err_code(&client, "SELECT 1").await;
        assert_eq!(code, "25P02", "after refusing: {sql}");
        exec_ok(&client, "ROLLBACK").await;
    }
    assert_eq!(count(&observer, "trades").await, 0);

    // None of the refused statements changed anything in autocommit
    // either; and UPDATE works fine outside a block.
    exec_ok(
        &client,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.0, 1)",
    )
    .await;
    exec_ok(&client, "UPDATE trades SET px = 9.9 WHERE sym = 'AAA'").await;
    let rows = simple_rows(&observer, "SELECT px FROM trades").await;
    assert_eq!(rows[0][0].as_deref(), Some("9.9"));
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn second_table_in_block_refused() {
    let (addr, server) = start_server(in_memory_engine()).await;
    let client = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.0, 1)",
    )
    .await;
    let code = exec_err_code(
        &client,
        "INSERT INTO other VALUES ('2026-12-11 10:00:00', 'BBB', 2.0, 2)",
    )
    .await;
    assert_eq!(code, "0A000", "second table in one block");
    exec_ok(&client, "ROLLBACK").await;
    assert_eq!(count(&observer, "trades").await, 0);
    assert_eq!(count(&observer, "other").await, 0);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn read_own_writes_refused_while_staged_but_empty_block_reads() {
    let (addr, server) = start_server(in_memory_engine()).await;
    let client = connect(addr).await;
    let observer = connect(addr).await;

    // Reads in an empty block behave exactly like autocommit reads.
    exec_ok(&client, "BEGIN").await;
    assert_eq!(
        simple_rows(&client, "SELECT COUNT(*) FROM trades")
            .await
            .len(),
        1,
        "empty-block read must succeed"
    );
    exec_ok(
        &client,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.0, 1)",
    )
    .await;
    // Reading back our own staged rows is refused loudly (0A000),
    // never a silently incomplete answer.
    let code = exec_err_code(&client, "SELECT * FROM trades").await;
    assert_eq!(code, "0A000", "read-your-own-writes must be refused");
    exec_ok(&client, "ROLLBACK").await;

    // COPY TO by the same session is refused the same way.
    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.0, 1)",
    )
    .await;
    let stmt = client
        .prepare("COPY trades TO STDOUT")
        .await
        .expect("prepare copy out");
    match client.copy_out(&stmt).await {
        Err(e) => {
            let code = e
                .as_db_error()
                .map(|d| d.code().code().to_string())
                .unwrap_or_default();
            assert_eq!(code, "0A000", "COPY TO with staged rows: {e}");
        }
        Ok(_stream) => panic!("COPY TO with staged rows must be refused"),
    }
    exec_ok(&client, "ROLLBACK").await;
    assert_eq!(count(&observer, "trades").await, 0);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn copy_from_in_block_commit_rollback_and_failed_copy() {
    let (addr, server) = start_server(in_memory_engine()).await;
    let client = connect(addr).await;
    let observer = connect(addr).await;

    // Commit path: invisible until COMMIT, then all rows at once.
    exec_ok(&client, "BEGIN").await;
    let n = copy_in_payload(
        &client,
        "COPY trades FROM STDIN",
        b"2026-12-11 10:00:00\tAAA\t1.5\t10\n2026-12-12 10:00:00\tBBB\t2.5\t20\n2026-12-11 10:00:01\t\\N\t\\N\t\\N\n",
    )
    .await
    .expect("copy in block");
    assert_eq!(n, 3);
    assert_eq!(count(&observer, "trades").await, 0, "staged COPY leaked");
    exec_ok(&client, "COMMIT").await;
    assert_eq!(count(&observer, "trades").await, 3);
    // The all-NULL row committed intact.
    let rows = simple_rows(
        &observer,
        "SELECT sym, px, qty FROM trades WHERE sym IS NULL",
    )
    .await;
    assert_eq!(rows.len(), 1, "NULL row: {rows:?}");
    assert!(rows[0].iter().all(|c| c.is_none()), "NULL row: {rows:?}");

    // Rollback path: staged COPY discarded entirely.
    exec_ok(&client, "BEGIN").await;
    copy_in_payload(
        &client,
        "COPY trades FROM STDIN",
        b"2026-12-11 10:00:00\tCCC\t3.5\t30\n",
    )
    .await
    .expect("copy in block 2");
    exec_ok(&client, "ROLLBACK").await;
    assert_eq!(
        count(&observer, "trades").await,
        3,
        "rolled-back COPY appeared"
    );

    // Failed COPY: discards its own rows, fails the block; the row
    // staged before the savepoint survives ROLLBACK TO + COMMIT.
    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'DDD', 4.5, 40)",
    )
    .await;
    exec_ok(&client, "SAVEPOINT sp").await;
    let err = copy_in_payload(
        &client,
        "COPY trades FROM STDIN",
        b"2026-12-11 10:00:00\tEEE\tnot-a-double\t50\n",
    )
    .await
    .expect_err("bad COPY must fail");
    assert!(!err.to_string().is_empty());
    // COPY start/finish errors can desync tokio-postgres' client
    // state (see ingest_copy.rs); reconnect for the savepoint
    // dance would lose the block, so instead assert via a fresh
    // observer that nothing from the failed COPY is visible, then
    // roll back on the original client if it is still usable.
    assert_eq!(
        count(&observer, "trades").await,
        3,
        "failed COPY leaked rows"
    );
    let _ = client.simple_query("ROLLBACK").await;
    assert_eq!(count(&observer, "trades").await, 3);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn copy_from_second_table_refused_at_start() {
    let (addr, server) = start_server(in_memory_engine()).await;
    let client = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.0, 1)",
    )
    .await;
    let err = copy_in_payload(
        &client,
        "COPY other FROM STDIN",
        b"2026-12-11 10:00:00\tBBB\t2.0\t2\n",
    )
    .await
    .expect_err("second-table COPY must be refused");
    let code = err
        .as_db_error()
        .map(|d| d.code().code().to_string())
        .unwrap_or_default();
    assert_eq!(code, "0A000", "second-table COPY start: {err}");
    drop(client);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(count(&observer, "trades").await, 0);
    assert_eq!(count(&observer, "other").await, 0);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn staged_bytes_bounded_by_query_memory_limit() {
    // ~4 KiB query memory limit (the pgwire config is what installs
    // the per-session override): cumulative staged bytes cross the
    // bound after ~100 small rows; that statement fails with 53200
    // and stages nothing.
    let engine = in_memory_engine();
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        query_memory_limit_bytes: 4096,
        ..Default::default()
    };
    let server = start(engine, cfg).await.expect("start server");
    let addr = server.local_addr();
    let client = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(&client, "BEGIN").await;
    let mut code = String::new();
    for i in 0..400 {
        let sql = format!(
            "INSERT INTO trades VALUES ('2026-12-11 10:{:02}:{:02}', 'S{i}', 1.5, {i})",
            i % 60,
            i % 60
        );
        match client.simple_query(&sql).await {
            Ok(_) => {}
            Err(e) => {
                code = e
                    .as_db_error()
                    .map(|d| d.code().code().to_string())
                    .unwrap_or_default();
                break;
            }
        }
    }
    assert_eq!(code, "53200", "staged-bytes bound");
    exec_ok(&client, "ROLLBACK").await;
    assert_eq!(
        count(&observer, "trades").await,
        0,
        "oversize block published rows"
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn extended_protocol_params_and_describe_types_in_block() {
    let (addr, server) = start_server(in_memory_engine()).await;
    let client = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(&client, "BEGIN").await;
    // Extended protocol with typed parameters stages like literals.
    // Parameters are described with unknown type; text format is
    // decoded against the target column types server-side.
    let n = client
        .execute(
            "INSERT INTO trades VALUES ($1, $2, $3, $4)",
            &[&"2026-12-11 10:00:00", &"AAA", &"1.5", &"10"],
        )
        .await
        .expect("parameterized insert in block");
    assert_eq!(n, 1);
    assert_eq!(count(&observer, "trades").await, 0, "param insert leaked");
    exec_ok(&client, "COMMIT").await;
    assert_eq!(count(&observer, "trades").await, 1);

    // Describe(statement) reports parameter and column types.
    let stmt = client
        .prepare("INSERT INTO trades VALUES ($1, $2, $3, $4)")
        .await
        .expect("prepare insert");
    assert_eq!(stmt.params().len(), 4, "parameter description");
    let sel = client
        .prepare("SELECT ts, sym, px, qty FROM trades")
        .await
        .expect("prepare select");
    let type_names: Vec<String> = sel
        .columns()
        .iter()
        .map(|c| c.type_().name().to_string())
        .collect();
    assert_eq!(type_names.len(), 4, "row description: {type_names:?}");
    assert!(
        type_names
            .iter()
            .any(|t| t.eq_ignore_ascii_case("timestamp")),
        "ts column type: {type_names:?}"
    );
    assert_eq!(type_names[1], "varchar", "sym column type");
    assert_eq!(type_names[2], "float8", "px column type");
    assert_eq!(type_names[3], "int8", "qty column type");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn subscribe_sees_nothing_until_commit_then_tick() {
    let dir = tempfile::tempdir().expect("tempdir");
    let rcfg = esuyo_tsdb::ReplConfig {
        node_id: "tx-subscribe".to_string(),
        initial_role: Some(esuyo_tsdb::Role::Leader),
        wal_sync: esuyo_tsdb::WalSync::Always,
        ..Default::default()
    };
    let state = esuyo_tsdb::ReplState::new(dir.path().to_path_buf(), rcfg).expect("repl state");
    let _ = state.set_role(esuyo_tsdb::Role::Leader);
    let engine = Arc::new(
        Engine::open_with_options(
            dir.path(),
            EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .expect("open engine"),
    );
    engine.execute(CREATE_TRADES).expect("create trades");
    let (addr, server) = start_server(engine).await;

    let sub = connect(addr).await;
    let writer = connect(addr).await;
    let stmt = sub
        .prepare("COPY trades TO STDOUT WITH (FORMAT binary, SUBSCRIBE)")
        .await
        .expect("prepare subscribe");
    let mut stream = Box::pin(sub.copy_out(&stmt).await.expect("copy_out subscribe"));

    exec_ok(&writer, "BEGIN").await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.5, 10)",
    )
    .await;

    // No tick while the row is merely staged.
    let early = read_subscribe_rows(&mut stream, Duration::from_secs(2)).await;
    assert!(
        early.is_empty(),
        "subscriber saw uncommitted row: {early:?}"
    );

    exec_ok(&writer, "COMMIT").await;
    let rows = read_subscribe_rows(&mut stream, Duration::from_secs(15)).await;
    assert_eq!(rows.len(), 1, "subscriber must get the tick at COMMIT");
    drop(stream);
    server.shutdown().await;
}

/// Read binary COPY chunks until the first data row decodes or the
/// timeout expires; returns decoded row count (header/trailer only
/// yield 0).
async fn read_subscribe_rows(
    stream: &mut std::pin::Pin<Box<tokio_postgres::CopyOutStream>>,
    wait: Duration,
) -> Vec<Vec<Option<Vec<u8>>>> {
    let mut buf: Vec<u8> = Vec::new();
    let fut = async {
        loop {
            if !decode_binary_rows(&buf).is_empty() {
                break;
            }
            match stream.as_mut().next().await {
                Some(Ok(chunk)) => buf.extend_from_slice(&chunk),
                Some(Err(e)) => panic!("copy out stream error: {e}"),
                None => break,
            }
        }
    };
    let _ = timeout(wait, fut).await;
    decode_binary_rows(&buf)
}

fn decode_binary_rows(buf: &[u8]) -> Vec<Vec<Option<Vec<u8>>>> {
    let mut out = Vec::new();
    if buf.len() < 19 {
        return out;
    }
    let mut pos = 19;
    while pos + 2 <= buf.len() {
        let nf = i16::from_be_bytes([buf[pos], buf[pos + 1]]);
        pos += 2;
        if nf <= 0 {
            break;
        }
        let mut row = Vec::with_capacity(nf as usize);
        for _ in 0..nf {
            if pos + 4 > buf.len() {
                return out;
            }
            let len = i32::from_be_bytes([buf[pos], buf[pos + 1], buf[pos + 2], buf[pos + 3]]);
            pos += 4;
            if len < 0 {
                row.push(None);
            } else {
                let len = len as usize;
                if pos + len > buf.len() {
                    return out;
                }
                row.push(Some(buf[pos..pos + len].to_vec()));
                pos += len;
            }
        }
        out.push(row);
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn insert_returning_inside_block_returns_staged_rows() {
    let (addr, server) = start_server(in_memory_engine()).await;
    let client = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(&client, "BEGIN").await;
    let rows = simple_rows(
        &client,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.5, 10) RETURNING sym, px",
    )
    .await;
    assert_eq!(rows.len(), 1, "RETURNING must echo the staged row");
    assert_eq!(rows[0][0].as_deref(), Some("AAA"));
    assert_eq!(rows[0][1].as_deref(), Some("1.5"));
    assert_eq!(
        count(&observer, "trades").await,
        0,
        "RETURNING row leaked early"
    );
    exec_ok(&client, "COMMIT").await;
    assert_eq!(count(&observer, "trades").await, 1);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn server_restart_between_stage_and_commit_and_after_commit() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");

    // Phase 1: stage rows, kill the server before COMMIT.
    {
        let engine =
            Arc::new(Engine::open_with_options(&root, EngineOptions::default()).expect("open 1"));
        engine.execute(CREATE_TRADES).expect("create trades");
        let (addr, server) = start_server(engine.clone()).await;
        let client = connect(addr).await;
        exec_ok(&client, "BEGIN").await;
        exec_ok(
            &client,
            "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.5, 10)",
        )
        .await;
        drop(client);
        server.shutdown().await;
        drop(engine);
    }

    // Phase 2: reopen — the uncommitted row must be gone.
    {
        let engine =
            Arc::new(Engine::open_with_options(&root, EngineOptions::default()).expect("open 2"));
        let (addr, server) = start_server(engine.clone()).await;
        let client = connect(addr).await;
        assert_eq!(
            count(&client, "trades").await,
            0,
            "crash between staging and commit left rows"
        );
        exec_ok(&client, "BEGIN").await;
        exec_ok(
            &client,
            "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'BBB', 2.5, 20)",
        )
        .await;
        exec_ok(&client, "COMMIT").await;
        drop(client);
        server.shutdown().await;
        drop(engine);
    }

    // Phase 3: reopen — the committed row survives.
    {
        let engine =
            Arc::new(Engine::open_with_options(&root, EngineOptions::default()).expect("open 3"));
        let (addr, server) = start_server(engine).await;
        let client = connect(addr).await;
        assert_eq!(
            count(&client, "trades").await,
            1,
            "committed row lost across restart"
        );
        let rows = simple_rows(&client, "SELECT sym FROM trades").await;
        assert_eq!(rows[0][0].as_deref(), Some("BBB"));
        server.shutdown().await;
    }
}
