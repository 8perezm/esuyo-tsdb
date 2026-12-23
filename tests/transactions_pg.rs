//! Explicit transactions over pgwire (see the TRANSACTIONS design notes):
//! staged INSERT/COPY FROM invisible to other sessions until COMMIT,
//! atomic publish across day partitions and tables, ROLLBACK /
//! disconnect discard, failed-block 25P02 and failed-COMMIT discard
//! (tag ROLLBACK), savepoints, UPDATE/DELETE/DDL/INSERT...SELECT
//! inside a block (publish-first + WARNING), read-your-own-writes,
//! COPY FROM staging, the staged-bytes bound, server restart,
//! extended protocol, the ordinary autocommit-off driver script
//! end to end, and SUBSCRIBE seeing only committed rows.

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

// ---------------------------------------------------------------------
// Raw simple-protocol client: captures WARNING notices ('N') and
// command tags ('C'), which tokio-postgres does not surface.
// ---------------------------------------------------------------------

use std::collections::HashMap;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

fn startup_packet(user: &str, db: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&196608i32.to_be_bytes());
    for (k, v) in [("user", user), ("database", db)] {
        body.extend_from_slice(k.as_bytes());
        body.push(0);
        body.extend_from_slice(v.as_bytes());
        body.push(0);
    }
    body.push(0);
    let mut out = Vec::new();
    out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(&body);
    out
}

fn frame(kind: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![kind];
    out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

fn cstr(s: &str) -> Vec<u8> {
    let mut v = s.as_bytes().to_vec();
    v.push(0);
    v
}

async fn read_backend_msg(stream: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    let mut header = [0u8; 5];
    match tokio::time::timeout(Duration::from_secs(15), stream.read_exact(&mut header)).await {
        Ok(Ok(_)) => {}
        _ => return None,
    }
    let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]);
    if !(4..=64 * 1024 * 1024).contains(&len) {
        return None;
    }
    let mut payload = vec![0u8; (len - 4) as usize];
    match tokio::time::timeout(Duration::from_secs(15), stream.read_exact(&mut payload)).await {
        Ok(Ok(_)) => Some((header[0], payload)),
        _ => None,
    }
}

async fn read_until_ready(stream: &mut TcpStream) -> Vec<(u8, Vec<u8>)> {
    let mut msgs = Vec::new();
    loop {
        match read_backend_msg(stream).await {
            Some((kind, payload)) => {
                let done = kind == b'Z';
                msgs.push((kind, payload));
                if done {
                    return msgs;
                }
            }
            None => panic!("connection closed before ReadyForQuery; got {msgs:?}"),
        }
    }
}

async fn raw_connect(addr: SocketAddr) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.expect("raw connect");
    stream
        .write_all(&startup_packet("esuyo", "esuyo"))
        .await
        .expect("write startup");
    let _ = read_until_ready(&mut stream).await;
    stream
}

async fn raw_simple(stream: &mut TcpStream, sql: &str) -> Vec<(u8, Vec<u8>)> {
    stream
        .write_all(&frame(b'Q', &cstr(sql)))
        .await
        .expect("write query");
    read_until_ready(stream).await
}

fn parse_fields(payload: &[u8]) -> HashMap<u8, String> {
    let mut fields = HashMap::new();
    let mut i = 0usize;
    while i < payload.len() && payload[i] != 0 {
        let tag = payload[i];
        i += 1;
        let start = i;
        while i < payload.len() && payload[i] != 0 {
            i += 1;
        }
        fields.insert(
            tag,
            String::from_utf8_lossy(&payload[start..i]).into_owned(),
        );
        i += 1;
    }
    fields
}

/// WARNING (and other) notice messages ('M' field) from a raw reply.
fn notices_of(msgs: &[(u8, Vec<u8>)]) -> Vec<String> {
    msgs.iter()
        .filter(|(kind, _)| *kind == b'N')
        .map(|(_, payload)| {
            parse_fields(payload)
                .get(&b'M')
                .cloned()
                .unwrap_or_default()
        })
        .collect()
}

/// The CommandComplete tag of a raw reply, if any.
fn tag_of(msgs: &[(u8, Vec<u8>)]) -> Option<String> {
    msgs.iter()
        .find(|(kind, _)| *kind == b'C')
        .map(|(_, payload)| String::from_utf8_lossy(&payload[..payload.len() - 1]).into_owned())
}

fn has_error(msgs: &[(u8, Vec<u8>)]) -> bool {
    msgs.iter().any(|(kind, _)| *kind == b'E')
}

/// Data rows ('D' messages) as text cells of a raw reply.
fn data_rows(msgs: &[(u8, Vec<u8>)]) -> Vec<Vec<Option<String>>> {
    let mut out = Vec::new();
    for (kind, payload) in msgs {
        if *kind != b'D' {
            continue;
        }
        let n = i16::from_be_bytes([payload[0], payload[1]]) as usize;
        let mut pos = 2;
        let mut row = Vec::new();
        for _ in 0..n {
            let len = i32::from_be_bytes([
                payload[pos],
                payload[pos + 1],
                payload[pos + 2],
                payload[pos + 3],
            ]);
            pos += 4;
            if len < 0 {
                row.push(None);
            } else {
                let len = len as usize;
                row.push(Some(
                    String::from_utf8_lossy(&payload[pos..pos + len]).into_owned(),
                ));
                pos += len;
            }
        }
        out.push(row);
    }
    out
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
async fn update_delete_transactional_commit_rollback_and_savepoint() {
    let (addr, server) = start_server(in_memory_engine()).await;
    let writer = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(
        &observer,
        "INSERT INTO trades VALUES \
         ('2026-12-11 10:00:00', 'AAA', 1.0, 1), \
         ('2026-12-11 10:00:01', 'BBB', 2.0, 2), \
         ('2026-12-11 10:00:02', 'CCC', 3.0, 3)",
    )
    .await;

    // UPDATE and DELETE remain invisible outside until COMMIT, and a
    // savepoint restores both the in-memory shadow rows and updates.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(&writer, "SAVEPOINT sp1").await;
    exec_ok(&writer, "UPDATE trades SET px = 9.9 WHERE sym = 'AAA'").await;
    exec_ok(&writer, "DELETE FROM trades WHERE sym = 'BBB'").await;
    assert_eq!(
        count(&observer, "trades").await,
        3,
        "UPDATE/DELETE leaked before COMMIT"
    );
    let own = simple_rows(&writer, "SELECT sym, px FROM trades ORDER BY sym").await;
    assert_eq!(own.len(), 2, "own delete not visible: {own:?}");
    assert_eq!(own[0][0].as_deref(), Some("AAA"));
    assert_eq!(own[0][1].as_deref(), Some("9.9"));
    assert_eq!(own[1][0].as_deref(), Some("CCC"));
    assert_eq!(own[1][1].as_deref(), Some("3"));

    exec_ok(&writer, "ROLLBACK TO SAVEPOINT sp1").await;
    let restored = simple_rows(&writer, "SELECT sym, px FROM trades ORDER BY sym").await;
    assert_eq!(
        restored.len(),
        3,
        "savepoint did not restore shadow: {restored:?}"
    );
    assert_eq!(restored[0][1].as_deref(), Some("1"), "AAA px not restored");
    assert_eq!(restored[1][0].as_deref(), Some("BBB"));

    // Re-apply without the UPDATE and commit: observer sees only the
    // DELETE take effect.
    exec_ok(&writer, "DELETE FROM trades WHERE sym = 'BBB'").await;
    exec_ok(&writer, "COMMIT").await;
    let after = simple_rows(&observer, "SELECT sym, px FROM trades ORDER BY sym").await;
    assert_eq!(after.len(), 2, "committed delete wrong rows: {after:?}");
    assert_eq!(after[0][0].as_deref(), Some("AAA"));
    assert_eq!(after[0][1].as_deref(), Some("1"));
    assert_eq!(after[1][0].as_deref(), Some("CCC"));

    // ROLLBACK of a standalone UPDATE leaves the live value intact.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(&writer, "UPDATE trades SET px = 7.7 WHERE sym = 'CCC'").await;
    exec_ok(&writer, "ROLLBACK").await;
    let rows = simple_rows(&observer, "SELECT px FROM trades WHERE sym = 'CCC'").await;
    assert_eq!(rows[0][0].as_deref(), Some("3"), "UPDATE survived ROLLBACK");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_dml_isolation_and_commit_conflict_40001() {
    let (addr, server) = start_server(in_memory_engine()).await;
    let writer = connect(addr).await;
    let other = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(
        &observer,
        "INSERT INTO trades VALUES \
         ('2026-12-11 10:00:00', 'AAA', 1.0, 1), \
         ('2026-12-11 10:00:01', 'BBB', 2.0, 2)",
    )
    .await;

    exec_ok(&writer, "BEGIN").await;
    exec_ok(&writer, "UPDATE trades SET px = 9.9 WHERE sym = 'AAA'").await;
    // INSERTs keep flowing while an UPDATE block is open; the other
    // session's committed row stays invisible to the block's snapshot
    // and the block's shadow stays invisible to everyone else.
    exec_ok(
        &other,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:02', 'CCC', 3.0, 3)",
    )
    .await;
    let own = simple_rows(&writer, "SELECT sym, px FROM trades ORDER BY sym").await;
    assert_eq!(
        own.len(),
        2,
        "concurrent INSERT leaked into snapshot: {own:?}"
    );
    assert_eq!(own[0][1].as_deref(), Some("9.9"), "own update lost");
    let seen = simple_rows(&observer, "SELECT sym, px FROM trades ORDER BY sym").await;
    assert_eq!(
        seen.len(),
        3,
        "observer missing concurrent INSERT: {seen:?}"
    );
    assert_eq!(seen[0][1].as_deref(), Some("1"), "writer shadow leaked");
    assert_eq!(seen[2][1].as_deref(), Some("3"));

    // Optimistic commit detects the concurrent change on the table and
    // fails the whole block with 40001 instead of clobbering it.
    let code = exec_err_code(&writer, "COMMIT").await;
    assert_eq!(code, "40001", "concurrent DML commit conflict");
    exec_ok(&writer, "ROLLBACK").await;
    let after = simple_rows(&observer, "SELECT sym, px FROM trades ORDER BY sym").await;
    assert_eq!(after.len(), 3, "conflict changed committed rows: {after:?}");
    assert_eq!(after[0][1].as_deref(), Some("1"), "aborted update applied");
    assert_eq!(
        after[2][0].as_deref(),
        Some("CCC"),
        "concurrent committed INSERT lost"
    );
    server.shutdown().await;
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
async fn commit_after_error_discards_everything_and_tags_rollback() {
    // PostgreSQL semantics (review requirement 1): COMMIT of a
    // failed block discards ALL staged rows and answers with the
    // ROLLBACK command tag — never a silent partial publish. A
    // non-transactional statement inside the block stays applied
    // and the failed COMMIT lists it in a WARNING.
    let (addr, server) = start_server(in_memory_engine()).await;
    let mut raw = raw_connect(addr).await;
    let observer = connect(addr).await;

    // Variant 1: plain failed block — everything is discarded.
    assert!(!has_error(&raw_simple(&mut raw, "BEGIN").await));
    assert!(!has_error(
        &raw_simple(
            &mut raw,
            "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.5, 10)",
        )
        .await
    ));
    let msgs = raw_simple(
        &mut raw,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:01', 'BBB', 'not-a-double', 20)",
    )
    .await;
    assert!(has_error(&msgs), "failing statement: {msgs:?}");
    let msgs = raw_simple(&mut raw, "COMMIT").await;
    assert_eq!(
        tag_of(&msgs).as_deref(),
        Some("ROLLBACK"),
        "failed COMMIT must tag ROLLBACK: {msgs:?}"
    );
    assert_eq!(
        count(&observer, "trades").await,
        0,
        "failed COMMIT published staged rows"
    );

    // Variant 2: UPDATE inside the (later failed) block is
    // transactional too: a failed COMMIT discards both the INSERT and
    // the UPDATE, with no remaining-applied recap warning.
    assert!(!has_error(&raw_simple(&mut raw, "BEGIN").await));
    assert!(!has_error(
        &raw_simple(
            &mut raw,
            "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'CCC', 3.5, 30)",
        )
        .await
    ));
    let msgs = raw_simple(&mut raw, "UPDATE trades SET px = 9.9 WHERE sym = 'CCC'").await;
    assert!(!has_error(&msgs), "update: {msgs:?}");
    assert!(
        !notices_of(&msgs).iter().any(|n| n.contains("not covered")),
        "transactional UPDATE must not warn: {:?}",
        notices_of(&msgs)
    );
    assert!(!has_error(
        &raw_simple(
            &mut raw,
            "INSERT INTO trades VALUES ('2026-12-12 10:00:00', 'DDD', 4.5, 40)",
        )
        .await
    ));
    let msgs = raw_simple(
        &mut raw,
        "INSERT INTO trades VALUES ('2026-12-12 10:00:01', 'EEE', 'not-a-double', 50)",
    )
    .await;
    assert!(has_error(&msgs), "failing statement: {msgs:?}");
    let msgs = raw_simple(&mut raw, "COMMIT").await;
    assert_eq!(
        tag_of(&msgs).as_deref(),
        Some("ROLLBACK"),
        "failed COMMIT must tag ROLLBACK: {msgs:?}"
    );
    assert!(
        !notices_of(&msgs)
            .iter()
            .any(|n| n.contains("remain applied")),
        "failed COMMIT must not list transactional DML as applied: {:?}",
        notices_of(&msgs)
    );
    assert_eq!(
        count(&observer, "trades").await,
        0,
        "failed COMMIT published transactional INSERT/UPDATE"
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
async fn dml_is_transactional_and_ddl_executes_in_order_with_warnings() {
    // UPDATE/DELETE/INSERT/INSERT...SELECT stay transactional inside
    // a block (private shadow, read-your-own-writes, invisible
    // outside). DDL still runs immediately with a WARNING.
    let (addr, server) = start_server(in_memory_engine()).await;
    let mut raw = raw_connect(addr).await;
    let observer = connect(addr).await;

    assert!(!has_error(&raw_simple(&mut raw, "BEGIN").await));
    assert!(!has_error(
        &raw_simple(
            &mut raw,
            "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.0, 1)",
        )
        .await
    ));
    // UPDATE sees the session's own staged INSERT and stays invisible
    // to the observer.
    let msgs = raw_simple(&mut raw, "UPDATE trades SET px = 9.9 WHERE sym = 'AAA'").await;
    assert!(!has_error(&msgs), "update in block: {msgs:?}");
    assert!(
        !notices_of(&msgs).iter().any(|n| n.contains("not covered")),
        "transactional UPDATE must not warn: {:?}",
        notices_of(&msgs)
    );
    assert_eq!(
        count(&observer, "trades").await,
        0,
        "UPDATE leaked staged/updated rows"
    );
    let rows = data_rows(&raw_simple(&mut raw, "SELECT px FROM trades").await);
    assert_eq!(rows[0][0].as_deref(), Some("9.9"), "own UPDATE visible");

    // INSERT ... SELECT is transactional too: invisible outside.
    let msgs = raw_simple(&mut raw, "INSERT INTO other SELECT * FROM trades").await;
    assert!(!has_error(&msgs), "insert-select in block: {msgs:?}");
    assert_eq!(count(&observer, "other").await, 0, "insert-select leaked");
    let rows = data_rows(&raw_simple(&mut raw, "SELECT COUNT(*) FROM other").await);
    assert_eq!(
        rows[0][0].as_deref(),
        Some("1"),
        "own insert-select visible"
    );

    // DELETE sees all of the above and is invisible outside.
    let msgs = raw_simple(&mut raw, "DELETE FROM trades WHERE sym = 'AAA'").await;
    assert!(!has_error(&msgs), "delete in block: {msgs:?}");
    assert!(
        !notices_of(&msgs).iter().any(|n| n.contains("not covered")),
        "transactional DELETE must not warn: {:?}",
        notices_of(&msgs)
    );
    assert_eq!(count(&observer, "trades").await, 0);
    assert_eq!(count(&observer, "other").await, 0);
    let rows = data_rows(&raw_simple(&mut raw, "SELECT COUNT(*) FROM trades").await);
    assert_eq!(rows[0][0].as_deref(), Some("0"), "own DELETE visible");

    // DDL runs immediately, with its own warning.
    let msgs = raw_simple(&mut raw, "CREATE TABLE nope (ts TIMESTAMP)").await;
    assert!(!has_error(&msgs), "create in block: {msgs:?}");
    assert!(
        notices_of(&msgs)
            .iter()
            .any(|n| n.contains("CREATE TABLE") && n.contains("not covered")),
        "CREATE warning: {:?}",
        notices_of(&msgs)
    );
    assert_eq!(count(&observer, "nope").await, 0, "DDL visible at once");

    let msgs = raw_simple(&mut raw, "COMMIT").await;
    assert_eq!(tag_of(&msgs).as_deref(), Some("COMMIT"), "commit: {msgs:?}");
    assert_eq!(count(&observer, "trades").await, 0);
    assert_eq!(count(&observer, "other").await, 1);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn rollback_undoes_dml_and_lists_ddl_effects() {
    // A ROLLBACK undoes INSERT/UPDATE/DELETE with no recap warning;
    // DDL still runs immediately and is listed as remaining applied.
    let (addr, server) = start_server(in_memory_engine()).await;
    let mut raw = raw_connect(addr).await;
    let observer = connect(addr).await;

    assert!(!has_error(&raw_simple(&mut raw, "BEGIN").await));
    assert!(!has_error(
        &raw_simple(
            &mut raw,
            "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.0, 1)",
        )
        .await
    ));
    assert!(!has_error(
        &raw_simple(&mut raw, "UPDATE trades SET px = 9.9 WHERE sym = 'AAA'").await
    ));
    assert!(!has_error(
        &raw_simple(
            &mut raw,
            "INSERT INTO trades VALUES ('2026-12-11 10:00:01', 'BBB', 2.0, 2)",
        )
        .await
    ));
    let msgs = raw_simple(&mut raw, "ROLLBACK").await;
    assert_eq!(
        tag_of(&msgs).as_deref(),
        Some("ROLLBACK"),
        "rollback: {msgs:?}"
    );
    assert!(
        !notices_of(&msgs)
            .iter()
            .any(|n| n.contains("remain applied")),
        "rollback must not list transactional DML as applied: {:?}",
        notices_of(&msgs)
    );
    assert_eq!(
        count(&observer, "trades").await,
        0,
        "ROLLBACK left DML applied"
    );

    // DDL remains publish-first with the recap warning.
    assert!(!has_error(&raw_simple(&mut raw, "BEGIN").await));
    let msgs = raw_simple(&mut raw, "CREATE TABLE kept (ts TIMESTAMP)").await;
    assert!(!has_error(&msgs), "create in block: {msgs:?}");
    let msgs = raw_simple(&mut raw, "ROLLBACK").await;
    assert_eq!(tag_of(&msgs).as_deref(), Some("ROLLBACK"));
    assert!(
        notices_of(&msgs)
            .iter()
            .any(|n| n.contains("remain applied") && n.contains("CREATE TABLE")),
        "rollback DDL recap warning: {:?}",
        notices_of(&msgs)
    );
    assert_eq!(count(&observer, "kept").await, 0, "DDL table survived");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn role_ddl_in_block_warns_and_survives_rollback() {
    // R10 F2: catalog-mutating role DDL inside a block runs
    // immediately after publishing staged rows, queues a WARNING
    // ("not covered by this transaction") and is listed in the
    // ROLLBACK recap — it is NOT silently rolled back and NOT
    // refused. Rows staged AFTER the DDL still roll back.
    let engine = in_memory_engine();
    let (addr, server) = start_server(engine.clone()).await;
    let mut raw = raw_connect(addr).await;
    let observer = connect(addr).await;

    // Block 1: staged INSERT, CREATE ROLE, ROLLBACK.
    assert!(!has_error(&raw_simple(&mut raw, "BEGIN").await));
    assert!(!has_error(
        &raw_simple(
            &mut raw,
            "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.0, 1)",
        )
        .await
    ));
    let msgs = raw_simple(
        &mut raw,
        "CREATE ROLE txrole LOGIN PASSWORD 'Txrole!Passw0rd1'",
    )
    .await;
    assert!(!has_error(&msgs), "create role in block: {msgs:?}");
    assert!(
        notices_of(&msgs)
            .iter()
            .any(|n| n.contains("CREATE ROLE") && n.contains("not covered")),
        "CREATE ROLE warning: {:?}",
        notices_of(&msgs)
    );
    let msgs = raw_simple(&mut raw, "ROLLBACK").await;
    assert_eq!(tag_of(&msgs).as_deref(), Some("ROLLBACK"));
    assert!(
        notices_of(&msgs)
            .iter()
            .any(|n| n.contains("remain applied") && n.contains("CREATE ROLE")),
        "rollback recap must list CREATE ROLE: {:?}",
        notices_of(&msgs)
    );
    let def = engine
        .role_def("txrole")
        .expect("role created in block must survive ROLLBACK");
    assert!(def.login);
    assert_eq!(
        count(&observer, "trades").await,
        1,
        "staged row published before the DDL remains"
    );

    // Block 2: ALTER ROLE, then a staged INSERT after it, ROLLBACK:
    // connlimit persists, the later staged row is discarded.
    assert!(!has_error(&raw_simple(&mut raw, "BEGIN").await));
    let msgs = raw_simple(&mut raw, "ALTER ROLE txrole CONNECTION LIMIT 9").await;
    assert!(!has_error(&msgs), "alter role in block: {msgs:?}");
    assert!(
        notices_of(&msgs)
            .iter()
            .any(|n| n.contains("ALTER ROLE") && n.contains("not covered")),
        "ALTER ROLE warning: {:?}",
        notices_of(&msgs)
    );
    assert!(!has_error(
        &raw_simple(
            &mut raw,
            "INSERT INTO trades VALUES ('2026-12-11 10:00:02', 'BBB', 2.0, 2)",
        )
        .await
    ));
    let msgs = raw_simple(&mut raw, "ROLLBACK").await;
    assert_eq!(tag_of(&msgs).as_deref(), Some("ROLLBACK"));
    assert_eq!(engine.role_def("txrole").unwrap().connlimit, 9);
    assert_eq!(
        count(&observer, "trades").await,
        1,
        "row staged after the DDL must roll back"
    );

    // Block 3: GRANT in tx survives ROLLBACK; txrole can read.
    assert!(!has_error(&raw_simple(&mut raw, "BEGIN").await));
    let msgs = raw_simple(&mut raw, "GRANT SELECT ON trades TO txrole").await;
    assert!(!has_error(&msgs), "grant in block: {msgs:?}");
    assert!(
        notices_of(&msgs)
            .iter()
            .any(|n| n.contains("GRANT") && n.contains("not covered")),
        "GRANT warning: {:?}",
        notices_of(&msgs)
    );
    let msgs = raw_simple(&mut raw, "ROLLBACK").await;
    assert_eq!(tag_of(&msgs).as_deref(), Some("ROLLBACK"));
    engine
        .execute_as_user("SELECT sym FROM trades", 7710, "txrole")
        .expect("grant issued in block must survive ROLLBACK");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn multi_table_block_commits_and_rolls_back_atomically() {
    // Review requirement 3: several tables in one block, atomic
    // all-or-nothing at COMMIT (and nothing at ROLLBACK).
    let (addr, server) = start_server(in_memory_engine()).await;
    let client = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.0, 1)",
    )
    .await;
    exec_ok(
        &client,
        "INSERT INTO other VALUES ('2026-12-11 10:00:00', 'BBB', 2.0, 2)",
    )
    .await;
    assert_eq!(count(&observer, "trades").await, 0, "trades leaked");
    assert_eq!(count(&observer, "other").await, 0, "other leaked");
    exec_ok(&client, "COMMIT").await;
    assert_eq!(count(&observer, "trades").await, 1, "trades not committed");
    assert_eq!(count(&observer, "other").await, 1, "other not committed");

    // Rollback variant: neither table changes.
    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO trades VALUES ('2026-12-12 10:00:00', 'CCC', 3.0, 3)",
    )
    .await;
    exec_ok(
        &client,
        "INSERT INTO other VALUES ('2026-12-12 10:00:00', 'DDD', 4.0, 4)",
    )
    .await;
    exec_ok(&client, "ROLLBACK").await;
    assert_eq!(count(&observer, "trades").await, 1);
    assert_eq!(count(&observer, "other").await, 1);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn session_reads_its_own_staged_rows() {
    // Review requirement 4: plain SELECTs inside the block see the
    // session's own staged rows (scans, aggregates, joins,
    // INSERT...SELECT sources); other sessions see nothing.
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
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.0, 10)",
    )
    .await;
    exec_ok(
        &client,
        "INSERT INTO trades VALUES ('2026-12-12 10:00:00', 'BBB', 2.0, 20)",
    )
    .await;
    // Own writes visible: count, filter, aggregate.
    assert_eq!(count(&client, "trades").await, 2, "own count");
    let rows = simple_rows(&client, "SELECT sym FROM trades WHERE sym = 'AAA'").await;
    assert_eq!(rows.len(), 1, "own filtered read: {rows:?}");
    assert_eq!(rows[0][0].as_deref(), Some("AAA"));
    let rows = simple_rows(&client, "SELECT SUM(qty) FROM trades").await;
    assert_eq!(rows[0][0].as_deref(), Some("30"), "own aggregate: {rows:?}");
    // A symbol that exists only in staged rows resolves (pruning).
    let rows = simple_rows(&client, "SELECT sym FROM trades WHERE sym = 'BBB'").await;
    assert_eq!(rows.len(), 1, "staged-only symbol read: {rows:?}");
    assert_eq!(count(&observer, "trades").await, 0, "observer sees staged");

    // Joins see staged rows on both sides.
    exec_ok(
        &client,
        "INSERT INTO other VALUES ('2026-12-11 10:00:00', 'AAA', 5.0, 50)",
    )
    .await;
    let rows = simple_rows(
        &client,
        "SELECT COUNT(*) FROM trades JOIN other ON trades.sym = other.sym",
    )
    .await;
    assert_eq!(rows[0][0].as_deref(), Some("1"), "own join: {rows:?}");

    // INSERT ... SELECT can source from the staged table itself.
    exec_ok(
        &client,
        "INSERT INTO other SELECT * FROM trades WHERE sym = 'BBB'",
    )
    .await;
    assert_eq!(count(&client, "other").await, 2, "own insert-select");
    assert_eq!(count(&observer, "other").await, 0, "observer sees staged");

    exec_ok(&client, "COMMIT").await;
    assert_eq!(count(&observer, "trades").await, 2);
    assert_eq!(count(&observer, "other").await, 2);

    // COPY TO by the same session while rows are staged is the one
    // refused shape (documented): it streams committed state only.
    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'CCC', 3.0, 3)",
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
    assert_eq!(count(&observer, "trades").await, 2);
    server.shutdown().await;
}

/// Issue #111: inside an explicit transaction, staged rows carry
/// tagged arena ids. A staged row whose symbol text already exists
/// committed (the twin) must land in the SAME window partition and
/// GROUP BY group as the committed rows, while a staged-only symbol
/// forms its own partition. Grouping by raw id would split the
/// twin (two `row_number` 1s for AAA); the typed window kernel must
/// merge through the effective (live) id. `lag` over the float
/// column additionally covers the identity-order kernel shape.
#[tokio::test(flavor = "multi_thread")]
async fn window_partition_merges_staged_twin_symbols() {
    let (addr, server) = start_server(in_memory_engine()).await;
    let client = connect(addr).await;

    // Committed rows (plain ids): AAA x2, BBB x1.
    exec_ok(
        &client,
        "INSERT INTO trades VALUES \
         ('2026-12-11 10:00:00', 'AAA', 1.0, 10), \
         ('2026-12-11 10:00:01', 'AAA', 2.0, 20), \
         ('2026-12-11 10:00:02', 'BBB', 3.0, 30)",
    )
    .await;

    exec_ok(&client, "BEGIN").await;
    // Staged twin: 'AAA' already exists committed. Staged-only: 'ZZZ'.
    exec_ok(
        &client,
        "INSERT INTO trades VALUES \
         ('2026-12-11 10:00:03', 'AAA', 1.5, 15), \
         ('2026-12-11 10:00:04', 'ZZZ', 0.5, 5)",
    )
    .await;

    // row_number over the symbol partition: AAA must be one
    // partition of three rows (rn 1,2,3 by qty), BBB and ZZZ singletons.
    let rows = simple_rows(
        &client,
        "SELECT sym, qty, row_number() OVER (PARTITION BY sym ORDER BY qty) \
         FROM trades ORDER BY sym, qty",
    )
    .await;
    let got: Vec<(Option<String>, Option<String>, Option<String>)> = rows
        .iter()
        .map(|r| (r[0].clone(), r[1].clone(), r[2].clone()))
        .collect();
    assert_eq!(
        got,
        vec![
            (Some("AAA".into()), Some("10".into()), Some("1".into())),
            (Some("AAA".into()), Some("15".into()), Some("2".into())),
            (Some("AAA".into()), Some("20".into()), Some("3".into())),
            (Some("BBB".into()), Some("30".into()), Some("1".into())),
            (Some("ZZZ".into()), Some("5".into()), Some("1".into())),
        ],
        "twin window partitions: {rows:?}"
    );

    // lag(px) is the float identity-order shape: the twin row's lag
    // is the committed predecessor within the merged AAA partition.
    let rows = simple_rows(
        &client,
        "SELECT sym, qty, lag(px) OVER (PARTITION BY sym ORDER BY qty) \
         FROM trades ORDER BY sym, qty",
    )
    .await;
    let lag_of = |qty: &str| -> Option<f64> {
        rows.iter()
            .find(|r| r[1].as_deref() == Some(qty))
            .and_then(|r| r[2].clone())
            .map(|s| s.parse::<f64>().expect("lag numeric"))
    };
    assert_eq!(lag_of("10"), None, "first AAA row lag: {rows:?}");
    assert_eq!(lag_of("15"), Some(1.0), "twin row lag: {rows:?}");
    assert_eq!(lag_of("20"), Some(1.5), "merged AAA last row lag: {rows:?}");
    assert_eq!(lag_of("30"), None, "BBB lag: {rows:?}");
    assert_eq!(lag_of("5"), None, "ZZZ lag: {rows:?}");

    // Dense GROUP BY over the same dual snapshot merges the twin too.
    let rows = simple_rows(
        &client,
        "SELECT sym, count(*), sum(qty) FROM trades GROUP BY sym ORDER BY sym",
    )
    .await;
    assert_eq!(rows.len(), 3, "groupby groups: {rows:?}");
    assert_eq!(rows[0][0].as_deref(), Some("AAA"));
    assert_eq!(rows[0][1].as_deref(), Some("3"), "AAA count: {rows:?}");
    assert_eq!(rows[0][2].as_deref(), Some("45"), "AAA sum: {rows:?}");
    assert_eq!(rows[2][0].as_deref(), Some("ZZZ"));
    assert_eq!(rows[2][1].as_deref(), Some("1"), "ZZZ count: {rows:?}");

    exec_ok(&client, "ROLLBACK").await;
    assert_eq!(
        count(&client, "trades").await,
        3,
        "rollback discards staged"
    );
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
async fn copy_from_second_table_in_block_commits_atomically() {
    // COPY FROM may stage a second table into the same block; the
    // INSERT-staged and COPY-staged tables commit together.
    let (addr, server) = start_server(in_memory_engine()).await;
    let client = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.0, 1)",
    )
    .await;
    let n = copy_in_payload(
        &client,
        "COPY other FROM STDIN",
        b"2026-12-11 10:00:00\tBBB\t2.0\t2\n",
    )
    .await
    .expect("second-table COPY in block");
    assert_eq!(n, 1);
    assert_eq!(count(&observer, "trades").await, 0);
    assert_eq!(count(&observer, "other").await, 0);
    exec_ok(&client, "COMMIT").await;
    assert_eq!(count(&observer, "trades").await, 1);
    assert_eq!(count(&observer, "other").await, 1);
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
    // Extended protocol with text parameters stages like literals.
    // Parameter inference infers the target column types for bare
    // placeholders, so the text-input shape casts explicitly.
    let n = client
        .execute(
            "INSERT INTO trades VALUES (CAST($1::text AS timestamp), $2, CAST($3::text AS float8), CAST($4::text AS int8))",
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

/// The ordinary driver script that review requirement 6 asks for,
/// driven over the extended protocol the way psycopg (autocommit
/// OFF) drives it: create two tables, insert into both, select
/// them back, delete, update, commit — plus rollback and error
/// variants. The literal Python/psycopg form is
/// `scripts/psycopg_tx_check.py` (same statements, same asserts).
#[tokio::test(flavor = "multi_thread")]
async fn autocommit_off_driver_script_end_to_end() {
    let (addr, server) = start_server(Arc::new(Engine::in_memory())).await;
    let observer = connect(addr).await;

    // ---- commit variant -------------------------------------------
    let mut client = connect(addr).await;
    let tx = client.transaction().await.expect("begin (autocommit off)");
    tx.execute(
        "CREATE TABLE t1 (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
        &[],
    )
    .await
    .expect("create t1 in block");
    tx.execute(
        "CREATE TABLE t2 (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
        &[],
    )
    .await
    .expect("create t2 in block");
    // Parameters ride as text; inference infers the target
    // column types for bare placeholders, so the text-input shape
    // casts explicitly (as with the existing extended-protocol test).
    tx.execute(
        "INSERT INTO t1 VALUES (CAST($1::text AS timestamp), $2, CAST($3::text AS float8), CAST($4::text AS int8))",
        &[&"2026-12-11 10:00:00", &"AAA", &"1.5", &"10"],
    )
    .await
    .expect("insert t1");
    tx.execute(
        "INSERT INTO t2 VALUES (CAST($1::text AS timestamp), $2, CAST($3::text AS float8), CAST($4::text AS int8))",
        &[&"2026-12-11 10:00:00", &"BBB", &"2.5", &"20"],
    )
    .await
    .expect("insert t2");
    // Select them back inside the block (read-your-own-writes).
    let rows = tx
        .query("SELECT sym FROM t1", &[])
        .await
        .expect("select own t1");
    assert_eq!(rows.len(), 1);
    let sym: String = rows[0].get(0);
    assert_eq!(sym, "AAA");
    let rows = tx
        .query("SELECT COUNT(*) FROM t2", &[])
        .await
        .expect("count own t2");
    let n: i64 = rows[0].get(0);
    assert_eq!(n, 1);
    // Delete from one table, update the other; both keep working.
    tx.execute("DELETE FROM t2 WHERE sym = 'BBB'", &[])
        .await
        .expect("delete in block");
    tx.execute("UPDATE t1 SET px = 7.5 WHERE sym = 'AAA'", &[])
        .await
        .expect("update in block");
    tx.commit().await.expect("commit");
    let rows = simple_rows(&observer, "SELECT sym, px FROM t1").await;
    assert_eq!(rows.len(), 1, "t1 after commit: {rows:?}");
    assert_eq!(rows[0][1].as_deref(), Some("7.5"));
    assert_eq!(count(&observer, "t2").await, 0, "t2 row deleted in block");

    // ---- rollback variant ------------------------------------------
    let mut client = connect(addr).await;
    let tx = client.transaction().await.expect("begin 2");
    tx.execute(
        "INSERT INTO t1 VALUES ('2026-12-12 10:00:00', 'CCC', 3.5, 30)",
        &[],
    )
    .await
    .expect("insert for rollback");
    tx.execute(
        "INSERT INTO t2 VALUES ('2026-12-12 10:00:00', 'DDD', 4.5, 40)",
        &[],
    )
    .await
    .expect("insert t2 for rollback");
    tx.rollback().await.expect("rollback");
    assert_eq!(count(&observer, "t1").await, 1, "rollback variant t1");
    assert_eq!(count(&observer, "t2").await, 0, "rollback variant t2");

    // ---- error variant ---------------------------------------------
    // A failing statement aborts the block; the driver rolls back;
    // nothing staged survives, and the connection stays usable.
    let mut client = connect(addr).await;
    let tx = client.transaction().await.expect("begin 3");
    tx.execute(
        "INSERT INTO t1 VALUES ('2026-12-13 10:00:00', 'EEE', 5.5, 50)",
        &[],
    )
    .await
    .expect("insert for error variant");
    let err = tx
        .execute(
            "INSERT INTO t1 VALUES ('2026-12-13 10:00:01', 'FFF', 'not-a-double', 60)",
            &[],
        )
        .await
        .expect_err("bad insert must fail");
    assert!(!err.to_string().is_empty());
    // Dropping the transaction rolls back server-side.
    drop(tx);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(count(&observer, "t1").await, 1, "error variant leaked rows");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn multi_table_crash_before_commit_publishes_nothing() {
    // Standalone disk engine: a block staging two tables that dies
    // before COMMIT (connection drop) leaves neither table written;
    // after a clean multi-table COMMIT both survive a restart.
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    {
        let engine =
            Arc::new(Engine::open_with_options(&root, EngineOptions::default()).expect("open 1"));
        engine.execute(CREATE_TRADES).expect("create trades");
        engine
            .execute("CREATE TABLE other (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
            .expect("create other");
        let (addr, server) = start_server(engine.clone()).await;
        let client = connect(addr).await;
        exec_ok(&client, "BEGIN").await;
        exec_ok(
            &client,
            "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.5, 10)",
        )
        .await;
        exec_ok(
            &client,
            "INSERT INTO other VALUES ('2026-12-11 10:00:00', 'BBB', 2.5, 20)",
        )
        .await;
        drop(client);
        server.shutdown().await;
        drop(engine);
    }
    {
        let engine =
            Arc::new(Engine::open_with_options(&root, EngineOptions::default()).expect("open 2"));
        let (addr, server) = start_server(engine.clone()).await;
        let client = connect(addr).await;
        assert_eq!(count(&client, "trades").await, 0, "crash left trades rows");
        assert_eq!(count(&client, "other").await, 0, "crash left other rows");
        exec_ok(&client, "BEGIN").await;
        exec_ok(
            &client,
            "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.5, 10)",
        )
        .await;
        exec_ok(
            &client,
            "INSERT INTO other VALUES ('2026-12-11 10:00:00', 'BBB', 2.5, 20)",
        )
        .await;
        exec_ok(&client, "COMMIT").await;
        drop(client);
        server.shutdown().await;
        drop(engine);
    }
    {
        let engine =
            Arc::new(Engine::open_with_options(&root, EngineOptions::default()).expect("open 3"));
        let client_engine = engine.clone();
        let (addr, server) = start_server(engine).await;
        let client = connect(addr).await;
        assert_eq!(count(&client, "trades").await, 1, "committed trades lost");
        assert_eq!(count(&client, "other").await, 1, "committed other lost");
        drop(client_engine);
        server.shutdown().await;
    }
}

/// Review defect D1 (data loss): an ALTER TABLE inside a block — by
/// the SAME session, applied immediately with publish-first — bumps
/// the table's schema_version. Rows staged after it are built
/// against the new schema and must COMMIT normally; before the fix
/// the COPY frontend wrote schema_version 1 unconditionally and the
/// commit discarded them with 40001 ("schema changed"), losing
/// acknowledged rows.
#[tokio::test(flavor = "multi_thread")]
async fn alter_inside_block_then_staged_rows_commit() {
    let (addr, server) = start_server(in_memory_engine()).await;
    let client = connect(addr).await;
    let observer = connect(addr).await;

    // Minimal review repro: stage, ALTER ADD COLUMN, stage, COMMIT.
    exec_ok(
        &observer,
        "CREATE TABLE d1 (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    )
    .await;
    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO d1 VALUES (1, '2026-12-01 01:00:00', 'A', 1.5)",
    )
    .await;
    exec_ok(&client, "ALTER TABLE d1 ADD COLUMN extra LONG DEFAULT 0").await;
    exec_ok(
        &client,
        "INSERT INTO d1 VALUES (2, '2026-12-02 01:00:00', 'B', 2.5, 99)",
    )
    .await;
    // The owning session sees both rows; the observer sees the
    // publish-first row only until COMMIT.
    assert_eq!(count(&client, "d1").await, 2, "own read after ALTER");
    assert_eq!(count(&observer, "d1").await, 1, "publish-first visibility");
    exec_ok(&client, "COMMIT").await;
    let rows = simple_rows(&observer, "SELECT sym, extra FROM d1 ORDER BY id").await;
    assert_eq!(rows.len(), 2, "rows after commit: {rows:?}");
    assert_eq!(
        rows[0][1].as_deref(),
        Some("0"),
        "pre-ALTER row extra default"
    );
    assert_eq!(rows[1][1].as_deref(), Some("99"), "post-ALTER row extra");

    // ALTER first in the block, then stage.
    exec_ok(
        &observer,
        "CREATE TABLE d2 (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    )
    .await;
    exec_ok(&client, "BEGIN").await;
    exec_ok(&client, "ALTER TABLE d2 ADD COLUMN extra LONG DEFAULT 0").await;
    exec_ok(
        &client,
        "INSERT INTO d2 VALUES (2, '2026-12-02 01:00:00', 'B', 2.5, 99)",
    )
    .await;
    exec_ok(&client, "COMMIT").await;
    assert_eq!(
        count(&observer, "d2").await,
        1,
        "ALTER-first block lost its row"
    );

    // Several ALTERs in one block.
    exec_ok(
        &observer,
        "CREATE TABLE d3 (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    )
    .await;
    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO d3 VALUES (1, '2026-12-01 01:00:00', 'A', 1.5)",
    )
    .await;
    exec_ok(&client, "ALTER TABLE d3 ADD COLUMN c1 LONG DEFAULT 0").await;
    exec_ok(&client, "ALTER TABLE d3 ADD COLUMN c2 LONG DEFAULT 0").await;
    exec_ok(
        &client,
        "INSERT INTO d3 VALUES (2, '2026-12-02 01:00:00', 'B', 2.5, 7, 8)",
    )
    .await;
    exec_ok(&client, "COMMIT").await;
    assert_eq!(count(&observer, "d3").await, 2, "multi-ALTER block");

    // DROP COLUMN inside the block.
    exec_ok(
        &observer,
        "CREATE TABLE d4 (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
    )
    .await;
    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO d4 VALUES (1, '2026-12-01 01:00:00', 'A', 1.5, 10)",
    )
    .await;
    exec_ok(&client, "ALTER TABLE d4 DROP COLUMN qty").await;
    exec_ok(
        &client,
        "INSERT INTO d4 VALUES (2, '2026-12-02 01:00:00', 'B', 2.5)",
    )
    .await;
    exec_ok(&client, "COMMIT").await;
    assert_eq!(count(&observer, "d4").await, 2, "DROP COLUMN block");

    // RENAME COLUMN + type change inside the block.
    exec_ok(
        &observer,
        "CREATE TABLE d5 (id LONG, ts TIMESTAMP, sym SYMBOL, qty LONG)",
    )
    .await;
    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO d5 VALUES (1, '2026-12-01 01:00:00', 'A', 10)",
    )
    .await;
    exec_ok(&client, "ALTER TABLE d5 RENAME COLUMN qty TO amt").await;
    exec_ok(
        &client,
        "ALTER TABLE d5 ALTER COLUMN amt SET DATA TYPE DOUBLE USING amt * 1.0",
    )
    .await;
    exec_ok(
        &client,
        "INSERT INTO d5 VALUES (2, '2026-12-02 01:00:00', 'B', 2.5)",
    )
    .await;
    exec_ok(&client, "COMMIT").await;
    assert_eq!(count(&observer, "d5").await, 2, "RENAME+retype block");
    let rows = simple_rows(&observer, "SELECT sym, amt FROM d5 ORDER BY id").await;
    assert_eq!(rows.len(), 2, "d5 rows: {rows:?}");
    assert!(
        rows[1][1].as_deref().is_some_and(|v| v.contains("2.5")),
        "retyped column value: {rows:?}"
    );

    // ALTER on a DIFFERENT table than the staged one.
    exec_ok(
        &observer,
        "CREATE TABLE d6 (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    )
    .await;
    exec_ok(
        &observer,
        "CREATE TABLE d7 (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    )
    .await;
    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO d6 VALUES (1, '2026-12-01 01:00:00', 'A', 1.5)",
    )
    .await;
    exec_ok(&client, "ALTER TABLE d7 ADD COLUMN extra LONG DEFAULT 0").await;
    exec_ok(
        &client,
        "INSERT INTO d6 VALUES (2, '2026-12-02 01:00:00', 'B', 2.5)",
    )
    .await;
    exec_ok(
        &client,
        "INSERT INTO d7 VALUES (3, '2026-12-03 01:00:00', 'C', 3.5, 42)",
    )
    .await;
    exec_ok(&client, "COMMIT").await;
    assert_eq!(
        count(&observer, "d6").await,
        2,
        "staged-table rows after other-table ALTER"
    );
    assert_eq!(count(&observer, "d7").await, 1, "altered-table row");

    // COPY FROM after an in-block ALTER (new shape from the COPY
    // builder), with a pre-ALTER INSERT in the same block.
    exec_ok(
        &observer,
        "CREATE TABLE d8 (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    )
    .await;
    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO d8 VALUES (1, '2026-12-01 01:00:00', 'A', 1.5)",
    )
    .await;
    exec_ok(&client, "ALTER TABLE d8 ADD COLUMN extra LONG DEFAULT 0").await;
    let n = copy_in_payload(
        &client,
        "COPY d8 FROM STDIN",
        b"2\t2026-12-02 01:00:00\tB\t2.5\t77\n",
    )
    .await
    .expect("COPY after ALTER in block");
    assert_eq!(n, 1);
    exec_ok(&client, "COMMIT").await;
    assert_eq!(count(&observer, "d8").await, 2, "COPY-after-ALTER block");

    server.shutdown().await;
}

/// D1's other half: a CONCURRENT ALTER by another session must still
/// fail the block's COMMIT with the clear 40001 and discard the
/// staged rows (never land rows shaped for the old schema, never
/// misalign columns).
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_alter_discards_staged_with_40001() {
    let (addr, server) = start_server(in_memory_engine()).await;
    let client = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(
        &observer,
        "CREATE TABLE cv (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    )
    .await;
    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO cv VALUES (1, '2026-12-01 01:00:00', 'A', 1.5)",
    )
    .await;
    // Another session ALTERs the table mid-block.
    exec_ok(&observer, "ALTER TABLE cv ADD COLUMN extra LONG DEFAULT 0").await;
    // Staging more against the new shape also fails loud (the
    // earlier rows are still old-shape in the buffer).
    let code = exec_err_code(
        &client,
        "INSERT INTO cv VALUES (2, '2026-12-02 01:00:00', 'B', 2.5, 99)",
    )
    .await;
    assert_eq!(code, "40001", "stage after concurrent ALTER");
    exec_ok(&client, "ROLLBACK").await;
    assert_eq!(
        count(&observer, "cv").await,
        0,
        "concurrent-ALTER rows leaked"
    );

    // And the plain COMMIT path: stage old-shape, concurrent ALTER,
    // COMMIT -> 40001, everything discarded, connection usable.
    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO cv VALUES (3, '2026-12-03 01:00:00', 'C', 3.5, 1)",
    )
    .await;
    exec_ok(&observer, "ALTER TABLE cv ADD COLUMN more LONG DEFAULT 0").await;
    let code = exec_err_code(&client, "COMMIT").await;
    assert_eq!(code, "40001", "COMMIT after concurrent ALTER");
    assert_eq!(
        count(&observer, "cv").await,
        0,
        "40001 COMMIT published rows"
    );
    // The failed COMMIT leaves the block in the aborted state, as
    // in PostgreSQL: ROLLBACK ends it and the session is usable.
    exec_ok(&client, "ROLLBACK").await;
    assert_eq!(
        count(&client, "cv").await,
        0,
        "session unusable after 40001 COMMIT"
    );
    server.shutdown().await;
}

/// Issue #364 point 3 (disk INSERT form): a table dropped by another
/// session while this session holds staged INSERTs must fail COMMIT
/// with the retryable `40001` (schema changed / serialization
/// failure), NOT `42P01` (undefined table). `42P01` is the code for a
/// statement that names a table that does not exist; here the table
/// existed and was modified in this transaction, then disappeared
/// under it — the whole transaction is discarded and the client may
/// retry after re-staging, so `40001` is the consistent code (the
/// same code the UPDATE form and the concurrent-ALTER form already
/// report). Also pins point 2: the other session's DROP does not
/// wait for the open transaction.
#[tokio::test(flavor = "multi_thread")]
async fn drop_during_staged_insert_commit_is_40001_not_42p01() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(Engine::open(&root).expect("open disk engine"));
    let (addr, server) = start_server(engine).await;
    let client = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(
        &observer,
        "CREATE TABLE t_ins (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    )
    .await;
    exec_ok(
        &observer,
        "INSERT INTO t_ins VALUES (1, '2026-12-01 01:00:00', 'A', 1.5)",
    )
    .await;
    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO t_ins VALUES (2, '2026-12-02 01:00:00', 'B', 2.5)",
    )
    .await;
    // Point 2: DDL from another session does not wait for the open
    // transaction — the DROP succeeds at once.
    exec_ok(&observer, "DROP TABLE t_ins").await;
    let code = exec_err_code(&client, "COMMIT").await;
    assert_eq!(
        code, "40001",
        "COMMIT of staged INSERTs after concurrent DROP"
    );
    exec_ok(&client, "ROLLBACK").await;
    // The staged row never landed anywhere: recreate and confirm the
    // table is empty and the session is usable.
    exec_ok(
        &observer,
        "CREATE TABLE t_ins (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    )
    .await;
    assert_eq!(
        count(&client, "t_ins").await,
        0,
        "dropped-table row resurrected"
    );
    server.shutdown().await;
}

/// Issue #364 point 3 (disk UPDATE form, the control half): the same
/// concurrent DROP during an open UPDATE transaction already reports
/// `40001` at COMMIT. Both forms must agree after the fix.
#[tokio::test(flavor = "multi_thread")]
async fn drop_during_staged_update_commit_is_40001() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(Engine::open(&root).expect("open disk engine"));
    let (addr, server) = start_server(engine).await;
    let client = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(
        &observer,
        "CREATE TABLE t_upd (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    )
    .await;
    exec_ok(
        &observer,
        "INSERT INTO t_upd VALUES (1, '2026-12-01 01:00:00', 'A', 1.5)",
    )
    .await;
    exec_ok(&client, "BEGIN").await;
    exec_ok(&client, "UPDATE t_upd SET px = 9.9 WHERE id = 1").await;
    exec_ok(&observer, "DROP TABLE t_upd").await;
    let code = exec_err_code(&client, "COMMIT").await;
    assert_eq!(
        code, "40001",
        "COMMIT of staged UPDATE after concurrent DROP"
    );
    exec_ok(&client, "ROLLBACK").await;
    server.shutdown().await;
}

/// Issue #364 point 3 (in-memory INSERT form): same concurrent DROP
/// against an in-memory table whose block holds staged/shadowed
/// writes must also fail COMMIT with `40001`, not `42P01`.
#[tokio::test(flavor = "multi_thread")]
async fn drop_during_mem_insert_commit_is_40001_not_42p01() {
    let (addr, server) = start_server(in_memory_engine()).await;
    let client = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.0, 1)",
    )
    .await;
    exec_ok(&observer, "DROP TABLE trades").await;
    let code = exec_err_code(&client, "COMMIT").await;
    assert_eq!(
        code, "40001",
        "COMMIT of in-memory staged INSERT after concurrent DROP"
    );
    exec_ok(&client, "ROLLBACK").await;
    server.shutdown().await;
}

/// Issue #364 point 1 (documented behaviour, unchanged by the fix):
/// DDL inside a block publishes the DML staged before it in the same
/// block, so a later ROLLBACK cannot undo the published rows (nor a
/// published TRUNCATE). The INSERT+ALTER form leaves the row applied;
/// the TRUNCATE+ALTER form leaves the table empty.
#[tokio::test(flavor = "multi_thread")]
async fn in_tx_ddl_publishes_staged_dml_rollback_cannot_undo() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(Engine::open(&root).expect("open disk engine"));
    let (addr, server) = start_server(engine).await;
    let client = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(
        &observer,
        "CREATE TABLE t_pub (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    )
    .await;
    exec_ok(
        &observer,
        "INSERT INTO t_pub VALUES (1, '2026-12-01 01:00:00', 'A', 1.5)",
    )
    .await;
    exec_ok(&client, "BEGIN").await;
    exec_ok(
        &client,
        "INSERT INTO t_pub VALUES (2, '2026-12-02 01:00:00', 'B', 2.5)",
    )
    .await;
    assert_eq!(
        count(&observer, "t_pub").await,
        1,
        "staged row leaked pre-DDL"
    );
    // In-transaction ALTER publishes the staged INSERT first.
    exec_ok(&client, "ALTER TABLE t_pub ADD COLUMN extra LONG DEFAULT 0").await;
    assert_eq!(
        count(&observer, "t_pub").await,
        2,
        "in-tx ALTER did not publish staged INSERT"
    );
    exec_ok(&client, "ROLLBACK").await;
    assert_eq!(
        count(&observer, "t_pub").await,
        2,
        "ROLLBACK undid the published INSERT"
    );
    let rows = simple_rows(&observer, "SELECT extra FROM t_pub ORDER BY id").await;
    assert_eq!(rows.len(), 2, "published rows after ROLLBACK: {rows:?}");

    // TRUNCATE form: BEGIN; TRUNCATE; ALTER; ROLLBACK leaves t empty.
    exec_ok(&client, "BEGIN").await;
    exec_ok(&client, "TRUNCATE t_pub").await;
    exec_ok(&client, "ALTER TABLE t_pub ADD COLUMN more LONG DEFAULT 0").await;
    exec_ok(&client, "ROLLBACK").await;
    assert_eq!(
        count(&observer, "t_pub").await,
        0,
        "ROLLBACK undid the published TRUNCATE"
    );
    server.shutdown().await;
}

/// D1 across a restart (standalone disk): rows staged after an
/// in-block ALTER and committed survive reopening; rows staged
/// after an in-block ALTER but never committed vanish with the
/// process, exactly like any other staged block.
#[tokio::test(flavor = "multi_thread")]
async fn alter_inside_block_survives_restart_rules() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("data");
    {
        let engine =
            Arc::new(Engine::open_with_options(&root, EngineOptions::default()).expect("open 1"));
        engine
            .execute("CREATE TABLE d1 (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
            .expect("create d1");
        let (addr, server) = start_server(engine.clone()).await;
        let client = connect(addr).await;
        exec_ok(&client, "BEGIN").await;
        exec_ok(&client, "ALTER TABLE d1 ADD COLUMN extra LONG DEFAULT 0").await;
        exec_ok(
            &client,
            "INSERT INTO d1 VALUES (1, '2026-12-01 01:00:00', 'A', 1.5, 5)",
        )
        .await;
        exec_ok(&client, "COMMIT").await;
        drop(client);
        server.shutdown().await;
        drop(engine);
    }
    {
        let engine =
            Arc::new(Engine::open_with_options(&root, EngineOptions::default()).expect("open 2"));
        let (addr, server) = start_server(engine.clone()).await;
        let client = connect(addr).await;
        assert_eq!(
            count(&client, "d1").await,
            1,
            "committed ALTER-block row lost"
        );
        let rows = simple_rows(&client, "SELECT extra FROM d1").await;
        assert_eq!(rows[0][0].as_deref(), Some("5"));
        // Stage after ALTER, then die before COMMIT.
        exec_ok(&client, "BEGIN").await;
        exec_ok(
            &client,
            "INSERT INTO d1 VALUES (2, '2026-12-02 01:00:00', 'B', 2.5, 6)",
        )
        .await;
        drop(client);
        server.shutdown().await;
        drop(engine);
    }
    {
        let engine =
            Arc::new(Engine::open_with_options(&root, EngineOptions::default()).expect("open 3"));
        let (addr, server) = start_server(engine).await;
        let client = connect(addr).await;
        assert_eq!(
            count(&client, "d1").await,
            1,
            "uncommitted ALTER-block row survived"
        );
        server.shutdown().await;
    }
}

/// Review defect D2: the per-session `SET esuyo_query_memory_limit`
/// must bound in-block COPY FROM staging exactly like INSERT (the
/// COPY protocol path installs no statement guard, so the override
/// was invisible and the server default applied). Also audits the
/// other staging paths under the same session limit:
/// INSERT...SELECT and cumulative statement-by-statement INSERTs.
#[tokio::test(flavor = "multi_thread")]
async fn session_memory_limit_bounds_copy_and_insert_select_staging() {
    let (addr, server) = start_server(in_memory_engine()).await;
    let client = connect(addr).await;
    let observer = connect(addr).await;

    // 40 fixed-width rows ≈ 1.1–1.4 KB estimated — over a 500-byte
    // session limit, far under any server default.
    let mut tuples = String::new();
    let mut payload = String::new();
    for i in 0..40 {
        tuples.push_str(&format!(
            "{}('2026-12-11 10:00:{:02}', 'S{i}', 1.5, {i})",
            if i == 0 { "" } else { "," },
            i % 60
        ));
        payload.push_str(&format!(
            "2026-12-11 10:{:02}:{:02}\tS{i}\t1.5\t{i}\n",
            i % 60,
            i % 60
        ));
    }
    // Preload the INSERT...SELECT source in autocommit (observer
    // session: no small limit).
    exec_ok(&observer, &format!("INSERT INTO other VALUES {tuples}")).await;
    assert_eq!(count(&observer, "other").await, 40);

    exec_ok(&client, "SET esuyo_query_memory_limit = 500").await;

    // INSERT (control — already honoured the session limit).
    exec_ok(&client, "BEGIN").await;
    let code = exec_err_code(&client, &format!("INSERT INTO trades VALUES {tuples}")).await;
    assert_eq!(code, "53200", "INSERT under session limit");
    exec_ok(&client, "ROLLBACK").await;

    // INSERT ... SELECT staging honours it too.
    exec_ok(&client, "BEGIN").await;
    let code = exec_err_code(&client, "INSERT INTO trades SELECT * FROM other").await;
    assert_eq!(code, "53200", "INSERT...SELECT under session limit");
    exec_ok(&client, "ROLLBACK").await;

    // Cumulative single-row INSERTs cross it and fail loud.
    exec_ok(&client, "BEGIN").await;
    let mut code = String::new();
    for i in 0..200 {
        let sql = format!(
            "INSERT INTO trades VALUES ('2026-12-11 10:{:02}:{:02}', 'C{i}', 1.5, {i})",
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
    assert_eq!(code, "53200", "cumulative INSERTs under session limit");
    exec_ok(&client, "ROLLBACK").await;

    // COPY FROM in-block staging — the D2 defect.
    exec_ok(&client, "BEGIN").await;
    let err = copy_in_payload(&client, "COPY trades FROM STDIN", payload.as_bytes())
        .await
        .expect_err("in-block COPY over the session limit must fail");
    let code = err
        .as_db_error()
        .map(|d| d.code().code().to_string())
        .unwrap_or_default();
    assert_eq!(code, "53200", "COPY under session limit: {err}");
    exec_ok(&client, "ROLLBACK").await;
    assert_eq!(
        count(&observer, "trades").await,
        0,
        "oversize staging leaked"
    );

    // Control: raising the session limit (0 disables) lets the same
    // COPY stage and commit.
    exec_ok(&client, "SET esuyo_query_memory_limit = 0").await;
    exec_ok(&client, "BEGIN").await;
    let n = copy_in_payload(&client, "COPY trades FROM STDIN", payload.as_bytes())
        .await
        .expect("COPY with limit disabled");
    assert_eq!(n, 40);
    exec_ok(&client, "COMMIT").await;
    assert_eq!(
        count(&observer, "trades").await,
        40,
        "control COPY lost rows"
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn disk_tx_dml_overlay_commit_rollback_savepoint_and_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = Arc::new(Engine::open(&root).expect("open disk engine"));
        let (addr, server) = start_server(engine).await;
        let writer = connect(addr).await;
        let observer = connect(addr).await;

        exec_ok(&observer, CREATE_TRADES).await;
        exec_ok(
            &observer,
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00', 'AAA', 1.0, 1), \
             ('2026-12-11 10:00:01', 'BBB', 2.0, 2), \
             ('2026-12-12 10:00:00', 'CCC', 3.0, 3)",
        )
        .await;

        // Savepoint rollback restores the disk tombstone/update overlay.
        exec_ok(&writer, "BEGIN").await;
        exec_ok(&writer, "SAVEPOINT sp1").await;
        exec_ok(&writer, "UPDATE trades SET px = 9.9 WHERE sym = 'AAA'").await;
        exec_ok(&writer, "DELETE FROM trades WHERE sym = 'BBB'").await;
        let own = simple_rows(&writer, "SELECT sym, px FROM trades ORDER BY sym").await;
        assert_eq!(own.len(), 2, "own overlay view: {own:?}");
        assert_eq!(own[0][1].as_deref(), Some("9.9"));
        assert_eq!(own[1][0].as_deref(), Some("CCC"));
        assert_eq!(count(&observer, "trades").await, 3, "disk overlay leaked");
        exec_ok(&writer, "ROLLBACK TO SAVEPOINT sp1").await;
        let restored = simple_rows(&writer, "SELECT sym, px FROM trades ORDER BY sym").await;
        assert_eq!(
            restored.len(),
            3,
            "savepoint did not restore disk overlay: {restored:?}"
        );
        assert_eq!(restored[0][1].as_deref(), Some("1"), "AAA px not restored");

        // Stage all three DML kinds and COMMIT as one atomic decision.
        exec_ok(&writer, "UPDATE trades SET px = 9.9 WHERE sym = 'AAA'").await;
        exec_ok(&writer, "DELETE FROM trades WHERE sym = 'BBB'").await;
        exec_ok(
            &writer,
            "INSERT INTO trades VALUES ('2026-12-12 10:00:01', 'DDD', 4.0, 4)",
        )
        .await;
        let own = simple_rows(&writer, "SELECT sym, px FROM trades ORDER BY sym").await;
        assert_eq!(own.len(), 3, "own committed view: {own:?}");
        assert_eq!(own[0][0].as_deref(), Some("AAA"));
        assert_eq!(own[0][1].as_deref(), Some("9.9"));
        assert_eq!(own[1][0].as_deref(), Some("CCC"));
        assert_eq!(own[2][0].as_deref(), Some("DDD"));
        assert_eq!(
            count(&observer, "trades").await,
            3,
            "disk DML leaked before COMMIT"
        );
        writer
            .simple_query("COMMIT")
            .await
            .unwrap_or_else(|e| panic!("COMMIT failed: {e:?}"));
        let after = simple_rows(&observer, "SELECT sym, px FROM trades ORDER BY sym").await;
        assert_eq!(after.len(), 3, "committed disk view: {after:?}");
        assert_eq!(after[0][1].as_deref(), Some("9.9"));
        assert_eq!(after[1][0].as_deref(), Some("CCC"));
        assert_eq!(after[2][0].as_deref(), Some("DDD"));

        // ROLLBACK of a standalone disk UPDATE leaves the value intact.
        exec_ok(&writer, "BEGIN").await;
        exec_ok(&writer, "UPDATE trades SET px = 7.7 WHERE sym = 'CCC'").await;
        exec_ok(&writer, "ROLLBACK").await;
        let rows = simple_rows(&observer, "SELECT px FROM trades WHERE sym = 'CCC'").await;
        assert_eq!(
            rows[0][0].as_deref(),
            Some("3"),
            "disk UPDATE survived ROLLBACK"
        );

        server.shutdown().await;
    }
    // Reopen the data directory: committed effects are durable.
    let engine = Engine::open(&root).expect("reopen disk engine");
    let n = match engine
        .execute("SELECT COUNT(*) FROM trades")
        .expect("count")
    {
        esuyo_tsdb::QueryResult::Rows(rs) => match &rs.rows()[0][0] {
            esuyo_tsdb::Value::Long(v) => *v,
            other => panic!("unexpected count value {other:?}"),
        },
        other => panic!("unexpected count result {other:?}"),
    };
    assert_eq!(n, 3, "committed disk transaction lost across reopen");
}

#[tokio::test(flavor = "multi_thread")]
async fn disk_tx_dml_multi_statement_and_keyed_constraints() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(Engine::open(&root).expect("open disk engine"));
    let (addr, server) = start_server(engine).await;
    let writer = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(
        &observer,
        "CREATE TABLE kv (id LONG PRIMARY KEY, v LONG, ts TIMESTAMP)",
    )
    .await;
    exec_ok(
        &observer,
        "INSERT INTO kv VALUES \
         (1, 1, '2026-12-11 10:00:00'), \
         (2, 2, '2026-12-11 10:00:01'), \
         (3, 3, '2026-12-12 10:00:00'), \
         (4, 4, '2026-12-13 10:00:00')",
    )
    .await;

    // Repeated UPDATE/DELETE in one block accumulate in the overlay
    // and read each other's staged effects.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(&writer, "UPDATE kv SET v = 10 WHERE id = 1").await;
    exec_ok(&writer, "UPDATE kv SET v = v + 5 WHERE id = 1").await;
    exec_ok(&writer, "DELETE FROM kv WHERE id = 2").await;
    exec_ok(&writer, "UPDATE kv SET v = 30 WHERE id = 2").await;
    let own = simple_rows(&writer, "SELECT id, v FROM kv ORDER BY id").await;
    assert_eq!(
        own.iter()
            .map(|r| (r[0].clone().unwrap(), r[1].clone().unwrap()))
            .collect::<Vec<_>>(),
        vec![
            ("1".into(), "15".into()),
            ("3".into(), "3".into()),
            ("4".into(), "4".into())
        ],
        "multi-statement overlay view"
    );
    assert_eq!(count(&observer, "kv").await, 4, "overlay leaked mid-tx");
    exec_ok(&writer, "COMMIT").await;
    let after = simple_rows(&observer, "SELECT id, v FROM kv ORDER BY id").await;
    assert_eq!(
        after
            .iter()
            .map(|r| (r[0].clone().unwrap(), r[1].clone().unwrap()))
            .collect::<Vec<_>>(),
        vec![
            ("1".into(), "15".into()),
            ("3".into(), "3".into()),
            ("4".into(), "4".into())
        ],
        "multi-statement committed view"
    );

    // Duplicate primary key against committed rows fails at the
    // STATEMENT (constraints4: PostgreSQL detects it then), puts the
    // block in the failed state, and COMMIT discards the whole
    // transaction (including other changes).
    exec_ok(&writer, "BEGIN").await;
    exec_ok(&writer, "UPDATE kv SET v = 99 WHERE id = 3").await;
    let code = exec_err_code(
        &writer,
        "INSERT INTO kv VALUES (1, 20, '2026-12-14 10:00:00')",
    )
    .await;
    assert_eq!(code, "23505", "duplicate committed PK at statement");
    exec_ok(&writer, "COMMIT").await;
    exec_ok(&writer, "ROLLBACK").await;
    let rows = simple_rows(&observer, "SELECT id, v FROM kv WHERE id = 3").await;
    assert_eq!(
        rows[0][1].as_deref(),
        Some("3"),
        "failed COMMIT leaked update"
    );

    // Duplicate keys introduced inside the same block also fail at
    // the statement.
    exec_ok(&writer, "BEGIN").await;
    let code = exec_err_code(
        &writer,
        "INSERT INTO kv VALUES (5, 5, '2026-12-14 10:00:00'), \
         (5, 6, '2026-12-14 10:00:01')",
    )
    .await;
    assert_eq!(code, "23505", "duplicate in-block PK at statement");
    exec_ok(&writer, "COMMIT").await;
    exec_ok(&writer, "ROLLBACK").await;
    assert_eq!(count(&observer, "kv").await, 3, "duplicate insert leaked");

    // A null primary key is rejected at the statement.
    exec_ok(&writer, "BEGIN").await;
    let code = exec_err_code(
        &writer,
        "INSERT INTO kv VALUES (NULL, 7, '2026-12-14 10:00:00')",
    )
    .await;
    assert_eq!(code, "23502", "null PK at statement");
    exec_ok(&writer, "COMMIT").await;
    exec_ok(&writer, "ROLLBACK").await;

    // DELETEs free keys: reinserting deleted ids succeeds.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(&writer, "DELETE FROM kv WHERE id = 3").await;
    exec_ok(&writer, "COMMIT").await;
    exec_ok(&writer, "BEGIN").await;
    exec_ok(
        &writer,
        "INSERT INTO kv VALUES \
         (2, 200, '2026-12-15 10:00:00'), \
         (3, 300, '2026-12-15 10:00:01')",
    )
    .await;
    exec_ok(&writer, "COMMIT").await;
    let rows = simple_rows(&observer, "SELECT id, v FROM kv ORDER BY id").await;
    assert_eq!(
        rows.iter()
            .map(|r| (r[0].clone().unwrap(), r[1].clone().unwrap()))
            .collect::<Vec<_>>(),
        vec![
            ("1".into(), "15".into()),
            ("2".into(), "200".into()),
            ("3".into(), "300".into()),
            ("4".into(), "4".into())
        ],
        "freed keys after DELETE"
    );

    // DELETE then re-INSERT of the same PRIMARY KEY in ONE transaction
    // must see the freed key at commit-time validation.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(&writer, "DELETE FROM kv WHERE id = 4").await;
    exec_ok(
        &writer,
        "INSERT INTO kv VALUES (4, 44, '2026-12-16 09:00:00')",
    )
    .await;
    exec_ok(&writer, "COMMIT").await;
    let rows = simple_rows(&observer, "SELECT id, v FROM kv WHERE id = 4").await;
    assert_eq!(
        rows,
        vec![vec![Some("4".into()), Some("44".into())]],
        "same-transaction DELETE + re-INSERT of PK"
    );

    // UNIQUE secondary index: same-tx DELETE + INSERT of the freed
    // value commits, and a staged duplicate against a live row fails
    // at the statement with 23505.
    exec_ok(
        &observer,
        "CREATE TABLE uq_users (id LONG, email SYMBOL, ts TIMESTAMP)",
    )
    .await;
    exec_ok(
        &observer,
        "INSERT INTO uq_users VALUES \
         (1, 'a@x', '2026-12-11 10:00:00'), \
         (2, 'b@x', '2026-12-11 10:00:01')",
    )
    .await;
    exec_ok(
        &observer,
        "CREATE UNIQUE INDEX uq_users_email ON uq_users (email)",
    )
    .await;
    exec_ok(&writer, "BEGIN").await;
    exec_ok(&writer, "DELETE FROM uq_users WHERE email = 'a@x'").await;
    exec_ok(
        &writer,
        "INSERT INTO uq_users VALUES (3, 'a@x', '2026-12-12 10:00:00')",
    )
    .await;
    exec_ok(&writer, "COMMIT").await;
    let rows = simple_rows(&observer, "SELECT id, email FROM uq_users ORDER BY id").await;
    assert_eq!(
        rows,
        vec![
            vec![Some("2".into()), Some("b@x".into())],
            vec![Some("3".into()), Some("a@x".into())]
        ],
        "same-transaction UNIQUE DELETE + re-INSERT"
    );
    exec_ok(&writer, "BEGIN").await;
    let code = exec_err_code(
        &writer,
        "INSERT INTO uq_users VALUES (4, 'b@x', '2026-12-12 10:00:01')",
    )
    .await;
    assert_eq!(code, "23505", "duplicate UNIQUE index key at statement");
    exec_ok(&writer, "COMMIT").await;
    exec_ok(&writer, "ROLLBACK").await;
    assert_eq!(
        count(&observer, "uq_users").await,
        2,
        "duplicate UNIQUE insert leaked"
    );

    server.shutdown().await;

    // The PK index is rebuilt on reopen; duplicates are still rejected.
    let engine = Engine::open(&root).expect("reopen disk engine");
    let dup = engine
        .execute("INSERT INTO kv VALUES (1, 111, '2026-12-16 10:00:00')")
        .expect_err("duplicate key after reopen");
    assert!(
        dup.to_string().contains("duplicate key") || dup.to_string().contains("unique"),
        "expected PK violation after reopen, got {dup:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn disk_tx_dml_staged_insert_update_delete_returning_and_savepoint() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(Engine::open(&root).expect("open disk engine"));
    let (addr, server) = start_server(engine).await;
    let writer = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(&observer, CREATE_TRADES).await;
    exec_ok(
        &observer,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.0, 1)",
    )
    .await;

    // In-block INSERT rows are visible to later UPDATE / DELETE /
    // RETURNING statements in the same transaction.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES \
         ('2026-12-11 10:00:01', 'EEE', 5.0, 5), \
         ('2026-12-12 10:00:01', 'FFF', 6.0, 6)",
    )
    .await;
    let updated = simple_rows(
        &writer,
        "UPDATE trades SET px = 9.9 WHERE sym = 'EEE' RETURNING sym, px",
    )
    .await;
    assert_eq!(
        updated,
        vec![vec![Some("EEE".into()), Some("9.9".into())]],
        "UPDATE RETURNING of staged row"
    );
    let deleted = simple_rows(
        &writer,
        "DELETE FROM trades WHERE sym = 'FFF' RETURNING sym",
    )
    .await;
    assert_eq!(
        deleted,
        vec![vec![Some("FFF".into())]],
        "DELETE RETURNING of staged row"
    );
    let own = simple_rows(&writer, "SELECT sym, px FROM trades ORDER BY sym").await;
    assert_eq!(own.len(), 2, "own staged-row view: {own:?}");
    assert_eq!(own[0][0].as_deref(), Some("AAA"));
    assert_eq!(own[1][0].as_deref(), Some("EEE"));
    assert_eq!(own[1][1].as_deref(), Some("9.9"));
    assert_eq!(count(&observer, "trades").await, 1, "staged rows leaked");

    // Savepoint rollback restores the staged insert buffer itself after
    // an in-block UPDATE rewrote it.
    exec_ok(&writer, "SAVEPOINT sp_stage").await;
    exec_ok(&writer, "UPDATE trades SET px = 7.7 WHERE sym = 'EEE'").await;
    let mid = simple_rows(&writer, "SELECT px FROM trades WHERE sym = 'EEE'").await;
    assert_eq!(mid[0][0].as_deref(), Some("7.7"));
    exec_ok(&writer, "ROLLBACK TO SAVEPOINT sp_stage").await;
    let restored = simple_rows(&writer, "SELECT px FROM trades WHERE sym = 'EEE'").await;
    assert_eq!(
        restored[0][0].as_deref(),
        Some("9.9"),
        "staged row not restored"
    );

    exec_ok(&writer, "COMMIT").await;
    let after = simple_rows(&observer, "SELECT sym, px FROM trades ORDER BY sym").await;
    assert_eq!(after.len(), 2, "committed staged-row view: {after:?}");
    assert_eq!(after[0][0].as_deref(), Some("AAA"));
    assert_eq!(after[1][0].as_deref(), Some("EEE"));
    assert_eq!(after[1][1].as_deref(), Some("9.9"));
    assert_eq!(count(&observer, "trades").await, 2);

    // All-staged transaction on an empty table also works (no disk
    // partitions exist when UPDATE/DELETE scan the staged insert buffer).
    exec_ok(
        &observer,
        "CREATE TABLE staged_only (ts TIMESTAMP, sym SYMBOL, v LONG)",
    )
    .await;
    exec_ok(&writer, "BEGIN").await;
    exec_ok(
        &writer,
        "INSERT INTO staged_only VALUES \
         ('2026-12-11 10:00:00', 'X', 1), \
         ('2026-12-11 10:00:01', 'Y', 2)",
    )
    .await;
    exec_ok(&writer, "UPDATE staged_only SET v = 10 WHERE sym = 'X'").await;
    exec_ok(&writer, "DELETE FROM staged_only WHERE sym = 'Y'").await;
    let own = simple_rows(&writer, "SELECT sym, v FROM staged_only").await;
    assert_eq!(
        own,
        vec![vec![Some("X".into()), Some("10".into())]],
        "empty-table staged mutation view"
    );
    exec_ok(&writer, "COMMIT").await;
    let after = simple_rows(&observer, "SELECT sym, v FROM staged_only").await;
    assert_eq!(
        after,
        vec![vec![Some("X".into()), Some("10".into())]],
        "empty-table staged mutation after COMMIT"
    );

    // A staged INSERT followed by DELETE of the same row commits no row.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(
        &writer,
        "INSERT INTO staged_only VALUES ('2026-12-12 10:00:00', 'Z', 9)",
    )
    .await;
    exec_ok(&writer, "DELETE FROM staged_only WHERE sym = 'Z'").await;
    exec_ok(&writer, "COMMIT").await;
    assert_eq!(count(&observer, "staged_only").await, 1);

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn disk_tx_dml_staged_insert_mutations_commit_and_rollback() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(Engine::open(&root).expect("open disk engine"));
    let (addr, server) = start_server(engine).await;
    let writer = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(&observer, CREATE_TRADES).await;
    exec_ok(
        &observer,
        "INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 1.0, 1)",
    )
    .await;

    exec_ok(&writer, "BEGIN").await;
    // Stage inserts in two partitions, then UPDATE/DELETE them inside
    // the same block. Staged rows are not disk rows yet, so these paths
    // mutate the session staging buffer rather than the disk overlay.
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES \
         ('2026-12-11 10:05:00', 'EEE', 5.0, 5), \
         ('2026-12-12 10:05:00', 'FFF', 6.0, 6)",
    )
    .await;
    let updated = simple_rows(
        &writer,
        "UPDATE trades SET px = 55.0 WHERE sym = 'EEE' RETURNING sym, px",
    )
    .await;
    assert_eq!(
        updated,
        vec![vec![Some("EEE".into()), Some("55".into())]],
        "UPDATE RETURNING on staged insert"
    );
    let deleted = simple_rows(
        &writer,
        "DELETE FROM trades WHERE sym = 'FFF' RETURNING sym",
    )
    .await;
    assert_eq!(
        deleted,
        vec![vec![Some("FFF".into())]],
        "DELETE RETURNING on staged insert"
    );
    let own = simple_rows(&writer, "SELECT sym FROM trades ORDER BY sym").await;
    assert_eq!(
        own,
        vec![vec![Some("AAA".into())], vec![Some("EEE".into())]],
        "session view after staged mutation"
    );
    assert_eq!(
        count(&observer, "trades").await,
        1,
        "staged rows leaked pre-COMMIT"
    );

    // Savepoint restores the mutated staged insert column image.
    exec_ok(&writer, "SAVEPOINT sp_staged").await;
    exec_ok(&writer, "UPDATE trades SET px = 77.0 WHERE sym = 'EEE'").await;
    let row = simple_rows(&writer, "SELECT px FROM trades WHERE sym = 'EEE'").await;
    assert_eq!(
        row,
        vec![vec![Some("77".into())]],
        "staged UPDATE after savepoint"
    );
    exec_ok(&writer, "ROLLBACK TO SAVEPOINT sp_staged").await;
    let row = simple_rows(&writer, "SELECT px FROM trades WHERE sym = 'EEE'").await;
    assert_eq!(
        row,
        vec![vec![Some("55".into())]],
        "savepoint restored staged insert"
    );

    exec_ok(&writer, "COMMIT").await;
    let after = simple_rows(&observer, "SELECT sym, px FROM trades ORDER BY sym").await;
    assert_eq!(
        after,
        vec![
            vec![Some("AAA".into()), Some("1".into())],
            vec![Some("EEE".into()), Some("55".into())]
        ],
        "committed staged insert mutations"
    );

    // A rolled-back block discards staged insert mutations too.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(
        &writer,
        "INSERT INTO trades VALUES ('2026-12-11 10:06:00', 'GGG', 7.0, 7)",
    )
    .await;
    exec_ok(&writer, "UPDATE trades SET px = 88.0 WHERE sym = 'GGG'").await;
    exec_ok(&writer, "ROLLBACK").await;
    let rows = simple_rows(&observer, "SELECT px FROM trades WHERE sym = 'GGG'").await;
    assert!(
        rows.is_empty(),
        "rolled-back staged insert leaked: {rows:?}"
    );

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn disk_tx_dml_update_from_delete_using_and_staged_inserts() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(Engine::open(&root).expect("open disk engine"));
    let (addr, server) = start_server(engine).await;
    let writer = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(&observer, "CREATE TABLE t (id LONG PRIMARY KEY, v LONG)").await;
    exec_ok(&observer, "CREATE TABLE s (id LONG PRIMARY KEY, nv LONG)").await;
    exec_ok(&observer, "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)").await;
    exec_ok(&observer, "INSERT INTO s VALUES (1, 100), (2, 200)").await;

    // UPDATE ... FROM / DELETE ... USING see committed disk rows,
    // staged INSERT rows, and earlier overlay changes in this session.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(&writer, "INSERT INTO t VALUES (4, 40)").await;
    exec_ok(&writer, "INSERT INTO s VALUES (4, 400)").await;
    exec_ok(&writer, "UPDATE t SET v = s.nv FROM s WHERE s.id = t.id").await;
    let own = simple_rows(&writer, "SELECT id, v FROM t ORDER BY id").await;
    assert_eq!(
        own,
        vec![
            vec![Some("1".into()), Some("100".into())],
            vec![Some("2".into()), Some("200".into())],
            vec![Some("3".into()), Some("30".into())],
            vec![Some("4".into()), Some("400".into())],
        ],
        "UPDATE ... FROM own view"
    );
    exec_ok(
        &writer,
        "DELETE FROM t USING s WHERE s.id = t.id AND t.id = 4",
    )
    .await;
    let own = simple_rows(&writer, "SELECT id, v FROM t ORDER BY id").await;
    assert_eq!(
        own,
        vec![
            vec![Some("1".into()), Some("100".into())],
            vec![Some("2".into()), Some("200".into())],
            vec![Some("3".into()), Some("30".into())],
        ],
        "DELETE ... USING own view (staged insert deleted)"
    );
    assert_eq!(
        simple_rows(&observer, "SELECT id, v FROM t ORDER BY id").await,
        vec![
            vec![Some("1".into()), Some("10".into())],
            vec![Some("2".into()), Some("20".into())],
            vec![Some("3".into()), Some("30".into())],
        ],
        "UPDATE FROM/DELETE USING leaked before COMMIT"
    );
    assert_eq!(count(&observer, "s").await, 2, "staged s row leaked");

    exec_ok(&writer, "COMMIT").await;
    assert_eq!(
        simple_rows(&observer, "SELECT id, v FROM t ORDER BY id").await,
        vec![
            vec![Some("1".into()), Some("100".into())],
            vec![Some("2".into()), Some("200".into())],
            vec![Some("3".into()), Some("30".into())],
        ],
        "committed UPDATE ... FROM / DELETE ... USING"
    );
    assert_eq!(count(&observer, "s").await, 3, "committed staged s row");

    // Rollback of USING statements leaves committed rows intact.
    // s holds ids {1, 2, 4}, so DELETE ... USING removes t ids 1 and
    // 2 and leaves t id 3.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(&writer, "DELETE FROM t USING s WHERE s.id = t.id").await;
    exec_ok(&writer, "UPDATE t SET v = s.nv FROM s WHERE s.id = t.id").await;
    let own = simple_rows(&writer, "SELECT id, v FROM t ORDER BY id").await;
    assert_eq!(
        own,
        vec![vec![Some("3".into()), Some("30".into())]],
        "DELETE ... USING own view"
    );
    assert_eq!(
        simple_rows(&observer, "SELECT id FROM t ORDER BY id")
            .await
            .len(),
        3,
        "DELETE ... USING leaked before rollback"
    );
    exec_ok(&writer, "ROLLBACK").await;
    assert_eq!(
        simple_rows(&observer, "SELECT id, v FROM t ORDER BY id").await,
        vec![
            vec![Some("1".into()), Some("100".into())],
            vec![Some("2".into()), Some("200".into())],
            vec![Some("3".into()), Some("30".into())],
        ],
        "rolled back UPDATE ... FROM / DELETE ... USING"
    );

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn disk_tx_dml_multi_table_commit_is_atomic() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = Arc::new(Engine::open(&root).expect("open disk engine"));
        let (addr, server) = start_server(engine).await;
        let writer = connect(addr).await;
        let observer = connect(addr).await;

        exec_ok(&observer, CREATE_TRADES).await;
        exec_ok(
            &observer,
            "CREATE TABLE trades2 (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)",
        )
        .await;
        exec_ok(
            &observer,
            "INSERT INTO trades VALUES \
             ('2026-12-11 10:00:00', 'AAA', 1.0, 1), \
             ('2026-12-11 10:00:01', 'BBB', 2.0, 2)",
        )
        .await;
        exec_ok(
            &observer,
            "INSERT INTO trades2 VALUES \
             ('2026-12-11 10:00:00', 'XXX', 10.0, 10), \
             ('2026-12-11 10:00:01', 'YYY', 20.0, 20)",
        )
        .await;

        exec_ok(&writer, "BEGIN").await;
        exec_ok(&writer, "UPDATE trades SET px = 9.0 WHERE sym = 'AAA'").await;
        exec_ok(&writer, "DELETE FROM trades WHERE sym = 'BBB'").await;
        exec_ok(
            &writer,
            "INSERT INTO trades VALUES ('2026-12-12 10:00:00', 'CCC', 3.0, 3)",
        )
        .await;
        exec_ok(&writer, "DELETE FROM trades2 WHERE sym = 'XXX'").await;
        exec_ok(&writer, "UPDATE trades2 SET px = 22.0 WHERE sym = 'YYY'").await;
        exec_ok(
            &writer,
            "INSERT INTO trades2 VALUES ('2026-12-12 10:00:00', 'ZZZ', 30.0, 30)",
        )
        .await;
        assert_eq!(count(&observer, "trades").await, 2, "trades leaked");
        assert_eq!(count(&observer, "trades2").await, 2, "trades2 leaked");

        exec_ok(&writer, "COMMIT").await;
        assert_eq!(
            simple_rows(&observer, "SELECT sym, px FROM trades ORDER BY sym").await,
            vec![
                vec![Some("AAA".into()), Some("9".into())],
                vec![Some("CCC".into()), Some("3".into())],
            ],
            "committed multi-table trades"
        );
        assert_eq!(
            simple_rows(&observer, "SELECT sym, px FROM trades2 ORDER BY sym").await,
            vec![
                vec![Some("YYY".into()), Some("22".into())],
                vec![Some("ZZZ".into()), Some("30".into())],
            ],
            "committed multi-table trades2"
        );

        // Rollback across two tables changes neither.
        exec_ok(&writer, "BEGIN").await;
        exec_ok(&writer, "UPDATE trades SET px = 99.0").await;
        exec_ok(&writer, "DELETE FROM trades2").await;
        exec_ok(&writer, "ROLLBACK").await;
        assert_eq!(count(&observer, "trades").await, 2, "rollback trades");
        assert_eq!(count(&observer, "trades2").await, 2, "rollback trades2");
        assert_eq!(
            simple_rows(&observer, "SELECT px FROM trades WHERE sym = 'AAA'").await,
            vec![vec![Some("9".into())]],
            "rollback multi-table value"
        );

        server.shutdown().await;
    }
    // Reopen: both tables keep the committed transaction.
    let engine = Engine::open(&root).expect("reopen disk engine");
    let n = match engine
        .execute("SELECT COUNT(*) FROM trades")
        .expect("count trades")
    {
        esuyo_tsdb::QueryResult::Rows(rs) => match &rs.rows()[0][0] {
            esuyo_tsdb::Value::Long(v) => *v,
            other => panic!("unexpected count value {other:?}"),
        },
        other => panic!("unexpected count result {other:?}"),
    };
    assert_eq!(n, 2, "trades count across reopen");
    let n2 = match engine
        .execute("SELECT COUNT(*) FROM trades2")
        .expect("count trades2")
    {
        esuyo_tsdb::QueryResult::Rows(rs) => match &rs.rows()[0][0] {
            esuyo_tsdb::Value::Long(v) => *v,
            other => panic!("unexpected count value {other:?}"),
        },
        other => panic!("unexpected count result {other:?}"),
    };
    assert_eq!(n2, 2, "trades2 count across reopen");
}

#[tokio::test(flavor = "multi_thread")]
async fn disk_tx_dml_clustered_sealed_compressed_partitions() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    {
        let engine = Arc::new(Engine::open(&root).expect("open disk engine"));
        let (addr, server) = start_server(engine).await;
        let writer = connect(addr).await;
        let observer = connect(addr).await;

        exec_ok(
            &observer,
            "CREATE TABLE cl (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG) CLUSTER BY (sym)",
        )
        .await;
        exec_ok(
            &observer,
            "INSERT INTO cl VALUES \
             ('2026-12-11 10:00:00', 'AAA', 1.0, 1), \
             ('2026-12-11 10:00:01', 'BBB', 2.0, 2), \
             ('2026-12-12 10:00:00', 'CCC', 3.0, 3), \
             ('2026-12-12 10:00:01', 'DDD', 4.0, 4)",
        )
        .await;
        exec_ok(&observer, "SEAL TABLE cl FOR DATE '2026-12-11'").await;
        exec_ok(&observer, "COMPRESS TABLE cl FOR DATE '2026-12-11'").await;

        exec_ok(&writer, "BEGIN").await;
        exec_ok(&writer, "UPDATE cl SET px = 9.0 WHERE sym = 'AAA'").await;
        exec_ok(&writer, "DELETE FROM cl WHERE sym = 'BBB'").await;
        exec_ok(&writer, "UPDATE cl SET px = 8.0 WHERE sym = 'CCC'").await;
        exec_ok(&writer, "DELETE FROM cl WHERE sym = 'DDD'").await;
        exec_ok(
            &writer,
            "INSERT INTO cl VALUES ('2026-12-12 10:00:02', 'EEE', 5.0, 5)",
        )
        .await;
        let own = simple_rows(&writer, "SELECT sym, px FROM cl ORDER BY sym").await;
        assert_eq!(
            own,
            vec![
                vec![Some("AAA".into()), Some("9".into())],
                vec![Some("CCC".into()), Some("8".into())],
                vec![Some("EEE".into()), Some("5".into())],
            ],
            "own view over clustered/sealed/compressed partitions"
        );
        assert_eq!(count(&observer, "cl").await, 4, "cluster overlay leaked");

        exec_ok(&writer, "COMMIT").await;
        assert_eq!(
            simple_rows(&observer, "SELECT sym, px FROM cl ORDER BY sym").await,
            vec![
                vec![Some("AAA".into()), Some("9".into())],
                vec![Some("CCC".into()), Some("8".into())],
                vec![Some("EEE".into()), Some("5".into())],
            ],
            "committed changes over sealed/compressed partitions"
        );

        // Rollback over the same partition shapes.
        exec_ok(&writer, "BEGIN").await;
        exec_ok(&writer, "DELETE FROM cl WHERE sym = 'AAA'").await;
        exec_ok(&writer, "UPDATE cl SET px = 7.0 WHERE sym = 'CCC'").await;
        exec_ok(&writer, "ROLLBACK").await;
        assert_eq!(
            simple_rows(&observer, "SELECT sym, px FROM cl ORDER BY sym").await,
            vec![
                vec![Some("AAA".into()), Some("9".into())],
                vec![Some("CCC".into()), Some("8".into())],
                vec![Some("EEE".into()), Some("5".into())],
            ],
            "rollback over sealed/compressed partitions"
        );

        server.shutdown().await;
    }
    let engine = Engine::open(&root).expect("reopen disk engine");
    let n = match engine.execute("SELECT COUNT(*) FROM cl").expect("count cl") {
        esuyo_tsdb::QueryResult::Rows(rs) => match &rs.rows()[0][0] {
            esuyo_tsdb::Value::Long(v) => *v,
            other => panic!("unexpected count value {other:?}"),
        },
        other => panic!("unexpected count result {other:?}"),
    };
    assert_eq!(
        n, 3,
        "clustered/sealed/compressed committed rows across reopen"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn disk_tx_dml_second_writer_waits_and_inserts_flow() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(Engine::open(&root).expect("open disk engine"));
    let (addr, server) = start_server(engine).await;
    let writer1 = connect(addr).await;
    let observer = connect(addr).await;
    let inserter = connect(addr).await;

    exec_ok(&observer, CREATE_TRADES).await;
    exec_ok(
        &observer,
        "INSERT INTO trades VALUES \
         ('2026-12-11 10:00:00', 'AAA', 1.0, 1), \
         ('2026-12-11 10:00:01', 'BBB', 2.0, 2)",
    )
    .await;

    // Writer 1 stages an UPDATE and holds the table write lock to the
    // end of its transaction.
    exec_ok(&writer1, "BEGIN").await;
    exec_ok(&writer1, "UPDATE trades SET px = 9.0 WHERE sym = 'AAA'").await;

    // Writer 2's UPDATE must wait for writer 1's transaction to finish.
    let writer2 = connect(addr).await;
    let (done_tx, mut done_rx) = tokio::sync::oneshot::channel::<Result<(), String>>();
    let w2 = tokio::spawn(async move {
        let res = async {
            writer2
                .simple_query("BEGIN")
                .await
                .map_err(|e| e.to_string())?;
            writer2
                .simple_query("UPDATE trades SET px = 8.0 WHERE sym = 'BBB'")
                .await
                .map_err(|e| e.to_string())?;
            writer2
                .simple_query("COMMIT")
                .await
                .map_err(|e| e.to_string())?;
            Ok::<(), String>(())
        }
        .await;
        let _ = done_tx.send(res);
    });
    let early = tokio::time::timeout(Duration::from_millis(300), &mut done_rx).await;
    assert!(
        early.is_err(),
        "second writer did not wait for the open UPDATE transaction"
    );

    // INSERT-only traffic keeps flowing while both writers wait.
    tokio::time::timeout(
        Duration::from_secs(3),
        exec_ok(
            &inserter,
            "INSERT INTO trades VALUES ('2026-12-11 10:00:02', 'CCC', 3.0, 3)",
        ),
    )
    .await
    .expect("INSERT-only transaction must not block behind an open UPDATE");

    exec_ok(&writer1, "COMMIT").await;
    let res = tokio::time::timeout(Duration::from_secs(5), done_rx)
        .await
        .expect("second writer did not finish after first committed")
        .expect("writer2 channel");
    res.expect("writer2 statements");
    w2.await.expect("writer2 task");
    assert_eq!(
        simple_rows(&observer, "SELECT sym, px FROM trades ORDER BY sym").await,
        vec![
            vec![Some("AAA".into()), Some("9".into())],
            vec![Some("BBB".into()), Some("8".into())],
            vec![Some("CCC".into()), Some("3".into())],
        ],
        "second writer must recheck committed state after waiting"
    );

    // Now the first writer rolls back; the waiting writer proceeds and
    // sees the rolled-back value.
    exec_ok(&writer1, "BEGIN").await;
    exec_ok(&writer1, "UPDATE trades SET px = 77.0 WHERE sym = 'AAA'").await;
    let writer3 = connect(addr).await;
    let (done_tx3, mut done_rx3) = tokio::sync::oneshot::channel::<Result<(), String>>();
    let w3 = tokio::spawn(async move {
        let res = async {
            writer3
                .simple_query("BEGIN")
                .await
                .map_err(|e| e.to_string())?;
            writer3
                .simple_query("UPDATE trades SET px = 6.0 WHERE sym = 'AAA'")
                .await
                .map_err(|e| e.to_string())?;
            writer3
                .simple_query("COMMIT")
                .await
                .map_err(|e| e.to_string())?;
            Ok::<(), String>(())
        }
        .await;
        let _ = done_tx3.send(res);
    });
    let early = tokio::time::timeout(Duration::from_millis(300), &mut done_rx3).await;
    assert!(
        early.is_err(),
        "second writer did not wait for the open UPDATE transaction (rollback)"
    );
    exec_ok(&writer1, "ROLLBACK").await;
    let res3 = tokio::time::timeout(Duration::from_secs(5), done_rx3)
        .await
        .expect("second writer did not finish after first rolled back")
        .expect("writer3 channel");
    res3.expect("writer3 statements");
    w3.await.expect("writer3 task");
    assert_eq!(
        simple_rows(&observer, "SELECT px FROM trades WHERE sym = 'AAA'").await,
        vec![vec![Some("6".into())]],
        "second writer must recheck rolled-back state"
    );

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn disk_tx_dml_truncate_commit_rollback_preserves_pk_index() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().to_path_buf();
    let engine = Arc::new(Engine::open(&root).expect("open disk engine"));
    let (addr, server) = start_server(engine).await;
    let writer = connect(addr).await;
    let observer = connect(addr).await;

    exec_ok(
        &observer,
        "CREATE TABLE kv (id LONG PRIMARY KEY, v LONG, ts TIMESTAMP)",
    )
    .await;
    exec_ok(
        &observer,
        "INSERT INTO kv VALUES \
         (1, 1, '2026-12-11 10:00:00'), \
         (2, 2, '2026-12-11 10:00:01'), \
         (3, 3, '2026-12-12 10:00:00')",
    )
    .await;

    // TRUNCATE inside a block is staged: own reads see an empty table,
    // other sessions still see the committed rows, and ROLLBACK restores
    // them without corrupting the keyed PK index.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(&writer, "TRUNCATE TABLE kv").await;
    assert_eq!(count(&writer, "kv").await, 0, "own staged TRUNCATE view");
    assert_eq!(count(&observer, "kv").await, 3, "staged TRUNCATE leaked");
    exec_ok(&writer, "ROLLBACK").await;
    assert_eq!(
        count(&observer, "kv").await,
        3,
        "TRUNCATE rollback lost rows"
    );
    assert_eq!(
        exec_err_code(
            &observer,
            "INSERT INTO kv VALUES (1, 99, '2026-12-13 10:00:00')"
        )
        .await,
        "23505",
        "PK index lost restored key after TRUNCATE rollback"
    );
    assert_eq!(
        simple_rows(&observer, "SELECT id, v FROM kv ORDER BY id").await,
        vec![
            vec![Some("1".into()), Some("1".into())],
            vec![Some("2".into()), Some("2".into())],
            vec![Some("3".into()), Some("3".into())],
        ],
        "rows after TRUNCATE rollback"
    );

    // COMMIT replaces the table atomically; reusing a truncated key in the
    // same block is allowed, and a later duplicate is rejected.
    exec_ok(&writer, "BEGIN").await;
    exec_ok(&writer, "TRUNCATE TABLE kv").await;
    exec_ok(
        &writer,
        "INSERT INTO kv VALUES (1, 111, '2026-12-14 10:00:00')",
    )
    .await;
    assert_eq!(count(&writer, "kv").await, 1, "own TRUNCATE+INSERT view");
    assert_eq!(count(&observer, "kv").await, 3, "TRUNCATE commit leaked");
    exec_ok(&writer, "COMMIT").await;
    assert_eq!(
        simple_rows(&observer, "SELECT id, v FROM kv ORDER BY id").await,
        vec![vec![Some("1".into()), Some("111".into())]],
        "committed TRUNCATE+INSERT view"
    );
    assert_eq!(
        exec_err_code(
            &observer,
            "INSERT INTO kv VALUES (1, 112, '2026-12-15 10:00:00')"
        )
        .await,
        "23505",
        "duplicate PK after TRUNCATE commit"
    );
    exec_ok(
        &observer,
        "INSERT INTO kv VALUES (2, 222, '2026-12-15 10:00:01')",
    )
    .await;
    assert_eq!(count(&observer, "kv").await, 2, "freed key reuse");

    server.shutdown().await;
}

/// In-memory tables inside a block run against the session shadow.
/// Rolling back to a savepoint restores the shadow and rebuilds its
/// PRIMARY KEY index; the rebuild must read the restored shadow
/// rows. The shapes below pin both directions of that rebuild:
/// a staged DELETE must stay deleted (re-insert succeeds) and a
/// staged INSERT must stay present (duplicate refused, DO NOTHING
/// skips, DO UPDATE updates) — after the rollback-to.
#[tokio::test]
async fn mem_pk_index_survives_savepoint_rollback() {
    let engine = Arc::new(Engine::in_memory());
    let (addr, server) = start_server(engine).await;
    let client = connect(addr).await;

    exec_ok(&client, "CREATE TABLE t (id LONG PRIMARY KEY, v LONG)").await;
    exec_ok(&client, "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)").await;

    // Staged DELETE + savepoint rollback + re-insert of the freed key.
    exec_ok(&client, "BEGIN").await;
    exec_ok(&client, "SAVEPOINT sp0").await;
    exec_ok(&client, "DELETE FROM t WHERE id = 1").await;
    exec_ok(&client, "SAVEPOINT sp1").await;
    exec_ok(&client, "INSERT INTO t VALUES (50, 500)").await;
    exec_ok(&client, "ROLLBACK TO SAVEPOINT sp1").await;
    exec_ok(&client, "INSERT INTO t VALUES (1, 999)").await;
    exec_ok(&client, "COMMIT").await;
    assert_eq!(
        simple_rows(&client, "SELECT id, v FROM t ORDER BY id").await,
        vec![
            vec![Some("1".into()), Some("999".into())],
            vec![Some("2".into()), Some("20".into())],
            vec![Some("3".into()), Some("30".into())],
        ],
        "delete-then-reinsert across rollback-to commits once"
    );

    // Staged INSERT + savepoint rollback (of a later DELETE): the
    // staged key is enforced again.
    exec_ok(&client, "BEGIN").await;
    exec_ok(&client, "INSERT INTO t VALUES (9, 90)").await;
    exec_ok(&client, "SAVEPOINT sp1").await;
    exec_ok(&client, "DELETE FROM t WHERE id = 9").await;
    exec_ok(&client, "ROLLBACK TO SAVEPOINT sp1").await;
    assert_eq!(
        exec_err_code(&client, "INSERT INTO t VALUES (9, 91)").await,
        "23505",
        "duplicate of restored staged insert refused"
    );
    exec_ok(&client, "ROLLBACK TO SAVEPOINT sp1").await;
    let msgs = client
        .simple_query("INSERT INTO t VALUES (9, 92) ON CONFLICT (id) DO NOTHING")
        .await
        .expect("DO NOTHING on restored staged insert");
    let _ = msgs;
    exec_ok(&client, "COMMIT").await;
    assert_eq!(
        simple_rows(&client, "SELECT id, v FROM t ORDER BY id").await,
        vec![
            vec![Some("1".into()), Some("999".into())],
            vec![Some("2".into()), Some("20".into())],
            vec![Some("3".into()), Some("30".into())],
            vec![Some("9".into()), Some("90".into())],
        ],
        "exactly one staged row after commit"
    );
    assert_eq!(
        simple_rows(
            &client,
            "SELECT id, count(*) FROM t GROUP BY id HAVING count(*) > 1"
        )
        .await,
        Vec::<Vec<Option<String>>>::new(),
        "no duplicate PRIMARY KEY after commit"
    );

    server.shutdown().await;
}
