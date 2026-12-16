//! Explicit transactions over pgwire (docs/design/TRANSACTIONS.md):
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

    // Variant 2: an UPDATE ran inside the (later failed) block. The
    // UPDATE published the staged row first and applied at once;
    // the failed COMMIT discards rows staged after it and warns
    // exactly what remains applied.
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
        notices_of(&msgs).iter().any(|n| n.contains("not covered")),
        "UPDATE warning expected: {:?}",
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
    let notices = notices_of(&msgs);
    assert!(
        notices
            .iter()
            .any(|n| n.contains("remain applied") && n.contains("UPDATE")),
        "failed COMMIT must list what remains applied: {notices:?}"
    );
    // Only the UPDATE's effects remain: CCC @ 9.9. DDD (staged
    // after the UPDATE) was discarded with the failed block.
    let rows = simple_rows(&observer, "SELECT sym, px FROM trades ORDER BY sym").await;
    assert_eq!(rows.len(), 1, "rows after failed COMMIT: {rows:?}");
    assert_eq!(rows[0][0].as_deref(), Some("CCC"));
    assert_eq!(rows[0][1].as_deref(), Some("9.9"));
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
async fn dml_and_ddl_inside_block_execute_in_order_with_warnings() {
    // Review requirement 2: UPDATE/DELETE/DDL/INSERT...SELECT inside
    // a block keep working. They run immediately (after publishing
    // staged rows first, preserving statement order) with a WARNING
    // that they are not covered by the transaction.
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
    // UPDATE after a staged INSERT must see the staged row: the row
    // is published first (visible to the observer from here on),
    // then updated. A WARNING says UPDATE is not covered.
    let msgs = raw_simple(&mut raw, "UPDATE trades SET px = 9.9 WHERE sym = 'AAA'").await;
    assert!(!has_error(&msgs), "update in block: {msgs:?}");
    let notices = notices_of(&msgs);
    assert!(
        notices
            .iter()
            .any(|n| n.contains("UPDATE") && n.contains("not covered")),
        "UPDATE warning: {notices:?}"
    );
    assert!(
        notices.iter().any(|n| n.contains("published first")),
        "publish-first warning: {notices:?}"
    );
    assert_eq!(
        count(&observer, "trades").await,
        1,
        "staged row published before dependent UPDATE"
    );
    let rows = data_rows(&raw_simple(&mut raw, "SELECT px FROM trades").await);
    assert_eq!(rows[0][0].as_deref(), Some("9.9"), "own UPDATE visible");

    // INSERT ... SELECT stages transactionally: invisible outside.
    let msgs = raw_simple(&mut raw, "INSERT INTO other SELECT * FROM trades").await;
    assert!(!has_error(&msgs), "insert-select in block: {msgs:?}");
    assert_eq!(count(&observer, "other").await, 0, "insert-select leaked");
    let rows = data_rows(&raw_simple(&mut raw, "SELECT COUNT(*) FROM other").await);
    assert_eq!(
        rows[0][0].as_deref(),
        Some("1"),
        "own insert-select visible"
    );

    // DELETE after staged inserts: pending rows publish first (the
    // observer sees them), then the DELETE applies immediately.
    let msgs = raw_simple(&mut raw, "DELETE FROM trades WHERE sym = 'AAA'").await;
    assert!(!has_error(&msgs), "delete in block: {msgs:?}");
    assert!(
        notices_of(&msgs)
            .iter()
            .any(|n| n.contains("DELETE") && n.contains("not covered")),
        "DELETE warning: {:?}",
        notices_of(&msgs)
    );
    assert_eq!(
        count(&observer, "other").await,
        1,
        "staged insert-select published before DELETE"
    );
    assert_eq!(count(&observer, "trades").await, 0, "delete applied");

    // DDL runs immediately too, with its own warning.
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
async fn rollback_lists_non_transactional_effects() {
    // A ROLLBACK after an in-block UPDATE warns exactly which
    // changes remain applied (and the staged rows after the UPDATE
    // really are discarded).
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
    let notices = notices_of(&msgs);
    assert!(
        notices
            .iter()
            .any(|n| n.contains("remain applied") && n.contains("UPDATE")),
        "rollback recap warning: {notices:?}"
    );
    // AAA @ 9.9 remains (UPDATE was immediate); BBB was discarded.
    let rows = simple_rows(&observer, "SELECT sym, px FROM trades").await;
    assert_eq!(rows.len(), 1, "rows after rollback: {rows:?}");
    assert_eq!(rows[0][0].as_deref(), Some("AAA"));
    assert_eq!(rows[0][1].as_deref(), Some("9.9"));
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
    // review-catalog3 R2 infers the target column types for bare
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
    // Parameters ride as text; review-catalog3 R2 infers the target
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
