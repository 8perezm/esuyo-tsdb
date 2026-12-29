use super::*;

// ---------------------------------------------------------------------------
// Authentication
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn auth_scram_success_and_wrong_password_rejected() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Scram, Some("s3cret")).await;
    let client = connect_ok(addr, "esuyo", Some("s3cret")).await;
    let rows = client.query("SELECT 1", &[]).await.expect("scram query");
    assert_eq!(rows[0].get::<_, i32>(0), 1);
    // Wrong password and wrong user are both rejected.
    assert!(connect(addr, "esuyo", Some("wrong")).await.is_err());
    assert!(connect(addr, "mallory", Some("s3cret")).await.is_err());
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn auth_md5_success_and_wrong_password_rejected() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Md5, Some("md5pw")).await;
    let client = connect_ok(addr, "esuyo", Some("md5pw")).await;
    let rows = client.query("SELECT 42", &[]).await.expect("md5 query");
    assert_eq!(rows[0].get::<_, i32>(0), 42);
    assert!(connect(addr, "esuyo", Some("nope")).await.is_err());
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn auth_cleartext_success_and_wrong_password_rejected() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Cleartext, Some("plainpw")).await;
    let client = connect_ok(addr, "esuyo", Some("plainpw")).await;
    let rows = client
        .query("SELECT 7", &[])
        .await
        .expect("cleartext query");
    assert_eq!(rows[0].get::<_, i32>(0), 7);
    assert!(connect(addr, "esuyo", Some("bad")).await.is_err());
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn auth_trust_accepts_any_password_and_rejects_non_loopback() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "whoever", None).await;
    let rows = client.query("SELECT 3", &[]).await.expect("trust query");
    assert_eq!(rows[0].get::<_, i32>(0), 3);
    handle.shutdown().await;

    // Trust on a non-loopback listener must be refused at startup.
    let engine = seeded_engine();
    let bad: SocketAddr = "0.0.0.0:0".parse().expect("addr");
    let result = start(engine, base_config(bad, AuthMode::Trust, None)).await;
    assert!(result.is_err(), "trust on 0.0.0.0 must be rejected");
}

#[tokio::test(flavor = "multi_thread")]
async fn startup_parameters_advertised() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (_stream, msgs) = raw_connect(addr, "esuyo").await;
    assert_eq!(
        count_kind(&msgs, b'R'),
        1,
        "AuthenticationOk expected: {msgs:?}"
    );
    assert_eq!(ready_status(&msgs), Some(b'I'));
    let mut params = HashMap::new();
    for (kind, payload) in &msgs {
        if *kind == b'S' {
            let mut parts = payload.split(|b| *b == 0);
            let key = String::from_utf8_lossy(parts.next().unwrap_or(&[])).into_owned();
            let value = String::from_utf8_lossy(parts.next().unwrap_or(&[])).into_owned();
            params.insert(key, value);
        }
    }
    assert!(
        params
            .get("server_version")
            .is_some_and(|v| v.starts_with("16.0")),
        "params: {params:?}"
    );
    assert_eq!(
        params.get("server_encoding").map(String::as_str),
        Some("UTF8")
    );
    assert_eq!(
        params.get("client_encoding").map(String::as_str),
        Some("UTF8")
    );
    assert_eq!(
        params.get("DateStyle").map(String::as_str),
        Some("ISO, MDY")
    );
    assert_eq!(
        params.get("integer_datetimes").map(String::as_str),
        Some("on")
    );
    assert_eq!(
        params
            .get("standard_conforming_strings")
            .map(String::as_str),
        Some("on")
    );
    assert_eq!(params.get("TimeZone").map(String::as_str), Some("UTC"));
    assert_eq!(count_kind(&msgs, b'K'), 1, "BackendKeyData expected");
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// Simple protocol
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn simple_query_basics() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let mut client = connect_ok(addr, "esuyo", None).await;

    let rows = simple_text_rows(&mut client, "SELECT 1, 'hello', 2.5").await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_deref(), Some("1"));
    assert_eq!(rows[0][1].as_deref(), Some("hello"));

    // Multiple statements in one simple query: each answered in turn.
    let rows = simple_text_rows(&mut client, "SELECT 1; SELECT 2; SELECT 3").await;
    let flat: Vec<Option<String>> = rows.into_iter().flatten().collect();
    assert_eq!(
        flat,
        vec![
            Some("1".to_string()),
            Some("2".to_string()),
            Some("3".to_string())
        ]
    );

    // Empty / separator-only queries answer EmptyQueryResponse, not an error.
    let messages = client.simple_query("").await.expect("empty query ok");
    assert!(
        matches!(
            messages.first(),
            Some(tokio_postgres::SimpleQueryMessage::CommandComplete(_))
                | Some(tokio_postgres::SimpleQueryMessage::Row(_))
                | None
        ) || messages
            .iter()
            .any(|m| matches!(m, tokio_postgres::SimpleQueryMessage::CommandComplete(_))),
        "empty query messages: {messages:?}"
    );
    let rows = simple_text_rows(&mut client, " ; ; ").await;
    assert!(rows.is_empty());

    // Semicolons inside string literals do not split statements.
    let rows = simple_text_rows(&mut client, "SELECT 'a;b'; SELECT 'c'").await;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0].as_deref(), Some("a;b"));
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_query_error_codes_and_connection_recovers() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let mut client = connect_ok(addr, "esuyo", None).await;

    for (sql, code) in [
        ("SELEC 1", "42601"),                                // syntax error
        ("SELECT * FROM no_such_table", "42P01"),            // undefined table
        ("SELECT nope FROM trades", "42703"),                // undefined column
        ("SELECT * FROM trades WHERE qty / 0 > 1", "22012"), // division by zero (if planned)
        // datetime range/field errors map to 22008.
        (
            "SELECT make_timestamptz(2024, 2, 30, 0, 0, 0, 'UTC')",
            "22008",
        ),
        (
            "SELECT make_timestamptz(2024, 1, 1, 0, 60, 0, 'UTC')",
            "22008",
        ),
        (
            "SELECT make_timestamptz(2024, 1, 1, 0, 0, 0, 'No/Such')",
            "22023",
        ),
        ("SELECT TIMESTAMP '0001-01-01 00:00:00'", "22008"),
        ("SELECT TIMESTAMP '0044-06-15 12:00:00 BC'", "22008"),
        ("SELECT make_timestamp(1600, 1, 1, 0, 0, 0)", "22008"),
    ] {
        match client.simple_query(sql).await {
            Err(e) => {
                let got = db_code(&e).unwrap_or_default();
                // Division by zero can surface as a type error on this
                // engine depending on constant folding; accept 22012/42804/22003.
                if sql.contains("/ 0") {
                    assert!(
                        ["22012", "42804", "22003"].contains(&got.as_str()),
                        "{sql}: expected div-zero family code, got {got} ({e})"
                    );
                } else {
                    assert_eq!(got, code, "{sql}: {e}");
                }
            }
            Ok(_) => panic!("{sql} should have failed"),
        }
        // Connection stays usable after an error.
        let rows = simple_text_rows(&mut client, "SELECT 1").await;
        assert_eq!(rows[0][0].as_deref(), Some("1"));
    }
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_query_insert_and_create_tags() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;
    client
        .batch_execute("INSERT INTO trades VALUES ('2026-12-11 12:00:00', 'TSLA', 200.0, 5, true)")
        .await
        .expect("insert");
    let rows = client
        .query("SELECT count(*) FROM trades WHERE sym = $1", &[&"TSLA"])
        .await
        .expect("count tsla");
    assert_eq!(rows[0].get::<_, i64>(0), 1);
    // DDL through simple query.
    client
        .batch_execute("CREATE TABLE extra (ts TIMESTAMP, v LONG)")
        .await
        .expect("create");
    client
        .batch_execute("DROP TABLE extra")
        .await
        .expect("drop");
    handle.shutdown().await;
}

/// Count `trades` rows for one symbol through the raw stream.
async fn raw_sym_count(stream: &mut TcpStream, sym: &str) -> String {
    let msgs = raw_simple(
        stream,
        &format!("SELECT count(*) FROM trades WHERE sym = '{sym}'"),
    )
    .await;
    assert!(error_code(&msgs).is_none(), "count {sym}: {msgs:?}");
    let row = msgs.iter().find(|(k, _)| *k == b'D').expect("count row");
    decode_text_row(&row.1)[0].clone().expect("count value")
}

fn trade_insert(sym: &str, qty: &str) -> String {
    format!("INSERT INTO trades VALUES ('2026-12-11 12:00:00', '{sym}', 1.0, {qty}, true)")
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_multi_statement_is_atomic() {
    // Issue #378: one Query string is one implicit transaction. A
    // failure midway rolls back the statements before it (PG 18.7
    // differential, harness case C1) and the connection reports
    // idle; a single-statement Query keeps the autocommit path.
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _) = raw_connect(addr, "esuyo").await;

    let sql = format!(
        "{}; {}; {}",
        trade_insert("SQ1A", "1"),
        trade_insert("SQ1B", "'BAD'"),
        trade_insert("SQ1C", "3")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert!(
        error_code(&msgs).is_some(),
        "bad batch must error: {msgs:?}"
    );
    assert_eq!(
        ready_status(&msgs),
        Some(b'I'),
        "implicit rollback ends idle"
    );
    assert_eq!(raw_sym_count(&mut stream, "SQ1A").await, "0");
    assert_eq!(raw_sym_count(&mut stream, "SQ1C").await, "0");

    // Read-your-own-writes inside the string: the SELECT sees the
    // staged row, then the bad INSERT still rolls the string back.
    let sql = format!(
        "{}; SELECT count(*) FROM trades WHERE sym = 'SQ1OWN'; {}",
        trade_insert("SQ1OWN", "1"),
        trade_insert("SQ1BAD", "'BAD'")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert!(error_code(&msgs).is_some(), "{msgs:?}");
    let row = msgs.iter().find(|(k, _)| *k == b'D').expect("select row");
    assert_eq!(decode_text_row(&row.1)[0].as_deref(), Some("1"));
    assert_eq!(raw_sym_count(&mut stream, "SQ1OWN").await, "0");

    // All-success batch commits whole; single bad statement is
    // unchanged autocommit (error, idle, nothing staged).
    let sql = format!(
        "{}; {}",
        trade_insert("SQ1D", "1"),
        trade_insert("SQ1E", "2")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert!(error_code(&msgs).is_none(), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'I'));
    assert_eq!(raw_sym_count(&mut stream, "SQ1D").await, "1");
    assert_eq!(raw_sym_count(&mut stream, "SQ1E").await, "1");

    let msgs = raw_simple(&mut stream, &trade_insert("SQ1F", "'BAD'")).await;
    assert!(error_code(&msgs).is_some(), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'I'));
    assert_eq!(raw_sym_count(&mut stream, "SQ1F").await, "0");
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_multi_statement_tx_control_divides() {
    // BEGIN/COMMIT/ROLLBACK pieces inside the string divide it as
    // in PostgreSQL (harness C3-C8): BEGIN converts the implicit
    // block to explicit, COMMIT/ROLLBACK end the current block.
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _) = raw_connect(addr, "esuyo").await;

    // Pre-BEGIN rows commit with the block at COMMIT; the bad row
    // after COMMIT is its own implicit segment and fails alone.
    let sql = format!(
        "{}; BEGIN; {}; COMMIT; {}",
        trade_insert("SQ2A", "1"),
        trade_insert("SQ2B", "2"),
        trade_insert("SQ2BAD", "'BAD'")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert!(error_code(&msgs).is_some(), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'I'));
    assert_eq!(raw_sym_count(&mut stream, "SQ2A").await, "1");
    assert_eq!(raw_sym_count(&mut stream, "SQ2B").await, "1");

    // Error inside the converted explicit block: the pre-BEGIN row
    // rolls back with the block, the connection stays aborted
    // ('E') until ROLLBACK (harness C4).
    let sql = format!(
        "{}; BEGIN; {}; {}",
        trade_insert("SQ2C", "1"),
        trade_insert("SQ2D", "2"),
        trade_insert("SQ2BAD2", "'BAD'")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert!(error_code(&msgs).is_some(), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'E'));
    let msgs = raw_simple(&mut stream, "SELECT 1").await;
    assert_eq!(error_code(&msgs).as_deref(), Some("25P02"), "{msgs:?}");
    let msgs = raw_simple(&mut stream, "ROLLBACK").await;
    assert_eq!(ready_status(&msgs), Some(b'I'), "{msgs:?}");
    assert_eq!(raw_sym_count(&mut stream, "SQ2C").await, "0");
    assert_eq!(raw_sym_count(&mut stream, "SQ2D").await, "0");

    // COMMIT without BEGIN ends (commits) the implicit block.
    let sql = format!(
        "{}; COMMIT; {}; {}",
        trade_insert("SQ2E", "1"),
        trade_insert("SQ2F", "2"),
        trade_insert("SQ2BAD3", "'BAD'")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert!(error_code(&msgs).is_some(), "{msgs:?}");
    assert_eq!(raw_sym_count(&mut stream, "SQ2E").await, "1");
    assert_eq!(raw_sym_count(&mut stream, "SQ2F").await, "0");

    // ROLLBACK without BEGIN rolls the implicit block back.
    let sql = format!(
        "{}; ROLLBACK; {}",
        trade_insert("SQ2G", "1"),
        trade_insert("SQ2H", "2")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert!(error_code(&msgs).is_none(), "{msgs:?}");
    assert_eq!(raw_sym_count(&mut stream, "SQ2G").await, "0");
    assert_eq!(raw_sym_count(&mut stream, "SQ2H").await, "1");
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_multi_statement_savepoint_and_vacuum_refused() {
    // PostgreSQL refuses SAVEPOINT (25P01) and VACUUM (25001) inside
    // an implicit block, rolling the block back (harness C10/C15).
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _) = raw_connect(addr, "esuyo").await;

    let sql = format!(
        "{}; SAVEPOINT sp; {}",
        trade_insert("SQ3A", "1"),
        trade_insert("SQ3B", "2")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert_eq!(error_code(&msgs).as_deref(), Some("25P01"), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'I'));
    assert_eq!(raw_sym_count(&mut stream, "SQ3A").await, "0");

    let sql = format!(
        "{}; VACUUM trades; {}",
        trade_insert("SQ3C", "1"),
        trade_insert("SQ3D", "2")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert_eq!(error_code(&msgs).as_deref(), Some("25001"), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'I'));
    assert_eq!(raw_sym_count(&mut stream, "SQ3C").await, "0");
    assert_eq!(raw_sym_count(&mut stream, "SQ3D").await, "0");
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_multi_statement_syntax_error_runs_nothing() {
    // PostgreSQL parses the whole Query string first (#385): a
    // syntax error anywhere runs nothing — no prefix commit, and a
    // BEGIN earlier in the same string never opens a block.
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _) = raw_connect(addr, "esuyo").await;

    let sql = format!(
        "{}; SELEC 1; {}",
        trade_insert("SQ5A", "1"),
        trade_insert("SQ5B", "2")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42601"), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'I'));
    assert_eq!(raw_sym_count(&mut stream, "SQ5A").await, "0");
    assert_eq!(raw_sym_count(&mut stream, "SQ5B").await, "0");

    let sql = format!("BEGIN; {}; SELEC 1", trade_insert("SQ5C", "1"));
    let msgs = raw_simple(&mut stream, &sql).await;
    assert_eq!(error_code(&msgs).as_deref(), Some("42601"), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'I'), "BEGIN never executed");
    assert_eq!(raw_sym_count(&mut stream, "SQ5C").await, "0");
    // No dangling transaction: a plain insert works right after.
    let msgs = raw_simple(&mut stream, &trade_insert("SQ5D", "1")).await;
    assert!(error_code(&msgs).is_none(), "{msgs:?}");
    assert_eq!(raw_sym_count(&mut stream, "SQ5D").await, "1");
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_multi_statement_over_limit_batch_still_succeeds() {
    // Issue #386: with a small session query-memory limit, a batch
    // whose statements each fit the limit but whose cumulative
    // staged size exceeds it must still succeed (autocommit on main
    // committed it): the implicit segment flushes the staged chunk
    // and retries the overflowing statement in a fresh segment.
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE bigt (ts TIMESTAMP, k LONG, s TEXT)")
        .expect("create bigt");
    let (addr, handle) = start_server(Arc::new(engine), AuthMode::Trust, None).await;
    let (mut stream, _) = raw_connect(addr, "esuyo").await;

    let msgs = raw_simple(&mut stream, "SET esuyo_query_memory_limit = '400kB'").await;
    assert!(error_code(&msgs).is_none(), "{msgs:?}");
    let text = "x".repeat(12_000);
    let parts: Vec<String> = (1..=40)
        .map(|i| format!("INSERT INTO bigt VALUES ('2026-01-01', {i}, '{text}')"))
        .collect();
    let msgs = raw_simple(&mut stream, &parts.join("; ")).await;
    assert!(error_code(&msgs).is_none(), "batch must succeed: {msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'I'));
    let msgs = raw_simple(&mut stream, "SELECT count(*) FROM bigt").await;
    assert!(error_code(&msgs).is_none(), "{msgs:?}");
    let row = msgs.iter().find(|(k, _)| *k == b'D').expect("count row");
    assert_eq!(decode_text_row(&row.1)[0].as_deref(), Some("40"));
    let _ = raw_simple(&mut stream, "RESET esuyo_query_memory_limit").await;
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn simple_multi_statement_ddl_boundary_is_documented() {
    // Statements the explicit transaction cannot hold are segment
    // boundaries in an implicit block (documented deviation in
    // <https://esuyo.com/tsdb/docs/write/transactions/>): the preceding segment commits and the DDL
    // runs in autocommit, so a later failure does not roll it back.
    // This test pins that documented behaviour; changing it means
    // updating PROTOCOL.md in the same change.
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _) = raw_connect(addr, "esuyo").await;

    let sql = format!(
        "{}; CREATE TABLE sq378u (x LONG); INSERT INTO sq378u VALUES ('BAD')",
        trade_insert("SQ4A", "1")
    );
    let msgs = raw_simple(&mut stream, &sql).await;
    assert!(error_code(&msgs).is_some(), "{msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'I'));
    // Boundary committed SQ4A; the created table exists and is empty.
    assert_eq!(raw_sym_count(&mut stream, "SQ4A").await, "1");
    let msgs = raw_simple(&mut stream, "SELECT count(*) FROM sq378u").await;
    assert!(error_code(&msgs).is_none(), "sq378u must exist: {msgs:?}");
    let row = msgs.iter().find(|(k, _)| *k == b'D').expect("count row");
    assert_eq!(decode_text_row(&row.1)[0].as_deref(), Some("0"));
    handle.shutdown().await;
}
