use super::*;

// ---------------------------------------------------------------------------
// Extended protocol: parameters, results, describe, reuse
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn extended_typed_parameters() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;

    // int8 (binary via tokio-postgres' typed prepare)
    let stmt = client
        .prepare_typed(
            "SELECT sym, qty FROM trades WHERE qty > $1 ORDER BY qty",
            &[Type::INT8],
        )
        .await
        .expect("prepare int8");
    let rows = client.query(&stmt, &[&30i64]).await.expect("int8 query");
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get::<_, String>(0), "AAPL");
    assert_eq!(rows[0].get::<_, i64>(1), 50);

    // int4
    let stmt = client
        .prepare_typed("SELECT count(*) FROM trades WHERE qty > $1", &[Type::INT4])
        .await
        .expect("prepare int4");
    let rows = client.query(&stmt, &[&60i32]).await.expect("int4 query");
    assert_eq!(rows[0].get::<_, i64>(0), 1);

    // float8
    let stmt = client
        .prepare_typed(
            "SELECT sym FROM trades WHERE px > $1 ORDER BY px",
            &[Type::FLOAT8],
        )
        .await
        .expect("prepare float8");
    let rows = client
        .query(&stmt, &[&300.0f64])
        .await
        .expect("float8 query");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get::<_, String>(0), "MSFT");

    // float4
    let stmt = client
        .prepare_typed("SELECT count(*) FROM trades WHERE px < $1", &[Type::FLOAT4])
        .await
        .expect("prepare float4");
    let rows = client
        .query(&stmt, &[&200.0f32])
        .await
        .expect("float4 query");
    assert_eq!(rows[0].get::<_, i64>(0), 3);

    // bool
    let stmt = client
        .prepare_typed("SELECT count(*) FROM trades WHERE flag = $1", &[Type::BOOL])
        .await
        .expect("prepare bool");
    let rows = client.query(&stmt, &[&true]).await.expect("bool query");
    assert_eq!(rows[0].get::<_, i64>(0), 3);
    let rows = client
        .query(&stmt, &[&false])
        .await
        .expect("bool query false");
    assert_eq!(rows[0].get::<_, i64>(0), 1);

    // text / varchar
    let stmt = client
        .prepare_typed(
            "SELECT count(*) FROM trades WHERE sym = $1",
            &[Type::VARCHAR],
        )
        .await
        .expect("prepare varchar");
    let rows = client
        .query(&stmt, &[&"AAPL"])
        .await
        .expect("varchar query");
    assert_eq!(rows[0].get::<_, i64>(0), 3);

    // NULL parameter (typed text)
    let rows = client
        .query(&stmt, &[&Option::<&str>::None])
        .await
        .expect("null param query");
    assert_eq!(rows[0].get::<_, i64>(0), 0, "sym = NULL matches nothing");

    // Untyped prepare with a string parameter (server infers the type).
    let stmt = client
        .prepare("SELECT px FROM trades WHERE sym = $1 ORDER BY ts LIMIT 1")
        .await
        .expect("prepare untyped");
    let rows = client
        .query(&stmt, &[&"MSFT"])
        .await
        .expect("untyped query");
    assert_eq!(rows[0].get::<_, f64>(0), 402.25);

    // Typed getters on every result kind.
    let stmt = client
        .prepare("SELECT qty, px, flag, sym FROM trades ORDER BY ts LIMIT 1")
        .await
        .expect("prepare mixed");
    let rows = client.query(&stmt, &[]).await.expect("mixed query");
    assert_eq!(rows[0].get::<_, i64>(0), 100);
    assert_eq!(rows[0].get::<_, f64>(1), 191.5);
    assert!(rows[0].get::<_, bool>(2));
    assert_eq!(rows[0].get::<_, String>(3), "AAPL");

    // Wrong parameter count is a client-facing error, connection survives.
    let stmt = client
        .prepare_typed("SELECT count(*) FROM trades WHERE qty > $1", &[Type::INT8])
        .await
        .expect("prepare again");
    assert!(client.query(&stmt, &[&1i64, &2i64]).await.is_err());
    let rows = client.query("SELECT 1", &[]).await.expect("still usable");
    assert_eq!(rows[0].get::<_, i32>(0), 1);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn extended_describe_before_bind_reports_types() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;

    let stmt = client
        .prepare_typed(
            "SELECT px, qty FROM trades WHERE ts > $1 AND qty < $2",
            &[Type::TIMESTAMP, Type::INT8],
        )
        .await
        .expect("prepare_typed describes");
    assert_eq!(stmt.params().len(), 2);
    assert_eq!(stmt.params()[0].oid(), Type::TIMESTAMP.oid());
    assert_eq!(stmt.params()[1].oid(), Type::INT8.oid());
    assert_eq!(stmt.columns().len(), 2);
    assert_eq!(stmt.columns()[0].type_().oid(), Type::FLOAT8.oid());
    assert_eq!(stmt.columns()[1].type_().oid(), Type::INT8.oid());

    // Describe of a non-SELECT statement reports NoData.
    let stmt = client
        .prepare("INSERT INTO trades VALUES ('2026-12-11 13:00:00', 'X', 1.0, 1, true)")
        .await
        .expect("prepare insert");
    assert!(
        stmt.columns().is_empty(),
        "INSERT describe should be NoData"
    );

    // Timestamp text parameter through extended protocol.
    // R2 now infers the timestamp column type for the bare placeholder, so
    // the text-param shape spells the text cast explicitly.
    let rows = client
        .query(
            "SELECT count(*) FROM trades WHERE ts >= ($1::text)::timestamp",
            &[&"2026-12-11 11:00:00"],
        )
        .await
        .expect("timestamp text param");
    assert_eq!(rows[0].get::<_, i64>(0), 1);
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn raw_describe_and_close() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    // Parse + Describe(statement) + Sync, without any Bind: must return
    // ParameterDescription + RowDescription and execute nothing.
    let mut wire = parse_msg(
        "s1",
        "SELECT px FROM trades WHERE qty > $1",
        &[Type::INT8.oid()],
    );
    wire.extend(describe_msg(b'S', "s1"));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write");
    let msgs = read_until_ready(&mut stream).await;
    assert_eq!(count_kind(&msgs, b'1'), 1, "ParseComplete: {msgs:?}");
    assert_eq!(count_kind(&msgs, b't'), 1, "ParameterDescription expected");
    assert_eq!(count_kind(&msgs, b'T'), 1, "RowDescription expected");
    assert_eq!(count_kind(&msgs, b'D'), 0, "Describe must not execute");
    // ParameterDescription payload: i16 count, then oids.
    let (_, payload) = msgs.iter().find(|(k, _)| *k == b't').expect("paramdesc");
    let n = i16::from_be_bytes([payload[0], payload[1]]);
    assert_eq!(n, 1);
    let oid = u32::from_be_bytes([payload[2], payload[3], payload[4], payload[5]]);
    assert_eq!(oid, Type::INT8.oid());

    // Close the named statement, then Describe it -> error; connection usable.
    let mut wire = frame(b'C', &[b'S', b's', b'1', 0]);
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write close");
    let msgs = read_until_ready(&mut stream).await;
    assert_eq!(
        count_kind(&msgs, b'3'),
        1,
        "CloseComplete expected: {msgs:?}"
    );
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn raw_portal_suspension_honours_max_rows() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    // Insert 3 more rows -> trades has 7 rows total.
    let msgs = raw_simple(
        &mut stream,
        "INSERT INTO trades VALUES ('2026-12-11 12:00:00','TSLA',1.0,1,true),\
         ('2026-12-11 12:01:00','TSLA',2.0,2,true),('2026-12-11 12:02:00','TSLA',3.0,3,true)",
    )
    .await;
    assert!(error_code(&msgs).is_none(), "insert failed: {msgs:?}");

    let mut wire = parse_msg("", "SELECT qty FROM trades ORDER BY ts", &[]);
    wire.extend(bind_msg("", "", &[], &[], &[]));
    stream.write_all(&wire).await.expect("write parse/bind");
    stream.write_all(&flush_msg()).await.expect("flush");

    // Execute in slices of 3: expect PortalSuspended ('s') twice, then
    // CommandComplete on the final slice. No Sync between slices so the
    // unnamed portal stays alive.
    let mut total = 0usize;
    let mut suspended = 0usize;
    loop {
        stream
            .write_all(&execute_msg("", 3))
            .await
            .expect("execute");
        stream.write_all(&flush_msg()).await.expect("flush");
        // Read until PortalSuspended or CommandComplete.
        let mut batch = Vec::new();
        loop {
            let (kind, payload) = read_backend_msg(&mut stream).await.expect("backend msg");
            let done = kind == b's' || kind == b'C';
            if kind == b'D' {
                total += 1;
            }
            batch.push((kind, payload));
            if done {
                break;
            }
        }
        if batch.iter().any(|(k, _)| *k == b's') {
            suspended += 1;
            if suspended > 10 {
                panic!("portal never finishes; fetched {total} rows so far");
            }
        } else {
            break;
        }
    }
    assert_eq!(total, 7, "all rows fetched across suspensions");
    assert!(
        suspended >= 2,
        "expected multiple suspensions, got {suspended}"
    );

    // End the implicit transaction cleanly.
    stream.write_all(&sync_msg()).await.expect("sync");
    let msgs = read_until_ready(&mut stream).await;
    assert_eq!(ready_status(&msgs), Some(b'I'));
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn raw_deallocate_all_keeps_suspended_portal() {
    // #655 (PostgreSQL 18.7): DEALLOCATE ALL removes prepared
    // statements only. A portal already bound to one, suspended
    // mid-stream inside a transaction block, keeps streaming its
    // bound result; the name re-Parses at once; the portal dies
    // at COMMIT.
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    async fn roundtrip(stream: &mut TcpStream, wire: Vec<u8>) -> Vec<(u8, Vec<u8>)> {
        stream.write_all(&wire).await.expect("write");
        read_until_ready(stream).await
    }
    fn rows_of(msgs: &[(u8, Vec<u8>)]) -> Vec<String> {
        msgs.iter()
            .filter(|(k, _)| *k == b'D')
            .map(|(_, p)| decode_text_row(p)[0].clone().unwrap_or_default())
            .collect()
    }

    let msgs = raw_simple(&mut stream, "BEGIN").await;
    assert!(error_code(&msgs).is_none(), "begin: {msgs:?}");
    let msgs = roundtrip(&mut stream, {
        let mut w = parse_msg("s", "SELECT qty FROM trades ORDER BY ts", &[]);
        w.extend(sync_msg());
        w
    })
    .await;
    assert!(error_code(&msgs).is_none(), "parse s: {msgs:?}");
    let msgs = roundtrip(&mut stream, {
        let mut w = bind_msg("p", "s", &[], &[], &[]);
        w.extend(sync_msg());
        w
    })
    .await;
    assert!(error_code(&msgs).is_none(), "bind p: {msgs:?}");
    let msgs = roundtrip(&mut stream, {
        let mut w = execute_msg("p", 1);
        w.extend(sync_msg());
        w
    })
    .await;
    assert!(error_code(&msgs).is_none(), "first slice: {msgs:?}");
    assert!(
        msgs.iter().any(|(k, _)| *k == b's'),
        "expected PortalSuspended: {msgs:?}"
    );
    assert_eq!(rows_of(&msgs), vec!["100".to_string()]);

    let msgs = raw_simple(&mut stream, "DEALLOCATE ALL").await;
    assert!(error_code(&msgs).is_none(), "deallocate all: {msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'T'), "still in tx: {msgs:?}");

    // The suspended portal keeps streaming its bound result.
    let msgs = roundtrip(&mut stream, {
        let mut w = execute_msg("p", 0);
        w.extend(sync_msg());
        w
    })
    .await;
    assert!(error_code(&msgs).is_none(), "rest of portal: {msgs:?}");
    assert_eq!(
        rows_of(&msgs),
        vec!["50".to_string(), "25".to_string(), "10".to_string()],
        "portal must keep streaming after DEALLOCATE ALL: {msgs:?}"
    );

    // The deallocated name re-Parses cleanly in the same transaction.
    let msgs = roundtrip(&mut stream, {
        let mut w = parse_msg("s", "SELECT 99", &[]);
        w.extend(bind_msg("", "s", &[], &[], &[]));
        w.extend(execute_msg("", 0));
        w.extend(sync_msg());
        w
    })
    .await;
    assert!(error_code(&msgs).is_none(), "reparsed s: {msgs:?}");
    assert_eq!(rows_of(&msgs), vec!["99".to_string()]);

    let msgs = raw_simple(&mut stream, "COMMIT").await;
    assert!(error_code(&msgs).is_none(), "commit: {msgs:?}");
    assert_eq!(ready_status(&msgs), Some(b'I'));

    // The portal died at transaction end (portal-name tracking was
    // not cleared by DEALLOCATE ALL, so cleanup still removed it).
    let msgs = roundtrip(&mut stream, {
        let mut w = execute_msg("p", 0);
        w.extend(sync_msg());
        w
    })
    .await;
    assert_eq!(error_code(&msgs).as_deref(), Some("34000"), "{msgs:?}");
    handle.shutdown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn raw_binary_parameters_and_results() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    // Binary timestamp param (2026-12-11 10:00:30 UTC) + binary float8 param,
    // binary results.
    let ts_us = pg_us(2026, 12, 11, 10, 0, 30);
    let mut wire = parse_msg(
        "",
        "SELECT ts, px, qty, sym, flag FROM trades WHERE ts >= $1 AND px > $2 ORDER BY ts",
        &[Type::TIMESTAMP.oid(), Type::FLOAT8.oid()],
    );
    wire.extend(bind_msg(
        "",
        "",
        &[1, 1],
        &[
            Some(ts_us.to_be_bytes().to_vec()),
            Some(191.75f64.to_be_bytes().to_vec()),
        ],
        &[1],
    ));
    wire.extend(execute_msg("", 0));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write");
    let msgs = read_until_ready(&mut stream).await;
    assert!(error_code(&msgs).is_none(), "binary query failed: {msgs:?}");
    let data_rows: Vec<&Vec<u8>> = msgs
        .iter()
        .filter(|(k, _)| *k == b'D')
        .map(|(_, p)| p)
        .collect();
    // AAPL@10:00:30, MSFT@10:01:00 and AAPL@11:00 all match px > 191.75.
    assert_eq!(data_rows.len(), 3, "rows: {msgs:?}");

    let first = decode_raw_row(data_rows[0]);
    assert_eq!(first.len(), 5);
    // ts binary: i64 µs since 2000-01-01 == our parameter value.
    let ts = i64::from_be_bytes(
        first[0]
            .as_deref()
            .expect("ts")
            .try_into()
            .expect("8 bytes"),
    );
    assert_eq!(ts, ts_us);
    let px = f64::from_be_bytes(
        first[1]
            .as_deref()
            .expect("px")
            .try_into()
            .expect("8 bytes"),
    );
    assert_eq!(px, 192.0);
    let qty = i64::from_be_bytes(
        first[2]
            .as_deref()
            .expect("qty")
            .try_into()
            .expect("8 bytes"),
    );
    assert_eq!(qty, 50);
    assert_eq!(first[3].as_deref(), Some(b"AAPL".as_slice()));
    assert_eq!(first[4].as_deref(), Some(&[1u8][..]));

    let second = decode_raw_row(data_rows[1]);
    assert_eq!(second[3].as_deref(), Some(b"MSFT".as_slice()));
    assert_eq!(second[4].as_deref(), Some(&[0u8][..]));

    // Text-format result for the same row shows the formatted timestamp.
    let mut wire = parse_msg("", "SELECT ts FROM trades ORDER BY ts LIMIT 1", &[]);
    wire.extend(bind_msg("", "", &[], &[], &[0]));
    wire.extend(execute_msg("", 0));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write text");
    let msgs = read_until_ready(&mut stream).await;
    let row = msgs.iter().find(|(k, _)| *k == b'D').expect("data row");
    let values = decode_text_row(&row.1);
    assert_eq!(values[0].as_deref(), Some("2026-12-11 10:00:00"));
    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// #596: a transaction-ending statement must leave the SAME wire
// transaction state ('I'/'T'/'E' in ReadyForQuery) and session
// usability on the simple and extended protocols, whether it
// succeeds or fails. The reported case: a prepared COMMIT that
// fails with 40001 (concurrent ALTER) ended the engine block, but
// the extended protocol reported 'E' and every later statement
// got 25P02, while the simple protocol reported 'I'.
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum TxProto {
    Simple,
    Extended,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct TxOutcome {
    error: Option<String>,
    ready: Option<u8>,
    tag: Option<String>,
}

fn tx_outcome(msgs: &[(u8, Vec<u8>)]) -> TxOutcome {
    TxOutcome {
        error: error_code(msgs),
        ready: ready_status(msgs),
        tag: msgs
            .iter()
            .find(|(kind, _)| *kind == b'C')
            .map(|(_, body)| {
                String::from_utf8_lossy(body)
                    .trim_end_matches('\0')
                    .to_string()
            }),
    }
}

fn tx_ok(ready: u8, tag: &str) -> TxOutcome {
    TxOutcome {
        error: None,
        ready: Some(ready),
        tag: Some(tag.to_string()),
    }
}

fn tx_err(code: &str, ready: u8) -> TxOutcome {
    TxOutcome {
        error: Some(code.to_string()),
        ready: Some(ready),
        tag: None,
    }
}

/// One extended-protocol cycle for `sql` (unnamed Parse/Bind/
/// Execute/Sync — the prepared-statement path psycopg takes with
/// `prepare=True`, and the same `do_query` a named statement uses).
async fn ext_cycle(stream: &mut TcpStream, sql: &str) -> Vec<(u8, Vec<u8>)> {
    let mut wire = parse_msg("", sql, &[]);
    wire.extend(bind_msg("", "", &[], &[], &[]));
    wire.extend(execute_msg("", 0));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write extended cycle");
    read_until_ready(stream).await
}

async fn proto_exec(proto: TxProto, stream: &mut TcpStream, sql: &str) -> TxOutcome {
    let msgs = match proto {
        TxProto::Simple => raw_simple(stream, sql).await,
        TxProto::Extended => ext_cycle(stream, sql).await,
    };
    tx_outcome(&msgs)
}

async fn observer_exec(observer: &mut Client, sql: &str) {
    observer
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("observer {sql:?}: {e}"));
}

async fn observer_count(observer: &mut Client, table: &str) -> i64 {
    let rows = simple_text_rows(observer, &format!("SELECT COUNT(*) FROM {table}")).await;
    rows[0][0]
        .as_deref()
        .expect("count column")
        .parse::<i64>()
        .expect("count value")
}

async fn observer_alter(observer: &mut Client, table: &str) {
    observer_exec(
        observer,
        &format!("ALTER TABLE {table} ADD COLUMN extra LONG DEFAULT 0"),
    )
    .await;
}

/// #596 table test: both protocols, every transaction-ending
/// statement, success and failure. Each row runs the identical
/// statement sequence on a simple-protocol connection and on an
/// extended-protocol (prepared) connection and asserts the same
/// (error, ReadyForQuery byte, command tag) outcomes, plus the
/// expected PG outcome per row.
#[tokio::test(flavor = "multi_thread")]
async fn tx_end_state_agrees_simple_and_extended_596() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let mut observer = connect_ok(addr, "esuyo", None).await;
    let protos = [TxProto::Simple, TxProto::Extended];
    let mut cases_run = 0usize;

    // Rows: a COMMIT/END/COMMIT AND CHAIN whose publish fails with
    // 40001 (concurrent ALTER under the staged INSERT). The block
    // is OVER: ReadyForQuery must be 'I' and the next BEGIN must
    // work (the retry loop the issue asks for).
    for word in ["COMMIT", "END", "COMMIT AND CHAIN"] {
        let mut per_proto: Vec<Vec<TxOutcome>> = Vec::new();
        for (pi, proto) in protos.iter().enumerate() {
            let table = format!("t596fail_{pi}_{}", word.replace(' ', "_").to_lowercase());
            observer_exec(
                &mut observer,
                &format!("CREATE TABLE {table} (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)"),
            )
            .await;
            let (mut stream, _) = raw_connect(addr, "esuyo").await;
            let mut seq = Vec::new();
            seq.push(proto_exec(*proto, &mut stream, "BEGIN").await);
            seq.push(
                proto_exec(
                    *proto,
                    &mut stream,
                    &format!("INSERT INTO {table} VALUES (1, '2026-12-01 01:00:00', 'A', 1.5)"),
                )
                .await,
            );
            observer_alter(&mut observer, &table).await;
            seq.push(proto_exec(*proto, &mut stream, word).await);
            seq.push(proto_exec(*proto, &mut stream, "BEGIN").await);
            seq.push(proto_exec(*proto, &mut stream, "ROLLBACK").await);
            assert_eq!(
                observer_count(&mut observer, &table).await,
                0,
                "{word} via {proto:?} published discarded rows"
            );
            per_proto.push(seq);
            cases_run += 1;
        }
        let expected = vec![
            tx_ok(b'T', "BEGIN"),
            tx_ok(b'T', "INSERT 0 1"),
            tx_err("40001", b'I'),
            tx_ok(b'T', "BEGIN"),
            tx_ok(b'I', "ROLLBACK"),
        ];
        assert_eq!(per_proto[0], expected, "{word} simple outcomes");
        assert_eq!(
            per_proto[1], expected,
            "{word} extended outcomes (no 25P02 after failed COMMIT)"
        );
        assert_eq!(per_proto[0], per_proto[1], "{word}: protocols disagree");
    }

    // Rows: successful transaction endings, plain and AND CHAIN.
    // (word, tag, ready after word, chained?)
    for (word, tag, ready, chained) in [
        ("COMMIT", "COMMIT", b'I', false),
        ("END", "COMMIT", b'I', false),
        ("ROLLBACK", "ROLLBACK", b'I', false),
        ("COMMIT AND CHAIN", "COMMIT", b'T', true),
        ("ROLLBACK AND CHAIN", "ROLLBACK", b'T', true),
        ("COMMIT AND NO CHAIN", "COMMIT", b'I', false),
    ] {
        let mut per_proto: Vec<Vec<TxOutcome>> = Vec::new();
        for (pi, proto) in protos.iter().enumerate() {
            let table = format!("t596ok_{pi}_{}", word.replace(' ', "_").to_lowercase());
            observer_exec(
                &mut observer,
                &format!("CREATE TABLE {table} (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)"),
            )
            .await;
            let (mut stream, _) = raw_connect(addr, "esuyo").await;
            let ins1 = format!("INSERT INTO {table} VALUES (1, '2026-12-01 01:00:00', 'A', 1.5)");
            let ins2 = format!("INSERT INTO {table} VALUES (2, '2026-12-02 01:00:00', 'B', 2.5)");
            let mut seq = Vec::new();
            seq.push(proto_exec(*proto, &mut stream, "BEGIN").await);
            seq.push(proto_exec(*proto, &mut stream, &ins1).await);
            seq.push(proto_exec(*proto, &mut stream, word).await);
            if chained {
                // The chain started a fresh block: this INSERT
                // stages, and the ROLLBACK discards only it.
                seq.push(proto_exec(*proto, &mut stream, &ins2).await);
                seq.push(proto_exec(*proto, &mut stream, "ROLLBACK").await);
            } else {
                // The block ended: a new BEGIN works at once.
                seq.push(proto_exec(*proto, &mut stream, "BEGIN").await);
                seq.push(proto_exec(*proto, &mut stream, "ROLLBACK").await);
            }
            // END is COMMIT (tag COMMIT, row publishes); only the
            // ROLLBACK forms discard the staged row.
            let want_count = if word.starts_with("ROLLBACK") { 0 } else { 1 };
            assert_eq!(
                observer_count(&mut observer, &table).await,
                want_count,
                "{word} via {proto:?}"
            );
            per_proto.push(seq);
            cases_run += 1;
        }
        let mut expected = vec![
            tx_ok(b'T', "BEGIN"),
            tx_ok(b'T', "INSERT 0 1"),
            tx_ok(ready, tag),
        ];
        if chained {
            expected.push(tx_ok(b'T', "INSERT 0 1"));
            expected.push(tx_ok(b'I', "ROLLBACK"));
        } else {
            expected.push(outcome_begin());
            expected.push(tx_ok(b'I', "ROLLBACK"));
        }
        assert_eq!(per_proto[0], expected, "{word} simple outcomes");
        assert_eq!(per_proto[1], expected, "{word} extended outcomes");
        assert_eq!(per_proto[0], per_proto[1], "{word}: protocols disagree");
    }

    // Rows: endings of an aborted block. COMMIT answers with the
    // ROLLBACK tag; readiness after a plain ending is 'I', after
    // AND CHAIN a fresh block is open ('T').
    for (word, tag, ready, chained) in [
        ("COMMIT", "ROLLBACK", b'I', false),
        ("ROLLBACK", "ROLLBACK", b'I', false),
        ("COMMIT AND CHAIN", "ROLLBACK", b'T', true),
        ("ROLLBACK AND CHAIN", "ROLLBACK", b'T', true),
    ] {
        let mut per_proto: Vec<Vec<TxOutcome>> = Vec::new();
        for (pi, proto) in protos.iter().enumerate() {
            let table = format!("t596ab_{pi}_{}", word.replace(' ', "_").to_lowercase());
            observer_exec(
                &mut observer,
                &format!("CREATE TABLE {table} (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)"),
            )
            .await;
            let (mut stream, _) = raw_connect(addr, "esuyo").await;
            let mut seq = Vec::new();
            seq.push(proto_exec(*proto, &mut stream, "BEGIN").await);
            seq.push(
                proto_exec(
                    *proto,
                    &mut stream,
                    &format!("INSERT INTO {table}_nope VALUES (1)"),
                )
                .await,
            );
            seq.push(proto_exec(*proto, &mut stream, "SELECT 1").await);
            seq.push(proto_exec(*proto, &mut stream, word).await);
            seq.push(proto_exec(*proto, &mut stream, "ROLLBACK").await);
            per_proto.push(seq);
            cases_run += 1;
        }
        let expected = vec![
            tx_ok(b'T', "BEGIN"),
            tx_err("42P01", b'E'),
            tx_err("25P02", b'E'),
            tx_ok(ready, tag),
            // Plain endings: ROLLBACK is a no-tx notice, still 'I'
            // with the ROLLBACK tag. Chained endings: the ROLLBACK
            // ends the fresh chained block, also 'I'/ROLLBACK.
            tx_ok(b'I', "ROLLBACK"),
        ];
        assert_eq!(per_proto[0], expected, "aborted {word} simple outcomes");
        assert_eq!(per_proto[1], expected, "aborted {word} extended outcomes");
        assert_eq!(
            per_proto[0], per_proto[1],
            "aborted {word}: protocols disagree"
        );
        let _ = chained;
    }

    // Rows: AND CHAIN outside a transaction block is an error in
    // PostgreSQL (25P01), leaving the session idle and usable.
    for word in ["COMMIT AND CHAIN", "ROLLBACK AND CHAIN"] {
        let mut per_proto: Vec<Vec<TxOutcome>> = Vec::new();
        for proto in protos {
            let (mut stream, _) = raw_connect(addr, "esuyo").await;
            let mut seq = Vec::new();
            seq.push(proto_exec(proto, &mut stream, word).await);
            seq.push(proto_exec(proto, &mut stream, "BEGIN").await);
            seq.push(proto_exec(proto, &mut stream, "ROLLBACK").await);
            per_proto.push(seq);
            cases_run += 1;
        }
        let expected = vec![
            tx_err("25P01", b'I'),
            tx_ok(b'T', "BEGIN"),
            tx_ok(b'I', "ROLLBACK"),
        ];
        assert_eq!(per_proto[0], expected, "no-tx {word} simple outcomes");
        assert_eq!(per_proto[1], expected, "no-tx {word} extended outcomes");
    }

    // Row: an autocommit statement error leaves 'I' on both
    // protocols (the reconcile must not invent a transaction).
    for (pi, proto) in protos.iter().enumerate() {
        let table = format!("t596ac_{pi}");
        observer_exec(
            &mut observer,
            &format!("CREATE TABLE {table} (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)"),
        )
        .await;
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        let bad = proto_exec(*proto, &mut stream, "INSERT INTO t596_nope VALUES (1)").await;
        assert_eq!(bad, tx_err("42P01", b'I'), "autocommit error via {proto:?}");
        let begin = proto_exec(*proto, &mut stream, "BEGIN").await;
        assert_eq!(
            begin,
            outcome_begin(),
            "BEGIN after autocommit error via {proto:?}"
        );
        let _ = proto_exec(*proto, &mut stream, "ROLLBACK").await;
        cases_run += 1;
    }

    assert!(
        cases_run >= 20,
        "table test must cover many protocol cases, ran {cases_run}"
    );
    handle.shutdown().await;
}

fn outcome_begin() -> TxOutcome {
    tx_ok(b'T', "BEGIN")
}

/// #596 pipelined rows (extended protocol): messages sent before
/// the Sync that follows an error are consumed silently until
/// Sync (PostgreSQL pipeline semantics), and the ReadyForQuery
/// byte at that Sync reflects the engine state — 'I' after a
/// failed COMMIT ended the block, 'E' while an aborted block is
/// still open.
#[tokio::test(flavor = "multi_thread")]
async fn pipelined_after_tx_end_error_skips_until_sync_596() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let mut observer = connect_ok(addr, "esuyo", None).await;
    observer_exec(
        &mut observer,
        "CREATE TABLE t596pipe (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    )
    .await;
    let (mut stream, _) = raw_connect(addr, "esuyo").await;

    assert_eq!(
        tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
        tx_ok(b'T', "BEGIN")
    );
    assert_eq!(
        tx_outcome(
            &ext_cycle(
                &mut stream,
                "INSERT INTO t596pipe VALUES (1, '2026-12-01 01:00:00', 'A', 1.5)",
            )
            .await
        ),
        tx_ok(b'T', "INSERT 0 1")
    );
    observer_alter(&mut observer, "t596pipe").await;

    // One write: failed COMMIT cycle, then BEGIN and INSERT
    // cycles, then a single Sync. Only the COMMIT cycle answers
    // (ParseComplete, BindComplete, ErrorResponse); the rest of
    // the pipeline is skipped, and Sync reports idle.
    let cycle = |sql: &str| {
        let mut wire = parse_msg("", sql, &[]);
        wire.extend(bind_msg("", "", &[], &[], &[]));
        wire.extend(execute_msg("", 0));
        wire
    };
    let mut wire = cycle("COMMIT");
    wire.extend(cycle("BEGIN"));
    wire.extend(cycle(
        "INSERT INTO t596pipe VALUES (2, '2026-12-02 01:00:00', 'B', 2.5, 9)",
    ));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write pipeline");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    assert_eq!(
        kinds,
        vec![b'1', b'2', b'E', b'Z'],
        "pipeline after failed COMMIT: only the failing cycle answers: {msgs:?}"
    );
    assert_eq!(error_code(&msgs).as_deref(), Some("40001"));
    assert_eq!(ready_status(&msgs), Some(b'I'));
    assert_eq!(
        observer_count(&mut observer, "t596pipe").await,
        0,
        "pipelined INSERT after failed COMMIT must not execute"
    );

    // The session is usable in the next cycle, as the issue asks.
    assert_eq!(
        tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
        tx_ok(b'T', "BEGIN")
    );
    // An error inside the block, with a ROLLBACK pipelined before
    // the Sync: the ROLLBACK is skipped, Sync still reports the
    // aborted block ('E'), and the next cycle's ROLLBACK ends it.
    let mut wire = cycle("INSERT INTO t596_nope VALUES (1)");
    wire.extend(cycle("ROLLBACK"));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write pipeline2");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    assert_eq!(
        kinds,
        vec![b'1', b'2', b'E', b'Z'],
        "pipelined ROLLBACK after an error is skipped until Sync: {msgs:?}"
    );
    assert_eq!(ready_status(&msgs), Some(b'E'));
    assert_eq!(
        tx_outcome(&ext_cycle(&mut stream, "ROLLBACK").await),
        tx_ok(b'I', "ROLLBACK")
    );
    assert_eq!(
        tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
        tx_ok(b'T', "BEGIN")
    );
    let _ = ext_cycle(&mut stream, "ROLLBACK").await;

    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// #622: after ANY transaction end, no portal or in-transaction
// prepared statement may still read or write the ended
// transaction's data. PostgreSQL destroys portals at every
// transaction end and rolls back statements prepared inside a
// discarded block; statements prepared outside (or carried by a
// successful COMMIT) survive and run fresh on a new Bind.
// ---------------------------------------------------------------------------

async fn ext_execute_only(stream: &mut TcpStream, portal: &str) -> Vec<(u8, Vec<u8>)> {
    let mut wire = execute_msg(portal, 0);
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write execute-only");
    read_until_ready(stream).await
}

async fn ext_describe_stmt(stream: &mut TcpStream, stmt: &str) -> Vec<(u8, Vec<u8>)> {
    let mut wire = describe_msg(b'S', stmt);
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write describe");
    read_until_ready(stream).await
}

async fn ext_parse_named(stream: &mut TcpStream, stmt: &str, sql: &str) {
    let mut wire = parse_msg(stmt, sql, &[]);
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write parse");
    let msgs = read_until_ready(stream).await;
    assert!(error_code(&msgs).is_none(), "parse {stmt}: {msgs:?}");
}

async fn ext_bind_only(stream: &mut TcpStream, portal: &str, stmt: &str) {
    let mut wire = bind_msg(portal, stmt, &[], &[], &[]);
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write bind");
    let msgs = read_until_ready(stream).await;
    assert!(error_code(&msgs).is_none(), "bind {portal}: {msgs:?}");
}

async fn ext_bind_execute_named(
    stream: &mut TcpStream,
    portal: &str,
    stmt: &str,
) -> Vec<(u8, Vec<u8>)> {
    let mut wire = bind_msg(portal, stmt, &[], &[], &[]);
    wire.extend(execute_msg(portal, 0));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write bind-execute");
    read_until_ready(stream).await
}

#[tokio::test(flavor = "multi_thread")]
async fn tx_end_kills_portals_and_intx_statements_622() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let mut observer = connect_ok(addr, "esuyo", None).await;

    // Common setup: BEGIN, staged INSERT into o, named statement
    // s2 (INSERT into t) parsed and bound to portal p2 inside the
    // transaction, never executed.
    async fn setup(
        addr: std::net::SocketAddr,
        observer: &mut Client,
        idx: usize,
    ) -> (TcpStream, String, String) {
        let t = format!("t622_{idx}");
        let o = format!("o622_{idx}");
        observer_exec(
            observer,
            &format!("CREATE TABLE {t} (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)"),
        )
        .await;
        observer_exec(observer, &format!("CREATE TABLE {o} (id LONG)")).await;
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
            tx_ok(b'T', "BEGIN")
        );
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, &format!("INSERT INTO {o} VALUES (1)")).await),
            tx_ok(b'T', "INSERT 0 1")
        );
        ext_parse_named(
            &mut stream,
            "s2",
            &format!("INSERT INTO {t} VALUES (2, '2026-12-02 01:00:00', 'B', 2.5)"),
        )
        .await;
        ext_bind_only(&mut stream, "p2", "s2").await;
        (stream, t, o)
    }

    // (a) Failed COMMIT publish (40001): the portal dies with the
    // transaction (executing it publishes nothing); the prepared
    // statement is session-owned (#632, PG 18.7 measured) and
    // survives — it can only run via a fresh Bind.
    {
        let (mut stream, t, o) = setup(addr, &mut observer, 0).await;
        observer_alter(&mut observer, &o).await;
        let out = tx_outcome(&ext_cycle(&mut stream, "COMMIT").await);
        assert_eq!(out, tx_err("40001", b'I'), "failed COMMIT");
        let msgs = ext_execute_only(&mut stream, "p2").await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("34000"),
            "leftover portal after failed COMMIT: {msgs:?}"
        );
        assert_eq!(ready_status(&msgs), Some(b'I'));
        let msgs = ext_describe_stmt(&mut stream, "s2").await;
        assert!(
            error_code(&msgs).is_none(),
            "session-owned statement survives failed COMMIT: {msgs:?}"
        );
        assert_eq!(
            observer_count(&mut observer, &t).await,
            0,
            "row 2 published"
        );
        // A fresh Bind+Execute is a new, client-requested
        // execution in the new (autocommit) transaction.
        let msgs = ext_bind_execute_named(&mut stream, "p3", "s2").await;
        assert!(error_code(&msgs).is_none(), "fresh Bind: {msgs:?}");
        assert_eq!(observer_count(&mut observer, &t).await, 1);
        assert_eq!(
            observer_count(&mut observer, &o).await,
            0,
            "staged o row leaked"
        );
    }

    // (b) Failed COMMIT pipelined with Close(P)/Close(S) before
    // Sync: Close answers CloseComplete (PG shape) and the
    // portal/statement are gone afterwards.
    {
        let (mut stream, t, o) = setup(addr, &mut observer, 1).await;
        observer_alter(&mut observer, &o).await;
        let mut wire = parse_msg("", "COMMIT", &[]);
        wire.extend(bind_msg("", "", &[], &[], &[]));
        wire.extend(execute_msg("", 0));
        wire.extend(frame(b'C', &[b'P', b'p', b'2', 0]));
        wire.extend(frame(b'C', &[b'S', b's', b'2', 0]));
        wire.extend(sync_msg());
        stream.write_all(&wire).await.expect("write pipeline close");
        let msgs = read_until_ready(&mut stream).await;
        assert_eq!(error_code(&msgs).as_deref(), Some("40001"), "{msgs:?}");
        assert_eq!(count_kind(&msgs, b'3'), 2, "CloseComplete x2: {msgs:?}");
        assert_eq!(ready_status(&msgs), Some(b'I'));
        let msgs = ext_execute_only(&mut stream, "p2").await;
        assert_eq!(error_code(&msgs).as_deref(), Some("34000"), "{msgs:?}");
        assert_eq!(observer_count(&mut observer, &t).await, 0);
    }

    // (c) Plain ROLLBACK: portal dies, statement survives (#632).
    {
        let (mut stream, t, _o) = setup(addr, &mut observer, 2).await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK").await),
            tx_ok(b'I', "ROLLBACK")
        );
        let msgs = ext_execute_only(&mut stream, "p2").await;
        assert_eq!(error_code(&msgs).as_deref(), Some("34000"), "{msgs:?}");
        let msgs = ext_describe_stmt(&mut stream, "s2").await;
        assert!(
            error_code(&msgs).is_none(),
            "session-owned statement survives ROLLBACK: {msgs:?}"
        );
        assert_eq!(observer_count(&mut observer, &t).await, 0);
    }

    // (d) Successful COMMIT: the portal still dies, but the
    // in-block statement survives and runs fresh on a new Bind.
    {
        let (mut stream, t, _o) = setup(addr, &mut observer, 3).await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "COMMIT").await),
            tx_ok(b'I', "COMMIT")
        );
        let msgs = ext_execute_only(&mut stream, "p2").await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("34000"),
            "portal must die at COMMIT too: {msgs:?}"
        );
        assert_eq!(
            observer_count(&mut observer, &t).await,
            0,
            "portal executed at COMMIT"
        );
        let msgs = ext_describe_stmt(&mut stream, "s2").await;
        assert!(
            error_code(&msgs).is_none(),
            "statement survives COMMIT: {msgs:?}"
        );
        let msgs = ext_bind_execute_named(&mut stream, "p3", "s2").await;
        assert!(
            error_code(&msgs).is_none(),
            "fresh Bind after COMMIT: {msgs:?}"
        );
        assert_eq!(observer_count(&mut observer, &t).await, 1);
    }

    // (e) Statement prepared OUTSIDE a transaction survives its
    // ROLLBACK and runs fresh; a portal bound in autocommit dies
    // at that cycle's Sync (implicit transaction end).
    {
        let t = "t622_4".to_string();
        observer_exec(
            &mut observer,
            &format!("CREATE TABLE {t} (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)"),
        )
        .await;
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        ext_parse_named(
            &mut stream,
            "s_out",
            &format!("INSERT INTO {t} VALUES (9, '2026-12-09 01:00:00', 'C', 9.5)"),
        )
        .await;
        ext_bind_only(&mut stream, "p_out", "s_out").await;
        let msgs = ext_execute_only(&mut stream, "p_out").await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("34000"),
            "autocommit portal must die at Sync: {msgs:?}"
        );
        assert_eq!(observer_count(&mut observer, &t).await, 0);
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
            tx_ok(b'T', "BEGIN")
        );
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK").await),
            tx_ok(b'I', "ROLLBACK")
        );
        let msgs = ext_bind_execute_named(&mut stream, "p_new", "s_out").await;
        assert!(
            error_code(&msgs).is_none(),
            "outside-tx statement runs fresh: {msgs:?}"
        );
        assert_eq!(observer_count(&mut observer, &t).await, 1);
    }

    // (f) Savepoint: portals created after the savepoint die at
    // ROLLBACK TO; a portal bound before it survives; prepared
    // statements are session-owned and survive (#632).
    {
        let t = "t622_5".to_string();
        observer_exec(
            &mut observer,
            &format!("CREATE TABLE {t} (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)"),
        )
        .await;
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        ext_parse_named(
            &mut stream,
            "s_pre",
            &format!("INSERT INTO {t} VALUES (7, '2026-12-07 01:00:00', 'D', 7.5)"),
        )
        .await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
            tx_ok(b'T', "BEGIN")
        );
        ext_bind_only(&mut stream, "p_pre", "s_pre").await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "SAVEPOINT sp").await),
            tx_ok(b'T', "SAVEPOINT")
        );
        ext_parse_named(
            &mut stream,
            "s_sp",
            &format!("INSERT INTO {t} VALUES (8, '2026-12-08 01:00:00', 'E', 8.5)"),
        )
        .await;
        ext_bind_only(&mut stream, "p_sp", "s_sp").await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK TO sp").await),
            tx_ok(b'T', "ROLLBACK")
        );
        // The pre-savepoint portal still executes (row 7
        // stages); the post-savepoint prepared statement is
        // session-owned and survives ROLLBACK TO (#632), so the
        // COMMIT publishes row 7 only.
        let msgs = ext_execute_only(&mut stream, "p_pre").await;
        assert!(
            error_code(&msgs).is_none(),
            "pre-savepoint portal survives: {msgs:?}"
        );
        let msgs = ext_describe_stmt(&mut stream, "s_sp").await;
        assert!(
            error_code(&msgs).is_none(),
            "session-owned statement survives ROLLBACK TO: {msgs:?}"
        );
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "COMMIT").await),
            tx_ok(b'I', "COMMIT")
        );
        assert_eq!(observer_count(&mut observer, &t).await, 1);
    }

    // (f2) The post-savepoint portal itself is gone (34000 as
    // the first post-rollback-to probe).
    {
        let t = "t622_7".to_string();
        observer_exec(
            &mut observer,
            &format!("CREATE TABLE {t} (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)"),
        )
        .await;
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
            tx_ok(b'T', "BEGIN")
        );
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "SAVEPOINT sp").await),
            tx_ok(b'T', "SAVEPOINT")
        );
        ext_parse_named(
            &mut stream,
            "s_sp",
            &format!("INSERT INTO {t} VALUES (8, '2026-12-08 01:00:00', 'E', 8.5)"),
        )
        .await;
        ext_bind_only(&mut stream, "p_sp", "s_sp").await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK TO sp").await),
            tx_ok(b'T', "ROLLBACK")
        );
        let msgs = ext_execute_only(&mut stream, "p_sp").await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("34000"),
            "post-savepoint portal: {msgs:?}"
        );
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK").await),
            tx_ok(b'I', "ROLLBACK")
        );
        assert_eq!(observer_count(&mut observer, &t).await, 0);
    }

    // (g) Implicit segment (simple multi-statement string) rolled
    // back on error: a portal bound (Flush, no Sync) before the
    // string dies with the segment.
    {
        let t = "t622_6".to_string();
        let o = "o622_6".to_string();
        observer_exec(
            &mut observer,
            &format!("CREATE TABLE {t} (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)"),
        )
        .await;
        observer_exec(&mut observer, &format!("CREATE TABLE {o} (id LONG)")).await;
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        ext_parse_named(
            &mut stream,
            "s_imp",
            &format!("INSERT INTO {t} VALUES (5, '2026-12-05 01:00:00', 'F', 5.5)"),
        )
        .await;
        let mut wire = bind_msg("p_imp", "s_imp", &[], &[], &[]);
        wire.extend(flush_msg());
        stream.write_all(&wire).await.expect("write bind+flush");
        let (kind, _) = read_backend_msg(&mut stream).await.expect("bind complete");
        assert_eq!(kind, b'2');
        let msgs = raw_simple(
            &mut stream,
            &format!("INSERT INTO {o} VALUES (1); INSERT INTO {o}_nope VALUES (1)"),
        )
        .await;
        assert!(
            error_code(&msgs).is_some(),
            "implicit segment must fail: {msgs:?}"
        );
        assert_eq!(ready_status(&msgs), Some(b'I'));
        let msgs = ext_execute_only(&mut stream, "p_imp").await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("34000"),
            "portal must die with implicit segment: {msgs:?}"
        );
        assert_eq!(observer_count(&mut observer, &t).await, 0);
        assert_eq!(observer_count(&mut observer, &o).await, 0);
    }

    // (h) A suspended portal fetched while the transaction is
    // aborted streams nothing (25P02), even though pgwire's
    // fetch path never reaches do_query's gate.
    {
        let t = "t622_8".to_string();
        observer_exec(
            &mut observer,
            &format!("CREATE TABLE {t} (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)"),
        )
        .await;
        observer_exec(
            &mut observer,
            &format!(
                "INSERT INTO {t} VALUES (1, '2026-12-01 01:00:00', 'A', 1.5), (2, '2026-12-02 01:00:00', 'B', 2.5)"
            ),
        )
        .await;
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
            tx_ok(b'T', "BEGIN")
        );
        ext_parse_named(
            &mut stream,
            "s_sel",
            &format!("SELECT id FROM {t} ORDER BY id"),
        )
        .await;
        let mut wire = bind_msg("p_sel", "s_sel", &[], &[], &[]);
        wire.extend(execute_msg("p_sel", 1));
        wire.extend(flush_msg());
        stream
            .write_all(&wire)
            .await
            .expect("write suspended execute");
        // Read until PortalSuspended ('s'): deferred BindComplete,
        // one DataRow, then suspended.
        let mut suspended = false;
        let mut rows = 0usize;
        for _ in 0..10 {
            let (kind, _) = read_backend_msg(&mut stream).await.expect("backend msg");
            if kind == b'D' {
                rows += 1;
            }
            if kind == b's' {
                suspended = true;
                break;
            }
        }
        assert!(suspended && rows == 1, "portal must suspend after 1 row");
        let out = tx_outcome(&ext_cycle(&mut stream, "INSERT INTO t622_nope VALUES (1)").await);
        assert_eq!(out.ready, Some(b'E'), "{out:?}");
        let msgs = ext_execute_only(&mut stream, "p_sel").await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("25P02"),
            "suspended fetch in aborted tx: {msgs:?}"
        );
        assert_eq!(count_kind(&msgs, b'D'), 0, "no rows streamed: {msgs:?}");
        assert_eq!(ready_status(&msgs), Some(b'E'));
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK").await),
            tx_ok(b'I', "ROLLBACK")
        );
    }

    handle.shutdown().await;
}

/// #623/#624/#635 (PostgreSQL 18.7 measured): END shares
/// COMMIT's `[WORK|TRANSACTION] [AND CHAIN|AND NO CHAIN]`
/// grammar — a chained END commits and chains inside a block
/// (25P01 outside one), any other trailing token is a 42601
/// syntax error — and Describe checks existence (34000 portal /
/// 26000 statement) before the aborted-transaction 25P02.
#[tokio::test(flavor = "multi_thread")]
async fn end_and_chain_and_describe_aborted_623_624() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let mut observer = connect_ok(addr, "esuyo", None).await;
    observer_exec(&mut observer, "CREATE TABLE t623 (id LONG)").await;

    fn error_message(msgs: &[(u8, Vec<u8>)]) -> Option<String> {
        msgs.iter()
            .find(|(kind, _)| *kind == b'E')
            .and_then(|(_, payload)| parse_fields(payload).get(&b'M').cloned())
    }

    for proto in [TxProto::Simple, TxProto::Extended] {
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        // Outside a block: chained END is 25P01, like COMMIT.
        assert_eq!(
            proto_exec(proto, &mut stream, "END AND CHAIN").await,
            tx_err("25P01", b'I'),
            "END AND CHAIN outside via {proto:?}"
        );
        assert_eq!(
            proto_exec(proto, &mut stream, "END FOO").await,
            tx_err("42601", b'I'),
            "END FOO outside via {proto:?}"
        );
        // Inside a block a chained END commits and chains.
        assert_eq!(
            proto_exec(proto, &mut stream, "BEGIN").await,
            tx_ok(b'T', "BEGIN")
        );
        assert_eq!(
            proto_exec(proto, &mut stream, "END AND CHAIN").await,
            tx_ok(b'T', "COMMIT"),
            "END AND CHAIN inside chains via {proto:?}"
        );
        assert_eq!(
            proto_exec(proto, &mut stream, "SELECT 1").await,
            tx_ok(b'T', "SELECT 1"),
            "still in the chained block via {proto:?}"
        );
        assert_eq!(
            proto_exec(proto, &mut stream, "END WORK AND CHAIN").await,
            tx_ok(b'T', "COMMIT"),
            "END WORK AND CHAIN inside chains via {proto:?}"
        );
        // AND NO CHAIN is a plain END.
        assert_eq!(
            proto_exec(proto, &mut stream, "END AND NO CHAIN").await,
            tx_ok(b'I', "COMMIT"),
            "END AND NO CHAIN ends plainly via {proto:?}"
        );
        // Trailing junk after END is a syntax error and aborts
        // the block.
        assert_eq!(
            proto_exec(proto, &mut stream, "BEGIN").await,
            tx_ok(b'T', "BEGIN")
        );
        assert_eq!(
            proto_exec(proto, &mut stream, "END FOO").await,
            tx_err("42601", b'E'),
            "END FOO inside via {proto:?}"
        );
        assert_eq!(
            proto_exec(proto, &mut stream, "SELECT 1").await,
            tx_err("25P02", b'E'),
            "block aborted by the syntax error via {proto:?}"
        );
        assert_eq!(
            proto_exec(proto, &mut stream, "ROLLBACK").await,
            tx_ok(b'I', "ROLLBACK")
        );
        // END AND CHAIN of an aborted block: chained rollback
        // ending, a fresh block starts.
        assert_eq!(
            proto_exec(proto, &mut stream, "BEGIN").await,
            tx_ok(b'T', "BEGIN")
        );
        let out = proto_exec(proto, &mut stream, "SELECT * FROM t623_nope").await;
        assert_eq!(out.ready, Some(b'E'), "{out:?}");
        assert_eq!(
            proto_exec(proto, &mut stream, "END AND CHAIN").await,
            tx_ok(b'T', "ROLLBACK"),
            "END AND CHAIN of aborted block via {proto:?}"
        );
        assert_eq!(
            proto_exec(proto, &mut stream, "ROLLBACK").await,
            tx_ok(b'I', "ROLLBACK")
        );
    }

    // #623 message shapes (simple protocol, fresh connection).
    {
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        let msgs = raw_simple(&mut stream, "END FOO").await;
        assert_eq!(
            error_message(&msgs).as_deref(),
            Some("syntax error at or near \"FOO\""),
            "{msgs:?}"
        );
        let msgs = raw_simple(&mut stream, "end foo").await;
        assert_eq!(
            error_message(&msgs).as_deref(),
            Some("syntax error at or near \"foo\""),
            "{msgs:?}"
        );
        let msgs = raw_simple(&mut stream, "END AND").await;
        assert_eq!(
            error_message(&msgs).as_deref(),
            Some("syntax error at end of input"),
            "{msgs:?}"
        );
        let msgs = raw_simple(&mut stream, "END AND CHAIN FOO").await;
        assert_eq!(
            error_message(&msgs).as_deref(),
            Some("syntax error at or near \"FOO\""),
            "{msgs:?}"
        );
        assert_eq!(ready_status(&msgs), Some(b'I'));
    }

    // #624/#635: Describe in an aborted transaction — existence
    // first (34000/26000), then 25P02 for an existing target.
    let (mut stream, _) = raw_connect(addr, "esuyo").await;
    ext_parse_named(&mut stream, "keep", "SELECT 1").await;
    assert_eq!(
        tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
        tx_ok(b'T', "BEGIN")
    );
    let out = tx_outcome(&ext_cycle(&mut stream, "SELECT * FROM t623_nope").await);
    assert_eq!(out.ready, Some(b'E'), "{out:?}");
    let msgs = ext_describe_stmt(&mut stream, "keep").await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("25P02"),
        "Describe existing statement in aborted tx: {msgs:?}"
    );
    assert_eq!(ready_status(&msgs), Some(b'E'));
    // Missing targets win over the aborted check.
    let msgs = ext_describe_stmt(&mut stream, "nope_stmt").await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("26000"),
        "Describe missing statement in aborted tx: {msgs:?}"
    );
    assert_eq!(
        error_message(&msgs).as_deref(),
        Some("prepared statement \"nope_stmt\" does not exist"),
        "{msgs:?}"
    );
    assert_eq!(ready_status(&msgs), Some(b'E'));
    let msgs = ext_describe_portal(&mut stream, "nope_portal").await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("34000"),
        "Describe missing portal in aborted tx: {msgs:?}"
    );
    assert_eq!(
        error_message(&msgs).as_deref(),
        Some("portal \"nope_portal\" does not exist"),
        "{msgs:?}"
    );
    assert_eq!(ready_status(&msgs), Some(b'E'));
    assert_eq!(
        tx_outcome(&ext_cycle(&mut stream, "ROLLBACK").await),
        tx_ok(b'I', "ROLLBACK")
    );
    // The statement itself survives the rollback (prepared
    // outside the block) and describes cleanly again.
    let msgs = ext_describe_stmt(&mut stream, "keep").await;
    assert!(
        error_code(&msgs).is_none(),
        "Describe after rollback: {msgs:?}"
    );

    // Unnamed targets on a fresh connection: PG's sent-name
    // messages (portal "" / unnamed prepared statement).
    let (mut stream, _) = raw_connect(addr, "esuyo").await;
    let msgs = ext_describe_portal(&mut stream, "").await;
    assert_eq!(error_code(&msgs).as_deref(), Some("34000"), "{msgs:?}");
    assert_eq!(
        error_message(&msgs).as_deref(),
        Some("portal \"\" does not exist"),
        "{msgs:?}"
    );
    let msgs = ext_describe_stmt(&mut stream, "").await;
    assert_eq!(error_code(&msgs).as_deref(), Some("26000"), "{msgs:?}");
    assert_eq!(
        error_message(&msgs).as_deref(),
        Some("unnamed prepared statement does not exist"),
        "{msgs:?}"
    );

    handle.shutdown().await;
}

/// #670 (PostgreSQL 18.7 measured): Describe of unnamed targets
/// in an aborted transaction — an unnamed INSERT portal bound
/// in the block describes as NoData, an unnamed SELECT portal
/// as 25P02, and an unnamed statement destroyed by its own
/// plan-error execute as 26000/34000 — and COMMIT/ROLLBACK/END
/// (and SET LOCAL) with no transaction block warn 25P01, not
/// 25001 (25001 is BEGIN inside a block, unchanged).
#[tokio::test(flavor = "multi_thread")]
async fn unnamed_describe_aborted_and_no_tx_warnings_670() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let mut observer = connect_ok(addr, "esuyo", None).await;
    observer_exec(&mut observer, "CREATE TABLE t670 (id LONG)").await;

    fn notice_code(msgs: &[(u8, Vec<u8>)]) -> Option<String> {
        msgs.iter()
            .find(|(kind, _)| *kind == b'N')
            .and_then(|(_, payload)| parse_fields(payload).get(&b'C').cloned())
    }
    fn error_message(msgs: &[(u8, Vec<u8>)]) -> Option<String> {
        msgs.iter()
            .find(|(kind, _)| *kind == b'E')
            .and_then(|(_, payload)| parse_fields(payload).get(&b'M').cloned())
    }
    // Abort the block with a NAMED statement's plan error, so
    // the unnamed objects under test are untouched by the
    // aborting cycle itself.
    async fn abort_via_named_bad(stream: &mut TcpStream) {
        ext_parse_named(stream, "bad670", "SELECT * FROM t670_nope").await;
        let out = ext_bind_execute_named(stream, "pbad670", "bad670").await;
        assert!(error_code(&out).is_some(), "abort cycle: {out:?}");
        assert_eq!(ready_status(&out), Some(b'E'), "{out:?}");
    }

    // No-transaction warnings, both protocols: PG 18.7 warns
    // 25P01 (before: 25001 — that code is BEGIN-inside-a-block).
    for proto in [TxProto::Simple, TxProto::Extended] {
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        for (sql, tag) in [
            ("COMMIT", "COMMIT"),
            ("ROLLBACK", "ROLLBACK"),
            ("END", "COMMIT"),
            ("SET LOCAL timezone TO 'UTC'", "SET"),
        ] {
            let msgs = match proto {
                TxProto::Simple => raw_simple(&mut stream, sql).await,
                TxProto::Extended => ext_cycle(&mut stream, sql).await,
            };
            assert_eq!(
                notice_code(&msgs).as_deref(),
                Some("25P01"),
                "{sql} no-tx warning via {proto:?}: {msgs:?}"
            );
            assert!(
                msgs.iter()
                    .any(|(k, p)| *k == b'C'
                        && String::from_utf8_lossy(p).trim_end_matches('\0') == tag),
                "{sql} tag via {proto:?}: {msgs:?}"
            );
            assert_eq!(ready_status(&msgs), Some(b'I'), "{sql}: {msgs:?}");
        }
        // Control: BEGIN inside a block still warns 25001.
        match proto {
            TxProto::Simple => {
                let _ = raw_simple(&mut stream, "BEGIN").await;
                let msgs = raw_simple(&mut stream, "BEGIN").await;
                assert_eq!(notice_code(&msgs).as_deref(), Some("25001"), "{msgs:?}");
                let _ = raw_simple(&mut stream, "ROLLBACK").await;
            }
            TxProto::Extended => {
                let _ = ext_cycle(&mut stream, "BEGIN").await;
                let msgs = ext_cycle(&mut stream, "BEGIN").await;
                assert_eq!(notice_code(&msgs).as_deref(), Some("25001"), "{msgs:?}");
                let _ = ext_cycle(&mut stream, "ROLLBACK").await;
            }
        }
    }

    // #670 D12/D16: unnamed portal + statement bound inside the
    // block, aborted by another statement's error.
    for (kind, sql, abort_p_code, abort_s_code) in [
        // INSERT-shaped: NoData describe succeeds in aborted tx.
        ("insert", "INSERT INTO t670 VALUES (1)", "", ""),
        // SELECT-shaped: 25P02 in aborted tx.
        ("select", "SELECT 1", "25P02", "25P02"),
    ] {
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
            tx_ok(b'T', "BEGIN")
        );
        ext_parse_named(&mut stream, "", sql).await;
        ext_bind_only(&mut stream, "", "").await;
        // In-tx (not aborted) the bound unnamed portal describes.
        let msgs = ext_describe_portal(&mut stream, "").await;
        assert!(
            error_code(&msgs).is_none(),
            "{kind} in-tx describe portal: {msgs:?}"
        );
        abort_via_named_bad(&mut stream).await;
        let msgs = ext_describe_portal(&mut stream, "").await;
        if abort_p_code.is_empty() {
            assert_eq!(
                count_kind(&msgs, b'n'),
                1,
                "{kind} aborted portal NoData: {msgs:?}"
            );
            assert!(error_code(&msgs).is_none(), "{kind}: {msgs:?}");
        } else {
            assert_eq!(
                error_code(&msgs).as_deref(),
                Some(abort_p_code),
                "{kind}: {msgs:?}"
            );
        }
        assert_eq!(ready_status(&msgs), Some(b'E'), "{kind}: {msgs:?}");
        let msgs = ext_describe_stmt(&mut stream, "").await;
        if abort_s_code.is_empty() {
            assert_eq!(
                count_kind(&msgs, b'n'),
                1,
                "{kind} aborted stmt NoData: {msgs:?}"
            );
            assert!(error_code(&msgs).is_none(), "{kind}: {msgs:?}");
        } else {
            assert_eq!(
                error_code(&msgs).as_deref(),
                Some(abort_s_code),
                "{kind}: {msgs:?}"
            );
        }
        assert_eq!(ready_status(&msgs), Some(b'E'), "{kind}: {msgs:?}");
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK").await),
            tx_ok(b'I', "ROLLBACK")
        );
        // The portal died at the block's end; the statement is
        // session-owned and describes cleanly again.
        let msgs = ext_describe_portal(&mut stream, "").await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("34000"),
            "{kind} after rollback: {msgs:?}"
        );
        let msgs = ext_describe_stmt(&mut stream, "").await;
        assert!(
            error_code(&msgs).is_none(),
            "{kind} stmt after rollback: {msgs:?}"
        );
    }

    // #670 D13: an unnamed statement destroyed by its own
    // plan-error execute (missing relation) is gone in the
    // aborted block: 26000 / 34000, not 25P02.
    {
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
            tx_ok(b'T', "BEGIN")
        );
        let out = tx_outcome(&ext_cycle(&mut stream, "SELECT * FROM t670_nope").await);
        assert_eq!(out.ready, Some(b'E'), "{out:?}");
        let msgs = ext_describe_stmt(&mut stream, "").await;
        assert_eq!(error_code(&msgs).as_deref(), Some("26000"), "{msgs:?}");
        assert_eq!(
            error_message(&msgs).as_deref(),
            Some("unnamed prepared statement does not exist"),
            "{msgs:?}"
        );
        let msgs = ext_describe_portal(&mut stream, "").await;
        assert_eq!(error_code(&msgs).as_deref(), Some("34000"), "{msgs:?}");
        assert_eq!(
            error_message(&msgs).as_deref(),
            Some("portal \"\" does not exist"),
            "{msgs:?}"
        );
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK").await),
            tx_ok(b'I', "ROLLBACK")
        );
    }

    // Named analogues in the aborted block: an INSERT-shaped
    // named statement/portal describes as NoData, a
    // SELECT-shaped named statement is 25P02.
    {
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
            tx_ok(b'T', "BEGIN")
        );
        ext_parse_named(&mut stream, "ins670", "INSERT INTO t670 VALUES (7)").await;
        ext_bind_only(&mut stream, "pins670", "ins670").await;
        ext_parse_named(&mut stream, "sel670", "SELECT 1").await;
        abort_via_named_bad(&mut stream).await;
        let msgs = ext_describe_stmt(&mut stream, "ins670").await;
        assert_eq!(
            count_kind(&msgs, b'n'),
            1,
            "named INSERT stmt NoData: {msgs:?}"
        );
        assert!(error_code(&msgs).is_none(), "{msgs:?}");
        let msgs = ext_describe_portal(&mut stream, "pins670").await;
        assert_eq!(
            count_kind(&msgs, b'n'),
            1,
            "named INSERT portal NoData: {msgs:?}"
        );
        assert!(error_code(&msgs).is_none(), "{msgs:?}");
        let msgs = ext_describe_stmt(&mut stream, "sel670").await;
        assert_eq!(error_code(&msgs).as_deref(), Some("25P02"), "{msgs:?}");
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK").await),
            tx_ok(b'I', "ROLLBACK")
        );
    }

    handle.shutdown().await;
}

/// #670 round 2 (review F1/F2, PostgreSQL 18.7 measured): an
/// Execute rejected 25P02 in an already-aborted block keeps
/// its portal and statement; a failed unnamed portal bound
/// from a NAMED statement does not destroy the unrelated
/// unnamed statement; and a Bind in an error-aborted pipeline
/// creates no portal at all.
#[tokio::test(flavor = "multi_thread")]
async fn unnamed_execute_in_aborted_keeps_portal_670r2() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let mut observer = connect_ok(addr, "esuyo", None).await;
    observer_exec(&mut observer, "CREATE TABLE t670r2 (id LONG)").await;

    async fn ext_execute_only(stream: &mut TcpStream, portal: &str) -> Vec<(u8, Vec<u8>)> {
        let mut wire = execute_msg(portal, 0);
        wire.extend(sync_msg());
        stream.write_all(&wire).await.expect("write execute");
        read_until_ready(stream).await
    }
    async fn abort_via_named_bad(stream: &mut TcpStream) {
        ext_parse_named(stream, "bad670r2", "SELECT * FROM t670r2_nope").await;
        let out = ext_bind_execute_named(stream, "pbad670r2", "bad670r2").await;
        assert!(error_code(&out).is_some(), "abort cycle: {out:?}");
        assert_eq!(ready_status(&out), Some(b'E'), "{out:?}");
    }

    // F1 SELECT shape: Execute in the aborted block answers
    // 25P02 and keeps both unnamed objects (before: 34000/26000).
    {
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
            tx_ok(b'T', "BEGIN")
        );
        ext_parse_named(&mut stream, "", "SELECT id FROM t670r2").await;
        ext_bind_only(&mut stream, "", "").await;
        abort_via_named_bad(&mut stream).await;
        let msgs = ext_execute_only(&mut stream, "").await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("25P02"),
            "exec: {msgs:?}"
        );
        assert_eq!(ready_status(&msgs), Some(b'E'));
        let msgs = ext_describe_portal(&mut stream, "").await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("25P02"),
            "portal kept after aborted execute: {msgs:?}"
        );
        let msgs = ext_describe_stmt(&mut stream, "").await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("25P02"),
            "statement kept after aborted execute: {msgs:?}"
        );
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK").await),
            tx_ok(b'I', "ROLLBACK")
        );
    }

    // F1 INSERT shape: same, with NoData describes after.
    {
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
            tx_ok(b'T', "BEGIN")
        );
        ext_parse_named(&mut stream, "", "INSERT INTO t670r2 VALUES (1)").await;
        ext_bind_only(&mut stream, "", "").await;
        abort_via_named_bad(&mut stream).await;
        let msgs = ext_execute_only(&mut stream, "").await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("25P02"),
            "exec: {msgs:?}"
        );
        let msgs = ext_describe_portal(&mut stream, "").await;
        assert_eq!(count_kind(&msgs, b'n'), 1, "portal kept, NoData: {msgs:?}");
        assert!(error_code(&msgs).is_none(), "{msgs:?}");
        let msgs = ext_describe_stmt(&mut stream, "").await;
        assert_eq!(
            count_kind(&msgs, b'n'),
            1,
            "statement kept, NoData: {msgs:?}"
        );
        assert!(error_code(&msgs).is_none(), "{msgs:?}");
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK").await),
            tx_ok(b'I', "ROLLBACK")
        );
    }

    // L2d: an unnamed portal bound from a NAMED statement
    // fails; the unrelated unnamed statement survives.
    {
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
            tx_ok(b'T', "BEGIN")
        );
        ext_parse_named(&mut stream, "", "INSERT INTO t670r2 VALUES (2)").await;
        ext_parse_named(&mut stream, "n670r2", "INSERT INTO t670r2_nope VALUES (1)").await;
        let out = ext_bind_execute_named(&mut stream, "", "n670r2").await;
        assert!(
            error_code(&out).is_some(),
            "named-stmt execute fails: {out:?}"
        );
        assert_eq!(ready_status(&out), Some(b'E'));
        let msgs = ext_describe_stmt(&mut stream, "").await;
        assert_eq!(
            count_kind(&msgs, b'n'),
            1,
            "unrelated unnamed statement survives: {msgs:?}"
        );
        assert!(error_code(&msgs).is_none(), "{msgs:?}");
        let msgs = ext_describe_portal(&mut stream, "").await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("34000"),
            "failed portal itself is gone: {msgs:?}"
        );
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK").await),
            tx_ok(b'I', "ROLLBACK")
        );
    }

    // F2: a Bind pipelined after an error in the same pipeline
    // creates no portal (PG consumes it silently until Sync).
    // BEGIN goes over the simple protocol here, as in the PG
    // probe — an extended BEGIN would itself leave an unnamed
    // portal bound in the block.
    {
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        assert_eq!(
            tx_outcome(&raw_simple(&mut stream, "BEGIN").await),
            tx_ok(b'T', "BEGIN")
        );
        ext_parse_named(&mut stream, "ok670r2", "SELECT id FROM t670r2").await;
        let mut wire = parse_msg("bad670r2", "SELECT * FROM t670r2_nope", &[]);
        wire.extend(bind_msg("pbad670r2", "bad670r2", &[], &[], &[]));
        wire.extend(execute_msg("pbad670r2", 0));
        wire.extend(bind_msg("", "ok670r2", &[], &[], &[]));
        wire.extend(execute_msg("", 0));
        wire.extend(sync_msg());
        stream.write_all(&wire).await.expect("write pipeline");
        let msgs = read_until_ready(&mut stream).await;
        let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
        assert_eq!(
            kinds,
            vec![b'1', b'2', b'E', b'Z'],
            "skipped bind/execute silent in pipeline: {msgs:?}"
        );
        assert_eq!(ready_status(&msgs), Some(b'E'));
        let msgs = ext_describe_portal(&mut stream, "").await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("34000"),
            "no portal from skipped bind: {msgs:?}"
        );
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK").await),
            tx_ok(b'I', "ROLLBACK")
        );
    }

    // Runtime-error shapes keep portal + statement (PG 18.7
    // probe5): division by zero at Execute is not a plan
    // failure, so both survive; only plan failures destroy.
    {
        observer_exec(&mut observer, "CREATE TABLE t670r2b (id LONG)").await;
        observer_exec(&mut observer, "INSERT INTO t670r2b VALUES (2)").await;
        observer_exec(&mut observer, "INSERT INTO t670r2b VALUES (1)").await;
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
            tx_ok(b'T', "BEGIN")
        );
        // Unnamed-from-unnamed runtime failure.
        ext_parse_named(
            &mut stream,
            "",
            "SELECT 1/(id-1) FROM t670r2b ORDER BY id DESC",
        )
        .await;
        let out = ext_bind_execute_named(&mut stream, "", "").await;
        assert!(error_code(&out).is_some(), "runtime div0: {out:?}");
        assert_eq!(ready_status(&out), Some(b'E'));
        let msgs = ext_describe_portal(&mut stream, "").await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("25P02"),
            "portal kept after runtime error: {msgs:?}"
        );
        let msgs = ext_describe_stmt(&mut stream, "").await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("25P02"),
            "statement kept after runtime error: {msgs:?}"
        );
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK").await),
            tx_ok(b'I', "ROLLBACK")
        );

        // Unnamed portal bound from a NAMED statement, runtime
        // failure: portal kept (SELECT-shaped -> 25P02) and the
        // unrelated unnamed INSERT statement kept (NoData).
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
            tx_ok(b'T', "BEGIN")
        );
        ext_parse_named(&mut stream, "", "INSERT INTO t670r2 VALUES (9)").await;
        ext_parse_named(
            &mut stream,
            "n670r2rt",
            "SELECT 1/(id-1) FROM t670r2b ORDER BY id DESC",
        )
        .await;
        let out = ext_bind_execute_named(&mut stream, "", "n670r2rt").await;
        assert!(error_code(&out).is_some(), "named runtime fails: {out:?}");
        assert_eq!(ready_status(&out), Some(b'E'));
        let msgs = ext_describe_portal(&mut stream, "").await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("25P02"),
            "portal kept after named-stmt runtime error: {msgs:?}"
        );
        let msgs = ext_describe_stmt(&mut stream, "").await;
        assert_eq!(
            count_kind(&msgs, b'n'),
            1,
            "unrelated unnamed statement kept: {msgs:?}"
        );
        assert!(error_code(&msgs).is_none(), "{msgs:?}");
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK").await),
            tx_ok(b'I', "ROLLBACK")
        );
    }

    handle.shutdown().await;
}

/// #684 (round 3): a RETURNING-shaped token inside a comment,
/// a string literal, a quoted identifier, or a dollar-quoted
/// literal is not a RETURNING clause. In an aborted block such
/// DML describes as NoData (PG 18.7 probe6); a real RETURNING
/// (with or without a trailing comment) is 25P02.
#[tokio::test(flavor = "multi_thread")]
async fn aborted_describe_returning_in_comment_684() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let mut observer = connect_ok(addr, "esuyo", None).await;
    observer_exec(&mut observer, "CREATE TABLE t670r3 (id LONG, note TEXT)").await;
    observer_exec(
        &mut observer,
        "CREATE TABLE t670r3q (id LONG, \"returning\" LONG)",
    )
    .await;

    async fn abort_via_named_bad(stream: &mut TcpStream) {
        ext_parse_named(stream, "bad670r3", "SELECT * FROM t670r3_nope").await;
        let out = ext_bind_execute_named(stream, "pbad670r3", "bad670r3").await;
        assert!(error_code(&out).is_some(), "abort cycle: {out:?}");
        assert_eq!(ready_status(&out), Some(b'E'), "{out:?}");
    }
    // (sql, expect_no_data_in_aborted_block)
    let cases: &[(&str, bool)] = &[
        ("INSERT INTO t670r3 (id) VALUES (1) -- returning", true),
        ("INSERT INTO t670r3 (id) VALUES (1) /* returning */", true),
        ("/* returning */ INSERT INTO t670r3 (id) VALUES (1)", true),
        ("-- returning\nINSERT INTO t670r3 (id) VALUES (1)", true),
        (
            "INSERT INTO t670r3 (id) VALUES (1) /* outer /* returning */ outer returning */",
            true,
        ),
        ("INSERT INTO t670r3 (note) VALUES ('returning')", true),
        ("INSERT INTO t670r3 (note) VALUES ('it''s returning')", true),
        (
            "INSERT INTO t670r3q (id, \"returning\") VALUES (1, 2)",
            true,
        ),
        ("INSERT INTO t670r3 (note) VALUES ($$returning$$)", true),
        ("DELETE FROM t670r3 WHERE id = 999 -- returning", true),
        (
            "UPDATE t670r3 SET id = id /* returning */ WHERE id = 999",
            true,
        ),
        ("INSERT INTO t670r3 (id) VALUES (1) RETURNING id", false),
        (
            "INSERT INTO t670r3 (id) VALUES (1) RETURNING id -- returning",
            false,
        ),
        (
            "INSERT INTO t670r3 (id, note) VALUES (1, 'x') RETURNING id -- returning",
            false,
        ),
        (
            "INSERT INTO t670r3q (id, \"returning\") VALUES (1, 2) RETURNING id",
            false,
        ),
    ];
    for (sql, expect_no_data) in cases {
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
            tx_ok(b'T', "BEGIN")
        );
        ext_parse_named(&mut stream, "", sql).await;
        ext_bind_only(&mut stream, "", "").await;
        abort_via_named_bad(&mut stream).await;
        let msgs = ext_describe_portal(&mut stream, "").await;
        if *expect_no_data {
            assert_eq!(
                count_kind(&msgs, b'n'),
                1,
                "portal NoData for {sql:?}: {msgs:?}"
            );
            assert!(error_code(&msgs).is_none(), "portal {sql:?}: {msgs:?}");
        } else {
            assert_eq!(
                error_code(&msgs).as_deref(),
                Some("25P02"),
                "portal 25P02 for real RETURNING {sql:?}: {msgs:?}"
            );
        }
        let msgs = ext_describe_stmt(&mut stream, "").await;
        if *expect_no_data {
            assert_eq!(
                count_kind(&msgs, b'n'),
                1,
                "statement NoData for {sql:?}: {msgs:?}"
            );
            assert!(error_code(&msgs).is_none(), "statement {sql:?}: {msgs:?}");
        } else {
            assert_eq!(
                error_code(&msgs).as_deref(),
                Some("25P02"),
                "statement 25P02 for real RETURNING {sql:?}: {msgs:?}"
            );
        }
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK").await),
            tx_ok(b'I', "ROLLBACK")
        );
    }

    handle.shutdown().await;
}

// ---------------------------------------------------------------------------
// Round 3 (#632/#633, review 2 NO-GO): the single lifetime rule,
// measured against PostgreSQL 18.7 — portals/cursors are owned
// by their (sub)transaction epoch; prepared statements are
// session-owned and survive every ending.
// ---------------------------------------------------------------------------

async fn ext_close(stream: &mut TcpStream, target: u8, name: &str) {
    let mut payload = vec![target];
    payload.extend_from_slice(name.as_bytes());
    payload.push(0);
    let mut wire = frame(b'C', &payload);
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write close");
    let msgs = read_until_ready(stream).await;
    assert_eq!(count_kind(&msgs, b'3'), 1, "CloseComplete: {msgs:?}");
}

async fn ext_describe_portal(stream: &mut TcpStream, portal: &str) -> Vec<(u8, Vec<u8>)> {
    let mut wire = describe_msg(b'P', portal);
    wire.extend(sync_msg());
    stream
        .write_all(&wire)
        .await
        .expect("write describe portal");
    read_until_ready(stream).await
}

/// #632: a server-prepared COMMIT created inside a transaction
/// survives a failed (40001) publish — the JDBC/psycopg retry
/// loop `commit() -> 40001 -> BEGIN -> ... -> commit()` works.
/// Prepared statements of every kind likewise survive plain
/// ROLLBACK and ROLLBACK TO (PG 18.7 oracle, round 3).
#[tokio::test(flavor = "multi_thread")]
async fn prepared_statements_survive_every_ending_632() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let mut observer = connect_ok(addr, "esuyo", None).await;
    observer_exec(
        &mut observer,
        "CREATE TABLE t632 (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    )
    .await;
    observer_exec(&mut observer, "CREATE TABLE o632 (id LONG)").await;

    // JDBC shape: prepared COMMIT inside the failing transaction.
    let (mut stream, _) = raw_connect(addr, "esuyo").await;
    assert_eq!(
        tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
        tx_ok(b'T', "BEGIN")
    );
    assert_eq!(
        tx_outcome(&ext_cycle(&mut stream, "INSERT INTO o632 VALUES (1)").await),
        tx_ok(b'T', "INSERT 0 1")
    );
    ext_parse_named(&mut stream, "S_10", "COMMIT").await;
    observer_alter(&mut observer, "o632").await;
    let out = tx_outcome(&ext_bind_execute_named(&mut stream, "pc", "S_10").await);
    assert_eq!(out, tx_err("40001", b'I'), "prepared COMMIT fails 40001");
    // The cached statement name stays valid after the failure.
    let msgs = ext_describe_stmt(&mut stream, "S_10").await;
    assert!(
        error_code(&msgs).is_none(),
        "prepared COMMIT survives failed publish: {msgs:?}"
    );
    // Retry loop: a fresh transaction commits through the same name.
    assert_eq!(
        tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
        tx_ok(b'T', "BEGIN")
    );
    assert_eq!(
        tx_outcome(
            &ext_cycle(
                &mut stream,
                "INSERT INTO t632 VALUES (7, '2026-12-07 01:00:00', 'D', 7.5)"
            )
            .await
        ),
        tx_ok(b'T', "INSERT 0 1")
    );
    let out = tx_outcome(&ext_bind_execute_named(&mut stream, "pc2", "S_10").await);
    assert_eq!(out, tx_ok(b'I', "COMMIT"), "prepared COMMIT retry");
    assert_eq!(observer_count(&mut observer, "t632").await, 1);
    assert_eq!(observer_count(&mut observer, "o632").await, 0);

    // Kinds survive ROLLBACK TO + ROLLBACK: INSERT, SELECT, SET.
    let (mut stream, _) = raw_connect(addr, "esuyo").await;
    assert_eq!(
        tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
        tx_ok(b'T', "BEGIN")
    );
    assert_eq!(
        tx_outcome(&ext_cycle(&mut stream, "SAVEPOINT sp").await),
        tx_ok(b'T', "SAVEPOINT")
    );
    ext_parse_named(
        &mut stream,
        "k_ins",
        "INSERT INTO t632 VALUES (8, '2026-12-08 01:00:00', 'E', 8.5)",
    )
    .await;
    ext_parse_named(&mut stream, "k_sel", "SELECT 1").await;
    ext_parse_named(&mut stream, "k_set", "SET timezone TO 'UTC'").await;
    assert_eq!(
        tx_outcome(&ext_cycle(&mut stream, "ROLLBACK TO sp").await),
        tx_ok(b'T', "ROLLBACK")
    );
    for name in ["k_ins", "k_sel", "k_set"] {
        let msgs = ext_describe_stmt(&mut stream, name).await;
        assert!(
            error_code(&msgs).is_none(),
            "{name} survives ROLLBACK TO: {msgs:?}"
        );
    }
    assert_eq!(
        tx_outcome(&ext_cycle(&mut stream, "ROLLBACK").await),
        tx_ok(b'I', "ROLLBACK")
    );
    for name in ["k_ins", "k_sel", "k_set"] {
        let msgs = ext_describe_stmt(&mut stream, name).await;
        assert!(
            error_code(&msgs).is_none(),
            "{name} survives ROLLBACK: {msgs:?}"
        );
    }
    assert_eq!(observer_count(&mut observer, "t632").await, 1);

    handle.shutdown().await;
}

/// #633: subtransaction ownership is by epoch, not journal
/// position — Close+rebind churn after a savepoint cannot keep
/// a post-savepoint portal alive across ROLLBACK TO; RELEASE
/// merges upward; DECLAREd cursors die with their subtransaction.
/// Plus #634 (42P05 duplicate Parse, 42P03 named rebind) and
/// #635 (Describe missing portal = 34000).
#[tokio::test(flavor = "multi_thread")]
async fn savepoint_epoch_ownership_633_634_635() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let mut observer = connect_ok(addr, "esuyo", None).await;
    observer_exec(
        &mut observer,
        "CREATE TABLE t633x (id LONG, ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
    )
    .await;

    // K: Close('P',p1) after the savepoint, re-Bind p1 to the
    // INSERT, ROLLBACK TO: the portal is gone (34000), 0 rows.
    {
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        ext_parse_named(&mut stream, "s_pre", "SELECT 1").await;
        ext_parse_named(
            &mut stream,
            "s_post",
            "INSERT INTO t633x VALUES (7, '2026-12-07 01:00:00', 'D', 7.5)",
        )
        .await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
            tx_ok(b'T', "BEGIN")
        );
        ext_bind_only(&mut stream, "p1", "s_pre").await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "SAVEPOINT sp").await),
            tx_ok(b'T', "SAVEPOINT")
        );
        ext_close(&mut stream, b'P', "p1").await;
        ext_bind_only(&mut stream, "p1", "s_post").await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK TO sp").await),
            tx_ok(b'T', "ROLLBACK")
        );
        let msgs = ext_execute_only(&mut stream, "p1").await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("34000"),
            "post-savepoint portal after Close+rebind: {msgs:?}"
        );
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "COMMIT").await),
            tx_ok(b'I', "ROLLBACK")
        );
        assert_eq!(observer_count(&mut observer, "t633x").await, 0);
    }

    // K2: re-Bind of a LIVE named portal is 42P03 (PG); the
    // original portal is untouched and survives ROLLBACK TO.
    {
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        ext_parse_named(&mut stream, "s_pre", "SELECT 1").await;
        ext_parse_named(
            &mut stream,
            "s_post",
            "INSERT INTO t633x VALUES (7, '2026-12-07 01:00:00', 'D', 7.5)",
        )
        .await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
            tx_ok(b'T', "BEGIN")
        );
        ext_bind_only(&mut stream, "p1", "s_pre").await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "SAVEPOINT sp").await),
            tx_ok(b'T', "SAVEPOINT")
        );
        let mut wire = bind_msg("p1", "s_post", &[], &[], &[]);
        wire.extend(sync_msg());
        stream.write_all(&wire).await.expect("write rebind");
        let msgs = read_until_ready(&mut stream).await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("42P03"),
            "named rebind of live portal: {msgs:?}"
        );
        assert_eq!(ready_status(&msgs), Some(b'E'));
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK TO sp").await),
            tx_ok(b'T', "ROLLBACK")
        );
        let msgs = ext_execute_only(&mut stream, "p1").await;
        assert!(
            error_code(&msgs).is_none(),
            "original portal survives: {msgs:?}"
        );
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK").await),
            tx_ok(b'I', "ROLLBACK")
        );
        assert_eq!(observer_count(&mut observer, "t633x").await, 0);
    }

    // RELEASE merges upward: a portal created under sp2 dies at
    // ROLLBACK TO sp1 after RELEASE sp2.
    {
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
            tx_ok(b'T', "BEGIN")
        );
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "SAVEPOINT sp1").await),
            tx_ok(b'T', "SAVEPOINT")
        );
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "SAVEPOINT sp2").await),
            tx_ok(b'T', "SAVEPOINT")
        );
        ext_parse_named(
            &mut stream,
            "s_ins",
            "INSERT INTO t633x VALUES (9, '2026-12-09 01:00:00', 'E', 9.5)",
        )
        .await;
        ext_bind_only(&mut stream, "p_ins", "s_ins").await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "RELEASE sp2").await),
            tx_ok(b'T', "RELEASE")
        );
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK TO sp1").await),
            tx_ok(b'T', "ROLLBACK")
        );
        let msgs = ext_execute_only(&mut stream, "p_ins").await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("34000"),
            "released-subtxn portal at outer ROLLBACK TO: {msgs:?}"
        );
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK").await),
            tx_ok(b'I', "ROLLBACK")
        );
        assert_eq!(observer_count(&mut observer, "t633x").await, 0);
    }

    // DECLARE after the savepoint dies at ROLLBACK TO (34000 on
    // FETCH); DECLARE before it survives.
    {
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
            tx_ok(b'T', "BEGIN")
        );
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "SAVEPOINT sp").await),
            tx_ok(b'T', "SAVEPOINT")
        );
        let out =
            tx_outcome(&ext_cycle(&mut stream, "DECLARE mc CURSOR FOR SELECT id FROM t633x").await);
        assert_eq!(out, tx_ok(b'T', "DECLARE CURSOR"), "{out:?}");
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK TO sp").await),
            tx_ok(b'T', "ROLLBACK")
        );
        let msgs = raw_simple(&mut stream, "FETCH 1 FROM mc").await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("34000"),
            "FETCH of post-savepoint cursor: {msgs:?}"
        );
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK").await),
            tx_ok(b'I', "ROLLBACK")
        );

        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "BEGIN").await),
            tx_ok(b'T', "BEGIN")
        );
        let out = tx_outcome(
            &ext_cycle(&mut stream, "DECLARE mc2 CURSOR FOR SELECT id FROM t633x").await,
        );
        assert_eq!(out, tx_ok(b'T', "DECLARE CURSOR"), "{out:?}");
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "SAVEPOINT sp").await),
            tx_ok(b'T', "SAVEPOINT")
        );
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK TO sp").await),
            tx_ok(b'T', "ROLLBACK")
        );
        let msgs = raw_simple(&mut stream, "FETCH 1 FROM mc2").await;
        assert!(
            error_code(&msgs).is_none(),
            "pre-savepoint cursor FETCH: {msgs:?}"
        );
        assert_eq!(
            tx_outcome(&ext_cycle(&mut stream, "ROLLBACK").await),
            tx_ok(b'I', "ROLLBACK")
        );
    }

    // #634: duplicate named Parse is 42P05 and the original
    // statement is untouched; #635: Describe(P) missing = 34000.
    {
        let (mut stream, _) = raw_connect(addr, "esuyo").await;
        ext_parse_named(&mut stream, "dup", "SELECT 1").await;
        let mut wire = parse_msg(
            "dup",
            "INSERT INTO t633x VALUES (10, '2026-12-10 01:00:00', 'F', 1.5)",
            &[],
        );
        wire.extend(sync_msg());
        stream.write_all(&wire).await.expect("write dup parse");
        let msgs = read_until_ready(&mut stream).await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("42P05"),
            "duplicate named Parse: {msgs:?}"
        );
        let msgs = ext_describe_stmt(&mut stream, "dup").await;
        assert!(
            error_code(&msgs).is_none(),
            "original statement survives: {msgs:?}"
        );
        let msgs = ext_bind_execute_named(&mut stream, "pd", "dup").await;
        assert!(error_code(&msgs).is_none(), "original runs: {msgs:?}");
        assert_eq!(observer_count(&mut observer, "t633x").await, 0);

        let msgs = ext_describe_portal(&mut stream, "nope_portal").await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("34000"),
            "Describe missing portal: {msgs:?}"
        );
    }

    handle.shutdown().await;
}

/// #688: a DELETE interrupted after its commit journal is durable
/// is a real unknown outcome — the delete may roll forward on
/// recovery, so the wire must answer 40003
/// (statement_completion_unknown), never the auto-retried 40001.
#[tokio::test(flavor = "multi_thread")]
async fn outcome_unknown_delete_on_the_wire_is_40003() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    engine
        .execute("CREATE TABLE t688 (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO t688 VALUES ('2026-12-11 10:00:00', 'A', 1), \
             ('2026-12-11 10:01:00', 'B', 2)",
        )
        .expect("seed");
    let (addr, handle) = start_server(engine, AuthMode::Trust, None).await;
    let mut client = connect_ok(addr, "esuyo", None).await;

    set_delete_fault(DELETE_FAULT_AFTER_JOURNAL);
    let res = client.simple_query("DELETE FROM t688").await;
    delete_fault_checkpoint_disarm();
    let err = res.expect_err("post-marker DELETE fault must fail the statement");
    assert_eq!(
        db_code(&err).as_deref(),
        Some("40003"),
        "unknown outcome on the wire must be 40003, got {err:?}"
    );

    // Autocommit failure: the connection stays usable and idle.
    let rows = simple_text_rows(&mut client, "SELECT count(*) FROM t688").await;
    assert_eq!(rows.len(), 1, "connection usable after 40003: {rows:?}");

    handle.shutdown().await;
}

/// #688 F3: a coalesced INSERT pipeline cancelled after a prefix
/// committed must report each committed execute's CommandComplete
/// plus 40003 for the failure — never 57014, which would invite
/// resending the batch and duplicating the prefix. Deterministic:
/// the fault-inject pause parks the build at execute 512, the
/// test sends a real CancelRequest, then releases the build.
#[tokio::test(flavor = "multi_thread")]
async fn coalesced_insert_cancel_after_prefix_is_40003_with_completes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    engine
        .execute("CREATE TABLE t688f (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        .expect("create");
    let (addr, handle) = start_server(engine.clone(), AuthMode::Trust, None).await;
    let (mut stream, startup) = raw_connect(addr, "esuyo").await;
    let (backend_pid, backend_secret) = startup
        .iter()
        .find(|(kind, _)| *kind == b'K')
        .map(|(_, p)| {
            (
                i32::from_be_bytes(p[0..4].try_into().unwrap()),
                i32::from_be_bytes(p[4..8].try_into().unwrap()),
            )
        })
        .expect("BackendKeyData in startup messages");

    // Parse the fast INSERT once (unnamed statement).
    let mut wire = parse_msg("", "INSERT INTO t688f VALUES ($1, $2, $3)", &[0, 0, 0]);
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write parse");
    let msgs = read_until_ready(&mut stream).await;
    assert!(error_code(&msgs).is_none(), "parse failed: {msgs:?}");

    // Pipeline 1024 Bind/Execute pairs, parked at execute 512.
    arm_insert_many_pause(512);
    let mut wire = Vec::new();
    for i in 0..1024i64 {
        let ts = format!("2026-12-11 10:{:02}:{:02}", (i / 60) % 60, i % 60);
        wire.extend(bind_msg(
            "",
            "",
            &[0, 0, 0],
            &[
                Some(ts.into_bytes()),
                Some(b"A".to_vec()),
                Some(i.to_string().into_bytes()),
            ],
            &[],
        ));
        wire.extend(execute_msg("", 0));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write pipeline");

    // Wait until the coalescing build is parked mid-batch.
    let deadline = Instant::now() + Duration::from_secs(15);
    while !insert_many_pause_reached() {
        assert!(Instant::now() < deadline, "insert-many pause never reached");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Real CancelRequests on second connections, then release.
    // Round 4 (flake fix): send repeatedly while parked — under
    // load a single cancel + fixed settle lost the race to the
    // release (the build then ran to completion: 8/10 failures in
    // review). Cancels are idempotent and the build stays parked,
    // so by release time the token is certainly latched. The
    // assertions (512 completes, 40003) are unchanged.
    for _ in 0..20 {
        let mut cancel = TcpStream::connect(addr).await.expect("cancel connect");
        let mut pkt = Vec::new();
        pkt.extend_from_slice(&16i32.to_be_bytes());
        pkt.extend_from_slice(&80877102i32.to_be_bytes());
        pkt.extend_from_slice(&backend_pid.to_be_bytes());
        pkt.extend_from_slice(&backend_secret.to_be_bytes());
        cancel.write_all(&pkt).await.expect("write cancel");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    release_insert_many_pause();

    let msgs = read_until_ready(&mut stream).await;
    assert_eq!(
        count_kind(&msgs, b'C'),
        512,
        "512 committed executes must report CommandComplete: {msgs:?}"
    );
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("40003"),
        "prefix-committed cancel must be 40003, never 57014: {msgs:?}"
    );
    assert_eq!(ready_status(&msgs), Some(b'I'));

    let rows = engine_value_rows(&engine, "SELECT count(*) FROM t688f");
    assert_eq!(rows, vec![vec![Value::Long(512)]]);

    // #688 round 3 (gateway finding R2-F1, direct shape): the same
    // Sync cycle split by a Flush. Piece 1 (64 executes) commits
    // and reports 64 CommandCompletes at Flush — no ReadyForQuery.
    // Piece 2 is cancelled before its first execute builds
    // (pause at 0): it committed nothing of its own, so the old
    // per-flush count was 0 and the answer was retry-safe 57014,
    // inviting a resend of the whole cycle. The per-cycle count
    // (64) must make it 40003.
    let mut wire = Vec::new();
    for i in 0..64i64 {
        let ts = format!("2026-12-11 11:{:02}:{:02}", (i / 60) % 60, i % 60);
        wire.extend(bind_msg(
            "",
            "",
            &[0, 0, 0],
            &[
                Some(ts.into_bytes()),
                Some(b"A".to_vec()),
                Some((1000 + i).to_string().into_bytes()),
            ],
            &[],
        ));
        wire.extend(execute_msg("", 0));
    }
    wire.extend(flush_msg());
    stream.write_all(&wire).await.expect("write flush piece");
    let mut piece1 = Vec::new();
    while count_kind(&piece1, b'C') < 64 {
        let msg = read_backend_msg(&mut stream)
            .await
            .expect("piece1 response before Flush completes");
        piece1.push(msg);
    }
    assert_eq!(
        count_kind(&piece1, b'C'),
        64,
        "piece1 completes: {piece1:?}"
    );
    assert!(error_code(&piece1).is_none(), "piece1 errored: {piece1:?}");
    assert_eq!(count_kind(&piece1, b'Z'), 0, "Flush sends no ReadyForQuery");

    arm_insert_many_pause(0);
    let mut wire = Vec::new();
    for i in 0..64i64 {
        let ts = format!("2026-12-11 12:{:02}:{:02}", (i / 60) % 60, i % 60);
        wire.extend(bind_msg(
            "",
            "",
            &[0, 0, 0],
            &[
                Some(ts.into_bytes()),
                Some(b"A".to_vec()),
                Some((2000 + i).to_string().into_bytes()),
            ],
            &[],
        ));
        wire.extend(execute_msg("", 0));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write second piece");
    let deadline = Instant::now() + Duration::from_secs(15);
    while !insert_many_pause_reached() {
        assert!(
            Instant::now() < deadline,
            "second-piece pause never reached"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    // Repeated idempotent cancels while parked (round 4 flake
    // fix, same rationale as phase 1 above).
    for _ in 0..20 {
        let mut cancel = TcpStream::connect(addr).await.expect("cancel connect");
        let mut pkt = Vec::new();
        pkt.extend_from_slice(&16i32.to_be_bytes());
        pkt.extend_from_slice(&80877102i32.to_be_bytes());
        pkt.extend_from_slice(&backend_pid.to_be_bytes());
        pkt.extend_from_slice(&backend_secret.to_be_bytes());
        cancel.write_all(&pkt).await.expect("write cancel");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    release_insert_many_pause();

    let msgs2 = read_until_ready(&mut stream).await;
    assert_eq!(
        count_kind(&msgs2, b'C'),
        0,
        "piece 2 committed nothing of its own: {msgs2:?}"
    );
    assert_eq!(
        error_code(&msgs2).as_deref(),
        Some("40003"),
        "flush-split cancel after a committed piece must be 40003 \
         (client received 64 CommandCompletes in piece 1), never \
         57014: {msgs2:?}"
    );
    assert_eq!(ready_status(&msgs2), Some(b'I'));
    // Total CommandCompletes the client received for this cycle
    // before the error: 64 (piece 1) + 0 (piece 2).
    assert_eq!(count_kind(&piece1, b'C') + count_kind(&msgs2, b'C'), 64);

    let rows = engine_value_rows(&engine, "SELECT count(*) FROM t688f");
    assert_eq!(rows, vec![vec![Value::Long(512 + 64)]]);

    handle.shutdown().await;
}

/// #688 round 4: the fault-inject query pause is a process-global
/// (engine-keyed) arm, so the two chained-publish tests below must
/// never overlap each other inside one test binary. An atomic
/// spinlock (not a std Mutex) because the guard is held across
/// awaits for the whole test.
static CHAIN_PAUSE_BUSY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

struct ChainPauseGuard;

impl Drop for ChainPauseGuard {
    fn drop(&mut self) {
        CHAIN_PAUSE_BUSY.store(false, std::sync::atomic::Ordering::SeqCst);
    }
}

async fn lock_chain_pause_688() -> ChainPauseGuard {
    while CHAIN_PAUSE_BUSY.swap(true, std::sync::atomic::Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    ChainPauseGuard
}

/// Releases the query pause on drop, so a failed assert mid-test
/// cannot leave a statement parked in the in-process server.
struct ReleaseQueryPauseOnDrop;

impl Drop for ReleaseQueryPauseOnDrop {
    fn drop(&mut self) {
        release_query_pause();
    }
}

async fn wait_query_pause_reached_688() {
    let deadline = Instant::now() + Duration::from_secs(15);
    while !query_pause_reached() {
        assert!(
            Instant::now() < deadline,
            "parked SELECT never reached the query pause"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Real CancelRequests on second connections, sent repeatedly
/// while the statement is provably parked (idempotent; same
/// rationale as the coalesced test above), so by release time the
/// backend's cancel token is certainly latched.
async fn cancel_backend_repeated_688(addr: SocketAddr, backend_pid: i32, backend_secret: i32) {
    for _ in 0..10 {
        let mut cancel = TcpStream::connect(addr).await.expect("cancel connect");
        let mut pkt = Vec::new();
        pkt.extend_from_slice(&16i32.to_be_bytes());
        pkt.extend_from_slice(&80877102i32.to_be_bytes());
        pkt.extend_from_slice(&backend_pid.to_be_bytes());
        pkt.extend_from_slice(&backend_secret.to_be_bytes());
        cancel.write_all(&pkt).await.expect("write cancel");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn backend_key_688(startup: &[(u8, Vec<u8>)]) -> (i32, i32) {
    startup
        .iter()
        .find(|(kind, _)| *kind == b'K')
        .map(|(_, p)| {
            (
                i32::from_be_bytes(p[0..4].try_into().unwrap()),
                i32::from_be_bytes(p[4..8].try_into().unwrap()),
            )
        })
        .expect("BackendKeyData in startup messages")
}

/// #688 round 4 (A1): COMMIT/END AND CHAIN publishes the implicit
/// segment exactly like a plain COMMIT — a retry-safe error later
/// in the same simple Query string must be 40003, never 57014.
/// The retry-safe fault is a real client CancelRequest against a
/// SELECT parked at the fault-inject query pause (deterministic:
/// the cancel is sent only after `query_pause_reached`, and the
/// SELECT cannot finish while parked). The previous draft used
/// `statement_timeout = 1` plus a slow cross-join, but the 1 ms
/// timeout races under suite-parallel load (it can fire during
/// the COMMIT publish itself, before the segment counts), which
/// flaked the whole pg_protocol suite. Plain COMMIT/END are the
/// controls (already correct in round 3); ROLLBACK AND CHAIN
/// publishes nothing and must stay 57014.
#[tokio::test(flavor = "multi_thread")]
async fn commit_and_chain_publish_counts_688_r4() {
    let _serial = lock_chain_pause_688().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    let (addr, handle) = start_server(engine.clone(), AuthMode::Trust, None).await;
    let (mut stream, startup) = raw_connect(addr, "esuyo").await;
    let (backend_pid, backend_secret) = backend_key_688(&startup);
    let slow = "SELECT count(*) FROM generate_series(1, 90000) a, \
                generate_series(1, 90000) b";
    for (i, publish) in [
        "COMMIT AND CHAIN",
        "END AND CHAIN",
        "COMMIT",
        "END",
        "ROLLBACK AND CHAIN",
    ]
    .iter()
    .enumerate()
    {
        let table = format!("t688r4_{i}");
        engine
            .execute(&format!(
                "CREATE TABLE {table} (ts TIMESTAMP, sym SYMBOL, qty LONG)"
            ))
            .expect("create");
        let sql = format!(
            "INSERT INTO {table} VALUES ('2026-12-11 10:00:00', 'A', 1); \
             {publish}; {slow}"
        );
        // Arm the pause for the next SELECT on this engine, send
        // the string without reading yet, cancel while the SELECT
        // is provably parked, then release. The INSERT and the
        // publish statement complete before the SELECT parks, so
        // the segment accounting under test is already settled.
        arm_query_pause_next_for_engine(&engine);
        let pause_guard = ReleaseQueryPauseOnDrop;
        stream
            .write_all(&frame(b'Q', &cstr(&sql)))
            .await
            .expect("write query");
        wait_query_pause_reached_688().await;
        cancel_backend_repeated_688(addr, backend_pid, backend_secret).await;
        release_query_pause();
        drop(pause_guard);
        let msgs = read_until_ready(&mut stream).await;
        let is_rollback = publish.starts_with("ROLLBACK");
        let expect_code = if is_rollback { "57014" } else { "40003" };
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some(expect_code),
            "{publish}: tags={:?} msgs={msgs:?}",
            msgs.iter()
                .filter(|(k, _)| *k == b'C')
                .map(|(_, p)| String::from_utf8_lossy(p)
                    .trim_end_matches('\0')
                    .to_string())
                .collect::<Vec<_>>()
        );
        let _ = raw_simple(&mut stream, "ROLLBACK").await;
        let rows = engine_value_rows(&engine, &format!("SELECT count(*) FROM {table}"));
        assert_eq!(
            rows,
            vec![vec![Value::Long(if is_rollback { 0 } else { 1 })]],
            "{publish}: committed rows"
        );
    }
    handle.shutdown().await;
}

/// #688 round 4 (A2): in an extended pipeline, COMMIT AND CHAIN
/// publishing a staged INSERT counts for the cycle — cancelling
/// the following SELECT (parked at the query pause; see the A1
/// test for why this replaces the 1 ms statement_timeout) must
/// surface 40003, never 57014.
#[tokio::test(flavor = "multi_thread")]
async fn extended_commit_and_chain_publish_counts_688_r4() {
    let _serial = lock_chain_pause_688().await;
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    engine
        .execute("CREATE TABLE t688r4x (ts TIMESTAMP, sym SYMBOL, qty LONG)")
        .expect("create");
    let (addr, handle) = start_server(engine.clone(), AuthMode::Trust, None).await;
    let (mut stream, startup) = raw_connect(addr, "esuyo").await;
    let (backend_pid, backend_secret) = backend_key_688(&startup);
    // Arm before the pipeline is written: BEGIN / INSERT /
    // COMMIT AND CHAIN are not SELECTs, so the pause lands on
    // the trailing SELECT — after BEGIN, INSERT and the chained
    // publish have completed. Cancel it while parked, then
    // release and read the cycle's responses.
    arm_query_pause_next_for_engine(&engine);
    let pause_guard = ReleaseQueryPauseOnDrop;

    let mut wire = Vec::new();
    for sql in ["BEGIN", "COMMIT AND CHAIN"] {
        wire.extend(parse_msg("", sql, &[]));
        wire.extend(bind_msg("", "", &[], &[], &[]));
        wire.extend(execute_msg("", 0));
        if sql == "BEGIN" {
            wire.extend(parse_msg(
                "",
                "INSERT INTO t688r4x VALUES ($1, $2, $3)",
                &[0, 0, 0],
            ));
            wire.extend(bind_msg(
                "",
                "",
                &[0, 0, 0],
                &[
                    Some(b"2026-12-11 10:00:00".to_vec()),
                    Some(b"A".to_vec()),
                    Some(b"1".to_vec()),
                ],
                &[],
            ));
            wire.extend(execute_msg("", 0));
        }
    }
    wire.extend(parse_msg(
        "",
        "SELECT count(*) FROM generate_series(1, 90000) a, \
         generate_series(1, 90000) b",
        &[],
    ));
    wire.extend(bind_msg("", "", &[], &[], &[]));
    wire.extend(execute_msg("", 0));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write pipeline");
    wait_query_pause_reached_688().await;
    cancel_backend_repeated_688(addr, backend_pid, backend_secret).await;
    release_query_pause();
    drop(pause_guard);
    let msgs = read_until_ready(&mut stream).await;
    assert_eq!(
        count_kind(&msgs, b'C'),
        3,
        "BEGIN, INSERT and COMMIT completes before the failure: {msgs:?}"
    );
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("40003"),
        "COMMIT AND CHAIN published the staged INSERT; the cancel \
         must not invite resending the pipeline: {msgs:?}"
    );
    let _ = raw_simple(&mut stream, "ROLLBACK").await;
    let rows = engine_value_rows(&engine, "SELECT count(*) FROM t688r4x");
    assert_eq!(rows, vec![vec![Value::Long(1)]]);
    handle.shutdown().await;
}
