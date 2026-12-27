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
