use super::*;

/// Phase 7b deferred executemany coalescing: a pipelined batch of
/// Bind/Execute pairs for one INSERT must produce the exact wire
/// sequence (BindComplete, CommandComplete) x N at Sync, and a bad
/// parameter set must commit the prefix, error at the bad execute,
/// and skip the rest of the pipeline.
#[tokio::test(flavor = "multi_thread")]
async fn pipelined_executemany_coalesced_and_prefix_on_error() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    let sql = "INSERT INTO trades (ts, sym, px, qty, flag) VALUES ($1,$2,$3,$4,$5)";
    let oids = [
        Type::TIMESTAMP.oid(),
        Type::VARCHAR.oid(),
        Type::FLOAT8.oid(),
        Type::INT8.oid(),
        Type::BOOL.oid(),
    ];
    let mut wire = parse_msg("ins", sql, &oids);
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("parse");
    let msgs = read_until_ready(&mut stream).await;
    assert_eq!(count_kind(&msgs, b'1'), 1, "ParseComplete: {msgs:?}");

    let bind_one = |qty: &str| -> Vec<u8> {
        let params: Vec<Option<Vec<u8>>> = vec![
            Some(b"2026-12-11 12:00:00".to_vec()),
            Some(b"TSLA".to_vec()),
            Some(b"1.5".to_vec()),
            Some(qty.as_bytes().to_vec()),
            Some(b"t".to_vec()),
        ];
        let mut w = bind_msg("", "ins", &[0], &params, &[]);
        w.extend(execute_msg("", 0));
        w
    };

    // 25 pipelined executes, one Sync.
    let mut wire: Vec<u8> = Vec::new();
    for _ in 0..25 {
        wire.extend(bind_one("7"));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("pipeline");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    let mut expected: Vec<u8> = Vec::new();
    for _ in 0..25 {
        expected.push(b'2');
        expected.push(b'C');
    }
    expected.push(b'Z');
    assert_eq!(
        kinds, expected,
        "interleaved BindComplete/CommandComplete pairs"
    );
    for (kind, payload) in &msgs {
        if *kind == b'C' {
            assert_eq!(payload, b"INSERT 0 1\0");
        }
    }
    assert_eq!(count_kind(&msgs, b'E'), 0, "no error expected: {msgs:?}");

    let client = connect_ok(addr, "esuyo", None).await;
    let n: i64 = client
        .query_one("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("count")
        .get(0);
    assert_eq!(n, 29, "seeded 4 + coalesced 25");

    // Error prefix: set index 2 is bad; sets 3,4 must be skipped.
    let mut wire: Vec<u8> = Vec::new();
    for i in 0..5 {
        wire.extend(bind_one(if i == 2 { "not-a-number" } else { "9" }));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("pipeline2");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    assert_eq!(
        kinds,
        vec![b'2', b'C', b'2', b'C', b'2', b'E', b'Z'],
        "prefix pairs, failing BindComplete, ErrorResponse, Ready: {msgs:?}"
    );
    let n: i64 = client
        .query_one("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("count2")
        .get(0);
    assert_eq!(n, 31, "only the 2 good prefix executes committed");

    // Bind -> Describe(portal) -> Execute -> Sync (the pgjdbc shape):
    // the BindComplete suppressed at Bind time is flushed by the
    // Describe, and the deferred flush at Sync must NOT send it again.
    let mut wire = parse_msg("ins2", sql, &oids);
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("parse2");
    let _ = read_until_ready(&mut stream).await;
    let params: Vec<Option<Vec<u8>>> = vec![
        Some(b"2026-12-11 12:10:00".to_vec()),
        Some(b"TSLA".to_vec()),
        Some(b"2.5".to_vec()),
        Some(b"3".to_vec()),
        Some(b"t".to_vec()),
    ];
    let mut wire = bind_msg("", "ins2", &[0], &params, &[]);
    wire.extend(describe_msg(b'P', ""));
    wire.extend(execute_msg("", 0));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("describe pipeline");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    assert_eq!(
        kinds,
        vec![b'2', b'n', b'C', b'Z'],
        "BindComplete once, NoData, CommandComplete, Ready: {msgs:?}"
    );
    let n: i64 = client
        .query_one("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("count3")
        .get(0);
    assert_eq!(n, 32, "describe-pipeline insert committed exactly once");

    handle.shutdown().await;
}

/// Phase 7d Bug #16 regression: the psycopg/libpq pipeline shape
/// is Bind -> Describe(portal) -> Execute per row against a named
/// prepared statement and an unnamed portal, all before one Sync.
/// The Describe must not force a per-row flush: the whole
/// pipeline coalesces into one batch and the wire shows
/// (BindComplete, NoData, CommandComplete) per row. The error
/// case keeps (BindComplete, NoData, ErrorResponse) at the
/// failing execute and skips the rest.
#[tokio::test(flavor = "multi_thread")]
async fn pipelined_describe_between_bind_and_execute_coalesces() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    let sql = "INSERT INTO trades (ts, sym, px, qty, flag) VALUES ($1,$2,$3,$4,$5)";
    let oids = [
        Type::TIMESTAMP.oid(),
        Type::VARCHAR.oid(),
        Type::FLOAT8.oid(),
        Type::INT8.oid(),
        Type::BOOL.oid(),
    ];
    let mut wire = parse_msg("_pg3_0", sql, &oids);
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("parse");
    let msgs = read_until_ready(&mut stream).await;
    assert_eq!(count_kind(&msgs, b'1'), 1, "ParseComplete: {msgs:?}");

    // libpq shape: named statement, unnamed portal, Describe
    // between Bind and Execute, one Sync for the pipeline.
    let row = |qty: &str| -> Vec<u8> {
        let params: Vec<Option<Vec<u8>>> = vec![
            Some(b"2026-12-11 12:00:00".to_vec()),
            Some(b"TSLA".to_vec()),
            Some(b"1.5".to_vec()),
            Some(qty.as_bytes().to_vec()),
            Some(b"t".to_vec()),
        ];
        let mut w = bind_msg("", "_pg3_0", &[0], &params, &[]);
        w.extend(describe_msg(b'P', ""));
        w.extend(execute_msg("", 0));
        w
    };

    let mut wire: Vec<u8> = Vec::new();
    for _ in 0..25 {
        wire.extend(row("7"));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("pipeline");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    let mut expected: Vec<u8> = Vec::new();
    for _ in 0..25 {
        expected.extend_from_slice(b"2nC");
    }
    expected.push(b'Z');
    assert_eq!(
        kinds, expected,
        "interleaved BindComplete/NoData/CommandComplete triples"
    );
    assert_eq!(count_kind(&msgs, b'E'), 0, "no error expected: {msgs:?}");

    let client = connect_ok(addr, "esuyo", None).await;
    let n: i64 = client
        .query_one("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("count")
        .get(0);
    assert_eq!(n, 29, "seeded 4 + coalesced 25");

    // Error prefix in the same shape: set 2 bad, sets 3-4 skipped.
    let mut wire: Vec<u8> = Vec::new();
    for i in 0..5 {
        wire.extend(row(if i == 2 { "not-a-number" } else { "9" }));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("pipeline2");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    assert_eq!(
        kinds,
        vec![b'2', b'n', b'C', b'2', b'n', b'C', b'2', b'n', b'E', b'Z'],
        "prefix triples, failing BindComplete/NoData/Error, Ready: {msgs:?}"
    );
    let n: i64 = client
        .query_one("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("count2")
        .get(0);
    assert_eq!(n, 31, "only the 2 good prefix executes committed");

    // A following pipeline still coalesces (sequence reset at Sync).
    let mut wire: Vec<u8> = Vec::new();
    for _ in 0..3 {
        wire.extend(row("5"));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("pipeline3");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    assert_eq!(
        kinds,
        vec![b'2', b'n', b'C', b'2', b'n', b'C', b'2', b'n', b'C', b'Z'],
        "post-error pipeline coalesces again: {msgs:?}"
    );
    let n: i64 = client
        .query_one("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("count3")
        .get(0);
    assert_eq!(n, 34, "post-error pipeline committed");

    handle.shutdown().await;
}

/// Bug #22 regression: the *unnamed* statement pipeline shape
/// (`Parse("")/Bind("","")/Execute("")` repeated, one Sync per N)
/// must coalesce like the named-statement pipeline instead of
/// flushing the deferred batch at every Parse (which made each
/// row its own append — one WAL group-commit fsync per row on a
/// disk store, ~1k rows/s). Wire order per row is exactly
/// ParseComplete/BindComplete/CommandComplete; an error at row
/// `s` commits the prefix, emits the failing row's preceding
/// ParseComplete/BindComplete, then the ErrorResponse, and
/// skips the rest of the pipeline.
#[tokio::test(flavor = "multi_thread")]
async fn pipelined_unnamed_parse_per_row_coalesces_and_prefix_on_error() {
    let (addr, handle) = start_server(seeded_engine(), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    let sql = "INSERT INTO trades (ts, sym, px, qty, flag) VALUES ($1,$2,$3,$4,$5)";
    let oids = [
        Type::TIMESTAMP.oid(),
        Type::VARCHAR.oid(),
        Type::FLOAT8.oid(),
        Type::INT8.oid(),
        Type::BOOL.oid(),
    ];
    let row = |qty: &str| -> Vec<u8> {
        let params: Vec<Option<Vec<u8>>> = vec![
            Some(b"2026-12-11 12:00:00".to_vec()),
            Some(b"TSLA".to_vec()),
            Some(b"1.5".to_vec()),
            Some(qty.as_bytes().to_vec()),
            Some(b"t".to_vec()),
        ];
        let mut w = parse_msg("", sql, &oids);
        w.extend(bind_msg("", "", &[0], &params, &[]));
        w.extend(execute_msg("", 0));
        w
    };

    // 25 unnamed Parse/Bind/Execute triples, one Sync.
    let mut wire: Vec<u8> = Vec::new();
    for _ in 0..25 {
        wire.extend(row("7"));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("pipeline");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    let mut expected: Vec<u8> = Vec::new();
    for _ in 0..25 {
        expected.extend_from_slice(b"12C");
    }
    expected.push(b'Z');
    assert_eq!(
        kinds, expected,
        "interleaved ParseComplete/BindComplete/CommandComplete triples: {msgs:?}"
    );
    assert_eq!(count_kind(&msgs, b'E'), 0, "no error expected: {msgs:?}");

    let client = connect_ok(addr, "esuyo", None).await;
    let n: i64 = client
        .query_one("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("count")
        .get(0);
    assert_eq!(n, 29, "seeded 4 + coalesced 25");

    // Error prefix in the unnamed shape: row 2 bad, rows 3-4 skipped.
    let mut wire: Vec<u8> = Vec::new();
    for i in 0..5 {
        wire.extend(row(if i == 2 { "not-a-number" } else { "9" }));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("pipeline2");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    assert_eq!(
        kinds,
        vec![b'1', b'2', b'C', b'1', b'2', b'C', b'1', b'2', b'E', b'Z'],
        "prefix triples, failing ParseComplete/BindComplete/Error, Ready: {msgs:?}"
    );
    let n: i64 = client
        .query_one("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("count2")
        .get(0);
    assert_eq!(n, 31, "only the 2 good prefix executes committed");

    // A following pipeline still coalesces (sequence reset at Sync).
    let mut wire: Vec<u8> = Vec::new();
    for _ in 0..3 {
        wire.extend(row("5"));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("pipeline3");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    assert_eq!(
        kinds,
        vec![b'1', b'2', b'C', b'1', b'2', b'C', b'1', b'2', b'C', b'Z'],
        "post-error unnamed pipeline coalesces again: {msgs:?}"
    );

    // Unnamed Parse + Bind/Describe(portal)/Execute per row: the
    // deferred NoData and ParseComplete markers interleave.
    let row_d = |qty: &str| -> Vec<u8> {
        let params: Vec<Option<Vec<u8>>> = vec![
            Some(b"2026-12-11 12:00:00".to_vec()),
            Some(b"TSLA".to_vec()),
            Some(b"1.5".to_vec()),
            Some(qty.as_bytes().to_vec()),
            Some(b"t".to_vec()),
        ];
        let mut w = parse_msg("", sql, &oids);
        w.extend(bind_msg("", "", &[0], &params, &[]));
        w.extend(describe_msg(b'P', ""));
        w.extend(execute_msg("", 0));
        w
    };
    let mut wire: Vec<u8> = Vec::new();
    for _ in 0..4 {
        wire.extend(row_d("3"));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("pipeline4");
    let msgs = read_until_ready(&mut stream).await;
    let kinds: Vec<u8> = msgs.iter().map(|(k, _)| *k).collect();
    assert_eq!(
        kinds,
        vec![
            b'1', b'2', b'n', b'C', b'1', b'2', b'n', b'C', b'1', b'2', b'n', b'C', b'1', b'2',
            b'n', b'C', b'Z'
        ],
        "ParseComplete/BindComplete/NoData/CommandComplete quads: {msgs:?}"
    );
    let n: i64 = client
        .query_one("SELECT COUNT(*) FROM trades", &[])
        .await
        .expect("count4")
        .get(0);
    assert_eq!(n, 38, "31 + post-error 3 + describe-pipeline 4");

    handle.shutdown().await;
}

/// Bug #22 durability: rows coalesced from an unnamed
/// Parse-per-row pipeline are durable after a server restart on
/// a disk store (the batch lands in one append whose flush
/// completes before the Syncs ReadyForQuery acknowledgement).
#[tokio::test(flavor = "multi_thread")]
async fn pipelined_unnamed_parse_durable_across_restart() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    engine
        .execute(
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, flag BOOLEAN)",
        )
        .expect("create");
    let (addr, handle) = start_server(engine.clone(), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    let sql = "INSERT INTO trades (ts, sym, px, qty, flag) VALUES ($1,$2,$3,$4,$5)";
    let oids = [
        Type::TIMESTAMP.oid(),
        Type::VARCHAR.oid(),
        Type::FLOAT8.oid(),
        Type::INT8.oid(),
        Type::BOOL.oid(),
    ];
    let mut wire: Vec<u8> = Vec::new();
    for i in 0..10 {
        let params: Vec<Option<Vec<u8>>> = vec![
            Some(b"2026-12-11 12:00:00".to_vec()),
            Some(format!("SYM{i}").into_bytes()),
            Some(b"1.5".to_vec()),
            Some(b"7".to_vec()),
            Some(b"t".to_vec()),
        ];
        wire.extend(parse_msg("", sql, &oids));
        wire.extend(bind_msg("", "", &[0], &params, &[]));
        wire.extend(execute_msg("", 0));
    }
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("pipeline");
    let msgs = read_until_ready(&mut stream).await;
    assert_eq!(count_kind(&msgs, b'1'), 10, "ParseCompletes: {msgs:?}");
    assert_eq!(count_kind(&msgs, b'C'), 10, "CommandCompletes: {msgs:?}");
    assert_eq!(count_kind(&msgs, b'E'), 0, "no error expected: {msgs:?}");

    handle.shutdown().await;
    drop(engine);

    let reopened = Engine::open(dir.path()).expect("reopen disk engine");
    let rows = engine_value_rows(&reopened, "SELECT COUNT(*) FROM trades");
    assert_eq!(
        rows[0][0],
        Value::Long(10),
        "coalesced rows survive restart"
    );
    let rows = engine_value_rows(&reopened, "SELECT sym FROM trades WHERE qty = 7");
    assert_eq!(rows.len(), 10, "distinct symbols persisted: {rows:?}");
}

// ---------------------------------------------------------------------------
// N2: smallint / integer / real on the wire (design §12, §15)
// ---------------------------------------------------------------------------

fn numeric_engine() -> Arc<Engine> {
    let engine = Engine::in_memory();
    for sql in [
        "CREATE TABLE nums (ts TIMESTAMP, s SMALLINT, i INTEGER, r REAL)",
        "INSERT INTO nums VALUES \
         ('2026-12-11 10:00:00', 7, 42, 0.1), \
         ('2026-12-11 10:01:00', NULL, NULL, NULL), \
         ('2026-12-11 10:02:00', -32767, -2147483647, 2.5)",
    ] {
        engine
            .execute(sql)
            .unwrap_or_else(|e| panic!("seed {sql}: {e}"));
    }
    Arc::new(engine)
}

/// RowDescription for narrow columns carries the PG type OIDs
/// (21 int2, 23 int4, 700 float4) and fixed widths (2/4/4).
#[tokio::test(flavor = "multi_thread")]
async fn raw_row_description_oids_for_narrow_types() {
    let (addr, handle) = start_server(numeric_engine(), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    let mut wire = parse_msg("", "SELECT ts, s, i, r FROM nums", &[]);
    wire.extend(describe_msg(b'S', ""));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write describe");
    let msgs = read_until_ready(&mut stream).await;
    assert!(error_code(&msgs).is_none(), "describe failed: {msgs:?}");
    let desc = msgs
        .iter()
        .find(|(k, _)| *k == b'T')
        .expect("row description");
    // Field: name\0, table oid i32, attr i16, type oid i32,
    // typlen i16, typmod i32, format i16.
    let p = &desc.1;
    let n = i16::from_be_bytes([p[0], p[1]]) as usize;
    let mut i = 2usize;
    let mut oids = Vec::new();
    let mut lens = Vec::new();
    for _ in 0..n {
        while p[i] != 0 {
            i += 1;
        }
        i += 1; // name NUL
        i += 4; // table oid
        i += 2; // attr
        oids.push(i32::from_be_bytes(p[i..i + 4].try_into().expect("oid")));
        i += 4;
        lens.push(i16::from_be_bytes(p[i..i + 2].try_into().expect("len")));
        i += 2;
        i += 4; // typmod
        i += 2; // format
    }
    assert_eq!(
        oids,
        vec![1114, 21, 23, 700],
        "timestamp, int2, int4, float4"
    );
    assert_eq!(lens, vec![8, 2, 4, 4]);

    handle.shutdown().await;
}

/// Binary parameters at PG widths (INT2 2 B, INT4 4 B, FLOAT4 4 B)
/// round-trip; binary results come back at the same widths; a
/// bad-length binary INT2 and an out-of-range text INT2 parameter
/// are rejected without killing the connection; text results for
/// `real` use the f32 shortest form.
#[tokio::test(flavor = "multi_thread")]
async fn raw_binary_narrow_types_round_trip_and_param_rejects() {
    let (addr, handle) = start_server(numeric_engine(), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    // Binary params at PG widths, binary results.
    let sql = "SELECT s, i, r FROM nums WHERE s = $1 AND i = $2 AND r > $3";
    let mut wire = parse_msg("", sql, &[21, 23, 700]);
    wire.extend(bind_msg(
        "",
        "",
        &[1, 1, 1],
        &[
            Some(7i16.to_be_bytes().to_vec()),
            Some(42i32.to_be_bytes().to_vec()),
            Some(0.05f32.to_be_bytes().to_vec()),
        ],
        &[1],
    ));
    wire.extend(execute_msg("", 0));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write binary");
    let msgs = read_until_ready(&mut stream).await;
    assert!(error_code(&msgs).is_none(), "binary query failed: {msgs:?}");
    let rows: Vec<&Vec<u8>> = msgs
        .iter()
        .filter(|(kind, _)| *kind == b'D')
        .map(|(_, p)| p)
        .collect();
    assert_eq!(rows.len(), 1, "rows: {msgs:?}");
    let vals = decode_raw_row(rows[0]);
    assert_eq!(
        vals[0].as_deref(),
        Some(&7i16.to_be_bytes()[..]),
        "int2 width"
    );
    assert_eq!(
        vals[1].as_deref(),
        Some(&42i32.to_be_bytes()[..]),
        "int4 width"
    );
    assert_eq!(
        vals[2].as_deref(),
        Some(&0.1f32.to_be_bytes()[..]),
        "float4 value"
    );

    // Text-format real result: shortest f32 text, not the f64 expansion.
    let mut wire = parse_msg("", "SELECT r FROM nums WHERE s = 7", &[]);
    wire.extend(bind_msg("", "", &[], &[], &[0]));
    wire.extend(execute_msg("", 0));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write text result");
    let msgs = read_until_ready(&mut stream).await;
    assert!(error_code(&msgs).is_none(), "{msgs:?}");
    let row = msgs.iter().find(|(k, _)| *k == b'D').expect("data row");
    assert_eq!(decode_text_row(&row.1)[0].as_deref(), Some("0.1"));

    // Bad binary length for INT2 (3 bytes) -> invalid parameter value.
    let mut wire = parse_msg("", "SELECT CAST($1 AS smallint)", &[21]);
    wire.extend(bind_msg("", "", &[1], &[Some(vec![0, 7, 9])], &[]));
    wire.extend(execute_msg("", 0));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write bad length");
    let msgs = read_until_ready(&mut stream).await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("22023"),
        "bad INT2 length must be 22023: {msgs:?}"
    );

    // Text INT2 parameter out of range -> 22003.
    let mut wire = parse_msg("", "SELECT CAST($1 AS smallint)", &[21]);
    wire.extend(bind_msg("", "", &[0], &[Some(b"40000".to_vec())], &[]));
    wire.extend(execute_msg("", 0));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write text range");
    let msgs = read_until_ready(&mut stream).await;
    assert_eq!(
        error_code(&msgs).as_deref(),
        Some("22003"),
        "smallint out of range must be 22003: {msgs:?}"
    );

    // Text FLOAT4 parameter round-trips through f32 text.
    let mut wire = parse_msg("", "SELECT CAST($1 AS real)", &[700]);
    wire.extend(bind_msg("", "", &[0], &[Some(b"0.1".to_vec())], &[0]));
    wire.extend(execute_msg("", 0));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write float4 text");
    let msgs = read_until_ready(&mut stream).await;
    assert!(error_code(&msgs).is_none(), "{msgs:?}");
    let row = msgs.iter().find(|(k, _)| *k == b'D').expect("data row");
    assert_eq!(decode_text_row(&row.1)[0].as_deref(), Some("0.1"));

    handle.shutdown().await;
}

/// Through tokio-postgres: RowDescription OIDs are INT2/INT4/FLOAT4,
/// binary typed parameters at those widths insert and read back,
/// and an out-of-range text parameter surfaces as 22003.
#[tokio::test(flavor = "multi_thread")]
async fn wire_typed_binary_params_and_results() {
    let (addr, handle) = start_server(numeric_engine(), AuthMode::Trust, None).await;
    let client = connect_ok(addr, "esuyo", None).await;

    let stmt = client
        .prepare("SELECT s, i, r FROM nums")
        .await
        .expect("prepare");
    let oids: Vec<u32> = stmt.columns().iter().map(|c| c.type_().oid()).collect();
    assert_eq!(
        oids,
        vec![Type::INT2.oid(), Type::INT4.oid(), Type::FLOAT4.oid()]
    );

    // Binary INSERT with typed narrow parameters.
    let ins = client
        .prepare_typed(
            "INSERT INTO nums VALUES ('2026-12-11 12:00:00', $1, $2, $3)",
            &[Type::INT2, Type::INT4, Type::FLOAT4],
        )
        .await
        .expect("prepare insert");
    let n = client
        .execute(&ins, &[&-12345i16, &-2147483647i32, &2.5f32])
        .await
        .expect("binary insert");
    assert_eq!(n, 1);

    // Read back: binary results decode as i16/i32/f32.
    let stmt = client
        .prepare("SELECT s, i, r FROM nums WHERE s = -12345")
        .await
        .expect("prepare select");
    let row = client.query_one(&stmt, &[]).await.expect("select");
    assert_eq!(row.get::<_, i16>(0), -12345);
    assert_eq!(row.get::<_, i32>(1), -2147483647);
    assert_eq!(row.get::<_, f32>(2), 2.5f32);

    // Parameter expressions at the narrow widths.
    let stmt = client
        .prepare_typed(
            "SELECT CAST($1 AS smallint), CAST($2 AS integer), CAST($3 AS real)",
            &[Type::INT2, Type::INT4, Type::FLOAT4],
        )
        .await
        .expect("prepare casts");
    let row = client
        .query_one(&stmt, &[&7i16, &42i32, &0.1f32])
        .await
        .expect("casts");
    assert_eq!(row.get::<_, i16>(0), 7);
    assert_eq!(row.get::<_, i32>(1), 42);
    assert_eq!(row.get::<_, f32>(2), 0.1f32);

    // Text parameter out of smallint range -> 22003. R2 infers the cast's
    // target type for a bare placeholder, so spell the text input cast.
    let err = client
        .query("SELECT CAST($1::text AS smallint)", &[&"40000"])
        .await
        .expect_err("cast overflow must error");
    assert_eq!(db_code(&err).as_deref(), Some("22003"), "{err:?}");

    handle.shutdown().await;
}
