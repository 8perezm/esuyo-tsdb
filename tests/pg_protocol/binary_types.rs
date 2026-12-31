use super::*;

// ---------------------------------------------------------------------------
// Review-tz pgwire defects: #2 (extended-protocol multi-partition
// session zone), #5 (COPY FROM zone), #8 (aware binary parameter
// type), #17 (COPY TO zone), #20 (transactional SET).
// ---------------------------------------------------------------------------

/// Binary `timestamptz` parameter value (microseconds since
/// 2000-01-01) without needing tokio-postgres' chrono feature.
#[derive(Debug)]
struct PgTsBinary(pub(super) i64);

impl tokio_postgres::types::ToSql for PgTsBinary {
    fn accepts(ty: &Type) -> bool {
        matches!(ty, &Type::TIMESTAMPTZ | &Type::TIMESTAMP | &Type::UNKNOWN)
    }
    fn to_sql(
        &self,
        _ty: &Type,
        out: &mut bytes::BytesMut,
    ) -> Result<tokio_postgres::types::IsNull, Box<dyn std::error::Error + Send + Sync>> {
        out.extend_from_slice(&self.0.to_be_bytes());
        Ok(tokio_postgres::types::IsNull::No)
    }
    tokio_postgres::types::to_sql_checked!();
}

/// Binary `timestamptz` result value (microseconds since
/// 2000-01-01); `&[u8]` only accepts BYTEA columns, so read the
/// raw 8 bytes through a dedicated `FromSql` wrapper.
#[derive(Debug)]
struct PgTsOut(pub(super) i64);

impl<'a> tokio_postgres::types::FromSql<'a> for PgTsOut {
    fn from_sql(
        _ty: &Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let arr: [u8; 8] = raw.try_into().map_err(|_| "bad timestamptz width")?;
        Ok(PgTsOut(i64::from_be_bytes(arr)))
    }
    fn accepts(ty: &Type) -> bool {
        matches!(ty, &Type::TIMESTAMPTZ | &Type::TIMESTAMP)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_tz_session_copy_and_params() {
    use futures::SinkExt as _;

    let engine = Arc::new(Engine::in_memory());
    for sql in [
        "CREATE TABLE mp (ts TIMESTAMP, tz TIMESTAMPTZ, sym SYMBOL, px DOUBLE)",
        "INSERT INTO mp VALUES \
         ('2024-11-03 05:30:00', TIMESTAMPTZ '2024-11-03 05:30:00+00', 'A', 2), \
         ('2024-02-10 05:30:00', TIMESTAMPTZ '2024-02-10 05:30:00+00', 'A', 4)",
        "CREATE TABLE cf (ts TIMESTAMP, tz TIMESTAMPTZ, sym SYMBOL)",
        "CREATE TABLE ct (ts TIMESTAMP, tz TIMESTAMPTZ, sym SYMBOL)",
        "INSERT INTO ct VALUES ('2024-01-15 12:00:00', '2024-01-15 17:00:00+00', 'A')",
    ] {
        engine
            .execute(sql)
            .unwrap_or_else(|e| panic!("seed {sql}: {e}"));
    }
    let (addr, handle) = start_server(Arc::clone(&engine), AuthMode::Trust, None).await;
    let mut client = connect_ok(addr, "esuyo", None).await;

    // Defect #20: SET is transactional; interval form accepted;
    // SHOW canonicalises case.
    simple_text_rows(&mut client, "SET TIME ZONE 'America/New_York'").await;
    simple_text_rows(&mut client, "BEGIN").await;
    simple_text_rows(&mut client, "SET TIME ZONE 'UTC'").await;
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("UTC".to_string())]]
    );
    simple_text_rows(&mut client, "ROLLBACK").await;
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("America/New_York".to_string())]],
        "ROLLBACK must restore the BEGIN-time session zone"
    );
    simple_text_rows(&mut client, "SET TIME ZONE 'asia/kolkata'").await;
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("Asia/Kolkata".to_string())]]
    );
    simple_text_rows(&mut client, "SET TIME ZONE INTERVAL '5 hours'").await;
    assert_eq!(
        simple_text_rows(
            &mut client,
            "SELECT (TIMESTAMPTZ '2024-01-15 12:00:00+00')::text"
        )
        .await,
        vec![vec![Some("2024-01-15 17:00:00+05".to_string())]]
    );

    // Defect #2 over the extended protocol (binary params/results):
    // multi-partition TIMESTAMPTZ text rendering uses the session
    // zone; the instant itself is unchanged.
    simple_text_rows(&mut client, "SET TIME ZONE 'America/New_York'").await;
    let stmt = client
        .prepare_typed("SELECT (tz)::text FROM mp WHERE px = $1", &[Type::FLOAT8])
        .await
        .expect("prepare tz text");
    let row = client
        .query_one(&stmt, &[&2.0f64])
        .await
        .expect("extended tz text");
    assert_eq!(row.get::<_, String>(0), "2024-11-03 01:30:00-04");
    let stmt = client
        .prepare_typed("SELECT tz FROM mp WHERE px = $1", &[Type::FLOAT8])
        .await
        .expect("prepare tz bytes");
    let row = client
        .query_one(&stmt, &[&2.0f64])
        .await
        .expect("extended tz binary");
    assert_eq!(stmt.columns()[0].type_(), &Type::TIMESTAMPTZ);
    assert_eq!(
        row.get::<_, PgTsOut>(0).0,
        (1_730_611_800i64 - 946_684_800) * 1_000_000,
        "stored instant is 2024-11-03 05:30:00Z regardless of session zone"
    );

    // Defect #8: a bare aware (binary timestamptz) parameter keeps
    // its type: Describe reports OID 1184, pg_typeof agrees, and
    // the binary result value round-trips.
    // Typed prepare mirrors a real driver (psycopg) sending the
    // timestamptz type OID hint for an aware parameter value.
    let stmt = client
        .prepare_typed("SELECT $1", &[Type::TIMESTAMPTZ])
        .await
        .expect("prepare bare param");
    // 2024-01-15 12:00:00+05:30 == 06:30:00Z == epoch 1705300200.
    let pg_us = (1_705_300_200i64 - 946_684_800) * 1_000_000;
    let row = client
        .query_one(&stmt, &[&PgTsBinary(pg_us)])
        .await
        .expect("bare aware param");
    assert_eq!(
        stmt.columns()[0].type_(),
        &Type::TIMESTAMPTZ,
        "bare aware parameter must describe as timestamptz (1184)"
    );
    assert_eq!(row.get::<_, PgTsOut>(0).0, pg_us);
    let stmt = client
        .prepare_typed("SELECT pg_typeof($1)", &[Type::TIMESTAMPTZ])
        .await
        .expect("prepare pg_typeof param");
    let row = client
        .query_one(&stmt, &[&PgTsBinary(pg_us)])
        .await
        .expect("pg_typeof aware param");
    assert_eq!(row.get::<_, String>(0), "timestamp with time zone");

    // Defect #5: COPY FROM offset-less TIMESTAMPTZ text reads in
    // the session zone (New York here), like INSERT.
    let sink = client
        .copy_in::<_, bytes::Bytes>("COPY cf FROM STDIN WITH (FORMAT csv)")
        .await
        .expect("copy in");
    tokio::pin!(sink);
    sink.send(bytes::Bytes::from_static(
        b"2024-01-15 12:00:00,2024-01-15 12:00:00,N1\n",
    ))
    .await
    .expect("copy chunk");
    sink.finish().await.expect("copy finish");
    assert_eq!(
        simple_text_rows(&mut client, "SELECT (tz)::text FROM cf").await,
        vec![vec![Some("2024-01-15 12:00:00-05".to_string())]],
        "COPY FROM must decode offset-less timestamptz in the session zone"
    );
    simple_text_rows(&mut client, "SET TIME ZONE 'UTC'").await;
    assert_eq!(
        simple_text_rows(&mut client, "SELECT (tz)::text FROM cf").await,
        vec![vec![Some("2024-01-15 17:00:00+00".to_string())]]
    );

    // Defect #17: COPY TO text renders TIMESTAMPTZ in the session
    // zone, on both the streaming (plain table) and materialised
    // (COPY (SELECT...)) paths.
    simple_text_rows(&mut client, "SET TIME ZONE 'America/New_York'").await;
    for stmt_sql in [
        "COPY ct TO STDOUT WITH (FORMAT text)",
        "COPY (SELECT tz FROM ct) TO STDOUT WITH (FORMAT text)",
    ] {
        let stream = client
            .copy_out(stmt_sql)
            .await
            .unwrap_or_else(|e| panic!("copy out {stmt_sql}: {e}"));
        tokio::pin!(stream);
        let mut data = Vec::new();
        while let Some(chunk) = stream.next().await {
            data.extend_from_slice(&chunk.expect("copy chunk"));
        }
        let text = String::from_utf8_lossy(&data);
        assert!(
            text.contains("2024-01-15 12:00:00-05"),
            "COPY TO must render in session zone ({stmt_sql}): {text:?}"
        );
    }

    handle.shutdown().await;
}

/// N21: `SET LOCAL TIME ZONE` outside a transaction block is a no-op;
/// inside one it applies for the block only and reverts at both
/// COMMIT and ROLLBACK.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_set_local_time_zone_scoping() {
    let engine = Arc::new(Engine::in_memory());
    let (addr, handle) = start_server(Arc::clone(&engine), AuthMode::Trust, None).await;
    let mut client = connect_ok(addr, "esuyo", None).await;

    simple_text_rows(&mut client, "SET TIME ZONE 'UTC'").await;
    // Outside a transaction block: no-op (PostgreSQL also emits a
    // 25P01 notice — #670 measured, was 25001 here — which
    // tokio-postgres does not surface here).
    simple_text_rows(&mut client, "SET LOCAL TIME ZONE 'America/New_York'").await;
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("UTC".to_string())]],
        "SET LOCAL outside a transaction must not change the session zone"
    );

    // Inside a block: applies, then reverts at COMMIT.
    simple_text_rows(&mut client, "BEGIN").await;
    simple_text_rows(&mut client, "SET LOCAL TIME ZONE 'America/New_York'").await;
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("America/New_York".to_string())]]
    );
    assert_eq!(
        simple_text_rows(
            &mut client,
            "SELECT (TIMESTAMPTZ '2024-01-15 17:00:00+00')::text"
        )
        .await,
        vec![vec![Some("2024-01-15 12:00:00-05".to_string())]]
    );
    simple_text_rows(&mut client, "COMMIT").await;
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("UTC".to_string())]],
        "SET LOCAL must revert at COMMIT"
    );

    // And at ROLLBACK.
    simple_text_rows(&mut client, "BEGIN").await;
    simple_text_rows(&mut client, "SET LOCAL TIME ZONE 'Asia/Kolkata'").await;
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("Asia/Kolkata".to_string())]]
    );
    simple_text_rows(&mut client, "ROLLBACK").await;
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("UTC".to_string())]],
        "SET LOCAL must revert at ROLLBACK"
    );

    handle.shutdown().await;
}

/// T11 (round 3): a plain SET inside the same transaction as a
/// SET LOCAL survives COMMIT (both orders); ROLLBACK still discards it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_set_local_then_set_survives_commit() {
    let engine = Arc::new(Engine::in_memory());
    let (addr, handle) = start_server(Arc::clone(&engine), AuthMode::Trust, None).await;
    let mut client = connect_ok(addr, "esuyo", None).await;

    simple_text_rows(&mut client, "SET TIME ZONE 'UTC'").await;
    simple_text_rows(&mut client, "BEGIN").await;
    simple_text_rows(&mut client, "SET LOCAL TIME ZONE 'Asia/Kolkata'").await;
    simple_text_rows(&mut client, "SET TIME ZONE 'America/New_York'").await;
    simple_text_rows(&mut client, "COMMIT").await;
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("America/New_York".to_string())]],
        "plain SET after SET LOCAL must survive COMMIT"
    );

    simple_text_rows(&mut client, "BEGIN").await;
    simple_text_rows(&mut client, "SET TIME ZONE 'Asia/Kolkata'").await;
    simple_text_rows(&mut client, "SET LOCAL TIME ZONE 'Europe/London'").await;
    simple_text_rows(&mut client, "ROLLBACK").await;
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("America/New_York".to_string())]],
        "ROLLBACK must restore the pre-transaction zone wholesale"
    );

    handle.shutdown().await;
}

/// T8 (round 3): startup `options=-c timezone=...` seeds the session
/// zone, and timezone is reported via ParameterStatus (both cases).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_startup_timezone_option() {
    let engine = Arc::new(Engine::in_memory());
    let (addr, handle) = start_server(Arc::clone(&engine), AuthMode::Trust, None).await;
    let mut config = tokio_postgres::Config::new();
    config.host("127.0.0.1");
    config.port(addr.port());
    config.user("esuyo");
    config.dbname("esuyo");
    config.options("-c timezone=America/New_York");
    let (mut client, connection) = config
        .connect(NoTls)
        .await
        .unwrap_or_else(|e| panic!("connect with options should succeed: {e}"));
    tokio::spawn(async move {
        let _ = connection.await;
    });
    // tokio-postgres exposes no parameter_status() accessor; the
    // ParameterStatus reporting itself is exercised by the Python
    // harness (psycopg) in the round-3 review runs.
    assert_eq!(
        simple_text_rows(&mut client, "SHOW TIME ZONE").await,
        vec![vec![Some("America/New_York".to_string())]]
    );
    assert_eq!(
        simple_text_rows(
            &mut client,
            "SELECT (TIMESTAMPTZ '2024-01-15 17:00:00+00')::text"
        )
        .await,
        vec![vec![Some("2024-01-15 12:00:00-05".to_string())]]
    );

    handle.shutdown().await;
}

/// Binary COPY payload field extraction: `data` is a full PG binary
/// COPY stream (19-byte header, one row, -1 terminator, -1 trailer).
fn binary_copy_fields(data: &[u8]) -> Vec<Vec<u8>> {
    assert!(data.len() >= 19, "binary COPY header missing");
    assert_eq!(&data[0..11], b"PGCOPY\n\xff\r\n\0", "binary COPY signature");
    let mut pos = 19;
    let nfields = i16::from_be_bytes(data[pos..pos + 2].try_into().unwrap());
    pos += 2;
    assert!(nfields >= 0, "unexpected terminator before fields");
    let mut fields = Vec::new();
    for _ in 0..nfields {
        let len = i32::from_be_bytes(data[pos..pos + 4].try_into().unwrap());
        pos += 4;
        assert!(len >= 0, "unexpected NULL in test payload");
        fields.push(data[pos..pos + len as usize].to_vec());
        pos += len as usize;
    }
    fields
}

fn binary_copy_row(fields: &[&[u8]]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(b"PGCOPY\n\xff\r\n\0");
    out.extend_from_slice(&0u32.to_be_bytes()); // flags
    out.extend_from_slice(&0u32.to_be_bytes()); // header extension length
    out.extend_from_slice(&(fields.len() as i16).to_be_bytes());
    for f in fields {
        out.extend_from_slice(&(f.len() as i32).to_be_bytes());
        out.extend_from_slice(f);
    }
    out.extend_from_slice(&(-1i16).to_be_bytes());
    out.extend_from_slice(&(-1i32).to_be_bytes());
    out
}

/// N4 + N5: binary COPY uses the PostgreSQL wire widths — DATE is a
/// 4-byte day count since 2000-01-01 (both directions) and INTERVAL
/// is the 16-byte (time_us, days, months) triple on COPY TO.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_binary_copy_date_and_interval() {
    use futures::{SinkExt as _, StreamExt as _};

    let engine = Arc::new(Engine::in_memory());
    for sql in [
        "CREATE TABLE bd (ts TIMESTAMP, d DATE, sym SYMBOL)",
        "INSERT INTO bd VALUES ('2024-01-15 12:00:00', DATE '2024-01-15', 'A')",
        "CREATE TABLE bd2 (ts TIMESTAMP, d DATE, sym SYMBOL)",
    ] {
        engine
            .execute(sql)
            .unwrap_or_else(|e| panic!("seed {sql}: {e}"));
    }
    let (addr, handle) = start_server(Arc::clone(&engine), AuthMode::Trust, None).await;
    let mut client = connect_ok(addr, "esuyo", None).await;

    // N4 COPY TO: DATE field is exactly 4 bytes, 8780 days after
    // 2000-01-01 (2024-01-15), big-endian.
    //
    // tokio-postgres stops yielding a CopyOutStream at CopyDone while
    // CommandComplete/ReadyForQuery are still in flight. Drop the stream
    // (closing its response channel) before issuing the next command;
    // keeping an exhausted stream pinned makes the connection task block
    // on a full response channel if the server flushes those messages
    // separately (timing-dependent hang, wirefuzz round 6).
    let fields = {
        let stream = client
            .copy_out("COPY bd TO STDOUT WITH (FORMAT binary)")
            .await
            .expect("binary copy out date");
        tokio::pin!(stream);
        let mut data = Vec::new();
        while let Some(chunk) = stream.next().await {
            data.extend_from_slice(&chunk.expect("copy chunk"));
        }
        binary_copy_fields(&data)
    };
    assert_eq!(fields.len(), 3, "ts, date, sym expected: {fields:?}");
    assert_eq!(fields[1].len(), 4, "DATE binary field must be 4 bytes");
    assert_eq!(
        i32::from_be_bytes(fields[1].clone().try_into().unwrap()),
        8780
    );

    // N5 COPY TO: INTERVAL field is 16 bytes (time_us, days, months).
    let fields = {
        let stream = client
            .copy_out("COPY (SELECT INTERVAL '1 day 2 hours') TO STDOUT WITH (FORMAT binary)")
            .await
            .expect("binary copy out interval");
        tokio::pin!(stream);
        let mut data = Vec::new();
        while let Some(chunk) = stream.next().await {
            data.extend_from_slice(&chunk.expect("copy chunk"));
        }
        binary_copy_fields(&data)
    };
    assert_eq!(fields.len(), 1, "one interval field expected: {fields:?}");
    assert_eq!(
        fields[0].len(),
        16,
        "INTERVAL binary field must be 16 bytes"
    );
    let time_us = i64::from_be_bytes(fields[0][0..8].try_into().unwrap());
    let days = i32::from_be_bytes(fields[0][8..12].try_into().unwrap());
    let months = i32::from_be_bytes(fields[0][12..16].try_into().unwrap());
    assert_eq!((time_us, days, months), (7_200_000_000, 1, 0));

    // N4 COPY FROM: a 4-byte PG day count decodes back to the date.
    // ts = 2024-01-15 12:00:00 UTC = (1705320000 - 946684800) us.
    let ts_us: i64 = (1_705_320_000i64 - 946_684_800) * 1_000_000;
    let payload = binary_copy_row(&[&ts_us.to_be_bytes(), &8780i32.to_be_bytes(), b"A"]);
    let sink = client
        .copy_in::<_, bytes::Bytes>("COPY bd2 FROM STDIN WITH (FORMAT binary)")
        .await
        .expect("binary copy in");
    tokio::pin!(sink);
    sink.send(bytes::Bytes::from(payload))
        .await
        .expect("copy chunk");
    sink.finish().await.expect("copy finish");
    assert_eq!(
        simple_text_rows(&mut client, "SELECT d::text FROM bd2").await,
        vec![vec![Some("2024-01-15".to_string())]],
        "4-byte PG day count must decode to 2024-01-15"
    );

    handle.shutdown().await;
}

/// Startup ParameterStatus `is_superuser` reports the login user's
/// own SUPERUSER attribute (PostgreSQL), SHOW/current_setting agree,
/// and SET/RESET on the read-only GUC fail with SQLSTATE 55P02.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_is_superuser_status_show_and_rejected_writes() {
    let engine = Arc::new(Engine::in_memory());
    for sql in [
        "CREATE ROLE wsu LOGIN SUPERUSER PASSWORD 'Str0ng!Passw0rd'",
        "CREATE ROLE walice LOGIN NOSUPERUSER PASSWORD 'Str0ng!Passw0rd'",
    ] {
        engine
            .execute(sql)
            .unwrap_or_else(|e| panic!("seed {sql}: {e}"));
    }
    let (addr, handle) = start_server(Arc::clone(&engine), AuthMode::Trust, None).await;
    fn param_status(msgs: &[(u8, Vec<u8>)], name: &str) -> Option<String> {
        msgs.iter()
            .filter(|(kind, _)| *kind == b'S')
            .filter_map(|(_, payload)| {
                let mut parts = payload.split(|b| *b == 0);
                let k = parts.next()?;
                let v = parts.next()?;
                (String::from_utf8_lossy(k) == name)
                    .then(|| String::from_utf8_lossy(v).into_owned())
            })
            .next_back()
    }
    for (user, expect) in [("esuyo", "on"), ("wsu", "on"), ("walice", "off")] {
        let (_stream, msgs) = raw_connect(addr, user).await;
        assert_eq!(
            param_status(&msgs, "is_superuser").as_deref(),
            Some(expect),
            "{user} startup ParameterStatus is_superuser: {msgs:?}"
        );
    }
    // SHOW and current_setting agree with the login identity, and
    // writes to the read-only GUC are rejected with 55P02.
    let (mut stream, _msgs) = raw_connect(addr, "walice").await;
    let show = raw_simple(&mut stream, "SHOW is_superuser").await;
    let row: Vec<Vec<Option<String>>> = show
        .iter()
        .filter(|(kind, _)| *kind == b'D')
        .map(|(_, payload)| decode_text_row(payload))
        .collect();
    assert_eq!(row, vec![vec![Some("off".to_string())]], "SHOW: {show:?}");
    let cs = raw_simple(&mut stream, "SELECT current_setting('is_superuser')").await;
    let row: Vec<Vec<Option<String>>> = cs
        .iter()
        .filter(|(kind, _)| *kind == b'D')
        .map(|(_, payload)| decode_text_row(payload))
        .collect();
    assert_eq!(
        row,
        vec![vec![Some("off".to_string())]],
        "current_setting: {cs:?}"
    );
    for sql in ["SET is_superuser = on", "RESET is_superuser"] {
        let msgs = raw_simple(&mut stream, sql).await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("55P02"),
            "{sql}: {msgs:?}"
        );
    }
    // #165: PostgreSQL's SHOW ALL has no is_superuser row (the
    // value is reported by SHOW / current_setting / ParameterStatus
    // only), measured 0 rows on PG 16.16 and 18.7.
    let msgs = raw_simple(&mut stream, "SHOW ALL").await;
    let all_rows: Vec<Vec<Option<String>>> = msgs
        .iter()
        .filter(|(kind, _)| *kind == b'D')
        .map(|(_, payload)| decode_text_row(payload))
        .collect();
    assert!(
        all_rows.iter().any(|r| r
            .first()
            .is_some_and(|c| c.as_deref() == Some("search_path"))),
        "SHOW ALL sanity (search_path present): {all_rows:?}"
    );
    assert!(
        !all_rows.iter().any(|r| r
            .first()
            .is_some_and(|c| c.as_deref() == Some("is_superuser"))),
        "SHOW ALL must have no is_superuser row (#165): {all_rows:?}"
    );

    handle.shutdown().await;
}

/// #165: a startup packet carrying `is_superuser` — via
/// `options=-c is_superuser=...` (either value, either case) or as
/// a direct startup parameter — is refused with FATAL 55P02
/// `parameter "is_superuser" cannot be changed`, as on PostgreSQL
/// 16.16/18.7 (measured with a raw-socket oracle probe). A plain
/// startup still connects and reports the real flag.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_is_superuser_startup_options_refused() {
    let engine = Arc::new(Engine::in_memory());
    let (addr, handle) = start_server(engine, AuthMode::Trust, None).await;

    fn packet(user: &str, extra: &[(&str, &str)]) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&196_608i32.to_be_bytes());
        body.extend_from_slice(&cstr("user"));
        body.extend_from_slice(&cstr(user));
        body.extend_from_slice(&cstr("database"));
        body.extend_from_slice(&cstr("esuyo"));
        for (k, v) in extra {
            body.extend_from_slice(&cstr(k));
            body.extend_from_slice(&cstr(v));
        }
        body.push(0);
        let mut out = Vec::new();
        out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        out.extend_from_slice(&body);
        out
    }

    async fn startup_msgs(
        addr: std::net::SocketAddr,
        user: &str,
        extra: &[(&str, &str)],
    ) -> Vec<(u8, Vec<u8>)> {
        let mut stream = TcpStream::connect(addr).await.expect("raw connect");
        stream
            .write_all(&packet(user, extra))
            .await
            .expect("write startup");
        let mut msgs = Vec::new();
        loop {
            match read_backend_msg(&mut stream).await {
                Some((kind, payload)) => {
                    let done = kind == b'Z' || kind == b'E';
                    msgs.push((kind, payload));
                    if done {
                        return msgs;
                    }
                }
                None => return msgs,
            }
        }
    }

    // Plain startup still works and reports the login flag.
    let msgs = startup_msgs(addr, "esuyo", &[]).await;
    assert!(
        msgs.iter().any(|(k, _)| *k == b'Z'),
        "plain startup must reach ReadyForQuery: {msgs:?}"
    );
    // Every is_superuser-carrying shape is refused 55P02.
    for (label, extra) in [
        ("options on", &[("options", "-c is_superuser=on")][..]),
        ("options off", &[("options", "-c is_superuser=off")][..]),
        (
            "options uppercase",
            &[("options", "-c IS_SUPERUSER=on")][..],
        ),
        (
            "options second -c",
            &[("options", "-c search_path=public -c is_superuser=on")][..],
        ),
        ("direct param", &[("is_superuser", "on")][..]),
    ] {
        let msgs = startup_msgs(addr, "esuyo", extra).await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some("55P02"),
            "{label} must be refused 55P02: {msgs:?}"
        );
        assert!(
            !msgs.iter().any(|(k, _)| *k == b'Z'),
            "{label} must not reach ReadyForQuery: {msgs:?}"
        );
    }
    // Control: an unrelated startup option still connects.
    let msgs = startup_msgs(addr, "esuyo", &[("options", "-c search_path=public")]).await;
    assert!(
        msgs.iter().any(|(k, _)| *k == b'Z'),
        "search_path option control must connect: {msgs:?}"
    );

    // #512: malformed startup `options` strings PostgreSQL refuses
    // (42601), quoted names it does not unquote (42704), and
    // unknown parameter names (42704) — PG 18.7 oracle shapes,
    // previously all accepted. The hex timeout control connects.
    for (label, extra, code, needle) in [
        (
            "bare -c",
            &[("options", "-c")][..],
            "42601",
            "invalid command-line argument for server process: -c",
        ),
        (
            "bare word",
            &[("options", "foo")][..],
            "42601",
            "invalid command-line argument for server process: foo",
        ),
        (
            "bare -c name",
            &[("options", "-c search_path")][..],
            "42601",
            "-c search_path requires a value",
        ),
        (
            "spaced equals",
            &[("options", "-c search_path = public")][..],
            "42601",
            "-c search_path requires a value",
        ),
        (
            "empty name",
            &[("options", "-c =public")][..],
            "42704",
            "unrecognized configuration parameter \"\"",
        ),
        (
            "quoted is_superuser",
            &[("options", "-c 'is_superuser=on'")][..],
            "42704",
            "unrecognized configuration parameter \"'is_superuser\"",
        ),
        (
            "quoted direct is_superuser",
            &[("'is_superuser'", "on")][..],
            "42704",
            "unrecognized configuration parameter \"'is_superuser'\"",
        ),
        (
            "double-quoted options is_superuser",
            &[("options", "-c \"is_superuser=on\"")][..],
            "42704",
            "unrecognized configuration parameter \"\"is_superuser\"",
        ),
        (
            "unknown -c guc",
            &[("options", "-c nosuchguc518=1")][..],
            "42704",
            "unrecognized configuration parameter \"nosuchguc518\"",
        ),
        (
            "unknown direct param",
            &[("nosuchguc518", "1")][..],
            "42704",
            "unrecognized configuration parameter \"nosuchguc518\"",
        ),
    ] {
        let msgs = startup_msgs(addr, "esuyo", extra).await;
        assert_eq!(
            error_code(&msgs).as_deref(),
            Some(code),
            "{label} must be refused {code}: {msgs:?}"
        );
        assert!(
            msgs.iter()
                .any(|(_, p)| p.windows(needle.len()).any(|w| w == needle.as_bytes())),
            "{label}: expected {needle:?} in {msgs:?}"
        );
        assert!(
            !msgs.iter().any(|(k, _)| *k == b'Z'),
            "{label} must not reach ReadyForQuery: {msgs:?}"
        );
    }
    // PG base-0 timeout grammar (#512): hex connects, in `-c` form
    // and as a direct parameter alike.
    for (label, extra) in [
        (
            "options hex timeout",
            &[("options", "-c statement_timeout=0x10ms")][..],
        ),
        ("direct hex timeout", &[("statement_timeout", "0x10ms")][..]),
        ("custom dotted option", &[("options", "-c my518.x=1")][..]),
    ] {
        let msgs = startup_msgs(addr, "esuyo", extra).await;
        assert!(
            msgs.iter().any(|(k, _)| *k == b'Z'),
            "{label} must connect: {msgs:?}"
        );
    }

    handle.shutdown().await;
}

/// #262: `SET intervalstyle` must reach every wire row encoder:
/// small (sequential, <1024) and large (parallel, >=1024) results,
/// simple and extended protocol, text and binary formats, for all
/// four styles. Binary INTERVAL carries no style (time-us, days,
/// months) and must be identical under every style.
#[tokio::test(flavor = "multi_thread")]
async fn wire_intervalstyle_all_paths_and_styles() {
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE ivs (x LONG)")
        .expect("create ivs");
    let mut values = String::from("INSERT INTO ivs VALUES ");
    for i in 0..1200 {
        if i > 0 {
            values.push(',');
        }
        values.push_str(&format!("({i})"));
    }
    engine.execute(&values).expect("seed 1200 rows");
    // INTERVAL literal column (no INTERVAL column type in CREATE
    // TABLE): SELECT INTERVAL '1-2' ... FROM ivs is an Interval column.

    let (addr, handle) = start_server(Arc::new(engine), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    let cases: [(&str, &str); 4] = [
        ("postgres", "1 year 2 mons"),
        ("postgres_verbose", "@ 1 year 2 mons"),
        ("sql_standard", "1-2"),
        ("iso_8601", "P1Y2M"),
    ];
    // PG binary INTERVAL for '1-2': 0 us, 0 days, 14 months.
    let mut expected_binary = Vec::new();
    expected_binary.extend_from_slice(&0i64.to_be_bytes());
    expected_binary.extend_from_slice(&0i32.to_be_bytes());
    expected_binary.extend_from_slice(&14i32.to_be_bytes());

    async fn ext_rows(
        stream: &mut TcpStream,
        sql: &str,
        result_format: i16,
    ) -> Vec<Vec<Option<Vec<u8>>>> {
        let mut wire = parse_msg("", sql, &[]);
        wire.extend(bind_msg("", "", &[], &[], &[result_format]));
        wire.extend(execute_msg("", 0));
        wire.extend(sync_msg());
        stream.write_all(&wire).await.expect("write extended");
        let msgs = read_until_ready(stream).await;
        assert!(error_code(&msgs).is_none(), "query failed: {msgs:?}");
        msgs.iter()
            .filter(|(k, _)| *k == b'D')
            .map(|(_, p)| decode_raw_row(p))
            .collect()
    }

    let mut examined = 0usize;
    for (style, want) in cases {
        let msgs = raw_simple(&mut stream, &format!("SET intervalstyle TO '{style}'")).await;
        assert!(error_code(&msgs).is_none(), "SET {style}: {msgs:?}");

        // Simple protocol, text: small (3) and large (1200, parallel).
        for (label, sql, n) in [
            ("simple-small", "SELECT INTERVAL '1-2' AS iv, TIMESTAMP '2026-01-01 10:00:00' AS ts FROM ivs LIMIT 3", 3usize),
            ("simple-large", "SELECT INTERVAL '1-2' AS iv, TIMESTAMP '2026-01-01 10:00:00' AS ts FROM ivs", 1200usize),
        ] {
            let msgs = raw_simple(&mut stream, sql).await;
            assert!(error_code(&msgs).is_none(), "{label} {style}: {msgs:?}");
            let rows: Vec<Vec<Option<Vec<u8>>>> = msgs
                .iter()
                .filter(|(k, _)| *k == b'D')
                .map(|(_, p)| decode_raw_row(p))
                .collect();
            assert_eq!(rows.len(), n, "{label} {style} row count");
            for row in &rows {
                assert_eq!(
                    row[0].as_deref().map(String::from_utf8_lossy),
                    Some(std::borrow::Cow::Borrowed(want)),
                    "{label} style={style} iv; N={examined}"
                );
                assert_eq!(
                    row[1].as_deref(),
                    Some(b"2026-01-01 10:00:00".as_slice()),
                    "{label} {style} ts"
                );
                examined += 1;
            }
        }

        // Extended protocol, text formats 0: small and large.
        for (label, sql, n) in [
            (
                "ext-text-small",
                "SELECT INTERVAL '1-2' AS iv FROM ivs LIMIT 3",
                3usize,
            ),
            (
                "ext-text-large",
                "SELECT INTERVAL '1-2' AS iv FROM ivs",
                1200usize,
            ),
        ] {
            let rows = ext_rows(&mut stream, sql, 0).await;
            assert_eq!(rows.len(), n, "{label} {style} row count");
            for row in &rows {
                assert_eq!(
                    row[0].as_deref().map(String::from_utf8_lossy),
                    Some(std::borrow::Cow::Borrowed(want)),
                    "{label} style={style} iv; N={examined}"
                );
                examined += 1;
            }
        }

        // Extended protocol, binary format 1: style-independent bytes.
        for (label, sql, n) in [
            (
                "ext-binary-small",
                "SELECT INTERVAL '1-2' AS iv FROM ivs LIMIT 3",
                3usize,
            ),
            (
                "ext-binary-large",
                "SELECT INTERVAL '1-2' AS iv FROM ivs",
                1200usize,
            ),
        ] {
            let rows = ext_rows(&mut stream, sql, 1).await;
            assert_eq!(rows.len(), n, "{label} {style} row count");
            for row in &rows {
                assert_eq!(
                    row[0].as_deref(),
                    Some(expected_binary.as_slice()),
                    "{label} style={style} binary iv; N={examined}"
                );
                examined += 1;
            }
        }
    }
    assert!(examined > 0, "examined no rows");
    eprintln!("IV262_WIRE examined={examined} styles=4 sizes=small,large protos=simple,extended formats=text,binary");
    handle.shutdown().await;
}

/// #267: streaming `COPY ... TO STDOUT` (TEXT/CSV) must render
/// INTERVAL cells in the session `intervalstyle`, byte-identical to
/// the materialised twin (`ORDER BY` makes the shape
/// non-streamable), for all four styles. BINARY COPY is style-free
/// and must be byte-identical across styles. Also pins the
/// suspended-portal semantics PostgreSQL defines: the style is
/// re-read at each Execute, so rows fetched after an intervening
/// `SET` render in the new style while already-fetched rows keep
/// the old one (reviewer probe T6 against the PG 18.7 oracle).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_copy_intervalstyle_streaming_and_suspended_portal() {
    let dir = tempfile::tempdir().expect("tempdir");
    let engine = Arc::new(Engine::open(dir.path()).expect("open disk engine"));
    engine
        .execute("CREATE TABLE ivt (x LONG)")
        .expect("create ivt");
    let mut values = String::from("INSERT INTO ivt VALUES ");
    for i in 0..120 {
        if i > 0 {
            values.push(',');
        }
        values.push_str(&format!("({i})"));
    }
    engine.execute(&values).expect("seed 120 rows");

    let (addr, handle) = start_server(Arc::clone(&engine), AuthMode::Trust, None).await;
    let (mut stream, _msgs) = raw_connect(addr, "esuyo").await;

    let valsql = "INTERVAL '1-2' AS va, \
        INTERVAL '-1 year -2 mons -3 days -04:05:06.789012' AS vb, \
        INTERVAL '1 year -2 mons 3 days 04:05:06' AS vc, \
        INTERVAL '0' AS vd, \
        CASE WHEN x <= 3 THEN INTERVAL '1-2' END AS vn";

    async fn copy_bytes(stream: &mut TcpStream, sql: &str) -> Vec<u8> {
        let msgs = raw_simple(stream, sql).await;
        assert!(error_code(&msgs).is_none(), "copy failed: {msgs:?}");
        let mut data = Vec::new();
        for (kind, payload) in &msgs {
            if *kind == b'd' {
                data.extend_from_slice(payload);
            }
        }
        data
    }

    let cases: [(&str, &str); 4] = [
        ("postgres", "1 year 2 mons"),
        ("postgres_verbose", "@ 1 year 2 mons"),
        ("sql_standard", "1-2"),
        ("iso_8601", "P1Y2M"),
    ];
    let mut examined = 0usize;
    let mut binary_reference: Option<Vec<u8>> = None;
    for (style, want) in cases {
        let msgs = raw_simple(&mut stream, &format!("SET intervalstyle TO '{style}'")).await;
        assert!(error_code(&msgs).is_none(), "SET {style}: {msgs:?}");
        for fmt in ["TEXT", "CSV", "BINARY"] {
            let streaming = copy_bytes(
                &mut stream,
                &format!("COPY (SELECT {valsql} FROM ivt) TO STDOUT WITH (FORMAT {fmt})"),
            )
            .await;
            let materialised = copy_bytes(
                &mut stream,
                &format!(
                    "COPY (SELECT {valsql} FROM ivt ORDER BY x) TO STDOUT WITH (FORMAT {fmt})"
                ),
            )
            .await;
            assert_eq!(
                streaming,
                materialised,
                "style={style} fmt={fmt} streaming != materialised; \
                 head_s={:.120} head_m={:.120}",
                String::from_utf8_lossy(&streaming),
                String::from_utf8_lossy(&materialised),
            );
            examined += 120;
            if fmt == "BINARY" {
                // Style-free: identical bytes under every style.
                match &binary_reference {
                    None => binary_reference = Some(streaming),
                    Some(reference) => assert_eq!(
                        &streaming, reference,
                        "binary COPY must not depend on intervalstyle {style}"
                    ),
                }
            } else {
                // First field of the first row is the style's
                // rendering of INTERVAL '1-2' (PG oracle values).
                let first_line = String::from_utf8_lossy(&streaming)
                    .lines()
                    .next()
                    .unwrap_or_default()
                    .to_string();
                let delim = if fmt == "CSV" { ',' } else { '\t' };
                let first_field = first_line.split(delim).next().unwrap_or_default();
                assert_eq!(first_field, want, "style={style} fmt={fmt} first field");
            }
        }
    }

    // Suspended portal (materialised shape, probe T6): fetch 2 of
    // 5 under `postgres`, SET sql_standard, fetch the rest. PG
    // renders the rest as `1-2`; already-fetched rows keep
    // `1 year 2 mons`.
    let msgs = raw_simple(&mut stream, "RESET intervalstyle").await;
    assert!(error_code(&msgs).is_none(), "RESET: {msgs:?}");
    let msgs = raw_simple(&mut stream, "BEGIN").await;
    assert!(error_code(&msgs).is_none(), "BEGIN: {msgs:?}");
    let mut wire = parse_msg(
        "st267",
        "SELECT INTERVAL '1-2' AS iv FROM ivt ORDER BY x LIMIT 5",
        &[],
    );
    wire.extend(bind_msg("pt267", "st267", &[], &[], &[0]));
    wire.extend(execute_msg("pt267", 2));
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write portal fetch 1");
    let msgs = read_until_ready(&mut stream).await;
    assert!(error_code(&msgs).is_none(), "first fetch: {msgs:?}");
    assert_eq!(
        count_kind(&msgs, b's'),
        1,
        "expected PortalSuspended: {msgs:?}"
    );
    let first: Vec<Vec<Option<String>>> = msgs
        .iter()
        .filter(|(k, _)| *k == b'D')
        .map(|(_, p)| decode_text_row(p))
        .collect();
    assert_eq!(
        first,
        vec![
            vec![Some("1 year 2 mons".to_string())],
            vec![Some("1 year 2 mons".to_string())],
        ],
        "first fetch keeps postgres style"
    );
    examined += first.len();

    let msgs = raw_simple(&mut stream, "SET intervalstyle TO 'sql_standard'").await;
    assert!(error_code(&msgs).is_none(), "SET sql_standard: {msgs:?}");

    let mut wire = execute_msg("pt267", 0);
    wire.extend(sync_msg());
    stream.write_all(&wire).await.expect("write portal fetch 2");
    let msgs = read_until_ready(&mut stream).await;
    assert!(error_code(&msgs).is_none(), "second fetch: {msgs:?}");
    let rest: Vec<Vec<Option<String>>> = msgs
        .iter()
        .filter(|(k, _)| *k == b'D')
        .map(|(_, p)| decode_text_row(p))
        .collect();
    assert_eq!(
        rest,
        vec![
            vec![Some("1-2".to_string())],
            vec![Some("1-2".to_string())],
            vec![Some("1-2".to_string())],
        ],
        "suspended portal rest must re-read intervalstyle at Execute (#267)"
    );
    examined += rest.len();
    let _ = raw_simple(&mut stream, "COMMIT").await;

    assert!(examined > 0, "examined no rows");
    eprintln!("IV267_WIRE examined={examined} styles=4 copy_formats=TEXT,CSV,BINARY suspended_portal=pg-oracle");
    handle.shutdown().await;
}
