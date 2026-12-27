use super::*;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

pub(super) fn base_config(addr: SocketAddr, auth: AuthMode, password: Option<&str>) -> PgConfig {
    PgConfig {
        listen: addr,
        user: "esuyo".to_string(),
        password: password.map(|p| p.to_string()),
        auth,
        max_connections: 100,
        idle_timeout_secs: 0,
        statement_timeout_ms: 0,
        max_message_bytes: 16 * 1024 * 1024,
        log_queries: false,
        replication: None,
        copy_chunk_rows: 100_000,
        result_memory_limit_bytes: 0,
        ..Default::default()
    }
}

pub(super) async fn start_server(
    engine: Arc<Engine>,
    auth: AuthMode,
    password: Option<&str>,
) -> (SocketAddr, ServerHandle) {
    let listen: SocketAddr = "127.0.0.1:0".parse().expect("loopback addr");
    let handle = start(engine, base_config(listen, auth, password))
        .await
        .expect("server starts");
    let addr = handle.local_addr();
    (addr, handle)
}

/// Engine with a `trades` table (mixed types) and a `quotes` table,
/// seeded directly through the SQL engine (not the wire).
pub(super) fn seeded_engine() -> Arc<Engine> {
    let engine = Engine::in_memory();
    for sql in [
        "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG, flag BOOLEAN)",
        "INSERT INTO trades VALUES \
         ('2026-12-11 10:00:00', 'AAPL', 191.5, 100, true), \
         ('2026-12-11 10:00:30', 'AAPL', 192.0, 50, true), \
         ('2026-12-11 10:01:00', 'MSFT', 402.25, 25, false), \
         ('2026-12-11 11:00:00', 'AAPL', 193.0, 10, true)",
        "CREATE TABLE quotes (ts TIMESTAMP, sym SYMBOL, px DOUBLE)",
        "INSERT INTO quotes VALUES \
         ('2026-12-11 09:59:00', 'AAPL', 190.0), \
         ('2026-12-11 10:00:45', 'AAPL', 191.9), \
         ('2026-12-11 10:00:45', 'MSFT', 401.0)",
    ] {
        engine
            .execute(sql)
            .unwrap_or_else(|e| panic!("seed {sql}: {e}"));
    }
    Arc::new(engine)
}

pub(super) async fn connect(
    addr: SocketAddr,
    user: &str,
    password: Option<&str>,
) -> Result<Client, tokio_postgres::Error> {
    let mut config = tokio_postgres::Config::new();
    config.host("127.0.0.1");
    config.port(addr.port());
    config.user(user);
    config.dbname("esuyo");
    if let Some(pw) = password {
        config.password(pw);
    }
    // Config::connect returns (Client, Connection); the connection must
    // be driven on a task for the client to make progress.
    match config.connect(NoTls).await {
        Ok((client, connection)) => {
            tokio::spawn(async move {
                let _ = connection.await;
            });
            Ok(client)
        }
        Err(e) => Err(e),
    }
}

pub(super) async fn connect_ok(addr: SocketAddr, user: &str, password: Option<&str>) -> Client {
    connect(addr, user, password)
        .await
        .unwrap_or_else(|e| panic!("connect user={user} should succeed: {e}"))
}

pub(super) fn db_code(err: &tokio_postgres::Error) -> Option<String> {
    err.as_db_error().map(|e| e.code().code().to_string())
}

/// Run a simple query and return rows as text (None = NULL).
pub(super) async fn simple_text_rows(client: &mut Client, sql: &str) -> Vec<Vec<Option<String>>> {
    let messages = client
        .simple_query(sql)
        .await
        .unwrap_or_else(|e| panic!("simple_query {sql:?}: {e}"));
    let mut rows = Vec::new();
    for message in messages {
        if let tokio_postgres::SimpleQueryMessage::Row(row) = message {
            let mut values = Vec::new();
            for i in 0..row.len() {
                values.push(row.get(i).map(|s| s.to_string()));
            }
            rows.push(values);
        }
    }
    rows
}

pub(super) fn engine_value_rows(engine: &Engine, sql: &str) -> Vec<Vec<Value>> {
    match engine.execute(sql).expect("engine query") {
        QueryResult::Rows(rs) => rs.rows(),
        other => panic!("expected rows, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------
// Raw protocol helpers
// ---------------------------------------------------------------------------

pub(super) fn frame(kind: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + 5);
    out.push(kind);
    out.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

pub(super) fn cstr(s: &str) -> Vec<u8> {
    let mut v = s.as_bytes().to_vec();
    v.push(0);
    v
}

pub(super) fn startup_packet(user: &str, database: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&196_608i32.to_be_bytes()); // protocol 3.0
    body.extend_from_slice(&cstr("user"));
    body.extend_from_slice(&cstr(user));
    body.extend_from_slice(&cstr("database"));
    body.extend_from_slice(&cstr(database));
    body.push(0);
    let mut out = Vec::new();
    out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(&body);
    out
}

pub(super) async fn read_backend_msg(stream: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
    let mut header = [0u8; 5];
    match tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut header)).await {
        Ok(Ok(_)) => {}
        _ => return None,
    }
    let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]);
    if !(4..=64 * 1024 * 1024).contains(&len) {
        return None;
    }
    let mut payload = vec![0u8; (len - 4) as usize];
    match tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut payload)).await {
        Ok(Ok(_)) => Some((header[0], payload)),
        _ => None,
    }
}

/// Read backend messages until ReadyForQuery ('Z'); returns them all.
pub(super) async fn read_until_ready(stream: &mut TcpStream) -> Vec<(u8, Vec<u8>)> {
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

pub(super) async fn raw_connect(addr: SocketAddr, user: &str) -> (TcpStream, Vec<(u8, Vec<u8>)>) {
    let mut stream = TcpStream::connect(addr).await.expect("raw connect");
    stream
        .write_all(&startup_packet(user, "esuyo"))
        .await
        .expect("write startup");
    let msgs = read_until_ready(&mut stream).await;
    (stream, msgs)
}

pub(super) async fn raw_simple(stream: &mut TcpStream, sql: &str) -> Vec<(u8, Vec<u8>)> {
    stream
        .write_all(&frame(b'Q', &cstr(sql)))
        .await
        .expect("write query");
    read_until_ready(stream).await
}

pub(super) fn parse_fields(payload: &[u8]) -> HashMap<u8, String> {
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

pub(super) fn error_code(msgs: &[(u8, Vec<u8>)]) -> Option<String> {
    msgs.iter()
        .find(|(kind, _)| *kind == b'E')
        .map(|(_, payload)| {
            parse_fields(payload)
                .get(&b'C')
                .cloned()
                .unwrap_or_default()
        })
}

pub(super) fn ready_status(msgs: &[(u8, Vec<u8>)]) -> Option<u8> {
    msgs.iter()
        .rev()
        .find(|(kind, _)| *kind == b'Z')
        .and_then(|(_, payload)| payload.first().copied())
}

pub(super) fn count_kind(msgs: &[(u8, Vec<u8>)], kind: u8) -> usize {
    msgs.iter().filter(|(k, _)| *k == kind).count()
}

/// Decode a text-format DataRow payload into optional strings.
pub(super) fn decode_text_row(payload: &[u8]) -> Vec<Option<String>> {
    let mut out = Vec::new();
    if payload.len() < 2 {
        return out;
    }
    let n = i16::from_be_bytes([payload[0], payload[1]]) as usize;
    let mut i = 2usize;
    for _ in 0..n {
        if i + 4 > payload.len() {
            break;
        }
        let len = i32::from_be_bytes([payload[i], payload[i + 1], payload[i + 2], payload[i + 3]]);
        i += 4;
        if len < 0 {
            out.push(None);
        } else {
            let end = (i + len as usize).min(payload.len());
            out.push(Some(String::from_utf8_lossy(&payload[i..end]).into_owned()));
            i = end;
        }
    }
    out
}

/// Decode a DataRow payload into raw column bytes.
pub(super) fn decode_raw_row(payload: &[u8]) -> Vec<Option<Vec<u8>>> {
    let mut out = Vec::new();
    if payload.len() < 2 {
        return out;
    }
    let n = i16::from_be_bytes([payload[0], payload[1]]) as usize;
    let mut i = 2usize;
    for _ in 0..n {
        if i + 4 > payload.len() {
            break;
        }
        let len = i32::from_be_bytes([payload[i], payload[i + 1], payload[i + 2], payload[i + 3]]);
        i += 4;
        if len < 0 {
            out.push(None);
        } else {
            let end = (i + len as usize).min(payload.len());
            out.push(Some(payload[i..end].to_vec()));
            i = end;
        }
    }
    out
}

pub(super) fn parse_msg(stmt: &str, sql: &str, param_oids: &[u32]) -> Vec<u8> {
    let mut payload = cstr(stmt);
    payload.extend_from_slice(&cstr(sql));
    payload.extend_from_slice(&(param_oids.len() as i16).to_be_bytes());
    for oid in param_oids {
        payload.extend_from_slice(&oid.to_be_bytes());
    }
    frame(b'P', &payload)
}

pub(super) fn bind_msg(
    portal: &str,
    stmt: &str,
    param_formats: &[i16],
    params: &[Option<Vec<u8>>],
    result_formats: &[i16],
) -> Vec<u8> {
    let mut payload = cstr(portal);
    payload.extend_from_slice(&cstr(stmt));
    payload.extend_from_slice(&(param_formats.len() as i16).to_be_bytes());
    for f in param_formats {
        payload.extend_from_slice(&f.to_be_bytes());
    }
    payload.extend_from_slice(&(params.len() as i16).to_be_bytes());
    for p in params {
        match p {
            None => payload.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(bytes) => {
                payload.extend_from_slice(&(bytes.len() as i32).to_be_bytes());
                payload.extend_from_slice(bytes);
            }
        }
    }
    payload.extend_from_slice(&(result_formats.len() as i16).to_be_bytes());
    for f in result_formats {
        payload.extend_from_slice(&f.to_be_bytes());
    }
    frame(b'B', &payload)
}

pub(super) fn describe_msg(target: u8, name: &str) -> Vec<u8> {
    let mut payload = vec![target];
    payload.extend_from_slice(&cstr(name));
    frame(b'D', &payload)
}

pub(super) fn execute_msg(portal: &str, max_rows: i32) -> Vec<u8> {
    let mut payload = cstr(portal);
    payload.extend_from_slice(&max_rows.to_be_bytes());
    frame(b'E', &payload)
}

pub(super) fn sync_msg() -> Vec<u8> {
    frame(b'S', &[])
}

pub(super) fn flush_msg() -> Vec<u8> {
    frame(b'H', &[])
}

/// Days since 1970-01-01 for a civil date (Howard Hinnant's algorithm).
pub(super) fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Microseconds since 2000-01-01 for a UTC date-time (PG binary timestamp).
pub(super) fn pg_us(y: i64, mo: i64, d: i64, h: i64, mi: i64, s: i64) -> i64 {
    let epoch_s = days_from_civil(y, mo, d) * 86_400 + h * 3_600 + mi * 60 + s;
    (epoch_s - 946_684_800) * 1_000_000
}
