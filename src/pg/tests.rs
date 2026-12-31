use super::*;

/// Writer-lane (#45) classification: write statements (the append
/// and WAL ack path) are recognised after leading comments and in
/// any case; reads and others are not.  Scheduling-only, so a
/// miss is safe, but a SELECT misrouted to the lane would lose
/// the shared pool's parallelism headroom, hence the negatives.
#[test]
fn is_write_statement_classification() {
    for sql in [
        "INSERT INTO t VALUES (1)",
        "insert into t values (1)",
        "-- a comment\nINSERT INTO t VALUES (1)",
        "/* block */ UPDATE t SET a = 1",
        "DELETE FROM t WHERE a = 1",
        "MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = 1",
        "COPY t FROM STDIN",
        "TRUNCATE TABLE t",
        "  INSERT INTO t VALUES (1)",
    ] {
        assert!(is_write_statement(sql), "write: {sql:?}");
    }
    for sql in [
        "SELECT * FROM t",
        "WITH x AS (SELECT 1) SELECT * FROM x",
        "CREATE TABLE t (a INT)",
        "SET statement_timeout = 0",
        "BEGIN",
        "",
    ] {
        assert!(!is_write_statement(sql), "not write: {sql:?}");
    }
}

/// The dedicated lane runtime exists, runs blocking work to
/// completion, and its threads carry the writer name (the
/// profile-visible identity).  Built fresh here so the test does
/// not depend on the process-global lane or env knobs.
#[test]
fn writer_lane_runtime_runs_blocking_work_on_named_threads() {
    let rt = build_writer_lane().expect("writer lane runtime builds");
    let name_handle = rt.handle().spawn_blocking(|| {
        std::thread::current()
            .name()
            .unwrap_or_default()
            .to_string()
    });
    let name = rt.block_on(name_handle).expect("blocking task completes");
    assert!(
        name.starts_with("esuyo-writer"),
        "lane thread name: {name:?}"
    );
    let total_handle = rt.handle().spawn_blocking(|| (0..1000usize).sum::<usize>());
    let total = rt.block_on(total_handle).expect("blocking task completes");
    assert_eq!(total, 499_500);
}

#[test]
fn select_preflight_declines_on_gate_failure() {
    // The streaming arm shares the materialised read preflight. A
    // passing gate streams; a refusal (stale/deposed leader,
    // failed-stop, poisoned apply state) makes it fall back so the
    // ordinary path emits the canonical error.
    assert!(select_preflight(|| Ok(())));
    assert!(!select_preflight(|| Err(crate::Error::NotLeader(
        "leader read confirmation timed out".into()
    ))));
    assert!(!select_preflight(|| Err(crate::Error::ReadOnlyReplica(
        "apply state poisoned".into()
    ))));
}

#[test]
fn sql_preview_for_log_redacts_password_literals() {
    // Role DDL must never put a plaintext password in the log.
    let p = sql_preview_for_log("CREATE ROLE alice LOGIN PASSWORD 's3cret'");
    assert!(!p.contains("s3cret"), "{p}");
    assert!(p.contains("<redacted>"), "{p}");
    let p = sql_preview_for_log("alter role bob password null");
    assert!(!p.contains("null"), "{p}");
    // No standalone PASSWORD keyword: preview is unchanged.
    assert_eq!(
        sql_preview_for_log("SELECT passwords FROM t"),
        "SELECT passwords FROM t"
    );
    assert_eq!(sql_preview_for_log("SELECT a FROM t"), "SELECT a FROM t");
}

#[test]
fn stable_scram_salt_is_per_user_stable_and_domain_separated() {
    // M2-1: known and unknown users must both be stable per user
    // under one per-server secret (salt equality across
    // connections reveals nothing), while different users,
    // domains, or secrets give different salts.
    let secret = [7u8; 32];
    let a1 = stable_scram_salt(&secret, b"esuyo-scram-known-salt:v1:", "esuyo");
    let a2 = stable_scram_salt(&secret, b"esuyo-scram-known-salt:v1:", "esuyo");
    assert_eq!(a1, a2, "known-user salt must be stable across connections");
    assert_eq!(a1.len(), 16);
    let u1 = stable_scram_salt(&secret, b"esuyo-scram-mock-salt:v1:", "ghost");
    let u2 = stable_scram_salt(&secret, b"esuyo-scram-mock-salt:v1:", "ghost");
    assert_eq!(u1, u2, "unknown-user mock salt must be stable per user");
    let other_user = stable_scram_salt(&secret, b"esuyo-scram-known-salt:v1:", "ghost");
    assert_ne!(a1, other_user, "salt must depend on the user");
    let other_domain = stable_scram_salt(&secret, b"esuyo-scram-mock-salt:v1:", "esuyo");
    assert_ne!(a1, other_domain, "known/mock domains must differ");
    let other_secret = stable_scram_salt(&[9u8; 32], b"esuyo-scram-known-salt:v1:", "esuyo");
    assert_ne!(a1, other_secret, "salt must depend on the server secret");
}

#[test]
fn pg_user_settable_names_are_all_accepted_and_sorted() {
    // regression: every PG 18.7
    // user/superuser-settable GUC must be accepted by SET
    // validation (the round-1 hand list refused 38 of them).
    // The table must stay sorted for the binary search, and
    // the special-GUC/long-form names main accepted must pass.
    assert!(
        PG_USER_SETTABLE_NAMES.windows(2).all(|w| w[0] < w[1]),
        "PG_USER_SETTABLE_NAMES must be strictly sorted"
    );
    for name in PG_USER_SETTABLE_NAMES {
        assert!(
            accepted_set_name(name),
            "PG user-settable GUC {name} must be accepted"
        );
    }
    for name in [
        "authorization",
        "names",
        "role",
        "session_authorization",
        "esuyo_query_memory_limit",
        "esuyo_result_memory_limit",
        "esuyo_timestamp_precision",
        "myapp.x",
        "esuyo.consistency",
    ] {
        assert!(accepted_set_name(name), "{name} must be accepted");
    }
    for name in [
        "nosuchparam_xyz",
        "work_men",
        "esuyo_xyz",
        "esuyo_repl_insecure_loopback",
        "date_style",
    ] {
        assert!(!accepted_set_name(name), "{name} must be rejected");
    }
}

#[test]
fn pg_config_result_memory_limit_defaults_off() {
    // Review: the post-materialisation guard must be opt-in so it
    // cannot turn queries that work today into 53200 errors.
    assert_eq!(PgConfig::default().result_memory_limit_bytes, 0);
}

#[test]
fn random_bytes_are_os_random_not_xorshift() {
    // Regression (Finding 2): the pre-fix generator advanced a
    // xorshift64 state per 8-byte block within one call. OS bytes
    // must not satisfy that recurrence.
    let a = random_bytes(32).expect("os rng");
    let b = random_bytes(32).expect("os rng");
    assert_eq!(a.len(), 32);
    assert_ne!(a, b);
    for w in a.chunks(8).collect::<Vec<_>>().windows(2) {
        let mut s = u64::from_le_bytes(w[0].try_into().unwrap());
        s ^= s << 13;
        s ^= s >> 7;
        s ^= s << 17;
        assert_ne!(s.to_le_bytes().as_slice(), w[1]);
    }
}

#[test]
fn pg_config_debug_redacts_password() {
    // Regression (Finding 14): derived Debug printed the password.
    let cfg = PgConfig {
        password: Some("s3cret-value".into()),
        ..PgConfig::default()
    };
    let dbg = format!("{cfg:?}");
    assert!(!dbg.contains("s3cret-value"), "{dbg}");
    assert!(dbg.contains("<redacted>"));
}

#[test]
fn placeholder_scan_count_caps_at_limit() {
    assert_eq!(placeholder_scan_count("SELECT $3"), 3);
    assert_eq!(placeholder_scan_count("SELECT $999999999"), 65536);
    assert_eq!(placeholder_scan_count("SELECT ? + ?"), 2);
}

#[test]
fn frame_scanner_limits_statements_but_not_bulk_data() {
    let mut stream = Vec::new();
    stream.extend_from_slice(&8i32.to_be_bytes());
    stream.extend_from_slice(&80_877_103i32.to_be_bytes()); // SSLRequest
    stream.extend_from_slice(&9i32.to_be_bytes());
    stream.extend_from_slice(&196_608i32.to_be_bytes()); // Startup
    stream.push(0);
    stream.extend_from_slice(b"Q\x00\x00\x00\x06x\x00");

    // One byte at a time: headers split across reads.
    let mut scanner = FrameScanner::new(1024);
    for byte in &stream {
        scanner.scan(std::slice::from_ref(byte));
    }
    assert!(!scanner.overflow);
    assert_eq!((scanner.body_left, scanner.header_len), (0, 0));

    // After authentication, CopyData and Bind larger than
    // max_message_bytes stay legal.
    for tag in *b"dB" {
        let mut s = FrameScanner::new(1024);
        s.startup = false;
        s.authenticated();
        s.scan(&[tag, 0, 0x10, 0, 0]);
        assert!(!s.overflow, "{}", tag as char);
    }
    // Before authentication the same bulk frames are refused: pgwire
    // would otherwise buffer 1 MiB (up to 64 MiB with defaults) for a
    // client that has not proved who it is.
    for tag in *b"dB" {
        let mut s = FrameScanner::new(1024);
        s.startup = false;
        s.scan(&[tag, 0, 0x10, 0, 0]);
        assert!(s.overflow, "pre-auth {} must be capped", tag as char);
    }
    // Statement text and other messages do not (post-auth).
    for header in [
        [b'Q', 0, 0, 0x07, 0xd0],
        [b'P', 0, 0, 0x07, 0xd0],
        [b'S', 0, 0, 0x40, 0],
    ] {
        let mut s = FrameScanner::new(1024);
        s.startup = false;
        s.authenticated();
        s.scan(&header);
        assert!(s.overflow, "{header:?}");
    }
}

#[test]
fn frame_memory_budget_bounds_declared_inflight_frames() {
    // M-5 + B1: declared-but-stalled frames charge the shared
    // budget at header time; large frames may not use the last
    // 1/16 (the small-frame reserve), small frames may; charges
    // drain as bytes arrive and release on drop.
    let budget = Arc::new(FrameMemoryBudget::new(1024 * 1024));
    let header = |tag: u8, len: i32| -> Vec<u8> {
        let mut v = vec![tag];
        v.extend_from_slice(&len.to_be_bytes());
        v
    };
    let mk = || {
        let mut s =
            FrameScanner::with_budget_and_timeout(1024, Some(Arc::clone(&budget)), Duration::ZERO);
        s.startup = false;
        s.authenticated();
        s
    };
    let mut s1 = mk();
    // Declare a large Bind body (len includes the 4 length
    // bytes): 960 KiB is the large-frame limit (1 MiB - 64 KiB
    // reserve) and stalls there.
    s1.scan(&header(b'B', 4 + 960 * 1024));
    assert!(!s1.overflow);
    assert_eq!(budget.current.load(Ordering::SeqCst), 960 * 1024);
    // A small frame may still charge against the reserve, so a
    // legitimate `SELECT 1` gets through (B1).
    let mut s2 = mk();
    s2.scan(&header(b'B', 100));
    assert!(!s2.overflow, "small frame must fit in the reserve");
    assert_eq!(budget.current.load(Ordering::SeqCst), 960 * 1024 + 96);
    // Another large declaration overflows: the large limit is
    // already passed by the small charge above.
    let mut s3 = mk();
    s3.scan(&header(b'B', 4 + 200 * 1024));
    assert!(s3.overflow, "large over-limit declaration must overflow");
    // Delivering the body releases the charge byte-by-byte.
    s1.scan(&vec![0u8; 960 * 1024]);
    assert_eq!(budget.current.load(Ordering::SeqCst), 96);
    drop(s1);
    drop(s2);
    drop(s3);
    assert_eq!(budget.current.load(Ordering::SeqCst), 0);
}

#[test]
fn frame_scanner_per_connection_cap_and_deadline() {
    // B1: one connection cannot charge more than the
    // per-connection cap with a single declaration, and a
    // declared frame that stalls past the read deadline
    // expires (overflow -> connection closed, charge freed).
    let budget = Arc::new(FrameMemoryBudget::new(1024 * 1024));
    let header = |tag: u8, len: i32| -> Vec<u8> {
        let mut v = vec![tag];
        v.extend_from_slice(&len.to_be_bytes());
        v
    };
    let mk = |timeout: Duration| {
        let mut s = FrameScanner::with_budget_and_timeout(1024, Some(Arc::clone(&budget)), timeout);
        s.startup = false;
        s.authenticated();
        s
    };
    // Cap isolation: a 16 MiB budget has a 4 MiB per-connection
    // cap and room for an 8 MiB charge globally, so only the cap
    // can refuse this declaration (and it must not charge).
    let budget16 = Arc::new(FrameMemoryBudget::new(16 * 1024 * 1024));
    let mut capped =
        FrameScanner::with_budget_and_timeout(1024, Some(budget16.clone()), Duration::ZERO);
    capped.startup = false;
    capped.authenticated();
    capped.scan(&header(b'B', 4 + 8 * 1024 * 1024));
    assert!(capped.overflow, "over-cap declaration must overflow");
    assert_eq!(budget16.current.load(Ordering::SeqCst), 0);
    drop(capped);
    assert_eq!(budget16.current.load(Ordering::SeqCst), 0);
    // Deadline: declare, stall past the deadline, expire.
    let mut slow = mk(Duration::from_millis(30));
    slow.scan(&header(b'B', 4 + 1024));
    assert!(!slow.overflow);
    assert!(!slow.check_frame_deadline(), "not yet expired");
    std::thread::sleep(Duration::from_millis(60));
    assert!(slow.check_frame_deadline(), "stalled frame must expire");
    assert!(slow.overflow);
    drop(slow);
    assert_eq!(budget.current.load(Ordering::SeqCst), 0);
    // Completing the body in time clears the deadline; a zero
    // timeout never expires.
    let mut fast = mk(Duration::from_secs(60));
    fast.scan(&header(b'B', 4 + 8));
    fast.scan(&[0u8; 8]);
    assert!(!fast.check_frame_deadline());
    let mut never = mk(Duration::ZERO);
    never.scan(&header(b'B', 4 + 8));
    std::thread::sleep(Duration::from_millis(40));
    assert!(!never.check_frame_deadline(), "0 disables the deadline");
}

#[tokio::test]
async fn oversized_query_frame_is_rejected_from_its_header() {
    // Regression: pgwire accepts ~1 GiB Query frames and the old
    // handler-level 16 MiB check ran only after the whole frame had
    // been buffered. A header-only oversized frame must close the
    // connection promptly instead of waiting for a huge body.
    let engine = Arc::new(Engine::in_memory());
    engine
        .execute("CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, px DOUBLE, qty LONG)")
        .expect("create table");
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        max_message_bytes: 1024,
        ..PgConfig::default()
    };
    let server = start(engine, cfg).await.expect("start pg server");
    let addr = server.local_addr();
    let mut stream = TcpStream::connect(addr).await.expect("connect");

    let mut startup = Vec::new();
    let mut body = Vec::new();
    body.extend_from_slice(&196608i32.to_be_bytes());
    body.extend_from_slice(b"user\0esuyo\0database\0esuyo\0\0");
    startup.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    startup.extend_from_slice(&body);
    stream.write_all(&startup).await.expect("write startup");

    let mut received = Vec::new();
    let mut buf = [0u8; 1024];
    let ready = tokio::time::timeout(Duration::from_secs(2), async {
        while !received.windows(6).any(|w| w == b"Z\0\0\0\x05I") {
            let n = stream.read(&mut buf).await.expect("read startup response");
            assert!(n > 0, "server closed during startup: {received:?}");
            received.extend_from_slice(&buf[..n]);
        }
    })
    .await;
    assert!(
        ready.is_ok(),
        "startup did not reach ReadyForQuery: {received:?}"
    );

    // Header only: announce a 2,000-byte Query against a 1,024-byte
    // limit and send no body. The server must reject it from the
    // header: a 54000 ErrorResponse, then connection close.
    stream
        .write_all(&[b'Q', 0, 0, 0x07, 0xd0])
        .await
        .expect("write oversized header");
    let mut rejection = Vec::new();
    let closed = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match stream.read(&mut buf).await {
                Ok(0) | Err(_) => return,
                Ok(n) => rejection.extend_from_slice(&buf[..n]),
            }
        }
    })
    .await;
    assert!(
        closed.is_ok(),
        "oversized query frame was not rejected from its header"
    );
    assert!(
        rejection.windows(6).any(|w| w == b"C54000"),
        "expected 54000 error before close, got {rejection:?}"
    );
    server.shutdown().await;
}

/// Read backend frames until ReadyForQuery (`Z`), returning
/// `(type, body)` pairs. Used by the SHOW port regression below.
async fn read_frames_until_ready(stream: &mut TcpStream, stage: &str) -> Vec<(u8, Vec<u8>)> {
    let mut frames: Vec<(u8, Vec<u8>)> = Vec::new();
    let mut header = [0u8; 5];
    loop {
        tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut header))
            .await
            .expect("timed out reading backend frame header")
            .unwrap_or_else(|e| {
                panic!(
                    "{stage}: read backend frame header: {e:?}; frames so far: {:?}",
                    frames
                        .iter()
                        .map(|(ty, body)| (*ty as char, String::from_utf8_lossy(body).into_owned()))
                        .collect::<Vec<_>>()
                )
            });
        let ty = header[0];
        let len = i32::from_be_bytes([header[1], header[2], header[3], header[4]]);
        assert!(len >= 4, "backend frame {ty} has bogus length {len}");
        let mut body = vec![0u8; (len - 4) as usize];
        stream
            .read_exact(&mut body)
            .await
            .expect("read backend frame body");
        frames.push((ty, body));
        if ty == b'Z' {
            return frames;
        }
    }
}

/// Parse a DataRow body into its (text) fields.
fn data_row_fields(body: &[u8]) -> Vec<String> {
    let n = i16::from_be_bytes([body[0], body[1]]) as usize;
    let mut fields = Vec::new();
    let mut pos = 2;
    for _ in 0..n {
        let flen = i32::from_be_bytes([body[pos], body[pos + 1], body[pos + 2], body[pos + 3]]);
        pos += 4;
        if flen < 0 {
            fields.push(String::new());
        } else {
            let flen = flen as usize;
            fields.push(String::from_utf8_lossy(&body[pos..pos + flen]).into_owned());
            pos += flen;
        }
    }
    fields
}

/// Send one simple Query and collect its frames through ReadyForQuery.
async fn simple_query_frames(stream: &mut TcpStream, sql: &str) -> Vec<(u8, Vec<u8>)> {
    let mut q = vec![b'Q'];
    let mut bytes = sql.as_bytes().to_vec();
    bytes.push(0);
    q.extend_from_slice(&((bytes.len() + 4) as i32).to_be_bytes());
    q.extend_from_slice(&bytes);
    stream.write_all(&q).await.expect("write simple query");
    read_frames_until_ready(stream, sql).await
}

/// The `(code, message)` of the first ErrorResponse in `frames`.
fn error_code_message(frames: &[(u8, Vec<u8>)]) -> Option<(String, String)> {
    frames.iter().find(|(ty, _)| *ty == b'E').map(|(_, body)| {
        let (mut code, mut message) = (String::new(), String::new());
        let mut i = 0;
        while i < body.len() && body[i] != 0 {
            let field = body[i];
            let end = body[i + 1..]
                .iter()
                .position(|b| *b == 0)
                .map(|p| i + 1 + p)
                .unwrap_or(body.len());
            let text = String::from_utf8_lossy(&body[i + 1..end]).into_owned();
            match field {
                b'C' => code = text,
                b'M' => message = text,
                _ => {}
            }
            i = end + 1;
        }
        (code, message)
    })
}

fn rows_of(frames: &[(u8, Vec<u8>)]) -> Vec<Vec<String>> {
    frames
        .iter()
        .filter(|(ty, _)| *ty == b'D')
        .map(|(_, body)| data_row_fields(body))
        .collect()
}

/// #529: a server started with port 0 must report the *bound* port
/// everywhere the configured port used to be echoed — the startup
/// ParameterStatus, `SHOW port` and the `port` row of `SHOW ALL` —
/// never 0.
#[tokio::test]
async fn show_port_reports_bound_port_when_started_on_port_0() {
    let engine = Arc::new(Engine::in_memory());
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..PgConfig::default()
    };
    let server = start(engine, cfg).await.expect("start pg server");
    let bound = server.local_addr().port();
    assert_ne!(bound, 0, "kernel must assign a port for bound port 0");

    let mut stream = TcpStream::connect(server.local_addr())
        .await
        .expect("connect");
    let mut startup = Vec::new();
    let mut body = Vec::new();
    body.extend_from_slice(&196608i32.to_be_bytes());
    body.extend_from_slice(b"user\0esuyo\0database\0esuyo\0\0");
    startup.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    startup.extend_from_slice(&body);
    stream.write_all(&startup).await.expect("write startup");

    let frames = read_frames_until_ready(&mut stream, "startup").await;
    let param_port = frames
        .iter()
        .filter(|(ty, _)| *ty == b'S')
        .find_map(|(_, body)| {
            let mut parts = body.split(|b| *b == 0);
            let name = parts.next()?;
            let value = parts.next()?;
            (name == b"port").then(|| String::from_utf8_lossy(value).into_owned())
        })
        .expect("startup ParameterStatus must carry a port parameter");
    assert_eq!(
        param_port,
        bound.to_string(),
        "ParameterStatus port must be the bound port"
    );

    // SHOW port (simple query).
    let mut q = vec![b'Q'];
    let sql = b"SHOW port\0";
    q.extend_from_slice(&((sql.len() + 4) as i32).to_be_bytes());
    q.extend_from_slice(sql);
    stream.write_all(&q).await.expect("write SHOW port");
    let frames = read_frames_until_ready(&mut stream, "SHOW port").await;
    let shown: Vec<String> = frames
        .iter()
        .filter(|(ty, _)| *ty == b'D')
        .flat_map(|(_, body)| data_row_fields(body))
        .collect();
    assert_eq!(
        shown.first().map(String::as_str),
        Some(bound.to_string().as_str()),
        "SHOW port must report the bound port, got {shown:?}"
    );

    // SHOW ALL: the `port` row must agree.
    let mut q = vec![b'Q'];
    let sql = b"SHOW ALL\0";
    q.extend_from_slice(&((sql.len() + 4) as i32).to_be_bytes());
    q.extend_from_slice(sql);
    stream.write_all(&q).await.expect("write SHOW ALL");
    let frames = read_frames_until_ready(&mut stream, "SHOW ALL").await;
    let all_port = frames
        .iter()
        .filter(|(ty, _)| *ty == b'D')
        .map(|(_, body)| data_row_fields(body))
        .find(|fields| fields.first().map(String::as_str) == Some("port"))
        .and_then(|fields| fields.get(1).cloned())
        .expect("SHOW ALL must carry a port row");
    assert_eq!(
        all_port,
        bound.to_string(),
        "SHOW ALL port row must be the bound port"
    );

    server.shutdown().await;
}

/// #547/#549/#550: every reporting path names the bound port, and
/// start-only (postmaster/internal) settings refuse SET/RESET/
/// set_config with PostgreSQL's 55P02 messages, leaving the bound
/// port reported afterwards. Oracle (PG 18.7, port 55547):
/// `SET port` -> `55P02 parameter "port" cannot be changed without
/// restarting the server`; internal names drop the restart suffix.
#[tokio::test]
async fn bound_port_reports_everywhere_and_immutable_settings_refuse() {
    let engine = Arc::new(Engine::in_memory());
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..PgConfig::default()
    };
    let server = start(engine, cfg).await.expect("start pg server");
    let bound = server.local_addr().port().to_string();
    assert_ne!(bound, "0", "kernel must assign a port for bound port 0");

    let mut stream = TcpStream::connect(server.local_addr())
        .await
        .expect("connect");
    let mut startup = Vec::new();
    let mut body = Vec::new();
    body.extend_from_slice(&196608i32.to_be_bytes());
    body.extend_from_slice(b"user\0esuyo\0database\0esuyo\0\0");
    startup.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    startup.extend_from_slice(&body);
    stream.write_all(&startup).await.expect("write startup");
    let _ = read_frames_until_ready(&mut stream, "startup").await;

    for sql in [
        "SELECT current_setting('port')",
        "SELECT current_setting('port', true)",
        "SELECT setting FROM pg_settings WHERE name = 'port'",
        "SHOW port",
    ] {
        let frames = simple_query_frames(&mut stream, sql).await;
        let rows = rows_of(&frames);
        assert_eq!(
            rows.first().and_then(|r| r.first()).map(String::as_str),
            Some(bound.as_str()),
            "{sql} must report the bound port, got {rows:?} err={:?}",
            error_code_message(&frames)
        );
    }
    let frames = simple_query_frames(
        &mut stream,
        "SELECT context FROM pg_settings WHERE name = 'port'",
    )
    .await;
    let rows = rows_of(&frames);
    assert_eq!(
        rows.first().and_then(|r| r.first()).map(String::as_str),
        Some("postmaster"),
        "pg_settings port context must be postmaster, got {rows:?}"
    );

    let restart_msg = "parameter \"port\" cannot be changed without restarting the server";
    for (sql, msg) in [
        ("SET port = '9999'", restart_msg),
        ("RESET port", restart_msg),
        ("SELECT set_config('port', '9999', false)", restart_msg),
        (
            "SET max_index_keys = '9'",
            "parameter \"max_index_keys\" cannot be changed",
        ),
        (
            "SET server_version = '9'",
            "parameter \"server_version\" cannot be changed",
        ),
    ] {
        let frames = simple_query_frames(&mut stream, sql).await;
        assert_eq!(
            error_code_message(&frames),
            Some(("55P02".to_string(), msg.to_string())),
            "{sql} must be refused with 55P02, got rows={:?}",
            rows_of(&frames)
        );
    }
    // SET LOCAL inside a transaction refuses the same way (PG oracle).
    let _ = simple_query_frames(&mut stream, "BEGIN").await;
    let frames = simple_query_frames(&mut stream, "SET LOCAL port = '9999'").await;
    assert_eq!(
        error_code_message(&frames),
        Some(("55P02".to_string(), restart_msg.to_string())),
        "SET LOCAL port must be refused with 55P02"
    );
    let _ = simple_query_frames(&mut stream, "ROLLBACK").await;

    // Nothing above may have moved the reported port.
    for sql in ["SHOW port", "SELECT current_setting('port')"] {
        let frames = simple_query_frames(&mut stream, sql).await;
        let rows = rows_of(&frames);
        assert_eq!(
            rows.first().and_then(|r| r.first()).map(String::as_str),
            Some(bound.as_str()),
            "{sql} after refused SETs must still report the bound port, got {rows:?}"
        );
    }
    // RESET ALL is legal and does not move postmaster settings.
    let frames = simple_query_frames(&mut stream, "RESET ALL").await;
    assert!(
        error_code_message(&frames).is_none(),
        "RESET ALL must succeed, got {:?}",
        error_code_message(&frames)
    );
    let frames = simple_query_frames(&mut stream, "SHOW port").await;
    let rows = rows_of(&frames);
    assert_eq!(
        rows.first().and_then(|r| r.first()).map(String::as_str),
        Some(bound.as_str()),
        "SHOW port after RESET ALL must report the bound port, got {rows:?}"
    );

    server.shutdown().await;
}

/// The one immutable-settings classification drives wire SET
/// validation and the startup-packet refusal with PG's messages.
#[test]
fn immutable_gucs_refuse_set_and_startup_with_pg_messages() {
    let cases: [(&str, &str); 8] = [
        (
            "port",
            "parameter \"port\" cannot be changed without restarting the server",
        ),
        (
            "max_index_keys",
            "parameter \"max_index_keys\" cannot be changed",
        ),
        (
            "server_version",
            "parameter \"server_version\" cannot be changed",
        ),
        (
            "server_version_num",
            "parameter \"server_version_num\" cannot be changed",
        ),
        (
            "server_encoding",
            "parameter \"server_encoding\" cannot be changed",
        ),
        (
            "integer_datetimes",
            "parameter \"integer_datetimes\" cannot be changed",
        ),
        (
            "in_hot_standby",
            "parameter \"in_hot_standby\" cannot be changed",
        ),
        (
            "is_superuser",
            "parameter \"is_superuser\" cannot be changed",
        ),
    ];
    for (name, msg) in cases {
        assert!(
            !accepted_set_name(name),
            "{name} is start-only and must not be an accepted SET name"
        );
        let err = validate_set_names(&[(name.to_string(), "9".to_string())])
            .expect_err("SET of a start-only GUC must refuse");
        assert_eq!(err.code, "55P02", "{name}: {err:?}");
        assert_eq!(err.message, msg, "{name}: {err:?}");
        assert_eq!(
            startup_pair_refusal(name, "9", false),
            Some(("55P02".to_string(), msg.to_string())),
            "startup -c {name}=9 must refuse 55P02"
        );
        assert_eq!(
            startup_pair_refusal(name, "9", true),
            Some(("55P02".to_string(), msg.to_string())),
            "direct startup {name}=9 must refuse 55P02"
        );
    }
    // Control: an ordinary user-settable GUC is still accepted.
    assert!(validate_set_names(&[("search_path".to_string(), "public".to_string())]).is_ok());
    assert!(startup_pair_refusal("search_path", "public", false).is_none());
}

/// #559: quoted and mixed-case spellings of start-only GUC names
/// (`SET "port"`, `SET "PORT"`, `RESET "PoRt"`) must refuse with
/// the same 55P02 as the unquoted forms, and quoted ordinary GUC
/// names classify to their real (folded) name.
#[test]
fn quoted_and_mixed_case_start_only_names_refuse() {
    let cases: [(&str, &str); 8] = [
        (
            "port",
            "parameter \"port\" cannot be changed without restarting the server",
        ),
        (
            "max_index_keys",
            "parameter \"max_index_keys\" cannot be changed",
        ),
        (
            "server_version",
            "parameter \"server_version\" cannot be changed",
        ),
        (
            "server_version_num",
            "parameter \"server_version_num\" cannot be changed",
        ),
        (
            "server_encoding",
            "parameter \"server_encoding\" cannot be changed",
        ),
        (
            "integer_datetimes",
            "parameter \"integer_datetimes\" cannot be changed",
        ),
        (
            "in_hot_standby",
            "parameter \"in_hot_standby\" cannot be changed",
        ),
        (
            "is_superuser",
            "parameter \"is_superuser\" cannot be changed",
        ),
    ];
    let mixed = |name: &str| -> String {
        name.chars()
            .enumerate()
            .map(|(i, c)| {
                if i % 2 == 0 {
                    c.to_ascii_uppercase()
                } else {
                    c.to_ascii_lowercase()
                }
            })
            .collect()
    };
    for (name, msg) in cases {
        for spelling in [
            format!("\"{name}\""),
            format!("\"{}\"", name.to_ascii_uppercase()),
            format!("\"{}\"", mixed(name)),
            name.to_ascii_uppercase(),
        ] {
            let sql = format!("SET {spelling} = '9'");
            match classify(&sql) {
                SessionCmd::Set(pairs) => {
                    assert_eq!(pairs.len(), 1, "{sql} must parse one pair");
                    assert_eq!(pairs[0].0, name, "{sql} must fold to {name}");
                    let err =
                        validate_set_names(&pairs).expect_err("start-only GUC SET must refuse");
                    assert_eq!(err.code, "55P02", "{sql}: {err:?}");
                    assert_eq!(err.message, msg, "{sql}: {err:?}");
                }
                other => panic!("{sql} must classify as Set, got {other:?}"),
            }
            let sql = format!("RESET {spelling}");
            assert_eq!(
                classify(&sql),
                SessionCmd::Reset(Some(name.to_string())),
                "{sql} must classify as Reset(Some({name}))"
            );
            assert_eq!(
                crate::sql::session_guc::immutable_setting_message(name).as_deref(),
                Some(msg),
                "RESET {name} refusal message"
            );
        }
        assert_eq!(
            classify(&format!("SHOW \"{}\"", name.to_ascii_uppercase())),
            SessionCmd::Show(name.to_string()),
            "SHOW quoted {name} must report the setting by its folded name"
        );
    }
    // Controls: quoted ordinary and custom-dotted names still set.
    assert_eq!(
        classify("SET \"search_path\" = 'public'"),
        SessionCmd::Set(vec![("search_path".to_string(), "public".to_string())])
    );
    assert!(validate_set_names(&[("search_path".to_string(), "public".to_string())]).is_ok());
    assert_eq!(
        classify("SET \"myapp.x\" = '1'"),
        SessionCmd::Set(vec![("myapp.x".to_string(), "1".to_string())])
    );
}

/// #582/#584: SQL comments between tokens are whitespace, so
/// comment-separated spellings classify to the same folded name
/// and refuse like the plain forms; padded quoted names keep
/// their padding and refuse as unknown parameters (42704).
#[test]
fn comment_separated_and_padded_names_classify_like_pg() {
    for name in [
        "port",
        "max_index_keys",
        "server_version",
        "server_version_num",
        "server_encoding",
        "integer_datetimes",
        "in_hot_standby",
        "is_superuser",
    ] {
        let msg = crate::sql::session_guc::immutable_setting_message(name)
            .expect("test name must be start-only");
        for sql in [
            format!("SET /* c */ {name} = '9'"),
            format!("SET /* c */ \"{name}\" = '9'"),
            format!("SET -- c\n {name} = '9'"),
            format!("SET SESSION /* c */ {name} = '9'"),
            format!("SET /* c */ LOCAL {name} = '9'"),
            format!(
                "SET /* outer /* inner */ still */ {} = '9'",
                name.to_ascii_uppercase()
            ),
        ] {
            match classify(&sql) {
                SessionCmd::Set(pairs) | SessionCmd::SetLocal(pairs) => {
                    assert_eq!(pairs.len(), 1, "{sql} must parse one pair");
                    assert_eq!(pairs[0].0, name, "{sql} must fold to {name}");
                    let err =
                        validate_set_names(&pairs).expect_err("start-only GUC SET must refuse");
                    assert_eq!(err.code, "55P02", "{sql}: {err:?}");
                    assert_eq!(err.message, msg, "{sql}: {err:?}");
                }
                other => panic!("{sql} must classify as Set/SetLocal, got {other:?}"),
            }
        }
        for sql in [
            format!("RESET /* c */ {name}"),
            format!("RESET -- c\n \"{}\"", name.to_ascii_uppercase()),
            format!("RESET LOCAL /* c */ {name}"),
        ] {
            assert_eq!(
                classify(&sql),
                SessionCmd::Reset(Some(name.to_string())),
                "{sql} must classify as Reset(Some({name}))"
            );
        }
        assert_eq!(
            classify(&format!("SHOW /* c */ {name}")),
            SessionCmd::Show(name.to_string()),
            "SHOW with comment before {name} must fold to {name}"
        );
    }
    // Controls: comment-separated ordinary settings still set,
    // with comments around the `=` skipped too.
    assert_eq!(
        classify("SET /* c */ search_path /* c */ = /* c */ 'public'"),
        SessionCmd::Set(vec![("search_path".to_string(), "public".to_string())])
    );
    assert_eq!(
        classify("SET -- c\n statement_timeout = '1s'"),
        SessionCmd::Set(vec![("statement_timeout".to_string(), "1s".to_string())])
    );
    // #584: padded quoted names keep their padding and are
    // unknown parameters (42704), not start-only refusals.
    for (sql, padded) in [
        ("SET \" port\" = '9'", " port"),
        ("SET \"port \" = '9'", "port "),
    ] {
        match classify(sql) {
            SessionCmd::Set(pairs) => {
                assert_eq!(pairs[0].0, padded, "{sql} must keep the padding");
                let err = validate_set_names(&pairs).expect_err("padded name must refuse");
                assert_eq!(err.code, "42704", "{sql}: {err:?}");
                assert_eq!(
                    err.message,
                    format!("unrecognized configuration parameter \"{padded}\""),
                    "{sql}: {err:?}"
                );
            }
            other => panic!("{sql} must classify as Set, got {other:?}"),
        }
    }
}

/// #559 (wire): quoted/mixed SET and RESET of start-only GUCs
/// refuse end-to-end with PG's 55P02 messages; the bound port is
/// reported afterwards.
#[tokio::test]
async fn quoted_start_only_set_reset_refuse_like_unquoted() {
    let engine = Arc::new(Engine::in_memory());
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..PgConfig::default()
    };
    let server = start(engine, cfg).await.expect("start pg server");
    let bound = server.local_addr().port().to_string();
    let mut stream = TcpStream::connect(server.local_addr())
        .await
        .expect("connect");
    let mut startup = Vec::new();
    let mut body = Vec::new();
    body.extend_from_slice(&196608i32.to_be_bytes());
    body.extend_from_slice(b"user\0esuyo\0database\0esuyo\0\0");
    startup.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    startup.extend_from_slice(&body);
    stream.write_all(&startup).await.expect("write startup");
    let _ = read_frames_until_ready(&mut stream, "startup").await;

    let restart_msg = "parameter \"port\" cannot be changed without restarting the server";
    for (sql, msg) in [
        ("SET \"port\" = '9999'", restart_msg),
        ("SET \"PORT\" = '9999'", restart_msg),
        ("SET \"PoRt\" = '9999'", restart_msg),
        ("RESET \"port\"", restart_msg),
        ("RESET \"PORT\"", restart_msg),
        (
            "SET \"max_index_keys\" = '9'",
            "parameter \"max_index_keys\" cannot be changed",
        ),
        (
            "SET \"MAX_INDEX_KEYS\" = '9'",
            "parameter \"max_index_keys\" cannot be changed",
        ),
    ] {
        let frames = simple_query_frames(&mut stream, sql).await;
        assert_eq!(
            error_code_message(&frames),
            Some(("55P02".to_string(), msg.to_string())),
            "{sql} must be refused with 55P02, got rows={:?}",
            rows_of(&frames)
        );
    }
    let _ = simple_query_frames(&mut stream, "BEGIN").await;
    let frames = simple_query_frames(&mut stream, "SET LOCAL \"port\" = '9999'").await;
    assert_eq!(
        error_code_message(&frames),
        Some(("55P02".to_string(), restart_msg.to_string())),
        "SET LOCAL quoted port must be refused with 55P02"
    );
    let _ = simple_query_frames(&mut stream, "ROLLBACK").await;

    for sql in ["SHOW port", "SELECT current_setting('port')"] {
        let frames = simple_query_frames(&mut stream, sql).await;
        let rows = rows_of(&frames);
        assert_eq!(
            rows.first().and_then(|r| r.first()).map(String::as_str),
            Some(bound.as_str()),
            "{sql} after quoted refusals must report the bound port, got {rows:?}"
        );
    }
    server.shutdown().await;
}

/// #582/#584 (wire): comment-separated start-only SET/RESET
/// refuse end-to-end with PG's 55P02; padded quoted names and
/// padded set_config refuse 42704; comment-separated ordinary
/// settings still take effect.
#[tokio::test]
async fn comment_separated_start_only_names_refuse_like_unquoted() {
    let engine = Arc::new(Engine::in_memory());
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Trust,
        ..PgConfig::default()
    };
    let server = start(engine, cfg).await.expect("start pg server");
    let bound = server.local_addr().port().to_string();
    let mut stream = TcpStream::connect(server.local_addr())
        .await
        .expect("connect");
    let mut startup = Vec::new();
    let mut body = Vec::new();
    body.extend_from_slice(&196608i32.to_be_bytes());
    body.extend_from_slice(b"user\0esuyo\0database\0esuyo\0\0");
    startup.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    startup.extend_from_slice(&body);
    stream.write_all(&startup).await.expect("write startup");
    let _ = read_frames_until_ready(&mut stream, "startup").await;

    let restart_msg = "parameter \"port\" cannot be changed without restarting the server";
    for (sql, msg) in [
        ("SET /* c */ port = '9999'", restart_msg),
        ("SET /* c */ \"port\" = '9999'", restart_msg),
        ("SET -- c\n port = '9999'", restart_msg),
        ("SET SESSION /* c */ port = '9999'", restart_msg),
        (
            "SET /* outer /* inner */ still */ \"PORT\" = '9999'",
            restart_msg,
        ),
        ("RESET /* c */ port", restart_msg),
        ("RESET -- c\n \"PORT\"", restart_msg),
        ("RESET LOCAL /* c */ port", restart_msg),
        (
            "SET /* c */ max_index_keys = '9'",
            "parameter \"max_index_keys\" cannot be changed",
        ),
    ] {
        let frames = simple_query_frames(&mut stream, sql).await;
        assert_eq!(
            error_code_message(&frames),
            Some(("55P02".to_string(), msg.to_string())),
            "{sql} must be refused with 55P02, got rows={:?}",
            rows_of(&frames)
        );
    }
    let _ = simple_query_frames(&mut stream, "BEGIN").await;
    let frames = simple_query_frames(&mut stream, "SET LOCAL /* c */ port = '9999'").await;
    assert_eq!(
        error_code_message(&frames),
        Some(("55P02".to_string(), restart_msg.to_string())),
        "SET LOCAL with comment must be refused with 55P02"
    );
    let _ = simple_query_frames(&mut stream, "ROLLBACK").await;

    // #584: padded lookalikes are unknown parameters (42704).
    for (sql, padded) in [
        ("SET \" port\" = '9999'", " port"),
        ("SET \"port \" = '9999'", "port "),
        ("SELECT set_config(' port ', '9999', false)", " port "),
    ] {
        let frames = simple_query_frames(&mut stream, sql).await;
        assert_eq!(
            error_code_message(&frames),
            Some((
                "42704".to_string(),
                format!("unrecognized configuration parameter \"{padded}\"")
            )),
            "{sql} must refuse 42704, got rows={:?}",
            rows_of(&frames)
        );
    }

    // Controls: comment-separated ordinary SET takes effect;
    // SHOW with a comment reports the bound port.
    let frames =
        simple_query_frames(&mut stream, "SET /* c */ search_path /* c */ = 'public'").await;
    assert!(
        error_code_message(&frames).is_none(),
        "comment-separated ordinary SET must succeed, got {:?}",
        error_code_message(&frames)
    );
    for sql in [
        "SHOW /* c */ port",
        "SHOW search_path",
        "SHOW port",
        "SELECT current_setting('port')",
    ] {
        let frames = simple_query_frames(&mut stream, sql).await;
        let rows = rows_of(&frames);
        let want = if sql.contains("search_path") {
            "public"
        } else {
            bound.as_str()
        };
        assert_eq!(
            rows.first().and_then(|r| r.first()).map(String::as_str),
            Some(want),
            "{sql} must report {want}, got {rows:?}"
        );
    }
    server.shutdown().await;
}

#[tokio::test]
async fn oversized_bulk_frame_before_auth_is_rejected() {
    // A raw client that has only sent Startup (no password / SASL
    // answer yet) used to be able to announce a 64 MiB `d`/`B` frame:
    // the transport scanner allowed bulk data before authentication
    // and pgwire buffered the body before any handler could refuse
    // it. The bound must come from the length header while the
    // handshake is in progress.
    let engine = Arc::new(Engine::in_memory());
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().expect("listen"),
        auth: AuthMode::Scram,
        user: "esuyo".to_string(),
        password: Some("s3cret-value".to_string()),
        ..PgConfig::default()
    };
    let server = start(engine, cfg).await.expect("start pg server");
    let mut stream = TcpStream::connect(server.local_addr())
        .await
        .expect("connect");

    let mut body = Vec::new();
    body.extend_from_slice(&196608i32.to_be_bytes());
    body.extend_from_slice(b"user\0esuyo\0database\0esuyo\0\0");
    let mut startup = Vec::new();
    startup.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    startup.extend_from_slice(&body);
    stream.write_all(&startup).await.expect("write startup");

    let mut buf = [0u8; 1024];
    // Read the SASL request; deliberately do not answer it.
    let _ = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buf)).await;

    // 16 MiB CopyData header, no body. With the fix the server must
    // reject it from the header; before the fix it waited for the
    // whole body (up to the 30 s auth deadline).
    stream
        .write_all(&[b'd', 0x01, 0x00, 0x00, 0x00])
        .await
        .expect("write oversized pre-auth header");
    let mut rejection = Vec::new();
    let closed = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match stream.read(&mut buf).await {
                Ok(0) | Err(_) => return,
                Ok(n) => rejection.extend_from_slice(&buf[..n]),
            }
        }
    })
    .await;
    assert!(
        closed.is_ok(),
        "oversized pre-auth bulk frame was not rejected from its header"
    );
    assert!(
        rejection.windows(6).any(|w| w == b"C54000"),
        "expected a 54000 error before close, got {rejection:?}"
    );
    server.shutdown().await;
}

#[test]
fn split_respects_strings_and_comments() {
    let parts = split_top_level("SELECT 1; SELECT ';x'; -- ;\n SELECT 3");
    assert_eq!(parts.len(), 3);
    let parts = split_top_level("SELECT $$a;b$$; SELECT 2");
    assert_eq!(parts.len(), 2);
    let parts = split_top_level("/* outer ; /* inner ; */ still ; */ SELECT 1");
    assert_eq!(parts.len(), 1);
    assert!(split_top_level(" ; ; ").is_empty());
    assert!(split_top_level("").is_empty());
    // Comment-only pieces are not statements (`SELECT 1; -- note`).
    assert_eq!(
        split_top_level("SELECT 1; -- trailing comment"),
        vec!["SELECT 1".to_string()]
    );
    assert_eq!(
        split_top_level("SELECT 1 /* done */; /* tail */"),
        vec!["SELECT 1 /* done */".to_string()]
    );
    assert!(split_top_level("-- only a comment").is_empty());
}

#[test]
fn classify_session_statements() {
    assert!(matches!(classify("SET a = 1"), SessionCmd::Set(_)));
    assert!(matches!(
        classify("  /* c */ show foo"),
        SessionCmd::Show(_)
    ));
    assert_eq!(classify("BEGIN"), SessionCmd::Begin);
    assert_eq!(classify("start transaction"), SessionCmd::Begin);
    assert_eq!(classify("COMMIT"), SessionCmd::Commit);
    assert_eq!(
        classify("ROLLBACK TO s"),
        SessionCmd::RollbackToSavepoint("s".to_string())
    );
    assert_eq!(
        classify("SAVEPOINT s1"),
        SessionCmd::Savepoint("s1".to_string())
    );
    assert_eq!(
        classify("RELEASE SAVEPOINT s1"),
        SessionCmd::ReleaseSavepoint("s1".to_string())
    );
    assert_eq!(
        classify("SHOW TRANSACTION ISOLATION LEVEL"),
        SessionCmd::Show("transaction_isolation".to_string())
    );
    assert_eq!(
        classify("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL READ COMMITTED"),
        SessionCmd::Set(vec![(
            "transaction_isolation".to_string(),
            "read committed".to_string()
        )])
    );
    assert_eq!(classify("LISTEN x"), SessionCmd::Listen("x".to_string()));
    assert_eq!(
        classify("LISTEN \"MyChan\""),
        SessionCmd::Listen("MyChan".to_string())
    );
    assert_eq!(classify("UNLISTEN *"), SessionCmd::Unlisten(None));
    assert_eq!(
        classify("NOTIFY chan, 'pay''load'"),
        SessionCmd::Notify {
            channel: "chan".to_string(),
            payload: "pay'load".to_string()
        }
    );
    assert!(matches!(classify("NOTIFY"), SessionCmd::ListenBad(_)));
    assert!(matches!(
        classify("COPY t TO STDOUT WITH (SUBSCRIBE)"),
        SessionCmd::CopyOut(_)
    ));
    assert!(matches!(
        classify(
            "COPY (SELECT * FROM t WHERE sym IN ('A')) TO STDOUT \
                 WITH (FORMAT binary, SUBSCRIBE, FROM_SEQ 5)"
        ),
        SessionCmd::CopyOut(_)
    ));
    assert_eq!(classify("SELECT 1"), SessionCmd::Other);
    // H3: tiering statements must route to the engine, not GUC handling.
    assert_eq!(
        classify("SET TIER POLICY warm AFTER '30 days'"),
        SessionCmd::Other
    );
    assert_eq!(
        classify("set session tier policy warm after '1 days'"),
        SessionCmd::Other
    );
    assert_eq!(classify("SHOW TIERS"), SessionCmd::Other);
}

#[test]
fn delete_returning_result_types_and_names() {
    // RowDescription is derived from the result columns, so DELETE
    // RETURNING must report the projected expressions' types (not
    // the base table's, and not SELECT's) over both protocols.
    let engine = Engine::in_memory();
    engine
        .execute("CREATE TABLE dr (ts TIMESTAMP, sym SYMBOL, amt NUMERIC(10,2), n LONG)")
        .expect("create");
    engine
        .execute(
            "INSERT INTO dr VALUES ('2026-12-11 10:00:00', 'A', 1.25, 5), \
                 ('2026-12-11 11:00:00', 'B', 2.50, 6)",
        )
        .expect("insert");
    let rs = match engine
        .execute("DELETE FROM dr WHERE n = 5 RETURNING ts, amt, n * 2 AS dbl")
        .expect("delete returning")
    {
        QueryResult::Rows(rs) => rs,
        other => panic!("expected rows, got {other:?}"),
    };
    assert_eq!(rs.column_names, vec!["ts", "amt", "dbl"]);
    assert_eq!(rs.rows().len(), 1);
    let fields = fields_from_result_set(&rs, None);
    assert_eq!(fields.len(), 3);
    assert_eq!(*fields[0].datatype(), Type::TIMESTAMP);
    assert_eq!(fields[1].datatype().oid(), 1700, "numeric oid");
    assert_eq!(
        fields[1].type_modifier(),
        crate::types::encode_numeric_typmod(10, 2),
        "numeric typmod survives the RETURNING projection"
    );
    assert_eq!(*fields[2].datatype(), Type::INT8, "n * 2 is bigint");

    // `RETURNING *` reports every table column in schema order.
    let star = match engine
        .execute("DELETE FROM dr WHERE n = 6 RETURNING *")
        .expect("delete returning star")
    {
        QueryResult::Rows(rs) => rs,
        other => panic!("expected rows, got {other:?}"),
    };
    assert_eq!(star.column_names, vec!["ts", "sym", "amt", "n"]);
    assert_eq!(star.rows().len(), 1);
}

#[test]
fn statement_publish_marker_attribution() {
    // #499 round 3: barrier attribution comes from the engine's
    // per-session publish marker, never from SQL text. The marker
    // merges by max, ignores the dummy seq 0 and pid 0, is
    // cleared at statement start, and is taken exactly once.
    const PID: i32 = 424_997;
    use crate::sql::sessions;
    sessions::set_current_pid(PID);
    sessions::clear_statement_published(PID);
    assert_eq!(sessions::take_statement_published(PID), None);

    sessions::note_statement_published(0);
    assert_eq!(sessions::take_statement_published(PID), None);

    sessions::note_statement_published(41);
    sessions::note_statement_published(43);
    sessions::note_statement_published(42);
    assert_eq!(sessions::take_statement_published(PID), Some(43));
    assert_eq!(sessions::take_statement_published(PID), None);

    // Another session's marker is untouched by this pid's cycle.
    sessions::note_statement_published(7);
    sessions::clear_statement_published(PID + 1);
    assert_eq!(sessions::take_statement_published(PID), Some(7));

    sessions::set_current_pid(0);
    sessions::note_statement_published(9);
    assert_eq!(sessions::take_statement_published(PID), None);
}

#[test]
fn delete_command_tag_always_prints_count() {
    // PostgreSQL prints `DELETE 0` (design §2.4/§15): DELETE
    // joins INSERT in command_tag's always-count branch.
    let tag_of = |tag: &str, rows: u64| -> String {
        let complete: pgwire::messages::response::CommandComplete = command_tag(tag, rows).into();
        complete.tag
    };
    assert_eq!(tag_of("DELETE", 0), "DELETE 0");
    assert_eq!(tag_of("DELETE", 17), "DELETE 17");
    // Neighbours unchanged: INSERT keeps its three-field form,
    // zero-count non-INSERT/DELETE tags stay bare.
    assert_eq!(tag_of("INSERT", 0), "INSERT 0 0");
    assert_eq!(tag_of("INSERT", 3), "INSERT 0 3");
    assert_eq!(tag_of("DROP TABLE", 0), "DROP TABLE");
    assert_eq!(tag_of("DROP TABLE", 2), "DROP TABLE 2");
}

#[test]
fn delete_returning_keeps_delete_command_tag() {
    // Both simple and extended protocols go through handle_sql_inner,
    // so this one helper decides the tag for both (pgjdbc and psql).
    // Render the tag exactly as pgwire does: it appends the DataRow
    // count itself via `Tag::new(tag).with_rows(rows)`. The helper
    // must therefore return a bare prefix, never a pre-counted tag
    // (which would render a bogus `DELETE 1 1` / `INSERT 0 1 1`).
    let tag_of = |sql: &str, rows: usize| -> Option<String> {
        returning_command_tag(sql).map(|tag| {
            let complete: pgwire::messages::response::CommandComplete =
                Tag::new(tag).with_rows(rows).into();
            complete.tag
        })
    };
    assert_eq!(
        tag_of("DELETE FROM t WHERE n > 2 RETURNING n", 2),
        Some("DELETE 2".to_string())
    );
    assert_eq!(
        tag_of("delete from t returning *", 0),
        Some("DELETE 0".to_string())
    );
    assert_eq!(
        tag_of("INSERT INTO t VALUES (1) RETURNING n", 1),
        Some("INSERT 0 1".to_string())
    );
    assert_eq!(
        tag_of("INSERT INTO t VALUES (1) RETURNING n", 0),
        Some("INSERT 0 0".to_string())
    );
    // A plain SELECT keeps the default SELECT tag.
    assert_eq!(tag_of("SELECT n FROM t", 5), None);
    // Leading whitespace/comments before the keyword are handled by
    // the same trim_start the INSERT path used before RETURNING.
    assert_eq!(
        tag_of("   DELETE FROM t RETURNING n", 3),
        Some("DELETE 3".to_string())
    );
}

#[test]
fn engine_error_sqlstate_mapping() {
    // Design §6 additions (task B2).
    let code_of = |e: &EngineError| map_engine_error(e).code.clone();
    assert_eq!(
        code_of(&EngineError::UndefinedFunction(
            "operator Plus is not defined for timestamp and long".to_string()
        )),
        "42883",
        "no matching operator must be refused like PostgreSQL"
    );
    // #653: ambiguous untyped calls are 42725 in PostgreSQL 18.7,
    // not 42883, and their message carries no operator prefix.
    for msg in [
        "function date_trunc(unknown, unknown) is not unique",
        "function to_char(unknown, unknown) is not unique",
    ] {
        assert_eq!(
            code_of(&EngineError::AmbiguousFunction(msg.to_string())),
            "42725",
            "{msg}"
        );
        assert_eq!(
            EngineError::AmbiguousFunction(msg.to_string()).to_string(),
            msg
        );
    }
    assert_eq!(
        code_of(&EngineError::DuplicateColumn("qty".to_string())),
        "42701"
    );
    assert_eq!(
        code_of(&EngineError::DependentColumn(
            "cannot drop designated timestamp column".to_string()
        )),
        "2BP01"
    );
    // #600: CLUSTER BY on a non-SYMBOL column is a datatype
    // mismatch (42804), not XX000. Other column type mismatches
    // (internal append invariants) keep XX000.
    assert_eq!(
        code_of(&EngineError::ColumnTypeMismatch {
            column: "n".to_string(),
            expected: crate::types::ColumnType::Symbol,
            found: crate::types::ColumnType::Int,
        }),
        "42804",
        "CLUSTER BY non-SYMBOL column must not surface as XX000 (#600)"
    );
    assert_eq!(
        code_of(&EngineError::ColumnTypeMismatch {
            column: "qty".to_string(),
            expected: crate::types::ColumnType::Long,
            found: crate::types::ColumnType::Float,
        }),
        "XX000",
        "non-CLUSTER-BY type mismatches stay internal"
    );
    assert_eq!(
        code_of(&EngineError::PartitionClosed(
            crate::types::Date::parse("2026.12.11").expect("date")
        )),
        "55000"
    );
    assert_eq!(
        code_of(&EngineError::SchemaMismatch("extra column".to_string())),
        "55000"
    );
    // F3 (durability audit): corrupt data files are XX001,
    // a corrupt replication log is XX002.
    assert_eq!(
        code_of(&EngineError::CorruptColumnFile(
            "px checksum mismatch".to_string()
        )),
        "XX001"
    );
    assert_eq!(
        code_of(&EngineError::CorruptLog("divergent Append".to_string())),
        "XX002"
    );
    assert_eq!(
        code_of(&EngineError::TypeError(
            "frame starting from following row cannot end with preceding row".to_string()
        )),
        "42P20",
        "impossible window frames are PostgreSQL windowing_error"
    );
    assert_eq!(
        code_of(&EngineError::TypeError(
            "expected boolean, got long".to_string()
        )),
        "42804",
        "other type errors keep the datatype_mismatch code"
    );
    // Literal-cast classification (PostgreSQL oracle-verified):
    // malformed input is 22P02 except for the datetime family
    // (22007); impossible datetime fields are 22008.
    for (msg, want) in [
        ("invalid input syntax for type integer: \"abc\"", "22P02"),
        ("invalid input syntax for type bigint: \"abc\"", "22P02"),
        ("invalid input syntax for type numeric: \"abc\"", "22P02"),
        ("invalid input syntax for type boolean: \"abc\"", "22P02"),
        (
            "invalid input syntax for type double precision: \"abc\"",
            "22P02",
        ),
        ("invalid input syntax for type date: \"abc\"", "22007"),
        ("invalid input syntax for type timestamp: \"abc\"", "22007"),
        ("invalid input syntax for type time: \"abc\"", "22007"),
        (
            "date/time field value out of range: \"2024-13-01\"",
            "22008",
        ),
        ("timestamp out of range", "22008"),
    ] {
        assert_eq!(
            code_of(&EngineError::TypeError(msg.to_string())),
            want,
            "{msg}"
        );
    }
    assert_eq!(
        code_of(&EngineError::Overflow(
            "value \"3000000000\" is out of range for type integer".to_string()
        )),
        "22003"
    );
    // #528: a too-large interval-in duration literal is a range
    // error (22008) like PostgreSQL's "interval out of range".
    assert_eq!(
        code_of(&EngineError::Overflow(
            "interval literal \"2026-12-11;999999999999999999999w\" is too large".to_string()
        )),
        "22008"
    );
    assert_eq!(code_of(&EngineError::DivisionByZero), "22012");
    assert_eq!(
        code_of(&EngineError::Io(std::io::Error::from(
            std::io::ErrorKind::StorageFull
        ))),
        "53100",
        "ENOSPC surfaces as 53100 disk_full"
    );
    assert_eq!(
        code_of(&EngineError::Io(std::io::Error::from(
            std::io::ErrorKind::QuotaExceeded
        ))),
        "53100",
        "EDQUOT surfaces as 53100 disk_full"
    );
    // Pre-existing neighbours stay put.
    assert_eq!(
        code_of(&EngineError::SchemaChanged("stale".to_string())),
        "40001",
        "schema changed applied nothing: safe to retry as 40001 (#688)"
    );
    assert_eq!(
        code_of(&EngineError::OutcomeUnknown("maybe committed".to_string())),
        "40003",
        "unknown outcome must not look safe to retry as 40001 (#688)"
    );
    assert_eq!(code_of(&EngineError::LogGap("gap".to_string())), "55000");
    assert_eq!(
        code_of(&EngineError::SeqUndefined("my_seq".to_string())),
        "55000",
        "currval before nextval is object_not_in_prerequisite_state (N4b)"
    );
    assert_eq!(
        code_of(&EngineError::Io(std::io::Error::from(
            std::io::ErrorKind::NotFound
        ))),
        "XX000"
    );
    // A NUL byte in a text/symbol value is a data error (22023), not an
    // internal fault; dictionary exhaustion stays internal (XX000).
    // (Newlines/CRs are storable since disk format v5, issue #214.)
    assert_eq!(
        code_of(&EngineError::InvalidSymbol("bad\0value".to_string())),
        "22023"
    );
    assert_eq!(
        code_of(&EngineError::InvalidSymbol(
            "symbol dictionary exceeds u32 indexes".to_string()
        )),
        "XX000"
    );
    // F7: a zero generate_series step is 22023, not 42804.
    assert_eq!(
        code_of(&EngineError::TypeError(
            "step size must not be zero".to_string()
        )),
        "22023"
    );
    // out-of-range datetime fields / timestamps are
    // 22008 (datetime_field_overflow / datetime_value_out_of_range).
    for msg in [
            "timestamp out of range: \"0044-06-15 12:00:00 BC\" (supported range is 1677-09-21 00:12:43.145224193 to 2262-04-11 23:47:16.854775807)",
            "date field value out of range: 2024-02-30",
            "time field value out of range: 0:60:00",
        ] {
            assert_eq!(
                code_of(&EngineError::TypeError(msg.to_string())),
                "22008",
                "{msg}"
            );
        }
    assert_eq!(
        code_of(&EngineError::Overflow("timestamp out of range".to_string())),
        "22008"
    );
    assert_eq!(
        code_of(&EngineError::Overflow("date out of range".to_string())),
        "22008"
    );
    assert_eq!(
        code_of(&EngineError::Overflow("integer overflow".to_string())),
        "22003",
        "other overflows keep numeric_value_out_of_range"
    );
}

#[test]
fn decode_text_param_sqlstate_classification() {
    // PostgreSQL classifies malformed parameter text by target type
    // (numeric/bool/etc. 22P02, datetime family 22007). A generic
    // 22023 is only for parameter *shape* errors (e.g. bad binary
    // length). Regression for the deferred-INSERT decode path.
    let code = |oid, text| decode_text(Some(oid), text).unwrap_err().code;
    assert_eq!(code(23, "abc"), "22P02", "bad int4 text");
    assert_eq!(code(21, "abc"), "22P02", "bad int2 text");
    assert_eq!(code(16, "maybe"), "22P02", "bad bool text");
    assert_eq!(code(1082, "not-a-date"), "22007", "bad date text");
    assert_eq!(code(1114, "not-a-timestamp"), "22007", "bad ts text");
    // Happy path still decodes normally.
    assert_eq!(
        decode_text(Some(23), "42").unwrap(),
        Value::Long(42),
        "valid int4 text"
    );
}

#[test]
fn binary_array_param_decodes_to_array_text() {
    // int8[] {1, NULL, 3} in PostgreSQL binary array format.
    let mut bytes: Vec<u8> = Vec::new();
    for v in [1i32, 1, 20, 3, 1] {
        bytes.extend_from_slice(&v.to_be_bytes());
    }
    for elem in [1i64, -1, 3] {
        if elem < 0 {
            bytes.extend_from_slice(&(-1i32).to_be_bytes());
        } else {
            bytes.extend_from_slice(&8i32.to_be_bytes());
            bytes.extend_from_slice(&elem.to_be_bytes());
        }
    }
    assert_eq!(
        decode_binary(1020, &bytes).ok(),
        Some(Value::Text("{1,NULL,3}".to_string()))
    );
}

#[test]
fn binary_oid_and_oid_array_params_decode() {
    // #665: asyncpg binds its codec-introspection type list as a binary
    // oid[] (elem OID 26, 4-byte unsigned elements). The element decode
    // fell through to the UTF-8 text arm and was rejected.
    assert_eq!(
        decode_binary(26, &1007u32.to_be_bytes()).ok(),
        Some(Value::Long(1007))
    );
    assert!(decode_binary(26, &[1, 2]).is_err());
    let mut bytes: Vec<u8> = Vec::new();
    for v in [1i32, 0, 26, 2, 1] {
        bytes.extend_from_slice(&v.to_be_bytes());
    }
    for elem in [1007u32, 23] {
        bytes.extend_from_slice(&4i32.to_be_bytes());
        bytes.extend_from_slice(&elem.to_be_bytes());
    }
    assert_eq!(
        decode_binary(1028, &bytes).ok(),
        Some(Value::Text("{1007,23}".to_string()))
    );
}

#[test]
fn binary_param_round_trips() {
    assert_eq!(
        decode_binary(20, &42i64.to_be_bytes()).ok(),
        Some(Value::Long(42))
    );
    assert_eq!(
        decode_binary(701, &1.5f64.to_be_bytes()).ok(),
        Some(Value::Float(1.5))
    );
    let us: i64 = 0;
    assert_eq!(
        decode_binary(1114, &us.to_be_bytes()).ok(),
        Some(Value::Timestamp(PG_EPOCH_US * 1000))
    );
    // Defect #8: OID 1184 binary decodes as timestamptz, not a
    // plain timestamp.
    assert_eq!(
        decode_binary(1184, &us.to_be_bytes()).ok(),
        Some(Value::TimestampTz(PG_EPOCH_US * 1000))
    );
    assert!(decode_binary(20, &[1, 2]).is_err());
}

#[test]
fn numeric_row_description_oid_and_typmod() {
    // Task N3 (§12.3/§14.1): RowDescription for numeric columns
    // reports PG type OID 1700 with the declared typmod, so
    // clients deriving display scale see the column's scale.
    let engine = Engine::in_memory();
    engine
        .execute(
            "CREATE TABLE num_desc (ts TIMESTAMP, \
                 amount NUMERIC(10,2), big NUMERIC(38,4), qty LONG)",
        )
        .expect("create numeric table");
    engine
        .execute(
            "INSERT INTO num_desc VALUES \
                 ('2026-12-11 10:00:00', 1.01, 2.5000, 7)",
        )
        .expect("insert numeric row");
    let rs = match engine
        .execute("SELECT amount, big, qty FROM num_desc")
        .expect("select")
    {
        crate::QueryResult::Rows(rs) => rs,
        other => panic!("{other:?}"),
    };
    let fields = fields_from_result_set(&rs, None);
    assert_eq!(fields.len(), 3);
    assert_eq!(fields[0].datatype().oid(), 1700, "numeric(10,2) oid");
    assert_eq!(*fields[0].datatype(), Type::NUMERIC);
    assert_eq!(
        fields[0].type_modifier(),
        crate::types::encode_numeric_typmod(10, 2),
        "numeric(10,2) typmod"
    );
    assert_eq!(fields[0].type_size(), -1, "numeric is variable-width");
    assert_eq!(fields[1].datatype().oid(), 1700, "numeric(38,4) oid");
    assert_eq!(
        fields[1].type_modifier(),
        crate::types::encode_numeric_typmod(38, 4),
        "numeric(38,4) typmod"
    );
    assert_eq!(fields[2].datatype().oid(), 20, "bigint stays INT8");
    assert_eq!(fields[2].type_modifier(), -1);
    // Binary param decode for OID 1700 round-trips through Decimal.
    let bin = crate::Decimal::parse("12.3400")
        .expect("decimal")
        .to_pg_binary();
    assert_eq!(
        decode_binary(1700, &bin).ok(),
        Some(Value::Numeric(
            crate::Decimal::parse("12.3400").expect("decimal")
        ))
    );
    assert!(decode_binary(1700, &[0x7f, 0xff]).is_err());
}

#[test]
fn text_param_inference() {
    assert_eq!(infer_text_value("AAPL"), Value::Text("AAPL".into()));
    assert_eq!(infer_text_value("42"), Value::Long(42));
    assert_eq!(infer_text_value("true"), Value::Bool(true));
    // #650 (round 4): OID 0 time text is NOT pre-typed. PostgreSQL
    // keeps it `unknown` and resolves the type from context at plan
    // time; the old Timestamp/TimestampTz inference here fed the
    // wrong overload in `age`/`date_bin`. Typed OIDs below still work.
    assert_eq!(
        infer_text_value("2026-12-11 10:00:00"),
        Value::Text("2026-12-11 10:00:00".into())
    );
    assert_eq!(
        infer_text_value("2024-01-15 12:00:00+05:30"),
        Value::Text("2024-01-15 12:00:00+05:30".into())
    );
    assert_eq!(
        infer_text_value("2024-01-15T12:00:00Z"),
        Value::Text("2024-01-15T12:00:00Z".into())
    );
    // Typed text params: OID 1114 (timestamp) ignores the offset
    // per PostgreSQL; OID 1184 (timestamptz) applies it.
    let wall = crate::sql::value::parse_timestamp_ns("2024-01-15 12:00:00").expect("wall");
    assert_eq!(
        decode_text(Some(1114), "2024-01-15 12:00:00+05:30").ok(),
        Some(Value::Timestamp(wall))
    );
    assert_eq!(
        decode_text(Some(1184), "2024-01-15 12:00:00+05:30").ok(),
        Some(Value::TimestampTz(wall - (5 * 3600 + 1800) * 1_000_000_000))
    );
    assert_eq!(decode_text(Some(23), "7").ok(), Some(Value::Long(7)));
    assert!(decode_text(Some(23), "nope").is_err());
    // N5 (D4): untyped decimal/exponent text infers numeric, while
    // explicitly typed float8/float4/numeric text params are unchanged.
    assert_eq!(
        infer_text_value("1.5"),
        Value::Numeric(crate::Decimal::parse("1.5").expect("decimal"))
    );
    assert!(matches!(infer_text_value("1e2"), Value::Numeric(_)));
    assert_eq!(
        decode_text(Some(701), "1.5").ok(),
        Some(Value::Float(1.5)),
        "typed float8 text param stays float8"
    );
    assert_eq!(
        decode_text(Some(700), "1.5").ok(),
        Some(Value::Float(1.5)),
        "typed float4 text param stays float"
    );
    assert_eq!(
        decode_text(Some(1700), "1.5").ok(),
        Some(Value::Numeric(
            crate::Decimal::parse("1.5").expect("decimal")
        )),
        "typed numeric text param stays numeric"
    );
}

/// Defect #20: `SET` inside a transaction block is
/// transactional — ROLLBACK (and COMMIT of a failed block)
/// restore the BEGIN-time params, successful COMMIT keeps the
/// in-block values.
#[test]
fn tx_params_restore_on_rollback_keep_on_commit() {
    let engine = Arc::new(Engine::in_memory());
    let client = FailingClient::new();
    let session = session_state(&client, &engine);
    let tz = || {
        lock_session(&session)
            .params
            .get("timezone")
            .cloned()
            .unwrap_or_default()
    };
    {
        let mut g = lock_session(&session);
        g.params.insert("timezone".to_string(), "UTC".to_string());
        g.tx_params_snapshot = Some(g.params.clone());
        g.params
            .insert("timezone".to_string(), "America/New_York".to_string());
        let params_now = g.params.clone();
        g.savepoint_params.push(("s1".to_string(), params_now));
    }
    assert_eq!(tz(), "America/New_York");
    end_tx_params(&session, true);
    assert_eq!(tz(), "UTC", "rollback restores BEGIN-time SET values");
    {
        let g = lock_session(&session);
        assert!(g.tx_params_snapshot.is_none());
        assert!(g.savepoint_params.is_empty());
    }
    // Successful COMMIT: in-block value stands, snapshot dropped.
    {
        let mut g = lock_session(&session);
        g.tx_params_snapshot = Some(g.params.clone());
        g.params
            .insert("timezone".to_string(), "Asia/Kolkata".to_string());
    }
    end_tx_params(&session, false);
    assert_eq!(tz(), "Asia/Kolkata");
    assert!(lock_session(&session).tx_params_snapshot.is_none());
    // DISCARD ALL clears both snapshots (handler clears fields
    // directly; assert the state shape it relies on).
    {
        let mut g = lock_session(&session);
        g.tx_params_snapshot = Some(g.params.clone());
        let params_now = g.params.clone();
        g.savepoint_params.push(("s1".to_string(), params_now));
        g.tx_params_snapshot = None;
        g.savepoint_params.clear();
    }
    assert_eq!(tz(), "Asia/Kolkata");
}

#[test]
fn n5_decimal_literal_row_description_oid() {
    // N5 (D4): a bare decimal literal is typed numeric and reports
    // OID 1700 on the wire (unconstrained typmod -1), matching PG.
    let engine = Engine::in_memory();
    let rs = match engine.execute("SELECT 1.5").expect("select literal") {
        crate::QueryResult::Rows(rs) => rs,
        other => panic!("{other:?}"),
    };
    let fields = fields_from_result_set(&rs, None);
    assert_eq!(fields.len(), 1);
    assert_eq!(fields[0].datatype().oid(), 1700, "decimal literal oid");
    assert_eq!(*fields[0].datatype(), Type::NUMERIC);
    assert_eq!(fields[0].type_modifier(), -1, "unconstrained typmod");
    // An integer literal reports int4 (PG types in-range integer
    // literals as `integer`).
    let rs = match engine.execute("SELECT 42").expect("select literal") {
        crate::QueryResult::Rows(rs) => rs,
        other => panic!("{other:?}"),
    };
    assert_eq!(fields_from_result_set(&rs, None)[0].datatype().oid(), 23);
}

/// Client whose Sink fails every send with a marked io error
/// (for `parse_error_reports_earlier_flush_failure`). The
/// ClientInfo state the handler actually reads (transaction
/// status, session extensions, portal store) is real; the
/// rest is inert defaults.
struct FailingClient {
    extensions: pgwire::api::SessionExtensions,
    metadata: HashMap<String, String>,
    store: MemPortalStore<PgStatement>,
    tx_status: TransactionStatus,
    protocol_version: pgwire::messages::ProtocolVersion,
    state: pgwire::api::PgWireConnectionState,
}

impl FailingClient {
    fn new() -> Self {
        FailingClient {
            extensions: pgwire::api::SessionExtensions::new(),
            metadata: HashMap::new(),
            store: MemPortalStore::new(),
            tx_status: TransactionStatus::Idle,
            protocol_version: pgwire::messages::ProtocolVersion::default(),
            state: pgwire::api::PgWireConnectionState::default(),
        }
    }
}

impl ClientInfo for FailingClient {
    fn socket_addr(&self) -> SocketAddr {
        "127.0.0.1:54321".parse().expect("addr")
    }
    fn is_secure(&self) -> bool {
        false
    }
    fn protocol_version(&self) -> pgwire::messages::ProtocolVersion {
        self.protocol_version
    }
    fn set_protocol_version(&mut self, version: pgwire::messages::ProtocolVersion) {
        self.protocol_version = version;
    }
    fn pid_and_secret_key(&self) -> (i32, pgwire::messages::startup::SecretKey) {
        (0, pgwire::messages::startup::SecretKey::default())
    }
    fn set_pid_and_secret_key(&mut self, _pid: i32, _key: pgwire::messages::startup::SecretKey) {}
    fn state(&self) -> pgwire::api::PgWireConnectionState {
        self.state
    }
    fn set_state(&mut self, state: pgwire::api::PgWireConnectionState) {
        self.state = state;
    }
    fn transaction_status(&self) -> TransactionStatus {
        self.tx_status
    }
    fn set_transaction_status(&mut self, status: TransactionStatus) {
        self.tx_status = status;
    }
    fn metadata(&self) -> &HashMap<String, String> {
        &self.metadata
    }
    fn metadata_mut(&mut self) -> &mut HashMap<String, String> {
        &mut self.metadata
    }
    fn session_extensions(&self) -> &pgwire::api::SessionExtensions {
        &self.extensions
    }
    fn sni_server_name(&self) -> Option<&str> {
        None
    }
    fn client_certificates<'a>(&self) -> Option<&[rustls_pki_types::CertificateDer<'a>]> {
        None
    }
}

impl ClientPortalStore for FailingClient {
    type PortalStore = MemPortalStore<PgStatement>;

    fn portal_store(&self) -> &Self::PortalStore {
        &self.store
    }
}

impl Sink<PgWireBackendMessage> for FailingClient {
    type Error = std::io::Error;

    fn poll_ready(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn start_send(
        self: std::pin::Pin<&mut Self>,
        _item: PgWireBackendMessage,
    ) -> Result<(), Self::Error> {
        Err(std::io::Error::other("FLUSH_SINK_MARKER"))
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_close(
        self: std::pin::Pin<&mut Self>,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }
}

/// Regression (review of Bug #22): a Parse error arriving while
/// a deferred batch is pending flushes the committed prefix
/// first; if that flush itself fails, the *flush* failure is
/// the one reported — the parse error must not mask it.
#[tokio::test]
async fn parse_error_reports_earlier_flush_failure() {
    let engine = Arc::new(Engine::in_memory());
    engine
        .execute(
            "CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE, \
                 qty LONG, flag BOOLEAN)",
        )
        .expect("create");
    let cfg = PgConfig {
        auth: AuthMode::Trust,
        ..PgConfig::default()
    };
    let backend = Backend {
        inner: ServerInner::new(Arc::clone(&engine), cfg).expect("server inner"),
    };
    let mut client = FailingClient::new();
    // One good row pending in the deferred batch; its flush
    // will execute it against the engine, then fail to deliver
    // the BindComplete (FailingClient sink).
    let session = session_state(&client, &engine);
    {
        let mut g = lock_session(&session);
        g.deferred = Some(DeferredExecutes {
            sql: "INSERT INTO trades (ts, sym, px, qty, flag) VALUES ($1,$2,$3,$4,$5)".to_string(),
            param_oids: vec![Some(1114), Some(1043), Some(701), Some(20), Some(16)],
            sets: vec![vec![
                Value::Timestamp(PG_EPOCH_US * 1000),
                Value::Text("AAPL".to_string()),
                Value::Float(1.5),
                Value::Long(7),
                Value::Bool(true),
            ]],
            binds_sent: 0,
            first_seq: 0,
            queued_at: std::time::Instant::now(),
        });
        g.deferred_binds = 1;
        g.deferred_execute_seq = 1;
    }
    let err = backend
        .on_parse(
            &mut client,
            Parse::new(
                Some("bad".to_string()),
                "SELEC nonsense FROM".to_string(),
                vec![],
            ),
        )
        .await
        .expect_err("bad parse with a failing flush must error");
    assert!(
        matches!(&err, PgWireError::IoError(e) if e.to_string().contains("FLUSH_SINK_MARKER")),
        "earlier flush failure must be reported, got: {err:?}"
    );
    assert!(
        lock_session(&session).skip_until_sync,
        "pipeline aborted until Sync"
    );
}

/// Finding 9 (review2): a client that disconnects mid-cycle
/// (Parse/Bind seen, no Sync → `in_flight` stays set, so the
/// idle-exit path never fires) must not leak its cancel watcher
/// task. The watcher task owns `Arc<CancelShared>`; the leak
/// keeps that `Arc` alive forever. Dropping every external
/// strong reference (session extensions + the simulated
/// manager registration) must let the task die promptly.
#[tokio::test(flavor = "multi_thread")]
async fn watcher_task_exits_when_connection_refs_dropped_mid_cycle() {
    // `handle` simulates the manager/extension strong refs to
    // the real connection handle.
    let handle = Arc::new(ConnectionHandle::new());
    let shared = Arc::new(CancelShared::new(handle.clone()));
    let weak = Arc::downgrade(&shared);
    shared.begin_cycle();
    // Give the watcher a tick to install its sender.
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(weak.upgrade().is_some(), "watcher should be alive");

    // Disconnect: extensions and manager registration drop
    // their strong references mid-cycle (no cycle end).
    drop(shared);
    drop(handle);

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while weak.upgrade().is_some() {
        assert!(
            std::time::Instant::now() < deadline,
            "cancel watcher leaked after mid-cycle disconnect"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Timer breakdown for large-result delivery (ignored: run with
/// `cargo test --release profile_encode_breakdown -- --ignored --nocapture`).
/// Prints per-component costs over a synthetic 7-column result set
/// shaped like the delivery benchmark (ts, symbol, 3 doubles, 2 longs).
#[test]
#[ignore]
fn profile_encode_breakdown() {
    use std::hint::black_box;
    let n = 400_000usize;
    let base_ns: i64 = 1_767_225_600_000_000_000;
    let mut ts = Vec::with_capacity(n);
    let mut sym = Vec::with_capacity(n);
    let mut a = Vec::with_capacity(n);
    let mut b = Vec::with_capacity(n);
    let mut c = Vec::with_capacity(n);
    let mut x = Vec::with_capacity(n);
    let mut y = Vec::with_capacity(n);
    for i in 0..n as i64 {
        ts.push(Some(base_ns + i * 1_000_000));
        sym.push(Some(format!("S{:04}", i % 5000)));
        a.push(Some(((i * 12345) % 100000) as f64 / 100.0 + 0.01));
        b.push(Some(((i * 98765) % 1000000) as f64 / 1000.0 + 0.001));
        c.push(Some(((i * 55555) % 10000000) as f64 / 10000.0 + 0.0001));
        x.push(Some(1_000_000 + i));
        y.push(Some((i * 7) % 10_000_000));
    }
    let rs = ResultSet {
        column_names: ["ts", "sym", "a", "b", "c", "x", "y"]
            .iter()
            .map(|s| s.to_string())
            .collect(),
        columns: vec![
            crate::ResultColumn::Timestamp(ts),
            crate::ResultColumn::Text(sym),
            crate::ResultColumn::Float(a.clone()),
            crate::ResultColumn::Float(b.clone()),
            crate::ResultColumn::Float(c.clone()),
            crate::ResultColumn::Long(x.clone()),
            crate::ResultColumn::Long(y.clone()),
        ],
        column_types: Vec::new(),
        column_oids: Vec::new(),
    };
    let t0 = std::time::Instant::now();
    let mut sink: usize = 0;
    if let crate::ResultColumn::Timestamp(v) = &rs.columns[0] {
        for v in v.iter().flatten() {
            sink += crate::sql::value::format_timestamp_ns(*v).len();
        }
    }
    eprintln!(
        "profile ts_format_string_ms={} sink={sink}",
        t0.elapsed().as_millis()
    );
    let t0 = std::time::Instant::now();
    for col in [&a, &b, &c] {
        for v in col.iter().flatten() {
            sink += crate::sql::value::format_float(*v).len();
        }
    }
    eprintln!(
        "profile float3_format_string_ms={} sink={sink}",
        t0.elapsed().as_millis()
    );
    let t0 = std::time::Instant::now();
    for col in [&x, &y] {
        for v in col.iter().flatten() {
            sink += v.to_string().len();
        }
    }
    eprintln!(
        "profile long2_to_string_ms={} sink={sink}",
        t0.elapsed().as_millis()
    );
    for (label, fmt) in [("text", None), ("binary", Some(Format::UnifiedBinary))] {
        let fields = fields_from_result_set(&rs, fmt.as_ref());
        let t0 = std::time::Instant::now();
        for i in 0..n {
            let row =
                encode_row_stream_item(&rs, i, &fields, 6, crate::sql::tz::IntervalStyle::Postgres);
            sink += row.data.len();
        }
        eprintln!(
            "profile encode_row_{label}_ms={} sink={sink}",
            t0.elapsed().as_millis()
        );
        let _ = black_box(sink);
    }
}

// --- Differential tests: new fast encoders vs. the old ones ---
//
// The reference implementations below reproduce the pre-change
// encoding route exactly (`column_value(..).to_text()` for text,
// the explicit match for binary). Every value the wire format
// must preserve -- NULLs, infinities, NaN, negative zero,
// extreme doubles, nanosecond/pre-1970 timestamps -- is compared
// byte-for-byte, plus seeded-random values per type.

fn ref_encode_field_from_column_old(
    buf: &mut BytesMut,
    col: &crate::ResultColumn,
    row_idx: usize,
    field: &FieldInfo,
) {
    let pos = buf.len();
    buf.put_i32(-1);
    let mut is_null = false;
    if field.format() == FieldFormat::Binary {
        match col {
            crate::ResultColumn::Bool(v) => match v.get(row_idx).copied().flatten() {
                Some(b) => buf.put_u8(if b { 1 } else { 0 }),
                None => is_null = true,
            },
            crate::ResultColumn::Short(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => buf.put_i16(x),
                None => is_null = true,
            },
            crate::ResultColumn::Int(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => buf.put_i32(x),
                None => is_null = true,
            },
            crate::ResultColumn::Real(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => buf.put_f32(x),
                None => is_null = true,
            },
            crate::ResultColumn::Long(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => buf.put_i64(x),
                None => is_null = true,
            },
            crate::ResultColumn::Float(v) => match v.get(row_idx).copied().flatten() {
                Some(x) => buf.put_f64(x),
                None => is_null = true,
            },
            crate::ResultColumn::Timestamp(v) => match v.get(row_idx).copied().flatten() {
                Some(ns) => {
                    let us = ns.div_euclid(1_000).saturating_sub(PG_EPOCH_US);
                    buf.put_i64(us);
                }
                None => is_null = true,
            },
            crate::ResultColumn::TimestampTz(v) => match v.get(row_idx).copied().flatten() {
                Some(ns) => {
                    let us = ns.div_euclid(1_000).saturating_sub(PG_EPOCH_US);
                    buf.put_i64(us);
                }
                None => is_null = true,
            },
            crate::ResultColumn::Time(v) => match v.get(row_idx).copied().flatten() {
                Some(ns) => buf.put_i64(ns.div_euclid(1_000)),
                None => is_null = true,
            },
            crate::ResultColumn::Interval(v) => match v.get(row_idx) {
                Some(Some(iv)) => {
                    buf.put_i64(iv.ns.div_euclid(1_000));
                    buf.put_i32(iv.days as i32);
                    buf.put_i32(iv.months as i32);
                }
                _ => is_null = true,
            },
            crate::ResultColumn::Date(v) => match v.get(row_idx).copied().flatten() {
                Some(ns) => buf.put_i32(crate::sql::value::date_to_pg_days(ns)),
                None => is_null = true,
            },
            crate::ResultColumn::Text(_) | crate::ResultColumn::Symbol { .. } => {
                match col.as_text_at(row_idx) {
                    Some(Some(s)) => buf.put_slice(s.as_bytes()),
                    _ => is_null = true,
                }
            }
            crate::ResultColumn::Numeric(v) => match v.get(row_idx) {
                Some(Some(d)) => buf.put_slice(&d.to_pg_binary()),
                _ => is_null = true,
            },
            crate::ResultColumn::Uuid(v) => match v.get(row_idx) {
                Some(Some(u)) => buf.put_slice(u.as_bytes()),
                _ => is_null = true,
            },
        }
    } else if let crate::ResultColumn::Real(v) = col {
        match v.get(row_idx).copied().flatten() {
            Some(x) => buf.put_slice(crate::sql::value::format_real(x).as_bytes()),
            None => is_null = true,
        }
    } else {
        match col.as_text_at(row_idx) {
            Some(Some(s)) => buf.put_slice(s.as_bytes()),
            Some(None) => is_null = true,
            None => match crate::sql::value::column_value(col, row_idx).to_text() {
                Some(text) => buf.put_slice(text.as_bytes()),
                None => is_null = true,
            },
        }
    }
    if !is_null {
        let len = i32::try_from(buf.len() - pos - 4).unwrap_or(i32::MAX);
        if let Some(slot) = buf.get_mut(pos..pos + 4) {
            slot.copy_from_slice(&len.to_be_bytes());
        }
    }
}

fn ref_encode_field_value_old(buf: &mut BytesMut, value: &Value, field: &FieldInfo) {
    let pos = buf.len();
    buf.put_i32(-1);
    let mut is_null = false;
    if field.format() == FieldFormat::Binary {
        match value {
            Value::Null => is_null = true,
            Value::Bool(b) => buf.put_u8(if *b { 1 } else { 0 }),
            Value::Long(v) => buf.put_i64(*v),
            Value::Float(v) => buf.put_f64(*v),
            Value::Text(s) => buf.put_slice(s.as_bytes()),
            Value::Numeric(d) => buf.put_slice(&d.to_pg_binary()),
            Value::Timestamp(ns) | Value::TimestampTz(ns) => {
                let us = ns.div_euclid(1_000).saturating_sub(PG_EPOCH_US);
                buf.put_i64(us);
            }
            Value::Time(ns) => buf.put_i64(ns.div_euclid(1_000)),
            Value::Interval(iv) => {
                buf.put_i64(iv.ns.div_euclid(1_000));
                buf.put_i32(iv.days as i32);
                buf.put_i32(iv.months as i32);
            }
            Value::Date(ns) => buf.put_i32(crate::sql::value::date_to_pg_days(*ns)),
            Value::Uuid(u) => buf.put_slice(u.as_bytes()),
        }
    } else {
        match value.to_text() {
            Some(text) => buf.put_slice(text.as_bytes()),
            None => is_null = true,
        }
    }
    if !is_null {
        let len = i32::try_from(buf.len() - pos - 4).unwrap_or(i32::MAX);
        if let Some(slot) = buf.get_mut(pos..pos + 4) {
            slot.copy_from_slice(&len.to_be_bytes());
        }
    }
}

/// Deterministic xorshift64* PRNG for seeded random test values.
struct TestRng(u64);
impl TestRng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
}

#[test]
fn encode_from_column_matches_old_encoding_edges_and_random() {
    let mut rng = TestRng(0x1234_5678_9abc_def0);
    let edge_longs: Vec<Option<i64>> = [
        None,
        Some(0),
        Some(1),
        Some(-1),
        Some(i64::MAX),
        Some(i64::MIN),
        Some(9),
        Some(10),
        Some(99),
        Some(100),
        Some(-100),
        Some(1_234_567_890_123_456_789),
        Some(-9_000_000_000_000_000_000),
    ]
    .into_iter()
    .chain((0..2048).map(|_| Some(rng.next_u64() as i64)))
    .collect();
    let edge_floats: Vec<Option<f64>> = [
        None,
        Some(0.0),
        Some(-0.0),
        Some(1.0),
        Some(-1.0),
        Some(10.0),
        Some(f64::MAX),
        Some(f64::MIN_POSITIVE),
        Some(5e-324),
        Some(-5e-324),
        Some(1e-300),
        Some(1e308),
        Some(-1e308),
        Some(f64::INFINITY),
        Some(f64::NEG_INFINITY),
        Some(f64::NAN),
        Some(std::f64::consts::PI),
        Some(2.5),
        Some(-2.5),
        Some(100.0),
        Some(1e15),
        Some(1e16),
        Some(1e20),
        Some(1e21),
        Some(1e-5),
        Some(0.00001),
        Some(123_456_789.0 + 0.123_456_789),
    ]
    .into_iter()
    .chain((0..4096).map(|_| Some(f64::from_bits(rng.next_u64()))))
    .collect();
    let base_ns: i64 = 1_767_225_600_000_000_000;
    let edge_ts: Vec<Option<i64>> = [
        None,
        Some(0),
        Some(1),
        Some(-1),
        Some(999),
        Some(1_000),
        Some(-1_000),
        Some(999_999),
        Some(1_000_000),
        Some(-1_000_000),
        Some(-1_000_000_000),
        Some(123_456_789_123_456_789),
        Some(base_ns + 123_456_789),
        Some(base_ns - 1),
        Some(-62_000_000_000_000_000), // ~1968
        Some(i64::MIN),
        Some(i64::MIN + 1),
        Some(i64::MAX),
        Some(i64::MAX - 1),
        Some(946_684_800_000_000_000), // PG epoch 2000-01-01
    ]
    .into_iter()
    .chain((0..2048).map(|_| {
        Some((rng.next_u64() % 9_000_000_000_000_000_000) as i64 - 4_500_000_000_000_000_000)
    }))
    .collect();
    let snap = crate::sql::catalog::SymSnapshot::from_list(vec![
        "AAA".to_string(),
        "S0001".to_string(),
        "héllo".to_string(),
        String::new(),
    ]);
    let columns: Vec<(&str, crate::ResultColumn)> = vec![
        (
            "bool",
            crate::ResultColumn::Bool(vec![None, Some(true), Some(false), Some(true), Some(false)]),
        ),
        ("long", crate::ResultColumn::Long(edge_longs)),
        (
            "short",
            crate::ResultColumn::Short(
                [
                    None,
                    Some(0),
                    Some(1),
                    Some(-1),
                    Some(i16::MAX),
                    Some(i16::MIN),
                ]
                .into_iter()
                .chain((0..512).map(|_| Some(rng.next_u64() as i16)))
                .collect(),
            ),
        ),
        (
            "int",
            crate::ResultColumn::Int(
                [
                    None,
                    Some(0),
                    Some(1),
                    Some(-1),
                    Some(i32::MAX),
                    Some(i32::MIN),
                ]
                .into_iter()
                .chain((0..512).map(|_| Some(rng.next_u64() as i32)))
                .collect(),
            ),
        ),
        (
            "real",
            crate::ResultColumn::Real(
                [
                    None,
                    Some(0.0),
                    Some(-0.0),
                    Some(0.1),
                    Some(f32::MAX),
                    Some(f32::MIN_POSITIVE),
                    Some(1e-45),
                    Some(f32::INFINITY),
                    Some(f32::NEG_INFINITY),
                    Some(f32::NAN),
                ]
                .into_iter()
                .chain((0..2048).map(|_| Some(f32::from_bits(rng.next_u64() as u32))))
                .collect(),
            ),
        ),
        ("float", crate::ResultColumn::Float(edge_floats)),
        ("timestamp", crate::ResultColumn::Timestamp(edge_ts)),
        (
            "text",
            crate::ResultColumn::Text(vec![
                None,
                Some(String::new()),
                Some("a".to_string()),
                Some("héllo wörld".to_string()),
                Some("x".repeat(10_000)),
                Some("0".to_string()),
                Some("2026-01-01 00:00:00".to_string()),
            ]),
        ),
        (
            "symbol",
            crate::ResultColumn::from_symbol_ids(
                vec![
                    Some(0),
                    Some(1),
                    Some(2),
                    Some(3),
                    None,
                    Some(4),
                    Some(u32::MAX),
                ],
                &snap,
            ),
        ),
    ];
    for (kind, col) in &columns {
        for fmt in [None, Some(Format::UnifiedBinary)] {
            let rs = ResultSet {
                column_names: vec!["c".to_string()],
                columns: vec![col.clone()],
                column_types: Vec::new(),
                column_oids: Vec::new(),
            };
            let fields = fields_from_result_set(&rs, fmt.as_ref());
            for i in 0..col.len() {
                let mut new_buf = BytesMut::new();
                encode_field_from_column(
                    &mut new_buf,
                    col,
                    i,
                    &fields[0],
                    6,
                    crate::sql::tz::Zone::utc(),
                    crate::sql::tz::IntervalStyle::Postgres,
                );
                let mut old_buf = BytesMut::new();
                ref_encode_field_from_column_old(&mut old_buf, col, i, &fields[0]);
                assert_eq!(
                    new_buf.as_ref(),
                    old_buf.as_ref(),
                    "{kind} format={fmt:?} row={i}"
                );
            }
        }
    }
}

#[test]
fn encode_value_matches_old_encoding_edges_and_random() {
    let mut rng = TestRng(0xdead_beef_cafe_f00d);
    let mut values: Vec<Value> = vec![
        Value::Null,
        Value::Bool(true),
        Value::Bool(false),
        Value::Long(0),
        Value::Long(i64::MIN),
        Value::Long(i64::MAX),
        Value::Float(0.0),
        Value::Float(-0.0),
        Value::Float(f64::NAN),
        Value::Float(f64::INFINITY),
        Value::Float(f64::NEG_INFINITY),
        Value::Float(f64::MAX),
        Value::Float(5e-324),
        Value::Float(1e-300),
        Value::Text(String::new()),
        Value::Text("héllo".to_string()),
        Value::Text("y".repeat(5000)),
        Value::Timestamp(0),
        Value::Timestamp(-1),
        Value::Timestamp(-62_000_000_000_000_000),
        Value::Timestamp(i64::MIN),
        Value::Timestamp(i64::MAX),
        Value::Timestamp(1_767_225_600_123_456_789),
    ];
    for _ in 0..2048 {
        values.push(Value::Long(rng.next_u64() as i64));
        values.push(Value::Float(f64::from_bits(rng.next_u64())));
        values.push(Value::Timestamp(
            (rng.next_u64() % 9_000_000_000_000_000_000) as i64 - 4_500_000_000_000_000_000,
        ));
    }
    for format in [FieldFormat::Text, FieldFormat::Binary] {
        let field = FieldInfo::new("c".to_string(), None, None, Type::TEXT, format);
        for (i, v) in values.iter().enumerate() {
            let mut new_buf = BytesMut::new();
            encode_field(
                &mut new_buf,
                v,
                &field,
                6,
                crate::sql::tz::Zone::utc(),
                crate::sql::tz::IntervalStyle::Postgres,
            );
            let mut old_buf = BytesMut::new();
            ref_encode_field_value_old(&mut old_buf, v, &field);
            assert_eq!(
                new_buf.as_ref(),
                old_buf.as_ref(),
                "value {i} format={format:?}"
            );
        }
    }
}

#[test]
fn date_wire_formats_match_postgres() {
    let ns = crate::sql::value::parse_date_ns("2024-01-01").expect("date");
    // PostgreSQL binary DATE: signed 32-bit days since 2000-01-01;
    // 2024-01-01 is day 8766 (independent `datetime.date` calculation).
    for format in [FieldFormat::Text, FieldFormat::Binary] {
        let field = FieldInfo::new("d".to_string(), None, None, Type::DATE, format);
        let mut buf = BytesMut::new();
        encode_field(
            &mut buf,
            &Value::Date(ns),
            &field,
            6,
            crate::sql::tz::Zone::utc(),
            crate::sql::tz::IntervalStyle::Postgres,
        );
        let len = i32::from_be_bytes(buf[0..4].try_into().unwrap());
        let payload = &buf[4..];
        if format == FieldFormat::Binary {
            assert_eq!(payload, &8_766i32.to_be_bytes());
        } else {
            assert_eq!(payload, b"2024-01-01");
        }
        assert_eq!(len as usize, payload.len());
    }
    // Describe (both simple and extended) reports DATE / typlen 4.
    assert_eq!(pg_type_of(SqlType::Date), Type::DATE);
    assert_eq!(pg_type_size(SqlType::Date), 4);
    // Bind decoding of a binary date parameter round-trips to midnight.
    match decode_binary(1082, &8_766i32.to_be_bytes()) {
        Ok(Value::Date(v)) => assert_eq!(v, ns),
        other => panic!("unexpected decode: {other:?}"),
    }
}

#[test]
fn json_and_array_result_oids_on_the_wire() {
    // RowDescription carries PostgreSQL's exact OIDs so drivers decode
    // json/jsonb as objects and arrays as lists rather than plain text.
    assert_eq!(pg_type_of(SqlType::Json).oid(), 114); // json
    assert_eq!(pg_type_of(SqlType::Jsonb).oid(), 3802); // jsonb
    assert_eq!(pg_type_of(SqlType::Array(1016)).oid(), 1016); // _int8
    assert_eq!(pg_type_of(SqlType::Array(1009)).oid(), 1009); // _text
    assert_eq!(pg_type_of(SqlType::Array(1007)).oid(), 1007); // _int4
                                                              // All variable-width: typlen -1 in RowDescription.
    for ty in [
        SqlType::Json,
        SqlType::Jsonb,
        SqlType::Array(1016),
        SqlType::Array(1009),
    ] {
        assert_eq!(pg_type_size(ty), -1);
    }
    // Unknown array element OIDs fall back to the text array type, never
    // an invented OID.
    assert_eq!(pg_type_of(SqlType::Array(u32::MAX)), Type::TEXT_ARRAY);
}

#[test]
fn binary_jsonb_and_int2_array_wire_bytes() {
    let mut b = BytesMut::new();
    assert!(encode_binary_text_value(&mut b, "{\"a\":1}", 3802));
    assert_eq!(&b[..], b"\x01{\"a\":1}");
    let mut b = BytesMut::new();
    assert!(encode_binary_text_value(&mut b, "{1,NULL,3}", 1005));
    let mut exp = BytesMut::new();
    exp.put_i32(1); // ndim
    exp.put_i32(1); // hasnull
    exp.put_u32(21); // elem type int2
    exp.put_i32(3); // dim length
    exp.put_i32(1); // lower bound
    exp.put_i32(2);
    exp.put_i16(1);
    exp.put_i32(-1); // NULL element
    exp.put_i32(2);
    exp.put_i16(3);
    assert_eq!(&b[..], &exp[..]);
    // Empty array: ndim 0 header only.
    let mut b = BytesMut::new();
    assert!(encode_binary_text_value(&mut b, "{}", 1005));
    let mut exp = BytesMut::new();
    exp.put_i32(0);
    exp.put_i32(0);
    exp.put_u32(21);
    assert_eq!(&b[..], &exp[..]);
    // Unsupported element type is refused (no malformed bytes).
    let mut b = BytesMut::new();
    assert!(!encode_binary_text_value(&mut b, "{abc}", 1041));
    assert!(b.is_empty());
}

#[test]
fn jsonb_and_array_fields_honour_binary_requests() {
    // jsonb and PostgreSQL arrays have real binary encodings that this
    // engine does not produce: the cells hold text-format bytes. If a
    // client asks for binary format, the field must be reported (and
    // encoded) as text so its text loader decodes it, rather than
    // mislabelling text bytes as binary (which fails to decode).
    let rs = ResultSet {
        column_names: vec![
            "j".to_string(),
            "b".to_string(),
            "a".to_string(),
            "n".to_string(),
        ],
        columns: vec![
            crate::ResultColumn::Text(vec![Some("1".to_string())]),
            crate::ResultColumn::Text(vec![Some("2".to_string())]),
            crate::ResultColumn::Text(vec![Some("{1,2}".to_string())]),
            crate::ResultColumn::Long(vec![Some(7)]),
        ],
        column_types: vec![
            SqlType::Json,
            SqlType::Jsonb,
            SqlType::Array(1016),
            SqlType::Long,
        ],
        column_oids: Vec::new(),
    };
    let fields = fields_from_result_set(&rs, Some(&Format::UnifiedBinary));
    assert_eq!(fields[0].format(), FieldFormat::Binary); // json binary == raw text
    assert_eq!(fields[1].format(), FieldFormat::Binary); // jsonb: 0x01 + text (M1)
    assert_eq!(fields[2].format(), FieldFormat::Binary); // int8[] binary layout (H6)
    assert_eq!(fields[3].format(), FieldFormat::Binary); // control
                                                         // And text mode is unchanged for every field.
    let fields = fields_from_result_set(&rs, None);
    for field in &fields {
        assert_eq!(field.format(), FieldFormat::Text);
    }
}

#[test]
fn binary_array_encoding_matches_pg_layout() {
    // H6: binary-format array results must be real PG binary
    // arrays (ndims, has-nulls flag, element OID, dims+lower
    // bounds, per-element length+bytes), not array-literal text
    // bytes. Layout verified against PG 18.7 raw wire bytes.
    fn encode(oid: u32, text: &str) -> Vec<u8> {
        let rs = ResultSet {
            column_names: vec!["a".to_string()],
            columns: vec![crate::ResultColumn::Text(vec![Some(text.to_string())])],
            column_types: vec![SqlType::Array(oid)],
            column_oids: Vec::new(),
        };
        let fields = fields_from_result_set(&rs, Some(&Format::UnifiedBinary));
        assert_eq!(fields[0].format(), FieldFormat::Binary, "oid {oid}");
        let mut buf = BytesMut::new();
        encode_field_from_column(
            &mut buf,
            &rs.columns[0],
            0,
            &fields[0],
            6,
            crate::sql::tz::Zone::utc(),
            crate::sql::tz::IntervalStyle::Postgres,
        );
        // Strip the per-field length prefix.
        let _ = buf.split_to(4);
        buf.to_vec()
    }
    fn hdr(out: &mut Vec<u8>, vals: &[i32]) {
        for v in vals {
            out.extend_from_slice(&v.to_be_bytes());
        }
    }
    // int4[] {1,-2,NULL}
    let mut exp = Vec::new();
    hdr(&mut exp, &[1, 1, 23, 3, 1, 4, 1, 4, -2, -1]);
    assert_eq!(encode(1007, "{1,-2,NULL}"), exp);
    // int4[][] {{1,2},{3,4}}
    let mut exp = Vec::new();
    hdr(&mut exp, &[2, 0, 23, 2, 1, 2, 1]);
    for v in [1, 2, 3, 4] {
        hdr(&mut exp, &[4, v]);
    }
    assert_eq!(encode(1007, "{{1,2},{3,4}}"), exp);
    // Empty int4[]: ndim 0 + element OID only.
    let mut exp = Vec::new();
    hdr(&mut exp, &[0, 0, 23]);
    assert_eq!(encode(1007, "{}"), exp);
    // text[] {"a,b",NULL,c}
    let mut exp = Vec::new();
    hdr(&mut exp, &[1, 1, 25, 3, 1, 3]);
    exp.extend_from_slice(b"a,b");
    hdr(&mut exp, &[-1, 1]);
    exp.push(b'c');
    assert_eq!(encode(1009, "{\"a,b\",NULL,c}"), exp);
    // float8[] {1.5,Infinity}
    let mut exp = Vec::new();
    hdr(&mut exp, &[1, 0, 701, 2, 1, 8]);
    exp.extend_from_slice(&1.5f64.to_be_bytes());
    hdr(&mut exp, &[8]);
    exp.extend_from_slice(&f64::INFINITY.to_be_bytes());
    assert_eq!(encode(1022, "{1.5,Infinity}"), exp);
    // bigint[] (1016)
    let mut exp = Vec::new();
    hdr(&mut exp, &[1, 0, 20, 1, 1, 8]);
    exp.extend_from_slice(&(-5i64).to_be_bytes());
    assert_eq!(encode(1016, "{-5}"), exp);
    // jsonb[] (3807) has no binary encoder here: stays text.
    let rs = ResultSet {
        column_names: vec!["a".to_string()],
        columns: vec![crate::ResultColumn::Text(vec![Some("{}".to_string())])],
        column_types: vec![SqlType::Array(3807)],
        column_oids: Vec::new(),
    };
    let fields = fields_from_result_set(&rs, Some(&Format::UnifiedBinary));
    assert_eq!(fields[0].format(), FieldFormat::Text);
}

#[tokio::test]
async fn row_batch_stream_matches_sequential_and_resumes() {
    // 5000 rows: crosses the 4096 batch boundary and the parallel
    // threshold, with NULLs and edge float/timestamp values mixed in.
    let n = 5000usize;
    let mut ts = Vec::with_capacity(n);
    let mut sym = Vec::with_capacity(n);
    let mut a = Vec::with_capacity(n);
    let mut x = Vec::with_capacity(n);
    for i in 0..n as i64 {
        ts.push(if i % 997 == 0 {
            None
        } else {
            Some(1_767_225_600_000_000_000 + i * 1_000_000 + (i % 1000))
        });
        sym.push(Some(format!("S{:04}", i % 5000)));
        a.push(match i % 5 {
            0 => None,
            1 => Some(f64::INFINITY),
            2 => Some(-0.0),
            3 => Some(f64::NAN),
            _ => Some(i as f64 / 7.0),
        });
        x.push(if i % 991 == 0 { None } else { Some(i * -3) });
    }
    let mk_rs = || ResultSet {
        column_names: ["ts", "sym", "a", "x"]
            .iter()
            .map(|s| s.to_string())
            .collect(),
        columns: vec![
            crate::ResultColumn::Timestamp(ts.clone()),
            crate::ResultColumn::Text(sym.clone()),
            crate::ResultColumn::Float(a.clone()),
            crate::ResultColumn::Long(x.clone()),
        ],
        column_types: Vec::new(),
        column_oids: Vec::new(),
    };
    for fmt in [None, Some(Format::UnifiedBinary)] {
        let rs = mk_rs();
        let fields = fields_from_result_set(&rs, fmt.as_ref());
        let expected: Vec<BytesMut> = (0..n)
            .map(|i| {
                encode_row_stream_item(&rs, i, &fields, 6, crate::sql::tz::IntervalStyle::Postgres)
                    .data
            })
            .collect();
        let mut stream = Box::pin(row_stream(
            rs,
            fields,
            6,
            crate::sql::tz::Zone::utc(),
            crate::sql::tz::IntervalStyle::Postgres,
        ));
        let mut expected_iter = expected.iter().enumerate();
        // Partial fetch (portal suspension): first 7 rows, then resume.
        for _ in 0..7 {
            let (i, exp) = expected_iter.next().expect("expected row");
            let row = stream.next().await.expect("row present").expect("row ok");
            assert_eq!(&row.data, exp, "format={fmt:?} row={i}");
        }
        for (i, exp) in expected_iter {
            let row = stream.next().await.expect("row present").expect("row ok");
            assert_eq!(&row.data, exp, "format={fmt:?} row={i}");
        }
        assert!(stream.next().await.is_none(), "format={fmt:?} stream ends");
    }
    // Empty result: stream is immediately done.
    let rs = ResultSet {
        column_names: vec!["c".to_string()],
        columns: vec![crate::ResultColumn::Long(Vec::new())],
        column_types: Vec::new(),
        column_oids: Vec::new(),
    };
    let fields = fields_from_result_set(&rs, None);
    let mut stream = Box::pin(row_stream(
        rs,
        fields,
        6,
        crate::sql::tz::Zone::utc(),
        crate::sql::tz::IntervalStyle::Postgres,
    ));
    assert!(stream.next().await.is_none());
}
