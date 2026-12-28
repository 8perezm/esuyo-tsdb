//! M-3/M-4 regressions:
//!
//! * SCRAM: an unknown user must run the identical SASL message
//!   sequence as a real user with a wrong password (mock challenge),
//!   ending in the same `28P01` - before the fix the unknown user
//!   was refused before any challenge and ~8x faster.
//! * Gateway: an unknown role returns the same `28P01` text as a
//!   wrong password (was `28000 role "..." does not exist`).
//! * Throttling: after the failure threshold, further attempts from
//!   the same source are delayed (exponential backoff); measured
//!   here as wall-clock on the 6th consecutive wrong-password try.

use std::sync::Arc;
use std::time::{Duration, Instant};

use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig};
use esuyo_tsdb::Engine;

async fn start_pg(
    auth: AuthMode,
    password: Option<&str>,
) -> (esuyo_tsdb::pg::ServerHandle, std::net::SocketAddr) {
    let engine = Arc::new(Engine::in_memory());
    let cfg = PgConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        user: "esuyo".to_string(),
        password: password.map(|s| s.to_string()),
        auth,
        ..PgConfig::default()
    };
    let server = pg_start(engine, cfg).await.expect("pg server");
    let addr = server.local_addr();
    (server, addr)
}

// ---------------------------------------------------------------------
// Raw SCRAM exchange
// ---------------------------------------------------------------------

struct RawMsg {
    ty: u8,
    body: Vec<u8>,
}

async fn read_msg(stream: &mut tokio::net::TcpStream) -> RawMsg {
    use tokio::io::AsyncReadExt;
    let mut head = [0u8; 5];
    tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut head))
        .await
        .expect("read timeout")
        .expect("read head");
    let len = i32::from_be_bytes(head[1..5].try_into().unwrap()) as usize;
    let mut body = vec![0u8; len - 4];
    stream.read_exact(&mut body).await.expect("read body");
    RawMsg { ty: head[0], body }
}

fn auth_code(body: &[u8]) -> i32 {
    i32::from_be_bytes(body[0..4].try_into().unwrap())
}

fn error_fields(body: &[u8]) -> (String, String) {
    let mut code = String::new();
    let mut message = String::new();
    let mut pos = 0;
    while pos < body.len() && body[pos] != 0 {
        let field = body[pos];
        let start = pos + 1;
        let end = body[start..]
            .iter()
            .position(|b| *b == 0)
            .map(|p| start + p)
            .unwrap_or(body.len());
        let text = String::from_utf8_lossy(&body[start..end]).to_string();
        match field {
            b'C' => code = text,
            b'M' => message = text,
            _ => {}
        }
        pos = end + 1;
    }
    (code, message)
}

fn hmac256(key: &[u8], parts: &[&[u8]]) -> Vec<u8> {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;
    type HmacSha256 = Hmac<Sha256>;
    let mut mac = HmacSha256::new_from_slice(key).expect("hmac accepts any key length");
    for p in parts {
        mac.update(p);
    }
    mac.finalize().into_bytes().to_vec()
}

fn pbkdf2_sha256(password: &[u8], salt: &[u8], iterations: u32) -> Vec<u8> {
    let mut block = salt.to_vec();
    block.extend_from_slice(&1u32.to_be_bytes());
    let mut u = hmac256(password, &[&block]);
    let mut out = u.clone();
    for _ in 1..iterations {
        u = hmac256(password, &[&u]);
        for (o, x) in out.iter_mut().zip(&u) {
            *o ^= x;
        }
    }
    out
}

fn scram_client_proof(password: &str, salt: &[u8], iterations: u32, auth_message: &str) -> Vec<u8> {
    use sha2::{Digest, Sha256};
    let salted = pbkdf2_sha256(password.as_bytes(), salt, iterations);
    let client_key = hmac256(&salted, &[b"Client Key"]);
    let stored_key = Sha256::digest(&client_key).to_vec();
    let signature = hmac256(&stored_key, &[auth_message.as_bytes()]);
    client_key
        .iter()
        .zip(&signature)
        .map(|(a, b)| a ^ b)
        .collect()
}

fn b64_decode(s: &str) -> Vec<u8> {
    fn val(c: u8) -> u32 {
        match c {
            b'A'..=b'Z' => (c - b'A') as u32,
            b'a'..=b'z' => (c - b'a' + 26) as u32,
            b'0'..=b'9' => (c - b'0' + 52) as u32,
            b'+' => 62,
            b'/' => 63,
            _ => 0,
        }
    }
    let bytes: Vec<u8> = s.bytes().filter(|b| *b != b'=').collect();
    let mut out = Vec::new();
    for chunk in bytes.chunks(4) {
        let mut acc = 0u32;
        for (i, c) in chunk.iter().enumerate() {
            acc |= val(*c) << (18 - 6 * i);
        }
        let n = chunk.len();
        out.push((acc >> 16) as u8);
        if n > 2 {
            out.push((acc >> 8) as u8);
        }
        if n > 3 {
            out.push(acc as u8);
        }
    }
    out
}

fn b64_encode(data: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let acc = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
        out.push(ALPHABET[(acc >> 18) as usize & 63] as char);
        out.push(ALPHABET[(acc >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            ALPHABET[(acc >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            ALPHABET[acc as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

/// Drive a raw SCRAM exchange that ends in a proof mismatch and
/// return the observed sequence: (saw_sasl, server_first, code, msg).
async fn raw_scram_wrong_proof(
    addr: std::net::SocketAddr,
    user: &str,
) -> (bool, String, String, String) {
    use tokio::io::AsyncWriteExt;
    let mut stream = tokio::net::TcpStream::connect(addr).await.expect("connect");
    // Startup packet: [len][196608][user\0][database\0][\0]
    let mut payload = Vec::new();
    payload.extend_from_slice(&196608i32.to_be_bytes());
    payload.extend_from_slice(b"user\0");
    payload.extend_from_slice(user.as_bytes());
    payload.push(0);
    payload.extend_from_slice(b"database\0esuyo\0\0");
    let mut pkt = Vec::new();
    pkt.extend_from_slice(&((payload.len() + 4) as i32).to_be_bytes());
    pkt.extend_from_slice(&payload);
    stream.write_all(&pkt).await.expect("startup");

    let first = read_msg(&mut stream).await;
    assert_eq!(first.ty, b'R', "expected auth request, user={user}");
    let code = auth_code(&first.body);
    if code != 10 {
        // Refused before the challenge (the M-3 bug shape).
        let (c, m) = if first.ty == b'E' {
            error_fields(&first.body)
        } else {
            (String::new(), String::new())
        };
        return (false, String::new(), c, m);
    }
    // SASLInitialResponse: 'p' [len]["SCRAM-SHA-256"\0][i32 len][client-first]
    let client_first = format!("n,,n={user},r=rawhardeningnonce123");
    let mut msg = Vec::new();
    msg.push(b'p');
    let mut body = Vec::new();
    body.extend_from_slice(b"SCRAM-SHA-256\0");
    body.extend_from_slice(&(client_first.len() as i32).to_be_bytes());
    body.extend_from_slice(client_first.as_bytes());
    msg.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    msg.extend_from_slice(&body);
    stream.write_all(&msg).await.expect("sasl initial");

    let second = read_msg(&mut stream).await;
    assert_eq!(second.ty, b'R', "expected SASLContinue");
    assert_eq!(auth_code(&second.body), 11, "expected SASLContinue code");
    let server_first = String::from_utf8_lossy(&second.body[4..]).to_string();

    // Client-final with a genuine SCRAM proof computed for a WRONG
    // password (the exact exchange a real client makes): parse the
    // server-first, derive SaltedPassword via PBKDF2, then
    // ClientProof = ClientKey XOR HMAC(StoredKey, AuthMessage).
    let full_nonce = server_first
        .split(",s=")
        .next()
        .and_then(|head| head.strip_prefix("r="))
        .unwrap_or("rawhardeningnonce123")
        .to_string();
    let salt_b64 = server_first
        .split(",s=")
        .nth(1)
        .and_then(|r| r.split(',').next())
        .unwrap_or_default()
        .to_string();
    let iterations: u32 = server_first
        .split(",i=")
        .nth(1)
        .and_then(|r| r.split(',').next())
        .and_then(|v| v.parse().ok())
        .unwrap_or(4096);
    let salt = b64_decode(&salt_b64);
    let client_first_bare = format!("n={user},r=rawhardeningnonce123");
    let without_proof = format!("c=biws,r={full_nonce}");
    let auth_message = format!("{client_first_bare},{server_first},{without_proof}");
    let proof = scram_client_proof("wrong-password", &salt, iterations, &auth_message);
    let client_final = format!("{without_proof},p={}", b64_encode(&proof));
    let mut msg = Vec::new();
    msg.push(b'p');
    msg.extend_from_slice(&((client_final.len() + 4) as i32).to_be_bytes());
    msg.extend_from_slice(client_final.as_bytes());
    stream.write_all(&msg).await.expect("sasl final");

    let third = read_msg(&mut stream).await;
    assert_eq!(third.ty, b'E', "expected error, user={user}");
    let (code, message) = error_fields(&third.body);
    (true, server_first, code, message)
}

#[tokio::test]
async fn scram_unknown_user_runs_full_mock_challenge() {
    let (_server, addr) = start_pg(AuthMode::Scram, Some("correct-horse-battery")).await;

    let (saw_sasl, server_first, code, message) = raw_scram_wrong_proof(addr, "ghost_user").await;
    assert!(saw_sasl, "unknown user must receive a SASL challenge (M-3)");
    assert!(
        server_first.contains(",s=") && server_first.contains(",i=4096"),
        "mock server-first must carry salt+iterations like a real one: {server_first}"
    );
    assert_eq!(code, "28P01");
    assert_eq!(
        message, "password authentication failed for user \"ghost_user\"",
        "unknown-user error text must match PG's wrong-password text"
    );

    // The mock salt is deterministic per username (PG behaviour):
    // a second connection for the same ghost gets the same salt.
    let (_, server_first2, _, _) = raw_scram_wrong_proof(addr, "ghost_user").await;
    let salt_of = |sf: &str| {
        sf.split(",s=")
            .nth(1)
            .and_then(|r| r.split(',').next())
            .unwrap_or_default()
            .to_string()
    };
    assert_eq!(
        salt_of(&server_first),
        salt_of(&server_first2),
        "mock salt must be deterministic"
    );
    assert_ne!(salt_of(&server_first), salt_of("r=x,s=y,i=4096"));

    // A real user with a wrong proof takes the same path.
    let (saw_sasl_real, server_first_real, code_real, message_real) =
        raw_scram_wrong_proof(addr, "esuyo").await;
    assert!(saw_sasl_real);
    assert!(server_first_real.contains(",i=4096"));
    assert_eq!(code_real, "28P01");
    assert_eq!(
        message_real,
        "password authentication failed for user \"esuyo\""
    );
    // M2-1 salt oracle (limits-batch): the KNOWN user's salt must
    // also be stable across connections. Pre-fix it was re-randomised
    // per connection while the unknown user's mock salt was
    // deterministic, so two connections told known from unknown
    // apart with no password attempt at all. Both must now be
    // stable per username under one per-server secret, with the
    // same iteration count (i=4096 asserted above on both paths).
    let (_, server_first_real2, _, _) = raw_scram_wrong_proof(addr, "esuyo").await;
    assert_eq!(
        salt_of(&server_first_real),
        salt_of(&server_first_real2),
        "known-user salt must be stable across connections (M2-1)"
    );
    // Timing sanity (not a distribution test): both complete the
    // same PBKDF2 work; assert the ghost path is not the old
    // near-instant refusal by checking it took measurable time.
    let t0 = Instant::now();
    let _ = raw_scram_wrong_proof(addr, "ghost_user").await;
    assert!(
        t0.elapsed() >= Duration::from_millis(1),
        "ghost SCRAM must not short-circuit"
    );
}

#[tokio::test]
async fn pg_auth_failures_are_throttled_after_threshold() {
    let (_server, addr) = start_pg(AuthMode::Cleartext, Some("pw123")).await;
    let attempt = |addr: std::net::SocketAddr| async move {
        let dsn = format!(
            "host=127.0.0.1 port={} user=esuyo password=wrong dbname=esuyo",
            addr.port()
        );
        let t0 = Instant::now();
        let res = tokio_postgres::connect(&dsn, tokio_postgres::NoTls).await;
        (t0.elapsed(), res.is_err())
    };
    // Five failures reach the threshold (default 5). Their
    // *failure* is the asserted state; the old `<500ms` upper
    // bounds are gone (#244): elapsed time on a loaded host grows
    // without bound and proves nothing about the throttle, while
    // the decision delays themselves are pinned deterministically
    // (virtual-clock) in `auth_throttle` unit tests. Only the
    // load-safe direction is asserted on the wire: the 6th
    // attempt cannot return *before* its scheduled backoff
    // (1 s base), so `>=500ms` holds on any host speed.
    for i in 0..5 {
        let (_elapsed, failed) = attempt(addr).await;
        assert!(failed, "attempt {i} must fail auth");
    }
    // ...and the next attempt is delayed by the backoff.
    let (elapsed, failed) = attempt(addr).await;
    assert!(failed);
    assert!(
        elapsed >= Duration::from_millis(500),
        "6th attempt must be throttled (backoff), took only {elapsed:?}"
    );
}

#[tokio::test]
async fn pg_correct_password_not_delayed_after_failures() {
    // (B3 regression): only failing attempts pay the
    // throttle delay. Determinism (#244): the old version asserted
    // the correct login took `<900ms` — an upper wall-clock bound
    // that flakes on a loaded host. The replacement is an ordering
    // proof from state: drive the per-IP backoff deep with
    // sequential failures (delays 1s, 2s, 4s), park one more wrong
    // attempt in flight (its ~8s backoff has not elapsed), and
    // require the correct login to *succeed while that parked
    // attempt is still pending* (`wrong_done == false` at the
    // moment the correct login returns). Under the old
    // reserve-before-auth queue the correct login waited behind
    // the parked slot, so `wrong_done` would be set first. The
    // 8 s parked margin (vs the old 900 ms bound) is what makes
    // the ordering load-proof; the backoff schedule itself is
    // pinned deterministically in `auth_throttle` unit tests.
    let (_server, addr) = start_pg(AuthMode::Cleartext, Some("pw123")).await;
    let wrong = |addr: std::net::SocketAddr| async move {
        let dsn = format!(
            "host=127.0.0.1 port={} user=esuyo password=wrong dbname=esuyo",
            addr.port()
        );
        tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .is_err()
    };
    // 5 fast failures (threshold) + delays 1s/2s/4s (fails 6/7/8):
    // the next failure (9th) is parked for ~8s.
    for i in 0..8 {
        assert!(wrong(addr).await, "attempt {i} must fail auth");
    }
    let wrong_done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let parked = {
        let wrong_done = std::sync::Arc::clone(&wrong_done);
        tokio::spawn(async move {
            let failed = wrong(addr).await;
            wrong_done.store(true, std::sync::atomic::Ordering::SeqCst);
            failed
        })
    };
    let dsn = format!(
        "host=127.0.0.1 port={} user=esuyo password=pw123 dbname=esuyo",
        addr.port()
    );
    let (_client, _conn) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
        .await
        .expect("correct password must succeed while a failure is parked");
    assert!(
        !wrong_done.load(std::sync::atomic::Ordering::SeqCst),
        "correct login returned only after the parked wrong attempt completed \
         (reserve-before-auth regression)"
    );
    // The parked attempt still completes as a failure (anti-hang).
    let still_failed = tokio::time::timeout(Duration::from_secs(30), parked)
        .await
        .expect("parked wrong attempt never completed (anti-hang 30s)")
        .expect("parked wrong attempt task panicked");
    assert!(still_failed, "parked wrong attempt must fail auth");
}

#[tokio::test]
async fn gateway_unknown_role_gets_wrong_password_error() {
    // Backend: a trust PG server (the gateway authenticates clients
    // itself and only then would talk to the backend).
    let (_backend, backend_addr) = start_pg(AuthMode::Trust, None).await;

    let cfg = esuyo_tsdb::gateway::GatewayConfig {
        listen: "127.0.0.1:0".parse().unwrap(),
        user: "esuyo".to_string(),
        password: Some("gwpass".to_string()),
        auth: AuthMode::Cleartext,
        nodes: vec![esuyo_tsdb::gateway::NodeSpec {
            pg_addr: backend_addr,
            repl_addr: backend_addr,
        }],
        cluster_secret: None,
        backend_user: "esuyo".to_string(),
        backend_password: None,
        backend_auth: AuthMode::Trust,
        max_lag_records: 1000,
        max_lag_ms: 0,
        poll_interval_ms: 100,
        wait_for_seq_timeout_ms: 600,
        max_connections: 50,
        idle_timeout_secs: 0,
        log_routing: false,
        max_frame_bytes: esuyo_tsdb::gateway::proto::MAX_FRAME_BYTES,
    };
    let gw = esuyo_tsdb::gateway::start(cfg).await.expect("gateway");
    let gw_addr = gw.local_addr();

    // Unknown role: same 28P01 + text as a wrong password (M-3b).
    let dsn = format!(
        "host=127.0.0.1 port={} user=ghost_user password=whatever dbname=esuyo",
        gw_addr.port()
    );
    let err = match tokio_postgres::connect(&dsn, tokio_postgres::NoTls).await {
        Ok(_) => panic!("ghost must not authenticate"),
        Err(e) => e,
    };
    let db = err.as_db_error().expect("db error");
    assert_eq!(db.code().code(), "28P01", "ghost code: {db:?}");
    assert!(
        db.message()
            .contains("password authentication failed for user \"ghost_user\""),
        "ghost message: {}",
        db.message()
    );

    // And the real user with a wrong password looks the same.
    let dsn = format!(
        "host=127.0.0.1 port={} user=esuyo password=wrong dbname=esuyo",
        gw_addr.port()
    );
    let err = match tokio_postgres::connect(&dsn, tokio_postgres::NoTls).await {
        Ok(_) => panic!("wrong password must fail"),
        Err(e) => e,
    };
    let db = err.as_db_error().expect("db error");
    assert_eq!(db.code().code(), "28P01");
    assert!(
        db.message()
            .contains("password authentication failed for user \"esuyo\""),
        "real-user message: {}",
        db.message()
    );

    gw.shutdown().await;
}
