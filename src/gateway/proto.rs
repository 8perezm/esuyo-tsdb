//! PostgreSQL wire framing and auth primitives for the gateway.
//!
//! The gateway is a message-level proxy: frontend messages are read as
//! `[tag u8][len i32 BE][payload]`, relayed verbatim to a backend, and
//! backend messages are streamed back the same way. This module holds
//! the framing, the payload parsers for the few messages the gateway
//! must inspect (Parse/Bind/Describe/Execute/Close, ParameterStatus),
//! and the SCRAM-SHA-256 client + server handshakes plus MD5/cleartext
//! helpers. Everything here is bounds-checked: garbage input yields
//! errors, never panics.

use digest::Digest as _;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Default per-frame size bound (frontend and backend messages).
pub const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
/// SCRAM iteration count for gateway-terminated client auth.
pub const SCRAM_ITERATIONS: u32 = 4096;
/// Maximum SCRAM iteration count accepted from a backend when the
/// gateway acts as SCRAM client (Finding 9). Real servers use far
/// fewer; anything larger is treated as hostile/broken instead of
/// running unbounded PBKDF2 on the session task.
pub const MAX_SCRAM_ITERATIONS: u32 = 600_000;

#[derive(Debug)]
pub enum GwError {
    Io(std::io::Error),
    Closed,
    Protocol(String),
}

impl std::fmt::Display for GwError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            GwError::Io(e) => write!(f, "io error: {e}"),
            GwError::Closed => write!(f, "connection closed"),
            GwError::Protocol(m) => write!(f, "protocol error: {m}"),
        }
    }
}

impl std::error::Error for GwError {}

impl From<std::io::Error> for GwError {
    fn from(e: std::io::Error) -> Self {
        GwError::Io(e)
    }
}

pub type GwResult<T> = Result<T, GwError>;

fn protocol(msg: impl Into<String>) -> GwError {
    GwError::Protocol(msg.into())
}

// ---------------------------------------------------------------------
// Framing
// ---------------------------------------------------------------------

/// Read one framed message. `Ok(None)` = clean EOF at a frame boundary
/// (zero bytes read), `Err(Closed)` = EOF mid-frame,
/// `Err(Protocol)` = absurd length. Reading the tag byte separately
/// is what distinguishes a clean close from a truncated frame.
/// Process-wide in-flight declared frame bytes (M-5): a peer that
/// declares a 64 MiB frame and stalls must not multiply that by the
/// connection count. Charged by declared length at header time,
/// released when the read finishes (successfully or not). Sized by
/// `ESUYO_FRAME_MEMORY_BUDGET_BYTES` (default 256 MiB, 0 = off).
static FRAME_INFLIGHT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

fn frame_memory_budget() -> usize {
    static BUDGET: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *BUDGET.get_or_init(|| {
        std::env::var("ESUYO_FRAME_MEMORY_BUDGET_BYTES")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .unwrap_or(256 * 1024 * 1024)
    })
}

/// Per-frame read deadline (B1): once a header declares a body, the
/// body must complete within this long or the read fails and the
/// caller closes the connection. Time between frames is NOT timed
/// (idle pooled connections stay open). `ESUYO_FRAME_READ_TIMEOUT_SECS`,
/// default 30 s, 0 = off. Same knob as the PG and replication readers.
pub fn frame_read_timeout() -> std::time::Duration {
    static TIMEOUT: std::sync::OnceLock<std::time::Duration> = std::sync::OnceLock::new();
    *TIMEOUT.get_or_init(|| std::time::Duration::from_secs(frame_read_timeout_secs_from_env()))
}

/// Uncached env lookup for the default above. Binaries that layer a
/// CLI flag over the env var must use this for their default: calling
/// [`frame_read_timeout`] during argument parsing would cache the
/// env-derived value in the `OnceLock` before the CLI value is
/// published back into the env var, silently discarding the flag.
pub fn frame_read_timeout_secs_from_env() -> u64 {
    std::env::var("ESUYO_FRAME_READ_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(30)
}

/// Small frames may use the full budget; large frames may not use
/// the last 1/16 (B1 reserve, matching the PG port).
fn frame_budget_limit(max: usize, n: usize) -> usize {
    if max == 0 {
        return usize::MAX;
    }
    let reserve = (max / 16).min(4 * 1024 * 1024);
    if n <= 64 * 1024 {
        max
    } else {
        max - reserve
    }
}

/// Per-connection cap (B1): reads on one connection are sequential,
/// so capping a single frame's charge at a quarter of the budget
/// (at least 1 MiB) caps the connection's in-flight charge.
fn per_connection_frame_cap(max: usize) -> usize {
    if max == 0 {
        usize::MAX
    } else {
        (max / 4).max(max.min(1024 * 1024))
    }
}

struct InflightCharge(usize);

impl InflightCharge {
    fn new(n: usize) -> Option<Self> {
        let max = frame_memory_budget();
        if max == 0 || n == 0 {
            return Some(InflightCharge(0));
        }
        if n > per_connection_frame_cap(max) {
            return None;
        }
        let limit = frame_budget_limit(max, n);
        use std::sync::atomic::Ordering;
        let mut cur = FRAME_INFLIGHT.load(Ordering::SeqCst);
        loop {
            let next = cur.checked_add(n)?;
            if next > limit {
                return None;
            }
            match FRAME_INFLIGHT.compare_exchange(cur, next, Ordering::SeqCst, Ordering::SeqCst) {
                Ok(_) => return Some(InflightCharge(n)),
                Err(actual) => cur = actual,
            }
        }
    }
}

impl Drop for InflightCharge {
    fn drop(&mut self) {
        if self.0 > 0 {
            FRAME_INFLIGHT.fetch_sub(self.0, std::sync::atomic::Ordering::SeqCst);
        }
    }
}

pub async fn read_frame<R>(reader: &mut R, max_len: usize) -> GwResult<Option<(u8, Vec<u8>)>>
where
    R: tokio::io::AsyncRead + Unpin,
{
    read_frame_with_timeout(reader, max_len, frame_read_timeout()).await
}

/// [`read_frame`] with an explicit per-frame read deadline (B1):
/// the deadline starts once the length header is in and is not
/// extended by arriving chunks, so a declared-but-stalled (or
/// slow-dripping) frame fails instead of holding its budget charge
/// and connection task forever. `timeout == 0` disables.
pub async fn read_frame_with_timeout<R>(
    reader: &mut R,
    max_len: usize,
    timeout: std::time::Duration,
) -> GwResult<Option<(u8, Vec<u8>)>>
where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut first = [0u8; 1];
    match reader.read_exact(&mut first).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(GwError::Io(e)),
    }
    let mut len_buf = [0u8; 4];
    reader.read_exact(&mut len_buf).await.map_err(|e| {
        if e.kind() == std::io::ErrorKind::UnexpectedEof {
            GwError::Closed
        } else {
            GwError::Io(e)
        }
    })?;
    let len = i32::from_be_bytes(len_buf);
    if len < 4 || (len as usize) > max_len {
        return Err(protocol(format!(
            "frame length {len} outside 4..={max_len}"
        )));
    }
    let payload_len = (len - 4) as usize;
    // M-5: never pre-allocate the declared length. The initial
    // reservation is capped at 64 KiB and the buffer grows only as
    // bytes actually arrive, so a declared-but-stalled 64 MiB frame
    // pins one small chunk, not 64 MiB. The declared length is
    // charged against the process-wide in-flight budget instead
    // (see `InflightCharge`).
    let _charge = InflightCharge::new(payload_len).ok_or_else(|| {
        protocol(format!(
            "frame length {len} exceeds the in-flight frame memory budget"
        ))
    })?;
    let mut payload = Vec::with_capacity(payload_len.min(64 * 1024));
    let mut chunk = [0u8; 8192];
    let mut remaining = payload_len;
    // B1: fixed deadline from declaration; arriving chunks do not
    // extend it.
    let deadline = (!timeout.is_zero()).then(|| tokio::time::Instant::now() + timeout);
    while remaining > 0 {
        let want = remaining.min(chunk.len());
        let read = reader.read_exact(&mut chunk[..want]);
        let res = match deadline {
            Some(d) => match tokio::time::timeout_at(d, read).await {
                Ok(r) => r,
                Err(_) => {
                    return Err(protocol(format!(
                        "frame body read timed out after {timeout:?} (declared {payload_len} bytes)"
                    )))
                }
            },
            None => read.await,
        };
        res.map_err(|e| {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                GwError::Closed
            } else {
                GwError::Io(e)
            }
        })?;
        payload.extend_from_slice(&chunk[..want]);
        remaining -= want;
    }
    Ok(Some((first[0], payload)))
}

pub fn frame_bytes(tag: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + 5);
    append_frame(&mut out, tag, payload);
    out
}

/// Append one framed message to `out` without allocating (hot relay path).
pub fn append_frame(out: &mut Vec<u8>, tag: u8, payload: &[u8]) {
    let len = (payload.len() + 4) as i32;
    out.push(tag);
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(payload);
}

pub async fn write_frame<W>(writer: &mut W, tag: u8, payload: &[u8]) -> GwResult<()>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    writer
        .write_all(&frame_bytes(tag, payload))
        .await
        .map_err(GwError::Io)?;
    writer.flush().await.map_err(GwError::Io)
}

pub async fn write_raw<W>(writer: &mut W, bytes: &[u8]) -> GwResult<()>
where
    W: tokio::io::AsyncWrite + Unpin,
{
    writer.write_all(bytes).await.map_err(GwError::Io)?;
    writer.flush().await.map_err(GwError::Io)
}

// ---------------------------------------------------------------------
// Payload cursor helpers
// ---------------------------------------------------------------------

pub fn read_cstr(payload: &[u8], pos: &mut usize) -> Option<String> {
    let start = *pos;
    let mut i = start;
    while i < payload.len() {
        if payload[i] == 0 {
            let s = String::from_utf8_lossy(&payload[start..i]).into_owned();
            *pos = i + 1;
            return Some(s);
        }
        i += 1;
    }
    None
}

pub fn cstr_bytes(s: &str) -> Vec<u8> {
    let mut out = s.as_bytes().to_vec();
    out.push(0);
    out
}

pub fn read_i16(payload: &[u8], pos: &mut usize) -> Option<i16> {
    if payload.len().saturating_sub(*pos) < 2 {
        return None;
    }
    let v = i16::from_be_bytes([payload[*pos], payload[*pos + 1]]);
    *pos += 2;
    Some(v)
}

pub fn read_i32(payload: &[u8], pos: &mut usize) -> Option<i32> {
    if payload.len().saturating_sub(*pos) < 4 {
        return None;
    }
    let v = i32::from_be_bytes([
        payload[*pos],
        payload[*pos + 1],
        payload[*pos + 2],
        payload[*pos + 3],
    ]);
    *pos += 4;
    Some(v)
}

/// Parse a simple Query payload (`'Q'`) into its SQL string.
pub fn parse_query(payload: &[u8]) -> Option<String> {
    let mut pos = 0;
    read_cstr(payload, &mut pos)
}

/// Parse message (`'P'`): statement name, query, param type OIDs.
pub fn parse_parse(payload: &[u8]) -> Option<(String, String)> {
    let mut pos = 0;
    let name = read_cstr(payload, &mut pos)?;
    let query = read_cstr(payload, &mut pos)?;
    Some((name, query))
}

/// Bind message (`'B'`): portal name, statement name.
pub fn parse_bind(payload: &[u8]) -> Option<(String, String)> {
    let mut pos = 0;
    let portal = read_cstr(payload, &mut pos)?;
    let statement = read_cstr(payload, &mut pos)?;
    Some((portal, statement))
}

/// Describe message (`'D'`): kind byte (`'S'`/`'P'`), name.
pub fn parse_describe(payload: &[u8]) -> Option<(u8, String)> {
    if payload.is_empty() {
        return None;
    }
    let kind = payload[0];
    let mut pos = 1;
    let name = read_cstr(payload, &mut pos)?;
    Some((kind, name))
}

/// Execute message (`'E'`): portal name, max rows.
pub fn parse_execute(payload: &[u8]) -> Option<(String, i32)> {
    let mut pos = 0;
    let portal = read_cstr(payload, &mut pos)?;
    let max_rows = read_i32(payload, &mut pos).unwrap_or(0);
    Some((portal, max_rows))
}

/// Close message (`'C'`): kind (`'S'`/`'P'`), name.
pub fn parse_close(payload: &[u8]) -> Option<(u8, String)> {
    parse_describe(payload)
}

/// ParameterStatus payload (`'S'`): name, value.
pub fn parse_parameter_status(payload: &[u8]) -> Option<(String, String)> {
    let mut pos = 0;
    let name = read_cstr(payload, &mut pos)?;
    let value = read_cstr(payload, &mut pos)?;
    Some((name, value))
}

/// ErrorResponse payload (`'E'`): SQLSTATE from the `'C'` field
/// (sequence of field-code byte + NUL-terminated string, 0-ended).
pub fn parse_error_sqlstate(payload: &[u8]) -> Option<String> {
    let mut pos = 0;
    while pos < payload.len() {
        let code = payload[pos];
        if code == 0 {
            break;
        }
        pos += 1;
        let value = read_cstr(payload, &mut pos)?;
        if code == b'C' {
            return Some(value);
        }
    }
    None
}

// ---------------------------------------------------------------------
// Backend message builders (for gateway-synthesized responses)
// ---------------------------------------------------------------------

fn be_i32(out: &mut Vec<u8>, v: i32) {
    out.extend_from_slice(&v.to_be_bytes());
}
fn be_i16(out: &mut Vec<u8>, v: i16) {
    out.extend_from_slice(&v.to_be_bytes());
}

pub fn msg_auth(payload_i32_code: i32, extra: &[u8]) -> Vec<u8> {
    let mut p = Vec::new();
    be_i32(&mut p, payload_i32_code);
    p.extend_from_slice(extra);
    frame_bytes(b'R', &p)
}

pub fn msg_authentication_ok() -> Vec<u8> {
    msg_auth(0, &[])
}
pub fn msg_authentication_cleartext() -> Vec<u8> {
    msg_auth(3, &[])
}
pub fn msg_authentication_md5(salt: &[u8; 4]) -> Vec<u8> {
    msg_auth(5, salt)
}
pub fn msg_authentication_sasl() -> Vec<u8> {
    let mut extra = cstr_bytes("SCRAM-SHA-256");
    extra.push(0);
    msg_auth(10, &extra)
}
pub fn msg_authentication_sasl_continue(data: &str) -> Vec<u8> {
    msg_auth(11, data.as_bytes())
}
pub fn msg_authentication_sasl_final(data: &str) -> Vec<u8> {
    msg_auth(12, data.as_bytes())
}

pub fn msg_parameter_status(name: &str, value: &str) -> Vec<u8> {
    let mut p = cstr_bytes(name);
    p.extend_from_slice(&cstr_bytes(value));
    frame_bytes(b'S', &p)
}

pub fn msg_backend_key_data(pid: i32, secret: i32) -> Vec<u8> {
    let mut p = Vec::new();
    be_i32(&mut p, pid);
    be_i32(&mut p, secret);
    frame_bytes(b'K', &p)
}

pub fn msg_ready_for_query(status: u8) -> Vec<u8> {
    frame_bytes(b'Z', &[status])
}

pub fn msg_error_response(sqlstate: &str, severity: &str, message: &str) -> Vec<u8> {
    let mut p = Vec::new();
    p.push(b'S');
    p.extend_from_slice(&cstr_bytes(severity));
    p.push(b'C');
    p.extend_from_slice(&cstr_bytes(sqlstate));
    p.push(b'M');
    p.extend_from_slice(&cstr_bytes(message));
    p.push(0);
    frame_bytes(b'E', &p)
}

pub fn msg_notice_response(sqlstate: &str, severity: &str, message: &str) -> Vec<u8> {
    let mut p = Vec::new();
    p.push(b'S');
    p.extend_from_slice(&cstr_bytes(severity));
    p.push(b'C');
    p.extend_from_slice(&cstr_bytes(sqlstate));
    p.push(b'M');
    p.extend_from_slice(&cstr_bytes(message));
    p.push(0);
    frame_bytes(b'N', &p)
}

pub fn msg_command_complete(tag: &str) -> Vec<u8> {
    frame_bytes(b'C', &cstr_bytes(tag))
}

pub fn msg_empty_query_response() -> Vec<u8> {
    frame_bytes(b'I', &[])
}

pub fn msg_parse_complete() -> Vec<u8> {
    frame_bytes(b'1', &[])
}
pub fn msg_bind_complete() -> Vec<u8> {
    frame_bytes(b'2', &[])
}
pub fn msg_close_complete() -> Vec<u8> {
    frame_bytes(b'3', &[])
}
pub fn msg_portal_suspended() -> Vec<u8> {
    frame_bytes(b's', &[])
}
pub fn msg_no_data() -> Vec<u8> {
    frame_bytes(b'n', &[])
}

pub fn msg_parameter_description(count: i16) -> Vec<u8> {
    let mut p = Vec::new();
    be_i16(&mut p, count);
    frame_bytes(b't', &p)
}

/// fields: (name, type OID). All other FieldInfo attributes are zeroed
/// (table oid 0, attr num 0, type len -1, type mod -1, format text 0).
pub fn msg_row_description(fields: &[(String, u32)]) -> Vec<u8> {
    let mut p = Vec::new();
    be_i16(&mut p, fields.len() as i16);
    for (name, oid) in fields {
        p.extend_from_slice(&cstr_bytes(name));
        be_i32(&mut p, 0); // table oid
        be_i16(&mut p, 0); // attr num
        be_i32(&mut p, *oid as i32);
        be_i16(&mut p, -1); // type size
        be_i32(&mut p, -1); // type mod
        be_i16(&mut p, 0); // format: text
    }
    frame_bytes(b'T', &p)
}

pub fn msg_data_row(cells: &[Option<Vec<u8>>]) -> Vec<u8> {
    let mut p = Vec::new();
    be_i16(&mut p, cells.len() as i16);
    for cell in cells {
        match cell {
            None => be_i32(&mut p, -1),
            Some(bytes) => {
                be_i32(&mut p, bytes.len() as i32);
                p.extend_from_slice(bytes);
            }
        }
    }
    frame_bytes(b'D', &p)
}

// ---------------------------------------------------------------------
// Randomness, base64, hashes
// ---------------------------------------------------------------------

/// OS-RNG bytes; `Err` fails closed (salts/nonces must be
/// unpredictable).
pub fn random_bytes(n: usize) -> GwResult<Vec<u8>> {
    crate::rng::fill_vec(n).map_err(|e| protocol(format!("OS RNG unavailable: {e}")))
}

const B64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

pub fn base64_encode(data: &[u8]) -> String {
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
        out.push(B64[(n >> 18) as usize & 63] as char);
        out.push(B64[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            B64[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            B64[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

pub fn base64_decode(s: &str) -> Option<Vec<u8>> {
    let mut vals = Vec::with_capacity(s.len());
    for ch in s.bytes() {
        if ch == b'=' {
            break;
        }
        let v = match ch {
            b'A'..=b'Z' => ch - b'A',
            b'a'..=b'z' => ch - b'a' + 26,
            b'0'..=b'9' => ch - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            b'\r' | b'\n' | b' ' | b'\t' => continue,
            _ => return None,
        };
        vals.push(v);
    }
    let mut out = Vec::with_capacity(vals.len() * 3 / 4 + 3);
    for chunk in vals.chunks(4) {
        if chunk.len() < 2 {
            if chunk.is_empty() {
                continue;
            }
            return None;
        }
        let n = ((chunk[0] as u32) << 18)
            | ((chunk[1] as u32) << 12)
            | ((*chunk.get(2).unwrap_or(&0) as u32) << 6)
            | (*chunk.get(3).unwrap_or(&0) as u32);
        out.push((n >> 16) as u8);
        if chunk.len() > 2 {
            out.push((n >> 8) as u8);
        }
        if chunk.len() > 3 {
            out.push(n as u8);
        }
    }
    Some(out)
}

pub fn sha256(data: &[u8]) -> Vec<u8> {
    use sha2::Sha256;
    let mut h = <Sha256 as digest::Digest>::new();
    h.update(data);
    h.finalize().to_vec()
}

pub fn hmac_sha256(key: &[u8], parts: &[&[u8]]) -> Vec<u8> {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;
    type HmacSha256 = Hmac<Sha256>;
    let mut mac = match HmacSha256::new_from_slice(key) {
        Ok(m) => m,
        Err(_) => return vec![0u8; 32],
    };
    for p in parts {
        mac.update(p);
    }
    mac.finalize().into_bytes().to_vec()
}

pub fn pbkdf2_sha256(password: &[u8], salt: &[u8], iterations: u32, out: &mut [u8]) {
    use hmac::Hmac;
    use sha2::Sha256;
    let _ = pbkdf2::pbkdf2::<Hmac<Sha256>>(password, salt, iterations, out);
}

fn md5_hex(data: &[u8]) -> String {
    let mut h = <md5::Md5 as digest::Digest>::new();
    h.update(data);
    let digest = h.finalize();
    let mut s = String::with_capacity(32);
    for b in digest {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

/// PostgreSQL MD5 password response: `md5` + md5_hex(md5_hex(password+user) + salt).
pub fn md5_password_response(user: &str, password: &str, salt: &[u8; 4]) -> String {
    let inner = md5_hex(format!("{password}{user}").as_bytes());
    let mut outer_input = inner.into_bytes();
    outer_input.extend_from_slice(salt);
    format!("md5{}", md5_hex(&outer_input))
}

// ---------------------------------------------------------------------
// SCRAM-SHA-256 server side (client termination)
// ---------------------------------------------------------------------

pub struct ScramServerState {
    salted_password: Vec<u8>,
    /// Verifier-mode key material (stored verbatim SCRAM verifier):
    /// when present, proof verification and the server signature use
    /// these directly and `salted_password` is unused.
    stored_key: Option<Vec<u8>>,
    server_key: Option<Vec<u8>>,
    server_nonce: String,
    client_first_bare: String,
    gs2_header: String,
}

/// Parse `n=<user>,r=<nonce>` (the bare part after the gs2 header).
fn scram_attr(bare: &str, attr: char) -> Option<String> {
    for part in bare.split(',') {
        if let Some(rest) = part.strip_prefix(attr) {
            if let Some(value) = rest.strip_prefix('=') {
                return Some(value.to_string());
            }
        }
    }
    None
}

/// Validate and split a client-first message (`gs2-header bare`).
/// Returns (gs2_header, bare, username, client_nonce).
pub fn parse_client_first(data: &[u8]) -> Option<(String, String, String, String)> {
    let text = std::str::from_utf8(data).ok()?;
    // gs2 header: "n,,", "y,,", "p=<cb>,". We accept only "n,," (no
    // channel binding) — clients must not offer TLS here (we refuse TLS).
    let (gs2, bare) = text
        .strip_prefix("n,,")
        .map(|rest| ("n,,", rest))
        .or_else(|| text.strip_prefix("y,,").map(|rest| ("y,,", rest)))?;
    let user = scram_attr(bare, 'n')?;
    let nonce = scram_attr(bare, 'r')?;
    // The username may be empty (tokio-postgres and other clients
    // send `n=,r=...`); the identity is the startup-packet user.
    if nonce.is_empty() {
        return None;
    }
    Some((
        gs2.to_string(),
        bare.to_string(),
        user.replace("=3D", "=").replace("=2C", ","),
        nonce,
    ))
}

/// Build the server-first message and the verification state.
pub fn scram_server_first(
    password: &str,
    client_nonce: &str,
    client_first_bare: &str,
    gs2_header: &str,
) -> GwResult<(String, ScramServerState)> {
    let salt = random_bytes(16)?;
    let server_nonce_part = base64_encode(&random_bytes(18)?);
    let full_nonce = format!("{client_nonce}{server_nonce_part}");
    let mut salted = vec![0u8; 32];
    let normalized = crate::sql::roles::saslprep_password(password);
    pbkdf2_sha256(normalized.as_bytes(), &salt, SCRAM_ITERATIONS, &mut salted);
    let first = format!(
        "r={full_nonce},s={},i={SCRAM_ITERATIONS}",
        base64_encode(&salt)
    );
    Ok((
        first,
        ScramServerState {
            salted_password: salted,
            stored_key: None,
            server_key: None,
            server_nonce: full_nonce,
            client_first_bare: client_first_bare.to_string(),
            gs2_header: gs2_header.to_string(),
        },
    ))
}

/// Verifier-mode variant of [`scram_server_first`]: the gateway holds
/// only the stored SCRAM verifier (salt/iterations/stored key/server
/// key fetched from the leader's role catalog), never the password.
pub fn scram_server_first_verifier(
    salt: &[u8],
    iterations: usize,
    stored_key: &[u8],
    server_key: &[u8],
    client_nonce: &str,
    client_first_bare: &str,
    gs2_header: &str,
) -> GwResult<(String, ScramServerState)> {
    let server_nonce_part = base64_encode(&random_bytes(18)?);
    let full_nonce = format!("{client_nonce}{server_nonce_part}");
    let first = format!("r={full_nonce},s={},i={iterations}", base64_encode(salt));
    Ok((
        first,
        ScramServerState {
            salted_password: Vec::new(),
            stored_key: Some(stored_key.to_vec()),
            server_key: Some(server_key.to_vec()),
            server_nonce: full_nonce,
            client_first_bare: client_first_bare.to_string(),
            gs2_header: gs2_header.to_string(),
        },
    ))
}

/// Verify a client-final message against the state from
/// [`scram_server_first`]; on success returns the server-final payload
/// (`v=<ServerSignature b64>`).
pub fn scram_verify_client_final2(
    state: &ScramServerState,
    server_first: &str,
    data: &[u8],
) -> Option<String> {
    let text = std::str::from_utf8(data).ok()?;
    let (without_proof, proof_b64) = text.rsplit_once(",p=")?;
    let cb = scram_attr(without_proof, 'c')?;
    if base64_decode(&cb)? != state.gs2_header.as_bytes() {
        return None;
    }
    let client_nonce = scram_attr(without_proof, 'r')?;
    if client_nonce != state.server_nonce {
        return None;
    }
    let proof = base64_decode(proof_b64)?;
    if proof.len() != 32 {
        return None;
    }
    let derived_stored_key;
    let stored_key: &[u8] = match &state.stored_key {
        Some(k) => k.as_slice(),
        None => {
            let client_key = hmac_sha256(&state.salted_password, &[b"Client Key"]);
            derived_stored_key = sha256(&client_key);
            &derived_stored_key
        }
    };
    let auth_message = format!(
        "{},{},{}",
        state.client_first_bare, server_first, without_proof
    );
    let client_signature = hmac_sha256(stored_key, &[auth_message.as_bytes()]);
    let recovered_client_key: Vec<u8> = proof
        .iter()
        .zip(client_signature.iter())
        .map(|(p, s)| p ^ s)
        .collect();
    if !crate::rng::constant_time_eq(&sha256(&recovered_client_key), stored_key) {
        return None;
    }
    let derived_server_key;
    let server_key: &[u8] = match &state.server_key {
        Some(k) => k.as_slice(),
        None => {
            derived_server_key = hmac_sha256(&state.salted_password, &[b"Server Key"]);
            &derived_server_key
        }
    };
    let server_signature = hmac_sha256(server_key, &[auth_message.as_bytes()]);
    Some(format!("v={}", base64_encode(&server_signature)))
}

// ---------------------------------------------------------------------
// SCRAM-SHA-256 client side (gateway -> backend nodes)
// ---------------------------------------------------------------------

pub struct ScramClientState {
    client_nonce: String,
    client_first_bare: String,
    expected_server_signature: String,
}

pub fn scram_escape_username(user: &str) -> String {
    user.replace('=', "=3D").replace(',', "=2C")
}

/// Build client-first: returns (gs2+c-bare message, state skeleton).
pub fn scram_client_first(
    user: &str,
    iterations_hint: u32,
) -> GwResult<(String, ScramClientState)> {
    let _ = iterations_hint;
    let nonce = base64_encode(&random_bytes(18)?);
    let bare = format!("n={},r={}", scram_escape_username(user), nonce);
    Ok((
        format!("n,,{bare}"),
        ScramClientState {
            client_nonce: nonce,
            client_first_bare: bare,
            expected_server_signature: String::new(),
        },
    ))
}

/// From server-first (`r=…full,s=…salt,i=…iter`) + password, build
/// client-final and remember the expected server signature.
pub fn scram_client_final(
    state: &mut ScramClientState,
    server_first: &str,
    password: &str,
) -> GwResult<String> {
    let full_nonce =
        scram_attr(server_first, 'r').ok_or_else(|| protocol("SCRAM server-first missing r="))?;
    if !full_nonce.starts_with(&state.client_nonce) {
        return Err(protocol("SCRAM nonce mismatch"));
    }
    let salt_b64 =
        scram_attr(server_first, 's').ok_or_else(|| protocol("SCRAM server-first missing s="))?;
    let salt = base64_decode(&salt_b64).ok_or_else(|| protocol("SCRAM bad salt encoding"))?;
    let iter_s =
        scram_attr(server_first, 'i').ok_or_else(|| protocol("SCRAM server-first missing i="))?;
    let iterations: u32 = iter_s
        .trim()
        .parse()
        .map_err(|_| protocol("SCRAM bad iteration count"))?;
    if iterations == 0 || iterations > MAX_SCRAM_ITERATIONS {
        return Err(protocol(format!(
            "SCRAM iteration count {iterations} out of range"
        )));
    }
    let mut salted = vec![0u8; 32];
    let normalized = crate::sql::roles::saslprep_password(password);
    pbkdf2_sha256(normalized.as_bytes(), &salt, iterations, &mut salted);
    let client_key = hmac_sha256(&salted, &[b"Client Key"]);
    let stored_key = sha256(&client_key);
    let without_proof = format!("c={},r={}", base64_encode(b"n,,"), full_nonce);
    let auth_message = format!(
        "{},{},{}",
        state.client_first_bare, server_first, without_proof
    );
    let client_signature = hmac_sha256(&stored_key, &[auth_message.as_bytes()]);
    let mut proof = vec![0u8; 32];
    for i in 0..32 {
        proof[i] = client_key[i] ^ client_signature[i];
    }
    let server_key = hmac_sha256(&salted, &[b"Server Key"]);
    let server_signature = hmac_sha256(&server_key, &[auth_message.as_bytes()]);
    state.expected_server_signature = format!("v={}", base64_encode(&server_signature));
    Ok(format!("{without_proof},p={}", base64_encode(&proof)))
}

/// Check the server-final payload (`v=…`).
pub fn scram_verify_server_final(state: &ScramClientState, data: &str) -> bool {
    // Server-final may also carry e= error; only exact v= match passes.
    crate::rng::constant_time_eq(
        data.trim().as_bytes(),
        state.expected_server_signature.as_bytes(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn declared_huge_frame_stalls_without_preallocating() {
        // M-5: a header declaring a 64 MiB frame followed by a stall
        // must pend on the stream (chunked growth), not sit on a
        // 64 MiB pre-allocated buffer; closing the writer errors it.
        use tokio::io::AsyncWriteExt;
        let (mut client, mut server) = tokio::io::duplex(64 * 1024);
        let mut head = vec![b'Q'];
        head.extend_from_slice(&(64 * 1024 * 1024 + 4i32).to_be_bytes());
        client.write_all(&head).await.expect("head");
        client.write_all(&[1u8; 100]).await.expect("partial");
        client.flush().await.expect("flush");
        let read_task =
            tokio::spawn(async move { read_frame(&mut server, 128 * 1024 * 1024).await });
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(!read_task.is_finished(), "stalled frame must pend");
        drop(client);
        let joined = tokio::time::timeout(std::time::Duration::from_secs(5), read_task)
            .await
            .expect("reader ends on EOF")
            .expect("join");
        assert!(matches!(joined, Err(GwError::Closed)), "{joined:?}");
    }

    #[tokio::test]
    async fn stalled_frame_body_times_out_and_cap_refuses_huge_charge() {
        // B1: a header declaring a large body followed by a stall
        // must fail at the per-frame deadline (releasing the budget
        // charge), not pend forever; and a single frame larger than
        // the per-connection cap (budget/4) is refused outright.
        use tokio::io::AsyncWriteExt;
        let (mut client, mut server) = tokio::io::duplex(64 * 1024);
        let mut head = vec![b'B'];
        head.extend_from_slice(&(1024 * 1024 + 4i32).to_be_bytes());
        client.write_all(&head).await.expect("head");
        client.flush().await.expect("flush");
        let joined = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            read_frame_with_timeout(
                &mut server,
                128 * 1024 * 1024,
                std::time::Duration::from_millis(50),
            ),
        )
        .await
        .expect("reader must finish at the deadline");
        match joined {
            Err(GwError::Protocol(m)) => {
                assert!(m.contains("timed out"), "unexpected error: {m}")
            }
            other => panic!("expected Protocol timeout, got {other:?}"),
        }
        drop(client);
        drop(server);
        // Cap: budget default 256 MiB -> cap 64 MiB; a 65 MiB charge
        // is refused regardless of concurrent charges.
        assert!(InflightCharge::new(65 * 1024 * 1024).is_none());
        let ok = InflightCharge::new(1024).expect("small charge fits");
        drop(ok);
    }

    #[test]
    fn base64_roundtrip() {
        for case in [
            &[][..],
            b"f",
            b"fo",
            b"foo",
            b"foob",
            b"fooba",
            b"foobar",
            &[0u8, 255, 16],
        ] {
            let enc = base64_encode(case);
            assert_eq!(base64_decode(&enc).unwrap(), case.to_vec(), "case {enc}");
        }
        assert_eq!(base64_encode(b"n,,"), "biws");
    }

    #[test]
    fn md5_password_known_shape() {
        // First principles: md5(md5(pw+user) + salt)
        let inner = md5_hex(b"passworesuyo");
        let _ = inner;
        let resp = md5_password_response("esuyo", "password", &[1, 2, 3, 4]);
        assert!(resp.starts_with("md5"));
        assert_eq!(resp.len(), 35);
    }

    #[test]
    fn random_bytes_are_os_random_not_xorshift() {
        // Regression (Finding 2): see pg::random_bytes test.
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
    fn pbkdf2_sha256_vector() {
        // RFC 7914 PBKDF2-HMAC-SHA256 test vector (c=1 truncated to 32).
        let mut out = [0u8; 32];
        pbkdf2_sha256(b"password", b"salt", 1, &mut out);
        let hex: String = out.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(
            hex,
            "120fb6cffcf8b32c43e7225256c4f837a86548c92ccc35480805987cb70be17b"
        );
    }

    #[test]
    fn scram_client_rejects_excessive_iterations() {
        // Regression (Finding 9): a backend advertising a huge
        // iteration count must be rejected before PBKDF2 runs.
        let (_msg, mut state) = scram_client_first("esuyo", 0).expect("client-first");
        let nonce = state.client_nonce.clone();
        let salt = base64_encode(b"0123456789abcdef");
        for iter in [0u32, MAX_SCRAM_ITERATIONS + 1, u32::MAX] {
            let server_first = format!("r={nonce}XYZ,s={salt},i={iter}");
            assert!(
                scram_client_final(&mut state, &server_first, "pw").is_err(),
                "iter={iter} must be rejected"
            );
        }
    }

    #[test]
    fn scram_server_client_roundtrip() {
        // Client side (as the gateway does to a backend)...
        let mut client = {
            let (_msg, st) = scram_client_first("esuyo", SCRAM_ITERATIONS).expect("client-first");
            st
        };
        let (gs2, bare, user, cnonce) = parse_client_first(b"n,,n=esuyo,r=abc123nonce").unwrap();
        assert_eq!(user, "esuyo");
        assert_eq!(gs2, "n,,");
        let (server_first, server_state) =
            scram_server_first("s3cret", &cnonce, &bare, &gs2).expect("server-first");
        // ...but the client must use the same bare it sent:
        client.client_first_bare = bare.clone();
        client.client_nonce = cnonce.clone();
        let client_final = scram_client_final(&mut client, &server_first, "s3cret").unwrap();
        let server_final =
            scram_verify_client_final2(&server_state, &server_first, client_final.as_bytes())
                .expect("server accepts");
        assert!(scram_verify_server_final(&client, &server_final));
        // Wrong password is rejected.
        let mut bad = {
            let (_m, st) = scram_client_first("esuyo", SCRAM_ITERATIONS).expect("client-first");
            st
        };
        bad.client_first_bare = bare.clone();
        bad.client_nonce = cnonce.clone();
        let bad_final = scram_client_final(&mut bad, &server_first, "wrong").unwrap();
        assert!(
            scram_verify_client_final2(&server_state, &server_first, bad_final.as_bytes())
                .is_none()
        );
    }
}
