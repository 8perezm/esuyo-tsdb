//! Gateway -> cluster-node PostgreSQL connections: startup, the
//! backend auth handshake (SCRAM-SHA-256 client implemented here on
//! `sha2`/`hmac`/`pbkdf2`, plus cleartext, MD5, trust), internal
//! `esuyo_wait_for_seq` verification queries, and prepared-statement
//! replay onto a backend that doesn't have the statement yet.

use std::collections::HashMap;
use std::time::Duration;

use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

use super::proto::{
    self, cstr_bytes, md5_password_response, read_cstr, scram_client_final, scram_client_first,
    scram_verify_server_final, GwError, ScramClientState,
};
use super::GatewayConfig;
use crate::error::Error as EngineError;
use crate::pg::AuthMode;

pub type BackendResult<T> = Result<T, GwError>;

/// Failure modes of the COPY-in pump (see
/// [`BackendConn::read_message_pumping_client`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PumpError {
    ClientGone,
    TransportFailed,
}

/// Failure modes of a statement replay ([`BackendConn::ensure_statement`]).
/// `Rejected` is a definitive SQL-level refusal by the backend
/// (ErrorResponse to the replayed Parse): the backend is alive, the
/// statement simply cannot be parsed there now. Everything else is
/// a transport/protocol failure (connection unusable).
#[derive(Debug)]
pub enum ReplayError {
    Transport,
    Rejected { code: String, message: String },
}

/// Result of [`BackendConn::probe_statement_live`]: `Live` =
/// Describe answered normally; `Dead(code)` = the backend answered
/// an ErrorResponse carrying SQLSTATE `code`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StatementProbe {
    Live,
    Dead(String),
}

impl From<GwError> for ReplayError {
    fn from(_e: GwError) -> Self {
        ReplayError::Transport
    }
}

fn protocol(msg: impl Into<String>) -> GwError {
    GwError::Protocol(msg.into())
}

/// Startup parameters the gateway sends to a backend on behalf of one
/// client session (filtered from the client's own startup packet).
#[derive(Debug, Clone, Default)]
pub struct BackendStartParams {
    pub database: Option<String>,
    pub application_name: Option<String>,
    /// `-c name=value` options minus `esuyo.consistency` (gateway-internal).
    pub options: String,
    pub client_encoding: Option<String>,
}

/// Remove `esuyo.consistency` from a PG `options` startup string
/// (`-c name=value -c name2 value2 …`), keeping everything else.
pub fn filter_options(options: &str) -> String {
    let tokens: Vec<&str> = options.split_whitespace().collect();
    let mut out: Vec<String> = Vec::new();
    let mut i = 0;
    while i < tokens.len() {
        if tokens[i] == "-c" && i + 1 < tokens.len() {
            let assign = tokens[i + 1];
            let (name, value) = match assign.split_once('=') {
                Some((n, v)) => (n, Some(v)),
                None => (assign, tokens.get(i + 2).copied()),
            };
            if !name.eq_ignore_ascii_case("esuyo.consistency") {
                out.push("-c".to_string());
                match value {
                    Some(v) => out.push(format!("{name}={v}")),
                    None => out.push(name.to_string()),
                }
            }
            i += if assign.contains('=') { 2 } else { 3 };
        } else {
            out.push(tokens[i].to_string());
            i += 1;
        }
    }
    out.join(" ")
}

/// Parse an ErrorResponse payload into (sqlstate, message).
pub fn parse_error_fields(payload: &[u8]) -> (String, String) {
    let mut pos = 0;
    let mut code = String::new();
    let mut message = String::new();
    while pos < payload.len() && payload[pos] != 0 {
        let field = payload[pos];
        pos += 1;
        let Some(value) = read_cstr(payload, &mut pos) else {
            break;
        };
        match field {
            b'C' => code = value,
            b'M' => message = value,
            _ => {}
        }
    }
    (code, message)
}

pub struct BackendConn {
    // Buffered: relay reads are per-row frames; an unbuffered
    // OwnedReadHalf would syscall on every 1-byte tag read.
    read: tokio::io::BufReader<tokio::net::tcp::OwnedReadHalf>,
    write: tokio::net::tcp::OwnedWriteHalf,
    pub backend_pid: i32,
    pub backend_secret: i32,
    /// Latest ParameterStatus values reported by this backend.
    pub params: HashMap<String, String>,
    max_frame: usize,
}

/// Client-side progress of one relayed `COPY ... FROM STDIN`: which of
/// the client's frames still belong to the COPY. `CommandComplete`
/// reaches the client before the backend's `ReadyForQuery`, so it may
/// pipeline its next request while the pump is still running.
#[derive(Debug)]
pub struct CopyPump {
    /// Extended protocol: a `Sync` closes the exchange after
    /// `CopyDone`/`CopyFail`. Simple protocol: nothing follows them.
    extended: bool,
    data_done: bool,
    client_done: bool,
}

impl CopyPump {
    pub fn new(extended: bool) -> Self {
        CopyPump {
            extended,
            data_done: false,
            client_done: false,
        }
    }

    /// Record a frame forwarded to the backend. A `Sync` before
    /// `CopyDone` (tokio-postgres sends one with `Execute`) is ignored
    /// by the backend and does not end the COPY.
    /// Whether the client has sent everything belonging to this
    /// COPY (including the closing `Sync` in extended protocol):
    /// the backend will then answer with `ReadyForQuery` after
    /// `CommandComplete`, which the relay must not cut short.
    pub fn client_done(&self) -> bool {
        self.client_done
    }

    fn forwarded(&mut self, tag: u8) {
        match tag {
            b'c' | b'f' => {
                self.data_done = true;
                self.client_done = !self.extended;
            }
            b'S' if self.data_done => self.client_done = true,
            _ => {}
        }
    }
}

impl BackendConn {
    pub async fn connect(
        _node_idx: usize,
        pg_addr: std::net::SocketAddr,
        config: &GatewayConfig,
        start: &BackendStartParams,
    ) -> BackendResult<Self> {
        let stream = tokio::time::timeout(Duration::from_secs(10), TcpStream::connect(pg_addr))
            .await
            .map_err(|_| protocol(format!("connect to {pg_addr} timed out")))?
            .map_err(GwError::Io)?;
        let _ = stream.set_nodelay(true);
        let (read, write) = stream.into_split();
        let mut conn = BackendConn {
            read: tokio::io::BufReader::with_capacity(64 * 1024, read),
            write,
            backend_pid: 0,
            backend_secret: 0,
            params: HashMap::new(),
            max_frame: config.max_frame_bytes,
        };
        conn.handshake(config, start).await?;
        Ok(conn)
    }

    fn startup_packet(&self, config: &GatewayConfig, start: &BackendStartParams) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&196608i32.to_be_bytes());
        let mut push = |k: &str, v: &str| {
            body.extend_from_slice(&cstr_bytes(k));
            body.extend_from_slice(&cstr_bytes(v));
        };
        push("user", &config.backend_user);
        push(
            "database",
            start.database.as_deref().unwrap_or(&config.backend_user),
        );
        if let Some(app) = &start.application_name {
            push("application_name", app);
        } else {
            push("application_name", "esuyo-gateway");
        }
        push(
            "client_encoding",
            start.client_encoding.as_deref().unwrap_or("UTF8"),
        );
        if !start.options.is_empty() {
            push("options", &start.options);
        }
        body.push(0);
        let mut out = Vec::with_capacity(body.len() + 4);
        out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
        out.extend_from_slice(&body);
        out
    }

    async fn handshake(
        &mut self,
        config: &GatewayConfig,
        start: &BackendStartParams,
    ) -> BackendResult<()> {
        let packet = self.startup_packet(config, start);
        self.write.write_all(&packet).await.map_err(GwError::Io)?;
        self.write.flush().await.map_err(GwError::Io)?;
        let password = config.backend_password.clone().unwrap_or_default();
        let mut scram_state: Option<ScramClientState> = None;
        loop {
            let frame = tokio::time::timeout(
                Duration::from_secs(15),
                proto::read_frame(&mut self.read, self.max_frame),
            )
            .await
            .map_err(|_| protocol("backend auth handshake timed out"))??;
            let (tag, payload) = match frame {
                Some(f) => f,
                None => return Err(GwError::Closed),
            };
            match tag {
                b'R' => {
                    if payload.len() < 4 {
                        return Err(protocol("short Authentication payload from backend"));
                    }
                    let code = i32::from_be_bytes(payload[0..4].try_into().unwrap_or([0; 4]));
                    let rest = &payload[4..];
                    match code {
                        0 => { /* AuthenticationOk: keep reading to Ready */ }
                        3 => {
                            // CleartextPassword
                            if config.backend_auth != AuthMode::Cleartext
                                && config.backend_auth != AuthMode::Trust
                            {
                                // Server asked cleartext regardless of our
                                // configured preference: answering is the
                                // only way forward (mirrors libpq behaviour
                                // of prompting with what we have).
                            }
                            self.send_password(&password).await?;
                        }
                        5 => {
                            if rest.len() < 4 {
                                return Err(protocol("short MD5 salt from backend"));
                            }
                            let mut salt = [0u8; 4];
                            salt.copy_from_slice(&rest[..4]);
                            let resp =
                                md5_password_response(&config.backend_user, &password, &salt);
                            self.send_password(&resp).await?;
                        }
                        10 => {
                            // SASL mechanisms list, NUL-terminated strings + empty.
                            let mut pos = 0;
                            let mut found = false;
                            while let Some(mech) = read_cstr(rest, &mut pos) {
                                if mech.is_empty() {
                                    break;
                                }
                                if mech == "SCRAM-SHA-256" {
                                    found = true;
                                }
                            }
                            if !found {
                                return Err(protocol("backend offers no SCRAM-SHA-256 mechanism"));
                            }
                            let (first, state) = scram_client_first(&config.backend_user, 0)?;
                            scram_state = Some(state);
                            let mut p = cstr_bytes("SCRAM-SHA-256");
                            p.extend_from_slice(&(first.len() as i32).to_be_bytes());
                            p.extend_from_slice(first.as_bytes());
                            self.write_frame(b'p', &p).await?;
                        }
                        11 => {
                            let state = scram_state.as_mut().ok_or_else(|| {
                                protocol("SASLContinue without SASLInitialResponse")
                            })?;
                            let server_first = String::from_utf8_lossy(rest).into_owned();
                            let fin = scram_client_final(state, &server_first, &password)?;
                            self.write_frame(b'p', fin.as_bytes()).await?;
                        }
                        12 => {
                            let state = scram_state
                                .as_ref()
                                .ok_or_else(|| protocol("SASLFinal without handshake"))?;
                            let fin = String::from_utf8_lossy(rest).into_owned();
                            if !scram_verify_server_final(state, &fin) {
                                return Err(protocol("SCRAM server signature mismatch"));
                            }
                        }
                        other => {
                            return Err(protocol(format!(
                                "unsupported backend authentication request {other}"
                            )));
                        }
                    }
                }
                b'S' => {
                    if let Some((k, v)) = proto::parse_parameter_status(&payload) {
                        self.params.insert(k, v);
                    }
                }
                b'K' => {
                    if payload.len() >= 8 {
                        self.backend_pid =
                            i32::from_be_bytes(payload[0..4].try_into().unwrap_or([0; 4]));
                        self.backend_secret =
                            i32::from_be_bytes(payload[4..8].try_into().unwrap_or([0; 4]));
                    }
                }
                b'Z' => return Ok(()),
                b'E' => {
                    let (code, msg) = parse_error_fields(&payload);
                    return Err(protocol(format!("backend startup refused ({code}): {msg}")));
                }
                b'N' => { /* notice: ignore at startup */ }
                other => {
                    return Err(protocol(format!(
                        "unexpected backend message '{}' during startup",
                        other as char
                    )));
                }
            }
        }
    }

    async fn send_password(&mut self, password: &str) -> BackendResult<()> {
        self.write_frame(b'p', &cstr_bytes(password)).await
    }

    pub async fn write_frame(&mut self, tag: u8, payload: &[u8]) -> BackendResult<()> {
        proto::write_frame(&mut self.write, tag, payload).await?;
        Ok(())
    }

    pub async fn write_raw(&mut self, bytes: &[u8]) -> BackendResult<()> {
        self.write.write_all(bytes).await.map_err(GwError::Io)?;
        self.write.flush().await.map_err(GwError::Io)
    }

    pub async fn read_message(&mut self) -> BackendResult<Option<(u8, Vec<u8>)>> {
        proto::read_frame(&mut self.read, self.max_frame).await
    }

    /// Read the next backend frame while concurrently pumping client
    /// frames (`d`/`c`/`f`/`S`/`H`) into this backend connection.
    /// Used only during COPY-in, after the backend's `G`
    /// (CopyInResponse): the client streams CopyData/CopyDone (and
    /// eventually Sync) while the backend streams nothing until
    /// CommandComplete/ReadyForQuery — a sequential relay (backend
    /// frames to client, then client frames to backend) deadlocks
    /// against clients that wait for CommandComplete before Sync.
    /// Err(ClientGone) = the client vanished mid-copy (discard this
    /// backend connection); Err(TransportFailed) = backend trouble.
    pub async fn read_message_pumping_client<R>(
        &mut self,
        client: &mut R,
        client_max_frame: usize,
        pump: &mut CopyPump,
    ) -> Result<(u8, Vec<u8>), PumpError>
    where
        R: tokio::io::AsyncBufRead + Unpin,
    {
        use tokio::io::AsyncBufReadExt as _;
        let max_frame = self.max_frame;
        loop {
            // The client's part of this COPY is over: whatever it has
            // sent since belongs to its next request. Leave it unread.
            if pump.client_done {
                return match proto::read_frame(&mut self.read, max_frame).await {
                    Ok(Some(frame)) => Ok(frame),
                    _ => Err(PumpError::TransportFailed),
                };
            }
            // `read_frame` is not cancel-safe (several `read_exact`s):
            // a `select!` over two of them drops the loser with bytes
            // already consumed, desynchronising that stream. Select on
            // `fill_buf`, which consumes nothing, then read the chosen
            // side's frame to completion outside the `select!`.
            let from_backend = tokio::select! {
                r = self.read.fill_buf() => {
                    r.map_err(|_| PumpError::TransportFailed)?;
                    true
                }
                r = client.fill_buf() => {
                    r.map_err(|_| PumpError::ClientGone)?;
                    false
                }
            };
            if from_backend {
                return match proto::read_frame(&mut self.read, max_frame).await {
                    Ok(Some(frame)) => Ok(frame),
                    _ => Err(PumpError::TransportFailed),
                };
            }
            let Ok(Some((tag, payload))) = proto::read_frame(client, client_max_frame).await else {
                return Err(PumpError::ClientGone);
            };
            if tag == b'X' {
                return Err(PumpError::ClientGone);
            }
            if matches!(tag, b'd' | b'c' | b'f' | b'S' | b'H') {
                proto::write_frame(&mut self.write, tag, &payload)
                    .await
                    .map_err(|_| PumpError::TransportFailed)?;
                pump.forwarded(tag);
            }
            // Other frontend tags are swallowed during copy-in
            // (PostgreSQL likewise ignores them mid-COPY).
        }
    }

    /// Run an internal simple query and drain to ReadyForQuery,
    /// returning all messages (the caller inspects DataRows). On any
    /// transport failure the connection should be discarded.
    pub async fn internal_simple_query(
        &mut self,
        sql: &str,
        timeout: Duration,
    ) -> BackendResult<Vec<(u8, Vec<u8>)>> {
        self.write_frame(b'Q', &cstr_bytes(sql)).await?;
        let mut out = Vec::new();
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let remain = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remain.is_zero() {
                return Err(protocol("internal query timed out; dropping backend"));
            }
            let frame =
                tokio::time::timeout(remain, proto::read_frame(&mut self.read, self.max_frame))
                    .await
                    .map_err(|_| protocol("internal query timed out; dropping backend"))??;
            let (tag, payload) = match frame {
                Some(f) => f,
                None => return Err(GwError::Closed),
            };
            if tag == b'Z' {
                break;
            }
            if tag == b'S' {
                if let Some((k, v)) = proto::parse_parameter_status(&payload) {
                    self.params.insert(k, v);
                }
            }
            out.push((tag, payload));
        }
        Ok(out)
    }

    /// `SELECT esuyo_wait_for_seq(seq, timeout_ms)` — true iff the
    /// backend reached `seq` within the timeout. The reply is consumed
    /// here and never reaches the client.
    pub async fn wait_for_seq(&mut self, seq: u64, timeout_ms: u64) -> BackendResult<bool> {
        let sql = format!("SELECT esuyo_wait_for_seq({seq}, {})", timeout_ms.max(1));
        let timeout = Duration::from_millis(timeout_ms + 2000);
        let messages = self.internal_simple_query(&sql, timeout).await?;
        for (tag, payload) in &messages {
            if *tag == b'E' {
                return Ok(false);
            }
            if *tag == b'D' {
                // First cell: one byte 't'/'f'.
                if payload.len() >= 7 && payload.get(6) == Some(&b't') {
                    return Ok(true);
                }
                if payload.len() >= 7 && payload.get(6) == Some(&b'f') {
                    return Ok(false);
                }
                // Fallback: scan for the bool byte after the first
                // column-length prefix (2-byte count + 4-byte len).
                if let Some(&b) = payload.get(6) {
                    return Ok(b == b't');
                }
                return Ok(false);
            }
        }
        Ok(false)
    }

    /// Close one named statement on this backend and swallow the
    /// CloseComplete. Used to scrub a same-named statement before
    /// a replayed/forwarded Parse recreates it: backends enforce
    /// PostgreSQL's 42P05 for duplicate named Parses, and the
    /// gateway's logical session (not the physical backend store)
    /// is the authority on what the client's names mean. Closing
    /// a name that does not exist is a harmless CloseComplete.
    pub async fn close_statement(&mut self, name: &str) -> Result<(), ReplayError> {
        let mut payload = Vec::with_capacity(name.len() + 2);
        payload.push(b'S');
        payload.extend_from_slice(name.as_bytes());
        payload.push(0);
        self.write_frame(b'C', &payload).await?;
        self.write_frame(b'H', &[]).await?;
        loop {
            let frame = tokio::time::timeout(
                Duration::from_secs(15),
                proto::read_frame(&mut self.read, self.max_frame),
            )
            .await
            .map_err(|_| ReplayError::Transport)??;
            let (tag, payload) = match frame {
                Some(f) => f,
                None => return Err(ReplayError::Transport),
            };
            match tag {
                b'3' => return Ok(()),
                b'E' => {
                    let (code, msg) = parse_error_fields(&payload);
                    return Err(ReplayError::Rejected { code, message: msg });
                }
                b'S' => {
                    if let Some((k, v)) = proto::parse_parameter_status(&payload) {
                        self.params.insert(k, v);
                    }
                }
                b'N' => {}
                _ => return Err(ReplayError::Transport),
            }
        }
    }

    /// Probe whether a named statement physically present on this
    /// backend is really live (#654 round 2): `Describe('S', name)`
    /// prepares the statement on the backend, so a definition that
    /// only ever passed the lazy Parse syntax check (e.g.
    /// `SELECT badcol`) answers an ErrorResponse here while a
    /// genuinely prepared statement answers ParameterDescription +
    /// RowDescription/NoData. On error the backend is in
    /// error-skip state, so a Sync is sent and drained before
    /// returning `Dead(code)` with the connection reusable.
    pub async fn probe_statement_live(
        &mut self,
        name: &str,
    ) -> Result<StatementProbe, ReplayError> {
        let mut payload = Vec::with_capacity(name.len() + 2);
        payload.push(b'S');
        payload.extend_from_slice(name.as_bytes());
        payload.push(0);
        self.write_frame(b'D', &payload).await?;
        self.write_frame(b'H', &[]).await?;
        let mut dead: Option<String> = None;
        loop {
            let frame = tokio::time::timeout(
                Duration::from_secs(15),
                proto::read_frame(&mut self.read, self.max_frame),
            )
            .await
            .map_err(|_| ReplayError::Transport)??;
            let (tag, payload) = match frame {
                Some(f) => f,
                None => return Err(ReplayError::Transport),
            };
            match tag {
                b't' | b'Z' => {
                    if dead.is_some() {
                        return Ok(StatementProbe::Dead(dead.take().unwrap()));
                    }
                    if tag == b'Z' {
                        return Ok(StatementProbe::Live);
                    }
                }
                b'T' | b'n' => {
                    if dead.is_none() {
                        return Ok(StatementProbe::Live);
                    }
                }
                b'E' => {
                    if dead.is_none() {
                        let (code, _) = parse_error_fields(&payload);
                        dead = Some(code);
                        // Resync: the backend waits for Sync after
                        // an error; drain ReadyForQuery.
                        self.write_frame(b'S', &[]).await?;
                    }
                }
                b'S' => {
                    if let Some((k, v)) = proto::parse_parameter_status(&payload) {
                        self.params.insert(k, v);
                    }
                }
                b'N' => {}
                _ => return Err(ReplayError::Transport),
            }
        }
    }

    /// Resync a backend left in extended-protocol error-skip state
    /// by a rejected internal Parse/Describe: send Sync and drain
    /// frames until ReadyForQuery, leaving the connection reusable
    /// (same backend session, transaction state preserved).
    pub async fn sync_drain(&mut self) -> Result<(), ReplayError> {
        self.write_frame(b'S', &[]).await?;
        loop {
            let frame = tokio::time::timeout(
                Duration::from_secs(15),
                proto::read_frame(&mut self.read, self.max_frame),
            )
            .await
            .map_err(|_| ReplayError::Transport)??;
            let (tag, payload) = match frame {
                Some(f) => f,
                None => return Err(ReplayError::Transport),
            };
            match tag {
                b'Z' => return Ok(()),
                b'S' => {
                    if let Some((k, v)) = proto::parse_parameter_status(&payload) {
                        self.params.insert(k, v);
                    }
                }
                b'N' => {}
                _ => return Err(ReplayError::Transport),
            }
        }
    }

    /// Ensure a recorded client `Parse` exists on this backend:
    /// scrub any same-named statement with an internal Close,
    /// then send the Parse + Flush and swallow the ParseComplete.
    /// The scrub keeps replay overwrite-shaped now that backends
    /// answer 42P05 to a duplicate named Parse (#634 follow-up);
    /// the gateway's per-backend hash map remains the authority
    /// on presence for the skip decision at call sites.
    /// `Err(ReplayError::Rejected)` = backend answered an
    /// ErrorResponse (alive, but cannot parse it here now); the
    /// connection is left in the error-skip state, so callers
    /// discard it rather than reuse it.
    pub async fn ensure_statement(&mut self, parse_frame: &[u8]) -> Result<(), ReplayError> {
        // Parse frame layout: tag + len + payload(name\0sql\0...).
        if parse_frame.len() > 5 {
            let payload = &parse_frame[5..];
            if let Some(end) = payload.iter().position(|&b| b == 0) {
                if let Ok(name) = std::str::from_utf8(&payload[..end]) {
                    if !name.is_empty() {
                        self.close_statement(name).await?;
                    }
                }
            }
        }
        self.write_raw(parse_frame).await?;
        self.write_frame(b'H', &[]).await?;
        loop {
            let frame = tokio::time::timeout(
                Duration::from_secs(15),
                proto::read_frame(&mut self.read, self.max_frame),
            )
            .await
            .map_err(|_| ReplayError::Transport)??;
            let (tag, payload) = match frame {
                Some(f) => f,
                None => return Err(ReplayError::Transport),
            };
            match tag {
                b'1' => return Ok(()),
                // Defensive: a CloseComplete can only arrive here
                // if frames raced; swallow it like other noise.
                b'3' => {}
                b'E' => {
                    let (code, msg) = parse_error_fields(&payload);
                    return Err(ReplayError::Rejected { code, message: msg });
                }
                b'S' => {
                    if let Some((k, v)) = proto::parse_parameter_status(&payload) {
                        self.params.insert(k, v);
                    }
                }
                b'N' => {}
                _ => {
                    return Err(ReplayError::Transport);
                }
            }
        }
    }

    /// Close this connection's write side (drop semantics for the rest).
    pub async fn close(&mut self) {
        let _ = self.write.shutdown().await;
    }
}

impl From<GwError> for EngineError {
    fn from(e: GwError) -> Self {
        EngineError::Repl(format!("gateway backend: {e}"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn options_filter_removes_consistency() {
        assert_eq!(
            filter_options("-c esuyo.consistency=leader -c work_mem=64MB"),
            "-c work_mem=64MB"
        );
        assert_eq!(
            filter_options("-c search_path=public"),
            "-c search_path=public"
        );
        assert_eq!(filter_options(""), "");
    }

    #[test]
    fn error_fields_parse() {
        let frame = proto::msg_error_response("42P01", "ERROR", "missing");
        let payload = &frame[5..];
        assert_eq!(
            parse_error_fields(payload),
            ("42P01".to_string(), "missing".to_string())
        );
    }
}
