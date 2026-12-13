//! Tokio TCP replication transport: challenge/HMAC handshake, follower
//! subscription with entries/heartbeat/ack, resumable snapshot catch-up,
//! and the signed admin protocol served on the same listener.
//!
//! Frame: `[len u32 LE][type u8][payload]` where `len = 1 + payload.len()`.

use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::log::{decode_frame_bytes, encode_frame_bytes};
use super::snapshot::{create_snapshot, SnapshotManifest, SnapshotReceiver};
use super::state::{ReplState, Role};
use crate::error::{Error, Result};

pub const PROTO_VERSION: u32 = 1;

const MSG_CHALLENGE: u8 = 1;
const MSG_HELLO: u8 = 2;
const MSG_WELCOME: u8 = 3;
const MSG_SUBSCRIBE: u8 = 4;
const MSG_ENTRIES: u8 = 5;
const MSG_HEARTBEAT: u8 = 6;
const MSG_ACK: u8 = 7;
const MSG_SNAPSHOT_MANIFEST: u8 = 8;
const MSG_SNAPSHOT_FILE: u8 = 9;
const MSG_SNAPSHOT_DONE: u8 = 10;
pub(crate) const MSG_ERROR: u8 = 11;
const MSG_ADMIN_REQUEST: u8 = 12;
const MSG_ADMIN_RESPONSE: u8 = 13;
const MSG_FETCH: u8 = 14;
/// Phase 6 Raft RPCs (one RPC per short-lived connection, after the
/// standard Challenge/Hello/Welcome handshake). Payloads are serde
/// JSON of the Openraft RPC types; `--raft-proxy-peer` nemesis proxies
/// forward these frames byte-for-byte.
pub const MSG_RAFT_APPEND_REQ: u8 = 20;
pub const MSG_RAFT_APPEND_RESP: u8 = 21;
pub const MSG_RAFT_VOTE_REQ: u8 = 22;
pub const MSG_RAFT_VOTE_RESP: u8 = 23;
pub const MSG_RAFT_SNAPSHOT_REQ: u8 = 24;
pub const MSG_RAFT_SNAPSHOT_RESP: u8 = 25;

const MAX_FRAME: usize = 256 * 1024 * 1024;

// ---------------------------------------------------------------------
// Encoding helpers
// ---------------------------------------------------------------------
fn w_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn w_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}
fn w_str(out: &mut Vec<u8>, s: &str) {
    w_u32(out, s.len() as u32);
    out.extend_from_slice(s.as_bytes());
}
fn w_bytes(out: &mut Vec<u8>, b: &[u8]) {
    w_u32(out, b.len() as u32);
    out.extend_from_slice(b);
}

pub(crate) struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}
impl<'a> Reader<'a> {
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        Reader { buf, pos: 0 }
    }
    pub(crate) fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if self.buf.len().saturating_sub(self.pos) < n {
            return Err(Error::Repl("truncated replication frame payload".into()));
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(s)
    }
    pub(crate) fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    pub(crate) fn u32(&mut self) -> Result<u32> {
        let b = self.take(4)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }
    pub(crate) fn u64(&mut self) -> Result<u64> {
        let b = self.take(8)?;
        Ok(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }
    pub(crate) fn string(&mut self) -> Result<String> {
        let len = self.u32()? as usize;
        let b = self.take(len)?;
        String::from_utf8(b.to_vec())
            .map_err(|e| Error::Repl(format!("bad utf8 in repl frame: {e}")))
    }
    pub(crate) fn bytes(&mut self) -> Result<Vec<u8>> {
        let len = self.u32()? as usize;
        Ok(self.take(len)?.to_vec())
    }
    pub(crate) fn rest(&self) -> &'a [u8] {
        &self.buf[self.pos..]
    }
    pub(crate) fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }
}

pub(crate) async fn write_frame<W>(w: &mut W, ty: u8, payload: &[u8]) -> Result<()>
where
    W: tokio::io::AsyncWrite + Unpin + Send,
{
    // Phase 7f (Bug #21): ONE write_all of head+payload. The previous
    // two writes let Nagle hold the payload until the 5-byte head was
    // ACKed, and delayed ACKs on the peer turned that into a ~40 ms
    // stall per frame on Linux loopback.
    let len = (payload.len() + 1) as u32;
    let mut buf = Vec::with_capacity(4 + 1 + payload.len());
    buf.extend_from_slice(&len.to_le_bytes());
    buf.push(ty);
    buf.extend_from_slice(payload);
    w.write_all(&buf).await.map_err(Error::Io)?;
    w.flush().await.map_err(Error::Io)?;
    Ok(())
}

pub(crate) async fn read_frame<R>(r: &mut R) -> Result<Option<(u8, Vec<u8>)>>
where
    R: tokio::io::AsyncRead + Unpin + Send,
{
    let mut len_buf = [0u8; 4];
    match r.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(Error::Io(e)),
    }
    let len = u32::from_le_bytes(len_buf) as usize;
    if len == 0 || len > MAX_FRAME {
        return Err(Error::Repl(format!(
            "invalid replication frame length {len}"
        )));
    }
    let mut body = vec![0u8; len];
    r.read_exact(&mut body).await.map_err(Error::Io)?;
    let ty = body[0];
    Ok(Some((ty, body[1..].to_vec())))
}

fn parse_snapshot_manifest(body: &[u8]) -> Result<SnapshotManifest> {
    let mut r = Reader::new(body);
    let seq = r.u64()?;
    let term = r.u64()?;
    let count = r.u32()? as usize;
    // Finding 7: each entry is at least 16 bytes on the wire
    // (crc u32 + len u64 + path-length u32); reject counts that
    // cannot fit the frame before allocating by the count.
    if count > r.remaining() / 16 {
        return Err(Error::Repl(format!(
            "snapshot manifest entry count {count} exceeds frame payload"
        )));
    }
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        let crc = r.u32()?;
        let len = r.u64()?;
        let path = r.string()?;
        entries.push(super::snapshot::SnapshotEntry { path, len, crc });
    }
    Ok(SnapshotManifest { seq, term, entries })
}

pub(crate) fn hmac_proof(secret: &[u8], nonce: &[u8], node_id: &str, term: u64) -> Vec<u8> {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;
    type HmacSha256 = Hmac<Sha256>;
    let mut mac = match HmacSha256::new_from_slice(secret) {
        Ok(m) => m,
        Err(e) => return format!("hmac init failed: {e}").into_bytes(),
    };
    mac.update(nonce);
    mac.update(node_id.as_bytes());
    mac.update(&term.to_le_bytes());
    mac.finalize().into_bytes().to_vec()
}

pub(crate) fn random_nonce() -> Result<Vec<u8>> {
    // OS RNG; fail closed (handshake nonces must be unpredictable).
    crate::rng::fill_vec(32).map_err(|e| Error::Repl(format!("OS RNG unavailable: {e}")))
}

pub fn read_secret_file(path: &std::path::Path) -> Result<Vec<u8>> {
    let raw = std::fs::read(path).map_err(|e| {
        Error::Repl(format!(
            "cannot read cluster secret file {}: {e}",
            path.display()
        ))
    })?;
    let trimmed = match raw.strip_suffix(b"\r\n") {
        Some(s) => s,
        None => raw.strip_suffix(b"\n").unwrap_or(&raw),
    };
    if trimmed.is_empty() {
        return Err(Error::Repl("cluster secret file is empty".into()));
    }
    Ok(trimmed.to_vec())
}

// ---------------------------------------------------------------------
// Node handle / config
// ---------------------------------------------------------------------
#[derive(Debug, Clone)]
pub struct NodeConfig {
    pub secret: Option<Vec<u8>>,
    pub listen_addr: Option<String>,
    /// Leader `host:port` to follow (follower loop runs while role=Replica).
    pub follow_addr: Option<String>,
}

pub struct NodeHandle {
    tasks: Vec<tokio::task::JoinHandle<()>>,
    /// Live accepted-connection tasks (Phase 7f): tracked so
    /// `shutdown` aborts them too. Previously connection tasks were
    /// detached spawns: after a (simulated or real) node restart the
    /// zombie connections kept answering RPCs from the dead core
    /// with instant Fatal errors — transport-successful replies that
    /// let a peer's cached session stay poisoned forever, so
    /// AppendEntries never reached the restarted node.
    conns: Arc<std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>>,
    repl_addr: Option<std::net::SocketAddr>,
}

impl Drop for NodeHandle {
    fn drop(&mut self) {
        for t in &self.tasks {
            t.abort();
        }
        if let Ok(mut conns) = self.conns.lock() {
            for t in conns.drain(..) {
                t.abort();
            }
        }
    }
}

impl NodeHandle {
    pub fn shutdown(self) {
        for t in &self.tasks {
            t.abort();
        }
        if let Ok(mut conns) = self.conns.lock() {
            for t in conns.drain(..) {
                t.abort();
            }
        }
    }
    /// Bound repl listener address, when serving.
    pub fn repl_addr(&self) -> Option<std::net::SocketAddr> {
        self.repl_addr
    }
}

/// Start the repl listener (if configured) and the follower loop (if a
/// leader address is configured). The follower loop pauses while this
/// node's role is Leader, so a later admin `demote` resumes following.
pub async fn start_node(
    engine: Arc<crate::Engine>,
    state: Arc<ReplState>,
    config: NodeConfig,
) -> Result<NodeHandle> {
    engine.init_replication()?;
    let mut tasks = Vec::new();
    let conns: Arc<std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut repl_addr = None;
    if let Some(addr) = &config.listen_addr {
        let bind: std::net::SocketAddr = addr
            .parse()
            .map_err(|e| Error::Repl(format!("bad repl listen address {addr:?}: {e}")))?;
        if config.secret.is_none() && !bind.ip().is_loopback() {
            return Err(Error::Repl(
                "refusing to serve replication without a cluster secret on a non-loopback address"
                    .into(),
            ));
        }
        let listener = TcpListener::bind(bind).await.map_err(Error::Io)?;
        repl_addr = listener.local_addr().ok();
        let eng = Arc::clone(&engine);
        let st = Arc::clone(&state);
        let secret = config.secret.clone();
        let conn_registry = Arc::clone(&conns);
        tasks.push(tokio::spawn(async move {
            serve_listener(listener, eng, st, secret, conn_registry).await;
        }));
    }
    if let Some(leader) = &config.follow_addr {
        let eng = Arc::clone(&engine);
        let st = Arc::clone(&state);
        let secret = config.secret.clone();
        let leader = leader.clone();
        tasks.push(tokio::spawn(async move {
            follower_loop(eng, st, secret, leader).await;
        }));
    }
    Ok(NodeHandle {
        tasks,
        conns,
        repl_addr,
    })
}

async fn serve_listener(
    listener: TcpListener,
    engine: Arc<crate::Engine>,
    state: Arc<ReplState>,
    secret: Option<Vec<u8>>,
    conn_registry: Arc<std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>>,
) {
    loop {
        match listener.accept().await {
            Ok((stream, peer)) => {
                // Phase 7f (Bug #21): repl frames are small and
                // latency-critical; Nagle + delayed ACK stalls them.
                let _ = stream.set_nodelay(true);
                let eng = Arc::clone(&engine);
                let st = Arc::clone(&state);
                let sec = secret.clone();
                let handle = tokio::spawn(async move {
                    let _ = handle_conn(stream, peer, eng, st, sec).await;
                });
                // Tracked so NodeHandle::shutdown drops the socket
                // (see NodeHandle::conns); finished handles pruned.
                if let Ok(mut conns) = conn_registry.lock() {
                    conns.retain(|t| !t.is_finished());
                    conns.push(handle);
                }
            }
            Err(_) => continue,
        }
    }
}

struct HelloInfo {
    node_id: String,
}

async fn do_handshake_server(
    read: &mut tokio::net::tcp::OwnedReadHalf,
    write: &mut tokio::net::tcp::OwnedWriteHalf,
    state: &ReplState,
    secret: &Option<Vec<u8>>,
    peer_is_loopback: bool,
) -> Result<HelloInfo> {
    let nonce = random_nonce()?;
    let term = state.term();
    let mut payload = Vec::new();
    payload.extend_from_slice(&nonce);
    w_u64(&mut payload, term);
    w_str(&mut payload, &state.node_id());
    write_frame(write, MSG_CHALLENGE, &payload).await?;
    let frame = tokio::time::timeout(Duration::from_secs(10), read_frame(read))
        .await
        .map_err(|_| Error::Repl("handshake timeout".into()))??;
    let (ty, body) = match frame {
        Some(f) => f,
        None => return Err(Error::Repl("connection closed during handshake".into())),
    };
    if ty != MSG_HELLO {
        return Err(Error::Repl(format!(
            "expected Hello, got message type {ty}"
        )));
    }
    let mut r = Reader::new(&body);
    let proto = r.u32()?;
    if proto != PROTO_VERSION {
        return Err(Error::Repl(format!(
            "unsupported replication protocol version {proto}"
        )));
    }
    let hello_term = r.u64()?;
    let proof = r.bytes()?;
    let node_id = r.string()?;
    match secret {
        Some(sec) => {
            let expected = hmac_proof(sec, &nonce, &node_id, hello_term);
            if !crate::rng::constant_time_eq(&expected, &proof) {
                let mut err = Vec::new();
                w_str(&mut err, "authentication failed");
                let _ = write_frame(write, MSG_ERROR, &err).await;
                return Err(Error::Repl("replication authentication failed".into()));
            }
        }
        None => {
            if !peer_is_loopback {
                return Err(Error::Repl(
                    "no cluster secret configured; refusing non-loopback peer".into(),
                ));
            }
        }
    }
    // Welcome.
    let (applied, first, last) = {
        let (a, f, l) = match state.wal() {
            Some(w) => (state.applied_seq(), w.first_seq(), w.last_seq()),
            None => (state.applied_seq(), 0, 0),
        };
        (a, f, l)
    };
    let mut welcome = Vec::new();
    w_u64(&mut welcome, state.term());
    w_u64(&mut welcome, applied);
    w_u64(&mut welcome, first);
    w_u64(&mut welcome, last);
    w_str(&mut welcome, &state.node_id());
    write_frame(write, MSG_WELCOME, &welcome).await?;
    Ok(HelloInfo { node_id })
}

async fn handle_conn(
    stream: TcpStream,
    peer: std::net::SocketAddr,
    engine: Arc<crate::Engine>,
    state: Arc<ReplState>,
    secret: Option<Vec<u8>>,
) -> Result<()> {
    let (mut read, mut write) = stream.into_split();
    let hello = do_handshake_server(
        &mut read,
        &mut write,
        &state,
        &secret,
        peer.ip().is_loopback(),
    )
    .await?;
    // First client message: Subscribe or AdminRequest.
    let frame = match read_frame(&mut read).await? {
        Some(f) => f,
        None => return Ok(()),
    };
    let (mut ty, mut body) = frame;
    // Phase 7f (Bug #21): Raft RPCs reuse the connection — loop here
    // for the peer's next RPC instead of closing after one reply (the
    // client caches its session; a fresh TCP+HMAC handshake per RPC
    // cost several small-frame round trips per commit). An error
    // reply still closes the connection (garbage in, drop out).
    while matches!(
        ty,
        MSG_RAFT_APPEND_REQ | MSG_RAFT_VOTE_REQ | MSG_RAFT_SNAPSHOT_REQ
    ) {
        let runtime = engine.raft_runtime();
        match runtime {
            Some(rt) => match rt.raft_rpc(ty, &body).await {
                Ok((resp_ty, payload)) => {
                    if write_frame(&mut write, resp_ty, &payload).await.is_err() {
                        return Ok(());
                    }
                }
                Err(msg) => {
                    let mut payload = Vec::new();
                    w_str(&mut payload, &msg);
                    let _ = write_frame(&mut write, MSG_ERROR, &payload).await;
                    return Ok(());
                }
            },
            None => {
                let mut payload = Vec::new();
                w_str(&mut payload, "raft not enabled on this node");
                let _ = write_frame(&mut write, MSG_ERROR, &payload).await;
                return Ok(());
            }
        }
        match read_frame(&mut read).await? {
            Some((next_ty, next_body)) => {
                ty = next_ty;
                body = next_body;
            }
            None => return Ok(()),
        }
    }
    if ty == MSG_ADMIN_REQUEST {
        let mut r = Reader::new(&body);
        let op = r.string()?;
        let arg = r.string()?;
        let reply = execute_admin(&engine, &state, &op, &arg).await;
        let mut payload = Vec::new();
        w_str(&mut payload, &reply);
        write_frame(&mut write, MSG_ADMIN_RESPONSE, &payload).await?;
        return Ok(());
    }
    if ty != MSG_SUBSCRIBE {
        return Err(Error::Repl(format!("expected Subscribe/Admin, got {ty}")));
    }
    let mut r = Reader::new(&body);
    let mut from_seq = r.u64()?;
    let _client_term = r.u64()?;
    let mut force_snapshot = r.u8()? != 0;
    let _ = r.string().unwrap_or_default();

    // Dedicated reader task forwards follower frames (Ack / Subscribe /
    // Fetch) over a bounded channel, so this loop can wait on *either*
    // the socket or new WAL records without cancelling a partially-read
    // frame. New records wake us via the WAL append Notify immediately
    // (Phase 5b: this replaces the old 100 ms tick poll, which added
    // ~100 ms to every `ack=replicas=1` statement).
    let (frame_tx, mut frame_rx) = tokio::sync::mpsc::channel::<(u8, Vec<u8>)>(64);
    let reader_handle = tokio::spawn(async move {
        let mut rdr = read;
        while let Ok(Some(f)) = read_frame(&mut rdr).await {
            if frame_tx.send(f).await.is_err() {
                break;
            }
        }
    });

    'outer: loop {
        let wal = match state.wal() {
            Some(w) => w,
            None => {
                let mut err = Vec::new();
                w_str(&mut err, "leader WAL not open");
                let _ = write_frame(&mut write, MSG_ERROR, &err).await;
                break 'outer;
            }
        };
        let wal_first = wal.first_seq();
        if force_snapshot || from_seq < wal_first {
            match send_snapshot(&engine, &state, &mut write).await {
                Ok(true) => {}
                _ => break 'outer,
            }
            from_seq = state.applied_seq() + 1;
            force_snapshot = false;
            continue 'outer;
        }
        // Ship only records the leader has *applied* locally
        // (`seq <= applied_seq`). WAL append alone is not enough: a
        // record whose leader apply failed (and which rollback may
        // still truncate, or which is retained under outcome-unknown
        // semantics) must never reach a replica. Apply advances wake
        // this loop via the WAL notify (see `apply_log_record_inner`).
        let applied_cap = state.applied_seq();
        let records: Vec<_> = wal
            .read_from(from_seq.saturating_sub(1), 128)
            .unwrap_or_default()
            .into_iter()
            .filter(|r| r.seq <= applied_cap)
            .collect();
        if !records.is_empty() {
            let mut payload = Vec::new();
            w_u32(&mut payload, records.len() as u32);
            for rec in &records {
                if let Ok(bytes) = encode_frame_bytes(rec) {
                    w_bytes(&mut payload, &bytes);
                }
            }
            if write_frame(&mut write, MSG_ENTRIES, &payload)
                .await
                .is_err()
            {
                break 'outer;
            }
            from_seq = records.last().map(|r| r.seq + 1).unwrap_or(from_seq);
            // Loop immediately: more records may already be queued, and
            // the follower acks each Entries frame right after applying
            // it (handled in the idle wait below).
            continue 'outer;
        }
        // Idle: register the WAL waiter *before* rechecking, so an
        // append racing the check cannot be lost, then wait on socket
        // frames, WAL appends, or the 100 ms heartbeat cadence.
        let notify = wal.append_notify();
        let notified = notify.notified();
        tokio::pin!(notified);
        let _ = notified.as_mut().enable();
        if wal
            .read_from(from_seq.saturating_sub(1), 1)
            .unwrap_or_default()
            .first()
            .is_some_and(|r| r.seq <= state.applied_seq())
        {
            continue 'outer;
        }
        tokio::select! {
            maybe = frame_rx.recv() => {
                match maybe {
                    None => break 'outer,
                    Some((mty, mbody)) => {
                        if mty == MSG_ACK {
                            let mut rr = Reader::new(&mbody);
                            if let (Ok(acked), Ok(t)) = (rr.u64(), rr.u64()) {
                                let nid = rr.string().unwrap_or_else(|_| hello.node_id.clone());
                                state.note_replica_ack(&nid, acked, t);
                            }
                        } else if mty == MSG_SUBSCRIBE {
                            let mut rr = Reader::new(&mbody);
                            if let Ok(f) = rr.u64() {
                                from_seq = f;
                            }
                            let _ = rr.u64();
                            if let Ok(fl) = rr.u8() {
                                force_snapshot = fl != 0;
                            }
                        } else if mty == MSG_FETCH {
                            // Pull hint: loop top rechecks the WAL now.
                        } else {
                            break 'outer;
                        }
                    }
                }
            }
            _ = &mut notified => {
                // New WAL record(s): loop top streams them at once.
            }
            _ = tokio::time::sleep(Duration::from_millis(100)) => {
                let mut hb = Vec::new();
                w_u64(&mut hb, state.term());
                w_u64(&mut hb, wal.last_seq());
                if write_frame(&mut write, MSG_HEARTBEAT, &hb).await.is_err() {
                    break 'outer;
                }
            }
        }
    }
    reader_handle.abort();
    Ok(())
}

async fn send_snapshot(
    engine: &Arc<crate::Engine>,
    state: &Arc<ReplState>,
    write: &mut tokio::net::tcp::OwnedWriteHalf,
) -> Result<bool> {
    let root = match engine.root() {
        Some(r) => r.to_path_buf(),
        None => {
            let mut err = Vec::new();
            w_str(&mut err, "snapshots require an on-disk leader");
            let _ = write_frame(write, MSG_ERROR, &err).await;
            return Ok(false);
        }
    };
    let snap_dir = root.join(".snapshots").join(format!(
        "snap-{}-{}",
        std::process::id(),
        random_nonce_suffix()?
    ));
    let eng = Arc::clone(engine);
    let st = Arc::clone(state);
    let dir_clone = snap_dir.clone();
    let manifest =
        match tokio::task::spawn_blocking(move || create_snapshot(&eng, &st, &dir_clone)).await {
            Ok(Ok(m)) => m,
            Ok(Err(e)) => {
                let mut err = Vec::new();
                w_str(&mut err, &format!("snapshot creation failed: {e}"));
                let _ = write_frame(write, MSG_ERROR, &err).await;
                return Ok(false);
            }
            Err(e) => {
                let mut err = Vec::new();
                w_str(&mut err, &format!("snapshot task failed: {e}"));
                let _ = write_frame(write, MSG_ERROR, &err).await;
                return Ok(false);
            }
        };
    // Manifest payload.
    let mut payload = Vec::new();
    w_u64(&mut payload, manifest.seq);
    w_u64(&mut payload, manifest.term);
    w_u32(&mut payload, manifest.entries.len() as u32);
    for e in &manifest.entries {
        w_u32(&mut payload, e.crc);
        w_u64(&mut payload, e.len);
        w_str(&mut payload, &e.path);
    }
    if write_frame(write, MSG_SNAPSHOT_MANIFEST, &payload)
        .await
        .is_err()
    {
        let _ = std::fs::remove_dir_all(&snap_dir);
        return Ok(false);
    }
    for e in &manifest.entries {
        let bytes = match std::fs::read(snap_dir.join(&e.path)) {
            Ok(b) => b,
            Err(_) => continue,
        };
        let mut fp = Vec::new();
        w_str(&mut fp, &e.path);
        // data is the rest of the payload (no length prefix needed; frame bounds it)
        fp.extend_from_slice(&bytes);
        if write_frame(write, MSG_SNAPSHOT_FILE, &fp).await.is_err() {
            let _ = std::fs::remove_dir_all(&snap_dir);
            return Ok(false);
        }
    }
    let mut done = Vec::new();
    w_u64(&mut done, manifest.seq);
    let _ = write_frame(write, MSG_SNAPSHOT_DONE, &done).await;
    let _ = std::fs::remove_dir_all(&snap_dir);
    Ok(true)
}

fn random_nonce_suffix() -> Result<u64> {
    let n = random_nonce()?;
    Ok(u64::from_le_bytes([
        n[0], n[1], n[2], n[3], n[4], n[5], n[6], n[7],
    ]))
}

async fn execute_admin(engine: &crate::Engine, state: &ReplState, op: &str, arg: &str) -> String {
    if state.is_raft_mode() {
        // Phase 6: manual promote/demote/compact are disabled; Raft
        // membership changes and snapshot triggering go through the
        // Raft runtime's bridge loop.
        match op {
            "status" => return state.status_text(),
            "promote" | "demote" => {
                return "error: manual promote/demote is disabled in raft mode; leader election is automatic".to_string();
            }
            "compact" | "snapshot" | "add-node" | "remove-node" => {
                let bridge_op = if op == "compact" { "snapshot" } else { op };
                return match engine.raft_runtime() {
                    Some(rt) => match rt.admin_async(bridge_op, arg).await {
                        Ok(s) => s,
                        Err(e) => {
                            if e.starts_with("error:") {
                                e
                            } else {
                                format!("error: {e}")
                            }
                        }
                    },
                    None => "error: raft runtime not started".to_string(),
                };
            }
            other => return format!("error: unknown admin operation {other:?}"),
        }
    }
    match op {
        "status" => state.status_text(),
        "promote" => match engine.promote() {
            Ok(term) => format!("promoted term={term}"),
            Err(e) => format!("error: {e}"),
        },
        "demote" => match engine.demote(if arg.trim().is_empty() {
            None
        } else {
            Some(arg.trim().to_string())
        }) {
            Ok(()) => "demoted".to_string(),
            Err(e) => format!("error: {e}"),
        },
        "compact" => match state.wal() {
            Some(wal) => {
                let before = state.applied_seq();
                match wal.compact_before(before) {
                    Ok(()) => format!("compacted before seq {before}"),
                    Err(e) => format!("error: {e}"),
                }
            }
            None => "error: wal not open".to_string(),
        },
        other => format!("error: unknown admin operation {other:?}"),
    }
}

// ---------------------------------------------------------------------
// Client handshake (shared by follower + admin)
// ---------------------------------------------------------------------
pub(crate) struct ClientSession {
    pub(crate) read: tokio::net::tcp::OwnedReadHalf,
    pub(crate) write: tokio::net::tcp::OwnedWriteHalf,
    pub(crate) welcome_term: u64,
    pub(crate) welcome_node_id: String,
}

async fn connect_client(
    addr: &str,
    secret: &Option<Vec<u8>>,
    node_id: &str,
    term: u64,
) -> Result<ClientSession> {
    let stream = TcpStream::connect(addr).await.map_err(Error::Io)?;
    connect_client_on_stream(secret, node_id, term, stream).await
}

pub(crate) async fn connect_client_on_stream(
    secret: &Option<Vec<u8>>,
    node_id: &str,
    term: u64,
    stream: TcpStream,
) -> Result<ClientSession> {
    // Phase 7f (Bug #21): see serve_listener — every repl socket is
    // NODELAY (the gateway/PG sockets already were; repl was not).
    let _ = stream.set_nodelay(true);
    let (mut read, mut write) = stream.into_split();
    let frame = tokio::time::timeout(Duration::from_secs(10), read_frame(&mut read))
        .await
        .map_err(|_| Error::Repl("repl handshake timeout waiting for challenge".into()))??;
    let (ty, body) = match frame {
        Some(f) => f,
        None => return Err(Error::Repl("repl server closed during handshake".into())),
    };
    if ty != MSG_CHALLENGE {
        return Err(Error::Repl(format!("expected Challenge, got {ty}")));
    }
    let mut r = Reader::new(&body);
    let nonce = r.take(32)?.to_vec();
    let _server_term = r.u64()?;
    let _server_node = r.string().unwrap_or_default();
    let proof = match secret {
        Some(sec) => hmac_proof(sec, &nonce, node_id, term),
        None => vec![0u8; 32],
    };
    let mut hello = Vec::new();
    w_u32(&mut hello, PROTO_VERSION);
    w_u64(&mut hello, term);
    w_bytes(&mut hello, &proof);
    w_str(&mut hello, node_id);
    write_frame(&mut write, MSG_HELLO, &hello).await?;
    let frame2 = tokio::time::timeout(Duration::from_secs(10), read_frame(&mut read))
        .await
        .map_err(|_| Error::Repl("repl handshake timeout waiting for welcome".into()))??;
    let (ty2, body2) = match frame2 {
        Some(f) => f,
        None => return Err(Error::Repl("repl server closed after hello".into())),
    };
    if ty2 == MSG_ERROR {
        let mut rr = Reader::new(&body2);
        let msg = rr
            .string()
            .unwrap_or_else(|_| "authentication failed".into());
        return Err(Error::Repl(msg));
    }
    if ty2 != MSG_WELCOME {
        return Err(Error::Repl(format!("expected Welcome, got {ty2}")));
    }
    let mut rr = Reader::new(&body2);
    let welcome_term = rr.u64()?;
    let _applied = rr.u64()?;
    let _first = rr.u64()?;
    let _last = rr.u64()?;
    let welcome_node_id = rr.string().unwrap_or_default();
    Ok(ClientSession {
        read,
        write,
        welcome_term,
        welcome_node_id,
    })
}

fn subscribe_payload(from_seq: u64, term: u64, force_snapshot: bool, node_id: &str) -> Vec<u8> {
    let mut p = Vec::new();
    w_u64(&mut p, from_seq);
    w_u64(&mut p, term);
    p.push(if force_snapshot { 1 } else { 0 });
    w_str(&mut p, node_id);
    p
}

fn ack_payload(node_id: &str, acked: u64, term: u64) -> Vec<u8> {
    let mut p = Vec::new();
    w_u64(&mut p, acked);
    w_u64(&mut p, term);
    w_str(&mut p, node_id);
    p
}

fn is_diverged_local(state: &ReplState, snap_seq: u64, snap_term: u64) -> bool {
    let wal = match state.wal() {
        Some(w) => w,
        None => return false,
    };
    let local_last = wal.last_seq();
    if local_last > snap_seq {
        // Local history extends beyond the snapshot point.
        if let Some(t) = wal.term_at(snap_seq.max(1)) {
            if snap_seq >= 1 && t != snap_term {
                return true;
            }
        }
        return true;
    }
    if snap_seq >= 1 && local_last >= 1 {
        if let Some(t) = wal.term_at(snap_seq.min(local_last)) {
            if t != snap_term {
                return true;
            }
        }
    }
    false
}

async fn follower_loop(
    engine: Arc<crate::Engine>,
    state: Arc<ReplState>,
    secret: Option<Vec<u8>>,
    leader_addr: String,
) {
    loop {
        match state.role() {
            Role::Leader | Role::Standalone | Role::Fenced => {
                tokio::time::sleep(Duration::from_millis(150)).await;
                continue;
            }
            Role::Replica => {}
        }
        match follower_session(&engine, &state, &secret, &leader_addr).await {
            Ok(()) => {}
            Err(e) => {
                if std::env::var_os("ESUYO_REPL_DEBUG").is_some() {
                    eprintln!("[repl] follower session ended: {e}");
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn follower_session(
    engine: &Arc<crate::Engine>,
    state: &Arc<ReplState>,
    secret: &Option<Vec<u8>>,
    leader_addr: &str,
) -> Result<()> {
    let mut session = connect_client(leader_addr, secret, &state.node_id(), state.term()).await?;
    let _ = state.set_term(session.welcome_term);
    let _ = state.set_leader_addr(Some(leader_addr.to_string()));
    let from = state.applied_seq() + 1;
    write_frame(
        &mut session.write,
        MSG_SUBSCRIBE,
        &subscribe_payload(from, state.term(), false, &state.node_id()),
    )
    .await?;
    let mut receiver: Option<SnapshotReceiver> = None;
    let mut force_snapshot_next = false;
    loop {
        if state.role() != Role::Replica {
            return Ok(());
        }
        let frame = match tokio::time::timeout(
            Duration::from_secs(30),
            read_frame(&mut session.read),
        )
        .await
        {
            Ok(Ok(f)) => f,
            Ok(Err(e)) => return Err(e),
            Err(_) => {
                // Idle: nudge with a fetch.
                let _ = write_frame(
                    &mut session.write,
                    MSG_FETCH,
                    &subscribe_payload(
                        state.applied_seq() + 1,
                        state.term(),
                        false,
                        &state.node_id(),
                    ),
                )
                .await;
                continue;
            }
        };
        let (ty, body) = match frame {
            Some(f) => f,
            None => return Ok(()),
        };
        match ty {
            MSG_ENTRIES => {
                let mut r = Reader::new(&body);
                let count = r.u32().unwrap_or(0);
                let mut diverged = false;
                for _ in 0..count {
                    let frame_bytes = match r.bytes() {
                        Ok(b) => b,
                        Err(_) => break,
                    };
                    let record = match decode_frame_bytes(&frame_bytes) {
                        Ok(Some(rec)) => rec,
                        Ok(None) => continue,
                        Err(_) => continue,
                    };
                    // Divergence: overlapping seq with a different term.
                    if record.seq <= state.applied_seq() {
                        if let Some(wal) = state.wal() {
                            if let Some(t) = wal.term_at(record.seq) {
                                if t != record.term {
                                    diverged = true;
                                    break;
                                }
                            }
                        }
                        continue;
                    }
                    if let Some(wal) = state.wal() {
                        match wal.append_at(&record) {
                            Ok(_) => {}
                            Err(Error::LogGap(_)) => {
                                // Out of order: will resubscribe below.
                                continue;
                            }
                            Err(Error::CorruptLog(_)) => {
                                // Term mismatch at an overlapping seq:
                                // divergent local history. Re-bootstrap
                                // from a leader snapshot.
                                diverged = true;
                                break;
                            }
                            Err(e) => return Err(e),
                        }
                    } else {
                        return Err(Error::Repl("follower WAL not open".into()));
                    }
                    match engine.apply_log_record(&record) {
                        Ok(()) => {}
                        Err(Error::LogGap(_)) => {
                            // Store position moved (e.g. torn recovery needed
                            // a resubscribe); ask leader to resend from here.
                            continue;
                        }
                        Err(e) => return Err(e),
                    }
                    if record.term > state.term() {
                        let _ = state.set_term(record.term);
                    }
                }
                let _ = write_frame(
                    &mut session.write,
                    MSG_ACK,
                    &ack_payload(&state.node_id(), state.applied_seq(), state.term()),
                )
                .await;
                if diverged {
                    force_snapshot_next = true;
                }
                if force_snapshot_next {
                    write_frame(
                        &mut session.write,
                        MSG_SUBSCRIBE,
                        &subscribe_payload(
                            state.applied_seq() + 1,
                            state.term(),
                            true,
                            &state.node_id(),
                        ),
                    )
                    .await?;
                    force_snapshot_next = false;
                }
            }
            MSG_HEARTBEAT => {
                let _ = write_frame(
                    &mut session.write,
                    MSG_ACK,
                    &ack_payload(&state.node_id(), state.applied_seq(), state.term()),
                )
                .await;
            }
            MSG_SNAPSHOT_MANIFEST => {
                let manifest = parse_snapshot_manifest(&body)?;
                let preserve = is_diverged_local(state, manifest.seq, manifest.term);
                receiver = Some(SnapshotReceiver::new(
                    Arc::clone(engine),
                    Arc::clone(state),
                    manifest,
                    preserve,
                )?);
            }
            MSG_SNAPSHOT_FILE => {
                let mut r = Reader::new(&body);
                let path = r.string()?;
                let data = r.rest().to_vec();
                match &receiver {
                    Some(recv) => {
                        recv.receive_file(&path, &data)?;
                    }
                    None => return Err(Error::Repl("snapshot file without manifest".into())),
                }
            }
            MSG_SNAPSHOT_DONE => {
                if let Some(recv) = receiver.take() {
                    let eng2 = recv;
                    match tokio::task::spawn_blocking(move || eng2.finish()).await {
                        Ok(Ok(())) => {}
                        Ok(Err(e)) => return Err(e),
                        Err(e) => {
                            return Err(Error::Repl(format!("snapshot install task failed: {e}")))
                        }
                    }
                }
                write_frame(
                    &mut session.write,
                    MSG_SUBSCRIBE,
                    &subscribe_payload(
                        state.applied_seq() + 1,
                        state.term(),
                        false,
                        &state.node_id(),
                    ),
                )
                .await?;
            }
            MSG_ERROR => {
                let mut r = Reader::new(&body);
                let msg = r.string().unwrap_or_else(|_| "leader error".into());
                return Err(Error::Repl(msg));
            }
            MSG_WELCOME => {}
            _ => {}
        }
    }
}

/// Signed admin command against a repl listener (`status|promote|demote|compact`).
pub async fn admin_command(
    addr: &str,
    secret: &Option<Vec<u8>>,
    node_label: &str,
    op: &str,
    arg: &str,
) -> Result<String> {
    let mut session = connect_client(addr, secret, node_label, 0).await?;
    let mut payload = Vec::new();
    w_str(&mut payload, op);
    w_str(&mut payload, arg);
    write_frame(&mut session.write, MSG_ADMIN_REQUEST, &payload).await?;
    let frame = tokio::time::timeout(Duration::from_secs(30), read_frame(&mut session.read))
        .await
        .map_err(|_| Error::Repl("admin timeout".into()))??;
    let (ty, body) = match frame {
        Some(f) => f,
        None => return Err(Error::Repl("admin connection closed".into())),
    };
    if ty == MSG_ERROR {
        let mut r = Reader::new(&body);
        return Err(Error::Repl(
            r.string().unwrap_or_else(|_| "admin error".into()),
        ));
    }
    let mut r = Reader::new(&body);
    r.string().map_err(|e| match e {
        Error::Repl(m) => Error::Repl(m),
        other => other,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_manifest_rejects_count_beyond_frame() {
        // Regression (Finding 7): count=u32::MAX in a tiny frame used
        // to attempt a count-sized Vec allocation and abort.
        let mut body = Vec::new();
        w_u64(&mut body, 7);
        w_u64(&mut body, 3);
        w_u32(&mut body, u32::MAX);
        assert!(parse_snapshot_manifest(&body).is_err());
        // A valid manifest still parses.
        let mut body = Vec::new();
        w_u64(&mut body, 7);
        w_u64(&mut body, 3);
        w_u32(&mut body, 1);
        w_u32(&mut body, 0xAB);
        w_u64(&mut body, 5);
        w_str(&mut body, "a/b");
        let m = parse_snapshot_manifest(&body).expect("valid manifest");
        assert_eq!(m.seq, 7);
        assert_eq!(m.entries.len(), 1);
        assert_eq!(m.entries[0].path, "a/b");
    }

    #[test]
    fn random_nonce_is_os_random_not_xorshift() {
        // Regression (Finding 2): successive 8-byte blocks of the
        // pre-fix generator were xorshift64 steps of one state.
        let a = random_nonce().expect("os rng");
        let b = random_nonce().expect("os rng");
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
}
