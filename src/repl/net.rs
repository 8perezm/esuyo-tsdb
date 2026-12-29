//! Tokio TCP replication transport: mutual challenge/HMAC handshake,
//! follower subscription with entries/heartbeat/ack, resumable
//! snapshot catch-up, and the signed admin protocol served on the
//! same listener.
//!
//! Protocol **v2** (stop-all upgrade from v1; v1/unauthenticated
//! peers are refused, never negotiated down): the server sends a
//! Challenge with its OS-random nonce, the client answers Hello with
//! its own OS-random nonce and a proof binding *both* nonces, both
//! node ids and both terms, and the server's Welcome carries the
//! matching server proof — so each side proves knowledge of the
//! cluster secret before either acts on the other's word. Per-
//! connection, per-direction keys derived from the secret and the
//! handshake transcript then MAC every subsequent frame
//! (HMAC-SHA256, constant-time compared, monotonic sequence number
//! covered by the MAC): replayed, reordered, reflected, truncated or
//! modified frames fail verification and close the connection.
//! Handshake frames themselves are plain length frames
//! (`[len u32 LE][type u8][payload]`); post-handshake frames are
//! `[len u32 LE][seq u64 LE][type u8][payload][mac 32]` with
//! `len = 8 + 1 + payload.len() + 32`. With no secret configured
//! (loopback only) the same framing/sequence checks run over
//! transcript-derived unauthenticated keys — integrity against
//! accidents, not authentication; a secret-configured side never
//! accepts that mode.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::log::{decode_frame_bytes, encode_frame_bytes};
use super::snapshot::{create_snapshot, SnapshotManifest, SnapshotReceiver};
use super::state::{ReplState, Role};
use crate::error::{Error, Result};
use crate::LogRecord;

/// Replication protocol version. v2 (mutual authentication +
/// per-frame MAC/sequence) replaced v1 (client proof only, CRC-only
/// frames) as a stop-all upgrade. v3 is a further stop-all bump: it
/// carries WAL record kinds 17/18 (DELETE, sequence allocation) and
/// numeric data tags 8/9 that v2 followers cannot decode. A v2 peer
/// silently skipped such records and diverged while ACKing progress;
/// refusing the handshake is the only safe answer. Peers advertising
/// any other version are refused outright — no rolling compatibility,
/// no downgrade path. v4 adds the UUID column data tag 12 and default
/// schema tag 11; a v3 follower cannot decode UUID WAL records and
/// would silently skip them, so the handshake must refuse it. v5 adds
/// WAL record kinds 20 (compress), 21 (vacuum) and 22 (update) plus
/// the per-partition generations they publish; a v4 follower cannot
/// decode those records. The undecodable-record guard already refused
/// them at apply time, but the version check now refuses the peer at
/// the handshake so no mixed-version session ever starts. Peers on
/// any other version are refused outright — no negotiation, no
/// downgrade. v6 (snap1) replaces the single-frame Raft snapshot RPC
/// (whole package in one frame, capped at 256 MiB) with a chunked,
/// file-streamed transfer (frame types 26/27, package format v2): a
/// v5 peer cannot receive or send a snapshot the new way, so the
/// handshake refuses it in both directions instead of erroring
/// mid-transfer. Peers on any other version are refused outright.
/// v7 (disk format v5, issue #214) fences the length-prefixed symbol
/// dictionary format: a v6 peer cannot decode WAL records carrying
/// multi-line symbols into its line-format dictionary, so the handshake
/// refuses mixed pairs in both directions before any frame is exchanged.
/// v8 (disk format v6, issue #226): declared TEXT/VARCHAR columns moved
/// out of the global dictionary into per-partition offsets+blob storage;
/// a v7 peer would misread the new partition files, so the handshake
/// refuses mixed pairs fail-closed.
/// v9 (disk format v7, issue #226 round 2): text blobs gain in-blob
/// dictionary-reference records; a v8 peer would reject/misread such
/// partition files (snapshot install copies them), so mixed pairs are
/// refused fail-closed.
/// v10 (disk format v10, issue #405 step 405-1): WAL frames are v3
/// and carry the proposing leader id; a v9 peer cannot decode them,
/// so mixed pairs are refused fail-closed at the handshake.
/// v11 (disk format v11, issue #404 F1+#456): the `VacuumPartition`
/// record payload changes (source layout + overlay identities and
/// stored pointer CRCs instead of a predicted descriptor); a v10
/// peer would misdecode kind 21, so mixed pairs are refused
/// fail-closed.
/// v12 (issue #485 round 2): kind 21 gains a trailing optional
/// `deleted_min_pos` (disk format stays v11: append-only field,
/// new decoders read legacy frames, old decoders fence loud);
/// mixed pairs refused at the handshake as above.
pub const PROTO_VERSION: u32 = 12;

/// Domain-separation labels for handshake proofs and session-key
/// derivation. Every derived value binds the full transcript
/// (protocol version, both nonces, both terms, both node ids).
const CLIENT_PROOF_LABEL: &[u8] = b"esuyo-repl-v2/client-proof";
const SERVER_PROOF_LABEL: &[u8] = b"esuyo-repl-v2/server-proof";
const CLIENT_TO_SERVER_KEY_LABEL: &[u8] = b"esuyo-repl-v2/client-to-server-key";
const SERVER_TO_CLIENT_KEY_LABEL: &[u8] = b"esuyo-repl-v2/server-to-client-key";

/// Bytes of sequence number / MAC in a post-handshake (secure)
/// frame, and the fixed overhead (`seq + type + mac`) on top of the
/// payload.
const FRAME_SEQ_LEN: usize = 8;
const FRAME_MAC_LEN: usize = 32;
const SECURE_FRAME_OVERHEAD: usize = FRAME_SEQ_LEN + 1 + FRAME_MAC_LEN;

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
/// Legacy single-frame snapshot RPCs (24/25), replaced by the chunked
/// transfer (26/27) in protocol v6. Kept assigned so stale peers/tools
/// fail with a dispatch error instead of type confusion.
pub const MSG_RAFT_SNAPSHOT_REQ: u8 = 24;
pub const MSG_RAFT_SNAPSHOT_RESP: u8 = 25;
pub const MSG_RAFT_SNAPSHOT_CHUNK_REQ: u8 = 26;
pub const MSG_RAFT_SNAPSHOT_CHUNK_RESP: u8 = 27;

const MAX_FRAME: usize = 256 * 1024 * 1024;
/// Limit for handshake frames, which are read from peers that have
/// not authenticated yet: Challenge/Hello/Welcome are a few hundred
/// bytes, so nobody gets to size a large buffer before proving
/// knowledge of the secret.
const MAX_HANDSHAKE_FRAME: usize = 64 * 1024;
/// Hard cap on simultaneous replication listener connections. Legit
/// clusters are tiny (followers + a handful of Raft/admin peers), so
/// this is generous headroom that still stops an unauthenticated or
/// compromised peer from spawning unbounded connection tasks. Long
/// lived Subscribe/Raft sessions count against the cap like any
/// other connection.
const MAX_REPL_CONNECTIONS: usize = 256;
/// A peer that completes the HMAC handshake must send its first
/// authenticated frame promptly; legitimate clients do so immediately.
const FIRST_FRAME_TIMEOUT: Duration = Duration::from_secs(30);
/// Bound for handshake-phase writes (Challenge/Welcome/errors).
const HANDSHAKE_WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/// Per-frame read deadline for secure frames (B1): once a frame
/// header declares a body, the body must complete within this long
/// or the connection is closed. Time BETWEEN frames is not timed
/// here (long-lived Subscribe/Raft sessions stay open across their
/// own recv timeouts). `ESUYO_FRAME_READ_TIMEOUT_SECS` (the same
/// knob as the PG/gateway readers), default 30 s, 0 = off.
fn frame_read_timeout() -> Duration {
    static TIMEOUT: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *TIMEOUT.get_or_init(|| {
        let secs = std::env::var("ESUYO_FRAME_READ_TIMEOUT_SECS")
            .ok()
            .and_then(|v| v.trim().parse::<u64>().ok())
            .unwrap_or(30);
        Duration::from_secs(secs)
    })
}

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

/// Handshake-phase plain frame write (`[len][type][payload]`).
/// Only Challenge/Hello/Welcome (and handshake-phase Error) use this;
/// every post-handshake frame goes through [`write_secure_frame`].
pub(crate) async fn write_plain_frame<W>(w: &mut W, ty: u8, payload: &[u8]) -> Result<()>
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

/// Handshake write with a deadline: a peer that never reads must not
/// pin the connection task (and its connection-cap permit) forever.
pub(crate) async fn write_plain_frame_timeout<W>(w: &mut W, ty: u8, payload: &[u8]) -> Result<()>
where
    W: tokio::io::AsyncWrite + Unpin + Send,
{
    tokio::time::timeout(HANDSHAKE_WRITE_TIMEOUT, write_plain_frame(w, ty, payload))
        .await
        .map_err(|_| Error::Repl("handshake write timeout".into()))?
}

/// Handshake-phase plain frame read. The length is bounds-checked
/// against [`MAX_HANDSHAKE_FRAME`] *before* any allocation sized by it.
pub(crate) async fn read_plain_frame<R>(r: &mut R) -> Result<Option<(u8, Vec<u8>)>>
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
    if len == 0 || len > MAX_HANDSHAKE_FRAME {
        return Err(Error::Repl(format!(
            "invalid replication frame length {len}"
        )));
    }
    let mut body = vec![0u8; len];
    r.read_exact(&mut body).await.map_err(Error::Io)?;
    let ty = body[0];
    Ok(Some((ty, body[1..].to_vec())))
}

// ---------------------------------------------------------------------
// Authenticated framing (post-handshake, current protocol version)
// ---------------------------------------------------------------------

fn hmac256(key: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;
    type HmacSha256 = Hmac<Sha256>;
    let mut mac = HmacSha256::new_from_slice(key)
        .unwrap_or_else(|_| HmacSha256::new_from_slice(&[]).expect("empty hmac key is valid"));
    for p in parts {
        mac.update(p);
    }
    let bytes = mac.finalize().into_bytes();
    let mut out = [0u8; 32];
    out.copy_from_slice(&bytes);
    out
}

/// Derive one session key. With a cluster secret the key is
/// HMAC(secret, label || transcript) — known only to secret holders.
/// Without a secret (loopback-only mode) it is SHA-256(label ||
/// transcript): anyone who sees the handshake can recompute it, so it
/// detects accidental corruption only, never an active attacker. A
/// secret-configured peer never accepts this mode (its proof checks
/// fail first), so this cannot be used to downgrade a real cluster.
fn derive_session_key(secret: &Option<Vec<u8>>, label: &[u8], transcript: &[u8]) -> [u8; 32] {
    match secret {
        Some(sec) => hmac256(sec, &[label, transcript]),
        None => {
            use sha2::Digest;
            let mut h = sha2::Sha256::new();
            h.update(label);
            h.update(transcript);
            let digest = h.finalize();
            let mut out = [0u8; 32];
            out.copy_from_slice(&digest);
            out
        }
    }
}

/// The handshake transcript both proofs and session keys bind:
/// protocol version, both OS-random nonces, both terms, both node
/// ids (length-prefixed, so field boundaries are unambiguous).
fn handshake_transcript(
    proto: u32,
    nonce_server: &[u8],
    nonce_client: &[u8],
    term_server: u64,
    term_client: u64,
    node_server: &str,
    node_client: &str,
) -> Vec<u8> {
    let mut t = Vec::new();
    w_u32(&mut t, proto);
    t.extend_from_slice(nonce_server);
    t.extend_from_slice(nonce_client);
    w_u64(&mut t, term_server);
    w_u64(&mut t, term_client);
    w_str(&mut t, node_server);
    w_str(&mut t, node_client);
    t
}

/// Per-connection, per-direction session keys from the transcript:
/// `(client->server, server->client)`. Distinct keys per direction
/// make reflected frames fail MAC verification.
fn session_keys(secret: &Option<Vec<u8>>, transcript: &[u8]) -> ([u8; 32], [u8; 32]) {
    (
        derive_session_key(secret, CLIENT_TO_SERVER_KEY_LABEL, transcript),
        derive_session_key(secret, SERVER_TO_CLIENT_KEY_LABEL, transcript),
    )
}

fn frame_mac(key: &[u8; 32], seq: u64, len: u32, ty: u8, payload: &[u8]) -> [u8; 32] {
    hmac256(
        key,
        &[&seq.to_le_bytes(), &len.to_le_bytes(), &[ty], payload],
    )
}

/// Sending half of a secure session: directional key + next sequence
/// number. Sequences start at 0 and increase by one per frame sent;
/// the receiver requires exactly that progression, so a replayed or
/// reordered frame is rejected on sight.
#[derive(Clone)]
pub(crate) struct TxState {
    key: [u8; 32],
    seq: u64,
}

impl TxState {
    fn new(key: [u8; 32]) -> Self {
        TxState { key, seq: 0 }
    }
}

/// Receiving half of a secure session (see [`TxState`]).
#[derive(Clone)]
pub(crate) struct RxState {
    key: [u8; 32],
    seq: u64,
}

impl RxState {
    fn new(key: [u8; 32]) -> Self {
        RxState { key, seq: 0 }
    }
}

/// Write one authenticated frame:
/// `[len u32][seq u64][type u8][payload][mac 32]`, MAC over
/// `seq || len || type || payload` under this direction's key.
/// One `write_all` (Phase 7f Nagle lesson); the payload is copied
/// exactly once into the wire buffer, as before.
fn secure_frame_buf(tx: &TxState, ty: u8, payload: &[u8]) -> Result<(u64, Vec<u8>)> {
    let len = payload.len() + SECURE_FRAME_OVERHEAD;
    if len > MAX_FRAME {
        return Err(Error::Repl(format!(
            "replication frame too large ({len} bytes)"
        )));
    }
    let seq = tx.seq;
    let mac = frame_mac(&tx.key, seq, len as u32, ty, payload);
    let mut buf = Vec::with_capacity(4 + len);
    buf.extend_from_slice(&(len as u32).to_le_bytes());
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.push(ty);
    buf.extend_from_slice(payload);
    buf.extend_from_slice(&mac);
    Ok((seq, buf))
}

pub(crate) async fn write_secure_frame<W>(
    w: &mut W,
    tx: &mut TxState,
    ty: u8,
    payload: &[u8],
) -> Result<()>
where
    W: tokio::io::AsyncWrite + Unpin + Send,
{
    let (seq, buf) = secure_frame_buf(tx, ty, payload)?;
    w.write_all(&buf).await.map_err(Error::Io)?;
    w.flush().await.map_err(Error::Io)?;
    tx.seq = seq.checked_add(1).ok_or_else(|| {
        Error::Repl("replication frame sequence exhausted; closing connection".into())
    })?;
    Ok(())
}

/// Write one frame with a per-chunk *idle* deadline (#101 round 2):
/// each slice must make progress within `idle`, but the whole
/// frame may take arbitrarily longer than `idle` while the peer keeps
/// reading (e.g. a 2 MB/s throttled link carrying a large
/// AppendEntries batch). A peer that stops reading stalls a slice
/// past `idle` and the write fails with an `io` TimedOut error; the
/// caller drops the session, so the partially written frame's
/// sequence state never matters. `idle == 0` is the plain
/// [`write_secure_frame`].
///
/// Slice size (#266): with a short idle deadline (the 150 ms
/// heartbeat TTL) slices shrink to 16 KiB, so a peer draining at
/// ~200 KB/s still finishes a slice inside the deadline
/// (16 KiB / 200 KB/s ≈ 82 ms < 150 ms) instead of being killed for
/// a whole 64 KiB slice that a progressing link legitimately needs
/// ~327 ms for. Long deadlines (snapshot chunks) keep 64 KiB slices.
pub(crate) async fn write_secure_frame_with_idle_timeout<W>(
    w: &mut W,
    tx: &mut TxState,
    ty: u8,
    payload: &[u8],
    idle: Duration,
) -> Result<()>
where
    W: tokio::io::AsyncWrite + Unpin + Send,
{
    if idle.is_zero() {
        return write_secure_frame(w, tx, ty, payload).await;
    }
    let (seq, buf) = secure_frame_buf(tx, ty, payload)?;
    let total = buf.len();
    let slice_len = if idle < Duration::from_secs(1) {
        16 * 1024
    } else {
        64 * 1024
    };
    for slice in buf.chunks(slice_len) {
        tokio::time::timeout(idle, w.write_all(slice))
            .await
            .map_err(|_| {
                Error::Io(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!(
                        "timed out writing replication frame after {idle:?} \
                         without progress ({total} bytes in flight)"
                    ),
                ))
            })?
            .map_err(Error::Io)?;
    }
    tokio::time::timeout(idle, w.flush())
        .await
        .map_err(|_| {
            Error::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                format!("timed out flushing replication frame after {idle:?} without progress"),
            ))
        })?
        .map_err(Error::Io)?;
    tx.seq = seq.checked_add(1).ok_or_else(|| {
        Error::Repl("replication frame sequence exhausted; closing connection".into())
    })?;
    Ok(())
}

/// Per-type frame caps (M-2): control frames are small; only the
/// bulk-data types may approach [`MAX_FRAME`]. The type byte is read
/// before the body, so an oversized declaration for a small type is
/// refused before a single payload byte is buffered.
const MAX_SMALL_FRAME: usize = 1024 * 1024;
const MAX_MANIFEST_FRAME: usize = 16 * 1024 * 1024;

fn frame_type_cap(ty: u8) -> usize {
    match ty {
        MSG_ENTRIES
        | MSG_SNAPSHOT_FILE
        | MSG_RAFT_APPEND_REQ
        | MSG_RAFT_SNAPSHOT_REQ
        | MSG_RAFT_SNAPSHOT_CHUNK_REQ => MAX_FRAME,
        MSG_SNAPSHOT_MANIFEST => MAX_MANIFEST_FRAME,
        _ => MAX_SMALL_FRAME,
    }
}

/// Read and authenticate one secure frame. The length bound is
/// checked before allocating the payload buffer; the sequence
/// number and MAC are verified (constant-time) *before* the payload
/// is handed to any parser, and any mismatch is an error - callers
/// close the connection. The body is streamed in chunks with an
/// incremental MAC (M-2): memory grows only with bytes received.
pub(crate) async fn read_secure_frame<R>(
    r: &mut R,
    rx: &mut RxState,
) -> Result<Option<(u8, Vec<u8>)>>
where
    R: tokio::io::AsyncRead + Unpin + Send,
{
    read_secure_frame_with_timeout(r, rx, frame_read_timeout()).await
}

/// [`read_secure_frame`] with an explicit per-frame read deadline
/// (B1): the deadline starts once the header (len/seq/type) is in
/// and is not extended by arriving chunks, so a declared-but-
/// stalled bulk frame fails instead of pinning the connection task
/// forever. `timeout == 0` disables.
pub(crate) async fn read_secure_frame_with_timeout<R>(
    r: &mut R,
    rx: &mut RxState,
    timeout: Duration,
) -> Result<Option<(u8, Vec<u8>)>>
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
    if !(SECURE_FRAME_OVERHEAD..=MAX_FRAME).contains(&len) {
        return Err(Error::Repl(format!(
            "invalid replication frame length {len} (secure frame needs \
             >= {SECURE_FRAME_OVERHEAD} and <= {MAX_FRAME} bytes)"
        )));
    }
    let mut head = [0u8; FRAME_SEQ_LEN + 1];
    r.read_exact(&mut head).await.map_err(Error::Io)?;
    let seq = u64::from_le_bytes(
        head[..FRAME_SEQ_LEN]
            .try_into()
            .unwrap_or([0u8; FRAME_SEQ_LEN]),
    );
    let ty = head[FRAME_SEQ_LEN];
    if seq != rx.seq {
        return Err(Error::Repl(format!(
            "replication frame sequence mismatch (expected {}, got {seq}); \
             replay/reorder/reflection refused — closing connection",
            rx.seq
        )));
    }
    // M-2: the type byte is known before the body, so cap the frame
    // by message type *before* reading any payload: control frames
    // (heartbeat/ack/admin/vote/subscribe/errors) are small; only
    // entries and snapshot chunks may be large.
    let cap = frame_type_cap(ty);
    if len > cap {
        return Err(Error::Repl(format!(
            "replication frame type {ty} length {len} exceeds its \
             {cap}-byte cap; closing connection"
        )));
    }
    let payload_len = len - SECURE_FRAME_OVERHEAD;
    // Stream the body in chunks, feeding the MAC incrementally and
    // growing the buffer only as bytes actually arrive: a peer that
    // declares a huge frame and stalls pins one 8 KiB chunk, not the
    // declared length (the old code allocated `payload_len + 32`
    // before verifying anything).
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;
    type HmacSha256 = Hmac<Sha256>;
    let mut mac = HmacSha256::new_from_slice(&rx.key).expect("hmac accepts any key length");
    mac.update(&seq.to_le_bytes());
    mac.update(&(len as u32).to_le_bytes());
    mac.update(&[ty]);
    let mut buf: Vec<u8> = Vec::new();
    let mut chunk = [0u8; 8192];
    let mut remaining = payload_len;
    // B1: fixed deadline from declaration; arriving chunks do not
    // extend it. Covers the MAC trailer too.
    let deadline = (!timeout.is_zero()).then(|| tokio::time::Instant::now() + timeout);
    let timed_out = || {
        Error::Repl(format!(
            "timed out reading replication frame body after {timeout:?} \
             (declared {payload_len} payload bytes); closing connection"
        ))
    };
    while remaining > 0 {
        let want = remaining.min(chunk.len());
        let read = r.read_exact(&mut chunk[..want]);
        match deadline {
            Some(d) => tokio::time::timeout_at(d, read)
                .await
                .map_err(|_| timed_out())?
                .map_err(Error::Io)?,
            None => read.await.map_err(Error::Io)?,
        };
        mac.update(&chunk[..want]);
        buf.extend_from_slice(&chunk[..want]);
        remaining -= want;
    }
    let mut mac_buf = [0u8; FRAME_MAC_LEN];
    match deadline {
        Some(d) => tokio::time::timeout_at(d, r.read_exact(&mut mac_buf))
            .await
            .map_err(|_| timed_out())?
            .map_err(Error::Io)?,
        None => r.read_exact(&mut mac_buf).await.map_err(Error::Io)?,
    };
    let expected_mac = mac.finalize().into_bytes();
    if !crate::rng::constant_time_eq(&expected_mac, &mac_buf) {
        return Err(Error::Repl(
            "replication frame authentication failed (MAC mismatch); \
             closing connection"
                .into(),
        ));
    }
    rx.seq = seq.checked_add(1).ok_or_else(|| {
        Error::Repl("replication frame sequence exhausted; closing connection".into())
    })?;
    Ok(Some((ty, buf)))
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
    // §5.4 sections (A4): visible + open_tx follow the file
    // entries. A payload ending after the entries is a pre-A4
    // sender (stop-all upgrade, but tolerate it): sections empty.
    let (mut visible, mut open_tx) = (Vec::new(), Vec::new());
    if r.remaining() > 0 {
        let vcount = r.u32()? as usize;
        // Each entry is at least 17 bytes (two length-prefixed
        // strings of >=1 byte + rows u64); reject absurd counts
        // before allocating by the count (Finding 7 pattern).
        if vcount > r.remaining() / 9 {
            return Err(Error::Repl(format!(
                "snapshot visible count {vcount} exceeds frame payload"
            )));
        }
        visible = Vec::with_capacity(vcount);
        for _ in 0..vcount {
            let table = r.string()?;
            let date = r.string()?;
            let rows = r.u64()?;
            visible.push(super::snapshot::SnapshotVisible { table, date, rows });
        }
        let tcount = r.u32()? as usize;
        if tcount > r.remaining() / 16 {
            return Err(Error::Repl(format!(
                "snapshot open-tx count {tcount} exceeds frame payload"
            )));
        }
        open_tx = Vec::with_capacity(tcount);
        for _ in 0..tcount {
            let txid = r.u64()?;
            let table = r.string()?;
            let schema_version = r.u64()?;
            let first_seq = r.u64()?;
            let next_chunk_seq = r.u64()?;
            let pcount = r.u32()? as usize;
            if pcount > r.remaining() / 16 {
                return Err(Error::Repl(format!(
                    "snapshot open-tx partition count {pcount} exceeds frame payload"
                )));
            }
            let mut partitions = Vec::with_capacity(pcount);
            for _ in 0..pcount {
                let date = r.string()?;
                let placement_raw = r.u32()?;
                if placement_raw > 2 {
                    return Err(Error::Repl(format!(
                        "snapshot open-tx placement tag {placement_raw} invalid"
                    )));
                }
                let placement = placement_raw as u8;
                let start_row = r.u64()?;
                let rows_so_far = r.u64()?;
                partitions.push(super::snapshot::SnapshotOpenTxPartition {
                    date,
                    placement,
                    start_row,
                    rows_so_far,
                });
            }
            open_tx.push(super::snapshot::SnapshotOpenTx {
                txid,
                table,
                schema_version,
                first_seq,
                next_chunk_seq,
                partitions,
            });
        }
    }
    // Catalog section (absent in older senders: empty then).
    let mut tables = Vec::new();
    if r.remaining() > 0 {
        let tcount = r.u32()? as usize;
        if tcount > r.remaining() / 16 {
            return Err(Error::Repl(format!(
                "snapshot table count {tcount} exceeds frame payload"
            )));
        }
        tables = Vec::with_capacity(tcount);
        for _ in 0..tcount {
            let name = r.string()?;
            let table_id = r.u64()?;
            let schema_version = r.u64()?;
            let cluster = r.string()?;
            let schema_hex = r.string()?;
            tables.push(super::snapshot::SnapshotTable {
                name,
                table_id,
                schema_version,
                cluster_by: if cluster.is_empty() {
                    None
                } else {
                    Some(cluster)
                },
                schema_hex,
            });
        }
    }
    // Snapshot-base identity section (absent in older senders):
    // [present u32][crc u32 if present] — the creator's record-at-
    // `seq` CRC the installer's overlap probe verifies against.
    let mut base_record_crc = None;
    if r.remaining() > 0 {
        let present = r.u32()?;
        base_record_crc = match present {
            0 => None,
            1 => Some(r.u32()?),
            other => {
                return Err(Error::Repl(format!(
                    "snapshot base_record_crc flag {other} invalid"
                )));
            }
        };
    }
    Ok(SnapshotManifest {
        seq,
        term,
        // Manual wire carries no u64 leader (manual mode has none);
        // the text/Raft-package manifest carries `base_leader`.
        base_leader: None,
        entries,
        visible,
        open_tx,
        tables,
        base_record_crc,
        cluster_tag: None,
        missing_columns: Vec::new(),
    })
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
    /// Explicit opt-in to the no-secret loopback mode (M-1): without
    /// a cluster secret, any local process can complete the
    /// handshake, so the listener/follower refuses to start unless
    /// this is set (loopback bind only - a non-loopback bind without
    /// a secret is refused regardless). Even in this mode the
    /// mutating admin operations require a secret (see
    /// `handle_conn`). The binary surfaces this as
    /// `--repl-insecure-loopback` and logs a startup WARNING.
    pub allow_insecure_loopback: bool,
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
    // M-1: without a cluster secret the handshake proof is public
    // knowledge (session keys are derivable from the transcript), so
    // any local process gets replication read + admin. Refuse to
    // start a listener (or a follower dialing out) in that mode
    // unless the operator explicitly opted in for loopback via
    // `allow_insecure_loopback` (`--repl-insecure-loopback`).
    if (config.listen_addr.is_some() || config.follow_addr.is_some())
        && config.secret.is_none()
        && !config.allow_insecure_loopback
    {
        return Err(Error::Repl(
            "refusing to enable replication without a cluster secret: pass \
             --cluster-secret-file, or explicitly opt in to unauthenticated \
             loopback mode with --repl-insecure-loopback (any local process \
             then gets replication read access; mutating admin ops still \
             require a secret)"
                .into(),
        ));
    }
    if config.secret.is_none() && config.allow_insecure_loopback {
        crate::log_line!(
            "[repl] WARNING: replication without a cluster secret \
             (--repl-insecure-loopback): any local process can read the \
             replication stream; mutating admin operations (promote, \
             demote, compact, add-node, remove-node) refuse without a secret"
        );
    }
    if let Some(addr) = &config.listen_addr {
        state.set_serves_replicas();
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
    // Manual mode: always spawn the follower loop — it pauses while
    // this node is Leader, so an admin `demote <addr>` on a node
    // started without `--follow` (the manual-failover rejoin path)
    // starts following instead of idling as a stale replica.
    // Raft mode NEVER runs the manual loop: Raft followers receive
    // entries over AppendEntries, and a manual Subscribe session
    // applying the same WAL records positionally would corrupt the
    // Raft log/applied state (the server binary relies on this).
    if !state.is_raft_mode() {
        let eng = Arc::clone(&engine);
        let st = Arc::clone(&state);
        let secret = config.secret.clone();
        let leader = config.follow_addr.clone();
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
    let semaphore = Arc::new(tokio::sync::Semaphore::new(MAX_REPL_CONNECTIONS));
    // M-4: failed handshake proofs are throttled by source address;
    // the unauthenticated node id is only an additional pair dimension.
    let auth_throttle = Arc::new(crate::auth_throttle::AuthThrottle::from_env());
    let total_cap = MAX_REPL_CONNECTIONS.saturating_add(
        (auth_throttle.parked_total_limit() as usize)
            .saturating_mul(3)
            .saturating_add(1024),
    );
    let total_sem = Arc::new(tokio::sync::Semaphore::new(total_cap));
    loop {
        match listener.accept().await {
            Ok((stream, peer)) => {
                let total_permit = match Arc::clone(&total_sem).try_acquire_owned() {
                    Ok(p) => p,
                    Err(_) => continue,
                };
                // Bound concurrent connection tasks (including
                // long-lived Subscribe sessions) before spawning.
                let permit = match Arc::clone(&semaphore).try_acquire_owned() {
                    Ok(p) => p,
                    Err(_) => continue,
                };
                // Phase 7f (Bug #21): repl frames are small and
                // latency-critical; Nagle + delayed ACK stalls them.
                let _ = stream.set_nodelay(true);
                let eng = Arc::clone(&engine);
                let st = Arc::clone(&state);
                let sec = secret.clone();
                let throttle = Arc::clone(&auth_throttle);
                let handle = tokio::spawn(async move {
                    let _total_permit = total_permit;
                    let _ = handle_conn(stream, peer, eng, st, sec, throttle, permit).await;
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
    tx: TxState,
    rx: RxState,
}

fn handshake_error(message: &str) -> Vec<u8> {
    let mut err = Vec::new();
    w_str(&mut err, message);
    err
}

/// A version mismatch is a permanent, operational refusal (not a
/// transient network drop). Print it once per process so an operator
/// sees why a mixed-version peer never joins, without log spam from
/// the 200 ms reconnect loop.
static VERSION_REFUSAL_LOGGED: AtomicBool = AtomicBool::new(false);
fn log_version_refusal(message: &str) {
    if !VERSION_REFUSAL_LOGGED.swap(true, Ordering::SeqCst) {
        crate::log_line!("[repl] REFUSING mixed-version peer: {message}");
    }
}

async fn do_handshake_server(
    read: &mut tokio::net::tcp::OwnedReadHalf,
    write: &mut tokio::net::tcp::OwnedWriteHalf,
    state: &ReplState,
    secret: &Option<Vec<u8>>,
    peer_is_loopback: bool,
    auth_throttle: &crate::auth_throttle::AuthThrottle,
    peer_ip: std::net::IpAddr,
    permit: &mut Option<tokio::sync::OwnedSemaphorePermit>,
) -> Result<HelloInfo> {
    let nonce_server = random_nonce()?;
    let term_server = state.term();
    let node_server = state.node_id();
    let mut payload = Vec::new();
    w_u32(&mut payload, PROTO_VERSION);
    payload.extend_from_slice(&nonce_server);
    w_u64(&mut payload, term_server);
    w_str(&mut payload, &node_server);
    write_plain_frame_timeout(write, MSG_CHALLENGE, &payload).await?;
    let frame = tokio::time::timeout(Duration::from_secs(10), read_plain_frame(read))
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
        // Stop-all upgrade: a v1 (or future) peer is refused by
        // name, never negotiated down to an older format.
        let msg = format!(
            "authentication failed: unsupported replication protocol version \
             {proto} (expected {PROTO_VERSION}); peers on another protocol \
             version are refused (stop-all upgrade: upgrade every node together)"
        );
        log_version_refusal(&msg);
        let _ = write_plain_frame_timeout(write, MSG_ERROR, &handshake_error(&msg)).await;
        return Err(Error::Repl(msg));
    }
    let nonce_client = r.take(32)?.to_vec();
    let term_client = r.u64()?;
    let node_id = r.string()?;
    let proof = r.bytes()?;
    let transcript = handshake_transcript(
        proto,
        &nonce_server,
        &nonce_client,
        term_server,
        term_client,
        &node_server,
        &node_id,
    );
    // Round 6: the global throttle key is the SOURCE ADDRESS, never
    // the unauthenticated attacker-chosen node id (rotating the id
    // cannot buy a fresh global counter). The node id remains only
    // an additional soft pair dimension. Verify first; only a
    // verified mismatch parks (or, with the parked budget full, is
    // held until the horizon and closed with no answer).
    match secret {
        Some(sec) => {
            let expected = hmac256(sec, &[CLIENT_PROOF_LABEL, &transcript]);
            if !crate::rng::constant_time_eq(&expected, &proof) {
                let global_key = format!("repl-src:{peer_ip}");
                if auth_throttle.enabled() {
                    match auth_throttle.claim_failure_scoped(peer_ip, &node_id, &global_key) {
                        crate::auth_throttle::FailureDecision::Delayed(wait, failure) => {
                            if !wait.is_zero() {
                                let _ = permit.take();
                                tokio::time::sleep(wait).await;
                            }
                            drop(failure);
                            let msg = "authentication failed: client proof mismatch \
                                       (wrong cluster secret or unauthenticated/old-format peer refused)";
                            let _ =
                                write_plain_frame_timeout(write, MSG_ERROR, &handshake_error(msg))
                                    .await;
                        }
                        crate::auth_throttle::FailureDecision::DropAfter(wait) => {
                            let _ = permit.take();
                            tokio::time::sleep(wait).await;
                            // No answer after the horizon hold.
                        }
                    }
                } else {
                    let msg = "authentication failed: client proof mismatch \
                               (wrong cluster secret or unauthenticated/old-format peer refused)";
                    let _ =
                        write_plain_frame_timeout(write, MSG_ERROR, &handshake_error(msg)).await;
                }
                return Err(Error::Repl("replication authentication failed".into()));
            }
            auth_throttle.record_success_scoped(peer_ip, &node_id, &format!("repl-src:{peer_ip}"));
        }
        None => {
            if !peer_is_loopback {
                let msg = "no cluster secret configured; refusing non-loopback peer";
                let _ = write_plain_frame_timeout(write, MSG_ERROR, &handshake_error(msg)).await;
                return Err(Error::Repl(msg.into()));
            }
        }
    }
    // Welcome: fields first (the server proof binds these exact
    // bytes), then the proof that this server knows the secret and
    // saw the client's nonce — the client's mutual-authentication
    // check before it trusts anything we say.
    let (applied, first, last) = {
        let (a, f, l) = match state.wal() {
            Some(w) => (state.applied_seq(), w.first_seq(), w.last_seq()),
            None => (state.applied_seq(), 0, 0),
        };
        (a, f, l)
    };
    let mut welcome_fields = Vec::new();
    w_u64(&mut welcome_fields, term_server);
    w_u64(&mut welcome_fields, applied);
    w_u64(&mut welcome_fields, first);
    w_u64(&mut welcome_fields, last);
    w_str(&mut welcome_fields, &node_server);
    let proof_server: Vec<u8> = match secret {
        Some(sec) => hmac256(sec, &[SERVER_PROOF_LABEL, &transcript, &welcome_fields]).to_vec(),
        None => vec![0u8; 32],
    };
    let (key_c2s, key_s2c) = session_keys(secret, &transcript);
    let mut welcome = welcome_fields;
    w_bytes(&mut welcome, &proof_server);
    write_plain_frame_timeout(write, MSG_WELCOME, &welcome).await?;
    Ok(HelloInfo {
        node_id,
        tx: TxState::new(key_s2c),
        rx: RxState::new(key_c2s),
    })
}

async fn handle_conn(
    stream: TcpStream,
    peer: std::net::SocketAddr,
    engine: Arc<crate::Engine>,
    state: Arc<ReplState>,
    secret: Option<Vec<u8>>,
    auth_throttle: Arc<crate::auth_throttle::AuthThrottle>,
    permit: tokio::sync::OwnedSemaphorePermit,
) -> Result<()> {
    let mut permit = Some(permit);
    let (mut read, mut write) = stream.into_split();
    let hello = do_handshake_server(
        &mut read,
        &mut write,
        &state,
        &secret,
        peer.ip().is_loopback(),
        &auth_throttle,
        peer.ip(),
        &mut permit,
    )
    .await?;
    let HelloInfo {
        node_id,
        mut tx,
        mut rx,
    } = hello;
    // First client message: Subscribe or AdminRequest. Every frame
    // from here on is sequence-checked and MAC-verified before its
    // payload is parsed; a verification failure closes the conn. The
    // first frame must arrive promptly after the handshake (later
    // Raft/Subscribe reads are intentionally long-lived).
    let frame = match tokio::time::timeout(
        FIRST_FRAME_TIMEOUT,
        read_secure_frame(&mut read, &mut rx),
    )
    .await
    {
        Ok(result) => match result? {
            Some(f) => f,
            None => return Ok(()),
        },
        Err(_) => {
            return Err(Error::Repl(
                "timed out waiting for first authenticated frame".into(),
            ))
        }
    };
    let (mut ty, mut body) = frame;
    // Phase 7f (Bug #21): Raft RPCs reuse the connection — loop here
    // for the peer's next RPC instead of closing after one reply (the
    // client caches its session; a fresh TCP+HMAC handshake per RPC
    // cost several small-frame round trips per commit). An error
    // reply still closes the connection (garbage in, drop out).
    while matches!(
        ty,
        MSG_RAFT_APPEND_REQ
            | MSG_RAFT_VOTE_REQ
            | MSG_RAFT_SNAPSHOT_REQ
            | MSG_RAFT_SNAPSHOT_CHUNK_REQ
    ) {
        let runtime = engine.raft_runtime();
        match runtime {
            Some(rt) => match rt.raft_rpc(ty, &body).await {
                Ok((resp_ty, payload)) => {
                    if write_secure_frame(&mut write, &mut tx, resp_ty, &payload)
                        .await
                        .is_err()
                    {
                        return Ok(());
                    }
                }
                Err(msg) => {
                    let mut payload = Vec::new();
                    w_str(&mut payload, &msg);
                    let _ = write_secure_frame(&mut write, &mut tx, MSG_ERROR, &payload).await;
                    return Ok(());
                }
            },
            None => {
                let mut payload = Vec::new();
                w_str(&mut payload, "raft not enabled on this node");
                let _ = write_secure_frame(&mut write, &mut tx, MSG_ERROR, &payload).await;
                return Ok(());
            }
        }
        match read_secure_frame(&mut read, &mut rx).await? {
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
        // M-1: in no-secret loopback mode the handshake proves
        // nothing, so mutating admin operations refuse outright;
        // only a secret-knowing peer (or a local operator calling
        // `execute_admin` in-process) may run them. Read-only
        // status stays available for local diagnostics.
        let reply = if secret.is_none()
            && matches!(
                op.as_str(),
                "promote" | "demote" | "compact" | "add-node" | "remove-node" | "snapshot"
            ) {
            format!(
                "error: admin operation {op:?} requires a cluster secret; \
                 refusing in no-secret loopback mode"
            )
        } else {
            execute_admin(&engine, &state, &op, &arg).await
        };
        let mut payload = Vec::new();
        w_str(&mut payload, &reply);
        write_secure_frame(&mut write, &mut tx, MSG_ADMIN_RESPONSE, &payload).await?;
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
        let mut rx = rx;
        // A MAC/sequence failure ends this loop, which closes the
        // channel and therefore the whole connection below.
        while let Ok(Some(f)) = read_secure_frame(&mut rdr, &mut rx).await {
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
                let _ = write_secure_frame(&mut write, &mut tx, MSG_ERROR, &err).await;
                break 'outer;
            }
        };
        let wal_first = wal.first_seq();
        if force_snapshot || from_seq < wal_first {
            match send_snapshot(&engine, &state, &mut write, &mut tx).await {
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
            if write_secure_frame(&mut write, &mut tx, MSG_ENTRIES, &payload)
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
                                let nid = rr.string().unwrap_or_else(|_| node_id.clone());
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
                if write_secure_frame(&mut write, &mut tx, MSG_HEARTBEAT, &hb)
                    .await
                    .is_err()
                {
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
    tx: &mut TxState,
) -> Result<bool> {
    let root = match engine.root() {
        Some(r) => r.to_path_buf(),
        None => {
            let mut err = Vec::new();
            w_str(&mut err, "snapshots require an on-disk leader");
            let _ = write_secure_frame(write, tx, MSG_ERROR, &err).await;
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
                let _ = write_secure_frame(write, tx, MSG_ERROR, &err).await;
                return Ok(false);
            }
            Err(e) => {
                let mut err = Vec::new();
                w_str(&mut err, &format!("snapshot task failed: {e}"));
                let _ = write_secure_frame(write, tx, MSG_ERROR, &err).await;
                return Ok(false);
            }
        };
    // Manifest payload (entries, then the §5.4 visible/open_tx
    // sections — see `parse_snapshot_manifest`).
    let mut payload = Vec::new();
    w_u64(&mut payload, manifest.seq);
    w_u64(&mut payload, manifest.term);
    w_u32(&mut payload, manifest.entries.len() as u32);
    for e in &manifest.entries {
        w_u32(&mut payload, e.crc);
        w_u64(&mut payload, e.len);
        w_str(&mut payload, &e.path);
    }
    w_u32(&mut payload, manifest.visible.len() as u32);
    for v in &manifest.visible {
        w_str(&mut payload, &v.table);
        w_str(&mut payload, &v.date);
        w_u64(&mut payload, v.rows);
    }
    w_u32(&mut payload, manifest.open_tx.len() as u32);
    for tx in &manifest.open_tx {
        w_u64(&mut payload, tx.txid);
        w_str(&mut payload, &tx.table);
        w_u64(&mut payload, tx.schema_version);
        w_u64(&mut payload, tx.first_seq);
        w_u64(&mut payload, tx.next_chunk_seq);
        w_u32(&mut payload, tx.partitions.len() as u32);
        for p in &tx.partitions {
            w_str(&mut payload, &p.date);
            w_u32(&mut payload, p.placement as u32);
            w_u64(&mut payload, p.start_row);
            w_u64(&mut payload, p.rows_so_far);
        }
    }
    // Catalog section: tables with no partition files (see
    // `SnapshotManifest::tables`).
    w_u32(&mut payload, manifest.tables.len() as u32);
    for t in &manifest.tables {
        w_str(&mut payload, &t.name);
        w_u64(&mut payload, t.table_id);
        w_u64(&mut payload, t.schema_version);
        w_str(&mut payload, t.cluster_by.as_deref().unwrap_or(""));
        w_str(&mut payload, &t.schema_hex);
    }
    // Snapshot-base identity section (see `parse_snapshot_manifest`).
    match manifest.base_record_crc {
        Some(crc) => {
            w_u32(&mut payload, 1);
            w_u32(&mut payload, crc);
        }
        None => w_u32(&mut payload, 0),
    }
    if write_secure_frame(write, tx, MSG_SNAPSHOT_MANIFEST, &payload)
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
        if write_secure_frame(write, tx, MSG_SNAPSHOT_FILE, &fp)
            .await
            .is_err()
        {
            let _ = std::fs::remove_dir_all(&snap_dir);
            return Ok(false);
        }
    }
    let mut done = Vec::new();
    w_u64(&mut done, manifest.seq);
    let _ = write_secure_frame(write, tx, MSG_SNAPSHOT_DONE, &done).await;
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
        "promote" => {
            // Warn (but proceed: manual failover is an operator
            // decision) when this node's own records prove a peer
            // is ahead: a replica acked beyond our applied seq
            // means client-acked writes exist that this node does
            // not hold, and promoting here truncates them away
            // when that replica rejoins. See <https://esuyo.com/tsdb/docs/run/replication/>
            // "Manual failover durability".
            // The cross-term acked floor covers acks this node sent
            // as a follower in earlier terms (the in-memory replica
            // map only knows this term as leader).
            let ahead = Some(
                state
                    .max_replica_acked()
                    .unwrap_or(0)
                    .max(state.client_acked_floor()),
            )
            .filter(|a| *a > 0);
            let mine = state.applied_seq();
            match engine.promote() {
                Ok(term) => {
                    let mut out = format!("promoted term={term}");
                    if let Some(ahead) = ahead {
                        if ahead > mine {
                            out.push_str(&format!(
                                " WARNING: known replica acked_seq {ahead} is ahead of this \
                                 node's applied_seq {mine} at promote time; writes above \
                                 applied_seq held only by that replica may be lost"
                            ));
                        }
                    }
                    out
                }
                Err(e) => format!("error: {e}"),
            }
        }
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
                // #213: never compact past the persisted applied
                // floor the startup tx scan resumes from. #234:
                // also never past the persisted data-synced
                // (+ seal-synced) watermark — applied rows whose
                // column writes were never fsynced would be lost
                // on power loss. Refresh the persisted values
                // first (same rule as `apply_retention`), and when
                // the data-sync floor binds, sync the data tree
                // synchronously (an operator op, not the write
                // path) so the compact still makes progress.
                let _ = state.persist_state();
                let mut before = state
                    .durable_applied_seq()
                    .min(state.persisted_applied_seq().saturating_add(1));
                let cap = state.retention_floor_cap();
                let sync_floor = state
                    .persisted_synced_seq()
                    .saturating_add(1)
                    .min(state.persisted_seal_synced_seq().saturating_add(1));
                if before > cap && sync_floor <= cap {
                    let _ = state.sync_data_for_retention();
                }
                before = before.min(state.retention_floor_cap());
                match wal.compact_before(before) {
                    Ok(()) => format!("compacted before seq {before}"),
                    Err(e) => format!("error: {e}"),
                }
            }
            None => "error: wal not open".to_string(),
        },
        // Limits-batch: the CLI help lists
        // `snapshot`/`add-node`/`remove-node`, but they are raft-mode
        // operations (the help says so). In manual mode they used to
        // fall into "unknown admin operation", which reads as a
        // server bug; answer with the raft-mode requirement instead.
        // Implementing manual-mode snapshot here would need a dest
        // directory and install semantics that manual replication
        // does not have (followers catch up via `package_snapshot`
        // on subscribe), so it stays raft-only.
        "snapshot" => {
            "error: snapshot requires raft mode (in manual mode, use compact)".to_string()
        }
        "add-node" | "remove-node" => {
            format!("error: {op} requires raft mode (cluster membership is raft-managed)")
        }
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
    /// Leader WAL last seq from the Welcome fields (manual-failover
    /// divergence probe in `follower_session`).
    pub(crate) welcome_last_seq: u64,
    /// Leader WAL first (retained) seq from the Welcome fields: the
    /// probe record must still be retained leader-side, otherwise
    /// subscribing from it would be answered with a snapshot on
    /// every reconnect.
    pub(crate) welcome_first_seq: u64,
    tx: TxState,
    rx: RxState,
}

impl ClientSession {
    /// Send one authenticated post-handshake frame.
    pub(crate) async fn send_frame(&mut self, ty: u8, payload: &[u8]) -> Result<()> {
        write_secure_frame(&mut self.write, &mut self.tx, ty, payload).await
    }

    /// [`Self::send_frame`] with a per-chunk idle deadline (see
    /// [`write_secure_frame_with_idle_timeout`]).
    pub(crate) async fn send_frame_with_idle_timeout(
        &mut self,
        ty: u8,
        payload: &[u8],
        idle: Duration,
    ) -> Result<()> {
        write_secure_frame_with_idle_timeout(&mut self.write, &mut self.tx, ty, payload, idle).await
    }

    /// Read one authenticated post-handshake frame. MAC/sequence
    /// failures are errors — callers must drop the session (they all
    /// do: follower loop reconnects, Raft roundtrips never re-cache
    /// a failed session, admin calls return the error).
    pub(crate) async fn recv_frame(&mut self) -> Result<Option<(u8, Vec<u8>)>> {
        read_secure_frame(&mut self.read, &mut self.rx).await
    }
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
    let frame = tokio::time::timeout(Duration::from_secs(10), read_plain_frame(&mut read))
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
    let proto = r.u32()?;
    if proto != PROTO_VERSION {
        let msg = format!(
            "expected replication protocol v{PROTO_VERSION} challenge, got protocol \
             version {proto}; peers on another protocol version are refused \
             (stop-all upgrade: upgrade every node together)"
        );
        log_version_refusal(&msg);
        return Err(Error::Repl(msg));
    }
    let nonce_server = r.take(32)?.to_vec();
    let term_server = r.u64()?;
    let node_server = r.string()?;
    let nonce_client = random_nonce()?;
    let transcript = handshake_transcript(
        proto,
        &nonce_server,
        &nonce_client,
        term_server,
        term,
        &node_server,
        node_id,
    );
    let proof_client: Vec<u8> = match secret {
        Some(sec) => hmac256(sec, &[CLIENT_PROOF_LABEL, &transcript]).to_vec(),
        None => vec![0u8; 32],
    };
    let mut hello = Vec::new();
    w_u32(&mut hello, PROTO_VERSION);
    hello.extend_from_slice(&nonce_client);
    w_u64(&mut hello, term);
    w_str(&mut hello, node_id);
    w_bytes(&mut hello, &proof_client);
    write_plain_frame(&mut write, MSG_HELLO, &hello).await?;
    let frame2 = tokio::time::timeout(Duration::from_secs(10), read_plain_frame(&mut read))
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
    let welcome_first_seq = rr.u64()?;
    let welcome_last_seq = rr.u64()?;
    let welcome_node_id = rr.string()?;
    let proof_server = rr.bytes()?;
    // Mutual authentication: a secret-configured client verifies the
    // server's proof (bound to both nonces, both node ids, both
    // terms and the exact Welcome fields) *before* returning the
    // session — a rogue "leader" without the secret is refused here
    // and nothing is ever sent to it beyond the Hello. A client
    // *with* a secret therefore never accepts a no-secret server
    // (its proof is all zeros), and vice versa on the server side.
    let (key_c2s, key_s2c) = session_keys(secret, &transcript);
    if let Some(sec) = secret {
        let fields_len = body2.len().saturating_sub(4 + proof_server.len());
        let expected = hmac256(
            sec,
            &[SERVER_PROOF_LABEL, &transcript, &body2[..fields_len]],
        );
        if !crate::rng::constant_time_eq(&expected, &proof_server) {
            return Err(Error::Repl(
                "server authentication failed: server proof mismatch — the peer \
                 does not know the cluster secret (rogue or unauthenticated \
                 leader refused)"
                    .into(),
            ));
        }
    }
    Ok(ClientSession {
        read,
        write,
        welcome_term,
        welcome_node_id,
        welcome_last_seq,
        welcome_first_seq,
        tx: TxState::new(key_c2s),
        rx: RxState::new(key_s2c),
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

/// Turn an undecodable replication record into a loud, durable refusal.
///
/// Replication is a stop-all upgrade (see <https://esuyo.com/tsdb/docs/run/upgrading/>): a leader
/// running a newer build writes WAL kinds/payloads an older follower
/// cannot decode. Skipping such a record would silently diverge the
/// follower while it keeps ACKing progress. Instead poison this node
/// (it must not serve as a writable/leader node with divergent data),
/// print the reason once, and end the session. A restart retries and
/// refuses again until every node runs the same build.
fn refuse_undecodable_record(state: &ReplState, e: &crate::Error) -> crate::Error {
    let reason = format!(
        "cannot decode a replication record (next seq {}) from the leader: {e}; \
         the leader writes a format this build cannot read — mixed-version \
         replication is unsupported (stop every node, upgrade all, then restart)",
        state.applied_seq().saturating_add(1)
    );
    if state.apply_poison().as_deref() != Some(reason.as_str()) {
        crate::log_line!("[repl] REFUSING incompatible leader: {reason}");
        state.poison_apply(reason.clone());
    }
    crate::Error::Repl(reason)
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
    initial_leader: Option<String>,
) {
    // The leader address is re-resolved from persisted state when it
    // *changes*: `demote <addr>` updates it, and a node started
    // without `--follow` must begin following after a demote (manual
    // failover rejoin), not just nodes whose loop captured an address
    // at startup. An explicit `--follow` address captured at startup
    // wins over the value persisted before start (e.g. a pausable
    // proxy fronting the real leader: the pre-start persisted value
    // names the leader directly and adopting it on round one would
    // bypass the proxy entirely); only a later persisted *change*
    // (demote) overrides the captured address, and a session's own
    // persist of the address it followed is a no-op here.
    let mut leader_addr = initial_leader;
    let mut persisted_seen = state.leader_addr();
    if leader_addr.is_none() {
        leader_addr = persisted_seen.clone();
    }
    loop {
        // Defense in depth (see `start_node`): never run manual
        // follower sessions in Raft mode.
        if state.is_raft_mode() {
            tokio::time::sleep(Duration::from_millis(150)).await;
            continue;
        }
        let persisted = state.leader_addr();
        if persisted != persisted_seen {
            if let Some(a) = &persisted {
                leader_addr = Some(a.clone());
            }
            persisted_seen = persisted;
        }
        if leader_addr.is_none() {
            leader_addr = persisted_seen.clone();
        }
        match state.role() {
            Role::Leader | Role::Standalone | Role::Fenced => {
                tokio::time::sleep(Duration::from_millis(150)).await;
                continue;
            }
            Role::Replica => {}
        }
        let Some(leader_addr) = leader_addr.clone() else {
            tokio::time::sleep(Duration::from_millis(150)).await;
            continue;
        };
        match follower_session(&engine, &state, &secret, &leader_addr).await {
            Ok(()) => {}
            Err(e) => {
                if std::env::var_os("ESUYO_REPL_DEBUG").is_some() {
                    crate::log_line!("[repl] follower session ended: {e}");
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Overlap-divergence check for a leader record at or below our
/// applied seq (the manual-failover probe record, or a duplicate
/// delivery): true when the leader's record differs from ours at
/// the same seq — different term, or (when our WAL record is
/// readable) a different encoded kind; two branches can share a
/// term value after independent promotions, so term alone is not
/// identity. A record at our applied seq that is NOT in our WAL
/// is the snapshot-base case: install reset the WAL to the base
/// seq, so no local record exists to compare. The installed
/// base's identity (`ReplState::snapshot_base`: creator's term +
/// record-at-base CRC from the manifest) verifies it instead —
/// a successor that shares the term value but holds a different
/// record at the base seq still diverges by CRC. A base with no
/// stored identity (legacy snapshot created before
/// `base_record_crc` existed) is unverifiable in manual mode and
/// treated as diverged (resync) rather than streaming records
/// onto an unverified base — mixed-history apply corrupts rows
/// silently while ACKs keep flowing, and acked writes are lost
/// when this node is later promoted. Raft mode keeps the
/// term-only check when the local record is unavailable (Raft
/// log matching governs there).
fn overlap_record_diverged(state: &ReplState, record: &crate::LogRecord) -> bool {
    let Some(wal) = state.wal() else {
        return false;
    };
    match wal.read_at(record.seq) {
        Ok(Some(local)) => {
            let same = local.term == record.term
                && matches!(
                    (
                        crate::repl::record::encode_payload(&local.kind),
                        crate::repl::record::encode_payload(&record.kind)
                    ),
                    (Ok(a), Ok(b)) if a == b
                );
            !same
        }
        Ok(None) => {
            if state.is_raft_mode() || record.seq != state.applied_seq() {
                false
            } else {
                match state
                    .snapshot_base()
                    .filter(|(base_seq, _, _)| *base_seq == record.seq)
                {
                    Some((_, base_term, base_crc)) => {
                        if record.term != base_term {
                            true
                        } else if let Some(crc) = base_crc {
                            match crate::repl::record::encode_payload(&record.kind) {
                                Ok(p) => crate::repl::log::crc32c(&p) != crc,
                                Err(_) => true,
                            }
                        } else {
                            // Legacy base (no CRC recorded): term is
                            // the only verification available; a
                            // same-term record streams on exactly as
                            // before base identity existed.
                            false
                        }
                    }
                    // No stored base identity: unverifiable.
                    None => true,
                }
            }
        }
        Err(_) => match wal.term_at(record.seq) {
            Some(t) => t != record.term,
            None => false,
        },
    }
}

/// Whether an overlap probe of our record at `applied` can be
/// verified locally (see `overlap_record_diverged`): our WAL
/// still holds the record, or the installed snapshot base at
/// `applied` carries a stored identity. When neither holds, a
/// probe could only resync (manual mode) — `follower_session`
/// probes those only on a term change, as before.
fn probe_verifiable(state: &ReplState, applied: u64) -> bool {
    if let Some(wal) = state.wal() {
        if wal.term_at(applied).is_some() {
            return true;
        }
    }
    matches!(state.snapshot_base(), Some((seq, _, _)) if seq == applied)
}

async fn follower_session(
    engine: &Arc<crate::Engine>,
    state: &Arc<ReplState>,
    secret: &Option<Vec<u8>>,
    leader_addr: &str,
) -> Result<()> {
    let mut session = connect_client(leader_addr, secret, &state.node_id(), state.term()).await?;
    let local_term = state.term();
    let local_applied = state.applied_seq();
    let _ = state.set_term(session.welcome_term);
    let _ = state.set_leader_addr(Some(leader_addr.to_string()));
    // Manual-failover divergence probe. A demoted ex-leader that
    // accepted local writes while partitioned subscribes from
    // `applied_seq + 1` trusting its own history: if the new
    // leader's log is no longer than that, it sends only heartbeats
    // and the divergent rows sit undetected forever (the overlap
    // checks below never see a record). Two cheap catches at
    // session start, manual mode only:
    // * leader log shorter than our applied seq — we applied
    //   records this leader does not have: force a snapshot.
    // * leader term advanced (a promotion happened) — resubscribe
    //   from our last applied seq so the leader resends that one
    //   record; the overlap check below fences + resyncs when it
    //   differs from ours for the same seq. A merely lagging
    //   follower's probe record is a shared-prefix record and
    //   streaming continues normally.
    // The term-change trigger alone misses a successor that
    // shares our term value (independent promotions bump to the
    // same term; a snapshot base installed from a dead leader is
    // then streamed onto by a different history undetected), so
    // the probe also fires whenever the record at `applied` is
    // locally verifiable (`probe_verifiable`: WAL record or
    // snapshot-base identity) and still retained leader-side
    // (`welcome_first_seq <= applied`). Unverifiable bases keep
    // the term-change-only probe: resyncing on every reconnect
    // without an identity to verify against would loop.
    let manual_probe = !state.is_raft_mode() && local_applied > 0;
    let leader_behind = manual_probe && session.welcome_last_seq < local_applied;
    let probe_last = manual_probe
        && !leader_behind
        && local_applied >= session.welcome_first_seq
        && (session.welcome_term != local_term || probe_verifiable(state, local_applied));
    let from = if probe_last {
        local_applied
    } else {
        local_applied + 1
    };
    let force_snapshot_now = state.needs_snapshot() || leader_behind;
    if std::env::var_os("ESUYO_REPL_DEBUG").is_some() {
        crate::log_line!(
            "[repl] follower session to {leader_addr}: welcome_term={} \
             welcome_last={} local_term={} local_applied={} probe_last={} \
             leader_behind={} from={}",
            session.welcome_term,
            session.welcome_last_seq,
            local_term,
            local_applied,
            probe_last,
            leader_behind,
            from
        );
    }
    if leader_behind {
        crate::log_line!(
            "[repl] leader last_seq {} is behind local applied_seq {}; \
             forcing snapshot resync (divergent local history)",
            session.welcome_last_seq,
            local_applied
        );
    }
    session
        .send_frame(
            MSG_SUBSCRIBE,
            &subscribe_payload(from, state.term(), force_snapshot_now, &state.node_id()),
        )
        .await?;
    let mut receiver: Option<SnapshotReceiver> = None;
    // A layout fence is durable: ask for a snapshot on the very first
    // subscribe after a restart too, rather than replaying the record
    // that could not be applied (design §8.4.5).
    let mut force_snapshot_next = false;
    loop {
        if state.role() != Role::Replica {
            return Ok(());
        }
        let frame = match tokio::time::timeout(Duration::from_secs(30), session.recv_frame()).await
        {
            Ok(Ok(f)) => f,
            Ok(Err(e)) => return Err(e),
            Err(_) => {
                // Idle: nudge with a fetch.
                let _ = session
                    .send_frame(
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
                // F1 (durability audit): append the whole frame
                // first, wait for ONE group-commit fsync wave
                // (`wait_synced_through`), and only then apply and
                // ack. Previously this path applied and acked
                // straight off `append_at` under `WalSync::Batch`,
                // so a replica ack rested on page-cache bytes and
                // kept flowing after a sticky WAL sync failure —
                // `--ack-mode replicas=N` client-acks were not
                // power-loss durable on the replica copy. Holding
                // the wait until here keeps one fsync per frame
                // (the leader ships up to 128 records per frame),
                // not one per record.
                //
                // Hold the repl write lock across the overlap
                // re-checks, `append_at`, the sync wait, and apply:
                // a concurrent manual `promote` also takes it for
                // its whole truncate-tail + TermStart-append +
                // apply sequence. Without the lock spanning
                // append_at, promote could truncate this record's
                // seq and reuse it for TermStart between our WAL
                // append and our apply — the stale record would
                // then apply ghost rows the new leader's log does
                // not contain (promote's truncation narrowed that
                // race to append-vs-apply; this closes it).
                let _repl_lock = engine.repl_write_lock().lock();
                let mut to_apply: Vec<LogRecord> = Vec::new();
                let mut appended_through: u64 = 0;
                for _ in 0..count {
                    let frame_bytes = match r.bytes() {
                        Ok(b) => b,
                        Err(_) => break,
                    };
                    let record = match decode_frame_bytes(&frame_bytes) {
                        Ok(Some(rec)) => rec,
                        Ok(None) => continue,
                        Err(e) => {
                            // A record we cannot decode must NEVER be
                            // silently skipped: that leaves the follower
                            // diverged while it keeps ACKing (mixed-version
                            // leaders write kinds/tags older builds cannot
                            // read). Refuse loudly, poison this node so it
                            // cannot be promoted with divergent data, and
                            // end the session instead of acknowledging.
                            return Err(refuse_undecodable_record(state, &e));
                        }
                    };
                    // Divergence: overlapping seq whose record differs
                    // from ours at the same seq (see
                    // `overlap_record_diverged`).
                    if record.seq <= state.applied_seq() {
                        if std::env::var_os("ESUYO_REPL_DEBUG").is_some() {
                            crate::log_line!(
                                "[repl] overlap record seq={} term={} applied={}",
                                record.seq,
                                record.term,
                                state.applied_seq()
                            );
                        }
                        if overlap_record_diverged(state, &record) {
                            diverged = true;
                            break;
                        }
                        continue;
                    }
                    if let Some(wal) = state.wal() {
                        match wal.append_at(&record) {
                            Ok(_) => {
                                appended_through = appended_through.max(record.seq);
                            }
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
                    to_apply.push(record);
                }
                // Durable before apply/ack: one fsync wave covers
                // the frame. On failure (including a sticky
                // `sync_error` from an earlier wave) the session
                // ends WITHOUT an ack for this frame — the leader
                // treats the replica as not acked and the client
                // write is not acked on this copy. Appended-but-
                // unapplied records stay in the WAL; the resend
                // after reconnect finds them as duplicates
                // (`append_at` Ok(false)), re-waits, and applies.
                if appended_through > 0 {
                    if let Some(wal) = state.wal() {
                        wal.wait_synced_through(appended_through)?;
                    }
                }
                for record in &to_apply {
                    match engine.apply_log_record_locked(record) {
                        Ok(()) => {}
                        Err(Error::LogGap(_)) => {
                            // Store position moved (e.g. torn recovery needed
                            // a resubscribe); ask leader to resend from here.
                            continue;
                        }
                        Err(_) if state.needs_snapshot() => {
                            // Apply recorded a durable layout fence: this
                            // record's positions belong to another layout,
                            // so stop applying and resync from a snapshot.
                            // Do NOT end the session — that would retry the
                            // same record forever and wedge the replica.
                            diverged = true;
                            break;
                        }
                        Err(Error::CorruptLog(reason))
                            if !state.is_raft_mode() && state.role() == Role::Replica =>
                        {
                            // Apply rejected the record against local
                            // state (e.g. a manual-failover ex-leader
                            // whose divergent local rows occupy the
                            // positions this record addresses) without
                            // recording a fence. Ending the session here
                            // would retry the same record forever and
                            // wedge the node — safe, but never healing,
                            // and invisible at default log level. The
                            // leader's record is well-formed (it
                            // applied there); local history diverged,
                            // so fence durably and resync by snapshot
                            // like the layout-mismatch path above.
                            let _ = state.note_layout_fence(
                                record.seq,
                                format!("divergent record rejected at apply: {reason}"),
                            );
                            crate::log_line!(
                                "[repl] layout fence at seq {}: {reason}; \
                                 resyncing from leader snapshot",
                                record.seq
                            );
                            diverged = true;
                            break;
                        }
                        Err(e) => return Err(e),
                    }
                    if record.term > state.term() {
                        let _ = state.set_term(record.term);
                    }
                }
                drop(_repl_lock);
                // Our ack tells the leader it may client-ack up to
                // here: raise the cross-term acked floor before
                // sending (see `ReplState::note_own_ack`).
                state.note_own_ack(state.applied_seq());
                let _ = session
                    .send_frame(
                        MSG_ACK,
                        &ack_payload(&state.node_id(), state.applied_seq(), state.term()),
                    )
                    .await;
                if diverged {
                    force_snapshot_next = true;
                }
                if force_snapshot_next {
                    session
                        .send_frame(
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
                state.note_own_ack(state.applied_seq());
                let _ = session
                    .send_frame(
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
                session
                    .send_frame(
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
    session.send_frame(MSG_ADMIN_REQUEST, &payload).await?;
    let frame = tokio::time::timeout(Duration::from_secs(30), session.recv_frame())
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

    #[tokio::test]
    async fn unauthenticated_frame_length_is_limited() {
        // Only the length prefix: it must be refused on sight, not
        // allocated and then awaited.
        let claim = (MAX_HANDSHAKE_FRAME as u32 + 1).to_le_bytes();
        let err = read_plain_frame(&mut claim.as_slice())
            .await
            .expect_err("oversized handshake frame");
        assert!(err.to_string().contains("frame length"), "{err}");
    }

    #[tokio::test]
    async fn promote_warns_when_known_replica_is_ahead() {
        // Manual promote is an operator decision and still
        // proceeds, but when this node's own replica records prove
        // a peer acked past our applied seq, the answer must warn
        // that acked writes may be truncated away.
        let mk = || {
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().to_path_buf();
            let state = ReplState::new(root.clone(), crate::repl::state::ReplConfig::default())
                .expect("repl state");
            let opts = crate::EngineOptions {
                replication: Some(state.clone()),
                ..Default::default()
            };
            let engine = Arc::new(
                crate::Engine::open_with_options(root.to_str().expect("root utf8"), opts)
                    .expect("engine"),
            );
            (dir, engine, state)
        };
        let (_d1, engine, state) = mk();
        state.note_replica_ack("peer-ahead", 99, 1);
        let out = execute_admin(&engine, &state, "promote", "").await;
        assert!(out.contains("promoted"), "{out}");
        assert!(
            out.contains("WARNING") && out.contains("99"),
            "expected ahead-of-us warning, got {out}"
        );

        let (_d2, engine, state) = mk();
        let out = execute_admin(&engine, &state, "promote", "").await;
        assert!(out.contains("promoted"), "{out}");
        assert!(
            !out.contains("WARNING"),
            "no peer proved ahead: unexpected warning in {out}"
        );

        // Cross-term floor: acks this node sent as a follower in an
        // earlier term (no in-memory replica record exists now)
        // must still warn when they prove acked writes beyond our
        // applied seq.
        let (_d3, engine, state) = mk();
        state.note_own_ack(77);
        let out = execute_admin(&engine, &state, "promote", "").await;
        assert!(out.contains("promoted"), "{out}");
        assert!(
            out.contains("WARNING") && out.contains("77"),
            "expected cross-term floor warning, got {out}"
        );
    }

    #[test]
    fn overlap_probe_verifies_record_identity_and_snapshot_base() {
        // The manual-failover probe resends our last applied record
        // and compares it against our WAL. Three cases:
        // (1) identical record -> shared prefix, stream on;
        // (2) same term, different record (independent branches can
        //     share a term value) -> diverged;
        // (3) snapshot base: install reset the WAL to the base seq,
        //     so the probe record at applied == base is not in the
        //     WAL at all — unverifiable in manual mode -> diverged
        //     (resync) instead of streaming onto an unverified base.
        // Raft mode keeps the old lenient behavior for (3).
        use crate::repl::state::ReplMode;
        use crate::{LogRecord, RecordKind};

        let mk_state = |mode: ReplMode| {
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().join("data");
            std::fs::create_dir_all(&root).expect("root");
            let wal_dir = dir.path().join("wal");
            let cfg = crate::repl::state::ReplConfig {
                mode,
                wal_dir: Some(wal_dir.clone()),
                ..Default::default()
            };
            let state = ReplState::new(root, cfg.clone()).expect("repl state");
            let wal = crate::repl::log::Wal::open(&wal_dir, cfg.wal_config()).expect("open wal");
            state.attach_wal(wal.clone());
            (dir, state, wal)
        };
        let noop = |seq: u64, term: u64| LogRecord::new(seq, term, RecordKind::Noop);

        let (_d, state, wal) = mk_state(ReplMode::Manual);
        wal.append_at(&noop(1, 1)).expect("append 1");
        wal.append_at(&noop(2, 1)).expect("append 2");
        state.set_applied_for_test(2).expect("applied 2");

        // (1) Identical probe record: shared prefix.
        assert!(
            !overlap_record_diverged(&state, &noop(2, 1)),
            "identical overlap record must not diverge"
        );
        // (2a) Different term at the same seq.
        assert!(
            overlap_record_diverged(&state, &noop(2, 9)),
            "term mismatch at overlap must diverged"
        );
        // (2b) Same term, different record bytes.
        let other = LogRecord::new(
            2,
            1,
            RecordKind::DropTable {
                name: "other".to_string(),
            },
        );
        assert!(
            overlap_record_diverged(&state, &other),
            "same-term different record must diverged"
        );

        // (3) Snapshot-base state: WAL reset to base 2, applied 2,
        // no WAL record at seq 2 and no stored base identity.
        // Even a byte-identical leader record is unverifiable ->
        // manual mode resyncs.
        wal.reset_to(2, 1, 0).expect("reset to snapshot base");
        assert!(
            overlap_record_diverged(&state, &noop(2, 1)),
            "unverifiable snapshot-base probe must diverged in manual mode"
        );

        // (4) Snapshot base WITH stored identity (the manifest's
        // term + record-at-base CRC, as install now persists): the
        // probe verifies against the CRC, so a successor sharing
        // the term value but holding a different record at the
        // base seq still diverges — the residual hole the
        // term-only probe missed — while the genuine successor's
        // identical record streams on without a resync loop.
        let base_crc = crate::repl::log::crc32c(
            &crate::repl::record::encode_payload(&RecordKind::Noop).expect("encode noop"),
        );
        state
            .set_snapshot_base(2, 1, Some(base_crc))
            .expect("store snapshot base");
        assert!(
            !overlap_record_diverged(&state, &noop(2, 1)),
            "identical record at a CRC-verified snapshot base must not diverged"
        );
        assert!(
            overlap_record_diverged(&state, &other),
            "same-term different record at snapshot base must diverged by CRC"
        );
        assert!(
            overlap_record_diverged(&state, &noop(2, 9)),
            "different-term record at snapshot base must diverged"
        );
        assert!(
            probe_verifiable(&state, 2),
            "CRC-verified snapshot base must count as probe-verifiable"
        );

        // Raft mode: unverifiable probe keeps the lenient path.
        let (_d2, rstate, rwal) = mk_state(ReplMode::Raft);
        rwal.append_at(&noop(1, 1)).expect("append 1");
        rwal.append_at(&noop(2, 1)).expect("append 2");
        rstate.set_applied_for_test(2).expect("applied 2");
        rwal.reset_to(2, 1, 0).expect("reset to snapshot base");
        assert!(
            !overlap_record_diverged(&rstate, &noop(2, 1)),
            "raft mode must not force resync on unverifiable probe"
        );
    }

    #[tokio::test]
    async fn repl_listener_caps_connections() {
        // Regression: the replication listener spawned an unbounded
        // task per accepted socket. After the 256-connection cap, the
        // next peer must be dropped promptly (pre-fix it received a
        // Challenge and was accepted like every other connection).
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = ReplState::new(root.clone(), crate::repl::state::ReplConfig::default())
            .expect("repl state");
        let opts = crate::EngineOptions {
            replication: Some(state.clone()),
            ..Default::default()
        };
        let engine = Arc::new(
            crate::Engine::open_with_options(root.to_str().expect("root utf8"), opts)
                .expect("engine"),
        );
        let handle = start_node(
            engine,
            state,
            NodeConfig {
                allow_insecure_loopback: true,
                secret: None,
                listen_addr: Some("127.0.0.1:0".to_string()),
                follow_addr: None,
            },
        )
        .await
        .expect("start repl node");
        let addr = handle.repl_addr().expect("repl listen addr");

        let mut clients = Vec::new();
        for _ in 0..=256 {
            clients.push(TcpStream::connect(addr).await.expect("connect repl"))
        }
        let mut excess = clients.pop().expect("excess client");
        let mut buf = [0u8; 64];
        let outcome = tokio::time::timeout(Duration::from_secs(3), async {
            match tokio::io::AsyncReadExt::read(&mut excess, &mut buf).await {
                Ok(0) => Ok::<(), String>(()),
                Ok(n) => Err(format!(
                    "excess connection received {n} bytes instead of being dropped"
                )),
                Err(e) => Err(format!("excess connection read error: {e}")),
            }
        })
        .await;
        handle.shutdown();
        match outcome {
            Ok(Ok(())) => {}
            Ok(Err(msg)) => panic!("{msg}"),
            Err(_) => panic!("excess replication connection was not dropped promptly"),
        }
    }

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
        assert!(m.visible.is_empty() && m.open_tx.is_empty());
        // The §5.4 sections round-trip through the same encoding
        // the snapshot sender writes.
        let mut body = Vec::new();
        w_u64(&mut body, 9);
        w_u64(&mut body, 4);
        w_u32(&mut body, 0);
        w_u32(&mut body, 1);
        w_str(&mut body, "trades");
        w_str(&mut body, "2026.12.11");
        w_u64(&mut body, 3);
        w_u32(&mut body, 1);
        w_u64(&mut body, 900);
        w_str(&mut body, "trades");
        w_u64(&mut body, 1);
        w_u64(&mut body, 8);
        w_u64(&mut body, 1);
        w_u32(&mut body, 1);
        w_str(&mut body, "2026.12.11");
        w_u32(&mut body, 2);
        w_u64(&mut body, 0);
        w_u64(&mut body, 5);
        let m = parse_snapshot_manifest(&body).expect("manifest with sections");
        assert_eq!(m.visible.len(), 1);
        assert_eq!(m.visible[0].rows, 3);
        assert_eq!(m.open_tx.len(), 1);
        assert_eq!(m.open_tx[0].txid, 900);
        assert_eq!(m.open_tx[0].first_seq, 8);
        assert_eq!(m.open_tx[0].next_chunk_seq, 1);
        assert_eq!(m.open_tx[0].partitions[0].placement, 2);
        assert_eq!(m.open_tx[0].partitions[0].rows_so_far, 5);
        assert_eq!(
            m.base_record_crc, None,
            "absent base section parses as None"
        );
        // Catalog + snapshot-base identity sections round-trip.
        let mut body = Vec::new();
        w_u64(&mut body, 11);
        w_u64(&mut body, 5);
        w_u32(&mut body, 0); // entries
        w_u32(&mut body, 0); // visible
        w_u32(&mut body, 0); // open_tx
        w_u32(&mut body, 1); // tables
        w_str(&mut body, "t");
        w_u64(&mut body, 7);
        w_u64(&mut body, 2);
        w_str(&mut body, "");
        w_str(&mut body, "00");
        w_u32(&mut body, 1); // base_record_crc present
        w_u32(&mut body, 0xCAFE);
        let m = parse_snapshot_manifest(&body).expect("manifest with base identity");
        assert_eq!(m.tables.len(), 1);
        assert_eq!(m.tables[0].cluster_by, None);
        assert_eq!(m.base_record_crc, Some(0xCAFE));
        // An invalid base-record flag is rejected, not misparsed.
        let mut body = Vec::new();
        w_u64(&mut body, 11);
        w_u64(&mut body, 5);
        w_u32(&mut body, 0);
        w_u32(&mut body, 0);
        w_u32(&mut body, 0);
        w_u32(&mut body, 0); // tables
        w_u32(&mut body, 9); // bogus present flag
        assert!(parse_snapshot_manifest(&body).is_err());
        // An absurd section count is rejected, not allocated.
        let mut body = Vec::new();
        w_u64(&mut body, 7);
        w_u64(&mut body, 3);
        w_u32(&mut body, 0);
        w_u32(&mut body, u32::MAX);
        assert!(parse_snapshot_manifest(&body).is_err());
    }

    // --- secure framing (current protocol version) -------------------

    fn key(byte: u8) -> [u8; 32] {
        [byte; 32]
    }

    async fn write_bytes(tx: &mut TxState, ty: u8, payload: &[u8]) -> Vec<u8> {
        // `Vec<u8>` implements tokio's AsyncWrite.
        let mut buf: Vec<u8> = Vec::new();
        write_secure_frame(&mut buf, tx, ty, payload)
            .await
            .expect("write secure frame");
        buf
    }

    #[tokio::test]
    async fn secure_frames_roundtrip_in_sequence() {
        let mut tx = TxState::new(key(7));
        let mut bytes = write_bytes(&mut tx, 5, b"hello").await;
        bytes.extend(write_bytes(&mut tx, 6, b"").await);
        let mut rx = RxState::new(key(7));
        let mut reader = std::io::Cursor::new(bytes);
        let (ty, body) = read_secure_frame(&mut reader, &mut rx)
            .await
            .expect("read")
            .expect("frame");
        assert_eq!((ty, body.as_slice()), (5, b"hello".as_slice()));
        let (ty, body) = read_secure_frame(&mut reader, &mut rx)
            .await
            .expect("read")
            .expect("frame");
        assert_eq!(ty, 6);
        assert!(body.is_empty());
    }

    #[tokio::test]
    async fn secure_frame_replay_and_reorder_rejected() {
        let mut tx = TxState::new(key(9));
        let f1 = write_bytes(&mut tx, 5, b"first").await;
        let f2 = write_bytes(&mut tx, 5, b"second").await;
        // Replay: f1 again after f1 was consumed (seq moved on).
        let mut rx = RxState::new(key(9));
        let mut stream = f1.clone();
        stream.extend_from_slice(&f1);
        let mut reader = std::io::Cursor::new(stream);
        assert!(read_secure_frame(&mut reader, &mut rx)
            .await
            .expect("read")
            .is_some());
        let err = read_secure_frame(&mut reader, &mut rx)
            .await
            .expect_err("replay");
        assert!(err.to_string().contains("sequence mismatch"), "{err}");
        // Reorder: f2 delivered where f1 is expected.
        let mut rx = RxState::new(key(9));
        let mut stream = f2.clone();
        stream.extend_from_slice(&f1);
        let mut reader = std::io::Cursor::new(stream);
        let err = read_secure_frame(&mut reader, &mut rx)
            .await
            .expect_err("reorder");
        assert!(err.to_string().contains("sequence mismatch"), "{err}");
    }

    #[tokio::test]
    async fn secure_frame_bitflip_reflection_and_truncation_rejected() {
        let mut tx = TxState::new(key(11));
        let mut frame = write_bytes(&mut tx, 5, b"payload-bytes").await;
        // Bit flip inside the payload: MAC must fail.
        let mut tampered = frame.clone();
        let idx = 4 + FRAME_SEQ_LEN + 1 + 2;
        tampered[idx] ^= 1;
        let mut rx = RxState::new(key(11));
        let mut reader = std::io::Cursor::new(tampered);
        let err = read_secure_frame(&mut reader, &mut rx)
            .await
            .expect_err("bitflip");
        assert!(err.to_string().contains("authentication failed"), "{err}");
        // Reflection: a client->server frame read under the
        // server->client key must fail (directional keys).
        let mut rx_other = RxState::new(key(12));
        let mut reader = std::io::Cursor::new(frame.clone());
        assert!(read_secure_frame(&mut reader, &mut rx_other).await.is_err());
        // Truncation mid-frame: error, never a panic/success.
        frame.truncate(10);
        let mut rx = RxState::new(key(11));
        let mut reader = std::io::Cursor::new(frame);
        assert!(read_secure_frame(&mut reader, &mut rx).await.is_err());
    }

    #[tokio::test]
    async fn secure_frame_oversized_length_rejected_before_allocating() {
        // Only the 4-byte length prefix is supplied: the reader must
        // reject from the header alone, without waiting for (or
        // allocating) a MAX_FRAME-sized body.
        let mut bytes = Vec::new();
        w_u32(&mut bytes, (MAX_FRAME + 1) as u32);
        let mut rx = RxState::new(key(13));
        let mut reader = std::io::Cursor::new(bytes);
        let err = read_secure_frame(&mut reader, &mut rx)
            .await
            .expect_err("oversized length");
        assert!(err.to_string().contains("length"), "{err}");
        // A too-short secure length (old plain framing) is likewise
        // rejected from the header.
        let mut bytes = Vec::new();
        w_u32(&mut bytes, 5);
        bytes.extend_from_slice(&[0u8; 5]);
        let mut reader = std::io::Cursor::new(bytes);
        assert!(read_secure_frame(&mut reader, &mut rx).await.is_err());
    }

    #[tokio::test]
    async fn secure_frame_small_type_cap_rejected_from_header() {
        // M-2: a heartbeat declaring more than the small-type cap is
        // refused from the header alone - no body is read/buffered.
        let len = (MAX_SMALL_FRAME + 1) as u32;
        let mut bytes = Vec::new();
        w_u32(&mut bytes, len);
        bytes.extend_from_slice(&0u64.to_le_bytes()); // seq 0
        bytes.push(MSG_HEARTBEAT);
        let mut rx = RxState::new(key(13));
        let mut reader = std::io::Cursor::new(bytes);
        let err = read_secure_frame(&mut reader, &mut rx)
            .await
            .expect_err("oversized heartbeat");
        assert!(err.to_string().contains("cap"), "{err}");
    }

    #[tokio::test]
    async fn secure_frame_declared_huge_body_is_not_preallocated() {
        // M-2: declaring a 256 MiB entries frame and stalling must
        // not complete the read (no declared-length allocation is
        // waiting on the body; the reader streams in chunks).
        use tokio::io::AsyncWriteExt;
        let (mut client, mut server) = tokio::io::duplex(64 * 1024);
        let mut head = Vec::new();
        w_u32(&mut head, MAX_FRAME as u32);
        head.extend_from_slice(&0u64.to_le_bytes());
        head.push(MSG_ENTRIES);
        client.write_all(&head).await.expect("write head");
        client
            .write_all(&[7u8; 100])
            .await
            .expect("write partial body");
        client.flush().await.expect("flush");
        let mut rx = RxState::new(key(13));
        let read_task = tokio::spawn(async move { read_secure_frame(&mut server, &mut rx).await });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !read_task.is_finished(),
            "stalled declared-huge frame must pend on the stream, \
             not on a huge pre-allocated buffer that fills instantly"
        );
        drop(client);
        let joined = tokio::time::timeout(Duration::from_secs(5), read_task)
            .await
            .expect("reader must end on EOF")
            .expect("join");
        assert!(joined.is_err(), "truncated huge frame must error");
    }

    #[tokio::test]
    async fn secure_frame_stalled_body_times_out() {
        // B1: a header declaring a bulk frame whose body stalls
        // must fail at the per-frame read deadline, not pend
        // forever on the connection task.
        use tokio::io::AsyncWriteExt;
        let (mut client, mut server) = tokio::io::duplex(64 * 1024);
        let mut head = Vec::new();
        w_u32(&mut head, MAX_FRAME as u32);
        head.extend_from_slice(&0u64.to_le_bytes());
        head.push(MSG_ENTRIES);
        client.write_all(&head).await.expect("write head");
        client.flush().await.expect("flush");
        let mut rx = RxState::new(key(13));
        let joined = tokio::time::timeout(
            Duration::from_secs(5),
            read_secure_frame_with_timeout(&mut server, &mut rx, Duration::from_millis(50)),
        )
        .await
        .expect("reader must finish at the deadline");
        let err = joined.expect_err("stalled body must time out");
        assert!(err.to_string().contains("timed out"), "{err}");
        drop(client);
    }

    #[tokio::test]
    async fn secure_frame_idle_timeout_allows_progressing_slow_peer() {
        // #101 round 2: a frame whose total transfer time exceeds the
        // idle deadline must still complete while every chunk makes
        // progress (throttled link, large batch). The old whole-frame
        // timeout would kill it at `idle`.
        use tokio::io::AsyncReadExt;
        let (mut client, mut server) = tokio::io::duplex(64 * 1024);
        let payload = vec![42u8; 512 * 1024];
        let mut tx = TxState::new(key(7));
        // Slow drain: 8 KiB every 10 ms (~0.8 MB/s effective once the
        // duplex buffer is full), so the 512 KiB frame takes well
        // over the 150 ms idle deadline in total.
        let drain = tokio::spawn(async move {
            let mut sink = Vec::new();
            let mut chunk = [0u8; 8192];
            loop {
                match server.read(&mut chunk).await {
                    Ok(0) => break,
                    Ok(n) => {
                        sink.extend_from_slice(&chunk[..n]);
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    Err(_) => break,
                }
            }
            sink
        });
        let t0 = std::time::Instant::now();
        let res = tokio::time::timeout(
            Duration::from_secs(30),
            write_secure_frame_with_idle_timeout(
                &mut client,
                &mut tx,
                MSG_ENTRIES,
                &payload,
                Duration::from_millis(150),
            ),
        )
        .await
        .expect("writer must finish");
        res.expect("progressing slow peer must not be timed out");
        assert!(
            t0.elapsed() > Duration::from_millis(150),
            "test must actually span longer than the idle deadline (took {:?})",
            t0.elapsed()
        );
        drop(client);
        let wire = tokio::time::timeout(Duration::from_secs(10), drain)
            .await
            .expect("drain finishes on EOF")
            .expect("drain join");
        assert_eq!(wire.len(), payload.len() + SECURE_FRAME_OVERHEAD + 4);
    }

    #[tokio::test]
    async fn secure_frame_idle_timeout_stalled_peer_times_out() {
        // Negative control for the progressing case: a peer that
        // never reads stalls a chunk past the idle deadline and the
        // write fails TimedOut instead of pinning forever.
        let (mut client, _server) = tokio::io::duplex(64 * 1024);
        let payload = vec![7u8; 512 * 1024];
        let mut tx = TxState::new(key(7));
        let t0 = std::time::Instant::now();
        let res = tokio::time::timeout(
            Duration::from_secs(10),
            write_secure_frame_with_idle_timeout(
                &mut client,
                &mut tx,
                MSG_ENTRIES,
                &payload,
                Duration::from_millis(150),
            ),
        )
        .await
        .expect("stalled write must end at the idle deadline, not hang");
        let err = res.expect_err("stalled peer must time out");
        assert!(
            matches!(&err, Error::Io(io) if io.kind() == std::io::ErrorKind::TimedOut),
            "expected TimedOut io error, got {err:?}"
        );
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "took {:?}",
            t0.elapsed()
        );
    }

    #[tokio::test]
    async fn start_node_refuses_no_secret_without_opt_in() {
        // M-1: enabling the replication listener with no secret and
        // no explicit insecure-loopback opt-in is refused.
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = ReplState::new(root.clone(), crate::repl::state::ReplConfig::default())
            .expect("repl state");
        let opts = crate::EngineOptions {
            replication: Some(state.clone()),
            ..Default::default()
        };
        let engine = Arc::new(
            crate::Engine::open_with_options(root.to_str().expect("root utf8"), opts)
                .expect("engine"),
        );
        let err = match start_node(
            Arc::clone(&engine),
            Arc::clone(&state),
            NodeConfig {
                allow_insecure_loopback: false,
                secret: None,
                listen_addr: Some("127.0.0.1:0".to_string()),
                follow_addr: None,
            },
        )
        .await
        {
            Ok(_) => panic!("no-secret listener without opt-in must refuse"),
            Err(e) => e,
        };
        assert!(
            err.to_string().contains("refusing to enable replication"),
            "{err}"
        );

        // With the explicit opt-in it starts, but mutating admin ops
        // still require a secret; status remains available.
        let handle = start_node(
            engine,
            state,
            NodeConfig {
                allow_insecure_loopback: true,
                secret: None,
                listen_addr: Some("127.0.0.1:0".to_string()),
                follow_addr: None,
            },
        )
        .await
        .expect("insecure-loopback opt-in starts");
        let addr = handle.repl_addr().expect("repl addr").to_string();
        for op in [
            "promote",
            "demote",
            "compact",
            "add-node",
            "remove-node",
            "snapshot",
        ] {
            let reply = admin_command(&addr, &None, "test-node", op, "1")
                .await
                .expect("admin reply");
            assert!(
                reply.contains("requires a cluster secret"),
                "{op} must refuse without a secret, got: {reply}"
            );
        }
        let status = admin_command(&addr, &None, "test-node", "status", "")
            .await
            .expect("status reply");
        assert!(
            !status.contains("requires a cluster secret"),
            "status stays available in loopback mode: {status}"
        );
        handle.shutdown();
    }

    #[test]
    fn handshake_keys_and_proofs_are_domain_separated() {
        let secret = Some(b"cluster-secret".to_vec());
        let transcript =
            handshake_transcript(2, &[1u8; 32], &[2u8; 32], 3, 4, "leader", "follower");
        let (c2s, s2c) = session_keys(&secret, &transcript);
        assert_ne!(c2s, s2c, "directional keys must differ (anti-reflection)");
        let (c2s_again, _) = session_keys(&secret, &transcript);
        assert_eq!(c2s, c2s_again, "derivation is deterministic");
        let other = handshake_transcript(2, &[1u8; 32], &[9u8; 32], 3, 4, "leader", "follower");
        let (c2s_other, _) = session_keys(&secret, &other);
        assert_ne!(c2s, c2s_other, "keys bind both nonces");
        let (c2s_nosecret, _) = session_keys(&None, &transcript);
        assert_ne!(
            c2s, c2s_nosecret,
            "secret-derived keys differ from loopback mode"
        );
        let proof_client = hmac256(b"cluster-secret", &[CLIENT_PROOF_LABEL, &transcript]);
        let proof_server = hmac256(b"cluster-secret", &[SERVER_PROOF_LABEL, &transcript]);
        assert_ne!(proof_client, proof_server);
    }

    /// A peer advertising an older protocol version is refused at the
    /// handshake, before any WAL frame is exchanged. Regression for
    /// the v4/v5 boundary: v4 binaries cannot decode record kinds
    /// 20/21/22 and must never enter a v5 leader's session.
    #[tokio::test]
    async fn handshake_refuses_older_protocol_version() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let old_version = PROTO_VERSION - 1;
        let server = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("accept");
            let mut challenge = Vec::new();
            w_u32(&mut challenge, old_version);
            challenge.extend_from_slice(&[7u8; 32]);
            w_u64(&mut challenge, 1);
            w_str(&mut challenge, "old-leader");
            write_plain_frame(&mut sock, MSG_CHALLENGE, &challenge)
                .await
                .expect("challenge");
            // Keep the socket open until the client has rejected it.
            tokio::time::sleep(Duration::from_secs(2)).await;
        });
        let stream = TcpStream::connect(addr).await.expect("connect");
        let err = match connect_client_on_stream(&None, "new-follower", 1, stream).await {
            Ok(_) => panic!("an older protocol version must be refused"),
            Err(e) => e,
        };
        let msg = err.to_string();
        assert!(
            msg.contains("another protocol version are refused"),
            "{msg}"
        );
        assert!(msg.contains(&format!("v{PROTO_VERSION}")), "{msg}");
        server.abort();
    }

    /// A follower that receives a record it cannot decode must refuse
    /// loudly and durably, never skip it: skipping leaves the follower
    /// silently diverged while it keeps ACKing the leader. Regression
    /// for the mixed-version stop-all upgrade rule (OPERATIONS.md).
    #[test]
    fn undecodable_record_poisons_node_and_explains_upgrade() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = ReplState::new(
            dir.path().to_path_buf(),
            crate::repl::state::ReplConfig::default(),
        )
        .expect("repl state");
        assert!(state.apply_poison().is_none());

        let decode_err = Error::Repl("unknown record kind 17".into());
        let err = refuse_undecodable_record(&state, &decode_err);
        let msg = err.to_string();
        assert!(msg.contains("cannot decode"), "{msg}");
        assert!(msg.contains("mixed-version"), "{msg}");
        assert!(msg.contains("upgrade"), "{msg}");
        assert!(
            !state.is_write_allowed(),
            "poisoned node must refuse writes"
        );

        let poisoned = state.apply_poison().expect("node poisoned");
        assert!(poisoned.contains("upgrade"), "{poisoned}");
        // Repeating the failure keeps the same reason (no reason churn).
        let again = refuse_undecodable_record(&state, &decode_err).to_string();
        assert_eq!(again, msg);
        assert_eq!(state.apply_poison().as_deref(), Some(poisoned.as_str()));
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
