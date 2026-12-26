//! MITM authentication tests for the replication transport (protocol
//! v2): per-frame HMAC-SHA256 with a per-connection directional key and
//! a monotonic sequence number, plus mutual handshake authentication.
//!
//! Each attack below was first run against the pre-fix protocol
//! (frames carried only a WAL CRC / no MAC at all) and was *accepted*
//! there: a bit-flipped Entries payload with a recomputed WAL CRC was
//! applied with the forged value, a replayed Entries frame was
//! applied/skipped silently on the same connection, reordered frames
//! were absorbed without dropping the connection, and a rogue leader
//! with no knowledge of the cluster secret was obeyed (its forged
//! records applied). After the fix every attack must be rejected and
//! the connection closed (observable as a fresh proxy connection once
//! the follower reconnects and catches up with the genuine bytes).
//!
//! The proxy is deliberately length-frame aware only: it forwards
//! `[len][body]` frames in both directions and tampers with bytes,
//! duplicating or reordering whole frames. It does not know the
//! cluster secret, exactly like an on-path attacker.

#![cfg(feature = "server")]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use esuyo_tsdb::repl::log::{crc32c, decode_frame_bytes};
use esuyo_tsdb::repl::net::{admin_command, start_node, NodeConfig, NodeHandle};
use esuyo_tsdb::{AckMode, Engine, EngineOptions, QueryResult, ReplConfig, ReplState, Role, Value};

const SECRET: &[u8] = b"mitm-test-cluster-secret";

fn repl_engine(root: &std::path::Path, role: Role, node: &str) -> (Arc<Engine>, Arc<ReplState>) {
    let rcfg = ReplConfig {
        node_id: node.to_string(),
        initial_role: Some(role),
        ack_mode: AckMode::Local,
        ack_timeout_ms: 400,
        ..Default::default()
    };
    let state = ReplState::new(root.to_path_buf(), rcfg).expect("state");
    let _ = state.set_role(role);
    let opts = EngineOptions {
        replication: Some(Arc::clone(&state)),
        ..EngineOptions::default()
    };
    let engine = Engine::open_with_options(root, opts).expect("engine");
    (Arc::new(engine), state)
}

fn count(engine: &Engine, table: &str) -> i64 {
    match engine
        .execute(&format!("SELECT COUNT(*) FROM {table}"))
        .expect("count")
    {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Long(n)) => *n,
            other => panic!("unexpected {other:?}"),
        },
        other => panic!("unexpected {other:?}"),
    }
}

fn first_px(engine: &Engine) -> f64 {
    match engine.execute("SELECT px FROM trades").expect("select px") {
        QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
            Some(Value::Float(f)) => *f,
            other => panic!("unexpected px cell {other:?}"),
        },
        other => panic!("unexpected {other:?}"),
    }
}

async fn wait_until<F: FnMut() -> bool>(mut pred: F, timeout: Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    loop {
        if pred() {
            return true;
        }
        if std::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

// ---------------------------------------------------------------------
// Raw length-frame IO + MITM proxy
// ---------------------------------------------------------------------

/// Read one raw `[len u32 LE][body]` frame (len prefix included in the
/// returned bytes so it can be forwarded verbatim).
async fn read_raw_frame<R>(r: &mut R) -> Option<Vec<u8>>
where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut len_buf = [0u8; 4];
    r.read_exact(&mut len_buf).await.ok()?;
    let len = u32::from_le_bytes(len_buf) as usize;
    if len == 0 || len > 512 * 1024 * 1024 {
        return None;
    }
    let mut raw = Vec::with_capacity(4 + len);
    raw.extend_from_slice(&len_buf);
    raw.resize(4 + len, 0);
    r.read_exact(&mut raw[4..]).await.ok()?;
    Some(raw)
}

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
fn plain_frame(ty: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + payload.len());
    w_u32(&mut out, (payload.len() + 1) as u32);
    out.push(ty);
    out.extend_from_slice(payload);
    out
}

#[derive(Clone, Copy, PartialEq)]
enum Attack {
    /// Flip a payload bit in the first Entries frame and recompute
    /// the (unkeyed) WAL CRC32C so a CRC-only receiver accepts it.
    BitFlipEntries,
    /// Deliver the first Entries frame twice.
    ReplayEntries,
    /// Hold the first Entries frame, deliver the second first.
    ReorderEntries,
    /// Flip a bit in the first AdminResponse payload.
    BitFlipAdminResponse,
}

/// Evidence log for the proxy (#486): every leader->follower frame
/// the proxy reads (upstream order) and the key delivery decisions,
/// with secure-frame sequence numbers and the WAL record seqs inside
/// Entries payloads. A failure message dumps this log so it shows
/// what the follower was actually sent, in what order — not just
/// "no second connection appeared".
#[derive(Default)]
struct MitmState {
    lines: Vec<String>,
    subscribed: bool,
    held_first: bool,
    reordered: bool,
    tampered_entries: bool,
    replayed_entries: bool,
    tampered_admin: bool,
}

type SharedMitmState = Arc<std::sync::Mutex<MitmState>>;

fn mitm_log(state: &SharedMitmState, line: String) {
    {
        let mut g = state.lock().expect("mitm state");
        g.lines.push(line.clone());
    }
    eprintln!("[mitm486] {line}");
}

fn secure_seq_of(raw: &[u8]) -> Option<u64> {
    raw.get(4..12)
        .map(|b| u64::from_le_bytes(b.try_into().unwrap_or([0u8; 8])))
}

/// WAL seqs inside an Entries payload (best effort; logging only).
/// Payload is `[count u32]([len u32][frame bytes])*`; frame bytes
/// decode to a `LogRecord` carrying its WAL seq.
fn entries_wal_seqs(raw: &[u8], is_secure: bool) -> Vec<u64> {
    let base = if is_secure { 13 } else { 5 };
    let end = if is_secure {
        raw.len().saturating_sub(32)
    } else {
        raw.len()
    };
    let mut seqs = Vec::new();
    let Some(count_bytes) = raw.get(base..base + 4) else {
        return seqs;
    };
    let count = u32::from_le_bytes(count_bytes.try_into().unwrap_or([0u8; 4])) as usize;
    let mut off = base + 4;
    for _ in 0..count {
        let Some(len_bytes) = raw.get(off..off + 4) else {
            break;
        };
        let len = u32::from_le_bytes(len_bytes.try_into().unwrap_or([0u8; 4])) as usize;
        off += 4;
        if len == 0 || off + len > end {
            break;
        }
        match decode_frame_bytes(&raw[off..off + len]) {
            Ok(Some(rec)) => seqs.push(rec.seq),
            _ => seqs.push(u64::MAX),
        }
        off += len;
    }
    seqs
}

fn frame_desc(raw: &[u8], is_secure: bool, ty: u8) -> String {
    let seq = if is_secure {
        secure_seq_of(raw)
            .map(|s| s.to_string())
            .unwrap_or_else(|| "?".into())
    } else {
        "-".into()
    };
    let wal = if ty == 5 {
        format!(" wal={:?}", entries_wal_seqs(raw, is_secure))
    } else {
        String::new()
    };
    format!(
        "seq={seq} ty={ty} secure={is_secure} len={}{wal}",
        raw.len()
    )
}

struct Mitm {
    addr: String,
    conns: Arc<AtomicUsize>,
    state: SharedMitmState,
    _task: tokio::task::JoinHandle<()>,
}

impl Mitm {
    async fn start(target: String, attack: Attack) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("mitm listen");
        let addr = listener.local_addr().expect("mitm addr").to_string();
        let conns = Arc::new(AtomicUsize::new(0));
        let attacked = Arc::new(AtomicBool::new(false));
        let state: SharedMitmState = Arc::new(std::sync::Mutex::new(MitmState::default()));
        let state_c = Arc::clone(&state);
        let conns_c = Arc::clone(&conns);
        let task = tokio::spawn(async move {
            loop {
                let Ok((client, _)) = listener.accept().await else {
                    break;
                };
                let _ = client.set_nodelay(true);
                let cid = conns_c.fetch_add(1, Ordering::SeqCst) + 1;
                let target = target.clone();
                let attacked = Arc::clone(&attacked);
                let state = Arc::clone(&state_c);
                mitm_log(&state, format!("conn={cid} accepted"));
                tokio::spawn(async move {
                    let Ok(upstream) = tokio::net::TcpStream::connect(&target).await else {
                        return;
                    };
                    let _ = upstream.set_nodelay(true);
                    let (mut c_read, mut c_write) = client.into_split();
                    let (mut u_read, mut u_write) = upstream.into_split();
                    // Set when the client's Hello advertises the current
                    // protocol version (framing carries seq+MAC).
                    let secure = Arc::new(AtomicBool::new(false));
                    {
                        let secure = Arc::clone(&secure);
                        let state_up = Arc::clone(&state);
                        tokio::spawn(async move {
                            while let Some(raw) = read_raw_frame(&mut c_read).await {
                                // Only an (as yet unsecured) Hello is a
                                // plain frame with type 2 at offset 4.
                                // Once secure framing is negotiated,
                                // offset 4 is the first byte of the
                                // secure sequence number - it equals 2
                                // for seq 2, 258, ... and must never
                                // re-trigger Hello detection (which
                                // would clear `secure` and make the
                                // leader->follower direction misparse
                                // frame types, silently disarming the
                                // attack).
                                if !secure.load(Ordering::SeqCst) && raw.len() >= 9 && raw[4] == 2 {
                                    let proto =
                                        u32::from_le_bytes(raw[5..9].try_into().unwrap_or([0; 4]));
                                    if proto == esuyo_tsdb::repl::net::PROTO_VERSION {
                                        secure.store(true, Ordering::SeqCst);
                                    }
                                    mitm_log(
                                        &state_up,
                                        format!(
                                            "conn={cid} client Hello proto={proto} len={}",
                                            raw.len()
                                        ),
                                    );
                                }
                                if secure.load(Ordering::SeqCst) && raw.get(12).copied() == Some(4)
                                {
                                    state_up.lock().expect("mitm state").subscribed = true;
                                    mitm_log(
                                        &state_up,
                                        format!(
                                            "conn={cid} client SUBSCRIBE seq={:?}",
                                            secure_seq_of(&raw)
                                        ),
                                    );
                                }
                                if u_write.write_all(&raw).await.is_err() {
                                    break;
                                }
                            }
                        });
                    }
                    let mut held: Option<Vec<u8>> = None;
                    let mut buffered: Vec<Vec<u8>> = Vec::new();
                    let mut released = false;
                    let mut up_idx = 0usize;
                    while let Some(mut raw) = read_raw_frame(&mut u_read).await {
                        let is_secure = secure.load(Ordering::SeqCst);
                        // Frame type offset: plain [len][ty].. vs
                        // secure [len][seq u64][ty]...
                        let ty_off = if is_secure { 12 } else { 4 };
                        let ty = raw.get(ty_off).copied().unwrap_or(0);
                        up_idx += 1;
                        let desc = frame_desc(&raw, is_secure, ty);
                        mitm_log(&state, format!("conn={cid} up#{up_idx} {desc}"));
                        match attack {
                            Attack::BitFlipEntries
                                if ty == 5 && !attacked.swap(true, Ordering::SeqCst) =>
                            {
                                // Flip the px value itself in the LAST
                                // record of the Entries payload, then
                                // recompute that record's WAL CRC over
                                // the WAL body only - exactly what
                                // `decode_frame` verifies - so a
                                // CRC-only receiver applies the forged
                                // value. The secure-frame MAC trailer
                                // (final 32 bytes) is left untouched:
                                // only the MAC check can reject this
                                // frame (round-2 finding F2: the old
                                // code flipped `raw[raw.len() - 2]`,
                                // a MAC byte, and CRC'd into the MAC).
                                let base = if is_secure { 13 } else { 5 };
                                let trailer = if is_secure { 32 } else { 0 };
                                let payload_end = raw.len().saturating_sub(trailer);
                                // Entries payload: [count u32]([reclen
                                // u32][wal len u32][crc u32][body..])*
                                // Locate the last record's CRC field
                                // and body range.
                                let mut last: Option<(usize, usize, usize)> = None;
                                if let Some(cb) = raw.get(base..base + 4) {
                                    let count =
                                        u32::from_le_bytes(cb.try_into().unwrap_or([0u8; 4]))
                                            as usize;
                                    let mut off = base + 4;
                                    for _ in 0..count {
                                        let Some(rb) = raw.get(off..off + 4) else {
                                            break;
                                        };
                                        let reclen =
                                            u32::from_le_bytes(rb.try_into().unwrap_or([0u8; 4]))
                                                as usize;
                                        let frame_start = off + 4;
                                        let frame_end = frame_start + reclen;
                                        if frame_end > payload_end {
                                            break;
                                        }
                                        last = Some((frame_start + 4, frame_start + 8, frame_end));
                                        off = frame_end;
                                    }
                                }
                                if let Some((crc_off, body_off, frame_end)) = last {
                                    // Last record's final column is
                                    // the px f64; flip a mantissa bit
                                    // in its second-to-last byte. The
                                    // value changes but stays finite.
                                    let idx = frame_end - 2;
                                    raw[idx] ^= 1;
                                    let crc = crc32c(&raw[body_off..frame_end]);
                                    raw[crc_off..crc_off + 4].copy_from_slice(&crc.to_le_bytes());
                                    state.lock().expect("mitm state").tampered_entries = true;
                                    mitm_log(
                                        &state,
                                        format!(
                                            "conn={cid} BITFLIP-ENTRIES {desc} flipped_idx={idx} wal_crc_recomputed=true mac_untouched=true"
                                        ),
                                    );
                                } else {
                                    mitm_log(
                                        &state,
                                        format!(
                                            "conn={cid} BITFLIP-ENTRIES no-record-parsed {desc}"
                                        ),
                                    );
                                }
                            }
                            Attack::ReplayEntries
                                if ty == 5 && !attacked.swap(true, Ordering::SeqCst) =>
                            {
                                state.lock().expect("mitm state").replayed_entries = true;
                                mitm_log(&state, format!("conn={cid} REPLAY-ENTRIES {desc}"));
                                if c_write.write_all(&raw).await.is_err() {
                                    break;
                                }
                                // Fall through: the same frame is
                                // written again below (the replay).
                            }
                            Attack::ReorderEntries
                                if !released
                                    && ty == 5
                                    && held.is_none()
                                    && !attacked.load(Ordering::SeqCst) =>
                            {
                                state.lock().expect("mitm state").held_first = true;
                                mitm_log(&state, format!("conn={cid} HELD {desc}"));
                                held = Some(raw);
                                continue;
                            }
                            Attack::ReorderEntries if !released && ty == 5 && held.is_some() => {
                                attacked.store(true, Ordering::SeqCst);
                                {
                                    let mut g = state.lock().expect("mitm state");
                                    g.held_first = false;
                                    g.reordered = true;
                                }
                                mitm_log(
                                    &state,
                                    format!(
                                        "conn={cid} RELEASE second-before-first {desc} buffered={}",
                                        buffered.len()
                                    ),
                                );
                                if c_write.write_all(&raw).await.is_err() {
                                    break;
                                }
                                let first = held.take().expect("held frame");
                                if c_write.write_all(&first).await.is_err() {
                                    break;
                                }
                                let mut failed = false;
                                for f in buffered.drain(..) {
                                    if c_write.write_all(&f).await.is_err() {
                                        failed = true;
                                        break;
                                    }
                                }
                                released = true;
                                if failed {
                                    break;
                                }
                                continue;
                            }
                            Attack::ReorderEntries if held.is_some() => {
                                mitm_log(&state, format!("conn={cid} BUFFERED {desc}"));
                                buffered.push(raw);
                                continue;
                            }
                            Attack::BitFlipAdminResponse
                                if ty == 13 && !attacked.swap(true, Ordering::SeqCst) =>
                            {
                                let base = if is_secure { 13 } else { 5 };
                                // Payload: [len u32][text..]; flip the
                                // third text byte ("role" -> "rom...").
                                let idx = base + 4 + 2;
                                if idx < raw.len() {
                                    raw[idx] ^= 1;
                                }
                                state.lock().expect("mitm state").tampered_admin = true;
                                mitm_log(&state, format!("conn={cid} BITFLIP-ADMIN {desc}"));
                            }
                            _ => {}
                        }
                        mitm_log(&state, format!("conn={cid} down {desc}"));
                        if c_write.write_all(&raw).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        Mitm {
            addr,
            conns,
            state,
            _task: task,
        }
    }

    fn conn_count(&self) -> usize {
        self.conns.load(Ordering::SeqCst)
    }

    fn subscribed(&self) -> bool {
        self.state.lock().expect("mitm state").subscribed
    }

    fn first_entries_held(&self) -> bool {
        self.state.lock().expect("mitm state").held_first
    }

    fn reordered(&self) -> bool {
        self.state.lock().expect("mitm state").reordered
    }

    fn tampered_entries(&self) -> bool {
        self.state.lock().expect("mitm state").tampered_entries
    }

    fn replayed_entries(&self) -> bool {
        self.state.lock().expect("mitm state").replayed_entries
    }

    fn tampered_admin(&self) -> bool {
        self.state.lock().expect("mitm state").tampered_admin
    }

    fn log_text(&self) -> String {
        let g = self.state.lock().expect("mitm state");
        if g.lines.is_empty() {
            "(proxy saw no frames)".to_string()
        } else {
            g.lines.join("\n")
        }
    }
}

// ---------------------------------------------------------------------
// Leader/follower pair through the MITM proxy
// ---------------------------------------------------------------------

struct Pair {
    _ldir: tempfile::TempDir,
    _rdir: tempfile::TempDir,
    leader: Arc<Engine>,
    leader_state: Arc<ReplState>,
    replica: Arc<Engine>,
    replica_state: Arc<ReplState>,
    _leader_node: NodeHandle,
    _replica_node: Option<NodeHandle>,
    _mitm: Option<Mitm>,
}

async fn start_leader_only(
    secret: Option<Vec<u8>>,
) -> (tempfile::TempDir, Arc<Engine>, Arc<ReplState>, NodeHandle) {
    let ldir = tempfile::tempdir().expect("ldir");
    let (leader, leader_state) = repl_engine(ldir.path(), Role::Leader, "leader");
    let node = start_node(
        Arc::clone(&leader),
        Arc::clone(&leader_state),
        NodeConfig {
            allow_insecure_loopback: secret.is_none(),
            secret,
            listen_addr: Some("127.0.0.1:0".to_string()),
            follow_addr: None,
        },
    )
    .await
    .expect("leader node");
    (ldir, leader, leader_state, node)
}

async fn start_replica_following(
    rdir: &std::path::Path,
    secret: Option<Vec<u8>>,
    follow: String,
) -> (Arc<Engine>, Arc<ReplState>, NodeHandle) {
    let (replica, replica_state) = repl_engine(rdir, Role::Replica, "replica");
    replica_state
        .set_leader_addr(Some(follow.clone()))
        .expect("leader addr");
    let node = start_node(
        Arc::clone(&replica),
        Arc::clone(&replica_state),
        NodeConfig {
            allow_insecure_loopback: secret.is_none(),
            secret,
            listen_addr: Some("127.0.0.1:0".to_string()),
            follow_addr: Some(follow),
        },
    )
    .await
    .expect("replica node");
    (replica, replica_state, node)
}

fn seed_one_row(leader: &Engine) {
    leader
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    leader
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 100.0)")
        .expect("insert px=100");
}

async fn pair_via_mitm(attack: Attack, seed_before_subscribe: bool) -> Pair {
    let (ldir, leader, leader_state, leader_node) = start_leader_only(Some(SECRET.to_vec())).await;
    let laddr = leader_node.repl_addr().expect("leader addr").to_string();
    if seed_before_subscribe {
        seed_one_row(&leader);
    }
    let mitm = Mitm::start(laddr, attack).await;
    let rdir = tempfile::tempdir().expect("rdir");
    let (replica, replica_state, replica_node) =
        start_replica_following(rdir.path(), Some(SECRET.to_vec()), mitm.addr.clone()).await;
    Pair {
        _ldir: ldir,
        _rdir: rdir,
        leader,
        leader_state,
        replica,
        replica_state,
        _leader_node: leader_node,
        _replica_node: Some(replica_node),
        _mitm: Some(mitm),
    }
}

async fn wait_reconnected(pair: &Pair) {
    let mitm = pair._mitm.as_ref().expect("mitm");
    let ok = wait_until(|| mitm.conn_count() >= 2, Duration::from_secs(15)).await;
    assert!(
        ok,
        "tampered/replayed/reordered frame did not close the connection \
         within 15s (proxy connections={}, leader applied={}, replica applied={}, \
         attacked-and-reordered={}); the forged stream was accepted OR the \
         attack was never actually delivered - see the proxy frame log:\n{}",
        mitm.conn_count(),
        pair.leader_state.applied_seq(),
        pair.replica_state.applied_seq(),
        mitm.reordered(),
        mitm.log_text()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn mitm_bitflip_entries_rejected_and_recovers() {
    let pair = pair_via_mitm(Attack::BitFlipEntries, true).await;
    let mitm = pair._mitm.as_ref().expect("mitm");
    let seq = pair.leader_state.applied_seq();
    wait_reconnected(&pair).await;
    // Injection proof (round 2, F2): the proxy really flipped the px
    // payload byte (WAL CRC recomputed, MAC left stale on purpose).
    assert!(
        mitm.tampered_entries(),
        "proxy never tampered an Entries payload; proxy frame log:\n{}",
        mitm.log_text()
    );
    assert!(
        pair.replica_state
            .wait_for_seq(seq, Duration::from_secs(20)),
        "replica did not catch up after rejecting the tampered frame: {:?}",
        pair.replica_state.status_rows()
    );
    assert_eq!(
        first_px(&pair.replica),
        100.0,
        "replica applied the MITM-tampered px value"
    );
    assert_eq!(count(&pair.replica, "trades"), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn mitm_replayed_entries_rejected_and_recovers() {
    let pair = pair_via_mitm(Attack::ReplayEntries, true).await;
    let seq = pair.leader_state.applied_seq();
    assert!(
        pair.replica_state
            .wait_for_seq(seq, Duration::from_secs(20)),
        "replica did not catch up after rejecting the replayed frame"
    );
    wait_reconnected(&pair).await;
    assert!(
        pair._mitm.as_ref().expect("mitm").replayed_entries(),
        "proxy never replayed an Entries frame; proxy frame log:\n{}",
        pair._mitm.as_ref().expect("mitm").log_text()
    );
    assert_eq!(count(&pair.replica, "trades"), 1);
    assert_eq!(first_px(&pair.replica), 100.0);
}

#[tokio::test(flavor = "multi_thread")]
async fn mitm_reordered_entries_rejected_and_recovers() {
    let pair = pair_via_mitm(Attack::ReorderEntries, false).await;
    let mitm = pair._mitm.as_ref().expect("mitm");
    // Deterministic synchronisation (#486): the leader batches every
    // already-applied record into ONE Entries frame, so the CREATE
    // and the INSERT must be in *different* frames for a reorder to
    // exist at all. A fixed sleep between them does not guarantee
    // that: if the leader's streaming task is scheduled late (loaded
    // host, FULL-suite contention), both records are applied before
    // it reads the WAL and it sends a single coalesced frame, which
    // the proxy then holds forever - no reorder is ever injected,
    // the follower receives nothing, and the old failure message
    // ("the forged stream was accepted") misdescribes a stream that
    // was never delivered. So: wait until the follower has actually
    // subscribed, write the CREATE, and wait until the proxy has
    // actually *held* the first Entries frame. Only then is the
    // INSERT guaranteed to be streamed as a second, later frame.
    assert!(
        wait_until(|| mitm.subscribed(), Duration::from_secs(15)).await,
        "follower never subscribed through the proxy within 15s; \
         proxy frame log:\n{}",
        mitm.log_text()
    );
    pair.leader
        .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, px DOUBLE)")
        .expect("create");
    assert!(
        wait_until(|| mitm.first_entries_held(), Duration::from_secs(15)).await,
        "proxy never held the first Entries frame within 15s \
         (leader applied={}); the reorder was never injected - \
         proxy frame log:\n{}",
        pair.leader_state.applied_seq(),
        mitm.log_text()
    );
    pair.leader
        .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAA', 100.0)")
        .expect("insert");
    let seq = pair.leader_state.applied_seq();
    wait_reconnected(&pair).await;
    assert!(
        mitm.reordered(),
        "connection restarted without the proxy delivering a second \
         Entries frame before the first; proxy frame log:\n{}",
        mitm.log_text()
    );
    assert!(
        pair.replica_state
            .wait_for_seq(seq, Duration::from_secs(20)),
        "replica did not catch up after rejecting the reordered frames"
    );
    assert_eq!(count(&pair.replica, "trades"), 1);
    assert_eq!(first_px(&pair.replica), 100.0);
}

#[tokio::test(flavor = "multi_thread")]
async fn mitm_bitflip_admin_response_rejected() {
    // Covers the admin path (and therefore gateway status polls,
    // which are `admin_command` calls): a tampered AdminResponse
    // must fail MAC verification instead of being returned as text.
    let (_ldir, _leader, _state, leader_node) = start_leader_only(Some(SECRET.to_vec())).await;
    let laddr = leader_node.repl_addr().expect("leader addr").to_string();
    let mitm = Mitm::start(laddr, Attack::BitFlipAdminResponse).await;
    let err = admin_command(
        &mitm.addr,
        &Some(SECRET.to_vec()),
        "mitm-admin",
        "status",
        "",
    )
    .await
    .expect_err("tampered admin response must be rejected");
    let msg = err.to_string();
    assert!(
        msg.contains("auth") || msg.contains("MAC") || msg.contains("authentication"),
        "expected an authentication failure, got: {msg}"
    );
    assert!(
        mitm.tampered_admin(),
        "proxy never tampered an AdminResponse; proxy frame log:\n{}",
        mitm.log_text()
    );
    // The one-shot attack is spent: a clean call succeeds.
    let ok = admin_command(
        &mitm.addr,
        &Some(SECRET.to_vec()),
        "mitm-admin",
        "status",
        "",
    )
    .await
    .expect("clean admin status after attack");
    assert!(ok.contains("role=leader"), "status={ok}");
}

// ---------------------------------------------------------------------
// Rogue leader impersonation (no knowledge of the cluster secret)
// ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn rogue_leader_without_secret_is_refused() {
    // Rogue server: speaks the CURRENT handshake (valid
    // PROTO_VERSION Challenge, so the follower reaches Hello) but
    // cannot produce a valid server proof (zero proof). The
    // follower must refuse at the mutual server-proof check -
    // round-2 finding F1: the old version advertised proto=3, so
    // the follower refused the Challenge itself and the server
    // proof was never exercised. Injection proof is asserted
    // below: the follower really sent Hello to the rogue and
    // really received the zero-proof Welcome.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("rogue listen");
    let rogue_addr = listener.local_addr().expect("rogue addr").to_string();
    let subscribed = Arc::new(AtomicBool::new(false));
    let hello_seen = Arc::new(AtomicBool::new(false));
    let welcome_sent = Arc::new(AtomicBool::new(false));
    let (sub_c, hello_c, welcome_c) = (
        Arc::clone(&subscribed),
        Arc::clone(&hello_seen),
        Arc::clone(&welcome_sent),
    );
    let rogue_task = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let (sub_c, hello_c, welcome_c) = (
                Arc::clone(&sub_c),
                Arc::clone(&hello_c),
                Arc::clone(&welcome_c),
            );
            tokio::spawn(async move {
                let mut chal = Vec::new();
                w_u32(&mut chal, esuyo_tsdb::repl::net::PROTO_VERSION);
                chal.extend_from_slice(&[7u8; 32]);
                w_u64(&mut chal, 7);
                w_str(&mut chal, "rogue-leader");
                if sock.write_all(&plain_frame(1, &chal)).await.is_err() {
                    return;
                }
                let Some(hello) = read_raw_frame(&mut sock).await else {
                    return;
                };
                hello_c.store(true, Ordering::SeqCst);
                if hello.len() < 9 {
                    return;
                }
                // Welcome: genuine fields, but a zero proof the
                // follower cannot accept without the secret.
                let mut welcome = Vec::new();
                w_u64(&mut welcome, 7);
                w_u64(&mut welcome, 0);
                w_u64(&mut welcome, 0);
                w_u64(&mut welcome, 0);
                w_str(&mut welcome, "rogue-leader");
                w_bytes(&mut welcome, &[0u8; 32]);
                if sock.write_all(&plain_frame(3, &welcome)).await.is_err() {
                    return;
                }
                welcome_c.store(true, Ordering::SeqCst);
                // Anything further is the follower acting on the
                // rogue's word (Subscribe) - only possible if it
                // accepted the zero server proof.
                if read_raw_frame(&mut sock).await.is_some() {
                    sub_c.store(true, Ordering::SeqCst);
                }
            });
        }
    });

    let rdir = tempfile::tempdir().expect("rdir");
    let (replica, replica_state, _node) =
        start_replica_following(rdir.path(), Some(SECRET.to_vec()), rogue_addr).await;
    // Injection proof: the follower must have reached the rogue
    // handshake far enough to send Hello and receive the
    // zero-proof Welcome. Without this, a pass could mean the
    // follower refused something earlier (e.g. the Challenge
    // protocol version) and never tested the server proof.
    let injected = wait_until(
        || hello_seen.load(Ordering::SeqCst) && welcome_sent.load(Ordering::SeqCst),
        Duration::from_secs(10),
    )
    .await;
    assert!(
        injected,
        "rogue attack never injected: hello_seen={} welcome_sent={} \
         (follower refused before the server-proof check)",
        hello_seen.load(Ordering::SeqCst),
        welcome_sent.load(Ordering::SeqCst)
    );
    // Give a (possibly fooled) follower ample time to subscribe.
    tokio::time::sleep(Duration::from_millis(500)).await;
    rogue_task.abort();
    assert!(
        !subscribed.load(Ordering::SeqCst),
        "follower sent Subscribe to a rogue leader that never proved \
         knowledge of the cluster secret"
    );
    assert_eq!(
        replica_state.applied_seq(),
        0,
        "follower applied records from an unauthenticated rogue leader"
    );
    assert!(
        replica.execute("SELECT COUNT(*) FROM trades").is_err(),
        "rogue leader's forged table must not exist on the follower"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn client_refuses_wrong_protocol_challenge() {
    // Round-2 finding F3: the client's Challenge protocol-version
    // guard (`connect_client_on_stream`: `proto != PROTO_VERSION`
    // refused before Hello) had no test that fails without it. A
    // fake leader advertising a wrong protocol version must be
    // refused *without* the follower sending Hello; removing the
    // guard makes the follower send Hello here and this test fail.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("rogue listen");
    let rogue_addr = listener.local_addr().expect("rogue addr").to_string();
    let hellos = Arc::new(AtomicUsize::new(0));
    let conns = Arc::new(AtomicUsize::new(0));
    let (hellos_c, conns_c) = (Arc::clone(&hellos), Arc::clone(&conns));
    let rogue_task = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            conns_c.fetch_add(1, Ordering::SeqCst);
            let hellos_c = Arc::clone(&hellos_c);
            tokio::spawn(async move {
                let mut chal = Vec::new();
                w_u32(&mut chal, esuyo_tsdb::repl::net::PROTO_VERSION + 999);
                chal.extend_from_slice(&[9u8; 32]);
                w_u64(&mut chal, 7);
                w_str(&mut chal, "rogue-leader");
                if sock.write_all(&plain_frame(1, &chal)).await.is_err() {
                    return;
                }
                if let Ok(Some(_)) =
                    tokio::time::timeout(Duration::from_secs(3), read_raw_frame(&mut sock)).await
                {
                    hellos_c.fetch_add(1, Ordering::SeqCst);
                }
            });
        }
    });

    let rdir = tempfile::tempdir().expect("rdir");
    let (_replica, replica_state, _node) =
        start_replica_following(rdir.path(), Some(SECRET.to_vec()), rogue_addr).await;
    // The follower retries refused handshakes (200 ms loop), so
    // several connections prove the refusal path was exercised
    // repeatedly, with time for any Hello to be recorded.
    let reached = wait_until(
        || conns.load(Ordering::SeqCst) >= 3,
        Duration::from_secs(10),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    rogue_task.abort();
    assert!(
        reached,
        "follower never retried the wrong-protocol leader (conns={})",
        conns.load(Ordering::SeqCst)
    );
    assert_eq!(
        hellos.load(Ordering::SeqCst),
        0,
        "follower sent Hello in reply to a wrong-protocol Challenge \
         (protocol-version guard missing?)"
    );
    assert_eq!(replica_state.applied_seq(), 0);
}

// ---------------------------------------------------------------------
// Downgrade / no-secret behaviour guards
// ---------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn secret_client_refuses_no_secret_server_and_vice_versa() {
    // Server without a secret (loopback), client WITH a secret: the
    // client must reject the (absent) server proof rather than
    // downgrade to an unauthenticated session.
    let (_ldir, _leader, _state, leader_node) = start_leader_only(None).await;
    let laddr = leader_node.repl_addr().expect("addr").to_string();
    let err = admin_command(&laddr, &Some(SECRET.to_vec()), "admin", "status", "")
        .await
        .expect_err("secret client must refuse no-secret server");
    let msg = err.to_string();
    assert!(
        msg.contains("server authentication") || msg.contains("authentication"),
        "expected server-authentication failure, got: {msg}"
    );

    // Server WITH a secret, client without: rejected by the server
    // (existing behaviour, kept as a guard).
    let (_ldir2, _l2, _s2, leader2) = start_leader_only(Some(SECRET.to_vec())).await;
    let laddr2 = leader2.repl_addr().expect("addr").to_string();
    let err2 = admin_command(&laddr2, &None, "admin", "status", "")
        .await
        .expect_err("no-secret client must be refused by a secret server");
    assert!(err2.to_string().contains("auth"), "got: {err2}");
}

#[tokio::test(flavor = "multi_thread")]
async fn old_format_hello_is_refused_without_downgrade() {
    // A raw protocol-v1 Hello (proto=1, empty proof) against a
    // secret-configured server must be refused with a clear
    // protocol/upgrade error — never silently negotiated down.
    let (_ldir, _leader, _state, leader_node) = start_leader_only(Some(SECRET.to_vec())).await;
    let laddr = leader_node.repl_addr().expect("addr");
    let mut s = tokio::net::TcpStream::connect(laddr)
        .await
        .expect("connect");
    let _chal = read_raw_frame(&mut s).await.expect("challenge frame");
    let mut hello = Vec::new();
    w_u32(&mut hello, 1);
    w_u64(&mut hello, 0);
    w_u32(&mut hello, 0); // empty proof
    w_str(&mut hello, "old-client");
    s.write_all(&plain_frame(2, &hello))
        .await
        .expect("send v1 hello");
    let reply = tokio::time::timeout(Duration::from_secs(3), read_raw_frame(&mut s)).await;
    let (ty, text) = match reply {
        Ok(Some(raw)) if raw.len() >= 9 => {
            let body = &raw[9.min(raw.len())..];
            let msg = if body.len() >= 4 {
                let n = u32::from_le_bytes(body[..4].try_into().unwrap_or([0; 4])) as usize;
                String::from_utf8_lossy(&body[4..(4 + n).min(body.len())]).into_owned()
            } else {
                String::new()
            };
            (raw[4], msg)
        }
        other => panic!("expected a refusal Error frame for v1 hello, got {other:?}"),
    };
    assert_eq!(ty, 11, "expected Error frame type 11, got {ty} ({text})");
    assert!(
        text.contains("protocol") || text.contains("unsupported version"),
        "refusal must name the protocol problem, got: {text}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn no_secret_loopback_pair_still_replicates() {
    // Preserved behaviour: with no secret configured anywhere, a
    // loopback leader/replica pair replicates as before (the
    // listener-side non-loopback refusal is unchanged).
    let (ldir, leader, leader_state, leader_node) = start_leader_only(None).await;
    seed_one_row(&leader);
    let laddr = leader_node.repl_addr().expect("addr").to_string();
    let rdir = tempfile::tempdir().expect("rdir");
    let (replica, replica_state, _replica_node) =
        start_replica_following(rdir.path(), None, laddr).await;
    let seq = leader_state.applied_seq();
    assert!(
        replica_state.wait_for_seq(seq, Duration::from_secs(15)),
        "no-secret loopback replica did not catch up"
    );
    assert_eq!(count(&replica, "trades"), 1);
    drop(ldir);
}
