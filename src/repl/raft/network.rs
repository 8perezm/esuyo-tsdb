use super::*;

/// Byte bound for one AppendEntries RPC payload (#266): Openraft
/// wraps the whole RPC in `heartbeat_interval` (150 ms default) as a
/// hard TTL, so a batch larger than the link can carry in 150 ms is
/// dropped by the caller mid-send and retried at the same size
/// forever — a slow-but-progressing link can never deliver it.
/// Payloads over this bound (with >1 entry) are refused locally with
/// `PayloadTooLarge::new_entries_hint`, and Openraft retries at once
/// with the hinted entry count. Default 128 KiB (≈64 ms at 2 MB/s,
/// leaving the rest of the 150 ms TTL for the follower's apply);
/// `ESUYO_RAFT_APPEND_PAYLOAD_BYTES`, clamped [16 KiB, 4 MiB].
fn append_entries_payload_bound() -> usize {
    let raw = std::env::var("ESUYO_RAFT_APPEND_PAYLOAD_BYTES")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(128 * 1024);
    raw.clamp(16 * 1024, 4 * 1024 * 1024)
}

/// Entry-count hint for an oversized AppendEntries payload: the
/// number of entries that fits the byte bound at this payload's
/// mean entry size, at least 1 and strictly less than `entries`
/// (a hint of `entries` would retry the same oversized payload).
/// `None` when the payload fits the bound or carries a single entry
/// (one entry cannot be split; it must be sent as-is and relies on
/// the progress-based send deadline).
pub(super) fn append_entries_too_large_hint(
    entries: usize,
    payload_len: usize,
    bound: usize,
) -> Option<u64> {
    if payload_len <= bound || entries <= 1 {
        return None;
    }
    let hint = (entries as u64).saturating_mul(bound as u64) / payload_len.max(1) as u64;
    Some(hint.clamp(1, entries as u64 - 1))
}

// ---------------------------------------------------------------------
// Network: RPCs over the Challenge/Hello(HMAC)/Welcome handshake.
// Phase 7f (Bug #21): the peer session is cached and reused across
// RPCs (the server loops for the next RPC on the connection); it is
// dropped on any transport/protocol error and redialed next call.
// ---------------------------------------------------------------------

pub struct RaftNetworkFactoryImpl {
    pub(super) secret: Option<Vec<u8>>,
    pub(super) self_id: u64,
    pub(super) dial: BTreeMap<u64, String>,
    pub(super) faults: Arc<FaultControl>,
    pub(super) meta: Arc<RaftMetaFile>,
}

impl RaftNetworkFactory<TypeConfig> for RaftNetworkFactoryImpl {
    type Network = RaftNetworkImpl;

    async fn new_client(&mut self, target: u64, node: &BasicNode) -> Self::Network {
        let addr = self
            .dial
            .get(&target)
            .cloned()
            .unwrap_or_else(|| node.addr.clone());
        RaftNetworkImpl {
            secret: self.secret.clone(),
            self_id: self.self_id,
            target,
            addr,
            faults: Arc::clone(&self.faults),
            meta: Arc::clone(&self.meta),
            session: None,
            ae_session: Arc::new(std::sync::Mutex::new(None)),
        }
    }
}

pub struct RaftNetworkImpl {
    pub(super) secret: Option<Vec<u8>>,
    pub(super) self_id: u64,
    target: u64,
    pub(super) addr: String,
    pub(super) faults: Arc<FaultControl>,
    pub(super) meta: Arc<RaftMetaFile>,
    /// Cached peer session, reused across RPCs (Phase 7f Bug #21).
    /// Returned to the cache only after a fully successful RPC
    /// round trip; dropped on any error so the next call redials.
    /// Used by the Vote and InstallSnapshot RPCs; AppendEntries uses
    /// `ae_session` below.
    session: Option<net::ClientSession>,
    /// AppendEntries session slot (#332): AppendEntries round trips
    /// run in detached tasks (see `append_entries`) so a caller
    /// timeout — Openraft wraps every AppendEntries RPC in
    /// `heartbeat_interval` — cannot destroy the session mid-flight.
    /// The detached task owns the session until it has read exactly
    /// one response, then returns it here for the next retry. A
    /// retry after a lost/delayed ack therefore reuses a live,
    /// in-sync connection instead of paying a fresh
    /// connect+handshake inside the same heartbeat budget — the
    /// retry livelock behind the #332 stall, where every attempt
    /// timed out at the leader although the follower already held
    /// the entry. The lock is never held across an await.
    ae_session: Arc<std::sync::Mutex<Option<net::ClientSession>>>,
}

pub(super) type RpcErr = RPCError<u64, BasicNode, RaftError<u64>>;

/// Owns the background heartbeat task keeping a follower's election
/// timer reset while a snapshot streams to it (#266). Dropped (all
/// stream exit paths) -> task stopped and aborted.
pub(super) struct SnapshotHeartbeatGuard {
    stop: Arc<AtomicBool>,
    pub(super) handle: tokio::task::JoinHandle<()>,
}

impl Drop for SnapshotHeartbeatGuard {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        self.handle.abort();
    }
}

impl RaftNetworkImpl {
    fn unreachable(&self, msg: String) -> RpcErr {
        RPCError::Unreachable(Unreachable::new(&Error::Repl(msg)))
    }

    /// Dial + handshake a fresh peer session (#332 detached
    /// AppendEntries tasks own this; see `append_entries`). The
    /// connect/handshake budget is the caller's TTL widened
    /// (connect bound below), not the bare heartbeat TTL: a retry
    /// that must redial under load used to have to fit
    /// connect+handshake+send+append+reply inside one heartbeat
    /// interval, so it timed out forever although the follower was
    /// healthy and already held the entry.
    async fn dial_peer_session(
        secret: &Option<Vec<u8>>,
        self_id: u64,
        target: u64,
        addr: &str,
        ttl: Duration,
    ) -> std::result::Result<net::ClientSession, RpcErr> {
        let stream = match tokio::time::timeout(ttl, tokio::net::TcpStream::connect(addr)).await {
            Ok(Ok(s)) => s,
            Ok(Err(e)) => {
                return Err(RPCError::Unreachable(Unreachable::new(&e)));
            }
            Err(_) => {
                return Err(RPCError::Timeout(RaftTimeout {
                    action: RPCTypes::AppendEntries,
                    id: self_id,
                    target,
                    timeout: ttl,
                }));
            }
        };
        let session = tokio::time::timeout(
            ttl,
            net::connect_client_on_stream(secret, &self_id.to_string(), 0, stream),
        )
        .await;
        match session {
            Ok(Ok(s)) => {
                if s.welcome_node_id != target.to_string() {
                    return Err(RPCError::Unreachable(Unreachable::new(&Error::Repl(
                        format!(
                            "raft peer {target} answered as node {:?} (wrong node)",
                            s.welcome_node_id
                        ),
                    ))));
                }
                Ok(s)
            }
            Ok(Err(e)) => Err(RPCError::Unreachable(Unreachable::new(&e))),
            Err(_) => Err(RPCError::Timeout(RaftTimeout {
                action: RPCTypes::AppendEntries,
                id: self_id,
                target,
                timeout: ttl,
            })),
        }
    }

    /// Spawn empty-AppendEntries heartbeats to the snapshot target
    /// on their OWN connection (separate session from the bulk
    /// snapshot stream) for the duration of one stream attempt
    /// (#266). Openraft's replication core sends no heartbeats
    /// while its snapshot task runs, so on a slow link the
    /// follower's election timer expires mid-transfer, it
    /// campaigns past the leader's term, and chunks are refused by
    /// vote forever. A valid leader AE touches the follower's vote
    /// timer even when prev-log conflicts, so these reset it. The
    /// response is ignored (conflict is expected until install);
    /// a paused link fails each heartbeat at its 150 ms TTL and
    /// the loop simply redials on the next tick, exactly like
    /// ordinary control traffic. Dropping the guard stops the task.
    fn spawn_snapshot_heartbeat(
        &self,
        vote: Vote<u64>,
        meta: SnapshotMeta<u64, BasicNode>,
    ) -> SnapshotHeartbeatGuard {
        let stop = Arc::new(AtomicBool::new(false));
        let stop_task = Arc::clone(&stop);
        let mut net = RaftNetworkImpl {
            secret: self.secret.clone(),
            self_id: self.self_id,
            target: self.target,
            addr: self.addr.clone(),
            faults: Arc::clone(&self.faults),
            meta: Arc::clone(&self.meta),
            session: None,
            ae_session: Arc::new(std::sync::Mutex::new(None)),
        };
        let handle = tokio::spawn(async move {
            while !stop_task.load(Ordering::Relaxed) {
                let rpc = openraft::raft::AppendEntriesRequest {
                    vote,
                    prev_log_id: meta.last_log_id,
                    leader_commit: meta.last_log_id,
                    entries: Vec::new(),
                };
                let _ = net
                    .append_entries(rpc, RPCOption::new(Duration::from_millis(150)))
                    .await;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        });
        SnapshotHeartbeatGuard { stop, handle }
    }

    async fn connect(&self, ttl: Duration) -> std::result::Result<net::ClientSession, RpcErr> {
        let stream = match tokio::time::timeout(ttl, tokio::net::TcpStream::connect(&self.addr))
            .await
        {
            Ok(Ok(s)) => s,
            Ok(Err(e)) => {
                return Err(RPCError::Unreachable(Unreachable::new(&e)));
            }
            Err(_) => {
                return Err(RPCError::Unreachable(Unreachable::new(
                    &std::io::Error::new(std::io::ErrorKind::TimedOut, "raft rpc connect timeout"),
                )));
            }
        };
        let session = tokio::time::timeout(
            ttl,
            net::connect_client_on_stream(&self.secret, &self.self_id.to_string(), 0, stream),
        )
        .await;
        match session {
            Ok(Ok(s)) => {
                if s.welcome_node_id != self.target.to_string() {
                    return Err(self.unreachable(format!(
                        "raft peer {} answered as node {:?} (wrong node)",
                        self.target, s.welcome_node_id
                    )));
                }
                Ok(s)
            }
            Ok(Err(e)) => Err(RPCError::Unreachable(Unreachable::new(&e))),
            Err(_) => Err(RPCError::Unreachable(Unreachable::new(
                &std::io::Error::new(std::io::ErrorKind::TimedOut, "raft rpc handshake timeout"),
            ))),
        }
    }

    async fn roundtrip<T>(
        &mut self,
        req_ty: u8,
        resp_ty: u8,
        payload: &[u8],
        ttl: Duration,
        action: RPCTypes,
    ) -> std::result::Result<T, RpcErr>
    where
        T: serde::de::DeserializeOwned,
    {
        let fault = self.faults.edge(self.self_id, self.target);
        if fault.drop {
            return Err(self.unreachable(format!(
                "injected fault: edge {}->{} dropped",
                self.self_id, self.target
            )));
        }
        if fault.delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(fault.delay_ms)).await;
        }
        // Reuse the cached peer session when present (Phase 7f);
        // redial only when absent (first call, or a previous call
        // failed and dropped it). The session is mutually
        // authenticated at connect time and every frame is
        // MAC/sequence-verified by `send_frame`/`recv_frame`, so a
        // tampered, replayed or reflected RPC fails here and the
        // session is dropped (never re-cached on an error path).
        let mut session = match self.session.take() {
            Some(s) => s,
            None => self.connect(ttl).await?,
        };
        // Bound the send by the same TTL as the receive (#101): an
        // unbounded send to a peer that accepted the TCP connection
        // but stopped reading pinned this replication task forever —
        // the session was never dropped and never redialed. On
        // expiry the session local drops with the error, so the
        // next call redials.
        //
        // The TTL is a per-chunk *idle* deadline (#101 round 2), not
        // a whole-frame deadline: a large AppendEntries batch (or a
        // 4 MiB snapshot chunk) on a throttled-but-progressing link
        // legitimately takes longer than `ttl` end to end and must
        // not be killed mid-frame; a peer that stops reading stalls
        // a chunk past `ttl` and times out exactly as before.
        match session
            .send_frame_with_idle_timeout(req_ty, payload, ttl)
            .await
        {
            Ok(()) => {}
            Err(crate::Error::Io(io)) if io.kind() == std::io::ErrorKind::TimedOut => {
                return Err(RPCError::Timeout(RaftTimeout {
                    action,
                    id: self.self_id,
                    target: self.target,
                    timeout: ttl,
                }));
            }
            Err(e) => return Err(self.unreachable(e.to_string())),
        }
        let frame = tokio::time::timeout(ttl, session.recv_frame()).await;
        match frame {
            Err(_) => Err(RPCError::Timeout(RaftTimeout {
                action,
                id: self.self_id,
                target: self.target,
                timeout: ttl,
            })),
            Ok(Err(e)) => Err(self.unreachable(e.to_string())),
            Ok(Ok(None)) => Err(self.unreachable("raft peer closed connection".to_string())),
            Ok(Ok(Some((ty, body)))) => {
                if ty == net::MSG_ERROR {
                    let mut r = net::Reader::new(&body);
                    let msg = r.string().unwrap_or_else(|_| "raft rpc error".to_string());
                    return Err(self.unreachable(msg));
                }
                if ty != resp_ty {
                    return Err(self.unreachable(format!(
                        "raft peer replied with unexpected frame type {ty}"
                    )));
                }
                match serde_json::from_slice::<T>(&body) {
                    Ok(v) => {
                        // Fully successful round trip: the stream is
                        // in sync — cache it for the next RPC.
                        self.session = Some(session);
                        Ok(v)
                    }
                    Err(e) => Err(self.unreachable(format!("bad raft rpc response: {e}"))),
                }
            }
        }
    }

    /// One full chunked snapshot transfer attempt (snap1): stream
    /// the package file chunk by chunk over the cached session.
    /// Binary chunk payload (see `handle_snapshot_chunk`):
    /// `[ver u8][flags u8][vote][meta][tl (first only)][offset u64]
    /// [total u64][data_len u32][chunk_crc u32][data]`, lengths u32 LE.
    // The StreamingError return type is dictated by openraft's
    // RaftNetwork::full_snapshot signature.
    async fn send_snapshot_stream(
        &mut self,
        vote: Vote<u64>,
        meta: &SnapshotMeta<u64, BasicNode>,
        data: &FileSnapshotData,
        tl_json: &[u8],
        chunk_size: usize,
        ttl: Duration,
        cancel: &mut std::pin::Pin<
            Box<dyn std::future::Future<Output = openraft::error::ReplicationClosed> + Send>,
        >,
    ) -> std::result::Result<
        openraft::raft::SnapshotResponse<u64>,
        StreamingError<TypeConfig, Fatal<u64>>,
    > {
        type SnapRes = std::result::Result<openraft::raft::SnapshotResponse<u64>, Fatal<u64>>;
        // #266: keep the follower's election timer reset from a
        // separate control connection for the whole stream (also
        // across this method's internal retries — the guard drops
        // only when the stream attempt returns).
        let _heartbeat = self.spawn_snapshot_heartbeat(vote, meta.clone());
        let vote_json = serde_json::to_vec(&vote).unwrap_or_default();
        let meta_json = serde_json::to_vec(meta).unwrap_or_default();
        let total = data.len();
        let mut file = std::fs::File::open(data.path())
            .map_err(|e| StreamingError::Unreachable(Unreachable::new(&e)))?;
        let mut offset: u64 = 0;
        let mut buf: Vec<u8> = vec![0u8; chunk_size];
        let mut buf_len;
        loop {
            if let Some(err) = cancel.as_mut().now_or_never() {
                return Err(err.into());
            }
            // Read one chunk (bounded by chunk_size; never the file).
            // Std (blocking) read: tokio `fs` feature is not enabled in
            // this crate; a sequential <=chunk read is brief and the
            // sender task is the replication driver anyway.
            buf_len = 0;
            while buf_len < chunk_size {
                let n = file
                    .read(&mut buf[buf_len..])
                    .map_err(|e| StreamingError::Unreachable(Unreachable::new(&e)))?;
                if n == 0 {
                    break;
                }
                buf_len += n;
            }
            let buf = &buf[..buf_len];
            let done = offset + buf.len() as u64 >= total;
            let first = offset == 0;
            let flags: u8 = (if first { 1 } else { 0 }) | (if done { 2 } else { 0 });
            // Chunk CRC over offset||total||flags||data (snap1).
            let mut hasher = crate::partition::Crc32cStream::new();
            hasher.update(&offset.to_le_bytes());
            hasher.update(&total.to_le_bytes());
            hasher.update(&[flags]);
            hasher.update(buf);
            let chunk_crc = hasher.finish();
            let mut payload = Vec::with_capacity(
                2 + 12 + vote_json.len() + meta_json.len() + tl_json.len() + 20 + buf.len(),
            );
            payload.push(SNAPSHOT_CHUNK_VERSION);
            payload.push(flags);
            payload.extend_from_slice(&(vote_json.len() as u32).to_le_bytes());
            payload.extend_from_slice(&vote_json);
            payload.extend_from_slice(&(meta_json.len() as u32).to_le_bytes());
            payload.extend_from_slice(&meta_json);
            if first {
                payload.extend_from_slice(&(tl_json.len() as u32).to_le_bytes());
                payload.extend_from_slice(tl_json);
            } else {
                payload.extend_from_slice(&0u32.to_le_bytes());
            }
            payload.extend_from_slice(&offset.to_le_bytes());
            payload.extend_from_slice(&total.to_le_bytes());
            payload.extend_from_slice(&(buf.len() as u32).to_le_bytes());
            payload.extend_from_slice(&chunk_crc.to_le_bytes());
            payload.extend_from_slice(buf);
            // Test-only fault hook: corrupt one data byte after its
            // CRC was computed. The frame HMAC still verifies (it is
            // computed over the corrupted payload by send_frame); the
            // chunk CRC is what catches this. One-shot.
            if self.faults.take_corrupt_next_snapshot_chunk() && !buf.is_empty() {
                let last = payload.len() - 1;
                payload[last] ^= 0xFF;
            }
            let res: SnapRes = self
                .roundtrip(
                    net::MSG_RAFT_SNAPSHOT_CHUNK_REQ,
                    net::MSG_RAFT_SNAPSHOT_CHUNK_RESP,
                    &payload,
                    ttl,
                    RPCTypes::InstallSnapshot,
                )
                .await
                .map_err(|e| match e {
                    RPCError::Timeout(t) => StreamingError::Timeout(t),
                    RPCError::Unreachable(u) => StreamingError::Unreachable(u),
                    RPCError::Network(n) => StreamingError::Network(n),
                    RPCError::PayloadTooLarge(p) => StreamingError::Unreachable(Unreachable::new(
                        &std::io::Error::other(p.to_string()),
                    )),
                    RPCError::RemoteError(r) => StreamingError::RemoteError(RemoteError {
                        target: r.target,
                        target_node: r.target_node,
                        source: match r.source {
                            RaftError::Fatal(f) => f,
                            RaftError::APIError(_) => Fatal::Stopped,
                        },
                    }),
                })?;
            // Snapshot install errors are Fatal by type: peer core
            // dead; drop the cached session (see append_entries).
            let resp = match res {
                Ok(r) => r,
                Err(f) => {
                    self.session = None;
                    return Err(StreamingError::RemoteError(RemoteError::new(
                        self.target,
                        f,
                    )));
                }
            };
            // Delivered chunk: count it (and the per-peer progress the
            // watchdog reads) only now that the follower accepted it.
            self.faults
                .note_snapshot_chunk_sent_to(self.target, buf.len() as u64);
            if resp.vote > vote {
                // A higher vote means we are no longer leader; the
                // replication layer handles the rest (Chunked does
                // the same).
                return Ok(resp);
            }
            if done {
                return Ok(resp);
            }
            offset += buf.len() as u64;
            if buf.is_empty() {
                return Err(StreamingError::Unreachable(Unreachable::new(
                    &std::io::Error::other("snapshot package file truncated during send"),
                )));
            }
        }
    }
}

impl RaftNetwork<TypeConfig> for RaftNetworkImpl {
    async fn append_entries(
        &mut self,
        rpc: openraft::raft::AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> std::result::Result<openraft::raft::AppendEntriesResponse<u64>, RpcErr> {
        let prof_ser = RaftProfileTimer::new();
        let payload = serde_json::to_vec(&rpc)
            .map_err(|e| self.unreachable(format!("serialize append-entries: {e}")))?;
        prof_ser.record(RAFT_PROFILE_RPC_SERIALIZE);
        // #266: bound one AppendEntries payload to what the link can
        // carry inside Openraft's heartbeat-interval whole-RPC TTL.
        // Oversized multi-entry batches are refused with an entries
        // hint (Openraft retries at once with fewer entries) instead
        // of being dropped by the caller's TTL mid-send forever —
        // serialize above already paid, nothing was sent.
        if let Some(hint) = append_entries_too_large_hint(
            rpc.entries.len(),
            payload.len(),
            append_entries_payload_bound(),
        ) {
            return Err(RPCError::PayloadTooLarge(
                openraft::error::PayloadTooLarge::new_entries_hint(hint),
            ));
        }
        let prof_rt = RaftProfileTimer::new();
        // #332: run the AppendEntries round trip in a detached task
        // that owns the session until it has read exactly one
        // response, then recycles it into `ae_session`. Openraft
        // wraps this call in a `heartbeat_interval` timeout and
        // cancels the future on expiry; inline, that cancellation
        // destroyed the session (which the follower may already
        // have appended + fsynced the entries on), so every retry
        // paid connect+handshake inside the same small budget and
        // could time out forever with `matched == last_log - 1` on
        // the leader while the follower held the tail entry.
        // Detached, the late response is still consumed (framing
        // stays in sync, exactly one response per request), the
        // session is recycled for the retry, and the retry's ack
        // (follower duplicate fast-path: no re-append, no fsync
        // wait) lands well within budget. The caller-visible
        // deadline is unchanged: Openraft's outer timeout still
        // bounds what this future returns; only the session's
        // lifetime outlives a cancelled attempt. A Fatal reply (or
        // any transport error) drops the session in the task, so
        // the next call redials — as before.
        let ttl = option.hard_ttl();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let slot = Arc::clone(&self.ae_session);
        let secret = self.secret.clone();
        let self_id = self.self_id;
        let target = self.target;
        let addr = self.addr.clone();
        let faults = Arc::clone(&self.faults);
        tokio::spawn(async move {
            let unreachable =
                |msg: String| RPCError::Unreachable(Unreachable::new(&Error::Repl(msg)));
            let out: std::result::Result<openraft::raft::AppendEntriesResponse<u64>, RpcErr> =
                (async {
                    let fault = faults.edge(self_id, target);
                    if fault.drop {
                        return Err(unreachable(format!(
                            "injected fault: edge {self_id}->{target} dropped"
                        )));
                    }
                    if fault.delay_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(fault.delay_ms)).await;
                    }
                    let mut session = {
                        let taken = slot.lock().ok().and_then(|mut g| g.take());
                        match taken {
                            Some(s) => s,
                            None => {
                                let bound = ttl
                                    .checked_mul(4)
                                    .unwrap_or(Duration::from_secs(2))
                                    .clamp(Duration::from_millis(500), Duration::from_secs(2));
                                RaftNetworkImpl::dial_peer_session(
                                    &secret, self_id, target, &addr, bound,
                                )
                                .await?
                            }
                        }
                    };
                    match session
                        .send_frame_with_idle_timeout(net::MSG_RAFT_APPEND_REQ, &payload, ttl)
                        .await
                    {
                        Ok(()) => {}
                        Err(crate::Error::Io(io)) if io.kind() == std::io::ErrorKind::TimedOut => {
                            return Err(RPCError::Timeout(RaftTimeout {
                                action: RPCTypes::AppendEntries,
                                id: self_id,
                                target,
                                timeout: ttl,
                            }));
                        }
                        Err(e) => return Err(unreachable(e.to_string())),
                    }
                    // The detached receiver waits past the caller's TTL
                    // (bounded): the follower may legitimately still be
                    // fsyncing this batch. Its late response is consumed
                    // here and discarded by the (already timed-out)
                    // caller; the recycled session then serves the
                    // retry. On expiry the session is dropped, never
                    // reused with a frame possibly outstanding.
                    let recv_bound = ttl
                        .checked_mul(8)
                        .unwrap_or(Duration::from_secs(3))
                        .clamp(Duration::from_secs(1), Duration::from_secs(3));
                    let frame = tokio::time::timeout(recv_bound, session.recv_frame()).await;
                    let body = match frame {
                        Err(_) => {
                            return Err(RPCError::Timeout(RaftTimeout {
                                action: RPCTypes::AppendEntries,
                                id: self_id,
                                target,
                                timeout: ttl,
                            }));
                        }
                        Ok(Err(e)) => return Err(unreachable(e.to_string())),
                        Ok(Ok(None)) => {
                            return Err(unreachable("raft peer closed connection".to_string()))
                        }
                        Ok(Ok(Some((ty, body)))) => {
                            if ty == net::MSG_ERROR {
                                let mut r = net::Reader::new(&body);
                                let msg =
                                    r.string().unwrap_or_else(|_| "raft rpc error".to_string());
                                return Err(unreachable(msg));
                            }
                            if ty != net::MSG_RAFT_APPEND_RESP {
                                return Err(unreachable(format!(
                                    "raft peer replied with unexpected frame type {ty}"
                                )));
                            }
                            body
                        }
                    };
                    let res: std::result::Result<
                        openraft::raft::AppendEntriesResponse<u64>,
                        RaftError<u64>,
                    > = match serde_json::from_slice(&body) {
                        Ok(v) => v,
                        Err(e) => return Err(unreachable(format!("bad raft rpc response: {e}"))),
                    };
                    // Phase 7f: a Fatal reply means the peer's Raft core
                    // is dead; drop the session (do not recycle a
                    // corpse) so the next call redials the restarted
                    // peer.
                    if matches!(res, Err(RaftError::Fatal(_))) {
                        return Err(RPCError::RemoteError(RemoteError::new(
                            target,
                            res.unwrap_err(),
                        )));
                    }
                    // Fully successful round trip: the stream is in
                    // sync (exactly one response consumed) — recycle
                    // the session for the next attempt.
                    if let Ok(mut g) = slot.lock() {
                        *g = Some(session);
                    }
                    res.map_err(|e| RPCError::RemoteError(RemoteError::new(target, e)))
                })
                .await;
            let _ = tx.send(out);
        });
        let res = match rx.await {
            Ok(r) => r,
            Err(_) => Err(self.unreachable(
                "append-entries round-trip task dropped (runtime shutting down?)".to_string(),
            )),
        };
        prof_rt.record(RAFT_PROFILE_RPC_ROUNDTRIP);
        res
    }

    async fn vote(
        &mut self,
        rpc: openraft::raft::VoteRequest<u64>,
        option: RPCOption,
    ) -> std::result::Result<openraft::raft::VoteResponse<u64>, RpcErr> {
        // Fenced (damaged-log reset): never campaign. Soliciting
        // votes with an empty log could let this node lead on
        // divergent state once peers' logs are also short, and
        // even soliciting is a disruption. Refusing outbound
        // vote RPCs keeps it electable by nobody until the
        // leader heals it via snapshot/log replication.
        if self.meta.snapshot().fenced {
            return Err(self.unreachable(
                "node fenced after damaged-log reset; refusing to campaign until healed by leader snapshot".into(),
            ));
        }
        let payload = serde_json::to_vec(&rpc)
            .map_err(|e| self.unreachable(format!("serialize vote: {e}")))?;
        type VoteRes = std::result::Result<openraft::raft::VoteResponse<u64>, RaftError<u64>>;
        let res: VoteRes = self
            .roundtrip(
                net::MSG_RAFT_VOTE_REQ,
                net::MSG_RAFT_VOTE_RESP,
                &payload,
                option.hard_ttl(),
                RPCTypes::Vote,
            )
            .await?;
        // Fatal => peer core dead; drop the cached session (above).
        if matches!(res, Err(RaftError::Fatal(_))) {
            self.session = None;
        }
        res.map_err(|e| RPCError::RemoteError(RemoteError::new(self.target, e)))
    }

    async fn full_snapshot(
        &mut self,
        vote: Vote<u64>,
        snapshot: Snapshot<TypeConfig>,
        cancel: impl std::future::Future<Output = openraft::error::ReplicationClosed> + Send + 'static,
        option: RPCOption,
    ) -> std::result::Result<
        openraft::raft::SnapshotResponse<u64>,
        StreamingError<TypeConfig, Fatal<u64>>,
    > {
        // Chunked streaming transfer from the on-disk package (snap1):
        // one bounded chunk per RPC round trip, restarting at offset 0
        // on any failure. Openraft's replication layer retries this
        // whole method too, so a corrupt chunk (fault hook) or a
        // dropped session is retried, never fatal to progress.
        let meta = snapshot.meta.clone();
        let data = *snapshot.snapshot;
        // Issue #405: no sender term->leader map is sent any more —
        // frame v3 in the installed WAL carries each entry's leader
        // id, so the installer reconstructs identical LogIds without
        // it. The chunk header's (now always empty) tl field remains
        // for framing; the receiver ignores its bytes.
        let tl_json: Vec<u8> = Vec::new();
        let chunk_size = option
            .snapshot_chunk_size()
            .filter(|&n| n > 0)
            .unwrap_or_else(snapshot_chunk_bytes)
            .clamp(64 * 1024, 32 * 1024 * 1024);
        let ttl = option.hard_ttl();
        let mut cancel: std::pin::Pin<
            Box<dyn std::future::Future<Output = openraft::error::ReplicationClosed> + Send>,
        > = Box::pin(cancel);
        let mut last_err: Option<StreamingError<TypeConfig, Fatal<u64>>> = None;
        for attempt in 0..3u32 {
            if let Some(err) = cancel.as_mut().now_or_never() {
                return Err(err.into());
            }
            match self
                .send_snapshot_stream(vote, &meta, &data, &tl_json, chunk_size, ttl, &mut cancel)
                .await
            {
                Ok(resp) => return Ok(resp),
                Err(e) => {
                    self.faults.note_snapshot_stream_attempt_failure();
                    crate::log_line!(
                        "snap1: snapshot stream attempt {} to node {} failed: {e:?}; \
                         restarting transfer from offset 0",
                        attempt + 1,
                        self.target
                    );
                    self.session = None;
                    last_err = Some(e);
                    if attempt < 2 {
                        tokio::time::sleep(Duration::from_millis(100 * (attempt as u64 + 1))).await;
                    }
                }
            }
        }
        Err(last_err.expect("at least one attempt"))
    }

    fn backoff(&self) -> Backoff {
        Backoff::new(std::iter::repeat(Duration::from_millis(100)))
    }
}
