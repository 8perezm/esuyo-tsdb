use super::*;

// ---------------------------------------------------------------------
// Env-gated write-path stage timers (`ESUYO_RAFT_PROFILE=1`).
//
// Wall-clock accumulators per stage on the leader write path
// (bridge collection/issue/reply, log-store append + fsync wait,
// replication RPC, follower RPC handling, SM apply, and the engine
// thread's submit/await/applied waits). Every 200 samples of a
// stage, one line is printed to stderr with the cumulative count,
// mean and max. Disabled by default: `RaftProfileTimer::new` is a
// single OnceLock bool check and captures no instant when off, so
// the hot path pays nothing measurable. Diagnostic only — the
// timers never gate, delay or alter any write.
// ---------------------------------------------------------------------

pub(crate) const RAFT_PROFILE_BRIDGE_COLLECT: usize = 0;
pub(crate) const RAFT_PROFILE_BRIDGE_ISSUE_FF: usize = 1;
pub(crate) const RAFT_PROFILE_BRIDGE_REPLY_WAIT: usize = 2;
pub(crate) const RAFT_PROFILE_LOG_APPEND_TOTAL: usize = 3;
pub(crate) const RAFT_PROFILE_LOG_APPEND_WAL: usize = 4;
pub(crate) const RAFT_PROFILE_LOG_APPEND_SYNCWAIT: usize = 5;
pub(crate) const RAFT_PROFILE_RPC_SERIALIZE: usize = 6;
pub(crate) const RAFT_PROFILE_RPC_ROUNDTRIP: usize = 7;
pub(crate) const RAFT_PROFILE_RPC_SERVER_HANDLE: usize = 8;
pub(crate) const RAFT_PROFILE_SM_APPLY: usize = 9;
pub(crate) const RAFT_PROFILE_ENGINE_SUBMIT: usize = 10;
pub(crate) const RAFT_PROFILE_ENGINE_AWAIT_REPLY: usize = 11;
pub(crate) const RAFT_PROFILE_ENGINE_WAIT_APPLIED: usize = 12;
pub(crate) const RAFT_PROFILE_LEADER_FETCH: usize = 13;
pub(super) const RAFT_PROFILE_STAGE_COUNT: usize = 14;

pub(super) const RAFT_PROFILE_STAGE_NAMES: [&str; RAFT_PROFILE_STAGE_COUNT] = [
    "bridge_collect",
    "bridge_issue_ff",
    "bridge_reply_wait",
    "log_append_total",
    "log_append_wal_write",
    "log_append_syncwait",
    "rpc_serialize",
    "rpc_roundtrip_leader",
    "rpc_server_handle",
    "sm_apply_entry",
    "engine_submit_reserve",
    "engine_await_reply",
    "engine_wait_applied",
    "leader_fetch_entries",
];

pub(super) struct RaftProfileStage {
    pub(super) count: std::sync::atomic::AtomicU64,
    total_ns: std::sync::atomic::AtomicU64,
    max_ns: std::sync::atomic::AtomicU64,
}

pub(super) fn raft_profile_stages() -> &'static [RaftProfileStage] {
    static STAGES: std::sync::OnceLock<Vec<RaftProfileStage>> = std::sync::OnceLock::new();
    STAGES.get_or_init(|| {
        (0..RAFT_PROFILE_STAGE_COUNT)
            .map(|_| RaftProfileStage {
                count: std::sync::atomic::AtomicU64::new(0),
                total_ns: std::sync::atomic::AtomicU64::new(0),
                max_ns: std::sync::atomic::AtomicU64::new(0),
            })
            .collect()
    })
}

pub(crate) fn raft_profile_enabled() -> bool {
    static ON: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ON.get_or_init(|| std::env::var_os("ESUYO_RAFT_PROFILE").is_some())
}

static RAFT_PROFILE_BATCH_WRITES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);
static RAFT_PROFILE_BATCH_ISSUES: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

pub(crate) fn raft_profile_record(stage: usize, dur: Duration) {
    if !raft_profile_enabled() || stage >= RAFT_PROFILE_STAGE_COUNT {
        return;
    }
    let stage_data = &raft_profile_stages()[stage];
    let ns = dur.as_nanos() as u64;
    let count = stage_data.count.fetch_add(1, Ordering::Relaxed) + 1;
    stage_data.total_ns.fetch_add(ns, Ordering::Relaxed);
    let mut cur = stage_data.max_ns.load(Ordering::Relaxed);
    while ns > cur {
        match stage_data
            .max_ns
            .compare_exchange_weak(cur, ns, Ordering::Relaxed, Ordering::Relaxed)
        {
            Ok(_) => break,
            Err(actual) => cur = actual,
        }
    }
    if count.is_multiple_of(200) {
        let total = stage_data.total_ns.load(Ordering::Relaxed);
        let max = stage_data.max_ns.load(Ordering::Relaxed);
        let avg_batch = {
            let issues = RAFT_PROFILE_BATCH_ISSUES.load(Ordering::Relaxed);
            let writes = RAFT_PROFILE_BATCH_WRITES.load(Ordering::Relaxed);
            if issues > 0 {
                writes as f64 / issues as f64
            } else {
                0.0
            }
        };
        crate::log_line!(
            "[raft-profile] stage={} count={} avg_us={:.1} max_us={:.1} total_ms={:.1} avg_batch_writes={avg_batch:.2}",
            RAFT_PROFILE_STAGE_NAMES[stage],
            count,
            total as f64 / count as f64 / 1000.0,
            max as f64 / 1000.0,
            total as f64 / 1e6,
        );
    }
}

pub(crate) fn raft_profile_note_batch(writes: usize) {
    if !raft_profile_enabled() {
        return;
    }
    RAFT_PROFILE_BATCH_WRITES.fetch_add(writes as u64, Ordering::Relaxed);
    RAFT_PROFILE_BATCH_ISSUES.fetch_add(1, Ordering::Relaxed);
}

/// Start-stop stage timer: captures an instant only when profiling
/// is enabled, records on [`Self::record`].
pub(crate) struct RaftProfileTimer(pub(super) Option<Instant>);

impl RaftProfileTimer {
    pub(crate) fn new() -> Self {
        RaftProfileTimer(raft_profile_enabled().then(Instant::now))
    }

    pub(crate) fn record(self, stage: usize) {
        if let Some(started) = self.0 {
            raft_profile_record(stage, started.elapsed());
        }
    }
}

/// Client request payload carried by Raft log entries: a single WAL
/// record kind encoded as `[kind_byte][encode_payload(kind)]`.
///
/// Serde form: a base64 string. The derived form (JSON number array)
/// made serializing + parsing one large statement entry cost tens of
/// milliseconds in debug builds — over openraft's heartbeat-bound RPC
/// TTL (the replication stream wraps each AppendEntries RPC in
/// `timeout(heartbeat_interval)`), so a 6000-row statement could never
/// commit-replicate on a slow Windows debug build: the leader kept
/// resending while followers kept acking `Success` into timed-out
/// futures. Base64 is ~4x smaller on the wire and fast both ways.
/// Deserialization still accepts the legacy array form so a rolling
/// upgrade does not strand peers mid-flight.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RaftData(pub Vec<u8>);

const B64_ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

fn b64_encode(data: &[u8]) -> String {
    let mut out = String::with_capacity(data.len().div_ceil(3) * 4);
    for chunk in data.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = ((b[0] as u32) << 16) | ((b[1] as u32) << 8) | b[2] as u32;
        out.push(B64_ALPHABET[(n >> 18) as usize & 63] as char);
        out.push(B64_ALPHABET[(n >> 12) as usize & 63] as char);
        out.push(if chunk.len() > 1 {
            B64_ALPHABET[(n >> 6) as usize & 63] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            B64_ALPHABET[n as usize & 63] as char
        } else {
            '='
        });
    }
    out
}

fn b64_val(c: u8) -> std::result::Result<u32, String> {
    match c {
        b'A'..=b'Z' => Ok((c - b'A') as u32),
        b'a'..=b'z' => Ok((c - b'a' + 26) as u32),
        b'0'..=b'9' => Ok((c - b'0' + 52) as u32),
        b'+' => Ok(62),
        b'/' => Ok(63),
        _ => Err(format!("invalid base64 byte {c:#x}")),
    }
}

fn b64_decode(s: &str) -> std::result::Result<Vec<u8>, String> {
    let bytes = s.as_bytes();
    if !bytes.len().is_multiple_of(4) {
        return Err(format!("base64 length {} not a multiple of 4", bytes.len()));
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for (i, chunk) in bytes.chunks(4).enumerate() {
        let pad = chunk.iter().filter(|&&c| c == b'=').count();
        if pad > 0 && (i + 1) * 4 != bytes.len() || pad > 2 {
            return Err("base64 padding only allowed at the end (max 2)".to_string());
        }
        if chunk[0] == b'=' || chunk[1] == b'=' || (chunk[2] == b'=' && chunk[3] != b'=') {
            return Err("base64 padding in invalid position".to_string());
        }
        let v = |j: usize| -> std::result::Result<u32, String> {
            if chunk[j] == b'=' {
                Ok(0)
            } else {
                b64_val(chunk[j])
            }
        };
        let n = (v(0)? << 18) | (v(1)? << 12) | (v(2)? << 6) | v(3)?;
        out.push((n >> 16) as u8);
        if pad < 2 {
            out.push((n >> 8) as u8);
        }
        if pad < 1 {
            out.push(n as u8);
        }
    }
    Ok(out)
}

impl serde::Serialize for RaftData {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&b64_encode(&self.0))
    }
}

impl<'de> serde::Deserialize<'de> for RaftData {
    fn deserialize<D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = RaftData;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("base64 string or array of bytes")
            }

            fn visit_str<E: serde::de::Error>(self, s: &str) -> std::result::Result<RaftData, E> {
                b64_decode(s)
                    .map(RaftData)
                    .map_err(serde::de::Error::custom)
            }

            fn visit_string<E: serde::de::Error>(
                self,
                s: String,
            ) -> std::result::Result<RaftData, E> {
                self.visit_str(&s)
            }

            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<RaftData, A::Error> {
                // Legacy derived form: JSON array of byte values.
                let mut out = Vec::with_capacity(seq.size_hint().unwrap_or(0));
                while let Some(b) = seq.next_element::<u8>()? {
                    out.push(b);
                }
                Ok(RaftData(out))
            }
        }
        deserializer.deserialize_any(Visitor)
    }
}

pub type RaftHandle = openraft::Raft<TypeConfig>;
pub type RaftEntry = openraft::Entry<TypeConfig>;

/// Leader-read mode (`--raft-read-mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RaftReadMode {
    #[default]
    ReadIndex,
    Lease,
    None,
}
impl RaftReadMode {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "readindex" => Some(RaftReadMode::ReadIndex),
            "lease" => Some(RaftReadMode::Lease),
            "none" => Some(RaftReadMode::None),
            _ => None,
        }
    }
    pub fn as_str(&self) -> &'static str {
        match self {
            RaftReadMode::ReadIndex => "readindex",
            RaftReadMode::Lease => "lease",
            RaftReadMode::None => "none",
        }
    }
}

// ---------------------------------------------------------------------
// Fault injection (in-process tests): per directed-edge drop/delay,
// apply pause, and a one-shot apply failure (crash-drop hook).
// ---------------------------------------------------------------------

#[derive(Debug, Clone, Copy, Default)]
pub(super) struct EdgeFault {
    pub(super) drop: bool,
    pub(super) delay_ms: u64,
}

/// In-process network/apply fault control shared between the network
/// layer, the state machine, and tests. Not used in production paths
/// beyond an atomic-flag / map lookup per RPC.
#[derive(Debug, Default)]
pub struct FaultControl {
    edges: Mutex<HashMap<(u64, u64), EdgeFault>>,
    pub(super) apply_paused: AtomicBool,
    fail_next_apply: AtomicBool,
    /// Test-only (snap1): artificial delay inside SM
    /// `install_snapshot`, simulating a slow-disk follower. A 1 s+
    /// install must not look failed to the leader (the old 200 ms
    /// `install_snapshot_timeout` made exactly that happen).
    snapshot_install_delay_ms: AtomicU64,
    /// Test-only (snap1): flip one byte in the next snapshot chunk
    /// payload after its CRC is computed, simulating in-flight
    /// corruption. One-shot: the retry must succeed.
    corrupt_next_snapshot_chunk: AtomicBool,
    /// Test-observable counters (snap1 e2e): snapshot chunks this
    /// node sent as leader, and snapshot chunks this node refused
    /// for a CRC mismatch as follower. Let the in-repo streaming
    /// tests prove a transfer really was multi-chunk and a corrupt
    /// chunk really was rejected (and retried), instead of passing
    /// vacuously through the log-replay catch-up path.
    snapshot_chunks_sent: AtomicU64,
    snapshot_chunk_crc_refusals: AtomicU64,
    snapshot_stream_attempt_failures: AtomicU64,
    /// Test-observable count of actual snapshot builds started
    /// (#281): incremented once per single-flight build execution
    /// (not per waiter), so tests can prove a persisted package was
    /// served with zero builds and concurrent demand built once.
    pub(super) snapshot_builds_started: AtomicU64,
    /// Test-only (#281): the next N snapshot-build executions fail
    /// immediately with an injected storage error. The on-demand
    /// path must retry them (1 s doubling to 30 s) instead of
    /// surfacing the error to Openraft (which would fail-stop).
    snapshot_build_failures_remaining: AtomicU64,
    /// Test-only (#281): artificial delay at the start of every
    /// snapshot-build execution, so concurrent single-flight
    /// callers genuinely overlap.
    snapshot_build_delay_ms: AtomicU64,
    /// Per-target snapshot progress (#101 round 2 watchdog): chunks /
    /// bytes sent to each follower and when the last one went out, so
    /// the leader watchdog can treat an *advancing* snapshot transfer
    /// to a lagging peer as progress for that peer (its `matched`
    /// index does not move until the install lands).
    snapshot_progress_to: Mutex<HashMap<u64, SnapshotProgressTo>>,
    /// Test-only (#332): delay before this node's follower-side
    /// AppendEntries handling reaches the Raft core, simulating a
    /// slow follower append (slow disk/fsyc queue) while the leader
    /// keeps heartbeating. Persistent while set (0 = off) so every
    /// AppendEntries arriving in the window is delayed, exactly as
    /// when the core is busy appending earlier entries.
    append_processing_delay_ms: AtomicU64,
    /// Test-only (#332): one-shot delay of the AppendEntries
    /// *response* after the core has processed the request (the
    /// follower already holds the entry; only the ack is late).
    /// Simulates a lost/delayed ack for the last log entry: the
    /// leader must retry the tail on its own, with no new write.
    append_response_delay_once_ms: AtomicU64,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct SnapshotProgressTo {
    chunks: u64,
    bytes: u64,
    last_at: Instant,
}

impl FaultControl {
    pub fn new() -> Self {
        let fc = Self::default();
        // Binary-level proof hooks (snap1 proofs f/g): the same knobs
        // the in-process tests flip programmatically can be seeded
        // from the environment so a running `esuyo-server` can be a
        // slow follower / corrupt sender without a code change.
        // Unset in production and in ordinary tests.
        if let Ok(ms) = std::env::var("ESUYO_SNAPSHOT_INSTALL_DELAY_MS") {
            if let Ok(ms) = ms.trim().parse::<u64>() {
                fc.set_snapshot_install_delay_ms(ms);
            }
        }
        if std::env::var_os("ESUYO_SNAPSHOT_CORRUPT_CHUNK_ONCE").is_some() {
            fc.corrupt_next_snapshot_chunk();
        }
        if let Ok(n) = std::env::var("ESUYO_SNAPSHOT_BUILD_FAIL_TIMES") {
            if let Ok(n) = n.trim().parse::<u64>() {
                fc.set_snapshot_build_failures_remaining(n);
            }
        }
        if let Ok(ms) = std::env::var("ESUYO_SNAPSHOT_BUILD_DELAY_MS") {
            if let Ok(ms) = ms.trim().parse::<u64>() {
                fc.set_snapshot_build_delay_ms(ms);
            }
        }
        fc
    }

    /// Set a fault on the directed edge `from -> to`.
    pub fn set_edge(&self, from: u64, to: u64, drop: bool, delay_ms: u64) {
        let mut g = match self.edges.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if drop || delay_ms > 0 {
            g.insert((from, to), EdgeFault { drop, delay_ms });
        } else {
            g.remove(&(from, to));
        }
    }

    /// Cut (drop all traffic) both directions between two nodes.
    pub fn cut(&self, a: u64, b: u64) {
        self.set_edge(a, b, true, 0);
        self.set_edge(b, a, true, 0);
    }

    /// Heal a previously cut pair.
    pub fn heal(&self, a: u64, b: u64) {
        self.set_edge(a, b, false, 0);
        self.set_edge(b, a, false, 0);
    }

    pub fn heal_all(&self) {
        match self.edges.lock() {
            Ok(mut g) => g.clear(),
            Err(p) => p.into_inner().clear(),
        }
    }

    pub(super) fn edge(&self, from: u64, to: u64) -> EdgeFault {
        let g = match self.edges.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        g.get(&(from, to)).copied().unwrap_or_default()
    }

    /// Pause state-machine apply (entries commit but do not apply
    /// until resumed). Used to test commit-before-apply visibility.
    pub fn set_apply_paused(&self, on: bool) {
        self.apply_paused.store(on, Ordering::SeqCst);
    }
    pub fn apply_paused(&self) -> bool {
        self.apply_paused.load(Ordering::SeqCst)
    }

    /// Arm a one-shot crash-drop: the next `apply()` applies its
    /// entries and then fails with a storage error, which Openraft
    /// treats as Fatal (the node fail-stops, simulating a crash-drop
    /// of the apply path).
    pub fn fail_next_apply(&self) {
        self.fail_next_apply.store(true, Ordering::SeqCst);
    }
    pub(super) fn take_fail_next_apply(&self) -> bool {
        self.fail_next_apply.swap(false, Ordering::SeqCst)
    }

    /// Test-only: delay every snapshot install on this node by `ms`.
    pub fn set_snapshot_install_delay_ms(&self, ms: u64) {
        self.snapshot_install_delay_ms.store(ms, Ordering::SeqCst);
    }
    pub(super) fn snapshot_install_delay(&self) -> Duration {
        Duration::from_millis(self.snapshot_install_delay_ms.load(Ordering::SeqCst))
    }

    /// Test-only: corrupt the next outgoing snapshot chunk once.
    pub fn corrupt_next_snapshot_chunk(&self) {
        self.corrupt_next_snapshot_chunk
            .store(true, Ordering::SeqCst);
    }
    pub(super) fn take_corrupt_next_snapshot_chunk(&self) -> bool {
        self.corrupt_next_snapshot_chunk
            .swap(false, Ordering::SeqCst)
    }

    pub fn note_snapshot_chunk_sent(&self) {
        self.snapshot_chunks_sent.fetch_add(1, Ordering::SeqCst);
    }

    pub fn note_snapshot_chunk_sent_to(&self, target: u64, bytes: u64) {
        self.snapshot_chunks_sent.fetch_add(1, Ordering::SeqCst);
        let mut g = match self.snapshot_progress_to.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        let e = g.entry(target).or_insert(SnapshotProgressTo {
            chunks: 0,
            bytes: 0,
            last_at: Instant::now(),
        });
        e.chunks = e.chunks.saturating_add(1);
        e.bytes = e.bytes.saturating_add(bytes);
        e.last_at = Instant::now();
    }

    /// Snapshot chunks sent to `target` so far (0 if none). The
    /// watchdog samples this per peer: an increasing count is
    /// transfer progress even while `matched` has not moved yet.
    pub fn snapshot_chunks_sent_to(&self, target: u64) -> u64 {
        let g = match self.snapshot_progress_to.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        g.get(&target).map(|p| p.chunks).unwrap_or(0)
    }
    pub fn snapshot_chunks_sent(&self) -> u64 {
        self.snapshot_chunks_sent.load(Ordering::SeqCst)
    }
    pub fn note_snapshot_chunk_crc_refusal(&self) {
        self.snapshot_chunk_crc_refusals
            .fetch_add(1, Ordering::SeqCst);
    }
    pub fn snapshot_chunk_crc_refusals(&self) -> u64 {
        self.snapshot_chunk_crc_refusals.load(Ordering::SeqCst)
    }
    pub fn note_snapshot_stream_attempt_failure(&self) {
        self.snapshot_stream_attempt_failures
            .fetch_add(1, Ordering::SeqCst);
    }
    pub fn snapshot_stream_attempt_failures(&self) -> u64 {
        self.snapshot_stream_attempt_failures.load(Ordering::SeqCst)
    }

    /// Test-only (#281): record one started snapshot-build execution.
    pub fn note_snapshot_build_started(&self) {
        self.snapshot_builds_started.fetch_add(1, Ordering::SeqCst);
    }
    pub fn snapshot_builds_started(&self) -> u64 {
        self.snapshot_builds_started.load(Ordering::SeqCst)
    }

    /// Test-only (#281): make the next `n` snapshot-build executions
    /// fail immediately with an injected storage error.
    pub fn set_snapshot_build_failures_remaining(&self, n: u64) {
        self.snapshot_build_failures_remaining
            .store(n, Ordering::SeqCst);
    }
    pub(super) fn take_snapshot_build_failure(&self) -> bool {
        loop {
            let cur = self
                .snapshot_build_failures_remaining
                .load(Ordering::SeqCst);
            if cur == 0 {
                return false;
            }
            if self
                .snapshot_build_failures_remaining
                .compare_exchange(cur, cur - 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                return true;
            }
        }
    }

    /// Test-only (#281): delay every snapshot-build execution by `ms`.
    pub fn set_snapshot_build_delay_ms(&self, ms: u64) {
        self.snapshot_build_delay_ms.store(ms, Ordering::SeqCst);
    }
    pub(super) fn snapshot_build_delay(&self) -> Duration {
        Duration::from_millis(self.snapshot_build_delay_ms.load(Ordering::SeqCst))
    }

    /// Test-only (#332): delay follower-side AppendEntries
    /// processing (before the Raft core sees the request) by `ms`
    /// while set; 0 disarms. Persistent, not one-shot: a slow
    /// append delays every queued AppendEntries behind it.
    pub fn set_append_processing_delay_ms(&self, ms: u64) {
        self.append_processing_delay_ms.store(ms, Ordering::SeqCst);
    }
    pub(super) fn append_processing_delay(&self) -> Duration {
        Duration::from_millis(self.append_processing_delay_ms.load(Ordering::SeqCst))
    }

    /// Test-only (#332): delay the next AppendEntries response on
    /// this node by `ms` after core processing (one-shot).
    pub fn set_append_response_delay_once_ms(&self, ms: u64) {
        self.append_response_delay_once_ms
            .store(ms, Ordering::SeqCst);
    }
    pub(super) fn take_append_response_delay_once(&self) -> Duration {
        Duration::from_millis(self.append_response_delay_once_ms.swap(0, Ordering::SeqCst))
    }
}

// ---------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct RaftConfig {
    pub raft_id: u64,
    /// Membership peers: (raft id, advertised raft listen `host:port`).
    pub peers: Vec<(u64, String)>,
    /// Dial overrides (e.g. nemesis proxy addresses) per raft id.
    pub dial_overrides: BTreeMap<u64, String>,
    pub election_timeout_min_ms: u64,
    pub election_timeout_max_ms: u64,
    pub heartbeat_ms: u64,
    pub read_mode: RaftReadMode,
    /// Client-write timeout in ms; 0 = derive from election timeouts.
    pub write_timeout_ms: u64,
    pub secret: Option<Vec<u8>>,
    pub faults: Arc<FaultControl>,
}

impl RaftConfig {
    pub fn write_timeout(&self) -> Duration {
        if self.write_timeout_ms > 0 {
            Duration::from_millis(self.write_timeout_ms)
        } else {
            // Generous: well above a healthy election+commit round,
            // short enough that a partitioned leader's writes fail
            // as OutcomeUnknown rather than hanging clients.
            Duration::from_millis(self.election_timeout_max_ms.saturating_mul(4).max(2_000))
        }
    }
}
