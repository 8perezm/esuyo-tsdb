//! Phase 6 Raft consensus (Openraft 0.9.26) over the existing WAL and
//! TCP transport. See `docs/RAFT.md` for the design.
//!
//! Mapping maintained throughout this module:
//! - Raft log index + 1 == WAL `seq` (Openraft indexes start at 0, WAL
//!   seqs start at 1; both are contiguous). Status reporting converts
//!   back to WAL-seq space so `commit_index`/`applied_seq` agree.
//! - Raft entry term (`LogId.leader_id.term`) == WAL record `term`.
//! - `applied_seq` mirrors the state machine's last-applied index; the
//!   column store only ever contains committed entries because the
//!   Openraft state machine applies nothing before `commit_index`.
//!
//! Entry/WAL encoding: `Normal(RaftData)` carries `[kind_byte][payload]`
//! (the existing `RecordKind` encoding); a whole statement is a single
//! `Batch` record exactly as in manual mode. `Blank` maps to `Noop`.
//! `Membership(m)` maps to `RecordKind::RaftMembership` (serde JSON of
//! the membership), a column-apply no-op.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{Read, Write};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock};
use std::time::{Duration, Instant};

use openraft::error::{
    CheckIsLeaderError, ClientWriteError, Fatal, RPCError, RaftError, RemoteError, StreamingError,
    Timeout as RaftTimeout, Unreachable,
};
use openraft::network::{Backoff, RPCOption, RPCTypes};
use openraft::storage::{RaftLogStorage, RaftStateMachine};
use openraft::{
    BasicNode, CommittedLeaderId, Config, EntryPayload, LogId, Membership, RaftLogReader,
    RaftNetwork, RaftNetworkFactory, RaftSnapshotBuilder, Snapshot, SnapshotMeta, SnapshotPolicy,
    StorageError, StoredMembership, Vote,
};

use super::snapshot::SnapshotReceiver;
use futures::FutureExt as _;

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
const RAFT_PROFILE_STAGE_COUNT: usize = 14;

const RAFT_PROFILE_STAGE_NAMES: [&str; RAFT_PROFILE_STAGE_COUNT] = [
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

struct RaftProfileStage {
    count: std::sync::atomic::AtomicU64,
    total_ns: std::sync::atomic::AtomicU64,
    max_ns: std::sync::atomic::AtomicU64,
}

fn raft_profile_stages() -> &'static [RaftProfileStage] {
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
        eprintln!(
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
pub(crate) struct RaftProfileTimer(Option<Instant>);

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

use super::log::Wal;
use super::net;
use super::record::{
    decode_payload, encode_payload, kind_byte_of, LogRecord, RecordKind, KIND_BATCH,
    KIND_DELETE_ABORT, KIND_NOOP, KIND_RAFT_MEMBERSHIP,
};
use super::state::{RaftStatusInfo, ReplState, Role};
use crate::error::{Error, Result};
use crate::types::Date;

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

openraft::declare_raft_types!(
    pub TypeConfig:
        D = RaftData,
        R = u64,
        SnapshotData = FileSnapshotData,
);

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
struct EdgeFault {
    drop: bool,
    delay_ms: u64,
}

/// In-process network/apply fault control shared between the network
/// layer, the state machine, and tests. Not used in production paths
/// beyond an atomic-flag / map lookup per RPC.
#[derive(Debug, Default)]
pub struct FaultControl {
    edges: Mutex<HashMap<(u64, u64), EdgeFault>>,
    apply_paused: AtomicBool,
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
    snapshot_builds_started: AtomicU64,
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
struct SnapshotProgressTo {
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

    fn edge(&self, from: u64, to: u64) -> EdgeFault {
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
    fn take_fail_next_apply(&self) -> bool {
        self.fail_next_apply.swap(false, Ordering::SeqCst)
    }

    /// Test-only: delay every snapshot install on this node by `ms`.
    pub fn set_snapshot_install_delay_ms(&self, ms: u64) {
        self.snapshot_install_delay_ms.store(ms, Ordering::SeqCst);
    }
    fn snapshot_install_delay(&self) -> Duration {
        Duration::from_millis(self.snapshot_install_delay_ms.load(Ordering::SeqCst))
    }

    /// Test-only: corrupt the next outgoing snapshot chunk once.
    pub fn corrupt_next_snapshot_chunk(&self) {
        self.corrupt_next_snapshot_chunk
            .store(true, Ordering::SeqCst);
    }
    fn take_corrupt_next_snapshot_chunk(&self) -> bool {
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
    fn take_snapshot_build_failure(&self) -> bool {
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
    fn snapshot_build_delay(&self) -> Duration {
        Duration::from_millis(self.snapshot_build_delay_ms.load(Ordering::SeqCst))
    }

    /// Test-only (#332): delay follower-side AppendEntries
    /// processing (before the Raft core sees the request) by `ms`
    /// while set; 0 disarms. Persistent, not one-shot: a slow
    /// append delays every queued AppendEntries behind it.
    pub fn set_append_processing_delay_ms(&self, ms: u64) {
        self.append_processing_delay_ms.store(ms, Ordering::SeqCst);
    }
    fn append_processing_delay(&self) -> Duration {
        Duration::from_millis(self.append_processing_delay_ms.load(Ordering::SeqCst))
    }

    /// Test-only (#332): delay the next AppendEntries response on
    /// this node by `ms` after core processing (one-shot).
    pub fn set_append_response_delay_once_ms(&self, ms: u64) {
        self.append_response_delay_once_ms
            .store(ms, Ordering::SeqCst);
    }
    fn take_append_response_delay_once(&self) -> Duration {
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

// ---------------------------------------------------------------------
// Raft meta file (vote / purged / committed / membership / snapshot),
// a sibling of the data root so snapshot root-swaps never touch it.
// ---------------------------------------------------------------------

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
struct RaftMeta {
    vote: Option<Vote<u64>>,
    purged: Option<LogId<u64>>,
    committed: Option<LogId<u64>>,
    membership: Option<StoredMembership<u64, BasicNode>>,
    snapshot: Option<LogId<u64>>,
    /// Last snapshot known fully installed (root swap + WAL reset
    /// completed). Unlike `snapshot` (persisted before the swap so
    /// a crash mid-install recovers the membership), this is proof
    /// the local data files actually are that snapshot.
    #[serde(default)]
    snapshot_installed: Option<LogId<u64>>,
    /// #304: SHA-256 hex digest over every byte of the persisted
    /// snapshot package file built by THIS node, recorded in the
    /// same durable meta write that records `snapshot` (the
    /// snapshot's last log id). The restarted-leader fast path
    /// serves a persisted package only when this digest AND
    /// `snapshot_pkg_last_log_id` AND the package file name
    /// (`snapshot_pkg_id`) all match the recorded identity exactly;
    /// seq/filename/CRC agreement alone is never trusted, so a
    /// CRC-valid package from another cluster (or a renamed,
    /// truncated or bit-flipped copy) is ignored, never served.
    #[serde(default)]
    snapshot_pkg_digest: Option<String>,
    /// #304: the `last_log_id` the digest above was recorded for.
    #[serde(default)]
    snapshot_pkg_last_log_id: Option<LogId<u64>>,
    /// #304: the snapshot id of the persisted package, i.e. the
    /// file stem of `<root>/.snapshots/<snapshot_pkg_id>.pkg`.
    #[serde(default)]
    snapshot_pkg_id: Option<String>,
    /// Damaged-log fence: set by startup reconciliation when the
    /// local WAL/state combination is irreconcilable (see
    /// `reconcile_damaged_log_at_startup`). A fenced node boots
    /// with an empty log but must not vote or campaign until the
    /// leader heals it (snapshot install or committed-apply catch
    /// -up), so its empty log can never help elect a stale leader
    /// or let it lead on divergent data.
    #[serde(default)]
    fenced: bool,
    /// Highest log id this node had provably committed (or covered
    /// by purge/snapshot) before a damaged-log reset fenced it.
    /// `committed` itself is cleared by the reset (Openraft must
    /// not seed a commit index its empty log cannot back), so the
    /// remembered commit point lives here while fenced: it is the
    /// threshold a candidate's log must cover before this node may
    /// grant it a vote (see `fenced_may_vote`). Cleared when the
    /// fence lifts. Absent on nodes fenced by older binaries
    /// (legacy: such a node never votes, exactly as before).
    #[serde(default)]
    fenced_committed: Option<LogId<u64>>,
    // Issue #405 step 405-1: there is deliberately no term->leader
    // side map. WAL frame v3 carries the proposing leader id in
    // every frame, so every reconstructed `LogId` takes its leader
    // from the frame/record/header value — never fabricated.
}

pub(crate) struct RaftMetaFile {
    path: PathBuf,
    inner: Mutex<RaftMeta>,
    /// Group-commit state for disk persists (#332 round 3): the
    /// fsync wave in `persist_locked` runs WITHOUT `inner` held
    /// (see `persist_through`); concurrent updaters coalesce onto
    /// one wave instead of queueing a full fsync+rename+dir-sync
    /// each — under io saturation a single wave parks for seconds
    /// in D-state, and serial per-caller waves parked every
    /// core-awaited storage join (vote/term-leader/commit persists)
    /// behind N sequential waves, freezing election ticks.
    persist_state: Mutex<PersistState>,
    persist_cond: std::sync::Condvar,
    counter: std::sync::atomic::AtomicU64,
    /// `save_committed` calls since the last durable persist (tiered
    /// persistence, Phase 7b): committed index advances on every
    /// commit, but only the in-memory value is read back on the hot
    /// path; the file is rewritten every 128 saves (and on any other
    /// `update`, which persists the whole meta including committed).
    /// A restart therefore replays at most 127 already-applied entries
    /// idempotently through the positional apply.
    committed_since_persist: std::sync::atomic::AtomicU64,
}

/// Test-only persist-latency injector (see `persist_latest`).
#[cfg(test)]
static TEST_PERSIST_DELAY_MS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Serializes the delay-injector tests against each other:
/// the injector is process-global, so parallel tests would clobber
/// each other's delay.
#[cfg(test)]
static TEST_PERSIST_GATE: std::sync::Mutex<()> = std::sync::Mutex::new(());

/// Group-commit bookkeeping for `RaftMetaFile` persists: seqs are
/// assigned in `persist_through` call order; a wave snapshots the
/// in-memory meta at wave start and, on completion, advances
/// `done` to the requested seq it covered and records that wave's
/// outcome for waiters.
#[derive(Default)]
struct PersistState {
    requested: u64,
    done: u64,
    /// Highest wave seq whose persist SUCCEEDED (#332 round 4):
    /// waiters covered by a successful wave return Ok from this
    /// alone, never from a shared `last_error` a later wave may
    /// have overwritten after their wave completed.
    persisted_through: u64,
    active: bool,
    last_error: Option<String>,
}

/// Test-only count of blocking-pool submissions made by
/// `save_committed`. A not-due commit must not submit at all.
#[cfg(test)]
static TEST_SAVE_COMMITTED_BLOCKING_SPAWNS: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

impl RaftMetaFile {
    fn open(state: &ReplState) -> std::io::Result<Arc<Self>> {
        let path = meta_path(state);
        let meta = if path.exists() {
            let bytes = std::fs::read(&path)?;
            serde_json::from_slice::<RaftMeta>(&bytes)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?
        } else {
            RaftMeta::default()
        };
        Ok(Arc::new(RaftMetaFile {
            path,
            inner: Mutex::new(meta),
            persist_state: Mutex::new(PersistState::default()),
            persist_cond: std::sync::Condvar::new(),
            counter: std::sync::atomic::AtomicU64::new(0),
            committed_since_persist: std::sync::atomic::AtomicU64::new(0),
        }))
    }

    fn snapshot(&self) -> RaftMeta {
        match self.inner.lock() {
            Ok(g) => g.clone(),
            Err(p) => p.into_inner().clone(),
        }
    }

    /// Last committed log index known to the local storage, or 0 when
    /// nothing has committed yet. `save_committed` updates the in-memory
    /// value on every commit (only the disk write is tiered), so this is
    /// current without asking the Raft core. It lets the watcher report
    /// `commit_index` without `with_raft_state()`: that call sends an
    /// external request to the core, whose `flush_metrics()` sends on the
    /// same metrics watch channel the watcher waits on, creating a
    /// self-sustaining wake ping-pong that pegged every idle node.
    fn committed_index(&self) -> u64 {
        match self.inner.lock() {
            Ok(g) => g.committed.map(|l| l.index).unwrap_or(0),
            Err(p) => p.into_inner().committed.map(|l| l.index).unwrap_or(0),
        }
    }

    fn persist_locked(&self, meta: &RaftMeta) -> std::io::Result<()> {
        if let Some(parent) = self.path.parent() {
            if !parent.as_os_str().is_empty() {
                let _ = std::fs::create_dir_all(parent);
            }
        }
        let body = serde_json::to_vec(meta)
            .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
        let n = self.counter.fetch_add(1, Ordering::Relaxed);
        let tmp = self
            .path
            .with_extension(format!("tmp-{}-{n}", std::process::id()));
        {
            let mut opts = std::fs::OpenOptions::new();
            opts.create(true).write(true).truncate(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            let mut f = opts.open(&tmp)?;
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                f.set_permissions(std::fs::Permissions::from_mode(0o600))?;
            }
            f.write_all(&body)?;
            f.sync_all()?;
        }
        std::fs::rename(&tmp, &self.path)?;
        // F-04: journal the rename so the purge marker is
        // power-loss durable before WAL compaction proceeds.
        if let Some(parent) = self.path.parent() {
            if !parent.as_os_str().is_empty() {
                crate::partition::sync_dir(parent).map_err(|e| match e {
                    Error::Io(io) => io,
                    other => std::io::Error::other(other.to_string()),
                })?;
            }
        }
        Ok(())
    }

    /// Persist the latest meta WITHOUT holding `inner` across the
    /// fsync wave, group-committed (#332 round 3): under io
    /// saturation the `sync_all` + rename + dir-sync in
    /// `persist_locked` can park in D-state (`jbd2_log_wait_commit`)
    /// for seconds-to-minutes. Previously every `update()` caller
    /// waited for its OWN serialized wave behind `persist_mu`, so
    /// a burst of vote/term-leader/commit persists parked each
    /// core-awaited storage join behind N sequential waves and
    /// starved election ticks cluster-wide (round-3 trace: single
    /// waves measured 0.8–10.4 s on dev-02). Now the first caller
    /// becomes the persister for one wave; concurrent callers take
    /// a seq and wait on `persist_cond` for a wave covering it.
    /// One wave snapshots the newest in-memory meta, so the file
    /// always ends with the newest meta any completed caller
    /// produced, and a caller still only returns `Ok` after a
    /// persist covering its own update has completed (its update
    /// was applied under `inner` before it took its seq, and the
    /// covering wave snapshots `inner` after that seq was issued).
    fn persist_latest(&self) -> std::io::Result<()> {
        let my_seq = {
            let mut s = match self.persist_state.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            s.requested += 1;
            s.requested
        };
        self.persist_through(my_seq)
    }

    /// Wait until a persist wave covering `my_seq` has completed,
    /// becoming the persister if no wave is active. Surfacing the
    /// covering wave's error preserves the old contract: a failed
    /// fsync/dir-sync fails every caller it covered, and the next
    /// update retries with a fresh wave.
    fn persist_through(&self, my_seq: u64) -> std::io::Result<()> {
        loop {
            let wave_seq = {
                let mut s = match self.persist_state.lock() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                if s.persisted_through >= my_seq {
                    return Ok(());
                }
                if s.done >= my_seq {
                    return match &s.last_error {
                        None => Ok(()),
                        Some(m) => Err(std::io::Error::other(m.clone())),
                    };
                }
                if s.active {
                    s = match self.persist_cond.wait(s) {
                        Ok(g) => g,
                        Err(p) => p.into_inner(),
                    };
                    continue;
                }
                s.active = true;
                s.requested
            };
            // Persister: if this thread panics mid-wave, release
            // the active flag so waiters retry as the next
            // persister instead of hanging on the condvar forever.
            struct PersistActiveGuard<'a>(&'a RaftMetaFile);
            impl Drop for PersistActiveGuard<'_> {
                fn drop(&mut self) {
                    let mut s = match self.0.persist_state.lock() {
                        Ok(g) => g,
                        Err(p) => p.into_inner(),
                    };
                    s.active = false;
                    drop(s);
                    self.0.persist_cond.notify_all();
                }
            }
            let _guard = PersistActiveGuard(self);
            // Test-only injected latency simulates a
            // minutes-long fsync park (0 in non-test builds).
            #[cfg(test)]
            {
                let ms = TEST_PERSIST_DELAY_MS.load(std::sync::atomic::Ordering::Relaxed);
                if ms > 0 {
                    std::thread::sleep(std::time::Duration::from_millis(ms));
                }
            }
            let meta = self.snapshot();
            let res = self.persist_locked(&meta);
            let err_msg = match &res {
                Ok(()) => None,
                Err(e) => Some(e.to_string()),
            };
            {
                let mut s = match self.persist_state.lock() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                s.done = wave_seq;
                if err_msg.is_none() {
                    s.persisted_through = s.persisted_through.max(wave_seq);
                }
                s.last_error = err_msg;
                s.active = false;
            }
            self.persist_cond.notify_all();
            if wave_seq >= my_seq {
                return res;
            }
        }
    }

    fn update<F: FnOnce(&mut RaftMeta)>(&self, f: F) -> std::io::Result<()> {
        {
            let mut g = match self.inner.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            f(&mut g);
        }
        let res = self.persist_latest();
        if res.is_ok() {
            self.committed_since_persist
                .store(0, std::sync::atomic::Ordering::Relaxed);
        }
        res
    }

    /// Tiered `save_committed` (Phase 7b), in-memory half: update
    /// the value and the since-persist counter, and report whether
    /// a disk persist is due (every 128th call, or when the
    /// committed index clears). This half touches no disk: it
    /// holds `inner` only for the assignment, and `inner` is never
    /// held across an fsync (`persist_latest` clones the snapshot
    /// and drops `inner` before `persist_locked`), so it is safe
    /// to run inline on an async worker. Vote/term-leader updates
    /// still persist immediately via [`Self::update`].
    fn note_committed(&self, committed: Option<LogId<u64>>) -> bool {
        let mut g = match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        g.committed = committed;
        drop(g);
        let n = self
            .committed_since_persist
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            + 1;
        committed.is_none() || n.is_multiple_of(128)
    }

    /// Tiered `save_committed`, disk half: persist the latest meta
    /// (off-lock, see `persist_latest`). The since-persist counter
    /// is reset only after a successful persist, so a failed
    /// persist leaves the count intact for the next due save.
    fn persist_committed_due(&self) -> std::io::Result<()> {
        let res = self.persist_latest();
        if res.is_ok() {
            self.committed_since_persist
                .store(0, std::sync::atomic::Ordering::Relaxed);
        }
        res
    }
}

fn meta_path(state: &ReplState) -> PathBuf {
    let root = state.root();
    if !root.as_os_str().is_empty() {
        if let (Some(parent), Some(name)) = (root.parent(), root.file_name()) {
            return parent.join(format!("{}.raft_meta.json", name.to_string_lossy()));
        }
        return root.join(".raft_meta.json");
    }
    // In-memory engine with an explicit WAL dir: sibling of the wal dir.
    let wal = state.wal_dir();
    match (wal.parent(), wal.file_name()) {
        (Some(p), Some(n)) => p.join(format!("{}.raft_meta.json", n.to_string_lossy())),
        _ => PathBuf::from("raft_meta.json"),
    }
}

// ---------------------------------------------------------------------
// Entry <-> WAL record conversion
// ---------------------------------------------------------------------

fn make_log_id(term: u64, leader_node: u64, index: u64) -> LogId<u64> {
    LogId::new(CommittedLeaderId::new(term, leader_node), index)
}

fn entry_to_record(entry: &RaftEntry) -> std::result::Result<LogRecord, StorageError<u64>> {
    let kind = match &entry.payload {
        EntryPayload::Blank => RecordKind::Noop,
        EntryPayload::Normal(data) => {
            if data.0.is_empty() {
                return Err(io_subject(
                    openraft::ErrorSubject::Log(entry.log_id),
                    openraft::ErrorVerb::Write,
                    "empty RaftData payload".to_string(),
                ));
            }
            let kind_byte = data.0[0];
            decode_payload(kind_byte, &data.0[1..]).map_err(|e| {
                io_subject(
                    openraft::ErrorSubject::Log(entry.log_id),
                    openraft::ErrorVerb::Write,
                    format!("bad Normal payload: {e}"),
                )
            })?
        }
        EntryPayload::Membership(m) => {
            let bytes = serde_json::to_vec(m).map_err(|e| {
                io_subject(
                    openraft::ErrorSubject::Log(entry.log_id),
                    openraft::ErrorVerb::Write,
                    format!("membership serialize: {e}"),
                )
            })?;
            RecordKind::RaftMembership { bytes }
        }
    };
    Ok(LogRecord::new_with_leader(
        entry.log_id.index.saturating_add(1),
        entry.log_id.leader_id.term,
        entry.log_id.leader_id.node_id,
        kind,
    ))
}

fn record_to_entry(rec: &LogRecord) -> std::result::Result<RaftEntry, StorageError<u64>> {
    let log_id = make_log_id(rec.term, rec.leader, rec.seq.saturating_sub(1));
    let payload = match &rec.kind {
        RecordKind::Noop => EntryPayload::Blank,
        RecordKind::RaftMembership { bytes } => {
            let m: Membership<u64, BasicNode> = serde_json::from_slice(bytes).map_err(|e| {
                io_subject(
                    openraft::ErrorSubject::Log(log_id),
                    openraft::ErrorVerb::Read,
                    format!("membership deserialize: {e}"),
                )
            })?;
            EntryPayload::Membership(m)
        }
        other => {
            let body = encode_payload(other).map_err(|e| {
                io_subject(
                    openraft::ErrorSubject::Log(log_id),
                    openraft::ErrorVerb::Read,
                    format!("encode record: {e}"),
                )
            })?;
            let mut data = Vec::with_capacity(1 + body.len());
            data.push(kind_byte_of(other));
            data.extend_from_slice(&body);
            EntryPayload::Normal(RaftData(data))
        }
    };
    Ok(RaftEntry { log_id, payload })
}

/// Build a log entry directly from a stored WAL frame's bytes
/// (`[len u32][crc u32][term u64][leader u64][seq u64][kind u8|flag][payload]`, v3),
/// skipping the decode-payload → re-encode-payload round trip of
/// [`record_to_entry`]: for `Normal` kinds the Raft entry payload is
/// `[kind u8][payload]`, which is exactly the frame's kind+payload
/// slice with the version flag masked off. Returns `None` for
/// anything the fast path does not prove equivalent to the decode
/// path (short/mismatched length, CRC mismatch, header seq != the
/// indexed seq the caller asked for, `Noop` is handled, membership
/// kinds need the parsed [`Membership`] the decode path produces) —
/// the caller then falls back to `read_at` + `record_to_entry` for
/// that seq, preserving the old semantics (including its errors)
/// byte-for-byte. Length and CRC are validated exactly as
/// `decode_frame` does, so a corrupt frame never takes the fast path.
fn raw_frame_to_entry(frame: &[u8], expected_seq: u64) -> Option<RaftEntry> {
    if frame.len() < 33 {
        return None;
    }
    let len = u32::from_le_bytes(frame[0..4].try_into().ok()?) as usize;
    if frame.len() != 4 + len || len < 29 {
        return None;
    }
    let crc_stored = u32::from_le_bytes(frame[4..8].try_into().ok()?);
    if super::log::crc32c(&frame[8..]) != crc_stored {
        return None;
    }
    if frame[32] & super::log::FRAME_VERSION_V3_FLAG == 0 {
        return None;
    }
    let term = u64::from_le_bytes(frame[8..16].try_into().ok()?);
    let leader = u64::from_le_bytes(frame[16..24].try_into().ok()?);
    let seq = u64::from_le_bytes(frame[24..32].try_into().ok()?);
    if seq != expected_seq {
        return None;
    }
    let kind_byte = frame[32] & 0x3F;
    // A CRC-valid frame can still carry an unknown kind (forged payload,
    // or a future version whose kind byte decoding changed). The slow
    // path rejects those at `decode_payload`; refuse them here too so a
    // bad frame never leaves the leader as a Raft entry (where the
    // failure would surface on every follower instead).
    if kind_byte == 0 || kind_byte > KIND_DELETE_ABORT {
        return None;
    }
    let log_id = make_log_id(term, leader, seq.saturating_sub(1));
    let payload = match kind_byte {
        KIND_NOOP => EntryPayload::Blank,
        KIND_RAFT_MEMBERSHIP => return None,
        _ => {
            let mut data = frame[32..].to_vec();
            data[0] = kind_byte;
            EntryPayload::Normal(RaftData(data))
        }
    };
    Some(RaftEntry { log_id, payload })
}

fn io_subject(
    subject: openraft::ErrorSubject<u64>,
    verb: openraft::ErrorVerb,
    msg: String,
) -> StorageError<u64> {
    StorageError::from_io_error(subject, verb, std::io::Error::other(msg))
}

fn map_storage_err(
    e: Error,
    subject: openraft::ErrorSubject<u64>,
    verb: openraft::ErrorVerb,
) -> StorageError<u64> {
    match e {
        Error::Io(ioe) => StorageError::from_io_error(subject, verb, ioe),
        other => io_subject(subject, verb, other.to_string()),
    }
}

fn get_wal(state: &ReplState) -> std::result::Result<Arc<Wal>, StorageError<u64>> {
    state.wal().ok_or_else(|| {
        io_subject(
            openraft::ErrorSubject::Store,
            openraft::ErrorVerb::Read,
            "WAL not open on this node".to_string(),
        )
    })
}

fn last_log_id_of(
    state: &ReplState,
    meta: &RaftMeta,
) -> std::result::Result<Option<LogId<u64>>, StorageError<u64>> {
    let wal = match state.wal() {
        Some(w) => w,
        None => return Ok(meta.purged.or(meta.snapshot)),
    };
    let last = wal.last_seq();
    if last == 0 {
        return Ok(meta.purged.or(meta.snapshot));
    }
    let index = last.saturating_sub(1);
    if let Some((term, leader)) = wal.term_leader_at(last) {
        return Ok(Some(make_log_id(term, leader, index)));
    }
    // Degenerate hole (index has no entry for a seq `last_seq` claims):
    // a persisted whole LogId at this index is the only truthful
    // remaining source. With neither, fail loud — issue #405 forbids
    // inventing a leader (no `(current term, 0)` fabrication).
    for persisted in [meta.purged, meta.snapshot].into_iter().flatten() {
        if persisted.index == index {
            return Ok(Some(persisted));
        }
    }
    Err(io_subject(
        openraft::ErrorSubject::LogIndex(index),
        openraft::ErrorVerb::Read,
        format!(
            "no frame or persisted LogId for last WAL seq {last}: leader unknown, refusing to fabricate"
        ),
    ))
}

/// The highest log id whose entries are provably reflected in the
/// state machine and may safely be reported as purged: the maximum
/// (by index) of the persisted purge marker, a fully installed
/// snapshot, and — for the install crash window — a snapshot whose
/// WAL floor already sits exactly at its base (WAL reset step
/// completed, purged marker not yet persisted).
///
/// Openraft only ever purges up to a snapshot's last log id, and a
/// snapshot is built only after the column files are flushed
/// (`create_snapshot`) or installed from verified, synced files, so
/// every entry at or below this coverage is durable in the state
/// machine. `applied_state` relies on that invariant to clamp a
/// stale persisted applied watermark (see there).
fn purged_log_id_of(
    state: &ReplState,
    meta: &RaftMeta,
) -> std::result::Result<Option<LogId<u64>>, StorageError<u64>> {
    let mut best = meta.purged;
    if let Some(s) = meta.snapshot_installed {
        if best.map(|b| s.index > b.index).unwrap_or(true) {
            best = Some(s);
        }
    }
    if let Some(s) = meta.snapshot {
        // Snapshot installed (WAL reset to the snapshot seq) but the
        // purged marker not yet persisted (crash window in
        // install_snapshot): the wal floor then sits exactly one
        // past the snapshot, i.e. raft index == first_seq - 2. This
        // must be considered even when an older purged marker
        // exists; taking the max by index does so.
        if let Some(wal) = state.wal() {
            let first = wal.first_seq();
            if first >= 2 && s.index == first - 2 && best.map(|b| s.index > b.index).unwrap_or(true)
            {
                best = Some(s);
            }
        }
    }
    Ok(best)
}

/// Scan retained WAL entries for the newest membership at or below
/// `upto`, seeded with the persisted membership. Used at startup and
/// snapshot build so a crash between column-apply and meta persist
/// still recovers the right membership from the log itself.
fn scan_membership(
    state: &ReplState,
    meta: &RaftMeta,
    upto: u64,
) -> StoredMembership<u64, BasicNode> {
    let mut best: StoredMembership<u64, BasicNode> = meta.membership.clone().unwrap_or_default();
    let wal = match state.wal() {
        Some(w) => w,
        None => return best,
    };
    // `upto` is a WAL seq; scan wal seqs after the persisted
    // membership's wal seq (= raft index + 1).
    let from = match best.log_id() {
        Some(l) => l.index.saturating_add(2).max(wal.first_seq()),
        None => wal.first_seq(),
    };
    // One file open per segment, not one per record. A restarted node
    // with an uncompacted WAL can have tens of thousands of records
    // above its persisted membership; `Wal::read_at` reopens the
    // segment each time and took ~129 s for ~12.7k records on the
    // soak host (harness timeout: 40 s). The scan only needs the
    // membership frames, but it still has to walk every record to find
    // them, so make that walk cheap. Any decode error is ignored here
    // (as before) to keep startup tolerant of a torn tail.
    let _ = wal.for_each_in_range(from, upto.min(wal.last_seq()), |rec| {
        if let RecordKind::RaftMembership { bytes } = &rec.kind {
            if let Ok(m) = serde_json::from_slice::<Membership<u64, BasicNode>>(bytes) {
                best = StoredMembership::new(
                    Some(make_log_id(rec.term, rec.leader, rec.seq.saturating_sub(1))),
                    m,
                );
            }
        }
    });
    best
}

// ---------------------------------------------------------------------
// Log store
// ---------------------------------------------------------------------

pub struct RaftLogStore {
    state: Arc<ReplState>,
    meta: Arc<RaftMetaFile>,
}

impl RaftLogStore {
    pub(crate) fn new(state: Arc<ReplState>, meta: Arc<RaftMetaFile>) -> Self {
        RaftLogStore { state, meta }
    }

    fn reader(&self) -> RaftLogReaderImpl {
        RaftLogReaderImpl {
            state: Arc::clone(&self.state),
            meta: Arc::clone(&self.meta),
        }
    }
}

pub struct RaftLogReaderImpl {
    state: Arc<ReplState>,
    meta: Arc<RaftMetaFile>,
}

impl RaftLogReaderImpl {
    fn fetch_range(
        &self,
        start: u64,
        end_exclusive: u64,
    ) -> std::result::Result<Vec<RaftEntry>, StorageError<u64>> {
        let wal = match self.state.wal() {
            Some(w) => w,
            None => return Ok(Vec::new()),
        };
        let meta = self.meta.snapshot();
        // Range is in Raft indexes; WAL seq = index + 1. The first
        // retained wal seq is max(purged raft index + 2, wal floor).
        // The purge floor must be the same coverage `get_log_state`
        // reports (including the snapshot-install crash window), or
        // startup re-apply and the reader disagree on the window.
        let purged = purged_log_id_of(&self.state, &meta)?;
        let purged_floor_wal = purged.map(|l| l.index.saturating_add(2)).unwrap_or(1);
        let floor = purged_floor_wal.max(wal.first_seq());
        let from = start.saturating_add(1).max(floor);
        let to = end_exclusive
            .saturating_add(1)
            .min(wal.last_seq().saturating_add(1));
        if from >= to {
            return Ok(Vec::new());
        }
        // One span read for the whole range (one file open per
        // segment) instead of an open+seek+decode per entry, and
        // entries are sliced straight from the stored frame bytes
        // (see `raw_frame_to_entry`): this fetch runs on the leader
        // for every follower stream on every replication round, so
        // the old per-entry open + payload decode + re-encode sat
        // directly on the commit path. Anything the fast path does
        // not prove equivalent falls back to the per-entry decode
        // path below, with identical results and errors.
        let frames = wal.read_range_raw(from, to - 1).map_err(|e| {
            map_storage_err(
                e,
                openraft::ErrorSubject::LogIndex(from),
                openraft::ErrorVerb::Read,
            )
        })?;
        let mut out = Vec::with_capacity(frames.len());
        for (i, frame) in frames.iter().enumerate() {
            let seq = from + i as u64;
            match raw_frame_to_entry(frame, seq) {
                Some(entry) => out.push(entry),
                None => match wal.read_at(seq) {
                    Ok(Some(rec)) => out.push(record_to_entry(&rec)?),
                    Ok(None) => break,
                    Err(e) => {
                        return Err(map_storage_err(
                            e,
                            openraft::ErrorSubject::LogIndex(seq),
                            openraft::ErrorVerb::Read,
                        ))
                    }
                },
            }
        }
        Ok(out)
    }
}

/// Approximate length of a log entry's JSON wire form, for the
/// AppendEntries batch bound in `limited_get_log_entries`. Replaces
/// a full `serde_json::to_vec(entry)` per entry per poll (which
/// base64-encodes every payload just to measure it, then discards
/// the bytes). This is a heuristic cap, not a protocol limit: the
/// estimate only needs the right order of magnitude — `Normal`
/// payloads are base64 strings (4⌈n/3⌉ chars) inside a small
/// LogId/payload envelope, so payload length × 4/3 + a fixed
/// allowance tracks the real serialized size closely. Membership
/// entries are rare and small; measure those exactly.
fn estimated_entry_wire_len(entry: &RaftEntry) -> usize {
    const ENVELOPE: usize = 128;
    match &entry.payload {
        EntryPayload::Normal(data) => data.0.len().saturating_mul(4) / 3 + ENVELOPE,
        EntryPayload::Blank => ENVELOPE,
        EntryPayload::Membership(m) => {
            serde_json::to_vec(m).map_or(ENVELOPE, |v| v.len()) + ENVELOPE
        }
    }
}

impl RaftLogReader<TypeConfig> for RaftLogReaderImpl {
    async fn try_get_log_entries<
        RB: std::ops::RangeBounds<u64> + Clone + std::fmt::Debug + openraft::OptionalSend,
    >(
        &mut self,
        range: RB,
    ) -> std::result::Result<Vec<RaftEntry>, StorageError<u64>> {
        let start = match range.start_bound() {
            Bound::Included(&s) => s,
            Bound::Excluded(&s) => s.saturating_add(1),
            Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            Bound::Included(&e) => e.saturating_add(1),
            Bound::Excluded(&e) => e,
            Bound::Unbounded => u64::MAX,
        };
        self.fetch_range(start, end)
    }

    async fn limited_get_log_entries(
        &mut self,
        start: u64,
        end: u64,
    ) -> std::result::Result<Vec<RaftEntry>, StorageError<u64>> {
        // Bound the serialized batch (count and bytes): a newly
        // elected leader's streams start from `prev = None` and
        // would otherwise send the WHOLE log — many large insert
        // entries — as one AppendEntries RPC. That RPC's
        // serialize + transmit + follower parse/WAL-append exceeds
        // the heartbeat-bound RPC TTL under load; openraft's outer
        // timeout cancels it mid-flight, the follower's ack never
        // reaches the leader, `matched` never advances and commit
        // freezes (the visibility test measured exactly this
        // livelock: terms climbing, commit stuck, SM never
        // applying). Bounded batches let each ack land within the
        // TTL so progress accumulates entry by entry. The stream
        // advances `next_index` by the last entry returned, so a
        // short return is in-contract for `limited_*`.
        const MAX_BATCH_BYTES: usize = 256 * 1024;
        const MAX_BATCH_ENTRIES: usize = 32;
        let prof = RaftProfileTimer::new();
        // Fetch at most one batch's worth up front (the count bound
        // below): reading hundreds of WAL entries (one file open +
        // decode + re-encode per entry) only to truncate to 32
        // after measuring each serialized form wasted most of a
        // catch-up poll.
        let capped = end.min(start.saturating_add(MAX_BATCH_ENTRIES as u64));
        let mut entries = self.fetch_range(start, capped)?;
        let mut total: usize = 0;
        let mut keep = entries.len();
        for (i, entry) in entries.iter().enumerate() {
            total += estimated_entry_wire_len(entry);
            if total > MAX_BATCH_BYTES {
                // Keep at least one entry even if it alone busts
                // the byte budget: a single entry must be
                // sendable for progress to be possible at all.
                keep = i.max(1);
                break;
            }
        }
        entries.truncate(keep);
        prof.record(RAFT_PROFILE_LEADER_FETCH);
        Ok(entries)
    }
}

impl RaftLogReader<TypeConfig> for RaftLogStore {
    async fn try_get_log_entries<
        RB: std::ops::RangeBounds<u64> + Clone + std::fmt::Debug + openraft::OptionalSend,
    >(
        &mut self,
        range: RB,
    ) -> std::result::Result<Vec<RaftEntry>, StorageError<u64>> {
        let mut reader = self.reader();
        reader.try_get_log_entries(range).await
    }

    async fn limited_get_log_entries(
        &mut self,
        start: u64,
        end: u64,
    ) -> std::result::Result<Vec<RaftEntry>, StorageError<u64>> {
        let mut reader = self.reader();
        reader.limited_get_log_entries(start, end).await
    }
}

impl RaftLogStorage<TypeConfig> for RaftLogStore {
    type LogReader = RaftLogReaderImpl;

    async fn get_log_state(
        &mut self,
    ) -> std::result::Result<openraft::LogState<TypeConfig>, StorageError<u64>> {
        let meta = self.meta.snapshot();
        let last = last_log_id_of(&self.state, &meta)?;
        let purged = purged_log_id_of(&self.state, &meta)?;
        Ok(openraft::LogState {
            last_purged_log_id: purged,
            last_log_id: last.or(purged),
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.reader()
    }

    async fn save_vote(&mut self, vote: &Vote<u64>) -> std::result::Result<(), StorageError<u64>> {
        let v = *vote;
        // Off the async worker: the meta persist fsyncs, and under
        // io saturation parks in D-state — on a runtime worker that
        // starves the Raft core itself. (Issue #405: the vote no
        // longer seeds any term->leader map; frame v3 carries the
        // leader id, so a pre-vote can never poison a LogId.)
        let meta = Arc::clone(&self.meta);
        tokio::task::spawn_blocking(move || meta.update(|m| m.vote = Some(v)))
            .await
            .map_err(|e| {
                StorageError::from_io_error(
                    openraft::ErrorSubject::Vote,
                    openraft::ErrorVerb::Write,
                    std::io::Error::other(format!("meta persist task panicked: {e}")),
                )
            })?
            .map_err(|e| {
                StorageError::from_io_error(
                    openraft::ErrorSubject::Vote,
                    openraft::ErrorVerb::Write,
                    e,
                )
            })
    }

    async fn read_vote(&mut self) -> std::result::Result<Option<Vote<u64>>, StorageError<u64>> {
        Ok(self.meta.snapshot().vote)
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<u64>>,
    ) -> std::result::Result<(), StorageError<u64>> {
        // Tiered persistence (see `RaftMetaFile::note_committed`):
        // most calls are a brief in-memory update with no disk
        // work, so they return inline without a blocking-pool hop.
        // Only a due persist (every 128th call, or a clear) fsyncs,
        // and that runs on a blocking thread via `spawn_blocking`
        // so the fsync parks off the async worker; the caller
        // still awaits it before returning.
        if !self.meta.note_committed(committed) {
            return Ok(());
        }
        #[cfg(test)]
        TEST_SAVE_COMMITTED_BLOCKING_SPAWNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let meta = Arc::clone(&self.meta);
        tokio::task::spawn_blocking(move || meta.persist_committed_due())
            .await
            .map_err(|e| {
                StorageError::from_io_error(
                    openraft::ErrorSubject::Store,
                    openraft::ErrorVerb::Write,
                    std::io::Error::other(format!("meta persist task panicked: {e}")),
                )
            })?
            .map_err(|e| {
                StorageError::from_io_error(
                    openraft::ErrorSubject::Store,
                    openraft::ErrorVerb::Write,
                    e,
                )
            })
    }

    async fn read_committed(
        &mut self,
    ) -> std::result::Result<Option<LogId<u64>>, StorageError<u64>> {
        Ok(self.meta.snapshot().committed)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: openraft::storage::LogFlushed<TypeConfig>,
    ) -> std::result::Result<(), StorageError<u64>>
    where
        I: IntoIterator<Item = RaftEntry> + openraft::OptionalSend,
        I::IntoIter: openraft::OptionalSend,
    {
        let entries: Vec<RaftEntry> = entries.into_iter().collect();
        // Issue #405: no term->leader persist before the WAL write —
        // frame v3 stamps each entry's leader node id (from its
        // `LogId`, via `entry_to_record`) into the frame itself, so a
        // restarted node reconstructs identical LogIds from the WAL
        // alone and the per-append meta persist wave is gone.
        let wal = match get_wal(&self.state) {
            Ok(w) => w,
            Err(e) => {
                callback.log_io_completed(Err(std::io::Error::other(e.to_string())));
                return Err(e);
            }
        };
        let first_log_id = entries.first().map(|en| en.log_id);
        // WAL append + fsync on a blocking thread: running it inline
        // parks an async worker for the full sync duration, which
        // under load starves heartbeat/RPC timers on the shared
        // runtime and blows the heartbeat-bound AppendEntries TTL.
        let prof_total = RaftProfileTimer::new();
        let append_res = {
            let wal = Arc::clone(&wal);
            tokio::task::spawn_blocking(move || -> std::result::Result<(), Error> {
                let prof_wal = RaftProfileTimer::new();
                // Remember the pre-append tail so a failed append (e.g. an
                // fsync failure after the frames were written) can be
                // rolled back: fail-stop must never leave an unacked,
                // unsynced batch in the log where a restarted node could
                // later commit it. Entries already present before this
                // call (append_at Ok(false)) are untouched.
                let prev_last = wal.last_seq();
                let mut failure: Option<Error> = None;
                let mut appended_through: u64 = 0;
                for entry in &entries {
                    let rec = match entry_to_record(entry) {
                        Ok(r) => r,
                        Err(se) => {
                            failure = Some(Error::Io(std::io::Error::other(se.to_string())));
                            break;
                        }
                    };
                    match wal.append_at(&rec) {
                        Ok(true) => appended_through = rec.seq,
                        Ok(false) => {}
                        Err(e) => {
                            failure = Some(e);
                            break;
                        }
                    }
                }
                // Every quorum-counted entry must be fsynced before the
                // callback (and therefore any AppendEntries success or
                // commit advancement) reports it durable. Skip the
                // wait when this call appended nothing new (empty
                // append, or a replication retry whose entries are
                // all duplicates): those bytes were already fsynced
                // by the call that first appended them, and a
                // redundant sync on every retry delays the ack past
                // the heartbeat-bound RPC TTL under load, stalling
                // commit advancement.
                //
                // The wait goes through the group-commit flusher
                // (`wait_synced_through`), NOT an explicit `wal.sync()`:
                // `append_at` already notified the flusher, which
                // fsyncs off-lock, so an explicit sync here took a
                // SECOND fsync of the same bytes while holding the WAL
                // inner lock (blocking appends and replication reads
                // behind it). Waiting on the flusher's synced_seq
                // costs exactly one fsync wave, coalesces with any
                // concurrent appends' fsync, and still surfaces
                // fsync faults promptly (fail-stop, below). Under
                // `WalSync::Always` the inline sync in `append_at`
                // already covered the tail, so the wait returns at
                // once.
                prof_wal.record(RAFT_PROFILE_LOG_APPEND_WAL);
                if failure.is_none() && appended_through > 0 {
                    let prof_sync = RaftProfileTimer::new();
                    if let Err(e) = wal.wait_synced_through(appended_through) {
                        failure = Some(e);
                    }
                    prof_sync.record(RAFT_PROFILE_LOG_APPEND_SYNCWAIT);
                }
                if let Some(e) = failure {
                    if wal.last_seq() > prev_last {
                        // F4: never swallow a truncate error here. The
                        // WAL must not be left in a partially truncated
                        // state while the original error is returned as
                        // if the cleanup succeeded.
                        if let Err(te) = wal.truncate_after(prev_last) {
                            return Err(Error::Io(std::io::Error::other(format!(
                                "raft log truncate cleanup failed: {te}; original failure: {e}"
                            ))));
                        }
                    }
                    return Err(e);
                }
                Ok(())
            })
            .await
        };
        prof_total.record(RAFT_PROFILE_LOG_APPEND_TOTAL);
        let append_res = match append_res {
            Ok(r) => r,
            Err(join_err) => Err(Error::Io(std::io::Error::other(format!(
                "raft log append task panicked: {join_err}"
            )))),
        };
        match append_res {
            Ok(()) => {
                callback.log_io_completed(Ok(()));
                Ok(())
            }
            Err(e) => {
                eprintln!(
                    "esuyo-server: raft log append failed (first log_id={first_log_id:?}): {e}"
                );
                let ioe = match &e {
                    Error::Io(ioe) => std::io::Error::new(
                        ioe.kind(),
                        format!("raft log append/sync failed: {ioe}"),
                    ),
                    other => std::io::Error::other(format!("raft log append/sync failed: {other}")),
                };
                let subject = first_log_id
                    .map(openraft::ErrorSubject::Log)
                    .unwrap_or(openraft::ErrorSubject::Logs);
                let se = StorageError::from_io_error(subject, openraft::ErrorVerb::Write, ioe);
                callback.log_io_completed(Err(std::io::Error::other(se.to_string())));
                Err(se)
            }
        }
    }

    async fn truncate(&mut self, log_id: LogId<u64>) -> std::result::Result<(), StorageError<u64>> {
        let wal = get_wal(&self.state)?;
        // Already-purged region: nothing retained to truncate.
        if let Some(w) = self.state.wal() {
            if log_id.index + 1 < w.first_seq() {
                return Ok(());
            }
        }
        // Keep raft indexes < log_id.index == wal seqs <= log_id.index
        // (wal seq = raft index + 1), i.e. truncate_after(log_id.index)
        // in wal-seq terms; log_id.index == 0 clears the whole log.
        // Blocking WAL fs work runs on a blocking thread: running it
        // inline parks an async worker (the Raft core task) for the
        // full unlink/fsync duration.
        let joined = tokio::task::spawn_blocking(move || wal.truncate_after(log_id.index)).await;
        match joined {
            Ok(r) => r.map_err(|e| {
                map_storage_err(
                    e,
                    openraft::ErrorSubject::Log(log_id),
                    openraft::ErrorVerb::Delete,
                )
            }),
            Err(e) => Err(map_storage_err(
                Error::Io(std::io::Error::other(format!("truncate task failed: {e}"))),
                openraft::ErrorSubject::Log(log_id),
                openraft::ErrorVerb::Delete,
            )),
        }
    }

    async fn purge(&mut self, log_id: LogId<u64>) -> std::result::Result<(), StorageError<u64>> {
        // Blocked applied_seq clamp (design §5.2): never purge at or
        // past the earliest seq of a still-open TX — restart replay
        // must rebuild the tx registry from the log. Snapshot-gated
        // purge targets are normally `<= applied` (already blocked),
        // so this is defensive: refuse (pretend success; a later
        // purge after the tx resolves reclaims the space).
        let blocked = self.state.blocked_before_seq();
        if blocked > 0 && log_id.index.saturating_add(1) >= blocked {
            return Ok(());
        }
        let wal = get_wal(&self.state)?;
        // Phase 7f: persist the purged marker BEFORE compacting the
        // WAL. The old order (compact, then persist) had a crash
        // window: a kill between the two left meta.purged behind the
        // WAL floor, and the restarted node failed startup with
        // "expected log entries [purged+1, last], got [None, None)"
        // (observed on a reused repro dir: purge to 391 compacted,
        // kill landed before meta.purged=391 persisted, restart read
        // meta.purged=327 against a WAL floored at 393). Meta ahead
        // of the WAL is the safe direction: the records are still
        // there on restart and a later purge reclaims them.
        //
        // The applied watermark must be durable BEFORE the entries
        // it covers are destroyed, for the same reason: the
        // persisted `.repl_state` applied_seq otherwise lags the
        // in-memory value for a whole stable term (it is only
        // fsynced opportunistically), and a SIGKILLed node would
        // restart reporting an applied index below the purge
        // point. Openraft then tries to re-apply
        // `(applied, committed]` from a WAL whose floor has moved
        // past those entries and fail-stops startup with
        // "Failed to get log entries, expected index: [N, N+64),
        // got [None, None)" — permanently, on every relaunch.
        // The purge target is snapshot-gated by Openraft
        // (purge_upto <= snapshot_last_log_id <= applied), and the
        // startup-cleanup caller purges to `applied_state`, so
        // persisting at least the target watermark never claims
        // entries the state machine does not hold; the clamp in
        // `applied_state` covers state already damaged this way.
        // Blocking side effects (state fsync, tree sync, meta
        // fsync, WAL compaction unlinks) on a blocking thread, in
        // that order: inline they park the Raft core's async
        // worker for the full fsync duration.
        let state = Arc::clone(&self.state);
        let meta = Arc::clone(&self.meta);
        let joined = tokio::task::spawn_blocking(move || {
            state
                .set_applied_persisted(log_id.index.saturating_add(1))
                .map_err(|e| {
                    map_storage_err(
                        e,
                        openraft::ErrorSubject::Log(log_id),
                        openraft::ErrorVerb::Write,
                    )
                })?;
            // Purge raft indexes <= log_id.index == wal seqs <= index+1:
            // compact_before deletes wal seqs < index+2. #234: the
            // snapshot gate alone does not prove the local column
            // files are power-loss durable (the snapshot copy reads
            // page-cache bytes; a power loss can still lose the
            // column tail while the WAL is already purged). Sync
            // the data tree and certify up to the purge target
            // first, then clamp the deletion to
            // `retention_floor_cap` like every other path.
            // No sidecar refresh here (see
            // `sync_tree_and_mark_synced_to`): creating
            // `.checksums` files only on this node would break
            // the byte-identical-tree invariant snapshot-installed
            // followers are compared against.
            //
            // #400: the sync must also come BEFORE the purged
            // marker is recorded. That marker is the coverage
            // `applied_state` clamps the reported applied index UP
            // to, trusting it as proof entries survived; recording
            // it before the sync certifies the target would let a
            // crash+power-loss in between skip re-delivery of
            // entries whose column tail never reached disk. A
            // failed sync therefore pretends success without
            // recording coverage or compacting (a later purge
            // retries; the WAL records stay for re-delivery, and
            // the meanwhile-persisted applied watermark above the
            // old synced floor is clamped back down at startup by
            // `applied_state`). The marker still precedes the
            // compaction below, preserving the marker-ahead-of-WAL
            // crash window the phase-7f comment above requires.
            if !state.sync_tree_and_mark_synced_to(log_id.index.saturating_add(1)) {
                return Ok(());
            }
            let lid = log_id;
            meta.update(|m| m.purged = Some(lid)).map_err(|e| {
                StorageError::from_io_error(
                    openraft::ErrorSubject::Log(log_id),
                    openraft::ErrorVerb::Write,
                    e,
                )
            })?;
            let before = log_id
                .index
                .saturating_add(2)
                .min(state.retention_floor_cap());
            wal.compact_before(before).map_err(|e| {
                map_storage_err(
                    e,
                    openraft::ErrorSubject::Log(log_id),
                    openraft::ErrorVerb::Delete,
                )
            })
        })
        .await;
        match joined {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(e),
            Err(e) => Err(map_storage_err(
                Error::Io(std::io::Error::other(format!("purge task failed: {e}"))),
                openraft::ErrorSubject::Log(log_id),
                openraft::ErrorVerb::Delete,
            )),
        }
    }
}

// ---------------------------------------------------------------------
// State machine
// ---------------------------------------------------------------------

/// Snapshot data on disk (snap1): the package file streamed by
/// `package_snapshot_file`. Cloning is an `Arc` clone; the file is
/// unlinked when the last handle drops (snapshot cache replaced,
/// replication task finished, install finished). This replaces the
/// whole-database `Vec<u8>` snapshot data: memory is bounded by the
/// chunk size, never by the data set (see
/// the RAFT-SNAPSHOT-STREAMING design notes).
#[derive(Debug, Clone)]
pub struct FileSnapshotData {
    inner: Arc<FileSnapshotFile>,
}

#[derive(Debug)]
struct FileSnapshotFile {
    path: PathBuf,
    len: u64,
    /// RAII cleanup (#281): transient packages (leader-built in this
    /// process, follower-received) are unlinked when the last handle
    /// drops. A persisted package loaded from disk after a restart
    /// must survive handle drops (it is the on-disk snapshot the
    /// startup sweep deliberately kept), so its handle opts out;
    /// superseded persisted packages are removed by the next
    /// startup sweep instead.
    delete_on_drop: bool,
}

impl Drop for FileSnapshotFile {
    fn drop(&mut self) {
        if self.delete_on_drop {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

impl FileSnapshotData {
    /// Take ownership of an existing package file (leader-built).
    fn from_file(path: PathBuf, len: u64) -> Self {
        FileSnapshotData {
            inner: Arc::new(FileSnapshotFile {
                path,
                len,
                delete_on_drop: true,
            }),
        }
    }

    /// Handle for a persisted on-disk package (#281): dropping it
    /// never unlinks the file (see `delete_on_drop`).
    fn from_persisted_file(path: PathBuf, len: u64) -> Self {
        FileSnapshotData {
            inner: Arc::new(FileSnapshotFile {
                path,
                len,
                delete_on_drop: false,
            }),
        }
    }

    /// Create a fresh empty receive file for an incoming snapshot
    /// (follower side, `begin_receiving_snapshot`).
    fn new_recv(root: Option<&Path>) -> Result<Self> {
        let nonce = net::random_nonce().map_err(|e| {
            Error::Io(std::io::Error::other(format!(
                "snapshot receive nonce: {e}"
            )))
        })?;
        let dir = match root {
            Some(r) => r.join(".snapshots"),
            None => std::env::temp_dir(),
        };
        std::fs::create_dir_all(&dir)?;
        let path = dir.join(format!(
            "recv-{}-{}.pkg",
            std::process::id(),
            hex_suffix(&nonce)
        ));
        std::fs::File::create(&path)?;
        Ok(FileSnapshotData::from_file(path, 0))
    }

    pub fn path(&self) -> &Path {
        &self.inner.path
    }

    pub fn len(&self) -> u64 {
        self.inner.len
    }

    pub fn is_empty(&self) -> bool {
        self.inner.len == 0
    }

    fn set_len(&mut self, len: u64) {
        // At receive time this handle is unique (no clone has been
        // handed out yet), so mutate in place. If that ever stops
        // being true, leak the old handle rather than letting its
        // Drop unlink the live package file.
        if let Some(inner) = Arc::get_mut(&mut self.inner) {
            inner.len = len;
        } else {
            let path = self.inner.path.clone();
            let delete_on_drop = self.inner.delete_on_drop;
            let old = std::mem::replace(
                &mut self.inner,
                Arc::new(FileSnapshotFile {
                    path,
                    len,
                    delete_on_drop,
                }),
            );
            std::mem::forget(old);
        }
    }
}

/// Snapshot transfer chunk size in bytes: Openraft's
/// `snapshot_max_chunk_size` (fed from `ESUYO_SNAPSHOT_CHUNK_BYTES` at
/// node start) wins when the replication layer supplies one; otherwise
/// the env var / default applies. Clamped to [64 KiB, 32 MiB] so one
/// chunk is always a small, bounded allocation and always fits a
/// secure frame with room to spare.
///
/// Default 512 KiB (#266): a 4 MiB chunk needs ≥2 s on a 2 MB/s link
/// (≥20 s at 200 KB/s), during which no control traffic can pass on
/// that session and the follower's election timer expires. 512 KiB
/// bounds one chunk to ~0.25 s at 2 MB/s while heartbeats run on
/// their own connection (see `send_snapshot_stream`); the chunk RPC
/// deadline stays the 120 s install TTL, progress-based per slice.
fn snapshot_chunk_bytes() -> usize {
    let raw = std::env::var("ESUYO_SNAPSHOT_CHUNK_BYTES")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .unwrap_or(512 * 1024);
    raw.clamp(64 * 1024, 32 * 1024 * 1024)
}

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
fn append_entries_too_large_hint(entries: usize, payload_len: usize, bound: usize) -> Option<u64> {
    if payload_len <= bound || entries <= 1 {
        return None;
    }
    let hint = (entries as u64).saturating_mul(bound as u64) / payload_len.max(1) as u64;
    Some(hint.clamp(1, entries as u64 - 1))
}

/// `install_snapshot_timeout` in ms (snap1): covers one chunk RPC and,
/// for the final chunk, package validation + the follower's root-swap
/// install. Default 120 s (`ESUYO_INSTALL_SNAPSHOT_TIMEOUT_MS`,
/// clamped 1 s..600 s). The previous Openraft default of 200 ms was
/// shorter than most real installs and caused drop/resend loops.
fn install_snapshot_timeout_ms() -> u64 {
    let raw = std::env::var("ESUYO_INSTALL_SNAPSHOT_TIMEOUT_MS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(120_000);
    raw.clamp(1_000, 600_000)
}

/// Bound for one Raft snapshot build's settle/barrier waits (#101):
/// the Raft core awaits `build_snapshot`, so an unbounded settle
/// wedges the core (no dial, no campaign, no heartbeat) behind one
/// stalled background seal/vacuum job. On expiry the build fails and
/// Openraft retries it; the locked settle still never proceeds
/// unsettled. Default 120 s (`ESUYO_RAFT_SNAPSHOT_SETTLE_MS`,
/// clamped 1 s..600 s) — wide headroom over a multi-GiB seal build.
fn raft_snapshot_settle_bound() -> Duration {
    let raw = std::env::var("ESUYO_RAFT_SNAPSHOT_SETTLE_MS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(120_000);
    Duration::from_millis(raw.clamp(1_000, 600_000))
}

/// Total bound for the #433 background settle at `RaftRuntime`
/// shutdown (tier mover stop + bg-seal/vacuum settle + detached
/// checkpoint wait share ONE deadline). Default 120 s
/// (`ESUYO_RAFT_SHUTDOWN_SETTLE_MS`, clamped 1 s..600 s) — the same
/// order as the snapshot settle bound: wide headroom over a seal
/// build, yet shutdown can never hang forever behind a stalled
/// background job. On expiry `shutdown` fails LOUDLY (panic from the
/// public entry point, see there), never silent success.
fn raft_shutdown_settle_bound() -> Duration {
    let raw = std::env::var("ESUYO_RAFT_SHUTDOWN_SETTLE_MS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(120_000);
    Duration::from_millis(raw.clamp(1_000, 600_000))
}

/// #433 shutdown settle (blocking; run via `spawn_blocking`): stop
/// the tier mover, unregister this root from the vacuum sweep,
/// settle bg-seal then bg-vacuum jobs for `root`, wait out the
/// detached throttled-checkpoint worker, and re-check the bg
/// settles — all against one shared `deadline`. Returns `Err`
/// naming every phase that did not quiesce; the caller must not
/// treat that as success.
fn settle_shutdown_bg_work(
    root: &Option<std::path::PathBuf>,
    tier_registry: &Option<Arc<crate::tiering::TierRegistry>>,
    state: &ReplState,
    deadline: std::time::Instant,
) -> std::result::Result<(), String> {
    let remaining = || deadline.saturating_duration_since(std::time::Instant::now());
    let mut failures: Vec<String> = Vec::new();
    // Tier mover first: signal stop before settling anything else so
    // no new MOVE pass can start file work mid-settle. A pass in
    // flight finishes its current MOVE, then the thread exits.
    if let Some(tiers) = tier_registry {
        if !tiers.stop_mover_bounded(remaining()) {
            failures.push("tier mover thread still running".to_string());
        }
    }
    if let Some(root) = root {
        // No new vacuum jobs from the periodic sweep after this.
        crate::bg_vacuum::unregister_engine_for_root(root);
        if !crate::bg_seal::wait_all_settled_bounded(root, remaining()) {
            failures.push(format!(
                "bg-seal jobs unsettled for root {}",
                root.display()
            ));
        }
        if !crate::bg_vacuum::wait_all_settled_bounded(root, remaining()) {
            failures.push(format!(
                "bg-vacuum jobs unsettled for root {}",
                root.display()
            ));
        }
        // Detached `esuyo-checkpoint` worker (spawned from apply):
        // writes partition checksums + fsyncs the root; it is not
        // tracked by ApplyTracker and can outlive its apply.
        while state.checkpoint_in_flight() && std::time::Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(10).min(remaining()));
        }
        if state.checkpoint_in_flight() {
            failures.push("detached throttled checkpoint still running".to_string());
        }
        // Final re-check: the bounded waits re-gather signals, so a
        // job scheduled during the settle is included; with the
        // mover stopped and the sweep unregistered, nothing of this
        // incarnation can schedule more bg work now.
        if failures.is_empty()
            && (!crate::bg_seal::wait_all_settled_bounded(root, remaining())
                || !crate::bg_vacuum::wait_all_settled_bounded(root, remaining()))
        {
            failures.push(format!(
                "bg work still pending for root {} at final settle check",
                root.display()
            ));
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "root {} NOT quiescent after bounded shutdown settle; pending: {} \
             — do not reopen this root in-process; stop at the process boundary",
            root.as_ref()
                .map(|r| r.display().to_string())
                .unwrap_or_else(|| "<no-root>".to_string()),
            failures.join("; ")
        ))
    }
}

type SnapshotCache = Arc<RwLock<Option<Snapshot<TypeConfig>>>>;

/// Single-flight snapshot build (#281): one in-flight build cell
/// shared by every caller (policy/admin builds through
/// `SnapshotBuilderImpl::build_snapshot` and on-demand builds from
/// `get_current_snapshot`). The leader caller spawns the build as a
/// detached task that fills the cell; every waiter (including later
/// followers demanding a snapshot) awaits the same cell and gets the
/// same `Snapshot`. The slot is cleared when the build finishes, so
/// the next demand after a failure starts a fresh build instead of
/// re-reading a stale failure.
type SnapshotBuildResult = std::result::Result<Snapshot<TypeConfig>, String>;

/// Shared single-flight result cell (#281): the detached leader
/// task fills it exactly once; every waiter awaits the same value.
struct SnapshotBuildCell {
    result: Mutex<Option<SnapshotBuildResult>>,
    ready: tokio::sync::Notify,
}

impl SnapshotBuildCell {
    fn new() -> Self {
        SnapshotBuildCell {
            result: Mutex::new(None),
            ready: tokio::sync::Notify::new(),
        }
    }

    fn set(&self, value: SnapshotBuildResult) {
        let mut slot = match self.result.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        if slot.is_none() {
            *slot = Some(value);
        }
        drop(slot);
        self.ready.notify_waiters();
    }

    async fn wait(&self) -> SnapshotBuildResult {
        loop {
            {
                let slot = match self.result.lock() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                if let Some(value) = slot.as_ref() {
                    return value.clone();
                }
            }
            let notified = self.ready.notified();
            tokio::pin!(notified);
            if notified.as_mut().enable() {
                continue;
            }
            {
                let slot = match self.result.lock() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                if let Some(value) = slot.as_ref() {
                    return value.clone();
                }
            }
            notified.await;
        }
    }
}

type SnapshotBuildFlightCell = Arc<SnapshotBuildCell>;
type SnapshotBuildFlight = Arc<Mutex<Option<SnapshotBuildFlightCell>>>;

fn new_snapshot_build_flight() -> SnapshotBuildFlight {
    Arc::new(Mutex::new(None))
}

/// Backoff after a failed on-demand snapshot build (#281): 1 s
/// doubling per consecutive failure, capped at 30 s. `attempt` is
/// the 1-based count of failures so far in this demand episode.
fn snapshot_build_retry_backoff(attempt: u32) -> Duration {
    let shift = attempt.saturating_sub(1).min(5);
    Duration::from_secs(1u64 << shift).min(Duration::from_secs(30))
}

/// In-flight state-machine work tracker (#414 drain): every
/// `RaftSM::apply` / `install_snapshot` call and every snapshot
/// build holds a guard from entry to exit, including a twin guard
/// owned by the `spawn_blocking` closure that runs the synchronous
/// column-store work (overlap verification pins snapshot mmaps
/// there; snapshot builds pin and stream the same files). The
/// twin matters: aborting the awaiting future on core shutdown
/// drops the async guard, but the detached blocking closure keeps
/// counting until its file work actually finishes.
/// `RaftRuntime::shutdown` waits for the count to reach zero
/// before returning, so no previous engine incarnation can still
/// be reading or writing the root files when the next incarnation
/// opens them and its startup heal cuts columns in place.
/// `openraft`'s `raft.shutdown()` stops the core but does not join
/// a blocking apply already dispatched, nor a detached build task,
/// and its SM worker can still dispatch queued batches after the
/// core stops. The tracker therefore CLOSES at shutdown entry
/// (`close`): `begin` is atomic with the count under one mutex, so
/// once closed no new guarded work can start — queued applies
/// refuse at entry instead of touching files — and `wait_drained`
/// then only has to outlast work that began before the close.
#[derive(Debug, Default)]
pub(crate) struct ApplyTracker {
    state: std::sync::Mutex<ApplyTrackerState>,
    empty: tokio::sync::Notify,
    /// Guards dropped (completed applies/builds/installs, async
    /// and blocking twins counted separately) — the drain tests
    /// and the #414 count-after-shutdown probe read it.
    finished: AtomicU64,
}

#[derive(Debug, Default)]
struct ApplyTrackerState {
    active: u64,
    closed: bool,
}

pub(crate) struct ApplyInFlightGuard {
    tracker: Arc<ApplyTracker>,
}

impl ApplyTracker {
    /// Begin one unit of guarded work, or `None` once shutdown has
    /// closed the tracker (callers must refuse WITHOUT touching
    /// data files). Atomic with `close` under the state mutex: no
    /// begin can slip between close and the drain wait.
    fn begin(self: &Arc<Self>) -> Option<ApplyInFlightGuard> {
        let mut g = crate::lock(&self.state);
        if g.closed {
            return None;
        }
        g.active += 1;
        Some(ApplyInFlightGuard {
            tracker: Arc::clone(self),
        })
    }

    /// Refuse all future begins (idempotent). Called first by
    /// `RaftRuntime::shutdown`.
    fn close(&self) {
        crate::lock(&self.state).closed = true;
    }

    #[allow(dead_code)] // read by the drain tests
    fn is_closed(&self) -> bool {
        crate::lock(&self.state).closed
    }

    fn active_count(&self) -> u64 {
        crate::lock(&self.state).active
    }

    fn finished_count(&self) -> u64 {
        self.finished.load(Ordering::SeqCst)
    }

    async fn wait_drained(&self) {
        loop {
            if self.active_count() == 0 {
                return;
            }
            // Register before re-checking so a concurrent drop to
            // zero cannot miss the notification.
            let notified = self.empty.notified();
            tokio::pin!(notified);
            let _ = notified.as_mut().enable();
            if self.active_count() == 0 {
                return;
            }
            notified.await;
        }
    }
}

impl Drop for ApplyInFlightGuard {
    fn drop(&mut self) {
        self.tracker.finished.fetch_add(1, Ordering::SeqCst);
        let now_zero = {
            let mut g = crate::lock(&self.tracker.state);
            g.active -= 1;
            g.active == 0
        };
        if now_zero {
            self.tracker.empty.notify_waiters();
        }
    }
}

pub struct RaftSM {
    engine: Arc<crate::Engine>,
    state: Arc<ReplState>,
    meta: Arc<RaftMetaFile>,
    faults: Arc<FaultControl>,
    cache: SnapshotCache,
    /// Shared snapshot-settle cooldown (#101 round 2, review F3):
    /// after a build fails on the settle bound, the next builds are
    /// refused instantly (no barrier/write-lock acquisition at all)
    /// until the cooldown expires, so repeated retries cannot starve
    /// client writes behind a permanently unsettled seal.
    snapshot_settle_cooldown: Arc<Mutex<SnapshotSettleCooldown>>,
    /// Follower-demand flag (#265): set by the watcher while this
    /// node is leader and some peer's matched index is behind the
    /// snapshot/purged coverage (that peer can only be healed by a
    /// snapshot install). While set, the snapshot builder retries a
    /// failed settle on a ≤5 s-stepped schedule instead of sleeping
    /// out the full exponential cooldown inside the build, so a
    /// follower is installed within seconds of the seal settling.
    /// Policy-triggered builds (no peer waiting) keep the long
    /// backoff. Written only by the watcher; read by builders.
    snapshot_demand: Arc<AtomicBool>,
    /// Single-flight build slot (#281), shared with every
    /// `SnapshotBuilderImpl` this SM hands out.
    build_flight: SnapshotBuildFlight,
    /// #304 cluster identity tag (see `cluster_tag_for_secret`):
    /// stamped into built package manifests and required by the
    /// persisted-package fast path. Set once at node start from
    /// the configured cluster secret; `None` when no secret mode.
    cluster_tag: Option<String>,
    /// #414 drain tracker, shared with the runtime (see
    /// [`ApplyTracker`]): `RaftRuntime::shutdown` clones this Arc
    /// and waits on it after the core stops.
    apply_tracker: Arc<ApplyTracker>,
}

#[derive(Debug, Default)]
struct SnapshotSettleCooldown {
    until: Option<Instant>,
    consecutive_failures: u32,
    last_skip_logged: Option<Instant>,
}

/// Backoff after a settle-bound snapshot-build failure: the settle
/// bound itself for the first failure, doubling per consecutive
/// failure, capped at 600 s.
fn snapshot_settle_cooldown_duration(bound: Duration, consecutive_failures: u32) -> Duration {
    let exp = consecutive_failures.saturating_sub(1).min(4);
    let factor = 1u32 << exp;
    bound
        .checked_mul(factor)
        .unwrap_or(Duration::from_secs(600))
        .min(Duration::from_secs(600))
        .max(bound.min(Duration::from_secs(600)))
}

/// Retry step while a follower waits for a snapshot (#265): the
/// builder re-checks the settle at most this long after a failure
/// when a peer is behind the snapshot coverage, instead of sleeping
/// out the full (up to 600 s) exponential cooldown. The authoritative
/// locked settle still gates every attempt — a short step only
/// re-attempts sooner, it never captures unsettled state.
const SETTLE_COOLDOWN_RETRY_STEP: Duration = Duration::from_secs(5);

/// True when the remaining settle cooldown exceeds one retry step
/// and a follower is waiting: the builder should stop sleeping and
/// retry the build now (the attempt itself re-checks the settle
/// authoritatively; if the seal is still unsettled it fails again
/// lock-free and re-arms).
fn settle_cooldown_retry_now(remaining: Duration, follower_waiting: bool) -> bool {
    follower_waiting && remaining > SETTLE_COOLDOWN_RETRY_STEP
}

/// Follower-demand predicate for the watcher (#265): this node is
/// leader and some peer's matched index (WAL-seq space) is behind
/// `coverage_seq` — the snapshot/purged watermark — so that peer's
/// WAL is gone and only a snapshot install can heal it.
fn snapshot_demand_needed(is_leader: bool, peers: &[(u64, u64)], coverage_seq: u64) -> bool {
    is_leader && coverage_seq > 0 && peers.iter().any(|(_, matched)| *matched < coverage_seq)
}

impl RaftSM {
    pub(crate) fn new(
        engine: Arc<crate::Engine>,
        state: Arc<ReplState>,
        meta: Arc<RaftMetaFile>,
        faults: Arc<FaultControl>,
    ) -> Self {
        RaftSM {
            engine,
            state,
            meta,
            faults,
            cache: Arc::new(RwLock::new(None)),
            snapshot_settle_cooldown: Arc::new(Mutex::new(SnapshotSettleCooldown::default())),
            snapshot_demand: Arc::new(AtomicBool::new(false)),
            build_flight: new_snapshot_build_flight(),
            cluster_tag: None,
            apply_tracker: Arc::new(ApplyTracker::default()),
        }
    }

    /// The shared #414 drain tracker (cloned into the runtime at
    /// node start; see [`ApplyTracker`]).
    fn apply_tracker(&self) -> Arc<ApplyTracker> {
        Arc::clone(&self.apply_tracker)
    }

    /// #304: install the cluster identity tag derived from the
    /// configured cluster secret (called once at node start).
    fn set_cluster_tag(&mut self, tag: Option<String>) {
        self.cluster_tag = tag;
    }

    /// The shared follower-demand flag (see the field): the runtime
    /// clones this Arc so the watcher can set it for builders.
    fn snapshot_demand_flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.snapshot_demand)
    }

    fn cache_write(&self, snap: Snapshot<TypeConfig>) {
        match self.cache.write() {
            Ok(mut g) => *g = Some(snap),
            Err(p) => *p.into_inner() = Some(snap),
        }
    }
}

impl RaftStateMachine<TypeConfig> for RaftSM {
    type SnapshotBuilder = SnapshotBuilderImpl;

    async fn applied_state(
        &mut self,
    ) -> std::result::Result<
        (Option<LogId<u64>>, StoredMembership<u64, BasicNode>),
        StorageError<u64>,
    > {
        let meta = self.meta.snapshot();
        // #400: never report more than the data-synced watermark.
        // `applied_seq` is persisted whenever role, term or leader
        // address changes (`set_role`/`set_term`/`set_leader_addr`
        // in the runtime loop) with no data sync, so the pair can
        // claim applied entries whose column writes exist only in
        // the page cache. A power loss drops that unsynced tail
        // while `.repl_state` still claims them applied; reporting
        // them here would make Openraft skip re-delivery forever
        // and the acknowledged rows vanish (review-heal-proof-371
        // experiment C). Clamp the reported position to
        // `min(applied, synced)`, raised only to purge/snapshot
        // coverage below — coverage is recorded solely after the
        // snapshot/purge syncs certify it (see `purge`), so it is
        // proven durable even when the synced watermark lags.
        // Entries between the clamped report and the committed
        // index are re-delivered by Openraft and re-land
        // positionally (`is_on_disk` uses the synced replay floor).
        // #397 Step 2a remainder (§5.2 step 6): the startup-derived
        // manifest floor (`certified_floor`, computed in
        // `load_replay_scope` from the live partitions' fsynced
        // manifest renames) is the same kind of proof as `synced`
        // and covers the window where certification landed but
        // `mark_synced_to` did not. `max` keeps the watermark path
        // byte-identical whenever it is ahead; the derived floor
        // is reset by every wholesale tree replacement, so it can
        // never name the discarded tree's positions.
        let synced = self
            .state
            .persisted_synced_seq()
            .max(self.state.certified_floor());
        let coverage_seq = purged_log_id_of(&self.state, &meta)?
            .map(|l| l.index.saturating_add(1))
            .unwrap_or(0);
        let applied = self.state.applied_seq();
        let proven = applied.min(synced).max(coverage_seq);
        if proven < applied {
            self.state.rewind_applied_in_memory(proven);
        }
        let applied = proven;
        // Purge/snapshot coverage: every entry at or below it is
        // provably reflected in the state machine (see
        // `purged_log_id_of`). The persisted `applied_seq` in
        // `.repl_state` is only fsynced opportunistically and can
        // lag far behind the true applied index across a SIGKILL,
        // while compaction has already removed the WAL entries
        // between the stale value and the coverage. Reporting the
        // stale index would make Openraft re-apply purged-away
        // entries at startup and fail-stop ("Failed to get log
        // entries ... got [None, None)"). Clamp up to the coverage
        // and raise the in-memory watermark to match; claiming
        // coverage is safe precisely because purge is
        // snapshot-gated and snapshots are built/installed only
        // from flushed column files.
        let coverage = purged_log_id_of(&self.state, &meta)?;
        // `applied` is a WAL seq; the raft index is one less.
        let mut last_applied = if applied == 0 {
            None
        } else {
            let raft_index = applied - 1;
            // Prefer a persisted whole LogId (snapshot/purged) when it
            // covers exactly this index: it carries the true leader
            // node id even if the WAL record itself was purged.
            if let Some(l) = coverage.filter(|l| l.index == raft_index) {
                Some(l)
            } else if let Some(l) = meta.snapshot.filter(|l| l.index == raft_index) {
                Some(l)
            } else if let Some(l) = meta.purged.filter(|l| l.index == raft_index) {
                Some(l)
            } else if let Some((term, leader)) =
                self.state.wal().and_then(|w| w.term_leader_at(applied))
            {
                Some(make_log_id(term, leader, raft_index))
            } else {
                // No frame at `applied` and no persisted LogId at this
                // index: never invent a leader (#405). Fall back to
                // purge coverage (clamped in below) or `None` —
                // openraft then re-delivers from a truthful point.
                coverage
            }
        };
        if let Some(cov) = coverage {
            if last_applied.map(|l| l.index < cov.index).unwrap_or(true) {
                let _ = self.state.set_applied(cov.index.saturating_add(1));
                last_applied = Some(cov);
            }
        }
        let applied_for_scan = last_applied.map(|l| l.index.saturating_add(1)).unwrap_or(0);
        let membership = scan_membership(&self.state, &meta, applied_for_scan);
        Ok((last_applied, membership))
    }

    async fn apply<I>(&mut self, entries: I) -> std::result::Result<Vec<u64>, StorageError<u64>>
    where
        I: IntoIterator<Item = RaftEntry> + openraft::OptionalSend,
        I::IntoIter: openraft::OptionalSend,
    {
        // #414 drain: counted from entry (fault pause included) to
        // exit, so `RaftRuntime::shutdown` cannot return while this
        // apply — in particular its blocking closure below — is
        // still touching the root files. Both guards are taken
        // atomically at entry: once shutdown closes the tracker no
        // queued batch may begin file work at all (it refuses here).
        let Some(_drain_guard) = self.apply_tracker.begin() else {
            return Err(io_subject(
                openraft::ErrorSubject::StateMachine,
                openraft::ErrorVerb::Write,
                "#414: raft shutdown in progress; apply refused without touching data files"
                    .to_string(),
            ));
        };
        let Some(blocking_drain_guard) = self.apply_tracker.begin() else {
            return Err(io_subject(
                openraft::ErrorSubject::StateMachine,
                openraft::ErrorVerb::Write,
                "#414: raft shutdown in progress; apply refused without touching data files"
                    .to_string(),
            ));
        };
        // Fault-injection apply pause (tests only effect: blocks this
        // dedicated SM worker task, never the Raft core).
        while self.faults.apply_paused() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // One blocking task for the whole apply batch: column-store
        // apply is synchronous (file appends, fsyncs, publish locks),
        // so it runs on a blocking thread instead of parking an async
        // worker, mirroring install_snapshot — but per entry it used
        // to spawn a task AND deep-clone the decoded record (every
        // column vector of a coalesced Batch) just to move it across.
        // Entries now move into a single closure in order; awaiting
        // the join preserves entry order and the
        // commit-before-apply reply semantics, and a failure stops
        // the batch at the same entry the per-entry loop stopped at
        // (prior entries are still noted below, in the same order).
        let entries: Vec<RaftEntry> = entries.into_iter().collect();
        let log_ids: Vec<LogId<u64>> = entries.iter().map(|e| e.log_id).collect();
        let memberships: Vec<Option<Membership<u64, BasicNode>>> = entries
            .iter()
            .map(|e| match &e.payload {
                EntryPayload::Membership(m) => Some(m.clone()),
                _ => None,
            })
            .collect();
        let mut responses = Vec::new();
        if !entries.is_empty() {
            let engine = Arc::clone(&self.engine);
            // Timer inside the blocking closure: measures pure apply
            // work, not spawn_blocking queue delay (which is part of
            // bridge reply wait, already accounted there).
            // #414 cancel-safe twin guard (taken at entry above):
            // if the SM future is dropped by a core shutdown abort,
            // the async guard dies with it but this one keeps
            // counting until the detached blocking apply actually
            // finishes — the exact overlap-verification SIGBUS shape.
            let joined = tokio::task::spawn_blocking(move || {
                let _blocking_drain_guard = blocking_drain_guard;
                let mut outcomes: Vec<std::result::Result<u64, StorageError<u64>>> =
                    Vec::with_capacity(entries.len());
                for entry in &entries {
                    let log_id = entry.log_id;
                    let rec = match entry_to_record(entry) {
                        Ok(r) => r,
                        Err(se) => {
                            outcomes.push(Err(se));
                            break;
                        }
                    };
                    let prof_apply = RaftProfileTimer::new();
                    let res = engine.apply_log_record(&rec);
                    prof_apply.record(RAFT_PROFILE_SM_APPLY);
                    match res {
                        Ok(()) => outcomes.push(Ok(rec.seq)),
                        Err(e) => {
                            outcomes.push(Err(map_storage_err(
                                e,
                                openraft::ErrorSubject::Apply(log_id),
                                openraft::ErrorVerb::Write,
                            )));
                            break;
                        }
                    }
                }
                outcomes
            })
            .await;
            let outcomes = match joined {
                Ok(o) => o,
                Err(join_err) => {
                    let log_id = log_ids[0];
                    eprintln!(
                        "esuyo-server: raft sm apply task panicked at {log_id:?}: {join_err}"
                    );
                    return Err(map_storage_err(
                        Error::Io(std::io::Error::other(format!(
                            "raft sm apply task panicked: {join_err}"
                        ))),
                        openraft::ErrorSubject::Apply(log_id),
                        openraft::ErrorVerb::Write,
                    ));
                }
            };
            for (i, outcome) in outcomes.into_iter().enumerate() {
                let seq = match outcome {
                    Ok(s) => s,
                    Err(e) => {
                        eprintln!(
                            "esuyo-server: raft sm apply failed at {:?}: {e}",
                            log_ids[i]
                        );
                        return Err(e);
                    }
                };
                let log_id = log_ids[i];
                let _ = self.state.note_write(seq);
                if let Some(m) = &memberships[i] {
                    let sm = StoredMembership::new(Some(log_id), m.clone());
                    self.meta
                        .update(|meta| meta.membership = Some(sm))
                        .map_err(|e| {
                            StorageError::from_io_error(
                                openraft::ErrorSubject::Apply(log_id),
                                openraft::ErrorVerb::Write,
                                e,
                            )
                        })?;
                }
                responses.push(log_id.index);
            }
        }
        if self.faults.take_fail_next_apply() {
            return Err(io_subject(
                openraft::ErrorSubject::StateMachine,
                openraft::ErrorVerb::Write,
                "injected apply failure (fail_next_apply)".to_string(),
            ));
        }
        Ok(responses)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        SnapshotBuilderImpl {
            engine: Arc::clone(&self.engine),
            state: Arc::clone(&self.state),
            meta: Arc::clone(&self.meta),
            cache: Arc::clone(&self.cache),
            snapshot_settle_cooldown: Arc::clone(&self.snapshot_settle_cooldown),
            snapshot_demand: Arc::clone(&self.snapshot_demand),
            faults: Arc::clone(&self.faults),
            build_flight: Arc::clone(&self.build_flight),
            cluster_tag: self.cluster_tag.clone(),
            apply_tracker: Arc::clone(&self.apply_tracker),
        }
    }

    async fn begin_receiving_snapshot(
        &mut self,
    ) -> std::result::Result<Box<FileSnapshotData>, StorageError<u64>> {
        let root = self.engine.root().map(|r| r.to_path_buf());
        let data = FileSnapshotData::new_recv(root.as_deref()).map_err(|e| {
            map_storage_err(
                e,
                openraft::ErrorSubject::Snapshot(None),
                openraft::ErrorVerb::Write,
            )
        })?;
        Ok(Box::new(data))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<u64, BasicNode>,
        snapshot: Box<FileSnapshotData>,
    ) -> std::result::Result<(), StorageError<u64>> {
        // #414 drain, as in `apply`: an install swaps the root tree,
        // so it must finish before shutdown returns and the root
        // can be reopened. Both guards are taken at entry; a
        // closed tracker refuses the install untouched.
        let Some(_drain_guard) = self.apply_tracker.begin() else {
            return Err(io_subject(
                openraft::ErrorSubject::Snapshot(None),
                openraft::ErrorVerb::Write,
                "#414: raft shutdown in progress; snapshot install refused".to_string(),
            ));
        };
        let Some(blocking_drain_guard) = self.apply_tracker.begin() else {
            return Err(io_subject(
                openraft::ErrorSubject::Snapshot(None),
                openraft::ErrorVerb::Write,
                "#414: raft shutdown in progress; snapshot install refused".to_string(),
            ));
        };
        // Test-only slow-install hook (snap1 proof (f)): a follower
        // whose install takes seconds must not look failed.
        let delay = self.faults.snapshot_install_delay();
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        let data = *snapshot;
        // Persist snapshot identity/membership before the root swap so
        // a crash mid-install still recovers the snapshot membership;
        // purged is recorded after the swap completes.
        let m_clone = meta.clone();
        self.meta
            .update(|m| {
                m.snapshot = m_clone.last_log_id;
                m.membership = Some(m_clone.last_membership.clone());
            })
            .map_err(|e| {
                StorageError::from_io_error(
                    openraft::ErrorSubject::Snapshot(None),
                    openraft::ErrorVerb::Write,
                    e,
                )
            })?;
        let engine = Arc::clone(&self.engine);
        let state = Arc::clone(&self.state);
        let data_file = data.clone();
        // Blocking install (streamed file writes + root swap +
        // barrier/lock waits) on a blocking thread, mirroring
        // build_snapshot: inline it parked a tokio worker for the
        // whole install. The package is streamed from disk file by
        // file (snap1) — never held whole in RAM.
        // #414 cancel-safe twin guard for the blocking install
        // (taken at entry above).
        let joined = tokio::task::spawn_blocking(move || {
            let _blocking_drain_guard = blocking_drain_guard;
            install_from_package_file(&engine, &state, &data_file)
        })
        .await;
        let install_res: Result<()> = match joined {
            Ok(r) => r,
            Err(e) => Err(Error::Io(std::io::Error::other(format!(
                "install_snapshot task failed: {e}"
            )))),
        };
        install_res.map_err(|e| {
            map_storage_err(
                e,
                openraft::ErrorSubject::Snapshot(None),
                openraft::ErrorVerb::Write,
            )
        })?;
        let purged = meta.last_log_id;
        self.meta
            .update(|m| {
                m.purged = purged;
                // The swap + WAL reset inside `finish()` completed:
                // the snapshot is now provably installed. It does not
                // lift the fence: the leader may have committed past
                // the snapshot (see `fence_can_lift`).
                m.snapshot_installed = purged;
                // #304: the installed package was built by the
                // leader, not by this node, so any package
                // identity this node recorded for an older local
                // build no longer names the installed snapshot's
                // last_log_id. Clear it (fail-closed): a future
                // leader fast path on this node rebuilds until it
                // builds and records a fresh identity of its own.
                m.snapshot_pkg_digest = None;
                m.snapshot_pkg_last_log_id = None;
                m.snapshot_pkg_id = None;
            })
            .map_err(|e| {
                StorageError::from_io_error(
                    openraft::ErrorSubject::Snapshot(None),
                    openraft::ErrorVerb::Write,
                    e,
                )
            })?;
        self.cache_write(Snapshot {
            meta: meta.clone(),
            snapshot: Box::new(data),
        });
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> std::result::Result<Option<Snapshot<TypeConfig>>, StorageError<u64>> {
        // (a) In-memory cache.
        {
            let g = match self.cache.read() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            if let Some(snap) = g.clone() {
                return Ok(Some(snap));
            }
        }
        // (b) Newest persisted package kept by the startup sweep,
        // verified (full package CRC walk, last_log_id <= applied,
        // recorded-snapshot identity, membership at its seq) and
        // then cached. This is the restarted-leader fast path: no
        // build is needed when the package survived.
        if let Some(root) = self.engine.root().map(|r| r.to_path_buf()) {
            let state = Arc::clone(&self.state);
            let meta = self.meta.snapshot();
            let cluster_tag = self.cluster_tag.clone();
            let loaded = tokio::task::spawn_blocking(move || {
                load_persisted_snapshot(&state, &meta, &root, cluster_tag.as_deref())
            })
            .await
            .ok()
            .flatten();
            if let Some(snap) = loaded {
                eprintln!(
                    "esuyo-server: raft snapshot serving persisted package {} \
                     last_log_id={:?} (#281)",
                    snap.snapshot.path().display(),
                    snap.meta.last_log_id
                );
                self.cache_write(snap.clone());
                return Ok(Some(snap));
            }
        }
        // Return `None` only when nothing was ever purged: then a
        // follower can always be healed by log replay, and Openraft
        // never needs to plan a snapshot install.
        let purged = purged_log_id_of(&self.state, &self.meta.snapshot())
            .ok()
            .flatten();
        if purged.is_none() {
            return Ok(None);
        }
        // (c) Build on demand (#281): the log is purged, the cache
        // is empty and no valid package persists, so a lagging
        // follower can only be healed by a fresh snapshot. Building
        // here (single-flight, off the replication task's locks:
        // the flight mutex and the cache lock are never held across
        // the build) replaces the old `Ok(None)` that Openraft
        // turned into a fatal fail-stop. A build failure must never
        // reach Openraft as an error either (also fatal), so retry
        // with 1 s doubling-to-30 s backoff, logging every retry;
        // heartbeats keep flowing throughout because the build runs
        // as a detached task while this loop merely awaits its cell.
        let builder = SnapshotBuilderImpl {
            engine: Arc::clone(&self.engine),
            state: Arc::clone(&self.state),
            meta: Arc::clone(&self.meta),
            cache: Arc::clone(&self.cache),
            snapshot_settle_cooldown: Arc::clone(&self.snapshot_settle_cooldown),
            snapshot_demand: Arc::clone(&self.snapshot_demand),
            faults: Arc::clone(&self.faults),
            build_flight: Arc::clone(&self.build_flight),
            cluster_tag: self.cluster_tag.clone(),
            apply_tracker: Arc::clone(&self.apply_tracker),
        };
        let mut attempt = 0u32;
        loop {
            attempt += 1;
            match builder.build_snapshot_single_flight().await {
                Ok(snap) => return Ok(Some(snap)),
                Err(e) => {
                    // A concurrent install/build may have populated
                    // the cache meanwhile; serve it instead of
                    // building again. (Scoped so the read guard is
                    // never held across an await.)
                    let cached = {
                        let g = match self.cache.read() {
                            Ok(g) => g,
                            Err(p) => p.into_inner(),
                        };
                        g.clone()
                    };
                    if let Some(snap) = cached {
                        return Ok(Some(snap));
                    }
                    let backoff = snapshot_build_retry_backoff(attempt);
                    eprintln!(
                        "esuyo-server: raft snapshot build on demand failed \
                         (attempt {attempt}): {e}; retrying in {backoff:?} (#281)"
                    );
                    tokio::time::sleep(backoff).await;
                }
            }
        }
    }
}

pub struct SnapshotBuilderImpl {
    engine: Arc<crate::Engine>,
    state: Arc<ReplState>,
    meta: Arc<RaftMetaFile>,
    cache: SnapshotCache,
    snapshot_settle_cooldown: Arc<Mutex<SnapshotSettleCooldown>>,
    /// Follower-demand flag (#265), shared with the watcher: while a
    /// peer waits behind the snapshot coverage, settle retries run
    /// on the short step instead of the full exponential cooldown.
    snapshot_demand: Arc<AtomicBool>,
    faults: Arc<FaultControl>,
    /// Single-flight build slot (#281), shared with the SM and with
    /// every other builder instance: concurrent builds collapse to
    /// one execution and one shared result.
    build_flight: SnapshotBuildFlight,
    /// #304 cluster identity tag stamped into the package manifest.
    cluster_tag: Option<String>,
    /// #414 drain tracker shared with the SM/runtime: a build
    /// pins and reads the live column files, so it is counted
    /// in-flight exactly like an apply (a detached build task
    /// outliving `shutdown` was the remaining SIGBUS shape).
    apply_tracker: Arc<ApplyTracker>,
}

impl SnapshotBuilderImpl {
    /// Sleep out a settle cooldown in ≤5 s steps, bailing early to
    /// retry the build as soon as a follower is waiting (#265). The
    /// step loop also notices demand flipping mid-sleep (a peer
    /// falling behind while a policy build backs off). Bail-out only
    /// re-attempts sooner; the locked settle inside the attempt
    /// stays authoritative, so unsettled state is never captured.
    /// No locks are held here.
    async fn sleep_settle_cooldown(&self, total: Duration) {
        if total.is_zero() {
            return;
        }
        let deadline = Instant::now() + total;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return;
            }
            if settle_cooldown_retry_now(remaining, self.snapshot_demand.load(Ordering::Relaxed)) {
                eprintln!(
                    "esuyo-server: raft snapshot build retrying settle after \
                     {remaining:?} of cooldown without waiting it out: a \
                     follower is waiting behind the snapshot coverage (#265)"
                );
                return;
            }
            tokio::time::sleep(remaining.min(SETTLE_COOLDOWN_RETRY_STEP)).await;
        }
    }

    /// Run the snapshot build single-flight (#281): the first
    /// caller spawns one detached build task filling a shared cell;
    /// concurrent callers (policy build racing an on-demand demand,
    /// or several followers demanding at once) await the same cell
    /// and receive the same `Snapshot`. The flight mutex is held
    /// only to claim/join the flight, never across the build, so
    /// heartbeats and client writes are unaffected. The slot is
    /// cleared after the cell is filled; a later caller then starts
    /// a fresh flight (this is what lets the on-demand retry loop
    /// re-attempt after an injected/transient failure).
    async fn build_snapshot_single_flight(
        &self,
    ) -> std::result::Result<Snapshot<TypeConfig>, StorageError<u64>> {
        let (cell, leader) = {
            let mut slot = match self.build_flight.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            match slot.as_ref() {
                Some(existing) => (Arc::clone(existing), false),
                None => {
                    let cell: SnapshotBuildFlightCell = Arc::new(SnapshotBuildCell::new());
                    *slot = Some(Arc::clone(&cell));
                    (cell, true)
                }
            }
        };
        if leader {
            let task_builder = SnapshotBuilderImpl {
                engine: Arc::clone(&self.engine),
                state: Arc::clone(&self.state),
                meta: Arc::clone(&self.meta),
                cache: Arc::clone(&self.cache),
                snapshot_settle_cooldown: Arc::clone(&self.snapshot_settle_cooldown),
                snapshot_demand: Arc::clone(&self.snapshot_demand),
                faults: Arc::clone(&self.faults),
                build_flight: Arc::clone(&self.build_flight),
                cluster_tag: self.cluster_tag.clone(),
                apply_tracker: Arc::clone(&self.apply_tracker),
            };
            let flight = Arc::clone(&self.build_flight);
            let task_cell = Arc::clone(&cell);
            tokio::spawn(async move {
                let stored = match task_builder.build_snapshot_inner().await {
                    Ok(snap) => Ok(snap),
                    Err(e) => Err(e.to_string()),
                };
                task_cell.set(stored);
                let mut slot = match flight.lock() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                if slot.as_ref().is_some_and(|c| Arc::ptr_eq(c, &task_cell)) {
                    *slot = None;
                }
            });
        }
        match cell.wait().await {
            Ok(snap) => Ok(snap.clone()),
            Err(msg) => Err(io_subject(
                openraft::ErrorSubject::Snapshot(None),
                openraft::ErrorVerb::Write,
                msg.clone(),
            )),
        }
    }
}

/// The `last_log_id` a locally built snapshot at WAL `seq` must claim.
///
/// The entry at `seq` (raft index `seq - 1`) keeps the term that
/// created it forever; the node's CURRENT term is never a substitute.
/// When the WAL record is still retained, its `(term, leader)` from
/// the v3 frame wins. When it has
/// been purged — the snapshot-rebuild-at-startup shape after a
/// snapshot install reset the WAL — that lookup is `None` and the only
/// truthful source is the persisted whole `LogId` for this index:
/// `snapshot_installed` / `purged` first (both are written from a
/// leader-supplied snapshot), then the install crash-window
/// `snapshot`. Fabricating the id from the current term instead
/// claims e.g. `(term3, idx7)` over `committed (term2, idx7)`, which
/// openraft's state validation rejects (`snapshot_last_log_id <=
/// committed`) and the restarted node panics in a core worker.
/// Leader source order (issue #405, no invented leaders): the
/// frame at `seq`, then a persisted whole `LogId` at this index,
/// then the snapshot manifest (`manifest_term` +
/// `manifest_base_leader`, moved into 405-1), else `None` — callers
/// treat `None` as the loud error path (no snapshot claim), never
/// as a fabricated `(term, 0)`.
fn snapshot_last_log_id_for(
    seq: u64,
    wal_term_leader: Option<(u64, u64)>,
    meta: &RaftMeta,
    manifest_term: u64,
    manifest_base_leader: Option<u64>,
) -> Option<LogId<u64>> {
    if seq == 0 {
        return None;
    }
    let index = seq - 1;
    if let Some((term, leader)) = wal_term_leader {
        return Some(make_log_id(term, leader, index));
    }
    for persisted in [meta.snapshot_installed, meta.purged, meta.snapshot]
        .into_iter()
        .flatten()
    {
        if persisted.index == index {
            return Some(persisted);
        }
    }
    manifest_base_leader.map(|leader| make_log_id(manifest_term, leader, index))
}

impl SnapshotBuilderImpl {
    /// The one real build (#281): policy/admin builds and on-demand
    /// builds both reach it through `build_snapshot_single_flight`.
    /// Settle-bound failures are waited out and retried inside
    /// (existing #101/#265 behaviour); other failures return an
    /// error, which the on-demand caller converts into a logged
    /// backoff retry instead of surfacing to Openraft.
    async fn build_snapshot_inner(
        &self,
    ) -> std::result::Result<Snapshot<TypeConfig>, StorageError<u64>> {
        // #414 drain: counted like an apply (see the blocking
        // closure below for the cancel-safe twin guard). Both
        // guards are taken at entry; a closed tracker refuses the
        // build untouched (a retry after shutdown is never served
        // by this incarnation again).
        let Some(_drain_guard) = self.apply_tracker.begin() else {
            return Err(io_subject(
                openraft::ErrorSubject::Snapshot(None),
                openraft::ErrorVerb::Write,
                "#414: raft shutdown in progress; snapshot build refused".to_string(),
            ));
        };
        self.faults.note_snapshot_build_started();
        eprintln!("esuyo-server: raft snapshot build starting (#281)");
        let delay = self.faults.snapshot_build_delay();
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        if self.faults.take_snapshot_build_failure() {
            return Err(io_subject(
                openraft::ErrorSubject::Snapshot(None),
                openraft::ErrorVerb::Write,
                "injected snapshot build failure (test fault)".to_string(),
            ));
        }
        let engine = Arc::clone(&self.engine);
        let state = Arc::clone(&self.state);
        let root = self
            .engine
            .root()
            .ok_or_else(|| {
                io_subject(
                    openraft::ErrorSubject::Snapshot(None),
                    openraft::ErrorVerb::Read,
                    "snapshots require an on-disk engine".to_string(),
                )
            })?
            .to_path_buf();
        let settle_bound = raft_snapshot_settle_bound();
        // Settle-bound cooldown (#101 round 2, F3): if a previous
        // build armed a cooldown, *wait it out inside this build*
        // instead of returning an error — measured live, a returned
        // snapshot-build StorageError fail-stops the Raft core
        // ("raft fatal: when Write Snapshot"), so one permanently
        // unsettled seal would cascade leader fail-stops instead of
        // merely deferring snapshots. Waiting here blocks only the
        // snapshot-builder task: no barrier/write lock is held, so
        // client writes keep flowing, and the build still never
        // captures unsettled state (it retries until the settle
        // genuinely completes).
        {
            let remaining = {
                let g = match self.snapshot_settle_cooldown.lock() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                g.until
                    .map(|until| until.saturating_duration_since(Instant::now()))
                    .filter(|d| !d.is_zero())
            };
            if let Some(remaining) = remaining {
                eprintln!(
                    "esuyo-server: raft snapshot build waiting out settle-bound \
                     cooldown ({remaining:?} remaining); writes are not blocked (#101)"
                );
                // #265: with a follower waiting behind the snapshot
                // coverage this bails after at most one 5 s step and
                // re-attempts (the attempt re-checks the settle
                // authoritatively); policy builds wait it out fully.
                self.sleep_settle_cooldown(remaining).await;
            }
        }
        // Retry transient vanish races (io NotFound) instead of
        // letting one failed snapshot build kill the Raft core:
        // publishers outside the snapshot locks (lazy index
        // sidecar tmp+rename) can unlink/rename a file between the
        // snapshot walk and its copy. A fresh attempt re-walks the
        // tree and succeeds; only a persistent NotFound (3 attempts)
        // surfaces as a storage error. The failed attempt's
        // snapshot dir is always cleaned up.
        let mut attempt = 0u32;
        let mut transient_attempts = 0u32;
        let (manifest, pkg_data, pkg_digest) = loop {
            attempt += 1;
            let nonce = net::random_nonce().map_err(|e| {
                io_subject(
                    openraft::ErrorSubject::Snapshot(None),
                    openraft::ErrorVerb::Read,
                    format!("cannot generate snapshot nonce: {e}"),
                )
            })?;
            let snap_dir = root.join(".snapshots").join(format!(
                "raft-{}-{}",
                std::process::id(),
                hex_suffix(&nonce)
            ));
            // The package lives in a file beside the staging dir
            // (snap1): streaming it in bounded chunks keeps leader
            // RSS independent of the data-set size. The RAII handle
            // unlinks it when the last snapshot clone drops.
            let pkg_path = root.join(".snapshots").join(format!(
                "raft-{}-{}.pkg",
                std::process::id(),
                hex_suffix(&nonce)
            ));
            let dir_clone = snap_dir.clone();
            let pkg_clone = pkg_path.clone();
            let engine_retry = Arc::clone(&engine);
            let state_retry = Arc::clone(&state);
            let copy_opts = crate::repl::snapshot::SnapshotCopyOptions {
                settle_bound: Some(settle_bound),
                ..Default::default()
            };
            let cluster_tag = self.cluster_tag.clone();
            // #414: cancel-safe twin, taken fresh per settle-retry
            // iteration — if the awaiting future is dropped (core
            // shutdown aborting the SM task), this guard still
            // counts the detached blocking build until its file
            // reads finish. A closed tracker aborts the build.
            let Some(build_drain_guard) = self.apply_tracker.begin() else {
                return Err(io_subject(
                    openraft::ErrorSubject::Snapshot(None),
                    openraft::ErrorVerb::Write,
                    "#414: raft shutdown in progress; snapshot build refused".to_string(),
                ));
            };
            let built: Result<(
                crate::repl::snapshot::SnapshotManifest,
                FileSnapshotData,
                String,
            )> = tokio::task::spawn_blocking(move || {
                let _build_drain_guard = build_drain_guard;
                let mut manifest = crate::repl::snapshot::create_snapshot_opts(
                    &engine_retry,
                    &state_retry,
                    &dir_clone,
                    &copy_opts,
                )?;
                // #304: stamp the cluster identity tag before
                // packaging so it is covered by the manifest CRC
                // and by the whole-package digest below.
                manifest.cluster_tag = cluster_tag;
                let (len, digest) = package_snapshot_file(&dir_clone, &manifest, &pkg_clone)?;
                Ok((
                    manifest,
                    FileSnapshotData::from_file(pkg_clone, len),
                    digest,
                ))
            })
            .await
            .map_err(|e| {
                io_subject(
                    openraft::ErrorSubject::Snapshot(None),
                    openraft::ErrorVerb::Write,
                    format!("snapshot task failed: {e}"),
                )
            })?;
            match built {
                Ok(pair) => {
                    let _ = std::fs::remove_dir_all(&snap_dir);
                    // Success clears the settle-bound cooldown.
                    {
                        let mut g = match self.snapshot_settle_cooldown.lock() {
                            Ok(g) => g,
                            Err(p) => p.into_inner(),
                        };
                        *g = SnapshotSettleCooldown::default();
                    }
                    break pair;
                }
                Err(e) => {
                    let _ = std::fs::remove_dir_all(&snap_dir);
                    let _ = std::fs::remove_file(&pkg_path);
                    let transient =
                        matches!(&e, Error::Io(io) if io.kind() == std::io::ErrorKind::NotFound);
                    if transient && transient_attempts < 3 {
                        transient_attempts += 1;
                        eprintln!(
                            "esuyo-server: raft snapshot build hit transient NotFound (attempt {transient_attempts}/3), retrying: {e}"
                        );
                        continue;
                    }
                    // A settle-bound failure must NOT surface as a
                    // StorageError: measured live (#101 round 2), the
                    // Raft core fail-stops on a snapshot-build error
                    // ("raft fatal: when Write Snapshot"), so returning
                    // it would cascade leader fail-stops for as long
                    // as a seal stays unsettled. Instead: arm the
                    // backoff, sleep it out *inside* this build (no
                    // locks held — writes flow), and retry the build
                    // from scratch. The snapshot is deferred, never
                    // captured unsettled, and succeeds as soon as the
                    // seal/vacuum worker settles.
                    let settle_failed = e.to_string().contains("exceeded bound");
                    eprintln!("esuyo-server: raft snapshot build failed: {e}");
                    if settle_failed {
                        let cooldown = {
                            let mut g = match self.snapshot_settle_cooldown.lock() {
                                Ok(g) => g,
                                Err(p) => p.into_inner(),
                            };
                            g.consecutive_failures = g.consecutive_failures.saturating_add(1);
                            let cooldown = snapshot_settle_cooldown_duration(
                                settle_bound,
                                g.consecutive_failures,
                            );
                            g.until = Some(Instant::now() + cooldown);
                            g.last_skip_logged = None;
                            cooldown
                        };
                        eprintln!(
                            "esuyo-server: raft snapshot build settle-bound \
                             cooldown {cooldown:?} (attempt {attempt}); \
                             retrying build inside the builder (#101)"
                        );
                        // #265: a waiting follower shortens this to
                        // ≤5 s steps (see `sleep_settle_cooldown`).
                        self.sleep_settle_cooldown(cooldown).await;
                        continue;
                    }
                    return Err(map_storage_err(
                        e,
                        openraft::ErrorSubject::Snapshot(None),
                        openraft::ErrorVerb::Write,
                    ));
                }
            }
        };
        let meta_snapshot = self.meta.snapshot();
        let seq = manifest.seq;
        let membership = scan_membership(&self.state, &meta_snapshot, seq);
        // manifest.seq is a WAL seq; raft index is one less. The
        // snapshot's last log id must never be fabricated from the
        // current term when the covered record has been purged
        // (see `snapshot_last_log_id_for`).
        let wal_term = self.state.wal().and_then(|w| w.term_leader_at(seq));
        let last_log_id = snapshot_last_log_id_for(
            seq,
            wal_term,
            &meta_snapshot,
            manifest.term,
            manifest.base_leader,
        );
        let term = last_log_id
            .map(|l| l.leader_id.term)
            .unwrap_or(manifest.term);
        let snapshot_nonce = net::random_nonce().map_err(|e| {
            io_subject(
                openraft::ErrorSubject::Snapshot(None),
                openraft::ErrorVerb::Read,
                format!("cannot generate snapshot nonce: {e}"),
            )
        })?;
        let meta = SnapshotMeta {
            last_log_id,
            last_membership: membership,
            snapshot_id: format!(
                "raft-{seq}-{term}-{}-{}",
                std::process::id(),
                hex_suffix(&snapshot_nonce)
            ),
        };
        // Persist the package under its snapshot id (#281):
        // `<root>/.snapshots/<snapshot_id>.pkg` is the file the
        // startup sweep keeps and `get_current_snapshot`'s package
        // path reloads after a restart. A failed rename keeps the
        // transient name (the in-memory handle still works; the
        // next build simply rebuilds on demand).
        // #304: the rename happens BEFORE the durable meta write
        // below, so the recorded package identity (digest +
        // last_log_id + snapshot id, one write) only ever names a
        // file that is already in place under its snapshot id.
        let (pkg_data, pkg_named) = {
            let named = root
                .join(".snapshots")
                .join(format!("{}.pkg", meta.snapshot_id));
            let current = pkg_data.path().to_path_buf();
            if named == current {
                (pkg_data, true)
            } else {
                match std::fs::rename(&current, &named) {
                    // #304: the renamed file is THE persisted
                    // package the recorded identity names; its
                    // handle must never unlink it on drop (cache
                    // replacement would otherwise delete the
                    // recorded package). Superseded persisted
                    // packages are removed by the startup sweep.
                    Ok(()) => (
                        FileSnapshotData::from_persisted_file(named, pkg_data.len()),
                        true,
                    ),
                    Err(e) => {
                        eprintln!(
                            "esuyo-server: raft snapshot package rename to \
                             {} failed ({e}); keeping transient name (#281)",
                            named.display()
                        );
                        (pkg_data, false)
                    }
                }
            }
        };
        if let Some(l) = last_log_id {
            // The snapshot's column files were flushed inside
            // `create_snapshot` at `manifest.seq`; persist that
            // applied watermark before Openraft can schedule the
            // snapshot-gated purge that destroys the covered WAL
            // entries (see `purge`). `purge` re-persists as a
            // second line of defence, and `applied_state` clamps
            // to the coverage as a third.
            //
            // #400: do NOT `forget_synced` here. This node built a
            // snapshot of its live tree — nothing was replaced, so
            // the synced watermark, name epochs and pipeline
            // counters still describe this tree. Forgetting them
            // zeroed `synced_seq` in the persist below,
            // manufacturing the applied>synced pair whose unsynced
            // tail a power loss can silently drop. The persisted
            // synced watermark simply stays at the last checkpoint
            // (<= manifest.seq, the truthful proof); `create_snapshot`
            // flushed the files to the OS, and the purge path syncs
            // the tree and certifies the target before recording
            // coverage or deleting WAL entries.
            let _ = self.state.set_applied_persisted(manifest.seq);
            // #304: record the snapshot index AND the persisted
            // package identity in the same durable write. When the
            // rename failed the package is not at its snapshot id,
            // so no identity is recorded for it (the previously
            // recorded identity, if any, still names its own file).
            let pkg_id = meta.snapshot_id.clone();
            let _ = self.meta.update(|m| {
                m.snapshot = Some(l);
                if pkg_named {
                    m.snapshot_pkg_digest = Some(pkg_digest.clone());
                    m.snapshot_pkg_last_log_id = Some(l);
                    m.snapshot_pkg_id = Some(pkg_id.clone());
                }
            });
        }
        let snap = Snapshot {
            meta,
            snapshot: Box::new(pkg_data),
        };
        match self.cache.write() {
            Ok(mut g) => *g = Some(snap.clone()),
            Err(p) => *p.into_inner() = Some(snap.clone()),
        }
        Ok(snap)
    }
}

impl RaftSnapshotBuilder<TypeConfig> for SnapshotBuilderImpl {
    async fn build_snapshot(
        &mut self,
    ) -> std::result::Result<Snapshot<TypeConfig>, StorageError<u64>> {
        self.build_snapshot_single_flight().await
    }
}

fn hex_suffix(bytes: &[u8]) -> String {
    bytes.iter().take(8).map(|b| format!("{b:02x}")).collect()
}

fn hex_full(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// #304: cluster identity tag stamped into every Raft snapshot
/// package manifest: `HMAC-SHA256(cluster_secret,
/// "esuyo-snapshot-cluster-tag-v1")` in hex. The secret itself
/// never appears in the package; only a holder of the same secret
/// can produce the tag, and a follower refuses any package whose
/// tag differs from its own cluster's. `None` (no cluster secret
/// configured, loopback-only mode) stamps no tag, and followers in
/// the same mode expect none.
fn cluster_tag_for_secret(secret: Option<&[u8]>) -> Option<String> {
    use hmac::{Hmac, KeyInit, Mac};
    use sha2::Sha256;
    type HmacSha256 = Hmac<Sha256>;
    let secret = secret?;
    let mut mac = HmacSha256::new_from_slice(secret).expect("hmac accepts any key length");
    mac.update(b"esuyo-snapshot-cluster-tag-v1");
    Some(hex_full(&mac.finalize().into_bytes()))
}

/// #304: SHA-256 hex digest over a whole package file, streamed in
/// bounded chunks (used on the persisted-package load path only,
/// never on the transfer path).
fn sha256_hex_of_file(path: &Path) -> std::result::Result<String, std::io::Error> {
    use sha2::Digest as _;
    let mut f = std::fs::File::open(path)?;
    let mut hasher = sha2::Sha256::new();
    let mut buf = vec![0u8; SNAPSHOT_IO_BUF];
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hex_full(&hasher.finalize()))
}

/// #304: Ok iff the package at `path` carries exactly `expected`
/// as its manifest cluster tag (both `None` in no-secret mode).
/// Free function so the follower gate is unit-testable without a
/// full `RaftRuntime`.
fn package_cluster_tag_matches(
    path: &Path,
    expected: Option<&str>,
) -> std::result::Result<(), String> {
    let mut f =
        std::fs::File::open(path).map_err(|e| format!("open received snapshot package: {e}"))?;
    let header = read_package_header(&mut f)
        .map_err(|e| format!("read received snapshot package header: {e}"))?;
    if header.manifest.cluster_tag.as_deref() != expected {
        return Err(format!(
            "snapshot package cluster tag mismatch (#304): package tag {:?} \
             != this cluster tag {:?}; refusing install",
            header.manifest.cluster_tag, expected
        ));
    }
    Ok(())
}

/// #304: write-through hasher so the package digest is computed
/// while the package is written — no second read pass over the
/// bytes on the build path (on-wire snapshot speed unchanged apart
/// from one SHA-256 update per write).
struct HashingWriter<W: Write> {
    inner: W,
    hasher: sha2::Sha256,
}

impl<W: Write> Write for HashingWriter<W> {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        use sha2::Digest as _;
        let n = self.inner.write(buf)?;
        self.hasher.update(&buf[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

// Snapshot package v2 (snap1), streamed to/from a file:
//
//   magic "ESYOSNP2" | version u32 = 2 | total_len u64
//   | manifest_len u32 | manifest_crc u32 | manifest text
//   | file_count u32
//   | per file: path_len u32 | path bytes | len u64 | crc u32 | bytes
//
// The manifest text format matches `snapshot::write_manifest_file`
// (including the §5.4 visible/open_tx/tables sections). Per-file
// len/crc duplicate the manifest entries: the writer asserts they
// agree with the staged files, and both readers (validate + install)
// cross-check them, so a flipped byte anywhere is detected. The old
// v1 in-memory package (`[u32 text_len][text][u32 count][path][u64
// len][bytes]`, whole set in one `Vec`) is gone: v1 peers are refused
// at the replication handshake (PROTO_VERSION 6), and a v1 package
// file is refused here by magic/version. Memory is O(chunk) in every
// direction.

/// Wire version byte of one snapshot chunk RPC payload (snap1).
const SNAPSHOT_CHUNK_VERSION: u8 = 1;

const SNAPSHOT_PACKAGE_MAGIC: &[u8; 8] = b"ESYOSNP2";
const SNAPSHOT_PACKAGE_VERSION: u32 = 2;
const SNAPSHOT_IO_BUF: usize = 256 * 1024;

fn corrupt(msg: impl Into<String>) -> Error {
    Error::CorruptLog(msg.into())
}

struct PackageHeader {
    total_len: u64,
    manifest: crate::repl::snapshot::SnapshotManifest,
}

/// Read the fixed package header + manifest text from `f` (positioned
/// at 0), validating magic, version byte, manifest length bound and
/// manifest CRC. Leaves `f` positioned at the file-count field.
fn read_package_header<R: Read>(f: &mut R) -> Result<PackageHeader> {
    let mut head = [0u8; 8 + 4 + 8 + 4 + 4];
    f.read_exact(&mut head)
        .map_err(|e| corrupt(format!("snapshot package truncated at header: {e}")))?;
    if &head[0..8] != SNAPSHOT_PACKAGE_MAGIC {
        return Err(corrupt(format!(
            "bad raft snapshot package magic {:?} (expected ESYOSNP2); \
             refusing unknown snapshot format",
            &head[0..8]
        )));
    }
    let version = u32::from_le_bytes(head[8..12].try_into().unwrap_or([0; 4]));
    if version != SNAPSHOT_PACKAGE_VERSION {
        return Err(corrupt(format!(
            "unsupported raft snapshot package version {version} \
             (expected {SNAPSHOT_PACKAGE_VERSION}); stop-all upgrade required"
        )));
    }
    let total_len = u64::from_le_bytes(head[12..20].try_into().unwrap_or([0; 8]));
    let manifest_len = u32::from_le_bytes(head[20..24].try_into().unwrap_or([0; 4])) as usize;
    let manifest_crc = u32::from_le_bytes(head[24..28].try_into().unwrap_or([0; 4]));
    if manifest_len > 16 * 1024 * 1024 {
        return Err(corrupt("snapshot manifest length out of range"));
    }
    if total_len < 28 + manifest_len as u64 + 4 {
        return Err(corrupt("snapshot package total length out of range"));
    }
    let mut text_bytes = vec![0u8; manifest_len];
    f.read_exact(&mut text_bytes)
        .map_err(|e| corrupt(format!("snapshot package truncated at manifest: {e}")))?;
    if crate::partition::crc32c_fast(&text_bytes) != manifest_crc {
        return Err(corrupt("snapshot manifest crc mismatch"));
    }
    let text = String::from_utf8(text_bytes).map_err(|_| corrupt("snapshot manifest not utf8"))?;
    let manifest = crate::repl::snapshot::parse_manifest(&text)?;
    Ok(PackageHeader {
        total_len,
        manifest,
    })
}

fn read_package_file_header<R: Read>(f: &mut R) -> Result<(String, u64, u32)> {
    let mut len_buf = [0u8; 4];
    f.read_exact(&mut len_buf)
        .map_err(|e| corrupt(format!("snapshot package truncated at file header: {e}")))?;
    let plen = u32::from_le_bytes(len_buf) as usize;
    if plen == 0 || plen > 4096 {
        return Err(corrupt("snapshot path length out of range"));
    }
    let mut path_bytes = vec![0u8; plen];
    f.read_exact(&mut path_bytes)
        .map_err(|e| corrupt(format!("snapshot package truncated at file path: {e}")))?;
    let path = String::from_utf8(path_bytes).map_err(|_| corrupt("snapshot path not utf8"))?;
    let mut rest = [0u8; 12];
    f.read_exact(&mut rest)
        .map_err(|e| corrupt(format!("snapshot package truncated at file len/crc: {e}")))?;
    let len = u64::from_le_bytes(rest[0..8].try_into().unwrap_or([0; 8]));
    let crc = u32::from_le_bytes(rest[8..12].try_into().unwrap_or([0; 4]));
    Ok((path, len, crc))
}

/// Stream the staged snapshot tree in `dir` into one package file at
/// `out_path`, returning `(package_length, sha256_hex_digest)` where
/// the digest covers every byte written (computed by a hashing
/// writer during the write, #304 — no second read pass). Bounded
/// memory: one 256 KiB buffer regardless of file sizes.
fn package_snapshot_file(
    dir: &Path,
    manifest: &crate::repl::snapshot::SnapshotManifest,
    out_path: &Path,
) -> Result<(u64, String)> {
    use sha2::Digest as _;
    // Shared text encoding (includes the §5.4 visible/open_tx
    // sections; task A4).
    let text = crate::repl::snapshot::manifest_text(manifest);
    let mut total: u64 = 28 + text.len() as u64 + 4;
    for e in &manifest.entries {
        total += 4 + e.path.len() as u64 + 8 + 4 + e.len;
    }
    if let Some(parent) = out_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let file = std::fs::File::create(out_path)?;
    let mut out = HashingWriter {
        inner: std::io::BufWriter::with_capacity(SNAPSHOT_IO_BUF, file),
        hasher: sha2::Sha256::new(),
    };
    out.write_all(SNAPSHOT_PACKAGE_MAGIC)?;
    out.write_all(&SNAPSHOT_PACKAGE_VERSION.to_le_bytes())?;
    out.write_all(&total.to_le_bytes())?;
    out.write_all(&(text.len() as u32).to_le_bytes())?;
    out.write_all(&crate::partition::crc32c_fast(text.as_bytes()).to_le_bytes())?;
    out.write_all(text.as_bytes())?;
    out.write_all(&(manifest.entries.len() as u32).to_le_bytes())?;
    let mut buf = vec![0u8; SNAPSHOT_IO_BUF];
    for e in &manifest.entries {
        out.write_all(&(e.path.len() as u32).to_le_bytes())?;
        out.write_all(e.path.as_bytes())?;
        out.write_all(&e.len.to_le_bytes())?;
        out.write_all(&e.crc.to_le_bytes())?;
        let src_path = dir.join(&e.path);
        let mut src = std::fs::File::open(&src_path).map_err(|err| {
            corrupt(format!(
                "snapshot package: staged file {} unreadable: {err}",
                e.path
            ))
        })?;
        let mut copied: u64 = 0;
        loop {
            let n = src.read(&mut buf)?;
            if n == 0 {
                break;
            }
            out.write_all(&buf[..n])?;
            copied += n as u64;
        }
        if copied != e.len {
            return Err(corrupt(format!(
                "snapshot package: staged file {} length {copied} != manifest {}",
                e.path, e.len
            )));
        }
    }
    out.flush()?;
    out.inner.get_ref().sync_all()?;
    let digest = hex_full(&out.hasher.clone().finalize());
    Ok((total, digest))
}

/// Fully validate a received package file without installing it:
/// header, manifest CRC, every per-file CRC/length against both the
/// package file headers and the manifest, and exact EOF at
/// `total_len`. Runs on the follower before `install_full_snapshot`
/// so a corrupt transfer is refused with a retryable error instead of
/// a Fatal that would stop the Raft core.
fn validate_package_file(path: &Path) -> Result<()> {
    let mut f = std::fs::File::open(path)?;
    let file_len = f.metadata()?.len();
    let header = read_package_header(&mut f)?;
    if header.total_len != file_len {
        return Err(corrupt(format!(
            "snapshot package length {} != header total {}",
            file_len, header.total_len
        )));
    }
    let manifest = &header.manifest;
    let mut count_buf = [0u8; 4];
    f.read_exact(&mut count_buf)
        .map_err(|e| corrupt(format!("snapshot package truncated at file count: {e}")))?;
    let count = u32::from_le_bytes(count_buf) as usize;
    if count != manifest.entries.len() {
        return Err(corrupt(format!(
            "snapshot package file count {count} != manifest {}",
            manifest.entries.len()
        )));
    }
    let mut buf = vec![0u8; SNAPSHOT_IO_BUF];
    for entry in &manifest.entries {
        let (path, len, crc) = read_package_file_header(&mut f)?;
        if path != entry.path || len != entry.len || crc != entry.crc {
            return Err(corrupt(format!(
                "snapshot package file header {path:?}/{len}/{crc:08x} \
                 disagrees with manifest {}/{}/{:08x}",
                entry.path, entry.len, entry.crc
            )));
        }
        let mut hasher = crate::partition::Crc32cStream::new();
        let mut remaining = len;
        while remaining > 0 {
            let want = (remaining.min(buf.len() as u64)) as usize;
            let n = f
                .read(&mut buf[..want])
                .map_err(|e| corrupt(format!("snapshot package truncated in {path}: {e}")))?;
            if n == 0 {
                return Err(corrupt(format!(
                    "snapshot package truncated in file {path} \
                     ({remaining} bytes missing)"
                )));
            }
            hasher.update(&buf[..n]);
            remaining -= n as u64;
        }
        if hasher.finish() != crc {
            return Err(corrupt(format!(
                "snapshot file {path:?} crc mismatch in package"
            )));
        }
    }
    // Exact consumption: no trailing bytes past the last file body.
    let mut extra = [0u8; 1];
    if f.read(&mut extra)? != 0 {
        return Err(corrupt("snapshot package has trailing bytes"));
    }
    Ok(())
}

/// Manifest seq of a package file (0 when unreadable/invalid):
/// used only to rank candidate packages newest-first.
fn snapshot_package_seq(path: &Path) -> u64 {
    let Ok(mut f) = std::fs::File::open(path) else {
        return 0;
    };
    match read_package_header(&mut f) {
        Ok(h) => h.manifest.seq,
        Err(_) => 0,
    }
}

/// All `*.pkg` files under `dir`, newest first: by manifest seq,
/// then mtime, then path (deterministic tie-break).
fn ranked_snapshot_packages(dir: &Path) -> Vec<PathBuf> {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut ranked: Vec<(u64, std::time::SystemTime, PathBuf)> = Vec::new();
    for entry in rd.flatten() {
        let path = entry.path();
        if path.extension().is_some_and(|x| x == "pkg") {
            let mtime = std::fs::metadata(&path)
                .and_then(|m| m.modified())
                .unwrap_or(std::time::UNIX_EPOCH);
            ranked.push((snapshot_package_seq(&path), mtime, path));
        }
    }
    ranked.sort_by(|a, b| b.0.cmp(&a.0).then(b.1.cmp(&a.1)).then(b.2.cmp(&a.2)));
    ranked.into_iter().map(|(_, _, p)| p).collect()
}

/// #304: does this package carry exactly the identity recorded in
/// the persisted meta (file name = recorded snapshot id, SHA-256
/// over every byte = recorded digest, manifest
/// `seq - 1` = recorded last-log index, cluster tag = this
/// cluster's tag)? Used by the startup sweep to choose its keeper
/// and by the fast path as its final gate.
fn snapshot_package_matches_recorded(
    path: &Path,
    meta: &RaftMeta,
    cluster_tag: Option<&str>,
) -> bool {
    let (Some(digest), Some(recorded_lid)) = (
        meta.snapshot_pkg_digest.as_ref(),
        meta.snapshot_pkg_last_log_id,
    ) else {
        return false;
    };
    if let Some(rec_id) = &meta.snapshot_pkg_id {
        let stem = path.file_stem().and_then(|s| s.to_str());
        if stem != Some(rec_id.as_str()) {
            return false;
        }
    }
    let Ok(mut f) = std::fs::File::open(path) else {
        return false;
    };
    let Ok(header) = read_package_header(&mut f) else {
        return false;
    };
    drop(f);
    if header.manifest.cluster_tag.as_deref() != cluster_tag {
        return false;
    }
    if header.manifest.seq == 0 || header.manifest.seq - 1 != recorded_lid.index {
        return false;
    }
    match sha256_hex_of_file(path) {
        Ok(actual) => actual == *digest,
        Err(_) => false,
    }
}

/// Startup package sweep (#281, identity-aware since #304): keep
/// exactly one package under `<root>/.snapshots/` and delete every
/// other `*.pkg` (superseded or corrupt/partial) plus all `*.tmp`
/// partials. When the persisted meta records a package identity,
/// the keeper is the package matching that identity exactly
/// (digest + last_log_id + snapshot id + cluster tag) — a
/// CRC-valid foreign package can therefore never evict this
/// node's own recorded package. With no recorded identity (no
/// snapshot built yet by this binary) the historical
/// newest-CRC-valid keeper rule applies; the fast path still
/// refuses to serve anything without a recorded identity.
/// Previously every package was deleted, which left a restarted
/// leader with an empty snapshot cache (the #281 fail-stop);
/// keeping the recorded package lets `get_current_snapshot`
/// serve it without a rebuild.
fn sweep_snapshot_packages(root: &Path, meta: &RaftMeta, cluster_tag: Option<&str>) {
    let dir = root.join(".snapshots");
    let Ok(rd) = std::fs::read_dir(&dir) else {
        return;
    };
    for entry in rd.flatten() {
        let path = entry.path();
        if entry.file_name().to_string_lossy().ends_with(".tmp") {
            let _ = std::fs::remove_file(&path);
        }
    }
    let has_recorded_identity =
        meta.snapshot_pkg_digest.is_some() && meta.snapshot_pkg_last_log_id.is_some();
    let ranked = ranked_snapshot_packages(&dir);
    // Keeper preference (#304): the recorded-identity package if
    // one exists on disk; otherwise the historical newest
    // CRC-valid package (the fast path still refuses to serve
    // anything that does not match the recorded identity, so
    // keeping a non-matching file here can never serve it — it
    // only preserves the pre-#304 sweep disk behaviour when the
    // recorded file itself is already gone).
    let recorded_keeper = if has_recorded_identity {
        ranked
            .iter()
            .find(|p| snapshot_package_matches_recorded(p, meta, cluster_tag))
            .cloned()
    } else {
        None
    };
    let mut kept: Option<PathBuf> = None;
    for path in ranked {
        let is_keeper = match &recorded_keeper {
            Some(k) => path == *k,
            None => validate_package_file(&path).is_ok(),
        };
        let keep_this = kept.is_none() && is_keeper;
        if keep_this {
            eprintln!(
                "esuyo-server: raft snapshot package sweep kept {} (#281)",
                path.display()
            );
            kept = Some(path);
            continue;
        }
        let _ = std::fs::remove_file(&path);
    }
}

/// Try to serve one persisted package as a `Snapshot` (#281):
/// full CRC validation, manifest seq at or below the applied
/// watermark, coverage/identity agreement with the persisted raft
/// meta, and membership-at-seq agreement when the persisted
/// membership sits exactly at the package's last log id.
///
/// #304 identity gate (final, after the checks above so their
/// diagnostics keep precedence): the package is served ONLY when
/// its file name (recorded snapshot id), its whole-file SHA-256
/// digest, its computed `last_log_id` and its manifest cluster
/// tag all equal the identity recorded in the persisted meta /
/// this cluster exactly. Anything else — a CRC-valid package from
/// another cluster with an aligned manifest seq, a renamed own
/// package, a bit-flipped copy whose CRCs were recomputed — is
/// rejected with a log line naming the file. The file is never
/// deleted here; the caller falls back to the cache or an
/// on-demand build.
fn try_load_persisted_snapshot(
    path: &Path,
    state: &ReplState,
    meta: &RaftMeta,
    cluster_tag: Option<&str>,
) -> Option<Snapshot<TypeConfig>> {
    if let Err(e) = validate_package_file(path) {
        eprintln!(
            "esuyo-server: raft snapshot persisted package {} rejected: \
             validation failed: {e} (#281)",
            path.display()
        );
        return None;
    }
    let mut f = std::fs::File::open(path).ok()?;
    let header = read_package_header(&mut f).ok()?;
    drop(f);
    let manifest = &header.manifest;
    let seq = manifest.seq;
    if seq == 0 {
        eprintln!(
            "esuyo-server: raft snapshot persisted package {} rejected: \
             manifest seq 0 (#281)",
            path.display()
        );
        return None;
    }
    let coverage = purged_log_id_of(state, meta).ok().flatten();
    let applied_wal = state
        .applied_seq()
        .max(coverage.map(|l| l.index.saturating_add(1)).unwrap_or(0));
    if seq > applied_wal {
        eprintln!(
            "esuyo-server: raft snapshot persisted package {} rejected: \
             seq {seq} beyond applied {applied_wal} (#281)",
            path.display()
        );
        return None;
    }
    let wal_term = state.wal().and_then(|w| w.term_leader_at(seq));
    let last_log_id =
        snapshot_last_log_id_for(seq, wal_term, meta, manifest.term, manifest.base_leader)?;
    if let Some(cov) = coverage {
        if last_log_id.index < cov.index {
            eprintln!(
                "esuyo-server: raft snapshot persisted package {} rejected: \
                 last_log_id {last_log_id:?} behind purge coverage {cov:?} (#281)",
                path.display()
            );
            return None;
        }
    }
    if let Some(recorded) = meta.snapshot {
        if recorded.index != last_log_id.index {
            eprintln!(
                "esuyo-server: raft snapshot persisted package {} rejected: \
                 recorded snapshot {recorded:?} != package {last_log_id:?} (#281)",
                path.display()
            );
            return None;
        }
    }
    let membership = scan_membership(state, meta, seq);
    if let Some(persisted) = &meta.membership {
        if persisted.log_id().map(|l| l.index) == Some(last_log_id.index)
            && *persisted != membership
        {
            eprintln!(
                "esuyo-server: raft snapshot persisted package {} rejected: \
                 membership mismatch at {last_log_id:?} (#281)",
                path.display()
            );
            return None;
        }
    }
    // #304 identity gate: digest + last_log_id + snapshot id +
    // cluster tag must match the recorded meta exactly.
    let recorded = (
        meta.snapshot_pkg_digest.as_ref(),
        meta.snapshot_pkg_last_log_id,
        meta.snapshot_pkg_id.as_ref(),
    );
    let (Some(recorded_digest), Some(recorded_lid), Some(recorded_id)) = recorded else {
        eprintln!(
            "esuyo-server: raft snapshot persisted package {} rejected: \
             no recorded snapshot package identity in meta; \
             seq/filename alone is never trusted (#304)",
            path.display()
        );
        return None;
    };
    let stem = path.file_stem().and_then(|s| s.to_str());
    if stem != Some(recorded_id.as_str()) {
        eprintln!(
            "esuyo-server: raft snapshot persisted package {} rejected: \
             package name {:?} != recorded snapshot id {recorded_id:?} (#304)",
            path.display(),
            stem
        );
        return None;
    }
    if last_log_id != recorded_lid {
        eprintln!(
            "esuyo-server: raft snapshot persisted package {} rejected: \
             last_log_id {last_log_id:?} != recorded {recorded_lid:?} (#304)",
            path.display()
        );
        return None;
    }
    if manifest.cluster_tag.as_deref() != cluster_tag {
        eprintln!(
            "esuyo-server: raft snapshot persisted package {} rejected: \
             cluster tag {:?} != this cluster's tag {:?} (#304)",
            path.display(),
            manifest.cluster_tag,
            cluster_tag
        );
        return None;
    }
    match sha256_hex_of_file(path) {
        Ok(actual) if actual == *recorded_digest => {}
        Ok(actual) => {
            eprintln!(
                "esuyo-server: raft snapshot persisted package {} rejected: \
                 digest mismatch (recorded {recorded_digest}, actual {actual}); \
                 ignoring package, falling back to build (#304)",
                path.display()
            );
            return None;
        }
        Err(e) => {
            eprintln!(
                "esuyo-server: raft snapshot persisted package {} rejected: \
                 cannot digest package: {e} (#304)",
                path.display()
            );
            return None;
        }
    }
    let snapshot_id = path
        .file_stem()
        .and_then(|s| s.to_str())
        .filter(|s| s.starts_with("raft-"))
        .map(|s| s.to_string())
        .unwrap_or_else(|| {
            format!(
                "raft-{seq}-{}-persisted-{}",
                manifest.term,
                std::process::id()
            )
        });
    let len = std::fs::metadata(path).ok()?.len();
    Some(Snapshot {
        meta: SnapshotMeta {
            last_log_id: Some(last_log_id),
            last_membership: membership,
            snapshot_id,
        },
        snapshot: Box::new(FileSnapshotData::from_persisted_file(
            path.to_path_buf(),
            len,
        )),
    })
}

/// Load the newest valid persisted snapshot package under
/// `<root>/.snapshots/` (#281), or `None` when there is none.
/// (#304: "valid" now includes the recorded-identity gate in
/// `try_load_persisted_snapshot`.)
fn load_persisted_snapshot(
    state: &ReplState,
    meta: &RaftMeta,
    root: &Path,
    cluster_tag: Option<&str>,
) -> Option<Snapshot<TypeConfig>> {
    for path in ranked_snapshot_packages(&root.join(".snapshots")) {
        if let Some(snap) = try_load_persisted_snapshot(&path, state, meta, cluster_tag) {
            return Some(snap);
        }
    }
    None
}

/// Stream-install a validated package file: parse, feed each file
/// body through the streaming `SnapshotReceiver`, then run the
/// existing root-swap install. Runs on a blocking thread.
fn install_from_package_file(
    engine: &Arc<crate::Engine>,
    state: &Arc<ReplState>,
    data: &FileSnapshotData,
) -> Result<()> {
    let mut f = std::fs::File::open(data.path())?;
    let file_len = f.metadata()?.len();
    if file_len != data.len() {
        return Err(corrupt(format!(
            "snapshot package file length {file_len} != received {}",
            data.len()
        )));
    }
    let header = read_package_header(&mut f)?;
    if header.total_len != file_len {
        return Err(corrupt(format!(
            "snapshot package length {} != header total {}",
            file_len, header.total_len
        )));
    }
    let manifest = header.manifest;
    let mut count_buf = [0u8; 4];
    f.read_exact(&mut count_buf)
        .map_err(|e| corrupt(format!("snapshot package truncated at file count: {e}")))?;
    let count = u32::from_le_bytes(count_buf) as usize;
    if count != manifest.entries.len() {
        return Err(corrupt("snapshot package file count != manifest"));
    }
    let receiver = SnapshotReceiver::new(
        Arc::clone(engine),
        Arc::clone(state),
        manifest.clone(),
        false,
    )?;
    for entry in &manifest.entries {
        let (path, len, crc) = read_package_file_header(&mut f)?;
        if path != entry.path || len != entry.len || crc != entry.crc {
            return Err(corrupt(format!(
                "snapshot package file header {path:?} disagrees with manifest"
            )));
        }
        receiver.receive_file_streaming(&path, (&f).take(len))?;
    }
    let mut extra = [0u8; 1];
    if f.read(&mut extra)? != 0 {
        receiver.abort();
        return Err(corrupt("snapshot package has trailing bytes"));
    }
    receiver.finish()
}

// ---------------------------------------------------------------------
// Network: RPCs over the Challenge/Hello(HMAC)/Welcome handshake.
// Phase 7f (Bug #21): the peer session is cached and reused across
// RPCs (the server loops for the next RPC on the connection); it is
// dropped on any transport/protocol error and redialed next call.
// ---------------------------------------------------------------------

pub struct RaftNetworkFactoryImpl {
    secret: Option<Vec<u8>>,
    self_id: u64,
    dial: BTreeMap<u64, String>,
    faults: Arc<FaultControl>,
    meta: Arc<RaftMetaFile>,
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
    secret: Option<Vec<u8>>,
    self_id: u64,
    target: u64,
    addr: String,
    faults: Arc<FaultControl>,
    meta: Arc<RaftMetaFile>,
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

type RpcErr = RPCError<u64, BasicNode, RaftError<u64>>;

/// Owns the background heartbeat task keeping a follower's election
/// timer reset while a snapshot streams to it (#266). Dropped (all
/// stream exit paths) -> task stopped and aborted.
struct SnapshotHeartbeatGuard {
    stop: Arc<AtomicBool>,
    handle: tokio::task::JoinHandle<()>,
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
                    eprintln!(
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

// ---------------------------------------------------------------------
// Runtime: bridge proposer, watcher, RPC handlers, admin ops.
// ---------------------------------------------------------------------

enum BridgeMsg {
    Write {
        data: RaftData,
        reply: std::sync::mpsc::Sender<Result<u64>>,
    },
    Read {
        reply: std::sync::mpsc::Sender<Result<Option<LogId<u64>>>>,
    },
    Admin {
        op: String,
        arg: String,
        reply: tokio::sync::oneshot::Sender<std::result::Result<String, String>>,
    },
}

/// Per-(table, date) positional-append pipeline counters (Phase 7b
/// Raft write pipelining). The state machine applies appends
/// positionally (`start_row` must equal the visible row count, a
/// partial overlap slices the tail, and `start_row > count` is a
/// fatal `LogGap`), so the log order of pipelined appends for one
/// partition MUST equal their `start_row` reservation order. That is
/// guaranteed by reserving start rows AND enqueueing the write to the
/// bridge under one short submit lock; the bridge loop issues
/// `client_write_ff` sends in receive order and only the *replies*
/// (commit+apply confirmation) run concurrently.
#[derive(Debug, Default)]
struct PipeEntry {
    next_start: u64,
    in_flight: u64,
}

#[derive(Debug, Default)]
struct PipelineInner {
    entries: HashMap<(String, Date), PipeEntry>,
    /// Set by any failed in-flight write; the next reserver drains
    /// the pipeline, waits for the SM to apply everything in the
    /// log, clears counters, and only then reseeds from visible
    /// counts. Cleared together with `entries` at that point.
    poisoned: bool,
    /// A DDL barrier (create/drop/seal/close) is active: reservers
    /// wait until it drops.
    barrier: bool,
}

impl PipelineInner {
    fn total_in_flight(&self) -> u64 {
        self.entries.values().map(|e| e.in_flight).sum()
    }
}

/// RAII DDL barrier guard: while held, no new append may reserve
/// pipeline slots (the guard owns the pipeline submit lock), and
/// `barrier` is set so any reserver that slips past the submit lock
/// waits on the condvar. Dropping it clears the barrier and wakes
/// reservers. Constructed only by
/// [`RaftRuntime::pipeline_barrier_begin`] after the pipeline has
/// drained and the counters were cleared.
pub struct PipelineBarrierGuard<'a> {
    rt: &'a RaftRuntime,
    _submit: MutexGuard<'a, ()>,
}

impl Drop for PipelineBarrierGuard<'_> {
    fn drop(&mut self) {
        let mut inner = self.rt.lock_pipeline_inner();
        inner.barrier = false;
        self.rt.pipeline_cond.notify_all();
    }
}

pub struct RaftRuntime {
    raft: RaftHandle,
    self_id: u64,
    peers: BTreeMap<u64, String>,
    read_mode: RaftReadMode,
    write_timeout: Duration,
    election_timeout_min_ms: u64,
    election_timeout_max_ms: u64,
    write_gate: Mutex<()>,
    pipeline_inner: Mutex<PipelineInner>,
    pipeline_cond: Condvar,
    pipeline_submit_lock: Mutex<()>,
    bridge_tx: tokio::sync::mpsc::UnboundedSender<BridgeMsg>,
    handle: tokio::runtime::Handle,
    faults: Arc<FaultControl>,
    failed: Arc<AtomicBool>,
    failed_reason: Arc<RwLock<Option<String>>>,
    meta: Arc<RaftMetaFile>,
    /// Watcher-loop iteration counter, for the idle-CPU regression
    /// test. Bounded (~10/s idle) after the ping-pong fix; it climbed
    /// at tens of thousands per second when the watcher asked the core
    /// for the commit index on every iteration.
    watcher_iters: Arc<AtomicU64>,
    /// In-flight chunked snapshot receive (snap1): at most one
    /// transfer at a time (only the leader sends snapshots). The
    /// receive file is a sibling package file, never the live root,
    /// so an aborted/killed transfer leaves no half-installed state.
    snapshot_recv: Mutex<Option<SnapshotRecvState>>,
    /// Election-suppression depth (#266 snapshot receives, #332
    /// in-flight AppendEntries appends): while > 0 this node does
    /// not campaign. A follower whose core is busy appending (and
    /// fsyncing) an earlier entry must not campaign merely because
    /// its vote timer aged during the append — the leader is alive
    /// and its retries are queued behind the append; campaigning
    /// would inflate the term and depose the leader (#332). The
    /// counter (not a bool) keeps overlapping suppressions — a
    /// snapshot receive plus queued AppendEntries — from
    /// re-enabling elections early; see `election_suppress_begin`.
    elect_suppress: AtomicU64,
    /// Whether this runtime currently holds the one snapshot-receive
    /// suppression counted in `elect_suppress` (#332 round 2): a
    /// restarted transfer (new offset-0 chunk while a previous
    /// receive is still counted) must not count twice, and an end
    /// must not decrement a suppression it does not hold — either
    /// leak leaves `elect(false)` stuck on forever, so the node can
    /// never campaign again and a leader loss becomes a permanent
    /// leaderless cluster (`no leader available` for writes).
    snapshot_suppress_held: AtomicBool,
    /// Follower-demand flag (#265), shared with the state machine's
    /// snapshot builder: the watcher sets it while this leader has a
    /// peer behind the snapshot coverage, so builder settle retries
    /// run on the short step instead of the full cooldown.
    snapshot_demand: Arc<AtomicBool>,
    /// #304 cluster identity tag (see `cluster_tag_for_secret`):
    /// the expected manifest tag of every incoming snapshot
    /// package. A package whose tag differs is refused in the
    /// chunk handler (retryable, never installed, no fail-stop).
    cluster_tag: Option<String>,
    /// #414 drain tracker shared with this node's `RaftSM` (see
    /// [`ApplyTracker`]): `shutdown` waits for every in-flight
    /// apply/install to finish after the core stops, so the root
    /// is quiescent before a new incarnation reopens it.
    apply_tracker: Arc<ApplyTracker>,
    /// #433: this incarnation's data root, captured at start so
    /// `shutdown` can settle process-global background work
    /// (bg-seal / bg-vacuum jobs) registered for THIS root after
    /// the apply drain. `None` for an in-memory engine (no root
    /// files to quiesce).
    root: Option<std::path::PathBuf>,
    /// #433: the engine's tier registry, captured at start so
    /// `shutdown` can stop its background policy mover (bounded).
    /// Holding the registry `Arc` creates no cycle: the registry
    /// never references the engine or this runtime.
    tier_registry: Option<Arc<crate::tiering::TierRegistry>>,
    /// #433: this node's repl state, for polling the detached
    /// throttled-checkpoint worker (`esuyo-checkpoint`) at shutdown.
    state: Arc<ReplState>,
}

/// Receiver state for one chunked snapshot transfer (snap1).
struct SnapshotRecvState {
    snapshot_id: String,
    total_len: u64,
    offset: u64,
    data: FileSnapshotData,
    writer: std::fs::File,
    /// Last accepted chunk instant (#266): the watcher abandons a
    /// receive whose chunks stopped advancing (leader died
    /// mid-transfer) and re-enables elections on this node.
    last_chunk_at: Instant,
}

impl RaftRuntime {
    pub fn raft_handle(&self) -> RaftHandle {
        self.raft.clone()
    }

    /// Number of watcher-loop iterations since this runtime started.
    /// Exposed only for the idle-busy-loop regression test.
    pub fn watcher_iterations(&self) -> u64 {
        self.watcher_iters.load(Ordering::Relaxed)
    }

    /// Begin receiving a snapshot transfer (#266): suppress
    /// campaigning on this node while chunks are in flight.
    /// Openraft's replication core sends no AppendEntries heartbeats
    /// during a snapshot stream, so without this the follower's
    /// election timer expires mid-transfer on any link slow enough
    /// that the transfer outlasts it; the follower then campaigns,
    /// raises its term past the leader's, and every subsequent chunk
    /// is refused by vote — the transfer restarts forever. The
    /// leader additionally heartbeats on its own connection during
    /// the stream (see `send_snapshot_stream`); this suppression is
    /// the belt to that braces, independent of heartbeat arrival.
    fn snapshot_receive_begin(&self) {
        // Idempotent (#332 round 2): a restarted transfer sends a
        // fresh offset-0 chunk while the previous receive is still
        // counted. Count the snapshot suppression once per runtime,
        // not once per attempt — a second begin here leaked one
        // depth level per restart and elect(false) never cleared.
        if !self.snapshot_suppress_held.swap(true, Ordering::SeqCst) {
            self.election_suppress_begin();
        }
    }

    /// End a snapshot receive (installed, aborted, or abandoned):
    /// re-enable campaigns unless this node is fenced (the fence
    /// lift on AppendEntries owns re-enabling until then).
    fn snapshot_receive_end(&self) {
        // Idempotent (#332 round 2): paired with the held flag so a
        // double end (handler abort path plus watcher abandonment,
        // or an abort for a transfer that never began) cannot eat
        // an unrelated AppendEntries suppression or drive the
        // depth negative-ward.
        if self.snapshot_suppress_held.swap(false, Ordering::SeqCst) {
            self.election_suppress_end();
        }
    }

    /// Begin suppressing campaigns (#332): depth-counted so
    /// overlapping suppressions (snapshot receive + in-flight
    /// AppendEntries) cannot re-enable elections early. Only the
    /// 0 -> 1 transition touches the core's elect flag.
    fn election_suppress_begin(&self) {
        if self.elect_suppress.fetch_add(1, Ordering::SeqCst) == 0 {
            self.raft.runtime_config().elect(false);
        }
    }

    /// End one suppression: on the 1 -> 0 transition re-enable
    /// campaigns unless this node is fenced (the fence lift on
    /// AppendEntries owns re-enabling until then).
    fn election_suppress_end(&self) {
        loop {
            let cur = self.elect_suppress.load(Ordering::SeqCst);
            if cur == 0 {
                return;
            }
            if self
                .elect_suppress
                .compare_exchange(cur, cur - 1, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
            {
                if cur == 1 && !self.meta.snapshot().fenced {
                    self.raft.runtime_config().elect(true);
                }
                return;
            }
        }
    }

    /// Whether any election suppression is currently active.
    fn election_suppressed(&self) -> bool {
        self.elect_suppress.load(Ordering::SeqCst) > 0
    }

    /// #304 follower cluster-identity gate: refuse (retryably,
    /// before any install) a received package whose manifest
    /// cluster tag differs from this cluster's tag. The leader
    /// sees a plain RPC error and keeps asking later; nothing is
    /// installed and the Raft core never fail-stops on it.
    fn check_snapshot_cluster_tag(&self, path: &Path) -> std::result::Result<(), String> {
        let res = package_cluster_tag_matches(path, self.cluster_tag.as_deref());
        if let Err(e) = &res {
            eprintln!(
                "esuyo-server: refusing snapshot package {}: {e} (#304); \
                 not installing",
                path.display()
            );
        }
        res
    }

    pub fn self_id(&self) -> u64 {
        self.self_id
    }

    pub fn faults(&self) -> Arc<FaultControl> {
        Arc::clone(&self.faults)
    }

    pub fn is_failed(&self) -> bool {
        self.failed.load(Ordering::SeqCst)
    }

    pub fn failed_reason(&self) -> Option<String> {
        match self.failed_reason.read() {
            Ok(g) => g.clone(),
            Err(p) => p.into_inner().clone(),
        }
    }

    /// Serialize leader proposals (plan -> propose -> ack) on the
    /// synchronous engine thread. Held by exec.rs write paths.
    /// True once the Raft core task is gone (shut down, fatal, or
    /// cancelled with its runtime). Metrics then stay frozen at their
    /// last value, possibly still saying "leader", so blocking retry
    /// loops must check this or they never end.
    fn core_stopped(&self) -> bool {
        let metrics = self.raft.metrics();
        let stopped = metrics.has_changed().is_err() || metrics.borrow().running_state.is_err();
        stopped
    }

    pub fn lock_write_gate(&self) -> std::sync::MutexGuard<'_, ()> {
        match self.write_gate.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    fn lock_pipeline_inner(&self) -> MutexGuard<'_, PipelineInner> {
        match self.pipeline_inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    /// Wait on the pipeline condvar for at most `dur`: wakes at least
    /// every `dur` so a cancellation check can run between slices
    /// instead of blocking until the next completion notification.
    fn wait_pipeline_inner_timed<'a>(
        &self,
        inner: MutexGuard<'a, PipelineInner>,
        dur: Duration,
    ) -> MutexGuard<'a, PipelineInner> {
        match self.pipeline_cond.wait_timeout(inner, dur) {
            Ok((g, _)) => g,
            Err(p) => p.into_inner().0,
        }
    }

    /// Take the pipeline submit lock. The holder reserves `start_row`s
    /// AND enqueues the write(s) to the bridge before releasing it,
    /// which makes Raft log order equal reservation order (see the
    /// `PipelineInner` docs). Held only for the (fast) reserve +
    /// enqueue, never across the commit/apply wait.
    pub fn lock_pipeline_submit(&self) -> MutexGuard<'_, ()> {
        match self.pipeline_submit_lock.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    /// Leader/failed precheck shared by serial and pipelined writes.
    pub fn ensure_leader_for_write(&self) -> Result<()> {
        if self.is_failed() {
            return Err(Error::NotLeader(format!(
                "node {} is in raft failed-stop state ({}); writes refused",
                self.self_id,
                self.failed_reason()
                    .unwrap_or_else(|| "unknown".to_string())
            )));
        }
        if !matches!(
            self.raft.metrics().borrow().state,
            openraft::ServerState::Leader
        ) {
            return Err(self.not_leader_error());
        }
        Ok(())
    }

    /// Reserve positional `start_row`s for `partitions`
    /// ((table, date, rows) each) and return one start row per
    /// partition, in order. CALLER MUST HOLD
    /// [`Self::lock_pipeline_submit`].
    ///
    /// Seeding a missing (table, date) counter — first write after
    /// the pipeline went idle, after a poison drain, or for a newly
    /// seen partition — first waits until this leader's SM has
    /// applied its whole log, then reads the visible count via
    /// `visible`. Counters are cleared whenever the pipeline drains
    /// to zero in-flight (see [`Self::pipeline_complete`]), so a
    /// stale counter from a previous leadership term can never be
    /// reused without reseeding.
    pub fn pipeline_reserve(
        &self,
        state: &ReplState,
        partitions: &[(String, Date, u64)],
        visible: &dyn Fn(&str, Date) -> Result<u64>,
    ) -> Result<Vec<u64>> {
        self.pipeline_reserve_cancellable(state, partitions, visible, &|| Ok(()))
    }

    /// [`Self::pipeline_reserve`] with a cancellation check between
    /// waits (before anything is reserved, so a cancelled statement
    /// leaves no counter state behind). The check is the statement's
    /// cancel token, whose deadline is absolute: stacked waits in one
    /// statement share it instead of stacking fresh budgets.
    pub fn pipeline_reserve_cancellable(
        &self,
        state: &ReplState,
        partitions: &[(String, Date, u64)],
        visible: &dyn Fn(&str, Date) -> Result<u64>,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<Vec<u64>> {
        let mut inner = self.lock_pipeline_inner();
        loop {
            check()?;
            if inner.barrier {
                inner = self.wait_pipeline_inner_timed(inner, Duration::from_millis(200));
                continue;
            }
            if inner.poisoned && inner.total_in_flight() > 0 {
                inner = self.wait_pipeline_inner_timed(inner, Duration::from_millis(200));
                continue;
            }
            if inner.poisoned {
                // Drained but poisoned: resync counters against the
                // fully-applied log before anyone reserves again.
                drop(inner);
                self.wait_applied_through_log_cancellable(state, check)?;
                check()?;
                inner = self.lock_pipeline_inner();
                if inner.barrier || (inner.poisoned && inner.total_in_flight() > 0) {
                    continue;
                }
                inner.entries.clear();
                inner.poisoned = false;
                continue;
            }
            let missing = partitions
                .iter()
                .any(|(t, d, _)| !inner.entries.contains_key(&(t.clone(), *d)));
            if !missing {
                break;
            }
            // Seed missing counters from visible counts. The SM must
            // first apply everything in the log (a just-elected leader
            // may hold committed-but-unapplied entries): waiting here
            // — under the submit lock, inner lock dropped — cannot
            // deadlock because completers and the SM apply task need
            // only the inner lock / no locks.
            drop(inner);
            self.wait_applied_through_log_cancellable(state, check)?;
            check()?;
            inner = self.lock_pipeline_inner();
            if inner.barrier || inner.poisoned {
                continue;
            }
            // Phase 7f F: collect every visible count BEFORE
            // seeding any entry, so a count error (e.g. corrupt
            // partition) fails the reservation with no partial
            // counter state left behind.
            let mut seeds: Vec<((String, Date), u64)> = Vec::with_capacity(partitions.len());
            for (t, d, _) in partitions {
                seeds.push(((t.clone(), *d), visible(t, *d)?));
            }
            for (key, next_start) in seeds {
                inner.entries.entry(key).or_insert_with(|| PipeEntry {
                    next_start,
                    in_flight: 0,
                });
            }
            break;
        }
        let mut starts = Vec::with_capacity(partitions.len());
        for (t, d, rows) in partitions {
            let e = inner
                .entries
                .get_mut(&(t.clone(), *d))
                .expect("pipeline_reserve: key seeded or present");
            starts.push(e.next_start);
            e.next_start = e.next_start.saturating_add(*rows);
            e.in_flight += 1;
        }
        Ok(starts)
    }

    /// Seed the positional counter for one `(table, date)` key with
    /// an explicit next-`start_row` (no-op if an entry already
    /// exists). Used by the chunked mem-DELETE commit at the moment
    /// its marker is proposed (write gate + pipeline barrier held,
    /// counters just cleared by the barrier): the marker will
    /// physically shrink the mem partition when the SM applies it,
    /// but the commit+apply await runs off-gate, so an INSERT
    /// reserving in that window must seed from the post-shrink
    /// count, not the still-unshrunk physical count its `start_row`
    /// would then be rejected as a log gap at apply. The marker is
    /// ahead of such INSERTs in log order and applies first.
    pub fn pipeline_seed_entry(&self, table: &str, date: Date, value: u64) {
        let mut inner = self.lock_pipeline_inner();
        inner
            .entries
            .entry((table.to_string(), date))
            .or_insert(PipeEntry {
                next_start: value,
                in_flight: 0,
            });
    }

    /// Record completion of one reserved submission (one entry per
    /// (table, date) key, duplicates allowed). `ok=false` poisons
    /// the pipeline: the next reserver drains, resyncs via
    /// `wait_applied_through_log`, clears counters, and reseeds.
    /// When the last in-flight write completes the counters are
    /// cleared unconditionally, so the next submission always
    /// reseeds from visible counts after an applied-through-log wait.
    pub fn pipeline_complete(&self, keys: &[(String, Date)], ok: bool) {
        {
            let mut inner = self.lock_pipeline_inner();
            for key in keys {
                if let Some(e) = inner.entries.get_mut(key) {
                    e.in_flight = e.in_flight.saturating_sub(1);
                }
            }
            if !ok {
                inner.poisoned = true;
            }
            if inner.total_in_flight() == 0 {
                inner.entries.clear();
            }
        }
        self.pipeline_cond.notify_all();
    }

    /// Begin a DDL barrier: block new pipeline reservations, wait
    /// for every in-flight pipelined append to complete, wait for
    /// the SM to apply the whole log, and clear the counters. The
    /// returned guard ends the barrier on drop (RAII, so early
    /// returns in DDL planning still end it). Callers (CREATE /
    /// DROP / SEAL / CLOSE) take the write gate first, then this
    /// barrier, then propose serially via `propose_blocking` while
    /// holding the guard — pipelined appends can neither slip a
    /// stale `start_row` past the DDL nor interleave with it.
    pub fn pipeline_barrier_begin(&self, state: &ReplState) -> Result<PipelineBarrierGuard<'_>> {
        self.pipeline_barrier_begin_cancellable(state, &|| Ok(()))
    }

    /// [`Self::pipeline_barrier_begin`] with a cancellation check
    /// between waits (submit-lock queue, drain, and the apply wait),
    /// honoured only before the barrier's serial section proposes
    /// anything. On a cancel error the barrier flag is cleared (when
    /// it was already set) and the submit lock drops with the guard,
    /// leaving the pipeline exactly as it was.
    pub fn pipeline_barrier_begin_cancellable(
        &self,
        state: &ReplState,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<PipelineBarrierGuard<'_>> {
        let submit = loop {
            match self.pipeline_submit_lock.try_lock() {
                Ok(g) => break g,
                Err(std::sync::TryLockError::Poisoned(p)) => break p.into_inner(),
                Err(std::sync::TryLockError::WouldBlock) => {
                    check()?;
                    std::thread::sleep(Duration::from_millis(1));
                }
            }
        };
        check()?;
        {
            let mut inner = self.lock_pipeline_inner();
            while inner.total_in_flight() > 0 {
                inner = self.wait_pipeline_inner_timed(inner, Duration::from_millis(200));
                check()?;
            }
            inner.barrier = true;
        }
        if let Err(e) = self.wait_applied_through_log_cancellable(state, check) {
            let mut inner = self.lock_pipeline_inner();
            inner.barrier = false;
            self.pipeline_cond.notify_all();
            return Err(e);
        }
        {
            let mut inner = self.lock_pipeline_inner();
            inner.entries.clear();
            inner.poisoned = false;
        }
        Ok(PipelineBarrierGuard {
            rt: self,
            _submit: submit,
        })
    }

    /// Enqueue one statement for pipelined proposal WITHOUT waiting
    /// for commit/apply; returns the reply receiver. The bridge
    /// issues `client_write_ff` sends in enqueue order, so callers
    /// that reserve start rows under the submit lock keep log order
    /// == reservation order. Await with
    /// [`Self::await_pipeline_reply`].
    pub fn pipeline_submit(
        &self,
        entries: Vec<RecordKind>,
    ) -> Result<std::sync::mpsc::Receiver<Result<u64>>> {
        self.ensure_leader_for_write()?;
        // Atomic-statement record capture (keyed upsert / CTAS
        // publish): buffer the entries instead of proposing; the
        // flush proposes them as ONE Raft entry. The receiver is
        // preloaded with a dummy index 0 — capture-aware callers
        // (the append path) complete their pipeline reservation and
        // skip commit/apply waits while capture is active.
        if crate::sql::keyed::capture_active() {
            crate::sql::keyed::capture_push(RecordKind::Batch { entries });
            let (tx, rx) = std::sync::mpsc::channel();
            let _ = tx.send(Ok(0));
            return Ok(rx);
        }
        let kind = if entries.len() == 1 {
            entries.into_iter().next().unwrap_or(RecordKind::Noop)
        } else {
            RecordKind::Batch { entries }
        };
        let body = encode_payload(&kind)?;
        let mut data = Vec::with_capacity(1 + body.len());
        data.push(kind_byte_of(&kind));
        data.extend_from_slice(&body);
        let (tx, rx) = std::sync::mpsc::channel();
        self.bridge_tx
            .send(BridgeMsg::Write {
                data: RaftData(data),
                reply: tx,
            })
            .map_err(|_| {
                Error::OutcomeUnknown("raft bridge loop stopped; outcome unknown".to_string())
            })?;
        Ok(rx)
    }

    /// Await a [`Self::pipeline_submit`] reply with the standard
    /// write-confirmation timeout.
    pub fn await_pipeline_reply(&self, rx: std::sync::mpsc::Receiver<Result<u64>>) -> Result<u64> {
        match rx.recv_timeout(self.write_timeout + Duration::from_secs(30)) {
            Ok(res) => res,
            Err(_) => Err(Error::OutcomeUnknown(
                "raft write confirmation timed out internally; outcome unknown — re-read the linearizable count before retrying".to_string(),
            )),
        }
    }

    fn leader_name(&self, leader_id: Option<u64>) -> String {
        match leader_id {
            Some(id) => match self.peers.get(&id) {
                Some(addr) => format!("leader {id} at {addr}"),
                None => format!("leader {id}"),
            },
            None => "leader unknown".to_string(),
        }
    }

    fn not_leader_error(&self) -> Error {
        let m = self.raft.metrics().borrow().clone();
        Error::NotLeader(format!(
            "node {} is not the raft leader (state={:?}); current {}",
            self.self_id,
            m.state,
            self.leader_name(m.current_leader)
        ))
    }

    /// Block until this leader's state machine has applied every
    /// entry currently in its log. A newly elected leader may hold
    /// committed-but-unapplied entries; planning a statement against
    /// the visible catalog/row counts before they apply would compute
    /// stale positional `start_row`s (the batch then applies as a
    /// fully-overlapping skip — acked but silently lost) or stale
    /// table-existence answers. Caller holds the write gate; the SM
    /// apply task progresses independently of the gate.
    pub fn wait_applied_through_log(&self, state: &ReplState) -> Result<()> {
        self.wait_applied_through_log_cancellable(state, &|| Ok(()))
    }

    /// [`Self::wait_applied_through_log`] with a cancellation check
    /// before the first slice and after every <=200 ms slice. The
    /// check is the statement's cancel token: its deadline is
    /// absolute (armed at statement start), so the stacked waits of
    /// one statement share one deadline instead of stacking fresh
    /// `write_timeout + 30 s` budgets, and a cancel/timeout returns
    /// the token's `Cancelled` error (SQLSTATE 57014) with the
    /// statement not proposed. With no token deadline the internal
    /// bound is unchanged.
    pub fn wait_applied_through_log_cancellable(
        &self,
        state: &ReplState,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<()> {
        let deadline = std::time::Instant::now() + self.write_timeout + Duration::from_secs(30);
        loop {
            check()?;
            let applied = state.applied_seq();
            let last = state.wal().map(|w| w.last_seq()).unwrap_or(0);
            if applied >= last {
                return Ok(());
            }
            if self.core_stopped() {
                return Err(Error::NotLeader(
                    "raft core stopped; statement not proposed".to_string(),
                ));
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                return Err(Error::OutcomeUnknown(format!(
                    "leader state machine lagging (applied_seq={applied} < wal_last_seq={last}); \
                     statement not proposed — retry after re-reading"
                )));
            }
            // Phase 7b: condvar wait (set_applied notifies) instead of
            // a 5 ms poll; slice the wait so a growing log tail is
            // re-read promptly.
            let remain = deadline - now;
            state.wait_for_seq(last, remain.min(Duration::from_millis(200)));
        }
    }

    /// Propose one statement (already-built `RecordKind` entries:
    /// a single entry, or a `Batch` when several) and wait until it
    /// is committed AND applied on this leader. Caller must hold the
    /// write gate. Errors: `NotLeader` when this node is not (or is
    /// no longer) the leader; `OutcomeUnknown` when the write may
    /// have committed but confirmation timed out or the node failed.
    pub fn propose_blocking(&self, entries: Vec<RecordKind>) -> Result<u64> {
        let rx = self.pipeline_submit(entries)?;
        self.await_pipeline_reply(rx)
    }

    /// Linearizable-leader-read gate for SELECTs. No-op on followers
    /// and when read mode is `none`.
    pub fn ensure_leader_read_blocking(&self) -> Result<()> {
        if self.read_mode == RaftReadMode::None {
            return Ok(());
        }
        if self.is_failed() {
            return Err(Error::NotLeader(format!(
                "node {} is in raft failed-stop state; reads refused",
                self.self_id
            )));
        }
        let m = self.raft.metrics().borrow().clone();
        if !matches!(m.state, openraft::ServerState::Leader) {
            return Ok(());
        }
        if self.read_mode == RaftReadMode::Lease {
            if let Some(ms) = m.millis_since_quorum_ack {
                if ms < (self.election_timeout_min_ms * 3 / 4).max(1) {
                    return Ok(());
                }
            }
            // Lease stale/absent: fall back to ReadIndex confirmation.
        }
        let (tx, rx) = std::sync::mpsc::channel();
        if self.bridge_tx.send(BridgeMsg::Read { reply: tx }).is_err() {
            return Err(Error::NotLeader("raft bridge loop stopped".to_string()));
        }
        let wait = self
            .write_timeout
            .max(Duration::from_millis(
                self.election_timeout_max_ms.saturating_mul(2),
            ))
            .max(Duration::from_secs(2));
        match rx.recv_timeout(wait + Duration::from_secs(10)) {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(e)) => Err(e),
            Err(_) => Err(Error::NotLeader(
                "leader read confirmation timed out; refusing potentially stale read".to_string(),
            )),
        }
    }

    /// Async admin operation via the bridge loop (`add-node`,
    /// `remove-node`, `snapshot`/`compact`). Returns the reply text.
    ///
    /// This must stay fully async: the bridge loop is an async task
    /// on the same runtime, so blocking an async worker on a sync
    /// reply channel strands the bridge task's wakeup in that
    /// worker's local run queue (idle workers do not steal it while
    /// parked) and the operation hangs forever — the pre-fix
    /// `add-node`/`remove-node`/`snapshot`/`compact` admin hang.
    /// The reply therefore travels on a tokio oneshot and this
    /// future only ever pends.
    pub async fn admin_async(&self, op: &str, arg: &str) -> std::result::Result<String, String> {
        if self.is_failed() {
            return Err(format!(
                "error: node {} is in raft failed-stop state",
                self.self_id
            ));
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.bridge_tx
            .send(BridgeMsg::Admin {
                op: op.to_string(),
                arg: arg.to_string(),
                reply: tx,
            })
            .map_err(|_| "error: raft bridge loop stopped".to_string())?;
        match rx.await {
            Ok(res) => res,
            Err(_) => Err("error: raft bridge loop stopped".to_string()),
        }
    }

    /// Blocking admin operation via the bridge loop (`add-node`,
    /// `remove-node`, `snapshot`). Returns the reply text.
    ///
    /// Only for callers on a blocking thread (e.g. a
    /// `spawn_blocking` task or a plain OS thread): it drives
    /// [`Self::admin_async`] with the runtime handle captured at
    /// startup. Calling it from an async worker thread panics
    /// (tokio `block_on` in async context) instead of silently
    /// deadlocking the runtime the way the old sync-channel wait
    /// did; async callers must await [`Self::admin_async`].
    pub fn admin_blocking(&self, op: &str, arg: &str) -> std::result::Result<String, String> {
        self.handle.block_on(self.admin_async(op, arg))
    }

    pub async fn trigger_snapshot(&self) -> std::result::Result<(), String> {
        self.raft
            .trigger()
            .snapshot()
            .await
            .map_err(|e| e.to_string())
    }

    pub async fn shutdown(&self) {
        // #433: on settle-bound expiry the root may NOT be quiescent,
        // so returning normally would be silent success on a broken
        // drain claim. Fail loud instead: panic (fail-stop, like a
        // Fatal storage error) after an eprintln naming the pending
        // work. The process must exit at this boundary; an in-process
        // caller that catches the panic has been told explicitly not
        // to reopen the root. The bound is 120 s by default
        // (`ESUYO_RAFT_SHUTDOWN_SETTLE_MS`), so this is a stuck-
        // worker report, not a shutdown hang.
        if let Err(msg) = self
            .shutdown_with_settle_bound(raft_shutdown_settle_bound())
            .await
        {
            eprintln!("esuyo-server: RaftRuntime::shutdown: {msg}");
            panic!("RaftRuntime::shutdown: {msg}");
        }
    }

    /// #414 drain + #433 background settle with an explicit bound.
    /// `Err` means the bound expired with work still pending for
    /// this runtime's root (see `shutdown` for the public contract);
    /// retrying after the pending work settles returns `Ok`.
    pub(crate) async fn shutdown_with_settle_bound(
        &self,
        bound: Duration,
    ) -> std::result::Result<(), String> {
        // #414 drain, close FIRST: the core's SM worker can still
        // dispatch queued batches after `raft.shutdown()` returns,
        // so refuse new guarded work atomically before stopping
        // the core — a queued apply that starts after the drain
        // check would otherwise touch root files the next
        // incarnation is about to heal-cut.
        self.apply_tracker.close();
        let _ = self.raft.shutdown().await;
        // #414 drain: `raft.shutdown()` stops the core but does not
        // join an SM apply already dispatched to a blocking thread
        // (overlap verification pins column mmaps there) nor a
        // detached snapshot build. Wait for every in-flight
        // apply/install/build that began before the close to
        // finish before returning, so the previous incarnation is
        // fully stopped — no reader or writer of the root files
        // remains — before the next incarnation opens the root and
        // its startup heal may cut column files in place below the
        // previous physical length.
        self.apply_tracker.wait_drained().await;
        // #433: applies schedule background seal/vacuum publishes on
        // PROCESS-GLOBAL workers outside ApplyTracker (the review
        // reproduced a publish landing after shutdown returned).
        // Close-first + drain above means no new job can be
        // scheduled by this incarnation's applies; now stop the
        // tier mover, unregister the vacuum sweep for this root,
        // settle seal/vacuum jobs, and wait out the detached
        // checkpoint worker — all bounded by ONE deadline, on a
        // blocking thread so no async worker is parked behind it.
        let deadline = std::time::Instant::now() + bound;
        let root = self.root.clone();
        let tier_registry = self.tier_registry.clone();
        let state = Arc::clone(&self.state);
        match tokio::task::spawn_blocking(move || {
            settle_shutdown_bg_work(&root, &tier_registry, &state, deadline)
        })
        .await
        {
            Ok(result) => result,
            Err(e) => Err(format!(
                "shutdown settle task failed to join: {e}; root may not be quiescent"
            )),
        }
    }

    /// #414 drain observability: in-flight applies/installs right
    /// now, and how many have finished since node start. Tests use
    /// these to prove `shutdown` returns only after a parked apply
    /// has completed (finished count advances after shutdown
    /// returns only on a tree without the drain).
    pub fn apply_in_flight(&self) -> u64 {
        self.apply_tracker.active_count()
    }

    pub fn applies_finished(&self) -> u64 {
        self.apply_tracker.finished_count()
    }

    /// Follower side of the chunked snapshot transfer (snap1): one
    /// chunk per RPC. Returns the response frame like `raft_rpc`.
    /// Errors are plain strings (the connection closes with an error
    /// frame and the leader retries the whole transfer): a corrupt
    /// chunk or package must never become a Fatal storage error that
    /// stops this node's Raft core — only a fully validated package
    /// reaches `install_full_snapshot`.
    async fn handle_snapshot_chunk(
        &self,
        body: &[u8],
    ) -> std::result::Result<(u8, Vec<u8>), String> {
        type SnapRes = std::result::Result<openraft::raft::SnapshotResponse<u64>, Fatal<u64>>;
        let mut r = net::Reader::new(body);
        let ver = r.u8().map_err(|e| e.to_string())?;
        if ver != SNAPSHOT_CHUNK_VERSION {
            return Err(format!(
                "unsupported raft snapshot chunk version {ver} \
                 (expected {SNAPSHOT_CHUNK_VERSION}); stop-all upgrade required"
            ));
        }
        let flags = r.u8().map_err(|e| e.to_string())?;
        let done = flags & 2 != 0;
        let vote_len = r.u32().map_err(|e| e.to_string())? as usize;
        let vote_bytes = r.take(vote_len).map_err(|e| e.to_string())?;
        let vote: Vote<u64> =
            serde_json::from_slice(vote_bytes).map_err(|e| format!("bad snapshot vote: {e}"))?;
        let meta_len = r.u32().map_err(|e| e.to_string())? as usize;
        let meta_bytes = r.take(meta_len).map_err(|e| e.to_string())?;
        let meta: SnapshotMeta<u64, BasicNode> =
            serde_json::from_slice(meta_bytes).map_err(|e| format!("bad snapshot meta: {e}"))?;
        let tl_len = r.u32().map_err(|e| e.to_string())? as usize;
        let tl_bytes = r.take(tl_len).map_err(|e| e.to_string())?;
        let offset = r.u64().map_err(|e| e.to_string())?;
        let total_len = r.u64().map_err(|e| e.to_string())?;
        let data_len = r.u32().map_err(|e| e.to_string())? as usize;
        let chunk_crc = r.u32().map_err(|e| e.to_string())?;
        let data = r.rest().to_vec();
        if data.len() != data_len {
            return Err(format!(
                "snapshot chunk length mismatch (header {data_len}, frame {})",
                data.len()
            ));
        }
        // Chunk CRC over offset||total||flags||data.
        let mut hasher = crate::partition::Crc32cStream::new();
        hasher.update(&offset.to_le_bytes());
        hasher.update(&total_len.to_le_bytes());
        hasher.update(&[flags]);
        hasher.update(&data);
        if hasher.finish() != chunk_crc {
            self.faults.note_snapshot_chunk_crc_refusal();
            eprintln!(
                "snap1: snapshot chunk crc mismatch at offset {offset} \
                 (computed {:08x} != header {chunk_crc:08x}); transfer aborted",
                hasher.finish()
            );
            // Abort any in-flight receive; the leader restarts the
            // whole transfer on a fresh connection.
            if let Ok(mut g) = self.snapshot_recv.lock() {
                *g = None;
            }
            self.snapshot_receive_end();
            return Err(format!(
                "snapshot chunk crc mismatch at offset {offset} \
                 (computed {:08x} != header {chunk_crc:08x}); transfer aborted",
                hasher.finish()
            ));
        }
        let my_vote = self.raft.metrics().borrow().vote;
        if vote < my_vote {
            // Stale leader: reply with our higher vote; the sender
            // aborts the transfer.
            let res: SnapRes = Ok(openraft::raft::SnapshotResponse::new(my_vote));
            let payload = serde_json::to_vec(&res).map_err(|e| e.to_string())?;
            return Ok((net::MSG_RAFT_SNAPSHOT_CHUNK_RESP, payload));
        }
        // Fresh receive state at offset 0 (also aborts any previous
        // transfer — its receive file is unlinked on drop).
        if offset == 0 {
            // Issue #405: the legacy sender term->leader bytes
            // (`tl_bytes`, always empty from a v10 sender) are
            // ignored — frame v3 carries each entry's leader id.
            let _ = tl_len;
            let _ = tl_bytes;
            let boxed = self
                .raft
                .begin_receiving_snapshot()
                .await
                .map_err(|e| e.to_string())?;
            let data_file = *boxed;
            let writer = std::fs::OpenOptions::new()
                .write(true)
                .open(data_file.path())
                .map_err(|e| format!("open snapshot receive file: {e}"))?;
            let mut g = match self.snapshot_recv.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            *g = Some(SnapshotRecvState {
                snapshot_id: meta.snapshot_id.clone(),
                total_len,
                offset: 0,
                data: data_file,
                writer,
                last_chunk_at: Instant::now(),
            });
            drop(g);
            // #266: do not campaign while this transfer is in flight
            // (see `snapshot_receive_begin`). Restored on install,
            // on every abort path below, and by the watcher's
            // inactivity abandonment.
            self.snapshot_receive_begin();
        }
        // Append this chunk under the lock (bounded sync write).
        let mut finished: Option<(FileSnapshotData, u64)> = None;
        {
            let mut g = match self.snapshot_recv.lock() {
                Ok(g) => g,
                Err(p) => p.into_inner(),
            };
            let st = match g.as_mut() {
                Some(st) => st,
                None => {
                    drop(g);
                    self.snapshot_receive_end();
                    return Err(
                        "snapshot chunk without a preceding first chunk; transfer aborted"
                            .to_string(),
                    );
                }
            };
            if st.snapshot_id != meta.snapshot_id
                || st.offset != offset
                || st.total_len != total_len
            {
                let msg = format!(
                    "snapshot chunk mismatch (state id={} offset={} total={} vs chunk id={} offset={offset} total={total_len}); transfer aborted",
                    st.snapshot_id, st.offset, st.total_len, meta.snapshot_id
                );
                *g = None;
                drop(g);
                self.snapshot_receive_end();
                return Err(msg);
            }
            let write_res = st.writer.write_all(&data);
            if let Err(e) = write_res {
                // Abort the receive and release its suppression
                // (#332 round 2): returning with the state (and the
                // elect(false) count) held leaked the suppression
                // until the watcher's 10 s abandonment — or forever
                // if the leader restarted the transfer (offset 0
                // overwrote the state and began a second count).
                *g = None;
                drop(g);
                self.snapshot_receive_end();
                return Err(format!("write snapshot chunk: {e}"));
            }
            st.offset += data.len() as u64;
            st.last_chunk_at = Instant::now();
            if done {
                let st = g.take().expect("receive state present");
                finished = Some((st.data, st.offset));
                // `st.writer` drops here, closing the file.
            }
        }
        if !done {
            let res: SnapRes = Ok(openraft::raft::SnapshotResponse::new(my_vote));
            let payload = serde_json::to_vec(&res).map_err(|e| e.to_string())?;
            return Ok((net::MSG_RAFT_SNAPSHOT_CHUNK_RESP, payload));
        }
        let (mut data_file, received) = finished.expect("done chunk finishes receive");
        if received != total_len {
            self.snapshot_receive_end();
            return Err(format!(
                "snapshot transfer truncated: received {received} of {total_len} bytes"
            ));
        }
        data_file.set_len(received);
        // Full streaming validation before install (snap1): a bad
        // package is refused retryably, never installed, never Fatal.
        if let Err(e) = validate_package_file(data_file.path()) {
            self.snapshot_receive_end();
            return Err(format!(
                "snapshot package validation failed: {e}; refusing install"
            ));
        }
        // #304: a CRC-valid package from another cluster (different
        // secret) is refused here too — retryable, never installed,
        // no fail-stop; the leader keeps asking with its own
        // packages.
        if let Err(e) = self.check_snapshot_cluster_tag(data_file.path()) {
            self.snapshot_receive_end();
            return Err(e);
        }
        let snap_id = meta.snapshot_id.clone();
        let snapshot = Snapshot {
            meta,
            snapshot: Box::new(data_file),
        };
        let res = self.raft.install_full_snapshot(vote, snapshot).await;
        // Transfer over (installed or refused): campaigns allowed
        // again unless fenced (#266, see `snapshot_receive_end`).
        self.snapshot_receive_end();
        if res.is_ok() {
            eprintln!(
                "snap1: snapshot transfer complete and installed ({received} bytes, \
                 snapshot {snap_id})"
            );
        }
        let payload = serde_json::to_vec(&res).map_err(|e| e.to_string())?;
        Ok((net::MSG_RAFT_SNAPSHOT_CHUNK_RESP, payload))
    }

    /// Server-side Raft RPC dispatch (one RPC per connection). Returns
    /// `(response_frame_type, payload)`; payload is the serde JSON of
    /// the openraft `Result<_, RaftError/Fatal>`.
    pub async fn raft_rpc(
        &self,
        ty: u8,
        body: &[u8],
    ) -> std::result::Result<(u8, Vec<u8>), String> {
        if ty == net::MSG_RAFT_APPEND_REQ {
            let prof = RaftProfileTimer::new();
            let rpc: openraft::raft::AppendEntriesRequest<TypeConfig> =
                serde_json::from_slice(body).map_err(|e| format!("bad append-entries rpc: {e}"))?;
            let leader_term = rpc.vote.leader_id().term;
            let leader_commit = rpc.leader_commit;
            // Where this log matches the leader's if the append succeeds.
            let matched = rpc.entries.last().map(|e| e.log_id).or(rpc.prev_log_id);
            // #332: do not campaign while this AppendEntries is in
            // flight. The core processing below includes the WAL
            // append + fsync wait; if that runs past the election
            // timeout the vote timer ages even though the leader is
            // alive and retrying (its retries queue behind this
            // append), and campaigning on completion would inflate
            // the term and depose the leader. Suppression ends when
            // the core answers; queued retries then touch the vote
            // timer before the next tick is processed. The
            // processing-delay hook (test-only) sits inside the
            // suppressed window to simulate the slow append.
            self.election_suppress_begin();
            let processing_delay = self.faults.append_processing_delay();
            if !processing_delay.is_zero() {
                tokio::time::sleep(processing_delay).await;
            }
            let res = self.raft.append_entries(rpc).await;
            self.election_suppress_end();
            prof.record(RAFT_PROFILE_RPC_SERVER_HANDLE);
            // Test-only (#332): late ack after the core already
            // appended — the leader must retry the tail itself.
            let response_delay = self.faults.take_append_response_delay_once();
            if !response_delay.is_zero() {
                tokio::time::sleep(response_delay).await;
            }
            if matches!(res, Ok(openraft::raft::AppendEntriesResponse::Success))
                && self.meta.snapshot().fenced
                && fence_can_lift(leader_term, leader_commit, matched)
            {
                self.meta
                    .update(|m| {
                        m.fenced = false;
                        m.fenced_committed = None;
                    })
                    .map_err(|e| format!("persist fence lift: {e}"))?;
                // Another AppendEntries may still be in flight and
                // suppressing; its suppression end re-enables
                // elections (the fence is lifted by then).
                if !self.election_suppressed() {
                    self.raft.runtime_config().elect(true);
                }
            }
            let payload = serde_json::to_vec(&res).map_err(|e| e.to_string())?;
            Ok((net::MSG_RAFT_APPEND_RESP, payload))
        } else if ty == net::MSG_RAFT_VOTE_REQ {
            let rpc: openraft::raft::VoteRequest<u64> =
                serde_json::from_slice(body).map_err(|e| format!("bad vote rpc: {e}"))?;
            let meta_snap = self.meta.snapshot();
            if meta_snap.fenced
                && !fenced_may_vote(
                    meta_snap.fenced_committed,
                    meta_snap.vote,
                    rpc.last_log_id,
                    rpc.vote,
                )
            {
                // Fenced (damaged-log reset): refuse the vote unless
                // the candidate's log covers this node's remembered
                // commit point (`fenced_may_vote`). With an empty log
                // this node would otherwise grant to any candidate,
                // and in a 3-node cluster that vote can be the
                // majority-maker for a stale candidate missing
                // committed entries (the node that held a committed
                // copy is exactly the one whose disk was damaged).
                // AppendEntries/snapshot RPCs still flow so the
                // leader can heal the node; the fence lifts once its
                // log reaches the leader's commit index.
                //
                // The covering-candidate exception is what breaks
                // the 2-node circular deadlock: the survivor needs
                // this node's vote to elect itself leader, and this
                // node needs that leader's AppendEntries to unfence.
                // A candidate whose log covers the fence point
                // provably contains every entry this node committed
                // before the damage, so its election cannot lose
                // committed data (see `fenced_may_vote`).
                let vote = meta_snap.vote.unwrap_or_default();
                let res: std::result::Result<openraft::raft::VoteResponse<u64>, RaftError<u64>> =
                    Ok(openraft::raft::VoteResponse::new(vote, None, false));
                let payload = serde_json::to_vec(&res).map_err(|e| e.to_string())?;
                return Ok((net::MSG_RAFT_VOTE_RESP, payload));
            }
            // Unfenced, or fenced-but-covering-candidate: fall
            // through to the Raft core, which applies its own term /
            // never-vote-twice / log-comparison rules. Granting
            // here does not lift the fence (no campaigning until
            // healed via AppendEntries, above).
            let res = self.raft.vote(rpc).await;
            let payload = serde_json::to_vec(&res).map_err(|e| e.to_string())?;
            Ok((net::MSG_RAFT_VOTE_RESP, payload))
        } else if ty == net::MSG_RAFT_SNAPSHOT_CHUNK_REQ {
            self.handle_snapshot_chunk(body).await
        } else {
            Err(format!("unknown raft rpc frame type {ty}"))
        }
    }
}

/// Maximum number of queued bridge writes coalesced into one
/// Raft log entry (Phase 7d item 6 leader batching). One log
/// entry costs one WAL fsync per node plus one AppendEntries RPC
/// round, and the leader's log store fsyncs serially, so under
/// concurrent clients the fsync — not the clients — caps commit
/// throughput. Coalescing up to this many writes into a single
/// `Batch` entry cuts the fsync/RPC count per statement
/// proportionally. `ESUYO_RAFT_WRITE_BATCH=0` disables.
fn raft_write_batch_max() -> usize {
    static MAX: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *MAX.get_or_init(|| {
        std::env::var("ESUYO_RAFT_WRITE_BATCH")
            .ok()
            .and_then(|v| v.parse::<usize>().ok())
            .unwrap_or(64)
    })
}

/// Group-commit collection window for bridge write batching
/// (Phase 7d item 6): after the first write of a batch arrives,
/// the bridge waits at most this long for more writes to queue
/// before issuing. Each client thread has one outstanding write,
/// so without a window the queue is usually empty at drain time
/// and nothing batches; with a few-ms window the concurrent
/// clients' writes land together. Costs up to this much added
/// latency per write under load (nothing when idle past the
/// first arrival). `ESUYO_RAFT_WRITE_BATCH_MS=0` = drain-only.
///
/// Default 0.5 ms (small-insert retune, was 2 ms): on the
/// bench host the 2 ms cap was hit on almost every round (writers
/// trickle in >0.5 ms apart, so the quiet period below rarely
/// fired), putting ~2 ms of pure collection latency on a ~4.5 ms
/// commit round. 0.5 ms/0.1 ms-quiet measured (medians of >=3
/// alternating reps, raft3, 10-row stmts): 8 clients 15.5k ->
/// 22.1k rows/s, 16 clients 33.7k -> 39.3k rows/s, 1 client
/// unchanged (window adaptive-off), 1-row 8 clients +22%.
/// Smaller batches than the old default, but each saved millisecond
/// of collection latency outweighs the extra fsync wave per round
/// at these client counts; the knobs remain env-tunable.
fn raft_write_batch_window() -> Duration {
    static WIN: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *WIN.get_or_init(|| {
        // Fractional ms accepted (like the quiet knob): sub-ms
        // windows are a legitimate tuning point, and silently
        // falling back to the default on "0.5" would measure the
        // wrong configuration.
        let ms = std::env::var("ESUYO_RAFT_WRITE_BATCH_MS")
            .ok()
            .and_then(|v| v.parse::<f64>().ok())
            .filter(|v| v.is_finite())
            .unwrap_or(0.5)
            .clamp(0.0, 60_000.0);
        Duration::from_secs_f64(ms / 1000.0)
    })
}

/// Quiet period for bridge write batching: after this long with no
/// new write arriving, the current batch is issued even if the
/// hard collection window (`raft_write_batch_window`) has not
/// expired. Every concurrent client has exactly one write
/// outstanding, so a round of writes arrives as a burst: once the
/// burst goes quiet the round is complete and waiting out the rest
/// of the fixed window is pure added latency on every round (the
/// old fixed 2 ms wait cost ~2 ms of every ~5 ms commit round at
/// 8 clients). Default 0.1 ms (retuned, was 0.5 ms — see
/// `raft_write_batch_window`): with the 0.5 ms hard window the
/// quiet period is the usual stop, keeping collection latency
/// near the burst-arrival spacing. A straggler arriving after the quiet gap simply
/// starts the next batch — correctness is unaffected (receive
/// order == reservation order either way), and the hard window
/// still caps total collection delay when arrivals keep coming.
/// `ESUYO_RAFT_WRITE_BATCH_QUIET_MS=0` (or >= the hard window)
/// reproduces drain-only / fixed-window collection respectively.
fn raft_write_batch_quiet() -> Duration {
    static QUIET: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
    *QUIET.get_or_init(|| {
        let ms = std::env::var("ESUYO_RAFT_WRITE_BATCH_QUIET_MS")
            .ok()
            .and_then(|v| v.parse::<f64>().ok())
            .filter(|v| v.is_finite())
            .unwrap_or(0.1)
            .clamp(0.0, 60_000.0);
        Duration::from_secs_f64(ms / 1000.0)
    })
}

/// When to stop collecting a write batch: at the hard deadline
/// (first arrival + window), or `quiet` after the last write
/// arrival, whichever comes first.
fn batch_stop_at(
    hard_deadline: tokio::time::Instant,
    last_arrival: tokio::time::Instant,
    quiet: Duration,
) -> tokio::time::Instant {
    hard_deadline.min(last_arrival + quiet)
}

/// Coalesce encoded write payloads (`[kind_byte][payload]` per
/// statement, as built by `pipeline_submit`) into one `Batch`
/// log entry's payload. Nested `Batch` kinds are flattened —
/// apply iterates entries in order either way.
///
/// This splices the already-encoded bytes instead of decoding
/// every statement's columns and re-encoding them: the `Batch`
/// payload is `[u32 count]` followed by `[kind u8][len u32]
/// [payload]` frames, which is exactly how a single write's
/// `[kind][payload]` bytes re-frame, and a nested batch's frames
/// copy verbatim. The bridge runs on an async worker, so the old
/// decode+encode of every coalesced statement (allocating every
/// column vector twice) sat directly on the commit path of each
/// batch. `None` on any malformed input (the caller then issues
/// the writes singly, exactly as before batching).
fn combine_write_datas<'a>(datas: impl IntoIterator<Item = &'a RaftData>) -> Option<RaftData> {
    let datas: Vec<&RaftData> = datas.into_iter().collect();
    if datas.len() <= 1 {
        return None;
    }
    let mut frames: Vec<u8> = Vec::new();
    let mut count: u32 = 0;
    for data in &datas {
        let (kind_byte, payload) = data.0.split_first()?;
        if *kind_byte == KIND_BATCH {
            // Nested batch: copy its subentry frames verbatim
            // after checking the declared count matches the
            // bytes actually present.
            let mut rest = payload;
            let declared = rest.get(..4)?;
            let declared = u32::from_le_bytes(declared.try_into().ok()?) as usize;
            rest = rest.get(4..)?;
            let mut seen = 0usize;
            while !rest.is_empty() {
                let (sub_kind, frame) = rest.split_first()?;
                if *sub_kind == KIND_BATCH || *sub_kind == KIND_RAFT_MEMBERSHIP {
                    return None;
                }
                let len_bytes = frame.get(..4)?;
                let len = u32::from_le_bytes(len_bytes.try_into().ok()?) as usize;
                let frame_len = 5usize.checked_add(len)?;
                let whole = rest.get(..frame_len)?;
                frames.extend_from_slice(whole);
                rest = rest.get(frame_len..)?;
                seen += 1;
            }
            if seen != declared || seen == 0 {
                return None;
            }
            count = count.checked_add(seen as u32)?;
        } else {
            // Membership records must never ride inside a Batch
            // (the encoder rejects them there); fall back to
            // issuing this write singly.
            if *kind_byte == KIND_RAFT_MEMBERSHIP {
                return None;
            }
            frames.push(*kind_byte);
            frames.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            frames.extend_from_slice(payload);
            count = count.checked_add(1)?;
        }
    }
    if count == 0 || count > 100_000 {
        return None;
    }
    let mut data = Vec::with_capacity(1 + 4 + frames.len());
    data.push(KIND_BATCH);
    data.extend_from_slice(&count.to_le_bytes());
    data.extend_from_slice(&frames);
    Some(RaftData(data))
}

/// Per-reply copy of a bridge write result. The bridge only
/// produces `Ok` / `NotLeader` / `Repl` / `OutcomeUnknown`, all
/// rebuilt here with their message preserved (`Error` itself is
/// not `Clone`).
fn clone_write_result(r: &Result<u64>) -> Result<u64> {
    match r {
        Ok(v) => Ok(*v),
        Err(Error::NotLeader(m)) => Err(Error::NotLeader(m.clone())),
        Err(Error::Repl(m)) => Err(Error::Repl(m.clone())),
        Err(Error::OutcomeUnknown(m)) => Err(Error::OutcomeUnknown(m.clone())),
        Err(e) => Err(Error::Repl(e.to_string())),
    }
}

/// Record the failed-stop exactly once: the first caller wins the
/// reason slot and prints the single loud log line every later
/// watcher tick / bridge reply would otherwise have to repeat.
/// The stored reason always carries the underlying Fatal display
/// (e.g. the StorageError naming the apply/log/snapshot operation
/// and its io cause), never just a channel error.
fn note_raft_failed_stop(
    failed: &AtomicBool,
    failed_reason: &RwLock<Option<String>>,
    self_id: u64,
    cause: &str,
) {
    if !failed.swap(true, Ordering::SeqCst) {
        let reason = format!("raft fatal: {cause}");
        match failed_reason.write() {
            Ok(mut g) => *g = Some(reason.clone()),
            Err(p) => *p.into_inner() = Some(reason.clone()),
        }
        eprintln!("esuyo-server: raft node {self_id} failed-stop: {reason}");
    }
}

/// Best-effort recovery of the Fatal that stopped the Raft core,
/// for the bridge paths where the raw oneshot only reports
/// "channel closed". OpenRaft records the stopping error in the
/// metrics `running_state`; poll briefly for it (the core may not
/// have published it yet when the responder was dropped), mirroring
/// OpenRaft's own bounded wait in `get_core_stopped_error_bounded`.
/// A panicked core never sets `running_state`, so on timeout fall
/// back to a generic cause — the panic message itself is printed
/// to stderr by the panic hook.
async fn core_fatal_cause(raft: &RaftHandle) -> String {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
    loop {
        let cause = {
            let m = raft.metrics();
            let borrowed = m.borrow();
            match &borrowed.running_state {
                Err(f) => Some(format!("{f}")),
                Ok(_) => None,
            }
        };
        if let Some(c) = cause {
            return c;
        }
        if tokio::time::Instant::now() >= deadline {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    "raft core stopped without a fatal detail in metrics (see node log for a panic)".to_string()
}

fn bridge_loop(
    raft: RaftHandle,
    mut rx: tokio::sync::mpsc::UnboundedReceiver<BridgeMsg>,
    write_timeout: Duration,
    self_id: u64,
    peers: BTreeMap<u64, String>,
    failed: Arc<AtomicBool>,
    failed_reason: Arc<RwLock<Option<String>>>,
) {
    let rt = tokio::runtime::Handle::current();
    let batch_max = raft_write_batch_max();
    rt.clone().spawn(async move {
        // Non-write messages pulled aside while draining a write
        // batch are processed next, before any new recv, so
        // bridge ordering is preserved.
        let mut pending: std::collections::VecDeque<BridgeMsg> = std::collections::VecDeque::new();
        // Adaptive batch window: on while batches form, off after
        // 8 consecutive single-write batches so an idle/single
        // client never pays the collection latency. A drain that
        // finds >1 queued writes turns it back on immediately.
        let mut window_on = true;
        let mut single_streak: u32 = 0;
        while let Some(msg) = match pending.pop_front() {
            Some(m) => Some(m),
            None => rx.recv().await,
        } {
            match msg {
                BridgeMsg::Write { data, reply } => {
                    // Phase 7b pipelining: issue the fire-forget send
                    // HERE, in bridge receive order (this is what
                    // makes Raft log order equal the callers'
                    // start_row reservation order), then await
                    // commit+apply concurrently per write in its own
                    // task. The previous serial `client_write` await
                    // head-of-line blocked every later write behind
                    // the slowest commit.
                    //
                    // Phase 7d item 6 batching: coalesce writes
                    // arriving within a short group-commit window
                    // into ONE `Batch` log entry, so a contended
                    // leader pays one WAL fsync + one AppendEntries
                    // round per batch instead of per statement.
                    // Receive order is preserved (entries flatten
                    // in queue order), so reservation order == log
                    // order still holds; every waiter in the batch
                    // is answered with the batch entry's result.
                    let mut batch: Vec<(RaftData, std::sync::mpsc::Sender<Result<u64>>)> =
                        vec![(data, reply)];
                    let prof_collect = RaftProfileTimer::new();
                    if batch_max > 1 {
                        let window = if window_on {
                            raft_write_batch_window()
                        } else {
                            Duration::ZERO
                        };
                        // Collection stops at the hard window OR
                        // after a quiet gap with no new write
                        // arrival (see `raft_write_batch_quiet`):
                        // a burst of concurrent writers completes
                        // long before the fixed window expires.
                        let quiet = if window.is_zero() {
                            Duration::ZERO
                        } else {
                            raft_write_batch_quiet().min(window)
                        };
                        let start = tokio::time::Instant::now();
                        let hard_deadline = start + window;
                        let mut last_arrival = start;
                        while batch.len() < batch_max {
                            match rx.try_recv() {
                                Ok(BridgeMsg::Write { data, reply }) => {
                                    batch.push((data, reply));
                                    last_arrival = tokio::time::Instant::now();
                                    continue;
                                }
                                Ok(other) => {
                                    pending.push_back(other);
                                    continue;
                                }
                                Err(tokio::sync::mpsc::error::TryRecvError::Disconnected) => {
                                    break;
                                }
                                Err(tokio::sync::mpsc::error::TryRecvError::Empty) => {}
                            }
                            if window.is_zero() {
                                break;
                            }
                            let stop = batch_stop_at(hard_deadline, last_arrival, quiet);
                            if tokio::time::Instant::now() >= stop {
                                break;
                            }
                            match tokio::time::timeout_at(stop, rx.recv()).await {
                                Ok(Some(BridgeMsg::Write { data, reply })) => {
                                    batch.push((data, reply));
                                    last_arrival = tokio::time::Instant::now();
                                }
                                Ok(Some(other)) => pending.push_back(other),
                                Ok(None) => break,
                                Err(_) => break,
                            }
                        }
                    }
                    prof_collect.record(RAFT_PROFILE_BRIDGE_COLLECT);
                    raft_profile_note_batch(batch.len());
                    // Adaptive window bookkeeping: a multi-write batch
                    // proves contention (window on, streak reset);
                    // 8 consecutive singles turn the window off so an
                    // idle/single client pays no collection latency.
                    // When off, the drain above still finds queued
                    // writes and re-enables the window immediately.
                    if batch.len() > 1 {
                        window_on = true;
                        single_streak = 0;
                    } else {
                        single_streak = single_streak.saturating_add(1);
                        if single_streak >= 8 {
                            window_on = false;
                        }
                    }
                    let combined = if batch.len() > 1 {
                        combine_write_datas(batch.iter().map(|(d, _)| d))
                    } else {
                        None
                    };
                    // (data to issue, replies to answer) groups: one
                    // combined entry, or one entry per write when
                    // batching is off/unavailable.
                    let issues: Vec<(RaftData, Vec<std::sync::mpsc::Sender<Result<u64>>>)> =
                        match combined {
                            Some(data) => {
                                vec![(data, batch.into_iter().map(|(_, r)| r).collect())]
                            }
                            None => batch
                                .into_iter()
                                .map(|(d, r)| (d, vec![r]))
                                .collect(),
                        };
                    for (data, replies) in issues {
                        let deadline = tokio::time::Instant::now() + write_timeout;
                        let prof_issue = RaftProfileTimer::new();
                        match tokio::time::timeout_at(deadline, raft.client_write_ff(data)).await {
                            Ok(Ok(rx)) => {
                                let peers = peers.clone();
                                let failed_c = Arc::clone(&failed);
                                let failed_reason_c = Arc::clone(&failed_reason);
                                let raft_c = raft.clone();
                                let prof_reply = RaftProfileTimer::new();
                                rt.spawn(async move {
                                    let res: Result<u64> =
                                        match tokio::time::timeout_at(deadline, rx).await {
                                            Ok(Ok(Ok(resp))) => Ok(resp.log_id.index),
                                            Ok(Ok(Err(ClientWriteError::ForwardToLeader(f)))) => {
                                                let who = match f.leader_id {
                                                    Some(id) => match peers.get(&id) {
                                                        Some(addr) => {
                                                            format!("leader {id} at {addr}")
                                                        }
                                                        None => format!("leader {id}"),
                                                    },
                                                    None => "leader unknown".to_string(),
                                                };
                                                Err(Error::NotLeader(format!(
                                                    "not leader; current {who}"
                                                )))
                                            }
                                            Ok(Ok(Err(
                                                ClientWriteError::ChangeMembershipError(e),
                                            ))) => Err(Error::Repl(format!(
                                                "membership write rejected: {e}"
                                            ))),
                                            Ok(Err(_closed)) => {
                                                // The raw oneshot only says
                                                // "channel closed": the core
                                                // dropped the responder because
                                                // it stopped. Recover the real
                                                // Fatal from metrics so the
                                                // client (and failed_reason)
                                                // name the cause, not the
                                                // channel.
                                                let cause = core_fatal_cause(&raft_c).await;
                                                note_raft_failed_stop(
                                                    &failed_c,
                                                    &failed_reason_c,
                                                    self_id,
                                                    &cause,
                                                );
                                                Err(Error::OutcomeUnknown(format!(
                                                    "raft fatal on write ({cause}); outcome unknown — re-read the linearizable count before retrying"
                                                )))
                                            }
                                            Err(_) => Err(Error::OutcomeUnknown(format!(
                                                "write timed out after {:?}; outcome unknown — it may or may not have committed; re-read the linearizable count before retrying",
                                                write_timeout
                                            ))),
                                        };
                                    prof_reply.record(RAFT_PROFILE_BRIDGE_REPLY_WAIT);
                                    let mut replies = replies.into_iter();
                                    if let Some(first) = replies.next() {
                                        for r in replies.by_ref() {
                                            let _ = r.send(clone_write_result(&res));
                                        }
                                        let _ = first.send(res);
                                    }
                                });
                            }
                            Ok(Err(f)) => {
                                let cause = format!("{f}");
                                note_raft_failed_stop(&failed, &failed_reason, self_id, &cause);
                                let res: Result<u64> = Err(Error::OutcomeUnknown(format!(
                                    "raft fatal on write ({cause}); outcome unknown — re-read the linearizable count before retrying"
                                )));
                                let mut replies = replies.into_iter();
                                if let Some(first) = replies.next() {
                                    for r in replies.by_ref() {
                                        let _ = r.send(clone_write_result(&res));
                                    }
                                    let _ = first.send(res);
                                }
                            }
                            Err(_) => {
                                let res: Result<u64> = Err(Error::OutcomeUnknown(format!(
                                    "write timed out after {:?}; outcome unknown — it may or may not have committed; re-read the linearizable count before retrying",
                                    write_timeout
                                )));
                                for r in replies {
                                    let _ = r.send(clone_write_result(&res));
                                }
                            }
                        }
                        prof_issue.record(RAFT_PROFILE_BRIDGE_ISSUE_FF);
                    }
                }
                BridgeMsg::Read { reply } => {
                    let res = read_once(&raft, write_timeout, self_id, &peers).await;
                    let _ = reply.send(res);
                }
                BridgeMsg::Admin { op, arg, reply } => {
                    // Spawned like write-reply waits: a membership
                    // change (learner catch-up + joint-consensus
                    // commit) or a snapshot can take seconds, and
                    // awaiting it inline here would stall every
                    // queued write/read behind it. The Raft core
                    // serialises the membership change against
                    // concurrent writes itself.
                    let raft_c = raft.clone();
                    rt.spawn(async move {
                        let res = admin_once(&raft_c, &op, &arg).await;
                        let _ = reply.send(res);
                    });
                }
            }
        }
    });
}

async fn read_once(
    raft: &RaftHandle,
    timeout: Duration,
    self_id: u64,
    peers: &BTreeMap<u64, String>,
) -> Result<Option<LogId<u64>>> {
    match tokio::time::timeout(timeout, raft.ensure_linearizable()).await {
        Ok(Ok(id)) => Ok(id),
        Ok(Err(e)) => {
            let name = match &e {
                RaftError::APIError(CheckIsLeaderError::ForwardToLeader(f)) => match f.leader_id {
                    Some(id) => match peers.get(&id) {
                        Some(addr) => format!("leader {id} at {addr}"),
                        None => format!("leader {id}"),
                    },
                    None => "leader unknown".to_string(),
                },
                _ => "leader unknown".to_string(),
            };
            let _ = self_id;
            match e {
                RaftError::APIError(CheckIsLeaderError::ForwardToLeader(_)) => {
                    Err(Error::NotLeader(format!("not leader; current {name}")))
                }
                RaftError::APIError(CheckIsLeaderError::QuorumNotEnough(q)) => Err(
                    Error::NotLeader(format!("leader lost quorum ({q}); current {name}")),
                ),
                RaftError::Fatal(f) => Err(Error::Repl(format!("raft fatal on leader read: {f}"))),
            }
        }
        Err(_) => Err(Error::NotLeader(
            "leader read confirmation timed out; refusing potentially stale read".to_string(),
        )),
    }
}

async fn admin_once(raft: &RaftHandle, op: &str, arg: &str) -> std::result::Result<String, String> {
    let timeout = Duration::from_secs(120);
    match op {
        "add-node" => {
            // arg: "<id>=<addr>"
            let (id_s, addr) = arg
                .split_once('=')
                .ok_or_else(|| "error: add-node expects <id>=<addr>".to_string())?;
            let id: u64 = id_s
                .trim()
                .parse()
                .map_err(|_| format!("error: bad raft node id {id_s:?}"))?;
            let addr = addr.trim().to_string();
            if addr.is_empty() {
                return Err("error: add-node expects a non-empty address".to_string());
            }
            let node = BasicNode::new(addr.clone());
            tokio::time::timeout(timeout, raft.add_learner(id, node.clone(), true))
                .await
                .map_err(|_| "error: add-node (learner) timed out".to_string())?
                .map_err(|e| format!("error: add-node learner failed: {e}"))?;
            let mut voters = BTreeMap::new();
            voters.insert(id, node);
            tokio::time::timeout(
                timeout,
                raft.change_membership(openraft::ChangeMembers::AddVoters(voters), false),
            )
            .await
            .map_err(|_| "error: add-node (voter) timed out".to_string())?
            .map_err(|e| format!("error: add-node voter failed: {e}"))?;
            Ok(format!("added node {id} at {addr} as voter"))
        }
        "remove-node" => {
            // arg: "<id>" (an "=addr" suffix is tolerated and ignored)
            let id_s = arg.split('=').next().unwrap_or("").trim();
            let id: u64 = id_s
                .parse()
                .map_err(|_| format!("error: bad raft node id {id_s:?}"))?;
            let mut set = BTreeSet::new();
            set.insert(id);
            tokio::time::timeout(
                timeout,
                raft.change_membership(openraft::ChangeMembers::RemoveVoters(set), false),
            )
            .await
            .map_err(|_| "error: remove-node timed out".to_string())?
            .map_err(|e| format!("error: remove-node failed: {e}"))?;
            Ok(format!("removed node {id}"))
        }
        "snapshot" | "compact" => {
            tokio::time::timeout(timeout, async { raft.trigger().snapshot().await })
                .await
                .map_err(|_| "error: snapshot timed out".to_string())?
                .map_err(|e| format!("error: snapshot failed: {e}"))?;
            Ok("snapshot triggered".to_string())
        }
        other => Err(format!("error: unknown raft admin operation {other:?}")),
    }
}

/// Abort every still-open orphan COPY transaction on this (new)
/// leader (design §3.4 / gap 2; owner decision): a client that
/// vanished without `CopyDone`/`CopyFail`, or an old leader's
/// transaction this node inherited via the log, would otherwise
/// pin the durable watermark forever and block log purge.
///
/// Discipline: take the write gate + pipeline barrier FIRST (the
/// barrier waits for the SM to apply the whole log, so the open-tx
/// listing below is complete and no in-flight append can still
/// land), THEN list open txids and abort each one that has no
/// live COPY frontend on this node — a transaction this node's
/// own client is still streaming is not an orphan and must never
/// be aborted from under it. Barrier/proposal failures retry
/// while this node is still leader (a transient failure must not
/// strand orphans until the next election). Proposals go through
/// the Raft pipeline under the barrier (never a direct WAL
/// append — followers would never see it and the open tx would
/// stay pinned there). No append tokens exist anymore to clear:
/// streaming COPY holds none.
fn abort_open_txs_on_leader(engine: &Arc<crate::Engine>, rt: &RaftRuntime, state: &ReplState) {
    loop {
        // This runs on a blocking thread, which runtime shutdown waits for.
        if rt.core_stopped() {
            return;
        }
        let mut all_ok = true;
        // Log indices of submitted aborts; awaited AFTER the gate +
        // barrier drop below (HIGH-1 lock order). The SM apply of
        // TX_ABORT / DELETE_ABORT takes the table commit/delete
        // guards, which a concurrent COPY commit or unique INSERT
        // can hold while it waits for the write gate / submit lock -
        // waiting for apply under the gate here would close that
        // ABBA cycle.
        let mut waits: Vec<u64> = Vec::new();
        {
            let _gate = rt.lock_write_gate();
            let barrier = match rt.pipeline_barrier_begin(state) {
                Ok(g) => g,
                Err(_) => {
                    if rt.ensure_leader_for_write().is_err() {
                        return;
                    }
                    std::thread::sleep(Duration::from_millis(100));
                    continue;
                }
            };
            let orphans: Vec<u64> = engine
                .open_tx_ids_snapshot()
                .into_iter()
                .filter(|txid| !engine.tx_has_live_frontend(*txid))
                .collect();
            for txid in orphans {
                if rt.ensure_leader_for_write().is_err() {
                    return;
                }
                let rx = match rt.pipeline_submit(vec![RecordKind::TxAbort { txid }]) {
                    Ok(rx) => rx,
                    Err(_) => {
                        all_ok = false;
                        continue;
                    }
                };
                match rt.await_pipeline_reply(rx) {
                    Ok(idx) => waits.push(idx + 1),
                    Err(_) => all_ok = false,
                }
            }
            // Orphaned chunked DELETEs from the previous term likewise:
            // abort unless this node is actively shipping one.
            let del_orphans: Vec<u64> = engine
                .open_delete_ids_snapshot()
                .into_iter()
                .filter(|txid| !engine.delete_has_live_frontend(*txid))
                .collect();
            for txid in del_orphans {
                if rt.ensure_leader_for_write().is_err() {
                    return;
                }
                let rx = match rt.pipeline_submit(vec![RecordKind::DeleteAbort { txid }]) {
                    Ok(rx) => rx,
                    Err(_) => {
                        all_ok = false;
                        continue;
                    }
                };
                match rt.await_pipeline_reply(rx) {
                    Ok(idx) => waits.push(idx + 1),
                    Err(_) => all_ok = false,
                }
            }
            drop(barrier);
        }
        for target in waits {
            if !state.wait_for_seq(target, Duration::from_secs(65)) {
                all_ok = false;
            }
        }
        if all_ok {
            return;
        }
        if rt.ensure_leader_for_write().is_err() {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Watchdog progress key: (commit_seq, last_log_seq, per-peer matched).
type ReplicationProgressKey = (u64, u64, Vec<(u64, u64)>);

/// Whether a leader that has made no replication progress for
/// `stalled_for` should be flagged (#101): it is leader, at least
/// one peer is in its replication set, and something is owed to a
/// peer — uncommitted entries exist beyond the commit index, or a
/// peer's matched index lags the commit index (all in WAL-seq space,
/// like `RaftStatusInfo`). An up-to-date leader with every peer
/// caught up is idle, not stalled.
fn leader_replication_stalled(
    is_leader: bool,
    commit_index: u64,
    last_log_index: u64,
    peers: &[(u64, u64)],
    stalled_for: Duration,
) -> bool {
    is_leader
        && stalled_for >= Duration::from_secs(30)
        && !peers.is_empty()
        && (commit_index < last_log_index
            || peers.iter().any(|(_, matched)| *matched < commit_index))
}

/// Per-peer watchdog (#251): peers that are owed replication
/// (`matched < last_log_index`) and whose *own* matched index has
/// not advanced for >=30 s, regardless of other peers committing.
/// `last_advance` is the watcher's per-peer last-advance instant;
/// a peer with no entry is not flagged (its timer starts on first
/// sight). An advancing snapshot transfer resets the peer's timer
/// in the watcher before this is called, so it never flags here.
/// Returns `(peer_id, matched, stalled_for)` per stalled peer.
fn stalled_peers(
    is_leader: bool,
    last_log_index: u64,
    peers: &[(u64, u64)],
    last_advance: &BTreeMap<u64, Instant>,
    now: Instant,
) -> Vec<(u64, u64, Duration)> {
    if !is_leader {
        return Vec::new();
    }
    peers
        .iter()
        .filter_map(|(id, matched)| {
            if *matched >= last_log_index {
                return None;
            }
            let since = last_advance.get(id)?;
            let stalled_for = now.saturating_duration_since(*since);
            (stalled_for >= Duration::from_secs(30)).then_some((*id, *matched, stalled_for))
        })
        .collect()
}

async fn watcher_loop(
    raft: RaftHandle,
    state: Arc<ReplState>,
    self_id: u64,
    peers: BTreeMap<u64, String>,
    read_mode_str: String,
    failed: Arc<AtomicBool>,
    failed_reason: Arc<RwLock<Option<String>>>,
    engine: Arc<crate::Engine>,
    runtime: Arc<RaftRuntime>,
    meta: Arc<RaftMetaFile>,
    iters: Arc<AtomicU64>,
) {
    let mut rx = raft.metrics();
    let mut elections: u64 = 0;
    let mut last_leader_term: u64 = 0;
    let mut last_role: Option<Role> = None;
    let mut last_leader_addr: Option<String> = None;
    let mut tick: u64 = 0;
    // Leader-replication watchdog (#101): progress key + when it last
    // changed, and when the watchdog last logged, so a leader that
    // stops dialling/progressing toward a live peer is named in the
    // node log with its full replication state instead of freezing
    // silently. Detection only: Openraft owns the replication
    // streams (the re-dial itself happens via bounded RPC sends and
    // snapshot-build bounds that drop/retry wedged work).
    let mut last_progress_key: Option<ReplicationProgressKey> = None;
    let mut last_progress_at = std::time::Instant::now();
    let mut last_watchdog_log: Option<std::time::Instant> = None;
    // Per-peer progress (#251): (matched, when that peer last
    // advanced — by matched change or by an accepted snapshot chunk
    // for a transfer still in flight). Keyed by peer id so one
    // stalled follower is named even while the quorum commits.
    let mut peer_progress: BTreeMap<u64, (u64, std::time::Instant)> = BTreeMap::new();
    let mut peer_snapshot_chunks: BTreeMap<u64, u64> = BTreeMap::new();
    let mut peer_watchdog_log: BTreeMap<u64, std::time::Instant> = BTreeMap::new();
    loop {
        iters.fetch_add(1, Ordering::Relaxed);
        let changed = tokio::time::timeout(Duration::from_millis(100), rx.changed()).await;
        tick += 1;
        let m = rx.borrow().clone();
        if changed.is_err() && !tick.is_multiple_of(3) {
            // Periodic refresh at ~300ms even without metric changes so
            // committed index / failure state stay current.
            continue;
        }
        // Failure (fail-stop) detection.
        let mut failed_now: Option<String> = None;
        if let Err(f) = &m.running_state {
            failed_now = Some(format!("{f}"));
        }
        let is_failed = failed.load(Ordering::SeqCst) || failed_now.is_some();
        if let Some(reason) = &failed_now {
            note_raft_failed_stop(&failed, &failed_reason, self_id, reason);
        }
        // Election counting: new term in which this node is leader.
        if matches!(m.state, openraft::ServerState::Leader)
            && m.current_leader == Some(self_id)
            && m.current_term > last_leader_term
        {
            last_leader_term = m.current_term;
            elections += 1;
            // Orphan COPY abort (gap 2): transactions left open by
            // the previous term (vanished client, dead leader) must
            // be aborted by this leader or the durable watermark
            // stays pinned and the log can never purge past them.
            let abort_engine = Arc::clone(&engine);
            let abort_rt = Arc::clone(&runtime);
            let abort_state = Arc::clone(&state);
            let _abort_handle = tokio::task::spawn_blocking(move || {
                abort_open_txs_on_leader(&abort_engine, &abort_rt, &abort_state)
            });
        }
        // Role mirror for gateway/PG.
        let role = if is_failed {
            Role::Replica
        } else {
            match m.state {
                openraft::ServerState::Leader => Role::Leader,
                _ => Role::Replica,
            }
        };
        if last_role != Some(role) {
            last_role = Some(role);
            if state.role() != role {
                let _ = state.set_role(role);
            }
        }
        if m.current_term > state.term() {
            let _ = state.set_term(m.current_term);
        }
        // Leader address mirror.
        let leader_addr = m.current_leader.and_then(|id| {
            m.membership_config
                .membership()
                .get_node(&id)
                .map(|n| n.addr.clone())
                .or_else(|| peers.get(&id).cloned())
        });
        let leader_changed = leader_addr != last_leader_addr;
        if leader_changed {
            last_leader_addr = leader_addr.clone();
            let _ = state.set_leader_addr(leader_addr.clone());
        }
        // Commit index for status reporting, in wal-seq space (raft
        // index + 1) to match applied_seq.
        //
        // Read it from the storage-side committed marker, NOT
        // `raft.with_raft_state(...)`: that call sends an external
        // request to the Raft core, whose `flush_metrics()` sends on
        // the very `watch::Receiver` this loop waits on
        // (`rx.changed()`). Every fetch therefore made the next
        // `changed()` instantly ready, so the loop re-fetched without
        // ever parking — a self-sustaining ping-pong (tens of
        // thousands of eventfd wakeups/s on every idle node). The
        // storage marker is updated on every `save_committed` (openraft
        // calls it on each `Command::Commit`), so it is as current as
        // the core's own committed index.
        let commit_index = meta.committed_index().saturating_add(1);
        let peers_status: Vec<(u64, u64)> = m
            .replication
            .as_ref()
            .map(|rep| {
                rep.iter()
                    .map(|(id, matched)| {
                        (*id, matched.map(|l| l.index.saturating_add(1)).unwrap_or(0))
                    })
                    .collect()
            })
            .unwrap_or_default();
        let last_log_index = m.last_log_index.map(|i| i.saturating_add(1)).unwrap_or(0);
        // Follower-demand flag for the snapshot builder (#265): a
        // peer behind the snapshot/purged coverage can only be
        // healed by a snapshot install, so settle retries on this
        // leader run on the short step while it waits. Cleared when
        // every peer reaches coverage or this node stops leading.
        {
            let meta_snap = meta.snapshot();
            let coverage_seq = [meta_snap.purged, meta_snap.snapshot]
                .into_iter()
                .flatten()
                .map(|l| l.index.saturating_add(1))
                .max()
                .unwrap_or(0);
            let demand = snapshot_demand_needed(
                matches!(m.state, openraft::ServerState::Leader),
                &peers_status,
                coverage_seq,
            );
            runtime.snapshot_demand.store(demand, Ordering::Relaxed);
        }
        // Abandon a stalled snapshot receive (#266): chunks stopped
        // advancing (leader died or link paused mid-transfer) —
        // drop the partial receive and re-enable campaigns so this
        // node is not silenced forever by a dead transfer.
        {
            let stale = {
                let g = match runtime.snapshot_recv.lock() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                g.as_ref()
                    .is_some_and(|st| st.last_chunk_at.elapsed() > Duration::from_secs(10))
            };
            if stale {
                let mut g = match runtime.snapshot_recv.lock() {
                    Ok(g) => g,
                    Err(p) => p.into_inner(),
                };
                *g = None;
                drop(g);
                eprintln!(
                    "esuyo-server: snapshot receive abandoned after 10 s \
                     without a chunk; elections re-enabled (#266)"
                );
                runtime.snapshot_receive_end();
            }
        }
        // Per-peer progress tracking (#251): refresh each peer's
        // last-advance instant when its matched index moves or when
        // a snapshot chunk for it was accepted (transfer advancing
        // is progress even though matched has not moved yet), then
        // flag any peer owed replication (`matched < last_log`)
        // whose own timer has expired — independent of commit
        // progress by the rest of the quorum.
        let wd_now = std::time::Instant::now();
        let current_peer_ids: BTreeSet<u64> = peers_status.iter().map(|(id, _)| *id).collect();
        peer_progress.retain(|id, _| current_peer_ids.contains(id));
        peer_snapshot_chunks.retain(|id, _| current_peer_ids.contains(id));
        peer_watchdog_log.retain(|id, _| current_peer_ids.contains(id));
        for (pid, matched) in &peers_status {
            let chunks = runtime.faults.snapshot_chunks_sent_to(*pid);
            let snapshot_advanced = peer_snapshot_chunks
                .insert(*pid, chunks)
                .is_some_and(|prev| chunks > prev);
            match peer_progress.get_mut(pid) {
                Some((m, t)) => {
                    if *matched != *m || snapshot_advanced {
                        *m = *matched;
                        *t = wd_now;
                    }
                }
                None => {
                    peer_progress.insert(*pid, (*matched, wd_now));
                }
            }
        }
        let peer_last_advance: BTreeMap<u64, std::time::Instant> =
            peer_progress.iter().map(|(id, (_, t))| (*id, *t)).collect();
        let is_leader_now = matches!(m.state, openraft::ServerState::Leader);
        let stalled = stalled_peers(
            is_leader_now,
            last_log_index,
            &peers_status,
            &peer_last_advance,
            wd_now,
        );
        for (pid, matched, stalled_for) in &stalled {
            if peer_watchdog_log
                .get(pid)
                .is_none_or(|t| t.elapsed() >= Duration::from_secs(60))
            {
                peer_watchdog_log.insert(*pid, wd_now);
                eprintln!(
                    "esuyo-server: raft leader {self_id} replication stalled: \
                     peer {pid} made no progress for {stalled_for:?} \
                     (matched_seq={matched} last_log_seq={last_log_index} \
                     commit_seq={commit_index}) at term {}; peers={peers_status:?} \
                     snapshot_chunks_to_peer={} snapshot={:?} purged={:?} \
                     committed={:?}; bounded snapshot/settle and RPC-send paths \
                     should retry the peer — if this repeats, capture /proc \
                     threads (#101/#251)",
                    m.current_term,
                    runtime.faults.snapshot_chunks_sent_to(*pid),
                    meta.snapshot().snapshot,
                    meta.snapshot().purged,
                    meta.snapshot().committed,
                );
            }
        }
        let progress_key = (commit_index, last_log_index, peers_status.clone());
        if last_progress_key.as_ref() != Some(&progress_key) {
            last_progress_key = Some(progress_key);
            last_progress_at = std::time::Instant::now();
        } else if stalled.is_empty()
            && leader_replication_stalled(
                matches!(m.state, openraft::ServerState::Leader),
                commit_index,
                last_log_index,
                &peers_status,
                last_progress_at.elapsed(),
            )
            && last_watchdog_log.is_none_or(|t| t.elapsed() >= Duration::from_secs(60))
        {
            last_watchdog_log = Some(std::time::Instant::now());
            eprintln!(
                "esuyo-server: raft leader {self_id} replication stalled: no commit/match \
                 progress for {:?} at term {}; commit_seq={commit_index} last_log_seq={} \
                 peers={peers_status:?} snapshot={:?} purged={:?} committed={:?}; \
                 bounded snapshot/settle and RPC-send paths should retry the peer — \
                 if this repeats, capture /proc threads + rename this line's first \
                 occurrence time (#101)",
                last_progress_at.elapsed(),
                m.current_term,
                last_log_index,
                meta.snapshot().snapshot,
                meta.snapshot().purged,
                meta.snapshot().committed,
            );
        }
        let raft_state = match m.state {
            openraft::ServerState::Leader => "leader",
            openraft::ServerState::Follower => "follower",
            openraft::ServerState::Candidate => "candidate",
            openraft::ServerState::Learner => "learner",
            openraft::ServerState::Shutdown => "shutdown",
        };
        let info = RaftStatusInfo {
            raft_state: raft_state.to_string(),
            leader_id: m.current_leader,
            leader_addr: leader_addr.unwrap_or_default(),
            commit_index,
            last_log_index: m.last_log_index.map(|i| i.saturating_add(1)).unwrap_or(0),
            peers: peers_status,
            elections,
            last_election_unix_ms: if elections > 0 {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map(|d| d.as_millis())
                    .unwrap_or(0)
            } else {
                0
            },
            failed: if is_failed {
                failed_now.or_else(|| failed_reason.read().ok().and_then(|g| g.clone()))
            } else {
                None
            },
            read_mode: read_mode_str.clone(),
        };
        state.set_raft_info(info);
        if let Ok(Err(_)) = &changed {
            // Metrics sender dropped (raft core stopped): exit rather
            // than spin.
            break;
        }
    }
}

/// Whether a fenced node may vote again. It must hold everything it
/// could have acknowledged before the damage that counted toward a
/// commit: its log matches the current leader's up to at least that
/// leader's commit index, and the commit is from the leader's own
/// term (only then does it cover all earlier commits). Applying some
/// entry, or installing a snapshot, is not enough: the node could
/// then elect a candidate that lacks a committed entry.
fn fence_can_lift(
    leader_term: u64,
    leader_commit: Option<openraft::LogId<u64>>,
    matched: Option<openraft::LogId<u64>>,
) -> bool {
    match (leader_commit, matched) {
        (Some(commit), Some(matched)) => {
            commit.leader_id.term == leader_term && matched.index >= commit.index
        }
        _ => false,
    }
}

/// Whether a fenced (damaged-log reset) node may grant its vote to
/// this candidate. The node's own log is empty, so the ordinary
/// election restriction ("candidate log at least as up-to-date as
/// mine") is vacuous and must not be consulted: the remembered
/// fence commit point (`fenced_committed`, the highest entry this
/// node provably committed before the damage) takes its place.
///
/// Grant-eligible iff ALL of:
///
/// * the fence commit point is known — a node fenced by an older
///   binary recorded none and never votes (unchanged behaviour);
/// * the candidate presents a last log covering the point in BOTH
///   dimensions: `index >= point.index` (its log is long enough to
///   contain the committed entry at all) and
///   `leader_id.term >= point.leader_id.term` (its tail is not from
///   an older branch that predates the commit). The term condition
///   is NOT implied by the index condition: an old, long log from
///   before the commit point's term can be longer yet lack the
///   committed entry, and openraft's lexicographic (term, index)
///   comparison alone would wrongly admit a shorter log from a
///   newer term. Component-wise coverage is strictly stronger
///   than the standard restriction applied to the point;
/// * the candidate's election term is not stale for this voter:
///   newer than our recorded vote, or equal only if we already
///   voted for this candidate (never vote twice in a term).
///
/// Safety: a candidate meeting the coverage test contains every
/// entry committed up to the point. Same-term tail: log matching
/// makes its entry at `point.index` the committed entry itself.
/// Newer-term tail with covering index: that log was built by
/// replication from leaders elected after the point's term; by
/// the usual Leader Completeness induction each such leader (and
/// hence every prefix it propagated) already contained the
/// committed entry — the first leader lacking it could not have
/// won an election against the majority that held it (that
/// majority also intersects this node's committed set). So
/// electing this candidate cannot lose a committed entry, which
/// is exactly the failure the blanket fence refusal guards.
/// Conversely a candidate that does not cover the point is
/// refused, so a fenced node can never be the majority-making
/// vote for a stale leader in 2- or 3-node (incl. joint) configs.
///
/// Both-fenced clusters stay deadlocked by design: neither node
/// campaigns (outbound votes refused, `enable_elect` off), and an
/// empty/short candidate log never covers the other's point, so
/// no vote is ever granted — with both logs wiped there is no
/// majority copy of committed data to elect on, and recovery is
/// an operator action (restore one node's data/meta from backup,
/// or re-bootstrap), never an automatic election.
///
/// When this returns true the caller forwards the request to the
/// Raft core (`Raft::vote`), which re-applies its own term and
/// never-vote-twice rules against the node's (empty) log; the
/// coverage test above is the additional guard the empty log
/// cannot provide. Granting a vote does NOT lift the fence: the
/// node still cannot campaign until `fence_can_lift` via the new
/// leader's AppendEntries.
fn fenced_may_vote(
    fence_point: Option<openraft::LogId<u64>>,
    own_vote: Option<openraft::Vote<u64>>,
    candidate_last: Option<openraft::LogId<u64>>,
    candidate_vote: openraft::Vote<u64>,
) -> bool {
    let (Some(point), Some(last)) = (fence_point, candidate_last) else {
        return false;
    };
    if last.index < point.index || last.leader_id.term < point.leader_id.term {
        return false;
    }
    if let Some(own) = own_vote {
        let cand_term = candidate_vote.leader_id().term;
        let own_term = own.leader_id().term;
        if cand_term < own_term {
            return false;
        }
        if cand_term == own_term && own.leader_id().node_id != candidate_vote.leader_id().node_id {
            return false;
        }
    }
    true
}

/// Copy the log segments into `<wal>/damaged-<unix seconds>/` before
/// they are discarded, so an operator can still recover from them.
/// The directory lives under `wal/`, which snapshots exclude and
/// `reset_to` leaves alone.
fn preserve_damaged_log(wal_dir: &std::path::Path) -> Result<std::path::PathBuf> {
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let dest = wal_dir.join(format!("damaged-{stamp}"));
    std::fs::create_dir_all(&dest)?;
    for entry in std::fs::read_dir(wal_dir)? {
        let path = entry?.path();
        if path.extension().is_some_and(|x| x == "seg") {
            if let Some(name) = path.file_name() {
                let copy = dest.join(name);
                std::fs::copy(&path, &copy)?;
                std::fs::OpenOptions::new()
                    .write(true)
                    .open(&copy)?
                    .sync_all()?;
            }
        }
    }
    Ok(dest)
}

/// Startup reconciliation for genuinely damaged local Raft state.
///
/// Healthy states — including the stale-persisted-applied window
/// that `applied_state` clamps to purge/snapshot coverage — pass
/// through untouched. What remains irreconcilable (Openraft would
/// fail-stop startup with a log-gap Fatal) is a combination where
/// entries Openraft must re-apply or load are neither in the WAL
/// nor covered by a snapshot/purge proof:
///
/// * the WAL floor jumped past the coverage and entries above the
///   coverage exist (a crash window in install/compaction that
///   moved the floor without a durable snapshot base);
/// * the persisted committed index is beyond the applied clamp
///   and beyond the retained WAL (re-apply would read air);
/// * the persisted applied index is beyond the WAL tail without
///   coverage (state machine claims entries the log cannot back);
/// * a snapshot identity was persisted but its install never
///   completed and the WAL is empty (root swap happened, WAL
///   reset did not — the data root is ambiguous).
///
/// Recovery is a fenced reset, not an exit: discard the local log,
/// zero the applied/commit watermarks, and fence the node. The
/// node boots, accepts AppendEntries/snapshot RPCs, and the
/// leader heals it (snapshot install replaces the data root
/// wholesale; log catch-up replays positionally, which is safe
/// because the state machine only ever applied committed entries,
/// i.e. a true leader prefix). The persisted vote is kept so
/// terms never regress, and the membership *config* is kept so
/// the node still knows its voter set — but its log id is
/// dropped: seeding Openraft membership state with the old
/// entry's log id makes the leader's replayed membership entry
/// at that same log id fail Openraft's "new membership has to
/// have a greater log_id" invariant and kill the raft core,
/// whereas a `None` log id is exactly how pristine nodes are
/// seeded (and join via AppendEntries) in the first place.
/// While fenced the node
/// never solicits votes and grants one only to a candidate whose
/// log covers the remembered fence commit point (see
/// `fenced_may_vote`, `RaftNetworkImpl::vote` and
/// `RaftRuntime::raft_rpc`), so its empty log can never make a
/// stale candidate electable or let it lead: the one exception is
/// the covering candidate, whose log provably contains everything
/// this node committed before the damage. The covering exception
/// breaks the 2-node circular deadlock (survivor needs this vote
/// to lead; this node needs its AppendEntries to unfence) without
/// weakening that argument. A fenced node with no recorded fence
/// point (fenced by an older binary) still contributes no votes
/// until healed.
/// Acknowledged data is never at risk from the reset itself:
/// committed entries live on a quorum, and this node's copies
/// beyond the leader's snapshot point are by construction the
/// ones its quorum-backed log could not prove.
/// Seed the Raft log base from a backup-restored tree (HIGH-7).
///
/// Recognises exactly the restored-backup shape: WAL empty,
/// `applied_seq` equals a recorded snapshot base (`snap_base_seq`,
/// written by `ops::restore_backup` / PITR seeding), and no Raft
/// meta coverage yet (purged/snapshot/committed all absent — a
/// genuinely new cluster member). Anything else is untouched:
/// a node that already has log history or meta coverage keeps the
/// normal startup paths (including damaged-log reconciliation).
///
/// On a match: the restore already wrote the tree's live WAL
/// BASE header with the exact base LogId (#405 step 405-3), so
/// `Wal::open` rests the empty WAL at `base_seq + 1` (next append
/// is `base_seq + 1` in WAL space = raft index `base_seq`) with no
/// startup repair. Seeding reads that header — seq must equal the
/// snapshot base, and the recorded base LogId (raft index
/// `base_seq - 1`) takes its exact `(term, leader)` from it,
/// never a fabricated leader — and records it as
/// purged + snapshot + snapshot_installed + committed. The node
/// therefore reports the restored data as its applied prefix:
/// election sees a longer log than empty peers, `applied_state`
/// covers the base, and followers behind the base are healed by
/// snapshot install instead of silently diverging.
///
/// Membership and vote are seeded too — but ONLY for a bootstrap
/// from backup, never for a join from backup. Without them the
/// restored node can never bootstrap a *new* cluster. Openraft
/// reports a node with any log id as "already initialized", so the
/// smallest-id bootstrap node's `initialize()` call is skipped —
/// and a node with no membership is a learner that neither
/// campaigns nor counts votes, so no election ever happens (the
/// `raft-new-cluster-from-backup` failure this fixes: the
/// base was seeded, `membership` stayed null, and no leader was
/// elected). The configured peer set is exactly what
/// `initialize()` would have installed, so seeding it (at the base
/// LogId, like a snapshot install persists membership) plus an
/// uncommitted vote for this node in the backup term lets the
/// normal election machinery take over: this node campaigns at
/// `term + 1`, empty peers grant votes against its longer log,
/// and snapshot install heals them to the base.
///
/// Bootstrap vs join is decided the same way `start_raft_node`
/// decides who calls `initialize()`: this node is the smallest-id
/// peer. A restored node with a larger id would be *joining* an
/// existing cluster instead, and that is refused with a clear
/// error before anything is mutated (measured):
/// seeding self-membership (voters = configured peers) and a
/// self-vote makes it campaign against the live leader and
/// invent its own configuration, so the leader's `add-node`
/// fails (`has to forward request to: None, None` — the leader
/// stepped down); seeding only the fabricated base LogId makes
/// the leader's backtracking AppendEntries panic openraft's
/// follower handler (`entries[0] > last_log_id` assertion, the
/// fabricated `(term, this node, base-1)` lid sorts after the
/// leader's real entry at that index) and the node never
/// converges. The data-safe ways to grow or rebuild a cluster
/// are: a pristine empty node + `add-node` (snapshot install
/// populates it), or restoring the backup as the smallest-id
/// node of a *new* cluster (this bootstrap path).
fn seed_backup_log_base(
    state: &ReplState,
    meta_file: &RaftMetaFile,
    raft_id: u64,
    peers: &BTreeMap<u64, BasicNode>,
) -> Result<()> {
    let Some(wal) = state.wal() else {
        return Ok(());
    };
    // Empty restored WAL: no retained frames — it rests at the
    // header base (`last_seq == base_seq`, first/next = base+1)
    // since #405-3 writes the header at restore. (The genesis
    // empty shape is the same equality at 0.)
    if wal.last_seq() != wal.wal_base().0 {
        return Ok(());
    }
    let Some((base_seq, base_term, _base_crc)) = state.snapshot_base() else {
        return Ok(());
    };
    if base_seq == 0 || state.applied_seq() != base_seq {
        return Ok(());
    }
    let meta = meta_file.snapshot();
    if meta.purged.is_some() || meta.snapshot.is_some() || meta.committed.is_some() {
        return Ok(());
    }
    let term = if base_term > 0 {
        base_term
    } else {
        state.term()
    };
    // Bootstrap-from-backup only: this node is the designated
    // initializer (smallest peer id, the same test
    // `start_raft_node` uses for `initialize()`). A restored node
    // with a larger id would be *joining* an existing cluster —
    // and that is refused here, before anything is mutated
    // (measured: seeding a fabricated base LogId
    // `(term, this node, base-1)` makes the leader's backtracking
    // AppendEntries violate openraft's follower invariant
    // (`entries[0] > last_log_id` assertion panics the follower),
    // while seeding no coverage cannot work either (the leader's
    // entries at/below the base cannot be appended above the WAL
    // floor the restored prefix implies, and the leader never
    // snapshots to a follower that merely conflicts). The honest,
    // data-safe answers are: grow the cluster with a pristine
    // empty node (`add-node` + snapshot install populates it), or
    // bootstrap a *new* cluster from the backup on its
    // smallest-id node. Refusing at startup — restored tree
    // untouched — is the clear error the operator needs.
    let is_bootstrap = peers.keys().next().is_some_and(|min_id| *min_id == raft_id);
    if !is_bootstrap {
        return Err(Error::Repl(format!(
            "restored backup tree (wal_seq {base_seq}, term {term}) with raft id {raft_id} \
             cannot join an existing Raft cluster as a seeded member: a backup-restored \
             tree is only seeded when bootstrapping a new cluster on its smallest-id \
             node. Start this node on an empty data directory and add it with \
             `admin add-node` (the leader's snapshot install populates it), or bootstrap \
             a new cluster from this backup on the smallest-id node. The restored tree \
             was not modified."
        )));
    }
    // #405 step 405-3: the restore wrote the live BASE header
    // (exact base LogId) into this tree, so seeding only *reads*
    // it — there is no floor reset here any more, and the base
    // LogId's leader is the header's, never this node's id. A
    // header whose seq is not the snapshot base is not a shape a
    // current restore produces: refuse loudly, tree untouched,
    // rather than guess a base (the #405-2 header discipline).
    let (hdr_seq, hdr_term, hdr_leader) = wal.wal_base();
    if hdr_seq != base_seq {
        return Err(Error::Repl(format!(
            "restored backup tree (wal_seq {base_seq}, term {term}) with raft id {raft_id}: \
             WAL BASE header base_seq {hdr_seq} does not match the snapshot base \
             wal_seq {base_seq}; the restored tree was not modified. Re-restore the \
             backup with this build (restore writes the matching BASE header), or \
             start this node on an empty data directory."
        )));
    }
    let term = hdr_term;
    let lid = make_log_id(term, hdr_leader, base_seq - 1);
    // The configured peers are the initial voter set of the new
    // cluster (the same set `initialize(peers_map)` installs on a
    // pristine bootstrap node).
    let membership_seed = if is_bootstrap && meta.membership.is_none() && !peers.is_empty() {
        let voters: BTreeSet<u64> = peers.keys().copied().collect();
        let membership = Membership::new(vec![voters], peers.clone());
        Some(StoredMembership::new(Some(lid), membership))
    } else {
        None
    };
    let vote_seed = if is_bootstrap && meta.vote.is_none() && term > 0 {
        Some(Vote::new(term, raft_id))
    } else {
        None
    };
    meta_file.update(|m| {
        m.purged = Some(lid);
        m.snapshot = Some(lid);
        m.snapshot_installed = Some(lid);
        m.committed = Some(lid);
        if let Some(sm) = membership_seed {
            m.membership = Some(sm);
        }
        if let Some(v) = vote_seed {
            m.vote = Some(v);
        }
    })?;
    eprintln!(
        "esuyo-server: raft: seeded log base at wal_seq {base_seq} (term {term} leader {hdr_leader}) \
         from restored backup WAL BASE header (bootstrap-from-backup: membership+vote \
         seeded); followers will converge via snapshot install"
    );
    Ok(())
}

/// Never resume leadership from a persisted committed self-vote.
///
/// Openraft's `Engine::startup` ("Previously it is a leader. restore
/// it as leader at once") resumes this node as leader whenever the
/// persisted vote is committed and names this node — without an
/// election and without comparing logs. That is only safe while the
/// local WAL is known to still hold every entry the vote covers. A
/// power cut can tear the WAL tail away (the meta file and the log
/// tail are different files with different fsync frontiers): the
/// vote survives, the tail does not, and the restarted node resumes
/// as leader with the shortest log in the cluster. Its commit index
/// then freezes at its own tail, followers holding longer (and
/// already-committed) logs can never be caught up by it, and the
/// first new write it appends truncates those committed entries —
/// the raft_powerloss non-convergence (cuts where the old leader's
/// surviving WAL is a strict prefix of a follower's).
///
/// Downgrading the persisted committed self-vote to an uncommitted
/// vote for the same (term, node) keeps the never-vote-twice
/// invariant (the voted-for leader in that term does not change),
/// but `is_leader` is now false, so the node boots as a follower and
/// leadership is decided by a fresh election at term+1, where the
/// election restriction (a voter grants only to a candidate whose
/// log is at least as up-to-date) guarantees the longest surviving
/// log wins. The cost is one election timeout per restart.
fn downgrade_resumed_leader_vote(
    meta_file: &RaftMetaFile,
    raft_id: u64,
) -> std::result::Result<(), std::io::Error> {
    let meta = meta_file.snapshot();
    let Some(vote) = meta.vote else {
        return Ok(());
    };
    if !vote.is_committed() || vote.leader_id().node_id != raft_id {
        return Ok(());
    }
    let term = vote.leader_id().term;
    eprintln!(
        "esuyo-server: raft: node {raft_id} held a committed self-vote at term {term}; \
         downgrading it to uncommitted so leadership is re-decided by election \
         (a torn WAL tail must never resume as leader with a short log)"
    );
    meta_file.update(|m| {
        m.vote = Some(Vote::new(term, raft_id));
    })
}

fn reconcile_damaged_log_at_startup(state: &ReplState, meta_file: &RaftMetaFile) -> Result<()> {
    let Some(wal) = state.wal() else {
        return Ok(());
    };
    let meta = meta_file.snapshot();
    let coverage = purged_log_id_of(state, &meta).ok().flatten();
    let coverage_wal = coverage.map(|l| l.index.saturating_add(1)).unwrap_or(0);
    let applied_wal = state.applied_seq();
    let clamped_applied_wal = applied_wal.max(coverage_wal);
    let committed_wal = meta
        .committed
        .map(|l| l.index.saturating_add(1))
        .unwrap_or(0);
    let snapshot_wal = meta
        .snapshot
        .map(|l| l.index.saturating_add(1))
        .unwrap_or(0);
    let snapshot_installed_wal = meta
        .snapshot_installed
        .map(|l| l.index.saturating_add(1))
        .unwrap_or(0);
    let (first_wal, wal_last) = (wal.first_seq(), wal.last_seq());
    // #314: an empty WAL whose meta claims coverage/snapshot past
    // the persisted applied watermark is unbacked. The raft meta
    // is a sibling of the data root, so wiping the data dir (disk
    // loss, operator rebuild) leaves meta claims (`purged`,
    // `snapshot`, `snapshot_installed`, `committed`) pointing at
    // seqs whose column files and `.repl_state` are gone
    // (`applied_wal == 0`). After a snapshot install
    // `snapshot == snapshot_installed == coverage` and the tiered
    // committed persist can sit at exactly that coverage, so every
    // clause above reads healthy — yet the node then reports the
    // fabricated coverage as its log state and the leader's next
    // entry (`seq == coverage + 1`) hits a WAL expecting seq 1:
    // `replication log gap: expected seq 1, got ...` fail-stops the
    // node. Treat any such claim as damaged: fence + reset below
    // makes the node ask the leader for a snapshot instead.
    let empty_wal_unbacked_claim =
        wal_last == 0 && (coverage_wal > applied_wal || snapshot_wal > applied_wal);
    let damaged = (first_wal > coverage_wal.saturating_add(1) && wal_last > coverage_wal)
        || (committed_wal > clamped_applied_wal
            && (committed_wal > wal_last || first_wal > clamped_applied_wal.saturating_add(1)))
        || (applied_wal > wal_last && applied_wal > coverage_wal)
        || (wal_last == 0 && snapshot_wal > coverage_wal && snapshot_wal > snapshot_installed_wal)
        || empty_wal_unbacked_claim;
    if !damaged {
        // #405 step 2: the installed shape this branch used to repair
        // (empty WAL reopening at seq 1 under a snapshot base) is
        // gone at the source — `reset_to` now advances the durable
        // BASE header, so `Wal::open` restores the exact floor
        // itself and no startup repair remains here.
        return Ok(());
    }
    eprintln!(
        "esuyo-server: raft: local log/state irreconcilable \
         (wal_first={first_wal} wal_last={wal_last} applied={applied_wal} \
         committed={committed_wal} coverage_wal={coverage_wal}); \
         resetting to an empty log and fencing this node until the \
         leader heals it (snapshot/log catch-up)"
    );
    let kept = preserve_damaged_log(&state.wal_dir())?;
    eprintln!(
        "esuyo-server: raft: damaged log segments kept in {}",
        kept.display()
    );
    wal.reset_to(0, 0, 0)?;
    state.force_set_applied_persisted(0)?;
    // Keep the membership config, drop its log id (see above):
    // the replayed membership entry carries that same log id and
    // Openraft requires every appended membership to be greater.
    let membership = meta
        .membership
        .as_ref()
        .map(|sm| StoredMembership::new(None, sm.membership().clone()));
    // Remember the highest provably-committed log id before it is
    // cleared below: while fenced, this is the coverage threshold
    // a candidate must meet to earn this node's vote
    // (`fenced_may_vote`). Every candidate source was, at some
    // point, a majority-committed entry on this node. A point
    // recorded by an earlier fence survives a re-trigger.
    let fence_point = [
        meta.committed,
        meta.purged,
        meta.snapshot,
        meta.snapshot_installed,
        meta.fenced_committed,
    ]
    .into_iter()
    .flatten()
    .max_by(|a, b| (a.index, a.leader_id.term).cmp(&(b.index, b.leader_id.term)));
    meta_file.update(|m| {
        m.committed = None;
        m.purged = None;
        m.snapshot = None;
        m.snapshot_installed = None;
        m.membership = membership.clone();
        m.fenced = true;
        m.fenced_committed = fence_point;
    })?;
    Ok(())
}

/// Start a Raft node on an engine whose `ReplState` is in Raft mode
/// and whose WAL is open. The repl listener should already be running
/// (`net::start_node` with the raft listen address; no follower loop).
pub async fn start_raft_node(
    engine: Arc<crate::Engine>,
    state: Arc<ReplState>,
    cfg: RaftConfig,
) -> Result<Arc<RaftRuntime>> {
    if !state.is_raft_mode() {
        return Err(Error::Repl(
            "start_raft_node requires a ReplState in raft mode (ReplConfig.mode = Raft)".into(),
        ));
    }
    if state.config().wal_sync == crate::repl::WalSync::None {
        return Err(Error::Repl(
            "raft mode refuses --wal-sync none: quorum-counted log entries must be fsynced before acknowledgement".into(),
        ));
    }
    if !matches!(state.config().ack_mode, crate::repl::AckMode::Local) {
        return Err(Error::Repl(format!(
            "raft mode refuses --ack-mode {}: Raft quorum commit replaces manual ack modes; use --ack-mode local",
            state.config().ack_mode.as_str()
        )));
    }
    let mut peers_map: BTreeMap<u64, BasicNode> = BTreeMap::new();
    let mut peers_plain: BTreeMap<u64, String> = BTreeMap::new();
    for (id, addr) in &cfg.peers {
        peers_map.insert(*id, BasicNode::new(addr.clone()));
        peers_plain.insert(*id, addr.clone());
    }
    if !peers_map.contains_key(&cfg.raft_id) {
        return Err(Error::Repl(format!(
            "raft peers do not include this node id {}",
            cfg.raft_id
        )));
    }
    if cfg.election_timeout_min_ms == 0
        || cfg.election_timeout_max_ms <= cfg.election_timeout_min_ms
    {
        return Err(Error::Repl(format!(
            "bad raft election timeout range {}-{}ms",
            cfg.election_timeout_min_ms, cfg.election_timeout_max_ms
        )));
    }
    engine.init_replication()?;
    let meta = RaftMetaFile::open(&state).map_err(Error::Io)?;
    // HIGH-7: a data tree restored from an online backup carries a
    // snapshot-equivalent log base (`applied_seq` = the backup's
    // `wal_seq`, recorded as the snapshot base in `.repl_state`)
    // and its live WAL BASE header (exact base LogId, written by
    // the restore — #405 step 405-3) but no WAL segments and no
    // Raft meta. Seed it before damaged-log reconciliation (which
    // would otherwise fence/reset it): record the header's exact
    // base as purged/snapshot/committed, so this node's log state
    // reports the restored prefix as already-applied history. It
    // then wins election over empty peers, and followers that
    // cannot match the base log id are healed by a snapshot
    // install of the restored tree; new entries append at
    // `wal_seq + 1` on every node. Bootstrap only: a
    // non-smallest-id restored node joining a live cluster is
    // refused inside `seed_backup_log_base` (see its doc
    // comment); the base LogId's leader is the restored header's,
    // not this node's configured raft id.
    seed_backup_log_base(&state, &meta, cfg.raft_id, &peers_map)?;
    // A single-voter cluster has nobody to heal from: resetting would
    // only discard its log and leave it unable to elect.
    if cfg.peers.len() > 1 {
        reconcile_damaged_log_at_startup(&state, &meta)?;
        // Never resume leadership from a persisted committed
        // self-vote: after a torn WAL tail the surviving vote would
        // make openraft restore this node as leader at once, with
        // the shortest log in the cluster, freezing commit at its
        // tail (see `downgrade_resumed_leader_vote`). A fresh
        // election at term+1 lets the longest surviving log win.
        // Skipped for a single-voter cluster, which has nobody else
        // to lead and must simply re-elect itself.
        downgrade_resumed_leader_vote(&meta, cfg.raft_id).map_err(Error::Io)?;
    }
    // Make the recovered log durable before Raft counts it: a killed
    // process can leave appended frames only in the page cache, and a
    // leader retry of those entries appends nothing, so it would not
    // fsync them either.
    if let Some(wal) = state.wal() {
        wal.sync()?;
    }
    // #281: sweep snapshot package files from a crashed previous
    // process (`<root>/.snapshots/*.pkg`): keep exactly the newest
    // valid package (so a restarted leader can serve it from
    // `get_current_snapshot` without rebuilding) and delete all
    // superseded/corrupt packages and `*.tmp` partials. No transfer
    // can be in flight yet (this process owns the root, Raft not
    // started).
    // #304: this cluster's identity tag, derived once from the
    // configured secret (never the secret itself).
    let cluster_tag = cluster_tag_for_secret(cfg.secret.as_deref());
    if let Some(root) = engine.root() {
        sweep_snapshot_packages(root, &meta.snapshot(), cluster_tag.as_deref());
    }
    // Design §2.4 step 4 (Raft form): truncate still-open tx tails
    // above the persisted blocked `applied_seq` before visible
    // seeding / SM re-apply, and pin the blocked watermark so no
    // setter advances past the open txs until re-apply rebuilds
    // the registry (see `Engine::recover_open_txs_from_wal`).
    engine.recover_open_txs_from_wal()?;
    // Cut physical rows no surviving log entry proves (raft
    // power-loss class: a follower live-applied entries whose WAL
    // frames the cut then lost, leaving column rows beyond the
    // log-proven end that positional re-apply would publish as
    // divergent contents). Multi-peer only, like the reconcile and
    // vote downgrade above: a single-voter cluster has no leader
    // to re-replicate entries it truncates here.
    if cfg.peers.len() > 1 {
        // Coverage (WAL seq) bounds the applied-proven floor the
        // heal truncates towards: the same purge/snapshot coverage
        // `applied_state` clamps to.
        let coverage_seq = purged_log_id_of(&state, &meta.snapshot())
            .ok()
            .flatten()
            .map(|l| l.index.saturating_add(1))
            .unwrap_or(0);
        engine.heal_excess_rows_beyond_log(coverage_seq)?;
    }
    // Effective timing floors. Floor the heartbeat at 150ms (the
    // production default): openraft derives the AppendEntries RPC
    // TTL from the heartbeat interval, and a very small heartbeat
    // leaves a large entry's serialize+transmit+parse no budget on
    // a slow or loaded node — the replication stream then cancels
    // every attempt at the TTL and the entry never commits
    // (followers ack Success into already-dropped futures).
    //
    // Floor the election timeouts to a lease margin over the
    // EFFECTIVE heartbeat: openraft's leader lease is
    // `election_timeout_max`, followers campaign only after
    // lease + rand(min..max), and with a floored 150ms heartbeat a
    // 300-600ms election range leaves only ~4 heartbeats of lease
    // margin — under load a follower missing a few heartbeats
    // campaigns with a stale log, forces the leader to step down
    // (HigherVote), and the cluster livelocks in election churn
    // without ever committing (measured in the raft visibility
    // test: terms climbing past 40, commit frozen). Production
    // defaults (500-1000ms at 150ms heartbeat) sit at a ~6.7x
    // lease margin; require at least 4x for the minimum (600ms)
    // and preserve the configured range width above it.
    let heartbeat_eff = cfg.heartbeat_ms.max(150);
    let election_min_eff = cfg
        .election_timeout_min_ms
        .max(heartbeat_eff.saturating_mul(4));
    let election_max_eff = cfg.election_timeout_max_ms.max(
        election_min_eff.saturating_add(cfg.election_timeout_max_ms - cfg.election_timeout_min_ms),
    );
    let config = Config {
        cluster_name: "esuyo".to_string(),
        election_timeout_min: election_min_eff,
        election_timeout_max: election_max_eff,
        heartbeat_interval: heartbeat_eff,
        // Openraft's own default (5000). Building a snapshot copies
        // the whole data directory under the repl write lock (see
        // `create_snapshot`), so at 500 logs a write-heavy leader
        // stalls SM apply — and with it every client ack — for the
        // full copy every 500 entries, a cost that grows with the
        // table while the trigger does not. 5000 logs of WAL
        // retention between snapshots is a few MB at typical entry
        // sizes and keeps log-based follower catch-up available
        // longer (purge is snapshot-gated).
        snapshot_policy: SnapshotPolicy::LogsSinceLast(5000),
        // Snap1: the old Openraft default (200 ms) was shorter than
        // most real installs (package validation + root swap happen
        // inside the final chunk's RPC), so slow followers looked
        // failed and the leader resent the whole snapshot in a loop.
        // 120 s covers a multi-GiB install on a slow disk with large
        // headroom while remaining far below operator timescales.
        install_snapshot_timeout: install_snapshot_timeout_ms(),
        snapshot_max_chunk_size: snapshot_chunk_bytes() as u64,
        replication_lag_threshold: 1000,
        max_in_snapshot_log_to_keep: 100,
        max_payload_entries: 300,
        // A fenced node (damaged-log reset) must not campaign: its
        // vote requests are refused locally, but each election would
        // still raise its term, and a leader behind that term cannot
        // heal it. Re-enabled when the fence lifts (`raft_rpc`).
        enable_elect: !meta.snapshot().fenced,
        ..Default::default()
    }
    .validate()
    .map_err(|e| Error::Repl(format!("invalid raft config: {e}")))?;
    let factory = RaftNetworkFactoryImpl {
        secret: cfg.secret.clone(),
        self_id: cfg.raft_id,
        dial: cfg.dial_overrides.clone(),
        faults: Arc::clone(&cfg.faults),
        meta: Arc::clone(&meta),
    };
    let log_store = RaftLogStore::new(Arc::clone(&state), Arc::clone(&meta));
    let mut sm = RaftSM::new(
        Arc::clone(&engine),
        Arc::clone(&state),
        Arc::clone(&meta),
        Arc::clone(&cfg.faults),
    );
    sm.set_cluster_tag(cluster_tag.clone());
    // #265: the watcher (via the runtime below) sets this flag; the
    // snapshot builder (inside the SM) reads it.
    let snapshot_demand = sm.snapshot_demand_flag();
    // #414: the runtime drains this node's in-flight applies on
    // shutdown (see `RaftRuntime::shutdown`).
    let apply_tracker = sm.apply_tracker();
    let raft = RaftHandle::new(cfg.raft_id, Arc::new(config), factory, log_store, sm)
        .await
        .map_err(|e| Error::Repl(format!("raft node failed to start: {e}")))?;
    let (bridge_tx, bridge_rx) = tokio::sync::mpsc::unbounded_channel();
    let failed = Arc::new(AtomicBool::new(false));
    let failed_reason: Arc<RwLock<Option<String>>> = Arc::new(RwLock::new(None));
    let watcher_iters = Arc::new(AtomicU64::new(0));
    let runtime = Arc::new(RaftRuntime {
        raft: raft.clone(),
        self_id: cfg.raft_id,
        peers: peers_plain.clone(),
        read_mode: cfg.read_mode,
        write_timeout: cfg.write_timeout(),
        election_timeout_min_ms: election_min_eff,
        election_timeout_max_ms: election_max_eff,
        write_gate: Mutex::new(()),
        pipeline_inner: Mutex::new(PipelineInner::default()),
        pipeline_cond: Condvar::new(),
        pipeline_submit_lock: Mutex::new(()),
        bridge_tx,
        handle: tokio::runtime::Handle::current(),
        faults: Arc::clone(&cfg.faults),
        failed: Arc::clone(&failed),
        failed_reason: Arc::clone(&failed_reason),
        meta: Arc::clone(&meta),
        watcher_iters: Arc::clone(&watcher_iters),
        snapshot_recv: Mutex::new(None),
        elect_suppress: AtomicU64::new(0),
        snapshot_suppress_held: AtomicBool::new(false),
        snapshot_demand,
        cluster_tag,
        apply_tracker,
        root: engine.root().map(|r| r.to_path_buf()),
        tier_registry: engine.tier_registry(),
        state: Arc::clone(&state),
    });
    engine.set_raft_runtime(Arc::clone(&runtime));
    bridge_loop(
        raft.clone(),
        bridge_rx,
        runtime.write_timeout,
        cfg.raft_id,
        peers_plain.clone(),
        Arc::clone(&failed),
        Arc::clone(&failed_reason),
    );
    let watcher_state = Arc::clone(&state);
    let watcher_failed = Arc::clone(&failed);
    let watcher_reason = Arc::clone(&failed_reason);
    let read_mode_str = cfg.read_mode.as_str().to_string();
    tokio::spawn(watcher_loop(
        raft.clone(),
        watcher_state,
        cfg.raft_id,
        peers_plain,
        read_mode_str,
        watcher_failed,
        watcher_reason,
        Arc::clone(&engine),
        Arc::clone(&runtime),
        Arc::clone(&meta),
        watcher_iters,
    ));
    // Bootstrap: initialize a pristine cluster with the full peer set.
    // ONLY the smallest-id peer calls initialize(): openraft's
    // initialize puts the calling node into Candidate state, so every
    // node initializing makes every node campaign in term 1 and
    // transiently act as leader, appending conflicting Blank entries
    // at the same indexes (fabricated LogIds then diverge across
    // nodes). The designated initializer campaigns alone; the other
    // pristine nodes stay learners and join via AppendEntries. If
    // the smallest-id node is absent at first-ever bootstrap, start
    // it once — after the cluster exists it is not needed.
    let is_bootstrap_node = peers_map
        .keys()
        .next()
        .map(|min_id| *min_id == cfg.raft_id)
        .unwrap_or(false);
    if is_bootstrap_node && !(raft.is_initialized().await.unwrap_or(false)) {
        match raft.initialize(peers_map).await {
            Ok(()) => {}
            Err(RaftError::APIError(openraft::error::InitializeError::NotAllowed(_))) => {}
            Err(e) => {
                return Err(Error::Repl(format!(
                    "raft cluster initialization failed: {e}"
                )));
            }
        }
    }
    Ok(runtime)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repl::state::ReplConfig;
    use crate::EngineOptions;

    fn make_engine_and_state(root: &Path, id: u64) -> (Arc<crate::Engine>, Arc<ReplState>) {
        let rcfg = ReplConfig {
            mode: crate::repl::state::ReplMode::Raft,
            node_id: id.to_string(),
            initial_role: Some(crate::repl::state::Role::Replica),
            wal_sync: crate::repl::WalSync::Batch,
            wal_segment_bytes: 1 << 20,
            ..Default::default()
        };
        let state = ReplState::new(root.to_path_buf(), rcfg).expect("raft repl state");
        let opts = EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        };
        let engine = crate::Engine::open_with_options(root.to_str().expect("root utf8"), opts)
            .expect("engine open");
        (Arc::new(engine), state)
    }

    /// #332 round 2: a snapshot transfer restarted mid-stream sends a
    /// fresh offset-0 chunk, which used to count a SECOND election
    /// suppression while the first was still held. The single end on
    /// install/abandon then left depth 1 forever: `elect(false)`
    /// stuck, the node could never campaign again, and losing the
    /// leader left the cluster with no electable candidate (gateway
    /// writes rejected `no leader available` long after the
    /// surviving nodes were up). N=2 begins (one restart) + 1 end
    /// must leave no suppression; a double end must be a no-op.
    #[tokio::test]
    async fn snapshot_receive_suppression_restart_does_not_leak() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (engine, state) = make_engine_and_state(&root, 1);
        engine.init_replication().expect("init replication");
        let rcfg = RaftConfig {
            raft_id: 1,
            peers: vec![(1, "127.0.0.1:1".to_string())],
            dial_overrides: BTreeMap::new(),
            election_timeout_min_ms: 300,
            election_timeout_max_ms: 600,
            heartbeat_ms: 60,
            read_mode: RaftReadMode::default(),
            write_timeout_ms: 10_000,
            secret: None,
            faults: Arc::new(FaultControl::new()),
        };
        let runtime = start_raft_node(Arc::clone(&engine), Arc::clone(&state), rcfg)
            .await
            .expect("raft node starts");
        // Transfer attempt 1 begins; leader restarts the transfer
        // (attempt 2 begins again at offset 0); attempt 2 installs.
        runtime.snapshot_receive_begin();
        runtime.snapshot_receive_begin();
        assert!(
            runtime.election_suppressed(),
            "suppression must be held during the transfer"
        );
        runtime.snapshot_receive_end();
        assert_eq!(
            runtime.elect_suppress.load(Ordering::SeqCst),
            0,
            "N=2 snapshot begins + 1 end leaked election suppression (depth>0 pins elect(false) forever)"
        );
        // A second end (watcher abandonment after the handler already
        // ended, or an abort for a transfer that never began) is safe.
        runtime.snapshot_receive_end();
        assert_eq!(runtime.elect_suppress.load(Ordering::SeqCst), 0);
        // Normal pairing still suppresses between begin and end.
        runtime.snapshot_receive_begin();
        assert!(runtime.election_suppressed());
        runtime.snapshot_receive_end();
        assert!(!runtime.election_suppressed());
        eprintln!("332r2: N=2 begins + 1 end leaves suppression depth 0 (no leak)");
        runtime.shutdown().await;
    }

    fn blank_entry(term: u64, leader: u64, index: u64) -> RaftEntry {
        RaftEntry {
            log_id: make_log_id(term, leader, index),
            payload: EntryPayload::Blank,
        }
    }

    /// Append `count` Blank entries (raft indexes `start..start+count`,
    /// term 1 / leader 1) directly to the WAL, mirroring what
    /// `RaftLogStore::append` persists (frame v3 stamps leader 1).
    /// `meta` is kept for call-site compatibility and no longer used.
    fn append_blanks(wal: &Wal, _meta: &RaftMetaFile, start: u64, count: u64) {
        for i in 0..count {
            let index = start + i;
            let rec = LogRecord::new_with_leader(index + 1, 1, 1, RecordKind::Noop);
            assert!(wal.append_at(&rec).expect("wal append_at"), "fresh seq");
        }
        wal.sync().expect("wal sync");
    }

    fn persisted_applied_seq(root: &Path) -> u64 {
        let text = std::fs::read_to_string(root.join(".repl_state")).expect(".repl_state exists");
        for line in text.lines() {
            if let Some(v) = line.strip_prefix("applied_seq=") {
                return v.trim().parse().expect(".repl_state applied_seq parses");
            }
        }
        panic!(".repl_state has no applied_seq line: {text:?}");
    }

    /// #101 watchdog predicate: a leader owed replication to a peer
    /// and making no progress for >=30 s is stalled; idle-but-caught-up,
    /// follower, peerless and recently-progressing leaders are not.
    #[test]
    fn leader_replication_stalled_cases() {
        let long = Duration::from_secs(31);
        let short = Duration::from_secs(3);
        // Lagging peer (matched behind commit), no progress: stalled.
        assert!(leader_replication_stalled(
            true,
            6200,
            6200,
            &[(2, 0)],
            long
        ));
        // Uncommitted tail beyond commit with peer caught up to commit.
        assert!(leader_replication_stalled(
            true,
            6199,
            6200,
            &[(2, 6199)],
            long
        ));
        // Just progressed: not yet.
        assert!(!leader_replication_stalled(
            true,
            6200,
            6200,
            &[(2, 0)],
            short
        ));
        // Every peer caught up and nothing owed: idle, not stalled.
        assert!(!leader_replication_stalled(
            true,
            6200,
            6200,
            &[(2, 6200)],
            long
        ));
        // Not leader.
        assert!(!leader_replication_stalled(
            false,
            6200,
            6200,
            &[(2, 0)],
            long
        ));
        // No peers in replication set.
        assert!(!leader_replication_stalled(true, 6200, 6201, &[], long));
        // One of several peers caught up, one lagging: stalled.
        assert!(leader_replication_stalled(
            true,
            6200,
            6200,
            &[(2, 6200), (3, 12)],
            long
        ));
    }

    /// #251: the per-peer watchdog flags the one frozen follower
    /// while the other peer (and the quorum) keeps advancing; a
    /// peer whose transfer is advancing (fresh last-advance) and a
    /// caught-up peer are not flagged.
    #[test]
    fn stalled_peers_cases() {
        let base = Instant::now();
        let now = base + Duration::from_secs(31);
        // Peer 2 advanced 1 s ago (its timer was reset by a matched
        // move / snapshot chunk); peer 3 frozen for the full 31 s
        // while last_log kept growing past it: only peer 3 flags.
        let frozen: BTreeMap<u64, Instant> = [(2, base + Duration::from_secs(30)), (3, base)]
            .into_iter()
            .collect();
        let got = stalled_peers(true, 6200, &[(2, 6190), (3, 12)], &frozen, now);
        assert_eq!(got.len(), 1, "{got:?}");
        assert_eq!(got[0].0, 3);
        assert_eq!(got[0].1, 12);
        assert!(got[0].2 >= Duration::from_secs(30));
        // Snapshot transfer advancing to peer 3 resets its timer in
        // the watcher, so the same frozen matched no longer flags.
        let advancing: BTreeMap<u64, Instant> = [
            (2, base + Duration::from_secs(30)),
            (3, base + Duration::from_secs(29)),
        ]
        .into_iter()
        .collect();
        assert!(stalled_peers(true, 6200, &[(2, 6190), (3, 12)], &advancing, now).is_empty());
        // Caught-up peer (matched == last_log) owes nothing, however
        // long ago it last advanced (idle leader).
        let idle: BTreeMap<u64, Instant> = [(2, base)].into_iter().collect();
        assert!(stalled_peers(true, 6200, &[(2, 6200)], &idle, now).is_empty());
        // Lagging but nothing owed beyond matched (no new entries):
        // matched == last_log covered above; matched < last_log with
        // a just-started timer does not flag yet.
        let fresh: BTreeMap<u64, Instant> =
            [(2, base + Duration::from_secs(30))].into_iter().collect();
        assert!(stalled_peers(true, 6200, &[(2, 0)], &fresh, now).is_empty());
        // Not leader: never.
        assert!(stalled_peers(false, 6200, &[(2, 0)], &frozen, now).is_empty());
        // Unknown peer (no timer entry): starts timing on first
        // sight, never flagged.
        assert!(stalled_peers(true, 6200, &[(9, 0)], &frozen, now).is_empty());
    }

    /// F3 cooldown backoff: bound, doubling per consecutive
    /// settle-bound failure, capped at 600 s.
    #[test]
    fn snapshot_settle_cooldown_duration_cases() {
        let b = Duration::from_secs(2);
        assert_eq!(snapshot_settle_cooldown_duration(b, 0), b);
        assert_eq!(
            snapshot_settle_cooldown_duration(b, 1),
            Duration::from_secs(2)
        );
        assert_eq!(
            snapshot_settle_cooldown_duration(b, 2),
            Duration::from_secs(4)
        );
        assert_eq!(
            snapshot_settle_cooldown_duration(b, 3),
            Duration::from_secs(8)
        );
        assert_eq!(
            snapshot_settle_cooldown_duration(b, 4),
            Duration::from_secs(16)
        );
        assert_eq!(
            snapshot_settle_cooldown_duration(b, 5),
            Duration::from_secs(32)
        );
        assert_eq!(
            snapshot_settle_cooldown_duration(b, 99),
            Duration::from_secs(32)
        );
        // Default-sized bound caps at 600 s.
        assert_eq!(
            snapshot_settle_cooldown_duration(Duration::from_secs(120), 99),
            Duration::from_secs(600)
        );
        assert_eq!(
            snapshot_settle_cooldown_duration(Duration::from_secs(600), 1),
            Duration::from_secs(600)
        );
    }

    /// #265: a waiting follower shortens the settle cooldown sleep
    /// to the 5 s retry step; without demand the full exponential
    /// cooldown stands (policy builds), and a remainder within one
    /// step is slept out either way.
    #[test]
    fn settle_cooldown_retry_now_cases() {
        assert!(settle_cooldown_retry_now(Duration::from_secs(600), true));
        assert!(settle_cooldown_retry_now(
            Duration::from_secs(5) + Duration::from_millis(1),
            true
        ));
        assert!(!settle_cooldown_retry_now(Duration::from_secs(5), true));
        assert!(!settle_cooldown_retry_now(Duration::from_secs(600), false));
        assert!(!settle_cooldown_retry_now(Duration::ZERO, true));
        assert_eq!(SETTLE_COOLDOWN_RETRY_STEP, Duration::from_secs(5));
    }

    /// #266: oversized multi-entry AppendEntries payloads get a
    /// strictly smaller entry hint that fits the byte bound; fitting
    /// payloads and single entries are never refused.
    #[test]
    fn append_entries_too_large_hint_cases() {
        let bound = 128 * 1024;
        // 300 entries in ~2.7 MB -> hint ≈ 300*128KiB/2.7MB ≈ 14.
        let hint = append_entries_too_large_hint(300, 2_700_000, bound).expect("hint");
        assert!((1..300).contains(&hint), "hint={hint}");
        assert!(hint <= 15, "hint={hint} must fit the bound");
        // Exactly at the bound: fits, no refusal.
        assert_eq!(append_entries_too_large_hint(300, bound, bound), None);
        // One byte over with 2 entries: hint clamps to 1.
        assert_eq!(append_entries_too_large_hint(2, bound + 1, bound), Some(1));
        // Single entry is never split/refused, however large.
        assert_eq!(append_entries_too_large_hint(1, bound * 10, bound), None);
        // Zero entries (heartbeat) never refused.
        assert_eq!(append_entries_too_large_hint(0, bound * 10, bound), None);
    }

    /// #265: demand = leader + some peer behind the snapshot
    /// coverage; caught-up peers, followers, and no-coverage never
    /// demand.
    #[test]
    fn snapshot_demand_needed_cases() {
        assert!(snapshot_demand_needed(true, &[(2, 0), (3, 5000)], 5000));
        assert!(snapshot_demand_needed(true, &[(2, 4999)], 5000));
        assert!(!snapshot_demand_needed(true, &[(2, 5000), (3, 6000)], 5000));
        assert!(!snapshot_demand_needed(false, &[(2, 0)], 5000));
        assert!(!snapshot_demand_needed(true, &[(2, 0)], 0));
        assert!(!snapshot_demand_needed(true, &[], 5000));
    }

    /// #281: on-demand retry backoff is 1 s doubling to a 30 s cap.
    #[test]
    fn snapshot_build_retry_backoff_cases() {
        assert_eq!(snapshot_build_retry_backoff(1), Duration::from_secs(1));
        assert_eq!(snapshot_build_retry_backoff(2), Duration::from_secs(2));
        assert_eq!(snapshot_build_retry_backoff(3), Duration::from_secs(4));
        assert_eq!(snapshot_build_retry_backoff(4), Duration::from_secs(8));
        assert_eq!(snapshot_build_retry_backoff(5), Duration::from_secs(16));
        assert_eq!(snapshot_build_retry_backoff(6), Duration::from_secs(30));
        assert_eq!(snapshot_build_retry_backoff(99), Duration::from_secs(30));
    }

    fn on_demand_test_builder(
        engine: &Arc<crate::Engine>,
        state: &Arc<ReplState>,
        meta: &Arc<RaftMetaFile>,
        faults: &Arc<FaultControl>,
    ) -> SnapshotBuilderImpl {
        SnapshotBuilderImpl {
            engine: Arc::clone(engine),
            state: Arc::clone(state),
            meta: Arc::clone(meta),
            cache: Arc::new(RwLock::new(None)),
            snapshot_settle_cooldown: Arc::new(Mutex::new(SnapshotSettleCooldown::default())),
            snapshot_demand: Arc::new(AtomicBool::new(false)),
            faults: Arc::clone(faults),
            build_flight: new_snapshot_build_flight(),
            cluster_tag: None,
            apply_tracker: Arc::new(ApplyTracker::default()),
        }
    }

    async fn on_demand_setup(
        root: &Path,
        blanks: u64,
    ) -> (
        Arc<crate::Engine>,
        Arc<ReplState>,
        Arc<RaftMetaFile>,
        Arc<FaultControl>,
    ) {
        let (engine, state) = make_engine_and_state(root, 1);
        engine.init_replication().expect("init replication");
        let meta = RaftMetaFile::open(&state).expect("meta open");
        let faults = Arc::new(FaultControl::new());
        let wal = state.wal().expect("wal attached");
        append_blanks(&wal, &meta, 0, blanks);
        let mut sm = RaftSM::new(
            Arc::clone(&engine),
            Arc::clone(&state),
            Arc::clone(&meta),
            Arc::clone(&faults),
        );
        let entries: Vec<RaftEntry> = (0..blanks).map(|i| blank_entry(1, 1, i)).collect();
        sm.apply(entries).await.expect("apply blanks");
        (engine, state, meta, faults)
    }

    /// #281: a restarted leader (empty cache) serves the persisted
    /// package kept by the startup sweep with zero builds.
    #[tokio::test]
    async fn snapshot_on_demand_serves_persisted_package_without_build() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (engine, state, meta, faults) = on_demand_setup(&root, 10).await;
        let builder = on_demand_test_builder(&engine, &state, &meta, &faults);
        let built = builder
            .build_snapshot_single_flight()
            .await
            .expect("initial build");
        assert_eq!(faults.snapshot_builds_started(), 1);
        let pkg = root
            .join(".snapshots")
            .join(format!("{}.pkg", built.meta.snapshot_id));
        assert!(
            pkg.exists(),
            "persisted package at {} missing",
            pkg.display()
        );
        // Fresh SM (restarted leader): empty cache, same faults
        // counter, purge coverage recorded.
        meta.update(|m| m.purged = built.meta.last_log_id)
            .expect("record purged");
        let mut sm = RaftSM::new(
            Arc::clone(&engine),
            Arc::clone(&state),
            Arc::clone(&meta),
            Arc::clone(&faults),
        );
        let got = sm
            .get_current_snapshot()
            .await
            .expect("get_current_snapshot")
            .expect("persisted package must be served");
        assert_eq!(got.meta.last_log_id, built.meta.last_log_id);
        assert_eq!(
            faults.snapshot_builds_started(),
            1,
            "persisted package served with no build"
        );
    }

    /// #281: empty cache + no package + purged log builds on
    /// demand; injected build failures are retried with backoff
    /// (1 s + 2 s) instead of surfacing an error.
    #[tokio::test]
    async fn snapshot_on_demand_builds_after_injected_failures() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (engine, state, meta, faults) = on_demand_setup(&root, 10).await;
        meta.update(|m| m.purged = Some(make_log_id(1, 1, 9)))
            .expect("record purged");
        faults.set_snapshot_build_failures_remaining(2);
        let mut sm = RaftSM::new(
            Arc::clone(&engine),
            Arc::clone(&state),
            Arc::clone(&meta),
            Arc::clone(&faults),
        );
        let t0 = Instant::now();
        let got = sm
            .get_current_snapshot()
            .await
            .expect("get_current_snapshot must not error")
            .expect("on-demand build must produce a snapshot");
        assert!(got.meta.last_log_id.is_some());
        assert_eq!(
            faults.snapshot_builds_started(),
            3,
            "2 injected failures + 1 successful build"
        );
        assert!(
            t0.elapsed() >= Duration::from_secs(3),
            "backoff 1s+2s must elapse, got {:?}",
            t0.elapsed()
        );
    }

    /// #281: nothing purged + no package + empty cache returns
    /// `None` (the only legal `None`) and builds nothing.
    #[tokio::test]
    async fn snapshot_on_demand_none_when_nothing_purged() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (engine, state, meta, faults) = on_demand_setup(&root, 10).await;
        let mut sm = RaftSM::new(
            Arc::clone(&engine),
            Arc::clone(&state),
            Arc::clone(&meta),
            Arc::clone(&faults),
        );
        let got = sm
            .get_current_snapshot()
            .await
            .expect("get_current_snapshot");
        assert!(got.is_none(), "nothing purged: None expected, got {got:?}");
        assert_eq!(faults.snapshot_builds_started(), 0);
    }

    /// #304: a built package records its whole-file SHA-256 digest,
    /// last_log_id and snapshot id in the persisted meta (one
    /// write); a foreign-tagged package at the recorded name/seq,
    /// a same-tag package with different bytes (digest-only
    /// mismatch), a renamed own package and a truncated own
    /// package are each ignored by the fast path (file NOT
    /// deleted), rebuilt on demand, and the rebuilt snapshot
    /// covers the same last_log_id. N = 4 tamper cases.
    #[tokio::test]
    async fn snapshot304_tampered_persisted_packages_are_ignored_and_rebuilt() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (engine, state, meta, faults) = on_demand_setup(&root, 10).await;
        let builder = on_demand_test_builder(&engine, &state, &meta, &faults);
        let built = builder
            .build_snapshot_single_flight()
            .await
            .expect("initial build");
        assert_eq!(faults.snapshot_builds_started(), 1);
        let snap_dir = root.join(".snapshots");
        let pkg = snap_dir.join(format!("{}.pkg", built.meta.snapshot_id));
        assert!(pkg.exists(), "persisted package missing");
        // Decision (1): identity recorded in the persisted meta.
        let recorded = meta.snapshot();
        assert_eq!(
            recorded.snapshot_pkg_digest.as_deref(),
            Some(sha256_hex_of_file(&pkg).expect("digest own pkg").as_str())
        );
        assert_eq!(recorded.snapshot_pkg_last_log_id, built.meta.last_log_id);
        assert_eq!(
            recorded.snapshot_pkg_id.as_deref(),
            Some(built.meta.snapshot_id.as_str())
        );
        let own_seq = {
            let mut f = std::fs::File::open(&pkg).expect("open own pkg");
            read_package_header(&mut f)
                .expect("own header")
                .manifest
                .seq
        };
        meta.update(|m| m.purged = built.meta.last_log_id)
            .expect("record purged");

        // Foreign package builder: different staged bytes, same
        // manifest seq/term, caller-chosen cluster tag; written
        // over the recorded package path (name + seq both match).
        let write_foreign = |name_dir: &Path, tag: Option<String>, payload: &[u8]| -> PathBuf {
            let staged = name_dir.to_path_buf();
            std::fs::create_dir_all(&staged).expect("foreign staged dir");
            std::fs::write(staged.join("f.bin"), payload).expect("foreign staged file");
            let mut manifest = snap1_test_manifest(vec![crate::repl::snapshot::SnapshotEntry {
                path: "f.bin".into(),
                len: payload.len() as u64,
                crc: crate::partition::crc32c_fast(payload),
            }]);
            manifest.seq = own_seq;
            manifest.term = 1;
            manifest.cluster_tag = tag;
            let out = staged.with_extension("pkg");
            package_snapshot_file(&staged, &manifest, &out).expect("write foreign pkg");
            out
        };
        let fresh_sm_current = |engine: &Arc<crate::Engine>,
                                state: &Arc<ReplState>,
                                meta: &Arc<RaftMetaFile>,
                                faults: &Arc<FaultControl>| {
            let engine = Arc::clone(engine);
            let state = Arc::clone(state);
            let meta = Arc::clone(meta);
            let faults = Arc::clone(faults);
            async move {
                let mut sm = RaftSM::new(engine, state, meta, faults);
                sm.get_current_snapshot()
                    .await
                    .expect("get_current_snapshot")
                    .expect("a snapshot must be produced (rebuild)")
            }
        };

        // Case 1: foreign cluster tag, same name + seq, CRC-valid.
        let foreign1 = write_foreign(
            &dir.path().join("foreign1"),
            Some("f".repeat(64)),
            b"other-cluster-payload-1",
        );
        std::fs::copy(&foreign1, &pkg).expect("place foreign pkg at recorded name");
        let got = fresh_sm_current(&engine, &state, &meta, &faults).await;
        assert_eq!(got.meta.last_log_id, built.meta.last_log_id);
        assert_eq!(faults.snapshot_builds_started(), 2, "case 1 must rebuild");
        assert!(pkg.exists(), "case 1: ignored file must not be deleted");

        // Case 2: same tag (None == None), same name + seq,
        // different bytes: only the digest gate can reject it.
        let pkg2 = snap_dir.join(format!("{}.pkg", got.meta.snapshot_id));
        let foreign2 = write_foreign(
            &dir.path().join("foreign2"),
            None,
            b"same-tag-different-bytes-2",
        );
        std::fs::copy(&foreign2, &pkg2).expect("place digest-mismatch pkg");
        let got = fresh_sm_current(&engine, &state, &meta, &faults).await;
        assert_eq!(got.meta.last_log_id, built.meta.last_log_id);
        assert_eq!(faults.snapshot_builds_started(), 3, "case 2 must rebuild");
        assert!(pkg2.exists(), "case 2: ignored file must not be deleted");

        // Case 3: own package renamed away from its recorded name.
        let pkg3 = snap_dir.join(format!("{}.pkg", got.meta.snapshot_id));
        let renamed = snap_dir.join("raft-424242-renamed.pkg");
        std::fs::rename(&pkg3, &renamed).expect("rename own pkg");
        let got = fresh_sm_current(&engine, &state, &meta, &faults).await;
        assert_eq!(got.meta.last_log_id, built.meta.last_log_id);
        assert_eq!(faults.snapshot_builds_started(), 4, "case 3 must rebuild");
        assert!(renamed.exists(), "case 3: ignored file must not be deleted");

        // Case 4: own package truncated by one byte.
        let pkg4 = snap_dir.join(format!("{}.pkg", got.meta.snapshot_id));
        let len = std::fs::metadata(&pkg4).expect("pkg4 meta").len();
        let f = std::fs::OpenOptions::new()
            .write(true)
            .open(&pkg4)
            .expect("open pkg4");
        f.set_len(len - 1).expect("truncate pkg4");
        drop(f);
        let got = fresh_sm_current(&engine, &state, &meta, &faults).await;
        assert_eq!(got.meta.last_log_id, built.meta.last_log_id);
        assert_eq!(faults.snapshot_builds_started(), 5, "case 4 must rebuild");
        assert!(pkg4.exists(), "case 4: ignored file must not be deleted");
    }

    /// #304: the follower cluster-tag gate accepts a package
    /// carrying this cluster's tag and refuses (a) a foreign tag
    /// and (b) a missing tag when one is expected, and derives
    /// distinct tags from distinct secrets (never the secret).
    #[test]
    fn snapshot304_cluster_tag_gate_and_derivation() {
        let dir = tempfile::tempdir().expect("tempdir");
        let staged = dir.path().join("staged");
        std::fs::create_dir_all(&staged).expect("staged dir");
        std::fs::write(staged.join("f.bin"), b"payload").expect("staged file");
        let tag_a = cluster_tag_for_secret(Some(b"cluster-a-secret")).expect("tag for secret a");
        let tag_b = cluster_tag_for_secret(Some(b"cluster-b-secret")).expect("tag for secret b");
        assert_ne!(tag_a, tag_b);
        assert!(!tag_a.contains("cluster-a"), "tag must not leak the secret");
        assert_eq!(cluster_tag_for_secret(None), None);
        let write_pkg = |name: &str, tag: Option<String>| {
            let mut manifest = snap1_test_manifest(vec![crate::repl::snapshot::SnapshotEntry {
                path: "f.bin".into(),
                len: 7,
                crc: crate::partition::crc32c_fast(b"payload"),
            }]);
            manifest.cluster_tag = tag;
            let pkg = dir.path().join(name);
            package_snapshot_file(&staged, &manifest, &pkg).expect("write pkg");
            pkg
        };
        let own = write_pkg("own.pkg", Some(tag_a.clone()));
        assert!(
            package_cluster_tag_matches(&own, Some(tag_a.as_str())).is_ok(),
            "own tag must pass"
        );
        assert!(
            package_cluster_tag_matches(&own, Some(tag_b.as_str())).is_err(),
            "foreign tag must be refused"
        );
        let untagged = write_pkg("untagged.pkg", None);
        assert!(
            package_cluster_tag_matches(&untagged, Some(tag_a.as_str())).is_err(),
            "missing tag must be refused when a tag is expected"
        );
        assert!(
            package_cluster_tag_matches(&untagged, None).is_ok(),
            "no-secret mode: untagged package passes"
        );
    }

    /// #281: 3 concurrent demanders share exactly one build.
    #[tokio::test]
    async fn snapshot_single_flight_one_build_for_concurrent_callers() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (engine, state, meta, faults) = on_demand_setup(&root, 10).await;
        faults.set_snapshot_build_delay_ms(400);
        let builder = Arc::new(on_demand_test_builder(&engine, &state, &meta, &faults));
        let mut handles = Vec::new();
        for _ in 0..3 {
            let b = Arc::clone(&builder);
            handles.push(tokio::spawn(async move {
                b.build_snapshot_single_flight()
                    .await
                    .expect("shared build")
            }));
        }
        let mut ids = Vec::new();
        for h in handles {
            ids.push(h.await.expect("task").meta.snapshot_id);
        }
        assert!(ids.windows(2).all(|w| w[0] == w[1]), "ids={ids:?}");
        assert_eq!(
            faults.snapshot_builds_started(),
            1,
            "3 concurrent callers must share exactly 1 build"
        );
    }

    /// #281: the startup sweep keeps exactly the newest valid
    /// package and deletes superseded, corrupt and `.tmp` files.
    #[test]
    fn snapshot_package_sweep_keeps_newest_valid_only() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        let snap_dir = root.join(".snapshots");
        std::fs::create_dir_all(&snap_dir).expect("snap dir");
        let staged = dir.path().join("staged");
        std::fs::create_dir_all(&staged).expect("staged dir");
        std::fs::write(staged.join("f.bin"), b"payload").expect("staged file");
        let write_pkg = |name: &str, seq: u64| {
            let mut manifest = snap1_test_manifest(vec![crate::repl::snapshot::SnapshotEntry {
                path: "f.bin".into(),
                len: 7,
                crc: crate::partition::crc32c_fast(b"payload"),
            }]);
            manifest.seq = seq;
            let pkg = snap_dir.join(name);
            package_snapshot_file(&staged, &manifest, &pkg).expect("write pkg");
            pkg
        };
        let older = write_pkg("raft-2-1-old.pkg", 2);
        let newest_valid = write_pkg("raft-5-1-new.pkg", 5);
        let corrupt = write_pkg("raft-9-1-bad.pkg", 9);
        let mut bytes = std::fs::read(&corrupt).expect("read corrupt pkg");
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        std::fs::write(&corrupt, &bytes).expect("corrupt pkg");
        let partial = snap_dir.join("raft-1-x.pkg.tmp");
        std::fs::write(&partial, b"partial").expect("write tmp");
        let keep = snap_dir.join("keep.txt");
        std::fs::write(&keep, b"keep").expect("write keep");
        sweep_snapshot_packages(&root, &RaftMeta::default(), None);
        assert!(newest_valid.exists(), "newest valid package kept");
        assert!(!older.exists(), "superseded package deleted");
        assert!(!corrupt.exists(), "corrupt package deleted");
        assert!(!partial.exists(), ".tmp partial deleted");
        assert!(keep.exists(), "non-package files untouched");
    }

    fn set_persisted_applied_seq(root: &Path, wal_seq: u64) {
        let path = root.join(".repl_state");
        let text = std::fs::read_to_string(&path).expect(".repl_state exists");
        let mut out = String::new();
        for line in text.lines() {
            // Strip the stale CRC trailer; a fresh one is
            // recomputed over the rewritten body below (the
            // loader requires a verifying trailer).
            if line.starts_with("crc=") {
                continue;
            }
            if line.starts_with("applied_seq=") {
                out.push_str(&format!("applied_seq={wal_seq}"));
            } else {
                out.push_str(line);
            }
            out.push('\n');
        }
        out.push_str(&format!(
            "crc={:08x}\n",
            crate::repl::log::crc32c(out.as_bytes())
        ));
        std::fs::write(&path, out).expect("rewrite .repl_state");
    }

    /// HIGH-7: a data tree restored from an online backup (seeded
    /// `.repl_state` with `applied_seq == snap_base_seq`, empty WAL,
    /// no Raft meta coverage) must be seeded at startup so a new
    /// cluster bootstrapped from the backup converges instead of
    /// splitting: the base LogId becomes purged/snapshot/committed
    /// and the WAL floor sits at the base seq. A mismatched tree
    /// (applied != snapshot base) is left untouched, and a BASE
    /// header that does not match the snapshot base is refused
    /// untouched (#405 step 405-3: the header leader is 7 here,
    /// deliberately not the bootstrapping node's id 1, so a
    /// fabricated leader fails this test).
    #[test]
    fn seed_backup_log_base_seeds_restored_backup_tree() {
        fn prepare(root: &Path, applied: u64, snap_base: u64, hdr_seq: u64) {
            std::fs::create_dir_all(root).expect("root");
            {
                let (engine, state) = make_engine_and_state(root, 1);
                engine.init_replication().expect("init replication");
                state.wal().expect("wal").close().expect("wal close");
            }
            std::thread::sleep(Duration::from_millis(20));
            // Simulate the plain-restore shape (#405-3): seeded
            // `.repl_state` (ops::write_seeded_repl_state) plus the
            // live WAL BASE header the restore writes
            // (ops::write_restored_base_header) — here the exact
            // base `(hdr_seq, term 1, leader 7)`, WAL empty.
            let _ = std::fs::remove_dir_all(root.join("wal"));
            std::fs::create_dir_all(root.join("wal")).expect("wal dir");
            crate::repl::log::write_live_base_header(&root.join("wal"), hdr_seq, 1, 7)
                .expect("write restored BASE header");
            set_persisted_applied_seq(root, applied);
            let path = root.join(".repl_state");
            let text = std::fs::read_to_string(&path).expect(".repl_state");
            if !text.contains("snap_base_seq=") {
                // Strip the CRC trailer set_persisted_applied_seq
                // sealed, append the snap-base lines, and reseal.
                let mut body: String = text
                    .lines()
                    .filter(|l| !l.starts_with("crc="))
                    .map(|l| format!("{l}\n"))
                    .collect();
                body.push_str(&format!(
                    "snap_base_seq={snap_base}\nsnap_base_term=1\nsnap_base_crc=00000001\n"
                ));
                body.push_str(&format!(
                    "crc={:08x}\n",
                    crate::repl::log::crc32c(body.as_bytes())
                ));
                std::fs::write(&path, body).expect("rewrite .repl_state");
            }
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        prepare(&root, 10, 10, 10);
        let (_engine, state) = make_engine_and_state(&root, 1);
        _engine.init_replication().expect("init replication");
        assert_eq!(state.applied_seq(), 10, "seeded applied_seq loaded");
        assert_eq!(state.snapshot_base(), Some((10, 1, Some(1))));
        let meta = RaftMetaFile::open(&state).expect("meta open");
        let peers: BTreeMap<u64, BasicNode> = BTreeMap::from([
            (1, BasicNode::new("127.0.0.1:1")),
            (2, BasicNode::new("127.0.0.1:2")),
            (3, BasicNode::new("127.0.0.1:3")),
        ]);
        seed_backup_log_base(&state, &meta, 1, &peers).expect("seed backup log base");
        let snap = meta.snapshot();
        // Exact header identity: leader 7 (the restored frame's
        // proposer), NOT this node's raft id 1 — the pre-405-3
        // fabricated-leader shape fails here (leader 1).
        let lid = make_log_id(1, 7, 9);
        assert_eq!(snap.purged, Some(lid), "base must be recorded purged");
        assert_eq!(snap.snapshot, Some(lid), "base must be recorded snapshot");
        assert_eq!(
            snap.snapshot_installed,
            Some(lid),
            "base must be recorded snapshot_installed"
        );
        assert_eq!(snap.committed, Some(lid), "base must be recorded committed");
        // Membership + vote must be seeded too: openraft treats any
        // node with a log id as already initialized, so without a
        // persisted membership the bootstrap `initialize()` is
        // skipped and the node (a learner with no voters) can never
        // campaign — the new-cluster-from-backup deadlock.
        let seeded = snap.membership.expect("membership must be seeded");
        assert_eq!(seeded.log_id(), &Some(lid));
        let voters: Vec<u64> = seeded.voter_ids().collect();
        assert_eq!(voters, vec![1, 2, 3], "seeded membership voters = peers");
        assert_eq!(
            snap.vote,
            Some(Vote::new(1, 1)),
            "uncommitted vote in the backup term must be seeded"
        );
        let wal = state.wal().expect("wal attached");
        assert_eq!(
            wal.wal_base(),
            (10, 1, 7),
            "seeding must read, never rewrite, the restored BASE header"
        );
        assert_eq!(
            wal.next_seq(),
            11,
            "WAL floor rests at the header base seq (no repair reset)"
        );

        // Join-from-backup: a restored node that is
        // NOT the smallest peer must be REFUSED clearly, before
        // any mutation (measured: seeding membership+vote broke
        // add-node with `has to forward request to: None, None`;
        // seeding only the fabricated base LogId panics
        // openraft's follower handler and never converges).
        let root3 = dir.path().join("data3");
        prepare(&root3, 10, 10, 10);
        let (_engine3, state3) = make_engine_and_state(&root3, 4);
        _engine3.init_replication().expect("init replication 3");
        let meta3 = RaftMetaFile::open(&state3).expect("meta open 3");
        let peers4: BTreeMap<u64, BasicNode> = BTreeMap::from([
            (1, BasicNode::new("127.0.0.1:1")),
            (2, BasicNode::new("127.0.0.1:2")),
            (3, BasicNode::new("127.0.0.1:3")),
            (4, BasicNode::new("127.0.0.1:4")),
        ]);
        let err = seed_backup_log_base(&state3, &meta3, 4, &peers4)
            .expect_err("join-from-backup must be refused clearly");
        assert!(
            err.to_string()
                .contains("cannot join an existing Raft cluster"),
            "refusal must be actionable: {err}"
        );
        assert!(
            err.to_string().contains("empty data directory"),
            "refusal must name the supported path: {err}"
        );
        let snap3 = meta3.snapshot();
        assert_eq!(snap3.purged, None, "refused join must not seed coverage");
        assert_eq!(snap3.snapshot, None, "refused join must not seed coverage");
        assert_eq!(snap3.committed, None, "refused join must not seed coverage");
        assert_eq!(
            snap3.membership, None,
            "refused join must not seed membership"
        );
        assert_eq!(snap3.vote, None, "refused join must not seed a vote");
        assert_eq!(
            state3.wal().expect("wal attached 3").wal_base(),
            (10, 1, 7),
            "refused join must not modify the restored BASE header"
        );
        assert_eq!(
            state3.wal().expect("wal attached 3").next_seq(),
            11,
            "refused join must not move the WAL floor (restored header already rests it)"
        );

        // Negative: applied != snapshot base -> untouched.
        let root2 = dir.path().join("data2");
        prepare(&root2, 3, 10, 10);
        let (_engine2, state2) = make_engine_and_state(&root2, 1);
        _engine2.init_replication().expect("init replication 2");
        let meta2 = RaftMetaFile::open(&state2).expect("meta open 2");
        seed_backup_log_base(&state2, &meta2, 1, &peers).expect("seed no-op");
        let snap2 = meta2.snapshot();
        assert_eq!(snap2.purged, None, "mismatched tree must not be seeded");
        assert_eq!(snap2.committed, None);

        // Negative (#405-3): BASE header seq != snapshot base ->
        // refused loudly, tree untouched (never guess a base, and
        // never fall back to the deleted floor reset).
        let root4 = dir.path().join("data4");
        prepare(&root4, 10, 10, 9);
        let (_engine4, state4) = make_engine_and_state(&root4, 1);
        _engine4.init_replication().expect("init replication 4");
        let meta4 = RaftMetaFile::open(&state4).expect("meta open 4");
        let err4 = seed_backup_log_base(&state4, &meta4, 1, &peers)
            .expect_err("header/snapshot-base mismatch must be refused");
        assert!(
            err4.to_string()
                .contains("does not match the snapshot base"),
            "refusal must name the mismatch: {err4}"
        );
        assert!(
            err4.to_string().contains("not modified"),
            "refusal must state the tree is untouched: {err4}"
        );
        let snap4 = meta4.snapshot();
        assert_eq!(
            snap4.purged, None,
            "refused mismatch must not seed coverage"
        );
        assert_eq!(
            snap4.snapshot, None,
            "refused mismatch must not seed coverage"
        );
        assert_eq!(
            snap4.committed, None,
            "refused mismatch must not seed coverage"
        );
        assert_eq!(
            snap4.membership, None,
            "refused mismatch must not seed membership"
        );
        assert_eq!(snap4.vote, None, "refused mismatch must not seed a vote");
        let wal4 = state4.wal().expect("wal attached 4");
        assert_eq!(
            wal4.wal_base(),
            (9, 1, 7),
            "refused mismatch must not rewrite BASE"
        );
        assert_eq!(
            wal4.next_seq(),
            10,
            "refused mismatch must not move the floor"
        );
        println!("405-3 seed_backup_log_base cases N=4 (seed+join-refusal+applied-mismatch+header-mismatch)");
    }

    /// Regression (killed-node restart): `purge()` destroys WAL
    /// entries, so the applied watermark must be durable on disk
    /// BEFORE the compaction it gates. Pre-fix, `.repl_state`
    /// `applied_seq` stayed at its startup value (0) for a whole
    /// stable term, and a cold restart reported that stale value to
    /// Openraft, which then tried to re-apply purged-away entries
    /// and fail-stopped startup.
    #[tokio::test]
    async fn purge_persists_applied_watermark_before_compacting() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (engine, state) = make_engine_and_state(&root, 1);
        engine.init_replication().expect("init replication");
        let meta = RaftMetaFile::open(&state).expect("meta open");
        let wal = state.wal().expect("wal attached");
        append_blanks(&wal, &meta, 0, 10);

        let mut sm = RaftSM::new(
            Arc::clone(&engine),
            Arc::clone(&state),
            Arc::clone(&meta),
            Arc::new(FaultControl::new()),
        );
        let entries: Vec<RaftEntry> = (0..10).map(|i| blank_entry(1, 1, i)).collect();
        sm.apply(entries).await.expect("apply blanks");
        assert_eq!(state.applied_seq(), 10);

        let mut log_store = RaftLogStore::new(Arc::clone(&state), Arc::clone(&meta));
        log_store
            .save_committed(Some(make_log_id(1, 1, 9)))
            .await
            .expect("save committed");
        log_store
            .purge(make_log_id(1, 1, 5))
            .await
            .expect("purge to 5");

        let persisted = persisted_applied_seq(&root);
        assert!(
            persisted >= 6,
            "purge to raft index 5 (wal seq 6) must persist an applied watermark \
             covering it; .repl_state applied_seq={persisted}"
        );
    }

    /// Review #463 regression at the Raft purge call site
    /// (`before = log_id.index + 2` capped by `retention_floor_cap`):
    /// when applied == last_seq and the sync floors are caught up,
    /// `before == last_seq + 1` — past the active segment's last
    /// seq. The purge must advance the durable WAL base to the
    /// retained active segment BEFORE unlinking the sealed ones,
    /// or the next `Wal::open` refuses the directory. Small
    /// segments so the active segment is not the first.
    #[tokio::test]
    async fn purge_to_last_entry_reopens_with_exact_base_405_2() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let rcfg = ReplConfig {
            mode: crate::repl::state::ReplMode::Raft,
            node_id: "1".to_string(),
            initial_role: Some(crate::repl::state::Role::Replica),
            wal_sync: crate::repl::WalSync::Batch,
            wal_segment_bytes: 512,
            ..Default::default()
        };
        let state = Arc::new(ReplState::new(root.clone(), rcfg).expect("raft repl state"));
        let opts = EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        };
        let engine = Arc::new(
            crate::Engine::open_with_options(root.to_str().expect("root utf8"), opts)
                .expect("engine open"),
        );
        engine.init_replication().expect("init replication");
        let meta = RaftMetaFile::open(&state).expect("meta open");
        let wal = state.wal().expect("wal attached");
        append_blanks(&wal, &meta, 0, 40);
        let mut sm = RaftSM::new(
            Arc::clone(&engine),
            Arc::clone(&state),
            Arc::clone(&meta),
            Arc::new(FaultControl::new()),
        );
        let entries: Vec<RaftEntry> = (0..40).map(|i| blank_entry(1, 1, i)).collect();
        sm.apply(entries).await.expect("apply blanks");
        assert_eq!(state.applied_seq(), 40);
        let infos = wal.segment_infos();
        assert!(infos.len() >= 2, "need sealed + active: {infos:?}");
        let active_first = infos.last().expect("active").0;

        let mut log_store = RaftLogStore::new(Arc::clone(&state), Arc::clone(&meta));
        log_store
            .save_committed(Some(make_log_id(1, 1, 39)))
            .await
            .expect("save committed");
        // applied == last_seq: purge computes before == 41 == last+1,
        // past the active segment's last seq (40).
        log_store
            .purge(make_log_id(1, 1, 39))
            .await
            .expect("purge to last entry");

        assert_eq!(
            wal.first_seq() - 1,
            wal.wal_base().0,
            "in-memory floor must sit exactly on the durable base"
        );
        assert_eq!(wal.wal_base(), (active_first - 1, 1, 1));
        assert_eq!(
            wal.segment_infos().len(),
            1,
            "only the active segment retained"
        );
        // Review #466: the LIVE Wal must still serve its retained
        // frames immediately after purge returns (no restart): the
        // compaction trims the index to the durable floor, so the
        // active segment's records stay readable on this Arc<Wal>.
        let live_last = wal
            .read_at(40)
            .expect("live read_at(last) right after purge");
        let live_rec = live_last.expect("live last frame retained after purge");
        assert_eq!((live_rec.seq, live_rec.term, live_rec.leader), (40, 1, 1));
        assert_eq!(wal.term_leader_at(40), Some((1, 1)));
        assert!(
            wal.read_at(active_first)
                .expect("live read_at(first) right after purge")
                .is_some(),
            "live first retained frame readable after purge"
        );
        let wal_dir = state.wal_dir();
        let wal_cfg = state.config().wal_config();
        wal.close().expect("close wal");
        let reopened = crate::repl::log::Wal::open(&wal_dir, wal_cfg).expect("reopen after purge");
        assert_eq!(reopened.wal_base(), (active_first - 1, 1, 1));
        assert_eq!(reopened.first_seq(), active_first);
        assert_eq!(reopened.last_seq(), 40);
        eprintln!(
            "405-2 raft purge-to-last cases N=1 (reopen base_seq={})",
            active_first - 1
        );
    }

    /// F-04: Raft meta persistence must surface a failed
    /// parent-directory sync after the rename, so the
    /// marker-before-compaction purge ordering is power-loss safe.
    #[test]
    fn f04_raft_meta_persist_surfaces_dir_sync_failure() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (_engine, state) = make_engine_and_state(&root, 1);
        let meta = RaftMetaFile::open(&state).expect("meta open");
        crate::partition::set_sync_dir_fault(true);
        let res = meta.update(|m| m.purged = Some(make_log_id(1, 1, 5)));
        crate::partition::set_sync_dir_fault(false);
        assert!(
            res.is_err(),
            "raft meta persist must fail when the post-rename dir sync fails"
        );
        meta.update(|m| m.purged = Some(make_log_id(1, 1, 5)))
            .expect("persist after disarm");
    }

    /// RAII guard for the injected persist delay.
    #[cfg(test)]
    struct PersistDelayGuard;
    #[cfg(test)]
    impl PersistDelayGuard {
        fn set(ms: u64) -> Self {
            TEST_PERSIST_DELAY_MS.store(ms, std::sync::atomic::Ordering::Relaxed);
            PersistDelayGuard
        }
    }
    #[cfg(test)]
    impl Drop for PersistDelayGuard {
        fn drop(&mut self) {
            TEST_PERSIST_DELAY_MS.store(0, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Regression (a): while a persist is parked in its
    /// (injected) fsync, `snapshot()`/`committed_index()` must not
    /// block behind the meta mutex. N = reader iterations measured.
    #[test]
    fn meta_readers_do_not_block_during_slow_persist() {
        let _gate = TEST_PERSIST_GATE.lock().unwrap_or_else(|p| p.into_inner());
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (_engine, state) = make_engine_and_state(&root, 1);
        let meta = RaftMetaFile::open(&state).expect("meta open");
        let _delay = PersistDelayGuard::set(400);
        let (tx, rx) = std::sync::mpsc::channel();
        let m2 = Arc::clone(&meta);
        let writer = std::thread::spawn(move || {
            tx.send(()).expect("signal");
            m2.update(|m| m.purged = Some(make_log_id(1, 1, 7)))
                .expect("slow persist");
        });
        rx.recv().expect("writer started");
        std::thread::sleep(Duration::from_millis(100)); // writer is inside persist
        let mut max_us = 0u128;
        let n = 100;
        for _ in 0..n {
            let t0 = std::time::Instant::now();
            let _snap = meta.snapshot();
            let _idx = meta.committed_index();
            max_us = max_us.max(t0.elapsed().as_micros());
        }
        writer.join().expect("writer done");
        println!("meta snapshot/committed_index max latency over N={n}: {max_us} us (injected persist 400 ms)");
        assert!(
            max_us < 200_000,
            "readers blocked behind persist: max {max_us} us >= 200 ms over N={n}"
        );
    }

    /// Regression (b): concurrent updates serialize; the
    /// LAST applied value wins in the persisted file (no lost
    /// update, no stale overwrite). N = total updates.
    #[test]
    fn meta_concurrent_updates_last_wins() {
        let _gate = TEST_PERSIST_GATE.lock().unwrap_or_else(|p| p.into_inner());
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (_engine, state) = make_engine_and_state(&root, 1);
        let meta = RaftMetaFile::open(&state).expect("meta open");
        let _delay = PersistDelayGuard::set(5);
        let seq = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
        let mut joins = Vec::new();
        for _ in 0..8 {
            let m = Arc::clone(&meta);
            let s = Arc::clone(&seq);
            joins.push(std::thread::spawn(move || {
                for _ in 0..25 {
                    let v = s.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    m.update(|mm| mm.purged = Some(make_log_id(1, 1, v)))
                        .expect("update");
                }
            }));
        }
        for j in joins {
            j.join().expect("writer");
        }
        drop(_delay);
        // One final persist flushes the latest snapshot.
        meta.update(|_| {}).expect("final persist");
        let reopened = RaftMetaFile::open(&state).expect("reopen");
        let purged = reopened.snapshot().purged.expect("purged persisted");
        println!(
            "meta concurrent updates N=200 final purged index={}",
            purged.index
        );
        assert_eq!(purged.index, 199, "last update must win (no lost update)");
    }

    /// #332 round 3: a burst of concurrent meta updates coalesces
    /// onto few fsync waves instead of one serialized wave per
    /// caller. With a 400 ms injected persist latency, N=8 updates
    /// serialized would take >= 3.2 s; group-committed they take
    /// at most ~2 waves. Each caller must also find its OWN update
    /// durable in the file the moment its `update()` returns
    /// (durability-before-return semantics preserved).
    #[test]
    fn meta_persist_group_commit_coalesces_burst() {
        let _gate = TEST_PERSIST_GATE.lock().unwrap_or_else(|p| p.into_inner());
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (_engine, state) = make_engine_and_state(&root, 1);
        let meta = RaftMetaFile::open(&state).expect("meta open");
        let _delay = PersistDelayGuard::set(400);
        const N: u64 = 8;
        let t0 = std::time::Instant::now();
        let mut joins = Vec::new();
        for idx in 0..N {
            let m = Arc::clone(&meta);
            let st = Arc::clone(&state);
            joins.push(std::thread::spawn(move || {
                let term = 1000 + idx;
                // #405: `term_leaders` is deleted; `committed` is the
                // arbitrary persisted field this test updates per
                // writer (with the wave's own term/leader/index).
                let want = make_log_id(term, idx + 1, 0);
                m.update(|mm| {
                    mm.committed = Some(want);
                })
                .expect("group update");
                // Durability-before-return: our own entry is in
                // the persisted file now. (Another concurrent wave
                // may already have overwritten `committed` with its
                // own value, so only the final check below is exact;
                // here the file must parse and hold *some* writer's
                // committed id for this burst.)
                let on_disk = RaftMetaFile::open(&st)
                    .expect("reopen")
                    .snapshot()
                    .committed;
                assert!(
                    on_disk.is_some(),
                    "update {idx} returned before its wave persisted it"
                );
            }));
        }
        for j in joins {
            j.join().expect("writer");
        }
        let elapsed = t0.elapsed();
        let snap = RaftMetaFile::open(&state).expect("reopen").snapshot();
        // `committed` is single-valued (the deleted `term_leaders`
        // map held one entry per writer): the surviving value must
        // be one writer's burst value, and the elapsed bound below
        // is the group-commit proof (serialized waves >= 3.2 s).
        let survivors: Vec<_> = (0..N)
            .map(|idx| make_log_id(1000 + idx, idx + 1, 0))
            .collect();
        assert!(
            snap.committed.is_some_and(|c| survivors.contains(&c)),
            "burst updates lost: committed={:?}",
            snap.committed
        );
        println!("meta group-commit N={N} survivors={:?}", snap.committed);
        eprintln!(
            "332r3: N={N} concurrent meta updates coalesced in {:?} (injected wave 400 ms; serialized would be >= {:?})",
            elapsed,
            Duration::from_millis(400 * N)
        );
        assert!(
            elapsed < Duration::from_millis(2000),
            "N={N} updates took {elapsed:?}; serialized waves would be >= {:?}, group commit must coalesce",
            Duration::from_millis(400 * N)
        );
    }

    /// Regression (c): `save_vote` on a current-thread
    /// runtime must not occupy the worker during its persist — a
    /// 10 ms ticker task keeps advancing while the persist sleeps.
    /// N = ticker ticks during save_vote.
    #[test]
    fn save_vote_does_not_occupy_current_thread_worker() {
        let _gate = TEST_PERSIST_GATE.lock().unwrap_or_else(|p| p.into_inner());
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (_engine, state) = make_engine_and_state(&root, 1);
        let meta = RaftMetaFile::open(&state).expect("meta open");
        let mut store = RaftLogStore::new(Arc::clone(&state), Arc::clone(&meta));
        let _delay = PersistDelayGuard::set(400);
        use openraft::storage::RaftLogStorage as _;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let ticks = rt.block_on(async {
            let counter = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
            let c2 = Arc::clone(&counter);
            let ticker = tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    c2.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
            });
            let before = counter.load(std::sync::atomic::Ordering::Relaxed);
            store
                .save_vote(&Vote::new_committed(9, 1))
                .await
                .expect("save_vote");
            let during = counter.load(std::sync::atomic::Ordering::Relaxed) - before;
            ticker.abort();
            during
        });
        println!("save_vote current-thread ticker ticks during persist: N={ticks}");
        assert!(
            ticks >= 20,
            "worker occupied by persist: only {ticks} ticks during 400 ms save_vote"
        );
        // And the vote really persisted. (#405: no term->leader map
        // is seeded by save_vote any more — the frame carries it.)
        let snap = meta.snapshot();
        assert_eq!(snap.vote, Some(Vote::new_committed(9, 1)));
    }

    /// Regression (d): a not-due `save_committed` must not enter
    /// the blocking pool. With a 1.5 s injected persist delay, 127
    /// not-due calls return inline (committed visible immediately,
    /// nothing persisted, zero blocking submissions); the 128th
    /// (due) call goes through the blocking persist and is awaited
    /// to completion. N = not-due calls examined.
    #[test]
    fn save_committed_not_due_skips_blocking_pool() {
        let _gate = TEST_PERSIST_GATE.lock().unwrap_or_else(|p| p.into_inner());
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (_engine, state) = make_engine_and_state(&root, 1);
        let meta = RaftMetaFile::open(&state).expect("meta open");
        let mut store = RaftLogStore::new(Arc::clone(&state), Arc::clone(&meta));
        TEST_SAVE_COMMITTED_BLOCKING_SPAWNS.store(0, std::sync::atomic::Ordering::Relaxed);
        let _delay = PersistDelayGuard::set(1500);
        use openraft::storage::RaftLogStorage as _;
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("runtime");
        let (
            not_due_elapsed,
            spawns_after_not_due,
            persisted_after_not_due,
            due_elapsed,
            spawns_after_due,
        ) = rt.block_on(async {
            let t0 = std::time::Instant::now();
            for i in 1..=127u64 {
                store
                    .save_committed(Some(make_log_id(1, 1, i)))
                    .await
                    .expect("not-due save_committed");
            }
            let not_due_elapsed = t0.elapsed();
            let spawns_after_not_due =
                TEST_SAVE_COMMITTED_BLOCKING_SPAWNS.load(std::sync::atomic::Ordering::Relaxed);
            let persisted_after_not_due = RaftMetaFile::open(&state)
                .expect("meta reopen")
                .snapshot()
                .committed;
            let t1 = std::time::Instant::now();
            store
                .save_committed(Some(make_log_id(1, 1, 128)))
                .await
                .expect("due save_committed");
            let due_elapsed = t1.elapsed();
            let spawns_after_due =
                TEST_SAVE_COMMITTED_BLOCKING_SPAWNS.load(std::sync::atomic::Ordering::Relaxed);
            (
                not_due_elapsed,
                spawns_after_not_due,
                persisted_after_not_due,
                due_elapsed,
                spawns_after_due,
            )
        });
        // The 127 not-due calls changed only memory: visible
        // immediately, nothing on disk, no blocking submission —
        // and all of it far under the 1.5 s persist delay.
        assert_eq!(meta.committed_index(), 128, "128th (due) call applied");
        assert_eq!(
            spawns_after_not_due, 0,
            "not-due save_committed entered the blocking pool"
        );
        assert!(
            not_due_elapsed < Duration::from_millis(500),
            "127 not-due calls took {not_due_elapsed:?} (persist delay is 1.5 s)"
        );
        assert_eq!(
            persisted_after_not_due, None,
            "a not-due save_committed must not persist"
        );
        // The due call submitted exactly once and was awaited
        // through the injected persist delay.
        assert_eq!(
            spawns_after_due, 1,
            "due save_committed must submit exactly one blocking persist"
        );
        assert!(
            due_elapsed >= Duration::from_millis(1000),
            "due save_committed returned after {due_elapsed:?}, before its 1.5 s persist"
        );
        // The persisted file now holds the due value, and the
        // since-persist counter reset after that successful persist.
        let reopened = RaftMetaFile::open(&state).expect("meta reopen");
        assert_eq!(
            reopened.snapshot().committed,
            Some(make_log_id(1, 1, 128)),
            "due persist must be durable"
        );
        assert_eq!(
            meta.committed_since_persist
                .load(std::sync::atomic::Ordering::Relaxed),
            0,
            "counter must reset only after a successful persist"
        );
        println!(
            "save_committed not-due: N=127 elapsed={not_due_elapsed:?} spawns={spawns_after_not_due}; \
             due elapsed={due_elapsed:?} spawns_total={spawns_after_due}"
        );
    }

    /// Snapshot-rebuild term fabrication (bootstrap-from-backup
    /// restart panic): an empty follower that installed a snapshot
    /// covering index 7 (created in term 2 by leader 21) is stopped
    /// and restarted in term 3. Its WAL was reset by the install, so
    /// at startup openraft rebuilds the snapshot and `term_at(seq)`
    /// is `None` for the purged record. The rebuilt snapshot's last
    /// log id must be the persisted `(term2, 21, 7)` — never a
    /// fabricated `(term3, 21, 7)` from the current term, which is
    /// ahead of the persisted committed `(term2, 21, 7)` at the same
    /// index and panics openraft's `snapshot_last_log_id <=
    /// committed` validation. Deterministic: exact persisted meta
    /// shape, no timing, no cluster.
    #[test]
    fn snapshot_last_log_id_for_purged_record_uses_persisted_log_id() {
        let bad_snapshot = make_log_id(3, 21, 7);
        let installed = make_log_id(2, 21, 7);
        // The corrupt `snapshot` field an unfixed binary persisted on
        // the restart rebuild (and the value the panic named).
        let meta = RaftMeta {
            purged: Some(installed),
            snapshot_installed: Some(installed),
            snapshot: Some(bad_snapshot),
            ..Default::default()
        };
        // Exact bad shape: seq 8 (index 7), record purged, current
        // (manifest) term 3.
        assert_eq!(
            snapshot_last_log_id_for(8, None, &meta, 3, None),
            Some(installed),
            "purged record: persisted term2 log id must win over current term3"
        );
        // Retained record: its own term wins even if a persisted id
        // for the index exists (log may have been truncated and
        // re-appended under a new leader).
        assert_eq!(
            snapshot_last_log_id_for(8, Some((2, 21)), &meta, 3, None),
            Some(installed)
        );
        assert_eq!(
            snapshot_last_log_id_for(8, Some((3, 21)), &meta, 3, None),
            Some(bad_snapshot),
            "retained term3 record must be reported as term3"
        );
        // Install crash window: only the leader-supplied snapshot id
        // is persisted (no purged / snapshot_installed yet).
        let crash = RaftMeta {
            snapshot: Some(installed),
            ..Default::default()
        };
        assert_eq!(
            snapshot_last_log_id_for(8, None, &crash, 3, None),
            Some(installed)
        );
        // No persisted id at a different index may be borrowed. With
        // no frame and no persisted id, the snapshot manifest is the
        // next source (#405: `base_leader` moved into 405-1).
        let other = RaftMeta {
            purged: Some(make_log_id(2, 21, 5)),
            ..Default::default()
        };
        assert_eq!(
            snapshot_last_log_id_for(8, None, &other, 3, Some(21)),
            Some(make_log_id(3, 21, 7)),
            "manifest base_leader is the fallback source"
        );
        // No frame, no persisted id, no manifest leader: None (the
        // loud error path), never an invented (term, 0).
        let bare = RaftMeta::default();
        assert_eq!(
            snapshot_last_log_id_for(8, None, &bare, 3, None),
            None,
            "no source for the leader must yield None, never fabricated 0"
        );
        // Empty log.
        assert_eq!(snapshot_last_log_id_for(0, None, &meta, 3, None), None);
        println!("snapshot_last_log_id_for: N=7 cases, bad shape repaired to term2");
    }

    /// Regression (killed-node restart, exact field signature):
    /// construct the on-disk state a SIGKILL leaves behind when the
    /// persisted applied watermark lagged a snapshot purge
    /// (`.repl_state applied_seq=10 wal` while meta says
    /// purged/committed are far ahead and the WAL floor has moved
    /// past them). Pre-fix, `start_raft_node` fails with
    /// "Failed to get log entries, expected index: [10, 74), got
    /// [None, None)". Post-fix the node boots: entries at or below
    /// the purge point are covered by the snapshot whose flushed
    /// files the purge was gated on, so `applied_state` must never
    /// report an index below the purge coverage.
    #[tokio::test]
    async fn stale_persisted_applied_after_purge_recovers_on_cold_restart() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        {
            let (engine, state) = make_engine_and_state(&root, 1);
            engine.init_replication().expect("init replication");
            let meta = RaftMetaFile::open(&state).expect("meta open");
            let wal = state.wal().expect("wal attached");
            append_blanks(&wal, &meta, 0, 200);
            let mut sm = RaftSM::new(
                Arc::clone(&engine),
                Arc::clone(&state),
                Arc::clone(&meta),
                Arc::new(FaultControl::new()),
            );
            let entries: Vec<RaftEntry> = (0..200).map(|i| blank_entry(1, 1, i)).collect();
            sm.apply(entries).await.expect("apply blanks");
            // committed=199 raft index, persisted (simulating the
            // tiered save_committed boundary being crossed), plus
            // the membership/vote a real bootstrapped node would
            // have persisted (single-voter membership at index 0).
            let membership = Membership::new(
                vec![BTreeSet::from([1u64])],
                BTreeMap::from([(1u64, BasicNode::new("127.0.0.1:1"))]),
            );
            meta.update(|m| {
                m.committed = Some(make_log_id(1, 1, 199));
                m.membership = Some(StoredMembership::new(
                    Some(make_log_id(1, 1, 0)),
                    membership,
                ));
                m.vote = Some(Vote::new_committed(1, 1));
            })
            .expect("persist committed/membership/vote");
            let mut log_store = RaftLogStore::new(Arc::clone(&state), Arc::clone(&meta));
            log_store
                .purge(make_log_id(1, 1, 150))
                .await
                .expect("purge to 150");
            // Simulate the crash-window lag: the .repl_state file on
            // disk still carries the old applied watermark.
            set_persisted_applied_seq(&root, 10);
            wal.close().expect("wal close");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Cold restart: fresh engine/state from the same files.
        let (engine, state) = make_engine_and_state(&root, 1);
        assert_eq!(state.applied_seq(), 10, "stale persisted applied loaded");
        let mut sm = RaftSM::new(
            Arc::clone(&engine),
            Arc::clone(&state),
            RaftMetaFile::open(&state).expect("meta reopen"),
            Arc::new(FaultControl::new()),
        );
        engine.init_replication().expect("init replication");
        let (last_applied, _) = sm.applied_state().await.expect("applied_state");
        let applied_index = last_applied.map(|l| l.index).unwrap_or(0);
        assert!(
            applied_index >= 150,
            "applied_state must be clamped to purge coverage (150), got {applied_index}"
        );

        // Full boot path (Openraft get_initial_state + reapply).
        let rcfg = RaftConfig {
            raft_id: 1,
            peers: vec![(1, "127.0.0.1:1".to_string())],
            dial_overrides: BTreeMap::new(),
            election_timeout_min_ms: 300,
            election_timeout_max_ms: 600,
            heartbeat_ms: 60,
            read_mode: RaftReadMode::default(),
            write_timeout_ms: 10_000,
            secret: None,
            faults: Arc::new(FaultControl::new()),
        };
        let runtime = start_raft_node(Arc::clone(&engine), Arc::clone(&state), rcfg)
            .await
            .expect("raft node must boot from stale-applied + purged state");
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        loop {
            let m = runtime.raft_handle().metrics().borrow().clone();
            if matches!(m.state, openraft::ServerState::Leader) {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "single node did not elect itself after recovery: \
                 state={:?} term={} leader={:?} running={:?} last_log={:?} \
                 last_applied={:?} membership={:?}",
                m.state,
                m.current_term,
                m.current_leader,
                m.running_state,
                m.last_log_index,
                m.last_applied,
                m.membership_config
                    .membership()
                    .nodes()
                    .map(|(id, _)| *id)
                    .collect::<Vec<_>>(),
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        runtime.shutdown().await;
    }

    /// #400: `persist_state` can durably claim `applied_seq` above
    /// `synced_seq` (role/term/leader persists carry no data sync).
    /// After a power loss drops the unsynced column tail, Raft
    /// startup must NOT report those seqs as applied — Openraft
    /// would never re-deliver them and the acknowledged rows are
    /// lost for good. `applied_state` must clamp the reported
    /// index to the synced watermark (never below purge/snapshot
    /// coverage), so the committed entries are re-delivered and
    /// re-land. N=3 records, 5 rows.
    #[tokio::test]
    async fn power_loss_applied_above_synced_is_redelivered_400() {
        use crate::{ColumnData, ColumnDef, ColumnType, QueryResult};

        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let date = crate::types::Date::parse("2026.12.11").expect("date");
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("ts col"),
            ColumnDef::new("px", ColumnType::Float).expect("px col"),
        ];
        let kinds: Vec<RecordKind> = vec![
            RecordKind::CreateTable {
                name: "trades".to_string(),
                schema: schema.clone(),
                cluster_by: None,
                primary_key: Vec::new(),
            },
            RecordKind::Append {
                table: "trades".to_string(),
                date,
                start_row: 0,
                columns: vec![
                    ColumnData::Timestamp(vec![100, 101]),
                    ColumnData::Float(vec![1.0, 2.0]),
                ],
            },
            RecordKind::Append {
                table: "trades".to_string(),
                date,
                start_row: 2,
                columns: vec![
                    ColumnData::Timestamp(vec![102, 103, 104]),
                    ColumnData::Float(vec![30.0, 31.0, 32.0]),
                ],
            },
        ];
        // Phase 1 (real execution): apply all three records, then
        // persist state exactly as a role/term change does — no
        // data checkpoint, so synced stays 0 while applied is 3.
        {
            let (engine, state) = make_engine_and_state(&root, 1);
            engine.init_replication().expect("init replication");
            let meta = RaftMetaFile::open(&state).expect("meta open");
            let wal = state.wal().expect("wal attached");
            for kind in kinds {
                let rec = wal
                    .append_no_wait_with_leader(kind, 1, 1)
                    .expect("wal append");
                engine.apply_log_record(&rec).expect("apply record");
            }
            state.set_applied(3).expect("set applied");
            state.persist_state().expect("persist state");
            eprintln!(
                "EXP400 before_crash persisted_applied={} persisted_synced={} N=3",
                state.persisted_applied_seq(),
                state.persisted_synced_seq()
            );
            assert_eq!(state.persisted_applied_seq(), 3, "applied persisted");
            assert_eq!(state.persisted_synced_seq(), 0, "nothing synced");
            drop(wal);
            drop(meta);
            drop(engine);
            drop(state);
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        // Power loss: the unsynced column tail (rows 3..5) never
        // reached disk; only the 2-row prefix survives.
        let storage =
            crate::partition::resolve_storage_dir(&root.join("2026.12.11").join("trades"));
        for col in ["ts", "px"] {
            let p = storage.join(col);
            let mut bytes = std::fs::read(&p).expect("read col");
            bytes.truncate(2 * 8);
            std::fs::write(&p, &bytes).expect("drop unsynced tail");
        }
        // Phase 2: cold restart as a Raft follower, startup heal,
        // then the Openraft initial-state + re-delivery contract.
        let (engine, state) = make_engine_and_state(&root, 1);
        engine
            .init_replication()
            .expect("init replication on restart");
        engine.heal_excess_rows_beyond_log(0).expect("startup heal");
        let meta = RaftMetaFile::open(&state).expect("meta reopen");
        let mut sm = RaftSM::new(
            Arc::clone(&engine),
            Arc::clone(&state),
            Arc::clone(&meta),
            Arc::new(FaultControl::new()),
        );
        let (last_applied, _) = sm.applied_state().await.expect("applied_state");
        let reported_index = last_applied.map(|l| l.index);
        eprintln!(
            "EXP400 restart persisted_applied={} persisted_synced={} reported_index={reported_index:?} N=3",
            state.persisted_applied_seq(),
            state.persisted_synced_seq()
        );
        assert_eq!(
            reported_index, None,
            "#400: applied(3) above synced(0) must not be reported applied"
        );
        // Re-deliver exactly what Openraft would: committed WAL
        // entries above the reported index, through the real SM apply.
        let wal = state.wal().expect("wal attached on restart");
        let mut entries: Vec<RaftEntry> = Vec::new();
        for seq in 1..=3u64 {
            let rec = wal.read_at(seq).expect("wal read").expect("record present");
            entries.push(record_to_entry(&rec).expect("entry"));
        }
        sm.apply(entries).await.expect("SM re-apply");
        let rows = match engine
            .execute("SELECT px FROM trades ORDER BY ts")
            .expect("query")
        {
            QueryResult::Rows(rs) => rs
                .to_text_rows()
                .into_iter()
                .map(|r| {
                    r.into_iter()
                        .next()
                        .flatten()
                        .expect("px cell")
                        .parse::<f64>()
                        .expect("px f64")
                })
                .collect::<Vec<_>>(),
            other => panic!("expected rows, got {other:?}"),
        };
        eprintln!("EXP400 after_redelivery rows={rows:?} N=5");
        assert_eq!(
            rows,
            vec![1.0, 2.0, 30.0, 31.0, 32.0],
            "#400: acknowledged rows must be re-landed after power loss"
        );
        assert_eq!(state.applied_seq(), 3, "re-apply restores applied");
    }

    /// #400 (snapshot build): building a snapshot on a LIVE node
    /// must not zero its synced watermark (`forget_synced` is for
    /// wholesale tree/log replacement, i.e. install). The build
    /// completes by persisting `applied = manifest.seq`; with the
    /// watermark forgotten that persist writes `synced_seq=0`,
    /// manufacturing exactly the applied>synced pair #400 forbids.
    #[tokio::test]
    async fn snapshot_build_preserves_synced_watermark_400() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (engine, state, meta, faults) = on_demand_setup(&root, 10).await;
        engine.checkpoint_applied().expect("checkpoint");
        assert_eq!(state.persisted_synced_seq(), 10, "checkpoint certifies 10");
        let builder = on_demand_test_builder(&engine, &state, &meta, &faults);
        builder
            .build_snapshot_single_flight()
            .await
            .expect("snapshot build");
        eprintln!(
            "EXP400B after_build persisted_applied={} persisted_synced={} N=10",
            state.persisted_applied_seq(),
            state.persisted_synced_seq()
        );
        assert_eq!(
            state.persisted_synced_seq(),
            10,
            "#400: snapshot build must not forget the synced watermark"
        );
        let text = std::fs::read_to_string(root.join(".repl_state")).expect("state file");
        assert!(
            text.contains("synced_seq=10"),
            "#400: persisted file must keep synced_seq=10, got {text:?}"
        );
    }

    /// #400 (purge coverage): the persisted purge marker is what
    /// `applied_state` clamps UP to, so it must only be recorded
    /// after the data tree sync certifies the purge target. A
    /// failed sync (here: a registered tier root that vanished,
    /// #392 S5 shape) must leave `purged` untouched and the WAL
    /// records in place for re-delivery.
    #[tokio::test]
    async fn purge_records_coverage_only_after_sync_400() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (engine, state, meta, faults) = on_demand_setup(&root, 10).await;
        let _ = &engine;
        let _ = &faults;
        state.set_sync_roots(vec![root.join("tier-missing")]);
        let mut log_store = RaftLogStore::new(Arc::clone(&state), Arc::clone(&meta));
        log_store
            .purge(make_log_id(1, 1, 5))
            .await
            .expect("purge reports ok (retry later)");
        let purged = meta.snapshot().purged;
        eprintln!("EXP400C purged_after_failed_sync={purged:?} N=1");
        assert_eq!(
            purged, None,
            "#400: purge coverage must not be recorded before the sync certifies it"
        );
        assert_eq!(
            state.wal().expect("wal").first_seq(),
            1,
            "#400: WAL records stay for re-delivery when the sync fails"
        );
    }

    /// #414 drain (SM level): an apply parked inside overlap
    /// verification (its blocking thread holds a pinned physical
    /// snapshot) is counted in-flight, and the drain wait does not
    /// return until the park is released and the apply finishes.
    /// N=1 parked apply. This is the exact shape that SIGBUSed
    /// snapshot304: the previous incarnation's apply was still in
    /// verification while the next incarnation's heal cut columns.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shutdown_drain_waits_for_apply_parked_in_overlap_verification_414() {
        use crate::{ColumnData, ColumnDef, ColumnType};

        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let date = crate::types::Date::parse("2026.12.11").expect("date");
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("ts col"),
            ColumnDef::new("px", ColumnType::Float).expect("px col"),
            ColumnDef::new("s", ColumnType::Symbol).expect("s col"),
        ];
        let append_kind = |start_row: u64| RecordKind::Append {
            table: "trades".to_string(),
            date,
            start_row,
            columns: vec![
                ColumnData::Timestamp(vec![100, 101]),
                ColumnData::Float(vec![1.0, 2.0]),
                ColumnData::symbol_strs(&["aa", "bbb"]),
            ],
        };
        let (engine, state) = make_engine_and_state(&root, 1);
        engine.init_replication().expect("init replication");
        let meta = RaftMetaFile::open(&state).expect("meta open");
        let wal = state.wal().expect("wal attached");
        let create = wal
            .append_no_wait_with_leader(
                RecordKind::CreateTable {
                    name: "trades".to_string(),
                    schema: schema.clone(),
                    cluster_by: None,
                    primary_key: Vec::new(),
                },
                1,
                1,
            )
            .expect("create append");
        engine.apply_log_record(&create).expect("apply create");
        let first = wal
            .append_no_wait_with_leader(append_kind(0), 1, 1)
            .expect("append append");
        engine.apply_log_record(&first).expect("apply first append");
        state.set_applied(2).expect("set applied");
        // Overlapping re-apply of the same append (the re-delivery
        // shape): verification pins a physical snapshot, then parks.
        let overlap_rec = wal
            .append_no_wait_with_leader(append_kind(0), 1, 1)
            .expect("overlap append");
        let entry = record_to_entry(&overlap_rec).expect("entry");
        drop(wal);
        let mut sm = RaftSM::new(
            Arc::clone(&engine),
            Arc::clone(&state),
            Arc::clone(&meta),
            Arc::new(FaultControl::new()),
        );
        let tracker = sm.apply_tracker();
        crate::repl::apply::arm_overlap_verify_pause();
        let apply_task = tokio::spawn(async move { sm.apply(vec![entry]).await });
        // Wait until the apply is parked inside verification.
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        while !crate::repl::apply::overlap_verify_pause_reached() {
            assert!(
                std::time::Instant::now() < deadline,
                "#414 drain: apply never reached the overlap-verification park (N=1)"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(
            tracker.active_count() >= 1,
            "#414: parked apply must be counted in-flight (active={})",
            tracker.active_count()
        );
        let drain = {
            let tracker = Arc::clone(&tracker);
            tokio::spawn(async move { tracker.wait_drained().await })
        };
        tokio::time::sleep(Duration::from_millis(150)).await;
        let drained_while_parked = !drain.is_finished();
        crate::repl::apply::release_overlap_verify_pause();
        let applied = apply_task.await.expect("apply task join");
        assert!(applied.is_ok(), "#414: parked apply completes: {applied:?}");
        drain.await.expect("drain task join");
        eprintln!(
            "EXP414 drain drained_while_parked={drained_while_parked} active={} finished={} N=1",
            tracker.active_count(),
            tracker.finished_count()
        );
        assert!(
            drained_while_parked,
            "#414: shutdown drain returned while an apply was parked in overlap verification"
        );
        assert_eq!(
            tracker.active_count(),
            0,
            "#414: drain ends at zero in-flight"
        );
        assert!(tracker.finished_count() >= 1, "#414: finished count N>=1");
    }

    /// #414 drain (runtime level): `RaftRuntime::shutdown` does not
    /// return while an apply guard is held, and returns once it
    /// drops. N=1 held guard.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn runtime_shutdown_waits_for_inflight_apply_414() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (engine, state) = make_engine_and_state(&root, 1);
        engine.init_replication().expect("init replication");
        let rcfg = RaftConfig {
            raft_id: 1,
            peers: vec![(1, "127.0.0.1:1".to_string())],
            dial_overrides: BTreeMap::new(),
            election_timeout_min_ms: 300,
            election_timeout_max_ms: 600,
            heartbeat_ms: 60,
            read_mode: RaftReadMode::default(),
            write_timeout_ms: 10_000,
            secret: None,
            faults: Arc::new(FaultControl::new()),
        };
        let runtime = start_raft_node(Arc::clone(&engine), Arc::clone(&state), rcfg)
            .await
            .expect("raft node starts");
        let guard = runtime
            .apply_tracker
            .begin()
            .expect("#414: tracker open before shutdown");
        assert_eq!(
            runtime.apply_in_flight(),
            1,
            "#414: one in-flight apply held"
        );
        let rt = Arc::clone(&runtime);
        let shutdown_task = tokio::spawn(async move { rt.shutdown().await });
        tokio::time::sleep(Duration::from_millis(200)).await;
        let returned_while_held = shutdown_task.is_finished();
        drop(guard);
        shutdown_task.await.expect("shutdown task join");
        eprintln!(
            "EXP414 runtime_shutdown returned_while_held={returned_while_held} in_flight={} finished={} N=1",
            runtime.apply_in_flight(),
            runtime.applies_finished()
        );
        assert!(
            !returned_while_held,
            "#414: RaftRuntime::shutdown returned while an apply was in flight"
        );
        assert_eq!(runtime.apply_in_flight(), 0);
        // Close semantics: no new guarded work may begin after
        // shutdown closed the tracker (queued SM batches refuse at
        // entry instead of touching files after the drain).
        assert!(
            runtime.apply_tracker.is_closed(),
            "#414: tracker closed by shutdown"
        );
        assert!(
            runtime.apply_tracker.begin().is_none(),
            "#414: begin after close must refuse"
        );
    }

    /// #433 (review of the #414 drain): a background seal publish
    /// scheduled by this incarnation runs on the process-global
    /// bg-seal worker, OUTSIDE `ApplyTracker`. `shutdown` must not
    /// return while that publish is still pending for the runtime's
    /// root — the publish at return time must already have landed.
    /// Adapted from the reviewer's `rev400_shutdown_leaves_bg_seal_pending_414`
    /// probe (which observed `returned=true pub_before=0 pub_after=1`
    /// on the pre-fix branch). N=1 held bg-seal job (fault-inject
    /// hold at the publish point).
    #[cfg(feature = "fault-inject")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    // The serial366 guard serializes the WHOLE test body (root-scoped
    // hold hook + process-global seal counters), so it is held across
    // awaits by design; no other task in this test contends for it.
    #[allow(clippy::await_holding_lock)]
    async fn shutdown_waits_for_bg_seal_publish_414() {
        let _ser = crate::bg_seal::serial366_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let date = crate::types::Date::parse("2026.12.11").expect("date");
        // Leader-role engine/state (the shared test helper opens as
        // Replica, which rejects the CREATE/INSERT below); mirrors
        // the reviewer's probe2 helper.
        let rcfg_state = ReplConfig {
            mode: crate::repl::state::ReplMode::Raft,
            node_id: "1".to_string(),
            initial_role: Some(crate::repl::state::Role::Leader),
            wal_sync: crate::repl::WalSync::Batch,
            wal_segment_bytes: 1 << 20,
            ..Default::default()
        };
        let state = ReplState::new(root.clone(), rcfg_state).expect("raft repl state");
        let opts = EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        };
        let engine = Arc::new(
            crate::Engine::open_with_options(root.to_str().expect("root utf8"), opts)
                .expect("engine open"),
        );
        engine.init_replication().expect("init replication");
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)")
            .expect("create");
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAPL', 1), ('2026-12-11 10:00:01', 'AAPL', 2)")
            .expect("insert");
        let handle = engine.lookup_table("trades").expect("lookup");
        let bg_root = handle
            .disk_table_clone()
            .expect("disk table")
            .bg_root()
            .to_path_buf();
        let rcfg = RaftConfig {
            raft_id: 1,
            peers: vec![(1, "127.0.0.1:1".to_string())],
            dial_overrides: BTreeMap::new(),
            election_timeout_min_ms: 300,
            election_timeout_max_ms: 600,
            heartbeat_ms: 60,
            read_mode: RaftReadMode::default(),
            write_timeout_ms: 10_000,
            secret: None,
            faults: Arc::new(FaultControl::new()),
        };
        let runtime = start_raft_node(Arc::clone(&engine), state, rcfg)
            .await
            .expect("raft node starts");
        // #453: release the hold on unwind too, so a failed assert
        // cannot leave the single bg-seal worker parked for the
        // next test. Sample `builds_before` BEFORE scheduling —
        // after scheduling, the worker may already have counted
        // this job's build, and the loop below would then wait for
        // a second build that never comes.
        struct HoldGuard;
        impl Drop for HoldGuard {
            fn drop(&mut self) {
                crate::bg_seal::set_hold_stream_for_root(false, None);
            }
        }
        let _hold_guard = HoldGuard;
        let builds_before = crate::bg_seal::stats().builds;
        crate::bg_seal::set_hold_stream_for_root(true, Some(&bg_root));
        crate::bg_seal::schedule_handle_at(Arc::clone(&handle), date, true, 0, None, None)
            .expect("schedule bg seal");
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while crate::bg_seal::stats().builds <= builds_before
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            crate::bg_seal::stats().builds > builds_before,
            "#433: bg seal build never started (N=1)"
        );
        assert!(
            !crate::bg_seal::wait_for_seal(&bg_root, date, Duration::from_millis(200)),
            "#433: seal publish should be held at the publish point"
        );
        let pub_before = crate::bg_seal::stats().publishes;
        // Shutdown in a task that also samples the publish count the
        // instant shutdown returns: on the pre-fix branch shutdown
        // returns at once (pub count still pub_before) and the held
        // publish lands afterwards.
        let rt = Arc::clone(&runtime);
        let shutdown_task = tokio::spawn(async move {
            rt.shutdown().await;
            crate::bg_seal::stats().publishes
        });
        tokio::time::sleep(Duration::from_millis(500)).await;
        let returned_while_held = shutdown_task.is_finished();
        crate::bg_seal::set_hold_stream_for_root(false, None);
        let pub_at_return = tokio::time::timeout(Duration::from_secs(30), shutdown_task)
            .await
            .expect("#433: shutdown must return once the hold releases")
            .expect("#433: shutdown task join");
        eprintln!(
            "EXP433 shutdown_bg_seal returned_while_held={returned_while_held} \
             pub_before={pub_before} pub_at_return={pub_at_return} N=1"
        );
        assert!(
            !returned_while_held,
            "#433: shutdown returned while bg-seal publish pending (pub_before={pub_before})"
        );
        assert!(
            pub_at_return > pub_before,
            "#433: publish had not landed when shutdown returned (pub_before={pub_before} pub_at_return={pub_at_return})"
        );
        assert_eq!(runtime.apply_in_flight(), 0);
        crate::bg_seal::wait_all_settled(&bg_root);
    }

    /// #433 expiry contract: if the settle bound expires with a
    /// bg-seal publish still pending, the bounded shutdown returns
    /// `Err` naming the pending work (the public `shutdown` turns
    /// that into a loud panic) — never silent success, and never a
    /// hang past the bound. N=1 held bg-seal job, 600 ms bound.
    #[cfg(feature = "fault-inject")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[allow(clippy::await_holding_lock)] // serializes the whole test body, as above
    async fn shutdown_settle_bound_expiry_is_loud_error_433() {
        let _ser = crate::bg_seal::serial366_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let date = crate::types::Date::parse("2026.12.11").expect("date");
        let rcfg_state = ReplConfig {
            mode: crate::repl::state::ReplMode::Raft,
            node_id: "1".to_string(),
            initial_role: Some(crate::repl::state::Role::Leader),
            wal_sync: crate::repl::WalSync::Batch,
            wal_segment_bytes: 1 << 20,
            ..Default::default()
        };
        let state = ReplState::new(root.clone(), rcfg_state).expect("raft repl state");
        let opts = EngineOptions {
            replication: Some(Arc::clone(&state)),
            ..Default::default()
        };
        let engine = Arc::new(
            crate::Engine::open_with_options(root.to_str().expect("root utf8"), opts)
                .expect("engine open"),
        );
        engine.init_replication().expect("init replication");
        engine
            .execute("CREATE TABLE trades (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)")
            .expect("create");
        engine
            .execute("INSERT INTO trades VALUES ('2026-12-11 10:00:00', 'AAPL', 1)")
            .expect("insert");
        let handle = engine.lookup_table("trades").expect("lookup");
        let bg_root = handle
            .disk_table_clone()
            .expect("disk table")
            .bg_root()
            .to_path_buf();
        let rcfg = RaftConfig {
            raft_id: 1,
            peers: vec![(1, "127.0.0.1:1".to_string())],
            dial_overrides: BTreeMap::new(),
            election_timeout_min_ms: 300,
            election_timeout_max_ms: 600,
            heartbeat_ms: 60,
            read_mode: RaftReadMode::default(),
            write_timeout_ms: 10_000,
            secret: None,
            faults: Arc::new(FaultControl::new()),
        };
        let runtime = start_raft_node(Arc::clone(&engine), state, rcfg)
            .await
            .expect("raft node starts");
        // #453: release the hold on unwind too, so a failed assert
        // cannot leave the single bg-seal worker parked for the
        // next test. Sample `builds_before` BEFORE scheduling —
        // after scheduling, the worker may already have counted
        // this job's build, and the loop below would then wait for
        // a second build that never comes.
        struct HoldGuard;
        impl Drop for HoldGuard {
            fn drop(&mut self) {
                crate::bg_seal::set_hold_stream_for_root(false, None);
            }
        }
        let _hold_guard = HoldGuard;
        let builds_before = crate::bg_seal::stats().builds;
        crate::bg_seal::set_hold_stream_for_root(true, Some(&bg_root));
        crate::bg_seal::schedule_handle_at(Arc::clone(&handle), date, true, 0, None, None)
            .expect("schedule bg seal");
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        while crate::bg_seal::stats().builds <= builds_before
            && std::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            crate::bg_seal::stats().builds > builds_before,
            "#433: bg seal build never started (N=1)"
        );
        let t0 = std::time::Instant::now();
        let res = tokio::time::timeout(
            Duration::from_secs(10),
            runtime.shutdown_with_settle_bound(Duration::from_millis(600)),
        )
        .await
        .expect("#433: bounded shutdown must not hang past its bound");
        let elapsed = t0.elapsed();
        crate::bg_seal::set_hold_stream_for_root(false, None);
        crate::bg_seal::wait_all_settled(&bg_root);
        eprintln!(
            "EXP433 expiry elapsed_ms={} res={res:?} N=1",
            elapsed.as_millis()
        );
        assert!(
            elapsed < Duration::from_secs(10),
            "#433: shutdown exceeded its bound grossly: {elapsed:?}"
        );
        let msg = res.expect_err("#433: bound expiry must be an Err, not silent success");
        assert!(
            msg.contains("bg-seal") && msg.contains("NOT quiescent"),
            "#433: error must name the pending bg-seal work, got: {msg}"
        );
    }

    /// The fenced reset must drop the persisted membership's log
    /// id while keeping the config (and the vote): the leader
    /// heals the node by replaying/installing a membership whose
    /// log id is the old entry's, and Openraft debug-asserts that
    /// every appended membership has a greater log id than the
    /// seeded effective membership — seeding it with that same
    /// log id kills the raft core thread on first heal contact.
    #[test]
    fn damaged_reset_drops_membership_log_id_but_keeps_config() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (engine, state) = make_engine_and_state(&root, 1);
        engine.init_replication().expect("init replication");
        let meta = RaftMetaFile::open(&state).expect("meta open");
        let wal = state.wal().expect("wal attached");
        append_blanks(&wal, &meta, 0, 10);
        let membership = Membership::new(
            vec![BTreeSet::from([1u64])],
            BTreeMap::from([(1u64, BasicNode::new("127.0.0.1:1"))]),
        );
        meta.update(|m| {
            m.committed = Some(make_log_id(1, 1, 9));
            m.purged = Some(make_log_id(1, 1, 5));
            m.membership = Some(StoredMembership::new(
                Some(make_log_id(1, 1, 0)),
                membership,
            ));
            m.vote = Some(Vote::new_committed(1, 1));
        })
        .expect("persist meta");
        // Damage: WAL floor jumps far past every coverage proof.
        wal.reset_to(100_000, 1, 1).expect("damage wal floor");

        reconcile_damaged_log_at_startup(&state, &meta).expect("reconcile");

        let after = meta.snapshot();
        assert!(after.fenced, "reset must fence the node");
        // fence1: the pre-damage committed point (index 9 > purged
        // 5) is remembered separately even though `committed` is
        // cleared for Openraft seeding.
        assert_eq!(after.fenced_committed, Some(make_log_id(1, 1, 9)));
        assert_eq!(after.committed, None);
        assert_eq!(after.purged, None);
        assert_eq!(after.snapshot, None);
        let sm = after.membership.expect("membership config kept");
        assert_eq!(sm.log_id(), &None, "membership log id must be dropped");
        assert!(
            sm.voter_ids().any(|id| id == 1),
            "membership config must survive the reset"
        );
        assert_eq!(
            after.vote.map(|v| v.leader_id().term),
            Some(1),
            "vote must survive so terms never regress"
        );
        assert_eq!(wal.last_seq(), 0, "wal reset to empty");
        assert_eq!(persisted_applied_seq(&root), 0, "applied zeroed on disk");
    }

    /// #314: data dir wiped while the sibling raft meta survives
    /// with `snapshot == snapshot_installed == purged == committed`
    /// (the post-snapshot-install shape) and an empty WAL. Every
    /// pre-existing reconcile clause reads healthy (committed sits
    /// exactly at coverage), but the node would report fabricated
    /// coverage as its log state and fail-stop on the leader's
    /// next entry (`expected seq 1, got coverage+1`). The reset
    /// must fence it instead.
    #[test]
    fn empty_wal_with_meta_coverage_past_applied_is_fenced() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (engine, state) = make_engine_and_state(&root, 1);
        engine.init_replication().expect("init replication");
        let meta = RaftMetaFile::open(&state).expect("meta open");
        let wal = state.wal().expect("wal attached");
        assert_eq!(wal.last_seq(), 0, "wiped WAL is empty");
        assert_eq!(state.applied_seq(), 0, "wiped .repl_state applied is 0");
        let lid = make_log_id(16, 3, 5316);
        meta.update(|m| {
            m.snapshot = Some(lid);
            m.snapshot_installed = Some(lid);
            m.purged = Some(lid);
            m.committed = Some(lid);
        })
        .expect("persist meta");

        reconcile_damaged_log_at_startup(&state, &meta).expect("reconcile");

        let after = meta.snapshot();
        assert!(after.fenced, "#314: unbacked coverage must fence the node");
        assert_eq!(after.fenced_committed, Some(lid));
        assert_eq!(after.snapshot, None);
        assert_eq!(after.snapshot_installed, None);
        assert_eq!(after.purged, None);
        assert_eq!(after.committed, None);
        assert_eq!(wal.last_seq(), 0, "wal stays empty for leader heal");
        assert_eq!(wal.next_seq(), 1, "leader snapshot/log heals from seq 1");
    }

    /// #314 (installed shape), #405 step 2 form: snapshot installed
    /// (applied == snapshot base == meta coverage), the install
    /// `reset_to` advances the durable BASE header, then the
    /// process stops before any post-install append. On reopen the
    /// empty WAL floors at the base from the header itself — no
    /// startup repair remains — and reconcile leaves the intact
    /// node unfenced with the leader's `base + 1` entry appendable.
    /// (The pre-#405 version of this test hand-built the old
    /// in-memory-only reset shape, which the BASE header makes
    /// impossible to produce; the shape here is the real install.)
    #[test]
    fn empty_wal_at_snapshot_base_restores_floor() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (engine, state) = make_engine_and_state(&root, 1);
        engine.init_replication().expect("init replication");
        let meta = RaftMetaFile::open(&state).expect("meta open");
        let wal = state.wal().expect("wal attached");
        let lid = make_log_id(2, 3, 9); // wal seq 10
        meta.update(|m| {
            m.snapshot = Some(lid);
            m.snapshot_installed = Some(lid);
            m.purged = Some(lid);
            m.committed = Some(lid);
        })
        .expect("persist meta");
        state
            .force_set_applied_persisted(10)
            .expect("applied at base");
        state.set_snapshot_base(10, 2, None).expect("snapshot base");
        // Install-shape reset (durable since #405 step 2), then a
        // cold reopen of the WAL from the header alone.
        wal.reset_to(10, 2, 3).expect("durable reset to base");
        let wal_dir = state.wal_dir();
        let wal_cfg = state.config().wal_config();
        wal.close().expect("close reset wal");
        let wal = crate::repl::log::Wal::open(&wal_dir, wal_cfg).expect("reopen wal");
        assert_eq!(
            wal.wal_base(),
            (10, 2, 3),
            "header carries the base exactly"
        );
        state.attach_wal(wal);
        let wal = state.wal().expect("wal attached");

        reconcile_damaged_log_at_startup(&state, &meta).expect("reconcile");

        let after = meta.snapshot();
        assert!(!after.fenced, "intact installed node must not fence");
        assert_eq!(after.snapshot_installed, Some(lid), "claims preserved");
        assert_eq!(wal.first_seq(), 11, "floor restored past the base");
        assert_eq!(wal.next_seq(), 11);
        assert_eq!(wal.last_seq(), 10);
        let rec = LogRecord::new(11, 3, RecordKind::Noop);
        assert!(
            wal.append_at(&rec).expect("append at base+1"),
            "leader's next entry must append, not gap"
        );
    }

    /// Regression (raft_powerloss torn-WAL non-convergence): a
    /// persisted committed self-vote makes openraft resume this
    /// node as leader at startup without an election, even when a
    /// torn WAL tail left it with the shortest log in the cluster.
    /// Downgrading it to an uncommitted vote for the same
    /// (term, node) preserves never-vote-twice while forcing a
    /// fresh election where log restriction applies. Votes for
    /// other nodes, already-uncommitted votes, and the None case
    /// must be left untouched; the downgrade must persist.
    #[test]
    fn committed_self_vote_is_downgraded_at_startup() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (_engine, state) = make_engine_and_state(&root, 1);
        _engine.init_replication().expect("init replication");
        let meta = RaftMetaFile::open(&state).expect("meta open");

        // None: no-op.
        downgrade_resumed_leader_vote(&meta, 1).expect("downgrade none");
        assert_eq!(meta.snapshot().vote, None);

        // Committed self-vote: downgraded in place, same term/node,
        // and the downgrade is durable across a meta reopen (the
        // vote is what openraft reads at Engine::startup).
        meta.update(|m| m.vote = Some(Vote::new_committed(3, 1)))
            .expect("persist committed self-vote");
        downgrade_resumed_leader_vote(&meta, 1).expect("downgrade committed self");
        let after = meta.snapshot();
        assert_eq!(
            after.vote,
            Some(Vote::new(3, 1)),
            "committed self-vote must become an uncommitted vote for the same term/node"
        );
        assert!(
            !after.vote.expect("vote present").is_committed(),
            "downgraded vote must not resume leadership"
        );
        let reopened = RaftMetaFile::open(&state).expect("meta reopen");
        assert_eq!(
            reopened.snapshot().vote,
            Some(Vote::new(3, 1)),
            "downgrade must be persisted before the raft core starts"
        );

        // Already-uncommitted self-vote: untouched.
        downgrade_resumed_leader_vote(&meta, 1).expect("downgrade uncommitted self");
        assert_eq!(meta.snapshot().vote, Some(Vote::new(3, 1)));

        // Committed vote for another node (we are its follower):
        // untouched — this node is not the resumed leader.
        meta.update(|m| m.vote = Some(Vote::new_committed(4, 2)))
            .expect("persist committed peer vote");
        downgrade_resumed_leader_vote(&meta, 1).expect("downgrade committed peer");
        assert_eq!(
            meta.snapshot().vote,
            Some(Vote::new_committed(4, 2)),
            "a committed vote for another node must not be downgraded"
        );

        // Same committed self-vote, different configured id
        // (renumbered node): untouched, since that vote does not
        // name this node as leader.
        meta.update(|m| m.vote = Some(Vote::new_committed(5, 9)))
            .expect("persist committed foreign self vote");
        downgrade_resumed_leader_vote(&meta, 1).expect("downgrade foreign vote");
        assert_eq!(meta.snapshot().vote, Some(Vote::new_committed(5, 9)));
    }

    #[test]
    fn fence_lifts_only_at_the_current_terms_commit() {
        let id = |term, index| openraft::LogId::new(openraft::LeaderId::new(term, 1), index);
        // Caught up to a commit of the leader's own term.
        assert!(super::fence_can_lift(3, Some(id(3, 100)), Some(id(3, 100))));
        assert!(super::fence_can_lift(3, Some(id(3, 100)), Some(id(3, 120))));
        // Behind the commit index: may still miss an acknowledged entry.
        assert!(!super::fence_can_lift(3, Some(id(3, 100)), Some(id(3, 99))));
        // New leader that has not committed in its own term yet.
        assert!(!super::fence_can_lift(
            3,
            Some(id(2, 100)),
            Some(id(2, 100))
        ));
        assert!(!super::fence_can_lift(3, None, Some(id(3, 100))));
        assert!(!super::fence_can_lift(3, Some(id(3, 100)), None));
    }

    /// fence1: the fenced-node vote decision. Point = remembered
    /// commit (term 2, index 100) unless stated otherwise; the
    /// voter itself is node 2, already voted in term 5 for node 1
    /// unless stated otherwise.
    #[test]
    fn fenced_may_vote_only_for_covering_candidate() {
        use openraft::Vote;
        let id = |term, node, index| {
            openraft::LogId::new(openraft::CommittedLeaderId::new(term, node), index)
        };
        let point = Some(id(2, 1, 100));
        let own = Some(Vote::new(5, 1));
        let cand = |term, node| Vote::new(term, node);
        // Covering: same term, at/above the point -> grant-eligible.
        assert!(super::fenced_may_vote(
            point,
            own,
            Some(id(2, 1, 100)),
            cand(6, 1)
        ));
        assert!(super::fenced_may_vote(
            point,
            own,
            Some(id(2, 1, 150)),
            cand(6, 1)
        ));
        // Covering: newer term tail at/above the point index (the
        // 2-node deadlock survivor: long log, later leader terms).
        assert!(super::fenced_may_vote(
            point,
            own,
            Some(id(3, 1, 100)),
            cand(6, 1)
        ));
        assert!(super::fenced_may_vote(
            point,
            own,
            Some(id(7, 3, 5000)),
            cand(6, 1)
        ));
        // Not covering: shorter than the point, same term.
        assert!(!super::fenced_may_vote(
            point,
            own,
            Some(id(2, 1, 99)),
            cand(6, 1)
        ));
        // Not covering: newer term but SHORTER index — the trap a
        // plain lexicographic (term, index) comparison falls into.
        assert!(!super::fenced_may_vote(
            point,
            own,
            Some(id(3, 1, 50)),
            cand(6, 1)
        ));
        // Not covering: longer index but OLDER term (pre-commit
        // branch that cannot contain the committed entry).
        assert!(!super::fenced_may_vote(
            point,
            own,
            Some(id(1, 1, 10_000)),
            cand(6, 1)
        ));
        // Empty candidate log covers nothing (both-fenced case).
        assert!(!super::fenced_may_vote(point, own, None, cand(6, 1)));
        assert!(!super::fenced_may_vote(point, own, None, cand(6, 2)));
        // Unknown fence point (legacy fenced node): never votes.
        assert!(!super::fenced_may_vote(
            None,
            own,
            Some(id(9, 1, 10_000)),
            cand(6, 1)
        ));
        // Stale election term: candidate term behind our vote.
        assert!(!super::fenced_may_vote(
            point,
            own,
            Some(id(2, 1, 150)),
            cand(4, 1)
        ));
        // Same term, but we already voted for a different candidate.
        assert!(!super::fenced_may_vote(
            point,
            own,
            Some(id(2, 1, 150)),
            cand(5, 3)
        ));
        // Same term, same candidate as our recorded vote: eligible.
        assert!(super::fenced_may_vote(
            point,
            own,
            Some(id(2, 1, 150)),
            cand(5, 1)
        ));
        // No recorded own vote: term rules vacuous, coverage decides.
        assert!(super::fenced_may_vote(
            point,
            None,
            Some(id(2, 1, 150)),
            cand(1, 1)
        ));
        assert!(!super::fenced_may_vote(
            point,
            None,
            Some(id(2, 1, 50)),
            cand(1, 1)
        ));
        // Point at index 0: a present log at 0 covers it, empty doesn't.
        assert!(super::fenced_may_vote(
            Some(id(1, 1, 0)),
            own,
            Some(id(1, 1, 0)),
            cand(6, 1)
        ));
        assert!(!super::fenced_may_vote(
            Some(id(1, 1, 0)),
            own,
            None,
            cand(6, 1)
        ));
    }

    #[test]
    fn raft_data_serde_roundtrip_and_legacy_form() {
        // New form: base64 string, compact on the wire.
        for payload in [
            Vec::new(),
            vec![0u8],
            vec![1, 2],
            vec![255, 0, 127],
            (0u8..=255).collect::<Vec<u8>>(),
            vec![7u8; 10_000],
        ] {
            let data = RaftData(payload.clone());
            let text = serde_json::to_string(&data).expect("serialize");
            assert!(
                text.starts_with('"'),
                "expected base64 string form: {text:.40}"
            );
            let back: RaftData = serde_json::from_str(&text).expect("deserialize");
            assert_eq!(back, data);
        }
        // Legacy derived form (JSON number array) still decodes.
        let legacy: RaftData = serde_json::from_str("[1,2,255,0]").expect("legacy array form");
        assert_eq!(legacy.0, vec![1, 2, 255, 0]);
        // Invalid base64 is an error, never a panic or truncation.
        assert!(serde_json::from_str::<RaftData>("\"!!!\"").is_err());
        assert!(serde_json::from_str::<RaftData>("\"abc\"").is_err());
        assert!(serde_json::from_str::<RaftData>("\"ab=c\"").is_err());
    }

    #[test]
    fn estimated_entry_wire_len_tracks_serialized_size() {
        // The AppendEntries batch bound must never UNDER-estimate
        // by much (an over-large RPC risks the TTL livelock the
        // bound exists to prevent) and must scale with payload.
        let entry = |payload: EntryPayload<TypeConfig>| RaftEntry {
            log_id: make_log_id(1, 1, 7),
            payload,
        };
        for n in [0usize, 3, 100, 3_000, 300_000] {
            let e = entry(EntryPayload::Normal(RaftData(vec![7u8; n])));
            let est = estimated_entry_wire_len(&e);
            let real = serde_json::to_vec(&e).expect("serialize entry").len();
            assert!(
                est >= real.saturating_sub(64) && est <= real * 2 + 128,
                "payload {n}: estimate {est} not within tolerance of real {real}"
            );
        }
        // Blank (Noop) entries are tiny but never estimated at zero.
        let blank = entry(EntryPayload::Blank);
        assert!(estimated_entry_wire_len(&blank) >= 64);
    }

    #[test]
    fn batch_stop_at_prefers_quiet_expiry_and_caps_at_hard_deadline() {
        // Collection must end at the quiet expiry after the last
        // arrival (burst complete: don't idle out the fixed
        // window), and must never run past the hard deadline
        // measured from the first arrival, however often arrivals
        // reset the quiet timer. This bounds added collection
        // latency at the configured window, exactly as before.
        let first = tokio::time::Instant::now();
        let hard = first + Duration::from_millis(2);
        let quiet = Duration::from_micros(500);
        // Burst went quiet quickly: stop well before the hard cap.
        assert_eq!(batch_stop_at(hard, first, quiet), first + quiet);
        assert!(batch_stop_at(hard, first, quiet) < hard);
        // Arrivals keep resetting the timer: the hard cap wins.
        let late = first + Duration::from_millis(10);
        assert_eq!(batch_stop_at(hard, late, quiet), hard);
        // Zero quiet (drain-only tuning): stop at the last arrival.
        assert_eq!(batch_stop_at(hard, first, Duration::ZERO), first);
    }

    #[test]
    fn raft_write_batch_defaults_match_measured_retune() {
        // retune (see `raft_write_batch_window`): 0.5 ms
        // hard window / 0.1 ms quiet. Guarded on the env knobs
        // being unset — an operator-provided override legitimately
        // changes the values (and OnceLock caching means the first
        // reader wins, which is the env-gated design).
        if std::env::var_os("ESUYO_RAFT_WRITE_BATCH_MS").is_none() {
            assert_eq!(
                raft_write_batch_window(),
                Duration::from_secs_f64(0.0005),
                "default hard window must stay at the measured 0.5 ms"
            );
        }
        if std::env::var_os("ESUYO_RAFT_WRITE_BATCH_QUIET_MS").is_none() {
            assert_eq!(
                raft_write_batch_quiet(),
                Duration::from_secs_f64(0.0001),
                "default quiet period must stay at the measured 0.1 ms"
            );
        }
    }

    #[test]
    fn raft_profile_stages_are_in_range_and_disabled_timer_is_noop() {
        // Every named stage constant must index a real accumulator
        // (an off-by-one here would panic or silently mislabel on
        // the profiled path), and recording with profiling off
        // (the default in tests) must be a harmless no-op.
        for name in RAFT_PROFILE_STAGE_NAMES {
            assert!(!name.is_empty());
        }
        assert_eq!(RAFT_PROFILE_STAGE_NAMES.len(), RAFT_PROFILE_STAGE_COUNT);
        assert_eq!(
            [
                RAFT_PROFILE_BRIDGE_COLLECT,
                RAFT_PROFILE_BRIDGE_ISSUE_FF,
                RAFT_PROFILE_BRIDGE_REPLY_WAIT,
                RAFT_PROFILE_LOG_APPEND_TOTAL,
                RAFT_PROFILE_LOG_APPEND_WAL,
                RAFT_PROFILE_LOG_APPEND_SYNCWAIT,
                RAFT_PROFILE_RPC_SERIALIZE,
                RAFT_PROFILE_RPC_ROUNDTRIP,
                RAFT_PROFILE_RPC_SERVER_HANDLE,
                RAFT_PROFILE_SM_APPLY,
                RAFT_PROFILE_ENGINE_SUBMIT,
                RAFT_PROFILE_ENGINE_AWAIT_REPLY,
                RAFT_PROFILE_ENGINE_WAIT_APPLIED,
                RAFT_PROFILE_LEADER_FETCH,
            ],
            (0..RAFT_PROFILE_STAGE_COUNT).collect::<Vec<_>>().as_slice()
        );
        assert_eq!(raft_profile_stages().len(), RAFT_PROFILE_STAGE_COUNT);
        // Out-of-range and ordinary records never panic.
        raft_profile_record(usize::MAX, Duration::from_micros(1));
        raft_profile_record(RAFT_PROFILE_BRIDGE_COLLECT, Duration::from_micros(1));
        RaftProfileTimer::new().record(RAFT_PROFILE_SM_APPLY);
        raft_profile_note_batch(3);
    }

    #[test]
    fn combine_write_datas_splices_bytes_and_flattens_nested_batches() {
        // Build encoded writes the way `pipeline_submit` does
        // ([kind_byte][payload]) and check the spliced Batch
        // decodes to the flattened entry sequence, in order.
        let data_of = |kind: &RecordKind| {
            let body = encode_payload(kind).expect("encode");
            let mut d = vec![kind_byte_of(kind)];
            d.extend_from_slice(&body);
            RaftData(d)
        };
        let single = data_of(&RecordKind::Noop);
        let nested = data_of(&RecordKind::Batch {
            entries: vec![RecordKind::TermStart { term: 3 }, RecordKind::Noop],
        });
        let combined =
            combine_write_datas([&single, &nested, &single]).expect("splice must succeed");
        let (byte, payload) = combined.0.split_first().expect("kind byte");
        let decoded = decode_payload(*byte, payload).expect("combined decodes");
        match decoded {
            RecordKind::Batch { entries } => {
                assert_eq!(entries.len(), 4);
                assert!(matches!(entries[0], RecordKind::Noop));
                assert!(matches!(entries[1], RecordKind::TermStart { term: 3 }));
                assert!(matches!(entries[2], RecordKind::Noop));
                assert!(matches!(entries[3], RecordKind::Noop));
            }
            other => panic!("expected Batch, got {other:?}"),
        }
        // Malformed inputs fall back to singles (None), never a
        // corrupt batch: truncated frame, declared-count mismatch,
        // and a membership record (not allowed inside Batch).
        let truncated = RaftData(vec![7, 1, 0, 0, 0, 5, 10, 0]);
        assert!(combine_write_datas([&single, &truncated]).is_none());
        let mut bad_count = nested.clone();
        bad_count.0[1] = 99; // declared count lies about the frames
        assert!(combine_write_datas([&single, &bad_count]).is_none());
        let membership = data_of(&RecordKind::RaftMembership { bytes: vec![1, 2] });
        assert!(combine_write_datas([&single, &membership]).is_none());
        // A single write never combines.
        assert!(combine_write_datas([&single]).is_none());
    }

    /// The replication-fetch fast path (`raw_frame_to_entry`) must
    /// produce exactly the entries the decode path
    /// (`record_to_entry`) produces for the same stored frames, and
    /// must refuse (fall back) on membership kinds, CRC damage, and
    /// header/index seq disagreement.
    #[test]
    fn raw_frame_to_entry_matches_decode_path() {
        let append = RecordKind::Append {
            table: "t".to_string(),
            date: Date::parse("2026.12.11").expect("date"),
            start_row: 5,
            columns: vec![
                crate::ColumnData::Long(vec![1, 2, 3]),
                crate::ColumnData::SymbolStr(vec![
                    Some("AAPL".to_string()),
                    None,
                    Some("MSFT".to_string()),
                ]),
            ],
        };
        let batch = RecordKind::Batch {
            entries: vec![RecordKind::Noop, RecordKind::TermStart { term: 7 }],
        };
        for (seq, kind) in [
            (1u64, RecordKind::Noop),
            (2u64, append.clone()),
            (3u64, batch),
            (4u64, RecordKind::TermStart { term: 7 }),
        ] {
            let rec = LogRecord::new_with_leader(seq, 7, 3, kind);
            let frame = crate::repl::log::encode_frame_bytes(&rec).expect("encode frame");
            let fast = raw_frame_to_entry(&frame, seq)
                .unwrap_or_else(|| panic!("fast path must accept kind at seq {seq}"));
            let slow = record_to_entry(&rec).expect("decode path");
            assert_eq!(fast, slow, "seq {seq}: fast entry must equal decode entry");
        }

        // Membership entries stay on the decode path (parsed Membership).
        let mrec =
            LogRecord::new_with_leader(9, 7, 3, RecordKind::RaftMembership { bytes: vec![1, 2] });
        let mframe = crate::repl::log::encode_frame_bytes(&mrec).expect("encode membership frame");
        assert!(
            raw_frame_to_entry(&mframe, 9).is_none(),
            "membership must fall back to the decode path"
        );

        // CRC damage and seq disagreement refuse the fast path.
        let rec = LogRecord::new_with_leader(2, 7, 3, append);
        let mut damaged = crate::repl::log::encode_frame_bytes(&rec).expect("encode frame");
        let last = damaged.len() - 1;
        damaged[last] ^= 0xFF;
        assert!(raw_frame_to_entry(&damaged, 2).is_none());
        let good = crate::repl::log::encode_frame_bytes(&rec).expect("encode frame");
        assert!(raw_frame_to_entry(&good, 3).is_none());
        assert!(raw_frame_to_entry(&good[..10], 2).is_none());
    }

    /// 405-1 regression for S405-1 (the 405-0(i) probe on main
    /// fabricated leader 0 here: `term_leaders` had no entry for
    /// term 7 — see the harness probe log). Frame v3 now carries
    /// the leader in every frame, so reconstruction must return the
    /// stored leader (3), never 0, with no meta side map at all.
    /// Negative control: on the pre-fix tree this same shape
    /// produced `LogId(7, 0, 0)` (probe409 log: fabricated
    /// leader_node=0, N=1, PASS on main).
    #[test]
    fn frame_v3_leader_preserved_in_reconstructed_log_id() {
        let rec = LogRecord::new_with_leader(1, 7, 3, RecordKind::Noop);
        let frame = crate::repl::log::encode_frame_bytes(&rec).expect("encode frame");
        // v3 flag + v2 flag set on the kind byte at frame offset 32.
        assert_ne!(frame[32] & 0x40, 0, "v3 flag must be set");
        assert_ne!(frame[32] & 0x80, 0, "v2 flag remains set");
        let entry = raw_frame_to_entry(&frame, 1).expect("fast path");
        let decoded = crate::repl::log::decode_frame_bytes(&frame)
            .expect("decode")
            .expect("record");
        let via_decode = record_to_entry(&decoded).expect("decode path");
        println!(
            "405-1 frame-v3 leader check N=3 (raw, decode, entry_to_record) leader={} log_id={:?}",
            entry.log_id.leader_id.node_id, entry.log_id
        );
        assert_eq!(
            entry.log_id.leader_id.node_id, 3,
            "leader must come from the frame"
        );
        assert_eq!(decoded.leader, 3);
        assert_eq!(via_decode.log_id.leader_id.node_id, 3);
        assert_eq!(entry, via_decode);
        // Follower-side stamp: an entry carrying LogId(7,3) stores
        // leader 3 in its WAL record (and a different leader would
        // be a different record at the same seq — see log.rs tests).
        let stored = entry_to_record(&entry).expect("entry to record");
        assert_eq!((stored.term, stored.leader, stored.seq), (7, 3, 1));
    }

    /// Issue #405 leader note 3: openraft does not enable
    /// `single-term-leader`, so `LeaderId` is `(term, node_id)` and
    /// ONE term can have more than one leader (split vote / leader
    /// completeness edge). The deleted `term_leaders: BTreeMap<term,
    /// node>` could not represent that at all; frame v3 carries the
    /// leader per frame. Two leaders (3 and 4) in term 7 must both
    /// survive the WAL (append_at + reopen) with exact distinct
    /// LogIds. N=2 records.
    #[test]
    fn two_leaders_one_term_survive_in_frames_405() {
        use crate::repl::log::{Wal, WalConfig, WalSync};
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = || WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::Batch,
        };
        let r1 = LogRecord::new_with_leader(1, 7, 3, RecordKind::Noop);
        let r2 = LogRecord::new_with_leader(2, 7, 4, RecordKind::Noop);
        {
            let wal = Wal::open(dir.path(), cfg()).expect("open wal");
            assert!(wal.append_at(&r1).expect("append r1"));
            assert!(wal.append_at(&r2).expect("append r2"));
            assert_eq!(wal.term_leader_at(1), Some((7, 3)));
            assert_eq!(wal.term_leader_at(2), Some((7, 4)));
            wal.close().expect("close");
        }
        let wal = Wal::open(dir.path(), cfg()).expect("reopen wal");
        assert_eq!(wal.term_leader_at(1), Some((7, 3)), "leader 3 after reopen");
        assert_eq!(wal.term_leader_at(2), Some((7, 4)), "leader 4 after reopen");
        for (seq, leader) in [(1u64, 3u64), (2, 4)] {
            let rec = wal.read_at(seq).expect("read").expect("record");
            assert_eq!((rec.term, rec.leader), (7, leader));
            let frame = crate::repl::log::encode_frame_bytes(&rec).expect("encode");
            let entry = raw_frame_to_entry(&frame, seq).expect("fast path");
            assert_eq!(
                entry.log_id,
                make_log_id(7, leader, seq - 1),
                "exact LogId for leader {leader} in term 7"
            );
            assert_eq!(entry_to_record(&entry).expect("entry").leader, leader);
        }
        wal.close().expect("close reopened");
        println!("405-1 two-leaders-one-term cases N=2 (leaders 3,4 in term 7)");
    }

    /// Build a v3 WAL frame with an arbitrary kind byte (used to model
    /// old-version payloads in a v3 header, and forged/forward kind
    /// bytes) without going through `encode_frame`. The kind byte is
    /// stored with the v2+v3 flag bits set, as `encode_frame` does.
    fn raw_frame(kind_byte: u8, payload: &[u8], term: u64, leader: u64, seq: u64) -> Vec<u8> {
        let mut body = Vec::with_capacity(25 + payload.len());
        body.extend_from_slice(&term.to_le_bytes());
        body.extend_from_slice(&leader.to_le_bytes());
        body.extend_from_slice(&seq.to_le_bytes());
        body.push(kind_byte | 0xC0);
        body.extend_from_slice(payload);
        let crc = crate::repl::log::crc32c(&body);
        let mut frame = Vec::with_capacity(8 + body.len());
        // The length field counts the CRC word too (crc + term +
        // leader + seq + kind + payload), like `log::encode_frame`.
        frame.extend_from_slice(&((body.len() + 4) as u32).to_le_bytes());
        frame.extend_from_slice(&crc.to_le_bytes());
        frame.extend_from_slice(&body);
        frame
    }

    /// Every record kind the current encoders can write must take the
    /// fast path and land on exactly the record the decode path would
    /// have produced. The comparison is semantic (the state machine
    /// applies `entry_to_record`) because an old-version CREATE_TABLE
    /// payload is re-encoded to v2 by `record_to_entry`; that case is
    /// covered separately below. Membership is the documented
    /// exception and must fall back.
    #[test]
    fn raw_frame_to_entry_all_record_kinds_are_semantically_equal() {
        use super::super::record::{
            AlterOp, DeletePartitionCommit, TxPartitionChunk, TxPartitionCommit, TxPlacement,
            TxPurpose, KIND_ALTER_TABLE, KIND_APPEND, KIND_CLOSE_PARTITION, KIND_CREATE_TABLE,
            KIND_DELETE_COMMIT, KIND_DROP_TABLE, KIND_RENAME_TABLE, KIND_REPAIR_PARTITIONS,
            KIND_SEAL_PARTITION, KIND_SEQ_ALLOC, KIND_SEQ_SETVAL, KIND_TERM_START, KIND_TX_ABORT,
            KIND_TX_BEGIN, KIND_TX_CHUNK, KIND_TX_COMMIT,
        };
        use crate::partition::LayoutDesc;
        use crate::types::{ColumnDef, ColumnType};

        let date = Date::parse("2026.12.11").expect("date");
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("col"),
            ColumnDef::new("sym", ColumnType::Symbol).expect("col"),
        ];
        let columns = vec![
            crate::ColumnData::Long(vec![1, 2]),
            crate::ColumnData::SymbolStr(vec![Some("AAPL".into()), None]),
        ];
        let kinds: Vec<(u8, RecordKind)> = vec![
            (KIND_NOOP, RecordKind::Noop),
            (KIND_TERM_START, RecordKind::TermStart { term: 7 }),
            (
                KIND_CREATE_TABLE,
                RecordKind::CreateTable {
                    name: "t".into(),
                    schema: schema.clone(),
                    cluster_by: Some("sym".into()),
                    primary_key: Vec::new(),
                },
            ),
            (KIND_DROP_TABLE, RecordKind::DropTable { name: "t".into() }),
            (
                KIND_APPEND,
                RecordKind::Append {
                    table: "t".into(),
                    date,
                    start_row: 0,
                    columns: columns.clone(),
                },
            ),
            (
                KIND_CLOSE_PARTITION,
                RecordKind::ClosePartition {
                    table: "t".into(),
                    date,
                },
            ),
            (
                KIND_SEAL_PARTITION,
                RecordKind::SealPartition {
                    table: "t".into(),
                    date,
                    target_rows: Some(3),
                    expected_epoch: Some(1),
                },
            ),
            (
                KIND_BATCH,
                RecordKind::Batch {
                    entries: vec![RecordKind::Noop, RecordKind::TermStart { term: 7 }],
                },
            ),
            (
                KIND_TX_BEGIN,
                RecordKind::TxBegin {
                    txid: 5,
                    table: "t".into(),
                    schema_version: 1,
                    purpose: TxPurpose::Copy,
                },
            ),
            (
                KIND_TX_CHUNK,
                RecordKind::TxChunk {
                    txid: 5,
                    chunk_seq: 1,
                    partitions: vec![TxPartitionChunk {
                        date,
                        placement: TxPlacement::InPlace,
                        start_row: 0,
                        columns: columns.clone(),
                    }],
                },
            ),
            (
                KIND_TX_COMMIT,
                RecordKind::TxCommit {
                    txid: 5,
                    table: "t".into(),
                    schema_version: 1,
                    partitions: vec![TxPartitionCommit {
                        date,
                        placement: TxPlacement::InPlace,
                        start_row: 0,
                        row_count: 2,
                    }],
                },
            ),
            (KIND_TX_ABORT, RecordKind::TxAbort { txid: 5 }),
            (
                KIND_ALTER_TABLE,
                RecordKind::AlterTable {
                    txid: 6,
                    table: "t".into(),
                    expected_version: 1,
                    final_schema: schema,
                    final_cluster_by: None,
                    ops: vec![AlterOp::SetGrouped { id: 1 }],
                },
            ),
            (
                KIND_RENAME_TABLE,
                RecordKind::RenameTable {
                    txid: 7,
                    table_id: 9,
                    old_name: "t".into(),
                    new_name: "u".into(),
                },
            ),
            (
                KIND_REPAIR_PARTITIONS,
                RecordKind::RepairPartitions {
                    txid: 8,
                    table: "t".into(),
                    schema_version: 1,
                },
            ),
            (
                KIND_DELETE_COMMIT,
                RecordKind::DeleteCommit {
                    txid: 9,
                    table: "t".into(),
                    schema_version: 1,
                    now_ns: 1_700_000_000_000_000_000,
                    partitions: vec![DeletePartitionCommit {
                        date,
                        layout: LayoutDesc {
                            epoch: 1,
                            body_rows: 2,
                            parted_crc: 3,
                            body_crc: 4,
                            codec_crc: 0,
                        },
                        snapshot_end: 2,
                        deleted_count: 1,
                        bitmap: vec![1],
                    }],
                },
            ),
            (
                KIND_SEQ_ALLOC,
                RecordKind::SeqAlloc {
                    seq_id: 2,
                    high_water: 10,
                },
            ),
            (
                KIND_SEQ_SETVAL,
                RecordKind::SeqSetVal {
                    seq_id: 2,
                    value: 9,
                    is_called: true,
                },
            ),
        ];
        for (i, (_byte, kind)) in kinds.into_iter().enumerate() {
            let seq = i as u64 + 1;
            let rec = LogRecord::new_with_leader(seq, 7, 3, kind);
            let frame = crate::repl::log::encode_frame_bytes(&rec).expect("encode frame");
            let fast = raw_frame_to_entry(&frame, seq)
                .unwrap_or_else(|| panic!("fast path refused kind byte at seq {seq}"));
            let decoded = crate::repl::log::decode_frame_bytes(&frame)
                .expect("decode frame")
                .expect("record");
            let replayed = entry_to_record(&fast).expect("fast entry decodes");
            assert_eq!(
                format!("{:?}", replayed.kind),
                format!("{:?}", decoded.kind),
                "seq {seq}: fast path must replay to the decoded record"
            );
            assert_eq!(
                (replayed.seq, replayed.term, replayed.leader),
                (decoded.seq, decoded.term, decoded.leader)
            );
            // Current encoders write v3 frames, so the fast path is
            // byte-identical to the decode+re-encode path.
            assert_eq!(
                fast,
                record_to_entry(&decoded).expect("decode path"),
                "seq {seq}: fast path must equal the decode path byte-for-byte"
            );
        }
    }

    /// Version-bit and old-version frames (updated for frame v3,
    /// #405): clearing the v2 flag (bit 7, CRC recomputed) must not
    /// change the entry, but clearing the v3 flag (bit 6) makes the
    /// frame pre-v3 and both paths must refuse it — old formats are
    /// refused loudly, never guessed. A pre-v2 CREATE_TABLE *payload*
    /// inside a v3 header decodes to the same record but is
    /// re-encoded to current form by the slow path; both must replay
    /// to the same record. Unknown kind bytes refuse the fast path.
    #[test]
    fn raw_frame_to_entry_version_bits_and_old_version_payload() {
        // (a) A current v3 frame carries both flag bits.
        let rec = LogRecord::new_with_leader(
            1,
            7,
            3,
            RecordKind::Append {
                table: "t".into(),
                date: Date::parse("2026.12.11").expect("date"),
                start_row: 0,
                columns: vec![crate::ColumnData::Long(vec![1])],
            },
        );
        let v3 = crate::repl::log::encode_frame_bytes(&rec).expect("encode");
        assert_ne!(v3[32] & 0x80, 0, "current frames carry the v2 flag");
        assert_ne!(v3[32] & 0x40, 0, "current frames carry the v3 flag");
        let fast_v3 = raw_frame_to_entry(&v3, 1).expect("v3 fast path");

        // (b) Clearing only the v2 flag keeps the v3 header valid.
        let mut no_v2 = v3.clone();
        no_v2[32] &= 0x7F;
        let body_crc = crate::repl::log::crc32c(&no_v2[8..]);
        no_v2[4..8].copy_from_slice(&body_crc.to_le_bytes());
        let fast_no_v2 = raw_frame_to_entry(&no_v2, 1).expect("v3 fast path without v2 bit");
        assert_eq!(fast_no_v2, fast_v3, "v2 bit must not change the entry");
        assert_eq!(
            format!("{:?}", entry_to_record(&fast_no_v2).expect("replay").kind),
            format!("{:?}", entry_to_record(&fast_v3).expect("replay v3").kind),
        );

        // (b2) Clearing the v3 flag: pre-v3 frame, refused everywhere.
        let mut pre_v3 = v3.clone();
        pre_v3[32] &= !0x40;
        let body_crc = crate::repl::log::crc32c(&pre_v3[8..]);
        pre_v3[4..8].copy_from_slice(&body_crc.to_le_bytes());
        assert!(
            raw_frame_to_entry(&pre_v3, 1).is_none(),
            "pre-v3 frame must refuse the fast path"
        );
        assert!(
            crate::repl::log::decode_frame_bytes(&pre_v3).is_err(),
            "pre-v3 frame must refuse decode (old format refused)"
        );
        println!("405-1 version-bit cases N=4 (v3, no-v2, pre-v3 fast, pre-v3 decode)");

        // (c) A genuine pre-v2 CREATE_TABLE payload (no marker, no
        // typmods/ids/defaults, trailing cluster flag). Decode path
        // normalises ids and re-encodes v2; the fast path ships the
        // original bytes. Both must replay to the same record.
        let mut p = Vec::new();
        p.extend_from_slice(&6u32.to_le_bytes());
        p.extend_from_slice(b"trades");
        p.extend_from_slice(&2u32.to_le_bytes());
        p.extend_from_slice(&2u32.to_le_bytes());
        p.extend_from_slice(b"ts");
        p.push(4); // timestamp
        p.extend_from_slice(&3u32.to_le_bytes());
        p.extend_from_slice(b"sym");
        p.push(3); // symbol
        p.push(0); // no cluster column
        let old = raw_frame(super::super::record::KIND_CREATE_TABLE, &p, 7, 3, 2);
        let fast_old = raw_frame_to_entry(&old, 2).expect("old fast path");
        let decoded_old = crate::repl::log::decode_frame_bytes(&old)
            .expect("decode old")
            .expect("record");
        let replayed = entry_to_record(&fast_old).expect("replay old");
        assert_eq!(
            format!("{:?}", replayed.kind),
            format!("{:?}", decoded_old.kind),
            "old-version frame must replay to the decode path's record"
        );

        // (d) Unknown kind bytes refuse the fast path (regression:
        // they used to be shipped verbatim while the decode path
        // rejected them on the leader).
        let unknown = raw_frame(63, &[], 7, 3, 3);
        assert!(raw_frame_to_entry(&unknown, 3).is_none());
        let reserved = raw_frame(0, &[], 7, 3, 3);
        assert!(raw_frame_to_entry(&reserved, 3).is_none());
    }

    /// A batch with a failing entry in the middle must apply the
    /// prefix in order (advancing `applied_seq`/`last_write_seq`),
    /// stop at that entry, and report the failure to Openraft
    /// (`apply` returns Err) rather than claiming the suffix applied.
    #[tokio::test]
    async fn apply_batch_partial_failure_notes_prefix_and_errors() {
        use super::super::record::KIND_APPEND;

        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let (engine, state) = make_engine_and_state(&root, 1);
        engine.init_replication().expect("init replication");
        let meta = RaftMetaFile::open(&state).expect("meta open");
        let wal = state.wal().expect("wal attached");
        append_blanks(&wal, &meta, 0, 4);

        let mut sm = RaftSM::new(
            Arc::clone(&engine),
            Arc::clone(&state),
            Arc::clone(&meta),
            Arc::new(FaultControl::new()),
        );
        // A valid Blank, another Blank, then an Append to a table
        // that does not exist (apply fails), then a Blank that must
        // never be applied.
        let bad = RecordKind::Append {
            table: "missing".into(),
            date: Date::parse("2026.12.11").expect("date"),
            start_row: 0,
            columns: vec![crate::ColumnData::Long(vec![1])],
        };
        let bad_data = {
            let body = encode_payload(&bad).expect("encode bad append");
            let mut d = vec![KIND_APPEND];
            d.extend_from_slice(&body);
            RaftData(d)
        };
        let entries: Vec<RaftEntry> = vec![
            blank_entry(1, 1, 0),
            blank_entry(1, 1, 1),
            RaftEntry {
                log_id: make_log_id(1, 1, 2),
                payload: EntryPayload::Normal(bad_data),
            },
            blank_entry(1, 1, 3),
        ];
        assert!(
            sm.apply(entries).await.is_err(),
            "apply must surface the mid-batch failure"
        );
        assert_eq!(state.applied_seq(), 2, "only the two prefix blanks applied");
        assert_eq!(
            state.last_write_seq(),
            2,
            "the applied prefix must be noted before the failure"
        );
    }

    // ---- snap1: snapshot package v2 framing (fail-closed) ----

    fn snap1_test_manifest(
        entries: Vec<crate::repl::snapshot::SnapshotEntry>,
    ) -> crate::repl::snapshot::SnapshotManifest {
        crate::repl::snapshot::SnapshotManifest {
            seq: 1,
            term: 1,
            base_leader: None,
            entries,
            visible: Vec::new(),
            open_tx: Vec::new(),
            tables: Vec::new(),
            base_record_crc: None,
            cluster_tag: None,
            missing_columns: Vec::new(),
        }
    }

    fn snap1_write_pkg(dir: &Path) -> PathBuf {
        let staged = dir.join("staged");
        std::fs::create_dir_all(&staged).expect("staged dir");
        // Boundary cases: an empty file and a multi-buffer file.
        let big: Vec<u8> = (0..700_000u32).map(|i| (i % 251) as u8).collect();
        std::fs::write(staged.join("empty.bin"), b"").expect("write empty");
        std::fs::write(staged.join("big.bin"), &big).expect("write big");
        let manifest = snap1_test_manifest(vec![
            crate::repl::snapshot::SnapshotEntry {
                path: "empty.bin".into(),
                len: 0,
                crc: crate::partition::crc32c_fast(b""),
            },
            crate::repl::snapshot::SnapshotEntry {
                path: "big.bin".into(),
                len: big.len() as u64,
                crc: crate::partition::crc32c_fast(&big),
            },
        ]);
        let pkg = dir.join("pkg.esyosnp2");
        let (total, _digest) = package_snapshot_file(&staged, &manifest, &pkg).expect("package");
        assert_eq!(total, std::fs::metadata(&pkg).expect("pkg meta").len());
        pkg
    }

    #[test]
    fn snap1_package_roundtrip_validates() {
        let dir = tempfile::tempdir().expect("tempdir");
        let pkg = snap1_write_pkg(dir.path());
        validate_package_file(&pkg).expect("fresh package must validate");
    }

    #[test]
    fn snap1_package_truncated_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let pkg = snap1_write_pkg(dir.path());
        let len = std::fs::metadata(&pkg).expect("meta").len();
        let f = std::fs::OpenOptions::new()
            .write(true)
            .open(&pkg)
            .expect("open");
        f.set_len(len - 1).expect("truncate");
        assert!(
            validate_package_file(&pkg).is_err(),
            "truncated package must be refused"
        );
    }

    #[test]
    fn snap1_package_corrupt_byte_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let pkg = snap1_write_pkg(dir.path());
        let mut bytes = std::fs::read(&pkg).expect("read pkg");
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        std::fs::write(&pkg, &bytes).expect("rewrite pkg");
        assert!(
            validate_package_file(&pkg).is_err(),
            "corrupted file body must fail its CRC check"
        );
    }

    #[test]
    fn snap1_package_bad_version_and_magic_are_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let pkg = snap1_write_pkg(dir.path());
        let orig = std::fs::read(&pkg).expect("read pkg");
        // Version mismatch (bytes 8..12).
        let mut bad = orig.clone();
        bad[8] = 99;
        std::fs::write(&pkg, &bad).expect("rewrite");
        assert!(validate_package_file(&pkg).is_err(), "bad version refused");
        // Bad magic (bytes 0..8) — e.g. a v1 package file.
        let mut bad = orig;
        bad[0] = b'X';
        std::fs::write(&pkg, &bad).expect("rewrite");
        assert!(validate_package_file(&pkg).is_err(), "bad magic refused");
    }

    #[test]
    fn snap1_chunk_crc_detects_flipped_data_byte() {
        // Mirror of the wire chunk CRC (offset||total||flags||data):
        // the sender's fault hook flips a byte after computing it and
        // the receiver must see a mismatch.
        let offset: u64 = 0;
        let total: u64 = 10;
        let flags: u8 = 3;
        let mut data = b"0123456789".to_vec();
        let mut h = crate::partition::Crc32cStream::new();
        h.update(&offset.to_le_bytes());
        h.update(&total.to_le_bytes());
        h.update(&[flags]);
        h.update(&data);
        let good = h.finish();
        data[9] ^= 0xFF;
        let mut h2 = crate::partition::Crc32cStream::new();
        h2.update(&offset.to_le_bytes());
        h2.update(&total.to_le_bytes());
        h2.update(&[flags]);
        h2.update(&data);
        assert_ne!(h2.finish(), good, "flipped chunk byte must change CRC");
    }
}
