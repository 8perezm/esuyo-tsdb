//! Replication node state: role, term, applied/last-write seqs, replica
//! ack tracking, snapshot gate, and the persisted `<root>/.repl_state`.

use super::record::RecordKind;
use std::collections::{BTreeMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use super::log::{Wal, WalConfig, WalSync};
use crate::error::{Error, Result};
use crate::types::Date;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Leader,
    Replica,
    Standalone,
    Fenced,
}
impl Role {
    pub fn as_str(&self) -> &'static str {
        match self {
            Role::Leader => "leader",
            Role::Replica => "replica",
            Role::Standalone => "standalone",
            Role::Fenced => "fenced",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "leader" => Some(Role::Leader),
            "replica" => Some(Role::Replica),
            "standby" | "follower" => Some(Role::Replica),
            "standalone" => Some(Role::Standalone),
            "fenced" => Some(Role::Fenced),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AckMode {
    Local,
    Replicas(usize),
}
impl AckMode {
    pub fn parse(s: &str) -> Option<Self> {
        let t = s.trim().to_ascii_lowercase();
        if t == "local" || t == "none" || t == "0" {
            return Some(AckMode::Local);
        }
        if let Some(rest) = t.strip_prefix("replicas=") {
            return rest.trim().parse::<usize>().ok().map(AckMode::Replicas);
        }
        if t == "replicas" {
            return Some(AckMode::Replicas(1));
        }
        None
    }
    pub fn as_str(&self) -> String {
        match self {
            AckMode::Local => "local".to_string(),
            AckMode::Replicas(n) => format!("replicas={n}"),
        }
    }
}

/// Which replication discipline a data directory belongs to. Manual
/// (Phases 5a/5b leader/replica over the ordered WAL log) or Raft
/// (Phase 6, Openraft consensus). The modes are never mixed on one
/// data dir: startup refuses a dir persisted in the other mode with
/// data in it (see <https://tsdb.esuyo.com/docs/run/automatic-failover/>).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReplMode {
    #[default]
    Manual,
    Raft,
}
impl ReplMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            ReplMode::Manual => "manual",
            ReplMode::Raft => "raft",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "manual" => Some(ReplMode::Manual),
            "raft" => Some(ReplMode::Raft),
            _ => None,
        }
    }
}

/// Snapshot of Raft observability state, maintained by the Raft
/// runtime's watcher task and merged into `status_rows`.
#[derive(Debug, Clone, Default)]
pub struct RaftStatusInfo {
    pub raft_state: String,
    pub leader_id: Option<u64>,
    pub leader_addr: String,
    pub commit_index: u64,
    pub last_log_index: u64,
    /// (peer id, match_index) per peer, leader's view.
    pub peers: Vec<(u64, u64)>,
    pub elections: u64,
    pub last_election_unix_ms: u128,
    pub failed: Option<String>,
    pub read_mode: String,
    /// Milliseconds since a quorum last acknowledged this leader's
    /// AppendEntries (`None` off-leader or before the first quorum
    /// ack in this term); copied from Openraft's metrics by the
    /// watcher (#602).
    pub millis_since_quorum_ack: Option<u64>,
    /// Voters in the current membership config (watcher-published;
    /// a single-voter leader needs no peer ack).
    pub voter_count: usize,
    /// Leader quorum freshness: for a multi-voter leader, the
    /// quorum acked within the election-timeout lease
    /// (`election_timeout_max`); `true` off-leader and for
    /// single-voter leaders. `/ready` refuses a stale leader
    /// (#602) — Openraft itself keeps the `leader` state string
    /// until it hears of a higher term, so the state alone cannot
    /// express "partitioned from a majority".
    pub leader_quorum_fresh: bool,
}

/// Default WAL retention budget (#591): one default (64 MiB)
/// segment of sealed log. Round 1 kept four segments (256 MiB),
/// but the soak-316 re-check then wrote only ~201 MiB in 340 min
/// at fixed live rows and `wal_first_seq` stayed 1 for the whole
/// run — the budget was simply never crossed (first purge ~7 h
/// away at that churn rate), so a standalone node's disk grew
/// segment by segment with no reclaim in any realistic window.
/// At one segment the purge begins as soon as the second sealed
/// segment rolls, and the physical bound is roughly the retained
/// sealed log plus the active and standby preallocated segments.
/// Retention never deletes a record below the floors in
/// `retention_floor_cap` (persisted applied/synced/seal watermarks,
/// open transactions, pending seal publishes, the damaged-skip
/// fence), and the on-disk purge is crash-ordered (fsynced BASE
/// header before any unlink), so bounding by default cannot lose
/// a record recovery still needs. Operators who need the full log
/// (e.g. long PITR archive gaps served from the live WAL dir, or a
/// manual follower that must catch up purely from the stream for
/// weeks) set `--wal-retain-bytes 0` explicitly (or a larger
/// budget); a follower that falls behind the retained head
/// resyncs from a snapshot instead.
pub const DEFAULT_WAL_RETAIN_BYTES: u64 = 64 * 1024 * 1024;

/// Minimum interval between whole-tree data syncs performed by
/// the retention sweep to unfreeze its floor (#591): the sync
/// verifies and fsyncs the entire tree on the writer thread, so
/// it runs at most once per interval regardless of sweep cadence.
/// 10 s bounds the WAL overshoot past the retention budget to
/// roughly ten seconds of writes while keeping steady-state
/// insert cost flat (the detached checkpoint worker certifies
/// off-thread in between).
const RETENTION_SYNC_INTERVAL_MS: u64 = 10_000;

#[derive(Debug, Clone)]
pub struct ReplConfig {
    /// Manual vs Raft discipline for this node (default Manual).
    pub mode: ReplMode,
    pub wal_sync: WalSync,
    pub wal_segment_bytes: u64,
    /// Retain at most this many bytes of sealed WAL segments
    /// (0 = unlimited, explicit opt-out only; default
    /// [`DEFAULT_WAL_RETAIN_BYTES`], #591).
    pub wal_retain_bytes: u64,
    /// Retain at least this many sealed segments (0 = no minimum).
    pub wal_retain_segments: usize,
    /// Continuous WAL archive directory (`--archive-wal`, #591):
    /// while set, retention never purges a sealed segment whose
    /// archived copy is not yet complete in this directory (file
    /// length equals the segment's valid length), so PITR can
    /// never lose a segment to the purge before the archiver
    /// copied it. `None` disables archiving and the floor.
    pub wal_archive_dir: Option<PathBuf>,
    pub ack_mode: AckMode,
    pub ack_timeout_ms: u64,
    pub node_id: String,
    /// Leader address for followers: `host:port` of the repl listener.
    pub leader_addr: Option<String>,
    /// Repl listener bind address, when this node serves followers/admin.
    pub listen_addr: Option<String>,
    /// WAL directory override (in-memory engines); defaults to `<root>/wal`.
    pub wal_dir: Option<PathBuf>,
    /// Role hint applied when no persisted state exists yet.
    pub initial_role: Option<Role>,
}

impl Default for ReplConfig {
    fn default() -> Self {
        ReplConfig {
            mode: ReplMode::Manual,
            wal_sync: WalSync::Batch,
            wal_segment_bytes: 64 * 1024 * 1024,
            wal_retain_bytes: DEFAULT_WAL_RETAIN_BYTES,
            wal_retain_segments: 0,
            wal_archive_dir: None,
            ack_mode: AckMode::Local,
            ack_timeout_ms: 5_000,
            node_id: default_node_id(),
            leader_addr: None,
            listen_addr: None,
            wal_dir: None,
            initial_role: None,
        }
    }
}

pub fn default_node_id() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    format!("node-{}-{:x}", std::process::id(), nanos)
}

impl ReplConfig {
    pub fn wal_config(&self) -> WalConfig {
        WalConfig {
            segment_bytes: if self.wal_segment_bytes == 0 {
                64 * 1024 * 1024
            } else {
                self.wal_segment_bytes
            },
            sync: self.wal_sync,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ReplicaInfo {
    pub node_id: String,
    pub acked_seq: u64,
    pub term: u64,
    pub last_seen_ms: u128,
}

/// File-stamp map of the last certified synchronous checkpoint
/// (#332 round 4 scoped checkpoint, hardened round 5): path ->
/// `(dev, ino, len, mtime_s, mtime_ns, ctime_s, ctime_ns,
/// birth_s, birth_ns)`. The `(dev, ino)` component catches
/// same-length replacement files (generation publishes rename a
/// new inode over the old path) even if their mtime is restored
/// to the previous file's; birth time (#562) additionally
/// separates a replacement that reuses the freed inode number,
/// which mtime/ctime alone could miss on a coarse timestamp tick.
pub(crate) type CheckpointStamps =
    std::collections::HashMap<std::path::PathBuf, (u64, u64, u64, i64, u32, i64, u32, i64, u32)>;

struct Inner {
    mode: ReplMode,
    role: Role,
    term: u64,
    node_id: String,
    applied_seq: u64,
    last_write_seq: u64,
    /// Earliest log seq of a still-open transaction, `0` if none.
    /// The in-memory `applied_seq` keeps advancing (reads, acks and
    /// replica lag depend on it); the persisted value and WAL
    /// compaction stay below this seq. In memory only, rebuilt by
    /// WAL replay / the Raft startup scan.
    blocked_before_seq: u64,
    /// #472/#478 damaged-skip fence: the first WAL seq startup
    /// replay skipped because its target partition is damaged
    /// (`0` = none). Unlike `blocked_before_seq` (driven by the tx
    /// registry, which overwrites it as transactions settle), this
    /// fence is consulted at the watermark/purge choke points
    /// themselves — `durable()`, `mark_synced_to()` and
    /// `retention_floor_cap()` — so no persist, sync certification
    /// or WAL purge can move past it until the engine clears it
    /// after a healed replay. In memory only; the durable record
    /// is the engine's `.damaged-skip-fence` marker, re-applied at
    /// boot (see `sql::Engine::init_replication_inner`).
    damaged_skip_floor: u64,
    /// Set by the engine at init for in-memory engines (#591):
    /// their WAL is the ONLY store (every restart replays from
    /// seq 1 via `force_set_applied_persisted(0)`), so the
    /// automatic retention sweep and the manual-mode retention
    /// cap must never purge anything — a purged `CreateTable`
    /// segment would silently vanish on restart. In memory only;
    /// re-set by every mem-engine init. Raft mode ignores it (its
    /// purge is snapshot-driven and snapshot install resets the
    /// WAL wholesale).
    mem_replay_from_first: bool,
    /// Every record up to here is known to be on disk (see
    /// [`ReplState::mark_synced`]). Unlike the persisted
    /// `applied_seq`, an open transaction does not hold it back.
    synced_seq: u64,
    /// `synced_seq` as it was when this process started: records up
    /// to here are not applied to disk again.
    replay_floor: u64,
    /// Like `synced_seq`, but only over records whose physical
    /// effect is fully on disk INCLUDING asynchronous seal /
    /// vacuum / close publishes. A `SealPartition` apply merely
    /// schedules its rewrite, so a checkpoint may advance
    /// `synced_seq` (data watermark: pre-vacuum appends must stay
    /// covered) past a still-queued seal record — but never this
    /// watermark: `mark_synced` clamps it below the lowest
    /// unpublished publish record's seq, and a restart replays
    /// from here for those record kinds (see `is_on_disk`).
    seal_synced_seq: u64,
    /// `seal_synced_seq` as it was when this process started.
    seal_replay_floor: u64,
    /// Persisted `applied_seq` as it was when this process started
    /// (#397 Step 2a remainder). Positional/tx record kinds judge
    /// "already on disk" against THIS floor instead of the data
    /// (`synced_seq`) floor: their publishes are strict
    /// (fsync+rename+dirsync) and land before the applied persist
    /// that covers them, so a record at/below this floor already
    /// published — re-landing it during replay could overwrite a
    /// NEWER pointer with its older bitmap/patch (the
    /// `review_delete_manual` resurrection shape). Append-family
    /// records keep judging against `replay_floor`: their column
    /// bytes are only proven fsynced by the synced watermark.
    /// Frozen at load (`set_replay_scope`); the in-memory
    /// `applied_seq` keeps advancing during replay/live apply.
    applied_replay_floor: u64,
    /// #397 Step 2a remainder (§5.2 step 6): derived certified floor
    /// computed at startup from the per-partition manifest `lsn`s
    /// ([`crate::manifest_recovery::certified_global_floor`], the
    /// min-lsn lower bound of the scan-defined `certified_global`).
    /// In-memory only, recomputed by `load_replay_scope` /
    /// the startup heal on every open, and reset by every wholesale
    /// tree/log replacement (`forget_synced` &amp; friends): manifests
    /// only advance within one tree epoch, so the stored value never
    /// overstates what the current tree's manifests prove. Consumers
    /// (`applied_state`, retention) take `max(synced_seq, floor)`:
    /// the watermark path is unchanged when it is ahead, and the
    /// manifest floor covers the window where certification landed
    /// (manifest rename fsynced) but `mark_synced_to` did not.
    certified_floor: u64,
    /// Log seqs of seal/vacuum/close records whose background
    /// publish has not landed yet (scheduled by apply, deferred by
    /// an open tx, or requeued inside a worker), mapped to the
    /// number of still-unpublished jobs ("siblings") that
    /// the record scheduled (#492: one multi-date `Batch` record
    /// carries ONE seq but schedules one job per entry, so the
    /// clamp may release only when the count reaches zero — the
    /// first sibling's publish must not free the seq while its
    /// siblings are still building). Each registration must be
    /// matched by exactly one successful-settle release; the
    /// deferred-drain transfer, the latch ensure and the
    /// single-release flags on the worker jobs keep the pairing
    /// exact. In memory only: after a restart the persisted
    /// `seal_synced_seq` floor is what replays them.
    pending_seal_seqs: std::collections::BTreeMap<u64, u64>,
    /// Transactions that had ended by `replay_floor`.
    settled_txs: HashSet<u64>,
    /// Durable last writer of each table name: `(seq, table_id)` of the
    /// CREATE / DROP / RENAME that most recently established the name's
    /// generation (`table_id == 0` means the name is currently absent).
    /// Persisted together with `synced_seq` after the data change is
    /// fsynced, so a replay can decide in O(1) — with no WAL scanning —
    /// whether a record's generation was superseded on this node.
    name_epoch: BTreeMap<String, (u64, u64)>,
    leader_addr: Option<String>,
    replicas: BTreeMap<String, ReplicaInfo>,
    /// Cross-term client-acked floor: the highest seq that may have
    /// been acked to a client under `ack-mode replicas=N` — recorded
    /// here both when this node (as leader) received a replica ack
    /// covering it and when this node (as follower) sent such an
    /// ack. Unlike `replicas` (in-memory, resets every term), this
    /// survives promotions and restarts (persisted with the state
    /// file, opportunistically throttled — see
    /// `acked_floor_persisted`). An operator must not
    /// promote a replica whose `applied_seq` is below a dead
    /// leader's floor: the acked suffix above the candidate's
    /// applied seq would be truncated even though seqs line up.
    acked_floor: u64,
    /// `acked_floor` as of the last state-file persist that included
    /// it, and when that persist happened (ms epoch). Acks raise the
    /// floor in memory on every Entries/ack frame; persisting per
    /// frame would add a state-file fsync to the replicated-INSERT
    /// path, so `note_*_ack` persists at most every
    /// `ACKED_FLOOR_PERSIST_INTERVAL_MS` (or every 4096 seqs of
    /// advance) — bounding the crash-loss window for the floor to
    /// ~100 ms of acked writes instead of "since the last unrelated
    /// checkpoint", which on a plain-INSERT workload may be never.
    acked_floor_persisted: u64,
    acked_floor_persist_ms: u128,
    /// Identity of the snapshot base this node installed most
    /// recently: `(seq, term, crc32c of the encoded record at seq on
    /// the snapshot creator)`. Snapshot install resets the WAL to
    /// the base seq, so the follower holds no local record at
    /// `applied_seq == seq` to verify against a successor leader's
    /// probe record; the stored CRC is that verification. `None`
    /// crc = creator could not supply one (legacy snapshot): only
    /// the term is verifiable then. Cleared when the log/tree is
    /// discarded wholesale (`forget_synced`,
    /// `force_set_applied_persisted`) and re-set by install.
    snap_base_seq: u64,
    snap_base_term: u64,
    snap_base_crc: Option<u32>,
    /// WAL lineage identity (HIGH-6): generated once when a state
    /// has none (fresh dir or pre-lineage `.repl_state`), persisted
    /// in `.repl_state`, and carried into online-backup manifests
    /// and WAL archives so PITR can refuse a foreign timeline.
    /// Copies of one timeline (backup restores seeded with the
    /// source id) share it by design.
    lineage_id: String,
    wal: Option<Arc<Wal>>,
    /// Set when a leader-side apply failed after its WAL record was
    /// appended and the rollback (partition truncate + WAL truncate)
    /// could not be completed. The node then refuses further leader
    /// writes (outcome-unknown semantics; restart required) and the
    /// manual streamer does not ship the unapplied record. In-memory
    /// only: after a restart, WAL replay positionally re-applies the
    /// retained record or fails startup loudly — either way the
    /// client's outcome-unknown answer stays truthful.
    apply_poisoned: bool,
    apply_poison_reason: Option<String>,
    /// A replica whose physical layout diverged from the log (e.g. a
    /// DELETE commit whose row positions were computed under a different
    /// seal state) must resync from a snapshot before applying anything
    /// else. `0` means no fence; otherwise this is the seq of the record
    /// that could not be applied. Persisted so a restart never replays
    /// the offending record and fails startup (design §1.7/§8.4.5).
    needs_snapshot_seq: u64,
    needs_snapshot_reason: Option<String>,
    // --- Manual-write pipeline (group commit, the group-commit design notes §3) ---
    /// Next positional `start_row` per `(table, date)` handed out by
    /// pipelined INSERT submissions. Seeded lazily from the physical
    /// row count whenever the pipeline is idle (see
    /// [`ReplState::pipeline_reserve`]); cleared by the barrier.
    pipeline_entries: BTreeMap<(String, Date), u64>,
    /// Statements submitted to the pipeline whose fsync/apply has not
    /// finished yet. The barrier drains to zero before any serial
    /// (non-pipelined) write may log.
    pipeline_in_flight: u64,
    /// Highest seq handed out by a pipelined submission (diagnostic /
    /// barrier cross-check; distinct from the durable `synced_seq`
    /// watermark above, which this machinery never touches).
    pipeline_last_submitted_seq: u64,
    /// #561/#617 writer-claim fence (advisor design): `retired`
    /// is set under this mutex when the owning engine's claim is
    /// released (claim drop, incl. field-drop before `<root>/.lock`
    /// release), so every later persist on this instance fails
    /// with an error instead of writing — detached threads of the
    /// dropped engine cannot rename stale state over a successor.
    /// `claim_writer` clears it, so drop-then-reopen with the same
    /// `Arc` persists again. `claim_id` is the live claim token
    /// (0 = engine-less); the per-root slot compares against it.
    retired: bool,
    claim_id: u64,
}

impl std::fmt::Debug for ReplState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let g = self.lock_inner();
        f.debug_struct("ReplState")
            .field("root", &self.root)
            .field("role", &g.role)
            .field("term", &g.term)
            .field("node_id", &g.node_id)
            .field("applied_seq", &g.applied_seq)
            .finish()
    }
}

/// #561/#617 per-root writer slot (advisor design): at most one
/// engine claim may write a root's `.repl_state`. `write_seq`
/// bumps on every successful persist so a stale instance (built
/// before a claimed owner's last write) is refused even after the
/// owner releases; `ever_claimed` arms that stale check (before
/// the first claim, engine-less instances persist freely — the
/// Q3 concurrent bare-state shape). Lock order: inner, then slot.
#[derive(Default)]
struct RootWriteSlot {
    owner_claim: u64,
    write_seq: u64,
    ever_claimed: bool,
}

fn root_write_slots() -> &'static Mutex<std::collections::HashMap<PathBuf, RootWriteSlot>> {
    static SLOTS: std::sync::OnceLock<Mutex<std::collections::HashMap<PathBuf, RootWriteSlot>>> =
        std::sync::OnceLock::new();
    SLOTS.get_or_init(|| Mutex::new(std::collections::HashMap::new()))
}

/// Slot key for `root`: canonical when it exists; otherwise the
/// canonical parent plus the file name (so relative/absolute/
/// symlink spellings of a not-yet-created root share one slot) —
/// deliberately WITHOUT creating the root: creating it before
/// `Database::open` would break snapshot-sibling restore in
/// `reconcile_snapshot_root` (empty root + sibling = refusal).
fn write_slot_key(root: &Path) -> PathBuf {
    if let Ok(canon) = fs::canonicalize(root) {
        return canon;
    }
    let parent = root.parent().filter(|p| !p.as_os_str().is_empty());
    let parent = parent.unwrap_or_else(|| Path::new("."));
    if let Ok(canon_parent) = fs::canonicalize(parent) {
        if let Some(name) = root.file_name() {
            return canon_parent.join(name);
        }
    }
    std::path::absolute(root).unwrap_or_else(|_| root.to_path_buf())
}

fn slot_write_seq(root: &Path) -> u64 {
    if root.as_os_str().is_empty() || !root.exists() {
        return 0;
    }
    let key = write_slot_key(root);
    let mut slots = root_write_slots().lock().unwrap_or_else(|p| p.into_inner());
    slots.entry(key).or_default().write_seq
}

/// Exclusive right for one engine to persist `state`'s root
/// (#617). Held as the first field of `Engine`, so its drop
/// (retire + release) runs before the backend drops the
/// `<root>/.lock` guard. Dropping a failed open's local claim
/// releases the same way, so a retry with the same `Arc` works.
pub(crate) struct WriterClaim {
    id: u64,
    state: Arc<ReplState>,
}

impl WriterClaim {
    /// Retire + release now (test-only abandon hook; the stored
    /// claim's later drop is a no-op for a superseded id).
    pub(crate) fn release(&self) {
        self.state.release_claim(self.id);
    }
}

impl Drop for WriterClaim {
    fn drop(&mut self) {
        self.state.release_claim(self.id);
    }
}

pub struct ReplState {
    root: PathBuf, // empty for in-memory
    config: ReplConfig,
    inner: Mutex<Inner>,
    /// Slot `write_seq` as of this instance's load, advanced to
    /// the slot's value on each of its own successful persists.
    seen_write_seq: std::sync::atomic::AtomicU64,
    /// Cached `write_slot_key(root)` from construction, so a
    /// persist needs no `canonicalize` syscall.
    slot_key: PathBuf,
    raft_info: RwLock<RaftStatusInfo>,
    changed: Condvar,
    /// Pipeline apply-turn condvar, split from `changed`: turn
    /// waiters (one per in-flight pipelined statement) must be woken
    /// when `applied_seq` advances or the node is poisoned, but not
    /// by unrelated state changes (roles, barriers, acks), and
    /// unrelated waiters must not be woken by every apply. The hot
    /// `set_applied*` path signals both condvars.
    turn_changed: Condvar,
    /// Lock-free mirror of `Inner::applied_seq` for the turn-wait
    /// fast path. Advisory only: a stale-low value costs a spin,
    /// never correctness — the authoritative check always runs
    /// under the inner lock before any return.
    applied_mirror: std::sync::atomic::AtomicU64,
    /// Mirror of the `applied_seq` value last written to
    /// `.repl_state` (`Self::durable` at persist time; issue #213).
    /// Retention must never delete WAL at or above
    /// `persisted_applied_seq + 1`: the startup tx scan
    /// (`recover_open_txs_from_wal`) resumes at persisted
    /// `applied_seq + 1`, so deleting past it strands a data dir
    /// that fails to reopen with a log gap. Unlike `applied_mirror`
    /// this is NOT advisory for retention: the clamp reads it.
    persisted_applied_mirror: std::sync::atomic::AtomicU64,
    /// Mirror of the `synced_seq` (data-synced watermark) last
    /// written to `.repl_state` (issue #234). Retention and manual
    /// compaction must never delete WAL at or above
    /// `persisted_synced_seq + 1`: `applied_seq` only proves the
    /// column writes reached the OS page cache, not that they are
    /// power-loss durable. Only a checkpoint (`sync_filesystem` +
    /// `mark_synced_to`) advances this, and the sync that precedes
    /// `mark_synced_to` also makes the persisted value durable
    /// before it is relied on — `persist_locked` writes both
    /// watermarks in the same fsynced rename.
    persisted_synced_mirror: std::sync::atomic::AtomicU64,
    /// Mirror of the persisted `seal_synced_seq` (issue #234).
    /// A checkpoint may advance the data watermark past a
    /// still-unpublished seal/vacuum/close record, but such a
    /// record must stay in the WAL until its publish is on disk
    /// AND the seal watermark has been persisted past it, or a
    /// power loss loses the publish forever (the node then runs
    /// the pre-seal layout while later layout fences assume the
    /// sealed one). Same mirror discipline as `synced_seq`.
    persisted_seal_synced_mirror: std::sync::atomic::AtomicU64,
    /// Lock-free mirror of `Inner::apply_poisoned` (likewise advisory;
    /// set once, when poisoned, and never cleared in-process).
    poison_mirror: std::sync::atomic::AtomicBool,
    /// Last wall-clock ms a throttled checkpoint was claimed (see
    /// `claim_checkpoint_due`).
    last_checkpoint_ms: std::sync::atomic::AtomicU64,
    /// File stamps `(len, mtime_s, mtime_ns, ctime_s, ctime_ns)` as
    /// of the last successful synchronous `checkpoint_applied`
    /// (#332 round 4 scoped checkpoint): the next checkpoint stats
    /// the tree and only re-checksums/re-syncs files whose stamp
    /// changed, instead of sweeping the whole tree per positional
    /// commit. Taken out (emptied) while a checkpoint runs, so a
    /// concurrent checkpoint sees an empty map and sweeps fully.
    checkpoint_stamps: Mutex<CheckpointStamps>,
    /// A detached throttled checkpoint is currently running for
    /// this state (see `Engine::spawn_throttled_checkpoint`); a
    /// claim while set lapses instead of stacking syncs.
    checkpoint_in_flight: std::sync::atomic::AtomicBool,
    /// `applied_seq` at the last claimed checkpoint; a new claim
    /// also requires enough progress since then, so a trickle
    /// workload does not syncfs every interval for a handful of
    /// records (replaying a handful at restart is cheap anyway).
    last_checkpoint_seq: std::sync::atomic::AtomicU64,
    /// Approximate column bytes landed by inserts since the last
    /// claimed checkpoint (#397 Step 1b byte-bound trigger, plan §8):
    /// a single huge Append advances the seq by one but dirties
    /// gigabytes, so the seq-progress claim alone would leave an
    /// unbounded redo tail. Incremented by the apply path per landed
    /// append record; consumed (subtracted) by a successful claim.
    checkpoint_dirty_bytes: std::sync::atomic::AtomicU64,
    /// Boot/live replay is applying WAL records on this state
    /// (#397 Step 1b, plan §4.2 rule 6): while set, no checkpoint may
    /// certify a partition manifest — replayed pieces can be
    /// shape-skipped/converted against a newer generation, and
    /// certifying them at a global lsn would poison the Step 1c cut.
    /// Set by `begin_replay`'s guard for the `replay_wal` loop only;
    /// the single end-of-replay checkpoint runs after it clears.
    replay_in_progress: std::sync::atomic::AtomicBool,
    /// Manual-pipeline submit lock: held over positional reservation +
    /// WAL frame append only (never over the fsync wait or apply), so
    /// WAL seq order equals reservation order while group commit
    /// coalesces the fsyncs. Barrier writers hold it for their whole
    /// serial section. Lock order:
    /// `pipeline_submit_lock` → engine `repl_write_lock` →
    /// `snapshot_gate_read`.
    pipeline_submit_lock: parking_lot::Mutex<()>,
    /// Apply (read) vs snapshot metadata (write) gate.
    snapshot_gate: RwLock<()>,
    /// Set once this node listens for replicas.
    serves_replicas: std::sync::atomic::AtomicBool,
    /// Last wall-clock ms a retention sweep ran (throttle for
    /// `maybe_apply_retention` on the leader write path).
    last_retention_ms: std::sync::atomic::AtomicU64,
    /// Last wall-clock ms a retention sweep synced the data tree
    /// to unfreeze its floor (#591 throttle): that sync verifies
    /// and fsyncs the whole tree on the writer thread, so at most
    /// one runs per `RETENTION_SYNC_INTERVAL_MS` no matter how
    /// often the 1/s sweep finds the sync floor binding. Between
    /// syncs the sweep still deletes everything below the last
    /// certified floor (the detached checkpoint worker keeps
    /// advancing it off-thread), so the WAL overshoots its budget
    /// by at most roughly one interval of writes.
    last_retention_sync_ms: std::sync::atomic::AtomicU64,
    /// Extra filesystem roots a checkpoint must fsync before it may
    /// certify `synced_seq` (#392 S5): tier roots outside the engine
    /// root. Column files for tier-resident partitions live under
    /// these roots, so a checkpoint that only walks `root` never
    /// fsyncs them — yet `synced_seq` (and the startup heal floor
    /// that trusts it) certifies them as durable. Refreshed from the
    /// engine's tier registry at every checkpoint/heal entry point
    /// (see `Engine::refresh_sync_roots`); empty in the common
    /// single-root case, where certification is unchanged.
    sync_roots: RwLock<Vec<PathBuf>>,
    /// Tier registry (#446, threaded for #399's verify passes):
    /// the off-lock verify-before-certify walks in
    /// `manifest_writer` pin the captured `(date, tier)` location
    /// through this registry so a concurrent tier MOVE cannot
    /// delete the captured copy mid-read. Set by
    /// `Engine::refresh_sync_roots` alongside `sync_roots`;
    /// `None` until then (standalone/no-tier engines), in which
    /// case the verify passes rely on their retry/defer rule.
    tier_registry: RwLock<Option<Arc<crate::tiering::TierRegistry>>>,
}

/// RAII guard for a manual-pipeline barrier (see
/// [`ReplState::pipeline_barrier_begin`]): holds the submit lock for
/// the serial writer's whole log+apply section and clears the
/// barrier flag on drop.
pub struct PipelineBarrierGuard<'a> {
    state: &'a ReplState,
    _submit: parking_lot::MutexGuard<'a, ()>,
}

impl Drop for PipelineBarrierGuard<'_> {
    fn drop(&mut self) {
        self.state.changed.notify_all();
    }
}

/// RAII mark that a `replay_wal` loop is in progress (#397 Step 1b,
/// plan §4.2 rule 6): created by [`ReplState::begin_replay`], clears
/// the flag on drop (including error exits from the replay loop).
pub(crate) struct ReplayGuard {
    state: Arc<ReplState>,
}

impl Drop for ReplayGuard {
    fn drop(&mut self) {
        self.state
            .replay_in_progress
            .store(false, std::sync::atomic::Ordering::Relaxed);
    }
}

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}

/// Table names are arbitrary strings, so the durable epoch lines encode
/// them as hexadecimal to keep the line-oriented state file unambiguous.
fn hex_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len() * 2);
    for b in s.as_bytes() {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

fn hex_decode(s: &str) -> Option<String> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    let bytes: Option<Vec<u8>> = s
        .as_bytes()
        .chunks(2)
        .map(|c| {
            std::str::from_utf8(c)
                .ok()
                .and_then(|h| u8::from_str_radix(h, 16).ok())
        })
        .collect();
    String::from_utf8(bytes?).ok()
}

/// Mint a fresh lineage id (HIGH-6) from time, pid, a process
/// counter, node id, and root path. SplitMix64 finalizer over the
/// combined entropy; uniqueness across independent clusters is the
/// requirement (it is an identity token, not a secret).
fn generate_lineage_id(node_id: &str, root: &std::path::Path) -> String {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    let mut h: u64 = 0x9E37_79B9_7F4A_7C15;
    let mut mix = |v: u64| {
        h ^= v.wrapping_add(0x9E37_79B9_7F4A_7C15);
        h = h.wrapping_mul(0xBF58_476D_1CE4_E5B9);
        h ^= h >> 27;
    };
    mix(nanos);
    mix(n.wrapping_mul(0x2545_F491_4F6C_DD1D));
    mix(std::process::id() as u64);
    for b in node_id.bytes() {
        mix(u64::from(b));
    }
    for b in root.to_string_lossy().bytes() {
        mix(u64::from(b));
    }
    format!(
        "{:016x}{:016x}",
        h ^ nanos.rotate_left(23),
        h.wrapping_mul(0x9E37_79B9_7F4A_7C15)
    )
}

/// Whether `text` (a `.repl_state` file body) carries a present,
/// well-formed CRC-32C trailer that verifies over every preceding
/// byte. Mirror of the loader's trailer gate in
/// `load_persisted` (keep the two in sync): the manifest boot-cut
/// floor reads watermarks straight from the file before the
/// loader runs, and must trust them only under the same check.
pub(crate) fn repl_state_crc_verified(text: &str) -> bool {
    let trailer_at = if text.starts_with("crc=") {
        Some(0)
    } else {
        text.rfind("\ncrc=")
    };
    let Some(pos) = trailer_at else {
        return false;
    };
    let line_start = if pos == 0 { 0 } else { pos + 1 };
    let Ok(expected) = u32::from_str_radix(text[line_start + 4..].trim(), 16) else {
        return false;
    };
    crate::repl::log::crc32c(&text.as_bytes()[..line_start]) == expected
}

impl ReplState {
    pub fn new(root: PathBuf, config: ReplConfig) -> Result<Arc<Self>> {
        let mut inner = Inner {
            mode: config.mode,
            role: Role::Standalone,
            term: 1,
            node_id: config.node_id.clone(),
            applied_seq: 0,
            last_write_seq: 0,
            blocked_before_seq: 0,
            damaged_skip_floor: 0,
            mem_replay_from_first: false,
            synced_seq: 0,
            replay_floor: 0,
            seal_synced_seq: 0,
            seal_replay_floor: 0,
            applied_replay_floor: 0,
            certified_floor: 0,
            pending_seal_seqs: Default::default(),
            settled_txs: HashSet::new(),
            name_epoch: BTreeMap::new(),
            leader_addr: config.leader_addr.clone(),
            replicas: BTreeMap::new(),
            acked_floor: 0,
            acked_floor_persisted: 0,
            acked_floor_persist_ms: 0,
            snap_base_seq: 0,
            snap_base_term: 0,
            snap_base_crc: None,
            lineage_id: String::new(),
            wal: None,
            apply_poisoned: false,
            apply_poison_reason: None,
            needs_snapshot_seq: 0,
            needs_snapshot_reason: None,
            pipeline_entries: BTreeMap::new(),
            pipeline_in_flight: 0,
            pipeline_last_submitted_seq: 0,
            retired: false,
            claim_id: 0,
        };
        if !config.node_id.trim().is_empty() {
            inner.node_id = config.node_id.clone();
        }
        // #617: record the slot write_seq at load (0 if the root
        // does not exist yet) — the stale-successor baseline.
        let seen_write_seq = slot_write_seq(&root);
        let slot_key = if root.as_os_str().is_empty() {
            PathBuf::new()
        } else {
            write_slot_key(&root)
        };
        let state = Arc::new(ReplState {
            root: root.clone(),
            config: config.clone(),
            inner: Mutex::new(inner),
            seen_write_seq: std::sync::atomic::AtomicU64::new(seen_write_seq),
            slot_key,
            raft_info: RwLock::new(RaftStatusInfo::default()),
            changed: Condvar::new(),
            turn_changed: Condvar::new(),
            applied_mirror: Default::default(),
            persisted_applied_mirror: Default::default(),
            persisted_synced_mirror: Default::default(),
            persisted_seal_synced_mirror: Default::default(),
            poison_mirror: Default::default(),
            last_checkpoint_ms: Default::default(),
            checkpoint_stamps: Default::default(),
            checkpoint_in_flight: Default::default(),
            last_checkpoint_seq: Default::default(),
            checkpoint_dirty_bytes: Default::default(),
            replay_in_progress: Default::default(),
            pipeline_submit_lock: parking_lot::Mutex::new(()),
            snapshot_gate: RwLock::new(()),
            serves_replicas: Default::default(),
            last_retention_ms: std::sync::atomic::AtomicU64::new(0),
            last_retention_sync_ms: std::sync::atomic::AtomicU64::new(0),
            sync_roots: RwLock::new(Vec::new()),
            tier_registry: RwLock::new(None),
        });
        if !root.as_os_str().is_empty() {
            let had_file = state.state_path().exists();
            state.load_persisted()?;
            // HIGH-6: mint a lineage id for a state that has none
            // (fresh dir, or a `.repl_state` written before lineage
            // existed). It is persisted on the next state flush;
            // backups/archives read the in-memory value meanwhile.
            {
                let mut g = state.lock_inner();
                if g.lineage_id.trim().is_empty() {
                    g.lineage_id = generate_lineage_id(&g.node_id, &root);
                }
            }
            state.applied_mirror.store(
                state.lock_inner().applied_seq,
                std::sync::atomic::Ordering::Relaxed,
            );
            // The just-loaded `applied_seq` is by definition the
            // persisted one (#213 retention clamp starts here).
            state.persisted_applied_mirror.store(
                state.lock_inner().applied_seq,
                std::sync::atomic::Ordering::Relaxed,
            );
            // Loaded synced/seal watermarks are by definition the
            // persisted ones: retention starts from exactly the
            // on-disk data-sync floor (#234).
            {
                let g = state.lock_inner();
                state
                    .persisted_synced_mirror
                    .store(g.synced_seq, std::sync::atomic::Ordering::Relaxed);
                state
                    .persisted_seal_synced_mirror
                    .store(g.seal_synced_seq, std::sync::atomic::Ordering::Relaxed);
            }
            // Mode discipline (Phase 6): never mix manual and Raft on
            // one data dir. A Raft dir opened manually is always an
            // error; a manual dir with data (applied/last-write seqs or
            // WAL records) opened in Raft mode is an error too.
            {
                let g = state.lock_inner();
                let persisted = g.mode;
                if config.mode == ReplMode::Manual && persisted == ReplMode::Raft {
                    return Err(Error::Repl(
                        "data dir is a Raft-mode cluster dir (mode=raft in .repl_state); \
                         refusing to open it in manual replication mode"
                            .into(),
                    ));
                }
                if config.mode == ReplMode::Raft
                    && persisted == ReplMode::Manual
                    && (g.applied_seq > 0 || g.last_write_seq > 0 || state.wal_has_records())
                {
                    return Err(Error::Repl(
                        "data dir contains manual-mode replication data; refusing to open \
                         it in Raft mode (start a fresh cluster dir, or keep manual mode)"
                            .into(),
                    ));
                }
            }
            if !had_file {
                if let Some(r) = config.initial_role {
                    let _ = state.set_role(r);
                }
            }
        } else {
            let mut g = state.lock_inner();
            if g.lineage_id.trim().is_empty() {
                g.lineage_id = generate_lineage_id(&g.node_id, &root);
            }
            drop(g);
            if let Some(r) = config.initial_role {
                let _ = state.set_role(r);
            }
        }
        Ok(state)
    }

    fn lock_inner(&self) -> std::sync::MutexGuard<'_, Inner> {
        match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }
    pub fn config(&self) -> &ReplConfig {
        &self.config
    }

    pub fn state_path(&self) -> PathBuf {
        self.root.join(".repl_state")
    }

    fn load_persisted(&self) -> Result<()> {
        let path = self.state_path();
        if !path.exists() {
            return Ok(());
        }
        let text = fs::read_to_string(&path)?;
        // #397 Step 1c (§2.3): CRC-32C trailer over every preceding
        // byte. The applied/synced floors in this file drive replay
        // and heal decisions, so the trailer MUST be present and
        // verify — a mismatch is a torn or forged trust root and
        // refuses loudly instead of being silently trusted. An
        // absent trailer also refuses (#448 follow-up): it used to
        // be accepted as a legacy hand-written shape, which made a
        // state file torn exactly at its CRC line indistinguishable
        // from a legacy one. Every writer emits the trailer now
        // and there are no legacy users left to stay compatible
        // with.
        {
            let trailer_at = if text.starts_with("crc=") {
                Some(0)
            } else {
                text.rfind("\ncrc=")
            };
            if trailer_at.is_none() {
                return Err(Error::Repl(format!(
                    ".repl_state crc trailer is missing in {} — refusing \
                     to trust applied/synced floors",
                    path.display()
                )));
            }
            if let Some(pos) = trailer_at {
                let line_start = if pos == 0 { 0 } else { pos + 1 };
                let value = text[line_start + 4..].trim();
                let expected = u32::from_str_radix(value, 16).map_err(|_| {
                    Error::Repl(format!(
                        ".repl_state crc trailer is malformed in {}",
                        path.display()
                    ))
                })?;
                let actual = crate::repl::log::crc32c(&text.as_bytes()[..line_start]);
                if actual != expected {
                    return Err(Error::Repl(format!(
                        ".repl_state crc mismatch in {} (trailer {expected:08x}, \
                         computed {actual:08x}) — refusing to trust applied/synced floors",
                        path.display()
                    )));
                }
            }
        }
        // #397 Step 1c (§2.3): a KNOWN field with an unparseable value
        // refuses loudly instead of being silently skipped (the old
        // parser dropped the line and ran on defaults — a forged or
        // torn floor could hide behind a typo). Unknown keys stay
        // ignored (forward compatibility); absent keys keep defaults.
        for line in text.lines() {
            let Some((k, v)) = line.split_once('=') else {
                continue;
            };
            let bad = |what: &str| -> Error {
                Error::Repl(format!(
                    ".repl_state: unparseable {what} value {v:?} in {}",
                    path.display()
                ))
            };
            match k.trim() {
                "mode" => {
                    if ReplMode::parse(v.trim()).is_none() {
                        return Err(bad("mode"));
                    }
                }
                "role" => {
                    if Role::parse(v.trim()).is_none() {
                        return Err(bad("role"));
                    }
                }
                "term" | "applied_seq" | "synced_seq" | "seal_synced_seq" | "last_write_seq"
                | "acked_floor" | "snap_base_seq" | "snap_base_term" | "needs_snapshot_seq" => {
                    if v.trim().parse::<u64>().is_err() {
                        return Err(bad(k.trim()));
                    }
                }
                "snap_base_crc" => {
                    if u32::from_str_radix(v.trim(), 16).is_err() {
                        return Err(bad("snap_base_crc"));
                    }
                }
                "name_epoch" => {
                    let mut parts = v.trim_end().split('\t');
                    let ok = matches!(
                        (parts.next(), parts.next(), parts.next()),
                        (Some(name), Some(seq), Some(id))
                            if hex_decode(name).is_some()
                                && seq.parse::<u64>().is_ok()
                                && id.parse::<u64>().is_ok()
                    );
                    if !ok {
                        return Err(bad("name_epoch"));
                    }
                }
                _ => {}
            }
        }
        let mut g = self.lock_inner();
        for line in text.lines() {
            let Some((k, v)) = line.split_once('=') else {
                continue;
            };
            match k.trim() {
                "mode" => {
                    if let Some(m) = ReplMode::parse(v) {
                        g.mode = m;
                    }
                }
                "role" => {
                    if let Some(r) = Role::parse(v) {
                        g.role = r;
                    }
                }
                "term" => {
                    if let Ok(n) = v.trim().parse() {
                        g.term = n;
                    }
                }
                "node_id" => {
                    if !v.trim().is_empty() {
                        g.node_id = v.trim().to_string();
                    }
                }
                "applied_seq" => {
                    if let Ok(n) = v.trim().parse() {
                        g.applied_seq = n;
                        g.applied_replay_floor = n;
                    }
                }
                "synced_seq" => {
                    if let Ok(n) = v.trim().parse() {
                        g.synced_seq = n;
                        g.replay_floor = n;
                        // Legacy files have no separate seal floor:
                        // the data watermark doubles as it (the
                        // pre-dual-watermark files could already
                        // have jumped it past a queued seal; there
                        // is nothing better to recover from).
                        g.seal_synced_seq = n;
                        g.seal_replay_floor = n;
                    }
                }
                "seal_synced_seq" => {
                    if let Ok(n) = v.trim().parse() {
                        g.seal_synced_seq = n;
                        g.seal_replay_floor = n;
                    }
                }
                "last_write_seq" => {
                    if let Ok(n) = v.trim().parse() {
                        g.last_write_seq = n;
                    }
                }
                "acked_floor" => {
                    if let Ok(n) = v.trim().parse() {
                        g.acked_floor = n;
                        g.acked_floor_persisted = n;
                        // The throttle window starts at load: the
                        // just-read value is by definition persisted.
                        g.acked_floor_persist_ms = now_ms();
                    }
                }
                "snap_base_seq" => {
                    if let Ok(n) = v.trim().parse() {
                        g.snap_base_seq = n;
                    }
                }
                "snap_base_term" => {
                    if let Ok(n) = v.trim().parse() {
                        g.snap_base_term = n;
                    }
                }
                "snap_base_crc" => {
                    if let Ok(n) = u32::from_str_radix(v.trim(), 16) {
                        g.snap_base_crc = Some(n);
                    }
                }
                "lineage_id" => {
                    let t = v.trim();
                    if !t.is_empty() {
                        g.lineage_id = t.to_string();
                    }
                }
                "leader" => {
                    let t = v.trim();
                    if !t.is_empty() {
                        g.leader_addr = Some(t.to_string());
                    }
                }
                "needs_snapshot_seq" => {
                    if let Ok(n) = v.trim().parse() {
                        g.needs_snapshot_seq = n;
                    }
                }
                "needs_snapshot_reason" => {
                    let t = v.trim();
                    if !t.is_empty() {
                        g.needs_snapshot_reason = Some(t.to_string());
                    }
                }
                "name_epoch" => {
                    // `<hex-name>\t<seq>\t<table-id>`; an unknown or
                    // malformed line is ignored (forward-compatible with
                    // older/ newer state files).
                    let mut parts = v.trim_end().split('\t');
                    if let (Some(name), Some(seq), Some(id)) =
                        (parts.next(), parts.next(), parts.next())
                    {
                        if let (Some(name), Ok(seq), Ok(id)) =
                            (hex_decode(name), seq.parse(), id.parse())
                        {
                            g.name_epoch.insert(name, (seq, id));
                        }
                    }
                }
                _ => {}
            }
        }
        // #412: a state file written while a transaction was open
        // holds `synced_seq > applied_seq` by design — the persisted
        // `applied_seq` is capped at `durable(g)` (below the open
        // transaction) while `synced_seq` runs to in-memory applied,
        // and the loaded `synced_seq` doubles as the replay floor
        // (records up to it are already on disk and must not replay,
        // and the startup heal proves rows against it). The loaded
        // watermarks are therefore kept UNCAPPED here; the
        // `mark_synced_to` invariant is floor-tolerant instead (see
        // there). Two tighter fixes were tried and reverted at the
        // Step 1b gate: capping at persist time lowered the replay
        // floor (`restart_standalone` re-applied published records),
        // and clamping in memory at load let the next persist
        // overwrite the heal floor (`raft_diverge_362` #371 shape).
        Ok(())
    }

    // #412 persist semantics (revised after the Step 1b gate-r1
    // `restart_standalone` failure — see `load_persisted`): the
    // persisted `applied_seq` is capped at `durable(g)` (below any
    // open transaction), but the persisted synced/seal watermarks
    // are written UNCAPPED. They double as the restart replay
    // floors: capping them at persist time lowered the floors and
    // made restart re-apply already-published seal/drop/create
    // records onto the live tree (layout-epoch fence). The #412
    // invariant (`synced <= applied`) is instead restored at load
    // time for the in-memory watermarks only. (Plan §4.2 rule 7
    // retires the pair from certification entirely in Step 1c.)

    fn persist_locked(&self, g: &Inner) -> Result<()> {
        // #561/#617 writer-claim fence: a retired instance (its
        // engine's claim was released — see `WriterClaim`) must
        // never write `.repl_state` again, and the failure is an
        // error, never a silent Ok: callers that treat Ok as
        // durable (promote, set_role/bump_term, mark_synced_to,
        // acked-floor persist) must see the refusal. The check
        // rides the caller's inner-lock guard, atomic against
        // `release_claim` setting the flag under the same mutex.
        // Every in-process writer funnels through here; the only
        // direct writers outside are offline seeding of a
        // non-live restore tree under `<dest>/.lock`
        // (`ops::backup::write_seeded_repl_state`).
        if g.retired {
            return Err(Error::Repl(
                "replication state is retired (its engine was dropped); persist refused".into(),
            ));
        }
        let durable_applied = Self::durable(g);
        let persisted_synced = g.synced_seq;
        let persisted_seal = g.seal_synced_seq;
        if self.root.as_os_str().is_empty() {
            // Nothing is ever read back from disk for an empty root;
            // adopt the durable value so retention is not frozen at 0.
            self.persisted_applied_mirror
                .store(durable_applied, std::sync::atomic::Ordering::Relaxed);
            self.persisted_synced_mirror
                .store(persisted_synced, std::sync::atomic::Ordering::Relaxed);
            self.persisted_seal_synced_mirror
                .store(persisted_seal, std::sync::atomic::Ordering::Relaxed);
            return Ok(());
        }
        fs::create_dir_all(&self.root)?;
        // #617 slot fence, held across check+write+rename (lock
        // order inner -> slot): refuse when another claim owns
        // the root, or — once the root was ever claimed — when
        // another instance wrote since this one loaded (stale
        // successor). Before the first claim ever, engine-less
        // instances persist freely (Q3 shape).
        let mut slots = root_write_slots().lock().unwrap_or_else(|p| p.into_inner());
        let slot = match slots.get_mut(&self.slot_key) {
            Some(s) => s,
            None => slots.entry(self.slot_key.clone()).or_default(),
        };
        if slot.owner_claim != 0 && slot.owner_claim != g.claim_id {
            return Err(Error::Repl(format!(
                "replication root {} is owned by another writer engine; persist refused",
                self.root.display()
            )));
        }
        if slot.ever_claimed
            && self
                .seen_write_seq
                .load(std::sync::atomic::Ordering::Relaxed)
                != slot.write_seq
        {
            return Err(Error::Repl(format!(
                "replication state for {} is stale (another instance wrote \
                 since this one loaded); persist refused",
                self.root.display()
            )));
        }
        // #561: a unique tmp name per persist. Two `ReplState`
        // instances on one root can persist concurrently — a
        // dropped predecessor's detached checkpoint/bg threads
        // hold `Arc<ReplState>` and finish their persist while the
        // successor's `set_role` runs (in-process reopen). The old
        // shared `.repl_state.tmp` let the first rename consume
        // the other's tmp file (`rename` → ENOENT at the second
        // persist) and could interleave the two writes. The
        // pid+counter suffix keeps every persist's rename source
        // private; the rename onto `.repl_state` stays atomic.
        static PERSIST_TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let tmp = self.root.join(format!(
            ".repl_state.tmp.{}.{}",
            std::process::id(),
            PERSIST_TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let mut epochs = String::new();
        for (name, (seq, id)) in &g.name_epoch {
            epochs.push_str(&format!(
                "name_epoch={}\t{}\t{}\n",
                hex_encode(name),
                seq,
                id
            ));
        }
        let snap_base = if g.snap_base_seq > 0 {
            match g.snap_base_crc {
                Some(crc) => format!(
                    "snap_base_seq={}\nsnap_base_term={}\nsnap_base_crc={crc:08x}\n",
                    g.snap_base_seq, g.snap_base_term
                ),
                None => format!(
                    "snap_base_seq={}\nsnap_base_term={}\n",
                    g.snap_base_seq, g.snap_base_term
                ),
            }
        } else {
            String::new()
        };
        let lineage_line = if g.lineage_id.is_empty() {
            String::new()
        } else {
            format!("lineage_id={}\n", g.lineage_id)
        };
        let body = format!(
            "mode={}\nrole={}\nterm={}\nnode_id={}\napplied_seq={}\nsynced_seq={}\nseal_synced_seq={}\nlast_write_seq={}\nacked_floor={}\nleader={}\nneeds_snapshot_seq={}\nneeds_snapshot_reason={}\n{}{}{}",
            g.mode.as_str(),
            g.role.as_str(),
            g.term,
            g.node_id,
            durable_applied,
            persisted_synced,
            persisted_seal,
            g.last_write_seq,
            g.acked_floor,
            g.leader_addr.clone().unwrap_or_default(),
            g.needs_snapshot_seq,
            g.needs_snapshot_reason.clone().unwrap_or_default(),
            snap_base,
            lineage_line,
            epochs
        );
        // #561: the tmp name is unique to this persist (above), so
        // a failed write/sync must remove it here instead of
        // leaving it for the next persist to overwrite.
        let written: Result<()> = (|| {
            let mut opts = OpenOptions::new();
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
                f.set_permissions(fs::Permissions::from_mode(0o600))?;
            }
            // #397 Step 1c (§2.3): CRC-32C trailer over the whole
            // preceding body. The loader verifies a present trailer
            // and refuses unparseable known fields, so the
            // applied/synced floors cannot be silently forged/torn.
            let with_trailer = format!(
                "{body}crc={:08x}\n",
                crate::repl::log::crc32c(body.as_bytes())
            );
            f.write_all(with_trailer.as_bytes())?;
            f.sync_all()?;
            Ok(())
        })();
        if let Err(e) = written {
            let _ = fs::remove_file(&tmp);
            return Err(e);
        }
        fs::rename(&tmp, self.state_path())?;
        // F-04: journal the rename before reporting the marker
        // persisted — purge ordering (marker before WAL deletion)
        // must be power-loss safe, not just kill-safe.
        crate::partition::sync_dir(&self.root)?;
        // The rename is journaled: the durable applied value just
        // written is now the persisted floor retention may compact
        // up to (#213).
        self.persisted_applied_mirror
            .store(durable_applied, std::sync::atomic::Ordering::Relaxed);
        // The rename is journaled, so the synced/seal watermarks in
        // the same file are now the persisted floors retention may
        // compact up to (#234). The mirrors hold the values actually
        // written (#412: synced/seal uncapped by design — see the
        // persist-semantics note above `persist_locked`).
        self.persisted_synced_mirror
            .store(persisted_synced, std::sync::atomic::Ordering::Relaxed);
        self.persisted_seal_synced_mirror
            .store(persisted_seal, std::sync::atomic::Ordering::Relaxed);
        // #617: publish this write to the slot (still under the
        // slot lock) so stale instances refuse from now on.
        slot.write_seq += 1;
        self.seen_write_seq
            .store(slot.write_seq, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    // --- WAL -----------------------------------------------------------
    pub fn attach_wal(&self, wal: Arc<Wal>) {
        let mut g = self.lock_inner();
        g.wal = Some(wal);
    }
    pub fn wal(&self) -> Option<Arc<Wal>> {
        self.lock_inner().wal.clone()
    }
    pub fn detach_wal(&self) {
        self.lock_inner().wal = None;
    }
    pub fn wal_dir(&self) -> PathBuf {
        if let Some(d) = &self.config.wal_dir {
            return d.clone();
        }
        if self.root.as_os_str().is_empty() {
            PathBuf::from("wal")
        } else {
            self.root.join("wal")
        }
    }

    fn wal_has_records(&self) -> bool {
        let dir = self.wal_dir();
        let Ok(rd) = fs::read_dir(&dir) else {
            return false;
        };
        for e in rd.flatten() {
            let p = e.path();
            if p.extension().map(|x| x == "seg").unwrap_or(false)
                && fs::metadata(&p).map(|m| m.len()).unwrap_or(0) > 0
            {
                return true;
            }
        }
        false
    }

    // --- Accessors -----------------------------------------------------
    pub fn mode(&self) -> ReplMode {
        if self.config.mode == ReplMode::Raft {
            return ReplMode::Raft;
        }
        self.lock_inner().mode
    }
    pub fn is_raft_mode(&self) -> bool {
        self.mode() == ReplMode::Raft
    }
    pub fn set_raft_info(&self, info: RaftStatusInfo) {
        match self.raft_info.write() {
            Ok(mut g) => *g = info,
            Err(p) => *p.into_inner() = info,
        }
    }
    pub fn raft_info(&self) -> RaftStatusInfo {
        match self.raft_info.read() {
            Ok(g) => g.clone(),
            Err(p) => p.into_inner().clone(),
        }
    }
    pub fn role(&self) -> Role {
        self.lock_inner().role
    }
    pub fn term(&self) -> u64 {
        self.lock_inner().term
    }
    pub fn node_id(&self) -> String {
        self.lock_inner().node_id.clone()
    }
    /// WAL lineage identity (HIGH-6): stable for the life of this
    /// timeline; carried by online backups and WAL archives.
    pub fn lineage_id(&self) -> String {
        self.lock_inner().lineage_id.clone()
    }
    pub fn applied_seq(&self) -> u64 {
        self.lock_inner().applied_seq
    }
    pub fn last_write_seq(&self) -> u64 {
        self.lock_inner().last_write_seq
    }
    pub fn leader_addr(&self) -> Option<String> {
        self.lock_inner()
            .leader_addr
            .clone()
            .or_else(|| self.config.leader_addr.clone())
    }
    pub fn is_write_allowed(&self) -> bool {
        let g = self.lock_inner();
        matches!(g.role, Role::Leader | Role::Standalone)
            && !g.apply_poisoned
            && g.needs_snapshot_seq == 0
    }

    /// Mark the node apply-poisoned (see the `Inner` field docs):
    /// subsequent leader writes are refused until restart.
    pub fn poison_apply(&self, reason: String) {
        {
            let mut g = self.lock_inner();
            g.apply_poisoned = true;
            g.apply_poison_reason = Some(reason);
        }
        // Pipelined writers turn-wait for their apply turn; a poison
        // must release them promptly (they report OutcomeUnknown
        // instead of waiting for an apply that will never come).
        self.poison_mirror
            .store(true, std::sync::atomic::Ordering::Relaxed);
        self.changed.notify_all();
        self.turn_changed.notify_all();
    }

    /// Current apply-poison reason, if poisoned.
    pub fn apply_poison(&self) -> Option<String> {
        let g = self.lock_inner();
        if g.apply_poisoned {
            g.apply_poison_reason.clone()
        } else {
            None
        }
    }
    pub fn read_only_error(&self) -> Error {
        if let Some(reason) = self.apply_poison() {
            return Error::ReadOnlyReplica(format!(
                "writes rejected: apply state poisoned ({reason}); restart required"
            ));
        }
        if self.needs_snapshot() {
            return Error::ReadOnlyReplica(
                "writes rejected: layout diverged; waiting for a snapshot resync".into(),
            );
        }
        match self.leader_addr() {
            Some(a) => Error::ReadOnlyReplica(format!(
                "writes rejected: role={} leader={a}",
                self.role().as_str()
            )),
            None => {
                Error::ReadOnlyReplica(format!("writes rejected: role={}", self.role().as_str()))
            }
        }
    }

    // --- Mutations -----------------------------------------------------
    pub fn set_role(&self, role: Role) -> Result<()> {
        {
            let mut g = self.lock_inner();
            g.role = role;
            self.persist_locked(&g)?;
        }
        self.changed.notify_all();
        Ok(())
    }
    pub fn set_term(&self, term: u64) -> Result<()> {
        let mut changed = false;
        {
            let mut g = self.lock_inner();
            if term > g.term {
                g.term = term;
                changed = true;
                // Term changes are rare (promote / new leader term) and
                // must be durable; equal-term calls are pure no-ops and
                // used to fsync the state file on every applied record.
                self.persist_locked(&g)?;
            }
        }
        if changed {
            self.changed.notify_all();
        }
        Ok(())
    }
    pub fn bump_term(&self) -> Result<u64> {
        let t = {
            let mut g = self.lock_inner();
            g.term = g.term.saturating_add(1);
            let t = g.term;
            self.persist_locked(&g)?;
            t
        };
        self.changed.notify_all();
        Ok(t)
    }
    pub fn set_leader_addr(&self, addr: Option<String>) -> Result<()> {
        {
            let mut g = self.lock_inner();
            g.leader_addr = addr;
            self.persist_locked(&g)?;
        }
        Ok(())
    }
    pub fn set_node_id(&self, id: String) -> Result<()> {
        {
            let mut g = self.lock_inner();
            g.node_id = id;
            self.persist_locked(&g)?;
        }
        Ok(())
    }
    /// `applied_seq` as it may be persisted or compacted up to: below
    /// the earliest record of any open transaction (design §5.2), so a
    /// restart replays that transaction from the log.
    fn durable(g: &Inner) -> u64 {
        let mut d = if g.blocked_before_seq > 0 {
            g.applied_seq.min(g.blocked_before_seq - 1)
        } else {
            g.applied_seq
        };
        // #472/#478: the damaged-skip fence caps the persisted
        // applied seq below the first skipped record regardless of
        // tx-driven blocked-watermark movement.
        if g.damaged_skip_floor > 0 {
            d = d.min(g.damaged_skip_floor - 1);
        }
        d
    }

    /// See [`Self::durable`]. Use this, not [`Self::applied_seq`], to
    /// decide what the WAL may drop.
    pub fn durable_applied_seq(&self) -> u64 {
        Self::durable(&self.lock_inner())
    }

    /// The `applied_seq` last durably written to `.repl_state`
    /// (loaded value, then every successful `persist_locked`).
    /// This is the lower bound the startup tx scan resumes from
    /// (`applied_seq + 1` after a restart), so WAL retention and
    /// manual compaction must never delete records at or above
    /// `persisted_applied_seq() + 1` (issue #213).
    pub fn persisted_applied_seq(&self) -> u64 {
        self.persisted_applied_mirror
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The data-synced watermark (`synced_seq`) last durably
    /// written to `.repl_state` (issue #234). Records at or below
    /// it have their column writes fsynced; records above it may
    /// exist only in the OS page cache and MUST stay in the WAL.
    pub fn persisted_synced_seq(&self) -> u64 {
        self.persisted_synced_mirror
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The seal-synced watermark last durably written to
    /// `.repl_state` (see `persisted_seal_synced_mirror`).
    pub fn persisted_seal_synced_seq(&self) -> u64 {
        self.persisted_seal_synced_mirror
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// The largest `compact_before` argument WAL deletion may use
    /// right now (issue #234): the minimum of every floor that
    /// protects a record — persisted applied + 1 (#213 startup tx
    /// scan), persisted data-synced + 1 (power-loss: applied rows
    /// whose column writes were never fsynced), persisted
    /// seal-synced + 1 (unpublished seal/vacuum/close publishes a
    /// restart must still replay), the open-transaction blocked
    /// seq, and the lowest pending seal publish seq. Retention,
    /// manual `compact` and the Raft purge all clamp through
    /// here so no deletion path can outrun the data sync. Two
    /// #591 floors join them: the in-memory-engine pin (cap 1 —
    /// the WAL is that engine's only store) and, while continuous
    /// archiving is configured, the first sealed segment not yet
    /// completely archived (PITR must never gap).
    pub fn retention_floor_cap(&self) -> u64 {
        // #397 Step 2a remainder (§5.2 step 6): the data-sync and
        // seal-sync components also accept the startup-derived
        // manifest floor (certification proven by fsynced manifest
        // renames even where the synced watermarks lag — the
        // writer caps every manifest `lsn` below the lowest pending
        // seal publish, so `certified_floor >= a seal seq` proves
        // that publish landed and was certified). The
        // persisted-applied component still gates, and
        // `certified_floor` is reset by every wholesale tree
        // replacement, so this can only reach positions the current
        // tree's manifests prove reflected.
        let certified = self.lock_inner().certified_floor;
        let mut cap = self
            .persisted_applied_seq()
            .saturating_add(1)
            .min(self.persisted_synced_seq().max(certified).saturating_add(1))
            .min(
                self.persisted_seal_synced_seq()
                    .max(certified)
                    .saturating_add(1),
            );
        let blocked = self.blocked_before_seq();
        if blocked > 0 {
            cap = cap.min(blocked);
        }
        // #472/#478: retention must never purge at/past the first
        // record skipped for a damaged partition (it stays in the
        // WAL until the partition is restored/healed and replays).
        let fence = self.lock_inner().damaged_skip_floor;
        if fence > 0 {
            cap = cap.min(fence);
        }
        if let Some(p) = self.lowest_pending_seal_seq() {
            cap = cap.min(p);
        }
        // #591: an in-memory engine's WAL is its only store and
        // every restart replays from seq 1, so manual-mode
        // retention must never purge (cap pinned at 1). Raft mode
        // ignores the pin: its purge is snapshot-driven and a
        // snapshot install resets the WAL wholesale.
        if self.lock_inner().mem_replay_from_first && !self.is_raft_mode() {
            cap = cap.min(1);
        }
        // #591: while continuous WAL archiving is configured, never
        // purge at or past the first sealed segment whose archived
        // copy is not yet complete — PITR replays from the archive
        // (`base_seq+1..=until`), and a segment purged before the
        // archiver copied it would leave a gap the restore can only
        // refuse. "Complete" is the archiver's own predicate: the
        // archived file's length equals the segment's valid length
        // (`segment_infos` file_len). The active segment counts
        // too (its archive copy lags its growth); it is never
        // unlinked regardless, and capping at its first seq still
        // frees every archived sealed segment before it. Every
        // deletion path that clamps through here (retention sweep,
        // admin compact, Raft purge) inherits the floor.
        if let Some(archive_dir) = &self.config.wal_archive_dir {
            if let Some(wal) = self.wal() {
                for (first, _last, len) in wal.segment_infos() {
                    let archived = std::fs::metadata(archive_dir.join(format!("{first:020}.seg")))
                        .ok()
                        .map(|m| m.len());
                    if archived != Some(len) {
                        cap = cap.min(first);
                    }
                }
            }
        }
        cap
    }

    /// Mark this state as backing an in-memory engine (#591): its
    /// WAL is the only store and restarts replay from seq 1, so
    /// manual-mode retention must never purge (see
    /// `retention_floor_cap` and `apply_retention`). Called by the
    /// engine's mem-engine init branch.
    pub(crate) fn note_mem_replay_from_first(&self) {
        self.lock_inner().mem_replay_from_first = true;
    }

    /// Sync the data tree and certify records up to `upto` as
    /// data-synced (issue #234): verify-before-certify every
    /// recorded manifest/sidecar prefix under the hot root and
    /// every registered tier root (#399 — on mismatch nothing is
    /// certified and `false` is returned), sync the whole tree, then
    /// `mark_synced_to(upto)`, which persists the advanced
    /// watermarks. Records applied after `upto` stay uncertified
    /// even though their bytes may ride the same sync. Returns
    /// `false` (watermarks unchanged, callers must keep clamping
    /// to the old floor) when any step fails. An empty root has
    /// no tree to sync; certification is then memory-only, as
    /// everywhere else in this type.
    pub(crate) fn sync_and_mark_synced_to(&self, upto: u64) -> bool {
        self.sync_and_mark_synced_to_inner(upto, true)
    }

    /// [`Self::sync_and_mark_synced_to`] WITHOUT refreshing the
    /// `.checksums` sidecars, for the Raft purge path (#234): a
    /// purge runs only on the node that took the snapshot, and
    /// creating sidecar files there that the snapshot (taken
    /// before) does not carry would permanently diverge this
    /// node's tree from snapshot-installed followers (Raft trees
    /// are byte-identical by construction; `raft_cluster`'s
    /// byte-compare caught exactly this). Skipping the refresh
    /// is recovery-safe: an absent sidecar verifies clean and a
    /// stale sidecar describes a checkpointed prefix that
    /// appends never rewrite, so it still verifies as
    /// prefix-only (partition.rs F3 gate); the synced watermark
    /// — not the sidecar — is what replay trusts. #439: the
    /// verify-before-certify gate still applies here (it writes
    /// nothing, so byte-identity is preserved); only the refresh
    /// (writes) is skipped.
    pub(crate) fn sync_tree_and_mark_synced_to(&self, upto: u64) -> bool {
        self.sync_and_mark_synced_to_inner(upto, false)
    }

    /// Verify-before-certify core (#399/#439): every partition under
    /// the hot root and every registered tier root must still
    /// reproduce the prefix CRCs its manifest and/or `.checksums`
    /// sidecar recorded. Writes nothing. This is the verification
    /// core for the `synced_seq` advancements that hold no engine
    /// write lock: `verify_and_mark_synced_to` (retention/purge/
    /// throttled — whole-tree scope) and
    /// `verify_and_mark_synced_to_focus` (post-vacuum — focus
    /// partition only, #449). The synchronous `checkpoint_applied`
    /// instead verifies exactly the dirty set it (re)certifies via
    /// its Strict scoped certify-all pass (main's protocol, hot and
    /// tier roots alike); partitions it does not (re)certify keep
    /// their previous manifest/sidecar certification untouched —
    /// the floor advance publishes no new per-partition record for
    /// them (see the `#449` note at `mark_synced` there).
    fn checkpoint_roots(&self) -> Vec<PathBuf> {
        let mut roots: Vec<PathBuf> = Vec::new();
        if !self.root.as_os_str().is_empty() {
            roots.push(self.root.clone());
        }
        roots.extend(self.sync_roots_list());
        roots
    }

    pub(crate) fn verify_checkpoint_prefixes(&self) -> Result<()> {
        let roots = self.checkpoint_roots();
        // #449: no stamp trust anywhere in this gate — every
        // covered partition's recorded prefixes are CRC-checked
        // (an mmap write on tmpfs changes bytes without changing
        // inode stamps; that falsified the #443 trust basis).
        // Scope, not trust, bounds the cost: callers that only
        // (re)certify one partition use the focus entry point.
        // #446: the walk reads files by path off-lock, so each
        // captured partition is tier-pinned for its whole verify
        // (registry registered by `refresh_sync_roots`); a MOVE
        // finalizing mid-pass defers its source deletion instead
        // of ENOENT-ing the reads into a refusal.
        let reg = self.tier_registry();
        crate::manifest_writer::verify_recorded_prefixes(
            &roots,
            reg.as_ref(),
            self.wal_dir().is_dir(),
        )
        .map(|_| ())
    }

    /// The whole-tree verify-then-certify entry point for paths
    /// that hold no engine write lock (#439): verify every recorded
    /// prefix under the hot + tier roots by CRC (#449 — no stamp
    /// trust), sync those trees, then `mark_synced_to(upto)`. Any
    /// failure returns `false` with watermarks unchanged. Callers:
    /// retention sync (`sync_and_mark_synced_to_inner`, both refresh
    /// modes — the verify writes nothing, so the Raft purge path's
    /// byte-identical-tree argument is preserved) and the detached
    /// throttled checkpoint. These paths certify the synced floor
    /// over records touching any partition, so their covered set
    /// is the whole tree; the cost is background (retention/
    /// throttle cadence), never a synchronous DELETE/ALTER/VACUUM
    /// statement.
    pub(crate) fn verify_and_mark_synced_to(&self, upto: u64) -> bool {
        if self.verify_checkpoint_prefixes().is_err() {
            return false;
        }
        self.sync_and_mark_after_verify(upto)
    }

    /// Focus-scoped verify-then-certify for the post-vacuum
    /// checkpoint (#449): the vacuum publish (re)certified exactly
    /// one partition — its focus — so verify-before-certify covers
    /// exactly that partition: CRC-check its recorded manifest/
    /// sidecar prefixes (hot or tier root alike), then sync the
    /// trees and `mark_synced_to(upto)`. Every other partition
    /// keeps its previous certification untouched (this call writes
    /// no manifest/sidecar for any partition) and is not reread —
    /// the floor advance certifies no new per-partition record for
    /// them. Verifying the focus by CRC (never by stamping it
    /// first, the #449 hole) is what refuses a focus byte flipped
    /// after the publish on any filesystem, mmap included.
    pub(crate) fn verify_and_mark_synced_to_focus(&self, upto: u64, focus: &Path) -> bool {
        let reg = self.tier_registry();
        if crate::manifest_writer::verify_partition_prefixes(
            focus,
            reg.as_ref(),
            self.wal_dir().is_dir(),
        )
        .is_err()
        {
            return false;
        }
        self.sync_and_mark_after_verify(upto)
    }

    /// Sync-then-mark tail shared by the verify entry points above:
    /// fsync the hot root and every registered tier root, then
    /// advance the synced floor to `upto`. Any failure certifies
    /// nothing (watermarks unchanged).
    fn sync_and_mark_after_verify(&self, upto: u64) -> bool {
        if !self.root.as_os_str().is_empty() && super::apply::sync_filesystem(&self.root).is_err() {
            return false;
        }
        // #392 S5: tier-resident column files live OUTSIDE `root`;
        // certifying `synced_seq` without fsyncing their trees would
        // claim durability the bytes never got. A failed extra sync
        // certifies nothing (watermarks unchanged, as for the root).
        if self.sync_extra_roots().is_err() {
            return false;
        }
        self.mark_synced_to(upto).is_ok()
    }

    fn sync_and_mark_synced_to_inner(&self, upto: u64, refresh_sidecars: bool) -> bool {
        // #439: both modes verify before certifying. The historical
        // refresh distinction gated *writes* (sidecar refresh, then
        // a no-op manifest certify since 1b); verification writes
        // nothing, so the purge path (`refresh_sidecars = false`)
        // verifies without creating sidecars/manifests its snapshot
        // does not carry. Kept as a parameter for caller clarity.
        let _ = refresh_sidecars;
        self.verify_and_mark_synced_to(upto)
    }

    /// Register the extra roots (tier trees) every checkpoint must
    /// fsync before certifying `synced_seq` (#392 S5). Duplicates and
    /// the engine root itself are dropped. Called by the engine from
    /// its tier registry at checkpoint/heal entry points, so the set
    /// tracks tier (de)configuration without a callback into this
    /// type.
    /// Register the engine's tier registry for #446 pins in the
    /// off-lock verify passes (#399): `verify_checkpoint_prefixes`
    /// and the post-vacuum focus verify pin each captured
    /// `(date, tier)` location before reading its files by path.
    pub(crate) fn set_tier_registry(&self, reg: Option<Arc<crate::tiering::TierRegistry>>) {
        *self
            .tier_registry
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = reg;
    }

    pub(crate) fn tier_registry(&self) -> Option<Arc<crate::tiering::TierRegistry>> {
        self.tier_registry
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    pub(crate) fn set_sync_roots(&self, roots: Vec<PathBuf>) {
        let mut deduped: Vec<PathBuf> = Vec::new();
        for r in roots {
            if r.as_os_str().is_empty() || r == self.root || deduped.contains(&r) {
                continue;
            }
            deduped.push(r);
        }
        *self
            .sync_roots
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = deduped;
    }

    /// Fsync every registered extra (tier) root. An error — including
    /// a registered root that has vanished — fails the checkpoint:
    /// certifying without it would repeat the #392 S5 gap. No roots
    /// registered is an immediate `Ok` (the common case).
    pub(crate) fn sync_extra_roots(&self) -> Result<()> {
        let roots = self
            .sync_roots
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        for r in &roots {
            super::apply::sync_filesystem(r)?;
        }
        Ok(())
    }

    /// The registered extra (tier) roots, for the manifest checkpoint
    /// writer's partition walk (#397 Step 1b, #392 S5): certification
    /// covers exactly the trees the checkpoint fsyncs.
    pub(crate) fn sync_roots_list(&self) -> Vec<PathBuf> {
        self.sync_roots
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Certification ceiling from pending seal publishes: records at
    /// or after the lowest pending seal seq must not be certified by
    /// a manifest (their publish has not landed), mirroring the
    /// `seal_synced_seq` clamp in `mark_synced_to`.
    pub(crate) fn pending_seal_cap(&self) -> Option<u64> {
        self.lowest_pending_seal_seq().map(|s| s.saturating_sub(1))
    }

    /// Whether a `replay_wal` loop is applying records on this state
    /// (see the `replay_in_progress` field; #397 rule 6).
    pub(crate) fn replay_in_progress(&self) -> bool {
        self.replay_in_progress
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Mark replay as in progress until the returned guard drops
    /// (#397 Step 1b): checkpoints certify no manifests while set.
    pub(crate) fn begin_replay(self: &Arc<Self>) -> ReplayGuard {
        self.replay_in_progress
            .store(true, std::sync::atomic::Ordering::Relaxed);
        ReplayGuard {
            state: Arc::clone(self),
        }
    }

    /// Record approximate column bytes landed by an insert record
    /// (#397 Step 1b byte-bound checkpoint trigger).
    pub(crate) fn record_checkpoint_dirty_bytes(&self, bytes: u64) {
        self.checkpoint_dirty_bytes
            .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
    }

    /// [`Self::sync_and_mark_synced_to`] up to the currently
    /// applied seq, for retention sweeps that are blocked by the
    /// data-sync floor: one whole-tree sync per sweep (throttled
    /// to 1/s on the write path by `maybe_apply_retention`) keeps
    /// the WAL bounded by the retention budget plus roughly one
    /// sweep interval of writes, instead of freezing deletion at
    /// the last periodic checkpoint.
    pub(crate) fn sync_data_for_retention(&self) -> bool {
        let upto = self.applied_seq_now();
        self.sync_and_mark_synced_to(upto)
    }

    /// Current blocked watermark (`0` = no open transaction; see
    /// the `Inner::blocked_before_seq` field docs).
    pub fn blocked_before_seq(&self) -> u64 {
        self.lock_inner().blocked_before_seq
    }

    /// Set the blocked watermark from the apply layer's tx
    /// registry (earliest still-open tx first seq, or `0`). Called
    /// by TX apply/recovery paths whenever the open-tx set changes.
    pub fn set_blocked_before(&self, seq: u64) {
        {
            let mut g = self.lock_inner();
            g.blocked_before_seq = seq;
        }
        self.changed.notify_all();
    }

    /// Set/clear the #472 damaged-skip fence (`0` clears): the
    /// first WAL seq skipped for a damaged partition. Consulted by
    /// `durable()`, `mark_synced_to()` and `retention_floor_cap()`
    /// — the watermark/purge choke points — and by nothing on the
    /// per-record apply/read hot paths. In memory only; the engine
    /// re-applies it from its durable marker at boot and clears it
    /// after a healed replay.
    pub(crate) fn set_damaged_skip_floor(&self, seq: u64) {
        self.lock_inner().damaged_skip_floor = seq;
    }

    /// Current #472 damaged-skip fence (`0` = none).
    pub fn damaged_skip_floor(&self) -> u64 {
        self.lock_inner().damaged_skip_floor
    }

    /// Rewind `applied_seq` in memory only (never upwards, never
    /// persisted). Used by Raft startup (`applied_state`, #400):
    /// the persisted pair can claim `applied_seq` above the
    /// data-synced watermark — role/term/leader persists carry no
    /// data sync — and entries in that window may have lost their
    /// column tail to a power loss. Reporting only the synced
    /// watermark means rewind the in-memory value to match, so
    /// every later reader (snapshot manifest seq, heal floors,
    /// durable-applied) sees the same proven position; the SM
    /// re-apply of the committed entries above it raises it back.
    /// The persisted file is left alone: the clamp recomputes
    /// identically on the next startup, and persisting here would
    /// needlessly move the retention floor.
    pub(crate) fn rewind_applied_in_memory(&self, seq: u64) {
        let current = {
            let mut g = self.lock_inner();
            if seq < g.applied_seq {
                g.applied_seq = seq;
            }
            g.applied_seq
        };
        self.applied_mirror
            .store(current, std::sync::atomic::Ordering::Relaxed);
        self.changed.notify_all();
        self.turn_changed.notify_all();
    }

    /// Advance `applied_seq` in memory only. The persisted value is
    /// written lazily (role/term changes, snapshot install, replay
    /// completion, explicit [`Self::persist_state`]): the WAL is the
    /// authoritative record and replay is positional/idempotent, so
    /// crash recovery never depends on a per-record state fsync.
    /// (Phase 5a fsynced + renamed `.repl_state` up to three times per
    /// applied record, which dominated single-statement latency.)
    pub fn set_applied(&self, seq: u64) -> Result<()> {
        {
            let mut g = self.lock_inner();
            if seq > g.applied_seq {
                g.applied_seq = seq;
                // The manual-WAL server (standalone included) applies
                // through here, never through `note_write`: without
                // this the watchdog reports the process uptime as
                // "no apply progress" (#382).
                crate::rt_watchdog::note_progress();
            }
        }
        self.applied_mirror
            .fetch_max(seq, std::sync::atomic::Ordering::Relaxed);
        self.changed.notify_all();
        self.turn_changed.notify_all();
        Ok(())
    }

    /// Advance applied + last-write seqs together, in memory only.
    pub fn set_applied_and_last_write(&self, seq: u64) -> Result<()> {
        {
            let mut g = self.lock_inner();
            if seq > g.applied_seq {
                g.applied_seq = seq;
                crate::rt_watchdog::note_progress();
            }
            if seq > g.last_write_seq {
                g.last_write_seq = seq;
            }
        }
        self.applied_mirror
            .fetch_max(seq, std::sync::atomic::Ordering::Relaxed);
        self.changed.notify_all();
        self.turn_changed.notify_all();
        Ok(())
    }

    /// Force `applied_seq` to `seq` (including downwards) and fsync
    /// the persisted state. Used only by Raft damaged-log recovery,
    /// where local state is discarded wholesale and the persisted
    /// watermark must not keep claiming entries the log no longer
    /// has; the node then re-syncs from the leader's snapshot.
    /// Also clears the blocked watermark: the log it referred to is
    /// gone, and the engine-side tx registry is reset on the same
    /// wholesale-restart paths (snapshot swap / process restart).
    pub fn force_set_applied_persisted(&self, seq: u64) -> Result<()> {
        {
            let mut g = self.lock_inner();
            g.applied_seq = seq;
            g.blocked_before_seq = 0;
            g.synced_seq = 0;
            g.replay_floor = 0;
            g.seal_synced_seq = 0;
            g.seal_replay_floor = 0;
            g.applied_replay_floor = 0;
            g.certified_floor = 0;
            g.pending_seal_seqs.clear();
            g.settled_txs.clear();
            g.name_epoch.clear();
            g.needs_snapshot_seq = 0;
            g.needs_snapshot_reason = None;
            // Wholesale discard: positional pipeline counters and the
            // submitted-seq high-water named the discarded log.
            g.pipeline_entries.clear();
            g.pipeline_last_submitted_seq = 0;
            // Wholesale discard: acked seqs named the discarded log;
            // a stale cross-history floor would block legitimate
            // promotion of the resynced node until its new log grew
            // past a dead history's seqs.
            g.acked_floor = g.acked_floor.min(seq);
            g.acked_floor_persisted = g.acked_floor;
            g.snap_base_seq = 0;
            g.snap_base_term = 0;
            g.snap_base_crc = None;
            self.persist_locked(&g)?;
        }
        self.applied_mirror
            .fetch_max(seq, std::sync::atomic::Ordering::Relaxed);
        self.changed.notify_all();
        Ok(())
    }

    /// Startup recovery rewind: the on-disk state of a table generation
    /// is damaged (e.g. an interrupted DROP left a half-deleted
    /// partition), so replay must restart from the record before the
    /// generation's CREATE and rebuild it from the WAL. Lowers
    /// `applied_seq` and every replay/sync watermark to `seq` and
    /// persists the state synchronously. Preserves the durable name
    /// epochs (the replay needs them to recognise generations),
    /// `acked_floor`, term/role/node identity and `last_write_seq`
    /// (acknowledged writes are not forgotten — they are replayed from
    /// the WAL). Clears per-process replay state (open-tx settlement,
    /// pending publishes, positional pipeline counters).
    pub(crate) fn rewind_applied_for_recovery(&self, seq: u64) -> Result<()> {
        {
            let mut g = self.lock_inner();
            g.applied_seq = seq;
            g.synced_seq = seq;
            g.replay_floor = seq;
            g.seal_synced_seq = seq;
            g.seal_replay_floor = seq;
            g.applied_replay_floor = seq;
            g.certified_floor = 0;
            g.blocked_before_seq = 0;
            g.pending_seal_seqs.clear();
            g.settled_txs.clear();
            g.pipeline_entries.clear();
            g.pipeline_last_submitted_seq = g.pipeline_last_submitted_seq.min(seq);
            self.persist_locked(&g)?;
        }
        self.applied_mirror
            .store(seq, std::sync::atomic::Ordering::Relaxed);
        self.changed.notify_all();
        self.turn_changed.notify_all();
        Ok(())
    }

    /// Force `applied_seq` to the snapshot base `seq` (including
    /// DOWNWARDS) and fsync the persisted state, for snapshot
    /// install. Installing a snapshot older than this node's
    /// previously applied seq (a duplicate or cached/stale snapshot
    /// delivery) replaces the whole tree and resets the WAL to
    /// `seq`, so the watermark must rest at exactly `seq`: the
    /// monotonic [`Self::set_applied_persisted`] would keep the old
    /// higher value, persisting a claim that records
    /// `seq+1..=old` are applied when the installed tree lacks them
    /// — after a restart, replay starts past the WAL end and those
    /// records are never re-sent, wedging the follower at the
    /// snapshot count forever. Unlike
    /// [`Self::force_set_applied_persisted`] this PRESERVES any
    /// layout fence (`needs_snapshot_seq`): the install path clears
    /// the fence afterwards iff the snapshot is at/past the
    /// offending record, and a pre-fence snapshot must leave the
    /// fence (and the ask for a newer snapshot) in place.
    pub(crate) fn force_set_applied_for_snapshot_install(&self, seq: u64) -> Result<()> {
        {
            let mut g = self.lock_inner();
            g.applied_seq = seq;
            g.blocked_before_seq = 0;
            // Keep the mark_synced_to invariant locally: the install
            // path zeroes synced via `forget_synced` before this call,
            // but never let a wholesale applied reset persist a
            // synced watermark above it.
            g.synced_seq = g.synced_seq.min(seq);
            g.certified_floor = 0;
            self.persist_locked(&g)?;
        }
        self.applied_mirror
            .fetch_max(seq, std::sync::atomic::Ordering::Relaxed);
        self.changed.notify_all();
        Ok(())
    }

    /// Advance `applied_seq` and fsync the persisted state. Used by
    /// snapshot install, where the snapshot seq becomes the new base
    /// and a stale persisted value would misdirect replay.
    pub fn set_applied_persisted(&self, seq: u64) -> Result<()> {
        {
            let mut g = self.lock_inner();
            if seq > g.applied_seq {
                g.applied_seq = seq;
            }
            // Same cross-history clamp as the wholesale discard: a
            // snapshot install replaces the tree (and log prefix) at
            // `seq`; acks above `seq` belonged to the replaced
            // history and must not keep this node's floor — and
            // thus the operator's promotion gate — pinned above its
            // new applied seq.
            g.acked_floor = g.acked_floor.min(seq);
            g.acked_floor_persisted = g.acked_floor;
            self.persist_locked(&g)?;
        }
        self.applied_mirror
            .fetch_max(seq, std::sync::atomic::Ordering::Relaxed);
        self.changed.notify_all();
        Ok(())
    }

    /// Record that everything applied so far is on disk. The caller
    /// has synced the data directory and holds the repl write lock.
    ///
    /// The data watermark (`synced_seq`) jumps straight to
    /// `applied_seq`: its job is to keep pre-vacuum appends from
    /// replaying into a compacted tree. The seal watermark
    /// (`seal_synced_seq`) is clamped below the lowest
    /// still-unpublished seal/vacuum/close record (see
    /// `note_seal_pending`): a checkpoint must never certify a
    /// queued background publish as done, or a crash loses that
    /// publish's log record forever. When nothing is pending the
    /// seal watermark follows the data watermark. (#498 round 2:
    /// the data watermark legitimately covers unpublished seal
    /// records — manual replay judges those against the seal
    /// floor — so the Raft re-delivery bound in `applied_state`
    /// clamps by the seal watermark instead; see
    /// `RaftSM::applied_state`.)
    // #613: production certification goes through
    // `mark_synced_to(barrier)` (sampled before the sync walk);
    // the uncapped shorthand remains for tests.
    #[allow(dead_code)]
    pub(crate) fn mark_synced(&self) -> Result<()> {
        self.mark_synced_to(u64::MAX)
    }

    /// The highest applied sequence right now. A caller that syncs
    /// WITHOUT holding the repl write lock must sample this BEFORE the
    /// sync and pass it to [`ReplState::mark_synced_to`]: records applied
    /// while the sync ran are not certified by it.
    pub(crate) fn applied_seq_now(&self) -> u64 {
        self.lock_inner().applied_seq
    }

    /// `(synced_seq, applied_seq, replay_floor)` snapshot for tests
    /// (#412 floor checks): after a blocked-window restart the pair
    /// may hold `synced > applied` up to the replay floor; this call
    /// must never advance synced past applied by itself.
    #[cfg(test)]
    pub(crate) fn synced_applied_floors(&self) -> (u64, u64, u64) {
        let g = self.lock_inner();
        (g.synced_seq, g.applied_seq, g.replay_floor)
    }

    /// Like [`ReplState::mark_synced`] but certifies at most `upto`.
    ///
    /// Invariant (#371/#392 round 4): `synced_seq` never exceeds the
    /// in-memory `applied_seq`. This is the ONLY advance path (the
    /// `max` below is capped by `applied`, and `synced_seq` is reset
    /// to 0 by every wholesale log/tree replacement —
    /// `forget_synced`, `force_set_applied_persisted`,
    /// `rewind_applied_for_recovery` sets it to the rewound applied
    /// value). In Raft mode the in-memory applied seq only advances
    /// on SM-delivered committed entries (`set_applied*` from the
    /// Raft apply path) or at snapshot install (which zeroes synced
    /// first, then sets applied to the snapshot's committed seq);
    /// manual-mode local applies never feed a Raft heal (mode
    /// discipline refuses a Raft open on a manual data dir). So a
    /// persisted `synced_seq` never names an entry this node has not
    /// applied from the committed log — the property the startup
    /// heal floor (`heal_excess_rows_beyond_log`) relies on when it
    /// raises its floor to `persisted_synced_seq()`. The
    /// `debug_assert` below guards future edits to that property;
    /// experiment B (instrumented suites, round 4) found no
    /// execution where persisted synced exceeded the highest
    /// SM-committed seq. `#412:` the one legitimate excess is the
    /// LOADED floor itself — persisted applied capped at
    /// `durable(g)` under an open tx while synced ran ahead — so
    /// the assert bound is `max(applied, replay_floor)`; capping
    /// either at persist or at load broke the restart replay/heal
    /// floors (gate-r1 `restart_standalone` / `raft_diverge_362`).
    pub(crate) fn mark_synced_to(&self, upto: u64) -> Result<()> {
        let mut g = self.lock_inner();
        // #472/#478: never certify synced past the damaged-skip
        // fence — the skipped record must stay above the replay
        // floor (and in the WAL) until it replays after a restore.
        let applied = if g.damaged_skip_floor > 0 {
            g.applied_seq.min(upto).min(g.damaged_skip_floor - 1)
        } else {
            g.applied_seq.min(upto)
        };
        g.synced_seq = g.synced_seq.max(applied);
        // #412: the loaded pair may legitimately hold
        // `synced_seq > applied_seq` (persisted applied capped at
        // `durable(g)` below an open tx while synced ran to
        // in-memory applied; the loaded synced IS the replay/heal
        // floor and must survive until applied catches up). The
        // invariant is therefore floor-tolerant: synced may exceed
        // applied only up to the process-start replay floor, never
        // by virtue of this call advancing it past applied.
        debug_assert!(
            g.synced_seq <= g.applied_seq.max(g.replay_floor),
            "synced_seq {} must never exceed max(applied {}, replay_floor {})",
            g.synced_seq,
            g.applied_seq,
            g.replay_floor
        );
        let ceiling = g
            .pending_seal_seqs
            .iter()
            .next()
            .map_or(applied, |(s, _)| s.saturating_sub(1));
        let target = ceiling.min(g.synced_seq);
        if target > g.seal_synced_seq {
            g.seal_synced_seq = target;
        }
        self.persist_locked(&g)
    }

    /// Register ONE seal/vacuum/close job whose physical publish
    /// has not landed yet (#492: counted per job, not per seq — a
    /// multi-date `Batch` record registers once per sibling job and
    /// the clamp releases only when every sibling published).
    /// `seq == 0` (standalone schedules) is ignored.
    pub(crate) fn note_seal_pending(&self, seq: u64) {
        if seq == 0 {
            return;
        }
        *self.lock_inner().pending_seal_seqs.entry(seq).or_insert(0) += 1;
    }

    /// Ensure `seq` is clamped without adding a count (#492): for
    /// a job that ALREADY registered (the latched-failure path in
    /// `bg_latch`, whose own registration is what must stay held).
    /// Re-adds the seq only if no sibling registration remains.
    pub(crate) fn ensure_seal_pending(&self, seq: u64) {
        if seq == 0 {
            return;
        }
        self.lock_inner().pending_seal_seqs.entry(seq).or_insert(1);
    }

    /// One previously registered job's publish landed (or settled
    /// as a deterministic no-op): decrement the record's sibling
    /// count; the seal watermark may advance past the seq only
    /// when the count reaches zero (the last sibling published,
    /// #492). Unmatched releases (duplicate settles) saturate at
    /// zero and never affect other seqs.
    pub(crate) fn note_seal_published(&self, seq: u64) {
        if seq == 0 {
            return;
        }
        let mut g = self.lock_inner();
        let remove_entry = if let Some(count) = g.pending_seal_seqs.get_mut(&seq) {
            *count = count.saturating_sub(1);
            *count == 0
        } else {
            false
        };
        if remove_entry {
            g.pending_seal_seqs.remove(&seq);
        }
    }

    /// Lowest seal/vacuum/close record whose publish has not
    /// landed yet (`None` = nothing pending). Retention must
    /// never purge at or past this seq: after a restart the
    /// publish is replayed from the log, and a purged record
    /// loses it forever. NOTE this pending floor is part of, but
    /// no longer the whole of, the seal constraint: `seal_synced_seq`
    /// only advances at checkpoints, so on a plain-INSERT workload
    /// it sits at its initial value while nothing is pending and
    /// clamping retention to it alone froze WAL compaction
    /// entirely (the pre-#234 behaviour this in-memory floor
    /// worked around). #234 therefore also clamps to the persisted
    /// seal watermark in `retention_floor_cap`, and retention
    /// unfreezes itself by syncing the data tree when that floor
    /// binds (`sync_data_for_retention` advances both watermarks
    /// whenever nothing is pending).
    pub(crate) fn lowest_pending_seal_seq(&self) -> Option<u64> {
        self.lock_inner()
            .pending_seal_seqs
            .iter()
            .next()
            .map(|(seq, _)| *seq)
    }

    /// The data directory or the log was replaced: nothing is known
    /// about what is on disk at any log position.
    pub(crate) fn forget_synced(&self) {
        let mut g = self.lock_inner();
        g.synced_seq = 0;
        g.replay_floor = 0;
        g.seal_synced_seq = 0;
        g.seal_replay_floor = 0;
        g.applied_replay_floor = 0;
        // The discarded tree's manifests prove nothing about the
        // replacement tree (same reset as `synced_seq` above).
        g.certified_floor = 0;
        g.pending_seal_seqs.clear();
        g.settled_txs.clear();
        g.name_epoch.clear();
        // The log/tree behind the positional pipeline counters was
        // replaced: their `start_row`s and the submitted-seq
        // high-water name the old epoch and must never seed or gate
        // a barrier in the new one.
        g.pipeline_entries.clear();
        g.pipeline_last_submitted_seq = 0;
        // The snapshot base the old tree was installed from no longer
        // describes the replacement tree; install re-sets it.
        g.snap_base_seq = 0;
        g.snap_base_term = 0;
        g.snap_base_crc = None;
        drop(g);
        // The replacement tree/log has no certified data sync at
        // any position: retention must clamp to 1 until the next
        // checkpoint/sync certifies the new epoch (#234). The
        // persisted file still holds the old watermarks until the
        // install path persists again, but the in-memory mirrors
        // are what retention reads, and they must not keep
        // claiming the discarded tree's sync.
        self.persisted_synced_mirror
            .store(0, std::sync::atomic::Ordering::Relaxed);
        self.persisted_seal_synced_mirror
            .store(0, std::sync::atomic::Ordering::Relaxed);
        // The discarded tree's checkpoint stamps describe files
        // that no longer exist (or new files reusing old paths):
        // drop them so the next checkpoint certifies the new
        // tree from scratch instead of trusting stale stamps
        // (#332 round 5).
        match self.checkpoint_stamps.lock() {
            Ok(mut m) => m.clear(),
            Err(p) => p.into_inner().clear(),
        }
    }

    /// Up to which record the data was already on disk at startup.
    pub(crate) fn replay_floor(&self) -> u64 {
        self.lock_inner().replay_floor
    }

    /// Seal/vacuum/close records up to here published before this
    /// process started; replay re-applies those above this floor
    /// even when the data watermark already covers them.
    pub(crate) fn seal_replay_floor(&self) -> u64 {
        self.lock_inner().seal_replay_floor
    }

    /// Positional/tx records at/below here already published
    /// before this process started (persisted applied at load).
    pub(crate) fn applied_replay_floor(&self) -> u64 {
        self.lock_inner().applied_replay_floor
    }

    /// Startup-derived manifest floor (#397 Step 2a remainder):
    /// every record at or below here is reflected in every live
    /// partition manifest (min-lsn bound, conservative vs the
    /// §5.2 scan definition). `0` until `load_replay_scope` (or the
    /// startup heal) computes it on this process.
    pub(crate) fn certified_floor(&self) -> u64 {
        self.lock_inner().certified_floor
    }

    /// Record a freshly computed derived floor. Monotonic within a
    /// process/tree epoch: manifests only advance, and a partition
    /// created after the floor contributes no pieces at or below it
    /// (the §5.2 scan definition), so a later recomputation that
    /// drags the min-lsn bound down never lowers proven ground.
    /// Wholesale replacements reset via `forget_synced` &amp; friends.
    pub(crate) fn set_certified_floor(&self, seq: u64) {
        let mut g = self.lock_inner();
        if seq > g.certified_floor {
            g.certified_floor = seq;
        }
    }

    /// The seq / table id of the last CREATE/DROP/RENAME for `name` on
    /// this node, or `None` if the node never saw that name. O(1) lookup.
    pub(crate) fn name_epoch(&self, name: &str) -> Option<(u64, u64)> {
        self.lock_inner().name_epoch.get(name).copied()
    }

    /// Test-only view of the durable generation map, used by integration
    /// tests to prove direct DDL paths record their epochs too.
    #[cfg(any(test, feature = "fault-inject"))]
    pub fn name_epoch_for_test(&self, name: &str) -> Option<(u64, u64)> {
        self.name_epoch(name)
    }

    /// Test-only: bring the in-memory applied watermark up to `seq` after
    /// a restart where the log was applied from a caller-supplied record
    /// slice (so there is no WAL for startup replay to advance it).
    #[cfg(any(test, feature = "fault-inject"))]
    pub fn set_applied_for_test(&self, seq: u64) -> Result<()> {
        self.set_applied(seq)
    }

    /// Whether this node has ever established a generation with `table_id`
    /// (advisory identity carried across renames).
    pub(crate) fn name_epoch_id_seen(&self, id: u64) -> bool {
        id != 0 && self.lock_inner().name_epoch.values().any(|(_, i)| *i == id)
    }

    /// Record that `name` was created (`id != 0`) or dropped/renamed-away
    /// (`id == 0`) at `seq`. In-memory only; the caller fsyncs the data
    /// change first and then persists the whole state (atomically with
    /// `synced_seq`).
    pub(crate) fn set_name_epoch(&self, name: &str, seq: u64, id: u64) {
        let mut g = self.lock_inner();
        let entry = g.name_epoch.entry(name.to_string()).or_insert((0, 0));
        // A replay of an older generation must never move the marker
        // backwards and un-stale later records; equal seq refreshes the
        // id (a retried schema change converges to the same generation).
        if seq >= entry.0 {
            *entry = (seq, id);
        }
    }

    /// Set what [`Self::is_on_disk`] skips. `floor` never exceeds the
    /// end of the log, so records written from now on always apply.
    /// `seal_floor` is the same bound for seal/vacuum/close records,
    /// whose publishes may lag the data watermark (see
    /// `seal_synced_seq`).
    pub(crate) fn set_replay_scope(
        &self,
        floor: u64,
        seal_floor: u64,
        applied_floor: u64,
        settled_txs: HashSet<u64>,
    ) {
        let mut g = self.lock_inner();
        g.replay_floor = floor;
        g.seal_replay_floor = seal_floor;
        g.applied_replay_floor = applied_floor;
        g.settled_txs = settled_txs;
    }

    /// Whether applying this record again would repeat work that is
    /// already on disk. Transactions still open at the floor are not:
    /// replaying them rebuilds the in-memory registry. Seal, vacuum
    /// and close records are judged against the (possibly lower)
    /// seal floor: their background publish may not have landed
    /// when the data watermark passed them, and skipping the record
    /// would lose the publish for good. Positional/tx records are
    /// judged against the persisted-applied floor (#397 Step 2a
    /// remainder): their strict publishes landed before that
    /// persist, and certification lag (`synced_seq` below them) must
    /// not make replay re-land an older pointer over a newer one.
    /// Everything else (appends) keeps the data floor.
    pub(crate) fn is_on_disk(&self, seq: u64, kind: &RecordKind) -> bool {
        let g = self.lock_inner();
        let floor = match kind {
            RecordKind::SealPartition { .. }
            | RecordKind::VacuumPartition { .. }
            | RecordKind::ClosePartition { .. } => g.seal_replay_floor,
            RecordKind::TxBegin { .. }
            | RecordKind::TxChunk { .. }
            | RecordKind::TxCommit { .. }
            | RecordKind::TxAbort { .. }
            | RecordKind::DeleteBegin { .. }
            | RecordKind::DeleteChunk { .. }
            | RecordKind::DeleteCommitMarker { .. }
            | RecordKind::DeleteAbort { .. }
            | RecordKind::DeleteCommit { .. }
            | RecordKind::UpdateCommit { .. }
            | RecordKind::TxDmlCommit(_) => g.applied_replay_floor,
            _ => g.replay_floor,
        };
        if seq > floor {
            return false;
        }
        match kind {
            RecordKind::TxBegin { txid, .. }
            | RecordKind::TxChunk { txid, .. }
            | RecordKind::TxCommit { txid, .. }
            | RecordKind::TxAbort { txid }
            | RecordKind::DeleteBegin { txid, .. }
            | RecordKind::DeleteChunk { txid, .. }
            | RecordKind::DeleteCommitMarker { txid, .. }
            | RecordKind::DeleteAbort { txid } => g.settled_txs.contains(txid),
            _ => true,
        }
    }

    pub(crate) fn set_serves_replicas(&self) {
        self.serves_replicas
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }

    pub(crate) fn serves_replicas(&self) -> bool {
        self.serves_replicas
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Claim exclusive persist ownership of this instance's root
    /// for one engine (#617): refused when another claim owns the
    /// root (including a live claim by this same `Arc` — a second
    /// replicated engine on one root is unsupported) or when this
    /// instance is stale (another instance wrote since it loaded,
    /// once the root was ever claimed). On success the instance's
    /// retired flag is cleared, so drop-then-reopen with the same
    /// `Arc` persists again. Taking the inner mutex first waits
    /// out any in-flight persist. Lock order: inner, then slot.
    pub(crate) fn claim_writer(self: &Arc<Self>) -> Result<WriterClaim> {
        if self.root.as_os_str().is_empty() {
            return Err(Error::Repl(
                "empty-root replication state cannot claim a writer slot".into(),
            ));
        }
        static CLAIM_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let mut g = self.lock_inner();
        let mut slots = root_write_slots().lock().unwrap_or_else(|p| p.into_inner());
        let slot = slots.entry(self.slot_key.clone()).or_default();
        if slot.owner_claim != 0 {
            return Err(Error::Repl(format!(
                "replication root {} already has a writer engine; refusing a \
                 second replicated engine on one root",
                self.root.display()
            )));
        }
        if slot.ever_claimed
            && self
                .seen_write_seq
                .load(std::sync::atomic::Ordering::Relaxed)
                != slot.write_seq
        {
            return Err(Error::Repl(format!(
                "replication state for {} is stale (another instance wrote \
                 since this one loaded); refusing writer claim",
                self.root.display()
            )));
        }
        let id = CLAIM_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        slot.owner_claim = id;
        slot.ever_claimed = true;
        g.claim_id = id;
        g.retired = false;
        self.seen_write_seq
            .store(slot.write_seq, std::sync::atomic::Ordering::Relaxed);
        drop(slots);
        drop(g);
        Ok(WriterClaim {
            id,
            state: Arc::clone(self),
        })
    }

    /// Release claim `id`: retire this instance (waiting out any
    /// in-flight persist via the inner mutex) and clear the slot
    /// owner — only when `id` is still the current claim, so a
    /// stale `WriterClaim` drop after `abandon` + re-claim by the
    /// same `Arc` cannot retire the live successor claim.
    pub(crate) fn release_claim(&self, id: u64) {
        if id == 0 {
            return;
        }
        {
            let mut g = self.lock_inner();
            if g.claim_id == id {
                g.claim_id = 0;
                g.retired = true;
            }
        }
        let mut slots = root_write_slots().lock().unwrap_or_else(|p| p.into_inner());
        let slot = slots.entry(self.slot_key.clone()).or_default();
        if slot.owner_claim == id {
            slot.owner_claim = 0;
        }
    }

    /// Fsync the current in-memory state to `.repl_state`.
    pub fn persist_state(&self) -> Result<()> {
        let g = self.lock_inner();
        self.persist_locked(&g)
    }

    pub fn note_write(&self, seq: u64) -> Result<()> {
        {
            let mut g = self.lock_inner();
            if seq > g.last_write_seq {
                g.last_write_seq = seq;
                crate::rt_watchdog::note_progress();
            }
        }
        self.changed.notify_all();
        Ok(())
    }
    pub fn fence(&self) -> Result<()> {
        self.set_role(Role::Fenced)
    }
    pub fn unfence(&self, role: Role) -> Result<()> {
        self.set_role(role)
    }

    /// Record that this node cannot apply record `seq` because the local
    /// physical layout does not match the layout the record's positions
    /// were computed under. Durable: a restart skips replay and asks the
    /// leader for a snapshot instead of wedging on the same record
    /// (design §8.4.5). Keep the highest offending seq: the fence only
    /// clears once a snapshot covers every record that could not apply.
    pub(crate) fn note_layout_fence(&self, seq: u64, reason: String) -> Result<()> {
        let mut g = self.lock_inner();
        if seq > g.needs_snapshot_seq {
            g.needs_snapshot_seq = seq;
            let flat = reason.replace(['\n', '\r'], " ");
            g.needs_snapshot_reason = Some(flat);
            self.persist_locked(&g)?;
        }
        Ok(())
    }

    /// Whether a snapshot resync is required before more records apply.
    pub fn needs_snapshot(&self) -> bool {
        self.lock_inner().needs_snapshot_seq > 0
    }

    /// The seq of the record that triggered the layout fence (0 = none).
    pub fn needs_snapshot_seq(&self) -> u64 {
        self.lock_inner().needs_snapshot_seq
    }

    /// Clear the fence once a snapshot at/after the offending record has
    /// been installed (the tree now carries the leader's exact layout and
    /// the record's effects). A snapshot taken before that seq leaves the
    /// fence in place — the follower keeps asking until it converges.
    pub(crate) fn clear_layout_fence(&self, through_seq: u64) -> Result<()> {
        let mut g = self.lock_inner();
        if g.needs_snapshot_seq > 0 && through_seq >= g.needs_snapshot_seq {
            g.needs_snapshot_seq = 0;
            g.needs_snapshot_reason = None;
            self.persist_locked(&g)?;
        }
        Ok(())
    }

    /// Wait until applied_seq >= seq or timeout. Returns whether reached.
    pub fn wait_for_seq(&self, seq: u64, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut g = self.lock_inner();
        loop {
            if g.applied_seq >= seq {
                return true;
            }
            let now = Instant::now();
            if now >= deadline {
                return g.applied_seq >= seq;
            }
            let remain = deadline - now;
            let (g2, _) = match self.changed.wait_timeout(g, remain) {
                Ok(x) => x,
                Err(p) => p.into_inner(),
            };
            g = g2;
        }
    }

    /// Wait until at least `n` replicas have acked >= seq.
    pub fn wait_for_replica_acks(&self, seq: u64, n: usize, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut g = self.lock_inner();
        loop {
            let count = g.replicas.values().filter(|r| r.acked_seq >= seq).count();
            if count >= n {
                return true;
            }
            let now = Instant::now();
            if now >= deadline {
                return count >= n;
            }
            let remain = deadline - now;
            let (g2, _) = match self.changed.wait_timeout(g, remain) {
                Ok(x) => x,
                Err(p) => p.into_inner(),
            };
            g = g2;
        }
    }

    /// Persist the cross-term acked floor opportunistically after
    /// it advanced: at most once per 100 ms (or per 4096 seqs of
    /// advance) per node, so a sudden kill loses at most ~100 ms of
    /// acked writes from the persisted floor instead of everything
    /// since the last unrelated checkpoint (plain-INSERT workloads
    /// checkpoint rarely — see `acked_floor_persisted`). Caller
    /// holds the inner lock and has just raised the floor.
    /// Best-effort: a failed persist leaves the in-memory floor
    /// exact (status/promote warnings read it) and retries on the
    /// next advance once the interval elapses.
    fn maybe_persist_acked_floor(&self, g: &mut Inner) {
        if g.acked_floor <= g.acked_floor_persisted {
            return;
        }
        let now = now_ms();
        let due = now.saturating_sub(g.acked_floor_persist_ms) >= 100
            || g.acked_floor - g.acked_floor_persisted >= 4096;
        if due && self.persist_locked(g).is_ok() {
            g.acked_floor_persisted = g.acked_floor;
            g.acked_floor_persist_ms = now;
        }
    }

    /// Record the identity of the snapshot base just installed:
    /// the creator's `(seq, term, record-at-seq CRC)` from the
    /// manifest. Persisted so the manual-failover overlap probe can
    /// verify a successor leader's record at the base seq after a
    /// restart (the WAL holds no record there — install reset it).
    pub(crate) fn set_snapshot_base(&self, seq: u64, term: u64, crc: Option<u32>) -> Result<()> {
        {
            let mut g = self.lock_inner();
            g.snap_base_seq = seq;
            g.snap_base_term = term;
            g.snap_base_crc = crc;
            self.persist_locked(&g)?;
        }
        self.changed.notify_all();
        Ok(())
    }

    /// The installed snapshot base identity, if any (see
    /// `set_snapshot_base`).
    pub(crate) fn snapshot_base(&self) -> Option<(u64, u64, Option<u32>)> {
        let g = self.lock_inner();
        if g.snap_base_seq > 0 {
            Some((g.snap_base_seq, g.snap_base_term, g.snap_base_crc))
        } else {
            None
        }
    }

    pub fn note_replica_ack(&self, node_id: &str, acked_seq: u64, term: u64) {
        {
            let mut g = self.lock_inner();
            let e = g
                .replicas
                .entry(node_id.to_string())
                .or_insert(ReplicaInfo {
                    node_id: node_id.to_string(),
                    acked_seq: 0,
                    term,
                    last_seen_ms: now_ms(),
                });
            if acked_seq > e.acked_seq {
                e.acked_seq = acked_seq;
            }
            e.term = term;
            e.last_seen_ms = now_ms();
            // Cross-term floor: a client may have been acked up to
            // this seq on our say-so; remember it across promotions
            // (the in-memory `replicas` map resets with the term).
            if acked_seq > g.acked_floor {
                g.acked_floor = acked_seq;
            }
            self.maybe_persist_acked_floor(&mut g);
        }
        self.changed.notify_all();
    }

    /// Record that this node (as follower) reported `seq` applied to
    /// its leader, so the leader could have acked client writes up
    /// to `seq`. Raises the persisted cross-term `acked_floor`
    /// (see the field doc); called on every follower ACK/heartbeat
    /// the manual follower loop sends.
    pub fn note_own_ack(&self, seq: u64) {
        let mut g = self.lock_inner();
        if seq > g.acked_floor {
            g.acked_floor = seq;
        }
        self.maybe_persist_acked_floor(&mut g);
    }

    /// The cross-term client-acked floor (see `acked_floor`): the
    /// highest seq an operator must treat as client-acked when
    /// choosing a promotion candidate after this node dies.
    pub fn client_acked_floor(&self) -> u64 {
        self.lock_inner().acked_floor
    }

    pub fn replica_acks(&self) -> Vec<ReplicaInfo> {
        self.lock_inner().replicas.values().cloned().collect()
    }

    pub fn min_replica_acked(&self) -> Option<u64> {
        let g = self.lock_inner();
        g.replicas.values().map(|r| r.acked_seq).min()
    }

    /// Highest acked seq any known replica has ever reported
    /// (`None` if no replica ever connected to this node). Used by
    /// manual promote to warn when a peer has proved it holds log
    /// records this node has not applied.
    pub fn max_replica_acked(&self) -> Option<u64> {
        let g = self.lock_inner();
        g.replicas.values().map(|r| r.acked_seq).max()
    }

    /// Fresh replicas (seen within `within_ms`).
    pub fn fresh_replica_count(&self, within_ms: u128) -> usize {
        let g = self.lock_inner();
        let now = now_ms();
        g.replicas
            .values()
            .filter(|r| now.saturating_sub(r.last_seen_ms) <= within_ms)
            .count()
    }

    // --- Manual-write pipeline (group commit) -------------------------
    //
    // Lock order: `pipeline_submit_lock` → engine `repl_write_lock` →
    // `snapshot_gate_read`. Pipelined INSERTs take the submit lock only
    // over reserve+append, then wait for their fsync and their apply
    // turn (on `changed`) holding NO lock; the apply itself runs under
    // `repl_write_lock` in WAL seq order. Serial writers take a
    // barrier ([`Self::pipeline_barrier_begin`]) before
    // `repl_write_lock`, draining every in-flight pipelined statement.

    /// Take the pipeline submit lock (blocking).
    pub fn pipeline_submit_lock(&self) -> parking_lot::MutexGuard<'_, ()> {
        self.pipeline_submit_lock.lock()
    }

    /// Try the pipeline submit lock for at most `timeout`.
    pub fn try_pipeline_submit_lock(
        &self,
        timeout: Duration,
    ) -> Option<parking_lot::MutexGuard<'_, ()>> {
        self.pipeline_submit_lock.try_lock_for(timeout)
    }

    /// Take an in-flight pipeline slot that reserves no rows, so barriers
    /// drain a record that appends nothing. Caller must hold the submit lock.
    pub(crate) fn pipeline_reserve_slot(&self) {
        self.lock_inner().pipeline_in_flight += 1;
    }

    /// Reserve positional `start_row`s for one pipelined statement.
    /// `specs` are `(table, date, rows)`; `seed` supplies a missing
    /// key's initial counter from the partition's physical row
    /// count and is invoked only the FIRST time a key is seen
    /// (never for a key an in-flight statement already reserved).
    /// Entries persist across statements (cleared by
    /// the barrier and by [`Self::pipeline_clear_if_idle`] whenever
    /// nothing is in flight — the inner-lock `in_flight == 0` check
    /// is authoritative, no submit lock needed): reseeding
    /// mid-flight would race
    /// a concurrent apply completing between the seed read (under
    /// the submit lock) and this call — the seed could lag the true
    /// count and hand out a duplicate `start_row`. A missing entry proves no
    /// in-flight statement touches the key (any toucher created the
    /// entry at its reserve), so the seed read under the submit
    /// lock is stable. Caller must hold the submit lock. Bumps the
    /// in-flight count by one (per statement).
    pub(crate) fn pipeline_reserve(
        &self,
        specs: &[(String, Date, u64)],
        seed: &dyn Fn(&str, Date) -> Result<u64>,
    ) -> Result<Vec<u64>> {
        let mut g = self.lock_inner();
        // Lazy seeding: a present entry means an in-flight statement
        // already reserved this key, so the seed (a physical-count
        // read the caller holds the submit lock across) is only
        // paid on a genuine miss — mid-flight statements on a busy
        // pipeline skip it entirely. Collect every missing seed
        // before inserting any, so a seed error leaves no partial
        // counter state behind.
        let mut seeds: Vec<((String, Date), u64)> = Vec::new();
        for (table, date, _) in specs {
            let key = (table.clone(), *date);
            if !g.pipeline_entries.contains_key(&key) && !seeds.iter().any(|(k, _)| k == &key) {
                seeds.push((key, seed(table, *date)?));
            }
        }
        for (key, value) in seeds {
            g.pipeline_entries.entry(key).or_insert(value);
        }
        let mut starts = Vec::with_capacity(specs.len());
        for (table, date, rows) in specs {
            let entry = g
                .pipeline_entries
                .get_mut(&(table.clone(), *date))
                .expect("pipeline_reserve: key seeded or present");
            starts.push(*entry);
            *entry += rows;
        }
        g.pipeline_in_flight += 1;
        Ok(starts)
    }

    /// Seed the positional counter for one `(table, date)` key with
    /// an explicit next-`start_row`, replacing any entry. Used by the
    /// chunked mem-DELETE commit at the moment its marker is
    /// appended (submit lock + pipeline barrier held, counters just
    /// cleared by the barrier drain): the marker will physically
    /// shrink the mem partition when it applies, but its
    /// fsync+apply finish runs off-lock, so an INSERT reserving in
    /// that window would otherwise seed from the still-unshrunk
    /// physical count and hand out a `start_row` the apply then
    /// (correctly) rejects as a log gap. Seeding the post-shrink
    /// count here makes those reservations name the positions the
    /// columns will have when the INSERT's turn comes — the marker
    /// is ahead of them in WAL order and applies first.
    pub(crate) fn pipeline_seed_entry(&self, table: &str, date: Date, value: u64) {
        let mut g = self.lock_inner();
        g.pipeline_entries.insert((table.to_string(), date), value);
    }

    /// Undo a reservation whose statement never reached the WAL
    /// (preflight failure, or a WAL append that indexed nothing):
    /// subtract the rows again and drop the in-flight count. Caller
    /// must hold the submit lock.
    pub(crate) fn pipeline_rewind(&self, specs: &[(String, Date, u64)]) {
        {
            let mut g = self.lock_inner();
            for (table, date, rows) in specs {
                if let Some(entry) = g.pipeline_entries.get_mut(&(table.clone(), *date)) {
                    *entry = entry.saturating_sub(*rows);
                }
            }
            g.pipeline_in_flight = g.pipeline_in_flight.saturating_sub(1);
        }
        self.changed.notify_all();
    }

    /// One pipelined statement finished (applied, or failed after
    /// being logged and poisoned the node): drop the in-flight count
    /// and wake any barrier waiter.
    pub(crate) fn pipeline_complete(&self) {
        {
            let mut g = self.lock_inner();
            g.pipeline_in_flight = g.pipeline_in_flight.saturating_sub(1);
        }
        self.changed.notify_all();
    }

    /// Clear the positional counters iff the pipeline is fully
    /// drained. Safe to call WITHOUT the submit lock: every reserve
    /// increments `pipeline_in_flight` under the inner lock, so the
    /// `in_flight == 0` check here (same lock) is authoritative — a
    /// concurrent reserve either landed first (no clear) or lands
    /// after and reseeds. Finishers must not take the submit lock
    /// for this: a barrier holds it while draining `in_flight`, and
    /// a multi-ticket shipper's remaining tickets can only be
    /// finished by the very thread that would block — deadlock.
    /// The next submission then reseeds from the then-current
    /// physical counts — including any shrink a logged seal's
    /// vacuum caused. Idle clearing is what keeps a persisted entry
    /// from going stale across a vacuum-seal with no barrier in
    /// between.
    pub(crate) fn pipeline_clear_if_idle(&self) {
        let mut g = self.lock_inner();
        if g.pipeline_in_flight == 0 {
            g.pipeline_entries.clear();
            g.pipeline_last_submitted_seq = 0;
        }
    }

    /// Record the seq a pipelined submission was assigned.
    pub(crate) fn pipeline_note_submitted(&self, seq: u64) {
        let mut g = self.lock_inner();
        if seq > g.pipeline_last_submitted_seq {
            g.pipeline_last_submitted_seq = seq;
        }
    }

    /// Wait (holding no lock) until every earlier record has been
    /// applied (`applied_seq >= seq - 1`), i.e. it is this
    /// statement's apply turn. Errors with
    /// [`Error::OutcomeUnknown`] when the node was apply-poisoned by
    /// an earlier statement: the turn will never come.
    pub(crate) fn wait_pipeline_turn(&self, seq: u64) -> Result<()> {
        let need = seq.saturating_sub(1);
        // Fast path: the predecessor's apply usually lands while this
        // finisher is still arriving (the fsync wave releases many
        // finishers at once and they queue here in WAL order). A
        // brief spin on the lock-free mirror lets the common case
        // skip the condvar sleep/wake round trip entirely; the
        // authoritative check under the inner lock below decides,
        // so a stale mirror can only waste the spin, never release
        // a finisher early. The yields keep a same-core predecessor
        // schedulable when finishers outnumber cores.
        for i in 0..1024u32 {
            if self
                .applied_mirror
                .load(std::sync::atomic::Ordering::Relaxed)
                >= need
                || self
                    .poison_mirror
                    .load(std::sync::atomic::Ordering::Relaxed)
            {
                break;
            }
            std::hint::spin_loop();
            if i % 128 == 127 {
                std::thread::yield_now();
            }
        }
        let mut g = self.lock_inner();
        loop {
            if g.applied_seq >= need {
                return Ok(());
            }
            if g.apply_poisoned {
                return Err(Error::OutcomeUnknown(format!(
                    "apply turn for seq {seq} never came: leader apply state \
                     poisoned ({}); outcome unknown, restart required",
                    g.apply_poison_reason.as_deref().unwrap_or("unknown reason")
                )));
            }
            let (g2, _) = match self
                .turn_changed
                .wait_timeout(g, Duration::from_millis(200))
            {
                Ok(x) => x,
                Err(p) => p.into_inner(),
            };
            g = g2;
        }
    }

    /// Claim the next throttled-checkpoint slot: at most one claim
    /// per interval process-wide on this state. The caller spawns
    /// the checkpoint on a detached thread (sample
    /// `applied_seq_now`, sync, `mark_synced_to(sampled)`) — never
    /// on the writer path; the sampled-seq certification replaces
    /// the old stable-under-lock invariant. Without a
    /// periodic claim, a plain-INSERT workload never checkpoints
    /// (`mark_synced` fires only at schema/seal/table-removal boundaries;
    /// positional delete/update defer here since #397 Step 2a),
    /// so a restart replays the whole WAL from a stale watermark.
    /// Mark a detached throttled checkpoint as running; `false`
    /// when one is already in flight for this state.
    pub(crate) fn try_claim_checkpoint_in_flight(&self) -> bool {
        !self
            .checkpoint_in_flight
            .swap(true, std::sync::atomic::Ordering::SeqCst)
    }

    /// #433: whether a detached throttled checkpoint worker (the
    /// `esuyo-checkpoint` thread spawned from the apply path; it
    /// writes partition checksums and fsyncs the root) is still
    /// running. `RaftRuntime::shutdown` polls this (bounded) after
    /// the apply drain, since that thread is detached from the
    /// apply that spawned it and can outlive it.
    pub(crate) fn checkpoint_in_flight(&self) -> bool {
        self.checkpoint_in_flight
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Clear the detached-checkpoint in-flight mark (worker exit).
    pub(crate) fn clear_checkpoint_in_flight(&self) {
        self.checkpoint_in_flight
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    /// Test-only view of the detached-checkpoint in-flight post
    /// (lets tests wait for a gated worker to exit instead of
    /// sleeping with a process-global fault armed).
    #[cfg(any(test, feature = "fault-inject"))]
    pub fn checkpoint_in_flight_for_test(&self) -> bool {
        self.checkpoint_in_flight
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    pub(crate) fn claim_checkpoint_due(&self) -> bool {
        const INTERVAL_MS: u64 = 2_000;
        const MIN_PROGRESS: u64 = 1_024;
        // #397 Step 1b byte bound (plan §8): a single huge Append is
        // one seq but a large redo tail, so dirty column bytes claim
        // a checkpoint on their own — bypassing both the seq-progress
        // floor and the time interval (the in-flight guard in the
        // spawn path still prevents overlapping workers).
        const BYTE_BOUND: u64 = 64 * 1024 * 1024;
        let applied = self
            .applied_mirror
            .load(std::sync::atomic::Ordering::Relaxed);
        let last_seq = self
            .last_checkpoint_seq
            .load(std::sync::atomic::Ordering::Relaxed);
        let dirty = self
            .checkpoint_dirty_bytes
            .load(std::sync::atomic::Ordering::Relaxed);
        let bytes_due = dirty >= BYTE_BOUND;
        if !bytes_due && applied.saturating_sub(last_seq) < MIN_PROGRESS {
            return false;
        }
        let now = now_ms() as u64;
        let last = self
            .last_checkpoint_ms
            .load(std::sync::atomic::Ordering::Relaxed);
        if !bytes_due && now.saturating_sub(last) < INTERVAL_MS {
            return false;
        }
        if self
            .last_checkpoint_ms
            .compare_exchange(
                last,
                now,
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
            )
            .is_err()
        {
            return false;
        }
        self.last_checkpoint_seq
            .store(applied, std::sync::atomic::Ordering::Relaxed);
        if bytes_due {
            // Consume the sampled dirty bytes; bytes landing during
            // the claim stay counted for the next bound.
            let _ = self.checkpoint_dirty_bytes.try_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |cur| Some(cur.saturating_sub(dirty)),
            );
        }
        true
    }

    /// Take the file-stamp map of the last certified synchronous
    /// checkpoint (#332 round 4 scoped checkpoint), leaving it
    /// empty while the taker works; store the new map back with
    /// [`Self::store_checkpoint_stamps`] on success (or the taken
    /// map back on failure, so the retry redoes the work).
    pub(crate) fn take_checkpoint_stamps(&self) -> CheckpointStamps {
        let mut g = match self.checkpoint_stamps.lock() {
            Ok(m) => m,
            Err(p) => p.into_inner(),
        };
        std::mem::take(&mut *g)
    }

    /// Store the file-stamp map of a completed scoped checkpoint
    /// (see [`Self::take_checkpoint_stamps`]).
    pub(crate) fn store_checkpoint_stamps(&self, m: CheckpointStamps) {
        let mut g = match self.checkpoint_stamps.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        *g = m;
    }

    /// Begin a pipeline barrier: take the submit lock, then wait
    /// until every in-flight pipelined statement has finished its
    /// fsync+apply (or poisoned the node). While the returned guard
    /// lives, new pipelined submissions block on the submit lock, so
    /// no appended-but-unapplied record can precede the serial
    /// writer's own record. In-flight finishers never need the submit
    /// lock, so draining cannot deadlock.
    pub fn pipeline_barrier_begin(&self) -> Result<PipelineBarrierGuard<'_>> {
        self.pipeline_barrier_begin_cancellable(&|| Ok(()))
    }

    /// [`Self::pipeline_barrier_begin`] with a cancellation check
    /// between waits (the token is honoured only before anything is
    /// logged, exactly like the serial `repl_write_lock` waits).
    pub fn pipeline_barrier_begin_cancellable(
        &self,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<PipelineBarrierGuard<'_>> {
        let submit = loop {
            if let Some(g) = self
                .pipeline_submit_lock
                .try_lock_for(Duration::from_millis(1))
            {
                break g;
            }
            check()?;
        };
        // Drain phase. On a cancel error the submit guard drops with
        // the `?` below (the closure's guards drop with it).
        let drain = (|| -> Result<()> {
            check()?;
            let mut g = self.lock_inner();
            loop {
                let drained = g.pipeline_in_flight == 0
                    && (g.pipeline_last_submitted_seq == 0
                        || g.applied_seq >= g.pipeline_last_submitted_seq
                        || g.apply_poisoned);
                if drained {
                    break;
                }
                let (g2, timed_out) = match self.changed.wait_timeout(g, Duration::from_millis(1)) {
                    Ok(x) => x,
                    Err(p) => p.into_inner(),
                };
                g = g2;
                if timed_out.timed_out() {
                    check()?;
                }
            }
            // Counters reseed lazily on the next reserve. The
            // submitted-seq high-water resets with them: it named seqs
            // of the pre-barrier log epoch, and a later log replacement
            // (snapshot install) can rewind `applied_seq` below it —
            // keeping it would hang every future barrier drain.
            g.pipeline_entries.clear();
            g.pipeline_last_submitted_seq = 0;
            Ok(())
        })();
        drain?;
        Ok(PipelineBarrierGuard {
            state: self,
            _submit: submit,
        })
    }

    // --- Snapshot gate -------------------------------------------------
    pub fn snapshot_gate_read(&self) -> std::sync::RwLockReadGuard<'_, ()> {
        match self.snapshot_gate.read() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }
    /// Non-blocking snapshot-gate read (#248 round 2): `None` while
    /// a snapshot holds the gate. The drop-trash reaper polls this
    /// so its sweep waits behind a snapshot without becoming
    /// uninterruptible at Database/engine shutdown.
    pub fn try_snapshot_gate_read(&self) -> Option<std::sync::RwLockReadGuard<'_, ()>> {
        match self.snapshot_gate.try_read() {
            Ok(g) => Some(g),
            Err(std::sync::TryLockError::Poisoned(p)) => Some(p.into_inner()),
            Err(std::sync::TryLockError::WouldBlock) => None,
        }
    }
    pub fn snapshot_gate_write(&self) -> std::sync::RwLockWriteGuard<'_, ()> {
        match self.snapshot_gate.write() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    // --- Retention -----------------------------------------------------
    /// Throttled retention sweep for the leader write path. Startup replay
    /// calls [`Self::apply_retention`] directly; during normal operation a
    /// dead or slow follower must not let the WAL grow without bound, so
    /// every leader write nudges retention. The throttle keeps the
    /// directory scan off the hot path (at most one sweep per second).
    pub fn maybe_apply_retention(&self) {
        if self.config.wal_retain_bytes == 0 && self.config.wal_retain_segments == 0 {
            return;
        }
        let now = now_ms() as u64;
        let last = self
            .last_retention_ms
            .load(std::sync::atomic::Ordering::Relaxed);
        if now.saturating_sub(last) < 1000 {
            return;
        }
        if self
            .last_retention_ms
            .compare_exchange(
                last,
                now,
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
            )
            .is_err()
        {
            return;
        }
        let _ = self.apply_retention();
    }

    pub fn apply_retention(&self) -> Result<()> {
        let wal = match self.wal() {
            Some(w) => w,
            None => return Ok(()),
        };
        // #591: an in-memory engine's WAL is its only store and
        // restarts replay from seq 1 — purging here would silently
        // drop early records (up to whole tables) across a restart.
        // Skip the sweep entirely (also avoids a whole-tree sync
        // attempt per sweep); `retention_floor_cap` pins the same
        // floor for the admin-compact path. Raft mode ignores the
        // pin (snapshot-driven purge, wholesale WAL reset).
        if self.lock_inner().mem_replay_from_first && !self.is_raft_mode() {
            return Ok(());
        }
        let retain_bytes = self.config.wal_retain_bytes;
        // #213: the startup tx scan resumes at *persisted*
        // `applied_seq + 1`, but the persisted value advances only
        // at checkpoints (lazy by design — see `set_applied`), so
        // it can lag the in-memory `durable_applied_seq` by a whole
        // checkpoint window. Compact-before must therefore also be
        // clamped to `persisted + 1`, or retention deletes records
        // the scan still needs and the data dir fails to reopen
        // ("raft startup tx scan missing seq ..."). Refresh the
        // persisted value first (one state-file fsync per sweep,
        // throttled to 1/s on the write path) so the clamp does
        // not freeze retention at the last checkpoint; segments
        // are deleted only strictly below the refreshed floor.
        let _ = self.persist_state();
        let applied = self.durable_applied_seq();
        // Every deletion below clamps through `retention_compact`,
        // which enforces `retention_floor_cap` (#213 persisted
        // applied, #234 persisted data-synced + seal-synced,
        // blocked open-tx, pending seal publish) and, when the
        // data-sync floor is the binding one, syncs the data tree
        // first so the WAL stays bounded instead of freezing at
        // the last periodic checkpoint.
        if retain_bytes == 0 {
            // Segment-count retention only.
            if self.config.wal_retain_segments > 0 {
                let infos = wal.segment_infos();
                if infos.len() > self.config.wal_retain_segments {
                    let cut_idx = infos.len() - self.config.wal_retain_segments;
                    if let Some(&(_, last, _)) = infos.get(cut_idx.saturating_sub(1)) {
                        // Compact before first retained segment's first seq.
                        let before = infos.get(cut_idx).map(|(f, _, _)| *f).unwrap_or(last + 1);
                        self.retention_compact(&wal, before)?;
                    }
                }
            }
            return Ok(());
        }
        let infos = wal.segment_infos();
        let total: u64 = infos.iter().map(|(_, _, l)| *l).sum();
        if total <= retain_bytes {
            return Ok(());
        }
        // Delete oldest sealed segments while over budget, but never a
        // segment reaching beyond applied_seq, and keep at least
        // wal_retain_segments segments.
        let mut remaining = total;
        let mut before: Option<u64> = None;
        for (idx, (first, last, len)) in infos.iter().enumerate() {
            if remaining <= retain_bytes {
                break;
            }
            if infos.len() - idx <= self.config.wal_retain_segments.max(1) {
                break;
            }
            if *last >= applied && applied != 0 {
                break;
            }
            // next segment's first seq becomes the new floor
            let next_first = infos.get(idx + 1).map(|(f, _, _)| *f).unwrap_or(*last + 1);
            before = Some(next_first);
            remaining = remaining.saturating_sub(*len);
            let _ = first;
        }
        if let Some(b) = before {
            self.retention_compact(&wal, b)?;
        }
        let _ = applied;
        Ok(())
    }

    /// Claim the next retention data-sync slot (#591): at most one
    /// whole-tree sync per `RETENTION_SYNC_INTERVAL_MS`, whoever
    /// asks. The 1/s write-path sweep otherwise re-verifies and
    /// fsyncs the entire data tree every second while over budget
    /// (the applied seq races the synced floor between sweeps),
    /// stalling writers — measured 7x insert slowdown in the #591
    /// harness steady state over the default budget. Between
    /// claimed syncs the sweep still deletes below the last
    /// certified floor, and the detached checkpoint worker keeps
    /// certifying off-thread, so progress continues at a bounded
    /// overshoot of roughly one interval of writes past the
    /// budget. A failed sync still consumes the slot (retry next
    /// interval), matching the checkpoint worker's drop-and-retry.
    fn claim_retention_sync(&self) -> bool {
        let now = now_ms() as u64;
        loop {
            let last = self
                .last_retention_sync_ms
                .load(std::sync::atomic::Ordering::Relaxed);
            if now.saturating_sub(last) < RETENTION_SYNC_INTERVAL_MS {
                return false;
            }
            if self
                .last_retention_sync_ms
                .compare_exchange(
                    last,
                    now,
                    std::sync::atomic::Ordering::Relaxed,
                    std::sync::atomic::Ordering::Relaxed,
                )
                .is_ok()
            {
                return true;
            }
        }
    }

    /// Delete WAL strictly below `before`, clamped to
    /// `retention_floor_cap` (issue #234). When the persisted
    /// data-sync (or seal-sync) floor is what binds below
    /// `before`, sync the data tree first and re-read the cap, so
    /// retention stays bounded past the budget instead of
    /// stalling at the last periodic checkpoint — but at most one
    /// such sync per `RETENTION_SYNC_INTERVAL_MS` (#591: the sync
    /// runs on the writer thread). A failed or throttled sync
    /// keeps the old clamp — deletion then makes partial (or no)
    /// progress this sweep and a later sweep retries. When an
    /// open transaction or a pending seal publish binds strictly
    /// below the sync floor, no sync is attempted (it could not
    /// raise the cap).
    fn retention_compact(&self, wal: &Wal, before: u64) -> Result<()> {
        let mut cap = self.retention_floor_cap();
        let sync_floor = self
            .persisted_synced_seq()
            .saturating_add(1)
            .min(self.persisted_seal_synced_seq().saturating_add(1));
        if before > cap
            && sync_floor <= cap
            && self.claim_retention_sync()
            && self.sync_data_for_retention()
        {
            cap = self.retention_floor_cap();
        }
        wal.compact_before(before.min(cap))
    }

    // --- Status --------------------------------------------------------
    pub fn status_rows(&self) -> Vec<(String, String)> {
        let g = self.lock_inner();
        let (wal_first, wal_last) = match &g.wal {
            Some(w) => (w.first_seq(), w.last_seq()),
            None => (0, 0),
        };
        let mut rows = vec![
            // Build version (issue #196), first so `admin status`
            // mis-matched-version mistakes are visible at a glance.
            // Independent of the PG `server_version` parameter.
            ("version".to_string(), crate::VERSION.to_string()),
            ("role".to_string(), g.role.as_str().to_string()),
            ("term".to_string(), g.term.to_string()),
            ("node_id".to_string(), g.node_id.clone()),
            ("applied_seq".to_string(), g.applied_seq.to_string()),
            ("client_acked_floor".to_string(), g.acked_floor.to_string()),
            ("last_write_seq".to_string(), g.last_write_seq.to_string()),
            ("wal_first_seq".to_string(), wal_first.to_string()),
            ("wal_last_seq".to_string(), wal_last.to_string()),
            (
                "leader".to_string(),
                g.leader_addr.clone().unwrap_or_default(),
            ),
            ("ack_mode".to_string(), self.config.ack_mode.as_str()),
            ("replica_count".to_string(), g.replicas.len().to_string()),
            (
                "serves_replicas".to_string(),
                self.serves_replicas().to_string(),
            ),
            (
                "needs_snapshot".to_string(),
                (g.needs_snapshot_seq > 0).to_string(),
            ),
            (
                "pipeline_in_flight".to_string(),
                g.pipeline_in_flight.to_string(),
            ),
        ];
        for r in g.replicas.values() {
            rows.push((
                format!("replica:{}:acked_seq", r.node_id),
                r.acked_seq.to_string(),
            ));
            rows.push((format!("replica:{}:term", r.node_id), r.term.to_string()));
        }
        drop(g);
        let info = self.raft_info();
        if !info.raft_state.is_empty() {
            rows.push(("raft_state".to_string(), info.raft_state.clone()));
            rows.push((
                "leader_id".to_string(),
                info.leader_id.map(|i| i.to_string()).unwrap_or_default(),
            ));
            rows.push(("commit_index".to_string(), info.commit_index.to_string()));
            rows.push((
                "last_log_index".to_string(),
                info.last_log_index.to_string(),
            ));
            rows.push(("elections".to_string(), info.elections.to_string()));
            rows.push((
                "last_election_time_ms".to_string(),
                info.last_election_unix_ms.to_string(),
            ));
            rows.push(("raft_read_mode".to_string(), info.read_mode.clone()));
            if let Some(f) = &info.failed {
                rows.push(("raft_failed".to_string(), f.clone()));
            }
            for (id, matched) in &info.peers {
                rows.push((format!("peer:{id}:match_index"), matched.to_string()));
                rows.push((
                    format!("peer:{id}:next_index"),
                    matched.saturating_add(1).to_string(),
                ));
            }
        }
        rows
    }

    pub fn status_text(&self) -> String {
        self.status_rows()
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("\n")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Hex-encoded table names must survive the state-file round trip
    /// byte-for-byte: decimal parsing used to turn "74" (hex for 't')
    /// into a different name and reject pairs containing a-f outright.
    /// Covers unicode, whitespace, quoted identifiers and hex-looking
    /// names through the real persist/reload path.
    #[test]
    fn name_epoch_hex_round_trip_awkward_names() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let names: Vec<(&str, u64, u64)> = vec![
            ("t", 1, 10),
            ("74", 2, 11), // the literal string "74": must not decode to 't'
            ("tab\tname", 3, 12),
            ("line\nname", 4, 13),
            ("\"Quoted Name\"", 5, 14),
            ("β_unicode_汉", 6, 15),
            ("back\\slash", 7, 16),
            ("mix\ttab\nand\tuniβ", 8, 17),
        ];
        let state = ReplState::new(root.clone(), ReplConfig::default()).expect("state");
        for (name, seq, id) in &names {
            state.set_name_epoch(name, *seq, *id);
        }
        state.persist_state().expect("persist");
        drop(state);

        let reopened = ReplState::new(root, ReplConfig::default()).expect("reopen");
        for (name, seq, id) in &names {
            assert_eq!(
                reopened.name_epoch(name),
                Some((*seq, *id)),
                "epoch for {name:?} did not survive the state-file round trip"
            );
        }
        // The hex-looking name must not have collided with "t".
        assert_eq!(reopened.name_epoch("t"), Some((1, 10)));
        assert_eq!(reopened.name_epoch("74"), Some((2, 11)));
    }

    /// The cross-term client-acked floor: acks this node sent as a
    /// follower and acks it received as leader both raise it, it
    /// never regresses, it is reported in status, and it survives
    /// a restart — unlike the per-term in-memory replica map, so a
    /// dead leader's status still bounds the acked suffix an
    /// operator may truncate by promoting a lagging replica.
    #[test]
    fn acked_floor_is_cross_term_and_survives_restart() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = ReplState::new(root.clone(), ReplConfig::default()).expect("state");
        assert_eq!(state.client_acked_floor(), 0);
        // As follower: acking 1723 to a leader proves client writes
        // up to 1723 may have been acked.
        state.note_own_ack(1723);
        assert_eq!(state.client_acked_floor(), 1723);
        // Never regresses.
        state.note_own_ack(900);
        assert_eq!(state.client_acked_floor(), 1723);
        // As leader in a later term: a fresh replica ack below the
        // floor must not lower it (the old per-term watermark did,
        // letting a settle promote a 1508-replica over an acked
        // 1723 suffix).
        state.note_replica_ack("peer", 1508, 7);
        assert_eq!(state.client_acked_floor(), 1723);
        state.note_replica_ack("peer", 1800, 7);
        assert_eq!(state.client_acked_floor(), 1800);
        // Reported in status rows for the operator/harness.
        let rows = state.status_rows();
        assert!(
            rows.iter()
                .any(|(k, v)| k == "client_acked_floor" && v == "1800"),
            "status rows missing client_acked_floor=1800: {rows:?}"
        );
        state.persist_state().expect("persist");
        drop(state);

        let reopened = ReplState::new(root, ReplConfig::default()).expect("reopen");
        assert_eq!(
            reopened.client_acked_floor(),
            1800,
            "acked floor did not survive the state-file round trip"
        );
    }

    /// The acked floor must reach disk promptly after it advances
    /// (throttled, not per frame, and not only at unrelated
    /// checkpoints): a sudden kill must not lose everything acked
    /// since the last checkpoint, or an operator reading the
    /// restarted leader's floor could promote below writes that
    /// were client-acked. The first advance after open persists
    /// immediately; an advance inside the throttle window stays
    /// in memory until the next checkpoint/persist.
    #[test]
    fn acked_floor_persists_promptly_without_explicit_checkpoint() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = ReplState::new(root.clone(), ReplConfig::default()).expect("state");
        state.note_own_ack(4242);
        // No persist_state() call: drop and reopen — the throttled
        // persist on the first advance must have landed it.
        drop(state);
        let reopened = ReplState::new(root.clone(), ReplConfig::default()).expect("reopen");
        assert_eq!(
            reopened.client_acked_floor(),
            4242,
            "first acked-floor advance was not persisted promptly"
        );
        // Inside the throttle window a further advance is memory-only
        // until an explicit persist.
        reopened.note_replica_ack("peer", 4300, 3);
        drop(reopened);
        let reopened = ReplState::new(root, ReplConfig::default()).expect("reopen2");
        assert_eq!(
            reopened.client_acked_floor(),
            4242,
            "throttled advance should not have persisted yet"
        );
    }

    /// Installing a snapshot at `seq` (or discarding the log
    /// wholesale) clamps a stale acked floor from the replaced
    /// history to `seq`: the dead history's acked seqs must not
    /// pin the resynced node's floor — and the operator's
    /// promotion gate — above its new applied seq forever.
    #[test]
    fn acked_floor_clamped_on_snapshot_install_and_discard() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = ReplState::new(dir.path().to_path_buf(), ReplConfig::default()).expect("state");
        state.note_own_ack(900);
        assert_eq!(state.client_acked_floor(), 900);
        state.set_applied_persisted(500).expect("install base 500");
        assert_eq!(
            state.client_acked_floor(),
            500,
            "install must clamp the replaced history's floor to the base seq"
        );
        state.note_own_ack(800);
        state
            .force_set_applied_persisted(0)
            .expect("wholesale discard");
        assert_eq!(
            state.client_acked_floor(),
            0,
            "wholesale discard must reset the floor with the log"
        );
    }

    /// The snapshot-base identity round-trips through the state
    /// file (the overlap probe needs it after a restart, when the
    /// WAL still holds no record at the base seq).
    #[test]
    fn snapshot_base_identity_round_trips() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = ReplState::new(root.clone(), ReplConfig::default()).expect("state");
        assert_eq!(state.snapshot_base(), None);
        state
            .set_snapshot_base(77, 3, Some(0xDEAD_BEEF))
            .expect("set base");
        assert_eq!(state.snapshot_base(), Some((77, 3, Some(0xDEAD_BEEF))));
        drop(state);
        let reopened = ReplState::new(root, ReplConfig::default()).expect("reopen");
        assert_eq!(
            reopened.snapshot_base(),
            Some((77, 3, Some(0xDEAD_BEEF))),
            "snapshot base identity did not survive restart"
        );
        reopened.forget_synced();
        assert_eq!(
            reopened.snapshot_base(),
            None,
            "forget_synced must clear the replaced tree's base identity"
        );
    }

    /// Retention's seal constraint keys off the lowest *pending*
    /// publish seq, not the checkpoint-driven `seal_synced_seq`
    /// (which sits at 0 on plain-INSERT workloads and previously
    /// froze WAL compaction entirely — see
    /// `wal_retention_bounds_growth_with_dead_follower`).
    #[test]
    fn lowest_pending_seal_seq_tracks_registration() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = ReplState::new(dir.path().to_path_buf(), ReplConfig::default()).expect("state");
        assert_eq!(state.lowest_pending_seal_seq(), None);
        state.note_seal_pending(9);
        state.note_seal_pending(5);
        state.note_seal_pending(0); // standalone schedules are ignored
        assert_eq!(state.lowest_pending_seal_seq(), Some(5));
        state.note_seal_published(5);
        assert_eq!(state.lowest_pending_seal_seq(), Some(9));
        state.note_seal_published(9);
        assert_eq!(state.lowest_pending_seal_seq(), None);
    }

    /// #492: one log record can schedule several background jobs (a
    /// multi-date `SEAL TABLE` logs one `Batch` whose entries all
    /// share the record seq). The clamp must release only after
    /// EVERY job of the record published: the first sibling's
    /// publish must not free the seq while siblings are still
    /// pending, or a checkpoint in that window certifies past the
    /// record and a crash loses the still-unpublished siblings'
    /// publish forever. N=7 checks.
    #[test]
    fn multi_job_record_releases_clamp_only_after_last_sibling_492() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = ReplState::new(dir.path().to_path_buf(), ReplConfig::default()).expect("state");
        state.set_applied(100).expect("applied");
        // Three sibling jobs of record seq 50 register.
        state.note_seal_pending(50);
        state.note_seal_pending(50);
        state.note_seal_pending(50);
        // First sibling publishes: the clamp must stay.
        state.note_seal_published(50);
        assert_eq!(
            state.lowest_pending_seal_seq(),
            Some(50),
            "first sibling publish released the clamp while siblings are pending"
        );
        state.mark_synced_to(100).expect("mark synced");
        assert_eq!(
            state.persisted_seal_synced_seq(),
            49,
            "checkpoint certified past a record with unpublished siblings"
        );
        assert_eq!(
            state.retention_floor_cap(),
            50,
            "retention must stay clamped"
        );
        // Second sibling publishes: still one outstanding.
        state.note_seal_published(50);
        assert_eq!(state.lowest_pending_seal_seq(), Some(50));
        // Last sibling publishes: the clamp releases.
        state.note_seal_published(50);
        assert_eq!(state.lowest_pending_seal_seq(), None);
        state.mark_synced_to(100).expect("mark synced");
        assert_eq!(state.persisted_seal_synced_seq(), 100);
        // An unmatched publish (duplicate settle) must not drive
        // the count negative or affect other seqs.
        state.note_seal_pending(60);
        state.note_seal_published(50);
        state.note_seal_published(0);
        assert_eq!(state.lowest_pending_seal_seq(), Some(60));
        eprintln!("CLAMP492_CASES N=7 case=state_counting");
    }

    /// #397 Step 2a remainder: the startup-derived manifest floor
    /// raises the retention cap's sync components (certification
    /// proven by fsynced manifest renames where the watermarks lag),
    /// is monotonic within a process, and resets with the tree.
    #[test]
    fn retention_cap_accepts_derived_certified_floor_397() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = ReplState::new(dir.path().to_path_buf(), ReplConfig::default()).expect("state");
        state.set_applied(100).expect("applied");
        state.mark_synced_to(60).expect("mark synced to 60");
        assert_eq!(state.retention_floor_cap(), 61);
        state.set_certified_floor(80);
        assert_eq!(state.certified_floor(), 80);
        assert_eq!(
            state.retention_floor_cap(),
            81,
            "derived floor proves sync to 80 even though watermarks lag at 60"
        );
        state.set_certified_floor(1);
        assert_eq!(
            state.certified_floor(),
            80,
            "floor is monotonic within a tree epoch"
        );
        state.forget_synced();
        assert_eq!(state.certified_floor(), 0, "wholesale replacement resets");
        eprintln!("retention_cap_accepts_derived_certified_floor_397 cases examined: N=1");
    }

    /// Issue #234: the retention cap keys off the *persisted
    /// data-synced* watermark (+1), not the in-memory applied seq:
    /// with applied persisted at 100 but nothing ever synced, the
    /// cap must stay at 1; a checkpoint (`mark_synced_to`) raises
    /// it; a pending seal publish and an open tx bind below it;
    /// and `forget_synced` (log/tree replaced) drops it back to 1
    /// even though the on-disk file still holds the old values.
    #[test]
    fn retention_cap_tracks_persisted_synced_watermark_234() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = ReplState::new(root.clone(), ReplConfig::default()).expect("state");
        state.set_applied(100).expect("applied");
        state.persist_state().expect("persist applied");
        assert_eq!(state.persisted_applied_seq(), 100);
        assert_eq!(state.persisted_synced_seq(), 0, "nothing synced yet");
        assert_eq!(
            state.retention_floor_cap(),
            1,
            "cap must not pass the persisted synced watermark + 1"
        );
        // A data sync certifies to the sampled applied seq and
        // persists through the same rename.
        state.mark_synced_to(60).expect("mark synced to 60");
        assert_eq!(state.persisted_synced_seq(), 60);
        assert_eq!(state.retention_floor_cap(), 61);
        // An open transaction binds below the sync floor.
        state.set_blocked_before(41);
        assert_eq!(state.retention_floor_cap(), 41);
        state.set_blocked_before(0);
        // A pending seal publish binds at its own seq even though
        // the data watermark already covers it.
        state.note_seal_pending(50);
        assert_eq!(state.retention_floor_cap(), 50);
        state.note_seal_published(50);
        state.mark_synced_to(100).expect("mark synced to 100");
        assert_eq!(state.retention_floor_cap(), 101);
        // Restart view: the persisted floors reload exactly.
        drop(state);
        let reopened = ReplState::new(root, ReplConfig::default()).expect("reopen");
        assert_eq!(reopened.persisted_synced_seq(), 100);
        assert_eq!(reopened.persisted_seal_synced_seq(), 100);
        assert_eq!(reopened.retention_floor_cap(), 101);
        // Wholesale replacement: no certified sync at any position
        // in the new epoch, mirrors must not claim the old tree's.
        reopened.forget_synced();
        assert_eq!(reopened.persisted_synced_seq(), 0);
        assert_eq!(reopened.persisted_seal_synced_seq(), 0);
        assert_eq!(reopened.retention_floor_cap(), 1);
    }

    /// Issue #668: the #591 retention-sync throttle
    /// (`claim_retention_sync`: at most one whole-tree sync per
    /// `RETENTION_SYNC_INTERVAL_MS`) must be provable without
    /// depending on host speed. The integration test
    /// (`wal_retention_sync_is_throttled_591`) asserted an immediate
    /// second sweep does not re-sync, but under suite load more
    /// than the 10 s interval could pass between its two sweeps,
    /// so a working throttle failed the test anyway. Here the
    /// stored claim timestamp is set directly (virtual clock, the
    /// pattern used in `auth_throttle` tests): a stamp one hour in
    /// the future denies the claim no matter how long the test
    /// thread is descheduled afterwards, and a stamp of 0 (far
    /// past any interval) grants it no matter how fast the host
    /// is. The only wall-clock dependence left is that the clock
    /// cannot advance an hour during the assertions themselves.
    #[test]
    fn retention_sync_claim_throttle_virtual_clock_668() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = ReplState::new(root, ReplConfig::default()).expect("state");
        let stamp = |ms: u64| {
            state
                .last_retention_sync_ms
                .store(ms, std::sync::atomic::Ordering::Relaxed);
        };
        let load = || {
            state
                .last_retention_sync_ms
                .load(std::sync::atomic::Ordering::Relaxed)
        };
        // Case 1 (throttled): a sync claimed "now" (stamped one
        // hour ahead, i.e. still inside its interval) denies the
        // next claim, however slow the host is between the two.
        stamp((now_ms() as u64).saturating_add(3_600_000));
        assert!(
            !state.claim_retention_sync(),
            "claim inside the throttle interval must be denied"
        );
        // Case 2 (granted after the interval): a stamp far in the
        // past (0 = never claimed) grants the claim and re-stamps.
        stamp(0);
        let before = now_ms() as u64;
        assert!(
            state.claim_retention_sync(),
            "first claim after the interval must be granted"
        );
        let claimed = load();
        assert!(
            claimed >= before.saturating_sub(1_000),
            "granted claim must re-stamp at claim time: stamp={claimed} before={before}"
        );
        // Case 3 (throttle re-arms): with the stamp set to the
        // virtual claim instant again, the next claim is denied —
        // the grant in case 2 consumed the slot.
        stamp((now_ms() as u64).saturating_add(3_600_000));
        assert!(
            !state.claim_retention_sync(),
            "claim after a granted claim must be denied"
        );
        eprintln!("retention_sync_claim_throttle_virtual_clock_668 cases examined: N=3");
    }

    /// #412 / #397 Step 1b: while a transaction is open
    /// (`blocked_before_seq > 0`, the open-COPY window) the persisted
    /// `applied_seq` stops at `durable(g)` but the persisted
    /// synced/seal watermarks run uncapped to in-memory applied —
    /// they double as the restart replay/heal floors, and capping
    /// them at persist time broke `restart_standalone` at the Step
    /// 1b gate (lowered floors re-applied published records), as
    /// did clamping them in memory at load (`raft_diverge_362`
    /// #371 shape: the next persist overwrote the heal floor). The
    /// #412 fix is a floor-tolerant invariant in `mark_synced_to`:
    /// the loaded pair may hold `synced > applied` up to the replay
    /// floor, and certification after reopen must not panic.
    /// N=5 checks: persisted applied cap, persisted synced floor,
    /// reopened pair/floor, and certification after reopen.
    #[test]
    fn persisted_pair_reopen_tolerates_synced_floor_412() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = ReplState::new(root.clone(), ReplConfig::default()).expect("state");
        state.set_applied(100).expect("applied");
        state.set_blocked_before(41);
        state.mark_synced_to(100).expect("mark synced under block");
        assert_eq!(
            state.persisted_applied_seq(),
            40,
            "persisted applied = durable (below the open tx)"
        );
        assert_eq!(
            state.persisted_synced_seq(),
            100,
            "persisted synced keeps the uncapped replay floor (#412)"
        );
        drop(state);
        let reopened = ReplState::new(root, ReplConfig::default()).expect("reopen");
        assert_eq!(reopened.persisted_applied_seq(), 40);
        assert_eq!(reopened.persisted_synced_seq(), 100);
        {
            let g = reopened.lock_inner();
            assert_eq!(
                g.synced_seq, 100,
                "loaded synced floor kept uncapped (replay/heal floor)"
            );
            assert_eq!(g.applied_seq, 40, "loaded applied stays capped");
            assert_eq!(
                g.replay_floor, 100,
                "replay floor is the loaded persisted synced"
            );
        }
        // The #412 panic shape: certifying again after restart while
        // applied (40) still lags the loaded synced floor (100).
        reopened
            .mark_synced_to(100)
            .expect("mark synced after reopen must not trip the invariant");
        assert_eq!(reopened.retention_floor_cap(), 41);
        eprintln!("412: N=5 persisted-pair checks under open tx (floor-tolerant)");
    }

    /// #397 Step 1b byte-bound trigger: dirty column bytes at the
    /// 64 MiB bound claim a checkpoint with neither seq progress nor
    /// interval elapsed, and the claim consumes the sampled bytes.
    #[test]
    fn checkpoint_claim_byte_bound_bypasses_progress_and_interval() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = ReplState::new(dir.path().to_path_buf(), ReplConfig::default()).expect("state");
        assert!(!state.claim_checkpoint_due(), "nothing dirty yet");
        state.record_checkpoint_dirty_bytes(64 * 1024 * 1024);
        assert!(
            state.claim_checkpoint_due(),
            "byte bound claims without progress/interval"
        );
        assert!(
            !state.claim_checkpoint_due(),
            "sampled dirty bytes were consumed by the claim"
        );
        eprintln!("byte-bound claim: N=2 checks (claim, consumed)");
    }

    /// F-04: persisting `.repl_state` must surface a failed
    /// parent-directory sync after the rename, so purge ordering
    /// (marker before WAL deletion) is power-loss safe, not just
    /// kill-safe.
    #[test]
    fn f04_persist_surfaces_dir_sync_failure() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = ReplState::new(dir.path().to_path_buf(), ReplConfig::default()).expect("state");
        crate::partition::set_sync_dir_fault(true);
        let res = state.set_applied_persisted(5);
        crate::partition::set_sync_dir_fault(false);
        assert!(
            res.is_err(),
            "persist must fail when the post-rename dir sync fails"
        );
        state
            .set_applied_persisted(5)
            .expect("persist after disarm");
    }

    /// A mem-DELETE marker seeds the post-shrink positional counter
    /// at append time (barrier held): an INSERT reserving after the
    /// barrier drops but before the marker's off-lock finish applies
    /// must use the seeded post-shrink `start_row`, not its physical
    /// seed read from the still-unshrunk columns (which would
    /// LogGap-poison at apply, the marker being ahead of it in WAL
    /// order). Once the pipeline drains idle the counter clears and
    /// the next reserve reseeds from the physical count as usual.
    #[test]
    fn pipeline_seed_entry_wins_over_physical_seed_until_idle_clear() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = ReplState::new(dir.path().to_path_buf(), ReplConfig::default()).expect("state");
        let date = Date::parse("2026.12.11").expect("date");
        state.pipeline_seed_entry("m", date, 59);
        let starts = state
            .pipeline_reserve(&[("m".to_string(), date, 1)], &|_, _| Ok(62))
            .expect("reserve");
        assert_eq!(starts, vec![59], "seeded post-shrink counter must win");
        let starts = state
            .pipeline_reserve(&[("m".to_string(), date, 1)], &|_, _| Ok(62))
            .expect("reserve");
        assert_eq!(starts, vec![60]);
        // Keys the marker did not seed still take the caller's seed.
        let other = state
            .pipeline_reserve(&[("other".to_string(), date, 2)], &|_, _| Ok(7))
            .expect("reserve");
        assert_eq!(other, vec![7]);
        // Drain to idle: counters clear, next reserve reseeds.
        state.pipeline_complete();
        state.pipeline_complete();
        state.pipeline_complete();
        let _submit = state.pipeline_submit_lock();
        state.pipeline_clear_if_idle();
        let starts = state
            .pipeline_reserve(&[("m".to_string(), date, 1)], &|_, _| Ok(59))
            .expect("reserve");
        assert_eq!(
            starts,
            vec![59],
            "idle clear must reseed from physical count"
        );
    }

    /// A layout fence must survive a restart, and must only clear once
    /// a snapshot at or past the offending record is installed.
    #[test]
    fn layout_fence_survives_restart_and_only_clears_at_or_past_its_seq() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let state = ReplState::new(root.clone(), ReplConfig::default()).expect("state");
        assert!(!state.needs_snapshot());
        state
            .note_layout_fence(19, "layout mismatch on t 2026.12.11".into())
            .expect("record fence");
        // A lower seq cannot weaken an existing fence.
        state.note_layout_fence(17, "older".into()).expect("older");
        assert_eq!(state.needs_snapshot_seq(), 19);
        // A snapshot before the offending seq leaves it in place.
        state.clear_layout_fence(18).expect("pre-snapshot clear");
        assert!(state.needs_snapshot());
        drop(state);

        let reopened = ReplState::new(root, ReplConfig::default()).expect("reopen state");
        assert!(reopened.needs_snapshot(), "fence lost across restart");
        assert_eq!(reopened.needs_snapshot_seq(), 19);
        reopened
            .clear_layout_fence(19)
            .expect("post-snapshot clear");
        assert!(!reopened.needs_snapshot());
        reopened.persist_state().expect("persist cleared fence");
        drop(reopened);

        let again = ReplState::new(dir.path().to_path_buf(), ReplConfig::default()).expect("again");
        assert!(
            !again.needs_snapshot(),
            "cleared fence came back after restart"
        );
    }

    /// A log replacement (snapshot install) rewinds `applied_seq`
    /// below the pipeline's submitted-seq high-water. The stale
    /// high-water named the old log epoch: keeping it would hang
    /// every later barrier drain waiting for an `applied_seq` the
    /// new epoch can never reach at that value.
    #[test]
    fn barrier_does_not_hang_after_log_replacement_rewinds_applied() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = ReplState::new(dir.path().to_path_buf(), ReplConfig::default()).expect("state");
        state.pipeline_note_submitted(10);
        state.set_applied_persisted(10).expect("applied 10");
        // Snapshot install: log replaced, seq rewound to the snapshot base.
        state.forget_synced();
        state
            .force_set_applied_persisted(3)
            .expect("applied rewound");
        let state2 = std::sync::Arc::clone(&state);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(state2.pipeline_barrier_begin().map(|_| ()));
        });
        match rx.recv_timeout(Duration::from_secs(10)) {
            Ok(Ok(())) => {}
            Ok(Err(e)) => panic!("barrier after rewind must succeed, got {e:?}"),
            Err(e) => panic!("barrier after rewind hung: {e}"),
        }
    }

    /// The throttled-checkpoint claim needs both enough applied
    /// progress since the last claim and the time interval; a
    /// trickle workload must not claim (and syncfs) constantly.
    #[test]
    fn checkpoint_claim_requires_progress_and_interval() {
        use std::sync::atomic::Ordering;
        let dir = tempfile::tempdir().expect("tempdir");
        let state = ReplState::new(dir.path().to_path_buf(), ReplConfig::default()).expect("state");
        assert!(
            !state.claim_checkpoint_due(),
            "no applied progress yet: must not claim"
        );
        state.set_applied(1_024).expect("applied");
        assert!(state.claim_checkpoint_due(), "first claim after progress");
        state.set_applied(1_024 + 5_000).expect("applied more");
        assert!(
            !state.claim_checkpoint_due(),
            "interval has not elapsed: must not claim twice"
        );
        // Simulate the interval elapsing (same-module tests may poke
        // the claim clocks directly instead of sleeping).
        state.last_checkpoint_ms.store(0, Ordering::Relaxed);
        assert!(
            state.claim_checkpoint_due(),
            "progress + elapsed interval: must claim again"
        );
        // And without further progress it must not claim even with
        // the interval elapsed.
        state.last_checkpoint_ms.store(0, Ordering::Relaxed);
        assert!(
            !state.claim_checkpoint_due(),
            "no new progress since last claim: must not claim"
        );
    }

    /// A turn waiter must be released promptly (with OutcomeUnknown)
    /// when the node is poisoned, via the dedicated turn condvar.
    #[test]
    fn wait_pipeline_turn_releases_on_poison() {
        let dir = tempfile::tempdir().expect("tempdir");
        let state = ReplState::new(dir.path().to_path_buf(), ReplConfig::default()).expect("state");
        let state2 = std::sync::Arc::clone(&state);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(state2.wait_pipeline_turn(5).map_err(|e| e.to_string()));
        });
        // Give the waiter a moment to reach the condvar (any delay
        // is fine: the poison flag is checked under the lock first).
        std::thread::sleep(Duration::from_millis(50));
        state.poison_apply("test poison".to_string());
        match rx.recv_timeout(Duration::from_secs(10)) {
            Ok(Err(msg)) => assert!(
                msg.contains("poisoned"),
                "expected poison OutcomeUnknown, got {msg}"
            ),
            Ok(Ok(())) => panic!("turn wait must not succeed after poison"),
            Err(e) => panic!("turn wait hung after poison: {e}"),
        }
        // Happy path: once applied reaches seq-1 the turn is granted.
        let state3 =
            ReplState::new(dir.path().to_path_buf(), ReplConfig::default()).expect("state3");
        state3.set_applied(4).expect("applied 4");
        state3
            .wait_pipeline_turn(5)
            .expect("turn granted when predecessor applied");
    }

    /// #561: two `ReplState` instances on one root persist
    /// concurrently all the time in-process — a dropped
    /// predecessor's detached checkpoint/bg threads hold their
    /// `Arc<ReplState>` and finish a persist while the successor's
    /// `set_role` runs (the `checkpoint_manifest_397` r4 ENOENT at
    /// `rename(".repl_state.tmp")`). Every persist from either
    /// instance must succeed: the tmp name is private per persist,
    /// so no rename can consume another persist's tmp file.
    /// Pre-fix this fails with `Io(NotFound)` from the rename
    /// (measured 5/12 whole-file runs on a bench host, disk TMPDIR).
    #[test]
    fn concurrent_persists_two_states_one_root_never_enoent() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let a = ReplState::new(root.clone(), ReplConfig::default()).expect("state a");
        let b = ReplState::new(root.clone(), ReplConfig::default()).expect("state b");
        const PER_THREAD: usize = 300;
        let mut handles = Vec::new();
        for state in [&a, &a, &b, &b] {
            let state = std::sync::Arc::clone(state);
            handles.push(std::thread::spawn(move || {
                let mut errors = Vec::new();
                for _ in 0..PER_THREAD {
                    if let Err(e) = state.persist_state() {
                        errors.push(format!("{e:?}"));
                    }
                }
                errors
            }));
        }
        let mut total_errors = 0usize;
        for h in handles {
            let errors = h.join().expect("persist thread panicked");
            total_errors += errors.len();
            assert!(
                errors.is_empty(),
                "concurrent persists on one root must not fail (#561): {} of \
                 {PER_THREAD} failed, first: {:?}",
                errors.len(),
                errors.first()
            );
        }
        eprintln!(
            "concurrent_persists_two_states_one_root cases examined: \
             N={} persists (2 states x 2 threads x {PER_THREAD}), errors=0",
            4 * PER_THREAD
        );
        assert_eq!(total_errors, 0);
    }

    fn state_file_text(root: &std::path::Path) -> String {
        std::fs::read_to_string(root.join(".repl_state")).expect(".repl_state readable")
    }

    fn state_file_u64(root: &std::path::Path, key: &str) -> u64 {
        state_file_text(root)
            .lines()
            .find_map(|l| l.strip_prefix(&format!("{key}=")))
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(0)
    }

    /// #561/#617 writer claim: an instance retired by its
    /// engine's claim release (claim field drops first in
    /// `Engine`, before `<root>/.lock`) fails every later persist
    /// with an error — never a silent Ok — and cannot move
    /// term/role/floors backwards over a successor's persisted
    /// state. Reviewer probe shape (PROBE_ROLE): B bumps term to
    /// 2 and fences; retired A's persist landing last must
    /// refuse, leaving B's state exact.
    #[test]
    fn closed_instance_persist_fails_and_never_regresses() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let a = ReplState::new(root.clone(), ReplConfig::default()).expect("state a");
        a.set_role(Role::Leader).expect("a leader");
        // Engine A claimed the root, then dropped: the claim's
        // drop retires A and releases the slot.
        let claim_a = a.claim_writer().expect("a claims writer slot");
        drop(claim_a);
        // Retired arm alone: no successor has claimed or written
        // yet (owner free, seen == write_seq), so only the retired
        // flag can refuse this persist.
        assert!(
            a.persist_state().is_err(),
            "retired persist must refuse before any successor writes"
        );
        // Successor B opens the same root, claims, advances state.
        let b = ReplState::new(root.clone(), ReplConfig::default()).expect("state b");
        let _claim_b = b.claim_writer().expect("b claims writer slot");
        let t2 = b.bump_term().expect("bump term");
        b.set_role(Role::Fenced).expect("b fenced");
        b.set_applied(1094).expect("b applied");
        b.persist_state().expect("b persist");
        let want = state_file_text(&root);
        assert_eq!(
            state_file_u64(&root, "term"),
            t2,
            "B term persisted: {want}"
        );
        assert!(want.contains("role=fenced"), "B fence persisted: {want}");
        assert_eq!(
            state_file_u64(&root, "applied_seq"),
            1094,
            "B applied persisted: {want}"
        );
        // A's detached threads finish late: every persist class
        // refuses loudly (error, not Ok) and the file is untouched.
        assert!(a.persist_state().is_err(), "closed persist_state must Err");
        assert!(
            a.set_role(Role::Leader).is_err(),
            "closed set_role must Err"
        );
        assert!(a.bump_term().is_err(), "closed bump_term must Err");
        let after = state_file_text(&root);
        assert_eq!(after, want, "closed persist must not touch .repl_state");
        drop(b);
        let c = ReplState::new(root.clone(), ReplConfig::default()).expect("reopen");
        assert_eq!(c.term(), t2, "term must not regress on reopen");
        assert_eq!(c.role(), Role::Fenced, "fence must survive reopen");
        assert_eq!(c.persisted_applied_seq(), 1094);
        eprintln!(
            "closed_instance_persist cases examined: \
             N=4 (persist_state/set_role/bump_term refuse, reopen exact)"
        );
    }

    /// #617 writer claim: a second claim is refused (same `Arc`
    /// and separate instance alike); a successor built before the
    /// owner's last write is stale after the owner releases
    /// (claim and persists refused, file unchanged); dropping
    /// the claim then re-claiming the SAME `Arc` persists again.
    #[test]
    fn writer_claim_exclusive_stale_and_same_arc_reclaim() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("data");
        std::fs::create_dir_all(&root).expect("root");
        let a = ReplState::new(root.clone(), ReplConfig::default()).expect("state a");
        a.set_role(Role::Leader).expect("a leader");
        let claim_a = a.claim_writer().expect("a claims");
        // Same Arc, second engine: refused while claim lives.
        assert!(
            a.claim_writer().is_err(),
            "second claim by same Arc must refuse while owned"
        );
        // Separate instance on the owned root: claim + persist refused.
        let other = ReplState::new(root.clone(), ReplConfig::default()).expect("other");
        assert!(
            other.claim_writer().is_err(),
            "second engine claim on owned root must refuse"
        );
        assert!(
            other.set_role(Role::Fenced).is_err(),
            "non-owner persist must refuse while owned"
        );
        // Stale successor: built while A lives, A writes after its
        // load, A releases — successor is stale.
        let stale = ReplState::new(root.clone(), ReplConfig::default()).expect("stale");
        a.set_applied(500).expect("a applied 500");
        a.persist_state().expect("a persists as owner");
        let want = state_file_text(&root);
        drop(claim_a);
        assert!(
            stale.claim_writer().is_err(),
            "stale successor claim must refuse after owner wrote"
        );
        assert!(
            stale.persist_state().is_err(),
            "stale successor persist must refuse"
        );
        assert_eq!(
            state_file_text(&root),
            want,
            "refused stale writes must not touch .repl_state"
        );
        // Same-Arc reclaim after drop: retired clears on claim.
        let claim_a2 = a.claim_writer().expect("same Arc reclaim after drop");
        a.set_role(Role::Fenced)
            .expect("reclaimed Arc persists again");
        assert!(state_file_text(&root).contains("role=fenced"));
        drop(claim_a2);
        eprintln!(
            "writer_claim cases examined: \
             N=4 (same-Arc second claim, other-owner refuse, stale refuse, reclaim)"
        );
    }

    /// #561 lifecycle: the fence is closed-vs-open, not field-max:
    /// a live instance may legitimately persist DOWN moves —
    /// snapshot-install floor resets, snapshot-base identity,
    /// role transitions (unfence) — while a closed instance may
    /// not persist at all. Each case asserts the file really
    /// moved down on the live instance.
    #[test]
    fn newest_instance_legit_down_persists_are_allowed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let b = ReplState::new(root.clone(), ReplConfig::default()).expect("state b");
        b.set_applied(1094).expect("applied 1094");
        b.persist_state().expect("persist 1094");
        assert_eq!(state_file_u64(&root, "applied_seq"), 1094);
        // Case 1: snapshot-install style force-down of applied.
        b.force_set_applied_for_snapshot_install(50)
            .expect("force applied down (snapshot install)");
        assert_eq!(
            state_file_u64(&root, "applied_seq"),
            50,
            "owner force-down must persist"
        );
        // Case 2: snapshot base identity recorded (and re-recorded
        // at a lower seq by a later install).
        b.set_snapshot_base(80, 3, Some(0xA11CE))
            .expect("snap base 80");
        assert_eq!(state_file_u64(&root, "snap_base_seq"), 80);
        b.set_snapshot_base(50, 2, Some(0xB0B))
            .expect("snap base down to 50");
        assert_eq!(
            state_file_u64(&root, "snap_base_seq"),
            50,
            "owner snap-base down must persist"
        );
        // Case 3: role transition down/up (fence, then unfence) on
        // the owner persists in both directions.
        b.set_role(Role::Fenced).expect("fence");
        assert!(state_file_text(&root).contains("role=fenced"));
        b.set_role(Role::Leader).expect("unfence");
        assert!(
            state_file_text(&root).contains("role=leader"),
            "owner unfence must persist"
        );
        // Case 4: recovery rewind lowers every watermark at once
        // (`rewind_applied_for_recovery`, damaged-generation heal).
        b.rewind_applied_for_recovery(10).expect("rewind to 10");
        assert_eq!(
            state_file_u64(&root, "applied_seq"),
            10,
            "owner recovery rewind must persist"
        );
        assert_eq!(state_file_u64(&root, "synced_seq"), 10);
        eprintln!(
            "newest_instance_legit_down cases examined: \
             N=4 (force-down applied, snap-base down, unfence, recovery rewind)"
        );
    }

    /// #588/#609: SIGKILL-leftover `.repl_state.tmp.*` files are
    /// swept by the fresh `<root>/.lock` holder at engine open —
    /// never by `ReplState::new` (which runs before the lock in
    /// server startup and must delete nothing) — leaving
    /// `.repl_state` itself untouched.
    #[test]
    fn fresh_engine_open_sweeps_persist_tmp_leftovers() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let first = ReplState::new(root.clone(), ReplConfig::default()).expect("state 1");
        first.set_role(Role::Leader).expect("leader");
        let want = state_file_text(&root);
        drop(first);
        for i in 0..3 {
            std::fs::write(
                root.join(format!(".repl_state.tmp.{}.{}", std::process::id(), i)),
                "mode=manual\n",
            )
            .expect("leftover tmp");
        }
        // Constructing a bare state must NOT sweep (#609).
        let _bare = ReplState::new(root.clone(), ReplConfig::default()).expect("bare state");
        let still: Vec<String> = std::fs::read_dir(&root)
            .expect("read root")
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with(".repl_state.tmp"))
            .collect();
        assert_eq!(still.len(), 3, "bare ReplState::new must sweep nothing");
        drop(_bare);
        // Engine open takes the fresh writer lock and sweeps.
        let _engine = crate::Engine::open(&root).expect("engine open sweeps");
        let leftovers: Vec<String> = std::fs::read_dir(&root)
            .expect("read root")
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with(".repl_state.tmp"))
            .collect();
        assert_eq!(leftovers, Vec::<String>::new(), "sweep removes leftovers");
        assert_eq!(
            state_file_text(&root),
            want,
            "sweep must not touch .repl_state"
        );
        eprintln!("startup_sweeps_persist_tmp cases examined: N=3 leftovers swept");
    }
}
