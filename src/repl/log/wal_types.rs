use super::*;

/// Test-only fault injection for segment creation and truncation.
///
/// Compiled only in debug/test builds; the release server binary has no
/// hook at all (no env var, no code path). Stages:
/// 1 = after temp segment create, 2 = during zero-fill, 3 = after
/// preallocation before rename, 4 = after rename before dir fsync,
/// 5 = during truncate_after's keep-segment preallocation.
#[cfg(any(test, debug_assertions))]
pub(super) mod fault {
    use std::cell::Cell;

    // Thread-local so parallel unit tests cannot disarm each other's
    // fault. The release server has no such state at all.
    thread_local! {
        static STAGE: Cell<u8> = const { Cell::new(0) };
        static HITS: Cell<u64> = const { Cell::new(0) };
    }

    pub fn arm(stage: u8) {
        STAGE.with(|s| s.set(stage));
        HITS.with(|h| h.set(0));
    }
    pub fn disarm() {
        STAGE.with(|s| s.set(0));
    }
    pub fn hits() -> u64 {
        HITS.with(|h| h.get())
    }
    pub fn check(stage: u8) -> std::io::Result<()> {
        let armed = STAGE.with(|s| s.get() == stage);
        if armed {
            HITS.with(|h| h.set(h.get() + 1));
            return Err(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                format!("injected segment fault at stage {stage}"),
            ));
        }
        Ok(())
    }
}

/// Remove a file that was never published into the segment map and make
/// the removal durable. Used on every failed segment-creation path so a
/// partially preallocated file can never be reopened at its physical
/// size as if it held records (F5).
pub(super) fn unlink_and_sync_dir(dir: &Path, path: &Path) {
    match fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return,
    }
    let _ = crate::partition::sync_dir(dir);
}

/// A short (not pre-sized) segment changes its size on append, so its
/// commits need the full `fsync`. A pre-sized segment only overwrites
/// already-synced extents and can use `fdatasync`.
pub(super) fn wal_sync_mode(file: &File, presized: bool) -> std::io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        if presized {
            file.sync_data()
        } else {
            file.sync_all()
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = presized;
        file.sync_all()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalSync {
    Always,
    Batch,
    None,
}
impl WalSync {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "always" => Some(WalSync::Always),
            "batch" => Some(WalSync::Batch),
            "none" => Some(WalSync::None),
            _ => None,
        }
    }
    pub fn as_str(&self) -> &'static str {
        match self {
            WalSync::Always => "always",
            WalSync::Batch => "batch",
            WalSync::None => "none",
        }
    }
}

#[derive(Debug, Clone)]
pub struct WalConfig {
    pub segment_bytes: u64,
    pub sync: WalSync,
}
impl Default for WalConfig {
    fn default() -> Self {
        WalConfig {
            segment_bytes: 64 * 1024 * 1024,
            sync: WalSync::Batch,
        }
    }
}

pub(super) fn corrupt(msg: impl Into<String>) -> Error {
    Error::CorruptLog(msg.into())
}

/// Exponential backoff after a failed standby prefill: at least one
/// second (never more than one attempt per second), doubling each time,
/// capped at an hour (review N1).
pub(super) fn next_standby_backoff(prev_secs: u64) -> u64 {
    prev_secs.saturating_mul(2).clamp(1, 3600)
}

pub(super) fn standby_retry_delay(backoff_secs: u64) -> std::time::Duration {
    std::time::Duration::from_secs(backoff_secs.clamp(1, 3600))
}

/// A pre-sized, fsynced segment staged under a temporary name. Renaming
/// it into place at rotation is cheap; the 8/64 MiB zero-fill happens in
/// a background thread once the active segment is half full, off the
/// commit critical path (F8).
#[derive(Default)]
pub(super) struct StandbyState {
    pub(super) busy: bool,
    pub(super) path: Option<PathBuf>,
    /// Bumped by truncate/reset/close so a worker that finishes after
    /// those operations discards its staged file instead of leaving a
    /// `.wal-new-standby-*.tmp` orphan or reusing a stale path.
    pub(super) generation: u64,
    /// Exponential backoff after a failed prefill (ENOSPC/EFBIG): wait
    /// at least `1 << n` seconds before the next attempt, so a failing
    /// disk does not spawn one thread per append (review N1).
    pub(super) backoff_secs: u64,
    pub(super) last_failure: Option<std::time::Instant>,
    /// Set by close(); the worker must not stage a new file and drops
    /// any staged file before exiting (review N3).
    pub(super) closed: bool,
}

pub(super) struct WalInner {
    pub(super) dir: PathBuf,
    pub(super) config: WalConfig,
    pub(super) index: WalIndex,
    pub(super) segments: BTreeMap<u64, SegmentInfo>,
    pub(super) writer: Option<File>,
    pub(super) active_first: u64, // 0 = none open yet
    pub(super) active_len: u64,
    /// Whether the active segment is fully pre-sized. When false (a
    /// preallocation failed, e.g. ENOSPC/EFBIG), appends use the old
    /// grow-on-write path and commit sync is the full `fsync`; a later
    /// append retries the preallocation lazily, so the WAL recovers
    /// in-session once space returns (F3/F9).
    pub(super) presized: bool,
    /// Background-prepared successor segment (F8).
    pub(super) standby: Arc<Mutex<StandbyState>>,
    /// Appends since the last (failed) preallocation retry.
    pub(super) prealloc_retry_in: u32,
    pub(super) first_seq: u64, // first retained seq; equals base+1 when empty/reset
    pub(super) next_seq: u64,
    pub(super) last_seq: u64,
    /// Durable WAL base (#405 step 2), mirrored from the `BASE`
    /// header: `first_seq - 1 == base_seq` at all times, and
    /// `(base_term, base_leader)` is the exact frame identity at
    /// `base_seq` (0,0,0 only before the first record / manual mode).
    pub(super) base_seq: u64,
    pub(super) base_term: u64,
    pub(super) base_leader: u64,
    pub(super) dirty: bool,
    pub(super) dirty_seq: u64,
    pub(super) synced_seq: u64,
    pub(super) sync_in_flight: bool,
    /// First group-commit fsync failure, kept sticky until an explicit
    /// successful `sync()` (or disarming `fault_fsync`): committers
    /// waiting in `append` must fail loudly instead of being released
    /// as if durable, and `synced_seq` must not advance past the
    /// failed sync.
    pub(super) sync_error: Option<String>,
    /// Kind of the I/O error behind `sync_error`/`broken`, so later
    /// callers report the same cause (disk full or otherwise).
    pub(super) fail_kind: Option<std::io::ErrorKind>,
    /// Bumped by truncate/reset so a concurrently finishing fsync does
    /// not advance `synced_seq` past a seq written after the truncation.
    pub(super) sync_generation: u64,
    pub(super) closed: bool,
    /// Test-only fault injection (see `Wal::set_fault_fsync`): when set,
    /// explicit `sync()` and Always-mode fsyncs fail, simulating the
    /// "fsyncgate" disk failure Raft mode must fail-stop on.
    pub(super) fault_fsync: bool,
    /// Test-only fault injection affecting ONLY the sync that seals a
    /// segment during rotation (F-01). Unlike `fault_fsync`, group
    /// commit and `wait_synced` are unaffected, so an append that
    /// rotates must fail because of the rotation error itself; this
    /// makes the F-01 regression test fail against the old code,
    /// which swallowed the rotation sync error.
    pub(super) fault_rotation_fsync: bool,
    /// Test-only fault injection (#425): when set, cloning the writer
    /// for an off-lock group-commit fsync fails, simulating e.g.
    /// file-descriptor exhaustion at `try_clone`. The sync wave must
    /// fail exactly like a failed fsync (sticky `sync_error`, no
    /// `synced_seq` advance), never as a successful sync.
    pub(super) fault_clone: bool,
    /// Set when a partial `write_all` could not be rolled back at the
    /// segment tail: every further append fails until the WAL is
    /// truncated/reset or reopened (reopen truncates the torn tail).
    pub(super) broken: Option<String>,
}

impl WalInner {
    /// Kind of the sticky I/O failure.
    pub(super) fn kind(&self) -> std::io::ErrorKind {
        self.fail_kind.unwrap_or(std::io::ErrorKind::Other)
    }
}

pub struct Wal {
    pub(super) inner: Arc<Mutex<WalInner>>,
    /// Wakes the background flusher thread only. Appends signal this
    /// with `notify_one`: the flusher is the sole waiter, and waking
    /// every synced-seq waiter on every append (the old shared-condvar
    /// behaviour) turned concurrent committers into a thundering herd
    /// that re-checked and re-slept per append.
    pub(super) flusher_wake: Arc<Condvar>,
    /// Wakes committers blocked in `wait_synced` when a sync wave
    /// lands (or fails / closes). Signalled as a broadcast: every
    /// wave releases potentially all of its committers at once.
    pub(super) synced_wake: Arc<Condvar>,
    pub(super) flusher: Mutex<Option<std::thread::JoinHandle<()>>>,
    /// The at-most-one background zero-fill worker (F8). Tracked so
    /// close/truncate/reset can join it and cancel its staged file
    /// instead of leaving a detached thread and a temp file behind
    /// (review N3).
    pub(super) standby_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    pub dir: PathBuf,
    #[cfg(feature = "server")]
    pub(super) notify: Arc<tokio::sync::Notify>,
}

/// WAL base header file (issue #405 step 2): `<wal_dir>/BASE`.
pub(crate) const WAL_BASE_FILE: &str = "BASE";
