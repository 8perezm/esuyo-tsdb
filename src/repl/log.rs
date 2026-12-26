//! Write-ahead log: segmented, CRC32C-framed, contiguous `seq` from 1.
//!
//! Frame v3 (issue #405): `[len u32 LE][crc32c u32 LE][term u64]
//! [leader u64][seq u64][kind u8][payload]` (33-byte header) where
//! `len` counts bytes after the length field (minimum 29) and the CRC
//! covers `term..payload` (everything after the CRC field). `leader`
//! is the proposing leader's node id (`0` only for manual mode, which
//! has no u64 node id), so a Raft `LogId` reconstructs exactly from
//! the frame alone. Segments live in
//! `<wal_dir>/<first_seq:020>.seg` and rotate at `segment_bytes`.
//!
//! Frame format **version 3** sets bit 6 (`0x40`) of the kind byte on
//! every frame (bit 7, the v2 flag, is also set); frames without the
//! v3 bit are refused loudly — there is no compatibility with
//! pre-v3 formats (no users yet, worker-rules v4.12). The `Batch`
//! kind carries a whole statement in one frame under one CRC
//! (crash-atomic), with sub-entries encoded as
//! `[kind u8][len u32][payload]` (raw kind bytes, no version flag).
//!
//! `--wal-sync batch` is true group commit: the first committer that
//! finds no fsync in flight starts one immediately (no coalescing
//! delay); committers arriving while it runs wait on the wake condvar
//! for the *next* group and are released when their seq is synced.
//! Appends return only once their seq is durable.
//!
//! **Durable WAL base (issue #405 step 2).** The base seq — the last
//! seq no longer retained, with the exact `(term, leader)` of its
//! frame — lives in the checksummed `BASE` header file in the wal
//! dir, never only in memory. Invariant: `first_seq - 1 == base_seq`
//! (an empty WAL has `first_seq == next_seq == base_seq + 1` and
//! `last_seq == base_seq`). Every compaction that drops segments
//! writes the new base header FIRST (term/leader read from the last
//! frame about to be deleted), then unlinks; a crash between the
//! header and the unlink is swept at open. `reset_to` uses a
//! `resetting` header as its commit point, then rewrites `live`.
//! Truncation never moves the base. A missing header with segments
//! present, a CRC mismatch, or an invariant violation refuses the
//! open loudly — the base is never guessed.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use super::log_index::{IndexEntry, WalIndex};
use super::record::{decode_payload, encode_payload, kind_byte_of, LogRecord, RecordKind};
use crate::error::{Error, Result};

/// Test-only fault injection for segment creation and truncation.
///
/// Compiled only in debug/test builds; the release server binary has no
/// hook at all (no env var, no code path). Stages:
/// 1 = after temp segment create, 2 = during zero-fill, 3 = after
/// preallocation before rename, 4 = after rename before dir fsync,
/// 5 = during truncate_after's keep-segment preallocation.
#[cfg(any(test, debug_assertions))]
mod fault {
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

/// Arm a fault at one of the segment-creation stages (debug builds only).
#[cfg(any(test, debug_assertions))]
#[doc(hidden)]
pub fn set_segment_fault(stage: u8) {
    fault::arm(stage);
}
/// Remove an armed segment fault (debug builds only).
#[cfg(any(test, debug_assertions))]
#[doc(hidden)]
pub fn clear_segment_fault() {
    fault::disarm();
}
/// Number of times an armed fault fired (debug builds only).
#[cfg(any(test, debug_assertions))]
#[doc(hidden)]
pub fn segment_fault_hits() -> u64 {
    fault::hits()
}

/// Count of failed segment preallocations since process start. A failure
/// is never fatal now: appends fall back to the old grow-on-write path,
/// but operators need to see that the fast path is disabled.
static PREALLOC_WARNINGS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn note_prealloc_failure() {
    PREALLOC_WARNINGS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
}

/// Total failed preallocations in this process (metric backend).
pub fn prealloc_warn_count() -> u64 {
    PREALLOC_WARNINGS.load(std::sync::atomic::Ordering::SeqCst)
}

/// Grow a WAL segment to its full configured size with *real* zero writes
/// before it is used. On ext4 a fallocate'd range is an unwritten extent:
/// the first write to each block still updates extent metadata, which would
/// put the size/extent update back on the commit's fsync path. Writing zeros
/// in place allocates and initialises the extents once, up front; from then
/// on appends are in-place overwrites and a commit only needs `fdatasync`.
/// A file that is already full size needs no work (also after a torn-tail
/// truncation followed by a restart).
#[cfg(target_os = "linux")]
fn preallocate_segment(file: &File, logical_len: u64, segment_bytes: u64) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;

    if logical_len >= segment_bytes || file.metadata()?.len() >= segment_bytes {
        return Ok(());
    }
    // 8 MiB logical chunks: same total work as one big write, but
    // no huge kernel write and a bounded per-chunk fault-injection
    // point (F7/F8). The zeros come from a static buffer, NOT an
    // 8 MiB heap allocation per call: the background standby fill
    // holds this buffer across its whole sync_all, so every segment
    // rotation spiked live heap by 8 MiB (even for a 256 KiB
    // segment) for as long as the fill took — pure overhead, and it
    // made retained-memory measurement depend on fill timing (#335).
    static ZEROS: [u8; 64 * 1024] = [0u8; 64 * 1024];
    const CHUNK: u64 = 8 * 1024 * 1024;
    let mut at = logical_len;
    while at < segment_bytes {
        #[cfg(any(test, debug_assertions))]
        fault::check(2)?;
        let chunk_end = (at + CHUNK).min(segment_bytes);
        while at < chunk_end {
            let n = (chunk_end - at).min(ZEROS.len() as u64) as usize;
            file.write_all_at(&ZEROS[..n], at)?;
            at += n as u64;
        }
    }
    // One full fsync per segment, not per commit.
    file.sync_all()
}

#[cfg(not(target_os = "linux"))]
fn preallocate_segment(
    _file: &File,
    _logical_len: u64,
    _segment_bytes: u64,
) -> std::io::Result<()> {
    Ok(())
}

/// Remove a file that was never published into the segment map and make
/// the removal durable. Used on every failed segment-creation path so a
/// partially preallocated file can never be reopened at its physical
/// size as if it held records (F5).
fn unlink_and_sync_dir(dir: &Path, path: &Path) {
    match fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return,
    }
    let _ = crate::partition::sync_dir(dir);
}

/// Remove temporary segment files and `.seg` files that are not in the
/// in-memory segment map. Returns true if anything was removed (caller
/// must fsync the directory). This is what makes it safe to clear a
/// sticky `broken` after a failed segment creation (F5).
fn sweep_orphans(dir: &Path, segments: &BTreeMap<u64, SegmentInfo>) -> bool {
    let mut removed = false;
    let Ok(rd) = fs::read_dir(dir) else {
        return false;
    };
    for entry in rd.flatten() {
        let p = entry.path();
        let name = entry.file_name();
        let n = name.to_string_lossy();
        let is_tmp = n.starts_with(".wal-new-") && n.ends_with(".tmp");
        let is_orphan_seg = p.extension().map(|x| x == "seg").unwrap_or(false)
            && parse_segment_name(&n)
                .map(|first| !segments.contains_key(&first))
                .unwrap_or(false);
        if is_tmp || is_orphan_seg {
            match fs::remove_file(&p) {
                Ok(()) => removed = true,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => {}
            }
        }
    }
    removed
}

/// Clear the bytes a failed append may have left at the logical tail.
/// On Linux the segment is already full size: truncating and
/// re-preallocating it during rollback would issue large writes that
/// can fail again under the very limit (EFBIG/ENOSPC) that caused the
/// append failure. Zeroing just the partial frame keeps the logical
/// end clean; bytes past an EFBIG limit were never written.
#[cfg(target_os = "linux")]
fn rollback_tail(file: &File, start: u64, len: u64) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    let zeros = [0u8; 4096];
    let mut at = start;
    let end = start.saturating_add(len);
    while at < end {
        let n = (end - at).min(zeros.len() as u64) as usize;
        match file.write_all_at(&zeros[..n], at) {
            Ok(()) => at += n as u64,
            Err(e) if e.raw_os_error() == Some(libc::EFBIG) => return Ok(()),
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// A short (not pre-sized) segment changes its size on append, so its
/// commits need the full `fsync`. A pre-sized segment only overwrites
/// already-synced extents and can use `fdatasync`.
fn wal_sync_mode(file: &File, presized: bool) -> std::io::Result<()> {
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

fn corrupt(msg: impl Into<String>) -> Error {
    Error::CorruptLog(msg.into())
}

// --- CRC32C (Castagnoli, reflected, poly 0x82F63B78) -------------------
const fn build_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = i as u32;
        let mut j = 0;
        while j < 8 {
            if crc & 1 != 0 {
                crc = (crc >> 1) ^ 0x82F6_3B78;
            } else {
                crc >>= 1;
            }
            j += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}
static CRC_TABLE: [u32; 256] = build_table();

/// Slicing-by-8 tables derived from [`CRC_TABLE`]: `CRC_TABLES[k+1][i]`
/// is the effect of pushing byte `i` through `k + 1` additional
/// zero-shift steps, so eight data bytes can be folded into the CRC
/// with eight lookups instead of a byte-at-a-time loop. Startup scans
/// CRC every WAL frame, so this is several times faster on the
/// multi-gigabyte restart path; the byte loop remains for the tail.
const fn build_crc_tables() -> [[u32; 256]; 8] {
    let mut tables = [[0u32; 256]; 8];
    let mut i = 0usize;
    while i < 256 {
        tables[0][i] = CRC_TABLE[i];
        let mut j = 1usize;
        while j < 8 {
            let prev = tables[j - 1][i];
            tables[j][i] = CRC_TABLE[(prev & 0xFF) as usize] ^ (prev >> 8);
            j += 1;
        }
        i += 1;
    }
    tables
}
static CRC_TABLES: [[u32; 256]; 8] = build_crc_tables();

pub fn crc32c(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    let (chunks, remainder) = data.as_chunks::<8>();
    for chunk in chunks {
        // Reflected CRC: the next eight bytes XOR into the low word,
        // then each table folds one byte lane of the combined value.
        let x = crc ^ u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
        let y = u32::from_le_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]);
        crc = CRC_TABLES[7][(x & 0xFF) as usize]
            ^ CRC_TABLES[6][((x >> 8) & 0xFF) as usize]
            ^ CRC_TABLES[5][((x >> 16) & 0xFF) as usize]
            ^ CRC_TABLES[4][((x >> 24) & 0xFF) as usize]
            ^ CRC_TABLES[3][(y & 0xFF) as usize]
            ^ CRC_TABLES[2][((y >> 8) & 0xFF) as usize]
            ^ CRC_TABLES[1][((y >> 16) & 0xFF) as usize]
            ^ CRC_TABLES[0][((y >> 24) & 0xFF) as usize];
    }
    for &b in remainder {
        let idx = ((crc ^ u32::from(b)) & 0xFF) as usize;
        crc = CRC_TABLE[idx] ^ (crc >> 8);
    }
    crc ^ 0xFFFF_FFFF
}

#[derive(Debug, Clone)]
struct SegmentInfo {
    first_seq: u64,
    path: PathBuf,
    file_len: u64,
    last_seq: u64, // 0 when empty
}

/// Exponential backoff after a failed standby prefill: at least one
/// second (never more than one attempt per second), doubling each time,
/// capped at an hour (review N1).
fn next_standby_backoff(prev_secs: u64) -> u64 {
    prev_secs.saturating_mul(2).clamp(1, 3600)
}

fn standby_retry_delay(backoff_secs: u64) -> std::time::Duration {
    std::time::Duration::from_secs(backoff_secs.clamp(1, 3600))
}

/// A pre-sized, fsynced segment staged under a temporary name. Renaming
/// it into place at rotation is cheap; the 8/64 MiB zero-fill happens in
/// a background thread once the active segment is half full, off the
/// commit critical path (F8).
#[derive(Default)]
struct StandbyState {
    busy: bool,
    path: Option<PathBuf>,
    /// Bumped by truncate/reset/close so a worker that finishes after
    /// those operations discards its staged file instead of leaving a
    /// `.wal-new-standby-*.tmp` orphan or reusing a stale path.
    generation: u64,
    /// Exponential backoff after a failed prefill (ENOSPC/EFBIG): wait
    /// at least `1 << n` seconds before the next attempt, so a failing
    /// disk does not spawn one thread per append (review N1).
    backoff_secs: u64,
    last_failure: Option<std::time::Instant>,
    /// Set by close(); the worker must not stage a new file and drops
    /// any staged file before exiting (review N3).
    closed: bool,
}

struct WalInner {
    dir: PathBuf,
    config: WalConfig,
    index: WalIndex,
    segments: BTreeMap<u64, SegmentInfo>,
    writer: Option<File>,
    active_first: u64, // 0 = none open yet
    active_len: u64,
    /// Whether the active segment is fully pre-sized. When false (a
    /// preallocation failed, e.g. ENOSPC/EFBIG), appends use the old
    /// grow-on-write path and commit sync is the full `fsync`; a later
    /// append retries the preallocation lazily, so the WAL recovers
    /// in-session once space returns (F3/F9).
    presized: bool,
    /// Background-prepared successor segment (F8).
    standby: Arc<Mutex<StandbyState>>,
    /// Appends since the last (failed) preallocation retry.
    prealloc_retry_in: u32,
    first_seq: u64, // first retained seq; equals base+1 when empty/reset
    next_seq: u64,
    last_seq: u64,
    /// Durable WAL base (#405 step 2), mirrored from the `BASE`
    /// header: `first_seq - 1 == base_seq` at all times, and
    /// `(base_term, base_leader)` is the exact frame identity at
    /// `base_seq` (0,0,0 only before the first record / manual mode).
    base_seq: u64,
    base_term: u64,
    base_leader: u64,
    dirty: bool,
    dirty_seq: u64,
    synced_seq: u64,
    sync_in_flight: bool,
    /// First group-commit fsync failure, kept sticky until an explicit
    /// successful `sync()` (or disarming `fault_fsync`): committers
    /// waiting in `append` must fail loudly instead of being released
    /// as if durable, and `synced_seq` must not advance past the
    /// failed sync.
    sync_error: Option<String>,
    /// Kind of the I/O error behind `sync_error`/`broken`, so later
    /// callers report the same cause (disk full or otherwise).
    fail_kind: Option<std::io::ErrorKind>,
    /// Bumped by truncate/reset so a concurrently finishing fsync does
    /// not advance `synced_seq` past a seq written after the truncation.
    sync_generation: u64,
    closed: bool,
    /// Test-only fault injection (see `Wal::set_fault_fsync`): when set,
    /// explicit `sync()` and Always-mode fsyncs fail, simulating the
    /// "fsyncgate" disk failure Raft mode must fail-stop on.
    fault_fsync: bool,
    /// Test-only fault injection affecting ONLY the sync that seals a
    /// segment during rotation (F-01). Unlike `fault_fsync`, group
    /// commit and `wait_synced` are unaffected, so an append that
    /// rotates must fail because of the rotation error itself; this
    /// makes the F-01 regression test fail against the old code,
    /// which swallowed the rotation sync error.
    fault_rotation_fsync: bool,
    /// Test-only fault injection (#425): when set, cloning the writer
    /// for an off-lock group-commit fsync fails, simulating e.g.
    /// file-descriptor exhaustion at `try_clone`. The sync wave must
    /// fail exactly like a failed fsync (sticky `sync_error`, no
    /// `synced_seq` advance), never as a successful sync.
    fault_clone: bool,
    /// Set when a partial `write_all` could not be rolled back at the
    /// segment tail: every further append fails until the WAL is
    /// truncated/reset or reopened (reopen truncates the torn tail).
    broken: Option<String>,
}

impl WalInner {
    /// Kind of the sticky I/O failure.
    fn kind(&self) -> std::io::ErrorKind {
        self.fail_kind.unwrap_or(std::io::ErrorKind::Other)
    }

    /// Clone the writer for an off-lock fsync (#425). A failed clone
    /// (e.g. EMFILE from `try_clone`) or a missing writer while data
    /// is unsynced is a sync FAILURE: callers must route it through
    /// the same sticky-error path as a failed fsync and must not
    /// advance `synced_seq`. Mapping either to `Ok(None)` (the old
    /// `.ok()` + `None => Ok(())`) acked commits without any fsync.
    fn clone_writer_for_sync(&self) -> std::io::Result<File> {
        if self.fault_clone {
            return Err(std::io::Error::other(
                "injected wal writer clone failure (fault_clone)",
            ));
        }
        match self.writer.as_ref() {
            Some(w) => w.try_clone(),
            None => Err(std::io::Error::other(
                "wal writer unavailable for sync: missing writer with unsynced data",
            )),
        }
    }
}

/// Bit 7 of the frame kind byte: set on every format-version-2 frame.
pub const FRAME_VERSION_V2_FLAG: u8 = 0x80;
/// Bit 6 of the frame kind byte: set on every format-version-3 frame
/// (issue #405; the frame carries the proposing `leader` u64).
/// Decoders refuse frames without this bit.
pub const FRAME_VERSION_V3_FLAG: u8 = 0x40;
/// Smallest valid v3 frame body (`len` field): crc+term+leader+seq+kind.
const FRAME_V3_MIN_BODY: usize = 29;
/// Smallest valid v3 frame on the wire (`len` field included).
const FRAME_V3_MIN_WIRE: usize = 33;

pub struct Wal {
    inner: Arc<Mutex<WalInner>>,
    /// Wakes the background flusher thread only. Appends signal this
    /// with `notify_one`: the flusher is the sole waiter, and waking
    /// every synced-seq waiter on every append (the old shared-condvar
    /// behaviour) turned concurrent committers into a thundering herd
    /// that re-checked and re-slept per append.
    flusher_wake: Arc<Condvar>,
    /// Wakes committers blocked in `wait_synced` when a sync wave
    /// lands (or fails / closes). Signalled as a broadcast: every
    /// wave releases potentially all of its committers at once.
    synced_wake: Arc<Condvar>,
    flusher: Mutex<Option<std::thread::JoinHandle<()>>>,
    /// The at-most-one background zero-fill worker (F8). Tracked so
    /// close/truncate/reset can join it and cancel its staged file
    /// instead of leaving a detached thread and a temp file behind
    /// (review N3).
    standby_thread: Mutex<Option<std::thread::JoinHandle<()>>>,
    pub dir: PathBuf,
    #[cfg(feature = "server")]
    notify: Arc<tokio::sync::Notify>,
}

fn segment_name(first_seq: u64) -> String {
    format!("{first_seq:020}.seg")
}

fn parse_segment_name(name: &str) -> Option<u64> {
    let stem = name.strip_suffix(".seg")?;
    if stem.len() != 20 || !stem.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    stem.parse().ok()
}

/// WAL base header file (issue #405 step 2): `<wal_dir>/BASE`.
pub(crate) const WAL_BASE_FILE: &str = "BASE";

/// Durable WAL base (issue #405 step 2): the last seq no longer
/// retained, with the exact `(term, leader)` its frame carried, so
/// the base `LogId` is always reconstructible exactly — including
/// for a non-empty compacted WAL whose frame at `seq` is gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WalBase {
    pub seq: u64,
    pub term: u64,
    pub leader: u64,
    /// `resetting` while a `reset_to` advance is in flight: the
    /// header rename is the commit point, so a crash in that state
    /// completes the reset at open (sweep all segments, rewrite
    /// `live`) instead of resurrecting the pre-reset segments.
    pub resetting: bool,
}

impl WalBase {
    fn serialize(&self) -> String {
        let mut body = format!(
            "# esuyo-wal-base v1\nbase_seq={}\nbase_term={}\nbase_leader={}\nstate={}\n",
            self.seq,
            self.term,
            self.leader,
            if self.resetting { "resetting" } else { "live" }
        );
        let crc = crc32c(body.as_bytes());
        body.push_str(&format!("crc={crc:08x}\n"));
        body
    }

    fn parse(text: &str) -> Result<Self> {
        let bad = |what: &str| corrupt(format!("wal BASE header corrupt: {what}"));
        // The CRC line is last; everything before it is covered.
        let crc_at = text
            .rfind("\ncrc=")
            .map(|i| i + 1)
            .ok_or_else(|| bad("missing crc line"))?;
        let (body, crc_line) = text.split_at(crc_at);
        let crc_hex = crc_line
            .trim()
            .strip_prefix("crc=")
            .ok_or_else(|| bad("bad crc line"))?;
        if crc_hex.len() != 8 || !crc_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(bad("bad crc value"));
        }
        let stored = u32::from_str_radix(crc_hex, 16).map_err(|_| bad("bad crc value"))?;
        if crc32c(body.as_bytes()) != stored {
            return Err(bad("crc mismatch"));
        }
        let mut lines = body.lines();
        if lines.next() != Some("# esuyo-wal-base v1") {
            return Err(bad("bad header line"));
        }
        let (mut seq, mut term, mut leader, mut resetting) = (None, None, None, None);
        for line in lines {
            let num = |v: &str| {
                v.trim()
                    .parse::<u64>()
                    .map_err(|_| bad("bad numeric field"))
            };
            match line.strip_prefix("base_seq=") {
                Some(v) if seq.is_none() => seq = Some(num(v)?),
                _ => match line.strip_prefix("base_term=") {
                    Some(v) if term.is_none() => term = Some(num(v)?),
                    _ => match line.strip_prefix("base_leader=") {
                        Some(v) if leader.is_none() => leader = Some(num(v)?),
                        _ => match line.strip_prefix("state=") {
                            Some("live") if resetting.is_none() => resetting = Some(false),
                            Some("resetting") if resetting.is_none() => resetting = Some(true),
                            _ => return Err(bad(&format!("unexpected line {line:?}"))),
                        },
                    },
                },
            }
        }
        Ok(WalBase {
            seq: seq.ok_or_else(|| bad("missing base_seq"))?,
            term: term.ok_or_else(|| bad("missing base_term"))?,
            leader: leader.ok_or_else(|| bad("missing base_leader"))?,
            resetting: resetting.ok_or_else(|| bad("missing state"))?,
        })
    }
}

/// Read the BASE header: `Ok(None)` when the file is absent (a new
/// wal dir), a loud corruption error when present but unreadable.
pub(crate) fn read_base_header(dir: &Path) -> Result<Option<WalBase>> {
    match fs::read_to_string(dir.join(WAL_BASE_FILE)) {
        Ok(text) => Ok(Some(WalBase::parse(&text)?)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Publish a BASE header durably: staging write + fsync + rename +
/// directory fsync (manifest discipline). Deliberately NOT
/// `write_atomic_file`: its post-rename `UncertainPublish` wrapper
/// stringifies the io error and drops its kind, but the compaction
/// contract maps a directory-sync ENOSPC to disk-full (53100) — the
/// io error propagates here with its kind intact. Either on-disk
/// outcome of a failed post-rename sync is safe for every caller:
/// the new header may already be the directory entry (open sweeps
/// segments at/below it) or power loss reverts it (no segment has
/// been unlinked yet — the header always lands first).
fn write_base_header(dir: &Path, base: WalBase) -> Result<()> {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let tmp = dir.join(format!("BASE.tmp-{}-{n}", std::process::id()));
    let target = dir.join(WAL_BASE_FILE);
    let bytes = base.serialize();
    let staged = (|| -> std::io::Result<()> {
        let mut file = File::create(&tmp)?;
        file.write_all(bytes.as_bytes())?;
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp, &target)
    })();
    if let Err(e) = staged {
        let _ = fs::remove_file(&tmp);
        return Err(e.into());
    }
    crate::partition::sync_dir(dir)?;
    Ok(())
}

/// Write a `live` BASE header for a wal dir that has no writer of its
/// own (PITR opening an archived segment dir, test helpers writing
/// hand-built segment dirs). The caller owns deriving exact values;
/// this only publishes them durably.
pub(crate) fn write_live_base_header(dir: &Path, seq: u64, term: u64, leader: u64) -> Result<()> {
    write_base_header(
        dir,
        WalBase {
            seq,
            term,
            leader,
            resetting: false,
        },
    )
}

/// Checked frame-length field (audit F-13): `len` counts bytes
/// after the length prefix and must fit the `u32` wire field;
/// a body at or beyond 2^32 must error instead of truncating.
fn checked_frame_len(body_len: usize) -> Result<u32> {
    let total = body_len
        .checked_add(4)
        .ok_or_else(|| corrupt("wal frame length overflow"))?;
    u32::try_from(total).map_err(|_| corrupt("wal frame length exceeds u32 range"))
}

fn encode_frame(record: &LogRecord) -> Result<Vec<u8>> {
    let payload = encode_payload(&record.kind)?;
    let mut body = Vec::with_capacity(FRAME_V3_MIN_BODY + payload.len());
    body.extend_from_slice(&record.term.to_le_bytes());
    body.extend_from_slice(&record.leader.to_le_bytes());
    body.extend_from_slice(&record.seq.to_le_bytes());
    body.push(kind_byte_of(&record.kind) | FRAME_VERSION_V2_FLAG | FRAME_VERSION_V3_FLAG);
    body.extend_from_slice(&payload);
    let crc = crc32c(&body);
    let mut frame = Vec::with_capacity(8 + body.len());
    frame.extend_from_slice(&checked_frame_len(body.len())?.to_le_bytes());
    frame.extend_from_slice(&crc.to_le_bytes());
    frame.extend_from_slice(&body);
    Ok(frame)
}

struct Scanned {
    /// `(seq, entry)` of every valid frame, in seq order.
    records_index: Vec<(u64, IndexEntry)>,
    valid_len: u64,
    last_seq: u64,
}

fn scan_segment(
    path: &Path,
    first_seq: u64,
    is_last: bool,
    truncate_torn: bool,
) -> Result<Scanned> {
    let bytes = fs::read(path)?;
    let mut index: Vec<(u64, IndexEntry)> = Vec::new();
    let mut off: usize = 0;
    let mut last_seq = 0u64;
    let mut torn_at: Option<usize> = None;
    while off < bytes.len() {
        let start = off;
        if bytes.len() - off < 4 {
            torn_at = Some(start);
            break;
        }
        let len = u32::from_le_bytes([bytes[off], bytes[off + 1], bytes[off + 2], bytes[off + 3]])
            as usize;
        // len = crc(4)+term(8)+leader(8)+seq(8)+kind(1)+payload (v3)
        if !(FRAME_V3_MIN_BODY..=512 * 1024 * 1024).contains(&len) {
            // A short (21..29) frame whose CRC validates over its
            // body is a complete pre-v3 frame (e.g. a v2 WAL of only
            // Noop frames), not a torn write: hard error in EVERY
            // segment, never a torn tail that open would truncate
            // (issue #405 leader note 1). Zero-filled preallocation
            // tails (len 0) and CRC-invalid short bytes stay torn.
            if (21..FRAME_V3_MIN_BODY).contains(&len)
                && bytes.len() - off - 4 >= len
                && bytes.len() - off >= 8
            {
                let crc_stored = u32::from_le_bytes([
                    bytes[off + 4],
                    bytes[off + 5],
                    bytes[off + 6],
                    bytes[off + 7],
                ]);
                if crc32c(&bytes[off + 8..off + 4 + len]) == crc_stored {
                    return Err(corrupt(format!(
                        "segment {} at offset {start}: CRC-valid pre-v3 frame (len {len} < {FRAME_V3_MIN_BODY}); old WAL format refused, segment left intact",
                        path.display()
                    )));
                }
            }
            torn_at = Some(start);
            break;
        }
        if bytes.len() - off - 4 < len {
            torn_at = Some(start);
            break;
        }
        let crc_stored = u32::from_le_bytes([
            bytes[off + 4],
            bytes[off + 5],
            bytes[off + 6],
            bytes[off + 7],
        ]);
        let body = &bytes[off + 8..off + 4 + len];
        if crc32c(body) != crc_stored {
            torn_at = Some(start);
            break;
        }
        let term = u64::from_le_bytes(body[0..8].try_into().unwrap_or([0; 8]));
        let leader = u64::from_le_bytes(body[8..16].try_into().unwrap_or([0; 8]));
        let seq = u64::from_le_bytes(body[16..24].try_into().unwrap_or([0; 8]));
        let kind_byte = body[24];
        if kind_byte & FRAME_VERSION_V3_FLAG == 0 {
            // CRC-valid pre-v3 frame (the CRC check above passed):
            // a good CRC is not a torn write. Hard error in every
            // segment — never a torn tail open would truncate, and
            // never a guessed leader from a side map (#405).
            return Err(corrupt(format!(
                "segment {} seq {seq}: CRC-valid pre-v3 frame without leader flag; old WAL format refused, segment left intact",
                path.display()
            )));
        }
        let payload = &body[25..];
        // Validate payload now so corrupt sealed segments fail at open.
        if let Err(e) = decode_payload(kind_byte, payload) {
            torn_at = Some(start);
            if !is_last {
                return Err(corrupt(format!(
                    "segment {} seq {seq}: {e}",
                    path.display()
                )));
            }
            break;
        }
        if seq == 0 {
            torn_at = Some(start);
            break;
        }
        // Segment identity: first record seq must equal file first_seq.
        if index.is_empty() && seq != first_seq {
            return Err(corrupt(format!(
                "segment {} starts at seq {seq}, expected {first_seq}",
                path.display()
            )));
        }
        if let Some(&(prev, _)) = index.last() {
            if seq != prev + 1 {
                return Err(corrupt(format!(
                    "segment {} seq gap: {prev} then {seq}",
                    path.display()
                )));
            }
        }
        index.push((
            seq,
            IndexEntry {
                term,
                leader,
                segment_first: first_seq,
                offset: start as u64,
                total_len: (4 + len) as u64,
            },
        ));
        last_seq = seq;
        off += 4 + len;
    }
    if let Some(at) = torn_at {
        // A preallocated segment has a zero-filled tail past its logical
        // end. That is a valid end of records, not corruption, even for a
        // sealed segment; any nonzero torn bytes are still corruption.
        let zero_tail = bytes[at..].iter().all(|&b| b == 0);
        if !is_last && !zero_tail {
            return Err(corrupt(format!(
                "segment {} corrupt/torn at offset {at} (sealed segment)",
                path.display()
            )));
        }
        if truncate_torn && !zero_tail {
            let f = OpenOptions::new().write(true).open(path)?;
            f.set_len(at as u64)?;
            f.sync_all()?;
        }
        return Ok(Scanned {
            records_index: index,
            valid_len: at as u64,
            last_seq,
        });
    }
    Ok(Scanned {
        records_index: index,
        valid_len: bytes.len() as u64,
        last_seq,
    })
}

impl Wal {
    pub fn open(dir: impl AsRef<Path>, config: WalConfig) -> Result<Arc<Self>> {
        let dir = dir.as_ref().to_path_buf();
        let segment_bytes = config.segment_bytes;
        let existed = dir.exists();
        // #430: creation plus ALL of its syncs are one proven unit.
        // A wal dir that is new — or was left unproven by an earlier
        // failed attempt in this process — is registered unproven
        // before creation and cleared only after BOTH the inner
        // sync (`dir` itself) and the parent sync succeed; a
        // failure at either step (the inner sync was the #430 hole:
        // it returned before any marking, so the retry skipped the
        // parent sync) leaves the mark for the retry to re-sync.
        let needs_prove = !existed || crate::partition::entry_unproven(&dir);
        if needs_prove {
            crate::partition::mark_entry_unproven(&dir);
        }
        if let Err(e) = fs::create_dir_all(&dir) {
            if needs_prove {
                let _ = fs::remove_dir(&dir);
            }
            return Err(e.into());
        }
        // F-02: the directory (and a newly created parent entry for
        // it) must be synced before any segment creation inside it
        // can be acked durable; otherwise power loss can make the
        // whole WAL directory vanish while callers believed records
        // were synced.
        let mut dirs = vec![dir.clone()];
        if needs_prove {
            if let Some(parent) = dir.parent() {
                if !parent.as_os_str().is_empty() {
                    dirs.push(parent.to_path_buf());
                }
            }
        }
        crate::partition::prove_entry_unit(&dir, &dirs, || {
            let _ = fs::remove_dir(&dir);
        })?;
        // Discover segments.
        let mut seg_files: Vec<(u64, PathBuf)> = Vec::new();
        let mut removed_base_tmp = false;
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name_str = name.to_string_lossy();
            // Stale staging files from a crashed BASE publish are
            // never live headers: sweep them before resolving BASE.
            if name_str.starts_with("BASE.tmp-") {
                match fs::remove_file(entry.path()) {
                    Ok(()) => removed_base_tmp = true,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
                continue;
            }
            if let Some(n) = name.to_str().and_then(parse_segment_name) {
                seg_files.push((n, entry.path()));
            }
        }
        if removed_base_tmp {
            crate::partition::sync_dir(&dir)?;
        }
        seg_files.sort();
        // Resolve the durable WAL base (#405 step 2) BEFORE touching
        // any segment: a corrupt header refuses with every segment
        // byte-identical, and a `resetting` header (the reset_to
        // commit point landed, the segment sweep did not) completes
        // the reset now.
        let mut header = match read_base_header(&dir)? {
            Some(h) => h,
            None if !seg_files.is_empty() => {
                return Err(corrupt(format!(
                    "wal BASE header missing in {} but {} segment(s) are present; \
                     refusing to guess the WAL base",
                    dir.display(),
                    seg_files.len()
                )));
            }
            None => {
                // New/empty wal dir: create the genesis base durably.
                let h = WalBase {
                    seq: 0,
                    term: 0,
                    leader: 0,
                    resetting: false,
                };
                write_base_header(&dir, h)?;
                h
            }
        };
        if header.resetting {
            for (_, path) in &seg_files {
                match fs::remove_file(path) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
            }
            seg_files.clear();
            crate::partition::sync_dir(&dir)?;
            let live = WalBase {
                resetting: false,
                ..header
            };
            write_base_header(&dir, live)?;
            header = live;
        }
        // Remove zero-length trailing segment files (created but never written).
        let mut index = WalIndex::default();
        let mut segments: BTreeMap<u64, SegmentInfo> = BTreeMap::new();
        let mut removed_empty_segment = false;
        let mut prev_scanned: Option<u64> = None;
        for (i, (first, path)) in seg_files.iter().enumerate() {
            let is_last = i + 1 == seg_files.len();
            let meta_len = fs::metadata(path).map(|m| m.len()).unwrap_or(0);
            if meta_len == 0 && is_last {
                fs::remove_file(path)?;
                removed_empty_segment = true;
                continue;
            }
            let scanned = scan_segment(path, *first, is_last, true)?;
            let mut last = scanned.last_seq;
            if last == 0 {
                last = first.saturating_sub(1);
            }
            segments.insert(
                *first,
                SegmentInfo {
                    first_seq: *first,
                    path: path.clone(),
                    file_len: scanned.valid_len,
                    last_seq: last,
                },
            );
            // A seq gap between segments is not pushed; it is reported by
            // the contiguity check below. Any other refusal (a record
            // that follows its predecessor but does not fit the index)
            // is corruption, not a gap: fail the open loudly instead
            // of serving a WAL whose index silently lacks records
            // (#389).
            for (seq, entry) in scanned.records_index {
                let follows = prev_scanned.is_none_or(|prev| seq == prev + 1);
                let bad_offset = entry.offset;
                let pushed = index.push(seq, entry);
                if follows && !pushed {
                    return Err(corrupt(format!(
                        "wal segment {first} record {seq} refused by index at offset {bad_offset}"
                    )));
                }
                prev_scanned = Some(seq);
            }
        }
        if removed_empty_segment {
            crate::partition::sync_dir(&dir)?;
        }
        if sweep_orphans(&dir, &segments) {
            crate::partition::sync_dir(&dir)?;
        }
        // Crash window between a compaction's BASE write and its
        // unlinks (#405 step 2): whole segments at or below the base
        // are swept now. A segment straddling the base can never be
        // produced by the compaction protocol (the base is always a
        // segment boundary) — refuse rather than guess.
        let base_seq = header.seq;
        let mut swept_any = false;
        let swept: Vec<u64> = segments
            .iter()
            .filter(|(_, s)| s.last_seq <= base_seq && s.first_seq <= base_seq)
            .map(|(&f, _)| f)
            .collect();
        for (&f, s) in &segments {
            if f <= base_seq && s.last_seq > base_seq {
                return Err(corrupt(format!(
                    "wal BASE header base_seq {base_seq} cuts segment starting {f} \
                     (last seq {}); refusing to guess the WAL base",
                    s.last_seq
                )));
            }
        }
        for f in swept {
            if let Some(info) = segments.remove(&f) {
                match fs::remove_file(&info.path) {
                    Ok(()) => swept_any = true,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
            }
        }
        if swept_any {
            crate::partition::sync_dir(&dir)?;
            index.remove_before(base_seq.saturating_add(1));
        }
        // Invariant: first_seq - 1 == base_seq. An empty WAL rests
        // exactly at the base — this is the rule that replaces the
        // three startup floor repairs.
        let (first_seq, next_seq, last_seq) = if let Some((&f, _)) = segments.iter().next() {
            if f.checked_sub(1) != Some(base_seq) {
                return Err(corrupt(format!(
                    "wal BASE header base_seq {base_seq} does not match first retained \
                     seq {f}; refusing to guess the WAL base"
                )));
            }
            let last = segments
                .values()
                .map(|s| s.last_seq)
                .max()
                .unwrap_or(base_seq);
            (f, last + 1, last)
        } else {
            (base_seq + 1, base_seq + 1, base_seq)
        };
        // Contiguity across segments.
        if let Some(mut prev) = segments.keys().next().copied() {
            for &f in segments.keys().skip(1) {
                let prev_last = segments.get(&prev).map(|s| s.last_seq).unwrap_or(0);
                if f != prev_last + 1 {
                    return Err(corrupt(format!(
                        "wal segment gap: segment starting {f} follows last seq {prev_last}"
                    )));
                }
                prev = f;
            }
        }
        let (active_first, active_len, writer, presized) =
            if let Some((&f, info)) = segments.iter().last() {
                // Writes go to an explicit logical offset, not to the physical
                // end of the file. Preallocation failure is NON-FATAL (F3):
                // keep the writer at the logical end and fall back to the old
                // grow-on-write + fsync path until it can be retried.
                let mut file = OpenOptions::new().read(true).write(true).open(&info.path)?;
                let presized = match preallocate_segment(&file, info.file_len, segment_bytes) {
                    Ok(()) => true,
                    Err(e) => {
                        note_prealloc_failure();
                        if cfg!(any(test, debug_assertions)) {
                            eprintln!("warning: WAL preallocation deferred: {e}");
                        }
                        false
                    }
                };
                file.seek(SeekFrom::Start(info.file_len))?;
                (f, info.file_len, Some(file), presized)
            } else {
                (0, 0, None, true)
            };
        let wal = Arc::new(Wal {
            inner: Arc::new(Mutex::new(WalInner {
                dir: dir.clone(),
                config,
                index,
                segments,
                writer,
                active_first,
                active_len,
                presized,
                standby: Arc::new(Mutex::new(StandbyState::default())),
                prealloc_retry_in: 64,
                first_seq,
                next_seq,
                last_seq,
                base_seq: header.seq,
                base_term: header.term,
                base_leader: header.leader,
                dirty: false,
                dirty_seq: 0,
                synced_seq: last_seq,
                sync_in_flight: false,
                sync_error: None,
                fail_kind: None,
                sync_generation: 0,
                closed: false,
                fault_fsync: false,
                fault_rotation_fsync: false,
                fault_clone: false,
                broken: None,
            })),
            flusher_wake: Arc::new(Condvar::new()),
            synced_wake: Arc::new(Condvar::new()),
            flusher: Mutex::new(None),
            standby_thread: Mutex::new(None),
            dir,
            #[cfg(feature = "server")]
            notify: Arc::new(tokio::sync::Notify::new()),
        });
        wal.start_flusher();
        Ok(wal)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, WalInner> {
        match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    fn start_flusher(&self) {
        let inner = Arc::clone(&self.inner);
        let wake = Arc::clone(&self.flusher_wake);
        let synced_wake = Arc::clone(&self.synced_wake);
        let handle = std::thread::spawn(move || loop {
            let mut g = match inner.lock() {
                Ok(x) => x,
                Err(p) => p.into_inner(),
            };
            if g.closed {
                return;
            }
            // True group commit (Batch mode): if unsynced data exists and
            // no fsync is in flight, start one *immediately* — no timer
            // delay. The fsync itself runs on a cloned handle without
            // the inner lock, so appends are not blocked behind it;
            // committers wait on the condvar for their seq to sync.
            if matches!(g.config.sync, WalSync::Batch | WalSync::Always)
                && g.dirty_seq > g.synced_seq
                && !g.sync_in_flight
                && g.sync_error.is_none()
                && !g.fault_fsync
            {
                g.sync_in_flight = true;
                let target = g.dirty_seq;
                let generation = g.sync_generation;
                let writer_clone = g.clone_writer_for_sync();
                let fault = g.fault_fsync;
                let presized = g.presized;
                drop(g);
                // Capture the sync outcome: a failed fsync must NOT
                // advance `synced_seq` (that would release committers
                // believing unsynced data is durable). The error is
                // recorded sticky and surfaced to waiters instead.
                let sync_result: std::result::Result<(), std::io::Error> = if fault {
                    Err(std::io::Error::new(
                        std::io::ErrorKind::StorageFull,
                        "injected fsync failure (fault_fsync)",
                    ))
                } else {
                    match writer_clone {
                        Ok(mut w) => w
                            .flush()
                            .and_then(|()| wal_sync_mode(&w, presized))
                            .inspect(|()| crate::note_insert_fsync()),
                        Err(e) => Err(e),
                    }
                };
                let mut g = match inner.lock() {
                    Ok(x) => x,
                    Err(p) => p.into_inner(),
                };
                g.sync_in_flight = false;
                match sync_result {
                    Ok(()) => {
                        if g.sync_generation == generation && target > g.synced_seq {
                            g.synced_seq = target;
                        }
                        if g.dirty_seq <= g.synced_seq {
                            g.dirty = false;
                        }
                    }
                    Err(e) => {
                        if g.sync_generation == generation && g.sync_error.is_none() {
                            g.fail_kind = Some(e.kind());
                            g.sync_error = Some(e.to_string());
                        }
                    }
                }
                synced_wake.notify_all();
                continue;
            }
            // Nothing to sync (or a sync is already in flight on this
            // thread's previous iteration): wait for the next append.
            // The timeout is only a safety net for close(); appends
            // notify immediately, so it is not on the latency path.
            let (g2, _) = match wake.wait_timeout(g, Duration::from_millis(50)) {
                Ok(x) => x,
                Err(p) => p.into_inner(),
            };
            g = g2;
            if g.closed {
                return;
            }
        });
        if let Ok(mut slot) = self.flusher.lock() {
            *slot = Some(handle);
        }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }
    pub fn config(&self) -> WalConfig {
        self.lock().config.clone()
    }
    pub fn first_seq(&self) -> u64 {
        self.lock().first_seq
    }
    pub fn last_seq(&self) -> u64 {
        self.lock().last_seq
    }
    pub fn next_seq(&self) -> u64 {
        self.lock().next_seq
    }
    /// The durable WAL base `(seq, term, leader)` from the BASE
    /// header (#405 step 2): the exact identity of the last record
    /// no longer retained. Always `first_seq() - 1 == seq`.
    pub fn wal_base(&self) -> (u64, u64, u64) {
        let g = self.lock();
        (g.base_seq, g.base_term, g.base_leader)
    }
    /// Highest seq known durable on disk (fsynced) under the current
    /// sync policy. For `Batch`/`Always`, `append` returns only once
    /// this reaches the appended seq.
    pub fn synced_seq(&self) -> u64 {
        self.lock().synced_seq
    }

    /// Tokio notification woken on every append (leader streamer waits
    /// on this instead of polling). Server feature only.
    #[cfg(feature = "server")]
    pub fn append_notify(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.notify)
    }

    #[cfg(feature = "server")]
    fn notify_append_waiters(&self) {
        self.notify.notify_waiters();
    }
    #[cfg(not(feature = "server"))]
    fn notify_append_waiters(&self) {}

    /// Wake manual-mode streamer tasks so they re-check the applied
    /// watermark (a record becomes shippable when leader apply
    /// advances `applied_seq`, which does not append to the WAL).
    pub(crate) fn wake_streamers(&self) {
        self.notify_append_waiters();
    }

    pub fn term_at(&self, seq: u64) -> Option<u64> {
        self.lock().index.get(seq).map(|e| e.term)
    }

    /// `(term, leader)` stored in the frame at `seq` (frame v3, #405):
    /// the exact pair a Raft `LogId` for that seq must carry.
    pub fn term_leader_at(&self, seq: u64) -> Option<(u64, u64)> {
        self.lock().index.get(seq).map(|e| (e.term, e.leader))
    }

    pub fn segment_infos(&self) -> Vec<(u64, u64, u64)> {
        // (first_seq, last_seq, file_len)
        self.lock()
            .segments
            .values()
            .map(|s| (s.first_seq, s.last_seq, s.file_len))
            .collect()
    }

    /// Logical WAL bytes (sum of segment logical ends). This is the
    /// number retention enforces and the number the metric reports;
    /// the active segment may be physically larger because of F8/F7
    /// preallocation.
    pub fn logical_bytes(&self) -> u64 {
        self.lock().segments.values().map(|s| s.file_len).sum()
    }

    /// Stage the successor segment's zero-fill in a background thread
    /// once the active segment is half full. Rotation then only renames
    /// the prepared file (plus a directory fsync), removing the ~80 ms
    /// zero-fill from the WAL-lock critical path (F8).
    ///
    /// Physical footprint bound (review N2): the worker keeps at most
    /// one staged file, so the *idle* footprint of the active+standby
    /// pair is bounded by ~2x `segment_bytes`. A sealed segment stays
    /// until retention compacts it; that is bounded by the retention
    /// setting, not by this worker.
    fn maybe_prepare_standby(&self, g: &WalInner) {
        if !g.presized || g.active_len.saturating_mul(2) < g.config.segment_bytes {
            return;
        }
        let st = g.standby.clone();
        let (dir, seg_bytes, generation) = {
            let mut s = st.lock().unwrap_or_else(|p| p.into_inner());
            if s.busy || s.path.is_some() || s.closed {
                return;
            }
            // N1: after a failed prefill (ENOSPC/EFBIG), never attempt
            // more than once per second, and back off exponentially
            // (1, 2, 4, ... seconds, capped at an hour). Without this,
            // every append respawns a worker and the counter runs away.
            if let Some(last) = s.last_failure {
                if last.elapsed() < standby_retry_delay(s.backoff_secs) {
                    return;
                }
            }
            s.busy = true;
            (g.dir.clone(), g.config.segment_bytes, s.generation)
        };
        let handle = std::thread::spawn(move || {
            static SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let temp = dir.join(format!(
                ".wal-new-standby-{}-{}.tmp",
                std::process::id(),
                SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            ));
            let res = (|| -> std::io::Result<()> {
                let f = OpenOptions::new()
                    .create_new(true)
                    .read(true)
                    .write(true)
                    .open(&temp)?;
                preallocate_segment(&f, 0, seg_bytes)?;
                f.sync_all()
            })();
            let mut s = st.lock().unwrap_or_else(|p| p.into_inner());
            s.busy = false;
            // N3: a truncate/reset/close that ran while we were filling
            // invalidates this generation; drop the temp file rather
            // than staging a stale segment or leaving an orphan.
            let cancelled = s.closed || s.generation != generation;
            match res {
                Ok(()) if !cancelled => {
                    s.path = Some(temp);
                    s.backoff_secs = 0;
                    s.last_failure = None;
                }
                Ok(()) => {
                    let _ = fs::remove_file(&temp);
                }
                Err(_) => {
                    note_prealloc_failure();
                    s.last_failure = Some(std::time::Instant::now());
                    s.backoff_secs = next_standby_backoff(s.backoff_secs);
                    let _ = fs::remove_file(&temp);
                }
            }
        });
        // Keep at most one tracked worker: the `busy` flag above already
        // prevents a second live one, so any previous handle is finished
        // and joining it is immediate.
        if let Ok(mut slot) = self.standby_thread.lock() {
            if let Some(old) = slot.take() {
                let _ = old.join();
            }
            *slot = Some(handle);
        }
    }

    /// Cancel any in-flight standby worker and drop its staged file.
    /// Callers hold the WAL inner lock, which serialises this with
    /// `maybe_prepare_standby` (so no handle is stored after we join).
    fn cancel_standby(&self, g: &mut WalInner, close: bool) {
        {
            let mut s = g.standby.lock().unwrap_or_else(|p| p.into_inner());
            s.generation = s.generation.wrapping_add(1);
            if let Some(p) = s.path.take() {
                let _ = fs::remove_file(&p);
            }
            if close {
                s.closed = true;
            }
            // Clear backoff so a reopened/truncated WAL can try again
            // immediately rather than inheriting an old failure streak.
            s.backoff_secs = 0;
            s.last_failure = None;
        }
        if let Ok(mut slot) = self.standby_thread.lock() {
            if let Some(h) = slot.take() {
                let _ = h.join();
            }
        }
    }

    fn open_segment_locked(g: &mut WalInner, first_seq: u64) -> Result<()> {
        // F5: create the segment under a temporary name. Only after the
        // zero-fill, the segment fsync and the directory fsync do we rename
        // it into its final `.seg` name. A failure at any step removes the
        // temporary file, so no orphan is ever visible to a later append
        // (and a crash leaves at most a `.wal-new-*.tmp`, which open and
        // truncate_after sweep). The logical offset of a brand-new segment
        // is ALWAYS 0, never `metadata().len()`.
        static TEMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = g.dir.join(segment_name(first_seq));
        if path.exists() {
            if g.segments.contains_key(&first_seq) {
                return Err(corrupt(format!(
                    "wal segment {first_seq} already exists in the segment map"
                )));
            }
            // Orphan from an older binary / earlier failed creation.
            unlink_and_sync_dir(&g.dir, &path);
        }
        // Prefer a segment staged by the background thread (F8): its
        // zero-fill and file fsync are already done, so rotation only
        // pays for the rename + directory fsync.
        let staged = match g.standby.lock() {
            Ok(mut s) => s.path.take(),
            Err(p) => p.into_inner().path.take(),
        };
        let fresh_temp = || {
            g.dir.join(format!(
                ".wal-new-{}-{}-{}.tmp",
                std::process::id(),
                first_seq,
                TEMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            ))
        };
        // A truncate/reset orphan sweep may have removed a staged file
        // while the standby still held its path; fall back to creating
        // a fresh temporary segment in that case.
        let mut from_standby = false;
        let mut opened = None;
        let temp = if let Some(p) = staged {
            match OpenOptions::new().read(true).write(true).open(&p) {
                Ok(f) => {
                    from_standby = true;
                    opened = Some(f);
                    p
                }
                Err(_) => fresh_temp(),
            }
        } else {
            fresh_temp()
        };
        let mut file = match opened {
            Some(f) => f,
            None => OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(&temp)?,
        };
        #[cfg(any(test, debug_assertions))]
        if let Err(e) = fault::check(1) {
            unlink_and_sync_dir(&g.dir, &temp);
            return Self::fail_segment_open(g, first_seq, Error::Io(e));
        }
        let mut presized = true;
        let prealloc_res = if from_standby {
            Ok(())
        } else {
            preallocate_segment(&file, 0, g.config.segment_bytes)
        };
        if prealloc_res.is_err() {
            note_prealloc_failure();
            // Degrade gracefully: a short segment is still appendable
            // in place with the old grow-on-write + fsync path (F3/F9).
            drop(file);
            unlink_and_sync_dir(&g.dir, &temp);
            presized = false;
            file = match OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(&temp)
            {
                Ok(f) => f,
                Err(e2) => return Self::fail_segment_open(g, first_seq, Error::Io(e2)),
            };
        }
        #[cfg(any(test, debug_assertions))]
        if let Err(e) = fault::check(3) {
            drop(file);
            unlink_and_sync_dir(&g.dir, &temp);
            return Self::fail_segment_open(g, first_seq, Error::Io(e));
        }
        // The zero-filled extents must be durable before the directory
        // entry becomes durable and before any frame is written into it.
        if let Err(e) = file.sync_all() {
            drop(file);
            unlink_and_sync_dir(&g.dir, &temp);
            return Self::fail_segment_open(g, first_seq, Error::Io(e));
        }
        if let Err(e) = fs::rename(&temp, &path) {
            drop(file);
            unlink_and_sync_dir(&g.dir, &temp);
            return Self::fail_segment_open(g, first_seq, Error::Io(e));
        }
        #[cfg(any(test, debug_assertions))]
        if let Err(e) = fault::check(4) {
            drop(file);
            unlink_and_sync_dir(&g.dir, &path);
            return Self::fail_segment_open(g, first_seq, Error::Io(e));
        }
        if let Err(e) = crate::partition::sync_dir(&g.dir) {
            drop(file);
            unlink_and_sync_dir(&g.dir, &path);
            return Self::fail_segment_open(g, first_seq, e);
        }
        file.seek(SeekFrom::Start(0))?;
        g.writer = Some(file);
        g.active_first = first_seq;
        g.active_len = 0;
        g.presized = presized;
        g.prealloc_retry_in = 64;
        g.segments.insert(
            first_seq,
            SegmentInfo {
                first_seq,
                path,
                file_len: 0,
                last_seq: first_seq.saturating_sub(1),
            },
        );
        if g.segments.len() == 1 && g.index.is_empty() {
            g.first_seq = first_seq;
        }
        Ok(())
    }

    /// A failed segment creation must never leave a writer or an entry in
    /// the segment map: the file was removed (or never visible), so the
    /// only safe state is sticky-broken with no active segment. Orphan
    /// sweep in `truncate_after`/`reset_to` clears `broken` safely.
    fn fail_segment_open(g: &mut WalInner, _first_seq: u64, e: Error) -> Result<()> {
        let msg = format!("wal segment creation failed: {e}");
        g.fail_kind = Some(match &e {
            Error::Io(io) => io.kind(),
            _ => std::io::ErrorKind::Other,
        });
        g.broken = Some(msg.clone());
        g.sync_error = Some(msg);
        g.writer = None;
        Err(e)
    }

    /// Append a new record with the next seq. Returns the stored record.
    ///
    /// Under `WalSync::Batch` this waits (group commit) until the
    /// record's seq is fsynced before returning, so a statement that
    /// returns success is durable; concurrent committers coalesce into
    /// the fsync already in flight or the next one. Under `Always` the
    /// same group commit applies on this leader path (`append_at`
    /// keeps its inline sync). Under `None` it returns after the OS
    /// write.
    pub fn append(&self, kind: RecordKind, term: u64) -> Result<LogRecord> {
        self.append_with_leader(kind, term, 0)
    }

    /// [`Self::append`] with an explicit proposing-leader node id
    /// stamped into the v3 frame (Raft paths; manual mode uses
    /// [`Self::append`], whose leader is `0` — it has no u64 id).
    pub fn append_with_leader(
        &self,
        kind: RecordKind,
        term: u64,
        leader: u64,
    ) -> Result<LogRecord> {
        let (record, sync_mode) = {
            let mut g = self.lock();
            if g.closed {
                return Err(Error::Repl("wal is closed".into()));
            }
            let seq = g.next_seq;
            let record = LogRecord::new_with_leader(seq, term, leader, kind);
            let sync_mode = g.config.sync;
            // Phase 7b: leader-side appends group-commit under both
            // Batch and Always (the flusher fsyncs without the inner
            // lock held; concurrent committers coalesce). `append_at`
            // on the replica/Raft-storage path keeps inline sync.
            self.append_locked(&mut g, &record, false)?;
            (record, sync_mode)
        };
        if matches!(sync_mode, WalSync::Batch | WalSync::Always) {
            self.wait_synced(record.seq)?;
        }
        Ok(record)
    }

    /// Append a record WITHOUT waiting for the group fsync: write the
    /// frame, index it and notify the flusher, then return. The
    /// caller waits afterwards via [`Self::wait_synced_through`],
    /// which is what lets several committers share one fsync wave
    /// (manual group commit, the group-commit design notes).
    ///
    /// Failure semantics mirror [`Self::append`]'s append step: an
    /// error from `append_locked` may still have indexed the record
    /// (the `WalSync::Always` + `fault_fsync` path returns after
    /// indexing); callers distinguish "indexed but failed" from
    /// "nothing logged" by comparing [`Self::last_seq`] against the
    /// value before the call, exactly like `log_and_apply_locked`.
    pub fn append_no_wait(&self, kind: RecordKind, term: u64) -> Result<LogRecord> {
        self.append_no_wait_with_leader(kind, term, 0)
    }

    /// [`Self::append_no_wait`] with an explicit leader node id
    /// stamped into the v3 frame (see [`Self::append_with_leader`]).
    pub fn append_no_wait_with_leader(
        &self,
        kind: RecordKind,
        term: u64,
        leader: u64,
    ) -> Result<LogRecord> {
        let mut g = self.lock();
        if g.closed {
            return Err(Error::Repl("wal is closed".into()));
        }
        let record = LogRecord::new_with_leader(g.next_seq, term, leader, kind);
        self.append_locked(&mut g, &record, false)?;
        Ok(record)
    }

    /// Block until `synced_seq >= seq`. Errors (rather than hanging or
    /// falsely succeeding) when the background fsync failed, the
    /// segment write path is broken, or the WAL is closed first. The
    /// flusher is kicked on every timeout as a safety net; in practice
    /// appends notify it immediately and completion notifies us.
    fn wait_synced(&self, seq: u64) -> Result<()> {
        let mut g = self.lock();
        loop {
            if g.synced_seq >= seq {
                return Ok(());
            }
            if g.fault_fsync {
                return Err(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::StorageFull,
                    "injected fsync failure (fault_fsync)",
                )));
            }
            if let Some(m) = &g.broken {
                return Err(Error::Io(std::io::Error::new(g.kind(), m.clone())));
            }
            if let Some(m) = &g.sync_error {
                return Err(Error::Io(std::io::Error::new(
                    g.kind(),
                    format!("wal fsync failed: {m}"),
                )));
            }
            if g.closed {
                return Err(Error::Repl("wal closed while waiting for sync".to_string()));
            }
            // Inline sync leader: when no fsync wave is in flight,
            // this committer runs the wave itself instead of waking
            // the flusher thread and sleeping on a condvar for it.
            // The thread-hop cost two condvar wakeups (here and back)
            // per statement — at low concurrency that dominated the
            // fsync itself. The claim is the same `sync_in_flight`
            // flag the flusher uses, the fsync runs off-lock on a
            // cloned writer, and waiters arriving mid-wave keep
            // coalescing exactly as before; a waiter whose seq lands
            // past this wave's target simply becomes the next leader.
            // Failure recording mirrors the flusher exactly (sticky
            // `sync_error`, no `synced_seq` advance, generation guard
            // against a concurrent truncate/reset).
            if matches!(g.config.sync, WalSync::Batch | WalSync::Always)
                && g.dirty_seq > g.synced_seq
                && !g.sync_in_flight
                && g.sync_error.is_none()
                && !g.fault_fsync
                && g.broken.is_none()
            {
                g.sync_in_flight = true;
                let target = g.dirty_seq;
                let generation = g.sync_generation;
                let writer_clone = g.clone_writer_for_sync();
                let presized = g.presized;
                drop(g);
                let sync_result: std::result::Result<(), std::io::Error> = match writer_clone {
                    Ok(mut w) => w
                        .flush()
                        .and_then(|()| wal_sync_mode(&w, presized))
                        .inspect(|()| crate::note_insert_fsync()),
                    Err(e) => Err(e),
                };
                let mut g2 = self.lock();
                g2.sync_in_flight = false;
                match sync_result {
                    Ok(()) => {
                        if g2.sync_generation == generation && target > g2.synced_seq {
                            g2.synced_seq = target;
                        }
                        if g2.dirty_seq <= g2.synced_seq {
                            g2.dirty = false;
                        }
                    }
                    Err(e) => {
                        if g2.sync_generation == generation && g2.sync_error.is_none() {
                            g2.fail_kind = Some(e.kind());
                            g2.sync_error = Some(e.to_string());
                        }
                    }
                }
                self.synced_wake.notify_all();
                g = g2;
                continue;
            }
            let (g2, _) = match self.synced_wake.wait_timeout(g, Duration::from_millis(100)) {
                Ok(x) => x,
                Err(p) => p.into_inner(),
            };
            g = g2;
            // Safety kick in case the flusher missed a notification.
            self.flusher_wake.notify_one();
        }
    }

    /// Block until `seq` is durable (fsynced) under the current sync
    /// policy, group-committing through the background flusher
    /// exactly like [`Self::append`]. Errors promptly on an injected
    /// fsync fault, a sticky flusher failure, or close — never
    /// releases early. Used by the Raft log store so its appends
    /// share one off-lock fsync wave instead of taking a second,
    /// lock-held `sync_all` after the flusher's.
    pub fn wait_synced_through(&self, seq: u64) -> Result<()> {
        self.wait_synced(seq)
    }

    /// Append a record with an explicit seq (replica path). Idempotent for
    /// already-present seqs: returns Ok(false) if seq already stored with
    /// the same term.
    pub fn append_at(&self, record: &LogRecord) -> Result<bool> {
        let mut g = self.lock();
        if g.closed {
            return Err(Error::Repl("wal is closed".into()));
        }
        if record.seq < g.next_seq {
            if let Some(e) = g.index.get(record.seq) {
                if e.term != record.term || e.leader != record.leader {
                    return Err(corrupt(format!(
                        "seq {} (term,leader) mismatch: stored ({},{}), incoming ({},{})",
                        record.seq, e.term, e.leader, record.term, record.leader
                    )));
                }
                return Ok(false);
            }
            // seq < first retained (compacted away): treat as present.
            if record.seq < g.first_seq {
                return Ok(false);
            }
            return Err(Error::LogGap(format!(
                "seq {} below next {} but not retained",
                record.seq, g.next_seq
            )));
        }
        if record.seq > g.next_seq {
            return Err(Error::LogGap(format!(
                "expected seq {}, got {}",
                g.next_seq, record.seq
            )));
        }
        self.append_locked(&mut g, record, true)?;
        Ok(true)
    }

    fn append_locked(
        &self,
        g: &mut WalInner,
        record: &LogRecord,
        inline_always_sync: bool,
    ) -> Result<()> {
        if let Some(m) = &g.broken {
            return Err(Error::Io(std::io::Error::new(g.kind(), m.clone())));
        }
        // F1 (durability audit): a sticky flusher `sync_error` means
        // the tail of this WAL is NOT durable (an fsync wave failed
        // with EIO/ENOSPC and `synced_seq` never advanced past it).
        // Refuse further appends instead of growing a page-cache-only
        // tail that callers could ack as durable: the leader/Raft
        // paths surface this immediately (and `sync()` /
        // `truncate_after` / reopen clear the error), the manual
        // replica path ends its session without acking, so
        // `--ack-mode replicas=N` can never rest on unsynced bytes.
        if let Some(m) = &g.sync_error {
            return Err(Error::Io(std::io::Error::new(
                g.kind(),
                format!("wal fsync previously failed; refusing appends until sync/reopen: {m}"),
            )));
        }
        let frame = encode_frame(record)?;
        let frame_len = frame.len() as u64;
        let need_rotate = g.active_first != 0
            && g.active_len > 0
            // The index holds 4-byte frame offsets.
            && (g.active_len + frame_len > g.config.segment_bytes
                || g.active_len > u64::from(u32::MAX));
        if g.active_first == 0 || need_rotate {
            // Sync & close current before rotating. F-01: a failed
            // rotation sync must fail this append BEFORE the new
            // segment is opened or the record written — otherwise
            // the flusher would later advance `synced_seq` past the
            // never-synced sealed segment and ack the record as
            // durable when power loss can still lose it. Restore
            // the writer and fail-stop (broken) so no later append
            // can slip past the unsynced sealed segment either.
            if let Some(mut w) = g.writer.take() {
                let sync_res: std::io::Result<()> = if g.fault_fsync || g.fault_rotation_fsync {
                    Err(std::io::Error::new(
                        std::io::ErrorKind::StorageFull,
                        "injected fsync failure (rotation sync)",
                    ))
                } else {
                    w.flush().and_then(|()| wal_sync_mode(&w, g.presized))
                };
                match sync_res {
                    Ok(()) => {
                        crate::note_insert_fsync();
                        drop(w);
                        // F1: a sealed segment must be byte-identical in
                        // form to what the previous binary writes: shrink
                        // its preallocated zero slack to the logical end
                        // and fsync BEFORE the successor becomes active.
                        // Only the active segment keeps a zero tail.
                        //
                        // N4 durability argument (why both rotation
                        // fsyncs are kept): the `wal_sync_mode` above
                        // makes the sealed record *bytes* durable before
                        // the successor opens (F-01: otherwise a crash
                        // could acknowledge a record that only lived in
                        // the page cache). This `sync_all` after
                        // `set_len` makes the truncate *metadata*
                        // durable; skipping it can resurrect the zero
                        // slack after a crash, breaking the sealed-format
                        // invariant. They cover different things, so
                        // neither is redundant. The `insert_fsync_count`
                        // counter records the first sync; the metadata
                        // sync is deliberately not counted (it is not an
                        // INSERT data sync). No fsync removed.
                        if g.presized {
                            let sealed = g.dir.join(segment_name(g.active_first));
                            let logical_len = g.active_len;
                            let shrink = (|| -> std::io::Result<()> {
                                let f = OpenOptions::new().write(true).open(&sealed)?;
                                f.set_len(logical_len)?;
                                f.sync_all()
                            })();
                            if let Err(e) = shrink {
                                let msg = e.to_string();
                                g.fail_kind = Some(e.kind());
                                g.sync_error = Some(format!("wal segment shrink failed: {msg}"));
                                g.broken = Some(format!("wal segment shrink failed: {msg}"));
                                return Err(Error::Io(e));
                            }
                        }
                    }
                    Err(e) => {
                        let msg = e.to_string();
                        g.fail_kind = Some(e.kind());
                        g.sync_error = Some(format!("wal segment rotation sync failed: {msg}"));
                        g.broken = Some(format!("wal segment rotation sync failed: {msg}"));
                        g.writer = Some(w);
                        return Err(Error::Io(e));
                    }
                }
            }
            Self::open_segment_locked(g, record.seq)?;
        }
        // F9: retry the fast path lazily. A failed preallocation no
        // longer poisons the WAL: writes use fsync until the retry
        // succeeds once space comes back.
        if !g.presized {
            g.prealloc_retry_in = g.prealloc_retry_in.saturating_sub(1);
            if g.prealloc_retry_in == 0 {
                let logical = g.active_len;
                let seg_bytes = g.config.segment_bytes;
                let res = match g.writer.as_mut() {
                    Some(w) => preallocate_segment(w, logical, seg_bytes),
                    None => Ok(()),
                };
                match res {
                    Ok(()) => g.presized = true,
                    Err(_) => {
                        note_prealloc_failure();
                        g.prealloc_retry_in = 64;
                    }
                }
            }
        }
        let seg_first = g.active_first;
        let offset = g.active_len;
        let entry = IndexEntry {
            term: record.term,
            leader: record.leader,
            segment_first: seg_first,
            offset,
            total_len: frame_len,
        };
        // Refuse before writing if the index cannot take this record
        // (#389): in release builds a silently ignored `push` refusal
        // would ack a frame the index then lacks, so reads would meet
        // a hole where an acked record should be. This is an internal
        // invariant (seq follows the last indexed one, the offset
        // follows the segment's last frame -- or starts a new segment
        // -- and fits the index's 4-byte offsets, all checked above),
        // so a refusal here means the in-memory state has diverged
        // from disk; fail-stop like the other invariant breaks
        // instead of writing an unindexable frame. Reopen rescans the
        // segment and rebuilds a consistent index.
        if !g.index.can_push(record.seq, entry) {
            let msg = format!(
                "wal index would refuse seq {} at offset {offset} in segment {seg_first}",
                record.seq
            );
            g.fail_kind = Some(std::io::ErrorKind::InvalidData);
            g.broken = Some(msg.clone());
            return Err(corrupt(msg));
        }
        let write_res = (|| -> std::io::Result<()> {
            let w = g
                .writer
                .as_mut()
                .ok_or_else(|| std::io::Error::other("wal writer missing"))?;
            // The segment is pre-sized, so append at the logical end rather
            // than the physical (full-size) end.
            w.seek(SeekFrom::Start(offset))?;
            w.write_all(&frame)
        })();
        if let Err(e) = write_res {
            // Partial frame at the segment tail (e.g. ENOSPC mid-write):
            // roll the file back to `offset` so later appends (and the
            // in-memory index, which has not advanced) stay consistent.
            // If the rollback itself fails, mark the WAL broken: all
            // further appends error until truncate/reset/reopen.
            let msg = e.to_string();
            let path = g.dir.join(segment_name(seg_first));
            g.writer.take();
            let recovered = (|| -> std::io::Result<()> {
                #[cfg(target_os = "linux")]
                {
                    // The segment is already full size. Clear only the
                    // partial frame and keep the file size intact: a
                    // truncate + re-preallocate here would issue writes
                    // past the failing limit and poison the WAL.
                    let f = OpenOptions::new().write(true).open(&path)?;
                    rollback_tail(&f, offset, frame_len)?;
                    f.sync_all()?;
                }
                #[cfg(not(target_os = "linux"))]
                {
                    let f = OpenOptions::new().write(true).open(&path)?;
                    f.set_len(offset)?;
                    f.sync_all()?;
                }
                let mut wf = OpenOptions::new().read(true).write(true).open(&path)?;
                wf.seek(SeekFrom::Start(offset))?;
                g.writer = Some(wf);
                Ok(())
            })();
            if let Err(rb) = recovered {
                g.fail_kind = Some(e.kind());
                g.broken = Some(format!(
                    "wal write failed ({msg}); segment tail rollback to {offset} also failed ({rb})"
                ));
            }
            return Err(Error::Io(e));
        }
        g.active_len += frame_len;
        if let Some(info) = g.segments.get_mut(&seg_first) {
            info.file_len = g.active_len;
            info.last_seq = record.seq;
        }
        let indexed = g.index.push(record.seq, entry);
        if !indexed {
            // Unreachable while `can_push` above mirrors `push`, but
            // never silently continue in release builds either (the
            // debug_assert this replaces was compiled out): the frame
            // is on disk but unindexed, so fail-stop and let a reopen
            // rescan rebuild the index (#389).
            let msg = format!(
                "wal index refused seq {} at offset {offset} in segment {seg_first}",
                record.seq
            );
            g.fail_kind = Some(std::io::ErrorKind::InvalidData);
            g.broken = Some(msg.clone());
            return Err(corrupt(msg));
        }
        g.last_seq = record.seq;
        g.next_seq = record.seq + 1;
        if record.seq < g.first_seq {
            g.first_seq = record.seq;
        }
        g.dirty = true;
        g.dirty_seq = record.seq;
        self.maybe_prepare_standby(g);
        match g.config.sync {
            WalSync::Always => {
                if g.fault_fsync {
                    return Err(Error::Io(std::io::Error::new(
                        std::io::ErrorKind::StorageFull,
                        "injected fsync failure (fault_fsync)",
                    )));
                }
                if inline_always_sync {
                    let presized = g.presized;
                    // #425: a missing writer here must fail the append,
                    // not advance `synced_seq` past an unsynced record.
                    // (Unreachable while the write above succeeded, but
                    // the unavailable handle must never map to success.)
                    let w = g.writer.as_mut().ok_or_else(|| {
                        std::io::Error::other(
                            "wal writer unavailable for sync: missing writer with unsynced data",
                        )
                    })?;
                    w.flush()?;
                    wal_sync_mode(w, presized)?;
                    g.synced_seq = record.seq;
                    g.dirty = false;
                }
                // Otherwise (`append` leader path): the group-commit
                // flusher fsyncs off-lock and `append` waits for
                // `synced_seq`, so concurrent Always committers share
                // one fsync instead of serialising inline syncs under
                // the WAL lock (Phase 7b).
            }
            WalSync::Batch => {
                // The flusher group-commits immediately. Leader
                // `append` callers wait for synced_seq before
                // applying; replica (`append_at`) callers MUST wait
                // via `wait_synced_through` before applying/acking
                // (F1: the manual-replication follower waits once
                // per Entries frame, so a whole frame shares one
                // fsync wave). `append_at` alone never implies
                // durability under Batch.
            }
            WalSync::None => {
                g.synced_seq = record.seq;
                g.dirty = false;
            }
        }
        // Wake the flusher only on the replica (`append_at`) path:
        // leader appends (`append` / `append_no_wait`) are always
        // followed by `wait_synced` on the appending thread, which
        // claims the sync wave inline (see `wait_synced`). Notifying
        // the flusher there too would race that claim — the flusher
        // often wins, reintroducing the two thread hops the inline
        // leader exists to remove. The flusher's 50 ms timeout loop
        // remains as the safety net for any wave nobody waits on.
        if inline_always_sync {
            self.flusher_wake.notify_one();
        }
        self.notify_append_waiters();
        Ok(())
    }

    pub fn read_at(&self, seq: u64) -> Result<Option<LogRecord>> {
        // Hold the lock across the file read, not just the index
        // lookup: a concurrent truncate_after (e.g. a Raft follower
        // healing a divergent tail) shortens segment files under the
        // lock, and a lock-free read_exact at the old offset would
        // fail with EOF ("failed to fill whole buffer") — which Raft
        // storage surfaces as a fatal error.
        let g = self.lock();
        let (seg_first, offset, total_len) = match g.index.get(seq) {
            Some(e) => (e.segment_first, e.offset, e.total_len),
            None => {
                if seq < g.first_seq || seq > g.last_seq {
                    return Ok(None);
                }
                return Err(Error::LogGap(format!("seq {seq} missing from wal index")));
            }
        };
        let path = g.dir.join(segment_name(seg_first));
        let mut file = File::open(&path)?;
        file.seek(SeekFrom::Start(offset))?;
        let mut buf = vec![0u8; total_len as usize];
        file.read_exact(&mut buf)?;
        drop(g);
        decode_frame(&buf)
    }

    /// Raw stored frame bytes for seqs in `from_seq..=to_seq_inclusive`,
    /// present seqs only: stops at the first missing seq (like
    /// [`Self::read_from`]), and is empty when `from_seq` is outside the
    /// retained range. One file open per segment run and one span read
    /// per run (frames of a run are contiguous on disk, in seq order),
    /// instead of an open+seek+read per record in [`Self::read_at`].
    /// The WAL lock is held across the reads for the same
    /// truncate-race protection as `read_at`, so the bytes returned are
    /// exactly the frames the decode path would have decoded — callers
    /// that only need the payload bytes (Raft replication fetch, the
    /// manual streamer shipping frames verbatim) skip the
    /// decode+re-encode round trip entirely. Every frame's length and
    /// CRC32C are still validated here (the cheap part of
    /// `decode_frame`): a torn/bit-rotted frame indexed before a write
    /// failure must not ship verbatim to a follower, which would
    /// poison it on an undecodable record that the old per-record
    /// decode path simply refused. Payload decoding stays with the
    /// caller (`decode_frame`/`entry_to_record`).
    pub fn read_range_raw(&self, from_seq: u64, to_seq_inclusive: u64) -> Result<Vec<Vec<u8>>> {
        let g = self.lock();
        if from_seq > to_seq_inclusive {
            return Ok(Vec::new());
        }
        match g.index.get(from_seq) {
            Some(_) => {}
            None => {
                if from_seq < g.first_seq || from_seq > g.last_seq {
                    return Ok(Vec::new());
                }
                return Err(Error::LogGap(format!(
                    "seq {from_seq} missing from wal index"
                )));
            }
        }
        // Collect the contiguous present prefix, grouped into runs of
        // one segment in file order, walking the index cursor so each
        // record costs one length decode instead of a fresh segment
        // search plus a whole-block re-decode per record (#389).
        let mut runs: Vec<(u64, Vec<(u64, usize)>)> = Vec::new();
        let mut last_yielded: Option<u64> = None;
        for (seq, e) in g.index.cursor(from_seq, to_seq_inclusive) {
            let total_len = usize::try_from(e.total_len)
                .map_err(|_| corrupt(format!("seq {seq} frame length overflow")))?;
            match runs.last_mut() {
                Some((seg, items)) if *seg == e.segment_first => {
                    items.push((e.offset, total_len));
                }
                _ => runs.push((e.segment_first, vec![(e.offset, total_len)])),
            }
            last_yielded = Some(seq);
        }
        // The cursor stops at `to_seq_inclusive`, past the last seq,
        // or at a hole. Past the last seq is a normal stop; a hole
        // inside the retained range is the same LogGap `read_at`
        // raises. (The initial `get(from_seq)` above guarantees at
        // least the first record is present.)
        if let Some(last) = last_yielded {
            if last < to_seq_inclusive && last < g.last_seq {
                return Err(Error::LogGap(format!(
                    "seq {} missing from wal index",
                    last + 1
                )));
            }
        }
        let mut out: Vec<Vec<u8>> = Vec::new();
        for (seg_first, items) in &runs {
            // Span from the first frame's offset to the last frame's
            // end (frames are appended contiguously, so this is also
            // the sum of the run's frame lengths).
            let first_off = items[0].0;
            let (last_off, last_len) = items[items.len() - 1];
            let span_len = usize::try_from(last_off + last_len as u64 - first_off)
                .map_err(|_| corrupt("wal raw read span overflow"))?;
            let path = g.dir.join(segment_name(*seg_first));
            let mut file = File::open(&path)?;
            file.seek(SeekFrom::Start(first_off))?;
            let mut buf = vec![0u8; span_len];
            file.read_exact(&mut buf)?;
            for &(offset, len) in items {
                let rel = (offset - first_off) as usize;
                let frame = &buf[rel..rel + len];
                if !raw_frame_structurally_valid(frame) {
                    return Err(corrupt(format!(
                        "seq {} raw frame failed length/CRC validation",
                        from_seq + out.len() as u64
                    )));
                }
                out.push(frame.to_vec());
            }
        }
        Ok(out)
    }

    /// Visit every record with seq in `[from, to]` by reading each WAL
    /// segment once and decoding the indexed frames in place.
    ///
    /// `read_at` deliberately reopens the segment file per record so it
    /// never holds a stale handle across a concurrent truncate; that is
    /// correct for point reads but disastrous for a startup scan: a node
    /// whose WAL was never compacted can have tens of thousands of
    /// records in one segment (measured on a killed node: ~12.7k), and
    /// 12.7k `open`+`seek`+`read` calls took ~129 s on a loaded host —
    /// far past the harness' 40 s "did not listen" timeout. Here the WAL
    /// lock is held for the whole visit, so no truncate can race and a
    /// single `fs::read` per segment is equally safe and ~1000x fewer
    /// syscalls.
    pub fn for_each_in_range<F>(&self, from: u64, to: u64, mut visit: F) -> Result<()>
    where
        F: FnMut(LogRecord),
    {
        let g = self.lock();
        // Walk the index cursor (one length decode per record, one
        // segment search per segment) instead of a `get` per record,
        // and read each segment file once, as before (#389). A hole
        // or the end of the retained range stops the scan quietly,
        // exactly as the per-record `get` loop did.
        let mut cur_seg: Option<u64> = None;
        let mut path = PathBuf::new();
        let mut bytes: Vec<u8> = Vec::new();
        for (seq, entry) in g.index.cursor(from.max(g.first_seq), to) {
            if cur_seg != Some(entry.segment_first) {
                path = g.dir.join(segment_name(entry.segment_first));
                bytes = fs::read(&path)?;
                cur_seg = Some(entry.segment_first);
            }
            let start = entry.offset as usize;
            let end = start.saturating_add(entry.total_len as usize);
            if end > bytes.len() {
                return Err(corrupt(format!(
                    "wal segment {} truncated at seq {seq}",
                    path.display()
                )));
            }
            if let Some(rec) = decode_frame(&bytes[start..end])? {
                visit(rec);
            }
        }
        Ok(())
    }

    /// Records with seq in `(after, ..]` up to `max`, stopping at the first
    /// missing seq. `after = 0` reads from the first retained seq if the
    /// caller asks with `from_first` semantics handled by caller choice:
    /// pass `after = first_seq-1`.
    pub fn read_from(&self, after: u64, max: usize) -> Result<Vec<LogRecord>> {
        let mut out = Vec::new();
        let mut seq = after.saturating_add(1);
        loop {
            if out.len() >= max {
                break;
            }
            match self.read_at(seq)? {
                Some(r) => {
                    out.push(r);
                    seq += 1;
                }
                None => break,
            }
        }
        Ok(out)
    }

    pub fn read_range(&self, from_seq: u64, to_seq_inclusive: u64) -> Result<Vec<LogRecord>> {
        let mut out = Vec::new();
        let mut seq = from_seq;
        while seq <= to_seq_inclusive {
            match self.read_at(seq)? {
                Some(r) => {
                    out.push(r);
                    seq += 1;
                }
                None => {
                    return Err(Error::LogGap(format!(
                        "seq {seq} missing in range {from_seq}..={to_seq_inclusive}"
                    )))
                }
            }
        }
        Ok(out)
    }

    /// Test-only fault injection: when enabled, fsyncs fail with an I/O
    /// error (simulating a dead disk / fsyncgate). Only compiled under
    /// `cfg(test)` or the `fault-inject` feature; production binaries
    /// never arm it. Raft mode must fail-stop when a sync fails.
    #[cfg(any(test, feature = "fault-inject"))]
    pub fn set_fault_fsync(&self, on: bool) {
        {
            let mut g = self.lock();
            g.fault_fsync = on;
            if !on {
                // Disarming the injected fault also clears a sticky
                // group-commit failure it caused, so the flusher can
                // retry the unsynced tail.
                g.sync_error = None;
            }
        }
        self.flusher_wake.notify_one();
        self.synced_wake.notify_all();
    }

    #[cfg(any(test, feature = "fault-inject"))]
    pub fn fault_fsync_enabled(&self) -> bool {
        self.lock().fault_fsync
    }

    /// Arm a failure of ONLY the segment-closing sync during rotation
    /// (F-01). Group commit and `wait_synced` stay healthy, so a test
    /// can prove the failing append is rejected by the rotation fix
    /// itself rather than by the general fsync fault.
    #[cfg(any(test, feature = "fault-inject"))]
    pub fn set_fault_rotation_fsync(&self, on: bool) {
        self.lock().fault_rotation_fsync = on;
    }

    /// Arm a failure of the writer clone used by group-commit fsyncs
    /// (#425), simulating e.g. EMFILE at `try_clone`. The sync wave
    /// must fail like a failed fsync: sticky `sync_error`, no
    /// `synced_seq` advance. Disarming clears a sticky failure the
    /// clone fault caused (mirrors `set_fault_fsync`).
    #[cfg(any(test, feature = "fault-inject"))]
    pub fn set_fault_clone(&self, on: bool) {
        {
            let mut g = self.lock();
            g.fault_clone = on;
            if !on {
                g.sync_error = None;
            }
        }
        self.flusher_wake.notify_one();
        self.synced_wake.notify_all();
    }

    #[cfg(any(test, feature = "fault-inject"))]
    pub fn fault_clone_enabled(&self) -> bool {
        self.lock().fault_clone
    }

    pub fn sync(&self) -> Result<()> {
        let mut g = self.lock();
        if g.fault_fsync {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                "injected fsync failure (fault_fsync)",
            )));
        }
        // F6: with no writer there is nothing to sync. Advancing
        // `synced_seq` here would ack an unsynced tail (snapshot
        // capture / Raft startup call this).
        // #425: with a dirty/unsynced tail and no writer, `Ok(())`
        // would tell those callers the tail is durable when no fsync
        // ran at all — fail like a failed fsync instead. With nothing
        // unsynced, no writer is a clean no-op as before.
        if g.writer.is_none() && (g.dirty_seq > g.synced_seq || g.last_seq > g.synced_seq) {
            return Err(Error::Io(std::io::Error::other(
                "wal writer unavailable for sync: missing writer with unsynced data",
            )));
        }
        let presized = g.presized;
        let mut synced = false;
        if let Some(w) = g.writer.as_mut() {
            w.flush()?;
            wal_sync_mode(w, presized)?;
            crate::note_insert_fsync();
            synced = true;
        }
        if synced {
            g.dirty = false;
            g.synced_seq = g.last_seq;
            g.sync_error = None;
        }
        Ok(())
    }

    /// Truncate everything after `seq` (divergent-tail removal).
    /// Truncation never moves the durable base (#405 step 2): a
    /// `seq` below the base clamps to the base, i.e. the WAL empties
    /// with `first_seq == last_seq + 1 == base_seq + 1`.
    pub fn truncate_after(&self, seq: u64) -> Result<()> {
        let mut g = self.lock();
        let seq = seq.max(g.base_seq);
        if seq >= g.last_seq {
            // Still sweep orphans: an earlier failed segment creation
            // may have left one even when there is nothing to truncate.
            // A no-op truncate must not reset the standby backoff (N1).
            sweep_orphans(&g.dir, &g.segments);
            return Ok(());
        }
        // N3: cancel any background zero-fill and drop its staged file
        // before rewriting segments (a stale rename could resurrect a
        // segment that truncate just deleted).
        self.cancel_standby(&mut g, false);
        g.writer.take();
        let keep_seg = g.index.get(seq).map(|e| e.segment_first);
        let new_len_in_keep: Option<u64> = g.index.get(seq).map(|e| e.offset + e.total_len);
        let seg_firsts: Vec<u64> = g.segments.keys().copied().collect();
        let seg_bytes = g.config.segment_bytes;
        let mut io_err: Option<std::io::Error> = None;

        // 1. Truncate the kept segment to the logical end only. The
        // zero-fill happens LAST (step 5): a failure there is then only
        // a lost optimisation, not a state-machine corruption (F4/F6).
        let mut truncated_len = None;
        if let (Some(kf), Some(nl)) = (keep_seg, new_len_in_keep) {
            let path = g.dir.join(segment_name(kf));
            match (|| -> std::io::Result<()> {
                let f = OpenOptions::new().write(true).open(&path)?;
                f.set_len(nl)?;
                f.sync_all()
            })() {
                Ok(()) => truncated_len = Some(nl),
                Err(e) => io_err = Some(e),
            }
        }
        // 2. Delete later (or all) segments, and any orphan files not
        // present in the in-memory map. Clearing `broken` is only safe
        // once these are gone (F5).
        let mut deleted_any = false;
        for f in &seg_firsts {
            if keep_seg.map(|kf| *f > kf).unwrap_or(true) {
                let path = g.dir.join(segment_name(*f));
                match fs::remove_file(&path) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => {
                        if io_err.is_none() {
                            io_err = Some(e);
                        }
                    }
                }
                deleted_any = true;
                g.segments.remove(f);
            }
        }
        deleted_any |= sweep_orphans(&g.dir, &g.segments);
        if deleted_any || truncated_len.is_some() {
            if let Err(e) = crate::partition::sync_dir(&g.dir) {
                if io_err.is_none() {
                    io_err = Some(std::io::Error::other(e.to_string()));
                }
            }
        }

        // 3. Commit the logical state unconditionally, even on an I/O
        // error: index, writer, active_len, last_seq and next_seq always
        // agree with what is on disk. Never leave writer=None with stale
        // offsets (F4).
        g.index.truncate_after(seq);
        if let (Some(kf), Some(nl)) = (keep_seg, truncated_len) {
            if let Some(info) = g.segments.get_mut(&kf) {
                info.file_len = nl;
                info.last_seq = seq;
            }
            g.active_first = kf;
            g.active_len = nl;
            let path = g.dir.join(segment_name(kf));
            match OpenOptions::new().read(true).write(true).open(&path) {
                Ok(mut w) => {
                    let _ = w.seek(SeekFrom::Start(nl));
                    g.writer = Some(w);
                }
                Err(e) => {
                    if io_err.is_none() {
                        io_err = Some(e);
                    }
                }
            }
        } else {
            g.active_first = 0;
            g.active_len = 0;
            g.writer = None;
            g.first_seq = seq + 1;
        }
        g.last_seq = seq;
        g.next_seq = seq + 1;
        g.dirty = false;
        g.dirty_seq = seq;
        g.synced_seq = seq;
        g.sync_error = None;
        g.broken = None;
        g.sync_generation = g.sync_generation.wrapping_add(1);

        // 4. Re-extend the kept segment last. Failure is non-fatal: the
        // segment stays appendable on the old grow-on-write path and a
        // later append retries (F9). An earlier I/O error is still
        // reported, but with consistent state and sticky `broken`.
        g.presized = false;
        g.prealloc_retry_in = 64;
        if let Some(e) = io_err.as_ref() {
            g.fail_kind = Some(e.kind());
            g.broken = Some(format!("wal truncate_after failed: {e}"));
            g.sync_error = Some(format!("wal truncate_after failed: {e}"));
        } else if truncated_len.is_some() {
            #[cfg(any(test, debug_assertions))]
            let injected = fault::check(5).is_err();
            #[cfg(not(any(test, debug_assertions)))]
            let injected = false;
            let logical = g.active_len;
            if injected {
                note_prealloc_failure();
            } else if let Some(w) = g.writer.as_mut() {
                match preallocate_segment(w, logical, seg_bytes) {
                    Ok(()) => g.presized = true,
                    Err(_) => note_prealloc_failure(),
                }
            }
        }
        match io_err {
            Some(e) => Err(e.into()),
            None => Ok(()),
        }
    }

    /// Delete whole segments whose last seq is < `before_seq`.
    ///
    /// Every compaction that drops segments FIRST writes the new
    /// durable base (#405 step 2, sonnet change): `BASE =
    /// (new_first_seq - 1, term/leader of the frame about to be
    /// deleted)`, fsynced before any unlink, so the invariant
    /// `first_seq - 1 == base_seq` holds on disk at every instant
    /// and the base LogId stays exact even for a non-empty
    /// compacted WAL. A crash between the header write and the
    /// unlinks is swept at open. A compaction that drops nothing
    /// never touches the header (and never moves the floor of an
    /// empty WAL).
    pub fn compact_before(&self, before_seq: u64) -> Result<()> {
        let mut g = self.lock();
        let to_delete: Vec<u64> = g
            .segments
            .values()
            .filter(|s| s.last_seq < before_seq)
            .map(|s| s.first_seq)
            .collect();
        let mut deleted_any = false;
        let mut advanced: Option<(u64, u64, u64)> = None;
        if !to_delete.is_empty() {
            // The new base is the last seq before the first RETAINED
            // segment; its frame is still indexed here, before any
            // removal, so its (term, leader) is exact. Retained =
            // not unlinked below: the active segment is never
            // unlinked even when `before_seq` is past its last seq
            // (review #463 — deriving the base from "not in
            // to_delete" alone found no retained segment in that
            // shape, skipped the header, and the next open refused
            // the directory). The Raft purge reaches exactly that
            // shape when applied == last_seq (before == last+1).
            if let Some(&new_first) = g
                .segments
                .keys()
                .find(|f| **f == g.active_first || !to_delete.contains(f))
            {
                let new_base = new_first - 1;
                if new_base > g.base_seq {
                    let (term, leader) = g
                        .index
                        .get(new_base)
                        .map(|e| (e.term, e.leader))
                        .unwrap_or((g.base_term, g.base_leader));
                    write_base_header(
                        &g.dir,
                        WalBase {
                            seq: new_base,
                            term,
                            leader,
                            resetting: false,
                        },
                    )?;
                    advanced = Some((new_base, term, leader));
                }
            }
        }
        for f in to_delete {
            if g.active_first == f {
                continue;
            }
            if let Some(info) = g.segments.get(&f) {
                // F-04: propagate deletion failures and sync the
                // directory afterwards so a "purged" segment cannot
                // resurrect after power loss (purge ordering in
                // raft.rs relies on the marker-before-deletion
                // sequence being power-loss safe too).
                let path = info.path.clone();
                match fs::remove_file(&path) {
                    Ok(()) => {}
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => return Err(e.into()),
                }
                g.segments.remove(&f);
                deleted_any = true;
            }
        }
        if deleted_any {
            crate::partition::sync_dir(&g.dir)?;
        }
        if let Some((seq, term, leader)) = advanced {
            g.base_seq = seq;
            g.base_term = term;
            g.base_leader = leader;
        }
        // Trim the in-memory index to the PUBLISHED durable floor,
        // never to the requested `before_seq` (review #466): when
        // `before_seq` is past the active segment's last seq, the
        // active segment is retained on disk but trimming to
        // `before_seq` blanked its index entries, so the LIVE Wal
        // answered LogGap for frames it still held until restart.
        // `base_seq + 1` is exactly the retained floor (and equals
        // the old trim whenever the compaction dropped segments up
        // to `before_seq` as requested).
        let durable_floor = g.base_seq.saturating_add(1);
        g.index.remove_before(durable_floor);
        if let Some(&f) = g.segments.keys().next() {
            g.first_seq = f;
        }
        // Empty WAL: first_seq stays base_seq + 1 (the pre-#405 code
        // moved it to before_seq in memory only — exactly the
        // in-memory-base class the BASE header deletes).
        Ok(())
    }

    /// Drop all segments; next appended seq will be `base_seq + 1`.
    ///
    /// `advance_base` (#405 step 2): the durable base moves through
    /// the resetting protocol — write `resetting(base)` (the commit
    /// point), delete every segment, dirsync, then rewrite `live`.
    /// A crash anywhere after the resetting write completes the
    /// reset at the next open instead of resurrecting segments.
    /// `(term, leader)` is the exact frame identity at `base_seq`,
    /// supplied by the caller from its own exact source (snapshot
    /// manifest, persisted LogId, …); the WAL never invents it.
    pub fn reset_to(&self, base_seq: u64, term: u64, leader: u64) -> Result<()> {
        let mut g = self.lock();
        self.cancel_standby(&mut g, false);
        g.writer.take();
        write_base_header(
            &g.dir,
            WalBase {
                seq: base_seq,
                term,
                leader,
                resetting: true,
            },
        )?;
        let files: Vec<PathBuf> = g.segments.values().map(|s| s.path.clone()).collect();
        for p in files {
            match fs::remove_file(p) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        // Also sweep any stray .seg files.
        if let Ok(rd) = fs::read_dir(&g.dir) {
            for e in rd.flatten() {
                if e.path().extension().map(|x| x == "seg").unwrap_or(false) {
                    match fs::remove_file(e.path()) {
                        Ok(()) => {}
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                        Err(e) => return Err(e.into()),
                    }
                }
            }
        }
        // F-04: journal the deletions before reporting the reset.
        crate::partition::sync_dir(&g.dir)?;
        write_base_header(
            &g.dir,
            WalBase {
                seq: base_seq,
                term,
                leader,
                resetting: false,
            },
        )?;
        g.segments.clear();
        g.index.clear();
        g.active_first = 0;
        g.active_len = 0;
        g.first_seq = base_seq + 1;
        g.next_seq = base_seq + 1;
        g.last_seq = base_seq;
        g.base_seq = base_seq;
        g.base_term = term;
        g.base_leader = leader;
        g.dirty = false;
        g.dirty_seq = base_seq;
        g.synced_seq = base_seq;
        g.sync_error = None;
        g.broken = None;
        g.sync_generation = g.sync_generation.wrapping_add(1);
        Ok(())
    }

    pub fn close(&self) -> Result<()> {
        // F-12: surface the first final-sync failure instead of
        // reporting a clean close over an unsynced tail — but still
        // mark closed and join the flusher so callers never hang or
        // leak the thread on the error path.
        let mut first_err: Option<Error> = None;
        {
            let mut g = self.lock();
            if g.closed {
                return Ok(());
            }
            // N3: join the standby worker and remove its staged file so
            // close() leaves no thread or .wal-new-standby-*.tmp behind.
            self.cancel_standby(&mut g, true);
            if g.fault_fsync {
                first_err = Some(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::StorageFull,
                    "injected fsync failure (fault_fsync): wal close sync failed",
                )));
            }
            let mut synced_ok = false;
            let presized = g.presized;
            if let Some(mut w) = g.writer.take() {
                if first_err.is_none() {
                    match w.flush().and_then(|()| wal_sync_mode(&w, presized)) {
                        Err(e) => {
                            first_err = Some(Error::Io(e));
                        }
                        Ok(()) => {
                            synced_ok = true;
                            crate::note_insert_fsync();
                        }
                    }
                }
            }
            // A successful final sync makes the tail durable even if
            // an earlier sticky error was recorded; without a writer
            // to sync, surface any sticky failure instead.
            if first_err.is_none() && !synced_ok {
                if let Some(m) = &g.sync_error {
                    first_err = Some(Error::Io(std::io::Error::new(
                        g.kind(),
                        format!("wal fsync failed: {m}"),
                    )));
                } else if let Some(m) = &g.broken {
                    first_err = Some(Error::Io(std::io::Error::new(g.kind(), m.clone())));
                } else if g.dirty_seq > g.synced_seq || g.last_seq > g.synced_seq {
                    // #425: no writer ran a final sync, yet unsynced
                    // data remains — a clean close would ack it.
                    first_err = Some(Error::Io(std::io::Error::other(
                        "wal writer unavailable for sync: missing writer with unsynced data",
                    )));
                }
            }
            g.closed = true;
            g.dirty = false;
        }
        self.flusher_wake.notify_all();
        self.synced_wake.notify_all();
        if let Ok(mut slot) = self.flusher.lock() {
            if let Some(h) = slot.take() {
                let _ = h.join();
            }
        }
        match first_err {
            Some(e) => Err(e),
            None => Ok(()),
        }
    }
}

impl Drop for Wal {
    fn drop(&mut self) {
        // Best effort: mark closed so the flusher exits; don't join here
        // (Drop may run on the flusher's own thread via Arc cycles — there
        // are none, but joining in drop can deadlock if called from a
        // thread holding... keep it simple and non-blocking).
        if let Ok(mut g) = self.inner.lock() {
            g.closed = true;
            // Cancel the standby worker too: it holds no reference to
            // self, so joining it here cannot deadlock.
            if let Ok(mut s) = g.standby.lock() {
                s.closed = true;
                s.generation = s.generation.wrapping_add(1);
                if let Some(p) = s.path.take() {
                    let _ = fs::remove_file(&p);
                }
            }
        }
        self.flusher_wake.notify_all();
        self.synced_wake.notify_all();
        if let Ok(mut slot) = self.standby_thread.lock() {
            if let Some(h) = slot.take() {
                let _ = h.join();
            }
        }
    }
}

/// Encode a record as a standalone WAL frame (transport use).
pub fn encode_frame_bytes(record: &LogRecord) -> Result<Vec<u8>> {
    encode_frame(record)
}

/// Decode a standalone WAL frame (transport use).
pub fn decode_frame_bytes(buf: &[u8]) -> Result<Option<LogRecord>> {
    decode_frame(buf)
}

/// Read-only scan of a WAL directory: returns every complete,
/// CRC-valid frame in segment/seq order, stopping at the first torn or
/// invalid frame (a crash tail is not corruption). Never opens a
/// writer, truncates anything, or spawns a flusher — safe for offline
/// `admin verify-data` on a directory that may not boot.
pub fn scan_wal_dir_read_only(dir: &Path) -> Result<Vec<LogRecord>> {
    let mut segments: Vec<(u64, PathBuf)> = Vec::new();
    let rd = match fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(Error::Io(e)),
    };
    for entry in rd.flatten() {
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        if let Some(first) = parse_segment_name(&name) {
            segments.push((first, entry.path()));
        }
    }
    segments.sort_by_key(|(first, _)| *first);
    let mut out = Vec::new();
    for (_first, path) in segments {
        let bytes = match fs::read(&path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(Error::Io(e)),
        };
        let mut off = 0usize;
        while bytes.len().saturating_sub(off) >= 4 {
            let len =
                u32::from_le_bytes([bytes[off], bytes[off + 1], bytes[off + 2], bytes[off + 3]])
                    as usize;
            if !(FRAME_V3_MIN_BODY..=512 * 1024 * 1024).contains(&len) {
                // CRC-valid short frame = complete pre-v3 frame:
                // hard error here too (never silently stop as torn).
                if (21..FRAME_V3_MIN_BODY).contains(&len)
                    && bytes.len().saturating_sub(off) >= 4 + len
                {
                    let crc_stored = u32::from_le_bytes([
                        bytes[off + 4],
                        bytes[off + 5],
                        bytes[off + 6],
                        bytes[off + 7],
                    ]);
                    if crc32c(&bytes[off + 8..off + 4 + len]) == crc_stored {
                        return Err(corrupt(format!(
                            "segment {} at offset {off}: CRC-valid pre-v3 frame (len {len}); old WAL format refused",
                            path.display()
                        )));
                    }
                }
                break;
            }
            let total = 4 + len;
            if bytes.len() - off < total {
                break;
            }
            let frame = &bytes[off..off + total];
            match decode_frame_bytes(frame) {
                Ok(Some(rec)) => out.push(rec),
                Err(e) if e.to_string().contains("not v3") => return Err(e),
                _ => break,
            }
            off += total;
        }
    }
    Ok(out)
}

/// Cheap structural validation of a stored frame: the length/CRC32C
/// checks `decode_frame` performs before decoding the payload. Raw
/// readers use it so a torn or bit-rotted frame (e.g. an indexed frame
/// whose bytes were damaged after a write failure) is refused here,
/// exactly as the old `read_at` + `decode_frame` path refused it,
/// instead of being shipped verbatim to a follower.
fn raw_frame_structurally_valid(buf: &[u8]) -> bool {
    if buf.len() < FRAME_V3_MIN_WIRE {
        return false;
    }
    let len = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if buf.len() != 4 + len || len < FRAME_V3_MIN_BODY {
        return false;
    }
    // v3 only (issue #405): the kind byte at frame offset 32 must carry
    // the v3 flag; a pre-v3 frame is refused, never shipped.
    if buf[32] & FRAME_VERSION_V3_FLAG == 0 {
        return false;
    }
    let crc_stored = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]);
    crc32c(&buf[8..]) == crc_stored
}

fn decode_frame(buf: &[u8]) -> Result<Option<LogRecord>> {
    if buf.len() < FRAME_V3_MIN_WIRE {
        return Err(corrupt("frame too short"));
    }
    let len = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if buf.len() != 4 + len {
        return Err(corrupt("frame length mismatch"));
    }
    if len < FRAME_V3_MIN_BODY {
        return Err(corrupt("frame body too short"));
    }
    let crc_stored = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]);
    let body = &buf[8..];
    if crc32c(body) != crc_stored {
        return Err(corrupt("frame crc mismatch"));
    }
    if body[24] & FRAME_VERSION_V3_FLAG == 0 {
        return Err(corrupt(
            "frame is not v3 (missing leader flag); old WAL format refused",
        ));
    }
    let term = u64::from_le_bytes(body[0..8].try_into().map_err(|_| corrupt("term bytes"))?);
    let leader = u64::from_le_bytes(
        body[8..16]
            .try_into()
            .map_err(|_| corrupt("leader bytes"))?,
    );
    let seq = u64::from_le_bytes(body[16..24].try_into().map_err(|_| corrupt("seq bytes"))?);
    let kind = decode_payload(body[24], &body[25..])?;
    Ok(Some(LogRecord::new_with_leader(seq, term, leader, kind)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn standby_backoff_is_exponential_and_never_below_one_second() {
        // First failure waits at least 1s; each further failure doubles,
        // capped at an hour. A retry can therefore never happen more
        // than once per second (review N1).
        assert_eq!(next_standby_backoff(0), 1);
        assert_eq!(next_standby_backoff(1), 2);
        assert_eq!(next_standby_backoff(2), 4);
        assert_eq!(next_standby_backoff(16), 32);
        assert_eq!(next_standby_backoff(3600), 3600);
        assert_eq!(standby_retry_delay(0), std::time::Duration::from_secs(1));
        assert_eq!(standby_retry_delay(8), std::time::Duration::from_secs(8));
    }

    #[test]
    fn crc32c_known_vector() {
        // CRC32C("123456789") = 0xE3069283
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(b""), 0);
    }

    #[test]
    fn crc32c_slicing_matches_byte_loop() {
        // The slicing-by-8 fast path must agree with the byte-at-a-time
        // recurrence on every length class (empty, tail-only, exact
        // chunks, chunk+tail) — a lane-order slip only shows past the
        // first eight bytes.
        fn reference(data: &[u8]) -> u32 {
            let mut crc: u32 = 0xFFFF_FFFF;
            for &b in data {
                let idx = ((crc ^ u32::from(b)) & 0xFF) as usize;
                crc = CRC_TABLE[idx] ^ (crc >> 8);
            }
            crc ^ 0xFFFF_FFFF
        }
        let mut state = 0x1234_5678u32;
        let mut buf = vec![0u8; 4097];
        for b in &mut buf {
            // xorshift32 filler covering all byte values repeatedly.
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            *b = (state & 0xFF) as u8;
        }
        for len in [
            0usize, 1, 7, 8, 9, 15, 16, 17, 31, 64, 100, 255, 256, 1024, 4097,
        ] {
            assert_eq!(
                crc32c(&buf[..len]),
                reference(&buf[..len]),
                "crc mismatch at len {len}"
            );
        }
    }

    /// Issue #405 step 405-1: frame v3 carries (term, leader); the
    /// leader must survive a WAL close/reopen exactly (no side map),
    /// `append_at` must refuse a different leader at an existing seq,
    /// and a pre-v3 frame (v2 header, no leader field) must be
    /// refused by decode. N=4 cases.
    #[test]
    fn frame_v3_leader_survives_reopen_and_mismatch_is_refused() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = || WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::Batch,
        };
        {
            let wal = Wal::open(dir.path(), cfg()).expect("open wal");
            let rec = wal
                .append_with_leader(RecordKind::Noop, 7, 3)
                .expect("append with leader");
            assert_eq!((rec.term, rec.leader, rec.seq), (7, 3, 1));
            assert_eq!(wal.term_leader_at(1), Some((7, 3)));
            // Same seq, same (term,leader): idempotent duplicate.
            let dup = LogRecord::new_with_leader(1, 7, 3, RecordKind::Noop);
            assert!(
                !wal.append_at(&dup).expect("append_at dup"),
                "dup stored=false"
            );
            // Same seq, different leader: refused (follower cross-check).
            let wrong = LogRecord::new_with_leader(1, 7, 9, RecordKind::Noop);
            let err = wal
                .append_at(&wrong)
                .expect_err("leader mismatch must be refused");
            assert!(
                err.to_string().contains("(term,leader) mismatch"),
                "expected leader mismatch, got {err}"
            );
            wal.close().expect("close");
        }
        // Reopen: index scan and read path both recover (7,3) from
        // the frame itself; the read-only scan agrees.
        let wal = Wal::open(dir.path(), cfg()).expect("reopen wal");
        assert_eq!(wal.term_leader_at(1), Some((7, 3)), "leader after reopen");
        let rec = wal.read_at(1).expect("read_at").expect("record present");
        assert_eq!((rec.term, rec.leader, rec.seq), (7, 3, 1));
        wal.close().expect("close reopened");
        let scanned = scan_wal_dir_read_only(dir.path()).expect("read-only scan");
        assert_eq!(scanned.len(), 1, "N=1 scanned record");
        assert_eq!(
            (scanned[0].term, scanned[0].leader, scanned[0].seq),
            (7, 3, 1)
        );

        // Pre-v3 frame: v2 header (term+seq+kind|0x80, no leader
        // field, CRC valid for that body) must be refused by decode.
        let mut body = Vec::new();
        body.extend_from_slice(&7u64.to_le_bytes());
        body.extend_from_slice(&1u64.to_le_bytes());
        body.push(kind_byte_of(&RecordKind::Noop) | FRAME_VERSION_V2_FLAG);
        let mut old = Vec::new();
        old.extend_from_slice(&((body.len() + 4) as u32).to_le_bytes());
        old.extend_from_slice(&crc32c(&body).to_le_bytes());
        old.extend_from_slice(&body);
        let err = decode_frame_bytes(&old).expect_err("pre-v3 frame must be refused");
        assert!(
            err.to_string().contains("not v3") || err.to_string().contains("too short"),
            "expected pre-v3 refusal, got {err}"
        );
        println!("405-1 frame v3 log cases N=4 (reopen, mismatch, scan, pre-v3 refusal)");
    }

    /// #486 round 2: a frame whose body is intact but whose stored
    /// CRC differs from `crc32c(body)` must be refused by decode.
    /// Flipping only the stored-CRC field byte isolates the check:
    /// no other validation distinguishes the tampered frame, so
    /// removing the CRC comparison in `decode_frame` makes this
    /// test fail (the frame then decodes normally). N=2 cases
    /// (intact decodes; CRC-field flip refused).
    #[test]
    fn decode_frame_rejects_crc_mismatch_486() {
        let rec = LogRecord::new_with_leader(3, 7, 3, RecordKind::Noop);
        let frame = encode_frame(&rec).expect("encode");
        let ok = decode_frame_bytes(&frame)
            .expect("intact frame must decode")
            .expect("intact frame must yield a record");
        assert_eq!((ok.seq, ok.term, ok.leader), (3, 7, 3));
        let mut bad = frame.clone();
        bad[4] ^= 1; // stored CRC field only; body untouched
        let err = decode_frame_bytes(&bad).expect_err("crc-mismatched frame must be refused");
        assert!(
            err.to_string().contains("crc mismatch"),
            "expected crc refusal, got {err}"
        );
        println!("486 decode_frame crc-mismatch cases N=2 (intact, crc-flip)");
    }

    /// Issue #405 leader note 1: a v2 WAL of only Noop frames (each
    /// len=21, CRC-valid, short enough to fail the v3 length test
    /// before any CRC check) must be refused at open as a hard error
    /// and left byte-identical — never truncated as a torn tail.
    /// N=3 frames.
    #[test]
    fn v2_only_noop_wal_refused_and_left_byte_identical_405() {
        let dir = tempfile::tempdir().expect("tempdir");
        let seg = dir.path().join("00000000000000000001.seg");
        let mut bytes = Vec::new();
        for seq in 1..=3u64 {
            let mut body = Vec::new();
            body.extend_from_slice(&1u64.to_le_bytes()); // term
            body.extend_from_slice(&seq.to_le_bytes());
            body.push(kind_byte_of(&RecordKind::Noop) | FRAME_VERSION_V2_FLAG);
            bytes.extend_from_slice(&((body.len() + 4) as u32).to_le_bytes());
            bytes.extend_from_slice(&crc32c(&body).to_le_bytes());
            bytes.extend_from_slice(&body);
        }
        std::fs::write(&seg, &bytes).expect("write v2 segment");
        // #405 step 2: the dir carries a genesis BASE header like
        // every format-10 wal dir, so the refusal below is the
        // pre-v3 frame error, not the missing-header error.
        write_live_base_header(dir.path(), 0, 0, 0).expect("write BASE");
        let err = match Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::Batch,
            },
        ) {
            Ok(_) => panic!("v2-only WAL must be refused at open"),
            Err(e) => e,
        };
        assert!(
            err.to_string().contains("pre-v3"),
            "expected pre-v3 refusal, got {err}"
        );
        let after = std::fs::read(&seg).expect("read segment after refused open");
        assert_eq!(
            after, bytes,
            "segment must be left byte-identical (no truncation)"
        );
        // The read-only scan refuses too (same hard error, N=3 frames).
        assert!(scan_wal_dir_read_only(dir.path())
            .expect_err("read-only scan must refuse pre-v3")
            .to_string()
            .contains("pre-v3"));
        println!("405-1 v2-only-Noop WAL refusal cases N=3 frames, bytes identical");
    }

    /// Issue #430 (table test): a first `Wal::open` of a NEW wal
    /// dir has 2 sync steps (0 = inner `sync_dir(wal)`, 1 =
    /// `sync_dir(parent)`). Injecting the fault at EACH step must
    /// fail the open, leave the dir absent or registered unproven,
    /// fail again on an armed retry, and succeed once disarmed.
    /// Plus the #430 regression case: after the INNER sync failed
    /// first, the retry must still attempt the parent sync
    /// (arming step 1 of the retry must fail it) — pre-fix the
    /// retry skipped the parent sync and opened Ok.
    #[test]
    fn wal_open_fails_at_every_sync_step_and_retry_resyncs() {
        let cfg = || WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::Always,
        };
        let mut cases = 0u32;
        for step in 0..2u64 {
            cases += 1;
            let dir = tempfile::tempdir().expect("tempdir");
            let wal = dir.path().join("wal");
            crate::partition::arm_sync_dir_fault_on_call(step);
            let res = Wal::open(&wal, cfg());
            crate::partition::disarm_sync_dir_faults();
            assert!(res.is_err(), "step {step}: first open must fail");
            assert!(
                !wal.exists() || crate::partition::entry_unproven(&wal),
                "step {step}: wal dir exists but is not registered unproven"
            );
            crate::partition::arm_sync_dir_fault_on_call(step);
            let res2 = Wal::open(&wal, cfg());
            crate::partition::disarm_sync_dir_faults();
            assert!(res2.is_err(), "step {step}: armed retry must fail");
            drop(Wal::open(&wal, cfg()).expect("clean retry"));
            assert!(wal.is_dir(), "step {step}: wal dir after clean retry");
            assert!(
                !crate::partition::entry_unproven(&wal),
                "step {step}: wal dir still unproven after clean retry"
            );
        }
        // #430 regression case.
        cases += 1;
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = dir.path().join("wal");
        crate::partition::arm_sync_dir_fault_on_call(0);
        assert!(
            Wal::open(&wal, cfg()).is_err(),
            "#430: first open must fail at the inner sync"
        );
        crate::partition::arm_sync_dir_fault_on_call(1);
        let res = Wal::open(&wal, cfg());
        crate::partition::disarm_sync_dir_faults();
        assert!(
            res.is_err(),
            "#430: retry must attempt the parent sync and fail when step 1 faults"
        );
        drop(Wal::open(&wal, cfg()).expect("clean retry"));
        eprintln!("wal_open step cases examined: N={cases}");
        assert_eq!(cases, 3);
    }

    #[test]
    fn preallocated_segment_zero_tail_survives_reopen_and_appends() {
        // A pre-sized segment has a zero tail past its last record. The
        // restart scan must accept that tail, keep the logical length,
        // and resume appends at the logical end rather than the physical
        // (full-size) end.
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = || WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::Always,
        };
        {
            let wal = Wal::open(dir.path(), cfg()).expect("open wal");
            for _ in 0..20 {
                wal.append(RecordKind::Noop, 1).expect("append");
            }
            wal.close().expect("close");
        }
        let seg = fs::read_dir(dir.path())
            .expect("read dir")
            .filter_map(|e| e.ok())
            .find(|e| e.path().extension().and_then(|x| x.to_str()) == Some("seg"))
            .expect("segment exists")
            .path();
        #[cfg(target_os = "linux")]
        assert_eq!(
            fs::metadata(&seg).expect("stat").len(),
            1 << 20,
            "segment is pre-sized to its full configured length"
        );
        let wal = Wal::open(dir.path(), cfg()).expect("reopen wal");
        assert_eq!(wal.last_seq(), 20);
        for seq in 1..=20 {
            assert!(
                wal.read_at(seq).expect("read").is_some(),
                "seq {seq} restored"
            );
        }
        let r = wal
            .append(RecordKind::Noop, 1)
            .expect("append after restart");
        assert_eq!(r.seq, 21, "writer resumed at the logical end");
        assert!(wal.read_at(21).expect("read new").is_some());
        #[cfg(target_os = "linux")]
        assert_eq!(
            fs::metadata(&seg).expect("stat").len(),
            1 << 20,
            "append overwrote the pre-sized tail instead of growing the file"
        );
        wal.close().expect("close");
    }

    #[test]
    fn preallocated_segment_nonzero_torn_tail_is_truncated_on_reopen() {
        // Zero padding is a clean end of records; *nonzero* garbage is a
        // torn frame and must be discarded on restart, not silently
        // treated as more preallocated space.
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::None,
        };
        {
            let wal = Wal::open(dir.path(), cfg.clone()).expect("open wal");
            wal.append(RecordKind::Noop, 1).expect("append");
            wal.close().expect("close");
        }
        let seg = fs::read_dir(dir.path())
            .expect("read dir")
            .filter_map(|e| e.ok())
            .find(|e| e.path().extension().and_then(|x| x.to_str()) == Some("seg"))
            .expect("segment exists")
            .path();
        let logical = scan_segment(&seg, 1, true, false)
            .expect("clean scan")
            .valid_len;
        {
            let mut f = OpenOptions::new()
                .write(true)
                .open(&seg)
                .expect("open for garbage");
            f.seek(SeekFrom::Start(logical))
                .expect("seek to logical end");
            f.write_all(&[0xAB; 16]).expect("write torn garbage");
            f.sync_all().expect("sync garbage");
        }
        let wal = Wal::open(dir.path(), cfg).expect("reopen after torn tail");
        assert_eq!(wal.last_seq(), 1, "only the committed record survives");
        assert!(wal.read_at(1).expect("read").is_some());
        assert!(
            wal.read_at(2).expect("read").is_none(),
            "torn frame removed"
        );
        let r = wal
            .append(RecordKind::Noop, 1)
            .expect("append after repair");
        assert_eq!(r.seq, 2);
        wal.close().expect("close");
    }

    #[test]
    fn truncate_after_keeps_preallocation_and_clears_replayed_tail() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::None,
        };
        let wal = Wal::open(dir.path(), cfg).expect("open wal");
        for _ in 0..20 {
            wal.append(RecordKind::Noop, 1).expect("append");
        }
        wal.truncate_after(10).expect("truncate");
        let r = wal
            .append(RecordKind::Noop, 1)
            .expect("append after truncate");
        assert_eq!(r.seq, 11);
        for seq in 1..=11 {
            assert!(
                wal.read_at(seq).expect("read").is_some(),
                "seq {seq} present"
            );
        }
        for seq in 12..=20 {
            assert!(
                wal.read_at(seq).expect("read").is_none(),
                "seq {seq} beyond truncation must be gone"
            );
        }
        wal.close().expect("close");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::None,
            },
        )
        .expect("reopen after truncate");
        assert_eq!(wal.last_seq(), 11);
        for seq in 12..=20 {
            assert!(wal.read_at(seq).expect("read").is_none());
        }
        wal.close().expect("close");
    }

    #[test]
    fn failed_segment_creation_leaves_no_orphan_and_recovers_after_truncate() {
        // F5: a failed creation must not leave a file that a later
        // append reopens at its physical (preallocated) length. The
        // acked records before and after the truncate must survive a
        // restart, and no zero gap may appear in the segment.
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = || WalConfig {
            segment_bytes: 4096,
            sync: WalSync::Always,
        };
        let wal = Wal::open(dir.path(), cfg()).expect("open");
        // Create and commit the first segment before arming the fault,
        // otherwise the first append fails while creating segment 1.
        let mut healthy = 0u64;
        for _ in 0..5 {
            wal.append(RecordKind::Noop, 1).expect("seed append");
            healthy += 1;
        }
        set_segment_fault(1);
        let mut failed = false;
        for _ in 0..500 {
            match wal.append(RecordKind::Noop, 1) {
                Ok(r) => {
                    assert_eq!(r.seq, healthy + 1);
                    healthy += 1;
                }
                Err(_) => {
                    failed = true;
                    break;
                }
            }
        }
        clear_segment_fault();
        assert!(failed && healthy > 2, "rotation fault must fire");
        assert!(
            segment_fault_hits() > 0,
            "fault hook must have been exercised"
        );
        // No `.seg` file or temp file may have been published by the
        // failed creation; the map and the directory must agree.
        let seg_count = fs::read_dir(dir.path())
            .expect("dir")
            .filter_map(|e| e.ok())
            .filter(|e| {
                let n = e.file_name();
                let n = n.to_string_lossy();
                // A staged standby segment (background zero-fill of the
                // next segment, F8) is a legitimate temporary file, not
                // an orphan of the failed creation.
                n.ends_with(".seg")
                    || (n.starts_with(".wal-new-")
                        && !n.starts_with(".wal-new-standby-")
                        && n.ends_with(".tmp"))
            })
            .count();
        assert_eq!(
            seg_count,
            wal.segment_infos().len(),
            "no orphan segment or temp file"
        );
        // In-session heal: truncate to before the failed append; this
        // clears `broken` after sweeping orphans.
        wal.truncate_after(healthy - 1).expect("truncate heals");
        let healed = wal.append(RecordKind::Noop, 1).expect("append after heal");
        assert_eq!(healed.seq, healthy);
        wal.close().expect("close");
        let wal = Wal::open(dir.path(), cfg()).expect("restart");
        assert_eq!(wal.last_seq(), healthy);
        for seq in 1..=healthy {
            assert!(
                wal.read_at(seq).expect("read").is_some(),
                "acked seq {seq} survived"
            );
        }
        wal.close().expect("close2");
    }

    #[test]
    fn sealed_segments_are_shrunk_to_logical_end_at_rotation() {
        // F1: only the active segment may keep zero slack. A sealed
        // segment must be byte-identical in form to main's output so a
        // downgrade can open a multi-segment directory.
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = || WalConfig {
            segment_bytes: 4096,
            sync: WalSync::Always,
        };
        {
            let wal = Wal::open(dir.path(), cfg()).expect("open");
            for _ in 0..400 {
                wal.append(RecordKind::Noop, 1).expect("append");
            }
            wal.close().expect("close");
        }
        let infos = {
            let wal = Wal::open(dir.path(), cfg()).expect("reopen");
            let infos = wal.segment_infos();
            wal.close().expect("close");
            infos
        };
        assert!(infos.len() > 2, "expected several segments: {infos:?}");
        for &(first, last, logical) in &infos[..infos.len() - 1] {
            let physical = fs::metadata(dir.path().join(segment_name(first)))
                .expect("stat")
                .len();
            assert_eq!(
                physical, logical,
                "sealed segment {first} (last seq {last}) must have no zero slack"
            );
        }
    }

    #[test]
    fn truncate_after_prealloc_failure_does_not_poison_appends() {
        // F4/F9: a failed zero-fill is an optimisation failure, not a
        // state-machine failure. Appends continue in place and the log
        // is exact after a restart.
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = || WalConfig {
            segment_bytes: 1 << 20,
            sync: WalSync::Always,
        };
        let wal = Wal::open(dir.path(), cfg()).expect("open");
        for _ in 0..20 {
            wal.append(RecordKind::Noop, 1).expect("append");
        }
        set_segment_fault(5);
        wal.truncate_after(10)
            .expect("truncate with injected failure");
        clear_segment_fault();
        assert!(segment_fault_hits() > 0);
        let r = wal
            .append(RecordKind::Noop, 1)
            .expect("append after failure");
        assert_eq!(r.seq, 11);
        for seq in 12..=20 {
            assert!(wal.read_at(seq).expect("read").is_none());
        }
        wal.close().expect("close");
        let wal = Wal::open(dir.path(), cfg()).expect("restart");
        assert_eq!(wal.last_seq(), 11);
        for seq in 1..=11 {
            assert!(wal.read_at(seq).expect("read").is_some());
        }
        wal.close().expect("close2");
    }

    #[test]
    fn concurrent_batch_appends_all_sync() {
        // Many committers race the inline sync leader / flusher:
        // every append must return durably (its seq synced), seqs
        // stay contiguous, and nothing hangs or loses a record.
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::Batch,
            },
        )
        .expect("open wal");
        let mut handles = Vec::new();
        for _ in 0..8 {
            let wal = Arc::clone(&wal);
            handles.push(std::thread::spawn(move || {
                for _ in 0..50 {
                    wal.append(RecordKind::Noop, 1).expect("append");
                }
            }));
        }
        for h in handles {
            h.join().expect("committer thread");
        }
        assert_eq!(wal.last_seq(), 400);
        assert_eq!(wal.synced_seq(), 400, "all appends durable on return");
        for seq in 1..=400u64 {
            assert!(
                wal.read_at(seq).expect("read").is_some(),
                "seq {seq} stored"
            );
        }
        wal.close().expect("close");
    }

    #[test]
    fn for_each_in_range_visits_exact_range_and_handles_empty() {
        // Startup membership scan walks every retained record of a
        // never-compacted WAL. The batched range visitor must yield
        // exactly [from, to] (no more, no less), including a single
        // segment with many records and an out-of-range request.
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::None,
            },
        )
        .expect("open wal");
        // 40 records in one segment (> MAX_BATCH_ENTRIES of a Raft
        // replication fetch) so a naive per-record reopen is visible.
        for _ in 1..=40 {
            wal.append(RecordKind::Noop, 1).expect("append");
        }
        let mut seen = Vec::new();
        wal.for_each_in_range(5, 12, |rec| seen.push(rec.seq))
            .expect("scan");
        assert_eq!(seen, (5..=12).collect::<Vec<_>>());
        seen.clear();
        wal.for_each_in_range(0, 3, |rec| seen.push(rec.seq))
            .expect("scan from before floor");
        assert_eq!(seen, vec![1, 2, 3], "must clamp to the WAL floor");
        seen.clear();
        wal.for_each_in_range(38, 100, |rec| seen.push(rec.seq))
            .expect("scan past tail");
        assert_eq!(seen, vec![38, 39, 40], "must stop at the WAL tail");
        seen.clear();
        wal.for_each_in_range(100, 200, |rec| seen.push(rec.seq))
            .expect("empty scan");
        assert!(seen.is_empty(), "out-of-range scan yields nothing");
        wal.close().expect("close");
    }

    #[test]
    fn batch_append_surfaces_fsync_failure_instead_of_hanging() {
        // Regression: the group-commit flusher used to skip syncing
        // entirely under `fault_fsync` while `wait_synced` waited
        // forever, and ignored real fsync errors while advancing
        // `synced_seq`. Append must now error promptly, leave
        // `synced_seq` behind the failed seq, and recover once the
        // fault is disarmed.
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::Batch,
            },
        )
        .expect("open wal");
        wal.set_fault_fsync(true);
        let wal2 = Arc::clone(&wal);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(wal2.append(RecordKind::Noop, 1).map(|r| r.seq));
        });
        let res = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("append must not hang under fsync fault");
        let err = res.expect_err("append must surface the fsync failure");
        assert!(
            err.to_string().contains("fsync"),
            "expected fsync error, got {err}"
        );
        assert_eq!(wal.synced_seq(), 0, "failed fsync must not advance synced");
        wal.set_fault_fsync(false);
        wal.sync().expect("sync after disarm");
        assert_eq!(wal.synced_seq(), wal.last_seq());
        wal.append(RecordKind::Noop, 1)
            .expect("append after recovery");
        wal.close().expect("close");
    }

    /// #425: a flusher fsync wave whose writer clone fails (or whose
    /// writer is missing with dirty data) must fail like a failed
    /// fsync — sticky `sync_error`, no `synced_seq` advance — never
    /// ack the unsynced tail. The writer is removed directly (the
    /// same inner-state poke `append_refused_after_sticky_sync_error`
    /// uses for `sync_error`) with waves blocked via `sync_in_flight`
    /// so the setup is deterministic; on the pre-fix tree the flusher
    /// mapped the missing writer to `Ok(())` and advanced to seq 2.
    #[test]
    fn flusher_missing_writer_does_not_advance_synced_seq_425() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::Batch,
            },
        )
        .expect("open wal");
        let rec = LogRecord::new(1, 1, RecordKind::Noop);
        assert!(wal.append_at(&rec).expect("append_at"), "stored");
        wal.wait_synced_through(1).expect("initial sync");
        {
            let mut g = wal.lock();
            g.sync_in_flight = true;
        }
        let rec2 = LogRecord::new(2, 1, RecordKind::Noop);
        assert!(wal.append_at(&rec2).expect("append_at 2"), "stored");
        {
            let mut g = wal.lock();
            let _ = g.writer.take();
            g.sync_in_flight = false;
        }
        wal.flusher_wake.notify_one();
        let mut polls = 0u32;
        loop {
            polls += 1;
            {
                let g = wal.lock();
                if g.sync_error.is_some() || g.synced_seq >= 2 {
                    break;
                }
            }
            if polls >= 500 {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            wal.synced_seq(),
            1,
            "missing-writer wave must not advance synced_seq (polls={polls}, N=500 max)"
        );
        let sync_error = wal.lock().sync_error.clone();
        assert!(
            sync_error
                .as_deref()
                .is_some_and(|m| m.contains("writer unavailable")),
            "expected sticky writer-unavailable sync_error, got {sync_error:?} (polls={polls})"
        );
        drop(wal);
    }

    /// #425, `wait_synced` side: a committer waiting on an unsynced seq
    /// whose sync wave cannot obtain a writer must get an error, not a
    /// release. Pre-fix the inline leader mapped `None` to `Ok(())`,
    /// advanced `synced_seq` and released the waiter.
    #[test]
    fn wait_synced_missing_writer_errors_instead_of_releasing_425() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::Batch,
            },
        )
        .expect("open wal");
        let rec = LogRecord::new(1, 1, RecordKind::Noop);
        assert!(wal.append_at(&rec).expect("append_at"), "stored");
        wal.wait_synced_through(1).expect("initial sync");
        {
            let mut g = wal.lock();
            g.sync_in_flight = true;
        }
        let rec2 = LogRecord::new(2, 1, RecordKind::Noop);
        assert!(wal.append_at(&rec2).expect("append_at 2"), "stored");
        {
            let mut g = wal.lock();
            let _ = g.writer.take();
            g.sync_in_flight = false;
        }
        let wal2 = Arc::clone(&wal);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(wal2.wait_synced_through(2));
        });
        let res = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("wait must not hang when the writer is missing");
        let err = res.expect_err("missing writer must error the wait, not release it");
        assert!(
            err.to_string().contains("writer"),
            "expected writer-unavailable error, got {err}"
        );
        assert_eq!(wal.synced_seq(), 1, "synced_seq must not advance");
        drop(wal);
    }

    /// #425, explicit `sync()` side: with a dirty tail and no writer,
    /// `sync()` must error (same path as a failed fsync) instead of
    /// returning `Ok(())` over unsynced data. Pre-fix it returned Ok
    /// and left the caller believing the tail was durable.
    #[test]
    fn sync_with_missing_writer_and_dirty_tail_errors_425() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::Batch,
            },
        )
        .expect("open wal");
        {
            let mut g = wal.lock();
            g.sync_in_flight = true;
        }
        let rec = LogRecord::new(1, 1, RecordKind::Noop);
        assert!(wal.append_at(&rec).expect("append_at"), "stored");
        {
            let mut g = wal.lock();
            let _ = g.writer.take();
            g.sync_in_flight = false;
        }
        let err = wal
            .sync()
            .expect_err("sync() with dirty tail and no writer must error");
        assert!(
            err.to_string().contains("writer unavailable"),
            "expected writer-unavailable error, got {err}"
        );
        assert_eq!(wal.synced_seq(), 0, "sync() must not advance synced_seq");
        drop(wal);
    }

    /// #425: an injected writer-clone failure (the EMFILE-at-`try_clone`
    /// case from the issue) must fail the append like a failed fsync:
    /// prompt error, `synced_seq` behind the failed seq, recovery once
    /// the fault is disarmed.
    #[test]
    fn fault_clone_fails_append_without_advancing_synced_425() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::Batch,
            },
        )
        .expect("open wal");
        wal.set_fault_clone(true);
        let wal2 = Arc::clone(&wal);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(wal2.append(RecordKind::Noop, 1).map(|r| r.seq));
        });
        let res = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("append must not hang under clone fault");
        let err = res.expect_err("append must surface the clone failure");
        assert!(
            err.to_string().contains("clone"),
            "expected clone error, got {err}"
        );
        assert_eq!(wal.synced_seq(), 0, "failed clone must not advance synced");
        wal.set_fault_clone(false);
        wal.sync().expect("sync after disarm");
        assert_eq!(wal.synced_seq(), wal.last_seq());
        wal.append(RecordKind::Noop, 1)
            .expect("append after recovery");
        wal.close().expect("close");
    }

    #[test]
    fn wait_synced_through_releases_after_group_commit_and_errors_on_fault() {
        // The Raft log store waits on the group-commit flusher
        // instead of taking its own lock-held sync: after an
        // `append_at` (which does not sync inline under Batch) the
        // wait must release once the flusher's fsync lands, and must
        // surface an injected fsync fault as an error, not a hang
        // or a false success.
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::Batch,
            },
        )
        .expect("open wal");
        let rec = LogRecord::new(1, 1, RecordKind::Noop);
        assert!(wal.append_at(&rec).expect("append_at"), "stored");
        wal.wait_synced_through(1)
            .expect("flusher group-commit must release the wait");
        assert_eq!(wal.synced_seq(), 1);

        wal.set_fault_fsync(true);
        let rec2 = LogRecord::new(2, 1, RecordKind::Noop);
        assert!(
            wal.append_at(&rec2).expect("append_at under fault"),
            "stored"
        );
        let wal2 = Arc::clone(&wal);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(wal2.wait_synced_through(2));
        });
        let res = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("wait must not hang under fsync fault");
        let err = res.expect_err("fsync fault must surface from the wait");
        assert!(
            err.to_string().contains("fsync"),
            "expected fsync error, got {err}"
        );
        assert_eq!(wal.synced_seq(), 1, "failed seq must not count as synced");
        wal.set_fault_fsync(false);
        wal.wait_synced_through(2)
            .expect("wait releases once the fault is disarmed");
        wal.close().expect("close");
    }

    /// F1 (durability audit): after a flusher fsync wave fails and
    /// the error sticks (`sync_error`), further appends must be
    /// REFUSED — growing a page-cache-only tail is what let the
    /// manual replica keep acking under `--wal-sync batch` after a
    /// sticky failure. Before the fix `append_at`/`append_locked`
    /// checked only `broken`, so appends kept succeeding and
    /// `synced_seq` never advanced: an ack built on them was not
    /// power-loss durable. (The flusher only records `sync_error`
    /// on a genuine wave I/O failure — the injected-fault knob
    /// short-circuits waves — so the test pokes the same field a
    /// failed wave would set, then proves the refusal and the
    /// recovery via `sync()`.)
    #[test]
    fn append_refused_after_sticky_sync_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::Batch,
            },
        )
        .expect("open wal");
        let rec = LogRecord::new(1, 1, RecordKind::Noop);
        assert!(wal.append_at(&rec).expect("append_at"), "stored");
        wal.wait_synced_through(1).expect("initial sync");
        {
            let mut g = wal.lock();
            g.sync_error = Some("injected fsync failure (fault_fsync)".to_string());
        }
        let rec2 = LogRecord::new(2, 1, RecordKind::Noop);
        let err = wal
            .append_at(&rec2)
            .expect_err("append after sticky sync_error must be refused");
        assert!(
            err.to_string().contains("refusing appends"),
            "expected sticky-sync refusal, got {err}"
        );
        assert_eq!(wal.last_seq(), 1, "refused append must not be indexed");
        // Recovery: an explicit sync succeeds and clears the error.
        wal.sync().expect("sync clears sticky error");
        assert!(wal.append_at(&rec2).expect("append after sync"), "stored");
        wal.wait_synced_through(2).expect("wait after recovery");
        wal.close().expect("close");
    }

    /// F-01: a sync failure while closing a segment for rotation
    /// must fail the rotating append BEFORE the new segment is
    /// opened or the record is written/acked — `synced_seq` must
    /// never advance past a sealed segment whose sync failed.
    #[test]
    fn f01_rotation_sync_failure_fails_append_before_write() {
        // segment_bytes=96: a v3 Noop frame is 33 wire bytes (was 25
        // in v2), so 96 fits exactly two frames and the third append
        // rotates (64 would rotate on the second v3 frame).
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 96,
                sync: WalSync::Batch,
            },
        )
        .expect("open wal");
        wal.append(RecordKind::Noop, 1).expect("append 1");
        wal.append(RecordKind::Noop, 1).expect("append 2");
        assert_eq!(wal.synced_seq(), 2);
        wal.set_fault_rotation_fsync(true);
        let res = wal.append(RecordKind::Noop, 1);
        wal.set_fault_rotation_fsync(false);
        assert!(
            res.is_err(),
            "rotating append must fail on rotation sync error alone \
             (group commit is healthy: this is the F-01 regression)"
        );
        assert_eq!(
            wal.last_seq(),
            2,
            "failed rotation must not write the record"
        );
        assert_eq!(
            wal.synced_seq(),
            2,
            "synced_seq must not advance past the failure"
        );
        let segs: Vec<_> = fs::read_dir(dir.path())
            .expect("read dir")
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|x| x == "seg"))
            .collect();
        assert_eq!(
            segs.len(),
            1,
            "no new segment may be opened on rotation failure"
        );
        drop(wal);
        // Reopen must be clean (no torn sealed segment).
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 96,
                sync: WalSync::Batch,
            },
        )
        .expect("reopen cleanly");
        assert_eq!(wal.last_seq(), 2);
        wal.close().expect("close reopened");
    }

    /// F-02: creating a WAL segment whose directory entry cannot
    /// be synced must fail the append instead of acking records
    /// into a segment that power loss could make vanish.
    #[test]
    fn f02_segment_creation_dir_sync_failure_fails_append() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::Batch,
            },
        )
        .expect("open wal");
        crate::partition::set_sync_dir_fault(true);
        let res = wal.append(RecordKind::Noop, 1);
        crate::partition::set_sync_dir_fault(false);
        assert!(
            res.is_err(),
            "append into a segment with unsynced dir entry must fail"
        );
        assert_eq!(wal.last_seq(), 0, "record must not be written");
        drop(wal);
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::Batch,
            },
        )
        .expect("reopen");
        wal.append(RecordKind::Noop, 1)
            .expect("append after reopen");
        wal.close().expect("close");
    }

    /// F-04 (WAL side): `compact_before` must surface a failed
    /// directory sync after segment deletion instead of silently
    /// reporting the purge durable.
    #[test]
    fn f04_compact_before_surfaces_dir_sync_failure() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 64,
                sync: WalSync::Batch,
            },
        )
        .expect("open wal");
        for _ in 0..4 {
            wal.append(RecordKind::Noop, 1).expect("append");
        }
        crate::partition::set_sync_dir_fault(true);
        let res = wal.compact_before(3);
        crate::partition::set_sync_dir_fault(false);
        assert!(
            res.is_err(),
            "compact_before must fail when the post-deletion dir sync fails"
        );
        wal.close().expect("close");
    }

    // --- #405 step 2: durable WAL BASE header -------------------------

    fn base_cfg(segment_bytes: u64) -> WalConfig {
        WalConfig {
            segment_bytes,
            sync: WalSync::Always,
        }
    }

    #[test]
    fn base_header_roundtrip_and_refusals_405_2() {
        let live = WalBase {
            seq: 5,
            term: 2,
            leader: 9,
            resetting: false,
        };
        assert_eq!(WalBase::parse(&live.serialize()).expect("parse"), live);
        let resetting = WalBase {
            resetting: true,
            ..live
        };
        assert_eq!(
            WalBase::parse(&resetting.serialize()).expect("parse resetting"),
            resetting
        );
        // CRC tamper refuses.
        let tampered = live.serialize().replace("base_seq=5", "base_seq=6");
        assert!(
            WalBase::parse(&tampered).is_err(),
            "crc mismatch must refuse"
        );
        // Unknown field refuses even with a valid CRC over the body.
        let body =
            "# esuyo-wal-base v1\nbase_seq=5\nbase_term=2\nbase_leader=9\nstate=live\nextra=1\n";
        let forged = format!("{body}crc={:08x}\n", crc32c(body.as_bytes()));
        assert!(
            WalBase::parse(&forged).is_err(),
            "unknown field must refuse"
        );
        println!("405-2 base header parse cases N=4 (live, resetting, crc, unknown)");
    }

    #[test]
    fn base_header_created_on_first_open_405_2() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(dir.path(), base_cfg(4096)).expect("open");
        assert_eq!(wal.wal_base(), (0, 0, 0), "genesis base");
        assert_eq!(
            read_base_header(dir.path()).expect("read"),
            Some(WalBase {
                seq: 0,
                term: 0,
                leader: 0,
                resetting: false
            })
        );
        wal.append_with_leader(RecordKind::Noop, 1, 3)
            .expect("append");
        wal.close().expect("close");
        let wal = Wal::open(dir.path(), base_cfg(4096)).expect("reopen");
        assert_eq!(wal.wal_base(), (0, 0, 0));
        assert_eq!(wal.first_seq(), 1);
        println!("405-2 genesis base cases N=2 (create, reopen)");
    }

    /// The regression this step exists for: reset, stop BEFORE the
    /// first post-reset append, restart. Pre-#405 the reopened WAL
    /// floored at seq 1 and the leader's `base + 1` entry gap-fataled
    /// (the shape the three startup repairs papered over).
    #[test]
    fn reset_to_survives_restart_with_empty_wal_405_2() {
        let dir = tempfile::tempdir().expect("tempdir");
        {
            let wal = Wal::open(dir.path(), base_cfg(4096)).expect("open");
            for _ in 0..3 {
                wal.append_with_leader(RecordKind::Noop, 7, 3)
                    .expect("append");
            }
            wal.reset_to(100, 7, 3).expect("reset");
            wal.close().expect("close");
        }
        let wal = Wal::open(dir.path(), base_cfg(4096)).expect("reopen");
        assert_eq!(wal.wal_base(), (100, 7, 3), "base exact from header");
        assert_eq!(wal.first_seq(), 101);
        assert_eq!(wal.next_seq(), 101);
        assert_eq!(wal.last_seq(), 100);
        let rec = wal
            .append_with_leader(RecordKind::Noop, 7, 3)
            .expect("append at base+1 after restart");
        assert_eq!(rec.seq, 101);
        println!("405-2 reset-restart cases N=1 (empty WAL reopens at base 100)");
    }

    #[test]
    fn compact_before_writes_exact_base_405_2() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(dir.path(), base_cfg(200)).expect("open");
        for seq in 1..=18u64 {
            let (term, leader) = if seq <= 9 { (1, 3) } else { (2, 4) };
            wal.append_with_leader(RecordKind::Noop, term, leader)
                .expect("append");
        }
        let infos = wal.segment_infos();
        assert!(infos.len() >= 3, "need several segments: {infos:?}");
        let new_first = infos[1].0;
        let base_seq = new_first - 1;
        let (expect_term, expect_leader) = wal
            .term_leader_at(base_seq)
            .expect("frame at new base still indexed");
        wal.compact_before(new_first).expect("compact");
        assert_eq!(wal.wal_base(), (base_seq, expect_term, expect_leader));
        assert_eq!(wal.first_seq(), new_first);
        assert!(
            !dir.path().join(segment_name(infos[0].0)).exists(),
            "dropped segment unlinked"
        );
        wal.close().expect("close");
        let wal = Wal::open(dir.path(), base_cfg(200)).expect("reopen");
        assert_eq!(
            wal.wal_base(),
            (base_seq, expect_term, expect_leader),
            "base exact after reopen for non-empty compacted WAL"
        );
        assert_eq!(wal.first_seq(), new_first);
        assert!(wal.read_at(base_seq).expect("read").is_none());
        assert!(wal.read_at(new_first).expect("read").is_some());
        println!("405-2 compact-base cases N=18 appends, base_seq={base_seq}");
    }

    /// Review #463 regression: `before_seq` at/past the active
    /// segment's last seq puts the active segment in `to_delete`
    /// too, but the unlink loop always retains it — the new base
    /// must be derived from the RETAINED segments (active included)
    /// and published before any unlink, or the next open refuses
    /// the directory (`first_seq - 1 != base_seq`). The Raft purge
    /// reaches this shape when applied == last_seq
    /// (before == last+1).
    #[test]
    fn compact_before_past_active_last_advances_base_405_2() {
        for trial in 0..3u64 {
            let dir = tempfile::tempdir().expect("tempdir");
            let wal = Wal::open(dir.path(), base_cfg(200)).expect("open");
            // trial 2: a single segment only (no sealed segments).
            let n = if trial == 2 { 3 } else { 14 };
            for seq in 1..=n {
                let (term, leader) = if seq <= 9 { (1, 3) } else { (2, 4) };
                wal.append_with_leader(RecordKind::Noop, term, leader)
                    .expect("append");
            }
            let infos = wal.segment_infos();
            let active_first = infos.last().expect("active segment").0;
            let expect_base = active_first - 1;
            let (expect_term, expect_leader) = if expect_base == 0 {
                (0, 0)
            } else {
                wal.term_leader_at(expect_base)
                    .expect("frame at retained base still indexed")
            };
            let last = wal.last_seq();
            let before = match trial {
                0 => last + 1,
                1 => u64::MAX - 1,
                _ => last + 1,
            };
            wal.compact_before(before)
                .expect("compact past active last");
            assert_eq!(
                wal.wal_base(),
                (expect_base, expect_term, expect_leader),
                "trial {trial}: base advanced to retained active segment"
            );
            assert_eq!(wal.first_seq() - 1, wal.wal_base().0, "trial {trial}");
            assert_eq!(wal.first_seq(), active_first, "trial {trial}");
            for (f, _, _) in &infos[..infos.len() - 1] {
                assert!(
                    !dir.path().join(segment_name(*f)).exists(),
                    "trial {trial}: sealed segment {f} unlinked"
                );
            }
            assert!(
                dir.path().join(segment_name(active_first)).exists(),
                "trial {trial}: active segment retained"
            );
            // Review #466: the LIVE Wal must still serve the retained
            // frames immediately after the compaction (no restart):
            // the in-memory index trims to the durable floor, never
            // to the requested before_seq.
            let live_last = wal
                .read_at(last)
                .expect("live read_at(last) after compact past active");
            assert!(
                live_last.is_some(),
                "trial {trial}: live last frame retained"
            );
            let (lt, ll) = if last <= 9 { (1, 3) } else { (2, 4) };
            assert_eq!(
                wal.term_leader_at(last),
                Some((lt, ll)),
                "trial {trial}: live term/leader at last"
            );
            assert!(
                wal.read_at(active_first)
                    .expect("live read_at(first)")
                    .is_some(),
                "trial {trial}: live first retained frame readable"
            );
            wal.close().expect("close");
            let wal = Wal::open(dir.path(), base_cfg(200)).expect("reopen after compact");
            assert_eq!(wal.wal_base(), (expect_base, expect_term, expect_leader));
            assert_eq!(wal.first_seq(), active_first);
            assert_eq!(wal.last_seq(), last);
            assert!(wal.read_at(last).expect("read").is_some());
            let rec = wal
                .append_with_leader(RecordKind::Noop, 2, 4)
                .expect("append after reopen");
            assert_eq!(rec.seq, last + 1);
        }
        println!("405-2 compact-past-active cases N=3 (last+1, beyond, single-segment)");
    }

    /// Review #466 boundary matrix (live process, no restart):
    /// every `before_seq` boundary — first, last, last+1, far
    /// beyond — leaves the live Wal serving exactly the retained
    /// frames, with `first_seq - 1 == base_seq` in memory and
    /// after reopen. Before the fix, the past-active boundaries
    /// trimmed the live index to `before_seq` and `read_at(last)`
    /// returned LogGap on frames still on disk.
    #[test]
    fn compact_before_boundaries_keep_live_index_405_2() {
        // (trial name, before selector)
        for trial in 0..5u64 {
            let dir = tempfile::tempdir().expect("tempdir");
            let wal = Wal::open(dir.path(), base_cfg(200)).expect("open");
            for seq in 1..=14u64 {
                let (term, leader) = if seq <= 9 { (1, 3) } else { (2, 4) };
                wal.append_with_leader(RecordKind::Noop, term, leader)
                    .expect("append");
            }
            let infos = wal.segment_infos();
            let first_seg_first = infos[0].0;
            let second_seg_first = infos[1].0;
            let active_first = infos.last().expect("active").0;
            let last = wal.last_seq();
            let before = match trial {
                0 => first_seg_first,  // boundary: first
                1 => second_seg_first, // boundary: first sealed drop
                2 => last,             // boundary: last
                3 => last + 1,         // boundary: last+1 (past active)
                _ => u64::MAX - 1,     // boundary: far beyond
            };
            wal.compact_before(before).expect("compact at boundary");
            // Live-process invariants at every boundary.
            assert_eq!(wal.first_seq() - 1, wal.wal_base().0, "trial {trial}");
            assert_eq!(wal.last_seq(), last, "trial {trial}");
            let live = wal.read_at(last).expect("live read_at(last) at boundary");
            assert!(live.is_some(), "trial {trial}: live last retained");
            assert_eq!(
                wal.term_leader_at(last),
                Some((2, 4)),
                "trial {trial}: live identity at last"
            );
            assert!(
                wal.read_at(wal.first_seq())
                    .expect("live read_at(first_seq)")
                    .is_some(),
                "trial {trial}: live first retained readable"
            );
            if trial >= 3 {
                // Past-active boundaries: nothing at/above the
                // retained floor may be lost from the live index,
                // and the floor is the active segment's first seq.
                assert_eq!(wal.first_seq(), active_first, "trial {trial}");
                assert_eq!(wal.wal_base(), (active_first - 1, 2, 4), "trial {trial}");
            }
            wal.close().expect("close");
            let wal = Wal::open(dir.path(), base_cfg(200)).expect("reopen at boundary");
            assert_eq!(
                wal.first_seq() - 1,
                wal.wal_base().0,
                "trial {trial} reopen"
            );
            assert_eq!(wal.last_seq(), last, "trial {trial} reopen");
            assert!(wal.read_at(last).expect("read").is_some());
        }
        println!(
            "405-2 compact boundaries live-index cases N=5 (first, sealed, last, last+1, far)"
        );
    }

    /// Review #463 kill stages for the past-active shape: crash
    /// after the header-first write, before/within the unlinks —
    /// the reopen must sweep to the retained segment and verify.
    #[test]
    fn compact_past_active_header_first_crash_windows_reopen_405_2() {
        for stage in 0..2u64 {
            let dir = tempfile::tempdir().expect("tempdir");
            let (active_first, expect_base, expect_term, expect_leader, first_seg);
            {
                let wal = Wal::open(dir.path(), base_cfg(200)).expect("open");
                for seq in 1..=14u64 {
                    let (term, leader) = if seq <= 9 { (1, 3) } else { (2, 4) };
                    wal.append_with_leader(RecordKind::Noop, term, leader)
                        .expect("append");
                }
                let infos = wal.segment_infos();
                active_first = infos.last().expect("active").0;
                first_seg = infos[0].0;
                expect_base = active_first - 1;
                let tl = wal
                    .term_leader_at(expect_base)
                    .expect("frame at retained base");
                expect_term = tl.0;
                expect_leader = tl.1;
                wal.close().expect("close");
            }
            // Stage 0: crash after header write, before any unlink.
            // Stage 1: crash after the first sealed unlink.
            write_live_base_header(dir.path(), expect_base, expect_term, expect_leader)
                .expect("write advanced header");
            if stage == 1 {
                std::fs::remove_file(dir.path().join(segment_name(first_seg)))
                    .expect("unlink first sealed segment");
            }
            let wal = Wal::open(dir.path(), base_cfg(200))
                .expect("reopen sweeps to retained active segment");
            assert_eq!(wal.wal_base(), (expect_base, expect_term, expect_leader));
            assert_eq!(wal.first_seq(), active_first);
            assert_eq!(wal.last_seq(), 14);
            assert!(wal.read_at(14).expect("read").is_some());
            let remaining = wal_segment_files(dir.path());
            assert_eq!(remaining.len(), 1, "stage {stage}: only active retained");
        }
        println!("405-2 past-active crash windows N=2 (post-header, mid-unlink)");
    }

    /// Crash between the compaction header write and the unlinks:
    /// segments at/below the base are swept at open.
    #[test]
    fn open_sweeps_segments_at_or_below_base_405_2() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (seg1_first, seg1_last, term, leader);
        {
            let wal = Wal::open(dir.path(), base_cfg(200)).expect("open");
            for _ in 0..12 {
                wal.append_with_leader(RecordKind::Noop, 4, 6)
                    .expect("append");
            }
            let infos = wal.segment_infos();
            seg1_first = infos[0].0;
            seg1_last = infos[0].1;
            let tl = wal.term_leader_at(seg1_last).expect("frame");
            term = tl.0;
            leader = tl.1;
            wal.close().expect("close");
        }
        // Simulate the crash window: header advanced, unlink not done.
        write_live_base_header(dir.path(), seg1_last, term, leader).expect("write header");
        assert!(dir.path().join(segment_name(seg1_first)).exists());
        let wal = Wal::open(dir.path(), base_cfg(200)).expect("reopen sweeps");
        assert!(
            !dir.path().join(segment_name(seg1_first)).exists(),
            "segment at/below base swept at open"
        );
        assert_eq!(wal.wal_base(), (seg1_last, term, leader));
        assert_eq!(wal.first_seq(), seg1_last + 1);
        assert!(wal.read_at(seg1_last + 1).expect("read").is_some());
        println!("405-2 sweep cases N=1 (seg1 last={seg1_last} swept)");
    }

    /// Crash after the resetting header (reset_to commit point),
    /// before the segment sweep: open completes the reset.
    #[test]
    fn open_resolves_resetting_header_405_2() {
        let dir = tempfile::tempdir().expect("tempdir");
        {
            let wal = Wal::open(dir.path(), base_cfg(4096)).expect("open");
            for _ in 0..6 {
                wal.append_with_leader(RecordKind::Noop, 2, 5)
                    .expect("append");
            }
            wal.close().expect("close");
        }
        write_base_header(
            dir.path(),
            WalBase {
                seq: 6,
                term: 2,
                leader: 5,
                resetting: true,
            },
        )
        .expect("write resetting");
        assert!(!wal_segment_files(dir.path()).is_empty());
        let wal = Wal::open(dir.path(), base_cfg(4096)).expect("reopen resolves");
        assert_eq!(wal.wal_base(), (6, 2, 5));
        assert_eq!(wal.first_seq(), 7);
        assert_eq!(wal.last_seq(), 6);
        assert!(wal_segment_files(dir.path()).is_empty(), "all swept");
        let text = std::fs::read_to_string(dir.path().join(WAL_BASE_FILE)).expect("read");
        assert!(text.contains("state=live"), "header rewritten live: {text}");
        let rec = wal
            .append_with_leader(RecordKind::Noop, 2, 5)
            .expect("append at base+1");
        assert_eq!(rec.seq, 7);
        println!("405-2 resetting-resolve cases N=1 (base 6)");
    }

    fn wal_segment_files(dir: &Path) -> Vec<PathBuf> {
        std::fs::read_dir(dir)
            .expect("read dir")
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.extension().is_some_and(|x| x == "seg"))
            .collect()
    }

    #[test]
    fn missing_or_corrupt_base_refuses_open_405_2() {
        // Missing header with segments present: refuse, segments intact.
        let dir = tempfile::tempdir().expect("tempdir");
        let seg_bytes;
        {
            let wal = Wal::open(dir.path(), base_cfg(4096)).expect("open");
            wal.append(RecordKind::Noop, 1).expect("append");
            wal.close().expect("close");
            seg_bytes = std::fs::read(dir.path().join(segment_name(1))).expect("seg");
            std::fs::remove_file(dir.path().join(WAL_BASE_FILE)).expect("remove BASE");
        }
        let err = match Wal::open(dir.path(), base_cfg(4096)) {
            Ok(_) => panic!("missing BASE with segments must refuse"),
            Err(e) => e,
        };
        assert!(
            err.to_string().contains("BASE"),
            "refusal names BASE: {err}"
        );
        assert_eq!(
            std::fs::read(dir.path().join(segment_name(1))).expect("seg after"),
            seg_bytes,
            "segments byte-identical after refusal"
        );
        // Corrupt CRC refuses before any segment is touched.
        let dir2 = tempfile::tempdir().expect("tempdir");
        {
            let wal = Wal::open(dir2.path(), base_cfg(4096)).expect("open2");
            wal.append(RecordKind::Noop, 1).expect("append");
            wal.close().expect("close");
            let text = std::fs::read_to_string(dir2.path().join(WAL_BASE_FILE)).expect("read");
            std::fs::write(
                dir2.path().join(WAL_BASE_FILE),
                text.replace("base_seq=0", "base_seq=9"),
            )
            .expect("tamper");
        }
        let err = match Wal::open(dir2.path(), base_cfg(4096)) {
            Ok(_) => panic!("corrupt BASE crc must refuse"),
            Err(e) => e,
        };
        assert!(
            err.to_string().contains("crc"),
            "refusal names the CRC: {err}"
        );
        println!("405-2 missing/corrupt BASE cases N=2 (missing, crc)");
    }

    #[test]
    fn base_invariant_violation_refuses_open_405_2() {
        let dir = tempfile::tempdir().expect("tempdir");
        {
            let wal = Wal::open(dir.path(), base_cfg(200)).expect("open");
            for _ in 0..12 {
                wal.append(RecordKind::Noop, 1).expect("append");
            }
            wal.close().expect("close");
        }
        // Hand-delete the head segment: first-1 (genesis 0) no longer
        // matches the retained head — refuse instead of guessing.
        let mut segs = wal_segment_files(dir.path());
        segs.sort();
        assert!(segs.len() > 1);
        std::fs::remove_file(&segs[0]).expect("delete head segment");
        let err = match Wal::open(dir.path(), base_cfg(200)) {
            Ok(_) => panic!("base invariant violation must refuse"),
            Err(e) => e,
        };
        assert!(
            err.to_string().contains("BASE"),
            "refusal names BASE: {err}"
        );
        println!("405-2 invariant-violation cases N=1");
    }

    #[test]
    fn truncate_down_to_base_never_moves_base_405_2() {
        let dir = tempfile::tempdir().expect("tempdir");
        let base;
        {
            let wal = Wal::open(dir.path(), base_cfg(200)).expect("open");
            for _ in 0..12 {
                wal.append_with_leader(RecordKind::Noop, 3, 7)
                    .expect("append");
            }
            let new_first = wal.segment_infos()[1].0;
            wal.compact_before(new_first).expect("compact");
            base = wal.wal_base();
            assert_eq!(base.0, new_first - 1);
            wal.truncate_after(base.0).expect("truncate down to base");
            assert_eq!(wal.wal_base(), base, "truncation never moves base");
            assert_eq!(wal.first_seq(), base.0 + 1);
            assert_eq!(wal.last_seq(), base.0);
            // Below-base truncate clamps to the same state.
            wal.truncate_after(0).expect("truncate below base clamps");
            assert_eq!(wal.wal_base(), base);
            assert_eq!(wal.last_seq(), base.0);
            wal.close().expect("close");
        }
        let wal = Wal::open(dir.path(), base_cfg(200)).expect("reopen");
        assert_eq!(wal.wal_base(), base);
        let rec = wal
            .append_with_leader(RecordKind::Noop, 3, 7)
            .expect("append at base+1");
        assert_eq!(rec.seq, base.0 + 1);
        println!("405-2 truncate-to-base cases N=2 (to base, below base)");
    }

    /// F-12: `Wal::close` must report a failed final sync instead
    /// of returning `Ok` while the tail is not durable.
    #[test]
    fn f12_close_surfaces_sync_failure() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::Batch,
            },
        )
        .expect("open wal");
        wal.append(RecordKind::Noop, 1).expect("append 1");
        wal.set_fault_fsync(true);
        let _ = wal.append(RecordKind::Noop, 1); // written, sync fails
        let res = wal.close();
        wal.set_fault_fsync(false);
        assert!(res.is_err(), "close must surface the failed final sync");
    }

    /// F-13: frame-length conversion must error at the 2^32
    /// boundary instead of truncating.
    #[test]
    fn f13_frame_len_checked_boundary() {
        assert_eq!(checked_frame_len(0).expect("zero"), 4);
        assert_eq!(
            checked_frame_len(u32::MAX as usize - 4).expect("max"),
            u32::MAX
        );
        assert!(
            checked_frame_len(u32::MAX as usize - 3).is_err(),
            "one past the u32 frame length must error"
        );
    }

    /// `read_range_raw` returns exactly the stored frame bytes (the
    /// same bytes `read_at` decodes), across a segment rotation,
    /// stops at the first missing seq, and is empty outside the
    /// retained range — the replication fetch/streamer fast path
    /// relies on byte-equality with the decode path.
    #[test]
    fn read_range_raw_matches_read_at_across_segments() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 64,
                sync: WalSync::Batch,
            },
        )
        .expect("open wal");
        let mut expected: Vec<Vec<u8>> = Vec::new();
        for i in 0..6 {
            let rec = wal
                .append(RecordKind::Noop, 1)
                .unwrap_or_else(|_| panic!("append {i}"));
            expected.push(encode_frame_bytes(&rec).expect("encode"));
        }
        assert!(wal.segment_infos().len() > 1, "rotation must have occurred");

        let raw = wal.read_range_raw(1, 6).expect("raw range");
        assert_eq!(raw, expected, "raw frames must equal encoded frames");
        for (i, frame) in raw.iter().enumerate() {
            let decoded = wal
                .read_at(i as u64 + 1)
                .expect("read_at")
                .expect("present");
            assert_eq!(decoded.seq, i as u64 + 1);
            let raw_decoded = decode_frame_bytes(frame)
                .expect("decode raw")
                .expect("some");
            assert_eq!(
                (raw_decoded.seq, raw_decoded.term),
                (decoded.seq, decoded.term)
            );
            assert_eq!(
                encode_frame_bytes(&raw_decoded).expect("re-encode raw"),
                *frame,
                "raw frame must decode to the read_at record"
            );
        }
        // Sub-range, past-the-end stop, and empty ranges.
        assert_eq!(
            wal.read_range_raw(3, 4).expect("sub"),
            expected[2..4].to_vec()
        );
        assert_eq!(
            wal.read_range_raw(5, 99).expect("tail"),
            expected[4..].to_vec()
        );
        assert!(wal.read_range_raw(7, 9).expect("past end").is_empty());
        assert!(wal.read_range_raw(4, 3).expect("inverted").is_empty());
        wal.close().expect("close");
    }

    /// A frame with valid index/length but a damaged CRC (torn write
    /// or bit rot after indexing) must be refused by `read_range_raw`
    /// just as `read_at` + `decode_frame` refuses it. The manual
    /// streamer ships raw frames verbatim, so without this check a
    /// corrupt frame would reach a follower and poison it.
    #[test]
    fn read_range_raw_refuses_crc_damaged_frame() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::None,
            },
        )
        .expect("open wal");
        for _ in 0..3 {
            wal.append(RecordKind::Noop, 1).expect("append");
        }
        // Flip a payload byte of seq 2 in place; the index entry stays.
        let (seg_first, offset, total_len) = {
            let g = wal.lock();
            let e = g.index.get(2).expect("indexed");
            (e.segment_first, e.offset, e.total_len as usize)
        };
        let path = dir.path().join(segment_name(seg_first));
        let mut bytes = fs::read(&path).expect("read segment");
        bytes[offset as usize + total_len - 1] ^= 0xFF;
        fs::write(&path, &bytes).expect("write damaged segment");

        assert!(
            wal.read_range_raw(1, 3).is_err(),
            "raw read must refuse a CRC-damaged frame"
        );
        // The decode path agrees (it never accepted the frame).
        assert!(wal.read_at(2).is_err());
        wal.close().expect("close");
    }
}
