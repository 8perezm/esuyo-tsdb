//! Snapshot creation, transfer bookkeeping and installation.
//!
//! Not gated behind the `server` feature (round-5 INFO): the
//! module is pure filesystem/engine work with no tokio/pg
//! dependencies, and `ops::backup_online` (compiled in every
//! feature combination) builds on it. Gating it broke
//! `--no-default-features` builds with 6 E0433 errors.
//!
//! A snapshot is a point-in-time copy of the data files (everything under
//! the root except `wal/`, `.repl_state` and stray temp dirs) plus a
//! manifest of `(path, len, crc32c)` entries at a given applied seq.
//! The manifest (design §5.4, task A4) additionally carries two
//! sections captured under the snapshot locks:
//!
//! - `visible`: the published row count of every disk partition at
//!   snapshot time. Live column files are copied truncated to
//!   exactly these counts, and install seeds each handle's visible
//!   map from this section (rather than trusting a physical scan
//!   alone — an in-place COPY tail truncated away at copy time can
//!   never leak through).
//! - `open_tx`: every transaction still open at snapshot time
//!   (txid, table, schema version, first seq, next chunk seq and
//!   per-partition placement/start/rows-so-far). Staging files
//!   (`.seg-<txid>--*`, `.copy-tmp-<txid>`) belonging to a listed
//!   tx are *included* in the snapshot; staging of unlisted
//!   (crashed/abandoned) txs is excluded, as are `.alter-tmp-*`
//!   ALTER builds (a snapshot taken during an ALTER pre-build
//!   therefore carries the pre-ALTER schema; the ALTER record
//!   replays after install and builds/publishes on the follower).
//!
//! The manifest `seq` remains the *blocked-durable* applied seq
//! (never past an open tx's first chunk, §5.2): install resets the
//! WAL to it and the log replay that follows re-lands any open
//! tx's chunks redo-transiently (segment/staging files truncate
//! to their acknowledged prefix first) and publishes/aborts at
//! the tx's resolution record — including in-memory staging,
//! which only replay can rebuild. This keeps one recovery
//! authority (the log) across restarts, at the cost of replaying
//! chunk records the snapshot already describes.
//! Installation swaps directories on the same engine (Windows-safe:
//! writers/mmaps/WAL are closed first, renames are retried, and the old
//! root is deleted only after a successful reopen — or kept aside as
//! `<root>.diverged-<ts>` when local divergent data must be preserved).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::log::{crc32c, Wal};
use super::state::ReplState;
use crate::error::{Error, Result};

/// Re-wrap an error with snapshot-capture context, preserving the
/// io error kind (NotFound stays NotFound) so a vanished-file race
/// names the exact site instead of a bare "No such file or
/// directory" in the node log.
fn snap_io_ctx(e: Error, ctx: String) -> Error {
    match e {
        Error::Io(io) => Error::Io(std::io::Error::new(io.kind(), format!("{ctx}: {io}"))),
        other => Error::Io(std::io::Error::other(format!("{ctx}: {other}"))),
    }
}

// Fault-inject pause (#523): point 1 parks the capture thread after the
// catalog read guard, snapshot gate and tier fence are held, before the
// capture walk reads the catalog. Scoped to one engine root (the state
// is process-global, so an unscoped park could catch another test's
// snapshot in the same binary). Mirrors the bg-seal pause hooks.
#[cfg(any(test, feature = "fault-inject"))]
static SNAPSHOT_PAUSE_POINT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
#[cfg(any(test, feature = "fault-inject"))]
static SNAPSHOT_PAUSE_REACHED: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
#[cfg(any(test, feature = "fault-inject"))]
static SNAPSHOT_PAUSE_RELEASE: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static SNAPSHOT_PAUSE_ROOT: std::sync::Mutex<Option<PathBuf>> = std::sync::Mutex::new(None);

/// Arm a one-shot snapshot-capture pause at `point` (1 = after the
/// catalog read guard is held, before the capture walk) for snapshots
/// whose engine root is under `root` (`None` = every root).
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_snapshot_pause_for_root(point: u32, root: Option<&std::path::Path>) {
    *SNAPSHOT_PAUSE_ROOT
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = root.map(std::path::Path::to_path_buf);
    SNAPSHOT_PAUSE_RELEASE.store(false, std::sync::atomic::Ordering::SeqCst);
    SNAPSHOT_PAUSE_REACHED.store(0, std::sync::atomic::Ordering::SeqCst);
    SNAPSHOT_PAUSE_POINT.store(point, std::sync::atomic::Ordering::SeqCst);
}

/// Wait until a capture parks at `point` (false on timeout).
#[cfg(any(test, feature = "fault-inject"))]
pub fn wait_snapshot_pause(point: u32, timeout: Duration) -> bool {
    let deadline = std::time::Instant::now() + timeout;
    while std::time::Instant::now() < deadline {
        if SNAPSHOT_PAUSE_REACHED.load(std::sync::atomic::Ordering::SeqCst) == point {
            return true;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    false
}

/// Release a parked capture.
#[cfg(any(test, feature = "fault-inject"))]
pub fn release_snapshot_pause() {
    SNAPSHOT_PAUSE_RELEASE.store(true, std::sync::atomic::Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
fn snapshot_pause_checkpoint(point: u32, root: &std::path::Path) {
    use std::sync::atomic::Ordering;
    let applies = {
        let scoped = SNAPSHOT_PAUSE_ROOT
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        SNAPSHOT_PAUSE_POINT.load(Ordering::SeqCst) == point
            && scoped.as_ref().is_none_or(|t| root.starts_with(t))
    };
    if !applies {
        return;
    }
    SNAPSHOT_PAUSE_REACHED.store(point, Ordering::SeqCst);
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    while !SNAPSHOT_PAUSE_RELEASE.load(Ordering::SeqCst) && std::time::Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(1));
    }
    if SNAPSHOT_PAUSE_POINT.load(Ordering::SeqCst) == point {
        SNAPSHOT_PAUSE_POINT.store(0, Ordering::SeqCst);
    }
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn snapshot_pause_checkpoint(_point: u32, _root: &std::path::Path) {}

/// File-naming detail for a snapshot refusal on a damaged partition
/// (#468): the live-row verdict's own message is generic ("visible
/// rows N exceed physical rows 0"), so name the offending column
/// file from the partition's checksum report — strict-manifest
/// issue first, then the first sidecar mismatch/missing/shorter
/// file (ops' refusal wording, so online backup keeps naming the
/// file and its `.checksums` sidecar), then a bare scan for a
/// missing/empty schema column file. Falls back to the original
/// error text when nothing more specific is found.
fn damaged_partition_detail(
    storage: &Path,
    schema: &[crate::types::ColumnDef],
    fallback: &Error,
) -> String {
    use crate::partition::ColumnChecksumStatus;
    if let Ok(report) = crate::partition::verify_partition_checksums_report(storage, schema) {
        if let Some(issue) = &report.manifest_issue {
            return issue.clone();
        }
        for (name, status) in &report.columns {
            let joined = storage.join(name);
            let path = joined.display();
            match status {
                ColumnChecksumStatus::Mismatch {
                    recorded_len,
                    recorded_crc,
                    computed_crc,
                } => {
                    return format!(
                        "{path} (prefix CRC mismatch vs .checksums: recorded \
                         {recorded_crc:08x} computed {computed_crc:08x} over \
                         {recorded_len} bytes)"
                    );
                }
                ColumnChecksumStatus::MissingFile { .. } => {
                    return format!("{path} (recorded in .checksums but missing from source)");
                }
                ColumnChecksumStatus::ShorterThanRecorded {
                    recorded_len,
                    actual_len,
                } => {
                    return format!(
                        "{path} (shorter than recorded in .checksums: \
                         {actual_len} < {recorded_len} bytes)"
                    );
                }
                _ => {}
            }
        }
        if let Some(msg) = report.corruption() {
            return msg;
        }
    }
    for def in schema {
        let path = storage.join(crate::types::column_file_name(&def.name));
        match std::fs::metadata(&path) {
            Err(_) => return format!("{} (column file missing)", path.display()),
            Ok(meta) if meta.len() == 0 => {
                return format!("{} (column file empty)", path.display());
            }
            _ => {}
        }
    }
    fallback.to_string()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotEntry {
    pub path: String, // relative, '/'-separated
    pub len: u64,
    pub crc: u32,
}

/// One partition's published row count at snapshot time (design
/// §5.4 `visible` section). `date` is the dotted `YYYY.MM.DD` form.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotVisible {
    pub table: String,
    pub date: String,
    pub rows: u64,
}

/// One touched partition of an open transaction at snapshot time
/// (design §5.4 `open_tx` section). `placement` is the
/// `TxPlacement` tag (0=InPlace, 1=NewPartition, 2=Segment).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotOpenTxPartition {
    pub date: String,
    pub placement: u8,
    pub start_row: u64,
    pub rows_so_far: u64,
}

/// One transaction still open at snapshot time (design §5.4
/// `open_tx` section). `first_seq` anchors the blocked watermark
/// and `next_chunk_seq` the chunk-sequence check when the log
/// replays the transaction after install.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotOpenTx {
    pub txid: u64,
    pub table: String,
    pub schema_version: u64,
    pub first_seq: u64,
    pub next_chunk_seq: u64,
    pub partitions: Vec<SnapshotOpenTxPartition>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotManifest {
    pub seq: u64,
    pub term: u64,
    /// Proposing leader node id of the record at `seq` (issue #405
    /// step 405-1, moved up from 405-3): the creator takes it from
    /// that frame (v3); `None` when the creator no longer retained
    /// the frame or no u64 leader exists (manual mode). With `term`
    /// it reconstructs the snapshot base `LogId` exactly when the
    /// frame itself is purged — no leader is ever invented.
    pub base_leader: Option<u64>,
    pub entries: Vec<SnapshotEntry>,
    /// Published rows per partition at snapshot time (§5.4).
    /// Empty for v1 manifests (install derives counts physically).
    pub visible: Vec<SnapshotVisible>,
    /// Transactions open at snapshot time (§5.4). Empty for v1
    /// manifests and whenever no COPY was in flight.
    pub open_tx: Vec<SnapshotOpenTx>,
    /// Every live disk table in the leader's catalog at snapshot
    /// time. A table that was created (and possibly renamed) but
    /// never written to any date has no `.schema` file anywhere,
    /// so file-based rediscovery at install cannot find it — and
    /// the next ALTER/RENAME/DROP record for it then fails as an
    /// unknown-table log gap, fail-stopping the follower forever.
    /// Install registers these handles and seeds their name
    /// epochs. Empty for v1 manifests.
    pub tables: Vec<SnapshotTable>,
    /// CRC32C of the creator's encoded WAL record at `seq` (the
    /// snapshot base), when the creator still held that record.
    /// Install reset the follower's WAL to `seq`, so the follower
    /// has no local record at the base to verify a successor
    /// leader's probe record against; this CRC (with `term`) is
    /// that verification — it catches a diverged snapshot base
    /// even when the successor's term value coincides with the
    /// snapshot's. `None` for v1 manifests and when the creator's
    /// WAL no longer retained the base record.
    pub base_record_crc: Option<u32>,
    /// Cluster identity tag (#304): an HMAC-SHA256 (hex) of a fixed
    /// label under the cluster secret — never the secret itself —
    /// stamped by the Raft snapshot builder (the only package
    /// builder that stamps it; online backups and the manual-mode
    /// wire path leave it `None`). A follower refuses to install a
    /// Raft package whose tag differs from its own cluster's tag, so
    /// a package built by another cluster (different secret) can
    /// never be installed even when every CRC and seq agrees.
    pub cluster_tag: Option<String>,
    /// Column files required by visible partitions but absent from
    /// the live tree at capture (round-5 HIGH A), recorded only
    /// when the copy was taken with `allow_missing_columns`
    /// (online backup `ALLOW CORRUPT`): the online-backup layer
    /// turns these into manifest `source_corrupt` marks. Empty for
    /// every strict snapshot (a missing required file fails the
    /// capture instead) and never serialized into the manifest
    /// text — it is in-memory bookkeeping between
    /// `create_snapshot_opts` and its caller.
    pub missing_columns: Vec<String>,
}

/// One catalog table carried in the manifest (§5.4 `table` lines).
/// `schema_hex` is the hex of the `.schema` file text
/// (`format_schema_with_header` form) for the table's schema at
/// snapshot time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotTable {
    pub name: String,
    pub table_id: u64,
    pub schema_version: u64,
    pub cluster_by: Option<String>,
    pub schema_hex: String,
}

fn hex_encode_bytes(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

fn hex_decode_bytes(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let hi = char::from(bytes[i]).to_digit(16)?;
        let lo = char::from(bytes[i + 1]).to_digit(16)?;
        out.push(((hi << 4) | lo) as u8);
        i += 2;
    }
    Some(out)
}

fn ts_suffix() -> String {
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    format!("{ms}-{}", std::process::id())
}

fn sibling_with_suffix(root: &Path, suffix: &str) -> PathBuf {
    PathBuf::from(format!("{}{suffix}", root.display()))
}

fn is_skipped_rel(rel: &Path, open_txids: &HashSet<u64>) -> bool {
    let Some(first) = rel.components().next() else {
        return true;
    };
    let first_s = first.as_os_str().to_string_lossy();
    if first_s == "wal"
        || first_s == ".repl_state"
        // #561: persist tmp names carry a `.{pid}.{seq}` suffix.
        || first_s.starts_with(".repl_state.tmp")
        || first_s == ".snapshots"
        || first_s == ".lock"
        || first_s == "snapshot.manifest"
    {
        return true;
    }
    // `.seq` is data and MUST be copied (it carries sequence high-water),
    // but its atomic-write temp file is transient and may be mid-write.
    if first_s == ".seq.tmp" {
        return true;
    }
    // `.roles` atomic-write temps (primary + verified `.bak` copy,
    // issue #616) are transient and may be mid-write/torn; like
    // `.seq.tmp` they are never snapshot data (issue #615).
    if first_s == ".roles.tmp" || first_s == ".roles.bak.tmp" {
        return true;
    }
    // Skip temp/diverged siblings that somehow nest inside root.
    let name = rel.as_os_str().to_string_lossy();
    if name.contains(".incoming-") || name.contains(".old-") || name.contains(".diverged-") {
        return true;
    }
    // Transaction/ALTER staging inside a partition (design §5.4):
    // - `.tx/` standalone journals and `.seal-*` temp dirs: always
    //   skipped (the follower re-derives state from the log; a
    //   journal replayed on the follower could resurrect a COPY
    //   the leader later aborted).
    // - `.alter-tmp-*` build generations (and the
    //   `<table>.cluster.alter-tmp` file): always skipped. A
    //   snapshot taken during an ALTER pre-build carries the
    //   pre-ALTER schema; the ALTER record replays after install
    //   and builds/publishes on the follower. Copying a build
    //   that is still being written would also capture torn
    //   files.
    // - `.seg-<txid>--*` / `.copy-tmp-<txid>` staging: skipped
    //   unless `txid` is in the manifest's open-tx list, in which
    //   case the files are copied so the installed tree is
    //   self-describing for the open tx (log replay after install
    //   redo-truncates them to their acknowledged prefix before
    //   re-landing, so including them is safe; excluding staging
    //   of an *unlisted* tx avoids resurrecting crashed payloads).
    rel.components().any(|c| {
        let s = c.as_os_str().to_string_lossy();
        // Derived-index sidecar temp files: background sidx/gidx
        // builds write `<name>.sidx.tmp` / `<col>.gidx.tmp` and
        // rename into place, so the temp name seen by the walk can
        // vanish before the capture read (Io NotFound aborting the
        // whole snapshot). The temp bytes are never snapshot data,
        // and the renamed sidecar is a derived cache the follower
        // rebuilds from the `.indexes/*.sql` definition (or finds
        // already renamed in the same walk) — always skipped.
        if s.ends_with(".sidx.tmp") || s.ends_with(".gidx.tmp") {
            return true;
        }
        // #586: the retired `.repair-intent` marker is never
        // snapshot data (no current code honours it): skip it so a
        // leftover or planted file is never replicated into an
        // installed follower tree by name.
        if s == crate::partition::REPAIR_INTENT_FILE {
            return true;
        }
        // Detached DROP generations awaiting deferred removal
        // (issue #240): never snapshot data — the DROP already
        // applied; copying the bytes would only resurrect garbage
        // the follower's startup sweep must delete anyway.
        if s == ".tx"
            || s.starts_with(crate::database::DROP_TRASH_PREFIX)
            || s.starts_with(".seal-")
            || s.starts_with(".compress-tmp-")
            || s.starts_with(".alter-decoded-")
            || s.starts_with(".seal-decoded-")
            || s.starts_with(".vacuum-tmp-")
            || s.starts_with(".vacuum-decoded-")
            || s.starts_with(".compression.tmp")
            || s.contains(".alter-tmp")
        {
            return true;
        }
        match crate::partition::tx_staging_txid(&s) {
            Some(txid) => !open_txids.contains(&txid),
            None => false,
        }
    })
}

fn walk_files(root: &Path) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    fn visit(dir: &Path, out: &mut Vec<PathBuf>, is_root: bool) -> Result<()> {
        let rd = match fs::read_dir(dir) {
            Ok(rd) => rd,
            // A subdirectory unlinked by a background cleanup sweep
            // (superseded generations are removed outside the
            // seal-publish guard) since its parent was listed: skip
            // the vanished subtree. The root itself must exist.
            Err(e) if !is_root && e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        for entry in rd {
            let entry = entry?;
            let path = entry.path();
            // Use the dir-entry file type (does not follow links):
            // a symlinked directory must not be recursed into, and a
            // symlinked *file* is pushed as a candidate so the copy
            // plan can refuse it explicitly (round-5 LOW-1: online
            // backups must agree with offline, which refuses
            // symlinks) instead of silently following it.
            match entry.file_type() {
                Ok(ft) if ft.is_dir() => visit(&path, out, false)?,
                Ok(ft) if ft.is_file() || ft.is_symlink() => out.push(path),
                Ok(_) => {}
                Err(_) => {
                    if path.is_dir() {
                        visit(&path, out, false)?;
                    } else if path.is_file() {
                        out.push(path);
                    }
                }
            }
        }
        Ok(())
    }
    if root.is_dir() {
        visit(root, &mut out, true)?;
    }
    out.sort();
    Ok(out)
}

fn rel_string(root: &Path, path: &Path) -> String {
    let rel = path.strip_prefix(root).unwrap_or(path);
    rel.components()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/")
}

/// Create a snapshot of `engine`'s data files into `dest_dir`, returning
/// its manifest. Two phases:
///
/// 1. *Capture* (pipeline barrier + repl write lock + snapshot gate
///    held): settle background seal/vacuum publishes, flush writers,
///    and record the manifest seq, visible counts, per-file copy
///    limits, the file list, and the bytes of every file that can
///    change non-append-only (pointers, tombstone/patch payloads,
///    staging, schema/catalog files). This is the only phase that
///    stalls INSERTs, and it is metadata-sized.
/// 2. *Copy* (locks released; the seal-publish guard and a catalog
///    read guard stay held, so generation flips and DDL cannot move
///    files under the copy): append-only column prefixes are copied
///    capped at the captured limits — concurrent INSERTs extend the
///    files past those limits, which the copy simply does not read —
///    and captured bytes are written verbatim. The manifest is
///    therefore exactly the tree at the captured seq while INSERTs
///    keep flowing (their records sit after `seq` and replay on the
///    follower after install, as with any post-snapshot write).
///
/// Copy pacing options for [`create_snapshot_opts`] (online backup).
#[derive(Default)]
pub struct SnapshotCopyOptions {
    /// Maximum copy throughput in bytes/second for the phase-2 copy
    /// (0 = unlimited). Pacing sleeps between chunks; INSERTs are
    /// never blocked by it beyond normal disk contention.
    pub rate_limit_bytes_per_sec: u64,
    /// `(bytes_copied, planned_bytes)` progress callback, invoked
    /// after each copied file.
    pub progress: Option<std::sync::Arc<dyn Fn(u64, u64) + Send + Sync>>,
    /// Cooperative cancellation checked between files/chunks.
    pub cancel: Option<std::sync::Arc<crate::sql::CancelToken>>,
    /// Online-backup mode: exclude ALL open-transaction staging
    /// (`.seg-<txid>--*`, `.copy-tmp-<txid>`) instead of copying the
    /// staging of transactions listed in the `open_tx` section. A
    /// backup must contain committed state only: staging copied into
    /// a backup tree would be published as committed rows when the
    /// restored tree is opened (HIGH-4), and races the publishing
    /// transaction's rename during the copy (HIGH-1). Replication
    /// snapshots keep the default (`false`): the follower replays
    /// the log after install and redo-truncates staging.
    pub exclude_open_tx_staging: bool,
    /// Online-backup `ALLOW CORRUPT` mode: a column file required
    /// by a visible partition but missing from the live tree at
    /// capture is recorded in [`SnapshotManifest::missing_columns`]
    /// instead of failing the snapshot (round-5 HIGH A). Strict
    /// snapshots (replication, plain online backup) leave this
    /// false and fail loud.
    pub allow_missing_columns: bool,
    /// Bound for the phase-1 settle waits when `Some` (#101): the
    /// pre-drain proceeds best-effort after the bound (the locked
    /// settle below stays authoritative), the pipeline-barrier
    /// drain errors, and the locked settle fails the snapshot
    /// instead of waiting forever. The Raft snapshot builder sets
    /// this because the Raft core awaits the build: an unbounded
    /// settle there wedges the whole core. `None` (the default,
    /// used by online backup) keeps the historical unbounded waits.
    pub settle_bound: Option<Duration>,
}

pub fn create_snapshot(
    engine: &crate::Engine,
    state: &ReplState,
    dest_dir: &Path,
) -> Result<SnapshotManifest> {
    create_snapshot_opts(engine, state, dest_dir, &SnapshotCopyOptions::default())
}

/// Like [`create_snapshot`] with copy pacing (rate limit / progress /
/// cancellation) for online backup. The consistency cut is identical.
pub fn create_snapshot_opts(
    engine: &crate::Engine,
    state: &ReplState,
    dest_dir: &Path,
    copy_opts: &SnapshotCopyOptions,
) -> Result<SnapshotManifest> {
    // #382 round 11: refuse to certify/copy live files from a node
    // whose apply state is poisoned (its live tree may not match its
    // applied seq). Covers online backup and Raft snapshot serving;
    // a restart replays the retained record to convergence first.
    if let Some(reason) = state.apply_poison() {
        return Err(Error::Repl(format!(
            "snapshot refused: apply state poisoned ({reason}); \
             restart to replay to convergence before snapshotting"
        )));
    }
    let root = engine
        .root()
        .ok_or_else(|| Error::Repl("snapshots require an on-disk engine".into()))?
        .to_path_buf();
    // Best-effort pre-drain BEFORE taking the barrier/write lock
    // (wedge3): the locked settle below waits for the single
    // bg-seal/bg-vacuum workers to publish every queued job, and
    // while it waits it holds `repl_write_lock`, freezing SM apply
    // (and every statement waiting on an apply reply) for the whole
    // drain — under sustained load that queue makes snapshot phase 1
    // a multi-second apply freeze, the wedge signature.  Draining
    // first with no locks held lets applies/publishes flow normally;
    // the locked settle then only covers jobs scheduled in the small
    // window between this drain and lock acquisition.  Correctness
    // is unchanged: the locked drain below is still authoritative.
    // One shared settle budget for the whole build (#101 round 2,
    // review F3): the pre-settle, the barrier drain and the locked
    // settle draw from the same deadline, so one failed attempt
    // holds the pipeline barrier + `repl_write_lock` only for the
    // *residual* after the lock-free pre-settle — a permanently
    // unsettled seal then burns its bound lock-free and fails the
    // locked settle instantly, instead of reacquiring the write
    // locks for a fresh full bound on every retry and starving
    // client writes. `wait_all_settled_bounded(0)` still succeeds
    // instantly when everything already settled, so the fast path
    // is unchanged. No phase ever proceeds unsettled: expiry at
    // the locked settle still fails the build.
    let settle_deadline = copy_opts
        .settle_bound
        .map(|b| std::time::Instant::now() + b);
    let settle_remaining = |deadline: Option<std::time::Instant>| -> Duration {
        deadline
            .map(|d| d.saturating_duration_since(std::time::Instant::now()))
            .unwrap_or_default()
    };
    let pre_settle_t0 = std::time::Instant::now();
    match copy_opts.settle_bound {
        Some(bound) => {
            // Best-effort only: proceeding unsettled here is safe
            // (the locked settle below is authoritative), while
            // waiting forever is not (#101).
            if !crate::bg_seal::wait_all_settled_bounded(&root, settle_remaining(settle_deadline))
                || !crate::bg_vacuum::wait_all_settled_bounded(
                    &root,
                    settle_remaining(settle_deadline),
                )
            {
                crate::log_line!(
                    "esuyo-server: snapshot pre-settle exceeded bound {bound:?}; \
                     proceeding to the authoritative locked settle"
                );
            }
        }
        None => {
            crate::bg_seal::wait_all_settled(&root);
            crate::bg_vacuum::wait_all_settled(&root);
            crate::bg_compress::wait_all_settled(&root);
        }
    }
    let pre_settle_ms = pre_settle_t0.elapsed().as_millis();
    // Drain pipelined INSERTs first: the snapshot copies at
    // `applied_seq`, and an appended-but-unapplied record must not
    // sit ahead of that point (its rows would be neither in the
    // files at their visible counts nor skipped by replay).
    let _barrier = match copy_opts.settle_bound {
        Some(bound) => state.pipeline_barrier_begin_cancellable(&move || {
            if settle_deadline.is_some_and(|d| std::time::Instant::now() >= d) {
                Err(Error::Repl(format!(
                    "snapshot pipeline-barrier drain exceeded bound {bound:?} (#101)"
                )))
            } else {
                Ok(())
            }
        })?,
        None => state.pipeline_barrier_begin()?,
    };
    let _wlock = engine.repl_write_lock().lock();
    // Settle background seals before capturing the manifest seq:
    // `applied_seq` advances when a `SealPartition` record is
    // APPLIED (the job is scheduled), not when its publish lands.
    // Capturing seq with a publish still pending would copy
    // pre-publish files under a seq that already includes the
    // record — install+replay would then miss that publish
    // entirely, leaving generation numbers and layout epochs
    // permanently one publish behind the leader (every later
    // DeleteCommit layout fence would mismatch). Draining is safe
    // here: the write lock + pipeline barrier above stop new jobs
    // from being scheduled, and the publish path never takes
    // either lock (nor `seal_publish`, taken below only AFTER the
    // drain, so the worker cannot be blocked on it while we wait).
    let locked_settle_t0 = std::time::Instant::now();
    if let Some(bound) = copy_opts.settle_bound {
        if !crate::bg_seal::wait_all_settled_bounded(&root, settle_remaining(settle_deadline))
            || !crate::bg_vacuum::wait_all_settled_bounded(&root, settle_remaining(settle_deadline))
            || !crate::bg_compress::wait_all_settled_bounded(
                &root,
                settle_remaining(settle_deadline),
            )
        {
            // Fail the build (the Raft core retries it later) rather
            // than wedge the core forever holding the barrier and
            // the repl write lock (#101). Proceeding unsettled here
            // would copy pre-publish files under a seq that already
            // includes the record — divergence, never an option.
            return Err(Error::Repl(format!(
                "snapshot locked settle exceeded bound {bound:?}; build aborted for retry (#101)"
            )));
        }
    } else {
        crate::bg_seal::wait_all_settled(&root);
        // Same drain for background VACUUM publishes: a `VacuumPartition`
        // record advances `applied_seq` at schedule time, so capturing seq
        // with its flip still pending would copy pre-vacuum files under a
        // seq that already includes the record (the follower would then
        // skip the record on replay and miss the publish entirely).
        crate::bg_vacuum::wait_all_settled(&root);
        // Same drain for background COMPRESS publishes (#447): a
        // `CompressPartition` record advances `applied_seq` at
        // schedule time, so capturing seq with its flip pending
        // would copy pre-compress files under a seq that already
        // includes the record.
        crate::bg_compress::wait_all_settled(&root);
    }
    let locked_settle_ms = locked_settle_t0.elapsed().as_millis();
    // #404 F4: settled is not published. A failed record job means the
    // tree lacks what `applied_seq` claims.
    if let Some(e) = crate::bg_latch::error(&root, None) {
        return Err(Error::Repl(format!(
            "{}: its background job failed: {e}",
            crate::bg_latch::SNAPSHOT_REFUSED
        )));
    }
    // Phase-1 timing (wedge3): the locked settle is the only phase-1
    // step whose duration scales with bg-worker queue depth while
    // `repl_write_lock` is held; log slow snapshots so a recurrence
    // is attributable from the node log alone.
    if pre_settle_ms > 1000 || locked_settle_ms > 1000 {
        crate::log_line!(
            "esuyo-server: snapshot settle pre_ms={pre_settle_ms} locked_ms={locked_settle_ms}"
        );
    }
    // Also block generation flips from the background seal/vacuum
    // workers: their publishes do not take `repl_write_lock`, so
    // without this guard they could rename/delete generation files
    // while we walk and copy them. Held through the phase-2 copy:
    // publishes wait, but INSERT appends (which never flip a
    // generation) keep flowing.
    let _seal_pub = crate::cluster::seal_publish_guard();
    // Block DDL (CREATE/DROP/ALTER take the catalog write lock) for
    // the whole snapshot: a DROP deleting a table directory mid-copy
    // would tear the captured tree. INSERTs only read the catalog, so
    // they are unaffected. Held to the end of the function.
    let catalog_read = match engine.catalog().read() {
        Ok(g) => g,
        Err(p) => p.into_inner(),
    };
    let _gate = state.snapshot_gate_write();
    // M9: fence tier moves for the whole snapshot capture/copy so a
    // move cannot switch/delete a source tree mid-walk; new moves wait
    // until the snapshot finishes.
    let _tier_fence = engine.tier_registry().map(|r| r.begin_snapshot());
    // Fault-inject park (#523): the capture holds the catalog read
    // guard, snapshot gate and tier fence here, before the walk below
    // reads the catalog — the exact window a queued DDL writer turns
    // into a self-deadlock if the walk re-acquires the catalog read.
    snapshot_pause_checkpoint(1, &root);
    // Blocked-seq manifest (design §5.4 / A3): while a COPY
    // transaction is open, its `TX_CHUNK` records sit at/after
    // `blocked_before_seq`. Reporting `applied_seq` would claim
    // those records included while their rows are (correctly)
    // unpublished in the copied files, and a follower installing
    // this snapshot would skip their replay and lose the commit.
    // Report the durable (blocked-clamped) seq instead: the copied
    // files may physically contain the open transaction's bytes
    // (invisible via persisted bounds), and replay after install
    // redoes the chunks idempotently and publishes at TX_COMMIT.
    let seq = state.durable_applied_seq();
    let term = state.term();
    // Flush writers + symbol dictionary so files are complete. A
    // flush failure must abort the snapshot: copying partially
    // flushed files while reporting success would install a torn
    // snapshot on followers.
    //
    // Also build the per-column-file byte limit (visible rows ×
    // column width) for every live disk partition: physical files
    // may extend beyond the visible watermark (an open in-place
    // tx's tail), and only the visible prefix may be copied, or the
    // follower would expose uncommitted rows it can never truncate.
    let mut trunc_limits: HashMap<String, u64> = HashMap::new();
    // Column files that MUST be present in the capture walk because
    // the partition publishes visible rows (round-5 HIGH A): a file
    // deleted from the live tree before the backup starts is absent
    // from the walk, and without this check the staged tree (and
    // the backup shipped from it) silently lacks a whole column
    // while its `.schema`/sidecar still list it. Checked against
    // the finished plan below, still under the capture locks, so
    // post-cut generation flips/DROPs cannot false-trigger it.
    let mut required_files: HashSet<String> = HashSet::new();
    // Storage dirs whose generation is compressed (immutable while
    // the seal-publish guard above is held): their files are copied
    // in phase 2 capped at their captured lengths.
    let mut compressed_storage_rels: HashSet<String> = HashSet::new();
    let mut visible_section: Vec<SnapshotVisible> = Vec::new();
    let mut tables_section: Vec<SnapshotTable> = Vec::new();
    {
        // Reuse the read guard taken above: re-acquiring the same std
        // RwLock read on this thread deadlocks whenever a catalog
        // writer queued in between (a pg_catalog refresh takes the
        // write lock without the repl locks held here) — #523.
        for handle in catalog_read.values() {
            handle
                .flush_disk()
                .map_err(|e| snap_io_ctx(e, format!("flush_disk({})", handle.name())))?;
            if handle.is_in_memory() {
                continue;
            }
            // Catalog completeness: record every live disk table,
            // including ones with no partition files yet (created
            // and renamed ahead of their first insert). Install
            // registers handles file rediscovery cannot see.
            {
                let schema_text = crate::types::format_schema_with_header(
                    handle.schema(),
                    handle.table_id(),
                    handle.schema_version(),
                );
                tables_section.push(SnapshotTable {
                    name: handle.name().to_string(),
                    table_id: handle.table_id(),
                    schema_version: handle.schema_version(),
                    cluster_by: handle.cluster_by().map(str::to_string),
                    schema_hex: hex_encode_bytes(schema_text.as_bytes()),
                });
            }
            // Dates known to the catalog cache plus any date the
            // visible map already knows (a partition created by a
            // still-open COPY may have a map entry before it shows
            // in list_dates): the manifest `visible` section must
            // describe every partition the copy truncates.
            let mut dates: BTreeSet<crate::types::Date> = handle
                .list_dates()
                .map_err(|e| snap_io_ctx(e, format!("list_dates({})", handle.name())))?
                .into_iter()
                .collect();
            dates.extend(handle.visible_map_snapshot().keys().copied());
            for date in dates {
                let visible = handle.row_count_for_date(date).map_err(|e| {
                    snap_io_ctx(e, format!("row_count_for_date({},{date})", handle.name()))
                })? as u64;
                // Tier-aware: the live copy may sit in a warm/cold
                // tier root; the canonical rel (date/table/...) is
                // computed against that tier root so the snapshot
                // (and its install onto the receiver's hot root)
                // keeps one rel namespace.
                let (part_root, rel_base) = match engine.tier_registry() {
                    Some(reg) => (
                        reg.date_root(date)?.join(handle.name()),
                        reg.tier_root_of_date(date)?,
                    ),
                    // #343: no live registry — resolve through the
                    // persisted tier files like every other site,
                    // never assume the hot root. The rel base is the
                    // resolved tier root (parent of the date dir).
                    None => {
                        let date_dir = crate::tiering::date_root_on_disk(&root, date)?;
                        let rel_base = date_dir.parent().unwrap_or(&root).to_path_buf();
                        (date_dir.join(handle.name()), rel_base)
                    }
                };
                let storage = crate::partition::resolve_storage_dir(&part_root);
                // #468: never ship a damaged partition in a snapshot:
                // the live-row verdict (damaged registry + strict
                // manifest/sidecar checksum verdict) must hold for
                // every captured partition, loudly. Skipped only in
                // online-backup ALLOW CORRUPT mode
                // (`allow_missing_columns`), where the backup's own
                // source check records the damage as `source_corrupt`
                // and ships it marked instead of refusing.
                if !copy_opts.allow_missing_columns {
                    handle.live_row_count_for_date(date).map_err(|e| {
                        snap_io_ctx(
                            Error::CorruptColumnFile(damaged_partition_detail(
                                &storage,
                                handle.schema(),
                                &e,
                            )),
                            format!("damaged partition check({},{date})", handle.name()),
                        )
                    })?;
                }
                visible_section.push(SnapshotVisible {
                    table: handle.name().to_string(),
                    date: date.to_string(),
                    rows: visible,
                });
                let Ok(storage_rel) = storage.strip_prefix(&rel_base) else {
                    continue;
                };
                let storage_rel_s = storage_rel
                    .components()
                    .map(|c| c.as_os_str().to_string_lossy().into_owned())
                    .collect::<Vec<_>>()
                    .join("/");
                // Compressed generation: NEVER truncate its files to
                // the visible prefix — encoded columns have no raw
                // file, and RAW siblings in a mixed generation must
                // keep manifest length (tombstone rows stay physical
                // for bitmap positions even when invisible).
                if crate::compression::generation_is_compressed(&storage) {
                    compressed_storage_rels.insert(storage_rel_s);
                    continue;
                }
                for def in handle.schema() {
                    let offsets_rel = format!(
                        "{storage_rel_s}/{}",
                        crate::types::column_file_name(&def.name)
                    );
                    if def.is_var_blob_storage() {
                        // A variable tier file pair: offsets hold
                        // `rows + 1` entries (not `rows × width`), and
                        // the committed blob prefix ends at
                        // `offsets[visible]`. Truncating either file
                        // with the fixed-width rule loses values.
                        trunc_limits.insert(
                            offsets_rel.clone(),
                            visible.saturating_add(1).saturating_mul(8),
                        );
                        if visible > 0 {
                            required_files.insert(offsets_rel.clone());
                        }
                        // Tier-aware absolute paths (`storage` may sit in a
                        // warm/cold root); canonical rels stay hot-shaped.
                        let offsets_abs = storage.join(crate::types::column_file_name(&def.name));
                        let blob_abs = crate::types::var_blob_path(&offsets_abs);
                        let blob_rel = format!("{offsets_rel}{}", crate::types::VAR_BLOB_SUFFIX);
                        let blob_limit = if visible == 0 && !offsets_abs.exists() {
                            0
                        } else {
                            crate::partition::var_blob_len_at(&offsets_abs, &blob_abs, visible)
                                .map_err(|e| {
                                    snap_io_ctx(
                                        e,
                                        format!(
                                            "snapshot plan: variable-numeric offsets {offsets_rel}"
                                        ),
                                    )
                                })?
                        };
                        if visible > 0 && blob_limit > 0 {
                            required_files.insert(blob_rel.clone());
                        }
                        trunc_limits.insert(blob_rel, blob_limit);
                    } else {
                        if visible > 0 {
                            required_files.insert(offsets_rel.clone());
                        }
                        trunc_limits
                            .insert(offsets_rel, visible * def.require_fixed_width()? as u64);
                    }
                }
            }
        }
    }
    // Open transactions at snapshot time (§5.4): their staging
    // files are included in the copy (see `is_skipped_rel`), and
    // the manifest records enough state to describe them (the log
    // replay after install rebuilds the live registry from
    // `seq + 1`). Captured under the same repl write lock, so the
    // list matches the files being copied.
    let open_tx_section = engine.snapshot_open_txs();
    // Backup mode (HIGH-1/HIGH-4): no transaction staging is copied
    // at all, so the plan's skip set is empty regardless of which
    // transactions are open at the cut.
    let open_txids: HashSet<u64> = if copy_opts.exclude_open_tx_staging {
        HashSet::new()
    } else {
        open_tx_section.iter().map(|t| t.txid).collect()
    };
    visible_section.sort_by(|a, b| (&a.table, &a.date).cmp(&(&b.table, &b.date)));
    tables_section.sort_by(|a, b| a.name.cmp(&b.name));
    if let Some(wal) = state.wal() {
        wal.sync()?;
    }
    if dest_dir.exists() {
        fs::remove_dir_all(dest_dir)?;
    }
    fs::create_dir_all(dest_dir)?;
    let hot_files =
        walk_files(&root).map_err(|e| snap_io_ctx(e, "walk_files(snapshot root)".to_string()))?;
    // Tier-aware file list: (absolute source, canonical rel, from_hot).
    // A tiered date contributes its LIVE tier copy under the same
    // <date>/... rel the hot tree would have used (snapshot install
    // collapses tiers onto the receiving node's hot root; the
    // placement record itself is node-local and never travels).
    let tier_locations: std::collections::BTreeMap<crate::types::Date, String> = engine
        .tier_registry()
        .map(|r| r.locations())
        .unwrap_or_default();
    let mut file_pairs: Vec<(PathBuf, PathBuf, bool)> = hot_files
        .into_iter()
        .map(|f| {
            let rel = f.strip_prefix(&root).unwrap_or(&f).to_path_buf();
            (f, rel, true)
        })
        .collect();
    if let Some(reg) = engine.tier_registry() {
        for (date, tier) in &tier_locations {
            if tier == crate::tiering::HOT_TIER {
                continue;
            }
            // #343: a located date in an unconfigured tier must fail
            // the snapshot closed, never silently omit its files.
            let Some(troot) = reg.tier_root(tier) else {
                return Err(crate::error::Error::TierUnavailable(format!(
                    "tier {tier:?} (holding partition {date}) is not configured; \
                     refusing to build an incomplete snapshot"
                )));
            };
            let ddir = troot.join(date.to_string());
            if !ddir.is_dir() {
                continue;
            }
            for f in walk_files(&ddir)
                .map_err(|e| snap_io_ctx(e, "walk_files(tier date dir)".to_string()))?
            {
                let rel = f.strip_prefix(&troot).unwrap_or(&f).to_path_buf();
                file_pairs.push((f, rel, false));
            }
        }
    }
    let files: Vec<PathBuf> = file_pairs.iter().map(|(f, _, _)| f.clone()).collect();
    // DELETE staging exclusion (design §14.2 interim rule, no A4
    // open-tx manifest yet): `.del-<txid>.bm.tmp` staging and
    // `.deleted.tmp` are never data; a published-candidate
    // `.del-<txid>.bm` is data ONLY when a `.deleted` pointer in
    // the same tree references it. Referenced bitmaps are never
    // skipped — a pointer without its bitmap is the one forbidden
    // state (§18). Unreferenced candidates belong to a DELETE
    // whose commit is after this snapshot's seq; the follower
    // replays it from the log after install (§14.4).
    let mut referenced_bitmaps = std::collections::HashSet::new();
    for f in &files {
        if f.file_name()
            .is_some_and(|n| n == crate::partition::DELETED_POINTER_FILE)
        {
            // #676: an unreadable pointer is corruption, not "no
            // reference" — refusing the snapshot here stops a
            // dangling pointer from being shipped payload-less
            // (the old `if let Ok(..)` silently treated a parse
            // failure as unreferenced and skipped its bitmap).
            match crate::partition::DeletedPointer::read_from(f.parent().unwrap_or(&root)) {
                Ok(Some(ptr)) => {
                    if ptr.bitmap_len > 0 {
                        referenced_bitmaps.insert(
                            f.with_file_name(crate::partition::deleted_bitmap_file_name(ptr.txid)),
                        );
                    }
                }
                Ok(None) => {}
                Err(e) => return Err(e),
            }
        }
    }
    // Referenced UPDATE patch files (UPDATE design §7 mirror of the
    // bitmap rule above): a `.upd-<txid>.bin` is data ONLY when a
    // `.updated` pointer in the same tree references it.
    let mut referenced_patches = std::collections::HashSet::new();
    for f in &files {
        if f.file_name()
            .is_some_and(|n| n == crate::partition::UPDATED_POINTER_FILE)
        {
            // #676: unreadable pointer refuses the snapshot (see
            // the `.deleted` twin above).
            match crate::partition::UpdatedPointer::read_from(f.parent().unwrap_or(&root)) {
                Ok(Some(ptr)) => {
                    referenced_patches.insert(
                        f.with_file_name(crate::partition::updated_patch_file_name(ptr.txid)),
                    );
                }
                Ok(None) => {}
                Err(e) => return Err(e),
            }
        }
    }
    // Phase 1 (still locked): build the copy plan. Append-only files
    // (live column files, capped at their visible-prefix limits, and
    // immutable generation/compressed files, capped at their captured
    // lengths) are copied in phase 2, after the locks drop. Every
    // other file — pointers, referenced tombstone/patch payloads,
    // open-tx staging, schema/catalog files — can change
    // non-append-only (rename flips, supersede deletes, abort
    // cleanup) once writes resume, so its bytes are captured now.
    enum CopyBytes {
        Captured(Vec<u8>),
        Capped(u64),
    }
    struct CopyItem {
        rel: PathBuf,
        rel_s: String,
        /// Absolute source path (may sit in a tier root while `rel`
        /// stays the canonical hot-relative path).
        src: PathBuf,
        bytes: CopyBytes,
        /// Generation-class file (under a `gen-*` dir or a compressed
        /// storage dir): the deferred superseded-generation cleanup
        /// sweep unlinks these OUTSIDE the seal-publish guard, so one
        /// can vanish between the walk and the copy. A vanished file
        /// is safe to skip — cleanup only unlinks superseded
        /// generations, and the generation referenced at capture
        /// cannot flip while this snapshot holds the guard. Live
        /// (truncation-capped) files are NEVER vanish-ok, even when
        /// their storage dir is a `gen-*` dir: only superseded
        /// generations are unlinked by cleanup, so a live file that
        /// vanishes mid-copy is a real loss and must fail the
        /// snapshot instead of being silently omitted (which would
        /// install a tree missing visible rows).
        vanish_ok: bool,
    }
    // Live generation dirs at the capture instant (HIGH-1/HIGH-2):
    // for every partition carrying a `CURRENT` pointer, resolve its
    // storage dir under the same locks that freeze generation flips
    // (seal-publish guard + catalog read guard), so the set is
    // pinned atomically with respect to segment publish/roll and
    // compaction. Files under any other `gen-*` dir belong to a
    // superseded (or not-yet-published) generation: the deferred
    // cleanup sweep unlinks them outside the seal-publish guard at
    // any moment, and a snapshot/backup that listed them would
    // either race that unlink or ship dead generations the
    // restored engine must then clean up. Install resolves storage
    // exclusively through `CURRENT`, so superseded generations are
    // never needed in the copy.
    let mut live_gen_dirs: HashSet<String> = HashSet::new();
    for (file, rel, _from_hot) in &file_pairs {
        if file
            .file_name()
            .is_some_and(|n| n == crate::partition::CURRENT_FILE)
        {
            // Issue #334: derive the canonical generation rel from
            // the CURRENT pointer's own canonical rel (`<date>/<table>`
            // + generation name), NOT by stripping the hot root from
            // the resolved storage dir: a partition moved to a warm
            // tier resolves under the TIER root, so the hot-root strip
            // silently failed and every gen-* file of a tiered
            // partition was skipped below as "superseded" — the
            // backup shipped CURRENT/.layout without their generation
            // files, restoring short with verify-data corrupt.
            if let Ok(gen) = fs::read_to_string(file) {
                let gen = gen.trim();
                if crate::partition::is_generation_name(gen) {
                    if let Some(parent) = rel.parent() {
                        let parent_s = parent
                            .components()
                            .map(|c| c.as_os_str().to_string_lossy().into_owned())
                            .collect::<Vec<_>>()
                            .join("/");
                        live_gen_dirs.insert(format!("{parent_s}/{gen}"));
                    }
                }
            }
        }
    }
    let mut plan: Vec<CopyItem> = Vec::new();
    for (file, rel, from_hot) in &file_pairs {
        let file = file.clone();
        let rel = rel.clone();
        // Stale hot copy of a tiered date (source pending delete):
        // the live copy enters from its tier below, so the hot one
        // must not shadow it under the same canonical rel.
        if *from_hot {
            let stale = rel
                .components()
                .next()
                .and_then(|c| crate::types::Date::parse(&c.as_os_str().to_string_lossy()).ok());
            if let Some(date) = stale {
                if tier_locations
                    .get(&date)
                    .is_some_and(|t| t != crate::tiering::HOT_TIER)
                {
                    continue;
                }
            }
        }
        if is_skipped_rel(&rel, &open_txids) {
            continue;
        }
        let rel_s_tiercheck = rel
            .components()
            .map(|c| c.as_os_str().to_string_lossy().into_owned())
            .collect::<Vec<_>>()
            .join("/");
        if crate::tiering::is_tier_state_rel(&rel_s_tiercheck) {
            continue;
        }
        // Superseded / unpublished generation (see `live_gen_dirs`
        // above): not referenced by the captured tree and subject
        // to the outside-guard cleanup sweep — never list it.
        {
            let mut prefix = String::new();
            let mut superseded = false;
            for comp in rel.components() {
                if !prefix.is_empty() {
                    prefix.push('/');
                }
                prefix.push_str(&comp.as_os_str().to_string_lossy());
                if comp.as_os_str().to_string_lossy().starts_with("gen-")
                    && !live_gen_dirs.contains(&prefix)
                {
                    superseded = true;
                    break;
                }
            }
            if superseded {
                continue;
            }
        }
        // Symlinked source file (round-5 LOW-1): refuse, matching
        // offline backup (`collect_tree` refuses symlinks). The
        // walk does not follow links, so a symlinked column file
        // arrives here as a candidate; copying it would silently
        // ship the target's bytes under the link's name.
        if fs::symlink_metadata(&file)
            .map(|m| m.file_type().is_symlink())
            .unwrap_or(false)
        {
            return Err(Error::CorruptLog(format!(
                "symlink {} is not supported in a snapshot/backup source",
                file.display()
            )));
        }
        let fname = file
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        let rel_s = if *from_hot {
            rel_string(&root, &file)
        } else {
            rel_s_tiercheck.clone()
        };
        // Transient atomic-write staging files are never snapshot
        // content: the writers (`write_sidecar` for `.sidx`,
        // group-index persistence for `.gidx`, partitioned-index
        // persistence for `.parted`) publish by tmp+rename OUTSIDE
        // the snapshot locks (lazy/background index builds), so a
        // staging file listed here can be renamed away before the
        // captured read below — the ENOENT that permanently
        // fail-stopped Raft nodes. Skip the known staging suffixes
        // at walk time. A trunc-capped live file is never skipped:
        // a validated column name may legitimately end in one of
        // these suffixes, and its visible prefix is snapshot data.
        if !trunc_limits.contains_key(&rel_s)
            && (fname.ends_with(".bm.tmp")
                || fname == ".deleted.tmp"
                || fname.ends_with(".bin.tmp")
                || fname == ".updated.tmp"
                || fname.ends_with(".sidx.tmp")
                || fname.ends_with(".gidx.tmp")
                // `.checksums` staging: per-writer unique names
                // (`.checksums-<pid>-<n>.tmp`, see
                // `write_partition_checksums`) published concurrently
                // outside the snapshot locks; also skip the legacy
                // fixed `.checksums.tmp` from older binaries in a
                // rolling upgrade.
                || (fname.starts_with(".checksums") && fname.ends_with(".tmp"))
                || fname.ends_with(".parted.tmp")
                // Index definition publishes (`.sql.tmp`) are renamed
                // into place the same way; the follower rebuilds the
                // derived sidecars from `.indexes/<name>.sql`.
                || fname.ends_with(".sql.tmp"))
        {
            continue;
        }
        if fname.starts_with(".del-")
            && fname.ends_with(".bm")
            && !referenced_bitmaps.contains(&file)
        {
            continue;
        }
        if fname.starts_with(".upd-")
            && fname.ends_with(".bin")
            && !referenced_patches.contains(&file)
        {
            continue;
        }
        let is_pointer_or_payload = fname == crate::partition::DELETED_POINTER_FILE
            || fname == crate::partition::UPDATED_POINTER_FILE
            || fname.starts_with(".del-")
            || fname.starts_with(".upd-")
            || crate::partition::tx_staging_txid(&fname).is_some();
        let under_gen_dir = rel
            .components()
            .any(|c| c.as_os_str().to_string_lossy().starts_with("gen-"));
        let under_compressed = compressed_storage_rels
            .iter()
            .any(|s| rel_s.starts_with(&format!("{s}/")));
        // A trunc-capped file is LIVE (its visible prefix is part of
        // the captured tree), even under a `gen-*` storage dir.
        // Cleanup only unlinks superseded generations, so a live
        // file vanishing must take the strict error path in phase 2.
        let trunc_capped = trunc_limits.contains_key(&rel_s);
        let vanish_ok = (under_gen_dir || under_compressed) && !trunc_capped;
        let bytes = if !is_pointer_or_payload {
            if let Some(limit) = trunc_limits.get(&rel_s) {
                CopyBytes::Capped(*limit)
            } else if vanish_ok {
                match fs::metadata(&file) {
                    Ok(m) => CopyBytes::Capped(m.len()),
                    // Superseded generation unlinked by the deferred
                    // cleanup sweep since the walk: not referenced by
                    // the captured tree, so skipping it is exact.
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(e.into()),
                }
            } else {
                match fs::read(&file) {
                    Ok(bytes) => CopyBytes::Captured(bytes),
                    // Transient staging file whose writer renamed it
                    // away between the walk and this read (sidecar
                    // tmp+rename publishers run outside the snapshot
                    // locks). Unpublished staging is not snapshot
                    // content, so skipping it is exact; any other
                    // vanished file stays a hard error. Deliberately
                    // NOT a blanket `*.tmp` skip at plan time: live
                    // column files may end in `.tmp` (dotted names
                    // are valid) and ride the trunc-capped path.
                    Err(e)
                        if e.kind() == std::io::ErrorKind::NotFound && rel_s.ends_with(".tmp") =>
                    {
                        crate::log_line!(
                            "esuyo-server: snapshot plan: skipping vanished staging file {rel_s}"
                        );
                        continue;
                    }
                    Err(e) => return Err(snap_io_ctx(e.into(), format!("captured read {rel_s}"))),
                }
            }
        } else {
            CopyBytes::Captured(
                fs::read(&file)
                    .map_err(|e| snap_io_ctx(e.into(), format!("captured read {rel_s}")))?,
            )
        };
        plan.push(CopyItem {
            rel,
            rel_s,
            src: file,
            bytes,
            vanish_ok,
        });
    }
    // HIGH A capture check: every column file required by a
    // partition with visible rows must be in the plan. A file
    // missing here was absent from the live tree at capture (e.g.
    // deleted externally before the backup) — shipping the staged
    // tree without it would produce a backup missing a whole
    // column. Still under the capture locks (seal-publish guard +
    // catalog read + snapshot gate), so generation flips and DROPs
    // queued behind the copy cannot false-trigger this.
    let capture_missing: Vec<String> = {
        let planned: HashSet<&str> = plan.iter().map(|i| i.rel_s.as_str()).collect();
        // HIGH A: a required file present but zero-length in
        // the live tree (truncated externally) is missing in effect —
        // visible rows cannot live in a 0-byte column file. Required
        // `~var` blobs are only listed when their expected prefix is
        // non-empty, so this cannot false-trigger on empty values.
        let mut missing: Vec<String> = required_files
            .iter()
            .filter(|rel_s| {
                !planned.contains(rel_s.as_str())
                    || fs::metadata(root.join(rel_s.as_str()))
                        .map(|m| m.len() == 0)
                        .unwrap_or(false)
            })
            .cloned()
            .collect();
        missing.sort();
        if !missing.is_empty() && !copy_opts.allow_missing_columns {
            return Err(Error::CorruptLog(format!(
                "snapshot capture: column file(s) missing from the live tree ({}): \
                 partition publishes visible rows but the file is absent; \
                 refusing to ship a snapshot missing a column",
                missing.join(", ")
            )));
        }
        // #676: a LIVE overlay pointer captured without its payload
        // would ship a dangling pointer and spread the corruption
        // to every follower (a snapshot must never be the vector
        // that installs a live pointer naming a missing bitmap).
        // Refuse the capture instead — the source tree is already
        // corrupt for this partition and must be repaired (boot
        // replay) before it can serve snapshots. Inert pointers
        // (gen/layout superseded) do not block: their payload is
        // legitimately GC'd with the flip that superseded them.
        // Skipped only in ALLOW CORRUPT backup mode, which ships
        // damage marked (`allow_missing_columns`).
        if !copy_opts.allow_missing_columns {
            let mut dangling: Vec<String> = Vec::new();
            for item in &plan {
                let Some(fname) = item
                    .rel
                    .file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                else {
                    continue;
                };
                let is_deleted = fname == crate::partition::DELETED_POINTER_FILE;
                let is_updated = fname == crate::partition::UPDATED_POINTER_FILE;
                if !is_deleted && !is_updated {
                    continue;
                }
                let CopyBytes::Captured(bytes) = &item.bytes else {
                    continue;
                };
                let Some(parent) = item.src.parent() else {
                    continue;
                };
                let live_gen = crate::partition::live_generation_name(parent);
                let live_layout = crate::partition::current_layout_desc(parent).ok();
                let dir_rel = item
                    .rel_s
                    .rsplit_once('/')
                    .map(|(d, _)| d.to_string())
                    .unwrap_or_default();
                let payload_rel = |name: &str| {
                    if dir_rel.is_empty() {
                        name.to_string()
                    } else {
                        format!("{dir_rel}/{name}")
                    }
                };
                let needed = if is_deleted {
                    crate::partition::DeletedPointer::parse_line(
                        std::str::from_utf8(bytes).unwrap_or_default(),
                    )
                    .ok()
                    .filter(|ptr| {
                        ptr.bitmap_len > 0
                            && ptr.gen_name == live_gen
                            && live_layout.as_ref() == Some(&ptr.layout)
                    })
                    .map(|ptr| payload_rel(&crate::partition::deleted_bitmap_file_name(ptr.txid)))
                } else {
                    crate::partition::UpdatedPointer::parse_line(
                        std::str::from_utf8(bytes).unwrap_or_default(),
                    )
                    .ok()
                    .filter(|ptr| {
                        ptr.gen_name == live_gen && live_layout.as_ref() == Some(&ptr.layout)
                    })
                    .map(|ptr| payload_rel(&crate::partition::updated_patch_file_name(ptr.txid)))
                };
                if let Some(rel) = needed {
                    if !planned.contains(rel.as_str()) {
                        dangling.push(item.rel_s.clone());
                    }
                }
            }
            dangling.sort();
            if !dangling.is_empty() {
                return Err(Error::CorruptLog(format!(
                    "snapshot capture: live overlay pointer(s) name payload file(s) \
                     absent from the live tree ({}): refusing to ship a snapshot \
                     with a dangling live pointer (#676)",
                    dangling.join(", ")
                )));
            }
        }
        missing
    };
    // Phase 1 complete: the manifest seq, visible limits, file list
    // and captured bytes all describe the same instant. Release the
    // barrier and repl write lock so INSERTs resume; `_gate`
    // (snapshot gate WRITE), `_seal_pub` (no generation flips) and
    // `catalog_read` (no DDL) stay held through the phase-2 copy.
    // The gate blocks every apply EXCEPT append-class records
    // (Append/TxChunk/delete-staging — see `apply_log_record_inner`):
    // INSERTs keep flowing into the files past the captured limits,
    // while destructive applies that unlink or rename live files
    // (DROP TABLE deletes partition dirs before unregistering from
    // the catalog; RENAME renames dirs before the catalog swap)
    // queue behind the copy instead of tearing it. Phase-1
    // consistency is unaffected: appends were already excluded by
    // the barrier + repl write lock held above, which every apply
    // path also takes.
    drop(_wlock);
    drop(_barrier);
    // Copy pacing (online backup): planned bytes + rate + progress.
    let planned_bytes: u64 = plan
        .iter()
        .map(|i| match &i.bytes {
            CopyBytes::Captured(b) => b.len() as u64,
            CopyBytes::Capped(limit) => *limit,
        })
        .sum();
    let pace_start = std::time::Instant::now();
    let mut pace_copied: u64 = 0;
    let mut entries = Vec::new();
    for item in plan {
        crate::sql::cancel::check_token(copy_opts.cancel.as_deref())?;
        let vanish_ok = item.vanish_ok;
        let dest = dest_dir.join(&item.rel);
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)?;
        }
        // Stream the copy straight to the destination file (snap1):
        // a capped live file can be GiB-sized, and buffering it whole
        // made snapshot-build RAM proportional to the largest file.
        // CRC32C is updated incrementally (values identical to the
        // one-shot `crc32c_fast` over the same bytes).
        let copied: Option<(u64, u32)> = match item.bytes {
            CopyBytes::Captured(b) => {
                fs::write(&dest, &b)?;
                Some((b.len() as u64, crate::partition::crc32c_fast(&b)))
            }
            CopyBytes::Capped(limit) => {
                // Read at most the captured prefix: concurrent appends
                // extend the live file past it and are not read. A
                // file that shrank below the limit (invisible-tail
                // rollback) copies short — the manifest records the
                // actual bytes, and install replays from `seq`.
                phase2_vanish_fault_check(&item.src, &item.rel_s);
                let f = match fs::File::open(&item.src) {
                    Ok(f) => Some(f),
                    // Superseded generation unlinked by the deferred
                    // cleanup sweep after capture: not referenced by
                    // the captured tree, so omit it from the manifest.
                    Err(e) if vanish_ok && e.kind() == std::io::ErrorKind::NotFound => None,
                    Err(e) => {
                        return Err(snap_io_ctx(
                            e.into(),
                            format!("phase2 open {} (vanish_ok={})", item.rel_s, vanish_ok),
                        ))
                    }
                };
                match f {
                    None => None,
                    Some(mut f) => {
                        let mut out =
                            std::io::BufWriter::with_capacity(256 * 1024, fs::File::create(&dest)?);
                        let mut hasher = crate::partition::Crc32cStream::new();
                        // Read in slices and yield between them while an
                        // INSERT stream is flowing (same signal as the
                        // gentle DELETE scan): an unpaced copy of a
                        // large tree would otherwise trade the old lock
                        // stall for diffuse disk/CPU contention on every
                        // concurrent INSERT.
                        let mut chunk = vec![0u8; 256 * 1024];
                        let mut remaining = limit;
                        let mut copied_len: u64 = 0;
                        while remaining > 0 {
                            let want = (remaining.min(chunk.len() as u64)) as usize;
                            let n = f.read(&mut chunk[..want])?;
                            if n == 0 {
                                break;
                            }
                            out.write_all(&chunk[..n])?;
                            hasher.update(&chunk[..n]);
                            copied_len += n as u64;
                            remaining -= n as u64;
                            if crate::delete_sched::inserts_active() {
                                std::thread::yield_now();
                            }
                        }
                        out.flush()?;
                        Some((copied_len, hasher.finish()))
                    }
                }
            }
        };
        let Some((copied_len, crc)) = copied else {
            continue;
        };
        pace_copied += copied_len;
        if copy_opts.rate_limit_bytes_per_sec > 0 {
            let target = Duration::from_secs_f64(
                pace_copied as f64 / copy_opts.rate_limit_bytes_per_sec as f64,
            );
            let elapsed = pace_start.elapsed();
            if target > elapsed {
                // Sleep in slices so cancellation stays responsive.
                let mut remaining = target - elapsed;
                while remaining > Duration::from_millis(5) {
                    crate::sql::cancel::check_token(copy_opts.cancel.as_deref())?;
                    std::thread::sleep(Duration::from_millis(5));
                    remaining = target.saturating_sub(pace_start.elapsed());
                }
            }
        }
        if let Some(cb) = &copy_opts.progress {
            cb(pace_copied, planned_bytes);
        }
        entries.push(SnapshotEntry {
            path: item.rel_s,
            len: copied_len,
            crc,
        });
    }
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    // Snapshot-base identity for the installer's overlap probe
    // (see `base_record_crc`): CRC over the encoded record at
    // `seq` while this node still holds it. Retention may already
    // have compacted it away — then the probe falls back to the
    // term-only check for this base.
    let base_record = state.wal().and_then(|wal| wal.read_at(seq).ok().flatten());
    let base_record_crc = base_record
        .as_ref()
        .and_then(|rec| crate::repl::record::encode_payload(&rec.kind).ok())
        .map(|payload| crc32c(&payload));
    // #405: the base leader from that same frame; `None` when the
    // frame was already compacted away (never invented).
    let base_leader = base_record.map(|rec| rec.leader);
    let manifest = SnapshotManifest {
        seq,
        term,
        base_leader,
        entries,
        visible: visible_section,
        open_tx: open_tx_section,
        tables: tables_section,
        base_record_crc,
        cluster_tag: None,
        missing_columns: capture_missing,
    };
    write_manifest_file(dest_dir, &manifest)?;
    Ok(manifest)
}

/// Text encoding of a manifest (the `snapshot.manifest` file
/// format; also embedded in Raft snapshot packages). Additive
/// `visible`/`open_tx` lines (design §5.4) come after the `file`
/// lines; parsers ignore lines they do not recognise, and a v1
/// manifest without the sections parses with empty sections.
pub(crate) fn manifest_text(manifest: &SnapshotManifest) -> String {
    let mut body = format!("seq={}\nterm={}\n", manifest.seq, manifest.term);
    if let Some(leader) = manifest.base_leader {
        body.push_str(&format!("base_leader={leader}\n"));
    }
    if let Some(crc) = manifest.base_record_crc {
        body.push_str(&format!("base_crc={crc:08x}\n"));
    }
    if let Some(tag) = &manifest.cluster_tag {
        body.push_str(&format!("cluster_tag={tag}\n"));
    }
    for e in &manifest.entries {
        body.push_str(&format!("file {:08x} {} {}\n", e.crc, e.len, e.path));
    }
    for v in &manifest.visible {
        body.push_str(&format!("visible {} {} {}\n", v.table, v.date, v.rows));
    }
    for t in &manifest.tables {
        body.push_str(&format!(
            "table {} {} {} {} {}\n",
            t.name,
            t.table_id,
            t.schema_version,
            t.cluster_by.as_deref().unwrap_or("-"),
            t.schema_hex
        ));
    }
    for tx in &manifest.open_tx {
        body.push_str(&format!(
            "open_tx {} {} {} {} {}\n",
            tx.txid, tx.table, tx.schema_version, tx.first_seq, tx.next_chunk_seq
        ));
        for p in &tx.partitions {
            body.push_str(&format!(
                "open_tx_part {} {} {} {} {}\n",
                tx.txid, p.date, p.placement, p.start_row, p.rows_so_far
            ));
        }
    }
    body
}

pub fn write_manifest_file(dir: &Path, manifest: &SnapshotManifest) -> Result<()> {
    fs::create_dir_all(dir)?;
    fs::write(dir.join("snapshot.manifest"), manifest_text(manifest))?;
    Ok(())
}

pub fn read_manifest_file(dir: &Path) -> Result<SnapshotManifest> {
    let text = fs::read_to_string(dir.join("snapshot.manifest"))?;
    parse_manifest(&text)
}

pub fn parse_manifest(text: &str) -> Result<SnapshotManifest> {
    let mut seq = 0u64;
    let mut term = 0u64;
    let mut base_leader: Option<u64> = None;
    let mut base_record_crc: Option<u32> = None;
    let mut cluster_tag: Option<String> = None;
    let mut entries = Vec::new();
    let mut visible = Vec::new();
    let mut open_tx: Vec<SnapshotOpenTx> = Vec::new();
    let mut tables: Vec<SnapshotTable> = Vec::new();
    let bad = |what: &str| Error::CorruptLog(format!("bad snapshot manifest {what}"));
    for line in text.lines() {
        if let Some(v) = line.strip_prefix("seq=") {
            seq = v
                .trim()
                .parse()
                .map_err(|_| Error::CorruptLog("bad snapshot seq".into()))?;
        } else if let Some(v) = line.strip_prefix("term=") {
            term = v
                .trim()
                .parse()
                .map_err(|_| Error::CorruptLog("bad snapshot term".into()))?;
        } else if let Some(v) = line.strip_prefix("base_leader=") {
            base_leader = Some(
                v.trim()
                    .parse()
                    .map_err(|_| Error::CorruptLog("bad snapshot base_leader".into()))?,
            );
        } else if let Some(v) = line.strip_prefix("base_crc=") {
            base_record_crc = Some(
                u32::from_str_radix(v.trim(), 16)
                    .map_err(|_| Error::CorruptLog("bad snapshot base_crc".into()))?,
            );
        } else if let Some(v) = line.strip_prefix("cluster_tag=") {
            let v = v.trim();
            if v.is_empty() || v.len() > 128 || !v.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(Error::CorruptLog("bad snapshot cluster_tag".into()));
            }
            cluster_tag = Some(v.to_string());
        } else if let Some(rest) = line.strip_prefix("file ") {
            let mut parts = rest.splitn(3, ' ');
            let crc_s = parts.next().unwrap_or("");
            let len_s = parts.next().unwrap_or("");
            let path = parts.next().unwrap_or("");
            if path.is_empty() {
                return Err(Error::CorruptLog(format!("bad manifest line: {line:?}")));
            }
            let crc = u32::from_str_radix(crc_s, 16)
                .map_err(|_| Error::CorruptLog("bad manifest crc".into()))?;
            let len: u64 = len_s
                .parse()
                .map_err(|_| Error::CorruptLog("bad manifest len".into()))?;
            entries.push(SnapshotEntry {
                path: path.to_string(),
                len,
                crc,
            });
        } else if let Some(rest) = line.strip_prefix("visible ") {
            let mut parts = rest.split_whitespace();
            let table = parts.next().ok_or_else(|| bad("visible line"))?;
            let date = parts.next().ok_or_else(|| bad("visible line"))?;
            let rows: u64 = parts
                .next()
                .ok_or_else(|| bad("visible line"))?
                .parse()
                .map_err(|_| bad("visible rows"))?;
            if parts.next().is_some() {
                return Err(bad("visible line"));
            }
            visible.push(SnapshotVisible {
                table: table.to_string(),
                date: date.to_string(),
                rows,
            });
        } else if let Some(rest) = line.strip_prefix("table ") {
            let mut parts = rest.split_whitespace();
            let name = parts.next().ok_or_else(|| bad("table line"))?;
            let table_id: u64 = parts
                .next()
                .and_then(|v| v.parse().ok())
                .ok_or_else(|| bad("table id"))?;
            let schema_version: u64 = parts
                .next()
                .and_then(|v| v.parse().ok())
                .ok_or_else(|| bad("table schema_version"))?;
            let cluster = parts.next().ok_or_else(|| bad("table cluster"))?;
            let schema_hex = parts.next().ok_or_else(|| bad("table schema"))?;
            if parts.next().is_some() || hex_decode_bytes(schema_hex).is_none() {
                return Err(bad("table line"));
            }
            tables.push(SnapshotTable {
                name: name.to_string(),
                table_id,
                schema_version,
                cluster_by: if cluster == "-" {
                    None
                } else {
                    Some(cluster.to_string())
                },
                schema_hex: schema_hex.to_string(),
            });
        } else if let Some(rest) = line.strip_prefix("open_tx_part ") {
            // Must precede the `open_tx ` arm: the bare prefix
            // would also match these lines.
            let mut parts = rest.split_whitespace();
            let txid: u64 = parts
                .next()
                .ok_or_else(|| bad("open_tx_part line"))?
                .parse()
                .map_err(|_| bad("open_tx_part txid"))?;
            let date = parts.next().ok_or_else(|| bad("open_tx_part line"))?;
            let placement: u8 = parts
                .next()
                .ok_or_else(|| bad("open_tx_part line"))?
                .parse()
                .map_err(|_| bad("open_tx_part placement"))?;
            let start_row: u64 = parts
                .next()
                .ok_or_else(|| bad("open_tx_part line"))?
                .parse()
                .map_err(|_| bad("open_tx_part start"))?;
            let rows_so_far: u64 = parts
                .next()
                .ok_or_else(|| bad("open_tx_part line"))?
                .parse()
                .map_err(|_| bad("open_tx_part rows"))?;
            if parts.next().is_some() {
                return Err(bad("open_tx_part line"));
            }
            let tx = open_tx
                .iter_mut()
                .rev()
                .find(|t| t.txid == txid)
                .ok_or_else(|| bad("open_tx_part without open_tx"))?;
            tx.partitions.push(SnapshotOpenTxPartition {
                date: date.to_string(),
                placement,
                start_row,
                rows_so_far,
            });
        } else if let Some(rest) = line.strip_prefix("open_tx ") {
            let mut parts = rest.split_whitespace();
            let txid: u64 = parts
                .next()
                .ok_or_else(|| bad("open_tx line"))?
                .parse()
                .map_err(|_| bad("open_tx txid"))?;
            let table = parts.next().ok_or_else(|| bad("open_tx line"))?;
            let schema_version: u64 = parts
                .next()
                .ok_or_else(|| bad("open_tx line"))?
                .parse()
                .map_err(|_| bad("open_tx schema_version"))?;
            let first_seq: u64 = parts
                .next()
                .ok_or_else(|| bad("open_tx line"))?
                .parse()
                .map_err(|_| bad("open_tx first_seq"))?;
            let next_chunk_seq: u64 = parts
                .next()
                .ok_or_else(|| bad("open_tx line"))?
                .parse()
                .map_err(|_| bad("open_tx next_chunk_seq"))?;
            if parts.next().is_some() {
                return Err(bad("open_tx line"));
            }
            open_tx.push(SnapshotOpenTx {
                txid,
                table: table.to_string(),
                schema_version,
                first_seq,
                next_chunk_seq,
                partitions: Vec::new(),
            });
        }
    }
    Ok(SnapshotManifest {
        seq,
        term,
        base_leader,
        entries,
        visible,
        open_tx,
        tables,
        base_record_crc,
        cluster_tag,
        missing_columns: Vec::new(),
    })
}

// Test-only fault hook for the root-swap parent syncs (F-03): fail
// the Nth `sync_parent_of` call so a test can exercise the rollback
// *after* one or both swap renames, not merely the earlier incoming
// tree sync. Thread-local, like the other fault hooks, and absent
// from production builds. `-1` disables.
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static PARENT_SYNC_FAIL_AFTER: std::cell::Cell<i64> = const { std::cell::Cell::new(-1) };
}

/// Arm the parent-sync fault on the calling thread: the first
/// `after_successful_calls` `sync_parent_of` calls succeed and the
/// next one fails. Pass `-1` to disarm.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_snapshot_parent_sync_fault(after_successful_calls: i64) {
    PARENT_SYNC_FAIL_AFTER.with(|c| c.set(after_successful_calls));
}

#[cfg(any(test, feature = "fault-inject"))]
fn parent_sync_fault_check() -> Result<()> {
    PARENT_SYNC_FAIL_AFTER.with(|c| {
        let cur = c.get();
        if cur < 0 {
            return Ok(());
        }
        if cur == 0 {
            c.set(-1);
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                "injected parent dir sync failure (snapshot swap)",
            )));
        }
        c.set(cur - 1);
        Ok(())
    })
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn parent_sync_fault_check() -> Result<()> {
    Ok(())
}

// Test-only pause hook fired at named points inside
// `install_snapshot`'s root swap (#516 regression tests): point 1 =
// after the engine/WAL are closed for the swap, point 2 = mid-swap
// (after the exchange, or after the first rename on the fallback
// two-rename path). The hook lets a test give a second process its
// chance to open the root at exactly that instant. Thread-local,
// like the other fault hooks, and absent from production builds.
#[cfg(any(test, feature = "fault-inject"))]
type SwapPauseHook = std::sync::Arc<dyn Fn(i64) + Send + Sync>;

#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static SNAPSHOT_SWAP_PAUSE_HOOK: std::cell::RefCell<Option<(i64, SwapPauseHook)>> =
        const { std::cell::RefCell::new(None) };
}

/// Arm the snapshot-swap pause hook on the calling thread; it
/// fires at every swap point >= `point` (1, then 2) while armed.
/// Pass `None` to disarm.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_snapshot_swap_pause_hook(point: i64, hook: Option<SwapPauseHook>) {
    SNAPSHOT_SWAP_PAUSE_HOOK.with(|h| *h.borrow_mut() = hook.map(|hk| (point, hk)));
}

#[cfg(any(test, feature = "fault-inject"))]
fn snapshot_swap_pause(point: i64) {
    let hook = SNAPSHOT_SWAP_PAUSE_HOOK.with(|h| {
        h.borrow()
            .as_ref()
            .filter(|(p, _)| *p <= point)
            .map(|(_, hk)| std::sync::Arc::clone(hk))
    });
    if let Some(hk) = hook {
        hk(point);
    }
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn snapshot_swap_pause(_point: i64) {}

// Test-only fault hook for the phase-2 copy: unlink the next capped
// source file whose relative path ends with the armed suffix, just
// before it is opened. This deterministically reproduces the race
// where the deferred superseded-generation cleanup sweep unlinks a
// file between the walk/capture and its phase-2 copy (or, for a
// live trunc-capped file, a loss that must fail the snapshot).
// Thread-local, like the other fault hooks, and absent from
// production builds. Armed on the calling thread only.
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static PHASE2_VANISH_SUFFIX: std::cell::RefCell<Option<String>> =
        const { std::cell::RefCell::new(None) };
}

/// Arm the phase-2 vanish fault on the calling thread: the first
/// capped file whose snapshot-relative path ends with `rel_suffix`
/// is unlinked from the leader tree just before its phase-2 copy
/// opens it. Pass `None` to disarm.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_snapshot_phase2_vanish_fault(rel_suffix: Option<&str>) {
    PHASE2_VANISH_SUFFIX.with(|c| *c.borrow_mut() = rel_suffix.map(str::to_string));
}

#[cfg(any(test, feature = "fault-inject"))]
fn phase2_vanish_fault_check(src: &Path, rel_s: &str) {
    let armed = PHASE2_VANISH_SUFFIX.with(|c| {
        let mut g = c.borrow_mut();
        match g.as_deref() {
            Some(suffix) if rel_s.ends_with(suffix) => {
                *g = None;
                true
            }
            _ => false,
        }
    });
    if armed {
        let _ = fs::remove_file(src);
    }
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn phase2_vanish_fault_check(_src: &Path, _rel_s: &str) {}

/// Sync the parent directory of `path` (F-03): the journal entry
/// that makes a rename of `path` durable lives in its parent.
fn sync_parent_of(path: &Path) -> Result<()> {
    parent_sync_fault_check()?;
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            crate::partition::sync_dir(parent)?;
        }
    }
    Ok(())
}

/// Fsync every directory in the incoming snapshot tree (deepest
/// first), so sub-directory entries created while receiving files
/// are journaled before the root swap makes the tree live. Runs
/// before the engine/WAL are closed, so a failure aborts cleanly.
fn sync_incoming_dirs(incoming_dir: &Path) -> Result<()> {
    let mut dirs: Vec<PathBuf> = Vec::new();
    fn visit(dir: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
        out.push(dir.to_path_buf());
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_dir() {
                visit(&path, out)?;
            }
        }
        Ok(())
    }
    if incoming_dir.is_dir() {
        visit(incoming_dir, &mut dirs)?;
    }
    dirs.sort_by_key(|p| std::cmp::Reverse(p.components().count()));
    for d in &dirs {
        crate::partition::sync_dir(d)?;
    }
    Ok(())
}

/// Atomically exchange two directories with
/// `renameat2(RENAME_EXCHANGE)` (Linux): both paths keep naming a
/// directory at every instant - there is no path-missing window
/// between the outgoing tree leaving the root path and the
/// incoming tree landing on it, so a second process can never
/// create or reconcile a fresh root inside the swap (#516).
/// Filesystem locks held on either directory follow their inodes.
/// Any error (older kernel, filesystem without exchange support,
/// non-Linux platform) makes the caller fall back to the
/// two-rename swap.
fn rename_exchange_dirs(a: &Path, b: &Path) -> Result<()> {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::ffi::OsStrExt;
        let ca = std::ffi::CString::new(a.as_os_str().as_bytes())
            .map_err(|e| Error::Io(std::io::Error::other(e)))?;
        let cb = std::ffi::CString::new(b.as_os_str().as_bytes())
            .map_err(|e| Error::Io(std::io::Error::other(e)))?;
        let r = unsafe {
            libc::renameat2(
                libc::AT_FDCWD,
                ca.as_ptr(),
                libc::AT_FDCWD,
                cb.as_ptr(),
                libc::RENAME_EXCHANGE,
            )
        };
        if r == 0 {
            Ok(())
        } else {
            Err(Error::Io(std::io::Error::last_os_error()))
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (a, b);
        Err(Error::Io(std::io::Error::other(
            "atomic directory exchange unsupported on this platform",
        )))
    }
}

fn rename_with_retry(from: &Path, to: &Path) -> Result<()> {
    let mut last_err: Option<std::io::Error> = None;
    for _ in 0..100 {
        match fs::rename(from, to) {
            Ok(()) => return Ok(()),
            Err(e) => {
                last_err = Some(e);
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }
    Err(Error::Io(
        last_err.unwrap_or_else(|| std::io::Error::other("rename failed")),
    ))
}

fn verify_dir_against_manifest(dir: &Path, manifest: &SnapshotManifest) -> Result<()> {
    for e in &manifest.entries {
        // Finding 15: apply the same traversal check as receive_file;
        // manifest paths must never escape `dir` during verify.
        let rel = validate_rel_path(&e.path)?;
        let path = dir.join(&rel);
        let mut f = fs::File::open(&path).map_err(|err| {
            Error::CorruptLog(format!(
                "snapshot file {} missing/unreadable: {err}",
                e.path
            ))
        })?;
        // Streamed CRC (snap1): a single column file can exceed RAM
        // headroom; verdicts are identical to the whole-file check.
        let mut hasher = crate::partition::Crc32cStream::new();
        let mut len: u64 = 0;
        let mut buf = vec![0u8; 256 * 1024];
        loop {
            let n = f.read(&mut buf).map_err(|err| {
                Error::CorruptLog(format!(
                    "snapshot file {} missing/unreadable: {err}",
                    e.path
                ))
            })?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
            len += n as u64;
        }
        if len != e.len {
            return Err(Error::CorruptLog(format!(
                "snapshot file {} length {} != manifest {}",
                e.path, len, e.len
            )));
        }
        if hasher.finish() != e.crc {
            return Err(Error::CorruptLog(format!(
                "snapshot file {} crc mismatch",
                e.path
            )));
        }
    }
    Ok(())
}

fn validate_rel_path(p: &str) -> Result<PathBuf> {
    let path = PathBuf::from(p);
    for c in path.components() {
        match c {
            Component::Normal(_) => {}
            _ => return Err(Error::CorruptLog(format!("unsafe snapshot path {p:?}"))),
        }
    }
    if p.split('/').any(|seg| {
        seg == ".."
            || seg.starts_with('.') && seg != ".schema" && seg != ".closed" && seg != ".attrs"
    }) {
        // Dotfiles inside partition dirs (.schema/.closed/.attrs) are fine;
        // anything else starting with '.' at a segment is suspicious but
        // only reject traversal, handled above. Keep permissive otherwise.
        if p.split('/').any(|seg| seg == "..") {
            return Err(Error::CorruptLog(format!("unsafe snapshot path {p:?}")));
        }
    }
    Ok(path)
}

/// #676: refuse a snapshot tree whose LIVE overlay pointer names a
/// missing payload file. A snapshot taken by an older/corrupt source
/// can carry a `.deleted`/`.updated` pointer without its
/// `.del-*.bm`/`.upd-*.bin` payload; installing it (and resetting
/// the WAL past the records that could rebuild the payload) would
/// brick the receiver with the same dangling-pointer corruption
/// instead of healing it. Inert pointers (gen/layout superseded)
/// are exempt — a flip may legitimately GC their payload first.
/// Runs on the incoming tree before any root swap or WAL reset.
fn verify_live_overlay_payloads(root: &Path) -> Result<()> {
    for f in walk_files(root)? {
        let Some(fname) = f.file_name().map(|n| n.to_string_lossy().into_owned()) else {
            continue;
        };
        let Some(parent) = f.parent() else {
            continue;
        };
        if fname == crate::partition::DELETED_POINTER_FILE {
            if let Some(ptr) = crate::partition::DeletedPointer::read_from(parent)? {
                if ptr.bitmap_len > 0
                    && ptr.gen_name == crate::partition::live_generation_name(parent)
                    && crate::partition::current_layout_desc(parent).ok().as_ref()
                        == Some(&ptr.layout)
                    && !ptr.bitmap_path(parent).is_file()
                {
                    return Err(Error::CorruptLog(format!(
                        "snapshot install refused: live .deleted pointer in {} names \
                         missing bitmap {} (#676)",
                        parent.display(),
                        crate::partition::deleted_bitmap_file_name(ptr.txid)
                    )));
                }
            }
        } else if fname == crate::partition::UPDATED_POINTER_FILE {
            if let Some(ptr) = crate::partition::UpdatedPointer::read_from(parent)? {
                if ptr.gen_name == crate::partition::live_generation_name(parent)
                    && crate::partition::current_layout_desc(parent).ok().as_ref()
                        == Some(&ptr.layout)
                    && !ptr.patch_path(parent).is_file()
                {
                    return Err(Error::CorruptLog(format!(
                        "snapshot install refused: live .updated pointer in {} names \
                         missing patch {} (#676)",
                        parent.display(),
                        crate::partition::updated_patch_file_name(ptr.txid)
                    )));
                }
            }
        }
    }
    Ok(())
}

/// Install `incoming_dir` (a downloaded snapshot tree) as the engine's
/// root. `preserve_diverged`: keep the old root as `<root>.diverged-<ts>`
/// instead of deleting it.
pub fn install_snapshot(
    engine: &crate::Engine,
    state: &ReplState,
    incoming_dir: &Path,
    manifest: &SnapshotManifest,
    preserve_diverged: bool,
) -> Result<()> {
    let root = engine
        .root()
        .ok_or_else(|| Error::Repl("snapshot install requires an on-disk engine".into()))?
        .to_path_buf();
    verify_dir_against_manifest(incoming_dir, manifest)?;
    // #676: a snapshot carrying a dangling live overlay pointer
    // must not replace this node's tree (or reset its WAL past the
    // rebuilding records) — refuse before any lock/rename so the
    // caller keeps the old root and can retry from a fixed source.
    verify_live_overlay_payloads(incoming_dir)?;
    // Journal the incoming tree's directory entries before the
    // swap (F-03 secondary): receiver files are fsynced
    // individually, but their sub-directories were not.
    sync_incoming_dirs(incoming_dir)?;
    // #514 round 4 + #516: take the exclusive directory lock AND
    // the exclusive `.lock` file lock on the incoming tree BEFORE
    // any rename, and stash them for the hot guard reacquired
    // after the swap. Both locks follow their inodes through
    // `<root>.incoming-* -> <root>`, and the outgoing tree's pair
    // stays held across the swap too (see `release_root_lock`),
    // so the tree at the root path is locked - directory and
    // `.lock` alike - at every instant of the install; the
    // follower's ancestor shared locks (held by its Database
    // across the swap) keep enclosing roots refused throughout.
    // An unsupported filesystem falls back to the `.lock` file
    // locks only, with a warning logged.
    let prepared_dir_lock = crate::database::prepare_dir_lock_exclusive(incoming_dir)?;
    engine.stash_snapshot_dir_lock(prepared_dir_lock);
    let _barrier = state.pipeline_barrier_begin()?;
    let _wlock = engine.repl_write_lock().lock();
    // Failure handling: everything after the engine is closed must
    // leave it usable. Every failure path below rolls back to the
    // pre-install root (when one existed) and reopens the engine +
    // WAL on it, instead of bricking the node with an empty catalog
    // until restart. Failures that cannot roll the roots back fall
    // back to reopening on whatever tree currently sits at `root`.
    let reopen_engine = |engine: &crate::Engine, state: &ReplState| {
        let _ = engine.reopen_after_snapshot_swap();
        if state.wal().is_none() {
            if let Ok(wal) = Wal::open(state.wal_dir(), state.config().wal_config()) {
                state.attach_wal(wal);
            }
        }
    };
    // Close WAL writer + engine file handles before renames (Windows).
    // F-03/F-12: a failed final WAL sync must abort the install
    // BEFORE any rename — swapping roots over an unsynced WAL tail
    // would lose acked records silently. The engine has not been
    // closed yet, so returning here leaves the catalog serving the
    // old root (with the WAL detached/closed: fail-stop, loud).
    if let Some(wal) = state.wal() {
        let close_res = wal.close();
        state.detach_wal();
        close_res?;
    }
    if let Err(e) = engine.close_for_snapshot_swap() {
        reopen_engine(engine, state);
        return Err(e);
    }
    snapshot_swap_pause(1);
    let suffix = if preserve_diverged {
        format!(".diverged-{}", ts_suffix())
    } else {
        format!(".old-{}", ts_suffix())
    };
    let aside = sibling_with_suffix(&root, &suffix);
    let root_existed = root.exists();
    // Where the outgoing tree lives after the swap: normally the
    // `.old-*`/`.diverged-*` aside name. If the post-exchange move
    // to that name fails, the outgoing tree stays at the incoming
    // path (the exchange put it there) and rollback/cleanup use
    // that location instead.
    let mut effective_aside = aside.clone();
    let mut swapped = false;
    if root_existed && rename_exchange_dirs(&root, incoming_dir).is_ok() {
        // #516: one atomic exchange - the root path names the old
        // tree up to the syscall and the incoming tree from it;
        // both trees' directory + `.lock` locks (held across the
        // swap) follow their inodes, so no second process can
        // take the root at any instant, and a crash here leaves
        // either tree at the root (never none, as the two-rename
        // path could between its renames).
        snapshot_swap_pause(2);
        swapped = true;
        // F-03: journal the exchange before proceeding. One
        // parent sync covers both entries (single syscall, single
        // parent directory).
        if let Err(e) = sync_parent_of(&root) {
            // Exchange back, restoring the old tree at the root.
            let _ = rename_exchange_dirs(&root, incoming_dir);
            let _ = sync_parent_of(&root);
            reopen_engine(engine, state);
            return Err(e);
        }
        // The outgoing tree now sits at `incoming_dir`; give it
        // its aside name as on the two-rename path. This rename
        // does not touch the root path, so it opens no window
        // there even if it fails (the tree just stays put).
        if rename_with_retry(incoming_dir, &aside).is_ok() {
            if let Err(e) = sync_parent_of(&aside) {
                // The aside rename landed but is not journaled:
                // roll back exactly like the post-swap sync
                // failure on the two-rename path below.
                let rejected = sibling_with_suffix(&root, &format!(".rejected-{}", ts_suffix()));
                if rename_with_retry(&root, &rejected).is_ok() {
                    let _ = sync_parent_of(&rejected);
                    let _ = rename_with_retry(&aside, &root);
                    let _ = sync_parent_of(&root);
                    let _ = fs::remove_dir_all(&rejected);
                }
                reopen_engine(engine, state);
                return Err(e);
            }
        } else {
            effective_aside = incoming_dir.to_path_buf();
        }
    }
    if !swapped {
        if root_existed {
            if let Err(e) = rename_with_retry(&root, &aside) {
                reopen_engine(engine, state);
                return Err(e);
            }
            snapshot_swap_pause(2);
            // F-03: journal the first rename before proceeding. Without
            // the parent sync, power loss can revert it independently
            // of the second rename, leaving no root at all (startup
            // reconciliation in `Database::open` is the backstop).
            if let Err(e) = sync_parent_of(&aside) {
                let _ = rename_with_retry(&aside, &root);
                let _ = sync_parent_of(&root);
                reopen_engine(engine, state);
                return Err(e);
            }
        }
        if let Err(e) = rename_with_retry(incoming_dir, &root) {
            // Roll back.
            if root_existed {
                let _ = rename_with_retry(&aside, &root);
                let _ = sync_parent_of(&root);
            }
            reopen_engine(engine, state);
            return Err(e);
        }
        if let Err(e) = sync_parent_of(&root) {
            // The swap is not journaled: move the incoming tree aside
            // (rejected, caller can re-download) and restore the old
            // root before reopening.
            let rejected = sibling_with_suffix(&root, &format!(".rejected-{}", ts_suffix()));
            if rename_with_retry(&root, &rejected).is_ok() {
                let _ = sync_parent_of(&rejected);
                if root_existed {
                    let _ = rename_with_retry(&aside, &root);
                    let _ = sync_parent_of(&root);
                }
                let _ = fs::remove_dir_all(&rejected);
            }
            reopen_engine(engine, state);
            return Err(e);
        }
    }
    // Reopen the WAL reset to the snapshot base and rediscover tables.
    // applied_seq is advanced only after the catalog is whole again, so
    // waiters never observe the snapshot seq against an empty catalog.
    let reopened = (|| -> Result<()> {
        state.set_term(manifest.term)?;
        let wal = Wal::open(state.wal_dir(), state.config().wal_config())?;
        // #509: reset_to retires every WAL record up to the
        // snapshot base — whatever retires a WAL range must first
        // make the data tree durable. The installed tree's files
        // were fsynced as received and its directories before the
        // swap, but a whole-tree sync here (amortised: snapshot
        // install is rare, never per-statement) also persists any
        // payload/pointer rename inside the installed tree, so a
        // power loss after the reset can never expose a live
        // pointer whose overlay payload rename was lost with no
        // WAL record left to rebuild it from. A sync failure aborts
        // the reset and the closure's rollback path restores the
        // old root.
        super::apply::sync_filesystem(&root)?;
        for tier_root in state.sync_roots_list() {
            if tier_root != root {
                super::apply::sync_filesystem(&tier_root)?;
            }
        }
        // #405 step 2: the reset is durable (BASE header), with the
        // base identity from the manifest (`base_leader` is `None`
        // only for manual-mode packages, where leader 0 is correct).
        wal.reset_to(
            manifest.seq,
            manifest.term,
            manifest.base_leader.unwrap_or(0),
        )?;
        state.attach_wal(wal);
        engine.reopen_after_snapshot_swap()
    })();
    if let Err(e) = reopened {
        // Roll the roots back (the snapshot copy moves aside and is
        // removed; the caller can re-download) and reopen on the old
        // tree. `applied_seq` was not advanced yet, so replay state
        // stays consistent with the restored root.
        if root_existed && effective_aside.exists() {
            let rejected = sibling_with_suffix(&root, &format!(".rejected-{}", ts_suffix()));
            if rename_with_retry(&root, &rejected).is_ok() {
                let _ = sync_parent_of(&rejected);
                let _ = rename_with_retry(&effective_aside, &root);
                let _ = sync_parent_of(&root);
                let _ = fs::remove_dir_all(&rejected);
                let _ = sync_parent_of(&rejected);
            }
        }
        reopen_engine(engine, state);
        return Err(e);
    }
    // The catalog is whole and the WAL is attached; a failure to
    // persist the base seq leaves a usable engine on the new root
    // (the in-memory applied seq already advanced — only its fsync
    // failed), so no rollback from here.
    //
    // Install recovery (§5.4): seed each disk handle's visible map
    // from the manifest `visible` section. The copied column files
    // were truncated to exactly these counts at snapshot time, so
    // the seeded map and the physical files agree; seeding (rather
    // than trusting the reopen-time physical scan alone) keeps an
    // unpublished in-place tail that survived in a copied file —
    // e.g. a partition the snapshot-time truncation did not list —
    // invisible until the replayed log resolves its tx. Tables or
    // dates the manifest does not name keep their physical seeding;
    // a v1 manifest (no section) seeds nothing. Open transactions
    // need no registry seeding here: the WAL sits at the blocked
    // `seq`, and replay rebuilds the registry from `seq + 1`
    // (including in-memory staging, which only replay can rebuild).
    // Catalog completeness: register handles for tables with no
    // partition files in the snapshot tree (created/renamed ahead
    // of their first insert). File rediscovery cannot see them,
    // and the post-snapshot ALTER/RENAME/DROP records naming them
    // would otherwise fail as unknown-table log gaps forever.
    // The unpersisted constructor writes no files: the follower's
    // tree must stay byte-identical to the leader's (which also
    // has no files for such a table).
    for t in &manifest.tables {
        if engine.lookup_table(&t.name).is_ok() {
            continue;
        }
        let bytes = hex_decode_bytes(&t.schema_hex).ok_or_else(|| {
            Error::CorruptLog(format!("bad snapshot table schema for {:?}", t.name))
        })?;
        let text = String::from_utf8(bytes).map_err(|_| {
            Error::CorruptLog(format!("bad snapshot table schema for {:?}", t.name))
        })?;
        let schema = crate::types::parse_schema_text(&text)?;
        // PRIMARY KEY: the manifest carries no key column, but the
        // snapshot tree copy includes `<root>/<table>.primarykey`
        // (stable ids) — resolve it from the installed tree.
        let pk_names = engine
            .root()
            .and_then(|root| crate::sql::keyed::read_primary_key_ids(root, &t.name))
            .map(|ids| crate::sql::keyed::primary_key_names(&schema, &ids))
            .unwrap_or_default();
        let handle = engine.make_table_handle_cluster_versioned_unpersisted_pk(
            t.name.clone(),
            schema,
            t.cluster_by.clone(),
            pk_names,
            t.table_id,
            t.schema_version,
        )?;
        // Constraint sidecar: a manifest-registered table with no
        // partition files has no `<table>.constraints` loaded by file
        // discovery (nothing to discover it from), yet the snapshot
        // tree carries the sidecar copied from the leader. Load it on
        // the fresh handle now so enforcement (NOT NULL/CHECK/
        // generated/default) is live before replay and promotion.
        if let Some(root) = engine.root() {
            if let Some(state) = crate::sql::constraints::read_constraints_file(root, &t.name) {
                handle.set_enforcement_state(state);
            }
        }
        engine.register_table(handle);
    }
    if !manifest.visible.is_empty() {
        let mut by_table: HashMap<&str, Vec<(crate::types::Date, usize)>> = HashMap::new();
        for v in &manifest.visible {
            if let Ok(date) = crate::types::Date::parse(&v.date) {
                by_table
                    .entry(v.table.as_str())
                    .or_default()
                    .push((date, v.rows as usize));
            }
        }
        for (table, entries) in by_table {
            if let Ok(handle) = engine.lookup_table(table) {
                handle.seed_visible_entries(&entries);
            }
        }
    }
    // PRIMARY KEY indexes are memory-only: rebuild every keyed
    // table's index from the installed tree (also covers tables
    // registered from the manifest above and file-rediscovered
    // ones) before the watermark advances past the install.
    for t in &manifest.tables {
        if let Ok(handle) = engine.lookup_table(&t.name) {
            crate::sql::keyed::rebuild_pk_index(engine, &handle);
        }
    }
    state.forget_synced();
    // The replaced tree has no unpublished records.
    crate::bg_latch::forget(&root);
    // Force (not advance): a snapshot older than this node's
    // applied seq replaces the tree and resets the WAL to
    // `manifest.seq`, so the watermark must rest at exactly that
    // seq in both memory and the persisted file. The monotonic
    // advance would keep a stale higher applied_seq, and after a
    // restart replay would start past the records the installed
    // tree lacks, wedging the follower at the snapshot count.
    // The layout fence is preserved here and cleared below only
    // when this snapshot is at/past the offending record.
    state.force_set_applied_for_snapshot_install(manifest.seq)?;
    // The name-epoch map was cleared above; re-seed it from
    // the manifest catalog so post-install records naming a
    // since-dropped snapshot table replay as idempotent no-ops
    // instead of unknown-table gaps (and stale-generation skips
    // keep working across the install).
    for t in &manifest.tables {
        state.set_name_epoch(&t.name, manifest.seq, t.table_id);
    }
    // Persists the re-seeded epochs; the watermark is already there.
    state.set_applied_persisted(manifest.seq)?;
    // Record the installed base's identity for the overlap probe:
    // the WAL was reset to `manifest.seq`, so this follower holds
    // no record at the base to compare a successor leader's probe
    // record against — the manifest's term + base-record CRC are
    // the verification (see `SnapshotManifest::base_record_crc`).
    state.set_snapshot_base(manifest.seq, manifest.term, manifest.base_record_crc)?;
    // A layout fence is satisfied only by a snapshot at or past the
    // offending record: the installed tree then carries the leader's
    // exact layout AND that record's effects. A snapshot taken before
    // it leaves the fence in place so the follower keeps asking.
    state.clear_layout_fence(manifest.seq)?;
    // Success: remove the old root unless preserving divergence.
    if root_existed && !preserve_diverged {
        let _ = fs::remove_dir_all(&effective_aside);
        // Journal the deletion so the old tree cannot resurrect as
        // a stale sibling next to the live root.
        let _ = sync_parent_of(&effective_aside);
    }
    Ok(())
}

/// Streaming receiver used by the follower transport.
pub struct SnapshotReceiver {
    engine: std::sync::Arc<crate::Engine>,
    state: std::sync::Arc<ReplState>,
    pub incoming_dir: PathBuf,
    pub manifest: SnapshotManifest,
    preserve_diverged: bool,
}

impl SnapshotReceiver {
    pub fn new(
        engine: std::sync::Arc<crate::Engine>,
        state: std::sync::Arc<ReplState>,
        manifest: SnapshotManifest,
        preserve_diverged: bool,
    ) -> Result<Self> {
        let root = engine
            .root()
            .ok_or_else(|| Error::Repl("snapshot receive requires an on-disk engine".into()))?
            .to_path_buf();
        let incoming = sibling_with_suffix(&root, &format!(".incoming-{}", ts_suffix()));
        let _ = fs::remove_dir_all(&incoming);
        fs::create_dir_all(&incoming)?;
        Ok(SnapshotReceiver {
            engine,
            state,
            incoming_dir: incoming,
            manifest,
            preserve_diverged,
        })
    }

    pub fn receive_file(&self, path: &str, bytes: &[u8]) -> Result<()> {
        let rel = validate_rel_path(path)?;
        let entry = self
            .manifest
            .entries
            .iter()
            .find(|e| e.path == path)
            .ok_or_else(|| Error::CorruptLog(format!("unexpected snapshot file {path:?}")))?;
        if bytes.len() as u64 != entry.len || crc32c(bytes) != entry.crc {
            return Err(Error::CorruptLog(format!(
                "snapshot file {path:?} crc/length mismatch on receive"
            )));
        }
        let dest = self.incoming_dir.join(&rel);
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&dest)?;
        f.write_all(bytes)?;
        f.sync_all()?;
        Ok(())
    }

    /// Streaming variant of [`Self::receive_file`] (snap1): copies
    /// exactly the manifest entry's length from `reader` to the
    /// incoming tree in bounded chunks, verifying length and CRC32C
    /// against the manifest entry as it goes. The reader is expected
    /// to be length-limited by the caller (the package parser uses
    /// `Read::take`); a short stream fails the length check. Memory
    /// is O(chunk), independent of the file size.
    pub fn receive_file_streaming<R: Read>(&self, path: &str, mut reader: R) -> Result<()> {
        let rel = validate_rel_path(path)?;
        let entry = self
            .manifest
            .entries
            .iter()
            .find(|e| e.path == path)
            .ok_or_else(|| Error::CorruptLog(format!("unexpected snapshot file {path:?}")))?
            .clone();
        let dest = self.incoming_dir.join(&rel);
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut out = std::io::BufWriter::with_capacity(256 * 1024, {
            OpenOptions::new()
                .create(true)
                .write(true)
                .truncate(true)
                .open(&dest)?
        });
        let mut hasher = crate::partition::Crc32cStream::new();
        let mut len: u64 = 0;
        let mut buf = vec![0u8; 256 * 1024];
        loop {
            let n = reader.read(&mut buf)?;
            if n == 0 {
                break;
            }
            out.write_all(&buf[..n])?;
            hasher.update(&buf[..n]);
            len += n as u64;
            if len > entry.len {
                return Err(Error::CorruptLog(format!(
                    "snapshot file {path:?} exceeds manifest length {}",
                    entry.len
                )));
            }
        }
        out.flush()?;
        if len != entry.len || hasher.finish() != entry.crc {
            return Err(Error::CorruptLog(format!(
                "snapshot file {path:?} crc/length mismatch on receive \
                 (got len {len} crc {:08x}, manifest len {} crc {:08x})",
                hasher.finish(),
                entry.len,
                entry.crc
            )));
        }
        out.get_ref().sync_all()?;
        Ok(())
    }

    pub fn finish(self) -> Result<()> {
        let dir = self.incoming_dir.clone();
        let manifest = self.manifest.clone();
        let engine = std::sync::Arc::clone(&self.engine);
        let state = std::sync::Arc::clone(&self.state);
        let preserve = self.preserve_diverged;
        // Write manifest into incoming for debuggability (excluded from data paths on install since install verifies by manifest, and reopen treats it as a stray file at root — harmless: catalog discovery only looks at date dirs).
        let _ = write_manifest_file(&dir, &manifest);
        let _ = (engine, state);
        install_snapshot(&self.engine, &self.state, &dir, &manifest, preserve)
    }

    pub fn abort(&self) {
        let _ = fs::remove_dir_all(&self.incoming_dir);
    }
}

/// Read a whole file (helper for tests / local snapshot copies).
pub fn read_file_bytes(path: &Path) -> Result<Vec<u8>> {
    let mut f = std::fs::File::open(path)?;
    let mut buf = Vec::new();
    f.read_to_end(&mut buf)?;
    Ok(buf)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn verify_rejects_manifest_path_traversal() {
        // Regression (Finding 15): pre-fix, "../outside.txt" was
        // read and CRC-checked outside the snapshot dir.
        let base = tempfile::tempdir().expect("tempdir");
        let inside = base.path().join("incoming");
        std::fs::create_dir_all(&inside).expect("mkdir");
        let outside_bytes = b"outside-data";
        std::fs::write(base.path().join("outside.txt"), outside_bytes).expect("write outside");
        let manifest = SnapshotManifest {
            seq: 1,
            term: 1,
            base_leader: None,
            entries: vec![SnapshotEntry {
                path: "../outside.txt".to_string(),
                len: outside_bytes.len() as u64,
                crc: crc32c(outside_bytes),
            }],
            visible: Vec::new(),
            open_tx: Vec::new(),
            tables: Vec::new(),
            base_record_crc: None,
            cluster_tag: None,
            missing_columns: Vec::new(),
        };
        assert!(verify_dir_against_manifest(&inside, &manifest).is_err());
        std::fs::write(inside.join("a.txt"), outside_bytes).expect("write inside");
        let ok = SnapshotManifest {
            seq: 1,
            term: 1,
            base_leader: None,
            entries: vec![SnapshotEntry {
                path: "a.txt".to_string(),
                len: outside_bytes.len() as u64,
                crc: crc32c(outside_bytes),
            }],
            visible: Vec::new(),
            open_tx: Vec::new(),
            tables: Vec::new(),
            base_record_crc: None,
            cluster_tag: None,
            missing_columns: Vec::new(),
        };
        verify_dir_against_manifest(&inside, &ok).expect("valid manifest verifies");
    }

    #[test]
    fn manifest_text_roundtrip_visible_and_open_tx() {
        let manifest = SnapshotManifest {
            seq: 42,
            term: 3,
            base_leader: Some(3),
            entries: vec![SnapshotEntry {
                path: "2026.12.11/trades/ts".to_string(),
                len: 16,
                crc: 0xdead_beef,
            }],
            visible: vec![
                SnapshotVisible {
                    table: "trades".to_string(),
                    date: "2026.12.11".to_string(),
                    rows: 2,
                },
                SnapshotVisible {
                    table: "trades".to_string(),
                    date: "2026.12.12".to_string(),
                    rows: 0,
                },
            ],
            open_tx: vec![SnapshotOpenTx {
                txid: 900,
                table: "trades".to_string(),
                schema_version: 1,
                first_seq: 40,
                next_chunk_seq: 2,
                partitions: vec![
                    SnapshotOpenTxPartition {
                        date: "2026.12.11".to_string(),
                        placement: 2,
                        start_row: 0,
                        rows_so_far: 5,
                    },
                    SnapshotOpenTxPartition {
                        date: "2026.12.12".to_string(),
                        placement: 0,
                        start_row: 3,
                        rows_so_far: 1,
                    },
                ],
            }],
            base_record_crc: Some(0x1234_5678),
            cluster_tag: Some("0123456789abcdef".repeat(4)),
            missing_columns: Vec::new(),
            tables: vec![
                SnapshotTable {
                    name: "trades".to_string(),
                    table_id: 7,
                    schema_version: 2,
                    cluster_by: Some("sym".to_string()),
                    schema_hex: hex_encode_bytes(b"#table trades\n"),
                },
                SnapshotTable {
                    name: "empty_t".to_string(),
                    table_id: 9,
                    schema_version: 1,
                    cluster_by: None,
                    schema_hex: hex_encode_bytes(b"ts:timestamp\n"),
                },
            ],
        };
        let text = manifest_text(&manifest);
        let parsed = parse_manifest(&text).expect("round-trip parse");
        assert_eq!(parsed, manifest);
    }

    #[test]
    fn manifest_v1_without_sections_parses_empty() {
        let text = "seq=7\nterm=2\nfile 000000ab 5 a/b\n";
        let manifest = parse_manifest(text).expect("v1 parse");
        assert_eq!(manifest.seq, 7);
        assert_eq!(manifest.entries.len(), 1);
        assert!(manifest.visible.is_empty());
        assert!(manifest.open_tx.is_empty());
        assert!(manifest.tables.is_empty());
        assert_eq!(manifest.base_record_crc, None);
        assert_eq!(manifest.base_leader, None);
        assert_eq!(manifest.cluster_tag, None);
        // Malformed section lines are loud, not silently dropped.
        assert!(parse_manifest("seq=1\nterm=1\ncluster_tag=zz!\n").is_err());
        assert!(parse_manifest("seq=1\nterm=1\nbase_crc=zz\n").is_err());
        assert!(parse_manifest("seq=1\nterm=1\nbase_leader=zz\n").is_err());
        assert!(parse_manifest("seq=1\nterm=1\ntable t xyz 1 - 00\n").is_err());
        assert!(parse_manifest("seq=1\nterm=1\ntable t 1 1 - zz\n").is_err());
        assert!(parse_manifest("seq=1\nterm=1\nvisible trades 2026.12.11\n").is_err());
        assert!(parse_manifest("seq=1\nterm=1\nopen_tx_part 9 2026.12.11 2 0 1\n").is_err());
        assert!(parse_manifest("seq=1\nterm=1\nopen_tx nope trades 1 1 0\n").is_err());
    }

    #[test]
    fn skipped_rel_staging_inclusion_rules() {
        let open: HashSet<u64> = [900u64].into_iter().collect();
        let seg = Path::new("2026.12.11/trades/.seg-900--ts");
        let seg_start = Path::new("2026.12.11/trades/.seg-900--start");
        let copy_tmp = Path::new("2026.12.11/trades/.copy-tmp-900/ts");
        let other_seg = Path::new("2026.12.11/trades/.seg-901--ts");
        let alter_tmp = Path::new("2026.12.11/trades/.alter-tmp-7/ts");
        let cluster_tmp = Path::new("trades.cluster.alter-tmp");
        let journal = Path::new(".tx/copy-900");
        let live = Path::new("2026.12.11/trades/ts");
        assert!(!is_skipped_rel(seg, &open), "open tx segment included");
        assert!(
            !is_skipped_rel(seg_start, &open),
            "open tx start meta included"
        );
        assert!(
            !is_skipped_rel(copy_tmp, &open),
            "open tx copy-tmp included"
        );
        assert!(
            is_skipped_rel(other_seg, &open),
            "unlisted tx segment skipped"
        );
        assert!(
            is_skipped_rel(alter_tmp, &open),
            "alter build always skipped"
        );
        assert!(
            is_skipped_rel(cluster_tmp, &open),
            "cluster alter tmp skipped"
        );
        assert!(is_skipped_rel(journal, &open), "standalone journal skipped");
        // Derived-index sidecar temps (background sidx/gidx builds,
        // write tmp + rename): never snapshot data, and the temp can
        // vanish between walk and capture.
        let sidx_tmp = Path::new("2026.12.11/trades/ix_sym.sidx.tmp");
        let gidx_tmp = Path::new("2026.12.11/trades/sym.gidx.tmp");
        let sidx_final = Path::new("2026.12.11/trades/ix_sym.sidx");
        let gidx_final = Path::new("2026.12.11/trades/sym.gidx");
        assert!(is_skipped_rel(sidx_tmp, &open), "sidx tmp skipped");
        assert!(is_skipped_rel(gidx_tmp, &open), "gidx tmp skipped");
        assert!(!is_skipped_rel(sidx_final, &open), "sidx final included");
        assert!(!is_skipped_rel(gidx_final, &open), "gidx final included");
        assert!(!is_skipped_rel(live, &open), "live column file included");
        assert!(
            is_skipped_rel(seg, &HashSet::new()),
            "no open txs: segment skipped"
        );
        // #588/#615: root transient temps are excluded by name
        // (never deleted from the live source), while the committed
        // catalogs themselves are snapshot data and stay included.
        for tmp in [
            ".roles.tmp",
            ".roles.bak.tmp",
            ".repl_state.tmp.424242.0",
            ".repl_state.tmp.424242.1",
        ] {
            assert!(
                is_skipped_rel(Path::new(tmp), &open),
                "root residue {tmp} skipped"
            );
        }
        assert!(
            !is_skipped_rel(Path::new(".roles"), &open),
            "committed .roles included"
        );
        assert!(
            !is_skipped_rel(Path::new("2026.12.11/trades/.roles.tmp"), &open),
            "nested look-alike not covered by the root-name proof"
        );
    }

    /// #676: snapshot install verification refuses a tree whose LIVE
    /// tombstone pointer names a missing bitmap (the soak-316b
    /// node-3 shape — a snapshot must not install, or reset the WAL
    /// past, a dangling pointer), accepts the same tree once the
    /// payload is present, and exempts inert (gen-superseded)
    /// pointers whose payload a flip legitimately GC'd first.
    #[test]
    fn verify_live_overlay_payloads_refuses_dangling_676() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.12.11").join("t");
        std::fs::create_dir_all(&root).expect("mkdir");
        // Live pointer (gen `-`, default layout), payload absent.
        let bm = crate::partition::DeletedBitmap::from_bytes(vec![0b0000_0010], 3).expect("bitmap");
        let ptr = crate::partition::DeletedPointer::from_bitmap(
            9,
            "-".to_string(),
            crate::partition::LayoutDesc::default(),
            &bm,
        );
        ptr.write_atomic(&root).expect("write pointer");
        let err = verify_live_overlay_payloads(dir.path())
            .expect_err("dangling live pointer must refuse install");
        assert!(
            err.to_string().contains("missing bitmap"),
            "refusal must name the missing payload: {err}"
        );
        // Payload present: accepted.
        std::fs::write(root.join(".del-9.bm"), bm.as_bytes()).expect("write bitmap");
        verify_live_overlay_payloads(dir.path()).expect("payload present installs");
        // Inert pointer (gen mismatch) with payload GC'd: accepted.
        let inert = crate::partition::DeletedPointer {
            gen_name: "gen-000007".to_string(),
            ..ptr.clone()
        };
        inert.write_atomic(&root).expect("write inert pointer");
        std::fs::remove_file(root.join(".del-9.bm")).expect("drop payload");
        verify_live_overlay_payloads(dir.path()).expect("inert pointer exempt");
        eprintln!("verify_live_overlay_payloads_refuses_dangling_676 cases examined: N=3");
    }

    /// Task 10 / §14.1: a fenced follower (layout diverged from the log)
    /// heals by installing a leader snapshot. The install certifies the
    /// descriptor base by copying the leader's exact tree, clears the
    /// fence at the snapshot seq, and replay resumes — including the
    /// next DELETE, which applies cleanly against the certified layout.
    #[test]
    fn fenced_follower_installs_snapshot_certifies_layout_and_replays_delete() {
        use std::sync::Arc;

        fn repl_engine(
            root: &std::path::Path,
            role: super::super::state::Role,
        ) -> (Arc<crate::Engine>, Arc<ReplState>) {
            let state = ReplState::new(
                root.to_path_buf(),
                crate::ReplConfig {
                    node_id: format!("{role:?}").to_lowercase(),
                    initial_role: Some(role),
                    ..Default::default()
                },
            )
            .expect("repl state");
            let _ = state.set_role(role);
            let engine = crate::Engine::open_with_options(
                root,
                crate::EngineOptions {
                    replication: Some(Arc::clone(&state)),
                    ..Default::default()
                },
            )
            .expect("engine");
            (Arc::new(engine), state)
        }

        fn live(engine: &crate::Engine) -> i64 {
            match engine.execute("SELECT COUNT(*) FROM t").expect("count") {
                crate::QueryResult::Rows(rs) => match rs.rows().first().and_then(|r| r.first()) {
                    Some(crate::Value::Long(n)) => *n,
                    other => panic!("unexpected count {other:?}"),
                },
                other => panic!("expected rows, got {other:?}"),
            }
        }

        let tmp = tempfile::tempdir().expect("tempdir");
        let lroot = tmp.path().join("leader");
        let froot = tmp.path().join("follower");
        let (leader, lstate) = repl_engine(&lroot, super::super::state::Role::Leader);
        leader
            .execute("CREATE TABLE t (ts TIMESTAMP, px DOUBLE)")
            .expect("create");
        let mut vals = String::new();
        for i in 1..=10 {
            if i > 1 {
                vals.push_str(", ");
            }
            vals.push_str(&format!("('2026-12-11 10:{i:02}:00', {i}.0)"));
        }
        leader
            .execute(&format!("INSERT INTO t VALUES {vals}"))
            .expect("insert");
        leader
            .execute("DELETE FROM t WHERE px < 5.0")
            .expect("first delete");
        let commit_seq = lstate.applied_seq();
        assert!(commit_seq > 0, "DELETE must advance the WAL");
        let snap_dir = tmp.path().join("snapshot");
        let manifest = create_snapshot(&leader, &lstate, &snap_dir).expect("snapshot");

        let (follower, fstate) = repl_engine(&froot, super::super::state::Role::Replica);
        fstate
            .note_layout_fence(commit_seq, "test: leader/follower layout diverged".into())
            .expect("note fence");
        assert!(fstate.needs_snapshot(), "fence must be set before install");
        install_snapshot(&follower, &fstate, &snap_dir, &manifest, false).expect("install");

        // Fence cleared at/after the offending record; a snapshot below
        // it would leave the fence in place (state.rs unit test covers
        // that boundary).
        assert!(
            !fstate.needs_snapshot(),
            "install at commit seq must clear the layout fence"
        );
        assert_eq!(fstate.applied_seq(), manifest.seq);

        // Descriptor certification: the installed tree carries the
        // leader's exact physical layout (byte-identical .layout files
        // where present, otherwise the same derived descriptor).
        let lpart = lroot.join("2026.12.11").join("t");
        let fpart = froot.join("2026.12.11").join("t");
        assert_eq!(
            crate::partition::current_layout_desc(&lpart).expect("leader desc"),
            crate::partition::current_layout_desc(&fpart).expect("follower desc"),
            "installed descriptors must equal the leader's"
        );
        let llayout = std::fs::read(lpart.join(".layout")).ok();
        let flayout = std::fs::read(fpart.join(".layout")).ok();
        assert_eq!(llayout, flayout, ".layout bytes must be certified equal");
        assert_eq!(live(&leader), live(&follower), "state after install");

        // Replay resumes: a second DELETE on the leader ships a new
        // DeleteCommit; the follower applies it against the certified
        // layout and converges.
        let before = lstate.applied_seq();
        // The first DELETE removed px 1..4; px < 8.0 now removes px
        // 5..7, so the replayed DeleteCommit must hide three more rows
        // (a no-op delete would not prove replay applied at all).
        match leader
            .execute("DELETE FROM t WHERE px < 8.0")
            .expect("second delete")
        {
            crate::QueryResult::Command { rows_affected, .. } => {
                assert_eq!(rows_affected, 3, "second delete must be non-trivial");
            }
            other => panic!("expected DELETE command, got {other:?}"),
        }
        let wal = lstate.wal().expect("leader wal");
        for seq in before + 1..=lstate.applied_seq() {
            if let Some(rec) = wal.read_at(seq).expect("read record") {
                follower
                    .apply_log_record(&rec)
                    .unwrap_or_else(|e| panic!("replay seq {seq}: {e}"));
            }
        }
        assert_eq!(
            live(&leader),
            live(&follower),
            "next DELETE must apply cleanly after certified install"
        );
        assert_eq!(live(&follower), 3, "second delete did not land on follower");
    }
}
