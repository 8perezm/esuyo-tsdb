//! Storage tiering across directories/volumes (hot/warm/cold).
//!
//! A *partition* here is one calendar day (`<root>/<YYYY.MM.DD>/...`,
//! all tables of that day together); it lives in exactly one tier at a
//! time. The hot tier is the main `--data-dir`; extra tiers are named
//! roots (`--tier warm=/data2/esuyo`) persisted in `<hot>/.tiers`, and
//! the durable per-date placement record is `<hot>/.tier-locations`.
//! A restart that references a tier root recorded in `.tiers` but
//! missing on disk is REFUSED (never silently lose data visibility).
//!
//! Moves are node-local (never written to the WAL/log — replicas keep
//! their own tier layout) and crash-safe two-phase:
//!
//! 1. journal `BEGIN` in `<hot>/.tier-move-<date>.journal` (fsynced);
//! 2. copy the whole date tree to `<dst>/.tier-staging/<name>` with
//!    per-file fsync and directory fsyncs (copy, never rename across
//!    filesystems; the rate limiter yields to INSERTs);
//! 3. rename staging to `<dst>/<date>` (same filesystem) + dir fsync;
//! 4. journal `COMMIT` (the commit point);
//! 5. atomically switch the durable location record
//!    (`.tier-locations` temp+fsync+rename+dir fsync) and the
//!    in-memory map — readers resolving before the switch read the
//!    (still complete) source, after it the (complete) target;
//! 6. once no reader pins the source location, delete the source
//!    tree; then drop the journal.
//!
//! Recovery at open rolls a `COMMIT` journal forward (target becomes
//! live, source deleted) and a `BEGIN` journal back (staging/target
//! copy removed, source stays live). Readers pin the location they
//! resolved ([`TierPin`], held inside every tier-aware
//! [`crate::Partition`]) so a move never deletes files under an
//! in-flight snapshot: pins past the wait timeout leave the source in
//! place with the journal intact for the next recovery/cleanup pass.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::ffi::OsString;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::error::{Error, Result};
use crate::types::Date;

/// Name of the hot (main data-dir) tier.
pub const HOT_TIER: &str = "hot";
/// Persisted tier configuration (`name<TAB>root` per line), hot root.
pub const TIERS_FILE: &str = ".tiers";
/// Durable date -> tier placement record (`<date><TAB><tier>` lines).
pub const LOCATIONS_FILE: &str = ".tier-locations";
/// Persisted tier policy (`<tier><TAB><max_age_days>` lines).
pub const POLICY_FILE: &str = ".tier-policy";
/// Staging area inside each tier root (`<date>-<unique>` subdirs).
pub const STAGING_DIR: &str = ".tier-staging";

/// Internal schema-stamp sentinel date (`CREATE TABLE` materialises its
/// `.schema` under this date): never a real partition, so it must not be
/// listed, aged by policy, or moved.
pub fn is_schema_stamp_date(date: Date) -> bool {
    date.year() == 1970 && date.month() == 1 && date.day() == 1
}

fn tier_unavailable(msg: impl Into<String>) -> Error {
    Error::TierUnavailable(msg.into())
}

#[derive(Debug, Clone)]
struct JournalFields {
    date: Date,
    from: String,
    to: String,
    staging: String,
    phase: String,
}

fn parse_journal_file(path: &Path) -> Result<JournalFields> {
    let text = fs::read_to_string(path).map_err(|e| {
        tier_error(format!(
            "cannot read tier move journal {}: {e}",
            path.display()
        ))
    })?;
    let fields: Vec<&str> = text.lines().collect();
    if fields.len() < 6 || fields[0] != "v1" {
        return Err(tier_error(format!(
            "corrupt tier move journal {}: refusing to guess its state",
            path.display()
        )));
    }
    let date = Date::parse(fields[1]).map_err(|_| {
        tier_error(format!(
            "corrupt tier move journal {} (bad date)",
            path.display()
        ))
    })?;
    Ok(JournalFields {
        date,
        from: fields[2].to_string(),
        to: fields[3].to_string(),
        staging: fields[4].to_string(),
        phase: fields[5].to_string(),
    })
}

fn remove_file_if_exists(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(Error::Io(e)),
    }
}

fn remove_dir_all_if_exists(path: &Path) -> Result<()> {
    match fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(Error::Io(e)),
    }
}

/// Whether `name` is a usable tier name (lowercased on store).
pub fn valid_tier_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 32
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn normalize_tier_name(name: &str) -> Result<String> {
    let lower = name.trim().to_ascii_lowercase();
    if !valid_tier_name(&lower) {
        return Err(Error::InvalidName(format!(
            "invalid tier name {name:?} (expected [a-z0-9_-]{{1,32}})"
        )));
    }
    Ok(lower)
}

fn tier_error(msg: impl Into<String>) -> Error {
    Error::Repl(format!("tiering: {}", msg.into()))
}

fn storage_full(msg: impl Into<String>) -> Error {
    Error::Io(std::io::Error::new(
        std::io::ErrorKind::StorageFull,
        msg.into(),
    ))
}

/// Atomically write `path` (temp + fsync + rename + parent dir fsync),
/// the same discipline as the `.deleted`/CURRENT flips.
pub(crate) fn atomic_write_file(path: &Path, content: &[u8]) -> Result<()> {
    let tmp = path.with_extension("tmp-tier");
    // `with_extension` on ".tier-locations" yields ".tier-locations.tmp-tier".
    {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&tmp)?;
        f.write_all(content)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            crate::partition::sync_dir(parent)?;
        }
    }
    Ok(())
}

/// Free bytes on the filesystem holding `path` (statvfs). FAILS CLOSED:
/// an unavailable/unmounted path is an error, never `u64::MAX` (which
/// used to disable the disk-full pre-check and let MOVE recreate a
/// missing tier root on the parent filesystem).
pub fn free_bytes(path: &Path) -> Result<u64> {
    #[cfg(any(test, feature = "fault-inject"))]
    {
        let override_n = TIER_FREE_OVERRIDE.with(|c| c.get());
        // u64::MAX sentinel = no override (a real 0 is meaningful).
        if override_n != u64::MAX {
            return Ok(override_n);
        }
    }
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        let cpath = std::ffi::CString::new(path.as_os_str().as_bytes()).map_err(|_| {
            tier_unavailable(format!(
                "tier root {} contains an interior NUL; statvfs unavailable",
                path.display()
            ))
        })?;
        let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
        if unsafe { libc::statvfs(cpath.as_ptr(), &mut st) } == 0 {
            return Ok(st.f_bavail.saturating_mul(st.f_frsize));
        }
        let err = std::io::Error::last_os_error();
        Err(tier_unavailable(format!(
            "tier root {} is unavailable (statvfs failed: {err})",
            path.display()
        )))
    }
    #[cfg(not(unix))]
    {
        Err(tier_unavailable(format!(
            "tier root {} is unavailable (statvfs unsupported on this platform)",
            path.display()
        )))
    }
}

/// Recursive size of a tree in bytes (regular files only; symlinks and
/// specials contribute 0). Missing tree = 0.
pub fn dir_bytes(path: &Path) -> u64 {
    let mut total = 0u64;
    let mut stack = vec![path.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(rd) = fs::read_dir(&dir) else { continue };
        for entry in rd.flatten() {
            let p = entry.path();
            match fs::symlink_metadata(&p) {
                Ok(m) if m.is_dir() => stack.push(p),
                Ok(m) if m.is_file() => total = total.saturating_add(m.len()),
                _ => {}
            }
        }
    }
    total
}

// ---------------------------------------------------------------------
// Fault injection (fault-inject feature / unit tests, like the WAL and
// vacuum hooks): one-shot — the named checkpoint fails once with a
// simulated StorageFull and the hook disarms, leaving the on-disk
// journal exactly as a kill -9 at that instant would.

/// Checkpoint names for [`set_tier_fault`].
pub const TIER_FAULT_AFTER_BEGIN: &str = "after_begin";
/// First copied file synced.
pub const TIER_FAULT_MID_COPY: &str = "mid_copy";
/// Copy complete, staging not yet renamed.
pub const TIER_FAULT_AFTER_COPY: &str = "after_copy";
/// Staging renamed to `<dst>/<date>`, COMMIT not yet written.
pub const TIER_FAULT_AFTER_DST_RENAME: &str = "after_dst_rename";
/// COMMIT journal durable, location record not yet switched.
pub const TIER_FAULT_AFTER_COMMIT: &str = "after_commit";
/// Location record switched, source not yet deleted.
pub const TIER_FAULT_AFTER_SWITCH: &str = "after_switch";
/// Source deleted, journal not yet removed.
pub const TIER_FAULT_AFTER_SRC_DELETE: &str = "after_src_delete";
/// Simulated persistent I/O failure (not a crash): the same mid-copy
/// error with a real-failure message, so the mover's synchronous
/// rollback/cleanup path (M5) is exercised rather than crash recovery.
pub const TIER_FAULT_MID_COPY_REAL: &str = "mid_copy_real";
/// Simulated `persist_locations` failure inside `switch_location` (M7).
pub const TIER_FAULT_PERSIST_LOCATIONS: &str = "persist_locations";

#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    /// Thread-local like the WAL/table fault hooks: parallel tests
    /// arming the hook cannot fail each other's moves.
    static TIER_FAULT_AT: std::cell::Cell<Option<&'static str>> = const { std::cell::Cell::new(None) };
}
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    /// Simulated free space for the calling thread's moves (u64::MAX
    /// = real statvfs). Thread-local so parallel tests simulating a
    /// full disk cannot fail each other's moves.
    static TIER_FREE_OVERRIDE: std::cell::Cell<u64> = const { std::cell::Cell::new(u64::MAX) };
}

/// Arm the one-shot tier-move fault at checkpoint `name` (see the
/// `TIER_FAULT_*` constants) on the calling thread; `None` disarms.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_tier_fault(name: Option<&'static str>) {
    TIER_FAULT_AT.with(|c| c.set(name));
}

/// Override the free-space probe on the calling thread (simulated
/// full target disk); `None` restores the real statvfs answer.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_tier_free_space_override(bytes: Option<u64>) {
    TIER_FREE_OVERRIDE.with(|c| c.set(bytes.unwrap_or(u64::MAX)));
}

fn tier_fault_checkpoint(name: &'static str) -> Result<()> {
    #[cfg(any(test, feature = "fault-inject"))]
    {
        let fired = TIER_FAULT_AT.with(|c| {
            if c.get() == Some(name) {
                c.set(None);
                true
            } else {
                false
            }
        });
        if fired {
            if name == TIER_FAULT_MID_COPY_REAL {
                return Err(storage_full(
                    "File too large (os error 27) (simulated real copy failure)",
                ));
            }
            return Err(storage_full(format!(
                "injected tier move failure at checkpoint {name} (simulated crash)"
            )));
        }
    }
    #[cfg(not(any(test, feature = "fault-inject")))]
    let _ = name;
    Ok(())
}

fn is_injected_fault(e: &Error) -> bool {
    matches!(e, Error::Io(io) if io.to_string().contains("injected tier move failure"))
}

// ---------------------------------------------------------------------
// Persisted-file parsing (pure reads — also used by offline backup).

/// Tier configuration persisted in `<hot>/.tiers` (name -> root,
/// excluding hot). Missing/unreadable file = empty.
pub fn load_persisted_tiers(hot_root: &Path) -> BTreeMap<String, PathBuf> {
    let mut out = BTreeMap::new();
    if let Ok(text) = fs::read_to_string(hot_root.join(TIERS_FILE)) {
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            if let Some((name, path)) = line.split_once('\t') {
                let name = name.trim().to_ascii_lowercase();
                let path = path.trim();
                if valid_tier_name(&name) && !path.is_empty() && name != HOT_TIER {
                    out.insert(name, PathBuf::from(path));
                }
            }
        }
    }
    out
}

/// Date -> tier placements persisted in `<hot>/.tier-locations`.
pub fn load_persisted_locations(hot_root: &Path) -> BTreeMap<Date, String> {
    let mut out = BTreeMap::new();
    if let Ok(text) = fs::read_to_string(hot_root.join(LOCATIONS_FILE)) {
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            if let Some((date_s, tier)) = line.split_once('\t') {
                if let Ok(date) = Date::parse(date_s.trim()) {
                    out.insert(date, tier.trim().to_ascii_lowercase());
                }
            }
        }
    }
    out
}

/// Tier policy persisted in `<hot>/.tier-policy` ((tier, days) pairs).
pub fn load_persisted_policy(hot_root: &Path) -> Vec<(String, u64)> {
    let mut out = Vec::new();
    if let Ok(text) = fs::read_to_string(hot_root.join(POLICY_FILE)) {
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            if let Some((tier, days)) = line.split_once('\t') {
                if let Ok(days) = days.trim().parse::<u64>() {
                    out.push((tier.trim().to_ascii_lowercase(), days));
                }
            }
        }
    }
    out
}

/// Resolve the date directory root for `date` by reading the persisted
/// tier files under `hot_root` (no live registry needed — offline
/// tools and background workers use this).
pub fn date_root_on_disk(hot_root: &Path, date: Date) -> PathBuf {
    let locations = load_persisted_locations(hot_root);
    match locations.get(&date) {
        Some(tier) if tier != HOT_TIER => {
            let tiers = load_persisted_tiers(hot_root);
            match tiers.get(tier) {
                Some(root) => root.join(date.to_string()),
                None => hot_root.join(date.to_string()),
            }
        }
        _ => hot_root.join(date.to_string()),
    }
}

/// Whether a relative backup path is tiering node-local state that
/// must not travel into a backup/snapshot (the restore collapses every
/// partition onto the hot root, so placement/config files are
/// meaningless — and stale — there).
pub fn is_tier_state_rel(rel: &str) -> bool {
    rel == TIERS_FILE
        || rel == LOCATIONS_FILE
        || rel == POLICY_FILE
        || rel.starts_with(".tier-move-")
        || rel.starts_with(".tier-locations.tmp")
        || rel.starts_with(".tiers.tmp")
        || rel.starts_with(".tier-policy.tmp")
        || rel.split(['/', '\\']).any(|c| c == STAGING_DIR)
}

/// Canonical absolute form for nesting checks (best effort).
fn canonical_or_absolute(path: &Path) -> PathBuf {
    if let Ok(c) = fs::canonicalize(path) {
        return c;
    }
    if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(path)
    }
}

fn is_within(path: &Path, root: &Path) -> bool {
    path.starts_with(root)
}

/// Resolve a tier root to an absolute, symlink-safe path (M1/M2):
/// require an absolute path, reject a symlinked root itself, and
/// canonicalize the deepest existing ancestor before re-appending the
/// not-yet-existing suffix. That way a symlinked ancestor pointing into
/// the hot root cannot hide an overlap with `warm` not yet created.
fn absolute_tier_root(path: &Path) -> Result<PathBuf> {
    if !path.is_absolute() {
        return Err(tier_error(format!(
            "tier root {} must be an absolute path",
            path.display()
        )));
    }
    if let Ok(m) = fs::symlink_metadata(path) {
        if m.file_type().is_symlink() {
            return Err(tier_error(format!(
                "tier root {} must not be a symbolic link",
                path.display()
            )));
        }
    }
    let mut existing = path.to_path_buf();
    let mut suffix: Vec<OsString> = Vec::new();
    loop {
        if existing.exists() {
            break;
        }
        let Some(name) = existing.file_name().map(|n| n.to_os_string()) else {
            break;
        };
        suffix.push(name);
        match existing.parent() {
            Some(p) if p != existing.as_path() => existing = p.to_path_buf(),
            _ => break,
        }
    }
    let mut resolved = fs::canonicalize(&existing)
        .map_err(|e| tier_error(format!("cannot resolve tier root {}: {e}", path.display())))?;
    for comp in suffix.iter().rev() {
        resolved.push(comp);
    }
    Ok(resolved)
}

// ---------------------------------------------------------------------
// Flush hooks: live `Table` writer caches register a hook so a move
// can sync+drop the cached writer for the moving date before copying
// (a buffered append landing in the source after the copy would be
// lost). Weak: a dropped table's hook reports dead and is pruned.

/// A live-table flush hook (see [`TierRegistry::register_flush_hook`]).
pub trait FlushHook: Send + Sync {
    /// Sync + drop the cached writer for `date`, if any.
    fn flush_date(&self, date: Date) -> Result<()>;
    /// Whether the owning table is still alive.
    fn alive(&self) -> bool;
}

// ---------------------------------------------------------------------
/// Reader pin on one (date, tier) location. [`TierPin::clone`] shares
/// the pin (snapshot clones of a [`crate::Partition`] keep the pin);
/// the last drop releases it and wakes a mover waiting to delete the
/// source copy.
#[derive(Clone)]
pub struct TierPin {
    inner: Option<Arc<PinInner>>,
}

struct PinInner {
    registry: Arc<TierRegistry>,
    date: Date,
    tier: String,
}

impl std::fmt::Debug for TierPin {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.tier() {
            Some(tier) => f.debug_tuple("TierPin").field(&tier).finish(),
            None => write!(f, "TierPin(None)"),
        }
    }
}

impl TierPin {
    fn none() -> Self {
        TierPin { inner: None }
    }
    /// The pinned tier, if any.
    pub fn tier(&self) -> Option<&str> {
        self.inner.as_ref().map(|i| i.tier.as_str())
    }
}

impl Drop for PinInner {
    fn drop(&mut self) {
        let drained = {
            let mut pins = crate::lock(&self.registry.pins);
            let key = (self.date, self.tier.clone());
            let mut drained = false;
            if let Some(count) = pins.get_mut(&key) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    pins.remove(&key);
                    drained = true;
                }
            }
            drained
        };
        self.registry.pins_cv.notify_all();
        // Last reader of a superseded location: complete a deferred
        // source deletion (its journal is still COMMIT-pending).
        if drained {
            self.registry
                .try_complete_pending_delete(self.date, &self.tier);
        }
    }
}

#[derive(Debug, Default, Clone, Copy)]
struct TierMetrics {
    moves_completed: u64,
    moves_failed: u64,
    bytes_moved: u64,
}

/// Outcome counters snapshot for metrics / introspection.
#[derive(Debug, Clone, Default)]
pub struct TierStats {
    /// `(tier, root, free_bytes)` per configured tier (hot included).
    pub tiers: Vec<(String, PathBuf, u64)>,
    /// `(tier, bytes)` summed over live partitions per tier.
    pub bytes_by_tier: Vec<(String, u64)>,
    pub moves_completed: u64,
    pub moves_failed: u64,
    pub bytes_moved: u64,
    /// Dates with a move currently in flight (the move queue depth).
    pub moves_in_flight: usize,
    pub last_error: Option<String>,
}

/// One live partition (one date) as reported by introspection.
#[derive(Debug, Clone)]
pub struct TierPartitionInfo {
    pub date: Date,
    pub tier: String,
    pub bytes: u64,
    /// Table directory names present in the date tree.
    pub tables: Vec<String>,
}

/// Options for one move (see [`TierRegistry::move_date`]).
#[derive(Debug, Clone, Copy)]
pub struct MoveOptions {
    /// Copy speed cap in bytes/sec; 0 = unlimited. The background
    /// policy mover always passes the configured engine rate; the
    /// copy also yields to active INSERT streams.
    pub rate_bytes_per_sec: u64,
    /// How long to wait for source-location reader pins to drain
    /// before deferring the source deletion to recovery/next cleanup.
    pub pin_wait: Duration,
}

impl Default for MoveOptions {
    fn default() -> Self {
        MoveOptions {
            rate_bytes_per_sec: 0,
            pin_wait: Duration::from_secs(10),
        }
    }
}

/// Result of one [`TierRegistry::move_date`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MoveOutcome {
    /// True when the date was already in the target tier (no-op).
    pub already_there: bool,
    /// Bytes copied (0 when already there).
    pub bytes_copied: u64,
    /// True when the source copy still exists because readers pinned
    /// it past the wait; a later cleanup deletes it.
    pub source_pending_delete: bool,
}

/// The shared tier registry: tier roots, the live date->tier map,
/// move fencing/pinning, policy, and metrics. One per [`crate::Database`],
/// shared (`Arc`) with every [`crate::Table`] it creates.
#[derive(Default)]
struct WriteState {
    /// Dates with a move in flight. A move inserted here fences every
    /// later writer of that date.
    moving: HashSet<Date>,
    /// Per-date count of writers that have passed the fence and are
    /// inside their append path. A move waits until this reaches zero
    /// before flushing/copying, so no append can straddle a switch.
    active: HashMap<Date, usize>,
    /// Snapshots currently walking tier roots; moves wait for zero and
    /// new snapshots wait while any move is in flight (M9).
    snapshots: usize,
}

pub struct TierRegistry {
    hot_root: PathBuf,
    /// Tier name -> root (includes `hot` -> hot_root).
    tiers: std::sync::RwLock<BTreeMap<String, PathBuf>>,
    locations: std::sync::RwLock<BTreeMap<Date, String>>,
    /// Per-date switch counter (bumped on every location switch;
    /// writers opened under an older epoch are stale).
    epochs: std::sync::RwLock<HashMap<Date, u64>>,
    /// Writer/move/snapshot fence state (see [`WriteState`]).
    write_state: Mutex<WriteState>,
    write_cv: Condvar,
    pins: Mutex<HashMap<(Date, String), usize>>,
    pins_cv: Condvar,
    policy: std::sync::RwLock<Vec<(String, u64)>>,
    flush_hooks: Mutex<Vec<Arc<dyn FlushHook>>>,
    metrics: Mutex<TierMetrics>,
    last_error: Mutex<Option<String>>,
    /// False for a read-only open: moves are refused (another process
    /// owns the data dir).
    writable: AtomicBool,
    mover_started: AtomicBool,
    move_seq: AtomicU64,
}

impl std::fmt::Debug for TierRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TierRegistry")
            .field("hot_root", &self.hot_root)
            .field("tiers", &self.tiers())
            .field("locations", &self.locations())
            .finish_non_exhaustive()
    }
}

impl TierRegistry {
    /// Load (or create) the registry for a database at `hot_root`.
    ///
    /// `configured` tiers come from the command line / engine options:
    /// a configured root that does not exist yet is created; a root
    /// recorded in the persisted `.tiers` (and NOT reconfigured here)
    /// that is missing REFUSES the open — booting without it would
    /// silently hide every partition placed there. Configured tiers
    /// override persisted ones by name and are persisted back.
    pub fn load(
        hot_root: &Path,
        configured: &[(String, PathBuf)],
        writable: bool,
    ) -> Result<Arc<Self>> {
        let persisted = load_persisted_tiers(hot_root);
        let mut tiers: BTreeMap<String, PathBuf> = BTreeMap::new();
        tiers.insert(HOT_TIER.to_string(), hot_root.to_path_buf());
        for (name, root) in &persisted {
            // M1: a persisted relative root would resolve relative to
            // whatever cwd the server is started from — refuse it unless
            // the same tier is explicitly reconfigured absolute below.
            if !root.is_absolute() {
                let overridden = configured
                    .iter()
                    .any(|(n, _)| normalize_tier_name(n).ok().as_deref() == Some(name.as_str()));
                if overridden {
                    continue;
                }
                return Err(tier_error(format!(
                    "persisted tier {name:?} root {} is relative; tier roots must be \
                     absolute. Reconfigure with --tier {name}=<absolute path>",
                    root.display()
                )));
            }
            let resolved = absolute_tier_root(root)?;
            tiers.insert(name.clone(), resolved);
        }
        let mut explicitly_configured: HashSet<String> = HashSet::new();
        for (name, root) in configured {
            let name = normalize_tier_name(name)?;
            if name == HOT_TIER {
                if canonical_or_absolute(root) != canonical_or_absolute(hot_root) {
                    return Err(tier_error(format!(
                        "tier \"hot\" must be the data dir {}; got {}",
                        hot_root.display(),
                        root.display()
                    )));
                }
                continue;
            }
            let resolved = absolute_tier_root(root)?;
            if path_contains_tab_newline(&resolved) {
                return Err(tier_error(format!(
                    "tier root {} contains a tab/newline (unsafe for the .tiers file)",
                    resolved.display()
                )));
            }
            tiers.insert(name.clone(), resolved);
            explicitly_configured.insert(name);
        }
        // Validate every non-hot root.
        let hot_canon = canonical_or_absolute(hot_root);
        let mut seen_roots: HashMap<PathBuf, String> = HashMap::new();
        let overlaps_hot =
            |c: &Path| c == hot_canon || is_within(c, &hot_canon) || is_within(&hot_canon, c);
        for (name, root) in tiers.iter().filter(|(n, _)| n.as_str() != HOT_TIER) {
            let canon = absolute_tier_root(root)?;
            if overlaps_hot(&canon) {
                return Err(tier_error(format!(
                    "tier {name:?} root {} overlaps the hot root {} (tiers must be disjoint trees)",
                    root.display(),
                    hot_root.display()
                )));
            }
            if let Some(other) = seen_roots.insert(canon.clone(), name.clone()) {
                return Err(tier_error(format!(
                    "tiers {other:?} and {name:?} share root {}",
                    root.display()
                )));
            }
            if !root.is_dir() {
                if explicitly_configured.contains(name) {
                    if let Some(parent) = root.parent() {
                        if !parent.as_os_str().is_empty() {
                            fs::create_dir_all(parent)?;
                        }
                    }
                    fs::create_dir_all(root)?;
                    // M2: re-check after creation (a symlink could have
                    // appeared / the resolved path could have changed).
                    let re = absolute_tier_root(root)?;
                    if re != canon || overlaps_hot(&re) {
                        return Err(tier_error(format!(
                            "tier {name:?} root {} changed or overlaps the hot root during \
                             creation (refusing symlinked/nested tier roots)",
                            root.display()
                        )));
                    }
                    if let Some(parent) = root.parent() {
                        if !parent.as_os_str().is_empty() {
                            crate::partition::sync_dir(parent).ok();
                        }
                    }
                    crate::partition::sync_dir(root).ok();
                } else {
                    return Err(tier_error(format!(
                        "tier {name:?} root {} is missing (recorded in {}); refusing to open: \
                         partitions placed in this tier would be invisible. Restore the \
                         directory or remove the tier from {} and move its partitions back first",
                        root.display(),
                        hot_root.join(TIERS_FILE).display(),
                        hot_root.join(TIERS_FILE).display()
                    )));
                }
            }
        }
        let locations = load_persisted_locations(hot_root);
        for (date, tier) in &locations {
            if !tiers.contains_key(tier) {
                return Err(tier_error(format!(
                    "partition {date} is placed in tier {tier:?} but that tier is not \
                     configured in {} (refusing to hide it); configure --tier {tier}=<root> \
                     or restore the tier configuration",
                    hot_root.join(TIERS_FILE).display()
                )));
            }
        }
        let policy = load_persisted_policy(hot_root);
        let registry = Arc::new(TierRegistry {
            hot_root: hot_root.to_path_buf(),
            tiers: std::sync::RwLock::new(tiers),
            locations: std::sync::RwLock::new(locations),
            epochs: std::sync::RwLock::new(HashMap::new()),
            write_state: Mutex::new(WriteState::default()),
            write_cv: Condvar::new(),
            pins: Mutex::new(HashMap::new()),
            pins_cv: Condvar::new(),
            policy: std::sync::RwLock::new(policy),
            flush_hooks: Mutex::new(Vec::new()),
            metrics: Mutex::new(TierMetrics::default()),
            last_error: Mutex::new(None),
            writable: AtomicBool::new(writable),
            mover_started: AtomicBool::new(false),
            move_seq: AtomicU64::new(0),
        });
        if writable {
            // Persist the merged non-hot configuration (rewrites the
            // file when CLI flags extended it; identical content is a
            // cheap no-op rewrite at open only when it changed).
            let merged: BTreeMap<String, PathBuf> = registry
                .tiers()
                .into_iter()
                .filter(|(n, _)| n != HOT_TIER)
                .collect();
            if !merged.is_empty() || hot_root.join(TIERS_FILE).exists() {
                registry.persist_tiers_file(&merged)?;
            }
        }
        Ok(registry)
    }

    fn persist_tiers_file(&self, tiers: &BTreeMap<String, PathBuf>) -> Result<()> {
        let mut body =
            String::from("# esuyo storage tiers (name<TAB>root); hot tier is the data dir\n");
        for (name, root) in tiers {
            body.push_str(&format!("{name}\t{}\n", root.display()));
        }
        atomic_write_file(&self.hot_root.join(TIERS_FILE), body.as_bytes())
    }

    /// Hot (data-dir) root.
    pub fn hot_root(&self) -> &Path {
        &self.hot_root
    }

    /// Whether moves may run (writer-mode open).
    pub fn is_writable(&self) -> bool {
        self.writable.load(Ordering::SeqCst)
    }

    /// All tiers, hot first-class in the map (`hot` -> data dir).
    pub fn tiers(&self) -> Vec<(String, PathBuf)> {
        self.tiers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .iter()
            .map(|(n, r)| (n.clone(), r.clone()))
            .collect()
    }

    /// Root of tier `name` (`hot` always resolves to the data dir).
    pub fn tier_root(&self, name: &str) -> Option<PathBuf> {
        let name = name.to_ascii_lowercase();
        self.tiers
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&name)
            .cloned()
    }

    /// Distinct tier roots (hot + configured) for discovery sweeps.
    pub fn all_roots(&self) -> Vec<PathBuf> {
        let mut roots: Vec<PathBuf> = self.tiers().into_iter().map(|(_, r)| r).collect();
        roots.sort();
        roots.dedup();
        roots
    }

    /// Live date -> tier placement snapshot.
    pub fn locations(&self) -> BTreeMap<Date, String> {
        self.locations
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Tier holding `date` right now (`hot` when unrecorded).
    pub fn tier_of(&self, date: Date) -> String {
        self.locations
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&date)
            .cloned()
            .unwrap_or_else(|| HOT_TIER.to_string())
    }

    /// Date-directory root for `date` in its current tier.
    pub fn date_root(&self, date: Date) -> PathBuf {
        let tier = self.tier_of(date);
        self.tier_root(&tier)
            .unwrap_or_else(|| self.hot_root.clone())
            .join(date.to_string())
    }

    /// Tier root (not the date dir) currently holding `date`.
    pub fn tier_root_of_date(&self, date: Date) -> PathBuf {
        self.tier_root(&self.tier_of(date))
            .unwrap_or_else(|| self.hot_root.clone())
    }

    /// Per-date location epoch (writer staleness check).
    pub fn epoch(&self, date: Date) -> u64 {
        self.epochs
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&date)
            .copied()
            .unwrap_or(0)
    }

    /// Register a live-table writer flush hook (pruned when dead).
    pub fn register_flush_hook(&self, hook: Arc<dyn FlushHook>) {
        crate::lock(&self.flush_hooks).push(hook);
    }

    fn run_flush_hooks(&self, date: Date) -> Result<()> {
        let mut hooks = crate::lock(&self.flush_hooks);
        hooks.retain(|h| h.alive());
        for hook in hooks.iter() {
            hook.flush_date(date)?;
        }
        Ok(())
    }

    /// Validate a target tier name (M13) and return its normalized
    /// form, or a clear unknown-tier error listing configured tiers.
    pub fn require_tier(&self, name: &str) -> Result<String> {
        let tier = normalize_tier_name(name).unwrap_or_else(|_| name.trim().to_ascii_lowercase());
        if self.tier_root(&tier).is_none() {
            return Err(tier_error(format!(
                "unknown tier {tier:?} (configured: {})",
                self.tiers()
                    .iter()
                    .map(|(n, _)| n.clone())
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        }
        Ok(tier)
    }

    /// The tier root currently holding `date`, failing closed with a
    /// clear `TierUnavailable` when the tier root is missing/unmounted.
    fn available_tier_root(&self, date: Date) -> Result<(String, PathBuf)> {
        let tier = self.tier_of(date);
        let Some(root) = self.tier_root(&tier) else {
            return Err(tier_unavailable(format!(
                "tier {tier:?} (holding partition {date}) is not configured"
            )));
        };
        if !root.is_dir() {
            return Err(tier_unavailable(format!(
                "tier {tier:?} root {} is missing or unavailable (partition {date})",
                root.display()
            )));
        }
        Ok((tier, root))
    }

    /// Atomically resolve `date`'s current tier directory and pin that
    /// exact (date, tier) location (M8). The location lock is held
    /// across selecting the path and incrementing the pin, so a
    /// concurrent move's location switch cannot slip between them.
    pub fn resolve_and_pin(self: &Arc<Self>, date: Date) -> Result<(PathBuf, TierPin)> {
        let locations = self
            .locations
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let tier = locations
            .get(&date)
            .cloned()
            .unwrap_or_else(|| HOT_TIER.to_string());
        let root = {
            let tiers = self
                .tiers
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            tiers.get(&tier).cloned().ok_or_else(|| {
                tier_unavailable(format!(
                    "tier {tier:?} (holding partition {date}) is not configured"
                ))
            })?
        };
        if !root.is_dir() {
            return Err(tier_unavailable(format!(
                "tier {tier:?} root {} is missing or unavailable (partition {date})",
                root.display()
            )));
        }
        let path = root.join(date.to_string());
        {
            let mut pins = crate::lock(&self.pins);
            *pins.entry((date, tier.clone())).or_insert(0) += 1;
        }
        drop(locations);
        Ok((
            path,
            TierPin {
                inner: Some(Arc::new(PinInner {
                    registry: Arc::clone(self),
                    date,
                    tier,
                })),
            },
        ))
    }

    /// Pin the current location of `date` for a reader. The returned
    /// guard (cloned into snapshot partitions) keeps the mover from
    /// deleting that copy until the last pin drops. (Kept for callers
    /// that only need the pin; `resolve_and_pin` is preferred.)
    pub fn pin_current(self: &Arc<Self>, date: Date) -> TierPin {
        match self.resolve_and_pin(date) {
            Ok((_, pin)) => pin,
            Err(_) => {
                let tier = self.tier_of(date);
                {
                    let mut pins = crate::lock(&self.pins);
                    *pins.entry((date, tier.clone())).or_insert(0) += 1;
                }
                TierPin {
                    inner: Some(Arc::new(PinInner {
                        registry: Arc::clone(self),
                        date,
                        tier,
                    })),
                }
            }
        }
    }

    /// An empty pin (no tiering / no registry).
    pub fn no_pin() -> TierPin {
        TierPin::none()
    }

    fn pin_count(&self, date: Date, tier: &str) -> usize {
        crate::lock(&self.pins)
            .get(&(date, tier.to_string()))
            .copied()
            .unwrap_or(0)
    }

    fn wait_pins_zero(&self, date: Date, tier: &str, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let mut pins = crate::lock(&self.pins);
        loop {
            if pins.get(&(date, tier.to_string())).copied().unwrap_or(0) == 0 {
                return true;
            }
            let now = Instant::now();
            if now >= deadline {
                return false;
            }
            let (guard, _) = self
                .pins_cv
                .wait_timeout(pins, deadline - now)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            pins = guard;
        }
    }

    /// Enter the per-date write fence (H1). Returns a guard that keeps
    /// the date's active-write count > 0 until dropped, so a MOVE of
    /// that date waits for this whole append to finish (and a writer
    /// blocks while a move is in flight). Fails closed if the date's
    /// tier root is missing.
    pub fn begin_write(self: &Arc<Self>, date: Date) -> Result<TierWriteGuard> {
        let mut st = crate::lock(&self.write_state);
        loop {
            if !st.moving.contains(&date) {
                // Check the live tier root before entering; a write
                // must never recreate a missing/unmounted tier root.
                let _ = self.available_tier_root(date)?;
                *st.active.entry(date).or_insert(0) += 1;
                return Ok(TierWriteGuard {
                    registry: Arc::clone(self),
                    date,
                });
            }
            st = self
                .write_cv
                .wait(st)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// Block until no move is in flight for `date` (append fence).
    pub fn wait_not_moving(&self, date: Date) {
        let mut st = crate::lock(&self.write_state);
        while st.moving.contains(&date) {
            st = self
                .write_cv
                .wait(st)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// Enter the snapshot fence (M9): waits until no move is in flight,
    /// then keeps new moves from starting until the guard drops.
    pub fn begin_snapshot(self: &Arc<Self>) -> SnapshotFenceGuard {
        let mut st = crate::lock(&self.write_state);
        while !st.moving.is_empty() {
            st = self
                .write_cv
                .wait(st)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        st.snapshots += 1;
        SnapshotFenceGuard {
            registry: Arc::clone(self),
        }
    }

    fn begin_move(&self, date: Date) -> Result<MoveGuard<'_>> {
        let mut st = crate::lock(&self.write_state);
        if !st.moving.insert(date) {
            return Err(tier_error(format!(
                "a move of partition {date} is already in progress; retry"
            )));
        }
        while st.active.get(&date).copied().unwrap_or(0) > 0 || st.snapshots > 0 {
            st = self
                .write_cv
                .wait(st)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
        drop(st);
        Ok(MoveGuard {
            registry: self,
            date,
            done: false,
        })
    }

    fn note_error(&self, e: &str) {
        let mut metrics = crate::lock(&self.metrics);
        metrics.moves_failed += 1;
        *crate::lock(&self.last_error) = Some(e.to_string());
    }

    fn persist_locations(&self, locations: &BTreeMap<Date, String>) -> Result<()> {
        let mut body = String::from("# esuyo partition tiers (<date><TAB><tier>)\n");
        for (date, tier) in locations {
            body.push_str(&format!("{date}\t{tier}\n"));
        }
        atomic_write_file(&self.hot_root.join(LOCATIONS_FILE), body.as_bytes())
    }

    /// Atomically switch the durable + in-memory placement of `date`.
    fn switch_location(&self, date: Date, tier: &str) -> Result<()> {
        {
            let mut locations = self
                .locations
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let previous = locations.insert(date, tier.to_string());
            // Durable first; on failure restore the PREVIOUS placement
            // (M7: never drop a prior warm/cold placement and fall back
            // to hot while disk may still record the old tier).
            let persisted = tier_fault_checkpoint(TIER_FAULT_PERSIST_LOCATIONS)
                .and_then(|_| self.persist_locations(&locations));
            if let Err(e) = persisted {
                match previous {
                    Some(prev) => {
                        locations.insert(date, prev);
                    }
                    None => {
                        locations.remove(&date);
                    }
                }
                return Err(e);
            }
        }
        let mut epochs = self
            .epochs
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *epochs.entry(date).or_insert(0) += 1;
        Ok(())
    }

    /// Forget all placements (snapshot install collapsed every
    /// partition onto the hot root): the in-memory map clears and the
    /// durable record is rewritten empty.
    pub fn collapse_to_hot(&self) {
        let had_locations = {
            let mut locations = self
                .locations
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let had = !locations.is_empty();
            locations.clear();
            had
        };
        {
            let mut epochs = self
                .epochs
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for v in epochs.values_mut() {
                *v += 1;
            }
        }
        // Persist the empty record only when placements (or an
        // existing record file) are being forgotten. A plain
        // non-tiered node installing a snapshot must not gain a
        // `.tier-locations` file its leader lacks — node file sets
        // stay byte-identical when tiering is unused.
        let file = self.hot_root.join(LOCATIONS_FILE);
        if had_locations || file.exists() {
            let empty = BTreeMap::new();
            let _ = self.persist_locations(&empty);
        }
    }

    fn write_journal(
        &self,
        journal: &Path,
        date: Date,
        from: &str,
        to: &str,
        staging_name: &str,
        phase: &str,
    ) -> Result<()> {
        let body = format!("v1\n{date}\n{from}\n{to}\n{staging_name}\n{phase}\n");
        atomic_write_file(journal, body.as_bytes())
    }

    fn remove_journal_file(&self, journal: &Path) -> Result<()> {
        remove_file_if_exists(journal)?;
        crate::partition::sync_dir_best_effort(&self.hot_root);
        Ok(())
    }

    /// Process one move journal (unique per move; body carries the
    /// authoritative date/from/to/staging/phase). `at_open` means no
    /// reader pins exist yet; otherwise a committed source still
    /// pinned by readers returns a clear retryable error and keeps the
    /// journal for the next settle/cleanup pass.
    fn process_journal(
        &self,
        path: &Path,
        fields: &JournalFields,
        at_open: bool,
        pin_wait: Duration,
    ) -> Result<()> {
        let date = fields.date;
        let Some(src_root) = self.tier_root(&fields.from) else {
            return Err(tier_error(format!(
                "tier move journal for {date} references unknown source tier {:?}; \
                 configure that tier and retry",
                fields.from
            )));
        };
        let Some(dst_root) = self.tier_root(&fields.to) else {
            return Err(tier_error(format!(
                "tier move journal for {date} references unknown target tier {:?}; \
                 configure that tier and retry",
                fields.to
            )));
        };
        let src_dir = src_root.join(date.to_string());
        let dst_dir = dst_root.join(date.to_string());
        let staging_root = dst_root.join(STAGING_DIR);
        let staging_dir = staging_root.join(&fields.staging);
        if fields.phase == "COMMIT" {
            // Roll forward: complete the target, switch (again,
            // idempotent), delete the source once unpinned.
            if !dst_dir.is_dir() {
                if staging_dir.is_dir() {
                    if !dst_root.is_dir() {
                        return Err(tier_unavailable(format!(
                            "tier {:?} root {} is missing or unavailable (recovering committed \
                             move of {date})",
                            fields.to,
                            dst_root.display()
                        )));
                    }
                    fs::rename(&staging_dir, &dst_dir)?;
                    crate::partition::sync_dir(&dst_root)?;
                } else {
                    return Err(tier_error(format!(
                        "committed tier move of {date} to {:?} lost its target copy \
                         (neither {} nor staging {} exists); manual repair required \
                         (source copy still at {} if present)",
                        fields.to,
                        dst_dir.display(),
                        staging_dir.display(),
                        src_dir.display()
                    )));
                }
            }
            self.switch_location(date, &fields.to)?;
            if src_root != dst_root && src_dir.exists() {
                if !at_open && self.pin_count(date, &fields.from) > 0 {
                    let drained =
                        !pin_wait.is_zero() && self.wait_pins_zero(date, &fields.from, pin_wait);
                    if !drained && self.pin_count(date, &fields.from) > 0 {
                        return Err(tier_error(format!(
                            "committed tier move of {date} from {:?} still has readers pinning \
                             the old copy at {}; retry after they finish",
                            fields.from,
                            src_dir.display()
                        )));
                    }
                }
                remove_dir_all_if_exists(&src_dir)?;
                crate::partition::sync_dir(&src_root)?;
            }
            let _ = fs::remove_dir(&staging_root);
            self.remove_journal_file(path)?;
        } else {
            // No COMMIT: roll back. The source was never switched
            // away, so it stays live; drop staging and any target
            // copy this move created.
            if staging_dir.exists() {
                remove_dir_all_if_exists(&staging_dir)?;
                crate::partition::sync_dir_best_effort(&staging_root);
            }
            let _ = fs::remove_dir(&staging_root);
            if self.tier_of(date) == fields.from && dst_dir.exists() && src_root != dst_root {
                remove_dir_all_if_exists(&dst_dir)?;
                crate::partition::sync_dir(&dst_root)?;
            }
            self.remove_journal_file(path)?;
        }
        Ok(())
    }

    /// Settle any existing move journal for `date` before starting a
    /// new move (M6: per-date serialization; never overwrite a prior
    /// move's journal / lose a pending-delete source).
    fn settle_journals_for_date(&self, date: Date, pin_wait: Duration) -> Result<()> {
        let Ok(rd) = fs::read_dir(&self.hot_root) else {
            return Ok(());
        };
        let mut paths: Vec<PathBuf> = rd
            .flatten()
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                (name.starts_with(".tier-move-") && name.ends_with(".journal")).then(|| e.path())
            })
            .collect();
        paths.sort();
        for path in paths {
            if !path.exists() {
                continue;
            }
            let fields = parse_journal_file(&path)?;
            if fields.date == date {
                self.process_journal(&path, &fields, false, pin_wait)?;
            }
        }
        Ok(())
    }

    /// Recover interrupted moves at open (writer mode only — at open
    /// no reader pins exist yet, so roll-forward may delete at once).
    pub fn recover_moves(self: &Arc<Self>) -> Result<()> {
        let mut entries: Vec<(PathBuf, JournalFields)> = Vec::new();
        if let Ok(rd) = fs::read_dir(&self.hot_root) {
            for entry in rd.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                if name.starts_with(".tier-move-") && name.ends_with(".journal") {
                    let path = entry.path();
                    let fields = parse_journal_file(&path)?;
                    entries.push((path, fields));
                }
            }
        }
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        for (path, fields) in entries {
            if !path.exists() {
                continue;
            }
            self.process_journal(&path, &fields, true, Duration::ZERO)?;
        }
        // Orphan staging sweep: with no live mover at open, every
        // remaining staging tree is garbage from a torn move.
        for (_, root) in self.tiers() {
            let staging_root = root.join(STAGING_DIR);
            if let Ok(rd) = fs::read_dir(&staging_root) {
                for entry in rd.flatten() {
                    let p = entry.path();
                    if p.is_dir() {
                        let _ = fs::remove_dir_all(&p);
                    } else {
                        let _ = fs::remove_file(&p);
                    }
                }
                let _ = fs::remove_dir(&staging_root);
                crate::partition::sync_dir_best_effort(&root);
            }
        }
        Ok(())
    }

    /// Move one date's whole tree to `target_tier` (see the module
    /// docs for the two-phase protocol). Node-local: never logged.
    pub fn move_date(
        self: &Arc<Self>,
        date: Date,
        target: &str,
        opts: MoveOptions,
    ) -> Result<MoveOutcome> {
        let target = target.to_ascii_lowercase();
        if !self.is_writable() {
            return Err(Error::ReadOnly(
                "tier moves are refused on a read-only database open".to_string(),
            ));
        }
        if is_schema_stamp_date(date) {
            return Err(tier_error(
                "1970.01.01 is the internal schema-stamp sentinel, not a partition; \
                 refusing to move it",
            ));
        }
        let target = self.require_tier(&target)?;
        // Serialize per date: the fence keeps writers out, waits for
        // in-flight appends/snapshots, and prevents two movers of the
        // same date from clobbering each other's journal (M6/H1).
        let mut fence = self.begin_move(date)?;
        let outcome = self.move_date_fenced(date, &target, opts);
        match outcome {
            Ok(outcome) => {
                fence.release();
                Ok(outcome)
            }
            Err(e) => {
                fence.release();
                if !is_injected_fault(&e) {
                    self.note_error(&e.to_string());
                }
                Err(e)
            }
        }
    }

    fn move_date_fenced(
        self: &Arc<Self>,
        date: Date,
        target: &str,
        opts: MoveOptions,
    ) -> Result<MoveOutcome> {
        // Settle any previous move journal for this date first (M6):
        // roll a committed move forward (removing its pending source
        // if unpinned), or roll a torn BEGIN back.
        self.settle_journals_for_date(date, opts.pin_wait)?;
        let Some(dst_root) = self.tier_root(target) else {
            return Err(tier_error(format!("unknown tier {target:?}")));
        };
        let src_tier = self.tier_of(date);
        if src_tier == target {
            return Ok(MoveOutcome {
                already_there: true,
                bytes_copied: 0,
                source_pending_delete: false,
            });
        }
        let Some(src_root) = self.tier_root(&src_tier) else {
            return Err(tier_unavailable(format!(
                "tier {src_tier:?} root is not configured (partition {date})"
            )));
        };
        // H4: a missing/unmounted target root is a hard error — never
        // recreate it (or copy data under the underlying mountpoint).
        if !dst_root.is_dir() {
            return Err(tier_unavailable(format!(
                "tier {target:?} root {} is missing or unavailable; refusing to move {date}",
                dst_root.display()
            )));
        }
        if !src_root.is_dir() {
            return Err(tier_unavailable(format!(
                "tier {src_tier:?} root {} is missing or unavailable (partition {date})",
                src_root.display()
            )));
        }
        let src_dir = src_root.join(date.to_string());
        let dst_dir = dst_root.join(date.to_string());
        if !src_dir.is_dir() {
            return Err(tier_error(format!(
                "partition {date} has no directory in tier {src_tier:?} ({})",
                src_dir.display()
            )));
        }
        if dst_dir.exists() {
            // A journalled pending-delete copy was settled above; any
            // leftover destination is not ours to overwrite.
            return Err(tier_error(format!(
                "destination {} already exists; refusing to overwrite (move failed/retryable)",
                dst_dir.display()
            )));
        }
        let total_bytes = dir_bytes(&src_dir);
        // Per-tier disk-full guard, BEFORE any journal or copy: the
        // target filesystem must hold the full copy (plus margin).
        let needed = total_bytes.saturating_add(1024 * 1024);
        let free = free_bytes(&dst_root)?;
        if free < needed {
            let e = storage_full(format!(
                "tier {target:?} at {} has {free} bytes free; moving partition {date} \
                 needs {needed} bytes ({} to copy + margin)",
                dst_root.display(),
                total_bytes
            ));
            self.note_error(&e.to_string());
            return Err(e);
        }
        self.move_date_inner(date, &src_tier, target, &src_root, &dst_root, opts)
    }

    #[allow(clippy::too_many_arguments)]
    fn move_date_inner(
        self: &Arc<Self>,
        date: Date,
        src_tier: &str,
        target: &str,
        src_root: &Path,
        dst_root: &Path,
        opts: MoveOptions,
    ) -> Result<MoveOutcome> {
        let src_dir = src_root.join(date.to_string());
        let dst_dir = dst_root.join(date.to_string());
        // Fence writers first, then sync+drop cached writers so every
        // acknowledged append is in the files we are about to copy.
        self.run_flush_hooks(date)?;
        let seq = self.move_seq.fetch_add(1, Ordering::SeqCst);
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);
        let staging_name = format!("{date}-{}-{now_ms}-{seq}", std::process::id());
        let journal_path = self
            .hot_root
            .join(format!(".tier-move-{staging_name}.journal"));
        let staging_root = dst_root.join(STAGING_DIR);
        let staging_dir = staging_root.join(&staging_name);
        let mut published = false;
        let mut committed = false;
        let inner = (|| -> Result<(u64, bool)> {
            self.write_journal(
                &journal_path,
                date,
                src_tier,
                target,
                &staging_name,
                "BEGIN",
            )?;
            tier_fault_checkpoint(TIER_FAULT_AFTER_BEGIN)?;
            let copied = copy_tree_rate_limited(&src_dir, &staging_dir, opts.rate_bytes_per_sec)?;
            tier_fault_checkpoint(TIER_FAULT_AFTER_COPY)?;
            // Publish the copy inside the target tier (same-filesystem
            // rename), then fsync the tier root's directory.
            fs::rename(&staging_dir, &dst_dir)?;
            published = true;
            crate::partition::sync_dir(&staging_root).ok();
            let _ = fs::remove_dir(&staging_root);
            crate::partition::sync_dir(dst_root)?;
            tier_fault_checkpoint(TIER_FAULT_AFTER_DST_RENAME)?;
            // COMMIT point.
            self.write_journal(
                &journal_path,
                date,
                src_tier,
                target,
                &staging_name,
                "COMMIT",
            )?;
            committed = true;
            tier_fault_checkpoint(TIER_FAULT_AFTER_COMMIT)?;
            // Atomic location switch (durable record first, then memory).
            self.switch_location(date, target)?;
            tier_fault_checkpoint(TIER_FAULT_AFTER_SWITCH)?;
            // Delete the source once readers pinning it have drained.
            let mut pending = false;
            if src_root != dst_root {
                if self.wait_pins_zero(date, src_tier, opts.pin_wait)
                    && self.pin_count(date, src_tier) == 0
                {
                    if src_dir.exists() {
                        remove_dir_all_if_exists(&src_dir)?;
                        crate::partition::sync_dir(src_root)?;
                    }
                    tier_fault_checkpoint(TIER_FAULT_AFTER_SRC_DELETE)?;
                    let _ = fs::remove_dir(src_root.join(STAGING_DIR));
                } else {
                    pending = true;
                }
            }
            if !pending {
                self.remove_journal_file(&journal_path)?;
            }
            Ok((copied, pending))
        })();
        let (copied, pending) = match inner {
            Ok(v) => v,
            Err(e) => {
                // M5: a real (non-crash-injected) failure before COMMIT
                // removes its partial staging, target copy and journal
                // synchronously so a retry starts clean. Injected faults
                // deliberately leave the crash state for recovery tests.
                if !committed && !is_injected_fault(&e) {
                    if staging_dir.exists() {
                        let _ = remove_dir_all_if_exists(&staging_dir);
                        let _ = fs::remove_dir(&staging_root);
                    }
                    if published {
                        let _ = remove_dir_all_if_exists(&dst_dir);
                        crate::partition::sync_dir_best_effort(dst_root);
                    }
                    let _ = remove_file_if_exists(&journal_path);
                    crate::partition::sync_dir_best_effort(&self.hot_root);
                }
                return Err(e);
            }
        };
        {
            let mut metrics = crate::lock(&self.metrics);
            metrics.moves_completed += 1;
            metrics.bytes_moved = metrics.bytes_moved.saturating_add(copied);
        }
        Ok(MoveOutcome {
            already_there: false,
            bytes_copied: copied,
            source_pending_delete: pending,
        })
    }

    /// Complete a deferred source deletion when the last reader pin
    /// on the superseded copy drains: delete the stale tree and its
    /// COMMIT journal. Best-effort (drop context): failures leave the
    /// journal for recovery / the next cleanup to settle.
    fn try_complete_pending_delete(&self, date: Date, from_tier: &str) {
        if !self.is_writable() || self.tier_of(date) == from_tier {
            return;
        }
        if self.pin_count(date, from_tier) != 0 {
            return;
        }
        let live_to = self.tier_of(date);
        let Ok(rd) = fs::read_dir(&self.hot_root) else {
            return;
        };
        for entry in rd.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if !(name.starts_with(".tier-move-") && name.ends_with(".journal")) {
                continue;
            }
            let path = entry.path();
            let Ok(fields) = parse_journal_file(&path) else {
                continue;
            };
            if fields.date != date
                || fields.phase != "COMMIT"
                || fields.from != from_tier
                || fields.to != live_to
            {
                continue;
            }
            let Some(src_root) = self.tier_root(from_tier) else {
                continue;
            };
            let src_dir = src_root.join(date.to_string());
            if src_dir.exists() && remove_dir_all_if_exists(&src_dir).is_err() {
                continue;
            }
            crate::partition::sync_dir_best_effort(&src_root);
            let _ = self.remove_journal_file(&path);
        }
    }

    /// Delete a source copy left pending by an earlier move whose
    /// readers have since drained (no-op when pins remain). M6/M14:
    /// journal-verified — only removes a source copy named by a
    /// matching COMMIT journal (never an operator-placed copy).
    pub fn cleanup_pending_source(&self, date: Date) -> Result<bool> {
        if !self.is_writable() {
            return Ok(false);
        }
        let live = self.tier_of(date);
        let mut removed = false;
        let Ok(rd) = fs::read_dir(&self.hot_root) else {
            return Ok(false);
        };
        let mut paths: Vec<PathBuf> = rd
            .flatten()
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                (name.starts_with(".tier-move-") && name.ends_with(".journal")).then(|| e.path())
            })
            .collect();
        paths.sort();
        for path in paths {
            if !path.exists() {
                continue;
            }
            let Ok(fields) = parse_journal_file(&path) else {
                continue;
            };
            if fields.date != date || fields.phase != "COMMIT" || fields.to != live {
                continue;
            }
            if fields.from == live {
                continue;
            }
            if self.pin_count(date, &fields.from) != 0 {
                continue;
            }
            if let Some(src_root) = self.tier_root(&fields.from) {
                let dir = src_root.join(date.to_string());
                if dir.is_dir() {
                    remove_dir_all_if_exists(&dir)?;
                    crate::partition::sync_dir(&src_root)?;
                    removed = true;
                }
            }
            self.remove_journal_file(&path)?;
        }
        Ok(removed)
    }

    /// All live partitions (one entry per date known to the map or
    /// found on disk in a tier root), with per-date byte sizes.
    pub fn list_partitions(&self) -> Vec<TierPartitionInfo> {
        let mut dates: BTreeSet<Date> = self
            .locations()
            .keys()
            .copied()
            .filter(|d| !is_schema_stamp_date(*d))
            .collect();
        for root in self.all_roots() {
            if let Ok(rd) = fs::read_dir(&root) {
                for entry in rd.flatten() {
                    if entry.path().is_dir() {
                        if let Ok(date) = Date::parse(&entry.file_name().to_string_lossy()) {
                            if !is_schema_stamp_date(date) {
                                dates.insert(date);
                            }
                        }
                    }
                }
            }
        }
        let mut out = Vec::new();
        for date in dates {
            let tier = self.tier_of(date);
            let root = self
                .tier_root(&tier)
                .unwrap_or_else(|| self.hot_root.clone());
            let dir = root.join(date.to_string());
            // A mapped date whose live dir vanished (missing tier
            // media) still lists — with 0 bytes — so the damage is
            // visible instead of the partition silently disappearing.
            let mut tables = Vec::new();
            if let Ok(rd) = fs::read_dir(&dir) {
                for entry in rd.flatten() {
                    if entry.path().is_dir() && entry.path().join(".schema").exists() {
                        tables.push(entry.file_name().to_string_lossy().into_owned());
                    }
                }
            }
            tables.sort();
            out.push(TierPartitionInfo {
                date,
                tier,
                bytes: dir_bytes(&dir),
                tables,
            });
        }
        out
    }

    /// Metrics/introspection snapshot.
    pub fn stats(&self) -> TierStats {
        let partitions = self.list_partitions();
        let mut by_tier: BTreeMap<String, u64> = BTreeMap::new();
        for p in &partitions {
            let slot = by_tier.entry(p.tier.clone()).or_insert(0);
            *slot = slot.saturating_add(p.bytes);
        }
        let metrics = *crate::lock(&self.metrics);
        TierStats {
            tiers: self
                .tiers()
                .into_iter()
                .map(|(n, r)| {
                    let free = free_bytes(&r).unwrap_or(0);
                    (n, r, free)
                })
                .collect(),
            bytes_by_tier: by_tier.into_iter().collect(),
            moves_completed: metrics.moves_completed,
            moves_failed: metrics.moves_failed,
            bytes_moved: metrics.bytes_moved,
            moves_in_flight: crate::lock(&self.write_state).moving.len(),
            last_error: crate::lock(&self.last_error).clone(),
        }
    }

    /// The configured policy ((tier, max_age_days), ascending days).
    pub fn policy(&self) -> Vec<(String, u64)> {
        self.policy
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// Install a tier policy: each (tier, days) sends partitions older
    /// than `days` (strictly: date < today - days) to that tier.
    /// Validated (tiers exist, days strictly ascending, never `hot`),
    /// persisted, and the background mover is started.
    pub fn set_policy(&self, policy: Vec<(String, u64)>) -> Result<()> {
        if !self.is_writable() {
            return Err(Error::ReadOnly(
                "tier policy is refused on a read-only database open".to_string(),
            ));
        }
        let mut normalized: Vec<(String, u64)> = Vec::new();
        for (tier, days) in policy {
            let tier = normalize_tier_name(&tier)?;
            if tier == HOT_TIER {
                return Err(tier_error(
                    "tier policy cannot target the hot tier (it is the default placement)",
                ));
            }
            if self.tier_root(&tier).is_none() {
                return Err(tier_error(format!("unknown tier {tier:?} in tier policy")));
            }
            if normalized.iter().any(|(t, _)| *t == tier) {
                return Err(tier_error(format!(
                    "tier {tier:?} appears twice in tier policy"
                )));
            }
            normalized.push((tier, days));
        }
        normalized.sort_by_key(|(_, d)| *d);
        for w in normalized.windows(2) {
            if w[0].1 >= w[1].1 {
                return Err(tier_error(
                    "tier policy ages must be strictly ascending per tier",
                ));
            }
        }
        {
            let mut body = String::from("# esuyo tier policy (<tier><TAB><max_age_days>)\n");
            for (tier, days) in &normalized {
                body.push_str(&format!("{tier}\t{days}\n"));
            }
            atomic_write_file(&self.hot_root.join(POLICY_FILE), body.as_bytes())?;
        }
        *self
            .policy
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = normalized;
        Ok(())
    }

    /// Start the background policy mover thread (once). It scans every
    /// `scan_secs`, moving partitions that aged into a colder tier at
    /// the registry's configured rate, yielding to INSERTs (the copy
    /// loop checks `inserts_active` and the append fence never blocks
    /// dates other than the one moving).
    pub fn ensure_mover_started(self: &Arc<Self>, scan_secs: u64, rate: u64) {
        if self
            .mover_started
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }
        let registry = Arc::clone(self);
        std::thread::Builder::new()
            .name("esuyo-tier-mover".to_string())
            .spawn(move || loop {
                std::thread::sleep(Duration::from_secs(scan_secs.max(1)));
                if registry.policy().is_empty() {
                    continue;
                }
                let _ = registry.run_policy_pass(today_date(), rate);
            })
            .ok();
    }

    /// One policy sweep against reference date `today`: every known
    /// partition older than a tier's threshold (and not already in a
    /// tier at least as cold) moves to the coldest applicable tier.
    /// Returns the number of partitions moved. Errors per partition
    /// are recorded in metrics and never abort the sweep.
    pub fn run_policy_pass(
        self: &Arc<Self>,
        today: Date,
        rate_bytes_per_sec: u64,
    ) -> Result<usize> {
        let policy = self.policy();
        if policy.is_empty() || !self.is_writable() {
            return Ok(0);
        }
        let today_days = date_to_days(today);
        // Coldness order: index in tiers map is alphabetical, so use
        // policy order (ascending age = ascending coldness) + hot=0.
        let coldness = |tier: &str| -> usize {
            if tier == HOT_TIER {
                0
            } else {
                policy
                    .iter()
                    .position(|(t, _)| t == tier)
                    .map(|i| i + 1)
                    .unwrap_or(0)
            }
        };
        let mut moved = 0usize;
        for info in self.list_partitions() {
            if is_schema_stamp_date(info.date) {
                continue;
            }
            let age = today_days - date_to_days(info.date);
            if age < 0 {
                continue;
            }
            let mut desired: Option<&str> = None;
            for (tier, days) in &policy {
                if (age as u64) > *days {
                    desired = Some(tier.as_str());
                }
            }
            let Some(desired) = desired else { continue };
            if coldness(desired) <= coldness(&info.tier) {
                continue;
            }
            let opts = MoveOptions {
                rate_bytes_per_sec,
                pin_wait: Duration::from_secs(10),
            };
            match self.move_date(info.date, desired, opts) {
                Ok(_) => moved += 1,
                Err(e) => {
                    eprintln!(
                        "warning: tier policy move of {} to {desired} failed: {e}",
                        info.date
                    );
                }
            }
        }
        Ok(moved)
    }
}

/// Guard returned by [`TierRegistry::begin_write`]: keeps the date's
/// active-write count non-zero until the append completes.
pub struct TierWriteGuard {
    registry: Arc<TierRegistry>,
    date: Date,
}

impl Drop for TierWriteGuard {
    fn drop(&mut self) {
        let mut st = crate::lock(&self.registry.write_state);
        if let Some(n) = st.active.get_mut(&self.date) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                st.active.remove(&self.date);
            }
        }
        drop(st);
        self.registry.write_cv.notify_all();
    }
}

/// Guard returned by [`TierRegistry::begin_snapshot`]: blocks new
/// moves until the snapshot/backup walk finishes (M9).
pub struct SnapshotFenceGuard {
    registry: Arc<TierRegistry>,
}

impl Drop for SnapshotFenceGuard {
    fn drop(&mut self) {
        let mut st = crate::lock(&self.registry.write_state);
        st.snapshots = st.snapshots.saturating_sub(1);
        drop(st);
        self.registry.write_cv.notify_all();
    }
}

struct MoveGuard<'a> {
    registry: &'a TierRegistry,
    date: Date,
    done: bool,
}

impl<'a> MoveGuard<'a> {
    fn release(&mut self) {
        if !self.done {
            let mut st = crate::lock(&self.registry.write_state);
            st.moving.remove(&self.date);
            drop(st);
            self.registry.write_cv.notify_all();
        }
        self.done = true;
    }
}

impl Drop for MoveGuard<'_> {
    fn drop(&mut self) {
        self.release();
    }
}

fn path_contains_tab_newline(path: &Path) -> bool {
    let s = path.to_string_lossy();
    s.contains('\t') || s.contains('\n') || s.contains('\r')
}

/// Copy a directory tree file-by-file (never rename across devices),
/// fsyncing every file and the directories bottom-up. Rate limiting:
/// with `rate > 0`, sleeps so the average throughput stays near the
/// cap; always yields while INSERT streams are active (owner rule:
/// inserts take priority over the mover).
fn copy_tree_rate_limited(src: &Path, dst: &Path, rate: u64) -> Result<u64> {
    let mut dirs: Vec<PathBuf> = Vec::new();
    fs::create_dir_all(dst)?;
    // M3: preserve the source date-directory (and every nested
    // directory/file) permission bits instead of widening them under
    // the process umask.
    if let Ok(src_meta) = fs::symlink_metadata(src) {
        fs::set_permissions(dst, src_meta.permissions())?;
    }
    dirs.push(dst.to_path_buf());
    let mut total: u64 = 0;
    let started = Instant::now();
    let mut stack: Vec<(PathBuf, PathBuf)> = vec![(src.to_path_buf(), dst.to_path_buf())];
    while let Some((sdir, ddir)) = stack.pop() {
        let mut entries: Vec<PathBuf> = Vec::new();
        for entry in fs::read_dir(&sdir)? {
            entries.push(entry?.path());
        }
        entries.sort();
        for sp in entries {
            let name = sp.file_name().ok_or_else(|| {
                Error::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("bad path {}", sp.display()),
                ))
            })?;
            let dp = ddir.join(name);
            let meta = fs::symlink_metadata(&sp)?;
            if meta.is_dir() {
                fs::create_dir_all(&dp)?;
                fs::set_permissions(&dp, meta.permissions())?;
                dirs.push(dp.clone());
                stack.push((sp, dp));
            } else if meta.is_file() {
                let mut input = File::open(&sp)?;
                let mut output = OpenOptions::new()
                    .create(true)
                    .write(true)
                    .truncate(true)
                    .open(&dp)?;
                output.set_permissions(meta.permissions())?;
                let mut buf = [0u8; 256 * 1024];
                loop {
                    let n = input.read(&mut buf)?;
                    if n == 0 {
                        break;
                    }
                    output.write_all(&buf[..n])?;
                    total = total.saturating_add(n as u64);
                    // M14: always yield to active INSERT streams, even
                    // when a rate cap is configured.
                    if crate::delete_sched::inserts_active() {
                        std::thread::yield_now();
                    }
                    if rate > 0 {
                        let expected = Duration::from_secs_f64(total as f64 / rate as f64);
                        let elapsed = started.elapsed();
                        if expected > elapsed {
                            let sleep_for = expected - elapsed;
                            // Cap individual sleeps so a tiny rate on a
                            // huge first chunk still stays responsive
                            // to cancellation-less shutdown paths.
                            std::thread::sleep(sleep_for.min(Duration::from_millis(200)));
                        }
                    }
                }
                output.sync_all()?;
                tier_fault_checkpoint(TIER_FAULT_MID_COPY)?;
                tier_fault_checkpoint(TIER_FAULT_MID_COPY_REAL)?;
            } else {
                return Err(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!(
                        "unsupported special file {} in tier move source",
                        sp.display()
                    ),
                )));
            }
        }
    }
    // Directory fsyncs bottom-up (children before parents).
    for dir in dirs.iter().rev() {
        crate::partition::sync_dir(dir)?;
    }
    Ok(total)
}

/// Today's UTC date (for policy age computation).
pub fn today_date() -> Date {
    let days = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| (d.as_secs() / 86_400) as i64)
        .unwrap_or(0);
    let (y, m, d) = crate::sql::value::civil_from_days(days);
    Date::new(y as u16, m as u8, d as u8).unwrap_or(Date::new(1970, 1, 1).expect("epoch"))
}

/// Today's date in the current session time zone (M14: policy cutoffs
/// follow `SET timezone` instead of always using UTC).
pub fn today_date_local() -> Date {
    let zone = crate::sql::tz::current_zone();
    let wall_ns = zone.utc_to_wall(crate::sql::value::now_ns());
    let days = wall_ns.div_euclid(86_400_000_000_000);
    let (y, m, d) = crate::sql::value::civil_from_days(days);
    Date::new(y as u16, m as u8, d as u8).unwrap_or(Date::new(1970, 1, 1).expect("epoch"))
}

/// Day number (days since 1970-01-01) of `date` for age arithmetic.
pub fn date_to_days(date: Date) -> i64 {
    crate::sql::value::days_from_civil(date.year() as i64, date.month() as i64, date.day() as i64)
}

/// `date - days` (calendar arithmetic via day numbers).
pub fn date_minus_days(date: Date, days: i64) -> Date {
    let target = date_to_days(date) - days;
    let (y, m, d) = crate::sql::value::civil_from_days(target);
    Date::new(y as u16, m as u8, d as u8).unwrap_or(Date::new(1970, 1, 1).expect("epoch"))
}

// ---------------------------------------------------------------------
// SQL surface parsing (executed by the engine-level interceptor).

/// A parsed tiering statement (see `docs/USER-GUIDE.md` tiering section).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TierStatement {
    /// `MOVE PARTITION '<date>' TO TIER <name>`
    MovePartition { date: Date, tier: String },
    /// `MOVE PARTITIONS OLDER THAN INTERVAL '<n> days' TO TIER <name> [TABLE t]`
    MoveOlderThan {
        days: u64,
        tier: String,
        table: Option<String>,
    },
    /// `SET TIER POLICY <tier> AFTER '<n> days' [, ...]`
    SetPolicy(Vec<(String, u64)>),
    /// `SHOW TIERS`
    ShowTiers,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Tok {
    Word(String),
    Str(String),
    Comma,
}

fn tokenize_tier_sql(sql: &str) -> Option<Vec<Tok>> {
    let bytes = sql.as_bytes();
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b == b';' {
            // Only a trailing semicolon is accepted (one statement).
            if sql[i..].trim() == ";" {
                break;
            }
            return None;
        }
        if b == b',' {
            out.push(Tok::Comma);
            i += 1;
            continue;
        }
        if b == b'\'' {
            let mut s = String::new();
            i += 1;
            loop {
                if i >= bytes.len() {
                    return None;
                }
                if bytes[i] == b'\'' {
                    if bytes.get(i + 1) == Some(&b'\'') {
                        s.push('\'');
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                // Push the full UTF-8 char.
                let ch_len = utf8_len(bytes[i]);
                s.push_str(&sql[i..i + ch_len]);
                i += ch_len;
            }
            out.push(Tok::Str(s));
            continue;
        }
        if b == b'"' {
            // Quoted identifier: keep contents as a word.
            let start = i + 1;
            let mut j = start;
            while j < bytes.len() && bytes[j] != b'"' {
                j += 1;
            }
            if j >= bytes.len() {
                return None;
            }
            out.push(Tok::Word(sql[start..j].to_string()));
            i = j + 1;
            continue;
        }
        let start = i;
        while i < bytes.len()
            && !bytes[i].is_ascii_whitespace()
            && bytes[i] != b';'
            && bytes[i] != b','
            && bytes[i] != b'\''
            && bytes[i] != b'"'
        {
            i += 1;
        }
        out.push(Tok::Word(sql[start..i].to_string()));
    }
    Some(out)
}

fn utf8_len(first: u8) -> usize {
    if first < 0x80 {
        1
    } else if first >> 5 == 0b110 {
        2
    } else if first >> 4 == 0b1110 {
        3
    } else {
        4
    }
}

fn tok_is(tok: &Tok, kw: &str) -> bool {
    matches!(tok, Tok::Word(w) if w.eq_ignore_ascii_case(kw))
}

fn tok_word(tok: &Tok) -> Option<&str> {
    match tok {
        Tok::Word(w) => Some(w),
        _ => None,
    }
}

/// Parse an age spec: `'30 days'`, `'1 day'`, `30`, `30 days`,
/// `INTERVAL '30 days'`. Returns whole days.
fn parse_age(toks: &[Tok], pos: &mut usize) -> Option<u64> {
    if *pos < toks.len() && tok_is(&toks[*pos], "interval") {
        *pos += 1;
    }
    let first = toks.get(*pos)?;
    let number: u64 = match first {
        Tok::Str(s) | Tok::Word(s) => {
            let s = s.trim();
            // "<n> day(s)" inside a quoted string, or a bare number.
            let mut parts = s.split_whitespace();
            let n: u64 = parts.next()?.parse().ok()?;
            match parts.next() {
                None => n,
                Some(unit) => {
                    let unit = unit.to_ascii_lowercase();
                    if unit.starts_with("day") {
                        n
                    } else if unit.starts_with("week") {
                        n.checked_mul(7)?
                    } else if unit.starts_with("month") {
                        n.checked_mul(30)?
                    } else if unit.starts_with("year") {
                        n.checked_mul(365)?
                    } else {
                        return None;
                    }
                }
            }
        }
        Tok::Comma => return None,
    };
    *pos += 1;
    // Bare-number form may carry a separate unit word.
    if let Tok::Str(_) = first {
        return Some(number);
    }
    if let Some(unit) = toks.get(*pos).and_then(tok_word) {
        let unit = unit.to_ascii_lowercase();
        if unit.starts_with("day") {
            *pos += 1;
            return Some(number);
        }
        if unit.starts_with("week") {
            *pos += 1;
            return number.checked_mul(7);
        }
        if unit.starts_with("month") {
            *pos += 1;
            return number.checked_mul(30);
        }
        if unit.starts_with("year") {
            *pos += 1;
            return number.checked_mul(365);
        }
    }
    Some(number)
}

/// Parse a tiering statement, or `None` when `sql` is not one (the
/// engine then runs its normal path). Malformed tiering-shaped input
/// (starts with MOVE/SHOW TIERS/SET TIER) is `Some(Err(..))`.
pub fn parse_tier_statement(sql: &str) -> Option<Result<TierStatement>> {
    let trimmed = sql.trim();
    let lower = trimmed.to_ascii_lowercase();
    let tier_shaped = lower.starts_with("move partition")
        || lower.starts_with("show tiers")
        || lower.starts_with("set tier");
    let toks = match tokenize_tier_sql(trimmed) {
        Some(t) => t,
        None => {
            return if tier_shaped {
                Some(Err(Error::Parse("malformed tiering statement".to_string())))
            } else {
                None
            }
        }
    };
    if toks.is_empty() {
        return None;
    }
    let err = |m: &str| Some(Err(Error::Parse(m.to_string())));
    // SHOW TIERS
    if tok_is(&toks[0], "show") {
        if toks.len() == 2 && tok_is(&toks[1], "tiers") {
            return Some(Ok(TierStatement::ShowTiers));
        }
        return None; // other SHOW forms belong to the normal path
    }
    // MOVE PARTITION '<date>' TO TIER <name>
    if tok_is(&toks[0], "move") && toks.get(1).is_some_and(|t| tok_is(t, "partition")) {
        if toks.len() == 6
            && tok_is(&toks[3], "to")
            && tok_is(&toks[4], "tier")
            && matches!(&toks[5], Tok::Word(_))
        {
            let date_s = match &toks[2] {
                Tok::Str(s) | Tok::Word(s) => s.clone(),
                Tok::Comma => return err("MOVE PARTITION expects a quoted date"),
            };
            // Accept both the directory spelling (YYYY.MM.DD) and the
            // SQL date spelling (YYYY-MM-DD) users write everywhere else.
            let normalized = date_s.trim().replace('-', ".");
            let date = match Date::parse(&normalized) {
                Ok(d) => d,
                Err(e) => return Some(Err(e)),
            };
            let tier = tok_word(&toks[5]).expect("word").to_ascii_lowercase();
            return Some(Ok(TierStatement::MovePartition { date, tier }));
        }
        return err("expected MOVE PARTITION '<YYYY.MM.DD>' TO TIER <name>");
    }
    // MOVE PARTITIONS OLDER THAN <age> TO TIER <name> [TABLE <t>]
    if tok_is(&toks[0], "move") && toks.get(1).is_some_and(|t| tok_is(t, "partitions")) {
        if toks.len() < 4 || !tok_is(&toks[2], "older") || !tok_is(&toks[3], "than") {
            return err("expected MOVE PARTITIONS OLDER THAN <age> TO TIER <name>");
        }
        let mut pos = 4usize;
        let Some(days) = parse_age(&toks, &mut pos) else {
            return err("MOVE PARTITIONS OLDER THAN expects an age like INTERVAL '30 days'");
        };
        if !(toks.get(pos).is_some_and(|t| tok_is(t, "to"))
            && toks.get(pos + 1).is_some_and(|t| tok_is(t, "tier")))
        {
            return err("expected TO TIER <name> after the age");
        }
        let Some(tier) = toks.get(pos + 2).and_then(tok_word) else {
            return err("expected a tier name after TO TIER");
        };
        let tier = tier.to_ascii_lowercase();
        pos += 3;
        let mut table = None;
        if pos < toks.len() {
            if tok_is(&toks[pos], "table") {
                let Some(t) = toks.get(pos + 1).and_then(tok_word) else {
                    return err("expected a table name after TABLE");
                };
                table = Some(t.to_string());
                pos += 2;
            } else {
                return err(
                    "unexpected trailing tokens in MOVE PARTITIONS (expected [TABLE <name>])",
                );
            }
        }
        if pos != toks.len() {
            return err("unexpected trailing tokens in MOVE PARTITIONS");
        }
        return Some(Ok(TierStatement::MoveOlderThan { days, tier, table }));
    }
    // SET TIER POLICY <tier> AFTER <age> [, ...]
    if tok_is(&toks[0], "set")
        && toks.get(1).is_some_and(|t| tok_is(t, "tier"))
        && toks.get(2).is_some_and(|t| tok_is(t, "policy"))
    {
        let mut pos = 3usize;
        let mut policy: Vec<(String, u64)> = Vec::new();
        loop {
            let Some(tier) = toks.get(pos).and_then(tok_word) else {
                return err("SET TIER POLICY expects <tier> AFTER '<n> days'");
            };
            let tier = tier.to_ascii_lowercase();
            pos += 1;
            if !toks.get(pos).is_some_and(|t| tok_is(t, "after")) {
                return err("SET TIER POLICY expects AFTER '<n> days' after each tier");
            }
            pos += 1;
            let Some(days) = parse_age(&toks, &mut pos) else {
                return err("SET TIER POLICY expects an age like '30 days'");
            };
            policy.push((tier, days));
            if pos == toks.len() {
                break;
            }
            if toks[pos] == Tok::Comma {
                pos += 1;
                if pos == toks.len() {
                    return err("SET TIER POLICY trailing comma");
                }
                continue;
            }
            return err("SET TIER POLICY expects ',' between entries");
        }
        return Some(Ok(TierStatement::SetPolicy(policy)));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_move_partition() {
        let s = parse_tier_statement("MOVE PARTITION '2024-01-05' TO TIER cold").expect("some");
        assert_eq!(
            s.expect("ok"),
            TierStatement::MovePartition {
                date: Date::new(2024, 1, 5).expect("date"),
                tier: "cold".to_string()
            }
        );
    }

    #[test]
    fn parse_move_older_than_with_table() {
        let s = parse_tier_statement(
            "MOVE PARTITIONS OLDER THAN INTERVAL '30 days' TO TIER warm TABLE trades",
        )
        .expect("some")
        .expect("ok");
        assert_eq!(
            s,
            TierStatement::MoveOlderThan {
                days: 30,
                tier: "warm".to_string(),
                table: Some("trades".to_string())
            }
        );
    }

    #[test]
    fn parse_set_policy_and_show() {
        let s =
            parse_tier_statement("set tier policy warm after '30 days', cold after '365 days';")
                .expect("some")
                .expect("ok");
        assert_eq!(
            s,
            TierStatement::SetPolicy(vec![("warm".to_string(), 30), ("cold".to_string(), 365)])
        );
        assert_eq!(
            parse_tier_statement("SHOW TIERS")
                .expect("some")
                .expect("ok"),
            TierStatement::ShowTiers
        );
        assert!(parse_tier_statement("SELECT 1").is_none());
        assert!(parse_tier_statement("SHOW esuyo_status").is_none());
        assert!(parse_tier_statement("SET statement_timeout = 5").is_none());
    }

    #[test]
    fn parse_malformed_tier_statement_errors() {
        assert!(parse_tier_statement("MOVE PARTITION 2024-01-05 WARM")
            .expect("some")
            .is_err());
    }

    #[test]
    fn free_bytes_missing_path_fails_closed() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let missing = tmp.path().join("no-such-tier-root");
        let err = free_bytes(&missing).expect_err("missing path must not yield u64::MAX");
        assert!(
            matches!(err, Error::TierUnavailable(_)),
            "expected TierUnavailable, got {err:?}"
        );
        assert!(
            err.to_string().to_lowercase().contains("tier root"),
            "error must name the tier root: {err}"
        );
    }

    #[test]
    fn switch_location_restores_previous_on_persist_failure() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let hot = tmp.path().join("hot");
        let warm = tmp.path().join("warm");
        fs::create_dir_all(&hot).expect("hot");
        fs::create_dir_all(&warm).expect("warm");
        let registry = TierRegistry::load(&hot, &[("warm".to_string(), warm.clone())], true)
            .expect("load registry");
        let date = Date::new(2026, 12, 11).expect("date");
        // First switch succeeds: date is now warm.
        registry.switch_location(date, "warm").expect("switch warm");
        assert_eq!(registry.tier_of(date), "warm");

        // Injected durable-write failure switching back to hot must
        // restore the PREVIOUS warm placement, not drop to hot.
        set_tier_fault(Some(TIER_FAULT_PERSIST_LOCATIONS));
        let err = registry
            .switch_location(date, HOT_TIER)
            .expect_err("persist fault must fail switch");
        set_tier_fault(None);
        assert!(
            err.to_string().contains("injected"),
            "unexpected error: {err}"
        );
        assert_eq!(
            registry.tier_of(date),
            "warm",
            "failed switch must restore previous placement"
        );
        assert_eq!(
            load_persisted_locations(&hot)
                .get(&date)
                .map(String::as_str),
            Some("warm"),
            "durable record must still hold the previous tier"
        );

        // Previous = None case: failure restores default hot.
        let date2 = Date::new(2026, 12, 12).expect("date2");
        set_tier_fault(Some(TIER_FAULT_PERSIST_LOCATIONS));
        let err = registry
            .switch_location(date2, "warm")
            .expect_err("persist fault must fail switch");
        set_tier_fault(None);
        assert!(err.to_string().contains("injected"), "{err}");
        assert_eq!(registry.tier_of(date2), HOT_TIER);
        assert!(!load_persisted_locations(&hot).contains_key(&date2));
    }

    #[test]
    fn today_date_local_matches_session_zone_conversion() {
        let zone = crate::sql::tz::current_zone();
        let wall = zone.utc_to_wall(crate::sql::value::now_ns());
        let days = wall.div_euclid(86_400_000_000_000);
        let (y, m, d) = crate::sql::value::civil_from_days(days);
        let expected = Date::new(y as u16, m as u8, d as u8).expect("date");
        assert_eq!(today_date_local(), expected);
    }
}
