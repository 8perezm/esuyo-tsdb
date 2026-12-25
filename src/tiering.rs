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
use std::io::{Read, Seek, SeekFrom, Write};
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

/// Generation of the persisted tier files as written by THIS
/// process: bumped by the only two writers (`persist_locations`,
/// `persist_tiers_file`) after each successful write.
static DISK_TIER_GEN: AtomicU64 = AtomicU64::new(0);

/// Parsed `.tier-locations` + `.tiers` per hot root, tagged with
/// the generation they were read at (see [`date_root_on_disk`]).
type DiskTierEntry = (u64, BTreeMap<Date, String>, BTreeMap<String, PathBuf>);

static DISK_TIER_CACHE: std::sync::LazyLock<
    Mutex<std::collections::HashMap<PathBuf, DiskTierEntry>>,
> = std::sync::LazyLock::new(|| Mutex::new(std::collections::HashMap::new()));

fn resolve_date_root(
    hot_root: &Path,
    date: Date,
    locations: &BTreeMap<Date, String>,
    tiers: &BTreeMap<String, PathBuf>,
) -> Result<PathBuf> {
    match locations.get(&date) {
        Some(tier) if tier != HOT_TIER => match tiers.get(tier) {
            Some(root) => Ok(root.join(date.to_string())),
            // #343: never silently substitute the hot root for a date
            // recorded in a tier this engine has no root for.
            None => Err(tier_unavailable(format!(
                "tier {tier:?} (holding partition {date}) is not configured; \
                 refusing to fall back to the hot root {}",
                hot_root.display()
            ))),
        },
        _ => Ok(hot_root.join(date.to_string())),
    }
}

/// Resolve the date directory root for `date` from the persisted
/// tier files under `hot_root` (no live registry needed — offline
/// tools and background workers use this). The parsed files are
/// cached per hot root and re-read only after this process bumps
/// the generation by rewriting them: hot paths that fall back to
/// disk resolution per append (handles without a live registry)
/// previously re-opened both files on every append — an ENOENT
/// open per insert on databases with no tier files at all.
///
/// Fails closed with [`Error::TierUnavailable`] (#343) when the
/// persisted placement names a tier with no root in the persisted
/// `.tiers`: resolving to the hot root would silently read/write a
/// different tree than the one holding the partition.
pub fn date_root_on_disk(hot_root: &Path, date: Date) -> Result<PathBuf> {
    let gen = DISK_TIER_GEN.load(Ordering::SeqCst);
    {
        let cache = crate::lock(&DISK_TIER_CACHE);
        if let Some((g, locations, tiers)) = cache.get(hot_root) {
            if *g == gen {
                return resolve_date_root(hot_root, date, locations, tiers);
            }
        }
    }
    let locations = load_persisted_locations(hot_root);
    let tiers = load_persisted_tiers(hot_root);
    let resolved = resolve_date_root(hot_root, date, &locations, &tiers);
    crate::lock(&DISK_TIER_CACHE).insert(hot_root.to_path_buf(), (gen, locations, tiers));
    resolved
}

// ---------------------------------------------------------------------
// Tier-aware partition enumeration (N1)
//
// Every filesystem scan that looks for per-partition table artefacts
// (ALTER build/publish/recovery, RENAME, REPAIR, temp cleanup, startup
// schema repair) must see the tier that actually holds each date.
// These helpers are the single source of truth for that walk. They
// work both against the live registry and from the persisted tier /
// location files (journal recovery / offline tools).

/// Tier roots (hot + persisted non-hot) derived from disk config.
fn persisted_tier_map(hot_root: &Path) -> BTreeMap<String, PathBuf> {
    let mut map = BTreeMap::new();
    map.insert(HOT_TIER.to_string(), hot_root.to_path_buf());
    for (name, root) in load_persisted_tiers(hot_root) {
        map.insert(name, root);
    }
    map
}

/// Live date -> date directory, given a tier map and placement map.
/// Each date resolves to the root named by its placement (hot when
/// unrecorded); a date directory found only in another tier is kept as
/// a fallback, matching [`Database::root_subdirs`].
fn live_date_dirs_from(
    tiers: &BTreeMap<String, PathBuf>,
    locations: &BTreeMap<Date, String>,
) -> BTreeMap<Date, PathBuf> {
    let mut chosen: BTreeMap<Date, PathBuf> = BTreeMap::new();
    let mut fallback: BTreeMap<Date, PathBuf> = BTreeMap::new();
    for (name, root) in tiers {
        let Ok(rd) = fs::read_dir(root) else {
            continue;
        };
        for entry in rd.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let Ok(date) = Date::parse(&entry.file_name().to_string_lossy()) else {
                continue;
            };
            let is_live = match locations.get(&date) {
                Some(tier) => tier == name,
                None => name == HOT_TIER,
            };
            if is_live {
                chosen.insert(date, path);
            } else {
                fallback.entry(date).or_insert(path);
            }
        }
    }
    for (date, path) in fallback {
        chosen.entry(date).or_insert(path);
    }
    chosen
}

/// Tier-aware live date directories derived from the persisted config
/// under `hot_root` (for recovery/journal paths that only have a root).
pub fn live_date_dirs_on_disk(hot_root: &Path) -> BTreeMap<Date, PathBuf> {
    let tiers = persisted_tier_map(hot_root);
    let locations = load_persisted_locations(hot_root);
    live_date_dirs_from(&tiers, &locations)
}

/// Live partition dirs `(date, path)` of `table` across every tier,
/// ascending by date. This is the tier-aware replacement for scanning
/// `<hot>/<date>/<table>` directly.
pub fn live_table_partition_dirs_on_disk(hot_root: &Path, table: &str) -> Vec<(Date, PathBuf)> {
    live_date_dirs_on_disk(hot_root)
        .into_iter()
        .filter_map(|(date, date_dir)| {
            let part = date_dir.join(table);
            part.is_dir().then_some((date, part))
        })
        .collect()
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
        // Transient atomic-write temps from concurrent derived-state
        // builders (index sidecars, attribute group/parted indexes):
        // never valid backup/snapshot input, and a builder may rename
        // them away mid-copy.
        || rel.split(['/', '\\']).any(|c| {
            c.ends_with(".sidx.tmp")
                || c.ends_with(".gidx.tmp")
                || c.ends_with(".parted.tmp")
                || c == ".attrs.tmp"
                || c.ends_with(".cluster.tmp")
                || c.ends_with(".primarykey.tmp")
                // Manifest-record staging orphans (#416 A6): partition
                // owns the predicate (shared with backup walks).
                || crate::partition::is_checksums_staging_name(c)
        })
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

/// A cheaper move-finalization flush hook: flush userspace writer
/// buffers and drop the cached writer for `date` WITHOUT fsyncing the
/// source column files (the destination catch-up copy fsyncs those).
/// R1: called before the legacy [`FlushHook`]s inside the short writer
/// fence, so a catalog table's legacy sync hook finds the writer
/// already removed and does no fsyncs; tables without a buffer hook
/// keep the legacy sync behaviour. Weak: pruned when the owner dies.
pub trait MoveBufferHook: Send + Sync {
    /// Flush userspace buffers + drop the cached writer for `date`.
    fn drop_writer_buffers(&self, date: Date) -> Result<()>;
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
#[derive(Clone, Copy)]
pub struct MoveOptions<'a> {
    /// Copy speed cap in bytes/sec; 0 = unlimited. The background
    /// policy mover always passes the configured engine rate; the
    /// copy also yields to active INSERT streams.
    pub rate_bytes_per_sec: u64,
    /// How long to wait for source-location reader pins to drain
    /// before deferring the source deletion to recovery/next cleanup.
    pub pin_wait: Duration,
    /// Optional authorization re-check invoked inside the
    /// finalization fence, after writers drain and before catch-up
    /// and the location switch. The statement-level privilege gate
    /// runs before the copy; a foreign table gaining rows on the
    /// date during the copy would otherwise be relocated by the
    /// catch-up (TOCTOU). Inside the fence the date's writer set
    /// is stable, so a denial here aborts the move before any
    /// switch (staging/journal cleaned up as for any pre-commit
    /// failure). The policy mover passes `None` (operator
    /// authority under a superuser-set policy).
    pub finalize_check: Option<&'a (dyn Fn(Date) -> Result<()> + Send + Sync)>,
}

impl Default for MoveOptions<'_> {
    fn default() -> Self {
        MoveOptions {
            rate_bytes_per_sec: 0,
            pin_wait: Duration::from_secs(10),
            finalize_check: None,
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
///
/// Lock ordering (N2 / R1), always acquired in this order:
///   layout guard (per-date) -> TierWriteGuard / tx pin (per-date,
///   ascending date order) -> table commit guard -> PK guard -> seal.
/// A MOVE takes `move_in_progress` for the whole move (which blocks new
/// layout guards and snapshots, not writers), then for the short
/// finalization phase sets `move_wanted` and waits for `active == 0`
/// *before* inserting `moving` (never holding `moving` while waiting),
/// flushes writer caches, catches up the copy and switches location,
/// then releases `moving` before any pin wait / source deletion.
#[derive(Default)]
struct WriteState {
    /// Dates with a MOVE in flight for the whole operation (copy +
    /// finalization). Rejects concurrent moves of the same date,
    /// blocks layout ops and the snapshot fence; writers may continue.
    move_in_progress: HashSet<Date>,
    /// Short finalization fence: writers wait while this contains the
    /// date (set only after `active` drained to zero).
    moving: HashSet<Date>,
    /// Fairness signal: set before waiting for active writers to drain
    /// so new writers queue instead of extending the drain forever.
    move_wanted: HashSet<Date>,
    /// Per-date count of writers/transactions inside their write path.
    /// A MOVE waits until this reaches zero in the finalization phase so
    /// no write can straddle catch-up/location switch.
    active: HashMap<Date, usize>,
    /// Per-date count of in-flight layout operations (SEAL / COMPRESS /
    /// VACUUM / ALTER / RENAME / REPAIR). A MOVE waits for zero before
    /// taking its snapshot; layout ops wait while a MOVE is in flight.
    layouts: HashMap<Date, usize>,
    /// Snapshots currently walking tier roots; moves wait for zero and
    /// new snapshots wait while any move is in flight (M9).
    snapshots: usize,
}

thread_local! {
    /// Reentrant same-thread TierWriteGuard counts keyed by
    /// (registry pointer, date): a nested write on a date the thread
    /// already guards must bypass the finalization fence (otherwise the
    /// MOVE would wait forever on its own thread's `active` count).
    static HELD_WRITE_GUARDS: std::cell::RefCell<HashMap<(usize, Date), usize>> =
        std::cell::RefCell::new(HashMap::new());
    /// Reentrant same-thread TierLayoutGuard counts.
    static HELD_LAYOUTS: std::cell::RefCell<HashMap<(usize, Date), usize>> =
        std::cell::RefCell::new(HashMap::new());
}

/// #438: background-mover lifecycle, guarded by one lock so start
/// and stop serialize. `generation` is bumped on every spawn; a
/// mover thread captures its generation and only ever asks whether
/// a stop was requested for THAT generation, and only records
/// itself finished for that generation. Once `stop_mover_bounded`
/// has begun (`shutdown_started`), `ensure_mover_started` is a
/// no-op on this registry instance — `SET TIER POLICY` still
/// persists the policy and returns its usual `SET` result, but no
/// mover thread starts here. A fresh `TierRegistry::load` (engine
/// re-open in the same process) gets a fresh `MoverCtl` with
/// `shutdown_started == false`, so its mover starts normally.
#[derive(Default)]
struct MoverCtl {
    /// The mover thread, kept so shutdown can join it (bounded by
    /// polling `finished_generation`, never an unbounded join).
    handle: Option<std::thread::JoinHandle<()>>,
    /// Latest spawned generation (0 = never started).
    generation: u64,
    /// Last generation whose thread recorded its exit.
    finished_generation: u64,
    /// Generation a stop was requested for (0 = none).
    stop_generation: u64,
    /// A stop has begun: no new mover may start on this instance.
    shutdown_started: bool,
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
    move_buffer_hooks: Mutex<Vec<Arc<dyn MoveBufferHook>>>,
    metrics: Mutex<TierMetrics>,
    last_error: Mutex<Option<String>>,
    /// False for a read-only open: moves are refused (another process
    /// owns the data dir).
    writable: AtomicBool,
    /// True when the tier set fixed at load contains only the hot
    /// tier: no MOVE can ever fence a date, so `begin_write` hands
    /// out inert guards (see its doc comment).
    hot_only: bool,
    /// #433: whether a policy pass is executing right now.
    mover_pass_active: AtomicBool,
    /// #438: mover lifecycle state behind ONE lock. Start
    /// (`ensure_mover_started`) and stop (`stop_mover_bounded`, the
    /// shutdown path) both take this lock and mutate this struct, so
    /// a start that began before a stop cannot clear that stop, and
    /// a start that arrives after a stop began is a no-op for this
    /// registry instance. See [`MoverCtl`].
    mover_ctl: Mutex<MoverCtl>,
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
                    return Err(tier_unavailable(format!(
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
                return Err(tier_unavailable(format!(
                    "partition {date} is placed in tier {tier:?} but that tier is not \
                     configured in {} (refusing to hide it); configure --tier {tier}=<root> \
                     or restore the tier configuration",
                    hot_root.join(TIERS_FILE).display()
                )));
            }
        }
        let policy = load_persisted_policy(hot_root);
        let hot_only = tiers.len() == 1;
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
            move_buffer_hooks: Mutex::new(Vec::new()),
            metrics: Mutex::new(TierMetrics::default()),
            last_error: Mutex::new(None),
            writable: AtomicBool::new(writable),
            hot_only,
            mover_pass_active: AtomicBool::new(false),
            mover_ctl: Mutex::new(MoverCtl::default()),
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
        atomic_write_file(&self.hot_root.join(TIERS_FILE), body.as_bytes())?;
        DISK_TIER_GEN.fetch_add(1, Ordering::SeqCst);
        Ok(())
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

    /// Live date directories across every tier using the live
    /// placement map (tier-aware partition enumeration helper).
    pub fn live_date_dirs(&self) -> BTreeMap<Date, PathBuf> {
        let tiers: BTreeMap<String, PathBuf> = self.tiers().into_iter().collect();
        let locations = self.locations();
        live_date_dirs_from(&tiers, &locations)
    }

    /// Live partition directories `(date, path)` of `table` across all
    /// tiers, ascending by date.
    pub fn live_table_partition_dirs(&self, table: &str) -> Vec<(Date, PathBuf)> {
        self.live_date_dirs()
            .into_iter()
            .filter_map(|(date, date_dir)| {
                let part = date_dir.join(table);
                part.is_dir().then_some((date, part))
            })
            .collect()
    }

    /// Every live table partition dir `(date, table, path)` across all
    /// tiers, ascending by date then table name.
    pub fn live_partition_dirs(&self) -> Vec<(Date, String, PathBuf)> {
        let mut out = Vec::new();
        for (date, date_dir) in self.live_date_dirs() {
            let Ok(rd) = fs::read_dir(&date_dir) else {
                continue;
            };
            let mut tables: Vec<(String, PathBuf)> = Vec::new();
            for entry in rd.flatten() {
                let path = entry.path();
                if !path.is_dir() {
                    continue;
                }
                let name = entry.file_name().to_string_lossy().into_owned();
                if !name.starts_with('.') {
                    tables.push((name, path));
                }
            }
            tables.sort_by(|a, b| a.0.cmp(&b.0));
            for (name, path) in tables {
                out.push((date, name, path));
            }
        }
        out
    }

    /// Layout guard for one date: waits while a MOVE of `date` is in
    /// flight and keeps new moves from taking their copy snapshot until
    /// dropped. Reentrant on the same thread.
    pub fn begin_layout(self: &Arc<Self>, date: Date) -> TierLayoutGuard {
        let key = (Arc::as_ptr(self) as usize, date);
        let already = HELD_LAYOUTS.with(|h| h.borrow().get(&key).copied().unwrap_or(0) > 0);
        let mut st = crate::lock(&self.write_state);
        if !already {
            while st.move_in_progress.contains(&date) {
                st = self
                    .write_cv
                    .wait(st)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        }
        *st.layouts.entry(date).or_insert(0) += 1;
        drop(st);
        HELD_LAYOUTS.with(|h| {
            *h.borrow_mut().entry(key).or_insert(0) += 1;
        });
        TierLayoutGuard {
            registry: Arc::clone(self),
            date,
            key,
            detached: false,
        }
    }

    /// Best-effort [`Self::begin_layout`]: returns `None` instead of
    /// waiting when a MOVE of `date` is in flight. Used by background
    /// auto-seal/auto-vacuum schedulers that must not block under a
    /// table commit guard or writer guard (lock order); explicit and
    /// replicated layout operations use the blocking variant.
    pub fn try_begin_layout(self: &Arc<Self>, date: Date) -> Option<TierLayoutGuard> {
        let key = (Arc::as_ptr(self) as usize, date);
        let already = HELD_LAYOUTS.with(|h| h.borrow().get(&key).copied().unwrap_or(0) > 0);
        let mut st = crate::lock(&self.write_state);
        if !already && st.move_in_progress.contains(&date) {
            return None;
        }
        *st.layouts.entry(date).or_insert(0) += 1;
        drop(st);
        HELD_LAYOUTS.with(|h| {
            *h.borrow_mut().entry(key).or_insert(0) += 1;
        });
        Some(TierLayoutGuard {
            registry: Arc::clone(self),
            date,
            key,
            detached: false,
        })
    }

    /// Acquire layout guards for a set of dates in ascending order.
    pub fn begin_layout_dates(self: &Arc<Self>, dates: &[Date]) -> Vec<TierLayoutGuard> {
        let mut unique: Vec<Date> = dates.to_vec();
        unique.sort();
        unique.dedup();
        unique.into_iter().map(|d| self.begin_layout(d)).collect()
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
    ///
    /// Fails closed with [`Error::TierUnavailable`] (#343) when the
    /// tier recorded for `date` is not configured in this registry:
    /// silently returning the hot root would let a write land in the
    /// hot tree while the partition lives in the named tier. Normal
    /// opens cannot reach this state ([`Self::load`] refuses a
    /// placement whose tier is not configured), but a registry
    /// manipulated programmatically must never fall back to hot.
    pub fn date_root(&self, date: Date) -> Result<PathBuf> {
        Ok(self.tier_root_of_date(date)?.join(date.to_string()))
    }

    /// Tier root (not the date dir) currently holding `date`.
    /// Same fail-closed rule as [`Self::date_root`].
    pub fn tier_root_of_date(&self, date: Date) -> Result<PathBuf> {
        let tier = self.tier_of(date);
        self.tier_root(&tier).ok_or_else(|| {
            tier_unavailable(format!(
                "tier {tier:?} (holding partition {date}) is not configured; \
                 refusing to fall back to the hot root {}",
                self.hot_root.display()
            ))
        })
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

    /// Whether a MOVE of `date` is queued in its finalization fence
    /// (waiting for active writers to drain). Test-only probe for
    /// deterministic layout-vs-move race tests (#250).
    #[cfg(test)]
    pub(crate) fn move_wanted_for_test(&self, date: Date) -> bool {
        crate::lock(&self.write_state).move_wanted.contains(&date)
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

    /// Register a buffer-only move-finalization hook (R1): flushes
    /// userspace buffers into the page cache without fsyncing source
    /// files; the destination catch-up fsyncs the copied bytes.
    pub fn register_move_buffer_hook(&self, hook: Arc<dyn MoveBufferHook>) {
        crate::lock(&self.move_buffer_hooks).push(hook);
    }

    fn run_move_buffer_hooks(&self, date: Date) -> Result<()> {
        let hooks: Vec<Arc<dyn MoveBufferHook>> = {
            let mut hooks = crate::lock(&self.move_buffer_hooks);
            hooks.retain(|h| h.alive());
            hooks.clone()
        };
        for hook in hooks {
            hook.drop_writer_buffers(date)?;
        }
        Ok(())
    }

    /// Flush + drop writers for `date` before the move copies/walks
    /// the source tree. R1: buffer-only hooks run first (no source
    /// fsync, no long `writers`-lock hold blocking concurrent INSERTs);
    /// the legacy sync hook then finds no writer for a catalog table
    /// and falls back to syncing only for tables without a buffer hook.
    fn flush_writers_for_move(&self, date: Date) -> Result<()> {
        self.run_move_buffer_hooks(date)?;
        self.run_flush_hooks(date)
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

    /// Pin one specific `(date, tier)` location, identified by the
    /// tier root holding the captured copy (#446). Manifest
    /// certification captures a partition by path (`<root>/<date>/<t>`)
    /// and then reads its files off-lock; pinning the captured
    /// location keeps a concurrent MOVE from deleting that copy
    /// mid-certification (the move switches location freely and
    /// defers the source deletion until the pin drops). `None` when
    /// `root` is not a configured tier root.
    pub fn pin_for_root(self: &Arc<Self>, date: Date, root: &Path) -> Option<TierPin> {
        let target = canonical_or_absolute(root);
        let tier = self
            .tiers()
            .into_iter()
            .find(|(_, r)| canonical_or_absolute(r) == target)?
            .0;
        {
            let mut pins = crate::lock(&self.pins);
            *pins.entry((date, tier.clone())).or_insert(0) += 1;
        }
        Some(TierPin {
            inner: Some(Arc::new(PinInner {
                registry: Arc::clone(self),
                date,
                tier,
            })),
        })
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

    /// Whether the calling thread currently holds any TierWriteGuard
    /// for this registry. Used to defer layout-touching work (pending
    /// seal/close drain) until the outer write guards are released,
    /// respecting the lock order layout-guard-before-write-guard.
    pub(crate) fn holds_any_write_guard_on_thread(&self) -> bool {
        let ptr = self as *const TierRegistry as usize;
        HELD_WRITE_GUARDS.with(|h| h.borrow().keys().any(|(p, _)| *p == ptr))
    }

    /// Enter the per-date write fence (H1/N2/R1). Returns a guard that
    /// keeps the date's active-write count > 0 until dropped. During
    /// the copy phase of a MOVE writers are free to continue; only the
    /// short finalization phase (`move_wanted`/`moving`) blocks them,
    /// and the move waits for `active == 0` before catching up/switching.
    /// Fails closed if the date's tier root is missing.
    pub fn begin_write(self: &Arc<Self>, date: Date) -> Result<TierWriteGuard> {
        if self.hot_only {
            // No non-hot tier exists, so no move can fence this
            // date (the tier set is immutable after load): skip
            // the fence state, thread-local bookkeeping, and the
            // tier-root `is_dir` check on every append.
            return Ok(TierWriteGuard {
                registry: Arc::clone(self),
                date,
                key: (0, date),
                inert: true,
            });
        }
        let key = (Arc::as_ptr(self) as usize, date);
        let already = HELD_WRITE_GUARDS.with(|h| h.borrow().get(&key).copied().unwrap_or(0) > 0);
        let mut st = crate::lock(&self.write_state);
        if !already {
            loop {
                if !st.moving.contains(&date) && !st.move_wanted.contains(&date) {
                    // Check the live tier root before entering; a write
                    // must never recreate a missing/unmounted tier root.
                    let _ = self.available_tier_root(date)?;
                    *st.active.entry(date).or_insert(0) += 1;
                    break;
                }
                st = self
                    .write_cv
                    .wait(st)
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
            }
        } else {
            // Nested same-thread guard: the outer guard already passed
            // the fence and the mover is waiting on our active count.
            *st.active.entry(date).or_insert(0) += 1;
        }
        drop(st);
        HELD_WRITE_GUARDS.with(|h| {
            *h.borrow_mut().entry(key).or_insert(0) += 1;
        });
        Ok(TierWriteGuard {
            registry: Arc::clone(self),
            date,
            key,
            inert: false,
        })
    }

    /// Block until no move is finalizing/switching `date`.
    pub fn wait_not_moving(&self, date: Date) {
        let mut st = crate::lock(&self.write_state);
        while st.moving.contains(&date) || st.move_wanted.contains(&date) {
            st = self
                .write_cv
                .wait(st)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// True when the tier set fixed at load contains only the hot
    /// tier: no move can ever fence or relocate a date, so tier-aware
    /// scans/lookups can take the plain hot-root path (identical to
    /// a registry-less table) instead of paying per-call lock reads
    /// and root sweeps on the append path.
    pub(crate) fn is_hot_only(&self) -> bool {
        self.hot_only
    }

    /// Whether any tier move (copy, finalization, or source cleanup) is
    /// currently in flight. The throttled periodic WAL checkpoint uses
    /// this to defer its filesystem-wide `syncfs` while a large MOVE has
    /// filled the page cache (R1): a whole-filesystem sync there stalls
    /// the writer that triggered it for hundreds of ms, while the next
    /// write after the move completes still checkpoints.
    pub fn any_move_in_progress(&self) -> bool {
        !crate::lock(&self.write_state).move_in_progress.is_empty()
    }

    /// Enter the snapshot fence (M9): waits until no move is in flight,
    /// then keeps new moves from starting until the guard drops.
    pub fn begin_snapshot(self: &Arc<Self>) -> SnapshotFenceGuard {
        let mut st = crate::lock(&self.write_state);
        while !st.move_in_progress.is_empty() {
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
        if !st.move_in_progress.insert(date) {
            return Err(tier_error(format!(
                "a move of partition {date} is already in progress; retry"
            )));
        }
        // Layout operations already running must finish before we take
        // the copy snapshot; new ones wait on `move_in_progress`. The
        // snapshot fence lets any in-flight snapshot walk finish.
        while st.layouts.get(&date).copied().unwrap_or(0) > 0 || st.snapshots > 0 {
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
        atomic_write_file(&self.hot_root.join(LOCATIONS_FILE), body.as_bytes())?;
        DISK_TIER_GEN.fetch_add(1, Ordering::SeqCst);
        Ok(())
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
        // Atomic journal/placement writes leave `<name>.tmp-tier` siblings
        // when a hard kill lands between the temp write and rename. They
        // are never live state; sweep them so the tier root stays clean
        // and the harness's stray-state invariant holds after every crash
        // point.
        let mut removed_tmp = false;
        if let Ok(rd) = fs::read_dir(&self.hot_root) {
            for entry in rd.flatten() {
                let name = entry.file_name().to_string_lossy().into_owned();
                if name.ends_with(".tmp-tier") && fs::remove_file(entry.path()).is_ok() {
                    removed_tmp = true;
                }
            }
        }
        if removed_tmp {
            crate::partition::sync_dir_best_effort(&self.hot_root);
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
        opts: MoveOptions<'_>,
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
        let outcome = self
            .move_date_fenced(date, &target, opts, &mut fence)
            .map_err(|e| map_move_permission_error(e, &target, date));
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
        opts: MoveOptions<'_>,
        fence: &mut MoveGuard<'_>,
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
        self.move_date_inner(date, &src_tier, target, &src_root, &dst_root, opts, fence)
    }

    fn move_date_inner(
        self: &Arc<Self>,
        date: Date,
        src_tier: &str,
        target: &str,
        src_root: &Path,
        dst_root: &Path,
        opts: MoveOptions<'_>,
        fence: &mut MoveGuard<'_>,
    ) -> Result<MoveOutcome> {
        let src_dir = src_root.join(date.to_string());
        let dst_dir = dst_root.join(date.to_string());
        // Flush buffers + drop cached writers so the prefix copy starts
        // from a consistent view; writers are NOT blocked while copying
        // (R1) and no fsync runs under the writer lock at move start
        // (that stalled a concurrent INSERT for the full 54-file sync).
        self.flush_writers_for_move(date)?;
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
            // R1: copy the bulk while writers keep appending. Any writes
            // that land after the copy passed their file are caught up
            // below inside the short finalization fence.
            let mut copied =
                copy_tree_rate_limited(&src_dir, &staging_dir, opts.rate_bytes_per_sec)?;
            // Short finalization phase: queue new writers, wait for the
            // in-flight ones to drain, then stop writers only for catch-up
            // + rename + location switch.
            fence.begin_finalize()?;
            // Authorization re-check inside the fence (see
            // `MoveOptions::finalize_check`): writers are drained
            // and new writers queued, so the set of tables holding
            // this date cannot change under the check. A denial
            // aborts before catch-up/switch; cleanup below removes
            // staging + journal (pre-commit failure path).
            if let Some(check) = opts.finalize_check {
                check(date)?;
            }
            // R1: flush writers' userspace buffers + drop the cached
            // writer without fsyncing source files (destination tail
            // copies are fsynced below); the legacy sync hook then sees
            // no writer to fsync. Tables without a buffer-only hook
            // still sync through `run_flush_hooks`.
            self.flush_writers_for_move(date)?;
            let catch_up = sync_tree_incremental(&src_dir, &staging_dir, target, date)?;
            copied = copied.saturating_add(catch_up);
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
            // Writers may resume on the new location now; the source copy
            // is no longer live and its deletion/pin wait must not hold
            // the writer fence (R1 latency).
            fence.open_writer_fence();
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
            moves_in_flight: crate::lock(&self.write_state).move_in_progress.len(),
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
        let mut ctl = crate::lock(&self.mover_ctl);
        // #438: a stop that has begun (shutdown settle) is terminal
        // for this registry instance. `SET TIER POLICY` has already
        // persisted the policy and returns its usual `SET` result
        // (see the `SetPolicy` arm in `sql`); it simply does not
        // start a mover here. A re-open loads a fresh registry
        // (new `MoverCtl`), whose mover starts normally.
        if ctl.shutdown_started {
            return;
        }
        if ctl.handle.is_some() && ctl.finished_generation < ctl.generation {
            return; // mover thread alive
        }
        // Previous mover exited: join it (returns at once). Note a
        // finished mover can only exist here when no stop is in
        // flight, because a stop sets `shutdown_started` under this
        // same lock before the thread can record its exit for it.
        if let Some(handle) = ctl.handle.take() {
            let _ = handle.join();
        }
        ctl.generation += 1;
        let generation = ctl.generation;
        let registry = Arc::clone(self);
        let spawned = std::thread::Builder::new()
            .name("esuyo-tier-mover".to_string())
            .spawn(move || {
                let scan = Duration::from_secs(scan_secs.max(1));
                loop {
                    // Interruptible scan sleep (#433): slice it so a
                    // shutdown stop is noticed within ~50 ms instead
                    // of after a whole scan interval.
                    let mut remaining = scan;
                    while remaining > Duration::ZERO && !registry.mover_stop_requested(generation) {
                        let slice = remaining.min(Duration::from_millis(50));
                        std::thread::sleep(slice);
                        remaining -= slice;
                    }
                    if registry.mover_stop_requested(generation) {
                        break;
                    }
                    if registry.policy().is_empty() {
                        continue;
                    }
                    registry.mover_pass_active.store(true, Ordering::SeqCst);
                    let _ = registry.run_policy_pass(today_date(), rate);
                    registry.mover_pass_active.store(false, Ordering::SeqCst);
                }
                let mut ctl = crate::lock(&registry.mover_ctl);
                if ctl.generation == generation {
                    ctl.finished_generation = generation;
                }
            });
        match spawned {
            Ok(handle) => ctl.handle = Some(handle),
            Err(_) => {
                // No thread will ever record its exit; mark this
                // generation finished so a later stop reports the
                // mover as down instead of waiting out its bound
                // for a thread that does not exist.
                ctl.finished_generation = generation;
            }
        }
    }

    /// #438: whether a stop was requested for mover `generation`.
    fn mover_stop_requested(&self, generation: u64) -> bool {
        crate::lock(&self.mover_ctl).stop_generation == generation
    }

    /// #433: ask the background mover to stop and wait (bounded) for
    /// the thread to finish its current pass and exit. Returns
    /// `true` when no mover thread remains (never started, already
    /// stopped, or stopped within `bound`); `false` when the bound
    /// elapsed with the thread still alive/passing — the caller
    /// (Raft shutdown) must surface that loudly, never as silent
    /// success. A pass in flight is never interrupted mid-MOVE; it
    /// finishes, then the loop notices the stop for its generation.
    /// #438: beginning a stop is terminal for this registry
    /// instance (`shutdown_started`, set under the same lock start
    /// takes, even when no mover was ever started): a concurrent
    /// or later `ensure_mover_started` on this instance does
    /// nothing, so it cannot revive a mover the shutdown settle
    /// has already decided to stop. A fresh registry from a
    /// re-open starts its mover normally.
    pub fn stop_mover_bounded(&self, bound: Duration) -> bool {
        let generation = {
            let mut ctl = crate::lock(&self.mover_ctl);
            ctl.shutdown_started = true;
            ctl.stop_generation = ctl.generation;
            ctl.generation
        };
        if generation == 0 {
            return true; // never started: nothing to wait for
        }
        let deadline = std::time::Instant::now() + bound;
        loop {
            if crate::lock(&self.mover_ctl).finished_generation >= generation {
                let handle = crate::lock(&self.mover_ctl).handle.take();
                if let Some(handle) = handle {
                    let _ = handle.join();
                }
                return true;
            }
            let now = std::time::Instant::now();
            if now >= deadline {
                return false;
            }
            std::thread::sleep(
                Duration::from_millis(10).min(deadline.saturating_duration_since(now)),
            );
        }
    }

    /// #433: whether a tier policy pass is executing right now.
    pub fn mover_pass_in_progress(&self) -> bool {
        self.mover_pass_active.load(Ordering::SeqCst)
    }

    /// #433: whether the background mover thread is currently alive.
    pub fn mover_running(&self) -> bool {
        let ctl = crate::lock(&self.mover_ctl);
        ctl.handle.is_some() && ctl.finished_generation < ctl.generation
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
                finalize_check: None,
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
/// active-write count non-zero until the append/commit completes.
pub struct TierWriteGuard {
    registry: Arc<TierRegistry>,
    date: Date,
    key: (usize, Date),
    /// Hot-only registry fast path: the guard holds no fence
    /// state and its drop is a no-op.
    inert: bool,
}

impl Drop for TierWriteGuard {
    fn drop(&mut self) {
        if self.inert {
            return;
        }
        HELD_WRITE_GUARDS.with(|h| {
            let mut map = h.borrow_mut();
            if let Some(n) = map.get_mut(&self.key) {
                *n = n.saturating_sub(1);
                if *n == 0 {
                    map.remove(&self.key);
                }
            }
        });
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

/// Guard returned by [`TierRegistry::begin_layout`]: excludes a MOVE of
/// the date while a layout-mutating operation runs (SEAL, COMPRESS,
/// VACUUM, ALTER, RENAME, REPAIR).
pub struct TierLayoutGuard {
    registry: Arc<TierRegistry>,
    date: Date,
    key: (usize, Date),
    detached: bool,
}

impl TierLayoutGuard {
    /// Hand this guard off to another thread (a background worker):
    /// clear the creator thread's reentrancy count now and drop only
    /// the registry's layout count when the guard is eventually
    /// dropped on the worker.
    pub(crate) fn into_detached(mut self) -> Self {
        self.clear_creator_tls();
        self
    }

    fn clear_creator_tls(&mut self) {
        if self.detached {
            return;
        }
        self.detached = true;
        HELD_LAYOUTS.with(|h| {
            let mut map = h.borrow_mut();
            if let Some(n) = map.get_mut(&self.key) {
                *n = n.saturating_sub(1);
                if *n == 0 {
                    map.remove(&self.key);
                }
            }
        });
    }
}

impl Drop for TierLayoutGuard {
    fn drop(&mut self) {
        if !self.detached {
            HELD_LAYOUTS.with(|h| {
                let mut map = h.borrow_mut();
                if let Some(n) = map.get_mut(&self.key) {
                    *n = n.saturating_sub(1);
                    if *n == 0 {
                        map.remove(&self.key);
                    }
                }
            });
        }
        let mut st = crate::lock(&self.registry.write_state);
        if let Some(n) = st.layouts.get_mut(&self.date) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                st.layouts.remove(&self.date);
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
    /// Enter the short finalization writer fence: queue new writers,
    /// wait for in-flight writers to drain, then block writers while
    /// `moving` holds the date. Never holds `moving` while waiting on
    /// `active`, so a writer can always release its guard.
    fn begin_finalize(&mut self) -> Result<()> {
        self.begin_finalize_within(Duration::from_secs(30))
    }

    /// Bounded variant of finalization entry: if in-flight writers do
    /// not drain within `timeout`, the move fails cleanly (writers
    /// queued on `move_wanted` are released, no write is lost or
    /// admitted into the fence) instead of waiting forever. The
    /// caller surfaces the error as retryable; `move_in_progress` is
    /// cleared by the guard's release path as for any other failure.
    fn begin_finalize_within(&mut self, timeout: Duration) -> Result<()> {
        let deadline = Instant::now() + timeout;
        let mut st = crate::lock(&self.registry.write_state);
        st.move_wanted.insert(self.date);
        self.registry.write_cv.notify_all();
        while st.active.get(&self.date).copied().unwrap_or(0) > 0 {
            let now = Instant::now();
            if now >= deadline {
                let active = st.active.get(&self.date).copied().unwrap_or(0);
                st.move_wanted.remove(&self.date);
                drop(st);
                self.registry.write_cv.notify_all();
                return Err(tier_error(format!(
                    "move finalization timed out after {timeout:?} waiting for \
                     {active} writer(s) on partition {} to drain; retry",
                    self.date
                )));
            }
            let (guard, _) = self
                .registry
                .write_cv
                .wait_timeout(st, deadline - now)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            st = guard;
        }
        st.moving.insert(self.date);
        st.move_wanted.remove(&self.date);
        drop(st);
        self.registry.write_cv.notify_all();
        Ok(())
    }

    /// Release the writer fence after the location switch; the move
    /// marker (`move_in_progress`) stays until source deletion/journal
    /// removal so another move of the same date still waits.
    fn open_writer_fence(&mut self) {
        let mut st = crate::lock(&self.registry.write_state);
        st.moving.remove(&self.date);
        st.move_wanted.remove(&self.date);
        drop(st);
        self.registry.write_cv.notify_all();
    }

    fn release(&mut self) {
        if !self.done {
            let mut st = crate::lock(&self.registry.write_state);
            st.moving.remove(&self.date);
            st.move_wanted.remove(&self.date);
            st.move_in_progress.remove(&self.date);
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

/// Map destination permission/read-only errors to a clear
/// `TierUnavailable` (pg SQLSTATE 58030) instead of a raw EACCES (R3).
fn map_move_permission_error(e: Error, target: &str, date: Date) -> Error {
    match e {
        Error::Io(io)
            if io.kind() == std::io::ErrorKind::PermissionDenied
                || matches!(io.raw_os_error(), Some(1) | Some(13) | Some(30)) =>
        {
            tier_unavailable(format!(
                "tier {target:?} cannot store partition {date}: destination is not \
                 writable or unavailable ({io})"
            ))
        }
        other => other,
    }
}

/// Whether a relative path inside a date tree is an append-only base
/// column file (safe to catch up by copying only the tail). Dot-files
/// and `CURRENT` are metadata (overlays, pointers, schema, generation
/// pointer, segments, staging) and are always re-copied in full.
fn is_append_only_data_rel(rel: &Path) -> bool {
    for comp in rel.components() {
        let s = comp.as_os_str().to_string_lossy();
        if s.starts_with('.') || s == crate::partition::CURRENT_FILE {
            return false;
        }
    }
    true
}

fn copy_file_full(src: &Path, dst: &Path, meta: &fs::Metadata) -> Result<u64> {
    let mut input = File::open(src)?;
    let mut output = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(dst)?;
    output.set_permissions(meta.permissions())?;
    let mut buf = [0u8; 256 * 1024];
    let mut copied = 0u64;
    loop {
        let n = input.read(&mut buf)?;
        if n == 0 {
            break;
        }
        output.write_all(&buf[..n])?;
        copied = copied.saturating_add(n as u64);
    }
    output.sync_all()?;
    Ok(copied)
}

fn copy_file_tail(
    src: &Path,
    dst: &Path,
    meta: &fs::Metadata,
    have: u64,
    src_len: u64,
) -> Result<u64> {
    if src_len < have {
        return copy_file_full(src, dst, meta);
    }
    if src_len == have {
        // Ensure permission bits match without rewriting bytes.
        fs::set_permissions(dst, meta.permissions())?;
        return Ok(0);
    }
    let mut input = File::open(src)?;
    let mut output = OpenOptions::new().write(true).open(dst)?;
    output.set_permissions(meta.permissions())?;
    input.seek(SeekFrom::Start(have))?;
    output.seek(SeekFrom::Start(have))?;
    let mut buf = [0u8; 256 * 1024];
    let mut remaining = src_len - have;
    let mut copied = 0u64;
    while remaining > 0 {
        let want = (buf.len() as u64).min(remaining) as usize;
        let n = input.read(&mut buf[..want])?;
        if n == 0 {
            break;
        }
        output.write_all(&buf[..n])?;
        remaining -= n as u64;
        copied = copied.saturating_add(n as u64);
    }
    output.sync_all()?;
    Ok(copied)
}

fn sync_dir_incremental(sdir: &Path, ddir: &Path, rel: &Path, copied: &mut u64) -> Result<()> {
    let s_meta = fs::symlink_metadata(sdir)?;
    if !ddir.is_dir() {
        if ddir.exists() {
            remove_file_if_exists(ddir)?;
        }
        fs::create_dir_all(ddir)?;
    }
    fs::set_permissions(ddir, s_meta.permissions())?;
    let mut src_names: HashSet<OsString> = HashSet::new();
    let mut entries: Vec<fs::DirEntry> = fs::read_dir(sdir)?.flatten().collect();
    entries.sort_by_key(|e| e.file_name());
    for entry in entries {
        let name = entry.file_name();
        src_names.insert(name.clone());
        let sp = entry.path();
        let dp = ddir.join(&name);
        let rel_p = rel.join(&name);
        let meta = fs::symlink_metadata(&sp)?;
        if meta.is_dir() {
            if dp.exists() && !dp.is_dir() {
                remove_file_if_exists(&dp)?;
            }
            sync_dir_incremental(&sp, &dp, &rel_p, copied)?;
        } else if meta.is_file() {
            if fs::symlink_metadata(&dp).is_ok_and(|m| m.is_dir()) {
                remove_dir_all_if_exists(&dp)?;
            }
            let existing_len = fs::symlink_metadata(&dp)
                .ok()
                .filter(|m| m.is_file())
                .map(|m| m.len());
            let append_only = is_append_only_data_rel(&rel_p);
            match existing_len {
                Some(have) if append_only => {
                    *copied =
                        copied.saturating_add(copy_file_tail(&sp, &dp, &meta, have, meta.len())?);
                }
                Some(_) => {
                    // Metadata / rewritten files (and shrunk base files)
                    // are re-copied in full: pointers and overlays may
                    // change in place.
                    *copied = copied.saturating_add(copy_file_full(&sp, &dp, &meta)?);
                }
                None => {
                    *copied = copied.saturating_add(copy_file_full(&sp, &dp, &meta)?);
                }
            }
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
    // Mirror deletions: drop destination entries absent from the source
    // (superseded generation dirs, renamed temp files, deleted metadata).
    if let Ok(rd) = fs::read_dir(ddir) {
        for entry in rd.flatten() {
            if src_names.contains(&entry.file_name()) {
                continue;
            }
            let p = entry.path();
            if p.is_dir() {
                remove_dir_all_if_exists(&p)?;
            } else {
                remove_file_if_exists(&p)?;
            }
        }
    }
    Ok(())
}

/// Catch up a staging copy taken while writers were still active: copy
/// tails of append-only base files, re-copy every metadata file in
/// full, add new files/dirs and mirror removals. Must run under the
/// finalization writer fence (source stable). This is the R1 short
/// finalization work.
fn sync_tree_incremental(src: &Path, dst: &Path, target_tier: &str, date: Date) -> Result<u64> {
    let mut copied = 0u64;
    if !dst.is_dir() {
        // Prefix copy never created the staging dir (e.g. an empty
        // source tree created before the first flush): full copy.
        copied = copy_tree_rate_limited(src, dst, 0)?;
        return Ok(copied);
    }
    sync_dir_incremental(src, dst, Path::new(""), &mut copied)
        .map_err(|e| map_move_permission_error(e, target_tier, date))?;
    Ok(copied)
}

/// Whether `name` is a transient/staging entry inside a partition tree
/// that may be created, renamed or deleted by active writers/layout
/// code while the prefix copy walks the source. The prefix copy skips
/// these; the finalization catch-up under the writer fence mirrors the
/// final source tree exactly, so no live state depends on copying a
/// transient file.
fn is_transient_move_entry(name: &str) -> bool {
    name == ".tx"
        || name.ends_with(".tmp")
        || name.ends_with(".tmp-tier")
        || name.starts_with(".seal-")
        || name.starts_with(".compress-tmp-")
        || name.starts_with(".compress-patched-")
        || name.starts_with(".alter-tmp-")
        || name.starts_with(".alter-decoded-")
        || name.starts_with(".seal-decoded-")
        || name.starts_with(".vacuum-tmp-")
        || name.starts_with(".vacuum-decoded-")
        || name.starts_with(".seg-")
        || name.starts_with(".copy-tmp-")
        || name.starts_with(".repair-")
}

/// Remaining delay before `total` copied bytes are on schedule at
/// `rate` bytes/sec, given `elapsed` since the copy started. Pure
/// state (bytes admitted vs the byte schedule), so the pacing
/// contract — including low caps, where one chunk is worth seconds —
/// is testable without wall-clock timing (issue #268). Zero when
/// already on or ahead of schedule, and when `rate` is 0 (no cap).
fn rate_limit_delay(total: u64, rate: u64, elapsed: Duration) -> Duration {
    if rate == 0 {
        return Duration::ZERO;
    }
    Duration::from_secs_f64(total as f64 / rate as f64).saturating_sub(elapsed)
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
        match fs::read_dir(&sdir) {
            Ok(rd) => {
                for entry in rd {
                    match entry {
                        Ok(e) => entries.push(e.path()),
                        // R1: writers (INSERT/UPDATE/rollback) are active
                        // during the prefix copy and atomically replace
                        // temp files/dirs. An entry that vanishes between
                        // readdir and next() is not an error; the
                        // finalization catch-up mirrors the final tree.
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                        Err(e) => return Err(e.into()),
                    }
                }
            }
            // A nested temp/staging directory removed mid-walk: skip it
            // (the catch-up mirrors its disappearance). The top-level
            // source date directory must still exist.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && sdir != src => continue,
            Err(e) => return Err(e.into()),
        }
        entries.sort();
        for sp in entries {
            let name = sp.file_name().ok_or_else(|| {
                Error::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("bad path {}", sp.display()),
                ))
            })?;
            if is_transient_move_entry(&name.to_string_lossy()) {
                continue;
            }
            let dp = ddir.join(name);
            let meta = match fs::symlink_metadata(&sp) {
                Ok(m) => m,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e.into()),
            };
            if meta.is_dir() {
                fs::create_dir_all(&dp)?;
                fs::set_permissions(&dp, meta.permissions())?;
                dirs.push(dp.clone());
                stack.push((sp, dp));
            } else if meta.is_file() {
                let mut input = match File::open(&sp) {
                    Ok(f) => f,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                    Err(e) => return Err(e.into()),
                };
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
                        // R2: honour the configured cap even when the
                        // required sleep per chunk exceeds 200 ms: loop
                        // in short slices until the byte schedule catches
                        // up (still yielding to INSERT streams).
                        loop {
                            let remaining = rate_limit_delay(total, rate, started.elapsed());
                            if remaining.is_zero() {
                                break;
                            }
                            std::thread::sleep(remaining.min(Duration::from_millis(50)));
                            if crate::delete_sched::inserts_active() {
                                std::thread::yield_now();
                            }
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
///
/// A week age is a *duration* (`'2 weeks'` = 14 days before the
/// cutoff), not a calendar week bucket: tier moves and policies
/// compare partition ages against `now - age`, exactly like the
/// month (30d) and year (365d) approximations in this parser. The
/// ISO-Monday week grid therefore deliberately does not apply here
/// (issue #272 audit, 2026-12-22).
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

/// R5 speed fix: cheap first-two-words gate for [`parse_tier_statement`].
///
/// This runs on EVERY statement before the fast-INSERT path, so it
/// must not lowercase or tokenize the whole SQL text: a 2000-row
/// batch INSERT is ~70KB and tokenizing it allocated a `String` per
/// token (~16k tokens × 500 statements), which was the measured
/// batch-INSERT regression versus main (batch +6%, single/COPY
/// unaffected because their SQL is short / bypassed this path).
///
/// The gate mirrors the tokenizer's word boundaries (whitespace,
/// `;`, `,`, `'`, `"` delimit words; a `"`-quoted identifier counts
/// as a word, exactly as `tokenize_tier_sql` produces it) and only
/// admits the three tier prefixes. Anything else returns `None`
/// here with the same result the full parse would produce, having
/// touched only the first two words.
fn tier_prefix_word(bytes: &[u8], mut i: usize) -> Option<(&[u8], usize)> {
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    if i >= bytes.len() {
        return None;
    }
    match bytes[i] {
        b'"' => {
            let start = i + 1;
            let mut j = start;
            while j < bytes.len() && bytes[j] != b'"' {
                j += 1;
            }
            if j >= bytes.len() {
                return None;
            }
            Some((&bytes[start..j], j + 1))
        }
        b'\'' | b';' | b',' => None,
        _ => {
            let start = i;
            while i < bytes.len()
                && !bytes[i].is_ascii_whitespace()
                && !matches!(bytes[i], b';' | b',' | b'\'' | b'"')
            {
                i += 1;
            }
            Some((&bytes[start..i], i))
        }
    }
}

fn tier_prefix_eq(word: &[u8], kw: &[u8]) -> bool {
    word.len() == kw.len()
        && word
            .iter()
            .zip(kw.iter())
            .all(|(a, b)| a.eq_ignore_ascii_case(b))
}

fn has_tier_prefix(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let Some((w1, p1)) = tier_prefix_word(bytes, 0) else {
        return false;
    };
    let Some((w2, _)) = tier_prefix_word(bytes, p1) else {
        return false;
    };
    (tier_prefix_eq(w1, b"move")
        && (tier_prefix_eq(w2, b"partition") || tier_prefix_eq(w2, b"partitions")))
        || (tier_prefix_eq(w1, b"show") && tier_prefix_eq(w2, b"tiers"))
        || (tier_prefix_eq(w1, b"set") && tier_prefix_eq(w2, b"tier"))
}

/// Parse a tiering statement, or `None` when `sql` is not one (the
/// engine then runs its normal path). Malformed tiering-shaped input
/// (starts with MOVE/SHOW TIERS/SET TIER) is `Some(Err(..))`.
pub fn parse_tier_statement(sql: &str) -> Option<Result<TierStatement>> {
    let trimmed = sql.trim();
    // R5: only tier-shaped prefixes pay the full lowercase +
    // tokenize below; every other statement (INSERT/SELECT/...)
    // exits after inspecting its first two words.
    if !has_tier_prefix(trimmed) {
        return None;
    }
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
    fn any_move_in_progress_tracks_move_guards() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let hot = tmp.path().join("hot");
        fs::create_dir_all(&hot).expect("hot");
        let registry = TierRegistry::load(&hot, &[], true).expect("load registry");
        let date = Date::new(2026, 12, 11).expect("date");
        assert!(!registry.any_move_in_progress());
        {
            let guard = registry.begin_move(date).expect("begin move");
            assert!(registry.any_move_in_progress());
            // A second move for the same date is refused and must not
            // clear the first move's in-progress marker.
            let err = registry.begin_move(date).err().expect("duplicate move");
            assert!(err.to_string().contains("already in progress"), "{err}");
            assert!(registry.any_move_in_progress());
            drop(guard);
        }
        assert!(!registry.any_move_in_progress());
    }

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
    fn parse_age_weeks_is_a_duration() {
        // '2 weeks' as a tier age is a 14-day duration back from the
        // cutoff instant, never a Monday-bucket label (#272 audit).
        let s = parse_tier_statement("MOVE PARTITIONS OLDER THAN INTERVAL '2 weeks' TO TIER cold")
            .expect("some")
            .expect("ok");
        assert_eq!(
            s,
            TierStatement::MoveOlderThan {
                days: 14,
                tier: "cold".to_string(),
                table: None,
            }
        );
        let s = parse_tier_statement("set tier policy cold after '1 week';")
            .expect("some")
            .expect("ok");
        assert_eq!(s, TierStatement::SetPolicy(vec![("cold".to_string(), 7)]));
    }

    #[test]
    fn parse_malformed_tier_statement_errors() {
        assert!(parse_tier_statement("MOVE PARTITION 2024-01-05 WARM")
            .expect("some")
            .is_err());
    }

    #[test]
    fn parse_tier_prefix_gate_preserves_recognition() {
        // Multi-whitespace / tab / mixed-case forms the tokenizing
        // parser has always recognized must still parse.
        assert_eq!(
            parse_tier_statement("  SHOW\t  TIERS")
                .expect("some")
                .expect("ok"),
            TierStatement::ShowTiers
        );
        assert_eq!(
            parse_tier_statement("move\tpartition '2024-01-05' TO TIER cold;")
                .expect("some")
                .expect("ok"),
            TierStatement::MovePartition {
                date: Date::new(2024, 1, 5).expect("date"),
                tier: "cold".to_string()
            }
        );
        // A `"`-quoted identifier is a word token in the tokenizer,
        // so this shape was recognized before the R5 gate too.
        assert_eq!(
            parse_tier_statement("\"MOVE\" PARTITION '2024-01-05' TO TIER cold")
                .expect("some")
                .expect("ok"),
            TierStatement::MovePartition {
                date: Date::new(2024, 1, 5).expect("date"),
                tier: "cold".to_string()
            }
        );
        // Tier-shaped but tokenization fails (unterminated string):
        // still the malformed-tier-statement error, not a fallthrough.
        assert!(parse_tier_statement("MOVE PARTITION '2024-01-05")
            .expect("some")
            .is_err());
        // Near-miss prefixes are not tier statements.
        for sql in [
            "movepartition '2024-01-05'",
            "MOVE PARTITIONX '2024-01-05' TO TIER cold",
            "SHOW TIERSX",
            "SHOW esuyo_tiers",
            "SET tiers = 1",
            "'MOVE' PARTITION '2024-01-05' TO TIER cold",
            "INSERT INTO t VALUES (1)",
        ] {
            assert!(parse_tier_statement(sql).is_none(), "gate leak: {sql}");
        }
    }

    #[test]
    fn parse_tier_gate_rejects_large_insert_without_tokenizing() {
        // R5 regression shape: a batch INSERT must be rejected by the
        // first-two-words gate (its result is `None` either way; the
        // speed proof is the ABBA benchmark, this pins the result
        // and that no tier error leaks for non-tier SQL).
        let mut sql = String::from("INSERT INTO trades VALUES ");
        for i in 0..2000 {
            if i > 0 {
                sql.push(',');
            }
            sql.push_str(&format!(
                "('2026-12-11 10:00:{:02}','S{}',1.5,{})",
                i % 60,
                i % 100,
                i
            ));
        }
        assert!(parse_tier_statement(&sql).is_none());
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
    fn date_root_unconfigured_tier_fails_closed_343() {
        // #343: a date recorded in a tier with no root in this
        // registry must fail TierUnavailable naming tier + date —
        // never resolve to the hot root.
        let tmp = tempfile::tempdir().expect("tempdir");
        let hot = tmp.path().join("hot");
        fs::create_dir_all(&hot).expect("hot");
        let registry = TierRegistry::load(&hot, &[], true).expect("load hot-only registry");
        let date = Date::new(2026, 12, 11).expect("date");
        // Hot-only dates still resolve to the hot root.
        assert_eq!(
            registry.date_root(date).expect("hot date_root"),
            hot.join("2026.12.11")
        );
        // Programmatically record the date in an unconfigured tier
        // (normal opens refuse this state at load; the resolver is
        // the last line of defence).
        registry
            .locations
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(date, "cold".to_string());
        let err = registry
            .date_root(date)
            .expect_err("unconfigured tier must fail closed");
        assert!(
            matches!(err, Error::TierUnavailable(_)),
            "expected TierUnavailable, got {err:?}"
        );
        let msg = err.to_string();
        assert!(
            msg.contains("cold") && msg.contains("2026.12.11"),
            "error must name tier and date: {msg}"
        );
        let err = registry
            .tier_root_of_date(date)
            .expect_err("tier_root_of_date must fail closed");
        assert!(matches!(err, Error::TierUnavailable(_)), "{err:?}");
    }

    #[test]
    fn date_root_on_disk_unconfigured_tier_fails_closed_343() {
        // #343 (disk resolver): placement names `cold` but the
        // persisted `.tiers` has no cold root — fail closed instead
        // of returning the hot date dir.
        let tmp = tempfile::tempdir().expect("tempdir");
        let hot = tmp.path().join("hot");
        fs::create_dir_all(&hot).expect("hot");
        fs::write(
            hot.join(LOCATIONS_FILE),
            "# esuyo partition tiers (<date><TAB><tier>)\n2026.12.11\tcold\n",
        )
        .expect("write locations");
        let date = Date::new(2026, 12, 11).expect("date");
        let err = date_root_on_disk(&hot, date)
            .expect_err("disk resolver must fail closed for an unconfigured tier");
        assert!(
            matches!(err, Error::TierUnavailable(_)),
            "expected TierUnavailable, got {err:?}"
        );
        assert!(
            err.to_string().contains("cold") && err.to_string().contains("2026.12.11"),
            "error must name tier and date: {err}"
        );
        // An unrecorded date still resolves to the hot root.
        let other = Date::new(2026, 12, 12).expect("date");
        assert_eq!(
            date_root_on_disk(&hot, other).expect("hot date_root_on_disk"),
            hot.join("2026.12.12")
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
    fn rate_limit_delay_matches_byte_schedule() {
        // (total admitted bytes, rate B/s, elapsed, expected delay)
        let cases: &[(u64, u64, Duration, Duration)] = &[
            (0, 1000, Duration::ZERO, Duration::ZERO),
            (1000, 1000, Duration::ZERO, Duration::from_secs(1)),
            (
                1000,
                1000,
                Duration::from_millis(400),
                Duration::from_millis(600),
            ),
            (1000, 1000, Duration::from_secs(1), Duration::ZERO),
            // Ahead of schedule: never a negative (panic) delay.
            (1000, 1000, Duration::from_secs(2), Duration::ZERO),
            // Low caps: sub-second schedules stay exact.
            (512, 1024, Duration::ZERO, Duration::from_millis(500)),
            (1, 2, Duration::ZERO, Duration::from_millis(500)),
            (3, 2, Duration::from_secs(1), Duration::from_millis(500)),
            // One 256 KiB chunk at 1 KiB/s is 256 s of schedule.
            (256 * 1024, 1024, Duration::ZERO, Duration::from_secs(256)),
            // No cap configured: never delay.
            (u64::MAX, 0, Duration::ZERO, Duration::ZERO),
        ];
        for &(total, rate, elapsed, want) in cases {
            let got = rate_limit_delay(total, rate, elapsed);
            assert_eq!(got, want, "total={total} rate={rate} elapsed={elapsed:?}");
            if rate > 0 {
                // State invariant: after waiting the delay, the
                // admitted bytes are on schedule (never ahead).
                let admitted_by = rate as f64 * (elapsed + got).as_secs_f64();
                assert!(
                    total as f64 <= admitted_by + 1.0,
                    "total={total} admitted ahead of schedule after delay {got:?}"
                );
            }
        }
        // Fractional low-cap schedule: 1 byte at 3 B/s is 1/3 s.
        let d = rate_limit_delay(1, 3, Duration::ZERO);
        assert!(
            d > Duration::from_millis(333) && d < Duration::from_millis(334),
            "1 byte at 3 B/s must schedule ~1/3 s, got {d:?}"
        );
    }

    #[test]
    fn prefix_copy_tolerates_vanishing_entries_and_skips_transients() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let src = tmp.path().join("src");
        let dst = tmp.path().join("dst");
        fs::create_dir_all(&src).expect("src");
        // A slow first file keeps the copy walking its captured entry list
        // while the churn files below are removed.
        fs::write(src.join("aaa-big"), vec![7u8; 1_000_000]).expect("big");
        for i in 0..20 {
            fs::write(src.join(format!("churn-{i:02}")), b"x").expect("churn");
        }
        for transient in [
            ".attrs.tmp",
            "CURRENT.tmp",
            ".upd-9.bin.tmp",
            ".seal-tmp-gen-000001",
        ] {
            let p = src.join(transient);
            if transient.starts_with(".seal-") {
                fs::create_dir_all(&p).expect("seal dir");
                fs::write(p.join("f"), b"x").expect("seal file");
            } else {
                fs::write(&p, b"x").expect("transient file");
            }
        }
        assert!(is_transient_move_entry(".updated.tmp"));
        assert!(!is_transient_move_entry(".schema"));
        let src2 = src.clone();
        let dst2 = dst.clone();
        let deleter = std::thread::spawn(move || {
            // Wait until the copy has captured its entry list and started
            // writing the slow first file, then delete the churn files.
            let big_out = dst2.join("aaa-big");
            let deadline = Instant::now() + Duration::from_secs(10);
            while !big_out.exists() && Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(1));
            }
            std::thread::sleep(Duration::from_millis(20));
            for i in 0..20 {
                let _ = fs::remove_file(src2.join(format!("churn-{i:02}")));
            }
        });
        let copied = copy_tree_rate_limited(&src, &dst, 2_000_000).expect("copy");
        deleter.join().expect("deleter");
        assert_eq!(copied, 1_000_000, "only the stable file's bytes");
        assert_eq!(
            fs::read(dst.join("aaa-big")).expect("copied big").len(),
            1_000_000
        );
        for transient in [
            ".attrs.tmp",
            "CURRENT.tmp",
            ".upd-9.bin.tmp",
            ".seal-tmp-gen-000001",
        ] {
            assert!(
                fs::symlink_metadata(dst.join(transient)).is_err(),
                "transient {transient} must not be copied by the prefix pass"
            );
        }
    }

    #[test]
    fn transient_derived_state_temps_are_not_copied_into_snapshots() {
        for rel in [
            "2026.12.11/t/uq_t_a.sidx.tmp",
            "2026.12.11/t/c.gidx.tmp",
            "2026.12.11/t/c.parted.tmp",
            "2026.12.11/t/.attrs.tmp",
            "t.cluster.tmp",
            "t.primarykey.tmp",
            "2026.12.11/t/.manifest.tmp-1234-0",
            "trades.durable.tmp-1234-0",
        ] {
            assert!(is_tier_state_rel(rel), "{rel} must be skipped");
        }
        for rel in [
            "2026.12.11/t/uq_t_a.sidx",
            "2026.12.11/t/a",
            "2026.12.11/t/.manifest",
            "trades.durable",
            ".tier-move-1.journal",
            ".tier-locations",
        ] {
            if rel == ".tier-move-1.journal" || rel == ".tier-locations" {
                assert!(is_tier_state_rel(rel), "{rel} must be skipped");
            } else {
                assert!(!is_tier_state_rel(rel), "{rel} must be copied");
            }
        }
    }

    /// #433/#438: the background mover can be stopped (bounded)
    /// and the registry reports it down; a stopped mover does not
    /// run passes. #438 changes the respawn half of the original
    /// #433 expectation: a stop is the shutdown path, so once it
    /// has begun `ensure_mover_started` on THIS instance is a
    /// no-op (that respawn was the race that defeated shutdown).
    /// Re-opening in-process loads a fresh registry, and that
    /// instance's mover starts normally.
    #[test]
    fn mover_stop_bounded_stops_thread_and_ensure_respawns_433() {
        let dir = tempfile::tempdir().expect("tempdir");
        let registry = registry_with_warm(dir.path());
        // Never started: stop is an immediate success, and (being
        // the shutdown path) it is terminal for this instance.
        assert!(
            registry.stop_mover_bounded(Duration::from_secs(1)),
            "stop before start must succeed at once"
        );
        assert!(!registry.mover_running());
        registry.ensure_mover_started(3600, 0);
        assert!(
            !registry.mover_running(),
            "#438: ensure after a begun stop must not start a mover on this instance"
        );
        drop(registry);
        // Re-open-in-process: a fresh registry over the same roots
        // starts its mover normally.
        let registry = registry_with_warm(dir.path());
        registry.ensure_mover_started(3600, 0);
        assert!(registry.mover_running(), "mover thread must be running");
        let t0 = std::time::Instant::now();
        assert!(
            registry.stop_mover_bounded(Duration::from_secs(5)),
            "mover sleeping in its scan must stop well within the bound"
        );
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "interruptible sleep: stop took {:?}",
            t0.elapsed()
        );
        assert!(!registry.mover_running(), "mover must be down after stop");
        assert!(!registry.mover_pass_in_progress());
        // No respawn on the stopped instance (#438).
        registry.ensure_mover_started(3600, 0);
        assert!(!registry.mover_running(), "mover must stay down after stop");
        assert!(registry.stop_mover_bounded(Duration::from_secs(5)));
        assert!(!registry.mover_running());
    }

    /// #438: a concurrent `ensure_mover_started` (SET TIER POLICY
    /// on a live engine) racing `stop_mover_bounded` (shutdown)
    /// must never revive the mover or make the stop expire. N=20
    /// races, each on a fresh registry (a stop is terminal per
    /// instance). On the pre-fix tree the respawn path cleared
    /// the stop flag after the mover exited, so stops expired
    /// (review probe: 11 of 20 at a 200 ms bound) and shutdown
    /// panicked instead of completing.
    #[test]
    fn mover_start_racing_stop_cannot_revive_it_438() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut stops_ok = 0usize;
        let mut live_after_ok_stop = 0usize;
        for _ in 0..20 {
            let registry = registry_with_warm(dir.path());
            registry.ensure_mover_started(3600, 0);
            assert!(registry.mover_running(), "mover must be running");
            let r2 = Arc::clone(&registry);
            let respawn = std::thread::spawn(move || r2.ensure_mover_started(3600, 0));
            let ok = registry.stop_mover_bounded(Duration::from_secs(1));
            if ok {
                stops_ok += 1;
            }
            let _ = respawn.join();
            if ok && registry.mover_running() {
                live_after_ok_stop += 1;
            }
            // Clean up any thread a (pre-fix) revival left behind
            // before the next race; counts above use the first stop.
            let _ = registry.stop_mover_bounded(Duration::from_secs(5));
            assert!(
                !registry.mover_running(),
                "#438: mover must stay down once its stop has completed"
            );
        }
        eprintln!("438 RESULT N=20 stops_ok={stops_ok} live_after_ok_stop={live_after_ok_stop}");
        assert_eq!(live_after_ok_stop, 0, "#438: Ok stop left mover alive");
        assert_eq!(stops_ok, 20, "#438: stop expired under a racing start");
    }

    fn registry_with_warm(tmp: &Path) -> Arc<TierRegistry> {
        let hot = tmp.join("hot");
        let warm = tmp.join("warm");
        fs::create_dir_all(&hot).expect("hot");
        fs::create_dir_all(&warm).expect("warm");
        TierRegistry::load(&hot, &[("warm".to_string(), warm)], true).expect("load registry")
    }

    fn wait_for_move_wanted(registry: &TierRegistry, date: Date) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            if crate::lock(&registry.write_state)
                .move_wanted
                .contains(&date)
            {
                return;
            }
            assert!(Instant::now() < deadline, "move_wanted never set");
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    /// Deterministic finalization gate (barriers/channels, no sleeps
    /// for ordering): a writer holding a guard blocks finalization;
    /// a writer arriving after `move_wanted` queues behind the
    /// mover, and is admitted only after the fence opens. Event
    /// order on one channel pins the ordering.
    #[test]
    fn finalization_gate_queues_new_writers_until_fence_opens() {
        use std::sync::mpsc;
        let tmp = tempfile::tempdir().expect("tempdir");
        let registry = registry_with_warm(tmp.path());
        let date = Date::new(2026, 12, 11).expect("date");

        // Writer A holds an active write guard.
        let (a_tx, a_rx) = mpsc::channel::<()>();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let a = {
            let registry = Arc::clone(&registry);
            std::thread::spawn(move || {
                let guard = registry.begin_write(date).expect("A begin_write");
                a_tx.send(()).expect("A acquired signal");
                release_rx.recv().expect("A release signal");
                drop(guard);
            })
        };
        a_rx.recv_timeout(Duration::from_secs(10))
            .expect("writer A must acquire");

        #[derive(Debug, PartialEq)]
        enum Ev {
            FinalizeDone,
            FenceOpen,
            BAcquired,
        }
        let (ev_tx, ev_rx) = mpsc::channel::<Ev>();
        let (open_tx, open_rx) = mpsc::channel::<()>();
        let mover = {
            let registry = Arc::clone(&registry);
            let ev_tx = ev_tx.clone();
            std::thread::spawn(move || {
                let mut guard = registry.begin_move(date).expect("begin_move");
                guard
                    .begin_finalize_within(Duration::from_secs(10))
                    .expect("finalize must drain once A releases");
                ev_tx.send(Ev::FinalizeDone).expect("finalize event");
                open_rx.recv().expect("open signal");
                // Send FenceOpen BEFORE waking writers: the wakeup in
                // `open_writer_fence` can admit writer B (and let it
                // log BAcquired) before this thread gets to send, so
                // event order after the wakeup is not an invariant
                // (#243 review F1). Announcing first makes the
                // observed order deterministic.
                ev_tx.send(Ev::FenceOpen).expect("fence-open event");
                guard.open_writer_fence();
                drop(guard);
            })
        };
        let (b_tx, b_rx) = mpsc::channel::<()>();
        let waiter = {
            let registry = Arc::clone(&registry);
            std::thread::spawn(move || {
                // Start only after the mover has set `move_wanted`:
                // a writer arriving earlier legitimately acquires.
                b_rx.recv().expect("B start signal");
                let guard = registry.begin_write(date).expect("B begin_write");
                ev_tx.send(Ev::BAcquired).expect("B acquired event");
                drop(guard);
            })
        };

        wait_for_move_wanted(&registry, date);
        b_tx.send(()).expect("start writer B");
        // While A holds its guard, finalization cannot have drained
        // and B cannot have been admitted: both are impossible by
        // the gate invariant, not by timing.
        assert!(
            ev_rx.try_recv().is_err(),
            "no gate event may fire while writer A holds its guard"
        );
        release_tx.send(()).expect("release A");
        assert_eq!(
            ev_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("finalize must complete after drain"),
            Ev::FinalizeDone
        );
        // `moving` now holds the date: B is still queued (again an
        // invariant, checked without waiting).
        assert!(
            ev_rx.try_recv().is_err(),
            "writer B must stay queued while the fence is moving"
        );
        open_tx.send(()).expect("open the fence");
        assert_eq!(
            ev_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("fence-open event"),
            Ev::FenceOpen
        );
        assert_eq!(
            ev_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("B must acquire after the fence opens"),
            Ev::BAcquired
        );
        a.join().expect("writer A thread");
        mover.join().expect("mover thread");
        waiter.join().expect("writer B thread");
    }

    /// Bounded drain: a writer that never drops its guard makes
    /// finalization fail with a retryable error (never a wedge),
    /// `move_wanted` is cleared, and a queued writer is released.
    #[test]
    fn finalization_bounded_wait_fails_cleanly_and_releases_writers() {
        use std::sync::mpsc;
        let tmp = tempfile::tempdir().expect("tempdir");
        let registry = registry_with_warm(tmp.path());
        let date = Date::new(2026, 12, 11).expect("date");
        let held = registry.begin_write(date).expect("held guard");

        #[derive(Debug, PartialEq)]
        enum Ev {
            FinalizeErr(String),
            BAcquired,
        }
        let (ev_tx, ev_rx) = mpsc::channel::<Ev>();
        let mover = {
            let registry = Arc::clone(&registry);
            let ev_tx = ev_tx.clone();
            std::thread::spawn(move || {
                let mut guard = registry.begin_move(date).expect("begin_move");
                let err = guard
                    .begin_finalize_within(Duration::from_millis(150))
                    .expect_err("drain must time out while guard is held");
                ev_tx
                    .send(Ev::FinalizeErr(err.to_string()))
                    .expect("err event");
                drop(guard);
            })
        };
        let (b_tx, b_rx) = mpsc::channel::<()>();
        let waiter = {
            let registry = Arc::clone(&registry);
            std::thread::spawn(move || {
                b_rx.recv().expect("B start signal");
                let guard = registry.begin_write(date).expect("B begin_write");
                ev_tx.send(Ev::BAcquired).expect("B acquired event");
                drop(guard);
            })
        };

        wait_for_move_wanted(&registry, date);
        b_tx.send(()).expect("start writer B");
        // B cannot be admitted yet: the mover's timeout path (which
        // clears `move_wanted` and wakes B) has not run — it fires
        // only at the 150 ms bound, and this checks immediately
        // after B starts. (Invariant, not a timing hope.)
        assert!(
            ev_rx.try_recv().is_err(),
            "writer B must stay queued while the bounded wait runs"
        );
        // After the timeout path wakes B, B's acquisition event and
        // the mover's error event race on the channel (the wakeup
        // precedes the mover's send by construction), so accept
        // either order and assert both events arrive (#243).
        let mut saw_err = false;
        let mut saw_b = false;
        for _ in 0..2 {
            match ev_rx
                .recv_timeout(Duration::from_secs(10))
                .expect("bounded wait must fail, not wedge")
            {
                Ev::FinalizeErr(msg) => {
                    assert!(msg.contains("timed out"), "err must say timed out: {msg}");
                    assert!(msg.contains("retry"), "err must be retryable: {msg}");
                    saw_err = true;
                }
                Ev::BAcquired => saw_b = true,
            }
        }
        assert!(
            saw_err && saw_b,
            "need both events (err={saw_err}, b={saw_b})"
        );
        drop(held);
        mover.join().expect("mover thread");
        waiter.join().expect("writer B thread");
        assert!(!registry.any_move_in_progress());
    }

    /// Starvation: continuous writers (acquire/drop in a tight loop)
    /// cannot starve finalization — writers arriving after
    /// `move_wanted` queue, in-flight writers drain, and the move
    /// finalizes well within the bound.
    #[test]
    fn continuous_writers_do_not_starve_finalization() {
        use std::sync::atomic::AtomicUsize;
        let tmp = tempfile::tempdir().expect("tempdir");
        let registry = registry_with_warm(tmp.path());
        let date = Date::new(2026, 12, 11).expect("date");
        let stop = Arc::new(AtomicBool::new(false));
        let acquisitions = Arc::new(AtomicUsize::new(0));
        let mut writers = Vec::new();
        for _ in 0..8 {
            let registry = Arc::clone(&registry);
            let stop = Arc::clone(&stop);
            let acquisitions = Arc::clone(&acquisitions);
            writers.push(std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    let guard = registry.begin_write(date).expect("writer guard");
                    acquisitions.fetch_add(1, Ordering::SeqCst);
                    drop(guard);
                }
            }));
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        while acquisitions.load(Ordering::SeqCst) == 0 {
            assert!(Instant::now() < deadline, "writers never ran");
            std::thread::sleep(Duration::from_millis(1));
        }
        let mut guard = registry.begin_move(date).expect("begin_move");
        let started = Instant::now();
        guard
            .begin_finalize_within(Duration::from_secs(10))
            .expect("finalization must not starve under continuous writers");
        assert!(
            started.elapsed() < Duration::from_secs(10),
            "finalization took {:?}",
            started.elapsed()
        );
        stop.store(true, Ordering::SeqCst);
        guard.open_writer_fence();
        drop(guard);
        for w in writers {
            w.join().expect("writer thread");
        }
        assert!(acquisitions.load(Ordering::SeqCst) > 0);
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
