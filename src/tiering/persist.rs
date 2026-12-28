use super::*;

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

pub(super) fn tier_unavailable(msg: impl Into<String>) -> Error {
    Error::TierUnavailable(msg.into())
}

#[derive(Debug, Clone)]
pub(super) struct JournalFields {
    pub(super) date: Date,
    pub(super) from: String,
    pub(super) to: String,
    pub(super) staging: String,
    pub(super) phase: String,
}

pub(super) fn parse_journal_file(path: &Path) -> Result<JournalFields> {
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

pub(super) fn remove_file_if_exists(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(Error::Io(e)),
    }
}

pub(super) fn remove_dir_all_if_exists(path: &Path) -> Result<()> {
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

pub(super) fn normalize_tier_name(name: &str) -> Result<String> {
    let lower = name.trim().to_ascii_lowercase();
    if !valid_tier_name(&lower) {
        return Err(Error::InvalidName(format!(
            "invalid tier name {name:?} (expected [a-z0-9_-]{{1,32}})"
        )));
    }
    Ok(lower)
}

pub(super) fn tier_error(msg: impl Into<String>) -> Error {
    Error::Repl(format!("tiering: {}", msg.into()))
}

pub(super) fn storage_full(msg: impl Into<String>) -> Error {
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

pub(super) fn tier_fault_checkpoint(name: &'static str) -> Result<()> {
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

pub(super) fn is_injected_fault(e: &Error) -> bool {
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
pub(super) static DISK_TIER_GEN: AtomicU64 = AtomicU64::new(0);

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
pub(super) fn live_date_dirs_from(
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
            // #514 round 3: a date dir carrying its own `.lock`
            // is a nested inner root, not a live date dir of this
            // root — never resolve partitions (or ALTER/RENAME
            // recovery targets) through it. (Checked only for
            // date-named entries — the only ones returned — so
            // bulk non-date dirs cost no extra syscall, S1.)
            if crate::partition::dir_has_own_lock(&path) {
                continue;
            }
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
    // #514: the per-root owner lock file (`<root>/.lock`, also the
    // hot root's) is node-local live state, never backup input.
    rel == ".lock"
        || rel.split(['/', '\\']).any(|c| c == ".lock")
        || rel == TIERS_FILE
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
pub(super) fn canonical_or_absolute(path: &Path) -> PathBuf {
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

pub(super) fn is_within(path: &Path, root: &Path) -> bool {
    path.starts_with(root)
}

/// Resolve a tier root to an absolute, symlink-safe path (M1/M2):
/// require an absolute path, reject a symlinked root itself, and
/// canonicalize the deepest existing ancestor before re-appending the
/// not-yet-existing suffix. That way a symlinked ancestor pointing into
/// the hot root cannot hide an overlap with `warm` not yet created.
pub(super) fn absolute_tier_root(path: &Path) -> Result<PathBuf> {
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
