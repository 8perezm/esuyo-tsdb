use super::*;

/// Arm/disarm the backup-file fsync fault on the calling thread: the
/// next backup file sync fails with a simulated disk-full error and
/// the hook auto-disarms. Test/fault-inject only.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_backup_sync_fault(on: bool) {
    BACKUP_SYNC_FAULT.with(|c| c.set(on));
}

#[cfg(any(test, feature = "fault-inject"))]
pub(super) fn backup_sync_check() -> OpsResult<()> {
    if BACKUP_SYNC_FAULT.with(|c| c.replace(false)) {
        return Err(OpsError::Io(std::io::Error::new(
            std::io::ErrorKind::StorageFull,
            "injected backup file sync failure (simulated ENOSPC)",
        )));
    }
    Ok(())
}

#[cfg(not(any(test, feature = "fault-inject")))]
pub(super) fn backup_sync_check() -> OpsResult<()> {
    Ok(())
}

// ---------------------------------------------------------------------------
// Backup destination locking (MED-1), staging sweep (LOW-2), file
// modes (LOW-3)
// ---------------------------------------------------------------------------

/// Scoped per-destination backup lock: concurrent backups to the
/// same destination are **refused** with a clear error (never queued
/// behind the winner, never allowed to run alongside it), both
/// within this process (a process-global mutex map keyed by
/// resolved-lexical path, entries live forever) and across
/// processes (an OS file lock on the sibling lock file
/// `.<dest-name>.backup-lock`, taken non-blocking). A refused
/// backup writes nothing and deletes nothing, so a failing sibling
/// can never delete a completed backup — the failure cleanups in
/// the backup paths only ever remove trees this run created while
/// holding the lock.
///
/// The sibling lock file is deliberately never deleted on release:
/// unlinking a flock file while a contender holds an open fd on it
/// would let a third process lock a freshly created inode
/// concurrently with the contender. It is a small empty file next
/// to the backup directory.
pub(super) struct DestLock<'a> {
    #[allow(dead_code)] // held for the Drop side effect (unlock)
    guard: std::sync::MutexGuard<'a, ()>,
    #[allow(dead_code)] // held for the OS lock; closing releases it
    file: fs::File,
}

/// Sibling lock-file path guarding backups to `dest` across
/// processes: `.<dest-name>.backup-lock` in the destination's
/// parent directory (created on demand).
pub(super) fn backup_dest_lock_path(dest: &Path) -> PathBuf {
    let parent = dest
        .parent()
        .map(|p| p.to_path_buf())
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| PathBuf::from("."));
    let name = dest
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "backup".to_string());
    parent.join(format!(".{name}.backup-lock"))
}

pub(super) fn lock_backup_dest(dest: &Path) -> OpsResult<DestLock<'static>> {
    // SAFETY of the 'static transmute: the per-destination
    // `Arc<Mutex<()>>` is stored in the global map forever (entries
    // are never removed), so the lock it points to outlives every
    // guard. The map mutex is only held long enough to clone the
    // Arc.
    static DEST_LOCKS: std::sync::OnceLock<
        std::sync::Mutex<std::collections::HashMap<PathBuf, Arc<std::sync::Mutex<()>>>>,
    > = std::sync::OnceLock::new();
    let map = DEST_LOCKS.get_or_init(|| std::sync::Mutex::new(Default::default()));
    let key = resolved_lexical(dest);
    let arc = {
        let mut g = map.lock().unwrap_or_else(|p| p.into_inner());
        g.entry(key)
            .or_insert_with(|| Arc::new(std::sync::Mutex::new(())))
            .clone()
    };
    let guard = match arc.try_lock() {
        Ok(g) => g,
        Err(std::sync::TryLockError::WouldBlock) => {
            return Err(invalid(format!(
                "backup destination {} is already in use by another backup in this process; \
                 wait for it to finish or choose a different destination",
                dest.display()
            )));
        }
        Err(std::sync::TryLockError::Poisoned(p)) => p.into_inner(),
    };
    // Cross-process half: flock the sibling lock file. A separate
    // server/CLI process backing up to the same destination gets a
    // refusal here instead of interleaving writes into the tree (and
    // its failure cleanup deleting the winner's output).
    let lock_path = backup_dest_lock_path(dest);
    if let Some(parent) = lock_path.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&lock_path)?;
    match file.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => {
            return Err(invalid(format!(
                "backup destination {} is already in use by another backup process \
                 (destination lock {}); wait for it to finish or choose a different \
                 destination",
                dest.display(),
                lock_path.display()
            )));
        }
        Err(std::fs::TryLockError::Error(e)) => return Err(OpsError::Io(e)),
    }
    let guard: std::sync::MutexGuard<'static, ()> = unsafe {
        std::mem::transmute::<std::sync::MutexGuard<'_, ()>, std::sync::MutexGuard<'static, ()>>(
            guard,
        )
    };
    Ok(DestLock { guard, file })
}

/// Hidden sibling staging directory for a backup to `dest`:
/// `.<dest-name>.staging-<pid>-<millis>` in the destination's parent
/// (same filesystem, so the publish rename is atomic). Leftovers of
/// a killed run are recognised by [`cleanup_orphan_backup_staging`].
fn backup_staging_dir(dest: &Path) -> PathBuf {
    // A process counter rides along with pid+millis: the online
    // path allocates its snapshot staging and its publish staging
    // back-to-back, usually inside the same millisecond, and the
    // two must never collide (the exists-loop below only sees
    // directories already created on disk).
    static STAGING_COUNTER: AtomicU64 = AtomicU64::new(0);
    let base = dest
        .parent()
        .map(|p| p.to_path_buf())
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| PathBuf::from("."));
    let name = dest
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "backup".to_string());
    let n = STAGING_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut cand = base.join(format!(
        ".{name}.staging-{}-{}-{n}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0)
    ));
    let mut k = 0;
    while cand.exists() {
        k += 1;
        cand = base.join(format!(".{name}.staging-{}-{k}", std::process::id()));
    }
    cand
}

/// Provenance marker written FIRST inside every backup staging
/// tree this build creates. Cleanup never infers "this is one of
/// ours" from a directory's shape: a staging sibling is swept only
/// when its name is exactly `.<dest-name>.staging-<pid>-…` for the
/// destination being retried, the pid in the name is dead, and the
/// marker inside is a regular (non-symlink) file whose magic
/// header, pid and destination all match. Anything absent or
/// ambiguous is left untouched and the retry refuses instead —
/// deleting a user's directory is never the price of un-wedging a
/// retry. The marker is removed before publish, so a published
/// backup is byte-for-byte the tree earlier builds produce (the
/// manifest digest never covers it, and older verify/restore code
/// never sees it).
fn write_backup_staging_marker(staging: &Path, dest: &Path) -> OpsResult<()> {
    use std::io::Write;
    create_dir_0700(staging)?;
    let dest_s: String = dest
        .display()
        .to_string()
        .chars()
        .map(|c| {
            if c == '\n' || c == '\r' || c == '\t' {
                '?'
            } else {
                c
            }
        })
        .collect();
    let body = format!(
        "{BACKUP_STAGING_MARKER_MAGIC}\npid={}\ndest={dest_s}\n",
        std::process::id()
    );
    let path = staging.join(BACKUP_STAGING_MARKER_NAME);
    let mut f = fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&path)?;
    f.write_all(body.as_bytes())?;
    f.sync_all()?;
    drop(f);
    set_file_mode_0600(&path);
    Ok(())
}

/// Whether `staging` carries a valid provenance marker for exactly
/// `dest` and `pid` (see [`write_backup_staging_marker`]).
fn backup_staging_marker_matches(staging: &Path, dest: &Path, pid: u64) -> bool {
    let path = staging.join(BACKUP_STAGING_MARKER_NAME);
    let Ok(meta) = fs::symlink_metadata(&path) else {
        return false;
    };
    if meta.file_type().is_symlink() || !meta.is_file() {
        return false;
    }
    let Ok(text) = fs::read_to_string(&path) else {
        return false;
    };
    let mut lines = text.lines();
    if lines.next() != Some(BACKUP_STAGING_MARKER_MAGIC) {
        return false;
    }
    let mut pid_ok = false;
    let mut dest_ok = false;
    for line in lines {
        if let Some(v) = line.strip_prefix("pid=") {
            pid_ok = v.trim().parse::<u64>() == Ok(pid);
        } else if let Some(v) = line.strip_prefix("dest=") {
            dest_ok = v == dest.display().to_string()
                || resolved_lexical(Path::new(v)) == resolved_lexical(dest);
        }
    }
    pid_ok && dest_ok
}

/// Map a `crate::Error` from a strict directory sync (issue #418)
/// onto `OpsError` (directory syncs fail with `Error::Io`).
fn partition_io(e: crate::Error) -> OpsError {
    match e {
        crate::Error::Io(i) => OpsError::Io(i),
        other => OpsError::Io(std::io::Error::other(other.to_string())),
    }
}

/// Publish a verified staging tree onto `dest` with one rename.
/// The caller holds the destination lock and has already verified
/// the staging tree (manifest fsynced inside it). Precondition
/// re-checked here: `dest` is absent or a zero-entry directory
/// (for a backup destination a lone root `.lock` counts as an
/// entry and refuses) — such an empty placeholder is removed
/// first so the rename lands on a free name on every platform. A
/// destination carrying a manifest (a complete backup) is never
/// removed: the re-check refuses it. The parent directory is
/// synced after the rename so the published name is durable.
fn publish_backup_staging(staging: &Path, dest: &Path) -> OpsResult<()> {
    ensure_target_available(dest)?;
    // Drop the provenance marker before the rename: it exists only
    // to prove ownership of a not-yet-published staging tree, and
    // a published backup must keep the exact on-disk shape (and
    // manifest digest) earlier builds produce.
    match fs::remove_file(staging.join(BACKUP_STAGING_MARKER_NAME)) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(OpsError::Io(e)),
    }
    match fs::symlink_metadata(dest) {
        Ok(meta) => {
            if meta.file_type().is_symlink() {
                return Err(invalid(format!(
                    "target {} is a symbolic link (symlink); refusing to \
                     replace it — choose a real directory path",
                    dest.display()
                )));
            }
            // `ensure_target_available` above passed, so this is a
            // zero-entry placeholder directory. `remove_dir` (not
            // `remove_dir_all`) is deliberate: it fails rather than
            // deleting anything if an entry appeared after the
            // re-check, so publish can never delete a pre-existing
            // destination entry such as a lone root `.lock`.
            fs::remove_dir(dest)?;
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(OpsError::Io(e)),
    }
    // Issue #418 audit: journal every directory entry in the
    // verified staging tree before the publish rename, and journal
    // the published name strictly after it — a "successful" backup
    // whose tree entries were never fsynced could lose whole date
    // directories on power loss.
    crate::partition::sync_tree_dirs(staging).map_err(partition_io)?;
    fs::rename(staging, dest)?;
    if let Some(parent) = dest.parent().filter(|p| !p.as_os_str().is_empty()) {
        crate::partition::sync_dir(parent).map_err(partition_io)?;
    }
    Ok(())
}

// There is deliberately no sweep of the destination itself.
// A pre-existing tree at the destination — a complete backup, a
// partial tree left by a direct-write build that predates
// staging, or a user directory that merely contains a `data/`
// subdirectory — cannot be told apart by shape, and deleting it
// would destroy user data. Such a destination is refused by
// `ensure_target_available` with a message telling the user to
// remove it themselves; the cost is one manual delete after an
// upgrade for trees wedged by the old direct-write builds,
// which is far cheaper than deleting a user path. Only staging
// siblings positively provenanced by
// `write_backup_staging_marker` are ever swept (see
// `cleanup_orphan_backup_staging`).

/// Unique suffix for temp names (manifest tmp, archive tmp): pid +
/// wall-clock nanos + a process counter, so concurrent backups in
/// one server never share a temp path (MED-1).
pub(super) fn unique_tmp_suffix() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    format!("{}-{nanos:x}-{n}", std::process::id())
}

/// Whether `pid` is a live process (unix `kill(pid, 0)`); on
/// non-unix targets conservatively reports "alive" so orphan
/// staging is never swept speculatively there.
fn pid_alive(pid: u64) -> bool {
    #[cfg(unix)]
    {
        if pid == 0 || pid > i32::MAX as u64 {
            return false;
        }
        let rc = unsafe { libc::kill(pid as i32, 0) };
        if rc == 0 {
            return true;
        }
        let err = std::io::Error::last_os_error();
        // EPERM means the process exists but is owned by someone else.
        err.raw_os_error() != Some(libc::ESRCH)
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        true
    }
}

/// Sweep orphan backup staging trees for one destination:
/// entries in `parent` named exactly
/// `.<dest-name>.staging-<pid>-<suffix>` whose pid is dead AND
/// which carry a valid provenance marker for this destination
/// and pid (see [`write_backup_staging_marker`]) are leftovers
/// of a killed backup — remove them. Everything else is
/// untouched: a staging-shaped name alone proves nothing (a
/// user's hidden directory can look like that), a marker with a
/// missing/wrong pid or destination proves nothing, symlinked
/// entries are never followed, and live-pid entries belong to a
/// concurrent backup that must not be disturbed. An unswept
/// orphan is a space leak, never a wedged destination (the
/// destination itself stays absent), so refusing to sweep is
/// always the safe side. Best-effort: sweep failures never fail
/// the caller's operation. The caller must hold the destination
/// lock.
pub fn cleanup_orphan_backup_staging(parent: &Path, dest: &Path) {
    let dest_name = dest
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "backup".to_string());
    let prefix = format!(".{dest_name}.staging-");
    let Ok(entries) = fs::read_dir(parent) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some(rest) = name.strip_prefix(&prefix) else {
            continue;
        };
        let pid_digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
        if pid_digits.is_empty() || !rest[pid_digits.len()..].starts_with('-') {
            continue;
        }
        let Ok(pid) = pid_digits.parse::<u64>() else {
            continue;
        };
        if pid == 0 || pid == u64::from(std::process::id()) || pid_alive(pid) {
            continue;
        }
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() || !meta.is_dir() {
            continue;
        }
        if !backup_staging_marker_matches(&path, dest, pid) {
            continue;
        }
        let _ = fs::remove_dir_all(&path);
    }
}

/// Tighten a file's mode to `0600` (unix; no-op elsewhere). Backup
/// trees hold full data copies, so they must not follow a permissive
/// process umask into world-readability (LOW-3).
pub(super) fn set_file_mode_0600(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
}

/// Tighten a directory's mode to `0700` (unix; no-op elsewhere).
fn set_dir_mode_0700(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(path, fs::Permissions::from_mode(0o700));
    }
    #[cfg(not(unix))]
    {
        let _ = path;
    }
}

/// `create_dir_all` with `0700` on every directory it creates
/// (pre-existing directories keep their mode — only the tree this
/// backup creates is tightened recursively by
/// [`tighten_tree_modes`] where a whole tree is produced at once).
pub(super) fn create_dir_0700(path: &Path) -> OpsResult<()> {
    fs::create_dir_all(path)?;
    set_dir_mode_0700(path);
    Ok(())
}

/// Recursively set `0700` on directories and `0600` on files under
/// `root` (inclusive). Used on freshly produced backup/restore
/// trees so shipped modes never depend on the server umask (LOW-3).
fn tighten_tree_modes(root: &Path) {
    fn visit(dir: &Path) {
        set_dir_mode_0700(dir);
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let p = entry.path();
            if p.is_dir() {
                visit(&p);
            } else if p.is_file() {
                set_file_mode_0600(&p);
            }
        }
    }
    if root.is_dir() {
        visit(root);
    }
}

// ---------------------------------------------------------------------------
// Backup / restore (stopped data directory)
// ---------------------------------------------------------------------------

/// File name of the data-directory advisory lock at a data root
/// (`<root>/.lock`, see [`crate::Database::lock_data_dir`]). It is
/// lock state, not data: backups neither copy it nor count it.
pub(super) const DATA_DIR_LOCK_NAME: &str = ".lock";
/// Subdirectory of a backup directory holding the copied tree.
pub const BACKUP_DATA_DIR: &str = "data";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupReport {
    pub dest: PathBuf,
    pub files: usize,
    pub bytes: u64,
    /// WAL position (blocked-durable applied seq) an online backup
    /// was cut at; `None` for offline backups.
    pub wal_seq: Option<u64>,
    pub term: Option<u64>,
    /// SHA-256 hex of the manifest file bytes as written (the
    /// completion marker renamed in last). Pin this value outside
    /// the backup directory: it is the reference a later `verify`
    /// output can be compared against, because every digest stored
    /// *inside* the backup directory is recomputable by anyone who
    /// can rewrite the whole directory.
    pub manifest_sha256: String,
    /// Column files verified against their `.checksums` sidecar at
    /// backup time (prefix CRC matched the recorded checkpointed
    /// length).
    pub source_verified_files: usize,
    /// Partition directories with no `.checksums` sidecar (never
    /// checkpointed/sealed, or pre-F3 trees): shipped unverified.
    pub source_unverified_partitions: usize,
    /// Column files only partially verified against their sidecar:
    /// the recorded prefix matched but bytes beyond the recorded
    /// (checkpointed) length were not covered (stale sidecar tail /
    /// post-checkpoint appends), or the file has no sidecar entry at
    /// all (stale sidecar missing the entry). Reported honestly so
    /// `source_verified_files` is never read as full coverage
    /// (round-5 MED-2).
    pub source_partially_verified_files: usize,
    /// Bytes actually verified (sum of recorded prefix lengths whose
    /// CRC matched).
    pub source_verified_bytes: u64,
    /// Total bytes of the examined column files (actual lengths;
    /// for a missing recorded file, its recorded length). Compare
    /// with `source_verified_bytes` for coverage.
    pub source_total_bytes: u64,
    /// Source column files that failed their sidecar check. Empty
    /// unless the backup was taken with allow-corrupt; each entry is
    /// `"<rel> (<detail>)"` and is also recorded in the manifest.
    pub source_corrupt_files: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreReport {
    pub dest: PathBuf,
    pub files: usize,
    pub bytes: u64,
    /// WAL position the backup was cut at (manifest `wal_seq`):
    /// the restored tree's applied/synced sequence. `None` for
    /// offline backups, whose tree is a faithful copy of a stopped
    /// directory (its own `.repl_state`/WAL come along and replay
    /// on open advances `applied_seq` from there).
    pub wal_seq: Option<u64>,
    /// Manifest SHA-256 of the source backup's leaf manifest, as
    /// recomputed at restore time (see [`BackupReport::manifest_sha256`]).
    pub manifest_sha256: String,
}

/// Per-table logical statistics recorded in a v2 manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableStat {
    pub name: String,
    pub rows: u64,
    /// CRC32C over the sorted text rows of the table.
    pub crc: u32,
}

/// Lexically absolute, normalised form of `path` (no filesystem
/// access): relative paths are rooted at the current directory and
/// `.`/`..` components are folded. Used only for overlap checks
/// between source and destination.
fn absolute_lexical(path: &Path) -> PathBuf {
    let joined = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(path)
    };
    let mut out = PathBuf::new();
    for comp in joined.components() {
        match comp {
            Component::RootDir => out.push("/"),
            Component::Prefix(p) => out.push(p.as_os_str()),
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            Component::Normal(c) => out.push(c),
        }
    }
    out
}

fn path_has_prefix(path: &Path, prefix: &Path) -> bool {
    let p: Vec<_> = path.components().collect();
    let pre: Vec<_> = prefix.components().collect();
    p.len() >= pre.len() && p.iter().zip(pre.iter()).all(|(a, b)| a == b)
}

/// `absolute_lexical` plus symlink resolution of the longest
/// existing prefix (the remaining suffix is appended lexically), so
/// a destination symlinked into the source tree is still detected
/// as overlapping.
pub(super) fn resolved_lexical(path: &Path) -> PathBuf {
    let abs = absolute_lexical(path);
    let mut prefix = abs.clone();
    let mut suffix: Vec<std::ffi::OsString> = Vec::new();
    while !prefix.exists() {
        match prefix.file_name() {
            Some(name) => {
                suffix.push(name.to_os_string());
                prefix.pop();
            }
            None => break,
        }
    }
    let mut out = fs::canonicalize(&prefix).unwrap_or(prefix);
    for part in suffix.iter().rev() {
        out.push(part);
    }
    out
}

fn check_no_overlap(a: &Path, b: &Path, what_a: &str, what_b: &str) -> OpsResult<()> {
    let (a, b) = (resolved_lexical(a), resolved_lexical(b));
    if a == b {
        return Err(invalid(format!("{what_a} and {what_b} are the same path")));
    }
    if path_has_prefix(&a, &b) {
        return Err(invalid(format!("{what_a} is inside {what_b}")));
    }
    if path_has_prefix(&b, &a) {
        return Err(invalid(format!("{what_b} is inside {what_a}")));
    }
    Ok(())
}

/// Whether `path` is the data-directory lock file at the root of
/// the tree being walked (`<root>/.lock`).
pub(super) fn is_root_lock_file(path: &Path) -> bool {
    path.file_name()
        .map(|n| n == DATA_DIR_LOCK_NAME)
        .unwrap_or(false)
        && fs::symlink_metadata(path)
            .map(|m| m.is_file() && !m.file_type().is_symlink())
            .unwrap_or(false)
}

/// Refuse a target that exists and is not an empty directory.
/// For a backup destination ANY pre-existing entry counts,
/// including a root `.lock` file: a backup holds the source lock
/// and a sibling destination lock, never `<dest>/.lock`, so a
/// lone `.lock` in a backup destination is somebody else's file,
/// never this run's placeholder — publish must not delete it.
fn ensure_target_available(dest: &Path) -> OpsResult<()> {
    ensure_target_available_inner(dest, false)
}

/// Restore counterpart of [`ensure_target_available`]: a lone
/// root `.lock` file does not count as data here, because
/// `lock_for_offline` may have just created it under the target
/// lock (and a pre-existing unlocked `.lock` in an otherwise
/// empty directory is lock state, not data). Any other entry —
/// including `.lock` as a directory or symlink, or `.lock` beside
/// another entry — still refuses the restore untouched.
fn ensure_restore_target_available(dest: &Path) -> OpsResult<()> {
    ensure_target_available_inner(dest, true)
}

fn ensure_target_available_inner(dest: &Path, allow_lone_lock: bool) -> OpsResult<()> {
    // `symlink_metadata`, never `metadata`: a symlink destination
    // must be refused as a symlink, not silently followed (and
    // certainly never unlinked/replaced over the user's tree).
    match fs::symlink_metadata(dest) {
        Ok(m) => {
            if m.file_type().is_symlink() {
                return Err(invalid(format!(
                    "target {} is a symbolic link (symlink); refusing to \
                     use it as a backup or restore destination — choose a \
                     real directory path",
                    dest.display()
                )));
            }
            if !m.is_dir() {
                return Err(invalid(format!(
                    "target {} exists and is not a directory",
                    dest.display()
                )));
            }
            for entry in fs::read_dir(dest)? {
                let path = entry?.path();
                if allow_lone_lock && is_root_lock_file(&path) {
                    continue;
                }
                return Err(invalid(format!(
                    "refusing to overwrite non-empty target {}: remove it \
                     yourself if it is an incomplete backup or a directory \
                     you no longer need — a backup never deletes a \
                     pre-existing destination",
                    dest.display()
                )));
            }
            Ok(())
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(OpsError::Io(e)),
    }
}

/// Take the data-directory writer lock for an offline run
/// ([`crate::Database::lock_data_dir`]), mapping contention to a
/// clear refusal: a server holding the lock must be stopped first.
fn lock_for_offline(op: &str, dir: &Path) -> OpsResult<crate::RootLockGuard> {
    crate::Database::lock_data_dir(dir).map_err(|e| match e {
        crate::Error::ReadOnly(msg) => invalid(format!(
            "refusing to {op} data directory {}: {msg}",
            dir.display()
        )),
        crate::Error::Io(ioe) => OpsError::Io(ioe),
        other => invalid(format!(
            "cannot lock data directory {} to {op}: {other}",
            dir.display()
        )),
    })
}

/// Back up a **stopped** data directory `src` into `dest`.
///
/// Layout: `dest/data/…` holds a byte copy of the source tree and
/// `dest/.esuyo-backup-manifest` lists every directory and file —
/// files with size and CRC32C — plus a trailing manifest CRC over
/// all preceding lines. The copy is verified against the manifest
/// before this returns. `dest` must not exist or must be an empty
/// directory; a non-empty target is refused.
///
/// The source data-directory lock ([`crate::Database::lock_data_dir`])
/// is held for the whole run, so a backup against a directory a
/// server currently holds is refused up front instead of copying a
/// torn mix of live files. The root `.lock` file itself is lock
/// state and is never backed up.
pub fn backup_data_dir(src: &Path, dest: &Path) -> OpsResult<BackupReport> {
    backup_data_dir_allow_corrupt(src, dest, false)
}

/// [`backup_data_dir`] with an explicit corrupt-source policy: when
/// `allow_corrupt` is false (the default) a source column file that
/// fails its `.checksums` sidecar refuses the backup before any
/// destination bytes are written; when true the backup ships with
/// the failures recorded as manifest `source_corrupt` lines (plain
/// verify reports them, restore refuses them) instead of silently
/// presenting damaged data as a valid backup.
pub fn backup_data_dir_allow_corrupt(
    src: &Path,
    dest: &Path,
    allow_corrupt: bool,
) -> OpsResult<BackupReport> {
    let src_meta = fs::metadata(src).map_err(|e| {
        invalid(format!(
            "backup source {} is not accessible: {e}",
            src.display()
        ))
    })?;
    if !src_meta.is_dir() {
        return Err(invalid(format!(
            "backup source {} is not a directory",
            src.display()
        )));
    }
    check_no_overlap(src, dest, "backup source", "backup destination")?;
    // Exclusive destination lock (in-process + cross-process):
    // a concurrent backup to this destination is refused here.
    let _dest_lock = lock_backup_dest(dest)?;
    // Sweep only positively-provenanced staging siblings of this
    // exact destination (dead pid + valid marker; see
    // `cleanup_orphan_backup_staging`). The destination itself is
    // never swept: a pre-existing tree there is refused below,
    // untouched, whatever its shape.
    {
        let parent = dest
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        cleanup_orphan_backup_staging(parent, dest);
    }
    ensure_target_available(dest)?;
    // Hold the source lock for the whole run (refuses while a
    // server holds it); taken only after the cheap refusals above
    // so a doomed run does not create `<src>/.lock` needlessly.
    let _lock_guard = lock_for_offline("back up", src)?;

    let (mut dirs, mut files) = collect_tree(src)?;
    // `.checksums` write-staging temps are never backup data (same
    // predicate as the Raft snapshot walk): a crash orphan would
    // otherwise ship in every offline backup forever.
    files.retain(|rel| {
        let name = rel.rsplit('/').next().unwrap_or(rel.as_str());
        // `.roles` atomic-write temps (issue #616/#615) are transient
        // crash orphans, never backup data — same class as the
        // `.checksums` staging temps above.
        !crate::partition::is_checksums_staging_name(name)
            && name != ".roles.tmp"
            && name != ".roles.bak.tmp"
    });
    // Storage tiers: a tiered date's live copy sits in its tier root,
    // not under the hot root. The backup COLLAPSES tiers onto the hot
    // layout (restore lands everything in the target hot root; the
    // node-local placement/config files never travel). `sources_map`
    // maps each canonical rel to its actual source path.
    let tier_locations = crate::tiering::load_persisted_locations(src);
    let tier_roots = crate::tiering::load_persisted_tiers(src);
    let stale_hot_date = |rel: &str| -> bool {
        let first = rel.split('/').next().unwrap_or("");
        crate::types::Date::parse(first).is_ok()
            && tier_locations
                .get(&crate::types::Date::parse(first).expect("parsed above"))
                .is_some_and(|t| t != crate::tiering::HOT_TIER)
    };
    files.retain(|rel| !crate::tiering::is_tier_state_rel(rel) && !stale_hot_date(rel));
    dirs.retain(|rel| !stale_hot_date(rel));
    let mut sources_map: std::collections::BTreeMap<String, PathBuf> = files
        .iter()
        .map(|rel| {
            (
                rel.clone(),
                src.join(rel_path_from_slash(rel).expect("listed rel")),
            )
        })
        .collect();
    for (date, tier) in &tier_locations {
        if tier == crate::tiering::HOT_TIER {
            continue;
        }
        let Some(troot) = tier_roots.get(tier) else {
            return Err(invalid(format!(
                "partition {date} is placed in tier {tier:?} but that tier is not recorded \
                 in {}; refusing a backup that would silently omit it",
                src.join(crate::tiering::TIERS_FILE).display()
            )));
        };
        let ddir = troot.join(date.to_string());
        if !ddir.is_dir() {
            return Err(invalid(format!(
                "tier {tier:?} partition {date} is missing at {}; refusing an incomplete backup",
                ddir.display()
            )));
        }
        let (tdirs, tfiles) = collect_tree(&ddir)?;
        dirs.push(date.to_string());
        for d in tdirs {
            dirs.push(format!("{date}/{d}"));
        }
        for f in tfiles {
            let name = f.rsplit('/').next().unwrap_or(f.as_str());
            if crate::partition::is_checksums_staging_name(name) {
                continue;
            }
            let rel = format!("{date}/{f}");
            if !sources_map.contains_key(&rel) {
                files.push(rel.clone());
            }
            sources_map.insert(
                rel,
                ddir.join(rel_path_from_slash(&f).expect("listed tier rel")),
            );
        }
    }
    dirs.sort();
    dirs.dedup();
    files.sort();
    files.dedup();
    // MED / round-5 HIGH B: refuse to silently ship a source
    // whose column files fail their `.checksums` sidecars — but do
    // it without a second read pass. Sidecar/schema *metadata* is
    // collected up front (MISSING files and malformed sidecars are
    // known from the tree listing alone and refuse before any
    // destination bytes are written); prefix-CRC/shorter verdicts
    // are computed while copying each file (the same buffer feeds
    // the copy, the manifest hashes and the sidecar check) and a
    // strict-mode failure aborts with the partial destination
    // removed.
    let mut metas = collect_partition_metas(src)?;
    // Tiered partitions: collect their sidecar/schema metadata from
    // the tier root and re-prefix the rels onto the canonical hot
    // layout (`<date>/...`), matching `sources_map`/`files`.
    for (date, tier) in &tier_locations {
        if tier == crate::tiering::HOT_TIER {
            continue;
        }
        let Some(troot) = tier_roots.get(tier) else {
            continue;
        };
        let ddir = troot.join(date.to_string());
        if !ddir.is_dir() {
            continue;
        }
        for mut meta in collect_partition_metas(&ddir)? {
            meta.part_rel = PathBuf::from(date.to_string()).join(&meta.part_rel);
            meta.storage_rel = PathBuf::from(date.to_string()).join(&meta.storage_rel);
            meta.rel_dir = if meta.rel_dir.is_empty() {
                date.to_string()
            } else {
                format!("{date}/{}", meta.rel_dir)
            };
            meta.sidecar_rel = format!("{}/{}", meta.rel_dir, crate::partition::CHECKSUMS_FILE);
            metas.push(meta);
        }
    }
    let file_set: BTreeSet<&str> = files.iter().map(|s| s.as_str()).collect();
    let mut expect: BTreeMap<String, (u64, u32)> = BTreeMap::new();
    let mut schema_rels: BTreeSet<String> = BTreeSet::new();
    let mut pre_corrupt: Vec<String> = Vec::new();
    let mut unverified_partitions = 0usize;
    // Root-level metadata audit shared with `admin verify-data`
    // (symbol dictionary shape, `.repl_state` strictness, and each
    // `<table>.cluster`), minus the WAL-range cross-check (a backup
    // source need not carry its WAL). All of these are definitive
    // damage shapes on a stopped tree; none fires on a healthy one.
    let backup_dict_len = crate::partition::sym_dictionary_len(src);
    // `#table` identity acceptance is a whole-tree property shared
    // with `admin verify-data` (see `accepted_table_ids_by_table`).
    let accepted_by_table = crate::partition::accepted_table_ids_by_table(src);
    {
        let (_len, sym_issues) = crate::partition::sym_dictionary_audit(src);
        pre_corrupt.extend(sym_issues);
        pre_corrupt.extend(crate::partition::repl_state_issues(src, None));
        let mut seen_tables: Vec<String> = Vec::new();
        for meta in &metas {
            if let Some(table) = meta.part_rel.file_name().and_then(|n| n.to_str()) {
                if !seen_tables.iter().any(|t| t == table) {
                    seen_tables.push(table.to_string());
                    pre_corrupt.extend(crate::partition::cluster_file_issues(
                        src,
                        table,
                        Some(&meta.schema),
                    ));
                }
            }
        }
    }
    let join_rel = |rel_dir: &str, name: &str| -> String {
        if rel_dir.is_empty() {
            name.to_string()
        } else {
            format!("{rel_dir}/{name}")
        }
    };
    for meta in &metas {
        if !meta.sidecar_present {
            unverified_partitions += 1;
        }
        if let Some(detail) = &meta.sidecar_malformed {
            pre_corrupt.push(format!(
                "{} (malformed .checksums sidecar: {detail})",
                meta.sidecar_rel
            ));
        }
        if meta.schema_missing_data_bearing {
            pre_corrupt.push(format!(
                "{} (missing .schema but partition carries data files)",
                slash_rel(&meta.part_rel)
            ));
        }
        for (name, len, crc) in &meta.entries {
            let rel_file = join_rel(&meta.rel_dir, name.as_str());
            expect.insert(rel_file.clone(), (*len, *crc));
            if !file_set.contains(rel_file.as_str()) && !meta.compressed && *len > 0 {
                pre_corrupt.push(format!(
                    "{rel_file} (recorded in .checksums but missing from source)"
                ));
            }
        }
        // Actual storage dir: via `sources_map` for tiered partitions
        // (their files live outside `src`), else the hot path.
        let storage = meta
            .schema_files
            .iter()
            .map(|name| join_rel(&meta.rel_dir, name))
            .find_map(|rel| {
                sources_map
                    .get(&rel)
                    .and_then(|p| p.parent().map(|x| x.to_path_buf()))
            })
            .unwrap_or_else(|| src.join(&meta.storage_rel));
        let entry_lengths: Vec<(String, u64)> = meta
            .entries
            .iter()
            .map(|(n, l, _)| (n.as_str().to_string(), *l))
            .collect();
        let mut evidence_lengths = entry_lengths.clone();
        evidence_lengths.extend(meta.schema_files.iter().filter_map(|name| {
            fs::metadata(storage.join(name))
                .ok()
                .map(|m| (name.clone(), m.len()))
        }));
        let has_evidence = has_data_evidence(&meta.schema_files, &evidence_lengths);
        if let Some(c) = sealed_all_zero_columns_corrupt(src, meta, has_evidence, false) {
            pre_corrupt.push(c);
        }
        // Offline (stopped-tree) length audit, shared with
        // `admin verify-data`, for partitions with NO `.checksums`
        // sidecar: every column must hold the same number of
        // complete rows, so a truncated column in a never-
        // checkpointed partition cannot be silently backed up as
        // if healthy. With a sidecar present the recorded lengths
        // already govern (shorter-than-recorded refuses here; a
        // column extended past a stale sidecar ships as partially
        // verified — the established MED-2 coverage contract), so
        // the length audit is not re-applied there. The online
        // staged-snapshot scan (`scan_tree_source`) deliberately
        // does not run this: a snapshot capture can legitimately
        // see staged-short files that its live-root re-check
        // rescues.
        if !meta.schema.is_empty() && !meta.sidecar_present {
            for issue in crate::partition::column_length_issues(&storage, &meta.schema) {
                let where_ = if meta.rel_dir.is_empty() {
                    ".".to_string()
                } else {
                    meta.rel_dir.clone()
                };
                pre_corrupt.push(format!("{where_} ({issue})"));
            }
        }
        // #468: a strict partition manifest certifies recorded
        // lengths/CRCs regardless of sidecar presence — verify the
        // certified prefix before shipping these bytes anywhere
        // (a torn certified column must refuse the backup, or be
        // recorded source_corrupt under allow_corrupt, never ship
        // as valid). The partition root is the storage dir's parent
        // for a generation directory.
        if !meta.schema.is_empty() && !meta.compressed {
            let part_actual = crate::partition::partition_root_of_storage(&storage);
            let manifest_verdict = (|| -> Result<(), String> {
                let cut = crate::manifest_recovery::prepare_boot_cut(
                    &part_actual,
                    &storage,
                    &meta.schema,
                    0,
                )
                .map_err(|e| e.to_string())?;
                match cut {
                    Some(cut) if cut.strict => crate::manifest_recovery::verify_boot_cut_prefix(
                        &cut,
                        &storage,
                        &meta.schema,
                    )
                    .map_err(|e| e.to_string()),
                    _ => Ok(()),
                }
            })();
            if let Err(issue) = manifest_verdict {
                let where_ = if meta.rel_dir.is_empty() {
                    ".".to_string()
                } else {
                    meta.rel_dir.clone()
                };
                pre_corrupt.push(format!("{where_} (certified manifest: {issue})"));
            }
        }
        // Offline metadata audit shared with `admin verify-data`
        // (`.attrs`/`.layout`/`.parted` damage, dictionary coverage):
        // applied regardless of sidecar presence — a stopped tree's
        // descriptors are complete, and the stale-sidecar append-only
        // shape above does not disturb any of these checks. A false
        // positive would block a healthy backup, so the audit only
        // fires on shapes the load paths treat as damage.
        if !meta.schema.is_empty() {
            let part_root = src.join(&meta.part_rel);
            let cluster_cfg = meta
                .part_rel
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|t| crate::partition::read_cluster_config(src, t));
            // Same rule as `admin verify-data` (`metadata_issues` is
            // the single classifier): only META-class issues refuse
            // the backup. WARN-class shapes (e.g. a stale `.layout`
            // descriptor pair after ALTER ... DROP COLUMN) are ones
            // the engine loads cleanly, so they pass here exactly as
            // they pass verify-data — the two gates cannot disagree.
            // Genuine column damage in a sealed tree classifies
            // WARN here (consistent descriptor pair) and is then
            // refused by name by the copy's own sidecar verification.
            let accepted_fallback;
            let accepted_ids: &[u64] = match meta
                .part_rel
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|t| accepted_by_table.get(t))
            {
                Some(ids) => ids,
                None => {
                    let table = meta
                        .part_rel
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("");
                    accepted_fallback = vec![crate::types::stable_table_id(table)];
                    &accepted_fallback
                }
            };
            let (meta_issues, _meta_warns) = crate::partition::metadata_issues(
                &part_root,
                &storage,
                &meta.schema,
                backup_dict_len,
                cluster_cfg.as_deref(),
                accepted_ids,
            );
            for issue in meta_issues {
                let where_ = if meta.rel_dir.is_empty() {
                    ".".to_string()
                } else {
                    meta.rel_dir.clone()
                };
                pre_corrupt.push(format!("{where_} ({issue})"));
            }
        }
        for name in &meta.schema_files {
            let rel_file = join_rel(&meta.rel_dir, name);
            if has_evidence
                && !meta.compressed
                && !file_set.contains(rel_file.as_str())
                && !expect.contains_key(&rel_file)
            {
                pre_corrupt.push(format!(
                    "{rel_file} (missing from source; listed in .schema)"
                ));
            } else if has_evidence
                && !meta.compressed
                && !expect.contains_key(&rel_file)
                && !name.ends_with(crate::types::VAR_BLOB_SUFFIX)
                && fs::metadata(storage.join(name))
                    .map(|m| m.len() == 0)
                    .unwrap_or(false)
            {
                // HIGH A: present-but-zero-length schema
                // column with no sidecar entry, beside data-bearing
                // siblings — truncation. Refused pre-copy (strict) or
                // marked (allow-corrupt) exactly like a missing file.
                // (`~var` blobs exempt: all-empty variable values are
                // legitimately 0 bytes; recorded-entry files are
                // caught by the during-copy shorter/prefix verdicts.)
                pre_corrupt.push(format!(
                    "{rel_file} (zero-length column file in a data-bearing partition; \
                     listed in .schema)"
                ));
            }
            schema_rels.insert(rel_file);
        }
    }
    pre_corrupt.sort();
    pre_corrupt.dedup();
    // The schema-stamp sentinel partition (1970.01.01) is
    // materialised empty at CREATE TABLE, but ts-less tables keep
    // real rows there, so its findings cannot simply be dropped.
    // However stamp findings are *pre-copy* evidence only: when
    // EVERY pre-copy finding sits under the stamp date, defer the
    // refusal until after the copy+sidecar pass. The during-copy
    // sidecar verdict (recorded length / CRC) then names the real
    // sealed corruption first — e.g. a probe truncating every
    // `qty` file in the tree (stamp placeholder included) must
    // refuse naming the sealed partition's sidecar mismatch, not
    // the stamp's zero-length placeholder siblings. The deferred
    // pre-copy findings (genuine missing/zero columns in a ts-less
    // table's epoch partition included) are still refused after
    // the copy loop when nothing during-copy fired.
    let only_stamp_findings = !allow_corrupt
        && !pre_corrupt.is_empty()
        && pre_corrupt
            .iter()
            .all(|c| rel_is_schema_stamp_partition(c.split('/').next()));
    if !only_stamp_findings {
        let pre_check = SourceCheck {
            corrupt: pre_corrupt.clone(),
            ..SourceCheck::default()
        };
        refuse_corrupt_source(&pre_check, allow_corrupt)?;
    }
    // Build into a hidden staging sibling and publish by rename:
    // any failure from here on (copy error, manifest write, the
    // post-write verify) removes only the staging tree, and a kill
    // leaves the destination absent/empty with a dead-pid staging
    // sibling the next run sweeps. Disarmed only after the verified
    // staging tree is renamed onto the destination.
    let staging = backup_staging_dir(dest);
    // Provenance first: if this run is killed, the marker is what
    // lets a retry sweep this staging tree — and only this tree.
    write_backup_staging_marker(&staging, dest)?;
    let mut partial_guard = PartialDestGuard::new(&staging);
    let data_root = staging.join(BACKUP_DATA_DIR);
    create_dir_0700(&data_root)?;
    set_dir_mode_0700(&staging);
    for rel in &dirs {
        create_dir_0700(&data_root.join(rel_path_from_slash(rel)?))?;
    }

    let mut manifest = Manifest {
        version: 4,
        kind: "offline".to_string(),
        dirs,
        ..Manifest::default()
    };
    let mut source = SourceCheck {
        unverified_partitions,
        ..SourceCheck::default()
    };
    // HIGH B: copy files in parallel. The fused
    // copy+prefix-verify pass is CPU-bound (CRC32C + SHA-256 per
    // byte) and the file set is independent per file; sequential
    // copying left every core but one idle on multi-GiB trees.
    // Verdicts, manifest order and coverage accounting are rendered
    // in file order afterwards, exactly as the sequential loop did:
    // the first error/corrupt entry in file order is reported, and
    // a strict-mode refusal still removes the whole destination.
    struct CopyOutcome {
        entry: ManifestEntry,
        corrupt: Option<String>,
        verified: bool,
        verified_bytes: u64,
        partial: bool,
        total_bytes: u64,
    }
    let outcomes: Vec<OpsResult<CopyOutcome>> = {
        use rayon::prelude::*;
        backup_pool().install(|| {
            files
                .par_iter()
            .map(|rel| -> OpsResult<CopyOutcome> {
let rel_path = rel_path_from_slash(rel)?;
                let from = sources_map
                    .get(rel.as_str())
                    .cloned()
                    .unwrap_or_else(|| src.join(&rel_path));
                let to = data_root.join(&rel_path);
                create_parent_dirs(&to)?;
                let mtime_ms = mtime_ms_of(&from);
                let expected = expect.get(rel.as_str());
                let prefix_len = expected.map(|(len, _)| *len).unwrap_or(0);
                let ((size, crc, sha256), prefix_crc) =
                    copy_file_crc_prefix(&from, &to, prefix_len)?;
                let mut outcome = CopyOutcome {
                    entry: ManifestEntry {
                        rel: rel.clone(),
                        size,
                        crc,
                        mtime_ms,
                        sha256,
                        referenced: false,
                    },
                    corrupt: None,
                    verified: false,
                    verified_bytes: 0,
                    partial: false,
                    total_bytes: 0,
                };
                if let Some((recorded_len, recorded_crc)) = expected {
                    outcome.total_bytes = size;
                    if size < *recorded_len {
                        outcome.corrupt = Some(format!(
                            "{rel} (shorter than recorded in .checksums: {size} < {recorded_len} bytes)"
                        ));
                    } else if prefix_crc == Some(*recorded_crc) {
                        outcome.verified = true;
                        outcome.verified_bytes = *recorded_len;
                        outcome.partial = size > *recorded_len;
                    } else {
                        outcome.corrupt = Some(format!(
                            "{rel} (prefix CRC mismatch vs .checksums: recorded {recorded_crc:08x} \
                             over {recorded_len} bytes, computed {:08x})",
                            prefix_crc.unwrap_or(0)
                        ));
                    }
                } else if schema_rels.contains(rel.as_str()) {
                    // Schema column with no sidecar entry (stale sidecar or
                    // no sidecar): shipped, but honestly not verified.
                    outcome.total_bytes = size;
                    outcome.partial = true;
                }
                Ok(outcome)
            })
            .collect()
        })
    };
    let mut corrupt_during: Vec<String> = Vec::new();
    for outcome in outcomes {
        let outcome = outcome?;
        if outcome.verified {
            source.verified_files += 1;
            source.verified_bytes += outcome.verified_bytes;
        }
        if outcome.partial {
            source.partially_verified_files += 1;
        }
        source.total_bytes += outcome.total_bytes;
        manifest.total_bytes += outcome.entry.size;
        if let Some(msg) = outcome.corrupt {
            if !allow_corrupt {
                // Strict mode: return the refusal; the staging
                // guard removes the partial staging tree on drop,
                // so a refused backup never masquerades as a tree
                // at the destination a later run must clean.
                // Include any deferred pre-copy findings alongside
                // the during-copy verdict that fired.
                let mut combined = pre_corrupt.clone();
                combined.push(msg);
                combined.sort();
                combined.dedup();
                let first = SourceCheck {
                    corrupt: combined,
                    ..SourceCheck::default()
                };
                let err = refuse_corrupt_source(&first, false)
                    .expect_err("non-empty corrupt list must refuse");
                return Err(err);
            }
            corrupt_during.push(msg);
        }
        manifest.files.push(outcome.entry);
    }
    let mut all_corrupt = pre_corrupt.clone();
    all_corrupt.extend(corrupt_during.iter().cloned());
    all_corrupt.sort();
    all_corrupt.dedup();
    if !allow_corrupt && !all_corrupt.is_empty() {
        // Deferred stamp-only pre-copy findings (nothing during-copy
        // fired): refuse now; the staging guard removes the partial
        // staging tree exactly like the during-copy strict path.
        let refusal = SourceCheck {
            corrupt: all_corrupt.clone(),
            ..SourceCheck::default()
        };
        let err =
            refuse_corrupt_source(&refusal, false).expect_err("non-empty corrupt list must refuse");
        // The staging guard removes the partial staging tree on drop.
        return Err(err);
    }
    manifest.source_corrupt = all_corrupt.clone();
    source.corrupt = all_corrupt;

    write_manifest(&staging, &manifest)?;
    tighten_tree_modes(&staging);
    // Verify what we just wrote before publishing it.
    let verify = verify_backup(&staging)?;
    publish_backup_staging(&staging, dest)?;
    partial_guard.disarm();
    Ok(BackupReport {
        dest: dest.to_path_buf(),
        files: verify.files,
        bytes: verify.bytes,
        wal_seq: None,
        term: None,
        manifest_sha256: verify.manifest_sha256.clone(),
        source_verified_files: source.verified_files,
        source_unverified_partitions: source.unverified_partitions,
        source_partially_verified_files: source.partially_verified_files,
        source_verified_bytes: source.verified_bytes,
        source_total_bytes: source.total_bytes,
        source_corrupt_files: source.corrupt.clone(),
    })
}

/// Restore a verified backup `src_backup` into `dest` (a data
/// directory). The backup is fully verified before the target is
/// touched; `dest` must not exist or must be an empty directory —
/// a non-empty target is refused. After copying, the restored tree
/// is verified again against the manifest.
///
/// The target data-directory lock is held for the whole run, so a
/// restore into a directory a server currently holds is refused.
/// On any failure after the target was touched, everything the
/// restore created is removed — a target created by the restore is
/// deleted outright, and a pre-existing empty directory is emptied
/// again — so no half-restored tree a server could open as valid
/// is left behind.
pub fn restore_backup(src_backup: &Path, dest: &Path) -> OpsResult<RestoreReport> {
    restore_backup_allow_corrupt(src_backup, dest, false)
}

/// [`restore_backup`] with an explicit corrupt-source policy: a
/// backup marked `source_corrupt` (taken allow-corrupt over a source
/// whose column files failed their `.checksums` sidecars) is refused
/// before the target is touched unless `allow_corrupt` is set.
pub fn restore_backup_allow_corrupt(
    src_backup: &Path,
    dest: &Path,
    allow_corrupt: bool,
) -> OpsResult<RestoreReport> {
    restore_backup_inner(src_backup, dest, None, allow_corrupt)
}

/// Issue #334: refuse a restored tree that fails offline data
/// verification. A backup whose captured files do not form a clean
/// data tree (missing generation files, columns shorter than their
/// checksum sidecars, unequal column lengths, corrupt descriptors)
/// must never be reported as a successful restore — the manifest
/// CRCs only prove the backup faithfully contains its (possibly
/// short) captured bytes, not that those bytes are a complete tree.
/// Partitions with no checksum sidecar yet are `unprotected`, not
/// corrupt, and do not fail this check.
pub(super) fn verify_restored_tree_clean(dest: &Path) -> OpsResult<()> {
    let reports = crate::partition::verify_data_dir(dest).map_err(|e| {
        corrupt(format!(
            "restored-tree verification could not run on {}: {e}",
            dest.display()
        ))
    })?;
    let mut bad: Vec<String> = Vec::new();
    for (part_root, report) in &reports {
        if report.is_clean() {
            continue;
        }
        let detail = report.corruption().unwrap_or_else(|| {
            let mut parts: Vec<String> = Vec::new();
            parts.extend(report.length_issues.iter().cloned());
            parts.extend(report.wal_issues.iter().cloned());
            parts.extend(report.meta_issues.iter().cloned());
            for (col, status) in &report.columns {
                let label = status.label();
                if label != "ok" && label != "ok-prefix" {
                    parts.push(format!("{col}: {label}"));
                }
            }
            if parts.is_empty() {
                parts.push("fails verify-data".to_string());
            }
            parts.join("; ")
        });
        bad.push(format!("{}: {detail}", part_root.display()));
    }
    if !bad.is_empty() {
        return Err(corrupt(format!(
            "restored tree fails verify-data in {} partition(s) ({}); \
             refusing to report success for a backup that does not \
             contain a clean, complete data tree",
            bad.len(),
            bad.join("; ")
        )));
    }
    Ok(())
}

/// Restore implementation. `fail_after` is a test hook: when set,
/// fail with an injected error immediately after copying the file
/// at that index, to exercise the midway-failure cleanup.
pub(super) fn restore_backup_inner(
    src_backup: &Path,
    dest: &Path,
    fail_after: Option<usize>,
    allow_corrupt: bool,
) -> OpsResult<RestoreReport> {
    check_no_overlap(src_backup, dest, "backup source", "restore destination")?;
    // Verify first: a corrupt backup must not create/modify the target.
    let resolved = resolve_chain(src_backup)?;
    if !allow_corrupt && !resolved.source_corrupt.is_empty() {
        return Err(corrupt(format!(
            "restore refused: backup is marked source_corrupt ({} source file(s) failed \
             their .checksums sidecar checks at backup time: {}); restore with \
             --allow-corrupt to proceed anyway",
            resolved.source_corrupt.len(),
            resolved.source_corrupt.join("; ")
        )));
    }
    verify_resolved(&resolved)?;
    // HIGH A: refuse an unmarked backup missing a
    // schema-listed column file before the target is touched
    // (marked backups are refused above unless allow-corrupt).
    if !allow_corrupt {
        let missing_columns = scan_effective_missing_columns(&resolved)?;
        if !missing_columns.is_empty() {
            return Err(corrupt(format!(
                "restore refused: backup is missing {} schema column file(s) ({}); \
                 the backup does not contain every column its .schema lists",
                missing_columns.len(),
                missing_columns.join("; ")
            )));
        }
    }
    for link in &resolved.chain {
        check_no_overlap(link, dest, "backup source", "restore destination")?;
    }
    let manifest = resolved.effective_manifest();

    match fs::metadata(dest) {
        Ok(m) if !m.is_dir() => {
            return Err(invalid(format!(
                "target {} exists and is not a directory",
                dest.display()
            )));
        }
        _ => {}
    }
    let dest_existed = dest.exists();
    let lock_preexisted = dest.join(DATA_DIR_LOCK_NAME).exists();
    // Hold the target lock for the whole run (refuses while a
    // server holds it), then re-check emptiness under the lock:
    // a server that started on an empty target after the backup
    // was verified is caught here, and the lock file just created
    // does not count as target content.
    let lock_guard = lock_for_offline("restore into", dest)?;
    if let Err(e) = ensure_restore_target_available(dest) {
        // Refused non-empty target: put it back exactly as found
        // (drop the lock first so the lock file can be removed).
        drop(lock_guard);
        if !lock_preexisted {
            let _ = fs::remove_file(dest.join(DATA_DIR_LOCK_NAME));
        }
        return Err(e);
    }

    let result = (|| -> OpsResult<()> {
        fs::create_dir_all(dest)?;
        for rel in &manifest.dirs {
            fs::create_dir_all(dest.join(rel_path_from_slash(rel)?))?;
        }
        for (idx, f) in manifest.files.iter().enumerate() {
            let from = resolved.sources[idx]
                .join(BACKUP_DATA_DIR)
                .join(rel_path_from_slash(&f.rel)?);
            let to = dest.join(rel_path_from_slash(&f.rel)?);
            create_parent_dirs(&to)?;
            let (size, crc, sha) = copy_file_crc(&from, &to)?;
            if size != f.size || crc != f.crc || (!f.sha256.is_empty() && sha != f.sha256) {
                return Err(corrupt(format!(
                    "copy of {:?} did not match the manifest",
                    f.rel
                )));
            }
            if fail_after == Some(idx) {
                return Err(corrupt("injected restore failure (test hook)"));
            }
        }
        verify_tree(dest, &manifest)?;
        // Issue #334: the copied tree must also pass offline data
        // verification (verify-data) before success is reported.
        // Skipped only on the explicit allow-corrupt path, which
        // already requires the operator to opt into a marked backup.
        if !allow_corrupt {
            verify_restored_tree_clean(dest)?;
        }
        // #588/#615: a backup taken by an older build may list a
        // root transient temp (`.roles.tmp`,
        // `.repl_state.tmp.<pid>.<seq>`) in its manifest. It copied
        // and verified like any other file above (verify stays
        // strict about the backup's own bytes), but it is a writer
        // staging leftover, never data: do not plant it in the
        // restored tree. The destination lock is held for the whole
        // restore, so no live writer can own these names here.
        crate::database::sweep_root_transient_tmps(dest);
        // #405 step 405-3: an online/incremental backup's restored
        // tree carries the live BASE header for its cut — the
        // exact base LogId `(wal_seq, term, base_leader)` from the
        // backup manifest (absent leader → 0, the §2.4 legacy/
        // manual rule). Written inside this closure so a failure
        // takes the same whole-tree cleanup as any other restore
        // failure, and before the directory sync below so the
        // header's entry is journaled with the rest of the tree.
        // Offline backups (`wal_seq` absent) seed nothing, exactly
        // as for `.repl_state` below.
        if let Some(wal_seq) = manifest.wal_seq {
            write_restored_base_header(
                dest,
                wal_seq,
                manifest.term.unwrap_or(1),
                manifest.base_leader.unwrap_or(0),
            )?;
        }
        // Issue #418 audit: the copied tree's directory entries were
        // never journaled — a power loss after a successful restore
        // could drop whole date directories. Sync every directory
        // deepest-first (and the destination's own entry when this
        // restore created it) before reporting success.
        crate::partition::sync_tree_dirs(dest).map_err(partition_io)?;
        if !dest_existed {
            if let Some(parent) = dest.parent().filter(|p| !p.as_os_str().is_empty()) {
                crate::partition::sync_dir(parent).map_err(partition_io)?;
            }
        }
        Ok(())
    })();
    if let Err(e) = result {
        // Remove everything the restore created. The lock guard is
        // dropped first so its `.lock` file can be removed too
        // (required on Windows).
        drop(lock_guard);
        if dest_existed {
            cleanup_failed_restore(dest);
            if !lock_preexisted {
                let _ = fs::remove_file(dest.join(DATA_DIR_LOCK_NAME));
            }
        } else {
            let _ = fs::remove_dir_all(dest);
        }
        return Err(e);
    }
    // MED-3/HIGH-7: an online/incremental backup carries a WAL cut
    // position the restored tree must report as its applied seq
    // (snapshot-equivalent log base). Seed `.repl_state` AFTER the
    // tree verifies (the seeded file is not backup data): applied /
    // synced / seal / last-write all sit at `wal_seq`, and the
    // snapshot-base identity (`snap_base_*`) lets a Raft node
    // bootstrapped from this tree seed its log base at the same
    // point (see `seed_backup_log_base` in `repl/raft.rs`). Mode
    // and node-id lines are deliberately omitted: the opening
    // configuration supplies them, so the same restored tree can
    // boot in manual mode, as a Raft member with fresh ids, or
    // standalone. Offline backups (no `wal_seq`) seed nothing.
    if let Some(wal_seq) = manifest.wal_seq {
        write_seeded_repl_state(
            dest,
            wal_seq,
            manifest.term.unwrap_or(1),
            manifest.base_crc,
            &manifest.lineage_id,
        )?;
        tighten_tree_modes(dest);
    }
    let manifest_sha256 = fs::read(src_backup.join(BACKUP_MANIFEST_NAME))
        .map(|b| sha256_hex(&b))
        .unwrap_or_default();
    Ok(RestoreReport {
        dest: dest.to_path_buf(),
        files: manifest.files.len(),
        bytes: manifest.total_bytes,
        wal_seq: manifest.wal_seq,
        manifest_sha256,
    })
}

/// Write the restored tree's live `wal/BASE` header (#405 step
/// 405-3): the exact base LogId `(seq, term, leader)` of the
/// backup cut, published durably (`write_live_base_header`:
/// staging + fsync + rename + dirsync) before the restore reports
/// success. No startup code repairs the floor afterwards: opening
/// the tree floors the WAL at `seq + 1` from this header alone,
/// and `seed_backup_log_base` reads the leader from it instead of
/// fabricating one. The wal dir is created when the copied tree
/// carries none (online backups ship no WAL).
fn write_restored_base_header(dest: &Path, seq: u64, term: u64, leader: u64) -> OpsResult<()> {
    let wal_dir = dest.join("wal");
    fs::create_dir_all(&wal_dir)?;
    crate::repl::log::write_live_base_header(&wal_dir, seq, term, leader)
        .map_err(|e| invalid(format!("restore: cannot write WAL base header: {e}")))?;
    Ok(())
}

/// Write a seeded `.repl_state` (MED-3/HIGH-7) describing a tree
/// whose data is complete through `applied_seq`: no WAL segments
/// are written (the next record appended by any mode starts at
/// `applied_seq + 1` via the WAL BASE header the restore writes
/// alongside — see `write_restored_base_header`).
/// `base_crc`/`lineage_id` may be empty (legacy v2 backups).
pub(crate) fn write_seeded_repl_state(
    dest: &Path,
    applied_seq: u64,
    term: u64,
    base_crc: Option<u32>,
    lineage_id: &str,
) -> OpsResult<()> {
    let mut body = format!(
        "role=standalone\nterm={term}\napplied_seq={applied_seq}\nsynced_seq={applied_seq}\nseal_synced_seq={applied_seq}\nlast_write_seq={applied_seq}\nacked_floor=0\nleader=\nneeds_snapshot_seq=0\nneeds_snapshot_reason=\n"
    );
    if applied_seq > 0 {
        body.push_str(&format!(
            "snap_base_seq={applied_seq}\nsnap_base_term={term}\n"
        ));
        if let Some(crc) = base_crc {
            body.push_str(&format!("snap_base_crc={crc:08x}\n"));
        }
    }
    if !lineage_id.is_empty() {
        body.push_str(&format!("lineage_id={lineage_id}\n"));
    }
    // #397 Step 1c (§2.3): seeded state carries the same CRC trailer
    // as `persist_locked` writes.
    body.push_str(&format!(
        "crc={:08x}\n",
        crate::repl::log::crc32c(body.as_bytes())
    ));
    let path = dest.join(".repl_state");
    fs::write(&path, body)?;
    set_file_mode_0600(&path);
    Ok(())
}

// ---------------------------------------------------------------------------
// Online backup (running server), deep verify, WAL archiving / PITR
// ---------------------------------------------------------------------------

/// Options for [`backup_online`].
#[derive(Default)]
pub struct OnlineBackupOptions {
    /// Previous backup to increment from: files unchanged since it
    /// (same size + source mtime + CRC recorded in its manifest)
    /// are referenced, not copied.
    pub incremental_from: Option<PathBuf>,
    /// Copy-rate ceiling in MiB/s (0 = unlimited).
    pub rate_limit_mb_s: u64,
    /// Ship a backup of a source whose column files fail their
    /// `.checksums` sidecars, marked `source_corrupt` in the
    /// manifest, instead of refusing the backup (round-3 MED).
    pub allow_corrupt: bool,
    /// `(bytes_copied, planned_bytes)` progress callback.
    pub progress: Option<Arc<dyn Fn(u64, u64) + Send + Sync>>,
    /// Cooperative cancellation.
    pub cancel: Option<Arc<crate::sql::CancelToken>>,
}

/// Logical per-table stats over an engine rooted at `root` (used on
/// the static snapshot staging tree, and by deep verify). `names`
/// are the tables to measure; a missing table counts as empty.
pub(super) fn table_stats_for(
    engine: &crate::Engine,
    names: &[String],
    strict: bool,
) -> OpsResult<Vec<TableStat>> {
    let mut out = Vec::new();
    for name in names {
        if !name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') || name.is_empty() {
            return Err(corrupt(format!("unsafe table name {name:?}")));
        }
        let rows_sql = format!("SELECT * FROM {name}");
        let (rows, crc) = match engine.execute(&rows_sql) {
            Ok(crate::QueryResult::Rows(rs)) => {
                let mut text_rows = rs.to_text_rows();
                text_rows.sort();
                let mut h = Crc32c::new();
                for row in &text_rows {
                    for cell in row {
                        match cell {
                            Some(s) => {
                                h.update(b"V");
                                h.update(s.as_bytes());
                            }
                            None => h.update(b"N"),
                        }
                        h.update(b"\x1f");
                    }
                    h.update(b"\x1e");
                }
                (text_rows.len() as u64, h.finish())
            }
            Ok(_) => (0, crc32c(b"")),
            Err(e) if strict => {
                // HIGH A: a failed scan (e.g. a missing
                // column file in the tree being measured) must fail
                // loudly in deep verify — recording (0, empty-CRC)
                // there let a backup missing a whole column
                // deep-verify "clean" because both sides produced
                // the same empty stats. The online-backup staging
                // path passes strict=false: an allow-corrupt backup
                // of a damaged tree records empty stats for the
                // damaged table and relies on the source_corrupt
                // marks (deep verify refuses marked backups anyway).
                return Err(corrupt(format!(
                    "table {name:?} scan failed (missing or corrupt column file?): {e}"
                )));
            }
            Err(_) => (0, crc32c(b"")),
        };
        out.push(TableStat {
            name: name.clone(),
            rows,
            crc,
        });
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(out)
}

fn sync_tree_files(root: &Path) -> OpsResult<()> {
    fn visit(dir: &Path) -> OpsResult<()> {
        for entry in fs::read_dir(dir)? {
            let p = entry?.path();
            if p.is_dir() {
                visit(&p)?;
            } else if p.is_file() {
                backup_sync_check()?;
                // Read+write: sync_all (FlushFileBuffers) refuses a
                // read-only handle on Windows. These are files we
                // just copied, so opening for write is fine.
                let f = fs::OpenOptions::new().read(true).write(true).open(&p)?;
                f.sync_all()?;
            }
        }
        Ok(())
    }
    if root.is_dir() {
        visit(root)?;
    }
    Ok(())
}

/// Take a consistent online backup of a **running** engine into
/// `dest`, reusing the replication snapshot cut
/// (`repl::snapshot::create_snapshot_opts`): a brief fence picks the
/// blocked-durable WAL seq, append-only column files are copied
/// capped at their visible prefixes, and the manifest records
/// `wal_seq`/`term`, per-table row counts + content CRCs, and every
/// file's size/CRC/mtime. Writers keep running (the snapshot copy
/// phase holds only the seal-publish guard + catalog read guard).
///
/// The manifest is written last (tmp + rename): a backup killed
/// mid-run has no manifest and is refused by verify/restore as
/// incomplete. A failed backup removes everything it created.
///
/// Requires the engine to carry replication state (every
/// `esuyo-server` disk engine does); library engines opened without
/// `EngineOptions::replication` get a clear refusal.
pub fn backup_online(
    engine: &crate::Engine,
    dest: &Path,
    opts: &OnlineBackupOptions,
) -> OpsResult<BackupReport> {
    let root = engine
        .root()
        .ok_or_else(|| invalid("online backup requires an on-disk engine"))?
        .to_path_buf();
    let state = engine.replication().ok_or_else(|| {
        invalid(
            "online backup requires replication/WAL state on the engine \
             (server engines always have it; library engines must set \
             EngineOptions::replication)",
        )
    })?;
    // #382 round 11: a node whose apply state is poisoned may hold
    // live files that do not match its applied WAL seq; certifying
    // or copying them into a backup would silently bless a mixed
    // tree. Refuse until a restart replays to convergence.
    if let Some(reason) = state.apply_poison() {
        return Err(invalid(format!(
            "online backup refused: apply state poisoned ({reason}); \
             restart the node to replay to convergence before backing up"
        )));
    }
    check_no_overlap(&root, dest, "online backup source", "backup destination")?;
    // Exclusive destination lock (in-process + cross-process): a
    // concurrent backup to this destination — from this server or
    // from another process — is refused here, so this run's failure
    // cleanup can never delete a sibling's completed backup.
    let _dest_lock = lock_backup_dest(dest)?;
    // Sweep only positively-provenanced staging siblings of this
    // exact destination; the destination itself is never swept
    // (see the offline path).
    {
        let parent = dest
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        cleanup_orphan_backup_staging(parent, dest);
    }
    ensure_target_available(dest)?;

    // Resolve + verify the incremental parent up front (broken
    // chains fail before any copying).
    let parent_map: BTreeMap<String, ManifestEntry> = match &opts.incremental_from {
        Some(parent) => {
            let resolved = resolve_chain(parent)?;
            verify_resolved(&resolved)?;
            resolved
                .files
                .iter()
                .map(|f| (f.rel.clone(), f.clone()))
                .collect()
        }
        None => BTreeMap::new(),
    };
    let parent_crc = match &opts.incremental_from {
        Some(parent) => Some(read_manifest(parent)?.crc),
        None => None,
    };

    // Snapshot capture staging (`staging`) plus the tree that will
    // be published (`publish`): both hidden siblings of the
    // destination, both swept (dead pid) by the next run under the
    // destination lock. A kill anywhere before the publish rename
    // leaves the destination absent/empty — never a manifest-less
    // partial tree at the destination that wedges every retry.
    let staging = backup_staging_dir(dest);
    let publish = backup_staging_dir(dest);
    // Provenance first, in both staging trees: if this server is
    // killed mid-backup, the markers are what let a retry sweep
    // exactly these trees — and nothing else in the parent.
    write_backup_staging_marker(&staging, dest)?;
    write_backup_staging_marker(&publish, dest)?;
    let mut publish_guard = PartialDestGuard::new(&publish);

    let inner = (|| -> OpsResult<BackupReport> {
        let snap_opts = crate::repl::snapshot::SnapshotCopyOptions {
            rate_limit_bytes_per_sec: opts.rate_limit_mb_s.saturating_mul(1024 * 1024),
            progress: opts.progress.clone(),
            cancel: opts.cancel.clone(),
            // HIGH-1/HIGH-4: a backup ships committed state only —
            // no open-transaction staging (see snapshot.rs).
            exclude_open_tx_staging: true,
            // HIGH A: strict backups fail at capture when a
            // required column file is missing from the live tree;
            // ALLOW CORRUPT records them instead and the marks
            // below turn them into manifest `source_corrupt` lines.
            allow_missing_columns: opts.allow_corrupt,
            // Backups keep the historical unbounded settle (#101
            // bounds only the Raft builder, whose caller is the
            // Raft core).
            settle_bound: None,
        };
        let snap =
            crate::repl::snapshot::create_snapshot_opts(engine, &state, &staging, &snap_opts)
                .map_err(|e| match e {
                    crate::Error::Io(ioe) => OpsError::Io(ioe),
                    other => invalid(format!("online backup snapshot failed: {other}")),
                })?;
        // The snapshot staging marker has done its job (it proves
        // ownership only while the capture is in flight, when a
        // kill would orphan the tree); remove it before this tree
        // is scanned/opened as a data tree. A kill after this
        // point leaks the staging tree instead of sweeping it —
        // safe, and the destination is never wedged either way.
        let _ = fs::remove_file(staging.join(BACKUP_STAGING_MARKER_NAME));
        sync_tree_files(&staging)?;
        tighten_tree_modes(&staging);

        // MED: check the staged snapshot against the
        // `.checksums` sidecars it shipped with (live-root fallback
        // for staged-short files; see `scan_tree_source`). Refuses
        // before any destination bytes are written unless
        // allow-corrupt, in which case the manifest marks the files.
        let mut source_check = scan_tree_source(&staging, Some(&root))?;
        // HIGH A: column files missing at capture (distinct
        // from the staged scan above, which also sees them absent)
        // belong in the same marks — merged and deduped so the
        // manifest/report name each file once.
        for rel in &snap.missing_columns {
            source_check.corrupt.push(format!(
                "{rel} (recorded in .checksums but missing from source)"
            ));
        }
        source_check.corrupt.sort();
        source_check.corrupt.dedup();
        refuse_corrupt_source(&source_check, opts.allow_corrupt)?;
        crate::log_line!(
            "esuyo-server: online backup source check: verified_files={} \
             partially_verified_files={} unverified_partitions={} corrupt_files={} \
             verified_bytes={} total_bytes={}",
            source_check.verified_files,
            source_check.partially_verified_files,
            source_check.unverified_partitions,
            source_check.corrupt.len(),
            source_check.verified_bytes,
            source_check.total_bytes
        );

        // Per-table logical stats from the static staging tree.
        let table_names: Vec<String> = snap.tables.iter().map(|t| t.name.clone()).collect();
        let tables = {
            // `ALLOW CORRUPT` ships a marked backup even when the
            // staged tree no longer opens (e.g. a CRC-damaged symbol
            // dictionary, #390): record empty stats for every table
            // instead of failing — the `source_corrupt` marks above
            // already carry the damage, and deep verify refuses
            // marked backups anyway. Strict mode keeps the loud error.
            match crate::Engine::open(&staging) {
                Ok(staging_engine) => {
                    let stats = table_stats_for(&staging_engine, &table_names, false)?;
                    drop(staging_engine);
                    stats
                }
                Err(_e) if opts.allow_corrupt => table_names
                    .iter()
                    .map(|name| TableStat {
                        name: name.clone(),
                        rows: 0,
                        crc: crc32c(b""),
                    })
                    .collect(),
                Err(e) => {
                    return Err(invalid(format!(
                        "online backup: cannot open snapshot tree: {e}"
                    )));
                }
            }
        };

        let (dirs, staging_files) = collect_tree(&staging)?;
        let staging_set: BTreeSet<String> = staging_files.into_iter().collect();

        // Ship: move non-referenced files into publish/data, record
        // referenced ones by manifest entry only. Sizes/CRCs are
        // recomputed from the staging bytes actually shipped. The
        // publish tree is renamed onto the destination only after
        // it verifies (below), so the destination is never partial.
        let data_root = publish.join(BACKUP_DATA_DIR);
        create_dir_0700(&data_root)?;
        set_dir_mode_0700(&publish);
        for rel in &dirs {
            create_dir_0700(&data_root.join(rel_path_from_slash(rel)?))?;
        }
        let mut manifest = Manifest {
            version: 4,
            kind: if opts.incremental_from.is_some() {
                "incremental".to_string()
            } else {
                "online".to_string()
            },
            wal_seq: Some(snap.seq),
            term: Some(snap.term),
            lineage_id: state.lineage_id(),
            base_crc: snap.base_record_crc,
            // #405 step 405-3: the exact leader of the record at
            // the cut, so a restore can write the exact base
            // LogId. From the snapshot frame when the creator
            // still held it; when retention had already compacted
            // exactly that frame away, the WAL BASE header carries
            // the same `(term, leader)` for `seq` — read it there
            // instead of recording nothing. (`seq` below the base
            // is the only remaining `None` shape: no exact source
            // survives, and restore falls back to leader 0.)
            base_leader: snap.base_leader.or_else(|| {
                state.wal().and_then(|wal| {
                    let (base_seq, _base_term, base_leader) = wal.wal_base();
                    (base_seq == snap.seq).then_some(base_leader)
                })
            }),
            mode: if state.is_raft_mode() {
                "raft".to_string()
            } else {
                "manual".to_string()
            },
            node_id: state.node_id(),
            tables,
            incr_from: opts.incremental_from.as_ref().map(|p| {
                fs::canonicalize(p)
                    .unwrap_or_else(|_| absolute_lexical(p))
                    .to_string_lossy()
                    .into_owned()
            }),
            incr_from_crc: parent_crc,
            source_corrupt: source_check.corrupt.clone(),
            dirs,
            ..Manifest::default()
        };
        for entry in &snap.entries {
            let rel = entry.path.clone();
            if rel == "snapshot.manifest" {
                continue;
            }
            let staging_path = staging.join(rel_path_from_slash(&rel)?);
            if !staging_set.contains(&rel) {
                return Err(corrupt(format!(
                    "snapshot file {rel:?} missing from staging tree"
                )));
            }
            let (size, crc, sha256) = file_crc(&staging_path)?;
            let source_mtime = {
                let sp = root.join(rel_path_from_slash(&rel)?);
                let m = mtime_ms_of(&sp);
                if m != 0 {
                    m
                } else {
                    mtime_ms_of(&staging_path)
                }
            };
            let referenced = match parent_map.get(&rel) {
                Some(p) => {
                    p.size == size
                        && p.crc == crc
                        && p.mtime_ms == source_mtime
                        && (p.sha256.is_empty() || p.sha256 == sha256)
                }
                None => false,
            };
            if !referenced {
                let to = data_root.join(rel_path_from_slash(&rel)?);
                create_parent_dirs(&to)?;
                match fs::rename(&staging_path, &to) {
                    Ok(()) => {
                        set_file_mode_0600(&to);
                    }
                    Err(_) => {
                        let (s2, c2, sha2) = copy_file_crc(&staging_path, &to)?;
                        if s2 != size || c2 != crc || sha2 != sha256 {
                            return Err(corrupt(format!(
                                "copy of {rel:?} did not match snapshot bytes"
                            )));
                        }
                    }
                }
            }
            manifest.total_bytes += size;
            manifest.files.push(ManifestEntry {
                rel,
                size,
                crc,
                mtime_ms: source_mtime,
                sha256,
                referenced,
            });
        }
        manifest.files.sort_by(|a, b| a.rel.cmp(&b.rel));
        write_manifest(&publish, &manifest)?;
        tighten_tree_modes(&publish);
        let verify = verify_backup(&publish)?;
        Ok(BackupReport {
            dest: dest.to_path_buf(),
            files: verify.files,
            bytes: verify.bytes,
            wal_seq: Some(snap.seq),
            term: Some(snap.term),
            manifest_sha256: verify.manifest_sha256.clone(),
            source_verified_files: source_check.verified_files,
            source_unverified_partitions: source_check.unverified_partitions,
            source_partially_verified_files: source_check.partially_verified_files,
            source_verified_bytes: source_check.verified_bytes,
            source_total_bytes: source_check.total_bytes,
            source_corrupt_files: source_check.corrupt.clone(),
        })
    })();

    let _ = fs::remove_dir_all(&staging);
    match inner {
        Ok(r) => {
            // Publish atomically: one rename of the verified tree
            // onto the destination. Until this instant the
            // destination holds nothing (or a pre-existing empty
            // placeholder), so a kill can never wedge it; the
            // publish guard is disarmed only after the rename.
            publish_backup_staging(&publish, dest)?;
            publish_guard.disarm();
            Ok(r)
        }
        Err(e) => {
            // No partial backup may look complete and nothing is
            // left at the destination: the publish guard removes
            // the publish staging tree on drop; the snapshot
            // staging tree was removed above.
            Err(e)
        }
    }
}

/// Point-in-time restore: restore the base backup `src_backup`
/// (whose manifest must record `wal_seq`) into `dest`, then replay
/// archived WAL records `wal_seq+1 ..= until_seq` from
/// `archive_wal` through the replication apply path. A transaction
/// is applied entirely or not at all: replay stops exactly at
/// `until_seq`, and an uncommitted transaction's staged rows stay
/// invisible. A missing archived record refuses loudly and leaves
/// no half-restored tree.
pub fn restore_backup_until(
    src_backup: &Path,
    dest: &Path,
    archive_wal: &Path,
    until_seq: u64,
) -> OpsResult<RestoreReport> {
    restore_backup_until_allow_corrupt(src_backup, dest, archive_wal, until_seq, false)
}

/// [`restore_backup_until`] with an explicit corrupt-source policy
/// (see [`restore_backup_allow_corrupt`]).
pub fn restore_backup_until_allow_corrupt(
    src_backup: &Path,
    dest: &Path,
    archive_wal: &Path,
    until_seq: u64,
    allow_corrupt: bool,
) -> OpsResult<RestoreReport> {
    let resolved = resolve_chain(src_backup)?;
    let base_seq = resolved.leaf.wal_seq.ok_or_else(|| {
        invalid(
            "point-in-time recovery requires a base backup with a recorded wal_seq \
             (online/incremental backup); offline backups have none",
        )
    })?;
    if until_seq < base_seq {
        return Err(invalid(format!(
            "until seq {until_seq} is before the base backup wal_seq {base_seq}"
        )));
    }
    // HIGH-6: refuse a foreign timeline's archive before touching
    // the target. Two independent checks, either of which is
    // conclusive when present: (1) the lineage id the archiver
    // recorded in the archive vs the base backup's lineage;
    // (2) the anchor record at `base_seq` — the archive's record
    // there must carry the payload CRC the backup recorded
    // (`base_crc`). A manually copied archive has no lineage file
    // and is judged by the anchor alone; a legacy v2 backup has
    // neither and replays unchecked (documented limitation — new
    // backups always carry both).
    if until_seq > base_seq {
        let leaf = &resolved.leaf;
        if let Some(archive_lineage) = read_archive_lineage(archive_wal) {
            if !leaf.lineage_id.is_empty() && archive_lineage != leaf.lineage_id {
                return Err(corrupt(format!(
                    "point-in-time recovery refused: WAL archive lineage {archive_lineage:?} \
                     does not match base backup lineage {:?} (foreign timeline)",
                    leaf.lineage_id
                )));
            }
        }
        if let Some(want_crc) = leaf.base_crc {
            if base_seq > 0 {
                match archive_record_anchor(archive_wal, base_seq)? {
                    Some((_term, payload_crc)) if payload_crc == want_crc => {}
                    Some(_) => {
                        return Err(corrupt(format!(
                            "point-in-time recovery refused: archived WAL record {base_seq} \
                             does not match the base backup's record (foreign timeline)"
                        )));
                    }
                    None => {
                        return Err(corrupt(format!(
                            "point-in-time recovery: archived WAL record {base_seq} is missing \
                             (archive does not cover the base seq); refusing to restore past it"
                        )));
                    }
                }
            }
        }
    }
    let dest_existed = dest.exists();
    let report = restore_backup_allow_corrupt(src_backup, dest, allow_corrupt)?;
    if until_seq == base_seq {
        return Ok(report);
    }
    let cleanup = |dest: &Path, dest_existed: bool| {
        if dest_existed {
            cleanup_failed_restore(dest);
        } else {
            let _ = fs::remove_dir_all(dest);
        }
    };
    let replay = (|| -> OpsResult<()> {
        // #405 step 2: an archived segment dir is not a live WAL
        // (its source may have compacted past the backup point, and
        // segments below the source base are exactly what PITR still
        // needs). Derive the archive-local base — first archived
        // segment - 1 — before opening, so `Wal::open`'s invariant
        // holds and nothing archived is swept. The anchor checks
        // above already verified the backup-base record's identity
        // from the archived frames themselves; PITR reads only
        // records above this derived base.
        {
            let mut firsts: Vec<u64> = Vec::new();
            if let Ok(rd) = fs::read_dir(archive_wal) {
                for e in rd.flatten() {
                    if let Some(f) = segment_first_seq(&e.path()) {
                        firsts.push(f);
                    }
                }
            }
            if let Some(f) = firsts.iter().min().copied() {
                let want_seq = f.saturating_sub(1);
                // #405 step 405-3: keep the archive's own BASE when
                // it is already exact for the first archived
                // segment (the archiver copied the source header
                // whose seq is exactly `first - 1`, term/leader
                // included) instead of clobbering it with zeros.
                // Only a missing/mismatched header is derived
                // here, as an opening scaffold for the archive
                // dir: `(want_seq, 0, 0)` is never exposed as a
                // LogId — PITR reads the archived frames
                // themselves, and the restored tree's BASE below
                // is written from the last replayed frame.
                let existing = crate::repl::log::read_base_header(archive_wal)
                    .map_err(|e| invalid(format!("pitr: cannot read archived WAL base: {e}")))?;
                let exact = matches!(existing, Some(h) if h.seq == want_seq && !h.resetting);
                if !exact {
                    crate::repl::log::write_live_base_header(archive_wal, want_seq, 0, 0).map_err(
                        |e| invalid(format!("pitr: cannot write archived WAL base: {e}")),
                    )?;
                }
            }
        }
        let wal = crate::repl::log::Wal::open(archive_wal, crate::repl::log::WalConfig::default())
            .map_err(|e| invalid(format!("cannot open WAL archive {archive_wal:?}: {e}")))?;
        let cfg = crate::ReplConfig {
            mode: crate::ReplMode::Manual,
            node_id: "pitr-restore".to_string(),
            initial_role: Some(crate::Role::Replica),
            ..Default::default()
        };
        let state = Arc::new(
            crate::ReplState::new(dest.to_path_buf(), cfg)
                .map_err(|e| invalid(format!("pitr repl state: {e}")))?,
        );
        let _ = state.set_role(crate::Role::Replica);
        let engine = crate::Engine::open_with_options(
            dest,
            crate::EngineOptions {
                replication: Some(Arc::clone(&state)),
                ..Default::default()
            },
        )
        .map_err(|e| OpsError::Invalid(format!("pitr: cannot open restored tree: {e}")))?;
        state
            .force_set_applied_persisted(base_seq)
            .map_err(|e| OpsError::Invalid(format!("pitr: cannot set base seq: {e}")))?;
        // #397 Step 1b (plan §4.2 rule 6): PITR is replay — no
        // manifest certification while archived records apply (the
        // restored tree's manifests are the backup's seeds; Step 2b
        // owns PITR manifest handling).
        let _replay_guard = state.begin_replay();
        let mut last_term = resolved.leaf.term.unwrap_or(1);
        let mut last_crc = resolved.leaf.base_crc;
        // #405 step 405-3: the leader of the last replayed frame
        // (initially the base backup's exact base leader) — the
        // restored tree's final BASE identity.
        let mut last_leader = resolved.leaf.base_leader.unwrap_or(0);
        for seq in (base_seq + 1)..=until_seq {
            let rec = wal
                .read_at(seq)
                .map_err(|e| {
                    OpsError::Invalid(format!("pitr: cannot read archived WAL seq {seq}: {e}"))
                })?
                .ok_or_else(|| {
                    corrupt(format!(
                        "point-in-time recovery: archived WAL record {seq} is missing \
                         (archive gap); refusing to restore past it"
                    ))
                })?;
            last_term = rec.term;
            last_leader = rec.leader;
            last_crc = crate::repl::record::encode_payload(&rec.kind)
                .ok()
                .map(|p| crc32c(&p));
            engine.apply_log_record(&rec).map_err(|e| {
                OpsError::Invalid(format!("pitr: archived WAL seq {seq} does not apply: {e}"))
            })?;
        }
        // #332 round 5: replaying SealPartition/VacuumPartition only
        // SCHEDULES the background job; it may still be building or
        // publishing when this loop ends. Dropping the engine and
        // deleting the scaffolding (wal/.repl_state) while that
        // publish is in flight lets the generation flip land
        // mid-teardown/verify, producing a torn restored tree
        // (.layout vs live generation mismatch — the text_var_360
        // PITR failures). Settle every replay-scheduled job first,
        // and fail the restore if any of them failed: certifying a
        // tree whose seal never published would silently diverge
        // from the WAL position it claims.
        crate::bg_seal::wait_all_settled(dest);
        crate::bg_vacuum::wait_all_settled(dest);
        crate::bg_compress::wait_all_settled(dest);
        if let Some(e) = crate::bg_seal::settled_error(dest) {
            return Err(corrupt(format!(
                "point-in-time recovery: background seal failed during replay: {e}"
            )));
        }
        if let Some(e) = crate::bg_vacuum::settled_error(dest) {
            return Err(corrupt(format!(
                "point-in-time recovery: background vacuum failed during replay: {e}"
            )));
        }
        if let Some(e) = crate::bg_compress::settled_error(dest) {
            return Err(corrupt(format!(
                "point-in-time recovery: background compress failed during replay: {e}"
            )));
        }
        drop(_replay_guard);
        drop(engine);
        drop(state);
        // Leave a plain data tree (like an offline restore): the
        // replay scaffolding WAL is removed, and the seeded
        // `.repl_state` the plain restore wrote is replaced with
        // one anchored at `until_seq` (MED-3) so the tree reports
        // the recovered position instead of seq 0.
        let _ = fs::remove_dir_all(dest.join("wal"));
        let _ = fs::remove_file(dest.join(".repl_state"));
        // #561/#588/#615: persist tmp names are unique per persist
        // (`.repl_state.tmp.{pid}.{seq}`) or fixed staging names
        // (`.roles.tmp`); the replay engine is dropped above, so
        // any root leftovers are provably dead — remove them all.
        crate::database::sweep_root_transient_tmps(dest);
        // #405 step 405-3: the recovered tree's live BASE header
        // is the exact identity of the last replayed frame —
        // `(until_seq, last_term, last_leader)`, never invented.
        // (When `until_seq == base_seq` the plain restore above
        // already wrote exactly this header and PITR returns
        // before any replay, so no second write happens there.)
        write_restored_base_header(dest, until_seq, last_term, last_leader)?;
        write_seeded_repl_state(
            dest,
            until_seq,
            last_term,
            last_crc,
            &resolved.leaf.lineage_id,
        )?;
        Ok(())
    })();
    if let Err(e) = replay {
        cleanup(dest, dest_existed);
        return Err(e);
    }
    // Issue #334: the replayed result must pass verify-data before
    // PITR reports success (same gate as a plain restore).
    if !allow_corrupt {
        if let Err(e) = verify_restored_tree_clean(dest) {
            cleanup(dest, dest_existed);
            return Err(e);
        }
    }
    // The tree now reports the recovered position, not the base
    // backup's (the plain restore inside seeded the base seq and
    // the replay re-seeded at `until_seq`).
    Ok(RestoreReport {
        wal_seq: Some(until_seq),
        ..report
    })
}

/// Remove every entry a restore created under `dest` except the
/// root `.lock` file (handled by the caller, after releasing the
/// lock). Best-effort: the original restore error is what matters.
fn cleanup_failed_restore(dest: &Path) {
    let Ok(entries) = fs::read_dir(dest) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if is_root_lock_file(&path) {
            continue;
        }
        let is_dir = path.symlink_metadata().map(|m| m.is_dir()).unwrap_or(false);
        if is_dir {
            let _ = fs::remove_dir_all(&path);
        } else {
            let _ = fs::remove_file(&path);
        }
    }
}
