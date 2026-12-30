//! The database root: owns the shared symbol dictionary and discovers tables
//! from their on-disk `.schema` files.
//!
//! On-disk layout:
//!
//! ```text
//! <root>/sym                          shared symbol dictionary (length-prefixed entries, disk format v5)
//! <root>/<YYYY.MM.DD>/<table>/.schema schema: one `name:type` per line
//! <root>/<YYYY.MM.DD>/<table>/<col>   flat fixed-width little-endian column file
//! <root>/<YYYY.MM.DD>/<table>/.closed present iff the partition is sealed
//! ```
//!
//! A table becomes discoverable by [`Database::table`] once any partition for it
//! has been created (first append, or [`crate::Table::close_partition`]).
//! Empty tables are durable at CREATE: SQL CREATE (and replicated
//! `CreateTable` apply) materialises an empty epoch partition
//! (`1970.01.01/<table>/.schema` plus empty column files) before the
//! statement is acknowledged/logged, so a zero-row table survives
//! reopen, snapshot and backup exactly like a populated one. The
//! epoch date predates any real data partition, so it never collides
//! with user rows; an epoch partition that later receives rows is
//! indistinguishable from a normal one.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use crate::error::{Error, Result};
use crate::partition::{
    cleanup_orphan_partition_skeletons, cleanup_partition_generations, cleanup_tx_staging,
    recover_copy_journals_with_roots, recover_delete_journals, recover_deleted_pointers,
    recover_partition_dir_deferred_cleanup, recover_partition_dir_for_boot,
    recover_partition_dir_with_sweep, recover_update_journals, recover_updated_pointers,
    RecoveryReport,
};
use crate::symbol::SymbolDictionary;
use crate::table::Table;
use crate::types::{
    read_schema_file, read_schema_file_full, schema_file_is_empty, validate_name, validate_schema,
    ColumnDef, Date,
};

/// Identity of a lock file (device + inode / volume + file id),
/// used to detect that the directory at a root path was swapped
/// (snapshot install renames a new tree over the same path): a
/// registry entry keyed by path alone would alias the *old*,
/// renamed-aside `.lock` file and leave the new root unlocked.
/// `None` when it cannot be read (validation skipped then).
fn lock_file_id(path: &Path) -> Option<file_id::FileId> {
    file_id::get_file_id(path).ok()
}

/// Locked `<root>/.lock` file held (exclusively) by a writer-mode
/// [`Database`] (or an offline converter guard). The [`File`] itself
/// carries the OS advisory lock (`File::try_lock`); dropping the last
/// guard for a root closes it and releases the lock.
#[derive(Debug)]
struct RootLockState {
    /// Held open for the lock's lifetime; closing it releases the OS
    /// advisory lock. Never read. Behind a mutex so the last guard's
    /// `Drop` can close it *while still holding the registry mutex*,
    /// before the registry entry disappears (issue #269): closing is
    /// then atomic with entry removal, and a concurrent reopen either
    /// finds the live entry (and shares it) or blocks on the registry
    /// mutex until the fd is already closed — it can never miss the
    /// entry while the old fd still holds the OS lock.
    file: Mutex<Option<File>>,
    /// #514 round 4: the exclusive flock on the root DIRECTORY
    /// itself, held on a separate fd. This is the intention lock
    /// that makes nesting impossible in either start order (its
    /// ancestors' shared locks are held by the owning guard /
    /// `Database`). `None` when the filesystem cannot flock a
    /// directory (see `dir_unsupported`) - then only the `.lock`
    /// file lock above stands between two writers of this root.
    dir_file: Mutex<Option<File>>,
    /// The directory lock could not be taken on this filesystem
    /// (e.g. NFS): nesting is NOT detected for this root, same-root
    /// exclusivity still comes from the `.lock` file.
    dir_unsupported: bool,
    /// Identity of the locked file at acquisition time (see
    /// [`lock_file_id`]); validated on registry hits.
    id: Option<file_id::FileId>,
}

impl RootLockState {
    /// Close the lock fd now (releasing the OS advisory lock),
    /// dropping the `File` if it is still open. Idempotent. Also
    /// closes the directory-lock fd (same lifetime as the `.lock`).
    fn close_file(&self) {
        let file = crate::lock(&self.file).take();
        drop(file);
        let dir_file = crate::lock(&self.dir_file).take();
        drop(dir_file);
    }

    /// Whether the lock fd is still open.
    fn file_is_open(&self) -> bool {
        crate::lock(&self.file).is_some()
    }

    /// Whether the root directory lock fd is still open.
    #[allow(dead_code)]
    fn dir_file_is_open(&self) -> bool {
        crate::lock(&self.dir_file).is_some()
    }
}

/// In-process registry of held root locks, keyed by canonical root
/// path. A second [`Database::open`] *in the same process* shares the
/// existing writer lock (refcounted) instead of failing its own
/// `try_lock` — legitimate same-process opens (tests, embedded
/// readers) stay writers, while a second *process* gets the flock
/// contention path. Entries are removed when the last guard drops;
/// leaked handles (tests that never drop an engine) keep their entry
/// and their lock, which is exactly the OS-level truth. A registry
/// hit is shared only while the registered file still identifies
/// the `<root>/.lock` currently at the path (see [`lock_file_id`]);
/// after a snapshot-install swap the entry is replaced by a fresh
/// lock on the new root's file.
type RootLockRegistry = HashMap<PathBuf, (Arc<RootLockState>, usize, PathBuf)>;

fn root_lock_registry() -> &'static Mutex<RootLockRegistry> {
    static REGISTRY: OnceLock<Mutex<RootLockRegistry>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Test/fault-inject pause hook fired per last-guard release, at
/// the exact point between closing the lock fd and removing the
/// registry entry (both under the registry mutex). It lets a test
/// land a reopen inside that window deterministically (issue #269);
/// production builds never arm it. The hook runs with the registry
/// mutex held, so a reopen it spawns must come from another thread.
/// Root-scoped (like the drop-trash fault hooks): unit tests run in
/// parallel threads of one binary, and one test's armed hook must
/// never fire for another test's root.
#[cfg(any(test, feature = "fault-inject"))]
type RootLockReleaseHook = Arc<dyn Fn() + Send + Sync>;

#[cfg(any(test, feature = "fault-inject"))]
static ROOTLOCK_RELEASE_HOOKS: Mutex<Vec<(PathBuf, RootLockReleaseHook)>> = Mutex::new(Vec::new());

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub(crate) fn arm_rootlock_release_hook(root: &Path, hook: RootLockReleaseHook) {
    crate::lock(&ROOTLOCK_RELEASE_HOOKS).push((root_lock_key(root), hook));
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub(crate) fn clear_rootlock_release_hook(root: &Path) {
    let key = root_lock_key(root);
    crate::lock(&ROOTLOCK_RELEASE_HOOKS).retain(|(k, _)| k != &key);
}

#[cfg(any(test, feature = "fault-inject"))]
fn run_rootlock_release_hook(key: &Path) {
    let hook = crate::lock(&ROOTLOCK_RELEASE_HOOKS)
        .iter()
        .find(|(k, _)| k == key)
        .map(|(_, hook)| Arc::clone(hook));
    if let Some(hook) = hook {
        // A panicking hook must not abort the release (or, during an
        // unwind, abort the process): the close/remove sequence
        // below completes regardless.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| hook()));
    }
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn run_rootlock_release_hook(_key: &Path) {}

/// Canonical registry key for a data root (the root must exist).
fn root_lock_key(root: &Path) -> PathBuf {
    if let Ok(canon) = fs::canonicalize(root) {
        return canon;
    }
    if root.is_absolute() {
        root.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(root)
    }
}

/// Handle keeping a data directory's writer lock held. Held for the
/// life of a writer-mode [`Database`]; the offline clustering
/// converter holds one obtained from [`Database::lock_data_dir`].
/// A read-only guard holds no lock (`state == None`): it exists so a
/// read-only `Database` has the same field shape, and dropping it is
/// a no-op.
#[derive(Debug)]
pub struct RootLockGuard {
    key: PathBuf,
    state: Option<Arc<RootLockState>>,
    /// True only for the acquisition that took the OS lock itself
    /// (not a same-process share of an earlier open's lock, and not
    /// a read-only guard). #515: open-time cleanup sweeps may run
    /// only under a fresh guard — a shared second open in the same
    /// process must not clean up under the first open's live writer.
    fresh: bool,
    /// #514 round 4: shared flocks on every ancestor directory of
    /// the root (canonical and as-passed literal ancestors), held
    /// for this guard's life. A nested opener's shared lock on
    /// this root conflicts with the directory EX lock in `state`;
    /// an enclosing opener's EX on an ancestor conflicts with
    /// these. For a `Database`'s HOT root the ancestors are moved
    /// into the `Database` itself at open, so a snapshot-install
    /// swap (which releases/reacquires this guard) never drops
    /// them; tier and offline guards keep theirs here.
    ancestors: Vec<File>,
    /// The directory lock is unsupported on this filesystem
    /// (fallback: `.lock` file only, nesting undetected).
    #[allow(dead_code)]
    dir_lock_unsupported: bool,
}

impl RootLockGuard {
    /// A guard that holds no lock (read-only open path).
    fn read_only(key: PathBuf) -> Self {
        RootLockGuard {
            key,
            state: None,
            fresh: false,
            ancestors: Vec::new(),
            dir_lock_unsupported: false,
        }
    }

    /// Whether this guard holds the exclusive writer lock.
    pub fn is_exclusive(&self) -> bool {
        self.state.is_some()
    }

    /// Whether this acquisition took the OS lock fresh (vs sharing
    /// a live earlier open's lock in this process).
    pub(crate) fn is_fresh(&self) -> bool {
        self.fresh
    }

    /// Whether directory locks are unsupported for this root's
    /// filesystem (the `.lock`-only fallback is in effect and
    /// nesting is not detected there).
    #[allow(dead_code)]
    pub(crate) fn dir_lock_unsupported(&self) -> bool {
        self.dir_lock_unsupported || self.state.as_ref().is_some_and(|s| s.dir_unsupported)
    }
}

impl Drop for RootLockGuard {
    fn drop(&mut self) {
        let Some(state) = self.state.take() else {
            return;
        };
        {
            let mut registry = crate::lock(root_lock_registry());
            // Only decrement when the registry entry is still *this*
            // guard's generation: after a root swap the entry may have
            // been replaced by a fresh lock on the new root's `.lock`
            // while stale guards of the old generation are still alive.
            let last = match registry.get_mut(&self.key) {
                Some((entry_state, count, _owner)) if Arc::ptr_eq(entry_state, &state) => {
                    *count = count.saturating_sub(1);
                    *count == 0
                }
                _ => false,
            };
            if last {
                // One atomic release step (issue #269): close the fd
                // FIRST, then remove the registry entry, both under
                // the registry mutex. A reopen contends on this same
                // mutex inside `acquire_root_lock`, so it either
                // blocks until the entry is gone *and* the fd closed
                // (then takes a fresh lock), or — when other guards
                // remain (count > 0) — shares the still-open file.
                // It can no longer miss the entry while the old fd
                // still holds the OS lock and come up read-only.
                state.close_file();
                run_rootlock_release_hook(&self.key);
                // Remove only if the entry is still this generation
                // (a hook that drops the mutex is impossible — it
                // runs under it — but a stale entry must never be
                // removed by a guard that does not own it).
                let ours = matches!(
                    registry.get(&self.key),
                    Some((entry_state, _, _)) if Arc::ptr_eq(entry_state, &state)
                );
                if ours {
                    registry.remove(&self.key);
                }
            }
            // Shared-writer path (count > 0): the file stays open and
            // the entry stays; only the refcount dropped. Stale
            // generation (entry replaced/absent): nothing to do —
            // `state` drops below, closing its (old) fd, which
            // cannot affect the live entry's file.
        }
        // `state` (this guard's Arc) drops here. When this was the
        // last guard the file is already closed and the entry
        // removed; when stale, this may be the final Arc and closing
        // happens now, outside the registry — safe because no
        // registry entry points at this state any more.
        drop(state);
    }
}

/// Clear refusal for a root-ownership conflict (#514): the message
/// always names the contested root and why it cannot be opened.
fn owner_refusal(msg: String) -> Error {
    Error::Repl(format!("tiering: {msg}"))
}

/// An exclusive directory lock taken ahead of a rename (snapshot
/// install: the incoming tree is locked BEFORE it is renamed onto
/// the live root path, so the lock follows the inode through the
/// rename and there is no unprotected instant for the new tree).
/// `file == None` + `unsupported` = the filesystem cannot flock
/// directories (the `.lock`-only fallback).
#[derive(Debug)]
pub(crate) struct PreparedDirLock {
    file: Option<File>,
    /// #516: the incoming tree's `<path>/.lock` file, already
    /// flocked exclusively before any rename, with its
    /// [`lock_file_id`] at lock time. The lock follows the inode
    /// through the rename onto the live root path, and
    /// `acquire_root_lock_owned` reuses it (inode-validated) as
    /// the new root's `.lock`, so the new tree's `.lock` is never
    /// unlocked at any instant of the install - including on
    /// filesystems where directory flocking is unsupported and
    /// this file lock is the only same-root exclusion.
    lock_file: Option<File>,
    lock_id: Option<file_id::FileId>,
    unsupported: bool,
}

/// #516: the outgoing hot root's locks (directory EX and `.lock`
/// file), taken out of the live state at `release_root_lock` and
/// held across the whole snapshot swap (Unix; on Windows the fds
/// must close so the directory rename can proceed at all, as
/// before). At every instant of the swap at least one tree at the
/// root path - the old one before the exchange/renames, the new
/// one after - has both locks held: the outgoing pair here, the
/// incoming pair in the [`PreparedDirLock`]. Dropped by
/// `reacquire_root_lock` only after the new guard holds its locks
/// (success), or closed over by an explicit reuse when a rollback
/// restored the old tree (the stashed fds *are* that tree's locks,
/// so no re-lock - and no unlocked gap - is needed).
#[derive(Debug)]
struct SwapOldLocks {
    dir: Option<File>,
    lock_file: Option<File>,
    lock_id: Option<file_id::FileId>,
    dir_unsupported: bool,
}

/// Test/fault-inject hook: pretend directory locking is unsupported
/// for `root` (simulates an NFS-like filesystem): opens fall back
/// to the `.lock` file only, with the warning logged. Root-scoped
/// (canon key) like the other root hooks.
#[cfg(any(test, feature = "fault-inject"))]
static DIR_LOCK_UNSUPPORTED_ROOTS: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

#[cfg(any(test, feature = "fault-inject"))]
pub fn arm_dir_lock_unsupported_for(root: &Path) {
    let _ = fs::create_dir_all(root);
    crate::lock(&DIR_LOCK_UNSUPPORTED_ROOTS).push(root_lock_key(root));
}

#[cfg(any(test, feature = "fault-inject"))]
pub fn disarm_dir_lock_unsupported_for(root: &Path) {
    let key = root_lock_key(root);
    crate::lock(&DIR_LOCK_UNSUPPORTED_ROOTS).retain(|k| k != &key);
}

#[cfg(any(test, feature = "fault-inject"))]
fn dir_lock_unsupported_armed(key: &Path) -> bool {
    crate::lock(&DIR_LOCK_UNSUPPORTED_ROOTS).contains(&key.to_path_buf())
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn dir_lock_unsupported_armed(_key: &Path) -> bool {
    false
}

/// Whether an io error from a directory flock attempt means "this
/// filesystem cannot flock directories" (NFS returns EBADF: an
/// exclusive lock needs a write fd a directory cannot have there;
/// some filesystems answer EOPNOTSUPP/ENOLCK/ENOSYS/EINVAL).
/// Contention (WouldBlock) and permission errors are NOT this.
#[cfg(unix)]
fn dir_lock_error_is_unsupported(e: &std::io::Error) -> bool {
    matches!(e.raw_os_error(), Some(9 | 22 | 38 | 46 | 95))
        || e.kind() == std::io::ErrorKind::Unsupported
}

/// Result of one directory-lock attempt.
#[cfg(unix)]
enum DirLockOne {
    Locked(File),
    /// Ancestor could not be opened (EACCES on an 0711 ancestor,
    /// or vanished): skipped, per the design's stated hole.
    Skipped,
    /// Held by another live server: retry briefly, then refuse.
    Blocked(PathBuf),
    /// Filesystem cannot flock directories.
    Unsupported(PathBuf, std::io::Error),
}

#[cfg(unix)]
fn lock_dir_one(path: &Path, exclusive: bool) -> DirLockOne {
    use std::os::unix::fs::MetadataExt;
    use std::time::{Duration, Instant};
    // Retry budget ~1 s: short-lived foreign flocks on directories
    // (systemd-tmpfiles) must not refuse a boot, a live server's
    // lock still refuses after the budget expires.
    let deadline = Instant::now() + Duration::from_millis(1000);
    loop {
        let file = match File::open(path) {
            Ok(f) => f,
            Err(e)
                if !exclusive
                    && matches!(
                        e.kind(),
                        std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::NotFound
                    ) =>
            {
                return DirLockOne::Skipped;
            }
            Err(e) if dir_lock_error_is_unsupported(&e) => {
                return DirLockOne::Unsupported(path.to_path_buf(), e);
            }
            Err(e) => {
                // An unreadable own directory is unexpected: treat
                // like a skip only for ancestors (handled above);
                // for the root itself surface it via Blocked is
                // wrong, so Unsupported is also wrong - retry is
                // pointless, but the caller must not proceed as if
                // locked. Report as Blocked with the io error in
                // the name slot is confusing; use Unsupported only
                // for the classified set, else fail the open.
                return DirLockOne::Unsupported(path.to_path_buf(), e);
            }
        };
        // Verify the fd still names `path` (a racing rename could
        // have swapped the directory between open and lock).
        let same_inode = file
            .metadata()
            .ok()
            .zip(fs::metadata(path).ok())
            .map(|(a, b)| a.dev() == b.dev() && a.ino() == b.ino())
            .unwrap_or(false);
        if !same_inode {
            if Instant::now() < deadline {
                std::thread::sleep(Duration::from_millis(10));
                continue;
            }
            return DirLockOne::Blocked(path.to_path_buf());
        }
        let res = if exclusive {
            file.try_lock()
        } else {
            file.try_lock_shared()
        };
        match res {
            Ok(()) => return DirLockOne::Locked(file),
            Err(std::fs::TryLockError::WouldBlock) => {
                if Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(25));
                    continue;
                }
                return DirLockOne::Blocked(path.to_path_buf());
            }
            Err(std::fs::TryLockError::Error(e)) => {
                if dir_lock_error_is_unsupported(&e) {
                    return DirLockOne::Unsupported(path.to_path_buf(), e);
                }
                // Any other lock error on the root's own directory
                // must fail loudly: map to Blocked (a refusal
                // naming the directory) rather than proceeding
                // unlocked. On ancestors the caller skips only
                // EACCES opens; a lock error there also refuses.
                let _ = &e;
                return DirLockOne::Blocked(path.to_path_buf());
            }
        }
    }
}

/// Directory locks taken for one root: shared locks on every
/// ancestor plus (fresh acquires) the exclusive lock on the root.
struct DirLocks {
    ancestors: Vec<File>,
    own: Option<File>,
    unsupported: bool,
}

/// Ancestor directories to shared-lock for a root: canonical
/// ancestors top-down, then as-passed (literal) ancestors top-down
/// that canonicalization did not already cover. The literal set
/// catches a root reached through a symlink inside a live root
/// (`<live>/link/b`): its canonical ancestors never mention
/// `<live>`, its literal ones do. Duplicate inodes are harmless
/// (shared/shared never conflicts).
fn ancestor_lock_paths(canon: &Path, display: &Path) -> Vec<PathBuf> {
    let mut out: Vec<PathBuf> = canon.ancestors().skip(1).map(|p| p.to_path_buf()).collect();
    out.reverse();
    let display_abs = if display.is_absolute() {
        display.to_path_buf()
    } else {
        std::env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join(display)
    };
    let mut seen: HashSet<PathBuf> = out.iter().cloned().collect();
    let mut literal: Vec<PathBuf> = display_abs
        .ancestors()
        .skip(1)
        .map(|p| p.to_path_buf())
        .collect();
    literal.reverse();
    for anc in literal {
        if seen.insert(anc.clone()) {
            out.push(anc);
        }
    }
    out
}

fn warn_dir_lock_unsupported(canon: &Path, what: &str) {
    crate::log_line!(
        "warning: directory lock unsupported for root {} ({}); \
         nesting not detected on this filesystem - same-root \
         exclusivity via .lock only, nested roots are NOT refused there",
        canon.display(),
        what
    );
}

/// Take shared locks on all ancestors of `canon` (literal set per
/// `ancestor_lock_paths`). `Ok((files, unsupported))`: on an
/// unsupported filesystem the taken locks are dropped and
/// `unsupported` is true (the caller falls back as a whole).
#[cfg(unix)]
fn lock_ancestors(canon: &Path, display: &Path) -> Result<(Vec<File>, bool)> {
    let mut held = Vec::new();
    for anc in ancestor_lock_paths(canon, display) {
        match lock_dir_one(&anc, false) {
            DirLockOne::Locked(f) => held.push(f),
            DirLockOne::Skipped => {}
            DirLockOne::Unsupported(path, e) => {
                warn_dir_lock_unsupported(canon, &format!("{}: {e}", path.display()));
                return Ok((Vec::new(), true));
            }
            DirLockOne::Blocked(path) => {
                return Err(owner_refusal(format!(
                    "root {} cannot be opened: ancestor directory {} is \
                     locked by another live server (a data/tier root has \
                     one owner); stop the other server or move this root \
                     outside it",
                    display.display(),
                    path.display()
                )));
            }
        }
    }
    Ok((held, false))
}

#[cfg(not(unix))]
fn lock_ancestors(_canon: &Path, _display: &Path) -> Result<(Vec<File>, bool)> {
    Ok((Vec::new(), false))
}

/// Take the full directory-lock set for a fresh writer acquire of
/// `canon` (+ shared ancestors). A `prepared` lock (snapshot
/// install) is used as the own-directory lock when its inode still
/// matches `canon`; a mismatch drops it and locks afresh.
fn acquire_dir_locks(
    canon: &Path,
    display: &Path,
    prepared: Option<PreparedDirLock>,
) -> Result<DirLocks> {
    if dir_lock_unsupported_armed(canon) {
        warn_dir_lock_unsupported(canon, "simulated unsupported (fault-inject)");
        return Ok(DirLocks {
            ancestors: Vec::new(),
            own: None,
            unsupported: true,
        });
    }
    let (ancestors, unsupported) = lock_ancestors(canon, display)?;
    if unsupported {
        return Ok(DirLocks {
            ancestors: Vec::new(),
            own: None,
            unsupported: true,
        });
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if let Some(prep) = prepared {
            if prep.unsupported {
                warn_dir_lock_unsupported(canon, "prepared directory lock unsupported");
                return Ok(DirLocks {
                    ancestors: Vec::new(),
                    own: None,
                    unsupported: true,
                });
            }
            if let Some(f) = prep.file {
                let same = f
                    .metadata()
                    .ok()
                    .zip(fs::metadata(canon).ok())
                    .map(|(a, b)| a.dev() == b.dev() && a.ino() == b.ino())
                    .unwrap_or(false);
                if same {
                    return Ok(DirLocks {
                        ancestors,
                        own: Some(f),
                        unsupported: false,
                    });
                }
                // Stale prepared lock (rollback restored the old
                // tree): drop it and lock the real root below.
            }
        }
        match lock_dir_one(canon, true) {
            DirLockOne::Locked(f) => Ok(DirLocks {
                ancestors,
                own: Some(f),
                unsupported: false,
            }),
            DirLockOne::Skipped => Err(owner_refusal(format!(
                "root {} cannot be opened: its directory cannot be locked \
                 (unreadable); a data/tier root has one owner",
                display.display()
            ))),
            DirLockOne::Unsupported(path, e) => {
                warn_dir_lock_unsupported(canon, &format!("{}: {e}", path.display()));
                Ok(DirLocks {
                    ancestors: Vec::new(),
                    own: None,
                    unsupported: true,
                })
            }
            DirLockOne::Blocked(path) => Err(owner_refusal(format!(
                "root {} is locked by another live server (directory {}); \
                 a data/tier root has one owner - stop the other server first",
                display.display(),
                path.display()
            ))),
        }
    }
    #[cfg(not(unix))]
    {
        let _ = prepared;
        Ok(DirLocks {
            ancestors,
            own: None,
            unsupported: false,
        })
    }
}

/// #516: flock `<dir>/.lock` exclusively ahead of renaming `dir`
/// (creating the file when the incoming tree carries none, as a
/// snapshot copy normally does not). A live holder refuses the
/// install loudly; an unsupported filesystem (the same errno
/// classes as directory flocking) degrades to no file lock, which
/// the caller treats like the directory-lock fallback. Non-Unix:
/// no file lock is taken - the fd would block the directory
/// rename itself (Windows), so the pre-#516 close-and-reopen
/// behaviour stands there.
#[cfg(unix)]
fn lock_incoming_lock_file(dir: &Path) -> Result<(Option<File>, Option<file_id::FileId>)> {
    let lock_path = dir.join(".lock");
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&lock_path)?;
    match file.try_lock() {
        Ok(()) => Ok((Some(file), lock_file_id(&lock_path))),
        Err(std::fs::TryLockError::WouldBlock) => Err(owner_refusal(format!(
            "directory {} .lock file is locked by another live server; \
             snapshot install refused",
            dir.display()
        ))),
        Err(std::fs::TryLockError::Error(e)) => {
            if dir_lock_error_is_unsupported(&e) {
                warn_dir_lock_unsupported(dir, &format!("lock file: {e}"));
                Ok((None, None))
            } else {
                Err(Error::Io(e))
            }
        }
    }
}

#[cfg(not(unix))]
fn lock_incoming_lock_file(_dir: &Path) -> Result<(Option<File>, Option<file_id::FileId>)> {
    Ok((None, None))
}

/// Take an exclusive directory lock on `path` ahead of renaming it
/// (snapshot install's incoming tree), plus (#516) the exclusive
/// lock on its `.lock` file. Unsupported filesystem =
/// `Ok(unsupported)` fallback, never a refusal to install; a
/// *held* directory or `.lock` lock is a refusal.
pub(crate) fn prepare_dir_lock_exclusive(path: &Path) -> Result<PreparedDirLock> {
    let (lock_file, lock_id) = lock_incoming_lock_file(path)?;
    if dir_lock_unsupported_armed(path) {
        warn_dir_lock_unsupported(path, "simulated unsupported (fault-inject)");
        return Ok(PreparedDirLock {
            file: None,
            lock_file,
            lock_id,
            unsupported: true,
        });
    }
    #[cfg(unix)]
    {
        Ok(match lock_dir_one(path, true) {
            DirLockOne::Locked(f) => PreparedDirLock {
                file: Some(f),
                lock_file,
                lock_id,
                unsupported: false,
            },
            DirLockOne::Unsupported(p, e) => {
                warn_dir_lock_unsupported(path, &format!("{}: {e}", p.display()));
                PreparedDirLock {
                    file: None,
                    lock_file,
                    lock_id,
                    unsupported: true,
                }
            }
            DirLockOne::Blocked(p) => {
                return Err(owner_refusal(format!(
                    "directory {} is locked by another live server; \
                     snapshot install refused",
                    p.display()
                )));
            }
            DirLockOne::Skipped => {
                return Err(owner_refusal(format!(
                    "directory {} cannot be locked for snapshot install",
                    path.display()
                )));
            }
        })
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        let _ = (lock_file, lock_id);
        Ok(PreparedDirLock {
            file: None,
            lock_file: None,
            lock_id: None,
            unsupported: true,
        })
    }
}

/// Whether `name` (a root-level file name) is a transient
/// atomic-write staging temp: a `.repl_state.tmp.<pid>.<seq>`
/// persist temp (#588/#561, plus the legacy flat
/// `.repl_state.tmp`) or a `.roles` persist temp (#615; the
/// current writer uses the fixed `.roles.tmp`, `.roles.bak.tmp`
/// is the round-1 staging name the snapshot/backup walks already
/// exclude). These names are only ever rename sources at the
/// data root — never committed data — so a tree walk may exclude
/// them by name and a fresh root-lock holder may sweep them.
/// Nested look-alikes are NOT covered: the writers stage only at
/// the root, so only root-level names are provably staging.
pub(crate) fn is_root_transient_tmp_name(name: &str) -> bool {
    name.starts_with(".repl_state.tmp") || name == ".roles.tmp" || name == ".roles.bak.tmp"
}

/// Remove SIGKILL-leftover root transient temp files
/// (see [`is_root_transient_tmp_name`]) from `root`
/// (#588, extended to `.roles.tmp` by #615). Callers must hold
/// `<root>/.lock` freshly (exclusive in-process and
/// cross-process) so no live persist can be mid-rename;
/// best-effort (a vanished root is fine).
pub(crate) fn sweep_root_transient_tmps(root: &Path) {
    if let Ok(rd) = fs::read_dir(root) {
        for entry in rd.flatten() {
            if is_root_transient_tmp_name(&entry.file_name().to_string_lossy()) {
                let _ = fs::remove_file(entry.path());
            }
        }
    }
}

/// Try to take the exclusive writer lock on `<root>/.lock`, then
/// the directory intention locks (#514 round 4).
///
/// Same-process re-opens of an already-locked root share the held
/// lock (refcount++); a share takes no second directory EX (it
/// would self-conflict) but does take its own ancestor shared
/// locks. `Ok((guard, false))` = writer mode;
/// `Ok((guard, true))` = another process holds the `.lock` and the
/// caller is read-only (equal root only - read-only opens take no
/// directory locks); `Err(ReadOnly)` when `must_exclusive`
/// (offline converter) cannot take the `.lock`. A directory-lock
/// conflict after the `.lock` succeeds is always an `Err` naming
/// the directory, never a read-only degrade: this open is nested
/// with a live server. The owner's server identity is its
/// hot-root key (`owner`); an acquisition whose key is already
/// held in this process by a *different* owner is refused
/// instead of shared, whatever `must_exclusive` says (#514 round
/// 2, B1). No marker is written to or read from the `.lock` file
/// any more (round 4): its content is ignored entirely.
fn acquire_root_lock(root: &Path, must_exclusive: bool) -> Result<(RootLockGuard, bool)> {
    acquire_root_lock_owned(root, must_exclusive, &root_lock_key(root), None)
}

fn acquire_root_lock_owned(
    root: &Path,
    must_exclusive: bool,
    owner: &Path,
    prepared: Option<PreparedDirLock>,
) -> Result<(RootLockGuard, bool)> {
    let key = root_lock_key(root);
    let lock_path = root.join(".lock");
    let mut registry = crate::lock(root_lock_registry());
    let mut dead_entry = false;
    if let Some((state, count, entry_owner)) = registry.get_mut(&key) {
        // Share only if the registered lock still identifies the
        // file currently at `<root>/.lock`. After a snapshot-install
        // root swap the path names a new tree: the registered state
        // points at the renamed-aside file and sharing it would
        // leave the new root's `.lock` unlocked (and absent). Fall
        // through to a fresh acquisition on the new file; the stale
        // entry is replaced on success (its surviving guards no-op
        // in `Drop` via the identity check there).
        // A zero-refcount or already-closed entry is dead (only
        // reachable if a release was interrupted by a panic between
        // the refcount reaching zero and the entry removal): never
        // share it — drop it and acquire fresh below.
        let dead = *count == 0 || !state.file_is_open();
        let aliased = state.id.is_some() && state.id != lock_file_id(&lock_path);
        if !dead && !aliased {
            // #514 round 2 (B1): a key already held by a different
            // owner refuses whatever `must_exclusive` says — a tier
            // root of one live server can never become the hot root
            // (or tier root) of another in this process. Same-owner
            // re-opens (owner == own hot key) still share.
            if entry_owner.as_path() != owner {
                return Err(Error::ReadOnly(format!(
                    "root {} is locked by another live server in this process \
                     (owner root {}); a data/tier root has one owner",
                    root.display(),
                    entry_owner.display()
                )));
            }
            // Same-owner share: no second directory EX (the shared
            // state already holds it), but this guard takes its own
            // ancestor shared locks so its protection survives the
            // first handle closing. A conflict here refuses the
            // share (count restored before returning).
            let (ancestors, unsupported) = if state.dir_unsupported {
                (Vec::new(), true)
            } else {
                lock_ancestors(&key, root)?
            };
            let ancestors = if unsupported { Vec::new() } else { ancestors };
            *count += 1;
            return Ok((
                RootLockGuard {
                    key,
                    state: Some(Arc::clone(state)),
                    fresh: false,
                    ancestors,
                    dir_lock_unsupported: state.dir_unsupported || unsupported,
                },
                false,
            ));
        }
        dead_entry = dead;
    }
    if dead_entry {
        registry.remove(&key);
    }
    // #516: a prepared lock file (snapshot install's incoming
    // tree, flocked before the rename) whose identity still
    // matches `<root>/.lock` is reused as-is: this acquisition
    // never passes through an unlocked instant for the new tree.
    // A mismatch (rollback restored another tree) drops it and
    // acquires the file at `root` afresh below.
    let mut prepared = prepared;
    let prepared_lock_file = prepared
        .as_mut()
        .and_then(|p| p.lock_file.take())
        .filter(|_| {
            prepared
                .as_ref()
                .and_then(|p| p.lock_id.as_ref())
                .is_some_and(|id| Some(id) == lock_file_id(&lock_path).as_ref())
        });
    let file: File = match prepared_lock_file {
        Some(f) => f,
        None => {
            let f = OpenOptions::new()
                .create(true)
                .read(true)
                .write(true)
                .truncate(false)
                .open(&lock_path)?;
            match f.try_lock() {
                Ok(()) => f,
                Err(std::fs::TryLockError::WouldBlock) => {
                    if must_exclusive {
                        return Err(Error::ReadOnly(format!(
                            "data directory {} is locked by another process ({}); \
                             stop the running server first",
                            root.display(),
                            lock_path.display()
                        )));
                    }
                    return Ok((RootLockGuard::read_only(key), true));
                }
                Err(std::fs::TryLockError::Error(e)) => return Err(Error::Io(e)),
            }
        }
    };
    // Directory intention locks AFTER the `.lock` succeeds:
    // equal-root contention already resolved above (read-only /
    // must-exclusive refusal), so a block here is a nesting
    // conflict and an error, never read-only. On failure `file`
    // drops, releasing the `.lock` again.
    let dir_locks = acquire_dir_locks(&key, root, prepared)?;
    let id = lock_file_id(&lock_path);
    let state = Arc::new(RootLockState {
        file: Mutex::new(Some(file)),
        dir_file: Mutex::new(dir_locks.own),
        dir_unsupported: dir_locks.unsupported,
        id,
    });
    registry.insert(key.clone(), (Arc::clone(&state), 1, owner.to_path_buf()));
    Ok((
        RootLockGuard {
            key,
            state: Some(state),
            fresh: true,
            ancestors: dir_locks.ancestors,
            dir_lock_unsupported: dir_locks.unsupported,
        },
        false,
    ))
}

/// Partitions recovery skipped as damaged (#468): partition root ->
/// the refusal message. A skipped partition's files stay untouched
/// and every read/write access through this [`Database`]'s tables
/// refuses loudly with the recorded reason instead of serving
/// partial data; other partitions are unaffected. Entries are
/// recorded by `recover_all`/`recover_partition` (and refreshed
/// read-only after a snapshot swap), cleared by a successful
/// recovery of that partition, and keyed by both the raw path and
/// its canonical form so tier-resolved lookups hit either spelling.
/// The `nonempty` flag keeps the healthy-tree append path at one
/// atomic load.
#[derive(Debug)]
pub(crate) struct DamagedRegistry {
    map: Mutex<HashMap<PathBuf, String>>,
    nonempty: AtomicBool,
}

impl DamagedRegistry {
    fn new() -> Self {
        DamagedRegistry {
            map: Mutex::new(HashMap::new()),
            nonempty: AtomicBool::new(false),
        }
    }

    pub(crate) fn register(&self, path: &Path, message: String) {
        let mut map = crate::lock(&self.map);
        map.insert(path.to_path_buf(), message.clone());
        if let Ok(canon) = fs::canonicalize(path) {
            map.entry(canon).or_insert(message);
        }
        self.nonempty.store(true, Ordering::SeqCst);
    }

    pub(crate) fn clear(&self, path: &Path) {
        let mut map = crate::lock(&self.map);
        map.remove(path);
        if let Ok(canon) = fs::canonicalize(path) {
            map.remove(&canon);
        }
        if map.is_empty() {
            self.nonempty.store(false, Ordering::SeqCst);
        }
    }

    pub(crate) fn clear_all(&self) {
        crate::lock(&self.map).clear();
        self.nonempty.store(false, Ordering::SeqCst);
    }

    pub(crate) fn is_nonempty(&self) -> bool {
        self.nonempty.load(Ordering::SeqCst)
    }

    pub(crate) fn error_for(&self, path: &Path) -> Option<String> {
        if !self.is_nonempty() {
            return None;
        }
        let map = crate::lock(&self.map);
        if let Some(msg) = map.get(path) {
            return Some(msg.clone());
        }
        // Raw forms disagree (relative vs absolute, symlink spellings):
        // retry under the canonical key. Callers on hot paths gate on
        // `is_nonempty` first, so this syscall only runs when some
        // partition actually is damaged.
        if let Ok(canon) = fs::canonicalize(path) {
            return map.get(&canon).cloned();
        }
        None
    }

    /// Raw-form membership test for the catalog snapshot fast path
    /// (template paths are built by the same tier-root joins recovery
    /// reports, so the raw form hits without a canonicalize syscall).
    pub(crate) fn contains_raw(&self, path: &Path) -> bool {
        self.is_nonempty() && crate::lock(&self.map).contains_key(path)
    }
}

/// WAL opened during `Database::open` (writer opens that will
/// replay) so the manifest boot cut can reuse the exact
/// `Wal::open` scan tip instead of re-verifying every frame body
/// in a separate predicate pass (#450 F2). `tip` is set either
/// from that open or by `init_replication` when it opens (or
/// already holds) the WAL before its boot-form `recover_all`.
/// Cleared on snapshot-install root swap (`release_root_lock`):
/// the tip belongs to the swapped-out tree.
struct BootWal {
    wal: Option<Arc<crate::repl::Wal>>,
    tip: Option<u64>,
}

impl BootWal {
    fn covers_tip(&self) -> Option<u64> {
        match &self.wal {
            Some(w) => Some(w.last_seq()),
            None => self.tip,
        }
    }
}

impl std::fmt::Debug for BootWal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BootWal")
            .field("open", &self.wal.is_some())
            .field("tip", &self.tip)
            .finish()
    }
}

/// A database rooted at a directory. Cheap to think of as a handle: tables
/// created from it share its symbol dictionary.
#[derive(Debug)]
pub struct Database {
    root: PathBuf,
    /// Real replicated WAL directory as configured by the caller
    /// (`ReplState::wal_dir()`; `None` for plain library opens,
    /// whose WAL — if the tree carries one at all — is the
    /// default `<root>/wal`). Pointer recovery's missing-payload
    /// deferral (#509) keys off this hot-root location for EVERY
    /// partition, tier-resident ones included; deriving it from
    /// a partition's own (possibly warm/cold) root was the review
    /// NO-GO tier gap.
    wal_dir: Option<PathBuf>,
    /// Storage-tier registry (hot/warm/cold placement + moves),
    /// shared with every [`Table`] this database creates.
    tiers: Arc<crate::tiering::TierRegistry>,
    symbols: Arc<Mutex<SymbolDictionary>>,
    /// True when another process holds the writer lock: recovery was
    /// skipped at open and writes fail with [`Error::ReadOnly`].
    /// Shared (`Arc`) with every [`Table`] this database creates.
    read_only: Arc<AtomicBool>,
    /// Whether `Table::append` may auto-seal older partitions locally
    /// (DELETE design §8.4.3 rule 1). Shared with every [`Table`] this
    /// database creates. Replicated engines set it false: in cluster
    /// mode layouts may change only through the log, so the leader
    /// proposes `SealPartition` records instead and every node applies
    /// them at the same log position. Standalone databases keep the
    /// historical best-effort auto-seal behaviour.
    auto_seal_allowed: Arc<AtomicBool>,
    /// Partitions recovery skipped as damaged (#468), shared with
    /// every [`Table`] this database creates.
    damaged: Arc<DamagedRegistry>,
    /// Per-table `.schema` version sets captured by the last complete
    /// [`Database::refresh_damaged_partitions`] pass (#229): `None`
    /// until such a pass ran on this tree (a read-only open runs no
    /// recovery; a pass that hits an unreadable date directory stores
    /// nothing). The standalone mixed-version refusal reads this
    /// instead of re-scanning every partition `.schema` a second time
    /// during the same open.
    schema_versions: Mutex<Option<BTreeMap<String, BTreeSet<u64>>>>,
    /// Boot-cut WAL reuse (#450 F2): the `Wal::open` this open
    /// performed (writer + boot-cut opens with a config) and/or
    /// its tip, so `recover_all`'s coverage gate reads the scan
    /// `Wal::open` already made instead of re-reading the segment.
    /// Boxed like the #514 lock fields: `Database` is the large
    /// `Backend::Disk` variant and must stay under clippy's
    /// `large_enum_variant` threshold.
    boot_wal: Box<Mutex<BootWal>>,
    /// Stops and joins this root's drop-trash reaper thread at drop
    /// (round 2; declared before `lock_guard` so fields dropping in
    /// order stop the reaper before the writer lock is released).
    _drop_trash_reaper_guard: DropTrashReaperGuard,
    /// The held writer lock (releasable/reacquirable around a
    /// snapshot-install root swap). `None` only transiently during
    /// that swap.
    // Boxed: `RootLockGuard` grew with the round-4 ancestor locks,
    // and `Database` is stored inline in the engine's `Backend`
    // enum (kept small for `clippy::large_enum_variant`).
    lock_guard: Box<Mutex<Option<RootLockGuard>>>,
    /// #514: one owner lock per non-hot tier root, held for this
    /// database's life and released on drop. Deliberately NOT
    /// released by the snapshot-install hot-root swap: tier roots
    /// are not renamed by an install, so these guards (and their OS
    /// locks) survive it untouched — no loss, no deadlock.
    tier_lock_guards: Vec<RootLockGuard>,
    /// #514 round 4: the hot root's ancestor shared directory
    /// locks, held by the `Database` itself (not by `lock_guard`)
    /// so a snapshot-install swap - which releases and reacquires
    /// the hot guard - never drops them: an enclosing opener stays
    /// refused for the whole install. Boxed so `Database` stays
    /// small (it is stored inline in the engine's `Backend` enum).
    hot_dir_ancestors: Box<Mutex<Vec<File>>>,
    /// Directory EX lock pre-taken on a snapshot install's
    /// incoming tree, handed to the reacquired hot guard (the lock
    /// follows the inode through the rename - no gap). Consumed
    /// (and inode-validated) by `reacquire_root_lock`; a rollback
    /// to the old tree drops it as a mismatch and locks afresh.
    /// Boxed (with `hot_dir_ancestors`) so `Database` stays small:
    /// it is stored inline in the engine's `Backend` enum.
    pending_dir_lock: Box<Mutex<Option<Box<PreparedDirLock>>>>,
    /// The OLD hot root's locks (directory EX + `.lock` file,
    /// #516), kept across a snapshot swap when this guard was the
    /// sole holder: taken out of the state at `release_root_lock`
    /// (only when a prepared incoming lock is pending) so an
    /// equal-root opener still conflicts with them during the
    /// whole swap. `reacquire_root_lock` drops them only after
    /// the new guard holds its own locks, or reuses them directly
    /// when a rollback restored the old tree (the stashed fds are
    /// that tree's locks; a second EX fd would self-conflict).
    /// The install's atomic directory exchange (Linux) removes
    /// the path-missing instant between the two renames; the
    /// two-rename fallback keeps the pre-#516 crash-recovery
    /// states, and startup reconciliation handles them loudly.
    swap_old_locks: Box<Mutex<Option<SwapOldLocks>>>,
}

/// F-03 startup reconciliation for snapshot-install root swaps.
///
/// A crash between `<root>` → `<root>.old-<ts>` and
/// `<root>.incoming-<ts>` → `<root>` leaves the live root missing
/// with the only copy of the data beside it. Opening must never
/// silently create an empty database in that state (it would boot
/// empty under the same identity and diverge from the orphaned
/// tree):
///
/// - root missing + `.old-*`/`.diverged-*` sibling → rename the
///   newest sibling back to `root` and sync the parent directory.
/// - root present but empty (nothing but a possible stale `.lock`)
///   + such a sibling → refuse to boot with a loud error.
/// - root present with real content → the live root wins; siblings
///   (e.g. a deliberately preserved `.diverged-*` tree) are left
///   alone.
fn reconcile_snapshot_root(root: &Path) -> Result<()> {
    let sibling = newest_snapshot_sibling(root)?;
    if root.exists() {
        let empty = root_is_emptyish(root)?;
        if let Some(sibling) = sibling.filter(|_| empty) {
            return Err(Error::Repl(format!(
                "refusing to open empty database at {}: snapshot sibling {} \
                 exists and may be the only copy of the live data (crash \
                 during snapshot install?); restore it manually \
                 (rename it to {}) and retry",
                root.display(),
                sibling.display(),
                root.display()
            )));
        }
        return Ok(());
    }
    if let Some(sibling) = sibling {
        crate::log_line!(
            "warning: database root {} is missing but snapshot sibling {} \
             exists; restoring it as the live root (interrupted snapshot \
             install)",
            root.display(),
            sibling.display()
        );
        fs::rename(&sibling, root)?;
        if let Some(parent) = root.parent() {
            if !parent.as_os_str().is_empty() {
                crate::partition::sync_dir(parent)?;
            }
        }
    }
    Ok(())
}

fn root_is_emptyish(root: &Path) -> Result<bool> {
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        let name = entry.file_name();
        if name.to_string_lossy() != ".lock" {
            return Ok(false);
        }
    }
    Ok(true)
}

fn newest_snapshot_sibling(root: &Path) -> Result<Option<PathBuf>> {
    let Some(name) = root.file_name() else {
        return Ok(None);
    };
    let name = name.to_string_lossy();
    let old_prefix = format!("{name}.old-");
    let diverged_prefix = format!("{name}.diverged-");
    let incoming_prefix = format!("{name}.incoming-");
    let parent = root
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map(|p| p.to_path_buf())
        .unwrap_or_else(|| PathBuf::from("."));
    let mut best: Option<(std::time::SystemTime, PathBuf)> = None;
    // A `.diverged-` copy is KEPT after a successful install (it holds
    // the node's set-aside data), so on its own it must neither be
    // restored as live data nor block an empty root. It is the live
    // data only if an install was interrupted, which leaves the
    // `.incoming-` tree behind. `.old-` copies are removed on success.
    let mut best_diverged: Option<(std::time::SystemTime, PathBuf)> = None;
    let mut interrupted = false;
    let rd = match fs::read_dir(&parent) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(e.into()),
    };
    for entry in rd {
        let entry = entry?;
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let fname = entry.file_name();
        let fname = fname.to_string_lossy();
        if fname.starts_with(&incoming_prefix) {
            interrupted = true;
            continue;
        }
        let diverged = fname.starts_with(&diverged_prefix);
        if !diverged && !fname.starts_with(&old_prefix) {
            continue;
        }
        let slot = if diverged {
            &mut best_diverged
        } else {
            &mut best
        };
        let modified = entry
            .metadata()
            .and_then(|m| m.modified())
            .unwrap_or(std::time::UNIX_EPOCH);
        let replace = match slot {
            None => true,
            Some((best_time, best_path)) => {
                modified > *best_time || (modified == *best_time && path > *best_path)
            }
        };
        if replace {
            *slot = Some((modified, path));
        }
    }
    if interrupted {
        best = best.max(best_diverged);
    }
    Ok(best.map(|(_, p)| p))
}

/// Encoded file stem of the table name in a DROP marker filename
/// (issue #581 round 2). This used to hex-encode every byte, which
/// doubles the length: at the 208-byte name bound the marker and
/// trash names reached 422/428 bytes and DROP TABLE of any name
/// ≥117 bytes silently failed part-way (marker write refused,
/// partition dirs stranded, same-name CREATE then failing with
/// "table already exists"). The escaped stem is injective over
/// validated names, contains no `.` or path separator, and is at
/// most `MAX_FILE_STEM_LEN` bytes, so `.drop-<stem>` (6 overhead),
/// `.drop-<stem>.tmp` (10) and
/// `.drop-trash-<stem>-<pid>-<counter>` (44 at type maxima) all fit
/// NAME_MAX.
fn drop_marker_name(table: &str) -> String {
    crate::types::column_file_name(table).into_string()
}

/// Inverse of [`drop_marker_name`]: decode an escaped stem back to
/// the logical table name. Only canonical stems of valid names are
/// accepted (re-encoding must reproduce the stem exactly and the
/// decoded name must pass `validate_name`), so a stray file that
/// merely starts with `.drop-` is never mistaken for a marker.
fn drop_name_from_marker(stem: &str) -> Option<String> {
    let decoded = crate::types::decode_file_stem(stem);
    if crate::types::column_file_name(&decoded).as_str() != stem {
        return None;
    }
    crate::types::validate_name(&decoded).ok()?;
    Some(decoded)
}

/// Durable marker written in the data root before a table's partition
/// directories are removed (DROP TABLE / table replacement). Its
/// presence means "finish removing this table's partitions on the next
/// writable open"; it is removed only after the parent date directories
/// have been fsynced.
pub(crate) fn drop_marker_path(root: &Path, table: &str) -> PathBuf {
    root.join(format!(".drop-{}", drop_marker_name(table)))
}

/// Basename prefix of a detached DROP generation: when a table is
/// dropped, each `<date>/<table>` partition directory is first renamed
/// to a unique `.drop-trash-<stem(table)>-<pid>-<counter>` sibling
/// (see [`detach_dropped_table_dirs`]). The rename atomically detaches
/// the name — a same-name CREATE immediately gets a fresh directory
/// and can never see the old generation's files — while readers
/// holding snapshots/mmaps keep their inodes. The trash directory is
/// then deleted best-effort; anything left is swept by
/// [`sweep_drop_trash`] (next CREATE/DROP resolution and every startup
/// in [`complete_pending_drops`]). User tables can never collide:
/// `validate_name` rejects leading dots.
pub(crate) const DROP_TRASH_PREFIX: &str = ".drop-trash-";

pub(crate) fn is_drop_trash_name(name: &str) -> bool {
    name.starts_with(DROP_TRASH_PREFIX)
}

static DROP_TRASH_COUNTER: AtomicU64 = AtomicU64::new(0);

fn drop_trash_name(table: &str) -> String {
    let n = DROP_TRASH_COUNTER.fetch_add(1, Ordering::Relaxed);
    format!(
        "{}{}-{}-{}",
        DROP_TRASH_PREFIX,
        drop_marker_name(table),
        std::process::id(),
        n
    )
}

/// Test/fault-inject hook: fail the next trash-directory deletion
/// under `root` once (simulating "files still in use" on the DROP
/// path) so tests can prove a failed removal defers instead of
/// failing the DROP. Root-scoped (like the catalog pause hooks)
/// because the state is process-global and unit tests run in
/// parallel threads of one binary. One entry per arming: several
/// tests may have a fault armed for their own root at the same time
/// (issue #263), and arming one root must never discard another
/// root's still-pending fault.
#[cfg(any(test, feature = "fault-inject"))]
static DROP_TRASH_DELETE_FAULT_ROOTS: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub(crate) fn arm_drop_trash_delete_fault(root: &Path) {
    crate::lock(&DROP_TRASH_DELETE_FAULT_ROOTS).push(root.to_path_buf());
}

#[cfg(any(test, feature = "fault-inject"))]
fn consume_drop_trash_delete_fault(path: &Path) -> bool {
    let mut roots = crate::lock(&DROP_TRASH_DELETE_FAULT_ROOTS);
    if let Some(pos) = roots.iter().position(|r| path.starts_with(r)) {
        roots.remove(pos);
        return true;
    }
    false
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn consume_drop_trash_delete_fault(_path: &Path) -> bool {
    false
}

fn remove_drop_trash_dir(path: &Path) -> std::io::Result<()> {
    if consume_drop_trash_delete_fault(path) {
        return Err(std::io::Error::new(
            std::io::ErrorKind::PermissionDenied,
            "injected drop-trash deletion fault",
        ));
    }
    fs::remove_dir_all(path)
}

/// Date dirs directly under `root` (entries whose name parses as a
/// `Date`), sorted. Unreadable roots yield an empty list.
fn drop_date_dirs(root: &Path) -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    if let Ok(rd) = fs::read_dir(root) {
        for entry in rd.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                continue;
            };
            if crate::types::Date::parse(name).is_ok() {
                dirs.push(path);
            }
        }
    }
    dirs.sort();
    dirs
}

/// Every root that can hold `<date>/<table>` partition dirs for the
/// database at hot `root`: the hot root plus every persisted tier
/// root (`<hot>/.tiers`). Offline/startup paths (trash sweep, pending
/// DROP resolution) have no live tier registry; the persisted tier
/// set is exactly what a live registry loaded (configured tiers are
/// persisted back at load), so this covers hot + warm/cold alike.
/// Roots are deduplicated; missing roots simply yield no date dirs.
fn drop_roots(root: &Path) -> Vec<PathBuf> {
    let mut roots = vec![root.to_path_buf()];
    for (_, tier_root) in crate::tiering::load_persisted_tiers(root) {
        if !roots.contains(&tier_root) {
            roots.push(tier_root);
        }
    }
    roots
}

/// Rename every `<date>/<table>` partition directory under `root` — in
/// the hot root and in every persisted tier root — to a unique trash
/// sibling (`<date>/.drop-trash-<stem(table)>-<unique>`). See
/// [`detach_dropped_table_dirs_at`] for the detach itself.
pub(crate) fn detach_dropped_table_dirs(root: &Path, table: &str) -> (Vec<PathBuf>, Vec<PathBuf>) {
    let mut date_dirs = Vec::new();
    for r in drop_roots(root) {
        date_dirs.extend(drop_date_dirs(&r));
    }
    detach_dropped_table_dirs_at(&date_dirs, table)
}

/// Rename `<table>` inside each given date directory to a unique
/// trash sibling. Returns `(detached trash dirs, leftover original
/// dirs)`: a leftover is a directory whose rename failed — it still
/// sits at the live name and must be retried later (the durable DROP
/// marker, written by the caller first, makes the retry crash-safe).
/// Never fails: rename trouble is reported via the leftover list and
/// a stderr warning.
pub(crate) fn detach_dropped_table_dirs_at(
    date_dirs: &[PathBuf],
    table: &str,
) -> (Vec<PathBuf>, Vec<PathBuf>) {
    let mut detached = Vec::new();
    let mut leftover = Vec::new();
    for date_dir in date_dirs {
        let dir = date_dir.join(table);
        if !dir.exists() {
            continue;
        }
        let mut done = false;
        for _ in 0..8 {
            let trash = date_dir.join(drop_trash_name(table));
            match fs::rename(&dir, &trash) {
                Ok(()) => {
                    crate::partition::sync_dir_best_effort(date_dir);
                    detached.push(trash);
                    done = true;
                    break;
                }
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => {
                    crate::log_line!(
                        "warning: cannot detach dropped table directory {} \
                         (deferred; retried at startup): {e}",
                        dir.display()
                    );
                    break;
                }
            }
        }
        if !done {
            leftover.push(dir);
        }
    }
    (detached, leftover)
}

/// Best-effort deletion of detached trash directories. Returns the
/// paths that could not be removed (still in use, permissions, …):
/// they stay on disk under their trash name — invisible to discovery —
/// until a later [`sweep_drop_trash`] succeeds.
pub(crate) fn try_remove_drop_trash(paths: &[PathBuf]) -> Vec<PathBuf> {
    let mut remaining = Vec::new();
    for path in paths {
        match remove_drop_trash_dir(path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                crate::log_line!(
                    "warning: cannot remove dropped table trash {} (deferred): {e}",
                    path.display()
                );
                remaining.push(path.clone());
            }
        }
    }
    if !remaining.is_empty() {
        // #248: a deferred deletion (readers still holding the
        // generation, permissions, ...) starts the background
        // reaper for the trash's own root (grandparent of the
        // trash dir: <root>/<date>/.drop-trash-*).
        let mut roots: Vec<PathBuf> = Vec::new();
        for path in &remaining {
            if let Some(root) = path.parent().and_then(|date| date.parent()) {
                if !roots.iter().any(|r| r == root) {
                    roots.push(root.to_path_buf());
                }
            }
        }
        for root in roots {
            ensure_drop_trash_reaper_started(&root);
        }
    }
    remaining
}

/// Delete every `.drop-trash-*` directory under every date dir of
/// `root` AND of every persisted tier root (best-effort; failures are
/// logged and returned). This is the deferred-removal retry: run at
/// startup and whenever a pending DROP is resolved, so generations
/// whose files were pinned by readers at DROP time disappear once
/// the last user releases them, whichever tier detached them. A
/// sweep that leaves trash starts the background reaper (#248),
/// which keeps retrying until the generation is gone.
pub(crate) fn sweep_drop_trash(root: &Path) -> Vec<PathBuf> {
    sweep_drop_trash_inner(root, true)
}

/// `sweep_drop_trash` with control over the lazy reaper start: the
/// reaper thread itself passes `false` (it IS the reaper — letting
/// its own sweep resurrect a fresh registration after a stop would
/// defeat the Database-drop shutdown, round 2).
fn sweep_drop_trash_inner(root: &Path, revive_reaper: bool) -> Vec<PathBuf> {
    let mut remaining = Vec::new();
    let mut date_dirs = Vec::new();
    for r in drop_roots(root) {
        date_dirs.extend(drop_date_dirs(&r));
    }
    for date_dir in date_dirs {
        let Ok(rd) = fs::read_dir(&date_dir) else {
            continue;
        };
        let mut touched = false;
        for entry in rd.flatten() {
            let path = entry.path();
            if !path.is_dir() {
                continue;
            }
            let Some(name) = entry.file_name().into_string().ok() else {
                continue;
            };
            if !is_drop_trash_name(&name) {
                continue;
            }
            match remove_drop_trash_dir(&path) {
                Ok(()) => touched = true,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    crate::log_line!(
                        "warning: cannot remove dropped table trash {} (deferred): {e}",
                        path.display()
                    );
                    remaining.push(path);
                }
            }
        }
        if touched {
            crate::partition::sync_dir_best_effort(&date_dir);
        }
    }
    if !remaining.is_empty() && revive_reaper {
        // #248: deferred trash gets a background reaper (started
        // lazily, only while trash actually remains).
        ensure_drop_trash_reaper_started(root);
    }
    remaining
}

/// One live drop-trash reaper registration (round 2): the `stop`
/// flag the owning [`Database`] sets at drop, and the thread handle
/// it then joins — a reaper never outlives its Database.
struct DropTrashReaper {
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

/// Roots with a live drop-trash reaper thread (canonicalised keys).
static DROP_TRASH_REAPERS: Mutex<Vec<(PathBuf, DropTrashReaper)>> = Mutex::new(Vec::new());

/// Roots whose owning Database dropped (and whose reaper was
/// stopped): a late internal restart attempt must not resurrect a
/// reaper for a dead owner. Cleared when a Database opens the root
/// again, or when a live-engine path (a fresh deferred deletion)
/// revives the reaper.
static DROP_TRASH_REAPER_STOPPED: Mutex<Vec<PathBuf>> = Mutex::new(Vec::new());

/// Seconds between background reaper sweeps while trash remains.
const DROP_TRASH_REAPER_INTERVAL_SECS: u64 = 2;

/// Canonical registry key for a reaper root.
fn drop_trash_root_key(root: &Path) -> PathBuf {
    fs::canonicalize(root).unwrap_or_else(|_| root.to_path_buf())
}

fn drop_trash_reaper_is_stopped(key: &PathBuf) -> bool {
    crate::lock(&DROP_TRASH_REAPER_STOPPED).contains(key)
}

fn drop_trash_reaper_clear_stopped(key: &Path) {
    crate::lock(&DROP_TRASH_REAPER_STOPPED).retain(|r| r != key);
}

/// Remove `key`'s registration iff it still carries `stop` (ours).
fn drop_trash_reaper_unregister(key: &Path, stop: &Arc<AtomicBool>) {
    let mut regs = crate::lock(&DROP_TRASH_REAPERS);
    if let Some(pos) = regs
        .iter()
        .position(|(k, r)| k == key && Arc::ptr_eq(&r.stop, stop))
    {
        regs.remove(pos);
    }
}

/// Stop and JOIN the reaper for `root` (round 2, review F4): called
/// from [`DropTrashReaperGuard`]'s Drop when the owning Database
/// (hence its Engine) drops. Idempotent; also tombstones the root
/// so a racing internal restart cannot resurrect the thread after
/// the join. The join happens outside the registry lock (the
/// thread needs it to unregister itself / take its final sweep).
pub(crate) fn stop_drop_trash_reaper(root: &Path) {
    let key = drop_trash_root_key(root);
    let entry = {
        let mut regs = crate::lock(&DROP_TRASH_REAPERS);
        regs.iter()
            .position(|(k, _)| k == &key)
            .map(|pos| regs.remove(pos).1)
    };
    {
        let mut stopped = crate::lock(&DROP_TRASH_REAPER_STOPPED);
        if !stopped.contains(&key) {
            stopped.push(key.clone());
        }
    }
    if let Some(mut reaper) = entry {
        reaper.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = reaper.handle.take() {
            let _ = handle.join();
        }
    }
}

/// RAII owner of a root's drop-trash reaper: held by every
/// [`Database`]; its Drop stops and joins the reaper so no detached
/// thread keeps deleting deferred trash after the engine is gone.
#[derive(Debug)]
pub(crate) struct DropTrashReaperGuard {
    key: PathBuf,
}

impl DropTrashReaperGuard {
    pub(crate) fn new(root: &Path) -> Self {
        let key = drop_trash_root_key(root);
        // A fresh Database owns the root again: revive its reaper.
        drop_trash_reaper_clear_stopped(&key);
        Self { key }
    }
}

impl Drop for DropTrashReaperGuard {
    fn drop(&mut self) {
        stop_drop_trash_reaper(&self.key);
    }
}

/// Any `.drop-trash-*` directory under any date dir of `root`'s
/// root set (hot root + persisted tiers)?
fn has_drop_trash(root: &Path) -> bool {
    let mut date_dirs = Vec::new();
    for r in drop_roots(root) {
        date_dirs.extend(drop_date_dirs(&r));
    }
    for date_dir in date_dirs {
        let Ok(rd) = fs::read_dir(&date_dir) else {
            continue;
        };
        for entry in rd.flatten() {
            if let Ok(name) = entry.file_name().into_string() {
                if is_drop_trash_name(&name) {
                    return true;
                }
            }
        }
    }
    false
}

/// Start (once per root) the background thread that retries
/// [`sweep_drop_trash`] until no deferred trash remains (#248), so
/// generations pinned by readers at DROP time are reaped once the
/// readers end — not only at the next CREATE/startup. The thread
/// exists only while trash remains: it unregisters itself when a
/// sweep comes back clean (and stays stopped unless trash appears
/// again and a sweep/failed deletion starts it afresh), so engines
/// that never defer a deletion never grow a thread. One-shot
/// deletion faults are consumed by the first failing sweep; later
/// sweeps succeed.
pub(crate) fn ensure_drop_trash_reaper_started(root: &Path) {
    ensure_drop_trash_reaper_started_inner(root, true);
}

/// `revive=true` (live-engine paths: a fresh deferred deletion)
/// clears the stopped tombstone; the reaper thread's own internal
/// restart passes `false` so it cannot resurrect itself after its
/// Database dropped (round 2).
fn ensure_drop_trash_reaper_started_inner(root: &Path, revive: bool) {
    let key = drop_trash_root_key(root);
    if revive {
        drop_trash_reaper_clear_stopped(&key);
    } else if drop_trash_reaper_is_stopped(&key) {
        return;
    }
    let stop = Arc::new(AtomicBool::new(false));
    let thread_key = key.clone();
    let thread_stop = Arc::clone(&stop);
    // Hold the registry lock across the spawn so two racing ensures
    // can never both register a thread for the root. The thread's
    // first registry touch is its exit unregister (after its first
    // interruptible sleep), never the spawn itself.
    let mut regs = crate::lock(&DROP_TRASH_REAPERS);
    if regs.iter().any(|(k, _)| k == &key) {
        return;
    }
    if !revive && drop_trash_reaper_is_stopped(&key) {
        return;
    }
    let handle = std::thread::spawn(move || {
        drop_trash_reaper_loop(thread_key, thread_stop);
    });
    regs.push((
        key,
        DropTrashReaper {
            stop,
            handle: Some(handle),
        },
    ));
}

/// Reaper thread body: interruptible sleep, then a sweep under the
/// snapshot gate (round 2: a snapshot holds `snapshot_gate_write`
/// for its whole walk, so the reaper's read-gate sweep can never
/// delete trash out from under it; backup walks additionally
/// exclude `.drop-trash-*` altogether). Exits clean (unregistering
/// itself) when a sweep comes back clean and no trash landed in
/// the gap; exits on `stop` (Database drop joins it).
fn drop_trash_reaper_loop(key: PathBuf, stop: Arc<AtomicBool>) {
    loop {
        // Interruptible interval sleep: shutdown lands within one
        // slice instead of waiting out the whole interval.
        let deadline = std::time::Instant::now()
            + std::time::Duration::from_secs(DROP_TRASH_REAPER_INTERVAL_SECS);
        let mut stopped = false;
        while std::time::Instant::now() < deadline {
            if stop.load(Ordering::SeqCst) {
                stopped = true;
                break;
            }
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        if stopped || stop.load(Ordering::SeqCst) {
            break;
        }
        let swept = crate::bg_seal::with_snapshot_gate_read_cancellable(&key, &stop, || {
            sweep_drop_trash_inner(&key, false)
        });
        let Some(remaining) = swept else {
            break; // stopped while waiting for the snapshot gate
        };
        if stop.load(Ordering::SeqCst) {
            break;
        }
        if remaining.is_empty() {
            // Unregister first (as before), then re-check: trash
            // that landed in the gap (its deferring path found us
            // registered and started nothing) keeps a reaper alive
            // under a fresh registration — unless shutdown raced
            // us, in which case the tombstone blocks the restart.
            drop_trash_reaper_unregister(&key, &stop);
            if stop.load(Ordering::SeqCst) || drop_trash_reaper_is_stopped(&key) {
                break;
            }
            if !has_drop_trash(&key) {
                break;
            }
            ensure_drop_trash_reaper_started_inner(&key, false);
            break;
        }
    }
    drop_trash_reaper_unregister(&key, &stop);
}

/// Resolve a pending DROP of `table` (durable `.drop-<stem>` marker
/// present): detach any leftover `<date>/<table>` dirs to trash,
/// sweep trash, remove the table config files, and finally remove
/// the marker. Returns `true` when the marker is gone (the name is
/// fully detached; leftover trash deletion is deferred separately).
/// When anything still blocks detachment (a leftover dir could not be
/// renamed, or a config file/marker could not be removed) the marker
/// is retained and `false` is returned so a same-name CREATE fails
/// cleanly instead of reusing the old generation's files. Best-effort
/// throughout: this never propagates an IO error.
pub(crate) fn resolve_pending_drop(root: &Path, table: &str) -> bool {
    let marker = drop_marker_path(root, table);
    if !marker.exists() {
        return true;
    }
    let (detached, leftover) = detach_dropped_table_dirs(root, table);
    let _ = try_remove_drop_trash(&detached);
    let _ = sweep_drop_trash(root);
    let mut ok = leftover.is_empty();
    for suffix in [".cluster", ".cluster.tmp", ".primarykey", ".primarykey.tmp"] {
        let cfg = root.join(format!("{}{suffix}", crate::types::column_file_name(table)));
        match fs::remove_file(&cfg) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                crate::log_line!(
                    "warning: cannot remove config of dropped table {table:?} \
                     ({}): {e}",
                    cfg.display()
                );
                ok = false;
            }
        }
    }
    if !ok {
        return false;
    }
    match fs::remove_file(&marker) {
        Ok(()) => {
            crate::partition::sync_dir_best_effort(root);
            true
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
        Err(e) => {
            crate::log_line!(
                "warning: cannot remove DROP marker {}: {e}",
                marker.display()
            );
            false
        }
    }
}

/// Startup resolution of interrupted table drops: first sweep any
/// detached `.drop-trash-*` generations (best-effort — discovery skips
/// trash names, so a stubborn leftover cannot resurrect as a table),
/// then complete every pending `.drop-<stem>` marker (delete all
/// `<date>/<table>` dirs and table config files, fsync parent dirs,
/// then remove the marker and fsync the root) and discard stale
/// `.drop-<stem>.tmp` temp markers. Runs before partition
/// discovery/recovery so a half-deleted table can never be discovered
/// in a torn state.
pub(crate) fn complete_pending_drops(root: &Path) -> Result<()> {
    let _ = sweep_drop_trash(root);
    let entries: Vec<PathBuf> = match fs::read_dir(root) {
        Ok(rd) => rd.filter_map(|e| e.ok()).map(|e| e.path()).collect(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(Error::Io(e)),
    };
    let mut root_dirty = false;
    for path in entries {
        let Some(fname) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        let Some(rest) = fname.strip_prefix(".drop-") else {
            continue;
        };
        if let Some(stem) = rest.strip_suffix(".tmp") {
            if drop_name_from_marker(stem).is_none() || !path.is_file() {
                continue;
            }
            match fs::remove_file(&path) {
                Ok(()) => root_dirty = true,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(Error::Io(e)),
            }
            continue;
        }
        let Some(table) = drop_name_from_marker(rest) else {
            continue;
        };
        if !path.is_file() {
            continue;
        }
        // Delete the table's partition directory under every date dir
        // of the hot root AND every persisted tier root (a tiered
        // DROP interrupted mid-detach leaves its leftovers wherever
        // each date lived).
        let mut date_dirs: Vec<PathBuf> = Vec::new();
        for tier_root in drop_roots(root) {
            for date_dir in drop_date_dirs(&tier_root) {
                let target = date_dir.join(&table);
                if !target.exists() {
                    continue;
                }
                match fs::remove_dir_all(&target) {
                    Ok(()) => date_dirs.push(date_dir),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                    Err(e) => {
                        return Err(Error::Io(std::io::Error::new(
                            e.kind(),
                            format!(
                                "failed to finish interrupted DROP TABLE {table:?}: \
                                 cannot remove {}: {e}",
                                target.display()
                            ),
                        )));
                    }
                }
            }
        }
        date_dirs.sort();
        date_dirs.dedup();
        for date_dir in &date_dirs {
            crate::partition::sync_dir(date_dir)?;
        }
        for suffix in [".cluster", ".cluster.tmp", ".primarykey", ".primarykey.tmp"] {
            let cfg = root.join(format!(
                "{}{suffix}",
                crate::types::column_file_name(&table)
            ));
            match fs::remove_file(&cfg) {
                Ok(()) => root_dirty = true,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(Error::Io(e)),
            }
        }
        if root_dirty {
            crate::partition::sync_dir(root)?;
            root_dirty = false;
        }
        // Marker last: until this unlink is durable, a crash leaves the
        // marker behind and the next open re-runs the idempotent cleanup.
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(Error::Io(e)),
        }
        crate::partition::sync_dir(root)?;
        crate::log_line!("[recovery] completed interrupted DROP TABLE {table:?}");
    }
    if root_dirty {
        crate::partition::sync_dir(root)?;
    }
    Ok(())
}

/// Create the data root if needed and journal its entry (issue
/// #426): a root left unproven by an earlier failed parent/root
/// sync in this process is re-synced on retry instead of being
/// trusted because it now exists; on failure it is registered
/// unproven and removed best-effort (empty-only at this stage —
/// nothing has been created in it yet).
fn create_root_synced(root: &Path) -> Result<()> {
    let created = !root.exists() || crate::partition::entry_unproven(root);
    // #430: creation plus both syncs are one proven unit — register
    // before creating so a failure at ANY step (including a
    // partially-failing `create_dir_all`) leaves the root unproven
    // for the retry instead of trusted-because-it-exists.
    if created {
        crate::partition::mark_entry_unproven(root);
    }
    if let Err(e) = fs::create_dir_all(root) {
        if created {
            let _ = fs::remove_dir(root);
        }
        return Err(e.into());
    }
    if created {
        let mut dirs = Vec::new();
        if let Some(parent) = root.parent() {
            if !parent.as_os_str().is_empty() {
                dirs.push(parent.to_path_buf());
            }
        }
        dirs.push(root.to_path_buf());
        crate::partition::prove_entry_unit(root, &dirs, || {
            let _ = fs::remove_dir(root);
        })?;
    }
    Ok(())
}

impl Database {
    /// Open (creating if necessary) the database at `root`, loading the shared
    /// symbol dictionary from `<root>/sym`.
    ///
    /// Opening runs torn-append recovery over every partition (see
    /// [`Database::recover_all`]) in **all** modes — standalone disk
    /// engines included, not only replicated ones: a crash mid-append
    /// can leave column files disagreeing on the row count, and every
    /// later read would fail with `CorruptColumnFile` until a writer
    /// happened to reopen the partition. Recovery truncates each
    /// column file to the common whole-element row count and repairs
    /// stale `.attrs` flags; on a healthy store (columns agreeing,
    /// flags accurate) it writes nothing and truncates nothing. A
    /// replicated engine's WAL replay runs afterwards (see
    /// `Engine::init_replication`) and reproduces any torn batch
    /// positionally.
    ///
    /// A *damaged* partition (bad `.schema`, missing/unreadable
    /// column file, certified bytes lost) never fails the open:
    /// recovery skips it byte-for-byte untouched, prints a warning
    /// naming it, the partition's report carries `skipped_error`,
    /// and the damage is registered (#468) so every count/read on
    /// that partition — SQL, aggregates, ASOF, COPY out, gateway,
    /// backup/snapshot reads through tables — refuses loudly with
    /// the recovery reason instead of serving partial data (the
    /// handle itself still opens, preserving the access contract:
    /// schema errors surface at open, damage at count/read). Every
    /// other partition opens and reads normally. The way out is
    /// restoring the partition (backup/snapshot heal from a peer)
    /// and reopening, or a successful explicit recovery.
    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        Self::open_with_tiers(root, &[])
    }

    /// Open the database at `root` with explicit extra storage tiers
    /// (`(name, root)` pairs; the hot tier is `root` itself). Tiers
    /// are persisted in `<root>/.tiers`: a later plain [`Database::open`]
    /// reloads them, and refuses to open when a recorded tier root is
    /// missing (its partitions would otherwise be invisible).
    pub fn open_with_tiers(
        root: impl AsRef<Path>,
        configured_tiers: &[(String, PathBuf)],
    ) -> Result<Self> {
        Self::open_with_tiers_inner(root, configured_tiers, false, None, None, None)
    }

    /// `open_with_tiers` with the #397 Step 1c boot-cut decision:
    /// `allow_boot_cut` is true only when the caller will replay
    /// the WAL right after this open (replicated engine opens), so
    /// the destructive manifest cut/restore runs BEFORE table
    /// discovery seeds visible counts from physical lengths.
    /// Plain opens (no replay follows: library opens, backup
    /// staging stats opens) pass false and get legacy recovery.
    ///
    /// `boot_wal_config`/`boot_wal_tip` (#450 F2): when the caller
    /// knows this open will replay the WAL under `<root>/wal`, it
    /// passes its `WalConfig` (the open then performs the one
    /// `Wal::open` scan, stores the `Arc<Wal>` for the caller to
    /// attach to repl state, and the boot cut reuses its tip) or
    /// a tip from an already-open WAL. `None`/`None` keeps the
    /// standalone predicate fallback in `recover_all`.
    /// `wal_dir` is the caller's real replicated WAL location
    /// (`ReplState::wal_dir()`), threaded to pointer recovery so
    /// tier-resident partitions defer missing payloads against
    /// the hot-root WAL (#509 review); `None` = default
    /// `<root>/wal`. The boot `Wal::open` runs at that same
    /// location (after every directory lock below is taken).
    pub(crate) fn open_with_tiers_boot_cut(
        root: impl AsRef<Path>,
        configured_tiers: &[(String, PathBuf)],
        allow_boot_cut: bool,
        boot_wal_config: Option<crate::repl::WalConfig>,
        boot_wal_tip: Option<u64>,
        wal_dir: Option<PathBuf>,
    ) -> Result<Self> {
        Self::open_with_tiers_inner(
            root,
            configured_tiers,
            allow_boot_cut,
            boot_wal_config,
            boot_wal_tip,
            wal_dir,
        )
    }

    fn open_with_tiers_inner(
        root: impl AsRef<Path>,
        configured_tiers: &[(String, PathBuf)],
        allow_boot_cut: bool,
        boot_wal_config: Option<crate::repl::WalConfig>,
        boot_wal_tip: Option<u64>,
        wal_dir: Option<PathBuf>,
    ) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        // F-03: restore/refuse before creating anything (see
        // `reconcile_snapshot_root`).
        reconcile_snapshot_root(&root)?;
        create_root_synced(&root)?;
        let hot_key = root_lock_key(&root);
        // Inter-process exclusion FIRST: recovery truncates files on
        // open, so it may only run under the exclusive writer lock
        // (`<root>/.lock`, std `File::try_lock`). If another process
        // holds it, this open is read-only instead: no recovery, no
        // symbol-dictionary truncation/writer, writes fail with
        // `Error::ReadOnly`, and reads proceed normally. A second
        // open in the *same* process shares the held lock (see the
        // registry) and stays a writer.
        let (mut guard, read_only) = acquire_root_lock_owned(&root, false, &hot_key, None)?;
        let hot_fresh = guard.is_fresh();
        // #588/#609, #615: sweep SIGKILL-leftover root transient
        // temps (`.repl_state.tmp.*`, `.roles.tmp`) only when this
        // open took the `.lock` fresh (exclusive in-process AND
        // cross-process): no other live instance can be
        // mid-persist then — the roles writer, like the repl
        // writer, is synchronous under this engine's root lock.
        // A shared same-process guard (an earlier engine still
        // live) or a read-only foreign-held lock must never sweep
        // — that deleted live tmp files (#609 ENOENT).
        // ReplState construction never sweeps.
        if hot_fresh && !read_only {
            sweep_root_transient_tmps(&root);
        }
        // #514 round 4: the hot root's ancestor shared locks move
        // into the Database (see `hot_dir_ancestors`) so the
        // snapshot-install swap never drops them.
        let hot_dir_ancestors = std::mem::take(&mut guard.ancestors);
        let dictionary = if read_only {
            SymbolDictionary::open_read_only(&root)?
        } else {
            SymbolDictionary::open(&root)?
        };
        // Tier configuration loads after the lock decision (missing
        // recorded roots refuse the open in both modes) and before
        // recovery (journal roll-forward settles placements first).
        // #524: deferred persistence — `.tiers` is written only
        // after the tier owner locks below succeed, so a refused
        // tier add leaves no durable configuration behind.
        let tiers =
            crate::tiering::TierRegistry::load_deferred(&root, configured_tiers, !read_only)?;
        // #514: one owner per tier root. A writer open takes, per
        // non-hot tier root, the exclusive `<tier-root>/.lock` plus
        // the directory intention locks (shared on ancestors,
        // exclusive on the tier root itself - round 4), held for
        // this Database's life, released on drop, untouched by a
        // snapshot-install hot-root swap. The kernel then refuses
        // a root shared with, nested inside, or wrapping another
        // live server's root in EITHER start order - no descendant
        // walk, no ancestor probe, no marker. A read-only open
        // takes none of this: it owns nothing, recovers nothing,
        // cleans nothing.
        //
        // #514 round 2/4 (B2): locks are taken before this open is
        // considered live, so of two simultaneous nested starters
        // exactly the kernel conflicts decide: one refuses.
        let mut tier_lock_guards: Vec<RootLockGuard> = Vec::new();
        if !read_only {
            let mut tier_roots: Vec<(String, PathBuf, PathBuf)> = tiers
                .tiers()
                .into_iter()
                .filter(|(n, _)| n != "hot")
                .map(|(n, r)| {
                    let canon = root_lock_key(&r);
                    (n, r, canon)
                })
                .collect();
            tier_roots.sort_by(|a, b| a.2.cmp(&b.2));
            // 1) Own locks first (hot lock already taken above;
            //    TierRegistry::load has created any tier dirs).
            for (name, r, _canon) in &tier_roots {
                let (g, tier_read_only) = acquire_root_lock_owned(r, true, &hot_key, None)
                    .map_err(|e| match e {
                        Error::ReadOnly(inner) => owner_refusal(format!(
                            "tier {name:?} root {} is locked by another live \
                             server ({}); a tier root has one owner — stop the \
                             other server first",
                            r.display(),
                            inner
                        )),
                        other => other,
                    })?;
                debug_assert!(!tier_read_only, "must_exclusive never degrades");
                tier_lock_guards.push(g);
            }
            // No post-lock probe (round 4): the directory locks
            // taken in step 1 (and for the hot root above) are the
            // whole nesting proof, in either start order.
            // #524: every tier-add refusal check has now passed
            // (validation in `load_deferred`, owner + directory
            // locks here) — only now persist `.tiers`, so a refused
            // add cannot block a later legitimate plain restart.
            tiers.persist_tiers()?;
        }
        let db = Database {
            root: root.clone(),
            wal_dir,
            tiers,
            symbols: Arc::new(Mutex::new(dictionary)),
            read_only: Arc::new(AtomicBool::new(read_only)),
            auto_seal_allowed: Arc::new(AtomicBool::new(true)),
            damaged: Arc::new(DamagedRegistry::new()),
            schema_versions: Mutex::new(None),
            boot_wal: Box::new(Mutex::new(BootWal {
                wal: None,
                tip: boot_wal_tip,
            })),
            _drop_trash_reaper_guard: DropTrashReaperGuard::new(&root),
            lock_guard: Box::new(Mutex::new(Some(guard))),
            tier_lock_guards,
            hot_dir_ancestors: Box::new(Mutex::new(hot_dir_ancestors)),
            pending_dir_lock: Box::new(Mutex::new(None)),
            swap_old_locks: Box::new(Mutex::new(None)),
        };
        if !read_only {
            // #515: move recovery (journal roll-forward, `.tmp-tier`
            // and `.tier-staging` sweeps) runs only for roots whose
            // guard this open took fresh.
            let fresh_roots = db.fresh_lock_roots(hot_fresh);
            db.tiers.recover_moves(hot_fresh, &fresh_roots)?;
            // The manifest boot cut/restore is destructive without
            // a following WAL replay, so it runs here only when
            // the caller guaranteed replay (`allow_boot_cut`:
            // replicated engine opens, which replay in
            // `init_replication`); every other open (plain library
            // opens, backup staging stats opens) gets legacy
            // recovery — see `recover_all_legacy`.
            let reports = if allow_boot_cut {
                // #450 F2: perform the boot's one `Wal::open` scan
                // here (writer branch only — a read-only open must
                // never truncate or spawn a flusher against a live
                // writer) and let the boot cut reuse its tip; the
                // caller attaches this same `Arc<Wal>` to repl
                // state so replay does not scan a second time. An
                // open refusal (sealed corruption, BASE mismatch)
                // fails this open exactly where `init_replication`
                // surfaced it before.
                if let Some(cfg) = boot_wal_config {
                    let wal_path = db.wal_dir.clone().unwrap_or_else(|| root.join("wal"));
                    let wal = crate::repl::Wal::open(wal_path, cfg)?;
                    let mut bw = crate::lock(&db.boot_wal);
                    bw.tip = Some(wal.last_seq());
                    bw.wal = Some(wal);
                }
                db.recover_all()?
            } else {
                db.recover_all_legacy()?
            };
            for report in &reports {
                if let Some(error) = &report.skipped_error {
                    crate::log_line!(
                        "warning: recovery skipped damaged partition {}: {error} \
                         — left untouched; the error will surface on access \
                         to that partition",
                        report.path.display()
                    );
                }
            }
        }
        Ok(db)
    }

    /// Whether this database was opened read-only because another
    /// process holds the data directory's writer lock (recovery was
    /// skipped; writes fail with [`Error::ReadOnly`]).
    pub fn is_read_only(&self) -> bool {
        self.read_only.load(Ordering::SeqCst)
    }

    /// Whether the hot-root guard this open holds was taken fresh
    /// (this open took the OS lock) vs shared from a live earlier
    /// same-process open (#515 cleanup gate).
    pub(crate) fn root_lock_fresh(&self) -> bool {
        crate::lock(&self.lock_guard)
            .as_ref()
            .is_some_and(|g| g.is_fresh())
    }

    /// Canonical keys of every root whose owner guard this open
    /// took fresh (hot per `hot_fresh`, tiers per their guards).
    fn fresh_lock_roots(&self, hot_fresh: bool) -> Vec<PathBuf> {
        let mut roots = Vec::new();
        if hot_fresh {
            roots.push(root_lock_key(&self.root));
        }
        for g in &self.tier_lock_guards {
            if g.is_fresh() && !roots.contains(&g.key) {
                roots.push(g.key.clone());
            }
        }
        roots
    }

    /// #515: may open-time cleanup run under `root` (a tier/hot
    /// root of this database)? Only when this open took that
    /// root's owner lock fresh; a shared same-process second open
    /// must not sweep under the first open's live writer.
    fn cleanup_fresh_for_root(&self, root: &Path) -> bool {
        let canon = root_lock_key(root);
        if canon == root_lock_key(&self.root) {
            return self.root_lock_fresh();
        }
        self.tier_lock_guards
            .iter()
            .any(|g| g.key == canon && g.is_fresh())
    }

    /// Whether recovery skipped at least one partition as damaged
    /// (#468 registry nonempty). Startup WAL replay consults this to
    /// select the #472 damaged-tolerant replay: records that target
    /// a damaged partition are skipped loudly there (without ever
    /// advancing the durable watermarks past them) instead of
    /// failing the whole engine open.
    pub(crate) fn damaged_nonempty(&self) -> bool {
        self.damaged.is_nonempty()
    }

    /// The refusal recovery recorded for `path` if that partition
    /// was skipped as damaged (#468 registry), else `None`.
    pub(crate) fn damaged_error_for(&self, path: &Path) -> Option<String> {
        self.damaged.error_for(path)
    }

    /// The per-table `.schema` version sets captured by the last
    /// complete [`Database::refresh_damaged_partitions`] pass on this
    /// database (#229), or `None` when no complete pass has run
    /// (read-only open, or a pass that could not enumerate every
    /// directory). Callers that need the sets must fall back to a
    /// fresh scan on `None` rather than treating it as uniform.
    pub(crate) fn captured_schema_versions(&self) -> Option<BTreeMap<String, BTreeSet<u64>>> {
        crate::lock(&self.schema_versions).clone()
    }

    /// Rebuild the damaged-partition registry read-only after the
    /// root tree was replaced wholesale (snapshot install, including
    /// the rollback-to-old-tree path): verdict caches from the old
    /// tree are dropped, then every partition is re-checked with
    /// fresh metadata/checksum verdicts so a partition healed by the
    /// incoming tree serves again while damage in a restored old
    /// tree is re-registered. Runs under the install's write lock
    /// with no writers live, so length disagreement is damage, not
    /// a transient flush.
    pub(crate) fn refresh_damaged_partitions(&self) {
        crate::partition::clear_partition_checksum_verdicts();
        self.damaged.clear_all();
        // #229: capture each table's `.schema` version set from this
        // same pass (the schemas are read anyway), so a later
        // standalone mixed-version check needs no second scan. A pass
        // that cannot enumerate some directory stores nothing, and
        // the caller then falls back to the full scan.
        let mut versions: BTreeMap<String, BTreeSet<u64>> = BTreeMap::new();
        let mut complete = true;
        let Ok(dates) = self.root_subdirs() else {
            *crate::lock(&self.schema_versions) = None;
            return;
        };
        for date_dir in dates {
            let Ok(date) = date_dir
                .file_name()
                .and_then(|n| n.to_str())
                .map(|n| n.to_string())
                .and_then(|n| Date::parse(&n).ok())
                .ok_or(())
            else {
                continue;
            };
            let Ok(entries) = fs::read_dir(&date_dir) else {
                complete = false;
                continue;
            };
            for entry in entries.flatten() {
                let part_path = entry.path();
                if !part_path.is_dir() || !part_path.join(".schema").exists() {
                    continue;
                }
                let Ok(table_name) = entry.file_name().into_string() else {
                    complete = false;
                    continue;
                };
                if is_drop_trash_name(&table_name) {
                    continue;
                }
                let schema_path = part_path.join(".schema");
                if schema_file_is_empty(&schema_path) {
                    continue;
                }
                let (schema, version) = match read_schema_file_full(&schema_path) {
                    Ok(parsed) => (parsed.columns, parsed.version),
                    Err(e) => {
                        self.damaged.register(&part_path, e.to_string());
                        continue;
                    }
                };
                versions
                    .entry(table_name.clone())
                    .or_default()
                    .insert(version);
                let partition =
                    crate::partition::Partition::new(part_path.clone(), date, table_name, schema);
                if let Err(e) = partition.row_count() {
                    self.damaged.register(&part_path, e.to_string());
                    continue;
                }
                if let Err(e) = partition.live_row_count() {
                    self.damaged.register(&part_path, e.to_string());
                }
            }
        }
        *crate::lock(&self.schema_versions) = complete.then_some(versions);
    }

    /// Whether local `append`-triggered auto-seal is enabled (design
    /// §8.4.3 rule 1). Replicated engines call
    /// [`Self::set_auto_seal_allowed`]`(false)` at open so no node
    /// changes a partition layout outside the log.
    pub fn is_auto_seal_allowed(&self) -> bool {
        self.auto_seal_allowed.load(Ordering::SeqCst)
    }

    /// Enable/disable local auto-seal for every [`Table`] created from
    /// this database (the flag is `Arc`-shared, so already-open tables
    /// observe the change too).
    pub fn set_auto_seal_allowed(&self, allowed: bool) {
        self.auto_seal_allowed.store(allowed, Ordering::SeqCst);
    }

    fn ensure_writable(&self) -> Result<()> {
        if self.is_read_only() {
            return Err(Error::ReadOnly(format!(
                "database at {} was opened read-only (another process holds \
                 the writer lock in {}); writes are refused",
                self.root.display(),
                self.root.join(".lock").display()
            )));
        }
        Ok(())
    }

    /// Take the exclusive writer lock on a data directory for an
    /// offline tool (backup/restore source or target, the
    /// clustering converter), refusing — never degrading to
    /// read-only — when another process holds it or this process
    /// already holds it read-only. The guard also carries the
    /// directory intention locks (round 4): while held, no server
    /// may start at, below, or above this directory. Hold the
    /// returned guard for the tool's whole run; dropping it
    /// releases the locks. A same-process writer already holding
    /// the root shares its lock (refcounted).
    pub fn lock_data_dir(root: impl AsRef<Path>) -> Result<RootLockGuard> {
        let root = root.as_ref();
        reconcile_snapshot_root(root)?;
        create_root_synced(root)?;
        let (guard, read_only) = acquire_root_lock(root, true)?;
        // #588/#615: as a fresh exclusive holder here, sweep
        // persist tmp leftovers (see the writer-open sweep in
        // `open`).
        if guard.is_fresh() {
            sweep_root_transient_tmps(root);
        }
        if read_only {
            // Unreachable with must_exclusive=true, kept for clarity.
            return Err(Error::ReadOnly(format!(
                "data directory {} is locked by another process; stop the \
                 running server first",
                root.display()
            )));
        }
        Ok(guard)
    }

    /// Release the writer lock (snapshot-install root swap: the root
    /// directory is renamed while no handle may point into it).
    /// The hot ancestor shared locks stay in `hot_dir_ancestors`
    /// (round 4): an enclosing opener remains refused for the
    /// whole swap even though this guard drops.
    pub(crate) fn release_root_lock(&self) {
        // The boot WAL/tip belong to the outgoing tree (#450 F2):
        // drop them with the lock so no handle points into the
        // directory being renamed and post-swap recovery falls
        // back to the standalone predicate on the new tree.
        {
            let mut bw = crate::lock(&self.boot_wal);
            bw.wal = None;
            bw.tip = None;
        }
        let mut guard = crate::lock(&self.lock_guard).take();
        // Keep the old root's locks (directory EX and the `.lock`
        // file, #516) across the swap when a prepared incoming
        // lock is pending and this guard is the sole holder
        // (registry count 1): take the fds out of the state
        // before the guard drop would close them, and stash them
        // until `reacquire_root_lock` has the new lock (or reuses
        // these on rollback). Unix only for the `.lock` fd: on
        // Windows an open fd inside the directory blocks the
        // rename itself, so it closes as before.
        let swap_pending = crate::lock(&self.pending_dir_lock).is_some();
        if swap_pending {
            if let Some(g) = guard.as_ref() {
                if let Some(state) = g.state.clone() {
                    let sole = {
                        let registry = crate::lock(root_lock_registry());
                        matches!(
                            registry.get(&g.key),
                            Some((entry_state, 1, _)) if Arc::ptr_eq(entry_state, &state)
                        )
                    };
                    if sole {
                        let dir = crate::lock(&state.dir_file).take();
                        #[cfg(unix)]
                        let lock_file = crate::lock(&state.file).take();
                        #[cfg(not(unix))]
                        let lock_file = None;
                        let lock_id = lock_file_id(&self.root.join(".lock")).or(state.id);
                        *crate::lock(&self.swap_old_locks) = Some(SwapOldLocks {
                            dir,
                            lock_file,
                            lock_id,
                            dir_unsupported: state.dir_unsupported,
                        });
                    }
                }
            }
        }
        if let Some(g) = guard.as_mut() {
            // A reacquired guard may carry duplicate ancestor locks
            // (the `Database`-held originals are authoritative):
            // keep them only if the field is somehow empty.
            let anc = std::mem::take(&mut g.ancestors);
            if !anc.is_empty() {
                let mut held = crate::lock(&self.hot_dir_ancestors);
                if held.is_empty() {
                    *held = anc;
                }
            }
        }
        drop(guard);
    }

    /// Stash the directory lock pre-taken on a snapshot install's
    /// incoming tree; `reacquire_root_lock` consumes it (see
    /// `pending_dir_lock`).
    pub(crate) fn stash_pending_dir_lock(&self, lock: PreparedDirLock) {
        *crate::lock(&self.pending_dir_lock) = Some(Box::new(lock));
    }

    /// Reacquire the writer lock after a snapshot-install root swap
    /// (the `<root>/.lock` file in the *new* root). A database that
    /// was read-only stays read-only with a lock-free guard; a writer
    /// re-takes the exclusive lock and clears the flag. Contention at
    /// reacquire time degrades to read-only rather than failing the
    /// completed swap.
    ///
    /// #516 lock continuity: the stashed OLD root locks stay held
    /// for the whole acquire and are dropped only once the new
    /// guard is installed (success path: the prepared incoming
    /// locks were held from before the rename, so at every instant
    /// the tree at the root path is locked). On a rollback the
    /// tree at the root is the old one again, so its stashed fds
    /// are reused directly as the new guard's locks - no fresh
    /// lock attempt, no self-conflict, no unlocked instant. If the
    /// acquire fails outright the stash is retained (the old tree
    /// stays locked and a later reacquire retry can reuse it).
    pub(crate) fn reacquire_root_lock(&self) -> Result<()> {
        if self.is_read_only() {
            let _ = crate::lock(&self.pending_dir_lock).take();
            let _ = crate::lock(&self.swap_old_locks).take();
            *crate::lock(&self.lock_guard) =
                Some(RootLockGuard::read_only(root_lock_key(&self.root)));
            return Ok(());
        }
        let root_key = root_lock_key(&self.root);
        if self.try_reuse_swap_old_lock(&root_key) {
            return Ok(());
        }
        // Round 4 + #516: hand over the incoming tree's pre-taken
        // directory and `.lock` locks when present (inode-validated
        // inside the acquire; a rollback to the old tree whose
        // stash could not be reused mismatches and locks afresh).
        let prepared = crate::lock(&self.pending_dir_lock).take().map(|b| *b);
        let (guard, read_only) = acquire_root_lock_owned(&self.root, false, &root_key, prepared)?;
        // The new guard holds the root now; the stashed OLD locks
        // are redundant and only now safe to drop.
        let _ = crate::lock(&self.swap_old_locks).take();
        self.read_only.store(read_only, Ordering::SeqCst);
        *crate::lock(&self.lock_guard) = Some(guard);
        Ok(())
    }

    /// #516 rollback fast path: if the tree now at the root is the
    /// OLD tree (its directory inode and `.lock` identity match
    /// the stash taken at `release_root_lock`) and no live
    /// registry entry owns the root, reinstall the stashed fds as
    /// the guard's locks. Returns true when the guard was
    /// installed. The prepared incoming locks are dropped: their
    /// tree was rolled back aside/rejected, never live.
    fn try_reuse_swap_old_lock(&self, root_key: &Path) -> bool {
        let reusable = {
            let stash = crate::lock(&self.swap_old_locks);
            let Some(old) = stash.as_ref() else {
                return false;
            };
            if old.lock_file.is_none() {
                return false;
            }
            let lock_matches =
                old.lock_id.is_some() && old.lock_id == lock_file_id(&self.root.join(".lock"));
            if !lock_matches {
                return false;
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                // Directory locking unsupported on this
                // filesystem (dir == None): the `.lock` identity
                // above is the whole proof.
                if let Some(f) = &old.dir {
                    let same = f
                        .metadata()
                        .ok()
                        .zip(fs::metadata(&self.root).ok())
                        .map(|(a, b)| a.dev() == b.dev() && a.ino() == b.ino())
                        .unwrap_or(false);
                    if !same {
                        return false;
                    }
                }
            }
            #[cfg(not(unix))]
            {
                let _ = &old.dir;
            }
            true
        };
        if !reusable {
            return false;
        }
        {
            let registry = crate::lock(root_lock_registry());
            if let Some((state, count, _)) = registry.get(root_key) {
                if *count > 0 && state.file_is_open() {
                    // A live same-process entry owns the root; the
                    // generic acquire will share/refuse correctly.
                    return false;
                }
            }
        }
        let Some(old) = crate::lock(&self.swap_old_locks).take() else {
            return false;
        };
        let _ = crate::lock(&self.pending_dir_lock).take();
        let state = Arc::new(RootLockState {
            file: Mutex::new(old.lock_file),
            dir_file: Mutex::new(old.dir),
            dir_unsupported: old.dir_unsupported,
            id: old.lock_id,
        });
        {
            let mut registry = crate::lock(root_lock_registry());
            registry.insert(
                root_key.to_path_buf(),
                (Arc::clone(&state), 1, root_key.to_path_buf()),
            );
        }
        *crate::lock(&self.lock_guard) = Some(RootLockGuard {
            key: root_key.to_path_buf(),
            state: Some(state),
            fresh: true,
            // The Database-held `hot_dir_ancestors` remain the
            // authoritative ancestor locks (as after a generic
            // reacquire's next release).
            ancestors: Vec::new(),
            dir_lock_unsupported: old.dir_unsupported,
        });
        self.read_only.store(false, Ordering::SeqCst);
        true
    }

    /// Root directory of the database.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The WAL this open performed for the boot cut (#450 F2), if
    /// any: the replicated-engine caller attaches it to repl
    /// state so `init_replication` reuses the same open (one scan).
    pub(crate) fn boot_wal(&self) -> Option<Arc<crate::repl::Wal>> {
        crate::lock(&self.boot_wal).wal.clone()
    }

    /// Record an externally opened WAL's tip for later boot-form
    /// `recover_all` calls (#450 F2, `init_replication` disk path
    /// where the WAL lives outside `<root>/wal` or was opened
    /// there): coverage then reads the open's scan result.
    pub(crate) fn set_boot_wal_tip(&self, tip: u64) {
        crate::lock(&self.boot_wal).tip = Some(tip);
    }

    /// The storage-tier registry (placement, moves, policy, metrics).
    pub fn tiers(&self) -> &Arc<crate::tiering::TierRegistry> {
        &self.tiers
    }

    /// Move one date's partition tree to `target` tier (node-local;
    /// never logged). See `crate::tiering` for the protocol.
    pub fn move_partition(
        &self,
        date: crate::types::Date,
        target: &str,
        opts: crate::tiering::MoveOptions<'_>,
    ) -> Result<crate::tiering::MoveOutcome> {
        self.ensure_writable()?;
        self.tiers.move_date(date, target, opts)
    }

    /// Run one automatic tier-policy sweep (see
    /// [`crate::tiering::TierRegistry::run_policy_pass`]).
    pub fn run_tier_policy_pass(
        &self,
        today: crate::types::Date,
        rate_bytes_per_sec: u64,
    ) -> Result<usize> {
        self.ensure_writable()?;
        self.tiers.run_policy_pass(today, rate_bytes_per_sec)
    }

    /// Tier introspection/metrics snapshot.
    pub fn tier_stats(&self) -> crate::tiering::TierStats {
        self.tiers.stats()
    }

    /// Intern a symbol in the shared dictionary, returning its index
    /// (existing symbols return their original index).
    pub fn intern_symbol(&self, symbol: &str) -> Result<u32> {
        if self.is_read_only() {
            // Resolving existing symbols is a read; interning a new
            // one would diverge this process's dictionary from the
            // writer's — refuse.
            if let Some(existing) = self.resolve_symbol(symbol) {
                return Ok(existing);
            }
            return Err(Error::ReadOnly(format!(
                "cannot intern new symbol {symbol:?}: database at {} is read-only",
                self.root.display()
            )));
        }
        crate::lock(&self.symbols).intern(symbol)
    }

    /// Resolve a symbol string to its index, if interned.
    pub fn resolve_symbol(&self, symbol: &str) -> Option<u32> {
        crate::lock(&self.symbols).resolve(symbol)
    }

    /// Resolve a dictionary index to its symbol string (`None` for the null
    /// sentinel and for unknown indexes).
    pub fn symbol(&self, index: u32) -> Option<String> {
        crate::lock(&self.symbols).get(index).map(|s| s.to_string())
    }

    /// All symbols in the shared dictionary, in index order.
    pub fn symbols(&self) -> Vec<String> {
        crate::lock(&self.symbols).symbols().to_vec()
    }

    /// Number of symbols in the shared dictionary.
    pub fn symbol_count(&self) -> usize {
        crate::lock(&self.symbols).len()
    }

    /// O(1) snapshot ingredients for one query: the shared append-only
    /// arena plus the current length watermark. Taking a snapshot never
    /// copies the dictionary.
    pub(crate) fn symbol_snapshot_parts(
        &self,
    ) -> (std::sync::Arc<crate::symbol::SharedSymbols>, usize) {
        let dict = crate::lock(&self.symbols);
        (dict.shared(), dict.len())
    }

    /// Flush and fsync the symbol dictionary. (Table column files are flushed
    /// via [`Table::flush`]; a database does not own its tables.)
    pub fn flush(&self) -> Result<()> {
        if self.is_read_only() {
            return Ok(()); // read-only open holds no writer to flush
        }
        crate::lock(&self.symbols).flush()
    }

    /// Alias for [`Database::flush`].
    pub fn flush_symbols(&self) -> Result<()> {
        self.flush()
    }

    /// Create a handle for a new table with `schema`.
    ///
    /// Nothing is written to disk yet: the schema is persisted as `.schema`
    /// when the first partition is created (first append or close). If a table
    /// with this name already exists on disk with a different schema, appends
    /// and partition opens through this handle fail with
    /// [`Error::SchemaMismatch`].
    pub fn create_table(&self, name: &str, schema: Vec<ColumnDef>) -> Result<Table> {
        validate_name(name)?;
        validate_schema(&schema)?;
        let mut table = Table::new(
            self.root.clone(),
            name.to_string(),
            schema,
            Arc::clone(&self.symbols),
            Arc::clone(&self.read_only),
            Arc::clone(&self.auto_seal_allowed),
        );
        table.set_tiers(Arc::clone(&self.tiers));
        table.set_damaged_registry(Arc::clone(&self.damaged));
        Ok(table)
    }

    /// Path of the table-level cluster-config file
    /// (`<root>/<table>.cluster`, contents: the `CLUSTER BY` column
    /// name). Written at creation so [`Database::table`] can restore
    /// the option after reopen.
    fn cluster_config_path(&self, name: &str) -> PathBuf {
        self.root
            .join(format!("{}.cluster", crate::types::column_file_name(name)))
    }

    /// Create a handle for a new table with `schema` and an optional
    /// `CLUSTER BY` symbol column (Phase 7a). The cluster column is
    /// persisted to `<root>/<table>.cluster` immediately and restored
    /// by [`Database::table`]; `None` clears any previous config.
    pub fn create_table_with_options(
        &self,
        name: &str,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
    ) -> Result<Table> {
        validate_name(name)?;
        validate_schema(&schema)?;
        let mut table = Table::new(
            self.root.clone(),
            name.to_string(),
            schema,
            Arc::clone(&self.symbols),
            Arc::clone(&self.read_only),
            Arc::clone(&self.auto_seal_allowed),
        );
        table.set_tiers(Arc::clone(&self.tiers));
        table.set_damaged_registry(Arc::clone(&self.damaged));
        table.set_cluster_by(cluster_by.clone())?;
        // Persist (or clear) the config. A plain file at the root:
        // discovery iterates subdirectories only, and snapshot
        // install swaps the whole root, so the file travels along.
        // A read-only database skips the persist entirely (it must
        // modify nothing); the in-memory handle is still valid for
        // reads, and its writes fail at append/seal time.
        if !self.is_read_only() {
            let path = self.cluster_config_path(name);
            match &cluster_by {
                Some(col) => {
                    fs::create_dir_all(&self.root)?;
                    // Atomic: temp file + fsync + rename + dir sync
                    // (the `write_schema_file_with_header` pattern), so
                    // a CLUSTER BY CREATE never leaves a torn `.cluster`
                    // that would contradict the schema on reopen.
                    let mut tmp_os = path.as_os_str().to_owned();
                    tmp_os.push(".tmp");
                    let tmp = PathBuf::from(tmp_os);
                    {
                        use std::io::Write as _;
                        let mut f = OpenOptions::new()
                            .create(true)
                            .write(true)
                            .truncate(true)
                            .open(&tmp)?;
                        f.write_all(format!("{col}\n").as_bytes())?;
                        f.sync_all()?;
                    }
                    fs::rename(&tmp, &path)?;
                    crate::partition::sync_dir(&self.root)?;
                }
                None => {
                    let _ = fs::remove_file(&path);
                    // F5: strict — clearing CLUSTER BY is a publish
                    // point; a lost unlink would resurrect the old
                    // cluster config on reopen.
                    crate::partition::sync_dir(&self.root)?;
                }
            }
        }
        Ok(table)
    }

    /// Sorted names of subdirectories directly under the root (date dirs and any
    /// stray entries); used for table discovery.
    ///
    /// Tier-aware: date dirs are swept in every tier root and
    /// deduplicated by date name, preferring the root the placement
    /// map names for that date (a stale source copy pending deletion
    /// must never shadow the live one).
    fn root_subdirs(&self) -> Result<Vec<PathBuf>> {
        let mut by_date: std::collections::BTreeMap<String, PathBuf> =
            std::collections::BTreeMap::new();
        for root in self.tiers.all_roots() {
            let Ok(rd) = fs::read_dir(&root) else {
                continue;
            };
            for entry in rd {
                // A single unreadable entry must not fail discovery of
                // every other directory (recovery-on-open reports the
                // damage per partition instead).
                let Ok(entry) = entry else { continue };
                // `file_type()` comes from the readdir entry (no
                // syscall on mainstream filesystems); symlinks and
                // unknown types fall back to the stat path so
                // linked date dirs are still followed, as before.
                // (S1: this enumeration runs several times per
                // open over every root child.)
                let is_dir = match entry.file_type() {
                    Ok(ft) if ft.is_dir() => true,
                    Ok(ft) if ft.is_symlink() => entry.path().is_dir(),
                    Ok(_) => false,
                    Err(_) => entry.path().is_dir(),
                };
                if !is_dir {
                    continue;
                }
                let date_name = entry.file_name().to_string_lossy().into_owned();
                let parsed_date = crate::types::Date::parse(&date_name).ok();
                // #514 round 4 (advice): a date-named direct child
                // that is a SYMLINK is refused here (use a tier):
                // enumerating through it could walk into another
                // root's tree. The file type is already read above
                // (no extra syscall); checked only for date-named
                // entries - the only ones recovery acts on.
                let is_symlink = matches!(entry.file_type(), Ok(ft) if ft.is_symlink());
                if parsed_date.is_some() && is_symlink {
                    continue;
                }
                let is_live_root = parsed_date
                    .map(|d| matches!(self.tiers.tier_root_of_date(d), Ok(r) if r == *root))
                    .unwrap_or(false);
                match by_date.get(&date_name) {
                    None => {
                        by_date.insert(date_name, entry.path());
                    }
                    Some(existing) => {
                        // Keep the live root's copy; otherwise keep
                        // the lexicographically smaller path (stable).
                        let existing_is_live = crate::types::Date::parse(&date_name)
                            .map(|d| {
                                existing.parent().is_some_and(|p| {
                                    matches!(self.tiers.tier_root_of_date(d), Ok(r) if p == r.as_path())
                                })
                            })
                            .unwrap_or(false);
                        if is_live_root && !existing_is_live {
                            by_date.insert(date_name, entry.path());
                        }
                    }
                }
            }
        }
        let mut dirs: Vec<PathBuf> = by_date.into_values().collect();
        dirs.sort();
        Ok(dirs)
    }

    /// Open an existing table by name, recovering its schema from the first
    /// partition `.schema` file found on disk.
    pub fn table(&self, name: &str) -> Result<Table> {
        validate_name(name)?;
        // A damaged partition (unreadable/corrupt `.schema`) must
        // not hide a healthy partition of the same table behind it:
        // skip bad schemas while searching for a readable one, and
        // only surface the damage when NO partition carries a
        // readable schema. Accessing the damaged partition itself
        // (via `Table::partition`) still returns the schema error.
        let mut first_schema_error: Option<Error> = None;
        for date_dir in self.root_subdirs()? {
            let schema_path = date_dir.join(name).join(".schema");
            // A torn (empty) `.schema` from a kill during partition
            // creation carries no schema; skip it and let a complete
            // partition (or WAL replay of `CreateTable`) supply one.
            if schema_path.exists() && !schema_file_is_empty(&schema_path) {
                let parsed = match read_schema_file_full(&schema_path) {
                    Ok(s) => s,
                    Err(e) => {
                        if first_schema_error.is_none() {
                            first_schema_error = Some(e);
                        }
                        continue;
                    }
                };
                let mut table = Table::new(
                    self.root.clone(),
                    name.to_string(),
                    parsed.columns,
                    Arc::clone(&self.symbols),
                    Arc::clone(&self.read_only),
                    Arc::clone(&self.auto_seal_allowed),
                );
                table.set_tiers(Arc::clone(&self.tiers));
                table.set_damaged_registry(Arc::clone(&self.damaged));
                // Adopt the on-disk header identity when present
                // (v2); a v1 file leaves the name-derived id and
                // version 1 in place.
                table.set_schema_header(parsed.table_id.unwrap_or(0), parsed.version);
                // Restore a persisted CLUSTER BY config, if present.
                if let Ok(col) = fs::read_to_string(self.cluster_config_path(name)) {
                    let col = col.trim().to_string();
                    if !col.is_empty() {
                        let _ = table.set_cluster_by(Some(col));
                    }
                }
                return Ok(table);
            }
        }
        match first_schema_error {
            Some(e) => Err(e),
            None => Err(Error::TableNotFound(name.to_string())),
        }
    }

    /// Names of all discoverable tables (those with at least one partition
    /// `.schema` file), sorted.
    pub fn tables(&self) -> Result<Vec<String>> {
        let mut names = BTreeSet::new();
        for date_dir in self.root_subdirs()? {
            // One unreadable date directory must not fail discovery
            // of every other table.
            let Ok(entries) = fs::read_dir(&date_dir) else {
                continue;
            };
            for entry in entries {
                let Ok(entry) = entry else { continue };
                let schema_path = entry.path().join(".schema");
                if entry.path().is_dir()
                    && schema_path.exists()
                    && !schema_file_is_empty(&schema_path)
                {
                    if let Ok(name) = entry.file_name().into_string() {
                        // A detached DROP generation awaiting deferred
                        // removal is not a live table.
                        if !is_drop_trash_name(&name) {
                            names.insert(name);
                        }
                    }
                }
            }
        }
        Ok(names.into_iter().collect())
    }

    /// Whether a table with this name is discoverable on disk.
    pub fn table_exists(&self, name: &str) -> bool {
        self.table(name).is_ok()
    }

    /// Recover one partition (`table` at `date`) from a torn append.
    /// No-op report when the partition does not exist.
    pub fn recover_partition(
        &self,
        table: &str,
        date: crate::types::Date,
    ) -> Result<RecoveryReport> {
        self.recover_partition_inner(table, date, true, None)
    }

    fn recover_partition_inner(
        &self,
        table: &str,
        date: crate::types::Date,
        cleanup_gens: bool,
        // `Some(floor)` = boot recovery (`recover_all`): the only
        // form applying the #397 Step 1c manifest boot cut.
        boot_floor: Option<u64>,
    ) -> Result<RecoveryReport> {
        // Recovery truncates files; a read-only open must never run it.
        self.ensure_writable()?;
        // Fence resolve + truncate (#250): a concurrent MOVE must
        // not switch/delete the source tree mid-recovery.
        let _tier_guard = self.tiers.begin_write(date)?;
        let owner_root = self.tiers.date_root(date)?;
        let path = owner_root.join(table);
        if !path.is_dir() {
            return Ok(RecoveryReport {
                path,
                row_count: 0,
                rows_dropped: 0,
                partial_bytes_dropped: 0,
                discarded_attrs: false,
                discarded_gidx: Vec::new(),
                quarantined_files: Vec::new(),
                skipped_error: None,
            });
        }
        let schema_path = path.join(".schema");
        // A torn (empty) `.schema` marks a partition whose creation was
        // interrupted before any column data; there is nothing to
        // recover from it (same as a missing partition).
        let schema = if schema_path.exists() && !schema_file_is_empty(&schema_path) {
            match read_schema_file(&schema_path) {
                Ok(s) => s,
                Err(e) => {
                    // #468: a partition recovery cannot even schema-
                    // parse is damaged: refuse its access loudly too.
                    self.damaged.register(&path, e.to_string());
                    return Err(e);
                }
            }
        } else {
            return Ok(RecoveryReport {
                path,
                row_count: 0,
                rows_dropped: 0,
                partial_bytes_dropped: 0,
                discarded_attrs: false,
                discarded_gidx: Vec::new(),
                quarantined_files: Vec::new(),
                skipped_error: None,
            });
        };
        // #515: the truncate-cow sweep inside recovery runs only
        // when this open took the partition's root lock fresh; a
        // shared same-process second open leaves a live writer's
        // in-flight cow temps alone.
        let sweep_cow = match self.tiers.tier_root_of_date(date) {
            Ok(root) => self.cleanup_fresh_for_root(&root),
            Err(_) => self.root_lock_fresh(),
        };
        let result = if let Some(floor) = boot_floor {
            // #397 Step 1c: startup recovery is the only form that
            // applies the manifest boot cut (runtime recovery would
            // cut rows acked after the certification).
            recover_partition_dir_for_boot(&path, &schema, cleanup_gens, floor, sweep_cow)
        } else if cleanup_gens {
            recover_partition_dir_with_sweep(&path, &schema, sweep_cow)
        } else {
            recover_partition_dir_deferred_cleanup(&path, &schema, sweep_cow)
        };
        // #468: record/clear the damaged-partition verdict recovery
        // just produced for this path.
        match result {
            Ok(report) => {
                if let Some(msg) = &report.skipped_error {
                    self.damaged.register(&path, msg.clone());
                } else {
                    self.damaged.clear(&path);
                }
                Ok(report)
            }
            Err(e) => {
                self.damaged.register(&path, e.to_string());
                Err(e)
            }
        }
    }

    /// Recover every partition under the root from torn appends,
    /// returning one report per partition directory found.
    ///
    /// A damaged partition (bad `.schema`, missing/unreadable
    /// column file, any other per-partition recovery error) does
    /// NOT fail the whole pass: it is skipped byte-for-byte
    /// untouched and reported with `skipped_error` set, so one bad
    /// partition can never stop the database — or its other
    /// partitions — from opening. The error surfaces again on
    /// access to that partition. (An explicit
    /// [`Database::recover_partition`] call for one partition still
    /// returns the error directly.) Only root-level failures
    /// (the root itself unreadable) and the read-only refusal
    /// propagate as `Err`.
    pub fn recover_all(&self) -> Result<Vec<RecoveryReport>> {
        self.recover_all_inner(true)
    }

    /// Legacy-form recovery (`None` floor: no manifest boot cut).
    /// Used by plain `Database::open`: that path is not followed by
    /// WAL replay (plain `Engine::open`, backup staging stats
    /// opens, offline tools), so the destructive boot cut/restore
    /// must not run there — it would remove overlays/rows that no
    /// replay re-lands (backup_short_334 regression: staging-open
    /// strict restore deleted a committed `.deleted` overlay and
    /// its `.bm` payload). The replication-open path calls
    /// [`Database::recover_all`] (boot form) immediately before
    /// `replay_wal`, which is the only form allowed to cut.
    pub(crate) fn recover_all_legacy(&self) -> Result<Vec<RecoveryReport>> {
        self.recover_all_inner(false)
    }

    fn recover_all_inner(&self, boot_cut: bool) -> Result<Vec<RecoveryReport>> {
        self.ensure_writable()?;
        // #509 review: is there a WAL that replay will re-apply
        // after this recovery? Decided ONCE here from the real,
        // caller-configured location (hot root; default
        // `<root>/wal` for plain opens) and applied to every
        // partition below — tier-resident partitions included.
        // Never guess `<partition_root>/../../wal`: warm/cold
        // roots carry no WAL, which reintroduced the boot refusal
        // on tiered trees. The same verdict gates the tx-staging
        // sweep at the end (replicated trees skip it on every
        // root, so WAL-referenced staging survives for replay).
        let wal_present = self
            .wal_dir
            .as_ref()
            .map(|d| d.is_dir())
            .unwrap_or_else(|| self.root.join("wal").is_dir());
        // #397 Step 1c: the persisted replay floor gates the manifest
        // boot cut (only manifests covering the floor may cut — see
        // `manifest_recovery::prepare_boot_cut`). Best-effort read:
        // the replication state loader validates the file (CRC
        // trailer, strict fields) before replay trusts it; a missing
        // or unparseable file gates every cut off via floor 0 only
        // when no synced watermark exists to protect.
        let boot_floor: Option<u64> = if boot_cut {
            // Gate floor from `manifest_recovery::cut_floor`:
            // manifests may cut only when they cover every
            // persisted-applied record and the WAL covers the
            // persisted watermark (else legacy recovery owns it).
            // The watermarks are trusted only from a CRC-verified
            // `.repl_state`: a present-but-torn state file (missing
            // or mismatched trailer) gates every cut off here, and
            // the replication loader refuses it outright at replay
            // init — it is never accepted as a legacy shape. An
            // absent file has no watermarks to protect (floor 0).
            // WAL coverage reuses the boot `Wal::open` tip when
            // this open performed one (#450 F2); otherwise it is
            // the bounded predicate check, not a full segment
            // scan by the predicate itself (#448).
            match fs::read_to_string(self.root.join(".repl_state")) {
                Err(_) => Some(0),
                Ok(text) if !crate::repl::state::repl_state_crc_verified(&text) => Some(u64::MAX),
                Ok(text) => {
                    let field = |key: &str| -> u64 {
                        text.lines()
                            .find_map(|l| {
                                l.strip_prefix(key)
                                    .and_then(|v| v.trim().parse::<u64>().ok())
                            })
                            .unwrap_or(0)
                    };
                    let applied = field("applied_seq=");
                    let covers = match crate::lock(&self.boot_wal).covers_tip() {
                        // The `Wal::open` scan this boot already
                        // made IS the coverage oracle: its tip is
                        // `scan_segment`'s tip by construction.
                        Some(tip) => tip >= applied,
                        None => crate::manifest_recovery::wal_covers_applied(&self.root, applied),
                    };
                    Some(crate::manifest_recovery::cut_floor(
                        field("synced_seq="),
                        applied,
                        covers,
                    ))
                }
            }
        } else {
            None
        };
        // Complete any table DROP whose partition deletion was interrupted
        // by a crash BEFORE scanning/discovering partitions: otherwise a
        // half-deleted table is discovered from its lingering `.schema`
        // with missing/partial column files.
        complete_pending_drops(&self.root)?;
        let mut reports = Vec::new();
        // Partition roots recovered with generation cleanup deferred
        // until after COPY journal roll-forward (design §2.4 steps
        // 2→3→5): a renamed-but-unflipped NewPartition generation
        // must survive step 2 for step 3 to find and flip it.
        let mut partition_roots: Vec<PathBuf> = Vec::new();
        for date_dir in self.root_subdirs()? {
            let date_name = match date_dir.file_name().and_then(|n| n.to_str()) {
                Some(n) => n.to_string(),
                None => continue,
            };
            let Ok(date) = crate::types::Date::parse(&date_name) else {
                continue;
            };
            let entries = match fs::read_dir(&date_dir) {
                Ok(r) => r,
                Err(e) => {
                    reports.push(RecoveryReport::skipped(
                        date_dir.clone(),
                        format!(
                            "cannot read partition directory {}: {e}",
                            date_dir.display()
                        ),
                    ));
                    continue;
                }
            };
            for entry in entries {
                let entry = match entry {
                    Ok(en) => en,
                    Err(e) => {
                        reports.push(RecoveryReport::skipped(
                            date_dir.clone(),
                            format!("cannot read entry in {}: {e}", date_dir.display()),
                        ));
                        continue;
                    }
                };
                if !entry.path().is_dir() || !entry.path().join(".schema").exists() {
                    // #307/#303: schema-less directories are left
                    // untouched at boot (orphan-skeleton cleanup is
                    // owned by the #303 recovery sweep; a provably
                    // empty one is skipped+removed by ALTER publish
                    // instead — see `schema_alter::publish_partition`).
                    continue;
                }
                if let Ok(table_name) = entry.file_name().into_string() {
                    // Detached DROP generations are not recovered: they
                    // are garbage awaiting deferred removal (the sweep
                    // in `complete_pending_drops` already ran).
                    if is_drop_trash_name(&table_name) {
                        continue;
                    }
                    let partition_path = date_dir.join(&table_name);
                    partition_roots.push(partition_path.clone());
                    match self.recover_partition_inner(&table_name, date, false, boot_floor) {
                        Ok(report) => reports.push(report),
                        Err(e) => {
                            reports.push(RecoveryReport::skipped(partition_path, e.to_string()))
                        }
                    }
                }
            }
        }
        // Journal roll-forward runs per tier root (hot + every
        // configured tier): a partition's COPY/ALTER/DELETE/UPDATE
        // journals live beside it, in whichever tier holds the date.
        let all_roots = self.tiers.all_roots();
        for tier_root in &all_roots {
            // Design §2.4 step 3: standalone COPY journals. COMMIT
            // journals roll forward per placement; BEGIN-only journals
            // truncate in-place tails to their recorded starts. A COMMIT
            // whose fsynced staging is short is a hard open error (the
            // marker was durable, so this is external damage) — unlike
            // per-partition damage above it propagates. Issue #317:
            // schema resolution at the COMMIT's version searches every
            // tier root, not only the journal's own root.
            recover_copy_journals_with_roots(tier_root, &all_roots)?;
            // Design §2.4 step 3 (ALTER twin): standalone ALTER/RENAME
            // journals roll forward fs-level before generation cleanup
            // below (a publish flip must survive for cleanup to keep).
            crate::schema_alter::recover_alter_and_rename_journals(tier_root, self)?;
            // Design §18 step 3: standalone DELETE journals. COMMIT
            // journals flip their `.deleted` pointers idempotently (a
            // short committed bitmap is a hard open error, like COPY's);
            // torn/commit-less journals are discarded.
            recover_delete_journals(tier_root)?;
            // UPDATE design §6: standalone UPDATE journals roll forward
            // after DELETE journals (patch files were fsynced before the
            // marker, so a committed journal's flips are idempotent).
            recover_update_journals(tier_root)?;
        }
        // Now that journal roll-forward has had its chance to flip
        // renamed generations, superseded-generation cleanup runs.
        // The schema (when readable) enables F-10 adoption of a
        // strictly-newer complete orphan generation instead of
        // deleting it; adoption discards the root `.attrs` (inside
        // the cleanup) so the adopted body's flags are recomputed
        // rather than trusted from the previous generation.
        for root in &partition_roots {
            let schema = read_schema_file(&root.join(".schema")).ok();
            cleanup_partition_generations(root, schema.as_deref())?;
        }
        // N1: repair stale per-partition `.schema` left behind in another
        // tier by an earlier schema-changing DDL (e.g. ADD COLUMN before
        // partition scans were tier-aware). Promotes the highest-version
        // partition schema and fills the stale partitions through the
        // idempotent REPAIR path so an already-damaged store opens.
        self.repair_stale_tier_schemas()?;
        // Design §18 steps 4-5: tombstone pointer validation +
        // inert/orphan GC, stated against the recovered physical row
        // counts and the post-cleanup live generation. Partitions
        // whose schema is unreadable were already reported skipped
        // above; their pointers are left for the access-time path.
        // A live-but-corrupt pointer is a hard open error (dropping
        // it would resurrect acked deletions), so this propagates.
        for root in &partition_roots {
            if let Ok(schema) = read_schema_file(&root.join(".schema")) {
                recover_deleted_pointers(root, &schema, wal_present)?;
            }
        }
        // UPDATE overlay pointer validation + inert/orphan GC (same
        // post-cleanup pass; a live-but-corrupt pointer is a hard
        // open error, exactly like tombstones).
        for root in &partition_roots {
            if let Ok(schema) = read_schema_file(&root.join(".schema")) {
                recover_updated_pointers(root, &schema, wal_present)?;
            }
        }
        // Design §2.4 step 5 (standalone form): orphan tx staging
        // with no live journal is garbage. Replicated roots skip
        // this pass — WAL-referenced staging must survive until
        // WAL replay / the Raft startup scan decides its fate (the
        // engine-side recovery GCs there).
        for tier_root in self.tiers.all_roots() {
            // #509 review: keyed on the ONE real hot-root WAL
            // verdict above, not on a per-tier-root `wal/` guess
            // (tier roots never carry one, so replicated tier
            // staging was being swept before replay could use it).
            if !wal_present {
                cleanup_tx_staging(&tier_root, &std::collections::HashSet::new())?;
            }
        }
        // Issue #303: orphan partition skeletons of rolled-back COPY
        // transactions (descriptor files only, no live column files)
        // would make `admin verify-data`/`backup` report corruption
        // for a crash that lost no committed data. The predicate
        // requires no staging files to remain, so replicated roots
        // are safe here too: undecided staging survives for the
        // WAL/Raft startup scan, which discards it (with the same
        // skeleton removal) before serving writes.
        for tier_root in self.tiers.all_roots() {
            cleanup_orphan_partition_skeletons(&tier_root);
        }
        // #468: the per-partition pass above registered damage
        // against the schemas/files as found; the journal
        // roll-forwards and stale-schema repairs since then may
        // have healed exactly those partitions (e.g. an ALTER
        // journal flipping `.schema` to match the live generation).
        // Re-derive the registry from the settled tree so a healed
        // partition serves again in this process instead of
        // refusing on a stale verdict.
        self.refresh_damaged_partitions();
        Ok(reports)
    }

    /// Repair partitions whose `.schema` lags the table's authoritative
    /// schema across tiers (N1). Scans live date dirs in every tier; a
    /// single table whose partitions disagree resolves the highest
    /// `(schema version, column count)` as authoritative and rolls each
    /// lagging partition forward to it through the ALTER publish
    /// machinery (ADD/DROP/RENAME/ALTER TYPE lag alike). Divergent
    /// same-version schemas (or a different table id) are left
    /// untouched for the normal open error (never guess).
    fn repair_stale_tier_schemas(&self) -> Result<()> {
        let mut by_table: std::collections::BTreeMap<String, Vec<(Date, PathBuf)>> =
            std::collections::BTreeMap::new();
        for (date, table, path) in self.tiers.live_partition_dirs() {
            if path.join(".schema").exists() {
                by_table.entry(table).or_default().push((date, path));
            }
        }
        if by_table.is_empty() {
            return Ok(());
        }
        let planner = crate::Engine::in_memory();
        let ctx = crate::schema_alter::AlterCtx::for_database(self, &planner);
        for (table, dirs) in by_table {
            struct Info {
                columns: Vec<ColumnDef>,
                version: u64,
                table_id: Option<u64>,
                in_hot: bool,
            }
            let mut infos: Vec<Info> = Vec::new();
            let mut unreadable = false;
            for (_date, path) in dirs {
                match read_schema_file_full(&path.join(".schema")) {
                    Ok(parsed) => infos.push(Info {
                        columns: parsed.columns,
                        version: parsed.version,
                        table_id: parsed.table_id,
                        in_hot: crate::schema_alter::part_root_is_hot(self.root(), &path),
                    }),
                    Err(_) => unreadable = true,
                }
            }
            if unreadable || infos.len() < 2 {
                continue;
            }
            let best_idx = infos
                .iter()
                .enumerate()
                .max_by_key(|(_, i)| (i.version, i.columns.len()))
                .map(|(idx, _)| idx)
                .expect("non-empty");
            let best_version = infos[best_idx].version;
            let best_cols = infos[best_idx].columns.clone();
            let best_id = infos[best_idx].table_id.unwrap_or(0);
            let mut conflict = false;
            let mut needs_repair = false;
            for (idx, info) in infos.iter().enumerate() {
                if idx == best_idx {
                    continue;
                }
                if info.version == best_version {
                    if info.columns != best_cols {
                        conflict = true;
                        break;
                    }
                    continue;
                }
                // Older partition of the same table: ALTER lag. Column
                // ids are stable identities that are never reused, so
                // a lower-version schema for the same table id is an
                // ancestor of the authoritative schema: ids missing
                // here were ADDed since, ids present only here were
                // DROPed since, and name/type differences on a shared
                // id are RENAME / ALTER TYPE lag. The previous
                // id+name+type subset check mistook DROP/RENAME/TYPE
                // lag for divergence, skipped the repair, and the
                // open then failed permanently with a schema mismatch
                // on a healthy moved partition. A different table id
                // or a duplicated column id is real divergence.
                if let (Some(info_id), Some(best_id)) = (info.table_id, infos[best_idx].table_id) {
                    if info_id != 0 && best_id != 0 && info_id != best_id {
                        conflict = true;
                        break;
                    }
                }
                let mut seen_ids = std::collections::HashSet::new();
                if !info.columns.iter().all(|pc| seen_ids.insert(pc.id)) {
                    conflict = true;
                    break;
                }
                // Only tier-root (non-hot) lag is repaired here:
                // hot-root lag keeps its .tx/WAL proof chain, and
                // #211 refuses loudly when that proof is gone
                // instead of this synthesis healing it silently.
                if !info.in_hot {
                    needs_repair = true;
                }
            }
            if conflict || !needs_repair {
                continue;
            }
            // Roll every lagging partition forward through the ALTER
            // publish machinery (handles ADD/DROP/RENAME/ALTER TYPE
            // lag, compressed generations and variable-numeric
            // pairs), then run the in-place missing-file fill for
            // any partition already at the authoritative schema.
            crate::schema_alter::repair_stale_partitions_fs(
                self.root(),
                &ctx,
                &table,
                &best_cols,
                best_id,
                best_version,
                false,
            )?;
            crate::schema_alter::repair_partitions_fs(
                self.root(),
                &table,
                &best_cols,
                best_id,
                best_version,
                &ctx.interner,
                false,
            )?;
        }
        Ok(())
    }

    /// Close the symbol dictionary writer (releasing the `sym` handle),
    /// in preparation for renaming the root (snapshot install).
    pub(crate) fn close_symbol_writer(&self) -> Result<()> {
        crate::lock(&self.symbols).close_writer()
    }

    /// Reload the symbol dictionary from disk after the root's contents
    /// were swapped (snapshot install), reopening its writer.
    pub(crate) fn reload_symbols(&self) -> Result<()> {
        crate::lock(&self.symbols).reload_from_disk()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ColumnData, ColumnType, Date};

    /// Issue #430 (table test): creating a new DB root has 2 sync
    /// steps (0 = parent, 1 = root). Injecting the fault at EACH
    /// step must fail, leave the root absent or registered
    /// unproven, fail again on an armed retry, and succeed cleanly
    /// once disarmed.
    #[test]
    fn create_root_synced_fails_at_every_step_and_retry_resyncs() {
        let mut cases = 0u32;
        for step in 0..2u64 {
            cases += 1;
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().join("db");
            crate::partition::arm_sync_dir_fault_on_call(step);
            let res = create_root_synced(&root);
            crate::partition::disarm_sync_dir_faults();
            assert!(res.is_err(), "step {step}: first call must fail");
            assert!(
                !root.exists() || crate::partition::entry_unproven(&root),
                "step {step}: root exists but is not registered unproven"
            );
            crate::partition::arm_sync_dir_fault_on_call(step);
            let res2 = create_root_synced(&root);
            crate::partition::disarm_sync_dir_faults();
            assert!(res2.is_err(), "step {step}: armed retry must fail");
            create_root_synced(&root).expect("clean retry");
            assert!(root.is_dir(), "step {step}: root after clean retry");
            assert!(
                !crate::partition::entry_unproven(&root),
                "step {step}: root still unproven after clean retry"
            );
        }
        eprintln!("create_root_synced step cases examined: N={cases}");
        assert_eq!(cases, 2);
    }

    fn seed_db(path: &Path) {
        let db = Database::open(path).expect("seed open");
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
            ColumnDef::new("px", ColumnType::Float).expect("px"),
        ];
        let mut table = db.create_table("t", schema).expect("create");
        let date = Date::new(2026, 12, 11).expect("date");
        table
            .append_columns(
                date,
                vec![
                    ColumnData::Timestamp(vec![1_765_475_000_000_000_000]),
                    ColumnData::Float(vec![42.0]),
                ],
            )
            .expect("append");
        table.flush().expect("flush");
    }

    /// #229: recovery's last `.schema` pass captures per-table version
    /// sets for the standalone mixed-version gate: a fresh tree at
    /// version 1 captures `{1}`, and after a completed ALTER (every
    /// partition republished) the capture is `{2}` — the settled,
    /// post-roll-forward state, not a pre-heal one.
    #[test]
    fn captured_schema_versions_reflect_recovered_tree() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        seed_db(&root);
        let db = Database::open(&root).expect("reopen");
        let captured = db
            .captured_schema_versions()
            .expect("complete recovery pass captures version sets");
        assert_eq!(
            captured.get("t"),
            Some(&BTreeSet::from([1])),
            "fresh tree is uniformly version 1: {captured:?}"
        );
        drop(db);
        {
            let engine = crate::Engine::open(&root).expect("engine open");
            engine
                .execute("ALTER TABLE t ADD COLUMN extra DOUBLE DEFAULT 1.5")
                .expect("alter");
        }
        let db = Database::open(&root).expect("reopen after alter");
        let captured = db
            .captured_schema_versions()
            .expect("complete recovery pass captures version sets");
        assert_eq!(
            captured.get("t"),
            Some(&BTreeSet::from([2])),
            "completed ALTER republishes every partition at version 2: {captured:?}"
        );
    }

    /// F-03: a snapshot-install crash between the root rename and
    /// the incoming rename leaves the live root missing with an
    /// `.old-*` sibling beside it. Open must restore that sibling
    /// instead of silently creating an empty database.
    #[test]
    fn f03_open_restores_old_sibling_when_root_missing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let aside = dir.path().join("db.old-999-1");
        seed_db(&aside);
        // `aside` is now the only copy of the data (root missing),
        // exactly the post-first-rename crash window.
        let db = Database::open(&root).expect("open must restore the sibling");
        let table = db.table("t").expect("table restored with the sibling");
        let date = Date::new(2026, 12, 11).expect("date");
        assert_eq!(table.row_count(date).expect("row count"), 1);
        assert!(root.is_dir(), "root restored");
    }

    /// F-03: an existing but empty root with an `.old-*` sibling
    /// must refuse to boot empty (the sibling is the only copy of
    /// the live data; booting empty would diverge under the same
    /// identity).
    #[test]
    fn f03_kept_diverged_copy_is_never_restored_on_its_own() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let kept = dir.path().join("db.diverged-999-1");
        seed_db(&kept);
        // The operator wiped the data directory to rebuild the node.
        let db = Database::open(&root).expect("fresh open");
        assert!(db.table("t").is_err(), "divergent data must stay aside");
        assert!(kept.is_dir(), "the kept copy is left alone");
    }

    #[test]
    fn f03_interrupted_diverged_install_is_restored() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let aside = dir.path().join("db.diverged-999-1");
        seed_db(&aside);
        fs::create_dir_all(dir.path().join("db.incoming-999-2")).expect("incoming");
        let db = Database::open(&root).expect("open must restore the sibling");
        db.table("t").expect("table restored");
    }

    #[test]
    fn f03_open_refuses_empty_root_with_old_sibling() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let aside = dir.path().join("db.old-999-1");
        seed_db(&aside);
        fs::create_dir_all(&root).expect("empty root");
        let res = Database::open(&root);
        assert!(
            res.is_err(),
            "empty root with an .old sibling must not boot empty"
        );
    }

    /// F-R1: a durable DROP marker means the table's partition removal
    /// must be finished (under every date dir) before discovery, so a
    /// half-deleted table is never discovered from a lingering
    /// `.schema`. A stale unpublished `.tmp` marker must NOT delete the
    /// table it names.
    #[test]
    fn drop_marker_completes_partial_table_removal_on_open() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        seed_db(&root);
        // A second table that must survive the cleanup.
        {
            let db = Database::open(&root).expect("open");
            let schema = vec![
                ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
                ColumnDef::new("px", ColumnType::Float).expect("px"),
            ];
            let mut keep = db.create_table("keep", schema).expect("create keep");
            let date = Date::new(2026, 12, 11).expect("date");
            keep.append_columns(
                date,
                vec![
                    ColumnData::Timestamp(vec![1_765_475_000_000_000_000]),
                    ColumnData::Float(vec![7.0]),
                ],
            )
            .expect("append keep");
            keep.flush().expect("flush keep");
        }
        // Simulate an interrupted DROP of `t`: marker durable, partition
        // files partially deleted (only `.schema` left) in two date dirs.
        let date_dir = root.join("2026.12.11");
        let t_dir = date_dir.join("t");
        for name in ["ts", "px"] {
            let _ = fs::remove_file(t_dir.join(name));
        }
        let epoch_t = root.join("1970.01.01").join("t");
        fs::create_dir_all(&epoch_t).expect("epoch t dir");
        fs::write(epoch_t.join(".schema"), b"ts:timestamp\npx:float\n").expect("epoch schema");
        fs::write(drop_marker_path(&root, "t"), b"t").expect("drop marker");
        // Unpublished temp marker for keep: cleanup discards the temp
        // file but must not treat it as a committed DROP.
        let keep_tmp = {
            let mut p = drop_marker_path(&root, "keep").into_os_string();
            p.push(".tmp");
            PathBuf::from(p)
        };
        fs::write(&keep_tmp, b"keep").expect("keep tmp marker");

        let db = Database::open(&root).expect("open completes pending drop");
        assert!(
            drops_marker_gone(&root, "t"),
            "committed drop marker must be removed after cleanup"
        );
        assert!(!keep_tmp.exists(), "stale temp marker removed");
        assert!(db.table("t").is_err(), "half-deleted table must be gone");
        assert!(
            !t_dir.exists() && !epoch_t.exists(),
            "all date dirs cleaned"
        );
        let keep = db.table("keep").expect("unrelated table survives");
        assert_eq!(
            keep.row_count(Date::new(2026, 12, 11).expect("date"))
                .expect("keep rows"),
            1
        );
    }

    fn drops_marker_gone(root: &Path, table: &str) -> bool {
        !drop_marker_path(root, table).exists()
    }

    /// #581 round 2: DROP marker/trash names are built from the
    /// bounded escaped stem (not hex), so an interrupted DROP of a
    /// table at the 208-byte name bound completes at startup and
    /// the name can be recreated — before the fix the marker file
    /// itself could not be created (422 bytes) and the dropped
    /// table's directories were stranded forever.
    #[test]
    fn drop_marker_round_trip_and_interrupted_drop_at_name_bound_581() {
        // Round-trip, including a dotted name (stem escapes the dot).
        assert_eq!(
            drop_name_from_marker(&drop_marker_name("a.b")).as_deref(),
            Some("a.b")
        );
        assert_eq!(drop_marker_name("a.b"), "a%2Eb");
        // Non-canonical stems are never mistaken for markers.
        assert_eq!(drop_name_from_marker("a.b"), None);
        assert_eq!(drop_name_from_marker(""), None);
        assert_eq!(drop_name_from_marker(".drop-x"), None);

        let long = "t".repeat(crate::types::MAX_FILE_STEM_LEN);
        assert_eq!(
            drop_name_from_marker(&drop_marker_name(&long)).as_deref(),
            Some(long.as_str())
        );
        // Every derived DROP name fits NAME_MAX at the bound.
        assert!(drop_marker_name(&long).len() + ".drop-".len() <= crate::types::NAME_MAX_LEN);
        assert!(
            drop_trash_name(&long).len() <= crate::types::NAME_MAX_LEN,
            "trash name too long: {}",
            drop_trash_name(&long).len()
        );

        // Interrupted DROP at the bound: durable marker + live
        // partition dir, then a fresh open must finish the drop.
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let schema = || {
            vec![
                ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
                ColumnDef::new("px", ColumnType::Float).expect("px"),
            ]
        };
        {
            let db = Database::open(&root).expect("open");
            let mut t = db
                .create_table(&long, schema())
                .expect("create at-bound table");
            t.append_columns(
                Date::new(2026, 12, 11).expect("date"),
                vec![
                    ColumnData::Timestamp(vec![1_765_475_000_000_000_000]),
                    ColumnData::Float(vec![7.0]),
                ],
            )
            .expect("append");
            t.flush().expect("flush");
        }
        let part_dir = root.join("2026.12.11").join(&long);
        assert!(
            part_dir.exists(),
            "partition dir exists before simulated crash"
        );
        fs::write(drop_marker_path(&root, &long), long.as_bytes()).expect("drop marker");

        let db = Database::open(&root).expect("open completes interrupted drop");
        assert!(
            drops_marker_gone(&root, &long),
            "marker removed by startup completion"
        );
        assert!(
            !part_dir.exists(),
            "partition dir removed by startup completion"
        );
        assert!(db.table(&long).is_err(), "dropped table is gone");
        // The name is immediately reusable.
        db.create_table(&long, schema())
            .expect("recreate at-bound table after drop");
    }

    /// Issue #240: a detached DROP generation left under a
    /// `.drop-trash-*` name (crash between detach and physical
    /// deletion, or deletion deferred while readers held the files)
    /// is swept at startup, is never discovered as a table, and never
    /// disturbs the live generation of the same name. With the
    /// deletion fault armed the sweep's first attempt fails: the
    /// trash must STILL be invisible to discovery (proving the skip
    /// is what hides it, not the deletion).
    #[test]
    fn drop_trash_swept_at_open_and_never_discovered() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        seed_db(&root);
        let date_dir = root.join("2026.12.11");
        let trash = date_dir.join(format!("{}t-999-1", DROP_TRASH_PREFIX));
        fs::create_dir_all(&trash).expect("trash dir");
        fs::write(trash.join(".schema"), b"ts:timestamp\npx:float\n").expect("trash schema");

        // Faulted sweep: open must succeed, trash stays on disk, but
        // discovery must not list it as a table.
        arm_drop_trash_delete_fault(&root);
        let db = Database::open(&root).expect("open with faulted trash sweep");
        assert!(trash.exists(), "faulted sweep leaves trash in place");
        let names = db.tables().expect("tables");
        assert_eq!(names, vec!["t".to_string()], "trash never discovered");

        // Unfaulted sweep at the next open removes it; `t` intact.
        drop(db);
        let db = Database::open(&root).expect("reopen sweeps trash");
        assert!(!trash.exists(), "startup sweep removes deferred trash");
        let table = db.table("t").expect("live table survives");
        assert_eq!(
            table
                .row_count(Date::new(2026, 12, 11).expect("date"))
                .expect("rows"),
            1
        );
        assert_eq!(db.tables().expect("tables"), vec!["t".to_string()]);
    }

    /// Issue #248: trash whose first deletion fails (files in use)
    /// is reaped by the background reaper once the fault clears,
    /// without a CREATE, another DROP, or a restart.
    #[test]
    fn drop_trash_reaped_in_background_after_deferred_delete() {
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        seed_db(&root);
        let date_dir = root.join("2026.12.11");
        let trash = date_dir.join(format!("{}t-998-1", DROP_TRASH_PREFIX));
        fs::create_dir_all(&trash).expect("trash dir");
        fs::write(trash.join(".schema"), b"ts:timestamp\npx:float\n").expect("trash schema");

        // First deletion attempt fails (one-shot fault); the retry
        // must happen on the background reaper's own clock.
        arm_drop_trash_delete_fault(&root);
        let remaining = try_remove_drop_trash(std::slice::from_ref(&trash));
        assert_eq!(remaining.len(), 1, "faulted first deletion is deferred");
        assert!(trash.exists());

        let deadline = Instant::now() + Duration::from_secs(30);
        while trash.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(100));
        }
        assert!(
            !trash.exists(),
            "background reaper removed deferred trash without CREATE/restart"
        );
    }

    /// Round 2 (#248 review F4): the background reaper stops (and is
    /// joined) when the owning Database drops — a locked trash dir
    /// that could not be deleted while the engine lived must NOT be
    /// deleted by a detached reaper after the drop, before unlock.
    #[test]
    fn drop_trash_reaper_stops_when_database_dropped() {
        use std::os::unix::fs::PermissionsExt;
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        seed_db(&root);
        let db = Database::open(&root).expect("open");
        let date_dir = root.join("2026.12.11");
        let trash_ok = date_dir.join(format!("{}t-997-1", DROP_TRASH_PREFIX));
        let trash_locked = date_dir.join(format!("{}t-996-1", DROP_TRASH_PREFIX));
        for (path, locked) in [(&trash_ok, false), (&trash_locked, true)] {
            fs::create_dir_all(path).expect("trash dir");
            fs::write(path.join(".schema"), b"ts:timestamp\npx:float\n").expect("schema");
            fs::write(path.join("px"), b"0123456789").expect("data");
            if locked {
                let sub = path.join("locked");
                fs::create_dir_all(&sub).unwrap();
                fs::write(sub.join("px"), b"0123456789").unwrap();
                fs::set_permissions(&sub, fs::Permissions::from_mode(0o500)).unwrap();
            }
        }
        // First deletion attempt fails (one-shot fault on trash_ok);
        // the reaper must then remove trash_ok but keep failing on
        // the permission-locked dir.
        arm_drop_trash_delete_fault(&root);
        let remaining = try_remove_drop_trash(&[trash_ok.clone(), trash_locked.clone()]);
        assert_eq!(remaining.len(), 2, "both deferred on first attempt");
        let deadline = Instant::now() + Duration::from_secs(8);
        while trash_ok.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(100));
        }
        assert!(!trash_ok.exists(), "reaper alive: unlocked trash removed");
        assert!(trash_locked.exists(), "locked trash still pending");

        drop(db);
        // Unlock only AFTER the drop: a joined reaper cannot act now.
        let sub = trash_locked.join("locked");
        let _ = fs::set_permissions(&sub, fs::Permissions::from_mode(0o700));
        std::thread::sleep(Duration::from_secs(5));
        let survived = trash_locked.exists();
        let _ = fs::set_permissions(&sub, fs::Permissions::from_mode(0o500));
        assert!(
            survived,
            "reaper kept deleting after Database drop (shutdown check)"
        );
    }

    /// Round 2 (#248 review F5): while a snapshot holds the snapshot
    /// gate (write), the reaper's sweep must wait; once released it
    /// reaps normally.
    #[test]
    fn drop_trash_reaper_waits_for_snapshot_gate() {
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        seed_db(&root);
        let state = crate::repl::state::ReplState::new(
            root.clone(),
            crate::repl::state::ReplConfig {
                node_id: "reaper-gate-test".to_string(),
                initial_role: Some(crate::repl::state::Role::Leader),
                ..Default::default()
            },
        )
        .expect("repl state");
        crate::bg_seal::register_repl_state(root.clone(), &state);
        let _db = Database::open(&root).expect("open");
        let trash = root
            .join("2026.12.11")
            .join(format!("{}t-995-1", DROP_TRASH_PREFIX));
        fs::create_dir_all(&trash).expect("trash dir");
        fs::write(trash.join(".schema"), b"ts:timestamp\npx:float\n").expect("schema");

        arm_drop_trash_delete_fault(&root);
        let remaining = try_remove_drop_trash(std::slice::from_ref(&trash));
        assert_eq!(remaining.len(), 1, "first deletion deferred (fault)");

        let gate = state.snapshot_gate_write();
        std::thread::sleep(Duration::from_secs(4));
        assert!(
            trash.exists(),
            "reaper sweep must wait behind snapshot_gate_write"
        );
        drop(gate);
        let deadline = Instant::now() + Duration::from_secs(10);
        while trash.exists() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(100));
        }
        assert!(!trash.exists(), "reaper reaps once the gate releases");
    }

    /// Issue #263: several tests arm the drop-trash deletion fault for
    /// their own root and run in parallel threads of one test binary.
    /// Arming a second root must not discard the first root's armed
    /// fault: each root's fault fires once, independently, in any
    /// order, and an unarmed root never fires.
    #[test]
    fn drop_trash_delete_faults_are_independent_per_root() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root_a = dir.path().join("db-a");
        let root_b = dir.path().join("db-b");
        let root_c = dir.path().join("db-c");
        let trash_a = root_a.join("2026.12.11").join(".drop-trash-a");
        let trash_b = root_b.join("2026.12.11").join(".drop-trash-b");
        let trash_c = root_c.join("2026.12.11").join(".drop-trash-c");
        arm_drop_trash_delete_fault(&root_a);
        arm_drop_trash_delete_fault(&root_b);
        assert!(
            consume_drop_trash_delete_fault(&trash_a),
            "first armed root still fires after a second root arms"
        );
        assert!(
            !consume_drop_trash_delete_fault(&trash_a),
            "fault under root a is one-shot"
        );
        assert!(
            consume_drop_trash_delete_fault(&trash_b),
            "second armed root fires independently"
        );
        assert!(
            !consume_drop_trash_delete_fault(&trash_b),
            "fault under root b is one-shot"
        );
        assert!(
            !consume_drop_trash_delete_fault(&trash_c),
            "unarmed root never fires"
        );
    }

    /// Issue #269: a reopen landing *inside* the release window
    /// (lock fd closed, registry entry not yet removed — the hook
    /// fires exactly there, under the registry mutex) must come up
    /// a writer, never read-only. The hook spawns the reopen on
    /// another thread and pauses the release until that reopen has
    /// attempted (N=1 deterministic case; the loop test below covers
    /// N>=1000 unpaused races). On the pre-fix order (entry removed,
    /// fd still open) the spawned reopen completes read-only inside
    /// the hook and this test fails.
    #[test]
    fn rootlock_reopen_inside_release_window_is_writer() {
        use std::time::{Duration, Instant};

        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        fs::create_dir_all(&root).expect("root dir");
        let (guard, read_only) = acquire_root_lock(&root, false).expect("acquire");
        assert!(
            guard.is_exclusive() && !read_only,
            "first acquire is writer"
        );

        let attempting = Arc::new(AtomicBool::new(false));
        let done = Arc::new(AtomicBool::new(false));
        let release = Arc::new(AtomicBool::new(false));
        let result: Arc<Mutex<Option<bool>>> = Arc::new(Mutex::new(None));
        let handle_slot: Arc<Mutex<Option<std::thread::JoinHandle<()>>>> =
            Arc::new(Mutex::new(None));

        let hook: RootLockReleaseHook = {
            let attempting = Arc::clone(&attempting);
            let done = Arc::clone(&done);
            let release = Arc::clone(&release);
            let result = Arc::clone(&result);
            let handle_slot = Arc::clone(&handle_slot);
            let hook_root = root.clone();
            Arc::new(move || {
                let reopen_root = hook_root.clone();
                let reopen = {
                    let attempting = Arc::clone(&attempting);
                    let done = Arc::clone(&done);
                    let release = Arc::clone(&release);
                    let result = Arc::clone(&result);
                    move || {
                        attempting.store(true, Ordering::SeqCst);
                        let outcome = match acquire_root_lock(&reopen_root, false) {
                            Ok((guard, read_only)) => {
                                let writer = guard.is_exclusive() && !read_only;
                                done.store(true, Ordering::SeqCst);
                                // Hold the reopened guard until the
                                // hook is disarmed, so its drop does
                                // not re-enter the hook.
                                while !release.load(Ordering::SeqCst) {
                                    std::thread::sleep(Duration::from_millis(1));
                                }
                                writer
                            }
                            Err(_) => {
                                done.store(true, Ordering::SeqCst);
                                false
                            }
                        };
                        *crate::lock(&result) = Some(outcome);
                    }
                };
                *crate::lock(&handle_slot) = Some(std::thread::spawn(reopen));
                let deadline = Instant::now() + Duration::from_secs(5);
                while !attempting.load(Ordering::SeqCst) && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(1));
                }
                // On the fixed order the reopen blocks on the
                // registry mutex (held by this release) until the
                // hook returns, so `done` stays false and the poll
                // times out; on the pre-fix order it completes
                // read-only right here. Either way the release then
                // completes and the reopen's outcome is judged below.
                let deadline = Instant::now() + Duration::from_secs(1);
                while !done.load(Ordering::SeqCst) && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(1));
                }
            })
        };
        arm_rootlock_release_hook(&root, hook);
        drop(guard);
        clear_rootlock_release_hook(&root);
        release.store(true, Ordering::SeqCst);
        if let Some(handle) = crate::lock(&handle_slot).take() {
            handle.join().expect("reopen thread");
        }
        assert_eq!(
            *crate::lock(&result),
            Some(true),
            "reopen landing in the release window must be a writer (N=1)"
        );
    }

    /// Issue #269 loop form: two threads racing close+reopen of the
    /// same root, N=1000 iterations each. Every acquire must be an
    /// exclusive writer — none may degrade to read-only because it
    /// landed between another thread's registry removal and fd
    /// close.
    #[test]
    fn rootlock_close_reopen_loop_two_threads_never_read_only() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        fs::create_dir_all(&root).expect("root dir");
        const N: usize = 1000;
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let worker = {
            let barrier = Arc::clone(&barrier);
            let root = root.clone();
            std::thread::spawn(move || {
                barrier.wait();
                for i in 0..N {
                    let (guard, read_only) = acquire_root_lock(&root, false).expect("acquire");
                    assert!(
                        guard.is_exclusive() && !read_only,
                        "iteration {i} came up read-only"
                    );
                    drop(guard);
                }
            })
        };
        barrier.wait();
        for i in 0..N {
            let (guard, read_only) = acquire_root_lock(&root, false).expect("acquire");
            assert!(
                guard.is_exclusive() && !read_only,
                "iteration {i} came up read-only"
            );
            drop(guard);
        }
        worker.join().expect("worker thread");
    }

    /// Issue #269 shared-writer and panic paths: with count > 1 the
    /// fd must stay open and later acquires keep sharing the same
    /// state; only the last drop closes it. A panicking release
    /// hook (the only user code running inside the release window)
    /// must not strand the entry: close+remove still complete and
    /// the next acquire is a fresh writer.
    #[test]
    fn rootlock_shared_writer_survives_one_drop_and_panicking_hook() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        fs::create_dir_all(&root).expect("root dir");
        let (g1, _) = acquire_root_lock(&root, false).expect("acquire 1");
        let (g2, _) = acquire_root_lock(&root, false).expect("acquire 2 shares");
        let shared = g1.state.clone().expect("writer state");
        assert!(
            Arc::ptr_eq(&shared, g2.state.as_ref().expect("writer state")),
            "second acquire shares the same lock state"
        );
        drop(g1);
        assert!(shared.file_is_open(), "fd stays open while a guard remains");
        let (g3, read_only) = acquire_root_lock(&root, false).expect("acquire 3 shares");
        assert!(!read_only && g3.is_exclusive(), "third acquire is writer");
        assert!(
            Arc::ptr_eq(&shared, g3.state.as_ref().expect("writer state")),
            "third acquire still shares after one drop"
        );
        drop(g2);
        assert!(shared.file_is_open(), "fd open until the LAST guard drops");

        arm_rootlock_release_hook(&root, Arc::new(|| panic!("injected release-hook panic")));
        drop(g3);
        clear_rootlock_release_hook(&root);
        assert!(
            !shared.file_is_open(),
            "last drop closed the fd despite the panicking hook"
        );
        assert!(
            crate::lock(root_lock_registry())
                .get(&root_lock_key(&root))
                .is_none(),
            "last drop removed the registry entry despite the panicking hook"
        );
        let (g4, read_only) = acquire_root_lock(&root, false).expect("reacquire");
        assert!(
            g4.is_exclusive() && !read_only,
            "reacquire is a fresh writer"
        );
        drop(g4);
    }

    /// #514 round 4: unsupported-filesystem classification. EBADF
    /// (9, the NFS directory-flock answer), EINVAL (22), ENOSYS
    /// (38), ENOLCK (46) and EOPNOTSUPP (95) mean "cannot flock
    /// directories here"; contention (11) and permission (13) do
    /// not (they are refusal/skip paths, never the fallback).
    #[cfg(unix)]
    #[test]
    fn dir_lock_error_classification() {
        for errno in [9, 22, 38, 46, 95] {
            let e = std::io::Error::from_raw_os_error(errno);
            assert!(
                dir_lock_error_is_unsupported(&e),
                "errno {errno} must classify as unsupported"
            );
        }
        for errno in [11, 13, 2, 5] {
            let e = std::io::Error::from_raw_os_error(errno);
            assert!(
                !dir_lock_error_is_unsupported(&e),
                "errno {errno} must NOT classify as unsupported"
            );
        }
    }

    /// #514 round 4 fallback: with directory locking simulated
    /// unsupported, an acquire still becomes the exclusive writer
    /// via the `.lock` file, carries the unsupported flag (the
    /// acquire logs the nesting-not-detected warning), holds no
    /// directory fd - and a nested acquire is NOT refused (the
    /// documented fallback limitation). Without the simulation
    /// the same nested acquire refuses.
    #[cfg(unix)]
    #[test]
    fn dir_lock_unsupported_fallback_keeps_lock_file_exclusivity() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let nested = root.join("nested");
        fs::create_dir_all(&nested).expect("nested dir");
        arm_dir_lock_unsupported_for(&root);
        arm_dir_lock_unsupported_for(&nested);
        let (guard, read_only) = acquire_root_lock(&root, false).expect("fallback acquire");
        assert!(guard.is_exclusive() && !read_only, "fallback is a writer");
        assert!(
            guard.dir_lock_unsupported(),
            "fallback carries the unsupported flag"
        );
        let state = guard.state.clone().expect("writer state");
        assert!(!state.dir_file_is_open(), "no directory fd under fallback");
        // `.lock` file exclusivity: a fresh fd cannot take it.
        let probe = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(root.join(".lock"))
            .expect("open .lock probe");
        assert!(
            probe.try_lock().is_err(),
            ".lock file still exclusive under fallback"
        );
        // Nesting undetected under fallback.
        let (nested_guard, _) =
            acquire_root_lock(&nested, false).expect("nested allowed under fallback");
        drop(nested_guard);
        drop(guard);
        disarm_dir_lock_unsupported_for(&root);
        disarm_dir_lock_unsupported_for(&nested);
        // Real directory locks again: nested now refuses.
        let (outer, _) = acquire_root_lock(&root, false).expect("real acquire");
        assert!(
            outer.state.as_ref().expect("state").dir_file_is_open(),
            "directory fd held on a flock-capable filesystem"
        );
        assert!(
            acquire_root_lock(&nested, false).is_err(),
            "nested acquire refused with real directory locks"
        );
        drop(outer);
    }
}
