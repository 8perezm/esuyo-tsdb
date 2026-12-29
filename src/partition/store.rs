use super::*;

/// Name of the generation marker file inside a partition directory
/// (Phase 7a clustered partitions): contains the name of the live
/// column-file generation directory (e.g. `gen-000001`).
pub const CURRENT_FILE: &str = "CURRENT";

/// Generation directory name for generation `n` inside a partition.
pub fn generation_name(n: u64) -> String {
    format!("gen-{n:06}")
}

/// Resolve the directory actually holding a partition's column files.
///
/// Legacy partitions (no `CURRENT`) keep column files directly in the
/// partition root (generation 0). Cluster sealing writes a complete
/// new generation directory and atomically flips `CURRENT`
/// (temp + fsync + rename) to point at it; readers resolving before
/// the flip keep reading the old generation, after it the new one.
/// A missing/unparseable `CURRENT` resolves to the root, preserving
/// pre-Phase 7a behaviour byte-for-byte.
pub fn resolve_storage_dir(partition_root: &Path) -> PathBuf {
    let current = partition_root.join(CURRENT_FILE);
    if let Ok(text) = fs::read_to_string(&current) {
        let name = text.trim();
        if is_generation_name(name) {
            return partition_root.join(name);
        }
    }
    partition_root.to_path_buf()
}

/// Whether `name` looks like a sealed-generation directory name.
pub fn is_generation_name(name: &str) -> bool {
    name.strip_prefix("gen-")
        .is_some_and(|digits| !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
}

/// fsync a directory best-effort (checkpoint durability of renames /
/// CURRENT flips / staging creation; unsupported on some platforms,
/// where the rename is still atomic).
// Commit points now use strict `sync_dir`; this remains for the
// non-Unix fallback inside it (and any advisory caller).
#[allow(dead_code)]
pub(crate) fn sync_dir_best_effort(dir: &Path) {
    if let Ok(f) = File::open(dir) {
        let _ = f.sync_all();
    }
}

/// Arm/disarm the directory-sync fault on the calling thread: strict
/// [`sync_dir`] calls on this thread then fail with an injected I/O
/// error, simulating a failing device at exactly a commit point.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_sync_dir_fault(on: bool) {
    SYNC_DIR_FAULT.with(|c| c.set(on));
}

/// Arm/disarm a directory-sync fault for every strict [`sync_dir`]
/// under `root` (the root itself included), on ANY thread (#483/#484
/// round 3): the held-certification retry runs on a detached thread
/// that a thread-local fault never reaches, and parallel tests use
/// distinct roots, so prefix matching keeps them isolated.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_sync_dir_fault_for_root(root: &Path, on: bool) {
    let mut roots = SYNC_DIR_FAULT_ROOTS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if on {
        if !roots.iter().any(|r| r == root) {
            roots.push(root.to_path_buf());
        }
    } else {
        roots.retain(|r| r != root);
    }
}

#[cfg(any(test, feature = "fault-inject"))]
fn sync_dir_fault_rooted(dir: &Path) -> bool {
    let roots = SYNC_DIR_FAULT_ROOTS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    roots
        .iter()
        .any(|r| dir == r.as_path() || dir.starts_with(r))
}

/// Arm a directory-sync fault that fails ONLY the `call`-th (0-based)
/// strict [`sync_dir`] call on this thread from now, so a test can
/// inject a failure at one chosen sync step of a multi-sync creation
/// sequence (issue #430 table tests). Arming resets the call counter.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn arm_sync_dir_fault_on_call(call: u64) {
    SYNC_DIR_CALLS.with(|c| c.set(0));
    SYNC_DIR_FAIL_AT.with(|c| c.set(Some(call)));
}

/// Disarm every directory-sync fault armed on this thread (the
/// fail-all fault and any on-call fault).
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn disarm_sync_dir_faults() {
    SYNC_DIR_FAULT.with(|c| c.set(false));
    SYNC_DIR_FAIL_AT.with(|c| c.set(None));
    SYNC_DIR_CALLS.with(|c| c.set(0));
}

/// Arm/disarm the staging-file sync fault on the calling thread
/// (used by `publish_new_partition` tests).
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_staging_sync_fault(on: bool) {
    STAGING_SYNC_FAULT.with(|c| c.set(on));
}

/// Run `hook` once on the calling thread, after the next replicated
/// DELETE/UPDATE has finished its #382 pre-lock sync and before it
/// logs or applies anything.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_post_presync_hook(hook: impl FnOnce() + 'static) {
    POST_PRESYNC_HOOK.with(|h| *h.borrow_mut() = Some(Box::new(hook)));
}

#[cfg(any(test, feature = "fault-inject"))]
pub(crate) fn run_post_presync_hook() {
    if let Some(hook) = POST_PRESYNC_HOOK.with(|h| h.borrow_mut().take()) {
        hook();
    }
}

/// Arm/disarm a sleep at the entry of every live-column sync on the
/// calling thread (`sync_live_partition` and the #382 pre-sync twin):
/// simulates a slow device at exactly that commit point so tests can
/// measure who else stalls behind it (fix-stall-382 exit test).
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_sync_live_delay_ms(ms: u64) {
    SYNC_LIVE_DELAY_MS.with(|c| c.set(ms));
}

#[cfg(any(test, feature = "fault-inject"))]
pub(super) fn sync_live_delay_hook() {
    let ms = SYNC_LIVE_DELAY_MS.with(|c| c.get());
    if ms > 0 {
        std::thread::sleep(std::time::Duration::from_millis(ms));
    }
}

/// Make every live-column fsync and strict directory sync on the
/// calling thread (and on the fan-out threads it starts) take at
/// least `ms` longer: a saturated device, where each journal commit
/// is slow but concurrent ones share it (#382).
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_slow_fsync_ms(ms: u64) {
    SLOW_FSYNC_MS.with(|c| c.set(ms));
}

#[cfg(any(test, feature = "fault-inject"))]
pub(crate) fn slow_fsync_hook() {
    let ms = SLOW_FSYNC_MS.with(|c| c.get());
    let recording = SYNC_INTERVAL_RECORDING.with(|c| c.get());
    if ms == 0 && !recording {
        return;
    }
    let started = std::time::Instant::now();
    if ms > 0 {
        std::thread::sleep(std::time::Duration::from_millis(ms));
    }
    if recording {
        SYNC_INTERVALS.with(|v| v.borrow_mut().push((started, std::time::Instant::now())));
    }
}

/// Arm/disarm sync-entry interval recording on the calling thread
/// (#564): while armed, every `slow_fsync_hook` entry records its
/// [start, end] window. Tests assert these windows OVERLAP (event
/// evidence that syncs ran side by side) instead of asserting a
/// wall-clock bound that a loaded host cannot meet. Carried onto
/// fan-out threads through [`SyncFaults`], like the slow-fsync hook.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_sync_interval_recording(on: bool) {
    SYNC_INTERVAL_RECORDING.with(|c| c.set(on));
}

#[cfg(any(test, feature = "fault-inject"))]
pub(super) fn sync_interval_recording() -> bool {
    SYNC_INTERVAL_RECORDING.with(|c| c.get())
}

/// Drain the calling thread's recorded sync-entry intervals.
#[cfg(any(test, feature = "fault-inject"))]
pub fn take_sync_intervals() -> Vec<(std::time::Instant, std::time::Instant)> {
    SYNC_INTERVALS.with(|v| std::mem::take(&mut *v.borrow_mut()))
}

/// Append intervals recorded on fan-out workers to the calling
/// thread's log (the fan-out merge step; cf. synced-file recording).
#[cfg(any(test, feature = "fault-inject"))]
pub fn record_sync_intervals(intervals: Vec<(std::time::Instant, std::time::Instant)>) {
    if !intervals.is_empty() {
        SYNC_INTERVALS.with(|v| v.borrow_mut().extend(intervals));
    }
}

/// Maximum number of recorded sync-entry windows alive at one
/// instant (sweep line; an end at the same instant as a start does
/// not overlap it). Serial syncs give 1; side-by-side syncs give
/// the fan-out width actually achieved, independent of how long
/// the host took overall.
#[cfg(any(test, feature = "fault-inject"))]
pub fn max_concurrent_sync_intervals(
    intervals: &[(std::time::Instant, std::time::Instant)],
) -> usize {
    let mut events: Vec<(std::time::Instant, i64)> = Vec::with_capacity(intervals.len() * 2);
    for &(start, end) in intervals {
        events.push((start, 1));
        events.push((end, -1));
    }
    // Ends (-1) before starts (+1) at the same instant.
    events.sort_by_key(|&(t, d)| (t, d));
    let (mut cur, mut max) = (0i64, 0usize);
    for &(_, d) in &events {
        cur += d;
        max = max.max(cur as usize);
    }
    max
}

/// Arm/disarm a failure of every partition-writer file fsync
/// (`Table::flush`'s per-writer syncs, via `sync_writer_file`) on
/// the calling thread — simulates a failing device (ENOSPC/EIO) at
/// exactly the cached-writer sync step of a flush, so a test can
/// prove a retrying flush still reaches every dirty-evicted
/// partition (#382 round 13). Carried onto fan-out threads through
/// [`SyncFaults`], like the slow-fsync hook.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_writer_sync_fault(on: bool) {
    WRITER_SYNC_FAULT.with(|c| c.set(on));
}

/// The writer-sync fault check run before each injected writer
/// fsync: fails with a distinctive I/O error while armed.
#[cfg(any(test, feature = "fault-inject"))]
pub(crate) fn writer_sync_fault_hook() -> Result<()> {
    if WRITER_SYNC_FAULT.with(|c| c.get()) {
        return Err(Error::Io(std::io::Error::new(
            std::io::ErrorKind::StorageFull,
            "injected writer sync failure (#382 round 13)",
        )));
    }
    Ok(())
}

/// The calling thread's sync fault injection, carried onto fan-out
/// threads so an armed fault still fires there.
#[cfg(any(test, feature = "fault-inject"))]
pub(super) struct SyncFaults {
    dir_fault: bool,
    staging_fault: bool,
    dir_fail_at: Option<u64>,
    dir_calls: u64,
    deferred_fault: bool,
    live_delay_ms: u64,
    slow_fsync_ms: u64,
    writer_sync_fault: bool,
    recording: bool,
    interval_recording: bool,
}

#[cfg(any(test, feature = "fault-inject"))]
impl SyncFaults {
    pub(super) fn capture() -> Self {
        SyncFaults {
            dir_fault: SYNC_DIR_FAULT.with(|c| c.get()),
            staging_fault: STAGING_SYNC_FAULT.with(|c| c.get()),
            dir_fail_at: SYNC_DIR_FAIL_AT.with(|c| c.get()),
            dir_calls: SYNC_DIR_CALLS.with(|c| c.get()),
            deferred_fault: DEFERRED_SYNC_FAULT.with(|c| c.get()),
            live_delay_ms: SYNC_LIVE_DELAY_MS.with(|c| c.get()),
            slow_fsync_ms: SLOW_FSYNC_MS.with(|c| c.get()),
            writer_sync_fault: WRITER_SYNC_FAULT.with(|c| c.get()),
            recording: crate::table::sync_recording(),
            interval_recording: sync_interval_recording(),
        }
    }

    pub(super) fn install(&self) {
        SYNC_DIR_FAULT.with(|c| c.set(self.dir_fault));
        STAGING_SYNC_FAULT.with(|c| c.set(self.staging_fault));
        SYNC_DIR_FAIL_AT.with(|c| c.set(self.dir_fail_at));
        SYNC_DIR_CALLS.with(|c| c.set(self.dir_calls));
        DEFERRED_SYNC_FAULT.with(|c| c.set(self.deferred_fault));
        SYNC_LIVE_DELAY_MS.with(|c| c.set(self.live_delay_ms));
        SLOW_FSYNC_MS.with(|c| c.set(self.slow_fsync_ms));
        WRITER_SYNC_FAULT.with(|c| c.set(self.writer_sync_fault));
        crate::table::set_sync_recording(self.recording);
        set_sync_interval_recording(self.interval_recording);
    }
}

/// Arm/disarm a failure of ONLY the deferred live-partition sync
/// (`sync_live_partition`, the standalone COPY commit completion)
/// on the calling thread — simulates EIO at exactly that commit
/// point without tripping earlier strict dir syncs in the same
/// commit (F2 regression test).
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_deferred_sync_fault(on: bool) {
    DEFERRED_SYNC_FAULT.with(|c| c.set(on));
}

/// Sync a directory, propagating failure. This is the durability
/// commit-point variant of [`sync_dir_best_effort`]: callers that
/// ack data as durable after a rename/creation must use this so a
/// failed dir fsync fails the operation instead of silently
/// leaving the directory entry unjournaled. On non-Unix targets
/// directory sync is unsupported and this degrades to best-effort
/// (v1 is Linux-only; see `azure-pipelines.yml`).
pub(crate) fn sync_dir(dir: &Path) -> Result<()> {
    #[cfg(any(test, feature = "fault-inject"))]
    {
        let fail_at = SYNC_DIR_FAIL_AT.with(|c| c.get());
        let on_call = match fail_at {
            Some(_) => {
                let idx = SYNC_DIR_CALLS.with(|c| c.get());
                SYNC_DIR_CALLS.with(|c| c.set(idx + 1));
                fail_at == Some(idx)
            }
            None => false,
        };
        if SYNC_DIR_FAULT.with(|c| c.get()) || on_call || sync_dir_fault_rooted(dir) {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                "injected directory sync failure",
            )));
        }
        slow_fsync_hook();
    }
    #[cfg(unix)]
    {
        let f = File::open(dir)?;
        f.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        sync_dir_best_effort(dir);
    }
    crate::table::record_synced_file(dir);
    Ok(())
}

/// Fsync every file in `paths` (opened read-only, mirroring the
/// sequential checkpoint loops this replaces), in parallel across
/// a bounded worker pool (#495): the fsyncs are independent, and
/// under disk saturation sequential fsyncs pay one journal-commit
/// wait EACH — hundreds of them stretched a recovery boot past
/// 300 s (issue #495 probe: 833 sequential fsyncs) — while parallel
/// callers coalesce into shared journal transactions. Every file
/// is attempted even after an error (strictly stronger than the
/// sequential loops, which stopped at the first failure); the
/// first non-`NotFound` error is returned after all attempts, so
/// callers certify/publish nothing on failure exactly as before.
/// `NotFound` paths are skipped (concurrent GC/republish removing
/// a file mid-checkpoint, as before). Returns the number of
/// successful syncs.
pub(crate) fn sync_files_parallel(paths: &[PathBuf]) -> Result<u64> {
    use std::io::ErrorKind;
    if paths.is_empty() {
        return Ok(0);
    }
    fn sync_chunk(paths: &[PathBuf]) -> (u64, Option<crate::error::Error>) {
        let mut count = 0u64;
        let mut first_err: Option<crate::error::Error> = None;
        for path in paths {
            match std::fs::OpenOptions::new().read(true).open(path) {
                Ok(f) => match f.sync_all() {
                    Ok(()) => count += 1,
                    Err(e) => {
                        if first_err.is_none() {
                            first_err = Some(crate::error::Error::Io(e));
                        }
                    }
                },
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => {
                    if first_err.is_none() {
                        first_err = Some(crate::error::Error::Io(e));
                    }
                }
            }
        }
        (count, first_err)
    }
    const WORKERS: usize = 8;
    if paths.len() <= WORKERS {
        let (count, err) = sync_chunk(paths);
        return match err {
            Some(e) => Err(e),
            None => Ok(count),
        };
    }
    let chunk_len = paths.len().div_ceil(WORKERS);
    let mut total = 0u64;
    let mut first_err: Option<crate::error::Error> = None;
    std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for part in paths.chunks(chunk_len) {
            // A spawn failure runs the chunk inline rather than
            // panicking the checkpoint: correctness first.
            match std::thread::Builder::new().spawn_scoped(scope, move || sync_chunk(part)) {
                Ok(h) => handles.push(h),
                Err(_) => {
                    let (c, e) = sync_chunk(part);
                    total += c;
                    if first_err.is_none() {
                        first_err = e;
                    }
                }
            }
        }
        for h in handles {
            match h.join() {
                Ok((c, e)) => {
                    total += c;
                    if first_err.is_none() {
                        first_err = e;
                    }
                }
                // A panicked sync worker must fail the checkpoint,
                // never certify past files whose syncs were lost.
                Err(_) => {
                    if first_err.is_none() {
                        first_err = Some(crate::error::Error::Io(std::io::Error::other(
                            "parallel file sync worker panicked",
                        )));
                    }
                }
            }
        }
    });
    match first_err {
        Some(e) => Err(e),
        None => Ok(total),
    }
}

/// Directory/file entries created by this process whose parent
/// sync has not (yet) succeeded (issue #426): a failed parent sync
/// must not be forgotten just because the created directory now
/// exists. `create_dir_all_synced` (and the few other
/// create-then-sync sites) consult this registry: an existing but
/// registered-unproven component still gets its parent synced on
/// the next attempt, and registration is cleared only by a
/// successful sync. A crash clears the registry with the process;
/// leftovers from a crashed process are empty-or-rebuilt by the
/// callers' normal recovery (and `sync_tree_dirs`/checkpoint
/// sweeps), never acked against without the syncs above.
static UNPROVEN_ENTRIES: OnceLock<Mutex<std::collections::HashSet<PathBuf>>> = OnceLock::new();

fn unproven_entries() -> &'static Mutex<std::collections::HashSet<PathBuf>> {
    UNPROVEN_ENTRIES.get_or_init(|| Mutex::new(std::collections::HashSet::new()))
}

/// Record that `path`'s entry in its parent is not yet proven
/// durable (its creation sync failed). Later create-then-sync
/// attempts for `path` must re-attempt the parent sync.
pub(crate) fn mark_entry_unproven(path: &Path) {
    crate::lock(unproven_entries()).insert(path.to_path_buf());
}

/// Whether `path` was left unproven by a failed creation sync in
/// this process (see [`mark_entry_unproven`]).
pub(crate) fn entry_unproven(path: &Path) -> bool {
    crate::lock(unproven_entries()).contains(path)
}

/// Clear the unproven mark for `path` after its parent was synced.
pub(crate) fn clear_entry_unproven(path: &Path) {
    crate::lock(unproven_entries()).remove(path);
}

/// Best-effort rollback of directory components whose creation
/// sync failed (issue #426): remove them deepest-first with
/// `remove_dir` (never `remove_dir_all`), so a component another
/// writer is now using — it holds files, or wins the removal
/// race — is left untouched and the error is ignored. The
/// remaining components stay registered unproven, so a retry
/// re-attempts their parent syncs instead of trusting `exists()`.
/// An empty component that a concurrent writer has only just
/// created (no files yet) can be removed under it; that writer's
/// next file creation then fails loudly (ENOENT) and its retry
/// recreates the chain — no ack is issued against a missing dir.
fn rollback_unproven(comps_deepest_first: &[PathBuf]) {
    for comp in comps_deepest_first {
        let _ = fs::remove_dir(comp);
    }
}

/// Prove one created entry durable by syncing `dirs` in order as
/// ONE unit (issues #426/#430): `entry` is registered unproven
/// BEFORE the first sync and cleared only after the LAST sync
/// succeeds, so a failure at ANY step — not just the last one —
/// leaves it registered for the next attempt to re-sync. On failure
/// `rollback` runs best-effort (callers remove the just-created
/// entry empty-only where safe) and the error propagates; the mark
/// stays even if rollback cannot remove the entry. Callers build
/// `dirs` only when the entry was just created or is already
/// registered unproven; an empty `dirs` is a no-op (entry already
/// proven). This replaces per-site mark/rollback/clear sequences,
/// whose error branches historically missed early sync steps
/// (e.g. `Wal::open`'s inner sync, #430).
pub(crate) fn prove_entry_unit<F: FnOnce()>(
    entry: &Path,
    dirs: &[PathBuf],
    rollback: F,
) -> Result<()> {
    if dirs.is_empty() {
        return Ok(());
    }
    mark_entry_unproven(entry);
    for dir in dirs {
        if let Err(e) = sync_dir(dir) {
            rollback();
            return Err(e);
        }
    }
    clear_entry_unproven(entry);
    Ok(())
}

/// `create_dir_all` plus a strict sync of the parent directory of
/// every component it created (issue #418), and of every existing
/// component a previous failed attempt in this process left
/// unproven (issue #426): a directory entry is power-loss durable
/// only once its parent is fsynced after the entry was created, so
/// a brand-new partition directory (`<root>/<date>/<table>`, or a
/// staging dir inside it) must journal each newly created entry —
/// the table entry in the date dir, the date entry in the root —
/// before any ack can rely on it. Components that already existed
/// and are not registered unproven cost nothing (no sync), so the
/// INSERT-into-existing-partition path pays no extra fsync.
/// Errors propagate like [`sync_dir`]; on failure the components
/// that were not yet synced are registered unproven and removed
/// best-effort (see [`rollback_unproven`]) so a retry cannot ack
/// rows into an unsynced leftover directory.
pub(crate) fn create_dir_all_synced(path: &Path) -> Result<()> {
    // Deepest-first chain needing a parent sync: components that
    // do not exist yet, plus existing components registered
    // unproven by an earlier failed attempt. The walk stops at
    // the first existing, proven component (entries above it were
    // synced when it was proved) or at an empty parent.
    let mut chain: Vec<PathBuf> = Vec::new();
    let mut cur = Some(path);
    while let Some(p) = cur {
        if p.as_os_str().is_empty() {
            break;
        }
        if p.exists() && !entry_unproven(p) {
            break;
        }
        chain.push(p.to_path_buf());
        cur = p.parent();
    }
    // Register the whole chain unproven BEFORE creating anything
    // (issue #430): a failure at any step below — including a
    // partially-failing `create_dir_all` — then leaves every
    // not-yet-synced component registered, instead of only the
    // suffix a later error branch happens to mark. Each component
    // is cleared individually once its own parent sync succeeds.
    for comp in &chain {
        mark_entry_unproven(comp);
    }
    if let Err(e) = fs::create_dir_all(path) {
        // Partial creation: the chain was registered above, so
        // whatever now exists of it is unproven (its parents were
        // never synced); rollback removes what it can empty-only.
        rollback_unproven(&chain);
        return Err(e.into());
    }
    // Shallowest first: an upper entry is durable before a lower
    // sync is attempted, so a failure leaves the shallowest
    // possible suffix unproven.
    for (idx, comp) in chain.iter().rev().enumerate() {
        let depth_from_deepest = chain.len() - 1 - idx;
        let res = match comp.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => sync_dir(parent),
            _ => Ok(()),
        };
        match res {
            Ok(()) => clear_entry_unproven(comp),
            Err(e) => {
                // This component and every deeper one are unproven.
                for c in &chain[..=depth_from_deepest] {
                    mark_entry_unproven(c);
                }
                rollback_unproven(&chain[..=depth_from_deepest]);
                return Err(e);
            }
        }
    }
    Ok(())
}

/// Fsync every directory in the tree at `root`, deepest first, so
/// every directory entry created while building the tree (offline
/// restore / backup staging) is journaled before the tree is
/// published or reported complete. A missing root is a no-op.
pub(crate) fn sync_tree_dirs(root: &Path) -> Result<()> {
    if !root.is_dir() {
        return Ok(());
    }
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
    visit(root, &mut dirs)?;
    dirs.sort_by_key(|p| std::cmp::Reverse(p.components().count()));
    for d in &dirs {
        sync_dir(d)?;
    }
    Ok(())
}

/// Fsync one staging column file for `publish_new_partition`
/// (fault-injectable in tests).
pub(super) fn staging_sync_all(f: &File) -> Result<()> {
    #[cfg(any(test, feature = "fault-inject"))]
    if STAGING_SYNC_FAULT.with(|c| c.get()) {
        return Err(Error::Io(std::io::Error::new(
            std::io::ErrorKind::StorageFull,
            "injected staging sync failure",
        )));
    }
    #[cfg(not(any(test, feature = "fault-inject")))]
    let _ = f;
    f.sync_all()?;
    Ok(())
}

/// Next unused generation directory name (`gen-%06d`) for a partition
/// root: one past the max of the `CURRENT` target and every existing
/// `gen-*` directory (a renamed-but-unflipped generation from a
/// crashed commit must never be reused as another tx's target).
pub(crate) fn next_generation_name(partition_root: &Path) -> String {
    let mut max = 0u64;
    if let Ok(name) = fs::read_to_string(partition_root.join(CURRENT_FILE)) {
        if let Some(d) = name.trim().strip_prefix("gen-") {
            if let Ok(n) = d.parse::<u64>() {
                max = max.max(n);
            }
        }
    }
    if let Ok(entries) = fs::read_dir(partition_root) {
        for entry in entries.flatten() {
            if let Some(s) = entry.file_name().to_str() {
                if let Some(d) = s.strip_prefix("gen-") {
                    if let Ok(n) = d.parse::<u64>() {
                        max = max.max(n);
                    }
                }
            }
        }
    }
    generation_name(max.saturating_add(1))
}

/// Per-partition writer-serialization guard entry (#264): one
/// reentrant mutex + generation epoch per partition root, shared
/// process-wide across every `Table` handle of that partition (the
/// registry is keyed by the canonical partition path, NOT stored on
/// any `Table`, so an ALTER handle swap cannot bypass it).
///
/// Lock order (innermost last, never inverted):
/// `delete -> commit -> seal_publish -> publish_gate -> writers ->
/// writer_guard`. Every append holds `writers -> writer_guard`
/// across writer open + `write_batch`; every `CURRENT` mutation
/// (`flip_current` / `remove_current` here, to which
/// `cluster::atomic_write_current` now delegates) takes the guard,
/// and publish tails that delete superseded generations hold it
/// across flip + deletion. Publishers whose input snapshot matters
/// (seal, ALTER publish, vacuum publish) take it before reading the
/// live files / merging tails; compression takes it before its
/// publish revalidation. The epoch is bumped under the guard after
/// each successful flip/removal, so a cached writer opened before a
/// switch is detected stale by an atomic load (no per-append
/// `CURRENT` file read) and reopened on the live generation.
pub(crate) struct WriterGuardEntry {
    pub mutex: Arc<parking_lot::ReentrantMutex<()>>,
    pub epoch: std::sync::atomic::AtomicU64,
}

impl std::fmt::Debug for WriterGuardEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WriterGuardEntry")
            .field("epoch", &self.epoch.load(Ordering::SeqCst))
            .finish_non_exhaustive()
    }
}

fn writer_guard_registry() -> &'static std::sync::Mutex<HashMap<PathBuf, Arc<WriterGuardEntry>>> {
    static REGISTRY: OnceLock<std::sync::Mutex<HashMap<PathBuf, Arc<WriterGuardEntry>>>> =
        OnceLock::new();
    REGISTRY.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

/// Registry key for a partition root: canonicalize the longest
/// existing ancestor (so relative/absolute/symlinked spellings of
/// the same partition collide) and append the remaining components
/// lexically.
pub(super) fn writer_guard_key(root: &Path) -> PathBuf {
    let mut existing = root.to_path_buf();
    let mut tail: Vec<PathBuf> = Vec::new();
    while !existing.as_os_str().is_empty() && fs::canonicalize(&existing).is_err() {
        match existing.file_name().map(|n| n.to_os_string()) {
            Some(name) => tail.push(PathBuf::from(name)),
            None => break,
        }
        if !existing.pop() {
            break;
        }
    }
    let mut out = fs::canonicalize(&existing).unwrap_or(existing);
    for seg in tail.iter().rev() {
        out.push(seg);
    }
    out
}

/// The shared guard entry for one partition root (created on first
/// use; entries live for the process lifetime, one per partition
/// ever appended to or flipped).
pub(crate) fn writer_guard_entry(partition_root: &Path) -> Arc<WriterGuardEntry> {
    let key = writer_guard_key(partition_root);
    let registry = writer_guard_registry();
    let mut map = crate::lock(registry);
    map.entry(key)
        .or_insert_with(|| {
            Arc::new(WriterGuardEntry {
                mutex: Arc::new(parking_lot::ReentrantMutex::new(())),
                epoch: std::sync::atomic::AtomicU64::new(0),
            })
        })
        .clone()
}

/// Atomically point `CURRENT` at `generation` (temp file + fsync +
/// rename + dir fsync), mirroring `cluster::atomic_write_current`.
/// Takes the partition writer guard (#264) and bumps its epoch
/// after the rename+fsync succeeds, so no append can be mid-write
/// into the superseded generation across the flip. Reentrant:
/// callers may already hold the guard across flip+delete.
pub(crate) fn flip_current(partition_root: &Path, generation: &str) -> Result<()> {
    flip_current_inner(partition_root, generation, true)
}

/// `flip_current` without the flip-time `.checksums` write, for
/// publishers that stamped the generation's sidecar themselves
/// before the flip (ALTER, #308 — its on-disk `.schema` still
/// describes the basis at flip time, so the disk-reading form
/// would certify the wrong file names).
pub(crate) fn flip_current_no_certify(partition_root: &Path, generation: &str) -> Result<()> {
    flip_current_inner(partition_root, generation, false)
}

fn flip_current_inner(
    partition_root: &Path,
    generation: &str,
    certify_from_disk_schema: bool,
) -> Result<()> {
    use std::io::Write;
    let entry = writer_guard_entry(partition_root);
    let _writer_guard = entry.mutex.lock();
    let tmp = partition_root.join("CURRENT.tmp");
    {
        let mut f = File::create(&tmp)?;
        f.write_all(generation.as_bytes())?;
        f.write_all(b"\n")?;
        f.sync_all()?;
    }
    // F3: certify the generation's bytes in its checksum sidecar
    // before the flip publishes it (best-effort; checkpoints
    // rewrite every sidecar).
    if certify_from_disk_schema {
        write_generation_checksums_best_effort(partition_root, generation);
    }
    fs::rename(&tmp, partition_root.join(CURRENT_FILE))?;
    // F-10: the flip is a commit point — a failed dir fsync must
    // surface instead of leaving CURRENT's durability to chance
    // (power loss reverting the rename would resurrect the old
    // generation under appends acked into the new one).
    sync_dir(partition_root)?;
    entry.epoch.fetch_add(1, Ordering::SeqCst);
    #[cfg(feature = "fault-inject")]
    crate::log_line!(
        "[eno120-flip] flip_current partition {} -> {}",
        partition_root.display(),
        generation
    );
    Ok(())
}

/// Remove `CURRENT` (rollback to the legacy generation-0 layout)
/// under the partition writer guard, bumping its epoch after the
/// removal + dir sync (#264: every `CURRENT` mutation goes through
/// this helper or [`flip_current`], so none is invisible to a
/// concurrent append).
pub(crate) fn remove_current(partition_root: &Path) -> Result<()> {
    let entry = writer_guard_entry(partition_root);
    let _writer_guard = entry.mutex.lock();
    match fs::remove_file(partition_root.join(CURRENT_FILE)) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(Error::from(e)),
    }
    sync_dir(partition_root)?;
    entry.epoch.fetch_add(1, Ordering::SeqCst);
    Ok(())
}

/// Write the `.closed` seal marker durably (F-11): fsync the
/// marker file, then its directory, so a returned Ok means the
/// seal survives power loss. Error propagation is the caller's
/// commit-point contract (`Partition::close`,
/// `Table::close_partition`).
pub(crate) fn write_closed_marker(partition_root: &Path) -> Result<()> {
    let f = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(partition_root.join(".closed"))?;
    f.sync_all()?;
    drop(f);
    sync_dir(partition_root)?;
    Ok(())
}

/// Live generation name for the `.deleted` pointer binding (design
/// §4.2): the basename `CURRENT` names, or `-` ([`LEGACY_GEN_NAME`])
/// for legacy generation 0 (columns in the partition root). A
/// same-node flip guard only — never a cross-node identity (§1.4).
#[allow(dead_code)] // consumed by task 3 recovery seeding
pub(crate) fn live_generation_name(partition_root: &Path) -> String {
    if let Ok(text) = fs::read_to_string(partition_root.join(CURRENT_FILE)) {
        let name = text.trim();
        if is_generation_name(name) {
            return name.to_string();
        }
    }
    LEGACY_GEN_NAME.to_string()
}

/// Layout-descriptor file (design §4.6). Written by the single
/// generation-flip writer (task 5b wires seal/close/vacuum flips);
/// absent on pre-upgrade partitions. Read/validated here as pure
/// plumbing for tasks 3/5/5b.
pub const LAYOUT_FILE: &str = ".layout";

/// Generation name recorded for legacy generation-0 partitions
/// (columns in the partition root) in `.deleted` pointers and
/// [`DeletedState`] gen bindings (design §4.2).
pub const LEGACY_GEN_NAME: &str = "-";

/// Per-partition layout identity (design §4.6): physical row
/// positions in a tombstone bitmap are meaningful only under one
/// descriptor. `epoch` advances per layout event (flip writer only);
/// `body_rows`/`parted_crc`/`body_crc` pin seal timing and the
/// sealed permutation. Descriptor equality is the replication fence
/// check (§8.4.5); the generation name alone never fences cross-node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LayoutDesc {
    /// Per-partition layout-event counter.
    pub epoch: u64,
    /// `.parted` body size (0 = unsealed marker).
    pub body_rows: u64,
    /// CRC-32C over the `.parted` offsets table.
    pub parted_crc: u32,
    /// CRC-32C over the sealed body's content: all column bytes
    /// for the body rows in schema order (see [`body_content_crc`];
    /// the run-based [`body_crc`] survives only as the
    /// compressed-generation derivation fallback). Pins values at
    /// every body position, so any byte-level layout divergence
    /// fences positional operations. (0 for unsealed partitions.)
    pub body_crc: u32,
    /// CRC-32C over the `.compression` manifest + encoded containers
    /// (COMPRESSION design §4.5/§8.4). `0` = raw generation (layout v1).
    /// Non-zero only in layout v2, written by the compress flip writer;
    /// a v2 descriptor whose `codec_crc` disagrees with the live
    /// generation's manifest/containers is a hard error at recovery.
    pub codec_crc: u32,
}

pub(super) fn parse_hex_u32(field: &str, what: &str) -> Result<u32> {
    if field.is_empty() || field.len() > 8 || !field.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(deleted_corrupt(format!(
            "bad {what} field {field:?} (expected up to 8 hex digits)"
        )));
    }
    u32::from_str_radix(field, 16)
        .map_err(|_| deleted_corrupt(format!("bad {what} field {field:?}")))
}

pub(super) fn parse_u64_field(field: &str, what: &str) -> Result<u64> {
    field
        .parse::<u64>()
        .map_err(|_| deleted_corrupt(format!("bad {what} field {field:?}")))
}

impl LayoutDesc {
    /// Canonical `.layout` line (design Appendix B). Layout v2 adds
    /// the trailing `codec_crc` hex field and is emitted exactly when
    /// the descriptor describes a compressed generation
    /// (`codec_crc != 0`); raw generations keep the v1 bytes.
    pub fn to_line(self) -> String {
        if self.codec_crc != 0 {
            format!(
                "v2 {} {} {:08x} {:08x} {:08x}\n",
                self.epoch, self.body_rows, self.parted_crc, self.body_crc, self.codec_crc
            )
        } else {
            format!(
                "v1 {} {} {:08x} {:08x}\n",
                self.epoch, self.body_rows, self.parted_crc, self.body_crc
            )
        }
    }

    /// Parse a `.layout` line (v1, or v2 with `codec_crc`). Malformed
    /// text is [`Error::CorruptColumnFile`] (loud, never a guessed
    /// descriptor).
    pub fn parse_line(text: &str) -> Result<Self> {
        let mut it = text.split_whitespace();
        let version = it.next().unwrap_or_default();
        if version != "v1" && version != "v2" {
            return Err(deleted_corrupt(format!(
                "bad .layout version {version:?} (expected v1 or v2)"
            )));
        }
        let epoch = parse_u64_field(it.next().unwrap_or_default(), "layout_epoch")?;
        let body_rows = parse_u64_field(it.next().unwrap_or_default(), "body_rows")?;
        let parted_crc = parse_hex_u32(it.next().unwrap_or_default(), "parted_crc")?;
        let body_crc = parse_hex_u32(it.next().unwrap_or_default(), "body_crc")?;
        let codec_crc = if version == "v2" {
            parse_hex_u32(it.next().unwrap_or_default(), "codec_crc")?
        } else {
            0
        };
        if it.next().is_some() {
            return Err(deleted_corrupt(
                ".layout line has trailing fields".to_string(),
            ));
        }
        Ok(LayoutDesc {
            epoch,
            body_rows,
            parted_crc,
            body_crc,
            codec_crc,
        })
    }

    /// Read `<partition_root>/.layout`; `Ok(None)` when absent
    /// (pre-upgrade partition — bootstrap derives it, §8.4.7).
    #[allow(dead_code)] // wired by tasks 3/5b descriptor plumbing
    pub fn read_from(partition_root: &Path) -> Result<Option<Self>> {
        let path = partition_root.join(LAYOUT_FILE);
        match fs::read_to_string(&path) {
            Ok(text) => Ok(Some(Self::parse_line(&text)?)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Error::Io(e)),
        }
    }

    /// Atomically write `<partition_root>/.layout` (temp + fsync +
    /// rename + dir fsync), beside the `CURRENT` flip it describes
    /// (§4.6 single-writer rule; the flip paths call this in task 5b).
    #[allow(dead_code)] // wired by task 5b's single flip writer
    pub fn write_atomic(&self, partition_root: &Path) -> Result<()> {
        use std::io::Write;
        let tmp = partition_root.join(".layout.tmp");
        {
            let mut f = File::create(&tmp)?;
            f.write_all(self.to_line().as_bytes())?;
            f.sync_all()?;
        }
        fs::rename(&tmp, partition_root.join(LAYOUT_FILE))?;
        sync_dir_best_effort(partition_root);
        Ok(())
    }
}

// ---------------------------------------------------------------------
// Compression read path (COMPRESSION design §5, invariants R1/I2):
// a generation containing a `.compression` manifest reads through
// decoded column images; a generation without one takes exactly the
// pre-compression raw path (no manifest stat beyond the open-time
// probe, no behaviour change).

/// Effective manifest width for one schema column. Variable-tier
/// numeric columns stay RAW (offsets+blob pair); for manifest
/// bookkeeping they carry placeholder width 8 so the foundation
/// `rows × width` cross-check has a defined value, and the read path
/// special-cases them (their real row count comes from the offsets
/// file, verified against the plan).
pub(crate) fn compression_width(def: &ColumnDef) -> usize {
    if def.is_var_blob_storage() {
        8
    } else {
        def.width()
    }
}

/// Manifest `col_id` per schema column (schema order): stable schema
/// ids when they are all non-zero and unique, else positional ids
/// (`1..=n`), mirroring the builder's convention.
pub(crate) fn compression_col_ids(schema: &[ColumnDef]) -> Vec<u32> {
    let ids: Vec<u32> = schema.iter().map(|c| c.id).collect();
    let usable = ids.iter().all(|&id| id != 0) && {
        let mut sorted = ids.clone();
        sorted.sort_unstable();
        sorted.dedup();
        sorted.len() == ids.len()
    };
    if usable {
        ids
    } else {
        (0..schema.len()).map(|i| i as u32 + 1).collect()
    }
}

/// Schema indexes in manifest-line order (lines are sorted by
/// `col_id`, which the foundation validator requires to be strictly
/// increasing; schema order after a REORDER need not be id order).
pub(crate) fn compression_manifest_order(schema: &[ColumnDef]) -> Vec<usize> {
    let ids = compression_col_ids(schema);
    let mut order: Vec<usize> = (0..schema.len()).collect();
    order.sort_by_key(|&i| ids[i]);
    order
}

/// A validated `.compression` manifest bound to a schema: physical
/// row count (R1 — never inferred from payload lengths) plus the
/// per-column line for every schema column, in schema order.
#[derive(Debug, Clone)]
pub(crate) struct CompressionPlan {
    pub rows: u64,
    pub(super) manifest: crate::compress::manifest::Manifest,
    /// Line per schema index (`None` only if the schema grew a column
    /// the manifest predates — treated as corruption at load).
    lines_by_idx: Vec<Option<crate::compress::manifest::ColumnLine>>,
}

impl CompressionPlan {
    /// Load `<storage_dir>/.compression` if present. `Ok(None)` is
    /// the raw path (I2). A present-but-invalid manifest, a schema
    /// mismatch, or unknown column ids are hard errors.
    pub(crate) fn load(storage_dir: &Path, schema: &[ColumnDef]) -> Result<Option<Arc<Self>>> {
        let Some(manifest) = crate::compress::manifest::Manifest::read_from(storage_dir)? else {
            return Ok(None);
        };
        if manifest.columns.len() != schema.len() {
            return Err(deleted_corrupt(format!(
                "compression manifest has {} columns but schema has {}",
                manifest.columns.len(),
                schema.len()
            )));
        }
        let ids = compression_col_ids(schema);
        let order = compression_manifest_order(schema);
        let widths_sorted: Vec<usize> = order
            .iter()
            .map(|&idx| compression_width(&schema[idx]))
            .collect();
        manifest.validate(&widths_sorted)?;
        let mut lines_by_idx: Vec<Option<crate::compress::manifest::ColumnLine>> =
            vec![None; schema.len()];
        for (line, &idx) in manifest.columns.iter().zip(order.iter()) {
            if line.col_id != ids[idx] {
                return Err(deleted_corrupt(format!(
                    "compression manifest col_id {} does not match schema column {:?} (id {})",
                    line.col_id, schema[idx].name, ids[idx]
                )));
            }
            lines_by_idx[idx] = Some(line.clone());
        }
        Ok(Some(Arc::new(CompressionPlan {
            rows: manifest.rows,
            manifest,
            lines_by_idx,
        })))
    }

    pub(crate) fn rows_usize(&self) -> usize {
        usize::try_from(self.rows).unwrap_or(usize::MAX)
    }

    pub(crate) fn line_for(&self, idx: usize) -> Option<&crate::compress::manifest::ColumnLine> {
        self.lines_by_idx.get(idx).and_then(|l| l.as_ref())
    }

    /// Whether schema column `idx` is stored encoded (has a `.cz`).
    pub(crate) fn is_encoded(&self, idx: usize) -> bool {
        self.line_for(idx)
            .is_some_and(|l| l.codec != crate::compress::CodecId::Raw)
    }

    /// `codec_crc` over the canonical manifest text and the encoded
    /// containers in schema order (design §4.5). Reads and CRC-checks
    /// every payload; callers use it for layout fencing, not per-query.
    pub(crate) fn computed_codec_crc(
        &self,
        storage_dir: &Path,
        schema: &[ColumnDef],
    ) -> Result<u32> {
        let mut containers: Vec<Vec<u8>> = Vec::new();
        for (idx, def) in schema.iter().enumerate() {
            let Some(line) = self.line_for(idx) else {
                continue;
            };
            if line.codec == crate::compress::CodecId::Raw {
                continue;
            }
            let path = storage_dir.join(crate::compress::cz_file_name(
                &crate::types::column_file_name(&def.name),
            ));
            let bytes = fs::read(&path).map_err(|e| {
                Error::CorruptColumnFile(format!(
                    "encoded column {} unreadable: {e}",
                    path.display()
                ))
            })?;
            if bytes.len() as u64 != line.payload_len {
                return Err(deleted_corrupt(format!(
                    "encoded column {} length {} != manifest payload_len {}",
                    path.display(),
                    bytes.len(),
                    line.payload_len
                )));
            }
            if crc32c_fast(&bytes) != line.payload_crc32c {
                return Err(deleted_corrupt(format!(
                    "encoded column {} payload CRC mismatch",
                    path.display()
                )));
            }
            containers.push(bytes);
        }
        let refs: Vec<&[u8]> = containers.iter().map(|c| c.as_slice()).collect();
        Ok(crate::compress::codec_crc(&self.manifest.to_text(), &refs))
    }

    /// Validate container framing/CRCs (no decode) for recovery.
    pub(crate) fn validate_containers(
        &self,
        storage_dir: &Path,
        schema: &[ColumnDef],
    ) -> Result<()> {
        for (idx, def) in schema.iter().enumerate() {
            let Some(line) = self.line_for(idx) else {
                continue;
            };
            if line.codec == crate::compress::CodecId::Raw {
                continue;
            }
            let path = storage_dir.join(crate::compress::cz_file_name(
                &crate::types::column_file_name(&def.name),
            ));
            let bytes = fs::read(&path).map_err(|e| {
                Error::CorruptColumnFile(format!(
                    "encoded column {} unreadable: {e}",
                    path.display()
                ))
            })?;
            if bytes.len() as u64 != line.payload_len {
                return Err(deleted_corrupt(format!(
                    "encoded column {} length {} != manifest payload_len {}",
                    path.display(),
                    bytes.len(),
                    line.payload_len
                )));
            }
            if crc32c_fast(&bytes) != line.payload_crc32c {
                return Err(deleted_corrupt(format!(
                    "encoded column {} payload CRC mismatch",
                    path.display()
                )));
            }
            let parsed = crate::compress::container::Container::parse(&bytes)?;
            if parsed.codec() != line.codec || parsed.rows() != self.rows {
                return Err(deleted_corrupt(format!(
                    "encoded column {} codec/rows disagree with manifest",
                    path.display()
                )));
            }
        }
        Ok(())
    }
}

/// Load state shared by a `Partition` and its snapshot clones. A
/// load failure is stored (not panicked) because `Partition::new` is
/// infallible; reads surface it loudly instead.
#[derive(Debug, Clone)]
pub(crate) struct CompressionState {
    pub plan: Option<Arc<CompressionPlan>>,
    pub error: Option<String>,
}

impl CompressionState {
    pub(super) fn load(storage_dir: &Path, schema: &[ColumnDef]) -> Self {
        match CompressionPlan::load(storage_dir, schema) {
            Ok(plan) => CompressionState { plan, error: None },
            Err(e) => CompressionState {
                plan: None,
                error: Some(e.to_string()),
            },
        }
    }
    pub(super) fn error(&self) -> Option<Error> {
        self.error
            .as_ref()
            .map(|m| Error::CorruptColumnFile(format!("compression manifest: {m}")))
    }
}

// Process-wide decoded-column cache (design §5.4): keyed by container
// path + payload length/CRC, LRU-evicted under a byte budget set from
// `EngineOptions::decoded_cache_bytes` (default 512 MiB). Decoded
// images live in `Vec<u128>` storage so every element type (including
// i128/Uuid at 16-byte alignment) can borrow them through the same
// `cast_slice` discipline as mmap bases.
struct DecodedCache {
    pub(super) map: HashMap<String, Arc<Vec<u128>>>,
    order: std::collections::VecDeque<String>,
    pub(super) bytes: usize,
    limit: usize,
}

static DECODED_CACHE: OnceLock<Mutex<DecodedCache>> = OnceLock::new();

fn decoded_cache() -> &'static Mutex<DecodedCache> {
    DECODED_CACHE.get_or_init(|| {
        Mutex::new(DecodedCache {
            map: HashMap::new(),
            order: std::collections::VecDeque::new(),
            bytes: 0,
            limit: 512 * 1024 * 1024,
        })
    })
}

/// Set the process-wide decoded-cache byte budget (called by engine
/// construction; `0` disables caching — decodes still work, they are
/// simply never retained). Lowering the limit evicts immediately.
pub(crate) fn set_decoded_cache_limit(bytes: usize) {
    let mut cache = crate::lock(decoded_cache());
    cache.limit = bytes;
    evict_decoded_cache_locked(&mut cache);
}

fn evict_decoded_cache_locked(cache: &mut DecodedCache) {
    while cache.bytes > cache.limit {
        let Some(victim) = cache.order.pop_front() else {
            break;
        };
        if let Some(words) = cache.map.remove(&victim) {
            cache.bytes = cache.bytes.saturating_sub(words.len() * 16);
        }
    }
}

pub(super) fn decoded_cache_get(key: &str) -> Option<Arc<Vec<u128>>> {
    let mut cache = crate::lock(decoded_cache());
    let hit = cache.map.get(key).map(Arc::clone);
    if hit.is_some() {
        // Refresh recency.
        cache.order.retain(|k| k != key);
        cache.order.push_back(key.to_string());
    }
    hit
}

pub(super) fn decoded_cache_put(key: String, words: Arc<Vec<u128>>) {
    let mut cache = crate::lock(decoded_cache());
    if cache.limit == 0 {
        return;
    }
    let bytes = words.len() * 16;
    if bytes > cache.limit {
        return;
    }
    if let Some(old) = cache.map.insert(key.clone(), Arc::clone(&words)) {
        cache.bytes = cache.bytes.saturating_sub(old.len() * 16);
        cache.order.retain(|k| k != &key);
    }
    cache.bytes += bytes;
    cache.order.push_back(key);
    evict_decoded_cache_locked(&mut cache);
}

/// Test hook: drop every decoded image (cache-size assertions).
#[cfg(test)]
pub(crate) fn clear_decoded_cache_for_tests() {
    let mut cache = crate::lock(decoded_cache());
    cache.map.clear();
    cache.order.clear();
    cache.bytes = 0;
}

/// The on-disk dictionary strings stored directly at
/// `<data_root>/sym`, in index order. A missing/unreadable file
/// yields an empty vec (see [`body_crc`] for how missing entries
/// hash).
pub(crate) fn dictionary_strings_at(data_root: &Path) -> Vec<String> {
    fs::read(data_root.join("sym"))
        .ok()
        .and_then(|bytes| crate::symbol::parse_sym_bytes(&bytes).ok())
        .map(|parsed| parsed.symbols)
        .unwrap_or_default()
}

/// The on-disk dictionary strings for the database owning the
/// partition at `partition_root` (`<data>/<date>/<table>` → the
/// dictionary lives two levels up at `<data>/sym`), in index order.
/// A missing/unreadable file yields an empty vec (see [`body_crc`]
/// for how missing entries hash).
pub(crate) fn dictionary_strings(partition_root: &Path) -> Vec<String> {
    partition_root
        .parent()
        .and_then(|date_dir| date_dir.parent())
        .map(dictionary_strings_at)
        .unwrap_or_default()
}

/// Tier-aware dictionary resolution (#501 round 3): a tiered
/// partition's root is `<tier_root>/<date>/<table>`, so
/// [`dictionary_strings`] would read `<tier_root>/sym` — which does
/// not exist — instead of the engine (hot) root's `<engine>/sym`
/// where the dictionary actually lives. When the caller knows the
/// engine root (from its `TableHandle`/`Engine`), that file is
/// authoritative; the partition-root derivation remains the
/// fallback for hot partitions and callers without an engine root.
pub(crate) fn dictionary_strings_tiered(
    partition_root: &Path,
    engine_root: Option<&Path>,
) -> Vec<String> {
    if let Some(root) = engine_root {
        let strings = dictionary_strings_at(root);
        if !strings.is_empty() {
            return strings;
        }
    }
    dictionary_strings(partition_root)
}

/// Current layout descriptor for a partition (design §4.6): the
/// persisted `.layout` when present, otherwise derived at epoch 0
/// from the live generation's `.parted` index (absent/unsealed ⇒ the
/// zero descriptor). This single derivation backs both recovery
/// seeding (task 3) and the future DELETE executor (task 5), so a
/// pointer written under a derived descriptor validates against the
/// same derivation until the flip writer persists a real `.layout`.
/// A malformed `.layout` or `.parted` is
/// [`Error::CorruptColumnFile`], never a guessed descriptor.
pub(crate) fn current_layout_desc(partition_root: &Path) -> Result<LayoutDesc> {
    if let Some(layout) = LayoutDesc::read_from(partition_root)? {
        return Ok(layout);
    }
    derive_layout_desc(partition_root)
}

/// Derive the layout descriptor from the live generation's files
/// alone (epoch 0), ignoring any persisted `.layout`. Used when no
/// `.layout` exists and by the background-seal torn-publish heal,
/// which must compare the live generation against the persisted
/// descriptor to tell "publish landed, layout write was torn by a
/// kill" from "publish has not happened yet".
pub(crate) fn derive_layout_desc(partition_root: &Path) -> Result<LayoutDesc> {
    let storage = resolve_storage_dir(partition_root);
    // Schema + compression plan drive the body-CRC choice below:
    // raw generations derive the full-body content CRC (the same
    // computation seal writers persist); compressed generations
    // have no directly hashable raw bytes, so they keep the
    // run-based `body_crc` fallback. A missing/unreadable schema
    // (legacy fixtures) also falls back to the run-based CRC.
    let schema = crate::types::read_schema_file(&partition_root.join(".schema")).ok();
    let plan = match &schema {
        Some(s) => CompressionPlan::load(&storage, s)?,
        None => None,
    };
    let mut desc = LayoutDesc::default();
    if let Some(cluster_col) = attributes::read_cluster(partition_root) {
        if let Some(parted) = PartedIndex::load(&storage, &cluster_col)? {
            let mut offset_bytes = Vec::with_capacity(parted.offsets().len() * 8);
            for &offset in parted.offsets() {
                offset_bytes.extend_from_slice(&offset.to_le_bytes());
            }
            let body_crc = match &schema {
                Some(s) if plan.is_none() => {
                    body_content_crc(&storage, s, parted.body_rows() as u64)?
                }
                _ => body_crc(parted.offsets(), &dictionary_strings(partition_root)),
            };
            desc = LayoutDesc {
                epoch: 0,
                body_rows: parted.body_rows() as u64,
                parted_crc: crc32c_fast(&offset_bytes),
                body_crc,
                codec_crc: 0,
            };
        }
    }
    // Derived descriptors over a compressed generation carry its
    // codec_crc (COMPRESSION §8.4); the recovery heal persists the
    // same value as layout v2 at epoch+1 after a flipped compress.
    if let (Some(schema), Some(plan)) = (&schema, &plan) {
        desc.codec_crc = plan.computed_codec_crc(&storage, schema)?;
    }
    Ok(desc)
}

#[cfg(any(test, feature = "fault-inject"))]
static OVERLAY_LOAD_PAUSE_HOOK: Mutex<Option<OverlayLoadPauseHook>> = Mutex::new(None);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API: armed by tests
pub fn set_overlay_load_pause_hook(path: PathBuf, hook: Box<dyn FnOnce() + Send>) {
    *crate::lock(&OVERLAY_LOAD_PAUSE_HOOK) = Some((path, hook));
}

#[cfg(any(test, feature = "fault-inject"))]
pub(super) fn run_overlay_load_pause_hook(partition_root: &Path) {
    let hook = {
        let mut slot = crate::lock(&OVERLAY_LOAD_PAUSE_HOOK);
        match slot.as_ref() {
            Some((p, _)) if p.as_path() == partition_root => slot.take().map(|(_, h)| h),
            _ => None,
        }
    };
    if let Some(hook) = hook {
        hook();
    }
}

#[cfg(any(test, feature = "fault-inject"))]
static OVERLAY_GC_PAUSE_HOOK: Mutex<Option<OverlayGcPauseHook>> = Mutex::new(None);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API: armed by tests
pub fn set_overlay_gc_pause_hook(path: PathBuf, hook: Box<dyn FnOnce() + Send>) {
    *crate::lock(&OVERLAY_GC_PAUSE_HOOK) = Some((path, hook));
}

#[cfg(any(test, feature = "fault-inject"))]
pub(super) fn run_overlay_gc_pause_hook(partition_root: &Path) {
    let hook = {
        let mut slot = crate::lock(&OVERLAY_GC_PAUSE_HOOK);
        match slot.as_ref() {
            Some((p, _)) if p.as_path() == partition_root => slot.take().map(|(_, h)| h),
            _ => None,
        }
    };
    if let Some(hook) = hook {
        hook();
    }
}

/// Rename `src` onto `dst`, replacing an existing destination
/// (atomic on Unix; remove-then-rename fallback elsewhere — a
/// crash in the gap is redo-safe: the segment is either still
/// present under its old name or already correct at `dst`).
pub(super) fn rename_replace(src: &Path, dst: &Path) -> Result<()> {
    match fs::rename(src, dst) {
        Ok(()) => Ok(()),
        Err(_) if dst.exists() => {
            fs::remove_file(dst)?;
            fs::rename(src, dst)?;
            Ok(())
        }
        Err(e) => Err(e.into()),
    }
}

pub(super) fn colsync_registry() -> &'static std::sync::Mutex<HashMap<PathBuf, ColsyncWatermark>> {
    static REGISTRY: OnceLock<std::sync::Mutex<HashMap<PathBuf, ColsyncWatermark>>> =
        OnceLock::new();
    REGISTRY.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

/// Metadata snapshot of the schema column files in `storage`:
/// (length, modified time) per column, `None` when missing. Stat
/// only — never reads column bytes.
pub(super) fn column_file_snapshot(
    storage: &Path,
    schema: &[ColumnDef],
) -> Vec<(Option<u64>, Option<std::time::SystemTime>)> {
    schema
        .iter()
        .map(|column| {
            match fs::metadata(storage.join(crate::types::column_file_name(&column.name))) {
                Ok(meta) => (Some(meta.len()), meta.modified().ok()),
                Err(_) => (None, None),
            }
        })
        .collect()
}

/// Process-lifetime memo of heal markers per data root: the SM
/// apply path queries it on every append to decide whether this
/// partition's marker must advance/expire, so it must be a hash
/// lookup, not a file read. Loaded from disk on first query per
/// root; refreshed after every successful marker publish in this
/// process. Offline verify (`admin verify-data`) is a fresh
/// process and always reads disk via [`read_heal_proof`].
pub(super) type HealProofCache = Mutex<HashMap<PathBuf, HashMap<(String, String), HealProofEntry>>>;

/// Whether `name` is a boot-cut copy-on-write temp
/// (`.<column>.truncate-cow-<pid>-<n>`, #397 Step 1c / #420): crash
/// leftovers of [`cut_column_file_to_len`] are unpublished staging,
/// never snapshot/backup data, and are swept at boot recovery.
pub(crate) fn is_truncate_cow_name(name: &str) -> bool {
    name.starts_with('.') && name.contains(".truncate-cow-")
}

/// Whether `name` is a manifest-record write-staging temp
/// (`.manifest.tmp-<pid>-<n>` or `<table>.durable.tmp-<pid>-<n>`,
/// #397/#416 A6). Such crash orphans must never travel into a
/// backup/snapshot: they are unpublished staging under exactly the
/// same discipline as `.checksums` staging.
pub(crate) fn is_manifest_staging_name(name: &str) -> bool {
    // `<table>.durable.tmp-<pid>-<n>` requires a non-empty table
    // prefix (review-manifest-397-1a-r2 note N6).
    let durable_ok = name
        .split_once(".durable.tmp-")
        .is_some_and(|(prefix, _)| !prefix.is_empty());
    let rest = name.strip_prefix(".manifest.tmp-").or_else(|| {
        durable_ok
            .then(|| name.split_once(".durable.tmp-").map(|(_, r)| r))
            .flatten()
    });
    let Some(rest) = rest else { return false };
    // Staging names are `<file>.tmp-<pid>-<n>` (no trailing `.tmp`).
    let Some((pid, n)) = rest.split_once('-') else {
        return false;
    };
    !pid.is_empty()
        && pid.bytes().all(|b| b.is_ascii_digit())
        && !n.is_empty()
        && n.bytes().all(|b| b.is_ascii_digit())
}

/// Writer pid of a manifest-record staging temp
/// (`.manifest.tmp-<pid>-<n>` or `<table>.durable.tmp-<pid>-<n>`,
/// non-empty table prefix), for the sweep's dead-writer fast path.
pub(super) fn manifest_staging_pid(name: &str) -> Option<u32> {
    if !is_manifest_staging_name(name) {
        return None;
    }
    let rest = name
        .strip_prefix(".manifest.tmp-")
        .or_else(|| name.split_once(".durable.tmp-").map(|(_, r)| r))?;
    let (pid, _) = rest.split_once('-')?;
    pid.parse::<u32>().ok()
}

/// Whether `pid` names a live process (unix `kill(pid, 0)`; EPERM
/// means alive but not ours to signal). Non-unix platforms cannot
/// probe, so only the age rule below applies there.
pub(super) fn pid_alive(pid: u32) -> bool {
    #[cfg(unix)]
    {
        if pid == 0 {
            return true;
        }
        // SAFETY: kill with signal 0 only probes existence.
        let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
        if rc == 0 {
            return true;
        }
        std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
    }
    #[cfg(not(unix))]
    {
        let _ = pid;
        true
    }
}

#[allow(dead_code)] // journal writers are driven by the A3 frontend / tx::CopyJournal
pub(super) fn jw_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}
#[allow(dead_code)]
pub(super) fn jw_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}
#[allow(dead_code)]
pub(super) fn jw_i64(out: &mut Vec<u8>, v: i64) {
    out.extend_from_slice(&v.to_le_bytes());
}
#[allow(dead_code)]
pub(super) fn jw_str(out: &mut Vec<u8>, s: &str) {
    jw_u32(out, s.len() as u32);
    out.extend_from_slice(s.as_bytes());
}
