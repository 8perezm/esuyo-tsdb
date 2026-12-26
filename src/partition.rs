//! A single daily partition of a table: `<root>/<YYYY.MM.DD>/<table>/<column>`.
//!
//! Opening a partition mmaps nothing. Each column file is memory-mapped lazily
//! on first access and cached for the lifetime of the partition (column pruning),
//! so a query touching columns A and B never opens the other column files. A
//! partition is a snapshot: rows appended after it was created (and first
//! touched) are only visible through a fresh `partition()` call.
//!
//! Call [`Partition::close`] to seal a partition: it writes a `.closed` marker
//! so later appends to that date fail with [`crate::Error::PartitionClosed`], and
//! drops any cached mappings.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use memmap2::Mmap;

use crate::attributes::{self, GroupIndex, PartedIndex};
use crate::error::{Error, Result};
use crate::types::{ColumnDef, ColumnSlice, ColumnType, Date};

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

/// Whether a `<date>/<table>` partition directory holds at least one
/// row. Uses column-file metadata only (no data is read) and resolves
/// sealed generations through `CURRENT`. A partition with a schema but
/// all-empty column files is the epoch placeholder materialised at
/// CREATE; it must not inflate user-facing partition counts. An
/// unreadable schema reports `true` so a partition is never silently
/// hidden from a listing.
pub fn partition_dir_has_rows(partition_root: &Path) -> bool {
    let storage = resolve_storage_dir(partition_root);
    // R1: a fully-encoded compressed generation has no raw column
    // files at all — the manifest row count is the only truth. A
    // corrupt manifest reports `true` (never hide a partition).
    if let Ok(Some(manifest)) = crate::compress::manifest::Manifest::read_from(&storage) {
        return manifest.rows > 0;
    }
    match crate::types::read_schema_file(&partition_root.join(".schema")) {
        Ok(schema) => schema
            .iter()
            .any(|col| fs::metadata(storage.join(&col.name)).is_ok_and(|m| m.len() > 0)),
        Err(_) => true,
    }
}

/// Whether a partition directory without a usable `.schema` is
/// provably empty: no live tombstone/update overlay, no compression
/// manifest or encoded containers, and every column-candidate file
/// in the live generation is empty — with one allowance: a variable
/// column's offsets file for zero rows is a single all-zero `u64`
/// (8 bytes), accepted only when a persisted `.layout` descriptor
/// independently pins `body_rows == 0`. Anything else (a `.layout`
/// naming rows, a non-empty column file, a subdirectory) is not
/// provable here and stays a loud error on the access path (#307:
/// the empty-date SEAL skeleton carries `CURRENT`/`.attrs`/`.layout`
/// and zero-length column files; a partition holding data without
/// `.schema` must never be guessed away).
/// Whether any `.seg-*`, `.copy-tmp-*` or `.alter-tmp-*` staging
/// entry exists at the top level of the partition root or its live
/// generation directory (#331, decision 2): live or dead COPY/ALTER
/// staging is in-flight work (or the #303 boot sweep's job), never
/// "empty", and never removed by ALTER publish. Top-level scan
/// only — staging always lands at those two levels.
pub(crate) fn partition_has_staging_entries(partition_root: &Path) -> bool {
    partition_has_staging_entries_excluding(partition_root, None)
}

/// [`partition_has_staging_entries`] ignoring one entry name at the
/// partition root: ALTER publish passes its own prebuild tmp dir
/// (`.alter-tmp-<txid>`) so the build artifact of the very publish
/// being decided does not masquerade as foreign staging (#331).
pub(crate) fn partition_has_staging_entries_excluding(
    partition_root: &Path,
    exclude_name: Option<&str>,
) -> bool {
    let has_staging = |dir: &Path, is_root: bool| -> bool {
        fs::read_dir(dir).is_ok_and(|rd| {
            rd.flatten().any(|e| {
                let binding = e.file_name();
                let name = binding.to_string_lossy();
                if is_root && Some(name.as_ref()) == exclude_name {
                    return false;
                }
                name.starts_with(".seg-")
                    || name.starts_with(".copy-tmp-")
                    || name.starts_with(".alter-tmp-")
            })
        })
    };
    has_staging(partition_root, true) || has_staging(&resolve_storage_dir(partition_root), false)
}

pub(crate) fn schema_less_partition_is_provably_empty(partition_root: &Path) -> bool {
    // A present, non-empty `.schema` is not schema-less at all.
    let schema_path = partition_root.join(".schema");
    if fs::metadata(&schema_path).is_ok_and(|m| m.len() > 0) {
        return false;
    }
    // #331 decision 2: any staging entry (in-flight segment COPY,
    // half-built ALTER publish) means not provably empty — the
    // dot-prefix skip below must never classify staged rows away.
    if partition_has_staging_entries(partition_root) {
        return false;
    }
    if partition_root.join(DELETED_POINTER_FILE).exists()
        || partition_root.join(UPDATED_POINTER_FILE).exists()
    {
        return false;
    }
    // Persisted layout descriptor (read-only; a malformed one is not
    // proof of anything): `body_rows > 0` positively has data.
    let layout_body_rows_zero = match LayoutDesc::read_from(partition_root) {
        Ok(Some(desc)) => desc.body_rows == 0,
        Ok(None) => false,
        Err(_) => return false,
    };
    let storage = resolve_storage_dir(partition_root);
    if !storage.is_dir() {
        // No live generation directory to inspect: only a wholly
        // absent partition root is provably empty; a present root
        // whose generation vanished stays a loud error.
        return !partition_root.is_dir();
    }
    if storage.join(crate::compress::MANIFEST_FILE_NAME).exists() {
        return false;
    }
    let Ok(entries) = fs::read_dir(&storage) else {
        return false;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            return false;
        }
        let name = entry.file_name().to_string_lossy().into_owned();
        // Metadata sidecars carry no row data.
        if name.starts_with('.')
            || name.ends_with(".parted")
            || name.ends_with(".gidx")
            || name.ends_with(".sidx")
        {
            continue;
        }
        // Encoded compressed containers: data until proven otherwise.
        if name.ends_with(".cz") {
            return false;
        }
        let Ok(meta) = entry.metadata() else {
            return false;
        };
        if meta.len() == 0 {
            continue;
        }
        // Zero-row variable offsets file: exactly one all-zero u64,
        // and only with the layout pin above.
        if layout_body_rows_zero && meta.len() == 8 {
            if let Ok(bytes) = fs::read(&path) {
                if bytes.iter().all(|b| *b == 0) {
                    continue;
                }
            }
        }
        return false;
    }
    true
}

/// Whether a partition directory carries storage evidence of data
/// rows (issue #342): a `CURRENT` generation pointer, a `.layout`
/// naming body rows (or an unreadable one), tombstone/update overlay
/// pointers, a `.checksums` sidecar recording non-empty column
/// files, a compression manifest, a live `gen-*` generation holding
/// files, or any non-staging column/container file at the partition
/// root or in its live generation. This is the discovery predicate
/// for schema-less partitions in verify-data and in backup source
/// scans: a partition found this way but holding no `.schema` is
/// corrupt, never skipped. Staging-only entries (`.seg-*`,
/// `.copy-tmp-*`, `.alter-tmp-*`) and descriptor-only files
/// (`.attrs`) are not evidence; neither is a directory tree whose
/// only entries are subdirectories other than generations.
pub(crate) fn partition_carries_data_evidence(partition_root: &Path) -> bool {
    if partition_root.join(CURRENT_FILE).is_file()
        || partition_root.join(DELETED_POINTER_FILE).is_file()
        || partition_root.join(UPDATED_POINTER_FILE).is_file()
    {
        return true;
    }
    match LayoutDesc::read_from(partition_root) {
        Ok(Some(desc)) if desc.body_rows > 0 => return true,
        Ok(_) => {}
        Err(_) => return true,
    }
    let storage = resolve_storage_dir(partition_root);
    if storage.join(crate::compress::MANIFEST_FILE_NAME).is_file() {
        return true;
    }
    // A checksum sidecar recording non-empty column files proves
    // rows existed even when every column file itself is gone.
    for dir in [partition_root, storage.as_path()] {
        if let Ok(bytes) = fs::read(dir.join(CHECKSUMS_FILE)) {
            match parse_checksums(&bytes) {
                Ok(entries) if entries.iter().any(|(_, len, _)| *len > 0) => return true,
                Ok(_) => {}
                Err(_) => return true,
            }
        }
    }
    fn dir_has_data_file(dir: &Path) -> bool {
        fs::read_dir(dir).is_ok_and(|rd| {
            rd.flatten().any(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                if !e.path().is_file() {
                    // A generation subdirectory holding files is
                    // data evidence even when `CURRENT` is gone.
                    return e.path().is_dir()
                        && name.starts_with("gen-")
                        && dir_has_data_file(&e.path());
                }
                if name.starts_with('.')
                    || name.starts_with(".seg-")
                    || name.starts_with(".copy-tmp-")
                    || name.starts_with(".alter-tmp-")
                    || name.ends_with(".parted")
                    || name.ends_with(".gidx")
                    || name.ends_with(".sidx")
                    || name.ends_with(".tmp")
                {
                    return false;
                }
                true
            })
        })
    }
    dir_has_data_file(partition_root) || dir_has_data_file(&storage)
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

// Test-only fault injection for directory fsyncs (see
// `set_sync_dir_fault`): thread-local like the column-write hook in
// `table.rs`, so parallel tests arming it cannot fail each other's
// directory syncs on other threads.
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static SYNC_DIR_FAULT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static STAGING_SYNC_FAULT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static SYNC_DIR_FAIL_AT: std::cell::Cell<Option<u64>> = const { std::cell::Cell::new(None) };
    static SYNC_DIR_CALLS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Arm/disarm the directory-sync fault on the calling thread: strict
/// [`sync_dir`] calls on this thread then fail with an injected I/O
/// error, simulating a failing device at exactly a commit point.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_sync_dir_fault(on: bool) {
    SYNC_DIR_FAULT.with(|c| c.set(on));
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

#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static DEFERRED_SYNC_FAULT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static SYNC_LIVE_DELAY_MS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static POST_PRESYNC_HOOK: std::cell::RefCell<Option<Box<dyn FnOnce()>>> =
        const { std::cell::RefCell::new(None) };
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
fn sync_live_delay_hook() {
    let ms = SYNC_LIVE_DELAY_MS.with(|c| c.get());
    if ms > 0 {
        std::thread::sleep(std::time::Duration::from_millis(ms));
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
        if SYNC_DIR_FAULT.with(|c| c.get()) || on_call {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                "injected directory sync failure",
            )));
        }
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
fn staging_sync_all(f: &File) -> Result<()> {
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
fn writer_guard_key(root: &Path) -> PathBuf {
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
    write_generation_checksums_best_effort(partition_root, generation);
    fs::rename(&tmp, partition_root.join(CURRENT_FILE))?;
    // F-10: the flip is a commit point — a failed dir fsync must
    // surface instead of leaving CURRENT's durability to chance
    // (power loss reverting the rename would resurrect the old
    // generation under appends acked into the new one).
    sync_dir(partition_root)?;
    entry.epoch.fetch_add(1, Ordering::SeqCst);
    #[cfg(feature = "fault-inject")]
    eprintln!(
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

/// Pointer file making a tombstone bitmap live (design §4.1). The
/// only file that makes a bitmap visible; rewritten by temp-write +
/// fsync + rename + dir fsync (`atomic_write_current` discipline).
pub const DELETED_POINTER_FILE: &str = ".deleted";

/// Pointer file making an UPDATE patch file live (UPDATE design §4.1):
/// the overlay counterpart of [`DELETED_POINTER_FILE`], published by the
/// same temp-write + fsync + rename + dir-fsync discipline.
pub const UPDATED_POINTER_FILE: &str = ".updated";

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

fn deleted_corrupt(what: String) -> Error {
    Error::CorruptColumnFile(format!("deleted bitmap: {what}"))
}

fn parse_hex_u32(field: &str, what: &str) -> Result<u32> {
    if field.is_empty() || field.len() > 8 || !field.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(deleted_corrupt(format!(
            "bad {what} field {field:?} (expected up to 8 hex digits)"
        )));
    }
    u32::from_str_radix(field, 16)
        .map_err(|_| deleted_corrupt(format!("bad {what} field {field:?}")))
}

fn parse_u64_field(field: &str, what: &str) -> Result<u64> {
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
    manifest: crate::compress::manifest::Manifest,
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
            let path = storage_dir.join(crate::compress::cz_file_name(&def.name));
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
            let path = storage_dir.join(crate::compress::cz_file_name(&def.name));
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
    fn load(storage_dir: &Path, schema: &[ColumnDef]) -> Self {
        match CompressionPlan::load(storage_dir, schema) {
            Ok(plan) => CompressionState { plan, error: None },
            Err(e) => CompressionState {
                plan: None,
                error: Some(e.to_string()),
            },
        }
    }
    fn error(&self) -> Option<Error> {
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
    map: HashMap<String, Arc<Vec<u128>>>,
    order: std::collections::VecDeque<String>,
    bytes: usize,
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

fn decoded_cache_get(key: &str) -> Option<Arc<Vec<u128>>> {
    let mut cache = crate::lock(decoded_cache());
    let hit = cache.map.get(key).map(Arc::clone);
    if hit.is_some() {
        // Refresh recency.
        cache.order.retain(|k| k != key);
        cache.order.push_back(key.to_string());
    }
    hit
}

fn decoded_cache_put(key: String, words: Arc<Vec<u128>>) {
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

/// Byte length of a tombstone bitmap covering `snapshot_end` rows:
/// `ceil(snapshot_end / 8)` (design §4.2; whole mode is length 0).
pub(crate) fn deleted_bitmap_len(snapshot_end: u64) -> u64 {
    snapshot_end.div_ceil(8)
}

/// CRC32C of bitmap/journal bytes, bit-identical to
/// [`crate::repl::log::crc32c`] but hardware-accelerated where
/// available (design section 19 scan budget: pointer derivation
/// and load validation CRC the whole bitmap serially and cost
/// milliseconds at 10M+ rows with the byte-at-a-time software
/// loop). Falls back to the software implementation unchanged.
pub(crate) fn crc32c_fast(data: &[u8]) -> u32 {
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("sse4.2") {
            // SAFETY: the crc32 instruction is exercised only after
            // runtime detection of SSE4.2 above.
            return unsafe { crc32c_sse42(data) };
        }
    }
    crate::repl::log::crc32c(data)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
unsafe fn crc32c_sse42(data: &[u8]) -> u32 {
    crc32c_sse42_update(0xFFFF_FFFF, data) ^ 0xFFFF_FFFF
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
unsafe fn crc32c_sse42_update(mut crc: u32, data: &[u8]) -> u32 {
    use core::arch::x86_64::{_mm_crc32_u32, _mm_crc32_u64, _mm_crc32_u8};
    let (chunks, rem) = data.as_chunks::<8>();
    for c in chunks {
        crc = _mm_crc32_u64(u64::from(crc), u64::from_le_bytes(*c)) as u32;
    }
    if rem.len() >= 4 {
        let w = u32::from_le_bytes(rem[..4].try_into().expect("4-byte chunk"));
        crc = _mm_crc32_u32(crc, w);
        for &b in &rem[4..] {
            crc = _mm_crc32_u8(crc, b);
        }
    } else {
        for &b in rem {
            crc = _mm_crc32_u8(crc, b);
        }
    }
    crc
}

/// CRC32C (Castagnoli, reflected poly 0x82F63B78) byte table for the
/// software streaming update; bit-identical to the SSE4.2 path and
/// to [`crate::repl::log::crc32c`].
const CRC32C_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 {
                0x82F6_3B78 ^ (c >> 1)
            } else {
                c >> 1
            };
            k += 1;
        }
        table[i] = c;
        i += 1;
    }
    table
};

/// Continue a CRC32C state (internal, pre-final-xor convention:
/// start from `0xFFFF_FFFF`) over `data`.
fn crc32c_update(mut crc: u32, data: &[u8]) -> u32 {
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("sse4.2") {
            // SAFETY: guarded by runtime detection above.
            return unsafe { crc32c_sse42_update(crc, data) };
        }
    }
    for &b in data {
        let idx = ((crc ^ u32::from(b)) & 0xFF) as usize;
        crc = CRC32C_TABLE[idx] ^ (crc >> 8);
    }
    crc
}

/// Streaming CRC32C hasher (same values as [`crc32c_fast`] over the
/// concatenation of all `update` inputs, in order).
#[derive(Debug, Clone)]
pub(crate) struct Crc32cStream {
    state: u32,
}

impl Crc32cStream {
    pub(crate) fn new() -> Self {
        Crc32cStream { state: 0xFFFF_FFFF }
    }

    pub(crate) fn update(&mut self, data: &[u8]) {
        self.state = crc32c_update(self.state, data);
    }

    pub(crate) fn finish(&self) -> u32 {
        self.state ^ 0xFFFF_FFFF
    }
}

/// In-memory tombstone bitmap (design §4.2): physical row `i` is
/// byte `i / 8`, bit `1 << (i % 8)` (LSB-first). Length is
/// `ceil(snapshot_end / 8)`; bits at `>= snapshot_end` are always 0
/// (validated on load, §18 step 4). Raw file bytes are exactly
/// [`DeletedBitmap::as_bytes`] — length/CRC live in the `.deleted`
/// pointer, so the file is mmap-able directly as bits.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[allow(dead_code)] // executor (task 5) drives the scan; plumbing lands here
pub struct DeletedBitmap {
    bits: Vec<u8>,
    snapshot_end: usize,
}

#[allow(dead_code)] // see above
impl DeletedBitmap {
    /// Zeroed bitmap for rows `[0, snapshot_end)`.
    pub fn new(snapshot_end: usize) -> Self {
        DeletedBitmap {
            bits: vec![0; deleted_bitmap_len(snapshot_end as u64) as usize],
            snapshot_end,
        }
    }

    /// Validate raw bytes as a bitmap for `snapshot_end` rows:
    /// exact length `ceil(snapshot_end / 8)` and zero padding bits
    /// beyond `snapshot_end` in the last byte.
    pub fn from_bytes(bytes: Vec<u8>, snapshot_end: usize) -> Result<Self> {
        let want = deleted_bitmap_len(snapshot_end as u64) as usize;
        if bytes.len() != want {
            return Err(deleted_corrupt(format!(
                "bitmap length {} != ceil(snapshot_end {snapshot_end} / 8) = {want}",
                bytes.len()
            )));
        }
        let rem = snapshot_end % 8;
        if rem != 0 {
            if let Some(last) = bytes.last() {
                let bad = last & (0xFFu8 << rem);
                if bad != 0 {
                    return Err(deleted_corrupt(format!(
                        "bitmap has bits set beyond snapshot_end {snapshot_end} \
                         (last byte {last:#04x})"
                    )));
                }
            }
        }
        Ok(DeletedBitmap {
            bits: bytes,
            snapshot_end,
        })
    }

    /// Rows the scan universe covered when this bitmap was built.
    pub fn snapshot_end(&self) -> usize {
        self.snapshot_end
    }

    /// Raw bit-packed bytes (the on-disk `.del-<txid>.bm` content).
    pub fn as_bytes(&self) -> &[u8] {
        &self.bits
    }

    /// Bitmap byte length (`ceil(snapshot_end / 8)`).
    pub fn len(&self) -> usize {
        self.bits.len()
    }

    /// Whether the bitmap covers zero rows (zero bytes).
    pub fn is_empty(&self) -> bool {
        self.bits.is_empty()
    }

    /// Mark `row` deleted. Rows `>= snapshot_end` are outside the
    /// scan universe and are ignored (never set — §4.2 invariant).
    pub fn set(&mut self, row: usize) {
        if row < self.snapshot_end {
            self.bits[row >> 3] |= 1 << (row & 7);
        }
    }

    /// Clear the tombstone for `row` (no-op beyond `snapshot_end`).
    pub fn clear(&mut self, row: usize) {
        if row < self.snapshot_end {
            self.bits[row >> 3] &= !(1 << (row & 7));
        }
    }

    /// Whether `row` is tombstoned (false beyond `snapshot_end`).
    pub fn is_set(&self, row: usize) -> bool {
        row < self.snapshot_end && (self.bits[row >> 3] >> (row & 7)) & 1 == 1
    }

    /// OR one 64-row word of bits into the bitmap at `start`
    /// (bit `j` = row `start + j`), ignoring bits at or beyond
    /// `snapshot_end`. Returns how many bits this call newly set —
    /// the DELETE scan's per-chunk newly-deleted count without a
    /// per-row `is_set`/`set` pair (design §19 scan budget).
    pub fn or_word(&mut self, start: usize, word: u64) -> usize {
        if word == 0 || start >= self.snapshot_end {
            return 0;
        }
        let valid = (self.snapshot_end - start).min(64);
        let mask: u64 = if valid >= 64 {
            u64::MAX
        } else {
            (1u64 << valid) - 1
        };
        let word = word & mask;
        if word == 0 {
            return 0;
        }
        let byte = start >> 3;
        let shift = start & 7;
        if shift == 0 {
            // Aligned fast path: one 8-byte load/OR/store.
            let avail = self.bits.len().saturating_sub(byte).min(8);
            if avail == 0 {
                return 0;
            }
            let mut buf = [0u8; 8];
            buf[..avail].copy_from_slice(&self.bits[byte..byte + avail]);
            let existing = u64::from_le_bytes(buf);
            let combined = existing | word;
            let newly = (word & !existing).count_ones() as usize;
            self.bits[byte..byte + avail].copy_from_slice(&combined.to_le_bytes()[..avail]);
            return newly;
        }
        // Unaligned fallback (rare): set the word's set bits one by
        // one, counting only bits that were not already set.
        let existing = load_word_window(&self.bits, byte, shift);
        let newly = (word & !existing).count_ones() as usize;
        let mut w = word;
        while w != 0 {
            let j = w.trailing_zeros() as usize;
            self.set(start + j);
            w &= w - 1;
        }
        newly
    }

    /// OR a chunk's raw bitmap bytes (covering rows
    /// `[start, start + bytes.len() * 8)`) into this bitmap.
    /// `start` must be byte-aligned (the DELETE scan's chunks are
    /// `CHUNK_ROWS`-aligned, §5.3). Returns newly-set bit count.
    /// Bits beyond `snapshot_end` in the last byte are masked off
    /// so the §4.2 padding invariant holds by construction.
    pub fn or_chunk_bytes(&mut self, start: usize, bytes: &[u8]) -> usize {
        debug_assert_eq!(start % 8, 0, "chunk bitmaps are byte-aligned");
        let base_byte = start >> 3;
        // Word-at-a-time merge (design section 19): whole 8-byte
        // words below `snapshot_end` OR + popcount-new per u64;
        // only the word straddling `snapshot_end` needs masking and
        // a final partial word is handled byte-wise.
        let avail = bytes.len().min(self.bits.len().saturating_sub(base_byte));
        if avail == 0 || start >= self.snapshot_end {
            return 0;
        }
        let src = &bytes[..avail];
        let dst = &mut self.bits[base_byte..base_byte + avail];
        let mut newly = 0usize;
        let n_words = avail / 8;
        for w in 0..n_words {
            let row0 = start + w * 64;
            if row0 >= self.snapshot_end {
                break;
            }
            let valid = (self.snapshot_end - row0).min(64);
            let mask: u64 = if valid >= 64 {
                u64::MAX
            } else {
                (1u64 << valid) - 1
            };
            let sb: &[u8; 8] = src[w * 8..w * 8 + 8].try_into().expect("8-byte chunk");
            let eb: &[u8; 8] = dst[w * 8..w * 8 + 8].try_into().expect("8-byte chunk");
            let incoming = u64::from_le_bytes(*sb) & mask;
            let existing = u64::from_le_bytes(*eb);
            newly += (incoming & !existing).count_ones() as usize;
            dst[w * 8..w * 8 + 8].copy_from_slice(&(existing | incoming).to_le_bytes());
        }
        // Tail bytes (< 8): byte-wise with the snapshot mask.
        for i in n_words * 8..avail {
            let row0 = start + i * 8;
            if row0 >= self.snapshot_end {
                break;
            }
            let m: u8 = if row0 + 8 > self.snapshot_end {
                (1u8 << (self.snapshot_end - row0)) - 1
            } else {
                0xFF
            };
            let b = src[i] & m;
            newly += (b & !dst[i]).count_ones() as usize;
            dst[i] |= b;
        }
        newly
    }

    /// Mark every row in `[0, end)` deleted (whole-mode successor
    /// expansion, §5.4) byte-at-a-time instead of per-row `set`.
    pub fn fill_below(&mut self, end: usize) {
        let upto = end.min(self.snapshot_end);
        let whole = upto / 8;
        let n_whole = whole.min(self.bits.len());
        for b in self.bits[..n_whole].iter_mut() {
            *b = 0xFF;
        }
        let rem = upto % 8;
        if rem != 0 {
            if let Some(slot) = self.bits.get_mut(whole) {
                *slot |= (1u8 << rem) - 1;
            }
        }
    }

    /// Set bits below `snapshot_end` — the `deleted_count` stored in
    /// the pointer and validated on load (§18 step 4). Padding bits
    /// are excluded by construction (and rejected by `from_bytes`).
    pub fn popcount(&self) -> usize {
        self.popcount_below(self.snapshot_end)
    }

    /// Set bits below `min(end, snapshot_end)` (design §4.4 live-count
    /// arithmetic; whole-mode callers use [`DeletedState::deleted_below`]).
    pub fn popcount_below(&self, end: usize) -> usize {
        let end = end.min(self.snapshot_end);
        let whole_bytes = end / 8;
        let mut count: usize = self.bits[..whole_bytes]
            .iter()
            .map(|b| b.count_ones() as usize)
            .sum();
        let rem = end % 8;
        if rem != 0 {
            if let Some(b) = self.bits.get(whole_bytes) {
                count += (b & ((1u8 << rem) - 1)).count_ones() as usize;
            }
        }
        count
    }

    /// Successor merge (design §5.4): OR `other`'s bits into this
    /// bitmap, extending with zero bytes to the larger
    /// `snapshot_end` first — positions never shift within a layout,
    /// so extension is always safe.
    pub fn or_extend(&mut self, other: &DeletedBitmap) {
        if other.snapshot_end > self.snapshot_end {
            self.bits
                .resize(deleted_bitmap_len(other.snapshot_end as u64) as usize, 0);
            self.snapshot_end = other.snapshot_end;
        }
        for (dst, src) in self.bits.iter_mut().zip(other.bits.iter()) {
            *dst |= src;
        }
    }
}

/// File name of a published-candidate bitmap (design §4.1).
pub(crate) fn deleted_bitmap_file_name(txid: u64) -> String {
    format!(".del-{txid}.bm")
}

/// File name of scan staging for `txid` (design §4.1; never visible,
/// never referenced by a pointer).
#[allow(dead_code)] // written by the task-5 executor scan
pub(crate) fn deleted_bitmap_staging_name(txid: u64) -> String {
    format!(".del-{txid}.bm.tmp")
}

/// Write a bitmap durably for the pointer flip (design §4.1 fsync
/// discipline): staging `.del-<txid>.bm.tmp`, fsync, rename to
/// `.del-<txid>.bm`, dir fsync — all *before* the commit marker the
/// executor writes next (task 5). Returns the final path.
#[allow(dead_code)] // driven by the task-5 executor publish
pub(crate) fn write_deleted_bitmap(
    partition_root: &Path,
    txid: u64,
    bytes: &[u8],
) -> Result<PathBuf> {
    stage_deleted_bitmap(partition_root, txid, bytes)?;
    rename_staged_deleted_bitmap(partition_root, txid)?;
    Ok(partition_root.join(deleted_bitmap_file_name(txid)))
}

/// Write + fsync the staging bitmap `.del-<txid>.bm.tmp` (and sync
/// the directory so the staging name itself is durable), WITHOUT
/// renaming it to the final `.del-<txid>.bm`. Splitting staging from
/// the rename lets publishers do the expensive write outside every
/// lock (#435 review round 2: INSERTs have priority — the F7
/// flush/sync and artifact writes must not lengthen the
/// `commit_guard` section) and take the partition writer guard only
/// for the brief rename → pointer-flip window
/// ([`publish_staged_deleted_bitmap`]). A crash after staging but
/// before the journal is an uncommitted orphan (recovery GCs it);
/// a crash after the journal but before the rename is completed by
/// roll-forward renaming the staged file (see
/// `validate_delete_journal_bitmap`).
pub(crate) fn stage_deleted_bitmap(
    partition_root: &Path,
    txid: u64,
    bytes: &[u8],
) -> Result<PathBuf> {
    use std::io::Write;
    let staging = partition_root.join(deleted_bitmap_staging_name(txid));
    {
        let mut f = File::create(&staging)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    sync_dir(partition_root)?;
    Ok(staging)
}

/// Rename a staged bitmap to its final name + dir sync (strict: a
/// pointer must never outlive the bitmap it names). Callers hold the
/// partition writer guard (see [`stage_deleted_bitmap`]).
pub(crate) fn rename_staged_deleted_bitmap(partition_root: &Path, txid: u64) -> Result<()> {
    let staging = partition_root.join(deleted_bitmap_staging_name(txid));
    let target = partition_root.join(deleted_bitmap_file_name(txid));
    fs::rename(&staging, &target)?;
    sync_dir(partition_root)?;
    Ok(())
}

/// Publish a staged bitmap under the writer guard: rename the
/// staging file if present, else (a concurrent sweep with
/// `clean_temps` may have unlinked the staging file while the
/// publisher worked outside the guard) re-stage from `bytes` and
/// rename. The caller holds the writer guard across this call and
/// the following pointer flip, so the sweep — which holds the same
/// guard across its pointer read + unlink — can neither observe the
/// final bitmap without its pointer nor delete it between the
/// rename and the flip.
pub(crate) fn publish_staged_deleted_bitmap(
    partition_root: &Path,
    txid: u64,
    bytes: &[u8],
) -> Result<()> {
    let staging = partition_root.join(deleted_bitmap_staging_name(txid));
    let target = partition_root.join(deleted_bitmap_file_name(txid));
    match fs::rename(&staging, &target) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if target.is_file() {
                Ok(())
            } else {
                stage_deleted_bitmap(partition_root, txid, bytes)?;
                fs::rename(&staging, &target)?;
                Ok(())
            }
        }
        Err(e) => Err(e.into()),
    }
    // No directory sync here: the caller flips the pointer next
    // (`write_atomic` ends with a same-directory sync), which makes
    // this rename durable in the same batch; a crash before that
    // sync leaves the staged name (durable since staging synced
    // the directory) for roll-forward to rename.
}

/// Read a whole bitmap file (task 3 recovery/seeding validates it
/// against its pointer via [`validate_deleted_pointer`]).
#[allow(dead_code)] // driven by task 3 recovery/seeding
pub(crate) fn read_deleted_bitmap(path: &Path) -> Result<Vec<u8>> {
    Ok(fs::read(path)?)
}

/// The `.deleted` pointer (design §4.2, Appendix B): one
/// newline-terminated, space-separated line naming the live bitmap,
/// its layout binding, and its CRC/length/popcount cross-checks.
/// `bitmap_len == 0` is whole-partition mode (§5.5): no bitmap file
/// exists and every row below `snapshot_end` is deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(dead_code)] // recovery (task 3) / executor (task 5) drive these
pub struct DeletedPointer {
    /// DELETE transaction that produced this bitmap (orphan-GC identity).
    pub txid: u64,
    /// Local generation binding (`gen-000003`, or `-` for legacy gen 0).
    pub gen_name: String,
    /// Layout descriptor the bitmap's positions refer to (§4.6).
    pub layout: LayoutDesc,
    /// Scan universe bound: bits `>= snapshot_end` are always 0.
    pub snapshot_end: u64,
    /// Bits set below `snapshot_end` (or `snapshot_end` in whole mode).
    pub deleted_count: u64,
    /// Byte length of `.del-<txid>.bm` (0 = whole-partition mode).
    pub bitmap_len: u64,
    /// CRC-32C of the bitmap bytes (0 when `bitmap_len == 0`).
    pub crc32c: u32,
}

#[allow(dead_code)] // see above
impl DeletedPointer {
    /// Pointer for a scanned bitmap: length, popcount and CRC are
    /// derived from `bitmap` so the stored cross-checks cannot drift
    /// from the bytes at write time.
    pub fn from_bitmap(
        txid: u64,
        gen_name: String,
        layout: LayoutDesc,
        bitmap: &DeletedBitmap,
    ) -> Self {
        DeletedPointer {
            txid,
            gen_name,
            layout,
            snapshot_end: bitmap.snapshot_end() as u64,
            deleted_count: bitmap.popcount() as u64,
            bitmap_len: bitmap.len() as u64,
            crc32c: crc32c_fast(bitmap.as_bytes()),
        }
    }

    /// Whole-partition pointer (§5.5): no bitmap file, every row
    /// below `snapshot_end` deleted by definition.
    pub fn for_whole_partition(
        txid: u64,
        gen_name: String,
        layout: LayoutDesc,
        snapshot_end: u64,
    ) -> Self {
        DeletedPointer {
            txid,
            gen_name,
            layout,
            snapshot_end,
            deleted_count: snapshot_end,
            bitmap_len: 0,
            crc32c: 0,
        }
    }

    /// Canonical pointer line (design Appendix B): CRCs as 8
    /// lowercase hex digits.
    pub fn to_line(&self) -> String {
        // Optional trailing `codec_crc` (COMPRESSION design §4.5/§8.4):
        // present exactly for compressed generations; old v1 lines
        // without it parse as raw (`codec_crc == 0`).
        let codec_suffix = if self.layout.codec_crc != 0 {
            format!(" {:08x}", self.layout.codec_crc)
        } else {
            String::new()
        };
        format!(
            "v1 {} {} {} {} {:08x} {:08x} {} {} {} {:08x}{}\n",
            self.txid,
            self.gen_name,
            self.layout.epoch,
            self.layout.body_rows,
            self.layout.parted_crc,
            self.layout.body_crc,
            self.snapshot_end,
            self.deleted_count,
            self.bitmap_len,
            self.crc32c,
            codec_suffix
        )
    }

    /// Parse a pointer line. Malformed text is
    /// [`Error::CorruptColumnFile`] — a committed pointer that cannot
    /// be parsed must fail the open loudly (§18 step 4), never be
    /// silently dropped (that would resurrect acked deletions).
    pub fn parse_line(text: &str) -> Result<Self> {
        let mut it = text.split_whitespace();
        let version = it.next().unwrap_or_default();
        if version != "v1" {
            return Err(deleted_corrupt(format!(
                "bad .deleted version {version:?} (expected v1)"
            )));
        }
        let txid = parse_u64_field(it.next().unwrap_or_default(), "txid")?;
        let gen_name = it.next().unwrap_or_default().to_string();
        if gen_name != LEGACY_GEN_NAME && !is_generation_name(&gen_name) {
            return Err(deleted_corrupt(format!(
                "bad gen_name {gen_name:?} (expected `-` or gen-<digits>)"
            )));
        }
        let epoch = parse_u64_field(it.next().unwrap_or_default(), "layout_epoch")?;
        let body_rows = parse_u64_field(it.next().unwrap_or_default(), "body_rows")?;
        let parted_crc = parse_hex_u32(it.next().unwrap_or_default(), "parted_crc")?;
        let body_crc = parse_hex_u32(it.next().unwrap_or_default(), "body_crc")?;
        let snapshot_end = parse_u64_field(it.next().unwrap_or_default(), "snapshot_end")?;
        let deleted_count = parse_u64_field(it.next().unwrap_or_default(), "deleted_count")?;
        let bitmap_len = parse_u64_field(it.next().unwrap_or_default(), "bitmap_len")?;
        let crc32c = parse_hex_u32(it.next().unwrap_or_default(), "crc32c")?;
        let codec_crc = match it.next() {
            None => 0,
            Some(field) => parse_hex_u32(field, "codec_crc")?,
        };
        if it.next().is_some() {
            return Err(deleted_corrupt(
                ".deleted line has trailing fields".to_string(),
            ));
        }
        Ok(DeletedPointer {
            txid,
            gen_name,
            layout: LayoutDesc {
                epoch,
                body_rows,
                parted_crc,
                body_crc,
                codec_crc,
            },
            snapshot_end,
            deleted_count,
            bitmap_len,
            crc32c,
        })
    }

    /// Path of the bitmap file this pointer names.
    pub fn bitmap_path(&self, partition_root: &Path) -> PathBuf {
        partition_root.join(deleted_bitmap_file_name(self.txid))
    }

    /// Atomically publish this pointer (temp + fsync + rename + dir
    /// fsync, the `atomic_write_current` discipline). The rename is
    /// the local point at which the bitmap becomes live; recovery
    /// roll-forward (§18 step 3) redoes it idempotently.
    pub fn write_atomic(&self, partition_root: &Path) -> Result<()> {
        use std::io::Write;
        let tmp = partition_root.join(".deleted.tmp");
        {
            let mut f = File::create(&tmp)?;
            f.write_all(self.to_line().as_bytes())?;
            f.sync_all()?;
        }
        fs::rename(&tmp, partition_root.join(DELETED_POINTER_FILE))?;
        // Strict: once the caller drops its journal or checkpoints the
        // record, nothing would redo a lost rename.
        sync_dir(partition_root)?;
        Ok(())
    }

    /// Read `<partition_root>/.deleted`; `Ok(None)` when absent
    /// (partition never deleted from — the common case).
    pub fn read_from(partition_root: &Path) -> Result<Option<Self>> {
        let path = partition_root.join(DELETED_POINTER_FILE);
        match fs::read_to_string(&path) {
            Ok(text) => Ok(Some(Self::parse_line(&text)?)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Error::Io(e)),
        }
    }
}

/// Outcome of validating a pointer against live partition state
/// (design §18 step 4). Inert outcomes mean "no tombstones" (the
/// intervening layout event superseded the pointer — GC it); any
/// mismatch on a *live* pointer is a hard [`Error::CorruptColumnFile`]
/// from [`validate_deleted_pointer`], never inert.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)] // recovery (task 3) consumes this
pub enum DeletedPointerState {
    /// Pointer, descriptor, bitmap length/CRC/popcount all agree.
    Live,
    /// `gen_name` != live generation: a seal/vacuum flip superseded it.
    InertGenMismatch,
    /// Layout descriptor != `.layout`: layout event intervened.
    InertLayoutMismatch,
}

/// Pure §18-step-4 validation of a committed pointer against the
/// recovered partition: gen/layout binding first (mismatch = inert,
/// not an error), then — for a live pointer — `snapshot_end <=
/// physical_rows`, bitmap length (file/pointer/`ceil(snapshot_end/8)`
/// agreement; whole mode: empty bitmap, `crc == 0`,
/// `deleted_count == snapshot_end`), CRC-32C, popcount below
/// `snapshot_end`, and zero padding bits. Any live-pointer mismatch
/// is [`Error::CorruptColumnFile`]: silently dropping the pointer
/// would resurrect acked deletions — the one unforgivable failure.
#[allow(dead_code)] // recovery (task 3) consumes this
pub fn validate_deleted_pointer(
    pointer: &DeletedPointer,
    bitmap: &[u8],
    live_gen: &str,
    layout: &LayoutDesc,
    physical_rows: u64,
) -> Result<DeletedPointerState> {
    if pointer.gen_name != live_gen {
        return Ok(DeletedPointerState::InertGenMismatch);
    }
    if pointer.layout != *layout {
        return Ok(DeletedPointerState::InertLayoutMismatch);
    }
    let corrupt = |what: String| {
        Err(deleted_corrupt(format!(
            "tx {} in live generation {live_gen}: {what}",
            pointer.txid
        )))
    };
    if pointer.snapshot_end > physical_rows {
        return corrupt(format!(
            "snapshot_end {} exceeds recovered physical rows {physical_rows}",
            pointer.snapshot_end
        ));
    }
    let snapshot_end = pointer.snapshot_end as usize;
    if pointer.bitmap_len == 0 {
        // Whole-partition mode (§5.5): no file, count by definition.
        if !bitmap.is_empty() {
            return corrupt(format!(
                "whole-mode pointer (bitmap_len 0) but bitmap has {} bytes",
                bitmap.len()
            ));
        }
        if pointer.crc32c != 0 {
            return corrupt(format!(
                "whole-mode pointer crc {:#010x} != 0",
                pointer.crc32c
            ));
        }
        if pointer.deleted_count != pointer.snapshot_end {
            return corrupt(format!(
                "whole-mode deleted_count {} != snapshot_end {}",
                pointer.deleted_count, pointer.snapshot_end
            ));
        }
        return Ok(DeletedPointerState::Live);
    }
    if bitmap.len() as u64 != pointer.bitmap_len {
        return corrupt(format!(
            "bitmap file length {} != pointer bitmap_len {}",
            bitmap.len(),
            pointer.bitmap_len
        ));
    }
    let want_len = deleted_bitmap_len(pointer.snapshot_end);
    if pointer.bitmap_len != want_len {
        return corrupt(format!(
            "bitmap_len {} != ceil(snapshot_end {} / 8) = {want_len}",
            pointer.bitmap_len, pointer.snapshot_end
        ));
    }
    let computed_crc = crc32c_fast(bitmap);
    if computed_crc != pointer.crc32c {
        return corrupt(format!(
            "bitmap CRC {computed_crc:#010x} != pointer {:#010x}",
            pointer.crc32c
        ));
    }
    // Length already pinned to ceil(snapshot_end/8); this validates
    // the padding-bit invariant and yields the popcount cross-check.
    let checked = DeletedBitmap::from_bytes(bitmap.to_vec(), snapshot_end).map_err(|e| {
        deleted_corrupt(format!(
            "tx {} in live generation {live_gen}: {e}",
            pointer.txid
        ))
    })?;
    let popcount = checked.popcount() as u64;
    if popcount != pointer.deleted_count {
        return corrupt(format!(
            "bitmap popcount {popcount} != pointer deleted_count {}",
            pointer.deleted_count
        ));
    }
    Ok(DeletedPointerState::Live)
}

/// Live tombstone state for one partition (design §4.3): immutable
/// behind `Arc`, so a query snapshot pins the exact state it started
/// with. Empty `bitmap` = whole-partition mode (every row below
/// `snapshot_end` deleted).
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(dead_code)] // seeded by task 3, read by task 4 readers
pub struct DeletedState {
    /// DELETE transaction that produced this state.
    pub txid: u64,
    /// Local generation binding (`-` = legacy gen 0).
    pub gen_name: String,
    /// Layout descriptor the bitmap's positions refer to.
    pub layout: LayoutDesc,
    /// Scan universe bound captured at statement start (§2.2).
    pub snapshot_end: usize,
    /// Bits set below `snapshot_end` (or `snapshot_end` in whole mode).
    pub deleted_count: usize,
    /// Raw bitmap bytes; empty in whole-partition mode.
    pub bitmap: Arc<[u8]>,
}

/// Load the 64 bitmap bits starting at absolute bit offset
/// `byte * 8 + shift` from raw bitmap bytes (missing tail bytes
/// read as zero). Shared by [`DeletedState::deleted_word`] and
/// [`DeletedBitmap::or_word`].
#[inline]
pub(crate) fn load_word_window(bytes: &[u8], byte: usize, shift: usize) -> u64 {
    let mut buf = [0u8; 9];
    let avail = bytes.get(byte..).map_or(0, |s| s.len().min(9));
    if avail > 0 {
        buf[..avail].copy_from_slice(&bytes[byte..byte + avail]);
    }
    let lo = u64::from_le_bytes(buf[..8].try_into().expect("8-byte window"));
    if shift == 0 {
        return lo;
    }
    let hi = u64::from_le_bytes(buf[1..9].try_into().expect("8-byte window"));
    (lo >> shift) | (hi << (8 - shift))
}

#[allow(dead_code)] // see above
impl DeletedState {
    /// Build from a *validated* pointer + bitmap bytes (validate via
    /// [`validate_deleted_pointer`] first — §18 step 4).
    pub fn from_validated(pointer: &DeletedPointer, bitmap: Vec<u8>) -> Self {
        DeletedState {
            txid: pointer.txid,
            gen_name: pointer.gen_name.clone(),
            layout: pointer.layout,
            snapshot_end: pointer.snapshot_end as usize,
            deleted_count: pointer.deleted_count as usize,
            bitmap: Arc::from(bitmap.into_boxed_slice()),
        }
    }

    /// Whether this is whole-partition mode (no bitmap file).
    pub fn is_whole_mode(&self) -> bool {
        self.bitmap.is_empty() && self.deleted_count == self.snapshot_end
    }

    /// Whether physical `row` is tombstoned.
    #[inline]
    pub fn is_deleted(&self, row: usize) -> bool {
        if row >= self.snapshot_end {
            return false;
        }
        if self.bitmap.is_empty() {
            return true; // whole mode: everything below snapshot_end
        }
        (self.bitmap[row >> 3] >> (row & 7)) & 1 == 1
    }

    /// Tombstone bits for physical rows `[start, start + 64)`: bit
    /// `j` set iff row `start + j` is deleted. Bits at or beyond
    /// `snapshot_end` are always 0. This is the word-at-a-time form
    /// the typed kernels consume (design §19 read-degradation
    /// budget): one load serves 64 rows, whole words with no
    /// tombstones run the unmodified no-delete kernel, and whole
    /// words of tombstones are skipped without touching the data
    /// columns. Handles any `start` (unaligned starts load a
    /// 9-byte window and shift).
    #[inline]
    pub fn deleted_word(&self, start: usize) -> u64 {
        if start >= self.snapshot_end {
            return 0;
        }
        let valid = (self.snapshot_end - start).min(64);
        let mask: u64 = if valid >= 64 {
            u64::MAX
        } else {
            (1u64 << valid) - 1
        };
        if self.bitmap.is_empty() {
            // Whole mode: every row below snapshot_end is deleted
            // (mirrors `is_deleted`).
            return mask;
        }
        let byte = start >> 3;
        let shift = start & 7;
        load_word_window(&self.bitmap, byte, shift) & mask
    }

    /// Tombstoned rows below `end` (design §4.4): whole mode counts
    /// `min(end, snapshot_end)`; bitmap mode popcounts the prefix.
    pub fn deleted_below(&self, end: usize) -> usize {
        let upto = end.min(self.snapshot_end);
        if self.bitmap.is_empty() {
            return upto;
        }
        let whole_words = upto / 64;
        let mut count: usize = 0;
        for chunk in self.bitmap[..whole_words * 8].as_chunks::<8>().0 {
            count += u64::from_le_bytes(*chunk).count_ones() as usize;
        }
        let tail_start = whole_words * 8;
        let whole_bytes = upto / 8;
        if whole_bytes > tail_start {
            count += self.bitmap[tail_start..whole_bytes]
                .iter()
                .map(|b| b.count_ones() as usize)
                .sum::<usize>();
        }
        let rem = upto % 8;
        if rem != 0 {
            if let Some(b) = self.bitmap.get(whole_bytes) {
                count += (b & ((1u8 << rem) - 1)).count_ones() as usize;
            }
        }
        count
    }

    /// Live rows visible to a snapshot ending at `end` (§4.4).
    pub fn live_below(&self, end: usize) -> usize {
        end.saturating_sub(self.deleted_below(end))
    }

    /// Whether any tombstone in this state falls inside `range`
    /// (design §10.2 gate): popcount of the bitmap bytes overlapping
    /// the range, with the edge bytes masked to the range. Whole mode
    /// (empty bitmap) counts every in-universe row as deleted, so a
    /// range intersecting `[0, snapshot_end)` fires.
    pub fn any_deleted_in(&self, range: Range<usize>) -> bool {
        let start = range.start.min(self.snapshot_end);
        let end = range.end.min(self.snapshot_end);
        if start >= end {
            return false;
        }
        if self.bitmap.is_empty() {
            return self.is_whole_mode();
        }
        let first_byte = start >> 3;
        let last_byte = (end - 1) >> 3;
        for byte_idx in first_byte..=last_byte {
            let Some(&byte) = self.bitmap.get(byte_idx) else {
                continue;
            };
            let mut mask = 0xFFu8;
            if byte_idx == first_byte {
                mask &= 0xFFu8 << (start & 7);
            }
            if byte_idx == last_byte {
                let rem = end & 7;
                if rem != 0 {
                    mask &= (1u8 << rem) - 1;
                }
            }
            if byte & mask != 0 {
                return true;
            }
        }
        false
    }
}

/// CRC-32C over a sealed body's *present* runs: for every symbol
/// slot with a non-empty run, in body (slot) order, a marker byte,
/// the slot's dictionary string (length-prefixed), and the run
/// length; the trailing NULL bucket contributes its own marker +
/// run length. `offsets` is a `.parted` offsets table
/// (`len == num_symbols + 2`); `symbols[i]` is the dictionary string
/// for slot `i` (missing entries hash as the empty string).
///
/// The CRC depends only on what determines physical row positions —
/// the strings actually present in the body and how many rows each
/// occupies. Unrelated dictionary entries (present in the file but
/// with an empty run, or appended after the seal) and the raw symbol
/// id numbers never enter the hash, so nodes whose dictionaries
/// differ in unreferenced entries — or that grew since the seal —
/// still derive the identical descriptor for the same sealed body,
/// while any real layout divergence (different string in a present
/// slot, different run lengths) changes it.
///
/// This run-based CRC is retained ONLY as the derivation fallback
/// for compressed generations (whose raw column bytes are not
/// directly hashable) and schema-less legacy fixtures. New seal
/// writers persist the stronger full-body content CRC
/// ([`body_content_crc`]), which also pins within-slice row order
/// and every non-cluster column value; seal-time writes and the
/// raw-generation derivation both use it, so they cannot drift
/// apart.
pub(crate) fn body_crc(offsets: &[u64], symbols: &[String]) -> u32 {
    let mut buf = Vec::new();
    if offsets.len() < 2 {
        return crc32c_fast(&buf);
    }
    let num_symbols = offsets.len() - 2;
    for slot in 0..num_symbols {
        let run = offsets[slot + 1].saturating_sub(offsets[slot]);
        if run == 0 {
            continue;
        }
        let s = symbols.get(slot).map(|s| s.as_str()).unwrap_or("");
        buf.push(0u8);
        buf.extend_from_slice(&(s.len() as u64).to_le_bytes());
        buf.extend_from_slice(s.as_bytes());
        buf.extend_from_slice(&run.to_le_bytes());
    }
    let null_run = offsets[num_symbols + 1].saturating_sub(offsets[num_symbols]);
    if null_run > 0 {
        buf.push(1u8);
        buf.extend_from_slice(&null_run.to_le_bytes());
    }
    crc32c_fast(&buf)
}

/// Full-body content CRC of a sealed generation (the `body_crc`
/// field new seal writers persist): CRC32C over every column's
/// bytes for the first `body_rows` rows, in schema order. Framing
/// per column is a `u64` segment length followed by the segment
/// bytes — fixed columns contribute `body_rows * width` bytes
/// (zero-padded when the file is short/missing, matching the
/// permuted writers' zero-row semantics); variable-numeric columns
/// contribute their offsets entries `0..=body_rows` followed by
/// the blob prefix they delimit. Post-seal tail rows past
/// `body_rows` never enter the hash.
///
/// Unlike the run-based [`body_crc`], this pins the actual values
/// at every body position: two nodes whose sealed bodies differ
/// in any byte — including a within-slice permutation the runs
/// and offsets cannot see — record different descriptors, so a
/// positional DELETE fences instead of deleting the wrong rows.
/// The permuted seal writers accumulate this same CRC while
/// writing (`crate::cluster`); this function recomputes it from a
/// finished generation for the `.layout`-absent derivation and
/// the seal heal paths, and both must agree byte-for-byte.
pub(crate) fn body_content_crc(
    storage: &Path,
    schema: &[ColumnDef],
    body_rows: u64,
) -> Result<u32> {
    use std::io::Read;
    fn hash_prefix(stream: &mut Crc32cStream, path: &Path, len: u64) -> Result<()> {
        let mut hashed: u64 = 0;
        if len > 0 {
            if let Ok(mut file) = File::open(path) {
                let mut buf = vec![0u8; 64 * 1024];
                while hashed < len {
                    let want = ((len - hashed) as usize).min(buf.len());
                    match file.read(&mut buf[..want]) {
                        Ok(0) => break,
                        Ok(n) => {
                            stream.update(&buf[..n]);
                            hashed += n as u64;
                        }
                        Err(e) => return Err(Error::Io(e)),
                    }
                }
            }
        }
        // Missing/short file bytes hash as zeros (writer semantics).
        const ZEROS: [u8; 8192] = [0u8; 8192];
        while hashed < len {
            let n = (((len - hashed) as usize).min(ZEROS.len())) as u64;
            stream.update(&ZEROS[..n as usize]);
            hashed += n;
        }
        Ok(())
    }
    let mut stream = Crc32cStream::new();
    for def in schema {
        if def.is_var_blob_storage() {
            let offsets_path = storage.join(&def.name);
            let entry_bytes = (body_rows.saturating_add(1)).saturating_mul(8);
            // Blob prefix length = offsets[body_rows] (0 when the
            // offsets file is missing/short).
            let mut blob_len: u64 = 0;
            if let Ok(mut file) = File::open(&offsets_path) {
                use std::io::{Seek, SeekFrom};
                if file
                    .seek(SeekFrom::Start(body_rows.saturating_mul(8)))
                    .is_ok()
                {
                    let mut raw = [0u8; 8];
                    if file.read_exact(&mut raw).is_ok() {
                        blob_len = u64::from_le_bytes(raw);
                    }
                }
            }
            let seg_len = entry_bytes.saturating_add(blob_len);
            stream.update(&seg_len.to_le_bytes());
            hash_prefix(&mut stream, &offsets_path, entry_bytes)?;
            let blob_path = PathBuf::from(crate::types::var_blob_file_name(
                &offsets_path.to_string_lossy(),
            ));
            hash_prefix(&mut stream, &blob_path, blob_len)?;
        } else {
            let width = def.width() as u64;
            let seg_len = body_rows.saturating_mul(width);
            stream.update(&seg_len.to_le_bytes());
            hash_prefix(&mut stream, &storage.join(&def.name), seg_len)?;
        }
    }
    Ok(stream.finish())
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
        .and_then(|data_root| fs::read(data_root.join("sym")).ok())
        .and_then(|bytes| crate::symbol::parse_sym_bytes(&bytes).ok())
        .map(|parsed| parsed.symbols)
        .unwrap_or_default()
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

/// Load and validate the live tombstone state of one partition
/// (design §18 step 4): absent pointer ⇒ `Ok(None)`; gen/layout
/// mismatch ⇒ inert (`Ok(None)`, the caller GCs the files); any
/// mismatch on a live pointer — including a missing bitmap file —
/// is [`Error::CorruptColumnFile`], never a silent `None` (that
/// would resurrect acked deletions). `physical_rows` is the
/// recovered physical row count the pointer's `snapshot_end` is
/// checked against.
/// Test / fault-injection pause inside [`load_deleted_state`] and
/// [`load_updated_state`], fired after the pointer's generation/layout
/// check and before the artifact file is read, scoped to one partition
/// root so parallel tests cannot consume each other's hook. Lets a
/// test publish a successor pointer and garbage-collect the superseded
/// artifact in exactly the window where a reader of the old pointer
/// would otherwise fail with a spurious `CorruptColumnFile` (#391).
#[cfg(any(test, feature = "fault-inject"))]
type OverlayLoadPauseHook = (PathBuf, Box<dyn FnOnce() + Send>);

#[cfg(any(test, feature = "fault-inject"))]
static OVERLAY_LOAD_PAUSE_HOOK: Mutex<Option<OverlayLoadPauseHook>> = Mutex::new(None);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API: armed by tests
pub fn set_overlay_load_pause_hook(path: PathBuf, hook: Box<dyn FnOnce() + Send>) {
    *crate::lock(&OVERLAY_LOAD_PAUSE_HOOK) = Some((path, hook));
}

#[cfg(any(test, feature = "fault-inject"))]
fn run_overlay_load_pause_hook(partition_root: &Path) {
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

/// Test pause inside [`gc_inert_overlay_artifacts`], fired after the
/// pointer reads and before the directory sweep, scoped to one
/// partition root. Lets a test race a successor publish into exactly
/// the window #435 describes (the sweep has fixed its keep-set from a
/// pointer snapshot that a concurrent DELETE/UPDATE publish then
/// supersedes).
#[cfg(any(test, feature = "fault-inject"))]
type OverlayGcPauseHook = (PathBuf, Box<dyn FnOnce() + Send>);

#[cfg(any(test, feature = "fault-inject"))]
static OVERLAY_GC_PAUSE_HOOK: Mutex<Option<OverlayGcPauseHook>> = Mutex::new(None);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API: armed by tests
pub fn set_overlay_gc_pause_hook(path: PathBuf, hook: Box<dyn FnOnce() + Send>) {
    *crate::lock(&OVERLAY_GC_PAUSE_HOOK) = Some((path, hook));
}

#[cfg(any(test, feature = "fault-inject"))]
fn run_overlay_gc_pause_hook(partition_root: &Path) {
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

pub(crate) fn load_deleted_state(
    partition_root: &Path,
    physical_rows: u64,
) -> Result<Option<Arc<DeletedState>>> {
    // #391: a successor publish (DELETE flip, seal/vacuum GC) can
    // supersede the pointer this call just read and unlink its bitmap
    // before the `fs::read` below opens it. A missing bitmap is then
    // not corruption -- the pointer it belonged to is gone -- so
    // re-read the pointer and retry when it changed or vanished (or
    // its generation/layout moved on, making it inert). A bitmap
    // still missing under the SAME live pointer is genuine corruption
    // and stays a hard `CorruptColumnFile`. Bounded retries: each
    // retry needs a whole new publish+GC to land in the same tiny
    // window again.
    for attempt in 0..8 {
        let Some(pointer) = DeletedPointer::read_from(partition_root)? else {
            return Ok(None);
        };
        let live_gen = live_generation_name(partition_root);
        let layout = current_layout_desc(partition_root)?;
        if pointer.gen_name != live_gen || pointer.layout != layout {
            return Ok(None);
        }
        #[cfg(any(test, feature = "fault-inject"))]
        run_overlay_load_pause_hook(partition_root);
        let bitmap = if pointer.bitmap_len == 0 {
            Vec::new()
        } else {
            match fs::read(pointer.bitmap_path(partition_root)) {
                Ok(bytes) => bytes,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    match DeletedPointer::read_from(partition_root)? {
                        None => continue,
                        Some(current) if current != pointer => continue,
                        Some(_) => {
                            let now_gen = live_generation_name(partition_root);
                            let now_layout = current_layout_desc(partition_root)?;
                            if pointer.gen_name != now_gen || pointer.layout != now_layout {
                                return Ok(None);
                            }
                            if attempt + 1 >= 8 {
                                return Err(deleted_corrupt(format!(
                                    "tx {} bitmap file {} missing for live pointer in generation {live_gen}",
                                    pointer.txid,
                                    deleted_bitmap_file_name(pointer.txid)
                                )));
                            }
                            continue;
                        }
                    }
                }
                Err(e) => return Err(Error::Io(e)),
            }
        };
        return match validate_deleted_pointer(&pointer, &bitmap, &live_gen, &layout, physical_rows)?
        {
            DeletedPointerState::Live => Ok(Some(Arc::new(DeletedState::from_validated(
                &pointer, bitmap,
            )))),
            DeletedPointerState::InertGenMismatch | DeletedPointerState::InertLayoutMismatch => {
                Ok(None)
            }
        };
    }
    Err(deleted_corrupt(
        ".deleted pointer kept changing during load; retry the statement".into(),
    ))
}

/// [`load_deleted_state`] with a pointer-compare fast path for
/// read-only refresh (§4.3): when the on-disk pointer still describes
/// `cached` exactly (txid, gen, layout, counts, bitmap length and
/// CRC) and the cached state still fits `physical_rows`, the cached
/// `Arc` is reused without re-reading the bitmap; anything else
/// falls through to a full validated load.
pub(crate) fn load_deleted_state_cached(
    partition_root: &Path,
    physical_rows: u64,
    cached: Option<&Arc<DeletedState>>,
) -> Result<Option<Arc<DeletedState>>> {
    let Some(pointer) = DeletedPointer::read_from(partition_root)? else {
        return Ok(None);
    };
    if let Some(state) = cached {
        let cached_crc = if state.bitmap.is_empty() {
            0
        } else {
            crc32c_fast(&state.bitmap)
        };
        if state.txid == pointer.txid
            && state.gen_name == pointer.gen_name
            && state.layout == pointer.layout
            && state.snapshot_end as u64 == pointer.snapshot_end
            && state.deleted_count as u64 == pointer.deleted_count
            && state.bitmap.len() as u64 == pointer.bitmap_len
            && cached_crc == pointer.crc32c
            && pointer.snapshot_end <= physical_rows
        {
            return Ok(Some(Arc::clone(state)));
        }
    }
    load_deleted_state(partition_root, physical_rows)
}

// ---------------------------------------------------------------------------
// UPDATE overlay (see the UPDATE design notes): sparse per-cell patches held
// above the physical column files, published by one `.updated` pointer
// per partition exactly like tombstones. The types below mirror the
// Deleted* family field-for-field; a patch file carries, per patched
// column, sorted row positions and the replacement cells (raw fixed
// width bytes, or length-prefixed variable-numeric blob records).
// ---------------------------------------------------------------------------

fn updated_corrupt(what: String) -> Error {
    Error::CorruptColumnFile(format!(".updated: {what}"))
}

/// File name of a published-candidate patch file (UPDATE design §4.1).
pub(crate) fn updated_patch_file_name(txid: u64) -> String {
    format!(".upd-{txid}.bin")
}

/// File name of patch staging for `txid` (never visible, never
/// referenced by a pointer).
pub(crate) fn updated_patch_staging_name(txid: u64) -> String {
    format!(".upd-{txid}.bin.tmp")
}

/// Write a patch file durably for the pointer flip (staging `.tmp`,
/// fsync, rename, dir fsync — all before the commit marker).
#[allow(dead_code)] // test-seed helper now that publishers stage+rename in two steps
pub(crate) fn write_updated_patch_file(
    partition_root: &Path,
    txid: u64,
    bytes: &[u8],
) -> Result<PathBuf> {
    stage_updated_patch_file(partition_root, txid, bytes)?;
    rename_staged_updated_patch_file(partition_root, txid)?;
    Ok(partition_root.join(updated_patch_file_name(txid)))
}

/// Write + fsync the staging patch `.upd-<txid>.bin.tmp` (+ dir
/// sync), WITHOUT renaming it to the final `.upd-<txid>.bin`.
/// UPDATE twin of [`stage_deleted_bitmap`] (#435 review round 2).
pub(crate) fn stage_updated_patch_file(
    partition_root: &Path,
    txid: u64,
    bytes: &[u8],
) -> Result<PathBuf> {
    use std::io::Write;
    let staging = partition_root.join(updated_patch_staging_name(txid));
    {
        let mut f = File::create(&staging)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    sync_dir(partition_root)?;
    Ok(staging)
}

/// Rename a staged patch file to its final name + dir sync.
/// Callers hold the partition writer guard.
pub(crate) fn rename_staged_updated_patch_file(partition_root: &Path, txid: u64) -> Result<()> {
    let staging = partition_root.join(updated_patch_staging_name(txid));
    let target = partition_root.join(updated_patch_file_name(txid));
    fs::rename(&staging, &target)?;
    sync_dir(partition_root)?;
    Ok(())
}

/// Publish a staged patch file under the writer guard (rename, or
/// re-stage from `bytes` if a concurrent sweep took the staging
/// file). UPDATE twin of [`publish_staged_deleted_bitmap`].
pub(crate) fn publish_staged_updated_patch_file(
    partition_root: &Path,
    txid: u64,
    bytes: &[u8],
) -> Result<()> {
    let staging = partition_root.join(updated_patch_staging_name(txid));
    let target = partition_root.join(updated_patch_file_name(txid));
    match fs::rename(&staging, &target) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if target.is_file() {
                Ok(())
            } else {
                stage_updated_patch_file(partition_root, txid, bytes)?;
                fs::rename(&staging, &target)?;
                Ok(())
            }
        }
        Err(e) => Err(e.into()),
    }
    // No directory sync here (see `publish_staged_deleted_bitmap`).
}

/// Encode successor patches into the `.upd-<txid>.bin` image:
/// `[magic "ESUP"][version u32][count u32]` then per patch
/// `[name_len u32][name][width u32][n u32][positions u32×n]
/// [cells_len u32][cells]` (`width == 0` marks a variable-numeric
/// patch whose cells are `[record_len u32][record]×n`).
pub(crate) fn encode_updated_patches(patches: &[UpdatedColumnPatch]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(b"ESUP");
    out.extend_from_slice(&1u32.to_le_bytes());
    out.extend_from_slice(&(patches.len() as u32).to_le_bytes());
    for p in patches {
        out.extend_from_slice(&(p.name.len() as u32).to_le_bytes());
        out.extend_from_slice(p.name.as_bytes());
        out.extend_from_slice(&p.width.to_le_bytes());
        out.extend_from_slice(&(p.positions.len() as u32).to_le_bytes());
        for &pos in p.positions.iter() {
            out.extend_from_slice(&pos.to_le_bytes());
        }
        out.extend_from_slice(&(p.cells.len() as u32).to_le_bytes());
        out.extend_from_slice(&p.cells);
    }
    out
}

/// Decode a patch file image, validating structure and that positions
/// are strictly increasing and below `snapshot_end`.
pub(crate) fn decode_updated_patches(
    bytes: &[u8],
    snapshot_end: u64,
) -> Result<Vec<UpdatedColumnPatch>> {
    let corrupt = |what: String| updated_corrupt(format!("patch file: {what}"));
    let mut pos = 0usize;
    let take = |pos: &mut usize, n: usize| -> Result<&[u8]> {
        let end = pos
            .checked_add(n)
            .ok_or_else(|| corrupt("offset overflow".into()))?;
        let slice = bytes
            .get(*pos..end)
            .ok_or_else(|| corrupt("truncated patch file".into()))?;
        *pos = end;
        Ok(slice)
    };
    let take_u32 = |pos: &mut usize| -> Result<u32> {
        Ok(u32::from_le_bytes(
            take(pos, 4)?.try_into().expect("4 bytes"),
        ))
    };
    if take(&mut pos, 4)? != b"ESUP" {
        return Err(corrupt("bad magic".into()));
    }
    let version = take_u32(&mut pos)?;
    if version != 1 {
        return Err(corrupt(format!(
            "unsupported patch format version {version}"
        )));
    }
    let count = take_u32(&mut pos)? as usize;
    if count > 10_000 {
        return Err(corrupt(format!("patch count {count} out of range")));
    }
    let mut patches = Vec::with_capacity(count);
    for _ in 0..count {
        let name_len = take_u32(&mut pos)? as usize;
        let name = String::from_utf8(take(&mut pos, name_len)?.to_vec())
            .map_err(|_| corrupt("column name is not UTF-8".into()))?;
        if name.is_empty() {
            return Err(corrupt("empty column name".into()));
        }
        let width = take_u32(&mut pos)?;
        let n = take_u32(&mut pos)? as usize;
        let raw_positions = take(
            &mut pos,
            n.checked_mul(4)
                .ok_or_else(|| corrupt("n overflow".into()))?,
        )?;
        let mut positions = Vec::with_capacity(n);
        let mut prev: Option<u32> = None;
        for chunk in raw_positions.as_chunks::<4>().0 {
            let p = u32::from_le_bytes(*chunk);
            if u64::from(p) >= snapshot_end {
                return Err(corrupt(format!(
                    "patch position {p} >= snapshot_end {snapshot_end}"
                )));
            }
            if prev.is_some_and(|q| q >= p) {
                return Err(corrupt("patch positions not strictly increasing".into()));
            }
            prev = Some(p);
            positions.push(p);
        }
        let cells_len = take_u32(&mut pos)? as usize;
        let cells = take(&mut pos, cells_len)?.to_vec();
        if width == 0 {
            // Variable tier: exactly n length-prefixed records must
            // consume the cells image.
            let mut at = 0usize;
            for _ in 0..n {
                let len_bytes: [u8; 4] = cells
                    .get(at..at + 4)
                    .and_then(|s| s.try_into().ok())
                    .ok_or_else(|| corrupt("variable patch cells truncated".into()))?;
                at += 4 + u32::from_le_bytes(len_bytes) as usize;
                if at > cells.len() {
                    return Err(corrupt("variable patch record overruns cells".into()));
                }
            }
            if at != cells.len() {
                return Err(corrupt("variable patch cells have trailing bytes".into()));
            }
        } else if cells_len != n * width as usize {
            return Err(corrupt(format!(
                "fixed patch cells_len {cells_len} != n {n} × width {width}"
            )));
        }
        patches.push(UpdatedColumnPatch {
            name,
            width,
            positions: Arc::from(positions.into_boxed_slice()),
            cells: Arc::from(cells.into_boxed_slice()),
        });
    }
    if pos != bytes.len() {
        return Err(corrupt("trailing bytes after patches".into()));
    }
    Ok(patches)
}

/// One patched column of an [`UpdatedState`]: replacement cells for
/// the rows in `positions` (sorted, strictly increasing). `width` is
/// the fixed cell width in bytes, or `0` for a variable-numeric patch
/// whose `cells` are `[record_len u32][record]` concatenated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdatedColumnPatch {
    /// Schema column name.
    pub name: String,
    /// Fixed cell width in bytes; `0` = variable numeric.
    pub width: u32,
    /// Patched physical row positions, strictly increasing.
    pub positions: Arc<[u32]>,
    /// Replacement cells (see above).
    pub cells: Arc<[u8]>,
}

impl UpdatedColumnPatch {
    /// Build a patch (positions must already be sorted unique — the
    /// executor builds them in scan order, decoded files are validated).
    pub fn new(name: String, width: u32, positions: Vec<u32>, cells: Vec<u8>) -> Self {
        UpdatedColumnPatch {
            name,
            width,
            positions: Arc::from(positions.into_boxed_slice()),
            cells: Arc::from(cells.into_boxed_slice()),
        }
    }

    /// Number of patched cells.
    pub fn len(&self) -> usize {
        self.positions.len()
    }

    /// Whether the patch is empty.
    pub fn is_empty(&self) -> bool {
        self.positions.is_empty()
    }

    /// Replacement cell bytes for `row` (fixed-width patches only).
    pub fn patched_cell(&self, row: u32) -> Option<&[u8]> {
        if self.width == 0 {
            return None;
        }
        let idx = self.positions.binary_search(&row).ok()?;
        let w = self.width as usize;
        self.cells.get(idx * w..idx * w + w)
    }

    /// `(row, record bytes)` pairs for a variable-numeric patch.
    pub fn var_records(&self) -> Vec<(u32, &[u8])> {
        let mut out = Vec::with_capacity(self.positions.len());
        let mut at = 0usize;
        for &row in self.positions.iter() {
            let Some(len_bytes) = self.cells.get(at..at + 4) else {
                break;
            };
            let len = u32::from_le_bytes(len_bytes.try_into().expect("4 bytes")) as usize;
            at += 4;
            let Some(rec) = self.cells.get(at..at + len) else {
                break;
            };
            out.push((row, rec));
            at += len;
        }
        out
    }
}

/// The `.updated` pointer (UPDATE design §4.1): one space-separated
/// line naming the live patch file, its layout binding, patch count,
/// file length and CRC-32C cross-checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdatedPointer {
    /// UPDATE transaction that produced this patch file.
    pub txid: u64,
    /// Local generation binding (`-` = legacy gen 0).
    pub gen_name: String,
    /// Layout descriptor the patch positions refer to.
    pub layout: LayoutDesc,
    /// Scan universe bound: positions are always `< snapshot_end`.
    pub snapshot_end: u64,
    /// Number of patched columns in the patch file.
    pub patch_count: u64,
    /// Byte length of `.upd-<txid>.bin`.
    pub file_len: u64,
    /// CRC-32C of the patch file bytes.
    pub crc32c: u32,
}

impl UpdatedPointer {
    /// Pointer for a patch file image: length/count/CRC are derived
    /// from `patches` + `bytes` so the cross-checks cannot drift.
    pub fn from_patches(
        txid: u64,
        gen_name: String,
        layout: LayoutDesc,
        snapshot_end: u64,
        patches: &[UpdatedColumnPatch],
        bytes: &[u8],
    ) -> Self {
        UpdatedPointer {
            txid,
            gen_name,
            layout,
            snapshot_end,
            patch_count: patches.len() as u64,
            file_len: bytes.len() as u64,
            crc32c: crc32c_fast(bytes),
        }
    }

    /// Canonical pointer line (optional trailing `codec_crc` exactly
    /// for compressed generations, as in `.deleted`).
    pub fn to_line(&self) -> String {
        let codec_suffix = if self.layout.codec_crc != 0 {
            format!(" {:08x}", self.layout.codec_crc)
        } else {
            String::new()
        };
        format!(
            "v1 {} {} {} {} {:08x} {:08x} {} {} {} {:08x}{}\n",
            self.txid,
            self.gen_name,
            self.layout.epoch,
            self.layout.body_rows,
            self.layout.parted_crc,
            self.layout.body_crc,
            self.snapshot_end,
            self.patch_count,
            self.file_len,
            self.crc32c,
            codec_suffix
        )
    }

    /// Parse a pointer line (malformed = `CorruptColumnFile`, never a
    /// silent drop — that would resurrect pre-update values).
    pub fn parse_line(text: &str) -> Result<Self> {
        let mut it = text.split_whitespace();
        let version = it.next().unwrap_or_default();
        if version != "v1" {
            return Err(updated_corrupt(format!(
                "bad .updated version {version:?} (expected v1)"
            )));
        }
        let txid = parse_u64_field(it.next().unwrap_or_default(), "txid")?;
        let gen_name = it.next().unwrap_or_default().to_string();
        if gen_name != LEGACY_GEN_NAME && !is_generation_name(&gen_name) {
            return Err(updated_corrupt(format!(
                "bad gen_name {gen_name:?} (expected `-` or gen-<digits>)"
            )));
        }
        let epoch = parse_u64_field(it.next().unwrap_or_default(), "layout_epoch")?;
        let body_rows = parse_u64_field(it.next().unwrap_or_default(), "body_rows")?;
        let parted_crc = parse_hex_u32(it.next().unwrap_or_default(), "parted_crc")?;
        let body_crc = parse_hex_u32(it.next().unwrap_or_default(), "body_crc")?;
        let snapshot_end = parse_u64_field(it.next().unwrap_or_default(), "snapshot_end")?;
        let patch_count = parse_u64_field(it.next().unwrap_or_default(), "patch_count")?;
        let file_len = parse_u64_field(it.next().unwrap_or_default(), "file_len")?;
        let crc32c = parse_hex_u32(it.next().unwrap_or_default(), "crc32c")?;
        let codec_crc = match it.next() {
            None => 0,
            Some(field) => parse_hex_u32(field, "codec_crc")?,
        };
        if it.next().is_some() {
            return Err(updated_corrupt(
                ".updated line has trailing fields".to_string(),
            ));
        }
        Ok(UpdatedPointer {
            txid,
            gen_name,
            layout: LayoutDesc {
                epoch,
                body_rows,
                parted_crc,
                body_crc,
                codec_crc,
            },
            snapshot_end,
            patch_count,
            file_len,
            crc32c,
        })
    }

    /// Path of the patch file this pointer names.
    pub fn patch_path(&self, partition_root: &Path) -> PathBuf {
        partition_root.join(updated_patch_file_name(self.txid))
    }

    /// Atomically publish this pointer (temp + fsync + rename + dir fsync).
    pub fn write_atomic(&self, partition_root: &Path) -> Result<()> {
        use std::io::Write;
        let tmp = partition_root.join(".updated.tmp");
        {
            let mut f = File::create(&tmp)?;
            f.write_all(self.to_line().as_bytes())?;
            f.sync_all()?;
        }
        fs::rename(&tmp, partition_root.join(UPDATED_POINTER_FILE))?;
        sync_dir(partition_root)?;
        Ok(())
    }

    /// Read `<partition_root>/.updated`; `Ok(None)` when absent.
    pub fn read_from(partition_root: &Path) -> Result<Option<Self>> {
        let path = partition_root.join(UPDATED_POINTER_FILE);
        match fs::read_to_string(&path) {
            Ok(text) => Ok(Some(Self::parse_line(&text)?)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Error::Io(e)),
        }
    }
}

/// Outcome of validating an `.updated` pointer (mirrors
/// [`DeletedPointerState`]): inert means a layout event superseded the
/// overlay (GC it); any mismatch on a *live* pointer is hard corruption.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdatedPointerState {
    /// Pointer, descriptor, file length/CRC all agree.
    Live,
    /// `gen_name` != live generation.
    InertGenMismatch,
    /// Layout descriptor != live descriptor.
    InertLayoutMismatch,
}

/// Validate a committed `.updated` pointer against live state.
pub fn validate_updated_pointer(
    pointer: &UpdatedPointer,
    file_bytes: &[u8],
    live_gen: &str,
    layout: &LayoutDesc,
    physical_rows: u64,
) -> Result<UpdatedPointerState> {
    if pointer.gen_name != live_gen {
        return Ok(UpdatedPointerState::InertGenMismatch);
    }
    if pointer.layout != *layout {
        return Ok(UpdatedPointerState::InertLayoutMismatch);
    }
    let corrupt = |what: String| {
        Err(updated_corrupt(format!(
            "tx {} in live generation {live_gen}: {what}",
            pointer.txid
        )))
    };
    if pointer.snapshot_end > physical_rows {
        return corrupt(format!(
            "snapshot_end {} exceeds recovered physical rows {physical_rows}",
            pointer.snapshot_end
        ));
    }
    if file_bytes.len() as u64 != pointer.file_len {
        return corrupt(format!(
            "patch file length {} != pointer file_len {}",
            file_bytes.len(),
            pointer.file_len
        ));
    }
    let computed_crc = crc32c_fast(file_bytes);
    if computed_crc != pointer.crc32c {
        return corrupt(format!(
            "patch file CRC {computed_crc:#010x} != pointer {:#010x}",
            pointer.crc32c
        ));
    }
    Ok(UpdatedPointerState::Live)
}

/// Live UPDATE overlay for one partition (UPDATE design §4.3):
/// immutable behind `Arc`, so a query snapshot pins the exact state it
/// started with. Positions are physical rows under `layout`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdatedState {
    /// UPDATE transaction that produced this state.
    pub txid: u64,
    /// Local generation binding (`-` = legacy gen 0).
    pub gen_name: String,
    /// Layout descriptor the positions refer to.
    pub layout: LayoutDesc,
    /// Scan universe bound captured at statement start.
    pub snapshot_end: usize,
    /// Patch file byte length (pointer cross-check, cached fast path).
    pub file_len: u64,
    /// Patch file CRC-32C (pointer cross-check, cached fast path).
    pub file_crc32c: u32,
    /// Per-column successor patches (merged over any predecessor).
    pub patches: Vec<UpdatedColumnPatch>,
}

impl UpdatedState {
    /// Build from a *validated* pointer + decoded patches.
    pub fn from_validated(pointer: &UpdatedPointer, patches: Vec<UpdatedColumnPatch>) -> Self {
        UpdatedState {
            txid: pointer.txid,
            gen_name: pointer.gen_name.clone(),
            layout: pointer.layout,
            snapshot_end: pointer.snapshot_end as usize,
            file_len: pointer.file_len,
            file_crc32c: pointer.crc32c,
            patches,
        }
    }

    /// Index of the patch for column `name`, if any.
    pub fn patch_index(&self, name: &str) -> Option<usize> {
        self.patches.iter().position(|p| p.name == name)
    }

    /// Whether this overlay patches column `name`.
    pub fn patches_column(&self, name: &str) -> bool {
        self.patch_index(name).is_some()
    }

    /// Replacement cell bytes for (`name`, `row`) in a fixed-width patch.
    pub fn patched_cell(&self, name: &str, row: u32) -> Option<&[u8]> {
        let ord = self.patch_index(name)?;
        self.patches[ord].patched_cell(row)
    }
}

/// Encode sparse typed `values` (aligned with `positions`) into raw
/// patch cells for `def`: fixed-width little-endian cells, or
/// `[len u32][record]` concatenated for the variable tier (empty
/// record = NULL). Symbol columns take pre-interned local ids
/// (`symbol_ids`, same length); other variants must match `def`
/// exactly — a mismatch is a corrupt patch, never a silent skip.
/// Returns `(width, cells)` for [`UpdatedColumnPatch::new`].
pub(crate) fn patch_cells_from_values(
    def: &ColumnDef,
    values: &crate::types::ColumnData,
    symbol_ids: Option<&[u32]>,
) -> Result<(u32, Vec<u8>)> {
    use crate::types::ColumnData;
    let bad = |what: &str| {
        Error::CorruptColumnFile(format!("UPDATE patch for column {:?}: {what}", def.name))
    };
    if def.is_var_blob_storage() {
        // Patch cells: `[len u32][record]` per value, len 0 = NULL.
        // Text-var records are the tagged blob records (empty string
        // = the 1-byte tag record, never len 0).
        let mut cells = Vec::new();
        if def.is_text_var_column() {
            let ColumnData::SymbolStr(vals) = values else {
                return Err(bad("values are not text strings"));
            };
            let mut record: Vec<u8> = Vec::new();
            for v in vals {
                match v {
                    None => cells.extend_from_slice(&0u32.to_le_bytes()),
                    Some(s) => {
                        record.clear();
                        crate::types::text_var_encode(Some(s), &mut record);
                        cells.extend_from_slice(&(record.len() as u32).to_le_bytes());
                        cells.extend_from_slice(&record);
                    }
                }
            }
        } else {
            let ColumnData::NumericVar(vals) = values else {
                return Err(bad("values are not the variable numeric tier"));
            };
            for v in vals {
                match v {
                    None => cells.extend_from_slice(&0u32.to_le_bytes()),
                    Some(d) => {
                        let blob = d.to_var_blob();
                        cells.extend_from_slice(&(blob.len() as u32).to_le_bytes());
                        cells.extend_from_slice(&blob);
                    }
                }
            }
        }
        return Ok((0, cells));
    }
    let width = def.width() as u32;
    let mut cells = Vec::with_capacity(values.len() * width as usize);
    match (def.ty, values) {
        (ColumnType::Bool, ColumnData::Bool(v)) => {
            for &b in v {
                cells.push(b);
            }
        }
        (ColumnType::Short, ColumnData::Short(v)) => {
            for &x in v {
                cells.extend_from_slice(&x.to_le_bytes());
            }
        }
        (ColumnType::Int, ColumnData::Int(v)) => {
            for &x in v {
                cells.extend_from_slice(&x.to_le_bytes());
            }
        }
        (ColumnType::Long, ColumnData::Long(v)) => {
            for &x in v {
                cells.extend_from_slice(&x.to_le_bytes());
            }
        }
        (ColumnType::Real, ColumnData::Real(v)) => {
            for &x in v {
                cells.extend_from_slice(&x.to_le_bytes());
            }
        }
        (ColumnType::Float, ColumnData::Float(v)) => {
            for &x in v {
                cells.extend_from_slice(&x.to_le_bytes());
            }
        }
        (ColumnType::Symbol, ColumnData::Symbol(v)) => {
            for &x in v {
                cells.extend_from_slice(&x.to_le_bytes());
            }
        }
        (ColumnType::Symbol, ColumnData::SymbolStr(_)) => {
            let ids = symbol_ids.ok_or_else(|| bad("symbol values without interned ids"))?;
            if ids.len() != values.len() {
                return Err(bad("symbol ids length mismatch"));
            }
            for &x in ids {
                cells.extend_from_slice(&x.to_le_bytes());
            }
        }
        (ColumnType::Timestamp, ColumnData::Timestamp(v)) => {
            for &x in v {
                cells.extend_from_slice(&x.to_le_bytes());
            }
        }
        (ColumnType::Numeric, ColumnData::Numeric8(v)) => {
            for &x in v {
                cells.extend_from_slice(&x.to_le_bytes());
            }
        }
        (ColumnType::Numeric, ColumnData::Numeric16(v)) => {
            for &x in v {
                cells.extend_from_slice(&x.to_le_bytes());
            }
        }
        (ColumnType::Uuid, ColumnData::Uuid(v)) => {
            for x in v {
                cells.extend_from_slice(x.as_bytes());
            }
        }
        _ => return Err(bad("values variant does not match the column type")),
    }
    Ok((width, cells))
}

/// Validate decoded patches against a schema: every name must be a
/// schema column and every width must match the column's storage
/// (`0` exactly for variable numerics).
pub(crate) fn validate_updated_patches_against_schema(
    patches: &[UpdatedColumnPatch],
    schema: &[ColumnDef],
) -> Result<()> {
    for p in patches {
        let def = schema.iter().find(|d| d.name == p.name).ok_or_else(|| {
            updated_corrupt(format!(
                "patch names unknown column {:?} (not in schema)",
                p.name
            ))
        })?;
        let want = if def.is_var_blob_storage() {
            0
        } else {
            def.width() as u32
        };
        if p.width != want {
            return Err(updated_corrupt(format!(
                "patch for column {:?} has width {} but schema width is {want}",
                p.name, p.width
            )));
        }
    }
    Ok(())
}

/// Load and validate the live UPDATE overlay of one partition:
/// absent pointer ⇒ `Ok(None)`; gen/layout mismatch ⇒ inert
/// `Ok(None)`; any mismatch on a live pointer (missing/short patch
/// file, bad CRC, unknown column, position out of universe) is
/// [`Error::CorruptColumnFile`], never a silent `None`.
pub(crate) fn load_updated_state(
    partition_root: &Path,
    physical_rows: u64,
    schema: &[ColumnDef],
) -> Result<Option<Arc<UpdatedState>>> {
    // #391 (updated twin): same publish+GC race as
    // `load_deleted_state` -- a missing patch file under a superseded
    // pointer is not corruption; retry against the successor. Still
    // missing under the same live pointer stays a hard error.
    for attempt in 0..8 {
        let Some(pointer) = UpdatedPointer::read_from(partition_root)? else {
            return Ok(None);
        };
        let live_gen = live_generation_name(partition_root);
        let layout = current_layout_desc(partition_root)?;
        if pointer.gen_name != live_gen || pointer.layout != layout {
            return Ok(None);
        }
        #[cfg(any(test, feature = "fault-inject"))]
        run_overlay_load_pause_hook(partition_root);
        let bytes = match fs::read(pointer.patch_path(partition_root)) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                match UpdatedPointer::read_from(partition_root)? {
                    None => continue,
                    Some(current) if current != pointer => continue,
                    Some(_) => {
                        let now_gen = live_generation_name(partition_root);
                        let now_layout = current_layout_desc(partition_root)?;
                        if pointer.gen_name != now_gen || pointer.layout != now_layout {
                            return Ok(None);
                        }
                        if attempt + 1 >= 8 {
                            return Err(updated_corrupt(format!(
                                "tx {} patch file {} missing for live pointer in generation {live_gen}",
                                pointer.txid,
                                updated_patch_file_name(pointer.txid)
                            )));
                        }
                        continue;
                    }
                }
            }
            Err(e) => return Err(Error::Io(e)),
        };
        match validate_updated_pointer(&pointer, &bytes, &live_gen, &layout, physical_rows)? {
            UpdatedPointerState::Live => {}
            UpdatedPointerState::InertGenMismatch | UpdatedPointerState::InertLayoutMismatch => {
                return Ok(None);
            }
        }
        let patches = decode_updated_patches(&bytes, pointer.snapshot_end)?;
        if patches.len() as u64 != pointer.patch_count {
            return Err(updated_corrupt(format!(
                "tx {} patch file holds {} patches but pointer patch_count is {}",
                pointer.txid,
                patches.len(),
                pointer.patch_count
            )));
        }
        validate_updated_patches_against_schema(&patches, schema)?;
        return Ok(Some(Arc::new(UpdatedState::from_validated(
            &pointer, patches,
        ))));
    }
    Err(updated_corrupt(
        ".updated pointer kept changing during load; retry the statement".into(),
    ))
}

/// [`load_updated_state`] with a pointer-compare fast path for
/// read-only refresh (mirrors `load_deleted_state_cached`).
pub(crate) fn load_updated_state_cached(
    partition_root: &Path,
    physical_rows: u64,
    schema: &[ColumnDef],
    cached: Option<&Arc<UpdatedState>>,
) -> Result<Option<Arc<UpdatedState>>> {
    let Some(pointer) = UpdatedPointer::read_from(partition_root)? else {
        return Ok(None);
    };
    if let Some(state) = cached {
        if state.txid == pointer.txid
            && state.gen_name == pointer.gen_name
            && state.layout == pointer.layout
            && state.snapshot_end as u64 == pointer.snapshot_end
            && state.patches.len() as u64 == pointer.patch_count
            && state.file_len == pointer.file_len
            && state.file_crc32c == pointer.crc32c
            && pointer.snapshot_end <= physical_rows
        {
            return Ok(Some(Arc::clone(state)));
        }
    }
    load_updated_state(partition_root, physical_rows, schema)
}

/// Live row count of a partition directory (min over column files in
/// the live generation; missing directory/file counts as 0).
pub(crate) fn live_partition_rows(partition_root: &Path, schema: &[ColumnDef]) -> usize {
    if !partition_root.is_dir() {
        return 0;
    }
    let storage = resolve_storage_dir(partition_root);
    // R1: a compressed live generation reports its manifest rows;
    // encoded column files are absent, so file-length derivation
    // would wrongly report 0.
    if let Ok(Some(plan)) = CompressionPlan::load(&storage, schema) {
        return plan.rows_usize();
    }
    let mut min = usize::MAX;
    for def in schema {
        let count = match fs::metadata(storage.join(&def.name)) {
            Ok(meta) => {
                if def.is_var_blob_storage() {
                    var_rows_and_partial(meta.len()).0
                } else {
                    (meta.len() / def.width() as u64) as usize
                }
            }
            Err(_) => return 0,
        };
        min = min.min(count);
    }
    if min == usize::MAX {
        0
    } else {
        min
    }
}

/// Whether `path` is a complete segment file for `def`: a regular
/// file decoding to a whole number of rows (partial tail bytes are
/// not complete), and for the variable tier a companion blob holding
/// exactly the bytes the segment's final offset claims (the same
/// completeness the zero-copy merge check applies).
fn segment_file_is_complete(path: &Path, def: &ColumnDef) -> bool {
    let Ok(meta) = fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }
    if def.is_var_blob_storage() {
        if meta.len() < 8 || meta.len() % 8 != 0 {
            return false;
        }
        let rows = meta.len() / 8 - 1;
        let blob_path = PathBuf::from(crate::types::var_blob_file_name(&path.to_string_lossy()));
        let Ok(blob_meta) = fs::metadata(&blob_path) else {
            return false;
        };
        var_blob_len_at(path, &blob_path, rows).is_ok_and(|off| off == blob_meta.len())
    } else {
        let width = def.width() as u64;
        width > 0 && meta.len() > 0 && meta.len() % width == 0
    }
}

/// #287 (round 3): the COPY-commit rollback shape — every live
/// column flagged in `missing` (parallel to `schema`) has its
/// complete segment file `.seg-<txid>--<column>` in the partition
/// root (the columns not yet renamed into the live generation, or
/// renamed back by `rollback_segment_rename`) AND that same txid's
/// allocated-start meta `.seg-<txid>--start` exists. Only the
/// rolling-back transaction's own txid legitimizes the shape:
/// stale segments of another txid, segments of mixed txids, and
/// segments without the start meta never do (round 2 accepted any
/// txid per column, which let leftover COPY staging silently cut a
/// torn live generation). Callers without a rolling-back txid
/// (`None`) get no legitimization at all: any flagged missing
/// column makes this `false`.
/// Evidence that the rolling-back transaction allocated its Segment
/// start in THIS partition (#287 round 4). Two sources, never mixed:
///
/// - `MetaFile(txid)`: the standalone (journal-mode) frontend wrote
///   `.seg-<txid>--start` at allocation time
///   (`tx_allocate_segment_start`, unchanged). The file must exist in
///   this partition root.
/// - `CommitRecord { txid, start_row }`: the replicated apply path
///   carries the allocated start durably in the Raft/WAL commit
///   record (`TxPartitionCommit::start_row`, recorded by the frontend
///   under commit serialization; WAL replay after a restart supplies
///   the same value from the record). No meta file is written or read
///   on that path (round 3's per-commit meta fsync was a replicated
///   COPY speed regression); the proof legitimizes only a rollback to
///   exactly that recorded start (`start_row == keep_rows`).
#[derive(Clone, Copy)]
pub(crate) enum SegmentRollbackProof {
    MetaFile(u64),
    CommitRecord { txid: u64, start_row: u64 },
}

impl SegmentRollbackProof {
    fn txid(self) -> u64 {
        match self {
            SegmentRollbackProof::MetaFile(txid) => txid,
            SegmentRollbackProof::CommitRecord { txid, .. } => txid,
        }
    }
}

#[allow(dead_code)] // meta-file wrapper: product sites call the _proof form directly; kept for tests/probes mirroring the standalone path
pub(crate) fn missing_columns_have_complete_segments(
    partition_root: &Path,
    schema: &[ColumnDef],
    missing: &[bool],
    rollback_txid: Option<u64>,
) -> bool {
    missing_columns_have_complete_segments_proof(
        partition_root,
        schema,
        missing,
        rollback_txid.map(SegmentRollbackProof::MetaFile),
        0,
    )
}

pub(crate) fn missing_columns_have_complete_segments_proof(
    partition_root: &Path,
    schema: &[ColumnDef],
    missing: &[bool],
    proof: Option<SegmentRollbackProof>,
    keep_rows: u64,
) -> bool {
    if !missing.iter().any(|m| *m) {
        return true;
    }
    let Some(proof) = proof else {
        return false;
    };
    let txid = proof.txid();
    let allocated = match proof {
        SegmentRollbackProof::MetaFile(_) => {
            partition_root.join(seg_start_file_name(txid)).is_file()
        }
        SegmentRollbackProof::CommitRecord { start_row, .. } => start_row == keep_rows,
    };
    if !allocated {
        return false;
    }
    for (def, is_missing) in schema.iter().zip(missing.iter()) {
        if !is_missing {
            continue;
        }
        let seg = partition_root.join(seg_file_name(txid, &def.name));
        if !segment_file_is_complete(&seg, def) {
            return false;
        }
    }
    true
}

/// Truncate every live-generation column file of a partition to at
/// most `keep_rows` rows (`set_len` + fsync per shortened file).
/// Returns the row count actually present afterwards (the min
/// across columns, capped at `keep_rows`; a missing partition is a
/// no-op returning 0). File-level abort/redo primitive for atomic
/// COPY tails (design §2.4/§3.2): the journal/WAL record that
/// justifies the cut is durable before this runs, and the cut is
/// bounded by token exclusivity so it can never remove committed
/// rows (§2.3 rule (b)).
pub fn truncate_partition_tail(
    partition_root: &Path,
    schema: &[ColumnDef],
    keep_rows: u64,
) -> Result<usize> {
    truncate_partition_tail_for_txid(partition_root, schema, keep_rows, None)
}

/// `truncate_partition_tail` for a caller that is rolling back one
/// specific transaction (`rollback_txid = Some(txid)`, the COPY
/// Segment rollback in `src/sql/tx.rs`): a missing live column at
/// `keep_rows == 0` is legitimized only by that txid's complete
/// segments plus its `--start` meta (see
/// `missing_columns_have_complete_segments`). Every other caller
/// passes `None` via `truncate_partition_tail` and gets the strict
/// rule.
pub(crate) fn truncate_partition_tail_for_txid(
    partition_root: &Path,
    schema: &[ColumnDef],
    keep_rows: u64,
    rollback_txid: Option<u64>,
) -> Result<usize> {
    truncate_partition_tail_inner(
        partition_root,
        schema,
        keep_rows,
        rollback_txid.map(SegmentRollbackProof::MetaFile),
    )
}

/// `truncate_partition_tail_for_txid` for the replicated apply path
/// (#287 round 4): the allocated start comes from the commit record
/// (`committed_start`, the `TxPartitionCommit::start_row` the
/// rollback is undoing), never from a `.seg-<txid>--start` meta file
/// — the replicated path writes no such meta. Legitimizes only when
/// `committed_start == keep_rows`; every missing column must still
/// have that txid's complete segment file.
#[allow(dead_code)] // product rollback goes through the TableHandle/Table record variant; this tail mirror is exercised by tests/probes
pub(crate) fn truncate_partition_tail_for_commit_record(
    partition_root: &Path,
    schema: &[ColumnDef],
    keep_rows: u64,
    txid: u64,
    committed_start: u64,
) -> Result<usize> {
    truncate_partition_tail_inner(
        partition_root,
        schema,
        keep_rows,
        Some(SegmentRollbackProof::CommitRecord {
            txid,
            start_row: committed_start,
        }),
    )
}

fn truncate_partition_tail_inner(
    partition_root: &Path,
    schema: &[ColumnDef],
    keep_rows: u64,
    proof: Option<SegmentRollbackProof>,
) -> Result<usize> {
    if !partition_root.is_dir() {
        return Ok(0);
    }
    // Writer guard (#274 audit): held across resolve + the cut loops
    // below, the same serialization `Table::truncate_partition_to`
    // now takes, so the generation resolved here cannot be flipped
    // away and deleted mid-tail-cut by a concurrent publisher.
    // Lock order (#286 audit): this is a leaf by-path function — it
    // takes no `writers` lock (or any other lock) after the guard,
    // so the guard stays innermost (`tier -> publish_gate ->
    // writers -> writer_guard`); callers either hold only outer
    // commit/apply locks (released before the guard is taken here)
    // or already hold the guard reentrantly (recovery / the live
    // `open_writer` path, which took `writers -> writer_guard`).
    let writer_guard = writer_guard_entry(partition_root);
    let _writer_guard_lock = writer_guard.mutex.lock();
    let storage = resolve_storage_dir(partition_root);
    // A compressed generation is immutable whole-file state: cutting
    // a raw tail into it would corrupt encoded columns. Refuse loudly
    // (COPY tail redo never legitimately targets a closed partition).
    if CompressionPlan::load(&storage, schema)?.is_some() {
        return Err(Error::Unsupported(
            "cannot truncate the tail of a compressed partition generation".into(),
        ));
    }
    let mut actual = usize::MAX;
    let mut any_missing = false;
    let mut any_present = false;
    let mut missing: Vec<bool> = Vec::with_capacity(schema.len());
    for def in schema {
        let count = match fs::metadata(storage.join(&def.name)) {
            Ok(meta) => {
                any_present = true;
                missing.push(false);
                if def.is_var_blob_storage() {
                    var_rows_and_partial(meta.len()).0
                } else {
                    (meta.len() / def.width() as u64) as usize
                }
            }
            Err(_) => {
                any_missing = true;
                missing.push(true);
                0
            }
        };
        actual = actual.min(count);
    }
    // Missing column files, under the guard (#287, mirrors
    // `Table::truncate_partition_to`): loud unless the missing shape
    // is provably not torn. Allowed: every column missing with the
    // storage dir present (interrupted creation, nothing to cut),
    // and `keep_rows == 0` where each missing live column has its
    // complete segment file for the rolling-back txid (plus that
    // txid's `--start` meta; the COPY-commit partially-renamed
    // rollback shape: cut the present files to 0). Any other
    // missing column beside a present file is `CorruptColumnFile`,
    // same as `recover_partition_dir` refuses a torn generation
    // beside nonempty columns.
    let copy_rollback_shape = keep_rows == 0
        && any_missing
        && missing_columns_have_complete_segments_proof(
            partition_root,
            schema,
            &missing,
            proof,
            keep_rows,
        );
    let missing_allowed = storage.is_dir() && (!any_present || copy_rollback_shape);
    if any_missing && !missing_allowed {
        return Err(Error::CorruptColumnFile(format!(
            "truncate_partition_tail: a column file is missing from the live \
             generation in {} (keep_rows={keep_rows}) while the partition \
             writer guard is held; refusing to report a cut that did not land",
            partition_root.display()
        )));
    }
    let actual = if actual == usize::MAX { 0 } else { actual };
    let keep = (keep_rows as usize).min(actual);
    // #388: remember whether this cut actually shortened any
    // certified file, so the sidecar can be rewritten by this
    // (trusted) operation below instead of a later checkpoint
    // having to bless unexplained shrinkage.
    let mut cut_any = false;
    for def in schema {
        let file_path = storage.join(&def.name);
        if def.is_var_blob_storage() {
            let blob_path = PathBuf::from(crate::types::var_blob_file_name(
                &file_path.to_string_lossy(),
            ));
            let desired = keep_rows.saturating_add(1).saturating_mul(8);
            if let Ok(meta) = fs::metadata(&file_path) {
                if meta.len() > desired {
                    // #420: COW cut (pinned mmaps keep the old inode;
                    // hardlinked siblings cut along, #428).
                    cut_column_file_to_len(&file_path, desired)?;
                    cut_any = true;
                }
                // Trim the blob to the surviving prefix. Read the
                // offset from the (possibly just-truncated) file
                // before making the blob durable.
                let rows = var_rows_and_partial(meta.len()).0;
                let cut = (keep_rows as usize).min(rows) as u64;
                if let Ok(blob_len) = var_blob_len_at(&file_path, &blob_path, cut) {
                    if let Ok(bmeta) = fs::metadata(&blob_path) {
                        if bmeta.len() > blob_len {
                            cut_column_file_to_len(&blob_path, blob_len)?;
                            cut_any = true;
                        }
                    }
                }
            }
        } else {
            let desired = keep_rows.saturating_mul(def.width() as u64);
            if let Ok(meta) = fs::metadata(&file_path) {
                if meta.len() > desired {
                    cut_column_file_to_len(&file_path, desired)?;
                    cut_any = true;
                }
            }
        }
    }
    // #434: a cut that actually shortened a live column file is a
    // non-append mutation — bump the writer-guard epoch under the
    // guard so a `#382` pre-sync watermark recorded before the cut
    // can never cover bytes regrown over the cut without an fsync
    // (`live_partition_covered` requires an exact epoch match).
    if cut_any {
        writer_guard.epoch.fetch_add(1, Ordering::SeqCst);
    }
    // #388: this operation just made the cut under the writer
    // guard; rewrite an existing sidecar from the surviving
    // bytes now (trusted provenance = this cut), so the next
    // checkpoint's verify-before-re-certify sees a sidecar that
    // matches the bytes instead of refusing the shrinkage.
    if cut_any && storage.join(CHECKSUMS_FILE).exists() {
        write_partition_checksums_trusted(&storage, schema)?;
    }
    Ok(keep)
}

/// File name of one segment file (`.seg-<txid>--<column>`, design
/// §2.1) inside a partition root.
pub(crate) fn seg_file_name(txid: u64, column: &str) -> String {
    format!(".seg-{txid}--{column}")
}

/// File name of a segment transaction's allocated-start meta file
/// (`.seg-<txid>--start`): the durable record of the start row the
/// commit merge allocated, so crash-mid-merge redo truncates to
/// the same start (§3.2 Segment redo).
pub(crate) fn seg_start_file_name(txid: u64) -> String {
    format!(".seg-{txid}--start")
}

/// Directory name of a new-partition transaction's staging
/// generation (`.copy-tmp-<txid>`, design §2.1).
pub(crate) fn copy_tmp_dir_name(txid: u64) -> String {
    format!(".copy-tmp-{txid}")
}

/// Parse the txid out of a tx staging entry name
/// (`.seg-<txid>--…` file, `.copy-tmp-<txid>` directory, or
/// `.alter-tmp-<txid>` ALTER build directory, design §4.3).
pub(crate) fn tx_staging_txid(name: &str) -> Option<u64> {
    let rest = name
        .strip_prefix(".seg-")
        .or_else(|| name.strip_prefix(".copy-tmp-"))
        .or_else(|| name.strip_prefix(".alter-tmp-"))?;
    let digits: String = rest.chars().take_while(|c| c.is_ascii_digit()).collect();
    if digits.is_empty() {
        return None;
    }
    // Segment names continue with `--`; copy-tmp/alter-tmp names end
    // at the txid. Anything else is not ours.
    let tail = &rest[digits.len()..];
    if name.starts_with(".seg-") && !tail.starts_with("--") {
        return None;
    }
    if (name.starts_with(".copy-tmp-") || name.starts_with(".alter-tmp-")) && !tail.is_empty() {
        return None;
    }
    digits.parse().ok()
}

/// Roll a `NewPartition` commit forward (design §3.2): rename the
/// `.copy-tmp-<txid>` staging generation to the next `gen-%06d`,
/// fsync, and flip `CURRENT`. Idempotent redo states, checked in
/// order: staging still present (rename + flip); `CURRENT` already
/// names a generation with `expected_rows` rows (flip done);
/// a stray renamed-but-unflipped generation with `expected_rows`
/// rows (flip it). Returns the live row count after the call;
/// anything else is corruption. Staging fsync errors abort the
/// publish BEFORE the rename (F-05), leaving staging in place for
/// redo — a shortfall after a completed rename is redo-required
/// damage, not proven external damage.
pub(crate) fn publish_new_partition(
    partition_root: &Path,
    txid: u64,
    schema: &[ColumnDef],
    expected_rows: u64,
) -> Result<usize> {
    let staging = partition_root.join(copy_tmp_dir_name(txid));
    if staging.is_dir() {
        // Flipping CURRENT to a fresh raw generation must never
        // discard a live compressed generation that holds rows the
        // staging build does not know about.
        let live_storage = resolve_storage_dir(partition_root);
        if CompressionPlan::load(&live_storage, schema)?.is_some_and(|p| p.rows > 0) {
            return Err(Error::Unsupported(
                "cannot publish a new partition generation over a compressed generation".into(),
            ));
        }
        // fsync staging files + dir before the rename (followers
        // fsync their own staging bytes at this point, §3.2).
        for def in schema {
            if let Ok(f) = File::open(staging.join(&def.name)) {
                // F-05: propagate — swallowing an EIO here used to
                // rename+flip over unstable bytes and later
                // hard-fail recovery with a wrong diagnosis.
                staging_sync_all(&f)?;
            }
            if def.is_var_blob_storage() {
                let blob_name = crate::types::var_blob_file_name(&def.name);
                if let Ok(f) = File::open(staging.join(&blob_name)) {
                    staging_sync_all(&f)?;
                }
            }
        }
        sync_dir(&staging)?;
        let generation = next_generation_name(partition_root);
        let target = partition_root.join(&generation);
        if target.exists() {
            let _ = fs::remove_dir_all(&target);
        }
        fs::rename(&staging, &target)?;
        sync_dir(partition_root)?;
        flip_current(partition_root, &generation)?;
    } else if live_partition_rows(partition_root, schema) as u64 != expected_rows {
        // Staging gone and live generation short: look for the
        // renamed-but-unflipped generation (crash between rename
        // and flip).
        let mut best: Option<(u64, String)> = None;
        if let Ok(entries) = fs::read_dir(partition_root) {
            for entry in entries.flatten() {
                let path = entry.path();
                if !path.is_dir() {
                    continue;
                }
                let Some(name) = entry.file_name().into_string().ok() else {
                    continue;
                };
                let Some(d) = name.strip_prefix("gen-") else {
                    continue;
                };
                let Ok(n) = d.parse::<u64>() else {
                    continue;
                };
                let mut rows = usize::MAX;
                for def in schema {
                    match fs::metadata(path.join(&def.name)) {
                        Ok(meta) => {
                            let count = if def.is_var_blob_storage() {
                                var_rows_and_partial(meta.len()).0
                            } else {
                                (meta.len() / def.width() as u64) as usize
                            };
                            rows = rows.min(count);
                        }
                        Err(_) => {
                            rows = 0;
                            break;
                        }
                    }
                }
                if rows as u64 == expected_rows && best.as_ref().is_none_or(|(bn, _)| n > *bn) {
                    best = Some((n, name));
                }
            }
        }
        match best {
            Some((_, generation)) => flip_current(partition_root, &generation)?,
            None => {
                return Err(Error::CorruptColumnFile(format!(
                    "NewPartition commit for tx {txid} in {}: staging missing and live \
                     generation holds {} rows, expected {expected_rows} (staging did \
                     not durably publish — redo-required damage; repair by redoing \
                     the transaction from its source, not proven external damage)",
                    partition_root.display(),
                    live_partition_rows(partition_root, schema)
                )));
            }
        }
    }
    Ok(live_partition_rows(partition_root, schema))
}

/// Rename `src` onto `dst`, replacing an existing destination
/// (atomic on Unix; remove-then-rename fallback elsewhere — a
/// crash in the gap is redo-safe: the segment is either still
/// present under its old name or already correct at `dst`).
fn rename_replace(src: &Path, dst: &Path) -> Result<()> {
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

/// Bounded streaming scan of a little-endian i64 file: returns
/// `(internally_sorted, first, last)` over at most `max_rows`
/// values. `None` sorted=false conservative on any I/O error.
fn scan_ts_sorted_prefix(path: &Path, max_rows: u64) -> (bool, Option<i64>, Option<i64>) {
    use std::io::Read;
    let Ok(mut file) = File::open(path) else {
        return (false, None, None);
    };
    let mut remaining = max_rows.saturating_mul(8) as usize;
    let mut prev: Option<i64> = None;
    let mut first: Option<i64> = None;
    let mut sorted = true;
    let mut carry: Vec<u8> = Vec::new();
    let mut buf = [0u8; 64 * 1024];
    while remaining > 0 {
        let want = remaining.min(buf.len());
        let Ok(n) = file.read(&mut buf[..want]) else {
            return (false, first, prev);
        };
        if n == 0 {
            break;
        }
        remaining -= n;
        carry.extend_from_slice(&buf[..n]);
        let whole = carry.len() / 8 * 8;
        for chunk in carry[..whole].as_chunks::<8>().0 {
            let v = i64::from_le_bytes(*chunk);
            if first.is_none() {
                first = Some(v);
            }
            if prev.is_some_and(|p| v < p) {
                sorted = false;
            }
            prev = Some(v);
        }
        carry.drain(..whole);
    }
    (sorted, first, prev)
}

/// Timestamp value at row `idx` of an i64 column file (O(1) seek).
fn ts_value_at(path: &Path, idx: u64) -> Option<i64> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = File::open(path).ok()?;
    file.seek(SeekFrom::Start(idx.saturating_mul(8))).ok()?;
    let mut buf = [0u8; 8];
    file.read_exact(&mut buf).ok()?;
    Some(i64::from_le_bytes(buf))
}

/// Compute the final `sorted` flag for the designated timestamp
/// column after merging `row_count` segment rows at `start_row`:
/// prefix flag (trusted when recorded, scanned when absent,
/// sticky-false when recorded false) AND segment-internal order
/// AND the prefix/segment boundary. `None` when the schema has no
/// timestamp column. Conservative false on any doubt.
fn merged_ts_sorted(
    partition_root: &Path,
    schema: &[ColumnDef],
    txid: u64,
    start_row: u64,
    row_count: u64,
) -> Option<bool> {
    let def = schema.iter().find(|c| c.is_timestamp_column())?;
    if row_count == 0 {
        // Nothing appended: the prefix flag (if any) stands.
        return attributes::read_attrs(partition_root)
            .and_then(|f| f.get(&def.name).copied())
            .or(Some(true));
    }
    let seg_path = partition_root.join(seg_file_name(txid, &def.name));
    let (seg_sorted, seg_first, _) = scan_ts_sorted_prefix(&seg_path, row_count);
    if !seg_sorted {
        return Some(false);
    }
    if start_row == 0 {
        return Some(true);
    }
    let storage = resolve_storage_dir(partition_root);
    let live_path = storage.join(&def.name);
    let flags = attributes::read_attrs(partition_root);
    let recorded = flags.as_ref().and_then(|f| f.get(&def.name).copied());
    let (prefix_sorted, prefix_last) = match recorded {
        Some(false) => return Some(false),
        Some(true) => (
            ts_value_at(&live_path, start_row - 1).is_some(),
            ts_value_at(&live_path, start_row - 1),
        ),
        None => {
            let (s, _, last) = scan_ts_sorted_prefix(&live_path, start_row);
            (s, last)
        }
    };
    if !prefix_sorted {
        return Some(false);
    }
    match (prefix_last, seg_first) {
        (Some(last), Some(first)) if last > first => Some(false),
        _ => Some(true),
    }
}

/// Persist the merged timestamp `sorted` flag into `.attrs`
/// (preserving the cluster line). Errors propagate so the caller
/// rolls the merge back instead of publishing rows under a stale
/// flag (a wrong-true flag corrupts ORDER BY/LATEST results).
fn write_merged_ts_sorted(partition_root: &Path, schema: &[ColumnDef], sorted: bool) -> Result<()> {
    let Some(def) = schema.iter().find(|c| c.is_timestamp_column()) else {
        return Ok(());
    };
    let mut flags = attributes::read_attrs(partition_root).unwrap_or_default();
    flags.insert(def.name.clone(), sorted);
    attributes::write_attrs_atomic(partition_root, &flags)
}

/// Decode a little-endian `u64` offsets file into a `Vec`. A missing
/// file is an empty column. A torn (non-multiple-of-8) file is corrupt.
fn read_var_offsets(path: &Path) -> Result<Vec<u64>> {
    let raw = match fs::read(path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(Error::Io(e)),
    };
    if !raw.len().is_multiple_of(8) {
        return Err(Error::CorruptColumnFile(format!(
            "{}: numeric-var offsets length {} is not a multiple of 8",
            path.display(),
            raw.len()
        )));
    }
    Ok(raw
        .as_chunks::<8>()
        .0
        .iter()
        .map(|c| u64::from_le_bytes(*c))
        .collect())
}

/// Transform one staged text segment (literals) into dictionary
/// encoding (round 2, #226): a record whose bytes are already
/// registered in `dict` becomes a reference to the registered
/// first-occurrence literal (targets are absolute blob offsets,
/// rebased by `base` for literals written here); new values write
/// literals and register, until the dict threshold. Reference
/// records already in the segment (a redo after a crash mid-publish)
/// resolve against the segment blob first, so the transform is
/// deterministic and idempotent. Returns `(blob, offsets)` with
/// `offsets.len() == seg_offsets.len()`.
fn transform_text_segment(
    seg_offsets: &[u64],
    seg_blob_bytes: &[u8],
    dict: &mut crate::types::TextLocalDict,
    base: u64,
) -> (Vec<u8>, Vec<u64>) {
    let mut out: Vec<u8> = Vec::with_capacity(seg_blob_bytes.len());
    let mut out_offsets: Vec<u64> = vec![0];
    for w in seg_offsets.windows(2) {
        let span = &seg_blob_bytes[w[0] as usize..w[1] as usize];
        if span.is_empty() {
            out_offsets.push(out.len() as u64);
            continue;
        }
        let bytes: &[u8] = match span.first() {
            Some(&crate::types::TEXT_VAR_TAG) => &span[1..],
            Some(&crate::types::TEXT_VAR_REF_TAG) => {
                // Issue #280: only expand a reference that names
                // exactly one whole literal record of this segment;
                // anything else keeps its verbatim span (the redo
                // comparison stays byte-identical and pair
                // validation refuses the file at open).
                let exact = crate::types::text_var_ref_parts(span).is_some_and(|(target, len)| {
                    crate::types::text_var_ref_exact_literal_at(
                        seg_offsets,
                        seg_blob_bytes,
                        target,
                        len,
                    )
                });
                match crate::types::text_var_resolved_bytes(span, seg_blob_bytes) {
                    Ok(Some(b)) if exact => b,
                    _ => {
                        out.extend_from_slice(span);
                        out_offsets.push(out.len() as u64);
                        continue;
                    }
                }
            }
            _ => {
                out.extend_from_slice(span);
                out_offsets.push(out.len() as u64);
                continue;
            }
        };
        if !dict.is_full() {
            if let Some((target, len)) = dict.get(bytes) {
                crate::types::text_var_encode_ref(target, len, &mut out);
                out_offsets.push(out.len() as u64);
                continue;
            }
        }
        let target = (base as usize).saturating_add(out.len()) as u32;
        out.push(crate::types::TEXT_VAR_TAG);
        out.extend_from_slice(bytes);
        dict.insert(bytes, target);
        out_offsets.push(out.len() as u64);
    }
    (out, out_offsets)
}

/// Overwrite-in-place merge of a variable numeric segment (offsets +
/// blob pair) into a live column holding `start_row` rows. The new
/// blob is spliced between the head and tail record bytes and all
/// offsets after the insert are rebased, so offsets stay monotonic.
/// Idempotent: a segment already merged is left untouched.
fn merge_var_segment_in_place(
    partition_root: &Path,
    storage: &Path,
    def: &ColumnDef,
    txid: u64,
    start_row: u64,
    row_count: u64,
    sync_live: bool,
) -> Result<()> {
    use std::io::Write;
    let seg_path = partition_root.join(seg_file_name(txid, &def.name));
    let seg_blob = PathBuf::from(crate::types::var_blob_file_name(
        &seg_path.to_string_lossy(),
    ));
    let live_path = storage.join(&def.name);
    let live_blob = PathBuf::from(crate::types::var_blob_file_name(
        &live_path.to_string_lossy(),
    ));

    let want_seg = column_segment_len(def, row_count);
    let seg_len = fs::metadata(&seg_path).map(|m| m.len()).unwrap_or(0);
    if seg_len != want_seg {
        return Err(Error::CorruptColumnFile(format!(
            "segment file {} has {seg_len} bytes, expected {want_seg}",
            seg_path.display()
        )));
    }
    let seg_offsets = read_var_offsets(&seg_path)?;
    if seg_offsets.first() != Some(&0) || seg_offsets.len() as u64 != row_count.saturating_add(1) {
        return Err(Error::CorruptColumnFile(format!(
            "segment file {} has invalid numeric-var offsets",
            seg_path.display()
        )));
    }
    let seg_blob_bytes = fs::read(&seg_blob)?;
    let seg_blob_len = seg_blob_bytes.len() as u64;
    if seg_offsets.last() != Some(&seg_blob_len) {
        return Err(Error::CorruptColumnFile(format!(
            "segment blob {} length {seg_blob_len} disagrees with its offsets",
            seg_blob.display()
        )));
    }

    let live_offsets = read_var_offsets(&live_path)?;
    let old_rows = live_offsets.len().saturating_sub(1) as u64;
    if start_row > old_rows {
        return Err(Error::CorruptColumnFile(format!(
            "{}: numeric-var merge start row {start_row} exceeds live rows {old_rows}",
            live_path.display()
        )));
    }
    let base = live_offsets.get(start_row as usize).copied().unwrap_or(0);
    let end = start_row.saturating_add(row_count);
    let live_blob_bytes = fs::read(&live_blob).unwrap_or_default();
    if base > live_blob_bytes.len() as u64 {
        return Err(Error::CorruptColumnFile(format!(
            "{}: numeric-var base offset {base} exceeds blob length {}",
            live_path.display(),
            live_blob_bytes.len()
        )));
    }
    // Round 2 (#226): a text segment (staged as literals) is
    // transformed into the live blob's dictionary encoding — repeats
    // of values already literal in the live head (or earlier in this
    // segment) become reference records to their first-occurrence
    // literal, until the per-partition threshold. The transform is
    // deterministic from (live head, segment), so the redo check below
    // compares against the *transformed* segment length and a redo
    // recomputes identical bytes.
    let seg_transformed: Option<(Vec<u8>, Vec<u64>)> = if def.is_text_var_column() {
        let mut dict = crate::types::TextLocalDict::new();
        if start_row > 0 {
            dict.seed_from(
                &live_offsets[..(start_row as usize).saturating_add(1)],
                &live_blob_bytes[..base as usize],
            );
        }
        Some(transform_text_segment(
            &seg_offsets,
            &seg_blob_bytes,
            &mut dict,
            base,
        ))
    } else {
        None
    };
    let seg_effective_len = seg_transformed
        .as_ref()
        .map_or(seg_blob_len, |(v, _)| v.len() as u64);
    // Redo: the segment is already present at `[start_row, end)`.
    if old_rows >= end
        && live_offsets.get(end as usize).copied() == Some(base.saturating_add(seg_effective_len))
    {
        return Ok(());
    }

    let base = base as usize;
    let seg_bytes: &[u8] = seg_transformed
        .as_ref()
        .map_or(&seg_blob_bytes[..], |(v, _)| &v[..]);
    let mut new_blob = Vec::with_capacity(
        live_blob_bytes
            .len()
            .saturating_add(seg_effective_len as usize),
    );
    new_blob.extend_from_slice(&live_blob_bytes[..base]);
    new_blob.extend_from_slice(seg_bytes);
    // Blob offset just past the rows the segment replaces: kept-tail
    // bytes start there (the append-at-end case has
    // `overwritten_hi == base == live blob length`, so nothing
    // copies). The rewritten offsets below skip the replaced rows,
    // so their spans must not be copied either.
    let overwritten_hi = live_offsets
        .get(end as usize)
        .copied()
        .unwrap_or(base as u64) as usize;
    if def.is_text_var_column() {
        // Live tail records shift by the transformed segment length:
        // the blob copy starts at row `end` (the rows the segment
        // replaces are not copied — the offsets below skip them, so
        // copying from `start_row` would strand the tail bytes past
        // dead spans the rewritten offsets do not account for).
        // Reference records whose target literal sits in the kept
        // tail (>= the overwritten range's end) are remapped by the
        // same delta; references into the head are unchanged (the
        // head prefix keeps its absolute offsets); references into
        // the overwritten range expand to their literal, read from
        // the pre-merge blob. Literal/NULL spans copy verbatim.
        let delta = seg_effective_len as u32;
        let tail_start = (end as usize).min(live_offsets.len().saturating_sub(1));
        for w in live_offsets[tail_start..].windows(2) {
            let span = &live_blob_bytes[w[0] as usize..w[1] as usize];
            match crate::types::text_var_ref_parts(span) {
                Some((target, len)) if u64::from(target) >= overwritten_hi as u64 => {
                    crate::types::text_var_encode_ref(
                        target.saturating_add(delta),
                        len,
                        &mut new_blob,
                    );
                }
                Some((target, len)) if u64::from(target) >= base as u64 => {
                    let t = target as usize;
                    let lit_end = t + 1 + len as usize;
                    match live_blob_bytes.get(t..lit_end) {
                        Some(lit) if lit.first() == Some(&crate::types::TEXT_VAR_TAG) => {
                            new_blob.extend_from_slice(lit);
                        }
                        _ => {
                            return Err(Error::CorruptColumnFile(format!(
                                "{}: text-var reference target {t} len {len} \
                                 is not an exact literal in the live blob",
                                live_blob.display()
                            )));
                        }
                    }
                }
                _ => new_blob.extend_from_slice(span),
            }
        }
    } else {
        new_blob.extend_from_slice(&live_blob_bytes[overwritten_hi..]);
    }

    let mut new_offsets = Vec::with_capacity(live_offsets.len().saturating_add(seg_offsets.len()));
    for &off in live_offsets.iter().take(start_row as usize + 1) {
        new_offsets.push(off);
    }
    match &seg_transformed {
        Some((_, seg_out_offsets)) => {
            for &off in seg_out_offsets.iter().skip(1) {
                new_offsets.push(base as u64 + off);
            }
        }
        None => {
            for &off in seg_offsets.iter().skip(1) {
                new_offsets.push(base as u64 + off);
            }
        }
    }
    for &off in live_offsets.iter().skip((end as usize).saturating_add(1)) {
        new_offsets.push(off.saturating_add(seg_effective_len));
    }

    // Write a fresh pair beside the partition, then flip blob first
    // (the offsets become visible only once the blob exists).
    let tmp_offsets = partition_root.join(format!(".varmerge-{txid}--{}", def.name));
    let tmp_blob = PathBuf::from(crate::types::var_blob_file_name(
        &tmp_offsets.to_string_lossy(),
    ));
    let write_u64s = |path: &Path, vals: &[u64]| -> Result<()> {
        let mut f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(path)?;
        let mut buf = Vec::with_capacity(vals.len() * 8);
        for &v in vals {
            buf.extend_from_slice(&v.to_le_bytes());
        }
        f.write_all(&buf)?;
        if sync_live {
            f.sync_all()?;
        }
        Ok(())
    };
    write_u64s(&tmp_offsets, &new_offsets)?;
    let mut bf = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&tmp_blob)?;
    bf.write_all(&new_blob)?;
    if sync_live {
        bf.sync_all()?;
    }
    drop(bf);
    rename_replace(&tmp_blob, &live_blob)?;
    rename_replace(&tmp_offsets, &live_path)?;
    Ok(())
}

/// Undo a zero-copy segment publish (commit rollback): columns
/// already renamed into the live generation move back to their
/// segment names (the redo source), restoring an empty live file;
/// columns not yet renamed stay untouched. Restores the exact
/// pre-publish shape the merge's zero-copy check accepts.
pub(crate) fn rollback_segment_rename(
    partition_root: &Path,
    schema: &[ColumnDef],
    txid: u64,
    row_count: u64,
) -> Result<()> {
    use std::io::Write;
    let storage = resolve_storage_dir(partition_root);
    // Segment publishes refuse compressed generations (see
    // `merge_segment_into_live`), so there is never anything to undo
    // there — and renaming its RAW siblings out would corrupt it.
    if matches!(CompressionPlan::load(&storage, schema), Ok(Some(_))) {
        return Ok(());
    }
    // Writer guard (#434): held across the rename-back loop below —
    // renaming a live column file out to its segment name and
    // restoring an empty placeholder is a non-append mutation of
    // live bytes, so it must serialize with appends/publishers like
    // every other live mutation, and the epoch bump after a rename
    // invalidates any `#382` pre-sync watermark recorded before the
    // rollback (the restored placeholder is shorter than the
    // recorded lengths, and a later regrow must not re-cover).
    // Lock order: leaf (innermost), as in `merge_segment_into_live`;
    // the sole caller (`tx_rollback_touched`) holds only outer
    // tier/commit guards here and takes `writers -> writer_guard`
    // afterwards in the truncate that follows.
    let writer_guard = writer_guard_entry(partition_root);
    let _writer_guard_lock = writer_guard.mutex.lock();
    let mut renamed_any = false;
    for def in schema {
        let seg = partition_root.join(seg_file_name(txid, &def.name));
        let live = storage.join(&def.name);
        if seg.exists() {
            continue;
        }
        let want = column_segment_len(def, row_count);
        let live_len = fs::metadata(&live).map(|m| m.len()).unwrap_or(0);
        if live_len == want && want > 0 {
            if def.is_var_blob_storage() {
                let seg_blob =
                    PathBuf::from(crate::types::var_blob_file_name(&seg.to_string_lossy()));
                let live_blob =
                    PathBuf::from(crate::types::var_blob_file_name(&live.to_string_lossy()));
                if live_blob.exists() {
                    rename_replace(&live_blob, &seg_blob)?;
                }
            }
            rename_replace(&live, &seg)?;
            renamed_any = true;
            // Restore the empty live placeholder the rename replaced.
            if def.is_var_blob_storage() {
                let mut f = OpenOptions::new().create(true).append(true).open(&live)?;
                f.write_all(&0u64.to_le_bytes())?;
                let blob_path =
                    PathBuf::from(crate::types::var_blob_file_name(&live.to_string_lossy()));
                let _ = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&blob_path);
            } else {
                let _ = OpenOptions::new().create(true).append(true).open(&live);
            }
        }
    }
    // #434: invalidate earlier pre-sync watermarks (see above).
    if renamed_any {
        writer_guard.epoch.fetch_add(1, Ordering::SeqCst);
    }
    // F5: strict — rollback renames decide the pre-transaction
    // shape a crash must restore; a lost rename would resurrect
    // published bytes after the client was told the COPY failed.
    sync_dir(&storage)?;
    sync_dir(partition_root)?;
    Ok(())
}

/// Undo a `NewPartition` publish (commit rollback): move the
/// published generation directory back to the staging name and
/// flip `CURRENT` back to `prev_current` (or remove it when the
/// partition had no prior generation). A staging dir still present
/// means the flip never happened — nothing to do.
pub(crate) fn rollback_new_partition_publish(
    partition_root: &Path,
    txid: u64,
    prev_current: Option<&str>,
) -> Result<()> {
    // Held across the generation rename-back + `CURRENT` restore
    // (#264); `flip_current`/`remove_current` below re-lock
    // reentrantly on this thread.
    let _entry = writer_guard_entry(partition_root);
    let _writer_guard = _entry.mutex.lock();
    let staging = partition_root.join(copy_tmp_dir_name(txid));
    if staging.is_dir() {
        return Ok(());
    }
    let current = fs::read_to_string(partition_root.join(CURRENT_FILE))
        .ok()
        .map(|t| t.trim().to_string())
        .filter(|t| is_generation_name(t));
    if let Some(gen) = current {
        let gen_dir = partition_root.join(&gen);
        if gen_dir.is_dir() {
            fs::rename(&gen_dir, &staging)?;
        }
    }
    match prev_current {
        Some(prev) if is_generation_name(prev) => {
            flip_current(partition_root, prev)?;
        }
        _ => {
            // F5: strict — a lost CURRENT removal would resurrect
            // the rolled-back generation after restart.
            remove_current(partition_root)?;
        }
    }
    Ok(())
}

/// Fsync every live column file of a partition (by path) plus its
/// directories. Used by the standalone commit's deferred sync
/// after publish (segments + journal retained until this returns).
pub(crate) fn sync_live_partition(partition_root: &Path, schema: &[ColumnDef]) -> Result<()> {
    #[cfg(any(test, feature = "fault-inject"))]
    if DEFERRED_SYNC_FAULT.with(|c| c.get()) {
        return Err(Error::Io(std::io::Error::new(
            std::io::ErrorKind::StorageFull,
            "injected deferred live sync failure",
        )));
    }
    // Writer guard (#274 audit): held across resolve + the per-file
    // syncs + the checksum sidecar write, so the sync cannot land on
    // a generation a concurrent switch has just superseded (which
    // would leave the new live generation's durability/checksum
    // contract silently unfulfilled while this call reports Ok).
    // Lock order (#286 audit): leaf — no `writers` (or other) lock is
    // taken after the guard; callers hold only outer commit/apply
    // locks outside it, or re-enter it reentrantly.
    let writer_guard = writer_guard_entry(partition_root);
    let _writer_guard_lock = writer_guard.mutex.lock();
    #[cfg(any(test, feature = "fault-inject"))]
    sync_live_delay_hook();
    let storage = resolve_storage_dir(partition_root);
    if storage.is_dir() {
        for def in schema {
            let path = storage.join(&def.name);
            if path.exists() {
                let f = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&path)
                    .map_err(|e| crate::error::io_path(e, &path))?;
                f.sync_all().map_err(|e| crate::error::io_path(e, &path))?;
            }
        }
    }
    // F5 (durability audit): strict — this sync is the deferred
    // commit completion for standalone COPY; the renames it covers
    // (segment merge publish) decide whether committed rows are
    // power-loss durable once the journal is discarded.
    sync_dir(&storage)?;
    sync_dir(partition_root)?;
    // F3 (durability audit): record the just-fsynced bytes in the
    // checksum sidecar so later corruption of this (now durable)
    // state is detectable at recovery instead of served silently.
    write_partition_checksums(&storage, schema)?;
    Ok(())
}

/// In-memory column-sync watermark for the #382 step-1 pre-sync
/// (see [`presync_live_partition`]): records, per partition, that
/// every live column file was fsynced in THIS process covering the
/// named generation / layout at `rows` rows, with the column
/// lengths at sync time.
///
/// Why memory, not a file: the pre-sync and the apply that rely on
/// it run in the same leader process (the leader thread, or this
/// node's own SM apply for Raft), so no durable record is needed
/// for the skip decision. An entry is inserted only after the
/// column fsyncs returned Ok in this process, keyed by the
/// canonical partition path; consumption checks generation +
/// writer epoch + layout + rows + lengths exactly as a file would
/// be checked. Followers, replay, and a restarted process have an
/// empty registry and sync as before — which is also the
/// power-loss story: fsynced bytes stay durable across process
/// death independent of this map, and a replay after power loss
/// finds no entry and syncs before any pointer publishes, so the
/// F7 ordering (durable pointer ⇒ durable columns) is preserved in
/// every interleaving. Keeping it out of the partition tree also
/// keeps leader/follower trees byte-identical.
struct ColsyncWatermark {
    gen_name: String,
    epoch: u64,
    layout: LayoutDesc,
    rows: u64,
    lens: std::collections::HashMap<String, u64>,
}

fn colsync_registry() -> &'static std::sync::Mutex<HashMap<PathBuf, ColsyncWatermark>> {
    static REGISTRY: OnceLock<std::sync::Mutex<HashMap<PathBuf, ColsyncWatermark>>> =
        OnceLock::new();
    REGISTRY.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

/// #382 step 1: fsync every live column file of a partition plus
/// its directories, then record the in-memory watermark
/// (generation, writer-guard epoch, layout descriptor, covered row
/// count, per-column lengths; see `ColsyncWatermark`). Runs under
/// the table delete guard BEFORE `repl_write_lock`, so the apply
/// ([`sync_live_partition_presynced`]) has no column data left to
/// flush while it holds that lock.
///
/// Deliberately NOT done here: the #388 verify and the checksum
/// sidecar write. They stay at apply, immediately before the
/// pointer publishes; done here, a byte corrupted between this call
/// and the apply would be published unverified.
///
/// The writer guard is held only to open the files and sample
/// epoch and lengths, never across an fsync: an INSERT into this
/// partition appends under `repl_write_lock`, so waiting for the
/// guard there would stall every INSERT. Sampling before the fsync
/// is sound: the fsync covers at least the sampled lengths,
/// appends only extend, and every non-append mutation bumps the
/// epoch (see [`live_partition_covered`]). A failed fsync returns
/// before the watermark is written.
pub(crate) fn presync_live_partition(
    partition_root: &Path,
    schema: &[ColumnDef],
    gen_name: &str,
    layout: &LayoutDesc,
    rows: u64,
) -> Result<()> {
    #[cfg(any(test, feature = "fault-inject"))]
    if DEFERRED_SYNC_FAULT.with(|c| c.get()) {
        return Err(Error::Io(std::io::Error::new(
            std::io::ErrorKind::StorageFull,
            "injected deferred live sync failure",
        )));
    }
    let writer_guard = writer_guard_entry(partition_root);
    let mut files = Vec::with_capacity(schema.len());
    let mut lens = std::collections::HashMap::new();
    let (storage, epoch) = {
        let _writer_guard_lock = writer_guard.mutex.lock();
        let storage = resolve_storage_dir(partition_root);
        for def in schema {
            let path = storage.join(&def.name);
            let mut len = 0;
            if path.exists() {
                let f = OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(&path)
                    .map_err(|e| crate::error::io_path(e, &path))?;
                len = f
                    .metadata()
                    .map_err(|e| crate::error::io_path(e, &path))?
                    .len();
                files.push((f, path));
            }
            lens.insert(def.name.clone(), len);
        }
        (storage, writer_guard.epoch.load(Ordering::SeqCst))
    };
    #[cfg(any(test, feature = "fault-inject"))]
    sync_live_delay_hook();
    for (f, path) in &files {
        f.sync_all().map_err(|e| crate::error::io_path(e, path))?;
    }
    for dir in [storage.as_path(), partition_root] {
        if let Err(e) = sync_dir(dir) {
            // Removed by a publish or tier MOVE since the sample:
            // record nothing, the apply syncs what is live then.
            if !dir.exists() {
                return Ok(());
            }
            return Err(e);
        }
    }
    let watermark = ColsyncWatermark {
        gen_name: gen_name.to_string(),
        epoch,
        layout: *layout,
        rows,
        lens,
    };
    let key = writer_guard_key(partition_root);
    let registry = colsync_registry();
    let mut map = crate::lock(registry);
    map.insert(key, watermark);
    Ok(())
}

/// The DELETE/UPDATE apply form of [`sync_live_partition`]: when a
/// pre-lock [`presync_live_partition`] covers this apply, skip only
/// the column and directory fsyncs. The #388
/// verify-before-re-certify and the sidecar write always run.
/// Without coverage (follower, replay, any non-append change since
/// the pre-sync) this is exactly [`sync_live_partition`].
pub(crate) fn sync_live_partition_presynced(
    partition_root: &Path,
    schema: &[ColumnDef],
    gen_name: &str,
    layout: &LayoutDesc,
    rows: u64,
) -> Result<()> {
    let writer_guard = writer_guard_entry(partition_root);
    let _writer_guard_lock = writer_guard.mutex.lock();
    if !live_partition_covered(partition_root, schema, gen_name, layout, rows) {
        return sync_live_partition(partition_root, schema);
    }
    write_partition_checksums(&resolve_storage_dir(partition_root), schema)
}

/// Whether a [`presync_live_partition`] watermark on this node
/// covers exactly this apply: same generation, writer epoch and
/// layout descriptor, same covered row count, and every column
/// file at least as long as it was when fsynced (appends since the
/// pre-sync only extend files; a shrink means the fsynced bytes are
/// no longer the bytes on disk, so the caller syncs as before).
/// Cheap metadata only — no reads, no fsyncs. The writer guard is
/// held across the check so a generation flip cannot interleave.
///
/// #434 soundness contract: the length term alone would wrongly
/// cover bytes rewritten in place or truncated-and-regrown to the
/// recorded length, so EVERY product path that mutates live column
/// bytes non-append must bump the writer-guard epoch under the
/// guard (then the exact-epoch term rejects the stale watermark):
/// `truncate_partition_tail_inner` and recovery's torn-tail trim
/// here, `merge_segment_into_live` (in-place pwrite / zero-copy
/// rename-over) and `rollback_segment_rename` here,
/// `Table::truncate_partition_to_inner` (the replicated TxCommit
/// rollback cut in `sql/tx.rs`) and the failed-append rollback cut
/// in `append_inner` (table.rs), plus `flip_current` /
/// `remove_current` for generation switches (seal / ALTER / vacuum
/// / compression publish). Append-only writes never bump (they
/// extend beyond the recorded lengths; rows beyond `snapshot_end`
/// stay outside the pointer's durable claim). Staging/segment and
/// symbol-dictionary files are not live schema columns and are
/// outside this watermark. A tier MOVE changes the canonical
/// partition path key, so the old entry simply does not match.
pub(crate) fn live_partition_covered(
    partition_root: &Path,
    schema: &[ColumnDef],
    gen_name: &str,
    layout: &LayoutDesc,
    rows: u64,
) -> bool {
    let writer_guard = writer_guard_entry(partition_root);
    let _writer_guard_lock = writer_guard.mutex.lock();
    let key = writer_guard_key(partition_root);
    let registry = colsync_registry();
    let map = crate::lock(registry);
    let Some(wm) = map.get(&key) else {
        return false;
    };
    if wm.gen_name != gen_name
        || wm.epoch != writer_guard.epoch.load(Ordering::SeqCst)
        || wm.layout != *layout
        || wm.rows != rows
    {
        return false;
    }
    let storage = resolve_storage_dir(partition_root);
    for def in schema {
        let Some(&recorded) = wm.lens.get(def.name.as_str()) else {
            return false;
        };
        let current = fs::metadata(storage.join(&def.name))
            .map(|m| m.len())
            .unwrap_or(0);
        if current < recorded {
            return false;
        }
    }
    true
}

// ---------------------------------------------------------------------
// F3 (durability audit): per-storage `.checksums` sidecar.
//
// Bit-rot in a checkpointed raw column file was served silently
// forever (mmap'd bytes trusted; WAL overlap-compare only covers
// uncheckpointed records). The sidecar records, per column file
// (variable-numeric blobs included), the length + CRC32C at the
// last checkpoint / generation publish / deferred sync. Recovery
// verifies BEFORE any truncation:
//
// * actual == recorded → full-content CRC must match;
// * actual >  recorded → the recorded prefix must CRC-match (the
//   uncheckpointed tail belongs to length reconciliation + WAL
//   replay, exactly as before);
// * actual <  recorded → stale sidecar from a truncate (rollback /
//   F4 heal / torn-append reconciliation shortened the files after
//   the sidecar was written): skipped until the next checkpoint
//   rewrites it.
//
// A missing sidecar = pre-F3 directory: unverified, opens exactly
// as before (additive file, no format bump). A malformed sidecar
// (bad trailer CRC / unparseable line) is itself corruption:
// recovery refuses loudly — delete the sidecar to fall back to
// unverified recovery. The tombstone `.del-*.bm` files are out of
// scope v1: they already carry length+CRC in the `.deleted`
// pointer and are validated on load.
// ---------------------------------------------------------------------

/// Column-checksum sidecar file inside a partition storage directory.
pub const CHECKSUMS_FILE: &str = ".checksums";

/// Startup-heal provenance marker (round-2 F3, bounded in
/// round 3): one line per healed partition,
/// `<table>\t<date>\t<floor_seq>\t<proven_end>`. The Raft startup
/// heal writes it (atomically, before truncating) whenever it
/// cuts physical rows back to the log-proven end;
/// `verify_data_dir`'s WAL cross-check then skips ONLY the
/// appends the heal actually cut while the partition still sits
/// exactly at `proven_end` with those appends not yet applied
/// (see `wal_append_behind_issues`). As soon as the SM applies
/// past the floor, a later write lands, or the physical count
/// moves off `proven_end` for any reason, the exemption expires
/// and the full cross-check applies — so a genuinely truncated
/// or zeroed column after a heal still fails loudly. No marker
/// = no heal happened = the cross-check applies in full.
///
/// Location: inside `wal/` (see [`heal_proof_paths`]). The `wal/`
/// directory is already node-local state excluded from snapshot
/// capture and from cross-node byte-identical tree comparisons,
/// and segment purges delete only `*.seg` files, so the marker
/// survives log purge. A snapshot install resets `wal/` and with
/// it the marker — harmless: the post-install WAL holds only
/// post-snapshot records, whose appends the cross-check evaluates
/// against the snapshot's physical rows as usual.
pub const HEAL_PROOF_FILE: &str = ".healproof";

/// Candidate locations of the heal marker under a data root, in
/// preference order: `wal/.healproof` (current), then
/// `.healproof` at the root (round-2 early builds).
fn heal_proof_paths(root: &Path) -> [PathBuf; 2] {
    [
        root.join("wal").join(HEAL_PROOF_FILE),
        root.join(HEAL_PROOF_FILE),
    ]
}

/// Sidecar header line (format version 1).
pub(crate) const CHECKSUMS_HEADER: &str = "# esuyo-checksums v1";

/// Per-file verdict of [`verify_partition_checksums_report`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnChecksumStatus {
    /// Length and CRC match the sidecar exactly.
    Ok,
    /// File is longer than recorded (appends since the checkpoint)
    /// and the recorded prefix CRC matches.
    OkPrefix { recorded_len: u64, extra_bytes: u64 },
    /// Bytes in the recorded range do not match the recorded CRC:
    /// bit rot, or a torn write inside checkpointed territory.
    Mismatch {
        recorded_len: u64,
        recorded_crc: u32,
        computed_crc: u32,
    },
    /// File is shorter than the sidecar recorded (a truncate landed
    /// after the sidecar was written); verification skipped until
    /// the next checkpoint rewrites it.
    ShorterThanRecorded { recorded_len: u64, actual_len: u64 },
    /// No sidecar entry covers this file (no sidecar yet, or the
    /// column was added by ALTER after the sidecar was written).
    Unverified,
    /// The sidecar records bytes for a file that does not exist
    /// (recovery's missing-file logic owns the verdict).
    MissingFile { recorded_len: u64 },
}

impl ColumnChecksumStatus {
    /// Short stable label for SQL/admin reporting.
    pub fn label(&self) -> &'static str {
        match self {
            ColumnChecksumStatus::Ok => "ok",
            ColumnChecksumStatus::OkPrefix { .. } => "ok-prefix",
            ColumnChecksumStatus::Mismatch { .. } => "mismatch",
            ColumnChecksumStatus::ShorterThanRecorded { .. } => "shorter-than-recorded",
            ColumnChecksumStatus::Unverified => "unverified",
            ColumnChecksumStatus::MissingFile { .. } => "missing-file",
        }
    }
}

/// Sidecar-level verdict: the `.checksums` file itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChecksumsSidecarState {
    /// Present and structurally valid (trailer CRC matches).
    Present,
    /// Absent (pre-F3 directory, or never checkpointed): files are
    /// unverified but recovery proceeds exactly as before F3.
    Absent,
    /// Present but malformed (unparseable / trailer CRC mismatch).
    Corrupt(String),
}

/// Full verification report for one partition storage directory:
/// sidecar state + one status per schema column file (blobs too).
#[derive(Debug, Clone)]
pub struct PartitionChecksumReport {
    pub storage: PathBuf,
    pub sidecar: ChecksumsSidecarState,
    pub columns: Vec<(String, ColumnChecksumStatus)>,
    /// Offline-only findings (only populated by [`verify_data_dir`]):
    /// column files whose lengths do not describe the same number of
    /// complete rows (whole-row or partial-row truncation, a variable
    /// numeric offsets/blob pair that disagree, or a compressed
    /// generation whose files disagree with its manifest). Live
    /// reports (`VERIFY TABLE`, the recovery gate) leave this empty:
    /// a running writer flushes column files one by one, so unequal
    /// lengths can be a transient flush order, and recovery owns
    /// torn-tail reconciliation.
    pub length_issues: Vec<String>,
    /// Whether this generation carries a compression manifest. A
    /// compressed generation is protected by its container CRCs even
    /// when it has no `.checksums` sidecar.
    pub compressed: bool,
    /// Offline WAL/watermark cross-check findings (only populated by
    /// [`verify_data_dir`]): a partition whose physical rows are behind
    /// a WAL Append that startup replay would refuse (`LogGap`).
    pub wal_issues: Vec<String>,
    /// Offline-only metadata findings (only populated by
    /// [`verify_data_dir`]): damage to the small descriptor files that
    /// steer reads — `.attrs` (sorted/cluster flags), `.layout`
    /// (layout descriptor), `<sym>.parted` slices, the `.schema`
    /// table-id header — plus, attached to the first report (or a
    /// synthetic root-only report), root-level problems in `sym`
    /// (the symbol dictionary), `.repl_state`, and `<table>.cluster`.
    /// Live reports leave this empty (a running writer's descriptors
    /// can be mid-publish).
    pub meta_issues: Vec<String>,
    /// WARN-class offline metadata findings: shapes the engine
    /// itself loads as intentionally stale (e.g. a `.layout`
    /// descriptor pair both copies of which still describe the
    /// pre-`ALTER TABLE ... DROP COLUMN` body — the ALTER publish
    /// does not rewrite `.layout`). Reported as `WARN` lines by
    /// `admin verify-data`; deliberately NOT corruption: they do
    /// not change the exit code and `is_clean` ignores them. A
    /// false positive (refusing a healthy tree) is worse than a
    /// miss, so anything that cannot be classified safely lands
    /// here rather than in `meta_issues`.
    pub meta_warns: Vec<String>,
    /// #468: a strict partition manifest (same generation + schema
    /// pin) whose certified prefix no longer verifies — a column
    /// file shorter than its certified length, a prefix CRC
    /// mismatch, a sealed `.parted` disagreement, or a corrupt
    /// manifest. Certified bytes lost after certification is hard
    /// corruption even when a `.checksums` sidecar exists (the
    /// sidecar's shorter-than-recorded shape is benign only for
    /// post-checkpoint truncations the manifest also certifies).
    /// `None` for stale-generation/stale-schema manifests and
    /// compressed generations (legacy/container rules own those).
    pub manifest_issue: Option<String>,
}

impl PartitionChecksumReport {
    /// First hard-corruption verdict, if any (malformed sidecar or a
    /// CRC mismatch): the message recovery refuses boot with.
    pub fn corruption(&self) -> Option<String> {
        if let ChecksumsSidecarState::Corrupt(detail) = &self.sidecar {
            return Some(format!(
                "{}: checksum sidecar corrupt: {detail}",
                self.storage.display()
            ));
        }
        if let Some(issue) = &self.manifest_issue {
            return Some(issue.clone());
        }
        for (name, status) in &self.columns {
            if let ColumnChecksumStatus::Mismatch {
                recorded_len,
                recorded_crc,
                computed_crc,
            } = status
            {
                return Some(format!(
                    "{}: column file checksum mismatch over {recorded_len} bytes \
                     (recorded crc {recorded_crc:#010x}, computed {computed_crc:#010x}) \
                     — bit rot or torn write in checkpointed data",
                    self.storage.join(name).display()
                ));
            }
        }
        None
    }

    /// Whether the report carries no actionable corruption: no hard
    /// corruption (see [`Self::corruption`]), no missing/short column
    /// file, and no WAL/watermark inconsistency.
    /// Whether this partition has no checksum protection at all: a raw
    /// generation with no `.checksums` sidecar (never checkpointed, or
    /// pre-F3). Compressed generations carry container CRCs instead.
    /// Same-length damage inside such a partition cannot be detected
    /// until the next checkpoint writes a sidecar; the offline
    /// verifier reports the count explicitly instead of staying silent
    /// about the blind spot.
    pub fn is_unprotected(&self) -> bool {
        matches!(self.sidecar, ChecksumsSidecarState::Absent) && !self.compressed
    }

    pub fn is_clean(&self) -> bool {
        self.corruption().is_none()
            && self.manifest_issue.is_none()
            && self.length_issues.is_empty()
            && self.wal_issues.is_empty()
            && self.meta_issues.is_empty()
            && !self.columns.iter().any(|(_, s)| {
                matches!(
                    s,
                    ColumnChecksumStatus::MissingFile { .. }
                        | ColumnChecksumStatus::ShorterThanRecorded { .. }
                )
            })
    }
}

/// Column data files covered by the sidecar, in schema order:
/// each column's main file plus its `~var` blob when variable-numeric.
fn column_sidecar_files(schema: &[ColumnDef]) -> Vec<String> {
    let mut out = Vec::with_capacity(schema.len());
    for def in schema {
        out.push(def.name.clone());
        if def.is_var_blob_storage() {
            out.push(crate::types::var_blob_file_name(&def.name));
        }
    }
    out
}

/// CRC32C of the first `len` bytes of `path` (streaming; stops
/// early if the file shrank underfoot).
pub(crate) fn crc32c_of_prefix(path: &Path, len: u64) -> Result<u32> {
    use std::io::Read as _;
    let mut f = File::open(path)?;
    let mut hasher = Crc32cStream::new();
    let mut remaining = len;
    let mut buf = [0u8; 64 * 1024];
    while remaining > 0 {
        let want = remaining.min(buf.len() as u64) as usize;
        let n = f.read(&mut buf[..want])?;
        if n == 0 {
            // Short read: the file shrank underfoot. Returning a
            // CRC over fewer bytes than `len` would silently
            // certify a length the CRC does not cover.
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!(
                    "file {} shrank below recorded length {len} during checksum",
                    path.display()
                ),
            )));
        }
        hasher.update(&buf[..n]);
        remaining -= n as u64;
    }
    Ok(hasher.finish())
}

/// Parse `.checksums` content: header + `<name> <len> <crc32c-hex>`
/// lines + `#end <crc32c-hex>` trailer over all preceding bytes.
/// Err(String) describes the malformation.
pub(crate) fn parse_checksums(
    bytes: &[u8],
) -> std::result::Result<Vec<(String, u64, u32)>, String> {
    let text = std::str::from_utf8(bytes).map_err(|e| format!("not utf-8: {e}"))?;
    let (body, trailer) = text
        .rsplit_once("#end ")
        .ok_or_else(|| "missing #end trailer".to_string())?;
    let trailer_crc = u32::from_str_radix(trailer.trim(), 16)
        .map_err(|_| format!("unparseable #end trailer {trailer:?}"))?;
    let computed = crc32c_fast(body.as_bytes());
    if computed != trailer_crc {
        return Err(format!(
            "trailer CRC {trailer_crc:#010x} != computed {computed:#010x} over preceding bytes"
        ));
    }
    let mut lines = body.lines();
    match lines.next() {
        Some(header) if header == CHECKSUMS_HEADER => {}
        other => {
            return Err(format!(
                "bad header {other:?} (expected {CHECKSUMS_HEADER:?})"
            ));
        }
    }
    let mut entries = Vec::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let mut fields = line.split_whitespace();
        let (Some(name), Some(len), Some(crc)) = (fields.next(), fields.next(), fields.next())
        else {
            return Err(format!("malformed entry line {line:?}"));
        };
        if fields.next().is_some() {
            return Err(format!("malformed entry line {line:?} (extra fields)"));
        }
        let len: u64 = len
            .parse()
            .map_err(|_| format!("unparseable length in entry {line:?}"))?;
        let crc = u32::from_str_radix(crc, 16)
            .map_err(|_| format!("unparseable crc in entry {line:?}"))?;
        entries.push((name.to_string(), len, crc));
    }
    Ok(entries)
}

/// Verify one storage directory's column files against its sidecar,
/// reporting a per-file verdict (never fails on data mismatch —
/// see [`PartitionChecksumReport::corruption`]; Io errors propagate).
pub fn verify_partition_checksums_report(
    storage: &Path,
    schema: &[ColumnDef],
) -> Result<PartitionChecksumReport> {
    let mut report = PartitionChecksumReport {
        storage: storage.to_path_buf(),
        sidecar: ChecksumsSidecarState::Absent,
        columns: Vec::with_capacity(schema.len()),
        length_issues: Vec::new(),
        compressed: false,
        wal_issues: Vec::new(),
        meta_issues: Vec::new(),
        meta_warns: Vec::new(),
        manifest_issue: None,
    };
    // A compressed generation legitimately has no raw column files for
    // its encoded fixed columns; only raw generations must carry every
    // schema column file.
    let raw_generation = !crate::compression::generation_is_compressed(storage);
    report.compressed = !raw_generation;
    let entries: HashMap<String, (u64, u32)> = match fs::read(storage.join(CHECKSUMS_FILE)) {
        Ok(bytes) => match parse_checksums(&bytes) {
            Ok(entries) => {
                report.sidecar = ChecksumsSidecarState::Present;
                entries
                    .into_iter()
                    .map(|(name, len, crc)| (name, (len, crc)))
                    .collect()
            }
            Err(detail) => {
                report.sidecar = ChecksumsSidecarState::Corrupt(detail);
                HashMap::new()
            }
        },
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => HashMap::new(),
        Err(e) => return Err(Error::Io(e)),
    };
    for name in column_sidecar_files(schema) {
        let status = verify_sidecar_file(storage, &name, entries.get(&name), raw_generation)?;
        report.columns.push((name, status));
    }
    // #468: the strict-manifest verdict rides along regardless of
    // sidecar presence (a present sidecar must not mask certified
    // bytes lost after its checkpoint).
    report.manifest_issue = strict_manifest_issue(storage, schema);
    Ok(report)
}

/// Partition root for a storage dir (parent when `storage` is a
/// `gen-NNNNNN` directory, the dir itself for legacy gen 0).
pub(crate) fn partition_root_of_storage(storage: &Path) -> PathBuf {
    match storage.file_name().and_then(|n| n.to_str()) {
        Some(name) if is_generation_name(name) => storage
            .parent()
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| storage.to_path_buf()),
        _ => storage.to_path_buf(),
    }
}

/// #468 strict-manifest verdict for one storage dir: `Some` when a
/// strict manifest's certified prefix fails verification (or the
/// manifest itself refuses to classify), `None` when there is no
/// strict manifest (absent, stale generation/schema, compressed)
/// for legacy/container rules to own.
fn strict_manifest_issue(storage: &Path, schema: &[ColumnDef]) -> Option<String> {
    let root = partition_root_of_storage(storage);
    match crate::manifest_recovery::prepare_boot_cut(&root, storage, schema, 0) {
        Ok(Some(cut)) if cut.strict => {
            crate::manifest_recovery::verify_boot_cut_prefix(&cut, storage, schema)
                .err()
                .map(|e| e.to_string())
        }
        Ok(_) => None,
        Err(e) => Some(e.to_string()),
    }
}

/// Offline column-length audit for one storage directory: every
/// column file must describe the same number of complete rows.
///
/// Raw generations: a fixed-width file's length must be a whole
/// number of rows and all columns must agree on the count (a missing
/// file counts as 0 rows, so a missing file beside non-empty columns
/// is unequal). The variable numeric tier stores `rows + 1` offset
/// entries plus a blob: the offsets must be whole entries, start at
/// 0, be non-decreasing, and end exactly at the blob length.
///
/// Compressed generations: the manifest is the row count. Encoded
/// columns must carry a `.cz` container of exactly the recorded
/// payload length whose CRC matches; RAW siblings must be exactly
/// `rows × width` bytes (absent only when the manifest declares 0
/// rows). An unreadable/invalid manifest is itself an issue.
///
/// This is an offline check only (see
/// [`PartitionChecksumReport::length_issues`]): it never fails the
/// walk, it reports. A healthy stopped tree always passes: writers
/// flush whole rows per column, tombstone/update overlays live in
/// separate pointer files, ALTER backfills new columns, and sealed
/// generations are immutable.
pub(crate) fn column_length_issues(storage: &Path, schema: &[ColumnDef]) -> Vec<String> {
    if crate::compression::generation_is_compressed(storage) {
        return compressed_length_issues(storage, schema);
    }
    let mut issues: Vec<String> = Vec::new();
    let mut rows_by_column: Vec<(String, u64)> = Vec::with_capacity(schema.len());
    for def in schema {
        let path = storage.join(&def.name);
        let len = match fs::metadata(&path) {
            Ok(meta) => meta.len(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                rows_by_column.push((def.name.clone(), 0));
                continue;
            }
            Err(e) => {
                issues.push(format!("column {:?} unreadable: {e}", def.name));
                rows_by_column.push((def.name.clone(), 0));
                continue;
            }
        };
        if def.is_var_blob_storage() {
            let partial = len % 8;
            if partial != 0 {
                issues.push(format!(
                    "column {:?} length {len} is not a whole number of 8-byte \
                     offset entries (partial offset entry: {partial} trailing \
                     byte(s), {} complete row(s))",
                    def.name,
                    (len / 8).saturating_sub(1)
                ));
            }
            let rows = if len == 0 {
                0
            } else {
                (len / 8).saturating_sub(1)
            };
            rows_by_column.push((def.name.clone(), rows));
            if len >= 8 && partial == 0 {
                if let Some(issue) = var_offsets_issue(def, &path, storage) {
                    issues.push(issue);
                }
            }
        } else {
            let width = def.width() as u64;
            if width == 0 {
                continue;
            }
            let partial = len % width;
            if partial != 0 {
                issues.push(format!(
                    "column {:?} length {len} is not a whole number of rows \
                     (width {width}: {} complete row(s) + {partial} trailing \
                     byte(s) of a partial row)",
                    def.name,
                    len / width
                ));
            }
            rows_by_column.push((def.name.clone(), len / width));
        }
    }
    if rows_by_column.windows(2).any(|w| w[0].1 != w[1].1) {
        let summary = rows_by_column
            .iter()
            .map(|(name, rows)| format!("{name}={rows}"))
            .collect::<Vec<_>>()
            .join(", ");
        issues.push(format!("columns have unequal row counts: {summary}"));
    }
    issues
}

/// Variable-numeric pair audit: offsets start at 0, never decrease,
/// and the final offset is exactly the blob length. Returns the
/// first problem found (one issue per column is enough to flag it).
fn var_offsets_issue(def: &ColumnDef, offsets_path: &Path, storage: &Path) -> Option<String> {
    use std::io::{BufReader, Read as _};
    let blob_name = crate::types::var_blob_file_name(&def.name);
    let blob_len = fs::metadata(storage.join(&blob_name)).map_or(0, |m| m.len());
    let file = match File::open(offsets_path) {
        Ok(f) => f,
        Err(e) => return Some(format!("column {:?} offsets unreadable: {e}", def.name)),
    };
    let mut reader = BufReader::with_capacity(64 * 1024, file);
    let mut prev: Option<u64> = None;
    let mut index: u64 = 0;
    let mut last: u64 = 0;
    loop {
        let mut chunk = [0u8; 8];
        match reader.read_exact(&mut chunk) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(_) => return None,
        }
        let value = u64::from_le_bytes(chunk);
        if index == 0 && value != 0 {
            return Some(format!(
                "column {:?} offsets[0] is {value}, expected 0 (blob starts at 0)",
                def.name
            ));
        }
        if let Some(p) = prev {
            if value < p {
                return Some(format!(
                    "column {:?} offsets decrease at entry {index} ({p} -> {value})",
                    def.name
                ));
            }
        }
        prev = Some(value);
        last = value;
        index += 1;
    }
    if index == 0 {
        return Some(format!("column {:?} offsets file is empty", def.name));
    }
    if last != blob_len {
        return Some(format!(
            "column {:?} blob {blob_name:?} length {blob_len} disagrees with \
             final offset {last} (offsets describe {} row(s))",
            def.name,
            index.saturating_sub(1)
        ));
    }
    // Issue #280: with the offsets/blob shapes sane, a text-var
    // dictionary reference must name exactly one whole literal
    // record. This is the offline (verify-data) counterpart of the
    // mmap-pair pair-level walk, so an unprotected column file
    // whose reference lands on an interior 0x01 byte of a literal
    // reports corrupt here too, not only when checksummed.
    if def.is_text_var_column() {
        if let Some(issue) = text_var_ref_issue(def, offsets_path, storage) {
            return Some(issue);
        }
    }
    None
}

/// Offline exact-literal audit for one text-var pair (issue #280,
/// see [`var_offsets_issue`]): the first row whose dictionary
/// reference does not name exactly one whole literal record, as an
/// issue string, or `None` when the pair is exact (or unauditable
/// because the blob file is absent — the length audit already
/// flags a missing blob beside non-zero offsets). Offline-only:
/// reads the pair once, never on a query path.
fn text_var_ref_issue(def: &ColumnDef, offsets_path: &Path, storage: &Path) -> Option<String> {
    let blob_name = crate::types::var_blob_file_name(&def.name);
    let blob_path = storage.join(&blob_name);
    if !blob_path.is_file() {
        return None;
    }
    let offsets = match read_var_offsets(offsets_path) {
        Ok(v) => v,
        Err(e) => {
            return Some(format!(
                "column {:?} text-var offsets unreadable: {e}",
                def.name
            ))
        }
    };
    let blob_file = match File::open(&blob_path) {
        Ok(f) => f,
        Err(e) => {
            return Some(format!(
                "column {:?} text-var blob unreadable: {e}",
                def.name
            ))
        }
    };
    // #458/#464/#470: register this transient audit mapping with an
    // owned pin held across the read below (the `Arc<PinnedMmap>`
    // below unpins on drop); on conflict with an in-flight in-place
    // cut, remap from the now-current length. Identity comes from
    // the opened descriptor's metadata.
    let blob_file_meta = blob_file.metadata().ok();
    let blob = if blob_file_meta.as_ref().map_or(0, |m| m.len()) == 0 {
        None
    } else {
        let mut mapped = None;
        for _attempt in 0..1000 {
            let m = match unsafe { Mmap::map(&blob_file) } {
                Ok(m) => m,
                Err(e) => {
                    return Some(format!(
                        "column {:?} text-var blob unreadable: {e}",
                        def.name
                    ))
                }
            };
            let key = blob_file_meta.as_ref().map_or((0, 0), mapping_key);
            match pin_mapping(m, key) {
                Some(pinned) => {
                    mapped = Some(Arc::new(pinned));
                    break;
                }
                None => continue,
            }
        }
        if mapped.is_none() {
            // 1000 conflicts: a cut kept landing in the window.
            // Fail the audit loudly instead of auditing empty bytes.
            return Some(format!(
                "column {:?} text-var blob unreadable: mapping kept racing a concurrent cut",
                def.name
            ));
        }
        mapped
    };
    let bytes: &[u8] = blob.as_ref().map_or(&[], |b| &b[..]);
    crate::types::text_var_pair_first_bad_row(&offsets, bytes).map(|row| {
        format!(
            "column {:?} text-var record for row {row} is torn or malformed \
             (dictionary reference does not point at an exact literal record)",
            def.name
        )
    })
}

/// Compressed-generation length audit (see [`column_length_issues`]).
fn compressed_length_issues(storage: &Path, schema: &[ColumnDef]) -> Vec<String> {
    let plan = match CompressionPlan::load(storage, schema) {
        Ok(Some(plan)) => plan,
        Ok(None) => {
            return vec!["compression manifest missing from a compressed generation".to_string()];
        }
        Err(e) => return vec![format!("compression manifest invalid: {e}")],
    };
    let mut issues: Vec<String> = Vec::new();
    for (idx, def) in schema.iter().enumerate() {
        let Some(line) = plan.line_for(idx) else {
            issues.push(format!(
                "compression manifest has no line for column {:?}",
                def.name
            ));
            continue;
        };
        if plan.is_encoded(idx) {
            let path = storage.join(crate::compress::cz_file_name(&def.name));
            match fs::metadata(&path) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    issues.push(format!(
                        "encoded column {:?} container {} missing (manifest \
                         declares {} payload bytes for {} rows)",
                        def.name,
                        path.display(),
                        line.payload_len,
                        plan.rows
                    ));
                }
                Err(e) => issues.push(format!("encoded column {:?} unreadable: {e}", def.name)),
                Ok(meta) if meta.len() != line.payload_len => {
                    issues.push(format!(
                        "encoded column {:?} length {} != manifest payload_len {} \
                         ({} rows)",
                        def.name,
                        meta.len(),
                        line.payload_len,
                        plan.rows
                    ));
                }
                Ok(meta) => match crc32c_of_prefix(&path, meta.len()) {
                    Ok(crc) if crc != line.payload_crc32c => {
                        issues.push(format!(
                            "encoded column {:?} payload CRC mismatch \
                             (recorded {payload:#010x}, computed {crc:#010x})",
                            def.name,
                            payload = line.payload_crc32c
                        ));
                    }
                    Ok(_) => {}
                    Err(e) => issues.push(format!("encoded column {:?} unreadable: {e}", def.name)),
                },
            }
        } else {
            // RAW sibling (or an all-RAW generation): exactly
            // `rows × width` bytes, absent only at 0 rows — the same
            // rule the reader's cross-check enforces.
            let expected = if def.is_var_blob_storage() {
                (plan.rows + 1) * 8
            } else {
                plan.rows * def.width() as u64
            };
            match fs::metadata(storage.join(&def.name)) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    if plan.rows > 0 {
                        issues.push(format!(
                            "raw column {:?} file missing beside compression \
                             manifest declaring {} rows",
                            def.name, plan.rows
                        ));
                    }
                }
                Err(e) => issues.push(format!("raw column {:?} unreadable: {e}", def.name)),
                Ok(meta) if meta.len() != expected => {
                    issues.push(format!(
                        "raw column {:?} length {} != manifest rows {} × width {} \
                         (expected {expected} bytes)",
                        def.name,
                        meta.len(),
                        plan.rows,
                        if def.is_var_blob_storage() {
                            8
                        } else {
                            def.width()
                        }
                    ));
                }
                Ok(_) => {
                    // Issue #280: a raw-sibling text-var pair gets
                    // the same exact-literal audit as a raw
                    // generation (helper no-ops when no blob file
                    // sits beside the offsets).
                    if def.is_text_var_column() {
                        if let Some(issue) =
                            text_var_ref_issue(def, &storage.join(&def.name), storage)
                        {
                            issues.push(issue);
                        }
                    }
                }
            }
        }
    }
    issues
}

/// Offline metadata audit for one partition (see
/// [`PartitionChecksumReport::meta_issues`]): `.attrs`, `.layout`,
/// `<symbol>.parted`, the `.schema` `#table` header, and — for every
/// symbol column — that each non-null id is covered by the shared
/// dictionary (`dict_len`; `None` when the dictionary file is missing
/// or unreadable, in which case any used id is flagged). `table_cluster`
/// is the trimmed contents of `<root>/<table>.cluster` when that file
/// exists and parses as a single token.
///
/// Load behaviour this mirrors (measured by damaging each file on a
/// release build): a malformed `.layout` or `.parted` fails the boot
/// or the query (`CorruptColumnFile`); a structurally valid but wrong
/// `.parted` boundary silently serves wrong slices; a `sorted=1` flag
/// on an untouched open partition is trusted verbatim; a missing
/// `.layout` is derived (never flagged). Checks are linear-time and
/// read-only; the expensive ones (body CRC, symbol scans) only run
/// where the descriptors claim sealed/clustered state.
/// Returns `(issues, warns)`: `issues` are META-class findings
/// (corruption), `warns` are WARN-class (see
/// [`PartitionChecksumReport::meta_warns`]). This one function is
/// the single rule shared by `admin verify-data` and the offline
/// backup pre-check (which refuses only on `issues`), so the two
/// gates cannot disagree about a tree: a shape classified WARN
/// here passes both, a shape classified META fails both.
pub(crate) fn metadata_issues(
    part_root: &Path,
    storage: &Path,
    schema: &[ColumnDef],
    dict_len: Option<usize>,
    table_cluster: Option<&str>,
    accepted_table_ids: &[u64],
) -> (Vec<String>, Vec<String>) {
    let mut issues = Vec::new();
    let mut warns = Vec::new();
    attrs_issues(part_root, storage, schema, &mut issues);
    compression_manifest_issues(storage, schema, &mut issues);
    layout_issues(part_root, storage, schema, &mut issues, &mut warns);
    schema_header_issues(part_root, accepted_table_ids, &mut issues);
    for def in schema.iter().filter(|d| d.ty == ColumnType::Symbol) {
        parted_and_coverage_issues(storage, def, dict_len, &mut issues);
    }
    if let Some(cfg) = table_cluster {
        // Sealed cluster config cross-check: a partition whose live
        // parted index and `.attrs` cluster line agree on column C
        // while `<table>.cluster` names a different column has one
        // of the two files damaged (the seal writers keep them equal).
        let attrs_cluster = attributes::read_cluster(part_root);
        if let Some(attrs_col) = &attrs_cluster {
            if attrs_col != cfg {
                for def in schema.iter().filter(|d| d.ty == ColumnType::Symbol) {
                    if let Ok(Some(pi)) = PartedIndex::load(storage, &def.name) {
                        if pi.body_rows() > 0 && def.name == *attrs_col {
                            issues.push(format!(
                                "<table>.cluster names {cfg:?} but this partition's sealed \
                                 cluster column is {attrs_col:?}"
                            ));
                            break;
                        }
                    }
                }
            }
        }
    }
    (issues, warns)
}

/// `.compression` manifest audit (issues #390/#395): when a manifest
/// file exists it must strict-parse (header CRC + canonical text) and
/// validate against the schema — the same `CompressionPlan::load` the
/// engine runs at open. `verify-data`, offline backup (via
/// `metadata_issues`) and online backup (via the staged-tree scan in
/// `ops`) therefore all refuse a byte-flipped manifest instead of
/// shipping it. Absent manifest = raw generation, never flagged.
fn compression_manifest_issues(storage: &Path, schema: &[ColumnDef], issues: &mut Vec<String>) {
    if !storage.join(crate::compress::MANIFEST_FILE_NAME).is_file() {
        return;
    }
    if let Err(e) = CompressionPlan::load(storage, schema) {
        issues.push(format!(".compression manifest invalid: {e}"));
    }
}

/// `.attrs` audit: strict record shapes, no duplicate records, every
/// named column must exist (cluster column must be a symbol column),
/// the `#end` CRC trailer (required since issue #390 — pre-trailer
/// files are flagged here and distrusted by the readers at open) must
/// match, and a
/// `sorted=1` flag on the timestamp column must be true of the raw
/// timestamp file (the engine trusts it on untouched open partitions;
/// recovery repairs it on sealed ones, which is exactly why the
/// offline check belongs here).
fn attrs_issues(part_root: &Path, storage: &Path, schema: &[ColumnDef], issues: &mut Vec<String>) {
    let path = part_root.join(".attrs");
    let bytes = match fs::read(&path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
        Err(e) => {
            issues.push(format!(".attrs unreadable: {e}"));
            return;
        }
    };
    let text = match std::str::from_utf8(&bytes) {
        Ok(t) => t,
        Err(_) => {
            issues.push(".attrs is not valid UTF-8".to_string());
            return;
        }
    };
    // Every writer terminates the file with a newline; a missing one
    // means the tail was cut (the loader would silently drop the
    // partial final record — and with it any flags it carried).
    if !bytes.ends_with(b"\n") {
        issues.push(".attrs does not end with a newline (truncated?)".to_string());
    }
    let mut malformed_lines = 0usize;
    let mut seen_sorted: Vec<&str> = Vec::new();
    let mut seen_grouped: Vec<&str> = Vec::new();
    let mut cluster_lines = 0usize;
    let mut trailer: Option<(usize, &str)> = None; // (byte offset of line, hex)
    let mut offset = 0usize;
    for line in text.split_inclusive('\n') {
        let trimmed = line.trim();
        if let Some(hex) = trimmed.strip_prefix("#end ") {
            trailer = Some((offset, hex.trim()));
        } else if !trimmed.is_empty() && !trimmed.starts_with('#') {
            let toks: Vec<&str> = trimmed.split_whitespace().collect();
            match toks.as_slice() {
                ["sorted", col, flag] if *flag == "0" || *flag == "1" => {
                    if seen_sorted.contains(col) {
                        issues.push(format!(
                            ".attrs has a duplicate `sorted` record for {col:?}"
                        ));
                    }
                    seen_sorted.push(col);
                    if !schema.iter().any(|d| d.name == *col) {
                        issues.push(format!(
                            ".attrs `sorted` record names column {col:?} which is not in the schema"
                        ));
                    }
                    if *flag == "1" {
                        if let Some(def) = schema
                            .iter()
                            .find(|d| d.is_timestamp_column() && d.name == *col)
                        {
                            let ts_path = storage.join(&def.name);
                            if ts_path.is_file() && is_sorted_i64_file(&ts_path) == Some(false) {
                                issues.push(format!(
                                    ".attrs claims column {col:?} is sorted but its data \
                                     is not in non-decreasing order"
                                ));
                            }
                        }
                    }
                }
                ["grouped", col, flag] if *flag == "0" || *flag == "1" => {
                    if seen_grouped.contains(col) {
                        issues.push(format!(
                            ".attrs has a duplicate `grouped` record for {col:?}"
                        ));
                    }
                    seen_grouped.push(col);
                    if !schema.iter().any(|d| d.name == *col) {
                        issues.push(format!(
                            ".attrs `grouped` record names column {col:?} which is not in the schema"
                        ));
                    }
                }
                ["cluster", col] => {
                    cluster_lines += 1;
                    if cluster_lines > 1 {
                        issues.push(".attrs has more than one `cluster` record".to_string());
                    }
                    match schema.iter().find(|d| d.name == *col) {
                        Some(def) if def.ty == ColumnType::Symbol => {}
                        Some(_) => issues.push(format!(
                            ".attrs `cluster` record names {col:?}, which is not a symbol column"
                        )),
                        None => issues.push(format!(
                            ".attrs `cluster` record names column {col:?} which is not in the schema"
                        )),
                    }
                }
                _ => {
                    malformed_lines += 1;
                    if malformed_lines <= 16 {
                        issues.push(format!(".attrs has a malformed record line {trimmed:?}"));
                    } else if malformed_lines == 17 {
                        // Cap the flood: a 1 MB garbage `.attrs` must
                        // not become 100k META lines. One summary
                        // issue still fails the partition.
                        issues.push(
                            ".attrs has further malformed record lines \
                             (suppressed after 16)"
                                .to_string(),
                        );
                        break;
                    }
                }
            }
        }
        offset += line.len();
    }
    // The `#end` CRC trailer is required (issue #390): every writer
    // emits it, so a missing trailer is a pre-CRC file or a truncated
    // tail — the readers distrust both shapes at open, and the audit
    // must not silently accept what open refuses to trust.
    match trailer {
        None => issues.push(
            ".attrs has no `#end` CRC trailer (missing or truncated; \
             every current writer emits one)"
                .to_string(),
        ),
        Some((at, hex)) => {
            let want = u32::from_str_radix(hex, 16).ok().filter(|_| hex.len() == 8);
            match want {
                None => issues.push(format!(".attrs `#end` trailer is malformed: {hex:?}")),
                Some(want) if crc32c_fast(&bytes[..at]) != want => {
                    issues.push(
                        ".attrs `#end` trailer CRC mismatch (file contents were altered \
                         after the flags were written)"
                            .to_string(),
                    );
                }
                _ => {}
            }
        }
    }
}

/// `.layout` audit: the persisted descriptor must parse (the engine
/// refuses boot otherwise) and, when it describes a sealed body, must
/// agree with the live generation it names — `.parted` offsets CRC,
/// full-body content CRC (raw generations), and codec CRC. A torn
/// seal publish (CURRENT flipped, root `.layout` not yet rewritten)
/// is exempted exactly when the generation's own marker descriptor
/// matches the live generation: startup heals that shape.
fn layout_issues(
    part_root: &Path,
    storage: &Path,
    schema: &[ColumnDef],
    issues: &mut Vec<String>,
    warns: &mut Vec<String>,
) {
    let desc = match LayoutDesc::read_from(part_root) {
        Ok(Some(d)) => d,
        Ok(None) => return, // absent derives at load; never flagged
        Err(e) => {
            issues.push(format!(".layout invalid: {e}"));
            return;
        }
    };
    // ALTER-built generation: the ALTER publish flips CURRENT to a
    // rebuilt generation WITHOUT rewriting the root `.layout`
    // (only the seal/compress flip writers do), so the descriptor's
    // body/parted/codec CRCs describe the pre-ALTER body and are
    // stale by construction. The parse check above still applies
    // (that shape is class-A damage everywhere); the value
    // comparisons below are skipped. A later SEAL/COMPRESS of the
    // partition publishes a fresh descriptor in a generation
    // without the marker, restoring full validation.
    if storage.join(".alter-complete").exists() {
        return;
    }
    // Live parted index (any symbol column) + its offsets CRC.
    let mut live_parted: Option<(String, PartedIndex, u32)> = None;
    for def in schema.iter().filter(|d| d.ty == ColumnType::Symbol) {
        if let Ok(Some(pi)) = PartedIndex::load(storage, &def.name) {
            let mut buf = Vec::with_capacity(pi.offsets().len() * 8);
            for &o in pi.offsets() {
                buf.extend_from_slice(&o.to_le_bytes());
            }
            live_parted = Some((def.name.clone(), pi, crc32c_fast(&buf)));
            break;
        }
    }
    let compressed = crate::compression::generation_is_compressed(storage);
    // Stale-descriptor pair (WARN class): the root `.layout` and the
    // live generation's marker copy are byte-identical descriptors
    // (every field, epoch included), yet disagree with the live body
    // CRC. That is exactly the shape an ALTER publish leaves:
    // `ALTER TABLE ... DROP COLUMN` (and TYPE changes) rebuild the
    // live generation over the new schema WITHOUT rewriting either
    // `.layout` copy — only the seal/compress flip writers rewrite
    // them, and they rewrite both together. The loader
    // (`current_layout_desc`) returns the persisted descriptor
    // verbatim and never recomputes `body_crc`; it is only a fence
    // token inside delete/update pointers, so a stale pair loads
    // cleanly and serves correct data. A false positive (refusing
    // a healthy tree) is worse than a miss, so body-CRC mismatches
    // in this shape are WARN, never META. Single-file damage
    // breaks the pair (root != marker) and stays META below; the
    // torn-publish exemption (marker matches live, root stale) is
    // checked first and stays silent, as before. Parted/rows/codec
    // comparisons are NOT downgraded: ALTER publishes preserve
    // rows and offsets, and codec damage keeps its own checks.
    let pair_consistent =
        storage != part_root && matches!(LayoutDesc::read_from(storage), Ok(Some(m)) if m == desc);
    let push_body_crc_finding = |issues: &mut Vec<String>, warns: &mut Vec<String>, msg: String| {
        if pair_consistent {
            warns.push(format!(
                "{msg} — root and generation-marker `.layout` agree with each \
                 other but not with the live body: the descriptor pair is stale \
                 by construction (an ALTER publish does not rewrite `.layout`); \
                 the engine loads this shape cleanly"
            ));
        } else {
            issues.push(msg);
        }
    };
    // Torn-publish exemption: the generation marker descriptor
    // matches the live generation on every field the root descriptor
    // is being compared on (epoch deliberately excluded).
    let marker_matches =
        |body_rows: u64, parted_crc: u32, body_crc: Option<u32>, codec_crc: u32| {
            let Ok(Some(marker)) = LayoutDesc::read_from(storage) else {
                return false;
            };
            marker.body_rows == body_rows
                && marker.parted_crc == parted_crc
                && body_crc.is_none_or(|c| marker.body_crc == c)
                && (codec_crc == 0 || marker.codec_crc == codec_crc)
        };
    if desc.body_rows == 0 {
        // Two legitimate shapes: an unsealed/epoch-only descriptor
        // (all CRCs zero, no parted), and a seal (or compress) of an
        // EMPTY partition (parted present with body 0; its CRCs are
        // over the empty offsets/body and are nonzero). A nonzero
        // codec_crc is legitimate on a compressed generation in
        // both shapes and is validated like any other generation.
        match &live_parted {
            Some((_, pi, pi_crc)) => {
                if pi.body_rows() != 0 || *pi_crc != desc.parted_crc {
                    if !marker_matches(pi.body_rows() as u64, *pi_crc, None, desc.codec_crc) {
                        issues.push(format!(
                            ".layout disagrees with the live parted index (layout \
                             body_rows=0 parted_crc={:#010x}, live body_rows={} \
                             parted_crc={:#010x})",
                            desc.parted_crc,
                            pi.body_rows(),
                            pi_crc
                        ));
                    }
                } else if !compressed {
                    match body_content_crc(storage, schema, 0) {
                        Ok(computed) if computed != desc.body_crc => {
                            if !marker_matches(0, *pi_crc, Some(computed), desc.codec_crc) {
                                push_body_crc_finding(
                                    issues,
                                    warns,
                                    format!(
                                        ".layout body_crc={:#010x} does not match the sealed \
                                         body content (computed {computed:#010x} over 0 rows)",
                                        desc.body_crc
                                    ),
                                );
                            }
                        }
                        Ok(_) => {}
                        Err(e) => push_body_crc_finding(
                            issues,
                            warns,
                            format!(".layout body content unreadable over 0 rows: {e}"),
                        ),
                    }
                }
            }
            None => {
                if desc.parted_crc != 0 || desc.body_crc != 0 {
                    issues.push(format!(
                        ".layout records body_rows=0 but non-zero parted/body CRCs \
                         (parted_crc={:#010x} body_crc={:#010x}) with no live \
                         parted index",
                        desc.parted_crc, desc.body_crc
                    ));
                }
            }
        }
        if desc.codec_crc != 0 {
            let computed = match CompressionPlan::load(storage, schema) {
                Ok(Some(plan)) => plan.computed_codec_crc(storage, schema).ok(),
                _ => None,
            };
            let (m_rows, m_parted_crc) = match &live_parted {
                Some((_, pi, pi_crc)) => (pi.body_rows() as u64, *pi_crc),
                None => (0, desc.parted_crc),
            };
            if computed != Some(desc.codec_crc)
                && !marker_matches(m_rows, m_parted_crc, None, computed.unwrap_or(0))
            {
                issues.push(format!(
                    ".layout codec_crc={:#010x} does not match the live compression \
                     manifest and containers",
                    desc.codec_crc
                ));
            }
        }
        return;
    }
    let Some((_, pi, pi_crc)) = &live_parted else {
        issues.push(format!(
            ".layout records {} sealed body rows but the live generation has \
             no valid parted index",
            desc.body_rows
        ));
        return;
    };
    if (pi.body_rows() as u64) != desc.body_rows || *pi_crc != desc.parted_crc {
        if !marker_matches(pi.body_rows() as u64, *pi_crc, None, desc.codec_crc) {
            issues.push(format!(
                ".layout disagrees with the live parted index (layout body_rows={} \
                 parted_crc={:#010x}, live body_rows={} parted_crc={:#010x})",
                desc.body_rows,
                desc.parted_crc,
                pi.body_rows(),
                pi_crc
            ));
        }
        // Body/codec comparisons need the rows to line up; the
        // mismatch above already flags this partition.
        return;
    }
    if !compressed {
        // Raw generation: the persisted body_crc is the full-body
        // content CRC over the first body_rows rows.
        match body_content_crc(storage, schema, desc.body_rows) {
            Ok(computed) if computed != desc.body_crc => {
                if !marker_matches(
                    pi.body_rows() as u64,
                    *pi_crc,
                    Some(computed),
                    desc.codec_crc,
                ) {
                    push_body_crc_finding(
                        issues,
                        warns,
                        format!(
                            ".layout body_crc={:#010x} does not match the sealed body \
                             content (computed {computed:#010x} over {} rows)",
                            desc.body_crc, desc.body_rows
                        ),
                    );
                }
            }
            Ok(_) => {}
            Err(e) => push_body_crc_finding(
                issues,
                warns,
                format!(".layout body content unreadable: {e}"),
            ),
        }
    }
    // Compressed generations carry a content body_crc the derived
    // run-based CRC cannot reproduce (see the seal-heal notes), so
    // body_crc is never compared there; codec_crc is.
    if desc.codec_crc != 0 {
        let codec_ok = match CompressionPlan::load(storage, schema) {
            Ok(Some(plan)) => plan
                .computed_codec_crc(storage, schema)
                .map(|c| c == desc.codec_crc)
                .unwrap_or(false),
            _ => false,
        };
        if !codec_ok && !marker_matches(pi.body_rows() as u64, *pi_crc, None, 0) {
            issues.push(format!(
                ".layout codec_crc={:#010x} does not match the live compression \
                 manifest and containers",
                desc.codec_crc
            ));
        }
    }
    let rows = live_partition_rows(part_root, schema) as u64;
    if desc.body_rows > rows
        && !marker_matches(pi.body_rows() as u64, *pi_crc, None, desc.codec_crc)
    {
        issues.push(format!(
            ".layout body_rows={} exceeds the partition's {rows} rows",
            desc.body_rows
        ));
    }
}

/// Parse the `name_epoch` lines of `<root>/.repl_state` (offline,
/// read-only): table name -> table id recorded for its current
/// generation (`0` = the name is currently absent). Malformed lines
/// are ignored, mirroring the loader (`ReplState::load`).
fn read_name_epoch_table_ids(root: &Path) -> HashMap<String, u64> {
    let mut out = HashMap::new();
    let Ok(text) = fs::read_to_string(root.join(".repl_state")) else {
        return out;
    };
    for line in text.lines() {
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        if key.trim() != "name_epoch" {
            continue;
        }
        let mut parts = value.trim_end().split('\t');
        let (Some(hex_name), Some(_seq), Some(id), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        if hex_name.len() % 2 != 0 {
            continue;
        }
        let bytes: Option<Vec<u8>> = hex_name
            .as_bytes()
            .chunks(2)
            .map(|chunk| {
                std::str::from_utf8(chunk)
                    .ok()
                    .and_then(|hex| u8::from_str_radix(hex, 16).ok())
            })
            .collect();
        let Some(bytes) = bytes else { continue };
        let Ok(name) = String::from_utf8(bytes) else {
            continue;
        };
        if let Ok(id) = id.parse::<u64>() {
            out.insert(name, id);
        }
    }
    out
}

/// `.schema` `#table` ids the offline audit accepts, per table name.
///
/// The `#table` id is the table's *identity*, not a function of its
/// current name (#210): `stable_table_id` derives it from the name at
/// CREATE time — the one moment every node can agree without a
/// registry — and from then on it is carried across renames (the
/// `RenameTable` record's `table_id`, the durable `name_epoch` map,
/// snapshot manifests, and the startup heal's split-rename detection
/// all treat it as the identity that survives a name change). So a
/// clean `ALTER TABLE t RENAME TO t2` legitimately leaves every
/// partition stamped with `stable_table_id("t")`, and an audit that
/// demands the *current* name's id rejects every renamed table
/// forever.
///
/// Accepted ids for a table are therefore:
/// - the name-derived id of the current name (never renamed, or
///   renamed back), and
/// - the identity proven by the tree itself: the `name_epoch` id
///   recorded for the current name in `.repl_state` when present
///   and nonzero (the authoritative offline evidence on a
///   replicated/manual tree: CREATE, RENAME (both the direct path
///   and WAL replay), DROP and snapshot install all persist a
///   nonzero epoch id for every live name, so a table that has
///   partitions but whose epoch line is missing or `0` while the
///   tree carries epoch evidence contradicts its own state and
///   is flagged, never silently accepted).
///
/// The single-consistent-id fallback applies **only** to a tree
/// with no epoch evidence at all (no parseable `name_epoch` line
/// anywhere): an in-memory/embedded tree or one written before
/// epoch records existed. There, internal consistency is the only
/// evidence — a table-wide consistent id is exactly what a
/// completed rename leaves behind — so that one id is accepted
/// too. The fallback is deliberately tree-wide, not per table:
/// with any epoch line present, a foreign id on a table whose own
/// line was removed or zeroed is damage, not a rename (a real
/// rename into that name always wrote its nonzero line).
///
/// A flipped digit is still caught whenever the tree carries
/// redundancy against it: with epoch evidence present any id
/// that is neither the name-derived nor the recorded epoch id is
/// flagged, and in an epoch-less tree a partition disagreeing
/// with its siblings (and with the name-derived id) is flagged.
/// What no offline audit can distinguish is a *uniformly* rewritten
/// id in an epoch-less tree from a completed rename — the bytes are
/// identical — so that shape is accepted, as every legitimately
/// renamed tree requires. Name reuse after a rename (both the
/// renamed table and a fresh table under the old name carrying the
/// same name-derived genesis id) is a legitimate state here; the
/// replicated consumers that must not conflate the two generations
/// distinguish them by log position (`name_epoch` seq + stale-record
/// skip), not by this header.
pub(crate) fn accepted_table_ids_by_table(root: &Path) -> HashMap<String, Vec<u64>> {
    let epochs = read_name_epoch_table_ids(root);
    let mut distinct: HashMap<String, Vec<u64>> = HashMap::new();
    if let Ok(date_dirs) = fs::read_dir(root) {
        for date_entry in date_dirs.flatten() {
            let date_path = date_entry.path();
            if !date_path.is_dir() {
                continue;
            }
            let Ok(table_dirs) = fs::read_dir(&date_path) else {
                continue;
            };
            for table_entry in table_dirs.flatten() {
                let part_root = table_entry.path();
                if !part_root.is_dir() {
                    continue;
                }
                let table = table_entry.file_name().to_string_lossy().into_owned();
                let entry = distinct.entry(table).or_default();
                if let Ok(parsed) = crate::types::read_schema_file_full(&part_root.join(".schema"))
                {
                    if let Some(id) = parsed.table_id {
                        if !entry.contains(&id) {
                            entry.push(id);
                        }
                    }
                }
            }
        }
    }
    // The consistent-id fallback is gated on the WHOLE tree having
    // no epoch evidence (no parseable `name_epoch` line at all), not
    // on this table's line alone (#227): when any line exists, a
    // missing/`0` line for a table that still has partitions whose
    // id is neither name-derived nor epoch-recorded is flagged.
    let has_epoch_evidence = !epochs.is_empty();
    let mut out: HashMap<String, Vec<u64>> = HashMap::new();
    for (table, ids) in distinct {
        let mut accepted = vec![crate::types::stable_table_id(&table)];
        if let Some(epoch_id) = epochs.get(&table).copied().filter(|id| *id != 0) {
            accepted.push(epoch_id);
        } else if !has_epoch_evidence && ids.len() == 1 {
            accepted.push(ids[0]);
        }
        accepted.sort_unstable();
        accepted.dedup();
        out.insert(table, accepted);
    }
    out
}

/// `.schema` `#table` header audit: when present, the id must be one
/// of the table's accepted identity ids (see
/// [`accepted_table_ids_by_table`]) — the current name's derived id,
/// the `name_epoch`-proven identity, or (only in a tree with no
/// epoch evidence at all) the table-wide consistent identity a
/// rename carries. `#version` has no offline redundancy
/// and is not checked here.
fn schema_header_issues(part_root: &Path, accepted_table_ids: &[u64], issues: &mut Vec<String>) {
    // Writers terminate every line (and the file) with `\n`; a
    // missing final newline means the tail was cut — the schema
    // reader silently drops the partial last column line.
    if let Ok(bytes) = fs::read(part_root.join(".schema")) {
        if !bytes.is_empty() && !bytes.ends_with(b"\n") {
            issues.push(".schema does not end with a newline (truncated?)".to_string());
        }
    }
    let Some(table) = part_root.file_name().and_then(|n| n.to_str()) else {
        return;
    };
    if let Ok(parsed) = crate::types::read_schema_file_full(&part_root.join(".schema")) {
        if let Some(id) = parsed.table_id {
            if !accepted_table_ids.contains(&id) {
                issues.push(format!(
                    ".schema #table id {id} does not match table {table:?} \
                     (accepted ids {accepted_table_ids:?})"
                ));
            }
        }
    }
}

/// Streaming audit of one symbol column: `.parted` structural load,
/// parted-slice contents against the raw ids (raw generations only —
/// an encoded `.cz` column has no raw bytes to compare), and
/// dictionary coverage of every non-null id.
fn parted_and_coverage_issues(
    storage: &Path,
    def: &ColumnDef,
    dict_len: Option<usize>,
    issues: &mut Vec<String>,
) {
    // Declared TEXT/VARCHAR columns (issue #226) hold offsets, not
    // dictionary ids: no parted/coverage audit applies (their pair
    // is audited by `var_offsets_issue` via the length audit).
    if def.is_text_var_column() {
        return;
    }
    use std::io::Read as _;
    let parted = match PartedIndex::load(storage, &def.name) {
        Ok(pi) => pi,
        Err(e) => {
            issues.push(format!(
                "parted index for {col:?} invalid: {e}",
                col = def.name
            ));
            None
        }
    };
    let col_path = storage.join(&def.name);
    let Ok(file) = File::open(&col_path) else {
        return; // absent (encoded column or missing file): length audit owns it
    };
    let offsets: Vec<u64> = parted
        .as_ref()
        .map(|pi| pi.offsets().to_vec())
        .unwrap_or_default();
    let body_rows = parted.as_ref().map_or(0, |pi| pi.body_rows());
    let num_symbols = parted.as_ref().map_or(0, |pi| pi.num_symbols());
    let mut reader = std::io::BufReader::with_capacity(64 * 1024, file);
    let mut buf = [0u8; 64 * 1024];
    let mut row: u64 = 0;
    let mut slot: usize = 0;
    let mut parted_flagged = false;
    let mut coverage_flagged = false;
    loop {
        let n = match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(_) => break,
        };
        for chunk in buf[..n].as_chunks::<4>().0 {
            let id = u32::from_le_bytes(*chunk);
            if id != crate::types::SYMBOL_NULL && !coverage_flagged {
                match dict_len {
                    Some(len) if (id as usize) >= len => {
                        issues.push(format!(
                            "symbol column {col:?} uses dictionary id {id} but the \
                             dictionary holds only {len} entries",
                            col = def.name
                        ));
                        coverage_flagged = true;
                    }
                    None => {
                        issues.push(format!(
                            "symbol column {col:?} uses dictionary id {id} but the \
                             symbol dictionary is missing or unreadable",
                            col = def.name
                        ));
                        coverage_flagged = true;
                    }
                    _ => {}
                }
            }
            if parted.is_some() && row < body_rows as u64 && !parted_flagged {
                while slot + 1 < offsets.len() && offsets[slot + 1] <= row {
                    slot += 1;
                }
                let expected = if slot < num_symbols {
                    slot as u32
                } else {
                    crate::types::SYMBOL_NULL
                };
                if id != expected {
                    issues.push(format!(
                        "parted slice for symbol slot {slot} in column {col:?} \
                         contains row {row} with dictionary id {id} (expected {expected})",
                        col = def.name
                    ));
                    parted_flagged = true;
                }
            }
            row += 1;
        }
        if n < buf.len() {
            break;
        }
    }
    if let Some(pi) = &parted {
        if pi.body_rows() as u64 > row {
            issues.push(format!(
                "parted index for {col:?} claims {} body rows but the column \
                 holds only {row}",
                pi.body_rows(),
                col = def.name
            ));
        }
    }
}

/// Audit a length-prefixed dictionary file (v2, or v3 with per-entry
/// CRCs since issue #390): a torn final entry (incomplete length,
/// payload or CRC) is an issue the writer open truncates; a complete
/// entry with a wrong CRC never parses (the error above); duplicate
/// entries can never be produced by interning.
fn sym_dictionary_audit_v2(bytes: &[u8]) -> (Option<usize>, Vec<String>) {
    let parsed = match crate::symbol::parse_sym_bytes(bytes) {
        Ok(p) => p,
        Err(e) => {
            return (
                None,
                vec![format!("symbol dictionary `sym` is corrupt: {e}")],
            )
        }
    };
    let mut issues = Vec::new();
    if parsed.complete_len < bytes.len() {
        issues.push(
            "symbol dictionary `sym` has a torn final entry \
             (incomplete length, payload or entry CRC, or a zero-filled \
             partial-sector tail; the server truncates it on open)"
                .to_string(),
        );
    }
    let mut seen = std::collections::HashSet::new();
    let mut dups = 0usize;
    let mut first_dup: Option<&str> = None;
    for symbol in &parsed.symbols {
        if !seen.insert(symbol.as_str()) {
            dups += 1;
            if first_dup.is_none() {
                first_dup = Some(symbol.as_str());
            }
        }
    }
    if dups > 0 {
        issues.push(format!(
            "symbol dictionary `sym` contains {dups} duplicate entries (first: {first_dup:?}); \
             interning can never produce duplicates"
        ));
    }
    (Some(parsed.symbols.len()), issues)
}

/// Read `<root>/sym` once: returns (dictionary length, issues). A
/// missing file yields `(None, [])` — per-partition coverage flags it
/// only when a column actually uses ids (an absent dictionary beside
/// no symbol data is what a fresh/read-only open creates anyway).
pub(crate) fn sym_dictionary_audit(root: &Path) -> (Option<usize>, Vec<String>) {
    let path = root.join("sym");
    let bytes = match fs::read(&path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return (None, Vec::new()),
        Err(e) => return (None, vec![format!("symbol dictionary unreadable: {e}")]),
    };
    if crate::symbol::sym_is_crc_format(&bytes) {
        return sym_dictionary_audit_v2(&bytes);
    }
    if crate::symbol::sym_is_new_format(&bytes) {
        // v2 length-prefixed but CRC-less (issue #390): the writer
        // open migrates it to v3, so a stopped tree still carrying v2
        // has no damage detection on its dictionary bytes — flag it
        // (and keep the shape checks below) instead of auditing blind.
        let (len, mut issues) = sym_dictionary_audit_v2(&bytes);
        issues.insert(
            0,
            "symbol dictionary `sym` is in the pre-CRC v2 format with no \
             checksum coverage (open it with a writer to migrate to the \
             CRC-protected format)"
                .to_string(),
        );
        return (len, issues);
    }
    let text = match std::str::from_utf8(&bytes) {
        Ok(t) => t,
        Err(_) => {
            return (
                None,
                vec![
                    "symbol dictionary `sym` is not valid UTF-8 (the server refuses \
                     to open it)"
                        .to_string(),
                ],
            );
        }
    };
    let mut issues = Vec::new();
    if !bytes.is_empty() && bytes.last() != Some(&b'\n') {
        issues.push(
            "symbol dictionary `sym` has a final line without a trailing newline \
             (a torn append; the server truncates it on open)"
                .to_string(),
        );
    }
    if bytes.contains(&b'\r') {
        issues.push(
            "symbol dictionary `sym` contains CR bytes (symbols can never contain them)"
                .to_string(),
        );
    }
    let mut seen = std::collections::HashSet::new();
    let mut dups = 0usize;
    let mut first_dup: Option<&str> = None;
    for line in text.lines() {
        if !seen.insert(line) {
            dups += 1;
            if first_dup.is_none() {
                first_dup = Some(line);
            }
        }
    }
    if dups > 0 {
        issues.push(format!(
            "symbol dictionary `sym` contains {dups} duplicate entries (first: {first_dup:?}); \
             interning can never produce duplicates"
        ));
    }
    if !bytes.is_empty() {
        // Legacy line format carries no checksum coverage at all
        // (issue #390): flag it like the v2 shape above; the writer
        // open migrates it to the CRC-protected v3 format.
        issues.insert(
            0,
            "symbol dictionary `sym` is in the legacy line format with no \
             checksum coverage (open it with a writer to migrate to the \
             CRC-protected format)"
                .to_string(),
        );
    }
    (Some(text.lines().count()), issues)
}

/// Dictionary length only (backup pre-check reuse; `None` when the
/// file is missing or not valid UTF-8 — see [`sym_dictionary_audit`]
/// for the issue-producing variant).
pub(crate) fn sym_dictionary_len(root: &Path) -> Option<usize> {
    let bytes = fs::read(root.join("sym")).ok()?;
    if crate::symbol::sym_is_new_format(&bytes) {
        return crate::symbol::parse_sym_bytes(&bytes)
            .ok()
            .map(|p| p.symbols.len());
    }
    let text = std::str::from_utf8(&bytes).ok()?;
    Some(text.lines().count())
}

/// `.repl_state` audit: strict key=value shape (the loader silently
/// defaults unparseable numbers and drops malformed lines), no
/// duplicated singleton keys, numeric fields must parse, mode/role
/// must be known spellings, `seal_synced_seq <= synced_seq`, and —
/// when `wal_max_seq` is given (WAL records exist) — the persisted
/// applied/synced seqs must not run ahead of the retained log.
/// Absence is fine (fresh defaults, legacy dirs). Unknown keys are
/// ignored (forward compatibility, matching the loader).
pub(crate) fn repl_state_issues(root: &Path, wal_max_seq: Option<u64>) -> Vec<String> {
    let path = root.join(".repl_state");
    let text = match fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(e) => return vec![format!(".repl_state unreadable: {e}")],
    };
    let mut issues = Vec::new();
    // The writer terminates every line (and the file) with `\n`; a
    // missing final newline means the tail was cut and the partial
    // last key is silently lost by the loader.
    if !text.is_empty() && !text.ends_with('\n') {
        issues.push(".repl_state does not end with a newline (truncated?)".to_string());
    }
    const NUMERIC: [&str; 9] = [
        "term",
        "applied_seq",
        "synced_seq",
        "seal_synced_seq",
        "last_write_seq",
        "acked_floor",
        "snap_base_seq",
        "snap_base_term",
        "needs_snapshot_seq",
    ];
    let mut seen: Vec<String> = Vec::new();
    let mut values: std::collections::HashMap<String, String> = HashMap::new();
    for line in text.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let Some((k, v)) = line.split_once('=') else {
            issues.push(format!(
                ".repl_state line without `key=value` shape: {line:?} (the loader \
                 silently ignores it)"
            ));
            continue;
        };
        let key = k.trim();
        // Keys are `[a-z][a-z0-9_]*` by construction. Anything else
        // (e.g. NUL bytes splicing two keys together) makes the
        // loader silently ignore the line and default the real key.
        let key_ok = !key.is_empty()
            && key.bytes().next().is_some_and(|b| b.is_ascii_lowercase())
            && key
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
        if !key_ok {
            issues.push(format!(
                ".repl_state has a malformed key {key:?} (the loader silently \
                 ignores the line)"
            ));
        }
        // Raw control bytes (NULs from a zeroed range) are never
        // written; tab is legitimate only inside `name_epoch` values.
        if line.chars().any(|c| (c as u32) < 0x20 && c != '\t') {
            issues.push(format!(
                ".repl_state line contains raw control bytes: {line:?}"
            ));
        }
        if key != "name_epoch" {
            if seen.iter().any(|s| s == key) {
                issues.push(format!(".repl_state repeats the `{key}` key"));
            }
            seen.push(key.to_string());
            values.insert(key.to_string(), v.trim().to_string());
        }
        if NUMERIC.contains(&key) && v.trim().parse::<u64>().is_err() {
            issues.push(format!(
                ".repl_state `{key}` value {v:?} is not a number (the loader \
                 silently defaults it to 0)"
            ));
        }
        if key == "snap_base_crc" {
            let t = v.trim();
            if t.is_empty() || t.len() > 8 || !t.bytes().all(|b| b.is_ascii_hexdigit()) {
                issues.push(format!(
                    ".repl_state `snap_base_crc` value {v:?} is not hex"
                ));
            }
        }
        if key == "mode" && !matches!(v.trim(), "manual" | "raft") {
            issues.push(format!(".repl_state `mode` value {v:?} is not manual/raft"));
        }
        if key == "role"
            && !matches!(
                v.trim(),
                "leader" | "replica" | "standby" | "follower" | "standalone" | "fenced"
            )
        {
            issues.push(format!(
                ".repl_state `role` value {v:?} is not a known role"
            ));
        }
        if key == "name_epoch" {
            let mut parts = v.trim_end().split('\t');
            let ok = matches!((parts.next(), parts.next(), parts.next(), parts.next()),
                (Some(name), Some(seq), Some(id), None)
                if !name.is_empty()
                    && name.len() % 2 == 0
                    && name.bytes().all(|b| b.is_ascii_hexdigit())
                    && seq.parse::<u64>().is_ok()
                    && id.parse::<u64>().is_ok());
            if !ok {
                issues.push(format!(
                    ".repl_state `name_epoch` entry is malformed: {v:?} (the loader \
                     silently ignores it)"
                ));
            }
        }
    }
    let num = |k: &str| values.get(k).and_then(|v| v.parse::<u64>().ok());
    if let (Some(seal), Some(synced)) = (num("seal_synced_seq"), num("synced_seq")) {
        if seal > synced {
            issues.push(format!(
                ".repl_state seal_synced_seq={seal} is ahead of synced_seq={synced} \
                 (the seal watermark can never pass the data watermark)"
            ));
        }
    }
    if let Some(max) = wal_max_seq {
        if let Some(applied) = num("applied_seq") {
            if applied > max {
                issues.push(format!(
                    ".repl_state applied_seq={applied} is ahead of the retained \
                     WAL (max seq {max})"
                ));
            }
        }
        if let Some(synced) = num("synced_seq") {
            if synced > max {
                issues.push(format!(
                    ".repl_state synced_seq={synced} is ahead of the retained \
                     WAL (max seq {max})"
                ));
            }
        }
    }
    issues
}

/// `<root>/<table>.cluster` audit for one table: content must be a
/// single token (the writer emits `<col>\n`); when the table's schema
/// is known the column must exist and be a symbol column (the loader
/// silently drops the config otherwise, unsticking future seals).
pub(crate) fn cluster_file_issues(
    root: &Path,
    table: &str,
    schema: Option<&[ColumnDef]>,
) -> Vec<String> {
    let path = root.join(format!("{table}.cluster"));
    let text = match fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(e) => return vec![format!("{table}.cluster unreadable: {e}")],
    };
    let mut issues = Vec::new();
    // The writer emits exactly `<col>\n`; a missing final newline
    // means the file was cut short.
    if !text.is_empty() && !text.ends_with('\n') {
        issues.push(format!(
            "{table}.cluster does not end with a newline (truncated?)"
        ));
    }
    let col = text.trim();
    if col.is_empty() || col.split_whitespace().count() != 1 {
        issues.push(format!(
            "{table}.cluster does not contain exactly one column name: {text:?}"
        ));
        return issues;
    }
    if let Some(schema) = schema {
        match schema.iter().find(|d| d.name == col) {
            Some(def) if def.ty == ColumnType::Symbol => {}
            Some(_) => issues.push(format!(
                "{table}.cluster names {col:?}, which is not a symbol column \
                 (the loader silently drops the cluster config)"
            )),
            None => issues.push(format!(
                "{table}.cluster names column {col:?} which is not in the schema \
                 (the loader silently drops the cluster config)"
            )),
        }
    }
    issues
}

/// Trimmed single-token contents of `<root>/<table>.cluster`, when
/// the file exists in that shape (the shape issue itself is reported
/// by [`cluster_file_issues`]).
pub(crate) fn read_cluster_config(root: &Path, table: &str) -> Option<String> {
    let text = fs::read_to_string(root.join(format!("{table}.cluster"))).ok()?;
    let col = text.trim();
    if col.is_empty() || col.split_whitespace().count() != 1 {
        return None;
    }
    Some(col.to_string())
}

/// Per-file sidecar verdict (see [`ColumnChecksumStatus`]).
fn verify_sidecar_file(
    storage: &Path,
    name: &str,
    entry: Option<&(u64, u32)>,
    raw_generation: bool,
) -> Result<ColumnChecksumStatus> {
    let path = storage.join(name);
    let meta = match fs::metadata(&path) {
        Ok(m) => Some(m),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(Error::Io(e)),
    };
    let Some(&(recorded_len, recorded_crc)) = entry else {
        // No sidecar entry: normally unverified, but a raw generation
        // with a missing schema column file (e.g. an interrupted DROP
        // left `.schema` behind without its columns) can never be
        // healthy; surface it even without a sidecar.
        return match (meta, raw_generation) {
            (None, true) => Ok(ColumnChecksumStatus::MissingFile { recorded_len: 0 }),
            _ => Ok(ColumnChecksumStatus::Unverified),
        };
    };
    let actual_len = match meta {
        Some(m) => m.len(),
        None => return Ok(ColumnChecksumStatus::MissingFile { recorded_len }),
    };
    if actual_len < recorded_len {
        return Ok(ColumnChecksumStatus::ShorterThanRecorded {
            recorded_len,
            actual_len,
        });
    }
    let computed_crc = crc32c_of_prefix(&path, recorded_len)?;
    if computed_crc != recorded_crc {
        return Ok(ColumnChecksumStatus::Mismatch {
            recorded_len,
            recorded_crc,
            computed_crc,
        });
    }
    if actual_len == recorded_len {
        Ok(ColumnChecksumStatus::Ok)
    } else {
        Ok(ColumnChecksumStatus::OkPrefix {
            recorded_len,
            extra_bytes: actual_len - recorded_len,
        })
    }
}

/// Recovery gate: hard-refuse (`CorruptColumnFile`) when the
/// sidecar is malformed or a checkpointed column file's bytes no
/// longer match it. Unverified / prefix-only / shorter-than-recorded
/// states are not corruption (see the F3 block comment above).
pub(crate) fn verify_partition_checksums(storage: &Path, schema: &[ColumnDef]) -> Result<()> {
    let report = verify_partition_checksums_report(storage, schema)?;
    match report.corruption() {
        Some(msg) => Err(Error::CorruptColumnFile(msg)),
        None => Ok(()),
    }
}

/// Process-lifetime memo for partition checksum verdicts, keyed by
/// (storage dir, schema fingerprint, sidecar content CRC, manifest
/// content CRC): a sidecar or manifest rewrite (checkpoint /
/// generation publish / deferred sync) changes the key and forces a
/// fresh verification, while appends — which never rewrite
/// checkpointed prefix bytes — reuse the verdict. Recovery,
/// `VERIFY TABLE`, and `admin verify-data` always verify fresh and
/// never consult this cache; a snapshot swap clears it (the tree
/// under the same paths was replaced wholesale).
///
/// The key alone cannot see a column file restored/truncated in
/// place (#468: copying certified bytes back over a torn file
/// changes neither sidecar nor manifest CRC), so each entry also
/// stores a (length, mtime) snapshot of the schema column files it
/// was computed against. A healthy verdict stays valid while files
/// only grow by appends; a damaged verdict is rechecked on ANY
/// snapshot change (length or mtime — a same-length restore must
/// clear it); any shrink rechecks even a healthy verdict.
type ChecksumVerdictKey = (PathBuf, u32, u32, u32);
type ChecksumVerdict = (
    Option<String>,
    Vec<(Option<u64>, Option<std::time::SystemTime>)>,
);
static CHECKSUM_VERDICTS: OnceLock<Mutex<HashMap<ChecksumVerdictKey, ChecksumVerdict>>> =
    OnceLock::new();

/// Metadata snapshot of the schema column files in `storage`:
/// (length, modified time) per column, `None` when missing. Stat
/// only — never reads column bytes.
fn column_file_snapshot(
    storage: &Path,
    schema: &[ColumnDef],
) -> Vec<(Option<u64>, Option<std::time::SystemTime>)> {
    schema
        .iter()
        .map(|column| match fs::metadata(storage.join(&column.name)) {
            Ok(meta) => (Some(meta.len()), meta.modified().ok()),
            Err(_) => (None, None),
        })
        .collect()
}

/// Drop every memoized checksum/manifest verdict. Called when the
/// data root was replaced wholesale (snapshot install / rollback):
/// the same storage paths now hold different bytes, and a keyed
/// verdict computed against the old tree must never answer for the
/// new one.
pub(crate) fn clear_partition_checksum_verdicts() {
    if let Some(cache) = CHECKSUM_VERDICTS.get() {
        crate::lock(cache).clear();
    }
}

/// Memoized hard-corruption verdict for one storage dir: `Some`
/// when the sidecar is malformed, a checkpointed column file fails
/// its recorded CRC, or a strict partition manifest's certified
/// prefix no longer verifies (see
/// [`PartitionChecksumReport::corruption`]; #468: the manifest
/// verdict applies even when a sidecar is present — the sidecar's
/// shorter-than-recorded benign shape must not mask certified
/// bytes lost after the sidecar checkpoint). No certification
/// record at all yields `None` (unverified here; recovery owns
/// those verdicts).
fn partition_checksum_error(storage: &Path, schema: &[ColumnDef]) -> Option<String> {
    let sidecar_crc = fs::read(storage.join(CHECKSUMS_FILE))
        .map(|b| crc32c_fast(&b))
        .unwrap_or(0);
    let root = partition_root_of_storage(storage);
    let manifest_crc = fs::read(root.join(".manifest"))
        .map(|b| crc32c_fast(&b))
        .unwrap_or(0);
    let schema_crc = crc32c_fast(format!("{schema:?}").as_bytes());
    let key = (storage.to_path_buf(), schema_crc, sidecar_crc, manifest_crc);
    let snapshot = column_file_snapshot(storage, schema);
    let cache = CHECKSUM_VERDICTS.get_or_init(|| Mutex::new(HashMap::new()));
    {
        let cache = crate::lock(cache);
        if let Some((verdict, stored)) = cache.get(&key) {
            let still_valid = match verdict {
                // Healthy: appends only grow files and never rewrite
                // checkpointed prefixes, so growth keeps the verdict;
                // any shrink (truncate/restore-cut/delete) rechecks.
                None => snapshot
                    .iter()
                    .zip(stored.iter())
                    .all(|((len, _), (was, _))| len.unwrap_or(0) >= was.unwrap_or(0)),
                // Damaged: the way out is restoring bytes in place,
                // which may keep lengths (same-length rewrite) — any
                // length/mtime change forces a fresh verification.
                Some(_) => snapshot == *stored,
            };
            if still_valid {
                return verdict.clone();
            }
        }
    }
    let report = verify_partition_checksums_report(storage, schema).ok()?;
    let verdict = report.corruption();
    let mut cache = crate::lock(cache);
    if cache.len() >= 4096 && !cache.contains_key(&key) {
        cache.clear();
    }
    cache.insert(key, (verdict.clone(), snapshot));
    verdict
}

/// Identity of a storage directory (device + inode on Unix), used
/// to tell a superseded generation from the directory a sidecar
/// write started on: a generation publish (or DROP) removes the
/// old generation directory and a later publish may recreate the
/// same generation name with different bytes.
#[cfg(unix)]
fn storage_dir_identity(storage: &Path) -> Option<(u64, u64)> {
    use std::os::unix::fs::MetadataExt as _;
    fs::metadata(storage).ok().map(|m| (m.dev(), m.ino()))
}

#[cfg(not(unix))]
fn storage_dir_identity(_storage: &Path) -> Option<(u64, u64)> {
    None
}

/// Whether `storage` no longer is the directory a sidecar write
/// started on (removed, or removed and recreated under the same
/// generation name by a publish). A sidecar computed from a
/// superseded generation must never be published: the publisher
/// owns the new generation's sidecar (written at the flip), the
/// pending-seal watermark clamp keeps any checkpoint from
/// certifying the unpublished record, and a dropped partition
/// has no sidecar to certify at all.
fn storage_superseded(storage: &Path, identity: Option<(u64, u64)>) -> bool {
    if !storage.is_dir() {
        return true;
    }
    match identity {
        Some(id) => storage_dir_identity(storage) != Some(id),
        None => false,
    }
}

/// Test / fault-injection pause inside [`write_partition_checksums`],
/// fired after the staging file is written and before the rename,
/// scoped to one storage path so parallel tests cannot consume
/// each other's hook. Lets a test remove the storage directory
/// (a generation publish superseding it) in exactly the window
/// where the rename would otherwise fail with ENOENT.
#[cfg(any(test, feature = "fault-inject"))]
type ChecksumsPauseHook = (PathBuf, Box<dyn FnOnce() + Send>);

#[cfg(any(test, feature = "fault-inject"))]
static CHECKSUMS_PAUSE_HOOK: Mutex<Option<ChecksumsPauseHook>> = Mutex::new(None);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API: armed by tests
pub fn set_checksums_pause_hook(path: PathBuf, hook: Box<dyn FnOnce() + Send>) {
    *crate::lock(&CHECKSUMS_PAUSE_HOOK) = Some((path, hook));
}

#[cfg(any(test, feature = "fault-inject"))]
fn run_checksums_pause_hook(storage: &Path) {
    let hook = {
        let mut slot = crate::lock(&CHECKSUMS_PAUSE_HOOK);
        match slot.as_ref() {
            Some((p, _)) if p.as_path() == storage => slot.take().map(|(_, h)| h),
            _ => None,
        }
    };
    if let Some(hook) = hook {
        hook();
    }
}

/// CRC32C of the first `len` bytes of `path`, plus — when
/// `prefix_len` is given — the CRC of its first `prefix_len` bytes,
/// from ONE streaming pass split at the prefix boundary (the
/// checkpoint verify-first rule below needs both values; a second
/// pass would double the checkpoint read cost). A short read
/// (file shrank underfoot) errors like [`crc32c_of_prefix`].
pub(crate) fn crc32c_full_and_prefix(
    path: &Path,
    len: u64,
    prefix_len: Option<u64>,
) -> Result<(Option<u32>, u32)> {
    use std::io::Read as _;
    let mut f = File::open(path)?;
    let mut hasher = Crc32cStream::new();
    let mut prefix_crc = if prefix_len == Some(0) {
        Some(hasher.finish())
    } else {
        None
    };
    let mut seen: u64 = 0;
    let mut buf = [0u8; 64 * 1024];
    while seen < len {
        let mut want = (len - seen).min(buf.len() as u64) as usize;
        if let Some(pl) = prefix_len {
            if seen < pl {
                want = want.min((pl - seen) as usize);
            }
        }
        let n = f.read(&mut buf[..want])?;
        if n == 0 {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!(
                    "file {} shrank below recorded length {len} during checksum",
                    path.display()
                ),
            )));
        }
        hasher.update(&buf[..n]);
        seen += n as u64;
        if prefix_crc.is_none() {
            if let Some(pl) = prefix_len {
                if seen == pl {
                    prefix_crc = Some(hasher.finish());
                }
            }
        }
    }
    Ok((prefix_crc, hasher.finish()))
}

/// Scoped-checkpoint entry (#332 round 4): refresh ONE partition's
/// sidecar (the `<root>/<date>/<table>` dir holding `.schema`) and
/// return the sidecar path written, or `None` when the partition
/// has no readable schema/storage (vanished mid-walk — the same
/// tolerance as [`write_all_partition_checksums`]). The scoped
/// checkpoint syncs only the returned sidecar plus files whose
/// stamps changed since the last certified checkpoint.
#[allow(dead_code)] // Step 1b: checkpoint paths certify manifests now; kept for tests/Stage-3 deletion
pub(crate) fn write_partition_checksums_at(part_root: &Path) -> Result<Option<std::path::PathBuf>> {
    let schema_path = part_root.join(".schema");
    if !schema_path.is_file() {
        return Ok(None);
    }
    let Ok(schema) = crate::types::read_schema_file(&schema_path) else {
        return Ok(None);
    };
    let storage = resolve_storage_dir(part_root);
    if !storage.is_dir() {
        return Ok(None);
    }
    write_partition_checksums(&storage, &schema)?;
    Ok(Some(storage.join(".checksums")))
}

/// (Re)write a storage directory's `.checksums` sidecar from the
/// current column-file bytes: temp + fsync + rename + dir fsync,
/// so a crash leaves the old or the new sidecar, never a torn one.
/// Files that do not exist are omitted (their absence is
/// recovery's missing-file logic, not the sidecar's business).
///
/// #388 verify-before-re-certify: when a sidecar already exists,
/// every already-certified prefix must still match its recorded
/// CRC in the bytes on disk before the new sidecar publishes —
/// a checkpoint certifies the extension it just synced, never
/// bytes it cannot account for. A prefix mismatch, a malformed
/// existing sidecar, a recorded file that shrank or vanished
/// all refuse (old sidecar left untouched, so recovery /
/// `verify-data` / online backup still see the corruption
/// instead of the checkpoint blessing it). Engine operations
/// that deliberately rewrite or shorten certified bytes (heal,
/// recovery truncation, rollback cuts) use
/// [`write_partition_checksums_trusted`] at the moment they make
/// the change — provenance is the operation itself, not this
/// re-read.
pub(crate) fn write_partition_checksums(storage: &Path, schema: &[ColumnDef]) -> Result<()> {
    write_partition_checksums_inner(storage, schema, false)
}

/// Trusted form of [`write_partition_checksums`] for the engine
/// operation that itself just wrote, truncated or proved the
/// column bytes (startup heal cuts, recovery truncation,
/// rollback tail cuts): computes the sidecar from current bytes
/// without demanding the previous sidecar still verify — the
/// bytes changed *by this operation*, under the WAL/proof that
/// justified the change. Checkpoint paths must never call this.
pub(crate) fn write_partition_checksums_trusted(
    storage: &Path,
    schema: &[ColumnDef],
) -> Result<()> {
    write_partition_checksums_inner(storage, schema, true)
}

fn write_partition_checksums_inner(
    storage: &Path,
    schema: &[ColumnDef],
    trusted: bool,
) -> Result<()> {
    use std::io::Write as _;
    if !storage.is_dir() {
        return Ok(());
    }
    let dir_identity = storage_dir_identity(storage);
    // #388: load the previously certified lengths/CRCs up front.
    // A malformed existing sidecar is itself corruption: refuse
    // rather than overwrite it with a fresh certification over
    // whatever bytes are on disk now.
    let recorded: HashMap<String, (u64, u32)> = if trusted {
        HashMap::new()
    } else {
        match fs::read(storage.join(CHECKSUMS_FILE)) {
            Ok(bytes) => match parse_checksums(&bytes) {
                Ok(entries) => entries
                    .into_iter()
                    .map(|(n, len, crc)| (n, (len, crc)))
                    .collect(),
                Err(detail) => {
                    return Err(Error::CorruptColumnFile(format!(
                        "{}: checksum sidecar corrupt: {detail} — refusing to re-certify partition bytes over a corrupt sidecar (#388)",
                        storage.display()
                    )));
                }
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => HashMap::new(),
            Err(e) => return Err(Error::Io(e)),
        }
    };
    let mut content = String::from(CHECKSUMS_HEADER);
    content.push('\n');
    for name in column_sidecar_files(schema) {
        let path = storage.join(&name);
        let meta = match fs::metadata(&path) {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // #388: a file the old sidecar certified is gone.
                // Omitting it from the new sidecar would bless the
                // loss; refuse (unless the whole storage was
                // superseded mid-walk, the publisher's concern).
                if !trusted && recorded.contains_key(&name) {
                    if storage_superseded(storage, dir_identity) {
                        return Ok(());
                    }
                    let (rec_len, rec_crc) = recorded[&name];
                    return Err(Error::CorruptColumnFile(format!(
                        "{}: column file recorded in .checksums ({rec_len} bytes, crc {rec_crc:#010x}) is missing — refusing to re-certify its absence (#388)",
                        path.display()
                    )));
                }
                continue;
            }
            Err(_) => continue,
        };
        let rec = if trusted {
            None
        } else {
            recorded.get(&name).copied()
        };
        if let Some((rec_len, _)) = rec {
            if meta.len() < rec_len {
                if storage_superseded(storage, dir_identity) {
                    return Ok(());
                }
                // #388: a certified file shrank. A CRC over the
                // surviving prefix cannot be checked against the
                // recorded CRC over the longer length, and blindly
                // re-certifying the shorter bytes would bless a
                // truncated/corrupted file. Engine truncations
                // rewrite the sidecar themselves (trusted form)
                // when they cut; anything else stays refused.
                return Err(Error::CorruptColumnFile(format!(
                    "{}: column file shorter than recorded in .checksums ({rec_len} bytes) — refusing to re-certify shrunk bytes (#388)",
                    path.display()
                )));
            }
        }
        let (prefix_crc, crc) = match crc32c_full_and_prefix(&path, meta.len(), rec.map(|r| r.0)) {
            Ok(pair) => pair,
            Err(e) => {
                // The column file vanished under the CRC read: a
                // generation publish (or DROP) superseded this
                // storage directory mid-walk. Skip this partition
                // instead of failing the caller — for the
                // synchronous checkpoint that failure used to
                // propagate out of apply and fail-stop the node.
                // The publisher owns the new generation's sidecar,
                // and the pending-seal clamp keeps the checkpoint
                // from certifying the unpublished record (see
                // `storage_superseded`).
                if storage_superseded(storage, dir_identity) || !path.exists() {
                    return Ok(());
                }
                return Err(e);
            }
        };
        // #388: the already-certified prefix must still CRC-match
        // the recorded value. On mismatch refuse WITHOUT
        // publishing: the old sidecar stays in place so recovery,
        // `verify-data` and online backup keep reporting the
        // corruption instead of this checkpoint blessing it.
        if let Some((rec_len, rec_crc)) = rec {
            match prefix_crc {
                Some(computed) if computed == rec_crc => {}
                Some(computed) => {
                    return Err(Error::CorruptColumnFile(format!(
                        "{}: column file checksum mismatch over {rec_len} bytes (recorded crc {rec_crc:#010x}, computed {computed:#010x}) — refusing to re-certify corrupted checkpointed bytes (#388)",
                        path.display()
                    )));
                }
                None => {
                    return Err(Error::CorruptColumnFile(format!(
                        "{}: column file shorter than recorded in .checksums ({rec_len} bytes) — refusing to re-certify shrunk bytes (#388)",
                        path.display()
                    )));
                }
            }
        }
        // Append-only growth past the recorded length is fine (the
        // CRC covers the recorded prefix), but a SHRINK means a
        // rollback/truncate rewrote the bytes under the CRC read:
        // refuse rather than publish a sidecar whose CRC matches
        // neither the old nor the new content. The detached
        // periodic checkpoint treats this as skip-partition; the
        // synchronous checkpoint (write lock held, no concurrent
        // append) never observes it.
        if let Ok(after) = fs::metadata(&path) {
            if after.len() < meta.len() {
                return Err(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "column file {} shrank during checksum ({} -> {} bytes)",
                        path.display(),
                        meta.len(),
                        after.len()
                    ),
                )));
            }
        }
        content.push_str(&format!("{name} {} {crc:08x}\n", meta.len()));
    }
    let trailer = crc32c_fast(content.as_bytes());
    content.push_str(&format!("#end {trailer:08x}\n"));
    // Unique staging name per writer:
    // this sidecar is published from several CONCURRENT threads with
    // no common lock — the detached periodic-checkpoint worker
    // (`write_all_partition_checksums_best_effort`), synchronous
    // apply-time `sync_live_partition`, exec/COPY commit syncs and
    // seal publishes. Sharing one fixed `.checksums.tmp` name let a
    // sibling writer rename the shared temp away between this
    // writer's create and rename, failing its rename with ENOENT —
    // and when the victim was a synchronous apply sync, the error
    // poisoned the node's apply state until restart. A per-writer
    // unique suffix (still ending `.tmp`, so snapshot capture keeps
    // its vanish-tolerance for in-flight staging) makes every
    // writer's temp private; the rename race is gone at the source.
    // A crash mid-write leaves at most one small orphan temp per
    // crashed writer; `sweep_orphan_checksums_temps` removes them at
    // engine open (dead pid or older than an hour — never swept live
    // here: deleting temps here would recreate the race for
    // in-flight writers).
    static CHECKSUMS_TMP_COUNTER: AtomicUsize = AtomicUsize::new(0);
    let tmp = storage.join(format!(
        ".checksums-{}-{}.tmp",
        std::process::id(),
        CHECKSUMS_TMP_COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    let write_tmp = || -> Result<()> {
        let mut f = File::create(&tmp).map_err(|e| crate::error::io_path(e, &tmp))?;
        f.write_all(content.as_bytes())
            .map_err(|e| crate::error::io_path(e, &tmp))?;
        f.sync_all().map_err(|e| crate::error::io_path(e, &tmp))?;
        Ok(())
    };
    if let Err(e) = write_tmp() {
        let _ = fs::remove_file(&tmp);
        // Staging creation failed because the storage directory
        // was superseded (removed / recreated by a publish)
        // under this write: nothing to certify for the old
        // generation. Other errors stay strict.
        if storage_superseded(storage, dir_identity) {
            return Ok(());
        }
        return Err(e);
    }
    #[cfg(any(test, feature = "fault-inject"))]
    run_checksums_pause_hook(storage);
    // Superseded while the staging file was written (the CRC
    // walk over a large partition takes long enough for a
    // background publish to flip and delete this generation):
    // publishing the stale sidecar into a recreated directory
    // would certify the old generation's CRCs against the new
    // generation's bytes, and renaming inside the removed
    // directory fails with ENOENT. Skip instead — the publisher
    // writes the new generation's sidecar at its flip.
    if storage_superseded(storage, dir_identity) {
        let _ = fs::remove_file(&tmp);
        return Ok(());
    }
    if let Err(e) = fs::rename(&tmp, storage.join(CHECKSUMS_FILE)) {
        let _ = fs::remove_file(&tmp);
        // The staging file vanished with its directory (the
        // publish removed the whole generation, possibly
        // recreating the name since): superseded, not an error.
        if storage_superseded(storage, dir_identity) || !tmp.exists() {
            return Ok(());
        }
        return Err(crate::error::io_path(e, &storage.join(CHECKSUMS_FILE)));
    }
    if let Err(e) = sync_dir(storage) {
        if storage_superseded(storage, dir_identity) {
            return Ok(());
        }
        return Err(e);
    }
    Ok(())
}

/// Heal-marker value: `(floor_seq, proven_end, horizon_seq)`.
/// `horizon_seq` is the last WAL seq present when the heal ran:
/// SM re-apply of appends at/below it ADVANCES the marker
/// (floor/proven_end follow the landed rows); the first applied
/// append above it (a genuinely new write) CLEARS the entry, so
/// after one more write the partition verifies with full checks
/// (round-3 lifecycle). Legacy 4-field lines (round-2 binaries)
/// parse with `horizon = floor` — already expired, so the first
/// later append clears them.
pub(crate) type HealProofEntry = (u64, u64, u64);

/// Read the heal-provenance marker ([`HEAL_PROOF_FILE`]) under
/// `root` (`wal/.healproof`, falling back to the early root
/// location): `(table, date) -> (floor_seq, proven_end, horizon)`,
/// keeping the highest floor (then highest end) per partition. A
/// missing/unreadable marker yields an empty map — the verify
/// cross-check then applies in full, exactly as before the
/// marker existed.
pub(crate) fn read_heal_proof(root: &Path) -> HashMap<(String, String), HealProofEntry> {
    let mut out: HashMap<(String, String), HealProofEntry> = HashMap::new();
    // Current location first (`wal/.healproof`), then the round-2
    // early root location; entries from both merge by highest floor.
    for path in heal_proof_paths(root) {
        let Ok(text) = fs::read_to_string(&path) else {
            continue;
        };
        for line in text.lines() {
            let mut it = line.split('\t');
            let (Some(table), Some(date), Some(floor), Some(end)) =
                (it.next(), it.next(), it.next(), it.next())
            else {
                continue;
            };
            if let (Ok(f), Ok(e)) = (floor.parse::<u64>(), end.parse::<u64>()) {
                let h = it.next().and_then(|s| s.parse::<u64>().ok()).unwrap_or(f);
                let ent = out
                    .entry((table.to_string(), date.to_string()))
                    .or_insert((f, e, h));
                if f > ent.0 || (f == ent.0 && e > ent.1) {
                    *ent = (f, e, h);
                }
            }
        }
    }
    out
}

/// Merge `entries`
/// (`(table, date, floor_seq, proven_end, horizon_seq)`) into
/// the heal-provenance marker under `root` (`wal/.healproof`) and
/// publish it atomically:
/// unique staging name per writer (pid + counter, mirroring
/// [`write_partition_checksums`]) + fsync + rename + dir fsync, so
/// a crash leaves the old or the new marker, never a torn one.
/// The heal calls this BEFORE truncating any column file: a kill
/// at any later heal phase therefore already has provenance on
/// disk, and the next startup's heal completes the cut + sidecar
/// rewrite idempotently. The SM apply path also calls this to
/// ADVANCE a marker as catch-up appends land (entries with a
/// higher floor win the merge).
pub(crate) fn write_heal_proof(
    root: &Path,
    entries: &[(String, String, u64, u64, u64)],
) -> Result<()> {
    if entries.is_empty() || !root.is_dir() {
        return Ok(());
    }
    let mut merged = read_heal_proof(root);
    for (t, d, f, e, h) in entries {
        let ent = merged.entry((t.clone(), d.clone())).or_insert((*f, *e, *h));
        if *f > ent.0 || (*f == ent.0 && *e > ent.1) {
            *ent = (*f, *e, *h);
        }
    }
    let r = publish_heal_proof_map(root, &merged);
    if r.is_ok() {
        heal_proof_refresh_cache(root);
    }
    r
}

/// Remove the marker entries for `keys` (round-3 expiry: first
/// post-horizon append, or a vacuum/seal/compress/close record —
/// after any of those the partition verifies with FULL checks).
/// Atomic publish like [`write_heal_proof`]; removing the last
/// entry deletes the marker file. Best-effort callers log and
/// continue: a stale entry is only ever re-advanced by the next
/// startup heal.
pub(crate) fn clear_heal_proof_partitions(root: &Path, keys: &[(String, String)]) -> Result<()> {
    if keys.is_empty() || !root.is_dir() {
        return Ok(());
    }
    let mut merged = read_heal_proof(root);
    let mut changed = false;
    for k in keys {
        changed |= merged.remove(k).is_some();
    }
    if !changed {
        return Ok(());
    }
    let r = publish_heal_proof_map(root, &merged);
    if r.is_ok() {
        heal_proof_refresh_cache(root);
    }
    r
}

/// Atomically publish the whole marker map (empty map = delete
/// the marker file), refreshing nothing else. Shared by
/// [`write_heal_proof`] and [`clear_heal_proof_partitions`].
fn publish_heal_proof_map(
    root: &Path,
    merged: &HashMap<(String, String), HealProofEntry>,
) -> Result<()> {
    if merged.is_empty() {
        let target = heal_proof_paths(root)[0].clone();
        match fs::remove_file(&target) {
            Ok(()) => {
                if let Some(dir) = target.parent() {
                    sync_dir(dir)?;
                }
                Ok(())
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(crate::error::io_path(e, &target)),
        }
    } else {
        publish_heal_proof_nonempty(root, merged)
    }
}

fn publish_heal_proof_nonempty(
    root: &Path,
    merged: &HashMap<(String, String), HealProofEntry>,
) -> Result<()> {
    use std::io::Write as _;
    let mut lines: Vec<String> = merged
        .iter()
        .map(|((t, d), (f, e, h))| format!("{t}\t{d}\t{f}\t{e}\t{h}\n"))
        .collect();
    lines.sort();
    let content: String = lines.concat();
    // Publish inside `wal/` (see `heal_proof_paths`): staging file
    // in the same directory so the rename is atomic. Create `wal/`
    // if a bare data root (e.g. a verify fixture) has none yet.
    let target = heal_proof_paths(root)[0].clone();
    let wal_dir = target
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| root.to_path_buf());
    fs::create_dir_all(&wal_dir).map_err(|e| crate::error::io_path(e, &wal_dir))?;
    static HEALPROOF_TMP_COUNTER: AtomicUsize = AtomicUsize::new(0);
    let tmp = wal_dir.join(format!(
        ".healproof-{}-{}.tmp",
        std::process::id(),
        HEALPROOF_TMP_COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    let write_tmp = || -> Result<()> {
        let mut f = File::create(&tmp).map_err(|e| crate::error::io_path(e, &tmp))?;
        f.write_all(content.as_bytes())
            .map_err(|e| crate::error::io_path(e, &tmp))?;
        f.sync_all().map_err(|e| crate::error::io_path(e, &tmp))?;
        Ok(())
    };
    if let Err(e) = write_tmp() {
        let _ = fs::remove_file(&tmp);
        return Err(e);
    }
    if let Err(e) = fs::rename(&tmp, &target) {
        let _ = fs::remove_file(&tmp);
        return Err(crate::error::io_path(e, &target));
    }
    sync_dir(&wal_dir)?;
    // Persist a just-created `wal/` directory entry as well.
    let _ = sync_dir(root);
    Ok(())
}

/// Process-lifetime memo of heal markers per data root: the SM
/// apply path queries it on every append to decide whether this
/// partition's marker must advance/expire, so it must be a hash
/// lookup, not a file read. Loaded from disk on first query per
/// root; refreshed after every successful marker publish in this
/// process. Offline verify (`admin verify-data`) is a fresh
/// process and always reads disk via [`read_heal_proof`].
type HealProofCache = Mutex<HashMap<PathBuf, HashMap<(String, String), HealProofEntry>>>;

static HEAL_PROOF_CACHE: OnceLock<HealProofCache> = OnceLock::new();

fn heal_proof_cache() -> &'static HealProofCache {
    HEAL_PROOF_CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn heal_proof_refresh_cache(root: &Path) {
    let fresh = read_heal_proof(root);
    crate::lock(heal_proof_cache()).insert(root.to_path_buf(), fresh);
}

/// Cached marker entry for `(table, date)` under `root`, loading
/// the on-disk marker on first query for this root.
pub(crate) fn heal_proof_cached(root: &Path, table: &str, date: &str) -> Option<HealProofEntry> {
    let key = root.to_path_buf();
    let cache = heal_proof_cache();
    let mut guard = crate::lock(cache);
    let per_root = guard.entry(key).or_insert_with(|| read_heal_proof(root));
    per_root
        .get(&(table.to_string(), date.to_string()))
        .copied()
}

/// Parse a `.checksums-<pid>-<n>.tmp` staging name, returning the
/// writer pid. The legacy fixed `.checksums.tmp` returns `None`
/// here but is still staging (see [`is_checksums_staging_name`]).
fn checksums_staging_pid(name: &str) -> Option<u32> {
    let rest = name.strip_prefix(".checksums-")?.strip_suffix(".tmp")?;
    let (pid, n) = rest.split_once('-')?;
    if n.is_empty() || !n.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    pid.parse::<u32>().ok()
}

/// Whether `name` is a `.checksums` write-staging temp (per-writer
/// `.checksums-<pid>-<n>.tmp` or the legacy fixed `.checksums.tmp`).
/// Such files are never snapshot/backup data.
pub(crate) fn is_checksums_staging_name(name: &str) -> bool {
    name == ".checksums.tmp"
        || checksums_staging_pid(name).is_some()
        || is_manifest_staging_name(name)
        || is_truncate_cow_name(name)
}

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
fn manifest_staging_pid(name: &str) -> Option<u32> {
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
fn pid_alive(pid: u32) -> bool {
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

/// Sweep orphan `.checksums` staging temps under `root` (recursive,
/// bounded depth). A temp is removed only when its writer pid is
/// dead (and not ours) or it is older than one hour; fresh temps of
/// live writers — including this process — always survive. Called
/// at disk-engine open, after the root lock is held and only when
/// not read-only, so no live writer in another process can be the
/// lock holder. Best-effort: every error is ignored.
pub(crate) fn sweep_orphan_checksums_temps(root: &Path) {
    fn walk(dir: &Path, depth: usize, out: &mut Vec<PathBuf>) {
        if depth > 6 {
            return;
        }
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(ft) = entry.file_type() else { continue };
            if ft.is_dir() {
                walk(&path, depth + 1, out);
            } else if ft.is_file() {
                if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                    if is_checksums_staging_name(name) {
                        out.push(path);
                    }
                }
            }
        }
    }
    let mut candidates = Vec::new();
    walk(root, 0, &mut candidates);
    let ours = std::process::id();
    for path in candidates {
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default()
            .to_string();
        // Dead-pid fast path covers `.checksums` staging and, since
        // Step 1b (review note N5), manifest-record staging too
        // (`.manifest.tmp-<pid>-<n>`, `<table>.durable.tmp-<pid>-<n>`).
        let staging_pid = checksums_staging_pid(&name).or_else(|| manifest_staging_pid(&name));
        let dead_writer = match staging_pid {
            Some(pid) => pid != ours && !pid_alive(pid),
            None => false, // legacy fixed name: age rule only
        };
        let stale = fs::metadata(&path)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|age| age > std::time::Duration::from_secs(3600));
        if dead_writer || stale {
            let _ = fs::remove_file(&path);
        }
    }
}

/// Refresh the sidecar of every partition under `root`
/// (`<root>/<date>/<table>` with a readable `.schema`). Partitions
/// that vanish mid-walk are skipped; genuine IO errors propagate
/// (a checkpoint must not certify bytes it could not checksum).
/// On unix the apply checkpoint uses the scoped per-partition
/// form; this whole-tree form remains for non-unix fallback and
/// other callers.
#[allow(dead_code)]
pub(crate) fn write_all_partition_checksums(root: &Path) -> Result<usize> {
    let mut written = 0usize;
    let Ok(date_dirs) = fs::read_dir(root) else {
        return Ok(0);
    };
    for date_entry in date_dirs.flatten() {
        let date_path = date_entry.path();
        if !date_path.is_dir() {
            continue;
        }
        let Ok(table_dirs) = fs::read_dir(&date_path) else {
            continue;
        };
        for table_entry in table_dirs.flatten() {
            let part_root = table_entry.path();
            if !part_root.is_dir() {
                continue;
            }
            let schema_path = part_root.join(".schema");
            if !schema_path.is_file() {
                continue;
            }
            let Ok(schema) = crate::types::read_schema_file(&schema_path) else {
                continue;
            };
            let storage = resolve_storage_dir(&part_root);
            if !storage.is_dir() {
                continue;
            }
            write_partition_checksums(&storage, &schema)?;
            written += 1;
        }
    }
    Ok(written)
}

/// Best-effort form of [`write_all_partition_checksums`] for the
/// DETACHED periodic checkpoint: partitions that vanish mid-walk
/// or change under the CRC read (concurrent rollback/seal publish)
/// are skipped this round instead of failing the checkpoint — the
/// watermark simply does not advance past them this claim (the
/// caller certifies at most its sampled seq after a successful
/// tree sync; a skipped partition's recorded prefix still
/// verifies at recovery and its newer tail is WAL-reconciled).
/// Genuine walk failures (root unreadable) still return Ok(0):
/// the periodic checkpoint is a replay-tail bound, never a gate.
#[allow(dead_code)] // Step 1b: checkpoint paths certify manifests now; kept for tests/Stage-3 deletion
pub(crate) fn write_all_partition_checksums_best_effort(root: &Path) -> usize {
    let mut written = 0usize;
    let Ok(date_dirs) = fs::read_dir(root) else {
        return 0;
    };
    for date_entry in date_dirs.flatten() {
        let date_path = date_entry.path();
        if !date_path.is_dir() {
            continue;
        }
        let Ok(table_dirs) = fs::read_dir(&date_path) else {
            continue;
        };
        for table_entry in table_dirs.flatten() {
            let part_root = table_entry.path();
            if !part_root.is_dir() {
                continue;
            }
            let schema_path = part_root.join(".schema");
            if !schema_path.is_file() {
                continue;
            }
            let Ok(schema) = crate::types::read_schema_file(&schema_path) else {
                continue;
            };
            let storage = resolve_storage_dir(&part_root);
            if !storage.is_dir() {
                continue;
            }
            if write_partition_checksums(&storage, &schema).is_ok() {
                written += 1;
            }
        }
    }
    written
}

struct ReplStateWatermark {
    applied_seq: u64,
    synced_seq: u64,
}

struct WalPartitionMeta {
    part_root: PathBuf,
    table: String,
    date: String,
    rows: u64,
}

/// Parse `.repl_state` without opening any writer (offline verify).
fn read_repl_watermark(root: &Path) -> Option<ReplStateWatermark> {
    let text = fs::read_to_string(root.join(".repl_state")).ok()?;
    let mut applied: Option<u64> = None;
    let mut synced: Option<u64> = None;
    for line in text.lines() {
        let Some((k, v)) = line.split_once('=') else {
            continue;
        };
        match k.trim() {
            "applied_seq" => {
                if let Ok(n) = v.trim().parse() {
                    applied = Some(n);
                }
            }
            "synced_seq" => {
                if let Ok(n) = v.trim().parse() {
                    synced = Some(n);
                }
            }
            _ => {}
        }
    }
    if applied.is_none() && synced.is_none() {
        return None;
    }
    Some(ReplStateWatermark {
        applied_seq: applied.unwrap_or(0),
        synced_seq: synced.unwrap_or(0),
    })
}

/// Conservative read-only WAL-vs-physical cross-check: flag a raw
/// partition whose physical row count is BEHIND a WAL Append's
/// `start_row` (the exact condition that makes startup replay fail
/// with `LogGap`). Rewrites that can legitimately reduce/reorder rows
/// (seal, vacuum, compress, close, ALTER, repair, in-place tx),
/// compressed/sealed generations, and names whose current generation
/// was not established by a CREATE in the retained WAL are skipped to
/// keep this free of false positives.
fn wal_append_behind_issues(
    state: &ReplStateWatermark,
    records: &[crate::repl::LogRecord],
    partitions: &[WalPartitionMeta],
    heal_floors: &HashMap<(String, String), HealProofEntry>,
) -> HashMap<PathBuf, Vec<String>> {
    use crate::repl::RecordKind;
    let watermark = state.applied_seq.max(state.synced_seq);
    // Issue #363: the physical files on disk belong to ONE incarnation
    // per table name — the last applied CREATE TABLE not ended by a
    // DROP (or superseded by a rename). Append records carry no
    // incarnation id, so the chronological sweep below would judge a
    // dropped incarnation's appends (met BEFORE the DROP in log order)
    // against the recreated table's shorter files. Pre-compute each
    // name's on-disk generation start from the whole retained log and
    // only judge appends at/after it; appends of earlier incarnations
    // are stale by construction (restart replay skips them the same
    // way). A name whose final generation is unapplied (create past
    // the watermark) or dropped maps to `None`: nothing is judged,
    // which is conservative (never a false "ahead of rows" verdict).
    let mut final_gen_starts: HashMap<String, Option<u64>> = HashMap::new();
    for record in records {
        let seq = record.seq;
        let entries: &[RecordKind] = match &record.kind {
            RecordKind::Batch { entries } => entries.as_slice(),
            other => std::slice::from_ref(other),
        };
        for kind in entries {
            match kind {
                RecordKind::CreateTable { name, .. } => {
                    final_gen_starts.insert(
                        name.clone(),
                        if seq <= watermark { Some(seq) } else { None },
                    );
                }
                RecordKind::DropTable { name } => {
                    final_gen_starts.insert(name.clone(), None);
                }
                RecordKind::RenameTable {
                    old_name, new_name, ..
                } => {
                    final_gen_starts.insert(old_name.clone(), None);
                    final_gen_starts.insert(new_name.clone(), None);
                }
                _ => {}
            }
        }
    }
    let mut gen_create: HashMap<String, Option<u64>> = HashMap::new();
    let mut unsafe_tables: std::collections::HashSet<String> = Default::default();
    let mut unsafe_parts: std::collections::HashSet<(String, String)> = Default::default();
    let mut issues: HashMap<PathBuf, Vec<String>> = HashMap::new();
    for record in records {
        let seq = record.seq;
        let entries: &[RecordKind] = match &record.kind {
            RecordKind::Batch { entries } => entries.as_slice(),
            other => std::slice::from_ref(other),
        };
        for kind in entries {
            match kind {
                RecordKind::CreateTable { name, .. } => {
                    if seq <= watermark {
                        gen_create.insert(name.clone(), Some(seq));
                        unsafe_tables.remove(name);
                        unsafe_parts.retain(|(t, _)| t != name);
                    } else {
                        // Future (unapplied) generation switch: stop
                        // checking later appends for this name.
                        gen_create.insert(name.clone(), None);
                    }
                }
                RecordKind::DropTable { name } => {
                    gen_create.insert(name.clone(), None);
                }
                RecordKind::RenameTable {
                    old_name, new_name, ..
                } => {
                    gen_create.insert(old_name.clone(), None);
                    gen_create.insert(new_name.clone(), None);
                    unsafe_tables.insert(new_name.clone());
                }
                RecordKind::AlterTable { table, .. }
                | RecordKind::RepairPartitions { table, .. }
                | RecordKind::TxBegin { table, .. }
                | RecordKind::TxCommit { table, .. } => {
                    unsafe_tables.insert(table.clone());
                }
                RecordKind::SealPartition { table, date, .. }
                | RecordKind::VacuumPartition { table, date, .. }
                | RecordKind::CompressPartition { table, date, .. }
                | RecordKind::ClosePartition { table, date } => {
                    unsafe_parts.insert((table.clone(), date.to_string()));
                }
                RecordKind::Append {
                    table,
                    date,
                    start_row,
                    ..
                } => {
                    let Some(Some(create_seq)) = gen_create.get(table).copied() else {
                        continue;
                    };
                    if seq < create_seq {
                        continue;
                    }
                    // Only appends of the incarnation that owns the
                    // on-disk files are judged against them (#363):
                    // an append from before the final DROP+CREATE (or
                    // rename) boundary belongs to a dead incarnation.
                    match final_gen_starts.get(table).copied().flatten() {
                        Some(start) if seq >= start => {}
                        _ => continue,
                    }
                    let date_s = date.to_string();
                    if unsafe_tables.contains(table)
                        || unsafe_parts.contains(&(table.clone(), date_s.clone()))
                    {
                        continue;
                    }
                    let Some(meta) = partitions
                        .iter()
                        .find(|m| m.table == *table && m.date == date_s)
                    else {
                        continue;
                    };
                    // Heal provenance (F3, bounded round 3): the
                    // startup heal deliberately cut appends above
                    // its floor back to `proven_end`, so until SM
                    // re-apply re-lands them their `start_row`
                    // legitimately exceeds the physical rows. The
                    // exemption is bounded to EXACTLY that healed,
                    // not-yet-reapplied state — all four must hold:
                    //   * `seq > floor`: the heal actually cut it;
                    //   * `seq > applied_seq`: the SM has not yet
                    //     applied it (once applied, its rows must
                    //     have landed — a missing row is genuine
                    //     corruption, e.g. columns zeroed after
                    //     convergence);
                    //   * `start_row >= proven_end`: it belongs to
                    //     the cut suffix, not the proven prefix;
                    //   * `meta.rows == proven_end`: the partition
                    //     is untouched since the heal (any later
                    //     write, or a tamper that shrinks it, moves
                    //     the count and the full check resumes).
                    // Outside that window the marker is inert, so
                    // genuine corruption after a heal is reported
                    // exactly as on a never-healed partition.
                    if let Some((floor, proven_end, _horizon)) =
                        heal_floors.get(&(table.clone(), date_s.clone()))
                    {
                        if seq > *floor
                            && seq > state.applied_seq
                            && *start_row >= *proven_end
                            && meta.rows == *proven_end
                        {
                            continue;
                        }
                    }
                    if *start_row > meta.rows {
                        let msg = format!(
                            "WAL append seq {seq} to {table:?} {date} start_row={start_row} \
                             ahead of physical rows={} (state applied={} synced={})",
                            meta.rows, state.applied_seq, state.synced_seq
                        );
                        let entry = issues.entry(meta.part_root.clone()).or_default();
                        if !entry.contains(&msg) {
                            entry.push(msg);
                        }
                    }
                }
                _ => {}
            }
        }
    }
    // Heal-proven floor (round 3): a marked partition's physical
    // rows must never fall BELOW the marker's proven_end — after
    // the heal they equal it, catch-up advances both together,
    // and expiry clears the marker before any legitimate rewrite
    // (vacuum/seal) can shrink the partition. Fewer rows than
    // proven (one column truncated, columns zeroed) is therefore
    // corruption even when no append's start_row exceeds the
    // shrunken count (last append starts below the cut point).
    for meta in partitions {
        if let Some((floor, proven_end, _horizon)) =
            heal_floors.get(&(meta.table.clone(), meta.date.clone()))
        {
            if meta.rows < *proven_end {
                let msg = format!(
                    "partition {table:?} {date} physical rows={} behind heal-proven \
                     end={proven_end} (heal floor seq {floor})",
                    meta.rows,
                    table = meta.table,
                    date = meta.date,
                );
                issues.entry(meta.part_root.clone()).or_default().push(msg);
            }
        }
    }
    issues
}

/// Offline verification walk (`admin verify-data`): verify every
/// partition under `root` (`<root>/<date>/<table>` with a `.schema`)
/// against its checksum sidecar, read-only. Returns one report per
/// partition sorted by partition path. A partition whose `.schema`
/// cannot be parsed fails the walk loudly (its startup would too).
/// Also runs a read-only WAL/watermark cross-check when the root
/// carries `.repl_state` and a `wal/` directory.
pub fn verify_data_dir(root: &Path) -> Result<Vec<(PathBuf, PartitionChecksumReport)>> {
    let mut out = Vec::new();
    let mut wal_parts: Vec<WalPartitionMeta> = Vec::new();
    // Root symbol dictionary, read once: its length bounds every
    // symbol id below, and its own damage is a root-level issue.
    let (dict_len, mut root_issues) = sym_dictionary_audit(root);
    // `#table` identity acceptance is a whole-tree property (see
    // `accepted_table_ids_by_table`): compute it once up front.
    let accepted_by_table = accepted_table_ids_by_table(root);
    let mut table_schemas: Vec<(String, Vec<ColumnDef>)> = Vec::new();
    let Ok(date_dirs) = fs::read_dir(root) else {
        return Ok(out);
    };
    for date_entry in date_dirs.flatten() {
        let date_path = date_entry.path();
        if !date_path.is_dir() {
            continue;
        }
        let date_name = date_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("")
            .to_string();
        let Ok(table_dirs) = fs::read_dir(&date_path) else {
            continue;
        };
        for table_entry in table_dirs.flatten() {
            let part_root = table_entry.path();
            if !part_root.is_dir() {
                continue;
            }
            // A detached DROP generation awaiting deferred removal
            // (issue #240) is not a live partition: its WAL
            // cross-checks would be meaningless (the DROP already
            // applied everywhere it mattered).
            if crate::database::is_drop_trash_name(&table_entry.file_name().to_string_lossy()) {
                continue;
            }
            let schema_path = part_root.join(".schema");
            if !schema_path.is_file() {
                // #307: a schema-less partition that carries a
                // `CURRENT` flip or any column file is corrupt — the
                // server refuses to boot/ALTER such a tree, so the
                // offline checker must say so (rc=1 via the meta
                // issue below) instead of skipping it silently. A
                // directory with neither (stray descriptors only)
                // is not a partition and stays skipped.
                let storage = resolve_storage_dir(&part_root);
                // Issue #342: discovery by storage evidence, not by
                // `.schema` presence or top-level column files alone —
                // a schema-less partition whose only traces are a
                // `.layout` naming rows, a `.checksums` sidecar, or a
                // `gen-*` generation (no `CURRENT`) is data-bearing
                // and corrupt, never skipped.
                if partition_carries_data_evidence(&part_root) {
                    out.push((
                        part_root.clone(),
                        PartitionChecksumReport {
                            storage,
                            sidecar: ChecksumsSidecarState::Absent,
                            columns: Vec::new(),
                            length_issues: Vec::new(),
                            // Keeps this synthetic report out of the
                            // unprotected count (the `.schema` meta
                            // issue below is the corruption verdict).
                            compressed: true,
                            wal_issues: Vec::new(),
                            meta_issues: vec![format!(
                                "missing .schema: partition {} carries data files \
                                 but no .schema file",
                                part_root.display()
                            )],
                            meta_warns: Vec::new(),
                            manifest_issue: None,
                        },
                    ));
                } else if partition_has_staging_entries(&part_root) {
                    // #331 decision 4: staging-only (`.seg-*` COPY
                    // staging, no `.schema`, no live column files) is
                    // a partition awaiting COPY commit / #303 boot
                    // recovery — reported loudly as pending, never
                    // corrupt and never silent. `meta_warns` prints
                    // without affecting the exit code.
                    out.push((
                        part_root.clone(),
                        PartitionChecksumReport {
                            storage,
                            sidecar: ChecksumsSidecarState::Absent,
                            columns: Vec::new(),
                            length_issues: Vec::new(),
                            compressed: true,
                            wal_issues: Vec::new(),
                            meta_issues: Vec::new(),
                            meta_warns: vec![format!(
                                "pending COPY recovery: partition {} holds only staging \
                                 entries (.seg-*/.copy-tmp-*/.alter-tmp-*) and no .schema",
                                part_root.display()
                            )],
                            manifest_issue: None,
                        },
                    ));
                }
                continue;
            }
            let schema = crate::types::read_schema_file(&schema_path)?;
            let storage = resolve_storage_dir(&part_root);
            let mut report = verify_partition_checksums_report(&storage, &schema)?;
            // Offline-only length audit: a stopped tree's columns must
            // all describe the same number of complete rows, with or
            // without a checksum sidecar.
            report.length_issues = column_length_issues(&storage, &schema);
            let table_name = table_entry.file_name().to_string_lossy().into_owned();
            // Offline-only metadata audit (descriptors + dictionary
            // coverage); see `metadata_issues`.
            let cluster_cfg = read_cluster_config(root, &table_name);
            let accepted_fallback;
            let accepted_ids: &[u64] = match accepted_by_table.get(&table_name) {
                Some(ids) => ids,
                None => {
                    accepted_fallback = vec![crate::types::stable_table_id(&table_name)];
                    &accepted_fallback
                }
            };
            let (meta_issues, meta_warns) = metadata_issues(
                &part_root,
                &storage,
                &schema,
                dict_len,
                cluster_cfg.as_deref(),
                accepted_ids,
            );
            report.meta_issues = meta_issues;
            report.meta_warns = meta_warns;
            if !table_schemas.iter().any(|(t, _)| *t == table_name) {
                table_schemas.push((table_name.clone(), schema.clone()));
            }
            let raw_generation = !crate::compression::generation_is_compressed(&storage);
            let eligible = raw_generation
                && !part_root.join(CURRENT_FILE).exists()
                && !part_root.join(".closed").exists();
            if eligible {
                wal_parts.push(WalPartitionMeta {
                    part_root: part_root.clone(),
                    table: table_name,
                    date: date_name.clone(),
                    rows: live_partition_rows(&part_root, &schema) as u64,
                });
            }
            out.push((part_root, report));
        }
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    // Root-level metadata: `.repl_state` shape/ordering (+ WAL range
    // when the log is present) and each `<table>.cluster` file.
    // Tables with a `.cluster` file but no surviving partition get a
    // shape-only check via the directory scan below.
    let wal_dir = root.join("wal");
    let watermark = read_repl_watermark(root);
    let mut wal_max_seq: Option<u64> = None;
    if wal_dir.is_dir() && (watermark.is_some() || root.join(".repl_state").is_file()) {
        let records = crate::repl::log::scan_wal_dir_read_only(&wal_dir)?;
        wal_max_seq = records.iter().map(|r| r.seq).max();
        if let Some(state) = &watermark {
            let heal_floors = read_heal_proof(root);
            let issues = wal_append_behind_issues(state, &records, &wal_parts, &heal_floors);
            for (part_root, report) in &mut out {
                if let Some(list) = issues.get(part_root) {
                    report.wal_issues.extend(list.iter().cloned());
                }
            }
        }
    }
    root_issues.extend(repl_state_issues(root, wal_max_seq));
    let mut cluster_checked: Vec<String> = Vec::new();
    for (table, schema) in &table_schemas {
        root_issues.extend(cluster_file_issues(root, table, Some(schema)));
        cluster_checked.push(table.clone());
    }
    if let Ok(entries) = fs::read_dir(root) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if let Some(table) = name.strip_suffix(".cluster") {
                if !cluster_checked.iter().any(|t| t == table) {
                    root_issues.extend(cluster_file_issues(root, table, None));
                }
            }
        }
    }
    if !root_issues.is_empty() {
        if let Some(first) = out.first_mut() {
            first.1.meta_issues.extend(root_issues);
        } else {
            // No partitions at all: surface root damage on a synthetic
            // root-only report instead of staying silent.
            out.push((
                root.to_path_buf(),
                PartitionChecksumReport {
                    storage: root.to_path_buf(),
                    sidecar: ChecksumsSidecarState::Absent,
                    columns: Vec::new(),
                    length_issues: Vec::new(),
                    // `compressed: true` only keeps this synthetic
                    // report out of the unprotected count.
                    compressed: true,
                    wal_issues: Vec::new(),
                    meta_issues: root_issues,
                    meta_warns: Vec::new(),
                    manifest_issue: None,
                },
            ));
        }
    }
    Ok(out)
}

/// Best-effort sidecar write into a generation directory about to
/// be published by a CURRENT flip: the generation's files are
/// complete + fsynced by the publisher at this point, so recording
/// their checksums now certifies the sealed bytes from birth.
/// Failures are swallowed: the flip is the commit point, and the
/// next checkpoint rewrites every sidecar anyway.
pub(crate) fn write_generation_checksums_best_effort(partition_root: &Path, generation: &str) {
    if !is_generation_name(generation) {
        return;
    }
    let storage = partition_root.join(generation);
    if !storage.is_dir() {
        return;
    }
    let Ok(schema) = crate::types::read_schema_file(&partition_root.join(".schema")) else {
        return;
    };
    let _ = write_partition_checksums(&storage, &schema);
}

/// Merge a `Segment` transaction's segment files into the live
/// generation at `start_row` (design §3.2): overwrite live column
/// bytes at `[start_row, start_row+row_count)` in place (pwrite),
/// fsync live files + partition dir unless `sync_live` is false
/// (standalone deferred sync after publish, segments retained).
/// Redo-safe: re-running overwrites the same range from the
/// retained segments and preserves any rows beyond the merged
/// end (post-publish INSERT tail). Segment byte lengths must be
/// exactly `row_count × width` per column (fsynced before the
/// marker).
///
/// Zero-copy publish (owner decision): when `start_row == 0` and
/// every live column file is either empty or already holds exactly
/// `row_count` rows (a previous partially-renamed attempt), the
/// segment files are renamed into the live generation instead of
/// copied — backfilling an empty date costs no data copy. Per
/// column: (segment present, live empty) renames; (segment gone,
/// live full) was already renamed by a crashed attempt.
/// `on_renamed` runs after each rename (fault injection joins a
/// crash there in tests). Callers must drop cached partition
/// writers for the date first (a writer holding the replaced
/// inode open would append into an unlinked file) and fsync the
/// segment files before the commit marker.
pub(crate) fn merge_segment_into_live(
    partition_root: &Path,
    schema: &[ColumnDef],
    txid: u64,
    start_row: u64,
    row_count: u64,
    sync_live: bool,
    on_renamed: &mut dyn FnMut() -> Result<()>,
) -> Result<()> {
    use std::io::{Read, Seek, SeekFrom, Write};
    // Writer guard (#274 audit): held across resolve + the
    // rename/overwrite merge below, so the live generation resolved
    // here cannot be flipped away and deleted mid-merge by a
    // concurrent publisher (the merged bytes would land in a
    // superseded generation and the switch would publish without
    // them). TX-commit and recovery callers hold only outer locks
    // (commit/apply order stays outside `writer_guard`, innermost);
    // the guard is reentrant for a caller already holding it.
    // Lock order (#286 audit): leaf — the caller drops the cached
    // writer (`writers` released) before this call, the
    // `on_renamed` callbacks take no locks (fault checkpoints
    // only), and nothing here touches `writers` after the guard.
    let writer_guard = writer_guard_entry(partition_root);
    let _writer_guard_lock = writer_guard.mutex.lock();
    let storage = resolve_storage_dir(partition_root);
    // A compressed generation is immutable whole-file state: segment
    // bytes must never be renamed/pwritten into it (encoded columns
    // have no raw file; RAW siblings belong to the manifest's row
    // count). Loud refusal, never a partial merge.
    if CompressionPlan::load(&storage, schema)?.is_some() {
        return Err(Error::Unsupported(
            "cannot merge a segment into a compressed partition generation".into(),
        ));
    }
    // #434: the merge rewrites live column bytes in place (pwrite)
    // or renames segment files over them — a non-append mutation.
    // Bump the writer-guard epoch under the guard BEFORE any byte
    // moves, so a `#382` pre-sync watermark recorded earlier (same
    // generation/layout/rows/lengths afterwards) can no longer be
    // treated as covering the merged bytes when `sync_live` is
    // false (reviewer case 2). Callers already drop cached writers
    // before merging, so the stale-writer reopen this can trigger
    // on the next append is the designed path.
    writer_guard.epoch.fetch_add(1, Ordering::SeqCst);
    // Final timestamp sorted flag, computed BEFORE any byte moves
    // (prefix still intact, segment still in place). Persisted
    // after the merge succeeds; a stale-true flag would corrupt
    // sorted-shortcut query results after a backfill COPY.
    let final_sorted = merged_ts_sorted(partition_root, schema, txid, start_row, row_count);
    if start_row == 0 && row_count > 0 {
        let mut zero_ok = true;
        for def in schema {
            let want = column_segment_len(def, row_count);
            let seg = partition_root.join(seg_file_name(txid, &def.name));
            let mut seg_full = fs::metadata(&seg).is_ok_and(|m| m.len() == want);
            if seg_full && def.is_var_blob_storage() {
                // The companion blob must hold exactly the bytes the
                // segment's final offset claims.
                let seg_blob =
                    PathBuf::from(crate::types::var_blob_file_name(&seg.to_string_lossy()));
                let blob_len = fs::metadata(&seg_blob).map(|m| m.len()).unwrap_or(0);
                seg_full =
                    var_blob_len_at(&seg, &seg_blob, row_count).is_ok_and(|off| off == blob_len);
            }
            let live_len = fs::metadata(storage.join(&def.name))
                .map(|m| m.len())
                .unwrap_or(0);
            // A fresh variable column holds a single leading 0 offset.
            let live_ok =
                live_len == 0 || live_len == want || (def.is_var_blob_storage() && live_len == 8);
            if !live_ok || (!seg_full && live_len != want) {
                zero_ok = false;
                break;
            }
        }
        if zero_ok {
            create_dir_all_synced(&storage)?;
            for def in schema {
                let seg = partition_root.join(seg_file_name(txid, &def.name));
                if seg.exists() {
                    if def.is_var_blob_storage() {
                        let seg_blob =
                            PathBuf::from(crate::types::var_blob_file_name(&seg.to_string_lossy()));
                        let live_blob = PathBuf::from(crate::types::var_blob_file_name(
                            &storage.join(&def.name).to_string_lossy(),
                        ));
                        // Round 2 (#226): the zero-copy rename must
                        // not publish the staged literals verbatim —
                        // transform the segment pair in place first
                        // (fresh local dictionary, base 0) so a fresh
                        // partition COPY lands dictionary-encoded
                        // exactly like an in-place merge. The
                        // transform is idempotent, so a redo after a
                        // crash mid-publish recomputes identical
                        // bytes; blob is rewritten+synced before the
                        // offsets, mirroring the rename order below.
                        if def.is_text_var_column() && seg_blob.exists() {
                            let seg_offsets = read_var_offsets(&seg)?;
                            let seg_blob_bytes = fs::read(&seg_blob)?;
                            let (out_blob, out_offsets) = transform_text_segment(
                                &seg_offsets,
                                &seg_blob_bytes,
                                &mut crate::types::TextLocalDict::new(),
                                0,
                            );
                            fs::write(&seg_blob, &out_blob)?;
                            fs::File::open(&seg_blob)?.sync_all()?;
                            let mut off_bytes =
                                Vec::with_capacity(out_offsets.len().saturating_mul(8));
                            for off in &out_offsets {
                                off_bytes.extend_from_slice(&off.to_le_bytes());
                            }
                            fs::write(&seg, &off_bytes)?;
                            fs::File::open(&seg)?.sync_all()?;
                        }
                        // Blob first: the offsets become readable only
                        // once their records are durable in place.
                        if seg_blob.exists() {
                            rename_replace(&seg_blob, &live_blob)?;
                        }
                    }
                    rename_replace(&seg, &storage.join(&def.name))?;
                    on_renamed()?;
                }
            }
            if let Some(sorted) = final_sorted {
                write_merged_ts_sorted(partition_root, schema, sorted)?;
            }
            sync_dir_best_effort(&storage);
            sync_dir_best_effort(partition_root);
            return Ok(());
        }
    }
    for def in schema {
        let seg = partition_root.join(seg_file_name(txid, &def.name));
        let want = column_segment_len(def, row_count);
        match fs::metadata(&seg) {
            Ok(meta) if meta.len() == want => {}
            Ok(meta) => {
                return Err(Error::CorruptColumnFile(format!(
                    "segment file {} has {} bytes, expected {want} \
                     (fsynced before the commit marker — external damage)",
                    seg.display(),
                    meta.len()
                )));
            }
            Err(e) => {
                return Err(Error::CorruptColumnFile(format!(
                    "segment file {} missing for committed tx {txid}: {e}",
                    seg.display()
                )));
            }
        }
    }
    // Overwrite-in-place at `[start_row, end)`: no truncate pass
    // (and its per-file syncs) under the commit lock, and a redo
    // preserves any post-publish INSERT tail beyond `end`.
    create_dir_all_synced(&storage)?;
    let mut buf = vec![0u8; 1024 * 1024];
    for def in schema {
        let seg_path = partition_root.join(seg_file_name(txid, &def.name));
        let live_path = storage.join(&def.name);
        if def.is_var_blob_storage() {
            merge_var_segment_in_place(
                partition_root,
                &storage,
                def,
                txid,
                start_row,
                row_count,
                sync_live,
            )?;
            on_renamed()?;
            continue;
        }
        let width = def.require_fixed_width()? as u64;
        let mut src = File::open(&seg_path)?;
        let mut dst = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&live_path)?;
        dst.seek(SeekFrom::Start(start_row.saturating_mul(width)))?;
        let mut copied: u64 = 0;
        loop {
            let n = src.read(&mut buf)?;
            if n == 0 {
                break;
            }
            dst.write_all(&buf[..n])?;
            copied += n as u64;
        }
        let want = row_count.saturating_mul(width);
        if copied != want {
            return Err(Error::CorruptColumnFile(format!(
                "segment file {} short during merge: copied {copied} of {want} bytes \
                 (fsynced before the commit marker — external damage)",
                seg_path.display()
            )));
        }
        // A fresh/short live file must reach exactly the merged
        // end (writes above already extend it when starting at
        // or before EOF; set_len only matters for a hole).
        let end_bytes = start_row.saturating_add(row_count).saturating_mul(width);
        if dst.metadata()?.len() < end_bytes {
            dst.set_len(end_bytes)?;
        }
        if sync_live {
            dst.sync_all()?;
        }
        // Fault-injection join point (also used after each rename
        // above): a failure here leaves earlier columns merged and
        // later columns still at the merged start.
        on_renamed()?;
    }
    if let Some(sorted) = final_sorted {
        write_merged_ts_sorted(partition_root, schema, sorted)?;
    }
    sync_dir(partition_root)?;
    Ok(())
}

/// Whether live rows `[start_row, start_row + row_count)` already
/// hold exactly segment `txid`'s bytes (#397 Step 1c TxCommit
/// surplus verification, #424): fixed columns compare raw segment
/// bytes; variable columns compare through the same deterministic
/// text transform the merge applies (`merge_var_segment_in_place`),
/// seeded from the live head — a completed merge's window bytes are
/// exactly that transform, and later appends/merges never rewrite
/// earlier windows. Any read/shape problem reads as "no match"; the
/// caller truncates to the segment start and re-merges from the
/// durable segment (or fails loudly there).
pub(crate) fn segment_window_matches(
    partition_root: &Path,
    storage: &Path,
    schema: &[ColumnDef],
    txid: u64,
    start_row: u64,
    row_count: u64,
) -> bool {
    use std::io::{Read, Seek, SeekFrom};
    fn one(
        partition_root: &Path,
        storage: &Path,
        def: &ColumnDef,
        txid: u64,
        start_row: u64,
        row_count: u64,
    ) -> Result<bool> {
        let end = start_row.saturating_add(row_count);
        if def.is_var_blob_storage() {
            let seg_path = partition_root.join(seg_file_name(txid, &def.name));
            let seg_blob = PathBuf::from(crate::types::var_blob_file_name(
                &seg_path.to_string_lossy(),
            ));
            let live_path = storage.join(&def.name);
            let live_blob = PathBuf::from(crate::types::var_blob_file_name(
                &live_path.to_string_lossy(),
            ));
            let seg_offsets = read_var_offsets(&seg_path)?;
            if seg_offsets.len() as u64 != row_count.saturating_add(1) {
                return Ok(false);
            }
            let seg_blob_bytes = fs::read(&seg_blob)?;
            let live_offsets = read_var_offsets(&live_path)?;
            if (live_offsets.len() as u64) <= end {
                return Ok(false);
            }
            let base = live_offsets[start_row as usize];
            let live_blob_bytes = fs::read(&live_blob).unwrap_or_default();
            if base > live_blob_bytes.len() as u64 {
                return Ok(false);
            }
            let (eff_blob, eff_offsets) = if def.is_text_var_column() {
                let mut dict = crate::types::TextLocalDict::new();
                if start_row > 0 {
                    dict.seed_from(
                        &live_offsets[..(start_row as usize).saturating_add(1)],
                        &live_blob_bytes[..base as usize],
                    );
                }
                transform_text_segment(&seg_offsets, &seg_blob_bytes, &mut dict, base)
            } else {
                (seg_blob_bytes, seg_offsets)
            };
            let eff_end = base.saturating_add(eff_blob.len() as u64);
            if eff_end > live_blob_bytes.len() as u64 {
                return Ok(false);
            }
            let want_offsets: Vec<u64> =
                eff_offsets.iter().map(|o| o.saturating_add(base)).collect();
            Ok(
                &live_offsets[start_row as usize..=(end as usize)] == want_offsets.as_slice()
                    && &live_blob_bytes[base as usize..eff_end as usize] == eff_blob.as_slice(),
            )
        } else {
            let width = def.require_fixed_width()? as u64;
            let want = row_count.saturating_mul(width);
            let seg_path = partition_root.join(seg_file_name(txid, &def.name));
            let seg_bytes = fs::read(&seg_path)?;
            if seg_bytes.len() as u64 != want {
                return Ok(false);
            }
            let live_path = storage.join(&def.name);
            let mut live = File::open(&live_path)?;
            live.seek(SeekFrom::Start(start_row.saturating_mul(width)))?;
            let mut window = vec![0u8; want as usize];
            live.read_exact(&mut window)?;
            Ok(window == seg_bytes)
        }
    }
    for def in schema {
        if !one(partition_root, storage, def, txid, start_row, row_count).unwrap_or(false) {
            return false;
        }
    }
    true
}

/// Whether every row of segment `txid` is already present (as a
/// logical multiset) among the live partition's rows, regardless of
/// position (#397 Step 1c TxCommit surplus fallback, seed 3017):
/// when a later publish (seal/vacuum/ALTER) rewrote the live
/// generation, rows are physically reordered, so the positional
/// window check in [`segment_window_matches`] cannot match even
/// though the segment's rows are live exactly once — and
/// truncate-to-`start` + merge would then duplicate the segment
/// rows that the reordered prefix already contains. Cells compare
/// logically: fixed columns by raw bytes (segment merges copy them
/// verbatim, and rewrites preserve symbol codes from the append-only
/// dictionary), numeric-var by span bytes, text-var by decoded
/// string bytes (local-dictionary encodings differ between segment
/// and live). Any read/shape problem reads as "not present"; the
/// caller falls back to truncate + merge from the durable segment.
/// Boot-replay surplus path only; the key map holds one entry per
/// live row.
pub(crate) fn segment_rows_present(
    partition_root: &Path,
    storage: &Path,
    schema: &[ColumnDef],
    txid: u64,
    row_count: u64,
) -> bool {
    fn cell_key(out: &mut Vec<u8>, cell: Option<&[u8]>) {
        match cell {
            None => out.extend_from_slice(&u64::MAX.to_le_bytes()),
            Some(bytes) => {
                out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
                out.extend_from_slice(bytes);
            }
        }
    }
    fn column_cells(
        def: &ColumnDef,
        offsets_path: &Path,
        blob_path: &Path,
        rows: u64,
    ) -> Result<Vec<Vec<u8>>> {
        let raw = fs::read(offsets_path)?;
        let width = if def.is_var_blob_storage() {
            0
        } else {
            def.require_fixed_width()?
        };
        if def.is_var_blob_storage() {
            let offsets = read_var_offsets(offsets_path)?;
            if offsets.len() as u64 != rows.saturating_add(1) {
                return Err(Error::CorruptColumnFile(format!(
                    "{}: offsets {} entries for {rows} rows",
                    offsets_path.display(),
                    offsets.len()
                )));
            }
            let blob = fs::read(blob_path)?;
            let text = def.is_text_var_column();
            let mut cells = Vec::with_capacity(rows as usize);
            for w in offsets.windows(2) {
                let span = blob
                    .get(w[0] as usize..w[1] as usize)
                    .ok_or_else(|| Error::CorruptColumnFile("var span outside blob".into()))?;
                let mut key = Vec::new();
                if text {
                    match crate::types::text_var_resolved_bytes(span, &blob)? {
                        None => cell_key(&mut key, None),
                        Some(b) => cell_key(&mut key, Some(b)),
                    }
                } else {
                    cell_key(&mut key, Some(span));
                }
                cells.push(key);
            }
            Ok(cells)
        } else {
            if raw.len() as u64 != rows.saturating_mul(width as u64) {
                return Err(Error::CorruptColumnFile(format!(
                    "{}: {} bytes for {rows} rows",
                    offsets_path.display(),
                    raw.len()
                )));
            }
            Ok(raw
                .chunks_exact(width)
                .map(|c| {
                    let mut key = Vec::with_capacity(8 + c.len());
                    cell_key(&mut key, Some(c));
                    key
                })
                .collect())
        }
    }
    fn live_rows(def: &ColumnDef, path: &Path) -> Result<u64> {
        let len = fs::metadata(path)?.len();
        if def.is_var_blob_storage() {
            Ok(read_var_offsets(path)?.len().saturating_sub(1) as u64)
        } else {
            let width = def.require_fixed_width()? as u64;
            if width == 0 || len % width != 0 {
                return Err(Error::CorruptColumnFile(format!(
                    "{}: length {len} not a multiple of width {width}",
                    path.display()
                )));
            }
            Ok(len / width)
        }
    }
    let check = || -> Result<bool> {
        // Live row count must be unambiguous across columns.
        let mut counts = schema
            .iter()
            .map(|def| live_rows(def, &storage.join(&def.name)));
        let first = match counts.next() {
            Some(r) => r?,
            None => 0,
        };
        for c in counts {
            if c? != first {
                return Ok(false);
            }
        }
        let live_total = first;
        // Per-column logical cells: segment rows and live rows.
        let mut seg_keys: Vec<Vec<u8>> = vec![Vec::new(); row_count as usize];
        let mut live_counts: std::collections::HashMap<Vec<u8>, usize> =
            std::collections::HashMap::new();
        let mut live_keys: Vec<Vec<u8>> = vec![Vec::new(); live_total as usize];
        for def in schema {
            let seg_path = partition_root.join(seg_file_name(txid, &def.name));
            let seg_blob = PathBuf::from(crate::types::var_blob_file_name(
                &seg_path.to_string_lossy(),
            ));
            let seg_cells = column_cells(def, &seg_path, &seg_blob, row_count)?;
            let live_path = storage.join(&def.name);
            let live_blob = PathBuf::from(crate::types::var_blob_file_name(
                &live_path.to_string_lossy(),
            ));
            let live_cells = column_cells(def, &live_path, &live_blob, live_total)?;
            for (i, cell) in seg_cells.iter().enumerate() {
                seg_keys[i].extend_from_slice(cell);
            }
            for (i, cell) in live_cells.iter().enumerate() {
                live_keys[i].extend_from_slice(cell);
            }
        }
        for key in &live_keys {
            *live_counts.entry(key.clone()).or_insert(0) += 1;
        }
        for key in &seg_keys {
            let remaining = live_counts.entry(key.clone()).or_insert(0);
            if *remaining == 0 {
                return Ok(false);
            }
            *remaining -= 1;
        }
        Ok(true)
    };
    check().unwrap_or(false)
}

/// Remove an orphan partition skeleton left by a rolled-back
/// transaction (issue #303): a partition directory whose only
/// contents are descriptor files (`.schema`, `.attrs`, `.checksums`)
/// with NO live column files, NO `CURRENT` generation, NO staging
/// files of any transaction, and a sidecar (when present) that
/// certifies zero bytes for every column. Such a directory was
/// created by segment landing for a COPY that never committed;
/// leaving it makes `admin verify-data` report `missing-file
/// recorded_len=0` for every column and refuses the tree as corrupt
/// even though no committed row was ever lost. Committed partitions
/// always carry live column files (including the empty epoch
/// partition created by CREATE TABLE, whose files exist at zero
/// length), so the predicate below can never match one: any entry
/// outside the descriptor set — a live column, a var-blob companion,
/// a generation dir, `CURRENT`, `.closed`, any remaining `.seg-*` /
/// `.copy-tmp-*` staging — keeps the directory untouched, as does a
/// sidecar certifying nonzero bytes or an unreadable `.schema`
/// (evidence of real damage, not a skeleton). Returns true when the
/// directory was removed.
pub(crate) fn remove_orphan_partition_skeleton(partition_root: &Path) -> bool {
    let Ok(entries) = fs::read_dir(partition_root) else {
        return false;
    };
    let mut names: Vec<String> = Vec::new();
    for entry in entries.flatten() {
        match entry.file_name().into_string() {
            Ok(name) => names.push(name),
            Err(_) => return false,
        }
    }
    if !names.iter().any(|n| n == ".schema")
        || !names
            .iter()
            .all(|n| matches!(n.as_str(), ".schema" | ".attrs" | ".checksums"))
    {
        return false;
    }
    // Detached DROP trash is the drop sweep's business, never ours.
    let Some(table_name) = partition_root.file_name() else {
        return false;
    };
    if crate::database::is_drop_trash_name(&table_name.to_string_lossy()) {
        return false;
    }
    // Live-elsewhere guard (FULL-suite regression fix): a torn CREATE
    // or a partially-deleted table can leave a `.schema`-only epoch
    // partition that open-time healing / WAL replay is expected to
    // rebuild in place. Deleting the table's ONLY partition would
    // make the table vanish (`TableNotFound`). A COPY skeleton, by
    // contrast, sits in a brand-new day partition while the table's
    // epoch (or another day) partition carries live column files.
    // Remove the skeleton only when such a live sibling exists.
    let live_elsewhere = 'scan: {
        let Some(root) = partition_root
            .parent()
            .and_then(|date_dir| date_dir.parent())
        else {
            break 'scan false;
        };
        let Ok(date_dirs) = fs::read_dir(root) else {
            break 'scan false;
        };
        for date_dir in date_dirs.flatten() {
            let candidate = date_dir.path().join(table_name);
            if candidate == partition_root || !candidate.is_dir() {
                continue;
            }
            let Ok(schema) = crate::types::read_schema_file(&candidate.join(".schema")) else {
                continue;
            };
            let storage = resolve_storage_dir(&candidate);
            if schema.iter().any(|def| storage.join(&def.name).exists())
                || CompressionPlan::load(&storage, &schema).is_ok_and(|p| p.is_some())
            {
                break 'scan true;
            }
        }
        false
    };
    if !live_elsewhere {
        return false;
    }
    if crate::types::read_schema_file(&partition_root.join(".schema")).is_err() {
        return false;
    }
    if names.iter().any(|n| n == ".checksums") {
        let certifies_bytes = match fs::read(partition_root.join(CHECKSUMS_FILE)) {
            Ok(bytes) => match parse_checksums(&bytes) {
                Ok(entries) => entries.iter().any(|(_, len, _)| *len > 0),
                Err(_) => true,
            },
            Err(_) => true,
        };
        if certifies_bytes {
            return false;
        }
    }
    if fs::remove_dir_all(partition_root).is_err() {
        return false;
    }
    if let Some(parent) = partition_root.parent() {
        sync_dir_best_effort(parent);
    }
    true
}

/// Startup sweep companion to [`remove_orphan_partition_skeleton`]:
/// remove every skeleton partition under `root` (`<root>/<date>/<table>`).
/// The predicate requires no staging files to remain, so this is safe
/// to run before WAL replay decides a transaction's fate — a live or
/// undecided transaction's seg files keep its partition untouched, and
/// replay/redo recreates what it still needs.
pub fn cleanup_orphan_partition_skeletons(root: &Path) {
    let Ok(date_dirs) = fs::read_dir(root) else {
        return;
    };
    for date_dir in date_dirs.flatten() {
        if !date_dir.path().is_dir() {
            continue;
        }
        let Ok(tables) = fs::read_dir(date_dir.path()) else {
            continue;
        };
        for table in tables.flatten() {
            if table.path().is_dir() {
                let _ = remove_orphan_partition_skeleton(&table.path());
            }
        }
    }
}

/// Delete one transaction's segment files and staging generation
/// directory inside a partition root (best-effort; missing is fine).
/// When the deletion strands a skeleton (the transaction was this
/// partition's only reason to exist), the skeleton goes too.
pub(crate) fn delete_tx_staging_in_partition(partition_root: &Path, txid: u64) {
    let Ok(entries) = fs::read_dir(partition_root) else {
        return;
    };
    let seg_prefix = format!(".seg-{txid}--");
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if name.starts_with(&seg_prefix) {
            let _ = fs::remove_file(entry.path());
        }
    }
    let _ = fs::remove_dir_all(partition_root.join(copy_tmp_dir_name(txid)));
    let _ = remove_orphan_partition_skeleton(partition_root);
}

/// NOTE (owner decision, INSERT priority): the COPY frontend emits
/// only `Segment` placements — segment bytes never enter live files
/// until the commit merge — so live files always hold committed
/// rows only and no cross-process visibility bound (the former
/// `.txbound/` mechanism for in-place tails) is needed.
/// Orphan staging GC (design §2.4 step 5): delete `.seg-<txid>--*`
/// files and `.copy-tmp-<txid>` directories under every partition
/// root whose txid is not in `keep_txids`. Callers pass the live
/// open-tx set (empty after recovery truncation).
pub fn cleanup_tx_staging(root: &Path, keep_txids: &std::collections::HashSet<u64>) -> Result<()> {
    let Ok(date_dirs) = fs::read_dir(root) else {
        return Ok(());
    };
    for date_dir in date_dirs.flatten() {
        if !date_dir.path().is_dir() {
            continue;
        }
        let Ok(tables) = fs::read_dir(date_dir.path()) else {
            continue;
        };
        for table in tables.flatten() {
            if !table.path().is_dir() {
                continue;
            }
            let Ok(children) = fs::read_dir(table.path()) else {
                continue;
            };
            for child in children.flatten() {
                let Some(name) = child.file_name().into_string().ok() else {
                    continue;
                };
                if let Some(txid) = tx_staging_txid(&name) {
                    if !keep_txids.contains(&txid) {
                        let path = child.path();
                        if path.is_dir() {
                            let _ = fs::remove_dir_all(&path);
                        } else {
                            let _ = fs::remove_file(&path);
                        }
                    }
                }
            }
            // A partition whose only contents were this (dead) tx's
            // staging is an orphan skeleton (#303): remove it so the
            // recovered tree verifies clean. Live partitions carry
            // column files and never match the predicate.
            let _ = remove_orphan_partition_skeleton(&table.path());
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Standalone COPY journals (design §2.2/§2.4 step 3): `<root>/.tx/copy-<txid>`,
// length+CRC framed append records. A torn tail (short frame or CRC
// mismatch) parses as absent — the whole record is the atomic unit.
// ---------------------------------------------------------------------------

const JOURNAL_FRAME_MAX: usize = 16 * 1024 * 1024;

#[allow(dead_code)] // journal writers are driven by the A3 frontend / tx::CopyJournal
fn jw_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}
#[allow(dead_code)]
fn jw_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}
#[allow(dead_code)]
fn jw_i64(out: &mut Vec<u8>, v: i64) {
    out.extend_from_slice(&v.to_le_bytes());
}
#[allow(dead_code)]
fn jw_str(out: &mut Vec<u8>, s: &str) {
    jw_u32(out, s.len() as u32);
    out.extend_from_slice(s.as_bytes());
}

struct JournalReader<'a> {
    buf: &'a [u8],
    pos: usize,
}
impl<'a> JournalReader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.buf.len().saturating_sub(self.pos) < n {
            return None;
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Some(s)
    }
    fn u8(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }
    fn u32(&mut self) -> Option<u32> {
        let b = self.take(4)?;
        Some(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }
    fn u64(&mut self) -> Option<u64> {
        let b = self.take(8)?;
        Some(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }
    fn i64(&mut self) -> Option<i64> {
        let b = self.take(8)?;
        Some(i64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }
    fn string(&mut self) -> Option<String> {
        let len = self.u32()? as usize;
        String::from_utf8(self.take(len)?.to_vec()).ok()
    }
    fn done(&self) -> bool {
        self.pos == self.buf.len()
    }
}

/// One parsed standalone COPY journal record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CopyJournalRecord {
    Begin {
        txid: u64,
        table: String,
        schema_version: u64,
    },
    Touch {
        txid: u64,
        date: crate::types::Date,
        /// Placement tag (0=InPlace, 1=NewPartition, 2=Segment).
        placement: u8,
        start_row: u64,
    },
    Commit {
        txid: u64,
        table: String,
        schema_version: u64,
        /// (date, placement tag, start_row, row_count)
        partitions: Vec<(crate::types::Date, u8, u64, u64)>,
    },
}

#[allow(dead_code)] // used by `tx::CopyJournal` (A3 frontend)
pub(crate) fn journal_encode_begin(txid: u64, table: &str, schema_version: u64) -> Vec<u8> {
    let mut out = vec![1u8];
    jw_u64(&mut out, txid);
    jw_str(&mut out, table);
    jw_u64(&mut out, schema_version);
    out
}

#[allow(dead_code)]
pub(crate) fn journal_encode_touch(
    txid: u64,
    date: crate::types::Date,
    placement: u8,
    start_row: u64,
) -> Vec<u8> {
    let mut out = vec![2u8];
    jw_u64(&mut out, txid);
    jw_str(&mut out, &date.to_string());
    out.push(placement);
    jw_u64(&mut out, start_row);
    out
}

#[allow(dead_code)]
pub(crate) fn journal_encode_commit(
    txid: u64,
    table: &str,
    schema_version: u64,
    partitions: &[(crate::types::Date, u8, u64, u64)],
) -> Vec<u8> {
    let mut out = vec![3u8];
    jw_u64(&mut out, txid);
    jw_str(&mut out, table);
    jw_u64(&mut out, schema_version);
    jw_u32(&mut out, partitions.len() as u32);
    for (date, placement, start_row, row_count) in partitions {
        jw_str(&mut out, &date.to_string());
        out.push(*placement);
        jw_u64(&mut out, *start_row);
        jw_u64(&mut out, *row_count);
    }
    out
}

fn journal_decode_record(payload: &[u8]) -> Option<CopyJournalRecord> {
    let mut r = JournalReader {
        buf: payload,
        pos: 0,
    };
    let rec = match r.u8()? {
        1 => CopyJournalRecord::Begin {
            txid: r.u64()?,
            table: r.string()?,
            schema_version: r.u64()?,
        },
        2 => {
            let txid = r.u64()?;
            let date_s = r.string()?;
            let date = crate::types::Date::parse(&date_s).ok()?;
            let placement = r.u8()?;
            if placement > 2 {
                return None;
            }
            let start_row = r.u64()?;
            CopyJournalRecord::Touch {
                txid,
                date,
                placement,
                start_row,
            }
        }
        3 => {
            let txid = r.u64()?;
            let table = r.string()?;
            let schema_version = r.u64()?;
            let count = r.u32()? as usize;
            if count > 100_000
                || count
                    .checked_mul(21)
                    .is_none_or(|need| need > payload.len())
            {
                return None;
            }
            let mut partitions = Vec::with_capacity(count);
            for _ in 0..count {
                let date_s = r.string()?;
                let date = crate::types::Date::parse(&date_s).ok()?;
                let placement = r.u8()?;
                if placement > 2 {
                    return None;
                }
                let start_row = r.u64()?;
                let row_count = r.u64()?;
                partitions.push((date, placement, start_row, row_count));
            }
            CopyJournalRecord::Commit {
                txid,
                table,
                schema_version,
                partitions,
            }
        }
        _ => return None,
    };
    if r.done() {
        Some(rec)
    } else {
        None
    }
}

/// Append one framed journal record (`[len u32][crc32c u32][payload]`)
/// without syncing — callers fsync per the durability cadence
/// (BEGIN before first touch chunk, COMMIT after column fsyncs).
#[allow(dead_code)]
pub(crate) fn journal_append_record(file: &mut File, payload: &[u8]) -> Result<()> {
    use std::io::Write;
    let mut frame = Vec::with_capacity(payload.len() + 8);
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(&crc32c_fast(payload).to_le_bytes());
    frame.extend_from_slice(payload);
    file.write_all(&frame)?;
    Ok(())
}

/// Read the first complete framed journal record's payload (the
/// standalone `TxDmlCommit` journal uses one self-contained frame).
/// Torn/bad or CRC-mismatched frames return `None`.
pub(crate) fn journal_first_payload(bytes: &[u8]) -> Option<&[u8]> {
    if bytes.len() < 8 {
        return None;
    }
    let len = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]) as usize;
    let crc = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
    if len > JOURNAL_FRAME_MAX {
        return None;
    }
    let end = 8usize.checked_add(len)?;
    if end > bytes.len() {
        return None;
    }
    let payload = &bytes[8..end];
    if crc32c_fast(payload) != crc {
        return None;
    }
    Some(payload)
}

/// Parse framed journal bytes, stopping at the first torn/bad frame
/// (a torn COMMIT parses as absent — design §2.2 rule).
pub(crate) fn journal_parse(bytes: &[u8]) -> Vec<CopyJournalRecord> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos + 8 <= bytes.len() {
        let len = u32::from_le_bytes([bytes[pos], bytes[pos + 1], bytes[pos + 2], bytes[pos + 3]])
            as usize;
        let crc = u32::from_le_bytes([
            bytes[pos + 4],
            bytes[pos + 5],
            bytes[pos + 6],
            bytes[pos + 7],
        ]);
        pos += 8;
        if len > JOURNAL_FRAME_MAX || pos + len > bytes.len() {
            break;
        }
        let payload = &bytes[pos..pos + len];
        if crc32c_fast(payload) != crc {
            break;
        }
        let Some(rec) = journal_decode_record(payload) else {
            break;
        };
        out.push(rec);
        pos += len;
    }
    out
}

/// One partition entry of a standalone DELETE commit journal
/// (design §6.2 step 3): the partition date plus the full
/// [`DeletedPointer`] its roll-forward must publish.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeleteJournalPartition {
    pub(crate) date: crate::types::Date,
    pub(crate) pointer: DeletedPointer,
}

/// Parsed standalone DELETE COMMIT journal record (design §6.2):
/// the durable point of no return for one DELETE statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DeleteCommitRecord {
    pub(crate) txid: u64,
    pub(crate) table: String,
    pub(crate) schema_version: u64,
    pub(crate) now_ns: i64,
    pub(crate) partitions: Vec<DeleteJournalPartition>,
}

/// Encode one DELETE COMMIT journal payload (kind `1`): header
/// `(txid, table, schema_version, now_ns, partition_count)` then per
/// partition `(date, gen_name, layout_epoch, body_rows, parted_crc,
/// body_crc, snapshot_end, deleted_count, bitmap_len, crc32c)`.
/// The journal *writer* is driven by the task-5 executor; task 3
/// lands the reader + this encoder for recovery tests.
#[allow(dead_code)] // driven by the task-5 executor / recovery tests
pub(crate) fn journal_encode_delete_commit(
    txid: u64,
    table: &str,
    schema_version: u64,
    now_ns: i64,
    partitions: &[DeleteJournalPartition],
) -> Vec<u8> {
    let mut out = vec![1u8];
    jw_u64(&mut out, txid);
    jw_str(&mut out, table);
    jw_u64(&mut out, schema_version);
    jw_i64(&mut out, now_ns);
    jw_u32(&mut out, partitions.len() as u32);
    for part in partitions {
        jw_str(&mut out, &part.date.to_string());
        jw_str(&mut out, &part.pointer.gen_name);
        jw_u64(&mut out, part.pointer.layout.epoch);
        jw_u64(&mut out, part.pointer.layout.body_rows);
        jw_u32(&mut out, part.pointer.layout.parted_crc);
        jw_u32(&mut out, part.pointer.layout.body_crc);
        jw_u64(&mut out, part.pointer.snapshot_end);
        jw_u64(&mut out, part.pointer.deleted_count);
        jw_u64(&mut out, part.pointer.bitmap_len);
        jw_u32(&mut out, part.pointer.crc32c);
    }
    out
}

fn journal_decode_delete_record(payload: &[u8]) -> Option<DeleteCommitRecord> {
    let mut r = JournalReader {
        buf: payload,
        pos: 0,
    };
    if r.u8()? != 1 {
        return None;
    }
    let txid = r.u64()?;
    let table = r.string()?;
    let schema_version = r.u64()?;
    let now_ns = r.i64()?;
    let count = r.u32()? as usize;
    // Smallest possible entry: two length-prefixed strings (date +
    // gen_name) plus the fixed-width pointer fields.
    if count > 100_000
        || count
            .checked_mul(60)
            .is_none_or(|need| need > payload.len())
    {
        return None;
    }
    let mut partitions = Vec::with_capacity(count);
    for _ in 0..count {
        let date_s = r.string()?;
        let date = crate::types::Date::parse(&date_s).ok()?;
        let gen_name = r.string()?;
        let epoch = r.u64()?;
        let body_rows = r.u64()?;
        let parted_crc = r.u32()?;
        let body_crc = r.u32()?;
        let snapshot_end = r.u64()?;
        let deleted_count = r.u64()?;
        let bitmap_len = r.u64()?;
        let crc32c = r.u32()?;
        partitions.push(DeleteJournalPartition {
            date,
            pointer: DeletedPointer {
                txid,
                gen_name,
                layout: LayoutDesc {
                    epoch,
                    body_rows,
                    parted_crc,
                    body_crc,
                    codec_crc: 0,
                },
                snapshot_end,
                deleted_count,
                bitmap_len,
                crc32c,
            },
        });
    }
    if r.done() {
        Some(DeleteCommitRecord {
            txid,
            table,
            schema_version,
            now_ns,
            partitions,
        })
    } else {
        None
    }
}

/// Parse framed DELETE-journal bytes, stopping at the first torn or
/// bad frame (a torn COMMIT parses as absent, exactly like COPY
/// journals).
pub(crate) fn journal_parse_delete(bytes: &[u8]) -> Vec<DeleteCommitRecord> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos + 8 <= bytes.len() {
        let len = u32::from_le_bytes([bytes[pos], bytes[pos + 1], bytes[pos + 2], bytes[pos + 3]])
            as usize;
        let crc = u32::from_le_bytes([
            bytes[pos + 4],
            bytes[pos + 5],
            bytes[pos + 6],
            bytes[pos + 7],
        ]);
        pos += 8;
        if len > JOURNAL_FRAME_MAX || pos + len > bytes.len() {
            break;
        }
        let payload = &bytes[pos..pos + len];
        if crc32c_fast(payload) != crc {
            break;
        }
        let Some(rec) = journal_decode_delete_record(payload) else {
            break;
        };
        out.push(rec);
        pos += len;
    }
    out
}

fn journal_partition_schema(
    roots: &[PathBuf],
    table: &str,
    date: crate::types::Date,
    expected_version: u64,
) -> Result<Vec<ColumnDef>> {
    Ok(journal_partition_schema_full(roots, table, date, expected_version)?.0)
}

/// Full journal-recovery schema resolution (issue #317). Segment
/// landing no longer writes the partition `.schema` (issue #303:
/// metadata is written at commit publish, not at land), so a
/// committed journal's brand-new partition may have no `.schema` of
/// its own yet. The schema used to roll a COMMIT forward must be
/// the one whose version EQUALS the journal COMMIT's
/// `schema_version`, never a lexicographically-first neighbour:
///
/// 1. fast path: the target partition itself, when it already holds
///    a readable `.schema` at that version;
/// 2. every real partition of the same table under every tier root
///    (hot/warm/cold), in root order then ascending date;
/// 3. the table-level schema record — the `1970.01.01` schema-stamp
///    sentinel partition `CREATE TABLE` materialises and `ALTER`
///    stamps first — again only at the exact version.
///
/// No match anywhere is a loud refusal: the caller leaves the
/// journal and staged files in place instead of publishing the
/// committed bytes under a different version's schema.
fn journal_partition_schema_full(
    roots: &[PathBuf],
    table: &str,
    date: crate::types::Date,
    expected_version: u64,
) -> Result<(Vec<ColumnDef>, u64, u64)> {
    fn readable_matching(
        path: &Path,
        table: &str,
        expected_version: u64,
    ) -> Option<(Vec<ColumnDef>, u64, u64)> {
        let parsed = crate::types::read_schema_file_full(path).ok()?;
        if parsed.version != expected_version {
            return None;
        }
        let table_id = parsed
            .table_id
            .unwrap_or_else(|| crate::types::stable_table_id(table));
        Some((parsed.columns, table_id, parsed.version))
    }
    // Fast path: the journal root's own target partition.
    if let Some(root) = roots.first() {
        let path = crate::tiering::date_root_on_disk(root, date)?
            .join(table)
            .join(".schema");
        if let Some(found) = readable_matching(&path, table, expected_version) {
            return Ok(found);
        }
    }
    // Every tier root, real partitions in ascending date order. The
    // schema-stamp sentinel is the table-level record (step 3), not
    // a real partition, so it is skipped here.
    for root in roots {
        let mut date_dirs: Vec<PathBuf> = Vec::new();
        if let Ok(entries) = fs::read_dir(root) {
            for entry in entries.flatten() {
                let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
                    continue;
                };
                let Ok(dir_date) = crate::types::Date::parse(&name) else {
                    continue;
                };
                if crate::tiering::is_schema_stamp_date(dir_date) {
                    continue;
                }
                if entry.path().is_dir() {
                    date_dirs.push(entry.path());
                }
            }
        }
        date_dirs.sort();
        for dir in date_dirs {
            let candidate = dir.join(table).join(".schema");
            if let Some(found) = readable_matching(&candidate, table, expected_version) {
                return Ok(found);
            }
        }
    }
    // Table-level schema record: the schema-stamp sentinel partition.
    for root in roots {
        let candidate = root.join("1970.01.01").join(table).join(".schema");
        if let Some(found) = readable_matching(&candidate, table, expected_version) {
            return Ok(found);
        }
    }
    Err(Error::CorruptColumnFile(format!(
        "no partition schema for table {table:?} at journal schema_version \
         {expected_version} in any tier root (refusing to roll forward with \
         a different version)"
    )))
}

/// Standalone COPY journal recovery (design §2.4 step 3), run by
/// `Database::recover_all` after per-partition min-length recovery
/// and before generation cleanup: journals are processed in txid
/// (creation) order. `COMMIT` journals roll forward per placement
/// (a short fsynced staging is a hard open error); `BEGIN`-only
/// journals truncate in-place tails to their recorded starts and
/// delete staging. Every processed journal file is deleted last.
///
/// The single-root entry point also discovers the other tier roots
/// from the persisted `<root>/.tiers` record, so schema resolution
/// (issue #317) searches every tier even when only the journal's
/// own root is handed in.
#[cfg(test)]
pub(crate) fn recover_copy_journals(root: &Path) -> Result<()> {
    let mut roots = vec![root.to_path_buf()];
    for (_, tier_root) in crate::tiering::load_persisted_tiers(root) {
        if !roots.contains(&tier_root) {
            roots.push(tier_root);
        }
    }
    recover_copy_journals_with_roots(root, &roots)
}

/// [`recover_copy_journals`] with the caller's known tier roots
/// (issue #317): the journal lives under `root`, but the schema at
/// the COMMIT's `schema_version` may hold only in another tier.
/// `root` is searched first (the fast path), then the rest of
/// `all_roots` in order.
pub(crate) fn recover_copy_journals_with_roots(root: &Path, all_roots: &[PathBuf]) -> Result<()> {
    let mut roots = vec![root.to_path_buf()];
    for tier_root in all_roots {
        if !roots.contains(tier_root) {
            roots.push(tier_root.clone());
        }
    }
    let tx_dir = root.join(".tx");
    let Ok(entries) = fs::read_dir(&tx_dir) else {
        return Ok(());
    };
    let entries: Vec<_> = entries.flatten().collect();
    let mut journals: Vec<(u64, PathBuf)> = Vec::new();
    // Multi-table commit groups (explicit transactions): a journal
    // listed in a group INTENT without its DECIDED marker is
    // discarded even if its journal COMMIT reached disk — only the
    // decided marker publishes the group, all-or-nothing. Ungrouped
    // (COPY) journals decide by their own COMMIT record as before.
    let mut undecided_txids: std::collections::HashSet<u64> = std::collections::HashSet::new();
    let mut decided_txids: std::collections::HashSet<u64> = std::collections::HashSet::new();
    let mut group_files: Vec<PathBuf> = Vec::new();
    for entry in &entries {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if let Some(rest) = name.strip_prefix("copy-") {
            if let Ok(txid) = rest.parse::<u64>() {
                journals.push((txid, entry.path()));
            }
        } else if let Some(rest) = name.strip_prefix("txg-") {
            let (decided, gid_text) = match rest.strip_suffix(".decided") {
                Some(gid) => (true, gid),
                None => (false, rest),
            };
            if gid_text.parse::<u64>().is_err() {
                continue;
            }
            group_files.push(entry.path());
            if let Ok(content) = fs::read_to_string(entry.path()) {
                for line in content.lines() {
                    if let Ok(txid) = line.trim().parse::<u64>() {
                        if decided {
                            decided_txids.insert(txid);
                        } else {
                            undecided_txids.insert(txid);
                        }
                    }
                }
            }
        }
    }
    journals.sort_by_key(|(txid, _)| *txid);
    for (txid, path) in journals {
        let bytes = fs::read(&path)?;
        let records = journal_parse(&bytes);
        let mine: Vec<&CopyJournalRecord> = records
            .iter()
            .filter(|r| match r {
                CopyJournalRecord::Begin { txid: t, .. }
                | CopyJournalRecord::Touch { txid: t, .. }
                | CopyJournalRecord::Commit { txid: t, .. } => *t == txid,
            })
            .collect();
        let begin = mine.iter().find_map(|r| match r {
            CopyJournalRecord::Begin {
                table,
                schema_version,
                ..
            } => Some((table.clone(), *schema_version)),
            _ => None,
        });
        // A grouped journal whose group never decided is discarded
        // (BEGIN-only path below) even if its COMMIT landed; a
        // decided group's journals roll forward on their COMMITs.
        let grouped_undecided = undecided_txids.contains(&txid) && !decided_txids.contains(&txid);
        let commit = if grouped_undecided {
            None
        } else {
            mine.iter().find_map(|r| match r {
                CopyJournalRecord::Commit {
                    schema_version,
                    partitions,
                    ..
                } => Some((*schema_version, partitions.clone())),
                _ => None,
            })
        };
        if let (Some((table, _ver)), Some((commit_version, parts))) =
            (begin.clone(), commit.clone())
        {
            // Roll forward (design §2.4 step 3, COMMIT).
            for (date, placement, start_row, row_count) in &parts {
                let part_root = crate::tiering::date_root_on_disk(root, *date)?.join(&table);
                // Issue #317: resolve the schema at the COMMIT's
                // version across every tier root. No match refuses
                // loudly here, before any mutation of this
                // partition, leaving the journal (deleted only at
                // the end of a successful pass) and staged files in
                // place for the operator.
                let (schema, table_id, version) =
                    journal_partition_schema_full(&roots, &table, *date, commit_version).map_err(
                        |e| {
                            Error::CorruptColumnFile(format!(
                                "COPY journal commit for tx {txid} ({table} {date} \
                                 schema_version {commit_version}): \
                                 cannot roll forward, partition schema unreadable: {e}"
                            ))
                        },
                    )?;
                match placement {
                    0 => {
                        // InPlace: columns were fsynced before the
                        // COMMIT record; verify lengths, then the
                        // map derives from physical at open.
                        let end = start_row.saturating_add(*row_count);
                        let phys = live_partition_rows(&part_root, &schema) as u64;
                        if phys < end {
                            return Err(Error::CorruptColumnFile(format!(
                                "COPY journal commit for tx {txid} ({table} {date} InPlace): \
                                 physical rows {phys} < committed end {end} \
                                 (fsynced columns short — external damage)"
                            )));
                        }
                        if phys > end {
                            truncate_partition_tail(&part_root, &schema, end)?;
                        }
                    }
                    1 => {
                        let rows = publish_new_partition(&part_root, txid, &schema, *row_count)?;
                        if rows as u64 != *row_count {
                            return Err(Error::CorruptColumnFile(format!(
                                "COPY journal commit for tx {txid} ({table} {date} \
                                 NewPartition): live rows {rows} != committed {row_count}"
                            )));
                        }
                    }
                    _ => {
                        // Segment: merge-append at the recorded
                        // start (redo truncates + re-copies).
                        let phys = live_partition_rows(&part_root, &schema) as u64;
                        if phys < *start_row {
                            return Err(Error::CorruptColumnFile(format!(
                                "COPY journal commit for tx {txid} ({table} {date} Segment): \
                                 physical rows {phys} < merge start {start_row}"
                            )));
                        }
                        // Idempotent-complete: physical rows already
                        // at the merged end AND no segment files left
                        // mean the merge finished, its sync completed
                        // and staging was deleted before the crash
                        // (journal deletion is last) — re-merging
                        // would demand segment files that no longer
                        // exist. Token/commit-lock discipline means
                        // phys == end is reachable only via this
                        // transaction's own merge. When segments
                        // remain (standalone deferred sync had not
                        // finished), re-merge in place: overwrites
                        // `[start, end)` idempotently, preserves any
                        // INSERT tail beyond `end`, and syncs.
                        let segments_remain = schema
                            .iter()
                            .any(|def| part_root.join(seg_file_name(txid, &def.name)).exists());
                        if phys != start_row.saturating_add(*row_count) || segments_remain {
                            // Segment landing writes no `.schema`
                            // (#303); the commit roll-forward is the
                            // publish point, so write it (when missing)
                            // before the merge creates live files.
                            let schema_path = part_root.join(".schema");
                            if crate::types::schema_file_is_empty(&schema_path)
                                || !schema_path.exists()
                            {
                                crate::types::write_schema_file_with_header(
                                    &schema_path,
                                    &schema,
                                    table_id,
                                    version,
                                )?;
                            }
                            merge_segment_into_live(
                                &part_root,
                                &schema,
                                txid,
                                *start_row,
                                *row_count,
                                true,
                                &mut || Ok(()),
                            )?;
                        }
                    }
                }
                delete_tx_staging_in_partition(&part_root, txid);
            }
        } else if let Some((table, begin_version)) = begin {
            // BEGIN only: truncate in-place tails to recorded
            // starts (token exclusivity bounds the cut, §2.3
            // rule (b)), delete staging.
            for rec in &mine {
                if let CopyJournalRecord::Touch {
                    date,
                    placement: 0,
                    start_row,
                    ..
                } = rec
                {
                    let part_root = crate::tiering::date_root_on_disk(root, *date)?.join(&table);
                    if part_root.is_dir() {
                        if let Ok(schema) =
                            journal_partition_schema(&roots, &table, *date, begin_version)
                        {
                            truncate_partition_tail(&part_root, &schema, *start_row)?;
                        }
                    }
                }
            }
            for rec in &mine {
                if let CopyJournalRecord::Touch { date, .. } = rec {
                    let part_root = crate::tiering::date_root_on_disk(root, *date)?.join(&table);
                    delete_tx_staging_in_partition(&part_root, txid);
                }
            }
        }
        // The transaction is resolved by recovery either way.
        // Journal deleted last (after its roll-forward/truncation),
        // so a crash mid-recovery replays the same steps idempotently.
        let _ = fs::remove_file(&path);
    }
    // Group decision files are spent once every grouped journal is
    // resolved above (a crash before this point replays the same
    // roll-forward/discard idempotently).
    for path in &group_files {
        let _ = fs::remove_file(path);
    }
    if !group_files.is_empty() {
        sync_dir_best_effort(&tx_dir);
    }
    Ok(())
}

fn validate_delete_journal_bitmap(partition_root: &Path, pointer: &DeletedPointer) -> Result<()> {
    let corrupt = |what: String| {
        Err(deleted_corrupt(format!(
            "DELETE journal tx {} in {}: {what}",
            pointer.txid,
            partition_root.display()
        )))
    };
    if pointer.bitmap_len == 0 {
        if pointer.crc32c != 0 {
            return corrupt(format!("whole-mode crc {:#010x} != 0", pointer.crc32c));
        }
        if pointer.deleted_count != pointer.snapshot_end {
            return corrupt(format!(
                "whole-mode deleted_count {} != snapshot_end {}",
                pointer.deleted_count, pointer.snapshot_end
            ));
        }
        return Ok(());
    }
    let path = pointer.bitmap_path(partition_root);
    // #435 round 2: a crash after the journal fsync but before the
    // publisher's rename (rename now runs in the brief writer-guard
    // window before the flip) leaves the staged bitmap in place;
    // complete the rename before validating, idempotently.
    if !path.is_file()
        && partition_root
            .join(deleted_bitmap_staging_name(pointer.txid))
            .is_file()
    {
        rename_staged_deleted_bitmap(partition_root, pointer.txid)?;
    }
    let bytes = fs::read(&path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            deleted_corrupt(format!(
                "DELETE journal tx {} in {}: bitmap file {} missing for committed pointer",
                pointer.txid,
                partition_root.display(),
                deleted_bitmap_file_name(pointer.txid)
            ))
        } else {
            Error::Io(e)
        }
    })?;
    if bytes.len() as u64 != pointer.bitmap_len {
        return corrupt(format!(
            "bitmap file length {} != journal bitmap_len {}",
            bytes.len(),
            pointer.bitmap_len
        ));
    }
    let computed_crc = crc32c_fast(&bytes);
    if computed_crc != pointer.crc32c {
        return corrupt(format!(
            "bitmap CRC {computed_crc:#010x} != journal bitmap crc {:#010x}",
            pointer.crc32c
        ));
    }
    // Length/CRC agree; also pin popcount + padding against the
    // journal's snapshot_end/deleted_count before flipping anything.
    let checked = DeletedBitmap::from_bytes(bytes, pointer.snapshot_end as usize).map_err(|e| {
        deleted_corrupt(format!(
            "DELETE journal tx {} in {}: {e}",
            pointer.txid,
            partition_root.display()
        ))
    })?;
    if checked.popcount() as u64 != pointer.deleted_count {
        return corrupt(format!(
            "bitmap popcount {} != journal deleted_count {}",
            checked.popcount(),
            pointer.deleted_count
        ));
    }
    Ok(())
}

/// Standalone DELETE journal recovery (design §18 step 3), run by
/// `Database::recover_all` after COPY-journal roll-forward and before
/// generation cleanup: each `<root>/.tx/delete-<txid>` COMMIT journal
/// flips its partitions' `.deleted` pointers idempotently (a pointer
/// already naming the journal's bitmap is left alone), after every
/// referenced bitmap has been verified present and consistent — a
/// short/mismatched committed bitmap is a hard open error, never a
/// silent skip (that would resurrect acked deletions). Torn or
/// commit-less journals are simply deleted (nothing was ever
/// durable). Each journal file is deleted last, after its flips.
pub(crate) fn recover_delete_journals(root: &Path) -> Result<()> {
    let tx_dir = root.join(".tx");
    let Ok(entries) = fs::read_dir(&tx_dir) else {
        return Ok(());
    };
    let mut journals: Vec<(u64, PathBuf)> = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(rest) = name.strip_prefix("delete-") else {
            continue;
        };
        if let Ok(txid) = rest.parse::<u64>() {
            journals.push((txid, entry.path()));
        }
    }
    journals.sort_by_key(|(txid, _)| *txid);
    for (txid, path) in journals {
        let bytes = fs::read(&path)?;
        let records = journal_parse_delete(&bytes);
        let commit = records.iter().rev().find(|r| r.txid == txid).cloned();
        if let Some(commit) = commit {
            // Verify every committed bitmap before flipping any
            // pointer, so a corrupt journal cannot half-publish.
            for part in &commit.partitions {
                let part_root =
                    crate::tiering::date_root_on_disk(root, part.date)?.join(&commit.table);
                if !part_root.is_dir() {
                    return Err(Error::CorruptColumnFile(format!(
                        "DELETE journal commit for tx {txid} ({table} {date}): \
                         partition directory {} missing (external damage)",
                        part_root.display(),
                        table = commit.table,
                        date = part.date
                    )));
                }
                validate_delete_journal_bitmap(&part_root, &part.pointer)?;
            }
            for part in &commit.partitions {
                let part_root =
                    crate::tiering::date_root_on_disk(root, part.date)?.join(&commit.table);
                // A malformed existing pointer is simply overwritten
                // by the roll-forward; an already-correct one is
                // left alone (§18 step 3 idempotence).
                let existing = DeletedPointer::read_from(&part_root).ok().flatten();
                if existing.as_ref() != Some(&part.pointer) {
                    part.pointer.write_atomic(&part_root)?;
                }
            }
        }
        // Journal deleted last (after its flips), so a crash
        // mid-recovery replays the same steps idempotently.
        let _ = fs::remove_file(&path);
        sync_dir_best_effort(&tx_dir);
    }
    Ok(())
}

/// Whether the live generation was written by an ALTER that carried
/// tombstones over (its `.alter-complete` marker says so).
fn alter_keeps_deleted(partition_root: &Path) -> bool {
    fs::read_to_string(resolve_storage_dir(partition_root).join(".alter-complete"))
        .is_ok_and(|marker| marker.lines().any(|line| line.trim() == "carry_deleted=1"))
}

/// Whether a WAL sits beside this data root (`partition_root` is
/// `<root>/<date>/<table>`/`). When it does, WAL replay runs after
/// recovery and can complete the operation (DROP/DELETE) whose
/// torn files make a pointer's `snapshot_end` exceed the recovered
/// physical rows — e.g. a crash mid-`remove_dir_all` in DROP TABLE
/// leaves `.deleted` behind after the column files are gone.
/// Validation of such a pointer defers to replay (which re-applies
/// the resolving record or fences loudly) instead of hard-refusing
/// the boot before replay gets its chance (F7).
fn wal_present(partition_root: &Path) -> bool {
    partition_root
        .parent()
        .and_then(|d| d.parent())
        .is_some_and(|root| root.join("wal").is_dir())
}

/// Whether a live tombstone pointer's validation should defer to
/// WAL replay (see [`recover_deleted_pointers`]): a WAL sits beside
/// the root and the pointer's `snapshot_end` exceeds the recovered
/// physical rows. Used by handle seeding at engine discovery, which
/// runs after recovery and would otherwise re-raise the deferred
/// error and brick the boot the deferral just saved; skipping the
/// seed leaves the lazy access-time load to fence loudly if replay
/// never resolves the pointer.
pub(crate) fn deleted_pointer_deferred(partition_root: &Path, physical_rows: u64) -> bool {
    wal_present(partition_root)
        && matches!(
            DeletedPointer::read_from(partition_root),
            Ok(Some(ptr)) if ptr.snapshot_end > physical_rows
        )
}

/// Pointer validation + inert/orphan GC for one partition (design
/// §18 steps 4–5), run by `Database::recover_all` after DELETE-journal
/// roll-forward and generation cleanup. A pointer whose generation
/// or layout descriptor no longer matches the live partition is
/// inert: pointer + bitmap are GC'd and nothing is seeded (the
/// intervening seal either filtered the rows or the DELETE was
/// aborted). A live pointer is fully validated; any mismatch —
/// missing/short bitmap, bad CRC, popcount or padding violation,
/// `snapshot_end` past the recovered physical rows — is a hard
/// [`Error::CorruptColumnFile`]. Finally every unreferenced
/// `.del-*.bm` / `.del-*.bm.tmp` / `.deleted.tmp` orphan is removed;
/// the live pointer's bitmap is the only survivor.
pub(crate) fn recover_deleted_pointers(partition_root: &Path, schema: &[ColumnDef]) -> Result<()> {
    let mut pointer = DeletedPointer::read_from(partition_root)?;
    let live_gen = live_generation_name(partition_root);
    let layout = current_layout_desc(partition_root)?;
    let physical_rows = live_partition_rows(partition_root, schema) as u64;
    let mut keep_txid: Option<u64> = None;
    // An ALTER keeps rows in place and rebinds the pointer after its
    // generation flip. If the process died in between, finish that here
    // before the pointer is taken for a stale one.
    if let Some(ptr) = pointer.as_mut() {
        if (ptr.gen_name != live_gen || ptr.layout != layout) && alter_keeps_deleted(partition_root)
        {
            ptr.gen_name = live_gen.clone();
            ptr.layout = layout;
            ptr.write_atomic(partition_root)?;
        }
    }
    if let Some(ptr) = pointer {
        if ptr.gen_name != live_gen || ptr.layout != layout {
            // Inert (§18 step 4): GC pointer + its bitmap.
            let _ = fs::remove_file(partition_root.join(DELETED_POINTER_FILE));
            if ptr.bitmap_len != 0 {
                let _ = fs::remove_file(ptr.bitmap_path(partition_root));
            }
        } else if ptr.snapshot_end > physical_rows && wal_present(partition_root) {
            // Deferred to WAL replay (see `wal_present`): replay
            // re-applies the DROP/DELETE records that resolve this
            // pointer, or fences loudly if it cannot. Keep pointer
            // + bitmap byte-intact (and exempt from orphan GC).
            keep_txid = Some(ptr.txid);
        } else {
            let bitmap = if ptr.bitmap_len == 0 {
                Vec::new()
            } else {
                fs::read(ptr.bitmap_path(partition_root)).map_err(|e| {
                    if e.kind() == std::io::ErrorKind::NotFound {
                        deleted_corrupt(format!(
                            "tx {} bitmap file {} missing for live pointer in generation {live_gen} \
                             (partition {})",
                            ptr.txid,
                            deleted_bitmap_file_name(ptr.txid),
                            partition_root.display()
                        ))
                    } else {
                        Error::Io(e)
                    }
                })?
            };
            match validate_deleted_pointer(&ptr, &bitmap, &live_gen, &layout, physical_rows)? {
                DeletedPointerState::Live => keep_txid = Some(ptr.txid),
                DeletedPointerState::InertGenMismatch
                | DeletedPointerState::InertLayoutMismatch => {
                    unreachable!("gen/layout were just re-checked above");
                }
            }
        }
    }
    // Orphan GC (step 5): staging temp pointers and every tombstone
    // bitmap no live pointer references. A `.bm.tmp` is never
    // referenced (pointers name `.bm` only), so it always goes.
    let Ok(entries) = fs::read_dir(partition_root) else {
        return Ok(());
    };
    let mut removed_any = false;
    for entry in entries.flatten() {
        let Some(name) = entry.file_name().into_string().ok() else {
            continue;
        };
        let mut remove = name == ".deleted.tmp";
        if let Some(rest) = name.strip_prefix(".del-") {
            if let Some(txid_s) = rest.strip_suffix(".bm.tmp") {
                remove |= txid_s.parse::<u64>().is_ok();
            } else if let Some(txid_s) = rest.strip_suffix(".bm") {
                if let Ok(txid) = txid_s.parse::<u64>() {
                    remove |= keep_txid != Some(txid);
                }
            }
        }
        if remove {
            let _ = fs::remove_file(entry.path());
            removed_any = true;
        }
    }
    if removed_any {
        sync_dir_best_effort(partition_root);
    }
    Ok(())
}

/// One partition entry of a standalone UPDATE commit journal
/// (UPDATE design §4.2): the partition date plus the full
/// [`UpdatedPointer`] its roll-forward must publish.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UpdateJournalPartition {
    pub(crate) date: crate::types::Date,
    pub(crate) pointer: UpdatedPointer,
}

/// Parsed standalone UPDATE COMMIT journal record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct UpdateCommitRecord {
    pub(crate) txid: u64,
    pub(crate) table: String,
    pub(crate) schema_version: u64,
    pub(crate) now_ns: i64,
    pub(crate) partitions: Vec<UpdateJournalPartition>,
}

/// Encode one UPDATE COMMIT journal payload (kind `2`): header
/// `(txid, table, schema_version, now_ns, partition_count)` then per
/// partition `(date, gen_name, layout_epoch, body_rows, parted_crc,
/// body_crc, codec_crc, snapshot_end, patch_count, file_len, crc32c)`.
pub(crate) fn journal_encode_update_commit(
    txid: u64,
    table: &str,
    schema_version: u64,
    now_ns: i64,
    partitions: &[UpdateJournalPartition],
) -> Vec<u8> {
    let mut out = vec![2u8];
    jw_u64(&mut out, txid);
    jw_str(&mut out, table);
    jw_u64(&mut out, schema_version);
    jw_i64(&mut out, now_ns);
    jw_u32(&mut out, partitions.len() as u32);
    for part in partitions {
        jw_str(&mut out, &part.date.to_string());
        jw_str(&mut out, &part.pointer.gen_name);
        jw_u64(&mut out, part.pointer.layout.epoch);
        jw_u64(&mut out, part.pointer.layout.body_rows);
        jw_u32(&mut out, part.pointer.layout.parted_crc);
        jw_u32(&mut out, part.pointer.layout.body_crc);
        jw_u32(&mut out, part.pointer.layout.codec_crc);
        jw_u64(&mut out, part.pointer.snapshot_end);
        jw_u64(&mut out, part.pointer.patch_count);
        jw_u64(&mut out, part.pointer.file_len);
        jw_u32(&mut out, part.pointer.crc32c);
    }
    out
}

fn journal_decode_update_record(payload: &[u8]) -> Option<UpdateCommitRecord> {
    let mut r = JournalReader {
        buf: payload,
        pos: 0,
    };
    if r.u8()? != 2 {
        return None;
    }
    let txid = r.u64()?;
    let table = r.string()?;
    let schema_version = r.u64()?;
    let now_ns = r.i64()?;
    let count = r.u32()? as usize;
    if count > 100_000
        || count
            .checked_mul(64)
            .is_none_or(|need| need > payload.len())
    {
        return None;
    }
    let mut partitions = Vec::with_capacity(count);
    for _ in 0..count {
        let date_s = r.string()?;
        let date = crate::types::Date::parse(&date_s).ok()?;
        let gen_name = r.string()?;
        let epoch = r.u64()?;
        let body_rows = r.u64()?;
        let parted_crc = r.u32()?;
        let body_crc = r.u32()?;
        let codec_crc = r.u32()?;
        let snapshot_end = r.u64()?;
        let patch_count = r.u64()?;
        let file_len = r.u64()?;
        let crc32c = r.u32()?;
        partitions.push(UpdateJournalPartition {
            date,
            pointer: UpdatedPointer {
                txid,
                gen_name,
                layout: LayoutDesc {
                    epoch,
                    body_rows,
                    parted_crc,
                    body_crc,
                    codec_crc,
                },
                snapshot_end,
                patch_count,
                file_len,
                crc32c,
            },
        });
    }
    if r.done() {
        Some(UpdateCommitRecord {
            txid,
            table,
            schema_version,
            now_ns,
            partitions,
        })
    } else {
        None
    }
}

/// Parse framed UPDATE-journal bytes, stopping at the first torn or
/// bad frame (a torn COMMIT parses as absent).
pub(crate) fn journal_parse_update(bytes: &[u8]) -> Vec<UpdateCommitRecord> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos + 8 <= bytes.len() {
        let len = u32::from_le_bytes([bytes[pos], bytes[pos + 1], bytes[pos + 2], bytes[pos + 3]])
            as usize;
        let crc = u32::from_le_bytes([
            bytes[pos + 4],
            bytes[pos + 5],
            bytes[pos + 6],
            bytes[pos + 7],
        ]);
        pos += 8;
        if len > JOURNAL_FRAME_MAX || pos + len > bytes.len() {
            break;
        }
        let payload = &bytes[pos..pos + len];
        if crc32c_fast(payload) != crc {
            break;
        }
        let Some(rec) = journal_decode_update_record(payload) else {
            break;
        };
        out.push(rec);
        pos += len;
    }
    out
}

/// Verify one journal-referenced patch file (present, length + CRC
/// agree with the journal pointer) before roll-forward flips.
fn validate_update_journal_patch(partition_root: &Path, pointer: &UpdatedPointer) -> Result<()> {
    let path = pointer.patch_path(partition_root);
    // #435 round 2: complete a crash-interrupted staged rename
    // (journal durable, rename not yet run) before validating.
    if !path.is_file()
        && partition_root
            .join(updated_patch_staging_name(pointer.txid))
            .is_file()
    {
        rename_staged_updated_patch_file(partition_root, pointer.txid)?;
    }
    let bytes = fs::read(&path).map_err(|e| {
        if e.kind() == std::io::ErrorKind::NotFound {
            updated_corrupt(format!(
                "UPDATE journal commit for tx {} references missing patch file {} \
                 (partition {})",
                pointer.txid,
                path.display(),
                partition_root.display()
            ))
        } else {
            Error::Io(e)
        }
    })?;
    if bytes.len() as u64 != pointer.file_len || crc32c_fast(&bytes) != pointer.crc32c {
        return Err(updated_corrupt(format!(
            "UPDATE journal commit for tx {} patch file {} length/CRC mismatch",
            pointer.txid,
            path.display()
        )));
    }
    Ok(())
}

/// Standalone UPDATE journal recovery (UPDATE design §6), run by
/// `Database::recover_all` after DELETE-journal roll-forward: each
/// `<root>/.tx/update-<txid>` COMMIT journal flips its partitions'
/// `.updated` pointers idempotently, after every referenced patch
/// file is verified. Torn journals are deleted (nothing was durable).
pub(crate) fn recover_update_journals(root: &Path) -> Result<()> {
    let tx_dir = root.join(".tx");
    let Ok(entries) = fs::read_dir(&tx_dir) else {
        return Ok(());
    };
    let mut journals: Vec<(u64, PathBuf)> = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(rest) = name.strip_prefix("update-") else {
            continue;
        };
        if let Ok(txid) = rest.parse::<u64>() {
            journals.push((txid, entry.path()));
        }
    }
    journals.sort_by_key(|(txid, _)| *txid);
    for (txid, path) in journals {
        let bytes = fs::read(&path)?;
        let records = journal_parse_update(&bytes);
        let commit = records.iter().rev().find(|r| r.txid == txid).cloned();
        if let Some(commit) = commit {
            for part in &commit.partitions {
                let part_root =
                    crate::tiering::date_root_on_disk(root, part.date)?.join(&commit.table);
                if !part_root.is_dir() {
                    return Err(Error::CorruptColumnFile(format!(
                        "UPDATE journal commit for tx {txid} ({table} {date}): \
                         partition directory {} missing (external damage)",
                        part_root.display(),
                        table = commit.table,
                        date = part.date
                    )));
                }
                validate_update_journal_patch(&part_root, &part.pointer)?;
            }
            for part in &commit.partitions {
                let part_root =
                    crate::tiering::date_root_on_disk(root, part.date)?.join(&commit.table);
                let existing = UpdatedPointer::read_from(&part_root).ok().flatten();
                if existing.as_ref() != Some(&part.pointer) {
                    part.pointer.write_atomic(&part_root)?;
                }
            }
        }
        let _ = fs::remove_file(&path);
        sync_dir_best_effort(&tx_dir);
    }
    Ok(())
}

/// Whether the live generation was written by an ALTER that carried
/// UPDATE overlays over (its `.alter-complete` marker says so).
fn alter_keeps_updated(partition_root: &Path) -> bool {
    fs::read_to_string(resolve_storage_dir(partition_root).join(".alter-complete"))
        .is_ok_and(|marker| marker.lines().any(|line| line.trim() == "carry_updated=1"))
}

/// Pointer validation + inert/orphan GC for one partition's
/// `.updated` overlay, run by `Database::recover_all` mirroring
/// [`recover_deleted_pointers`]: an ALTER that carried the overlay
/// rebinds the pointer to the new generation/layout and continues;
/// a stale pointer is inert (GC'd with its patch file); a live
/// pointer is fully validated (hard error on any mismatch); orphan
/// `.upd-*` files are removed.
pub(crate) fn recover_updated_pointers(partition_root: &Path, schema: &[ColumnDef]) -> Result<()> {
    let mut pointer = UpdatedPointer::read_from(partition_root)?;
    let live_gen = live_generation_name(partition_root);
    let layout = current_layout_desc(partition_root)?;
    let physical_rows = live_partition_rows(partition_root, schema) as u64;
    let mut keep_txid: Option<u64> = None;
    if let Some(ptr) = pointer.as_mut() {
        if (ptr.gen_name != live_gen || ptr.layout != layout) && alter_keeps_updated(partition_root)
        {
            ptr.gen_name = live_gen.clone();
            ptr.layout = layout;
            ptr.write_atomic(partition_root)?;
        }
    }
    if let Some(ptr) = pointer {
        if ptr.gen_name != live_gen || ptr.layout != layout {
            let _ = fs::remove_file(partition_root.join(UPDATED_POINTER_FILE));
            let _ = fs::remove_file(ptr.patch_path(partition_root));
        } else if ptr.snapshot_end > physical_rows && wal_present(partition_root) {
            // Deferred to WAL replay (see `wal_present`).
            keep_txid = Some(ptr.txid);
        } else {
            let bytes = fs::read(ptr.patch_path(partition_root)).map_err(|e| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    updated_corrupt(format!(
                        "tx {} patch file {} missing for live pointer in generation {live_gen} \
                         (partition {})",
                        ptr.txid,
                        updated_patch_file_name(ptr.txid),
                        partition_root.display()
                    ))
                } else {
                    Error::Io(e)
                }
            })?;
            match validate_updated_pointer(&ptr, &bytes, &live_gen, &layout, physical_rows)? {
                UpdatedPointerState::Live => {
                    // Full structural validation (decode + schema).
                    let patches = decode_updated_patches(&bytes, ptr.snapshot_end)?;
                    if patches.len() as u64 != ptr.patch_count {
                        return Err(updated_corrupt(format!(
                            "tx {} patch file holds {} patches but pointer patch_count is {}",
                            ptr.txid,
                            patches.len(),
                            ptr.patch_count
                        )));
                    }
                    validate_updated_patches_against_schema(&patches, schema)?;
                    keep_txid = Some(ptr.txid);
                }
                UpdatedPointerState::InertGenMismatch
                | UpdatedPointerState::InertLayoutMismatch => {
                    unreachable!("gen/layout were just re-checked above");
                }
            }
        }
    }
    // Orphan GC: staging temp pointers and every patch file no live
    // pointer references.
    let Ok(entries) = fs::read_dir(partition_root) else {
        return Ok(());
    };
    let mut removed_any = false;
    for entry in entries.flatten() {
        let Some(name) = entry.file_name().into_string().ok() else {
            continue;
        };
        let mut remove = name == ".updated.tmp";
        if let Some(rest) = name.strip_prefix(".upd-") {
            if let Some(txid_s) = rest.strip_suffix(".bin.tmp") {
                remove |= txid_s.parse::<u64>().is_ok();
            } else if let Some(txid_s) = rest.strip_suffix(".bin") {
                if let Ok(txid) = txid_s.parse::<u64>() {
                    remove |= keep_txid != Some(txid);
                }
            }
        }
        if remove {
            let _ = fs::remove_file(entry.path());
            removed_any = true;
        }
    }
    if removed_any {
        sync_dir_best_effort(partition_root);
    }
    Ok(())
}

/// Runtime inert-overlay GC after a generation/layout publish (seal,
/// vacuum, or a torn-publish heal).
///
/// [`recover_deleted_pointers`] / [`recover_updated_pointers`] are
/// recovery-only: they validate live pointers and hard-error on
/// corruption. The publish paths run on live partitions and must
/// never fail here; they only need to make sure a pointer bound to
/// the pre-publish generation/layout (inert after the flip) cannot
/// stay on disk as a stale overlay. An ALTER-carry marker rebinds
/// such a pointer instead of dropping it; anything else stale is
/// removed together with the bitmap/patch file it names, and every
/// unreferenced `.del-*` / `.upd-*` artifact is GC'd. A read/parse
/// failure of a pointer leaves that overlay family untouched for
/// recovery to report; `clean_temps` controls removal of staging
/// `.tmp` files independently of pointer GC.
///
/// #435 lock contract (round 2 — INSERTs have priority, review
/// #437): the whole sweep (pointer reads, keep-set, directory
/// unlink) runs under the partition's writer guard
/// ([`writer_guard_entry`], reentrant, so the seal/vacuum callers
/// that already hold it are unaffected). Publishers do the
/// expensive work — column flush/sync and artifact staging writes
/// (`.tmp` + fsync) — OUTSIDE every lock, exactly as before this
/// fix, and take the writer guard only for the brief
/// artifact-rename → pointer-flip window
/// ([`publish_staged_deleted_bitmap`] /
/// [`publish_staged_updated_patch_file`] + `pointer.write_atomic`).
/// Why the sweep then cannot delete a written-but-not-yet-flipped
/// artifact: the final artifact name only appears at the rename,
/// which runs under the writer guard, and the guard is held
/// continuously until the pointer flip rename completes. The sweep
/// holds the same guard across its pointer read and unlink, so it
/// either runs entirely before the publisher's rename (the final
/// name does not exist yet; a staging `.tmp` it may unlink is
/// harmless — the publisher re-stages from its in-memory bytes
/// under the guard) or entirely after the flip (its pointer read
/// then names the new artifact and keeps it). Lock order (never
/// inverted; see [`WriterGuardEntry`]): tier write guards / delete
/// -> commit -> seal_publish -> publish_gate -> writers ->
/// writer_guard. The writer guard is innermost and is released
/// before the publish-gate hold; nothing under it may take any of
/// those locks.
pub(crate) fn gc_inert_overlay_artifacts(partition_root: &Path, clean_temps: bool) {
    let _writer_entry = writer_guard_entry(partition_root);
    let _writer_guard = _writer_entry.mutex.lock();
    let mut gc_deleted = true;
    let mut gc_updated = true;
    let mut keep_deleted: Option<u64> = None;
    let mut keep_updated: Option<u64> = None;
    let mut removed_any = false;

    let live = current_layout_desc(partition_root)
        .ok()
        .map(|layout| (live_generation_name(partition_root), layout));
    if let Some((live_gen, layout)) = &live {
        // `.deleted` family.
        match DeletedPointer::read_from(partition_root) {
            Ok(Some(mut ptr)) => {
                if ptr.gen_name != *live_gen || ptr.layout != *layout {
                    if alter_keeps_deleted(partition_root) {
                        ptr.gen_name = live_gen.clone();
                        ptr.layout = *layout;
                        if ptr.write_atomic(partition_root).is_ok() {
                            keep_deleted = Some(ptr.txid);
                        } else {
                            gc_deleted = false;
                        }
                    } else if fs::remove_file(partition_root.join(DELETED_POINTER_FILE)).is_ok() {
                        removed_any = true;
                        if ptr.bitmap_len != 0
                            && fs::remove_file(ptr.bitmap_path(partition_root)).is_ok()
                        {
                            removed_any = true;
                        }
                    } else {
                        // Pointer removal failed: never delete its bitmap
                        // while the pointer still names it (a pointer must
                        // never outlive its artifact). Protect it from the
                        // orphan sweep and leave recovery to report.
                        gc_deleted = false;
                        keep_deleted = Some(ptr.txid);
                    }
                } else {
                    keep_deleted = Some(ptr.txid);
                }
            }
            Ok(None) => {}
            Err(_) => gc_deleted = false,
        }
        // `.updated` family.
        match UpdatedPointer::read_from(partition_root) {
            Ok(Some(mut ptr)) => {
                if ptr.gen_name != *live_gen || ptr.layout != *layout {
                    if alter_keeps_updated(partition_root) {
                        ptr.gen_name = live_gen.clone();
                        ptr.layout = *layout;
                        if ptr.write_atomic(partition_root).is_ok() {
                            keep_updated = Some(ptr.txid);
                        } else {
                            gc_updated = false;
                        }
                    } else if fs::remove_file(partition_root.join(UPDATED_POINTER_FILE)).is_ok() {
                        removed_any = true;
                        if fs::remove_file(ptr.patch_path(partition_root)).is_ok() {
                            removed_any = true;
                        }
                    } else {
                        gc_updated = false;
                        keep_updated = Some(ptr.txid);
                    }
                } else {
                    keep_updated = Some(ptr.txid);
                }
            }
            Ok(None) => {}
            Err(_) => gc_updated = false,
        }
    } else {
        // No readable live descriptor: do not judge pointers inert.
        gc_deleted = false;
        gc_updated = false;
    }

    #[cfg(any(test, feature = "fault-inject"))]
    run_overlay_gc_pause_hook(partition_root);
    let Ok(entries) = fs::read_dir(partition_root) else {
        if removed_any {
            sync_dir_best_effort(partition_root);
        }
        return;
    };
    for entry in entries.flatten() {
        let Some(name) = entry.file_name().into_string().ok() else {
            continue;
        };
        let mut remove = clean_temps && (name == ".deleted.tmp" || name == ".updated.tmp");
        if let Some(rest) = name.strip_prefix(".del-") {
            if let Some(txid_s) = rest.strip_suffix(".bm.tmp") {
                remove |= clean_temps && txid_s.parse::<u64>().is_ok();
            } else if let Some(txid_s) = rest.strip_suffix(".bm") {
                if let Ok(txid) = txid_s.parse::<u64>() {
                    remove |= gc_deleted && keep_deleted != Some(txid);
                }
            }
        } else if let Some(rest) = name.strip_prefix(".upd-") {
            if let Some(txid_s) = rest.strip_suffix(".bin.tmp") {
                remove |= clean_temps && txid_s.parse::<u64>().is_ok();
            } else if let Some(txid_s) = rest.strip_suffix(".bin") {
                if let Ok(txid) = txid_s.parse::<u64>() {
                    remove |= gc_updated && keep_updated != Some(txid);
                }
            }
        }
        if remove && fs::remove_file(entry.path()).is_ok() {
            removed_any = true;
        }
    }
    if removed_any {
        sync_dir_best_effort(partition_root);
    }
}

/// Generation-directory cleanup under a partition root, with F-10
/// orphan adoption. Called by recovery only (no live mmaps are
/// held then by contract); deletion failures are ignored —
/// leftovers are harmless and retried next recovery.
///
/// Adoption rule: a `CURRENT` rename can revert under power loss
/// (its dir fsync is the commit point, but older flips may have
/// been best-effort), resurrecting the previous generation while
/// acked appends live in the newer one. Deleting that newer
/// complete generation would destroy acked rows by recovery
/// itself, so when `schema` is known, the newest strictly-newer
/// *complete* generation (every column file present, whole
/// elements, all columns agreeing on a row count at least the
/// live generation's) is adopted via `flip_current` instead of
/// deleted. Generations that cannot be proven superseded are
/// kept: anything newer than live that is complete but not
/// adopted (e.g. fewer rows than live — the live generation may
/// have rolled back), and everything newer when `schema` is
/// unknown. Provably superseded generations (older than live)
/// and torn never-flipped newer generations (incomplete, when
/// the schema is known) are removed, as are leftover seal temp
/// directories.
///
/// Returns `true` when adoption flipped `CURRENT` (so recovery
/// must recompute row counts from the adopted storage). On
/// adoption the root `.attrs` is discarded: it described the
/// previous generation, and the adopted body's sorted flag /
/// cluster line are recomputed (or restored from its `.parted`)
/// by the recovery pass that follows.
pub fn cleanup_partition_generations(
    partition_root: &Path,
    schema: Option<&[ColumnDef]>,
) -> Result<bool> {
    fn gen_num(name: &str) -> Option<u64> {
        name.strip_prefix("gen-")?.parse().ok()
    }
    fn complete_rows(dir: &Path, schema: &[ColumnDef]) -> Option<usize> {
        if schema.is_empty() {
            return None;
        }
        // Compressed generation: completeness is the manifest rows
        // plus every RAW column file at exactly that length (encoded
        // columns have no raw file by design). This lets orphan
        // adoption recognise a flipped-then-crashed compress gen.
        if let Ok(Some(plan)) = CompressionPlan::load(dir, schema) {
            for (idx, def) in schema.iter().enumerate() {
                if plan.is_encoded(idx) {
                    let cz = dir.join(crate::compress::cz_file_name(&def.name));
                    if !cz.is_file() {
                        return None;
                    }
                    continue;
                }
                let meta = fs::metadata(dir.join(&def.name)).ok()?;
                if def.is_var_blob_storage() {
                    if plan.rows > 0 && meta.len() != (plan.rows + 1) * 8 {
                        return None;
                    }
                } else {
                    let width = def.width() as u64;
                    if width == 0 || meta.len() != plan.rows * width {
                        return None;
                    }
                }
            }
            return Some(plan.rows_usize());
        }
        let mut rows: Option<usize> = None;
        for def in schema {
            let meta = fs::metadata(dir.join(&def.name)).ok()?;
            let r = if def.is_var_blob_storage() {
                if meta.len() % 8 != 0 {
                    return None;
                }
                (meta.len() / 8).saturating_sub(1) as usize
            } else {
                let width = def.width() as u64;
                if width == 0 || meta.len() % width != 0 {
                    return None;
                }
                (meta.len() / width) as usize
            };
            match rows {
                None => rows = Some(r),
                Some(prev) if prev == r => {}
                Some(_) => return None,
            }
        }
        rows
    }

    // Writer guard (#274 audit): held across the live-generation
    // resolution, any orphan adoption flip, and the superseded/torn
    // generation deletions below, so the cleanup cannot delete the
    // generation a concurrent append/truncate is writing to (or
    // adopt over one being cut). Callers are startup recovery
    // (uncontended; reentrant when recovery already holds it).
    // Lock order (#286 audit): leaf — no `writers` lock is taken
    // after the guard here or in the flip/delete helpers below
    // (their guard entries are reentrant re-entries).
    let writer_guard = writer_guard_entry(partition_root);
    let _writer_guard_lock = writer_guard.mutex.lock();
    let live = resolve_storage_dir(partition_root);
    let live_name = live
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default()
        .to_string();
    let live_num = gen_num(&live_name).unwrap_or(0);
    let Ok(entries) = fs::read_dir(partition_root) else {
        return Ok(false);
    };
    let mut gens: Vec<(u64, String, PathBuf)> = Vec::new();
    let mut seal_tmps: Vec<PathBuf> = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let Some(name) = entry.file_name().into_string().ok() else {
            continue;
        };
        if name.starts_with(".seal-")
            || name.starts_with(".compress-tmp-")
            || name.starts_with(".compress-patched-")
            || name.starts_with(".alter-decoded-")
            || name.starts_with(".seal-decoded-")
            || name.starts_with(".vacuum-tmp-")
            || name.starts_with(".vacuum-decoded-")
        {
            seal_tmps.push(path);
        } else if is_generation_name(&name) {
            if let Some(n) = gen_num(&name) {
                gens.push((n, name, path));
            }
        }
    }

    let mut adopted = false;
    let mut effective_live_num = live_num;
    let mut effective_live_name = live_name.clone();
    if let Some(schema) = schema {
        let live_rows = live_partition_rows(partition_root, schema);
        let mut newer: Vec<&(u64, String, PathBuf)> =
            gens.iter().filter(|(n, _, _)| *n > live_num).collect();
        newer.sort_by_key(|(n, _, _)| std::cmp::Reverse(*n));
        for (num, name, path) in newer {
            let Some(rows) = complete_rows(path, schema) else {
                continue;
            };
            if rows < live_rows {
                continue;
            }
            match flip_current(partition_root, name) {
                Ok(()) => adopted = true,
                // A dir-sync failure after the rename still leaves
                // CURRENT naming the candidate in the current
                // view; treat the flip as effective (the error is
                // surfaced by the flip's own callers elsewhere —
                // here recovery recomputes from the adopted
                // generation either way).
                Err(_) => adopted = resolve_storage_dir(partition_root) == *path,
            }
            if adopted {
                effective_live_num = *num;
                effective_live_name = name.clone();
                // The stored flags described the superseded generation.
                // Discard them durably before recovery trusts any flag:
                // an unsynced removal could revert on power loss and
                // leave a stale sorted flag over the adopted body (F-06).
                let attrs = partition_root.join(".attrs");
                if attrs.exists() {
                    fs::remove_file(&attrs)?;
                    sync_dir(partition_root)?;
                }
            }
            break;
        }
    }

    for (num, name, path) in &gens {
        if *name == effective_live_name {
            continue;
        }
        let superseded = if *num < effective_live_num {
            true
        } else if *num > effective_live_num {
            // Newer than live and not adopted above: remove torn,
            // never-flipped generations, and complete-but-SHRUNK
            // ones (a vacuum/seal-filter publish that renamed its
            // generation into place but crashed before the CURRENT
            // flip — row count below the live physical count makes
            // it definitively such an orphan, not an adoptable
            // CURRENT-revert heal, whose row count matches live).
            // The old live generation + tombstone pointer still
            // describe the exact pre-flip state, so removing the
            // orphan changes no reads — it only stops the leak.
            match schema {
                Some(schema) => complete_rows(path, schema)
                    .is_none_or(|rows| rows < live_partition_rows(partition_root, schema)),
                None => false,
            }
        } else {
            false
        };
        if superseded {
            let _ = fs::remove_dir_all(path);
        }
    }
    for path in &seal_tmps {
        let _ = fs::remove_dir_all(path);
    }
    Ok(adopted)
}

/// Report from a torn-append recovery pass over one partition directory
/// (see [`recover_partition_dir`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryReport {
    /// Partition directory that was recovered.
    pub path: PathBuf,
    /// Common row count every column was truncated to.
    pub row_count: usize,
    /// Total rows dropped across columns beyond the common row count.
    pub rows_dropped: usize,
    /// Partial-element bytes dropped (file length not a multiple of the
    /// column width) across all column files.
    pub partial_bytes_dropped: usize,
    /// Whether a stale `.attrs` flag disagreeing with the recovered
    /// timestamp column was discarded.
    pub discarded_attrs: bool,
    /// Symbol columns whose stale `<col>.gidx` file was discarded.
    pub discarded_gidx: Vec<String>,
    /// Quarantine files holding cut-off column suffixes: when
    /// recovery truncates more rows than any torn append batch can
    /// explain, the dropped bytes are copied here first (in the
    /// storage directory) instead of being deleted outright.
    pub quarantined_files: Vec<PathBuf>,
    /// Damage that made recovery-on-open skip this partition
    /// entirely (bad `.schema`, a missing/unreadable column file,
    /// …): the partition was left byte-for-byte untouched and this
    /// same error surfaces again on access to the partition.
    /// `Database::recover_all` (and therefore `Database::open`)
    /// collects these instead of failing the whole database: one
    /// damaged partition must never stop the others from opening.
    pub skipped_error: Option<String>,
}

impl RecoveryReport {
    fn empty(path: PathBuf) -> Self {
        RecoveryReport {
            path,
            row_count: 0,
            rows_dropped: 0,
            partial_bytes_dropped: 0,
            discarded_attrs: false,
            discarded_gidx: Vec::new(),
            quarantined_files: Vec::new(),
            skipped_error: None,
        }
    }

    /// Report for a partition recovery skipped because of damage
    /// (see [`RecoveryReport::skipped_error`]): nothing was modified.
    pub(crate) fn skipped(path: PathBuf, error: String) -> Self {
        RecoveryReport {
            skipped_error: Some(error),
            ..RecoveryReport::empty(path)
        }
    }

    /// Whether recovery changed anything on disk.
    pub fn repaired(&self) -> bool {
        self.rows_dropped > 0
            || self.partial_bytes_dropped > 0
            || self.discarded_attrs
            || !self.discarded_gidx.is_empty()
            || !self.quarantined_files.is_empty()
    }
}

/// Rows (summed across columns) beyond which a truncation can no
/// longer be explained by one torn append batch. Every writer in
/// this engine issues statement-sized batches (SQL `INSERT` values
/// lists and COPY chunks are bounded well below this), so dropping
/// more than this many rows means something else went wrong (bad
/// copy, external damage): the cut bytes are then quarantined to
/// `<col>.quarantine-*` files instead of deleted outright. The
/// partition is still truncated to a readable common row count.
const IMPLAUSIBLE_TORN_ROWS: usize = 1_000_000;

/// Copy the suffix of `file_path` starting at byte `from` into a
/// quarantine file beside it and fsync it; returns the new path.
/// Used before destructive truncation of implausible row counts so
/// the bytes survive for manual salvage.
fn quarantine_suffix(file_path: &Path, from: u64) -> Result<PathBuf> {
    use std::io::{Read, Seek, SeekFrom, Write};
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    let name = file_path
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| "col".to_string());
    let dest =
        file_path.with_file_name(format!("{name}.quarantine-{}-{stamp}", std::process::id()));
    let mut src = File::open(file_path)?;
    src.seek(SeekFrom::Start(from))?;
    let mut out = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&dest)?;
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = src.read(&mut buf)?;
        if n == 0 {
            break;
        }
        out.write_all(&buf[..n])?;
    }
    out.sync_all()?;
    drop(out);
    // F-06 (same class, lower impact): journal the quarantine
    // file's directory entry before the truncation it precedes.
    if let Some(parent) = dest.parent() {
        sync_dir(parent)?;
    }
    Ok(dest)
}

/// Rows encoded by a variable numeric offsets file: it holds
/// `rows + 1` little-endian `u64` entries (design §5.4). Torn tails
/// (`len % 8 != 0`) are reported separately so recovery can drop them.
fn var_rows_and_partial(meta_len: u64) -> (usize, usize) {
    let partial = (meta_len % 8) as usize;
    let rows = (meta_len / 8).saturating_sub(1) as usize;
    (rows, partial)
}

/// Rows and dropped tail bytes for one column file at recovery time,
/// dispatching the variable numeric tier to its offset-pair format.
fn column_rows_and_partial(column: &ColumnDef, meta_len: u64) -> (usize, usize) {
    if column.is_var_blob_storage() {
        var_rows_and_partial(meta_len)
    } else {
        let width = column.width() as u64;
        ((meta_len / width) as usize, (meta_len % width) as usize)
    }
}

static TRUNCATE_COW_COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Process-wide registry of live column mappings (#458 speed fix,
/// #470 self-unregistering pins).
///
/// Every `Partition` column mapping (`mmap_for_index`, the
/// variable-numeric offsets/blob pair) is a [`PinnedMmap`] keyed by
/// the file's `(device, inode)` with its mapped length. The mapping
/// owns its pin: the registry holds only a count per
/// `(key, length)`, incremented by [`pin_mapping`] and decremented
/// by `PinnedMmap`'s `Drop` via [`unpin_mapping`], so an entry exists
/// exactly while some `Arc<PinnedMmap>` clone of that mapping lives
/// — a cached cell, a snapshot clone, or a raw mapping a caller is
/// still holding (#464) — and disappears the moment the last clone
/// drops, whichever statement (DROP, TRUNCATE, tier MOVE, VACUUM,
/// COMPRESS, DROP COLUMN, COW rename, follower apply) removed the
/// file. No file, path or DDL hook is involved, so no dead entry can
/// outlive its mapping and no sweep, prune or directory walk exists
/// to miss a shape. A pin tied to the cell alone would silently
/// expire while a held mapping remained; the `Arc<PinnedMmap>` is
/// shared by every holder, so the count covers every holder. A
/// shrink may cut in place — main's O(1) metadata cost — only when
/// the file is singly linked and no registered mapping reaches
/// past the new end; otherwise it pays the COW copy (or fails
/// loudly under ENOSPC, #429).
///
/// Race protocol (no reader/cutter window): both sides serialise
/// on this one mutex, which is a leaf lock (never held across I/O
/// or any other lock, and never held while a `PinnedMmap` drops —
/// the registry stores only counts, so no drop can run under it).
/// * Mapper: `Mmap::map` first, then [`pin_mapping`]. If a cut
///   to `D < len` is in progress the pin is refused (`None`)
///   and the mapper drops the unregistered mapping and retries
///   from a fresh open — it never keeps a mapping past a new end,
///   and an unregistered mapping is never stored.
/// * Cutter (callers hold the writer guard):
///   [`try_begin_in_place_cut`] checks the pins and marks the
///   inode "cutting to `desired`" under the same lock hold, then
///   `set_len`s and [`end_in_place_cut`]s. A pin registered before
///   the mark is seen by the check (→ COW); a pin attempted after
///   the mark conflicts iff it reaches past `desired`. There is
///   no interleaving in which a mapping longer than `desired`
///   survives an in-place cut to `desired`. A cut that races a
///   just-dropped mapping either still sees its count (→ COW,
///   safe) or runs after the unpin, when no reader can touch the
///   pages (`Drop` runs only when no reference or borrowed slice
///   can exist).
///
/// Scope: in-process mappings only (the engine is a single
/// server process; previous-incarnation readers are handles in
/// this process and register like any other). Transient maps
/// under the writer guard (seal-time `cluster::map_column`, the
/// `.attrs` reader) cannot race a cut because the cutter holds
/// the same guard; the checksum audit's blob map registers
/// explicitly. Compressed `.cz` containers are immutable and
/// never cut, so they stay plain `Arc<Mmap>` and are not registered.
type MappingKey = (u64, u64);

/// A column mapping that owns its registry pin (#470).
///
/// The pin is registered by [`pin_mapping`] before this value is
/// stored or read, and removed by `Drop` when the last
/// `Arc<PinnedMmap>` clone drops. Fields are private so no caller
/// can wrap a registered length in a fresh mapping (or vice versa).
struct PinnedMmap {
    map: Mmap,
    key: MappingKey,
}

impl std::ops::Deref for PinnedMmap {
    type Target = Mmap;

    fn deref(&self) -> &Mmap {
        &self.map
    }
}

impl std::fmt::Debug for PinnedMmap {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PinnedMmap")
            .field("len", &self.map.len())
            .field("key", &self.key)
            .finish()
    }
}

impl Drop for PinnedMmap {
    fn drop(&mut self) {
        unpin_mapping(self.key, self.map.len() as u64);
    }
}

#[cfg(unix)]
#[derive(Default)]
struct MappingRegistry {
    /// Live pin counts per inode: mapped length -> number of live
    /// `PinnedMmap` values. An entry is removed by the matching
    /// `Drop`, so counts are exact at all times (no dead entries).
    pins: HashMap<MappingKey, BTreeMap<u64, usize>>,
    /// Inodes with an in-place cut in flight: inode -> new length.
    cutting: HashMap<MappingKey, u64>,
}

#[cfg(unix)]
static MAPPING_REGISTRY: OnceLock<Mutex<MappingRegistry>> = OnceLock::new();

#[cfg(unix)]
fn mapping_registry() -> &'static Mutex<MappingRegistry> {
    MAPPING_REGISTRY.get_or_init(|| Mutex::new(MappingRegistry::default()))
}

/// `(device, inode)` identity of a file's metadata (dummy `(0, 0)`
/// off Unix, where the registry is inert and cuts always COW).
fn mapping_key(meta: &fs::Metadata) -> MappingKey {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        (meta.dev(), meta.ino())
    }
    #[cfg(not(unix))]
    {
        let _ = meta;
        (0, 0)
    }
}

/// Wrap `map` in a [`PinnedMmap`] and register its pin under `key`
/// at the mapped length, unless an in-place cut to below that
/// length is in flight for that inode (then `None`: the caller
/// drops the unregistered mapping — `map` drops inside this call —
/// and retries from a fresh open). Identity must come from the
/// opened file descriptor, never from pre-open path metadata (#464).
/// Off Unix the registry is inert and this always succeeds.
fn pin_mapping(map: Mmap, key: MappingKey) -> Option<PinnedMmap> {
    #[cfg(unix)]
    {
        let len = map.len() as u64;
        let mut reg = crate::lock(mapping_registry());
        if let Some(&cutting_to) = reg.cutting.get(&key) {
            if cutting_to < len {
                return None;
            }
        }
        *reg.pins.entry(key).or_default().entry(len).or_insert(0) += 1;
    }
    #[cfg(not(unix))]
    let _ = key;
    Some(PinnedMmap { map, key })
}

/// Remove one pin registered by [`pin_mapping`]; called only from
/// `PinnedMmap::drop`, never while the registry lock is held by the
/// dropping thread (the registry holds no mapping references, so no
/// `Drop` can run under its lock). Removes the length at count 0
/// and the key when its length map empties. Inert off Unix.
fn unpin_mapping(key: MappingKey, len: u64) {
    #[cfg(unix)]
    {
        let mut reg = crate::lock(mapping_registry());
        if let Some(lens) = reg.pins.get_mut(&key) {
            match lens.get_mut(&len) {
                Some(count) if *count > 1 => *count -= 1,
                Some(_) => {
                    lens.remove(&len);
                    if lens.is_empty() {
                        reg.pins.remove(&key);
                    }
                }
                None => {}
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = (key, len);
    }
}

/// Whether any live registered mapping of `key` reaches past
/// `desired` (checked and, on success, marked atomically by
/// [`try_begin_in_place_cut`]; this helper is the read-only half
/// used by tests).
#[cfg(unix)]
#[allow(dead_code)] // read-only half of the atomic check; tests assert on it
fn mapping_pinned_beyond(key: MappingKey, desired: u64) -> bool {
    let reg = crate::lock(mapping_registry());
    reg.pins
        .get(&key)
        .and_then(|lens| lens.keys().next_back())
        .is_some_and(|&max| max > desired)
}

#[cfg(not(unix))]
fn mapping_pinned_beyond(_key: MappingKey, _desired: u64) -> bool {
    false
}

/// Total live pin count for `key` (0 when the inode has no entry).
/// Test-only: production paths never need to inspect exact counts.
#[cfg(test)]
fn mapping_pin_count(key: MappingKey) -> usize {
    #[cfg(unix)]
    {
        let reg = crate::lock(mapping_registry());
        reg.pins.get(&key).map_or(0, |lens| lens.values().sum())
    }
    #[cfg(not(unix))]
    {
        let _ = key;
        0
    }
}

/// Atomically: if no live mapping of `key` reaches past `desired`,
/// mark an in-place cut to `desired` in flight and return `true`
/// (the caller must [`end_in_place_cut`] after the `set_len` +
/// sync). Otherwise return `false` and the caller COWs.
#[cfg(unix)]
fn try_begin_in_place_cut(key: MappingKey, desired: u64) -> bool {
    let mut reg = crate::lock(mapping_registry());
    let pinned_beyond = reg
        .pins
        .get(&key)
        .and_then(|lens| lens.keys().next_back())
        .is_some_and(|&max| max > desired);
    if pinned_beyond {
        return false;
    }
    reg.cutting.insert(key, desired);
    true
}

#[cfg(not(unix))]
fn try_begin_in_place_cut(_key: MappingKey, _desired: u64) -> bool {
    false
}

#[cfg(unix)]
fn end_in_place_cut(key: MappingKey) {
    crate::lock(mapping_registry()).cutting.remove(&key);
}

#[cfg(not(unix))]
fn end_in_place_cut(_key: MappingKey) {}

/// Cut a column file to exactly `desired` bytes with a sync (#420 /
/// #397 Step 1c boot cut; #428/#429 closure).
///
/// Shrinking is copy-on-write: the surviving prefix is materialised
/// as a fresh inode (reflink clone where the filesystem offers one,
/// byte copy otherwise), fsynced, renamed over the name and the
/// directory synced, so a pinned snapshot mmap — including one from
/// a previous engine incarnation in this process — keeps the old
/// inode and stays readable across the cut instead of SIGBUSing on
/// an in-place `set_len` (#420). Two further shapes:
///
/// * **Hardlinks (#428 + #420 second half).** Every other name of
///   the same inode under the partition root (staged generations
///   built by `link_or_copy`, `gen-*` dirs) is cut to the same
///   length first, each by its own COW rename: the sibling then
///   agrees with the live file, so generation cleanup/adoption can
///   never resurrect the cut rows from a still-full sibling, and no
///   name of the old inode is shortened in place under a pinned
///   mmap. Callers hold the writer guard, so no new link appears
///   mid-cut; a retry after a partial failure re-derives the
///   remaining names (already-cut siblings carry a fresh inode and
///   no longer match the live identity).
/// * **ENOSPC / EFBIG (#429).** A reflink clone shares extents and
///   needs no free data blocks, so the cut completes space-free
///   where the filesystem supports it (xfs/btrfs). Where neither
///   clone nor copy can materialise the prefix (ext4 under a full
///   disk), the cut fails loudly with the file unchanged — never
///   the previous in-place fallback, which traded the rollback for
///   a SIGBUS in any pinned reader, and never a silent keep-long,
///   which would resurrect rolled-back rows at the next recovery.
///   The loud error lets the caller poison/mark-dirty and boot
///   recovery retry the cut when space returns. A cut to zero
///   needs no data copy at all (empty temp rename).
///
/// Growing (zero-fill extension of a partial torn row) stays
/// in-place: extending an inode cannot strand a mapping. Callers
/// hold the writer guard; no live writer exists for the file.
///
/// Fast path (#458): a singly-linked file that no live registered
/// mapping reaches past `desired` is also cut in place — the check
/// and the `set_len` run under the caller's writer guard with the
/// registry mark held across both (see [`MappingRegistry`]), so a
/// concurrent first-time mapper either pins before the check
/// (→ COW below) or conflicts and retries after the cut. The copy
/// is paid only when a pin or a hardlink actually requires it;
/// on ENOSPC the unpinned in-place cut needs no free space at all,
/// which also completes the #429 rollback shape whenever nothing
/// is pinned.
pub(crate) fn cut_column_file_to_len(file_path: &Path, desired: u64) -> Result<()> {
    let meta = fs::metadata(file_path)?;
    if meta.len() == desired {
        return Ok(());
    }
    if desired > meta.len() {
        let file = OpenOptions::new().write(true).open(file_path)?;
        file.set_len(desired)?;
        file.sync_all()?;
        return Ok(());
    }
    // Fast path (#458): singly linked, nothing pinned past the new
    // end -> in-place metadata cut at main's cost.
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        if meta.nlink() == 1 {
            let key = (meta.dev(), meta.ino());
            if try_begin_in_place_cut(key, desired) {
                let step: Result<()> = (|| {
                    let file = OpenOptions::new().write(true).open(file_path)?;
                    file.set_len(desired)?;
                    file.sync_all()?;
                    Ok(())
                })();
                end_in_place_cut(key);
                return step;
            }
        }
    }
    // Shrink: every hardlinked sibling name first (each gets its
    // own COW inode at `desired`), the live name last. A failure
    // stops before the live name is touched and propagates loudly.
    let mut names = cut_sibling_names(file_path, &meta);
    names.push(file_path.to_path_buf());
    for name in &names {
        cow_cut_one_name(name, desired)?;
    }
    Ok(())
}

/// Every other name of `file_path`'s inode under the partition root:
/// the storage dir itself plus each immediate subdir of the root
/// (`gen-*`, `.alter-tmp-*`, `.seal-*`, … staging shapes), filtered
/// by device+inode identity and the same basename. Empty on
/// non-Unix targets and for singly-linked files.
#[cfg(unix)]
fn cut_sibling_names(file_path: &Path, meta: &fs::Metadata) -> Vec<PathBuf> {
    use std::os::unix::fs::MetadataExt as _;
    if meta.nlink() <= 1 {
        return Vec::new();
    }
    let identity = (meta.dev(), meta.ino());
    let Some(base) = file_path.file_name() else {
        return Vec::new();
    };
    let Some(storage) = file_path.parent() else {
        return Vec::new();
    };
    let storage_name = storage
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default();
    let root: &Path = if is_generation_name(storage_name) || storage_name.starts_with('.') {
        storage.parent().unwrap_or(storage)
    } else {
        storage
    };
    let mut dirs: Vec<PathBuf> = vec![root.to_path_buf()];
    if let Ok(rd) = fs::read_dir(root) {
        for entry in rd.flatten() {
            if entry.file_type().is_ok_and(|t| t.is_dir()) {
                dirs.push(entry.path());
            }
        }
    }
    let mut out = Vec::new();
    for dir in dirs {
        let cand = dir.join(base);
        if cand == file_path {
            continue;
        }
        if let Ok(m) = fs::metadata(&cand) {
            if m.is_file() && (m.dev(), m.ino()) == identity {
                out.push(cand);
            }
        }
    }
    out
}

#[cfg(not(unix))]
fn cut_sibling_names(_file_path: &Path, _meta: &fs::Metadata) -> Vec<PathBuf> {
    Vec::new()
}

/// Materialise `tmp_path` as a reflink clone of `src_path` truncated
/// to `desired` bytes and fsynced. `Ok(true)` when the clone landed;
/// `Ok(false)` when the filesystem refuses cloning (the caller then
/// byte-copies). Space-free where supported (#429 ENOSPC shape).
#[cfg(target_os = "linux")]
fn reflink_clone_prefix(src_path: &Path, tmp_path: &Path, desired: u64) -> Result<bool> {
    use std::os::unix::io::AsRawFd as _;
    let src = File::open(src_path)?;
    let dst = File::create(tmp_path)?;
    let rc = unsafe { libc::ioctl(dst.as_raw_fd(), libc::FICLONE, src.as_raw_fd()) };
    if rc != 0 {
        return Ok(false);
    }
    dst.set_len(desired)?;
    dst.sync_all()?;
    Ok(true)
}

#[cfg(not(target_os = "linux"))]
fn reflink_clone_prefix(_src_path: &Path, _tmp_path: &Path, _desired: u64) -> Result<bool> {
    Ok(false)
}

/// COW-cut one name of a column file to `desired` bytes: build the
/// replacement inode beside it (reflink clone, else prefix copy),
/// fsync, rename over the name, sync the directory. Any failure
/// removes the temp and propagates — no in-place fallback (#429).
fn cow_cut_one_name(file_path: &Path, desired: u64) -> Result<()> {
    use std::io::{Read, Write};
    let dir = file_path.parent().unwrap_or_else(|| Path::new("."));
    let file_name = file_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("column");
    let tmp_name = format!(
        ".{file_name}.truncate-cow-{}-{}",
        std::process::id(),
        TRUNCATE_COW_COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    );
    let tmp_path = dir.join(&tmp_name);
    let cow_result: Result<()> = (|| {
        if desired == 0 {
            let dst = File::create(&tmp_path)?;
            dst.sync_all()?;
            drop(dst);
        } else if reflink_clone_prefix(file_path, &tmp_path, desired)? {
            // Clone already truncated to `desired` and fsynced.
        } else {
            let mut src = File::open(file_path)?;
            let mut dst = OpenOptions::new()
                .write(true)
                .create(true)
                .truncate(true)
                .open(&tmp_path)?;
            let mut remaining = desired;
            let mut buf = vec![0u8; 1024 * 1024];
            while remaining > 0 {
                let want = remaining.min(buf.len() as u64) as usize;
                let n = src.read(&mut buf[..want])?;
                if n == 0 {
                    break;
                }
                dst.write_all(&buf[..n])?;
                remaining -= n as u64;
            }
            if remaining != 0 {
                return Err(Error::CorruptColumnFile(format!(
                    "copy-on-write cut of {} ran short: {remaining} of {desired} bytes unread",
                    file_path.display()
                )));
            }
            dst.sync_all()?;
            drop(dst);
            drop(src);
        }
        fs::rename(&tmp_path, file_path)?;
        sync_dir(dir)?;
        Ok(())
    })();
    if cow_result.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    cow_result
}

/// Byte length a column file must have for `rows` complete rows after
/// recovery (variable numeric keeps `rows + 1` offset entries).
fn column_desired_len(column: &ColumnDef, rows: usize) -> u64 {
    if column.is_var_blob_storage() {
        (rows as u64 + 1).saturating_mul(8)
    } else {
        (rows as u64).saturating_mul(column.width() as u64)
    }
}

/// Byte length of a column's segment file for `rows` values (the
/// offsets file plus its companion blob for the variable tier).
fn column_segment_len(column: &ColumnDef, rows: u64) -> u64 {
    if column.is_var_blob_storage() {
        rows.saturating_add(1).saturating_mul(8)
    } else {
        rows.saturating_mul(column.width() as u64)
    }
}

/// Byte length of a variable numeric blob's live prefix: the value of
/// `offsets[row]` (design §5.4). Used by DELETE / rollback truncation
/// to know where to trim the blob file. The offsets entry must exist
/// and stay within the blob; otherwise the pair is corrupt.
pub(crate) fn var_blob_len_at(offsets_path: &Path, blob_path: &Path, row: u64) -> Result<u64> {
    use std::io::{Read, Seek, SeekFrom};
    let mut file = File::open(offsets_path).map_err(|e| crate::error::io_path(e, offsets_path))?;
    let len = file
        .metadata()
        .map_err(|e| crate::error::io_path(e, offsets_path))?
        .len();
    let need = row
        .checked_add(1)
        .and_then(|n| n.checked_mul(8))
        .ok_or_else(|| Error::CorruptColumnFile("numeric-var offsets row overflow".into()))?;
    if len < need {
        return Err(Error::CorruptColumnFile(format!(
            "{}: numeric-var offsets file ({len} bytes) has no entry for row {row}",
            offsets_path.display()
        )));
    }
    let mut buf = [0u8; 8];
    file.seek(SeekFrom::Start(row * 8))
        .map_err(|e| crate::error::io_path(e, offsets_path))?;
    file.read_exact(&mut buf)
        .map_err(|e| crate::error::io_path(e, offsets_path))?;
    let offset = u64::from_le_bytes(buf);
    let blob_len = fs::metadata(blob_path).map(|m| m.len()).unwrap_or(0);
    if offset > blob_len {
        return Err(Error::CorruptColumnFile(format!(
            "{}: numeric-var offset {offset} exceeds blob length {blob_len}",
            offsets_path.display()
        )));
    }
    Ok(offset)
}

/// #381: largest row count a torn var pair can honestly claim:
/// offsets entries must start at 0, be non-decreasing, and every
/// entry `offsets[r]` (r rows kept) must fit inside the blob.
/// Streaming; used ONLY on torn shapes (see
/// [`apply_var_effective_rows`]), never on the healthy open path.
fn var_effective_rows(offsets_path: &Path, blob_path: &Path) -> usize {
    use std::io::Read as _;
    let blob_len = fs::metadata(blob_path).map(|m| m.len()).unwrap_or(0);
    let Ok(mut file) = File::open(offsets_path) else {
        return 0;
    };
    let mut prev: u64 = 0;
    let mut idx: u64 = 0;
    let mut buf = [0u8; 8];
    loop {
        if file.read_exact(&mut buf).is_err() {
            // EOF (clean or mid-entry): entries completed so far.
            return idx.saturating_sub(1) as usize;
        }
        let entry = u64::from_le_bytes(buf);
        if idx == 0 {
            if entry != 0 {
                return 0;
            }
        } else if entry < prev || entry > blob_len {
            return (idx - 1) as usize;
        }
        prev = entry;
        idx += 1;
    }
}

/// #381: fold var-blob reality into recovery's per-column row
/// counts. The length-only snapshot cannot see a blob that is
/// shorter than the offsets claim (a torn append flushed the
/// offsets file but not all blob bytes — the #381 boot-brick
/// shape): recovery then kept every column at the offsets-implied
/// count and left readers facing offsets past the blob end.
/// Healthy partitions (all counts equal and each blob exactly
/// `offsets[rows]` long) skip the scan entirely — the
/// metadata-only fast path is unchanged. Any other shape scans
/// the var offsets and caps that column at its honest prefix;
/// the shared `min_rows` cut then truncates every column (and
/// the blob, to `offsets[min_rows]`) consistently, preserving
/// every acked row whose bytes survived in ALL columns.
fn apply_var_effective_rows(storage: &Path, schema: &[ColumnDef], row_counts: &mut [usize]) {
    let Some(&min_rows) = row_counts.iter().min() else {
        return;
    };
    let all_equal = row_counts.iter().all(|&r| r == min_rows);
    if all_equal {
        let healthy = schema.iter().filter(|c| c.is_var_blob_storage()).all(|c| {
            let offsets_path = storage.join(&c.name);
            let blob_path =
                PathBuf::from(crate::types::var_blob_file_name(&offsets_path.to_string_lossy()));
            let blob_len = fs::metadata(&blob_path).map(|m| m.len()).unwrap_or(0);
            matches!(var_blob_len_at(&offsets_path, &blob_path, min_rows as u64), Ok(v) if v == blob_len)
        });
        if healthy {
            return;
        }
    }
    for (i, column) in schema.iter().enumerate() {
        if !column.is_var_blob_storage() {
            continue;
        }
        let offsets_path = storage.join(&column.name);
        if !offsets_path.exists() {
            continue;
        }
        let blob_path = PathBuf::from(crate::types::var_blob_file_name(
            &offsets_path.to_string_lossy(),
        ));
        let effective = var_effective_rows(&offsets_path, &blob_path);
        row_counts[i] = row_counts[i].min(effective);
    }
}

/// Streaming `is_sorted` over a little-endian i64 file (constant
/// memory, unlike reading the whole column). Returns `None` on any
/// I/O error. Assumes whole elements only (recovery truncates
/// partial tails before calling).
fn is_sorted_i64_file(path: &Path) -> Option<bool> {
    use std::io::Read;
    let mut file = File::open(path).ok()?;
    let mut prev: Option<i64> = None;
    let mut carry: Vec<u8> = Vec::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf).ok()?;
        if n == 0 {
            break;
        }
        carry.extend_from_slice(&buf[..n]);
        let whole = carry.len() / 8 * 8;
        for chunk in carry[..whole].as_chunks::<8>().0 {
            let v = i64::from_le_bytes(*chunk);
            if prev.is_some_and(|p| v < p) {
                return Some(false);
            }
            prev = Some(v);
        }
        carry.drain(..whole);
    }
    Some(true)
}

/// Recover a partition directory from a torn column-by-column append:
/// every column file is truncated first to a whole number of elements
/// (dropping a partial trailing element), then all column files are
/// truncated to the minimum common row count. A `.attrs` sorted flag
/// that disagrees with the recovered timestamp column is discarded, as
/// is any `<col>.gidx` that fails validation against the recovered row
/// count (both regenerate lazily). Returns what was repaired.
///
/// Healthy partitions cost metadata only: no column data is read
/// unless something was actually truncated (see the `.attrs` repair
/// below), so open scales with partition count, not rows.
///
/// Safety invariants (recovery runs on every open, so it must never
/// be the thing that destroys data):
/// * A **missing** column file while any present column file holds
///   bytes is [`Error::CorruptColumnFile`] and *nothing is modified*.
///   Writers create every column file (empty) before writing any
///   data (`Table::open_writer`), and seals publish whole
///   generations atomically, so a torn append can leave files of
///   unequal length but never a missing file beside nonempty ones —
///   that shape means deletion/external damage. (All-present-empty
///   or all-missing is an interrupted partition *creation* and
///   recovers as an empty partition.)
/// * Truncating more than [`IMPLAUSIBLE_TORN_ROWS`] rows cannot be
///   one torn batch either: the cut suffixes are quarantined to
///   `<col>.quarantine-*` files (reported, fsynced) before the
///   truncation, never silently deleted.
///
/// Callers must not hold writers or live mmaps for the partition (a
/// crashed node's writers are gone; [`crate::Table::recover_partition`]
/// drops its writer first). The data-dir writer lock (see
/// `Database::open`) keeps a second process from racing this.
pub fn recover_partition_dir(path: &Path, schema: &[ColumnDef]) -> Result<RecoveryReport> {
    recover_partition_dir_inner(path, schema, true, None)
}

/// Boot-recovery form (#397 Step 1c): the ONLY caller allowed to
/// apply the manifest boot cut. `Database::recover_all` at startup
/// passes `true`; every runtime caller (writer reopen, admin
/// recover, tests) keeps the legacy torn-tail behavior — cutting to
/// a checkpoint-lagged manifest at runtime would destroy rows acked
/// after the certification whose WAL redo only exists at boot.
pub(crate) fn recover_partition_dir_for_boot(
    path: &Path,
    schema: &[ColumnDef],
    cleanup_gens: bool,
    replay_floor: u64,
) -> Result<RecoveryReport> {
    recover_partition_dir_inner(path, schema, cleanup_gens, Some(replay_floor))
}

/// Like [`recover_partition_dir`] but defers superseded-generation
/// cleanup to the caller: `Database::recover_all` runs this form
/// first so a renamed-but-unflipped `NewPartition` generation from
/// a crashed COPY commit is still on disk when journal roll-forward
/// (design §2.4 step 3) looks for it; the caller then runs
/// [`cleanup_partition_generations`] per partition root.
pub(crate) fn recover_partition_dir_deferred_cleanup(
    path: &Path,
    schema: &[ColumnDef],
) -> Result<RecoveryReport> {
    recover_partition_dir_inner(path, schema, false, None)
}

/// Heal the root `.layout` from the descriptor marker a flip
/// writer fsynced INSIDE the new generation before flipping
/// `CURRENT` (vacuum publish). A crash/power loss between the flip
/// and the root `.layout` write (or reverting its rename) leaves a
/// stale root descriptor — epoch/body of the superseded generation,
/// or on a compressed generation a v2 descriptor naming the SOURCE
/// codec_crc — while the marker names the intended descriptor
/// exactly. Returns whether a marker was present (the compressed
/// branch uses it to tell a healable stale descriptor from genuine
/// corruption). No marker (writers that predate the marker, or a
/// legacy root generation) is a no-op.
fn heal_layout_from_generation_marker(path: &Path, storage: &Path) -> Result<bool> {
    if storage == path {
        return Ok(false);
    }
    let Some(marker) = LayoutDesc::read_from(storage)? else {
        return Ok(false);
    };
    if LayoutDesc::read_from(path)? != Some(marker) {
        marker.write_atomic(path)?;
    }
    Ok(true)
}

fn recover_partition_dir_inner(
    path: &Path,
    schema: &[ColumnDef],
    cleanup_gens: bool,
    // `Some(floor)` = boot recovery with that replay floor (the only
    // form applying the manifest boot cut, and only for manifests
    // covering the floor); `None` = runtime legacy recovery.
    replay_floor: Option<u64>,
) -> Result<RecoveryReport> {
    let mut report = RecoveryReport::empty(path.to_path_buf());
    if !path.is_dir() {
        return Ok(report);
    }
    // Writer guard (#274 audit): held across the whole recovery —
    // storage resolution, generation cleanup/adoption, checksum
    // verification and the torn-tail trim — so no generation switch
    // (flip/removal + superseded deletion, all under this guard) can
    // land between the Phase-A snapshot and the trim loop and leave
    // the trim writing to (or silently skipping) a superseded
    // generation. Startup recovery runs uncontended; the live
    // `open_writer` caller already holds the guard (reentrant here,
    // having taken it after `writers`, lock order
    // `tier -> publish_gate -> writers -> writer_guard` unchanged).
    // Nothing inside recovery takes `writers` after the guard.
    let writer_guard = writer_guard_entry(path);
    let _writer_guard_lock = writer_guard.mutex.lock();
    // Variable-tier numeric columns derive their row count from the
    // offsets file (`rows + 1` entries, design §5.4); all other columns
    // divide the file length by their fixed width. Both cases are
    // handled uniformly by `column_rows_and_partial`.
    let mut storage = resolve_storage_dir(path);
    // #397 Step 1c: sweep crash leftovers of boot-cut COW temps in the
    // live generation (an interrupted cut never published: the live
    // file is intact and the redo below re-cuts it).
    if let Ok(rd) = fs::read_dir(&storage) {
        for entry in rd.flatten() {
            let name = entry.file_name();
            if name.to_str().is_some_and(is_truncate_cow_name) {
                let _ = fs::remove_file(entry.path());
            }
        }
    }
    // Descriptor-marker heal (see heal_layout_from_generation_marker):
    // runs before either branch so a flipped-but-unrecorded layout
    // event is exact on every path, compressed or raw.
    let marker_present = heal_layout_from_generation_marker(path, &storage)?;
    // Compressed generation (COMPRESSION §6.3): immutable whole-file
    // state published by the CURRENT flip. Recovery must NEVER run
    // torn-append truncation over it (encoded columns have no raw
    // file; truncating RAW siblings would corrupt the generation).
    // Instead: validate manifest + container CRCs, cross-check RAW
    // siblings against the manifest row count, heal a stale/missing
    // `.layout` to v2 (epoch+1), and hard-error on a v2 codec_crc
    // mismatch. Normal raw recovery below is untouched (I2).
    if let Some(plan) = CompressionPlan::load(&storage, schema)? {
        plan.validate_containers(&storage, schema)?;
        for (idx, column) in schema.iter().enumerate() {
            if plan.is_encoded(idx) {
                continue;
            }
            let file_path = storage.join(&column.name);
            let olen = match fs::metadata(&file_path) {
                Ok(m) => m.len(),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound && plan.rows == 0 => continue,
                Err(e) => return Err(Error::Io(e)),
            };
            if column.is_var_blob_storage() {
                if plan.rows > 0 && olen != (plan.rows + 1) * 8 {
                    return Err(Error::CorruptColumnFile(format!(
                        "{}: numeric-var offsets length {olen} != manifest rows {} (+1 entry) in compressed generation",
                        file_path.display(),
                        plan.rows
                    )));
                }
            } else {
                let width = column.require_fixed_width()? as u64;
                if olen != plan.rows * width {
                    return Err(Error::CorruptColumnFile(format!(
                        "{}: length {olen} != manifest rows {} × width {width} in compressed generation",
                        file_path.display(),
                        plan.rows
                    )));
                }
            }
        }
        // Layout heal / fence: v2 must agree with the live payload;
        // v1/missing (crash between CURRENT flip and `.layout` write
        // in the compress writer) is healed forward deterministically.
        let computed = plan.computed_codec_crc(&storage, schema)?;
        match LayoutDesc::read_from(path)? {
            Some(existing) if existing.codec_crc != 0 => {
                if existing.codec_crc != computed {
                    if marker_present {
                        // The generation's own fsynced marker agrees
                        // with the root descriptor, yet both disagree
                        // with the CRC-validated payload: genuine
                        // corruption, never a guessed descriptor.
                        return Err(Error::CorruptColumnFile(format!(
                            ".layout codec_crc {:08x} != compressed generation {:08x} in {}",
                            existing.codec_crc,
                            computed,
                            path.display()
                        )));
                    }
                    // No marker: the payload above passed container
                    // CRC validation, so a v2 mismatch is a stale
                    // descriptor from a flipped generation whose
                    // `.layout` write was lost (e.g. a compressed
                    // VACUUM flip by a pre-marker writer, killed
                    // between CURRENT and `.layout`). Heal forward
                    // deterministically to the computed descriptor.
                    let mut desc = existing;
                    desc.epoch = desc.epoch.saturating_add(1);
                    desc.codec_crc = computed;
                    desc.write_atomic(path)?;
                }
            }
            existing => {
                let mut desc = match existing {
                    Some(v1) => v1,
                    None => current_layout_desc(path)?,
                };
                desc.epoch = desc.epoch.saturating_add(1);
                desc.codec_crc = computed;
                desc.write_atomic(path)?;
            }
        }
        // #397 Step 1c: a manifest naming THIS compressed generation
        // must agree on rows/codec (no cut ever applies here — the
        // generation is immutable); a stale-generation manifest is a
        // transitional cache and is ignored. All recovery forms
        // (#468): a disagreeing compressed manifest is damage the
        // caller must skip untouched, never a state to truncate into.
        crate::manifest_recovery::verify_compressed_manifest(
            path,
            &storage,
            plan.rows,
            computed,
            replay_floor.unwrap_or(0),
        )?;
        if cleanup_gens {
            // Superseded-generation cleanup runs BEFORE the layout
            // heal above would be wrong order — heal already wrote
            // v2 for the pre-cleanup generation. If cleanup adopted
            // a newer generation, CURRENT moved: re-enter recovery
            // without cleanup (the adopted generation gets its own
            // compressed-branch validation + heal, or the normal
            // path if it is raw). One-shot: the recursive pass
            // passes cleanup_gens=false.
            let adopted = cleanup_partition_generations(path, Some(schema))?;
            if adopted {
                return recover_partition_dir_inner(path, schema, false, replay_floor);
            }
        }
        report.row_count = plan.rows_usize();
        return Ok(report);
    }
    // Phase A (read-only): snapshot column metadata. The missing-file
    // check runs before ANY modification (including generation
    // cleanup) so a corrupt partition is left byte-for-byte intact.
    let mut row_counts: Vec<usize> = Vec::with_capacity(schema.len());
    let mut any_missing = false;
    let mut any_nonempty_present = false;
    for column in schema {
        let file_path = storage.join(&column.name);
        match fs::metadata(&file_path) {
            Ok(meta) => {
                if meta.len() > 0 {
                    any_nonempty_present = true;
                }
                let (rows, partial) = column_rows_and_partial(column, meta.len());
                report.partial_bytes_dropped = report.partial_bytes_dropped.saturating_add(partial);
                row_counts.push(rows);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                any_missing = true;
                row_counts.push(0);
            }
            Err(e) => return Err(Error::Io(e)),
        }
    }
    // #381: a blob shorter than its offsets claim (or non-monotonic
    // offsets from a torn flush) caps the var column at its honest
    // prefix before `min_rows` is derived below.
    apply_var_effective_rows(&storage, schema, &mut row_counts);
    if any_missing && any_nonempty_present {
        return Err(Error::CorruptColumnFile(format!(
            "partition {} has a missing column file beside nonempty columns; \
             refusing recovery (no files modified) — restore the missing file \
             or remove the partition directory",
            path.display()
        )));
    }
    // Phase 7a: drop leftover seal temp dirs / superseded generations,
    // then recover the live generation's column files. `CURRENT`
    // survived (or not) atomically, so the live generation is whole.
    // (Deferred by recover_all until after COPY journal roll-forward;
    // see recover_partition_dir_deferred_cleanup.)
    if cleanup_gens && cleanup_partition_generations(path, Some(schema))? {
        {
            // F-10: a newer complete orphan generation was adopted
            // (CURRENT reverted under the live appends). Phase A's
            // snapshot described the previous generation — redo it
            // against the adopted storage before truncating or
            // repairing anything.
            storage = resolve_storage_dir(path);
            let _ = heal_layout_from_generation_marker(path, &storage)?;
            row_counts.clear();
            any_missing = false;
            any_nonempty_present = false;
            report.partial_bytes_dropped = 0;
            for column in schema {
                let file_path = storage.join(&column.name);
                match fs::metadata(&file_path) {
                    Ok(meta) => {
                        if meta.len() > 0 {
                            any_nonempty_present = true;
                        }
                        let (rows, partial) = column_rows_and_partial(column, meta.len());
                        report.partial_bytes_dropped =
                            report.partial_bytes_dropped.saturating_add(partial);
                        row_counts.push(rows);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        any_missing = true;
                        row_counts.push(0);
                    }
                    Err(e) => return Err(Error::Io(e)),
                }
            }
            apply_var_effective_rows(&storage, schema, &mut row_counts);
            if any_missing && any_nonempty_present {
                return Err(Error::CorruptColumnFile(format!(
                    "partition {} has a missing column file beside nonempty columns; \
                     refusing recovery — restore the missing file \
                     or remove the partition directory",
                    path.display()
                )));
            }
        }
    }
    // #397 Step 1c boot cut (plan §5.2 steps 1–3): classify the
    // partition manifest against the resolved generation + schema
    // BEFORE any truncation modifies files. Strict manifests (same
    // generation, schema pin matches) are verified against their
    // recorded prefix CRCs below and cut to certified lengths;
    // stale-generation/schema manifests contribute only their
    // certified row count. No manifest = legacy torn-tail recovery.
    let boot_cut = match replay_floor {
        Some(floor) => crate::manifest_recovery::prepare_boot_cut(path, &storage, schema, floor)?,
        None => {
            // #468 guard for the legacy/runtime forms: a strict
            // manifest's certified prefix must verify BEFORE any
            // truncation below, so legacy min-length recovery can
            // never silently cut healthy certified columns down to
            // a torn column's length. A short/CRC-diverged prefix
            // refuses here and the caller skips the partition
            // byte-for-byte untouched (heal from a peer or restore
            // is the way out). Stale-generation/stale-schema
            // manifests keep legacy behavior exactly.
            match crate::manifest_recovery::prepare_boot_cut(path, &storage, schema, 0)? {
                Some(cut) if cut.strict => {
                    crate::manifest_recovery::verify_boot_cut_prefix(&cut, &storage, schema)?;
                    None
                }
                _ => None,
            }
        }
    };
    // F3 (durability audit): verify checkpointed column bytes
    // against the `.checksums` sidecar BEFORE any truncation
    // modifies them — a mismatch is genuine corruption of
    // checkpointed state (bit rot), refused loudly with the live
    // files still untouched. No sidecar (pre-F3 directory) reads
    // as unverified and recovery proceeds exactly as before.
    verify_partition_checksums(&storage, schema)?;
    // #388: remember whether a sidecar exists before recovery
    // truncates anything, so a recovery cut can rewrite it
    // (trusted) below instead of leaving a stale longer sidecar
    // that a later checkpoint would have to refuse or bless.
    let sidecar_existed = storage.join(CHECKSUMS_FILE).exists();
    let mut recovery_changed_any = false;
    let torn_min_rows = row_counts.iter().copied().min().unwrap_or(0);
    // #397 Step 1c: the cut target. Strict manifests verify every
    // recorded prefix before this point and cut to their certified
    // row count; stale manifests cut surplus only when the live
    // files physically hold the certified count (a successor
    // vacuum/publish may legitimately hold fewer).
    let min_rows = match &boot_cut {
        Some(cut) if cut.strict => {
            crate::manifest_recovery::verify_boot_cut_prefix(cut, &storage, schema)?;
            if torn_min_rows != cut.target_rows {
                eprintln!(
                    "[bootcut] {}: strict manifest (lsn={}, gen={:?}) cutting {} torn rows to certified {}",
                    path.display(),
                    cut.manifest.lsn,
                    cut.manifest.generation,
                    torn_min_rows,
                    cut.target_rows
                );
            }
            cut.target_rows
        }
        Some(cut) if torn_min_rows >= cut.target_rows => cut.target_rows,
        _ => torn_min_rows,
    };
    report.row_count = min_rows;
    let mut rows_dropped_total: usize = 0;
    for &rows in row_counts.iter() {
        rows_dropped_total = rows_dropped_total.saturating_add(rows.saturating_sub(min_rows));
    }
    report.rows_dropped = rows_dropped_total;
    // A manifest-certified cut is proven state, not a torn tail:
    // never quarantine its surplus suffixes.
    let implausible = boot_cut.is_none() && rows_dropped_total > IMPLAUSIBLE_TORN_ROWS;
    if implausible {
        for (column, &rows) in schema.iter().zip(row_counts.iter()) {
            if rows > min_rows {
                recovery_changed_any = true;
                let desired = column_desired_len(column, min_rows);
                let q = quarantine_suffix(&storage.join(&column.name), desired)?;
                report.quarantined_files.push(q);
                // The blob's live prefix ends at offsets[min_rows].
                if column.is_var_blob_storage() {
                    let blob_path = PathBuf::from(crate::types::var_blob_file_name(
                        &storage.join(&column.name).to_string_lossy(),
                    ));
                    if let Ok(blob_len) =
                        var_blob_len_at(&storage.join(&column.name), &blob_path, min_rows as u64)
                    {
                        let q = quarantine_suffix(&blob_path, blob_len)?;
                        report.quarantined_files.push(q);
                    }
                }
            }
        }
    }
    for column in schema.iter() {
        let file_path = storage.join(&column.name);
        if let Ok(meta) = fs::metadata(&file_path) {
            let desired = column_desired_len(column, min_rows);
            if meta.len() != desired {
                // #420/#397 Step 1c: copy-on-write cut (pinned mmaps
                // keep the old inode; hardlinked siblings cut along
                // and an unmaterialisable copy fails loudly, #428/
                // #429). The helper syncs, preserving the F-06
                // durability unit with the `.attrs` repair below.
                cut_column_file_to_len(&file_path, desired)?;
                recovery_changed_any = true;
            }
        }
        if column.is_var_blob_storage() {
            // After the offsets are aligned, trim the blob to the
            // surviving prefix (`offsets[min_rows]`, design §5.4).
            let blob_path = PathBuf::from(crate::types::var_blob_file_name(
                &file_path.to_string_lossy(),
            ));
            if let Ok(blob_len) = var_blob_len_at(&file_path, &blob_path, min_rows as u64) {
                if let Ok(bmeta) = fs::metadata(&blob_path) {
                    if bmeta.len() > blob_len {
                        cut_column_file_to_len(&blob_path, blob_len)?;
                        recovery_changed_any = true;
                    }
                }
            }
        }
    }
    // #434: recovery cuts above are non-append live mutations
    // (torn-tail trim / quarantine) — bump the writer-guard epoch
    // under the guard held for the whole recovery so no `#382`
    // pre-sync watermark recorded before recovery in this process
    // (live `open_writer` healing) can cover regrown bytes.
    if recovery_changed_any {
        writer_guard.epoch.fetch_add(1, Ordering::SeqCst);
    }
    // #388: recovery itself just truncated/quarantined bytes
    // whose checkpointed prefix it verified above
    // (`verify_partition_checksums` gate). Rewrite an existing
    // sidecar from the surviving bytes now, under that trusted
    // provenance, so the next checkpoint verifies against the
    // post-recovery lengths instead of refusing the shrinkage
    // (or blessing unverified bytes). Absent sidecar stays
    // absent (no new file appears in recover-only contexts).
    // The second condition completes the crash window of an
    // engine cut that landed but crashed before its own sidecar
    // rewrite (heal phase C: files already shorter than the
    // recorded sidecar, nothing left for recovery to cut): the
    // stale-short shape is exactly the F3 "skipped until the
    // next checkpoint rewrites it" state, and completing it
    // here — after the gate above, with all column lengths
    // reconciled — is idempotent with the heal completion,
    // instead of the replay-end checkpoint refusing to open.
    let sidecar_stale_short = if sidecar_existed {
        match fs::read(storage.join(CHECKSUMS_FILE))
            .ok()
            .and_then(|b| parse_checksums(&b).ok())
        {
            Some(entries) => entries.iter().any(|(name, len, _)| {
                fs::metadata(storage.join(name))
                    .map(|m| m.len() < *len)
                    .unwrap_or(false)
            }),
            None => false,
        }
    } else {
        false
    };
    if (recovery_changed_any || sidecar_stale_short) && sidecar_existed {
        write_partition_checksums_trusted(&storage, schema)?;
    }
    // #397 Step 1c strict restore (§5.2 step 3): certified overlay
    // pointers, `.closed`, `CURRENT` and a lost/torn `.attrs` come
    // from the manifest, never from uncertified on-disk pointers.
    if let Some(cut) = &boot_cut {
        if cut.strict {
            crate::manifest_recovery::restore_certified_state(path, cut)?;
        } else {
            // Non-strict cut: uncertified overlay pointers spanning
            // beyond the cut rows would hard-fail validation below;
            // replay re-lands them (their records are above the
            // manifest lsn by the floor gate).
            crate::manifest_recovery::drop_overshot_pointers(path, cut.target_rows)?;
        }
    }
    // Repair a stale `.attrs` WITHOUT reading column data on the
    // healthy path: the ts column is only scanned when this recovery
    // actually truncated something (data changed under the flag). On
    // an untouched partition the stored flag is trusted as-is, except
    // for metadata-only inconsistencies:
    // * live clustered generation (valid `.parted`): the exact sorted
    //   flag is derivable from the parted offsets (sorted iff at most
    //   one nonempty slice) — this heals the seal crash window
    //   between the CURRENT flip and the final `.attrs` rewrite
    //   without touching the column. Only when the sealed body is
    //   the whole partition (`body_rows == rows`): with a post-seal
    //   tail the flag must be recomputed over the tail too;
    // * a `cluster` line naming a column with no valid live
    //   `.parted` is stale (seal never flipped): drop the line.
    // For clustered partitions the corrected file keeps (or regains)
    // its `cluster` line.
    let truncated_anything = report.rows_dropped > 0 || report.partial_bytes_dropped > 0;
    // Complete or discard a `.attrs.tmp` orphaned by a crash inside
    // an atomic attrs write, before the repair below reads `.attrs`
    // (a missing `.attrs` with a complete temp is exactly the case
    // the repair's `exists()` gate would otherwise skip forever).
    attributes::recover_attrs_tmp(path)?;
    let attrs_path = path.join(".attrs");
    let live_cluster_pi: Option<(String, PartedIndex)> = schema
        .iter()
        .filter(|c| c.ty == ColumnType::Symbol)
        .find_map(|column| match PartedIndex::load(&storage, &column.name) {
            Ok(Some(pi)) if pi.body_rows() <= min_rows => Some((column.name.clone(), pi)),
            _ => None,
        });
    let live_cluster = live_cluster_pi.as_ref().map(|(name, _)| name.clone());
    if attrs_path.exists() || live_cluster.is_some() {
        if let Some(def) = schema.iter().find(|c| c.is_timestamp_column()) {
            let flags = attributes::read_attrs(path).unwrap_or_default();
            let stored = flags.get(&def.name).copied();
            let existing_cluster = attributes::read_cluster(path);
            // Desired cluster line: the live generation's column when
            // sealed; otherwise keep an existing line only if it still
            // names a column with a valid live parted index.
            let desired_cluster = match &live_cluster {
                Some(name) => Some(name.clone()),
                None => existing_cluster.clone().filter(|name| {
                    schema
                        .iter()
                        .any(|c| &c.name == name && c.ty == ColumnType::Symbol)
                        && matches!(
                            PartedIndex::load(&storage, name),
                            Ok(Some(pi)) if pi.body_rows() <= min_rows
                        )
                }),
            };
            let mut new_flags = flags.clone();
            let mut changed = false;
            // A post-seal tail (rows beyond `body_rows`) invalidates
            // the offsets-only derivation: the sealed body may be a
            // single sorted slice while the tail appends an earlier
            // ts, making the whole column unsorted. Trust the parted
            // offsets only when the body is the whole partition.
            let sealed_tail = matches!(
                &live_cluster_pi,
                Some((_, pi)) if pi.body_rows() < min_rows
            );
            if truncated_anything || sealed_tail {
                // Data changed under the flag (truncation) or rows
                // exist beyond the sealed body: recompute by
                // streaming the ts column — constant memory.
                let computed = is_sorted_i64_file(&storage.join(&def.name));
                if let Some(computed) = computed {
                    if stored != Some(computed) {
                        new_flags.insert(def.name.clone(), computed);
                        changed = true;
                    }
                }
            } else if let Some((_, pi)) = &live_cluster_pi {
                // Untouched sealed partition (body_rows == rows):
                // exact flag from offsets.
                let non_empty_slices = pi.offsets().windows(2).filter(|w| w[1] > w[0]).count();
                let expected = non_empty_slices <= 1;
                if stored != Some(expected) {
                    new_flags.insert(def.name.clone(), expected);
                    changed = true;
                }
            }
            // Untouched unsealed partition: trust the stored flag (a
            // missing flag is recomputed lazily by readers/writers).
            if desired_cluster != existing_cluster {
                changed = true;
            }
            if changed {
                report.discarded_attrs = true;
                if truncated_anything && desired_cluster.is_none() && stored.is_some() {
                    // Present-but-wrong flag with no cluster anywhere:
                    // discard the file (legacy behaviour; reads then
                    // recompute the flag by scanning).
                    fs::remove_file(&attrs_path)?;
                    sync_dir(path)?;
                } else {
                    attributes::write_attrs_atomic_cluster(
                        path,
                        &new_flags,
                        desired_cluster.as_deref(),
                    )?;
                }
            }
        } else if let Some(cluster) = &live_cluster {
            // No timestamp column: still restore a missing cluster line.
            if attributes::read_cluster(path).as_deref() != Some(cluster.as_str()) {
                let flags = attributes::read_attrs(path).unwrap_or_default();
                attributes::write_attrs_atomic_cluster(path, &flags, Some(cluster))?;
                report.discarded_attrs = true;
            }
        }
    }
    // Discard stale grouped indexes that no longer validate, and any
    // `.parted` that does not validate against the recovered rows
    // (a torn tail truncation can drop below body_rows only if the
    // seal itself was torn — but the flip is atomic, so this is
    // belt-and-braces against external corruption).
    for column in schema.iter().filter(|c| c.ty == ColumnType::Symbol) {
        let gidx_path = GroupIndex::file_path(&storage, &column.name);
        if gidx_path.exists() && GroupIndex::load(&storage, &column.name, min_rows).is_none() {
            let _ = fs::remove_file(&gidx_path);
            report.discarded_gidx.push(column.name.clone());
        }
        let parted_path = PartedIndex::file_path(&storage, &column.name);
        if parted_path.exists() {
            let invalid = match PartedIndex::load(&storage, &column.name) {
                Ok(Some(pi)) => pi.body_rows() > min_rows,
                _ => true,
            };
            if invalid {
                let _ = fs::remove_file(&parted_path);
            }
        }
    }
    Ok(report)
}

/// Cached mmap pair for one variable numeric column: `(offsets, blob)`.
/// The blob is `None` for an empty (all-NULL / zero-row) blob, which
/// cannot be memory-mapped. `dense` is the round-3 dense-id cache
/// (text columns only, `None` past the distinct cap): built during
/// the validation walk in `var_pair_for_index` and keyed by this
/// handle's generation (`storage_dir`) plus the file lengths
/// captured at validation (`offsets_len`/`blob_len` below).
#[derive(Debug, Clone)]
struct VarPairMmap {
    offsets: Arc<PinnedMmap>,
    blob: Option<Arc<PinnedMmap>>,
    dense: Option<Arc<crate::types::TextVarDenseOwned>>,
    /// Generation directory the pair was validated against.
    storage_dir: PathBuf,
    offsets_len: u64,
    blob_len: u64,
}

/// Per-schema-index decoded column cells for encoded columns
/// (`None` cell = raw column). `Vec<u128>` storage guarantees the
/// alignment the typed-slice casts rely on.
type DecodedCells = Vec<OnceLock<Option<Arc<Vec<u128>>>>>;

/// Key for the materialised UPDATE-overlay caches below: `(update
/// txid, patch ordinal, base length)`.
type UpdatedCacheKey = (u64, usize, usize);
/// Materialised patched fixed-width columns (see `Partition::updated_cache`).
type UpdatedFixedCache = HashMap<UpdatedCacheKey, Arc<Vec<u128>>>;
/// Materialised patched variable-numeric `(offsets, blob)` pairs.
type UpdatedVarCache = HashMap<UpdatedCacheKey, Arc<(Vec<u64>, Vec<u8>)>>;

/// Read view over one partition directory, with lazy per-column mmap caching.
#[derive(Debug)]
pub struct Partition {
    path: PathBuf,
    /// Live column-file directory (`CURRENT` generation or the root
    /// itself for legacy generation 0). Resolved at open; snapshot
    /// clones keep pointing at the generation they opened, so a
    /// concurrent seal flip never changes an in-flight snapshot.
    storage_dir: PathBuf,
    date: Date,
    table: String,
    schema: Vec<ColumnDef>,
    // Shared with snapshot clones (see `snapshot_clone`): the mmap cells,
    // attribute caches and build counter live in `Arc`s so a per-query
    // snapshot handle can share the expensive state while keeping its
    // own opened-columns list and row-count watermark.
    mmaps: Arc<Vec<OnceLock<Option<Arc<PinnedMmap>>>>>,
    /// Blob mmaps for variable numeric columns (`None` cell = fixed
    /// column). Each `Some` holds `(offsets mmap, blob mmap)`; the blob
    /// is itself `None` for an empty (all-NULL / zero-row) blob, which
    /// cannot be mmapped. A `ColumnSlice::NumericVar` borrows both
    /// (design §5.4).
    var_mmaps: Arc<Vec<OnceLock<Option<VarPairMmap>>>>,
    opened: Mutex<Vec<String>>,
    attrs_cache: Arc<Mutex<Option<BTreeMap<String, bool>>>>,
    gidx_cache: Arc<Mutex<HashMap<String, Arc<GroupIndex>>>>,
    gidx_builds: Arc<AtomicUsize>,
    row_count_hint: Mutex<Option<usize>>,
    /// §5.2 step 4 (read-only opens only): cap on the row counts
    /// this handle exposes, from the partition manifest's certified
    /// row count. `None` on every writer handle. Physical counts
    /// (`row_count`) are never capped; only the scan-facing
    /// `live_row_count` / `physical_min_row_count` are.
    manifest_row_cap: Option<usize>,
    /// Loaded parted indexes by column (only `Some` entries cached;
    /// absence is rechecked cheaply via file existence at load time).
    parted_cache: Arc<Mutex<HashMap<String, Arc<PartedIndex>>>>,
    /// Cached cluster column from `.attrs` (double option: outer =
    /// resolved).
    cluster_cache: Arc<Mutex<Option<Option<String>>>>,
    /// Tombstone state pinned to this handle (design §4.3/§10.1).
    /// `None` = no live `.deleted` pointer (the pre-DELETE default —
    /// every existing constructor is unaffected). Plain per-handle
    /// value (not shared-`Arc<Mutex>` like the mmap caches):
    /// [`Partition::snapshot_clone`] copies it, so a query snapshot
    /// keeps the pre-publish state for its whole duration even if
    /// the template is later re-seeded (task 3) / published (task 5).
    deleted_state: Option<Arc<DeletedState>>,
    /// UPDATE overlay pinned to this handle (UPDATE design §4.3):
    /// `None` = no live `.updated` pointer. Like `deleted_state`, a
    /// plain per-handle value copied by `snapshot_clone`, so a query
    /// snapshot keeps the pre-update image for its whole duration.
    updated_state: Option<Arc<UpdatedState>>,
    /// Materialised patched fixed-width columns, keyed by
    /// `(update txid, patch ordinal, base byte length)`. Unlike the
    /// decoded-compression cache these are deliberately NOT shared
    /// with snapshot clones: a full patched column is O(partition
    /// rows) bytes, so after many small UPDATEs a shared cache would
    /// retain one stale full-column image per past txid forever. A
    /// per-snapshot cache is freed when the statement's snapshot
    /// drops, bounding resident overlay memory by concurrent readers
    /// instead of by the number of updates ever applied. The
    /// byte-length key still makes append growth re-materialise.
    updated_cache: Mutex<UpdatedFixedCache>,
    /// Materialised patched variable-numeric `(offsets, blob)` pairs,
    /// keyed by `(update txid, patch ordinal, offsets entry count)`.
    /// Per-snapshot for the same memory-bound reason as `updated_cache`.
    updated_var_cache: Mutex<UpdatedVarCache>,
    /// Compression plan for the generation this handle opened
    /// (shared with snapshot clones, like the mmap cells; `None` plan
    /// on a raw generation = today's path exactly).
    compression: Arc<CompressionState>,
    /// Decoded column images per schema index (encoded columns only),
    /// shared with snapshot clones so a pinned snapshot keeps its
    /// decoded bytes after a later re-compression flip.
    decoded: Arc<DecodedCells>,
    /// Pinned `.cz` container mmaps per schema index (encoded columns
    /// only), shared with snapshot clones. Pinning maps the container
    /// (no bytes are read or decoded — page faults stay lazy, exactly
    /// like a raw column mmap) so a snapshot taken under the table lock
    /// survives a later SEAL deleting the superseded generation, while
    /// the expensive decode still happens only when a statement
    /// actually touches the column (`decoded_for_index`).
    cz_mmaps: Arc<Vec<OnceLock<Option<Arc<Mmap>>>>>,
    /// Storage-tier reader pin (see `crate::tiering`): the tier this
    /// handle resolved its path in, held until the handle (and every
    /// snapshot clone sharing the pin) drops. A tier move waits for
    /// pins to drain before deleting the source copy. `None` on
    /// tier-unaware opens (every pre-tiering constructor).
    tier_pin: Option<crate::tiering::TierPin>,
    /// F3 memoized sidecar verdict for this handle's storage dir:
    /// `Some(msg)` = checkpointed bytes failed verification (bit
    /// rot) — surfaced as `CorruptColumnFile` by `live_row_count`
    /// so scans refuse instead of serving wrong bytes (recovery
    /// already refused the partition at open; this keeps that
    /// verdict past the startup warning). Computed once per
    /// (dir, sidecar version) at construction; compressed
    /// generations are CRC-validated by their containers instead.
    checksum_error: Option<String>,
    /// #468 damaged verdict pinned by `Table::partition` when the
    /// owning database's recovery skipped this partition: surfaced
    /// by `row_count`/`live_row_count`/column reads as
    /// `CorruptColumnFile` so no read path serves partial data,
    /// while the handle itself still opens (discovery and other
    /// partitions proceed). Snapshot clones share it.
    damaged_error: Option<String>,
}

impl Partition {
    pub(crate) fn new(path: PathBuf, date: Date, table: String, schema: Vec<ColumnDef>) -> Self {
        let column_count = schema.len();
        let storage_dir = resolve_storage_dir(&path);
        let compression = Arc::new(CompressionState::load(&storage_dir, &schema));
        // F3: memoized sidecar verdict (raw generations only —
        // compressed generations carry container CRCs instead).
        let checksum_error = if compression.plan.is_none() {
            partition_checksum_error(&storage_dir, &schema)
        } else {
            None
        };
        Partition {
            path,
            storage_dir,
            date,
            table,
            schema,
            mmaps: Arc::new((0..column_count).map(|_| OnceLock::new()).collect()),
            var_mmaps: Arc::new((0..column_count).map(|_| OnceLock::new()).collect()),
            compression,
            decoded: Arc::new((0..column_count).map(|_| OnceLock::new()).collect()),
            cz_mmaps: Arc::new((0..column_count).map(|_| OnceLock::new()).collect()),
            checksum_error,
            opened: Mutex::new(Vec::new()),
            attrs_cache: Arc::new(Mutex::new(None)),
            gidx_cache: Arc::new(Mutex::new(HashMap::new())),
            gidx_builds: Arc::new(AtomicUsize::new(0)),
            row_count_hint: Mutex::new(None),
            manifest_row_cap: None,
            parted_cache: Arc::new(Mutex::new(HashMap::new())),
            cluster_cache: Arc::new(Mutex::new(None)),
            deleted_state: None,
            updated_state: None,
            updated_cache: Mutex::new(HashMap::new()),
            updated_var_cache: Mutex::new(HashMap::new()),
            tier_pin: None,
            damaged_error: None,
        }
    }

    /// Pin the #468 damaged verdict on this handle (set by
    /// `Table::partition` from the database's damaged registry).
    pub(crate) fn set_damaged_error(&mut self, message: String) {
        self.damaged_error = Some(message);
    }

    /// Cap the rows this (read-only) handle exposes at the
    /// manifest-certified count (§5.2 step 4). Set by
    /// `Table::partition` on read-only opens only.
    pub(crate) fn set_manifest_row_cap(&mut self, rows: usize) {
        self.manifest_row_cap = Some(rows);
    }

    fn capped(&self, n: usize) -> usize {
        match self.manifest_row_cap {
            Some(cap) => n.min(cap),
            None => n,
        }
    }

    /// Pin this handle to a storage tier location (set by
    /// `Table::partition` when the database has tiers configured).
    pub(crate) fn set_tier_pin(&mut self, pin: crate::tiering::TierPin) {
        self.tier_pin = Some(pin);
    }

    /// The tier this handle is pinned to, if any.
    pub fn tier_pin(&self) -> Option<&str> {
        self.tier_pin.as_ref().and_then(|p| p.tier())
    }

    /// Directory holding this partition's live column files (see
    /// [`resolve_storage_dir`]); equals [`Partition::path`] for
    /// legacy (generation 0) partitions.
    pub fn storage_dir(&self) -> &Path {
        &self.storage_dir
    }

    /// Name of the generation this snapshot reads, as
    /// [`live_generation_name`] would have reported it when the snapshot
    /// opened. A later seal does not change it.
    pub(crate) fn generation_name(&self) -> String {
        match self.storage_dir.file_name().and_then(|n| n.to_str()) {
            Some(name) if is_generation_name(name) => name.to_string(),
            _ => LEGACY_GEN_NAME.to_string(),
        }
    }

    /// Cluster column recorded in `.attrs` (`cluster <col>` line), if
    /// this partition's body was sealed symbol-clustered.
    pub fn cluster_column(&self) -> Option<String> {
        {
            let cache = crate::lock(&self.cluster_cache);
            if let Some(v) = cache.as_ref() {
                return v.clone();
            }
        }
        let value = attributes::read_cluster(&self.path);
        let mut cache = crate::lock(&self.cluster_cache);
        *cache = Some(value.clone());
        value
    }

    /// Parted index for `column` when this partition's live
    /// generation carries `<column>.parted`; `None` otherwise.
    /// Corrupt `.parted` files and indexes whose body exceeds the
    /// live row count are [`Error::CorruptColumnFile`] — never a
    /// panic, never silently wrong slices.
    pub fn parted_index(&self, column: &str) -> Result<Option<Arc<PartedIndex>>> {
        // UPDATE design §4.3: the persisted parted index slices the
        // RAW symbol column; a live overlay patching it would serve
        // pre-update slices. Report "no index" so callers fall back
        // to the patched scan path.
        if self
            .updated_state
            .as_ref()
            .is_some_and(|s| s.patches_column(column))
        {
            return Ok(None);
        }
        {
            let cache = crate::lock(&self.parted_cache);
            if let Some(pi) = cache.get(column) {
                return Ok(Some(Arc::clone(pi)));
            }
        }
        let loaded = PartedIndex::load(&self.storage_dir, column)?;
        let Some(pi) = loaded else {
            return Ok(None);
        };
        if pi.body_rows() > self.metadata_row_count()? {
            return Err(Error::CorruptColumnFile(format!(
                "parted index for {column:?}: body_rows {} exceeds partition rows",
                pi.body_rows()
            )));
        }
        let arc = Arc::new(pi);
        let mut cache = crate::lock(&self.parted_cache);
        if let Some(existing) = cache.get(column) {
            return Ok(Some(Arc::clone(existing)));
        }
        cache.insert(column.to_string(), Arc::clone(&arc));
        Ok(Some(arc))
    }

    /// The parted index for this partition's cluster column, if any.
    pub fn cluster_parted_index(&self) -> Result<Option<(String, Arc<PartedIndex>)>> {
        let Some(col) = self.cluster_column() else {
            return Ok(None);
        };
        Ok(self.parted_index(&col)?.map(|pi| (col, pi)))
    }

    /// Partition directory, e.g. `<root>/2026.12.11/trades`.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The partition date.
    pub fn date(&self) -> Date {
        self.date
    }

    /// Owning table name.
    pub fn table(&self) -> &str {
        &self.table
    }

    /// Schema of the owning table.
    pub fn schema(&self) -> &[ColumnDef] {
        &self.schema
    }

    /// A per-query snapshot handle sharing this partition's mmaps,
    /// attribute caches and grouped indexes, but with a fresh
    /// opened-columns list and the given immutable row-count watermark.
    /// Rows appended after the watermark are invisible through the
    /// snapshot (`PartitionSource` truncates slices to it, and
    /// `group_index` slices to it via the hint).
    pub(crate) fn snapshot_clone(&self, row_count: usize) -> Partition {
        Partition {
            path: self.path.clone(),
            storage_dir: self.storage_dir.clone(),
            date: self.date,
            table: self.table.clone(),
            schema: self.schema.clone(),
            mmaps: Arc::clone(&self.mmaps),
            var_mmaps: Arc::clone(&self.var_mmaps),
            opened: Mutex::new(Vec::new()),
            attrs_cache: Arc::clone(&self.attrs_cache),
            gidx_cache: Arc::clone(&self.gidx_cache),
            gidx_builds: Arc::clone(&self.gidx_builds),
            row_count_hint: Mutex::new(Some(row_count)),
            manifest_row_cap: self.manifest_row_cap,
            parted_cache: Arc::clone(&self.parted_cache),
            cluster_cache: Arc::clone(&self.cluster_cache),
            deleted_state: self.deleted_state.clone(),
            updated_state: self.updated_state.clone(),
            // Fresh overlay caches per snapshot: a materialised patched
            // column is O(rows) bytes; sharing it would retain one stale
            // full image per past update txid until close (unbounded).
            updated_cache: Mutex::new(HashMap::new()),
            updated_var_cache: Mutex::new(HashMap::new()),
            compression: Arc::clone(&self.compression),
            decoded: Arc::clone(&self.decoded),
            cz_mmaps: Arc::clone(&self.cz_mmaps),
            tier_pin: self.tier_pin.clone(),
            checksum_error: self.checksum_error.clone(),
            damaged_error: self.damaged_error.clone(),
        }
    }

    /// Tombstone state pinned to this handle (design §4.3): `None`
    /// when the partition has no live `.deleted` pointer. Readers
    /// (task 4) treat `None` exactly as before DELETE existed.
    #[allow(dead_code)] // read by task 4 reader integration
    pub fn deleted_state(&self) -> Option<&Arc<DeletedState>> {
        self.deleted_state.as_ref()
    }

    /// Pin (or clear) this handle's tombstone state. Seeding at open
    /// is task 3; publish is task 5. Snapshot clones keep their own
    /// pin regardless of later calls on the template.
    #[allow(dead_code)] // driven by tasks 3/5 seeding + publish
    pub(crate) fn set_deleted_state(&mut self, state: Option<Arc<DeletedState>>) {
        self.deleted_state = state;
    }

    /// UPDATE overlay pinned to this handle (UPDATE design §4.3):
    /// `None` when the partition has no live `.updated` pointer.
    pub fn updated_state(&self) -> Option<&Arc<UpdatedState>> {
        self.updated_state.as_ref()
    }

    /// Pin (or clear) this handle's UPDATE overlay. Seeding at
    /// snapshot acquisition and publish mirror the tombstone pinning.
    pub(crate) fn set_updated_state(&mut self, state: Option<Arc<UpdatedState>>) {
        if self.updated_state.as_ref().map(|s| s.txid) != state.as_ref().map(|s| s.txid) {
            // Drop any materialised image of the previous overlay.
            // With per-snapshot caches this is a defensive bound for a
            // cached template that is read directly (no live borrow can
            // exist here: this method needs `&mut self`).
            crate::lock(&self.updated_cache).clear();
            crate::lock(&self.updated_var_cache).clear();
        }
        self.updated_state = state;
    }

    /// Pin the row-count watermark returned by [`Partition::row_count`]
    /// (used for cached template partitions).
    pub(crate) fn set_row_count_hint(&self, row_count: usize) {
        *crate::lock(&self.row_count_hint) = Some(row_count);
    }

    /// Grouped indexes already cached in this handle (column -> index),
    /// for transfer across a cache refresh.
    pub(crate) fn cached_group_indexes(&self) -> Vec<(String, Arc<GroupIndex>)> {
        crate::lock(&self.gidx_cache)
            .iter()
            .map(|(c, g)| (c.clone(), Arc::clone(g)))
            .collect()
    }

    /// Seed the grouped-index cache (used when refreshing a cached
    /// partition after appends, with an incrementally extended index).
    pub(crate) fn seed_group_index(&self, column: &str, index: Arc<GroupIndex>) {
        crate::lock(&self.gidx_cache)
            .entry(column.to_string())
            .or_insert(index);
    }

    /// Whether this partition has been sealed with [`Partition::close`]
    /// (a `.closed` marker file exists). Closed partitions reject appends.
    pub fn is_closed(&self) -> bool {
        self.path.join(".closed").exists()
    }

    /// Recover this partition from a torn append (see
    /// [`recover_partition_dir`]), dropping cached mappings/indexes so
    /// later reads re-map the truncated files. Does not write `.closed`.
    pub fn recover(&mut self) -> Result<RecoveryReport> {
        let report = recover_partition_dir(&self.path, &self.schema)?;
        self.storage_dir = resolve_storage_dir(&self.path);
        let column_count = self.schema.len();
        self.mmaps = Arc::new((0..column_count).map(|_| OnceLock::new()).collect());
        self.var_mmaps = Arc::new((0..column_count).map(|_| OnceLock::new()).collect());
        self.decoded = Arc::new((0..column_count).map(|_| OnceLock::new()).collect());
        self.cz_mmaps = Arc::new((0..column_count).map(|_| OnceLock::new()).collect());
        self.compression = Arc::new(CompressionState::load(&self.storage_dir, &self.schema));
        crate::lock(&self.opened).clear();
        crate::lock(&self.gidx_cache).clear();
        crate::lock(&self.parted_cache).clear();
        *crate::lock(&self.cluster_cache) = None;
        *crate::lock(&self.attrs_cache) = None;
        *crate::lock(&self.row_count_hint) = None;
        // Recovered handles re-seed tombstones at open (task 3);
        // never carry a pre-recovery pin across truncation.
        self.deleted_state = None;
        self.updated_state = None;
        self.updated_cache = Mutex::new(HashMap::new());
        self.updated_var_cache = Mutex::new(HashMap::new());
        // A successful recovery repaired the lengths this handle
        // refuses on (#468): drop the pinned damaged verdict. The
        // checksum verdict is recomputed from the recovered bytes
        // on the next fresh handle; this handle's mmaps were just
        // reset above, so rotation here only drops the stale pin
        // when recovery itself verified the strict prefix it kept.
        self.damaged_error = None;
        Ok(report)
    }

    /// Seal this partition: write the `.closed` marker (persisted on disk, so the
    /// partition stays immutable after reopen) and drop cached mappings.
    ///
    /// Note this does not flush any writer owned by the [`crate::Table`] that
    /// produced this partition; use `Table::flush` / `Table::close_partition`
    /// to flush-then-seal through the writing handle.
    pub fn close(&mut self) -> Result<()> {
        fs::create_dir_all(&self.path)?;
        // Persist the sorted attribute (computing it lazily if the
        // partition predates `.attrs`) so reopen restores it.
        let _ = self.persist_attrs();
        write_closed_marker(&self.path)?;
        self.storage_dir = resolve_storage_dir(&self.path);
        let column_count = self.schema.len();
        self.mmaps = Arc::new((0..column_count).map(|_| OnceLock::new()).collect());
        self.var_mmaps = Arc::new((0..column_count).map(|_| OnceLock::new()).collect());
        self.decoded = Arc::new((0..column_count).map(|_| OnceLock::new()).collect());
        self.cz_mmaps = Arc::new((0..column_count).map(|_| OnceLock::new()).collect());
        self.compression = Arc::new(CompressionState::load(&self.storage_dir, &self.schema));
        crate::lock(&self.opened).clear();
        crate::lock(&self.gidx_cache).clear();
        crate::lock(&self.parted_cache).clear();
        *crate::lock(&self.cluster_cache) = None;
        *crate::lock(&self.row_count_hint) = None;
        self.deleted_state = None;
        self.updated_state = None;
        self.updated_cache = Mutex::new(HashMap::new());
        self.updated_var_cache = Mutex::new(HashMap::new());
        Ok(())
    }

    /// Designated timestamp column: the first `TIMESTAMP` schema column.
    pub fn designated_ts_column(&self) -> Option<&ColumnDef> {
        self.schema.iter().find(|c| c.is_timestamp_column())
    }

    /// Persisted `sorted` attribute for `column` (see module docs).
    ///
    /// Reads `.attrs` when present; otherwise computes the flag by
    /// scanning the column once and caches it in this handle (persisted
    /// on [`Partition::close`]). Errors when `column` is missing or not
    /// a timestamp column (in the compute path).
    pub fn sorted_attr(&self, column: &str) -> Result<bool> {
        // UPDATE design §4.3: a persisted/cached flag describes the
        // raw column; while an overlay patches it, recompute live
        // over the patched slice (the designated timestamp column
        // can never be patched, so its flag is unaffected).
        if self
            .updated_state
            .as_ref()
            .is_some_and(|s| s.patches_column(column))
        {
            return Ok(attributes::is_sorted(self.timestamp_column(column)?));
        }
        {
            let cache = crate::lock(&self.attrs_cache);
            if let Some(flags) = cache.as_ref() {
                if let Some(&v) = flags.get(column) {
                    return Ok(v);
                }
                // Cache already resolved (pinned snapshot, or an
                // earlier `sorted_attr` seeded it): a missing entry is
                // computed from this handle's own slice below, never
                // by re-reading `.attrs` — a concurrent SEAL may have
                // rewritten that file for a different row order, and
                // its flag would prune this snapshot wrongly.
                drop(cache);
                let computed = attributes::is_sorted(self.timestamp_column(column)?);
                let mut cache = crate::lock(&self.attrs_cache);
                cache
                    .get_or_insert_with(BTreeMap::new)
                    .insert(column.to_string(), computed);
                return Ok(computed);
            }
        }
        if let Some(flags) = attributes::read_attrs(&self.path) {
            let value = flags.get(column).copied();
            if let Some(value) = value {
                let mut cache = crate::lock(&self.attrs_cache);
                let entry = cache.get_or_insert_with(BTreeMap::new);
                entry.insert(column.to_string(), value);
                return Ok(value);
            }
            // `.attrs` exists but has no entry for this column: fall
            // through to computing it (older files may predate the col).
            let computed = attributes::is_sorted(self.timestamp_column(column)?);
            let mut cache = crate::lock(&self.attrs_cache);
            cache
                .get_or_insert_with(BTreeMap::new)
                .insert(column.to_string(), computed);
            return Ok(computed);
        }
        let computed = attributes::is_sorted(self.timestamp_column(column)?);
        {
            let mut cache = crate::lock(&self.attrs_cache);
            cache
                .get_or_insert_with(BTreeMap::new)
                .insert(column.to_string(), computed);
        }
        Ok(computed)
    }

    /// Write cached `.attrs` flags to disk (temp + rename), computing
    /// the designated timestamp column's flag first if unknown.
    pub fn persist_attrs(&self) -> Result<()> {
        {
            let cache = crate::lock(&self.attrs_cache);
            let known = cache.as_ref().is_some_and(|f| f.values().next().is_some());
            if known {
                drop(cache);
                let flags = crate::lock(&self.attrs_cache).clone().unwrap_or_default();
                return attributes::write_attrs_atomic(&self.path, &flags);
            }
        }
        let mut flags = attributes::read_attrs(&self.path).unwrap_or_default();
        if let Some(def) = self.designated_ts_column() {
            let name = def.name.clone();
            if let std::collections::btree_map::Entry::Vacant(entry) = flags.entry(name) {
                if let Ok(slice) = self.timestamp_column(entry.key()) {
                    entry.insert(attributes::is_sorted(slice));
                }
            }
        }
        {
            let mut cache = crate::lock(&self.attrs_cache);
            let entry = cache.get_or_insert_with(BTreeMap::new);
            for (k, v) in &flags {
                entry.entry(k.clone()).or_insert(*v);
            }
        }
        attributes::write_attrs_atomic(&self.path, &flags)
    }

    /// Grouped index (`symbol -> sorted row positions`) for a symbol
    /// column, per the module docs. Closed partitions load the
    /// persisted `<col>.gidx` (validated; rebuilt and re-persisted when
    /// missing/corrupt); open partitions build lazily in memory.
    pub fn group_index(&self, column: &str) -> Result<Arc<GroupIndex>> {
        let idx = self.typed_index(column, ColumnType::Symbol)?;
        let _ = idx;
        // The cache is shared with the live template (snapshot clones
        // share it), and a template's cached index tracks PHYSICAL
        // rows — extended over appended segments at refresh time —
        // while this handle may be a snapshot pinned to an older
        // published watermark (`row_count` returns the hint then).
        // A cached index is therefore only usable when it covers
        // exactly this handle's row count: an oversized index would
        // hand out positions beyond the watermark (the direct ASOF
        // match then reads published-prefix timestamps through
        // unpublished-tail positions — a torn view), and an
        // undersized one would hide visible rows.
        let rows = self.row_count()?;
        // UPDATE design §4.3: a cached/persisted grouped index was
        // built over pre-overlay symbol values. While an overlay
        // patches this column, build an ephemeral index from the
        // patched slice (the `typed_slice` funnel) — never served
        // from or written to the caches.
        if self
            .updated_state
            .as_ref()
            .is_some_and(|s| s.patches_column(column))
        {
            let slice = self.symbol_column(column)?;
            let slice = &slice[..rows.min(slice.len())];
            return Ok(Arc::new(GroupIndex::build(slice)?));
        }
        {
            let cache = crate::lock(&self.gidx_cache);
            if let Some(gi) = cache.get(column) {
                if gi.row_count() == rows {
                    return Ok(Arc::clone(gi));
                }
            }
        }
        let closed = self.is_closed();
        let loaded = if closed {
            // Structural load is O(header + offsets); the O(rows)
            // position walk happens here, at first use (once per
            // cached index), not at open/recovery. A position-corrupt
            // file rebuilds (and re-persists) below instead of being
            // trusted as row indexes.
            GroupIndex::load(&self.storage_dir, column, rows).filter(|gi| gi.validate_positions())
        } else {
            None
        };
        let gi = match loaded {
            Some(gi) => gi,
            None => {
                let slice = self.symbol_column(column)?;
                let slice = &slice[..rows.min(slice.len())];
                let built = GroupIndex::build(slice)?;
                self.gidx_builds.fetch_add(1, Ordering::SeqCst);
                if closed {
                    built.save(&self.storage_dir, column)?;
                }
                built
            }
        };
        let arc = Arc::new(gi);
        let mut cache = crate::lock(&self.gidx_cache);
        if let Some(existing) = cache.get(column) {
            if existing.row_count() == rows {
                return Ok(Arc::clone(existing));
            }
            // Stale entry for a different row count (see above):
            // replace it so later callers at this row count hit,
            // and never hand back the mismatched index.
        }
        cache.insert(column.to_string(), Arc::clone(&arc));
        Ok(arc)
    }

    /// Number of group indexes actually built (not loaded from disk)
    /// by this handle — lets tests assert a persisted index was reused
    /// without a rebuild after reopen.
    pub fn group_index_build_count(&self) -> usize {
        self.gidx_builds.load(Ordering::SeqCst)
    }

    /// Number of rows in the partition, derived from column file lengths.
    ///
    /// Uses metadata only — no column file is opened. Errors if a column file
    /// length is not a multiple of its fixed width, or if two columns disagree
    /// on the row count.
    pub fn row_count(&self) -> Result<usize> {
        // #468: a handle pinned as damaged (recovery skipped this
        // partition) refuses even the metadata count — but only
        // handles minted via `Table::partition` carry the verdict;
        // direct `Partition::new` handles (replay/heal internals)
        // keep pure metadata semantics and observe torn tails.
        if let Some(msg) = &self.damaged_error {
            return Err(Error::CorruptColumnFile(msg.clone()));
        }
        if let Some(hint) = *crate::lock(&self.row_count_hint) {
            return Ok(hint);
        }
        self.metadata_row_count()
    }

    /// Row count from current column-file lengths, ignoring any pinned
    /// snapshot hint (cache validation).
    ///
    /// F3: a memoized sidecar verdict (`checksum_error`) surfaces
    /// here as `CorruptColumnFile` — the scan snapshot path always
    /// funnels through this fn, so a bit-rotted checkpointed
    /// partition refuses scans instead of serving wrong bytes.
    /// `row_count` deliberately keeps pure metadata semantics
    /// (replay/`physical_row_count_for_date` must still observe
    /// torn tails so WAL overlap-compare + F4 heal can act).
    pub(crate) fn live_row_count(&self) -> Result<usize> {
        if let Some(msg) = &self.damaged_error {
            return Err(Error::CorruptColumnFile(msg.clone()));
        }
        if let Some(msg) = &self.checksum_error {
            return Err(Error::CorruptColumnFile(msg.clone()));
        }
        if let Some(plan) = &self.compression.plan {
            // A compressed generation is sealed/immutable: the manifest
            // count is authoritative and the exact cross-check in
            // `metadata_row_count_once` stays (no torn flush possible).
            let _ = plan;
            return self.metadata_row_count_once();
        }
        if let Some(e) = self.compression.error() {
            return Err(e);
        }
        // Reader path (soak2): a concurrent buffered flush extends the
        // column files one by one, so lengths disagree transiently. The
        // 500 ms retry in `metadata_row_count` is still exceeded under
        // load, and readers then see a spurious `corrupt column file`
        // error for a healthy partition. Every caller of this fn caps
        // the rows it actually reads at the PUBLISHED watermark
        // (`visible_count` seeding and `snapshot_inner`'s
        // visible<=physical check), so the only safe reader count is
        // the number of COMPLETE rows every column holds: the minimum
        // over columns. A column genuinely truncated below the
        // watermark still fails downstream (`visible rows exceed
        // physical rows`), and `row_count()` keeps the exact-equality
        // semantics recovery/replay need to observe torn tails.
        let mut min_rows: Option<usize> = None;
        for column in &self.schema {
            let path = self.storage_dir.join(&column.name);
            let count = match fs::metadata(&path) {
                Ok(metadata) => {
                    if column.is_var_blob_storage() {
                        let olen = metadata.len();
                        if !olen.is_multiple_of(8) {
                            return Err(Error::CorruptColumnFile(format!(
                                "{}: numeric-var offsets length {olen} is not a multiple of 8",
                                path.display()
                            )));
                        }
                        var_rows_and_partial(olen).0
                    } else {
                        let width = column.require_fixed_width()? as u64;
                        if !metadata.len().is_multiple_of(width) {
                            return Err(Error::CorruptColumnFile(format!(
                                "{}: length {} is not a multiple of width {width}",
                                path.display(),
                                metadata.len()
                            )));
                        }
                        (metadata.len() / width) as usize
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
                Err(e) => return Err(Error::Io(e)),
            };
            min_rows = Some(min_rows.map_or(count, |m: usize| m.min(count)));
        }
        Ok(self.capped(min_rows.unwrap_or(0)))
    }

    /// Row count for snapshot construction: visible (scan)
    /// snapshots enforce the F3 checksum verdict via
    /// [`Self::live_row_count`]; physical snapshots (replication
    /// replay internals — overlap verification, F4 heal) use pure
    /// metadata counts so torn tails stay observable to the
    /// caller that can repair them.
    pub(crate) fn scan_row_count(&self, physical_only: bool) -> Result<usize> {
        if physical_only {
            self.row_count()
        } else {
            self.live_row_count()
        }
    }

    /// Physical rows present in the column files, torn-append-safe:
    /// the minimum over columns of `len / width` (floor), with a
    /// missing file counting as 0. Unlike [`Self::live_row_count`] this
    /// never errors on torn lengths — a column flushed mid-append is
    /// longer than its siblings, so the minimum is exactly the count
    /// of complete rows every column holds. Used to seed the catalog's
    /// visible-row map at open (after recovery) and to validate that
    /// physical rows never lag the published watermark.
    pub(crate) fn physical_min_row_count(&self) -> usize {
        // R1: a compressed generation's row count is the manifest's
        // declared count, never a `.cz` payload length.
        if let Some(plan) = &self.compression.plan {
            return plan.rows_usize();
        }
        if self.compression.error.is_some() {
            return 0;
        }
        let mut min_rows: Option<usize> = None;
        for column in &self.schema {
            let count = match fs::metadata(self.storage_dir.join(&column.name)) {
                Ok(metadata) => {
                    if column.is_var_blob_storage() {
                        var_rows_and_partial(metadata.len()).0
                    } else {
                        metadata
                            .len()
                            .checked_div(column.width() as u64)
                            .map_or(0, |n| n as usize)
                    }
                }
                Err(_) => 0,
            };
            min_rows = Some(min_rows.map_or(count, |m: usize| m.min(count)));
        }
        self.capped(min_rows.unwrap_or(0))
    }

    /// Row count from column-file lengths, retrying briefly on a
    /// transient mismatch. Buffered appends flush column files one
    /// by one, so a concurrent flush can make lengths disagree for a
    /// moment (`column "sym" has 7 rows but earlier columns have 6`
    /// — the Phase 7e `consistent_reads_during_apply` flake); the
    /// flush completes microseconds-to-milliseconds later and the
    /// lengths then agree. A persistent mismatch (real corruption)
    /// still errors once the retry deadline passes.
    fn metadata_row_count(&self) -> Result<usize> {
        // Bounded by wall clock, not attempts: under load the thread
        // flushing the remaining columns may itself be descheduled
        // mid-flush for tens of milliseconds.
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(500);
        loop {
            match self.metadata_row_count_once() {
                Ok(n) => return Ok(n),
                Err(Error::CorruptColumnFile(_)) if std::time::Instant::now() < deadline => {
                    std::thread::yield_now();
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn metadata_row_count_once(&self) -> Result<usize> {
        if let Some(e) = self.compression.error() {
            return Err(e);
        }
        if let Some(plan) = &self.compression.plan {
            // R1: manifest rows, cross-checked against the RAW columns
            // of a mixed generation (encoded columns have no raw file
            // to measure). A mismatch is corruption, not a torn append.
            let want = plan.rows;
            for (idx, column) in self.schema.iter().enumerate() {
                if plan.is_encoded(idx) {
                    continue;
                }
                let path = self.storage_dir.join(&column.name);
                let olen = match fs::metadata(&path) {
                    Ok(m) => m.len(),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        if want == 0 {
                            continue;
                        }
                        return Err(Error::CorruptColumnFile(format!(
                            "{}: raw column file missing beside compression manifest declaring {want} rows",
                            path.display()
                        )));
                    }
                    Err(e) => return Err(Error::Io(e)),
                };
                if column.is_var_blob_storage() {
                    if want > 0 && olen != (want + 1) * 8 {
                        return Err(Error::CorruptColumnFile(format!(
                            "{}: numeric-var offsets length {olen} != manifest rows {want} (+1 entry)",
                            path.display()
                        )));
                    }
                } else {
                    let width = column.require_fixed_width()? as u64;
                    if olen != want * width {
                        return Err(Error::CorruptColumnFile(format!(
                            "{}: length {olen} != manifest rows {want} × width {width}",
                            path.display()
                        )));
                    }
                }
            }
            return Ok(plan.rows_usize());
        }
        let mut rows: Option<usize> = None;
        for column in &self.schema {
            let path = self.storage_dir.join(&column.name);
            // A missing column file counts as 0 rows (same invariant
            // as recovery): all-missing/all-empty is a never-written
            // partition (0 rows), but a missing file beside nonempty
            // columns is corruption and surfaces via the mismatch
            // check below instead of silently reading as fewer rows.
            let count = match fs::metadata(&path) {
                Ok(metadata) => {
                    if column.is_var_blob_storage() {
                        let olen = metadata.len();
                        if !olen.is_multiple_of(8) {
                            return Err(Error::CorruptColumnFile(format!(
                                "{}: numeric-var offsets length {olen} is not a multiple of 8",
                                path.display()
                            )));
                        }
                        var_rows_and_partial(olen).0
                    } else {
                        let width = column.require_fixed_width()? as u64;
                        if !metadata.len().is_multiple_of(width) {
                            return Err(Error::CorruptColumnFile(format!(
                                "{}: length {} is not a multiple of width {width}",
                                path.display(),
                                metadata.len()
                            )));
                        }
                        (metadata.len() / width) as usize
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
                Err(e) => return Err(Error::Io(e)),
            };
            match rows {
                None => rows = Some(count),
                Some(previous) if previous != count => {
                    return Err(Error::CorruptColumnFile(format!(
                        "column {:?} has {count} rows but earlier columns have {previous}",
                        column.name
                    )));
                }
                Some(_) => {}
            }
        }
        Ok(rows.unwrap_or_default())
    }

    /// Whether any present column file of this partition holds bytes
    /// (missing-file corruption check for lazy column access).
    fn partition_has_nonempty_column(&self) -> bool {
        if let Some(plan) = &self.compression.plan {
            return plan.rows > 0;
        }
        self.schema.iter().any(|column| {
            fs::metadata(self.storage_dir.join(&column.name)).is_ok_and(|meta| meta.len() > 0)
        })
    }

    /// Pin every piece of disk-derived state a reader needs for the rest
    /// of a statement: the column mmaps, the `.attrs` sorted flags and
    /// the cluster/parted metadata.
    ///
    /// The caller holds the table lock. A SEAL takes that same lock while
    /// it flips `CURRENT`, rewrites `.attrs` and removes the superseded
    /// generation's files, so pinning here cannot interleave with it.
    /// Afterwards a snapshot clone answers every `column()` /
    /// `sorted_attr()` / `cluster_parted_index()` from the shared caches:
    /// no later lazy open can fail because a seal removed a file, and an
    /// `.attrs` rewrite cannot retarget this snapshot's pruning to a
    /// different row order.
    ///
    /// Best-effort: a genuinely missing or corrupt file is left for the
    /// real reader to surface, preserving column-pruning semantics (an
    /// unused bad column never breaks an otherwise valid query).
    pub(crate) fn pin_snapshot_state(&self) {
        for (idx, column) in self.schema.iter().enumerate() {
            // Encoded columns pin their `.cz` container *mmap* only —
            // never the decoded image. Mapping reads no payload bytes
            // (page faults stay lazy, as for raw mmaps), but holding
            // the mapping keeps the container readable after a later
            // flip removes the superseded generation. The decode
            // itself is deferred to `decoded_for_index`, i.e. to the
            // first statement that actually touches the column, so a
            // query over columns A+B never pays to decode C…Z.
            if self
                .compression
                .plan
                .as_ref()
                .is_some_and(|p| p.is_encoded(idx))
            {
                let _ = self.cz_mmap_for_index(idx);
            } else {
                let _ = self.mmap_for_index(idx);
            }
            // A variable numeric column is an (offsets, ~var blob)
            // pair. `mmap_for_index` cannot map it (no fixed width),
            // so pin the pair explicitly: both files are mapped here,
            // under the table lock, before a concurrent SEAL can
            // remove the superseded generation. A later lazy open of
            // just the blob would otherwise fail mid-statement.
            if column.is_var_blob_storage() {
                let _ = self.var_pair_for_index(idx);
            }
        }
        // Seed only the sorted flags already persisted in `.attrs`,
        // and resolve the cache (possibly empty) so a later
        // `sorted_attr` computes a missing flag from this snapshot's
        // own pinned slice instead of re-reading a `.attrs` a later
        // SEAL rewrote for a different row order. Computing here
        // would scan (and, for an encoded timestamp column, decode)
        // data this statement may never touch.
        {
            let mut cache = crate::lock(&self.attrs_cache);
            let entry = cache.get_or_insert_with(BTreeMap::new);
            if let Some(flags) = attributes::read_attrs(&self.path) {
                for (name, sorted) in flags {
                    entry.entry(name).or_insert(sorted);
                }
            }
        }
        if let Some(col) = self.cluster_column() {
            let _ = self.parted_index(&col);
        }
    }

    /// Names of columns that have been accessed so far (memory-mapped on first
    /// access; empty/missing files are recorded too, without mapping), in
    /// first-access order. Supports asserting column pruning in tests.
    pub fn opened_columns(&self) -> Vec<String> {
        crate::lock(&self.opened).clone()
    }

    /// Number of distinct columns opened so far.
    pub fn opened_column_count(&self) -> usize {
        crate::lock(&self.opened).len()
    }

    fn record_opened(&self, name: &str) {
        let mut opened = crate::lock(&self.opened);
        if !opened.iter().any(|existing| existing == name) {
            opened.push(name.to_string());
        }
    }

    fn column_index(&self, name: &str) -> Result<usize> {
        match self.schema.iter().position(|c| c.name == name) {
            Some(idx) => Ok(idx),
            None => Err(Error::UnknownColumn(name.to_string())),
        }
    }

    fn typed_index(&self, name: &str, expected: ColumnType) -> Result<usize> {
        let idx = self.column_index(name)?;
        let found = match self.schema.get(idx) {
            Some(column) => column.ty,
            None => return Err(Error::UnknownColumn(name.to_string())),
        };
        if found != expected {
            return Err(Error::ColumnTypeMismatch {
                column: name.to_string(),
                expected,
                found,
            });
        }
        Ok(idx)
    }

    /// Get (mapping on first use) the mmap for schema column `idx`.
    ///
    /// Missing-in-an-empty-partition or zero-length files yield
    /// `None` (an empty column): a zero-length mmap is invalid, so
    /// empty files are never mapped. A missing file beside nonempty
    /// columns is `CorruptColumnFile`.
    fn mmap_for_index(&self, idx: usize) -> Result<Option<Arc<PinnedMmap>>> {
        let cell = match self.mmaps.get(idx) {
            Some(cell) => cell,
            None => {
                return Err(Error::CorruptColumnFile(format!(
                    "internal: no column slot {idx}"
                )))
            }
        };
        if let Some(cached) = cell.get() {
            // Record on cache hits too: a snapshot clone shares the
            // template's mmap cells but has its own opened-columns
            // list, which must reflect this query's accesses.
            if let Some(column) = self.schema.get(idx) {
                self.record_opened(&column.name.clone());
            }
            return Ok(match cached {
                Some(mmap) => Some(Arc::clone(mmap)),
                None => None,
            });
        }
        let column = match self.schema.get(idx) {
            Some(column) => column,
            None => return Err(Error::UnknownColumn(format!("#{idx}"))),
        };
        let path = self.storage_dir.join(&column.name);
        // #458/#464: open FIRST, then take identity and length from
        // the opened descriptor (`file.metadata()`), never from a
        // path metadata taken before the open — a COW rename in
        // between would otherwise register the mapping under the
        // old inode while mapping the new one (wrong-key pin →
        // SIGBUS on a later in-place cut). Register the pin
        // immediately after mapping, before the mapping is stored
        // or read: if an in-place cut to below the mapped length
        // is in flight, the pin conflicts, the mapping is dropped
        // and creation retries from a fresh open (the cut is a
        // single set_len+sync under the writer guard, so this
        // converges immediately). Register-vs-cut is atomic under
        // the registry mutex (see `MappingRegistry`).
        let mut attempts = 0u32;
        let initialized: Option<Arc<PinnedMmap>> = 'attempt: loop {
            attempts += 1;
            if attempts > 1000 {
                return Err(Error::Io(std::io::Error::other(
                    "column mapping kept racing a concurrent cut",
                )));
            }
            let file = match File::open(&path) {
                Ok(file) => file,
                // Missing file: an empty column only when the snapshot
                // holds zero rows (visible-watermark rule, design
                // §4.8: a snapshot with rows > 0 must never read a
                // missing file as empty — a renamed-away partition dir
                // presents exactly this way). Unpinned snapshots fall
                // back to the nonempty-sibling check (same invariant as
                // recovery).
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    let hint = *crate::lock(&self.row_count_hint);
                    let missing_is_corrupt = match hint {
                        Some(0) => false,
                        Some(_) => true,
                        None => self.partition_has_nonempty_column(),
                    };
                    if missing_is_corrupt {
                        return Err(Error::CorruptColumnFile(format!(
                            "column file {} is missing beside nonempty columns \
                         in partition {}",
                            path.display(),
                            self.path.display()
                        )));
                    }
                    break 'attempt None;
                }
                Err(e) => return Err(Error::Io(e)),
            };
            let metadata = match file.metadata() {
                Ok(meta) => meta,
                Err(e) => return Err(Error::Io(e)),
            };
            let len = metadata.len();
            if len == 0 {
                break 'attempt None;
            }
            let width = column.require_fixed_width()? as u64;
            if !len.is_multiple_of(width) {
                return Err(Error::CorruptColumnFile(format!(
                    "{}: length {len} is not a multiple of width {width}",
                    path.display()
                )));
            }
            // SAFETY: the opened file's length was just checked
            // non-zero and width-aligned via its own descriptor.
            // The pin below registers this exact inode before the
            // mapping is stored or read; a concurrent cut either
            // COWs (pin seen), conflicts this pin (dropped +
            // retried), or already renamed (fd still names the
            // mapped inode — pin key is the fd's, correct either way).
            let mmap = unsafe { Mmap::map(&file) }.map_err(|e| Error::Mmap(e.to_string()))?;
            match pin_mapping(mmap, mapping_key(&metadata)) {
                Some(pinned) => break 'attempt Some(Arc::new(pinned)),
                None => continue 'attempt,
            }
        };
        self.record_opened(&column.name.clone());
        let stored = cell.get_or_init(|| initialized);
        Ok(match stored {
            Some(mmap) => Some(Arc::clone(mmap)),
            None => None,
        })
    }

    /// Reinterpret mmap bytes as a fixed-width typed slice.
    ///
    /// # Safety
    /// `T` must be one of the engine's plain-old-data column types (`u8`, `i16`,
    /// `i32`, `u32`, `f32`, `i64`, `f64`). Mmap bases are page-aligned, far stricter than the
    /// alignment of any column type, and the byte length is checked to be a
    /// multiple of `size_of::<T>()` before casting.
    unsafe fn cast_slice<'a, T>(bytes: &'a [u8], column: &str) -> Result<&'a [T]> {
        let size = std::mem::size_of::<T>();
        if size == 0 || !bytes.len().is_multiple_of(size) {
            return Err(Error::CorruptColumnFile(format!(
                "column {column:?}: byte length {} is not a multiple of element size {size}",
                bytes.len()
            )));
        }
        if !(bytes.as_ptr() as usize).is_multiple_of(std::mem::align_of::<T>()) {
            return Err(Error::CorruptColumnFile(format!(
                "column {column:?}: mmap base is not aligned for its element type"
            )));
        }
        // SAFETY: length and alignment checked above; `T` is plain-old-data and
        // column files contain exactly `bytes.len() / size` little-endian values
        // (native on all supported targets that matter here; see README).
        Ok(unsafe { std::slice::from_raw_parts(bytes.as_ptr() as *const T, bytes.len() / size) })
    }

    /// Pinned mmap of the `.cz` container for schema column `idx`
    /// (`Ok(None)` for RAW columns). Mapping only — no payload bytes
    /// are read and nothing is validated or decoded here; length/CRC/
    /// container validation happens in `decoded_for_index` at first
    /// actual use. A missing/unreadable container is an error the
    /// caller may ignore (pinning is best-effort); it is not cached,
    /// so a later real read re-attempts and surfaces it loudly.
    fn cz_mmap_for_index(&self, idx: usize) -> Result<Option<Arc<Mmap>>> {
        if let Some(e) = self.compression.error() {
            return Err(e);
        }
        let Some(plan) = &self.compression.plan else {
            return Ok(None);
        };
        if !plan.is_encoded(idx) {
            return Ok(None);
        }
        let cell = self
            .cz_mmaps
            .get(idx)
            .ok_or_else(|| Error::CorruptColumnFile(format!("internal: no cz slot {idx}")))?;
        if let Some(cached) = cell.get() {
            return Ok(cached.clone());
        }
        let column = self
            .schema
            .get(idx)
            .ok_or_else(|| Error::UnknownColumn(format!("#{idx}")))?;
        let cz_path = self
            .storage_dir
            .join(crate::compress::cz_file_name(&column.name));
        let file = File::open(&cz_path).map_err(|e| {
            Error::CorruptColumnFile(format!(
                "encoded column {} unreadable: {e}",
                cz_path.display()
            ))
        })?;
        let len = file.metadata().map(|m| m.len()).unwrap_or(0);
        if len == 0 {
            return Err(Error::CorruptColumnFile(format!(
                "encoded column {} is empty",
                cz_path.display()
            )));
        }
        // SAFETY: read-only open of an immutable compressed generation
        // (same discipline as `mmap_for_index`): the mapping is cached
        // in `self` and shared with snapshot clones, so it stays valid
        // after a later flip unlinks the superseded generation.
        let mmap = unsafe { Mmap::map(&file) }.map_err(|e| Error::Mmap(e.to_string()))?;
        let arc = Arc::new(mmap);
        let stored = cell.get_or_init(|| Some(Arc::clone(&arc)));
        Ok(stored.clone())
    }

    /// Decoded image for an encoded column (process-cache first, then
    /// `.cz` payload validated against the manifest line: length,
    /// whole-payload CRC, container parse, then block decode bounded
    /// by the manifest row count). `Ok(None)` for RAW columns.
    fn decoded_for_index(&self, idx: usize) -> Result<Option<Arc<Vec<u128>>>> {
        if let Some(e) = self.compression.error() {
            return Err(e);
        }
        let Some(plan) = &self.compression.plan else {
            return Ok(None);
        };
        if !plan.is_encoded(idx) {
            return Ok(None);
        }
        let cell = self
            .decoded
            .get(idx)
            .ok_or_else(|| Error::CorruptColumnFile(format!("internal: no decoded slot {idx}")))?;
        if let Some(cached) = cell.get() {
            if let Some(column) = self.schema.get(idx) {
                self.record_opened(&column.name.clone());
            }
            return Ok(cached.clone());
        }
        let column = self
            .schema
            .get(idx)
            .ok_or_else(|| Error::UnknownColumn(format!("#{idx}")))?;
        let line = plan
            .line_for(idx)
            .ok_or_else(|| {
                Error::CorruptColumnFile("compression manifest missing column line".into())
            })?
            .clone();
        let cz_path = self
            .storage_dir
            .join(crate::compress::cz_file_name(&column.name));
        let key = format!(
            "{}:{}:{:08x}:{}:{}",
            cz_path.display(),
            line.payload_len,
            line.payload_crc32c,
            plan.rows,
            column.width()
        );
        if let Some(words) = decoded_cache_get(&key) {
            self.record_opened(&column.name.clone());
            let stored = cell.get_or_init(|| Some(words));
            return Ok(stored.clone());
        }
        // Decode from the pinned container mmap (mapped at pin time
        // or on this first touch): the bytes stay readable even if a
        // later flip removed the superseded generation's files.
        let mmap = self.cz_mmap_for_index(idx)?.ok_or_else(|| {
            Error::CorruptColumnFile(format!(
                "encoded column {} has no container mapping",
                cz_path.display()
            ))
        })?;
        let bytes: &[u8] = &mmap;
        if bytes.len() as u64 != line.payload_len {
            return Err(Error::CorruptColumnFile(format!(
                "encoded column {} length {} != manifest payload_len {}",
                cz_path.display(),
                bytes.len(),
                line.payload_len
            )));
        }
        if crc32c_fast(bytes) != line.payload_crc32c {
            return Err(Error::CorruptColumnFile(format!(
                "encoded column {} payload CRC mismatch",
                cz_path.display()
            )));
        }
        let width = column.width();
        let decoded = crate::compress::decode_column_parallel(line.codec, width, plan.rows, bytes)
            .map_err(|e| Error::CorruptColumnFile(format!("{}: {e}", cz_path.display())))?;
        // Re-home into u128 storage for guaranteed 16-byte alignment.
        let n_words = decoded.len().div_ceil(16);
        let mut words = vec![0u128; n_words];
        if !decoded.is_empty() {
            // SAFETY: `words` has room for `decoded` (n_words*16 >= len)
            // and both allocations outlive the copy.
            unsafe {
                std::ptr::copy_nonoverlapping(
                    decoded.as_ptr(),
                    words.as_mut_ptr() as *mut u8,
                    decoded.len(),
                );
            }
        }
        let arc = Arc::new(words);
        decoded_cache_put(key, Arc::clone(&arc));
        self.record_opened(&column.name.clone());
        let stored = cell.get_or_init(|| Some(arc));
        Ok(stored.clone())
    }

    /// Typed slice with the UPDATE overlay applied (design §4.3):
    /// when this handle's pinned [`UpdatedState`] patches column
    /// `idx`, the materialised patched image is returned (cached in
    /// `updated_cache`, exactly like the decoded-compression cache);
    /// otherwise the raw slice, byte-for-byte the pre-UPDATE path.
    /// #468: a memoized corruption verdict (sidecar bit-rot or a
    /// strict manifest's certified prefix failing) refuses every
    /// column read on this handle — direct library reads must
    /// never serve partial/uncertified bytes either. Pure metadata
    /// (`row_count`) keeps its semantics for replay/heal.
    fn refuse_if_damaged(&self) -> Result<()> {
        if let Some(msg) = &self.damaged_error {
            return Err(Error::CorruptColumnFile(msg.clone()));
        }
        match &self.checksum_error {
            Some(msg) => Err(Error::CorruptColumnFile(msg.clone())),
            None => Ok(()),
        }
    }

    fn typed_slice<T>(&self, idx: usize) -> Result<&[T]> {
        self.refuse_if_damaged()?;
        if let Some(state) = &self.updated_state {
            if let Some(def) = self.schema.get(idx) {
                if let Some(ord) = state.patch_index(&def.name) {
                    if state.patches[ord].width != 0 {
                        return self.patched_fixed_slice(idx, ord, state);
                    }
                }
            }
        }
        self.raw_typed_slice(idx)
    }

    /// Materialised patched image of fixed-width column `idx` under
    /// overlay patch `ord` (see [`Self::typed_slice`]).
    fn patched_fixed_slice<'a, T>(
        &'a self,
        idx: usize,
        ord: usize,
        state: &UpdatedState,
    ) -> Result<&'a [T]> {
        let column_name = match self.schema.get(idx) {
            Some(column) => column.name.as_str(),
            None => return Err(Error::UnknownColumn(format!("#{idx}"))),
        };
        let base: &[T] = self.raw_typed_slice(idx)?;
        let size = std::mem::size_of::<T>();
        let byte_len = std::mem::size_of_val(base);
        let key = (state.txid, ord, byte_len);
        {
            let cache = crate::lock(&self.updated_cache);
            if let Some(words) = cache.get(&key) {
                let bytes: &[u8] =
                    unsafe { std::slice::from_raw_parts(words.as_ptr() as *const u8, byte_len) };
                let slice: &[T] = unsafe { Self::cast_slice(bytes, column_name)? };
                // SAFETY: the cache (held by `self`) retains the only
                // `Arc` copy besides this transient clone; `&'a self`
                // keeps it alive for `'a`. Same discipline as the
                // decoded-compression image in `raw_typed_slice`.
                return Ok(unsafe { std::mem::transmute::<&[T], &'a [T]>(slice) });
            }
        }
        let patch = &state.patches[ord];
        let width = patch.width as usize;
        if width != size {
            return Err(Error::CorruptColumnFile(format!(
                "UPDATE patch for column {column_name:?} has cell width {width}, \
                 schema element size is {size}"
            )));
        }
        // SAFETY: `base` is a valid `byte_len`-byte image re-homed
        // into 16-byte-aligned words (the `decoded_for_index`
        // pattern); patch cells then overwrite their rows in place.
        let base_bytes: &[u8] =
            unsafe { std::slice::from_raw_parts(base.as_ptr() as *const u8, byte_len) };
        let n_words = byte_len.div_ceil(16);
        let mut words = vec![0u128; n_words];
        if byte_len > 0 {
            unsafe {
                std::ptr::copy_nonoverlapping(
                    base_bytes.as_ptr(),
                    words.as_mut_ptr() as *mut u8,
                    byte_len,
                );
            }
        }
        let words_bytes: &mut [u8] =
            unsafe { std::slice::from_raw_parts_mut(words.as_mut_ptr() as *mut u8, n_words * 16) };
        for (i, &row) in patch.positions.iter().enumerate() {
            let at = row as usize * width;
            if at + width <= byte_len {
                if let Some(cell) = patch.cells.get(i * width..i * width + width) {
                    words_bytes[at..at + width].copy_from_slice(cell);
                }
            }
        }
        let arc = Arc::new(words);
        let stored = {
            let mut cache = crate::lock(&self.updated_cache);
            cache.entry(key).or_insert_with(|| Arc::clone(&arc)).clone()
        };
        let bytes: &[u8] =
            unsafe { std::slice::from_raw_parts(stored.as_ptr() as *const u8, byte_len) };
        let slice: &[T] = unsafe { Self::cast_slice(bytes, column_name)? };
        Ok(unsafe { std::mem::transmute::<&[T], &'a [T]>(slice) })
    }

    /// Materialised patched `(offsets, blob)` pair for a
    /// variable-numeric column under overlay patch `ord`: base
    /// records decode, patch records replace, then the pair is
    /// re-encoded (design §4.3 funnel for the variable tier).
    fn patched_var_pair<'a>(
        &'a self,
        idx: usize,
        ord: usize,
        state: &UpdatedState,
    ) -> Result<(&'a [u64], &'a [u8])> {
        let (offsets, blob) = self.var_column_slices(idx)?;
        let key = (state.txid, ord, offsets.len());
        {
            let cache = crate::lock(&self.updated_var_cache);
            if let Some(pair) = cache.get(&key) {
                let offsets_ref: &'a [u64] =
                    unsafe { std::mem::transmute::<&[u64], &'a [u64]>(&pair.0) };
                let blob_ref: &'a [u8] = unsafe { std::mem::transmute::<&[u8], &'a [u8]>(&pair.1) };
                return Ok((offsets_ref, blob_ref));
            }
        }
        let column_name = self
            .schema
            .get(idx)
            .map(|c| c.name.as_str())
            .unwrap_or("#idx");
        // Payload-agnostic at the record level: base records are
        // validated canonical by the mmap pair, patch records replace
        // whole records (empty record = NULL), and the pair is
        // rebuilt by concatenating the surviving record bytes.
        // Text-var and numeric-var records rebuild identically.
        let is_text = self.schema.get(idx).is_some_and(|c| c.is_text_var_column());
        // Issue #280: literal boundaries of the base pair, collected
        // once per rebuilt pair (one offsets walk) so a reference
        // record — base or patch — must name exactly one whole
        // literal, never an interior 0x01 byte of one.
        let text_boundaries = if is_text {
            crate::types::text_var_literal_boundaries_capped(
                offsets,
                blob,
                crate::types::TEXT_VAR_BOUNDARY_PREFIX_CAP,
            )
        } else {
            None
        };
        let validate = |span: &[u8], what: &str| -> Result<()> {
            if span.is_empty() {
                return Ok(());
            }
            if is_text {
                // Base records may be dictionary references (round 2):
                // validate against the whole blob. Patch records are
                // literals, which also pass this check.
                let ref_ok = match crate::types::text_var_ref_parts(span) {
                    Some((target, len)) => text_boundaries.as_ref().is_some_and(|b| {
                        crate::types::text_var_ref_is_exact_literal(b, target, len)
                            || crate::types::text_var_ref_exact_literal_at(
                                offsets, blob, target, len,
                            )
                    }),
                    None => span.first() == Some(&crate::types::TEXT_VAR_TAG),
                };
                if ref_ok
                    && crate::types::text_var_record_ok_at(span, blob)
                    && crate::types::text_var_decode_ref_at(span, blob).is_ok()
                {
                    Ok(())
                } else {
                    Err(Error::CorruptColumnFile(format!(
                        "{what}: malformed text-var record"
                    )))
                }
            } else {
                crate::decimal::Decimal::from_var_blob(span)
                    .map(|_| ())
                    .map_err(|e| Error::CorruptColumnFile(format!("{what}: {e}")))
            }
        };
        let rows = offsets.len().saturating_sub(1);
        let mut records: Vec<&[u8]> = Vec::with_capacity(rows);
        for i in 0..rows {
            let lo = offsets[i] as usize;
            let hi = offsets[i + 1] as usize;
            let span = blob.get(lo..hi).ok_or_else(|| {
                Error::CorruptColumnFile(format!("{column_name}: var span {lo}..{hi} exceeds blob"))
            })?;
            validate(span, column_name)?;
            // Round 2 (#226): expand a dictionary reference to its
            // literal target span (tag included) so the rebuilt pair
            // is literal-encoded and patch-length changes cannot
            // invalidate absolute targets.
            if is_text {
                if let Some((target, len)) = crate::types::text_var_ref_parts(span) {
                    let t = target as usize;
                    let lit = blob.get(t..t + 1 + len as usize).ok_or_else(|| {
                        Error::CorruptColumnFile(format!(
                            "{column_name}: text-var reference target out of blob"
                        ))
                    })?;
                    records.push(lit);
                    continue;
                }
            }
            records.push(span);
        }
        for (row, rec) in state.patches[ord].var_records() {
            if (row as usize) < records.len() {
                validate(rec, &format!("UPDATE patch for {column_name:?}"))?;
                records[row as usize] = rec;
            }
        }
        let mut out_offsets: Vec<u64> = Vec::with_capacity(records.len() + 1);
        let mut out_blob: Vec<u8> = Vec::new();
        out_offsets.push(0);
        for rec in &records {
            out_blob.extend_from_slice(rec);
            out_offsets.push(out_blob.len() as u64);
        }
        let arc = Arc::new((out_offsets, out_blob));
        let stored = {
            let mut cache = crate::lock(&self.updated_var_cache);
            cache.entry(key).or_insert_with(|| Arc::clone(&arc)).clone()
        };
        let offsets_ref: &'a [u64] = unsafe { std::mem::transmute::<&[u64], &'a [u64]>(&stored.0) };
        let blob_ref: &'a [u8] = unsafe { std::mem::transmute::<&[u8], &'a [u8]>(&stored.1) };
        Ok((offsets_ref, blob_ref))
    }

    fn raw_typed_slice<'a, T>(&'a self, idx: usize) -> Result<&'a [T]> {
        if let Some(e) = self.compression.error() {
            return Err(e);
        }
        if self
            .compression
            .plan
            .as_ref()
            .is_some_and(|p| p.is_encoded(idx))
        {
            let column_name = match self.schema.get(idx) {
                Some(column) => column.name.as_str(),
                None => return Err(Error::UnknownColumn(format!("#{idx}"))),
            };
            let width = self.schema[idx].width();
            let nbytes = (self.compression.plan.as_ref().expect("plan").rows as usize)
                .checked_mul(width)
                .ok_or_else(|| Error::CorruptColumnFile("decoded length overflow".into()))?;
            return match self.decoded_for_index(idx)? {
                None => Ok(&[]),
                Some(words) => {
                    // SAFETY: the words' allocation holds `nbytes`
                    // (rounded up to 16) and is cached inside `self`
                    // for `'a` exactly like the mmap case below.
                    let bytes: &[u8] =
                        unsafe { std::slice::from_raw_parts(words.as_ptr() as *const u8, nbytes) };
                    let slice: &[T] = unsafe { Self::cast_slice(bytes, column_name)? };
                    Ok(unsafe { std::mem::transmute::<&[T], &'a [T]>(slice) })
                }
            };
        }
        match self.mmap_for_index(idx)? {
            None => Ok(&[]),
            Some(mmap) => {
                let column_name = match self.schema.get(idx) {
                    Some(column) => column.name.as_str(),
                    None => return Err(Error::UnknownColumn(format!("#{idx}"))),
                };
                let bytes: &[u8] = &mmap;
                // SAFETY: the `Arc<PinnedMmap>` is cached inside `self` and is only
                // dropped by `close(&mut self)`, which cannot run while a
                // `&'a self` borrow (and thus this slice) is outstanding. The
                // returned slice therefore stays valid for `'a` even though the
                // local `Arc` clone is dropped at the end of this function.
                let slice: &[T] = unsafe { Self::cast_slice(bytes, column_name)? };
                Ok(unsafe { std::mem::transmute::<&[T], &'a [T]>(slice) })
            }
        }
    }

    /// Get (mapping on first use) the `(offsets, blob)` mmaps for the
    /// variable numeric column at schema index `idx`. The blob mmap is
    /// `None` for an empty blob, which cannot be mapped. A missing
    /// offsets file follows the same visible-watermark rule as
    /// [`Self::mmap_for_index`].
    fn var_pair_for_index(&self, idx: usize) -> Result<Option<VarPairMmap>> {
        let cell = self.var_mmaps.get(idx).ok_or_else(|| {
            Error::CorruptColumnFile(format!("internal: no numeric-var column slot {idx}"))
        })?;
        if let Some(cached) = cell.get() {
            if let Some(column) = self.schema.get(idx) {
                self.record_opened(&column.name);
            }
            return Ok(Some(match cached {
                Some(pair) if self.var_pair_key_current(idx, pair) => pair.clone(),
                // Round 3 (#226): the files under this handle grew or
                // were replaced since validation (append growth in
                // place, external rewrite). The mmap snapshot itself
                // is the pre-existing per-handle semantics, but the
                // dense cache must never serve stale ids: degrade to
                // the span kernels for this call. Engine paths never
                // hit this: appends/seals/tier moves refresh the
                // catalog template (fresh cells) first.
                Some(pair) => VarPairMmap {
                    dense: None,
                    ..pair.clone()
                },
                None => return Ok(None),
            }));
        }
        let column = self
            .schema
            .get(idx)
            .ok_or_else(|| Error::UnknownColumn(format!("#{idx}")))?;
        let offsets_path = self.storage_dir.join(&column.name);
        let blob_path = PathBuf::from(crate::types::var_blob_file_name(
            &offsets_path.to_string_lossy(),
        ));
        // #458: pin both mappings immediately after mapping them,
        // before any validation byte is read through them; a pin
        // conflict (in-place cut in flight below the mapped
        // length) drops everything and retries fresh.
        let mut attempts = 0u32;
        let initialized: Option<VarPairMmap> = 'attempt: loop {
            attempts += 1;
            if attempts > 1000 {
                return Err(Error::Io(std::io::Error::other(
                    "numeric-var mapping kept racing a concurrent cut",
                )));
            }
            let v: Option<VarPairMmap> = match fs::metadata(&offsets_path) {
                Ok(ometa) => {
                    let olen = ometa.len();
                    if olen == 0 {
                        None
                    } else {
                        if !olen.is_multiple_of(8) {
                            return Err(Error::CorruptColumnFile(format!(
                                "{}: numeric-var offsets length {olen} is not a multiple of 8",
                                offsets_path.display()
                            )));
                        }
                        // #464: identity/length from the OPENED
                        // descriptors, never from path metadata taken
                        // before the open (a COW rename in between
                        // would pin the wrong inode). The blob file
                        // is opened now and reused for its mapping
                        // below, so `blen` is the mapped file's own
                        // length. (The path-metadata `olen` above is
                        // only an early width/zero check; the slice
                        // cast revalidates the actual mapping.)
                        let file = File::open(&offsets_path)?;
                        let raw_mmap =
                            unsafe { Mmap::map(&file) }.map_err(|e| Error::Mmap(e.to_string()))?;
                        let mmap = match pin_mapping(
                            raw_mmap,
                            mapping_key(&file.metadata().map_err(Error::Io)?),
                        ) {
                            Some(pinned) => Arc::new(pinned),
                            None => continue 'attempt,
                        };
                        let blob_file_early = File::open(&blob_path).ok();
                        let blen = blob_file_early
                            .as_ref()
                            .and_then(|f| f.metadata().ok())
                            .map(|m| m.len())
                            .unwrap_or(0);
                        let offsets: &[u64] = unsafe { Self::cast_slice(&mmap, &column.name)? };
                        // offsets[0] must be 0 and the offsets must be
                        // non-decreasing and within the blob (design §5.4).
                        if offsets.first() != Some(&0) {
                            return Err(Error::CorruptColumnFile(format!(
                                "{}: numeric-var offsets[0] is not 0",
                                offsets_path.display()
                            )));
                        }
                        let mut prev = 0u64;
                        for (i, &off) in offsets.iter().enumerate() {
                            if off < prev || off > blen {
                                return Err(Error::CorruptColumnFile(format!(
                                    "{}: numeric-var offset[{i}]={off} invalid \
                                 (previous {prev}, blob length {blen})",
                                    offsets_path.display()
                                )));
                            }
                            prev = off;
                        }
                        let blob_mmap = if blen == 0 {
                            None
                        } else {
                            // Reuse the descriptor opened above (its
                            // identity is stable); fall back to a
                            // fresh open only if that raced a delete.
                            let blob_file = match blob_file_early {
                                Some(f) => f,
                                None => File::open(&blob_path)?,
                            };
                            let raw_bmap = unsafe { Mmap::map(&blob_file) }
                                .map_err(|e| Error::Mmap(e.to_string()))?;
                            let bmeta_now = blob_file.metadata().map_err(Error::Io)?;
                            match pin_mapping(raw_bmap, mapping_key(&bmeta_now)) {
                                Some(pinned) => Some(Arc::new(pinned)),
                                None => continue 'attempt,
                            }
                        };
                        // A zero-length span is the only NULL encoding. Any
                        // non-empty span must hold exactly one canonical
                        // record (design §6.3): a torn write leaves a short
                        // or malformed record here. Reject it now instead
                        // of letting a decoder failure degrade to NULL —
                        // otherwise corruption silently destroys values.
                        if let Some(blob) = &blob_mmap {
                            let bytes: &[u8] = blob;
                            // Issue #280: text-var pairs get the
                            // pair-level exact-literal-boundary walk
                            // (one sequential pass collecting literal
                            // boundaries in this same validation walk):
                            // a dictionary reference that does not name
                            // exactly one whole literal record — e.g.
                            // an interior 0x01 byte of a literal — is
                            // corruption on an unprotected file too, not
                            // a silently truncated value. The dense
                            // build below re-checks refs it resolves;
                            // this gate is what refuses the file.
                            if column.is_text_var_column() {
                                if let Some(row) =
                                    crate::types::text_var_pair_first_bad_row(offsets, bytes)
                                {
                                    let lo = offsets.get(row).copied().unwrap_or(0);
                                    let hi = offsets.get(row + 1).copied().unwrap_or(lo);
                                    return Err(Error::CorruptColumnFile(format!(
                                        "{}: var record for row {row} at {lo}..{hi} \
                                     is torn or malformed (text-var reference does not \
                                     point at an exact literal record)",
                                        offsets_path.display()
                                    )));
                                }
                            }
                            for (i, w) in offsets.windows(2).enumerate() {
                                let (lo, hi) = (w[0], w[1]);
                                if lo == hi {
                                    continue; // NULL
                                }
                                let span =
                                    bytes.get(lo as usize..hi as usize).ok_or_else(|| {
                                        Error::CorruptColumnFile(format!(
                                    "{}: numeric-var span {lo}..{hi} for row {i} exceeds blob",
                                    offsets_path.display()
                                ))
                                    })?;
                                let record_ok = if column.is_text_var_column() {
                                    crate::types::text_var_record_ok_at(span, bytes)
                                } else {
                                    crate::decimal::Decimal::var_blob_record_len(span)
                                        == Some(span.len())
                                };
                                if !record_ok {
                                    return Err(Error::CorruptColumnFile(format!(
                                        "{}: var record for row {i} at {lo}..{hi} \
                                     is torn or malformed",
                                        offsets_path.display()
                                    )));
                                }
                            }
                        }
                        // Round 3 (#226): build the dense-id cache now
                        // that every span validated, keyed by this
                        // generation (`storage_dir`) and the file lengths
                        // captured above (`olen`/`blen`). `None` past the
                        // distinct cap (span kernels serve the column).
                        let dense = if column.is_text_var_column() {
                            let blob_bytes: &[u8] = blob_mmap.as_ref().map_or(&[], |b| &b[..]);
                            crate::types::text_var_build_dense(offsets, blob_bytes).map(Arc::new)
                        } else {
                            None
                        };
                        Some(VarPairMmap {
                            offsets: mmap,
                            blob: blob_mmap,
                            dense,
                            storage_dir: self.storage_dir.clone(),
                            offsets_len: olen,
                            blob_len: blen,
                        })
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    let hint = *crate::lock(&self.row_count_hint);
                    let missing_is_corrupt = match hint {
                        Some(0) => false,
                        Some(_) => true,
                        None => self.partition_has_nonempty_column(),
                    };
                    if missing_is_corrupt {
                        return Err(Error::CorruptColumnFile(format!(
                            "numeric-var column file {} is missing beside nonempty \
                         columns in partition {}",
                            offsets_path.display(),
                            self.path.display()
                        )));
                    }
                    None
                }
                Err(e) => return Err(Error::Io(e)),
            };
            break v;
        };
        self.record_opened(&column.name);
        Ok(cell.get_or_init(|| initialized).clone())
    }

    /// Whether the cached pair for `idx` still matches this handle's
    /// generation directory and the offsets/blob file lengths
    /// captured at validation time (round 3, #226). Two metadata
    /// probes; used only to gate the dense cache (see the hit path
    /// in `var_pair_for_index`).
    fn var_pair_key_current(&self, idx: usize, pair: &VarPairMmap) -> bool {
        if pair.storage_dir != self.storage_dir {
            return false;
        }
        let Some(column) = self.schema.get(idx) else {
            return false;
        };
        let offsets_path = self.storage_dir.join(&column.name);
        let blob_path = PathBuf::from(crate::types::var_blob_file_name(
            &offsets_path.to_string_lossy(),
        ));
        let olen = fs::metadata(&offsets_path).map_or(u64::MAX, |m| m.len());
        let blen = fs::metadata(&blob_path).map_or(0, |m| m.len());
        olen == pair.offsets_len && blen == pair.blob_len
    }

    /// The `(offsets, blob)` slices backing a variable numeric column,
    /// borrowed for the lifetime of this partition handle. An empty
    /// (missing / zero-byte offsets) column yields two empty slices.
    fn var_column_slices(&self, idx: usize) -> Result<(&[u64], &[u8])> {
        let (offsets, blob, _dense) = self.var_column_slices_dense(idx)?;
        Ok((offsets, blob))
    }

    /// `var_column_slices` plus the dense-id view (round 3, #226)
    /// when the cached pair carries one for this column.
    fn var_column_slices_dense<'a>(
        &'a self,
        idx: usize,
    ) -> Result<(&'a [u64], &'a [u8], Option<crate::types::TextVarDense<'a>>)> {
        self.refuse_if_damaged()?;
        let Some(pair) = self.var_pair_for_index(idx)? else {
            return Ok((&[], &[], None));
        };
        let column_name = self
            .schema
            .get(idx)
            .map(|c| c.name.as_str())
            .unwrap_or("#idx");
        let offsets: &[u64] = unsafe { Self::cast_slice(&pair.offsets, column_name)? };
        let offsets: &'a [u64] = unsafe { std::mem::transmute::<&[u64], &'a [u64]>(offsets) };
        let blob: &'a [u8] = match &pair.blob {
            Some(m) => {
                let b: &[u8] = &m[..];
                unsafe { std::mem::transmute::<&[u8], &'a [u8]>(b) }
            }
            None => &[],
        };
        // Same lifetime discipline as the mmap slices above: the
        // `Arc<TextVarDenseOwned>` lives in this handle's mmap cell for
        // `'a` (replaced only by `&mut self` recover/close).
        let dense =
            pair.dense.as_ref().map(|d| {
                let view = crate::types::TextVarDense {
                    ids: &d.ids,
                    dict: &d.dict,
                    index: d.index.as_ref(),
                    dict_bytes: d.dict_bytes.as_ref(),
                };
                unsafe {
                    std::mem::transmute::<
                        crate::types::TextVarDense<'_>,
                        crate::types::TextVarDense<'a>,
                    >(view)
                }
            });
        Ok((offsets, blob, dense))
    }

    /// Bool column (`&[u8]`, each value 0 or 1) borrowed from the mmap.
    pub fn bool_column(&self, name: &str) -> Result<&[u8]> {
        let idx = self.typed_index(name, ColumnType::Bool)?;
        self.typed_slice(idx)
    }

    /// Short column borrowed from the mmap. [`crate::SHORT_NULL`] marks nulls.
    pub fn short_column(&self, name: &str) -> Result<&[i16]> {
        let idx = self.typed_index(name, ColumnType::Short)?;
        self.typed_slice(idx)
    }

    /// Int column borrowed from the mmap. [`crate::INT_NULL`] marks nulls.
    pub fn int_column(&self, name: &str) -> Result<&[i32]> {
        let idx = self.typed_index(name, ColumnType::Int)?;
        self.typed_slice(idx)
    }

    /// Long column borrowed from the mmap. [`crate::LONG_NULL`] marks nulls.
    pub fn long_column(&self, name: &str) -> Result<&[i64]> {
        let idx = self.typed_index(name, ColumnType::Long)?;
        self.typed_slice(idx)
    }

    /// Real column borrowed from the mmap. NaN marks nulls.
    pub fn real_column(&self, name: &str) -> Result<&[f32]> {
        let idx = self.typed_index(name, ColumnType::Real)?;
        self.typed_slice(idx)
    }

    /// Float column borrowed from the mmap. NaN marks nulls.
    pub fn float_column(&self, name: &str) -> Result<&[f64]> {
        let idx = self.typed_index(name, ColumnType::Float)?;
        self.typed_slice(idx)
    }

    /// Symbol column (dictionary indexes) borrowed from the mmap.
    /// [`crate::SYMBOL_NULL`] marks nulls.
    pub fn symbol_column(&self, name: &str) -> Result<&[u32]> {
        let idx = self.typed_index(name, ColumnType::Symbol)?;
        self.typed_slice(idx)
    }

    /// Timestamp column (ns since epoch) borrowed from the mmap.
    /// [`crate::TIMESTAMP_NULL`] marks nulls.
    pub fn timestamp_column(&self, name: &str) -> Result<&[i64]> {
        let idx = self.typed_index(name, ColumnType::Timestamp)?;
        self.typed_slice(idx)
    }

    /// Fixed-tier numeric (p<=18) coefficients by column name.
    pub fn numeric8_column(&self, name: &str) -> Result<&[i64]> {
        let idx = self.typed_index(name, ColumnType::Numeric)?;
        self.typed_slice(idx)
    }

    /// Fixed-tier numeric (19<=p<=38) coefficients by column name.
    pub fn numeric16_column(&self, name: &str) -> Result<&[i128]> {
        let idx = self.typed_index(name, ColumnType::Numeric)?;
        self.typed_slice(idx)
    }

    /// UUID values borrowed zero-copy from the mmap (`UUID_NULL` marks NULL).
    pub fn uuid_column(&self, name: &str) -> Result<&[crate::uuid::Uuid]> {
        let idx = self.typed_index(name, ColumnType::Uuid)?;
        self.typed_slice(idx)
    }

    /// Any column as a [`ColumnSlice`], dispatching on the schema type.
    pub fn column(&self, name: &str) -> Result<ColumnSlice<'_>> {
        self.refuse_if_damaged()?;
        let idx = self.column_index(name)?;
        let (ty, scale, precision, is_var) = match self.schema.get(idx) {
            Some(column) => (
                column.ty,
                i32::from(column.scale()),
                column.precision(),
                column.is_var_blob_storage(),
            ),
            None => return Err(Error::UnknownColumn(name.to_string())),
        };
        Ok(match ty {
            ColumnType::Bool => ColumnSlice::Bool(self.bool_column(name)?),
            ColumnType::Short => ColumnSlice::Short(self.short_column(name)?),
            ColumnType::Int => ColumnSlice::Int(self.int_column(name)?),
            ColumnType::Long => ColumnSlice::Long(self.long_column(name)?),
            ColumnType::Real => ColumnSlice::Real(self.real_column(name)?),
            ColumnType::Float => ColumnSlice::Float(self.float_column(name)?),
            ColumnType::Symbol if is_var => {
                // Declared TEXT/VARCHAR/... (issue #226): offsets+blob
                // pair, with the same UPDATE-overlay funnel as the
                // variable numeric tier.
                if let Some(state) = &self.updated_state {
                    if let Some(ord) = state.patch_index(&self.schema[idx].name) {
                        let (offsets, blob) = self.patched_var_pair(idx, ord, state)?;
                        // Round 3 (#226): the overlay pair is rebuilt
                        // per snapshot with no dense cache — the base
                        // pair's dense ids must never be served over
                        // patched rows. Span kernels serve this path.
                        return Ok(ColumnSlice::TextVar {
                            offsets,
                            blob,
                            dense: None,
                        });
                    }
                }
                let (offsets, blob, dense) = self.var_column_slices_dense(idx)?;
                ColumnSlice::TextVar {
                    offsets,
                    blob,
                    dense,
                }
            }
            ColumnType::Symbol => ColumnSlice::Symbol(self.symbol_column(name)?),
            ColumnType::Timestamp => ColumnSlice::Timestamp(self.timestamp_column(name)?),
            ColumnType::Numeric if is_var => {
                // UPDATE overlay funnel for the variable tier: the
                // patched pair replaces the raw pair wholesale.
                if let Some(state) = &self.updated_state {
                    if let Some(ord) = state.patch_index(&self.schema[idx].name) {
                        let (offsets, blob) = self.patched_var_pair(idx, ord, state)?;
                        return Ok(ColumnSlice::NumericVar { offsets, blob });
                    }
                }
                let (offsets, blob) = self.var_column_slices(idx)?;
                ColumnSlice::NumericVar { offsets, blob }
            }
            ColumnType::Numeric => match precision {
                Some(p) if p >= 19 => ColumnSlice::Numeric16 {
                    coeff: self.numeric16_column(name)?,
                    scale,
                },
                // Fixed tier p<=38 (unconstrained is variable and was
                // dispatched above).
                _ => ColumnSlice::Numeric8 {
                    coeff: self.numeric8_column(name)?,
                    scale,
                },
            },
            ColumnType::Uuid => ColumnSlice::Uuid(self.uuid_column(name)?),
        })
    }

    /// Verify the named timestamp column is non-decreasing (the `sorted`
    /// attribute). Thin wrapper over [`crate::is_sorted`]; errors if the column
    /// is missing or is not a timestamp column.
    pub fn is_sorted(&self, column: &str) -> Result<bool> {
        Ok(attributes::is_sorted(self.timestamp_column(column)?))
    }

    /// Alias for [`Partition::is_sorted`].
    pub fn check_sorted(&self, column: &str) -> Result<bool> {
        self.is_sorted(column)
    }

    /// Binary-search the named (sorted) timestamp column for the inclusive
    /// range `ts_from..=ts_to`, returning row indexes `lo..hi`.
    /// See [`crate::binary_search_range`].
    pub fn binary_search_range(
        &self,
        column: &str,
        ts_from: i64,
        ts_to: i64,
    ) -> Result<Range<usize>> {
        Ok(attributes::binary_search_range(
            self.timestamp_column(column)?,
            ts_from,
            ts_to,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn manifest_staging_names_are_recognised() {
        // #416 A6: manifest-record staging orphans are staging for the
        // backup/snapshot walks; the published names are not.
        for name in [
            ".manifest.tmp-1234-0",
            ".manifest.tmp-42-17",
            "trades.durable.tmp-1234-0",
            "trades.durable.tmp-7-99",
        ] {
            assert!(is_checksums_staging_name(name), "{name} must be staging");
            assert!(is_manifest_staging_name(name), "{name} must be staging");
        }
        for name in [
            ".manifest",
            "trades.durable",
            ".manifest.tmp",
            ".manifest.tmp-abc",
            ".manifest.tmp-1",
            "trades.durable.tmp-x-y",
            "durable.tmp-1-2",
            // N6 (review-manifest-397-1a-r2): an empty table prefix
            // is not a real `<table>.durable` staging name.
            ".durable.tmp-1-2",
        ] {
            assert!(
                !is_manifest_staging_name(name),
                "{name} must not be manifest staging"
            );
        }
        // N5: the sweep's dead-pid fast path parses manifest staging
        // writer pids (and refuses the empty-prefix shape).
        assert_eq!(manifest_staging_pid(".manifest.tmp-4242-3"), Some(4242));
        assert_eq!(manifest_staging_pid("trades.durable.tmp-77-1"), Some(77));
        assert_eq!(manifest_staging_pid(".durable.tmp-77-1"), None);
        assert_eq!(manifest_staging_pid("trades.durable"), None);
        eprintln!("staging predicates: N=4 positive + N=7 negative + N=4 pid checks");
    }

    fn schema() -> Vec<ColumnDef> {
        vec![
            ColumnDef {
                name: "ts".to_string(),
                ty: ColumnType::Timestamp,
                id: 0,
                default: None,
                typmod: -1,
            },
            ColumnDef {
                name: "sym".to_string(),
                ty: ColumnType::Symbol,
                id: 0,
                default: None,
                typmod: -1,
            },
            ColumnDef {
                name: "px".to_string(),
                ty: ColumnType::Float,
                id: 0,
                default: None,
                typmod: -1,
            },
        ]
    }

    #[test]
    fn text_var_dense_cache_degrades_on_inplace_growth() {
        // Round 3 (#226) fault test for the dense-cache key: after
        // the pair validated and dense ids were built, growing the
        // offsets/blob files in place under the same handle must
        // never serve the stale dense ids — the accessor degrades
        // to `dense: None` (span kernels) instead. Engine paths
        // refresh the catalog template on row-count/generation
        // changes first, so this is defence in depth for
        // direct-handle reads.
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("t");
        fs::create_dir_all(&root).expect("mkdir");
        let schema = vec![
            ColumnDef {
                name: "ts".to_string(),
                ty: ColumnType::Timestamp,
                id: 0,
                default: None,
                typmod: -1,
            },
            ColumnDef {
                name: "txt".to_string(),
                ty: ColumnType::Symbol,
                id: 0,
                default: None,
                typmod: crate::types::SYMBOL_TEXT_TYPMOD,
            },
        ];
        assert!(schema[1].is_text_var_column());
        // Rows: lit "aa", ref(0,len 2), NULL, lit "bb".
        let mut blob: Vec<u8> = Vec::new();
        crate::types::text_var_encode(Some("aa"), &mut blob);
        crate::types::text_var_encode_ref(0, 2, &mut blob);
        let offsets: Vec<u64> = vec![0, 3, 12, 12, 15];
        assert_eq!(blob.len(), 12);
        crate::types::text_var_encode(Some("bb"), &mut blob);
        assert_eq!(blob.len(), 15);
        fs::write(root.join("txt~var"), &blob).expect("write blob");
        let off_bytes: Vec<u8> = offsets.iter().flat_map(|o| o.to_le_bytes()).collect();
        fs::write(root.join("txt"), &off_bytes).expect("write offsets");

        let part = Partition::new(
            root.clone(),
            Date::new(2026, 12, 11).expect("date"),
            "t".to_string(),
            schema,
        );
        let snap = part.snapshot_clone(4);
        let expect_dense_none = |p: &Partition, what: &str| match p.column("txt") {
            Ok(ColumnSlice::TextVar { dense: None, .. }) => {}
            other => panic!("{what}: expected dense None after growth, got {other:?}"),
        };
        match part.column("txt").expect("column") {
            ColumnSlice::TextVar {
                dense: Some(dense),
                blob: b,
                ..
            } => {
                assert_eq!(dense.ids, [0, 0, crate::types::TEXT_DENSE_NULL, 1]);
                assert_eq!(dense.dict, &[(0, 2), (12, 2)]);
                assert_eq!(dense.bytes_at(b, 1), Some(&b"bb"[..]));
                assert_eq!(dense.id_of(b, b"aa"), Some(0));
            }
            other => panic!("expected dense ids on first read, got {other:?}"),
        }
        // Grow both files in place (one appended literal row).
        let mut blob_file = fs::OpenOptions::new()
            .append(true)
            .open(root.join("txt~var"))
            .expect("open blob append");
        let mut rec: Vec<u8> = Vec::new();
        crate::types::text_var_encode(Some("cc"), &mut rec);
        blob_file.write_all(&rec).expect("append blob");
        drop(blob_file);
        let mut off_file = fs::OpenOptions::new()
            .append(true)
            .open(root.join("txt"))
            .expect("open offsets append");
        off_file
            .write_all(&18u64.to_le_bytes())
            .expect("append offset");
        drop(off_file);
        expect_dense_none(&part, "template handle");
        expect_dense_none(&snap, "snapshot clone sharing the cell");
    }

    /// #458/#464/#470 registry protocol: the atomic check-and-mark,
    /// the mapper-side conflict for a pin reaching past an in-flight
    /// cut, and pin release when the last `Arc<PinnedMmap>` clone
    /// drops (the mapping owns its pin). Keys are fake inodes no
    /// real file maps (parallel tests cannot collide on them); the
    /// mappings are real temp files so lengths/lifetimes are genuine.
    #[cfg(unix)]
    #[test]
    fn mapping_registry_pin_conflict_protocol() {
        use std::io::Write as _;
        let dir = tempfile::tempdir().expect("tempdir");
        let make_map = |name: &str, len: usize| -> Mmap {
            let path = dir.path().join(name);
            let mut f = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&path)
                .expect("create");
            f.write_all(&vec![7u8; len]).expect("write");
            f.sync_all().expect("sync");
            unsafe { Mmap::map(&f) }.expect("map")
        };
        let key: MappingKey = (u64::MAX - 1, 424_242_423);
        assert!(!mapping_pinned_beyond(key, 4096), "no pins yet");
        assert_eq!(mapping_pin_count(key), 0, "no pins yet");
        assert!(
            try_begin_in_place_cut(key, 4096),
            "unpinned inode may begin an in-place cut"
        );
        assert!(
            pin_mapping(make_map("beyond1", 4160), key).is_none(),
            "pin reaching past the in-flight cut must conflict (mapper retries)"
        );
        let within = pin_mapping(make_map("within", 4096), key)
            .expect("pin at exactly the cut length must be allowed");
        end_in_place_cut(key);
        let beyond = pin_mapping(make_map("beyond", 4160), key)
            .expect("pin after the cut cleared must be allowed");
        assert_eq!(mapping_pin_count(key), 2, "both pins registered");
        assert!(
            mapping_pinned_beyond(key, 4096),
            "long pin registered -> next cut must COW"
        );
        assert!(
            !mapping_pinned_beyond(key, 4160),
            "pin at exactly len does not reach past len"
        );
        assert_eq!(within[0], 7, "pinned mapping is readable");
        // A held `Arc` clone beyond any cell keeps the pin live:
        // the count drops only when the last clone (`held`) drops.
        let held = Arc::new(beyond);
        let held_clone = Arc::clone(&held);
        drop(held);
        assert_eq!(mapping_pin_count(key), 2, "held clone keeps both pins");
        assert!(
            mapping_pinned_beyond(key, 4096),
            "held Arc clone keeps the pin live"
        );
        drop(held_clone);
        assert_eq!(
            mapping_pin_count(key),
            1,
            "only the within-length pin remains"
        );
        assert!(
            !mapping_pinned_beyond(key, 4096),
            "dropping the last long mapping releases its length"
        );
        assert!(
            mapping_pinned_beyond(key, 4095),
            "the remaining 4096 pin still reaches past 4095"
        );
        drop(within);
        assert_eq!(mapping_pin_count(key), 0, "key absent after the last drop");
        assert!(
            try_begin_in_place_cut(key, 4096),
            "unpinned inode may begin an in-place cut again"
        );
        end_in_place_cut(key);
        println!("mapping_registry_pin_conflict_protocol N=1 conflict+release ok");
    }

    /// #470 advice test 1: two pins of one (key, len) — dropping one
    /// must leave the other protecting the length (a cut below it
    /// still COWs); dropping both removes the key. This is the
    /// mutation-sensitive check: an `unpin` that removed the whole
    /// key would fail the count/cut assertions after the first drop.
    #[cfg(unix)]
    #[test]
    fn mapping_registry_two_pins_same_len_unpin_one() {
        use std::io::Write as _;
        let dir = tempfile::tempdir().expect("tempdir");
        let make_map = |name: &str| -> Mmap {
            let path = dir.path().join(name);
            let mut f = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&path)
                .expect("create");
            f.write_all(&vec![1u8; 4096]).expect("write");
            f.sync_all().expect("sync");
            unsafe { Mmap::map(&f) }.expect("map")
        };
        let key: MappingKey = (u64::MAX - 2, 424_242_424);
        let a = pin_mapping(make_map("a"), key).expect("pin a");
        let b = pin_mapping(make_map("b"), key).expect("pin b");
        assert_eq!(mapping_pin_count(key), 2, "two pins of one (key, len)");
        drop(a);
        assert_eq!(
            mapping_pin_count(key),
            1,
            "one pin survives the other's drop"
        );
        assert!(
            mapping_pinned_beyond(key, 4095),
            "surviving pin still reaches past a cut to 4095"
        );
        assert!(
            !try_begin_in_place_cut(key, 4095),
            "in-place cut below the surviving pin must be refused (COW)"
        );
        drop(b);
        assert_eq!(mapping_pin_count(key), 0, "key absent after both drops");
        assert!(
            try_begin_in_place_cut(key, 4095),
            "no live pin -> in-place cut may begin"
        );
        end_in_place_cut(key);
        println!("mapping_registry_two_pins_same_len_unpin_one N=2 ok");
    }

    /// #470 advice test 2: two lengths on one key — the cut check
    /// follows the largest live length, and unpinning the largest
    /// re-exposes the next length down.
    #[cfg(unix)]
    #[test]
    fn mapping_registry_cut_check_follows_largest_len() {
        use std::io::Write as _;
        let dir = tempfile::tempdir().expect("tempdir");
        let make_map = |name: &str, len: usize| -> Mmap {
            let path = dir.path().join(name);
            let mut f = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&path)
                .expect("create");
            f.write_all(&vec![2u8; len]).expect("write");
            f.sync_all().expect("sync");
            unsafe { Mmap::map(&f) }.expect("map")
        };
        let key: MappingKey = (u64::MAX - 3, 424_242_425);
        let small = pin_mapping(make_map("small", 4096), key).expect("pin small");
        let large = pin_mapping(make_map("large", 8192), key).expect("pin large");
        assert_eq!(mapping_pin_count(key), 2);
        assert!(
            !try_begin_in_place_cut(key, 4096),
            "largest live len (8192) governs: cut to 4096 refused"
        );
        assert!(
            !try_begin_in_place_cut(key, 5000),
            "largest live len (8192) governs: cut to 5000 refused"
        );
        assert!(
            try_begin_in_place_cut(key, 8192),
            "cut to exactly the largest len allowed"
        );
        end_in_place_cut(key);
        drop(large);
        assert_eq!(mapping_pin_count(key), 1);
        assert!(
            try_begin_in_place_cut(key, 4096),
            "after unpinning the largest, cut to the next len allowed"
        );
        end_in_place_cut(key);
        assert!(
            !try_begin_in_place_cut(key, 4095),
            "remaining pin still refuses a shorter cut"
        );
        drop(small);
        assert_eq!(mapping_pin_count(key), 0, "key absent after both drops");
        println!("mapping_registry_cut_check_follows_largest_len N=2 ok");
    }

    /// #470 advice test 3: threads mapping/dropping one real inode
    /// while another thread runs the begin/end in-place-cut protocol
    /// on the same key: no panic, no deadlock, every pinned mapping
    /// readable (no SIGBUS-class torn view), registry empty at the end.
    #[cfg(unix)]
    #[test]
    fn mapping_registry_concurrent_map_drop_and_cut() {
        use std::io::Write as _;
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("col");
        {
            let mut f = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&path)
                .expect("create");
            f.write_all(&vec![9u8; 8192]).expect("write");
            f.sync_all().expect("sync");
        }
        let meta = fs::metadata(&path).expect("meta");
        let key = mapping_key(&meta);
        let desired = 4096u64;
        let mappers = 4usize;
        let iters = 250usize;
        let cut_cycles = 250usize;
        let bad = Arc::new(AtomicUsize::new(0));
        let ok = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::new();
        for _ in 0..mappers {
            let path = path.clone();
            let bad = Arc::clone(&bad);
            let ok = Arc::clone(&ok);
            handles.push(std::thread::spawn(move || {
                for _ in 0..iters {
                    let mut pinned = None;
                    for _attempt in 0..1000 {
                        let file = File::open(&path).expect("open");
                        let meta = file.metadata().expect("fd meta");
                        let raw = unsafe { Mmap::map(&file) }.expect("map");
                        match pin_mapping(raw, mapping_key(&meta)) {
                            Some(p) => {
                                pinned = Some(p);
                                break;
                            }
                            None => continue,
                        }
                    }
                    match pinned {
                        Some(p) => {
                            let arc = Arc::new(p);
                            if arc.len() == 8192 && arc[0] == 9 && arc[8191] == 9 {
                                ok.fetch_add(1, Ordering::Relaxed);
                            } else {
                                bad.fetch_add(1, Ordering::Relaxed);
                            }
                            drop(arc);
                        }
                        None => {
                            bad.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
            }));
        }
        let bad_c = Arc::clone(&bad);
        handles.push(std::thread::spawn(move || {
            for _ in 0..cut_cycles {
                if try_begin_in_place_cut(key, desired) {
                    end_in_place_cut(key);
                }
                std::thread::yield_now();
            }
            let _ = bad_c;
        }));
        for h in handles {
            h.join().expect("thread join (no deadlock/panic)");
        }
        let ok_n = ok.load(Ordering::Relaxed);
        let bad_n = bad.load(Ordering::Relaxed);
        assert_eq!(
            bad_n, 0,
            "every pinned mapping readable, none lost to a cut"
        );
        assert_eq!(ok_n, mappers * iters, "all mapper iterations completed");
        assert_eq!(
            mapping_pin_count(key),
            0,
            "registry empty for the inode at the end"
        );
        println!(
            "mapping_registry_concurrent_map_drop_and_cut N={} bad={} ok",
            mappers * iters + cut_cycles,
            bad_n
        );
    }

    /// #470 shape seed: write a table's own files directly through
    /// `Table` (the review-probe seeding of rounds 1-3), so the
    /// `Engine` opens disk-native partitions.
    #[cfg(unix)]
    fn pinreg_seed_table(
        root: &std::path::Path,
        name: &str,
        dates_n: usize,
        rows: usize,
        cols_n: usize,
    ) {
        let base_ts: i64 = 1_767_225_600_000_000_000;
        let schema: Vec<ColumnDef> =
            std::iter::once(ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"))
                .chain(
                    (0..cols_n.saturating_sub(2))
                        .map(|i| ColumnDef::new(format!("c{i}"), ColumnType::Long).expect("long")),
                )
                .chain(std::iter::once(
                    ColumnDef::new("px", ColumnType::Float).expect("px"),
                ))
                .collect();
        let symbols = Arc::new(Mutex::new(
            crate::symbol::SymbolDictionary::open(root).expect("dict"),
        ));
        let ro = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let seal = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let mut table = crate::table::Table::new(
            root.to_path_buf(),
            name.to_string(),
            schema,
            symbols,
            ro,
            seal,
        );
        for d in 0..dates_n {
            let date = Date::new(2026, 12, 1 + d as u8).expect("date");
            let mut cols = Vec::with_capacity(cols_n);
            cols.push(crate::types::ColumnData::Timestamp(
                (0..rows)
                    .map(|j| base_ts + (d * rows + j) as i64 * 1_000_000)
                    .collect(),
            ));
            for k in 0..cols_n.saturating_sub(2) {
                cols.push(crate::types::ColumnData::Long(
                    (0..rows).map(|j| (d * rows + j + k) as i64).collect(),
                ));
            }
            cols.push(crate::types::ColumnData::Float(
                (0..rows).map(|j| (d * rows + j) as f64).collect(),
            ));
            table.append_columns(date, cols).expect("append date");
        }
        table.flush().expect("flush");
    }

    /// `(dev, ino)` keys of every regular file under
    /// `<root>/<date>/<table>/…` for `dates_n` December-2026 dates
    /// (missing dirs contribute nothing; tier-warm roots pass too).
    #[cfg(unix)]
    fn pinreg_file_keys(
        root: &std::path::Path,
        table: &str,
        dates_n: usize,
        only_name: Option<&str>,
    ) -> Vec<MappingKey> {
        let mut keys = Vec::new();
        let mut stack: Vec<PathBuf> = (0..dates_n)
            .map(|d| root.join(format!("2026.12.{:02}", 1 + d)).join(table))
            .collect();
        while let Some(dir) = stack.pop() {
            let Ok(rd) = fs::read_dir(&dir) else { continue };
            for ent in rd.flatten() {
                let path = ent.path();
                if path.is_dir() {
                    stack.push(path);
                } else if path.is_file()
                    && only_name.is_none_or(|n| path.file_name().is_some_and(|f| f == n))
                {
                    if let Ok(meta) = fs::metadata(&path) {
                        keys.push(mapping_key(&meta));
                    }
                }
            }
        }
        keys.sort_unstable();
        keys.dedup();
        keys
    }

    #[cfg(unix)]
    fn pinreg_entries(keys: &[MappingKey]) -> usize {
        keys.iter().map(|k| mapping_pin_count(*k)).sum()
    }

    /// #470 advice test 4 (shapes): warm the cache through real SQL,
    /// record the pinned file keys of `t`, run one maintenance
    /// statement, and check by those keys (tests share the process,
    /// so never by global counts) that entries never exceed the
    /// live-mapping pins counted before the statement — and that
    /// they reach zero once the engine (the last possible holder of
    /// a cached template mapping) is dropped. A non-zero immediate
    /// count would be a *live* mapping of a removed file held by a
    /// cache, which the println records per shape. The terminal
    /// DROP in the non-terminal shapes also exercises the composed
    /// shape the round-3 review found leaking. Negative control:
    /// on pristine main the pre-#470 registry has no such invariant
    /// (dead weaks accumulate; see the harness evidence).
    #[cfg(unix)]
    #[test]
    fn pinreg_shapes_entries_bounded_by_live_mappings() {
        let shapes = [
            "drop", "truncate", "replace", "tier", "vacuum", "compress", "dropcol",
        ];
        let mut total_tracked = 0usize;
        for shape in shapes {
            let root = std::env::temp_dir()
                .join(format!("pinreg470-shape-{shape}-{}", std::process::id()));
            let warm_root =
                std::env::temp_dir().join(format!("pinreg470-warm-{shape}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&root);
            let _ = fs::remove_dir_all(&warm_root);
            fs::create_dir_all(&root).expect("root");
            fs::create_dir_all(&warm_root).expect("warm root");
            pinreg_seed_table(&root, "t", 3, 40, 6);
            pinreg_seed_table(&root, "keep", 1, 40, 3);
            let options = if shape == "tier" {
                crate::EngineOptions {
                    tiers: vec![("warm".to_string(), warm_root.clone())],
                    ..Default::default()
                }
            } else {
                crate::EngineOptions::default()
            };
            let engine = crate::Engine::open_with_options(&root, options).expect("engine open");
            let q = "SELECT count(*), sum(px) FROM t";
            let r = engine.execute(q).expect("seed query t");
            assert_eq!(
                r.as_rows().expect("rows").rows()[0][0],
                crate::sql::value::Value::Long(120)
            );
            let rk = engine
                .execute("SELECT count(*), sum(px) FROM keep")
                .expect("seed query keep");
            assert_eq!(
                rk.as_rows().expect("rows").rows()[0][0],
                crate::sql::value::Value::Long(40)
            );
            let t_keys = pinreg_file_keys(&root, "t", 3, None);
            let c0_keys = pinreg_file_keys(&root, "t", 3, Some("c0"));
            assert!(!c0_keys.is_empty(), "{shape}: c0 files must exist before");
            let pinned_keys: Vec<MappingKey> = t_keys
                .iter()
                .copied()
                .filter(|k| mapping_pin_count(*k) > 0)
                .collect();
            let sum_before = pinreg_entries(&pinned_keys);
            let c0_sum_before = pinreg_entries(&c0_keys);
            assert!(
                pinned_keys.len() >= 6,
                "{shape}: warm query must pin t files (got {})",
                pinned_keys.len()
            );
            assert!(
                c0_sum_before >= 3,
                "{shape}: c0 files pinned before (N={c0_sum_before})"
            );

            match shape {
                "drop" => {
                    engine.execute("DROP TABLE t").expect("drop table");
                }
                "truncate" => {
                    engine.execute("TRUNCATE TABLE t").expect("truncate table");
                }
                "replace" => {
                    engine
                        .execute("CREATE OR REPLACE TABLE t (ts TIMESTAMP, px FLOAT)")
                        .expect("create or replace table");
                }
                "tier" => {
                    for d in ["2026-12-01", "2026-12-02"] {
                        engine
                            .execute(&format!("MOVE PARTITION '{d}' TO TIER warm"))
                            .expect("move partition to warm");
                    }
                    engine.execute(q).expect("query after tier move");
                    engine
                        .execute("DROP TABLE t")
                        .expect("drop after tier move");
                }
                "vacuum" => {
                    engine
                        .execute("DELETE FROM t WHERE c0 = 0")
                        .expect("delete for vacuum");
                    engine.execute("VACUUM TABLE t").expect("vacuum table");
                    // Background vacuum may replace files asynchronously.
                    for _ in 0..12 {
                        std::thread::sleep(std::time::Duration::from_millis(250));
                        engine.execute(q).expect("query while vacuum settles");
                    }
                    engine.execute("DROP TABLE t").expect("drop after vacuum");
                }
                "compress" => {
                    engine
                        .execute("COMPRESS TABLE t FOR DATE '2026-12-01'")
                        .expect("compress date");
                    engine.execute(q).expect("query after compress");
                    engine.execute("DROP TABLE t").expect("drop after compress");
                }
                "dropcol" => {
                    engine
                        .execute("ALTER TABLE t DROP COLUMN c0")
                        .expect("drop column");
                    engine
                        .execute("DROP TABLE t")
                        .expect("drop after drop column");
                }
                other => panic!("unknown shape {other}"),
            }

            let tracked: &[MappingKey] = if shape == "dropcol" {
                &c0_keys
            } else {
                &pinned_keys
            };
            let sum_before_tracked = if shape == "dropcol" {
                c0_sum_before
            } else {
                sum_before
            };
            let immediate = pinreg_entries(tracked);
            println!(
                "PINREG470_SHAPE {shape} tracked_keys={} sum_before={} immediate_after_stmt={immediate}",
                tracked.len(),
                sum_before_tracked
            );
            total_tracked += tracked.len();
            assert!(
                immediate <= sum_before_tracked,
                "{shape}: entries {immediate} exceed live-mapping pins {sum_before_tracked} \
                 counted before the statement (leak beyond live mappings)"
            );
            drop(engine);
            let after_engine_drop = pinreg_entries(tracked);
            println!("PINREG470_SHAPE {shape} after_engine_drop={after_engine_drop}");
            assert_eq!(
                after_engine_drop, 0,
                "{shape}: registry entries for removed/rewritten files survive with no live holder"
            );
            let _ = fs::remove_dir_all(&root);
            let _ = fs::remove_dir_all(&warm_root);
        }
        assert!(total_tracked > 0, "shape test examined N operand keys");
        println!("pinreg_shapes_entries_bounded_by_live_mappings N={total_tracked} shapes=7 ok");
    }

    /// #470 advice test 4 (follower): a replicated DROP applied
    /// through the real follower apply path; the dropped table's
    /// keys must reach zero with no live holder, bounded by the
    /// pre-drop live count immediately after apply.
    #[cfg(unix)]
    #[test]
    fn pinreg_follower_apply_drop_reclaims_keys() {
        use crate::repl::log::scan_wal_dir_read_only;
        use crate::repl::{LogRecord, RecordKind, ReplConfig, ReplState, Role};
        let leader_root =
            std::env::temp_dir().join(format!("pinreg470-foll-leader-{}", std::process::id()));
        let follower_root =
            std::env::temp_dir().join(format!("pinreg470-foll-follower-{}", std::process::id()));
        let _ = fs::remove_dir_all(&leader_root);
        let _ = fs::remove_dir_all(&follower_root);
        fs::create_dir_all(&leader_root).expect("leader root");
        fs::create_dir_all(&follower_root).expect("follower root");
        let lstate = ReplState::new(
            leader_root.clone(),
            ReplConfig {
                node_id: "pinreg470-leader".to_string(),
                initial_role: Some(Role::Leader),
                ..Default::default()
            },
        )
        .expect("leader repl state");
        let _ = lstate.set_role(Role::Leader);
        let leader = crate::Engine::open_with_options(
            &leader_root,
            crate::EngineOptions {
                replication: Some(Arc::clone(&lstate)),
                ..Default::default()
            },
        )
        .expect("leader engine");
        leader
            .execute("CREATE TABLE t (ts TIMESTAMP, px FLOAT)")
            .expect("create t");
        leader
            .execute(
                "INSERT INTO t VALUES ('2026-12-11 10:00:00', 1.5), ('2026-12-12 10:00:00', 2.5)",
            )
            .expect("insert t");
        leader
            .execute("SELECT count(*), sum(px) FROM t")
            .expect("leader select t");
        leader
            .execute("CREATE TABLE keep (ts TIMESTAMP, px FLOAT)")
            .expect("create keep");
        leader
            .execute("INSERT INTO keep VALUES ('2026-12-11 10:00:00', 3.5)")
            .expect("insert keep");
        leader.execute("DROP TABLE t").expect("leader drop t");
        drop(leader);
        let records = scan_wal_dir_read_only(&lstate.wal_dir()).expect("scan leader wal");
        let drop_idx = records
            .iter()
            .position(|r| matches!(r.kind, RecordKind::DropTable { ref name } if name == "t"))
            .unwrap_or_else(|| panic!("DropTable record missing ({} records)", records.len()));
        let fstate = ReplState::new(
            follower_root.clone(),
            ReplConfig {
                node_id: "pinreg470-follower".to_string(),
                initial_role: Some(Role::Replica),
                ..Default::default()
            },
        )
        .expect("follower repl state");
        let follower = crate::Engine::open_with_options(
            &follower_root,
            crate::EngineOptions {
                replication: Some(Arc::clone(&fstate)),
                ..Default::default()
            },
        )
        .expect("follower engine");
        for rec in &records[..drop_idx] {
            follower
                .apply_log_record(rec)
                .expect("apply preceding record");
        }
        let before_q = follower
            .execute("SELECT count(*), sum(px) FROM t")
            .expect("follower select t");
        assert_eq!(
            before_q.as_rows().expect("rows").rows()[0][0],
            crate::sql::value::Value::Long(2),
            "follower sees t rows before drop"
        );
        let t_keys = pinreg_file_keys(&follower_root, "t", 31, None);
        let pinned_keys: Vec<MappingKey> = t_keys
            .iter()
            .copied()
            .filter(|k| mapping_pin_count(*k) > 0)
            .collect();
        let sum_before = pinreg_entries(&pinned_keys);
        assert!(
            sum_before > 0,
            "follower must pin t before drop (N={sum_before})"
        );
        let drop_rec = LogRecord::new(
            records[drop_idx].seq,
            records[drop_idx].term,
            RecordKind::DropTable { name: "t".into() },
        );
        follower
            .apply_log_record(&drop_rec)
            .expect("apply DropTable on follower");
        let immediate = pinreg_entries(&pinned_keys);
        println!(
            "PINREG470_FOLLOWER pinned_keys={} sum_before={} immediate_after_apply={immediate}",
            pinned_keys.len(),
            sum_before
        );
        assert!(
            immediate <= sum_before,
            "follower entries exceed live pins after apply: {immediate} > {sum_before}"
        );
        drop(follower);
        assert_eq!(
            pinreg_entries(&pinned_keys),
            0,
            "follower dropped-table keys survive with no live holder"
        );
        println!("pinreg_follower_apply_drop_reclaims_keys N={sum_before} ok");
        let _ = fs::remove_dir_all(&leader_root);
        let _ = fs::remove_dir_all(&follower_root);
    }

    #[test]
    fn snapshot_clone_gets_fresh_overlay_caches() {
        // A materialised patched column is O(rows) bytes. Sharing it
        // across snapshots retained one full image per past update txid;
        // each snapshot now owns its cache and frees it on drop.
        let dir = tempfile::tempdir().expect("tempdir");
        let mut part = Partition::new(
            dir.path().to_path_buf(),
            Date::new(2026, 12, 11).expect("date"),
            "t".to_string(),
            schema(),
        );
        crate::lock(&part.updated_cache).insert((7, 0, 16), Arc::new(vec![0u128; 1]));
        crate::lock(&part.updated_var_cache).insert((7, 0, 2), Arc::new((vec![0, 8], vec![])));
        assert_eq!(crate::lock(&part.updated_cache).len(), 1);

        let clone = part.snapshot_clone(10);
        assert!(
            crate::lock(&clone.updated_cache).is_empty(),
            "a new snapshot must not inherit stale full-column images"
        );
        assert!(crate::lock(&clone.updated_var_cache).is_empty());
        assert_eq!(
            crate::lock(&part.updated_cache).len(),
            1,
            "the template keeps its own cache until its overlay changes"
        );

        // Re-pinning a different overlay drops the template's stale
        // image too (defensive: no live borrow can exist under &mut).
        let pointer = UpdatedPointer {
            txid: 9,
            gen_name: "-".to_string(),
            layout: LayoutDesc::default(),
            snapshot_end: 10,
            patch_count: 0,
            file_len: 0,
            crc32c: 0,
        };
        let state = Arc::new(UpdatedState::from_validated(&pointer, Vec::new()));
        part.set_updated_state(Some(state));
        assert!(crate::lock(&part.updated_cache).is_empty());
        assert!(crate::lock(&part.updated_var_cache).is_empty());
    }

    fn var_schema() -> Vec<ColumnDef> {
        vec![
            ColumnDef {
                name: "ts".to_string(),
                ty: ColumnType::Timestamp,
                id: 0,
                default: None,
                typmod: -1,
            },
            ColumnDef {
                name: "n".to_string(),
                ty: ColumnType::Numeric,
                id: 0,
                default: None,
                typmod: -1, // unconstrained -> variable tier
            },
        ]
    }

    fn write_var_pair(dir: &std::path::Path, name: &str, values: &[Option<i64>]) {
        let mut offsets = Vec::new();
        let mut blob = Vec::new();
        offsets.extend_from_slice(&0u64.to_le_bytes());
        for v in values {
            if let Some(x) = v {
                blob.extend_from_slice(&crate::Decimal::from_i64(*x).to_var_blob());
            }
            offsets.extend_from_slice(&(blob.len() as u64).to_le_bytes());
        }
        fs::write(dir.join(name), &offsets).expect("write offsets");
        fs::write(dir.join(crate::types::var_blob_file_name(name)), &blob).expect("write blob");
    }

    /// A torn blob tail (bytes past the final committed offset) must
    /// be trimmed by recovery, and the surviving rows must still read
    /// back with NULL preserved as a zero-length span (design §5.4).
    #[test]
    fn numeric_var_recovery_trims_torn_blob_and_reads() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_file(dir.path(), "ts", 2 * 8);
        write_var_pair(dir.path(), "n", &[Some(7), None]);
        let blob_name = crate::types::var_blob_file_name("n");
        let mut blob = fs::read(dir.path().join(&blob_name)).expect("read blob");
        blob.extend_from_slice(&crate::Decimal::from_i64(999).to_var_blob());
        fs::write(dir.path().join(&blob_name), &blob).expect("write torn blob");

        let report = recover_partition_dir(dir.path(), &var_schema()).expect("recover");
        assert_eq!(report.row_count, 2);

        let blob = fs::read(dir.path().join(&blob_name)).expect("read trimmed blob");
        let offsets = fs::read(dir.path().join("n")).expect("read offsets");
        let end = u64::from_le_bytes(offsets[16..24].try_into().unwrap()) as usize;
        assert_eq!(blob.len(), end, "blob must be trimmed to offsets[2]");

        let part = Partition::new(
            dir.path().to_path_buf(),
            Date::new(2026, 12, 11).expect("date"),
            "trades".to_string(),
            var_schema(),
        );
        assert_eq!(part.row_count().expect("row count"), 2);
        match part.column("n").expect("column") {
            ColumnSlice::NumericVar { offsets, blob } => {
                assert_eq!(offsets.len(), 3);
                assert_eq!(offsets[1], offsets[2], "row 1 must be NULL");
                assert_eq!(
                    crate::Decimal::from_var_blob(&blob[offsets[0] as usize..offsets[1] as usize])
                        .expect("decode")
                        .to_display_string(),
                    "7"
                );
            }
            other => panic!("expected numeric-var slice, got {other:?}"),
        }
    }

    /// An offsets entry pointing past the blob is corruption and must
    /// surface as an error, never an out-of-bounds panic.
    #[test]
    fn numeric_var_read_rejects_out_of_range_offset() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_file(dir.path(), "ts", 2 * 8);
        fs::write(dir.path().join("n"), 0u64.to_le_bytes()).expect("offset[0]");
        let mut offs = 0u64.to_le_bytes().to_vec();
        offs.extend_from_slice(&100u64.to_le_bytes());
        offs.extend_from_slice(&100u64.to_le_bytes());
        fs::write(dir.path().join("n"), &offs).expect("offsets");
        fs::write(dir.path().join(crate::types::var_blob_file_name("n")), b"").expect("empty blob");
        let part = Partition::new(
            dir.path().to_path_buf(),
            Date::new(2026, 12, 11).expect("date"),
            "trades".to_string(),
            var_schema(),
        );
        assert!(
            matches!(part.column("n"), Err(Error::CorruptColumnFile(_))),
            "out-of-range offset must error"
        );
    }

    /// NULL is a zero-length span, so a corrupt/torn record inside a
    /// non-empty span must be an error: if decode failures were
    /// swallowed as `None` the value would silently become NULL and a
    /// torn write would look like legitimate data (design §5.4).
    #[test]
    fn numeric_var_corrupt_record_must_not_read_as_null() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_file(dir.path(), "ts", 8);
        // One row claiming a 12-byte finite record, but the blob holds
        // zero bytes (kind 0 = reserved, never written by `to_var_blob`).
        let mut offs = 0u64.to_le_bytes().to_vec();
        offs.extend_from_slice(&12u64.to_le_bytes());
        fs::write(dir.path().join("n"), &offs).expect("offsets");
        fs::write(
            dir.path().join(crate::types::var_blob_file_name("n")),
            [0u8; 12],
        )
        .expect("blob");
        let part = Partition::new(
            dir.path().to_path_buf(),
            Date::new(2026, 12, 11).expect("date"),
            "trades".to_string(),
            var_schema(),
        );
        match part.column("n") {
            Err(Error::CorruptColumnFile(_)) => {}
            Ok(slice) => panic!("corrupt record silently read as NULL: {slice:?}"),
            other => panic!("expected CorruptColumnFile, got {other:?}"),
        }
    }

    /// Corrupt offsets must be reported, never panic or perform an
    /// out-of-bounds read: descending spans, offsets beyond the blob
    /// and absurd (`u64::MAX`) offsets are all corruption.
    #[test]
    fn numeric_var_read_rejects_descending_and_huge_offsets() {
        for offsets in [
            vec![0u64, 20, 10],   // non-monotonic
            vec![0u64, u64::MAX], // beyond any blob
            vec![9u64, 10],       // offsets[0] must be 0
        ] {
            let dir = tempfile::tempdir().expect("tempdir");
            write_file(dir.path(), "ts", 8);
            let mut raw = Vec::new();
            for off in &offsets {
                raw.extend_from_slice(&off.to_le_bytes());
            }
            fs::write(dir.path().join("n"), &raw).expect("offsets");
            fs::write(
                dir.path().join(crate::types::var_blob_file_name("n")),
                vec![1u8; 20],
            )
            .expect("blob");
            let part = Partition::new(
                dir.path().to_path_buf(),
                Date::new(2026, 12, 11).expect("date"),
                "trades".to_string(),
                var_schema(),
            );
            assert!(
                matches!(part.column("n"), Err(Error::CorruptColumnFile(_))),
                "offsets {offsets:?} must error"
            );
        }
    }

    /// `var_blob_len_at` is the DELETE/rollback truncation primitive:
    /// asking for a row past the offsets file must fail cleanly.
    #[test]
    fn var_blob_len_at_rejects_missing_offset_entry() {
        let dir = tempfile::tempdir().expect("tempdir");
        let offsets = dir.path().join("n");
        let blob = dir.path().join(crate::types::var_blob_file_name("n"));
        fs::write(&offsets, 0u64.to_le_bytes()).expect("offsets");
        fs::write(&blob, b"").expect("blob");
        assert!(
            matches!(
                var_blob_len_at(&offsets, &blob, 1),
                Err(Error::CorruptColumnFile(_))
            ),
            "missing offset entry must error"
        );
    }

    fn write_file(dir: &std::path::Path, name: &str, bytes: usize) {
        fs::write(dir.join(name), vec![0u8; bytes]).expect("write column file");
    }

    fn append_bytes(dir: &std::path::Path, name: &str, bytes: usize) {
        let mut f = OpenOptions::new()
            .append(true)
            .open(dir.join(name))
            .expect("open column file");
        f.write_all(&vec![0u8; bytes]).expect("append column bytes");
    }

    /// Regression (Phase 7e `consistent_reads_during_apply` flake):
    /// a row-count read racing a column-by-column flush observed
    /// torn lengths (`sym` at 7 rows, `ts` still at 6) and errored.
    /// `row_count` must retry until the flush lands instead.
    #[test]
    fn row_count_retries_transient_torn_lengths() {
        let dir = tempfile::tempdir().expect("tempdir");
        // ts and px flushed 6 rows; sym already flushed its 7th.
        write_file(dir.path(), "ts", 6 * 8);
        write_file(dir.path(), "sym", 7 * 4);
        write_file(dir.path(), "px", 6 * 8);
        let healed = dir.path().to_path_buf();
        let healer = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(50));
            append_bytes(&healed, "ts", 8);
            append_bytes(&healed, "px", 8);
        });
        let part = Partition::new(
            dir.path().to_path_buf(),
            Date::new(2026, 12, 11).expect("date"),
            "trades".to_string(),
            schema(),
        );
        assert_eq!(part.row_count().expect("row_count after flush"), 7);
        healer.join().expect("healer thread");
    }

    /// Soak2 regression: a reader racing a column-by-column buffered
    /// flush must NEVER see `corrupt column file`. `live_row_count`
    /// (the scan-snapshot path, capped at the published watermark by
    /// callers) returns the complete-row minimum instead of erroring,
    /// while the exact `row_count` below still errors on a persistent
    /// mismatch — the torn tail stays observable to recovery.
    #[test]
    fn live_row_count_uses_complete_rows_during_torn_flush() {
        let dir = tempfile::tempdir().expect("tempdir");
        // ts and px flushed 6 rows; sym already flushed its 7th.
        write_file(dir.path(), "ts", 6 * 8);
        write_file(dir.path(), "sym", 7 * 4);
        write_file(dir.path(), "px", 6 * 8);
        let part = Partition::new(
            dir.path().to_path_buf(),
            Date::new(2026, 12, 11).expect("date"),
            "trades".to_string(),
            schema(),
        );
        assert_eq!(
            part.live_row_count().expect("live count during torn flush"),
            6,
            "reader count must be the complete-row minimum, never an error"
        );
        // And once the flush lands the live count sees all 7 rows.
        append_bytes(dir.path(), "ts", 8);
        append_bytes(dir.path(), "px", 8);
        assert_eq!(part.live_row_count().expect("live count after flush"), 7);
    }

    /// A persistent length mismatch is real corruption and must
    /// still error (after the retry deadline), not hang or pass.
    #[test]
    fn row_count_persistent_mismatch_errors() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_file(dir.path(), "ts", 6 * 8);
        write_file(dir.path(), "sym", 7 * 4);
        write_file(dir.path(), "px", 6 * 8);
        let part = Partition::new(
            dir.path().to_path_buf(),
            Date::new(2026, 12, 11).expect("date"),
            "trades".to_string(),
            schema(),
        );
        assert!(
            matches!(part.row_count(), Err(Error::CorruptColumnFile(_))),
            "persistent mismatch must error"
        );
    }

    // --- Standalone COPY journal recovery (design §2.4 step 3) ---

    fn journal_root(dir: &std::path::Path, date: Date, rows: usize) -> PathBuf {
        let part = dir.join(date.to_string()).join("trades");
        fs::create_dir_all(&part).expect("partition dir");
        crate::types::write_schema_file(&part.join(".schema"), &schema()).expect("schema");
        for def in schema() {
            write_file(&part, &def.name, rows * def.width());
        }
        part
    }

    fn write_journal(root: &std::path::Path, txid: u64, frames: &[Vec<u8>]) -> PathBuf {
        let tx_dir = root.join(".tx");
        fs::create_dir_all(&tx_dir).expect("tx dir");
        let path = tx_dir.join(format!("copy-{txid}"));
        let mut f = File::create(&path).expect("journal file");
        for frame in frames {
            journal_append_record(&mut f, frame).expect("append frame");
        }
        f.sync_all().expect("sync journal");
        path
    }

    fn col_rows(part: &std::path::Path, col: &str, width: usize) -> usize {
        fs::metadata(part.join(col)).expect("column file").len() as usize / width
    }

    #[test]
    fn journal_begin_only_truncates_tail_and_removes_staging() {
        let dir = tempfile::tempdir().expect("tempdir");
        let date = Date::new(2026, 12, 11).expect("date");
        // 5 live rows = 2 committed + 3 invisible in-place tail bytes.
        let part = journal_root(dir.path(), date, 5);
        let seg = part.join(seg_file_name(7, "ts"));
        fs::write(&seg, vec![0u8; 16]).expect("seg file");
        let journal = write_journal(
            dir.path(),
            7,
            &[
                journal_encode_begin(7, "trades", 1),
                journal_encode_touch(7, date, 0, 2),
            ],
        );
        recover_copy_journals(dir.path()).expect("recovery");
        assert_eq!(col_rows(&part, "ts", 8), 2, "tail truncated to touch start");
        assert_eq!(col_rows(&part, "sym", 4), 2);
        assert_eq!(col_rows(&part, "px", 8), 2);
        assert!(!seg.exists(), "staging deleted");
        assert!(!journal.exists(), "journal deleted after recovery");
    }

    #[test]
    fn journal_commit_inplace_rollforward_and_overlong_truncate() {
        let dir = tempfile::tempdir().expect("tempdir");
        let date = Date::new(2026, 12, 11).expect("date");
        let part = journal_root(dir.path(), date, 7);
        // COMMIT end = 2 + 3 = 5; one extra row of garbage beyond it.
        write_journal(
            dir.path(),
            8,
            &[
                journal_encode_begin(8, "trades", 1),
                journal_encode_touch(8, date, 0, 2),
                journal_encode_commit(8, "trades", 1, &[(date, 0, 2, 3)]),
            ],
        );
        recover_copy_journals(dir.path()).expect("recovery");
        assert_eq!(col_rows(&part, "ts", 8), 5);
        assert_eq!(col_rows(&part, "sym", 4), 5);
    }

    #[test]
    fn journal_commit_short_staging_is_hard_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let date = Date::new(2026, 12, 11).expect("date");
        // Only 3 physical rows but COMMIT promises end=5: the marker
        // was fsynced, so this is external damage, not a crash window.
        let _part = journal_root(dir.path(), date, 3);
        write_journal(
            dir.path(),
            9,
            &[
                journal_encode_begin(9, "trades", 1),
                journal_encode_touch(9, date, 0, 2),
                journal_encode_commit(9, "trades", 1, &[(date, 0, 2, 3)]),
            ],
        );
        let err = recover_copy_journals(dir.path());
        assert!(
            matches!(err, Err(Error::CorruptColumnFile(_))),
            "expected hard open error, got {err:?}"
        );
    }

    #[test]
    fn journal_torn_commit_parses_as_absent() {
        let dir = tempfile::tempdir().expect("tempdir");
        let date = Date::new(2026, 12, 11).expect("date");
        let part = journal_root(dir.path(), date, 5);
        let tx_dir = dir.path().join(".tx");
        fs::create_dir_all(&tx_dir).expect("tx dir");
        let path = tx_dir.join("copy-10");
        {
            let mut f = File::create(&path).expect("journal");
            journal_append_record(&mut f, &journal_encode_begin(10, "trades", 1)).expect("begin");
            journal_append_record(&mut f, &journal_encode_touch(10, date, 0, 2)).expect("touch");
            f.sync_all().expect("sync");
            // Torn COMMIT: only half the framed record reached disk.
            let mut frame = Vec::new();
            let payload = journal_encode_commit(10, "trades", 1, &[(date, 0, 2, 3)]);
            frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            frame.extend_from_slice(&crc32c_fast(&payload).to_le_bytes());
            frame.extend_from_slice(&payload);
            use std::io::Write as _;
            f.write_all(&frame[..frame.len() / 2]).expect("torn write");
            f.sync_all().expect("sync torn");
        }
        let parsed = journal_parse(&fs::read(&path).expect("read journal"));
        assert_eq!(
            parsed.len(),
            2,
            "torn COMMIT must parse as absent: {parsed:?}"
        );
        recover_copy_journals(dir.path()).expect("recovery");
        // BEGIN-only path: tail truncated to the touch start.
        assert_eq!(col_rows(&part, "ts", 8), 2);
    }

    #[test]
    fn journal_commit_newpartition_and_segment_rollforward() {
        let dir = tempfile::tempdir().expect("tempdir");
        let date = Date::new(2026, 12, 11).expect("date");
        let date2 = Date::new(2026, 12, 12).expect("date2");
        // NewPartition: staging generation with 3 rows, no live files.
        let part_new = dir.path().join(date2.to_string()).join("trades");
        let staging = part_new.join(copy_tmp_dir_name(11));
        fs::create_dir_all(&staging).expect("staging");
        crate::types::write_schema_file(&part_new.join(".schema"), &schema()).expect("schema");
        for def in schema() {
            write_file(&staging, &def.name, 3 * def.width());
        }
        // Segment: 2 live rows + 2 segment rows.
        let part_seg = journal_root(dir.path(), date, 2);
        for def in schema() {
            fs::write(
                part_seg.join(seg_file_name(12, &def.name)),
                vec![0u8; 2 * def.width()],
            )
            .expect("segment file");
        }
        write_journal(
            dir.path(),
            11,
            &[
                journal_encode_begin(11, "trades", 1),
                journal_encode_commit(11, "trades", 1, &[(date2, 1, 0, 3)]),
            ],
        );
        write_journal(
            dir.path(),
            12,
            &[
                journal_encode_begin(12, "trades", 1),
                journal_encode_commit(12, "trades", 1, &[(date, 2, 2, 2)]),
            ],
        );
        recover_copy_journals(dir.path()).expect("recovery");
        assert_eq!(
            live_partition_rows(&part_new, &schema()),
            3,
            "new partition flipped into place"
        );
        assert!(!staging.exists(), "staging renamed away");
        assert_eq!(col_rows(&part_seg, "ts", 8), 4, "segment merged at start");
        assert!(
            fs::metadata(part_seg.join(seg_file_name(12, "ts"))).is_err(),
            "segment files deleted after merge"
        );
    }

    /// Fixture for multi-table commit-group recovery: tx 11 commits
    /// a NewPartition (3 staged rows, no live files), tx 12 commits
    /// a Segment merge (2 live + 2 segment rows) — both journals
    /// carry COMMIT records, grouped under gid 11.
    fn group_fixture(dir: &std::path::Path) -> (PathBuf, PathBuf) {
        let date = Date::new(2026, 12, 11).expect("date");
        let date2 = Date::new(2026, 12, 12).expect("date2");
        let part_new = dir.join(date2.to_string()).join("trades");
        let staging = part_new.join(copy_tmp_dir_name(11));
        fs::create_dir_all(&staging).expect("staging");
        crate::types::write_schema_file(&part_new.join(".schema"), &schema()).expect("schema");
        for def in schema() {
            write_file(&staging, &def.name, 3 * def.width());
        }
        let part_seg = journal_root(dir, date, 2);
        for def in schema() {
            fs::write(
                part_seg.join(seg_file_name(12, &def.name)),
                vec![0u8; 2 * def.width()],
            )
            .expect("segment file");
        }
        write_journal(
            dir,
            11,
            &[
                journal_encode_begin(11, "trades", 1),
                journal_encode_commit(11, "trades", 1, &[(date2, 1, 0, 3)]),
            ],
        );
        write_journal(
            dir,
            12,
            &[
                journal_encode_begin(12, "trades", 1),
                journal_encode_commit(12, "trades", 1, &[(date, 2, 2, 2)]),
            ],
        );
        (part_new, part_seg)
    }

    #[test]
    fn journal_group_undecided_discards_decided_rolls_forward() {
        // Crash after both journal COMMITs but before the group
        // DECIDED marker: NEITHER table publishes.
        let dir = tempfile::tempdir().expect("tempdir");
        let (part_new, part_seg) = group_fixture(dir.path());
        crate::sql::tx::write_tx_group(dir.path(), 11, &[11, 12], false).expect("intent");
        recover_copy_journals(dir.path()).expect("recovery");
        assert!(
            !part_new.join("ts").exists(),
            "undecided group must not flip the new partition"
        );
        assert_eq!(
            col_rows(&part_seg, "ts", 8),
            2,
            "undecided group must not merge the segment"
        );
        assert!(
            !crate::sql::tx::tx_group_intent_path(dir.path(), 11).exists(),
            "group files cleaned by recovery"
        );

        // Same fixture WITH the decided marker: BOTH roll forward.
        let dir = tempfile::tempdir().expect("tempdir");
        let (part_new, part_seg) = group_fixture(dir.path());
        crate::sql::tx::write_tx_group(dir.path(), 11, &[11, 12], false).expect("intent");
        crate::sql::tx::write_tx_group(dir.path(), 11, &[11, 12], true).expect("decided");
        recover_copy_journals(dir.path()).expect("recovery");
        assert_eq!(
            live_partition_rows(&part_new, &schema()),
            3,
            "decided group flips the new partition"
        );
        assert_eq!(
            col_rows(&part_seg, "ts", 8),
            4,
            "decided group merges the segment"
        );
        assert!(
            !crate::sql::tx::tx_group_decided_path(dir.path(), 11).exists(),
            "group files cleaned by recovery"
        );
    }

    #[test]
    fn cleanup_tx_staging_keeps_live_txids_only() {
        let dir = tempfile::tempdir().expect("tempdir");
        let date = Date::new(2026, 12, 11).expect("date");
        let part = journal_root(dir.path(), date, 1);
        let dead = part.join(seg_file_name(20, "ts"));
        let live = part.join(seg_file_name(21, "ts"));
        fs::write(&dead, vec![0u8; 8]).expect("dead seg");
        fs::write(&live, vec![0u8; 8]).expect("live seg");
        let keep: std::collections::HashSet<u64> = [21].into_iter().collect();
        cleanup_tx_staging(dir.path(), &keep).expect("gc");
        assert!(!dead.exists(), "orphan staging collected");
        assert!(live.exists(), "live tx staging kept");
    }

    /// Issue #303: discarding a rolled-back COPY's staging must also
    /// remove the orphan partition skeleton it created in a brand-new
    /// partition (`.schema` only, no live column files), while never
    /// touching a partition with committed rows (mixed case) or an
    /// empty-but-live epoch partition (column files exist at zero
    /// length). A sidecar certifying nonzero bytes for missing files
    /// is real damage, not a skeleton, and is kept for verify-data.
    #[test]
    fn orphan_skeleton_removed_on_staging_delete_never_live_partition() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let zero_sidecar = |part: &std::path::Path| {
            let mut body = format!("{CHECKSUMS_HEADER}\n");
            for def in schema() {
                body.push_str(&format!("{} 0 00000000\n", def.name));
            }
            let text = format!("{body}#end {:08x}\n", crc32c_fast(body.as_bytes()));
            fs::write(part.join(CHECKSUMS_FILE), text).expect("zero sidecar");
        };
        let mut n = 0usize;

        // Case A (new day, rolled back): .schema + zero sidecar + seg
        // staging only. Deleting the tx staging removes the skeleton.
        // A live epoch sibling exists (as for any real table), which
        // the live-elsewhere guard requires; without one the dir is
        // kept for torn-create healing (covered by the FULL suite's
        // torn-create tests).
        let _epoch = journal_root(root, Date::new(1970, 1, 1).expect("date"), 1);
        let date_a = Date::new(2024, 1, 1).expect("date");
        let part_a = journal_root(root, date_a, 0);
        for def in schema() {
            fs::remove_file(part_a.join(&def.name)).expect("drop live placeholder");
        }
        zero_sidecar(&part_a);
        fs::write(part_a.join(seg_file_name(30, "ts")), vec![0u8; 16]).expect("seg");
        delete_tx_staging_in_partition(&part_a, 30);
        n += 1;
        assert!(!part_a.exists(), "case A: orphan skeleton removed");

        // Case B (mixed existing day): committed live rows + a second
        // tx's seg staging. Deleting staging keeps rows byte-identical.
        let date_b = Date::new(2024, 1, 2).expect("date");
        let part_b = journal_root(root, date_b, 2);
        let live_ts = fs::read(part_b.join("ts")).expect("live ts");
        fs::write(part_b.join(seg_file_name(31, "ts")), vec![0u8; 16]).expect("seg");
        delete_tx_staging_in_partition(&part_b, 31);
        n += 1;
        assert!(part_b.is_dir(), "case B: committed partition kept");
        assert_eq!(fs::read(part_b.join("ts")).expect("live ts after"), live_ts);

        // Case C (epoch-style empty live partition): zero-length live
        // column files exist, so this is a real empty partition.
        let date_c = Date::new(2024, 1, 3).expect("date");
        let part_c = journal_root(root, date_c, 0);
        fs::write(part_c.join(seg_file_name(32, "ts")), vec![0u8; 16]).expect("seg");
        delete_tx_staging_in_partition(&part_c, 32);
        n += 1;
        assert!(
            part_c.join(".schema").exists(),
            "case C: empty live partition kept"
        );
        assert!(part_c.join("ts").exists(), "case C: live column file kept");

        // Case D (real damage, not a skeleton): sidecar certifies
        // nonzero bytes but the live files are gone. Kept untouched.
        let dir_d = tempfile::tempdir().expect("tempdir");
        let part_d = journal_root(dir_d.path(), date_a, 0);
        for def in schema() {
            fs::remove_file(part_d.join(&def.name)).expect("drop live placeholder");
        }
        {
            let mut body = format!("{CHECKSUMS_HEADER}\n");
            body.push_str("ts 16 00000000\nsym 8 00000000\npx 16 00000000\n");
            let text = format!("{body}#end {:08x}\n", crc32c_fast(body.as_bytes()));
            fs::write(part_d.join(CHECKSUMS_FILE), text).expect("nonzero sidecar");
        }
        fs::write(part_d.join(seg_file_name(33, "ts")), vec![0u8; 16]).expect("seg");
        delete_tx_staging_in_partition(&part_d, 33);
        n += 1;
        assert!(
            part_d.join(".schema").exists(),
            "case D: nonzero sidecar kept"
        );

        // The surviving tree (cases B+C, A removed) verifies clean:
        // this is the verify-data rc=0 assertion at unit level.
        let reports = verify_data_dir(root).expect("verify walk");
        n += 1;
        assert!(!reports.is_empty(), "verify walk examined partitions");
        for (path, report) in &reports {
            assert!(
                report.corruption().is_none(),
                "case A-C tree must verify clean, corruption at {}",
                path.display()
            );
        }
        eprintln!("orphan skeleton cases examined: N={n}");
    }

    // --- Storage-audit regression tests (F-05/F-06/F-10/F-11) ---

    /// F-10: recovery must adopt a strictly newer complete orphan
    /// generation instead of deleting it, when `CURRENT` names an
    /// older generation (the flip-reversion window).
    #[test]
    fn f10_recovery_adopts_newer_complete_generation() {
        let dir = tempfile::tempdir().expect("tempdir");
        let part = dir.path().join("2026.01.01").join("trades");
        let gen1 = part.join("gen-000001");
        let gen2 = part.join("gen-000002");
        fs::create_dir_all(&gen1).expect("gen1");
        fs::create_dir_all(&gen2).expect("gen2");
        for def in schema() {
            write_file(&gen1, &def.name, 2 * def.width());
            write_file(&gen2, &def.name, 3 * def.width());
        }
        fs::write(part.join(CURRENT_FILE), "gen-000001\n").expect("CURRENT");
        // Stale flags describing the superseded generation must be
        // discarded (and the removal journalled) before the adopted
        // generation's flags are trusted.
        fs::write(part.join(".attrs"), "sorted ts 1\n").expect("stale attrs");
        let report = recover_partition_dir(&part, &schema()).expect("recovery");
        assert!(
            !part.join(".attrs").exists(),
            "stale attrs discarded on adoption"
        );
        assert_eq!(report.row_count, 3, "adopted generation rows must win");
        assert_eq!(
            fs::read_to_string(part.join(CURRENT_FILE))
                .expect("CURRENT after")
                .trim(),
            "gen-000002",
            "CURRENT must flip to the adopted generation"
        );
        assert!(gen2.is_dir(), "adopted generation retained");
        assert!(!gen1.exists(), "superseded generation collected");
    }

    /// F-10: a directory-sync failure at the `CURRENT` flip must
    /// surface as an error, not be swallowed as best-effort.
    #[test]
    fn f10_flip_current_surfaces_dir_sync_failure() {
        let dir = tempfile::tempdir().expect("tempdir");
        set_sync_dir_fault(true);
        let res = flip_current(dir.path(), "gen-000001");
        set_sync_dir_fault(false);
        assert!(res.is_err(), "flip must fail when its dir fsync fails");
    }

    /// F-05: a staging fsync failure during `publish_new_partition`
    /// must abort the publish before the rename, leaving staging
    /// in place for a retry.
    #[test]
    fn f05_staging_sync_failure_aborts_publish() {
        let dir = tempfile::tempdir().expect("tempdir");
        let part = dir.path().join("2026.01.01").join("trades");
        let staging = part.join(copy_tmp_dir_name(77));
        fs::create_dir_all(&staging).expect("staging");
        crate::types::write_schema_file(&part.join(".schema"), &schema()).expect("schema");
        for def in schema() {
            write_file(&staging, &def.name, 3 * def.width());
        }
        set_staging_sync_fault(true);
        let res = publish_new_partition(&part, 77, &schema(), 3);
        set_staging_sync_fault(false);
        assert!(res.is_err(), "publish must fail on staging sync error");
        assert!(staging.is_dir(), "staging retained for redo after failure");
        assert!(
            !part.join(CURRENT_FILE).exists(),
            "CURRENT must not flip on a failed publish"
        );
        // Retry without the fault completes the commit.
        let rows = publish_new_partition(&part, 77, &schema(), 3).expect("retry publish");
        assert_eq!(rows, 3);
        assert!(!staging.exists(), "staging renamed away on retry");
    }

    /// F-06: when recovery's `.attrs` repair cannot be made
    /// durable (dir sync fails after the file removal), recovery
    /// must error instead of reporting success with a stale flag
    /// left to be trusted on the next open.
    #[test]
    fn f06_recovery_attrs_dir_sync_failure_errors() {
        let dir = tempfile::tempdir().expect("tempdir");
        let part = dir.path().join("part");
        fs::create_dir_all(&part).expect("part dir");
        // ts has a torn 4th row and is unsorted over the first 3;
        // the stored flag wrongly claims sorted.
        let mut ts = Vec::new();
        for v in [300i64, 100, 200, 999] {
            ts.extend_from_slice(&v.to_le_bytes());
        }
        fs::write(part.join("ts"), &ts).expect("ts");
        write_file(&part, "sym", 3 * 4);
        write_file(&part, "px", 3 * 8);
        fs::write(part.join(".attrs"), "sorted ts 1\n").expect("attrs");
        set_sync_dir_fault(true);
        let res = recover_partition_dir(&part, &schema());
        set_sync_dir_fault(false);
        assert!(
            res.is_err(),
            "recovery must surface the failed attrs dir sync, got {res:?}"
        );
    }

    /// F-11: `Partition::close` must surface a failed `.closed`
    /// dir sync instead of reporting a durable seal.
    #[test]
    fn f11_partition_close_surfaces_dir_sync_failure() {
        let dir = tempfile::tempdir().expect("tempdir");
        let part_dir = dir.path().join("part");
        fs::create_dir_all(&part_dir).expect("part dir");
        for def in schema() {
            write_file(&part_dir, &def.name, def.width());
        }
        let mut part = Partition::new(
            part_dir,
            Date::new(2026, 12, 11).expect("date"),
            "trades".to_string(),
            schema(),
        );
        set_sync_dir_fault(true);
        let res = part.close();
        set_sync_dir_fault(false);
        assert!(
            res.is_err(),
            "close must fail when the .closed dir sync fails"
        );
    }

    /// Issue #430 (table test): `create_dir_all_synced` on a
    /// 3-component chain has 3 parent-sync steps (sync root for
    /// `a`, sync `a` for `b`, sync `b` for `c`). Injecting the
    /// fault at EACH step must fail the call, leave every
    /// not-yet-proven component absent or registered unproven,
    /// fail again on an armed retry, and succeed cleanly once
    /// disarmed.
    #[test]
    fn create_dir_all_synced_fails_at_every_step_and_retry_resyncs() {
        let mut cases = 0u32;
        for step in 0..3u64 {
            cases += 1;
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path();
            let a = root.join("a");
            let b = a.join("b");
            let c = b.join("c");
            arm_sync_dir_fault_on_call(step);
            let res = create_dir_all_synced(&c);
            disarm_sync_dir_faults();
            assert!(
                res.is_err(),
                "step {step}: first call must fail, got {res:?}"
            );
            // The failed component (shallow order a,b,c) and every
            // deeper one must be absent or unproven; shallower
            // components already synced this call legitimately exist
            // proven.
            let comps = [&a, &b, &c];
            for comp in &comps[step as usize..] {
                assert!(
                    !comp.exists() || entry_unproven(comp),
                    "step {step}: {} exists but is not registered unproven",
                    comp.display()
                );
            }
            // Armed retry: fail ALL syncs. (Arming the same step
            // index would not map: shallower components stay proven,
            // so the retry's sync sequence is shorter by design.)
            set_sync_dir_fault(true);
            let res2 = create_dir_all_synced(&c);
            set_sync_dir_fault(false);
            assert!(
                res2.is_err(),
                "step {step}: armed retry must fail, got {res2:?}"
            );
            create_dir_all_synced(&c).expect("clean retry");
            for comp in [&a, &b, &c] {
                assert!(
                    comp.is_dir(),
                    "step {step}: {} after clean retry",
                    comp.display()
                );
                assert!(
                    !entry_unproven(comp),
                    "step {step}: {} still unproven after clean retry",
                    comp.display()
                );
            }
        }
        eprintln!("create_dir_all_synced step cases examined: N={cases}");
        assert_eq!(cases, 3);
    }

    // --- DELETE tombstone plumbing (design §4, task 1) ---

    fn test_layout() -> LayoutDesc {
        LayoutDesc {
            epoch: 3,
            body_rows: 100,
            parted_crc: 0xDEAD_BEEF,
            body_crc: 0x1234_5678,
            codec_crc: 0,
        }
    }

    fn write_partition_rows(dir: &std::path::Path, rows: usize) {
        for def in schema() {
            write_file(dir, &def.name, rows * def.width());
        }
    }

    /// Hand-build a tombstone bitmap + pointer under the partition's
    /// CURRENT layout derivation (the task 3/4 fixture shape).
    fn write_tombstone(
        dir: &std::path::Path,
        txid: u64,
        snapshot_end: usize,
        deleted: &[usize],
    ) -> DeletedPointer {
        let mut bm = DeletedBitmap::new(snapshot_end);
        for &row in deleted {
            bm.set(row);
        }
        write_deleted_bitmap(dir, txid, bm.as_bytes()).expect("write bitmap");
        let ptr = DeletedPointer::from_bitmap(
            txid,
            live_generation_name(dir),
            current_layout_desc(dir).expect("layout"),
            &bm,
        );
        ptr.write_atomic(dir).expect("write pointer");
        ptr
    }

    #[test]
    fn deleted_bitmap_roundtrip_boundary_sizes() {
        let dir = tempfile::tempdir().expect("tempdir");
        for snapshot_end in [0usize, 1, 7, 8, 9, 262_144] {
            let mut bm = DeletedBitmap::new(snapshot_end);
            assert_eq!(bm.len(), snapshot_end.div_ceil(8), "len for {snapshot_end}");
            if snapshot_end > 0 {
                bm.set(0);
                bm.set(snapshot_end - 1);
                bm.set(snapshot_end / 2);
            }
            // Out-of-universe rows are never set (§4.2 invariant).
            bm.set(snapshot_end);
            bm.set(snapshot_end + 100);
            let want: Vec<usize> = (0..snapshot_end).filter(|&r| bm.is_set(r)).collect();
            assert_eq!(bm.popcount(), want.len(), "popcount for {snapshot_end}");
            // Staging write -> .bm rename -> read back -> validate.
            let path = write_deleted_bitmap(dir.path(), 42 + snapshot_end as u64, bm.as_bytes())
                .expect("write bitmap");
            assert!(path.exists());
            let raw = read_deleted_bitmap(&path).expect("read bitmap");
            let back = DeletedBitmap::from_bytes(raw, snapshot_end).expect("bitmap parses");
            assert_eq!(back, bm, "round-trip at {snapshot_end} rows");
            assert_eq!(back.popcount_below(snapshot_end), want.len());
            if snapshot_end > 0 {
                assert!(back.is_set(snapshot_end - 1));
                assert!(!back.is_set(snapshot_end));
            }
        }
    }

    #[test]
    fn deleted_bitmap_bit_order_is_lsb_first() {
        let mut bm = DeletedBitmap::new(16);
        bm.set(1);
        bm.set(8);
        bm.set(15);
        assert_eq!(bm.as_bytes(), &[0b10, 0b1000_0001]);
        bm.clear(8);
        assert_eq!(bm.as_bytes(), &[0b10, 0b1000_0000]);
        assert_eq!(bm.popcount(), 2);
        assert_eq!(bm.popcount_below(8), 1);
        assert_eq!(bm.popcount_below(9), 1);
        assert_eq!(bm.popcount_below(16), 2);
    }

    #[test]
    fn deleted_bitmap_successor_or_extends() {
        // §5.4: extend with zeros to the larger snapshot_end, OR bits.
        let mut old = DeletedBitmap::new(8);
        old.set(1);
        let mut new = DeletedBitmap::new(16);
        new.set(9);
        new.or_extend(&old);
        assert_eq!(new.snapshot_end(), 16);
        assert!(new.is_set(1) && new.is_set(9));
        assert_eq!(new.popcount(), 2);
        // Reverse order: old extended by the new universe.
        let mut successor = old.clone();
        successor.or_extend(&new);
        assert_eq!(successor, new);
    }

    #[test]
    fn deleted_pointer_roundtrip_whole_mode_and_legacy_gen() {
        let mut bm = DeletedBitmap::new(9);
        bm.set(0);
        bm.set(8);
        let ptr = DeletedPointer::from_bitmap(77, "-".to_string(), test_layout(), &bm);
        assert_eq!(ptr.bitmap_len, 2);
        assert_eq!(ptr.deleted_count, 2);
        assert_eq!(ptr.crc32c, crate::repl::log::crc32c(bm.as_bytes()));
        let line = ptr.to_line();
        assert!(
            line.starts_with("v1 77 - 3 100 deadbeef 12345678 9 2 2 "),
            "{line}"
        );
        assert!(line.ends_with('\n'));
        assert_eq!(DeletedPointer::parse_line(&line).expect("parse"), ptr);

        // Whole mode: length 0, crc 0, deleted_count == snapshot_end.
        let whole = DeletedPointer::for_whole_partition(78, "gen-000003".into(), test_layout(), 41);
        let line = whole.to_line();
        assert!(line.contains(" gen-000003 "), "{line}");
        let parsed = DeletedPointer::parse_line(&line).expect("parse whole");
        assert_eq!(parsed, whole);
        assert_eq!(parsed.bitmap_len, 0);
        assert_eq!(parsed.crc32c, 0);
        assert_eq!(parsed.deleted_count, 41);
    }

    #[test]
    fn deleted_pointer_file_write_read_and_live_gen() {
        let dir = tempfile::tempdir().expect("tempdir");
        // Legacy generation 0: no CURRENT -> "-".
        assert_eq!(live_generation_name(dir.path()), "-");
        let mut bm = DeletedBitmap::new(5);
        bm.set(2);
        let ptr = DeletedPointer::from_bitmap(9, "-".into(), test_layout(), &bm);
        ptr.write_atomic(dir.path()).expect("write pointer");
        assert_eq!(
            DeletedPointer::read_from(dir.path()).expect("read pointer"),
            Some(ptr.clone())
        );
        // Gen-named generation resolves from CURRENT.
        fs::write(dir.path().join(CURRENT_FILE), "gen-000003\n").expect("CURRENT");
        assert_eq!(live_generation_name(dir.path()), "gen-000003");
        // Absent pointer reads as None (never-deleted partition).
        let other = tempfile::tempdir().expect("tempdir");
        assert_eq!(
            DeletedPointer::read_from(other.path()).expect("absent"),
            None
        );
        assert_eq!(
            LayoutDesc::read_from(other.path()).expect("absent layout"),
            None
        );
        // .layout round-trip.
        test_layout()
            .write_atomic(dir.path())
            .expect("write layout");
        assert_eq!(
            LayoutDesc::read_from(dir.path()).expect("read layout"),
            Some(test_layout())
        );
        assert_eq!(
            LayoutDesc::parse_line(&test_layout().to_line()).expect("parse layout"),
            test_layout()
        );
    }

    #[test]
    fn deleted_pointer_validation_rejects_corruption() {
        let layout = test_layout();
        let mut bm = DeletedBitmap::new(9);
        bm.set(0);
        bm.set(8);
        let ptr = DeletedPointer::from_bitmap(5, "gen-000001".into(), layout, &bm);
        let ok = validate_deleted_pointer(&ptr, bm.as_bytes(), "gen-000001", &layout, 100);
        assert_eq!(ok.expect("valid"), DeletedPointerState::Live);

        // Corrupt CRC: flip a tombstone bit without fixing the pointer.
        let mut corrupt = bm.as_bytes().to_vec();
        corrupt[0] ^= 0b10;
        assert!(matches!(
            validate_deleted_pointer(&ptr, &corrupt, "gen-000001", &layout, 100),
            Err(Error::CorruptColumnFile(_))
        ));

        // Truncated bitmap: file shorter than pointer bitmap_len.
        assert!(matches!(
            validate_deleted_pointer(&ptr, &bm.as_bytes()[..1], "gen-000001", &layout, 100),
            Err(Error::CorruptColumnFile(_))
        ));

        // Popcount mismatch: pointer count lies (CRC recomputed so
        // only the popcount cross-check can catch it).
        let mut lying = ptr.clone();
        lying.deleted_count += 1;
        assert!(matches!(
            validate_deleted_pointer(&lying, bm.as_bytes(), "gen-000001", &layout, 100),
            Err(Error::CorruptColumnFile(_))
        ));

        // Padding bits beyond snapshot_end are rejected (§18).
        let mut padded = bm.as_bytes().to_vec();
        padded[1] |= 0b10; // row 9 >= snapshot_end 9
        assert!(matches!(
            DeletedBitmap::from_bytes(padded.clone(), 9),
            Err(Error::CorruptColumnFile(_))
        ));

        // snapshot_end beyond recovered physical rows is corruption.
        assert!(matches!(
            validate_deleted_pointer(&ptr, bm.as_bytes(), "gen-000001", &layout, 8),
            Err(Error::CorruptColumnFile(_))
        ));

        // Whole-mode inconsistencies are corruption, not inert.
        let whole = DeletedPointer::for_whole_partition(6, "gen-000001".into(), layout, 10);
        assert_eq!(
            validate_deleted_pointer(&whole, &[], "gen-000001", &layout, 10).expect("whole valid"),
            DeletedPointerState::Live
        );
        let mut bad_whole = whole.clone();
        bad_whole.deleted_count = 9;
        assert!(matches!(
            validate_deleted_pointer(&bad_whole, &[], "gen-000001", &layout, 10),
            Err(Error::CorruptColumnFile(_))
        ));
        assert!(matches!(
            validate_deleted_pointer(&whole, &[0], "gen-000001", &layout, 10),
            Err(Error::CorruptColumnFile(_))
        ));
    }

    #[test]
    fn deleted_pointer_and_layout_parse_reject_malformed_lines() {
        // A committed pointer that cannot be parsed must fail loudly
        // (CorruptColumnFile), never be silently treated as absent
        // (§18 step 4: dropping it would resurrect acked deletions).
        for bad in [
            "",
            "v2 5 - 3 100 deadbeef 12345678 9 2 2 00000000\n",
            "v1 five - 3 100 deadbeef 12345678 9 2 2 00000000\n",
            "v1 5 nowhere 3 100 deadbeef 12345678 9 2 2 00000000\n",
            "v1 5 - 3 100 deadbeef 12345678 9 2 2\n",
            "v1 5 - 3 100 deadbeef 12345678 9 2 2 00000000 extra\n",
            "v1 5 - 3 100 xyz 12345678 9 2 2 00000000\n",
        ] {
            assert!(
                matches!(
                    DeletedPointer::parse_line(bad),
                    Err(Error::CorruptColumnFile(_))
                ),
                "pointer line must be rejected: {bad:?}"
            );
        }
        for bad in [
            "",
            "v2 3 100 deadbeef 12345678\n",
            "v1 3 100 deadbeef\n",
            "v1 3 100 deadbeef 12345678 extra\n",
        ] {
            assert!(
                matches!(
                    LayoutDesc::parse_line(bad),
                    Err(Error::CorruptColumnFile(_))
                ),
                "layout line must be rejected: {bad:?}"
            );
        }
    }

    #[test]
    fn deleted_pointer_gen_or_layout_mismatch_is_inert() {
        let layout = test_layout();
        let bm = DeletedBitmap::new(4);
        let ptr = DeletedPointer::from_bitmap(5, "gen-000001".into(), layout, &bm);
        // Generation flip superseded the pointer: inert, not an error.
        assert_eq!(
            validate_deleted_pointer(&ptr, bm.as_bytes(), "gen-000002", &layout, 100)
                .expect("inert gen"),
            DeletedPointerState::InertGenMismatch
        );
        // Layout event intervened (descriptor moved): inert, not error.
        let moved = LayoutDesc {
            epoch: layout.epoch + 1,
            ..layout
        };
        assert_eq!(
            validate_deleted_pointer(&ptr, bm.as_bytes(), "gen-000001", &moved, 100)
                .expect("inert layout"),
            DeletedPointerState::InertLayoutMismatch
        );
    }

    #[test]
    fn partition_deleted_slot_defaults_absent_and_snapshot_pins() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut part = Partition::new(
            dir.path().to_path_buf(),
            Date::new(2026, 12, 11).expect("date"),
            "trades".to_string(),
            schema(),
        );
        assert!(part.deleted_state().is_none(), "absent by default");
        let bm = DeletedBitmap::new(4);
        let ptr = DeletedPointer::from_bitmap(3, "-".into(), test_layout(), &bm);
        let state = Arc::new(DeletedState::from_validated(&ptr, bm.as_bytes().to_vec()));
        part.set_deleted_state(Some(Arc::clone(&state)));
        let snap = part.snapshot_clone(4);
        assert!(Arc::ptr_eq(snap.deleted_state().expect("pinned"), &state));
        // Re-seeding/clearing the template must not move the snapshot.
        part.set_deleted_state(None);
        assert!(part.deleted_state().is_none());
        assert!(snap.deleted_state().is_some(), "snapshot pin survives");
        // Whole-mode DeletedState semantics (§4.4).
        let whole_ptr = DeletedPointer::for_whole_partition(4, "-".into(), test_layout(), 10);
        let whole = DeletedState::from_validated(&whole_ptr, Vec::new());
        assert!(whole.is_whole_mode());
        assert!(whole.is_deleted(9) && !whole.is_deleted(10));
        assert_eq!(whole.deleted_below(15), 10);
        assert_eq!(whole.live_below(15), 5);
    }

    #[test]
    fn deleted_state_any_deleted_in_gates_ranges() {
        let dir = tempfile::tempdir().expect("tempdir");
        let ptr = write_tombstone(dir.path(), 11, 10, &[2, 9]);
        let state = load_deleted_state(dir.path(), 10)
            .expect("load")
            .expect("live state");
        assert_eq!(state.txid, ptr.txid);
        assert!(!state.any_deleted_in(0..2));
        assert!(state.any_deleted_in(2..3));
        assert!(!state.any_deleted_in(3..9));
        assert!(state.any_deleted_in(9..10));
        assert!(!state.any_deleted_in(10..20), "beyond snapshot_end");
        assert!(!state.any_deleted_in(5..5), "empty range");
        assert!(state.any_deleted_in(0..10));
        assert!(state.any_deleted_in(1..3), "edge byte masking");
        assert!(!state.any_deleted_in(3..8));

        // Whole mode: every in-universe row counts.
        let whole_ptr =
            DeletedPointer::for_whole_partition(12, "-".into(), LayoutDesc::default(), 10);
        whole_ptr.write_atomic(dir.path()).expect("whole pointer");
        let whole = load_deleted_state(dir.path(), 10)
            .expect("load whole")
            .expect("whole state");
        assert!(whole.is_whole_mode());
        assert!(whole.any_deleted_in(0..1));
        assert!(whole.any_deleted_in(9..10));
        assert!(!whole.any_deleted_in(10..11));
    }

    #[test]
    fn deleted_word_matches_per_row_bits_at_all_alignments() {
        // Word-at-a-time bitmap access (design section 19): for
        // every start alignment, `deleted_word` bit j must equal
        // `is_deleted(start + j)`, including the snapshot_end tail.
        let n = 200usize;
        let mut bm = DeletedBitmap::new(n);
        let deleted_rows: Vec<usize> = (0..n).filter(|i| i % 3 == 0 || i % 64 == 63).collect();
        for &r in &deleted_rows {
            bm.set(r);
        }
        let ptr = DeletedPointer::from_bitmap(31, "-".into(), test_layout(), &bm);
        let state = DeletedState::from_validated(&ptr, bm.as_bytes().to_vec());
        for start in 0..n {
            let word = state.deleted_word(start);
            for j in 0..64usize {
                let row = start + j;
                let expect = row < n && state.is_deleted(row);
                assert_eq!(
                    ((word >> j) & 1) == 1,
                    expect,
                    "start {start} bit {j} (row {row})"
                );
            }
        }
        assert_eq!(state.deleted_word(n), 0, "beyond snapshot_end");
        assert_eq!(state.deleted_word(n + 100), 0);
        // Whole mode: every in-universe bit set, tail masked.
        let whole_ptr = DeletedPointer::for_whole_partition(32, "-".into(), test_layout(), 10);
        let whole = DeletedState::from_validated(&whole_ptr, Vec::new());
        assert_eq!(whole.deleted_word(0), (1u64 << 10) - 1, "rows 0..10 set");
        assert_eq!(
            whole.deleted_word(8),
            0b11,
            "only rows 8,9 below snapshot_end"
        );
        assert_eq!(whole.deleted_word(10), 0);
        // deleted_below word-popcount agrees with per-row counting.
        for end in 0..=n + 5 {
            let expect = (0..end.min(n)).filter(|&r| state.is_deleted(r)).count();
            assert_eq!(state.deleted_below(end), expect, "deleted_below({end})");
        }
    }

    #[test]
    fn crc32c_fast_matches_software_reference() {
        // The hardware path (where present) must be bit-identical
        // to the software CRC32C: pointers store CRCs that other
        // modules validate with the reference implementation.
        assert_eq!(crc32c_fast(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c_fast(b""), 0);
        let mut state = 0x1234_5678_9ABC_DEFCu64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 32) as u8
        };
        for len in (0..300usize).chain([511, 512, 513, 4095, 4096, 4097, 65_537, 1_000_003]) {
            let data: Vec<u8> = (0..len).map(|_| next()).collect();
            assert_eq!(
                crc32c_fast(&data),
                crate::repl::log::crc32c(&data),
                "len {len}"
            );
        }
    }

    #[test]
    fn deleted_bitmap_or_word_and_chunk_bytes_count_newly() {
        let n = 130usize;
        let mut bm = DeletedBitmap::new(n);
        bm.set(1);
        bm.set(64);
        // Word at 0: bits for rows 0..64 with rows 1 and 2 set ->
        // only row 2 is newly set.
        let newly = bm.or_word(0, 0b110);
        assert_eq!(newly, 1);
        assert!(bm.is_set(1) && bm.is_set(2) && !bm.is_set(3));
        // Unaligned word at 63: rows 63 and 64 (64 already set).
        let newly = bm.or_word(63, 0b11);
        assert_eq!(newly, 1, "row 63 new, row 64 already set");
        assert!(bm.is_set(63) && bm.is_set(64));
        // Tail word at 128: only rows 128,129 are in-universe; the
        // high bits of the supplied word must be masked off.
        let newly = bm.or_word(128, u64::MAX);
        assert_eq!(newly, 2);
        assert_eq!(bm.popcount(), 6, "rows 1,2,63,64,128,129");
        assert!(bm.as_bytes().last().is_some_and(|b| b & 0xFC == 0));

        // Chunk-bytes merge (the DELETE scan path): OR + newly.
        let mut bm2 = DeletedBitmap::new(n);
        bm2.set(10);
        let chunk: Vec<u8> = {
            let mut c = DeletedBitmap::new(64);
            c.set(10);
            c.set(11);
            c.set(63);
            c.as_bytes().to_vec()
        };
        assert_eq!(bm2.or_chunk_bytes(0, &chunk), 2, "rows 11,63 newly set");
        assert!(bm2.is_set(10) && bm2.is_set(11) && bm2.is_set(63));
        assert_eq!(bm2.or_chunk_bytes(0, &chunk), 0, "idempotent re-merge");

        // fill_below expands a whole-mode predecessor byte-wise.
        let mut bm3 = DeletedBitmap::new(n);
        bm3.fill_below(70);
        assert_eq!(bm3.popcount(), 70);
        assert!(bm3.is_set(69) && !bm3.is_set(70));
        bm3.fill_below(0);
        assert_eq!(bm3.popcount(), 70, "fill_below(0) is a no-op");
    }

    #[test]
    fn load_deleted_state_inert_and_corrupt_cases() {
        // Live pointer loads; corrupt bitmap (CRC flip) is a hard error.
        let dir = tempfile::tempdir().expect("tempdir");
        write_partition_rows(dir.path(), 10);
        write_tombstone(dir.path(), 21, 10, &[0, 3]);
        let state = load_deleted_state(dir.path(), 10)
            .expect("load")
            .expect("live");
        assert!(state.is_deleted(0) && state.is_deleted(3) && !state.is_deleted(1));
        let bm_path = dir.path().join(deleted_bitmap_file_name(21));
        let mut bytes = fs::read(&bm_path).expect("read bitmap");
        bytes[0] ^= 0b1_0000;
        fs::write(&bm_path, &bytes).expect("corrupt bitmap");
        assert!(
            matches!(
                load_deleted_state(dir.path(), 10),
                Err(Error::CorruptColumnFile(_))
            ),
            "corrupt live bitmap must be a hard error"
        );

        // Missing bitmap under a live pointer is corruption too.
        let dir = tempfile::tempdir().expect("tempdir");
        write_partition_rows(dir.path(), 10);
        write_tombstone(dir.path(), 22, 10, &[1]);
        fs::remove_file(dir.path().join(deleted_bitmap_file_name(22))).expect("remove bitmap");
        assert!(matches!(
            load_deleted_state(dir.path(), 10),
            Err(Error::CorruptColumnFile(_))
        ));

        // Gen mismatch => inert (None), even with the bitmap absent.
        let dir = tempfile::tempdir().expect("tempdir");
        write_partition_rows(dir.path(), 10);
        let bm = DeletedBitmap::new(10);
        let ptr = DeletedPointer::from_bitmap(23, "gen-000001".into(), LayoutDesc::default(), &bm);
        ptr.write_atomic(dir.path()).expect("pointer");
        assert!(load_deleted_state(dir.path(), 10)
            .expect("inert gen loads as absent")
            .is_none());

        // Layout mismatch (persisted .layout moved) => inert.
        let dir = tempfile::tempdir().expect("tempdir");
        write_partition_rows(dir.path(), 10);
        write_tombstone(dir.path(), 24, 10, &[4]);
        LayoutDesc {
            epoch: 9,
            ..LayoutDesc::default()
        }
        .write_atomic(dir.path())
        .expect("layout");
        assert!(load_deleted_state(dir.path(), 10)
            .expect("inert layout loads as absent")
            .is_none());

        // Snapshot_end past physical rows => corruption.
        let dir = tempfile::tempdir().expect("tempdir");
        write_partition_rows(dir.path(), 10);
        write_tombstone(dir.path(), 25, 10, &[4]);
        assert!(matches!(
            load_deleted_state(dir.path(), 4),
            Err(Error::CorruptColumnFile(_))
        ));
    }

    #[test]
    fn load_deleted_state_retries_when_bitmap_gc_races_pointer() {
        // #391: a reader that read pointer tx31 passes the gen/layout
        // check, then (paused here) a successor DELETE publishes tx32
        // and GCs the tx31 bitmap -- the exact exec.rs publish+GC
        // order. On the unfixed code the bitmap open fails ENOENT and
        // surfaces as a spurious CorruptColumnFile; the fixed loader
        // re-reads the pointer, sees it was superseded, and loads tx32.
        let dir = tempfile::tempdir().expect("tempdir");
        write_partition_rows(dir.path(), 10);
        write_tombstone(dir.path(), 31, 10, &[1]);
        let root = dir.path().to_path_buf();
        let hook_root = root.clone();
        set_overlay_load_pause_hook(
            root.clone(),
            Box::new(move || {
                write_tombstone(&hook_root, 32, 10, &[1, 2]);
                let _ = fs::remove_file(hook_root.join(deleted_bitmap_file_name(31)));
            }),
        );
        eprintln!("churn391 race cases N=1");
        let state = load_deleted_state(dir.path(), 10)
            .expect("superseded bitmap GC must not surface as corrupt")
            .expect("live successor state");
        assert_eq!(state.txid, 32, "loader must return the successor pointer");
        assert!(state.is_deleted(1) && state.is_deleted(2) && !state.is_deleted(0));
    }

    #[test]
    fn current_layout_desc_derives_from_parted_then_prefers_layout_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        // Unsealed, no .layout: zero descriptor.
        assert_eq!(
            current_layout_desc(dir.path()).expect("default"),
            LayoutDesc::default()
        );
        // Sealed cluster column: derived from the .parted offsets.
        let parted = PartedIndex::new(vec![0, 2, 5], 5, 1).expect("parted");
        // CRC-valid `.attrs` (readers distrust trailer-less files, #390).
        fs::write(
            dir.path().join(".attrs"),
            attributes::format_attrs_full(&BTreeMap::new(), &BTreeMap::new(), Some("sym")),
        )
        .expect("attrs");
        parted.save(dir.path(), "sym").expect("save parted");
        let mut offset_bytes = Vec::new();
        for o in [0u64, 2, 5] {
            offset_bytes.extend_from_slice(&o.to_le_bytes());
        }
        let derived = current_layout_desc(dir.path()).expect("derived");
        assert_eq!(derived.epoch, 0);
        assert_eq!(derived.body_rows, 5);
        assert_eq!(derived.parted_crc, crate::repl::log::crc32c(&offset_bytes));
        // No dictionary file two levels up in this fixture: present
        // slots hash as empty strings, exactly as the seal-time
        // computation would hash them with an empty dictionary.
        assert_eq!(derived.body_crc, body_crc(&[0, 2, 5], &[]));
        assert_ne!(derived.body_crc, 0);
        // A persisted .layout wins over derivation.
        test_layout().write_atomic(dir.path()).expect("layout");
        assert_eq!(
            current_layout_desc(dir.path()).expect("persisted"),
            test_layout()
        );
    }

    #[test]
    fn body_crc_depends_only_on_present_strings_and_runs() {
        let dict = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        // Slots: A x2, X x0, B x1, NULL x0. (offsets len = 3 + 2)
        let with_unrelated = body_crc(&[0, 2, 2, 3, 3], &dict(&["A", "X", "B"]));
        // Same present runs, but the unrelated entry X is gone and B
        // sits at a different raw id: identical descriptor.
        let without_unrelated = body_crc(&[0, 2, 3, 3], &dict(&["A", "B"]));
        assert_eq!(with_unrelated, without_unrelated);
        // Trailing append-only growth (new slots never present in the
        // body) does not move it either.
        let grown = body_crc(&[0, 2, 3, 3, 3], &dict(&["A", "B", "NEW", "NEWER"]));
        assert_eq!(with_unrelated, grown);
        // A different string in a PRESENT slot changes it.
        let renamed = body_crc(&[0, 2, 3, 3], &dict(&["A", "C"]));
        assert_ne!(with_unrelated, renamed);
        // Different run lengths change it.
        let longer = body_crc(&[0, 3, 4, 4], &dict(&["A", "B"]));
        assert_ne!(without_unrelated, longer);
        // The NULL bucket is part of the body identity and distinct
        // from an empty-string symbol slot.
        let nulls = body_crc(&[0, 2, 3, 4], &dict(&["A", "B"]));
        assert_ne!(without_unrelated, nulls);
        let empty_sym = body_crc(&[0, 2, 3, 3], &dict(&["A", ""]));
        assert_ne!(with_unrelated, empty_sym);
    }

    #[test]
    fn crc32c_stream_matches_one_shot() {
        let data: Vec<u8> = (0..10_000u32).map(|i| (i % 251) as u8).collect();
        let mut stream = Crc32cStream::new();
        let mut pos = 0;
        for chunk in [1usize, 7, 64, 3, 1024, 13, 4096, 5, 2048, 511, 17] {
            let end = (pos + chunk).min(data.len());
            stream.update(&data[pos..end]);
            pos = end;
        }
        stream.update(&data[pos..]);
        assert_eq!(stream.finish(), crc32c_fast(&data));
        assert_eq!(Crc32cStream::new().finish(), crc32c_fast(&[]));
    }

    #[test]
    fn body_content_crc_pins_values_order_and_body_bound() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let write_col = |name: &str, bytes: &[u8]| {
            fs::write(root.join(name), bytes).expect("col");
        };
        let ts: Vec<u8> = [10i64, 20, 30]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect();
        let sym: Vec<u8> = [7u32, 7, 9].iter().flat_map(|v| v.to_le_bytes()).collect();
        let px: Vec<u8> = [1.5f64, 2.5, 3.5]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect();
        write_col("ts", &ts);
        write_col("sym", &sym);
        write_col("px", &px);
        let before = body_content_crc(root, &schema(), 3).expect("crc");
        // Within-slice swap (rows 0/1 share symbol 7): the run-based
        // CRC cannot see it, the content CRC must change.
        let swapped: Vec<u8> = [2.5f64, 1.5, 3.5]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect();
        write_col("px", &swapped);
        let after = body_content_crc(root, &schema(), 3).expect("crc swapped");
        assert_ne!(before, after);
        let dict: Vec<String> = vec!["A".to_string(), "B".to_string()];
        assert_eq!(
            body_crc(&[0, 2, 3, 3], &dict),
            body_crc(&[0, 2, 3, 3], &dict),
            "run CRC is unchanged by the swap (documented blind spot)"
        );
        // Tail rows past body_rows do not enter the hash: appending a
        // fourth row to every column leaves the body CRC unchanged.
        write_col("px", &swapped);
        for (name, extra) in [
            ("ts", 40i64.to_le_bytes().to_vec()),
            ("sym", 9u32.to_le_bytes().to_vec()),
            ("px", 4.5f64.to_le_bytes().to_vec()),
        ] {
            let mut cur = fs::read(root.join(name)).expect("read col");
            cur.extend_from_slice(&extra);
            write_col(name, &cur);
        }
        assert_eq!(
            body_content_crc(root, &schema(), 3).expect("crc tail"),
            after
        );
        // A short/missing column hashes zero-padded, deterministically.
        write_col("px", &[0u8; 8]);
        let short1 = body_content_crc(root, &schema(), 3).expect("crc short");
        let short2 = body_content_crc(root, &schema(), 3).expect("crc short again");
        assert_eq!(short1, short2);
        assert_ne!(short1, after);
    }

    #[test]
    fn recover_deleted_pointers_gcs_inert_and_orphans_keeps_live() {
        // Live pointer survives; .bm.tmp / .deleted.tmp / orphan .bm go.
        let dir = tempfile::tempdir().expect("tempdir");
        write_partition_rows(dir.path(), 10);
        write_tombstone(dir.path(), 31, 10, &[1, 8]);
        fs::write(dir.path().join(".del-31.bm.tmp"), b"partial").expect("tmp");
        fs::write(dir.path().join(".deleted.tmp"), b"v1 junk\n").expect("ptr tmp");
        fs::write(dir.path().join(".del-999.bm"), b"orphan").expect("orphan");
        recover_deleted_pointers(dir.path(), &schema()).expect("recover");
        assert!(dir.path().join(DELETED_POINTER_FILE).exists());
        assert!(dir.path().join(deleted_bitmap_file_name(31)).exists());
        assert!(!dir.path().join(".del-31.bm.tmp").exists());
        assert!(!dir.path().join(".deleted.tmp").exists());
        assert!(!dir.path().join(".del-999.bm").exists());
        assert_eq!(
            load_deleted_state(dir.path(), 10)
                .expect("still live")
                .expect("state")
                .deleted_count,
            2
        );

        // Inert (gen mismatch): pointer + bitmap GC'd, nothing seeded.
        let dir = tempfile::tempdir().expect("tempdir");
        write_partition_rows(dir.path(), 10);
        let bm = DeletedBitmap::new(10);
        write_deleted_bitmap(dir.path(), 32, bm.as_bytes()).expect("bitmap");
        DeletedPointer::from_bitmap(32, "gen-000001".into(), LayoutDesc::default(), &bm)
            .write_atomic(dir.path())
            .expect("pointer");
        recover_deleted_pointers(dir.path(), &schema()).expect("recover inert");
        assert!(!dir.path().join(DELETED_POINTER_FILE).exists());
        assert!(!dir.path().join(deleted_bitmap_file_name(32)).exists());

        // Corrupt live bitmap: hard error, pointer left in place.
        let dir = tempfile::tempdir().expect("tempdir");
        write_partition_rows(dir.path(), 10);
        write_tombstone(dir.path(), 33, 10, &[2]);
        let bm_path = dir.path().join(deleted_bitmap_file_name(33));
        let mut bytes = fs::read(&bm_path).expect("bitmap");
        bytes[0] ^= 0b100;
        fs::write(&bm_path, &bytes).expect("corrupt");
        assert!(matches!(
            recover_deleted_pointers(dir.path(), &schema()),
            Err(Error::CorruptColumnFile(_))
        ));
        assert!(dir.path().join(DELETED_POINTER_FILE).exists());
    }

    /// F7 recovery deferral: a live tombstone pointer whose
    /// `snapshot_end` exceeds the recovered physical rows (crash
    /// mid-DROP `remove_dir_all` can leave `.deleted` after the
    /// column files are gone) hard-refuses boot in a WAL-less
    /// standalone dir, but defers to WAL replay when `<root>/wal`
    /// exists — replay re-applies the resolving DROP/DELETE record
    /// before the pointer is validated again.
    #[test]
    fn recover_deleted_pointers_defers_snapshot_overrun_to_wal_replay() {
        // No WAL: hard error (standalone behaviour unchanged).
        let dir = tempfile::tempdir().expect("tempdir");
        let part = dir.path().join("2026.12.11").join("t");
        fs::create_dir_all(&part).expect("part dir");
        write_partition_rows(&part, 3);
        write_tombstone(&part, 77, 10, &[1]);
        assert!(!deleted_pointer_deferred(&part, 3));
        assert!(matches!(
            recover_deleted_pointers(&part, &schema()),
            Err(Error::CorruptColumnFile(_))
        ));

        // WAL present: deferred, pointer + bitmap kept byte-intact.
        let dir = tempfile::tempdir().expect("tempdir");
        let part = dir.path().join("2026.12.11").join("t");
        fs::create_dir_all(&part).expect("part dir");
        fs::create_dir_all(dir.path().join("wal")).expect("wal dir");
        write_partition_rows(&part, 3);
        write_tombstone(&part, 77, 10, &[1]);
        assert!(deleted_pointer_deferred(&part, 3));
        // Healthy bounds never defer.
        assert!(!deleted_pointer_deferred(&part, 10));
        recover_deleted_pointers(&part, &schema()).expect("deferred to replay");
        assert!(part.join(DELETED_POINTER_FILE).exists());
        assert!(part.join(deleted_bitmap_file_name(77)).exists());
    }

    fn write_live_updated(dir: &std::path::Path, txid: u64) -> UpdatedPointer {
        let gen_name = live_generation_name(dir);
        let layout = current_layout_desc(dir).expect("layout");
        write_updated_patch_file(dir, txid, &[]).expect("write patch");
        let ptr = UpdatedPointer::from_patches(txid, gen_name, layout, 0, &[], &[]);
        ptr.write_atomic(dir).expect("write pointer");
        ptr
    }

    #[test]
    fn gc_inert_overlay_artifacts_drops_stale_keeps_live_and_respects_temps() {
        // Live pointers + artifacts survive; orphans and staging temps go.
        let dir = tempfile::tempdir().expect("tempdir");
        write_partition_rows(dir.path(), 10);
        write_tombstone(dir.path(), 71, 10, &[1, 4]);
        let updated = write_live_updated(dir.path(), 72);
        assert_eq!(
            UpdatedPointer::read_from(dir.path())
                .expect("read")
                .as_ref(),
            Some(&updated)
        );
        fs::write(dir.path().join(".deleted.tmp"), b"junk").expect("tmp");
        fs::write(dir.path().join(".updated.tmp"), b"junk").expect("tmp");
        fs::write(dir.path().join(".del-71.bm.tmp"), b"partial").expect("tmp");
        fs::write(dir.path().join(".upd-72.bin.tmp"), b"partial").expect("tmp");
        fs::write(dir.path().join(".del-999.bm"), b"orphan").expect("orphan");
        fs::write(dir.path().join(".upd-999.bin"), b"orphan").expect("orphan");
        gc_inert_overlay_artifacts(dir.path(), true);
        assert!(dir.path().join(DELETED_POINTER_FILE).exists());
        assert!(dir.path().join(UPDATED_POINTER_FILE).exists());
        assert!(dir.path().join(deleted_bitmap_file_name(71)).exists());
        assert!(dir.path().join(updated_patch_file_name(72)).exists());
        assert!(!dir.path().join(".deleted.tmp").exists());
        assert!(!dir.path().join(".updated.tmp").exists());
        assert!(!dir.path().join(".del-71.bm.tmp").exists());
        assert!(!dir.path().join(".upd-72.bin.tmp").exists());
        assert!(!dir.path().join(".del-999.bm").exists());
        assert!(!dir.path().join(".upd-999.bin").exists());

        // Stale generation/layout pointers are inert: pointer + artifact
        // go, while `clean_temps = false` leaves staging temps alone.
        let dir = tempfile::tempdir().expect("tempdir");
        write_partition_rows(dir.path(), 10);
        let bm = DeletedBitmap::new(10);
        write_deleted_bitmap(dir.path(), 73, bm.as_bytes()).expect("bitmap");
        DeletedPointer::from_bitmap(73, "gen-000001".into(), LayoutDesc::default(), &bm)
            .write_atomic(dir.path())
            .expect("pointer");
        let mut stale_layout = current_layout_desc(dir.path()).expect("layout");
        stale_layout.epoch += 7;
        write_updated_patch_file(dir.path(), 74, &[]).expect("patch");
        UpdatedPointer::from_patches(
            74,
            live_generation_name(dir.path()),
            stale_layout,
            0,
            &[],
            &[],
        )
        .write_atomic(dir.path())
        .expect("pointer");
        fs::write(dir.path().join(".deleted.tmp"), b"junk").expect("tmp");
        fs::write(dir.path().join(".del-74.bm.tmp"), b"partial").expect("tmp");
        gc_inert_overlay_artifacts(dir.path(), false);
        assert!(!dir.path().join(DELETED_POINTER_FILE).exists());
        assert!(!dir.path().join(deleted_bitmap_file_name(73)).exists());
        assert!(!dir.path().join(UPDATED_POINTER_FILE).exists());
        assert!(!dir.path().join(updated_patch_file_name(74)).exists());
        assert!(dir.path().join(".deleted.tmp").exists());
        assert!(dir.path().join(".del-74.bm.tmp").exists());
        gc_inert_overlay_artifacts(dir.path(), true);
        assert!(!dir.path().join(".deleted.tmp").exists());
        assert!(!dir.path().join(".del-74.bm.tmp").exists());

        // ALTER-carry marker rebinds stale pointers instead of dropping.
        let dir = tempfile::tempdir().expect("tempdir");
        write_partition_rows(dir.path(), 10);
        write_tombstone(dir.path(), 75, 10, &[2]);
        write_live_updated(dir.path(), 78);
        fs::write(
            dir.path().join(".alter-complete"),
            "carry_deleted=1\ncarry_updated=1\n",
        )
        .expect("marker");
        let live_layout = current_layout_desc(dir.path()).expect("layout");
        let mut stale_layout = live_layout;
        stale_layout.epoch += 3;
        let mut dptr = DeletedPointer::read_from(dir.path())
            .expect("read")
            .expect("ptr");
        dptr.layout = stale_layout;
        dptr.write_atomic(dir.path()).expect("stale pointer");
        let mut uptr = UpdatedPointer::read_from(dir.path())
            .expect("read")
            .expect("ptr");
        uptr.layout = stale_layout;
        uptr.write_atomic(dir.path()).expect("stale pointer");
        gc_inert_overlay_artifacts(dir.path(), true);
        let drebound = DeletedPointer::read_from(dir.path())
            .expect("read")
            .expect("kept");
        assert_eq!(drebound.txid, 75);
        assert_eq!(drebound.layout, live_layout);
        assert!(dir.path().join(deleted_bitmap_file_name(75)).exists());
        let urebound = UpdatedPointer::read_from(dir.path())
            .expect("read")
            .expect("kept");
        assert_eq!(urebound.txid, 78);
        assert_eq!(urebound.layout, live_layout);
        assert!(dir.path().join(updated_patch_file_name(78)).exists());

        // Unparseable pointer: family is left for recovery, but temps still
        // clean; the other family's orphan GC still runs.
        let dir = tempfile::tempdir().expect("tempdir");
        write_partition_rows(dir.path(), 10);
        fs::write(dir.path().join(DELETED_POINTER_FILE), b"v1 not a pointer\n").expect("corrupt");
        fs::write(dir.path().join(deleted_bitmap_file_name(76)), b"keep").expect("orphan");
        fs::write(dir.path().join(".deleted.tmp"), b"junk").expect("tmp");
        fs::write(dir.path().join(".del-77.bm"), b"orphan").expect("orphan");
        fs::write(dir.path().join(".upd-77.bin"), b"orphan").expect("orphan");
        gc_inert_overlay_artifacts(dir.path(), true);
        assert!(dir.path().join(DELETED_POINTER_FILE).exists());
        assert!(dir.path().join(deleted_bitmap_file_name(76)).exists());
        assert!(dir.path().join(".del-77.bm").exists());
        assert!(!dir.path().join(".deleted.tmp").exists());
        assert!(!dir.path().join(".upd-77.bin").exists());
    }

    // #435 regression tests (round 2 discipline). Publisher threads
    // stage the artifact `.tmp` outside every lock, then hold the
    // writer guard only across rename -> pointer flip — exactly
    // like the patched production publishers. The sweep holds the
    // same guard across its pointer read + unlink, so it can
    // neither observe a renamed artifact without its pointer nor
    // unlink one between rename and flip. On the pre-fix tree the
    // sweep takes no guard, the publisher completes inside the
    // window, and each test fails with a live pointer whose
    // artifact was swept.
    fn write_valid_live_updated(dir: &std::path::Path, txid: u64) {
        let bytes = encode_updated_patches(&[]);
        write_updated_patch_file(dir, txid, &bytes).expect("write patch");
        let ptr = UpdatedPointer::from_patches(
            txid,
            live_generation_name(dir),
            current_layout_desc(dir).expect("layout"),
            0,
            &[],
            &bytes,
        );
        ptr.write_atomic(dir).expect("write pointer");
    }

    // The GC pause hook is a single process-wide slot, so the four
    // race tests below must not run concurrently with each other
    // (a parallel test would overwrite another's hook). Assertions
    // are unchanged; this only serializes the interception point.
    static GC_SWEEP_RACE_TEST_SERIAL: Mutex<()> = Mutex::new(());

    fn wait_flag(flag: &std::sync::atomic::AtomicBool, dur: std::time::Duration) -> bool {
        let deadline = std::time::Instant::now() + dur;
        while std::time::Instant::now() < deadline {
            if flag.load(std::sync::atomic::Ordering::SeqCst) {
                return true;
            }
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        flag.load(std::sync::atomic::Ordering::SeqCst)
    }

    #[test]
    fn gc_sweep_keeps_deleted_successor_published_after_pointer_read() {
        let _serial = crate::lock(&GC_SWEEP_RACE_TEST_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        write_partition_rows(dir.path(), 10);
        write_tombstone(dir.path(), 80, 10, &[1]);
        let root = dir.path().to_path_buf();
        let published = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hook_root = root.clone();
        let hook_published = std::sync::Arc::clone(&published);
        set_overlay_gc_pause_hook(
            root.clone(),
            Box::new(move || {
                let done = std::sync::Arc::clone(&hook_published);
                std::thread::spawn(move || {
                    // Stage outside the guard, then rename + flip
                    // under it (round-2 publisher discipline).
                    let mut bm = DeletedBitmap::new(10);
                    bm.set(1);
                    bm.set(2);
                    let bytes = bm.as_bytes().to_vec();
                    stage_deleted_bitmap(&hook_root, 81, &bytes).expect("stage bm 81");
                    let ptr = DeletedPointer::from_bitmap(
                        81,
                        live_generation_name(&hook_root),
                        current_layout_desc(&hook_root).expect("layout"),
                        &bm,
                    );
                    let entry = writer_guard_entry(&hook_root);
                    let _g = entry.mutex.lock();
                    publish_staged_deleted_bitmap(&hook_root, 81, &bytes).expect("publish bm 81");
                    ptr.write_atomic(&hook_root).expect("flip pointer 81");
                    let _ = fs::remove_file(hook_root.join(deleted_bitmap_file_name(80)));
                    done.store(true, std::sync::atomic::Ordering::SeqCst);
                });
                // Pre-fix: the publisher finishes inside the window.
                // Fixed: it blocks on the writer guard the sweep
                // holds, so this wait simply times out.
                let _ = wait_flag(&hook_published, std::time::Duration::from_secs(2));
            }),
        );
        gc_inert_overlay_artifacts(dir.path(), true);
        assert!(
            wait_flag(&published, std::time::Duration::from_secs(5)),
            "publisher thread never published"
        );
        assert!(
            dir.path().join(deleted_bitmap_file_name(81)).exists(),
            "sweep unlinked the successor bitmap (#435)"
        );
        let state = load_deleted_state(dir.path(), 10)
            .expect("load successor")
            .expect("successor state");
        assert_eq!(state.txid, 81);
    }

    #[test]
    fn gc_sweep_keeps_updated_successor_published_after_pointer_read() {
        let _serial = crate::lock(&GC_SWEEP_RACE_TEST_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        write_partition_rows(dir.path(), 10);
        write_valid_live_updated(dir.path(), 90);
        let root = dir.path().to_path_buf();
        let published = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hook_root = root.clone();
        let hook_published = std::sync::Arc::clone(&published);
        set_overlay_gc_pause_hook(
            root.clone(),
            Box::new(move || {
                let done = std::sync::Arc::clone(&hook_published);
                std::thread::spawn(move || {
                    let bytes = encode_updated_patches(&[]);
                    stage_updated_patch_file(&hook_root, 91, &bytes).expect("stage patch 91");
                    let ptr = UpdatedPointer::from_patches(
                        91,
                        live_generation_name(&hook_root),
                        current_layout_desc(&hook_root).expect("layout"),
                        0,
                        &[],
                        &bytes,
                    );
                    let entry = writer_guard_entry(&hook_root);
                    let _g = entry.mutex.lock();
                    publish_staged_updated_patch_file(&hook_root, 91, &bytes)
                        .expect("publish patch 91");
                    ptr.write_atomic(&hook_root).expect("flip pointer 91");
                    let _ = fs::remove_file(hook_root.join(updated_patch_file_name(90)));
                    done.store(true, std::sync::atomic::Ordering::SeqCst);
                });
                let _ = wait_flag(&hook_published, std::time::Duration::from_secs(2));
            }),
        );
        gc_inert_overlay_artifacts(dir.path(), true);
        assert!(
            wait_flag(&published, std::time::Duration::from_secs(5)),
            "publisher thread never published"
        );
        assert!(
            dir.path().join(updated_patch_file_name(91)).exists(),
            "sweep unlinked the successor patch (#435)"
        );
        let state = load_updated_state(dir.path(), 10, &schema())
            .expect("load successor")
            .expect("successor state");
        assert_eq!(state.txid, 91);
    }

    #[test]
    fn gc_sweep_keeps_deleted_artifact_written_before_pointer_flip() {
        let _serial = crate::lock(&GC_SWEEP_RACE_TEST_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        write_partition_rows(dir.path(), 10);
        write_tombstone(dir.path(), 80, 10, &[1]);
        let root = dir.path().to_path_buf();
        let artifact_written = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let flipped = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let release = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let pub_root = root.clone();
        let pub_written = std::sync::Arc::clone(&artifact_written);
        let pub_release = std::sync::Arc::clone(&release);
        let pub_flipped = std::sync::Arc::clone(&flipped);
        let publisher = std::thread::spawn(move || {
            // Stage outside the guard, then rename under it and
            // pause before the flip: the exact window a lock-free
            // sweep would unlink .del-81.bm in.
            let bytes = fs::read(pub_root.join(deleted_bitmap_file_name(80))).expect("read bm");
            stage_deleted_bitmap(&pub_root, 81, &bytes).expect("stage bm 81");
            let entry = writer_guard_entry(&pub_root);
            let _g = entry.mutex.lock();
            rename_staged_deleted_bitmap(&pub_root, 81).expect("rename bm 81");
            pub_written.store(true, std::sync::atomic::Ordering::SeqCst);
            assert!(wait_flag(&pub_release, std::time::Duration::from_secs(30)));
            let mut ptr = DeletedPointer::read_from(&pub_root)
                .expect("read ptr")
                .expect("ptr");
            ptr.txid = 81;
            ptr.write_atomic(&pub_root).expect("flip pointer");
            pub_flipped.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        assert!(
            wait_flag(&artifact_written, std::time::Duration::from_secs(5)),
            "publisher never wrote the artifact"
        );
        let gc_done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let gc_root = root.clone();
        let gc_flag = std::sync::Arc::clone(&gc_done);
        let gc_thread = std::thread::spawn(move || {
            gc_inert_overlay_artifacts(&gc_root, true);
            gc_flag.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        // Fixed: the sweep blocks on the writer guard until the
        // publisher flips. Pre-fix: it completes and unlinks the
        // staged artifact inside the window.
        let sweep_blocked = !wait_flag(&gc_done, std::time::Duration::from_secs(2));
        release.store(true, std::sync::atomic::Ordering::SeqCst);
        publisher.join().expect("publisher panicked");
        gc_thread.join().expect("gc panicked");
        assert!(flipped.load(std::sync::atomic::Ordering::SeqCst));
        assert!(
            dir.path().join(deleted_bitmap_file_name(81)).exists(),
            "sweep unlinked staged artifact before its flip (#435); sweep_blocked={sweep_blocked}"
        );
        let state = load_deleted_state(dir.path(), 10)
            .expect("load successor")
            .expect("successor state");
        assert_eq!(state.txid, 81);
    }

    #[test]
    fn gc_sweep_keeps_updated_artifact_written_before_pointer_flip() {
        let _serial = crate::lock(&GC_SWEEP_RACE_TEST_SERIAL);
        let dir = tempfile::tempdir().expect("tempdir");
        write_partition_rows(dir.path(), 10);
        write_valid_live_updated(dir.path(), 90);
        let root = dir.path().to_path_buf();
        let artifact_written = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let release = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let pub_root = root.clone();
        let pub_written = std::sync::Arc::clone(&artifact_written);
        let pub_release = std::sync::Arc::clone(&release);
        let publisher = std::thread::spawn(move || {
            let bytes = fs::read(pub_root.join(updated_patch_file_name(90))).expect("read patch");
            stage_updated_patch_file(&pub_root, 91, &bytes).expect("stage patch 91");
            let entry = writer_guard_entry(&pub_root);
            let _g = entry.mutex.lock();
            rename_staged_updated_patch_file(&pub_root, 91).expect("rename patch 91");
            pub_written.store(true, std::sync::atomic::Ordering::SeqCst);
            assert!(wait_flag(&pub_release, std::time::Duration::from_secs(30)));
            let ptr = UpdatedPointer::from_patches(
                91,
                live_generation_name(&pub_root),
                current_layout_desc(&pub_root).expect("layout"),
                0,
                &[],
                &bytes,
            );
            ptr.write_atomic(&pub_root).expect("flip pointer");
        });
        assert!(
            wait_flag(&artifact_written, std::time::Duration::from_secs(5)),
            "publisher never wrote the artifact"
        );
        let gc_done = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let gc_root = root.clone();
        let gc_flag = std::sync::Arc::clone(&gc_done);
        let gc_thread = std::thread::spawn(move || {
            gc_inert_overlay_artifacts(&gc_root, true);
            gc_flag.store(true, std::sync::atomic::Ordering::SeqCst);
        });
        let sweep_blocked = !wait_flag(&gc_done, std::time::Duration::from_secs(2));
        release.store(true, std::sync::atomic::Ordering::SeqCst);
        publisher.join().expect("publisher panicked");
        gc_thread.join().expect("gc panicked");
        assert!(
            dir.path().join(updated_patch_file_name(91)).exists(),
            "sweep unlinked staged patch before its flip (#435); sweep_blocked={sweep_blocked}"
        );
        let state = load_updated_state(dir.path(), 10, &schema())
            .expect("load successor")
            .expect("successor state");
        assert_eq!(state.txid, 91);
    }

    fn write_delete_journal(
        root: &std::path::Path,
        txid: u64,
        table: &str,
        date: Date,
        pointer: &DeletedPointer,
    ) -> std::path::PathBuf {
        let tx_dir = root.join(".tx");
        fs::create_dir_all(&tx_dir).expect("tx dir");
        let path = tx_dir.join(format!("delete-{txid}"));
        let payload = journal_encode_delete_commit(
            txid,
            table,
            1,
            42,
            &[DeleteJournalPartition {
                date,
                pointer: pointer.clone(),
            }],
        );
        let mut f = File::create(&path).expect("journal");
        journal_append_record(&mut f, &payload).expect("frame");
        drop(f);
        path
    }

    #[test]
    fn recover_delete_journals_rolls_forward_idempotently() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let date = Date::new(2026, 12, 11).expect("date");
        let part_root = root.join(date.to_string()).join("trades");
        fs::create_dir_all(&part_root).expect("partition dir");
        write_partition_rows(&part_root, 10);
        // Bitmap durable, pointer never flipped (crash after journal).
        let mut bm = DeletedBitmap::new(10);
        bm.set(3);
        bm.set(7);
        write_deleted_bitmap(&part_root, 41, bm.as_bytes()).expect("bitmap");
        let ptr = DeletedPointer::from_bitmap(
            41,
            live_generation_name(&part_root),
            current_layout_desc(&part_root).expect("layout"),
            &bm,
        );
        let journal = write_delete_journal(root, 41, "trades", date, &ptr);
        // Round-trip the framing itself.
        let parsed = journal_parse_delete(&fs::read(&journal).expect("journal bytes"));
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].txid, 41);
        assert_eq!(parsed[0].partitions[0].pointer, ptr);

        recover_delete_journals(root).expect("roll forward");
        assert!(!journal.exists(), "journal deleted after flips");
        assert_eq!(
            DeletedPointer::read_from(&part_root).expect("pointer"),
            Some(ptr.clone())
        );

        // Idempotent: a duplicate journal (crash before journal
        // delete) re-flips nothing and still completes.
        let journal = write_delete_journal(root, 41, "trades", date, &ptr);
        recover_delete_journals(root).expect("idempotent");
        assert!(!journal.exists());
        assert_eq!(
            DeletedPointer::read_from(&part_root).expect("pointer"),
            Some(ptr)
        );

        // Torn journal (truncated frame): discarded, nothing flips.
        let torn = root.join(".tx").join("delete-42");
        fs::write(&torn, b"\x10\x00\x00\x00\x00").expect("torn journal");
        let stale = DeletedPointer::from_bitmap(
            42,
            "-".into(),
            LayoutDesc::default(),
            &DeletedBitmap::new(10),
        );
        recover_delete_journals(root).expect("torn discarded");
        assert!(!torn.exists());
        assert_ne!(
            DeletedPointer::read_from(&part_root)
                .expect("pointer")
                .expect("pointer present"),
            stale
        );
    }

    #[test]
    fn recover_delete_journals_short_bitmap_is_hard_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path();
        let date = Date::new(2026, 12, 11).expect("date");
        let part_root = root.join(date.to_string()).join("trades");
        fs::create_dir_all(&part_root).expect("partition dir");
        write_partition_rows(&part_root, 10);
        // Journal claims a 2-byte bitmap; only 1 byte is on disk.
        let mut bm = DeletedBitmap::new(10);
        bm.set(0);
        bm.set(9);
        let ptr = DeletedPointer::from_bitmap(51, "-".into(), LayoutDesc::default(), &bm);
        fs::write(
            part_root.join(deleted_bitmap_file_name(51)),
            &bm.as_bytes()[..1],
        )
        .expect("short bitmap");
        let journal = write_delete_journal(root, 51, "trades", date, &ptr);
        assert!(matches!(
            recover_delete_journals(root),
            Err(Error::CorruptColumnFile(_))
        ));
        assert!(journal.exists(), "journal survives a failed roll-forward");
        assert!(!part_root.join(DELETED_POINTER_FILE).exists());
    }

    #[test]
    fn load_deleted_state_cached_reuses_then_reloads_on_flip() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_partition_rows(dir.path(), 10);
        write_tombstone(dir.path(), 61, 10, &[1]);
        let first = load_deleted_state_cached(dir.path(), 10, None)
            .expect("load")
            .expect("state");
        // Unchanged pointer: the cached Arc is reused pointer-equal.
        let again = load_deleted_state_cached(dir.path(), 10, Some(&first))
            .expect("cached")
            .expect("state");
        assert!(Arc::ptr_eq(&first, &again));
        // Simulated second-writer publish: new pointer reloads.
        write_tombstone(dir.path(), 62, 10, &[1, 9]);
        let flipped = load_deleted_state_cached(dir.path(), 10, Some(&again))
            .expect("reload")
            .expect("state");
        assert!(!Arc::ptr_eq(&again, &flipped));
        assert_eq!(flipped.txid, 62);
        assert!(flipped.is_deleted(9));
        // Pointer removed: refresh yields absent.
        fs::remove_file(dir.path().join(DELETED_POINTER_FILE)).expect("remove pointer");
        assert!(load_deleted_state_cached(dir.path(), 10, Some(&flipped))
            .expect("absent")
            .is_none());
    }

    // ---- Compression read path (Step 1) ----

    fn all_types_schema() -> Vec<ColumnDef> {
        let mk = |name: &str, ty: ColumnType, id: u32| ColumnDef {
            name: name.to_string(),
            ty,
            id,
            default: None,
            typmod: -1,
        };
        let mut schema = vec![
            mk("ts", ColumnType::Timestamp, 1),
            mk("b", ColumnType::Bool, 2),
            mk("sh", ColumnType::Short, 3),
            mk("i", ColumnType::Int, 4),
            mk("l", ColumnType::Long, 5),
            mk("r", ColumnType::Real, 6),
            mk("f", ColumnType::Float, 7),
            mk("sym", ColumnType::Symbol, 8),
            mk("n8", ColumnType::Numeric, 9),
            mk("n16", ColumnType::Numeric, 10),
            mk("u", ColumnType::Uuid, 11),
        ];
        for def in schema.iter_mut() {
            if def.name == "n8" {
                def.typmod = crate::types::encode_numeric_typmod(10, 2);
            }
            if def.name == "n16" {
                def.typmod = crate::types::encode_numeric_typmod(30, 2);
            }
        }
        schema
    }

    fn all_types_values() -> Vec<(String, Vec<u8>)> {
        let rows = 3000usize;
        let mut cols: Vec<(String, Vec<u8>)> = Vec::new();
        let mut bytes = |name: &str, width: usize, vals: Vec<u128>| {
            let mut out = Vec::new();
            for v in &vals {
                out.extend_from_slice(&v.to_le_bytes()[..width]);
            }
            cols.push((name.to_string(), out));
        };
        let pat = |f: &dyn Fn(usize) -> u128| -> Vec<u128> { (0..rows).map(f).collect() };
        bytes(
            "ts",
            8,
            pat(&|i| match i {
                0 => crate::types::TIMESTAMP_NULL as u64 as u128,
                1 => i64::MIN as u64 as u128,
                2 => i64::MAX as u64 as u128,
                _ => (1_700_000_000_000_000_000u64 + i as u64 * 1000) as u128,
            }),
        );
        bytes("b", 1, pat(&|i| (i % 2) as u128));
        bytes(
            "sh",
            2,
            pat(&|i| match i {
                0 => i16::MIN as u16 as u128,
                1 => i16::MAX as u128,
                _ => (i % 300) as u128,
            }),
        );
        bytes(
            "i",
            4,
            pat(&|i| match i {
                0 => i32::MIN as u32 as u128,
                _ => (i * 7 % 100_000) as u128,
            }),
        );
        bytes(
            "l",
            8,
            pat(&|i| match i {
                0 => i64::MIN as u64 as u128,
                1 => i64::MAX as u64 as u128,
                _ => (i * 12345) as u128,
            }),
        );
        bytes(
            "r",
            4,
            pat(&|i| match i {
                0 => crate::types::REAL_NULL_BITS as u128,
                1 => 0x7f80_0001,
                _ => ((i % 100) as f32 * 0.5).to_bits() as u128,
            }),
        );
        bytes(
            "f",
            8,
            pat(&|i| match i {
                0 => f64::NAN.to_bits() as u128,
                1 => 0x7ff0_0000_0000_0001,
                _ => ((i % 100) as f64 * 0.25).to_bits() as u128,
            }),
        );
        bytes(
            "sym",
            4,
            pat(&|i| match i {
                0 => crate::types::SYMBOL_NULL as u128,
                _ => (i % 50) as u128,
            }),
        );
        bytes(
            "n8",
            8,
            pat(&|i| match i {
                0 => i64::MIN as u64 as u128,
                _ => (i * 31) as u128,
            }),
        );
        bytes(
            "n16",
            16,
            pat(&|i| match i {
                0 => i128::MIN as u128,
                _ => (i * 999) as u128,
            }),
        );
        bytes(
            "u",
            16,
            pat(&|i| {
                if i == 0 {
                    0
                } else {
                    (i as u128) * 0x0000_0001_0000_0000_0000_0000_0001
                }
            }),
        );
        cols
    }

    /// Compressed generation must read byte-identically to its raw
    /// twin for every fixed type incl. sentinels and NaN payloads;
    /// a corrupt `.cz` payload is a hard error; decoded-cache limit
    /// 0 still reads (decode without retention).
    #[test]
    fn compressed_generation_reads_identically_to_raw_twin() {
        let _serial = crate::compression::compress_test_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.12.11").join("trades");
        fs::create_dir_all(&root).expect("mkdir");
        let schema = all_types_schema();
        let values = all_types_values();
        for (name, bytes) in &values {
            fs::write(root.join(name), bytes).expect("write col");
        }
        fs::write(root.join(".closed"), b"").expect("closed marker");

        let date = Date::new(2026, 12, 11).expect("date");
        let mk_part = |schema: &[ColumnDef]| {
            Partition::new(root.clone(), date, "trades".to_string(), schema.to_vec())
        };
        let raw = mk_part(&schema);
        assert_eq!(raw.row_count().expect("raw rows"), 3000);
        assert_eq!(raw.int_column("i").expect("raw i")[0], i32::MIN);
        assert_eq!(
            raw.symbol_column("sym").expect("raw sym")[0],
            crate::types::SYMBOL_NULL
        );

        let suite = crate::compress::SuiteConfig {
            min_bytes: 1024,
            ..crate::compress::DEFAULT_SUITE
        };
        let outcome = crate::compression::compress_partition_dir(
            &root,
            &schema,
            &crate::compression::CompressOptions {
                suite,
                require_closed: true,
                publish_lock: None,
                expected_codec_crc: None,
            },
        )
        .expect("compress");
        assert!(!outcome.already_compressed);

        let part = mk_part(&schema);
        assert_eq!(part.row_count().expect("compressed rows"), 3000);
        for (name, bytes) in &values {
            let got: Vec<u8> = match name.as_str() {
                "ts" => part
                    .timestamp_column(name)
                    .expect("ts")
                    .iter()
                    .flat_map(|v| v.to_le_bytes())
                    .collect(),
                "b" => part.bool_column(name).expect("b").to_vec(),
                "sh" => part
                    .short_column(name)
                    .expect("sh")
                    .iter()
                    .flat_map(|v| v.to_le_bytes())
                    .collect(),
                "i" => part
                    .int_column(name)
                    .expect("i")
                    .iter()
                    .flat_map(|v| v.to_le_bytes())
                    .collect(),
                "l" => part
                    .long_column(name)
                    .expect("l")
                    .iter()
                    .flat_map(|v| v.to_le_bytes())
                    .collect(),
                "r" => part
                    .real_column(name)
                    .expect("r")
                    .iter()
                    .flat_map(|v| v.to_le_bytes())
                    .collect(),
                "f" => part
                    .float_column(name)
                    .expect("f")
                    .iter()
                    .flat_map(|v| v.to_le_bytes())
                    .collect(),
                "sym" => part
                    .symbol_column(name)
                    .expect("sym")
                    .iter()
                    .flat_map(|v| v.to_le_bytes())
                    .collect(),
                "n8" => part
                    .numeric8_column(name)
                    .expect("n8")
                    .iter()
                    .flat_map(|v| v.to_le_bytes())
                    .collect(),
                "n16" => part
                    .numeric16_column(name)
                    .expect("n16")
                    .iter()
                    .flat_map(|v| v.to_le_bytes())
                    .collect(),
                "u" => part
                    .uuid_column(name)
                    .expect("u")
                    .iter()
                    .flat_map(|v| v.as_bytes().to_vec())
                    .collect(),
                other => panic!("unexpected column {other}"),
            };
            assert_eq!(&got, bytes, "column {name} must be bit-identical");
        }
        assert_eq!(part.uuid_column("u").expect("u")[0].as_bytes(), &[0u8; 16]);
        assert_eq!(part.numeric8_column("n8").expect("n8")[0], i64::MIN);
        assert_eq!(part.numeric16_column("n16").expect("n16")[0], i128::MIN);

        // Cache limit 0: re-reads still work (decode without retention).
        set_decoded_cache_limit(0);
        clear_decoded_cache_for_tests();
        let cold = mk_part(&schema);
        assert_eq!(cold.timestamp_column("ts").expect("cold ts").len(), 3000);
        set_decoded_cache_limit(512 * 1024 * 1024);

        // Corrupt one payload byte: that column errors loudly.
        let storage = resolve_storage_dir(&root);
        let cz = storage.join("i.cz");
        assert!(cz.is_file(), "int column should be encoded: {storage:?}");
        let mut payload = fs::read(&cz).expect("read cz");
        let mid = payload.len() / 2;
        payload[mid] ^= 0xff;
        fs::write(&cz, &payload).expect("corrupt cz");
        let corrupt_part = mk_part(&schema);
        assert!(
            matches!(
                corrupt_part.int_column("i"),
                Err(Error::CorruptColumnFile(_))
            ),
            "corrupt payload must error"
        );
    }

    #[test]
    fn compressed_snapshot_clone_pinned_survives_template_close() {
        let _serial = crate::compression::compress_test_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.12.11").join("trades");
        fs::create_dir_all(&root).expect("mkdir");
        for (name, width) in [("ts", 8usize), ("sym", 4), ("px", 8)] {
            let mut bytes = Vec::new();
            for i in 0..3u128 {
                bytes.extend_from_slice(&i.to_le_bytes()[..width]);
            }
            fs::write(root.join(name), bytes).expect("write col");
        }
        fs::write(root.join(".closed"), b"").expect("closed marker");
        let schema = schema();
        let suite = crate::compress::SuiteConfig {
            min_bytes: 16,
            ..crate::compress::DEFAULT_SUITE
        };
        crate::compression::compress_partition_dir(
            &root,
            &schema,
            &crate::compression::CompressOptions {
                suite,
                require_closed: true,
                publish_lock: None,
                expected_codec_crc: None,
            },
        )
        .expect("compress");
        let date = Date::new(2026, 12, 11).expect("date");
        let mut template = Partition::new(root.clone(), date, "trades".to_string(), schema.clone());
        template.pin_snapshot_state();
        let snap = template.snapshot_clone(3);
        template.close().expect("close template");
        assert_eq!(snap.timestamp_column("ts").expect("snap ts").len(), 3);
        assert_eq!(snap.row_count().expect("snap rows"), 3);
    }

    /// Lazy per-statement decode: pinning a snapshot must map the
    /// `.cz` containers WITHOUT decoding any encoded column; a
    /// snapshot decodes only the column it actually touches, and a
    /// corrupt untouched column does not break reads of its siblings
    /// (it errors loudly only when touched).
    #[test]
    fn compressed_pin_is_lazy_and_decode_is_per_column() {
        let _serial = crate::compression::compress_test_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.12.11").join("trades");
        fs::create_dir_all(&root).expect("mkdir");
        let rows = 2_000usize;
        for (name, width) in [("ts", 8usize), ("sym", 4), ("px", 8)] {
            let mut bytes = Vec::with_capacity(rows * width);
            for i in 0..rows as u128 {
                let v = if name == "px" {
                    (100.0f64 + (i % 100) as f64).to_le_bytes().to_vec()
                } else {
                    i.to_le_bytes()[..width].to_vec()
                };
                bytes.extend_from_slice(&v);
            }
            fs::write(root.join(name), bytes).expect("write col");
        }
        fs::write(root.join(".closed"), b"").expect("closed marker");
        let schema = schema();
        let suite = crate::compress::SuiteConfig {
            min_bytes: 16,
            ..crate::compress::DEFAULT_SUITE
        };
        crate::compression::compress_partition_dir(
            &root,
            &schema,
            &crate::compression::CompressOptions {
                suite,
                require_closed: true,
                publish_lock: None,
                expected_codec_crc: None,
            },
        )
        .expect("compress");

        let date = Date::new(2026, 12, 11).expect("date");
        let template = Partition::new(root.clone(), date, "trades".to_string(), schema.clone());
        let plan = template
            .compression
            .plan
            .clone()
            .expect("compressed generation must carry a plan");
        let encoded: Vec<usize> = (0..schema.len()).filter(|&i| plan.is_encoded(i)).collect();
        assert!(
            encoded.len() >= 2,
            "fixture must encode >=2 columns: {encoded:?}"
        );

        // Pinning maps containers but decodes nothing.
        template.pin_snapshot_state();
        for &idx in &encoded {
            assert!(
                template.decoded[idx].get().is_none(),
                "pin must not decode column idx {idx}"
            );
            assert!(
                template.cz_mmaps[idx].get().is_some(),
                "pin must map the container for idx {idx}"
            );
        }

        // A snapshot touching only the first encoded column decodes
        // only that column.
        let snap = template.snapshot_clone(rows);
        let target = encoded[0];
        let decoded = snap
            .decoded_for_index(target)
            .expect("decode target column")
            .expect("target column is encoded");
        assert!(!decoded.is_empty());
        for &idx in &encoded[1..] {
            assert!(
                snap.decoded[idx].get().is_none(),
                "untouched encoded column idx {idx} must stay undecoded"
            );
        }

        // Corrupt an untouched sibling's payload: reads of the good
        // column still succeed; touching the corrupt one errors.
        let victim = encoded[1];
        let storage = resolve_storage_dir(&root);
        let cz = storage.join(crate::compress::cz_file_name(&schema[victim].name));
        let mut payload = fs::read(&cz).expect("read victim cz");
        let mid = payload.len() / 2;
        payload[mid] ^= 0xff;
        fs::write(&cz, &payload).expect("corrupt victim cz");
        // Fresh handle over the corrupted generation (unique tempdir
        // path, so the process decoded cache cannot mask the flip).
        let fresh = Partition::new(root.clone(), date, "trades".to_string(), schema.clone());
        fresh.pin_snapshot_state();
        let snap2 = fresh.snapshot_clone(rows);
        assert!(
            snap2
                .decoded_for_index(target)
                .expect("good column")
                .is_some(),
            "corrupt sibling must not break the good column"
        );
        assert!(
            matches!(
                snap2.decoded_for_index(victim),
                Err(Error::CorruptColumnFile(_))
            ),
            "corrupt column must error loudly when touched"
        );
    }

    /// R1 for listings: a fully-encoded generation (no raw column
    /// files at all) must still report rows present, and a segment
    /// merge must refuse to touch it loudly.
    #[test]
    fn compressed_has_rows_and_segment_merge_fence() {
        let _serial = crate::compression::compress_test_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.12.11").join("trades");
        fs::create_dir_all(&root).expect("mkdir");
        let rows = 2_000usize;
        for (name, width) in [("ts", 8usize), ("sym", 4), ("px", 8)] {
            let mut bytes = Vec::with_capacity(rows * width);
            for i in 0..rows as u128 {
                let v = if name == "px" {
                    100.0f64.to_le_bytes().to_vec()
                } else {
                    i.to_le_bytes()[..width].to_vec()
                };
                bytes.extend_from_slice(&v);
            }
            fs::write(root.join(name), bytes).expect("write col");
        }
        fs::write(root.join(".closed"), b"").expect("closed marker");
        let schema = schema();
        let suite = crate::compress::SuiteConfig {
            min_bytes: 16,
            ..crate::compress::DEFAULT_SUITE
        };
        crate::compression::compress_partition_dir(
            &root,
            &schema,
            &crate::compression::CompressOptions {
                suite,
                require_closed: true,
                publish_lock: None,
                expected_codec_crc: None,
            },
        )
        .expect("compress");

        let storage = resolve_storage_dir(&root);
        let plan = CompressionPlan::load(&storage, &schema)
            .expect("load plan")
            .expect("compressed plan");
        for (idx, def) in schema.iter().enumerate() {
            assert!(
                plan.is_encoded(idx),
                "fixture column {} must be encoded (no raw file)",
                def.name
            );
            assert!(
                !storage.join(&def.name).exists(),
                "encoded column {} must have no raw file",
                def.name
            );
        }
        assert!(
            partition_dir_has_rows(&root),
            "fully-encoded generation must report rows present"
        );

        let mut noop = || Ok(());
        assert!(
            matches!(
                merge_segment_into_live(&root, &schema, 9, 0, rows as u64, false, &mut noop),
                Err(Error::Unsupported(_))
            ),
            "segment merge into a compressed generation must refuse"
        );
        // The failed merge changed nothing.
        let part = Partition::new(
            root.clone(),
            Date::new(2026, 12, 11).expect("date"),
            "trades".to_string(),
            schema,
        );
        assert_eq!(part.row_count().expect("rows after refused merge"), rows);
    }

    // -----------------------------------------------------------------
    // F3 (durability audit): `.checksums` sidecar.
    // -----------------------------------------------------------------

    /// Minimal raw partition dir (ts/sym/px × 2 rows) written by hand.
    fn write_raw_partition(dir: &Path) -> PathBuf {
        std::fs::create_dir_all(dir).expect("mkdir");
        std::fs::write(
            dir.join("ts"),
            [1i64.to_le_bytes(), 2i64.to_le_bytes()].concat(),
        )
        .expect("ts file");
        std::fs::write(
            dir.join("sym"),
            [0u32.to_le_bytes(), 1u32.to_le_bytes()].concat(),
        )
        .expect("sym file");
        std::fs::write(
            dir.join("px"),
            [1.5f64.to_le_bytes(), 2.5f64.to_le_bytes()].concat(),
        )
        .expect("px file");
        dir.to_path_buf()
    }

    fn flip_file_byte(path: &Path, offset: u64) {
        use std::io::{Read as _, Seek as _, SeekFrom};
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .expect("open");
        f.seek(SeekFrom::Start(offset)).expect("seek");
        let mut byte = [0u8; 1];
        f.read_exact(&mut byte).expect("read byte");
        f.seek(SeekFrom::Start(offset)).expect("seek back");
        f.write_all(&[byte[0] ^ 0xFF]).expect("flip byte");
    }

    fn column_status<'a>(
        report: &'a PartitionChecksumReport,
        name: &str,
    ) -> &'a ColumnChecksumStatus {
        &report
            .columns
            .iter()
            .find(|(n, _)| n == name)
            .expect("column in report")
            .1
    }

    /// F3: a flipped byte in a checkpointed raw column file is
    /// detected by the sidecar — in the report, at the recovery
    /// gate, and through `recover_partition_dir`, which must
    /// refuse BEFORE truncating anything. Pre-F3 dirs (no sidecar)
    /// stay unverified and open exactly as before.
    #[test]
    fn checksums_sidecar_detects_checkpointed_bit_rot() {
        let dir = tempfile::tempdir().expect("tempdir");
        let part = write_raw_partition(&dir.path().join("2026.12.11").join("t"));
        let schema = schema();

        // No sidecar yet: unverified, gate passes (pre-F3 directory).
        let report = verify_partition_checksums_report(&part, &schema).expect("report");
        assert_eq!(report.sidecar, ChecksumsSidecarState::Absent);
        assert!(
            report
                .columns
                .iter()
                .all(|(_, s)| *s == ColumnChecksumStatus::Unverified),
            "{report:?}"
        );
        verify_partition_checksums(&part, &schema).expect("absent sidecar verifies clean");

        // Checkpoint: sidecar written, everything Ok.
        write_partition_checksums(&part, &schema).expect("write sidecar");
        assert!(part.join(CHECKSUMS_FILE).exists());
        let report = verify_partition_checksums_report(&part, &schema).expect("report");
        assert_eq!(report.sidecar, ChecksumsSidecarState::Present);
        assert!(
            report
                .columns
                .iter()
                .all(|(_, s)| *s == ColumnChecksumStatus::Ok),
            "{report:?}"
        );

        // Bit rot in checkpointed px.
        flip_file_byte(&part.join("px"), 0);
        let report = verify_partition_checksums_report(&part, &schema).expect("report");
        assert!(!report.is_clean(), "{report:?}");
        assert!(matches!(
            column_status(&report, "px"),
            ColumnChecksumStatus::Mismatch { .. }
        ));
        let err = verify_partition_checksums(&part, &schema).expect_err("bit rot must refuse");
        assert!(
            matches!(&err, Error::CorruptColumnFile(m) if m.contains("checksum mismatch")),
            "{err:?}"
        );

        // Recovery refuses too, with px left byte-for-byte intact
        // (verify runs before any truncation).
        let err = recover_partition_dir(&part, &schema).expect_err("recovery must refuse");
        assert!(matches!(&err, Error::CorruptColumnFile(_)), "{err:?}");
        assert_eq!(
            std::fs::metadata(part.join("px")).expect("px meta").len(),
            16,
            "verify must precede truncation"
        );
    }

    /// Review-backup5 F3 regression: concurrent `.checksums`
    /// publishers (detached checkpoint worker vs synchronous
    /// apply-time syncs) must never steal each other's staging
    /// file. With the old single fixed `.checksums.tmp` name, a
    /// sibling's rename made the victim's rename fail with ENOENT
    /// — and when the victim was synchronous apply, it poisoned
    /// the node's apply state until restart. Hammer the writer
    /// from several threads released together; every call must
    /// succeed and the final sidecar must verify.
    #[test]
    fn checksums_concurrent_writers_never_steal_staging_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let part = write_raw_partition(&dir.path().join("2026.12.11").join("t"));
        let schema = schema();
        write_partition_checksums(&part, &schema).expect("seed sidecar");

        const THREADS: usize = 4;
        const ITERS: usize = 200;
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(THREADS));
        let mut handles = Vec::new();
        for _ in 0..THREADS {
            let part = part.clone();
            let schema = schema.clone();
            let barrier = std::sync::Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                for _ in 0..ITERS {
                    write_partition_checksums(&part, &schema)
                        .expect("concurrent checksums write must not fail");
                }
            }));
        }
        for h in handles {
            h.join().expect("writer thread panicked");
        }
        verify_partition_checksums(&part, &schema).expect("final sidecar verifies");
        // No in-flight staging files may be left behind by
        // successful writers.
        let leftovers: Vec<_> = std::fs::read_dir(&part)
            .expect("read_dir")
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with(".checksums") && n.ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "staging leftovers: {leftovers:?}");
    }

    /// A generation publish superseding the storage directory
    /// (remove old generation, optionally recreate the name)
    /// while a sidecar write is between staging and rename must
    /// skip this partition, not fail with ENOENT: the synchronous
    /// apply-time checkpoint propagates that error out of apply
    /// and fail-stops the node. The stale sidecar must also never
    /// land in a recreated directory — it certifies the old
    /// generation's CRCs, and the publisher owns the new
    /// generation's sidecar.
    #[test]
    fn checksums_write_skips_storage_removed_mid_write() {
        // Directory gone at rename time.
        let dir = tempfile::tempdir().expect("tempdir");
        let part = write_raw_partition(&dir.path().join("2026.12.11").join("t"));
        let schema = schema();
        write_partition_checksums(&part, &schema).expect("seed sidecar");
        let victim = part.clone();
        set_checksums_pause_hook(
            part.clone(),
            Box::new(move || {
                std::fs::remove_dir_all(&victim).expect("publish removes old generation");
            }),
        );
        write_partition_checksums(&part, &schema)
            .expect("superseded storage mid-write must skip, not ENOENT");
        assert!(!part.exists(), "writer must not recreate the directory");

        // Directory removed and recreated (new generation under
        // the same name) at rename time: skip, and publish
        // nothing into the new directory.
        let dir = tempfile::tempdir().expect("tempdir");
        let part = write_raw_partition(&dir.path().join("2026.12.11").join("t"));
        write_partition_checksums(&part, &schema).expect("seed sidecar");
        let victim = part.clone();
        set_checksums_pause_hook(
            part.clone(),
            Box::new(move || {
                std::fs::remove_dir_all(&victim).expect("publish removes old generation");
                std::fs::create_dir_all(&victim).expect("publish recreates generation");
            }),
        );
        write_partition_checksums(&part, &schema)
            .expect("recreated storage mid-write must skip, not ENOENT");
        assert!(
            part.is_dir(),
            "recreated generation directory stays (publisher's)"
        );
        assert!(
            !part.join(CHECKSUMS_FILE).exists(),
            "stale sidecar must not be published into the new generation"
        );
    }

    /// F3 edges: appends past the recorded length verify by prefix
    /// CRC; a file shortened after the sidecar (truncate) is
    /// skipped; a malformed sidecar is hard corruption.
    #[test]
    fn checksums_sidecar_prefix_shorter_and_corrupt_cases() {
        let dir = tempfile::tempdir().expect("tempdir");
        let part = write_raw_partition(&dir.path().join("2026.12.11").join("t"));
        let schema = schema();
        write_partition_checksums(&part, &schema).expect("write sidecar");

        // Uncheckpointed tail: third px row appended after the
        // checkpoint. Recorded prefix still matches.
        OpenOptions::new()
            .append(true)
            .open(part.join("px"))
            .expect("px open")
            .write_all(&3.5f64.to_le_bytes())
            .expect("append px row");
        let report = verify_partition_checksums_report(&part, &schema).expect("report");
        assert!(
            matches!(
                column_status(&report, "px"),
                ColumnChecksumStatus::OkPrefix {
                    recorded_len: 16,
                    extra_bytes: 8
                }
            ),
            "{report:?}"
        );
        verify_partition_checksums(&part, &schema).expect("prefix-verified passes");

        // Truncate below the recorded length (rollback / F4 heal /
        // reconciliation): stale sidecar, skipped until the next
        // checkpoint rewrites it.
        let f = OpenOptions::new()
            .write(true)
            .open(part.join("px"))
            .expect("px open");
        f.set_len(8).expect("truncate px");
        drop(f);
        let report = verify_partition_checksums_report(&part, &schema).expect("report");
        assert!(
            matches!(
                column_status(&report, "px"),
                ColumnChecksumStatus::ShorterThanRecorded {
                    recorded_len: 16,
                    actual_len: 8
                }
            ),
            "{report:?}"
        );
        verify_partition_checksums(&part, &schema).expect("shorter-than-recorded skipped");

        // Malformed sidecar: hard corruption, loud refusal.
        std::fs::write(part.join(CHECKSUMS_FILE), b"garbage\n").expect("corrupt sidecar");
        let err =
            verify_partition_checksums(&part, &schema).expect_err("corrupt sidecar must refuse");
        assert!(
            matches!(&err, Error::CorruptColumnFile(m) if m.contains("sidecar corrupt")),
            "{err:?}"
        );
    }

    /// #382: the in-memory pre-sync watermark covers exactly the
    /// sync it recorded; a shrink invalidates it, a failed pre-sync
    /// never advances it (the previous entry, if any, is untouched),
    /// and an empty registry (fresh process / follower) covers
    /// nothing.
    #[test]
    fn presync_watermark_covers_and_fault_never_advances_382() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.12.11").join("t");
        let part = write_raw_partition(&root);
        let schema = schema();
        let layout = LayoutDesc::default();
        // 2 rows in write_raw_partition.
        assert!(
            !live_partition_covered(&part, &schema, "-", &layout, 2),
            "no entry yet: not covered"
        );
        presync_live_partition(&part, &schema, "-", &layout, 2).expect("presync");
        assert!(
            live_partition_covered(&part, &schema, "-", &layout, 2),
            "recorded sync covers its apply"
        );
        assert!(
            !live_partition_covered(&part, &schema, "-", &layout, 3),
            "different row count is not covered"
        );
        // Failed pre-sync (fault armed) for a different row count
        // must not advance/replace the recorded watermark.
        set_deferred_sync_fault(true);
        let err = presync_live_partition(&part, &schema, "-", &layout, 3);
        set_deferred_sync_fault(false);
        assert!(err.is_err(), "fault-armed presync must fail: {err:?}");
        assert!(
            live_partition_covered(&part, &schema, "-", &layout, 2),
            "failed presync leaves the previous watermark intact"
        );
        assert!(
            !live_partition_covered(&part, &schema, "-", &layout, 3),
            "failed presync must not advance the watermark to rows=3"
        );
        // A shrink below the recorded lengths invalidates coverage.
        let f = OpenOptions::new()
            .write(true)
            .open(part.join("px"))
            .expect("px open");
        f.set_len(8).expect("truncate px");
        drop(f);
        assert!(
            !live_partition_covered(&part, &schema, "-", &layout, 2),
            "shrunk column file is not covered"
        );
    }

    /// #434 reviewer case 2 through the product path: an in-place
    /// segment merge (`merge_segment_into_live` with
    /// `sync_live=false`, the standalone deferred-sync shape)
    /// rewrites covered bytes at identical file lengths. The
    /// pre-fix length-only watermark still reported covered; the
    /// merge's writer-epoch bump must invalidate it. (A raw pwrite
    /// bypassing every product function is outside the writer
    /// model — all product writers hold the writer guard.)
    #[test]
    fn presync_watermark_invalidated_by_segment_merge_382() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.12.11").join("t");
        let part = write_raw_partition(&root);
        let schema = schema();
        let layout = LayoutDesc::default();
        presync_live_partition(&part, &schema, "-", &layout, 2).expect("presync");
        assert!(
            live_partition_covered(&part, &schema, "-", &layout, 2),
            "recorded sync covers its apply"
        );
        // Segment txid 9: one replacement row (values differ from
        // the live row 1), merged in place at start_row=1 with NO
        // live sync — exactly the deferred-sync standalone shape.
        std::fs::write(part.join(".seg-9--ts"), 99i64.to_le_bytes()).expect("seg ts");
        std::fs::write(part.join(".seg-9--sym"), 7u32.to_le_bytes()).expect("seg sym");
        std::fs::write(part.join(".seg-9--px"), 9.5f64.to_le_bytes()).expect("seg px");
        let mut noop = || Ok(());
        merge_segment_into_live(&part, &schema, 9, 1, 1, false, &mut noop).expect("merge");
        // Sanity: the rewrite really landed at identical lengths.
        let px = std::fs::read(part.join("px")).expect("read px in");
        assert_eq!(px.len(), 16, "in-place merge keeps lengths");
        assert_eq!(&px[8..16], &9.5f64.to_le_bytes(), "row 1 rewritten");
        assert!(
            !live_partition_covered(&part, &schema, "-", &layout, 2),
            "#434 case 2: in-place rewritten bytes must not be covered \
             by the pre-merge watermark"
        );
    }

    /// #434 reviewer case 3 through the product cut: presync,
    /// then `truncate_partition_tail` (the by-path rollback cut)
    /// below the recorded lengths, then an extend-only regrow —
    /// the INSERT append shape — back to exactly the recorded
    /// lengths, still unsynced. The pre-fix length-only watermark
    /// reported covered again; the cut's writer-epoch bump must
    /// keep it invalidated. The `Table` twin of this cut (the
    /// replicated TxCommit rollback in `sql/tx.rs`) is pinned in
    /// table.rs (`presync_watermark_invalidated_by_rollback_truncate_and_append`).
    #[test]
    fn presync_watermark_invalidated_by_truncate_and_regrow_382() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.12.11").join("t");
        let part = write_raw_partition(&root);
        let schema = schema();
        let layout = LayoutDesc::default();
        presync_live_partition(&part, &schema, "-", &layout, 2).expect("presync");
        assert!(
            live_partition_covered(&part, &schema, "-", &layout, 2),
            "recorded sync covers its apply"
        );
        let kept = truncate_partition_tail(&part, &schema, 1).expect("rollback cut");
        assert_eq!(kept, 1, "cut to one row");
        assert!(
            !live_partition_covered(&part, &schema, "-", &layout, 2),
            "shrunk below recorded lengths: not covered"
        );
        // Extend-only regrow to the original lengths (new values,
        // no fsync) — the shape a later INSERT append produces.
        for (name, bytes) in [
            ("ts", 99i64.to_le_bytes().to_vec()),
            ("sym", 7u32.to_le_bytes().to_vec()),
            ("px", 9.5f64.to_le_bytes().to_vec()),
        ] {
            OpenOptions::new()
                .append(true)
                .open(part.join(name))
                .expect("regrow open")
                .write_all(&bytes)
                .expect("regrow append");
        }
        assert!(
            !live_partition_covered(&part, &schema, "-", &layout, 2),
            "#434 case 3: truncate-then-regrow to the recorded lengths \
             must not resurrect coverage"
        );
    }

    /// #382 (sidecar alone, no manifest involved): a certified byte
    /// flipped before or after the pre-sync must make the apply-time
    /// sync refuse even though the watermark covers it (main's #388
    /// verify-before-re-certify). The sidecar stays byte-identical;
    /// restoring the byte lets a retry certify cleanly.
    #[test]
    fn presynced_apply_refuses_flipped_certified_byte_382() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.12.11").join("t");
        let part = write_raw_partition(&root);
        let schema = schema();
        let layout = LayoutDesc::default();
        write_partition_checksums(&part, &schema).expect("seed sidecar");
        let sidecar_before = std::fs::read(part.join(CHECKSUMS_FILE)).expect("read seed sidecar");
        for flip_before_presync in [true, false] {
            if flip_before_presync {
                flip_file_byte(&part.join("px"), 0);
            }
            presync_live_partition(&part, &schema, "-", &layout, 2).expect("presync");
            if !flip_before_presync {
                flip_file_byte(&part.join("px"), 0);
            }
            assert!(
                live_partition_covered(&part, &schema, "-", &layout, 2),
                "the refusal must not depend on losing coverage"
            );
            let err = sync_live_partition_presynced(&part, &schema, "-", &layout, 2)
                .expect_err("apply must refuse over a flipped certified byte");
            assert!(
                matches!(&err, Error::CorruptColumnFile(m) if m.contains("checksum mismatch")),
                "refusal must be the #388 prefix-CRC mismatch, got {err:?}"
            );
            assert_eq!(
                std::fs::read(part.join(CHECKSUMS_FILE)).expect("read sidecar after"),
                sidecar_before,
                "refused apply leaves the sidecar untouched"
            );
            flip_file_byte(&part.join("px"), 0);
            sync_live_partition_presynced(&part, &schema, "-", &layout, 2).expect("clean retry");
        }
    }

    /// #388: a checkpoint must NOT re-certify already-certified
    /// bytes that no longer match the recorded CRC. Flipping one
    /// byte in a checkpointed column, then running any checkpoint
    /// path (`write_partition_checksums`, the strict
    /// `write_all_partition_checksums` behind
    /// `checkpoint_applied`, `sync_live_partition` on the
    /// standalone commit path), must refuse and leave the old
    /// sidecar untouched so verify/recovery/backup still fail.
    #[test]
    fn checkpoint_refuses_to_recertify_flipped_prefix_byte() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.12.11").join("t");
        let part = write_raw_partition(&root);
        let schema = schema();
        crate::types::write_schema_file(&part.join(".schema"), &schema).expect("schema file");
        write_partition_checksums(&part, &schema).expect("seed sidecar");
        let sidecar_before = std::fs::read(part.join(CHECKSUMS_FILE)).expect("read seed sidecar");

        flip_file_byte(&part.join("px"), 0);

        // N=3 checkpoint paths, same refusal reason on each.
        let err = write_partition_checksums(&part, &schema)
            .expect_err("checkpoint must refuse corrupted prefix (#388)");
        assert!(
            matches!(&err, Error::CorruptColumnFile(m) if m.contains("checksum mismatch") && m.contains("px")),
            "{err:?}"
        );
        let err = write_all_partition_checksums(dir.path())
            .expect_err("strict write_all (#388) must refuse");
        assert!(
            matches!(&err, Error::CorruptColumnFile(m) if m.contains("checksum mismatch")),
            "{err:?}"
        );
        let err = sync_live_partition(&part, &schema)
            .expect_err("standalone sync_live (#388) must refuse");
        assert!(
            matches!(&err, Error::CorruptColumnFile(m) if m.contains("checksum mismatch")),
            "{err:?}"
        );
        // Best-effort (detached periodic) writes nothing for the
        // corrupt partition instead of blessing it.
        let written = write_all_partition_checksums_best_effort(dir.path());
        assert_eq!(
            written, 0,
            "best-effort checkpoint must skip corrupt partition"
        );

        assert_eq!(
            std::fs::read(part.join(CHECKSUMS_FILE))
                .expect("read sidecar after refused checkpoints"),
            sidecar_before,
            "refused checkpoints must leave the old sidecar untouched"
        );
        let report = verify_partition_checksums_report(&part, &schema).expect("report");
        assert!(
            matches!(
                column_status(&report, "px"),
                ColumnChecksumStatus::Mismatch { .. }
            ),
            "verify must still report the corruption: {report:?}"
        );

        // Appending a fresh row must not launder the flipped
        // prefix into a new certification either.
        OpenOptions::new()
            .append(true)
            .open(part.join("px"))
            .expect("px open")
            .write_all(&3.5f64.to_le_bytes())
            .expect("append px row");
        let err = write_partition_checksums(&part, &schema)
            .expect_err("appended tail must not launder flipped prefix (#388)");
        assert!(
            matches!(&err, Error::CorruptColumnFile(m) if m.contains("checksum mismatch")),
            "{err:?}"
        );
        assert_eq!(
            std::fs::read(part.join(CHECKSUMS_FILE)).expect("read sidecar"),
            sidecar_before,
            "still untouched after append+checkpoint attempt"
        );
        eprintln!(
            "checkpoint_refuses_to_recertify_flipped_prefix_byte: N=4 checkpoint attempts refused"
        );
    }

    /// #388: the same refusal for a flipped byte in a variable
    /// blob (`<col>~var`, text-var storage), which the sidecar
    /// covers alongside the offsets column file.
    #[test]
    fn checkpoint_refuses_to_recertify_flipped_var_blob_byte() {
        let dir = tempfile::tempdir().expect("tempdir");
        let part = dir.path().join("t");
        std::fs::create_dir_all(&part).expect("mkdir");
        let schema = vec![
            ColumnDef {
                name: "ts".to_string(),
                ty: ColumnType::Timestamp,
                id: 0,
                default: None,
                typmod: -1,
            },
            ColumnDef {
                name: "txt".to_string(),
                ty: ColumnType::Symbol,
                id: 0,
                default: None,
                typmod: crate::types::SYMBOL_TEXT_TYPMOD,
            },
        ];
        assert!(schema[1].is_text_var_column());
        let mut blob: Vec<u8> = Vec::new();
        crate::types::text_var_encode(Some("aa"), &mut blob);
        crate::types::text_var_encode(Some("bb"), &mut blob);
        let offsets: Vec<u8> = [0u64, 3, 6].iter().flat_map(|o| o.to_le_bytes()).collect();
        std::fs::write(
            part.join("ts"),
            [1i64.to_le_bytes(), 2i64.to_le_bytes()].concat(),
        )
        .expect("ts file");
        std::fs::write(part.join("txt"), &offsets).expect("offsets file");
        std::fs::write(part.join("txt~var"), &blob).expect("blob file");

        write_partition_checksums(&part, &schema).expect("seed sidecar");
        let sidecar_before = std::fs::read(part.join(CHECKSUMS_FILE)).expect("read sidecar");
        assert!(
            String::from_utf8_lossy(&sidecar_before).contains("txt~var"),
            "sidecar must cover the var blob"
        );

        flip_file_byte(&part.join("txt~var"), 1);
        let err = write_partition_checksums(&part, &schema)
            .expect_err("checkpoint must refuse flipped var blob (#388)");
        assert!(
            matches!(&err, Error::CorruptColumnFile(m) if m.contains("checksum mismatch") && m.contains("txt~var")),
            "{err:?}"
        );
        assert_eq!(
            std::fs::read(part.join(CHECKSUMS_FILE)).expect("read sidecar after"),
            sidecar_before,
            "var-blob refusal must leave the old sidecar untouched"
        );
        let report = verify_partition_checksums_report(&part, &schema).expect("report");
        assert!(
            matches!(
                column_status(&report, "txt~var"),
                ColumnChecksumStatus::Mismatch { .. }
            ),
            "{report:?}"
        );
        eprintln!("checkpoint_refuses_to_recertify_flipped_var_blob_byte: N=1 case refused");
    }

    /// #388: malformed sidecars, shrink below the recorded
    /// length, and a recorded file gone missing must also refuse
    /// re-certification (the old sidecar stays byte-for-byte, so
    /// the damage remains visible to verify/backup). Engine
    /// truncations are not affected: they rewrite the sidecar
    /// themselves (see `engine_truncation_rewrites_sidecar`).
    #[test]
    fn checkpoint_refuses_malformed_sidecar_shrink_and_missing() {
        // Malformed existing sidecar.
        let dir = tempfile::tempdir().expect("tempdir");
        let part = write_raw_partition(&dir.path().join("t"));
        let schema = schema();
        std::fs::write(part.join(CHECKSUMS_FILE), b"garbage\n").expect("corrupt sidecar");
        let err = write_partition_checksums(&part, &schema)
            .expect_err("malformed sidecar must refuse re-certify (#388)");
        assert!(
            matches!(&err, Error::CorruptColumnFile(m) if m.contains("sidecar corrupt")),
            "{err:?}"
        );
        assert_eq!(
            std::fs::read(part.join(CHECKSUMS_FILE)).expect("read sidecar"),
            b"garbage\n",
            "malformed sidecar must not be overwritten by a checkpoint"
        );

        // Shrink below the recorded length.
        let dir = tempfile::tempdir().expect("tempdir");
        let part = write_raw_partition(&dir.path().join("t"));
        write_partition_checksums(&part, &schema).expect("seed sidecar");
        let sidecar_before = std::fs::read(part.join(CHECKSUMS_FILE)).expect("read sidecar");
        let f = OpenOptions::new()
            .write(true)
            .open(part.join("px"))
            .expect("px open");
        f.set_len(8).expect("truncate px");
        drop(f);
        let err = write_partition_checksums(&part, &schema)
            .expect_err("shrunk certified file must refuse re-certify (#388)");
        assert!(
            matches!(&err, Error::CorruptColumnFile(m) if m.contains("shorter than recorded")),
            "{err:?}"
        );
        assert_eq!(
            std::fs::read(part.join(CHECKSUMS_FILE)).expect("read sidecar"),
            sidecar_before
        );

        // Recorded file missing.
        let dir = tempfile::tempdir().expect("tempdir");
        let part = write_raw_partition(&dir.path().join("t"));
        write_partition_checksums(&part, &schema).expect("seed sidecar");
        let sidecar_before = std::fs::read(part.join(CHECKSUMS_FILE)).expect("read sidecar");
        std::fs::remove_file(part.join("px")).expect("remove px");
        let err = write_partition_checksums(&part, &schema)
            .expect_err("missing recorded file must refuse re-certify (#388)");
        assert!(
            matches!(&err, Error::CorruptColumnFile(m) if m.contains("missing")),
            "{err:?}"
        );
        assert_eq!(
            std::fs::read(part.join(CHECKSUMS_FILE)).expect("read sidecar"),
            sidecar_before
        );
        eprintln!("checkpoint_refuses_malformed_sidecar_shrink_and_missing: N=3 cases refused");
    }

    /// #388 happy paths (must keep working): append growth past
    /// the recorded prefix certifies the extension; an engine
    /// rollback cut (`truncate_partition_tail`) rewrites the
    /// sidecar itself so the next checkpoint verifies clean; a
    /// recovery truncation (torn append) likewise leaves a
    /// sidecar the next checkpoint accepts.
    #[test]
    fn checkpoint_certifies_append_growth_and_engine_cuts() {
        // Append growth.
        let dir = tempfile::tempdir().expect("tempdir");
        let part = write_raw_partition(&dir.path().join("t"));
        let schema = schema();
        write_partition_checksums(&part, &schema).expect("seed sidecar");
        OpenOptions::new()
            .append(true)
            .open(part.join("px"))
            .expect("px open")
            .write_all(&3.5f64.to_le_bytes())
            .expect("append px row");
        write_partition_checksums(&part, &schema)
            .expect("append growth over a verified prefix must certify (#388)");
        let report = verify_partition_checksums_report(&part, &schema).expect("report");
        assert!(
            matches!(column_status(&report, "px"), ColumnChecksumStatus::Ok),
            "extended sidecar must cover the full file: {report:?}"
        );

        // Engine rollback cut rewrites the sidecar (trusted).
        let dir = tempfile::tempdir().expect("tempdir");
        let part = write_raw_partition(&dir.path().join("t"));
        write_partition_checksums(&part, &schema).expect("seed sidecar");
        let kept = truncate_partition_tail(&part, &schema, 1).expect("engine cut");
        assert_eq!(kept, 1);
        write_partition_checksums(&part, &schema)
            .expect("checkpoint after an engine cut must succeed (#388)");
        let report = verify_partition_checksums_report(&part, &schema).expect("report");
        assert!(
            report
                .columns
                .iter()
                .all(|(_, s)| *s == ColumnChecksumStatus::Ok),
            "post-cut sidecar must verify Ok: {report:?}"
        );

        // Recovery truncation of a torn append.
        let dir = tempfile::tempdir().expect("tempdir");
        let part = write_raw_partition(&dir.path().join("t"));
        write_partition_checksums(&part, &schema).expect("seed sidecar");
        OpenOptions::new()
            .append(true)
            .open(part.join("px"))
            .expect("px open")
            .write_all(&[0xEEu8; 5])
            .expect("append torn bytes");
        recover_partition_dir(&part, &schema).expect("recover torn append");
        write_partition_checksums(&part, &schema)
            .expect("checkpoint after recovery truncation must succeed (#388)");
        let report = verify_partition_checksums_report(&part, &schema).expect("report");
        assert!(
            report.is_clean(),
            "post-recovery sidecar must verify clean: {report:?}"
        );
        eprintln!("checkpoint_certifies_append_growth_and_engine_cuts: N=3 happy paths");
    }

    /// Perf-fix guard: CRC-ing a recorded prefix longer than the
    /// file (shrank underfoot — rollback racing the DETACHED
    /// checkpoint's sidecar sweep) must error, never return a CRC
    /// over fewer bytes than the recorded length claims.
    #[test]
    fn crc32c_of_prefix_errors_on_short_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("px");
        std::fs::write(&path, b"12345678").expect("col");
        let crc = crc32c_of_prefix(&path, 8).expect("exact length");
        assert_eq!(crc, crc32c_fast(b"12345678"));
        let err = crc32c_of_prefix(&path, 16).expect_err("short file must error");
        assert!(
            err.to_string().contains("shrank"),
            "expected shrink error, got {err}"
        );
    }

    /// F3: `verify_data_dir` (admin verify-data) walks a data root,
    /// reports the rotten partition, and modifies nothing.
    #[test]
    fn verify_data_dir_reports_bit_rot_without_modifying() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let part = write_raw_partition(&root.join("2026.12.11").join("t"));
        crate::types::write_schema_file(&part.join(".schema"), &schema()).expect("schema file");
        write_partition_checksums(&part, &schema()).expect("write sidecar");
        flip_file_byte(&part.join("ts"), 0);

        let reports = verify_data_dir(&root).expect("walk");
        assert_eq!(reports.len(), 1);
        assert_eq!(reports[0].0, part);
        assert!(!reports[0].1.is_clean(), "{:?}", reports[0].1);
        assert!(matches!(
            column_status(&reports[0].1, "ts"),
            ColumnChecksumStatus::Mismatch { .. }
        ));
        assert_eq!(
            std::fs::metadata(part.join("ts")).expect("ts meta").len(),
            16,
            "verify-data is read-only"
        );
    }

    /// F-R1: missing raw column files must be reported as
    /// `missing-file` even when no sidecar entry exists (an interrupted
    /// DROP left `.schema` alone), and `is_clean` must be false. A
    /// compressed generation legitimately omits encoded raw files.
    #[test]
    fn verify_reports_missing_raw_column_without_sidecar_and_skips_compressed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let part = write_raw_partition(&dir.path().join("2026.12.11").join("t"));
        let schema = schema();
        std::fs::remove_file(part.join("px")).expect("remove px");
        let report = verify_partition_checksums_report(&part, &schema).expect("report");
        assert_eq!(report.sidecar, ChecksumsSidecarState::Absent);
        assert_eq!(
            column_status(&report, "px"),
            &ColumnChecksumStatus::MissingFile { recorded_len: 0 }
        );
        assert!(!report.is_clean(), "{report:?}");
        // Recovery gate semantics are unchanged (corruption() only):
        assert!(report.corruption().is_none(), "{report:?}");
        verify_partition_checksums(&part, &schema).expect("gate unaffected");

        // With a sidecar that recorded bytes for the deleted file:
        std::fs::write(
            part.join("px"),
            [1.5f64.to_le_bytes(), 2.5f64.to_le_bytes()].concat(),
        )
        .expect("restore px");
        write_partition_checksums(&part, &schema).expect("sidecar");
        std::fs::remove_file(part.join("px")).expect("remove px again");
        let report = verify_partition_checksums_report(&part, &schema).expect("report");
        assert!(matches!(
            column_status(&report, "px"),
            ColumnChecksumStatus::MissingFile { recorded_len: 16 }
        ));
        assert!(!report.is_clean(), "{report:?}");

        // Compressed generation marker: no raw column files is expected,
        // so absence is NOT reported as missing-file.
        let comp = dir.path().join("2026.12.12").join("ct");
        std::fs::create_dir_all(&comp).expect("mkdir comp");
        std::fs::write(
            comp.join(crate::compress::MANIFEST_FILE_NAME),
            b"manifest-placeholder",
        )
        .expect("manifest");
        let report = verify_partition_checksums_report(&comp, &schema).expect("report");
        assert!(
            report
                .columns
                .iter()
                .all(|(_, s)| matches!(s, ColumnChecksumStatus::Unverified)),
            "compressed generation must not flag absent raw files: {report:?}"
        );
        assert!(report.is_clean(), "{report:?}");
    }

    fn write_repl_state(root: &Path, applied: u64, synced: u64) {
        std::fs::write(
            root.join(".repl_state"),
            format!("mode=manual\nrole=leader\nterm=1\nnode_id=t\napplied_seq={applied}\nsynced_seq={synced}\n"),
        )
        .expect("repl state");
        // Dictionary covering `write_raw_partition`'s symbol ids 0..2
        // (writer-written so it carries the v3 per-entry CRCs, #390).
        {
            let mut dict = crate::symbol::SymbolDictionary::open(root).expect("dict open");
            dict.intern("A").expect("intern A");
            dict.intern("B").expect("intern B");
            dict.flush().expect("flush");
        }
    }

    fn write_wal_frames(root: &Path, records: &[crate::repl::LogRecord]) {
        let wal_dir = root.join("wal");
        std::fs::create_dir_all(&wal_dir).expect("wal dir");
        let mut bytes = Vec::new();
        for rec in records {
            bytes.extend_from_slice(
                &crate::repl::log::encode_frame_bytes(rec).expect("encode frame"),
            );
        }
        std::fs::write(wal_dir.join("00000000000000000001.seg"), bytes).expect("wal segment");
        // #405 step 2: a hand-built segment dir carries its BASE
        // header (genesis base 0) like every Wal::open-created dir.
        crate::repl::log::write_live_base_header(&wal_dir, 0, 0, 0).expect("wal base header");
    }

    fn create_rec(seq: u64, table: &str) -> crate::repl::LogRecord {
        crate::repl::LogRecord::new(
            seq,
            1,
            crate::repl::RecordKind::CreateTable {
                name: table.to_string(),
                schema: schema(),
                cluster_by: None,
                primary_key: Vec::new(),
            },
        )
    }

    fn append_rec(seq: u64, table: &str, start_row: u64) -> crate::repl::LogRecord {
        crate::repl::LogRecord::new(
            seq,
            1,
            crate::repl::RecordKind::Append {
                table: table.to_string(),
                date: Date::new(1970, 1, 1).expect("date"),
                start_row,
                columns: vec![
                    crate::types::ColumnData::Timestamp(vec![1]),
                    crate::types::ColumnData::SymbolStr(vec![Some("A".to_string())]),
                    crate::types::ColumnData::Float(vec![1.0]),
                ],
            },
        )
    }

    /// F-R1: `verify_data_dir` flags a raw partition whose physical rows
    /// are BEHIND a WAL Append's `start_row` (the exact startup LogGap
    /// shape), even when its sidecar column files themselves verify Ok.
    /// Rewrites that can legitimately reduce rows (e.g. seal) suppress
    /// the cross-check.
    #[test]
    fn verify_data_dir_flags_partition_behind_wal_append() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let part = root.join("1970.01.01").join("t");
        std::fs::create_dir_all(&part).expect("mkdir");
        write_raw_partition(&part); // 2 physical rows
        crate::types::write_schema_file(&part.join(".schema"), &schema()).expect("schema");
        write_partition_checksums(&part, &schema()).expect("sidecar");
        write_repl_state(&root, 1, 1);
        // seq1 CreateTable, seq2 Append start_row=5 (> 2 physical rows).
        write_wal_frames(&root, &[create_rec(1, "t"), append_rec(2, "t", 5)]);

        let reports = verify_data_dir(&root).expect("verify");
        assert_eq!(reports.len(), 1);
        let report = &reports[0].1;
        assert!(
            report
                .columns
                .iter()
                .all(|(_, s)| *s == ColumnChecksumStatus::Ok),
            "column sidecars are healthy: {report:?}"
        );
        assert_eq!(report.wal_issues.len(), 1, "{report:?}");
        assert!(
            report.wal_issues[0].contains("start_row=5")
                && report.wal_issues[0].contains("ahead of physical rows=2"),
            "{report:?}"
        );
        assert!(!report.is_clean(), "{report:?}");

        // A rewrite record (SealPartition) makes row-count reduction
        // legitimate: the cross-check is skipped (no false positive).
        let root2 = dir.path().join("db2");
        let part2 = root2.join("1970.01.01").join("t");
        std::fs::create_dir_all(&part2).expect("mkdir");
        write_raw_partition(&part2);
        crate::types::write_schema_file(&part2.join(".schema"), &schema()).expect("schema");
        write_partition_checksums(&part2, &schema()).expect("sidecar");
        write_repl_state(&root2, 2, 2);
        let seal = crate::repl::LogRecord::new(
            2,
            1,
            crate::repl::RecordKind::SealPartition {
                table: "t".to_string(),
                date: Date::new(1970, 1, 1).expect("date"),
                target_rows: None,
                expected_epoch: None,
            },
        );
        write_wal_frames(&root2, &[create_rec(1, "t"), seal, append_rec(3, "t", 5)]);
        let reports = verify_data_dir(&root2).expect("verify");
        assert_eq!(reports.len(), 1);
        assert!(
            reports[0].1.wal_issues.is_empty(),
            "sealed/rewritten partition must not be flagged: {:?}",
            reports[0].1
        );
        assert!(reports[0].1.is_clean(), "{:?}", reports[0].1);
    }

    /// Issue #363: DROP TABLE + CREATE TABLE of the same name. WAL
    /// appends of the dropped incarnation (start_row counted against
    /// the OLD partition) must not be judged against the new
    /// incarnation's physical files. The new incarnation's own
    /// appends still are: truncating a column file of the live
    /// partition must still fail verification (negative control).
    #[test]
    fn verify_data_dir_ignores_dropped_incarnation_appends() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("db");
        let part = root.join("1970.01.01").join("t");
        std::fs::create_dir_all(&part).expect("mkdir");
        write_raw_partition(&part); // 2 physical rows (new incarnation)
        crate::types::write_schema_file(&part.join(".schema"), &schema()).expect("schema");
        write_partition_checksums(&part, &schema()).expect("sidecar");
        write_repl_state(&root, 6, 6);
        let drop_rec = crate::repl::LogRecord::new(
            4,
            1,
            crate::repl::RecordKind::DropTable {
                name: "t".to_string(),
            },
        );
        // Old incarnation: create@1, appends start_row 5 and 19.
        // Drop@4, recreate@5, new append start_row=0 (within 2 rows).
        write_wal_frames(
            &root,
            &[
                create_rec(1, "t"),
                append_rec(2, "t", 5),
                append_rec(3, "t", 19),
                drop_rec,
                create_rec(5, "t"),
                append_rec(6, "t", 0),
            ],
        );

        let reports = verify_data_dir(&root).expect("verify");
        assert_eq!(reports.len(), 1);
        let report = &reports[0].1;
        assert!(
            report.wal_issues.is_empty(),
            "dropped-incarnation appends must not be judged against the new \
             partition: {:?}",
            report.wal_issues
        );
        assert!(report.is_clean(), "{report:?}");

        // Negative control: real damage to the CURRENT incarnation is
        // still caught — truncate one row from the px column file.
        let px_path = part.join("px");
        let len = std::fs::metadata(&px_path).expect("px meta").len();
        let f = OpenOptions::new()
            .write(true)
            .open(&px_path)
            .expect("open px");
        f.set_len(len - 8).expect("truncate px by one row");
        drop(f);
        let reports = verify_data_dir(&root).expect("verify after truncate");
        let report = &reports[0].1;
        assert!(
            !report.is_clean(),
            "truncated current-incarnation column must still fail: {report:?}"
        );
        assert!(
            !report.length_issues.is_empty()
                || report.columns.iter().any(|(_, s)| {
                    matches!(s, ColumnChecksumStatus::ShorterThanRecorded { .. })
                }),
            "expected a length/short-file finding after truncation: {report:?}"
        );
    }

    /// F3 (round 2): the startup heal's provenance marker makes
    /// `verify_data_dir` skip WAL appends ABOVE the heal floor
    /// (their rows were deliberately cut), while the same shape
    /// WITHOUT a marker still fails, and appends at/below the
    /// floor are never masked by a marker.
    #[test]
    #[allow(clippy::type_complexity)]
    fn verify_data_dir_honours_heal_proof_marker() {
        let dir = tempfile::tempdir().expect("tempdir");
        let build =
            |name: &str, applied: u64, marker: Option<&[(String, String, u64, u64, u64)]>| {
                let root = dir.path().join(name);
                let part = root.join("1970.01.01").join("t");
                std::fs::create_dir_all(&part).expect("mkdir");
                write_raw_partition(&part); // 2 physical rows
                crate::types::write_schema_file(&part.join(".schema"), &schema()).expect("schema");
                write_partition_checksums(&part, &schema()).expect("sidecar");
                write_repl_state(&root, applied, applied);
                write_wal_frames(&root, &[create_rec(1, "t"), append_rec(2, "t", 5)]);
                if let Some(entries) = marker {
                    write_heal_proof(&root, entries).expect("heal marker");
                }
                root
            };

        // A: marker floor=1 (the watermark), append seq 2 above
        // the floor -> skipped; report clean.
        let root = build(
            "dbA",
            1,
            Some(&[("t".to_string(), "1970.01.01".to_string(), 1, 2, 2)]),
        );
        let reports = verify_data_dir(&root).expect("verify");
        assert_eq!(reports.len(), 1);
        assert!(
            reports[0].1.wal_issues.is_empty() && reports[0].1.is_clean(),
            "healed partition must verify clean: {:?}",
            reports[0].1
        );

        // B (negative): identical shape, NO marker -> still flagged.
        let root = build("dbB", 1, None);
        let reports = verify_data_dir(&root).expect("verify");
        assert_eq!(reports[0].1.wal_issues.len(), 1, "{:?}", reports[0].1);
        assert!(!reports[0].1.is_clean(), "{:?}", reports[0].1);

        // C: marker floor=5 covers the append's seq (2) -> the
        // marker does NOT mask at/below-floor corruption.
        let root = build(
            "dbC",
            5,
            Some(&[("t".to_string(), "1970.01.01".to_string(), 5, 2, 5)]),
        );
        let reports = verify_data_dir(&root).expect("verify");
        assert_eq!(reports[0].1.wal_issues.len(), 1, "{:?}", reports[0].1);
        assert!(!reports[0].1.is_clean(), "{:?}", reports[0].1);

        // E (round 3, marker expiry by applied): the SM has since
        // applied past the append (applied=2 >= seq 2) — its rows
        // must have landed, so the marker no longer exempts it
        // even though the partition still sits at proven_end.
        // This is the post-convergence tamper shape: full check.
        let root = build(
            "dbE",
            2,
            Some(&[("t".to_string(), "1970.01.01".to_string(), 1, 2, 2)]),
        );
        let reports = verify_data_dir(&root).expect("verify");
        assert_eq!(reports[0].1.wal_issues.len(), 1, "{:?}", reports[0].1);
        assert!(!reports[0].1.is_clean(), "{:?}", reports[0].1);

        // F (round 3, tamper right after heal): marker present,
        // append still unapplied, but zeroing the columns moves
        // the physical count off proven_end (2 -> 0), so the
        // bounded exemption no longer applies and the WAL
        // cross-check flags it (rc=1 shape, with marker present).
        let root = build(
            "dbF",
            1,
            Some(&[("t".to_string(), "1970.01.01".to_string(), 1, 2, 2)]),
        );
        let part = root.join("1970.01.01").join("t");
        for col in ["ts", "sym", "px"] {
            std::fs::write(part.join(col), b"").expect("zero column");
        }
        let reports = verify_data_dir(&root).expect("verify");
        assert_eq!(reports[0].1.wal_issues.len(), 2, "{:?}", reports[0].1);
        assert!(
            reports[0]
                .1
                .wal_issues
                .iter()
                .any(|m| m.contains("heal-proven")),
            "{:?}",
            reports[0].1
        );
        assert!(!reports[0].1.is_clean(), "{:?}", reports[0].1);

        // H (round 3, heal-proven floor): truncating ONE column
        // by a row moves physical rows (min across columns) below
        // proven_end -> flagged even though the append's
        // start_row is also ahead; the heal-proven message must
        // be present (the reviewer's truncate-16B tamper shape).
        let root = build(
            "dbH",
            1,
            Some(&[("t".to_string(), "1970.01.01".to_string(), 1, 2, 2)]),
        );
        let part = root.join("1970.01.01").join("t");
        std::fs::write(part.join("ts"), [1i64.to_le_bytes()].concat()).expect("truncate one col");
        let reports = verify_data_dir(&root).expect("verify");
        assert!(
            reports[0]
                .1
                .wal_issues
                .iter()
                .any(|m| m.contains("heal-proven")),
            "rows below heal-proven end must flag: {:?}",
            reports[0].1
        );
        assert!(!reports[0].1.is_clean(), "{:?}", reports[0].1);

        // G (round 3, expiry): clearing the partition's entry
        // removes it (last entry -> marker file deleted), and the
        // cross-check then applies in full again.
        let root = build(
            "dbG",
            1,
            Some(&[("t".to_string(), "1970.01.01".to_string(), 1, 2, 2)]),
        );
        clear_heal_proof_partitions(&root, &[("t".to_string(), "1970.01.01".to_string())])
            .expect("clear marker");
        assert!(
            !root.join("wal").join(HEAL_PROOF_FILE).exists(),
            "last entry cleared -> marker file must be gone"
        );
        let reports = verify_data_dir(&root).expect("verify");
        assert_eq!(reports[0].1.wal_issues.len(), 1, "{:?}", reports[0].1);

        // D: marker merge keeps the highest floor per partition.
        let root = build("dbD", 1, None);
        write_heal_proof(
            &root,
            &[("t".to_string(), "1970.01.01".to_string(), 3, 2, 3)],
        )
        .expect("marker 1");
        write_heal_proof(
            &root,
            &[("t".to_string(), "1970.01.01".to_string(), 7, 4, 7)],
        )
        .expect("marker 2");
        let proof = read_heal_proof(&root);
        assert_eq!(
            proof.get(&("t".to_string(), "1970.01.01".to_string())),
            Some(&(7, 4, 7)),
            "highest floor must win: {proof:?}"
        );
    }

    /// Offline length audit (issue #50): `verify_data_dir` must flag
    /// columns with unequal row counts and partial rows even with NO
    /// `.checksums` sidecar (an uncheckpointed/open partition), for
    /// every column kind incl. the variable-numeric offsets/blob pair.
    /// A healthy sidecar-less partition still passes and reports as
    /// unprotected (issue #65 wording) — the negative control.
    #[test]
    fn verify_data_dir_flags_unequal_and_partial_column_lengths() {
        let dir = tempfile::tempdir().expect("tempdir");
        let col = |name: &str, ty: ColumnType, typmod: i32| ColumnDef {
            name: name.to_string(),
            ty,
            id: 0,
            default: None,
            typmod,
        };
        let schema = vec![
            col("ts", ColumnType::Timestamp, -1),
            col("sym", ColumnType::Symbol, -1),
            col("px", ColumnType::Float, -1),
            col("b", ColumnType::Bool, -1),
            col("sh", ColumnType::Short, -1),
            col("i", ColumnType::Int, -1),
            col("u", ColumnType::Uuid, -1),
            col(
                "nfix",
                ColumnType::Numeric,
                crate::types::encode_numeric_typmod(20, 2),
            ),
            col("nvar", ColumnType::Numeric, -1),
        ];
        let part = dir.path().join("2026.12.11").join("t");
        std::fs::create_dir_all(&part).expect("mkdir");
        let rows = 3u64;
        let mut orig: std::collections::HashMap<String, Vec<u8>> = std::collections::HashMap::new();
        let mut put = |name: &str, bytes: Vec<u8>| {
            std::fs::write(part.join(name), &bytes).expect("write col");
            orig.insert(name.to_string(), bytes);
        };
        put(
            "ts",
            (0..rows)
                .flat_map(|r| (1000 + r as i64).to_le_bytes())
                .collect(),
        );
        put(
            "sym",
            (0..rows).flat_map(|r| (r as u32).to_le_bytes()).collect(),
        );
        put(
            "px",
            (0..rows).flat_map(|r| (r as f64).to_le_bytes()).collect(),
        );
        put("b", vec![1, 0, 1]);
        put(
            "sh",
            (0..rows).flat_map(|r| (r as i16).to_le_bytes()).collect(),
        );
        put(
            "i",
            (0..rows).flat_map(|r| (r as i32).to_le_bytes()).collect(),
        );
        put("u", vec![7u8; 16 * rows as usize]);
        put("nfix", vec![3u8; 16 * rows as usize]);
        // Variable pair: offsets [0,3,7,7], blob of 7 bytes (row 3 is
        // an empty/NULL span, exactly like an all-NULL tail).
        put(
            "nvar",
            [0u64, 3, 7, 7]
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect(),
        );
        put("nvar~var", vec![1, 2, 3, 4, 5, 6, 7]);
        crate::types::write_schema_file(&part.join(".schema"), &schema).expect("schema file");
        // Root symbol dictionary covering ids 0..3 (metadata audit;
        // writer-written v3 CRC format, #390).
        {
            let mut dict = crate::symbol::SymbolDictionary::open(dir.path()).expect("dict open");
            for s in ["A", "B", "C"] {
                dict.intern(s).expect("intern");
            }
            dict.flush().expect("flush");
        }
        let root = dir.path().to_path_buf();

        let mut n = 0usize;
        // Negative control: healthy, sidecar-less.
        let reports = verify_data_dir(&root).expect("verify baseline");
        n += 1;
        assert_eq!(reports.len(), 1);
        let report = &reports[0].1;
        assert!(
            report.length_issues.is_empty(),
            "healthy partition must have no length issues: {:?}",
            report.length_issues
        );
        assert!(report.is_clean(), "healthy partition: {report:?}");
        assert!(report.is_unprotected(), "no sidecar yet: {report:?}");

        let widths: [(&str, usize); 8] = [
            ("ts", 8),
            ("sym", 4),
            ("px", 8),
            ("b", 1),
            ("sh", 2),
            ("i", 4),
            ("u", 16),
            ("nfix", 16),
        ];
        let check = |tag: &str, file: &str, bytes: Vec<u8>, needle: &str| {
            std::fs::write(part.join(file), &bytes).expect("tamper");
            let reports = verify_data_dir(&root).expect("verify tampered");
            let report = &reports[0].1;
            assert!(
                !report.is_clean(),
                "{tag}: tampered partition must not be clean: {report:?}"
            );
            assert!(
                report
                    .length_issues
                    .iter()
                    .any(|issue| issue.contains(needle)),
                "{tag}: expected length issue containing {needle:?}, got {:?}",
                report.length_issues
            );
            std::fs::write(part.join(file), orig[file].clone()).expect("restore");
        };
        for (name, width) in widths {
            let bytes = orig[name].clone();
            check(
                &format!("whole-row truncate {name}"),
                name,
                bytes[..bytes.len() - width].to_vec(),
                "unequal row counts",
            );
            n += 1;
            if width > 1 {
                check(
                    &format!("partial-row truncate {name}"),
                    name,
                    bytes[..bytes.len() - 1].to_vec(),
                    "partial row",
                );
                n += 1;
            }
        }
        // Extension is also unequal (a longer column, not just shorter).
        let mut extended = orig["px"].clone();
        extended.extend_from_slice(&9f64.to_le_bytes());
        check("extend px by a row", "px", extended, "unequal row counts");
        n += 1;
        // Variable numeric: whole offset entry, partial entry, blob
        // truncation, and a non-monotonic offsets rewrite.
        let nvar = orig["nvar"].clone();
        check(
            "nvar offsets whole-entry truncate",
            "nvar",
            nvar[..nvar.len() - 8].to_vec(),
            "unequal row counts",
        );
        n += 1;
        check(
            "nvar offsets partial-entry truncate",
            "nvar",
            nvar[..nvar.len() - 4].to_vec(),
            "partial offset entry",
        );
        n += 1;
        let blob = orig["nvar~var"].clone();
        check(
            "nvar blob truncate by 1",
            "nvar~var",
            blob[..blob.len() - 1].to_vec(),
            "disagrees with final offset",
        );
        n += 1;
        check(
            "nvar offsets non-monotonic",
            "nvar",
            [0u64, 7, 3, 7]
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect(),
            "offsets decrease",
        );
        n += 1;

        // Restored tree verifies clean again (N printed for the gate).
        let reports = verify_data_dir(&root).expect("verify restored");
        assert!(reports[0].1.is_clean(), "restored: {:?}", reports[0].1);
        eprintln!("verify_data_dir length-audit cases examined: N={n}");
        assert!(n >= 20, "expected at least 20 tamper cases, got {n}");
    }

    /// Offline length audit on a compressed generation (issue #50):
    /// the manifest declares the row count; truncating a raw sibling
    /// or an encoded `.cz` container, flipping a payload byte, or
    /// damaging the manifest itself must all be flagged. The healthy
    /// compressed partition passes and is NOT unprotected (container
    /// CRCs are its checksum protection).
    #[test]
    fn verify_data_dir_flags_compressed_length_and_crc_damage() {
        let _serial = crate::compression::compress_test_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.12.11").join("ct");
        std::fs::create_dir_all(&root).expect("mkdir");
        let schema = all_types_schema();
        for (name, bytes) in &all_types_values() {
            std::fs::write(root.join(name), bytes).expect("write col");
        }
        std::fs::write(root.join(".closed"), b"").expect("closed marker");
        crate::types::write_schema_file(&root.join(".schema"), &schema).expect("schema file");
        let suite = crate::compress::SuiteConfig {
            min_bytes: 1024,
            ..crate::compress::DEFAULT_SUITE
        };
        crate::compression::compress_partition_dir(
            &root,
            &schema,
            &crate::compression::CompressOptions {
                suite,
                require_closed: true,
                publish_lock: None,
                expected_codec_crc: None,
            },
        )
        .expect("compress");
        let data_root = dir.path().to_path_buf();
        // Root dictionary covering the fixture's ids 0..50 (metadata
        // audit; writer-written v3 CRC format, #390).
        {
            let mut dict = crate::symbol::SymbolDictionary::open(&data_root).expect("dict open");
            for i in 0..50 {
                dict.intern(&format!("S{i}")).expect("intern");
            }
            dict.flush().expect("flush");
        }
        let storage = resolve_storage_dir(&root);

        let mut n = 0usize;
        let reports = verify_data_dir(&data_root).expect("verify healthy compressed");
        n += 1;
        assert_eq!(reports.len(), 1, "{reports:?}");
        let report = &reports[0].1;
        assert!(
            report.length_issues.is_empty(),
            "healthy compressed generation: {:?}",
            report.length_issues
        );
        assert!(report.is_clean(), "{report:?}");
        assert!(!report.is_unprotected(), "container CRCs protect it");

        let tamper = |tag: &str, path: &Path, bytes: Vec<u8>, needle: &str| {
            let orig_bytes = std::fs::read(path).expect("read victim");
            std::fs::write(path, &bytes).expect("tamper");
            let reports = verify_data_dir(&data_root).expect("verify tampered");
            let report = &reports[0].1;
            assert!(
                !report.is_clean(),
                "{tag}: tampered compressed partition must not be clean: {report:?}"
            );
            assert!(
                report
                    .length_issues
                    .iter()
                    .any(|issue| issue.contains(needle)),
                "{tag}: expected issue containing {needle:?}, got {:?}",
                report.length_issues
            );
            std::fs::write(path, &orig_bytes).expect("restore");
        };

        // Encoded container: truncate by one byte, then flip a byte.
        let cz = std::fs::read_dir(&storage)
            .expect("storage list")
            .flatten()
            .map(|e| e.path())
            .find(|p| p.extension().is_some_and(|x| x == "cz"))
            .expect("an encoded .cz container");
        let cz_bytes = std::fs::read(&cz).expect("read cz");
        tamper(
            "cz truncate",
            &cz,
            cz_bytes[..cz_bytes.len() - 1].to_vec(),
            "payload_len",
        );
        n += 1;
        let mut flipped = cz_bytes.clone();
        let mid = flipped.len() / 2;
        flipped[mid] ^= 0xFF;
        tamper("cz flip", &cz, flipped, "CRC mismatch");
        n += 1;

        // Manifest itself: a flipped digit breaks its header CRC.
        let manifest = storage.join(crate::compress::MANIFEST_FILE_NAME);
        let mut mbytes = std::fs::read(&manifest).expect("read manifest");
        let pos = mbytes
            .iter()
            .position(|&b| b.is_ascii_digit())
            .expect("digit in manifest");
        mbytes[pos] = if mbytes[pos] == b'9' { b'0' } else { b'9' };
        tamper(
            "manifest flip",
            &manifest,
            mbytes,
            "compression manifest invalid",
        );
        n += 1;

        // A RAW sibling truncated by one byte (if the suite left one).
        if let Some(raw) = std::fs::read_dir(&storage)
            .expect("storage list")
            .flatten()
            .map(|e| e.path())
            .find(|p| {
                p.is_file()
                    && schema
                        .iter()
                        .any(|d| Some(d.name.as_str()) == p.file_name().and_then(|n| n.to_str()))
                    && p.metadata().is_ok_and(|m| m.len() > 1)
            })
        {
            let raw_bytes = std::fs::read(&raw).expect("read raw");
            tamper(
                "raw sibling truncate",
                &raw,
                raw_bytes[..raw_bytes.len() - 1].to_vec(),
                "manifest rows",
            );
            n += 1;
        }

        let reports = verify_data_dir(&data_root).expect("verify restored");
        assert!(reports[0].1.is_clean(), "restored: {:?}", reports[0].1);
        eprintln!("verify_data_dir compressed-audit cases examined: N={n}");
        assert!(
            n >= 4,
            "expected at least 4 compressed tamper cases, got {n}"
        );
    }

    /// Offline metadata audit: damage to `.attrs`, `.layout`,
    /// `sym.parted`, `<table>.cluster`, `.repl_state`, the `sym`
    /// dictionary, and the `.schema` `#table` header must be flagged
    /// (each is a shape the load paths refuse, silently misread, or
    /// silently repair away from the operator's knowledge), while a
    /// healthy sealed+clustered tree passes clean.
    /// Issue #390: a same-length flip inside a symbol-dictionary entry
    /// (still valid UTF-8) must be flagged by `verify_data_dir`, and a
    /// trailer-less `.attrs` must be flagged rather than accepted. On
    /// the base tree both shapes audit clean (the dictionary had no
    /// checksum at all; the trailer was optional).
    #[test]
    fn verify_data_dir_flags_flipped_sym_entry_and_trailerless_attrs() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let mk = |name: &str, ty: ColumnType| ColumnDef {
            name: name.to_string(),
            ty,
            id: 0,
            default: None,
            typmod: -1,
        };
        let schema = vec![
            mk("ts", ColumnType::Timestamp),
            mk("sym", ColumnType::Symbol),
            mk("px", ColumnType::Float),
        ];
        let part = root.join("2026.01.02").join("t");
        std::fs::create_dir_all(&part).expect("mkdir");
        let ts = [10i64, 20, 30, 40];
        std::fs::write(
            part.join("ts"),
            ts.iter().flat_map(|v| v.to_le_bytes()).collect::<Vec<_>>(),
        )
        .expect("ts");
        std::fs::write(
            part.join("sym"),
            [0u32, 1, 0, 1]
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect::<Vec<_>>(),
        )
        .expect("sym");
        std::fs::write(
            part.join("px"),
            [1f64, 2f64, 3f64, 4f64]
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect::<Vec<_>>(),
        )
        .expect("px");
        crate::types::write_schema_file(&part.join(".schema"), &schema).expect("schema");
        {
            let mut dict = crate::symbol::SymbolDictionary::open(&root).expect("dict open");
            dict.intern("AAPL").expect("intern");
            dict.intern("MSFT").expect("intern");
            dict.flush().expect("flush");
        }
        let issues_of = |root: &Path| -> Vec<String> {
            verify_data_dir(root)
                .expect("verify")
                .iter()
                .flat_map(|(_, r)| {
                    r.meta_issues
                        .iter()
                        .cloned()
                        .chain(r.wal_issues.iter().cloned())
                })
                .collect()
        };
        let healthy = issues_of(&root);
        assert!(
            healthy
                .iter()
                .all(|i| !i.contains("CRC") && !i.contains("checksum coverage")),
            "healthy dictionary must not be flagged: {healthy:?}"
        );
        // Flip one payload byte (`AAPL` -> `@APL`, same length).
        let mut bytes = std::fs::read(root.join("sym")).expect("read dict");
        let at = bytes
            .windows(4)
            .position(|w| w == b"AAPL")
            .expect("AAPL payload");
        bytes[at] = b'@';
        std::fs::write(root.join("sym"), &bytes).expect("write flipped dict");
        let issues = issues_of(&root);
        assert!(
            issues.iter().any(|i| i.contains("CRC")),
            "flipped dictionary entry must be CRC-flagged (N=1 flip): {issues:?}"
        );
        // Trailer-less `.attrs` (pre-CRC shape) is flagged.
        {
            let dict = crate::symbol::SymbolDictionary::open(&root);
            assert!(dict.is_err(), "writer open refuses the flipped dictionary");
        }
        // Restore a CRC-valid dictionary via a fresh writer file.
        let _ = std::fs::remove_file(root.join("sym"));
        {
            let mut dict = crate::symbol::SymbolDictionary::open(&root).expect("dict reopen");
            dict.intern("AAPL").expect("intern");
            dict.intern("MSFT").expect("intern");
            dict.flush().expect("flush");
        }
        std::fs::write(part.join(".attrs"), "sorted ts 1\n").expect("trailerless attrs");
        let issues = issues_of(&root);
        assert!(
            issues.iter().any(|i| i.contains("no `#end` CRC trailer")),
            "trailer-less .attrs must be flagged (N=1 file): {issues:?}"
        );
    }

    #[test]
    fn verify_data_dir_flags_metadata_damage() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let mk = |name: &str, ty: ColumnType| ColumnDef {
            name: name.to_string(),
            ty,
            id: 0,
            default: None,
            typmod: -1,
        };
        let schema = vec![
            mk("ts", ColumnType::Timestamp),
            mk("sym", ColumnType::Symbol),
            mk("s2", ColumnType::Symbol),
            mk("px", ColumnType::Float),
        ];
        let part = root.join("2026.01.02").join("t");
        std::fs::create_dir_all(&part).expect("mkdir");
        // Physical ts is NOT sorted (seal clusters by symbol first);
        // sym ids are clustered [AAA AAA BBB CCC] = [0 0 1 2].
        let ts = [10i64, 20, 15, 40];
        let sym = [0u32, 0, 1, 2];
        std::fs::write(
            part.join("ts"),
            ts.iter().flat_map(|v| v.to_le_bytes()).collect::<Vec<_>>(),
        )
        .expect("ts");
        std::fs::write(
            part.join("sym"),
            sym.iter().flat_map(|v| v.to_le_bytes()).collect::<Vec<_>>(),
        )
        .expect("sym");
        std::fs::write(
            part.join("s2"),
            [0u32; 4]
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect::<Vec<_>>(),
        )
        .expect("s2");
        std::fs::write(
            part.join("px"),
            [1f64, 2f64, 3f64, 4f64]
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect::<Vec<_>>(),
        )
        .expect("px");
        crate::types::write_schema_file(&part.join(".schema"), &schema).expect("schema");
        // Dictionary, cluster config, repl state. The dictionary is
        // written through the writer open so it carries the v3
        // per-entry CRCs (#390) — a legacy-format fixture would now
        // audit-flag as unprotected.
        let dict_orig = {
            let mut dict = crate::symbol::SymbolDictionary::open(&root).expect("dict open");
            for s in ["AAA", "BBB", "CCC"] {
                dict.intern(s).expect("intern");
            }
            dict.flush().expect("flush");
            drop(dict);
            std::fs::read(root.join("sym")).expect("read dict")
        };
        std::fs::write(root.join("t.cluster"), b"sym\n").expect("cluster cfg");
        // The `name_epoch` line (`74` = hex for "t") records t's
        // identity in the epoch map: it is the offline redundancy the
        // `#table` flip case below is caught against (#210 — the id
        // follows the table identity, so a bare wrong id in an
        // epoch-less single-partition tree is indistinguishable from
        // a completed rename and is accepted there).
        let repl_orig = format!(
            "mode=manual\nrole=standalone\nterm=1\nnode_id=n1\n\
applied_seq=9\nsynced_seq=9\nseal_synced_seq=9\nlast_write_seq=9\nacked_floor=0\n\
leader=\nneeds_snapshot_seq=0\nneeds_snapshot_reason=\nlineage_id=abc123\n\
name_epoch=74\t9\t{}\n",
            crate::types::stable_table_id("t")
        )
        .into_bytes();
        std::fs::write(root.join(".repl_state"), &repl_orig).expect("repl state");
        // .attrs: sorted ts = 0 (truthful), cluster sym.
        let attrs_with = |sorted_ts: bool, cluster: Option<&str>| {
            let mut flags = BTreeMap::new();
            flags.insert("ts".to_string(), sorted_ts);
            attributes::format_attrs_full(&flags, &BTreeMap::new(), cluster)
        };
        let attrs_orig = attrs_with(false, Some("sym"));
        std::fs::write(part.join(".attrs"), &attrs_orig).expect("attrs");
        // .parted + .layout describing the sealed body.
        let offsets = vec![0u64, 2, 3, 4, 4];
        let pi = PartedIndex::new(offsets.clone(), 4, 3).expect("parted");
        pi.save(&part, "sym").expect("save parted");
        let parted_crc_of = |offs: &[u64]| {
            let mut buf = Vec::new();
            for o in offs {
                buf.extend_from_slice(&o.to_le_bytes());
            }
            crc32c_fast(&buf)
        };
        let body_crc = body_content_crc(&part, &schema, 4).expect("body crc");
        let layout_orig = LayoutDesc {
            epoch: 2,
            body_rows: 4,
            parted_crc: parted_crc_of(&offsets),
            body_crc,
            codec_crc: 0,
        };
        layout_orig.write_atomic(&part).expect("layout");

        let mut n = 0usize;
        let reports = verify_data_dir(&root).expect("verify healthy");
        n += 1;
        assert_eq!(reports.len(), 1, "{reports:?}");
        assert!(
            reports[0].1.meta_issues.is_empty(),
            "healthy sealed+clustered tree must have no metadata issues: {:?}",
            reports[0].1.meta_issues
        );
        assert!(reports[0].1.is_clean(), "{:?}", reports[0].1);

        let check = |tag: &str, needle: &str| {
            let reports = verify_data_dir(&root).expect("verify tampered");
            let all: Vec<String> = reports
                .iter()
                .flat_map(|(_, r)| r.meta_issues.iter().cloned())
                .collect();
            assert!(
                all.iter().any(|i| i.contains(needle)),
                "{tag}: expected metadata issue containing {needle:?}, got {all:?}"
            );
            assert!(
                !reports[0].1.is_clean(),
                "{tag}: tampered tree must not be clean"
            );
        };
        // --- .attrs ---
        std::fs::write(part.join(".attrs"), attrs_with(true, Some("sym"))).expect("attrs");
        check(
            "attrs sorted=1 on unsorted ts",
            "not in non-decreasing order",
        );
        n += 1;
        let mut bad_trailer = attrs_orig.clone();
        let last = bad_trailer.len() - 2;
        bad_trailer.replace_range(
            last..last + 1,
            if &bad_trailer[last..last + 1] == "0" {
                "1"
            } else {
                "0"
            },
        );
        std::fs::write(part.join(".attrs"), &bad_trailer).expect("attrs");
        check("attrs trailer flip", "trailer CRC mismatch");
        n += 1;
        std::fs::write(
            part.join(".attrs"),
            "# esuyo-tsdb partition attributes v1\nsorted ts 0\nbogus x\n#end 00000000\n",
        )
        .expect("attrs");
        check("attrs malformed line", "malformed record");
        n += 1;
        std::fs::write(part.join(".attrs"), attrs_with(false, Some("nope"))).expect("attrs");
        check(
            "attrs cluster unknown column",
            "`cluster` record names column",
        );
        n += 1;
        std::fs::write(part.join(".attrs"), &attrs_orig).expect("attrs restore");
        // --- .layout ---
        let mut d = layout_orig;
        d.body_crc ^= 1;
        d.write_atomic(&part).expect("layout");
        check("layout body_crc flip", "body_crc=");
        n += 1;
        let mut d = layout_orig;
        d.body_rows = 3;
        d.write_atomic(&part).expect("layout");
        check(
            "layout body_rows shrink",
            "disagrees with the live parted index",
        );
        n += 1;
        std::fs::write(part.join(".layout"), b"v1 2 4").expect("layout");
        check("layout truncate", ".layout invalid");
        n += 1;
        layout_orig.write_atomic(&part).expect("layout restore");
        // --- .parted semantic boundary shift (layout updated to match,
        // so only the slice-content check can catch it) ---
        let shifted = vec![0u64, 1, 3, 4, 4];
        PartedIndex::new(shifted.clone(), 4, 3)
            .expect("parted")
            .save(&part, "sym")
            .expect("save shifted parted");
        let mut d = layout_orig;
        d.parted_crc = parted_crc_of(&shifted);
        d.write_atomic(&part).expect("layout");
        check("parted boundary shift", "parted slice");
        n += 1;
        // Restore parted + layout.
        pi.save(&part, "sym").expect("parted restore");
        layout_orig.write_atomic(&part).expect("layout restore");
        std::fs::write(part.join("sym.parted"), b"ESUYOPD1\0\0").expect("parted truncate");
        check("parted truncate", "parted index for");
        n += 1;
        pi.save(&part, "sym").expect("parted restore");
        // --- dictionary coverage / shape ---
        let mut bad_sym = sym
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect::<Vec<u8>>();
        bad_sym[12..16].copy_from_slice(&7u32.to_le_bytes());
        std::fs::write(part.join("sym"), &bad_sym).expect("sym col");
        check("dictionary coverage", "dictionary id 7");
        n += 1;
        std::fs::write(
            part.join("sym"),
            sym.iter().flat_map(|v| v.to_le_bytes()).collect::<Vec<_>>(),
        )
        .expect("sym col restore");
        std::fs::write(root.join("sym"), b"AAA\nBBB\nCCC\nAAA\n").expect("dict dup");
        check("dictionary duplicate", "duplicate entries");
        n += 1;
        std::fs::write(root.join("sym"), b"AAA\nBBB\nCC").expect("dict torn");
        check("dictionary torn final line", "trailing newline");
        n += 1;
        std::fs::remove_file(root.join("sym")).expect("dict delete");
        check("dictionary missing", "dictionary is missing");
        n += 1;
        std::fs::write(root.join("sym"), &dict_orig).expect("dict restore");
        // --- <table>.cluster ---
        std::fs::write(root.join("t.cluster"), b"nope\n").expect("cluster cfg");
        check("cluster cfg unknown column", "not in the schema");
        n += 1;
        std::fs::write(root.join("t.cluster"), b"s2\n").expect("cluster cfg");
        check(
            "cluster cfg wrong symbol column",
            "<table>.cluster names \"s2\"",
        );
        n += 1;
        std::fs::write(root.join("t.cluster"), b"sym\n").expect("cluster cfg restore");
        // --- .repl_state (via verify; WAL-range via direct call) ---
        let repl_seal = String::from_utf8(repl_orig.to_vec())
            .expect("utf8")
            .replace("seal_synced_seq=9", "seal_synced_seq=99");
        std::fs::write(root.join(".repl_state"), &repl_seal).expect("repl");
        check("repl seal ahead of synced", "ahead of synced_seq");
        n += 1;
        let repl_bad_num = String::from_utf8(repl_orig.to_vec())
            .expect("utf8")
            .replace("applied_seq=9", "applied_seq=abc");
        std::fs::write(root.join(".repl_state"), &repl_bad_num).expect("repl");
        check("repl unparseable applied_seq", "is not a number");
        n += 1;
        std::fs::write(root.join(".repl_state"), &repl_orig).expect("repl restore");
        let ahead = repl_state_issues(&root, Some(9))
            .into_iter()
            .any(|i| i.contains("ahead of the retained"));
        assert!(!ahead, "healthy repl state must pass the WAL-range check");
        let mut many = String::from_utf8(repl_orig.to_vec()).expect("utf8");
        many = many.replace("applied_seq=9", "applied_seq=5000");
        std::fs::write(root.join(".repl_state"), &many).expect("repl");
        let issues = repl_state_issues(&root, Some(9));
        assert!(
            issues
                .iter()
                .any(|i| i.contains("ahead of the retained WAL")),
            "applied ahead of WAL must flag: {issues:?}"
        );
        n += 1;
        std::fs::write(root.join(".repl_state"), &repl_orig).expect("repl restore");
        // --- .schema #table header ---
        let schema_orig = std::fs::read(part.join(".schema")).expect("schema bytes");
        let want_id = crate::types::stable_table_id("t");
        std::fs::write(
            part.join(".schema"),
            crate::types::format_schema_with_header(&schema, want_id + 1, 1),
        )
        .expect("schema tamper");
        check("schema #table flip", "#table id");
        n += 1;
        std::fs::write(part.join(".schema"), &schema_orig).expect("schema restore");
        // --- truncated tails (writers always terminate lines) ---
        let mut short_schema = schema_orig.clone();
        short_schema.pop();
        std::fs::write(part.join(".schema"), &short_schema).expect("schema truncate");
        check(
            "schema truncated tail",
            ".schema does not end with a newline",
        );
        n += 1;
        std::fs::write(part.join(".schema"), &schema_orig).expect("schema restore");
        std::fs::write(root.join("t.cluster"), b"sym").expect("cluster cfg");
        check("cluster cfg truncated tail", "does not end with a newline");
        n += 1;
        std::fs::write(root.join("t.cluster"), b"sym\n").expect("cluster cfg restore");
        std::fs::write(part.join(".attrs"), b"# esuyo-tsdb").expect("attrs truncate");
        check("attrs truncated tail", ".attrs does not end with a newline");
        n += 1;
        std::fs::write(part.join(".attrs"), &attrs_orig).expect("attrs restore");
        let repl_spliced = String::from_utf8(repl_orig.to_vec())
            .expect("utf8")
            .replace(
                "synced_seq=9\nseal_synced_seq=9",
                "synced_s\u{0}l_synced_seq=9",
            );
        std::fs::write(root.join(".repl_state"), &repl_spliced).expect("repl splice");
        check("repl spliced key", "malformed key");
        n += 1;
        std::fs::write(root.join(".repl_state"), &repl_orig).expect("repl restore");

        // Restored tree verifies clean again.
        let reports = verify_data_dir(&root).expect("verify restored");
        assert!(
            reports[0].1.is_clean(),
            "restored: {:?}",
            reports[0].1.meta_issues
        );
        eprintln!("verify_data_dir metadata-audit cases examined: N={n}");
        assert!(n >= 18, "expected at least 18 metadata cases, got {n}");
    }

    /// Issue #210: the `.schema` `#table` id is the table's identity,
    /// carried across renames — a cleanly renamed table (or chain
    /// a->b->c) keeps the genesis id and must verify clean, a fresh
    /// table reusing the old name shares that genesis id legitimately
    /// and must also verify clean, while a flipped digit caught
    /// against redundancy (epoch line, or disagreeing siblings) is
    /// still flagged.
    #[test]
    fn verify_table_id_audit_accepts_renamed_identity() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let mk = |name: &str, ty: ColumnType| ColumnDef {
            name: name.to_string(),
            ty,
            id: 0,
            default: None,
            typmod: -1,
        };
        // No symbol columns: `metadata_issues` then needs no data
        // files, so crafted `.schema`-only partitions audit clean
        // apart from the `#table` header under test.
        let schema = vec![mk("ts", ColumnType::Timestamp), mk("n", ColumnType::Long)];
        let write_part = |date: &str, table: &str, id: u64| -> PathBuf {
            let part = root.join(date).join(table);
            fs::create_dir_all(&part).expect("mkdir");
            fs::write(
                part.join(".schema"),
                crate::types::format_schema_with_header(&schema, id, 1),
            )
            .expect("schema");
            part
        };
        let audit = |part: &Path, table: &str, accepted: &HashMap<String, Vec<u64>>| {
            let ids = accepted.get(table).map(|v| v.as_slice()).unwrap_or(&[]);
            let (issues, _warns) = metadata_issues(part, part, &schema, None, None, ids);
            issues
        };
        let stable = crate::types::stable_table_id;
        let mut n = 0usize;

        // Renamed t -> u: every partition still carries t's genesis
        // id, consistently. No `.repl_state` (standalone shape).
        let u1 = write_part("2026.01.01", "u", stable("t"));
        let u2 = write_part("2026.01.02", "u", stable("t"));
        let accepted = accepted_table_ids_by_table(&root);
        assert!(
            accepted["u"].contains(&stable("t")),
            "renamed identity must be accepted: {:?}",
            accepted["u"]
        );
        for part in [&u1, &u2] {
            let issues = audit(part, "u", &accepted);
            assert!(
                issues.is_empty(),
                "renamed partition must audit clean: {issues:?}"
            );
            n += 1;
        }
        // Name reuse: a fresh table under the old name `t` carries the
        // same genesis id. Both tables verify clean (replicated
        // consumers tell the generations apart by log position).
        let t1 = write_part("2026.01.03", "t", stable("t"));
        let accepted = accepted_table_ids_by_table(&root);
        let issues = audit(&t1, "t", &accepted);
        assert!(
            issues.is_empty(),
            "recreated-name table must audit clean: {issues:?}"
        );
        n += 1;
        // Rename chain shape a -> b -> c: c carries a's genesis id.
        let c1 = write_part("2026.01.04", "c", stable("a"));
        let accepted = accepted_table_ids_by_table(&root);
        let issues = audit(&c1, "c", &accepted);
        assert!(
            issues.is_empty(),
            "chain-renamed partition must audit clean: {issues:?}"
        );
        n += 1;
        // Flipped digit in ONE partition of u (epoch-less): the
        // siblings disagree and the flip matches neither the
        // name-derived id nor the consistent sibling id.
        let u3 = write_part("2026.01.05", "u", stable("t") + 1);
        let accepted = accepted_table_ids_by_table(&root);
        let issues = audit(&u3, "u", &accepted);
        assert!(
            issues.iter().any(|i| i.contains("#table id")),
            "flipped partition must be flagged: {issues:?}"
        );
        n += 1;
        fs::remove_dir_all(&u3).expect("remove flipped partition");
        // Epoch-proven identity: with a `name_epoch` line for u
        // recording t's id, a single partition carrying a flipped id
        // is flagged even though it is the table's only partition
        // (`75` = hex for "u`). Exercised on a fresh tree.
        let dir2 = tempfile::tempdir().expect("tempdir");
        let root2 = dir2.path().to_path_buf();
        let part2 = root2.join("2026.01.01").join("u");
        fs::create_dir_all(&part2).expect("mkdir2");
        fs::write(
            part2.join(".schema"),
            crate::types::format_schema_with_header(&schema, stable("t") + 1, 1),
        )
        .expect("schema2");
        fs::write(
            root2.join(".repl_state"),
            format!(
                "mode=manual\nrole=standalone\nterm=1\nnode_id=n1\napplied_seq=9\nsynced_seq=9\n\
seal_synced_seq=9\nlast_write_seq=9\nacked_floor=0\nleader=\nneeds_snapshot_seq=0\n\
needs_snapshot_reason=\nname_epoch=75\t9\t{}\n",
                stable("t")
            ),
        )
        .expect("repl state2");
        let accepted2 = accepted_table_ids_by_table(&root2);
        let ids2 = accepted2.get("u").map(|v| v.as_slice()).unwrap_or(&[]);
        let (issues, _warns) = metadata_issues(&part2, &part2, &schema, None, None, ids2);
        assert!(
            issues.iter().any(|i| i.contains("#table id")),
            "epoch-contradicting flip must be flagged: {issues:?}"
        );
        n += 1;
        // The epoch-proven id itself audits clean.
        fs::write(
            part2.join(".schema"),
            crate::types::format_schema_with_header(&schema, stable("t"), 1),
        )
        .expect("schema2 restore");
        let accepted2 = accepted_table_ids_by_table(&root2);
        let ids2 = accepted2.get("u").map(|v| v.as_slice()).unwrap_or(&[]);
        let (issues, _warns) = metadata_issues(&part2, &part2, &schema, None, None, ids2);
        assert!(
            issues.is_empty(),
            "epoch-proven id must audit clean: {issues:?}"
        );
        n += 1;
        // #227: epoch evidence exists somewhere in the tree (a line
        // for `b`), but `a`'s own line is missing and `a`'s only
        // partition carries a foreign id. The consistent-id fallback
        // must NOT apply per table — a real rename into `a` always
        // writes a nonzero line for `a` — so the flip is flagged,
        // while the same shape carrying `a`'s name-derived id (the
        // no-line-but-clean sanity shape) still audits clean.
        let dir3 = tempfile::tempdir().expect("tempdir");
        let root3 = dir3.path().to_path_buf();
        let part3 = root3.join("2026.01.01").join("a");
        fs::create_dir_all(&part3).expect("mkdir3");
        fs::write(
            part3.join(".schema"),
            crate::types::format_schema_with_header(&schema, stable("a") + 99991, 1),
        )
        .expect("schema3");
        // `62` = hex for "b": evidence for other tables only.
        fs::write(
            root3.join(".repl_state"),
            format!(
                "mode=manual\nrole=standalone\nterm=1\nnode_id=n1\napplied_seq=9\nsynced_seq=9\n\
 seal_synced_seq=9\nlast_write_seq=9\nacked_floor=0\nleader=\nneeds_snapshot_seq=0\n\
 needs_snapshot_reason=\nname_epoch=62\t9\t{}\n",
                stable("b")
            ),
        )
        .expect("repl state3");
        let accepted3 = accepted_table_ids_by_table(&root3);
        let ids3 = accepted3.get("a").map(|v| v.as_slice()).unwrap_or(&[]);
        let (issues, _warns) = metadata_issues(&part3, &part3, &schema, None, None, ids3);
        assert!(
            issues.iter().any(|i| i.contains("#table id")),
            "missing epoch line + foreign id (other evidence present) must be flagged: {issues:?}"
        );
        n += 1;
        fs::write(
            part3.join(".schema"),
            crate::types::format_schema_with_header(&schema, stable("a"), 1),
        )
        .expect("schema3 clean");
        let accepted3 = accepted_table_ids_by_table(&root3);
        let ids3 = accepted3.get("a").map(|v| v.as_slice()).unwrap_or(&[]);
        let (issues, _warns) = metadata_issues(&part3, &part3, &schema, None, None, ids3);
        assert!(
            issues.is_empty(),
            "missing epoch line + name-derived id must audit clean: {issues:?}"
        );
        n += 1;
        // #227 case 12: `a`'s epoch line exists but says 0 (absent)
        // while `a` has a partition with a foreign id — flagged;
        // with the name-derived id it audits clean.
        fs::write(
            root3.join(".repl_state"),
            format!(
                "mode=manual\nrole=standalone\nterm=1\nnode_id=n1\napplied_seq=9\nsynced_seq=9\n\
 seal_synced_seq=9\nlast_write_seq=9\nacked_floor=0\nleader=\nneeds_snapshot_seq=0\n\
 needs_snapshot_reason=\nname_epoch=61\t9\t0\nname_epoch=62\t9\t{}\n",
                stable("b")
            ),
        )
        .expect("repl state3 zero");
        fs::write(
            part3.join(".schema"),
            crate::types::format_schema_with_header(&schema, stable("a") + 99991, 1),
        )
        .expect("schema3 zero flip");
        let accepted3 = accepted_table_ids_by_table(&root3);
        let ids3 = accepted3.get("a").map(|v| v.as_slice()).unwrap_or(&[]);
        let (issues, _warns) = metadata_issues(&part3, &part3, &schema, None, None, ids3);
        assert!(
            issues.iter().any(|i| i.contains("#table id")),
            "zero epoch line + foreign id must be flagged: {issues:?}"
        );
        n += 1;
        fs::write(
            part3.join(".schema"),
            crate::types::format_schema_with_header(&schema, stable("a"), 1),
        )
        .expect("schema3 zero clean");
        let accepted3 = accepted_table_ids_by_table(&root3);
        let ids3 = accepted3.get("a").map(|v| v.as_slice()).unwrap_or(&[]);
        let (issues, _warns) = metadata_issues(&part3, &part3, &schema, None, None, ids3);
        assert!(
            issues.is_empty(),
            "zero epoch line + name-derived id must audit clean: {issues:?}"
        );
        n += 1;
        // Legacy/epoch-less substance: `.repl_state` exists but
        // carries NO `name_epoch` line at all (a tree written before
        // epoch records existed). The tree-wide fallback applies:
        // a renamed table's consistent id (`u` carrying `t`'s
        // genesis id) audits clean.
        let dir4 = tempfile::tempdir().expect("tempdir");
        let root4 = dir4.path().to_path_buf();
        let part4 = root4.join("2026.01.01").join("u");
        fs::create_dir_all(&part4).expect("mkdir4");
        fs::write(
            part4.join(".schema"),
            crate::types::format_schema_with_header(&schema, stable("t"), 1),
        )
        .expect("schema4");
        fs::write(
            root4.join(".repl_state"),
            "mode=manual\nrole=standalone\nterm=1\nnode_id=n1\napplied_seq=9\nsynced_seq=9\n\
 seal_synced_seq=9\nlast_write_seq=9\nacked_floor=0\nleader=\nneeds_snapshot_seq=0\n\
 needs_snapshot_reason=\n",
        )
        .expect("repl state4");
        let accepted4 = accepted_table_ids_by_table(&root4);
        let ids4 = accepted4.get("u").map(|v| v.as_slice()).unwrap_or(&[]);
        let (issues, _warns) = metadata_issues(&part4, &part4, &schema, None, None, ids4);
        assert!(
            issues.is_empty(),
            "no epoch lines anywhere: renamed consistent id must audit clean: {issues:?}"
        );
        n += 1;
        eprintln!("verify #table renamed-identity cases examined: N={n}");
        assert!(n >= 12, "expected at least 12 cases, got {n}");
    }

    /// Regression (issue #187): `ALTER TABLE ... DROP COLUMN`
    /// publishes the rebuilt generation WITHOUT rewriting either
    /// `.layout` copy, so root and generation-marker descriptors
    /// both still describe the pre-ALTER body while the live schema
    /// no longer has the dropped column. The engine loads that
    /// shape cleanly (`current_layout_desc` never recomputes
    /// `body_crc`), so verify-data must WARN, not report corruption.
    /// Breaking the pair (root-only damage, the seal/compress
    /// damage shape) must stay META.
    #[test]
    fn verify_data_dir_warns_stale_layout_pair_after_drop_column() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let mk = |name: &str, ty: ColumnType| ColumnDef {
            name: name.to_string(),
            ty,
            id: 0,
            default: None,
            typmod: -1,
        };
        let schema_with_px = vec![
            mk("ts", ColumnType::Timestamp),
            mk("sym", ColumnType::Symbol),
            mk("px", ColumnType::Float),
        ];
        let schema_after_drop = vec![
            mk("ts", ColumnType::Timestamp),
            mk("sym", ColumnType::Symbol),
        ];
        let part = root.join("2026.01.02").join("t");
        let gen = part.join("gen-000001");
        std::fs::create_dir_all(&gen).expect("mkdir gen");
        std::fs::write(part.join("CURRENT"), b"gen-000001\n").expect("current");
        {
            let mut dict = crate::symbol::SymbolDictionary::open(&root).expect("dict open");
            dict.intern("AAA").expect("intern AAA");
            dict.intern("BBB").expect("intern BBB");
            dict.flush().expect("flush");
        }
        // Live generation files (pre-DROP column set still on disk).
        std::fs::write(
            gen.join("ts"),
            [10i64, 20, 15]
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect::<Vec<_>>(),
        )
        .expect("ts");
        std::fs::write(
            gen.join("sym"),
            [0u32, 0, 1]
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect::<Vec<_>>(),
        )
        .expect("sym");
        std::fs::write(
            gen.join("px"),
            [1f64, 2f64, 3f64]
                .iter()
                .flat_map(|v| v.to_le_bytes())
                .collect::<Vec<_>>(),
        )
        .expect("px");
        let offsets = vec![0u64, 2, 3, 3];
        PartedIndex::new(offsets.clone(), 3, 2)
            .expect("parted")
            .save(&gen, "sym")
            .expect("save parted");
        // Descriptor pair written for the pre-DROP schema.
        let stored_body_crc = body_content_crc(&gen, &schema_with_px, 3).expect("body crc");
        let mut offset_bytes = Vec::new();
        for o in &offsets {
            offset_bytes.extend_from_slice(&o.to_le_bytes());
        }
        let desc = LayoutDesc {
            epoch: 1,
            body_rows: 3,
            parted_crc: crc32c_fast(&offset_bytes),
            body_crc: stored_body_crc,
            codec_crc: 0,
        };
        desc.write_atomic(&part).expect("root layout");
        desc.write_atomic(&gen).expect("marker layout");
        // DROP COLUMN lands: px file unlinked, schema version bumped.
        std::fs::remove_file(gen.join("px")).expect("drop px file");
        std::fs::write(
            part.join(".schema"),
            crate::types::format_schema_with_header(
                &schema_after_drop,
                crate::types::stable_table_id("t"),
                2,
            ),
        )
        .expect("schema after drop");

        let mut n = 0usize;
        let reports = verify_data_dir(&root).expect("verify");
        n += 1;
        assert_eq!(reports.len(), 1, "{reports:?}");
        let r = &reports[0].1;
        assert!(
            r.meta_issues.is_empty(),
            "stale descriptor pair must not be corruption: {:?}",
            r.meta_issues
        );
        assert!(
            r.meta_warns.iter().any(|w| w.contains(".layout body_crc=")),
            "expected a stale-pair WARN, got {:?}",
            r.meta_warns
        );
        assert!(r.is_clean(), "WARN must not dirty the report: {r:?}");

        // Root-only damage breaks the pair: META again.
        let mut damaged = desc;
        damaged.body_crc ^= 1;
        damaged.write_atomic(&part).expect("damaged root layout");
        let reports = verify_data_dir(&root).expect("verify damaged");
        n += 1;
        let r = &reports[0].1;
        assert!(
            r.meta_issues
                .iter()
                .any(|i| i.contains(".layout body_crc=")),
            "root-only body_crc damage must stay META: {:?}",
            r.meta_issues
        );
        assert!(
            r.meta_warns.is_empty(),
            "broken pair must not WARN: {:?}",
            r.meta_warns
        );
        assert!(!r.is_clean(), "damaged tree must not be clean");
        eprintln!("verify_data_dir stale-layout-pair cases examined: N={n}");
        assert!(n >= 2, "expected at least 2 cases, got {n}");
    }
}
