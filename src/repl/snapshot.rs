//! Snapshot creation, transfer bookkeeping and installation.
//!
//! A snapshot is a point-in-time copy of the data files (everything under
//! the root except `wal/`, `.repl_state` and stray temp dirs) plus a
//! manifest of `(path, len, crc32c)` entries at a given applied seq.
//! Installation swaps directories on the same engine (Windows-safe:
//! writers/mmaps/WAL are closed first, renames are retried, and the old
//! root is deleted only after a successful reopen — or kept aside as
//! `<root>.diverged-<ts>` when local divergent data must be preserved).

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use super::log::{crc32c, Wal};
use super::state::ReplState;
use crate::error::{Error, Result};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotEntry {
    pub path: String, // relative, '/'-separated
    pub len: u64,
    pub crc: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotManifest {
    pub seq: u64,
    pub term: u64,
    pub entries: Vec<SnapshotEntry>,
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

fn is_skipped_rel(rel: &Path) -> bool {
    let Some(first) = rel.components().next() else {
        return true;
    };
    let first_s = first.as_os_str().to_string_lossy();
    if first_s == "wal"
        || first_s == ".repl_state"
        || first_s == ".repl_state.tmp"
        || first_s == ".snapshots"
        || first_s == ".lock"
        || first_s == "snapshot.manifest"
    {
        return true;
    }
    // Skip temp/diverged siblings that somehow nest inside root.
    let name = rel.as_os_str().to_string_lossy();
    if name.contains(".incoming-") || name.contains(".old-") || name.contains(".diverged-") {
        return true;
    }
    // Skip transaction staging: segment files / copy-tmp generations
    // / seal temp dirs inside a partition, and standalone COPY
    // journals under `.tx`. These belong to still-open (or crashed)
    // transactions; the follower re-derives them by replaying the
    // log from the durable seq, and copying them could resurrect
    // uncommitted payloads.
    rel.components().any(|c| {
        let s = c.as_os_str().to_string_lossy();
        s == ".tx"
            || s.starts_with(".seg-")
            || s.starts_with(".copy-tmp-")
            || s.starts_with(".seal-")
    })
}

fn walk_files(root: &Path) -> Result<Vec<PathBuf>> {
    let mut out = Vec::new();
    fn visit(dir: &Path, out: &mut Vec<PathBuf>) -> Result<()> {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.is_dir() {
                visit(&path, out)?;
            } else if path.is_file() {
                out.push(path);
            }
        }
        Ok(())
    }
    if root.is_dir() {
        visit(root, &mut out)?;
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
/// its manifest. The repl write lock is held for the copy so the seq in
/// the manifest matches the files exactly.
pub fn create_snapshot(
    engine: &crate::Engine,
    state: &ReplState,
    dest_dir: &Path,
) -> Result<SnapshotManifest> {
    let root = engine
        .root()
        .ok_or_else(|| Error::Repl("snapshots require an on-disk engine".into()))?
        .to_path_buf();
    let _wlock = engine.repl_write_lock().lock();
    let _gate = state.snapshot_gate_write();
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
    {
        let catalog = match engine.catalog().read() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        };
        for handle in catalog.values() {
            handle.flush_disk()?;
            if handle.is_in_memory() {
                continue;
            }
            for date in handle.list_dates()? {
                let visible = handle.row_count_for_date(date)? as u64;
                let part_root = root.join(date.to_string()).join(handle.name());
                let storage = crate::partition::resolve_storage_dir(&part_root);
                let Ok(storage_rel) = storage.strip_prefix(&root) else {
                    continue;
                };
                let storage_rel_s = storage_rel
                    .components()
                    .map(|c| c.as_os_str().to_string_lossy().into_owned())
                    .collect::<Vec<_>>()
                    .join("/");
                for def in handle.schema() {
                    trunc_limits.insert(
                        format!("{storage_rel_s}/{}", def.name),
                        visible * def.require_fixed_width()? as u64,
                    );
                }
            }
        }
    }
    if let Some(wal) = state.wal() {
        wal.sync()?;
    }
    if dest_dir.exists() {
        fs::remove_dir_all(dest_dir)?;
    }
    fs::create_dir_all(dest_dir)?;
    let files = walk_files(&root)?;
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
            if let Ok(Some(ptr)) =
                crate::partition::DeletedPointer::read_from(f.parent().unwrap_or(&root))
            {
                if ptr.bitmap_len > 0 {
                    referenced_bitmaps.insert(
                        f.with_file_name(crate::partition::deleted_bitmap_file_name(ptr.txid)),
                    );
                }
            }
        }
    }
    let mut entries = Vec::new();
    for file in files {
        let rel = file.strip_prefix(&root).unwrap_or(&file).to_path_buf();
        if is_skipped_rel(&rel) {
            continue;
        }
        let fname = file
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        if fname.ends_with(".bm.tmp") || fname == ".deleted.tmp" {
            continue;
        }
        if fname.starts_with(".del-")
            && fname.ends_with(".bm")
            && !referenced_bitmaps.contains(&file)
        {
            continue;
        }
        let rel_s = rel_string(&root, &file);
        let mut bytes = fs::read(&file)?;
        if let Some(limit) = trunc_limits.get(&rel_s) {
            bytes.truncate((*limit).min(bytes.len() as u64) as usize);
        }
        let crc = crc32c(&bytes);
        let dest = dest_dir.join(&rel);
        if let Some(parent) = dest.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(&dest, &bytes)?;
        entries.push(SnapshotEntry {
            path: rel_s,
            len: bytes.len() as u64,
            crc,
        });
    }
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    let manifest = SnapshotManifest { seq, term, entries };
    write_manifest_file(dest_dir, &manifest)?;
    Ok(manifest)
}

pub fn write_manifest_file(dir: &Path, manifest: &SnapshotManifest) -> Result<()> {
    let mut body = format!("seq={}\nterm={}\n", manifest.seq, manifest.term);
    for e in &manifest.entries {
        body.push_str(&format!("file {:08x} {} {}\n", e.crc, e.len, e.path));
    }
    fs::create_dir_all(dir)?;
    fs::write(dir.join("snapshot.manifest"), body)?;
    Ok(())
}

pub fn read_manifest_file(dir: &Path) -> Result<SnapshotManifest> {
    let text = fs::read_to_string(dir.join("snapshot.manifest"))?;
    parse_manifest(&text)
}

pub fn parse_manifest(text: &str) -> Result<SnapshotManifest> {
    let mut seq = 0u64;
    let mut term = 0u64;
    let mut entries = Vec::new();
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
        }
    }
    Ok(SnapshotManifest { seq, term, entries })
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
            return Err(Error::Io(std::io::Error::other(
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
        let bytes = fs::read(&path).map_err(|err| {
            Error::CorruptLog(format!(
                "snapshot file {} missing/unreadable: {err}",
                e.path
            ))
        })?;
        if bytes.len() as u64 != e.len {
            return Err(Error::CorruptLog(format!(
                "snapshot file {} length {} != manifest {}",
                e.path,
                bytes.len(),
                e.len
            )));
        }
        if crc32c(&bytes) != e.crc {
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
    // Journal the incoming tree's directory entries before the
    // swap (F-03 secondary): receiver files are fsynced
    // individually, but their sub-directories were not.
    sync_incoming_dirs(incoming_dir)?;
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
    let suffix = if preserve_diverged {
        format!(".diverged-{}", ts_suffix())
    } else {
        format!(".old-{}", ts_suffix())
    };
    let aside = sibling_with_suffix(&root, &suffix);
    let root_existed = root.exists();
    if root_existed {
        if let Err(e) = rename_with_retry(&root, &aside) {
            reopen_engine(engine, state);
            return Err(e);
        }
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
    // Reopen the WAL reset to the snapshot base and rediscover tables.
    // applied_seq is advanced only after the catalog is whole again, so
    // waiters never observe the snapshot seq against an empty catalog.
    let reopened = (|| -> Result<()> {
        state.set_term(manifest.term)?;
        let wal = Wal::open(state.wal_dir(), state.config().wal_config())?;
        wal.reset_to(manifest.seq)?;
        state.attach_wal(wal);
        engine.reopen_after_snapshot_swap()
    })();
    if let Err(e) = reopened {
        // Roll the roots back (the snapshot copy moves aside and is
        // removed; the caller can re-download) and reopen on the old
        // tree. `applied_seq` was not advanced yet, so replay state
        // stays consistent with the restored root.
        if root_existed && aside.exists() {
            let rejected = sibling_with_suffix(&root, &format!(".rejected-{}", ts_suffix()));
            if rename_with_retry(&root, &rejected).is_ok() {
                let _ = sync_parent_of(&rejected);
                let _ = rename_with_retry(&aside, &root);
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
    state.set_applied_persisted(manifest.seq)?;
    // Success: remove the old root unless preserving divergence.
    if root_existed && !preserve_diverged {
        let _ = fs::remove_dir_all(&aside);
        // Journal the deletion so the old tree cannot resurrect as
        // a stale sibling next to the live root.
        let _ = sync_parent_of(&aside);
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
            entries: vec![SnapshotEntry {
                path: "../outside.txt".to_string(),
                len: outside_bytes.len() as u64,
                crc: crc32c(outside_bytes),
            }],
        };
        assert!(verify_dir_against_manifest(&inside, &manifest).is_err());
        std::fs::write(inside.join("a.txt"), outside_bytes).expect("write inside");
        let ok = SnapshotManifest {
            seq: 1,
            term: 1,
            entries: vec![SnapshotEntry {
                path: "a.txt".to_string(),
                len: outside_bytes.len() as u64,
                crc: crc32c(outside_bytes),
            }],
        };
        verify_dir_against_manifest(&inside, &ok).expect("valid manifest verifies");
    }
}
