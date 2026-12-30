use super::*;

/// Rows encoded by a variable numeric offsets file: it holds
/// `rows + 1` little-endian `u64` entries (design §5.4). Torn tails
/// (`len % 8 != 0`) are reported separately so recovery can drop them.
pub(super) fn var_rows_and_partial(meta_len: u64) -> (usize, usize) {
    let partial = (meta_len % 8) as usize;
    let rows = (meta_len / 8).saturating_sub(1) as usize;
    (rows, partial)
}

/// Rows and dropped tail bytes for one column file at recovery time,
/// dispatching the variable numeric tier to its offset-pair format.
pub(super) fn column_rows_and_partial(column: &ColumnDef, meta_len: u64) -> (usize, usize) {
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
pub(super) type MappingKey = (u64, u64);

/// A column mapping that owns its registry pin (#470).
///
/// The pin is registered by [`pin_mapping`] before this value is
/// stored or read, and removed by `Drop` when the last
/// `Arc<PinnedMmap>` clone drops. Fields are private so no caller
/// can wrap a registered length in a fresh mapping (or vice versa).
pub(super) struct PinnedMmap {
    pub(super) map: Mmap,
    pub(super) key: MappingKey,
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
pub(super) fn mapping_key(meta: &fs::Metadata) -> MappingKey {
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
pub(super) fn pin_mapping(map: Mmap, key: MappingKey) -> Option<PinnedMmap> {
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
pub(super) fn mapping_pinned_beyond(key: MappingKey, desired: u64) -> bool {
    let reg = crate::lock(mapping_registry());
    reg.pins
        .get(&key)
        .and_then(|lens| lens.keys().next_back())
        .is_some_and(|&max| max > desired)
}

#[cfg(not(unix))]
pub(super) fn mapping_pinned_beyond(_key: MappingKey, _desired: u64) -> bool {
    false
}

/// Total live pin count for `key` (0 when the inode has no entry).
/// Test-only: production paths never need to inspect exact counts.
#[cfg(test)]
pub(super) fn mapping_pin_count(key: MappingKey) -> usize {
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
pub(super) fn try_begin_in_place_cut(key: MappingKey, desired: u64) -> bool {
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
pub(super) fn try_begin_in_place_cut(_key: MappingKey, _desired: u64) -> bool {
    false
}

#[cfg(unix)]
pub(super) fn end_in_place_cut(key: MappingKey) {
    crate::lock(mapping_registry()).cutting.remove(&key);
}

#[cfg(not(unix))]
pub(super) fn end_in_place_cut(_key: MappingKey) {}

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
pub(super) fn column_desired_len(column: &ColumnDef, rows: usize) -> u64 {
    if column.is_var_blob_storage() {
        (rows as u64 + 1).saturating_mul(8)
    } else {
        (rows as u64).saturating_mul(column.width() as u64)
    }
}

/// Byte length of a column's segment file for `rows` values (the
/// offsets file plus its companion blob for the variable tier).
pub(super) fn column_segment_len(column: &ColumnDef, rows: u64) -> u64 {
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
pub(super) fn apply_var_effective_rows(
    storage: &Path,
    schema: &[ColumnDef],
    row_counts: &mut [usize],
    // Column file names (encoded stems) carrying a pending
    // var-merge publish marker whose new blob length matches the
    // live blob (#543): their offsets are the OLD layout by design
    // (the blob rename landed, the offsets rename did not), so the
    // honest-prefix cap must not shrink them — the segment redo
    // finishes the pair from the preserved blob.
    pending_publish_cols: &std::collections::HashSet<String>,
) {
    let Some(&min_rows) = row_counts.iter().min() else {
        return;
    };
    let all_equal = row_counts.iter().all(|&r| r == min_rows);
    if all_equal {
        let healthy = schema.iter().filter(|c| c.is_var_blob_storage()).all(|c| {
            let offsets_path = storage.join(crate::types::column_file_name(&c.name));
            let blob_path =
                crate::types::var_blob_path(&offsets_path);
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
        if pending_publish_cols.contains(crate::types::column_file_name(&column.name).as_str()) {
            continue;
        }
        let offsets_path = storage.join(crate::types::column_file_name(&column.name));
        if !offsets_path.exists() {
            continue;
        }
        let blob_path = crate::types::var_blob_path(&offsets_path);
        let effective = var_effective_rows(&offsets_path, &blob_path);
        row_counts[i] = row_counts[i].min(effective);
    }
}

/// Streaming `is_sorted` over a little-endian i64 file (constant
/// memory, unlike reading the whole column). Returns `None` on any
/// I/O error. Assumes whole elements only (recovery truncates
/// partial tails before calling).
pub(super) fn is_sorted_i64_file(path: &Path) -> Option<bool> {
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
