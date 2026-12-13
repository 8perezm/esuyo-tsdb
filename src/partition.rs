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

/// Best-effort removal of superseded generation directories and
/// leftover seal temp directories under a partition root. Called by
/// recovery only (no live mmaps are held then by contract); failures
/// are ignored — leftovers are harmless and retried next recovery.
pub fn cleanup_partition_generations(partition_root: &Path) {
    let live = resolve_storage_dir(partition_root);
    let live_name = live
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default()
        .to_string();
    let Ok(entries) = fs::read_dir(partition_root) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let is_seal_tmp = name.starts_with(".seal-");
        let is_old_gen = is_generation_name(name) && name != live_name;
        if is_seal_tmp || is_old_gen {
            let _ = fs::remove_dir_all(&path);
        }
    }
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
    Ok(dest)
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
    let mut report = RecoveryReport::empty(path.to_path_buf());
    if !path.is_dir() {
        return Ok(report);
    }
    let storage = resolve_storage_dir(path);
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
                let width = column.ty.width() as u64;
                let partial = (meta.len() % width) as usize;
                report.partial_bytes_dropped = report.partial_bytes_dropped.saturating_add(partial);
                row_counts.push((meta.len() / width) as usize);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                any_missing = true;
                row_counts.push(0);
            }
            Err(e) => return Err(Error::Io(e)),
        }
    }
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
    cleanup_partition_generations(path);
    let min_rows = row_counts.iter().copied().min().unwrap_or(0);
    report.row_count = min_rows;
    let mut rows_dropped_total: usize = 0;
    for &rows in row_counts.iter() {
        rows_dropped_total = rows_dropped_total.saturating_add(rows.saturating_sub(min_rows));
    }
    report.rows_dropped = rows_dropped_total;
    let implausible = rows_dropped_total > IMPLAUSIBLE_TORN_ROWS;
    if implausible {
        for (column, &rows) in schema.iter().zip(row_counts.iter()) {
            if rows > min_rows {
                let desired = (min_rows as u64).saturating_mul(column.ty.width() as u64);
                let q = quarantine_suffix(&storage.join(&column.name), desired)?;
                report.quarantined_files.push(q);
            }
        }
    }
    for column in schema.iter() {
        let file_path = storage.join(&column.name);
        if let Ok(meta) = fs::metadata(&file_path) {
            let desired = (min_rows as u64).saturating_mul(column.ty.width() as u64);
            if meta.len() != desired {
                let file = OpenOptions::new().write(true).open(&file_path)?;
                file.set_len(desired)?;
            }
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
        if let Some(def) = schema.iter().find(|c| c.ty == ColumnType::Timestamp) {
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
                    let _ = fs::remove_file(&attrs_path);
                } else {
                    let _ = attributes::write_attrs_atomic_cluster(
                        path,
                        &new_flags,
                        desired_cluster.as_deref(),
                    );
                }
            }
        } else if let Some(cluster) = &live_cluster {
            // No timestamp column: still restore a missing cluster line.
            if attributes::read_cluster(path).as_deref() != Some(cluster.as_str()) {
                let flags = attributes::read_attrs(path).unwrap_or_default();
                let _ = attributes::write_attrs_atomic_cluster(path, &flags, Some(cluster));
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
    mmaps: Arc<Vec<OnceLock<Option<Arc<Mmap>>>>>,
    opened: Mutex<Vec<String>>,
    attrs_cache: Arc<Mutex<Option<BTreeMap<String, bool>>>>,
    gidx_cache: Arc<Mutex<HashMap<String, Arc<GroupIndex>>>>,
    gidx_builds: Arc<AtomicUsize>,
    row_count_hint: Mutex<Option<usize>>,
    /// Loaded parted indexes by column (only `Some` entries cached;
    /// absence is rechecked cheaply via file existence at load time).
    parted_cache: Arc<Mutex<HashMap<String, Arc<PartedIndex>>>>,
    /// Cached cluster column from `.attrs` (double option: outer =
    /// resolved).
    cluster_cache: Arc<Mutex<Option<Option<String>>>>,
}

impl Partition {
    pub(crate) fn new(path: PathBuf, date: Date, table: String, schema: Vec<ColumnDef>) -> Self {
        let column_count = schema.len();
        let storage_dir = resolve_storage_dir(&path);
        Partition {
            path,
            storage_dir,
            date,
            table,
            schema,
            mmaps: Arc::new((0..column_count).map(|_| OnceLock::new()).collect()),
            opened: Mutex::new(Vec::new()),
            attrs_cache: Arc::new(Mutex::new(None)),
            gidx_cache: Arc::new(Mutex::new(HashMap::new())),
            gidx_builds: Arc::new(AtomicUsize::new(0)),
            row_count_hint: Mutex::new(None),
            parted_cache: Arc::new(Mutex::new(HashMap::new())),
            cluster_cache: Arc::new(Mutex::new(None)),
        }
    }

    /// Directory holding this partition's live column files (see
    /// [`resolve_storage_dir`]); equals [`Partition::path`] for
    /// legacy (generation 0) partitions.
    pub fn storage_dir(&self) -> &Path {
        &self.storage_dir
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
            opened: Mutex::new(Vec::new()),
            attrs_cache: Arc::clone(&self.attrs_cache),
            gidx_cache: Arc::clone(&self.gidx_cache),
            gidx_builds: Arc::clone(&self.gidx_builds),
            row_count_hint: Mutex::new(Some(row_count)),
            parted_cache: Arc::clone(&self.parted_cache),
            cluster_cache: Arc::clone(&self.cluster_cache),
        }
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
        crate::lock(&self.opened).clear();
        crate::lock(&self.gidx_cache).clear();
        crate::lock(&self.parted_cache).clear();
        *crate::lock(&self.cluster_cache) = None;
        *crate::lock(&self.attrs_cache) = None;
        *crate::lock(&self.row_count_hint) = None;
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
        OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(self.path.join(".closed"))?;
        self.storage_dir = resolve_storage_dir(&self.path);
        let column_count = self.schema.len();
        self.mmaps = Arc::new((0..column_count).map(|_| OnceLock::new()).collect());
        crate::lock(&self.opened).clear();
        crate::lock(&self.gidx_cache).clear();
        crate::lock(&self.parted_cache).clear();
        *crate::lock(&self.cluster_cache) = None;
        *crate::lock(&self.row_count_hint) = None;
        Ok(())
    }

    /// Designated timestamp column: the first `TIMESTAMP` schema column.
    pub fn designated_ts_column(&self) -> Option<&ColumnDef> {
        self.schema.iter().find(|c| c.ty == ColumnType::Timestamp)
    }

    /// Persisted `sorted` attribute for `column` (see module docs).
    ///
    /// Reads `.attrs` when present; otherwise computes the flag by
    /// scanning the column once and caches it in this handle (persisted
    /// on [`Partition::close`]). Errors when `column` is missing or not
    /// a timestamp column (in the compute path).
    pub fn sorted_attr(&self, column: &str) -> Result<bool> {
        {
            let cache = crate::lock(&self.attrs_cache);
            if let Some(flags) = cache.as_ref() {
                if let Some(&v) = flags.get(column) {
                    return Ok(v);
                }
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
                let built = GroupIndex::build(slice);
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
        if let Some(hint) = *crate::lock(&self.row_count_hint) {
            return Ok(hint);
        }
        self.metadata_row_count()
    }

    /// Row count from current column-file lengths, ignoring any pinned
    /// snapshot hint (cache validation).
    pub(crate) fn live_row_count(&self) -> Result<usize> {
        self.metadata_row_count()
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
        let mut min_rows: Option<usize> = None;
        for column in &self.schema {
            let width = column.ty.width() as u64;
            let count = match fs::metadata(self.storage_dir.join(&column.name)) {
                Ok(metadata) => metadata.len().checked_div(width).map_or(0, |n| n as usize),
                Err(_) => 0,
            };
            min_rows = Some(min_rows.map_or(count, |m: usize| m.min(count)));
        }
        min_rows.unwrap_or(0)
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
                    let width = column.ty.width() as u64;
                    if !metadata.len().is_multiple_of(width) {
                        return Err(Error::CorruptColumnFile(format!(
                            "{}: length {} is not a multiple of width {width}",
                            path.display(),
                            metadata.len()
                        )));
                    }
                    (metadata.len() / width) as usize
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
        self.schema.iter().any(|column| {
            fs::metadata(self.storage_dir.join(&column.name)).is_ok_and(|meta| meta.len() > 0)
        })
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
    fn mmap_for_index(&self, idx: usize) -> Result<Option<Arc<Mmap>>> {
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
        let initialized: Option<Arc<Mmap>> = match fs::metadata(&path) {
            Ok(metadata) => {
                let len = metadata.len();
                if len == 0 {
                    None
                } else {
                    let width = column.ty.width() as u64;
                    if !len.is_multiple_of(width) {
                        return Err(Error::CorruptColumnFile(format!(
                            "{}: length {len} is not a multiple of width {width}",
                            path.display()
                        )));
                    }
                    let file = File::open(&path)?;
                    // SAFETY: the file was just opened read-only and its length
                    // checked non-zero and width-aligned above. (A concurrent
                    // truncating writer could still invalidate the mapping;
                    // partitions are immutable once written — see crate docs.)
                    let mmap =
                        unsafe { Mmap::map(&file) }.map_err(|e| Error::Mmap(e.to_string()))?;
                    Some(Arc::new(mmap))
                }
            }
            // Missing file: an empty column only for a never-written
            // (all-missing/all-empty) partition. Beside nonempty
            // columns it is corruption (same invariant as recovery)
            // and must surface here rather than read as empty.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                if self.partition_has_nonempty_column() {
                    return Err(Error::CorruptColumnFile(format!(
                        "column file {} is missing beside nonempty columns \
                         in partition {}",
                        path.display(),
                        self.path.display()
                    )));
                }
                None
            }
            Err(e) => return Err(Error::Io(e)),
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
    /// `T` must be one of the engine's plain-old-data column types (`u8`, `u32`,
    /// `i64`, `f64`). Mmap bases are page-aligned, far stricter than the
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

    fn typed_slice<'a, T>(&'a self, idx: usize) -> Result<&'a [T]> {
        match self.mmap_for_index(idx)? {
            None => Ok(&[]),
            Some(mmap) => {
                let column_name = match self.schema.get(idx) {
                    Some(column) => column.name.as_str(),
                    None => return Err(Error::UnknownColumn(format!("#{idx}"))),
                };
                let bytes: &[u8] = &mmap;
                // SAFETY: the `Arc<Mmap>` is cached inside `self` and is only
                // dropped by `close(&mut self)`, which cannot run while a
                // `&'a self` borrow (and thus this slice) is outstanding. The
                // returned slice therefore stays valid for `'a` even though the
                // local `Arc` clone is dropped at the end of this function.
                let slice: &[T] = unsafe { Self::cast_slice(bytes, column_name)? };
                Ok(unsafe { std::mem::transmute::<&[T], &'a [T]>(slice) })
            }
        }
    }

    /// Bool column (`&[u8]`, each value 0 or 1) borrowed from the mmap.
    pub fn bool_column(&self, name: &str) -> Result<&[u8]> {
        let idx = self.typed_index(name, ColumnType::Bool)?;
        self.typed_slice(idx)
    }

    /// Long column borrowed from the mmap. [`crate::LONG_NULL`] marks nulls.
    pub fn long_column(&self, name: &str) -> Result<&[i64]> {
        let idx = self.typed_index(name, ColumnType::Long)?;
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

    /// Any column as a [`ColumnSlice`], dispatching on the schema type.
    pub fn column(&self, name: &str) -> Result<ColumnSlice<'_>> {
        let idx = self.column_index(name)?;
        let ty = match self.schema.get(idx) {
            Some(column) => column.ty,
            None => return Err(Error::UnknownColumn(name.to_string())),
        };
        Ok(match ty {
            ColumnType::Bool => ColumnSlice::Bool(self.bool_column(name)?),
            ColumnType::Long => ColumnSlice::Long(self.long_column(name)?),
            ColumnType::Float => ColumnSlice::Float(self.float_column(name)?),
            ColumnType::Symbol => ColumnSlice::Symbol(self.symbol_column(name)?),
            ColumnType::Timestamp => ColumnSlice::Timestamp(self.timestamp_column(name)?),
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

    fn schema() -> Vec<ColumnDef> {
        vec![
            ColumnDef {
                name: "ts".to_string(),
                ty: ColumnType::Timestamp,
            },
            ColumnDef {
                name: "sym".to_string(),
                ty: ColumnType::Symbol,
            },
            ColumnDef {
                name: "px".to_string(),
                ty: ColumnType::Float,
            },
        ]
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
}
