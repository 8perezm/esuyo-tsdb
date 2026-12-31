use super::*;

/// File stamp captured at pair validation for the cached-pair
/// currency check (#285): `(dev, ino, len, mtime, ctime)` per file.
/// Length alone misses a same-length in-place rewrite of the mapped
/// files (an external writer, a redo/append rewrite, or any other
/// `write()`-based edit bumps mtime on the same inode); the stamp
/// separates those from an untouched pair at zero hot-path cost
/// (the two stats already happen per cached-pair hit). `ctime`
/// (round 2) additionally separates rewrites that restore mtime
/// afterwards — `cp -p`, `rsync --inplace -a`, `utimensat` — because
/// the kernel stamps ctime on the write and again on the utime
/// call, and no user-space call can set ctime back. A rewrite that
/// preserves both (media bit-rot, direct block writes) is still
/// only caught at cold open / `verify-data` / checksummed
/// generations, exactly as before — see
/// [`Partition::var_pair_stamp_state`]. Zero on non-Unix except
/// `len` (v1 is Linux-only; the length gate still applies there).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct VarPairFileStamp {
    dev: u64,
    ino: u64,
    len: u64,
    mtime_sec: i64,
    mtime_nsec: u32,
    ctime_sec: i64,
    ctime_nsec: u32,
}

fn var_pair_file_stamp(meta: &fs::Metadata) -> VarPairFileStamp {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        VarPairFileStamp {
            dev: meta.dev(),
            ino: meta.ino(),
            len: meta.len(),
            mtime_sec: meta.mtime(),
            mtime_nsec: meta.mtime_nsec() as u32,
            ctime_sec: meta.ctime(),
            ctime_nsec: meta.ctime_nsec() as u32,
        }
    }
    #[cfg(not(unix))]
    {
        VarPairFileStamp {
            len: meta.len(),
            ..VarPairFileStamp::default()
        }
    }
}

/// Mutable cached-pair stamps (round 2): after a same-inode stamp
/// move passes revalidation once, the stamps are refreshed to the
/// probed values so a benign move (hard-link creation, append
/// growth on a direct handle, chmod) does not re-walk the pair on
/// every later read. `dense_dirty` latches once any in-place
/// rewrite has been accepted: dense ids built from pre-rewrite
/// bytes must stay degraded for this pair from then on.
#[derive(Debug)]
pub(super) struct VarPairStamps {
    offsets: VarPairFileStamp,
    blob: VarPairFileStamp,
    dense_dirty: bool,
}

/// Currency verdict for a cached mmap pair (see
/// [`Partition::var_pair_stamp_state`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum VarPairStampState {
    /// Stamps unchanged since validation: serve the pair (and its
    /// dense cache) as-is.
    Current,
    /// Same inodes, stamps moved: mapped bytes were rewritten in
    /// place — revalidate the cached content before serving (#285).
    ChangedInPlace,
    /// Generation/inode changed (or a file vanished): keep the old
    /// self-consistent snapshot, dense cache degraded (round 3).
    ChangedOther,
}

/// Cached mmap pair for one variable numeric column: `(offsets, blob)`.
/// The blob is `None` for an empty (all-NULL / zero-row) blob, which
/// cannot be memory-mapped. `dense` is the round-3 dense-id cache
/// (text columns only, `None` past the distinct cap): built during
/// the validation walk in `var_pair_for_index` and keyed by this
/// handle's generation (`storage_dir`) plus the file stamps
/// captured at validation (`offsets_stamp`/`blob_stamp` below;
/// lengths ride along inside the stamps).
#[derive(Debug, Clone)]
pub(super) struct VarPairMmap {
    pub(super) offsets: Arc<PinnedMmap>,
    pub(super) blob: Option<Arc<PinnedMmap>>,
    dense: Option<Arc<crate::types::TextVarDenseOwned>>,
    /// Generation directory the pair was validated against.
    storage_dir: PathBuf,
    /// File stamps + dense-dirty latch, shared across clones so a
    /// successful revalidation refreshes the currency verdict for
    /// every handle sharing this pair (round 2).
    stamps: Arc<Mutex<VarPairStamps>>,
}

/// Per-schema-index decoded column cells for encoded columns
/// (`None` cell = raw column). `Vec<u128>` storage guarantees the
/// alignment the typed-slice casts rely on.
pub(super) type DecodedCells = Vec<OnceLock<Option<Arc<Vec<u128>>>>>;

/// Read view over one partition directory, with lazy per-column mmap caching.
#[derive(Debug)]
pub struct Partition {
    pub(super) path: PathBuf,
    /// Live column-file directory (`CURRENT` generation or the root
    /// itself for legacy generation 0). Resolved at open; snapshot
    /// clones keep pointing at the generation they opened, so a
    /// concurrent seal flip never changes an in-flight snapshot.
    storage_dir: PathBuf,
    pub(super) date: Date,
    pub(super) table: String,
    pub(super) schema: Vec<ColumnDef>,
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
    pub(super) deleted_state: Option<Arc<DeletedState>>,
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
    pub(super) updated_cache: Mutex<UpdatedFixedCache>,
    /// Materialised patched variable-numeric `(offsets, blob)` pairs,
    /// keyed by `(update txid, patch ordinal, offsets entry count)`.
    /// Per-snapshot for the same memory-bound reason as `updated_cache`.
    pub(super) updated_var_cache: Mutex<UpdatedVarCache>,
    /// Compression plan for the generation this handle opened
    /// (shared with snapshot clones, like the mmap cells; `None` plan
    /// on a raw generation = today's path exactly).
    pub(super) compression: Arc<CompressionState>,
    /// Decoded column images per schema index (encoded columns only),
    /// shared with snapshot clones so a pinned snapshot keeps its
    /// decoded bytes after a later re-compression flip.
    pub(super) decoded: Arc<DecodedCells>,
    /// Pinned `.cz` container mmaps per schema index (encoded columns
    /// only), shared with snapshot clones. Pinning maps the container
    /// (no bytes are read or decoded — page faults stay lazy, exactly
    /// like a raw column mmap) so a snapshot taken under the table lock
    /// survives a later SEAL deleting the superseded generation, while
    /// the expensive decode still happens only when a statement
    /// actually touches the column (`decoded_for_index`).
    pub(super) cz_mmaps: Arc<Vec<OnceLock<Option<Arc<Mmap>>>>>,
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
    /// Certified sidecar `(stem, len, crc)` entries captured at
    /// construction from the same memoized verification pass as
    /// `checksum_error` (issue #560 round 5). Empty for compressed
    /// generations and uncertified partitions. The derived-index
    /// gates compare stored source CRCs against these in O(1);
    /// entries stay valid under appends (certified prefixes are
    /// never rewritten in place by engine paths).
    certified_crcs: Vec<(crate::types::FileStem, u64, u32)>,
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
        let certified_crcs = if compression.plan.is_none() {
            partition_certified_crcs(&storage_dir, &schema)
        } else {
            Vec::new()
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
            certified_crcs,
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
    ///
    /// Issue #560 (the `.gidx` class, on `.parted`): the persisted
    /// index is verified against the live column slice before it may
    /// decide slices — every body row must carry the symbol of the
    /// slice it falls in. A damaged `.parted`, one whose body
    /// exceeds the live row count, or a foreign-generation file with
    /// shifted boundaries is *ignored* (`Ok(None)`, scan fallback) or,
    /// when the body prefix is genuinely clustered-ordered,
    /// *rebuilt* from the slice — never served as-is and never a
    /// refusal to read a healthy partition. (Offline `verify-data`
    /// still flags these files; sealed-manifest boot checks still
    /// refuse a certified generation whose `.parted` disagrees with
    /// its manifest pin.)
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
        // A structurally damaged `.parted` is ignored (scan fallback),
        // not an error: the column data is healthy and the index is
        // derived state (issue #560).
        let loaded = match PartedIndex::load(&self.storage_dir, column) {
            Ok(loaded) => loaded,
            Err(_) => return Ok(None),
        };
        let Some(pi) = loaded else {
            return Ok(None);
        };
        if pi.body_rows() > self.metadata_row_count()? {
            return Ok(None);
        }
        // Fast path (issue #560 round 5): a file whose stored
        // source-column CRC (over the first `body_rows * 4` bytes)
        // equals the certified/expected CRC AND whose content hash
        // matches its offsets payload is served without reading
        // the column slice when the CRC is certified. Otherwise
        // verify against the live slice before serving: an index
        // that cannot be read back (no such symbol column,
        // undecodable column) cannot be verified, so it is ignored
        // rather than trusted; the scan fallback surfaces any real
        // column error itself. A mismatching-but-clustered body is
        // rebuilt from the slice; a mismatching unclustered body
        // is ignored. A slice-valid file without a usable CRC
        // stamp on a closed partition is re-saved with the live
        // CRC so later loads take the fast path.
        let body_rows = pi.body_rows();
        let certified = self.certified_crc(column, body_rows * 4);
        let pi = if certified.is_some_and(|crc| pi.stamp_valid_for_crc(crc)) {
            pi
        } else {
            let Ok(slice) = self.symbol_column(column) else {
                return Ok(None);
            };
            if pi.matches_slice(slice) {
                let mut pi = pi;
                let crc = certified.unwrap_or_else(|| {
                    attributes::symbol_slice_crc(&slice[..body_rows.min(slice.len())])
                });
                pi.set_source_crc(crc);
                if self.is_closed() {
                    let _ = pi.save(&self.storage_dir, column);
                }
                pi
            } else {
                match PartedIndex::derive_from_slice(slice, pi.body_rows()) {
                    Some(rebuilt) => rebuilt,
                    None => return Ok(None),
                }
            }
        };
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
            certified_crcs: self.certified_crcs.clone(),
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
            // permutation walk happens here, at first use (once per
            // cached index), not at open/recovery.
            //
            // Fast path (issue #560 round 5): a file whose stored
            // source-column CRC equals the expected CRC for THIS
            // column's live bytes (certified sidecar entry when
            // its recorded length covers exactly `rows * 4` bytes,
            // else CRC32C over the slice in hand) AND whose
            // header/offsets content hash matches is served after
            // main's existing permutation walk — no slice
            // validation, no per-position hashing (measured over
            // the +2% budget at 20M rows in round 2). A foreign
            // `.gidx` built from different row→symbol assignment
            // carries a different source CRC and never reaches it,
            // whatever directory or dictionary it came from.
            //
            // Anything else (pre-round-5 stamp, CRC mismatch,
            // hash mismatch) rebuilds (and re-persists) below:
            // `build` stamps the fresh CRC, so one rebuild heals
            // the file for later cold loads.
            GroupIndex::load(&self.storage_dir, column, rows).and_then(|gi| {
                let expected = self.expected_symbol_crc(column, rows)?;
                if gi.source_crc_matches(expected)
                    && gi.validate_positions_with_hash(gi.content_hash())
                {
                    Some(gi)
                } else {
                    None
                }
            })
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

    /// Certified sidecar CRC for `column`'s file when a verified
    /// entry covers exactly `len` bytes (issue #560 round 5).
    pub(crate) fn certified_crc(&self, column: &str, len: usize) -> Option<u32> {
        let stem = crate::types::column_file_name(column);
        self.certified_crc_for_stem(&stem, len as u64)
    }

    /// Certified sidecar CRC for an exact file stem (e.g. a
    /// variable column's `~var` blob) covering exactly `len`
    /// bytes — the stem-keyed form of [`Self::certified_crc`].
    pub(crate) fn certified_crc_for_stem(
        &self,
        stem: &crate::types::FileStem,
        len: u64,
    ) -> Option<u32> {
        self.certified_crcs
            .iter()
            .find(|(name, recorded_len, _)| name == stem && *recorded_len == len)
            .map(|(_, _, crc)| *crc)
    }

    /// Expected source-column CRC for a `.gidx` over `rows` rows
    /// of `column` (issue #560 round 5): the certified sidecar
    /// CRC when it covers exactly `rows * 4` bytes, else CRC32C
    /// over the live slice (the fallback for uncertified / legacy
    /// / compressed generations). `None` when the slice cannot
    /// be read at exactly `rows` — the caller then rebuilds from
    /// the slice below, which surfaces the real error.
    fn expected_symbol_crc(&self, column: &str, rows: usize) -> Option<u32> {
        if let Some(crc) = self.certified_crc(column, rows * 4) {
            return Some(crc);
        }
        let slice = self.symbol_column(column).ok()?;
        let slice = slice.get(..rows)?;
        Some(attributes::symbol_slice_crc(slice))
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
            let storage = resolve_storage_dir(&self.path);
            return self.metadata_row_count_once(&storage).map(|(n, _)| n);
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
            let path = self
                .storage_dir
                .join(crate::types::column_file_name(&column.name));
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
            let count = match fs::metadata(
                self.storage_dir
                    .join(crate::types::column_file_name(&column.name)),
            ) {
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
        //
        // Generation fence (mg70, #382 follow-up 10; cost-shaped in
        // review 16 / #558): a background publish (seal/vacuum/
        // compress) flips `CURRENT` and deletes the superseded
        // generation's files. A probe of the superseded generation
        // after the deletion observes files missing — by length
        // alone indistinguishable from a never-written partition
        // (0), but wrong: positional apply then fail-stops a valid
        // replay with a spurious `start_row ahead of current
        // rows=0` LogGap.
        //
        // The uncontended path therefore probes the handle's opened
        // generation first — exactly main's cost, no `CURRENT` read
        // — and fences only on the two outcomes a mid-probe publish
        // can corrupt: a *missing* column file (unlink is atomic per
        // file, so a publish can make a file missing, or stale-length
        // disagree with its siblings, but never a shorter length
        // that still agrees with them) or a length *mismatch*
        // (`CorruptColumnFile`, the torn-flush shape). Present-and-
        // agreeing means the probed generation's files were intact
        // for the whole stat pass: publishers carry rows forward
        // (seal/compress preserve the count, vacuum only removes
        // tombstoned rows), so that count is exact for the probed
        // generation and comprehensive for its successor — main's
        // semantics, unchanged. On missing/mismatch we re-resolve
        // `CURRENT` once: stable generation means the outcome is
        // genuine (never-written partition, or a torn flush on the
        // live generation — retried exactly as main did); moved
        // generation means recount on the live one.
        //
        // Retries back off (100µs doubling to 4ms) instead of
        // spinning. A persistent mismatch on a *stable* generation
        // still errors at the 500ms deadline (real corruption, main
        // semantics); generation churn alone never errors and has
        // no wall-clock cap: a healthy busy partition keeps probing
        // the live generation until a probe lands clean (real
        // publishes cannot flip+delete continuously — each builds a
        // complete generation first, so a live-generation probe is
        // clean within a few backoff rounds). Returning a count
        // from the last *suspicious* probe at some deadline would
        // reintroduce exactly the wrong-0 this fence exists to
        // prevent, so no such fallback exists.
        let start = std::time::Instant::now();
        let mismatch_deadline = start + std::time::Duration::from_millis(500);
        // `None` until a fence moves us: the uncontended first probe
        // borrows the opened generation directly (no allocation, no
        // `CURRENT` read — main's exact cost shape).
        let mut moved_dir: Option<PathBuf> = None;
        let mut delay = std::time::Duration::from_micros(100);
        loop {
            let dir: &Path = moved_dir.as_deref().unwrap_or(&self.storage_dir);
            match self.metadata_row_count_once(dir) {
                Ok((n, any_missing)) => {
                    if !any_missing {
                        return Ok(n);
                    }
                    let live = resolve_storage_dir(&self.path);
                    if live.as_path() == dir {
                        return Ok(n);
                    }
                    moved_dir = Some(live);
                    std::thread::sleep(delay);
                    delay = (delay * 2).min(std::time::Duration::from_millis(4));
                }
                Err(e @ Error::CorruptColumnFile(_)) => {
                    let live = resolve_storage_dir(&self.path);
                    let moved = live.as_path() != dir;
                    if moved {
                        moved_dir = Some(live);
                    }
                    if !moved && std::time::Instant::now() >= mismatch_deadline {
                        return Err(e);
                    }
                    std::thread::sleep(delay);
                    delay = (delay * 2).min(std::time::Duration::from_millis(4));
                }
                Err(e) => return Err(e),
            }
        }
    }

    /// One stat pass over `storage` (the caller carries the resolved
    /// generation through; see `metadata_row_count`). Returns the
    /// count plus whether any column file was missing — missing is
    /// the publish-corruption signal the caller fences on. When
    /// `storage` is the generation this handle opened against,
    /// reuse its loaded compression state; otherwise load that
    /// generation's state fresh.
    fn metadata_row_count_once(&self, storage: &Path) -> Result<(usize, bool)> {
        let loaded;
        let compression: &CompressionState = if storage == self.storage_dir {
            &self.compression
        } else {
            loaded = CompressionState::load(storage, &self.schema);
            &loaded
        };
        if let Some(e) = compression.error() {
            return Err(e);
        }
        if let Some(plan) = &compression.plan {
            // R1: manifest rows, cross-checked against the RAW columns
            // of a mixed generation (encoded columns have no raw file
            // to measure). A mismatch is corruption, not a torn append.
            let want = plan.rows;
            let mut any_missing = false;
            for (idx, column) in self.schema.iter().enumerate() {
                if plan.is_encoded(idx) {
                    continue;
                }
                let path = storage.join(crate::types::column_file_name(&column.name));
                let olen = match fs::metadata(&path) {
                    Ok(m) => m.len(),
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        if want == 0 {
                            any_missing = true;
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
            return Ok((plan.rows_usize(), any_missing));
        }
        let mut rows: Option<usize> = None;
        let mut any_missing = false;
        for column in &self.schema {
            let path = storage.join(crate::types::column_file_name(&column.name));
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
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    any_missing = true;
                    0
                }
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
        Ok((rows.unwrap_or_default(), any_missing))
    }

    /// Whether any present column file of this partition holds bytes
    /// (missing-file corruption check for lazy column access).
    fn partition_has_nonempty_column(&self) -> bool {
        if let Some(plan) = &self.compression.plan {
            return plan.rows > 0;
        }
        self.schema.iter().any(|column| {
            fs::metadata(
                self.storage_dir
                    .join(crate::types::column_file_name(&column.name)),
            )
            .is_ok_and(|meta| meta.len() > 0)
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
        let path = self
            .storage_dir
            .join(crate::types::column_file_name(&column.name));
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
        let cz_path = self.storage_dir.join(crate::compress::cz_file_name(
            &crate::types::column_file_name(&column.name),
        ));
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
    pub(super) fn decoded_for_index(&self, idx: usize) -> Result<Option<Arc<Vec<u128>>>> {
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
        let cz_path = self.storage_dir.join(crate::compress::cz_file_name(
            &crate::types::column_file_name(&column.name),
        ));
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
                Some(pair) => match self.var_pair_stamp_state(idx, pair) {
                    (VarPairStampState::Current, _, _, dense_dirty) => {
                        // Round 2: stamps match, but a previously
                        // accepted in-place rewrite latched
                        // `dense_dirty` — the dense ids predate the
                        // mapped bytes and stay degraded.
                        if dense_dirty {
                            VarPairMmap {
                                dense: None,
                                ..pair.clone()
                            }
                        } else {
                            pair.clone()
                        }
                    }
                    // #285: same inodes, different stamps — the mapped
                    // files were rewritten in place since validation
                    // (same-length edits included; the shared mmap
                    // already shows the new bytes). Re-run the pair
                    // validation walk over the cached mmap before
                    // serving anything: a reference record patched to
                    // a non-exact-literal target (or any other torn
                    // record) refuses loudly instead of silently
                    // decoding to a wrong string. A rewrite whose
                    // bytes still validate (a legitimate append
                    // prefix, an exact-literal retarget, a hard-link
                    // ctime move with unchanged bytes) serves
                    // normally; the stamps are then refreshed to the
                    // probed values and the dense cache latched
                    // degraded, so the walk is paid once per rewrite,
                    // not once per read (round 2).
                    (VarPairStampState::ChangedInPlace, offsets_now, blob_now, _) => {
                        self.validate_cached_var_pair(idx, pair)?;
                        {
                            let mut stamps = crate::lock(&pair.stamps);
                            stamps.offsets = offsets_now;
                            stamps.blob = blob_now;
                            stamps.dense_dirty = true;
                        }
                        VarPairMmap {
                            dense: None,
                            ..pair.clone()
                        }
                    }
                    // Round 3 (#226): the files under this handle grew
                    // or were replaced (new inodes) since validation
                    // (append growth, external rewrite). The mmap
                    // snapshot itself is the pre-existing per-handle
                    // semantics, but the dense cache must never serve
                    // stale ids: degrade to the span kernels for this
                    // call. Engine paths never hit this:
                    // appends/seals/tier moves refresh the catalog
                    // template (fresh cells) first.
                    (VarPairStampState::ChangedOther, ..) => VarPairMmap {
                        dense: None,
                        ..pair.clone()
                    },
                },
                None => return Ok(None),
            }));
        }
        let column = self
            .schema
            .get(idx)
            .ok_or_else(|| Error::UnknownColumn(format!("#{idx}")))?;
        let offsets_path = self
            .storage_dir
            .join(crate::types::column_file_name(&column.name));
        let blob_path = crate::types::var_blob_path(&offsets_path);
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
                        // #285: stamp from the OPENED descriptor (the
                        // mapped inode), never path metadata — a
                        // same-length in-place rewrite after this
                        // point moves mtime/ctime on this inode and
                        // the cached-pair check below separates it.
                        let offsets_stamp =
                            var_pair_file_stamp(&file.metadata().map_err(Error::Io)?);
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
                        let mut blob_stamp = VarPairFileStamp::default();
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
                            blob_stamp = var_pair_file_stamp(&bmeta_now);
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
                        // generation (`storage_dir`) and the file stamps
                        // captured above. `None` past the distinct cap
                        // (span kernels serve the column).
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
                            stamps: Arc::new(Mutex::new(VarPairStamps {
                                offsets: offsets_stamp,
                                blob: blob_stamp,
                                dense_dirty: false,
                            })),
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

    /// Currency of the cached pair for `idx` against this handle's
    /// generation directory and the file stamps held for the pair
    /// (round 3, #226; extended by #285 and round 2). Two metadata
    /// probes — the same stats the old length-only key already paid
    /// per cached-pair hit, so the steady-state read path gains no
    /// syscall and no walk. Returns the verdict, the probed stamps
    /// (for the caller's post-revalidation refresh), and the
    /// dense-dirty latch.
    fn var_pair_stamp_state(
        &self,
        idx: usize,
        pair: &VarPairMmap,
    ) -> (VarPairStampState, VarPairFileStamp, VarPairFileStamp, bool) {
        let (recorded_offsets, recorded_blob, dense_dirty) = {
            let stamps = crate::lock(&pair.stamps);
            (stamps.offsets, stamps.blob, stamps.dense_dirty)
        };
        let missing = (
            VarPairStampState::ChangedOther,
            VarPairFileStamp::default(),
            VarPairFileStamp::default(),
            dense_dirty,
        );
        if pair.storage_dir != self.storage_dir {
            return missing;
        }
        let Some(column) = self.schema.get(idx) else {
            return missing;
        };
        let offsets_path = self
            .storage_dir
            .join(crate::types::column_file_name(&column.name));
        let blob_path = crate::types::var_blob_path(&offsets_path);
        let offsets_now = fs::metadata(&offsets_path)
            .map(|m| var_pair_file_stamp(&m))
            .unwrap_or(VarPairFileStamp {
                len: u64::MAX,
                ..VarPairFileStamp::default()
            });
        let blob_now = fs::metadata(&blob_path)
            .map(|m| var_pair_file_stamp(&m))
            .unwrap_or_default();
        if offsets_now == recorded_offsets && blob_now == recorded_blob {
            return (
                VarPairStampState::Current,
                offsets_now,
                blob_now,
                dense_dirty,
            );
        }
        // Same inodes, different stamps: the mapped files changed on
        // the same inode (same-length edits, append growth,
        // metadata-only moves like hard-link creation) and the
        // shared mmap shows the new bytes — the caller revalidates
        // the cached content before serving it (#285). A replaced
        // inode (rename publish) keeps the old self-consistent
        // snapshot semantics and is never stamp-refreshed here.
        let same_offsets_inode =
            offsets_now.dev == recorded_offsets.dev && offsets_now.ino == recorded_offsets.ino;
        let same_blob_inode =
            blob_now.dev == recorded_blob.dev && blob_now.ino == recorded_blob.ino;
        let state = if same_offsets_inode && same_blob_inode {
            VarPairStampState::ChangedInPlace
        } else {
            VarPairStampState::ChangedOther
        };
        (state, offsets_now, blob_now, dense_dirty)
    }

    /// #285: re-run the pair validation walk over a cached pair
    /// whose files were rewritten in place since validation. The
    /// checks mirror the first-validation walk in
    /// `var_pair_for_index` (exact-literal pair gate for text-var
    /// columns, then the per-record canonical check); any bad row
    /// refuses with `CorruptColumnFile` instead of serving a
    /// silently wrong decoded value. Runs only on the
    /// stamp-changed path — never on a clean cached hit.
    fn validate_cached_var_pair(&self, idx: usize, pair: &VarPairMmap) -> Result<()> {
        let column = self
            .schema
            .get(idx)
            .ok_or_else(|| Error::UnknownColumn(format!("#{idx}")))?;
        let offsets: &[u64] = unsafe { Self::cast_slice(&pair.offsets, &column.name)? };
        let blob: &[u8] = pair.blob.as_ref().map_or(&[], |b| &b[..]);
        if column.is_text_var_column() {
            if let Some(row) = crate::types::text_var_pair_first_bad_row(offsets, blob) {
                let lo = offsets.get(row).copied().unwrap_or(0);
                let hi = offsets.get(row + 1).copied().unwrap_or(lo);
                return Err(Error::CorruptColumnFile(format!(
                    "{}: var record for row {row} at {lo}..{hi} is torn or \
                     malformed (text-var reference does not point at an \
                     exact literal record); the mapped column file changed \
                     in place since validation",
                    column.name
                )));
            }
        }
        for (i, w) in offsets.windows(2).enumerate() {
            let (lo, hi) = (w[0], w[1]);
            if lo == hi {
                continue; // NULL
            }
            let span = blob.get(lo as usize..hi as usize).ok_or_else(|| {
                Error::CorruptColumnFile(format!(
                    "{}: numeric-var span {lo}..{hi} for row {i} exceeds blob; \
                     the mapped column file changed in place since validation",
                    column.name
                ))
            })?;
            let record_ok = if column.is_text_var_column() {
                crate::types::text_var_record_ok_at(span, blob)
            } else {
                crate::decimal::Decimal::var_blob_record_len(span) == Some(span.len())
            };
            if !record_ok {
                return Err(Error::CorruptColumnFile(format!(
                    "{}: var record for row {i} at {lo}..{hi} is torn or \
                     malformed; the mapped column file changed in place \
                     since validation",
                    column.name
                )));
            }
        }
        Ok(())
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
