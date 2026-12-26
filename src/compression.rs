//! Opt-in column compression of a sealed, closed partition
//! (COMPRESSION design §6, invariants I1–I8).
//!
//! The publish protocol mirrors the seal writer in
//! [`crate::cluster`]: encode every column into a fresh generation
//! directory off-lock, fsync, atomically flip `CURRENT` (the single
//! commit point), then write the layout-v2 descriptor. A crash
//! before the flip leaves a `.compress-tmp-*` staging directory that
//! recovery deletes; a crash after it leaves the superseded
//! generation for cleanup, and recovery heals a stale v1 `.layout`
//! forward (see `partition::recover_partition_dir_inner`).
//!
//! Eligibility (design §6.1, tightened): the partition must be
//! **closed** (`.closed` marker — no appends can land in the source
//! generation), must not already be compressed, and must carry no
//! live tombstone pointer. Sealed-but-open partitions are refused:
//! tail appends would write raw files beside encoded ones (I7).
//! The SQL `COMPRESS TABLE` preflight (`sql::exec::compress_plan`)
//! closes older-than-newest open partitions itself as part of the
//! statement — a logged/durable close, like `Engine::close_partition`
//! — while the newest open partition is refused/skipped; this module
//! still only ever encodes a closed generation.

use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU32;
#[cfg(any(test, feature = "fault-inject"))]
use std::sync::atomic::Ordering;
use std::time::Instant;

use crate::compress::{cz_file_name, EncodedColumn, SuiteConfig, DEFAULT_SUITE};
use crate::error::{Error, Result};
use crate::partition::{
    compression_col_ids, compression_manifest_order, compression_width, flip_current,
    is_generation_name, live_partition_rows, next_generation_name, resolve_storage_dir, sync_dir,
    updated_patch_file_name, CompressionPlan, LayoutDesc, UPDATED_POINTER_FILE,
};
use crate::types::ColumnDef;

/// Outcome of one `compress_partition_dir` call.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompressOutcome {
    pub rows: u64,
    pub generation: String,
    pub codec_crc: u32,
    /// True when the live generation was already compressed
    /// (idempotent replay / repeated statement).
    pub already_compressed: bool,
    pub elapsed_ms: u64,
}

/// Builder knobs. Replication pins `suite` to [`DEFAULT_SUITE`] so
/// every node encodes byte-identically (design §8.3).
#[derive(Debug, Clone)]
pub struct CompressOptions {
    pub suite: SuiteConfig,
    /// Require the `.closed` marker (SQL + leader paths). Replica
    /// apply keeps this too: ClosePartition has replicated the
    /// marker by the time a CompressPartition record lands.
    pub require_closed: bool,
    /// Optional publish lock, acquired only for the rename/flip/
    /// layout/cleanup phase (never during encoding), so concurrent
    /// INSERTs keep flowing while a compression runs (design §6.4).
    /// The SQL path passes the table commit lock. NOTE: the commit
    /// lock does NOT exclude snapshot pinning (acquisition holds the
    /// catalog publish gate, not the commit lock); the gate hold in
    /// [`compress_partition_dir_gated`] is what makes the flip atomic
    /// against pinning (#480).
    pub publish_lock: Option<std::sync::Arc<parking_lot::ReentrantMutex<()>>>,
    /// Replication fence (#447): when set, the encoded generation's
    /// codec_crc must equal it before anything is staged or
    /// published; a mismatch aborts the build with a loud error and
    /// leaves the source generation untouched. `None` on standalone
    /// paths, which have no recorded expectation to fence against.
    pub expected_codec_crc: Option<u32>,
}

impl Default for CompressOptions {
    fn default() -> Self {
        CompressOptions {
            suite: DEFAULT_SUITE,
            require_closed: true,
            publish_lock: None,
            expected_codec_crc: None,
        }
    }
}

// Fault-injection checkpoints, mirroring the seal writer's 1–5.
#[allow(dead_code)]
static COMPRESS_FAULT_POINT: AtomicU32 = AtomicU32::new(0);

thread_local! {
    /// #483/#484 round 2: optional publish-abort predicate for the
    /// calling thread's `compress_partition_dir` publish phase. The
    /// bg-compress worker installs one scoped to its record seq (see
    /// `bg_compress::process_job`) so a barrier-checkpoint failure
    /// can cancel the flip after the lock-free encode but before
    /// `CURRENT` moves — the compress-side twin of the seal/vacuum
    /// under-guard rechecks. `None` (every standalone path) never
    /// aborts.
    static PUBLISH_ABORT_CHECK: std::cell::RefCell<Option<Box<dyn Fn() -> bool>>> =
        const { std::cell::RefCell::new(None) };
}

/// Install (or, with `None`, clear) the calling thread's publish
/// abort predicate; see [`PUBLISH_ABORT_CHECK`].
pub fn set_publish_abort_check(check: Option<Box<dyn Fn() -> bool>>) {
    PUBLISH_ABORT_CHECK.with(|c| *c.borrow_mut() = check);
}

/// Clear the calling thread's publish abort predicate.
pub fn clear_publish_abort_check() {
    set_publish_abort_check(None);
}

fn publish_abort_requested() -> bool {
    PUBLISH_ABORT_CHECK.with(|c| c.borrow().as_ref().is_some_and(|f| f()))
}

/// Arm a one-shot fault at checkpoint `point` (0 = disarmed):
/// 1 = after staging dir creation, 2 = after columns+manifest
/// written, 3 = after staging fsync (before the rename/flip),
/// 4 = after the `CURRENT` flip (before `.layout` v2),
/// 5 = before superseded-generation cleanup.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_compress_fault(point: u32) {
    COMPRESS_FAULT_POINT.store(point, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
pub fn compress_fault_armed() -> bool {
    COMPRESS_FAULT_POINT.load(Ordering::SeqCst) != 0
}

/// Serialises every test that calls [`compress_partition_dir`] in
/// the lib-test process: fault checkpoints are process-global, so
/// an armed fault could otherwise trip (or be consumed by) a
/// parallel compress test. Poison-tolerant so one failing test
/// does not cascade into the rest.
#[cfg(test)]
pub(crate) static COMPRESS_TEST_SERIAL: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(test)]
pub(crate) fn compress_test_lock() -> std::sync::MutexGuard<'static, ()> {
    COMPRESS_TEST_SERIAL
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

fn fault_checkpoint(point: u32) -> Result<()> {
    #[cfg(any(test, feature = "fault-inject"))]
    {
        if COMPRESS_FAULT_POINT.load(Ordering::SeqCst) == point {
            COMPRESS_FAULT_POINT.store(0, Ordering::SeqCst);
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                format!("injected compress fault at checkpoint {point}"),
            )));
        }
    }
    let _ = point;
    Ok(())
}

fn write_file_sync(path: &Path, bytes: &[u8]) -> Result<()> {
    let mut f = File::create(path)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    Ok(())
}

fn write_raw_copy(src: &Path, dst: &Path) -> Result<()> {
    match fs::read(src) {
        Ok(bytes) => write_file_sync(dst, &bytes),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            // A missing raw file in a healthy generation is an empty
            // column; preserve that shape with an empty file.
            write_file_sync(dst, &[])
        }
        Err(e) => Err(Error::Io(e)),
    }
}

/// Copy generation-local sidecars (grouped indexes + the parted
/// index) from a source generation into a staging/decoded dir.
/// With `bake` set (compress baking a live UPDATE overlay), the
/// `.gidx` of every patched column and the `.parted` index when the
/// cluster column itself is patched are NOT copied: baking changes
/// the values those indexes were built over, so carrying them would
/// resurrect stale value→position mappings (they rebuild lazily).
fn copy_sidecars(
    src_storage: &Path,
    dst: &Path,
    root: &Path,
    schema: &[ColumnDef],
    bake: Option<&crate::partition::UpdatedState>,
) -> Result<()> {
    for def in schema {
        if bake.is_some_and(|s| s.patches_column(&def.name)) {
            continue;
        }
        let gidx_src = crate::attributes::GroupIndex::file_path(src_storage, &def.name);
        if gidx_src.is_file() {
            let bytes = fs::read(&gidx_src)?;
            write_file_sync(
                &crate::attributes::GroupIndex::file_path(dst, &def.name),
                &bytes,
            )?;
        }
    }
    if let Some(cluster_col) = crate::attributes::read_cluster(root) {
        if !bake.is_some_and(|s| s.patches_column(&cluster_col)) {
            let parted_src = crate::attributes::PartedIndex::file_path(src_storage, &cluster_col);
            if parted_src.is_file() {
                let bytes = fs::read(&parted_src)?;
                write_file_sync(
                    &crate::attributes::PartedIndex::file_path(dst, &cluster_col),
                    &bytes,
                )?;
            }
        }
    }
    Ok(())
}

/// Encode (in memory) every fixed-width column of a raw source
/// generation, in schema order. Variable-tier numeric columns stay
/// RAW. Returns one [`EncodedColumn`] per schema column.
fn encode_source_columns(
    src_storage: &Path,
    schema: &[ColumnDef],
    rows: u64,
    suite: &SuiteConfig,
) -> Result<Vec<EncodedColumn>> {
    suite.validate()?;
    let mut out = Vec::with_capacity(schema.len());
    for def in schema {
        if def.is_var_blob_storage() {
            out.push(EncodedColumn::Raw);
            std::thread::yield_now();
            continue;
        }
        let width = def.width();
        let path = src_storage.join(&def.name);
        let raw = match fs::read(&path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(Error::Io(e)),
        };
        let want = (rows as usize)
            .checked_mul(width)
            .ok_or_else(|| Error::CorruptColumnFile("column length overflow".into()))?;
        if raw.len() != want {
            return Err(Error::CorruptColumnFile(format!(
                "{}: length {} != expected {want} (rows {rows} × width {width})",
                path.display(),
                raw.len()
            )));
        }
        out.push(crate::compress::encode_column(def.ty, width, &raw, suite)?);
        // Low-priority courtesy: compression is background work and
        // must not starve concurrent INSERTs (design §6.4 gate).
        std::thread::yield_now();
    }
    Ok(out)
}

/// Codec CRC over a manifest + its encoded containers in schema
/// order (the same definition `CompressionPlan::computed_codec_crc`
/// recomputes from disk).
fn codec_crc_of(manifest: &crate::compress::manifest::Manifest, encoded: &[EncodedColumn]) -> u32 {
    let refs: Vec<&[u8]> = encoded
        .iter()
        .filter_map(|e| match e {
            EncodedColumn::Raw => None,
            EncodedColumn::Encoded { container, .. } => Some(container.as_slice()),
        })
        .collect();
    crate::compress::codec_crc(&manifest.to_text(), &refs)
}

fn build_manifest(
    rows: u64,
    schema: &[ColumnDef],
    encoded_by_idx: &[EncodedColumn],
    suite: &SuiteConfig,
) -> Result<crate::compress::manifest::Manifest> {
    let ids = compression_col_ids(schema);
    let order = compression_manifest_order(schema);
    let columns: Vec<(u32, EncodedColumn)> = order
        .iter()
        .map(|&idx| (ids[idx], encoded_by_idx[idx].clone()))
        .collect();
    let widths: Vec<usize> = order
        .iter()
        .map(|&idx| compression_width(&schema[idx]))
        .collect();
    crate::compress::manifest::Manifest::from_columns(rows, *suite, &columns, &widths)
}

/// Materialise a patched raw copy of `storage` (identity
/// permutation, UPDATE overlay baked) into
/// `.compress-patched-<gen>` under `root` (UPDATE design §4.5):
/// compress encodes the baked image and GCs the overlay at publish,
/// so a partition that cannot be sealed (unclustered, or the newest
/// open day) still has a way forward — close it and COMPRESS.
fn materialize_patched_dir(
    root: &Path,
    storage: &Path,
    schema: &[ColumnDef],
    rows: u64,
    state: &crate::partition::UpdatedState,
    gen: &str,
) -> Result<PathBuf> {
    let dir = root.join(format!(".compress-patched-{gen}"));
    if dir.exists() {
        let _ = fs::remove_dir_all(&dir);
    }
    fs::create_dir_all(&dir)?;
    let perm: Vec<u32> = (0..rows as usize)
        .map(|r| u32::try_from(r).expect("row index fits u32"))
        .collect();
    for def in schema {
        let patch = state.patches.iter().find(|p| p.name == def.name);
        if def.is_var_blob_storage() {
            crate::cluster::write_permuted_var_column(
                storage,
                def,
                &perm,
                &dir.join(&def.name),
                &mut crate::partition::Crc32cStream::new(),
                patch,
                perm.len(),
            )?;
        } else {
            crate::cluster::write_permuted_column(
                storage,
                def,
                &perm,
                &dir.join(&def.name),
                &mut crate::partition::Crc32cStream::new(),
                patch,
                perm.len(),
            )?;
        }
        std::thread::yield_now();
    }
    sync_dir(&dir)?;
    Ok(dir)
}

/// Predict the descriptor a compress of this partition would publish
/// (leader-side, before logging the replicated record): encodes in
/// memory and returns `(rows, codec_crc)`. The apply side re-encodes
/// deterministically and fences on any mismatch.
pub(crate) fn predict_compression(
    root: &Path,
    schema: &[ColumnDef],
    suite: &SuiteConfig,
) -> Result<(u64, u32)> {
    let storage = resolve_storage_dir(root);
    if let Some(plan) = CompressionPlan::load(&storage, schema)? {
        return Ok((plan.rows, plan.computed_codec_crc(&storage, schema)?));
    }
    let rows = live_partition_rows(root, schema) as u64;
    if let Some(state) = crate::partition::load_updated_state(root, rows, schema)? {
        let gen = next_generation_name(root);
        let patched = materialize_patched_dir(root, &storage, schema, rows, &state, &gen)?;
        let result = (|| -> Result<u32> {
            let encoded = encode_source_columns(&patched, schema, rows, suite)?;
            let manifest = build_manifest(rows, schema, &encoded, suite)?;
            Ok(codec_crc_of(&manifest, &encoded))
        })();
        let _ = fs::remove_dir_all(&patched);
        return Ok((rows, result?));
    }
    let encoded = encode_source_columns(&storage, schema, rows, suite)?;
    let manifest = build_manifest(rows, schema, &encoded, suite)?;
    Ok((rows, codec_crc_of(&manifest, &encoded)))
}

/// Encode a raw directory in place (vacuum recompression, DELETE §9):
/// every fixed column is encoded to its `.cz` container (raw file
/// removed), variable columns stay raw, manifest written atomically.
/// Returns the codec_crc. `rows` must match the directory's row count.
pub(crate) fn compress_raw_directory(
    dir: &Path,
    schema: &[ColumnDef],
    rows: u64,
    suite: &SuiteConfig,
) -> Result<u32> {
    let encoded = encode_source_columns(dir, schema, rows, suite)?;
    let manifest = build_manifest(rows, schema, &encoded, suite)?;
    let crc = codec_crc_of(&manifest, &encoded);
    for (idx, def) in schema.iter().enumerate() {
        if def.is_var_blob_storage() {
            continue;
        }
        match &encoded[idx] {
            EncodedColumn::Raw => {}
            EncodedColumn::Encoded { container, .. } => {
                write_file_sync(&dir.join(cz_file_name(&def.name)), container)?;
                let _ = fs::remove_file(dir.join(&def.name));
            }
        }
    }
    manifest.write_atomic(dir)?;
    sync_dir(dir)?;
    Ok(crc)
}

/// Eligibility check shared by the SQL path, the leader preflight and
/// replica apply. Returns the source `LayoutDesc` when eligible.
pub(crate) fn check_compressible(
    root: &Path,
    schema: &[ColumnDef],
    require_closed: bool,
) -> Result<Option<LayoutDesc>> {
    if require_closed && !root.join(".closed").exists() {
        return Err(Error::Unsupported(format!(
            "COMPRESS TABLE requires a closed partition ({} has no .closed marker); \
             SQL COMPRESS TABLE closes older partitions automatically, but the newest \
             open partition is refused — compress an older date, or close this \
             partition first (library `Table::close_partition` / Engine::close_partition)",
            root.display()
        )));
    }
    let storage = resolve_storage_dir(root);
    if CompressionPlan::load(&storage, schema)?.is_some() {
        return Ok(None); // already compressed (idempotent)
    }
    let rows = live_partition_rows(root, schema) as u64;
    if crate::partition::load_deleted_state(root, rows)?.is_some() {
        return Err(Error::Unsupported(
            "COMPRESS TABLE over a partition with a live tombstone requires \
             vacuum/seal first"
                .into(),
        ));
    }
    // A live UPDATE overlay does NOT refuse compression: the build
    // bakes it into the encoded generation and GCs it at publish
    // (UPDATE design §4.5), which is the way forward for partitions
    // that cannot be sealed (unclustered / newest open day — close
    // the partition, then COMPRESS).
    Ok(Some(crate::partition::current_layout_desc(root)?))
}

/// Whether `root` carries a live tombstone pointer bound to its live
/// generation. The SQL `COMPRESS TABLE` preflight uses this to tell a
/// tombstone it may clear by closing (a clustered close seals and
/// vacuum-filters) from one it must refuse before closing anything.
pub(crate) fn partition_has_live_tombstone(root: &Path, schema: &[ColumnDef]) -> Result<bool> {
    let rows = live_partition_rows(root, schema) as u64;
    Ok(crate::partition::load_deleted_state(root, rows)?.is_some())
}

fn remove_legacy_generation_files(storage: &Path, schema: &[ColumnDef], root: &Path) {
    for def in schema {
        let _ = fs::remove_file(storage.join(&def.name));
        let _ = fs::remove_file(storage.join(crate::compress::cz_file_name(&def.name)));
        let _ = fs::remove_file(PathBuf::from(crate::types::var_blob_file_name(
            &storage.join(&def.name).to_string_lossy(),
        )));
        let _ = fs::remove_file(crate::attributes::GroupIndex::file_path(storage, &def.name));
    }
    if let Some(cluster_col) = crate::attributes::read_cluster(root) {
        let _ = fs::remove_file(crate::attributes::PartedIndex::file_path(
            storage,
            &cluster_col,
        ));
    }
}

/// Publish-time revalidation (design §6.3 step 3): encoding ran
/// lock-free, so anything that flipped the live generation, rewrote
/// the layout descriptor, dropped the `.closed` marker, or published
/// a live tombstone since the build started must discard the staged
/// generation instead of overwriting/resurrecting it. Runs under the
/// publish lock; every failure is a loud, retryable
/// [`Error::SchemaChanged`] — never a silent skip.
fn revalidate_before_publish(
    root: &Path,
    schema: &[ColumnDef],
    storage: &Path,
    prev_layout: &LayoutDesc,
    require_closed: bool,
    rows: u64,
    updated: Option<&crate::partition::UpdatedState>,
) -> Result<()> {
    let changed = |what: &str| {
        Error::SchemaChanged(format!(
            "partition {} changed during compression ({what}); retry COMPRESS TABLE",
            root.display()
        ))
    };
    if require_closed && !root.join(".closed").exists() {
        return Err(changed("closed marker removed"));
    }
    let live_storage = resolve_storage_dir(root);
    if live_storage != storage {
        return Err(changed("live generation flipped"));
    }
    // Schema identity (#200 race): a metadata-only ALTER (DROP
    // COLUMN on a raw generation) flips no generation and rewrites
    // no layout descriptor, so the gen/layout fences above cannot
    // see it — but this build encoded the pre-ALTER schema and
    // publishing it would strand a manifest naming the dropped
    // column over the new `.schema`. Discard (retryable) when the
    // on-disk schema's column ids/names/types no longer match the
    // schema this build encoded.
    // (A missing `.schema` — hand-built fixture dirs — skips the
    // check: no engine ALTER publish can have happened there.)
    let schema_path = root.join(".schema");
    if schema_path.exists() {
        let on_disk = crate::types::read_schema_file(&schema_path)?;
        let same_shape = on_disk.len() == schema.len()
            && on_disk.iter().zip(schema.iter()).all(|(a, b)| {
                a.id == b.id && a.name == b.name && a.ty == b.ty && a.typmod == b.typmod
            });
        if !same_shape {
            return Err(changed("schema changed during compression"));
        }
    }
    if CompressionPlan::load(&live_storage, schema)?.is_some() {
        return Err(changed("generation already compressed concurrently"));
    }
    if crate::partition::current_layout_desc(root)? != *prev_layout {
        return Err(changed("layout descriptor changed"));
    }
    // Row-count fence (#264): an append that landed during the
    // lock-free encode (possible on the replication path, which
    // does not take the publish/commit lock) is in the live files
    // but not in this build — publishing would silently drop it
    // when the superseded generation is deleted. The caller holds
    // the writer guard here, so the count is stable; discard and
    // let the caller retry against the new row count.
    let live_rows = crate::partition::live_partition_rows(root, schema) as u64;
    if live_rows != rows {
        return Err(changed("rows changed during compression"));
    }
    if crate::partition::load_deleted_state(root, rows)?.is_some() {
        return Err(changed("live tombstone published"));
    }
    // The build baked the overlay it fenced; a different (or newly
    // appeared/vanished) overlay means an UPDATE published mid-build
    // and this build's bytes are stale — discard, never GC another
    // statement's overlay.
    let live_updated = crate::partition::load_updated_state(root, rows, schema)?;
    let same_overlay = match (updated, live_updated.as_deref()) {
        (None, None) => true,
        (Some(baked), Some(live)) => baked.txid == live.txid,
        _ => false,
    };
    if !same_overlay {
        return Err(changed("live UPDATE overlay changed"));
    }
    Ok(())
}

static COMPRESSIONS_PUBLISHED: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// How many compressed generations this process has published. Writers
/// use it to know when an earlier "not compressed" answer is stale.
pub(crate) fn compressions_published() -> u64 {
    COMPRESSIONS_PUBLISHED.load(std::sync::atomic::Ordering::SeqCst)
}

/// Compress one partition directory (`<root>/<date>/<table>`).
/// See the module docs for the publish protocol. Idempotent:
/// an already-compressed live generation is a no-op returning its
/// existing descriptor values.
pub fn compress_partition_dir(
    root: &Path,
    schema: &[ColumnDef],
    opts: &CompressOptions,
) -> Result<CompressOutcome> {
    compress_partition_dir_gated(root, schema, opts, None)
}

/// [`compress_partition_dir`] with the catalog publish gate held
/// across the publish phase (rename+flip+layout+superseded cleanup +
/// overlay GC), exactly like the bg seal/vacuum publishers. Snapshot
/// acquisition holds the gate read-shared while it resolves the live
/// generation and pins its column mmaps, so a compress flip can no
/// longer interleave with pinning: a reader either pins the whole
/// pre-flip generation (the superseded files stay readable through
/// its mmaps after unlink) or starts only after the flip and pins
/// the compressed generation. The commit lock alone never excluded
/// pinning (#480: readers saw missing column files / torn counts).
/// Encoding stays lock-free; only the short publish phase waits.
pub(crate) fn compress_partition_dir_gated(
    root: &Path,
    schema: &[ColumnDef],
    opts: &CompressOptions,
    publish_gate: Option<&crate::sql::catalog::PublishGate>,
) -> Result<CompressOutcome> {
    let started = Instant::now();
    if !root.is_dir() {
        return Err(Error::Unsupported(format!(
            "partition {} does not exist",
            root.display()
        )));
    }
    let storage = resolve_storage_dir(root);
    if let Some(plan) = CompressionPlan::load(&storage, schema)? {
        let codec_crc = plan.computed_codec_crc(&storage, schema)?;
        let generation = storage
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default()
            .to_string();
        return Ok(CompressOutcome {
            rows: plan.rows,
            generation,
            codec_crc,
            already_compressed: true,
            elapsed_ms: started.elapsed().as_millis() as u64,
        });
    }
    // Eligibility (closed, no live tombstone) + pre-flip descriptor.
    let prev_layout = match check_compressible(root, schema, opts.require_closed)? {
        Some(desc) => desc,
        None => {
            // Raced with another compress; report current state.
            let storage = resolve_storage_dir(root);
            let plan = CompressionPlan::load(&storage, schema)?.ok_or_else(|| {
                Error::CorruptColumnFile("compress eligibility changed concurrently".into())
            })?;
            return Ok(CompressOutcome {
                rows: plan.rows,
                generation: storage
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or_default()
                    .to_string(),
                codec_crc: plan.computed_codec_crc(&storage, schema)?,
                already_compressed: true,
                elapsed_ms: started.elapsed().as_millis() as u64,
            });
        }
    };
    let rows = live_partition_rows(root, schema) as u64;

    // UPDATE bake (design §4.5): a live overlay is materialised into
    // a patched raw dir and encoded from there, then GC'd at publish
    // (after the layout descriptor lands). This is the way forward
    // for partitions that cannot be sealed — close, then COMPRESS.
    let updated = crate::partition::load_updated_state(root, rows, schema)?;
    let patched_dir = match &updated {
        Some(state) => {
            let gen = next_generation_name(root);
            Some(materialize_patched_dir(
                root, &storage, schema, rows, state, &gen,
            )?)
        }
        None => None,
    };
    let source_dir = patched_dir.clone().unwrap_or_else(|| storage.clone());

    let result = (|| -> Result<CompressOutcome> {
        let encoded = encode_source_columns(&source_dir, schema, rows, &opts.suite)?;
        let manifest = build_manifest(rows, schema, &encoded, &opts.suite)?;
        let codec_crc = codec_crc_of(&manifest, &encoded);
        // #447 replication fence, checked on the in-memory encode
        // BEFORE staging/publish: a node whose source bytes diverge
        // from the leader's (same source descriptor, different
        // content) computes a different codec_crc and must never
        // publish its generation. The publish-phase revalidation
        // below still fences layout/rows/schema/overlay races; this
        // check fences content identity.
        if let Some(expected) = opts.expected_codec_crc {
            if codec_crc != expected {
                return Err(Error::CorruptColumnFile(format!(
                    "CompressPartition codec_crc {codec_crc:08x} != expected {expected:08x}"
                )));
            }
        }

        let generation = next_generation_name(root);
        let staging: PathBuf = root.join(format!(".compress-tmp-{generation}"));
        if staging.exists() {
            let _ = fs::remove_dir_all(&staging);
        }
        fs::create_dir_all(&staging)?;
        fault_checkpoint(1)?;

        for (idx, def) in schema.iter().enumerate() {
            if def.is_var_blob_storage() {
                write_raw_copy(&source_dir.join(&def.name), &staging.join(&def.name))?;
                let blob_src = PathBuf::from(crate::types::var_blob_file_name(
                    &source_dir.join(&def.name).to_string_lossy(),
                ));
                let blob_dst = PathBuf::from(crate::types::var_blob_file_name(
                    &staging.join(&def.name).to_string_lossy(),
                ));
                write_raw_copy(&blob_src, &blob_dst)?;
                continue;
            }
            match &encoded[idx] {
                EncodedColumn::Raw => {
                    write_raw_copy(&source_dir.join(&def.name), &staging.join(&def.name))?;
                }
                EncodedColumn::Encoded { container, .. } => {
                    write_file_sync(&staging.join(cz_file_name(&def.name)), container)?;
                }
            }
            std::thread::yield_now();
        }
        copy_sidecars(&storage, &staging, root, schema, updated.as_deref())?;
        manifest.write_atomic(&staging)?;
        fault_checkpoint(2)?;

        sync_dir(&staging)?;
        fault_checkpoint(3)?;

        // Publish phase only: hold the caller's publish lock (table
        // commit lock on the SQL path) across rename+flip+layout+cleanup
        // so snapshot pinning cannot interleave with the flip. Encoding
        // above ran lock-free.
        let _publish_guard = opts.publish_lock.as_ref().map(|lock| lock.lock());
        // #483/#484: the compress flip must respect the same
        // `seal_publish_guard` the seal/vacuum flips take (lock
        // order commit -> seal_publish -> publish_gate -> writers,
        // matching `bg_seal::publish`). Without it a compress flip
        // could become durable while the publish barrier's
        // certification persist was still in flight, leaving a
        // baked generation beside floors below the baked records.
        let _seal_pub = crate::cluster::seal_publish_guard();
        // #480: the commit lock does NOT exclude snapshot pinning —
        // acquisition holds the catalog publish gate read-shared while
        // it resolves CURRENT and pins mmaps. Take the gate write hold
        // here (lock order commit -> publish_gate -> writers, matching
        // bg seal/vacuum publish) so the flip + superseded unlink +
        // overlay GC below are atomic against acquisition. Without it
        // a reader pinning the superseded generation lost its column
        // files mid-pin (missing-file errors / torn row counts).
        let _publish_gate_guard = publish_gate.map(|gate| gate.write());
        // Writer guard (#264) BEFORE revalidation, held through
        // rename+flip+superseded deletion: a replication append that
        // does not take the publish (commit) lock either landed
        // before this point (revalidation sees its rows and discards
        // this build) or waits until the publish is complete and
        // reopens on the new generation. Encoding above stays
        // lock-free.
        let _writer_entry = crate::partition::writer_guard_entry(root);
        let _writer_guard = _writer_entry.mutex.lock();
        // #483/#484 round 3: barrier certification hold. The
        // predicate is consulted only now — after every publish
        // guard (commit -> seal_publish -> publish_gate -> writers)
        // is held and before revalidation/flip — so a hold
        // registered while the apply held `seal_publish_guard` is
        // either already visible here, or this publish acquired the
        // guard first and the checkpoint certifies after the flip.
        // Abort with the staging dir discarded; the source generation
        // is untouched and the bg job loops to rebuild once the
        // certification lands (held is not a failure).
        if publish_abort_requested() {
            let _ = fs::remove_dir_all(&staging);
            return Err(Error::Io(std::io::Error::other(
                "compress publish held: barrier certification pending",
            )));
        }
        // Revalidate under the publish lock: a SEAL/DELETE/ALTER that
        // landed while encoding ran lock-free must discard this build,
        // never be overwritten by the flip below.
        if let Err(e) = revalidate_before_publish(
            root,
            schema,
            &storage,
            &prev_layout,
            opts.require_closed,
            rows,
            updated.as_deref(),
        ) {
            let _ = fs::remove_dir_all(&staging);
            return Err(e);
        }
        // The generation name was picked lock-free; a concurrent writer
        // may have claimed it since. Never delete another generation to
        // reuse the name — pick the next free one under the lock.
        let mut generation = generation;
        if root.join(&generation).exists() {
            generation = next_generation_name(root);
        }
        let gen_dir = root.join(&generation);
        fs::rename(&staging, &gen_dir)?;
        sync_dir(root)?;
        flip_current(root, &generation)?;
        COMPRESSIONS_PUBLISHED.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        fault_checkpoint(4)?;

        // Layout v2 beside the flip (single-writer rule): epoch+1 over
        // the pre-compress descriptor, body fields preserved (row
        // positions unchanged), codec_crc fences the new payload. A
        // crash before this write is healed by recovery.
        let mut desc = prev_layout;
        desc.epoch = desc.epoch.saturating_add(1);
        desc.codec_crc = codec_crc;
        desc.write_atomic(root)?;
        fault_checkpoint(5)?;

        // Best-effort superseded-generation cleanup (Windows readers may
        // still mmap the old files; recovery GCs leftovers).
        if storage != gen_dir {
            if is_generation_name(
                storage
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or_default(),
            ) {
                let _ = fs::remove_dir_all(&storage);
            } else {
                remove_legacy_generation_files(&storage, schema, root);
            }
        }

        // The flip baked the overlay into the encoded generation: GC
        // its pointer + patch file while still under the publish
        // guards, so a snapshot acquiring the updated state sees
        // either the live pre-flip pointer+patch or none at all
        // (never a pointer whose patch vanished mid-load). A crash
        // between the flip/desc write and here leaves an inert
        // (gen-mismatched) pointer that recovery GCs.
        if let Some(state) = &updated {
            let _ = fs::remove_file(root.join(UPDATED_POINTER_FILE));
            let _ = fs::remove_file(root.join(updated_patch_file_name(state.txid)));
        }

        Ok(CompressOutcome {
            rows,
            generation,
            codec_crc,
            already_compressed: false,
            elapsed_ms: started.elapsed().as_millis() as u64,
        })
    })();
    if let Some(dir) = &patched_dir {
        let _ = fs::remove_dir_all(dir);
    }
    let outcome = result?;
    Ok(outcome)
}

/// Materialise a decoded raw mirror of a (possibly compressed)
/// generation into `dst` (created fresh): encoded columns decode to
/// flat files, RAW columns and variable pairs copy verbatim, and
/// sidecars carry over. Used by the ALTER and seal builders, whose
/// writers only understand raw generation files; their output
/// generation is raw and re-compression is a later sweep.
pub(crate) fn materialize_decoded_generation(
    src_storage: &Path,
    root: &Path,
    schema: &[ColumnDef],
    dst: &Path,
) -> Result<()> {
    if dst.exists() {
        let _ = fs::remove_dir_all(dst);
    }
    fs::create_dir_all(dst)?;
    let plan = CompressionPlan::load(src_storage, schema)?;
    for (idx, def) in schema.iter().enumerate() {
        if def.is_var_blob_storage() {
            write_raw_copy(&src_storage.join(&def.name), &dst.join(&def.name))?;
            let blob_src = PathBuf::from(crate::types::var_blob_file_name(
                &src_storage.join(&def.name).to_string_lossy(),
            ));
            let blob_dst = PathBuf::from(crate::types::var_blob_file_name(
                &dst.join(&def.name).to_string_lossy(),
            ));
            write_raw_copy(&blob_src, &blob_dst)?;
            continue;
        }
        match plan.as_ref().and_then(|p| p.line_for(idx)) {
            Some(line) if line.codec != crate::compress::CodecId::Raw => {
                let cz_path = src_storage.join(cz_file_name(&def.name));
                let bytes = fs::read(&cz_path).map_err(|e| {
                    Error::CorruptColumnFile(format!(
                        "encoded column {} unreadable: {e}",
                        cz_path.display()
                    ))
                })?;
                if bytes.len() as u64 != line.payload_len
                    || crate::repl::log::crc32c(&bytes) != line.payload_crc32c
                {
                    return Err(Error::CorruptColumnFile(format!(
                        "encoded column {} fails manifest length/CRC cross-check",
                        cz_path.display()
                    )));
                }
                let rows = plan.as_ref().expect("plan").rows;
                let decoded =
                    crate::compress::decode_column_parallel(line.codec, def.width(), rows, &bytes)?;
                write_file_sync(&dst.join(&def.name), &decoded)?;
            }
            _ => {
                write_raw_copy(&src_storage.join(&def.name), &dst.join(&def.name))?;
            }
        }
    }
    copy_sidecars(src_storage, dst, root, schema, None)?;
    sync_dir(dst)?;
    Ok(())
}

/// Whether a generation directory carries a compression manifest.
pub(crate) fn generation_is_compressed(storage_dir: &Path) -> bool {
    storage_dir
        .join(crate::compress::MANIFEST_FILE_NAME)
        .is_file()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{ColumnType, Date, SYMBOL_NULL, TIMESTAMP_NULL};

    fn test_schema() -> Vec<ColumnDef> {
        vec![
            ColumnDef {
                name: "ts".into(),
                ty: ColumnType::Timestamp,
                id: 1,
                default: None,
                typmod: -1,
            },
            ColumnDef {
                name: "sym".into(),
                ty: ColumnType::Symbol,
                id: 2,
                default: None,
                typmod: -1,
            },
            ColumnDef {
                name: "px".into(),
                ty: ColumnType::Float,
                id: 3,
                default: None,
                typmod: -1,
            },
        ]
    }

    fn write_col(dir: &Path, name: &str, bytes: &[u8]) {
        let mut f = File::create(dir.join(name)).expect("create");
        f.write_all(bytes).expect("write");
        f.sync_all().expect("sync");
    }

    /// Build a closed raw partition with >min_bytes of compressible
    /// delta-like timestamps so the encoder actually encodes.
    fn build_raw_partition(root: &Path, rows: usize) {
        fs::create_dir_all(root).expect("mkdir");
        let mut ts = Vec::new();
        let mut sym = Vec::new();
        let mut px = Vec::new();
        for i in 0..rows {
            ts.extend_from_slice(
                &(1_700_000_000_000_000_000i64 + i as i64 * 1_000_000).to_le_bytes(),
            );
            if i % 10_000 == 0 && i > 0 {
                sym.extend_from_slice(&SYMBOL_NULL.to_le_bytes());
            } else {
                sym.extend_from_slice(&((i % 100) as u32).to_le_bytes());
            }
            let v = if i % 7_777 == 0 {
                f64::NAN
            } else {
                100.0 + (i % 100) as f64 * 0.01
            };
            px.extend_from_slice(&v.to_le_bytes());
        }
        let _ = TIMESTAMP_NULL;
        write_col(root, "ts", &ts);
        write_col(root, "sym", &sym);
        write_col(root, "px", &px);
        write_file_sync(&root.join(".closed"), &[]).expect("closed marker");
    }

    fn fast_suite() -> SuiteConfig {
        SuiteConfig {
            min_bytes: 1024,
            ..DEFAULT_SUITE
        }
    }

    #[test]
    fn compress_closed_partition_round_trips_and_is_idempotent() {
        let _serial = compress_test_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.12.11").join("trades");
        let rows = 40_000usize;
        build_raw_partition(&root, rows);
        let schema = test_schema();
        let before_ts: Vec<u8> = fs::read(root.join("ts")).expect("ts before");

        let opts = CompressOptions {
            suite: fast_suite(),
            require_closed: true,
            publish_lock: None,
            expected_codec_crc: None,
        };
        let outcome = compress_partition_dir(&root, &schema, &opts).expect("compress");
        assert_eq!(outcome.rows, rows as u64);
        assert!(!outcome.already_compressed);
        assert_ne!(outcome.codec_crc, 0);

        // Live generation is compressed; reads are bit-identical.
        let part = crate::partition::Partition::new(
            root.clone(),
            Date::new(2026, 12, 11).expect("date"),
            "trades".into(),
            schema.clone(),
        );
        assert_eq!(part.row_count().expect("rows"), rows);
        let ts_now: Vec<i64> = part.timestamp_column("ts").expect("ts").to_vec();
        let mut expect_ts = Vec::new();
        for i in 0..rows {
            expect_ts.push(1_700_000_000_000_000_000i64 + i as i64 * 1_000_000);
        }
        assert_eq!(ts_now, expect_ts);
        let sym = part.symbol_column("sym").expect("sym");
        assert_eq!(sym.len(), rows);
        assert_eq!(sym[0], 0);
        assert_eq!(sym[10_000], SYMBOL_NULL);
        let px = part.float_column("px").expect("px");
        assert!(px[0].is_nan(), "NaN payload row 0 must survive as NaN");
        assert_eq!(px[1], 100.01);

        // Raw twin comparison: decoded bytes equal the original file.
        let storage = resolve_storage_dir(&root);
        assert!(storage.join("ts.cz").is_file() || storage.join("ts").is_file());

        // Second compress is an idempotent no-op with same codec_crc.
        let again = compress_partition_dir(&root, &schema, &opts).expect("re-compress");
        assert!(again.already_compressed);
        assert_eq!(again.codec_crc, outcome.codec_crc);
        assert_eq!(again.generation, outcome.generation);
        let _ = before_ts;
    }

    #[test]
    fn compress_rejects_open_partition() {
        let _serial = compress_test_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.12.11").join("trades");
        fs::create_dir_all(&root).expect("mkdir");
        write_col(&root, "ts", &0i64.to_le_bytes());
        write_col(&root, "sym", &0u32.to_le_bytes());
        write_col(&root, "px", &1.0f64.to_le_bytes());
        let schema = test_schema();
        let err = compress_partition_dir(&root, &schema, &CompressOptions::default())
            .expect_err("open partition must refuse");
        assert!(matches!(err, Error::Unsupported(_)), "got {err:?}");
        // Nothing was published: no CURRENT, no compressed gen.
        assert!(!root.join("CURRENT").exists());
    }

    #[test]
    fn compress_fault_points_crash_safe_sequentially() {
        let _serial = compress_test_lock();
        // Fault checkpoints are process-global (mirroring the seal
        // writer), so the 3 (pre-flip) and 4 (post-flip) scenarios
        // must run sequentially in one test to avoid racing arms.
        let schema = test_schema();
        let opts = CompressOptions {
            suite: fast_suite(),
            require_closed: true,
            publish_lock: None,
            expected_codec_crc: None,
        };
        // --- Fault 3: before the flip, raw generation stays live ---
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().join("2026.12.11").join("trades");
            build_raw_partition(&root, 5_000);
            set_compress_fault(3);
            let err = compress_partition_dir(&root, &schema, &opts).expect_err("fault");
            assert!(matches!(err, Error::Io(_)), "got {err:?}");
            assert!(!compress_fault_armed());
            let part = crate::partition::Partition::new(
                root.clone(),
                Date::new(2026, 12, 11).expect("date"),
                "trades".into(),
                schema.clone(),
            );
            assert_eq!(part.row_count().expect("rows"), 5_000);
            assert!(root.read_dir().expect("readdir").flatten().any(|e| e
                .file_name()
                .to_string_lossy()
                .starts_with(".compress-tmp-")));
            let report = crate::partition::recover_partition_dir(&root, &schema).expect("recover");
            assert_eq!(report.row_count, 5_000);
            assert!(!root.read_dir().expect("readdir").flatten().any(|e| e
                .file_name()
                .to_string_lossy()
                .starts_with(".compress-tmp-")));
        }
        // --- Fault 4: after the flip, recovery heals layout v2 ---
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().join("2026.12.11").join("trades");
            build_raw_partition(&root, 5_000);
            set_compress_fault(4);
            let _ = compress_partition_dir(&root, &schema, &opts).expect_err("fault after flip");
            assert!(!compress_fault_armed());
            let report =
                crate::partition::recover_partition_dir(&root, &schema).expect("recover heal");
            assert_eq!(report.row_count, 5_000);
            let layout = LayoutDesc::read_from(&root)
                .expect("layout")
                .expect("layout healed");
            assert_ne!(layout.codec_crc, 0, "healed layout must be v2");
            let part = crate::partition::Partition::new(
                root.clone(),
                Date::new(2026, 12, 11).expect("date"),
                "trades".into(),
                schema.clone(),
            );
            assert_eq!(part.row_count().expect("rows"), 5_000);
            assert_eq!(part.timestamp_column("ts").expect("ts").len(), 5_000);
        }
    }

    #[test]
    fn materialize_decoded_generation_restores_raw_bytes() {
        let _serial = compress_test_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.12.11").join("trades");
        build_raw_partition(&root, 5_000);
        let schema = test_schema();
        let ts_before = fs::read(root.join("ts")).expect("ts before");
        let opts = CompressOptions {
            suite: fast_suite(),
            require_closed: true,
            publish_lock: None,
            expected_codec_crc: None,
        };
        compress_partition_dir(&root, &schema, &opts).expect("compress");
        let storage = resolve_storage_dir(&root);
        let mirror = root.join(".alter-decoded-3");
        materialize_decoded_generation(&storage, &root, &schema, &mirror).expect("materialize");
        assert_eq!(fs::read(mirror.join("ts")).expect("ts mirror"), ts_before);
        let _ = fs::remove_dir_all(&mirror);
    }

    /// Sealing a compressed-but-unsealed partition rewrites from a
    /// decoded mirror: rows come out clustered by symbol with values
    /// preserved, and the sealed generation is raw.
    #[test]
    fn seal_rewrite_over_compressed_source() {
        let _serial = compress_test_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.12.11").join("trades");
        build_raw_partition(&root, 5_000);
        let schema = test_schema();
        let opts = CompressOptions {
            suite: fast_suite(),
            require_closed: true,
            publish_lock: None,
            expected_codec_crc: None,
        };
        compress_partition_dir(&root, &schema, &opts).expect("compress");
        assert!(crate::compression::generation_is_compressed(
            &crate::partition::resolve_storage_dir(&root)
        ));

        let outcome =
            crate::cluster::seal_partition_dir(&root, &schema, "sym").expect("seal rewrite");
        assert_eq!(outcome.rows, 5_000);
        assert!(
            !outcome.already_sealed,
            "rewrite path must run over a compressed source"
        );

        let storage = crate::partition::resolve_storage_dir(&root);
        assert!(
            !crate::compression::generation_is_compressed(&storage),
            "sealed output generation must be raw"
        );
        let part = crate::partition::Partition::new(
            root.clone(),
            Date::new(2026, 12, 11).expect("date"),
            "trades".into(),
            schema,
        );
        let sym = part.symbol_column("sym").expect("sym");
        assert_eq!(sym.len(), 5_000);
        assert!(
            sym.windows(2)
                .all(|w| w[0] == SYMBOL_NULL || w[0] <= w[1] || w[1] == SYMBOL_NULL),
            "sealed body must be clustered by symbol (NULLs last)"
        );
        let ts = part.timestamp_column("ts").expect("ts");
        // Within the first symbol slice timestamps ascend.
        let first_sym = sym[0];
        let slice_end = sym
            .iter()
            .position(|&s| s != first_sym)
            .unwrap_or(sym.len());
        assert!(
            ts[..slice_end].windows(2).all(|w| w[0] <= w[1]),
            "timestamps must ascend inside a symbol slice"
        );
    }

    /// Publish-time revalidation: unchanged state passes; a lost
    /// `.closed`, a flipped generation, a rewritten layout, or a
    /// freshly published live tombstone each discard the build with
    /// a loud `SchemaChanged` (design §6.3 step 3).
    #[test]
    fn revalidate_before_publish_fences_interleaved_layout_events() {
        let _serial = compress_test_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.12.11").join("trades");
        let rows = 5_000usize;
        build_raw_partition(&root, rows);
        let schema = test_schema();
        let storage = resolve_storage_dir(&root);
        let prev = crate::partition::current_layout_desc(&root).expect("prev layout");
        let check =
            || revalidate_before_publish(&root, &schema, &storage, &prev, true, rows as u64, None);
        check().expect("unchanged state must validate");

        // `.closed` removed mid-build.
        fs::remove_file(root.join(".closed")).expect("remove closed");
        assert!(
            matches!(check(), Err(Error::SchemaChanged(_))),
            "lost .closed must fence"
        );
        write_file_sync(&root.join(".closed"), &[]).expect("restore closed");
        check().expect("restored closed validates");

        // Live generation flipped (CURRENT moved).
        fs::create_dir_all(root.join("gen-000001")).expect("gen dir");
        fs::write(root.join("CURRENT"), "gen-000001\n").expect("flip CURRENT");
        assert!(
            matches!(check(), Err(Error::SchemaChanged(_))),
            "generation flip must fence"
        );
        fs::remove_file(root.join("CURRENT")).expect("unflip");
        let _ = fs::remove_dir_all(root.join("gen-000001"));
        check().expect("restored generation validates");

        // Layout descriptor rewritten.
        let mut drifted = prev;
        drifted.epoch = drifted.epoch.saturating_add(1);
        drifted.write_atomic(&root).expect("write drifted layout");
        assert!(
            matches!(check(), Err(Error::SchemaChanged(_))),
            "layout drift must fence"
        );
        prev.write_atomic(&root).expect("restore layout");
        check().expect("restored layout validates");

        // Live tombstone published during the build.
        let pointer = crate::partition::DeletedPointer::for_whole_partition(
            77,
            crate::partition::live_generation_name(&root),
            prev,
            rows as u64,
        );
        pointer
            .write_atomic(&root)
            .expect("write tombstone pointer");
        assert!(
            matches!(check(), Err(Error::SchemaChanged(_))),
            "live tombstone must fence"
        );
        fs::remove_file(root.join(crate::partition::DELETED_POINTER_FILE)).expect("remove pointer");
        check().expect("tombstone cleared validates");
    }
}
