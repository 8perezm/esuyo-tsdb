//! Space-reclaiming vacuum of tombstoned rows (DELETE design §9).
//!
//! Rewrites one partition's live generation containing only the
//! survivors of its tombstone bitmap, in storage order (a sealed
//! body's cluster order is preserved, `.parted` recomputed over the
//! body survivors with the old symbol span). The publish protocol
//! mirrors seal/compress: build lock-free into `.vacuum-tmp-*`,
//! fsync, atomically flip `CURRENT` (single commit point), write the
//! epoch+1 `.layout`, then GC the tombstone pointer + bitmap.
//!
//! Crash safety: a crash before the flip leaves `.vacuum-tmp-*`
//! (recovery deletes it); a crash after leaves the old generation
//! for cleanup and a possibly-stale `.layout` that recovery heals.
//! A disk-full during the build leaves the old generation untouched
//! (the staging dir is discarded; nothing was flipped).
//!
//! Compressed sources are always closed (no tail): materialised
//! decoded, filtered, and re-compressed with the default suite.
//! Open/raw partitions tail-merge rows appended after the fence.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Instant;

use crate::error::{Error, Result};
use crate::partition::{
    crc32c_fast, current_layout_desc, deleted_bitmap_file_name, flip_current, is_generation_name,
    live_generation_name, live_partition_rows, load_deleted_state, load_updated_state,
    next_generation_name, resolve_storage_dir, sync_dir, updated_patch_file_name, CompressionPlan,
    DeletedState, LayoutDesc, UpdatedState, DELETED_POINTER_FILE, UPDATED_POINTER_FILE,
};
use crate::types::ColumnDef;

#[allow(dead_code)]
static VACUUM_FAULT_POINT: AtomicU32 = AtomicU32::new(0);

/// Arm a one-shot fault at checkpoint `point` (0 = disarmed):
/// 1 = after staging dir creation, 2 = after columns written,
/// 3 = after `.parted`/manifest sync (before flip),
/// 4 = after the `CURRENT` flip (before `.layout`), 5 = before cleanup,
/// 6 = after the generation rename, before the `CURRENT` flip.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_vacuum_fault(point: u32) {
    VACUUM_FAULT_POINT.store(point, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
pub fn vacuum_fault_armed() -> bool {
    VACUUM_FAULT_POINT.load(Ordering::SeqCst) != 0
}

fn fault_checkpoint(point: u32) -> Result<()> {
    #[cfg(any(test, feature = "fault-inject"))]
    {
        if VACUUM_FAULT_POINT.load(Ordering::SeqCst) == point {
            VACUUM_FAULT_POINT.store(0, Ordering::SeqCst);
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                format!("injected vacuum fault at checkpoint {point}"),
            )));
        }
    }
    let _ = point;
    Ok(())
}

/// Identity of the storage state a vacuum build was computed against.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct VacuumFence {
    pub generation: String,
    pub rows: usize,
    pub layout: LayoutDesc,
    pub deleted: Option<Arc<DeletedState>>,
    /// Live UPDATE overlay at fence time (UPDATE design §4.5 twin of
    /// `deleted`): the build bakes these sparse cells into the new
    /// generation, so a concurrent UPDATE publishing a new overlay
    /// mid-build must fence the build out (same-state test below)
    /// instead of being silently dropped by the flip.
    pub updated: Option<Arc<UpdatedState>>,
    pub schema_version: u64,
}

/// Log-position identity of one replicated vacuum (#404 F1): the
/// source layout plus the tombstone/UPDATE overlay identities the
/// survivor rewrite is computed against. Both overlay ids come from
/// earlier log records (the DELETE/UPDATE commits that published
/// the states), so they are identical on every node and cheap to
/// read — deriving a predicted post-vacuum descriptor instead
/// rewrote every survivor column (decode + re-encode when
/// compressed) on the leader under the write gate and again inside
/// apply on every follower.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct VacuumRecordFence {
    pub source_desc: LayoutDesc,
    pub deleted_txid: Option<u64>,
    pub deleted_count: u64,
    pub updated_txid: Option<u64>,
    /// CRC-32C over the tombstone bitmap bytes (the value stored in
    /// the `.deleted` pointer; 0 in whole mode / when absent).
    pub deleted_crc32c: u64,
    /// Patch-file CRC-32C stored in the `.updated` pointer (0 absent).
    pub updated_crc32c: u64,
    /// Post-vacuum parted identity derived from stored offsets +
    /// bitmap (0/0 when no parted index survives: plain raw,
    /// unclustered compressed, or a cluster-column bake).
    pub post_body_rows: u64,
    pub post_parted_crc: u32,
    /// Lowest tombstoned physical position below `snapshot_end`
    /// (`None` when there is no tombstone state to remove). One
    /// word-window pass over the already-loaded bitmap, same
    /// discipline as the post-state derivation below.
    pub deleted_min_pos: Option<u64>,
}

/// Tombstoned rows in `[lo, hi)` by 64-row word windows — one pass
/// over the bitmap range, never a per-slice prefix popcount.
fn deleted_in_range(d: &DeletedState, lo: usize, hi: usize) -> usize {
    let mut count = 0usize;
    let mut start = lo;
    while start < hi {
        let take = (hi - start).min(64);
        let mask = if take >= 64 {
            u64::MAX
        } else {
            (1u64 << take) - 1
        };
        count += (d.deleted_word(start) & mask).count_ones() as usize;
        start += take;
    }
    count
}

/// The [`VacuumRecordFence`] for `root` when there is reclaimable
/// work (tombstones below the live row count, or a live UPDATE
/// overlay to bake); `None` when a vacuum would be a no-op and the
/// leader must log nothing. Reads the layout descriptor and the
/// overlay pointer states only — never a column byte.
pub(crate) fn vacuum_record_fence(
    root: &Path,
    schema: &[ColumnDef],
) -> Result<Option<VacuumRecordFence>> {
    let rows = live_partition_rows(root, schema);
    let source_desc = current_layout_desc(root)?;
    let deleted = load_deleted_state(root, rows as u64)?;
    let updated = load_updated_state(root, rows as u64, schema)?;
    let below = deleted.as_ref().map_or(0, |d| d.deleted_below(rows));
    if below == 0 && updated.is_none() {
        return Ok(None);
    }
    // Stored pointer CRCs (#456): the bitmap CRC is the value the
    // `.deleted` pointer stores over exactly these bitmap bytes
    // (whole mode stores 0 over empty bytes); the patch CRC is the
    // `.updated` pointer's file CRC carried on the loaded state.
    let deleted_crc32c = deleted
        .as_ref()
        .map_or(0, |d| crc32c_fast(&d.bitmap) as u64);
    let updated_crc32c = updated.as_ref().map_or(0, |u| u.file_crc32c as u64);
    // Post-vacuum parted identity from stored metadata only: mirror
    // the build's offsets derivation (survivor_perm) but touch no
    // column byte — one word-window pass over the bitmap slices.
    // A bake patching the cluster column drops the parted index in
    // the build, so it predicts 0/0 here too.
    let (post_body_rows, post_parted_crc) = if cluster_column_patched(root, updated.as_deref()) {
        (0, 0)
    } else {
        let storage = resolve_storage_dir(root);
        match load_parted(&storage, root)? {
            None => (0, 0),
            Some(pi) => {
                let body_rows = pi.body_rows().min(rows);
                let num_symbols = pi.num_symbols();
                let mut offsets = Vec::with_capacity(num_symbols + 2);
                offsets.push(0u64);
                let mut acc: u64 = 0;
                for s in 0..=num_symbols {
                    let lo = pi.offsets()[s] as usize;
                    let hi = (pi.offsets()[s + 1] as usize).min(body_rows);
                    let gone = deleted.as_ref().map_or(0, |d| deleted_in_range(d, lo, hi));
                    acc += (hi - lo - gone) as u64;
                    offsets.push(acc);
                }
                let post = crate::cluster::layout_desc_for_body(
                    root,
                    source_desc.epoch.saturating_add(1),
                    &offsets,
                    acc as usize,
                    0,
                );
                (post.body_rows, post.parted_crc)
            }
        }
    };
    // Lowest tombstoned position (#485): first set bit of the
    // loaded bitmap below `snapshot_end` (whole mode: position 0).
    // `deleted_word` masks bits at/beyond `snapshot_end` to zero.
    let deleted_min_pos = deleted.as_ref().and_then(|d| {
        if d.deleted_count == 0 {
            return None;
        }
        let mut start = 0usize;
        while start < d.snapshot_end {
            let word = d.deleted_word(start);
            if word != 0 {
                return Some((start + word.trailing_zeros() as usize) as u64);
            }
            start += 64;
        }
        None
    });
    Ok(Some(VacuumRecordFence {
        source_desc,
        deleted_txid: deleted.as_ref().map(|d| d.txid),
        deleted_count: deleted.as_ref().map_or(0, |d| d.deleted_count as u64),
        updated_txid: updated.as_ref().map(|u| u.txid),
        deleted_crc32c,
        updated_crc32c,
        post_body_rows,
        post_parted_crc,
        deleted_min_pos,
    }))
}

pub(crate) fn vacuum_fence_of(
    root: &Path,
    schema: &[ColumnDef],
    schema_version: u64,
) -> Result<VacuumFence> {
    let rows = live_partition_rows(root, schema);
    Ok(VacuumFence {
        generation: live_generation_name(root),
        rows,
        layout: current_layout_desc(root)?,
        deleted: load_deleted_state(root, rows as u64)?,
        updated: load_updated_state(root, rows as u64, schema)?,
        schema_version,
    })
}

/// Same-state test: every fence field except `rows` (late appends are
/// tail-merged, mirroring bg_seal).
pub(crate) fn same_state(a: &VacuumFence, b: &VacuumFence) -> bool {
    a.generation == b.generation
        && a.layout == b.layout
        && a.deleted == b.deleted
        && a.updated == b.updated
        && a.schema_version == b.schema_version
}

/// The UPDATE patch for one column of `state`, if any (the bake
/// argument the permuted writers substitute row-by-row).
fn patch_for<'a>(
    state: Option<&'a UpdatedState>,
    def: &ColumnDef,
) -> Option<&'a crate::partition::UpdatedColumnPatch> {
    state.and_then(|s| s.patches.iter().find(|p| p.name == def.name))
}

/// Whether the live overlay patches the partition's cluster
/// (parted-index) column. When it does, the body survivors keep
/// storage order but their cluster values change row-by-row, so
/// the deletion-adjusted OLD symbol slices no longer describe the
/// baked body: publishing them would serve stale slices (a patched
/// row stays in its old symbol's slice and never appears in its
/// new symbol's). The safe publish drops the parted index (the
/// generation goes out unsealed/raw; a later SEAL re-clusters).
fn cluster_column_patched(root: &Path, updated: Option<&UpdatedState>) -> bool {
    let Some(state) = updated else {
        return false;
    };
    crate::attributes::read_cluster(root).is_some_and(|col| state.patches_column(&col))
}

/// (physical rows, tombstoned rows below physical, approx waste bytes).
pub(crate) fn vacuum_waste(root: &Path, schema: &[ColumnDef]) -> Result<(usize, usize, u64)> {
    let rows = live_partition_rows(root, schema);
    let Some(deleted) = load_deleted_state(root, rows as u64)? else {
        return Ok((rows, 0, 0));
    };
    let below = deleted.deleted_below(rows);
    if below == 0 || rows == 0 {
        return Ok((rows, below, 0));
    }
    let storage = resolve_storage_dir(root);
    let mut total: u64 = 0;
    for def in schema {
        if let Ok(m) = fs::metadata(storage.join(crate::types::column_file_name(&def.name))) {
            total += m.len();
        }
        if def.is_var_blob_storage() {
            let blob = crate::types::var_blob_path(
                &storage.join(crate::types::column_file_name(&def.name)),
            );
            if let Ok(m) = fs::metadata(blob) {
                total += m.len();
            }
        }
    }
    // Compressed generations report manifest rows but no raw files;
    // approximate per-row bytes from the encoded payloads instead.
    if total == 0 {
        if let Ok(Some(_plan)) = CompressionPlan::load(&storage, schema) {
            for def in schema {
                if let Ok(m) = fs::metadata(storage.join(crate::compress::cz_file_name(
                    &crate::types::column_file_name(&def.name),
                ))) {
                    total += m.len();
                }
            }
            total = total.max(rows as u64);
        }
    }
    let waste = total * below as u64 / rows as u64;
    Ok((rows, below, waste))
}

/// Auto-vacuum thresholds (design D2): the tombstone fraction must
/// exceed `min_ratio` AND reclaimable bytes must exceed `min_bytes`.
/// The engine default ratio is 1.0 (opt-in only), so this only fires
/// once an operator lowers the ratio (historically >20% >10 MiB).
pub(crate) fn meets_thresholds(
    physical: usize,
    deleted: usize,
    waste_bytes: u64,
    min_ratio: f64,
    min_bytes: u64,
) -> bool {
    physical > 0
        && deleted > 0
        && (deleted as f64 / physical as f64) > min_ratio
        && waste_bytes > min_bytes
}

/// Survivor permutation + recomputed parted offsets for a fence.
/// Returns `(perm, new_offsets, body_survivors, num_symbols)`.
pub(crate) fn survivor_perm(
    rows: usize,
    deleted: Option<&DeletedState>,
    parted: Option<&crate::attributes::PartedIndex>,
) -> (Vec<u32>, Option<Vec<u64>>, usize, usize) {
    let keep = |r: usize| deleted.is_none_or(|d| !d.is_deleted(r));
    let perm: Vec<u32> = (0..rows).filter(|&r| keep(r)).map(|r| r as u32).collect();
    match parted {
        None => (perm, None, 0, 0),
        Some(pi) => {
            let body_rows = pi.body_rows().min(rows);
            let num_symbols = pi.num_symbols();
            let mut offsets = Vec::with_capacity(num_symbols + 2);
            offsets.push(0u64);
            let mut acc: u64 = 0;
            for s in 0..=num_symbols {
                let lo = pi.offsets()[s] as usize;
                let hi = (pi.offsets()[s + 1] as usize).min(body_rows);
                let gone = deleted.map_or(0, |d| d.deleted_below(hi) - d.deleted_below(lo));
                acc += (hi - lo - gone) as u64;
                offsets.push(acc);
            }
            let body_survivors = acc as usize;
            (perm, Some(offsets), body_survivors, num_symbols)
        }
    }
}

fn load_parted(storage: &Path, root: &Path) -> Result<Option<crate::attributes::PartedIndex>> {
    match crate::attributes::read_cluster(root) {
        Some(col) => crate::attributes::PartedIndex::load(storage, &col),
        None => Ok(None),
    }
}

/// A built (not yet published) vacuum generation.
pub(crate) struct BuiltVacuum {
    /// Live storage dir at fence time (cleanup + tail source for raw).
    pub source_storage: PathBuf,
    /// Dir the permuted reads came from (decoded mirror or live).
    pub read_dir: PathBuf,
    pub decoded_dir: Option<PathBuf>,
    pub tmp_dir: PathBuf,
    pub gen_name: String,
    pub fence: VacuumFence,
    pub survivors: usize,
    pub body_survivors: usize,
    /// Descriptor body CRC for the published generation: the
    /// writers' full-body content CRC for a RAW output, the
    /// run-based CRC over the new offsets for a COMPRESSED output
    /// (matching the compressed-generation derivation; see
    /// `crate::cluster::layout_desc_for_body`).
    pub body_crc: u32,
    pub new_offsets: Option<Vec<u64>>,
    pub compressed: bool,
    pub codec_crc: u32,
    /// Rows already tail-merged into `tmp_dir` (fence.rows initially).
    pub tail_merged_to: usize,
}

impl BuiltVacuum {
    /// The layout descriptor this build will publish (epoch+1).
    pub fn out_desc(&self, root: &Path) -> LayoutDesc {
        let epoch = self.fence.layout.epoch.saturating_add(1);
        match &self.new_offsets {
            Some(offsets) => {
                let mut d = crate::cluster::layout_desc_for_body(
                    root,
                    epoch,
                    offsets,
                    self.body_survivors,
                    self.body_crc,
                );
                d.codec_crc = self.codec_crc;
                d
            }
            None => LayoutDesc {
                epoch,
                body_rows: 0,
                parted_crc: 0,
                body_crc: 0,
                codec_crc: self.codec_crc,
            },
        }
    }
}

/// Outcome of one published vacuum.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VacuumOutcome {
    pub rows: usize,
    pub generation: String,
    pub deleted_removed: usize,
    pub elapsed_ms: u64,
    pub already_vacuumed: bool,
    /// Superseded paths (old generation / decoded mirror / legacy
    /// files) the caller must delete AFTER releasing the publish
    /// guards. Deleting them inside the writers guard stalls
    /// INSERTs for the whole unlink sweep; recovery GCs leftovers
    /// if the caller crashes first.
    pub(crate) superseded_cleanup: Vec<PathBuf>,
}

/// Delete superseded paths collected at publish time (dirs and
/// files; best-effort, recovery is the backstop). Each unlink runs
/// under the partition writer guard (#264), acquired per path so a
/// long sweep does not stall appends for its whole duration.
pub(crate) fn run_superseded_cleanup(partition_root: &Path, paths: &[PathBuf]) {
    let entry = crate::partition::writer_guard_entry(partition_root);
    for p in paths {
        let _writer_guard = entry.mutex.lock();
        if p.is_dir() {
            let _ = fs::remove_dir_all(p);
        } else {
            let _ = fs::remove_file(p);
        }
    }
}

/// Build the vacuumed generation for `fence` into `.vacuum-tmp-*`.
/// Lock-free: touches neither `CURRENT` nor the live files.
pub(crate) fn build_vacuum_generation(
    root: &Path,
    schema: &[ColumnDef],
    fence: VacuumFence,
    honor_fault: bool,
) -> Result<BuiltVacuum> {
    // A failed build (e.g. disk-full mid-copy) must not strand its
    // staging/decoded mirrors until the next build or a restart
    // reuses the generation number: discard both here.
    let gen_name = next_generation_name(root);
    let tmp_dir = root.join(format!(".vacuum-tmp-{gen_name}"));
    let decoded_dir = root.join(format!(".vacuum-decoded-{gen_name}"));
    match build_vacuum_generation_inner(root, schema, fence, honor_fault, &gen_name) {
        Ok(built) => Ok(built),
        Err(e) => {
            let _ = fs::remove_dir_all(&tmp_dir);
            let _ = fs::remove_dir_all(&decoded_dir);
            Err(e)
        }
    }
}

fn build_vacuum_generation_inner(
    root: &Path,
    schema: &[ColumnDef],
    fence: VacuumFence,
    honor_fault: bool,
    gen_name: &str,
) -> Result<BuiltVacuum> {
    let storage = resolve_storage_dir(root);
    let compressed = CompressionPlan::load(&storage, schema)?.is_some();

    let (read_dir, decoded_dir) = if compressed {
        let decoded = root.join(format!(".vacuum-decoded-{gen_name}"));
        crate::compression::materialize_decoded_generation(&storage, root, schema, &decoded)?;
        (decoded.clone(), Some(decoded))
    } else {
        (storage.clone(), None)
    };

    let parted = load_parted(&read_dir, root)?;
    let (perm, mut new_offsets, mut body_survivors, num_symbols) =
        survivor_perm(fence.rows, fence.deleted.as_deref(), parted.as_ref());
    // A bake that patches the cluster column invalidates the old
    // symbol slices (see `cluster_column_patched`): drop the parted
    // index instead of publishing stale offsets over baked values.
    if cluster_column_patched(root, fence.updated.as_deref()) {
        new_offsets = None;
        body_survivors = 0;
    }
    let survivors = perm.len();

    let tmp_dir = root.join(format!(".vacuum-tmp-{gen_name}"));
    if tmp_dir.exists() {
        let _ = fs::remove_dir_all(&tmp_dir);
    }
    fs::create_dir_all(&tmp_dir)?;
    if honor_fault {
        fault_checkpoint(1)?;
    }
    // Writers accumulate the full-body content CRC in schema order
    // (raw outputs publish it; compressed outputs publish the
    // run-based CRC instead — see `body_crc` below).
    let mut body_crc_stream = crate::partition::Crc32cStream::new();
    // Issue #560 round 5: fused cluster-column CRC for `.parted`
    // (the cluster column name is resolved up front; the parted
    // file is only saved when offsets exist).
    let vacuum_cluster_col = crate::attributes::read_cluster(root);
    let mut cluster_col_crc = crate::partition::Crc32cParallel4::new(body_survivors as u64 * 4);
    for def in schema {
        // UPDATE bake: a patched row's replacement cell is written
        // instead of its raw base cell (deleted rows are absent from
        // `perm`, so patches on them vanish with their rows). The
        // overlay is GC'd at publish; without this the flip would
        // silently undo every committed update it carried.
        let patch = patch_for(fence.updated.as_deref(), def);
        if def.is_var_blob_storage() {
            crate::cluster::write_permuted_var_column(
                &read_dir,
                def,
                &perm,
                &tmp_dir.join(crate::types::column_file_name(&def.name)),
                &mut body_crc_stream,
                patch,
                body_survivors,
            )?;
        } else {
            // Throttled permuted writes: pace the rewrite in
            // 64K-row chunks with a 2 ms courtesy pause so the
            // burst of copied pages does not stall INSERTs
            // appending to the live generation (release bench
            // gate: INSERT p99 during VACUUM <= 1.1x). Bytes are
            // identical to the unthrottled writer. The pacing
            // floor is ~32M rows/s per column — a background
            // rewrite yielding to foreground appends. (Stronger
            // pacing measured worse: the publish-time tail merge
            // grows with build duration.)
            crate::cluster::write_permuted_column_throttled(
                &read_dir,
                def,
                &perm,
                &tmp_dir.join(crate::types::column_file_name(&def.name)),
                &mut body_crc_stream,
                patch,
                body_survivors,
                64 * 1024,
                std::time::Duration::from_millis(2),
                (def.name == vacuum_cluster_col.as_deref().unwrap_or(""))
                    .then_some(&mut cluster_col_crc),
            )?;
        }
        std::thread::yield_now();
    }
    if honor_fault {
        fault_checkpoint(2)?;
    }
    if let (Some(offsets), Some(col)) = (&new_offsets, crate::attributes::read_cluster(root)) {
        let mut pi =
            crate::attributes::PartedIndex::new(offsets.clone(), body_survivors, num_symbols)
                .ok_or_else(|| {
                    Error::CorruptColumnFile(
                        "internal: vacuum parted offsets failed validation".into(),
                    )
                })?;
        // Issue #560 round 5: stamp the CRC of the body bytes just
        // written (fused into the cluster column's permuted write).
        pi.set_source_crc(cluster_col_crc.finish());
        pi.save(&tmp_dir, &col)?;
    }
    // `.gidx` deliberately NOT copied: rebuilt lazily on first use
    // over the survivor body (filtering preserves grouped order,
    // but a stale index would address pre-vacuum positions).
    let codec_crc = if compressed {
        crate::compression::compress_raw_directory(
            &tmp_dir,
            schema,
            survivors as u64,
            &crate::compress::DEFAULT_SUITE,
        )?
    } else {
        0
    };
    // Published body CRC (see `BuiltVacuum::body_crc`): raw outputs
    // use the writers' content CRC; compressed outputs use the
    // run-based CRC over the new offsets, exactly as the
    // compressed-generation derivation computes it.
    let body_crc = if compressed {
        match &new_offsets {
            Some(offsets) => {
                crate::partition::body_crc(offsets, &crate::partition::dictionary_strings(root))
            }
            None => 0,
        }
    } else {
        body_crc_stream.finish()
    };
    sync_dir(&tmp_dir)?;
    if honor_fault {
        fault_checkpoint(3)?;
    }
    Ok(BuiltVacuum {
        source_storage: storage,
        read_dir,
        decoded_dir,
        tmp_dir,
        gen_name: gen_name.to_string(),
        tail_merged_to: fence.rows,
        fence,
        survivors,
        body_survivors,
        body_crc,
        new_offsets,
        compressed,
        codec_crc,
    })
}

fn fence_changed(root: &Path) -> Error {
    Error::SchemaChanged(format!(
        "partition {} changed during vacuum; retry VACUUM",
        root.display()
    ))
}

/// Publish a built vacuum generation. Callers hold commit →
/// seal_publish → publish_gate → writers guards (short phase).
/// Revalidates the fence, tail-merges late appends, flips CURRENT,
/// writes the epoch+1 layout, GCs pointer+bitmap, cleans up.
pub(crate) fn publish_built_vacuum(
    root: &Path,
    schema: &[ColumnDef],
    mut built: BuiltVacuum,
    honor_fault: bool,
) -> Result<VacuumOutcome> {
    let started = Instant::now();
    // Writer guard (#264) before fence revalidation + tail merge:
    // appends on any handle either landed before the merge (and
    // are merged below) or wait until after the flip. The deferred
    // superseded-unlink sweep re-acquires it per path.
    let _writer_entry = crate::partition::writer_guard_entry(root);
    let _writer_guard = _writer_entry.mutex.lock();
    // Fence revalidation (under the caller's guards).
    let live_rows = live_partition_rows(root, schema);
    let live_layout = current_layout_desc(root)?;
    let live_gen = live_generation_name(root);
    let live_deleted = load_deleted_state(root, live_rows as u64)?;
    let live_updated = load_updated_state(root, live_rows as u64, schema)?;
    if live_gen != built.fence.generation
        || live_layout != built.fence.layout
        || live_deleted != built.fence.deleted
        || live_updated != built.fence.updated
        || live_rows < built.tail_merged_to
    {
        if let Some(d) = &built.decoded_dir {
            let _ = fs::remove_dir_all(d);
        }
        return Err(fence_changed(root));
    }
    // #404 F1: no predicted-descriptor compare at publish. The
    // apply-time fence (source layout + overlay identities from the
    // log) ran before scheduling, and the same-state revalidation
    // above pins the build to its fence; a locally divergent build
    // is caught by the next positional record's full-descriptor
    // check (or open/scrub checksums), not by a prediction here.
    let desc = built.out_desc(root);
    // Tail-merge late appends (raw/open only; compressed = closed).
    let mut out_rows = built.survivors;
    if !built.compressed && live_rows > built.tail_merged_to {
        crate::cluster::merge_tail_into(
            &built.read_dir,
            &built.tmp_dir,
            schema,
            built.tail_merged_to,
            live_rows,
        )?;
        out_rows += live_rows - built.tail_merged_to;
        built.tail_merged_to = live_rows;
        sync_dir(&built.tmp_dir)?;
    }
    let deleted_removed = built
        .fence
        .deleted
        .as_ref()
        .map_or(0, |d| d.deleted_below(built.fence.rows));

    // Descriptor marker inside the generation, fsynced before the
    // flip: a crash after the flip but before the root `.layout`
    // write (fault 4) leaves the intended epoch+1 descriptor in the
    // live generation itself, and recovery heals the root `.layout`
    // from it exactly — no epoch guessing, no stale v2 codec_crc
    // hard-error on a compressed generation.
    desc.write_atomic(&built.tmp_dir)?;
    sync_dir(&built.tmp_dir)?;
    let gen_dir = root.join(&built.gen_name);
    if gen_dir.exists() {
        let _ = fs::remove_dir_all(&gen_dir);
    }
    fs::rename(&built.tmp_dir, &gen_dir)?;
    sync_dir(root)?;
    if honor_fault {
        fault_checkpoint(6)?;
    }
    flip_current(root, &built.gen_name)?;
    if honor_fault {
        fault_checkpoint(4)?;
    }
    desc.write_atomic(root)?;
    if honor_fault {
        fault_checkpoint(5)?;
    }
    // GC any overlay pointer/artifact whose layout binding went stale
    // across the flip (including one published after the fence was
    // captured, so `built.fence.deleted`/`updated` are `None`).
    crate::partition::gc_inert_overlay_artifacts(root, true);
    // GC tombstone pointer + bitmap (the flip made them inert; drop
    // them now so recovery never sees a stale live pointer).
    if let Some(state) = &built.fence.deleted {
        let _ = fs::remove_file(root.join(DELETED_POINTER_FILE));
        if !state.is_whole_mode() {
            let _ = fs::remove_file(root.join(deleted_bitmap_file_name(state.txid)));
        }
    }
    // The flip baked the UPDATE overlay into the body: GC its
    // pointer + patch file (a stale pointer would be inert under
    // the new generation/layout, but recovery/executor loads must
    // never mistake it for a live overlay).
    if let Some(state) = &built.fence.updated {
        let _ = fs::remove_file(root.join(UPDATED_POINTER_FILE));
        let _ = fs::remove_file(root.join(updated_patch_file_name(state.txid)));
    }
    // Superseded-generation cleanup is DEFERRED to the caller
    // (after it releases the publish guards): unlinking the old
    // generation and the decoded mirror under the writers guard
    // stalls concurrent INSERTs for the whole sweep.
    let mut superseded_cleanup: Vec<PathBuf> = Vec::new();
    if let Some(d) = &built.decoded_dir {
        superseded_cleanup.push(d.clone());
    }
    if built.source_storage != gen_dir {
        if is_generation_name(
            built
                .source_storage
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default(),
        ) {
            superseded_cleanup.push(built.source_storage.clone());
        } else {
            superseded_cleanup.extend(legacy_cleanup_paths(root, schema));
        }
    }
    Ok(VacuumOutcome {
        rows: out_rows,
        generation: built.gen_name.clone(),
        deleted_removed,
        elapsed_ms: started.elapsed().as_millis() as u64,
        already_vacuumed: false,
        superseded_cleanup,
    })
}

fn legacy_cleanup_paths(root: &Path, schema: &[ColumnDef]) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    for def in schema {
        paths.push(root.join(crate::types::column_file_name(&def.name)));
        paths.push(crate::types::var_blob_path(
            &root.join(crate::types::column_file_name(&def.name)),
        ));
        paths.push(crate::attributes::GroupIndex::file_path(root, &def.name));
    }
    if let Some(col) = crate::attributes::read_cluster(root) {
        paths.push(crate::attributes::PartedIndex::file_path(root, &col));
    }
    paths
}

/// Synchronous vacuum of one partition directory (standalone Table
/// API + tests). Retries on fence change; a no-op (no epoch bump)
/// when there is nothing to reclaim.
pub fn vacuum_partition_dir(
    root: &Path,
    schema: &[ColumnDef],
    schema_version: u64,
) -> Result<VacuumOutcome> {
    let started = Instant::now();
    for _ in 0..3 {
        let fence = vacuum_fence_of(root, schema, schema_version)?;
        let below = fence
            .deleted
            .as_ref()
            .map_or(0, |d| d.deleted_below(fence.rows));
        // Nothing to reclaim AND no live overlay to bake: a vacuum
        // over an updated-but-not-deleted partition still rewrites
        // (identity survivors) so the overlay is baked and GC'd —
        // VACUUM is the documented way forward from a live overlay
        // short of sealing (UPDATE design §4.5).
        if below == 0 && fence.updated.is_none() {
            return Ok(VacuumOutcome {
                rows: fence.rows,
                generation: fence.generation.clone(),
                deleted_removed: 0,
                elapsed_ms: started.elapsed().as_millis() as u64,
                already_vacuumed: true,
                superseded_cleanup: Vec::new(),
            });
        }
        let built = build_vacuum_generation(root, schema, fence, true)?;
        let tmp_dir = built.tmp_dir.clone();
        let decoded_dir = built.decoded_dir.clone();
        match publish_built_vacuum(root, schema, built, true) {
            Ok(mut o) => {
                o.elapsed_ms = started.elapsed().as_millis() as u64;
                run_superseded_cleanup(root, &o.superseded_cleanup);
                o.superseded_cleanup.clear();
                return Ok(o);
            }
            Err(Error::SchemaChanged(_)) => {
                let _ = fs::remove_dir_all(&tmp_dir);
                if let Some(d) = &decoded_dir {
                    let _ = fs::remove_dir_all(d);
                }
                continue;
            }
            Err(e) => {
                let _ = fs::remove_dir_all(&tmp_dir);
                if let Some(d) = &decoded_dir {
                    let _ = fs::remove_dir_all(d);
                }
                return Err(e);
            }
        }
    }
    Err(fence_changed(root))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::partition::DeletedPointer;
    use crate::types::{ColumnDef, ColumnType};

    /// `set_vacuum_fault` is a process-global one-shot: the vacuum
    /// tests that run a real vacuum must not overlap, or one
    /// consumes the other's armed fault.
    static VACUUM_TEST_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    fn vacuum_test_lock() -> std::sync::MutexGuard<'static, ()> {
        VACUUM_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn schema_ts_sym() -> Vec<ColumnDef> {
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
        ]
    }

    #[test]
    fn survivor_perm_plain_filters_in_storage_order() {
        // bitmap rows {1,3} deleted of 5
        let mut bitmap = vec![0u8; 1];
        bitmap[0] = 0b1010;
        let state = DeletedState {
            txid: 7,
            gen_name: "-".into(),
            layout: LayoutDesc::default(),
            snapshot_end: 5,
            deleted_count: 2,
            bitmap: Arc::from(bitmap.into_boxed_slice()),
        };
        let (perm, offsets, body, _ns) = survivor_perm(5, Some(&state), None);
        assert_eq!(perm, vec![0, 2, 4]);
        assert!(offsets.is_none());
        assert_eq!(body, 0);
    }

    #[test]
    fn survivor_perm_sealed_recomputes_offsets_with_same_span() {
        // 2 symbols + NULL: slices [0,2) sym0, [2,4) sym1, [4,5) NULL.
        let pi = crate::attributes::PartedIndex::new(vec![0, 2, 4, 5], 5, 2).expect("valid");
        let mut bitmap = vec![0u8; 1];
        bitmap[0] = 0b10010; // rows 1 and 4 deleted
        let state = DeletedState {
            txid: 7,
            gen_name: "gen-000001".into(),
            layout: LayoutDesc::default(),
            snapshot_end: 5,
            deleted_count: 2,
            bitmap: Arc::from(bitmap.into_boxed_slice()),
        };
        let (perm, offsets, body, ns) = survivor_perm(5, Some(&state), Some(&pi));
        assert_eq!(perm, vec![0, 2, 3]);
        assert_eq!(offsets.as_deref(), Some(&[0u64, 1, 3, 3][..]));
        assert_eq!(body, 3);
        assert_eq!(ns, 2);
    }

    #[test]
    fn thresholds_require_ratio_and_bytes() {
        assert!(meets_thresholds(
            1000,
            300,
            20 * 1024 * 1024,
            0.2,
            10 * 1024 * 1024
        ));
        assert!(!meets_thresholds(
            1000,
            100,
            20 * 1024 * 1024,
            0.2,
            10 * 1024 * 1024
        ));
        assert!(!meets_thresholds(1000, 999, 1024, 0.2, 10 * 1024 * 1024));
        assert!(!meets_thresholds(0, 0, 0, 0.2, 10 * 1024 * 1024));
    }

    #[test]
    fn vacuum_partition_dir_reclaims_and_is_idempotent() {
        let _g = vacuum_test_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.01.01").join("t");
        fs::create_dir_all(&root).expect("mkdir");
        let schema = schema_ts_sym();
        let mut ts = Vec::new();
        let mut sym = Vec::new();
        for i in 0..5i64 {
            ts.extend_from_slice(&(1000 + i).to_le_bytes());
            sym.extend_from_slice(&(i as u32).to_le_bytes());
        }
        fs::write(root.join("ts"), &ts).expect("write ts");
        fs::write(root.join("sym"), &sym).expect("write sym");
        // Live tombstone: rows 1 and 3 deleted (gen "-", layout default).
        let mut bitmap = vec![0u8; 1];
        bitmap[0] = 0b1010;
        let crc = crate::repl::log::crc32c(&bitmap);
        fs::write(root.join(".del-7.bm"), &bitmap).expect("write bitmap");
        let ptr = DeletedPointer {
            txid: 7,
            gen_name: "-".into(),
            layout: LayoutDesc::default(),
            snapshot_end: 5,
            deleted_count: 2,
            bitmap_len: 1,
            crc32c: crc,
            seq: 0,
        };
        ptr.write_atomic(&root).expect("write pointer");

        let out = vacuum_partition_dir(&root, &schema, 1).expect("vacuum");
        assert_eq!(out.deleted_removed, 2);
        assert_eq!(out.rows, 3);
        assert_eq!(
            fs::metadata(root.join(&out.generation).join("ts"))
                .expect("ts")
                .len(),
            24
        );
        assert!(!root.join(DELETED_POINTER_FILE).exists());
        // Survivor values in storage order: ts 1000,1002,1004.
        let bytes = fs::read(root.join(&out.generation).join("ts")).expect("read");
        let vals: Vec<i64> = bytes
            .as_chunks::<8>()
            .0
            .iter()
            .map(|c| i64::from_le_bytes(*c))
            .collect();
        assert_eq!(vals, vec![1000, 1002, 1004]);
        // Idempotent: second run is a no-op.
        let out2 = vacuum_partition_dir(&root, &schema, 1).expect("vacuum2");
        assert!(out2.already_vacuumed);
        assert_eq!(out2.rows, 3);
    }

    #[test]
    fn vacuum_fault_before_flip_leaves_old_data_intact() {
        let _g = vacuum_test_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("t");
        fs::create_dir_all(&root).expect("mkdir");
        let schema = schema_ts_sym();
        fs::write(
            root.join("ts"),
            (0..4i64)
                .flat_map(|i| (1000 + i).to_le_bytes())
                .collect::<Vec<_>>(),
        )
        .expect("write");
        fs::write(
            root.join("sym"),
            (0..4u32).flat_map(|i| i.to_le_bytes()).collect::<Vec<_>>(),
        )
        .expect("write");
        let mut bitmap = vec![0u8; 1];
        bitmap[0] = 0b0010;
        let crc = crate::repl::log::crc32c(&bitmap);
        fs::write(root.join(".del-9.bm"), &bitmap).expect("write bitmap");
        DeletedPointer {
            txid: 9,
            gen_name: "-".into(),
            layout: LayoutDesc::default(),
            snapshot_end: 4,
            deleted_count: 1,
            bitmap_len: 1,
            crc32c: crc,
            seq: 0,
        }
        .write_atomic(&root)
        .expect("write pointer");
        set_vacuum_fault(3);
        let res = vacuum_partition_dir(&root, &schema, 1);
        assert!(res.is_err(), "injected fault must surface");
        // Old generation untouched: pointer live, all 4 rows present.
        assert!(root.join(DELETED_POINTER_FILE).exists());
        assert_eq!(fs::metadata(root.join("ts")).expect("ts").len(), 32);
    }

    #[test]
    fn vacuum_tail_rows_publish_only_body_prefix_crc() {
        let _g = vacuum_test_lock();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().join("2026.01.01").join("kc");
        fs::create_dir_all(&root).expect("mkdir");
        let schema = schema_ts_sym();
        crate::types::write_schema_file(&root.join(".schema"), &schema).expect("schema");
        let write_cols = |target: &Path, ts: &[i64], sym: &[u32], append: bool| {
            use std::io::Write;
            let mut ts_opts = fs::OpenOptions::new();
            let mut sym_opts = fs::OpenOptions::new();
            for opts in [&mut ts_opts, &mut sym_opts] {
                if append {
                    opts.append(true);
                } else {
                    opts.write(true).create(true).truncate(true);
                }
            }
            let ts_bytes: Vec<u8> = ts.iter().flat_map(|v| v.to_le_bytes()).collect();
            let sym_bytes: Vec<u8> = sym.iter().flat_map(|v| v.to_le_bytes()).collect();
            ts_opts
                .open(target.join("ts"))
                .expect("open ts")
                .write_all(&ts_bytes)
                .expect("write ts");
            sym_opts
                .open(target.join("sym"))
                .expect("open sym")
                .write_all(&sym_bytes)
                .expect("write sym");
        };
        // Sealed body: sym 0 rows ts 10,20 then sym 1 rows ts 40,50.
        write_cols(&root, &[50, 10, 40, 20], &[1, 0, 1, 0], false);
        crate::cluster::seal_partition_dir(&root, &schema, "sym").expect("seal");
        assert_eq!(current_layout_desc(&root).expect("layout").body_rows, 4);
        // Post-seal tail rows: same columns appended past the sealed body.
        let live = resolve_storage_dir(&root);
        write_cols(&live, &[90, 95], &[0, 1], true);
        // Tombstone body row 2 (ts 40), leaving body_survivors=3 while the
        // full survivor permutation has 5 rows (3 body + 2 tail).
        let layout = current_layout_desc(&root).expect("layout");
        let gen_name = live_generation_name(&root);
        let mut bitmap = vec![0u8; 1];
        bitmap[0] = 0b0000_0100;
        let crc = crate::repl::log::crc32c(&bitmap);
        fs::write(root.join(".del-21.bm"), &bitmap).expect("bitmap");
        DeletedPointer {
            txid: 21,
            gen_name,
            layout,
            snapshot_end: 6,
            deleted_count: 1,
            bitmap_len: 1,
            crc32c: crc,
            seq: 0,
        }
        .write_atomic(&root)
        .expect("pointer");
        // #404 F1: the record fence carries only the source layout and
        // the overlay identities — no predicted post-state.
        let fence = vacuum_record_fence(&root, &schema)
            .expect("record fence")
            .expect("reclaimable: 1 tombstone");
        assert_eq!(fence.source_desc, layout);
        assert_eq!(fence.deleted_txid, Some(21));
        assert_eq!(fence.deleted_count, 1);
        assert_eq!(fence.updated_txid, None);
        // #456 stored-CRC fence + post-state identity: the bitmap CRC
        // is the pointer's stored CRC over the one bitmap byte, and
        // the post parted fields describe the 3-survivor body.
        assert_eq!(fence.deleted_crc32c, crc as u64);
        assert_eq!(fence.updated_crc32c, 0);
        assert_eq!(fence.post_body_rows, 3);

        let out = vacuum_partition_dir(&root, &schema, 1).expect("vacuum");
        assert_eq!(out.rows, 5);
        let published = current_layout_desc(&root).expect("published layout");
        assert_eq!(published.epoch, layout.epoch + 1, "epoch+1 at publish");
        assert_eq!(published.body_rows, 3, "3 body survivors");
        assert_eq!(
            fence.post_parted_crc, published.parted_crc,
            "carried post parted_crc must equal the published layout's"
        );
        let live = resolve_storage_dir(&root);
        assert_eq!(
            published.body_crc,
            crate::partition::body_content_crc(&live, &schema, published.body_rows)
                .expect("body crc"),
            "body-crc must hash only the published body prefix, not tail rows"
        );
        let derived = crate::partition::derive_layout_desc(&root).expect("derived layout");
        assert_eq!(derived.body_rows, published.body_rows);
        assert_eq!(derived.body_crc, published.body_crc);
        assert_eq!(derived.parted_crc, published.parted_crc);
        assert!(!root.join(DELETED_POINTER_FILE).exists());
        let ts_bytes = fs::read(live.join("ts")).expect("ts");
        let vals: Vec<i64> = ts_bytes
            .as_chunks::<8>()
            .0
            .iter()
            .map(|c| i64::from_le_bytes(*c))
            .collect();
        assert_eq!(vals, vec![10, 20, 50, 90, 95]);
    }
}
