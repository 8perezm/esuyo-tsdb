//! Symbol-clustered ("parted") sealing (Phase 7a).
//!
//! A clustered table ([`crate::Table`] created with a `CLUSTER BY`
//! symbol column, or a partition converted offline) rewrites each
//! sealed partition's body rows sorted by `(sym, ts)` — symbol id
//! ascending, NULL symbols last, timestamps ascending inside each
//! symbol slice, original storage order breaking ties — so every
//! symbol occupies one contiguous row slice described by a
//! [`PartedIndex`](crate::attributes::PartedIndex).
//!
//! Crash protocol (see <https://tsdb.esuyo.com/docs/model/clustered-partitions/>): the rewritten columns
//! are written to a fresh generation directory, fsynced, then the
//! partition's `CURRENT` marker is atomically flipped (temp file +
//! fsync + rename) to name the new generation. The flip is the
//! single commit point: readers resolving before it see the old
//! layout, after it the new one. A crash before the flip leaves a
//! `.seal-tmp-*` directory that recovery deletes; a crash after it
//! leaves a superseded generation that recovery deletes. The
//! protocol is deterministic: the permutation is a total order
//! `(sym, ts, old_pos)`, so every node sealing the same partition
//! produces byte-identical column and `.parted` files.
//!
//! Rows appended after sealing land in the tail segment
//! `[body_rows, total)` of the same generation's column files and
//! are unioned by the executor; the next seal merges body + tail.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicU32;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use memmap2::Mmap;
use rayon::prelude::*;

use crate::attributes::{self, PartedIndex};
use crate::error::{Error, Result};
use crate::partition::{generation_name, is_generation_name, resolve_storage_dir};
use crate::types::{ColumnDef, ColumnType, Date, SYMBOL_NULL};

/// Serializes generation-flipping seal publishes with snapshot file
/// walks. Inline seals run under `repl_write_lock` (which snapshots
/// also hold), but the background publish runs off the apply path and
/// would otherwise rename/delete generation files mid-snapshot.
/// Order: callers take `repl_write_lock` (if any) BEFORE this guard.
static SEAL_PUBLISH: Mutex<()> = Mutex::new(());

/// Hold across a seal's generation flip and across a snapshot's file
/// walk, so snapshots never observe a half-published generation.
pub(crate) fn seal_publish_guard() -> std::sync::MutexGuard<'static, ()> {
    SEAL_PUBLISH.lock().unwrap_or_else(|e| e.into_inner())
}

/// Non-blocking [`seal_publish_guard`]: `None` while another
/// publisher holds it. advice-382b §3 step 3 try-lock acquisition
/// for deferred-guard DML commits.
pub(crate) fn try_seal_publish_guard() -> Option<std::sync::MutexGuard<'static, ()>> {
    match SEAL_PUBLISH.try_lock() {
        Ok(g) => Some(g),
        Err(std::sync::TryLockError::Poisoned(p)) => Some(p.into_inner()),
        Err(std::sync::TryLockError::WouldBlock) => None,
    }
}

/// Outcome of one partition seal.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SealOutcome {
    /// Partition date (`None` for a bare directory conversion).
    pub date: Option<Date>,
    /// Rows in the clustered body (== total rows at seal time).
    pub rows: usize,
    /// Symbol-id span of the parted index.
    pub symbols: usize,
    /// Generation directory name now live (`gen-000001`, …).
    pub generation: String,
    /// True when the partition already was sealed over exactly
    /// these rows (idempotent no-op, possibly after a crash-retry).
    pub already_sealed: bool,
    /// Wall time of the seal (diagnostics / converter throughput).
    pub elapsed_ms: u64,
}

// ---------------------------------------------------------------------------
// Fault-injection checkpoints (test-only; mirrors the WAL fsync hook)
// ---------------------------------------------------------------------------

#[allow(dead_code)] // read only under cfg(test)/fault-inject
static SEAL_FAULT_POINT: AtomicU32 = AtomicU32::new(0);

/// Arm a one-shot fault at consumer checkpoint `point` (0 = disarmed):
/// 1 = after temp dir creation, 2 = after column files written,
/// 3 = after `.parted` saved (before the `CURRENT` flip),
/// 4 = after the flip (before `.attrs`), 5 = before old-gen cleanup.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_seal_fault(point: u32) {
    SEAL_FAULT_POINT.store(point, std::sync::atomic::Ordering::SeqCst);
}

/// Whether a seal fault is currently armed (test-only).
#[cfg(any(test, feature = "fault-inject"))]
pub fn seal_fault_armed() -> bool {
    SEAL_FAULT_POINT.load(std::sync::atomic::Ordering::SeqCst) != 0
}

fn fault_checkpoint(point: u32) -> Result<()> {
    #[cfg(any(test, feature = "fault-inject"))]
    {
        if SEAL_FAULT_POINT.load(std::sync::atomic::Ordering::SeqCst) == point {
            SEAL_FAULT_POINT.store(0, std::sync::atomic::Ordering::SeqCst);
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                format!("injected seal fault at checkpoint {point}"),
            )));
        }
    }
    let _ = point;
    Ok(())
}

// ---------------------------------------------------------------------------
// Permutation
// ---------------------------------------------------------------------------

/// Compute the clustering permutation for `symbols`/`timestamps`:
/// `perm[new_row] = old_row`, ordered by `(sym_id, ts, old_pos)` with
/// NULL symbols last. Returns `(perm, offsets, num_symbols)` where
/// `offsets` is the parted cumulative table.
pub(crate) fn compute_perm(
    symbols: &[u32],
    timestamps: &[i64],
) -> Result<(Vec<u32>, Vec<u64>, usize)> {
    let rows = symbols.len();
    let timestamps: &[i64] = if timestamps.len() == rows {
        timestamps
    } else {
        &[]
    };
    let mut max_sym: i64 = -1;
    for &s in symbols {
        if s != SYMBOL_NULL && (s as i64) > max_sym {
            max_sym = s as i64;
        }
    }
    let num_symbols = if max_sym < 0 {
        0
    } else {
        ((max_sym as usize) + 1).min(attributes::MAX_DENSE_SYMBOLS)
    };
    let slot_of = |s: u32| {
        if s == SYMBOL_NULL || (s as usize) >= num_symbols {
            num_symbols
        } else {
            s as usize
        }
    };
    // Finding 7: sparse spans use a counting sort instead of one Vec
    // per symbol id (a corrupt huge id must not drive a huge
    // segments allocation). Output is identical to the segment path.
    if num_symbols > rows.saturating_mul(4).max(1 << 20) {
        let mut counts = vec![0u64; num_symbols + 1];
        for &s in symbols {
            counts[slot_of(s)] += 1;
        }
        let mut offsets: Vec<u64> = Vec::with_capacity(num_symbols + 2);
        {
            let mut running: u64 = 0;
            for &c in &counts {
                offsets.push(running);
                running += c;
            }
            offsets.push(running);
        }
        let mut perm: Vec<u32> = vec![0; rows];
        {
            let mut cursors: Vec<usize> = offsets[..=num_symbols]
                .iter()
                .map(|&o| o as usize)
                .collect();
            for (pos, &s) in symbols.iter().enumerate() {
                let slot = slot_of(s);
                perm[cursors[slot]] = attributes::checked_position(pos)?;
                cursors[slot] += 1;
            }
        }
        if !attributes::is_sorted(timestamps) && !timestamps.is_empty() {
            for slot in 0..=num_symbols {
                let range = offsets[slot] as usize..offsets[slot + 1] as usize;
                if range.len() > 1 {
                    perm[range].sort_unstable_by_key(|&p| (timestamps[p as usize], p));
                }
            }
        }
        debug_assert_eq!(perm.len(), rows);
        return Ok((perm, offsets, num_symbols));
    }
    // Segments per symbol id (storage order), NULL segment last.
    let mut segments: Vec<Vec<u32>> = vec![Vec::new(); num_symbols + 1];
    for (pos, &s) in symbols.iter().enumerate() {
        let slot = if s == SYMBOL_NULL || (s as usize) >= num_symbols {
            num_symbols
        } else {
            s as usize
        };
        segments[slot].push(attributes::checked_position(pos)?);
    }
    // Fast path: globally ts-sorted input needs no per-slice sort —
    // storage order inside each slice is already ts ascending.
    let globally_sorted = attributes::is_sorted(timestamps);
    if !globally_sorted && !timestamps.is_empty() {
        segments.par_iter_mut().for_each(|seg| {
            seg.sort_unstable_by_key(|&p| (timestamps[p as usize], p));
        });
    }
    let mut offsets = Vec::with_capacity(num_symbols + 2);
    let mut perm: Vec<u32> = Vec::with_capacity(rows);
    let mut running: u64 = 0;
    for seg in &segments {
        offsets.push(running);
        running += seg.len() as u64;
        perm.extend_from_slice(seg);
    }
    offsets.push(running);
    debug_assert_eq!(perm.len(), rows);
    Ok((perm, offsets, num_symbols))
}

// ---------------------------------------------------------------------------
// Column IO helpers
// ---------------------------------------------------------------------------

/// Map one column file (Phase 7c streaming seal, Bug #19: seal
/// peak RSS must stay bounded at 100M-row partitions instead of
/// materialising whole columns). Returns `None` for a missing or
/// zero-length file (callers treat those rows as zeros, matching
/// the old whole-file read). A present file whose length is not a
/// multiple of `width` is corrupt, exactly as before.
fn map_column(dir: &Path, name: &str, width: usize) -> Result<Option<Mmap>> {
    let path = dir.join(crate::types::column_file_name(name));
    match std::fs::metadata(&path) {
        Ok(meta) => {
            let len = meta.len();
            if len == 0 {
                return Ok(None);
            }
            if width > 0 && !len.is_multiple_of(width as u64) {
                return Err(Error::CorruptColumnFile(format!(
                    "{}: length {} is not a multiple of width {width}",
                    path.display(),
                    len
                )));
            }
            let file = std::fs::File::open(&path)?;
            // SAFETY: the file was just opened read-only and its
            // length checked non-zero and width-aligned; seal
            // callers hold no writers on the source generation.
            let mmap = unsafe { Mmap::map(&file) }.map_err(|e| Error::Mmap(e.to_string()))?;
            Ok(Some(mmap))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(Error::Io(e)),
    }
}

/// Reinterpret mmap bytes as a typed slice (same alignment/length
/// contract as `Partition::cast_slice`).
fn cast_mmap_slice<'a, T>(bytes: &'a [u8], what: &str) -> Result<&'a [T]> {
    let size = std::mem::size_of::<T>();
    debug_assert!(bytes.len().is_multiple_of(size));
    if !(bytes.as_ptr() as usize).is_multiple_of(std::mem::align_of::<T>()) {
        return Err(Error::CorruptColumnFile(format!(
            "{what} mmap base is not aligned for its element type"
        )));
    }
    // SAFETY: byte length is a multiple of the element size
    // (checked by map_column's width validation) and the mmap
    // base is page-aligned, far stricter than any element align.
    Ok(unsafe { std::slice::from_raw_parts(bytes.as_ptr() as *const T, bytes.len() / size) })
}

/// Streaming equivalent of [`compute_perm`] (Phase 7c): identical
/// `(perm, offsets, num_symbols)` for every input, but peak memory
/// is the `u32` permutation plus one mmap at a time instead of
/// materialised symbol/timestamp vectors and per-symbol segment
/// vectors. A two-pass stable counting sort by symbol id puts
/// rows in storage order inside each slice; when the ts column is
/// not globally ascending, each slice is then sorted by
/// `(ts, old_pos)` exactly as the old per-slice sort did (reading
/// ts values for that slice only, through an mmap).
fn compute_perm_streaming(
    storage: &Path,
    cluster_def: &ColumnDef,
    ts_def: Option<&ColumnDef>,
    rows: usize,
    deleted: Option<&crate::partition::DeletedState>,
    updated: Option<&crate::partition::UpdatedState>,
) -> Result<(Vec<u32>, Vec<u64>, usize)> {
    // Vacuum-on-seal (design §9.1): tombstoned rows are filtered
    // out of the permutation input entirely — the sealed body
    // holds survivors only, and the `.parted` index is computed
    // over survivors. Rows at/after the tombstone snapshot are
    // live by definition (`is_deleted` is false there).
    let is_deleted = |row: usize| deleted.is_some_and(|d| d.is_deleted(row));
    let sym_mmap = map_column(storage, &cluster_def.name, cluster_def.width())?;
    let symbols: &[u32] = match &sym_mmap {
        Some(m) => cast_mmap_slice(m, &cluster_def.name)?,
        None => &[],
    };
    let symbols = &symbols[..rows.min(symbols.len())];
    // UPDATE bake (design §4.5): the clustering key is the PATCHED
    // symbol value — a seal permutes post-update values, exactly as
    // if the patch had been written into the column file.
    let patched_symbol = |pos: usize, raw: u32| -> u32 {
        match updated {
            Some(state) => match state.patched_cell(&cluster_def.name, pos as u32) {
                Some(cell) if cell.len() == 4 => {
                    u32::from_le_bytes(cell.try_into().expect("4 bytes"))
                }
                _ => raw,
            },
            None => raw,
        }
    };

    let mut max_sym: i64 = -1;
    for (pos, &raw) in symbols.iter().enumerate() {
        let s = patched_symbol(pos, raw);
        if !is_deleted(pos) && s != SYMBOL_NULL && (s as i64) > max_sym {
            max_sym = s as i64;
        }
    }
    let num_symbols = if max_sym < 0 {
        0
    } else {
        (max_sym as usize + 1).min(attributes::MAX_DENSE_SYMBOLS)
    };

    // Counting pass (extra slot = NULL symbols, last).
    let mut counts: Vec<u64> = vec![0; num_symbols + 1];
    for (pos, &raw) in symbols.iter().enumerate() {
        let s = patched_symbol(pos, raw);
        if is_deleted(pos) {
            continue;
        }
        let slot = if s == SYMBOL_NULL || (s as usize) >= num_symbols {
            num_symbols
        } else {
            s as usize
        };
        counts[slot] += 1;
    }
    let mut offsets: Vec<u64> = Vec::with_capacity(num_symbols + 2);
    {
        let mut running: u64 = 0;
        for &c in &counts {
            offsets.push(running);
            running += c;
        }
        offsets.push(running);
    }

    // Stable fill: storage order within each slice.
    let survivors = offsets[num_symbols + 1] as usize;
    let mut perm: Vec<u32> = vec![0; survivors];
    {
        let mut cursors: Vec<usize> = offsets[..=num_symbols]
            .iter()
            .map(|&o| o as usize)
            .collect();
        for (pos, &raw) in symbols.iter().enumerate() {
            let s = patched_symbol(pos, raw);
            if is_deleted(pos) {
                continue;
            }
            let slot = if s == SYMBOL_NULL || (s as usize) >= num_symbols {
                num_symbols
            } else {
                s as usize
            };
            perm[cursors[slot]] = attributes::checked_position(pos)?;
            cursors[slot] += 1;
        }
    }
    drop(sym_mmap);

    // Per-slice ts sort only when storage is not globally
    // ts-ascending (the usual day-partition case needs nothing:
    // stable counting sort already yields ts-ascending slices).
    if let Some(def) = ts_def {
        if let Some(ts_mmap) = map_column(storage, &def.name, def.width())? {
            let ts_all: &[i64] = cast_mmap_slice(&ts_mmap, &def.name)?;
            if !attributes::is_sorted(ts_all) {
                for slot in 0..=num_symbols {
                    let range = offsets[slot] as usize..offsets[slot + 1] as usize;
                    let seg = &mut perm[range];
                    if seg.len() > 1 {
                        let mut keyed: Vec<(i64, u32)> = seg
                            .iter()
                            .map(|&p| (ts_all.get(p as usize).copied().unwrap_or(0), p))
                            .collect();
                        keyed.sort_unstable();
                        for (dst, &(_, p)) in seg.iter_mut().zip(keyed.iter()) {
                            *dst = p;
                        }
                    }
                }
            }
        }
    }
    Ok((perm, offsets, num_symbols))
}

/// Write one variable numeric column permuted as an `(offsets, blob)`
/// pair (design §5.4). Out-of-range source rows read as NULL, matching
/// the fixed-tier zero-row behaviour of [`write_permuted_column`].
pub(crate) fn write_permuted_var_column(
    storage: &Path,
    def: &ColumnDef,
    perm: &[u32],
    out_path: &Path,
    crc: &mut crate::partition::Crc32cStream,
    patch: Option<&crate::partition::UpdatedColumnPatch>,
    crc_rows: usize,
) -> Result<()> {
    let offsets_path = storage.join(crate::types::column_file_name(&def.name));
    let blob_path = crate::types::var_blob_path(&offsets_path);
    let raw = std::fs::read(&offsets_path).unwrap_or_default();
    if !raw.len().is_multiple_of(8) {
        return Err(Error::CorruptColumnFile(format!(
            "{}: numeric-var offsets length {} is not a multiple of 8",
            offsets_path.display(),
            raw.len()
        )));
    }
    let offsets: Vec<u64> = raw
        .as_chunks::<8>()
        .0
        .iter()
        .map(|c| u64::from_le_bytes(*c))
        .collect();
    let blob = std::fs::read(&blob_path).unwrap_or_default();
    // UPDATE bake: patched rows take their patch record (empty = NULL)
    // instead of the raw blob span.
    let var_patch: std::collections::HashMap<u32, &[u8]> = match patch {
        Some(p) => p.var_records().into_iter().collect(),
        None => std::collections::HashMap::new(),
    };

    let mut out_offsets = Vec::with_capacity((perm.len() + 1) * 8);
    let mut out_blob = Vec::with_capacity(blob.len());
    out_offsets.extend_from_slice(&0u64.to_le_bytes());
    for &old in perm {
        if let Some(rec) = var_patch.get(&old) {
            out_blob.extend_from_slice(rec);
            out_offsets.extend_from_slice(&(out_blob.len() as u64).to_le_bytes());
            continue;
        }
        let old = old as usize;
        let Some(&lo) = offsets.get(old) else {
            // Short/missing source row -> NULL (equal offsets).
            out_offsets.extend_from_slice(&(out_blob.len() as u64).to_le_bytes());
            continue;
        };
        let hi = offsets.get(old + 1).copied().unwrap_or(lo);
        if hi > lo {
            let chunk = blob.get(lo as usize..hi as usize).ok_or_else(|| {
                Error::CorruptColumnFile(format!(
                    "{}: numeric-var span {lo}..{hi} exceeds blob length {}",
                    offsets_path.display(),
                    blob.len()
                ))
            })?;
            // Round 2 (#226): a text dictionary-reference record
            // cannot survive permutation (absolute blob targets), so
            // seal/cluster expands it to its literal target span.
            if def.is_text_var_column() {
                if let Some((target, len)) = crate::types::text_var_ref_parts(chunk) {
                    let t = target as usize;
                    let lit = blob.get(t..t + 1 + len as usize).ok_or_else(|| {
                        Error::CorruptColumnFile(format!(
                            "{}: text-var reference target {t} out of blob",
                            offsets_path.display()
                        ))
                    })?;
                    out_blob.extend_from_slice(lit);
                } else {
                    out_blob.extend_from_slice(chunk);
                }
            } else {
                out_blob.extend_from_slice(chunk);
            }
        }
        out_offsets.extend_from_slice(&(out_blob.len() as u64).to_le_bytes());
    }

    // Body-content CRC segment (see `partition::body_content_crc`):
    // segment length, then offsets bytes, then blob bytes. When a
    // vacuum publishes only the old-body survivor prefix while tail
    // rows follow it in `perm`, hash only that prefix so the
    // descriptor matches the published `body_rows`.
    let crc_rows = crc_rows.min(perm.len());
    let entry_bytes = (crc_rows + 1) * 8;
    let blob_len = u64::from_le_bytes(
        out_offsets[crc_rows * 8..crc_rows * 8 + 8]
            .try_into()
            .expect("offset entry"),
    ) as usize;
    let seg_len = (entry_bytes + blob_len) as u64;
    crc.update(&seg_len.to_le_bytes());
    crc.update(&out_offsets[..entry_bytes]);
    crc.update(&out_blob[..blob_len]);

    // Blob first: offsets become readable only once their records are
    // durable in the new generation.
    let out_blob_path = crate::types::var_blob_path(out_path);
    std::fs::write(&out_blob_path, &out_blob)?;
    std::fs::File::open(&out_blob_path)?.sync_all()?;
    std::fs::write(out_path, &out_offsets)?;
    std::fs::File::open(out_path)?.sync_all()?;
    Ok(())
}

/// Write one column permuted, streaming through an mmap of the
/// source (dropped on return). Missing/short source rows read as
/// zero bytes, matching the old whole-file behaviour.
pub(crate) fn write_permuted_column(
    storage: &Path,
    def: &ColumnDef,
    perm: &[u32],
    out_path: &Path,
    crc: &mut crate::partition::Crc32cStream,
    patch: Option<&crate::partition::UpdatedColumnPatch>,
    crc_rows: usize,
    col_crc: Option<&mut crate::partition::Crc32cParallel4>,
) -> Result<()> {
    write_permuted_column_inner(
        storage,
        def,
        perm,
        out_path,
        crc,
        patch,
        crc_rows,
        1 << 20,
        Duration::ZERO,
        col_crc,
    )
}

/// Throttled variant for background rewrites that must coexist with
/// live INSERTs (vacuum builds): writes in `chunk_rows`-row chunks
/// with a courtesy `pause` between chunks so page-cache writeback
/// and CPU are spread over the build instead of arriving as one
/// burst that stalls concurrent appends (INSERT p99 gate). Output
/// bytes are identical to [`write_permuted_column`] — only the
/// pacing differs. Small permutations pay no pause at all.
pub(crate) fn write_permuted_column_throttled(
    storage: &Path,
    def: &ColumnDef,
    perm: &[u32],
    out_path: &Path,
    crc: &mut crate::partition::Crc32cStream,
    patch: Option<&crate::partition::UpdatedColumnPatch>,
    crc_rows: usize,
    chunk_rows: usize,
    pause: Duration,
    col_crc: Option<&mut crate::partition::Crc32cParallel4>,
) -> Result<()> {
    write_permuted_column_inner(
        storage, def, perm, out_path, crc, patch, crc_rows, chunk_rows, pause, col_crc,
    )
}

fn write_permuted_column_inner(
    storage: &Path,
    def: &ColumnDef,
    perm: &[u32],
    out_path: &Path,
    crc: &mut crate::partition::Crc32cStream,
    patch: Option<&crate::partition::UpdatedColumnPatch>,
    crc_rows: usize,
    chunk_rows: usize,
    pause: Duration,
    mut col_crc: Option<&mut crate::partition::Crc32cParallel4>,
) -> Result<()> {
    let chunk_rows = chunk_rows.max(1);
    let width = def.require_fixed_width()?;
    // Body-content CRC segment header (see
    // `partition::body_content_crc`); row bytes hash as written
    // below. Only the first `crc_rows` output rows enter the CRC:
    // vacuum rewrites tail rows after the published body prefix.
    let crc_rows = crc_rows.min(perm.len());
    crc.update(&((crc_rows * width) as u64).to_le_bytes());
    let mut crc_left = crc_rows;
    let mmap = map_column(storage, &def.name, width)?;
    let file = std::fs::File::create(out_path)?;
    let mut writer = std::io::BufWriter::with_capacity(1 << 20, file.try_clone()?);
    let mut buf: Vec<u8> = Vec::with_capacity(chunk_rows * width);
    let zero_row = vec![0u8; width];
    match &mmap {
        Some(src) => {
            for (i, chunk) in perm.chunks(chunk_rows).enumerate() {
                buf.clear();
                for &old in chunk {
                    // UPDATE bake: a patched row's cell replaces the raw row.
                    if let Some(cell) = patch.and_then(|p| p.patched_cell(old)) {
                        if cell.len() == width {
                            buf.extend_from_slice(cell);
                            continue;
                        }
                    }
                    let at = old as usize * width;
                    match src.get(at..at + width) {
                        Some(row) => buf.extend_from_slice(row),
                        None => buf.extend_from_slice(&zero_row),
                    }
                }
                let take = crc_left.min(chunk.len());
                if take > 0 {
                    crc.update(&buf[..take * width]);
                    if let Some(cc) = col_crc.as_deref_mut() {
                        cc.update(&buf[..take * width]);
                    }
                    crc_left -= take;
                }
                writer.write_all(&buf)?;
                if !pause.is_zero() && (i + 1) * chunk_rows < perm.len() {
                    std::thread::sleep(pause);
                }
            }
        }
        None => {
            buf.clear();
            buf.resize(chunk_rows * width, 0);
            let mut remaining = perm.len();
            while remaining > 0 {
                let n = remaining.min(chunk_rows);
                let take = crc_left.min(n);
                if take > 0 {
                    crc.update(&buf[..take * width]);
                    if let Some(cc) = col_crc.as_deref_mut() {
                        cc.update(&buf[..take * width]);
                    }
                    crc_left -= take;
                }
                writer.write_all(&buf[..n * width])?;
                remaining -= n;
                if !pause.is_zero() && remaining > 0 {
                    std::thread::sleep(pause);
                }
            }
        }
    }
    writer.flush()?;
    file.sync_all()?;
    Ok(())
}

fn fsync_dir(dir: &Path) -> Result<()> {
    // F-10: seal commit points (generation rename, CURRENT flip,
    // temp-dir completion) must surface dir-sync failures instead
    // of swallowing them best-effort.
    crate::partition::sync_dir(dir)
}

fn atomic_write_current(root: &Path, generation: &str) -> Result<()> {
    // Single `CURRENT` mutation helper (#264): delegates to
    // `partition::flip_current`, which takes the per-partition
    // writer guard, certifies checksums (F3), renames, fsyncs and
    // bumps the guard epoch — identical on-disk discipline.
    crate::partition::flip_current(root, generation)
}

/// Next generation number for a partition root (1 for a first seal).
fn next_generation(root: &Path) -> u64 {
    let storage = resolve_storage_dir(root);
    if let Some(name) = storage.file_name().and_then(|n| n.to_str()) {
        if let Some(digits) = name.strip_prefix("gen-") {
            if let Ok(n) = digits.parse::<u64>() {
                return n + 1;
            }
        }
    }
    1
}

/// Layout descriptor for a freshly sealed/vacuumed body (design
/// §4.6): the `.parted` offsets CRC (computed exactly as
/// `current_layout_desc` derives it), the body size, and a
/// caller-supplied body CRC. For a RAW published generation the
/// caller passes the full-body content CRC accumulated by the
/// permuted writers while writing the body (see
/// [`crate::partition::body_content_crc`]; the `.layout`-absent
/// derivation recomputes the identical value from the finished raw
/// generation). Hashing every body byte means any content or
/// within-slice order divergence between nodes records a different
/// descriptor and fences positional operations instead of silently
/// mis-applying them. For a COMPRESSED published generation the
/// caller passes the run-based CRC ([`crate::partition::body_crc`]
/// over the new offsets and present dictionary slots), matching
/// what the derivation computes for compressed generations (whose
/// raw bytes are not directly hashable); unreferenced dictionary
/// entries never enter that hash, so nodes sealing the same
/// logical body record identical descriptors. `root` (partition
/// root, `<data>/<date>/<table>`) is kept for signature symmetry
/// with the derivation helpers; the CRC is fully caller-supplied.
pub(crate) fn layout_desc_for_body(
    _root: &Path,
    epoch: u64,
    offsets: &[u64],
    body_rows: usize,
    body_crc: u32,
) -> crate::partition::LayoutDesc {
    let mut offset_bytes = Vec::with_capacity(offsets.len() * 8);
    for &offset in offsets {
        offset_bytes.extend_from_slice(&offset.to_le_bytes());
    }
    crate::partition::LayoutDesc {
        epoch,
        body_rows: body_rows as u64,
        parted_crc: crate::repl::log::crc32c(&offset_bytes),
        body_crc,
        codec_crc: 0,
    }
}

fn remove_generation_files(root: &Path, schema: &[ColumnDef], cluster_col: &str) {
    for def in schema {
        let _ = std::fs::remove_file(root.join(crate::types::column_file_name(&def.name)));
        let _ = std::fs::remove_file(crate::types::var_blob_path(
            &root.join(crate::types::column_file_name(&def.name)),
        ));
        let _ = std::fs::remove_file(crate::attributes::GroupIndex::file_path(root, &def.name));
    }
    let _ = std::fs::remove_file(PartedIndex::file_path(root, cluster_col));
}

// ---------------------------------------------------------------------------
// Sealing
// ---------------------------------------------------------------------------

/// Seal one partition directory (root = `<root>/<date>/<table>`) by
/// rewriting its live generation clustered by `cluster_col`.
///
/// Idempotent: sealing an already-sealed partition whose body covers
/// every row is a no-op (`already_sealed`). Sealing over a tail
/// (rows appended after a previous seal) merges body + tail into a
/// fresh clustered body.
///
/// The caller must ensure no writer has the partition's files open
/// (writes would land in the old generation). Readers are safe: the
/// `CURRENT` flip is atomic and snapshot handles keep their opened
/// generation.
pub fn seal_partition_dir(
    root: &Path,
    schema: &[ColumnDef],
    cluster_col: &str,
) -> Result<SealOutcome> {
    let started = Instant::now();
    // Serialize the generation flip against snapshot file walks (see
    // `SEAL_PUBLISH`). The expensive permutation below runs while this
    // guard is held, but inline seal already holds the caller's commit
    // lock across the whole operation, so this adds no new contention
    // for the INSERT path.
    let _seal_pub = seal_publish_guard();
    // Writer guard (#264) BEFORE reading the live files: an append
    // to this partition (any handle, replication included) either
    // completes before the seal reads its input or waits until the
    // flip + superseded deletion below are done — no acked row can
    // land in the generation this seal supersedes. Held across the
    // whole build (the seal_publish guard already serializes this
    // path against standalone INSERTs).
    let _writer_entry = crate::partition::writer_guard_entry(root);
    let _writer_guard = _writer_entry.mutex.lock();
    let cluster_def = schema
        .iter()
        .find(|c| c.name == cluster_col)
        .ok_or_else(|| Error::UnknownColumn(cluster_col.to_string()))?;
    if cluster_def.ty != ColumnType::Symbol {
        return Err(Error::ColumnTypeMismatch {
            column: cluster_col.to_string(),
            expected: ColumnType::Symbol,
            found: cluster_def.ty,
        });
    }
    let ts_def = schema.iter().find(|c| c.is_timestamp_column());
    let storage = resolve_storage_dir(root);

    // #307: sealing a partition root that does not exist is a no-op
    // that creates nothing (the caller-facing `Table::seal_partition`
    // and the bg-seal fence apply the same rule to zero-row
    // partitions; this direct-entry guard keeps the low-level
    // builder from materialising a skeleton — `CURRENT` + generation
    // without `.schema` — for a date that holds no data).
    if !root.is_dir() {
        return Ok(SealOutcome {
            date: None,
            rows: 0,
            symbols: 0,
            generation: String::new(),
            already_sealed: true,
            elapsed_ms: 0,
        });
    }

    // Row count (R1): the manifest count for a compressed source
    // generation, otherwise the common column-file length (recovery
    // equalised all columns; a missing file means an empty partition).
    let rows = crate::partition::live_partition_rows(root, schema);

    // Vacuum-on-seal input (design §9.1): a live tombstone
    // pointer bound to the pre-seal generation. Loading validates
    // it (a corrupt live pointer is a hard error here — sealing
    // over it silently would resurrect acked deletions).
    let deleted = crate::partition::load_deleted_state(root, rows as u64)?;
    // UPDATE bake input (design §4.5): a live overlay bound to the
    // pre-seal generation is folded into the sealed body and GC'd
    // after the flip, exactly like tombstones.
    let updated = crate::partition::load_updated_state(root, rows as u64, schema)?;

    // Pre-seal layout epoch for the `.layout` descriptor this seal
    // publishes (design §4.6 single-writer rule): read before any
    // flip so an absent `.layout` derives the OLD body's epoch.
    let prev_layout = crate::partition::current_layout_desc(root)?;

    // Idempotent fast path. With a live tombstone the early-out
    // is wrong (the partition is sealed but full of corpses):
    // fall through and rewrite survivors instead (§9.1).
    if let Some(existing) = PartedIndex::load(&storage, cluster_col)? {
        if existing.body_rows() == rows && deleted.is_none() && updated.is_none() {
            // Heal a crash-interrupted seal: the CURRENT flip already
            // happened (this generation is live and whole) but the
            // final `.attrs` rewrite may not have run (fault between
            // flip and attrs). Rewrite `.attrs` when it does not
            // already describe this clustered body exactly.
            let mut flags = attributes::read_attrs(root).unwrap_or_default();
            let mut heal = attributes::read_cluster(root).as_deref() != Some(cluster_col);
            if let Some(def) = ts_def {
                let non_empty_slices = existing
                    .offsets()
                    .windows(2)
                    .filter(|w| w[1] > w[0])
                    .count();
                let expected = non_empty_slices <= 1;
                if flags.get(&def.name).copied() != Some(expected) {
                    flags.insert(def.name.clone(), expected);
                    heal = true;
                }
            }
            if heal {
                attributes::write_attrs_atomic_cluster(root, &flags, Some(cluster_col))?;
            }
            // Descriptor heal (design §4.6/§8.4.7): a partition sealed
            // before `.layout` existed (or by a crash between flip and
            // descriptor write) gets its derived descriptor persisted
            // — epoch 0, never bumped here, so replay stays idempotent.
            // The body CRC is the derivation's own computation, so the
            // persisted descriptor and a later derivation agree even
            // as the dictionary grows (§1.7.3). A present `.layout`
            // is never touched on this path.
            if crate::partition::LayoutDesc::read_from(root)?.is_none() {
                // Heal with the derivation's own computation over the
                // live generation, so persisted and later-derived
                // descriptors agree (§1.7.3). Compressed generations
                // keep the run-based fallback, exactly as the
                // derivation does.
                let healed_crc = if crate::compression::generation_is_compressed(&storage) {
                    crate::partition::body_crc(
                        existing.offsets(),
                        &crate::partition::dictionary_strings(root),
                    )
                } else {
                    crate::partition::body_content_crc(
                        &storage,
                        schema,
                        existing.body_rows() as u64,
                    )?
                };
                let desc = layout_desc_for_body(
                    root,
                    0,
                    existing.offsets(),
                    existing.body_rows(),
                    healed_crc,
                );
                desc.write_atomic(root)?;
            }
            let generation = storage
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default()
                .to_string();
            return Ok(SealOutcome {
                date: None,
                rows,
                symbols: existing.num_symbols(),
                generation,
                already_sealed: true,
                elapsed_ms: started.elapsed().as_millis() as u64,
            });
        }
    }

    // Streaming permutation (Bug #19): counting sort over an mmap
    // of the symbol column; the ts column is only touched when it
    // is not globally ascending. Peak memory is the permutation
    // itself plus one column mmap at a time.
    // A compressed source generation has no raw column files for the
    // streaming permute to read: materialise a decoded raw mirror
    // (cleaned up below; recovery GCs `.seal-decoded-*` leftovers)
    // and permute from it. The sealed output generation is raw.
    let decoded_mirror: Option<PathBuf> = if crate::compression::generation_is_compressed(&storage)
    {
        let mirror = root.join(format!(
            ".seal-decoded-{}",
            crate::partition::next_generation_name(root)
        ));
        crate::compression::materialize_decoded_generation(&storage, root, schema, &mirror)?;
        Some(mirror)
    } else {
        None
    };
    let source_storage = decoded_mirror.clone().unwrap_or_else(|| storage.clone());
    let (perm, offsets, num_symbols) = compute_perm_streaming(
        &source_storage,
        cluster_def,
        ts_def,
        rows,
        deleted.as_deref(),
        updated.as_deref(),
    )?;
    let survivors = perm.len();

    let gen_n = next_generation(root);
    let generation = generation_name(gen_n);
    let tmp_dir: PathBuf = root.join(format!(".seal-tmp-{generation}"));
    if tmp_dir.exists() {
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }
    std::fs::create_dir_all(&tmp_dir)?;
    fault_checkpoint(1)?;

    // Rewrite every column permuted; drop stale grouped indexes
    // (executor uses slices on clustered partitions; a `.gidx` is
    // rebuilt lazily by `Partition::group_index` when needed). The
    // writers accumulate the body-content CRC in schema order.
    let mut body_crc_stream = crate::partition::Crc32cStream::new();
    // Issue #560 round 5: the cluster column's own CRC is fused
    // into its permuted write (the stamp `.parted` carries),
    // avoiding a separate readback pass over the written column.
    let mut cluster_col_crc = crate::partition::Crc32cParallel4::new(perm.len() as u64 * 4);
    for def in schema {
        let patch = updated
            .as_deref()
            .and_then(|s| s.patches.iter().find(|p| p.name == def.name));
        if def.is_var_blob_storage() {
            write_permuted_var_column(
                &source_storage,
                def,
                &perm,
                &tmp_dir.join(crate::types::column_file_name(&def.name)),
                &mut body_crc_stream,
                patch,
                perm.len(),
            )?;
        } else {
            write_permuted_column(
                &source_storage,
                def,
                &perm,
                &tmp_dir.join(crate::types::column_file_name(&def.name)),
                &mut body_crc_stream,
                patch,
                perm.len(),
                (def.name == cluster_col).then_some(&mut cluster_col_crc),
            )?;
        }
    }
    if let Some(mirror) = &decoded_mirror {
        let _ = std::fs::remove_dir_all(mirror);
    }
    fault_checkpoint(2)?;

    let mut parted =
        PartedIndex::new(offsets.clone(), survivors, num_symbols).ok_or_else(|| {
            Error::CorruptColumnFile("internal: parted offsets failed validation".to_string())
        })?;
    // Issue #560 round 5: stamp the CRC of the body bytes just
    // written (fused into the cluster column's permuted write),
    // so the serving/recovery gates can verify this file against
    // the live column wherever it came from.
    parted.set_source_crc(cluster_col_crc.finish());
    parted.save(&tmp_dir, cluster_col)?;
    fsync_dir(&tmp_dir)?;
    fault_checkpoint(3)?;
    // Commit-point completeness gate (see `validate_sealed_generation`).
    validate_sealed_generation(&tmp_dir, schema, cluster_col, survivors, true)?;

    // Descriptor marker inside the generation (vacuum-publish
    // pattern): fsynced before the flip, it names the intended
    // epoch+1 descriptor exactly, so recovery can complete a torn
    // publish (kill between the CURRENT flip and the root
    // `.layout` write) deterministically — including when the new
    // body is byte-identical to the previous generation's, where
    // no descriptor mismatch exists to detect the tear by. The
    // root `.layout` below is the same descriptor.
    let desc = layout_desc_for_body(
        root,
        prev_layout.epoch + 1,
        &offsets,
        survivors,
        body_crc_stream.finish(),
    );
    desc.write_atomic(&tmp_dir)?;
    fsync_dir(&tmp_dir)?;

    // Invalidate `.attrs` BEFORE the CURRENT flip: a crash after the
    // flip but before the final `.attrs` rewrite below must never
    // leave the previous generation's attrs describing the new
    // clustered body (stale `sorted ts 1` made range queries
    // binary-search the permuted column and miss rows). Writing
    // `sorted = 0` with no cluster line first is conservative for
    // BOTH generations — the old generation merely loses its fast
    // path, the new one cannot be mis-pruned — and the final rewrite
    // after the flip restores the exact flag + cluster line.
    // Recovery additionally heals the cluster line from the live
    // generation's `.parted` file (see `recover_partition_dir`).
    {
        let mut pre_flags = attributes::read_attrs(root).unwrap_or_default();
        if let Some(def) = ts_def {
            pre_flags.insert(def.name.clone(), false);
        }
        attributes::write_attrs_atomic_cluster(root, &pre_flags, None)?;
    }

    // Commit: move the generation into place, then flip CURRENT.
    let gen_dir = root.join(&generation);
    if gen_dir.exists() {
        // Leftover from a crash after an earlier flip attempt with
        // the same number; it is not live (CURRENT does not name
        // it, or we'd have taken the idempotent path), so replace.
        let _ = std::fs::remove_dir_all(&gen_dir);
    }
    std::fs::rename(&tmp_dir, &gen_dir)?;
    fsync_dir(root)?;
    atomic_write_current(root, &generation)?;
    fault_checkpoint(4)?;

    // `.attrs`: cluster line + exact global sorted flag of the new
    // body (recompute over the permuted ts order cheaply by
    // re-reading is avoided — the flag is false unless the body is
    // trivially globally sorted: single non-empty slice whose rows
    // were ts-sorted, which the per-slice sort guarantees; compute
    // exactly from offsets + a permuted-ts scan is O(rows) but we
    // dropped ts; use the slice-triviality rule).
    let mut flags = attributes::read_attrs(root).unwrap_or_default();
    if let Some(def) = ts_def {
        let non_empty_slices = offsets.windows(2).filter(|w| w[1] > w[0]).count();
        flags.insert(def.name.clone(), non_empty_slices <= 1);
    }
    attributes::write_attrs_atomic_cluster(root, &flags, Some(cluster_col))?;

    // Layout descriptor (design §4.6 single-writer rule): publish the
    // new epoch beside the flip that changed row positions, so every
    // node applying this seal — logged, in replicated mode — records
    // the identical descriptor and a diverged node is detectable by
    // the DELETE fence instead of silently mis-applying positions.
    // Written after the flip: a crash before it leaves the previous
    // root descriptor, which recovery heals exactly from the
    // generation's fsynced marker above (never a guessed
    // descriptor, never wrong rows).
    desc.write_atomic(root)?;
    fault_checkpoint(5)?;
    // GC any overlay pointer/artifact whose layout binding went stale
    // across the flip (including one published after this seal loaded
    // its inputs, so `deleted`/`updated` above are `None`).
    crate::partition::gc_inert_overlay_artifacts(root, true);

    // Best-effort cleanup of the superseded generation. On Windows
    // files still mmap'd by live readers resist deletion; they are
    // orphaned and removed by the next recovery pass instead.
    if storage != gen_dir {
        if is_generation_name(
            storage
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default(),
        ) {
            let _ = std::fs::remove_dir_all(&storage);
        } else {
            remove_generation_files(&storage, schema, cluster_col);
        }
    }

    // The flip made the tombstone pointer inert (its bits named
    // pre-seal positions; the rows it deleted never entered the
    // new generation): GC pointer + bitmap (§9.1/§4.5).
    if let Some(state) = &deleted {
        let _ = std::fs::remove_file(root.join(crate::partition::DELETED_POINTER_FILE));
        if !state.is_whole_mode() {
            let _ = std::fs::remove_file(
                root.join(crate::partition::deleted_bitmap_file_name(state.txid)),
            );
        }
    }
    // The flip baked the overlay into the body: GC pointer + patch file.
    if let Some(state) = &updated {
        let _ = std::fs::remove_file(root.join(crate::partition::UPDATED_POINTER_FILE));
        let _ =
            std::fs::remove_file(root.join(crate::partition::updated_patch_file_name(state.txid)));
    }

    Ok(SealOutcome {
        date: None,
        rows: survivors,
        symbols: num_symbols,
        generation,
        already_sealed: false,
        elapsed_ms: started.elapsed().as_millis() as u64,
    })
}

// ---------------------------------------------------------------------------
// Background build / short publish split (bg-seal).
//
// `seal_partition_dir` above still performs the whole operation inline for
// explicit SEAL, the offline converter and crash-recovery callers. The two
// functions below split the exact same work into a *build* (streaming
// permutation + rewrite into a `.seal-tmp-*` directory, no barriers, no
// locks, no CURRENT/.attrs changes) and a *publish* (late-row tail merge +
// atomic CURRENT flip + descriptors). The build runs on the background
// worker; the publish is short and takes only the caller's commit guard.
// Both share the helpers above so the produced bytes are identical to the
// inline path.
// ---------------------------------------------------------------------------

/// A fully built, not-yet-published sealed generation.
pub(crate) struct BuiltGeneration {
    /// Live generation directory the body was read from (superseded
    /// at publish; may later receive late rows merged as a tail).
    pub source_storage: PathBuf,
    /// Decoded raw mirror of a compressed source generation, kept
    /// alive for tail merges and deleted when this struct drops
    /// (publish consumes it, rebuilds drop it, recovery GCs any
    /// `.seal-decoded-*` leftover from a hard kill). `None` for raw
    /// sources, where `source_storage` itself is the read dir.
    pub decoded_dir: Option<PathBuf>,
    /// Physical rows visible in the read source at build time
    /// (manifest rows for a compressed source). A tail merge may
    /// never read past this from a decoded mirror: rows appended
    /// after the mirror was taken are not in it.
    pub source_rows: usize,
    pub tmp_dir: PathBuf,
    pub gen_name: String,
    pub body_rows: usize,
    pub offsets: Vec<u64>,
    pub num_symbols: usize,
    pub prev_epoch: u64,
    pub deleted: Option<std::sync::Arc<crate::partition::DeletedState>>,
    /// Full-body content CRC accumulated by the permuted writers
    /// over the built body rows (see `partition::body_content_crc`).
    pub body_crc: u32,
    /// Live UPDATE overlay at build time (baked into the body; GC'd
    /// at publish like `deleted`).
    pub updated: Option<std::sync::Arc<crate::partition::UpdatedState>>,
}

impl BuiltGeneration {
    /// Directory permuted/tail reads come from: the decoded mirror
    /// for a compressed source, the live generation otherwise.
    pub(crate) fn read_dir(&self) -> &Path {
        self.decoded_dir.as_deref().unwrap_or(&self.source_storage)
    }
}

impl Drop for BuiltGeneration {
    fn drop(&mut self) {
        if let Some(dir) = &self.decoded_dir {
            let _ = std::fs::remove_dir_all(dir);
        }
    }
}

/// Build the sealed generation for the first `target_rows` rows of a
/// partition, streaming into `.seal-tmp-*`. Nothing here takes a lock,
/// touches `CURRENT`, or rewrites `.attrs`: it is safe to run while
/// INSERT/COPY/SELECT use the partition. Peak memory is the `u32`
/// permutation plus one column mmap at a time; peak disk is one extra
/// generation directory.
pub(crate) fn build_sealed_generation(
    root: &Path,
    schema: &[ColumnDef],
    cluster_col: &str,
    target_rows: usize,
    honor_fault: bool,
) -> Result<BuiltGeneration> {
    let cluster_def = schema
        .iter()
        .find(|c| c.name == cluster_col)
        .ok_or_else(|| Error::UnknownColumn(cluster_col.to_string()))?;
    if cluster_def.ty != ColumnType::Symbol {
        return Err(Error::ColumnTypeMismatch {
            column: cluster_col.to_string(),
            expected: ColumnType::Symbol,
            found: cluster_def.ty,
        });
    }
    let ts_def = schema.iter().find(|c| c.is_timestamp_column());
    let storage = resolve_storage_dir(root);
    let gen_name = generation_name(next_generation(root));
    // A compressed source generation has no raw column files for the
    // streaming permute to read: materialise a decoded raw mirror
    // (exactly like `seal_partition_dir`) and build from it. The
    // mirror lives in `BuiltGeneration::decoded_dir`, so tail merges
    // read the same decoded bytes the body was built from; physical
    // rows are the manifest rows (R1), never a file length.
    let plan = crate::partition::CompressionPlan::load(&storage, schema)?;
    let (read_dir, decoded_dir) = match &plan {
        Some(_) => {
            let mirror = root.join(format!(".seal-decoded-{gen_name}"));
            crate::compression::materialize_decoded_generation(&storage, root, schema, &mirror)?;
            (mirror.clone(), Some(mirror))
        }
        None => (storage.clone(), None),
    };
    let physical = match &plan {
        Some(plan) => plan.rows_usize(),
        None => {
            match std::fs::metadata(storage.join(crate::types::column_file_name(&cluster_def.name)))
            {
                Ok(meta) => (meta.len() / cluster_def.width() as u64) as usize,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
                Err(e) => return Err(Error::Io(e)),
            }
        }
    };
    let rows = target_rows.min(physical);
    let deleted = crate::partition::load_deleted_state(root, rows as u64)?;
    let updated = crate::partition::load_updated_state(root, rows as u64, schema)?;
    let prev_layout = crate::partition::current_layout_desc(root)?;
    let (perm, offsets, num_symbols) = compute_perm_streaming(
        &read_dir,
        cluster_def,
        ts_def,
        rows,
        deleted.as_deref(),
        updated.as_deref(),
    )?;
    let body_rows = perm.len();
    let tmp_dir = root.join(format!(".seal-tmp-{gen_name}"));
    if tmp_dir.exists() {
        let _ = std::fs::remove_dir_all(&tmp_dir);
    }
    std::fs::create_dir_all(&tmp_dir)?;
    if honor_fault {
        fault_checkpoint(1)?;
    }
    // The writers accumulate the body-content CRC in schema order.
    let mut body_crc_stream = crate::partition::Crc32cStream::new();
    // Issue #560 round 5: fused cluster-column CRC for `.parted`.
    let mut cluster_col_crc = crate::partition::Crc32cParallel4::new(perm.len() as u64 * 4);
    for def in schema {
        // Variable numeric columns are an (offsets, blob) pair with no
        // fixed width: dispatch exactly like `seal_partition_dir`, or
        // the background build fails deterministically on any table
        // carrying one (`require_fixed_width`).
        let patch = updated
            .as_deref()
            .and_then(|s| s.patches.iter().find(|p| p.name == def.name));
        if def.is_var_blob_storage() {
            write_permuted_var_column(
                &read_dir,
                def,
                &perm,
                &tmp_dir.join(crate::types::column_file_name(&def.name)),
                &mut body_crc_stream,
                patch,
                perm.len(),
            )?;
        } else {
            write_permuted_column(
                &read_dir,
                def,
                &perm,
                &tmp_dir.join(crate::types::column_file_name(&def.name)),
                &mut body_crc_stream,
                patch,
                perm.len(),
                (def.name == cluster_col).then_some(&mut cluster_col_crc),
            )?;
        }
    }
    if honor_fault {
        fault_checkpoint(2)?;
    }
    let mut parted =
        PartedIndex::new(offsets.clone(), body_rows, num_symbols).ok_or_else(|| {
            Error::CorruptColumnFile("internal: parted offsets failed validation".to_string())
        })?;
    // Issue #560 round 5: stamp the CRC of the body bytes just
    // written (fused into the cluster column's permuted write).
    parted.set_source_crc(cluster_col_crc.finish());
    parted.save(&tmp_dir, cluster_col)?;
    fsync_dir(&tmp_dir)?;
    if honor_fault {
        fault_checkpoint(3)?;
    }
    Ok(BuiltGeneration {
        source_storage: storage,
        decoded_dir,
        source_rows: physical,
        tmp_dir,
        gen_name,
        body_rows,
        offsets,
        num_symbols,
        prev_epoch: prev_layout.epoch,
        deleted,
        body_crc: body_crc_stream.finish(),
        updated,
    })
}

/// Append rows `[from_row, to_row)` of `built.source_storage` to the
/// built generation's column files as a post-seal tail. Only used when
/// the build's fence still matches except for extra *appends*: the
/// body stays `[0, body_rows)` under the `.parted` index, so readers
/// union the survivors with these tail rows. This is also the path
/// for tombstoned partitions: the built body already filters the
/// fence's tombstones (all of whose bits address rows `< from_row` —
/// a DELETE computed against a later layout cannot apply before the
/// publish, see the apply barrier), and the tail rows past the fence
/// carry no tombstone bits, so copying them verbatim after the
/// survivor body is exactly the synchronous seal's result. Rebuilding
/// over fence+tail instead would sort the tail into the body on this
/// node while a peer that published first keeps it as tail —
/// timing-dependent bytes.
pub(crate) fn merge_tail(
    built: &BuiltGeneration,
    schema: &[ColumnDef],
    from_row: usize,
    to_row: usize,
) -> Result<()> {
    // A decoded mirror is a snapshot: rows appended to the live
    // generation after it was taken are not in it, and silently
    // skipping them would lose acked rows. Refuse loudly instead;
    // the caller's fence check rebuilds from a fresh fence (a new
    // mirror then includes the rows, or a layout change fences).
    if built.decoded_dir.is_some() && to_row > built.source_rows {
        return Err(Error::CorruptColumnFile(format!(
            "seal tail merge over a compressed source needs rows past the decoded mirror \
             ({} > {}); rebuild required",
            to_row, built.source_rows
        )));
    }
    merge_tail_into(built.read_dir(), &built.tmp_dir, schema, from_row, to_row)
}

/// [`merge_tail`] over explicit directories (vacuum publish reuses it
/// with its decoded/raw source and `.vacuum-tmp-*` staging).
pub(crate) fn merge_tail_into(
    source_storage: &Path,
    tmp_dir: &Path,
    schema: &[ColumnDef],
    from_row: usize,
    to_row: usize,
) -> Result<()> {
    use std::io::{Read, Seek, SeekFrom, Write};
    for def in schema {
        if def.is_var_blob_storage() {
            merge_tail_var_into(source_storage, tmp_dir, def, from_row, to_row)?;
            continue;
        }
        let width = def.require_fixed_width()?;
        let src_path = source_storage.join(crate::types::column_file_name(&def.name));
        let meta = match std::fs::metadata(&src_path) {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(Error::Io(e)),
        };
        let available = (meta.len() / width as u64) as usize;
        let start = (from_row.min(available) * width) as u64;
        let end = (to_row.min(available) * width) as u64;
        if start >= end {
            continue;
        }
        let mut source = std::fs::File::open(&src_path)?;
        source.seek(SeekFrom::Start(start))?;
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(tmp_dir.join(crate::types::column_file_name(&def.name)))?;
        let mut buf = vec![0u8; 1 << 20];
        let mut left = end - start;
        while left > 0 {
            let n = (left as usize).min(buf.len());
            source.read_exact(&mut buf[..n])?;
            file.write_all(&buf[..n])?;
            left -= n as u64;
        }
        file.flush()?;
        file.sync_all()?;
    }
    Ok(())
}

/// Variable-numeric arm of [`merge_tail`]: appends the tail rows'
/// blob bytes to the built generation's blob file and extends its
/// offsets file with rebased entries. The built offsets file ends
/// with the body's total blob length (the offset where tail row
/// `from_row` belongs), so entries for rows `from_row + 1..=to_row`
/// are appended rebased by that total. Streaming/chunked throughout:
/// a large late tail must not load the source blob into memory.
fn merge_tail_var_into(
    source_storage: &Path,
    tmp_dir: &Path,
    def: &ColumnDef,
    from_row: usize,
    to_row: usize,
) -> Result<()> {
    use std::io::{Read, Seek, SeekFrom, Write};
    let src_offsets_path = source_storage.join(crate::types::column_file_name(&def.name));
    let src_blob_path = crate::types::var_blob_path(&src_offsets_path);
    let available = match std::fs::metadata(&src_offsets_path) {
        Ok(m) => ((m.len() / 8) as usize).saturating_sub(1),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(Error::Io(e)),
    };
    let from = from_row.min(available);
    let to = to_row.min(available);
    if from >= to {
        return Ok(());
    }
    let dst_offsets_path = tmp_dir.join(crate::types::column_file_name(&def.name));
    let dst_blob_path = crate::types::var_blob_path(&dst_offsets_path);
    let dst_base = std::fs::metadata(&dst_blob_path).map_or(0, |m| m.len());

    // Text-var tail (#360): a dictionary-reference record carries an
    // ABSOLUTE offset into the SOURCE blob, but the destination blob
    // is the permuted seal/vacuum body followed by this tail — the
    // literal a reference names sits at a different offset (or is not
    // in the copied range at all), so copying the record verbatim
    // either points at the wrong literal (silent wrong TEXT values)
    // or at a non-literal / wrong-length span (torn-record
    // corruption). Expand every reference to its literal record,
    // exactly like `write_permuted_var_column` does for the body;
    // literal and NULL spans copy verbatim. Offsets accumulate over
    // the expanded bytes, blob first then offsets (crash order).
    if def.is_text_var_column() {
        let src_blob_len = std::fs::metadata(&src_blob_path).map_or(0, |m| m.len());
        let mut src_offsets = std::fs::File::open(&src_offsets_path)?;
        src_offsets.seek(SeekFrom::Start(from as u64 * 8))?;
        let read_entry = |file: &mut std::fs::File| -> Result<u64> {
            let mut buf = [0u8; 8];
            file.read_exact(&mut buf)?;
            Ok(u64::from_le_bytes(buf))
        };
        let mut lo = read_entry(&mut src_offsets)?;
        let mut src_blob = std::fs::File::open(&src_blob_path)?;
        let mut dst_blob = std::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(&dst_blob_path)?;
        let mut cur = dst_base;
        let mut entries: Vec<u64> = Vec::with_capacity((to - from) as usize);
        for _ in (from + 1)..=to {
            let hi = read_entry(&mut src_offsets)?;
            if hi < lo || hi > src_blob_len {
                return Err(Error::CorruptColumnFile(format!(
                    "{}: text-var tail span {lo}..{hi} out of blob ({} bytes)",
                    src_offsets_path.display(),
                    src_blob_len
                )));
            }
            if hi > lo {
                let span_len = (hi - lo) as usize;
                let mut span = vec![0u8; span_len];
                src_blob.seek(SeekFrom::Start(lo))?;
                src_blob.read_exact(&mut span)?;
                match crate::types::text_var_ref_parts(&span) {
                    Some((target, len)) => {
                        let t = target as usize;
                        let lit_end = t
                            .checked_add(1)
                            .and_then(|s| s.checked_add(len as usize))
                            .ok_or_else(|| {
                                Error::CorruptColumnFile(format!(
                                    "{}: text-var reference target {t} len {len} overflows",
                                    src_offsets_path.display()
                                ))
                            })?;
                        if lit_end > src_blob_len as usize
                            || src_blob.seek(SeekFrom::Start(t as u64)).is_err()
                        {
                            return Err(Error::CorruptColumnFile(format!(
                                "{}: text-var reference target {t} len {len} out of blob",
                                src_offsets_path.display()
                            )));
                        }
                        let mut lit = vec![0u8; lit_end - t];
                        src_blob.read_exact(&mut lit)?;
                        if lit.first() != Some(&crate::types::TEXT_VAR_TAG) {
                            return Err(Error::CorruptColumnFile(format!(
                                "{}: text-var reference target {t} is not a literal record",
                                src_offsets_path.display()
                            )));
                        }
                        dst_blob.write_all(&lit)?;
                        cur += lit.len() as u64;
                    }
                    None => {
                        dst_blob.write_all(&span)?;
                        cur += span.len() as u64;
                    }
                }
            }
            entries.push(cur);
            lo = hi;
        }
        dst_blob.flush()?;
        dst_blob.sync_all()?;
        drop(dst_blob);
        let dst_offsets = std::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(&dst_offsets_path)?;
        let mut out = std::io::BufWriter::with_capacity(1 << 16, dst_offsets.try_clone()?);
        for entry in &entries {
            out.write_all(&entry.to_le_bytes())?;
        }
        out.flush()?;
        dst_offsets.sync_all()?;
        return Ok(());
    }

    // Source offsets for rows [from, to]: entries from..=to.
    let mut src_offsets = std::fs::File::open(&src_offsets_path)?;
    src_offsets.seek(SeekFrom::Start(from as u64 * 8))?;
    let read_entry = |file: &mut std::fs::File| -> Result<u64> {
        let mut buf = [0u8; 8];
        file.read_exact(&mut buf)?;
        Ok(u64::from_le_bytes(buf))
    };
    let src_base = read_entry(&mut src_offsets)?;
    let src_end = {
        src_offsets.seek(SeekFrom::Start(to as u64 * 8))?;
        read_entry(&mut src_offsets)?
    };

    // Blob bytes first (offsets must not name bytes that are not yet
    // durable in the new generation), then the rebased offset entries.
    if src_end > src_base {
        let mut src_blob = std::fs::File::open(&src_blob_path)?;
        src_blob.seek(SeekFrom::Start(src_base))?;
        let mut dst_blob = std::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(&dst_blob_path)?;
        let mut buf = vec![0u8; 1 << 20];
        let mut left = src_end - src_base;
        while left > 0 {
            let n = (left as usize).min(buf.len());
            src_blob.read_exact(&mut buf[..n])?;
            dst_blob.write_all(&buf[..n])?;
            left -= n as u64;
        }
        dst_blob.flush()?;
        dst_blob.sync_all()?;
    }

    src_offsets.seek(SeekFrom::Start(from as u64 * 8))?;
    let dst_offsets = std::fs::OpenOptions::new()
        .append(true)
        .create(true)
        .open(&dst_offsets_path)?;
    let mut out = std::io::BufWriter::with_capacity(1 << 16, dst_offsets.try_clone()?);
    // Entry `from` is already the built file's last entry (= dst_base);
    // append entries from+1..=to rebased onto dst_base.
    let mut entry = read_entry(&mut src_offsets)?;
    debug_assert_eq!(entry, src_base);
    for _ in (from + 1)..=to {
        entry = read_entry(&mut src_offsets)?;
        let rebased = dst_base + entry.saturating_sub(src_base);
        out.write_all(&rebased.to_le_bytes())?;
    }
    out.flush()?;
    dst_offsets.sync_all()?;
    Ok(())
}

/// Verify a freshly built sealed generation is complete before it is
/// published: every column file (plus the var-numeric blob and the
/// `.parted` index) must exist, and all columns must agree on one
/// common row count — exactly `expected_rows` when `exact`, otherwise
/// at least `expected_rows`.
///
/// Builders write the temp generation file-by-file over an extended
/// window while other threads append/seal concurrently; if anything
/// removes or truncates temp files mid-build (the historical cause:
/// runtime generation cleanup deleting `.seal-tmp-*` under a running
/// build), the build still "succeeds" and would publish a partial
/// generation as live — missing column files beside a nonempty
/// `.layout`, surfacing later as `replication log gap` /
/// `corrupt column file` on unrelated appends. Publishing is the
/// commit point, so completeness is re-checked here, immediately
/// before the rename/flip: an incomplete temp generation fails the
/// seal (background seals retry from a fresh fence) instead of ever
/// becoming `CURRENT`.
///
/// The background publish path passes `exact = false` with a lower
/// bound: late rows may already have been bulk-merged into the temp
/// generation before `publish_built_generation` runs (see bg-seal's
/// bulk tail merge), beyond the under-guard tail this call sees, so
/// the common count can legitimately exceed `expected_rows`. A
/// mid-build wipe still fails: it deletes a suffix of the column
/// files (missing-file error) or leaves the survivors disagreeing
/// with any tail rows re-appended into recreated files.
fn validate_sealed_generation(
    tmp_dir: &Path,
    schema: &[ColumnDef],
    cluster_col: &str,
    expected_rows: usize,
    exact: bool,
) -> Result<()> {
    let mut common_rows: Option<u64> = None;
    for def in schema {
        let path = tmp_dir.join(crate::types::column_file_name(&def.name));
        let meta = std::fs::metadata(&path).map_err(|e| {
            Error::CorruptColumnFile(format!(
                "sealed generation {} is incomplete: missing column file {} ({e})",
                tmp_dir.display(),
                path.display()
            ))
        })?;
        let rows = if def.is_var_blob_storage() {
            let blob_path = crate::types::var_blob_path(&path);
            if !blob_path.is_file() {
                return Err(Error::CorruptColumnFile(format!(
                    "sealed generation {} is incomplete: missing var-numeric blob {}",
                    tmp_dir.display(),
                    blob_path.display()
                )));
            }
            if meta.len() % 8 != 0 || meta.len() < 8 {
                return Err(Error::CorruptColumnFile(format!(
                    "sealed generation {} is incomplete: column {:?} offsets have {} bytes, \
                     not (rows+1)*8",
                    tmp_dir.display(),
                    def.name,
                    meta.len()
                )));
            }
            meta.len() / 8 - 1
        } else {
            let width = def.width() as u64;
            if width == 0 {
                continue;
            }
            if meta.len() % width != 0 {
                return Err(Error::CorruptColumnFile(format!(
                    "sealed generation {} is incomplete: column {:?} has {} bytes, \
                     not a multiple of its width {width}",
                    tmp_dir.display(),
                    def.name,
                    meta.len()
                )));
            }
            meta.len() / width
        };
        match common_rows {
            None => common_rows = Some(rows),
            Some(prev) if prev == rows => {}
            Some(prev) => {
                return Err(Error::CorruptColumnFile(format!(
                    "sealed generation {} is incomplete: column {:?} has {rows} rows, \
                     earlier columns have {prev}",
                    tmp_dir.display(),
                    def.name
                )));
            }
        }
    }
    if let Some(rows) = common_rows {
        let expected = expected_rows as u64;
        let bad = if exact {
            rows != expected
        } else {
            rows < expected
        };
        if bad {
            return Err(Error::CorruptColumnFile(format!(
                "sealed generation {} is incomplete: columns hold {rows} rows, expected {}",
                tmp_dir.display(),
                if exact {
                    format!("exactly {expected}")
                } else {
                    format!("at least {expected}")
                }
            )));
        }
    }
    let parted_path = tmp_dir.join(format!(
        "{}.parted",
        crate::types::column_file_name(cluster_col)
    ));
    if !parted_path.is_file() {
        return Err(Error::CorruptColumnFile(format!(
            "sealed generation {} is incomplete: missing parted index {}",
            tmp_dir.display(),
            parted_path.display()
        )));
    }
    Ok(())
}

/// True when the raw timestamp tail in `path` (rows `[body_rows, total)`)
/// continues the sealed body's non-decreasing order: internally
/// non-decreasing and its first value >= the body's last value. The
/// sealed body itself is sorted by the slice-triviality caller (at most
/// one non-empty parted slice, per-slice ts order), so body+tail is
/// globally sorted iff this holds. Any doubt (missing/short/non-multiple
/// file, unreadable tail) is conservative `false` — a missing claim only
/// loses the fast path, a false claim makes queries miss rows.
pub(crate) fn ts_tail_continues_sorted(path: &Path, body_rows: usize) -> bool {
    use std::io::{Read as _, Seek as _, SeekFrom};
    let Ok(meta) = std::fs::metadata(path) else {
        return body_rows == 0;
    };
    if meta.len() % 8 != 0 {
        return false;
    }
    let total = (meta.len() / 8) as usize;
    if total < body_rows {
        return false;
    }
    if total == body_rows {
        return true;
    }
    let mut f = match std::fs::File::open(path) {
        Ok(f) => f,
        Err(_) => return false,
    };
    let mut prev: Option<i64> = None;
    if body_rows > 0 {
        if f.seek(SeekFrom::Start((body_rows as u64 - 1) * 8)).is_err() {
            return false;
        }
        let mut b = [0u8; 8];
        if f.read_exact(&mut b).is_err() {
            return false;
        }
        prev = Some(i64::from_le_bytes(b));
        if f.seek(SeekFrom::Start(body_rows as u64 * 8)).is_err() {
            return false;
        }
    }
    let mut buf = [0u8; 8];
    for _ in body_rows..total {
        if f.read_exact(&mut buf).is_err() {
            return false;
        }
        let v = i64::from_le_bytes(buf);
        if prev.is_some_and(|p| p > v) {
            return false;
        }
        prev = Some(v);
    }
    true
}

/// Short publish of a built generation: optional late-row tail merge,
/// atomic `CURRENT` flip, descriptor writes and old-generation cleanup.
/// Callers must hold the partition's commit guard so no writer is live.
pub(crate) fn publish_built_generation(
    root: &Path,
    schema: &[ColumnDef],
    cluster_col: &str,
    built: BuiltGeneration,
    tail: Option<(usize, usize)>,
    honor_fault: bool,
) -> Result<SealOutcome> {
    // Writer guard (#264) before the tail merge + flip + superseded
    // deletion: appends on any handle either landed before the
    // merge (and are merged) or wait for the publish to finish.
    let _writer_entry = crate::partition::writer_guard_entry(root);
    let _writer_guard = _writer_entry.mutex.lock();
    let ts_def = schema.iter().find(|c| c.is_timestamp_column());
    // Invalidate `.attrs` before the flip (see seal_partition_dir).
    {
        let mut pre_flags = attributes::read_attrs(root).unwrap_or_default();
        if let Some(def) = ts_def {
            pre_flags.insert(def.name.clone(), false);
        }
        attributes::write_attrs_atomic_cluster(root, &pre_flags, None)?;
    }
    if let Some((from, to)) = tail {
        merge_tail(&built, schema, from, to)?;
    }
    // Commit-point completeness gate (see `validate_sealed_generation`):
    // never rename/flip a temp generation that is missing columns.
    // Lower bound, not exact: the caller may already have bulk-merged
    // late rows into the temp generation beyond this tail.
    let expected_rows = match tail {
        Some((from, to)) => built.body_rows + to.saturating_sub(from),
        None => built.body_rows,
    };
    validate_sealed_generation(&built.tmp_dir, schema, cluster_col, expected_rows, false)?;
    // Descriptor marker inside the generation, fsynced before the
    // flip (see `seal_partition_dir`): recovery completes a torn
    // publish from it exactly. Written after the tail merge so the
    // marker describes the final published body (the merge only
    // appends past `body_rows`, so the descriptor is unaffected,
    // but the ordering keeps marker-after-body absolute).
    let desc = layout_desc_for_body(
        root,
        built.prev_epoch + 1,
        &built.offsets,
        built.body_rows,
        built.body_crc,
    );
    desc.write_atomic(&built.tmp_dir)?;
    fsync_dir(&built.tmp_dir)?;
    let gen_dir = root.join(&built.gen_name);
    if gen_dir.exists() {
        let _ = std::fs::remove_dir_all(&gen_dir);
    }
    std::fs::rename(&built.tmp_dir, &gen_dir)?;
    fsync_dir(root)?;
    atomic_write_current(root, &built.gen_name)?;
    if honor_fault {
        fault_checkpoint(4)?;
    }
    let mut flags = attributes::read_attrs(root).unwrap_or_default();
    if let Some(def) = ts_def {
        // Certify `sorted` over the PUBLISHED generation (body + every
        // merged tail row, bulk-merged by the caller before this
        // publish as well as the `tail` merged above), read from
        // `gen_dir` AFTER the rename: slice-triviality
        // (`non_empty_slices <= 1`) only proves the sealed body, so an
        // out-of-order tail row would otherwise publish a false
        // `sorted ts 1` claim (issue #361; fix/text-var-360's attempt
        // at this site reads `built.tmp_dir` after renaming it away
        // and always writes 0 — #372). The body is sorted by the
        // per-slice order when at most one slice is non-empty, so
        // body+tail is sorted iff the tail continues it
        // (`ts_tail_continues_sorted`); any doubt stays false.
        let non_empty_slices = built.offsets.windows(2).filter(|w| w[1] > w[0]).count();
        let sorted = non_empty_slices <= 1
            && ts_tail_continues_sorted(
                &gen_dir.join(crate::types::column_file_name(&def.name)),
                built.body_rows,
            );
        flags.insert(def.name.clone(), sorted);
    }
    attributes::write_attrs_atomic_cluster(root, &flags, Some(cluster_col))?;
    desc.write_atomic(root)?;
    if honor_fault {
        fault_checkpoint(5)?;
    }
    // GC any overlay pointer/artifact whose layout binding went stale
    // across the flip (including one published after the build loaded
    // its inputs, so `built.deleted`/`built.updated` are `None`).
    crate::partition::gc_inert_overlay_artifacts(root, true);

    let storage = &built.source_storage;
    if *storage != gen_dir {
        if is_generation_name(
            storage
                .file_name()
                .and_then(|n| n.to_str())
                .unwrap_or_default(),
        ) {
            let _ = std::fs::remove_dir_all(storage);
        } else {
            remove_generation_files(storage, schema, cluster_col);
        }
    }
    if let Some(state) = &built.deleted {
        let _ = std::fs::remove_file(root.join(crate::partition::DELETED_POINTER_FILE));
        if !state.is_whole_mode() {
            let _ = std::fs::remove_file(
                root.join(crate::partition::deleted_bitmap_file_name(state.txid)),
            );
        }
    }
    if let Some(state) = &built.updated {
        let _ = std::fs::remove_file(root.join(crate::partition::UPDATED_POINTER_FILE));
        let _ =
            std::fs::remove_file(root.join(crate::partition::updated_patch_file_name(state.txid)));
    }
    Ok(SealOutcome {
        date: None,
        rows: built.body_rows,
        symbols: built.num_symbols,
        generation: built.gen_name.clone(),
        already_sealed: false,
        elapsed_ms: 0,
    })
}

/// Seal every existing partition of the table whose partition root is
/// `table_root` (i.e. `<data-root>/<date>/<table>/…` siblings — pass
/// the table's date-parent layout via `data_root` + `table`):
/// iterates `<data_root>/<YYYY.MM.DD>/<table>` directories in date
/// order and seals each. Used by the offline converter and by
/// `SEAL TABLE` without `FOR DATE`. Returns one outcome per
/// partition, in date order.
pub fn seal_table_dir(
    data_root: &Path,
    table: &str,
    cluster_col: &str,
) -> Result<Vec<SealOutcome>> {
    let mut outcomes = Vec::new();
    let mut dates: Vec<(Date, PathBuf)> = Vec::new();
    for entry in std::fs::read_dir(data_root)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if let Ok(date) = Date::parse(name) {
            let part_root = entry.path().join(table);
            if part_root.is_dir() {
                dates.push((date, part_root));
            }
        }
    }
    dates.sort_by_key(|(d, _)| *d);
    for (date, part_root) in dates {
        let schema_path = part_root.join(".schema");
        if !schema_path.exists() || crate::types::schema_file_is_empty(&schema_path) {
            continue;
        }
        // The empty epoch partition exists for schema durability only:
        // it has no rows to cluster and must not be reported as one.
        if !crate::partition::partition_dir_has_rows(&part_root) {
            continue;
        }
        let schema = crate::types::read_schema_file(&schema_path)?;
        let mut outcome = seal_partition_dir(&part_root, &schema, cluster_col)?;
        outcome.date = Some(date);
        outcomes.push(outcome);
    }
    Ok(outcomes)
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            self.0 = x;
            x.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }
        fn below(&mut self, n: usize) -> usize {
            (self.next() % (n.max(1) as u64)) as usize
        }
    }

    fn write_col(dir: &Path, name: &str, bytes: &[u8]) {
        std::fs::write(dir.join(name), bytes).expect("write col");
    }

    fn le_u32(v: &[u32]) -> Vec<u8> {
        v.iter().flat_map(|x| x.to_le_bytes()).collect()
    }
    fn le_i64(v: &[i64]) -> Vec<u8> {
        v.iter().flat_map(|x| x.to_le_bytes()).collect()
    }
    fn le_f64(v: &[f64]) -> Vec<u8> {
        v.iter().flat_map(|x| x.to_le_bytes()).collect()
    }

    /// The streaming permutation must be byte-identical to the old
    /// materialising `compute_perm` for every shape (sorted,
    /// shuffled, tied and descending ts; NULL symbols; empty).
    #[test]
    fn compute_perm_huge_symbol_id_does_not_abort() {
        // Regression (Finding 7): u32::MAX-1 used to attempt a
        // per-symbol Vec allocation sized by the corrupt id.
        let syms = [u32::MAX - 1, 5, SYMBOL_NULL, 5];
        let (perm, offsets, num_symbols) = compute_perm(&syms, &[]).expect("perm");
        assert_eq!(num_symbols, attributes::MAX_DENSE_SYMBOLS);
        assert_eq!(perm.len(), 4);
        assert_eq!(&perm[offsets[5] as usize..offsets[6] as usize], &[1, 3]);
        assert_eq!(&perm[perm.len() - 2..], &[0, 2]);
    }

    #[test]
    fn streaming_perm_matches_compute_perm_randomized() {
        let schema = [
            ColumnDef::new("ts", ColumnType::Timestamp).unwrap(),
            ColumnDef::new("sym", ColumnType::Symbol).unwrap(),
            ColumnDef::new("px", ColumnType::Float).unwrap(),
        ];
        let sym_def = &schema[1];
        let ts_def = &schema[0];
        let mut rng = Rng(0x5EED_7D00_1234_5678);
        for case in 0..300 {
            let n = [0usize, 1, 2, 17, 257, 1500][case % 6];
            let syms: Vec<u32> = (0..n)
                .map(|_| {
                    if rng.below(7) == 0 {
                        SYMBOL_NULL
                    } else {
                        rng.below(6) as u32
                    }
                })
                .collect();
            let mut tss: Vec<i64> = (0..n).map(|_| (rng.below(40) as i64) * 1000).collect();
            match case % 4 {
                0 => tss.sort_unstable(),
                1 => {} // shuffled values with ties
                2 => tss.reverse(),
                _ => {
                    for (i, t) in tss.iter_mut().enumerate() {
                        *t = i as i64;
                    }
                }
            }
            let dir = tempfile::tempdir().expect("tempdir");
            write_col(dir.path(), "sym", &le_u32(&syms));
            write_col(dir.path(), "ts", &le_i64(&tss));
            let expected = compute_perm(&syms, &tss).expect("perm");
            let got = compute_perm_streaming(dir.path(), sym_def, Some(ts_def), n, None, None)
                .expect("streaming perm");
            assert_eq!(got, expected, "case {case} n={n}");
            // No-ts-column variant: storage order inside slices.
            let got_no_ts = compute_perm_streaming(dir.path(), sym_def, None, n, None, None)
                .expect("streaming perm no ts");
            let expected_no_ts = compute_perm(&syms, &[]).expect("perm");
            assert_eq!(got_no_ts, expected_no_ts, "case {case} no-ts");
        }
    }

    /// Sealed column bytes from the streaming writer must equal
    /// the old permute-by-`compute_perm` output, including after a
    /// late-tail append + re-seal.
    #[test]
    fn streaming_seal_bytes_match_old_permutation_incl_tail_reseal() {
        let schema = [
            ColumnDef::new("ts", ColumnType::Timestamp).unwrap(),
            ColumnDef::new("sym", ColumnType::Symbol).unwrap(),
            ColumnDef::new("px", ColumnType::Float).unwrap(),
        ];
        let mut rng = Rng(42);
        let root = tempfile::tempdir().expect("tempdir");
        let part = root.path().join("2026.01.01").join("t");
        std::fs::create_dir_all(&part).expect("mkdir");
        // Body rows (shuffled ts), then a tail appended post-seal.
        let body: Vec<(i64, u32, f64)> = (0..400)
            .map(|_| {
                (
                    (rng.below(500) as i64) * 1000,
                    if rng.below(9) == 0 {
                        SYMBOL_NULL
                    } else {
                        rng.below(5) as u32
                    },
                    rng.next() as f64 / 1e9,
                )
            })
            .collect();
        let write_rows = |part: &Path, rows: &[(i64, u32, f64)], append: bool| {
            let mut opts = std::fs::OpenOptions::new();
            if append {
                opts.append(true);
            } else {
                opts.create(true).truncate(true);
            }
            opts.write(true);
            for (name, bytes) in [
                ("ts", le_i64(&rows.iter().map(|r| r.0).collect::<Vec<_>>())),
                ("sym", le_u32(&rows.iter().map(|r| r.1).collect::<Vec<_>>())),
                ("px", le_f64(&rows.iter().map(|r| r.2).collect::<Vec<_>>())),
            ] {
                let mut f = opts.open(part.join(name)).expect("open");
                f.write_all(&bytes).expect("write");
            }
        };
        let expected_bytes = |rows: &[(i64, u32, f64)], part: &Path| {
            let (perm, _, _) = compute_perm(
                &rows.iter().map(|r| r.1).collect::<Vec<_>>(),
                &rows.iter().map(|r| r.0).collect::<Vec<_>>(),
            )
            .expect("perm");
            let storage = resolve_storage_dir(part);
            let got_px = std::fs::read(storage.join("px")).expect("sealed px");
            let mut want_px = Vec::new();
            for &old in &perm {
                want_px.extend_from_slice(&rows[old as usize].2.to_le_bytes());
            }
            assert_eq!(got_px, want_px, "sealed px bytes diverge");
            let got_sym = std::fs::read(storage.join("sym")).expect("sealed sym");
            let mut want_sym = Vec::new();
            for &old in &perm {
                want_sym.extend_from_slice(&rows[old as usize].1.to_le_bytes());
            }
            assert_eq!(got_sym, want_sym, "sealed sym bytes diverge");
        };

        write_rows(&part, &body, false);
        let out = seal_partition_dir(&part, &schema, "sym").expect("seal body");
        assert!(!out.already_sealed);
        expected_bytes(&body, &part);

        // Late tail: appends land after the sealed body in the live
        // generation, then a re-seal merges body + tail.
        let tail: Vec<(i64, u32, f64)> = (0..60)
            .map(|_| {
                (
                    (rng.below(500) as i64) * 1000,
                    rng.below(5) as u32,
                    rng.next() as f64 / 1e9,
                )
            })
            .collect();
        let storage = resolve_storage_dir(&part);
        write_rows(&storage, &tail, true);
        let mut all = body.clone();
        all.extend(tail.iter().copied());
        let out = seal_partition_dir(&part, &schema, "sym").expect("re-seal");
        assert!(!out.already_sealed);
        assert_eq!(out.rows, all.len());
        expected_bytes(&all, &part);

        // Idempotent third seal is a no-op.
        let out = seal_partition_dir(&part, &schema, "sym").expect("re-seal again");
        assert!(out.already_sealed);
    }

    /// A clustered seal must permute the offsets/blob pair together so
    /// every row keeps its numeric value and NULL stays NULL (§5.4).
    #[test]
    fn seal_permutes_numeric_var_pair() {
        let schema = [
            ColumnDef::new("ts", ColumnType::Timestamp).unwrap(),
            ColumnDef::new("sym", ColumnType::Symbol).unwrap(),
            ColumnDef::new("n", ColumnType::Numeric).unwrap(),
        ];
        let root = tempfile::tempdir().expect("tempdir");
        let part = root.path().join("2026.01.01").join("t");
        std::fs::create_dir_all(&part).expect("mkdir");

        let syms: Vec<u32> = vec![2, 0, 1, 2, 0];
        let tss: Vec<i64> = vec![5000, 1000, 3000, 2000, 4000];
        let values: Vec<Option<i64>> = vec![Some(11), None, Some(33), Some(44), Some(55)];
        write_col(&part, "ts", &le_i64(&tss));
        write_col(&part, "sym", &le_u32(&syms));

        let mut offsets = vec![0u64];
        let mut blob = Vec::new();
        for v in &values {
            if let Some(x) = v {
                blob.extend_from_slice(&crate::Decimal::from_i64(*x).to_var_blob());
            }
            offsets.push(blob.len() as u64);
        }
        let off_bytes: Vec<u8> = offsets.iter().flat_map(|o| o.to_le_bytes()).collect();
        write_col(&part, "n", &off_bytes);
        write_col(
            &part,
            &crate::types::var_blob_file_name(&crate::types::column_file_name("n")),
            &blob,
        );

        let out = seal_partition_dir(&part, &schema, "sym").expect("seal");
        assert!(!out.already_sealed);
        assert_eq!(out.rows, values.len());

        let (perm, _, _) = compute_perm(&syms, &tss).expect("perm");
        let storage = resolve_storage_dir(&part);
        let raw_offsets = std::fs::read(storage.join("n")).expect("sealed offsets");
        let new_offsets: Vec<u64> = raw_offsets
            .as_chunks::<8>()
            .0
            .iter()
            .map(|c| u64::from_le_bytes(*c))
            .collect();
        let new_blob = std::fs::read(storage.join(crate::types::var_blob_file_name(
            &crate::types::column_file_name("n"),
        )))
        .expect("sealed blob");
        assert_eq!(new_offsets.len(), values.len() + 1);
        assert_eq!(new_offsets[0], 0);
        let got: Vec<Option<String>> = (0..values.len())
            .map(|i| {
                let lo = new_offsets[i] as usize;
                let hi = new_offsets[i + 1] as usize;
                if lo == hi {
                    None
                } else {
                    Some(
                        crate::Decimal::from_var_blob(&new_blob[lo..hi])
                            .expect("decode")
                            .to_display_string(),
                    )
                }
            })
            .collect();
        let want: Vec<Option<String>> = perm
            .iter()
            .map(|&old| values[old as usize].map(|v| v.to_string()))
            .collect();
        assert_eq!(
            got, want,
            "numeric-var values must follow the seal permutation"
        );
    }

    /// Regression (#360): the bg-seal/vacuum tail merge copied
    /// text-var dictionary-reference records verbatim into the built
    /// generation, whose blob layout differs from the source — the
    /// absolute target then named the wrong literal (silent wrong
    /// TEXT values) or a non-exact span (torn-record corruption).
    /// The tail merge must expand references against the SOURCE
    /// blob. N = the 4 tail rows plus 1 corrupt-tail refusal case.
    #[test]
    fn merge_tail_expands_text_var_references() {
        let def = ColumnDef {
            name: "tag".to_string(),
            ty: ColumnType::Symbol,
            id: 0,
            default: None,
            typmod: crate::types::SYMBOL_TEXT_TYPMOD,
        };
        assert!(def.is_text_var_column());
        let schema = [def];
        let root = tempfile::tempdir().expect("tempdir");
        let src = root.path().join("src");
        let dst = root.path().join("dst");
        std::fs::create_dir_all(&src).expect("mkdir src");
        std::fs::create_dir_all(&dst).expect("mkdir dst");

        // Source rows: lit t11, lit t12, lit t9, ref(0,3)->t11,
        // lit t0, NULL, ref(20,2)->t0 (points into the tail itself).
        let mut blob: Vec<u8> = Vec::new();
        let mut offsets: Vec<u64> = vec![0];
        for v in ["t11", "t12", "t9"] {
            crate::types::text_var_encode(Some(v), &mut blob);
            offsets.push(blob.len() as u64);
        }
        crate::types::text_var_encode_ref(0, 3, &mut blob);
        offsets.push(blob.len() as u64);
        crate::types::text_var_encode(Some("t0"), &mut blob);
        offsets.push(blob.len() as u64);
        offsets.push(blob.len() as u64); // NULL row
        let t0_at = offsets[4] as u32;
        crate::types::text_var_encode_ref(t0_at, 2, &mut blob);
        offsets.push(blob.len() as u64);
        write_col(
            &src,
            "tag",
            &offsets
                .iter()
                .flat_map(|o| o.to_le_bytes())
                .collect::<Vec<_>>(),
        );
        write_col(
            &src,
            &crate::types::var_blob_file_name(&crate::types::column_file_name("tag")),
            &blob,
        );

        // Built body: permuted literals t9, t11, t12 (11 bytes).
        let mut dst_blob: Vec<u8> = Vec::new();
        for v in ["t9", "t11", "t12"] {
            crate::types::text_var_encode(Some(v), &mut dst_blob);
        }
        let dst_offsets: Vec<u64> = vec![0, 3, 7, 11];
        write_col(
            &dst,
            "tag",
            &dst_offsets
                .iter()
                .flat_map(|o| o.to_le_bytes())
                .collect::<Vec<_>>(),
        );
        write_col(
            &dst,
            &crate::types::var_blob_file_name(&crate::types::column_file_name("tag")),
            &dst_blob,
        );

        merge_tail_into(&src, &dst, &schema, 3, 7).expect("tail merge");
        let raw_offsets = std::fs::read(dst.join("tag")).expect("dst offsets");
        let new_offsets: Vec<u64> = raw_offsets
            .as_chunks::<8>()
            .0
            .iter()
            .map(|c| u64::from_le_bytes(*c))
            .collect();
        let new_blob = std::fs::read(dst.join(crate::types::var_blob_file_name(
            &crate::types::column_file_name("tag"),
        )))
        .expect("dst blob");
        assert_eq!(
            crate::types::text_var_pair_first_bad_row(&new_offsets, &new_blob),
            None,
            "merged pair must validate (offsets={new_offsets:?}, blob={new_blob:?})"
        );
        let got: Vec<Option<String>> = (0..7)
            .map(|i| {
                let span = &new_blob[new_offsets[i] as usize..new_offsets[i + 1] as usize];
                crate::types::text_var_decode_at(span, &new_blob).expect("decode")
            })
            .collect();
        assert_eq!(
            got,
            vec![
                Some("t9".to_string()),
                Some("t11".to_string()),
                Some("t12".to_string()),
                Some("t11".to_string()),
                Some("t0".to_string()),
                None,
                Some("t0".to_string()),
            ],
            "tail values must survive the merge byte-exact"
        );

        // Negative case: a tail reference past the source blob is a
        // loud refusal, never a verbatim copy.
        let bad_src = root.path().join("badsrc");
        let bad_dst = root.path().join("baddst");
        std::fs::create_dir_all(&bad_src).expect("mkdir badsrc");
        std::fs::create_dir_all(&bad_dst).expect("mkdir baddst");
        let mut bad_blob: Vec<u8> = Vec::new();
        crate::types::text_var_encode(Some("aa"), &mut bad_blob);
        crate::types::text_var_encode_ref(999, 2, &mut bad_blob);
        let bad_offsets: Vec<u64> = vec![0, 3, bad_blob.len() as u64];
        write_col(
            &bad_src,
            "tag",
            &bad_offsets
                .iter()
                .flat_map(|o| o.to_le_bytes())
                .collect::<Vec<_>>(),
        );
        write_col(
            &bad_src,
            &crate::types::var_blob_file_name(&crate::types::column_file_name("tag")),
            &bad_blob,
        );
        write_col(&bad_dst, "tag", &0u64.to_le_bytes());
        write_col(
            &bad_dst,
            &crate::types::var_blob_file_name(&crate::types::column_file_name("tag")),
            &[],
        );
        let err = merge_tail_into(&bad_src, &bad_dst, &schema, 1, 2)
            .expect_err("out-of-blob reference must refuse");
        assert!(
            err.to_string().contains("out of blob"),
            "refusal must name the cause: {err}"
        );
    }

    /// Regression (disk-corruption): a background seal build whose
    /// temp generation lost already-written column files mid-build
    /// (runtime generation cleanup deleting `.seal-tmp-*` under the
    /// running build) used to publish the partial generation as
    /// live. Publish is the commit point: an incomplete temp
    /// generation must fail BEFORE the rename/`CURRENT` flip.
    #[test]
    fn publish_rejects_incomplete_built_generation() {
        let schema = [
            ColumnDef::new("ts", ColumnType::Timestamp).unwrap(),
            ColumnDef::new("sym", ColumnType::Symbol).unwrap(),
            ColumnDef::new("px", ColumnType::Float).unwrap(),
        ];
        let root = tempfile::tempdir().expect("tempdir");
        let part = root.path().join("2026.01.01").join("t");
        std::fs::create_dir_all(&part).expect("mkdir");
        let syms = [2u32, 0, 1, 2, 0];
        let tss = [5000i64, 1000, 3000, 2000, 4000];
        let pxs = [5.0f64, 1.0, 3.0, 2.0, 4.0];
        write_col(&part, "ts", &le_i64(&tss));
        write_col(&part, "sym", &le_u32(&syms));
        write_col(&part, "px", &le_f64(&pxs));

        let built = build_sealed_generation(&part, &schema, "sym", 5, false).expect("build");
        // Simulate the mid-build wipe: an already-written column
        // file of the temp generation disappears before publish.
        std::fs::remove_file(built.tmp_dir.join("px")).expect("wipe built column");

        let err = publish_built_generation(&part, &schema, "sym", built, None, false)
            .expect_err("incomplete built generation must not publish");
        assert!(err.to_string().contains("incomplete"), "{err}");
        // `CURRENT` never flipped and the original body is intact.
        assert!(!part.join("CURRENT").exists(), "no generation may go live");
        assert_eq!(resolve_storage_dir(&part), part);
        assert_eq!(
            std::fs::metadata(part.join("px")).expect("px meta").len(),
            5 * 8,
            "original columns untouched"
        );
    }

    /// Happy path twin: a complete built generation publishes and
    /// flips `CURRENT` (the completeness gate must not false-positive,
    /// including for a var-numeric column pair).
    #[test]
    fn publish_accepts_complete_built_generation() {
        let schema = [
            ColumnDef::new("ts", ColumnType::Timestamp).unwrap(),
            ColumnDef::new("sym", ColumnType::Symbol).unwrap(),
            ColumnDef::new("n", ColumnType::Numeric).unwrap(),
        ];
        let root = tempfile::tempdir().expect("tempdir");
        let part = root.path().join("2026.01.01").join("t");
        std::fs::create_dir_all(&part).expect("mkdir");
        let syms = [2u32, 0, 1, 2, 0];
        let tss = [5000i64, 1000, 3000, 2000, 4000];
        let values: Vec<Option<i64>> = vec![Some(11), None, Some(33), Some(44), Some(55)];
        write_col(&part, "ts", &le_i64(&tss));
        write_col(&part, "sym", &le_u32(&syms));
        let mut offsets = vec![0u64];
        let mut blob = Vec::new();
        for v in &values {
            if let Some(x) = v {
                blob.extend_from_slice(&crate::Decimal::from_i64(*x).to_var_blob());
            }
            offsets.push(blob.len() as u64);
        }
        write_col(
            &part,
            "n",
            &offsets
                .iter()
                .flat_map(|o| o.to_le_bytes())
                .collect::<Vec<_>>(),
        );
        write_col(
            &part,
            &crate::types::var_blob_file_name(&crate::types::column_file_name("n")),
            &blob,
        );

        let built = build_sealed_generation(&part, &schema, "sym", 5, false).expect("build");
        let out = publish_built_generation(&part, &schema, "sym", built, None, false)
            .expect("complete built generation publishes");
        assert_eq!(out.rows, 5);
        let storage = resolve_storage_dir(&part);
        assert_ne!(storage, part, "CURRENT flipped to the new generation");
        assert_eq!(
            std::fs::metadata(storage.join("n")).expect("n meta").len(),
            6 * 8,
            "var-numeric offsets hold rows+1 entries"
        );
    }

    /// Issue #361 (remaining-producer side): the torn-publish heal in
    /// bg_seal certifies `sorted` from the live parted offsets; with a
    /// post-seal tail present it must also cover the tail bytes via
    /// `ts_tail_continues_sorted`. (The publish-site certification in
    /// `publish_built_generation` uses the same predicate.) Direct
    /// cases for the tail predicate:
    /// boundary descent, internal tail descent, in-order tail, no tail,
    /// and doubt (short file) all behave conservatively.
    #[test]
    fn ts_tail_continues_sorted_cases() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("ts");
        let case = |vals: &[i64], body_rows: usize| {
            write_col(dir.path(), "ts", &le_i64(vals));
            ts_tail_continues_sorted(&path, body_rows)
        };
        // Body [1000,2000,3000], tail first value below body last.
        assert!(!case(&[1000, 2000, 3000, 500], 3));
        // In-order tail keeps the claim available.
        assert!(case(&[1000, 2000, 3000, 3000, 4000], 3));
        // Tail internally descending after a valid boundary.
        assert!(!case(&[1000, 3000, 4000, 3500], 1));
        // No tail: trivially continues.
        assert!(case(&[1000, 2000, 3000], 3));
        assert!(case(&[], 0));
        // Doubt: claimed body longer than the file.
        assert!(!case(&[1000, 2000], 3));
        // Empty body with an unsorted tail segment.
        assert!(!case(&[3000, 1000], 0));
        assert!(case(&[1000, 3000], 0));
    }

    /// Issue #361: rows appended after the build fence are merged as a
    /// physical tail by `publish_built_generation` (explicit `tail` or
    /// the earlier bulk merge in bg-seal). The published `.attrs`
    /// sorted claim must cover body + tail: an out-of-order tail row
    /// (ts below the sealed body's last ts) must publish
    /// `sorted ts 0`, an in-order tail must publish `sorted ts 1`
    /// (both directions certified, #372). A false `1` makes offline
    /// verify flag the server's own tree and lets live queries
    /// trusting the claim (binary-search range scans, as-of/window
    /// joins) miss or invent rows.
    #[test]
    fn publish_tail_merge_recomputes_sorted_claim_over_body_and_tail() {
        // (tail_ts, bulk_merge_before_publish, want_sorted)
        let cases: [(i64, bool, bool); 3] =
            [(500, false, false), (500, true, false), (4000, false, true)];
        for (case, &(tail_ts, bulk, want_sorted)) in cases.iter().enumerate() {
            let schema = [
                ColumnDef::new("ts", ColumnType::Timestamp).unwrap(),
                ColumnDef::new("sym", ColumnType::Symbol).unwrap(),
                ColumnDef::new("px", ColumnType::Float).unwrap(),
            ];
            let root = tempfile::tempdir().expect("tempdir");
            let part = root.path().join("2026.01.01").join("t");
            std::fs::create_dir_all(&part).expect("mkdir");
            // One symbol only: the sealed body is a single slice, so the
            // slice-triviality rule alone would claim sorted=true.
            write_col(&part, "ts", &le_i64(&[3000, 1000, 2000]));
            write_col(&part, "sym", &le_u32(&[0, 0, 0]));
            write_col(&part, "px", &le_f64(&[3.0, 1.0, 2.0]));

            let built = build_sealed_generation(&part, &schema, "sym", 3, false).expect("build");
            // Late append lands in the live generation after the fence.
            {
                use std::io::Write as _;
                let mut opts = std::fs::OpenOptions::new();
                opts.append(true).write(true);
                for (name, bytes) in [
                    ("ts", le_i64(&[tail_ts])),
                    ("sym", le_u32(&[0])),
                    ("px", le_f64(&[9.0])),
                ] {
                    let mut f = opts.open(part.join(name)).expect("open tail");
                    f.write_all(&bytes).expect("append tail");
                }
            }
            let tail_arg = if bulk {
                merge_tail(&built, &schema, 3, 4).expect("bulk tail merge");
                None
            } else {
                Some((3usize, 4usize))
            };
            publish_built_generation(&part, &schema, "sym", built, tail_arg, false)
                .expect("publish");

            let storage = resolve_storage_dir(&part);
            let ts_bytes = std::fs::read(storage.join("ts")).expect("published ts");
            let ts: Vec<i64> = ts_bytes
                .as_chunks::<8>()
                .0
                .iter()
                .map(|c| i64::from_le_bytes(*c))
                .collect();
            assert_eq!(ts, vec![1000, 2000, 3000, tail_ts], "case {case}");
            let recorded = attributes::read_attrs(&part)
                .and_then(|f| f.get("ts").copied())
                .expect("sorted flag recorded");
            assert_eq!(
                recorded,
                attributes::is_sorted(&ts),
                "case {case}: .attrs sorted claim must be true of the published \
                 body+tail bytes (ts={ts:?})"
            );
            assert_eq!(recorded, want_sorted, "case {case}");
            let date = Date::parse("2026.01.01").expect("date");
            let partition = crate::partition::Partition::new(
                part.clone(),
                date,
                "t".to_string(),
                schema.to_vec(),
            );
            assert_eq!(
                partition.sorted_attr("ts").expect("sorted_attr"),
                want_sorted,
                "case {case}: live sorted_attr must not claim a false sorted column"
            );
        }
    }

    #[test]
    fn write_permuted_var_column_hashes_only_prefix_rows() {
        let def = ColumnDef::new("n", ColumnType::Numeric).unwrap();
        let root = tempfile::tempdir().expect("tempdir");
        let src = root.path().join("src");
        let out = root.path().join("out");
        std::fs::create_dir_all(&src).expect("mkdir src");
        std::fs::create_dir_all(&out).expect("mkdir out");
        // Row payload sizes: old rows 0..5 are 2,0,3,1,2 bytes.
        let offsets: Vec<u64> = vec![0, 2, 2, 5, 6, 8];
        let blob: Vec<u8> = (0..8u8).collect();
        write_col(
            &src,
            "n",
            &offsets
                .iter()
                .flat_map(|o| o.to_le_bytes())
                .collect::<Vec<_>>(),
        );
        write_col(
            &src,
            &crate::types::var_blob_file_name(&crate::types::column_file_name("n")),
            &blob,
        );
        let perm = [4u32, 1, 2, 0, 3];
        let crc_rows = 3usize;
        let mut crc = crate::partition::Crc32cStream::new();
        write_permuted_var_column(&src, &def, &perm, &out.join("n"), &mut crc, None, crc_rows)
            .expect("write permuted var column");
        assert_eq!(
            crc.finish(),
            crate::partition::body_content_crc(&out, std::slice::from_ref(&def), crc_rows as u64)
                .expect("body crc")
        );
        let out_offsets: Vec<u64> = std::fs::read(out.join("n"))
            .expect("offsets")
            .as_chunks::<8>()
            .0
            .iter()
            .map(|c| u64::from_le_bytes(*c))
            .collect();
        // All five permuted rows are written even though only the first
        // three enter the body-content CRC.
        assert_eq!(out_offsets, vec![0, 2, 2, 5, 7, 8]);
        let out_blob = crate::types::var_blob_path(&out.join("n"));
        assert_eq!(std::fs::read(out_blob).expect("blob").len(), 8);
    }
}
