use super::*;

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
        let count = match fs::metadata(storage.join(crate::types::column_file_name(&def.name))) {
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
        let file_path = storage.join(crate::types::column_file_name(&def.name));
        if def.is_var_blob_storage() {
            let blob_path = crate::types::var_blob_path(&file_path);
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

/// File name of one segment file (`.seg-<txid>--<stem>`, design
/// §2.1) inside a partition root. The column part is the encoded
/// stem, so dotted names cannot forge another column's segment name.
pub(crate) fn seg_file_name(txid: u64, stem: &crate::types::FileStem) -> String {
    format!(".seg-{txid}--{stem}")
}

/// File name of a segment transaction's allocated-start meta file
/// (`.seg-<txid>--start`): the durable record of the start row the
/// commit merge allocated, so crash-mid-merge redo truncates to
/// the same start (§3.2 Segment redo).
pub(crate) fn seg_start_file_name(txid: u64) -> String {
    format!(".seg-{txid}--start")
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
    prepare_new_partition_publish(partition_root, txid, schema)?;
    flip_new_partition(partition_root, txid, schema, expected_rows)
}

/// Phase A of a fanned multi-partition NewPartition publish (#382
/// remainder, follow-up 5): fsync every staging column file + the
/// staging dir, WITHOUT renaming or flipping anything. Fanning
/// this phase across partitions bounds the commit-guard sync
/// depth to one partition's syncs instead of the serial sum;
/// [`flip_new_partition`] then pays only rename + dir sync +
/// CURRENT flip per partition. A staging fsync error (F-05)
/// still aborts BEFORE any rename, leaving staging in place for
/// redo. No-op when staging is already gone (redo states are
/// resolved by the flip phase).
pub(crate) fn prepare_new_partition_publish(
    partition_root: &Path,
    txid: u64,
    schema: &[ColumnDef],
) -> Result<()> {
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
            if let Ok(f) = File::open(staging.join(crate::types::column_file_name(&def.name))) {
                // F-05: propagate — swallowing an EIO here used to
                // rename+flip over unstable bytes and later
                // hard-fail recovery with a wrong diagnosis.
                staging_sync_all(&f)?;
            }
            if def.is_var_blob_storage() {
                let blob_name =
                    crate::types::var_blob_file_name(&crate::types::column_file_name(&def.name));
                if let Ok(f) = File::open(staging.join(&blob_name)) {
                    staging_sync_all(&f)?;
                }
            }
        }
        sync_dir(&staging)?;
    }
    Ok(())
}

/// Phase B of a fanned multi-partition NewPartition publish:
/// rename the (already fsynced, see
/// [`prepare_new_partition_publish`]) staging generation into
/// place and flip `CURRENT`, or resolve the redo states exactly
/// as [`publish_new_partition`] always has. The compression
/// refusal is re-checked here so a flip-only caller can never
/// discard a live compressed generation.
pub(crate) fn flip_new_partition(
    partition_root: &Path,
    txid: u64,
    schema: &[ColumnDef],
    expected_rows: u64,
) -> Result<usize> {
    let staging = partition_root.join(copy_tmp_dir_name(txid));
    if staging.is_dir() {
        let live_storage = resolve_storage_dir(partition_root);
        if CompressionPlan::load(&live_storage, schema)?.is_some_and(|p| p.rows > 0) {
            return Err(Error::Unsupported(
                "cannot publish a new partition generation over a compressed generation".into(),
            ));
        }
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
                    match fs::metadata(path.join(crate::types::column_file_name(&def.name))) {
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
    let seg_path = partition_root.join(seg_file_name(
        txid,
        &crate::types::column_file_name(&def.name),
    ));
    let (seg_sorted, seg_first, _) = scan_ts_sorted_prefix(&seg_path, row_count);
    if !seg_sorted {
        return Some(false);
    }
    if start_row == 0 {
        return Some(true);
    }
    let storage = resolve_storage_dir(partition_root);
    let live_path = storage.join(crate::types::column_file_name(&def.name));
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
/// Deferred-sync twin of the merge-time ts_sorted persist: recompute
/// the flag from the retained segment + prefix and write it back.
/// Called from the fanned sync waves (#382 remainder (b)) when the
/// merge itself ran with `sync_live=false`; segments are retained
/// until the wave completes, so the recomputation is identical.
pub(crate) fn rewrite_merged_ts_sorted(
    partition_root: &Path,
    schema: &[ColumnDef],
    txid: u64,
    start_row: u64,
    row_count: u64,
) -> Result<()> {
    if let Some(sorted) = merged_ts_sorted(partition_root, schema, txid, start_row, row_count) {
        write_merged_ts_sorted(partition_root, schema, sorted)?;
    }
    Ok(())
}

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
pub(super) fn read_var_offsets(path: &Path) -> Result<Vec<u64>> {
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
    let seg_path = partition_root.join(seg_file_name(
        txid,
        &crate::types::column_file_name(&def.name),
    ));
    let seg_blob = crate::types::var_blob_path(&seg_path);
    let live_path = storage.join(crate::types::column_file_name(&def.name));
    let live_blob = crate::types::var_blob_path(&live_path);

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
    let tmp_offsets = partition_root.join(format!(
        ".varmerge-{txid}--{}",
        crate::types::column_file_name(&def.name)
    ));
    let tmp_blob = crate::types::var_blob_path(&tmp_offsets);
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
            let seg = partition_root.join(seg_file_name(
                txid,
                &crate::types::column_file_name(&def.name),
            ));
            let mut seg_full = fs::metadata(&seg).is_ok_and(|m| m.len() == want);
            if seg_full && def.is_var_blob_storage() {
                // The companion blob must hold exactly the bytes the
                // segment's final offset claims.
                let seg_blob = crate::types::var_blob_path(&seg);
                let blob_len = fs::metadata(&seg_blob).map(|m| m.len()).unwrap_or(0);
                seg_full =
                    var_blob_len_at(&seg, &seg_blob, row_count).is_ok_and(|off| off == blob_len);
            }
            let live_len = fs::metadata(storage.join(crate::types::column_file_name(&def.name)))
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
                let seg = partition_root.join(seg_file_name(
                    txid,
                    &crate::types::column_file_name(&def.name),
                ));
                if seg.exists() {
                    if def.is_var_blob_storage() {
                        let seg_blob = crate::types::var_blob_path(&seg);
                        let live_blob = crate::types::var_blob_path(
                            &storage.join(crate::types::column_file_name(&def.name)),
                        );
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
                    rename_replace(
                        &seg,
                        &storage.join(crate::types::column_file_name(&def.name)),
                    )?;
                    on_renamed()?;
                }
            }
            // #382 remainder (b): when the caller defers live syncs
            // (sync_live=false), the ts_sorted persist and dir
            // syncs move to its fanned sync wave (which recomputes
            // the flag from the retained segments) — serial
            // per-partition syncs here grew the commit guard hold
            // linearly with partitions.
            if sync_live {
                if let Some(sorted) = final_sorted {
                    write_merged_ts_sorted(partition_root, schema, sorted)?;
                }
                sync_dir_best_effort(&storage);
                sync_dir_best_effort(partition_root);
            }
            return Ok(());
        }
    }
    for def in schema {
        let seg = partition_root.join(seg_file_name(
            txid,
            &crate::types::column_file_name(&def.name),
        ));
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
        let seg_path = partition_root.join(seg_file_name(
            txid,
            &crate::types::column_file_name(&def.name),
        ));
        let live_path = storage.join(crate::types::column_file_name(&def.name));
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
    // #382 remainder (b): with deferred syncs these move to the
    // caller's fanned wave (ts_sorted recomputed there from the
    // retained segments; dirs synced by sync_live_partition).
    if sync_live {
        if let Some(sorted) = final_sorted {
            write_merged_ts_sorted(partition_root, schema, sorted)?;
        }
        sync_dir(partition_root)?;
    }
    Ok(())
}
