use super::*;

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
    pub(super) fn txid(self) -> u64 {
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
pub(super) fn transform_text_segment(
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
    sync_live_columns_and_dirs(partition_root, schema)?;
    // F3 (durability audit): record the just-fsynced bytes in the
    // checksum sidecar so later corruption of this (now durable)
    // state is detectable at recovery instead of served silently.
    write_partition_checksums(&resolve_storage_dir(partition_root), schema)?;
    Ok(())
}

/// Fsync every live column file (side by side) plus both directories,
/// WITHOUT the checksum sidecar write. The caller holds the writer
/// guard. Split out of [`sync_live_partition`] for the two-phase
/// apply (#382 round 11): phase A prepares (this + the read-only
/// #388 verify), phase B certifies immediately before the flip.
fn sync_live_columns_and_dirs(partition_root: &Path, schema: &[ColumnDef]) -> Result<()> {
    let storage = resolve_storage_dir(partition_root);
    if storage.is_dir() {
        let columns = schema
            .iter()
            .map(|def| storage.join(&def.name))
            .filter(|path| path.exists())
            .collect();
        super::fanout::fan_out(super::fanout::COLUMN_WIDTH, columns, |path: PathBuf| {
            let f = OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .map_err(|e| crate::error::io_path(e, &path))?;
            #[cfg(any(test, feature = "fault-inject"))]
            super::store::slow_fsync_hook();
            f.sync_all().map_err(|e| crate::error::io_path(e, &path))
        })?;
    }
    // F5 (durability audit): strict — this sync is the deferred
    // commit completion for standalone COPY; the renames it covers
    // (segment merge publish) decide whether committed rows are
    // power-loss durable once the journal is discarded.
    sync_dir(&storage)?;
    sync_dir(partition_root)?;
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
pub(super) struct ColsyncWatermark {
    pub(super) gen_name: String,
    pub(super) epoch: u64,
    pub(super) layout: LayoutDesc,
    pub(super) rows: u64,
    lens: std::collections::HashMap<String, u64>,
}

/// #382 step 1: fsync every live column file of a partition, then
/// record the in-memory watermark
/// (generation, writer-guard epoch, layout descriptor, covered row
/// count, per-column lengths; see `ColsyncWatermark`). Runs under
/// the table delete guard BEFORE `repl_write_lock`, so the apply
/// ([`sync_live_partition_presynced`]) has no column data left to
/// flush while it holds that lock.
///
/// #507: the two directory fsyncs this used to do after the column
/// fsyncs are gone. They were redundant for every caller: the only
/// presync consumers are the replicated DELETE/UPDATE frontends,
/// whose apply always certifies the partition (the checksum sidecar
/// write ends with a storage-directory fsync) and then flips the
/// pointer (`write_atomic` ends with a partition-directory fsync)
/// before the flip is durable, so both directory entries are synced
/// after the column bytes and before any pointer can publish. A
/// crash before that leaves no durable pointer, and replay (no
/// watermark in a fresh process) syncs columns and directories
/// itself. On a saturated disk each dropped fsync is one less
/// sequential journal-commit wait on the DELETE/UPDATE latency path.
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
    let epoch = {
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
        writer_guard.epoch.load(Ordering::SeqCst)
    };
    #[cfg(any(test, feature = "fault-inject"))]
    sync_live_delay_hook();
    super::fanout::fan_out(super::fanout::COLUMN_WIDTH, files, |(f, path)| {
        #[cfg(any(test, feature = "fault-inject"))]
        super::store::slow_fsync_hook();
        f.sync_all().map_err(|e| crate::error::io_path(e, &path))
    })?;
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
/// Retained for the partition unit tests; production apply uses the
/// two-phase [`prepare_live_partition_presynced`] /
/// [`certify_live_partition`] pair (#382 round 11).
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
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

/// Two-phase apply phase A (#382 round 11): prepare one partition for
/// publication WITHOUT flipping anything — watermark-covered: only
/// the read-only #388 verify; otherwise fsync columns+dirs (side by
/// side) and then verify. The checksum sidecar write stays in phase
/// B ([`certify_live_partition`]), immediately before the flip, so a
/// corrupted byte is refused at certify time even if it landed after
/// this verify; a byte corrupted before this verify fails phase A
/// and NO partition of the transaction flips. Safe to run in
/// parallel across partitions (per-partition writer guard only).
pub(crate) fn prepare_live_partition_presynced(
    partition_root: &Path,
    schema: &[ColumnDef],
    gen_name: &str,
    layout: &LayoutDesc,
    rows: u64,
) -> Result<()> {
    let writer_guard = writer_guard_entry(partition_root);
    let _writer_guard_lock = writer_guard.mutex.lock();
    if !live_partition_covered(partition_root, schema, gen_name, layout, rows) {
        #[cfg(any(test, feature = "fault-inject"))]
        if DEFERRED_SYNC_FAULT.with(|c| c.get()) {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                "injected deferred live sync failure",
            )));
        }
        sync_live_columns_and_dirs(partition_root, schema)?;
    }
    super::integrity::verify_partition_checksums(&resolve_storage_dir(partition_root), schema)
}

/// Two-phase apply phase B (#382 round 11): #388 verify-before-
/// re-certify + checksum sidecar write for one partition. The caller
/// MUST hold the partition writer guard and call this immediately
/// before the rename -> pointer-flip window, so the verification is
/// as close to the flip as the pre-existing single-phase code had it.
pub(crate) fn certify_live_partition(partition_root: &Path, schema: &[ColumnDef]) -> Result<()> {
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
    // #514 round 3: a `.lock` entry already fails the predicate
    // below (this partition is itself a nested root); a locked
    // date-dir parent is checked here — only skeleton candidates
    // (predicate true, the rare path) pay the stat, never every
    // partition on a large tree (S1).
    if !names.iter().any(|n| n == ".schema")
        || !names
            .iter()
            .all(|n| matches!(n.as_str(), ".schema" | ".attrs" | ".checksums"))
    {
        return false;
    }
    if let Some(parent) = partition_root.parent() {
        let parent_is_date = parent
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| crate::types::Date::parse(n).is_ok());
        if parent_is_date && dir_has_own_lock(parent) {
            return false;
        }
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
            // #514 round 3: a locked date dir is a nested inner
            // root; its partitions are not this tree's siblings.
            if dir_has_own_lock(&date_dir.path()) {
                continue;
            }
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
        let tables: Vec<_> = tables.flatten().collect();
        // #514 round 3: never descend into a locked subdirectory
        // (`.lock` in the date listing = nested inner root).
        // Listing scan, no per-dir stat (S1); the per-table lock
        // is detected inside `remove_orphan_partition_skeleton`
        // from the names it already collects.
        if tables.iter().any(|e| e.file_name() == ".lock") {
            continue;
        }
        for table in &tables {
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
    // #514 round 3: never delete staging under a nested inner
    // root (locked partition, or locked date-dir parent).
    if dir_has_own_lock(partition_root) {
        return;
    }
    if let Some(parent) = partition_root.parent() {
        let parent_is_date = parent
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| crate::types::Date::parse(n).is_ok());
        if parent_is_date && dir_has_own_lock(parent) {
            return;
        }
    }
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
        let tables: Vec<_> = tables.flatten().collect();
        // #514 round 3: never descend into a locked subdirectory.
        // Detected from the listing just read (no per-dir stat —
        // large trees, S1); a `.lock` entry in the date listing
        // means the date dir is a nested inner root.
        if tables.iter().any(|e| e.file_name() == ".lock") {
            continue;
        }
        for table in &tables {
            if !table.path().is_dir() {
                continue;
            }
            let Ok(children) = fs::read_dir(table.path()) else {
                continue;
            };
            let children: Vec<_> = children.flatten().collect();
            if children.iter().any(|e| e.file_name() == ".lock") {
                continue;
            }
            for child in &children {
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

/// Rows (summed across columns) beyond which a truncation can no
/// longer be explained by one torn append batch. Every writer in
/// this engine issues statement-sized batches (SQL `INSERT` values
/// lists and COPY chunks are bounded well below this), so dropping
/// more than this many rows means something else went wrong (bad
/// copy, external damage): the cut bytes are then quarantined to
/// `<col>.quarantine-*` files instead of deleted outright. The
/// partition is still truncated to a readable common row count.
pub(super) const IMPLAUSIBLE_TORN_ROWS: usize = 1_000_000;

/// Copy the suffix of `file_path` starting at byte `from` into a
/// quarantine file beside it and fsync it; returns the new path.
/// Used before destructive truncation of implausible row counts so
/// the bytes survive for manual salvage.
pub(super) fn quarantine_suffix(file_path: &Path, from: u64) -> Result<PathBuf> {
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
pub(super) fn heal_layout_from_generation_marker(path: &Path, storage: &Path) -> Result<bool> {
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
