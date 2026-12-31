use super::*;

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
            if let Some(stem) = name.strip_suffix(".cluster") {
                // On-disk descriptor stems are encoded; decode once
                // to the logical table name the checker (and the
                // already-checked list) speaks (#577-adjacent).
                let table = crate::types::decode_file_stem(stem);
                if !cluster_checked.iter().any(|t| t == &table) {
                    root_issues.extend(cluster_file_issues(root, &table, None));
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
pub(crate) fn recover_deleted_pointers(
    partition_root: &Path,
    schema: &[ColumnDef],
    wal_present: bool,
) -> Result<()> {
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
    // #509 staging-rename repair: the payload rename is not synced
    // before the pointer flip (per-statement cost), so power loss
    // can keep the pointer rename and lose the payload rename
    // while the staged `.tmps` content was fsynced before publish.
    // If the staging file survived, rename it into place here (the
    // validation below then checks it exactly as a synced publish
    // would); the orphan GC below would otherwise delete it.
    if let Some(ptr) = &pointer {
        if ptr.gen_name == live_gen
            && ptr.layout == layout
            && ptr.bitmap_len > 0
            && !ptr.bitmap_path(partition_root).is_file()
            && partition_root
                .join(deleted_bitmap_staging_name(ptr.txid))
                .is_file()
        {
            rename_staged_deleted_bitmap(partition_root, ptr.txid)?;
        }
    }
    if let Some(ptr) = pointer {
        if ptr.gen_name != live_gen || ptr.layout != layout {
            // Inert (§18 step 4): GC pointer + its bitmap.
            let _ = fs::remove_file(partition_root.join(DELETED_POINTER_FILE));
            if ptr.bitmap_len != 0 {
                let _ = fs::remove_file(ptr.bitmap_path(partition_root));
            }
        } else if (ptr.snapshot_end > physical_rows
            || (ptr.bitmap_len > 0 && !ptr.bitmap_path(partition_root).is_file()))
            && wal_present
        {
            // #509: a missing payload under a live pointer (payload
            // rename lost, pointer rename kept) defers exactly like
            // the snapshot overrun below. The applied watermark for
            // the producing record was never persisted past this
            // state (the publish batch persists after the flips),
            // so WAL replay re-applies the record and rebuilds the
            // bitmap from its bytes; retention cannot have retired
            // the record, because the synced floor it clamps to
            // only advances after a tree sync that also persists
            // the payload rename. Without a WAL the read below
            // hard-errors as before.
            // Deferred to WAL replay (caller-supplied `wal_present`
            // on the engine's real WAL dir, hot root — never guessed
            // from this partition's tier root): replay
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

/// Pointer validation + inert/orphan GC for one partition's
/// `.updated` overlay, run by `Database::recover_all` mirroring
/// [`recover_deleted_pointers`]: an ALTER that carried the overlay
/// rebinds the pointer to the new generation/layout and continues;
/// a stale pointer is inert (GC'd with its patch file); a live
/// pointer is fully validated (hard error on any mismatch); orphan
/// `.upd-*` files are removed.
pub(crate) fn recover_updated_pointers(
    partition_root: &Path,
    schema: &[ColumnDef],
    wal_present: bool,
) -> Result<()> {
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
    // #509 staging-rename repair (UPDATE twin of the deleted case
    // above): if power loss kept the `.updated` pointer rename but
    // lost the patch rename, rename the fsynced staging file into
    // place before validation, instead of refusing to boot.
    if let Some(ptr) = &pointer {
        if ptr.gen_name == live_gen
            && ptr.layout == layout
            && !ptr.patch_path(partition_root).is_file()
            && partition_root
                .join(updated_patch_staging_name(ptr.txid))
                .is_file()
        {
            rename_staged_updated_patch_file(partition_root, ptr.txid)?;
        }
    }
    if let Some(ptr) = pointer {
        if ptr.gen_name != live_gen || ptr.layout != layout {
            let _ = fs::remove_file(partition_root.join(UPDATED_POINTER_FILE));
            let _ = fs::remove_file(ptr.patch_path(partition_root));
        } else if (ptr.snapshot_end > physical_rows || !ptr.patch_path(partition_root).is_file())
            && wal_present
        {
            // Deferred to WAL replay (caller-supplied `wal_present`
            // on the engine's real WAL dir): #509 — a
            // missing patch under a live pointer defers exactly
            // like the snapshot overrun. Replay re-applies the
            // UpdateCommit/TxCommit record and rebuilds the patch
            // from its bytes; retention stays clamped below the
            // record until a tree sync persists the rename.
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
                    let cz = dir.join(crate::compress::cz_file_name(
                        &crate::types::column_file_name(&def.name),
                    ));
                    if !cz.is_file() {
                        return None;
                    }
                    continue;
                }
                let meta =
                    fs::metadata(dir.join(crate::types::column_file_name(&def.name))).ok()?;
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
            let meta = fs::metadata(dir.join(crate::types::column_file_name(&def.name))).ok()?;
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
    recover_partition_dir_inner(path, schema, true, None, true)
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
    sweep_cow_temps: bool,
) -> Result<RecoveryReport> {
    recover_partition_dir_inner(
        path,
        schema,
        cleanup_gens,
        Some(replay_floor),
        sweep_cow_temps,
    )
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
    sweep_cow_temps: bool,
) -> Result<RecoveryReport> {
    recover_partition_dir_inner(path, schema, false, None, sweep_cow_temps)
}

/// [`recover_partition_dir`] with the truncate-cow sweep gated
/// (#515: a same-process second open sharing a live writer's lock
/// must not sweep cow temps the live writer may still publish).
pub(crate) fn recover_partition_dir_with_sweep(
    path: &Path,
    schema: &[ColumnDef],
    sweep_cow_temps: bool,
) -> Result<RecoveryReport> {
    recover_partition_dir_inner(path, schema, true, None, sweep_cow_temps)
}

/// Streaming `.parted` verification against the raw column file
/// (issue #560): recovery derives `.attrs` cluster/sorted state
/// from a live `.parted`, so a structurally valid but foreign file
/// (shifted boundaries) must not be trusted here either. Returns
/// `true` when the raw column file is absent (compressed `.cz`
/// generation — the manifest pin owns those) or unreadable mid-body
/// (other recovery checks own that verdict), and the slice-content
/// verdict otherwise. Mirrors the audit walk in
/// `parted_and_coverage_issues`.
fn parted_matches_raw_column(
    storage: &Path,
    column: &str,
    pi: &PartedIndex,
    certified: &crate::partition::integrity::CertifiedCrcs,
) -> bool {
    // Fast path (issue #560 round 5): a file whose stored
    // source-column CRC matches a streaming CRC32C over the raw
    // column's first `body_rows * 4` bytes is trusted directly —
    // the index was built from exactly these bytes, wherever the
    // file came from. Files without a round-5 CRC stamp
    // (pre-stamp) fall through to the streaming boundary check
    // below, which decides on the recovered bytes alone.
    let col_path = storage.join(crate::types::column_file_name(column));
    // Certified fast path (issue #560 round 5): when the sidecar
    // certifies exactly the body bytes, compare in O(1) — cold
    // recovery must not stream the column here (the checksum gate
    // above already CRCed it; this reuses that verdict via the
    // memo). Falls through to the streaming compare when no
    // certified entry covers the body (uncertified partitions).
    if let Some(want_crc) = pi.source_crc() {
        let stem = crate::types::column_file_name(column);
        if let Some(&(_, _, certified_crc)) = certified
            .iter()
            .find(|(name, len, _)| *name == stem && *len == pi.body_rows() as u64 * 4)
        {
            return certified_crc == want_crc;
        }
        return match crc32c_of_prefix(&col_path, pi.body_rows() as u64 * 4) {
            Ok(crc) => crc == want_crc,
            // Unreadable/short raw column: cannot verify — keep
            // the file (the serving path decides; a missing/short
            // column is recovery's row-count reconciliation).
            Err(_) => true,
        };
    }
    use std::io::Read as _;
    let Ok(file) = File::open(&col_path) else {
        return true;
    };
    let null_id = crate::types::SYMBOL_NULL;
    let offsets = pi.offsets();
    let num_symbols = pi.num_symbols();
    let body_rows = pi.body_rows() as u64;
    let mut reader = std::io::BufReader::with_capacity(64 * 1024, file);
    let mut buf = [0u8; 64 * 1024];
    let mut row: u64 = 0;
    let mut slot: usize = 0;
    let mut max_sym: i64 = -1;
    'read: loop {
        let n = match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(_) => return true,
        };
        for chunk in buf[..n].as_chunks::<4>().0 {
            if row >= body_rows {
                break 'read;
            }
            let id = u32::from_le_bytes(*chunk);
            if id != null_id && (id as i64) > max_sym {
                max_sym = id as i64;
            }
            while slot + 1 < offsets.len() && offsets[slot + 1] <= row {
                slot += 1;
            }
            let belongs = if slot < num_symbols {
                id == slot as u32
            } else {
                id == null_id || (id as usize) >= num_symbols
            };
            if !belongs {
                return false;
            }
            row += 1;
        }
        if n < buf.len() {
            break;
        }
    }
    if row < body_rows {
        return false;
    }
    // Span equality over the body (see `PartedIndex::matches_slice`).
    let expected_num = if max_sym < 0 {
        0
    } else {
        ((max_sym as usize) + 1).min(crate::attributes::MAX_DENSE_SYMBOLS)
    };
    expected_num == num_symbols
}

/// Pending var-merge publishes (#543, hardened in round 2 after
/// the review NO-GO): columns whose live blob is the NEW blob of a
/// committed segment publish that crashed between the blob rename
/// and the offsets rename. The recovery guard (checksum /
/// boot-cut / torn-tail exemption for exactly this column's blob)
/// arms ONLY for a marker that proves a genuinely pending publish
/// — a stale or forged marker whose field 7 merely equals the
/// live blob length must never exempt certified bytes:
///
/// - the filename txid parses and the marker is the durable
///   8-field publish record (field 8 = CRC32C of the new blob,
///   fsynced before any rename in `merge_var_segment_in_place`);
/// - the txid's segment pair (offsets + blob) is still present in
///   the partition root, complete and self-consistent — it is the
///   redo source journal roll-forward re-merges;
/// - the live offsets are exactly the pre-publish layout for that
///   record (first entry 0, monotonic, `entries[start] == base`,
///   `entries[end] == base + old_span` — or, append-shaped,
///   `old_span == 0` at the tail — and the last entry is the old
///   blob length);
/// - the length arithmetic balances:
///   `new_len + old_span == old_len + seg_effective_len`;
/// - the live blob is exactly the marker's new blob (length AND
///   CRC), and its segment window recomputes byte-for-byte from
///   the segment (TEXT via the same deterministic transform the
///   publish used, seeded from the live head).
///
/// Dead markers are removed best-effort here: unparseable names /
/// records (including pre-round-2 7-field records, which cannot
/// bind the blob), markers whose txid segment is gone, and spent
/// pair-complete records (the offsets rename already landed — the
/// publish finished, only the marker removal was lost). A marker
/// that is segment-backed but fails validation is KEPT (disarmed):
/// recovery then refuses or trims by the ordinary rules and the
/// segment redo refuses loudly, instead of anything silently
/// publishing over damaged bytes. Returns encoded column stems;
/// the blob file name is `<stem>~var`.
fn pending_var_publish_cols(
    partition_root: &Path,
    storage: &Path,
    schema: &[ColumnDef],
) -> std::collections::HashSet<String> {
    let mut out = std::collections::HashSet::new();
    for def in schema.iter().filter(|c| c.is_var_blob_storage()) {
        let col = crate::types::column_file_name(&def.name);
        let suffix = format!("--{col}.redo");
        let Ok(entries) = fs::read_dir(partition_root) else {
            continue;
        };
        let mut marker_paths: Vec<PathBuf> = Vec::new();
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if name.starts_with(".varmerge-") && name.ends_with(&suffix) {
                marker_paths.push(entry.path());
            }
        }
        if marker_paths.is_empty() {
            continue;
        }
        let live_path = storage.join(&col);
        let blob_path = crate::types::var_blob_path(&live_path);
        let Ok(live_offsets) = read_var_offsets(&live_path) else {
            continue;
        };
        if live_offsets.is_empty() {
            continue;
        }
        let Ok(blob) = fs::read(&blob_path) else {
            continue;
        };
        let blob_len = blob.len() as u64;
        let blob_crc = crc32c_fast(&blob) as u64;
        let live_rows = live_offsets.len() as u64 - 1;
        let mut armed = false;
        for marker_path in &marker_paths {
            let name = marker_path
                .file_name()
                .map(|n| n.to_string_lossy().into_owned())
                .unwrap_or_default();
            // Dead marker, class 1: the filename carries no txid.
            let txid: u64 = name
                .strip_prefix(".varmerge-")
                .and_then(|rest| rest.strip_suffix(&suffix))
                .and_then(|digits| digits.parse().ok())
                .unwrap_or_else(|| {
                    let _ = fs::remove_file(marker_path);
                    0
                });
            if txid == 0 && !name.starts_with(".varmerge-0--") {
                continue;
            }
            // Dead marker, class 2: not the exact 8-field record.
            // (A 7-field record predates the new-blob CRC and
            // cannot bind the blob — it proves nothing in boot
            // recovery; the in-process redo still accepts it
            // behind its segment window check.)
            let m: [u64; 8] = match fs::read_to_string(marker_path).ok().and_then(|text| {
                let tokens: Vec<&str> = text.split_whitespace().collect();
                if tokens.len() != 8 {
                    return None;
                }
                let mut v = [0u64; 8];
                for (i, tok) in tokens.iter().enumerate() {
                    v[i] = tok.parse().ok()?;
                }
                Some(v)
            }) {
                Some(m) => m,
                None => {
                    let _ = fs::remove_file(marker_path);
                    continue;
                }
            };
            let (start, rows, base, seg_eff, old_span, old_len, new_len, new_crc) =
                (m[0], m[1], m[2], m[3], m[4], m[5], m[6], m[7]);
            // Dead marker, class 3: the txid's segment pair is
            // gone, so no redo can ever consume this marker.
            let seg_path = partition_root.join(seg_file_name(txid, &col));
            let seg_blob_path = crate::types::var_blob_path(&seg_path);
            if !seg_path.is_file() || !seg_blob_path.is_file() {
                let _ = fs::remove_file(marker_path);
                continue;
            }
            let Ok(seg_offsets) = read_var_offsets(&seg_path) else {
                continue;
            };
            let Ok(seg_blob) = fs::read(&seg_blob_path) else {
                continue;
            };
            if seg_offsets.len() as u64 != rows.saturating_add(1) {
                // The marker does not even describe this segment:
                // a stale/forged record, dead by construction.
                let _ = fs::remove_file(marker_path);
                continue;
            }
            if seg_offsets.first() != Some(&0)
                || seg_offsets.last() != Some(&(seg_blob.len() as u64))
                || !seg_offsets.windows(2).all(|w| w[0] <= w[1])
            {
                // Segment-backed but internally inconsistent: keep
                // the marker disarmed (redo refuses loudly).
                continue;
            }
            // Recompute the publish's segment window exactly as
            // `merge_var_segment_in_place` built it.
            if start > live_rows || (start as usize) >= live_offsets.len() {
                continue;
            }
            if base > blob_len || base as usize > blob.len() {
                continue;
            }
            let seg_transformed: Option<(Vec<u8>, Vec<u64>)> = if def.is_text_var_column() {
                let mut dict = crate::types::TextLocalDict::new();
                if start > 0 {
                    dict.seed_from(
                        &live_offsets[..(start as usize).saturating_add(1)],
                        &blob[..base as usize],
                    );
                }
                Some(transform_text_segment(
                    &seg_offsets,
                    &seg_blob,
                    &mut dict,
                    base,
                ))
            } else {
                None
            };
            let (seg_bytes, seg_out_offsets): (&[u8], &[u64]) = match &seg_transformed {
                Some((v, outs)) => (v, outs),
                None => (&seg_blob, &seg_offsets),
            };
            let seg_actual_len = seg_bytes.len() as u64;
            if seg_actual_len != seg_eff {
                // The marker's claimed segment window disagrees
                // with the segment its txid names: not this
                // publish's record (stale/forged) — dead, remove.
                let _ = fs::remove_file(marker_path);
                continue;
            }
            let end = start.saturating_add(rows);
            // Spent pair-complete marker: the offsets rename
            // already landed (live window == want window, blob is
            // the CRC-bound new blob). The publish finished; only
            // the marker removal was lost. Remove and never arm.
            let want_window: Vec<u64> = seg_out_offsets
                .iter()
                .map(|&o| base.saturating_add(o))
                .collect();
            let pair_complete = live_rows >= end
                && (end as usize) < live_offsets.len()
                && live_offsets[start as usize..=end as usize] == want_window[..]
                && blob_len == new_len
                && blob_crc == new_crc;
            if pair_complete {
                let _ = fs::remove_file(marker_path);
                continue;
            }
            // Genuine pending publish (crash between the renames):
            // every check below must hold before the guard arms.
            let layout_ok = live_offsets.first() == Some(&0)
                && live_offsets.windows(2).all(|w| w[0] <= w[1])
                && live_offsets.get(start as usize) == Some(&base)
                && live_offsets.last() == Some(&old_len)
                && if live_rows >= end {
                    live_offsets.get(end as usize) == Some(&base.saturating_add(old_span))
                } else {
                    // Append-shaped: the old offsets end at `start`
                    // and nothing was overwritten.
                    live_rows == start && old_span == 0
                };
            let arith_ok = new_len
                .checked_add(old_span)
                .is_some_and(|lhs| lhs == old_len.saturating_add(seg_actual_len));
            let window_end = base.saturating_add(seg_actual_len);
            let window_ok = seg_actual_len == seg_eff
                && window_end <= blob_len
                && &blob[base as usize..window_end as usize] == seg_bytes;
            if layout_ok && arith_ok && window_ok && blob_len == new_len && blob_crc == new_crc {
                armed = true;
            }
            // Otherwise: segment-backed marker kept, disarmed.
        }
        if armed {
            out.insert(col.as_str().to_string());
        }
    }
    out
}

/// Encoded `~var` blob file names for a pending-publish column set
/// (the name shape manifest/checksum records carry).
fn pending_blob_names(
    pending_cols: &std::collections::HashSet<String>,
) -> std::collections::HashSet<String> {
    pending_cols.iter().map(|c| format!("{c}~var")).collect()
}

/// Recovery checksum gate (report-based recovery verdict,
/// #536 — stale-short/recorded-missing tolerated for boot recovery
/// to complete, malformed sidecar / strict-manifest / CRC mismatch
/// refused) with pending var-merge publishes (#543) additionally
/// exempted: a checkpoint sidecar describing the pre-publish blob
/// legitimately mismatches the new blob of a publish that crashed
/// mid-pair. Exemption is per-column — every mismatching file must
/// be a pending column's blob, the sidecar itself must parse, and
/// any strict-manifest issue is still re-verified per-column by
/// the guarded boot-cut prefix check in the caller (a mismatch on
/// any other file refuses there).
fn verify_partition_checksums_pending_aware(
    storage: &Path,
    schema: &[ColumnDef],
    pending_cols: &std::collections::HashSet<String>,
) -> Result<crate::partition::integrity::CertifiedCrcs> {
    if pending_cols.is_empty() {
        let report = verify_partition_checksums_report(storage, schema)?;
        match report.recovery_corruption() {
            Some(corruption) => {
                return Err(Error::CorruptColumnFile(corruption));
            }
            None => {
                let entries = certified_entries_from_report(storage, &report);
                return Ok(entries);
            }
        }
    }
    let report = verify_partition_checksums_report(storage, schema)?;
    let Some(corruption) = report.recovery_corruption() else {
        let entries = certified_entries_from_report(storage, &report);
        return Ok(entries);
    };
    if matches!(report.sidecar, ChecksumsSidecarState::Corrupt(_)) {
        return Err(Error::CorruptColumnFile(corruption));
    }
    let blobs = pending_blob_names(pending_cols);
    for (name, status) in &report.columns {
        if matches!(status, ColumnChecksumStatus::Mismatch { .. }) && !blobs.contains(name.as_str())
        {
            return Err(Error::CorruptColumnFile(corruption));
        }
    }
    Ok(certified_entries_from_report(storage, &report))
}

fn recover_partition_dir_inner(
    path: &Path,
    schema: &[ColumnDef],
    cleanup_gens: bool,
    // `Some(floor)` = boot recovery with that replay floor (the only
    // form applying the manifest boot cut, and only for manifests
    // covering the floor); `None` = runtime legacy recovery.
    replay_floor: Option<u64>,
    sweep_cow_temps: bool,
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
    // file is intact and the redo below re-cuts it). #515: skipped
    // when the caller is a same-process second open sharing a live
    // writer's lock — the temp may be that writer's in-flight cut.
    if sweep_cow_temps {
        if let Ok(rd) = fs::read_dir(&storage) {
            for entry in rd.flatten() {
                let name = entry.file_name();
                if name.to_str().is_some_and(is_truncate_cow_name) {
                    let _ = fs::remove_file(entry.path());
                }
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
            let file_path = storage.join(crate::types::column_file_name(&column.name));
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
                return recover_partition_dir_inner(
                    path,
                    schema,
                    false,
                    replay_floor,
                    sweep_cow_temps,
                );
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
        let file_path = storage.join(crate::types::column_file_name(&column.name));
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
    // #543: pending var-merge publishes (marker + new blob live,
    // offsets rename outstanding) are preserved for the segment
    // redo below — never capped/trimmed/refused as torn tails.
    let mut pending_cols = pending_var_publish_cols(path, &storage, schema);
    // #381: a blob shorter than its offsets claim (or non-monotonic
    // offsets from a torn flush) caps the var column at its honest
    // prefix before `min_rows` is derived below.
    apply_var_effective_rows(&storage, schema, &mut row_counts, &pending_cols);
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
                let file_path = storage.join(crate::types::column_file_name(&column.name));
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
            pending_cols = pending_var_publish_cols(path, &storage, schema);
            apply_var_effective_rows(&storage, schema, &mut row_counts, &pending_cols);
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
                    crate::manifest_recovery::verify_boot_cut_prefix_guarded(
                        &cut,
                        &storage,
                        schema,
                        &pending_blob_names(&pending_cols),
                    )?;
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
    // #536: the recovery gate form tolerates the stale-short /
    // recorded-missing shape (an engine cut that crashed before
    // its trusted sidecar rewrite — row-count reconciliation +
    // completion below finishes it; live open/scan and every other
    // strict consumer refuse the shape). #543: pending-aware form
    // additionally exempts exactly a pending publish's blob.
    let certified_crcs = verify_partition_checksums_pending_aware(&storage, schema, &pending_cols)?;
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
            crate::manifest_recovery::verify_boot_cut_prefix_guarded(
                cut,
                &storage,
                schema,
                &pending_blob_names(&pending_cols),
            )?;
            if torn_min_rows != cut.target_rows {
                crate::log_line!(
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
                let q = quarantine_suffix(
                    &storage.join(crate::types::column_file_name(&column.name)),
                    desired,
                )?;
                report.quarantined_files.push(q);
                // The blob's live prefix ends at offsets[min_rows].
                if column.is_var_blob_storage() {
                    let blob_path = crate::types::var_blob_path(
                        &storage.join(crate::types::column_file_name(&column.name)),
                    );
                    if let Ok(blob_len) = var_blob_len_at(
                        &storage.join(crate::types::column_file_name(&column.name)),
                        &blob_path,
                        min_rows as u64,
                    ) {
                        let q = quarantine_suffix(&blob_path, blob_len)?;
                        report.quarantined_files.push(q);
                    }
                }
            }
        }
    }
    for column in schema.iter() {
        let file_path = storage.join(crate::types::column_file_name(&column.name));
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
        if column.is_var_blob_storage()
            && !pending_cols.contains(crate::types::column_file_name(&column.name).as_str())
        {
            // After the offsets are aligned, trim the blob to the
            // surviving prefix (`offsets[min_rows]`, design §5.4).
            // Pending publishes (#543) skip the trim: the live blob
            // is the finished new blob the segment redo verifies
            // and keeps — trimming it to the old offsets' prefix
            // would destroy kept-tail bytes no other source holds.
            let blob_path = crate::types::var_blob_path(&file_path);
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
    // (recovery checksum gate above). Rewrite an existing
    // sidecar from the surviving bytes now, under that trusted
    // provenance, so the next checkpoint verifies against the
    // post-recovery lengths instead of refusing the shrinkage
    // (or blessing unverified bytes). Absent sidecar stays
    // absent (no new file appears in recover-only contexts).
    // The second condition completes the crash window of an
    // engine cut that landed but crashed before its own sidecar
    // rewrite (heal phase C: files already shorter than the
    // recorded sidecar, nothing left for recovery to cut): the
    // stale-short shape is exactly the #536 recovery-only
    // exception state, and completing it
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
    // #543: with a pending var publish outstanding the redo (and
    // its trailing checkpoint) owns the sidecar rewrite — certifying
    // the not-yet-verified new blob here would bless bytes the
    // segment window check has not confirmed yet.
    if (recovery_changed_any || sidecar_stale_short) && sidecar_existed && pending_cols.is_empty() {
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
    // `certified_crcs` (from the checksum gate's report above)
    // lets the `.parted` checks below compare CRCs in O(1)
    // instead of streaming (issue #560 round 5).
    let attrs_path = path.join(".attrs");
    let live_cluster_pi: Option<(String, PartedIndex)> = schema
        .iter()
        .filter(|c| c.ty == ColumnType::Symbol)
        .find_map(|column| match PartedIndex::load(&storage, &column.name) {
            // Issue #560: a foreign `.parted` (shifted boundaries)
            // must not derive cluster/sorted attrs state either.
            Ok(Some(pi))
                if pi.body_rows() <= min_rows
                    && parted_matches_raw_column(&storage, &column.name, &pi, &certified_crcs) =>
            {
                Some((column.name.clone(), pi))
            }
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
                                && parted_matches_raw_column(
                                    &storage,
                                    name,
                                    &pi,
                                    &certified_crcs,
                                )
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
                let computed =
                    is_sorted_i64_file(&storage.join(crate::types::column_file_name(&def.name)));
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
    // Derived paths use escaped stems (`column_file_name`), so a
    // real dotted column file can never sit at these paths (#566).
    for column in schema.iter().filter(|c| c.ty == ColumnType::Symbol) {
        let gidx_path = GroupIndex::file_path(&storage, &column.name);
        // Structurally invalid files are discarded (existing rule).
        // Provenance is no longer recovery's call (issue #560
        // round 5): a structurally valid file — foreign, stale or
        // pre-stamp — is kept here, and the serving gate's
        // source-column CRC check rebuilds it at first use.
        // Recovery still does not walk positions.
        let discard_gidx =
            gidx_path.exists() && GroupIndex::load(&storage, &column.name, min_rows).is_none();
        if discard_gidx {
            let _ = fs::remove_file(&gidx_path);
            report.discarded_gidx.push(column.name.clone());
        }
        let parted_path = PartedIndex::file_path(&storage, &column.name);
        if parted_path.exists() {
            // Issue #560: also discard a structurally valid `.parted`
            // whose boundaries do not match the column (foreign
            // generation); the serving path would ignore/rebuild it,
            // discarding here keeps recovery's derived `.attrs` state
            // and the on-disk file in agreement.
            let invalid = match PartedIndex::load(&storage, &column.name) {
                Ok(Some(pi)) => {
                    pi.body_rows() > min_rows
                        || !parted_matches_raw_column(&storage, &column.name, &pi, &certified_crcs)
                }
                _ => true,
            };
            if invalid {
                let _ = fs::remove_file(&parted_path);
            }
        }
    }
    Ok(report)
}
