use super::*;

/// Rename `<root>/<old>.primarykey` → `<root>/<new>.primarykey`
/// (contents unchanged), syncing the root dir — the PRIMARY KEY
/// twin of [`rename_cluster_file`].
pub(super) fn rename_primary_key_file(root: &Path, old: &str, new: &str) -> Result<()> {
    let old_path = root.join(format!(
        "{}.primarykey",
        crate::types::column_file_name(old)
    ));
    let new_path = root.join(format!(
        "{}.primarykey",
        crate::types::column_file_name(new)
    ));
    if old_path.exists() {
        if new_path.exists() {
            let _ = fs::remove_file(&old_path);
        } else {
            fs::rename(&old_path, &new_path)?;
        }
        crate::partition::sync_dir(root)?;
    }
    Ok(())
}

/// Rename `<root>/<old>.cluster` → `<root>/<new>.cluster`
/// (contents unchanged), syncing the root dir.
pub(super) fn rename_cluster_file(root: &Path, old: &str, new: &str) -> Result<()> {
    let old_path = root.join(format!("{}.cluster", crate::types::column_file_name(old)));
    let new_path = root.join(format!("{}.cluster", crate::types::column_file_name(new)));
    if old_path.exists() {
        if new_path.exists() {
            // Both present: the new name's config wins; drop the old.
            let _ = fs::remove_file(&old_path);
        } else {
            fs::rename(&old_path, &new_path)?;
        }
        crate::partition::sync_dir(root)?;
    }
    Ok(())
}

fn rename_with_retry(src: &Path, dst: &Path) -> Result<()> {
    let mut last_err: Option<std::io::Error> = None;
    for _ in 0..100 {
        match fs::rename(src, dst) {
            Ok(()) => return Ok(()),
            Err(e) => {
                last_err = Some(e);
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
        }
    }
    Err(Error::Io(last_err.expect("retry loop ran")))
}

/// Filesystem rename of every partition dir + the `.cluster`
/// file. Existence-checked per directory (roll-forward safe):
/// old-only → rename, new-only → already done, neither → skip,
/// both → corruption. A failure partway through undoes this
/// call's renames in reverse (the engine path still holds the
/// commit lock, so the old catalog handle stays consistent;
/// journal recovery simply retries from the clean base).
pub(crate) fn rename_table_fs(root: &Path, old: &str, new: &str) -> Result<()> {
    // Tier-aware (N1): rename the partition dir in whichever tier holds
    // each date, not only the hot root.
    let dirs: Vec<PathBuf> = crate::tiering::live_date_dirs_on_disk(root)
        .into_values()
        .collect();
    let cluster_old = root.join(format!("{}.cluster", crate::types::column_file_name(old)));
    let cluster_new = root.join(format!("{}.cluster", crate::types::column_file_name(new)));
    let cluster_old_before = fs::read(&cluster_old).ok();
    let cluster_new_before = fs::read(&cluster_new).ok();
    let pk_old = root.join(format!(
        "{}.primarykey",
        crate::types::column_file_name(old)
    ));
    let pk_new = root.join(format!(
        "{}.primarykey",
        crate::types::column_file_name(new)
    ));
    let pk_old_before = fs::read(&pk_old).ok();
    let pk_new_before = fs::read(&pk_new).ok();
    let cons_old = crate::sql::constraints::constraints_path(root, old);
    let cons_new = crate::sql::constraints::constraints_path(root, new);
    let cons_old_before = fs::read(&cons_old).ok();
    let cons_new_before = fs::read(&cons_new).ok();
    let mut renamed_pairs: Vec<(PathBuf, PathBuf)> = Vec::new();
    let mut run = || -> Result<()> {
        let mut renamed_any = false;
        for dir in &dirs {
            let old_p = dir.join(old);
            let new_p = dir.join(new);
            match (old_p.is_dir(), new_p.is_dir()) {
                (true, false) => {
                    rename_with_retry(&old_p, &new_p)?;
                    sync_dir_best_effort(dir);
                    renamed_any = true;
                    renamed_pairs.push((old_p, new_p));
                    fault_checkpoint(ALTER_FAULT_MID_RENAME)?;
                }
                (false, true) | (false, false) => {}
                (true, true) => {
                    return Err(Error::SchemaMismatch(format!(
                        "RENAME_TABLE: both {old:?} and {new:?} exist at {}",
                        dir.display()
                    )));
                }
            }
        }
        rename_cluster_file(root, old, new)?;
        rename_primary_key_file(root, old, new)?;
        crate::sql::constraints::rename_constraints_file(root, old, new)?;
        if !renamed_any {
            fault_checkpoint(ALTER_FAULT_MID_RENAME)?;
        }
        Ok(())
    };
    match run() {
        Ok(()) => Ok(()),
        Err(e) => {
            for (old_p, new_p) in renamed_pairs.iter().rev() {
                if new_p.is_dir() && !old_p.is_dir() {
                    if let Err(rb_err) = rename_with_retry(new_p, old_p) {
                        crate::log_line!(
                            "[esuyo] RENAME rollback could not restore {} ({rb_err:?})",
                            old_p.display()
                        );
                    }
                }
            }
            if let Err(rb_err) = restore_file_bytes(&cluster_old, cluster_old_before.as_deref()) {
                crate::log_line!(
                    "[esuyo] RENAME rollback could not restore {} ({rb_err:?})",
                    cluster_old.display()
                );
            }
            if let Err(rb_err) = restore_file_bytes(&cluster_new, cluster_new_before.as_deref()) {
                crate::log_line!(
                    "[esuyo] RENAME rollback could not restore {} ({rb_err:?})",
                    cluster_new.display()
                );
            }
            if let Err(rb_err) = restore_file_bytes(&pk_old, pk_old_before.as_deref()) {
                crate::log_line!(
                    "[esuyo] RENAME rollback could not restore {} ({rb_err:?})",
                    pk_old.display()
                );
            }
            if let Err(rb_err) = restore_file_bytes(&pk_new, pk_new_before.as_deref()) {
                crate::log_line!(
                    "[esuyo] RENAME rollback could not restore {} ({rb_err:?})",
                    pk_new.display()
                );
            }
            if let Err(rb_err) = restore_file_bytes(&cons_old, cons_old_before.as_deref()) {
                crate::log_line!(
                    "[esuyo] RENAME rollback could not restore {} ({rb_err:?})",
                    cons_old.display()
                );
            }
            if let Err(rb_err) = restore_file_bytes(&cons_new, cons_new_before.as_deref()) {
                crate::log_line!(
                    "[esuyo] RENAME rollback could not restore {} ({rb_err:?})",
                    cons_new.display()
                );
            }
            Err(e)
        }
    }
}

/// Leader preflight (before any marker): no date dir may contain
/// both the old and new partition dirs.
pub(crate) fn rename_preflight_fs(root: &Path, old: &str, new: &str) -> Result<()> {
    for dir in crate::tiering::live_date_dirs_on_disk(root).into_values() {
        if dir.join(old).is_dir() && dir.join(new).is_dir() {
            return Err(Error::SchemaMismatch(format!(
                "RENAME_TABLE: both {old:?} and {new:?} exist at {}",
                dir.display()
            )));
        }
    }
    Ok(())
}

/// Apply one `REPAIR_PARTITIONS` record (§4.5): fill missing
/// column files from the current schema defaults, error on
/// extra/type/id mismatch. Naturally idempotent; the schema
/// version in the record is advisory (fills always use the
/// catalog schema current at apply).
pub(crate) fn apply_repair_record(
    engine: &crate::Engine,
    _txid: u64,
    table: &str,
    _schema_version: u64,
    record_seq: u64,
) -> Result<()> {
    let handle = match engine.lookup_table(table) {
        Ok(handle) => handle,
        Err(_) => {
            // Same replay-vs-genuine-gap distinction as ALTER_TABLE: a
            // repair of a table this node created and later dropped is a
            // no-op on replay (the DROP also in the suffix removes it);
            // a repair of a table never seen here is a real gap.
            if crate::repl::apply::table_lifecycle_known(engine, table, 0, record_seq) {
                return Ok(());
            }
            return Err(Error::LogGap(format!(
                "REPAIR_PARTITIONS for unknown table {table:?}: no CREATE in this node's log"
            )));
        }
    };
    if handle.is_in_memory() {
        return Ok(()); // no files to repair
    }
    // Exclude MOVE for repairs (layout guard before commit guard).
    let _layouts = engine.layout_guards_for_table(table);
    let _commit = handle.commit_guard();
    let root = match engine.backend() {
        Backend::Disk { db } => db.root().to_path_buf(),
        Backend::Mem { .. } => unreachable!(),
    };
    for (date, _) in scan_partitions(&root, table) {
        handle.flush_disk_date(date)?;
    }
    handle.drop_disk_writers();
    let ctx = AlterCtx::for_engine(engine);
    repair_partitions_fs(
        &root,
        table,
        handle.schema(),
        handle.table_id(),
        handle.schema_version(),
        &ctx.interner,
        true,
    )
}

/// §4.5 repair scan shared by apply and recovery: for every
/// partition dir of `table` (directory scan, not only catalog
/// dates), missing columns (absent from the partition `.schema`
/// or file missing beside nonempty siblings) are filled via
/// temp+rename from `catalog_schema` defaults and the partition
/// `.schema` rewritten; extra columns or type/id mismatches are
/// a hard `SchemaMismatch` naming the partition.
pub(crate) fn repair_partitions_fs(
    root: &Path,
    table: &str,
    catalog_schema: &[ColumnDef],
    table_id: u64,
    version: u64,
    interner: &Interner,
    include_hot: bool,
) -> Result<()> {
    for (_date, part_root) in scan_partitions(root, table) {
        let schema_path = part_root.join(".schema");
        if !schema_path.exists() {
            continue;
        }
        let parsed = read_schema_file_full(&schema_path)?;
        // Lagging hot-root partitions are owned by the .tx/WAL heal
        // or the #211 refusal (see `repair_stale_partitions_fs`):
        // never fill/rewrite their `.schema` here.
        if !include_hot && parsed.version < version && part_root_is_hot(root, &part_root) {
            continue;
        }
        // Extra / type / id mismatch: hard error, never discard.
        for pcol in &parsed.columns {
            match catalog_schema.iter().find(|c| c.id == pcol.id) {
                Some(cdef) if cdef.ty == pcol.ty && cdef.name == pcol.name => {}
                Some(cdef) => {
                    return Err(Error::SchemaMismatch(format!(
                        "partition {} column {:?} (id {}) mismatches catalog column {:?} ({:?})",
                        part_root.display(),
                        pcol.name,
                        pcol.id,
                        cdef.name,
                        cdef.ty
                    )));
                }
                None => {
                    return Err(Error::SchemaMismatch(format!(
                        "partition {} has extra column {:?} (id {}) not in catalog schema of {table:?}",
                        part_root.display(),
                        pcol.name,
                        pcol.id
                    )));
                }
            }
        }
        let storage = resolve_storage_dir(&part_root);
        // Compressed generation: never fill raw column files into it
        // (encoded columns intentionally have none) and never rewrite
        // its schema in place — ALTER roll-forward (which mirrors a
        // decoded generation) owns compressed partitions.
        if crate::compression::generation_is_compressed(&storage) {
            continue;
        }
        // #583: hold the partition writer guard across verify +
        // publish so the checkpoint certifier (which takes the same
        // guard, lock order repl write lock → commit guard → writer
        // guard) cannot republish a manifest between our checks and
        // the retirement below.
        let _writer_entry = crate::partition::writer_guard_entry(&part_root);
        let existing_rows = rows_in_storage(&storage, &parsed.columns)?;
        // #575: plan every fill BEFORE writing anything. Filling a
        // sealed generation splices freshly computed entries into
        // its existing `.checksums`; every present, non-filled file
        // must first verify against its recorded entry, or the
        // splice would certify damage (a flipped sealed byte would
        // re-certify clean and serve wrong rows forever — the #570
        // restamp-with-empty-reuse this replaces did exactly that).
        let sidecar_path = storage.join(crate::partition::CHECKSUMS_FILE);
        let sidecar_present = sidecar_path.is_file();
        // (file stem, is_var_blob, catalog index for the default row)
        let mut planned: Vec<(crate::types::FileStem, bool, usize)> = Vec::new();
        for (idx, cdef) in catalog_schema.iter().enumerate() {
            let stem = crate::types::column_file_name(&cdef.name);
            let offsets_missing = !storage.join(&stem).exists();
            if offsets_missing {
                planned.push((stem.clone(), false, idx));
            }
            if cdef.is_var_blob_storage() {
                let blob =
                    crate::types::FileStem::from_encoded(&crate::types::var_blob_file_name(&stem));
                // Fill an empty blob only beside freshly filled
                // offsets (or in an empty partition); offsets that
                // are already present point into blob bytes no fill
                // can invent — the recorded-len check below refuses.
                if !storage.join(&blob).exists() && (offsets_missing || existing_rows == 0) {
                    planned.push((blob, true, idx));
                }
            }
        }
        let schema_lags = parsed.columns != catalog_schema || parsed.version != version;
        if planned.is_empty() {
            if schema_lags {
                write_schema_file_with_header(&schema_path, catalog_schema, table_id, version)?;
            }
            // #583: a REPAIR killed after the fill renames but
            // before the manifest retirement below leaves a live
            // strict `.manifest` pinning pre-fill bytes over healthy,
            // `.checksums`-certified files. Boot then refuses the
            // partition byte-for-byte untouched (safe, but wedged:
            // this no-op path used to `continue` past it forever).
            // Heal on RETRY: retire the stale manifest only when
            // every file verifies against the sidecar and every
            // diverged file is an exact expected fill (#586); any
            // damaged or unexplained file refuses (#575) and the
            // manifest stays.
            heal_stale_manifest_after_repair(
                &part_root,
                &storage,
                catalog_schema,
                existing_rows,
                sidecar_present,
                interner,
            )?;
            continue;
        }
        // Verify-before-write: parse the sealed sidecar (corrupt =
        // refuse) and prefix-verify every present, non-filled file
        // against its recorded entry. Any Mismatch / Shorter /
        // MissingFile / unverified-nonempty survivor refuses the
        // whole fill, naming the file — nothing is written.
        let mut sidecar_statuses: Vec<(
            crate::types::FileStem,
            crate::partition::ColumnChecksumStatus,
        )> = Vec::new();
        let old_entries: std::collections::HashMap<crate::types::FileStem, (u64, u32)> =
            if sidecar_present {
                let bytes = fs::read(&sidecar_path)?;
                let parsed_entries =
                    crate::partition::parse_checksums(&bytes).map_err(|detail| {
                        Error::CorruptColumnFile(format!(
                            "{}: checksum sidecar corrupt: {detail} — refusing to repair over an unverifiable sidecar (#575)",
                            sidecar_path.display()
                        ))
                    })?;
                let report =
                    crate::partition::verify_partition_checksums_report(&storage, catalog_schema)?;
                sidecar_statuses.clone_from(&report.columns);
                for (file, status) in &report.columns {
                    if planned.iter().any(|(s, _, _)| s == file) {
                        continue;
                    }
                    use crate::partition::ColumnChecksumStatus as S;
                    match status {
                        S::Ok | S::OkPrefix { .. } => {}
                        S::Unverified => {
                            let len = fs::metadata(storage.join(file))
                                .map(|m| m.len())
                                .unwrap_or(0);
                            if len > 0 {
                                return Err(Error::CorruptColumnFile(format!(
                                    "{}: file {:?} is present ({len} bytes) but has no sidecar entry — refusing to repair-fill beside unverified bytes (#575)",
                                    part_root.display(),
                                    file.as_str()
                                )));
                            }
                        }
                        other => {
                            return Err(Error::CorruptColumnFile(format!(
                                "{}: file {:?} failed verification ({}) — refusing to repair-fill and restamp over damaged bytes (#575)",
                                part_root.display(),
                                file.as_str(),
                                other.label()
                            )));
                        }
                    }
                }
                parsed_entries
                    .into_iter()
                    .map(|(n, l, c)| (n, (l, c)))
                    .collect()
            } else {
                std::collections::HashMap::new()
            };
        // #583: the strict manifest is an independent witness the
        // sidecar verify above cannot see (bytes past the sidecar
        // length may be certified only by the manifest; retiring it
        // unchecked would bless divergence). Verify every
        // non-filled manifest entry (prefix len+CRC), the certified
        // row count, the `.parted` pin and the certified overlay
        // payloads BEFORE any write. With no sidecar at all this
        // manifest verification is the only verification; a
        // manifest-less, sidecar-less partition keeps legacy fills.
        let manifest_cut = match crate::manifest_recovery::prepare_boot_cut(
            &part_root,
            &storage,
            catalog_schema,
            0,
        ) {
            Ok(cut) => cut,
            Err(e) => {
                return Err(Error::CorruptColumnFile(format!(
                    "{}: strict manifest refuses classification ({e}) — refusing to repair-fill over an unverifiable manifest (#583)",
                    part_root.display()
                )));
            }
        };
        if let Some(cut) = &manifest_cut {
            if manifest_pins_apply(cut, &storage) {
                if cut.strict {
                    crate::manifest_recovery::verify_certified_overlay_payloads(&part_root, cut)?;
                }
                let mut exempt: std::collections::HashSet<crate::types::FileStem> =
                    planned.iter().map(|(s, _, _)| s.clone()).collect();
                // A previous REPAIR interrupted after some renames
                // leaves filled files matching the spliced sidecar
                // exactly while their manifest entries are stale.
                // Those are exempt only when the sidecar entry is
                // exactly the bytes this REPAIR would fill for that
                // column (`expected_fill_len_crc`, #586): matching
                // the sidecar alone is not evidence, because a
                // tampered file with a recomputed sidecar entry
                // matches it too. Any other divergence is
                // unexplained and the prefix verify below refuses.
                for col in &cut.manifest.columns {
                    let filled = old_entries.get(&col.name).is_some_and(|&(len, crc)| {
                        (len, crc) != (col.len, col.crc)
                            && expected_fill_len_crc(
                                catalog_schema,
                                &col.name,
                                existing_rows,
                                interner,
                            ) == Some((len, crc))
                    }) && sidecar_statuses.iter().any(|(n, s)| {
                        n == &col.name && *s == crate::partition::ColumnChecksumStatus::Ok
                    });
                    if filled {
                        exempt.insert(col.name.clone());
                    }
                }
                verify_manifest_prefixes(&storage, cut, catalog_schema, &exempt)?;
                if cut.manifest.rows > existing_rows as u64 {
                    return Err(Error::CorruptColumnFile(format!(
                        "{}: manifest certifies {} rows but the surviving files hold {existing_rows} — refusing to repair-fill beside a diverged row count (#583)",
                        part_root.display(),
                        cut.manifest.rows
                    )));
                }
            }
        }
        // Stage fills to tmps and compute their (len, crc). Missing
        // files fill from the catalog default repeated
        // `existing_rows` times (an empty partition gets an empty
        // file, which reads identically); var pairs fill as coeff
        // bytes in the blob plus cumulative offsets (above).
        let mut staged: Vec<(crate::types::FileStem, PathBuf, u64, u32)> = Vec::new();
        for (stem, is_blob, idx) in &planned {
            let tmp = storage.join(format!(".repair-{}.tmp", stem.as_str()));
            let len = {
                let mut f = File::create(&tmp)?;
                let cdef = &catalog_schema[*idx];
                if cdef.is_var_blob_storage() {
                    // #583 (advisor SUSPECTED, confirmed): a var pair
                    // fills as VALUE bytes in the blob plus
                    // `existing_rows + 1` cumulative offset entries —
                    // not coeff bytes repeated as pseudo-offsets
                    // (wrong bytes, and one row short).
                    let coeff = var_default_record(cdef, &cdef.default)?;
                    if *is_blob {
                        write_repeated(&mut f, &coeff, existing_rows)?;
                    } else {
                        use std::io::Write as _;
                        let step = coeff.len() as u64;
                        for i in 0..=existing_rows {
                            f.write_all(&(i as u64 * step).to_le_bytes())?;
                        }
                    }
                } else if !*is_blob {
                    let row = default_row_bytes(cdef, &cdef.default, interner)?;
                    write_repeated(&mut f, &row, existing_rows)?;
                }
                f.sync_all()?;
                f.metadata()?.len()
            };
            let crc = crate::partition::crc32c_full_and_prefix(&tmp, len, None)?.1;
            staged.push((stem.clone(), tmp, len, crc));
        }
        // Splice the sidecar BEFORE the renames (temp+fsync+rename):
        // a crash in this window re-runs the repair idempotently —
        // fills still missing and re-planned, survivors still verify
        // against the spliced entries. Old entries carry over
        // verbatim; only filled files get computed entries.
        if sidecar_present {
            use std::io::Write as _;
            let mut content = String::from(crate::partition::CHECKSUMS_HEADER);
            content.push('\n');
            for cf in crate::types::column_files(catalog_schema) {
                let entry = staged
                    .iter()
                    .find(|(s, _, _, _)| s == &cf.file)
                    .map(|(_, _, l, c)| (*l, *c))
                    .or_else(|| old_entries.get(&cf.file).copied());
                if let Some((len, crc)) = entry {
                    content.push_str(&format!("{} {} {crc:08x}\n", cf.file.as_str(), len));
                }
            }
            let trailer = crate::partition::crc32c_fast(content.as_bytes());
            content.push_str(&format!("#end {trailer:08x}\n"));
            let staging = crate::partition::checksums_staging_path(&storage);
            {
                let mut f = File::create(&staging)?;
                f.write_all(content.as_bytes())?;
                f.sync_all()?;
            }
            fs::rename(&staging, &sidecar_path)?;
            crate::partition::sync_dir(&storage)?;
        }
        for (stem, tmp, _, _) in &staged {
            fs::rename(tmp, storage.join(stem))?;
        }
        crate::partition::sync_dir(&storage)?;
        // Retire the strict `.manifest`: it pins the pre-fill
        // len/crc of the filled files (and the old row count), so
        // keeping it would refuse boot over the refilled bytes.
        // The spliced `.checksums` remains the certification. A
        // crash between the renames above and this removal is
        // healed on REPAIR retry by
        // `heal_stale_manifest_after_repair` (#583) — retirement
        // stays after the renames because retiring it earlier
        // would leave "no manifest + fill missing" at boot, where
        // legacy min-length recovery cuts every column to the
        // missing file's 0 rows. Errors propagate (only NotFound
        // is benign) and BOTH directories are strictly synced:
        // the manifest lives in `part_root`, so syncing only
        // `storage` could resurrect it after a power loss (#583).
        for dir in [&part_root, &storage] {
            let manifest = dir.join(crate::manifest::PARTITION_MANIFEST_FILE);
            match fs::remove_file(&manifest) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(Error::Io(e)),
            }
        }
        crate::partition::sync_dir(&part_root)?;
        if storage != part_root {
            crate::partition::sync_dir(&storage)?;
        }
        if schema_lags {
            write_schema_file_with_header(&schema_path, catalog_schema, table_id, version)?;
        }
    }
    Ok(())
}

/// `(len, crc)` of `pattern` repeated `count` times, streamed in
/// blocks (the same bytes [`write_repeated`] stages). An empty
/// pattern or a zero count is the empty file `(0, 0)`.
fn repeated_len_crc(pattern: &[u8], count: usize) -> (u64, u32) {
    if pattern.is_empty() || count == 0 {
        return (0, 0);
    }
    let mut crc = crate::partition::Crc32cStream::new();
    let target = (64 * 1024).min((pattern.len() * 1024).max(pattern.len()));
    let mut block = Vec::with_capacity(target);
    while block.len() < target {
        block.extend_from_slice(pattern);
    }
    let mut remaining = count;
    while remaining > 0 {
        let n = remaining.min(block.len() / pattern.len());
        crc.update(&block[..n * pattern.len()]);
        remaining -= n;
    }
    (pattern.len() as u64 * count as u64, crc.finish())
}

/// The `(len, crc)` a REPAIR fill of `file` would produce for
/// `rows` rows under `schema` — the exact bytes the fill staging
/// above writes (fixed default row repeated, var-value coeff
/// repeated into the blob, cumulative offsets). `None` when
/// `file` is none of the schema's files or its default cannot be
/// materialised (a fill of it would have failed the same way, so
/// it can never be a genuine earlier fill).
///
/// #586: this replaces the `.repair-intent` marker as the licence
/// to exempt a manifest-diverged file on a REPAIR retry. The old
/// marker was an unscoped presence flag — not bound to the
/// partition, the manifest or the filled files — and was carried
/// verbatim by backups and snapshots, so a leftover or planted
/// marker let a later REPAIR retire a strict manifest over
/// tampered bytes whose sidecar entry had been recomputed to
/// agree. Content is the scope: only a file whose sidecar entry
/// is exactly the default fill this REPAIR would have written
/// counts as an interrupted fill; anything else stays diverged
/// and the manifest verify refuses by name.
fn expected_fill_len_crc(
    schema: &[ColumnDef],
    file: &crate::types::FileStem,
    rows: usize,
    interner: &Interner,
) -> Option<(u64, u32)> {
    for def in schema {
        let stem = crate::types::column_file_name(&def.name);
        if def.is_var_blob_storage() {
            if *file == stem {
                let coeff = var_default_record(def, &def.default).ok()?;
                let step = coeff.len() as u64;
                let mut crc = crate::partition::Crc32cStream::new();
                for i in 0..=rows {
                    crc.update(&(i as u64 * step).to_le_bytes());
                }
                return Some(((rows as u64 + 1) * 8, crc.finish()));
            }
            let blob =
                crate::types::FileStem::from_encoded(&crate::types::var_blob_file_name(&stem));
            if *file == blob {
                let coeff = var_default_record(def, &def.default).ok()?;
                return Some(repeated_len_crc(&coeff, rows));
            }
        } else if *file == stem {
            let row = default_row_bytes(def, &def.default, interner).ok()?;
            return Some(repeated_len_crc(&row, rows));
        }
    }
    None
}

/// Whether a classified manifest's pins apply to this storage dir
/// (strict, or generation-matching while the on-disk `.schema`
/// still lags the catalog schema REPAIR is about to publish).
fn manifest_pins_apply(cut: &crate::manifest_recovery::BootCut, storage: &Path) -> bool {
    if cut.strict {
        return true;
    }
    match &cut.manifest.generation {
        Some(gen) => storage.file_name().and_then(|n| n.to_str()) == Some(gen.as_str()),
        None => true,
    }
}

/// Verify the manifest's certified prefixes against the live files
/// for every column NOT in `exempt` (REPAIR-filled files, whose
/// manifest entries are stale by construction), mirroring
/// `verify_boot_cut_prefix`: recorded length present + prefix CRC,
/// the var-blob length the offsets imply at `manifest.rows`, and
/// the sealed `.parted` pin. Any divergence refuses by name.
fn verify_manifest_prefixes(
    storage: &Path,
    cut: &crate::manifest_recovery::BootCut,
    schema: &[ColumnDef],
    exempt: &std::collections::HashSet<crate::types::FileStem>,
) -> Result<()> {
    let manifest = &cut.manifest;
    for col in &manifest.columns {
        if exempt.contains(&col.name) {
            continue;
        }
        let file_path = storage.join(&col.name);
        let meta = match fs::metadata(&file_path) {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && col.len == 0 && col.crc == 0 => {
                continue;
            }
            Err(e) => return Err(Error::Io(e)),
        };
        if meta.len() < col.len {
            return Err(Error::CorruptColumnFile(format!(
                "{}: column file {:?} is {} bytes, shorter than the manifest-certified {} — refusing to repair over diverged certified bytes (#583)",
                file_path.display(),
                col.name.as_str(),
                meta.len(),
                col.len
            )));
        }
        if col.len > 0 && crate::partition::crc32c_of_prefix(&file_path, col.len)? != col.crc {
            return Err(Error::CorruptColumnFile(format!(
                "{}: column file {:?} diverges from the manifest-certified prefix CRC — refusing to repair over diverged certified bytes (#583)",
                file_path.display(),
                col.name.as_str()
            )));
        }
    }
    for def in schema.iter().filter(|d| d.is_var_blob_storage()) {
        let stem = crate::types::column_file_name(&def.name);
        let blob_name =
            crate::types::FileStem::from_encoded(&crate::types::var_blob_file_name(&stem));
        if exempt.contains(&stem) || exempt.contains(&blob_name) {
            continue;
        }
        let Some(recorded) = manifest.columns.iter().find(|c| c.name == blob_name) else {
            continue;
        };
        let offsets_path = storage.join(&stem);
        let blob_path = storage.join(&blob_name);
        if let Ok(want) =
            crate::partition::var_blob_len_at(&offsets_path, &blob_path, manifest.rows)
        {
            if want != recorded.len {
                return Err(Error::CorruptColumnFile(format!(
                    "{}: var blob recorded {} bytes but offsets imply {} at rows={} — refusing to repair over diverged certified bytes (#583)",
                    blob_path.display(),
                    recorded.len,
                    want,
                    manifest.rows
                )));
            }
        }
    }
    if manifest.layout.body_rows > 0 {
        let cluster = manifest.cluster_col.as_deref().ok_or_else(|| {
            Error::CorruptColumnFile(format!(
                "{}: sealed manifest (body_rows={}) without a cluster column — refusing to repair (#583)",
                storage.display(),
                manifest.layout.body_rows
            ))
        })?;
        let parted_path = crate::attributes::PartedIndex::file_path(storage, cluster);
        let loaded = crate::attributes::PartedIndex::load(storage, cluster).map_err(|e| {
            Error::CorruptColumnFile(format!(
                "{}: sealed manifest requires a loadable .parted {}: {e} (#583)",
                storage.display(),
                parted_path.display()
            ))
        })?;
        let Some(pi) = loaded else {
            return Err(Error::CorruptColumnFile(format!(
                "{}: sealed manifest requires .parted {} but none is stored (#583)",
                storage.display(),
                parted_path.display()
            )));
        };
        let mut offset_bytes = Vec::with_capacity(pi.offsets().len() * 8);
        for o in pi.offsets() {
            offset_bytes.extend_from_slice(&o.to_le_bytes());
        }
        if crate::partition::crc32c_fast(&offset_bytes) != manifest.layout.parted_crc
            || pi.body_rows() as u64 != manifest.layout.body_rows
        {
            return Err(Error::CorruptColumnFile(format!(
                "{}: .parted {} disagrees with the sealed partition manifest layout (#583)",
                storage.display(),
                parted_path.display()
            )));
        }
    }
    Ok(())
}

/// #583 retry-heal: retire a strict `.manifest` that pins pre-fill
/// bytes after a REPAIR crash between the fill renames and the
/// retirement in [`repair_partitions_fs`]. Retirement deliberately
/// stays AFTER the renames in the publish order: retiring earlier
/// would leave "no manifest + fill missing" at boot, where legacy
/// min-length recovery (no strict manifest) cuts every column to
/// the missing file's 0 rows — destroying healthy sealed bytes.
/// The wedged state is instead boot-safe (partition skipped
/// untouched) and this heal makes the next REPAIR retry recover it.
///
/// Healing is licensed ONLY by content (#586): a diverged file
/// counts as an interrupted-REPAIR fill only when its sidecar
/// entry is exactly the default fill this REPAIR would have
/// written for it ([`expected_fill_len_crc`]) — the retired
/// `.repair-intent` presence marker licensed any divergence it
/// happened to sit beside, including a planted or backup-carried
/// one over tampered bytes. It also requires the same authorities
/// the fill path trusts: every file verifies against the sidecar,
/// every non-REPAIR-filled manifest entry still verifies against
/// the files, the certified row count and overlay payloads hold.
/// Any damaged or unexplained survivor refuses by name (the #575
/// rule) and the manifest stays. Errors propagate (only NotFound
/// is benign); both directories are strictly synced.
fn heal_stale_manifest_after_repair(
    part_root: &Path,
    storage: &Path,
    catalog_schema: &[ColumnDef],
    existing_rows: usize,
    sidecar_present: bool,
    interner: &Interner,
) -> Result<()> {
    if !sidecar_present {
        return Ok(());
    }
    let cut =
        match crate::manifest_recovery::prepare_boot_cut(part_root, storage, catalog_schema, 0) {
            Ok(Some(cut)) if cut.strict => cut,
            // Absent/non-strict/unclassifiable: nothing stale to
            // retire (the interrupted repair completed, or the
            // manifest is boot's refusal, not ours).
            _ => return Ok(()),
        };
    if crate::manifest_recovery::verify_boot_cut_prefix(&cut, storage, catalog_schema).is_ok() {
        // Manifest agrees with the files: keep it.
        return Ok(());
    }
    // The strict manifest diverges from the files. Retire it only
    // when every divergence is an exact expected fill (below),
    // with every file verifying against the sidecar REPAIR
    // spliced; a damaged or unexplained survivor refuses and the
    // manifest stays (#583/#586).
    let report = crate::partition::verify_partition_checksums_report(storage, catalog_schema)?;
    if let crate::partition::ChecksumsSidecarState::Corrupt(detail) = &report.sidecar {
        return Err(Error::CorruptColumnFile(format!(
            "{}: checksum sidecar corrupt: {detail} — refusing to retire the strict manifest over an unverifiable sidecar (#583)",
            storage.join(crate::partition::CHECKSUMS_FILE).display()
        )));
    }
    for (file, status) in &report.columns {
        use crate::partition::ColumnChecksumStatus as S;
        match status {
            S::Ok | S::OkPrefix { .. } => {}
            S::Unverified => {
                let len = fs::metadata(storage.join(file))
                    .map(|m| m.len())
                    .unwrap_or(0);
                if len > 0 {
                    return Err(Error::CorruptColumnFile(format!(
                        "{}: file {:?} is present ({len} bytes) but has no sidecar entry — refusing to retire the strict manifest over unverified bytes (#583)",
                        part_root.display(),
                        file.as_str()
                    )));
                }
            }
            other => {
                return Err(Error::CorruptColumnFile(format!(
                    "{}: file {:?} failed verification ({}) — refusing to retire the strict manifest over damaged bytes (#583)",
                    part_root.display(),
                    file.as_str(),
                    other.label()
                )));
            }
        }
    }
    // Exempt exactly the REPAIR-filled files: manifest entry stale,
    // sidecar entry present, different from the manifest entry and
    // exactly the expected fill bytes for this column and row
    // count (#586), file matching the sidecar entry exactly
    // (full-length Ok). Every other manifest entry must still
    // verify against the files.
    let sidecar_entries: std::collections::HashMap<crate::types::FileStem, (u64, u32)> =
        match fs::read(storage.join(crate::partition::CHECKSUMS_FILE)) {
            Ok(bytes) => crate::partition::parse_checksums(&bytes)
                .map(|es| es.into_iter().map(|(n, l, c)| (n, (l, c))).collect())
                .map_err(|detail| {
                    Error::CorruptColumnFile(format!(
                        "{}: checksum sidecar corrupt: {detail} — refusing to retire the strict manifest (#583)",
                        storage.join(crate::partition::CHECKSUMS_FILE).display()
                    ))
                })?,
            Err(e) => return Err(Error::Io(e)),
        };
    let mut exempt: std::collections::HashSet<crate::types::FileStem> =
        std::collections::HashSet::new();
    for col in &cut.manifest.columns {
        let filled = sidecar_entries.get(&col.name).is_some_and(|&(len, crc)| {
            (len, crc) != (col.len, col.crc)
                && expected_fill_len_crc(catalog_schema, &col.name, existing_rows, interner)
                    == Some((len, crc))
        }) && report
            .columns
            .iter()
            .any(|(n, s)| n == &col.name && *s == crate::partition::ColumnChecksumStatus::Ok);
        if filled {
            exempt.insert(col.name.clone());
        }
    }
    verify_manifest_prefixes(storage, &cut, catalog_schema, &exempt)?;
    if cut.manifest.rows > existing_rows as u64 {
        return Err(Error::CorruptColumnFile(format!(
            "{}: manifest certifies {} rows but the surviving files hold {existing_rows} — refusing to retire the strict manifest beside a diverged row count (#583)",
            part_root.display(),
            cut.manifest.rows
        )));
    }
    crate::manifest_recovery::verify_certified_overlay_payloads(part_root, &cut)?;
    for dir in [part_root, storage] {
        let manifest = dir.join(crate::manifest::PARTITION_MANIFEST_FILE);
        match fs::remove_file(&manifest) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(Error::Io(e)),
        }
    }
    crate::partition::sync_dir(part_root)?;
    if storage != part_root {
        crate::partition::sync_dir(storage)?;
    }
    Ok(())
}

/// Whether `part_root` is a hot-root partition (`<root>/<date>/<table>`)
/// as opposed to a tier-root one (`<tier-root>/<date>/<table>`, or a
/// tier root nested under the hot root).
pub(crate) fn part_root_is_hot(root: &Path, part_root: &Path) -> bool {
    match part_root.strip_prefix(root) {
        Ok(rel) => rel.components().count() == 2,
        Err(_) => false,
    }
}

/// Startup repair for tier-lagging partitions: roll every partition
/// whose `.schema` is behind `authoritative` (ADD COLUMN lag, DROP
/// COLUMN lag, RENAME COLUMN lag and ALTER TYPE lag are all the same
/// shape — a lower schema version for the same table) forward to the
/// authoritative schema through the normal ALTER publish machinery
/// (`publish_partition`), so column conversion, compressed
/// generations, variable-numeric file pairs and tombstone/update
/// carry-forward behave exactly as they do for a live ALTER.
/// Same-version divergence and table-id divergence are hard errors:
/// those are real corruption, not lag, and must never be guessed at.
/// With `include_hot == false` (the startup tier repair), lagging
/// HOT-root partitions are left untouched: their roll-forward proof
/// is the `.tx` journal (standalone) or the WAL record (#211 heal,
/// which refuses loudly when no proof survives) — synthesizing one
/// here would silently heal trees #211 requires refusing.
pub(crate) fn repair_stale_partitions_fs(
    root: &Path,
    ctx: &AlterCtx,
    table: &str,
    authoritative: &[ColumnDef],
    authoritative_table_id: u64,
    authoritative_version: u64,
    include_hot: bool,
) -> Result<()> {
    let cluster_by =
        fs::read_to_string(root.join(format!("{}.cluster", crate::types::column_file_name(table))))
            .ok()
            .map(|text| text.trim().to_string())
            .filter(|text| !text.is_empty());
    for (date, part_root) in scan_partitions(root, table) {
        let schema_path = part_root.join(".schema");
        if !schema_path.exists() {
            continue;
        }
        let parsed = read_schema_file_full(&schema_path)?;
        if parsed.version == authoritative_version && parsed.columns == authoritative {
            continue;
        }
        if !include_hot
            && parsed.version < authoritative_version
            && part_root_is_hot(root, &part_root)
        {
            continue;
        }
        if parsed.version > authoritative_version {
            return Err(Error::SchemaMismatch(format!(
                "partition {} is at schema version {} (newer than authoritative version \
                 {authoritative_version} for table {table:?}); refusing to downgrade",
                part_root.display(),
                parsed.version
            )));
        }
        if parsed.version == authoritative_version {
            return Err(Error::SchemaMismatch(format!(
                "partition {} schema diverges from the authoritative version \
                 {authoritative_version} schema of table {table:?} at the same version; \
                 refusing to guess which is correct",
                part_root.display()
            )));
        }
        if let Some(part_table_id) = parsed.table_id {
            if part_table_id != 0
                && authoritative_table_id != 0
                && part_table_id != authoritative_table_id
            {
                return Err(Error::SchemaMismatch(format!(
                    "partition {} belongs to table id {part_table_id}, not \
                     {authoritative_table_id} (table {table:?}); refusing to repair \
                     across tables",
                    part_root.display()
                )));
            }
        }
        // Synthesise the ops that describe the lag by stable column
        // id. Retype uses the implicit cast matrix (`using_sql:
        // None`): a USING expression from the original ALTER is not
        // recoverable from the lagging partition alone, so a lagging
        // partition whose original ALTER used USING is rebuilt with
        // the implicit conversion instead — still a well-defined
        // roll-forward, and the only case where no exact replay
        // exists. Renames need no op: they are derived from the
        // final schema by column id at build time.
        let mut ops: Vec<AlterOp> = Vec::new();
        for pcol in &parsed.columns {
            match authoritative.iter().find(|c| c.id == pcol.id) {
                None => ops.push(AlterOp::DropColumn { id: pcol.id }),
                Some(bcol) => {
                    if bcol.ty != pcol.ty || bcol.typmod != pcol.typmod {
                        ops.push(AlterOp::RetypeColumn {
                            id: pcol.id,
                            using_sql: None,
                        });
                    }
                }
            }
        }
        for bcol in authoritative {
            if !parsed.columns.iter().any(|pc| pc.id == bcol.id) {
                ops.push(AlterOp::AddColumn { id: bcol.id });
            }
        }
        let spec = AlterSpec {
            txid: next_alter_txid(),
            table: table.to_string(),
            expected_version: parsed.version,
            final_schema: authoritative.to_vec(),
            final_cluster_by: cluster_by.clone(),
            ops,
            target_version: Some(authoritative_version),
        };
        publish_partition(ctx, &spec, authoritative_table_id, &part_root, date, None)?;
    }
    Ok(())
}

/// Write + fsync standalone ALTER/RENAME journal records (each
/// payload = kind byte + `encode_payload`), fsyncing the `.tx` dir
/// so the marker itself is durable before publish begins. The
/// first entry must be the schema change (AlterTable / RenameTable);
/// trailing entries carry the statement's constraint state
/// (`SetTableConstraints`) so a crash between schema publish and
/// the `.constraints` sidecar write is rolled forward coherently.
pub(crate) fn write_alter_journal(root: &Path, entries: &[RecordKind]) -> Result<PathBuf> {
    let Some(first) = entries.first() else {
        return Err(Error::Unsupported(
            "standalone journal for empty record list".to_string(),
        ));
    };
    let (prefix, txid) = match first {
        RecordKind::AlterTable { txid, .. } => ("alter", *txid),
        RecordKind::RenameTable { txid, .. } => ("rename", *txid),
        _ => {
            return Err(Error::Unsupported(
                "standalone journal for non-ALTER/RENAME record".to_string(),
            ))
        }
    };
    for entry in &entries[1..] {
        if !matches!(entry, RecordKind::SetTableConstraints { .. }) {
            return Err(Error::Unsupported(
                "standalone ALTER journal carries only SetTableConstraints companions".to_string(),
            ));
        }
    }
    let tx_dir = root.join(".tx");
    fs::create_dir_all(&tx_dir)?;
    let path = journal_path(root, prefix, txid);
    {
        let mut f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&path)?;
        for entry in entries {
            let mut payload = vec![kind_byte_of(entry)];
            payload.extend_from_slice(&encode_payload(entry)?);
            journal_append_record(&mut f, &payload)?;
        }
        f.sync_all()?;
    }
    // F5 (durability audit): strict dir syncs — the marker must be
    // durable before publish begins (the doc comment always claimed
    // this; the sync was best-effort). The `.tx` entry in the data
    // root is synced too, so creating `.tx` cannot strand the marker.
    crate::partition::sync_dir(&tx_dir)?;
    crate::partition::sync_dir(root)?;
    Ok(path)
}

/// Delete a standalone journal after successful publish/recovery
/// and fsync the `.tx` dir. Strict (F5): on the verified-rollback
/// path a lost unlink would resurrect the journal and replay an
/// ALTER the client was told failed, so callers must surface a
/// failure (ban writes) rather than ignore it.
pub(crate) fn delete_alter_journal(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(Error::Io(e)),
    }
    if let Some(dir) = path.parent() {
        crate::partition::sync_dir(dir)?;
    }
    Ok(())
}

/// Parse every framed (len+CRC) record of a journal file we wrote.
/// A torn/bad frame anywhere decodes the whole journal as absent
/// (the statement never committed its marker), mirroring the COPY
/// journal rule (§2.2).
fn parse_alter_journal(bytes: &[u8]) -> Option<Vec<RecordKind>> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos < bytes.len() {
        if pos + 8 > bytes.len() {
            return None;
        }
        let len = u32::from_le_bytes([bytes[pos], bytes[pos + 1], bytes[pos + 2], bytes[pos + 3]])
            as usize;
        let crc = u32::from_le_bytes([
            bytes[pos + 4],
            bytes[pos + 5],
            bytes[pos + 6],
            bytes[pos + 7],
        ]);
        pos += 8;
        if len == 0 || len > 1 << 26 || pos + len > bytes.len() {
            return None;
        }
        let payload = &bytes[pos..pos + len];
        if crate::repl::log::crc32c(payload) != crc {
            return None;
        }
        let record = decode_payload(payload[0], &payload[1..]).ok()?;
        out.push(record);
        pos += len;
    }
    if out.is_empty() {
        None
    } else {
        Some(out)
    }
}

/// Delete stray `.alter-tmp-<txid>` build dirs (all of them: a
/// journal/WAL roll-forward rebuilds whatever it needs, and a
/// build without a durable marker is garbage by definition).
fn cleanup_alter_tmps(root: &Path) {
    // Tier-aware (N1): stray build dirs may live beside a partition in
    // any configured tier root, not only the hot root.
    let mut roots = vec![root.to_path_buf()];
    for (_, tier_root) in crate::tiering::load_persisted_tiers(root) {
        if !roots.contains(&tier_root) {
            roots.push(tier_root);
        }
    }
    for root in roots {
        let Ok(date_dirs) = fs::read_dir(&root) else {
            continue;
        };
        for date_dir in date_dirs.flatten() {
            let Ok(tables) = fs::read_dir(date_dir.path()) else {
                continue;
            };
            for table in tables.flatten() {
                let Ok(children) = fs::read_dir(table.path()) else {
                    continue;
                };
                for child in children.flatten() {
                    let name = child.file_name();
                    if let Some(name) = name.to_str() {
                        if name.starts_with(".alter-tmp-") || name.starts_with(".alter-decoded-") {
                            let _ = fs::remove_dir_all(child.path());
                        }
                    }
                }
            }
        }
    }
}

/// Standalone ALTER/RENAME journal recovery (design §2.4 step 3,
/// run by `Database::recover_all` beside the COPY journals,
/// before generation cleanup): journals roll forward in txid
/// order (ALTER = fs publish from the record, RENAME = fs
/// rename); torn journals parse as absent and are discarded.
/// Every processed journal is deleted last.
pub(crate) fn recover_alter_and_rename_journals(root: &Path, db: &Database) -> Result<()> {
    let tx_dir = root.join(".tx");
    let mut journals: Vec<(u64, PathBuf)> = Vec::new();
    if let Ok(entries) = fs::read_dir(&tx_dir) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let rest = name
                .strip_prefix("alter-")
                .or_else(|| name.strip_prefix("rename-"));
            if let Some(rest) = rest {
                if let Ok(txid) = rest.parse::<u64>() {
                    journals.push((txid, entry.path()));
                }
            }
        }
    }
    journals.sort_by_key(|(txid, _)| *txid);
    if !journals.is_empty() {
        let planner = crate::Engine::in_memory();
        let ctx = AlterCtx::for_database(db, &planner);
        for (_txid, path) in &journals {
            let bytes = fs::read(path)?;
            if let Some(records) = parse_alter_journal(&bytes) {
                for record in &records {
                    match record {
                        RecordKind::AlterTable {
                            txid,
                            table,
                            expected_version,
                            final_schema,
                            final_cluster_by,
                            ops,
                        } => {
                            let spec = AlterSpec {
                                txid: *txid,
                                table: table.clone(),
                                expected_version: *expected_version,
                                final_schema: final_schema.clone(),
                                final_cluster_by: final_cluster_by.clone(),
                                ops: ops.clone(),
                                target_version: None,
                            };
                            publish_fs(root, &ctx, &spec)?;
                        }
                        RecordKind::RenameTable {
                            old_name, new_name, ..
                        } => {
                            rename_table_fs(root, old_name, new_name)?;
                        }
                        RecordKind::SetTableConstraints { table, payload } => {
                            let state =
                                crate::sql::catalog_meta::EnforcementState::from_text(payload);
                            crate::sql::constraints::write_constraints_file(root, table, &state)?;
                        }
                        other => {
                            return Err(Error::CorruptColumnFile(format!(
                                "standalone schema journal {} carries unexpected record kind {}",
                                path.display(),
                                kind_byte_of(other)
                            )));
                        }
                    }
                }
            }
            // Torn marker: the ALTER never committed; discard (as above).
            let _ = fs::remove_file(path);
        }
        sync_dir_best_effort(&tx_dir);
    }
    cleanup_alter_tmps(root);
    Ok(())
}

// ---------------------------------------------------------------------------
// #205: WAL-mode roll-forward of an ALTER interrupted mid-publish
// ---------------------------------------------------------------------------

/// One partition's on-disk schema state for the startup heal scan.
struct HealPartState {
    date: Date,
    parsed: Option<ParsedSchema>,
    marker_txid: Option<u64>,
}

fn heal_partition_states(root: &Path, table: &str) -> Vec<HealPartState> {
    scan_partitions(root, table)
        .into_iter()
        .map(|(date, part_root)| {
            let parsed = read_schema_file_full(&part_root.join(".schema")).ok();
            let marker_txid =
                fs::read_to_string(resolve_storage_dir(&part_root).join(".alter-complete"))
                    .ok()
                    .and_then(|text| {
                        text.lines().find_map(|l| {
                            l.strip_prefix("txid=")
                                .and_then(|v| v.trim().parse::<u64>().ok())
                        })
                    });
            HealPartState {
                date,
                parsed,
                marker_txid,
            }
        })
        .collect()
}

fn heal_versions(states: &[HealPartState]) -> std::collections::BTreeSet<u64> {
    states
        .iter()
        .filter_map(|s| s.parsed.as_ref().map(|p| p.version))
        .collect()
}

/// #211: the loud refusal for a table whose partitions sit at mixed
/// schema versions with no surviving WAL record to roll them forward.
/// Names the table, every partition's version, why the heal cannot
/// prove the roll-forward (`wal_detail`), and the operator action.
/// This path only READS partition `.schema` files; it never deletes
/// or rewrites data.
fn mixed_schema_error(table: &str, states: &[HealPartState], wal_detail: &str) -> Error {
    let versions: Vec<u64> = heal_versions(states).into_iter().collect();
    let detail: Vec<String> = states
        .iter()
        .map(|s| match &s.parsed {
            Some(p) => format!("{}@v{}", s.date, p.version),
            None => format!("{}@v?", s.date),
        })
        .collect();
    Error::CorruptLog(format!(
        "table {table:?} has partitions at mixed schema versions {versions:?} ({}) \
         with no WAL ALTER_TABLE record left to roll forward in the local WAL \
         ({wal_detail}); refusing to open a half-broken tree — restore this data \
         directory from an offline backup (#211/#205)",
        detail.join(", ")
    ))
}

/// Fail loudly if any table's partitions are at more than one schema
/// version. A completed ALTER publishes every partition to the final
/// version, so a uniform tree (fresh, or ALTER long checkpointed and
/// its WAL truncated away) never trips this; only a tree whose heal
/// cannot be proven does.
fn fail_if_mixed_versions(root: &Path, tables: &[String], wal_detail: &str) -> Result<()> {
    for table in tables {
        let states = heal_partition_states(root, table);
        if heal_versions(&states).len() > 1 {
            return Err(mixed_schema_error(table, &states, wal_detail));
        }
    }
    Ok(())
}

/// #229: the pure-standalone mixed-version refusal (#211) without a
/// second full partition scan.
///
/// What this check protects: a tree left at mixed per-partition
/// schema versions by an ALTER whose roll-forward proof is gone —
/// standalone mode has no WAL, and the `.tx` ALTER journal heal in
/// `Database::open` already ran before this point, so anything still
/// mixed at engine open has no proof and must refuse loudly instead
/// of opening half-broken. That is the whole of the standalone
/// outcome: `heal_interrupted_alter_from_wal` in standalone mode
/// routes every gate (no replication, no WAL, empty/absent WAL) to
/// `fail_if_mixed_versions`, which refuses iff some table carries
/// more than one `#version`; a live `.alter-complete` marker or a
/// split rename alone never refuses there.
///
/// Where the evidence now comes from: `Database::open`'s recovery
/// already reads every partition's `.schema` (several passes), and
/// its last pass (`refresh_damaged_partitions`, after the `.tx`
/// journal roll-forwards and stale-schema repairs have settled the
/// tree) captures the per-table version sets — see
/// [`Database::captured_schema_versions`]. This gate consults that
/// capture: a uniform capture opens with no extra reads at all (the
/// #229 cost), a mixed capture re-scans only the offending table to
/// build the same detailed refusal, and a missing/incomplete
/// capture (read-only opens return above; writer opens always
/// capture, but be safe) falls back to the unchanged full heal.
pub(crate) fn refuse_mixed_versions_standalone(engine: &crate::Engine) -> Result<()> {
    let Backend::Disk { db } = engine.backend() else {
        return Ok(());
    };
    if db.is_read_only() {
        return Ok(());
    }
    let root = db.root().to_path_buf();
    let tables = db.tables().unwrap_or_default();
    let Some(versions) = db.captured_schema_versions() else {
        return heal_interrupted_alter_from_wal(engine);
    };
    for table in &tables {
        let mixed = versions.get(table).is_some_and(|set| set.len() > 1);
        if !mixed {
            continue;
        }
        // Rare path: build the refusal from a fresh scan of this
        // table only, exactly as `fail_if_mixed_versions` would.
        let states = heal_partition_states(&root, table);
        if heal_versions(&states).len() > 1 {
            return Err(mixed_schema_error(
                table,
                &states,
                "standalone mode has no WAL and no surviving .tx ALTER journal \
                 healed this tree",
            ));
        }
        // The capture and the rescan disagree (the tree changed
        // between them): trust the rescan, which is current state.
    }
    Ok(())
}

/// Startup roll-forward for a replicated ALTER (or table RENAME) that
/// a kill interrupted mid-publish (#205).
///
/// The standalone twin is the `.tx` journal roll-forward above, which
/// runs inside `Database::recover_all` before discovery. Replicated
/// modes have no `.tx` journal: the WAL/Raft record is the marker,
/// but discovery runs BEFORE replay and derives the catalog schema
/// from the first partition `.schema` it finds — a partition prefix
/// already published to the new schema therefore makes the catalog
/// "new" while lagging partitions still carry the old `.schema`, and
/// WAL replay then dies on the pre-ALTER Append records (their
/// poison-skip row-count probe opens the lagging partition through
/// the new handle) before it ever reaches the ALTER record whose
/// idempotent-complete branch would have healed them. The same
/// prefix state bricks a flipped-but-schema-pending tree (new
/// generations live, every `.schema` still old, catalog from any
/// already-published partition).
///
/// Fix: before any replay (manual WAL or Raft SM catch-up), if the
/// on-disk partitions of a table disagree on schema version, carry a
/// live `.alter-complete` marker, or sit under both names of a
/// rename, find the pending ALTER/RENAME record in the local WAL and
/// apply it first. `apply_alter_table_record` is idempotent per
/// partition (already-final / flipped-pending / expected-version),
/// so this converges every lagging partition to the recorded final
/// schema; the in-order replay that follows re-applies the same
/// record as a no-op and lands the pre-ALTER records as verified
/// superseded ancestors. A table rename heal finishes the directory
/// renames (`rename_table_fs` is existence-checked per directory)
/// instead of letting the replay-time both-names branch delete the
/// not-yet-renamed partitions and their rows.
///
/// #211: a still-mixed table whose roll-forward cannot be proven —
/// empty/absent WAL, WAL truncated before the ALTER record, or a WAL
/// from another data directory — fails open loudly with `CorruptLog`
/// naming the table, each partition's version, the missing record,
/// and the restore-from-backup action. A completed ALTER publishes
/// every partition to one version, so uniform trees (fresh, or ALTER
/// long checkpointed with its WAL compacted away) never trip it.
///
/// The scan is gated on the cheap on-disk signals above: a clean
/// tree (one version per table, no live marker, no split rename)
/// pays only the per-partition `.schema`/marker reads every open
/// already does elsewhere, and no WAL is read at all. (Pure
/// standalone opens no longer run this scan at all: they consult
/// the version sets recovery captured during `Database::open` —
/// see `refuse_mixed_versions_standalone` (#229).) The
/// marker-only gate scans just the unapplied WAL tail (a pending
/// flipped partition's ALTER record cannot be checkpointed applied
/// — its apply never returned); the mixed-version and split-rename
/// gates scan the retained WAL, which is the rare bricked case.
pub(crate) fn heal_interrupted_alter_from_wal(engine: &crate::Engine) -> Result<()> {
    let Backend::Disk { db } = engine.backend() else {
        return Ok(());
    };
    // A read-only open serves another process's live tree: the writer
    // owns this heal/refusal, and a reader must not write anywhere.
    if db.is_read_only() {
        return Ok(());
    }
    let root = db.root().to_path_buf();
    let tables = db.tables().unwrap_or_default();

    // Cheap on-disk gates.
    let mut any_mixed = false;
    let mut any_marker = false;
    let mut split_rename = false;
    {
        let mut by_table_id: HashMap<u64, String> = HashMap::new();
        for table in &tables {
            let states = heal_partition_states(&root, table);
            if heal_versions(&states).len() > 1 {
                any_mixed = true;
            }
            if states.iter().any(|s| s.marker_txid.is_some()) {
                any_marker = true;
            }
            for s in &states {
                if let Some(id) = s.parsed.as_ref().and_then(|p| p.table_id) {
                    if id != 0 {
                        match by_table_id.get(&id) {
                            Some(other) if other != table => split_rename = true,
                            _ => {
                                by_table_id.entry(id).or_insert_with(|| table.clone());
                            }
                        }
                    }
                }
            }
        }
    }
    if !any_mixed && !any_marker && !split_rename {
        return Ok(());
    }
    // #211: from here on the roll-forward must be PROVEN from a WAL
    // record. Every path that lacks one — no replication/WAL attached
    // (pure standalone: the `.tx` journal heal in `Database::open`
    // already ran, so anything still mixed has no proof), an
    // empty/absent WAL, or a WAL truncated before (or belonging to
    // another data directory than) the ALTER record — fails loudly
    // instead of opening half-broken. Marker-only and split-rename
    // gates without mixed versions keep their existing behaviour:
    // an `.alter-complete` marker rides along in its generation
    // forever, and a completed rename + name reuse legitimately
    // leaves two tables sharing a name-derived `#table` id, so
    // neither alone proves a broken tree.
    let Some(state) = engine.replication() else {
        return fail_if_mixed_versions(
            &root,
            &tables,
            "standalone mode has no WAL and no surviving .tx ALTER journal \
             healed this tree",
        );
    };
    let Some(wal) = state.wal() else {
        return fail_if_mixed_versions(&root, &tables, "no local WAL is attached");
    };
    let first = wal.first_seq();
    let last = wal.last_seq();
    if last == 0 || last < first {
        return fail_if_mixed_versions(
            &root,
            &tables,
            &format!("local WAL is empty/absent (first_seq={first}, last_seq={last})"),
        );
    }
    let start = if any_mixed || split_rename {
        first
    } else {
        state.applied_seq().saturating_add(1).max(first)
    };
    if start > last {
        return fail_if_mixed_versions(
            &root,
            &tables,
            "no unapplied WAL records remain after the applied seq",
        );
    }
    // Collect the schema-change records in the scan range (descending
    // into statement Batches), in log order.
    let mut pending: Vec<(u64, RecordKind)> = Vec::new();
    let mut seq = start;
    while seq <= last {
        let to = seq.saturating_add(511).min(last);
        let frames = wal.read_range_raw(seq, to)?;
        if frames.is_empty() {
            break;
        }
        for frame in &frames {
            let Some(record) = crate::repl::log::decode_frame_bytes(frame)? else {
                continue;
            };
            fn collect(kind: &RecordKind, seq: u64, out: &mut Vec<(u64, RecordKind)>) {
                match kind {
                    RecordKind::Batch { entries } => {
                        for e in entries {
                            collect(e, seq, out);
                        }
                    }
                    RecordKind::AlterTable { .. }
                    | RecordKind::RenameTable { .. }
                    | RecordKind::CreateTable { .. } => {
                        out.push((seq, kind.clone()));
                    }
                    _ => {}
                }
            }
            collect(&record.kind, record.seq, &mut pending);
        }
        seq = to.saturating_add(1);
    }
    for (record_seq, kind) in &pending {
        match kind {
            RecordKind::AlterTable {
                txid,
                table,
                expected_version,
                final_schema,
                final_cluster_by,
                ops,
            } => {
                let mut final_owned = final_schema.clone();
                crate::types::normalize_column_ids(&mut final_owned);
                let final_version = expected_version + 1;
                let states = heal_partition_states(&root, table);
                if states.is_empty()
                    || states.iter().all(|s| {
                        s.parsed
                            .as_ref()
                            .is_some_and(|p| p.version == final_version && p.columns == final_owned)
                    })
                {
                    continue; // already fully published
                }
                let pending_evidence = states.iter().any(|s| {
                    s.parsed.as_ref().is_some_and(|p| {
                        (p.version == final_version && p.columns == final_owned)
                            || (p.version == *expected_version && s.marker_txid == Some(*txid))
                    })
                });
                if !pending_evidence {
                    continue;
                }
                crate::log_line!(
                    "[repl] startup heal: rolling forward interrupted ALTER_TABLE \
                     for {table:?} (record seq {record_seq}) before replay"
                );
                apply_alter_table_record(
                    engine,
                    *txid,
                    table,
                    *expected_version,
                    final_schema,
                    final_cluster_by.as_deref(),
                    ops,
                    *record_seq,
                )?;
                // Discovery seeded the visible watermarks against the
                // pre-heal tree: lagging partitions were skipped
                // (schema mismatch) and flipped partitions were
                // seeded 0 (the old schema names a column file the
                // new generation no longer carries, so the min-count
                // is 0), and the publish swap carried those entries
                // over verbatim. Re-seed absolute physical counts
                // under the healed schema — the same contract
                // discovery seeding uses (open runs after torn-append
                // recovery, so physical == published here).
                // A keyed table's index likewise may miss lagging
                // partitions' rows: rebuild it from disk.
                if let Ok(handle) = engine.lookup_table(table) {
                    let mut entries: Vec<(Date, usize)> = Vec::new();
                    for (date, part_root) in scan_partitions(&root, table) {
                        let part = crate::partition::Partition::new(
                            part_root,
                            date,
                            table.clone(),
                            final_owned.clone(),
                        );
                        entries.push((date, part.physical_min_row_count()));
                    }
                    handle.seed_visible_entries(&entries);
                    if handle.is_keyed() {
                        crate::sql::keyed::rebuild_pk_index(engine, &handle);
                    }
                }
            }
            RecordKind::RenameTable {
                txid: _,
                table_id: _,
                old_name,
                new_name,
            } => {
                // Name reuse: a CreateTable for old_name AFTER this
                // rename means the rename completed long ago and the
                // old name now belongs to a fresh table (which shares
                // the name-derived #table id, so on-disk states alone
                // cannot tell reuse from a split rename). In-order
                // replay owns that history; never roll it forward.
                let reused = pending.iter().any(|(s, k)| {
                    *s > *record_seq
                        && matches!(k, RecordKind::CreateTable { name, .. } if name == old_name)
                });
                if reused {
                    continue;
                }
                let old_states = heal_partition_states(&root, old_name);
                let new_states = heal_partition_states(&root, new_name);
                let id_of = |states: &[HealPartState]| {
                    states
                        .iter()
                        .filter_map(|s| s.parsed.as_ref().and_then(|p| p.table_id))
                        .find(|id| *id != 0)
                };
                let (Some(old_id), Some(new_id)) = (id_of(&old_states), id_of(&new_states)) else {
                    continue;
                };
                if old_id != new_id || old_states.is_empty() || new_states.is_empty() {
                    continue;
                }
                // Both handles must exist for the catalog swap below;
                // with one missing, discovery/replay owns the rename.
                let (Ok(old_handle), Ok(_new_handle)) =
                    (engine.lookup_table(old_name), engine.lookup_table(new_name))
                else {
                    continue;
                };
                crate::log_line!(
                    "[repl] startup heal: finishing interrupted RENAME_TABLE \
                     {old_name:?} -> {new_name:?} (record seq {record_seq}) before replay"
                );
                old_handle.drop_disk_writers();
                rename_table_fs(&root, old_name, new_name)?;
                if let Some(retired) = engine.remove_table(old_name) {
                    retired.mark_retired();
                }
            }
            _ => {}
        }
    }
    // #468: the roll-forward above republished schemas/generations
    // for partitions recovery had registered as damaged against
    // their pre-heal state (flipped generation beside the old
    // `.schema`). Re-derive the damaged registry from the healed
    // tree so those partitions serve reads in this process.
    db.refresh_damaged_partitions();
    // Anything still mixed after the roll-forward has no usable
    // surviving log record to heal from (compacted away, truncated
    // before the ALTER record, or a WAL that belongs to another data
    // directory): fail loudly at open rather than lose rows silently
    // during replay (#205, wording/detail per #211).
    fail_if_mixed_versions(
        &root,
        &tables,
        &format!(
            "scanned seq {start}..={last} and found no usable ALTER_TABLE record \
             for this table at this version; the record may have been compacted \
             away, truncated before the ALTER record, or this WAL may belong to \
             another data directory"
        ),
    )
}
