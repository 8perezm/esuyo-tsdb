use super::*;

/// Column data files covered by the sidecar, in schema order:
/// each column's main file plus its `~var` blob when variable-numeric.
/// The single enumeration lives in `types::column_files`.
pub(super) fn column_sidecar_files(schema: &[ColumnDef]) -> Vec<crate::types::FileStem> {
    crate::types::column_files(schema)
        .into_iter()
        .map(|cf| cf.file)
        .collect()
}

/// Partition root for a storage dir (parent when `storage` is a
/// `gen-NNNNNN` directory, the dir itself for legacy gen 0).
pub(crate) fn partition_root_of_storage(storage: &Path) -> PathBuf {
    match storage.file_name().and_then(|n| n.to_str()) {
        Some(name) if is_generation_name(name) => storage
            .parent()
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| storage.to_path_buf()),
        _ => storage.to_path_buf(),
    }
}

/// #468 strict-manifest verdict for one storage dir: `Some` when a
/// strict manifest's certified prefix fails verification (or the
/// manifest itself refuses to classify), `None` when there is no
/// strict manifest (absent, stale generation/schema, compressed)
/// for legacy/container rules to own.
pub(super) fn strict_manifest_issue(storage: &Path, schema: &[ColumnDef]) -> Option<String> {
    let root = partition_root_of_storage(storage);
    match crate::manifest_recovery::prepare_boot_cut(&root, storage, schema, 0) {
        Ok(Some(cut)) if cut.strict => {
            crate::manifest_recovery::verify_boot_cut_prefix(&cut, storage, schema)
                .err()
                .map(|e| e.to_string())
        }
        Ok(_) => None,
        Err(e) => Some(e.to_string()),
    }
}

/// Offline column-length audit for one storage directory: every
/// column file must describe the same number of complete rows.
///
/// Raw generations: a fixed-width file's length must be a whole
/// number of rows and all columns must agree on the count (a missing
/// file counts as 0 rows, so a missing file beside non-empty columns
/// is unequal). The variable numeric tier stores `rows + 1` offset
/// entries plus a blob: the offsets must be whole entries, start at
/// 0, be non-decreasing, and end exactly at the blob length.
///
/// Compressed generations: the manifest is the row count. Encoded
/// columns must carry a `.cz` container of exactly the recorded
/// payload length whose CRC matches; RAW siblings must be exactly
/// `rows × width` bytes (absent only when the manifest declares 0
/// rows). An unreadable/invalid manifest is itself an issue.
///
/// This is an offline check only (see
/// [`PartitionChecksumReport::length_issues`]): it never fails the
/// walk, it reports. A healthy stopped tree always passes: writers
/// flush whole rows per column, tombstone/update overlays live in
/// separate pointer files, ALTER backfills new columns, and sealed
/// generations are immutable.
pub(crate) fn column_length_issues(storage: &Path, schema: &[ColumnDef]) -> Vec<String> {
    if crate::compression::generation_is_compressed(storage) {
        return compressed_length_issues(storage, schema);
    }
    let mut issues: Vec<String> = Vec::new();
    let mut rows_by_column: Vec<(String, u64)> = Vec::with_capacity(schema.len());
    for def in schema {
        let path = storage.join(crate::types::column_file_name(&def.name));
        let len = match fs::metadata(&path) {
            Ok(meta) => meta.len(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                rows_by_column.push((def.name.clone(), 0));
                continue;
            }
            Err(e) => {
                issues.push(format!("column {:?} unreadable: {e}", def.name));
                rows_by_column.push((def.name.clone(), 0));
                continue;
            }
        };
        if def.is_var_blob_storage() {
            let partial = len % 8;
            if partial != 0 {
                issues.push(format!(
                    "column {:?} length {len} is not a whole number of 8-byte \
                     offset entries (partial offset entry: {partial} trailing \
                     byte(s), {} complete row(s))",
                    def.name,
                    (len / 8).saturating_sub(1)
                ));
            }
            let rows = if len == 0 {
                0
            } else {
                (len / 8).saturating_sub(1)
            };
            rows_by_column.push((def.name.clone(), rows));
            if len >= 8 && partial == 0 {
                if let Some(issue) = var_offsets_issue(def, &path, storage) {
                    issues.push(issue);
                }
            }
        } else {
            let width = def.width() as u64;
            if width == 0 {
                continue;
            }
            let partial = len % width;
            if partial != 0 {
                issues.push(format!(
                    "column {:?} length {len} is not a whole number of rows \
                     (width {width}: {} complete row(s) + {partial} trailing \
                     byte(s) of a partial row)",
                    def.name,
                    len / width
                ));
            }
            rows_by_column.push((def.name.clone(), len / width));
        }
    }
    if rows_by_column.windows(2).any(|w| w[0].1 != w[1].1) {
        let summary = rows_by_column
            .iter()
            .map(|(name, rows)| format!("{name}={rows}"))
            .collect::<Vec<_>>()
            .join(", ");
        issues.push(format!("columns have unequal row counts: {summary}"));
    }
    issues
}

/// Variable-numeric pair audit: offsets start at 0, never decrease,
/// and the final offset is exactly the blob length. Returns the
/// first problem found (one issue per column is enough to flag it).
fn var_offsets_issue(def: &ColumnDef, offsets_path: &Path, storage: &Path) -> Option<String> {
    use std::io::{BufReader, Read as _};
    let blob_name = crate::types::var_blob_file_name(&crate::types::column_file_name(&def.name));
    let blob_len = fs::metadata(storage.join(&blob_name)).map_or(0, |m| m.len());
    let file = match File::open(offsets_path) {
        Ok(f) => f,
        Err(e) => return Some(format!("column {:?} offsets unreadable: {e}", def.name)),
    };
    let mut reader = BufReader::with_capacity(64 * 1024, file);
    let mut prev: Option<u64> = None;
    let mut index: u64 = 0;
    let mut last: u64 = 0;
    loop {
        let mut chunk = [0u8; 8];
        match reader.read_exact(&mut chunk) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
            Err(_) => return None,
        }
        let value = u64::from_le_bytes(chunk);
        if index == 0 && value != 0 {
            return Some(format!(
                "column {:?} offsets[0] is {value}, expected 0 (blob starts at 0)",
                def.name
            ));
        }
        if let Some(p) = prev {
            if value < p {
                return Some(format!(
                    "column {:?} offsets decrease at entry {index} ({p} -> {value})",
                    def.name
                ));
            }
        }
        prev = Some(value);
        last = value;
        index += 1;
    }
    if index == 0 {
        return Some(format!("column {:?} offsets file is empty", def.name));
    }
    if last != blob_len {
        return Some(format!(
            "column {:?} blob {blob_name:?} length {blob_len} disagrees with \
             final offset {last} (offsets describe {} row(s))",
            def.name,
            index.saturating_sub(1)
        ));
    }
    // Issue #280: with the offsets/blob shapes sane, a text-var
    // dictionary reference must name exactly one whole literal
    // record. This is the offline (verify-data) counterpart of the
    // mmap-pair pair-level walk, so an unprotected column file
    // whose reference lands on an interior 0x01 byte of a literal
    // reports corrupt here too, not only when checksummed.
    if def.is_text_var_column() {
        if let Some(issue) = text_var_ref_issue(def, offsets_path, storage) {
            return Some(issue);
        }
    }
    None
}

/// Offline exact-literal audit for one text-var pair (issue #280,
/// see [`var_offsets_issue`]): the first row whose dictionary
/// reference does not name exactly one whole literal record, as an
/// issue string, or `None` when the pair is exact (or unauditable
/// because the blob file is absent — the length audit already
/// flags a missing blob beside non-zero offsets). Offline-only:
/// reads the pair once, never on a query path.
fn text_var_ref_issue(def: &ColumnDef, offsets_path: &Path, storage: &Path) -> Option<String> {
    let blob_name = crate::types::var_blob_file_name(&crate::types::column_file_name(&def.name));
    let blob_path = storage.join(&blob_name);
    if !blob_path.is_file() {
        return None;
    }
    let offsets = match read_var_offsets(offsets_path) {
        Ok(v) => v,
        Err(e) => {
            return Some(format!(
                "column {:?} text-var offsets unreadable: {e}",
                def.name
            ))
        }
    };
    let blob_file = match File::open(&blob_path) {
        Ok(f) => f,
        Err(e) => {
            return Some(format!(
                "column {:?} text-var blob unreadable: {e}",
                def.name
            ))
        }
    };
    // #458/#464/#470: register this transient audit mapping with an
    // owned pin held across the read below (the `Arc<PinnedMmap>`
    // below unpins on drop); on conflict with an in-flight in-place
    // cut, remap from the now-current length. Identity comes from
    // the opened descriptor's metadata.
    let blob_file_meta = blob_file.metadata().ok();
    let blob = if blob_file_meta.as_ref().map_or(0, |m| m.len()) == 0 {
        None
    } else {
        let mut mapped = None;
        for _attempt in 0..1000 {
            let m = match unsafe { Mmap::map(&blob_file) } {
                Ok(m) => m,
                Err(e) => {
                    return Some(format!(
                        "column {:?} text-var blob unreadable: {e}",
                        def.name
                    ))
                }
            };
            let key = blob_file_meta.as_ref().map_or((0, 0), mapping_key);
            match pin_mapping(m, key) {
                Some(pinned) => {
                    mapped = Some(Arc::new(pinned));
                    break;
                }
                None => continue,
            }
        }
        if mapped.is_none() {
            // 1000 conflicts: a cut kept landing in the window.
            // Fail the audit loudly instead of auditing empty bytes.
            return Some(format!(
                "column {:?} text-var blob unreadable: mapping kept racing a concurrent cut",
                def.name
            ));
        }
        mapped
    };
    let bytes: &[u8] = blob.as_ref().map_or(&[], |b| &b[..]);
    crate::types::text_var_pair_first_bad_row(&offsets, bytes).map(|row| {
        format!(
            "column {:?} text-var record for row {row} is torn or malformed \
             (dictionary reference does not point at an exact literal record)",
            def.name
        )
    })
}

/// Compressed-generation length audit (see [`column_length_issues`]).
fn compressed_length_issues(storage: &Path, schema: &[ColumnDef]) -> Vec<String> {
    let plan = match CompressionPlan::load(storage, schema) {
        Ok(Some(plan)) => plan,
        Ok(None) => {
            return vec!["compression manifest missing from a compressed generation".to_string()];
        }
        Err(e) => return vec![format!("compression manifest invalid: {e}")],
    };
    let mut issues: Vec<String> = Vec::new();
    for (idx, def) in schema.iter().enumerate() {
        let Some(line) = plan.line_for(idx) else {
            issues.push(format!(
                "compression manifest has no line for column {:?}",
                def.name
            ));
            continue;
        };
        if plan.is_encoded(idx) {
            let path = storage.join(crate::compress::cz_file_name(
                &crate::types::column_file_name(&def.name),
            ));
            match fs::metadata(&path) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    issues.push(format!(
                        "encoded column {:?} container {} missing (manifest \
                         declares {} payload bytes for {} rows)",
                        def.name,
                        path.display(),
                        line.payload_len,
                        plan.rows
                    ));
                }
                Err(e) => issues.push(format!("encoded column {:?} unreadable: {e}", def.name)),
                Ok(meta) if meta.len() != line.payload_len => {
                    issues.push(format!(
                        "encoded column {:?} length {} != manifest payload_len {} \
                         ({} rows)",
                        def.name,
                        meta.len(),
                        line.payload_len,
                        plan.rows
                    ));
                }
                Ok(meta) => match crc32c_of_prefix(&path, meta.len()) {
                    Ok(crc) if crc != line.payload_crc32c => {
                        issues.push(format!(
                            "encoded column {:?} payload CRC mismatch \
                             (recorded {payload:#010x}, computed {crc:#010x})",
                            def.name,
                            payload = line.payload_crc32c
                        ));
                    }
                    Ok(_) => {}
                    Err(e) => issues.push(format!("encoded column {:?} unreadable: {e}", def.name)),
                },
            }
        } else {
            // RAW sibling (or an all-RAW generation): exactly
            // `rows × width` bytes, absent only at 0 rows — the same
            // rule the reader's cross-check enforces.
            let expected = if def.is_var_blob_storage() {
                (plan.rows + 1) * 8
            } else {
                plan.rows * def.width() as u64
            };
            match fs::metadata(storage.join(crate::types::column_file_name(&def.name))) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    if plan.rows > 0 {
                        issues.push(format!(
                            "raw column {:?} file missing beside compression \
                             manifest declaring {} rows",
                            def.name, plan.rows
                        ));
                    }
                }
                Err(e) => issues.push(format!("raw column {:?} unreadable: {e}", def.name)),
                Ok(meta) if meta.len() != expected => {
                    issues.push(format!(
                        "raw column {:?} length {} != manifest rows {} × width {} \
                         (expected {expected} bytes)",
                        def.name,
                        meta.len(),
                        plan.rows,
                        if def.is_var_blob_storage() {
                            8
                        } else {
                            def.width()
                        }
                    ));
                }
                Ok(_) => {
                    // Issue #280: a raw-sibling text-var pair gets
                    // the same exact-literal audit as a raw
                    // generation (helper no-ops when no blob file
                    // sits beside the offsets).
                    if def.is_text_var_column() {
                        if let Some(issue) = text_var_ref_issue(
                            def,
                            &storage.join(crate::types::column_file_name(&def.name)),
                            storage,
                        ) {
                            issues.push(issue);
                        }
                    }
                }
            }
        }
    }
    issues
}

/// Offline metadata audit for one partition (see
/// [`PartitionChecksumReport::meta_issues`]): `.attrs`, `.layout`,
/// `<symbol>.parted`, the `.schema` `#table` header, and — for every
/// symbol column — that each non-null id is covered by the shared
/// dictionary (`dict_len`; `None` when the dictionary file is missing
/// or unreadable, in which case any used id is flagged). `table_cluster`
/// is the trimmed contents of `<root>/<table>.cluster` when that file
/// exists and parses as a single token.
///
/// Load behaviour this mirrors (measured by damaging each file on a
/// release build): a malformed `.layout` or `.parted` fails the boot
/// or the query (`CorruptColumnFile`); a structurally valid but wrong
/// `.parted` boundary silently serves wrong slices; a `sorted=1` flag
/// on an untouched open partition is trusted verbatim; a missing
/// `.layout` is derived (never flagged). Checks are linear-time and
/// read-only; the expensive ones (body CRC, symbol scans) only run
/// where the descriptors claim sealed/clustered state.
/// Returns `(issues, warns)`: `issues` are META-class findings
/// (corruption), `warns` are WARN-class (see
/// [`PartitionChecksumReport::meta_warns`]). This one function is
/// the single rule shared by `admin verify-data` and the offline
/// backup pre-check (which refuses only on `issues`), so the two
/// gates cannot disagree about a tree: a shape classified WARN
/// here passes both, a shape classified META fails both.
pub(crate) fn metadata_issues(
    part_root: &Path,
    storage: &Path,
    schema: &[ColumnDef],
    dict_len: Option<usize>,
    table_cluster: Option<&str>,
    accepted_table_ids: &[u64],
) -> (Vec<String>, Vec<String>) {
    let mut issues = Vec::new();
    let mut warns = Vec::new();
    attrs_issues(part_root, storage, schema, &mut issues);
    text_sidecar_issues(storage, schema, &mut issues);
    compression_manifest_issues(storage, schema, &mut issues);
    layout_issues(part_root, storage, schema, &mut issues, &mut warns);
    schema_header_issues(part_root, accepted_table_ids, &mut issues);
    for def in schema.iter().filter(|d| d.ty == ColumnType::Symbol) {
        parted_and_coverage_issues(storage, def, dict_len, &mut issues);
    }
    if let Some(cfg) = table_cluster {
        // Sealed cluster config cross-check: a partition whose live
        // parted index and `.attrs` cluster line agree on column C
        // while `<table>.cluster` names a different column has one
        // of the two files damaged (the seal writers keep them equal).
        let attrs_cluster = attributes::read_cluster(part_root);
        if let Some(attrs_col) = &attrs_cluster {
            if attrs_col != cfg {
                for def in schema.iter().filter(|d| d.ty == ColumnType::Symbol) {
                    if let Ok(Some(pi)) = PartedIndex::load(storage, &def.name) {
                        if pi.body_rows() > 0 && def.name == *attrs_col {
                            issues.push(format!(
                                "<table>.cluster names {cfg:?} but this partition's sealed \
                                 cluster column is {attrs_col:?}"
                            ));
                            break;
                        }
                    }
                }
            }
        }
    }
    (issues, warns)
}

/// `.compression` manifest audit (issues #390/#395): when a manifest
/// file exists it must strict-parse (header CRC + canonical text) and
/// validate against the schema — the same `CompressionPlan::load` the
/// engine runs at open. `verify-data`, offline backup (via
/// `metadata_issues`) and online backup (via the staged-tree scan in
/// `ops`) therefore all refuse a byte-flipped manifest instead of
/// shipping it. Absent manifest = raw generation, never flagged.
fn compression_manifest_issues(storage: &Path, schema: &[ColumnDef], issues: &mut Vec<String>) {
    if !storage.join(crate::compress::MANIFEST_FILE_NAME).is_file() {
        return;
    }
    if let Err(e) = CompressionPlan::load(storage, schema) {
        issues.push(format!(".compression manifest invalid: {e}"));
    }
}

/// TEXT sidecar audit (issue #290): `<col>.tid` / `<col>.tdict` /
/// `<col>.tgi` are derived cold-read sidecars for a text-var column.
/// This build's reader derives ids from the offsets+blob pair and
/// never trusts those files, but a stray, foreign-generation or
/// damaged triple must not pass `verify-data` / the backup
/// pre-check silently (it could be copied into a tree a trusting
/// build serves). A present triple is clean only when `.checksums`
/// lists all three files with matching length+CRC32C — the same
/// certification a writer must complete in the same publish. An
/// incomplete triple, an unlisted file, or a CRC/length mismatch is
/// a META issue; an absent triple is never flagged.
///
/// Issue #565/#566: derived names are built from the escaped
/// column stem (`column_file_name`), which never contains `.`, so
/// a legal quoted dotted column (`"col.tid"` — file `col%2Etid`)
/// can never be mistaken for (or overwritten by) a derived
/// sidecar (`col.tid`).
fn text_sidecar_issues(storage: &Path, schema: &[ColumnDef], issues: &mut Vec<String>) {
    // `.checksums` entries, parsed once: `None` when the sidecar is
    // absent or unparseable (its own corruption verdict rides on
    // the checksum report; here it simply certifies nothing).
    let entries: Option<HashMap<crate::types::FileStem, (u64, u32)>> =
        match fs::read(storage.join(CHECKSUMS_FILE)) {
            Ok(bytes) => parse_checksums(&bytes)
                .ok()
                .map(|es| es.into_iter().map(|(n, l, c)| (n, (l, c))).collect()),
            Err(_) => None,
        };
    for def in schema.iter().filter(|d| d.is_text_var_column()) {
        let stem = crate::types::column_file_name(&def.name);
        let names = [
            format!("{stem}.tid"),
            format!("{stem}.tdict"),
            format!("{stem}.tgi"),
        ];
        let present: Vec<bool> = names.iter().map(|n| storage.join(n).is_file()).collect();
        if !present.iter().any(|p| *p) {
            continue;
        }
        if !present.iter().all(|p| *p) {
            let missing: Vec<&str> = names
                .iter()
                .zip(&present)
                .filter(|(_, p)| !**p)
                .map(|(n, _)| n.as_str())
                .collect();
            issues.push(format!(
                "TEXT sidecar triple for column {:?} in {} is incomplete \
                 (.tid/.tdict/.tgi sidecar present but {} missing) — \
                 uncertified derived sidecars are never trusted (#290)",
                def.name,
                storage.display(),
                missing.join(", ")
            ));
            continue;
        }
        for name in &names {
            let path = storage.join(name);
            let certified = match (
                &entries,
                entries
                    .as_ref()
                    .and_then(|e| e.get(&crate::types::FileStem::from_encoded(name))),
            ) {
                (Some(_), Some(&(recorded_len, recorded_crc))) => {
                    let len_ok = fs::metadata(&path).is_ok_and(|m| m.len() == recorded_len);
                    len_ok && crc32c_of_prefix(&path, recorded_len).is_ok_and(|c| c == recorded_crc)
                }
                _ => false,
            };
            if !certified {
                issues.push(format!(
                    "TEXT sidecar {name} for column {:?} in {} is not certified \
                     by .checksums (missing entry or length/CRC mismatch) — \
                     uncertified .tid/.tdict/.tgi sidecars must never serve \
                     rows (#290)",
                    def.name,
                    storage.display()
                ));
            }
        }
    }
}

/// `.attrs` audit: strict record shapes (`sorted`/`grouped`/
/// `cluster`/`text_dict` — every line kind the writers produce),
/// no duplicate records, every named column must exist (cluster
/// column must be a symbol column; `text_dict` columns must be
/// TEXT columns),
/// the `#end` CRC trailer (required since issue #390 — pre-trailer
/// files are flagged here and distrusted by the readers at open) must
/// match, and a
/// `sorted=1` flag on the timestamp column must be true of the raw
/// timestamp file (the engine trusts it on untouched open partitions;
/// recovery repairs it on sealed ones, which is exactly why the
/// offline check belongs here).
fn attrs_issues(part_root: &Path, storage: &Path, schema: &[ColumnDef], issues: &mut Vec<String>) {
    let path = part_root.join(".attrs");
    let bytes = match fs::read(&path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return,
        Err(e) => {
            issues.push(format!(".attrs unreadable: {e}"));
            return;
        }
    };
    let text = match std::str::from_utf8(&bytes) {
        Ok(t) => t,
        Err(_) => {
            issues.push(".attrs is not valid UTF-8".to_string());
            return;
        }
    };
    // Every writer terminates the file with a newline; a missing one
    // means the tail was cut (the loader would silently drop the
    // partial final record — and with it any flags it carried).
    if !bytes.ends_with(b"\n") {
        issues.push(".attrs does not end with a newline (truncated?)".to_string());
    }
    let mut malformed_lines = 0usize;
    let mut seen_sorted: Vec<&str> = Vec::new();
    let mut seen_grouped: Vec<&str> = Vec::new();
    let mut seen_text_dict: Vec<&str> = Vec::new();
    let mut text_dict_lines = 0usize;
    let mut cluster_lines = 0usize;
    let mut trailer: Option<(usize, &str)> = None; // (byte offset of line, hex)
    let mut offset = 0usize;
    for line in text.split_inclusive('\n') {
        let trimmed = line.trim();
        if let Some(hex) = trimmed.strip_prefix("#end ") {
            trailer = Some((offset, hex.trim()));
        } else if !trimmed.is_empty() && !trimmed.starts_with('#') {
            let toks: Vec<&str> = trimmed.split_whitespace().collect();
            match toks.as_slice() {
                ["sorted", col, flag] if *flag == "0" || *flag == "1" => {
                    if seen_sorted.contains(col) {
                        issues.push(format!(
                            ".attrs has a duplicate `sorted` record for {col:?}"
                        ));
                    }
                    seen_sorted.push(col);
                    if !schema.iter().any(|d| d.name == *col) {
                        issues.push(format!(
                            ".attrs `sorted` record names column {col:?} which is not in the schema"
                        ));
                    }
                    if *flag == "1" {
                        if let Some(def) = schema
                            .iter()
                            .find(|d| d.is_timestamp_column() && d.name == *col)
                        {
                            let ts_path = storage.join(crate::types::column_file_name(&def.name));
                            if ts_path.is_file() && is_sorted_i64_file(&ts_path) == Some(false) {
                                issues.push(format!(
                                    ".attrs claims column {col:?} is sorted but its data \
                                     is not in non-decreasing order"
                                ));
                            }
                        }
                    }
                }
                ["grouped", col, flag] if *flag == "0" || *flag == "1" => {
                    if seen_grouped.contains(col) {
                        issues.push(format!(
                            ".attrs has a duplicate `grouped` record for {col:?}"
                        ));
                    }
                    seen_grouped.push(col);
                    if !schema.iter().any(|d| d.name == *col) {
                        issues.push(format!(
                            ".attrs `grouped` record names column {col:?} which is not in the schema"
                        ));
                    }
                }
                ["text_dict", cols] => {
                    // #273/#289: the sealed-TEXT writer's record of
                    // which TEXT columns carry a persisted sidecar.
                    // Same discipline as `grouped`, plus the
                    // comma-list shape: every named column must
                    // exist, be a TEXT column, and appear once (no
                    // empty entries from leading/trailing/doubled
                    // commas); a second `text_dict` line is damage.
                    text_dict_lines += 1;
                    if text_dict_lines > 1 {
                        issues.push(".attrs has more than one `text_dict` record".to_string());
                    }
                    for col in cols.split(',') {
                        if col.is_empty() {
                            issues.push(
                                ".attrs `text_dict` record has an empty column name".to_string(),
                            );
                            continue;
                        }
                        if seen_text_dict.contains(&col) {
                            issues.push(format!(
                                ".attrs has a duplicate `text_dict` record entry for {col:?}"
                            ));
                            continue;
                        }
                        seen_text_dict.push(col);
                        match schema.iter().find(|d| d.name == col) {
                            Some(def) if def.is_text_var_column() => {}
                            Some(_) => issues.push(format!(
                                ".attrs `text_dict` record names {col:?}, which is not a text column"
                            )),
                            None => issues.push(format!(
                                ".attrs `text_dict` record names column {col:?} which is not in the schema"
                            )),
                        }
                    }
                }
                ["cluster", col] => {
                    cluster_lines += 1;
                    if cluster_lines > 1 {
                        issues.push(".attrs has more than one `cluster` record".to_string());
                    }
                    match schema.iter().find(|d| d.name == *col) {
                        Some(def) if def.ty == ColumnType::Symbol => {}
                        Some(_) => issues.push(format!(
                            ".attrs `cluster` record names {col:?}, which is not a symbol column"
                        )),
                        None => issues.push(format!(
                            ".attrs `cluster` record names column {col:?} which is not in the schema"
                        )),
                    }
                }
                _ => {
                    malformed_lines += 1;
                    if malformed_lines <= 16 {
                        issues.push(format!(".attrs has a malformed record line {trimmed:?}"));
                    } else if malformed_lines == 17 {
                        // Cap the flood: a 1 MB garbage `.attrs` must
                        // not become 100k META lines. One summary
                        // issue still fails the partition.
                        issues.push(
                            ".attrs has further malformed record lines \
                             (suppressed after 16)"
                                .to_string(),
                        );
                        break;
                    }
                }
            }
        }
        offset += line.len();
    }
    // The `#end` CRC trailer is required (issue #390): every writer
    // emits it, so a missing trailer is a pre-CRC file or a truncated
    // tail — the readers distrust both shapes at open, and the audit
    // must not silently accept what open refuses to trust.
    match trailer {
        None => issues.push(
            ".attrs has no `#end` CRC trailer (missing or truncated; \
             every current writer emits one)"
                .to_string(),
        ),
        Some((at, hex)) => {
            let want = u32::from_str_radix(hex, 16).ok().filter(|_| hex.len() == 8);
            match want {
                None => issues.push(format!(".attrs `#end` trailer is malformed: {hex:?}")),
                Some(want) if crc32c_fast(&bytes[..at]) != want => {
                    issues.push(
                        ".attrs `#end` trailer CRC mismatch (file contents were altered \
                         after the flags were written)"
                            .to_string(),
                    );
                }
                _ => {}
            }
        }
    }
}

/// `.layout` audit: the persisted descriptor must parse (the engine
/// refuses boot otherwise) and, when it describes a sealed body, must
/// agree with the live generation it names — `.parted` offsets CRC,
/// full-body content CRC (raw generations), and codec CRC. A torn
/// seal publish (CURRENT flipped, root `.layout` not yet rewritten)
/// is exempted exactly when the generation's own marker descriptor
/// matches the live generation: startup heals that shape.
fn layout_issues(
    part_root: &Path,
    storage: &Path,
    schema: &[ColumnDef],
    issues: &mut Vec<String>,
    warns: &mut Vec<String>,
) {
    let desc = match LayoutDesc::read_from(part_root) {
        Ok(Some(d)) => d,
        Ok(None) => return, // absent derives at load; never flagged
        Err(e) => {
            issues.push(format!(".layout invalid: {e}"));
            return;
        }
    };
    // ALTER-built generation: the ALTER publish flips CURRENT to a
    // rebuilt generation WITHOUT rewriting the root `.layout`
    // (only the seal/compress flip writers do), so the descriptor's
    // body/parted/codec CRCs describe the pre-ALTER body and are
    // stale by construction. The parse check above still applies
    // (that shape is class-A damage everywhere); the value
    // comparisons below are skipped. A later SEAL/COMPRESS of the
    // partition publishes a fresh descriptor in a generation
    // without the marker, restoring full validation.
    if storage.join(".alter-complete").exists() {
        return;
    }
    // Live parted index (any symbol column) + its offsets CRC.
    let mut live_parted: Option<(String, PartedIndex, u32)> = None;
    for def in schema.iter().filter(|d| d.ty == ColumnType::Symbol) {
        if let Ok(Some(pi)) = PartedIndex::load(storage, &def.name) {
            let mut buf = Vec::with_capacity(pi.offsets().len() * 8);
            for &o in pi.offsets() {
                buf.extend_from_slice(&o.to_le_bytes());
            }
            live_parted = Some((def.name.clone(), pi, crc32c_fast(&buf)));
            break;
        }
    }
    let compressed = crate::compression::generation_is_compressed(storage);
    // Stale-descriptor pair (WARN class): the root `.layout` and the
    // live generation's marker copy are byte-identical descriptors
    // (every field, epoch included), yet disagree with the live body
    // CRC. That is exactly the shape an ALTER publish leaves:
    // `ALTER TABLE ... DROP COLUMN` (and TYPE changes) rebuild the
    // live generation over the new schema WITHOUT rewriting either
    // `.layout` copy — only the seal/compress flip writers rewrite
    // them, and they rewrite both together. The loader
    // (`current_layout_desc`) returns the persisted descriptor
    // verbatim and never recomputes `body_crc`; it is only a fence
    // token inside delete/update pointers, so a stale pair loads
    // cleanly and serves correct data. A false positive (refusing
    // a healthy tree) is worse than a miss, so body-CRC mismatches
    // in this shape are WARN, never META. Single-file damage
    // breaks the pair (root != marker) and stays META below; the
    // torn-publish exemption (marker matches live, root stale) is
    // checked first and stays silent, as before. Parted/rows/codec
    // comparisons are NOT downgraded: ALTER publishes preserve
    // rows and offsets, and codec damage keeps its own checks.
    let pair_consistent =
        storage != part_root && matches!(LayoutDesc::read_from(storage), Ok(Some(m)) if m == desc);
    let push_body_crc_finding = |issues: &mut Vec<String>, warns: &mut Vec<String>, msg: String| {
        if pair_consistent {
            warns.push(format!(
                "{msg} — root and generation-marker `.layout` agree with each \
                 other but not with the live body: the descriptor pair is stale \
                 by construction (an ALTER publish does not rewrite `.layout`); \
                 the engine loads this shape cleanly"
            ));
        } else {
            issues.push(msg);
        }
    };
    // Torn-publish exemption: the generation marker descriptor
    // matches the live generation on every field the root descriptor
    // is being compared on (epoch deliberately excluded).
    let marker_matches =
        |body_rows: u64, parted_crc: u32, body_crc: Option<u32>, codec_crc: u32| {
            let Ok(Some(marker)) = LayoutDesc::read_from(storage) else {
                return false;
            };
            marker.body_rows == body_rows
                && marker.parted_crc == parted_crc
                && body_crc.is_none_or(|c| marker.body_crc == c)
                && (codec_crc == 0 || marker.codec_crc == codec_crc)
        };
    if desc.body_rows == 0 {
        // Two legitimate shapes: an unsealed/epoch-only descriptor
        // (all CRCs zero, no parted), and a seal (or compress) of an
        // EMPTY partition (parted present with body 0; its CRCs are
        // over the empty offsets/body and are nonzero). A nonzero
        // codec_crc is legitimate on a compressed generation in
        // both shapes and is validated like any other generation.
        match &live_parted {
            Some((_, pi, pi_crc)) => {
                if pi.body_rows() != 0 || *pi_crc != desc.parted_crc {
                    if !marker_matches(pi.body_rows() as u64, *pi_crc, None, desc.codec_crc) {
                        issues.push(format!(
                            ".layout disagrees with the live parted index (layout \
                             body_rows=0 parted_crc={:#010x}, live body_rows={} \
                             parted_crc={:#010x})",
                            desc.parted_crc,
                            pi.body_rows(),
                            pi_crc
                        ));
                    }
                } else if !compressed {
                    match body_content_crc(storage, schema, 0) {
                        Ok(computed) if computed != desc.body_crc => {
                            if !marker_matches(0, *pi_crc, Some(computed), desc.codec_crc) {
                                push_body_crc_finding(
                                    issues,
                                    warns,
                                    format!(
                                        ".layout body_crc={:#010x} does not match the sealed \
                                         body content (computed {computed:#010x} over 0 rows)",
                                        desc.body_crc
                                    ),
                                );
                            }
                        }
                        Ok(_) => {}
                        Err(e) => push_body_crc_finding(
                            issues,
                            warns,
                            format!(".layout body content unreadable over 0 rows: {e}"),
                        ),
                    }
                }
            }
            None => {
                if desc.parted_crc != 0 || desc.body_crc != 0 {
                    issues.push(format!(
                        ".layout records body_rows=0 but non-zero parted/body CRCs \
                         (parted_crc={:#010x} body_crc={:#010x}) with no live \
                         parted index",
                        desc.parted_crc, desc.body_crc
                    ));
                }
            }
        }
        if desc.codec_crc != 0 {
            let computed = match CompressionPlan::load(storage, schema) {
                Ok(Some(plan)) => plan.computed_codec_crc(storage, schema).ok(),
                _ => None,
            };
            let (m_rows, m_parted_crc) = match &live_parted {
                Some((_, pi, pi_crc)) => (pi.body_rows() as u64, *pi_crc),
                None => (0, desc.parted_crc),
            };
            if computed != Some(desc.codec_crc)
                && !marker_matches(m_rows, m_parted_crc, None, computed.unwrap_or(0))
            {
                issues.push(format!(
                    ".layout codec_crc={:#010x} does not match the live compression \
                     manifest and containers",
                    desc.codec_crc
                ));
            }
        }
        return;
    }
    let Some((_, pi, pi_crc)) = &live_parted else {
        issues.push(format!(
            ".layout records {} sealed body rows but the live generation has \
             no valid parted index",
            desc.body_rows
        ));
        return;
    };
    if (pi.body_rows() as u64) != desc.body_rows || *pi_crc != desc.parted_crc {
        if !marker_matches(pi.body_rows() as u64, *pi_crc, None, desc.codec_crc) {
            issues.push(format!(
                ".layout disagrees with the live parted index (layout body_rows={} \
                 parted_crc={:#010x}, live body_rows={} parted_crc={:#010x})",
                desc.body_rows,
                desc.parted_crc,
                pi.body_rows(),
                pi_crc
            ));
        }
        // Body/codec comparisons need the rows to line up; the
        // mismatch above already flags this partition.
        return;
    }
    if !compressed {
        // Raw generation: the persisted body_crc is the full-body
        // content CRC over the first body_rows rows.
        match body_content_crc(storage, schema, desc.body_rows) {
            Ok(computed) if computed != desc.body_crc => {
                if !marker_matches(
                    pi.body_rows() as u64,
                    *pi_crc,
                    Some(computed),
                    desc.codec_crc,
                ) {
                    push_body_crc_finding(
                        issues,
                        warns,
                        format!(
                            ".layout body_crc={:#010x} does not match the sealed body \
                             content (computed {computed:#010x} over {} rows)",
                            desc.body_crc, desc.body_rows
                        ),
                    );
                }
            }
            Ok(_) => {}
            Err(e) => push_body_crc_finding(
                issues,
                warns,
                format!(".layout body content unreadable: {e}"),
            ),
        }
    }
    // Compressed generations carry a content body_crc the derived
    // run-based CRC cannot reproduce (see the seal-heal notes), so
    // body_crc is never compared there; codec_crc is.
    if desc.codec_crc != 0 {
        let codec_ok = match CompressionPlan::load(storage, schema) {
            Ok(Some(plan)) => plan
                .computed_codec_crc(storage, schema)
                .map(|c| c == desc.codec_crc)
                .unwrap_or(false),
            _ => false,
        };
        if !codec_ok && !marker_matches(pi.body_rows() as u64, *pi_crc, None, 0) {
            issues.push(format!(
                ".layout codec_crc={:#010x} does not match the live compression \
                 manifest and containers",
                desc.codec_crc
            ));
        }
    }
    let rows = live_partition_rows(part_root, schema) as u64;
    if desc.body_rows > rows
        && !marker_matches(pi.body_rows() as u64, *pi_crc, None, desc.codec_crc)
    {
        issues.push(format!(
            ".layout body_rows={} exceeds the partition's {rows} rows",
            desc.body_rows
        ));
    }
}

/// Parse the `name_epoch` lines of `<root>/.repl_state` (offline,
/// read-only): table name -> table id recorded for its current
/// generation (`0` = the name is currently absent). Malformed lines
/// are ignored, mirroring the loader (`ReplState::load`).
fn read_name_epoch_table_ids(root: &Path) -> HashMap<String, u64> {
    let mut out = HashMap::new();
    let Ok(text) = fs::read_to_string(root.join(".repl_state")) else {
        return out;
    };
    for line in text.lines() {
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        if key.trim() != "name_epoch" {
            continue;
        }
        let mut parts = value.trim_end().split('\t');
        let (Some(hex_name), Some(_seq), Some(id), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            continue;
        };
        if hex_name.len() % 2 != 0 {
            continue;
        }
        let bytes: Option<Vec<u8>> = hex_name
            .as_bytes()
            .chunks(2)
            .map(|chunk| {
                std::str::from_utf8(chunk)
                    .ok()
                    .and_then(|hex| u8::from_str_radix(hex, 16).ok())
            })
            .collect();
        let Some(bytes) = bytes else { continue };
        let Ok(name) = String::from_utf8(bytes) else {
            continue;
        };
        if let Ok(id) = id.parse::<u64>() {
            out.insert(name, id);
        }
    }
    out
}

/// `.schema` `#table` ids the offline audit accepts, per table name.
///
/// The `#table` id is the table's *identity*, not a function of its
/// current name (#210): `stable_table_id` derives it from the name at
/// CREATE time — the one moment every node can agree without a
/// registry — and from then on it is carried across renames (the
/// `RenameTable` record's `table_id`, the durable `name_epoch` map,
/// snapshot manifests, and the startup heal's split-rename detection
/// all treat it as the identity that survives a name change). So a
/// clean `ALTER TABLE t RENAME TO t2` legitimately leaves every
/// partition stamped with `stable_table_id("t")`, and an audit that
/// demands the *current* name's id rejects every renamed table
/// forever.
///
/// Accepted ids for a table are therefore:
/// - the name-derived id of the current name (never renamed, or
///   renamed back), and
/// - the identity proven by the tree itself: the `name_epoch` id
///   recorded for the current name in `.repl_state` when present
///   and nonzero (the authoritative offline evidence on a
///   replicated/manual tree: CREATE, RENAME (both the direct path
///   and WAL replay), DROP and snapshot install all persist a
///   nonzero epoch id for every live name, so a table that has
///   partitions but whose epoch line is missing or `0` while the
///   tree carries epoch evidence contradicts its own state and
///   is flagged, never silently accepted).
///
/// The single-consistent-id fallback applies **only** to a tree
/// with no epoch evidence at all (no parseable `name_epoch` line
/// anywhere): an in-memory/embedded tree or one written before
/// epoch records existed. There, internal consistency is the only
/// evidence — a table-wide consistent id is exactly what a
/// completed rename leaves behind — so that one id is accepted
/// too. The fallback is deliberately tree-wide, not per table:
/// with any epoch line present, a foreign id on a table whose own
/// line was removed or zeroed is damage, not a rename (a real
/// rename into that name always wrote its nonzero line).
///
/// A flipped digit is still caught whenever the tree carries
/// redundancy against it: with epoch evidence present any id
/// that is neither the name-derived nor the recorded epoch id is
/// flagged, and in an epoch-less tree a partition disagreeing
/// with its siblings (and with the name-derived id) is flagged.
/// What no offline audit can distinguish is a *uniformly* rewritten
/// id in an epoch-less tree from a completed rename — the bytes are
/// identical — so that shape is accepted, as every legitimately
/// renamed tree requires. Name reuse after a rename (both the
/// renamed table and a fresh table under the old name carrying the
/// same name-derived genesis id) is a legitimate state here; the
/// replicated consumers that must not conflate the two generations
/// distinguish them by log position (`name_epoch` seq + stale-record
/// skip), not by this header.
pub(crate) fn accepted_table_ids_by_table(root: &Path) -> HashMap<String, Vec<u64>> {
    let epochs = read_name_epoch_table_ids(root);
    let mut distinct: HashMap<String, Vec<u64>> = HashMap::new();
    if let Ok(date_dirs) = fs::read_dir(root) {
        for date_entry in date_dirs.flatten() {
            let date_path = date_entry.path();
            if !date_path.is_dir() {
                continue;
            }
            let Ok(table_dirs) = fs::read_dir(&date_path) else {
                continue;
            };
            for table_entry in table_dirs.flatten() {
                let part_root = table_entry.path();
                if !part_root.is_dir() {
                    continue;
                }
                let table = table_entry.file_name().to_string_lossy().into_owned();
                let entry = distinct.entry(table).or_default();
                if let Ok(parsed) = crate::types::read_schema_file_full(&part_root.join(".schema"))
                {
                    if let Some(id) = parsed.table_id {
                        if !entry.contains(&id) {
                            entry.push(id);
                        }
                    }
                }
            }
        }
    }
    // The consistent-id fallback is gated on the WHOLE tree having
    // no epoch evidence (no parseable `name_epoch` line at all), not
    // on this table's line alone (#227): when any line exists, a
    // missing/`0` line for a table that still has partitions whose
    // id is neither name-derived nor epoch-recorded is flagged.
    let has_epoch_evidence = !epochs.is_empty();
    let mut out: HashMap<String, Vec<u64>> = HashMap::new();
    for (table, ids) in distinct {
        let mut accepted = vec![crate::types::stable_table_id(&table)];
        if let Some(epoch_id) = epochs.get(&table).copied().filter(|id| *id != 0) {
            accepted.push(epoch_id);
        } else if !has_epoch_evidence && ids.len() == 1 {
            accepted.push(ids[0]);
        }
        accepted.sort_unstable();
        accepted.dedup();
        out.insert(table, accepted);
    }
    out
}

/// `.schema` `#table` header audit: when present, the id must be one
/// of the table's accepted identity ids (see
/// [`accepted_table_ids_by_table`]) — the current name's derived id,
/// the `name_epoch`-proven identity, or (only in a tree with no
/// epoch evidence at all) the table-wide consistent identity a
/// rename carries. `#version` has no offline redundancy
/// and is not checked here.
fn schema_header_issues(part_root: &Path, accepted_table_ids: &[u64], issues: &mut Vec<String>) {
    // Writers terminate every line (and the file) with `\n`; a
    // missing final newline means the tail was cut — the schema
    // reader silently drops the partial last column line.
    if let Ok(bytes) = fs::read(part_root.join(".schema")) {
        if !bytes.is_empty() && !bytes.ends_with(b"\n") {
            issues.push(".schema does not end with a newline (truncated?)".to_string());
        }
    }
    let Some(table) = part_root.file_name().and_then(|n| n.to_str()) else {
        return;
    };
    if let Ok(parsed) = crate::types::read_schema_file_full(&part_root.join(".schema")) {
        if let Some(id) = parsed.table_id {
            if !accepted_table_ids.contains(&id) {
                issues.push(format!(
                    ".schema #table id {id} does not match table {table:?} \
                     (accepted ids {accepted_table_ids:?})"
                ));
            }
        }
    }
}

/// Streaming audit of one symbol column: `.parted` structural load,
/// parted-slice contents against the raw ids (raw generations only —
/// an encoded `.cz` column has no raw bytes to compare), and
/// dictionary coverage of every non-null id.
fn parted_and_coverage_issues(
    storage: &Path,
    def: &ColumnDef,
    dict_len: Option<usize>,
    issues: &mut Vec<String>,
) {
    // Declared TEXT/VARCHAR columns (issue #226) hold offsets, not
    // dictionary ids: no parted/coverage audit applies (their pair
    // is audited by `var_offsets_issue` via the length audit).
    if def.is_text_var_column() {
        return;
    }
    use std::io::Read as _;
    let parted = match PartedIndex::load(storage, &def.name) {
        Ok(pi) => pi,
        Err(e) => {
            issues.push(format!(
                "parted index for {col:?} invalid: {e}",
                col = def.name
            ));
            None
        }
    };
    let col_path = storage.join(crate::types::column_file_name(&def.name));
    let Ok(file) = File::open(&col_path) else {
        return; // absent (encoded column or missing file): length audit owns it
    };
    let offsets: Vec<u64> = parted
        .as_ref()
        .map(|pi| pi.offsets().to_vec())
        .unwrap_or_default();
    let body_rows = parted.as_ref().map_or(0, |pi| pi.body_rows());
    let num_symbols = parted.as_ref().map_or(0, |pi| pi.num_symbols());
    let mut reader = std::io::BufReader::with_capacity(64 * 1024, file);
    let mut buf = [0u8; 64 * 1024];
    let mut row: u64 = 0;
    let mut slot: usize = 0;
    let mut parted_flagged = false;
    let mut coverage_flagged = false;
    // Issue #560: when a `.gidx` sits beside this column, collect the
    // ids so the grouped index can be checked against the slice it
    // claims to describe (a foreign-generation `.gidx` with the same
    // row count is a permutation-valid file serving wrong rows).
    let has_gidx = crate::attributes::GroupIndex::file_path(storage, &def.name).is_file();
    let mut ids: Vec<u32> = Vec::new();
    loop {
        let n = match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => n,
            Err(_) => break,
        };
        for chunk in buf[..n].as_chunks::<4>().0 {
            let id = u32::from_le_bytes(*chunk);
            if has_gidx {
                ids.push(id);
            }
            if id != crate::types::SYMBOL_NULL && !coverage_flagged {
                match dict_len {
                    Some(len) if (id as usize) >= len => {
                        issues.push(format!(
                            "symbol column {col:?} uses dictionary id {id} but the \
                             dictionary holds only {len} entries",
                            col = def.name
                        ));
                        coverage_flagged = true;
                    }
                    None => {
                        issues.push(format!(
                            "symbol column {col:?} uses dictionary id {id} but the \
                             symbol dictionary is missing or unreadable",
                            col = def.name
                        ));
                        coverage_flagged = true;
                    }
                    _ => {}
                }
            }
            if parted.is_some() && row < body_rows as u64 && !parted_flagged {
                while slot + 1 < offsets.len() && offsets[slot + 1] <= row {
                    slot += 1;
                }
                let expected = if slot < num_symbols {
                    slot as u32
                } else {
                    crate::types::SYMBOL_NULL
                };
                if id != expected {
                    issues.push(format!(
                        "parted slice for symbol slot {slot} in column {col:?} \
                         contains row {row} with dictionary id {id} (expected {expected})",
                        col = def.name
                    ));
                    parted_flagged = true;
                }
            }
            row += 1;
        }
        if n < buf.len() {
            break;
        }
    }
    if let Some(pi) = &parted {
        if pi.body_rows() as u64 > row {
            issues.push(format!(
                "parted index for {col:?} claims {} body rows but the column \
                 holds only {row}",
                pi.body_rows(),
                col = def.name
            ));
        }
    }
    if has_gidx {
        if let Some(gi) = crate::attributes::GroupIndex::load(storage, &def.name, ids.len()) {
            if !gi.validate_against(&ids) {
                issues.push(format!(
                    "grouped index for {col:?} does not match the column slice \
                     (foreign or damaged .gidx must never serve rows)",
                    col = def.name
                ));
            }
        }
    }
}

/// Audit a length-prefixed dictionary file (v2, or v3 with per-entry
/// CRCs since issue #390): a torn final entry (incomplete length,
/// payload or CRC) is an issue the writer open truncates; a complete
/// entry with a wrong CRC never parses (the error above); duplicate
/// entries can never be produced by interning.
fn sym_dictionary_audit_v2(bytes: &[u8]) -> (Option<usize>, Vec<String>) {
    let parsed = match crate::symbol::parse_sym_bytes(bytes) {
        Ok(p) => p,
        Err(e) => {
            return (
                None,
                vec![format!("symbol dictionary `sym` is corrupt: {e}")],
            )
        }
    };
    let mut issues = Vec::new();
    if parsed.complete_len < bytes.len() {
        issues.push(
            "symbol dictionary `sym` has a torn final entry \
             (incomplete length, payload or entry CRC, or a zero-filled \
             partial-sector tail; the server truncates it on open)"
                .to_string(),
        );
    }
    let mut seen = std::collections::HashSet::new();
    let mut dups = 0usize;
    let mut first_dup: Option<&str> = None;
    for symbol in &parsed.symbols {
        if !seen.insert(symbol.as_str()) {
            dups += 1;
            if first_dup.is_none() {
                first_dup = Some(symbol.as_str());
            }
        }
    }
    if dups > 0 {
        issues.push(format!(
            "symbol dictionary `sym` contains {dups} duplicate entries (first: {first_dup:?}); \
             interning can never produce duplicates"
        ));
    }
    (Some(parsed.symbols.len()), issues)
}

/// Read `<root>/sym` once: returns (dictionary length, issues). A
/// missing file yields `(None, [])` — per-partition coverage flags it
/// only when a column actually uses ids (an absent dictionary beside
/// no symbol data is what a fresh/read-only open creates anyway).
pub(crate) fn sym_dictionary_audit(root: &Path) -> (Option<usize>, Vec<String>) {
    let path = root.join("sym");
    let bytes = match fs::read(&path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return (None, Vec::new()),
        Err(e) => return (None, vec![format!("symbol dictionary unreadable: {e}")]),
    };
    if crate::symbol::sym_is_crc_format(&bytes) {
        return sym_dictionary_audit_v2(&bytes);
    }
    if crate::symbol::sym_is_new_format(&bytes) {
        // v2 length-prefixed but CRC-less (issue #390): the writer
        // open migrates it to v3, so a stopped tree still carrying v2
        // has no damage detection on its dictionary bytes — flag it
        // (and keep the shape checks below) instead of auditing blind.
        let (len, mut issues) = sym_dictionary_audit_v2(&bytes);
        issues.insert(
            0,
            "symbol dictionary `sym` is in the pre-CRC v2 format with no \
             checksum coverage (open it with a writer to migrate to the \
             CRC-protected format)"
                .to_string(),
        );
        return (len, issues);
    }
    let text = match std::str::from_utf8(&bytes) {
        Ok(t) => t,
        Err(_) => {
            return (
                None,
                vec![
                    "symbol dictionary `sym` is not valid UTF-8 (the server refuses \
                     to open it)"
                        .to_string(),
                ],
            );
        }
    };
    let mut issues = Vec::new();
    if !bytes.is_empty() && bytes.last() != Some(&b'\n') {
        issues.push(
            "symbol dictionary `sym` has a final line without a trailing newline \
             (a torn append; the server truncates it on open)"
                .to_string(),
        );
    }
    if bytes.contains(&b'\r') {
        issues.push(
            "symbol dictionary `sym` contains CR bytes (symbols can never contain them)"
                .to_string(),
        );
    }
    let mut seen = std::collections::HashSet::new();
    let mut dups = 0usize;
    let mut first_dup: Option<&str> = None;
    for line in text.lines() {
        if !seen.insert(line) {
            dups += 1;
            if first_dup.is_none() {
                first_dup = Some(line);
            }
        }
    }
    if dups > 0 {
        issues.push(format!(
            "symbol dictionary `sym` contains {dups} duplicate entries (first: {first_dup:?}); \
             interning can never produce duplicates"
        ));
    }
    if !bytes.is_empty() {
        // Legacy line format carries no checksum coverage at all
        // (issue #390): flag it like the v2 shape above; the writer
        // open migrates it to the CRC-protected v3 format.
        issues.insert(
            0,
            "symbol dictionary `sym` is in the legacy line format with no \
             checksum coverage (open it with a writer to migrate to the \
             CRC-protected format)"
                .to_string(),
        );
    }
    (Some(text.lines().count()), issues)
}

/// Dictionary length only (backup pre-check reuse; `None` when the
/// file is missing or not valid UTF-8 — see [`sym_dictionary_audit`]
/// for the issue-producing variant).
pub(crate) fn sym_dictionary_len(root: &Path) -> Option<usize> {
    let bytes = fs::read(root.join("sym")).ok()?;
    if crate::symbol::sym_is_new_format(&bytes) {
        return crate::symbol::parse_sym_bytes(&bytes)
            .ok()
            .map(|p| p.symbols.len());
    }
    let text = std::str::from_utf8(&bytes).ok()?;
    Some(text.lines().count())
}

/// `.repl_state` audit: strict key=value shape (the loader silently
/// defaults unparseable numbers and drops malformed lines), no
/// duplicated singleton keys, numeric fields must parse, mode/role
/// must be known spellings, `seal_synced_seq <= synced_seq`, and —
/// when `wal_max_seq` is given (WAL records exist) — the persisted
/// applied/synced seqs must not run ahead of the retained log.
/// Absence is fine (fresh defaults, legacy dirs). Unknown keys are
/// ignored (forward compatibility, matching the loader).
pub(crate) fn repl_state_issues(root: &Path, wal_max_seq: Option<u64>) -> Vec<String> {
    let path = root.join(".repl_state");
    let text = match fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(e) => return vec![format!(".repl_state unreadable: {e}")],
    };
    let mut issues = Vec::new();
    // The writer terminates every line (and the file) with `\n`; a
    // missing final newline means the tail was cut and the partial
    // last key is silently lost by the loader.
    if !text.is_empty() && !text.ends_with('\n') {
        issues.push(".repl_state does not end with a newline (truncated?)".to_string());
    }
    const NUMERIC: [&str; 9] = [
        "term",
        "applied_seq",
        "synced_seq",
        "seal_synced_seq",
        "last_write_seq",
        "acked_floor",
        "snap_base_seq",
        "snap_base_term",
        "needs_snapshot_seq",
    ];
    let mut seen: Vec<String> = Vec::new();
    let mut values: std::collections::HashMap<String, String> = HashMap::new();
    for line in text.lines() {
        if line.trim().is_empty() {
            continue;
        }
        let Some((k, v)) = line.split_once('=') else {
            issues.push(format!(
                ".repl_state line without `key=value` shape: {line:?} (the loader \
                 silently ignores it)"
            ));
            continue;
        };
        let key = k.trim();
        // Keys are `[a-z][a-z0-9_]*` by construction. Anything else
        // (e.g. NUL bytes splicing two keys together) makes the
        // loader silently ignore the line and default the real key.
        let key_ok = !key.is_empty()
            && key.bytes().next().is_some_and(|b| b.is_ascii_lowercase())
            && key
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
        if !key_ok {
            issues.push(format!(
                ".repl_state has a malformed key {key:?} (the loader silently \
                 ignores the line)"
            ));
        }
        // Raw control bytes (NULs from a zeroed range) are never
        // written; tab is legitimate only inside `name_epoch` values.
        if line.chars().any(|c| (c as u32) < 0x20 && c != '\t') {
            issues.push(format!(
                ".repl_state line contains raw control bytes: {line:?}"
            ));
        }
        if key != "name_epoch" {
            if seen.iter().any(|s| s == key) {
                issues.push(format!(".repl_state repeats the `{key}` key"));
            }
            seen.push(key.to_string());
            values.insert(key.to_string(), v.trim().to_string());
        }
        if NUMERIC.contains(&key) && v.trim().parse::<u64>().is_err() {
            issues.push(format!(
                ".repl_state `{key}` value {v:?} is not a number (the loader \
                 silently defaults it to 0)"
            ));
        }
        if key == "snap_base_crc" {
            let t = v.trim();
            if t.is_empty() || t.len() > 8 || !t.bytes().all(|b| b.is_ascii_hexdigit()) {
                issues.push(format!(
                    ".repl_state `snap_base_crc` value {v:?} is not hex"
                ));
            }
        }
        if key == "mode" && !matches!(v.trim(), "manual" | "raft") {
            issues.push(format!(".repl_state `mode` value {v:?} is not manual/raft"));
        }
        if key == "role"
            && !matches!(
                v.trim(),
                "leader" | "replica" | "standby" | "follower" | "standalone" | "fenced"
            )
        {
            issues.push(format!(
                ".repl_state `role` value {v:?} is not a known role"
            ));
        }
        if key == "name_epoch" {
            let mut parts = v.trim_end().split('\t');
            let ok = matches!((parts.next(), parts.next(), parts.next(), parts.next()),
                (Some(name), Some(seq), Some(id), None)
                if !name.is_empty()
                    && name.len() % 2 == 0
                    && name.bytes().all(|b| b.is_ascii_hexdigit())
                    && seq.parse::<u64>().is_ok()
                    && id.parse::<u64>().is_ok());
            if !ok {
                issues.push(format!(
                    ".repl_state `name_epoch` entry is malformed: {v:?} (the loader \
                     silently ignores it)"
                ));
            }
        }
    }
    let num = |k: &str| values.get(k).and_then(|v| v.parse::<u64>().ok());
    if let (Some(seal), Some(synced)) = (num("seal_synced_seq"), num("synced_seq")) {
        if seal > synced {
            issues.push(format!(
                ".repl_state seal_synced_seq={seal} is ahead of synced_seq={synced} \
                 (the seal watermark can never pass the data watermark)"
            ));
        }
    }
    if let Some(max) = wal_max_seq {
        if let Some(applied) = num("applied_seq") {
            if applied > max {
                issues.push(format!(
                    ".repl_state applied_seq={applied} is ahead of the retained \
                     WAL (max seq {max})"
                ));
            }
        }
        if let Some(synced) = num("synced_seq") {
            if synced > max {
                issues.push(format!(
                    ".repl_state synced_seq={synced} is ahead of the retained \
                     WAL (max seq {max})"
                ));
            }
        }
    }
    issues
}

/// `<root>/<table>.cluster` audit for one table: content must be a
/// single token (the writer emits `<col>\n`); when the table's schema
/// is known the column must exist and be a symbol column (the loader
/// silently drops the config otherwise, unsticking future seals).
pub(crate) fn cluster_file_issues(
    root: &Path,
    table: &str,
    schema: Option<&[ColumnDef]>,
) -> Vec<String> {
    let path = root.join(format!("{}.cluster", crate::types::column_file_name(table)));
    let text = match fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Vec::new(),
        Err(e) => return vec![format!("{table}.cluster unreadable: {e}")],
    };
    let mut issues = Vec::new();
    // The writer emits exactly `<col>\n`; a missing final newline
    // means the file was cut short.
    if !text.is_empty() && !text.ends_with('\n') {
        issues.push(format!(
            "{table}.cluster does not end with a newline (truncated?)"
        ));
    }
    let col = text.trim();
    if col.is_empty() || col.split_whitespace().count() != 1 {
        issues.push(format!(
            "{table}.cluster does not contain exactly one column name: {text:?}"
        ));
        return issues;
    }
    if let Some(schema) = schema {
        match schema.iter().find(|d| d.name == col) {
            Some(def) if def.ty == ColumnType::Symbol => {}
            Some(_) => issues.push(format!(
                "{table}.cluster names {col:?}, which is not a symbol column \
                 (the loader silently drops the cluster config)"
            )),
            None => issues.push(format!(
                "{table}.cluster names column {col:?} which is not in the schema \
                 (the loader silently drops the cluster config)"
            )),
        }
    }
    issues
}

/// Trimmed single-token contents of `<root>/<table>.cluster`, when
/// the file exists in that shape (the shape issue itself is reported
/// by [`cluster_file_issues`]).
pub(crate) fn read_cluster_config(root: &Path, table: &str) -> Option<String> {
    let text =
        fs::read_to_string(root.join(format!("{}.cluster", crate::types::column_file_name(table))))
            .ok()?;
    let col = text.trim();
    if col.is_empty() || col.split_whitespace().count() != 1 {
        return None;
    }
    Some(col.to_string())
}

/// Identity of a storage directory: `(dev, ino, birth_s, birth_ns)`
/// — device + inode PLUS the inode's birth (creation) time from
/// statx, used to tell a superseded generation from the directory
/// a sidecar write started on: a generation publish (or DROP)
/// removes the old generation directory and a later publish may
/// recreate the same generation name with different bytes (#562).
/// `(dev, ino)` alone is NOT reuse-proof: ext4 (and other
/// filesystems) hand a just-freed inode number straight back to
/// the next mkdir, measured deterministic on a bench host's disk
/// (same ino three recreations running, differing birth times).
/// Birth time is allocated per inode object, so a recreated
/// directory that reuses the number still differs in
/// `(birth_s, birth_ns)`; unlike ctime/mtime it never changes
/// for the life of an inode (entries added/removed inside the
/// directory — our own staging files — must not look like a
/// supersede). `(0, 0)` when the filesystem/kernel reports no
/// birth time: the identity then degrades to the old `(dev, ino)`.
pub(crate) type StorageDirIdentity = (u64, u64, i64, u32);

/// Birth (creation) time of the object at `path` via statx
/// (`STATX_BTIME`), `(0, 0)` when unavailable (non-Linux Unix,
/// filesystem without birth timestamps, or statx failure).
#[cfg(unix)]
pub(crate) fn path_birth_time(path: &Path) -> (i64, u32) {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::ffi::OsStrExt as _;
        let Ok(cpath) = std::ffi::CString::new(path.as_os_str().as_bytes()) else {
            return (0, 0);
        };
        let mut buf = std::mem::MaybeUninit::<libc::statx>::uninit();
        let r = unsafe {
            libc::statx(
                libc::AT_FDCWD,
                cpath.as_ptr(),
                0,
                libc::STATX_BTIME,
                buf.as_mut_ptr(),
            )
        };
        if r != 0 {
            return (0, 0);
        }
        let st = unsafe { buf.assume_init() };
        if st.stx_mask & libc::STATX_BTIME == 0 {
            return (0, 0);
        }
        (st.stx_btime.tv_sec, st.stx_btime.tv_nsec)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = path;
        (0, 0)
    }
}

#[cfg(unix)]
pub(crate) fn storage_dir_identity(storage: &Path) -> Option<StorageDirIdentity> {
    use std::os::unix::fs::MetadataExt as _;
    let m = fs::metadata(storage).ok()?;
    let (birth_s, birth_ns) = path_birth_time(storage);
    Some((m.dev(), m.ino(), birth_s, birth_ns))
}

#[cfg(not(unix))]
pub(crate) fn storage_dir_identity(_storage: &Path) -> Option<StorageDirIdentity> {
    None
}

/// Whether `storage` no longer is the directory a sidecar write
/// started on (removed, or removed and recreated under the same
/// generation name by a publish). A sidecar computed from a
/// superseded generation must never be published: the publisher
/// owns the new generation's sidecar (written at the flip), the
/// pending-seal watermark clamp keeps any checkpoint from
/// certifying the unpublished record, and a dropped partition
/// has no sidecar to certify at all.
pub(crate) fn storage_superseded(storage: &Path, identity: Option<StorageDirIdentity>) -> bool {
    if !storage.is_dir() {
        return true;
    }
    match identity {
        Some(id) => storage_dir_identity(storage) != Some(id),
        None => false,
    }
}

pub(super) struct ReplStateWatermark {
    pub(super) applied_seq: u64,
    pub(super) synced_seq: u64,
}

pub(super) struct WalPartitionMeta {
    pub(super) part_root: PathBuf,
    pub(super) table: String,
    pub(super) date: String,
    pub(super) rows: u64,
}

/// Parse `.repl_state` without opening any writer (offline verify).
pub(super) fn read_repl_watermark(root: &Path) -> Option<ReplStateWatermark> {
    let text = fs::read_to_string(root.join(".repl_state")).ok()?;
    let mut applied: Option<u64> = None;
    let mut synced: Option<u64> = None;
    for line in text.lines() {
        let Some((k, v)) = line.split_once('=') else {
            continue;
        };
        match k.trim() {
            "applied_seq" => {
                if let Ok(n) = v.trim().parse() {
                    applied = Some(n);
                }
            }
            "synced_seq" => {
                if let Ok(n) = v.trim().parse() {
                    synced = Some(n);
                }
            }
            _ => {}
        }
    }
    if applied.is_none() && synced.is_none() {
        return None;
    }
    Some(ReplStateWatermark {
        applied_seq: applied.unwrap_or(0),
        synced_seq: synced.unwrap_or(0),
    })
}

/// Whether live rows `[start_row, start_row + row_count)` already
/// hold exactly segment `txid`'s bytes (#397 Step 1c TxCommit
/// surplus verification, #424): fixed columns compare raw segment
/// bytes; variable columns compare through the same deterministic
/// text transform the merge applies (`merge_var_segment_in_place`),
/// seeded from the live head — a completed merge's window bytes are
/// exactly that transform, and later appends/merges never rewrite
/// earlier windows. Any read/shape problem reads as "no match"; the
/// caller truncates to the segment start and re-merges from the
/// durable segment (or fails loudly there).
pub(crate) fn segment_window_matches(
    partition_root: &Path,
    storage: &Path,
    schema: &[ColumnDef],
    txid: u64,
    start_row: u64,
    row_count: u64,
) -> bool {
    use std::io::{Read, Seek, SeekFrom};
    fn one(
        partition_root: &Path,
        storage: &Path,
        def: &ColumnDef,
        txid: u64,
        start_row: u64,
        row_count: u64,
    ) -> Result<bool> {
        let end = start_row.saturating_add(row_count);
        if def.is_var_blob_storage() {
            let seg_path = partition_root.join(seg_file_name(
                txid,
                &crate::types::column_file_name(&def.name),
            ));
            let seg_blob = crate::types::var_blob_path(&seg_path);
            let live_path = storage.join(crate::types::column_file_name(&def.name));
            let live_blob = crate::types::var_blob_path(&live_path);
            let seg_offsets = read_var_offsets(&seg_path)?;
            if seg_offsets.len() as u64 != row_count.saturating_add(1) {
                return Ok(false);
            }
            let seg_blob_bytes = fs::read(&seg_blob)?;
            let live_offsets = read_var_offsets(&live_path)?;
            if (live_offsets.len() as u64) <= end {
                return Ok(false);
            }
            let base = live_offsets[start_row as usize];
            let live_blob_bytes = fs::read(&live_blob).unwrap_or_default();
            if base > live_blob_bytes.len() as u64 {
                return Ok(false);
            }
            let (eff_blob, eff_offsets) = if def.is_text_var_column() {
                let mut dict = crate::types::TextLocalDict::new();
                if start_row > 0 {
                    dict.seed_from(
                        &live_offsets[..(start_row as usize).saturating_add(1)],
                        &live_blob_bytes[..base as usize],
                    );
                }
                transform_text_segment(&seg_offsets, &seg_blob_bytes, &mut dict, base)
            } else {
                (seg_blob_bytes, seg_offsets)
            };
            let eff_end = base.saturating_add(eff_blob.len() as u64);
            if eff_end > live_blob_bytes.len() as u64 {
                return Ok(false);
            }
            let want_offsets: Vec<u64> =
                eff_offsets.iter().map(|o| o.saturating_add(base)).collect();
            Ok(
                &live_offsets[start_row as usize..=(end as usize)] == want_offsets.as_slice()
                    && &live_blob_bytes[base as usize..eff_end as usize] == eff_blob.as_slice(),
            )
        } else {
            let width = def.require_fixed_width()? as u64;
            let want = row_count.saturating_mul(width);
            let seg_path = partition_root.join(seg_file_name(
                txid,
                &crate::types::column_file_name(&def.name),
            ));
            let seg_bytes = fs::read(&seg_path)?;
            if seg_bytes.len() as u64 != want {
                return Ok(false);
            }
            let live_path = storage.join(crate::types::column_file_name(&def.name));
            let mut live = File::open(&live_path)?;
            live.seek(SeekFrom::Start(start_row.saturating_mul(width)))?;
            let mut window = vec![0u8; want as usize];
            live.read_exact(&mut window)?;
            Ok(window == seg_bytes)
        }
    }
    for def in schema {
        if !one(partition_root, storage, def, txid, start_row, row_count).unwrap_or(false) {
            return false;
        }
    }
    true
}

/// Whether every row of segment `txid` is already present (as a
/// logical multiset) among the live partition's rows, regardless of
/// position (#397 Step 1c TxCommit surplus fallback, seed 3017):
/// when a later publish (seal/vacuum/ALTER) rewrote the live
/// generation, rows are physically reordered, so the positional
/// window check in [`segment_window_matches`] cannot match even
/// though the segment's rows are live exactly once — and
/// truncate-to-`start` + merge would then duplicate the segment
/// rows that the reordered prefix already contains. Cells compare
/// logically: fixed columns by raw bytes (segment merges copy them
/// verbatim, and rewrites preserve symbol codes from the append-only
/// dictionary), numeric-var by span bytes, text-var by decoded
/// string bytes (local-dictionary encodings differ between segment
/// and live). Any read/shape problem reads as "not present"; the
/// caller falls back to truncate + merge from the durable segment.
/// Boot-replay surplus path only; the key map holds one entry per
/// live row.
pub(crate) fn segment_rows_present(
    partition_root: &Path,
    storage: &Path,
    schema: &[ColumnDef],
    txid: u64,
    row_count: u64,
) -> bool {
    fn cell_key(out: &mut Vec<u8>, cell: Option<&[u8]>) {
        match cell {
            None => out.extend_from_slice(&u64::MAX.to_le_bytes()),
            Some(bytes) => {
                out.extend_from_slice(&(bytes.len() as u64).to_le_bytes());
                out.extend_from_slice(bytes);
            }
        }
    }
    fn column_cells(
        def: &ColumnDef,
        offsets_path: &Path,
        blob_path: &Path,
        rows: u64,
    ) -> Result<Vec<Vec<u8>>> {
        let raw = fs::read(offsets_path)?;
        let width = if def.is_var_blob_storage() {
            0
        } else {
            def.require_fixed_width()?
        };
        if def.is_var_blob_storage() {
            let offsets = read_var_offsets(offsets_path)?;
            if offsets.len() as u64 != rows.saturating_add(1) {
                return Err(Error::CorruptColumnFile(format!(
                    "{}: offsets {} entries for {rows} rows",
                    offsets_path.display(),
                    offsets.len()
                )));
            }
            let blob = fs::read(blob_path)?;
            let text = def.is_text_var_column();
            let mut cells = Vec::with_capacity(rows as usize);
            for w in offsets.windows(2) {
                let span = blob
                    .get(w[0] as usize..w[1] as usize)
                    .ok_or_else(|| Error::CorruptColumnFile("var span outside blob".into()))?;
                let mut key = Vec::new();
                if text {
                    match crate::types::text_var_resolved_bytes(span, &blob)? {
                        None => cell_key(&mut key, None),
                        Some(b) => cell_key(&mut key, Some(b)),
                    }
                } else {
                    cell_key(&mut key, Some(span));
                }
                cells.push(key);
            }
            Ok(cells)
        } else {
            if raw.len() as u64 != rows.saturating_mul(width as u64) {
                return Err(Error::CorruptColumnFile(format!(
                    "{}: {} bytes for {rows} rows",
                    offsets_path.display(),
                    raw.len()
                )));
            }
            Ok(raw
                .chunks_exact(width)
                .map(|c| {
                    let mut key = Vec::with_capacity(8 + c.len());
                    cell_key(&mut key, Some(c));
                    key
                })
                .collect())
        }
    }
    fn live_rows(def: &ColumnDef, path: &Path) -> Result<u64> {
        let len = fs::metadata(path)?.len();
        if def.is_var_blob_storage() {
            Ok(read_var_offsets(path)?.len().saturating_sub(1) as u64)
        } else {
            let width = def.require_fixed_width()? as u64;
            if width == 0 || len % width != 0 {
                return Err(Error::CorruptColumnFile(format!(
                    "{}: length {len} not a multiple of width {width}",
                    path.display()
                )));
            }
            Ok(len / width)
        }
    }
    let check = || -> Result<bool> {
        // Live row count must be unambiguous across columns.
        let mut counts = schema.iter().map(|def| {
            live_rows(
                def,
                &storage.join(crate::types::column_file_name(&def.name)),
            )
        });
        let first = match counts.next() {
            Some(r) => r?,
            None => 0,
        };
        for c in counts {
            if c? != first {
                return Ok(false);
            }
        }
        let live_total = first;
        // Per-column logical cells: segment rows and live rows.
        let mut seg_keys: Vec<Vec<u8>> = vec![Vec::new(); row_count as usize];
        let mut live_counts: std::collections::HashMap<Vec<u8>, usize> =
            std::collections::HashMap::new();
        let mut live_keys: Vec<Vec<u8>> = vec![Vec::new(); live_total as usize];
        for def in schema {
            let seg_path = partition_root.join(seg_file_name(
                txid,
                &crate::types::column_file_name(&def.name),
            ));
            let seg_blob = crate::types::var_blob_path(&seg_path);
            let seg_cells = column_cells(def, &seg_path, &seg_blob, row_count)?;
            let live_path = storage.join(crate::types::column_file_name(&def.name));
            let live_blob = crate::types::var_blob_path(&live_path);
            let live_cells = column_cells(def, &live_path, &live_blob, live_total)?;
            for (i, cell) in seg_cells.iter().enumerate() {
                seg_keys[i].extend_from_slice(cell);
            }
            for (i, cell) in live_cells.iter().enumerate() {
                live_keys[i].extend_from_slice(cell);
            }
        }
        for key in &live_keys {
            *live_counts.entry(key.clone()).or_insert(0) += 1;
        }
        for key in &seg_keys {
            let remaining = live_counts.entry(key.clone()).or_insert(0);
            if *remaining == 0 {
                return Ok(false);
            }
            *remaining -= 1;
        }
        Ok(true)
    };
    check().unwrap_or(false)
}

// WAL-presence deferral rule (F7/#509), shared by pointer
// recovery and handle seeding: it is the CALLER's job to decide
// whether a WAL exists that replay will re-apply after recovery
// (the replicated engine's real WAL dir under the HOT root) and
// pass that verdict in as a plain `bool`. Never derive it from
// the partition path: a tier-resident partition's root
// (`<warm>/<date>/<table>`) has no `wal/` beside it — the WAL
// lives under the hot root — so `<partition_root>/../../wal`
// guessing silently reintroduced the #509 refusal on tiered
// trees (review NO-GO, round 2). When a WAL is present, replay
// runs after recovery and can complete the operation
// (DROP/DELETE) whose torn files make a pointer's
// `snapshot_end` exceed the recovered physical rows — e.g. a
// crash mid-`remove_dir_all` in DROP TABLE leaves `.deleted`
// behind after the column files are gone — or rebuild a missing
// overlay payload from its record. Validation then defers to
// replay (which re-applies the resolving record or fences
// loudly) instead of hard-refusing the boot before replay gets
// its chance.
