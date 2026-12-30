use super::*;

fn rel_slash_string(root: &Path, path: &Path) -> OpsResult<String> {
    let rel = path.strip_prefix(root).map_err(|_| {
        invalid(format!(
            "path {} is not under {}",
            path.display(),
            root.display()
        ))
    })?;
    let mut parts = Vec::new();
    for comp in rel.components() {
        match comp {
            Component::Normal(c) => parts.push(c.to_str().ok_or_else(|| {
                invalid(format!("non-UTF-8 path component in {}", path.display()))
            })?),
            other => {
                return Err(invalid(format!(
                    "unexpected path component {other:?} in {}",
                    path.display()
                )))
            }
        }
    }
    Ok(parts.join("/"))
}

pub(super) fn rel_path_from_slash(rel: &str) -> OpsResult<PathBuf> {
    if rel.is_empty()
        || rel.starts_with('/')
        || rel.contains('\\')
        || rel
            .split('/')
            .any(|c| c.is_empty() || c == "." || c == "..")
    {
        return Err(corrupt(format!("unsafe relative path {rel:?} in manifest")));
    }
    let mut out = PathBuf::new();
    for part in rel.split('/') {
        out.push(part);
    }
    Ok(out)
}

/// Recursive tree walk (sorted, symlinks and special files refused).
/// Returns `(dirs, files)` as slash-joined paths relative to `root`
/// (the root itself is not listed).
pub(super) fn collect_tree(root: &Path) -> OpsResult<(Vec<String>, Vec<String>)> {
    fn walk(
        root: &Path,
        dir: &Path,
        dirs: &mut Vec<String>,
        files: &mut Vec<String>,
    ) -> OpsResult<()> {
        let mut entries: Vec<PathBuf> = Vec::new();
        for entry in fs::read_dir(dir)? {
            entries.push(entry?.path());
        }
        entries.sort();
        for path in entries {
            let meta = fs::symlink_metadata(&path)?;
            let ft = meta.file_type();
            if ft.is_symlink() {
                return Err(invalid(format!(
                    "symlink {} is not supported in a backup source",
                    path.display()
                )));
            }
            // The root lock file is lock state, not data: it is
            // neither backed up nor counted (or flagged as an
            // unexpected extra when verifying a restored tree that
            // carries the lock file taken for the restore).
            if dir == root && ft.is_file() && is_root_lock_file(&path) {
                continue;
            }
            // #588/#615: SIGKILL-residue root persist temps
            // (`.repl_state.tmp.<pid>.<seq>`, `.roles.tmp`) are
            // transient rename sources, not data: excluding them
            // here (as the online snapshot path already does)
            // keeps offline backups clean even when no startup
            // sweep has run yet. Root level only — the writers
            // stage only at the root (see
            // `is_root_transient_tmp_name`).
            if dir == root
                && ft.is_file()
                && path
                    .file_name()
                    .map(|n| crate::database::is_root_transient_tmp_name(&n.to_string_lossy()))
                    .unwrap_or(false)
            {
                continue;
            }
            // Round 2 (#248 review F5): detached DROP generations
            // (`.drop-trash-*`) are excluded entirely — the
            // background reaper may delete one at any moment, so
            // listing it here would race the backup/verify walk
            // (a listed-then-vanished file fails the backup).
            if crate::database::is_drop_trash_name(
                path.file_name().and_then(|n| n.to_str()).unwrap_or(""),
            ) {
                continue;
            }
            // #586: the retired `.repair-intent` marker is never
            // data (no current code honours it): a leftover or
            // planted file in a generation directory must not be
            // carried into a backup (and from there into a
            // restored tree) by name.
            if ft.is_file()
                && path.file_name().and_then(|n| n.to_str())
                    == Some(crate::partition::REPAIR_INTENT_FILE)
            {
                continue;
            }
            let rel = rel_slash_string(root, &path)?;
            if ft.is_dir() {
                dirs.push(rel);
                walk(root, &path, dirs, files)?;
            } else if ft.is_file() {
                files.push(rel);
            } else {
                return Err(invalid(format!(
                    "special file {} is not supported in a backup source",
                    path.display()
                )));
            }
        }
        Ok(())
    }
    let mut dirs = Vec::new();
    let mut files = Vec::new();
    walk(root, root, &mut dirs, &mut files)?;
    dirs.sort();
    files.sort();
    Ok((dirs, files))
}

pub(super) fn escape_rel(rel: &str) -> String {
    let mut out = String::with_capacity(rel.len());
    for ch in rel.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            c => out.push(c),
        }
    }
    out
}

pub(super) fn unescape_rel(s: &str) -> OpsResult<String> {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        match chars.next() {
            Some('\\') => out.push('\\'),
            Some('t') => out.push('\t'),
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            other => {
                return Err(corrupt(format!(
                    "invalid escape in manifest path {s:?} (near {other:?})"
                )))
            }
        }
    }
    Ok(out)
}

/// `(size, crc32c, sha256hex)` of a streamed copy/read.
pub(super) type FileHash = (u64, u32, String);

/// Outcome of checking a backup source tree against the per-partition
/// `.checksums` sidecars (round-3 MED: a corrupt column file must not
/// be backed up silently). `corrupt` entries are
/// `"<rel> (<detail>)"`, ready for the manifest `source_corrupt` line.
#[derive(Debug, Clone, Default)]
pub(super) struct SourceCheck {
    pub(super) verified_files: usize,
    pub(super) unverified_partitions: usize,
    /// Files whose recorded prefix verified but whose full contents
    /// were not covered (actual length past the recorded checkpoint,
    /// no sidecar entry, or a staged prefix rescued by the live
    /// re-check): honest-coverage accounting (round-5 MED-2).
    pub(super) partially_verified_files: usize,
    pub(super) verified_bytes: u64,
    pub(super) total_bytes: u64,
    pub(super) corrupt: Vec<String>,
}

enum SidecarVerdict {
    Ok,
    Mismatch(u32),
    Shorter(u64),
    Missing,
}

/// Verdict of one column file against its recorded sidecar entry.
fn sidecar_verdict(path: &Path, recorded_len: u64, recorded_crc: u32) -> OpsResult<SidecarVerdict> {
    let actual_len = match fs::metadata(path) {
        Ok(m) => m.len(),
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(SidecarVerdict::Missing),
        Err(e) => return Err(OpsError::Io(e)),
    };
    if actual_len < recorded_len {
        return Ok(SidecarVerdict::Shorter(actual_len));
    }
    match prefix_crc32c(path, recorded_len)? {
        Some(c) if c == recorded_crc => Ok(SidecarVerdict::Ok),
        Some(c) => Ok(SidecarVerdict::Mismatch(c)),
        None => Ok(SidecarVerdict::Shorter(actual_len)),
    }
}

/// Partition storage directories under `root` (dirs holding a
/// `.schema` file), sorted.
fn find_partition_dirs(root: &Path) -> OpsResult<Vec<PathBuf>> {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>, ancestor_recorded: bool) -> OpsResult<()> {
        let mut entries: Vec<PathBuf> = Vec::new();
        for entry in fs::read_dir(dir)? {
            entries.push(entry?.path());
        }
        entries.sort();
        // Issue #342: discover partitions by storage evidence, not
        // `.schema` alone — a schema-less directory carrying data
        // files (CURRENT/.layout/.checksums/gen-* files) is a
        // partition the backup source scan must verdict, not skip.
        // Once a directory is recorded, its descendants (generation
        // dirs) are not recorded again. Candidates are only
        // `<date>/<table>`-shaped dirs (parent parses as a date):
        // the tree root (symbol dictionary) and `wal/` (segment
        // files) also carry non-dot files and must never be
        // mistaken for partitions.
        let parent_is_date = dir
            .parent()
            .and_then(|p| p.file_name())
            .is_some_and(|n| crate::types::Date::parse(&n.to_string_lossy()).is_ok());
        let recorded = ancestor_recorded
            || (parent_is_date
                && (dir.join(".schema").is_file()
                    || crate::partition::partition_carries_data_evidence(dir)));
        if recorded && !ancestor_recorded {
            out.push(dir.to_path_buf());
        }
        for path in entries {
            let ft = fs::symlink_metadata(&path)?.file_type();
            if ft.is_dir() {
                // Round 2: never descend into (or record) detached
                // DROP generations — same exclusion as
                // `collect_tree`, so the source scan cannot verdict
                // a trash dir the reaper is deleting underfoot.
                if crate::database::is_drop_trash_name(
                    path.file_name().and_then(|n| n.to_str()).unwrap_or(""),
                ) {
                    continue;
                }
                walk(&path, out, recorded)?;
            }
        }
        Ok(())
    }
    let mut out = Vec::new();
    if root.is_dir() {
        walk(root, &mut out, false)?;
    }
    out.sort();
    Ok(out)
}

/// Column data files covered by a partition's sidecar, in schema
/// order (each column's main file plus its `~var` blob when
/// variable-numeric) — mirrors `partition::column_sidecar_files`.
pub(super) fn schema_column_files(schema: &[crate::types::ColumnDef]) -> Vec<String> {
    crate::types::column_files(schema)
        .into_iter()
        .map(|cf| cf.file.into_string())
        .collect()
}

/// Data-bearing evidence for the schema-presence rules (round-5
/// HIGH A): any (file name, length) pair — sidecar entry or on-disk
/// size — that proves the partition carries rows. A variable-tier
/// offsets file is 8 bytes (`rows + 1` entries) even for an EMPTY
/// partition, so it only counts past that sentinel; its `~var` blob
/// counts at any non-zero length (non-empty values exist). Every
/// other file counts at length > 0.
pub(super) fn has_data_evidence(schema_files: &[String], lengths: &[(String, u64)]) -> bool {
    lengths.iter().any(|(name, len)| {
        let is_var_offsets = schema_files
            .iter()
            .any(|n| n == &format!("{name}{}", crate::types::VAR_BLOB_SUFFIX));
        *len > if is_var_offsets { 8 } else { 0 }
    })
}

/// Whether a partition path's first component is the internal
/// schema-stamp sentinel date (`1970.01.01`, materialised empty at
/// CREATE TABLE — see `tiering::is_schema_stamp_date`).
pub(super) fn rel_is_schema_stamp_partition(first_component: Option<&str>) -> bool {
    first_component
        .and_then(|s| crate::types::Date::parse(s).ok())
        .is_some_and(crate::tiering::is_schema_stamp_date)
}

pub(super) fn slash_rel(path: &Path) -> String {
    path.to_string_lossy().replace('\\', "/")
}

/// Sidecar/schema metadata for one partition storage directory:
/// everything needed to verdict its column files except the file
/// bytes themselves (no column data is read while collecting this).
pub(super) struct PartitionSourceMeta {
    /// Partition root relative to the tree root (holds `.schema`).
    pub(super) part_rel: PathBuf,
    /// Storage directory relative to the tree root.
    pub(super) storage_rel: PathBuf,
    /// `storage_rel` as a slash string ("" at the root itself).
    pub(super) rel_dir: String,
    pub(super) sidecar_rel: String,
    pub(super) compressed: bool,
    pub(super) schema: Vec<crate::types::ColumnDef>,
    pub(super) schema_files: Vec<String>,
    pub(super) entries: Vec<(crate::types::FileStem, u64, u32)>,
    pub(super) sidecar_present: bool,
    pub(super) sidecar_malformed: Option<String>,
    /// Issue #342: the partition carries data files but its
    /// `.schema` is missing — the source scan marks it corrupt
    /// instead of verdicting it as an empty placeholder.
    pub(super) schema_missing_data_bearing: bool,
}

/// Collect [`PartitionSourceMeta`] for every partition under `root`
/// (dirs holding a `.schema` file), sorted by storage path.
pub(super) fn collect_partition_metas(root: &Path) -> OpsResult<Vec<PartitionSourceMeta>> {
    let mut out = Vec::new();
    for dir in find_partition_dirs(root)? {
        let storage = crate::partition::resolve_storage_dir(&dir);
        let storage_rel = storage
            .strip_prefix(root)
            .map(|r| r.to_path_buf())
            .unwrap_or_default();
        let part_rel = dir
            .strip_prefix(root)
            .map(|r| r.to_path_buf())
            .unwrap_or_default();
        let rel_dir = slash_rel(&storage_rel);
        let sidecar_name = crate::partition::CHECKSUMS_FILE;
        let sidecar_rel = if rel_dir.is_empty() {
            sidecar_name.to_string()
        } else {
            format!("{rel_dir}/{sidecar_name}")
        };
        let schema = crate::types::read_schema_file(&dir.join(".schema")).unwrap_or_default();
        let schema_files = schema_column_files(&schema);
        let (entries, sidecar_present, sidecar_malformed) =
            match fs::read(storage.join(sidecar_name)) {
                Ok(bytes) => match crate::partition::parse_checksums(&bytes) {
                    Ok(v) => (v, true, None),
                    Err(detail) => (Vec::new(), true, Some(detail)),
                },
                Err(e) if e.kind() == io::ErrorKind::NotFound => (Vec::new(), false, None),
                Err(e) => return Err(OpsError::Io(e)),
            };
        let schema_missing_data_bearing = !dir.join(".schema").is_file()
            && crate::partition::partition_carries_data_evidence(&dir);
        out.push(PartitionSourceMeta {
            part_rel,
            storage_rel,
            rel_dir,
            sidecar_rel,
            compressed: crate::compression::generation_is_compressed(&storage),
            schema,
            schema_files,
            entries,
            sidecar_present,
            sidecar_malformed,
            schema_missing_data_bearing,
        });
    }
    out.sort_by(|a, b| a.storage_rel.cmp(&b.storage_rel));
    Ok(out)
}

/// Whether the live tree's generation for a partition was replaced
/// (or the partition dropped) after the staged snapshot was cut:
/// the live partition root is gone, or its resolved storage
/// directory differs from the staged one. Only meaningful with a
/// live root (online backups); offline scans pass no live root and
/// never consult this.
fn live_generation_replaced(
    meta: &PartitionSourceMeta,
    root: &Path,
    live_root: Option<&Path>,
) -> bool {
    let Some(live) = live_root else {
        return false;
    };
    let _ = root;
    let live_part = live.join(&meta.part_rel);
    if !live_part.is_dir() {
        return true;
    }
    let live_storage = crate::partition::resolve_storage_dir(&live_part);
    match live_storage.strip_prefix(live) {
        Ok(rel) => rel != meta.storage_rel.as_path(),
        Err(_) => true,
    }
}

/// One column file to verdict (a schema file and/or a sidecar entry).
struct SourceFileJob {
    rel_file: String,
    staged_path: PathBuf,
    live_path: Option<PathBuf>,
    pub(super) entry: Option<(u64, u32)>,
    in_schema: bool,
    pub(super) compressed: bool,
    /// The partition carries data evidence (some column file or
    /// sidecar entry is non-empty): a missing schema file is then
    /// corruption, while an all-empty placeholder partition may
    /// legitimately have no column files at all.
    has_evidence: bool,
    live_gen_replaced: bool,
}

/// Per-file verdict of [`check_source_file`].
#[derive(Default)]
struct FileOutcome {
    pub(super) verified: bool,
    pub(super) partial: bool,
    pub(super) verified_bytes: u64,
    pub(super) total_bytes: u64,
    pub(super) corrupt: Option<String>,
}

/// Verdict of one column file against its sidecar entry (if any),
/// with the online live re-check for staged-short/missing files.
///
/// HIGH A: a missing/short staged file whose generation is
/// *unchanged* in the live tree is corruption (the live re-check
/// finds the same absence, or the live file itself is short/bad) —
/// never silently shipped. The live re-check only rescues a staged
/// shortfall when the live file (same generation) has since grown
/// to the recorded length with a matching prefix, proving post-cut
/// appends; and a generation *replaced* after the cut (new
/// `CURRENT`, or the partition dropped) is unverified, never
/// corrupt, so concurrent seal/vacuum/DROP of other tables cannot
/// false-refuse a healthy backup (the snapshot capture check in
/// `repl::snapshot` separately proves the cut-time tree itself was
/// complete).
fn check_source_file(job: &SourceFileJob) -> OpsResult<FileOutcome> {
    let mut out = FileOutcome::default();
    let actual_len = match fs::metadata(&job.staged_path) {
        Ok(m) => Some(m.len()),
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => return Err(OpsError::Io(e)),
    };
    let Some((recorded_len, recorded_crc)) = job.entry else {
        // No sidecar entry covers this file.
        return match (actual_len, job.compressed) {
            // HIGH A: a zero-length schema column in a
            // data-bearing partition is truncation, not an empty
            // placeholder — the sibling columns prove rows exist.
            // (`~var` blobs exempt: all-empty variable values
            // legitimately produce a 0-byte blob beside non-empty
            // offsets.) Compressed generations excluded likewise.
            (Some(0), false)
                if job.in_schema
                    && job.has_evidence
                    && !job.rel_file.ends_with(crate::types::VAR_BLOB_SUFFIX) =>
            {
                out.corrupt = Some(format!(
                    "{} (zero-length column file in a data-bearing partition; listed in .schema)",
                    job.rel_file
                ));
                Ok(out)
            }
            (Some(len), _) => {
                out.total_bytes = len;
                out.partial = true;
                Ok(out)
            }
            (None, true) => Ok(out), // encoded raw column: legitimately absent
            (None, false) if job.in_schema && job.has_evidence => {
                out.corrupt = Some(format!(
                    "{} (missing from source; listed in .schema)",
                    job.rel_file
                ));
                Ok(out)
            }
            (None, false) => Ok(out), // empty placeholder partition
        };
    };
    // Live re-check for a staged file that is missing/short.
    let live_rescue = |out: &mut FileOutcome| -> OpsResult<()> {
        let Some(live_path) = &job.live_path else {
            return Ok(());
        };
        if job.live_gen_replaced {
            // Generation flipped (or table dropped) after the cut:
            // the staged bytes are the cut-time truth; absence in
            // the live tree proves nothing about them.
            out.partial = true;
            return Ok(());
        }
        match sidecar_verdict(live_path, recorded_len, recorded_crc)? {
            SidecarVerdict::Ok => {
                out.verified = true;
                out.partial = true;
                out.verified_bytes = actual_len.unwrap_or(0).min(recorded_len);
            }
            SidecarVerdict::Missing => {
                out.corrupt = Some(format!(
                    "{} (recorded in .checksums but missing from source)",
                    job.rel_file
                ));
            }
            SidecarVerdict::Shorter(actual) => {
                out.corrupt = Some(format!(
                    "{} (shorter than recorded in .checksums: {actual} < {recorded_len} bytes)",
                    job.rel_file
                ));
            }
            SidecarVerdict::Mismatch(c) => {
                out.corrupt = Some(format!(
                    "{} (prefix CRC mismatch vs .checksums: recorded {recorded_crc:08x} \
                     over {recorded_len} bytes, computed {c:08x})",
                    job.rel_file
                ));
            }
        }
        Ok(())
    };
    match actual_len {
        None => {
            if job.compressed {
                // Compressed generations legitimately have no raw
                // column files (see verify_partition_checksums_report).
                return Ok(out);
            }
            if recorded_len == 0 {
                return Ok(out); // recorded empty: absent file is a 0-byte file
            }
            out.total_bytes = recorded_len;
            if job.live_path.is_some() {
                live_rescue(&mut out)?;
            } else {
                out.corrupt = Some(format!(
                    "{} (recorded in .checksums but missing from source)",
                    job.rel_file
                ));
            }
            Ok(out)
        }
        Some(len) => {
            out.total_bytes = len;
            if len < recorded_len {
                if job.live_path.is_some() {
                    live_rescue(&mut out)?;
                } else {
                    out.corrupt = Some(format!(
                        "{} (shorter than recorded in .checksums: {len} < {recorded_len} bytes)",
                        job.rel_file
                    ));
                }
                return Ok(out);
            }
            match prefix_crc32c(&job.staged_path, recorded_len)? {
                Some(c) if c == recorded_crc => {
                    out.verified = true;
                    out.verified_bytes = recorded_len;
                    out.partial = len > recorded_len;
                }
                Some(c) => {
                    out.corrupt = Some(format!(
                        "{} (prefix CRC mismatch vs .checksums: recorded {recorded_crc:08x} \
                         over {recorded_len} bytes, computed {c:08x})",
                        job.rel_file
                    ));
                }
                None => {
                    // Shrank underfoot between stat and read.
                    if job.live_path.is_some() {
                        live_rescue(&mut out)?;
                    } else {
                        out.corrupt = Some(format!(
                            "{} (shorter than recorded in .checksums: {len} < {recorded_len} bytes)",
                            job.rel_file
                        ));
                    }
                }
            }
            Ok(out)
        }
    }
}

/// Worker count for backup/verify parallelism.
///
/// The round-5 parallelization used rayon's global pool, which
/// defaults to one thread per core: on a live node an online backup
/// could saturate every core with CRC/SHA/copy work and starve
/// foreground INSERTs. Backups now run on a dedicated bounded pool:
/// `min(8, cores / 2)` workers (at least 2 when the host has ≥2
/// cores), so half the machine always stays available. The
/// `ESUYO_BACKUP_THREADS` environment variable overrides the count
/// (parsed as a positive integer, clamped to 1..=64; invalid or
/// zero values fall back to the default).
pub(super) fn backup_thread_count(cores: usize, env_override: Option<&str>) -> usize {
    if let Some(n) = env_override
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|&n| n > 0)
    {
        return n.min(64);
    }
    let default = (cores / 2).min(8);
    if cores >= 2 {
        default.max(2)
    } else {
        default.max(1)
    }
}

pub(super) fn backup_pool() -> &'static rayon::ThreadPool {
    static POOL: std::sync::OnceLock<rayon::ThreadPool> = std::sync::OnceLock::new();
    POOL.get_or_init(|| {
        let cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1);
        let threads =
            backup_thread_count(cores, std::env::var("ESUYO_BACKUP_THREADS").ok().as_deref());
        rayon::ThreadPoolBuilder::new()
            .num_threads(threads)
            .thread_name(|i| format!("esuyo-backup-{i}"))
            .build()
            .expect("backup thread pool must build")
    })
}

/// Review-backup5 F4 (all-zero-columns gap): a sealed generation's
/// `.layout` records how many body rows the seal published. If it
/// records rows but NO column file carries any bytes (all
/// zero-length/missing, sidecar absent or regenerated over the
/// emptiness), the tree cannot be an honestly empty partition —
/// an empty seal records `body_rows = 0` and never trips this.
/// Compressed generations keep their bytes in encoded containers,
/// not raw column files, so they are exempt; an online staged
/// generation replaced underfoot (`gen_replaced`) is handled by
/// the live re-check, not here.
pub(super) fn sealed_all_zero_columns_corrupt(
    root: &Path,
    meta: &PartitionSourceMeta,
    has_evidence: bool,
    gen_replaced: bool,
) -> Option<String> {
    if meta.compressed || gen_replaced || has_evidence || meta.schema_files.is_empty() {
        return None;
    }
    let part_root = root.join(&meta.part_rel);
    match crate::partition::LayoutDesc::read_from(&part_root) {
        Ok(Some(desc)) if desc.body_rows > 0 => Some(format!(
            "{} (sealed .layout records {} body rows but every column file is empty or missing)",
            slash_rel(&meta.part_rel),
            desc.body_rows
        )),
        Ok(_) => None,
        Err(e) => Some(format!(
            "{} (unreadable .layout: {e})",
            slash_rel(&meta.part_rel)
        )),
    }
}

/// Check every partition in the tree at `root` against its
/// `.checksums` sidecar: each recorded column file must be at least
/// its recorded (checkpointed) length with a matching prefix CRC32C,
/// and every schema-listed column file of a data-bearing partition
/// must be present. Coverage is accounted honestly: files verified
/// only over their recorded prefix (stale sidecar tails, post-cut
/// appends) and files with no sidecar entry count as partially
/// verified with their bytes in `total_bytes` but not
/// `verified_bytes` (round-5 MED-2).
///
/// `live_root` is `Some` for online backups, where `root` is the
/// staged snapshot tree: see [`check_source_file`] for the live
/// re-check rules. Offline backups (and verify/restore scans of a
/// stopped tree) pass `None` and are strict. Partitions without a
/// sidecar (never checkpointed) are unverified, not corruption —
/// unless a schema column file is missing from a partition that
/// carries data. Compressed generations' absent raw files are
/// never corruption.
///
/// File checks run in parallel (round-5 HIGH B: a sequential
/// byte-at-a-time scan of a multi-GiB tree dominated backup time).
pub(super) fn scan_tree_source(root: &Path, live_root: Option<&Path>) -> OpsResult<SourceCheck> {
    use rayon::prelude::*;
    let mut check = SourceCheck::default();
    let metas = collect_partition_metas(root)?;
    // Metadata audit (issues #390/#395): the staged tree must pass the
    // same descriptor gate the offline path applies pre-copy —
    // symbol-dictionary CRC/shape, `.attrs` strict shape + trailer,
    // `.compression` manifest strict parse, `.layout`/`.parted` and
    // `.schema` identity — instead of shipping damaged metadata
    // because only column files were sidecar-checked. The staged
    // snapshot is self-consistent at its cut seq, so these checks
    // fire only on genuinely damaged descriptors.
    let (dict_len, sym_issues) = crate::partition::sym_dictionary_audit(root);
    check.corrupt.extend(sym_issues);
    let accepted_by_table = crate::partition::accepted_table_ids_by_table(root);
    let mut jobs: Vec<SourceFileJob> = Vec::new();
    for meta in &metas {
        if !meta.sidecar_present {
            check.unverified_partitions += 1;
        }
        if let Some(detail) = &meta.sidecar_malformed {
            check.corrupt.push(format!(
                "{} (malformed .checksums sidecar: {detail})",
                meta.sidecar_rel
            ));
        }
        if meta.schema_missing_data_bearing {
            // Issue #342: a data-bearing partition without `.schema`
            // is corrupt source, never an empty placeholder — strict
            // backups refuse it here instead of shipping it.
            check.corrupt.push(format!(
                "{} (missing .schema but partition carries data files)",
                slash_rel(&meta.part_rel)
            ));
        }
        let storage = root.join(&meta.storage_rel);
        // Data evidence for the schema-presence rule (see
        // `has_data_evidence` — a var offsets sentinel alone is not
        // evidence of rows).
        let entry_lengths: Vec<(String, u64)> = meta
            .entries
            .iter()
            .map(|(n, l, _)| (n.as_str().to_string(), *l))
            .collect();
        let mut evidence_lengths = entry_lengths.clone();
        evidence_lengths.extend(meta.schema_files.iter().filter_map(|name| {
            fs::metadata(storage.join(name))
                .ok()
                .map(|m| (name.clone(), m.len()))
        }));
        let has_evidence = has_data_evidence(&meta.schema_files, &evidence_lengths);
        let gen_replaced = live_generation_replaced(meta, root, live_root);
        if let Some(c) = sealed_all_zero_columns_corrupt(root, meta, has_evidence, gen_replaced) {
            check.corrupt.push(c);
        }
        if !meta.schema.is_empty() {
            let part_root = root.join(&meta.part_rel);
            let cluster_cfg = meta
                .part_rel
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|t| crate::partition::read_cluster_config(root, t));
            let accepted_fallback;
            let accepted_ids: &[u64] = match meta
                .part_rel
                .file_name()
                .and_then(|n| n.to_str())
                .and_then(|t| accepted_by_table.get(t))
            {
                Some(ids) => ids,
                None => {
                    let table = meta
                        .part_rel
                        .file_name()
                        .and_then(|n| n.to_str())
                        .unwrap_or("");
                    accepted_fallback = vec![crate::types::stable_table_id(table)];
                    &accepted_fallback
                }
            };
            let (meta_issues, _warns) = crate::partition::metadata_issues(
                &part_root,
                &storage,
                &meta.schema,
                dict_len,
                cluster_cfg.as_deref(),
                accepted_ids,
            );
            for issue in meta_issues {
                let where_ = if meta.rel_dir.is_empty() {
                    ".".to_string()
                } else {
                    meta.rel_dir.clone()
                };
                check.corrupt.push(format!("{where_} ({issue})"));
            }
        }
        let entry_map: std::collections::HashMap<&str, (u64, u32)> = meta
            .entries
            .iter()
            .map(|(n, l, c)| (n.as_str(), (*l, *c)))
            .collect();
        let mut names: Vec<String> = meta.schema_files.clone();
        for (name, _, _) in &meta.entries {
            if !meta.schema_files.iter().any(|s| s == name.as_str()) {
                names.push(name.as_str().to_string());
            }
        }
        for name in names {
            let rel_file = if meta.rel_dir.is_empty() {
                name.clone()
            } else {
                format!("{}/{}", meta.rel_dir, name)
            };
            jobs.push(SourceFileJob {
                staged_path: storage.join(&name),
                live_path: live_root.map(|live| live.join(&meta.storage_rel).join(&name)),
                entry: entry_map.get(name.as_str()).copied(),
                in_schema: meta.schema_files.iter().any(|s| s == &name),
                compressed: meta.compressed,
                has_evidence,
                live_gen_replaced: gen_replaced,
                rel_file,
            });
        }
    }
    let outcomes: Vec<OpsResult<FileOutcome>> =
        backup_pool().install(|| jobs.par_iter().map(check_source_file).collect());
    for outcome in outcomes {
        let outcome = outcome?;
        if outcome.verified {
            check.verified_files += 1;
        }
        if outcome.partial {
            check.partially_verified_files += 1;
        }
        check.verified_bytes += outcome.verified_bytes;
        check.total_bytes += outcome.total_bytes;
        if let Some(c) = outcome.corrupt {
            check.corrupt.push(c);
        }
    }
    check.corrupt.sort();
    check.corrupt.dedup();
    Ok(check)
}

/// Refuse a backup whose source failed its sidecar checks, unless
/// the operator explicitly allowed corrupt sources. The error names
/// every offending file.
pub(super) fn refuse_corrupt_source(check: &SourceCheck, allow_corrupt: bool) -> OpsResult<()> {
    if !allow_corrupt && !check.corrupt.is_empty() {
        return Err(corrupt(format!(
            "backup refused: {} source file(s) failed their .checksums sidecar / metadata check \
             ({}); re-run with --allow-corrupt (SQL: ALLOW CORRUPT) to ship a backup \
             explicitly marked source_corrupt instead",
            check.corrupt.len(),
            check.corrupt.join("; ")
        )));
    }
    Ok(())
}

pub(super) fn create_parent_dirs(path: &Path) -> OpsResult<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    Ok(())
}

pub(super) fn mtime_ms_of(path: &Path) -> u64 {
    fs::metadata(path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
