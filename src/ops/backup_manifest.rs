use super::*;

/// Manifest file name at the root of a backup directory.
pub const BACKUP_MANIFEST_NAME: &str = ".esuyo-backup-manifest";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyReport {
    pub src: PathBuf,
    pub files: usize,
    pub bytes: u64,
    pub wal_seq: Option<u64>,
    pub term: Option<u64>,
    pub kind: String,
    /// Integrity level plain verify actually enforced:
    /// `"sha256"` when every file was checked against a recorded
    /// SHA-256 (per-file digests, plus the manifest digest below
    /// when the manifest carries one), `"legacy_crc_only"` when the
    /// backup predates per-file SHA-256 (v1/v2 manifests, or any
    /// effective file without a recorded digest) and CRC32C alone
    /// was checked. Legacy backups still verify and restore; the
    /// level is reported so the weaker guarantee is never silent.
    pub integrity: String,
    /// SHA-256 hex of the leaf manifest file bytes as read. For a
    /// manifest carrying a recorded manifest digest this is the
    /// value that digest was checked against; pin it outside the
    /// backup directory to anchor later verifies.
    pub manifest_sha256: String,
    /// Source-corruption marks recorded in the manifest chain at
    /// backup time (`source_corrupt` lines). Non-empty means the
    /// backup was taken allow-corrupt over a source whose column
    /// files failed their `.checksums` sidecars: plain verification
    /// still validates the backup bytes themselves, but operators
    /// (and CLI exit codes) must treat the backup as corrupt-source.
    pub source_corrupt: Vec<String>,
    /// Schema-listed column files missing from the backup's
    /// effective file set (round-5 HIGH A): plain verify refuses
    /// these even when no `source_corrupt` mark was recorded (e.g.
    /// backups taken before the online missing-column fix).
    pub missing_columns: Vec<String>,
}

#[derive(Debug, Clone)]
pub(super) struct ManifestEntry {
    pub(super) rel: String,
    pub(super) size: u64,
    pub(super) crc: u32,
    /// Source mtime (unix ms) recorded at backup time (0 = unknown).
    pub(super) mtime_ms: u64,
    /// SHA-256 hex of the file bytes (v3 manifests; empty in v1/v2
    /// backups, which verify on CRC32C only — see MED-2).
    pub(super) sha256: String,
    /// Incremental reference: bytes live in the parent backup, not
    /// in this backup's `data/` tree.
    pub(super) referenced: bool,
}

#[derive(Debug, Clone, Default)]
pub(super) struct Manifest {
    pub(super) version: u32,
    pub(super) kind: String,
    pub(super) wal_seq: Option<u64>,
    pub(super) term: Option<u64>,
    /// WAL lineage identity of the source timeline (v3; HIGH-6).
    /// PITR refuses an archive whose lineage id differs.
    pub(super) lineage_id: String,
    /// CRC32C of the encoded WAL record at `wal_seq` (v3; HIGH-6
    /// anchor): PITR compares it against the archive's record at
    /// the same seq when the archive carries no lineage file.
    pub(super) base_crc: Option<u32>,
    /// Proposing leader of the WAL record at `wal_seq` (#405 step
    /// 405-3; absent in pre-405-3 manifests): with `term` it is the
    /// exact base LogId a restore writes into the restored tree's
    /// `wal/BASE` header. Absent restores write leader 0 (the
    /// §2.4 rule for a missing `base_leader`: legacy/manual shapes
    /// whose frame carried no u64 leader).
    pub(super) base_leader: Option<u64>,
    /// Source replication mode (`"raft"`/`"manual"`, v3).
    pub(super) mode: String,
    /// Source node id (v3, informational).
    pub(super) node_id: String,
    pub(super) tables: Vec<TableStat>,
    pub(super) incr_from: Option<String>,
    pub(super) incr_from_crc: Option<u32>,
    /// CRC of this manifest itself (from its `end` line).
    pub(super) crc: u32,
    /// SHA-256 of every manifest line before `end` (v4 `end` line;
    /// empty in v1–v3 manifests, whose integrity rests on the
    /// per-file SHA-256 digests and this CRC). Verify recomputes
    /// it whenever present: a rewrite that fixes only the CRC32C
    /// (the cheap tamper) fails here even before per-file checks.
    pub(super) manifest_sha256: String,
    /// Source-corruption marks (`source_corrupt` lines, v3): column
    /// files that failed their `.checksums` sidecar check at backup
    /// time. Only present on allow-corrupt backups; verify reports
    /// them and restore refuses them unless allow-corrupt.
    pub(super) source_corrupt: Vec<String>,
    pub(super) dirs: Vec<String>,
    pub(super) files: Vec<ManifestEntry>,
    pub(super) total_bytes: u64,
}

pub(super) fn write_manifest(backup_dir: &Path, manifest: &Manifest) -> OpsResult<()> {
    use std::io::Write;
    let v2 = manifest.version >= 2;
    let v3 = manifest.version >= 3;
    let mut body = String::new();
    body.push_str(&format!(
        "esuyo-backup\t{}\n",
        if manifest.version >= 4 {
            4
        } else if v3 {
            3
        } else if v2 {
            2
        } else {
            1
        }
    ));
    let created_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0);
    body.push_str(&format!("created_unix_ms\t{created_ms}\n"));
    if v2 {
        if !manifest.kind.is_empty() {
            body.push_str(&format!("kind\t{}\n", manifest.kind));
        }
        if let Some(seq) = manifest.wal_seq {
            body.push_str(&format!("wal_seq\t{seq}\n"));
        }
        if let Some(term) = manifest.term {
            body.push_str(&format!("term\t{term}\n"));
        }
        if v3 {
            if !manifest.lineage_id.is_empty() {
                body.push_str(&format!("lineage\t{}\n", manifest.lineage_id));
            }
            if let Some(crc) = manifest.base_crc {
                body.push_str(&format!("base_crc\t{crc:08x}\n"));
            }
            if let Some(leader) = manifest.base_leader {
                body.push_str(&format!("base_leader\t{leader}\n"));
            }
            if !manifest.mode.is_empty() {
                body.push_str(&format!("mode\t{}\n", manifest.mode));
            }
            if !manifest.node_id.is_empty() {
                body.push_str(&format!("node\t{}\n", escape_rel(&manifest.node_id)));
            }
        }
        for t in &manifest.tables {
            body.push_str(&format!(
                "table\t{}\t{}\t{:08x}\n",
                escape_rel(&t.name),
                t.rows,
                t.crc
            ));
        }
        if let (Some(parent), Some(pcrc)) = (&manifest.incr_from, manifest.incr_from_crc) {
            body.push_str(&format!("incr_from\t{}\t{pcrc:08x}\n", escape_rel(parent)));
        }
        if v3 {
            for s in &manifest.source_corrupt {
                body.push_str(&format!("source_corrupt\t{}\n", escape_rel(s)));
            }
        }
    }
    for rel in &manifest.dirs {
        body.push_str(&format!("dir\t{}\n", escape_rel(rel)));
    }
    for f in &manifest.files {
        if v3 {
            let kw = if f.referenced { "reffile" } else { "file" };
            let sha = if f.sha256.is_empty() {
                "-".to_string()
            } else {
                f.sha256.clone()
            };
            body.push_str(&format!(
                "{kw}\t{:08x}\t{}\t{}\t{}\t{}\n",
                f.crc,
                f.size,
                f.mtime_ms,
                sha,
                escape_rel(&f.rel)
            ));
        } else if v2 {
            let kw = if f.referenced { "reffile" } else { "file" };
            body.push_str(&format!(
                "{kw}\t{:08x}\t{}\t{}\t{}\n",
                f.crc,
                f.size,
                f.mtime_ms,
                escape_rel(&f.rel)
            ));
        } else {
            body.push_str(&format!(
                "file\t{:08x}\t{}\t{}\n",
                f.crc,
                f.size,
                escape_rel(&f.rel)
            ));
        }
    }
    let manifest_crc = crc32c(body.as_bytes());
    if manifest.version >= 4 {
        // v4: the end line also carries a SHA-256 manifest digest
        // over every preceding line, so a rewrite that fixes only
        // the CRC32C fails verify here (per-file SHA-256 digests
        // remain the primary content check).
        let manifest_sha256 = sha256_hex(body.as_bytes());
        body.push_str(&format!(
            "end\t{}\t{}\t{:08x}\t{}\n",
            manifest.files.len(),
            manifest.total_bytes,
            manifest_crc,
            manifest_sha256
        ));
    } else {
        body.push_str(&format!(
            "end\t{}\t{}\t{:08x}\n",
            manifest.files.len(),
            manifest.total_bytes,
            manifest_crc
        ));
    }
    // Write-then-rename: a backup killed mid-write has no manifest
    // at all and is recognised as incomplete by verify/restore. The
    // manifest is the completion marker: it is renamed in last,
    // after every data file was fsynced, and the directory entries
    // are synced after the rename so a crash cannot resurrect a
    // state where the marker exists but its directory entry was
    // never durable (or vice versa for the backup directory).
    let path = backup_dir.join(BACKUP_MANIFEST_NAME);
    let tmp = backup_dir.join(format!(
        "{BACKUP_MANIFEST_NAME}.tmp-{}",
        unique_tmp_suffix()
    ));
    {
        let mut file = fs::File::create(&tmp)?;
        set_file_mode_0600(&tmp);
        file.write_all(body.as_bytes())?;
        backup_sync_check()?;
        file.sync_all()?;
    }
    fs::rename(&tmp, &path)?;
    set_file_mode_0600(&path);
    crate::partition::sync_dir_best_effort(backup_dir);
    if let Some(parent) = backup_dir.parent().filter(|p| !p.as_os_str().is_empty()) {
        crate::partition::sync_dir_best_effort(parent);
    }
    Ok(())
}

fn parse_manifest(text: &str) -> OpsResult<Manifest> {
    let mut manifest = Manifest::default();
    let mut seen_files = BTreeSet::new();
    let mut seen_dirs = BTreeSet::new();
    let mut end_seen = false;
    // CRC covers every line before `end`, each with its newline.
    let mut crc_hasher = Crc32c::new();
    let mut lines = text.lines().peekable();
    let header = lines.next().ok_or_else(|| corrupt("empty manifest"))?;
    let version: u32 = match header.strip_prefix("esuyo-backup\t") {
        Some("1") => 1,
        Some("2") => 2,
        Some("3") => 3,
        Some("4") => 4,
        _ => return Err(corrupt(format!("bad manifest header {header:?}"))),
    };
    manifest.version = version;
    manifest.kind = "offline".to_string();
    crc_hasher.update(header.as_bytes());
    crc_hasher.update(b"\n");
    for line in lines {
        if end_seen {
            return Err(corrupt("trailing content after manifest end line"));
        }
        let fields: Vec<&str> = line.split('\t').collect();
        match fields.first().copied() {
            Some("created_unix_ms") => {
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("kind") if fields.len() == 2 => {
                manifest.kind = fields[1].to_string();
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("wal_seq") if fields.len() == 2 => {
                manifest.wal_seq = Some(
                    fields[1]
                        .parse()
                        .map_err(|_| corrupt(format!("bad wal_seq in manifest line {line:?}")))?,
                );
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("term") if fields.len() == 2 => {
                manifest.term = Some(
                    fields[1]
                        .parse()
                        .map_err(|_| corrupt(format!("bad term in manifest line {line:?}")))?,
                );
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("lineage") if fields.len() == 2 && version >= 3 => {
                manifest.lineage_id = fields[1].to_string();
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("base_crc") if fields.len() == 2 && version >= 3 => {
                manifest.base_crc = Some(
                    u32::from_str_radix(fields[1], 16)
                        .map_err(|_| corrupt(format!("bad base_crc in manifest line {line:?}")))?,
                );
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("base_leader") if fields.len() == 2 && version >= 3 => {
                manifest.base_leader =
                    Some(fields[1].parse().map_err(|_| {
                        corrupt(format!("bad base_leader in manifest line {line:?}"))
                    })?);
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("mode") if fields.len() == 2 && version >= 3 => {
                manifest.mode = fields[1].to_string();
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("node") if fields.len() == 2 && version >= 3 => {
                manifest.node_id = unescape_rel(fields[1])?;
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("table") if fields.len() == 4 => {
                let name = unescape_rel(fields[1])?;
                let rows: u64 = fields[2]
                    .parse()
                    .map_err(|_| corrupt(format!("bad table rows in line {line:?}")))?;
                let crc = u32::from_str_radix(fields[3], 16)
                    .map_err(|_| corrupt(format!("bad table crc in line {line:?}")))?;
                manifest.tables.push(TableStat { name, rows, crc });
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("incr_from") if fields.len() == 3 => {
                manifest.incr_from = Some(unescape_rel(fields[1])?);
                manifest.incr_from_crc = Some(
                    u32::from_str_radix(fields[2], 16)
                        .map_err(|_| corrupt(format!("bad incr_from crc in line {line:?}")))?,
                );
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("source_corrupt") if fields.len() == 2 && version >= 3 => {
                manifest.source_corrupt.push(unescape_rel(fields[1])?);
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("dir") if fields.len() == 2 => {
                let rel = unescape_rel(fields[1])?;
                rel_path_from_slash(&rel)?;
                if !seen_dirs.insert(rel.clone()) {
                    return Err(corrupt(format!("duplicate dir entry {rel:?}")));
                }
                manifest.dirs.push(rel);
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("file") | Some("reffile")
                if fields.len() == 4 || fields.len() == 5 || fields.len() == 6 =>
            {
                let referenced = fields[0] == "reffile";
                if referenced && fields.len() < 5 {
                    return Err(corrupt(format!("bad reffile line {line:?}")));
                }
                if fields.len() == 6 && version < 3 {
                    return Err(corrupt(format!("v3 file line in v{version} manifest")));
                }
                let crc = u32::from_str_radix(fields[1], 16)
                    .map_err(|_| corrupt(format!("bad crc in manifest line {line:?}")))?;
                let size: u64 = fields[2]
                    .parse()
                    .map_err(|_| corrupt(format!("bad size in manifest line {line:?}")))?;
                let (mtime_ms, sha256, rel_s) = if fields.len() == 6 {
                    (
                        fields[3]
                            .parse()
                            .map_err(|_| corrupt(format!("bad mtime in line {line:?}")))?,
                        if fields[4] == "-" {
                            String::new()
                        } else {
                            fields[4].to_string()
                        },
                        fields[5],
                    )
                } else if fields.len() == 5 {
                    (
                        fields[3]
                            .parse()
                            .map_err(|_| corrupt(format!("bad mtime in line {line:?}")))?,
                        String::new(),
                        fields[4],
                    )
                } else {
                    (0, String::new(), fields[3])
                };
                let rel = unescape_rel(rel_s)?;
                rel_path_from_slash(&rel)?;
                if rel == DATA_DIR_LOCK_NAME {
                    return Err(corrupt(format!(
                        "manifest lists the data-directory lock file {rel:?} as data"
                    )));
                }
                if !seen_files.insert(rel.clone()) {
                    return Err(corrupt(format!("duplicate file entry {rel:?}")));
                }
                manifest.total_bytes += size;
                manifest.files.push(ManifestEntry {
                    rel,
                    size,
                    crc,
                    mtime_ms,
                    sha256,
                    referenced,
                });
                crc_hasher.update(line.as_bytes());
                crc_hasher.update(b"\n");
            }
            Some("end") if fields.len() == 4 || fields.len() == 5 => {
                let nfiles: usize = fields[1].parse().map_err(|_| {
                    corrupt(format!("bad file count in manifest end line {line:?}"))
                })?;
                let total: u64 = fields[2].parse().map_err(|_| {
                    corrupt(format!("bad byte total in manifest end line {line:?}"))
                })?;
                let want_crc = u32::from_str_radix(fields[3], 16)
                    .map_err(|_| corrupt(format!("bad crc in manifest end line {line:?}")))?;
                if want_crc != crc_hasher.finish() {
                    return Err(corrupt("manifest CRC mismatch"));
                }
                manifest.crc = want_crc;
                if nfiles != manifest.files.len() || total != manifest.total_bytes {
                    return Err(corrupt("manifest end totals do not match entries"));
                }
                if fields.len() == 5 {
                    // Recorded SHA-256 manifest digest (v4; accepted
                    // on any version so a CRC-fixed rewrite that
                    // kept the digest field is still caught): it
                    // covers every byte before this end line, the
                    // same bytes the CRC above covers.
                    let want_sha = fields[4];
                    if want_sha.len() != 64 || !want_sha.chars().all(|c| c.is_ascii_hexdigit()) {
                        return Err(corrupt(format!("bad manifest sha256 in end line {line:?}")));
                    }
                    let body_end = text.rfind("\nend\t").map(|i| i + 1).unwrap_or(0);
                    let computed = sha256_hex(&text.as_bytes()[..body_end]);
                    if computed != want_sha {
                        return Err(corrupt(
                            "manifest SHA-256 mismatch: manifest body does not match \
                             its recorded digest",
                        ));
                    }
                    manifest.manifest_sha256 = want_sha.to_string();
                }
                end_seen = true;
            }
            _ => return Err(corrupt(format!("unrecognised manifest line {line:?}"))),
        }
    }
    if !end_seen {
        return Err(corrupt("manifest has no end line"));
    }
    Ok(manifest)
}

pub(super) fn read_manifest(backup_dir: &Path) -> OpsResult<Manifest> {
    let path = backup_dir.join(BACKUP_MANIFEST_NAME);
    let text = fs::read_to_string(&path)
        .map_err(|e| corrupt(format!("cannot read manifest {}: {e}", path.display())))?;
    parse_manifest(&text)
}

/// One effective file of a (possibly incremental) backup, resolved
/// to the chain link whose `data/` tree physically holds it.
#[derive(Debug, Clone)]
struct EffectiveEntry {
    pub(super) entry: ManifestEntry,
    source_backup: PathBuf,
}

/// A backup directory resolved through its incremental chain.
#[derive(Debug, Clone)]
pub(super) struct ResolvedBackup {
    /// Leaf (this backup's own) manifest, with v2 metadata.
    pub(super) leaf: Manifest,
    /// Effective file set (leaf view, references resolved).
    pub(super) files: Vec<ManifestEntry>,
    /// Effective (rel -> holding backup) in the same order as `files`.
    pub(super) sources: Vec<PathBuf>,
    pub(super) dirs: Vec<String>,
    pub(super) total_bytes: u64,
    /// Every link from leaf to root ancestor.
    pub(super) chain: Vec<PathBuf>,
    /// Aggregated `source_corrupt` marks across the whole chain
    /// (sorted, deduped): any link taken allow-corrupt over a
    /// failing source marks the effective backup.
    pub(super) source_corrupt: Vec<String>,
}

impl ResolvedBackup {
    pub(super) fn effective_manifest(&self) -> Manifest {
        Manifest {
            version: self.leaf.version,
            kind: self.leaf.kind.clone(),
            wal_seq: self.leaf.wal_seq,
            term: self.leaf.term,
            lineage_id: self.leaf.lineage_id.clone(),
            base_crc: self.leaf.base_crc,
            base_leader: self.leaf.base_leader,
            mode: self.leaf.mode.clone(),
            node_id: self.leaf.node_id.clone(),
            tables: self.leaf.tables.clone(),
            incr_from: self.leaf.incr_from.clone(),
            incr_from_crc: self.leaf.incr_from_crc,
            crc: self.leaf.crc,
            manifest_sha256: self.leaf.manifest_sha256.clone(),
            source_corrupt: self.source_corrupt.clone(),
            dirs: self.dirs.clone(),
            files: self
                .files
                .iter()
                .map(|f| ManifestEntry {
                    referenced: false,
                    ..f.clone()
                })
                .collect(),
            total_bytes: self.total_bytes,
        }
    }
}

/// Resolve `backup_dir` through its incremental chain, refusing a
/// broken chain (missing parent, parent manifest CRC mismatch, a
/// referenced file the parent chain does not hold with the recorded
/// size/CRC, or a cycle) loudly.
pub(super) fn resolve_chain(backup_dir: &Path) -> OpsResult<ResolvedBackup> {
    let mut chain_dirs: Vec<PathBuf> = Vec::new();
    let mut manifests: Vec<Manifest> = Vec::new();
    let mut visited: BTreeSet<PathBuf> = BTreeSet::new();
    let mut cur = backup_dir.to_path_buf();
    loop {
        let key = resolved_lexical(&cur);
        if !visited.insert(key) {
            return Err(corrupt(format!(
                "incremental backup chain has a cycle at {}",
                cur.display()
            )));
        }
        let manifest = read_manifest(&cur)?;
        let is_leaf = manifests.is_empty();
        let _ = is_leaf;
        let parent_ref = manifest.incr_from.clone();
        let parent_crc = manifest.incr_from_crc;
        chain_dirs.push(cur.clone());
        manifests.push(manifest);
        let Some(parent_s) = parent_ref else { break };
        let mut parent = PathBuf::from(&parent_s);
        if !parent.join(BACKUP_MANIFEST_NAME).is_file() {
            // Relocation fallback: a sibling with the parent's
            // directory name (its manifest CRC is still checked).
            if let Some(name) = parent.file_name() {
                let sibling = cur
                    .parent()
                    .map(|p| p.join(name))
                    .unwrap_or_else(|| parent.clone());
                if sibling.join(BACKUP_MANIFEST_NAME).is_file() {
                    parent = sibling;
                }
            }
        }
        if !parent.join(BACKUP_MANIFEST_NAME).is_file() {
            return Err(corrupt(format!(
                "broken incremental chain: parent backup {parent_s} of {} is missing",
                cur.display()
            )));
        }
        let parent_manifest = read_manifest(&parent)?;
        if let Some(want) = parent_crc {
            if parent_manifest.crc != want {
                return Err(corrupt(format!(
                    "broken incremental chain: parent {} manifest CRC mismatch (chain broken)",
                    parent.display()
                )));
            }
        }
        cur = parent;
    }
    // HIGH-3: the effective file set is EXACTLY the leaf manifest's
    // file list (each incremental records its own full live set).
    // Ancestor-only files — deleted between parent and child (DROP
    // TABLE, DELETE compaction, superseded generations) — must NOT
    // be materialised, or a restore resurrects them over the child's
    // live tree. `reffile` entries resolve to the holding ancestor:
    // the nearest link (root->leaf) whose manifest physically holds
    // the file with the recorded size/CRC/SHA-256. Directories are
    // likewise the leaf's own list.
    let leaf_manifest = manifests.first().cloned().unwrap_or_default();
    // Physical holders, root -> leaf (nearer links override).
    let mut holders: BTreeMap<String, EffectiveEntry> = BTreeMap::new();
    for (manifest, link_dir) in manifests.iter().rev().zip(chain_dirs.iter().rev()) {
        for f in &manifest.files {
            if !f.referenced {
                holders.insert(
                    f.rel.clone(),
                    EffectiveEntry {
                        entry: f.clone(),
                        source_backup: link_dir.clone(),
                    },
                );
            }
        }
    }
    let leaf_dir = chain_dirs.first().cloned().unwrap_or_default();
    let mut files = Vec::with_capacity(leaf_manifest.files.len());
    let mut sources = Vec::with_capacity(leaf_manifest.files.len());
    let mut total_bytes = 0u64;
    for f in &leaf_manifest.files {
        total_bytes += f.size;
        if f.referenced {
            match holders.get(&f.rel) {
                Some(existing)
                    if existing.entry.size == f.size
                        && existing.entry.crc == f.crc
                        && (f.sha256.is_empty()
                            || existing.entry.sha256.is_empty()
                            || existing.entry.sha256 == f.sha256) =>
                {
                    files.push(f.clone());
                    sources.push(existing.source_backup.clone());
                }
                _ => {
                    return Err(corrupt(format!(
                        "broken incremental chain: referenced file {:?} is not held \
                         by the parent chain with the recorded size/CRC",
                        f.rel
                    )));
                }
            }
        } else {
            files.push(f.clone());
            sources.push(leaf_dir.clone());
        }
    }
    let mut source_corrupt: Vec<String> = Vec::new();
    for m in &manifests {
        for s in &m.source_corrupt {
            if !source_corrupt.contains(s) {
                source_corrupt.push(s.clone());
            }
        }
    }
    source_corrupt.sort();
    Ok(ResolvedBackup {
        leaf: leaf_manifest,
        files,
        sources,
        dirs: {
            let leaf = manifests.first().cloned().unwrap_or_default();
            leaf.dirs
        },
        total_bytes,
        chain: chain_dirs,
        source_corrupt,
    })
}

/// Verify every link's physically present files (size + CRC, no
/// extras) and, for a single-link backup, the strict tree check.
pub(super) fn verify_resolved(resolved: &ResolvedBackup) -> OpsResult<()> {
    if resolved.chain.len() == 1 {
        let data_root = resolved.chain[0].join(BACKUP_DATA_DIR);
        return verify_tree(&data_root, &resolved.leaf);
    }
    for link in &resolved.chain {
        let manifest = read_manifest(link)?;
        let data_root = link.join(BACKUP_DATA_DIR);
        if !data_root.is_dir() {
            return Err(corrupt(format!(
                "backup data directory {} is missing (broken chain)",
                data_root.display()
            )));
        }
        let mut expected: BTreeSet<String> = BTreeSet::new();
        for f in manifest.files.iter().filter(|f| !f.referenced) {
            expected.insert(f.rel.clone());
            let p = data_root.join(rel_path_from_slash(&f.rel)?);
            let meta = fs::metadata(&p).map_err(|e| {
                corrupt(format!(
                    "missing file {:?} in {}: {e} (broken chain)",
                    f.rel,
                    data_root.display()
                ))
            })?;
            if !meta.is_file() || meta.len() != f.size {
                return Err(corrupt(format!(
                    "size mismatch for {:?} in {} (broken chain)",
                    f.rel,
                    data_root.display()
                )));
            }
            let (size, crc, sha) = file_crc(&p)?;
            if size != f.size || crc != f.crc {
                return Err(corrupt(format!(
                    "CRC mismatch for {:?} in {} (broken chain)",
                    f.rel,
                    data_root.display()
                )));
            }
            if !f.sha256.is_empty() && sha != f.sha256 {
                return Err(corrupt(format!(
                    "SHA-256 mismatch for {:?} in {} (broken chain)",
                    f.rel,
                    data_root.display()
                )));
            }
        }
        let (_dirs, present) = collect_tree(&data_root)
            .map_err(|e| corrupt(format!("cannot walk backup tree: {e}")))?;
        for f in &present {
            if !expected.contains(f) {
                return Err(corrupt(format!(
                    "unexpected file {f:?} in backup tree {}",
                    data_root.display()
                )));
            }
        }
    }
    Ok(())
}

/// Check every manifest entry against the tree at `data_root`, and
/// reject unexpected extra files/directories.
pub(super) fn verify_tree(data_root: &Path, manifest: &Manifest) -> OpsResult<()> {
    if !data_root.is_dir() {
        return Err(corrupt(format!(
            "backup data directory {} is missing",
            data_root.display()
        )));
    }
    for rel in &manifest.dirs {
        let p = data_root.join(rel_path_from_slash(rel)?);
        let meta =
            fs::metadata(&p).map_err(|e| corrupt(format!("missing directory {rel:?}: {e}")))?;
        if !meta.is_dir() {
            return Err(corrupt(format!("manifest dir {rel:?} is not a directory")));
        }
    }
    let mut expected_files = BTreeSet::new();
    let mut hash_jobs: Vec<(&ManifestEntry, PathBuf)> = Vec::with_capacity(manifest.files.len());
    for f in &manifest.files {
        expected_files.insert(f.rel.clone());
        let p = data_root.join(rel_path_from_slash(&f.rel)?);
        let meta =
            fs::metadata(&p).map_err(|e| corrupt(format!("missing file {:?}: {e}", f.rel)))?;
        if !meta.is_file() {
            return Err(corrupt(format!(
                "manifest file {:?} is not a regular file",
                f.rel
            )));
        }
        if meta.len() != f.size {
            return Err(corrupt(format!(
                "size mismatch for {:?}: manifest {}, on disk {}",
                f.rel,
                f.size,
                meta.len()
            )));
        }
        hash_jobs.push((f, p));
    }
    // HIGH B: hash files in parallel (the post-write verify
    // of a multi-GiB backup otherwise re-reads the whole tree
    // CRC+SHA256-serially, dominating backup wall time). Verdicts
    // are still rendered in manifest order: the first error or
    // mismatch in file order is the one reported, exactly as the
    // sequential loop did.
    use rayon::prelude::*;
    let hashed: Vec<OpsResult<FileHash>> =
        backup_pool().install(|| hash_jobs.par_iter().map(|(_, p)| file_crc(p)).collect());
    for ((f, _), result) in hash_jobs.iter().zip(hashed) {
        let (size, crc, sha) = result?;
        if size != f.size || crc != f.crc {
            return Err(corrupt(format!(
                "CRC mismatch for {:?}: manifest {:08x} ({} bytes), computed {:08x} ({} bytes)",
                f.rel, f.crc, f.size, crc, size
            )));
        }
        if !f.sha256.is_empty() && sha != f.sha256 {
            return Err(corrupt(format!(
                "SHA-256 mismatch for {:?}: content does not match the manifest hash",
                f.rel
            )));
        }
    }
    // No extras: anything on disk must be listed.
    let (dirs, files) =
        collect_tree(data_root).map_err(|e| corrupt(format!("cannot walk backup tree: {e}")))?;
    let expected_dirs: BTreeSet<&str> = manifest.dirs.iter().map(|s| s.as_str()).collect();
    for d in &dirs {
        if !expected_dirs.contains(d.as_str()) {
            return Err(corrupt(format!(
                "unexpected directory {d:?} in backup tree"
            )));
        }
    }
    for f in &files {
        if !expected_files.contains(f) {
            return Err(corrupt(format!("unexpected file {f:?} in backup tree")));
        }
    }
    Ok(())
}

/// Schema-presence scan over a backup's *effective* file set
/// (round-5 HIGH A): every column listed in a partition's `.schema`
/// must have its file in the effective set (through the partition's
/// `CURRENT` generation, compressed generations exempt), when the
/// partition carries data evidence (a non-empty column file or a
/// sidecar entry recording bytes). This catches backups taken
/// before the online missing-column fix — whose manifests are
/// self-consistent and carry no `source_corrupt` mark — at plain
/// verify and at restore, before any target is touched. Pure
/// metadata over the resolved chain: no column bytes are read
/// beyond schemas/sidecars.
pub(super) fn scan_effective_missing_columns(resolved: &ResolvedBackup) -> OpsResult<Vec<String>> {
    let mut by_rel: BTreeMap<String, (u64, PathBuf)> = BTreeMap::new();
    for (f, src) in resolved.files.iter().zip(resolved.sources.iter()) {
        by_rel.insert(
            f.rel.clone(),
            (
                f.size,
                src.join(BACKUP_DATA_DIR).join(rel_path_from_slash(&f.rel)?),
            ),
        );
    }
    let join_rel = |dir: &str, name: &str| -> String {
        if dir.is_empty() {
            name.to_string()
        } else {
            format!("{dir}/{name}")
        }
    };
    let mut missing = Vec::new();
    let schema_rels: Vec<String> = by_rel
        .keys()
        .filter(|r| r.as_str() == ".schema" || r.ends_with("/.schema"))
        .cloned()
        .collect();
    for schema_rel in schema_rels {
        let part_rel = schema_rel
            .strip_suffix(".schema")
            .map(|s| s.strip_suffix('/').unwrap_or(s))
            .unwrap_or("")
            .to_string();
        let Some((_, schema_path)) = by_rel.get(&schema_rel) else {
            continue;
        };
        let Ok(schema) = crate::types::read_schema_file(schema_path) else {
            continue;
        };
        let mut storage_rel = part_rel.clone();
        if let Some((_, current_path)) = by_rel.get(&join_rel(&part_rel, "CURRENT")) {
            if let Ok(text) = fs::read_to_string(current_path) {
                let name = text.trim();
                if crate::partition::is_generation_name(name) {
                    storage_rel = join_rel(&part_rel, name);
                }
            }
        }
        if by_rel.contains_key(&join_rel(&storage_rel, crate::compress::MANIFEST_FILE_NAME)) {
            continue; // compressed generation: raw files legitimately absent
        }
        let schema_files = schema_column_files(&schema);
        let entries: Vec<(crate::types::FileStem, u64, u32)> = by_rel
            .get(&join_rel(&storage_rel, crate::partition::CHECKSUMS_FILE))
            .and_then(|(_, p)| fs::read(p).ok())
            .and_then(|b| crate::partition::parse_checksums(&b).ok())
            .unwrap_or_default();
        let entry_lengths: Vec<(String, u64)> = entries
            .iter()
            .map(|(n, l, _)| (n.as_str().to_string(), *l))
            .collect();
        let mut evidence_lengths = entry_lengths.clone();
        evidence_lengths.extend(schema_files.iter().filter_map(|name| {
            by_rel
                .get(&join_rel(&storage_rel, name))
                .map(|(size, _)| (name.clone(), *size))
        }));
        let has_evidence = has_data_evidence(&schema_files, &evidence_lengths);
        if !has_evidence {
            continue;
        }
        for name in &schema_files {
            let rel_file = join_rel(&storage_rel, name);
            match by_rel.get(&rel_file) {
                None => {
                    missing.push(format!(
                        "{rel_file} (missing from backup; listed in .schema)"
                    ));
                }
                // HIGH A: a zero-length column is truncation
                // when its sidecar entry records bytes, or (with no
                // entry covering it) when sibling evidence proves the
                // partition carries rows. A recorded 0 is decisive
                // the other way: legitimately empty partitions carry
                // 0-byte column files beside a sidecar recording 0.
                Some((0, _))
                    if !name.ends_with(crate::types::VAR_BLOB_SUFFIX)
                        && match entries.iter().find(|(n, _, _)| n.as_str() == name) {
                            Some((_, recorded, _)) => *recorded > 0,
                            None => has_evidence,
                        } =>
                {
                    missing.push(format!(
                        "{rel_file} (zero-length in backup; listed in .schema)"
                    ));
                }
                Some(_) => {}
            }
        }
    }
    // Issue #342: a manifest-consistent backup can also lose the
    // `.schema` itself. Discover candidate partitions from the
    // manifest's own file rels (`<date>/<table>/...`) and flag any
    // `<date>/<table>` carrying data evidence (CURRENT, a `.layout`
    // naming rows, a `.checksums` recording bytes, a compression
    // manifest, or a non-staging data file at the partition root or
    // in a `gen-*` generation) whose `.schema` is not in the backup.
    // Staging-only and descriptor-only partitions carry none of this
    // evidence and stay unflagged (empty placeholders pass).
    {
        let mut carrying: BTreeSet<String> = BTreeSet::new();
        for rel in by_rel.keys() {
            let parts: Vec<&str> = rel.split('/').collect();
            if parts.len() < 3 {
                continue;
            }
            if crate::types::Date::parse(parts[0]).is_err() {
                continue;
            }
            if parts.iter().any(|c| {
                c.starts_with(".seg-")
                    || c.starts_with(".copy-tmp-")
                    || c.starts_with(".alter-tmp-")
                    || c.contains(".alter-tmp")
            }) {
                continue;
            }
            let part = format!("{}/{}", parts[0], parts[1]);
            let fname = parts[parts.len() - 1];
            let evidence = match fname {
                "CURRENT" => true,
                ".layout" => {
                    let path = by_rel[rel].1.clone();
                    match crate::partition::LayoutDesc::read_from(path.parent().unwrap_or(&path)) {
                        Ok(Some(desc)) => desc.body_rows > 0,
                        Ok(None) => false,
                        Err(_) => true,
                    }
                }
                ".checksums" => {
                    let path = by_rel[rel].1.clone();
                    match fs::read(&path)
                        .ok()
                        .and_then(|b| crate::partition::parse_checksums(&b).ok())
                    {
                        Some(entries) => entries.iter().any(|(_, len, _)| *len > 0),
                        None => true,
                    }
                }
                _ => {
                    !fname.starts_with('.')
                        && !fname.ends_with(".parted")
                        && !fname.ends_with(".gidx")
                        && !fname.ends_with(".sidx")
                        && !fname.ends_with(".tmp")
                }
            };
            if evidence {
                carrying.insert(part);
            }
        }
        for part in carrying {
            if !by_rel.contains_key(&format!("{part}/.schema")) {
                missing.push(format!(
                    "{part}/.schema (missing from backup; partition carries data files)"
                ));
            }
        }
    }
    missing.sort();
    missing.dedup();
    Ok(missing)
}

/// Verify a backup directory: manifest well-formed (including its
/// CRC), every listed file present with matching size and CRC32C,
/// and no unexpected extra files.
///
/// This is a pure read — it takes no data-directory lock (a backup
/// directory is not a live data directory) and writes nothing, not
/// even a `.lock` file. It is therefore safe to run at any time,
/// including while a server runs on the original data directory.
pub fn verify_backup(backup_dir: &Path) -> OpsResult<VerifyReport> {
    let resolved = resolve_chain(backup_dir)?;
    verify_resolved(&resolved)?;
    // HIGH A: a backup whose effective set lacks a
    // schema-listed column file is refused even when it carries no
    // `source_corrupt` mark (pre-fix online backups). Missing
    // columns already covered by a mark keep the marked-backup
    // contract (Ok report + marks; CLI exits 1, deep verify and
    // strict restore refuse).
    let missing_columns = scan_effective_missing_columns(&resolved)?;
    let unmarked: Vec<&String> = missing_columns
        .iter()
        .filter(|m| {
            let rel = m.split(" (").next().unwrap_or(m.as_str());
            !resolved
                .source_corrupt
                .iter()
                .any(|s| s.starts_with(&format!("{rel} (")))
        })
        .collect();
    if !unmarked.is_empty() {
        return Err(corrupt(format!(
            "verify refused: backup is missing {} schema column file(s) \
             ({}); the backup does not contain every column its .schema lists",
            unmarked.len(),
            unmarked
                .iter()
                .map(|s| s.as_str())
                .collect::<Vec<_>>()
                .join("; ")
        )));
    }
    // Integrity level actually enforced above: SHA-256 only when
    // every effective file carries a recorded digest and every
    // chain link's physically held files do too. Anything else
    // (v1/v2 manifests, a v3 entry shipped with `-` for its digest,
    // a legacy parent link in an incremental chain) verified on
    // CRC32C alone and is reported as such, never silently.
    let mut sha256_all =
        resolved.leaf.version >= 3 && resolved.files.iter().all(|f| !f.sha256.is_empty());
    if sha256_all {
        for link in &resolved.chain {
            let link_manifest = read_manifest(link)?;
            if link_manifest
                .files
                .iter()
                .filter(|f| !f.referenced)
                .any(|f| f.sha256.is_empty())
            {
                sha256_all = false;
                break;
            }
        }
    }
    let manifest_sha256 = fs::read(backup_dir.join(BACKUP_MANIFEST_NAME))
        .map(|b| sha256_hex(&b))
        .unwrap_or_default();
    Ok(VerifyReport {
        src: backup_dir.to_path_buf(),
        files: resolved.files.len(),
        bytes: resolved.total_bytes,
        wal_seq: resolved.leaf.wal_seq,
        term: resolved.leaf.term,
        integrity: if sha256_all {
            "sha256".to_string()
        } else {
            "legacy_crc_only".to_string()
        },
        manifest_sha256,
        kind: if resolved.leaf.kind.is_empty() {
            "offline".to_string()
        } else {
            resolved.leaf.kind.clone()
        },
        source_corrupt: resolved.source_corrupt.clone(),
        missing_columns,
    })
}

/// Deep verify: CRC/manifest/chain verification, then restore into
/// a scratch tree, open it with the engine, and compare per-table
/// row counts and content CRCs against the manifest (v2 backups).
pub fn verify_backup_deep(backup_dir: &Path) -> OpsResult<VerifyReport> {
    let report = verify_backup(backup_dir)?;
    if !report.source_corrupt.is_empty() {
        return Err(corrupt(format!(
            "deep verify refused: backup is marked source_corrupt ({} source file(s) \
             failed their .checksums sidecar checks at backup time: {})",
            report.source_corrupt.len(),
            report.source_corrupt.join("; ")
        )));
    }
    let leaf = read_manifest(backup_dir)?;
    // Unique per call (pid + clock nanos + process counter): two
    // concurrent deep verifies in one process must never share a
    // scratch tree (millisecond granularity collided under parallel
    // test load, one verify deleting the other's tree mid-restore).
    let scratch_root =
        std::env::temp_dir().join(format!("esuyo-deep-verify-{}", unique_tmp_suffix()));
    let data = scratch_root.join("data");
    let result = (|| -> OpsResult<()> {
        restore_backup(backup_dir, &data)?;
        // Issue #334: deep verify must also fail a backup whose
        // restored tree is not a clean data tree (e.g. generation
        // files never captured), even when the manifest statistics
        // agree with the short restored scan. (`restore_backup`
        // already enforces this; the explicit check keeps deep
        // verify's contract independent of the restore path.)
        verify_restored_tree_clean(&data).map_err(|e| {
            corrupt(format!(
                "deep verify refused: restored tree is not clean: {e}"
            ))
        })?;
        let engine = crate::Engine::open(&data)
            .map_err(|e| corrupt(format!("deep verify: cannot open restored tree: {e}")))?;
        if !leaf.tables.is_empty() {
            let names: Vec<String> = leaf.tables.iter().map(|t| t.name.clone()).collect();
            let got = table_stats_for(&engine, &names, true)?;
            for want in &leaf.tables {
                let g = got.iter().find(|g| g.name == want.name).ok_or_else(|| {
                    corrupt(format!("deep verify: table {:?} missing", want.name))
                })?;
                if g.rows != want.rows {
                    return Err(corrupt(format!(
                        "deep verify: table {:?} row count {} != manifest {}",
                        want.name, g.rows, want.rows
                    )));
                }
                if g.crc != want.crc {
                    return Err(corrupt(format!(
                        "deep verify: table {:?} content CRC mismatch",
                        want.name
                    )));
                }
            }
        }
        Ok(())
    })();
    let _ = fs::remove_dir_all(&scratch_root);
    result?;
    Ok(report)
}

/// Report from [`archive_wal_segments`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveReport {
    pub copied: usize,
    pub skipped: usize,
    pub bytes: u64,
}

/// File name of the WAL lineage marker inside an archive directory
/// (HIGH-6): one `lineage_id` token per line, written by the
/// archiver. PITR compares it with the base backup's lineage.
pub const WAL_LINEAGE_FILE: &str = ".esuyo-wal-lineage";

/// First seq encoded in a segment file name (`<first_seq:020>.seg`).
pub(super) fn segment_first_seq(path: &Path) -> Option<u64> {
    let stem = path.file_stem()?.to_str()?;
    stem.parse::<u64>().ok()
}

/// Valid frame prefix of a WAL segment file (HIGH-5): frames are v3
/// `[len u32 LE][crc32c u32 LE][term u64][leader u64][seq u64][kind u8][payload]`
/// with `len` counting everything after the length field and the CRC
/// covering `term..payload`. Returns `(valid_len, crc32c_of_prefix)`
/// for the longest prefix of complete, CRC-valid, seq-contiguous
/// frames starting at the segment's first seq. The active segment is
/// preallocated to its full configured size, so its physical length
/// never changes while it grows — the valid prefix is the only
/// length that tells the truth, and stopping at the first invalid
/// frame also drops any torn tail the writer has not finished.
fn wal_valid_prefix(path: &Path) -> OpsResult<(u64, u32)> {
    use std::io::Read;
    let Some(mut expect_seq) = segment_first_seq(path) else {
        return Ok((0, 0));
    };
    let mut file = fs::File::open(path)?;
    let mut hasher = Crc32c::new();
    let mut valid_len = 0u64;
    loop {
        let mut header = [0u8; 8];
        match file.read_exact(&mut header) {
            Ok(()) => {}
            Err(_) => break,
        }
        let len = u32::from_le_bytes([header[0], header[1], header[2], header[3]]) as usize;
        let crc_stored = u32::from_le_bytes([header[4], header[5], header[6], header[7]]);
        // body = frame minus len+crc fields: len-4 bytes must exist.
        // v3 minimum body after len+crc: term+leader+seq+kind = 25.
        if !(29..=(1usize << 31)).contains(&len) {
            // CRC-valid short frame = complete pre-v3 frame: hard
            // error, never a silently truncated archival prefix.
            if (21..29).contains(&len) {
                let mut short_body = vec![0u8; len - 4];
                if file.read_exact(&mut short_body).is_ok() && crc32c(&short_body) == crc_stored {
                    return Err(corrupt(format!(
                        "archived WAL {}: CRC-valid pre-v3 frame (len {len}); old WAL format refused",
                        path.display()
                    )));
                }
            }
            break;
        }
        let body_len = len - 4;
        let mut body = vec![0u8; body_len];
        if file.read_exact(&mut body).is_err() {
            break;
        }
        if crc32c(&body) != crc_stored {
            break;
        }
        if body[24] & crate::repl::log::FRAME_VERSION_V3_FLAG == 0 {
            // CRC-valid pre-v3 frame (the CRC check above passed):
            // a good CRC is not a torn write. Hard error, never a
            // silently truncated archival prefix (#405 leader
            // note 1, #451) — matching `repl::log::scan_segment`.
            return Err(corrupt(format!(
                "archived WAL {}: CRC-valid pre-v3 frame without leader flag; old WAL format refused",
                path.display()
            )));
        }
        let seq = u64::from_le_bytes(body[16..24].try_into().unwrap_or([0u8; 8]));
        if seq != expect_seq {
            break;
        }
        hasher.update(&header);
        hasher.update(&body);
        valid_len += 8 + body_len as u64;
        expect_seq = expect_seq.saturating_add(1);
    }
    Ok((valid_len, hasher.finish()))
}

/// Copy the valid prefix (see [`wal_valid_prefix`]) of `src` to
/// `dst` via tmp+rename, verifying length + CRC of the copy.
/// Returns `(valid_len, crc)` of the prefix.
fn copy_valid_prefix(src: &Path, dst: &Path, valid_len: u64, expect_crc: u32) -> OpsResult<()> {
    use std::io::{Read, Write};
    let mut input = fs::File::open(src)?;
    let tmp = dst.with_extension(format!("tmp-{}", unique_tmp_suffix()));
    let mut output = fs::File::create(&tmp)?;
    set_file_mode_0600(&tmp);
    let mut hasher = Crc32c::new();
    let mut remaining = valid_len;
    let mut buf = [0u8; 64 * 1024];
    while remaining > 0 {
        let want = (remaining.min(buf.len() as u64)) as usize;
        let n = input.read(&mut buf[..want])?;
        if n == 0 {
            break;
        }
        output.write_all(&buf[..n])?;
        hasher.update(&buf[..n]);
        remaining -= n as u64;
    }
    output.sync_all()?;
    drop(output);
    if remaining != 0 || hasher.finish() != expect_crc {
        let _ = fs::remove_file(&tmp);
        return Err(corrupt(format!(
            "archived WAL copy of {} failed its CRC/length check",
            src.display()
        )));
    }
    fs::rename(&tmp, dst)?;
    Ok(())
}

/// Read the lineage id recorded by `archive_wal_segments_with_lineage`
/// in `archive_dir`, if any (HIGH-6).
pub(super) fn read_archive_lineage(archive_dir: &Path) -> Option<String> {
    let text = fs::read_to_string(archive_dir.join(WAL_LINEAGE_FILE)).ok()?;
    let id = text.trim().lines().next()?.trim().to_string();
    if id.is_empty() {
        None
    } else {
        Some(id)
    }
}

/// Lineage id of the WAL in `wal_dir`, read from the sibling
/// `.repl_state` the data root carries (`<root>/wal` layout), if
/// present. Used by [`archive_wal_segments`] when the caller does
/// not pass one explicitly.
fn lineage_of_wal_dir(wal_dir: &Path) -> Option<String> {
    for cand in [
        wal_dir.parent().map(|p| p.join(".repl_state")),
        Some(wal_dir.join(".repl_state")),
    ] {
        let Some(path) = cand else { continue };
        let Ok(text) = fs::read_to_string(&path) else {
            continue;
        };
        for line in text.lines() {
            if let Some(v) = line.strip_prefix("lineage_id=") {
                let v = v.trim();
                if !v.is_empty() {
                    return Some(v.to_string());
                }
            }
        }
    }
    None
}

/// Copy WAL segments from `wal_dir` into `archive_dir` (sealed
/// segments are immutable; the active segment's *valid prefix* is
/// re-copied on every cycle as it grows — HIGH-5: the active
/// segment file is preallocated, so its physical length is
/// constant and a length-based skip froze the archive at whatever
/// prefix existed when it was first copied). Each copy is length-
/// and CRC-checked against the parsed valid prefix and published
/// tmp+rename. Already-archived segments whose archived length
/// already equals the current valid prefix are skipped. This is
/// the continuous-archiving half of point-in-time recovery: run it
/// periodically (the server's `--archive-wal` does), then
/// retain/prune the source WAL freely.
pub fn archive_wal_segments(wal_dir: &Path, archive_dir: &Path) -> OpsResult<ArchiveReport> {
    archive_wal_segments_with_lineage(wal_dir, archive_dir, lineage_of_wal_dir(wal_dir).as_deref())
}

/// [`archive_wal_segments`] with the source timeline's lineage id
/// recorded in the archive (HIGH-6). The server's archiver passes
/// the live repl state's id; the plain form reads it from the
/// sibling `.repl_state` when available.
pub fn archive_wal_segments_with_lineage(
    wal_dir: &Path,
    archive_dir: &Path,
    lineage_id: Option<&str>,
) -> OpsResult<ArchiveReport> {
    create_dir_0700(archive_dir)?;
    let mut segs: Vec<PathBuf> = Vec::new();
    if wal_dir.is_dir() {
        for entry in fs::read_dir(wal_dir)? {
            let p = entry?.path();
            if p.extension().map(|e| e == "seg").unwrap_or(false) && p.is_file() {
                segs.push(p);
            }
        }
    }
    segs.sort();
    let mut report = ArchiveReport {
        copied: 0,
        skipped: 0,
        bytes: 0,
    };
    for src in segs {
        let name = src
            .file_name()
            .unwrap_or_default()
            .to_string_lossy()
            .into_owned();
        let dst = archive_dir.join(&name);
        let (valid_len, prefix_crc) = wal_valid_prefix(&src)?;
        if valid_len == 0 {
            report.skipped += 1;
            continue;
        }
        if let Ok(m) = fs::metadata(&dst) {
            if m.len() == valid_len {
                // Length matches the current valid prefix: nothing
                // new to archive. (Content equality for a same-
                // length rewrite is covered at PITR time by the
                // per-record CRCs and the lineage/anchor checks.)
                report.skipped += 1;
                continue;
            }
        }
        copy_valid_prefix(&src, &dst, valid_len, prefix_crc)?;
        report.copied += 1;
        report.bytes += valid_len;
    }
    // #405 step 2: the archived dir carries the source WAL's BASE
    // header alongside its segments, so it stays a self-describing
    // WAL dir (PITR re-derives the base from the first archived
    // segment before opening it — see `restore_backup_until`).
    let src_base = wal_dir.join(crate::repl::log::WAL_BASE_FILE);
    if src_base.is_file() {
        let bytes = fs::read(&src_base)?;
        let dst_base = archive_dir.join(crate::repl::log::WAL_BASE_FILE);
        if fs::read(&dst_base).ok().as_deref() != Some(bytes.as_slice()) {
            let tmp = archive_dir.join(format!(
                ".{}.tmp-{}",
                crate::repl::log::WAL_BASE_FILE,
                unique_tmp_suffix()
            ));
            fs::write(&tmp, &bytes)?;
            set_file_mode_0600(&tmp);
            fs::rename(&tmp, &dst_base)?;
        }
    }
    if let Some(id) = lineage_id.filter(|s| !s.is_empty()) {
        let path = archive_dir.join(WAL_LINEAGE_FILE);
        let want = format!("{id}\n");
        let current = fs::read_to_string(&path).unwrap_or_default();
        if current != want {
            let tmp = archive_dir.join(format!(".{WAL_LINEAGE_FILE}.tmp-{}", unique_tmp_suffix()));
            fs::write(&tmp, &want)?;
            set_file_mode_0600(&tmp);
            fs::rename(&tmp, &path)?;
        }
    }
    Ok(report)
}

/// Anchor identity of archived WAL record `seq` (HIGH-6): scans
/// segment files' valid frame prefixes for the record and returns
/// `(term, crc32c(payload))` — the payload CRC is the same value a
/// snapshot manifest records as `base_crc` for that seq. `Ok(None)`
/// when the archive does not hold the record. A CRC-valid pre-v3
/// frame met before `seq` is a hard error (#405 leader note 1),
/// never a silent stop that would just look like a missing record.
pub(super) fn archive_record_anchor(archive_dir: &Path, seq: u64) -> OpsResult<Option<(u64, u32)>> {
    use std::io::Read;
    let mut segs: Vec<PathBuf> = Vec::new();
    let Ok(rd) = fs::read_dir(archive_dir) else {
        return Ok(None);
    };
    for entry in rd.flatten() {
        let p = entry.path();
        if p.extension().map(|e| e == "seg").unwrap_or(false) && p.is_file() {
            segs.push(p);
        }
    }
    segs.sort();
    for path in segs {
        let Some(mut _expect) = segment_first_seq(&path) else {
            continue;
        };
        let Ok(mut file) = fs::File::open(&path) else {
            continue;
        };
        loop {
            let mut header = [0u8; 8];
            if file.read_exact(&mut header).is_err() {
                break;
            }
            let len = u32::from_le_bytes([header[0], header[1], header[2], header[3]]) as usize;
            let crc_stored = u32::from_le_bytes([header[4], header[5], header[6], header[7]]);
            if !(29..=(1usize << 31)).contains(&len) {
                // CRC-valid short frame = complete pre-v3 frame:
                // hard error before the anchor, like the long form.
                if (21..29).contains(&len) {
                    let mut short_body = vec![0u8; len - 4];
                    if file.read_exact(&mut short_body).is_ok() && crc32c(&short_body) == crc_stored
                    {
                        return Err(corrupt(format!(
                            "archived WAL {}: CRC-valid pre-v3 frame (len {len}); old WAL format refused",
                            path.display()
                        )));
                    }
                }
                break;
            }
            let mut body = vec![0u8; len - 4];
            if file.read_exact(&mut body).is_err() || crc32c(&body) != crc_stored {
                break;
            }
            if body[24] & crate::repl::log::FRAME_VERSION_V3_FLAG == 0 {
                return Err(corrupt(format!(
                    "archived WAL {}: CRC-valid pre-v3 frame without leader flag; old WAL format refused",
                    path.display()
                )));
            }
            let rec_seq = u64::from_le_bytes(body[16..24].try_into().unwrap_or([0u8; 8]));
            if rec_seq == seq {
                let term = u64::from_le_bytes(body[0..8].try_into().unwrap_or([0u8; 8]));
                // Payload = frame body after term+leader+seq+kind (v3).
                return Ok(Some((term, crc32c(&body[25..]))));
            }
            _expect = _expect.saturating_add(1);
            if rec_seq > seq {
                return Ok(None);
            }
        }
    }
    Ok(None)
}
