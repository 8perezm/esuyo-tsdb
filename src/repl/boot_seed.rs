//! #495 round 2: seed the checkpoint stamp map at open from durable
//! per-partition evidence, so the first checkpoint after a restart
//! only re-certifies partitions whose bytes changed since their last
//! certification instead of the whole tree.
//!
//! Round 1 (#495) removed redundant whole-tree sync sweeps and
//! parallelised the rest, but after any restart the in-memory stamp
//! map is empty, so the first checkpoint still stat-dirties every
//! file and CRC-verifies + re-syncs every partition — O(tree) fsyncs,
//! which under disk saturation is what stretches boot past 300 s
//! (review of round 1, `jobs/storage/review-boot-495.md`).
//!
//! Seeding here never publishes or advances anything. It only
//! widens the "unchanged since last certification" evidence from
//! in-memory stamps to durable evidence that a certification with
//! the usual publish ordering (CRC pass -> fsyncs -> manifest/sidecar
//! rename -> dir sync) already happened for exactly the bytes now on
//! disk:
//!
//! - an applying partition manifest (same generation / schema pin /
//!   layout / table identity the certify and verify walks require)
//!   whose recorded column lengths match every live column file, or
//! - when no manifest applies (a publish owns the live generation,
//!   leaving the manifest superseded), a `.checksums` sidecar in the
//!   live generation storage whose entries match every live column
//!   file by length (a manifest must exist, so a never-certified
//!   partition is not seeded), and
//! - overlay pointers matching their evidence (manifest-recorded
//!   pointer bytes + payload length/CRC, or self-consistent pointer
//!   records for the sidecar case), a well-formed `.attrs`, and a
//!   `.closed` flag matching the manifest.
//!
//! Compressed generations are not seeded (their recorded lengths
//! describe the encoded container); they keep today's behaviour.
//! Any check failure simply leaves the partition unseeded: the
//! first checkpoint then treats it exactly as it does today.
//!
//! Round 3 hardening (#495 review NO-GO): length/identity evidence
//! alone is NOT enough to stamp — round 2 stamped partitions
//! damaged while the server was down (same-length pwrite/mmap/
//! backdated-mtime flips and sidecar CRC damage all seeded, and
//! the first checkpoint then advanced `synced_seq` over corrupted
//! certified bytes without refusing). Seeding now additionally
//! requires, in this process: recovery did not skip the partition
//! as damaged (#468 registry), and `verify_partition_prefixes`
//! reproduces every recorded prefix CRC. The CRC pass the first
//! checkpoint used to do per partition moves to seed time; the
//! fsync-count reduction (the saturation win) is preserved.
//! Failure direction is always more verification or refusal.
//!
//! Round 4 hardening (#495 review2 NO-GO): the stamps stored for a
//! candidate are captured BEFORE its `verify_partition_prefixes`
//! pass, never re-captured after it. Round 3 verified first and
//! stamped second, so an external writer flipping a certified byte
//! between the CRC read and `stamp_partition_files` had its
//! post-flip metadata stamped as "unchanged since certification"
//! and the first checkpoint advanced `synced_seq` over corrupted
//! bytes (reviewer's inotify stamp-race probe). With stamps-first
//! ordering a flip in that window either lands before the CRC read
//! (verify fails, partition left unseeded) or after it (the stored
//! pre-flip stamp mismatches the file at the first checkpoint, so
//! the partition is dirty and Strict certify refuses). The scoped
//! checkpoint's stat walk already uses this ordering (stamps are
//! captured before `certify_partition`); boot seeding now matches.
//!
//! #449 boundary: seeding does not weaken verify-before-certify.
//! Whatever the first checkpoint (re)certifies is still CRC-verified
//! against its recorded prefix before any publish (`certify_partition`
//! is untouched), and a seeded partition whose files change after
//! seeding (replay appends, heal truncation, tier moves, publishes)
//! re-dirties by stat diff and is verified then. Damage done while
//! down is caught at seed time by the prefix CRC + recovery-skip
//! exclusion above. Damage done *after* seeding by a shared-mmap
//! write that preserves every stamped component (tmpfs, #449's
//! falsification case) remains the intra-session class the scoped
//! checkpoint already accepts for non-dirty partitions; it is
//! still caught before the bytes are served by the recovery
//! sidecar/strict-manifest CRC gate at partition open and before
//! any retention/throttled floor advance by the whole-tree CRC
//! gate (`sync_and_mark_refuses_mmap..._449`).

use std::path::{Path, PathBuf};

#[cfg(unix)]
type Stamp = (u64, u64, u64, i64, u32, i64, u32);

#[cfg(unix)]
fn stamp_of(p: &Path) -> Option<Stamp> {
    use std::os::unix::fs::MetadataExt;
    let m = std::fs::metadata(p).ok()?;
    Some((
        m.dev(),
        m.ino(),
        m.len(),
        m.mtime(),
        m.mtime_nsec() as u32,
        m.ctime(),
        m.ctime_nsec() as u32,
    ))
}

/// Upper bound on an overlay payload read back for seeding; larger
/// payloads leave the partition unseeded (dirty at first checkpoint).
#[cfg(unix)]
const MAX_SEED_PAYLOAD: u64 = 64 * 1024 * 1024;

#[cfg(unix)]
fn payload_matches(path: &Path, len: u64, crc: u32) -> bool {
    if len > MAX_SEED_PAYLOAD {
        return false;
    }
    let Ok(bytes) = std::fs::read(path) else {
        return false;
    };
    bytes.len() as u64 == len && crate::partition::crc32c_fast(&bytes) == crc
}

/// The `.attrs` file must re-render byte-identically from its parsed
/// flags (the same torn test `capture` applies in certify); absent
/// is the canonical empty rendering and is fine.
#[cfg(unix)]
fn attrs_ok(part_root: &Path) -> bool {
    match std::fs::read(part_root.join(".attrs")) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => true,
        Err(_) => false,
        Ok(bytes) => {
            let Some(sorted) = crate::attributes::read_attrs(part_root) else {
                return false;
            };
            let grouped = crate::attributes::read_grouped(part_root).unwrap_or_default();
            let cluster = crate::attributes::read_cluster(part_root);
            crate::attributes::format_attrs_full(&sorted, &grouped, cluster.as_deref()).as_bytes()
                == bytes.as_slice()
        }
    }
}

/// Live column files of a raw generation, in schema order (mirrors
/// `capture`): variable-blob columns contribute offset+blob pairs.
/// Each entry carries both names the certifiers key on: the manifest
/// name (logical for Fixed/VarOffset, the encoded blob name for
/// VarBlob) and the encoded sidecar file stem (`.checksums` entries
/// are encoded file names, #573) — keeping them in distinct typed
/// slots makes a logical-vs-encoded mix-up a compile error.
#[cfg(unix)]
fn live_column_files(
    storage: &Path,
    schema: &[crate::types::ColumnDef],
) -> Vec<(String, crate::types::FileStem, PathBuf)> {
    let mut out = Vec::new();
    for def in schema {
        let stem = crate::types::column_file_name(&def.name);
        if def.is_var_blob_storage() {
            out.push((def.name.clone(), stem.clone(), storage.join(&stem)));
            let blob = crate::types::var_blob_file_name(&stem);
            out.push((
                blob.clone(),
                crate::types::FileStem::from_encoded(&blob),
                storage.join(&blob),
            ));
        } else {
            out.push((def.name.clone(), stem.clone(), storage.join(&stem)));
        }
    }
    out
}

#[cfg(unix)]
fn manifest_columns_match(
    manifest: &crate::manifest::PartitionManifest,
    live: &[(String, crate::types::FileStem, PathBuf)],
) -> bool {
    if manifest.columns.len() != live.len() {
        return false;
    }
    live.iter().all(|(name, _stem, path)| {
        manifest
            .columns
            .iter()
            .find(|c| &c.name == name)
            .is_some_and(|c| std::fs::metadata(path).is_ok_and(|m| m.len() == c.len))
    })
}

#[cfg(unix)]
fn sidecar_columns_match(
    storage: &Path,
    live: &[(String, crate::types::FileStem, PathBuf)],
) -> bool {
    let Ok(bytes) = std::fs::read(storage.join(crate::partition::CHECKSUMS_FILE)) else {
        return false;
    };
    let Ok(entries) = crate::partition::parse_checksums(&bytes) else {
        return false;
    };
    if entries.len() != live.len() {
        return false;
    }
    live.iter().all(|(_name, stem, path)| {
        entries
            .iter()
            .find(|(n, _, _)| n == stem.as_str())
            .is_some_and(|(_, len, _)| std::fs::metadata(path).is_ok_and(|m| m.len() == *len))
    })
}

/// Overlay evidence against an applying manifest: recorded pointer
/// bytes must be exact, payloads must match their recorded pins, and
/// a pointer the manifest does not record must be inert (superseded
/// generation/layout — `capture_deleted`/`capture_updated` rule).
#[cfg(unix)]
fn overlays_match_manifest(
    part_root: &Path,
    manifest: &crate::manifest::PartitionManifest,
    expected_gen: &str,
    layout: &crate::partition::LayoutDesc,
) -> bool {
    // Deleted overlay.
    match std::fs::read(part_root.join(crate::partition::DELETED_POINTER_FILE)) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if manifest.deleted.is_some() {
                return false;
            }
        }
        Err(_) => return false,
        Ok(bytes) => match &manifest.deleted {
            Some(rec) => {
                if bytes != rec.pointer_bytes {
                    return false;
                }
                if rec.payload_len > 0 {
                    let Ok(text) = std::str::from_utf8(&bytes) else {
                        return false;
                    };
                    let Ok(ptr) = crate::partition::DeletedPointer::parse_line(text) else {
                        return false;
                    };
                    if !payload_matches(
                        &ptr.bitmap_path(part_root),
                        rec.payload_len,
                        rec.payload_crc,
                    ) {
                        return false;
                    }
                }
            }
            None => {
                let Ok(text) = std::str::from_utf8(&bytes) else {
                    return false;
                };
                let Ok(ptr) = crate::partition::DeletedPointer::parse_line(text) else {
                    return false;
                };
                if ptr.gen_name == expected_gen && ptr.layout == *layout {
                    return false;
                }
            }
        },
    }
    // Updated overlay.
    match std::fs::read(part_root.join(crate::partition::UPDATED_POINTER_FILE)) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if manifest.updated.is_some() {
                return false;
            }
        }
        Err(_) => return false,
        Ok(bytes) => match &manifest.updated {
            Some(rec) => {
                if bytes != rec.pointer_bytes {
                    return false;
                }
                if rec.payload_len > 0 {
                    let Ok(text) = std::str::from_utf8(&bytes) else {
                        return false;
                    };
                    let Ok(ptr) = crate::partition::UpdatedPointer::parse_line(text) else {
                        return false;
                    };
                    if !payload_matches(
                        &ptr.patch_path(part_root),
                        rec.payload_len,
                        rec.payload_crc,
                    ) {
                        return false;
                    }
                }
            }
            None => {
                let Ok(text) = std::str::from_utf8(&bytes) else {
                    return false;
                };
                let Ok(ptr) = crate::partition::UpdatedPointer::parse_line(text) else {
                    return false;
                };
                if ptr.gen_name == expected_gen && ptr.layout == *layout {
                    return false;
                }
            }
        },
    }
    true
}

/// Overlay evidence without an applying manifest (sidecar case):
/// pointers are inert or self-consistent (payload matches the
/// length/CRC the pointer itself records).
#[cfg(unix)]
fn overlays_self_consistent(
    part_root: &Path,
    expected_gen: &str,
    layout: &crate::partition::LayoutDesc,
) -> bool {
    match std::fs::read(part_root.join(crate::partition::DELETED_POINTER_FILE)) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return false,
        Ok(bytes) => {
            let Ok(text) = std::str::from_utf8(&bytes) else {
                return false;
            };
            let Ok(ptr) = crate::partition::DeletedPointer::parse_line(text) else {
                return false;
            };
            if ptr.gen_name == expected_gen
                && ptr.layout == *layout
                && ptr.bitmap_len > 0
                && !payload_matches(&ptr.bitmap_path(part_root), ptr.bitmap_len, ptr.crc32c)
            {
                return false;
            }
        }
    }
    match std::fs::read(part_root.join(crate::partition::UPDATED_POINTER_FILE)) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(_) => return false,
        Ok(bytes) => {
            let Ok(text) = std::str::from_utf8(&bytes) else {
                return false;
            };
            let Ok(ptr) = crate::partition::UpdatedPointer::parse_line(text) else {
                return false;
            };
            if ptr.gen_name == expected_gen
                && ptr.layout == *layout
                && !payload_matches(&ptr.patch_path(part_root), ptr.file_len, ptr.crc32c)
            {
                return false;
            }
        }
    }
    true
}

/// Whether `part_root`'s on-disk evidence proves its current files
/// are exactly the last certified bytes (see module docs). Any
/// doubt -> unseeded.
#[cfg(unix)]
fn partition_evidence_ok(part_root: &Path, state: &crate::repl::ReplState) -> bool {
    let Some(table) = part_root
        .file_name()
        .and_then(|n| n.to_str())
        .map(str::to_string)
    else {
        return false;
    };
    let Some(date) = part_root
        .parent()
        .and_then(|p| p.file_name())
        .and_then(|n| n.to_str())
        .and_then(|t| crate::types::Date::parse(t).ok())
    else {
        return false;
    };
    let Ok(schema_bytes) = std::fs::read(part_root.join(".schema")) else {
        return false;
    };
    if schema_bytes.is_empty() {
        return false;
    }
    let Ok(schema_text) = std::str::from_utf8(&schema_bytes) else {
        return false;
    };
    let Ok(parsed) = crate::types::parse_schema_file_text(schema_text) else {
        return false;
    };
    let schema_crc = crate::repl::log::crc32c(&schema_bytes);
    let storage = crate::partition::resolve_storage_dir(part_root);
    if !storage.is_dir() {
        return false;
    }
    let generation: Option<String> = if storage != part_root {
        let Some(name) = storage
            .file_name()
            .and_then(|n| n.to_str())
            .map(str::to_string)
        else {
            return false;
        };
        if !crate::partition::is_generation_name(&name) {
            return false;
        }
        Some(name)
    } else {
        None
    };
    // Compressed generations: recorded lengths describe the encoded
    // container, not the raw files — never seed them.
    if crate::compression::generation_is_compressed(&storage) {
        return false;
    }
    let Ok(layout) = crate::partition::current_layout_desc(part_root) else {
        return false;
    };
    if !attrs_ok(part_root) {
        return false;
    }
    let expected_gen = generation
        .clone()
        .unwrap_or_else(|| crate::partition::LEGACY_GEN_NAME.to_string());
    let live = live_column_files(&storage, &parsed.columns);
    let manifest = crate::manifest::PartitionManifest::read_from(part_root)
        .ok()
        .flatten();
    if let Some(m) = &manifest {
        let identity_ok = match state.name_epoch(&table) {
            Some((seq, id)) => m.table_id == id && m.name_epoch_seq == seq,
            None => true,
        };
        let applies = m.table == table
            && m.date == date
            && m.generation == generation
            && m.schema_version == parsed.version
            && m.schema_crc == schema_crc
            && m.layout == layout
            && m.lineage.is_empty()
            && identity_ok
            && m.closed == part_root.join(".closed").exists();
        if applies
            && manifest_columns_match(m, &live)
            && overlays_match_manifest(part_root, m, &expected_gen, &layout)
        {
            return true;
        }
    } else {
        // No manifest at all: the first checkpoint publishes one.
        return false;
    }
    // Sidecar evidence (publish-owned live generation; the manifest
    // above exists but does not apply, e.g. superseded generation).
    sidecar_columns_match(&storage, &live)
        && overlays_self_consistent(part_root, &expected_gen, &layout)
}

#[cfg(unix)]
fn stamp_partition_files(part_root: &Path, stamps: &mut crate::repl::state::CheckpointStamps) {
    let mut stack = vec![part_root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(rd) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in rd.flatten() {
            let Ok(ty) = entry.file_type() else { continue };
            let path = entry.path();
            if ty.is_dir() {
                stack.push(path);
            } else if ty.is_file() {
                if let Some(s) = stamp_of(&path) {
                    stamps.insert(path, s);
                }
            }
        }
    }
}

impl crate::Engine {
    /// Whether recovery already skipped this partition as damaged
    /// at open (#468 registry): such a partition is never stamped
    /// (#495 round 3).
    #[cfg(unix)]
    fn boot_seed_recovery_damaged(&self, part: &std::path::Path) -> bool {
        match self.backend() {
            crate::sql::catalog::Backend::Disk { db } => db.damaged_error_for(part).is_some(),
            crate::sql::catalog::Backend::Mem { .. } => false,
        }
    }

    /// #495 round 2, hardened rounds 3–4: seed checkpoint stamps at
    /// open from durable per-partition evidence (see module docs;
    /// round 4 captures stamps before verifying, never after),
    /// but only for partitions whose recorded prefixes were
    /// verified by CRC in THIS process (`verify_partition_prefixes`)
    /// and that recovery did not skip as damaged. Length/identity
    /// evidence alone (round 2) stamped partitions damaged while
    /// down; the failure direction is now always "verify more /
    /// leave unseeded". Best-effort by construction: every failure
    /// mode leaves partitions unseeded, which is exactly today's
    /// behaviour; this never fails the open.
    #[cfg(unix)]
    pub(crate) fn seed_checkpoint_stamps_at_open(&self, state: &crate::repl::ReplState) {
        let Some(root) = self.root().map(std::path::Path::to_path_buf) else {
            return;
        };
        let mut roots = vec![root];
        roots.extend(state.sync_roots_list());
        let tier_reg = self.tier_registry();
        let mut stamps: crate::repl::state::CheckpointStamps = Default::default();
        let mut seeded: u64 = 0;
        let mut unseeded: u64 = 0;
        for r in &roots {
            let Ok(date_dirs) = std::fs::read_dir(r) else {
                continue;
            };
            for date_entry in date_dirs.flatten() {
                if !date_entry.path().is_dir() {
                    continue;
                }
                let Ok(table_dirs) = std::fs::read_dir(date_entry.path()) else {
                    continue;
                };
                for table_entry in table_dirs.flatten() {
                    let part = table_entry.path();
                    if !part.is_dir() || !part.join(".schema").is_file() {
                        continue;
                    }
                    if !partition_evidence_ok(&part, state) {
                        continue;
                    }
                    // Round 3 (#495 review NO-GO): never stamp a
                    // partition recovery skipped, and never stamp
                    // one whose recorded prefixes this process has
                    // not CRC-verified. Either failure leaves the
                    // partition dirty for the first checkpoint,
                    // whose Strict certify refuses over damaged
                    // certified bytes instead of the floor advancing
                    // over them.
                    //
                    // Round 4 (#495 review2 NO-GO): capture this
                    // partition's stamps BEFORE the verify pass and
                    // store exactly those stamps (never re-stat
                    // after verifying). A writer flipping a byte
                    // between the CRC read and stamping can then
                    // no longer have its post-flip metadata blessed:
                    // the flip either fails the CRC below (left
                    // unseeded) or mismatches the stored pre-flip
                    // stamp at the first checkpoint (dirty ->
                    // Strict certify refuses).
                    let mut part_stamps: crate::repl::state::CheckpointStamps = Default::default();
                    stamp_partition_files(&part, &mut part_stamps);
                    let verified = !self.boot_seed_recovery_damaged(&part)
                        && matches!(
                            crate::manifest_writer::verify_partition_prefixes(
                                &part,
                                tier_reg.as_ref(),
                                state.wal_dir().is_dir()
                            ),
                            Ok(true)
                        );
                    if verified {
                        stamps.extend(part_stamps);
                        seeded += 1;
                    } else {
                        unseeded += 1;
                    }
                }
            }
        }
        if seeded > 0 {
            crate::log_line!(
                "[repl] bootbound-495: seeded checkpoint stamps for {seeded} \
                 certified partitions ({} files) from durable evidence verified \
                 in-process; {unseeded} evidence-passing partition(s) left \
                 unseeded (recovery-damaged or prefix-CRC unverified); the \
                 first checkpoint will only re-certify partitions changed \
                 since their last certification",
                stamps.len()
            );
            state.store_checkpoint_stamps(stamps);
        }
    }

    /// Non-unix fallback: no seeding (the certify-all path already
    /// re-verifies the whole tree there).
    #[cfg(not(unix))]
    pub(crate) fn seed_checkpoint_stamps_at_open(&self, _state: &crate::repl::ReplState) {}
}

#[cfg(all(test, unix))]
mod tests_572 {
    use super::*;
    use crate::types::{ColumnDef, ColumnType};

    /// #573: `.checksums` entries are encoded file names (v12); the
    /// sidecar match must compare them against encoded stems, not
    /// logical column names, or every dotted column fails to match.
    #[test]
    fn sidecar_match_dotted_column_573() {
        let dir = tempfile::tempdir().unwrap();
        let storage = dir.path().join("gen-000001");
        std::fs::create_dir_all(&storage).unwrap();
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).unwrap(),
            ColumnDef::new("col.tid", ColumnType::Long).unwrap(),
        ];
        let enc = crate::types::column_file_name("col.tid");
        assert_eq!(enc.as_str(), "col%2Etid");
        std::fs::write(storage.join("ts"), vec![0u8; 8]).unwrap();
        std::fs::write(storage.join(&enc), vec![0u8; 8]).unwrap();
        let mut body = format!("{}\n", crate::partition::CHECKSUMS_HEADER);
        body.push_str(&format!("ts 8 00000000\n{enc} 8 00000000\n"));
        let trailer = crate::partition::crc32c_fast(body.as_bytes());
        body.push_str(&format!("#end {trailer:08x}\n"));
        std::fs::write(storage.join(crate::partition::CHECKSUMS_FILE), body).unwrap();
        let live = live_column_files(&storage, &schema);
        assert!(
            sidecar_columns_match(&storage, &live),
            "encoded .checksums entries must match the live encoded column files"
        );
    }
}
