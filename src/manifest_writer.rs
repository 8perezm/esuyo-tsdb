//! #397 Step 1b: the checkpoint writer for per-partition manifests.
//!
//! Implements `recovery-record-397.md` §5.1 (per-partition certification
//! replacing `write_all_partition_checksums` in the checkpoint paths)
//! and the writer-side rules of §4.2 that a checkpoint can honour
//! before Step 1c switches recovery over:
//!
//! * **Data before manifest** (rule 1): column files, overlay payloads
//!   and pointer files, `.schema`, `.attrs`, `.closed`, `.layout` and
//!   the hot `<data-root>/sym` dictionary are fsynced (files, then the
//!   storage and partition directories) before the `.manifest` temp
//!   file is written. The dictionary watermark (`sym_len`/`sym_crc`)
//!   is sampled once per checkpoint round by the caller from the HOT
//!   root only (§4.1/§5.1: a tier-root `sym` is never sampled, review
//!   note N1), at a complete-entry boundary of the dictionary file.
//! * **Verify before re-certify** (#388 discipline carried over): when
//!   a previous manifest (or, failing that, a previous `.checksums`
//!   sidecar) recorded a column file, the already-certified prefix
//!   must still CRC-match before the extension is certified. A
//!   mismatch, a shrunk file or a vanished recorded file refuses in
//!   strict mode and skips the partition in best-effort mode; the old
//!   manifest and sidecar stay untouched either way — a checkpoint
//!   never blesses bytes it cannot account for.
//! * **Capture / fsync / re-verify** (rule 5): candidate fields are
//!   captured under the per-partition writer guard
//!   (`writer_guard_entry`, the lock order the append and publish
//!   paths already use), column CRCs are computed off-lock from the
//!   captured lengths (single streaming pass: prefix verify plus the
//!   extension CRC — the §5.1 CRC-extension rule without a second
//!   read), files are fsynced off-lock, then the guard is re-acquired
//!   and every captured identity field (generation, schema bytes,
//!   layout, rows, per-file inode+length, overlay pointer bytes,
//!   `.closed`, `.attrs`) must still match, else this partition's
//!   certification aborts and keeps its old manifest. The manifest
//!   rename and the sidecar-cache publish happen inside that second
//!   guard hold, so no publish can flip the generation between the
//!   re-verification and the rename (rule 2's guard discipline for
//!   the checkpoint path; publish-time `CURRENT` rewrites are Step 2b).
//! * **Never rows beyond `lsn`; nothing during replay** (rule 6 and
//!   the leader's Step 1b note): capture and re-verification also
//!   hold the engine repl write lock (reentrant; lock order
//!   write → writer guard) and sample `(applied, blocked_before,
//!   pending-seal cap, replaying)` under it. The effective `lsn` is
//!   `min(applied, pending cap)` sampled there (the caller's lsn is a hint),, so
//!   the captured rows are exactly the records reflected at that
//!   `lsn` (apply holds the write lock across append + applied
//!   advance; a capture racing either sees neither or both). If a
//!   transaction is open at capture (`blocked_before > 0`) the round
//!   certifies nothing — the next checkpoint after it settles
//!   certifies in full. If the sample's pending-seal cap drops below
//!   the effective `lsn` by re-verification, or replay began, the
//!   partition aborts. While a `replay_wal` loop is in progress no
//!   manifest advances at all; the single end-of-replay checkpoint
//!   (after the loop, replay-written bytes only) certifies.
//! * **Generation/schema/layout change aborts** (the #413 guard): a
//!   checkpoint certifies append-only progress of the generation the
//!   previous manifest names. If the live generation, schema or
//!   layout changed since then, the partition is skipped — the
//!   publish that flipped it owns its certification (Step 2b), and a
//!   checkpoint between a publish and its WAL proof can never bless
//!   the new generation (or refresh its `.checksums` sidecar) past
//!   the fence. The new incarnation case (table identity changed) is
//!   the exception: the stale manifest is ignored and the live
//!   partition certifies from scratch.
//! * **Uncertain publish** (rule 8): a directory-fsync failure after
//!   the manifest rename surfaces as [`Error::UncertainPublish`]; the
//!   writer re-reads the target and, if the candidate bytes are not
//!   in place, retries the publish idempotently instead of assuming
//!   the old manifest stands.
//!
//! The `.checksums` sidecar is still maintained from the same CRC
//! pass (plan §3: caches stay maintained during Stage 1–2; recovery
//! keeps reading it until Step 1c/2a switch over, and deleting its
//! writers is Stage 3). A partition whose manifest certification is
//! skipped never gets its sidecar refreshed either.
//!
//! Nothing here is read by recovery yet: Step 1c (boot cut +
//! piece-skip) and Step 2a (heal replacement) consume these records.

use std::collections::BTreeMap;
use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};

use crate::error::{Error, Result};
use crate::manifest::{
    ManifestColumn, ManifestColumnKind, ManifestOverlay, ManifestState, PartitionManifest,
};
use crate::partition::{
    checksums_staging_path, crc32c_fast, crc32c_full_and_prefix, crc32c_of_prefix,
    current_layout_desc, is_generation_name, live_partition_rows, parse_checksums,
    resolve_storage_dir, storage_dir_identity, storage_superseded, sync_dir, writer_guard_entry,
    LayoutDesc, StorageDirIdentity, CHECKSUMS_FILE, CHECKSUMS_HEADER, DELETED_POINTER_FILE,
    LEGACY_GEN_NAME, UPDATED_POINTER_FILE,
};
use crate::types::{ColumnDef, DISK_FORMAT_VERSION};

/// Strict (synchronous checkpoint: corruption refuses the whole
/// checkpoint, as the sidecar writer did) or best-effort (detached
/// periodic checkpoint / retention sync: the partition is skipped
/// this round and the WAL still owns everything above its manifest).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CertifyMode {
    Strict,
    BestEffort,
}

/// Hot-root symbol dictionary watermark sampled once per checkpoint
/// round (§5.1 step 2): `len` is a complete-entry boundary of
/// `<hot-root>/sym` and `crc` is CRC-32C over that prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct SymWatermark {
    pub len: u64,
    pub crc: u32,
}

/// Sample the hot-root dictionary watermark: the complete-entry
/// prefix of `<hot_root>/sym` (a torn dictionary tail is excluded,
/// never certified). A missing dictionary is the empty watermark.
pub(crate) fn sample_sym_watermark(hot_root: &Path) -> Result<SymWatermark> {
    let path = hot_root.join("sym");
    let bytes = match fs::read(&path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            return Ok(SymWatermark { len: 0, crc: 0 });
        }
        Err(e) => return Err(Error::Io(e)),
    };
    let parsed = crate::symbol::parse_sym_bytes(&bytes)?;
    let complete = parsed.complete_len.min(bytes.len());
    Ok(SymWatermark {
        len: complete as u64,
        crc: if complete == 0 {
            0
        } else {
            crate::repl::log::crc32c(&bytes[..complete])
        },
    })
}

/// Consistent `(applied, blocked_before, pending-seal cap,
/// replaying, term)` sample taken under the repl write lock (see
/// the module docs). The certification ceiling is taken from THIS
/// sample — taken in the same lock hold as the row capture — never
/// from a caller candidate sampled before the lock (#431).
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct LockSample {
    pub applied: u64,
    pub blocked_before: u64,
    pub pending_cap: Option<u64>,
    pub replaying: bool,
    pub term: u64,
}

/// Build a [`LockSample`] from a replication state (called only
/// under the repl write lock by the writer).
pub(crate) fn lock_sample_of(state: &crate::repl::ReplState) -> LockSample {
    LockSample {
        applied: state.applied_seq_now(),
        blocked_before: state.blocked_before_seq(),
        pending_cap: state.pending_seal_cap(),
        replaying: state.replay_in_progress(),
        term: state.term(),
    }
}

/// One partition certification request. `lsn`/`has_pending_seal` are
/// computed by the caller (the engine samples `durable(g)` and the
/// pending-seal clamp as the round candidate, §5.1 step 2 / rule 5)
/// and drive `certify_all`'s dirty-skip only. The EFFECTIVE lsn is
/// taken from the lock sample at capture (`sample1`), in the same
/// write-lock hold as the row capture (#431): capping at the
/// pre-lock candidate certified rows from records beyond the
/// recorded lsn when an append landed between candidate sampling
/// and capture. Without a write lock (and its sample) no
/// certification is possible — the rows-at-`lsn` proof needs the
/// lock — so such requests skip.
pub(crate) struct CertifyRequest<'a> {
    /// Data root holding the hot `sym` dictionary and `.repl_state`.
    pub hot_root: &'a Path,
    /// `<root>/<date>/<table>` (hot-local or tier-resident).
    pub part_root: &'a Path,
    /// Candidate manifest `lsn` (already capped by the caller).
    /// Round hint only (#431): the effective lsn is taken from the
    /// lock sample at capture; retained so callers thread one
    /// candidate through `certify_all`'s dirty-skip and the request.
    #[allow(dead_code)]
    pub lsn: u64,
    /// Term of the record at `lsn` (Raft term, or the node term).
    #[allow(dead_code)]
    pub lsn_term: u64,
    /// Catalog table id for the partition's table name (`0` = derive
    /// from `.schema` `#table`, else the stable name hash).
    pub table_id: u64,
    /// `name_epoch` seq for the table name (0 when none is known).
    pub name_epoch_seq: u64,
    /// A seal/vacuum/close publish is registered but not yet landed.
    pub has_pending_seal: bool,
    /// Round dictionary watermark (see [`sample_sym_watermark`]).
    pub sym: SymWatermark,
    pub mode: CertifyMode,
    /// Engine repl write lock (reentrant): held (with the writer
    /// guard, innermost last) at capture and re-verification.
    pub write_lock: Option<&'a parking_lot::ReentrantMutex<()>>,
    /// Whether the engine's REAL replicated WAL exists (hot root /
    /// `ReplState::wal_dir().is_dir()`, supplied by the caller —
    /// never guessed from `part_root`, whose tier root carries no
    /// WAL). A missing overlay payload under a byte-identical live
    /// pointer defers certification to WAL replay repair (#509)
    /// only when this is true; tier-resident partitions defer
    /// against the hot-root WAL exactly like hot ones.
    pub wal_present: bool,
    /// Tier registry (#446): when present, certification pins the
    /// captured `(date, tier)` location for its whole duration so a
    /// concurrent tier MOVE cannot switch and delete the captured
    /// copy between capture and the off-lock payload/column reads
    /// (the move still switches; only the source deletion waits).
    pub tier_registry: Option<std::sync::Arc<crate::tiering::TierRegistry>>,
    /// Lock-consistent state sample (called only under `write_lock`).
    pub sample: &'a dyn Fn() -> LockSample,
}

/// Outcome of one partition certification attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CertifyOutcome {
    /// Manifest (and sidecar cache) published this round.
    Written {
        manifest_path: PathBuf,
        sidecar_path: Option<PathBuf>,
        /// The rename landed but its directory fsync failed; the
        /// candidate bytes were re-read in place (rule 8).
        uncertain: bool,
    },
    /// The candidate bytes equal the manifest already on disk; the
    /// sidecar cache was verified (and rewritten only if it drifted).
    Unchanged {
        manifest_path: PathBuf,
        sidecar_path: Option<PathBuf>,
    },
    /// Nothing was published; the old manifest (if any) stands. The
    /// reason is recorded for tests/diagnostics.
    Skipped(String),
}

impl CertifyOutcome {
    /// The `.checksums` sidecar path to stamp/sync after a successful
    /// certification, when one is present.
    pub(crate) fn sidecar_path(&self) -> Option<&Path> {
        match self {
            CertifyOutcome::Written { sidecar_path, .. } => sidecar_path.as_deref(),
            CertifyOutcome::Unchanged { sidecar_path, .. } => sidecar_path.as_deref(),
            CertifyOutcome::Skipped(_) => None,
        }
    }
}

/// File identity for capture/re-verify:
/// `(dev, ino, len, birth_s, birth_ns, mtime_s, mtime_ns)`.
/// `(dev, ino, len)` alone is fooled by inode reuse (#562): a
/// column file deleted and recreated under the same name gets
/// the same `(dev, ino)` back on ext4 and, with the same length,
/// compared equal to the capture — certifying the old
/// generation's CRCs over the new bytes. Birth time (per inode
/// object, immutable) separates the reused number; mtime catches
/// an in-place same-length rewrite. Neither moves on a plain
/// read, so verification of an unchanged file still compares
/// equal. Dev/ino/birth/mtime are 0 on non-unix (length-only).
type FileIdentity = (u64, u64, u64, i64, u32, i64, u32);

fn file_identity(path: &Path) -> Option<FileIdentity> {
    let meta = fs::metadata(path).ok()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let (birth_s, birth_ns) = crate::partition::path_birth_time(path);
        Some((
            meta.dev(),
            meta.ino(),
            meta.len(),
            birth_s,
            birth_ns,
            meta.mtime(),
            meta.mtime_nsec() as u32,
        ))
    }
    #[cfg(not(unix))]
    {
        let _ = &meta;
        Some((0, 0, meta.len(), 0, 0, 0, 0))
    }
}

struct CapturedColumn {
    col: ManifestColumn,
    file: PathBuf,
    /// Live-generation file name (for the sidecar cache; `.cz`
    /// containers are excluded there, mirroring the old writer).
    sidecar_name: Option<crate::types::FileStem>,
    identity: Option<FileIdentity>,
}

struct CapturedOverlay {
    overlay: ManifestOverlay,
    payload_path: Option<PathBuf>,
    pointer_path: PathBuf,
}

struct Captured {
    table: String,
    date: crate::types::Date,
    schema_bytes: Vec<u8>,
    schema_crc: u32,
    schema_version: u64,
    schema_table_id: Option<u64>,
    generation: Option<String>,
    storage: PathBuf,
    /// [`StorageDirIdentity`] of `storage` at capture time
    /// (round-2 Finding C hardening, #562): a generation
    /// directory removed and recreated under the same name with
    /// byte-identical contents must not compare equal to the
    /// capture that read the old directory — birth time separates
    /// a directory that reused the same inode number.
    storage_identity: Option<StorageDirIdentity>,
    layout: LayoutDesc,
    rows: u64,
    columns: Vec<CapturedColumn>,
    deleted: Option<CapturedOverlay>,
    updated: Option<CapturedOverlay>,
    closed: bool,
    sorted_attrs: BTreeMap<String, bool>,
    grouped_attrs: BTreeMap<String, bool>,
    cluster_col: Option<String>,
    attrs_bytes: Option<Vec<u8>>,
    attrs_torn: bool,
}

/// Identity fields the re-verification compares (schema, generation,
/// storage [`StorageDirIdentity`], layout, rows, closed flag, attrs
/// bytes) — everything the candidate depends on; CRCs are computed
/// off-lock last.
type IdentityKey = (
    Vec<u8>,
    Option<String>,
    Option<StorageDirIdentity>,
    LayoutDesc,
    u64,
    bool,
    Option<Vec<u8>>,
);

/// Per-column identity compared by the re-verification.
type ColumnKey = (
    crate::types::FileStem,
    ManifestColumnKind,
    Option<FileIdentity>,
);

impl Captured {
    fn identity_key(&self) -> IdentityKey {
        (
            self.schema_bytes.clone(),
            self.generation.clone(),
            self.storage_identity,
            self.layout,
            self.rows,
            self.closed,
            self.attrs_bytes.clone(),
        )
    }

    fn column_keys(&self) -> Vec<ColumnKey> {
        self.columns
            .iter()
            .map(|c| (c.col.name.clone(), c.col.kind, c.identity))
            .collect()
    }

    fn overlay_keys(&self) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
        (
            self.deleted
                .as_ref()
                .map(|o| o.overlay.pointer_bytes.clone()),
            self.updated
                .as_ref()
                .map(|o| o.overlay.pointer_bytes.clone()),
        )
    }
}

/// Capture the cheap identity fields of one partition. Caller holds
/// the writer guard. `Ok(None)` = nothing certifiable here (no
/// readable `.schema` or no storage dir — the vanished-partition
/// tolerance the old scoped writer had).
fn capture(part_root: &Path) -> Result<Option<Captured>> {
    let table = match part_root.file_name().and_then(|n| n.to_str()) {
        Some(t) => t.to_string(),
        None => return Ok(None),
    };
    let date_text = part_root
        .parent()
        .and_then(|p| p.file_name())
        .and_then(|n| n.to_str())
        .unwrap_or_default()
        .to_string();
    let date = match crate::types::Date::parse(&date_text) {
        Ok(d) => d,
        Err(_) => return Ok(None),
    };
    let schema_path = part_root.join(".schema");
    let schema_bytes = match fs::read(&schema_path) {
        Ok(b) => b,
        Err(_) => return Ok(None),
    };
    if schema_bytes.is_empty() {
        return Ok(None);
    }
    let schema_text = match std::str::from_utf8(&schema_bytes) {
        Ok(t) => t,
        Err(_) => return Ok(None),
    };
    let parsed = match crate::types::parse_schema_file_text(schema_text) {
        Ok(p) => p,
        Err(_) => return Ok(None),
    };
    let schema: &[ColumnDef] = &parsed.columns;
    let storage = resolve_storage_dir(part_root);
    if !storage.is_dir() {
        return Ok(None);
    }
    let storage_identity = storage_dir_identity(&storage);
    let generation = if storage != part_root {
        let name = storage
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default()
            .to_string();
        if is_generation_name(&name) {
            Some(name)
        } else {
            return Ok(None);
        }
    } else {
        None
    };
    let layout = current_layout_desc(part_root)?;
    let rows = live_partition_rows(part_root, schema) as u64;
    let compressed = layout.codec_crc != 0;
    let mut columns = Vec::new();
    for def in schema {
        let stem = crate::types::column_file_name(&def.name);
        if def.is_var_blob_storage() {
            let off_path = storage.join(&stem);
            columns.push(CapturedColumn {
                identity: file_identity(&off_path),
                col: ManifestColumn {
                    name: stem.clone(),
                    kind: ManifestColumnKind::VarOffset,
                    len: fs::metadata(&off_path).map(|m| m.len()).unwrap_or(0),
                    crc: 0,
                },
                file: off_path,
                sidecar_name: Some(stem.clone()),
            });
            let blob_name = crate::types::var_blob_file_name(&stem);
            let blob_path = storage.join(&blob_name);
            columns.push(CapturedColumn {
                identity: file_identity(&blob_path),
                col: ManifestColumn {
                    name: crate::types::FileStem::from_encoded(&blob_name),
                    kind: ManifestColumnKind::VarBlob,
                    len: fs::metadata(&blob_path).map(|m| m.len()).unwrap_or(0),
                    crc: 0,
                },
                file: blob_path,
                sidecar_name: Some(crate::types::FileStem::from_encoded(&blob_name)),
            });
        } else {
            let cz_name = crate::compress::cz_file_name(&stem);
            let cz_path = storage.join(&cz_name);
            let (file, col_name, sidecar_name) = if compressed && cz_path.is_file() {
                (
                    cz_path,
                    crate::types::FileStem::from_encoded(&cz_name),
                    None,
                )
            } else {
                (storage.join(&stem), stem.clone(), Some(stem.clone()))
            };
            columns.push(CapturedColumn {
                identity: file_identity(&file),
                col: ManifestColumn {
                    name: col_name,
                    kind: ManifestColumnKind::Fixed,
                    len: fs::metadata(&file).map(|m| m.len()).unwrap_or(0),
                    crc: 0,
                },
                file,
                sidecar_name,
            });
        }
    }
    let expected_gen = generation
        .clone()
        .unwrap_or_else(|| LEGACY_GEN_NAME.to_string());
    let deleted = capture_deleted(part_root, &expected_gen, &layout)?;
    let updated = capture_updated(part_root, &expected_gen, &layout)?;
    // `.attrs`: a present-but-torn file skips certification this round
    // (the old manifest stands); absent certifies the canonical empty
    // rendering. A well-formed file must re-render byte-identically
    // from its parsed flags (the manifest embeds the flags, so this
    // is the recovery-rebuild equality of §5.2 step 3).
    let attrs_path = part_root.join(".attrs");
    let (attrs_bytes, sorted_attrs, grouped_attrs, cluster_col, attrs_torn) =
        match fs::read(&attrs_path) {
            Ok(bytes) => {
                let well_formed = crate::attributes::read_attrs(part_root).is_some();
                if well_formed {
                    let sorted = crate::attributes::read_attrs(part_root).unwrap_or_default();
                    let grouped = crate::attributes::read_grouped(part_root).unwrap_or_default();
                    let cluster = crate::attributes::read_cluster(part_root);
                    let rendered =
                        crate::attributes::format_attrs_full(&sorted, &grouped, cluster.as_deref());
                    if rendered.as_bytes() != bytes.as_slice() {
                        (Some(bytes), sorted, grouped, cluster, true)
                    } else {
                        (Some(bytes), sorted, grouped, cluster, false)
                    }
                } else {
                    (Some(bytes), BTreeMap::new(), BTreeMap::new(), None, true)
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                (None, BTreeMap::new(), BTreeMap::new(), None, false)
            }
            Err(e) => return Err(Error::Io(e)),
        };
    Ok(Some(Captured {
        table,
        date,
        schema_crc: crate::repl::log::crc32c(&schema_bytes),
        schema_bytes,
        schema_version: parsed.version,
        schema_table_id: parsed.table_id,
        generation,
        storage,
        storage_identity,
        layout,
        rows,
        columns,
        deleted,
        updated,
        closed: part_root.join(".closed").exists(),
        sorted_attrs,
        grouped_attrs,
        cluster_col,
        attrs_bytes,
        attrs_torn,
    }))
}

fn capture_deleted(
    part_root: &Path,
    expected_gen: &str,
    layout: &LayoutDesc,
) -> Result<Option<CapturedOverlay>> {
    let pointer_path = part_root.join(DELETED_POINTER_FILE);
    let bytes = match fs::read(&pointer_path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(Error::Io(e)),
    };
    let text = std::str::from_utf8(&bytes).map_err(|_| {
        Error::CorruptColumnFile("manifest writer: .deleted pointer is not UTF-8".to_string())
    })?;
    let ptr = crate::partition::DeletedPointer::parse_line(text)?;
    if ptr.gen_name != expected_gen || ptr.layout != *layout {
        // Inert (superseded generation/layout): the manifest records
        // no overlay; recovery sweeps the pointer at the Soak cut.
        return Ok(None);
    }
    let payload_path = if ptr.bitmap_len > 0 {
        Some(ptr.bitmap_path(part_root))
    } else {
        None
    };
    Ok(Some(CapturedOverlay {
        overlay: ManifestOverlay {
            txid: ptr.txid,
            gen_name: ptr.gen_name.clone(),
            snapshot_end: ptr.snapshot_end,
            pointer_bytes: bytes,
            payload_len: ptr.bitmap_len,
            payload_crc: ptr.crc32c,
        },
        payload_path,
        pointer_path,
    }))
}

fn capture_updated(
    part_root: &Path,
    expected_gen: &str,
    layout: &LayoutDesc,
) -> Result<Option<CapturedOverlay>> {
    let pointer_path = part_root.join(UPDATED_POINTER_FILE);
    let bytes = match fs::read(&pointer_path) {
        Ok(b) => b,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(Error::Io(e)),
    };
    let text = std::str::from_utf8(&bytes).map_err(|_| {
        Error::CorruptColumnFile("manifest writer: .updated pointer is not UTF-8".to_string())
    })?;
    let ptr = crate::partition::UpdatedPointer::parse_line(text)?;
    if ptr.gen_name != expected_gen || ptr.layout != *layout {
        return Ok(None);
    }
    Ok(Some(CapturedOverlay {
        overlay: ManifestOverlay {
            txid: ptr.txid,
            gen_name: ptr.gen_name.clone(),
            snapshot_end: ptr.snapshot_end,
            pointer_bytes: bytes,
            payload_len: ptr.file_len,
            payload_crc: ptr.crc32c,
        },
        payload_path: Some(ptr.patch_path(part_root)),
        pointer_path,
    }))
}

fn sync_file(path: &Path) -> Result<()> {
    match fs::OpenOptions::new().read(true).open(path) {
        Ok(f) => {
            f.sync_all().map_err(Error::Io)?;
            crate::note_checkpoint_fsync_at(1, 2);
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(Error::Io(e)),
    }
}

/// Test pause inside [`ensure_sidecar`], fired after the staging
/// file is written and before the rename, scoped to one storage
/// path (mirrors the integrity writer's `set_checksums_pause_hook`).
/// Lets a test remove/recreate the storage directory (a generation
/// publish superseding it, then its deferred GC unlinking the old
/// generation) in exactly the window where the rename would
/// otherwise fail with ENOENT (#487).
#[cfg(any(test, feature = "fault-inject"))]
type SidecarPauseHook = (PathBuf, Box<dyn FnOnce() + Send>);

#[cfg(any(test, feature = "fault-inject"))]
// One entry per armed storage: tests run in parallel, a single slot let one
// test's arm overwrite another's (#487).
static SIDECAR_PAUSE_HOOK: std::sync::Mutex<Vec<SidecarPauseHook>> =
    std::sync::Mutex::new(Vec::new());

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API: armed by tests
pub(crate) fn set_sidecar_pause_hook(path: PathBuf, hook: Box<dyn FnOnce() + Send>) {
    crate::lock(&SIDECAR_PAUSE_HOOK).push((path, hook));
}

#[cfg(any(test, feature = "fault-inject"))]
fn run_sidecar_pause_hook(storage: &Path) {
    let hook = {
        let mut slot = crate::lock(&SIDECAR_PAUSE_HOOK);
        slot.iter()
            .position(|(p, _)| p.as_path() == storage)
            .map(|i| slot.swap_remove(i).1)
    };
    if let Some(hook) = hook {
        hook();
    }
}

/// Publish `<storage>/.checksums` from already-computed entries
/// (temp + fsync + rename + dir fsync, the old sidecar discipline).
/// Returns the sidecar path (`None` when the storage generation was
/// superseded mid-write — the publisher owns the new generation's
/// sidecar). A no-change sidecar is left untouched.
fn ensure_sidecar(
    storage: &Path,
    entries: &[(crate::types::FileStem, u64, u32)],
) -> Result<Option<PathBuf>> {
    let mut content = String::from(CHECKSUMS_HEADER);
    content.push('\n');
    for (name, len, crc) in entries {
        content.push_str(&format!("{name} {len} {crc:08x}\n"));
    }
    let trailer = crc32c_fast(content.as_bytes());
    content.push_str(&format!("#end {trailer:08x}\n"));
    let target = storage.join(CHECKSUMS_FILE);
    if let Ok(existing) = fs::read(&target) {
        if existing == content.as_bytes() {
            return Ok(Some(target));
        }
    }
    // #487: the same superseded-generation discipline as the
    // integrity writer (`write_partition_checksums_inner`). The
    // certify "unchanged" path reaches this refresh off the writer
    // guard (its capture is unlocked), so a generation publish can
    // flip CURRENT and its deferred GC can unlink this whole
    // `gen-*` directory between the staging create and the rename:
    // both then fail ENOENT on the staging path, and strict
    // certification propagated that error out of apply/replay.
    // A superseded storage is not an error — the publisher owns
    // the new generation's sidecar (written at its flip) — so
    // every staging failure below first asks whether the directory
    // is still the one this refresh started on (storage identity) and
    // skips (`Ok(None)`) when it is not. The staging name comes
    // from the shared `checksums_staging_path` counter, so the
    // sibling integrity writer can no longer hand the same temp
    // name to a concurrent publish either.
    let dir_identity = storage_dir_identity(storage);
    let tmp = checksums_staging_path(storage);
    let write_tmp = || -> Result<()> {
        let mut f = fs::File::create(&tmp).map_err(|e| crate::error::io_path(e, &tmp))?;
        f.write_all(content.as_bytes())
            .map_err(|e| crate::error::io_path(e, &tmp))?;
        f.sync_all().map_err(|e| crate::error::io_path(e, &tmp))?;
        Ok(())
    };
    if let Err(e) = write_tmp() {
        let _ = fs::remove_file(&tmp);
        if storage_superseded(storage, dir_identity) {
            return Ok(None);
        }
        return Err(e);
    }
    #[cfg(any(test, feature = "fault-inject"))]
    run_sidecar_pause_hook(storage);
    if storage_superseded(storage, dir_identity) {
        let _ = fs::remove_file(&tmp);
        return Ok(None);
    }
    if let Err(e) = fs::rename(&tmp, &target) {
        // Only a superseded generation may skip: the discriminator
        // is the storage directory's identity (incl. birth time, #562), sampled
        // BEFORE the staging file is removed. Never gate on
        // `!tmp.exists()` after `remove_file(&tmp)` — that is always
        // true and would swallow every real rename IO error
        // (EISDIR/EACCES/ENOSPC/…) on a live generation as
        // "superseded", silently losing the sidecar (#487 round 2,
        // review Finding A). A live directory's rename error
        // propagates so the strict checkpoint fails loud and
        // retries next round instead of certifying a stale cache.
        let superseded = storage_superseded(storage, dir_identity);
        let _ = fs::remove_file(&tmp);
        if superseded {
            return Ok(None);
        }
        return Err(crate::error::io_path(e, &target));
    }
    if let Err(e) = sync_dir(storage) {
        // Renamed but not journaled: re-read; if our bytes are in
        // place the publish landed (rule 8 for the cache as well).
        match fs::read(&target) {
            Ok(bytes) if bytes == content.as_bytes() => return Ok(Some(target)),
            _ if storage_superseded(storage, dir_identity) => return Ok(None),
            _ => return Err(e),
        }
    }
    Ok(Some(target))
}

/// Test pause inside [`certify_partition`], fired after capture and
/// the column CRC pass, immediately before the overlay-payload reads,
/// scoped to one partition root. Lets a test move/delete the captured
/// copy in exactly the window #446 describes (a tier move switches
/// and deletes the source while certification holds only captured
/// paths, not the copy itself).
#[cfg(any(test, feature = "fault-inject"))]
type CertifyPauseHook = (PathBuf, Box<dyn FnOnce() + Send>);

#[cfg(any(test, feature = "fault-inject"))]
static CERTIFY_PAUSE_HOOK: std::sync::Mutex<Option<CertifyPauseHook>> = std::sync::Mutex::new(None);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API: armed by tests
pub(crate) fn set_certify_pause_hook(path: PathBuf, hook: Box<dyn FnOnce() + Send>) {
    *crate::lock(&CERTIFY_PAUSE_HOOK) = Some((path, hook));
}

#[cfg(any(test, feature = "fault-inject"))]
fn run_certify_pause_hook(part_root: &Path) {
    let hook = {
        let mut slot = crate::lock(&CERTIFY_PAUSE_HOOK);
        match slot.as_ref() {
            Some((p, _)) if p.as_path() == part_root => slot.take().map(|(_, h)| h),
            _ => None,
        }
    };
    if let Some(hook) = hook {
        hook();
    }
}

/// Write the candidate manifest with the rule-8 uncertain-publish
/// discipline: on [`Error::UncertainPublish`] (rename landed, dir
/// fsync failed) re-read the target; retry idempotently when the
/// candidate bytes are not in place. Returns `uncertain = true`
/// when the first attempt landed uncertainly.
fn write_manifest_idempotent(part_root: &Path, candidate: &PartitionManifest) -> Result<bool> {
    match candidate.write_atomic(part_root) {
        Ok(()) => Ok(false),
        Err(Error::UncertainPublish(_)) => match PartitionManifest::read_from(part_root) {
            Ok(Some(current)) if &current == candidate => Ok(true),
            _ => {
                candidate.write_atomic(part_root)?;
                Ok(true)
            }
        },
        Err(e) => Err(e),
    }
}

/// Certify one partition (see the module docs for the protocol).
/// Never panics on bad on-disk state: corruption is an `Err` in
/// strict mode and a [`CertifyOutcome::Skipped`] in best-effort mode.
pub(crate) fn certify_partition(req: &CertifyRequest<'_>) -> Result<CertifyOutcome> {
    let strict = req.mode == CertifyMode::Strict;
    let fail = |msg: String| -> Result<CertifyOutcome> {
        if strict {
            Err(Error::CorruptColumnFile(msg))
        } else {
            Ok(CertifyOutcome::Skipped(msg))
        }
    };
    let entry = writer_guard_entry(req.part_root);
    let Some(write_lock) = req.write_lock else {
        return Ok(CertifyOutcome::Skipped(
            "no repl write-lock sample available (rows-at-lsn unprovable)".to_string(),
        ));
    };
    // #446: pin the captured tier location before capture and hold
    // it to the end of certification. Capture and the phase-2 reads
    // address the copy by path; without the pin a MOVE finalizing in
    // that window switches the live location and deletes this copy,
    // so the payload read fails ENOENT and strict certification
    // refuses the whole checkpoint (raft failed-stop). With the pin
    // the source deletion defers until certification drops it; the
    // next round certifies the live copy at its new location.
    let _tier_pin = req.tier_registry.as_ref().and_then(|reg| {
        let date_dir = req.part_root.parent()?;
        let date = crate::types::Date::parse(date_dir.file_name()?.to_str()?).ok()?;
        reg.pin_for_root(date, date_dir.parent()?)
    });

    // ---- Phase 1 (under write lock + writer guard): sample, capture.
    // The write lock makes applied/blocked/pending/replay consistent
    // with the captured rows (apply holds it across append +
    // applied-advance). The effective lsn is taken from THIS sample
    // (#431): the caller's pre-lock candidate (`req.lsn`) may lag
    // records whose rows the capture below already sees, and
    // certifying those rows at the stale candidate recorded rows
    // beyond the manifest lsn. `req.lsn` remains only the dirty-skip
    // hint for `certify_all`.
    let _write_guard = write_lock.lock();
    let sample1 = (req.sample)();
    if sample1.replaying {
        return Ok(CertifyOutcome::Skipped(
            "replay in progress: no certification during replay (rule 6)".to_string(),
        ));
    }
    if sample1.blocked_before > 0 {
        return Ok(CertifyOutcome::Skipped(format!(
            "open transaction (blocked_before={}): deferring certification",
            sample1.blocked_before
        )));
    }
    let eff_lsn = sample1.applied.min(sample1.pending_cap.unwrap_or(u64::MAX));
    let (mut cap, prev_manifest, sidecar_recorded) = {
        let _guard = entry.mutex.lock();
        let cap = match capture(req.part_root) {
            Ok(Some(c)) => c,
            Ok(None) => {
                return Ok(CertifyOutcome::Skipped(
                    "no readable .schema/storage (vanished partition)".to_string(),
                ));
            }
            Err(e) => {
                return if strict {
                    Err(e)
                } else {
                    Ok(CertifyOutcome::Skipped(format!("capture failed: {e}")))
                };
            }
        };
        let prev = match PartitionManifest::read_from(req.part_root) {
            Ok(p) => p,
            Err(e) => {
                return if strict {
                    Err(e)
                } else {
                    Ok(CertifyOutcome::Skipped(format!(
                        "existing manifest unreadable: {e}"
                    )))
                };
            }
        };
        let sidecar: std::collections::HashMap<crate::types::FileStem, (u64, u32)> = match fs::read(
            cap.storage.join(CHECKSUMS_FILE),
        ) {
            Ok(bytes) => match parse_checksums(&bytes) {
                Ok(entries) => entries
                    .into_iter()
                    .map(|(n, len, crc)| (n, (len, crc)))
                    .collect(),
                Err(detail) => {
                    return if strict {
                        Err(Error::CorruptColumnFile(format!(
                                "{}: checksum sidecar corrupt: {detail} — refusing to re-certify partition bytes over a corrupt sidecar (#388)",
                                cap.storage.display()
                            )))
                    } else {
                        Ok(CertifyOutcome::Skipped(format!(
                            "corrupt sidecar: {detail}"
                        )))
                    };
                }
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Default::default(),
            Err(e) => return Err(Error::Io(e)),
        };
        (cap, prev, sidecar)
    };
    drop(_write_guard);

    // Table identity (final): request id wins, then `.schema`
    // `#table`, then the stable name hash (the backfill convention).
    let table_id = if req.table_id != 0 {
        req.table_id
    } else if let Some(id) = cap.schema_table_id {
        id
    } else {
        crate::types::stable_table_id(&cap.table)
    };
    if req.table_id != 0 {
        if let Some(schema_id) = cap.schema_table_id {
            if schema_id != req.table_id {
                return Ok(CertifyOutcome::Skipped(format!(
                    "identity mismatch: .schema #table {schema_id} != catalog table_id {}",
                    req.table_id
                )));
            }
        }
    }
    let lineage = String::new();
    let same_incarnation = prev_manifest.as_ref().is_some_and(|p| {
        p.table_id == table_id
            && p.name_epoch_seq == req.name_epoch_seq
            && p.lineage == lineage
            && p.table == cap.table
    });
    let prev = if same_incarnation {
        prev_manifest.as_ref()
    } else {
        None
    };
    if cap.attrs_torn {
        return Ok(CertifyOutcome::Skipped(
            ".attrs present but torn/non-canonical".to_string(),
        ));
    }
    if let Some(prev) = prev {
        if eff_lsn < prev.lsn {
            return Ok(CertifyOutcome::Skipped(format!(
                "candidate lsn {} below existing manifest lsn {}",
                eff_lsn, prev.lsn
            )));
        }
        if prev.generation != cap.generation
            || prev.schema_version != cap.schema_version
            || prev.schema_crc != cap.schema_crc
            || prev.layout != cap.layout
        {
            return Ok(CertifyOutcome::Skipped(
                "generation/schema/layout changed since last manifest (publish owns certification, Step 2b)"
                    .to_string(),
            ));
        }
    } else if req.has_pending_seal && (cap.layout.body_rows > 0 || cap.layout.codec_crc != 0) {
        return Ok(CertifyOutcome::Skipped(
            "sealed/compressed generation with a seal publish still pending".to_string(),
        ));
    }

    // ---- Phase 2 (off-lock): per-column CRCs with prefix verify.
    let prev_cols: std::collections::HashMap<crate::types::FileStem, (u64, u32)> = prev
        .map(|p| {
            p.columns
                .iter()
                .map(|c| (c.name.clone(), (c.len, c.crc)))
                .collect()
        })
        .unwrap_or_default();
    let mut manifest_columns: Vec<ManifestColumn> = Vec::new();
    let mut sidecar_entries: Vec<(crate::types::FileStem, u64, u32)> = Vec::new();
    for col in cap.columns.iter_mut() {
        let name = col.col.name.clone();
        let recorded_manifest = prev_cols.get(&name).copied();
        let recorded_sidecar = sidecar_recorded.get(&name).copied();
        let Some(identity) = col.identity else {
            // File absent at capture.
            if recorded_manifest.is_some() || recorded_sidecar.is_some() {
                return fail(format!(
                    "{}: column file recorded in manifest/sidecar is missing — refusing to re-certify its absence (#388)",
                    col.file.display()
                ));
            }
            continue;
        };
        let (len, crc) =
            match compute_column_crc(&col.file, identity, recorded_manifest, recorded_sidecar) {
                Ok(pair) => pair,
                Err(ColumnCrcError::Skip(reason)) => {
                    return Ok(CertifyOutcome::Skipped(reason));
                }
                Err(ColumnCrcError::Corrupt(msg)) => {
                    return fail(msg);
                }
            };
        col.col.len = len;
        col.col.crc = crc;
        manifest_columns.push(col.col.clone());
        if let Some(sidecar_name) = &col.sidecar_name {
            sidecar_entries.push((sidecar_name.clone(), len, crc));
        }
    }
    #[cfg(any(test, feature = "fault-inject"))]
    run_certify_pause_hook(req.part_root);
    // Overlay payloads must match their pointers before certifying.
    for overlay in [&cap.deleted, &cap.updated] {
        let Some(overlay) = overlay else { continue };
        if let Some(path) = &overlay.payload_path {
            let bytes = match fs::read(path) {
                Ok(b) => b,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    // #446 (`load_deleted_state`/`load_updated_state`
                    // twin): a payload that vanished because its
                    // pointer was superseded/removed (publish GC) or
                    // the whole captured copy was tier-moved away is
                    // not corruption of this candidate — defer to the
                    // re-verification / next round at the live
                    // location. Still missing under the
                    // byte-identical pointer is genuine loss and
                    // refuses exactly as before.
                    match fs::read(&overlay.pointer_path) {
                        Ok(now) if now == overlay.overlay.pointer_bytes => {
                            // #509: power loss can keep the pointer
                            // rename while losing the payload rename
                            // (recovery defers the pointer to WAL
                            // replay for exactly this state). At the
                            // boot checkpoint the replay rebuild runs
                            // around this certify, so defer: skip
                            // this partition this round (its stamps
                            // stay dirty and the next checkpoint
                            // re-certifies the rebuilt payload)
                            // instead of refusing to boot. Seed 8005
                            // refused here. Without a WAL the refusal
                            // below stands unchanged.
                            if req.wal_present {
                                return Ok(CertifyOutcome::Skipped(
                                    "overlay payload missing under live pointer; \
                                     deferring certification to WAL replay repair (#509)"
                                        .to_string(),
                                ));
                            }
                            return fail(format!(
                                "{}: overlay payload {} unreadable: {e} — refusing to certify (#397 Step 1b)",
                                path.display(),
                                overlay.overlay.txid
                            ));
                        }
                        Ok(_) => {
                            return Ok(CertifyOutcome::Skipped(
                                "overlay pointer changed during certification (retry next round)"
                                    .to_string(),
                            ));
                        }
                        Err(pe) if pe.kind() == std::io::ErrorKind::NotFound => {
                            return Ok(CertifyOutcome::Skipped(
                                "overlay vanished during certification \
                                 (publish or tier move raced capture; retry next round)"
                                    .to_string(),
                            ));
                        }
                        Err(pe) => {
                            return fail(format!(
                                "{}: overlay pointer unreadable during certification: {pe} \
                                 — refusing to certify (#397 Step 1b)",
                                overlay.pointer_path.display()
                            ));
                        }
                    }
                }
                Err(e) => {
                    return fail(format!(
                        "{}: overlay payload {} unreadable: {e} — refusing to certify (#397 Step 1b)",
                        path.display(),
                        overlay.overlay.txid
                    ));
                }
            };
            if bytes.len() as u64 != overlay.overlay.payload_len
                || crc32c_fast(&bytes) != overlay.overlay.payload_crc
            {
                return fail(format!(
                    "{}: overlay payload checksum mismatch (recorded len {} crc {:08x}) — refusing to certify (#397 Step 1b)",
                    path.display(),
                    overlay.overlay.payload_len,
                    overlay.overlay.payload_crc
                ));
            }
        }
        if overlay.overlay.snapshot_end > cap.rows {
            return fail(format!(
                "overlay snapshot_end {} exceeds captured rows {} — refusing to certify (#397 Step 1b)",
                overlay.overlay.snapshot_end, cap.rows
            ));
        }
    }

    let attrs_rendered = crate::attributes::format_attrs_full(
        &cap.sorted_attrs,
        &cap.grouped_attrs,
        cap.cluster_col.as_deref(),
    );
    let candidate = PartitionManifest {
        table: cap.table.clone(),
        table_id,
        lineage: lineage.clone(),
        name_epoch_seq: req.name_epoch_seq,
        disk_format: DISK_FORMAT_VERSION,
        date: cap.date,
        lsn: eff_lsn,
        // Term from the same lock sample as `eff_lsn` (#431): the
        // pair must describe the capture instant, not the caller's
        // earlier candidate sample.
        lsn_term: sample1.term,
        state: ManifestState::Live,
        generation: cap.generation.clone(),
        schema_version: cap.schema_version,
        schema_crc: cap.schema_crc,
        cluster_col: cap.cluster_col.clone(),
        attrs_crc: crc32c_fast(attrs_rendered.as_bytes()),
        layout: cap.layout,
        rows: cap.rows,
        closed: cap.closed,
        sym_len: req.sym.len,
        sym_crc: req.sym.crc,
        sorted_attrs: cap.sorted_attrs.clone(),
        grouped_attrs: cap.grouped_attrs.clone(),
        columns: manifest_columns,
        deleted: cap.deleted.as_ref().map(|o| o.overlay.clone()),
        updated: cap.updated.as_ref().map(|o| o.overlay.clone()),
    };
    if let Err(e) = candidate.validate() {
        return Ok(CertifyOutcome::Skipped(format!(
            "candidate manifest invalid: {e}"
        )));
    }
    let manifest_path = req.part_root.join(crate::manifest::PARTITION_MANIFEST_FILE);
    if let Ok(Some(existing)) = PartitionManifest::read_from(req.part_root) {
        if existing == candidate {
            // Unchanged: still keep the sidecar cache honest (it may
            // have been deleted/drifted since the manifest landed).
            // Re-capture under the guard before refreshing it (#487):
            // the capture above is unlocked, and a generation publish
            // landing in the CRC window flips CURRENT and GCs the old
            // `gen-*` — refreshing the captured storage then would
            // either fail ENOENT on the staging path or, worse,
            // publish this capture's CRCs into a recreated directory.
            // A changed identity defers to the next round, exactly
            // like the phase-4 re-verification below.
            let _guard = entry.mutex.lock();
            let now = match capture(req.part_root) {
                Ok(Some(c)) => c,
                Ok(None) => {
                    return Ok(CertifyOutcome::Skipped(
                        "partition vanished during certification (retry next round)".to_string(),
                    ));
                }
                Err(e) => {
                    return if strict {
                        Err(e)
                    } else {
                        Ok(CertifyOutcome::Skipped(format!(
                            "re-verify capture failed: {e}"
                        )))
                    };
                }
            };
            if now.identity_key() != cap.identity_key() || now.storage != cap.storage {
                return Ok(CertifyOutcome::Skipped(
                    "partition changed during certification (retry next round)".to_string(),
                ));
            }
            let sidecar_path = match ensure_sidecar(&now.storage, &sidecar_entries) {
                Ok(Some(p)) => Some(p),
                Ok(None) => {
                    return Ok(CertifyOutcome::Skipped(
                        "generation superseded during sidecar refresh (retry next round)"
                            .to_string(),
                    ));
                }
                Err(e) => {
                    return if strict {
                        Err(e)
                    } else {
                        Ok(CertifyOutcome::Skipped(format!(
                            "sidecar publish failed: {e}"
                        )))
                    };
                }
            };
            return Ok(CertifyOutcome::Unchanged {
                manifest_path,
                sidecar_path,
            });
        }
    }

    // ---- Phase 3 (off-lock): fsync everything the manifest names.
    // #495: in parallel — the syncs are independent, every file is
    // attempted, and any failure still aborts before the Phase 4
    // publish below, exactly as the sequential loop did.
    let mut phase3_files: Vec<PathBuf> = Vec::new();
    for col in &cap.columns {
        if col.identity.is_some() {
            phase3_files.push(col.file.clone());
        }
    }
    for o in [&cap.deleted, &cap.updated].into_iter().flatten() {
        phase3_files.push(o.pointer_path.clone());
        if let Some(p) = &o.payload_path {
            phase3_files.push(p.clone());
        }
    }
    phase3_files.push(req.part_root.join(".schema"));
    if cap.attrs_bytes.is_some() {
        phase3_files.push(req.part_root.join(".attrs"));
    }
    if cap.closed {
        phase3_files.push(req.part_root.join(".closed"));
    }
    if req.part_root.join(".layout").exists() {
        phase3_files.push(req.part_root.join(".layout"));
    }
    {
        let gen_layout = cap.storage.join(".layout");
        if gen_layout.exists() {
            phase3_files.push(gen_layout);
        }
    }
    let synced = crate::partition::sync_files_parallel(&phase3_files)?;
    crate::note_checkpoint_fsync_at(synced, 2);
    sync_file(&req.hot_root.join("sym"))?;
    // #397 r2 F5: the hot root directory itself must be synced
    // before the manifest rename certifies the dictionary entry
    // (§5.1 step 3: fsync the hot root holding the dictionary).
    // `sym` is usually created long before the first manifest, but
    // the ordering rule is unconditional.
    sync_dir(req.hot_root)?;
    sync_dir(&cap.storage)?;
    sync_dir(req.part_root)?;

    // ---- Phase 4 (under write lock + guard): re-verify, publish.
    // The sample is re-taken under the write lock and held through
    // the rename: replay starting, a seal pending at/below the
    // candidate, or an open transaction whose durable floor fell
    // below the candidate all abort this partition (retry next
    // round); records applied meanwhile that did not touch this
    // partition leave the identity compare below unchanged and the
    // candidate remains exactly the reflected prefix.
    let _write_guard = write_lock.lock();
    let sample2 = (req.sample)();
    if sample2.replaying {
        return Ok(CertifyOutcome::Skipped(
            "replay began during certification (rule 6)".to_string(),
        ));
    }
    if eff_lsn > sample2.pending_cap.unwrap_or(u64::MAX) {
        return Ok(CertifyOutcome::Skipped(
            "pending seal at/below candidate appeared during certification".to_string(),
        ));
    }
    if sample2.blocked_before > 0 && eff_lsn > sample2.blocked_before - 1 {
        return Ok(CertifyOutcome::Skipped(
            "open transaction floor fell below candidate during certification".to_string(),
        ));
    }
    let _guard = entry.mutex.lock();
    let now = match capture(req.part_root) {
        Ok(Some(c)) => c,
        Ok(None) => {
            return Ok(CertifyOutcome::Skipped(
                "partition vanished before publish".to_string(),
            ));
        }
        Err(e) => {
            return if strict {
                Err(e)
            } else {
                Ok(CertifyOutcome::Skipped(format!(
                    "re-verify capture failed: {e}"
                )))
            };
        }
    };
    if now.identity_key() != cap.identity_key()
        || now.column_keys() != cap.column_keys()
        || now.overlay_keys() != cap.overlay_keys()
        || now.storage != cap.storage
    {
        return Ok(CertifyOutcome::Skipped(
            "partition changed during certification (retry next round)".to_string(),
        ));
    }
    let uncertain = write_manifest_idempotent(req.part_root, &candidate)?;
    let sidecar_path = match ensure_sidecar(&cap.storage, &sidecar_entries) {
        Ok(p) => p,
        Err(e) => {
            if strict {
                return Err(e);
            }
            // The manifest is published; a failed cache refresh is
            // reported as written-but-uncertain-cache rather than
            // failing a detached checkpoint.
            return Ok(CertifyOutcome::Written {
                manifest_path,
                sidecar_path: None,
                uncertain: true,
            });
        }
    };
    Ok(CertifyOutcome::Written {
        manifest_path,
        sidecar_path,
        uncertain,
    })
}

enum ColumnCrcError {
    Skip(String),
    Corrupt(String),
}

/// CRC one captured column file off-lock: verify its identity still
/// matches the capture, verify any recorded prefix (previous
/// manifest first, then the sidecar cache when its length differs),
/// and return `(len, full_crc)` over exactly the captured length.
fn compute_column_crc(
    file: &Path,
    identity: FileIdentity,
    recorded_manifest: Option<(u64, u32)>,
    recorded_sidecar: Option<(u64, u32)>,
) -> std::result::Result<(u64, u32), ColumnCrcError> {
    let now = file_identity(file).ok_or_else(|| {
        ColumnCrcError::Skip(format!(
            "{} vanished during certification (retry next round)",
            file.display()
        ))
    })?;
    if now != identity {
        return Err(ColumnCrcError::Skip(format!(
            "{} changed during certification (retry next round)",
            file.display()
        )));
    }
    let len = identity.2;
    // Lengths recorded by a previous certification must not exceed
    // the captured length, and a second differing recorded length
    // (sidecar ahead of / behind the manifest) is verified too.
    let checks: Vec<(u64, u32, &str)> = [
        recorded_manifest.map(|(l, c)| (l, c, "manifest")),
        recorded_sidecar
            .filter(|(l, _)| Some(*l) != recorded_manifest.map(|(m, _)| m))
            .map(|(l, c)| (l, c, "sidecar")),
    ]
    .into_iter()
    .flatten()
    .collect();
    for (rec_len, _rec_crc, _src) in &checks {
        if *rec_len > len {
            return Err(ColumnCrcError::Corrupt(format!(
                "{}: column file shorter than recorded ({rec_len} bytes) — refusing to re-certify shrunk bytes (#388)",
                file.display()
            )));
        }
    }
    let primary = checks.first().map(|(l, c, _)| (*l, *c));
    let (prefix_crc, full_crc) = crc32c_full_and_prefix(file, len, primary.map(|(l, _)| l))
        .map_err(|e| {
            ColumnCrcError::Corrupt(format!("{}: checksum failed: {e}", file.display()))
        })?;
    if let Some((rec_len, rec_crc)) = primary {
        match prefix_crc {
            Some(computed) if computed == rec_crc => {}
            _ => {
                return Err(ColumnCrcError::Corrupt(format!(
                    "{}: column file checksum mismatch over {rec_len} bytes (recorded crc {rec_crc:#010x}) — refusing to re-certify corrupted checkpointed bytes (#388)",
                    file.display()
                )));
            }
        }
    }
    // The full-pass above already produced the full CRC; when a
    // second recorded prefix (sidecar) differs, verify it with a
    // prefix-only pass (the common equal-length case is one pass).
    if checks.len() > 1 {
        let (rec_len, rec_crc, _) = checks[1];
        let computed = crc32c_of_prefix(file, rec_len).map_err(|e| {
            ColumnCrcError::Corrupt(format!("{}: checksum failed: {e}", file.display()))
        })?;
        if computed != rec_crc {
            return Err(ColumnCrcError::Corrupt(format!(
                "{}: column file checksum mismatch over {rec_len} bytes (recorded crc {rec_crc:#010x}) — refusing to re-certify corrupted checkpointed bytes (#388)",
                file.display()
            )));
        }
    }
    Ok((len, full_crc))
}

/// Certify every partition under `roots` (`<root>/<date>/<table>`).
/// `identity(table)` returns `(table_id, name_epoch_seq)` (0/0 when
/// unknown). Returns the number of partitions written or verified
/// unchanged. In best-effort mode a partition whose manifest `lsn`
/// already reaches the candidate is skipped without a CRC pass
/// (the detached checkpoint's dirty-by-lsn set, §5.1 step 1); in
/// strict mode the first corruption error propagates. `write_lock`
/// + `sample` are threaded into every per-partition request (see
///   [`CertifyRequest`]); `None` certifies nothing.
#[allow(clippy::too_many_arguments)]
pub(crate) fn certify_all(
    roots: &[PathBuf],
    hot_root: &Path,
    wal_present: bool,
    lsn: u64,
    lsn_term: u64,
    has_pending_seal: bool,
    sym: SymWatermark,
    mode: CertifyMode,
    write_lock: Option<&parking_lot::ReentrantMutex<()>>,
    sample: &dyn Fn() -> LockSample,
    tier_registry: Option<std::sync::Arc<crate::tiering::TierRegistry>>,
    identity: &dyn Fn(&str) -> (u64, u64),
) -> Result<usize> {
    let mut written = 0usize;
    for root in roots {
        let Ok(date_dirs) = fs::read_dir(root) else {
            continue;
        };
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
                if !part_root.is_dir() || !part_root.join(".schema").is_file() {
                    continue;
                }
                if mode == CertifyMode::BestEffort {
                    match PartitionManifest::read_from(&part_root) {
                        Ok(Some(existing)) if existing.lsn >= lsn => continue,
                        Ok(_) => {}
                        Err(_) => continue,
                    }
                }
                let table = part_root
                    .file_name()
                    .and_then(|n| n.to_str())
                    .unwrap_or_default()
                    .to_string();
                let (table_id, name_epoch_seq) = identity(&table);
                let req = CertifyRequest {
                    hot_root,
                    wal_present,
                    part_root: &part_root,
                    lsn,
                    lsn_term,
                    table_id,
                    name_epoch_seq,
                    has_pending_seal,
                    sym,
                    mode,
                    write_lock,
                    tier_registry: tier_registry.clone(),
                    sample,
                };
                match certify_partition(&req) {
                    Ok(CertifyOutcome::Written { .. }) | Ok(CertifyOutcome::Unchanged { .. }) => {
                        written += 1;
                    }
                    Ok(CertifyOutcome::Skipped(_)) => {}
                    Err(e) => {
                        if mode == CertifyMode::Strict {
                            return Err(e);
                        }
                    }
                }
            }
        }
    }
    Ok(written)
}

/// Verify-before-certify gate for checkpoint paths that hold no
/// engine repl write lock and therefore cannot publish manifests
/// (retention sync, the detached throttled checkpoint, the Raft
/// purge sync): every partition under `roots` (hot + registered
/// tier roots, #399) must still reproduce the prefix CRCs its
/// manifest and/or `.checksums` sidecar recorded. Nothing is
/// written. Any mismatch, malformed record or missing recorded
/// file is an `Err` — the caller must not advance `synced_seq`
/// this round (the WAL still owns the bytes; the next checkpoint
/// retries).
///
/// No stamp trust (#449): inode stamps `(dev, ino, len, mtime,
/// ctime)` do NOT prove byte identity — a `MAP_SHARED` (mmap)
/// write on tmpfs can change recorded bytes without changing
/// any stamped component — so this gate always takes the CRC
/// pass over every recorded prefix it is asked to cover. Callers
/// bound the cost by *scope*, not by trust: the retention/
/// throttled/purge syncs cover the whole tree (they certify the
/// synced floor over every partition's records), while the
/// post-vacuum checkpoint covers only its focus partition (the
/// only partition its publish (re)certified) via
/// [`verify_partition_prefixes`]. Partitions outside the covered
/// set keep their previous certification untouched: neither
/// their manifest nor their sidecar is rewritten by the caller,
/// and advancing the synced floor publishes no new per-partition
/// record for them (see `checkpoint_applied` in `repl/apply.rs`
/// for the synchronous path's equivalent scoping).
///
/// Tier moves (#446): when a registry is supplied, each captured
/// partition's `(date, tier)` location is pinned before capture
/// and held across the off-lock reads (a MOVE finalizing mid-pass
/// defers its source deletion; the next round verifies the live
/// copy). A vanished overlay payload follows `certify_partition`'s
/// defer rule: superseded pointer or vanished copy ⇒ retry with a
/// fresh capture; byte-identical pointer ⇒ genuine loss, refused.
///
/// Transient changes (#443, kept): a file that changes under the
/// capture/CRC window (concurrent append or publish) yields
/// `Retry` and this partition is re-captured and re-verified up
/// to 3 times with small backoff before refusing, so a momentary
/// overlay flip no longer rejects the whole round on the first
/// race. A recorded-prefix *mismatch* is never retried.
///
/// Manifest records superseded by a generation/schema/layout
/// change are skipped exactly as in [`certify_partition`] (the
/// publish owns the new generation; its sidecar, written at the
/// flip, is still verified). Vanished partitions (no readable
/// `.schema`/storage) are skipped, as the certify walk tolerates
/// them. Cost: one streaming read of each covered partition's
/// recorded prefixes.
pub(crate) fn verify_recorded_prefixes(
    roots: &[PathBuf],
    tier_registry: Option<&std::sync::Arc<crate::tiering::TierRegistry>>,
    wal_present: bool,
) -> Result<usize> {
    let mut verified = 0usize;
    for root in roots {
        let Ok(date_dirs) = fs::read_dir(root) else {
            continue;
        };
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
                if !part_root.is_dir() || !part_root.join(".schema").is_file() {
                    continue;
                }
                if verify_partition_prefixes(&part_root, tier_registry, wal_present)? {
                    verified += 1;
                }
            }
        }
    }
    Ok(verified)
}

enum VerifyFail {
    Retry(String),
    Fatal(Error),
}

/// Verify one partition with transient-change retries (#443):
/// re-capture and re-verify up to 3 times when a file changes
/// under the capture/CRC window. Used by the whole-tree walk
/// above and by the post-vacuum focus path (#449), which covers
/// only the vacuumed partition — the one partition that publish
/// (re)certified, so the only one whose recorded prefix this
/// certification re-verifies by CRC before the floor advances.
pub(crate) fn verify_partition_prefixes(
    part_root: &Path,
    tier_registry: Option<&std::sync::Arc<crate::tiering::TierRegistry>>,
    wal_present: bool,
) -> Result<bool> {
    let mut attempt = 0usize;
    loop {
        match verify_partition_once(part_root, tier_registry, wal_present) {
            Ok(counted) => return Ok(counted),
            Err(VerifyFail::Retry(reason)) => {
                attempt += 1;
                if attempt > 3 {
                    return Err(Error::CorruptColumnFile(format!(
                        "{reason} — refusing to certify unverified partition bytes (#399)"
                    )));
                }
                std::thread::sleep(std::time::Duration::from_millis(1 << attempt));
            }
            Err(VerifyFail::Fatal(e)) => return Err(e),
        }
    }
}

/// One verify attempt over one partition. `Ok(true)` = verified
/// against its recorded manifest/sidecar prefixes this attempt;
/// `Ok(false)` = nothing certifiable here (vanished partition),
/// matching the certify walk tolerance.
fn verify_partition_once(
    part_root: &Path,
    tier_registry: Option<&std::sync::Arc<crate::tiering::TierRegistry>>,
    wal_present: bool,
) -> std::result::Result<bool, VerifyFail> {
    let fatal = |e: Error| VerifyFail::Fatal(e);
    // #446: pin the captured `(date, tier)` location before
    // capture and hold it across the off-lock column/overlay
    // reads below. Without the pin a tier MOVE finalizing in
    // that window switches the live location and deletes this
    // captured copy, so reads by path fail ENOENT mid-verify —
    // the #446 race, now on the #399 verify path. With the pin
    // the source deletion defers until this attempt drops it;
    // a retry then captures the live copy at its new location.
    // (Hot-root partitions and engines without a registered
    // registry get no pin — `pin_for_root` returns `None` off
    // tier roots — and rely on the retry/defer rule below.)
    let _tier_pin = tier_registry.and_then(|reg| {
        let date_dir = part_root.parent()?;
        let date = crate::types::Date::parse(date_dir.file_name()?.to_str()?).ok()?;
        reg.pin_for_root(date, date_dir.parent()?)
    });
    let cap = match capture(part_root) {
        Ok(Some(c)) => c,
        Ok(None) => return Ok(false),
        Err(e) => return Err(fatal(e)),
    };
    let prev_manifest = match PartitionManifest::read_from(part_root) {
        Ok(p) => p,
        Err(e) => return Err(fatal(e)),
    };
    let manifest_applies = prev_manifest.as_ref().is_some_and(|p| {
        p.table == cap.table
            && p.date == cap.date
            && p.generation == cap.generation
            && p.schema_version == cap.schema_version
            && p.schema_crc == cap.schema_crc
            && p.layout == cap.layout
    });
    let prev_cols: std::collections::HashMap<crate::types::FileStem, (u64, u32)> =
        if manifest_applies {
            prev_manifest
                .as_ref()
                .map(|p| {
                    p.columns
                        .iter()
                        .map(|c| (c.name.clone(), (c.len, c.crc)))
                        .collect()
                })
                .unwrap_or_default()
        } else {
            Default::default()
        };
    let sidecar_path = cap.storage.join(CHECKSUMS_FILE);
    let sidecar_recorded: std::collections::HashMap<crate::types::FileStem, (u64, u32)> =
        match fs::read(&sidecar_path) {
            Ok(bytes) => parse_checksums(&bytes)
                .map(|entries| {
                    entries
                        .into_iter()
                        .map(|(n, len, crc)| (n, (len, crc)))
                        .collect()
                })
                .map_err(|detail| {
                    Error::CorruptColumnFile(format!(
                        "{}: checksum sidecar corrupt: {detail} — refusing to certify partition bytes over a corrupt sidecar (#388/#399)",
                        cap.storage.display()
                    ))
                })
                .map_err(fatal)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Default::default(),
            Err(e) => return Err(fatal(Error::Io(e))),
        };
    // #449: no stamp shortcut — every captured column's recorded
    // prefix is CRC-checked on every pass. (Inode stamps were
    // tried in #443 and falsified: an mmap write on tmpfs changes
    // the bytes without changing the stamp.)
    //
    // Columns are independent CRC passes, so large partitions run
    // them concurrently (bounded by CPU count, in column-order
    // chunks): the post-vacuum focus verify rereads one whole
    // partition, and serializing its columns behind one CRC32C
    // dependency chain cost ~2.4% on the 2 GB VACUUM cell (#449
    // speed bar). This changes only scheduling: every column is
    // still CRC-checked against the same recorded prefixes, and
    // the first error in column order wins, exactly as serially.
    let check_one = |col: &CapturedColumn| -> std::result::Result<(), ColumnCrcError> {
        let recorded_manifest = prev_cols.get(&col.col.name).copied();
        let recorded_sidecar = if col.sidecar_name.is_some() {
            sidecar_recorded.get(&col.col.name).copied()
        } else {
            None
        };
        let Some(identity) = col.identity else {
            if recorded_manifest.is_some() || recorded_sidecar.is_some() {
                return Err(ColumnCrcError::Corrupt(format!(
                    "{}: column file recorded in manifest/sidecar is missing — refusing to certify its absence (#388/#399)",
                    col.file.display()
                )));
            }
            return Ok(());
        };
        compute_column_crc(&col.file, identity, recorded_manifest, recorded_sidecar).map(|_| ())
    };
    let total_bytes: u64 = cap
        .columns
        .iter()
        .filter_map(|c| c.identity)
        .map(|i| i.2)
        .sum();
    let mut results: Vec<std::result::Result<(), ColumnCrcError>> =
        Vec::with_capacity(cap.columns.len());
    if cap.columns.len() > 1 && total_bytes > 4 * 1024 * 1024 {
        let threads = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4)
            .clamp(1, cap.columns.len());
        for chunk in cap.columns.chunks(threads) {
            let chunk_results: Vec<std::result::Result<(), ColumnCrcError>> =
                std::thread::scope(|scope| {
                    let handles: Vec<_> = chunk
                        .iter()
                        .map(|col| scope.spawn(|| check_one(col)))
                        .collect();
                    handles
                        .into_iter()
                        .map(|h| {
                            h.join().unwrap_or_else(|_| {
                                Err(ColumnCrcError::Corrupt(
                                    "column verify thread panicked".to_string(),
                                ))
                            })
                        })
                        .collect()
                });
            let chunk_failed = chunk_results.iter().any(|r| r.is_err());
            results.extend(chunk_results);
            if chunk_failed {
                break;
            }
        }
    } else {
        results.extend(cap.columns.iter().map(check_one));
    }
    for r in results {
        match r {
            Ok(()) => {}
            Err(ColumnCrcError::Corrupt(msg)) => {
                return Err(fatal(Error::CorruptColumnFile(msg)));
            }
            Err(ColumnCrcError::Skip(reason)) => {
                return Err(VerifyFail::Retry(reason));
            }
        }
    }
    for overlay in [&cap.deleted, &cap.updated] {
        let Some(overlay) = overlay else { continue };
        if let Some(path) = &overlay.payload_path {
            let bytes = match fs::read(path) {
                Ok(b) => b,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    // #446 defer rule (same as `certify_partition`):
                    // a payload that vanished because its pointer
                    // was superseded/removed (publish GC) or the
                    // whole captured copy was tier-moved away is
                    // not corruption of this capture — retry with
                    // a fresh capture (the live copy at its new
                    // location, or `Ok(false)` if it is gone from
                    // this root). Still missing under the
                    // byte-identical pointer is genuine loss and
                    // refuses exactly as before.
                    match fs::read(&overlay.pointer_path) {
                        Ok(now) if now == overlay.overlay.pointer_bytes => {
                            // #509: missing payload under a live
                            // pointer with a WAL beside the root
                            // defers to WAL replay repair (twin of
                            // the `certify_partition` deferral):
                            // retry, and every caller treats the
                            // exhausted retry as unverified (floor
                            // does not advance) rather than bricking
                            // the boot. Without a WAL, refuse.
                            if wal_present {
                                return Err(VerifyFail::Retry(format!(
                                    "{}: overlay payload {} missing under live pointer; \
                                     deferring to WAL replay repair (#509)",
                                    path.display(),
                                    overlay.overlay.txid
                                )));
                            }
                            return Err(fatal(Error::CorruptColumnFile(format!(
                                "{}: overlay payload {} unreadable: {e} — refusing to certify (#397 Step 1b)",
                                path.display(),
                                overlay.overlay.txid
                            ))));
                        }
                        Ok(_) => {
                            return Err(VerifyFail::Retry(format!(
                                "{}: overlay pointer changed during verify",
                                overlay.pointer_path.display()
                            )));
                        }
                        Err(pe) if pe.kind() == std::io::ErrorKind::NotFound => {
                            return Err(VerifyFail::Retry(format!(
                                "{}: overlay vanished during verify (publish or tier move raced capture)",
                                overlay.pointer_path.display()
                            )));
                        }
                        Err(pe) => {
                            return Err(fatal(Error::CorruptColumnFile(format!(
                                "{}: overlay pointer unreadable during verify: {pe} — refusing to certify (#397 Step 1b)",
                                overlay.pointer_path.display()
                            ))));
                        }
                    }
                }
                Err(e) => {
                    return Err(fatal(Error::CorruptColumnFile(format!(
                        "{}: overlay payload {} unreadable: {e} — refusing to certify (#399)",
                        path.display(),
                        overlay.overlay.txid
                    ))));
                }
            };
            if bytes.len() as u64 != overlay.overlay.payload_len
                || crc32c_fast(&bytes) != overlay.overlay.payload_crc
            {
                return Err(fatal(Error::CorruptColumnFile(format!(
                    "{}: overlay payload checksum mismatch (recorded len {} crc {:08x}) — refusing to certify (#399)",
                    path.display(),
                    overlay.overlay.payload_len,
                    overlay.overlay.payload_crc
                ))));
            }
        }
    }
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #487: a generation publish superseding the storage directory
    /// (flip + deferred GC unlinking the old `gen-*`) while the
    /// manifest certify path is between the `.checksums` staging
    /// write and its rename must skip the sidecar refresh, not fail
    /// the (strict) checkpoint with ENOENT on its own staging file
    /// — the error propagated out of apply/replay and fail-stopped
    /// the node. A stale sidecar must also never land in a recreated
    /// directory: it certifies the old generation's CRCs, and the
    /// publisher owns the new generation's sidecar.
    #[test]
    fn ensure_sidecar_skips_storage_superseded_mid_write() {
        let entries: Vec<(crate::types::FileStem, u64, u32)> =
            vec![(crate::types::column_file_name("px"), 8, 0x1234_5678)];

        // Case 1: storage removed between staging write and rename.
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = dir.path().join("gen-000001");
        fs::create_dir_all(&storage).expect("storage dir");
        let victim = storage.clone();
        set_sidecar_pause_hook(
            storage.clone(),
            Box::new(move || {
                let _ = fs::remove_dir_all(&victim);
            }),
        );
        let got = ensure_sidecar(&storage, &entries)
            .expect("superseded storage mid-write must skip, not ENOENT (#487)");
        assert_eq!(got, None, "superseded generation gets no sidecar refresh");
        assert!(!storage.exists(), "writer must not recreate the directory");

        // Case 2: storage removed and recreated (new generation
        // under the same name) at rename time.
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = dir.path().join("gen-000001");
        fs::create_dir_all(&storage).expect("storage dir");
        let victim = storage.clone();
        set_sidecar_pause_hook(
            storage.clone(),
            Box::new(move || {
                let _ = fs::remove_dir_all(&victim);
                let _ = fs::create_dir_all(&victim);
            }),
        );
        let got = ensure_sidecar(&storage, &entries)
            .expect("recreated storage mid-write must skip, not ENOENT (#487)");
        assert_eq!(got, None, "superseded generation gets no sidecar refresh");
        assert!(
            !storage.join(".checksums").exists(),
            "stale sidecar must not be published into the new generation"
        );

        // Case 3 (happy path): a live storage gets its sidecar.
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = dir.path().join("gen-000001");
        fs::create_dir_all(&storage).expect("storage dir");
        let got = ensure_sidecar(&storage, &entries).expect("live storage sidecar");
        let path = got.expect("sidecar path for a live storage");
        assert!(path.is_file(), "sidecar must be published: {path:?}");
        let tmp_leftovers: Vec<_> = fs::read_dir(&storage)
            .expect("storage read_dir")
            .flatten()
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.starts_with(".checksums") && n.ends_with(".tmp"))
            .collect();
        assert!(
            tmp_leftovers.is_empty(),
            "staging leftovers: {tmp_leftovers:?}"
        );
        eprintln!("ensure_sidecar_skips_storage_superseded_mid_write: N=3 cases");
    }

    /// #487 round 2 (review Finding A): a genuine rename IO error
    /// on a LIVE storage directory must propagate — only a
    /// superseded generation may be skipped. `.checksums` exists as
    /// a directory, so `fs::rename(staging, target)` fails EISDIR
    /// while the storage identity is unchanged. N=3 storages,
    /// plus a retry-after-removing-the-blocker case (the writer
    /// must not wedge: once the cause is gone the same call
    /// publishes).
    #[test]
    fn ensure_sidecar_rename_io_error_propagates_on_live_storage() {
        let entries: Vec<(crate::types::FileStem, u64, u32)> =
            vec![(crate::types::column_file_name("px"), 8, 0x1234_5678)];
        for case in 0..3 {
            let dir = tempfile::tempdir().expect("tempdir");
            let storage = dir.path().join("gen-000001");
            fs::create_dir_all(&storage).expect("storage dir");
            fs::create_dir(storage.join(CHECKSUMS_FILE)).expect("checksums blocker dir");
            let before = storage_dir_identity(&storage).expect("storage identity");
            let res = ensure_sidecar(&storage, &entries);
            assert_eq!(
                storage_dir_identity(&storage),
                Some(before),
                "case {case}: storage directory identity must be unchanged (live)"
            );
            let err = res.expect_err(&format!(
                "case {case}: EISDIR rename on live storage must propagate, not skip"
            ));
            eprintln!("ensure_sidecar rename case {case}: propagated {err}");
            // Retry after removing the blocker: publishes normally.
            fs::remove_dir(storage.join(CHECKSUMS_FILE)).expect("remove blocker");
            let got = ensure_sidecar(&storage, &entries)
                .expect("retry after blocker removal must publish");
            assert!(got.is_some(), "case {case}: retry must publish the sidecar");
            assert!(storage.join(CHECKSUMS_FILE).is_file());
        }
        eprintln!("ensure_sidecar_rename_io_error_propagates_on_live_storage: N=3 cases + retries");
    }

    /// #487 round 2: a genuine staging-create IO error (EACCES on
    /// a read-only live storage dir) must also propagate, not be
    /// skipped as superseded.
    #[cfg(unix)]
    #[test]
    fn ensure_sidecar_create_io_error_propagates_on_live_storage() {
        use std::os::unix::fs::PermissionsExt as _;
        let entries: Vec<(crate::types::FileStem, u64, u32)> =
            vec![(crate::types::column_file_name("px"), 8, 0x1234_5678)];
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = dir.path().join("gen-000001");
        fs::create_dir_all(&storage).expect("storage dir");
        fs::set_permissions(&storage, fs::Permissions::from_mode(0o555)).expect("chmod 0555");
        let res = ensure_sidecar(&storage, &entries);
        fs::set_permissions(&storage, fs::Permissions::from_mode(0o755)).expect("chmod back");
        assert!(
            res.is_err(),
            "EACCES on staging create with live storage must propagate: {res:?}"
        );
        eprintln!("ensure_sidecar_create_io_error_propagates_on_live_storage: N=1 case");
    }

    /// #487 round 2 (review Finding B): both `.checksums` writers
    /// must allocate distinct staging names in one process,
    /// observed from the ACTUAL staging files each writer creates
    /// (via both pause hooks) — not merely by calling the shared
    /// allocator repeatedly, which cannot observe a writer that
    /// bypasses it. With the integrity writer on a private counter
    /// both hooks report the same `…-0.tmp` name and this fails.
    #[test]
    fn both_checksums_writers_use_distinct_staging_names() {
        use crate::partition::write_partition_checksums;
        use std::sync::{Arc, Mutex};
        let dir = tempfile::tempdir().expect("tempdir");
        let storage = dir.path().join("gen-000001");
        fs::create_dir_all(&storage).expect("storage dir");
        let seen: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let observe = |seen: &Arc<Mutex<Vec<String>>>, p: PathBuf| {
            let seen = Arc::clone(seen);
            Box::new(move || {
                for e in fs::read_dir(&p).expect("read_dir").flatten() {
                    let n = e.file_name().to_string_lossy().into_owned();
                    if n.starts_with(".checksums") && n.ends_with(".tmp") {
                        seen.lock().expect("lock").push(n);
                    }
                }
            })
        };
        crate::partition::set_checksums_pause_hook(
            storage.clone(),
            observe(&seen, storage.clone()),
        );
        write_partition_checksums(&storage, &[]).expect("integrity sidecar");
        set_sidecar_pause_hook(storage.clone(), observe(&seen, storage.clone()));
        let _ = ensure_sidecar(
            &storage,
            &[(crate::types::column_file_name("px"), 8, 0x1234_5678)],
        );
        let names = seen.lock().expect("lock").clone();
        eprintln!("both_checksums_writers_use_distinct_staging_names: N=2 names={names:?}");
        assert_eq!(
            names.len(),
            2,
            "both writers' staging names must be observed"
        );
        assert_ne!(
            names[0], names[1],
            "the two .checksums writers must never share a staging name: {names:?}"
        );
        for n in &names {
            assert!(
                crate::partition::is_checksums_staging_name(n),
                "staging name must stay sweeper/backup-parseable: {n}"
            );
        }
    }

    /// #487 round 2 (review Finding C) + #562: the capture
    /// identity key includes the storage directory's
    /// [`StorageDirIdentity`], so a generation removed and
    /// recreated under the same name (same contents, different
    /// directory) never compares equal to the capture that read
    /// the old directory — the re-verification defers instead of
    /// certifying against the wrong generation. On ext4 the
    /// recreated directory reuses the same inode number, so the
    /// birth-time component is what separates them.
    #[test]
    fn captured_identity_key_includes_storage_dev_ino() {
        fn captured(storage_identity: Option<StorageDirIdentity>) -> Captured {
            Captured {
                table: "t".to_string(),
                date: crate::types::Date::new(2026, 12, 11).expect("date"),
                schema_bytes: vec![1, 2, 3],
                schema_crc: 7,
                schema_version: 1,
                schema_table_id: None,
                generation: Some("gen-000001".to_string()),
                storage: PathBuf::from("/x/2026.12.11/t/gen-000001"),
                storage_identity,
                layout: LayoutDesc::default(),
                rows: 2,
                columns: Vec::new(),
                deleted: None,
                updated: None,
                closed: false,
                sorted_attrs: BTreeMap::new(),
                grouped_attrs: BTreeMap::new(),
                cluster_col: None,
                attrs_bytes: None,
                attrs_torn: false,
            }
        }
        let base = captured(Some((10, 100, 5, 7)));
        assert_eq!(
            base.identity_key(),
            captured(Some((10, 100, 5, 7))).identity_key()
        );
        assert_ne!(
            base.identity_key(),
            captured(Some((10, 101, 5, 7))).identity_key(),
            "recreated generation dir (new ino) must not compare equal"
        );
        assert_ne!(
            base.identity_key(),
            captured(Some((11, 100, 5, 7))).identity_key(),
            "moved generation dir (new dev) must not compare equal"
        );
        assert_ne!(
            base.identity_key(),
            captured(Some((10, 100, 6, 7))).identity_key(),
            "recreated generation dir (same ino reused, later birth) must not compare equal (#562)"
        );
        assert_ne!(
            base.identity_key(),
            captured(Some((10, 100, 5, 8))).identity_key(),
            "recreated generation dir (same ino, birth ns differs) must not compare equal (#562)"
        );
        eprintln!("captured_identity_key_includes_storage_dev_ino: N=5 comparisons");
    }

    /// #562: `file_identity` must change when a column file is
    /// deleted and recreated with the same length under the same
    /// name — ext4 hands the freed inode number straight back, so
    /// `(dev, ino, len)` alone compared a replaced file equal to
    /// the capture and certification could publish the old
    /// generation's CRCs over the new bytes. Birth time (and
    /// mtime) separate the replacement; an unchanged file keeps
    /// its identity across reads. N=3 recreations (+ happy-path
    /// and in-place-rewrite checks).
    #[cfg(unix)]
    #[test]
    fn file_identity_changes_on_recreate_even_if_ino_reused_562() {
        let dir = tempfile::tempdir().expect("tempdir");
        let file = dir.path().join("col.bin");
        fs::write(&file, b"12345678").expect("write col");
        let mut prev = file_identity(&file).expect("identity");
        // A plain read must not move the identity (no atime/ctime
        // components, by design).
        let _ = fs::read(&file).expect("read col");
        assert_eq!(
            file_identity(&file),
            Some(prev),
            "read must not change identity"
        );
        for case in 0..3 {
            std::thread::sleep(std::time::Duration::from_millis(15));
            fs::remove_file(&file).expect("remove col");
            fs::write(&file, b"87654321").expect("recreate col, same length");
            let now = file_identity(&file).expect("identity");
            assert_ne!(
                now, prev,
                "case {case}: recreated file must not reuse the identity \
                 (dev={} ino={} len={} prev={prev:?} now={now:?})",
                now.0, now.1, now.2
            );
            prev = now;
        }
        // In-place same-length rewrite: mtime separates it.
        std::thread::sleep(std::time::Duration::from_millis(15));
        fs::write(&file, b"abcdefgh").expect("in-place rewrite");
        assert_ne!(
            file_identity(&file),
            Some(prev),
            "in-place same-length rewrite must change identity"
        );
        eprintln!("file_identity_changes_on_recreate_even_if_ino_reused_562: N=3 recreations + read + rewrite");
    }
}
