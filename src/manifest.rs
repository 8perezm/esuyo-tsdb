//! Per-partition manifest and per-table removal records (#397 Steps 1a/1b).
//!
//! Step 1b added the checkpoint writer (`crate::manifest_writer`):
//! checkpoint paths now write `.manifest` per dirty partition.
//! Recovery still does not read these records — the boot cut and
//! piece-skip are Step 1c, the heal replacement Step 2a. The formats
//! follow `recovery-record-397.md` §4.1 and
//! §5.3: canonical text lines plus a CRC-32C trailer line
//! (`crc=<8 lowercase hex>` over every preceding byte), like
//! `.layout`/`.checksums` precedent but strictly canonical — parsing
//! re-encodes and requires byte-identical output, so any torn,
//! truncated, zero-filled or bit-flipped file is refused rather than
//! reinterpreted.
//!
//! Two version gates, both loud refusals (no backwards compatibility,
//! WORKER-RULES v4.12):
//!
//! * the record header version (`v1` here) must match exactly;
//! * the embedded `disk_format=` field must equal
//!   [`crate::types::DISK_FORMAT_VERSION`] (9 for #397; format 8 is
//!   taken by another branch).
//!
//! A file must end exactly at its CRC trailer line: extra bytes after
//! it (a torn second write, a zero-filled tail, garbage) are refused,
//! never skipped. Atomic publication is temp-write + fsync + rename +
//! parent-dir fsync in the same directory (the `atomic_write_current`
//! discipline), via [`write_atomic_file`].

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use crate::error::{Error, Result};
use crate::partition::{
    is_generation_name, sync_dir, DeletedPointer, LayoutDesc, UpdatedPointer, LEGACY_GEN_NAME,
};
use crate::repl::log::crc32c;
use crate::types::{Date, DISK_FORMAT_VERSION};

/// File name of the per-partition manifest inside a partition root.
pub const PARTITION_MANIFEST_FILE: &str = ".manifest";

/// Header line of [`PartitionManifest`] text form.
const PARTITION_MANIFEST_HEADER: &str = "# esuyo-partition-manifest v1";
/// Header line of [`TableDurableRecord`] text form.
const TABLE_DURABLE_HEADER: &str = "# esuyo-table-durable v1";
/// Record format version this build reads/writes (the `v1` above).
pub const MANIFEST_FORMAT_VERSION: u32 = 1;
/// Upper bound on a manifest/record file; bounds parse allocations.
const MAX_RECORD_BYTES: usize = 16 * 1024 * 1024;
/// Upper bound on `col=` lines; bounds parse allocations.
const MAX_COLUMNS: usize = 4096;
/// Upper bound on overlay pointer bytes carried hex-encoded.
const MAX_OVERLAY_POINTER_BYTES: usize = 1024 * 1024;

/// Whether a partition is live or has been removed (§5.3).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ManifestState {
    /// Normal live partition.
    #[default]
    Live,
    /// Partition removed (TRUNCATE / physical removal); the manifest
    /// survives so pre-removal records stay fenced (§5.3).
    Removed,
}

impl ManifestState {
    fn as_str(self) -> &'static str {
        match self {
            ManifestState::Live => "live",
            ManifestState::Removed => "removed",
        }
    }

    fn parse(token: &str) -> Result<Self> {
        match token {
            "live" => Ok(ManifestState::Live),
            "removed" => Ok(ManifestState::Removed),
            other => Err(corrupt(format!(
                "bad state {other:?} (expected live|removed)"
            ))),
        }
    }
}

/// Storage kind of a manifest column file (§4.1 `kind=` token, #415).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ManifestColumnKind {
    /// Fixed-width column file.
    #[default]
    Fixed,
    /// Offsets file of a var-blob pair (named by the column itself;
    /// raw length `8*(rows+1)`).
    VarOffset,
    /// Blob file of a var-blob pair (`<col>~var`).
    VarBlob,
}

impl ManifestColumnKind {
    fn as_str(self) -> &'static str {
        match self {
            ManifestColumnKind::Fixed => "fixed",
            ManifestColumnKind::VarOffset => "varoff",
            ManifestColumnKind::VarBlob => "varblob",
        }
    }

    fn parse(token: &str) -> Result<Self> {
        match token {
            "fixed" => Ok(ManifestColumnKind::Fixed),
            "varoff" => Ok(ManifestColumnKind::VarOffset),
            "varblob" => Ok(ManifestColumnKind::VarBlob),
            other => Err(corrupt(format!(
                "bad column kind {other:?} (expected fixed|varoff|varblob)"
            ))),
        }
    }
}

/// One `col=` line: a column file's certified length and CRC-32C, in
/// schema order (variable-blob pairs are separate lines, §4.1).
/// `name` is the on-disk FILE name (encoded stem; for a compressed
/// column the `.cz` container name) for every kind — never the
/// logical column name (#576/#577) — so manifest and `.checksums`
/// lookups key on the same typed domain.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestColumn {
    /// On-disk file name of this column file (encoded).
    pub name: crate::types::FileStem,
    /// Storage kind of the file.
    pub kind: ManifestColumnKind,
    /// Certified byte length of the column file at cut length (for a
    /// compressed generation: the `.cz` container length).
    pub len: u64,
    /// CRC-32C over those bytes.
    pub crc: u32,
}

/// One overlay pointer as certified by the manifest (§4.1
/// `deleted=`/`updated=` lines): the exact pointer-file bytes plus the
/// payload (bitmap/patch) length and CRC they name, so recovery can
/// restore the pointer file exactly (§5.2 step 3).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManifestOverlay {
    /// Transaction that produced the overlay.
    pub txid: u64,
    /// Generation binding (`gen-000003`, or `-` for legacy gen 0).
    pub gen_name: String,
    /// Scan universe bound recorded in the pointer.
    pub snapshot_end: u64,
    /// Exact bytes of the `.deleted`/`.updated` pointer file.
    pub pointer_bytes: Vec<u8>,
    /// Byte length of the bitmap/patch payload (0 = whole-partition).
    pub payload_len: u64,
    /// CRC-32C of the bitmap/patch payload.
    pub payload_crc: u32,
}

/// `<partition-root>/.manifest`: the one durable per-partition record
/// (§3/§4.1). `lsn` is the load-bearing field: the highest seq such
/// that every record ≤ lsn touching this partition is reflected in
/// the named generation and overlays, those bytes were fsynced before
/// the rename, and no record in (lsn, …] is reflected.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionManifest {
    /// Table name (current name; identity is `table_id`+`lineage`).
    pub table: String,
    /// Stable table id.
    pub table_id: u64,
    /// Table lineage token (hex-encoded on the wire; may be empty).
    pub lineage: String,
    /// `name_epoch` seq at table creation (the §5.3 identity pin).
    pub name_epoch_seq: u64,
    /// On-disk format this record was written under; must equal
    /// [`DISK_FORMAT_VERSION`] to be read.
    pub disk_format: u32,
    /// Partition date (`YYYY.MM.DD` directory).
    pub date: Date,
    /// Highest seq fully reflected in this partition (see type docs).
    pub lsn: u64,
    /// Term of the record at `lsn` (Raft term, or the node term).
    pub lsn_term: u64,
    /// Live or removed.
    pub state: ManifestState,
    /// Named generation (`gen-NNNNNN`), or `None` (`-`) before any
    /// generation exists.
    pub generation: Option<String>,
    /// Schema version of the named generation.
    pub schema_version: u64,
    /// CRC-32C over the `.schema` file bytes.
    pub schema_crc: u32,
    /// Cluster-by column name, or `None` (`-`).
    pub cluster_col: Option<String>,
    /// CRC-32C over the `.attrs` content.
    pub attrs_crc: u32,
    /// Layout descriptor of the named generation (§4.6 fields,
    /// flattened on the wire).
    pub layout: LayoutDesc,
    /// Physical rows in `generation` at cut length.
    pub rows: u64,
    /// Closed (sealed) flag.
    pub closed: bool,
    /// Hot-root symbol dictionary watermark: byte length of the first
    /// `sym_len` bytes of the **hot** `<data-root>/sym` (never a
    /// tier-root dictionary, §4.1 #415).
    pub sym_len: u64,
    /// CRC-32C over those first `sym_len` hot-dictionary bytes.
    pub sym_crc: u32,
    /// `.attrs` `sorted <col> <0|1>` flag set (embedded #415: recovery
    /// rebuilds a missing/torn `.attrs` from these fields).
    pub sorted_attrs: BTreeMap<String, bool>,
    /// `.attrs` `grouped <col> <0|1>` flag set (embedded #415).
    pub grouped_attrs: BTreeMap<String, bool>,
    /// Per-column certified lengths/CRCs, schema order.
    pub columns: Vec<ManifestColumn>,
    /// Certified `.deleted` overlay pointer + payload pin, if any.
    pub deleted: Option<ManifestOverlay>,
    /// Certified `.updated` overlay pointer + payload pin, if any.
    pub updated: Option<ManifestOverlay>,
}

/// One per-date partition removal in a [`TableDurableRecord`] (§5.3):
/// pieces for `date` with seq < `lsn` are dead; the removing record
/// itself has seq == `lsn` and is redone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct PartitionRemoval {
    /// Removed partition date.
    pub date: Date,
    /// Removal seq for that date.
    pub lsn: u64,
}

/// `<data-root>/<table>.durable`: the per-table removal record (§5.3).
/// It only fences resurrection after TRUNCATE / partition removal; it
/// is not a position source for live data.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableDurableRecord {
    /// Table name (current name; identity is `table_id`+`lineage`).
    pub table: String,
    /// Stable table id.
    pub table_id: u64,
    /// Table lineage token (hex-encoded on the wire; may be empty).
    pub lineage: String,
    /// `name_epoch` seq at table creation.
    pub name_epoch_seq: u64,
    /// On-disk format this record was written under; must equal
    /// [`DISK_FORMAT_VERSION`] to be read.
    pub disk_format: u32,
    /// Whole-table removal seq (0 = no whole-table removal yet).
    pub removal_lsn: u64,
    /// Chronological partition-removal **log** (#415 A3): append-only,
    /// `lsn` strictly increasing, dates may repeat (remove → recreate →
    /// remove again). GC rule in §5.3 (`wal.first_seq > lsn`).
    pub removals: Vec<PartitionRemoval>,
    /// #400 manifest-backed coverage (§5.3): highest seq such that
    /// every record ≤ it touching this table is reflected in a live
    /// partition manifest or fenced by a removal floor; 0 = none.
    pub coverage_lsn: u64,
}

fn corrupt(what: String) -> Error {
    Error::CorruptColumnFile(format!("manifest: {what}"))
}

fn unsupported_version(what: String) -> Error {
    Error::UnsupportedFormat(what)
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

fn hex_decode(token: &str, what: &str) -> Result<Vec<u8>> {
    if !token.len().is_multiple_of(2)
        || !token
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(corrupt(format!(
            "bad {what} hex {token:?} (expected even-length lowercase hex)"
        )));
    }
    let mut out = Vec::with_capacity(token.len() / 2);
    let bytes = token.as_bytes();
    for pair in bytes.as_chunks::<2>().0 {
        let hi = (pair[0] as char).to_digit(16).expect("checked hex");
        let lo = (pair[1] as char).to_digit(16).expect("checked hex");
        out.push((hi * 16 + lo) as u8);
    }
    Ok(out)
}

fn hex_to_utf8(token: &str, what: &str) -> Result<String> {
    let bytes = hex_decode(token, what)?;
    String::from_utf8(bytes).map_err(|_| corrupt(format!("{what} hex is not valid UTF-8")))
}

fn parse_u64(token: &str, what: &str) -> Result<u64> {
    if token.is_empty() || !token.bytes().all(|b| b.is_ascii_digit()) {
        return Err(corrupt(format!("bad {what} field {token:?}")));
    }
    token
        .parse::<u64>()
        .map_err(|_| corrupt(format!("bad {what} field {token:?}")))
}

fn parse_u32(token: &str, what: &str) -> Result<u32> {
    if token.is_empty() || !token.bytes().all(|b| b.is_ascii_digit()) {
        return Err(corrupt(format!("bad {what} field {token:?}")));
    }
    token
        .parse::<u32>()
        .map_err(|_| corrupt(format!("bad {what} field {token:?}")))
}

fn parse_crc(token: &str, what: &str) -> Result<u32> {
    if token.len() != 8
        || !token
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        return Err(corrupt(format!(
            "bad {what} CRC {token:?} (expected 8 lowercase hex digits)"
        )));
    }
    u32::from_str_radix(token, 16).map_err(|_| corrupt(format!("bad {what} CRC {token:?}")))
}

fn check_disk_format(found: u32, what: &str) -> Result<()> {
    if found != DISK_FORMAT_VERSION {
        return Err(unsupported_version(format!(
            "{what} declares disk_format={found} (this build requires format \
             version {DISK_FORMAT_VERSION} exactly; older data directories \
             are not converted — recreate the directory with this build, \
             and stop every node / upgrade all binaries on a mismatch)"
        )));
    }
    Ok(())
}

fn check_name(name: &str, what: &str) -> Result<()> {
    if name.is_empty() || name.contains('\0') {
        return Err(corrupt(format!("{what} name is empty or contains NUL")));
    }
    Ok(())
}

fn check_lineage(lineage: &str) -> Result<()> {
    // Empty lineage is canonical (fresh/unset identity token).
    if lineage.contains('\0') {
        return Err(corrupt("lineage contains NUL".to_string()));
    }
    Ok(())
}

fn nth_line<'a>(lines: &[&'a str], idx: &mut usize) -> Result<&'a str> {
    let line = lines
        .get(*idx)
        .copied()
        .ok_or_else(|| corrupt("record ends early".to_string()))?;
    *idx += 1;
    Ok(line)
}

fn check_gen_name(name: &str, what: &str) -> Result<()> {
    if name != LEGACY_GEN_NAME && !is_generation_name(name) {
        return Err(corrupt(format!(
            "bad {what} {name:?} (expected `-` or gen-<digits>)"
        )));
    }
    Ok(())
}

/// Split a record into (body lines, lines before the CRC trailer)
/// after verifying the trailer: the file must end with
/// `crc=<8hex>\n`, the CRC covers every preceding byte, and there is
/// nothing after the trailer (torn/zero-filled tails are refused).
fn split_and_verify_trailer<'a>(text: &'a str, bytes: &[u8], what: &str) -> Result<Vec<&'a str>> {
    if bytes.is_empty() {
        return Err(corrupt(format!("{what} is empty (truncated)")));
    }
    if bytes.len() > MAX_RECORD_BYTES {
        return Err(corrupt(format!(
            "{what} is {} bytes (limit {MAX_RECORD_BYTES})",
            bytes.len()
        )));
    }
    if !bytes.ends_with(b"\n") {
        return Err(corrupt(format!(
            "{what} does not end with a newline (truncated or torn)"
        )));
    }
    if text.contains('\r') {
        return Err(corrupt(format!("{what} contains CR (non-canonical)")));
    }
    let mut lines: Vec<&str> = text[..text.len() - 1].split('\n').collect();
    let trailer = match lines.last() {
        Some(line) => *line,
        None => return Err(corrupt(format!("{what} has no CRC trailer"))),
    };
    let stored = trailer
        .strip_prefix("crc=")
        .ok_or_else(|| corrupt(format!("{what} last line is not a CRC trailer")))?;
    let stored_crc = parse_crc(stored, "trailer")?;
    let prefix_len = bytes.len() - (trailer.len() + 1);
    let computed = crc32c(&bytes[..prefix_len]);
    if computed != stored_crc {
        return Err(corrupt(format!(
            "{what} CRC trailer {stored_crc:08x} != computed {computed:08x} \
             (corrupt, torn or bit-flipped)"
        )));
    }
    lines.pop();
    Ok(lines)
}

fn check_header(lines: &[&str], expected: &str, what: &str) -> Result<()> {
    match lines.first() {
        Some(line) if *line == expected => Ok(()),
        Some(line) => Err(unsupported_version(format!(
            "{what} header {line:?} (this build reads only {expected:?}; \
             stop every node / upgrade all binaries on a mismatch)"
        ))),
        None => Err(corrupt(format!("{what} has no header line"))),
    }
}

/// Field cursor over `key=value key=value ...` lines: each expected
/// token must appear in order as `expected=<value>`.
struct Fields<'a> {
    tokens: std::str::Split<'a, char>,
    line: &'a str,
}

impl<'a> Fields<'a> {
    fn new(line: &'a str, what: &str) -> Result<Self> {
        if line.split_whitespace().count() == 0 || line.split(' ').any(|t| t.is_empty()) {
            return Err(corrupt(format!("{what} line {line:?} is malformed")));
        }
        Ok(Fields {
            tokens: line.split(' '),
            line,
        })
    }

    fn take(&mut self, key: &str) -> Result<&'a str> {
        let token = self
            .tokens
            .next()
            .ok_or_else(|| corrupt(format!("missing {key}= in {:?}", self.line)))?;
        token
            .strip_prefix(&format!("{key}="))
            .ok_or_else(|| corrupt(format!("expected {key}= in {:?}", self.line)))
    }

    fn finish(&mut self) -> Result<()> {
        if self.tokens.next().is_some() {
            return Err(corrupt(format!("trailing fields in {:?}", self.line)));
        }
        Ok(())
    }
}

fn overlay_line(prefix: &str, overlay: &ManifestOverlay) -> String {
    format!(
        "{prefix}={} {} {} {} {} {:08x}",
        overlay.txid,
        overlay.gen_name,
        overlay.snapshot_end,
        hex_encode(&overlay.pointer_bytes),
        overlay.payload_len,
        overlay.payload_crc
    )
}

fn parse_overlay(line: &str, prefix: &str) -> Result<Option<ManifestOverlay>> {
    let rest = line
        .strip_prefix(&format!("{prefix}="))
        .ok_or_else(|| corrupt(format!("expected {prefix}= line, got {line:?}")))?;
    if rest == "none" {
        return Ok(None);
    }
    let mut fields = Fields::new(line, prefix)?;
    let first = fields.take(prefix)?;
    let txid = parse_u64(first, "txid")?;
    let gen_name = fields
        .tokens
        .next()
        .ok_or_else(|| corrupt(format!("{prefix} line missing gen binding")))?
        .to_string();
    check_gen_name(&gen_name, "overlay gen_name")?;
    let snapshot_end = parse_u64(
        fields
            .tokens
            .next()
            .ok_or_else(|| corrupt(format!("{prefix} line missing snapshot_end")))?,
        "snapshot_end",
    )?;
    let pointer_token = fields
        .tokens
        .next()
        .ok_or_else(|| corrupt(format!("{prefix} line missing pointer bytes")))?;
    let pointer_bytes = hex_decode(pointer_token, "overlay pointer")?;
    if pointer_bytes.is_empty() || pointer_bytes.len() > MAX_OVERLAY_POINTER_BYTES {
        return Err(corrupt(format!(
            "{prefix} pointer bytes length {} out of range",
            pointer_bytes.len()
        )));
    }
    let payload_len = parse_u64(
        fields
            .tokens
            .next()
            .ok_or_else(|| corrupt(format!("{prefix} line missing payload len")))?,
        "payload_len",
    )?;
    let payload_crc = parse_crc(
        fields
            .tokens
            .next()
            .ok_or_else(|| corrupt(format!("{prefix} line missing payload crc")))?,
        "payload",
    )?;
    fields.finish()?;
    Ok(Some(ManifestOverlay {
        txid,
        gen_name,
        snapshot_end,
        pointer_bytes,
        payload_len,
        payload_crc,
    }))
}

/// Cross-check one certified overlay against its pointer bytes and
/// the manifest context (#415 A2): the recorded pointer file must
/// parse and agree with every overlay field, the manifest layout and
/// the named generation.
fn validate_overlay(
    overlay: &ManifestOverlay,
    deleted: bool,
    generation: Option<&str>,
    layout: &LayoutDesc,
    rows: u64,
) -> Result<()> {
    let kind = if deleted { "deleted" } else { "updated" };
    check_gen_name(&overlay.gen_name, "overlay gen_name")?;
    if overlay.pointer_bytes.is_empty() || overlay.pointer_bytes.len() > MAX_OVERLAY_POINTER_BYTES {
        return Err(corrupt(format!(
            "{kind} overlay pointer bytes length {} out of range",
            overlay.pointer_bytes.len()
        )));
    }
    let expected_gen = generation.unwrap_or(LEGACY_GEN_NAME);
    if overlay.gen_name != expected_gen {
        return Err(corrupt(format!(
            "{kind} overlay gen binding {:?} != manifest generation {expected_gen:?}",
            overlay.gen_name
        )));
    }
    if overlay.snapshot_end > rows {
        return Err(corrupt(format!(
            "{kind} overlay snapshot_end {} exceeds manifest rows {rows}",
            overlay.snapshot_end
        )));
    }
    let text = std::str::from_utf8(&overlay.pointer_bytes)
        .map_err(|_| corrupt(format!("{kind} overlay pointer bytes are not valid UTF-8")))?;
    if deleted {
        let ptr = DeletedPointer::parse_line(text)
            .map_err(|e| corrupt(format!("{kind} overlay pointer bytes do not parse: {e}")))?;
        if ptr.txid != overlay.txid
            || ptr.gen_name != overlay.gen_name
            || ptr.snapshot_end != overlay.snapshot_end
            || ptr.bitmap_len != overlay.payload_len
            || ptr.crc32c != overlay.payload_crc
        {
            return Err(corrupt(format!(
                "deleted overlay fields disagree with pointer bytes \
                 (txid={} gen={:?} snapshot_end={} bitmap_len={} crc={:08x})",
                ptr.txid, ptr.gen_name, ptr.snapshot_end, ptr.bitmap_len, ptr.crc32c
            )));
        }
        if ptr.layout != *layout {
            return Err(corrupt(
                "deleted overlay pointer layout != manifest layout".to_string(),
            ));
        }
    } else {
        let ptr = UpdatedPointer::parse_line(text)
            .map_err(|e| corrupt(format!("{kind} overlay pointer bytes do not parse: {e}")))?;
        if ptr.txid != overlay.txid
            || ptr.gen_name != overlay.gen_name
            || ptr.snapshot_end != overlay.snapshot_end
            || ptr.file_len != overlay.payload_len
            || ptr.crc32c != overlay.payload_crc
        {
            return Err(corrupt(format!(
                "updated overlay fields disagree with pointer bytes \
                 (txid={} gen={:?} snapshot_end={} file_len={} crc={:08x})",
                ptr.txid, ptr.gen_name, ptr.snapshot_end, ptr.file_len, ptr.crc32c
            )));
        }
        if ptr.layout != *layout {
            return Err(corrupt(
                "updated overlay pointer layout != manifest layout".to_string(),
            ));
        }
    }
    Ok(())
}

impl PartitionManifest {
    /// Validate cross-field invariants (called on both write and read).
    /// A record this build refuses to read must also be refused at
    /// encode time — `write_atomic` can never publish unreadable
    /// bytes (#416 A1).
    pub fn validate(&self) -> Result<()> {
        check_disk_format(self.disk_format, "partition manifest")?;
        check_name(&self.table, "table")?;
        check_lineage(&self.lineage)?;
        if let Some(gen) = &self.generation {
            if gen == LEGACY_GEN_NAME || !is_generation_name(gen) {
                return Err(corrupt(format!(
                    "bad generation {gen:?} (expected gen-<digits>; `-` encodes none)"
                )));
            }
        }
        if let Some(col) = &self.cluster_col {
            check_name(col, "cluster_col")?;
        }
        if self.closed && self.generation.is_none() {
            return Err(corrupt("closed=1 requires a named generation".to_string()));
        }
        if self.state == ManifestState::Removed
            && (self.rows != 0 || self.deleted.is_some() || self.updated.is_some())
        {
            return Err(corrupt(
                "state=removed requires rows=0 and no overlays".to_string(),
            ));
        }
        if self.layout.body_rows == 0 && (self.layout.parted_crc != 0 || self.layout.body_crc != 0)
        {
            return Err(corrupt(
                "unsealed layout (body_rows=0) requires parted_crc=body_crc=0".to_string(),
            ));
        }
        if self.columns.len() > MAX_COLUMNS {
            return Err(corrupt("too many column lines".to_string()));
        }
        let raw_generation = self.layout.codec_crc == 0;
        let mut seen: Vec<&str> = Vec::with_capacity(self.columns.len());
        for col in &self.columns {
            check_name(col.name.as_str(), "column")?;
            if seen.contains(&col.name.as_str()) {
                return Err(corrupt(format!("duplicate column line {:?}", col.name)));
            }
            seen.push(col.name.as_str());
            if raw_generation && col.kind == ManifestColumnKind::VarOffset {
                let expected = (self.rows.checked_add(1).and_then(|r| r.checked_mul(8)))
                    .ok_or_else(|| corrupt("varoff length overflow".to_string()))?;
                if col.len != expected {
                    return Err(corrupt(format!(
                        "varoff column {:?} len {} != 8*(rows+1)={expected}",
                        col.name, col.len
                    )));
                }
            }
        }
        // attrs_crc must be the CRC of the canonical `.attrs` rendering
        // of the embedded flag fields (#415): the writer renders
        // `.attrs` first (format_attrs_full) and stores its CRC here, so
        // recovery can verify — or rebuild — the file from the manifest.
        let rendered = crate::attributes::format_attrs_full(
            &self.sorted_attrs,
            &self.grouped_attrs,
            self.cluster_col.as_deref(),
        );
        if crc32c(rendered.as_bytes()) != self.attrs_crc {
            return Err(corrupt(
                "attrs_crc does not match the canonical .attrs rendering of the embedded flags"
                    .to_string(),
            ));
        }
        for (what, flags) in [
            ("sorted", &self.sorted_attrs),
            ("grouped", &self.grouped_attrs),
        ] {
            for name in flags.keys() {
                check_name(name, what)?;
                if !seen.contains(&crate::types::column_file_name(name).as_str()) {
                    return Err(corrupt(format!(
                        "{what} flag names {:?}, which is not a manifest column",
                        name
                    )));
                }
            }
        }
        if let Some(overlay) = &self.deleted {
            validate_overlay(
                overlay,
                true,
                self.generation.as_deref(),
                &self.layout,
                self.rows,
            )?;
        }
        if let Some(overlay) = &self.updated {
            validate_overlay(
                overlay,
                false,
                self.generation.as_deref(),
                &self.layout,
                self.rows,
            )?;
        }
        Ok(())
    }

    /// Verify the partition path names match this manifest (#415
    /// §5.2 step 2): `<...>/<date>/<table>` must be the last two
    /// components of `partition_root`.
    pub fn verify_partition_path(&self, partition_root: &Path) -> Result<()> {
        let table_ok = partition_root
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n == self.table);
        let date_ok = partition_root
            .parent()
            .and_then(|p| p.file_name())
            .and_then(|n| n.to_str())
            .is_some_and(|n| n == self.date.to_string());
        if !table_ok || !date_ok {
            return Err(corrupt(format!(
                "partition path {:?} does not match manifest date={} table={:?}",
                partition_root.display(),
                self.date,
                self.table
            )));
        }
        Ok(())
    }

    /// Canonical text form, CRC trailer included (validates first).
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let mut out = String::new();
        out.push_str(PARTITION_MANIFEST_HEADER);
        out.push('\n');
        out.push_str(&format!(
            "table={} table_id={} lineage={} name_epoch_seq={}\n",
            hex_encode(self.table.as_bytes()),
            self.table_id,
            hex_encode(self.lineage.as_bytes()),
            self.name_epoch_seq
        ));
        out.push_str(&format!("disk_format={}\n", self.disk_format));
        out.push_str(&format!("date={}\n", self.date));
        out.push_str(&format!("lsn={} lsn_term={}\n", self.lsn, self.lsn_term));
        out.push_str(&format!("state={}\n", self.state.as_str()));
        out.push_str(&format!(
            "generation={}\n",
            self.generation.as_deref().unwrap_or(LEGACY_GEN_NAME)
        ));
        out.push_str(&format!(
            "schema_version={} schema_crc={:08x} cluster_col={} attrs_crc={:08x}\n",
            self.schema_version,
            self.schema_crc,
            match &self.cluster_col {
                Some(col) => hex_encode(col.as_bytes()),
                None => LEGACY_GEN_NAME.to_string(),
            },
            self.attrs_crc
        ));
        out.push_str(&format!(
            "layout_epoch={} body_rows={} parted_crc={:08x} body_crc={:08x} codec_crc={:08x}\n",
            self.layout.epoch,
            self.layout.body_rows,
            self.layout.parted_crc,
            self.layout.body_crc,
            self.layout.codec_crc
        ));
        out.push_str(&format!("rows={}\n", self.rows));
        out.push_str(&format!("closed={}\n", if self.closed { 1 } else { 0 }));
        out.push_str(&format!(
            "sym_len={} sym_crc={:08x}\n",
            self.sym_len, self.sym_crc
        ));
        for (name, on) in &self.sorted_attrs {
            out.push_str(&format!(
                "sorted={}={}\n",
                hex_encode(name.as_bytes()),
                if *on { 1 } else { 0 }
            ));
        }
        for (name, on) in &self.grouped_attrs {
            out.push_str(&format!(
                "grouped={}={}\n",
                hex_encode(name.as_bytes()),
                if *on { 1 } else { 0 }
            ));
        }
        for col in &self.columns {
            out.push_str(&format!(
                "col={} kind={} len={} crc={:08x}\n",
                hex_encode(col.name.as_str().as_bytes()),
                col.kind.as_str(),
                col.len,
                col.crc
            ));
        }
        match &self.deleted {
            None => out.push_str("deleted=none\n"),
            Some(overlay) => {
                out.push_str(&overlay_line("deleted", overlay));
                out.push('\n');
            }
        }
        match &self.updated {
            None => out.push_str("updated=none\n"),
            Some(overlay) => {
                out.push_str(&overlay_line("updated", overlay));
                out.push('\n');
            }
        }
        let crc = crc32c(out.as_bytes());
        out.push_str(&format!("crc={crc:08x}\n"));
        Ok(out.into_bytes())
    }

    /// Strict parse: canonical form only (re-encoding must reproduce
    /// the input byte for byte), CRC trailer verified, nothing may
    /// follow the trailer.
    pub fn parse_bytes(bytes: &[u8]) -> Result<Self> {
        let text = std::str::from_utf8(bytes)
            .map_err(|_| corrupt("partition manifest is not valid UTF-8".to_string()))?;
        let lines = split_and_verify_trailer(text, bytes, "partition manifest")?;
        check_header(&lines, PARTITION_MANIFEST_HEADER, "partition manifest")?;
        // Fixed lines come first, in order; `col=` lines follow.
        let mut idx = 1usize;
        let mut f = Fields::new(nth_line(&lines, &mut idx)?, "table")?;
        let table = hex_to_utf8(f.take("table")?, "table")?;
        let table_id = parse_u64(f.take("table_id")?, "table_id")?;
        let lineage = hex_to_utf8(f.take("lineage")?, "lineage")?;
        let name_epoch_seq = parse_u64(f.take("name_epoch_seq")?, "name_epoch_seq")?;
        f.finish()?;

        let mut f = Fields::new(nth_line(&lines, &mut idx)?, "disk_format")?;
        let disk_format = parse_u32(f.take("disk_format")?, "disk_format")?;
        f.finish()?;
        check_disk_format(disk_format, "partition manifest")?;

        let mut f = Fields::new(nth_line(&lines, &mut idx)?, "date")?;
        let date = Date::parse(f.take("date")?).map_err(|e| match e {
            Error::InvalidDate(_) => corrupt("bad date in partition manifest".to_string()),
            other => other,
        })?;
        f.finish()?;

        let mut f = Fields::new(nth_line(&lines, &mut idx)?, "lsn")?;
        let lsn = parse_u64(f.take("lsn")?, "lsn")?;
        let lsn_term = parse_u64(f.take("lsn_term")?, "lsn_term")?;
        f.finish()?;

        let mut f = Fields::new(nth_line(&lines, &mut idx)?, "state")?;
        let state = ManifestState::parse(f.take("state")?)?;
        f.finish()?;

        let mut f = Fields::new(nth_line(&lines, &mut idx)?, "generation")?;
        let generation_token = f.take("generation")?;
        let generation = if generation_token == LEGACY_GEN_NAME {
            None
        } else {
            Some(generation_token.to_string())
        };
        f.finish()?;

        let mut f = Fields::new(nth_line(&lines, &mut idx)?, "schema")?;
        let schema_version = parse_u64(f.take("schema_version")?, "schema_version")?;
        let schema_crc = parse_crc(f.take("schema_crc")?, "schema")?;
        let cluster_token = f.take("cluster_col")?;
        let cluster_col = if cluster_token == LEGACY_GEN_NAME {
            None
        } else {
            Some(hex_to_utf8(cluster_token, "cluster_col")?)
        };
        let attrs_crc = parse_crc(f.take("attrs_crc")?, "attrs")?;
        f.finish()?;

        let mut f = Fields::new(nth_line(&lines, &mut idx)?, "layout")?;
        let layout = LayoutDesc {
            epoch: parse_u64(f.take("layout_epoch")?, "layout_epoch")?,
            body_rows: parse_u64(f.take("body_rows")?, "body_rows")?,
            parted_crc: parse_crc(f.take("parted_crc")?, "parted")?,
            body_crc: parse_crc(f.take("body_crc")?, "body")?,
            codec_crc: parse_crc(f.take("codec_crc")?, "codec")?,
        };
        f.finish()?;

        let mut f = Fields::new(nth_line(&lines, &mut idx)?, "rows")?;
        let rows = parse_u64(f.take("rows")?, "rows")?;
        f.finish()?;

        let mut f = Fields::new(nth_line(&lines, &mut idx)?, "closed")?;
        let closed = match f.take("closed")? {
            "0" => false,
            "1" => true,
            other => return Err(corrupt(format!("bad closed flag {other:?}"))),
        };
        f.finish()?;

        let mut f = Fields::new(nth_line(&lines, &mut idx)?, "sym")?;
        let sym_len = parse_u64(f.take("sym_len")?, "sym_len")?;
        let sym_crc = parse_crc(f.take("sym_crc")?, "sym")?;
        f.finish()?;

        let mut sorted_attrs = BTreeMap::new();
        while lines
            .get(idx)
            .is_some_and(|line| line.starts_with("sorted="))
        {
            let line = lines[idx];
            idx += 1;
            let mut f = Fields::new(line, "sorted")?;
            let token = f.take("sorted")?;
            f.finish()?;
            let (name_token, flag) = token
                .split_once('=')
                .ok_or_else(|| corrupt(format!("bad sorted flag line {line:?}")))?;
            let name = hex_to_utf8(name_token, "sorted column")?;
            let on = match flag {
                "0" => false,
                "1" => true,
                other => return Err(corrupt(format!("bad sorted flag {other:?}"))),
            };
            if sorted_attrs.insert(name.clone(), on).is_some() {
                return Err(corrupt(format!("duplicate sorted flag for {name:?}")));
            }
        }
        let mut grouped_attrs = BTreeMap::new();
        while lines
            .get(idx)
            .is_some_and(|line| line.starts_with("grouped="))
        {
            let line = lines[idx];
            idx += 1;
            let mut f = Fields::new(line, "grouped")?;
            let token = f.take("grouped")?;
            f.finish()?;
            let (name_token, flag) = token
                .split_once('=')
                .ok_or_else(|| corrupt(format!("bad grouped flag line {line:?}")))?;
            let name = hex_to_utf8(name_token, "grouped column")?;
            let on = match flag {
                "0" => false,
                "1" => true,
                other => return Err(corrupt(format!("bad grouped flag {other:?}"))),
            };
            if grouped_attrs.insert(name.clone(), on).is_some() {
                return Err(corrupt(format!("duplicate grouped flag for {name:?}")));
            }
        }

        let mut columns = Vec::new();
        while lines.get(idx).is_some_and(|line| line.starts_with("col=")) {
            let line = lines[idx];
            idx += 1;
            if columns.len() >= MAX_COLUMNS {
                return Err(corrupt("too many column lines".to_string()));
            }
            let mut f = Fields::new(line, "col")?;
            let name = hex_to_utf8(f.take("col")?, "column")?;
            let kind = ManifestColumnKind::parse(f.take("kind")?)?;
            let len = parse_u64(f.take("len")?, "len")?;
            let crc = parse_crc(f.take("crc")?, "column")?;
            f.finish()?;
            columns.push(ManifestColumn {
                name: crate::types::FileStem::from_encoded(&name),
                kind,
                len,
                crc,
            });
        }
        let deleted = parse_overlay(nth_line(&lines, &mut idx)?, "deleted")?;
        let updated = parse_overlay(nth_line(&lines, &mut idx)?, "updated")?;
        if idx != lines.len() {
            return Err(corrupt(
                "partition manifest has trailing lines after `updated=`".to_string(),
            ));
        }

        let manifest = PartitionManifest {
            table,
            table_id,
            lineage,
            name_epoch_seq,
            disk_format,
            date,
            lsn,
            lsn_term,
            state,
            generation,
            schema_version,
            schema_crc,
            cluster_col,
            attrs_crc,
            layout,
            rows,
            closed,
            sym_len,
            sym_crc,
            sorted_attrs,
            grouped_attrs,
            columns,
            deleted,
            updated,
        };
        manifest.validate()?;
        if manifest.to_bytes()? != bytes {
            return Err(corrupt(
                "partition manifest is not in canonical form".to_string(),
            ));
        }
        Ok(manifest)
    }

    /// Read `<partition_root>/.manifest`; `Ok(None)` when absent.
    pub fn read_from(partition_root: &Path) -> Result<Option<Self>> {
        match fs::read(partition_root.join(PARTITION_MANIFEST_FILE)) {
            Ok(bytes) => Ok(Some(Self::parse_bytes(&bytes)?)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Error::Io(e)),
        }
    }

    /// Atomically write `<partition_root>/.manifest` (temp + fsync +
    /// rename + dir fsync). The rename is the publish commit point.
    pub fn write_atomic(&self, partition_root: &Path) -> Result<()> {
        let bytes = self.to_bytes()?;
        write_atomic_file(partition_root, PARTITION_MANIFEST_FILE, &bytes)
    }
}

impl TableDurableRecord {
    /// File name of the table's durable record in the data root.
    pub fn file_name_for_table(table: &str) -> String {
        format!("{}.durable", crate::types::column_file_name(table))
    }

    /// Validate cross-field invariants (called on both write and read).
    /// `disk_format` is refused at encode too (#416 A1): a record this
    /// build refuses to read is never written.
    pub fn validate(&self) -> Result<()> {
        check_disk_format(self.disk_format, "table durable record")?;
        check_name(&self.table, "table")?;
        check_lineage(&self.lineage)?;
        // Chronological log (#415 A3): removal seqs strictly increase
        // in log order; dates may repeat.
        let mut prev_lsn: Option<u64> = None;
        for removal in &self.removals {
            if removal.lsn == 0 {
                return Err(corrupt("removal lsn must be >= 1".to_string()));
            }
            if prev_lsn.is_some_and(|p| removal.lsn <= p) {
                return Err(corrupt(
                    "removals log lsn is not strictly increasing".to_string(),
                ));
            }
            prev_lsn = Some(removal.lsn);
        }
        Ok(())
    }

    /// Verify this record belongs to the expected table incarnation
    /// (#415): `table_id`/`lineage`/`name_epoch_seq` must match the
    /// catalog identity. A mismatch is a stale record from a dropped
    /// incarnation — the caller discards it (treats it as absent),
    /// never uses it to fence the new table.
    pub fn verify_identity(&self, table_id: u64, lineage: &str, name_epoch_seq: u64) -> Result<()> {
        if self.table_id != table_id
            || self.lineage != lineage
            || self.name_epoch_seq != name_epoch_seq
        {
            return Err(corrupt(format!(
                "table durable record is stale: (table_id={}, lineage={:?}, \
                 name_epoch_seq={}) != catalog (table_id={table_id}, \
                 lineage={lineage:?}, name_epoch_seq={name_epoch_seq})",
                self.table_id, self.lineage, self.name_epoch_seq
            )));
        }
        Ok(())
    }

    /// Removal floor for `date` (§5.3): pieces with seq < the returned
    /// value are dead for that date (0 = nothing fenced). The floor is
    /// the max of the whole-table removal and every removal-log entry
    /// for `date` (repeat dates: the latest entry dominates).
    pub fn floor_for(&self, date: Date) -> u64 {
        let per_date = self
            .removals
            .iter()
            .filter(|r| r.date == date)
            .map(|r| r.lsn)
            .max()
            .unwrap_or(0);
        self.removal_lsn.max(per_date)
    }

    /// Canonical text form, CRC trailer included (validates first).
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        self.validate()?;
        let mut out = String::new();
        out.push_str(TABLE_DURABLE_HEADER);
        out.push('\n');
        out.push_str(&format!(
            "table={} table_id={} lineage={} name_epoch_seq={}\n",
            hex_encode(self.table.as_bytes()),
            self.table_id,
            hex_encode(self.lineage.as_bytes()),
            self.name_epoch_seq
        ));
        out.push_str(&format!("disk_format={}\n", self.disk_format));
        out.push_str(&format!("removal_lsn={}\n", self.removal_lsn));
        if self.removals.is_empty() {
            out.push_str("removals=none\n");
        } else {
            let entries: Vec<String> = self
                .removals
                .iter()
                .map(|r| format!("{}:{}", r.date, r.lsn))
                .collect();
            out.push_str(&format!("removals={}\n", entries.join(",")));
        }
        out.push_str(&format!("coverage_lsn={}\n", self.coverage_lsn));
        let crc = crc32c(out.as_bytes());
        out.push_str(&format!("crc={crc:08x}\n"));
        Ok(out.into_bytes())
    }

    /// Strict parse (see [`PartitionManifest::parse_bytes`]).
    pub fn parse_bytes(bytes: &[u8]) -> Result<Self> {
        let text = std::str::from_utf8(bytes)
            .map_err(|_| corrupt("table durable record is not valid UTF-8".to_string()))?;
        let lines = split_and_verify_trailer(text, bytes, "table durable record")?;
        check_header(&lines, TABLE_DURABLE_HEADER, "table durable record")?;
        if lines.len() != 6 {
            return Err(corrupt(format!(
                "table durable record has {} body lines (expected 6)",
                lines.len()
            )));
        }
        let mut f = Fields::new(lines[1], "table")?;
        let table = hex_to_utf8(f.take("table")?, "table")?;
        let table_id = parse_u64(f.take("table_id")?, "table_id")?;
        let lineage = hex_to_utf8(f.take("lineage")?, "lineage")?;
        let name_epoch_seq = parse_u64(f.take("name_epoch_seq")?, "name_epoch_seq")?;
        f.finish()?;

        let mut f = Fields::new(lines[2], "disk_format")?;
        let disk_format = parse_u32(f.take("disk_format")?, "disk_format")?;
        f.finish()?;
        check_disk_format(disk_format, "table durable record")?;

        let mut f = Fields::new(lines[3], "removal_lsn")?;
        let removal_lsn = parse_u64(f.take("removal_lsn")?, "removal_lsn")?;
        f.finish()?;

        let mut f = Fields::new(lines[4], "removals")?;
        let removals_token = f.take("removals")?;
        f.finish()?;
        let mut removals = Vec::new();
        if removals_token != "none" {
            for entry in removals_token.split(',') {
                let (date_text, lsn_text) = entry.split_once(':').ok_or_else(|| {
                    corrupt(format!(
                        "bad removals entry {entry:?} (expected <date>:<lsn>)"
                    ))
                })?;
                let date = Date::parse(date_text)
                    .map_err(|_| corrupt(format!("bad removals date {date_text:?}")))?;
                let lsn = parse_u64(lsn_text, "removal lsn")?;
                removals.push(PartitionRemoval { date, lsn });
            }
        }

        let mut f = Fields::new(lines[5], "coverage_lsn")?;
        let coverage_lsn = parse_u64(f.take("coverage_lsn")?, "coverage_lsn")?;
        f.finish()?;

        let record = TableDurableRecord {
            table,
            table_id,
            lineage,
            name_epoch_seq,
            disk_format,
            removal_lsn,
            removals,
            coverage_lsn,
        };
        record.validate()?;
        if record.to_bytes()? != bytes {
            return Err(corrupt(
                "table durable record is not in canonical form".to_string(),
            ));
        }
        Ok(record)
    }

    /// Read `<data_root>/<table>.durable`; `Ok(None)` when absent. A
    /// record naming a different table is corruption, never a guess.
    pub fn read_from(data_root: &Path, table: &str) -> Result<Option<Self>> {
        match fs::read(data_root.join(Self::file_name_for_table(table))) {
            Ok(bytes) => {
                let record = Self::parse_bytes(&bytes)?;
                if record.table != table {
                    return Err(corrupt(format!(
                        "table durable record names {:?}, expected {table:?}",
                        record.table
                    )));
                }
                Ok(Some(record))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Error::Io(e)),
        }
    }

    /// Atomically write `<data_root>/<table>.durable` (temp + fsync +
    /// rename + dir fsync). The rename is the removal commit point:
    /// callers must not unlink/truncate anything before it (§4.2
    /// rule 3).
    pub fn write_atomic(&self, data_root: &Path) -> Result<()> {
        let bytes = self.to_bytes()?;
        write_atomic_file(data_root, &Self::file_name_for_table(&self.table), &bytes)
    }
}

/// Atomically publish `bytes` as `dir/file_name`: write a staging
/// sibling in the same directory, fsync it, rename over the target,
/// then fsync the directory (strict).
///
/// Failure semantics (#416 A4, plan §4.2 rule 8):
/// * failure **before** the rename (staging write/fsync or the rename
///   itself) — plain I/O error, target untouched, staging removed;
/// * directory-fsync failure **after** the rename —
///   [`Error::UncertainPublish`], **not** a clean "not published":
///   the new bytes are already the directory entry, only their
///   durability is in doubt. Callers must re-read the target and retry
///   idempotently, never assume the old value stands.
pub fn write_atomic_file(dir: &Path, file_name: &str, bytes: &[u8]) -> Result<()> {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, Ordering::SeqCst);
    let tmp: PathBuf = dir.join(format!("{file_name}.tmp-{}-{n}", std::process::id()));
    let target: PathBuf = dir.join(file_name);
    let pre_rename = (|| -> Result<()> {
        {
            let mut file = File::create(&tmp)?;
            file.write_all(bytes)?;
            file.sync_all()?;
        }
        fs::rename(&tmp, &target)?;
        Ok(())
    })();
    if let Err(e) = pre_rename {
        let _ = fs::remove_file(&tmp);
        return Err(e);
    }
    sync_dir(dir).map_err(|e| {
        Error::UncertainPublish(format!(
            "renamed {} into place but directory fsync failed ({e}); \
             the target may already hold the new bytes — re-read it and \
             retry the publish idempotently",
            target.display()
        ))
    })
}
