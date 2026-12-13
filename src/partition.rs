//! A single daily partition of a table: `<root>/<YYYY.MM.DD>/<table>/<column>`.
//!
//! Opening a partition mmaps nothing. Each column file is memory-mapped lazily
//! on first access and cached for the lifetime of the partition (column pruning),
//! so a query touching columns A and B never opens the other column files. A
//! partition is a snapshot: rows appended after it was created (and first
//! touched) are only visible through a fresh `partition()` call.
//!
//! Call [`Partition::close`] to seal a partition: it writes a `.closed` marker
//! so later appends to that date fail with [`crate::Error::PartitionClosed`], and
//! drops any cached mappings.

use std::collections::{BTreeMap, HashMap};
use std::fs::{self, File, OpenOptions};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use memmap2::Mmap;

use crate::attributes::{self, GroupIndex, PartedIndex};
use crate::error::{Error, Result};
use crate::types::{ColumnDef, ColumnSlice, ColumnType, Date};

/// Name of the generation marker file inside a partition directory
/// (Phase 7a clustered partitions): contains the name of the live
/// column-file generation directory (e.g. `gen-000001`).
pub const CURRENT_FILE: &str = "CURRENT";

/// Generation directory name for generation `n` inside a partition.
pub fn generation_name(n: u64) -> String {
    format!("gen-{n:06}")
}

/// Resolve the directory actually holding a partition's column files.
///
/// Legacy partitions (no `CURRENT`) keep column files directly in the
/// partition root (generation 0). Cluster sealing writes a complete
/// new generation directory and atomically flips `CURRENT`
/// (temp + fsync + rename) to point at it; readers resolving before
/// the flip keep reading the old generation, after it the new one.
/// A missing/unparseable `CURRENT` resolves to the root, preserving
/// pre-Phase 7a behaviour byte-for-byte.
pub fn resolve_storage_dir(partition_root: &Path) -> PathBuf {
    let current = partition_root.join(CURRENT_FILE);
    if let Ok(text) = fs::read_to_string(&current) {
        let name = text.trim();
        if is_generation_name(name) {
            return partition_root.join(name);
        }
    }
    partition_root.to_path_buf()
}

/// Whether `name` looks like a sealed-generation directory name.
pub fn is_generation_name(name: &str) -> bool {
    name.strip_prefix("gen-")
        .is_some_and(|digits| !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()))
}

/// fsync a directory best-effort (checkpoint durability of renames /
/// CURRENT flips / staging creation; unsupported on some platforms,
/// where the rename is still atomic).
// Commit points now use strict `sync_dir`; this remains for the
// non-Unix fallback inside it (and any advisory caller).
#[allow(dead_code)]
pub(crate) fn sync_dir_best_effort(dir: &Path) {
    if let Ok(f) = File::open(dir) {
        let _ = f.sync_all();
    }
}

// Test-only fault injection for directory fsyncs (see
// `set_sync_dir_fault`): thread-local like the column-write hook in
// `table.rs`, so parallel tests arming it cannot fail each other's
// directory syncs on other threads.
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static SYNC_DIR_FAULT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static STAGING_SYNC_FAULT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Arm/disarm the directory-sync fault on the calling thread: strict
/// [`sync_dir`] calls on this thread then fail with an injected I/O
/// error, simulating a failing device at exactly a commit point.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_sync_dir_fault(on: bool) {
    SYNC_DIR_FAULT.with(|c| c.set(on));
}

/// Arm/disarm the staging-file sync fault on the calling thread
/// (used by `publish_new_partition` tests).
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_staging_sync_fault(on: bool) {
    STAGING_SYNC_FAULT.with(|c| c.set(on));
}

/// Sync a directory, propagating failure. This is the durability
/// commit-point variant of [`sync_dir_best_effort`]: callers that
/// ack data as durable after a rename/creation must use this so a
/// failed dir fsync fails the operation instead of silently
/// leaving the directory entry unjournaled. On non-Unix targets
/// directory sync is unsupported and this degrades to best-effort
/// (v1 is Linux-only; see `azure-pipelines.yml`).
pub(crate) fn sync_dir(dir: &Path) -> Result<()> {
    #[cfg(any(test, feature = "fault-inject"))]
    if SYNC_DIR_FAULT.with(|c| c.get()) {
        return Err(Error::Io(std::io::Error::other(
            "injected directory sync failure",
        )));
    }
    #[cfg(unix)]
    {
        let f = File::open(dir)?;
        f.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        sync_dir_best_effort(dir);
    }
    Ok(())
}

/// Fsync one staging column file for `publish_new_partition`
/// (fault-injectable in tests).
fn staging_sync_all(f: &File) -> Result<()> {
    #[cfg(any(test, feature = "fault-inject"))]
    if STAGING_SYNC_FAULT.with(|c| c.get()) {
        return Err(Error::Io(std::io::Error::other(
            "injected staging sync failure",
        )));
    }
    #[cfg(not(any(test, feature = "fault-inject")))]
    let _ = f;
    f.sync_all()?;
    Ok(())
}

/// Next unused generation directory name (`gen-%06d`) for a partition
/// root: one past the max of the `CURRENT` target and every existing
/// `gen-*` directory (a renamed-but-unflipped generation from a
/// crashed commit must never be reused as another tx's target).
pub(crate) fn next_generation_name(partition_root: &Path) -> String {
    let mut max = 0u64;
    if let Ok(name) = fs::read_to_string(partition_root.join(CURRENT_FILE)) {
        if let Some(d) = name.trim().strip_prefix("gen-") {
            if let Ok(n) = d.parse::<u64>() {
                max = max.max(n);
            }
        }
    }
    if let Ok(entries) = fs::read_dir(partition_root) {
        for entry in entries.flatten() {
            if let Some(s) = entry.file_name().to_str() {
                if let Some(d) = s.strip_prefix("gen-") {
                    if let Ok(n) = d.parse::<u64>() {
                        max = max.max(n);
                    }
                }
            }
        }
    }
    generation_name(max.saturating_add(1))
}

/// Atomically point `CURRENT` at `generation` (temp file + fsync +
/// rename + dir fsync), mirroring `cluster::atomic_write_current`.
/// Callers serialize flips (commit lock / single-threaded recovery).
pub(crate) fn flip_current(partition_root: &Path, generation: &str) -> Result<()> {
    use std::io::Write;
    let tmp = partition_root.join("CURRENT.tmp");
    {
        let mut f = File::create(&tmp)?;
        f.write_all(generation.as_bytes())?;
        f.write_all(b"\n")?;
        f.sync_all()?;
    }
    fs::rename(&tmp, partition_root.join(CURRENT_FILE))?;
    // F-10: the flip is a commit point — a failed dir fsync must
    // surface instead of leaving CURRENT's durability to chance
    // (power loss reverting the rename would resurrect the old
    // generation under appends acked into the new one).
    sync_dir(partition_root)?;
    Ok(())
}

/// Write the `.closed` seal marker durably (F-11): fsync the
/// marker file, then its directory, so a returned Ok means the
/// seal survives power loss. Error propagation is the caller's
/// commit-point contract (`Partition::close`,
/// `Table::close_partition`).
pub(crate) fn write_closed_marker(partition_root: &Path) -> Result<()> {
    let f = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(partition_root.join(".closed"))?;
    f.sync_all()?;
    drop(f);
    sync_dir(partition_root)?;
    Ok(())
}

/// Live generation name for the `.deleted` pointer binding (design
/// §4.2): the basename `CURRENT` names, or `-` ([`LEGACY_GEN_NAME`])
/// for legacy generation 0 (columns in the partition root). A
/// same-node flip guard only — never a cross-node identity (§1.4).
#[allow(dead_code)] // consumed by task 3 recovery seeding
pub(crate) fn live_generation_name(partition_root: &Path) -> String {
    if let Ok(text) = fs::read_to_string(partition_root.join(CURRENT_FILE)) {
        let name = text.trim();
        if is_generation_name(name) {
            return name.to_string();
        }
    }
    LEGACY_GEN_NAME.to_string()
}

/// Pointer file making a tombstone bitmap live (design §4.1). The
/// only file that makes a bitmap visible; rewritten by temp-write +
/// fsync + rename + dir fsync (`atomic_write_current` discipline).
pub const DELETED_POINTER_FILE: &str = ".deleted";

/// Layout-descriptor file (design §4.6). Written by the single
/// generation-flip writer (task 5b wires seal/close/vacuum flips);
/// absent on pre-upgrade partitions. Read/validated here as pure
/// plumbing for tasks 3/5/5b.
pub const LAYOUT_FILE: &str = ".layout";

/// Generation name recorded for legacy generation-0 partitions
/// (columns in the partition root) in `.deleted` pointers and
/// [`DeletedState`] gen bindings (design §4.2).
pub const LEGACY_GEN_NAME: &str = "-";

/// Per-partition layout identity (design §4.6): physical row
/// positions in a tombstone bitmap are meaningful only under one
/// descriptor. `epoch` advances per layout event (flip writer only);
/// `body_rows`/`parted_crc`/`dict_crc` pin seal timing and the
/// sealed permutation. Descriptor equality is the replication fence
/// check (§8.4.5); the generation name alone never fences cross-node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct LayoutDesc {
    /// Per-partition layout-event counter.
    pub epoch: u64,
    /// `.parted` body size (0 = unsealed marker).
    pub body_rows: u64,
    /// CRC-32C over the `.parted` offsets table.
    pub parted_crc: u32,
    /// CRC-32C over the dictionary contents frozen at seal time
    /// (0 for unsealed partitions).
    pub dict_crc: u32,
}

fn deleted_corrupt(what: String) -> Error {
    Error::CorruptColumnFile(format!("deleted bitmap: {what}"))
}

fn parse_hex_u32(field: &str, what: &str) -> Result<u32> {
    if field.is_empty() || field.len() > 8 || !field.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(deleted_corrupt(format!(
            "bad {what} field {field:?} (expected up to 8 hex digits)"
        )));
    }
    u32::from_str_radix(field, 16)
        .map_err(|_| deleted_corrupt(format!("bad {what} field {field:?}")))
}

fn parse_u64_field(field: &str, what: &str) -> Result<u64> {
    field
        .parse::<u64>()
        .map_err(|_| deleted_corrupt(format!("bad {what} field {field:?}")))
}

impl LayoutDesc {
    /// Canonical `.layout` line (design Appendix B).
    pub fn to_line(self) -> String {
        format!(
            "v1 {} {} {:08x} {:08x}\n",
            self.epoch, self.body_rows, self.parted_crc, self.dict_crc
        )
    }

    /// Parse a `.layout` line. Malformed text is
    /// [`Error::CorruptColumnFile`] (loud, never a guessed descriptor).
    pub fn parse_line(text: &str) -> Result<Self> {
        let mut it = text.split_whitespace();
        let version = it.next().unwrap_or_default();
        if version != "v1" {
            return Err(deleted_corrupt(format!(
                "bad .layout version {version:?} (expected v1)"
            )));
        }
        let epoch = parse_u64_field(it.next().unwrap_or_default(), "layout_epoch")?;
        let body_rows = parse_u64_field(it.next().unwrap_or_default(), "body_rows")?;
        let parted_crc = parse_hex_u32(it.next().unwrap_or_default(), "parted_crc")?;
        let dict_crc = parse_hex_u32(it.next().unwrap_or_default(), "dict_crc")?;
        if it.next().is_some() {
            return Err(deleted_corrupt(
                ".layout line has trailing fields".to_string(),
            ));
        }
        Ok(LayoutDesc {
            epoch,
            body_rows,
            parted_crc,
            dict_crc,
        })
    }

    /// Read `<partition_root>/.layout`; `Ok(None)` when absent
    /// (pre-upgrade partition — bootstrap derives it, §8.4.7).
    #[allow(dead_code)] // wired by tasks 3/5b descriptor plumbing
    pub fn read_from(partition_root: &Path) -> Result<Option<Self>> {
        let path = partition_root.join(LAYOUT_FILE);
        match fs::read_to_string(&path) {
            Ok(text) => Ok(Some(Self::parse_line(&text)?)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Error::Io(e)),
        }
    }

    /// Atomically write `<partition_root>/.layout` (temp + fsync +
    /// rename + dir fsync), beside the `CURRENT` flip it describes
    /// (§4.6 single-writer rule; the flip paths call this in task 5b).
    #[allow(dead_code)] // wired by task 5b's single flip writer
    pub fn write_atomic(&self, partition_root: &Path) -> Result<()> {
        use std::io::Write;
        let tmp = partition_root.join(".layout.tmp");
        {
            let mut f = File::create(&tmp)?;
            f.write_all(self.to_line().as_bytes())?;
            f.sync_all()?;
        }
        fs::rename(&tmp, partition_root.join(LAYOUT_FILE))?;
        sync_dir_best_effort(partition_root);
        Ok(())
    }
}

/// Byte length of a tombstone bitmap covering `snapshot_end` rows:
/// `ceil(snapshot_end / 8)` (design §4.2; whole mode is length 0).
pub(crate) fn deleted_bitmap_len(snapshot_end: u64) -> u64 {
    snapshot_end.div_ceil(8)
}

/// In-memory tombstone bitmap (design §4.2): physical row `i` is
/// byte `i / 8`, bit `1 << (i % 8)` (LSB-first). Length is
/// `ceil(snapshot_end / 8)`; bits at `>= snapshot_end` are always 0
/// (validated on load, §18 step 4). Raw file bytes are exactly
/// [`DeletedBitmap::as_bytes`] — length/CRC live in the `.deleted`
/// pointer, so the file is mmap-able directly as bits.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[allow(dead_code)] // executor (task 5) drives the scan; plumbing lands here
pub struct DeletedBitmap {
    bits: Vec<u8>,
    snapshot_end: usize,
}

#[allow(dead_code)] // see above
impl DeletedBitmap {
    /// Zeroed bitmap for rows `[0, snapshot_end)`.
    pub fn new(snapshot_end: usize) -> Self {
        DeletedBitmap {
            bits: vec![0; deleted_bitmap_len(snapshot_end as u64) as usize],
            snapshot_end,
        }
    }

    /// Validate raw bytes as a bitmap for `snapshot_end` rows:
    /// exact length `ceil(snapshot_end / 8)` and zero padding bits
    /// beyond `snapshot_end` in the last byte.
    pub fn from_bytes(bytes: Vec<u8>, snapshot_end: usize) -> Result<Self> {
        let want = deleted_bitmap_len(snapshot_end as u64) as usize;
        if bytes.len() != want {
            return Err(deleted_corrupt(format!(
                "bitmap length {} != ceil(snapshot_end {snapshot_end} / 8) = {want}",
                bytes.len()
            )));
        }
        let rem = snapshot_end % 8;
        if rem != 0 {
            if let Some(last) = bytes.last() {
                let bad = last & (0xFFu8 << rem);
                if bad != 0 {
                    return Err(deleted_corrupt(format!(
                        "bitmap has bits set beyond snapshot_end {snapshot_end} \
                         (last byte {last:#04x})"
                    )));
                }
            }
        }
        Ok(DeletedBitmap {
            bits: bytes,
            snapshot_end,
        })
    }

    /// Rows the scan universe covered when this bitmap was built.
    pub fn snapshot_end(&self) -> usize {
        self.snapshot_end
    }

    /// Raw bit-packed bytes (the on-disk `.del-<txid>.bm` content).
    pub fn as_bytes(&self) -> &[u8] {
        &self.bits
    }

    /// Bitmap byte length (`ceil(snapshot_end / 8)`).
    pub fn len(&self) -> usize {
        self.bits.len()
    }

    /// Whether the bitmap covers zero rows (zero bytes).
    pub fn is_empty(&self) -> bool {
        self.bits.is_empty()
    }

    /// Mark `row` deleted. Rows `>= snapshot_end` are outside the
    /// scan universe and are ignored (never set — §4.2 invariant).
    pub fn set(&mut self, row: usize) {
        if row < self.snapshot_end {
            self.bits[row >> 3] |= 1 << (row & 7);
        }
    }

    /// Clear the tombstone for `row` (no-op beyond `snapshot_end`).
    pub fn clear(&mut self, row: usize) {
        if row < self.snapshot_end {
            self.bits[row >> 3] &= !(1 << (row & 7));
        }
    }

    /// Whether `row` is tombstoned (false beyond `snapshot_end`).
    pub fn is_set(&self, row: usize) -> bool {
        row < self.snapshot_end && (self.bits[row >> 3] >> (row & 7)) & 1 == 1
    }

    /// Set bits below `snapshot_end` — the `deleted_count` stored in
    /// the pointer and validated on load (§18 step 4). Padding bits
    /// are excluded by construction (and rejected by `from_bytes`).
    pub fn popcount(&self) -> usize {
        self.popcount_below(self.snapshot_end)
    }

    /// Set bits below `min(end, snapshot_end)` (design §4.4 live-count
    /// arithmetic; whole-mode callers use [`DeletedState::deleted_below`]).
    pub fn popcount_below(&self, end: usize) -> usize {
        let end = end.min(self.snapshot_end);
        let whole_bytes = end / 8;
        let mut count: usize = self.bits[..whole_bytes]
            .iter()
            .map(|b| b.count_ones() as usize)
            .sum();
        let rem = end % 8;
        if rem != 0 {
            if let Some(b) = self.bits.get(whole_bytes) {
                count += (b & ((1u8 << rem) - 1)).count_ones() as usize;
            }
        }
        count
    }

    /// Successor merge (design §5.4): OR `other`'s bits into this
    /// bitmap, extending with zero bytes to the larger
    /// `snapshot_end` first — positions never shift within a layout,
    /// so extension is always safe.
    pub fn or_extend(&mut self, other: &DeletedBitmap) {
        if other.snapshot_end > self.snapshot_end {
            self.bits
                .resize(deleted_bitmap_len(other.snapshot_end as u64) as usize, 0);
            self.snapshot_end = other.snapshot_end;
        }
        for (dst, src) in self.bits.iter_mut().zip(other.bits.iter()) {
            *dst |= src;
        }
    }
}

/// File name of a published-candidate bitmap (design §4.1).
pub(crate) fn deleted_bitmap_file_name(txid: u64) -> String {
    format!(".del-{txid}.bm")
}

/// File name of scan staging for `txid` (design §4.1; never visible,
/// never referenced by a pointer).
#[allow(dead_code)] // written by the task-5 executor scan
pub(crate) fn deleted_bitmap_staging_name(txid: u64) -> String {
    format!(".del-{txid}.bm.tmp")
}

/// Write a bitmap durably for the pointer flip (design §4.1 fsync
/// discipline): staging `.del-<txid>.bm.tmp`, fsync, rename to
/// `.del-<txid>.bm`, dir fsync — all *before* the commit marker the
/// executor writes next (task 5). Returns the final path.
#[allow(dead_code)] // driven by the task-5 executor publish
pub(crate) fn write_deleted_bitmap(
    partition_root: &Path,
    txid: u64,
    bytes: &[u8],
) -> Result<PathBuf> {
    use std::io::Write;
    let staging = partition_root.join(deleted_bitmap_staging_name(txid));
    {
        let mut f = File::create(&staging)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    let target = partition_root.join(deleted_bitmap_file_name(txid));
    fs::rename(&staging, &target)?;
    sync_dir_best_effort(partition_root);
    Ok(target)
}

/// Read a whole bitmap file (task 3 recovery/seeding validates it
/// against its pointer via [`validate_deleted_pointer`]).
#[allow(dead_code)] // driven by task 3 recovery/seeding
pub(crate) fn read_deleted_bitmap(path: &Path) -> Result<Vec<u8>> {
    Ok(fs::read(path)?)
}

/// The `.deleted` pointer (design §4.2, Appendix B): one
/// newline-terminated, space-separated line naming the live bitmap,
/// its layout binding, and its CRC/length/popcount cross-checks.
/// `bitmap_len == 0` is whole-partition mode (§5.5): no bitmap file
/// exists and every row below `snapshot_end` is deleted.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(dead_code)] // recovery (task 3) / executor (task 5) drive these
pub struct DeletedPointer {
    /// DELETE transaction that produced this bitmap (orphan-GC identity).
    pub txid: u64,
    /// Local generation binding (`gen-000003`, or `-` for legacy gen 0).
    pub gen_name: String,
    /// Layout descriptor the bitmap's positions refer to (§4.6).
    pub layout: LayoutDesc,
    /// Scan universe bound: bits `>= snapshot_end` are always 0.
    pub snapshot_end: u64,
    /// Bits set below `snapshot_end` (or `snapshot_end` in whole mode).
    pub deleted_count: u64,
    /// Byte length of `.del-<txid>.bm` (0 = whole-partition mode).
    pub bitmap_len: u64,
    /// CRC-32C of the bitmap bytes (0 when `bitmap_len == 0`).
    pub crc32c: u32,
}

#[allow(dead_code)] // see above
impl DeletedPointer {
    /// Pointer for a scanned bitmap: length, popcount and CRC are
    /// derived from `bitmap` so the stored cross-checks cannot drift
    /// from the bytes at write time.
    pub fn from_bitmap(
        txid: u64,
        gen_name: String,
        layout: LayoutDesc,
        bitmap: &DeletedBitmap,
    ) -> Self {
        DeletedPointer {
            txid,
            gen_name,
            layout,
            snapshot_end: bitmap.snapshot_end() as u64,
            deleted_count: bitmap.popcount() as u64,
            bitmap_len: bitmap.len() as u64,
            crc32c: crate::repl::log::crc32c(bitmap.as_bytes()),
        }
    }

    /// Whole-partition pointer (§5.5): no bitmap file, every row
    /// below `snapshot_end` deleted by definition.
    pub fn for_whole_partition(
        txid: u64,
        gen_name: String,
        layout: LayoutDesc,
        snapshot_end: u64,
    ) -> Self {
        DeletedPointer {
            txid,
            gen_name,
            layout,
            snapshot_end,
            deleted_count: snapshot_end,
            bitmap_len: 0,
            crc32c: 0,
        }
    }

    /// Canonical pointer line (design Appendix B): CRCs as 8
    /// lowercase hex digits.
    pub fn to_line(&self) -> String {
        format!(
            "v1 {} {} {} {} {:08x} {:08x} {} {} {} {:08x}\n",
            self.txid,
            self.gen_name,
            self.layout.epoch,
            self.layout.body_rows,
            self.layout.parted_crc,
            self.layout.dict_crc,
            self.snapshot_end,
            self.deleted_count,
            self.bitmap_len,
            self.crc32c
        )
    }

    /// Parse a pointer line. Malformed text is
    /// [`Error::CorruptColumnFile`] — a committed pointer that cannot
    /// be parsed must fail the open loudly (§18 step 4), never be
    /// silently dropped (that would resurrect acked deletions).
    pub fn parse_line(text: &str) -> Result<Self> {
        let mut it = text.split_whitespace();
        let version = it.next().unwrap_or_default();
        if version != "v1" {
            return Err(deleted_corrupt(format!(
                "bad .deleted version {version:?} (expected v1)"
            )));
        }
        let txid = parse_u64_field(it.next().unwrap_or_default(), "txid")?;
        let gen_name = it.next().unwrap_or_default().to_string();
        if gen_name != LEGACY_GEN_NAME && !is_generation_name(&gen_name) {
            return Err(deleted_corrupt(format!(
                "bad gen_name {gen_name:?} (expected `-` or gen-<digits>)"
            )));
        }
        let epoch = parse_u64_field(it.next().unwrap_or_default(), "layout_epoch")?;
        let body_rows = parse_u64_field(it.next().unwrap_or_default(), "body_rows")?;
        let parted_crc = parse_hex_u32(it.next().unwrap_or_default(), "parted_crc")?;
        let dict_crc = parse_hex_u32(it.next().unwrap_or_default(), "dict_crc")?;
        let snapshot_end = parse_u64_field(it.next().unwrap_or_default(), "snapshot_end")?;
        let deleted_count = parse_u64_field(it.next().unwrap_or_default(), "deleted_count")?;
        let bitmap_len = parse_u64_field(it.next().unwrap_or_default(), "bitmap_len")?;
        let crc32c = parse_hex_u32(it.next().unwrap_or_default(), "crc32c")?;
        if it.next().is_some() {
            return Err(deleted_corrupt(
                ".deleted line has trailing fields".to_string(),
            ));
        }
        Ok(DeletedPointer {
            txid,
            gen_name,
            layout: LayoutDesc {
                epoch,
                body_rows,
                parted_crc,
                dict_crc,
            },
            snapshot_end,
            deleted_count,
            bitmap_len,
            crc32c,
        })
    }

    /// Path of the bitmap file this pointer names.
    pub fn bitmap_path(&self, partition_root: &Path) -> PathBuf {
        partition_root.join(deleted_bitmap_file_name(self.txid))
    }

    /// Atomically publish this pointer (temp + fsync + rename + dir
    /// fsync, the `atomic_write_current` discipline). The rename is
    /// the local point at which the bitmap becomes live; recovery
    /// roll-forward (§18 step 3) redoes it idempotently.
    pub fn write_atomic(&self, partition_root: &Path) -> Result<()> {
        use std::io::Write;
        let tmp = partition_root.join(".deleted.tmp");
        {
            let mut f = File::create(&tmp)?;
            f.write_all(self.to_line().as_bytes())?;
            f.sync_all()?;
        }
        fs::rename(&tmp, partition_root.join(DELETED_POINTER_FILE))?;
        sync_dir_best_effort(partition_root);
        Ok(())
    }

    /// Read `<partition_root>/.deleted`; `Ok(None)` when absent
    /// (partition never deleted from — the common case).
    pub fn read_from(partition_root: &Path) -> Result<Option<Self>> {
        let path = partition_root.join(DELETED_POINTER_FILE);
        match fs::read_to_string(&path) {
            Ok(text) => Ok(Some(Self::parse_line(&text)?)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Error::Io(e)),
        }
    }
}

/// Outcome of validating a pointer against live partition state
/// (design §18 step 4). Inert outcomes mean "no tombstones" (the
/// intervening layout event superseded the pointer — GC it); any
/// mismatch on a *live* pointer is a hard [`Error::CorruptColumnFile`]
/// from [`validate_deleted_pointer`], never inert.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(dead_code)] // recovery (task 3) consumes this
pub enum DeletedPointerState {
    /// Pointer, descriptor, bitmap length/CRC/popcount all agree.
    Live,
    /// `gen_name` != live generation: a seal/vacuum flip superseded it.
    InertGenMismatch,
    /// Layout descriptor != `.layout`: layout event intervened.
    InertLayoutMismatch,
}

/// Pure §18-step-4 validation of a committed pointer against the
/// recovered partition: gen/layout binding first (mismatch = inert,
/// not an error), then — for a live pointer — `snapshot_end <=
/// physical_rows`, bitmap length (file/pointer/`ceil(snapshot_end/8)`
/// agreement; whole mode: empty bitmap, `crc == 0`,
/// `deleted_count == snapshot_end`), CRC-32C, popcount below
/// `snapshot_end`, and zero padding bits. Any live-pointer mismatch
/// is [`Error::CorruptColumnFile`]: silently dropping the pointer
/// would resurrect acked deletions — the one unforgivable failure.
#[allow(dead_code)] // recovery (task 3) consumes this
pub fn validate_deleted_pointer(
    pointer: &DeletedPointer,
    bitmap: &[u8],
    live_gen: &str,
    layout: &LayoutDesc,
    physical_rows: u64,
) -> Result<DeletedPointerState> {
    if pointer.gen_name != live_gen {
        return Ok(DeletedPointerState::InertGenMismatch);
    }
    if pointer.layout != *layout {
        return Ok(DeletedPointerState::InertLayoutMismatch);
    }
    let corrupt = |what: String| {
        Err(deleted_corrupt(format!(
            "tx {} in live generation {live_gen}: {what}",
            pointer.txid
        )))
    };
    if pointer.snapshot_end > physical_rows {
        return corrupt(format!(
            "snapshot_end {} exceeds recovered physical rows {physical_rows}",
            pointer.snapshot_end
        ));
    }
    let snapshot_end = pointer.snapshot_end as usize;
    if pointer.bitmap_len == 0 {
        // Whole-partition mode (§5.5): no file, count by definition.
        if !bitmap.is_empty() {
            return corrupt(format!(
                "whole-mode pointer (bitmap_len 0) but bitmap has {} bytes",
                bitmap.len()
            ));
        }
        if pointer.crc32c != 0 {
            return corrupt(format!(
                "whole-mode pointer crc {:#010x} != 0",
                pointer.crc32c
            ));
        }
        if pointer.deleted_count != pointer.snapshot_end {
            return corrupt(format!(
                "whole-mode deleted_count {} != snapshot_end {}",
                pointer.deleted_count, pointer.snapshot_end
            ));
        }
        return Ok(DeletedPointerState::Live);
    }
    if bitmap.len() as u64 != pointer.bitmap_len {
        return corrupt(format!(
            "bitmap file length {} != pointer bitmap_len {}",
            bitmap.len(),
            pointer.bitmap_len
        ));
    }
    let want_len = deleted_bitmap_len(pointer.snapshot_end);
    if pointer.bitmap_len != want_len {
        return corrupt(format!(
            "bitmap_len {} != ceil(snapshot_end {} / 8) = {want_len}",
            pointer.bitmap_len, pointer.snapshot_end
        ));
    }
    let computed_crc = crate::repl::log::crc32c(bitmap);
    if computed_crc != pointer.crc32c {
        return corrupt(format!(
            "bitmap CRC {computed_crc:#010x} != pointer {:#010x}",
            pointer.crc32c
        ));
    }
    // Length already pinned to ceil(snapshot_end/8); this validates
    // the padding-bit invariant and yields the popcount cross-check.
    let checked = DeletedBitmap::from_bytes(bitmap.to_vec(), snapshot_end).map_err(|e| {
        deleted_corrupt(format!(
            "tx {} in live generation {live_gen}: {e}",
            pointer.txid
        ))
    })?;
    let popcount = checked.popcount() as u64;
    if popcount != pointer.deleted_count {
        return corrupt(format!(
            "bitmap popcount {popcount} != pointer deleted_count {}",
            pointer.deleted_count
        ));
    }
    Ok(DeletedPointerState::Live)
}

/// Live tombstone state for one partition (design §4.3): immutable
/// behind `Arc`, so a query snapshot pins the exact state it started
/// with. Empty `bitmap` = whole-partition mode (every row below
/// `snapshot_end` deleted).
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(dead_code)] // seeded by task 3, read by task 4 readers
pub struct DeletedState {
    /// DELETE transaction that produced this state.
    pub txid: u64,
    /// Local generation binding (`-` = legacy gen 0).
    pub gen_name: String,
    /// Layout descriptor the bitmap's positions refer to.
    pub layout: LayoutDesc,
    /// Scan universe bound captured at statement start (§2.2).
    pub snapshot_end: usize,
    /// Bits set below `snapshot_end` (or `snapshot_end` in whole mode).
    pub deleted_count: usize,
    /// Raw bitmap bytes; empty in whole-partition mode.
    pub bitmap: Arc<[u8]>,
}

#[allow(dead_code)] // see above
impl DeletedState {
    /// Build from a *validated* pointer + bitmap bytes (validate via
    /// [`validate_deleted_pointer`] first — §18 step 4).
    pub fn from_validated(pointer: &DeletedPointer, bitmap: Vec<u8>) -> Self {
        DeletedState {
            txid: pointer.txid,
            gen_name: pointer.gen_name.clone(),
            layout: pointer.layout,
            snapshot_end: pointer.snapshot_end as usize,
            deleted_count: pointer.deleted_count as usize,
            bitmap: Arc::from(bitmap.into_boxed_slice()),
        }
    }

    /// Whether this is whole-partition mode (no bitmap file).
    pub fn is_whole_mode(&self) -> bool {
        self.bitmap.is_empty() && self.deleted_count == self.snapshot_end
    }

    /// Whether physical `row` is tombstoned.
    pub fn is_deleted(&self, row: usize) -> bool {
        if row >= self.snapshot_end {
            return false;
        }
        if self.bitmap.is_empty() {
            return true; // whole mode: everything below snapshot_end
        }
        (self.bitmap[row >> 3] >> (row & 7)) & 1 == 1
    }

    /// Tombstoned rows below `end` (design §4.4): whole mode counts
    /// `min(end, snapshot_end)`; bitmap mode popcounts the prefix.
    pub fn deleted_below(&self, end: usize) -> usize {
        let upto = end.min(self.snapshot_end);
        if self.bitmap.is_empty() {
            return upto;
        }
        let whole_bytes = upto / 8;
        let mut count: usize = self.bitmap[..whole_bytes]
            .iter()
            .map(|b| b.count_ones() as usize)
            .sum();
        let rem = upto % 8;
        if rem != 0 {
            if let Some(b) = self.bitmap.get(whole_bytes) {
                count += (b & ((1u8 << rem) - 1)).count_ones() as usize;
            }
        }
        count
    }

    /// Live rows visible to a snapshot ending at `end` (§4.4).
    pub fn live_below(&self, end: usize) -> usize {
        end.saturating_sub(self.deleted_below(end))
    }
}

/// Live row count of a partition directory (min over column files in
/// the live generation; missing directory/file counts as 0).
pub(crate) fn live_partition_rows(partition_root: &Path, schema: &[ColumnDef]) -> usize {
    if !partition_root.is_dir() {
        return 0;
    }
    let storage = resolve_storage_dir(partition_root);
    let mut min = usize::MAX;
    for def in schema {
        // Variable-tier numeric (width 0, task N6): no fixed-width
        // row derivation exists yet; report 0 rows.
        if def.width() == 0 {
            return 0;
        }
        match fs::metadata(storage.join(&def.name)) {
            Ok(meta) => {
                min = min.min((meta.len() / def.width() as u64) as usize);
            }
            Err(_) => return 0,
        }
    }
    if min == usize::MAX {
        0
    } else {
        min
    }
}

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
    if !partition_root.is_dir() {
        return Ok(0);
    }
    for def in schema {
        def.require_fixed_width()?;
    }
    let storage = resolve_storage_dir(partition_root);
    let mut actual = usize::MAX;
    for def in schema {
        match fs::metadata(storage.join(&def.name)) {
            Ok(meta) => actual = actual.min((meta.len() / def.width() as u64) as usize),
            Err(_) => actual = 0,
        }
    }
    let actual = if actual == usize::MAX { 0 } else { actual };
    let keep = (keep_rows as usize).min(actual);
    for def in schema {
        let file_path = storage.join(&def.name);
        let desired = keep_rows.saturating_mul(def.width() as u64);
        if let Ok(meta) = fs::metadata(&file_path) {
            if meta.len() > desired {
                let file = OpenOptions::new().write(true).open(&file_path)?;
                file.set_len(desired)?;
                file.sync_all()?;
            }
        }
    }
    Ok(keep)
}

/// File name of one segment file (`.seg-<txid>--<column>`, design
/// §2.1) inside a partition root.
pub(crate) fn seg_file_name(txid: u64, column: &str) -> String {
    format!(".seg-{txid}--{column}")
}

/// File name of a segment transaction's allocated-start meta file
/// (`.seg-<txid>--start`): the durable record of the start row the
/// commit merge allocated, so crash-mid-merge redo truncates to
/// the same start (§3.2 Segment redo).
pub(crate) fn seg_start_file_name(txid: u64) -> String {
    format!(".seg-{txid}--start")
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
    for def in schema {
        def.require_fixed_width()?;
    }
    let staging = partition_root.join(copy_tmp_dir_name(txid));
    if staging.is_dir() {
        // fsync staging files + dir before the rename (followers
        // fsync their own staging bytes at this point, §3.2).
        for def in schema {
            if let Ok(f) = File::open(staging.join(&def.name)) {
                // F-05: propagate — swallowing an EIO here used to
                // rename+flip over unstable bytes and later
                // hard-fail recovery with a wrong diagnosis.
                staging_sync_all(&f)?;
            }
        }
        sync_dir(&staging)?;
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
                    match fs::metadata(path.join(&def.name)) {
                        Ok(meta) => rows = rows.min((meta.len() / def.width() as u64) as usize),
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

/// Rename `src` onto `dst`, replacing an existing destination
/// (atomic on Unix; remove-then-rename fallback elsewhere — a
/// crash in the gap is redo-safe: the segment is either still
/// present under its old name or already correct at `dst`).
fn rename_replace(src: &Path, dst: &Path) -> Result<()> {
    match fs::rename(src, dst) {
        Ok(()) => Ok(()),
        Err(_) if dst.exists() => {
            fs::remove_file(dst)?;
            fs::rename(src, dst)?;
            Ok(())
        }
        Err(e) => Err(e.into()),
    }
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
    let def = schema.iter().find(|c| c.ty == ColumnType::Timestamp)?;
    if row_count == 0 {
        // Nothing appended: the prefix flag (if any) stands.
        return attributes::read_attrs(partition_root)
            .and_then(|f| f.get(&def.name).copied())
            .or(Some(true));
    }
    let seg_path = partition_root.join(seg_file_name(txid, &def.name));
    let (seg_sorted, seg_first, _) = scan_ts_sorted_prefix(&seg_path, row_count);
    if !seg_sorted {
        return Some(false);
    }
    if start_row == 0 {
        return Some(true);
    }
    let storage = resolve_storage_dir(partition_root);
    let live_path = storage.join(&def.name);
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
fn write_merged_ts_sorted(partition_root: &Path, schema: &[ColumnDef], sorted: bool) -> Result<()> {
    let Some(def) = schema.iter().find(|c| c.ty == ColumnType::Timestamp) else {
        return Ok(());
    };
    let mut flags = attributes::read_attrs(partition_root).unwrap_or_default();
    flags.insert(def.name.clone(), sorted);
    attributes::write_attrs_atomic(partition_root, &flags)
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
    let storage = resolve_storage_dir(partition_root);
    for def in schema {
        let seg = partition_root.join(seg_file_name(txid, &def.name));
        let live = storage.join(&def.name);
        if seg.exists() {
            continue;
        }
        let want = row_count.saturating_mul(def.require_fixed_width()? as u64);
        let live_len = fs::metadata(&live).map(|m| m.len()).unwrap_or(0);
        if live_len == want && want > 0 {
            rename_replace(&live, &seg)?;
            // Restore the empty live placeholder the rename replaced.
            let _ = OpenOptions::new().create(true).append(true).open(&live);
        }
    }
    sync_dir_best_effort(&storage);
    sync_dir_best_effort(partition_root);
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
            let _ = fs::remove_file(partition_root.join(CURRENT_FILE));
            sync_dir_best_effort(partition_root);
        }
    }
    Ok(())
}

/// Fsync every live column file of a partition (by path) plus its
/// directories. Used by the standalone commit's deferred sync
/// after publish (segments + journal retained until this returns).
pub(crate) fn sync_live_partition(partition_root: &Path, schema: &[ColumnDef]) -> Result<()> {
    let storage = resolve_storage_dir(partition_root);
    if storage.is_dir() {
        for def in schema {
            let path = storage.join(&def.name);
            if path.exists() {
                let f = OpenOptions::new().read(true).write(true).open(&path)?;
                f.sync_all()?;
            }
        }
    }
    sync_dir_best_effort(&storage);
    sync_dir_best_effort(partition_root);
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
    let storage = resolve_storage_dir(partition_root);
    // Final timestamp sorted flag, computed BEFORE any byte moves
    // (prefix still intact, segment still in place). Persisted
    // after the merge succeeds; a stale-true flag would corrupt
    // sorted-shortcut query results after a backfill COPY.
    let final_sorted = merged_ts_sorted(partition_root, schema, txid, start_row, row_count);
    if start_row == 0 && row_count > 0 {
        let mut zero_ok = true;
        for def in schema {
            let want = row_count.saturating_mul(def.require_fixed_width()? as u64);
            let seg = partition_root.join(seg_file_name(txid, &def.name));
            let seg_full = fs::metadata(&seg).is_ok_and(|m| m.len() == want);
            let live_len = fs::metadata(storage.join(&def.name))
                .map(|m| m.len())
                .unwrap_or(0);
            let live_ok = live_len == 0 || live_len == want;
            if !live_ok || (!seg_full && live_len != want) {
                zero_ok = false;
                break;
            }
        }
        if zero_ok {
            fs::create_dir_all(&storage)?;
            for def in schema {
                let seg = partition_root.join(seg_file_name(txid, &def.name));
                if seg.exists() {
                    rename_replace(&seg, &storage.join(&def.name))?;
                    on_renamed()?;
                }
            }
            if let Some(sorted) = final_sorted {
                write_merged_ts_sorted(partition_root, schema, sorted)?;
            }
            sync_dir_best_effort(&storage);
            sync_dir_best_effort(partition_root);
            return Ok(());
        }
    }
    for def in schema {
        def.require_fixed_width()?;
        let seg = partition_root.join(seg_file_name(txid, &def.name));
        let want = row_count.saturating_mul(def.width() as u64);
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
    fs::create_dir_all(&storage)?;
    let mut buf = vec![0u8; 1024 * 1024];
    for def in schema {
        let seg_path = partition_root.join(seg_file_name(txid, &def.name));
        let live_path = storage.join(&def.name);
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
    if let Some(sorted) = final_sorted {
        write_merged_ts_sorted(partition_root, schema, sorted)?;
    }
    sync_dir(partition_root)?;
    Ok(())
}

/// Delete one transaction's segment files and staging generation
/// directory inside a partition root (best-effort; missing is fine).
pub(crate) fn delete_tx_staging_in_partition(partition_root: &Path, txid: u64) {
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
        for table in tables.flatten() {
            if !table.path().is_dir() {
                continue;
            }
            let Ok(children) = fs::read_dir(table.path()) else {
                continue;
            };
            for child in children.flatten() {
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
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Standalone COPY journals (design §2.2/§2.4 step 3): `<root>/.tx/copy-<txid>`,
// length+CRC framed append records. A torn tail (short frame or CRC
// mismatch) parses as absent — the whole record is the atomic unit.
// ---------------------------------------------------------------------------

const JOURNAL_FRAME_MAX: usize = 16 * 1024 * 1024;

#[allow(dead_code)] // journal writers are driven by the A3 frontend / tx::CopyJournal
fn jw_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}
#[allow(dead_code)]
fn jw_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}
#[allow(dead_code)]
fn jw_str(out: &mut Vec<u8>, s: &str) {
    jw_u32(out, s.len() as u32);
    out.extend_from_slice(s.as_bytes());
}

struct JournalReader<'a> {
    buf: &'a [u8],
    pos: usize,
}
impl<'a> JournalReader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.buf.len().saturating_sub(self.pos) < n {
            return None;
        }
        let s = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Some(s)
    }
    fn u8(&mut self) -> Option<u8> {
        Some(self.take(1)?[0])
    }
    fn u32(&mut self) -> Option<u32> {
        let b = self.take(4)?;
        Some(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }
    fn u64(&mut self) -> Option<u64> {
        let b = self.take(8)?;
        Some(u64::from_le_bytes([
            b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7],
        ]))
    }
    fn string(&mut self) -> Option<String> {
        let len = self.u32()? as usize;
        String::from_utf8(self.take(len)?.to_vec()).ok()
    }
    fn done(&self) -> bool {
        self.pos == self.buf.len()
    }
}

/// One parsed standalone COPY journal record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CopyJournalRecord {
    Begin {
        txid: u64,
        table: String,
        schema_version: u64,
    },
    Touch {
        txid: u64,
        date: crate::types::Date,
        /// Placement tag (0=InPlace, 1=NewPartition, 2=Segment).
        placement: u8,
        start_row: u64,
    },
    Commit {
        txid: u64,
        table: String,
        schema_version: u64,
        /// (date, placement tag, start_row, row_count)
        partitions: Vec<(crate::types::Date, u8, u64, u64)>,
    },
}

#[allow(dead_code)] // used by `tx::CopyJournal` (A3 frontend)
pub(crate) fn journal_encode_begin(txid: u64, table: &str, schema_version: u64) -> Vec<u8> {
    let mut out = vec![1u8];
    jw_u64(&mut out, txid);
    jw_str(&mut out, table);
    jw_u64(&mut out, schema_version);
    out
}

#[allow(dead_code)]
pub(crate) fn journal_encode_touch(
    txid: u64,
    date: crate::types::Date,
    placement: u8,
    start_row: u64,
) -> Vec<u8> {
    let mut out = vec![2u8];
    jw_u64(&mut out, txid);
    jw_str(&mut out, &date.to_string());
    out.push(placement);
    jw_u64(&mut out, start_row);
    out
}

#[allow(dead_code)]
pub(crate) fn journal_encode_commit(
    txid: u64,
    table: &str,
    schema_version: u64,
    partitions: &[(crate::types::Date, u8, u64, u64)],
) -> Vec<u8> {
    let mut out = vec![3u8];
    jw_u64(&mut out, txid);
    jw_str(&mut out, table);
    jw_u64(&mut out, schema_version);
    jw_u32(&mut out, partitions.len() as u32);
    for (date, placement, start_row, row_count) in partitions {
        jw_str(&mut out, &date.to_string());
        out.push(*placement);
        jw_u64(&mut out, *start_row);
        jw_u64(&mut out, *row_count);
    }
    out
}

fn journal_decode_record(payload: &[u8]) -> Option<CopyJournalRecord> {
    let mut r = JournalReader {
        buf: payload,
        pos: 0,
    };
    let rec = match r.u8()? {
        1 => CopyJournalRecord::Begin {
            txid: r.u64()?,
            table: r.string()?,
            schema_version: r.u64()?,
        },
        2 => {
            let txid = r.u64()?;
            let date_s = r.string()?;
            let date = crate::types::Date::parse(&date_s).ok()?;
            let placement = r.u8()?;
            if placement > 2 {
                return None;
            }
            let start_row = r.u64()?;
            CopyJournalRecord::Touch {
                txid,
                date,
                placement,
                start_row,
            }
        }
        3 => {
            let txid = r.u64()?;
            let table = r.string()?;
            let schema_version = r.u64()?;
            let count = r.u32()? as usize;
            if count > 100_000
                || count
                    .checked_mul(21)
                    .is_none_or(|need| need > payload.len())
            {
                return None;
            }
            let mut partitions = Vec::with_capacity(count);
            for _ in 0..count {
                let date_s = r.string()?;
                let date = crate::types::Date::parse(&date_s).ok()?;
                let placement = r.u8()?;
                if placement > 2 {
                    return None;
                }
                let start_row = r.u64()?;
                let row_count = r.u64()?;
                partitions.push((date, placement, start_row, row_count));
            }
            CopyJournalRecord::Commit {
                txid,
                table,
                schema_version,
                partitions,
            }
        }
        _ => return None,
    };
    if r.done() {
        Some(rec)
    } else {
        None
    }
}

/// Append one framed journal record (`[len u32][crc32c u32][payload]`)
/// without syncing — callers fsync per the durability cadence
/// (BEGIN before first touch chunk, COMMIT after column fsyncs).
#[allow(dead_code)]
pub(crate) fn journal_append_record(file: &mut File, payload: &[u8]) -> Result<()> {
    use std::io::Write;
    let mut frame = Vec::with_capacity(payload.len() + 8);
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend_from_slice(&crate::repl::log::crc32c(payload).to_le_bytes());
    frame.extend_from_slice(payload);
    file.write_all(&frame)?;
    Ok(())
}

/// Parse framed journal bytes, stopping at the first torn/bad frame
/// (a torn COMMIT parses as absent — design §2.2 rule).
pub(crate) fn journal_parse(bytes: &[u8]) -> Vec<CopyJournalRecord> {
    let mut out = Vec::new();
    let mut pos = 0usize;
    while pos + 8 <= bytes.len() {
        let len = u32::from_le_bytes([bytes[pos], bytes[pos + 1], bytes[pos + 2], bytes[pos + 3]])
            as usize;
        let crc = u32::from_le_bytes([
            bytes[pos + 4],
            bytes[pos + 5],
            bytes[pos + 6],
            bytes[pos + 7],
        ]);
        pos += 8;
        if len > JOURNAL_FRAME_MAX || pos + len > bytes.len() {
            break;
        }
        let payload = &bytes[pos..pos + len];
        if crate::repl::log::crc32c(payload) != crc {
            break;
        }
        let Some(rec) = journal_decode_record(payload) else {
            break;
        };
        out.push(rec);
        pos += len;
    }
    out
}

fn journal_partition_schema(
    root: &Path,
    table: &str,
    date: crate::types::Date,
) -> Result<Vec<ColumnDef>> {
    let path = root.join(date.to_string()).join(table).join(".schema");
    crate::types::read_schema_file(&path)
}

/// Standalone COPY journal recovery (design §2.4 step 3), run by
/// `Database::recover_all` after per-partition min-length recovery
/// and before generation cleanup: journals are processed in txid
/// (creation) order. `COMMIT` journals roll forward per placement
/// (a short fsynced staging is a hard open error); `BEGIN`-only
/// journals truncate in-place tails to their recorded starts and
/// delete staging. Every processed journal file is deleted last.
pub(crate) fn recover_copy_journals(root: &Path) -> Result<()> {
    let tx_dir = root.join(".tx");
    let Ok(entries) = fs::read_dir(&tx_dir) else {
        return Ok(());
    };
    let mut journals: Vec<(u64, PathBuf)> = Vec::new();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(rest) = name.strip_prefix("copy-") else {
            continue;
        };
        if let Ok(txid) = rest.parse::<u64>() {
            journals.push((txid, entry.path()));
        }
    }
    journals.sort_by_key(|(txid, _)| *txid);
    for (txid, path) in journals {
        let bytes = fs::read(&path)?;
        let records = journal_parse(&bytes);
        let mine: Vec<&CopyJournalRecord> = records
            .iter()
            .filter(|r| match r {
                CopyJournalRecord::Begin { txid: t, .. }
                | CopyJournalRecord::Touch { txid: t, .. }
                | CopyJournalRecord::Commit { txid: t, .. } => *t == txid,
            })
            .collect();
        let begin = mine.iter().find_map(|r| match r {
            CopyJournalRecord::Begin {
                table,
                schema_version,
                ..
            } => Some((table.clone(), *schema_version)),
            _ => None,
        });
        let commit = mine.iter().find_map(|r| match r {
            CopyJournalRecord::Commit { partitions, .. } => Some(partitions.clone()),
            _ => None,
        });
        if let (Some((table, _ver)), Some(parts)) = (begin.clone(), commit.clone()) {
            // Roll forward (design §2.4 step 3, COMMIT).
            for (date, placement, start_row, row_count) in &parts {
                let part_root = root.join(date.to_string()).join(&table);
                let schema = journal_partition_schema(root, &table, *date).map_err(|e| {
                    Error::CorruptColumnFile(format!(
                        "COPY journal commit for tx {txid} ({table} {date}): \
                         cannot roll forward, partition schema unreadable: {e}"
                    ))
                })?;
                match placement {
                    0 => {
                        // InPlace: columns were fsynced before the
                        // COMMIT record; verify lengths, then the
                        // map derives from physical at open.
                        let end = start_row.saturating_add(*row_count);
                        let phys = live_partition_rows(&part_root, &schema) as u64;
                        if phys < end {
                            return Err(Error::CorruptColumnFile(format!(
                                "COPY journal commit for tx {txid} ({table} {date} InPlace): \
                                 physical rows {phys} < committed end {end} \
                                 (fsynced columns short — external damage)"
                            )));
                        }
                        if phys > end {
                            truncate_partition_tail(&part_root, &schema, end)?;
                        }
                    }
                    1 => {
                        let rows = publish_new_partition(&part_root, txid, &schema, *row_count)?;
                        if rows as u64 != *row_count {
                            return Err(Error::CorruptColumnFile(format!(
                                "COPY journal commit for tx {txid} ({table} {date} \
                                 NewPartition): live rows {rows} != committed {row_count}"
                            )));
                        }
                    }
                    _ => {
                        // Segment: merge-append at the recorded
                        // start (redo truncates + re-copies).
                        let phys = live_partition_rows(&part_root, &schema) as u64;
                        if phys < *start_row {
                            return Err(Error::CorruptColumnFile(format!(
                                "COPY journal commit for tx {txid} ({table} {date} Segment): \
                                 physical rows {phys} < merge start {start_row}"
                            )));
                        }
                        // Idempotent-complete: physical rows already
                        // at the merged end AND no segment files left
                        // mean the merge finished, its sync completed
                        // and staging was deleted before the crash
                        // (journal deletion is last) — re-merging
                        // would demand segment files that no longer
                        // exist. Token/commit-lock discipline means
                        // phys == end is reachable only via this
                        // transaction's own merge. When segments
                        // remain (standalone deferred sync had not
                        // finished), re-merge in place: overwrites
                        // `[start, end)` idempotently, preserves any
                        // INSERT tail beyond `end`, and syncs.
                        let segments_remain = schema
                            .iter()
                            .any(|def| part_root.join(seg_file_name(txid, &def.name)).exists());
                        if phys != start_row.saturating_add(*row_count) || segments_remain {
                            merge_segment_into_live(
                                &part_root,
                                &schema,
                                txid,
                                *start_row,
                                *row_count,
                                true,
                                &mut || Ok(()),
                            )?;
                        }
                    }
                }
                delete_tx_staging_in_partition(&part_root, txid);
            }
        } else if let Some((table, _ver)) = begin {
            // BEGIN only: truncate in-place tails to recorded
            // starts (token exclusivity bounds the cut, §2.3
            // rule (b)), delete staging.
            for rec in &mine {
                if let CopyJournalRecord::Touch {
                    date,
                    placement: 0,
                    start_row,
                    ..
                } = rec
                {
                    let part_root = root.join(date.to_string()).join(&table);
                    if part_root.is_dir() {
                        if let Ok(schema) = journal_partition_schema(root, &table, *date) {
                            truncate_partition_tail(&part_root, &schema, *start_row)?;
                        }
                    }
                }
            }
            for rec in &mine {
                if let CopyJournalRecord::Touch { date, .. } = rec {
                    let part_root = root.join(date.to_string()).join(&table);
                    delete_tx_staging_in_partition(&part_root, txid);
                }
            }
        }
        // The transaction is resolved by recovery either way.
        // Journal deleted last (after its roll-forward/truncation),
        // so a crash mid-recovery replays the same steps idempotently.
        let _ = fs::remove_file(&path);
    }
    Ok(())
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
        let mut rows: Option<usize> = None;
        for def in schema {
            let meta = fs::metadata(dir.join(&def.name)).ok()?;
            let width = def.width() as u64;
            if width == 0 || meta.len() % width != 0 {
                return None;
            }
            let r = (meta.len() / width) as usize;
            match rows {
                None => rows = Some(r),
                Some(prev) if prev == r => {}
                Some(_) => return None,
            }
        }
        rows
    }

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
        if name.starts_with(".seal-") {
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
            // Newer than live: remove only a torn, never-flipped
            // generation (incomplete under a known schema).
            match schema {
                Some(schema) => complete_rows(path, schema).is_none(),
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

/// Rows (summed across columns) beyond which a truncation can no
/// longer be explained by one torn append batch. Every writer in
/// this engine issues statement-sized batches (SQL `INSERT` values
/// lists and COPY chunks are bounded well below this), so dropping
/// more than this many rows means something else went wrong (bad
/// copy, external damage): the cut bytes are then quarantined to
/// `<col>.quarantine-*` files instead of deleted outright. The
/// partition is still truncated to a readable common row count.
const IMPLAUSIBLE_TORN_ROWS: usize = 1_000_000;

/// Copy the suffix of `file_path` starting at byte `from` into a
/// quarantine file beside it and fsync it; returns the new path.
/// Used before destructive truncation of implausible row counts so
/// the bytes survive for manual salvage.
fn quarantine_suffix(file_path: &Path, from: u64) -> Result<PathBuf> {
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

/// Streaming `is_sorted` over a little-endian i64 file (constant
/// memory, unlike reading the whole column). Returns `None` on any
/// I/O error. Assumes whole elements only (recovery truncates
/// partial tails before calling).
fn is_sorted_i64_file(path: &Path) -> Option<bool> {
    use std::io::Read;
    let mut file = File::open(path).ok()?;
    let mut prev: Option<i64> = None;
    let mut carry: Vec<u8> = Vec::new();
    let mut buf = [0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf).ok()?;
        if n == 0 {
            break;
        }
        carry.extend_from_slice(&buf[..n]);
        let whole = carry.len() / 8 * 8;
        for chunk in carry[..whole].as_chunks::<8>().0 {
            let v = i64::from_le_bytes(*chunk);
            if prev.is_some_and(|p| v < p) {
                return Some(false);
            }
            prev = Some(v);
        }
        carry.drain(..whole);
    }
    Some(true)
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
    recover_partition_dir_inner(path, schema, true)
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
) -> Result<RecoveryReport> {
    recover_partition_dir_inner(path, schema, false)
}

fn recover_partition_dir_inner(
    path: &Path,
    schema: &[ColumnDef],
    cleanup_gens: bool,
) -> Result<RecoveryReport> {
    let mut report = RecoveryReport::empty(path.to_path_buf());
    if !path.is_dir() {
        return Ok(report);
    }
    // Variable-tier numeric columns have no fixed width to derive
    // rows from (task N6); fail cleanly rather than dividing by 0.
    for column in schema {
        column.require_fixed_width()?;
    }
    let mut storage = resolve_storage_dir(path);
    // Phase A (read-only): snapshot column metadata. The missing-file
    // check runs before ANY modification (including generation
    // cleanup) so a corrupt partition is left byte-for-byte intact.
    let mut row_counts: Vec<usize> = Vec::with_capacity(schema.len());
    let mut any_missing = false;
    let mut any_nonempty_present = false;
    for column in schema {
        let file_path = storage.join(&column.name);
        match fs::metadata(&file_path) {
            Ok(meta) => {
                if meta.len() > 0 {
                    any_nonempty_present = true;
                }
                let width = column.width() as u64;
                let partial = (meta.len() % width) as usize;
                report.partial_bytes_dropped = report.partial_bytes_dropped.saturating_add(partial);
                row_counts.push((meta.len() / width) as usize);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                any_missing = true;
                row_counts.push(0);
            }
            Err(e) => return Err(Error::Io(e)),
        }
    }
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
            row_counts.clear();
            any_missing = false;
            any_nonempty_present = false;
            report.partial_bytes_dropped = 0;
            for column in schema {
                let file_path = storage.join(&column.name);
                match fs::metadata(&file_path) {
                    Ok(meta) => {
                        if meta.len() > 0 {
                            any_nonempty_present = true;
                        }
                        let width = column.width() as u64;
                        let partial = (meta.len() % width) as usize;
                        report.partial_bytes_dropped =
                            report.partial_bytes_dropped.saturating_add(partial);
                        row_counts.push((meta.len() / width) as usize);
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        any_missing = true;
                        row_counts.push(0);
                    }
                    Err(e) => return Err(Error::Io(e)),
                }
            }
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
    let min_rows = row_counts.iter().copied().min().unwrap_or(0);
    report.row_count = min_rows;
    let mut rows_dropped_total: usize = 0;
    for &rows in row_counts.iter() {
        rows_dropped_total = rows_dropped_total.saturating_add(rows.saturating_sub(min_rows));
    }
    report.rows_dropped = rows_dropped_total;
    let implausible = rows_dropped_total > IMPLAUSIBLE_TORN_ROWS;
    if implausible {
        for (column, &rows) in schema.iter().zip(row_counts.iter()) {
            if rows > min_rows {
                let desired = (min_rows as u64).saturating_mul(column.width() as u64);
                let q = quarantine_suffix(&storage.join(&column.name), desired)?;
                report.quarantined_files.push(q);
            }
        }
    }
    for column in schema.iter() {
        let file_path = storage.join(&column.name);
        if let Ok(meta) = fs::metadata(&file_path) {
            let desired = (min_rows as u64).saturating_mul(column.width() as u64);
            if meta.len() != desired {
                let file = OpenOptions::new().write(true).open(&file_path)?;
                file.set_len(desired)?;
                // F-06: sync each truncation so it is durable as a
                // unit with the `.attrs` repair it justifies below;
                // an unsynced set_len can revert on power loss
                // while the repaired flag persists (stale sorted).
                file.sync_all()?;
            }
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
    let attrs_path = path.join(".attrs");
    let live_cluster_pi: Option<(String, PartedIndex)> = schema
        .iter()
        .filter(|c| c.ty == ColumnType::Symbol)
        .find_map(|column| match PartedIndex::load(&storage, &column.name) {
            Ok(Some(pi)) if pi.body_rows() <= min_rows => Some((column.name.clone(), pi)),
            _ => None,
        });
    let live_cluster = live_cluster_pi.as_ref().map(|(name, _)| name.clone());
    if attrs_path.exists() || live_cluster.is_some() {
        if let Some(def) = schema.iter().find(|c| c.ty == ColumnType::Timestamp) {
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
                let computed = is_sorted_i64_file(&storage.join(&def.name));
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
    for column in schema.iter().filter(|c| c.ty == ColumnType::Symbol) {
        let gidx_path = GroupIndex::file_path(&storage, &column.name);
        if gidx_path.exists() && GroupIndex::load(&storage, &column.name, min_rows).is_none() {
            let _ = fs::remove_file(&gidx_path);
            report.discarded_gidx.push(column.name.clone());
        }
        let parted_path = PartedIndex::file_path(&storage, &column.name);
        if parted_path.exists() {
            let invalid = match PartedIndex::load(&storage, &column.name) {
                Ok(Some(pi)) => pi.body_rows() > min_rows,
                _ => true,
            };
            if invalid {
                let _ = fs::remove_file(&parted_path);
            }
        }
    }
    Ok(report)
}

/// Read view over one partition directory, with lazy per-column mmap caching.
#[derive(Debug)]
pub struct Partition {
    path: PathBuf,
    /// Live column-file directory (`CURRENT` generation or the root
    /// itself for legacy generation 0). Resolved at open; snapshot
    /// clones keep pointing at the generation they opened, so a
    /// concurrent seal flip never changes an in-flight snapshot.
    storage_dir: PathBuf,
    date: Date,
    table: String,
    schema: Vec<ColumnDef>,
    // Shared with snapshot clones (see `snapshot_clone`): the mmap cells,
    // attribute caches and build counter live in `Arc`s so a per-query
    // snapshot handle can share the expensive state while keeping its
    // own opened-columns list and row-count watermark.
    mmaps: Arc<Vec<OnceLock<Option<Arc<Mmap>>>>>,
    opened: Mutex<Vec<String>>,
    attrs_cache: Arc<Mutex<Option<BTreeMap<String, bool>>>>,
    gidx_cache: Arc<Mutex<HashMap<String, Arc<GroupIndex>>>>,
    gidx_builds: Arc<AtomicUsize>,
    row_count_hint: Mutex<Option<usize>>,
    /// Loaded parted indexes by column (only `Some` entries cached;
    /// absence is rechecked cheaply via file existence at load time).
    parted_cache: Arc<Mutex<HashMap<String, Arc<PartedIndex>>>>,
    /// Cached cluster column from `.attrs` (double option: outer =
    /// resolved).
    cluster_cache: Arc<Mutex<Option<Option<String>>>>,
    /// Tombstone state pinned to this handle (design §4.3/§10.1).
    /// `None` = no live `.deleted` pointer (the pre-DELETE default —
    /// every existing constructor is unaffected). Plain per-handle
    /// value (not shared-`Arc<Mutex>` like the mmap caches):
    /// [`Partition::snapshot_clone`] copies it, so a query snapshot
    /// keeps the pre-publish state for its whole duration even if
    /// the template is later re-seeded (task 3) / published (task 5).
    deleted_state: Option<Arc<DeletedState>>,
}

impl Partition {
    pub(crate) fn new(path: PathBuf, date: Date, table: String, schema: Vec<ColumnDef>) -> Self {
        let column_count = schema.len();
        let storage_dir = resolve_storage_dir(&path);
        Partition {
            path,
            storage_dir,
            date,
            table,
            schema,
            mmaps: Arc::new((0..column_count).map(|_| OnceLock::new()).collect()),
            opened: Mutex::new(Vec::new()),
            attrs_cache: Arc::new(Mutex::new(None)),
            gidx_cache: Arc::new(Mutex::new(HashMap::new())),
            gidx_builds: Arc::new(AtomicUsize::new(0)),
            row_count_hint: Mutex::new(None),
            parted_cache: Arc::new(Mutex::new(HashMap::new())),
            cluster_cache: Arc::new(Mutex::new(None)),
            deleted_state: None,
        }
    }

    /// Directory holding this partition's live column files (see
    /// [`resolve_storage_dir`]); equals [`Partition::path`] for
    /// legacy (generation 0) partitions.
    pub fn storage_dir(&self) -> &Path {
        &self.storage_dir
    }

    /// Cluster column recorded in `.attrs` (`cluster <col>` line), if
    /// this partition's body was sealed symbol-clustered.
    pub fn cluster_column(&self) -> Option<String> {
        {
            let cache = crate::lock(&self.cluster_cache);
            if let Some(v) = cache.as_ref() {
                return v.clone();
            }
        }
        let value = attributes::read_cluster(&self.path);
        let mut cache = crate::lock(&self.cluster_cache);
        *cache = Some(value.clone());
        value
    }

    /// Parted index for `column` when this partition's live
    /// generation carries `<column>.parted`; `None` otherwise.
    /// Corrupt `.parted` files and indexes whose body exceeds the
    /// live row count are [`Error::CorruptColumnFile`] — never a
    /// panic, never silently wrong slices.
    pub fn parted_index(&self, column: &str) -> Result<Option<Arc<PartedIndex>>> {
        {
            let cache = crate::lock(&self.parted_cache);
            if let Some(pi) = cache.get(column) {
                return Ok(Some(Arc::clone(pi)));
            }
        }
        let loaded = PartedIndex::load(&self.storage_dir, column)?;
        let Some(pi) = loaded else {
            return Ok(None);
        };
        if pi.body_rows() > self.metadata_row_count()? {
            return Err(Error::CorruptColumnFile(format!(
                "parted index for {column:?}: body_rows {} exceeds partition rows",
                pi.body_rows()
            )));
        }
        let arc = Arc::new(pi);
        let mut cache = crate::lock(&self.parted_cache);
        if let Some(existing) = cache.get(column) {
            return Ok(Some(Arc::clone(existing)));
        }
        cache.insert(column.to_string(), Arc::clone(&arc));
        Ok(Some(arc))
    }

    /// The parted index for this partition's cluster column, if any.
    pub fn cluster_parted_index(&self) -> Result<Option<(String, Arc<PartedIndex>)>> {
        let Some(col) = self.cluster_column() else {
            return Ok(None);
        };
        Ok(self.parted_index(&col)?.map(|pi| (col, pi)))
    }

    /// Partition directory, e.g. `<root>/2026.12.11/trades`.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The partition date.
    pub fn date(&self) -> Date {
        self.date
    }

    /// Owning table name.
    pub fn table(&self) -> &str {
        &self.table
    }

    /// Schema of the owning table.
    pub fn schema(&self) -> &[ColumnDef] {
        &self.schema
    }

    /// A per-query snapshot handle sharing this partition's mmaps,
    /// attribute caches and grouped indexes, but with a fresh
    /// opened-columns list and the given immutable row-count watermark.
    /// Rows appended after the watermark are invisible through the
    /// snapshot (`PartitionSource` truncates slices to it, and
    /// `group_index` slices to it via the hint).
    pub(crate) fn snapshot_clone(&self, row_count: usize) -> Partition {
        Partition {
            path: self.path.clone(),
            storage_dir: self.storage_dir.clone(),
            date: self.date,
            table: self.table.clone(),
            schema: self.schema.clone(),
            mmaps: Arc::clone(&self.mmaps),
            opened: Mutex::new(Vec::new()),
            attrs_cache: Arc::clone(&self.attrs_cache),
            gidx_cache: Arc::clone(&self.gidx_cache),
            gidx_builds: Arc::clone(&self.gidx_builds),
            row_count_hint: Mutex::new(Some(row_count)),
            parted_cache: Arc::clone(&self.parted_cache),
            cluster_cache: Arc::clone(&self.cluster_cache),
            deleted_state: self.deleted_state.clone(),
        }
    }

    /// Tombstone state pinned to this handle (design §4.3): `None`
    /// when the partition has no live `.deleted` pointer. Readers
    /// (task 4) treat `None` exactly as before DELETE existed.
    #[allow(dead_code)] // read by task 4 reader integration
    pub fn deleted_state(&self) -> Option<&Arc<DeletedState>> {
        self.deleted_state.as_ref()
    }

    /// Pin (or clear) this handle's tombstone state. Seeding at open
    /// is task 3; publish is task 5. Snapshot clones keep their own
    /// pin regardless of later calls on the template.
    #[allow(dead_code)] // driven by tasks 3/5 seeding + publish
    pub(crate) fn set_deleted_state(&mut self, state: Option<Arc<DeletedState>>) {
        self.deleted_state = state;
    }

    /// Pin the row-count watermark returned by [`Partition::row_count`]
    /// (used for cached template partitions).
    pub(crate) fn set_row_count_hint(&self, row_count: usize) {
        *crate::lock(&self.row_count_hint) = Some(row_count);
    }

    /// Grouped indexes already cached in this handle (column -> index),
    /// for transfer across a cache refresh.
    pub(crate) fn cached_group_indexes(&self) -> Vec<(String, Arc<GroupIndex>)> {
        crate::lock(&self.gidx_cache)
            .iter()
            .map(|(c, g)| (c.clone(), Arc::clone(g)))
            .collect()
    }

    /// Seed the grouped-index cache (used when refreshing a cached
    /// partition after appends, with an incrementally extended index).
    pub(crate) fn seed_group_index(&self, column: &str, index: Arc<GroupIndex>) {
        crate::lock(&self.gidx_cache)
            .entry(column.to_string())
            .or_insert(index);
    }

    /// Whether this partition has been sealed with [`Partition::close`]
    /// (a `.closed` marker file exists). Closed partitions reject appends.
    pub fn is_closed(&self) -> bool {
        self.path.join(".closed").exists()
    }

    /// Recover this partition from a torn append (see
    /// [`recover_partition_dir`]), dropping cached mappings/indexes so
    /// later reads re-map the truncated files. Does not write `.closed`.
    pub fn recover(&mut self) -> Result<RecoveryReport> {
        let report = recover_partition_dir(&self.path, &self.schema)?;
        self.storage_dir = resolve_storage_dir(&self.path);
        let column_count = self.schema.len();
        self.mmaps = Arc::new((0..column_count).map(|_| OnceLock::new()).collect());
        crate::lock(&self.opened).clear();
        crate::lock(&self.gidx_cache).clear();
        crate::lock(&self.parted_cache).clear();
        *crate::lock(&self.cluster_cache) = None;
        *crate::lock(&self.attrs_cache) = None;
        *crate::lock(&self.row_count_hint) = None;
        // Recovered handles re-seed tombstones at open (task 3);
        // never carry a pre-recovery pin across truncation.
        self.deleted_state = None;
        Ok(report)
    }

    /// Seal this partition: write the `.closed` marker (persisted on disk, so the
    /// partition stays immutable after reopen) and drop cached mappings.
    ///
    /// Note this does not flush any writer owned by the [`crate::Table`] that
    /// produced this partition; use `Table::flush` / `Table::close_partition`
    /// to flush-then-seal through the writing handle.
    pub fn close(&mut self) -> Result<()> {
        fs::create_dir_all(&self.path)?;
        // Persist the sorted attribute (computing it lazily if the
        // partition predates `.attrs`) so reopen restores it.
        let _ = self.persist_attrs();
        write_closed_marker(&self.path)?;
        self.storage_dir = resolve_storage_dir(&self.path);
        let column_count = self.schema.len();
        self.mmaps = Arc::new((0..column_count).map(|_| OnceLock::new()).collect());
        crate::lock(&self.opened).clear();
        crate::lock(&self.gidx_cache).clear();
        crate::lock(&self.parted_cache).clear();
        *crate::lock(&self.cluster_cache) = None;
        *crate::lock(&self.row_count_hint) = None;
        self.deleted_state = None;
        Ok(())
    }

    /// Designated timestamp column: the first `TIMESTAMP` schema column.
    pub fn designated_ts_column(&self) -> Option<&ColumnDef> {
        self.schema.iter().find(|c| c.ty == ColumnType::Timestamp)
    }

    /// Persisted `sorted` attribute for `column` (see module docs).
    ///
    /// Reads `.attrs` when present; otherwise computes the flag by
    /// scanning the column once and caches it in this handle (persisted
    /// on [`Partition::close`]). Errors when `column` is missing or not
    /// a timestamp column (in the compute path).
    pub fn sorted_attr(&self, column: &str) -> Result<bool> {
        {
            let cache = crate::lock(&self.attrs_cache);
            if let Some(flags) = cache.as_ref() {
                if let Some(&v) = flags.get(column) {
                    return Ok(v);
                }
            }
        }
        if let Some(flags) = attributes::read_attrs(&self.path) {
            let value = flags.get(column).copied();
            if let Some(value) = value {
                let mut cache = crate::lock(&self.attrs_cache);
                let entry = cache.get_or_insert_with(BTreeMap::new);
                entry.insert(column.to_string(), value);
                return Ok(value);
            }
            // `.attrs` exists but has no entry for this column: fall
            // through to computing it (older files may predate the col).
            let computed = attributes::is_sorted(self.timestamp_column(column)?);
            let mut cache = crate::lock(&self.attrs_cache);
            cache
                .get_or_insert_with(BTreeMap::new)
                .insert(column.to_string(), computed);
            return Ok(computed);
        }
        let computed = attributes::is_sorted(self.timestamp_column(column)?);
        {
            let mut cache = crate::lock(&self.attrs_cache);
            cache
                .get_or_insert_with(BTreeMap::new)
                .insert(column.to_string(), computed);
        }
        Ok(computed)
    }

    /// Write cached `.attrs` flags to disk (temp + rename), computing
    /// the designated timestamp column's flag first if unknown.
    pub fn persist_attrs(&self) -> Result<()> {
        {
            let cache = crate::lock(&self.attrs_cache);
            let known = cache.as_ref().is_some_and(|f| f.values().next().is_some());
            if known {
                drop(cache);
                let flags = crate::lock(&self.attrs_cache).clone().unwrap_or_default();
                return attributes::write_attrs_atomic(&self.path, &flags);
            }
        }
        let mut flags = attributes::read_attrs(&self.path).unwrap_or_default();
        if let Some(def) = self.designated_ts_column() {
            let name = def.name.clone();
            if let std::collections::btree_map::Entry::Vacant(entry) = flags.entry(name) {
                if let Ok(slice) = self.timestamp_column(entry.key()) {
                    entry.insert(attributes::is_sorted(slice));
                }
            }
        }
        {
            let mut cache = crate::lock(&self.attrs_cache);
            let entry = cache.get_or_insert_with(BTreeMap::new);
            for (k, v) in &flags {
                entry.entry(k.clone()).or_insert(*v);
            }
        }
        attributes::write_attrs_atomic(&self.path, &flags)
    }

    /// Grouped index (`symbol -> sorted row positions`) for a symbol
    /// column, per the module docs. Closed partitions load the
    /// persisted `<col>.gidx` (validated; rebuilt and re-persisted when
    /// missing/corrupt); open partitions build lazily in memory.
    pub fn group_index(&self, column: &str) -> Result<Arc<GroupIndex>> {
        let idx = self.typed_index(column, ColumnType::Symbol)?;
        let _ = idx;
        // The cache is shared with the live template (snapshot clones
        // share it), and a template's cached index tracks PHYSICAL
        // rows — extended over appended segments at refresh time —
        // while this handle may be a snapshot pinned to an older
        // published watermark (`row_count` returns the hint then).
        // A cached index is therefore only usable when it covers
        // exactly this handle's row count: an oversized index would
        // hand out positions beyond the watermark (the direct ASOF
        // match then reads published-prefix timestamps through
        // unpublished-tail positions — a torn view), and an
        // undersized one would hide visible rows.
        let rows = self.row_count()?;
        {
            let cache = crate::lock(&self.gidx_cache);
            if let Some(gi) = cache.get(column) {
                if gi.row_count() == rows {
                    return Ok(Arc::clone(gi));
                }
            }
        }
        let closed = self.is_closed();
        let loaded = if closed {
            // Structural load is O(header + offsets); the O(rows)
            // position walk happens here, at first use (once per
            // cached index), not at open/recovery. A position-corrupt
            // file rebuilds (and re-persists) below instead of being
            // trusted as row indexes.
            GroupIndex::load(&self.storage_dir, column, rows).filter(|gi| gi.validate_positions())
        } else {
            None
        };
        let gi = match loaded {
            Some(gi) => gi,
            None => {
                let slice = self.symbol_column(column)?;
                let slice = &slice[..rows.min(slice.len())];
                let built = GroupIndex::build(slice)?;
                self.gidx_builds.fetch_add(1, Ordering::SeqCst);
                if closed {
                    built.save(&self.storage_dir, column)?;
                }
                built
            }
        };
        let arc = Arc::new(gi);
        let mut cache = crate::lock(&self.gidx_cache);
        if let Some(existing) = cache.get(column) {
            if existing.row_count() == rows {
                return Ok(Arc::clone(existing));
            }
            // Stale entry for a different row count (see above):
            // replace it so later callers at this row count hit,
            // and never hand back the mismatched index.
        }
        cache.insert(column.to_string(), Arc::clone(&arc));
        Ok(arc)
    }

    /// Number of group indexes actually built (not loaded from disk)
    /// by this handle — lets tests assert a persisted index was reused
    /// without a rebuild after reopen.
    pub fn group_index_build_count(&self) -> usize {
        self.gidx_builds.load(Ordering::SeqCst)
    }

    /// Number of rows in the partition, derived from column file lengths.
    ///
    /// Uses metadata only — no column file is opened. Errors if a column file
    /// length is not a multiple of its fixed width, or if two columns disagree
    /// on the row count.
    pub fn row_count(&self) -> Result<usize> {
        if let Some(hint) = *crate::lock(&self.row_count_hint) {
            return Ok(hint);
        }
        self.metadata_row_count()
    }

    /// Row count from current column-file lengths, ignoring any pinned
    /// snapshot hint (cache validation).
    pub(crate) fn live_row_count(&self) -> Result<usize> {
        self.metadata_row_count()
    }

    /// Physical rows present in the column files, torn-append-safe:
    /// the minimum over columns of `len / width` (floor), with a
    /// missing file counting as 0. Unlike [`Self::live_row_count`] this
    /// never errors on torn lengths — a column flushed mid-append is
    /// longer than its siblings, so the minimum is exactly the count
    /// of complete rows every column holds. Used to seed the catalog's
    /// visible-row map at open (after recovery) and to validate that
    /// physical rows never lag the published watermark.
    pub(crate) fn physical_min_row_count(&self) -> usize {
        let mut min_rows: Option<usize> = None;
        for column in &self.schema {
            let width = column.width() as u64;
            let count = match fs::metadata(self.storage_dir.join(&column.name)) {
                Ok(metadata) => metadata.len().checked_div(width).map_or(0, |n| n as usize),
                Err(_) => 0,
            };
            min_rows = Some(min_rows.map_or(count, |m: usize| m.min(count)));
        }
        min_rows.unwrap_or(0)
    }

    /// Row count from column-file lengths, retrying briefly on a
    /// transient mismatch. Buffered appends flush column files one
    /// by one, so a concurrent flush can make lengths disagree for a
    /// moment (`column "sym" has 7 rows but earlier columns have 6`
    /// — the Phase 7e `consistent_reads_during_apply` flake); the
    /// flush completes microseconds-to-milliseconds later and the
    /// lengths then agree. A persistent mismatch (real corruption)
    /// still errors once the retry deadline passes.
    fn metadata_row_count(&self) -> Result<usize> {
        // Bounded by wall clock, not attempts: under load the thread
        // flushing the remaining columns may itself be descheduled
        // mid-flush for tens of milliseconds.
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(500);
        loop {
            match self.metadata_row_count_once() {
                Ok(n) => return Ok(n),
                Err(Error::CorruptColumnFile(_)) if std::time::Instant::now() < deadline => {
                    std::thread::yield_now();
                }
                Err(e) => return Err(e),
            }
        }
    }

    fn metadata_row_count_once(&self) -> Result<usize> {
        let mut rows: Option<usize> = None;
        for column in &self.schema {
            let path = self.storage_dir.join(&column.name);
            // A missing column file counts as 0 rows (same invariant
            // as recovery): all-missing/all-empty is a never-written
            // partition (0 rows), but a missing file beside nonempty
            // columns is corruption and surfaces via the mismatch
            // check below instead of silently reading as fewer rows.
            let count = match fs::metadata(&path) {
                Ok(metadata) => {
                    let width = column.require_fixed_width()? as u64;
                    if !metadata.len().is_multiple_of(width) {
                        return Err(Error::CorruptColumnFile(format!(
                            "{}: length {} is not a multiple of width {width}",
                            path.display(),
                            metadata.len()
                        )));
                    }
                    (metadata.len() / width) as usize
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
                Err(e) => return Err(Error::Io(e)),
            };
            match rows {
                None => rows = Some(count),
                Some(previous) if previous != count => {
                    return Err(Error::CorruptColumnFile(format!(
                        "column {:?} has {count} rows but earlier columns have {previous}",
                        column.name
                    )));
                }
                Some(_) => {}
            }
        }
        Ok(rows.unwrap_or_default())
    }

    /// Whether any present column file of this partition holds bytes
    /// (missing-file corruption check for lazy column access).
    fn partition_has_nonempty_column(&self) -> bool {
        self.schema.iter().any(|column| {
            fs::metadata(self.storage_dir.join(&column.name)).is_ok_and(|meta| meta.len() > 0)
        })
    }

    /// Names of columns that have been accessed so far (memory-mapped on first
    /// access; empty/missing files are recorded too, without mapping), in
    /// first-access order. Supports asserting column pruning in tests.
    pub fn opened_columns(&self) -> Vec<String> {
        crate::lock(&self.opened).clone()
    }

    /// Number of distinct columns opened so far.
    pub fn opened_column_count(&self) -> usize {
        crate::lock(&self.opened).len()
    }

    fn record_opened(&self, name: &str) {
        let mut opened = crate::lock(&self.opened);
        if !opened.iter().any(|existing| existing == name) {
            opened.push(name.to_string());
        }
    }

    fn column_index(&self, name: &str) -> Result<usize> {
        match self.schema.iter().position(|c| c.name == name) {
            Some(idx) => Ok(idx),
            None => Err(Error::UnknownColumn(name.to_string())),
        }
    }

    fn typed_index(&self, name: &str, expected: ColumnType) -> Result<usize> {
        let idx = self.column_index(name)?;
        let found = match self.schema.get(idx) {
            Some(column) => column.ty,
            None => return Err(Error::UnknownColumn(name.to_string())),
        };
        if found != expected {
            return Err(Error::ColumnTypeMismatch {
                column: name.to_string(),
                expected,
                found,
            });
        }
        Ok(idx)
    }

    /// Get (mapping on first use) the mmap for schema column `idx`.
    ///
    /// Missing-in-an-empty-partition or zero-length files yield
    /// `None` (an empty column): a zero-length mmap is invalid, so
    /// empty files are never mapped. A missing file beside nonempty
    /// columns is `CorruptColumnFile`.
    fn mmap_for_index(&self, idx: usize) -> Result<Option<Arc<Mmap>>> {
        let cell = match self.mmaps.get(idx) {
            Some(cell) => cell,
            None => {
                return Err(Error::CorruptColumnFile(format!(
                    "internal: no column slot {idx}"
                )))
            }
        };
        if let Some(cached) = cell.get() {
            // Record on cache hits too: a snapshot clone shares the
            // template's mmap cells but has its own opened-columns
            // list, which must reflect this query's accesses.
            if let Some(column) = self.schema.get(idx) {
                self.record_opened(&column.name.clone());
            }
            return Ok(match cached {
                Some(mmap) => Some(Arc::clone(mmap)),
                None => None,
            });
        }
        let column = match self.schema.get(idx) {
            Some(column) => column,
            None => return Err(Error::UnknownColumn(format!("#{idx}"))),
        };
        let path = self.storage_dir.join(&column.name);
        let initialized: Option<Arc<Mmap>> = match fs::metadata(&path) {
            Ok(metadata) => {
                let len = metadata.len();
                if len == 0 {
                    None
                } else {
                    let width = column.require_fixed_width()? as u64;
                    if !len.is_multiple_of(width) {
                        return Err(Error::CorruptColumnFile(format!(
                            "{}: length {len} is not a multiple of width {width}",
                            path.display()
                        )));
                    }
                    let file = File::open(&path)?;
                    // SAFETY: the file was just opened read-only and its length
                    // checked non-zero and width-aligned above. (A concurrent
                    // truncating writer could still invalidate the mapping;
                    // partitions are immutable once written — see crate docs.)
                    let mmap =
                        unsafe { Mmap::map(&file) }.map_err(|e| Error::Mmap(e.to_string()))?;
                    Some(Arc::new(mmap))
                }
            }
            // Missing file: an empty column only when the snapshot
            // holds zero rows (visible-watermark rule, design
            // §4.8: a snapshot with rows > 0 must never read a
            // missing file as empty — a renamed-away partition dir
            // presents exactly this way). Unpinned snapshots fall
            // back to the nonempty-sibling check (same invariant as
            // recovery).
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let hint = *crate::lock(&self.row_count_hint);
                let missing_is_corrupt = match hint {
                    Some(0) => false,
                    Some(_) => true,
                    None => self.partition_has_nonempty_column(),
                };
                if missing_is_corrupt {
                    return Err(Error::CorruptColumnFile(format!(
                        "column file {} is missing beside nonempty columns \
                         in partition {}",
                        path.display(),
                        self.path.display()
                    )));
                }
                None
            }
            Err(e) => return Err(Error::Io(e)),
        };
        self.record_opened(&column.name.clone());
        let stored = cell.get_or_init(|| initialized);
        Ok(match stored {
            Some(mmap) => Some(Arc::clone(mmap)),
            None => None,
        })
    }

    /// Reinterpret mmap bytes as a fixed-width typed slice.
    ///
    /// # Safety
    /// `T` must be one of the engine's plain-old-data column types (`u8`, `i16`,
    /// `i32`, `u32`, `f32`, `i64`, `f64`). Mmap bases are page-aligned, far stricter than the
    /// alignment of any column type, and the byte length is checked to be a
    /// multiple of `size_of::<T>()` before casting.
    unsafe fn cast_slice<'a, T>(bytes: &'a [u8], column: &str) -> Result<&'a [T]> {
        let size = std::mem::size_of::<T>();
        if size == 0 || !bytes.len().is_multiple_of(size) {
            return Err(Error::CorruptColumnFile(format!(
                "column {column:?}: byte length {} is not a multiple of element size {size}",
                bytes.len()
            )));
        }
        if !(bytes.as_ptr() as usize).is_multiple_of(std::mem::align_of::<T>()) {
            return Err(Error::CorruptColumnFile(format!(
                "column {column:?}: mmap base is not aligned for its element type"
            )));
        }
        // SAFETY: length and alignment checked above; `T` is plain-old-data and
        // column files contain exactly `bytes.len() / size` little-endian values
        // (native on all supported targets that matter here; see README).
        Ok(unsafe { std::slice::from_raw_parts(bytes.as_ptr() as *const T, bytes.len() / size) })
    }

    fn typed_slice<'a, T>(&'a self, idx: usize) -> Result<&'a [T]> {
        match self.mmap_for_index(idx)? {
            None => Ok(&[]),
            Some(mmap) => {
                let column_name = match self.schema.get(idx) {
                    Some(column) => column.name.as_str(),
                    None => return Err(Error::UnknownColumn(format!("#{idx}"))),
                };
                let bytes: &[u8] = &mmap;
                // SAFETY: the `Arc<Mmap>` is cached inside `self` and is only
                // dropped by `close(&mut self)`, which cannot run while a
                // `&'a self` borrow (and thus this slice) is outstanding. The
                // returned slice therefore stays valid for `'a` even though the
                // local `Arc` clone is dropped at the end of this function.
                let slice: &[T] = unsafe { Self::cast_slice(bytes, column_name)? };
                Ok(unsafe { std::mem::transmute::<&[T], &'a [T]>(slice) })
            }
        }
    }

    /// Bool column (`&[u8]`, each value 0 or 1) borrowed from the mmap.
    pub fn bool_column(&self, name: &str) -> Result<&[u8]> {
        let idx = self.typed_index(name, ColumnType::Bool)?;
        self.typed_slice(idx)
    }

    /// Short column borrowed from the mmap. [`crate::SHORT_NULL`] marks nulls.
    pub fn short_column(&self, name: &str) -> Result<&[i16]> {
        let idx = self.typed_index(name, ColumnType::Short)?;
        self.typed_slice(idx)
    }

    /// Int column borrowed from the mmap. [`crate::INT_NULL`] marks nulls.
    pub fn int_column(&self, name: &str) -> Result<&[i32]> {
        let idx = self.typed_index(name, ColumnType::Int)?;
        self.typed_slice(idx)
    }

    /// Long column borrowed from the mmap. [`crate::LONG_NULL`] marks nulls.
    pub fn long_column(&self, name: &str) -> Result<&[i64]> {
        let idx = self.typed_index(name, ColumnType::Long)?;
        self.typed_slice(idx)
    }

    /// Real column borrowed from the mmap. NaN marks nulls.
    pub fn real_column(&self, name: &str) -> Result<&[f32]> {
        let idx = self.typed_index(name, ColumnType::Real)?;
        self.typed_slice(idx)
    }

    /// Float column borrowed from the mmap. NaN marks nulls.
    pub fn float_column(&self, name: &str) -> Result<&[f64]> {
        let idx = self.typed_index(name, ColumnType::Float)?;
        self.typed_slice(idx)
    }

    /// Symbol column (dictionary indexes) borrowed from the mmap.
    /// [`crate::SYMBOL_NULL`] marks nulls.
    pub fn symbol_column(&self, name: &str) -> Result<&[u32]> {
        let idx = self.typed_index(name, ColumnType::Symbol)?;
        self.typed_slice(idx)
    }

    /// Timestamp column (ns since epoch) borrowed from the mmap.
    /// [`crate::TIMESTAMP_NULL`] marks nulls.
    pub fn timestamp_column(&self, name: &str) -> Result<&[i64]> {
        let idx = self.typed_index(name, ColumnType::Timestamp)?;
        self.typed_slice(idx)
    }

    /// Any column as a [`ColumnSlice`], dispatching on the schema type.
    pub fn column(&self, name: &str) -> Result<ColumnSlice<'_>> {
        let idx = self.column_index(name)?;
        let ty = match self.schema.get(idx) {
            Some(column) => column.ty,
            None => return Err(Error::UnknownColumn(name.to_string())),
        };
        Ok(match ty {
            ColumnType::Bool => ColumnSlice::Bool(self.bool_column(name)?),
            ColumnType::Short => ColumnSlice::Short(self.short_column(name)?),
            ColumnType::Int => ColumnSlice::Int(self.int_column(name)?),
            ColumnType::Long => ColumnSlice::Long(self.long_column(name)?),
            ColumnType::Real => ColumnSlice::Real(self.real_column(name)?),
            ColumnType::Float => ColumnSlice::Float(self.float_column(name)?),
            ColumnType::Symbol => ColumnSlice::Symbol(self.symbol_column(name)?),
            ColumnType::Timestamp => ColumnSlice::Timestamp(self.timestamp_column(name)?),
            // Numeric storage (fixed tiers and variable tier) lands
            // in tasks N3/N6; the schema representation is already
            // plumbed (typmod), so fail cleanly here.
            ColumnType::Numeric => {
                return Err(Error::Unsupported(format!(
                    "numeric column {name:?} has no storage slice until task N3"
                )))
            }
        })
    }

    /// Verify the named timestamp column is non-decreasing (the `sorted`
    /// attribute). Thin wrapper over [`crate::is_sorted`]; errors if the column
    /// is missing or is not a timestamp column.
    pub fn is_sorted(&self, column: &str) -> Result<bool> {
        Ok(attributes::is_sorted(self.timestamp_column(column)?))
    }

    /// Alias for [`Partition::is_sorted`].
    pub fn check_sorted(&self, column: &str) -> Result<bool> {
        self.is_sorted(column)
    }

    /// Binary-search the named (sorted) timestamp column for the inclusive
    /// range `ts_from..=ts_to`, returning row indexes `lo..hi`.
    /// See [`crate::binary_search_range`].
    pub fn binary_search_range(
        &self,
        column: &str,
        ts_from: i64,
        ts_to: i64,
    ) -> Result<Range<usize>> {
        Ok(attributes::binary_search_range(
            self.timestamp_column(column)?,
            ts_from,
            ts_to,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn schema() -> Vec<ColumnDef> {
        vec![
            ColumnDef {
                name: "ts".to_string(),
                ty: ColumnType::Timestamp,
                id: 0,
                default: None,
                typmod: -1,
            },
            ColumnDef {
                name: "sym".to_string(),
                ty: ColumnType::Symbol,
                id: 0,
                default: None,
                typmod: -1,
            },
            ColumnDef {
                name: "px".to_string(),
                ty: ColumnType::Float,
                id: 0,
                default: None,
                typmod: -1,
            },
        ]
    }

    fn write_file(dir: &std::path::Path, name: &str, bytes: usize) {
        fs::write(dir.join(name), vec![0u8; bytes]).expect("write column file");
    }

    fn append_bytes(dir: &std::path::Path, name: &str, bytes: usize) {
        let mut f = OpenOptions::new()
            .append(true)
            .open(dir.join(name))
            .expect("open column file");
        f.write_all(&vec![0u8; bytes]).expect("append column bytes");
    }

    /// Regression (Phase 7e `consistent_reads_during_apply` flake):
    /// a row-count read racing a column-by-column flush observed
    /// torn lengths (`sym` at 7 rows, `ts` still at 6) and errored.
    /// `row_count` must retry until the flush lands instead.
    #[test]
    fn row_count_retries_transient_torn_lengths() {
        let dir = tempfile::tempdir().expect("tempdir");
        // ts and px flushed 6 rows; sym already flushed its 7th.
        write_file(dir.path(), "ts", 6 * 8);
        write_file(dir.path(), "sym", 7 * 4);
        write_file(dir.path(), "px", 6 * 8);
        let healed = dir.path().to_path_buf();
        let healer = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(50));
            append_bytes(&healed, "ts", 8);
            append_bytes(&healed, "px", 8);
        });
        let part = Partition::new(
            dir.path().to_path_buf(),
            Date::new(2026, 12, 11).expect("date"),
            "trades".to_string(),
            schema(),
        );
        assert_eq!(part.row_count().expect("row_count after flush"), 7);
        healer.join().expect("healer thread");
    }

    /// A persistent length mismatch is real corruption and must
    /// still error (after the retry deadline), not hang or pass.
    #[test]
    fn row_count_persistent_mismatch_errors() {
        let dir = tempfile::tempdir().expect("tempdir");
        write_file(dir.path(), "ts", 6 * 8);
        write_file(dir.path(), "sym", 7 * 4);
        write_file(dir.path(), "px", 6 * 8);
        let part = Partition::new(
            dir.path().to_path_buf(),
            Date::new(2026, 12, 11).expect("date"),
            "trades".to_string(),
            schema(),
        );
        assert!(
            matches!(part.row_count(), Err(Error::CorruptColumnFile(_))),
            "persistent mismatch must error"
        );
    }

    // --- Standalone COPY journal recovery (design §2.4 step 3) ---

    fn journal_root(dir: &std::path::Path, date: Date, rows: usize) -> PathBuf {
        let part = dir.join(date.to_string()).join("trades");
        fs::create_dir_all(&part).expect("partition dir");
        crate::types::write_schema_file(&part.join(".schema"), &schema()).expect("schema");
        for def in schema() {
            write_file(&part, &def.name, rows * def.width());
        }
        part
    }

    fn write_journal(root: &std::path::Path, txid: u64, frames: &[Vec<u8>]) -> PathBuf {
        let tx_dir = root.join(".tx");
        fs::create_dir_all(&tx_dir).expect("tx dir");
        let path = tx_dir.join(format!("copy-{txid}"));
        let mut f = File::create(&path).expect("journal file");
        for frame in frames {
            journal_append_record(&mut f, frame).expect("append frame");
        }
        f.sync_all().expect("sync journal");
        path
    }

    fn col_rows(part: &std::path::Path, col: &str, width: usize) -> usize {
        fs::metadata(part.join(col)).expect("column file").len() as usize / width
    }

    #[test]
    fn journal_begin_only_truncates_tail_and_removes_staging() {
        let dir = tempfile::tempdir().expect("tempdir");
        let date = Date::new(2026, 12, 11).expect("date");
        // 5 live rows = 2 committed + 3 invisible in-place tail bytes.
        let part = journal_root(dir.path(), date, 5);
        let seg = part.join(seg_file_name(7, "ts"));
        fs::write(&seg, vec![0u8; 16]).expect("seg file");
        let journal = write_journal(
            dir.path(),
            7,
            &[
                journal_encode_begin(7, "trades", 1),
                journal_encode_touch(7, date, 0, 2),
            ],
        );
        recover_copy_journals(dir.path()).expect("recovery");
        assert_eq!(col_rows(&part, "ts", 8), 2, "tail truncated to touch start");
        assert_eq!(col_rows(&part, "sym", 4), 2);
        assert_eq!(col_rows(&part, "px", 8), 2);
        assert!(!seg.exists(), "staging deleted");
        assert!(!journal.exists(), "journal deleted after recovery");
    }

    #[test]
    fn journal_commit_inplace_rollforward_and_overlong_truncate() {
        let dir = tempfile::tempdir().expect("tempdir");
        let date = Date::new(2026, 12, 11).expect("date");
        let part = journal_root(dir.path(), date, 7);
        // COMMIT end = 2 + 3 = 5; one extra row of garbage beyond it.
        write_journal(
            dir.path(),
            8,
            &[
                journal_encode_begin(8, "trades", 1),
                journal_encode_touch(8, date, 0, 2),
                journal_encode_commit(8, "trades", 1, &[(date, 0, 2, 3)]),
            ],
        );
        recover_copy_journals(dir.path()).expect("recovery");
        assert_eq!(col_rows(&part, "ts", 8), 5);
        assert_eq!(col_rows(&part, "sym", 4), 5);
    }

    #[test]
    fn journal_commit_short_staging_is_hard_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let date = Date::new(2026, 12, 11).expect("date");
        // Only 3 physical rows but COMMIT promises end=5: the marker
        // was fsynced, so this is external damage, not a crash window.
        let _part = journal_root(dir.path(), date, 3);
        write_journal(
            dir.path(),
            9,
            &[
                journal_encode_begin(9, "trades", 1),
                journal_encode_touch(9, date, 0, 2),
                journal_encode_commit(9, "trades", 1, &[(date, 0, 2, 3)]),
            ],
        );
        let err = recover_copy_journals(dir.path());
        assert!(
            matches!(err, Err(Error::CorruptColumnFile(_))),
            "expected hard open error, got {err:?}"
        );
    }

    #[test]
    fn journal_torn_commit_parses_as_absent() {
        let dir = tempfile::tempdir().expect("tempdir");
        let date = Date::new(2026, 12, 11).expect("date");
        let part = journal_root(dir.path(), date, 5);
        let tx_dir = dir.path().join(".tx");
        fs::create_dir_all(&tx_dir).expect("tx dir");
        let path = tx_dir.join("copy-10");
        {
            let mut f = File::create(&path).expect("journal");
            journal_append_record(&mut f, &journal_encode_begin(10, "trades", 1)).expect("begin");
            journal_append_record(&mut f, &journal_encode_touch(10, date, 0, 2)).expect("touch");
            f.sync_all().expect("sync");
            // Torn COMMIT: only half the framed record reached disk.
            let mut frame = Vec::new();
            let payload = journal_encode_commit(10, "trades", 1, &[(date, 0, 2, 3)]);
            frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
            frame.extend_from_slice(&crate::repl::log::crc32c(&payload).to_le_bytes());
            frame.extend_from_slice(&payload);
            use std::io::Write as _;
            f.write_all(&frame[..frame.len() / 2]).expect("torn write");
            f.sync_all().expect("sync torn");
        }
        let parsed = journal_parse(&fs::read(&path).expect("read journal"));
        assert_eq!(
            parsed.len(),
            2,
            "torn COMMIT must parse as absent: {parsed:?}"
        );
        recover_copy_journals(dir.path()).expect("recovery");
        // BEGIN-only path: tail truncated to the touch start.
        assert_eq!(col_rows(&part, "ts", 8), 2);
    }

    #[test]
    fn journal_commit_newpartition_and_segment_rollforward() {
        let dir = tempfile::tempdir().expect("tempdir");
        let date = Date::new(2026, 12, 11).expect("date");
        let date2 = Date::new(2026, 12, 12).expect("date2");
        // NewPartition: staging generation with 3 rows, no live files.
        let part_new = dir.path().join(date2.to_string()).join("trades");
        let staging = part_new.join(copy_tmp_dir_name(11));
        fs::create_dir_all(&staging).expect("staging");
        crate::types::write_schema_file(&part_new.join(".schema"), &schema()).expect("schema");
        for def in schema() {
            write_file(&staging, &def.name, 3 * def.width());
        }
        // Segment: 2 live rows + 2 segment rows.
        let part_seg = journal_root(dir.path(), date, 2);
        for def in schema() {
            fs::write(
                part_seg.join(seg_file_name(12, &def.name)),
                vec![0u8; 2 * def.width()],
            )
            .expect("segment file");
        }
        write_journal(
            dir.path(),
            11,
            &[
                journal_encode_begin(11, "trades", 1),
                journal_encode_commit(11, "trades", 1, &[(date2, 1, 0, 3)]),
            ],
        );
        write_journal(
            dir.path(),
            12,
            &[
                journal_encode_begin(12, "trades", 1),
                journal_encode_commit(12, "trades", 1, &[(date, 2, 2, 2)]),
            ],
        );
        recover_copy_journals(dir.path()).expect("recovery");
        assert_eq!(
            live_partition_rows(&part_new, &schema()),
            3,
            "new partition flipped into place"
        );
        assert!(!staging.exists(), "staging renamed away");
        assert_eq!(col_rows(&part_seg, "ts", 8), 4, "segment merged at start");
        assert!(
            fs::metadata(part_seg.join(seg_file_name(12, "ts"))).is_err(),
            "segment files deleted after merge"
        );
    }

    #[test]
    fn cleanup_tx_staging_keeps_live_txids_only() {
        let dir = tempfile::tempdir().expect("tempdir");
        let date = Date::new(2026, 12, 11).expect("date");
        let part = journal_root(dir.path(), date, 1);
        let dead = part.join(seg_file_name(20, "ts"));
        let live = part.join(seg_file_name(21, "ts"));
        fs::write(&dead, vec![0u8; 8]).expect("dead seg");
        fs::write(&live, vec![0u8; 8]).expect("live seg");
        let keep: std::collections::HashSet<u64> = [21].into_iter().collect();
        cleanup_tx_staging(dir.path(), &keep).expect("gc");
        assert!(!dead.exists(), "orphan staging collected");
        assert!(live.exists(), "live tx staging kept");
    }

    // --- Storage-audit regression tests (F-05/F-06/F-10/F-11) ---

    /// F-10: recovery must adopt a strictly newer complete orphan
    /// generation instead of deleting it, when `CURRENT` names an
    /// older generation (the flip-reversion window).
    #[test]
    fn f10_recovery_adopts_newer_complete_generation() {
        let dir = tempfile::tempdir().expect("tempdir");
        let part = dir.path().join("2026.01.01").join("trades");
        let gen1 = part.join("gen-000001");
        let gen2 = part.join("gen-000002");
        fs::create_dir_all(&gen1).expect("gen1");
        fs::create_dir_all(&gen2).expect("gen2");
        for def in schema() {
            write_file(&gen1, &def.name, 2 * def.width());
            write_file(&gen2, &def.name, 3 * def.width());
        }
        fs::write(part.join(CURRENT_FILE), "gen-000001\n").expect("CURRENT");
        // Stale flags describing the superseded generation must be
        // discarded (and the removal journalled) before the adopted
        // generation's flags are trusted.
        fs::write(part.join(".attrs"), "sorted ts 1\n").expect("stale attrs");
        let report = recover_partition_dir(&part, &schema()).expect("recovery");
        assert!(
            !part.join(".attrs").exists(),
            "stale attrs discarded on adoption"
        );
        assert_eq!(report.row_count, 3, "adopted generation rows must win");
        assert_eq!(
            fs::read_to_string(part.join(CURRENT_FILE))
                .expect("CURRENT after")
                .trim(),
            "gen-000002",
            "CURRENT must flip to the adopted generation"
        );
        assert!(gen2.is_dir(), "adopted generation retained");
        assert!(!gen1.exists(), "superseded generation collected");
    }

    /// F-10: a directory-sync failure at the `CURRENT` flip must
    /// surface as an error, not be swallowed as best-effort.
    #[test]
    fn f10_flip_current_surfaces_dir_sync_failure() {
        let dir = tempfile::tempdir().expect("tempdir");
        set_sync_dir_fault(true);
        let res = flip_current(dir.path(), "gen-000001");
        set_sync_dir_fault(false);
        assert!(res.is_err(), "flip must fail when its dir fsync fails");
    }

    /// F-05: a staging fsync failure during `publish_new_partition`
    /// must abort the publish before the rename, leaving staging
    /// in place for a retry.
    #[test]
    fn f05_staging_sync_failure_aborts_publish() {
        let dir = tempfile::tempdir().expect("tempdir");
        let part = dir.path().join("2026.01.01").join("trades");
        let staging = part.join(copy_tmp_dir_name(77));
        fs::create_dir_all(&staging).expect("staging");
        crate::types::write_schema_file(&part.join(".schema"), &schema()).expect("schema");
        for def in schema() {
            write_file(&staging, &def.name, 3 * def.width());
        }
        set_staging_sync_fault(true);
        let res = publish_new_partition(&part, 77, &schema(), 3);
        set_staging_sync_fault(false);
        assert!(res.is_err(), "publish must fail on staging sync error");
        assert!(staging.is_dir(), "staging retained for redo after failure");
        assert!(
            !part.join(CURRENT_FILE).exists(),
            "CURRENT must not flip on a failed publish"
        );
        // Retry without the fault completes the commit.
        let rows = publish_new_partition(&part, 77, &schema(), 3).expect("retry publish");
        assert_eq!(rows, 3);
        assert!(!staging.exists(), "staging renamed away on retry");
    }

    /// F-06: when recovery's `.attrs` repair cannot be made
    /// durable (dir sync fails after the file removal), recovery
    /// must error instead of reporting success with a stale flag
    /// left to be trusted on the next open.
    #[test]
    fn f06_recovery_attrs_dir_sync_failure_errors() {
        let dir = tempfile::tempdir().expect("tempdir");
        let part = dir.path().join("part");
        fs::create_dir_all(&part).expect("part dir");
        // ts has a torn 4th row and is unsorted over the first 3;
        // the stored flag wrongly claims sorted.
        let mut ts = Vec::new();
        for v in [300i64, 100, 200, 999] {
            ts.extend_from_slice(&v.to_le_bytes());
        }
        fs::write(part.join("ts"), &ts).expect("ts");
        write_file(&part, "sym", 3 * 4);
        write_file(&part, "px", 3 * 8);
        fs::write(part.join(".attrs"), "sorted ts 1\n").expect("attrs");
        set_sync_dir_fault(true);
        let res = recover_partition_dir(&part, &schema());
        set_sync_dir_fault(false);
        assert!(
            res.is_err(),
            "recovery must surface the failed attrs dir sync, got {res:?}"
        );
    }

    /// F-11: `Partition::close` must surface a failed `.closed`
    /// dir sync instead of reporting a durable seal.
    #[test]
    fn f11_partition_close_surfaces_dir_sync_failure() {
        let dir = tempfile::tempdir().expect("tempdir");
        let part_dir = dir.path().join("part");
        fs::create_dir_all(&part_dir).expect("part dir");
        for def in schema() {
            write_file(&part_dir, &def.name, def.width());
        }
        let mut part = Partition::new(
            part_dir,
            Date::new(2026, 12, 11).expect("date"),
            "trades".to_string(),
            schema(),
        );
        set_sync_dir_fault(true);
        let res = part.close();
        set_sync_dir_fault(false);
        assert!(
            res.is_err(),
            "close must fail when the .closed dir sync fails"
        );
    }

    // --- DELETE tombstone plumbing (design §4, task 1) ---

    fn test_layout() -> LayoutDesc {
        LayoutDesc {
            epoch: 3,
            body_rows: 100,
            parted_crc: 0xDEAD_BEEF,
            dict_crc: 0x1234_5678,
        }
    }

    #[test]
    fn deleted_bitmap_roundtrip_boundary_sizes() {
        let dir = tempfile::tempdir().expect("tempdir");
        for snapshot_end in [0usize, 1, 7, 8, 9, 262_144] {
            let mut bm = DeletedBitmap::new(snapshot_end);
            assert_eq!(bm.len(), snapshot_end.div_ceil(8), "len for {snapshot_end}");
            if snapshot_end > 0 {
                bm.set(0);
                bm.set(snapshot_end - 1);
                bm.set(snapshot_end / 2);
            }
            // Out-of-universe rows are never set (§4.2 invariant).
            bm.set(snapshot_end);
            bm.set(snapshot_end + 100);
            let want: Vec<usize> = (0..snapshot_end).filter(|&r| bm.is_set(r)).collect();
            assert_eq!(bm.popcount(), want.len(), "popcount for {snapshot_end}");
            // Staging write -> .bm rename -> read back -> validate.
            let path = write_deleted_bitmap(dir.path(), 42 + snapshot_end as u64, bm.as_bytes())
                .expect("write bitmap");
            assert!(path.exists());
            let raw = read_deleted_bitmap(&path).expect("read bitmap");
            let back = DeletedBitmap::from_bytes(raw, snapshot_end).expect("bitmap parses");
            assert_eq!(back, bm, "round-trip at {snapshot_end} rows");
            assert_eq!(back.popcount_below(snapshot_end), want.len());
            if snapshot_end > 0 {
                assert!(back.is_set(snapshot_end - 1));
                assert!(!back.is_set(snapshot_end));
            }
        }
    }

    #[test]
    fn deleted_bitmap_bit_order_is_lsb_first() {
        let mut bm = DeletedBitmap::new(16);
        bm.set(1);
        bm.set(8);
        bm.set(15);
        assert_eq!(bm.as_bytes(), &[0b10, 0b1000_0001]);
        bm.clear(8);
        assert_eq!(bm.as_bytes(), &[0b10, 0b1000_0000]);
        assert_eq!(bm.popcount(), 2);
        assert_eq!(bm.popcount_below(8), 1);
        assert_eq!(bm.popcount_below(9), 1);
        assert_eq!(bm.popcount_below(16), 2);
    }

    #[test]
    fn deleted_bitmap_successor_or_extends() {
        // §5.4: extend with zeros to the larger snapshot_end, OR bits.
        let mut old = DeletedBitmap::new(8);
        old.set(1);
        let mut new = DeletedBitmap::new(16);
        new.set(9);
        new.or_extend(&old);
        assert_eq!(new.snapshot_end(), 16);
        assert!(new.is_set(1) && new.is_set(9));
        assert_eq!(new.popcount(), 2);
        // Reverse order: old extended by the new universe.
        let mut successor = old.clone();
        successor.or_extend(&new);
        assert_eq!(successor, new);
    }

    #[test]
    fn deleted_pointer_roundtrip_whole_mode_and_legacy_gen() {
        let mut bm = DeletedBitmap::new(9);
        bm.set(0);
        bm.set(8);
        let ptr = DeletedPointer::from_bitmap(77, "-".to_string(), test_layout(), &bm);
        assert_eq!(ptr.bitmap_len, 2);
        assert_eq!(ptr.deleted_count, 2);
        assert_eq!(ptr.crc32c, crate::repl::log::crc32c(bm.as_bytes()));
        let line = ptr.to_line();
        assert!(
            line.starts_with("v1 77 - 3 100 deadbeef 12345678 9 2 2 "),
            "{line}"
        );
        assert!(line.ends_with('\n'));
        assert_eq!(DeletedPointer::parse_line(&line).expect("parse"), ptr);

        // Whole mode: length 0, crc 0, deleted_count == snapshot_end.
        let whole = DeletedPointer::for_whole_partition(78, "gen-000003".into(), test_layout(), 41);
        let line = whole.to_line();
        assert!(line.contains(" gen-000003 "), "{line}");
        let parsed = DeletedPointer::parse_line(&line).expect("parse whole");
        assert_eq!(parsed, whole);
        assert_eq!(parsed.bitmap_len, 0);
        assert_eq!(parsed.crc32c, 0);
        assert_eq!(parsed.deleted_count, 41);
    }

    #[test]
    fn deleted_pointer_file_write_read_and_live_gen() {
        let dir = tempfile::tempdir().expect("tempdir");
        // Legacy generation 0: no CURRENT -> "-".
        assert_eq!(live_generation_name(dir.path()), "-");
        let mut bm = DeletedBitmap::new(5);
        bm.set(2);
        let ptr = DeletedPointer::from_bitmap(9, "-".into(), test_layout(), &bm);
        ptr.write_atomic(dir.path()).expect("write pointer");
        assert_eq!(
            DeletedPointer::read_from(dir.path()).expect("read pointer"),
            Some(ptr.clone())
        );
        // Gen-named generation resolves from CURRENT.
        fs::write(dir.path().join(CURRENT_FILE), "gen-000003\n").expect("CURRENT");
        assert_eq!(live_generation_name(dir.path()), "gen-000003");
        // Absent pointer reads as None (never-deleted partition).
        let other = tempfile::tempdir().expect("tempdir");
        assert_eq!(
            DeletedPointer::read_from(other.path()).expect("absent"),
            None
        );
        assert_eq!(
            LayoutDesc::read_from(other.path()).expect("absent layout"),
            None
        );
        // .layout round-trip.
        test_layout()
            .write_atomic(dir.path())
            .expect("write layout");
        assert_eq!(
            LayoutDesc::read_from(dir.path()).expect("read layout"),
            Some(test_layout())
        );
        assert_eq!(
            LayoutDesc::parse_line(&test_layout().to_line()).expect("parse layout"),
            test_layout()
        );
    }

    #[test]
    fn deleted_pointer_validation_rejects_corruption() {
        let layout = test_layout();
        let mut bm = DeletedBitmap::new(9);
        bm.set(0);
        bm.set(8);
        let ptr = DeletedPointer::from_bitmap(5, "gen-000001".into(), layout, &bm);
        let ok = validate_deleted_pointer(&ptr, bm.as_bytes(), "gen-000001", &layout, 100);
        assert_eq!(ok.expect("valid"), DeletedPointerState::Live);

        // Corrupt CRC: flip a tombstone bit without fixing the pointer.
        let mut corrupt = bm.as_bytes().to_vec();
        corrupt[0] ^= 0b10;
        assert!(matches!(
            validate_deleted_pointer(&ptr, &corrupt, "gen-000001", &layout, 100),
            Err(Error::CorruptColumnFile(_))
        ));

        // Truncated bitmap: file shorter than pointer bitmap_len.
        assert!(matches!(
            validate_deleted_pointer(&ptr, &bm.as_bytes()[..1], "gen-000001", &layout, 100),
            Err(Error::CorruptColumnFile(_))
        ));

        // Popcount mismatch: pointer count lies (CRC recomputed so
        // only the popcount cross-check can catch it).
        let mut lying = ptr.clone();
        lying.deleted_count += 1;
        assert!(matches!(
            validate_deleted_pointer(&lying, bm.as_bytes(), "gen-000001", &layout, 100),
            Err(Error::CorruptColumnFile(_))
        ));

        // Padding bits beyond snapshot_end are rejected (§18).
        let mut padded = bm.as_bytes().to_vec();
        padded[1] |= 0b10; // row 9 >= snapshot_end 9
        assert!(matches!(
            DeletedBitmap::from_bytes(padded.clone(), 9),
            Err(Error::CorruptColumnFile(_))
        ));

        // snapshot_end beyond recovered physical rows is corruption.
        assert!(matches!(
            validate_deleted_pointer(&ptr, bm.as_bytes(), "gen-000001", &layout, 8),
            Err(Error::CorruptColumnFile(_))
        ));

        // Whole-mode inconsistencies are corruption, not inert.
        let whole = DeletedPointer::for_whole_partition(6, "gen-000001".into(), layout, 10);
        assert_eq!(
            validate_deleted_pointer(&whole, &[], "gen-000001", &layout, 10).expect("whole valid"),
            DeletedPointerState::Live
        );
        let mut bad_whole = whole.clone();
        bad_whole.deleted_count = 9;
        assert!(matches!(
            validate_deleted_pointer(&bad_whole, &[], "gen-000001", &layout, 10),
            Err(Error::CorruptColumnFile(_))
        ));
        assert!(matches!(
            validate_deleted_pointer(&whole, &[0], "gen-000001", &layout, 10),
            Err(Error::CorruptColumnFile(_))
        ));
    }

    #[test]
    fn deleted_pointer_and_layout_parse_reject_malformed_lines() {
        // A committed pointer that cannot be parsed must fail loudly
        // (CorruptColumnFile), never be silently treated as absent
        // (§18 step 4: dropping it would resurrect acked deletions).
        for bad in [
            "",
            "v2 5 - 3 100 deadbeef 12345678 9 2 2 00000000\n",
            "v1 five - 3 100 deadbeef 12345678 9 2 2 00000000\n",
            "v1 5 nowhere 3 100 deadbeef 12345678 9 2 2 00000000\n",
            "v1 5 - 3 100 deadbeef 12345678 9 2 2\n",
            "v1 5 - 3 100 deadbeef 12345678 9 2 2 00000000 extra\n",
            "v1 5 - 3 100 xyz 12345678 9 2 2 00000000\n",
        ] {
            assert!(
                matches!(
                    DeletedPointer::parse_line(bad),
                    Err(Error::CorruptColumnFile(_))
                ),
                "pointer line must be rejected: {bad:?}"
            );
        }
        for bad in [
            "",
            "v2 3 100 deadbeef 12345678\n",
            "v1 3 100 deadbeef\n",
            "v1 3 100 deadbeef 12345678 extra\n",
        ] {
            assert!(
                matches!(
                    LayoutDesc::parse_line(bad),
                    Err(Error::CorruptColumnFile(_))
                ),
                "layout line must be rejected: {bad:?}"
            );
        }
    }

    #[test]
    fn deleted_pointer_gen_or_layout_mismatch_is_inert() {
        let layout = test_layout();
        let bm = DeletedBitmap::new(4);
        let ptr = DeletedPointer::from_bitmap(5, "gen-000001".into(), layout, &bm);
        // Generation flip superseded the pointer: inert, not an error.
        assert_eq!(
            validate_deleted_pointer(&ptr, bm.as_bytes(), "gen-000002", &layout, 100)
                .expect("inert gen"),
            DeletedPointerState::InertGenMismatch
        );
        // Layout event intervened (descriptor moved): inert, not error.
        let moved = LayoutDesc {
            epoch: layout.epoch + 1,
            ..layout
        };
        assert_eq!(
            validate_deleted_pointer(&ptr, bm.as_bytes(), "gen-000001", &moved, 100)
                .expect("inert layout"),
            DeletedPointerState::InertLayoutMismatch
        );
    }

    #[test]
    fn partition_deleted_slot_defaults_absent_and_snapshot_pins() {
        let dir = tempfile::tempdir().expect("tempdir");
        let mut part = Partition::new(
            dir.path().to_path_buf(),
            Date::new(2026, 12, 11).expect("date"),
            "trades".to_string(),
            schema(),
        );
        assert!(part.deleted_state().is_none(), "absent by default");
        let bm = DeletedBitmap::new(4);
        let ptr = DeletedPointer::from_bitmap(3, "-".into(), test_layout(), &bm);
        let state = Arc::new(DeletedState::from_validated(&ptr, bm.as_bytes().to_vec()));
        part.set_deleted_state(Some(Arc::clone(&state)));
        let snap = part.snapshot_clone(4);
        assert!(Arc::ptr_eq(snap.deleted_state().expect("pinned"), &state));
        // Re-seeding/clearing the template must not move the snapshot.
        part.set_deleted_state(None);
        assert!(part.deleted_state().is_none());
        assert!(snap.deleted_state().is_some(), "snapshot pin survives");
        // Whole-mode DeletedState semantics (§4.4).
        let whole_ptr = DeletedPointer::for_whole_partition(4, "-".into(), test_layout(), 10);
        let whole = DeletedState::from_validated(&whole_ptr, Vec::new());
        assert!(whole.is_whole_mode());
        assert!(whole.is_deleted(9) && !whole.is_deleted(10));
        assert_eq!(whole.deleted_below(15), 10);
        assert_eq!(whole.live_below(15), 5);
    }
}
