use super::*;

/// Pointer file making a tombstone bitmap live (design §4.1). The
/// only file that makes a bitmap visible; rewritten by temp-write +
/// fsync + rename + dir fsync (`atomic_write_current` discipline).
pub const DELETED_POINTER_FILE: &str = ".deleted";

/// Pointer file making an UPDATE patch file live (UPDATE design §4.1):
/// the overlay counterpart of [`DELETED_POINTER_FILE`], published by the
/// same temp-write + fsync + rename + dir-fsync discipline.
pub const UPDATED_POINTER_FILE: &str = ".updated";

pub(super) fn deleted_corrupt(what: String) -> Error {
    Error::CorruptColumnFile(format!("deleted bitmap: {what}"))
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
    pub(super) snapshot_end: usize,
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

    /// OR one 64-row word of bits into the bitmap at `start`
    /// (bit `j` = row `start + j`), ignoring bits at or beyond
    /// `snapshot_end`. Returns how many bits this call newly set —
    /// the DELETE scan's per-chunk newly-deleted count without a
    /// per-row `is_set`/`set` pair (design §19 scan budget).
    pub fn or_word(&mut self, start: usize, word: u64) -> usize {
        if word == 0 || start >= self.snapshot_end {
            return 0;
        }
        let valid = (self.snapshot_end - start).min(64);
        let mask: u64 = if valid >= 64 {
            u64::MAX
        } else {
            (1u64 << valid) - 1
        };
        let word = word & mask;
        if word == 0 {
            return 0;
        }
        let byte = start >> 3;
        let shift = start & 7;
        if shift == 0 {
            // Aligned fast path: one 8-byte load/OR/store.
            let avail = self.bits.len().saturating_sub(byte).min(8);
            if avail == 0 {
                return 0;
            }
            let mut buf = [0u8; 8];
            buf[..avail].copy_from_slice(&self.bits[byte..byte + avail]);
            let existing = u64::from_le_bytes(buf);
            let combined = existing | word;
            let newly = (word & !existing).count_ones() as usize;
            self.bits[byte..byte + avail].copy_from_slice(&combined.to_le_bytes()[..avail]);
            return newly;
        }
        // Unaligned fallback (rare): set the word's set bits one by
        // one, counting only bits that were not already set.
        let existing = load_word_window(&self.bits, byte, shift);
        let newly = (word & !existing).count_ones() as usize;
        let mut w = word;
        while w != 0 {
            let j = w.trailing_zeros() as usize;
            self.set(start + j);
            w &= w - 1;
        }
        newly
    }

    /// OR a chunk's raw bitmap bytes (covering rows
    /// `[start, start + bytes.len() * 8)`) into this bitmap.
    /// `start` must be byte-aligned (the DELETE scan's chunks are
    /// `CHUNK_ROWS`-aligned, §5.3). Returns newly-set bit count.
    /// Bits beyond `snapshot_end` in the last byte are masked off
    /// so the §4.2 padding invariant holds by construction.
    pub fn or_chunk_bytes(&mut self, start: usize, bytes: &[u8]) -> usize {
        debug_assert_eq!(start % 8, 0, "chunk bitmaps are byte-aligned");
        let base_byte = start >> 3;
        // Word-at-a-time merge (design section 19): whole 8-byte
        // words below `snapshot_end` OR + popcount-new per u64;
        // only the word straddling `snapshot_end` needs masking and
        // a final partial word is handled byte-wise.
        let avail = bytes.len().min(self.bits.len().saturating_sub(base_byte));
        if avail == 0 || start >= self.snapshot_end {
            return 0;
        }
        let src = &bytes[..avail];
        let dst = &mut self.bits[base_byte..base_byte + avail];
        let mut newly = 0usize;
        let n_words = avail / 8;
        for w in 0..n_words {
            let row0 = start + w * 64;
            if row0 >= self.snapshot_end {
                break;
            }
            let valid = (self.snapshot_end - row0).min(64);
            let mask: u64 = if valid >= 64 {
                u64::MAX
            } else {
                (1u64 << valid) - 1
            };
            let sb: &[u8; 8] = src[w * 8..w * 8 + 8].try_into().expect("8-byte chunk");
            let eb: &[u8; 8] = dst[w * 8..w * 8 + 8].try_into().expect("8-byte chunk");
            let incoming = u64::from_le_bytes(*sb) & mask;
            let existing = u64::from_le_bytes(*eb);
            newly += (incoming & !existing).count_ones() as usize;
            dst[w * 8..w * 8 + 8].copy_from_slice(&(existing | incoming).to_le_bytes());
        }
        // Tail bytes (< 8): byte-wise with the snapshot mask.
        for i in n_words * 8..avail {
            let row0 = start + i * 8;
            if row0 >= self.snapshot_end {
                break;
            }
            let m: u8 = if row0 + 8 > self.snapshot_end {
                (1u8 << (self.snapshot_end - row0)) - 1
            } else {
                0xFF
            };
            let b = src[i] & m;
            newly += (b & !dst[i]).count_ones() as usize;
            dst[i] |= b;
        }
        newly
    }

    /// Mark every row in `[0, end)` deleted (whole-mode successor
    /// expansion, §5.4) byte-at-a-time instead of per-row `set`.
    pub fn fill_below(&mut self, end: usize) {
        let upto = end.min(self.snapshot_end);
        let whole = upto / 8;
        let n_whole = whole.min(self.bits.len());
        for b in self.bits[..n_whole].iter_mut() {
            *b = 0xFF;
        }
        let rem = upto % 8;
        if rem != 0 {
            if let Some(slot) = self.bits.get_mut(whole) {
                *slot |= (1u8 << rem) - 1;
            }
        }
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
    stage_deleted_bitmap(partition_root, txid, bytes)?;
    rename_staged_deleted_bitmap(partition_root, txid)?;
    Ok(partition_root.join(deleted_bitmap_file_name(txid)))
}

/// Write + fsync the staging bitmap `.del-<txid>.bm.tmp` (and sync
/// the directory so the staging name itself is durable), WITHOUT
/// renaming it to the final `.del-<txid>.bm`. Splitting staging from
/// the rename lets publishers do the expensive write outside every
/// lock (#435 review round 2: INSERTs have priority — the F7
/// flush/sync and artifact writes must not lengthen the
/// `commit_guard` section) and take the partition writer guard only
/// for the brief rename → pointer-flip window
/// ([`publish_staged_deleted_bitmap`]). A crash after staging but
/// before the journal is an uncommitted orphan (recovery GCs it);
/// a crash after the journal but before the rename is completed by
/// roll-forward renaming the staged file (see
/// `validate_delete_journal_bitmap`).
pub(crate) fn stage_deleted_bitmap(
    partition_root: &Path,
    txid: u64,
    bytes: &[u8],
) -> Result<PathBuf> {
    stage_deleted_bitmap_inner(partition_root, txid, bytes, true)
}

/// Replicated-apply twin of [`stage_deleted_bitmap`] (#507): same
/// write + file fsync, but NO partition-directory fsync afterwards.
/// Sound only where the bitmap bytes are reconstructible from a
/// durable record — replicated apply (the WAL record carries the
/// bitmap; a crash before the pointer flip replays the record and
/// re-stages from those bytes, and a lost staging *name* is
/// recreatable by [`publish_staged_deleted_bitmap`] from the same
/// bytes). The standalone journal path must keep
/// [`stage_deleted_bitmap`]: its journal names the bitmap but does
/// not carry its bytes, so the staged name itself has to survive a
/// crash for roll-forward. Dropping the directory fsync removes one
/// sequential journal-commit wait per partition from the replicated
/// DELETE apply latency on a saturated disk.
pub(crate) fn stage_deleted_bitmap_replicated(
    partition_root: &Path,
    txid: u64,
    bytes: &[u8],
) -> Result<PathBuf> {
    stage_deleted_bitmap_inner(partition_root, txid, bytes, false)
}

fn stage_deleted_bitmap_inner(
    partition_root: &Path,
    txid: u64,
    bytes: &[u8],
    sync_partition_dir: bool,
) -> Result<PathBuf> {
    use std::io::Write;
    let staging = partition_root.join(deleted_bitmap_staging_name(txid));
    {
        let mut f = File::create(&staging)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    if sync_partition_dir {
        sync_dir(partition_root)?;
    }
    Ok(staging)
}

/// Rename a staged bitmap to its final name + dir sync (strict: a
/// pointer must never outlive the bitmap it names). Callers hold the
/// partition writer guard (see [`stage_deleted_bitmap`]).
pub(crate) fn rename_staged_deleted_bitmap(partition_root: &Path, txid: u64) -> Result<()> {
    let staging = partition_root.join(deleted_bitmap_staging_name(txid));
    let target = partition_root.join(deleted_bitmap_file_name(txid));
    fs::rename(&staging, &target)?;
    sync_dir(partition_root)?;
    Ok(())
}

/// Publish a staged bitmap under the writer guard: rename the
/// staging file if present, else (a concurrent sweep with
/// `clean_temps` may have unlinked the staging file while the
/// publisher worked outside the guard) re-stage from `bytes` and
/// rename. The caller holds the writer guard across this call and
/// the following pointer flip, so the sweep — which holds the same
/// guard across its pointer read + unlink — can neither observe the
/// final bitmap without its pointer nor delete it between the
/// rename and the flip.
pub(crate) fn publish_staged_deleted_bitmap(
    partition_root: &Path,
    txid: u64,
    bytes: &[u8],
) -> Result<()> {
    let staging = partition_root.join(deleted_bitmap_staging_name(txid));
    let target = partition_root.join(deleted_bitmap_file_name(txid));
    match fs::rename(&staging, &target) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if !target.is_file() {
                stage_deleted_bitmap(partition_root, txid, bytes)?;
                fs::rename(&staging, &target)?;
            }
        }
        Err(e) => return Err(e.into()),
    }
    // #509 (recovery-repair design): deliberately NO directory sync
    // here. A power loss can persist the following pointer rename
    // while losing this payload rename (unsynced directory entries
    // are lost independently), leaving a live pointer whose bitmap
    // is missing. Boot recovery repairs that state from the WAL
    // record that produced the bitmap (replay re-applies it and
    // rebuilds the payload), renaming the staged `.tmp` when it
    // survived (see `recover_deleted_pointers`). The WAL record
    // cannot be retired before that repair is possible: retention
    // is clamped by the data-synced floor, which only advances
    // after a whole-tree sync (files, then directories) or a scoped
    // checkpoint sync of the dirty files and their ancestor dirs —
    // either persists this rename before the range is compacted.
    // A per-statement directory sync here cost DELETE +7.6% /
    // UPDATE +5.1% (limit +2%) for protection that recovery holds.
    Ok(())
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
    /// Log position (`record_seq`) of the commit that produced this
    /// pointer (#676): ordering between successive overlay commits
    /// is by log position, never by txid (`new_tx_id` is seeded per
    /// process, so txids are not ordered across restarts/leaders).
    /// 0 = unknown (standalone executor writes, legacy lines).
    pub seq: u64,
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
            crc32c: crc32c_fast(bitmap.as_bytes()),
            seq: 0,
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
            seq: 0,
        }
    }

    /// Canonical pointer line (design Appendix B): CRCs as 8
    /// lowercase hex digits.
    pub fn to_line(&self) -> String {
        // Optional trailing `codec_crc` (COMPRESSION design §4.5/§8.4):
        // present exactly for compressed generations; old v1 lines
        // without it parse as raw (`codec_crc == 0`).
        let codec_suffix = if self.layout.codec_crc != 0 {
            format!(" {:08x}", self.layout.codec_crc)
        } else {
            String::new()
        };
        // #676: trailing `seq=<record_seq>` (omitted when unknown,
        // so legacy lines stay byte-identical).
        let seq_suffix = if self.seq > 0 {
            format!(" seq={}", self.seq)
        } else {
            String::new()
        };
        format!(
            "v1 {} {} {} {} {:08x} {:08x} {} {} {} {:08x}{}{}\n",
            self.txid,
            self.gen_name,
            self.layout.epoch,
            self.layout.body_rows,
            self.layout.parted_crc,
            self.layout.body_crc,
            self.snapshot_end,
            self.deleted_count,
            self.bitmap_len,
            self.crc32c,
            codec_suffix,
            seq_suffix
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
        let body_crc = parse_hex_u32(it.next().unwrap_or_default(), "body_crc")?;
        let snapshot_end = parse_u64_field(it.next().unwrap_or_default(), "snapshot_end")?;
        let deleted_count = parse_u64_field(it.next().unwrap_or_default(), "deleted_count")?;
        let bitmap_len = parse_u64_field(it.next().unwrap_or_default(), "bitmap_len")?;
        let crc32c = parse_hex_u32(it.next().unwrap_or_default(), "crc32c")?;
        // Optional trailing fields in either order context: the
        // codec CRC (compressed generations) and `#676`'s tagged
        // `seq=<record_seq>`; anything else is trailing garbage.
        let mut codec_crc = 0;
        let mut seen_codec = false;
        let mut seq = 0;
        let mut seen_seq = false;
        for field in it {
            if let Some(v) = field.strip_prefix("seq=") {
                if seen_seq {
                    return Err(deleted_corrupt(
                        ".deleted line has duplicate seq field".to_string(),
                    ));
                }
                seq = parse_u64_field(v, "seq")?;
                seen_seq = true;
            } else if !seen_codec {
                codec_crc = parse_hex_u32(field, "codec_crc")?;
                seen_codec = true;
            } else {
                return Err(deleted_corrupt(
                    ".deleted line has trailing fields".to_string(),
                ));
            }
        }
        Ok(DeletedPointer {
            txid,
            gen_name,
            layout: LayoutDesc {
                epoch,
                body_rows,
                parted_crc,
                body_crc,
                codec_crc,
            },
            snapshot_end,
            deleted_count,
            bitmap_len,
            crc32c,
            seq,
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
        // Strict: once the caller drops its journal or checkpoints the
        // record, nothing would redo a lost rename.
        sync_dir(partition_root)?;
        Ok(())
    }

    /// Pre-stage the pointer temp (write + fsync, no rename) so the
    /// flip phase pays only rename + one dir sync (#382 remainder
    /// (a): shallower sync depth per partition under the caller's
    /// delete guard on the keyed apply path). Pair with
    /// [`Self::flip_staged`]; a sweep that unlinks the temp in
    /// between is covered by its `write_atomic` fallback.
    pub fn stage_temp(&self, partition_root: &Path) -> Result<()> {
        use std::io::Write;
        let tmp = partition_root.join(".deleted.tmp");
        let mut f = File::create(&tmp)?;
        f.write_all(self.to_line().as_bytes())?;
        f.sync_all()?;
        Ok(())
    }

    /// Flip a [`Self::stage_temp`]-staged pointer into place
    /// (rename + dir sync); falls back to [`Self::write_atomic`]
    /// when the staged temp vanished (concurrent sweep).
    pub fn flip_staged(&self, partition_root: &Path) -> Result<()> {
        let tmp = partition_root.join(".deleted.tmp");
        match fs::rename(&tmp, partition_root.join(DELETED_POINTER_FILE)) {
            Ok(()) => {
                sync_dir(partition_root)?;
                Ok(())
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => self.write_atomic(partition_root),
            Err(e) => Err(e.into()),
        }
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
    let computed_crc = crc32c_fast(bitmap);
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

/// Load the 64 bitmap bits starting at absolute bit offset
/// `byte * 8 + shift` from raw bitmap bytes (missing tail bytes
/// read as zero). Shared by [`DeletedState::deleted_word`] and
/// [`DeletedBitmap::or_word`].
#[inline]
pub(crate) fn load_word_window(bytes: &[u8], byte: usize, shift: usize) -> u64 {
    let mut buf = [0u8; 9];
    let avail = bytes.get(byte..).map_or(0, |s| s.len().min(9));
    if avail > 0 {
        buf[..avail].copy_from_slice(&bytes[byte..byte + avail]);
    }
    let lo = u64::from_le_bytes(buf[..8].try_into().expect("8-byte window"));
    if shift == 0 {
        return lo;
    }
    let hi = u64::from_le_bytes(buf[1..9].try_into().expect("8-byte window"));
    (lo >> shift) | (hi << (8 - shift))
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
    #[inline]
    pub fn is_deleted(&self, row: usize) -> bool {
        if row >= self.snapshot_end {
            return false;
        }
        if self.bitmap.is_empty() {
            return true; // whole mode: everything below snapshot_end
        }
        (self.bitmap[row >> 3] >> (row & 7)) & 1 == 1
    }

    /// Tombstone bits for physical rows `[start, start + 64)`: bit
    /// `j` set iff row `start + j` is deleted. Bits at or beyond
    /// `snapshot_end` are always 0. This is the word-at-a-time form
    /// the typed kernels consume (design §19 read-degradation
    /// budget): one load serves 64 rows, whole words with no
    /// tombstones run the unmodified no-delete kernel, and whole
    /// words of tombstones are skipped without touching the data
    /// columns. Handles any `start` (unaligned starts load a
    /// 9-byte window and shift).
    #[inline]
    pub fn deleted_word(&self, start: usize) -> u64 {
        if start >= self.snapshot_end {
            return 0;
        }
        let valid = (self.snapshot_end - start).min(64);
        let mask: u64 = if valid >= 64 {
            u64::MAX
        } else {
            (1u64 << valid) - 1
        };
        if self.bitmap.is_empty() {
            // Whole mode: every row below snapshot_end is deleted
            // (mirrors `is_deleted`).
            return mask;
        }
        let byte = start >> 3;
        let shift = start & 7;
        load_word_window(&self.bitmap, byte, shift) & mask
    }

    /// Tombstoned rows below `end` (design §4.4): whole mode counts
    /// `min(end, snapshot_end)`; bitmap mode popcounts the prefix.
    pub fn deleted_below(&self, end: usize) -> usize {
        let upto = end.min(self.snapshot_end);
        if self.bitmap.is_empty() {
            return upto;
        }
        let whole_words = upto / 64;
        let mut count: usize = 0;
        for chunk in self.bitmap[..whole_words * 8].as_chunks::<8>().0 {
            count += u64::from_le_bytes(*chunk).count_ones() as usize;
        }
        let tail_start = whole_words * 8;
        let whole_bytes = upto / 8;
        if whole_bytes > tail_start {
            count += self.bitmap[tail_start..whole_bytes]
                .iter()
                .map(|b| b.count_ones() as usize)
                .sum::<usize>();
        }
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

    /// Whether any tombstone in this state falls inside `range`
    /// (design §10.2 gate): popcount of the bitmap bytes overlapping
    /// the range, with the edge bytes masked to the range. Whole mode
    /// (empty bitmap) counts every in-universe row as deleted, so a
    /// range intersecting `[0, snapshot_end)` fires.
    pub fn any_deleted_in(&self, range: Range<usize>) -> bool {
        let start = range.start.min(self.snapshot_end);
        let end = range.end.min(self.snapshot_end);
        if start >= end {
            return false;
        }
        if self.bitmap.is_empty() {
            return self.is_whole_mode();
        }
        let first_byte = start >> 3;
        let last_byte = (end - 1) >> 3;
        for byte_idx in first_byte..=last_byte {
            let Some(&byte) = self.bitmap.get(byte_idx) else {
                continue;
            };
            let mut mask = 0xFFu8;
            if byte_idx == first_byte {
                mask &= 0xFFu8 << (start & 7);
            }
            if byte_idx == last_byte {
                let rem = end & 7;
                if rem != 0 {
                    mask &= (1u8 << rem) - 1;
                }
            }
            if byte & mask != 0 {
                return true;
            }
        }
        false
    }
}

/// Unlink a superseded tombstone bitmap (#676 defence in depth):
/// re-read the live pointer under the partition writer guard and
/// NEVER unlink the payload it still names. Callers that GC a
/// predecessor bitmap after publishing a successor must use this
/// instead of a bare `remove_file`: if the successor flip did not
/// land (skipped apply, crashed publisher), the pointer still
/// names the predecessor and unlinking it would leave a dangling
/// live pointer. An unreadable pointer also blocks the unlink
/// (recovery reports it; orphan GC is the backstop).
pub(crate) fn remove_deleted_bitmap_if_unreferenced(partition_root: &Path, txid: u64) {
    let entry = writer_guard_entry(partition_root);
    let _writer_guard = entry.mutex.lock();
    match DeletedPointer::read_from(partition_root) {
        Ok(Some(ptr)) if ptr.txid == txid => {}
        Ok(_) => {
            let _ = fs::remove_file(partition_root.join(deleted_bitmap_file_name(txid)));
        }
        Err(_) => {}
    }
}

/// UPDATE twin of [`remove_deleted_bitmap_if_unreferenced`].
pub(crate) fn remove_updated_patch_if_unreferenced(partition_root: &Path, txid: u64) {
    let entry = writer_guard_entry(partition_root);
    let _writer_guard = entry.mutex.lock();
    match UpdatedPointer::read_from(partition_root) {
        Ok(Some(ptr)) if ptr.txid == txid => {}
        Ok(_) => {
            let _ = fs::remove_file(partition_root.join(updated_patch_file_name(txid)));
        }
        Err(_) => {}
    }
}

/// Load and validate the live tombstone state of one partition
/// (design §18 step 4): absent pointer ⇒ `Ok(None)`; gen/layout
/// mismatch ⇒ inert (`Ok(None)`, the caller GCs the files); any
/// mismatch on a live pointer — including a missing bitmap file —
/// is [`Error::CorruptColumnFile`], never a silent `None` (that
/// would resurrect acked deletions). `physical_rows` is the
/// recovered physical row count the pointer's `snapshot_end` is
/// checked against.
/// Test / fault-injection pause inside [`load_deleted_state`] and
/// [`load_updated_state`], fired after the pointer's generation/layout
/// check and before the artifact file is read, scoped to one partition
/// root so parallel tests cannot consume each other's hook. Lets a
/// test publish a successor pointer and garbage-collect the superseded
/// artifact in exactly the window where a reader of the old pointer
/// would otherwise fail with a spurious `CorruptColumnFile` (#391).
#[cfg(any(test, feature = "fault-inject"))]
pub(super) type OverlayLoadPauseHook = (PathBuf, Box<dyn FnOnce() + Send>);

/// Test pause inside [`gc_inert_overlay_artifacts`], fired after the
/// pointer reads and before the directory sweep, scoped to one
/// partition root. Lets a test race a successor publish into exactly
/// the window #435 describes (the sweep has fixed its keep-set from a
/// pointer snapshot that a concurrent DELETE/UPDATE publish then
/// supersedes).
#[cfg(any(test, feature = "fault-inject"))]
pub(super) type OverlayGcPauseHook = (PathBuf, Box<dyn FnOnce() + Send>);

pub(crate) fn load_deleted_state(
    partition_root: &Path,
    physical_rows: u64,
) -> Result<Option<Arc<DeletedState>>> {
    // #391: a successor publish (DELETE flip, seal/vacuum GC) can
    // supersede the pointer this call just read and unlink its bitmap
    // before the `fs::read` below opens it. A missing bitmap is then
    // not corruption -- the pointer it belonged to is gone -- so
    // re-read the pointer and retry when it changed or vanished (or
    // its generation/layout moved on, making it inert). A bitmap
    // still missing under the SAME live pointer is genuine corruption
    // and stays a hard `CorruptColumnFile`. Bounded retries: each
    // retry needs a whole new publish+GC to land in the same tiny
    // window again.
    for attempt in 0..8 {
        let Some(pointer) = DeletedPointer::read_from(partition_root)? else {
            return Ok(None);
        };
        let live_gen = live_generation_name(partition_root);
        let layout = current_layout_desc(partition_root)?;
        if pointer.gen_name != live_gen || pointer.layout != layout {
            return Ok(None);
        }
        #[cfg(any(test, feature = "fault-inject"))]
        run_overlay_load_pause_hook(partition_root);
        let bitmap = if pointer.bitmap_len == 0 {
            Vec::new()
        } else {
            match fs::read(pointer.bitmap_path(partition_root)) {
                Ok(bytes) => bytes,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    match DeletedPointer::read_from(partition_root)? {
                        None => continue,
                        Some(current) if current != pointer => continue,
                        Some(_) => {
                            let now_gen = live_generation_name(partition_root);
                            let now_layout = current_layout_desc(partition_root)?;
                            if pointer.gen_name != now_gen || pointer.layout != now_layout {
                                return Ok(None);
                            }
                            if attempt + 1 >= 8 {
                                return Err(deleted_corrupt(format!(
                                    "tx {} bitmap file {} missing for live pointer in generation {live_gen}",
                                    pointer.txid,
                                    deleted_bitmap_file_name(pointer.txid)
                                )));
                            }
                            continue;
                        }
                    }
                }
                Err(e) => return Err(Error::Io(e)),
            }
        };
        return match validate_deleted_pointer(&pointer, &bitmap, &live_gen, &layout, physical_rows)?
        {
            DeletedPointerState::Live => Ok(Some(Arc::new(DeletedState::from_validated(
                &pointer, bitmap,
            )))),
            DeletedPointerState::InertGenMismatch | DeletedPointerState::InertLayoutMismatch => {
                Ok(None)
            }
        };
    }
    Err(deleted_corrupt(
        ".deleted pointer kept changing during load; retry the statement".into(),
    ))
}

/// [`load_deleted_state`] with a pointer-compare fast path for
/// read-only refresh (§4.3): when the on-disk pointer still describes
/// `cached` exactly (txid, gen, layout, counts, bitmap length and
/// CRC) and the cached state still fits `physical_rows`, the cached
/// `Arc` is reused without re-reading the bitmap; anything else
/// falls through to a full validated load.
pub(crate) fn load_deleted_state_cached(
    partition_root: &Path,
    physical_rows: u64,
    cached: Option<&Arc<DeletedState>>,
) -> Result<Option<Arc<DeletedState>>> {
    let Some(pointer) = DeletedPointer::read_from(partition_root)? else {
        return Ok(None);
    };
    if let Some(state) = cached {
        let cached_crc = if state.bitmap.is_empty() {
            0
        } else {
            crc32c_fast(&state.bitmap)
        };
        if state.txid == pointer.txid
            && state.gen_name == pointer.gen_name
            && state.layout == pointer.layout
            && state.snapshot_end as u64 == pointer.snapshot_end
            && state.deleted_count as u64 == pointer.deleted_count
            && state.bitmap.len() as u64 == pointer.bitmap_len
            && cached_crc == pointer.crc32c
            && pointer.snapshot_end <= physical_rows
        {
            return Ok(Some(Arc::clone(state)));
        }
    }
    load_deleted_state(partition_root, physical_rows)
}

// ---------------------------------------------------------------------------
// UPDATE overlay (see the UPDATE design notes): sparse per-cell patches held
// above the physical column files, published by one `.updated` pointer
// per partition exactly like tombstones. The types below mirror the
// Deleted* family field-for-field; a patch file carries, per patched
// column, sorted row positions and the replacement cells (raw fixed
// width bytes, or length-prefixed variable-numeric blob records).
// ---------------------------------------------------------------------------

pub(super) fn updated_corrupt(what: String) -> Error {
    Error::CorruptColumnFile(format!(".updated: {what}"))
}

/// File name of a published-candidate patch file (UPDATE design §4.1).
pub(crate) fn updated_patch_file_name(txid: u64) -> String {
    format!(".upd-{txid}.bin")
}

/// File name of patch staging for `txid` (never visible, never
/// referenced by a pointer).
pub(crate) fn updated_patch_staging_name(txid: u64) -> String {
    format!(".upd-{txid}.bin.tmp")
}

/// Write a patch file durably for the pointer flip (staging `.tmp`,
/// fsync, rename, dir fsync — all before the commit marker).
#[allow(dead_code)] // test-seed helper now that publishers stage+rename in two steps
pub(crate) fn write_updated_patch_file(
    partition_root: &Path,
    txid: u64,
    bytes: &[u8],
) -> Result<PathBuf> {
    stage_updated_patch_file(partition_root, txid, bytes)?;
    rename_staged_updated_patch_file(partition_root, txid)?;
    Ok(partition_root.join(updated_patch_file_name(txid)))
}

/// Write + fsync the staging patch `.upd-<txid>.bin.tmp` (+ dir
/// sync), WITHOUT renaming it to the final `.upd-<txid>.bin`.
/// UPDATE twin of [`stage_deleted_bitmap`] (#435 review round 2).
pub(crate) fn stage_updated_patch_file(
    partition_root: &Path,
    txid: u64,
    bytes: &[u8],
) -> Result<PathBuf> {
    stage_updated_patch_file_inner(partition_root, txid, bytes, true)
}

/// Replicated-apply twin of [`stage_updated_patch_file`] (#509): same
/// write + file fsync, but NO partition-directory fsync afterwards.
/// Sound only where the patch bytes are reconstructible from a durable
/// record — replicated apply (the `UpdateCommit` / `TxCommit` WAL
/// record carries the patches; a crash before the pointer flip
/// replays the record and re-stages from those bytes, and a lost
/// staging *name* is recreatable by
/// [`publish_staged_updated_patch_file`] from the same bytes). The
/// standalone journal path must keep [`stage_updated_patch_file`]:
/// its journal names the patch but does not carry its bytes, so the
/// staged name itself has to survive a crash for roll-forward.
/// Per-statement directory syncs for the payload rename would buy
/// nothing over boot repair (#509): recovery renames the staged
/// `.tmp` when it survived and otherwise defers the live pointer to
/// WAL replay, which rebuilds the patch from the record bytes; the
/// record itself stays retained until a whole-tree data sync has
/// also persisted the rename.
pub(crate) fn stage_updated_patch_file_replicated(
    partition_root: &Path,
    txid: u64,
    bytes: &[u8],
) -> Result<PathBuf> {
    stage_updated_patch_file_inner(partition_root, txid, bytes, false)
}

fn stage_updated_patch_file_inner(
    partition_root: &Path,
    txid: u64,
    bytes: &[u8],
    sync_partition_dir: bool,
) -> Result<PathBuf> {
    use std::io::Write;
    let staging = partition_root.join(updated_patch_staging_name(txid));
    {
        let mut f = File::create(&staging)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    if sync_partition_dir {
        sync_dir(partition_root)?;
    }
    Ok(staging)
}

/// Rename a staged patch file to its final name + dir sync.
/// Callers hold the partition writer guard.
pub(crate) fn rename_staged_updated_patch_file(partition_root: &Path, txid: u64) -> Result<()> {
    let staging = partition_root.join(updated_patch_staging_name(txid));
    let target = partition_root.join(updated_patch_file_name(txid));
    fs::rename(&staging, &target)?;
    sync_dir(partition_root)?;
    Ok(())
}

/// Publish a staged patch file under the writer guard (rename, or
/// re-stage from `bytes` if a concurrent sweep took the staging
/// file). UPDATE twin of [`publish_staged_deleted_bitmap`].
pub(crate) fn publish_staged_updated_patch_file(
    partition_root: &Path,
    txid: u64,
    bytes: &[u8],
) -> Result<()> {
    let staging = partition_root.join(updated_patch_staging_name(txid));
    let target = partition_root.join(updated_patch_file_name(txid));
    match fs::rename(&staging, &target) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            if !target.is_file() {
                stage_updated_patch_file(partition_root, txid, bytes)?;
                fs::rename(&staging, &target)?;
            }
        }
        Err(e) => return Err(e.into()),
    }
    // #509 (recovery-repair design): deliberately NO directory sync
    // here — see `publish_staged_deleted_bitmap`. A crash can
    // persist the `.updated` pointer rename while losing this patch
    // rename; boot renames the staged `.tmp` when it survived and
    // otherwise defers the live pointer to WAL replay, which
    // rebuilds the patch from the `UpdateCommit`/`TxCommit` record
    // bytes (the record is retained until a whole-tree data sync
    // has persisted the rename).
    Ok(())
}

/// Encode successor patches into the `.upd-<txid>.bin` image:
/// `[magic "ESUP"][version u32][count u32]` then per patch
/// `[name_len u32][name][width u32][n u32][positions u32×n]
/// [cells_len u32][cells]` (`width == 0` marks a variable-numeric
/// patch whose cells are `[record_len u32][record]×n`).
pub(crate) fn encode_updated_patches(patches: &[UpdatedColumnPatch]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(b"ESUP");
    out.extend_from_slice(&1u32.to_le_bytes());
    out.extend_from_slice(&(patches.len() as u32).to_le_bytes());
    for p in patches {
        out.extend_from_slice(&(p.name.len() as u32).to_le_bytes());
        out.extend_from_slice(p.name.as_bytes());
        out.extend_from_slice(&p.width.to_le_bytes());
        out.extend_from_slice(&(p.positions.len() as u32).to_le_bytes());
        for &pos in p.positions.iter() {
            out.extend_from_slice(&pos.to_le_bytes());
        }
        out.extend_from_slice(&(p.cells.len() as u32).to_le_bytes());
        out.extend_from_slice(&p.cells);
    }
    out
}

/// Decode a patch file image, validating structure and that positions
/// are strictly increasing and below `snapshot_end`.
pub(crate) fn decode_updated_patches(
    bytes: &[u8],
    snapshot_end: u64,
) -> Result<Vec<UpdatedColumnPatch>> {
    let corrupt = |what: String| updated_corrupt(format!("patch file: {what}"));
    let mut pos = 0usize;
    let take = |pos: &mut usize, n: usize| -> Result<&[u8]> {
        let end = pos
            .checked_add(n)
            .ok_or_else(|| corrupt("offset overflow".into()))?;
        let slice = bytes
            .get(*pos..end)
            .ok_or_else(|| corrupt("truncated patch file".into()))?;
        *pos = end;
        Ok(slice)
    };
    let take_u32 = |pos: &mut usize| -> Result<u32> {
        Ok(u32::from_le_bytes(
            take(pos, 4)?.try_into().expect("4 bytes"),
        ))
    };
    if take(&mut pos, 4)? != b"ESUP" {
        return Err(corrupt("bad magic".into()));
    }
    let version = take_u32(&mut pos)?;
    if version != 1 {
        return Err(corrupt(format!(
            "unsupported patch format version {version}"
        )));
    }
    let count = take_u32(&mut pos)? as usize;
    if count > 10_000 {
        return Err(corrupt(format!("patch count {count} out of range")));
    }
    let mut patches = Vec::with_capacity(count);
    for _ in 0..count {
        let name_len = take_u32(&mut pos)? as usize;
        let name = String::from_utf8(take(&mut pos, name_len)?.to_vec())
            .map_err(|_| corrupt("column name is not UTF-8".into()))?;
        if name.is_empty() {
            return Err(corrupt("empty column name".into()));
        }
        let width = take_u32(&mut pos)?;
        let n = take_u32(&mut pos)? as usize;
        let raw_positions = take(
            &mut pos,
            n.checked_mul(4)
                .ok_or_else(|| corrupt("n overflow".into()))?,
        )?;
        let mut positions = Vec::with_capacity(n);
        let mut prev: Option<u32> = None;
        for chunk in raw_positions.as_chunks::<4>().0 {
            let p = u32::from_le_bytes(*chunk);
            if u64::from(p) >= snapshot_end {
                return Err(corrupt(format!(
                    "patch position {p} >= snapshot_end {snapshot_end}"
                )));
            }
            if prev.is_some_and(|q| q >= p) {
                return Err(corrupt("patch positions not strictly increasing".into()));
            }
            prev = Some(p);
            positions.push(p);
        }
        let cells_len = take_u32(&mut pos)? as usize;
        let cells = take(&mut pos, cells_len)?.to_vec();
        if width == 0 {
            // Variable tier: exactly n length-prefixed records must
            // consume the cells image.
            let mut at = 0usize;
            for _ in 0..n {
                let len_bytes: [u8; 4] = cells
                    .get(at..at + 4)
                    .and_then(|s| s.try_into().ok())
                    .ok_or_else(|| corrupt("variable patch cells truncated".into()))?;
                at += 4 + u32::from_le_bytes(len_bytes) as usize;
                if at > cells.len() {
                    return Err(corrupt("variable patch record overruns cells".into()));
                }
            }
            if at != cells.len() {
                return Err(corrupt("variable patch cells have trailing bytes".into()));
            }
        } else if cells_len != n * width as usize {
            return Err(corrupt(format!(
                "fixed patch cells_len {cells_len} != n {n} × width {width}"
            )));
        }
        patches.push(UpdatedColumnPatch {
            name,
            width,
            positions: Arc::from(positions.into_boxed_slice()),
            cells: Arc::from(cells.into_boxed_slice()),
        });
    }
    if pos != bytes.len() {
        return Err(corrupt("trailing bytes after patches".into()));
    }
    Ok(patches)
}

/// One patched column of an [`UpdatedState`]: replacement cells for
/// the rows in `positions` (sorted, strictly increasing). `width` is
/// the fixed cell width in bytes, or `0` for a variable-numeric patch
/// whose `cells` are `[record_len u32][record]` concatenated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdatedColumnPatch {
    /// Schema column name.
    pub name: String,
    /// Fixed cell width in bytes; `0` = variable numeric.
    pub width: u32,
    /// Patched physical row positions, strictly increasing.
    pub positions: Arc<[u32]>,
    /// Replacement cells (see above).
    pub cells: Arc<[u8]>,
}

impl UpdatedColumnPatch {
    /// Build a patch (positions must already be sorted unique — the
    /// executor builds them in scan order, decoded files are validated).
    pub fn new(name: String, width: u32, positions: Vec<u32>, cells: Vec<u8>) -> Self {
        UpdatedColumnPatch {
            name,
            width,
            positions: Arc::from(positions.into_boxed_slice()),
            cells: Arc::from(cells.into_boxed_slice()),
        }
    }

    /// Number of patched cells.
    pub fn len(&self) -> usize {
        self.positions.len()
    }

    /// Whether the patch is empty.
    pub fn is_empty(&self) -> bool {
        self.positions.is_empty()
    }

    /// Replacement cell bytes for `row` (fixed-width patches only).
    pub fn patched_cell(&self, row: u32) -> Option<&[u8]> {
        if self.width == 0 {
            return None;
        }
        let idx = self.positions.binary_search(&row).ok()?;
        let w = self.width as usize;
        self.cells.get(idx * w..idx * w + w)
    }

    /// `(row, record bytes)` pairs for a variable-numeric patch.
    pub fn var_records(&self) -> Vec<(u32, &[u8])> {
        let mut out = Vec::with_capacity(self.positions.len());
        let mut at = 0usize;
        for &row in self.positions.iter() {
            let Some(len_bytes) = self.cells.get(at..at + 4) else {
                break;
            };
            let len = u32::from_le_bytes(len_bytes.try_into().expect("4 bytes")) as usize;
            at += 4;
            let Some(rec) = self.cells.get(at..at + len) else {
                break;
            };
            out.push((row, rec));
            at += len;
        }
        out
    }
}

/// The `.updated` pointer (UPDATE design §4.1): one space-separated
/// line naming the live patch file, its layout binding, patch count,
/// file length and CRC-32C cross-checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdatedPointer {
    /// UPDATE transaction that produced this patch file.
    pub txid: u64,
    /// Local generation binding (`-` = legacy gen 0).
    pub gen_name: String,
    /// Layout descriptor the patch positions refer to.
    pub layout: LayoutDesc,
    /// Scan universe bound: positions are always `< snapshot_end`.
    pub snapshot_end: u64,
    /// Number of patched columns in the patch file.
    pub patch_count: u64,
    /// Byte length of `.upd-<txid>.bin`.
    pub file_len: u64,
    /// CRC-32C of the patch file bytes.
    pub crc32c: u32,
    /// Log position (`record_seq`) of the producing commit (#676;
    /// see [`DeletedPointer::seq`]). 0 = unknown.
    pub seq: u64,
}

impl UpdatedPointer {
    /// Pointer for a patch file image: length/count/CRC are derived
    /// from `patches` + `bytes` so the cross-checks cannot drift.
    pub fn from_patches(
        txid: u64,
        gen_name: String,
        layout: LayoutDesc,
        snapshot_end: u64,
        patches: &[UpdatedColumnPatch],
        bytes: &[u8],
    ) -> Self {
        UpdatedPointer {
            txid,
            gen_name,
            layout,
            snapshot_end,
            patch_count: patches.len() as u64,
            file_len: bytes.len() as u64,
            crc32c: crc32c_fast(bytes),
            seq: 0,
        }
    }

    /// Canonical pointer line (optional trailing `codec_crc` exactly
    /// for compressed generations, as in `.deleted`).
    pub fn to_line(&self) -> String {
        let codec_suffix = if self.layout.codec_crc != 0 {
            format!(" {:08x}", self.layout.codec_crc)
        } else {
            String::new()
        };
        // #676: trailing `seq=<record_seq>` (omitted when unknown).
        let seq_suffix = if self.seq > 0 {
            format!(" seq={}", self.seq)
        } else {
            String::new()
        };
        format!(
            "v1 {} {} {} {} {:08x} {:08x} {} {} {} {:08x}{}{}\n",
            self.txid,
            self.gen_name,
            self.layout.epoch,
            self.layout.body_rows,
            self.layout.parted_crc,
            self.layout.body_crc,
            self.snapshot_end,
            self.patch_count,
            self.file_len,
            self.crc32c,
            codec_suffix,
            seq_suffix
        )
    }

    /// Parse a pointer line (malformed = `CorruptColumnFile`, never a
    /// silent drop — that would resurrect pre-update values).
    pub fn parse_line(text: &str) -> Result<Self> {
        let mut it = text.split_whitespace();
        let version = it.next().unwrap_or_default();
        if version != "v1" {
            return Err(updated_corrupt(format!(
                "bad .updated version {version:?} (expected v1)"
            )));
        }
        let txid = parse_u64_field(it.next().unwrap_or_default(), "txid")?;
        let gen_name = it.next().unwrap_or_default().to_string();
        if gen_name != LEGACY_GEN_NAME && !is_generation_name(&gen_name) {
            return Err(updated_corrupt(format!(
                "bad gen_name {gen_name:?} (expected `-` or gen-<digits>)"
            )));
        }
        let epoch = parse_u64_field(it.next().unwrap_or_default(), "layout_epoch")?;
        let body_rows = parse_u64_field(it.next().unwrap_or_default(), "body_rows")?;
        let parted_crc = parse_hex_u32(it.next().unwrap_or_default(), "parted_crc")?;
        let body_crc = parse_hex_u32(it.next().unwrap_or_default(), "body_crc")?;
        let snapshot_end = parse_u64_field(it.next().unwrap_or_default(), "snapshot_end")?;
        let patch_count = parse_u64_field(it.next().unwrap_or_default(), "patch_count")?;
        let file_len = parse_u64_field(it.next().unwrap_or_default(), "file_len")?;
        let crc32c = parse_hex_u32(it.next().unwrap_or_default(), "crc32c")?;
        // Optional trailing codec CRC and `#676`'s tagged
        // `seq=<record_seq>` (see `DeletedPointer::parse_line`).
        let mut codec_crc = 0;
        let mut seen_codec = false;
        let mut seq = 0;
        let mut seen_seq = false;
        for field in it {
            if let Some(v) = field.strip_prefix("seq=") {
                if seen_seq {
                    return Err(updated_corrupt(
                        ".updated line has duplicate seq field".to_string(),
                    ));
                }
                seq = parse_u64_field(v, "seq")?;
                seen_seq = true;
            } else if !seen_codec {
                codec_crc = parse_hex_u32(field, "codec_crc")?;
                seen_codec = true;
            } else {
                return Err(updated_corrupt(
                    ".updated line has trailing fields".to_string(),
                ));
            }
        }
        Ok(UpdatedPointer {
            txid,
            gen_name,
            layout: LayoutDesc {
                epoch,
                body_rows,
                parted_crc,
                body_crc,
                codec_crc,
            },
            snapshot_end,
            patch_count,
            file_len,
            crc32c,
            seq,
        })
    }

    /// Path of the patch file this pointer names.
    pub fn patch_path(&self, partition_root: &Path) -> PathBuf {
        partition_root.join(updated_patch_file_name(self.txid))
    }

    /// Atomically publish this pointer (temp + fsync + rename + dir fsync).
    pub fn write_atomic(&self, partition_root: &Path) -> Result<()> {
        use std::io::Write;
        let tmp = partition_root.join(".updated.tmp");
        {
            let mut f = File::create(&tmp)?;
            f.write_all(self.to_line().as_bytes())?;
            f.sync_all()?;
        }
        fs::rename(&tmp, partition_root.join(UPDATED_POINTER_FILE))?;
        sync_dir(partition_root)?;
        Ok(())
    }

    /// Pre-stage the pointer temp (write + fsync, no rename); pair
    /// with [`Self::flip_staged`]. See `DeletedPointer::stage_temp`.
    pub fn stage_temp(&self, partition_root: &Path) -> Result<()> {
        use std::io::Write;
        let tmp = partition_root.join(".updated.tmp");
        let mut f = File::create(&tmp)?;
        f.write_all(self.to_line().as_bytes())?;
        f.sync_all()?;
        Ok(())
    }

    /// Flip a [`Self::stage_temp`]-staged pointer (rename + dir
    /// sync), falling back to [`Self::write_atomic`] when the
    /// staged temp vanished (concurrent sweep).
    pub fn flip_staged(&self, partition_root: &Path) -> Result<()> {
        let tmp = partition_root.join(".updated.tmp");
        match fs::rename(&tmp, partition_root.join(UPDATED_POINTER_FILE)) {
            Ok(()) => {
                sync_dir(partition_root)?;
                Ok(())
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => self.write_atomic(partition_root),
            Err(e) => Err(e.into()),
        }
    }

    /// Read `<partition_root>/.updated`; `Ok(None)` when absent.
    pub fn read_from(partition_root: &Path) -> Result<Option<Self>> {
        let path = partition_root.join(UPDATED_POINTER_FILE);
        match fs::read_to_string(&path) {
            Ok(text) => Ok(Some(Self::parse_line(&text)?)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(Error::Io(e)),
        }
    }
}

/// Outcome of validating an `.updated` pointer (mirrors
/// [`DeletedPointerState`]): inert means a layout event superseded the
/// overlay (GC it); any mismatch on a *live* pointer is hard corruption.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdatedPointerState {
    /// Pointer, descriptor, file length/CRC all agree.
    Live,
    /// `gen_name` != live generation.
    InertGenMismatch,
    /// Layout descriptor != live descriptor.
    InertLayoutMismatch,
}

/// Validate a committed `.updated` pointer against live state.
pub fn validate_updated_pointer(
    pointer: &UpdatedPointer,
    file_bytes: &[u8],
    live_gen: &str,
    layout: &LayoutDesc,
    physical_rows: u64,
) -> Result<UpdatedPointerState> {
    if pointer.gen_name != live_gen {
        return Ok(UpdatedPointerState::InertGenMismatch);
    }
    if pointer.layout != *layout {
        return Ok(UpdatedPointerState::InertLayoutMismatch);
    }
    let corrupt = |what: String| {
        Err(updated_corrupt(format!(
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
    if file_bytes.len() as u64 != pointer.file_len {
        return corrupt(format!(
            "patch file length {} != pointer file_len {}",
            file_bytes.len(),
            pointer.file_len
        ));
    }
    let computed_crc = crc32c_fast(file_bytes);
    if computed_crc != pointer.crc32c {
        return corrupt(format!(
            "patch file CRC {computed_crc:#010x} != pointer {:#010x}",
            pointer.crc32c
        ));
    }
    Ok(UpdatedPointerState::Live)
}

/// Live UPDATE overlay for one partition (UPDATE design §4.3):
/// immutable behind `Arc`, so a query snapshot pins the exact state it
/// started with. Positions are physical rows under `layout`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdatedState {
    /// UPDATE transaction that produced this state.
    pub txid: u64,
    /// Local generation binding (`-` = legacy gen 0).
    pub gen_name: String,
    /// Layout descriptor the positions refer to.
    pub layout: LayoutDesc,
    /// Scan universe bound captured at statement start.
    pub snapshot_end: usize,
    /// Patch file byte length (pointer cross-check, cached fast path).
    pub file_len: u64,
    /// Patch file CRC-32C (pointer cross-check, cached fast path).
    pub file_crc32c: u32,
    /// Per-column successor patches (merged over any predecessor).
    pub patches: Vec<UpdatedColumnPatch>,
}

impl UpdatedState {
    /// Build from a *validated* pointer + decoded patches.
    pub fn from_validated(pointer: &UpdatedPointer, patches: Vec<UpdatedColumnPatch>) -> Self {
        UpdatedState {
            txid: pointer.txid,
            gen_name: pointer.gen_name.clone(),
            layout: pointer.layout,
            snapshot_end: pointer.snapshot_end as usize,
            file_len: pointer.file_len,
            file_crc32c: pointer.crc32c,
            patches,
        }
    }

    /// Index of the patch for column `name`, if any.
    pub fn patch_index(&self, name: &str) -> Option<usize> {
        self.patches.iter().position(|p| p.name == name)
    }

    /// Whether this overlay patches column `name`.
    pub fn patches_column(&self, name: &str) -> bool {
        self.patch_index(name).is_some()
    }

    /// Replacement cell bytes for (`name`, `row`) in a fixed-width patch.
    pub fn patched_cell(&self, name: &str, row: u32) -> Option<&[u8]> {
        let ord = self.patch_index(name)?;
        self.patches[ord].patched_cell(row)
    }
}

/// Encode sparse typed `values` (aligned with `positions`) into raw
/// patch cells for `def`: fixed-width little-endian cells, or
/// `[len u32][record]` concatenated for the variable tier (empty
/// record = NULL). Symbol columns take pre-interned local ids
/// (`symbol_ids`, same length); other variants must match `def`
/// exactly — a mismatch is a corrupt patch, never a silent skip.
/// Returns `(width, cells)` for [`UpdatedColumnPatch::new`].
pub(crate) fn patch_cells_from_values(
    def: &ColumnDef,
    values: &crate::types::ColumnData,
    symbol_ids: Option<&[u32]>,
) -> Result<(u32, Vec<u8>)> {
    use crate::types::ColumnData;
    let bad = |what: &str| {
        Error::CorruptColumnFile(format!("UPDATE patch for column {:?}: {what}", def.name))
    };
    if def.is_var_blob_storage() {
        // Patch cells: `[len u32][record]` per value, len 0 = NULL.
        // Text-var records are the tagged blob records (empty string
        // = the 1-byte tag record, never len 0).
        let mut cells = Vec::new();
        if def.is_text_var_column() {
            let ColumnData::SymbolStr(vals) = values else {
                return Err(bad("values are not text strings"));
            };
            let mut record: Vec<u8> = Vec::new();
            for v in vals {
                match v {
                    None => cells.extend_from_slice(&0u32.to_le_bytes()),
                    Some(s) => {
                        record.clear();
                        crate::types::text_var_encode(Some(s), &mut record);
                        cells.extend_from_slice(&(record.len() as u32).to_le_bytes());
                        cells.extend_from_slice(&record);
                    }
                }
            }
        } else {
            let ColumnData::NumericVar(vals) = values else {
                return Err(bad("values are not the variable numeric tier"));
            };
            for v in vals {
                match v {
                    None => cells.extend_from_slice(&0u32.to_le_bytes()),
                    Some(d) => {
                        let blob = d.to_var_blob();
                        cells.extend_from_slice(&(blob.len() as u32).to_le_bytes());
                        cells.extend_from_slice(&blob);
                    }
                }
            }
        }
        return Ok((0, cells));
    }
    let width = def.width() as u32;
    let mut cells = Vec::with_capacity(values.len() * width as usize);
    match (def.ty, values) {
        (ColumnType::Bool, ColumnData::Bool(v)) => {
            for &b in v {
                cells.push(b);
            }
        }
        (ColumnType::Short, ColumnData::Short(v)) => {
            for &x in v {
                cells.extend_from_slice(&x.to_le_bytes());
            }
        }
        (ColumnType::Int, ColumnData::Int(v)) => {
            for &x in v {
                cells.extend_from_slice(&x.to_le_bytes());
            }
        }
        (ColumnType::Long, ColumnData::Long(v)) => {
            for &x in v {
                cells.extend_from_slice(&x.to_le_bytes());
            }
        }
        (ColumnType::Real, ColumnData::Real(v)) => {
            for &x in v {
                cells.extend_from_slice(&x.to_le_bytes());
            }
        }
        (ColumnType::Float, ColumnData::Float(v)) => {
            for &x in v {
                cells.extend_from_slice(&x.to_le_bytes());
            }
        }
        (ColumnType::Symbol, ColumnData::Symbol(v)) => {
            for &x in v {
                cells.extend_from_slice(&x.to_le_bytes());
            }
        }
        (ColumnType::Symbol, ColumnData::SymbolStr(_)) => {
            let ids = symbol_ids.ok_or_else(|| bad("symbol values without interned ids"))?;
            if ids.len() != values.len() {
                return Err(bad("symbol ids length mismatch"));
            }
            for &x in ids {
                cells.extend_from_slice(&x.to_le_bytes());
            }
        }
        (ColumnType::Timestamp, ColumnData::Timestamp(v)) => {
            for &x in v {
                cells.extend_from_slice(&x.to_le_bytes());
            }
        }
        (ColumnType::Numeric, ColumnData::Numeric8(v)) => {
            for &x in v {
                cells.extend_from_slice(&x.to_le_bytes());
            }
        }
        (ColumnType::Numeric, ColumnData::Numeric16(v)) => {
            for &x in v {
                cells.extend_from_slice(&x.to_le_bytes());
            }
        }
        (ColumnType::Uuid, ColumnData::Uuid(v)) => {
            for x in v {
                cells.extend_from_slice(x.as_bytes());
            }
        }
        _ => return Err(bad("values variant does not match the column type")),
    }
    Ok((width, cells))
}

/// Validate decoded patches against a schema: every name must be a
/// schema column and every width must match the column's storage
/// (`0` exactly for variable numerics).
pub(crate) fn validate_updated_patches_against_schema(
    patches: &[UpdatedColumnPatch],
    schema: &[ColumnDef],
) -> Result<()> {
    for p in patches {
        let def = schema.iter().find(|d| d.name == p.name).ok_or_else(|| {
            updated_corrupt(format!(
                "patch names unknown column {:?} (not in schema)",
                p.name
            ))
        })?;
        let want = if def.is_var_blob_storage() {
            0
        } else {
            def.width() as u32
        };
        if p.width != want {
            return Err(updated_corrupt(format!(
                "patch for column {:?} has width {} but schema width is {want}",
                p.name, p.width
            )));
        }
    }
    Ok(())
}

/// Load and validate the live UPDATE overlay of one partition:
/// absent pointer ⇒ `Ok(None)`; gen/layout mismatch ⇒ inert
/// `Ok(None)`; any mismatch on a live pointer (missing/short patch
/// file, bad CRC, unknown column, position out of universe) is
/// [`Error::CorruptColumnFile`], never a silent `None`.
pub(crate) fn load_updated_state(
    partition_root: &Path,
    physical_rows: u64,
    schema: &[ColumnDef],
) -> Result<Option<Arc<UpdatedState>>> {
    // #391 (updated twin): same publish+GC race as
    // `load_deleted_state` -- a missing patch file under a superseded
    // pointer is not corruption; retry against the successor. Still
    // missing under the same live pointer stays a hard error.
    for attempt in 0..8 {
        let Some(pointer) = UpdatedPointer::read_from(partition_root)? else {
            return Ok(None);
        };
        let live_gen = live_generation_name(partition_root);
        let layout = current_layout_desc(partition_root)?;
        if pointer.gen_name != live_gen || pointer.layout != layout {
            return Ok(None);
        }
        #[cfg(any(test, feature = "fault-inject"))]
        run_overlay_load_pause_hook(partition_root);
        let bytes = match fs::read(pointer.patch_path(partition_root)) {
            Ok(bytes) => bytes,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                match UpdatedPointer::read_from(partition_root)? {
                    None => continue,
                    Some(current) if current != pointer => continue,
                    Some(_) => {
                        let now_gen = live_generation_name(partition_root);
                        let now_layout = current_layout_desc(partition_root)?;
                        if pointer.gen_name != now_gen || pointer.layout != now_layout {
                            return Ok(None);
                        }
                        if attempt + 1 >= 8 {
                            return Err(updated_corrupt(format!(
                                "tx {} patch file {} missing for live pointer in generation {live_gen}",
                                pointer.txid,
                                updated_patch_file_name(pointer.txid)
                            )));
                        }
                        continue;
                    }
                }
            }
            Err(e) => return Err(Error::Io(e)),
        };
        match validate_updated_pointer(&pointer, &bytes, &live_gen, &layout, physical_rows)? {
            UpdatedPointerState::Live => {}
            UpdatedPointerState::InertGenMismatch | UpdatedPointerState::InertLayoutMismatch => {
                return Ok(None);
            }
        }
        let patches = decode_updated_patches(&bytes, pointer.snapshot_end)?;
        if patches.len() as u64 != pointer.patch_count {
            return Err(updated_corrupt(format!(
                "tx {} patch file holds {} patches but pointer patch_count is {}",
                pointer.txid,
                patches.len(),
                pointer.patch_count
            )));
        }
        validate_updated_patches_against_schema(&patches, schema)?;
        return Ok(Some(Arc::new(UpdatedState::from_validated(
            &pointer, patches,
        ))));
    }
    Err(updated_corrupt(
        ".updated pointer kept changing during load; retry the statement".into(),
    ))
}

/// [`load_updated_state`] with a pointer-compare fast path for
/// read-only refresh (mirrors `load_deleted_state_cached`).
pub(crate) fn load_updated_state_cached(
    partition_root: &Path,
    physical_rows: u64,
    schema: &[ColumnDef],
    cached: Option<&Arc<UpdatedState>>,
) -> Result<Option<Arc<UpdatedState>>> {
    let Some(pointer) = UpdatedPointer::read_from(partition_root)? else {
        return Ok(None);
    };
    if let Some(state) = cached {
        if state.txid == pointer.txid
            && state.gen_name == pointer.gen_name
            && state.layout == pointer.layout
            && state.snapshot_end as u64 == pointer.snapshot_end
            && state.patches.len() as u64 == pointer.patch_count
            && state.file_len == pointer.file_len
            && state.file_crc32c == pointer.crc32c
            && pointer.snapshot_end <= physical_rows
        {
            return Ok(Some(Arc::clone(state)));
        }
    }
    load_updated_state(partition_root, physical_rows, schema)
}

/// Whether the live generation was written by an ALTER that carried
/// tombstones over (its `.alter-complete` marker says so).
pub(super) fn alter_keeps_deleted(partition_root: &Path) -> bool {
    fs::read_to_string(resolve_storage_dir(partition_root).join(".alter-complete"))
        .is_ok_and(|marker| marker.lines().any(|line| line.trim() == "carry_deleted=1"))
}

/// Whether a live tombstone pointer's validation should defer to
/// WAL replay (see [`recover_deleted_pointers`]): the caller
/// passes `wal_present` for the engine's REAL WAL location (hot
/// root / `ReplState::wal_dir()`, never guessed from the
/// partition path — tier roots have no WAL beside them), and
/// either the pointer's `snapshot_end` exceeds the recovered
/// physical rows, or (#509) its bitmap payload is missing
/// — a power loss persisted the pointer rename while losing the
/// payload rename, and replay re-applies the record that produced
/// the bitmap. Used by handle seeding at engine discovery, which
/// runs after recovery and would otherwise re-raise the deferred
/// error and brick the boot the deferral just saved; skipping the
/// seed leaves the lazy access-time load to fence loudly if replay
/// never resolves the pointer.
pub(crate) fn deleted_pointer_deferred(
    partition_root: &Path,
    physical_rows: u64,
    wal_present: bool,
) -> bool {
    wal_present
        && matches!(
            DeletedPointer::read_from(partition_root),
            Ok(Some(ptr)) if ptr.snapshot_end > physical_rows
                || (ptr.bitmap_len > 0 && !ptr.bitmap_path(partition_root).exists())
        )
}

/// Whether the live generation was written by an ALTER that carried
/// UPDATE overlays over (its `.alter-complete` marker says so).
pub(super) fn alter_keeps_updated(partition_root: &Path) -> bool {
    fs::read_to_string(resolve_storage_dir(partition_root).join(".alter-complete"))
        .is_ok_and(|marker| marker.lines().any(|line| line.trim() == "carry_updated=1"))
}

/// Key for the materialised UPDATE-overlay caches below: `(update
/// txid, patch ordinal, base length)`.
pub(super) type UpdatedCacheKey = (u64, usize, usize);
/// Materialised patched fixed-width columns (see `Partition::updated_cache`).
pub(super) type UpdatedFixedCache = HashMap<UpdatedCacheKey, Arc<Vec<u128>>>;
/// Materialised patched variable-numeric `(offsets, blob)` pairs.
pub(super) type UpdatedVarCache = HashMap<UpdatedCacheKey, Arc<(Vec<u64>, Vec<u8>)>>;
