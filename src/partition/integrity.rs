use super::*;

/// CRC32C of bitmap/journal bytes, bit-identical to
/// [`crate::repl::log::crc32c`] but hardware-accelerated where
/// available (design section 19 scan budget: pointer derivation
/// and load validation CRC the whole bitmap serially and cost
/// milliseconds at 10M+ rows with the byte-at-a-time software
/// loop). Falls back to the software implementation unchanged.
pub(crate) fn crc32c_fast(data: &[u8]) -> u32 {
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("sse4.2") {
            // SAFETY: the crc32 instruction is exercised only after
            // runtime detection of SSE4.2 above.
            return unsafe { crc32c_sse42(data) };
        }
    }
    crate::repl::log::crc32c(data)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
unsafe fn crc32c_sse42(data: &[u8]) -> u32 {
    crc32c_sse42_update(0xFFFF_FFFF, data) ^ 0xFFFF_FFFF
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
unsafe fn crc32c_sse42_update(mut crc: u32, data: &[u8]) -> u32 {
    use core::arch::x86_64::{_mm_crc32_u32, _mm_crc32_u64, _mm_crc32_u8};
    let (chunks, rem) = data.as_chunks::<8>();
    for c in chunks {
        crc = _mm_crc32_u64(u64::from(crc), u64::from_le_bytes(*c)) as u32;
    }
    if rem.len() >= 4 {
        let w = u32::from_le_bytes(rem[..4].try_into().expect("4-byte chunk"));
        crc = _mm_crc32_u32(crc, w);
        for &b in &rem[4..] {
            crc = _mm_crc32_u8(crc, b);
        }
    } else {
        for &b in rem {
            crc = _mm_crc32_u8(crc, b);
        }
    }
    crc
}

/// CRC32C (Castagnoli, reflected poly 0x82F63B78) byte table for the
/// software streaming update; bit-identical to the SSE4.2 path and
/// to [`crate::repl::log::crc32c`].
const CRC32C_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut c = i as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 {
                0x82F6_3B78 ^ (c >> 1)
            } else {
                c >> 1
            };
            k += 1;
        }
        table[i] = c;
        i += 1;
    }
    table
};

/// Continue a CRC32C state (internal, pre-final-xor convention:
/// start from `0xFFFF_FFFF`) over `data`.
fn crc32c_update(mut crc: u32, data: &[u8]) -> u32 {
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("sse4.2") {
            // SAFETY: guarded by runtime detection above.
            return unsafe { crc32c_sse42_update(crc, data) };
        }
    }
    for &b in data {
        let idx = ((crc ^ u32::from(b)) & 0xFF) as usize;
        crc = CRC32C_TABLE[idx] ^ (crc >> 8);
    }
    crc
}

/// Streaming CRC32C hasher (same values as [`crc32c_fast`] over the
/// concatenation of all `update` inputs, in order).
#[derive(Debug, Clone)]
pub(crate) struct Crc32cStream {
    state: u32,
}

impl Crc32cStream {
    pub(crate) fn new() -> Self {
        Crc32cStream { state: 0xFFFF_FFFF }
    }

    pub(crate) fn update(&mut self, data: &[u8]) {
        self.state = crc32c_update(self.state, data);
    }

    pub(crate) fn finish(&self) -> u32 {
        self.state ^ 0xFFFF_FFFF
    }
}

/// GF(2) matrix-vector multiply for CRC32C combine (zlib-style,
/// reflected Castagnoli polynomial): `sum = mat * vec`.
fn crc32c_gf2_times(mat: &[u32; 32], mut vec: u32) -> u32 {
    let mut sum: u32 = 0;
    let mut i = 0;
    while vec != 0 {
        if vec & 1 != 0 {
            sum ^= mat[i];
        }
        vec >>= 1;
        i += 1;
    }
    sum
}

/// `square = mat * mat` (GF(2) matrix square) for combine.
fn crc32c_gf2_square(square: &mut [u32; 32], mat: &[u32; 32]) {
    for (n, slot) in square.iter_mut().enumerate() {
        *slot = crc32c_gf2_times(mat, mat[n]);
    }
}

/// Combine two finished CRC32C values: `crc32c_combine(crc(ab),
/// crc(b), len(b)) == crc(a ++ b)` (zlib `crc32_combine` ported
/// to the reflected Castagnoli polynomial `0x82F63B78`).
pub(crate) fn crc32c_combine(mut crc1: u32, crc2: u32, mut len2: u64) -> u32 {
    let mut odd = [0u32; 32];
    let mut even = [0u32; 32];
    odd[0] = 0x82F6_3B78;
    let mut row: u32 = 1;
    for slot in odd.iter_mut().skip(1) {
        *slot = row;
        row <<= 1;
    }
    crc32c_gf2_square(&mut even, &odd);
    crc32c_gf2_square(&mut odd, &even);
    loop {
        crc32c_gf2_square(&mut even, &odd);
        if len2 & 1 != 0 {
            crc1 = crc32c_gf2_times(&even, crc1);
        }
        len2 >>= 1;
        if len2 == 0 {
            break;
        }
        crc32c_gf2_square(&mut odd, &even);
        if len2 & 1 != 0 {
            crc1 = crc32c_gf2_times(&odd, crc1);
        }
        len2 >>= 1;
        if len2 == 0 {
            break;
        }
    }
    crc1 ^ crc2
}

/// Four-lane parallel CRC32C over a byte string of known total
/// length (issue #560 round 5): the serial SSE4.2 chain is
/// latency-bound (~2.4 GB/s measured), which put the seal-time
/// `.parted` source CRC over the +2% seal budget. Lanes consume
/// contiguous quarters concurrently (instruction-level
/// parallelism) and combine at `finish` — bit-identical to
/// [`crc32c_fast`] over the concatenation. Feeding more or fewer
/// bytes than `total_len` is a caller bug (extra bytes land in
/// the last lane and corrupt the result, like any CRC misuse).
#[derive(Debug, Clone)]
pub(crate) struct Crc32cParallel4 {
    lanes: [Crc32cStream; 4],
    lane_lens: [u64; 4],
    quarter: u64,
    total: u64,
    pos: u64,
}

impl Crc32cParallel4 {
    pub(crate) fn new(total_len: u64) -> Self {
        let quarter = total_len.div_ceil(4).max(1);
        Crc32cParallel4 {
            lanes: [
                Crc32cStream::new(),
                Crc32cStream::new(),
                Crc32cStream::new(),
                Crc32cStream::new(),
            ],
            lane_lens: [0; 4],
            quarter,
            total: total_len,
            pos: 0,
        }
    }

    pub(crate) fn update(&mut self, mut data: &[u8]) {
        while !data.is_empty() {
            let lane = (self.pos / self.quarter).min(3) as usize;
            let lane_end = if lane < 3 {
                (lane as u64 + 1) * self.quarter
            } else {
                self.total
            };
            let take = (lane_end.saturating_sub(self.pos) as usize).min(data.len());
            let take = take.max(1);
            self.lanes[lane].update(&data[..take]);
            self.lane_lens[lane] += take as u64;
            self.pos += take as u64;
            data = &data[take..];
        }
    }

    pub(crate) fn finish(&self) -> u32 {
        let mut crc = self.lanes[0].finish();
        for lane in 1..4 {
            crc = crc32c_combine(crc, self.lanes[lane].finish(), self.lane_lens[lane]);
        }
        crc
    }
}

#[cfg(test)]
mod parallel_crc_tests {
    use super::*;

    fn patterned(len: usize) -> Vec<u8> {
        (0..len)
            .map(|i| ((i * 2654435761usize) >> 13) as u8)
            .collect()
    }

    #[test]
    fn parallel4_matches_serial_and_combine_concats() {
        for len in [0usize, 1, 3, 7, 8, 15, 16, 31, 100, 4096, 1_000_003] {
            let data = patterned(len);
            let want = crc32c_fast(&data);
            // One-shot parallel feed.
            let mut p = Crc32cParallel4::new(len as u64);
            p.update(&data);
            assert_eq!(p.finish(), want, "parallel one-shot len={len}");
            // Chunked feeds (writer-style 64 KiB / odd splits).
            let mut p = Crc32cParallel4::new(len as u64);
            let mut at = 0;
            let mut step = 1usize;
            while at < data.len() {
                let end = (at + step).min(data.len());
                p.update(&data[at..end]);
                at = end;
                step = step.saturating_mul(3).min(65_536);
            }
            assert_eq!(p.finish(), want, "parallel chunked len={len}");
            // Combine property at every split of a small buffer.
            if len <= 100 {
                for split in 0..=len {
                    let a = crc32c_fast(&data[..split]);
                    let b = crc32c_fast(&data[split..]);
                    assert_eq!(
                        crc32c_combine(a, b, (len - split) as u64),
                        want,
                        "combine split={split} len={len}"
                    );
                }
            }
        }
    }
}

/// CRC-32C over a sealed body's *present* runs: for every symbol
/// slot with a non-empty run, in body (slot) order, a marker byte,
/// the slot's dictionary string (length-prefixed), and the run
/// length; the trailing NULL bucket contributes its own marker +
/// run length. `offsets` is a `.parted` offsets table
/// (`len == num_symbols + 2`); `symbols[i]` is the dictionary string
/// for slot `i` (missing entries hash as the empty string).
///
/// The CRC depends only on what determines physical row positions —
/// the strings actually present in the body and how many rows each
/// occupies. Unrelated dictionary entries (present in the file but
/// with an empty run, or appended after the seal) and the raw symbol
/// id numbers never enter the hash, so nodes whose dictionaries
/// differ in unreferenced entries — or that grew since the seal —
/// still derive the identical descriptor for the same sealed body,
/// while any real layout divergence (different string in a present
/// slot, different run lengths) changes it.
///
/// This run-based CRC is retained ONLY as the derivation fallback
/// for compressed generations (whose raw column bytes are not
/// directly hashable) and schema-less legacy fixtures. New seal
/// writers persist the stronger full-body content CRC
/// ([`body_content_crc`]), which also pins within-slice row order
/// and every non-cluster column value; seal-time writes and the
/// raw-generation derivation both use it, so they cannot drift
/// apart.
pub(crate) fn body_crc(offsets: &[u64], symbols: &[String]) -> u32 {
    let mut buf = Vec::new();
    if offsets.len() < 2 {
        return crc32c_fast(&buf);
    }
    let num_symbols = offsets.len() - 2;
    for slot in 0..num_symbols {
        let run = offsets[slot + 1].saturating_sub(offsets[slot]);
        if run == 0 {
            continue;
        }
        let s = symbols.get(slot).map(|s| s.as_str()).unwrap_or("");
        buf.push(0u8);
        buf.extend_from_slice(&(s.len() as u64).to_le_bytes());
        buf.extend_from_slice(s.as_bytes());
        buf.extend_from_slice(&run.to_le_bytes());
    }
    let null_run = offsets[num_symbols + 1].saturating_sub(offsets[num_symbols]);
    if null_run > 0 {
        buf.push(1u8);
        buf.extend_from_slice(&null_run.to_le_bytes());
    }
    crc32c_fast(&buf)
}

/// Full-body content CRC of a sealed generation (the `body_crc`
/// field new seal writers persist): CRC32C over every column's
/// bytes for the first `body_rows` rows, in schema order. Framing
/// per column is a `u64` segment length followed by the segment
/// bytes — fixed columns contribute `body_rows * width` bytes
/// (zero-padded when the file is short/missing, matching the
/// permuted writers' zero-row semantics); variable-numeric columns
/// contribute their offsets entries `0..=body_rows` followed by
/// the blob prefix they delimit. Post-seal tail rows past
/// `body_rows` never enter the hash.
///
/// Unlike the run-based [`body_crc`], this pins the actual values
/// at every body position: two nodes whose sealed bodies differ
/// in any byte — including a within-slice permutation the runs
/// and offsets cannot see — record different descriptors, so a
/// positional DELETE fences instead of deleting the wrong rows.
/// The permuted seal writers accumulate this same CRC while
/// writing (`crate::cluster`); this function recomputes it from a
/// finished generation for the `.layout`-absent derivation and
/// the seal heal paths, and both must agree byte-for-byte.
pub(crate) fn body_content_crc(
    storage: &Path,
    schema: &[ColumnDef],
    body_rows: u64,
) -> Result<u32> {
    use std::io::Read;
    fn hash_prefix(stream: &mut Crc32cStream, path: &Path, len: u64) -> Result<()> {
        let mut hashed: u64 = 0;
        if len > 0 {
            if let Ok(mut file) = File::open(path) {
                let mut buf = vec![0u8; 64 * 1024];
                while hashed < len {
                    let want = ((len - hashed) as usize).min(buf.len());
                    match file.read(&mut buf[..want]) {
                        Ok(0) => break,
                        Ok(n) => {
                            stream.update(&buf[..n]);
                            hashed += n as u64;
                        }
                        Err(e) => return Err(Error::Io(e)),
                    }
                }
            }
        }
        // Missing/short file bytes hash as zeros (writer semantics).
        const ZEROS: [u8; 8192] = [0u8; 8192];
        while hashed < len {
            let n = (((len - hashed) as usize).min(ZEROS.len())) as u64;
            stream.update(&ZEROS[..n as usize]);
            hashed += n;
        }
        Ok(())
    }
    let mut stream = Crc32cStream::new();
    for def in schema {
        if def.is_var_blob_storage() {
            let offsets_path = storage.join(crate::types::column_file_name(&def.name));
            let entry_bytes = (body_rows.saturating_add(1)).saturating_mul(8);
            // Blob prefix length = offsets[body_rows] (0 when the
            // offsets file is missing/short).
            let mut blob_len: u64 = 0;
            if let Ok(mut file) = File::open(&offsets_path) {
                use std::io::{Seek, SeekFrom};
                if file
                    .seek(SeekFrom::Start(body_rows.saturating_mul(8)))
                    .is_ok()
                {
                    let mut raw = [0u8; 8];
                    if file.read_exact(&mut raw).is_ok() {
                        blob_len = u64::from_le_bytes(raw);
                    }
                }
            }
            let seg_len = entry_bytes.saturating_add(blob_len);
            stream.update(&seg_len.to_le_bytes());
            hash_prefix(&mut stream, &offsets_path, entry_bytes)?;
            let blob_path = crate::types::var_blob_path(&offsets_path);
            hash_prefix(&mut stream, &blob_path, blob_len)?;
        } else {
            let width = def.width() as u64;
            let seg_len = body_rows.saturating_mul(width);
            stream.update(&seg_len.to_le_bytes());
            hash_prefix(
                &mut stream,
                &storage.join(crate::types::column_file_name(&def.name)),
                seg_len,
            )?;
        }
    }
    Ok(stream.finish())
}

// ---------------------------------------------------------------------
// F3 (durability audit): per-storage `.checksums` sidecar.
//
// Bit-rot in a checkpointed raw column file was served silently
// forever (mmap'd bytes trusted; WAL overlap-compare only covers
// uncheckpointed records). The sidecar records, per column file
// (variable-numeric blobs included), the length + CRC32C at the
// last checkpoint / generation publish / deferred sync. Recovery
// verifies BEFORE any truncation:
//
// * actual == recorded → full-content CRC must match;
// * actual >  recorded → the recorded prefix must CRC-match (the
//   uncheckpointed tail belongs to length reconciliation + WAL
//   replay, exactly as before);
// * actual <  recorded → checkpointed bytes lost after
//   certification: hard corruption at every gate EXCEPT recovery
//   (#536). The one legitimate producer is an engine cut
//   (rollback / heal / torn-append reconciliation) that crashed
//   between the file sync and its trusted sidecar rewrite; boot
//   recovery reconciles row counts across all columns, cuts to
//   the proven count and completes the rewrite itself, so only
//   the recovery gate tolerates the shape (see
//   `PartitionChecksumReport::recovery_corruption`).
//
// A missing sidecar = never checkpointed / pre-F3 directory:
// unverified, opens exactly as before (additive file, no format
// bump) — files written without sidecars by design (fresh
// generations before their first certify, compressed generations)
// stay readable. A malformed sidecar (bad trailer CRC /
// unparseable line) is itself corruption: every gate refuses
// loudly — delete the sidecar to fall back to unverified recovery.
// A present sidecar with no entry for a file that appeared after
// it was written (ALTER-new column pre-stamp shapes, lazily
// created `~var` blobs) likewise stays unverified: the file was
// never published under this sidecar. The tombstone
// `.del-*.bm` files are out of scope v1: they already carry
// length+CRC in the `.deleted` pointer and are validated on load.
// ---------------------------------------------------------------------

/// Column-checksum sidecar file inside a partition storage directory.
pub const CHECKSUMS_FILE: &str = ".checksums";

/// Name of the retired REPAIR intent marker (#586): earlier builds
/// wrote it into a generation directory while a fill was in flight
/// and treated its mere presence as licence to retire a diverged
/// strict manifest. No current code writes or honours it — a
/// leftover or planted file is inert — but backups and snapshots
/// still skip the name so the stray file is never carried into a
/// restored or replicated tree.
pub const REPAIR_INTENT_FILE: &str = ".repair-intent";

/// Startup-heal provenance marker (round-2 F3, bounded in
/// round 3): one line per healed partition,
/// `<table>\t<date>\t<floor_seq>\t<proven_end>`. The Raft startup
/// heal writes it (atomically, before truncating) whenever it
/// cuts physical rows back to the log-proven end;
/// `verify_data_dir`'s WAL cross-check then skips ONLY the
/// appends the heal actually cut while the partition still sits
/// exactly at `proven_end` with those appends not yet applied
/// (see `wal_append_behind_issues`). As soon as the SM applies
/// past the floor, a later write lands, or the physical count
/// moves off `proven_end` for any reason, the exemption expires
/// and the full cross-check applies — so a genuinely truncated
/// or zeroed column after a heal still fails loudly. No marker
/// = no heal happened = the cross-check applies in full.
///
/// Location: inside `wal/` (see [`heal_proof_paths`]). The `wal/`
/// directory is already node-local state excluded from snapshot
/// capture and from cross-node byte-identical tree comparisons,
/// and segment purges delete only `*.seg` files, so the marker
/// survives log purge. A snapshot install resets `wal/` and with
/// it the marker — harmless: the post-install WAL holds only
/// post-snapshot records, whose appends the cross-check evaluates
/// against the snapshot's physical rows as usual.
pub const HEAL_PROOF_FILE: &str = ".healproof";

/// Candidate locations of the heal marker under a data root, in
/// preference order: `wal/.healproof` (current), then
/// `.healproof` at the root (round-2 early builds).
fn heal_proof_paths(root: &Path) -> [PathBuf; 2] {
    [
        root.join("wal").join(HEAL_PROOF_FILE),
        root.join(HEAL_PROOF_FILE),
    ]
}

/// Sidecar header line (format version 1).
pub(crate) const CHECKSUMS_HEADER: &str = "# esuyo-checksums v1";

/// Per-file verdict of [`verify_partition_checksums_report`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnChecksumStatus {
    /// Length and CRC match the sidecar exactly.
    Ok,
    /// File is longer than recorded (appends since the checkpoint)
    /// and the recorded prefix CRC matches.
    OkPrefix { recorded_len: u64, extra_bytes: u64 },
    /// Bytes in the recorded range do not match the recorded CRC:
    /// bit rot, or a torn write inside checkpointed territory.
    Mismatch {
        recorded_len: u64,
        recorded_crc: u32,
        computed_crc: u32,
    },
    /// File is shorter than the sidecar recorded (checkpointed
    /// bytes lost, or an engine cut whose trusted sidecar rewrite
    /// never landed): hard corruption at every strict gate (#536);
    /// only boot recovery tolerates-and-completes it.
    ShorterThanRecorded { recorded_len: u64, actual_len: u64 },
    /// No sidecar entry covers this file (no sidecar yet, or the
    /// column was added by ALTER after the sidecar was written).
    Unverified,
    /// The sidecar records bytes for a file that does not exist
    /// (recovery's missing-file logic owns the verdict).
    MissingFile { recorded_len: u64 },
}

impl ColumnChecksumStatus {
    /// Short stable label for SQL/admin reporting.
    pub fn label(&self) -> &'static str {
        match self {
            ColumnChecksumStatus::Ok => "ok",
            ColumnChecksumStatus::OkPrefix { .. } => "ok-prefix",
            ColumnChecksumStatus::Mismatch { .. } => "mismatch",
            ColumnChecksumStatus::ShorterThanRecorded { .. } => "shorter-than-recorded",
            ColumnChecksumStatus::Unverified => "unverified",
            ColumnChecksumStatus::MissingFile { .. } => "missing-file",
        }
    }
}

/// Sidecar-level verdict: the `.checksums` file itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChecksumsSidecarState {
    /// Present and structurally valid (trailer CRC matches).
    Present,
    /// Absent (pre-F3 directory, or never checkpointed): files are
    /// unverified but recovery proceeds exactly as before F3.
    Absent,
    /// Present but malformed (unparseable / trailer CRC mismatch).
    Corrupt(String),
}

/// Full verification report for one partition storage directory:
/// sidecar state + one status per schema column file (blobs too).
#[derive(Debug, Clone)]
pub struct PartitionChecksumReport {
    pub storage: PathBuf,
    pub sidecar: ChecksumsSidecarState,
    pub columns: Vec<(crate::types::FileStem, ColumnChecksumStatus)>,
    /// Offline-only findings (only populated by [`verify_data_dir`]):
    /// column files whose lengths do not describe the same number of
    /// complete rows (whole-row or partial-row truncation, a variable
    /// numeric offsets/blob pair that disagree, or a compressed
    /// generation whose files disagree with its manifest). Live
    /// reports (`VERIFY TABLE`, the recovery gate) leave this empty:
    /// a running writer flushes column files one by one, so unequal
    /// lengths can be a transient flush order, and recovery owns
    /// torn-tail reconciliation.
    pub length_issues: Vec<String>,
    /// Whether this generation carries a compression manifest. A
    /// compressed generation is protected by its container CRCs even
    /// when it has no `.checksums` sidecar.
    pub compressed: bool,
    /// Offline WAL/watermark cross-check findings (only populated by
    /// [`verify_data_dir`]): a partition whose physical rows are behind
    /// a WAL Append that startup replay would refuse (`LogGap`).
    pub wal_issues: Vec<String>,
    /// Offline-only metadata findings (only populated by
    /// [`verify_data_dir`]): damage to the small descriptor files that
    /// steer reads — `.attrs` (sorted/cluster flags), `.layout`
    /// (layout descriptor), `<sym>.parted` slices, the `.schema`
    /// table-id header — plus, attached to the first report (or a
    /// synthetic root-only report), root-level problems in `sym`
    /// (the symbol dictionary), `.repl_state`, and `<table>.cluster`.
    /// Live reports leave this empty (a running writer's descriptors
    /// can be mid-publish).
    pub meta_issues: Vec<String>,
    /// WARN-class offline metadata findings: shapes the engine
    /// itself loads as intentionally stale (e.g. a `.layout`
    /// descriptor pair both copies of which still describe the
    /// pre-`ALTER TABLE ... DROP COLUMN` body — the ALTER publish
    /// does not rewrite `.layout`). Reported as `WARN` lines by
    /// `admin verify-data`; deliberately NOT corruption: they do
    /// not change the exit code and `is_clean` ignores them. A
    /// false positive (refusing a healthy tree) is worse than a
    /// miss, so anything that cannot be classified safely lands
    /// here rather than in `meta_issues`.
    pub meta_warns: Vec<String>,
    /// #468: a strict partition manifest (same generation + schema
    /// pin) whose certified prefix no longer verifies — a column
    /// file shorter than its certified length, a prefix CRC
    /// mismatch, a sealed `.parted` disagreement, or a corrupt
    /// manifest. Certified bytes lost after certification is hard
    /// corruption even when a `.checksums` sidecar exists (the
    /// sidecar's shorter-than-recorded shape is benign only for
    /// post-checkpoint truncations the manifest also certifies).
    /// `None` for stale-generation/stale-schema manifests and
    /// compressed generations (legacy/container rules own those).
    pub manifest_issue: Option<String>,
}

impl PartitionChecksumReport {
    /// First hard-corruption verdict, if any (malformed sidecar, a
    /// CRC mismatch, or — #536 — a file the sidecar recorded bytes
    /// for now missing or shorter than recorded): the message the
    /// scan/open, presync and supersession gates refuse with.
    /// `admin verify-data` and the backup source checks already
    /// treated those last two shapes as corruption; aligning this
    /// verdict closes the fail-open at live open/scan.
    ///
    /// Deliberately NOT corruption here (published-without-sidecar
    /// shapes a healthy tree legitimately carries — see the F3
    /// block comment): an absent sidecar, a present sidecar with
    /// no entry for a file that appeared after it was written
    /// (`Unverified`), a file longer than recorded with a matching
    /// prefix (`OkPrefix`: appends since the checkpoint), and the
    /// synthetic `MissingFile { recorded_len: 0 }` for a raw column
    /// with no entry at all (recovery's missing-file logic owns
    /// that shape). Recovery's pre-truncation gate uses
    /// [`Self::recovery_corruption`] instead, which additionally
    /// tolerates the stale-short shape its row reconciliation and
    /// trusted sidecar completion exist to finish.
    pub fn corruption(&self) -> Option<String> {
        if let ChecksumsSidecarState::Corrupt(detail) = &self.sidecar {
            return Some(format!(
                "{}: checksum sidecar corrupt: {detail}",
                self.storage.display()
            ));
        }
        if let Some(issue) = &self.manifest_issue {
            return Some(issue.clone());
        }
        for (name, status) in &self.columns {
            match status {
                ColumnChecksumStatus::Mismatch {
                    recorded_len,
                    recorded_crc,
                    computed_crc,
                } => {
                    return Some(format!(
                        "{}: column file checksum mismatch over {recorded_len} bytes \
                         (recorded crc {recorded_crc:#010x}, computed {computed_crc:#010x}) \
                         — bit rot or torn write in checkpointed data",
                        self.storage.join(name).display()
                    ));
                }
                ColumnChecksumStatus::ShorterThanRecorded {
                    recorded_len,
                    actual_len,
                } => {
                    return Some(format!(
                        "{}: shorter than recorded in .checksums \
                         ({actual_len} < {recorded_len} bytes) — checkpointed bytes lost \
                         after certification (#536; recovery's stale-short completion \
                         is the only tolerated shape, at boot only)",
                        self.storage.join(name).display()
                    ));
                }
                ColumnChecksumStatus::MissingFile { recorded_len } if *recorded_len > 0 => {
                    return Some(format!(
                        "{}: recorded in .checksums ({recorded_len} bytes) but missing \
                         from the partition (#536)",
                        self.storage.join(name).display()
                    ));
                }
                _ => {}
            }
        }
        None
    }

    /// Recovery-gate form of [`Self::corruption`]: malformed
    /// sidecar, strict-manifest issue and CRC mismatch refuse boot
    /// before any truncation (unchanged F3 discipline), but a
    /// recorded file that is now shorter — or missing beside an
    /// otherwise empty partition — does NOT refuse here. That
    /// stale-short shape is exactly the crash window between an
    /// engine cut's file sync and its trusted sidecar rewrite:
    /// recovery's row-count reconciliation proves the surviving
    /// row count across every column, cuts to it, and completes
    /// the sidecar rewrite itself (`recover_partition_dir`), so
    /// refusing here would brick a healthy tree that crashed in
    /// that window. A recorded file missing beside nonempty
    /// columns still refuses in that same reconciliation. Every
    /// non-recovery consumer (live open/scan verdict, presync,
    /// supersession checks) uses the strict [`Self::corruption`].
    pub fn recovery_corruption(&self) -> Option<String> {
        if let ChecksumsSidecarState::Corrupt(detail) = &self.sidecar {
            return Some(format!(
                "{}: checksum sidecar corrupt: {detail}",
                self.storage.display()
            ));
        }
        if let Some(issue) = &self.manifest_issue {
            return Some(issue.clone());
        }
        for (name, status) in &self.columns {
            if let ColumnChecksumStatus::Mismatch {
                recorded_len,
                recorded_crc,
                computed_crc,
            } = status
            {
                return Some(format!(
                    "{}: column file checksum mismatch over {recorded_len} bytes \
                     (recorded crc {recorded_crc:#010x}, computed {computed_crc:#010x}) \
                     — bit rot or torn write in checkpointed data",
                    self.storage.join(name).display()
                ));
            }
        }
        None
    }

    /// Whether the report carries no actionable corruption: no hard
    /// corruption (see [`Self::corruption`]), no missing/short column
    /// file, and no WAL/watermark inconsistency.
    /// Whether this partition has no checksum protection at all: a raw
    /// generation with no `.checksums` sidecar (never checkpointed, or
    /// pre-F3). Compressed generations carry container CRCs instead.
    /// Same-length damage inside such a partition cannot be detected
    /// until the next checkpoint writes a sidecar; the offline
    /// verifier reports the count explicitly instead of staying silent
    /// about the blind spot.
    pub fn is_unprotected(&self) -> bool {
        matches!(self.sidecar, ChecksumsSidecarState::Absent) && !self.compressed
    }

    pub fn is_clean(&self) -> bool {
        self.corruption().is_none()
            && self.manifest_issue.is_none()
            && self.length_issues.is_empty()
            && self.wal_issues.is_empty()
            && self.meta_issues.is_empty()
            && !self.columns.iter().any(|(_, s)| {
                matches!(
                    s,
                    ColumnChecksumStatus::MissingFile { .. }
                        | ColumnChecksumStatus::ShorterThanRecorded { .. }
                )
            })
    }
}

/// CRC32C of the first `len` bytes of `path` (streaming; stops
/// early if the file shrank underfoot).
pub(crate) fn crc32c_of_prefix(path: &Path, len: u64) -> Result<u32> {
    use std::io::Read as _;
    let mut f = File::open(path)?;
    let mut hasher = Crc32cStream::new();
    let mut remaining = len;
    let mut buf = [0u8; 64 * 1024];
    while remaining > 0 {
        let want = remaining.min(buf.len() as u64) as usize;
        let n = f.read(&mut buf[..want])?;
        if n == 0 {
            // Short read: the file shrank underfoot. Returning a
            // CRC over fewer bytes than `len` would silently
            // certify a length the CRC does not cover.
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!(
                    "file {} shrank below recorded length {len} during checksum",
                    path.display()
                ),
            )));
        }
        hasher.update(&buf[..n]);
        remaining -= n as u64;
    }
    Ok(hasher.finish())
}

/// Parse `.checksums` content: header + `<name> <len> <crc32c-hex>`
/// lines + `#end <crc32c-hex>` trailer over all preceding bytes.
/// Err(String) describes the malformation.
pub(crate) fn parse_checksums(
    bytes: &[u8],
) -> std::result::Result<Vec<(crate::types::FileStem, u64, u32)>, String> {
    let text = std::str::from_utf8(bytes).map_err(|e| format!("not utf-8: {e}"))?;
    let (body, trailer) = text
        .rsplit_once("#end ")
        .ok_or_else(|| "missing #end trailer".to_string())?;
    let trailer_crc = u32::from_str_radix(trailer.trim(), 16)
        .map_err(|_| format!("unparseable #end trailer {trailer:?}"))?;
    let computed = crc32c_fast(body.as_bytes());
    if computed != trailer_crc {
        return Err(format!(
            "trailer CRC {trailer_crc:#010x} != computed {computed:#010x} over preceding bytes"
        ));
    }
    let mut lines = body.lines();
    match lines.next() {
        Some(header) if header == CHECKSUMS_HEADER => {}
        other => {
            return Err(format!(
                "bad header {other:?} (expected {CHECKSUMS_HEADER:?})"
            ));
        }
    }
    let mut entries = Vec::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        let mut fields = line.split_whitespace();
        let (Some(name), Some(len), Some(crc)) = (fields.next(), fields.next(), fields.next())
        else {
            return Err(format!("malformed entry line {line:?}"));
        };
        if fields.next().is_some() {
            return Err(format!("malformed entry line {line:?} (extra fields)"));
        }
        let len: u64 = len
            .parse()
            .map_err(|_| format!("unparseable length in entry {line:?}"))?;
        let crc = u32::from_str_radix(crc, 16)
            .map_err(|_| format!("unparseable crc in entry {line:?}"))?;
        entries.push((crate::types::FileStem::from_encoded(name), len, crc));
    }
    Ok(entries)
}

/// Verify one storage directory's column files against its sidecar,
/// reporting a per-file verdict (never fails on data mismatch —
/// see [`PartitionChecksumReport::corruption`]; Io errors propagate).
pub fn verify_partition_checksums_report(
    storage: &Path,
    schema: &[ColumnDef],
) -> Result<PartitionChecksumReport> {
    let mut report = PartitionChecksumReport {
        storage: storage.to_path_buf(),
        sidecar: ChecksumsSidecarState::Absent,
        columns: Vec::with_capacity(schema.len()),
        length_issues: Vec::new(),
        compressed: false,
        wal_issues: Vec::new(),
        meta_issues: Vec::new(),
        meta_warns: Vec::new(),
        manifest_issue: None,
    };
    // A compressed generation legitimately has no raw column files for
    // its encoded fixed columns; only raw generations must carry every
    // schema column file.
    let raw_generation = !crate::compression::generation_is_compressed(storage);
    report.compressed = !raw_generation;
    let entries: HashMap<crate::types::FileStem, (u64, u32)> =
        match fs::read(storage.join(CHECKSUMS_FILE)) {
            Ok(bytes) => match parse_checksums(&bytes) {
                Ok(entries) => {
                    report.sidecar = ChecksumsSidecarState::Present;
                    entries
                        .into_iter()
                        .map(|(name, len, crc)| (name, (len, crc)))
                        .collect()
                }
                Err(detail) => {
                    report.sidecar = ChecksumsSidecarState::Corrupt(detail);
                    HashMap::new()
                }
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => HashMap::new(),
            Err(e) => return Err(Error::Io(e)),
        };
    for name in column_sidecar_files(schema) {
        let status = verify_sidecar_file(storage, &name, entries.get(&name), raw_generation)?;
        report.columns.push((name, status));
    }
    // #468: the strict-manifest verdict rides along regardless of
    // sidecar presence (a present sidecar must not mask certified
    // bytes lost after its checkpoint).
    report.manifest_issue = strict_manifest_issue(storage, schema);
    Ok(report)
}

/// Per-file sidecar verdict (see [`ColumnChecksumStatus`]).
fn verify_sidecar_file(
    storage: &Path,
    name: &crate::types::FileStem,
    entry: Option<&(u64, u32)>,
    raw_generation: bool,
) -> Result<ColumnChecksumStatus> {
    let path = storage.join(name);
    let meta = match fs::metadata(&path) {
        Ok(m) => Some(m),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(Error::Io(e)),
    };
    let Some(&(recorded_len, recorded_crc)) = entry else {
        // No sidecar entry: normally unverified, but a raw generation
        // with a missing schema column file (e.g. an interrupted DROP
        // left `.schema` behind without its columns) can never be
        // healthy; surface it even without a sidecar.
        return match (meta, raw_generation) {
            (None, true) => Ok(ColumnChecksumStatus::MissingFile { recorded_len: 0 }),
            _ => Ok(ColumnChecksumStatus::Unverified),
        };
    };
    let actual_len = match meta {
        Some(m) => m.len(),
        None => return Ok(ColumnChecksumStatus::MissingFile { recorded_len }),
    };
    if actual_len < recorded_len {
        return Ok(ColumnChecksumStatus::ShorterThanRecorded {
            recorded_len,
            actual_len,
        });
    }
    let computed_crc = crc32c_of_prefix(&path, recorded_len)?;
    if computed_crc != recorded_crc {
        return Ok(ColumnChecksumStatus::Mismatch {
            recorded_len,
            recorded_crc,
            computed_crc,
        });
    }
    if actual_len == recorded_len {
        Ok(ColumnChecksumStatus::Ok)
    } else {
        Ok(ColumnChecksumStatus::OkPrefix {
            recorded_len,
            extra_bytes: actual_len - recorded_len,
        })
    }
}

/// Strict gate: hard-refuse (`CorruptColumnFile`) when the
/// sidecar is malformed, a checkpointed column file's bytes no
/// longer match it, or a file the sidecar recorded bytes for is
/// missing/shorter than recorded (#536). Absent-sidecar /
/// no-entry (`Unverified`) and prefix-verified append tail
/// (`OkPrefix`) states are not corruption (see the F3 block
/// comment above).
pub(crate) fn verify_partition_checksums(storage: &Path, schema: &[ColumnDef]) -> Result<()> {
    let report = verify_partition_checksums_report(storage, schema)?;
    match report.corruption() {
        Some(msg) => Err(Error::CorruptColumnFile(msg)),
        None => Ok(()),
    }
}

/// Process-lifetime memo for partition checksum verdicts, keyed by
/// (storage dir, schema fingerprint, sidecar content CRC, manifest
/// content CRC): a sidecar or manifest rewrite (checkpoint /
/// generation publish / deferred sync) changes the key and forces a
/// fresh verification, while appends — which never rewrite
/// checkpointed prefix bytes — reuse the verdict. Recovery,
/// `VERIFY TABLE`, and `admin verify-data` always verify fresh and
/// never consult this cache; a snapshot swap clears it (the tree
/// under the same paths was replaced wholesale).
///
/// The key alone cannot see a column file restored/truncated in
/// place (#468: copying certified bytes back over a torn file
/// changes neither sidecar nor manifest CRC), so each entry also
/// stores a (length, mtime) snapshot of the schema column files it
/// was computed against. A healthy verdict stays valid while files
/// only grow by appends; a damaged verdict is rechecked on ANY
/// snapshot change (length or mtime — a same-length restore must
/// clear it); any shrink rechecks even a healthy verdict.
/// Certified sidecar entries handed to `Partition` (issue #560
/// round 5): `(file stem, recorded len, recorded CRC)` for every
/// column whose sidecar verification passed on the memo pass.
pub(crate) type CertifiedCrcs = Vec<(crate::types::FileStem, u64, u32)>;

type ChecksumVerdictKey = (PathBuf, u32, u32, u32);
type ChecksumVerdict = (
    Option<String>,
    Vec<(Option<u64>, Option<std::time::SystemTime>)>,
    // Certified `(file stem, recorded len, recorded CRC)` entries
    // whose sidecar verification passed (`Ok` / `OkPrefix`),
    // captured on the same verification pass (issue #560 round
    // 5): `Partition` hands these to the derived-index gates so
    // a sealed partition's expected source CRC is O(1) instead
    // of a streaming re-read. Appends keep the entries valid
    // (the certified prefix bytes never change in place — see
    // the memo validity rules below).
    CertifiedCrcs,
);
static CHECKSUM_VERDICTS: OnceLock<Mutex<HashMap<ChecksumVerdictKey, ChecksumVerdict>>> =
    OnceLock::new();

/// Drop every memoized checksum/manifest verdict. Called when the
/// data root was replaced wholesale (snapshot install / rollback):
/// the same storage paths now hold different bytes, and a keyed
/// verdict computed against the old tree must never answer for the
/// new one.
pub(crate) fn clear_partition_checksum_verdicts() {
    if let Some(cache) = CHECKSUM_VERDICTS.get() {
        crate::lock(cache).clear();
    }
}

/// Memoized hard-corruption verdict for one storage dir: `Some`
/// when the sidecar is malformed, a checkpointed column file fails
/// its recorded CRC, or a strict partition manifest's certified
/// prefix no longer verifies (see
/// [`PartitionChecksumReport::corruption`]; #468: the manifest
/// verdict applies even when a sidecar is present — the sidecar's
/// shorter-than-recorded benign shape must not mask certified
/// bytes lost after the sidecar checkpoint). No certification
/// record at all yields `None` (unverified here; recovery owns
/// those verdicts).
pub(super) fn partition_checksum_error(storage: &Path, schema: &[ColumnDef]) -> Option<String> {
    memoized_checksum_verdict(storage, schema).and_then(|(verdict, _)| verdict)
}

/// Certified `(stem, len, crc)` entries for one storage dir from
/// the same memoized verification pass as
/// [`partition_checksum_error`] (issue #560 round 5). Empty when
/// the report cannot be computed or no sidecar entry verified.
pub(crate) fn partition_certified_crcs(storage: &Path, schema: &[ColumnDef]) -> CertifiedCrcs {
    memoized_checksum_verdict(storage, schema)
        .map(|(_, entries)| entries)
        .unwrap_or_default()
}

/// Shared memoized-verdict computation behind
/// [`partition_checksum_error`] and [`partition_certified_crcs`]:
/// one verification pass fills both the corruption verdict and
/// the certified-CRC entries, so handing CRCs to `Partition`
/// costs no extra streaming reads. `None` when the report
/// itself cannot be computed (Io), matching the error fn's
/// long-standing shape.
/// Certified `(stem, len, crc)` entries for the files whose
/// per-file verdict in `report` verified (`Ok` / `OkPrefix`),
/// from a fresh sidecar parse (issue #560 round 5). Shared by
/// the memoized-verdict path and recovery's checksum gate so
/// both hand `Partition` / the discard checks the same entries
/// without a second verification pass.
pub(crate) fn certified_entries_from_report(
    storage: &Path,
    report: &PartitionChecksumReport,
) -> CertifiedCrcs {
    let verified: std::collections::HashSet<&crate::types::FileStem> = report
        .columns
        .iter()
        .filter_map(|(name, status)| match status {
            ColumnChecksumStatus::Ok | ColumnChecksumStatus::OkPrefix { .. } => Some(name),
            _ => None,
        })
        .collect();
    certified_entries_from_verified(storage, &verified)
}

fn certified_entries_from_verified(
    storage: &Path,
    verified: &std::collections::HashSet<&crate::types::FileStem>,
) -> CertifiedCrcs {
    match fs::read(storage.join(CHECKSUMS_FILE)) {
        Ok(bytes) => parse_checksums(&bytes)
            .unwrap_or_default()
            .into_iter()
            .filter(|(name, _, _)| verified.contains(name))
            .collect(),
        Err(_) => Vec::new(),
    }
}

fn memoized_checksum_verdict(
    storage: &Path,
    schema: &[ColumnDef],
) -> Option<(Option<String>, CertifiedCrcs)> {
    let sidecar_crc = fs::read(storage.join(CHECKSUMS_FILE))
        .map(|b| crc32c_fast(&b))
        .unwrap_or(0);
    let root = partition_root_of_storage(storage);
    let manifest_crc = fs::read(root.join(".manifest"))
        .map(|b| crc32c_fast(&b))
        .unwrap_or(0);
    let schema_crc = crc32c_fast(format!("{schema:?}").as_bytes());
    let key = (storage.to_path_buf(), schema_crc, sidecar_crc, manifest_crc);
    let snapshot = column_file_snapshot(storage, schema);
    let cache = CHECKSUM_VERDICTS.get_or_init(|| Mutex::new(HashMap::new()));
    {
        let cache = crate::lock(cache);
        if let Some((verdict, stored, entries)) = cache.get(&key) {
            let still_valid = match verdict {
                // Healthy: appends only grow files and never rewrite
                // checkpointed prefixes, so growth keeps the verdict;
                // any shrink (truncate/restore-cut/delete) rechecks.
                None => snapshot
                    .iter()
                    .zip(stored.iter())
                    .all(|((len, _), (was, _))| len.unwrap_or(0) >= was.unwrap_or(0)),
                // Damaged: the way out is restoring bytes in place,
                // which may keep lengths (same-length rewrite) — any
                // length/mtime change forces a fresh verification.
                Some(_) => snapshot == *stored,
            };
            if still_valid {
                return Some((verdict.clone(), entries.clone()));
            }
        }
    }
    let report = verify_partition_checksums_report(storage, schema).ok()?;
    let verdict = report.corruption();
    // Certified entries: re-parse the (small) sidecar and keep
    // the entries whose per-file verdict verified Ok/OkPrefix —
    // the report itself carries no (len, crc) on `Ok`.
    let entries = certified_entries_from_report(storage, &report);
    let mut cache = crate::lock(cache);
    if cache.len() >= 4096 && !cache.contains_key(&key) {
        cache.clear();
    }
    cache.insert(key, (verdict.clone(), snapshot, entries.clone()));
    Some((verdict, entries))
}

/// Test / fault-injection pause inside [`write_partition_checksums`],
/// fired after the staging file is written and before the rename,
/// scoped to one storage path so parallel tests cannot consume
/// each other's hook. Lets a test remove the storage directory
/// (a generation publish superseding it) in exactly the window
/// where the rename would otherwise fail with ENOENT.
#[cfg(any(test, feature = "fault-inject"))]
type ChecksumsPauseHook = (PathBuf, Box<dyn FnOnce() + Send>);

#[cfg(any(test, feature = "fault-inject"))]
static CHECKSUMS_PAUSE_HOOK: Mutex<Vec<ChecksumsPauseHook>> = Mutex::new(Vec::new());

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API: armed by tests
pub fn set_checksums_pause_hook(path: PathBuf, hook: Box<dyn FnOnce() + Send>) {
    crate::lock(&CHECKSUMS_PAUSE_HOOK).push((path, hook));
}

#[cfg(any(test, feature = "fault-inject"))]
fn run_checksums_pause_hook(storage: &Path) {
    let hook = {
        let mut slot = crate::lock(&CHECKSUMS_PAUSE_HOOK);
        slot.iter()
            .position(|(p, _)| p.as_path() == storage)
            .map(|i| slot.swap_remove(i).1)
    };
    if let Some(hook) = hook {
        hook();
    }
}

/// CRC32C of the first `len` bytes of `path`, plus — when
/// `prefix_len` is given — the CRC of its first `prefix_len` bytes,
/// from ONE streaming pass split at the prefix boundary (the
/// checkpoint verify-first rule below needs both values; a second
/// pass would double the checkpoint read cost). A short read
/// (file shrank underfoot) errors like [`crc32c_of_prefix`].
pub(crate) fn crc32c_full_and_prefix(
    path: &Path,
    len: u64,
    prefix_len: Option<u64>,
) -> Result<(Option<u32>, u32)> {
    use std::io::Read as _;
    let mut f = File::open(path)?;
    let mut hasher = Crc32cStream::new();
    let mut prefix_crc = if prefix_len == Some(0) {
        Some(hasher.finish())
    } else {
        None
    };
    let mut seen: u64 = 0;
    let mut buf = [0u8; 64 * 1024];
    while seen < len {
        let mut want = (len - seen).min(buf.len() as u64) as usize;
        if let Some(pl) = prefix_len {
            if seen < pl {
                want = want.min((pl - seen) as usize);
            }
        }
        let n = f.read(&mut buf[..want])?;
        if n == 0 {
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                format!(
                    "file {} shrank below recorded length {len} during checksum",
                    path.display()
                ),
            )));
        }
        hasher.update(&buf[..n]);
        seen += n as u64;
        if prefix_crc.is_none() {
            if let Some(pl) = prefix_len {
                if seen == pl {
                    prefix_crc = Some(hasher.finish());
                }
            }
        }
    }
    Ok((prefix_crc, hasher.finish()))
}

/// Scoped-checkpoint entry (#332 round 4): refresh ONE partition's
/// sidecar (the `<root>/<date>/<table>` dir holding `.schema`) and
/// return the sidecar path written, or `None` when the partition
/// has no readable schema/storage (vanished mid-walk — the same
/// tolerance as [`write_all_partition_checksums`]). The scoped
/// checkpoint syncs only the returned sidecar plus files whose
/// stamps changed since the last certified checkpoint.
#[allow(dead_code)] // Step 1b: checkpoint paths certify manifests now; kept for tests/Stage-3 deletion
pub(crate) fn write_partition_checksums_at(part_root: &Path) -> Result<Option<std::path::PathBuf>> {
    let schema_path = part_root.join(".schema");
    if !schema_path.is_file() {
        return Ok(None);
    }
    let Ok(schema) = crate::types::read_schema_file(&schema_path) else {
        return Ok(None);
    };
    let storage = resolve_storage_dir(part_root);
    if !storage.is_dir() {
        return Ok(None);
    }
    write_partition_checksums(&storage, &schema)?;
    Ok(Some(storage.join(".checksums")))
}

/// (Re)write a storage directory's `.checksums` sidecar from the
/// current column-file bytes: temp + fsync + rename + dir fsync,
/// so a crash leaves the old or the new sidecar, never a torn one.
/// Files that do not exist are omitted (their absence is
/// recovery's missing-file logic, not the sidecar's business).
///
/// #388 verify-before-re-certify: when a sidecar already exists,
/// every already-certified prefix must still match its recorded
/// CRC in the bytes on disk before the new sidecar publishes —
/// a checkpoint certifies the extension it just synced, never
/// bytes it cannot account for. A prefix mismatch, a malformed
/// existing sidecar, a recorded file that shrank or vanished
/// all refuse (old sidecar left untouched, so recovery /
/// `verify-data` / online backup still see the corruption
/// instead of the checkpoint blessing it). Engine operations
/// that deliberately rewrite or shorten certified bytes (heal,
/// recovery truncation, rollback cuts) use
/// [`write_partition_checksums_trusted`] at the moment they make
/// the change — provenance is the operation itself, not this
/// re-read.
pub(crate) fn write_partition_checksums(storage: &Path, schema: &[ColumnDef]) -> Result<()> {
    write_partition_checksums_inner(storage, schema, false)
}

/// Trusted form of [`write_partition_checksums`] for the engine
/// operation that itself just wrote, truncated or proved the
/// column bytes (startup heal cuts, recovery truncation,
/// rollback tail cuts): computes the sidecar from current bytes
/// without demanding the previous sidecar still verify — the
/// bytes changed *by this operation*, under the WAL/proof that
/// justified the change. Checkpoint paths must never call this.
pub(crate) fn write_partition_checksums_trusted(
    storage: &Path,
    schema: &[ColumnDef],
) -> Result<()> {
    write_partition_checksums_inner(storage, schema, true)
}

/// Shared staging-name counter for the `.checksums` sidecar
/// writers. BOTH writers of `<storage>/.checksums` allocate their
/// staging path through [`checksums_staging_path`]: this writer
/// ([`write_partition_checksums_inner`]) and the manifest
/// certifier's sidecar refresh (`manifest_writer::ensure_sidecar`).
/// Each used to keep its own counter starting at 0, so in one
/// process the two writers handed out the SAME
/// `.checksums-<pid>-<n>.tmp` name to concurrent publishes —
/// whichever renamed first (or removed the file on its error
/// path) pulled the staging file out from under the other,
/// failing its rename with ENOENT (#487). One counter makes every
/// staging name private to its writer, in-process and by
/// construction.
static CHECKSUMS_TMP_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// The next unique `.checksums` staging path inside `storage`
/// (`.checksums-<pid>-<n>.tmp`; see [`checksums_staging_pid`] for
/// the sweeper/backup parse of the name).
pub(crate) fn checksums_staging_path(storage: &Path) -> PathBuf {
    storage.join(format!(
        ".checksums-{}-{}.tmp",
        std::process::id(),
        CHECKSUMS_TMP_COUNTER.fetch_add(1, Ordering::Relaxed)
    ))
}

fn write_partition_checksums_inner(
    storage: &Path,
    schema: &[ColumnDef],
    trusted: bool,
) -> Result<()> {
    use std::io::Write as _;
    if !storage.is_dir() {
        return Ok(());
    }
    let dir_identity = storage_dir_identity(storage);
    // #388: load the previously certified lengths/CRCs up front.
    // A malformed existing sidecar is itself corruption: refuse
    // rather than overwrite it with a fresh certification over
    // whatever bytes are on disk now.
    let recorded: HashMap<crate::types::FileStem, (u64, u32)> = if trusted {
        HashMap::new()
    } else {
        match fs::read(storage.join(CHECKSUMS_FILE)) {
            Ok(bytes) => match parse_checksums(&bytes) {
                Ok(entries) => entries
                    .into_iter()
                    .map(|(n, len, crc)| (n, (len, crc)))
                    .collect(),
                Err(detail) => {
                    return Err(Error::CorruptColumnFile(format!(
                        "{}: checksum sidecar corrupt: {detail} — refusing to re-certify partition bytes over a corrupt sidecar (#388)",
                        storage.display()
                    )));
                }
            },
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => HashMap::new(),
            Err(e) => return Err(Error::Io(e)),
        }
    };
    let mut content = String::from(CHECKSUMS_HEADER);
    content.push('\n');
    for name in column_sidecar_files(schema) {
        let path = storage.join(&name);
        let meta = match fs::metadata(&path) {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // #388: a file the old sidecar certified is gone.
                // Omitting it from the new sidecar would bless the
                // loss; refuse (unless the whole storage was
                // superseded mid-walk, the publisher's concern).
                if !trusted && recorded.contains_key(&name) {
                    if storage_superseded(storage, dir_identity) {
                        return Ok(());
                    }
                    let (rec_len, rec_crc) = recorded[&name];
                    return Err(Error::CorruptColumnFile(format!(
                        "{}: column file recorded in .checksums ({rec_len} bytes, crc {rec_crc:#010x}) is missing — refusing to re-certify its absence (#388)",
                        path.display()
                    )));
                }
                continue;
            }
            Err(_) => continue,
        };
        let rec = if trusted {
            None
        } else {
            recorded.get(&name).copied()
        };
        if let Some((rec_len, _)) = rec {
            if meta.len() < rec_len {
                if storage_superseded(storage, dir_identity) {
                    return Ok(());
                }
                // #388: a certified file shrank. A CRC over the
                // surviving prefix cannot be checked against the
                // recorded CRC over the longer length, and blindly
                // re-certifying the shorter bytes would bless a
                // truncated/corrupted file. Engine truncations
                // rewrite the sidecar themselves (trusted form)
                // when they cut; anything else stays refused.
                return Err(Error::CorruptColumnFile(format!(
                    "{}: column file shorter than recorded in .checksums ({rec_len} bytes) — refusing to re-certify shrunk bytes (#388)",
                    path.display()
                )));
            }
        }
        let (prefix_crc, crc) = match crc32c_full_and_prefix(&path, meta.len(), rec.map(|r| r.0)) {
            Ok(pair) => pair,
            Err(e) => {
                // The column file vanished under the CRC read: a
                // generation publish (or DROP) superseded this
                // storage directory mid-walk. Skip this partition
                // instead of failing the caller — for the
                // synchronous checkpoint that failure used to
                // propagate out of apply and fail-stop the node.
                // The publisher owns the new generation's sidecar,
                // and the pending-seal clamp keeps the checkpoint
                // from certifying the unpublished record (see
                // `storage_superseded`).
                if storage_superseded(storage, dir_identity) || !path.exists() {
                    return Ok(());
                }
                return Err(e);
            }
        };
        // #388: the already-certified prefix must still CRC-match
        // the recorded value. On mismatch refuse WITHOUT
        // publishing: the old sidecar stays in place so recovery,
        // `verify-data` and online backup keep reporting the
        // corruption instead of this checkpoint blessing it.
        if let Some((rec_len, rec_crc)) = rec {
            match prefix_crc {
                Some(computed) if computed == rec_crc => {}
                Some(computed) => {
                    return Err(Error::CorruptColumnFile(format!(
                        "{}: column file checksum mismatch over {rec_len} bytes (recorded crc {rec_crc:#010x}, computed {computed:#010x}) — refusing to re-certify corrupted checkpointed bytes (#388)",
                        path.display()
                    )));
                }
                None => {
                    return Err(Error::CorruptColumnFile(format!(
                        "{}: column file shorter than recorded in .checksums ({rec_len} bytes) — refusing to re-certify shrunk bytes (#388)",
                        path.display()
                    )));
                }
            }
        }
        // Append-only growth past the recorded length is fine (the
        // CRC covers the recorded prefix), but a SHRINK means a
        // rollback/truncate rewrote the bytes under the CRC read:
        // refuse rather than publish a sidecar whose CRC matches
        // neither the old nor the new content. The detached
        // periodic checkpoint treats this as skip-partition; the
        // synchronous checkpoint (write lock held, no concurrent
        // append) never observes it.
        if let Ok(after) = fs::metadata(&path) {
            if after.len() < meta.len() {
                return Err(Error::Io(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "column file {} shrank during checksum ({} -> {} bytes)",
                        path.display(),
                        meta.len(),
                        after.len()
                    ),
                )));
            }
        }
        content.push_str(&format!("{name} {} {crc:08x}\n", meta.len()));
    }
    let trailer = crc32c_fast(content.as_bytes());
    content.push_str(&format!("#end {trailer:08x}\n"));
    // Unique staging name per writer:
    // this sidecar is published from several CONCURRENT threads with
    // no common lock — the detached periodic-checkpoint worker
    // (`write_all_partition_checksums_best_effort`), synchronous
    // apply-time `sync_live_partition`, exec/COPY commit syncs and
    // seal publishes. Sharing one fixed `.checksums.tmp` name let a
    // sibling writer rename the shared temp away between this
    // writer's create and rename, failing its rename with ENOENT —
    // and when the victim was a synchronous apply sync, the error
    // poisoned the node's apply state until restart. A per-writer
    // unique suffix (still ending `.tmp`, so snapshot capture keeps
    // its vanish-tolerance for in-flight staging) makes every
    // writer's temp private; the rename race is gone at the source.
    // The counter lives in `checksums_staging_path`, shared with the
    // manifest certifier's sidecar writer — the only other writer of
    // this name; two private counters both starting at 0 handed the
    // same `<pid>-<n>` name to concurrent publishes (#487).
    // A crash mid-write leaves at most one small orphan temp per
    // crashed writer; `sweep_orphan_checksums_temps` removes them at
    // engine open (dead pid or older than an hour — never swept live
    // here: deleting temps here would recreate the race for
    // in-flight writers).
    let tmp = checksums_staging_path(storage);
    let write_tmp = || -> Result<()> {
        let mut f = File::create(&tmp).map_err(|e| crate::error::io_path(e, &tmp))?;
        f.write_all(content.as_bytes())
            .map_err(|e| crate::error::io_path(e, &tmp))?;
        f.sync_all().map_err(|e| crate::error::io_path(e, &tmp))?;
        Ok(())
    };
    if let Err(e) = write_tmp() {
        let _ = fs::remove_file(&tmp);
        // Staging creation failed because the storage directory
        // was superseded (removed / recreated by a publish)
        // under this write: nothing to certify for the old
        // generation. Other errors stay strict.
        if storage_superseded(storage, dir_identity) {
            return Ok(());
        }
        return Err(e);
    }
    #[cfg(any(test, feature = "fault-inject"))]
    run_checksums_pause_hook(storage);
    // Superseded while the staging file was written (the CRC
    // walk over a large partition takes long enough for a
    // background publish to flip and delete this generation):
    // publishing the stale sidecar into a recreated directory
    // would certify the old generation's CRCs against the new
    // generation's bytes, and renaming inside the removed
    // directory fails with ENOENT. Skip instead — the publisher
    // writes the new generation's sidecar at its flip.
    if storage_superseded(storage, dir_identity) {
        let _ = fs::remove_file(&tmp);
        return Ok(());
    }
    if let Err(e) = fs::rename(&tmp, storage.join(CHECKSUMS_FILE)) {
        // Only a superseded generation may skip: the discriminator
        // is the storage directory's identity (incl. birth time, #562), sampled
        // BEFORE the staging file is removed. Never gate on
        // `!tmp.exists()` after `remove_file(&tmp)` — that is always
        // true and would swallow every real rename IO error
        // (EISDIR/EACCES/ENOSPC/…) on a live generation as
        // "superseded", silently losing the sidecar (#487 round 2,
        // review Finding A). A live directory's rename error
        // propagates (strict callers fail loud and retry; the
        // best-effort callers keep their swallow-by-design policy).
        let superseded = storage_superseded(storage, dir_identity);
        let _ = fs::remove_file(&tmp);
        if superseded {
            return Ok(());
        }
        return Err(crate::error::io_path(e, &storage.join(CHECKSUMS_FILE)));
    }
    if let Err(e) = sync_dir(storage) {
        if storage_superseded(storage, dir_identity) {
            return Ok(());
        }
        return Err(e);
    }
    Ok(())
}

/// Heal-marker value: `(floor_seq, proven_end, horizon_seq)`.
/// `horizon_seq` is the last WAL seq present when the heal ran:
/// SM re-apply of appends at/below it ADVANCES the marker
/// (floor/proven_end follow the landed rows); the first applied
/// append above it (a genuinely new write) CLEARS the entry, so
/// after one more write the partition verifies with full checks
/// (round-3 lifecycle). Legacy 4-field lines (round-2 binaries)
/// parse with `horizon = floor` — already expired, so the first
/// later append clears them.
pub(crate) type HealProofEntry = (u64, u64, u64);

/// Read the heal-provenance marker ([`HEAL_PROOF_FILE`]) under
/// `root` (`wal/.healproof`, falling back to the early root
/// location): `(table, date) -> (floor_seq, proven_end, horizon)`,
/// keeping the highest floor (then highest end) per partition. A
/// missing/unreadable marker yields an empty map — the verify
/// cross-check then applies in full, exactly as before the
/// marker existed.
pub(crate) fn read_heal_proof(root: &Path) -> HashMap<(String, String), HealProofEntry> {
    let mut out: HashMap<(String, String), HealProofEntry> = HashMap::new();
    // Current location first (`wal/.healproof`), then the round-2
    // early root location; entries from both merge by highest floor.
    for path in heal_proof_paths(root) {
        let Ok(text) = fs::read_to_string(&path) else {
            continue;
        };
        for line in text.lines() {
            let mut it = line.split('\t');
            let (Some(table), Some(date), Some(floor), Some(end)) =
                (it.next(), it.next(), it.next(), it.next())
            else {
                continue;
            };
            if let (Ok(f), Ok(e)) = (floor.parse::<u64>(), end.parse::<u64>()) {
                let h = it.next().and_then(|s| s.parse::<u64>().ok()).unwrap_or(f);
                let ent = out
                    .entry((table.to_string(), date.to_string()))
                    .or_insert((f, e, h));
                if f > ent.0 || (f == ent.0 && e > ent.1) {
                    *ent = (f, e, h);
                }
            }
        }
    }
    out
}

/// Merge `entries`
/// (`(table, date, floor_seq, proven_end, horizon_seq)`) into
/// the heal-provenance marker under `root` (`wal/.healproof`) and
/// publish it atomically:
/// unique staging name per writer (pid + counter, mirroring
/// [`write_partition_checksums`]) + fsync + rename + dir fsync, so
/// a crash leaves the old or the new marker, never a torn one.
/// The heal calls this BEFORE truncating any column file: a kill
/// at any later heal phase therefore already has provenance on
/// disk, and the next startup's heal completes the cut + sidecar
/// rewrite idempotently. The SM apply path also calls this to
/// ADVANCE a marker as catch-up appends land (entries with a
/// higher floor win the merge).
pub(crate) fn write_heal_proof(
    root: &Path,
    entries: &[(String, String, u64, u64, u64)],
) -> Result<()> {
    if entries.is_empty() || !root.is_dir() {
        return Ok(());
    }
    let mut merged = read_heal_proof(root);
    for (t, d, f, e, h) in entries {
        let ent = merged.entry((t.clone(), d.clone())).or_insert((*f, *e, *h));
        if *f > ent.0 || (*f == ent.0 && *e > ent.1) {
            *ent = (*f, *e, *h);
        }
    }
    let r = publish_heal_proof_map(root, &merged);
    if r.is_ok() {
        heal_proof_refresh_cache(root);
    }
    r
}

/// Remove the marker entries for `keys` (round-3 expiry: first
/// post-horizon append, or a vacuum/seal/compress/close record —
/// after any of those the partition verifies with FULL checks).
/// Atomic publish like [`write_heal_proof`]; removing the last
/// entry deletes the marker file. Best-effort callers log and
/// continue: a stale entry is only ever re-advanced by the next
/// startup heal.
pub(crate) fn clear_heal_proof_partitions(root: &Path, keys: &[(String, String)]) -> Result<()> {
    if keys.is_empty() || !root.is_dir() {
        return Ok(());
    }
    let mut merged = read_heal_proof(root);
    let mut changed = false;
    for k in keys {
        changed |= merged.remove(k).is_some();
    }
    if !changed {
        return Ok(());
    }
    let r = publish_heal_proof_map(root, &merged);
    if r.is_ok() {
        heal_proof_refresh_cache(root);
    }
    r
}

/// Atomically publish the whole marker map (empty map = delete
/// the marker file), refreshing nothing else. Shared by
/// [`write_heal_proof`] and [`clear_heal_proof_partitions`].
fn publish_heal_proof_map(
    root: &Path,
    merged: &HashMap<(String, String), HealProofEntry>,
) -> Result<()> {
    if merged.is_empty() {
        let target = heal_proof_paths(root)[0].clone();
        match fs::remove_file(&target) {
            Ok(()) => {
                if let Some(dir) = target.parent() {
                    sync_dir(dir)?;
                }
                Ok(())
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(crate::error::io_path(e, &target)),
        }
    } else {
        publish_heal_proof_nonempty(root, merged)
    }
}

fn publish_heal_proof_nonempty(
    root: &Path,
    merged: &HashMap<(String, String), HealProofEntry>,
) -> Result<()> {
    use std::io::Write as _;
    let mut lines: Vec<String> = merged
        .iter()
        .map(|((t, d), (f, e, h))| format!("{t}\t{d}\t{f}\t{e}\t{h}\n"))
        .collect();
    lines.sort();
    let content: String = lines.concat();
    // Publish inside `wal/` (see `heal_proof_paths`): staging file
    // in the same directory so the rename is atomic. Create `wal/`
    // if a bare data root (e.g. a verify fixture) has none yet.
    let target = heal_proof_paths(root)[0].clone();
    let wal_dir = target
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| root.to_path_buf());
    fs::create_dir_all(&wal_dir).map_err(|e| crate::error::io_path(e, &wal_dir))?;
    static HEALPROOF_TMP_COUNTER: AtomicUsize = AtomicUsize::new(0);
    let tmp = wal_dir.join(format!(
        ".healproof-{}-{}.tmp",
        std::process::id(),
        HEALPROOF_TMP_COUNTER.fetch_add(1, Ordering::Relaxed)
    ));
    let write_tmp = || -> Result<()> {
        let mut f = File::create(&tmp).map_err(|e| crate::error::io_path(e, &tmp))?;
        f.write_all(content.as_bytes())
            .map_err(|e| crate::error::io_path(e, &tmp))?;
        f.sync_all().map_err(|e| crate::error::io_path(e, &tmp))?;
        Ok(())
    };
    if let Err(e) = write_tmp() {
        let _ = fs::remove_file(&tmp);
        return Err(e);
    }
    if let Err(e) = fs::rename(&tmp, &target) {
        let _ = fs::remove_file(&tmp);
        return Err(crate::error::io_path(e, &target));
    }
    sync_dir(&wal_dir)?;
    // Persist a just-created `wal/` directory entry as well.
    let _ = sync_dir(root);
    Ok(())
}

static HEAL_PROOF_CACHE: OnceLock<HealProofCache> = OnceLock::new();

fn heal_proof_cache() -> &'static HealProofCache {
    HEAL_PROOF_CACHE.get_or_init(|| Mutex::new(HashMap::new()))
}

fn heal_proof_refresh_cache(root: &Path) {
    let fresh = read_heal_proof(root);
    crate::lock(heal_proof_cache()).insert(root.to_path_buf(), fresh);
}

/// Cached marker entry for `(table, date)` under `root`, loading
/// the on-disk marker on first query for this root.
pub(crate) fn heal_proof_cached(root: &Path, table: &str, date: &str) -> Option<HealProofEntry> {
    let key = root.to_path_buf();
    let cache = heal_proof_cache();
    let mut guard = crate::lock(cache);
    let per_root = guard.entry(key).or_insert_with(|| read_heal_proof(root));
    per_root
        .get(&(table.to_string(), date.to_string()))
        .copied()
}

/// Parse a `.checksums-<pid>-<n>.tmp` staging name, returning the
/// writer pid. The legacy fixed `.checksums.tmp` returns `None`
/// here but is still staging (see [`is_checksums_staging_name`]).
fn checksums_staging_pid(name: &str) -> Option<u32> {
    let rest = name.strip_prefix(".checksums-")?.strip_suffix(".tmp")?;
    let (pid, n) = rest.split_once('-')?;
    if n.is_empty() || !n.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    pid.parse::<u32>().ok()
}

/// Whether `name` is a `.checksums` write-staging temp (per-writer
/// `.checksums-<pid>-<n>.tmp` or the legacy fixed `.checksums.tmp`).
/// Such files are never snapshot/backup data.
pub(crate) fn is_checksums_staging_name(name: &str) -> bool {
    name == ".checksums.tmp"
        || checksums_staging_pid(name).is_some()
        || is_manifest_staging_name(name)
        || is_truncate_cow_name(name)
}

/// Sweep orphan `.checksums` staging temps under `root` (recursive,
/// bounded depth). A temp is removed only when its writer pid is
/// dead (and not ours) or it is older than one hour; fresh temps of
/// live writers — including this process — always survive. Called
/// at disk-engine open, after the root lock is held and only when
/// not read-only, so no live writer in another process can be the
/// lock holder. Best-effort: every error is ignored.
pub(crate) fn sweep_orphan_checksums_temps(root: &Path) {
    fn walk(dir: &Path, depth: usize, out: &mut Vec<PathBuf>) {
        if depth > 6 {
            return;
        }
        let Ok(entries) = fs::read_dir(dir) else {
            return;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(ft) = entry.file_type() else { continue };
            if ft.is_dir() {
                walk(&path, depth + 1, out);
            } else if ft.is_file() {
                if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                    if is_checksums_staging_name(name) {
                        out.push(path);
                    }
                }
            }
        }
    }
    let mut candidates = Vec::new();
    walk(root, 0, &mut candidates);
    let ours = std::process::id();
    for path in candidates {
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or_default()
            .to_string();
        // Dead-pid fast path covers `.checksums` staging and, since
        // Step 1b (review note N5), manifest-record staging too
        // (`.manifest.tmp-<pid>-<n>`, `<table>.durable.tmp-<pid>-<n>`).
        let staging_pid = checksums_staging_pid(&name).or_else(|| manifest_staging_pid(&name));
        let dead_writer = match staging_pid {
            Some(pid) => pid != ours && !pid_alive(pid),
            None => false, // legacy fixed name: age rule only
        };
        let stale = fs::metadata(&path)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|t| t.elapsed().ok())
            .is_some_and(|age| age > std::time::Duration::from_secs(3600));
        if dead_writer || stale {
            let _ = fs::remove_file(&path);
        }
    }
}

/// Refresh the sidecar of every partition under `root`
/// (`<root>/<date>/<table>` with a readable `.schema`). Partitions
/// that vanish mid-walk are skipped; genuine IO errors propagate
/// (a checkpoint must not certify bytes it could not checksum).
/// On unix the apply checkpoint uses the scoped per-partition
/// form; this whole-tree form remains for non-unix fallback and
/// other callers.
#[allow(dead_code)]
pub(crate) fn write_all_partition_checksums(root: &Path) -> Result<usize> {
    let mut written = 0usize;
    let Ok(date_dirs) = fs::read_dir(root) else {
        return Ok(0);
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
            if !part_root.is_dir() {
                continue;
            }
            let schema_path = part_root.join(".schema");
            if !schema_path.is_file() {
                continue;
            }
            let Ok(schema) = crate::types::read_schema_file(&schema_path) else {
                continue;
            };
            let storage = resolve_storage_dir(&part_root);
            if !storage.is_dir() {
                continue;
            }
            write_partition_checksums(&storage, &schema)?;
            written += 1;
        }
    }
    Ok(written)
}

/// Best-effort form of [`write_all_partition_checksums`] for the
/// DETACHED periodic checkpoint: partitions that vanish mid-walk
/// or change under the CRC read (concurrent rollback/seal publish)
/// are skipped this round instead of failing the checkpoint — the
/// watermark simply does not advance past them this claim (the
/// caller certifies at most its sampled seq after a successful
/// tree sync; a skipped partition's recorded prefix still
/// verifies at recovery and its newer tail is WAL-reconciled).
/// Genuine walk failures (root unreadable) still return Ok(0):
/// the periodic checkpoint is a replay-tail bound, never a gate.
#[allow(dead_code)] // Step 1b: checkpoint paths certify manifests now; kept for tests/Stage-3 deletion
pub(crate) fn write_all_partition_checksums_best_effort(root: &Path) -> usize {
    let mut written = 0usize;
    let Ok(date_dirs) = fs::read_dir(root) else {
        return 0;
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
            if !part_root.is_dir() {
                continue;
            }
            let schema_path = part_root.join(".schema");
            if !schema_path.is_file() {
                continue;
            }
            let Ok(schema) = crate::types::read_schema_file(&schema_path) else {
                continue;
            };
            let storage = resolve_storage_dir(&part_root);
            if !storage.is_dir() {
                continue;
            }
            if write_partition_checksums(&storage, &schema).is_ok() {
                written += 1;
            }
        }
    }
    written
}

/// Conservative read-only WAL-vs-physical cross-check: flag a raw
/// partition whose physical row count is BEHIND a WAL Append's
/// `start_row` (the exact condition that makes startup replay fail
/// with `LogGap`). Rewrites that can legitimately reduce/reorder rows
/// (seal, vacuum, compress, close, ALTER, repair, in-place tx),
/// compressed/sealed generations, and names whose current generation
/// was not established by a CREATE in the retained WAL are skipped to
/// keep this free of false positives.
pub(super) fn wal_append_behind_issues(
    state: &ReplStateWatermark,
    records: &[crate::repl::LogRecord],
    partitions: &[WalPartitionMeta],
    heal_floors: &HashMap<(String, String), HealProofEntry>,
) -> HashMap<PathBuf, Vec<String>> {
    use crate::repl::RecordKind;
    let watermark = state.applied_seq.max(state.synced_seq);
    // Issue #363: the physical files on disk belong to ONE incarnation
    // per table name — the last applied CREATE TABLE not ended by a
    // DROP (or superseded by a rename). Append records carry no
    // incarnation id, so the chronological sweep below would judge a
    // dropped incarnation's appends (met BEFORE the DROP in log order)
    // against the recreated table's shorter files. Pre-compute each
    // name's on-disk generation start from the whole retained log and
    // only judge appends at/after it; appends of earlier incarnations
    // are stale by construction (restart replay skips them the same
    // way). A name whose final generation is unapplied (create past
    // the watermark) or dropped maps to `None`: nothing is judged,
    // which is conservative (never a false "ahead of rows" verdict).
    let mut final_gen_starts: HashMap<String, Option<u64>> = HashMap::new();
    for record in records {
        let seq = record.seq;
        let entries: &[RecordKind] = match &record.kind {
            RecordKind::Batch { entries } => entries.as_slice(),
            other => std::slice::from_ref(other),
        };
        for kind in entries {
            match kind {
                RecordKind::CreateTable { name, .. } => {
                    final_gen_starts.insert(
                        name.clone(),
                        if seq <= watermark { Some(seq) } else { None },
                    );
                }
                RecordKind::DropTable { name } => {
                    final_gen_starts.insert(name.clone(), None);
                }
                RecordKind::RenameTable {
                    old_name, new_name, ..
                } => {
                    final_gen_starts.insert(old_name.clone(), None);
                    final_gen_starts.insert(new_name.clone(), None);
                }
                _ => {}
            }
        }
    }
    let mut gen_create: HashMap<String, Option<u64>> = HashMap::new();
    let mut unsafe_tables: std::collections::HashSet<String> = Default::default();
    let mut unsafe_parts: std::collections::HashSet<(String, String)> = Default::default();
    let mut issues: HashMap<PathBuf, Vec<String>> = HashMap::new();
    for record in records {
        let seq = record.seq;
        let entries: &[RecordKind] = match &record.kind {
            RecordKind::Batch { entries } => entries.as_slice(),
            other => std::slice::from_ref(other),
        };
        for kind in entries {
            match kind {
                RecordKind::CreateTable { name, .. } => {
                    if seq <= watermark {
                        gen_create.insert(name.clone(), Some(seq));
                        unsafe_tables.remove(name);
                        unsafe_parts.retain(|(t, _)| t != name);
                    } else {
                        // Future (unapplied) generation switch: stop
                        // checking later appends for this name.
                        gen_create.insert(name.clone(), None);
                    }
                }
                RecordKind::DropTable { name } => {
                    gen_create.insert(name.clone(), None);
                }
                RecordKind::RenameTable {
                    old_name, new_name, ..
                } => {
                    gen_create.insert(old_name.clone(), None);
                    gen_create.insert(new_name.clone(), None);
                    unsafe_tables.insert(new_name.clone());
                }
                RecordKind::AlterTable { table, .. }
                | RecordKind::RepairPartitions { table, .. }
                | RecordKind::TxBegin { table, .. }
                | RecordKind::TxCommit { table, .. } => {
                    unsafe_tables.insert(table.clone());
                }
                RecordKind::SealPartition { table, date, .. }
                | RecordKind::VacuumPartition { table, date, .. }
                | RecordKind::CompressPartition { table, date, .. }
                | RecordKind::ClosePartition { table, date } => {
                    unsafe_parts.insert((table.clone(), date.to_string()));
                }
                RecordKind::Append {
                    table,
                    date,
                    start_row,
                    ..
                } => {
                    let Some(Some(create_seq)) = gen_create.get(table).copied() else {
                        continue;
                    };
                    if seq < create_seq {
                        continue;
                    }
                    // Only appends of the incarnation that owns the
                    // on-disk files are judged against them (#363):
                    // an append from before the final DROP+CREATE (or
                    // rename) boundary belongs to a dead incarnation.
                    match final_gen_starts.get(table).copied().flatten() {
                        Some(start) if seq >= start => {}
                        _ => continue,
                    }
                    let date_s = date.to_string();
                    if unsafe_tables.contains(table)
                        || unsafe_parts.contains(&(table.clone(), date_s.clone()))
                    {
                        continue;
                    }
                    let Some(meta) = partitions
                        .iter()
                        .find(|m| m.table == *table && m.date == date_s)
                    else {
                        continue;
                    };
                    // Heal provenance (F3, bounded round 3): the
                    // startup heal deliberately cut appends above
                    // its floor back to `proven_end`, so until SM
                    // re-apply re-lands them their `start_row`
                    // legitimately exceeds the physical rows. The
                    // exemption is bounded to EXACTLY that healed,
                    // not-yet-reapplied state — all four must hold:
                    //   * `seq > floor`: the heal actually cut it;
                    //   * `seq > applied_seq`: the SM has not yet
                    //     applied it (once applied, its rows must
                    //     have landed — a missing row is genuine
                    //     corruption, e.g. columns zeroed after
                    //     convergence);
                    //   * `start_row >= proven_end`: it belongs to
                    //     the cut suffix, not the proven prefix;
                    //   * `meta.rows == proven_end`: the partition
                    //     is untouched since the heal (any later
                    //     write, or a tamper that shrinks it, moves
                    //     the count and the full check resumes).
                    // Outside that window the marker is inert, so
                    // genuine corruption after a heal is reported
                    // exactly as on a never-healed partition.
                    if let Some((floor, proven_end, _horizon)) =
                        heal_floors.get(&(table.clone(), date_s.clone()))
                    {
                        if seq > *floor
                            && seq > state.applied_seq
                            && *start_row >= *proven_end
                            && meta.rows == *proven_end
                        {
                            continue;
                        }
                    }
                    if *start_row > meta.rows {
                        let msg = format!(
                            "WAL append seq {seq} to {table:?} {date} start_row={start_row} \
                             ahead of physical rows={} (state applied={} synced={})",
                            meta.rows, state.applied_seq, state.synced_seq
                        );
                        let entry = issues.entry(meta.part_root.clone()).or_default();
                        if !entry.contains(&msg) {
                            entry.push(msg);
                        }
                    }
                }
                _ => {}
            }
        }
    }
    // Heal-proven floor (round 3): a marked partition's physical
    // rows must never fall BELOW the marker's proven_end — after
    // the heal they equal it, catch-up advances both together,
    // and expiry clears the marker before any legitimate rewrite
    // (vacuum/seal) can shrink the partition. Fewer rows than
    // proven (one column truncated, columns zeroed) is therefore
    // corruption even when no append's start_row exceeds the
    // shrunken count (last append starts below the cut point).
    for meta in partitions {
        if let Some((floor, proven_end, _horizon)) =
            heal_floors.get(&(meta.table.clone(), meta.date.clone()))
        {
            if meta.rows < *proven_end {
                let msg = format!(
                    "partition {table:?} {date} physical rows={} behind heal-proven \
                     end={proven_end} (heal floor seq {floor})",
                    meta.rows,
                    table = meta.table,
                    date = meta.date,
                );
                issues.entry(meta.part_root.clone()).or_default().push(msg);
            }
        }
    }
    issues
}

/// Best-effort sidecar write into a generation directory about to
/// be published by a CURRENT flip: the generation's files are
/// complete + fsynced by the publisher at this point, so recording
/// their checksums now certifies the sealed bytes from birth.
/// Failures are swallowed: the flip is the commit point, and the
/// next checkpoint rewrites every sidecar anyway.
pub(crate) fn write_generation_checksums_best_effort(partition_root: &Path, generation: &str) {
    if !is_generation_name(generation) {
        return;
    }
    let storage = partition_root.join(generation);
    if !storage.is_dir() {
        return;
    }
    let Ok(schema) = crate::types::read_schema_file(&partition_root.join(".schema")) else {
        return;
    };
    let _ = write_partition_checksums(&storage, &schema);
}

/// Stamp a staging generation's `.checksums` for a publisher
/// that built the generation's bytes itself (ALTER, #308): files
/// whose bytes are unchanged hardlinks of the basis generation
/// (`reuse`: final name → basis name, only offered by the caller
/// when no delta appends landed) reuse the basis sidecar's
/// certified `(len, crc)` when the length still matches — the
/// bytes are the same inode, so the CRC carries over without a
/// re-read. Every other file is CRC'd from disk. Strict (errors
/// propagate): the caller stamps before its flip, so a failure
/// aborts the publish before any reader sees the generation.
/// The stamp file is fsynced before its rename, but the rename
/// itself is NOT dir-synced here (#402): the staging dir was
/// already dir-synced at build end and by the completion
/// marker, and a third tmp-dir sync per partition re-pays a
/// journal commit for one entry. The caller journals the
/// `.checksums` rename by syncing the generation directory
/// once after the staging rename (same inode), before the flip.
pub(crate) fn stamp_generation_checksums(
    storage: &Path,
    schema: &[ColumnDef],
    reuse: &HashMap<crate::types::FileStem, crate::types::FileStem>,
    basis_entries: &HashMap<crate::types::FileStem, (u64, u32)>,
) -> Result<()> {
    use std::io::Write as _;
    if !storage.is_dir() {
        return Ok(());
    }
    let mut content = String::from(CHECKSUMS_HEADER);
    content.push('\n');
    for name in column_sidecar_files(schema) {
        let path = storage.join(&name);
        let Ok(meta) = fs::metadata(&path) else {
            continue;
        };
        let crc = match reuse
            .get(&name)
            .and_then(|old| basis_entries.get(old))
            .filter(|(len, _)| *len == meta.len())
        {
            Some((_, crc)) => *crc,
            None => crc32c_full_and_prefix(&path, meta.len(), None)?.1,
        };
        content.push_str(&format!("{name} {} {crc:08x}\n", meta.len()));
    }
    let trailer = crc32c_fast(content.as_bytes());
    content.push_str(&format!("#end {trailer:08x}\n"));
    let tmp = checksums_staging_path(storage);
    {
        let mut f = File::create(&tmp).map_err(|e| crate::error::io_path(e, &tmp))?;
        f.write_all(content.as_bytes())
            .map_err(|e| crate::error::io_path(e, &tmp))?;
        f.sync_all().map_err(|e| crate::error::io_path(e, &tmp))?;
    }
    fs::rename(&tmp, storage.join(CHECKSUMS_FILE))
        .map_err(|e| crate::error::io_path(e, &storage.join(CHECKSUMS_FILE)))?;
    Ok(())
}

/// True iff `storage`'s existing `.checksums` (valid trailer)
/// already certifies, BY NAME, exactly the column files
/// `schema` requires present on disk. Name coverage is the
/// #308 invariant: the pre-flip stamp (or a flip-time writer
/// whose schema names match the final ones) has certified the
/// final file list; length/CRC freshness beyond that is the
/// checkpoint's job (prefix-verified there, #388) exactly as
/// on a main-built generation — and skipping the rewrite also
/// avoids blessing bytes changed since (corruption or plain
/// appends) with a fresh trusted CRC. Any doubt — missing or
/// corrupt sidecar, duplicate entry, missing/extra name — is
/// false, so callers fall back to the full trusted rewrite
/// (batch-56 round 2: ALTER replay used that rewrite
/// unconditionally, paying a full CRC re-read + temp write +
/// file fsync + rename + dir fsync per partition on every
/// replayed publish even when the stamp had already landed;
/// under load those fsyncs measured 0.5-2.0 s each and pushed
/// branch boots past the crashtest 30 s boot-refusal timeout).
pub(crate) fn partition_checksums_cover_final_columns(
    storage: &Path,
    schema: &[ColumnDef],
) -> bool {
    if !storage.is_dir() {
        return false;
    }
    let Ok(bytes) = fs::read(storage.join(CHECKSUMS_FILE)) else {
        return false;
    };
    let Ok(entries) = parse_checksums(&bytes) else {
        return false;
    };
    let mut recorded: std::collections::HashSet<crate::types::FileStem> =
        std::collections::HashSet::with_capacity(entries.len());
    for (name, _, _) in entries {
        if !recorded.insert(name) {
            return false;
        }
    }
    let mut present = 0usize;
    for name in column_sidecar_files(schema) {
        if storage.join(&name).is_file() {
            present += 1;
            if !recorded.contains(&name) {
                return false;
            }
        }
    }
    present == recorded.len()
}

#[cfg(test)]
mod stamp_reuse_tests_574 {
    use super::*;
    use crate::types::{ColumnDef, ColumnType};
    use std::collections::HashMap;

    /// #574 mechanism: a linked file's stamped CRC must come from the
    /// basis sidecar entry named by the reuse map (same inode bytes),
    /// keyed by encoded file name — the map construction in
    /// schema_alter/build.rs is typed to match after the FileStem
    /// conversion.
    #[test]
    fn stamp_reuses_basis_crc_for_linked_encoded_file() {
        let dir = tempfile::tempdir().unwrap();
        let storage = dir.path().join("gen-000001");
        std::fs::create_dir_all(&storage).unwrap();
        let schema = vec![ColumnDef::new("col.tid", ColumnType::Long).unwrap()];
        std::fs::write(storage.join("col%2Etid"), vec![7u8; 8]).unwrap();
        let mut reuse: HashMap<crate::types::FileStem, crate::types::FileStem> = HashMap::new();
        reuse.insert(
            crate::types::column_file_name("col.tid"),
            crate::types::column_file_name("col.tid"),
        );
        let mut basis: HashMap<crate::types::FileStem, (u64, u32)> = HashMap::new();
        basis.insert(crate::types::column_file_name("col.tid"), (8, 0x1111_1111));
        stamp_generation_checksums(&storage, &schema, &reuse, &basis).unwrap();
        let text = std::fs::read_to_string(storage.join(CHECKSUMS_FILE)).unwrap();
        assert!(
            text.contains("col%2Etid 8 11111111"),
            "linked file must reuse the basis CRC, sidecar was: {text}"
        );
    }
}
