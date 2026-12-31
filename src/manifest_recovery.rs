//! Step 1c boot cut + piece-skip support (#397, plan §5.2 steps 1–4).
//!
//! The checkpoint writer (Step 1b, [`crate::manifest_writer`]) certifies
//! each partition's durable state in its `.manifest`: generation, schema
//! pin, per-column lengths/CRCs, overlay pointers, and the partition
//! `lsn`. Before Step 1c nothing read those records at boot: torn-tail
//! recovery equalized column files to the minimum column length and the
//! visible watermark seeded from whatever physical lengths survived —
//! including rows from records the boot replay had not reached yet
//! (power-loss frontier surplus, #424 seeds 3007/3016/3017), which then
//! refused at the TxCommit allocated-start guard.
//!
//! This module is the read side:
//!
//! * [`prepare_boot_cut`] classifies a partition's manifest against the
//!   live generation/schema. **Strict** (manifest generation is the
//!   resolved storage generation and its `schema_crc` matches the
//!   partition `.schema`): recovery cuts column files to the recorded
//!   lengths after verifying every recorded prefix CRC, and restores
//!   overlay pointers / `.closed` / `CURRENT` / a lost `.attrs` from
//!   the manifest (§5.2 step 3). A short file or prefix-CRC mismatch is
//!   a loud refusal — bytes a manifest certified were synced before
//!   its rename, so their loss is genuine corruption, not a torn tail.
//! * **Stale schema, same generation** (`.schema` rewritten after
//!   certification but no publish flipped the generation — the
//!   transitional Stage-1 state until Step 2b makes the manifest
//!   rename the publish commit point): only the certified *row
//!   count* is applied, and only when the live files physically hold
//!   at least that many rows. The physical prefix is still the
//!   certified prefix in an unchanged generation (appends only grow
//!   it), so a row-count cut is sound. Overlays/markers belong to the
//!   successor state and are left alone (overshot uncertified
//!   pointers are dropped — see [`drop_overshot_pointers`]).
//! * **Stale generation** (a publish flipped `CURRENT` after
//!   certification): no boot cut at all. A successor generation is a
//!   rewrite — seal/vacuum/ALTER republishes can reorder rows — so
//!   its physical prefix is NOT the certified prefix even when it
//!   holds ≥ certified rows (seed 3017: cutting the post-vacuum
//!   generation to the pre-ALTER manifest's 9 rows kept later ops'
//!   rows inside the "prefix" and replay then re-landed them,
//!   duplicating rids). Legacy recovery plus the TxCommit surplus
//!   path (verify `[start,end)` against the segment, else truncate
//!   to `start` and merge) owns this case. The manifest `lsn`
//!   remains valid for piece-skip either way: the successor
//!   generation reflects every record ≤ lsn.
//! * No manifest: legacy torn-tail recovery, unchanged (Step 1c keeps
//!   the existing guards alongside; the manifest is an additional,
//!   stronger record, never a prerequisite for opening a directory).
//!
//! Piece-skip (§5.2 step 5, alongside the existing guards): replay
//! consults [`cached_manifest_lsn`] per partition; a piece whose record
//! `seq <= lsn` was already reflected when the manifest was certified
//! and is skipped whole — no shape conversion, no population-count
//! discard. The cache is process-local and keyed by partition path;
//! manifest `lsn` only ever advances for a given path within one WAL
//! epoch, and a stale-low entry merely falls back to the guards, so a
//! missed invalidation can at worst lose the shortcut, never skip a
//! piece that still needs landing. [`clear_manifest_lsn_cache`] runs
//! at the start of every `replay_wal` (manifests are static during
//! replay: rule 6 forbids certification then).

use std::cell::RefCell;
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};

use crate::error::{Error, Result};
use crate::manifest::{ManifestColumnKind, ManifestState, PartitionManifest};
use crate::partition::{
    crc32c_fast, deleted_bitmap_file_name, sync_dir, DeletedPointer, DeletedState, UpdatedPointer,
    UpdatedState, DELETED_POINTER_FILE, UPDATED_POINTER_FILE,
};
use crate::repl::log::crc32c;
use crate::types::{parse_schema_file_text, var_blob_file_name, ColumnDef};

/// Classification of one partition's `.manifest` for the boot cut.
#[derive(Debug, Clone)]
pub(crate) struct BootCut {
    /// The loaded manifest.
    pub manifest: PartitionManifest,
    /// True when the manifest names the resolved storage generation
    /// and the current `.schema` bytes match its pin: recorded
    /// lengths/CRCs are authoritative for the live files.
    pub strict: bool,
    /// Certified physical row count (`manifest.rows`).
    pub target_rows: usize,
}

fn refuse(what: String) -> Error {
    Error::CorruptColumnFile(format!("boot cut (#397 Step 1c): {what}"))
}

/// Effective boot-cut gate floor (#397 Step 1c) from the persisted
/// `.repl_state` watermarks and the WAL tip.
///
/// Cutting rows of records in `(lsn, applied]` is unsound:
/// `replay_wal` resumes at `applied + 1` (Raft redelivery likewise
/// starts above the applied watermark), so already-applied records
/// are never re-delivered. And when the WAL tip lags the persisted
/// `applied` (a node that applied records directly without writing
/// them to its WAL, or a torn-away WAL tail), rows beyond the
/// manifest may belong to applied-but-unlogged records — cutting
/// loses acked rows silently (replay_idempotence seed 2: strict
/// manifest lsn=22, persisted applied=22, wal tip=0, cut removed an
/// applied seq-23 insert no replay could re-land). So: cut only
/// when the manifest covers every persisted-applied record
/// (`lsn >= applied`) AND the WAL covers the persisted watermark
/// (`wal_last >= applied`); otherwise the floor is raised past any
/// manifest (`u64::MAX`) and legacy recovery + the surplus paths
/// own the partition. In the allowed case, surplus rows beyond
/// `lsn` can only come from records `> applied` — the torn
/// power-loss frontier — which replay lands exactly once.
pub(crate) fn cut_floor(synced_seq: u64, applied_seq: u64, wal_covers_applied: bool) -> u64 {
    if wal_covers_applied {
        synced_seq.max(applied_seq)
    } else {
        u64::MAX
    }
}

/// Bounded check: does the WAL under `<root>/wal` provably cover
/// the persisted `applied` watermark (a valid frame with
/// `seq >= applied` exists)? This replaces the original
/// `wal_last_seq` full-segment read+CRC (review #448: +33% boot
/// latency — every replicated boot paid one extra 64 MiB read and
/// CRC pass before the WAL's own open scan).
///
/// Soundness is positive-evidence only, hardened by #450 (the
/// review-bootcut-397-1c-r2 differential matrix found 4 shapes
/// where the bounded predicate claimed coverage past the real
/// `Wal::open` tip):
///
/// * Segment contiguity is verified, never inferred from
///   filenames: every segment before the last is header-walked
///   and must end exactly where the next begins (C07 gap shape),
///   and the last segment is walked contiguously from its first
///   frame at offset 0.
/// * A frame counts only when its CRC matches AND its
///   kind/payload pass `decode_payload`, exactly as
///   `scan_segment` requires (C10 invalid-kind shape).
/// * The tail search (Phase B, budget fallthrough) accepts a
///   candidate only when it chains contiguously back to the
///   segment's first frame (C11/C13 stale-chain shapes).
/// * In the last segment every frame before the candidate is
///   body-verified too (S14/S15 residual): `scan_segment` stops at
///   the first CRC/decode-bad frame, so seeking over earlier bodies
///   made the header walk claim coverage past the real tip. A
///   seq-0 frame likewise never counts (`scan_segment` stops there).
///
/// Every inconclusive path returns `false` (no cut; legacy
/// recovery owns the partition), so the safety gate is exactly
/// as strong as before — only the *cost* of proving coverage is
/// bounded:
///
/// * Phase A (forward header walk): reads 33-byte frame headers
///   (len + seq + kind) and, in the last segment, CRC+kind-verifies
///   every frame body up to and including the first frame reaching
///   `applied` — `scan_segment` stops at the first bad frame, so a
///   CRC-corrupt/bad-kind/decode-failing frame *before* the
///   candidate breaks coverage exactly as one at the candidate does
///   (S14/S15 residual). There is no per-frame size cap (F1): a
///   production-legal Append frame may exceed any fixed cap, and
///   bodies are buffered in a reused buffer bounded by the segment
///   file length. A torn/implausible/gap header before `applied` stops
///   the walk. The walk is budget-capped
///   in frames across all segments, so a segment of many tiny
///   frames falls through instead of paying per-frame syscalls
///   without bound — coverage proofs needing more degrade to
///   no-cut (main's legacy behavior), never to an unsafe cut.
///   Frames are v3 (#405): a frame without the v3 flag is never
///   trusted — `false` here means no boot cut, and the real WAL
///   open then hard-errors on the pre-v3 frame. Earlier (sealed)
///   segments are body-verified frame by frame (zero tail =
///   clean end, exactly `scan_segment`'s sealed semantics), so a
///   torn/bad-kind/CRC-corrupt sealed segment cannot prove
///   coverage through its header tip (review-heal-397-2a F1).
/// * Phase B (bounded tail search): probes backward from the
///   physical EOF in fixed chunks for the topmost non-zero chunk
///   (segments are presized with a zero tail past the logical
///   end), then scans a bounded window around it backward for a
///   CRC+kind-valid frame with `seq >= applied` chained back to
///   the segment start as above.
///
/// Production boot paths that already opened the WAL pass its tip
/// (`Database` boot WAL, Raft heal's open `Wal`) instead of paying
/// this standalone verification scan a second time (F2); this
/// predicate is the fallback for callers without an open WAL and
/// for the differential probes, and stays exact there.
pub(crate) fn wal_covers_applied(root: &Path, applied_seq: u64) -> bool {
    if applied_seq == 0 {
        return true;
    }
    const WALK_FRAME_BUDGET: usize = 8192;
    const PROBE_CHUNK: u64 = 1024 * 1024;
    const PROBE_BUDGET: u64 = 16 * PROBE_CHUNK;
    const TAIL_SLACK: u64 = 2 * 1024 * 1024;

    // #450: a frame counts as proof only when its CRC matches AND
    // its kind/payload decode exactly as `scan_segment` requires
    // (a CRC-valid frame with an invalid kind byte stops the real
    // WAL tip — C10 shape).
    fn frame_body_valid(stored_crc: u32, body: &[u8]) -> bool {
        // v3 body: term(8) + leader(8) + seq(8) + kind(1) + payload;
        // the kind byte also carries the v2/v3 flag bits — a frame
        // without the v3 flag is pre-v3 and never trusted (#405).
        body.len() >= 25
            && body[24] & crate::repl::log::FRAME_VERSION_V3_FLAG != 0
            && crc32c(body) == stored_crc
            && crate::repl::record::decode_payload(body[24], &body[25..]).is_ok()
    }
    enum Walk {
        /// Walked to a torn/EOF end; value is the last seq seen.
        Tip(u64),
        /// Zero-length segment file.
        Empty,
        /// Frame budget exhausted before the walk finished.
        Budget,
        /// Seq gap / unreadable segment: the real WAL open refuses
        /// or stops before `applied` on this shape.
        Bad,
        /// Walk reached `stop_at`; the candidate frame validated.
        CandidateOk,
        /// Walk reached `stop_at`; the candidate frame did not
        /// validate (real tip stops below it).
        CandidateBad,
    }
    // Sequential walk of one segment from offset 0 over 33-byte v3
    // headers (len + crc + term + leader + seq + kind). Every body
    // visited is CRC+kind verified: in sealed mode all frames, in
    // `stop_at` mode (last segment only) every frame up to and
    // including the first reaching `stop_at`, whose walk then ends.
    // No per-frame size cap (F1): legal Append frames exceed any
    // fixed cap; the reused body buffer is bounded by `file_len`.
    // Verifying only the candidate let a
    // bad body earlier in the active segment pass while
    // `scan_segment` stopped there (S14/S15). In sealed mode (earlier
    // segments) EVERY frame body is CRC+kind verified and the walk
    // must end at a clean EOF or an all-zero presized tail —
    // exactly `scan_segment`'s sealed-segment semantics — so a
    // torn/bad-kind/CRC-corrupt sealed segment yields `Bad`, never
    // a header tip (review-heal-397-2a F1). A frame without the v3
    // flag is `Bad` in both modes: pre-v3 is never trusted (#405).
    fn walk_headers(
        path: &Path,
        first_seq: u64,
        stop_at: Option<u64>,
        sealed: bool,
        budget: &mut usize,
    ) -> Walk {
        use std::io::{Read, Seek, SeekFrom};
        let Ok(mut file) = std::fs::File::open(path) else {
            return Walk::Bad;
        };
        let Ok(file_len) = file.metadata().map(|m| m.len()) else {
            return Walk::Bad;
        };
        if file_len == 0 {
            return Walk::Empty;
        }
        // Sealed-mode clean end at `off`: everything from there to
        // EOF is the presized zero tail (scan_segment's zero_tail).
        fn zero_tail_from(file: &mut std::fs::File, from: u64, file_len: u64) -> bool {
            use std::io::{Read, Seek, SeekFrom};
            if file.seek(SeekFrom::Start(from)).is_err() {
                return false;
            }
            let mut left = file_len - from;
            let mut buf = [0u8; 65536];
            while left > 0 {
                let want = left.min(buf.len() as u64) as usize;
                if file.read_exact(&mut buf[..want]).is_err() {
                    return false;
                }
                if buf[..want].iter().any(|&b| b != 0) {
                    return false;
                }
                left -= want as u64;
            }
            true
        }
        let torn_end = |file: &mut std::fs::File, off: u64, tip: Option<u64>| -> Walk {
            if sealed && zero_tail_from(file, off, file_len) {
                return match tip {
                    Some(t) => Walk::Tip(t),
                    None => Walk::Empty,
                };
            }
            match tip {
                Some(t) if !sealed => Walk::Tip(t),
                _ => Walk::Bad,
            }
        };
        let mut off: u64 = 0;
        let mut expected: u64 = first_seq;
        let mut tip: Option<u64> = None;
        let mut body_buf: Vec<u8> = Vec::new();
        loop {
            if *budget == 0 {
                return Walk::Budget;
            }
            *budget -= 1;
            if off == file_len {
                return match tip {
                    Some(t) => Walk::Tip(t),
                    None => Walk::Empty,
                };
            }
            let mut header = [0u8; 33];
            if file.seek(SeekFrom::Start(off)).is_err() || file.read_exact(&mut header).is_err() {
                return torn_end(&mut file, off, tip);
            }
            let len = u32::from_le_bytes(header[0..4].try_into().unwrap_or([0; 4])) as usize;
            if !(29..=512 * 1024 * 1024).contains(&len) || off + 4 + len as u64 > file_len {
                return torn_end(&mut file, off, tip);
            }
            if header[32] & crate::repl::log::FRAME_VERSION_V3_FLAG == 0 {
                return Walk::Bad;
            }
            let seq = u64::from_le_bytes(header[24..32].try_into().unwrap_or([0; 8]));
            if seq == 0 {
                // `scan_segment` stops at a seq-0 frame (torn_at)
                // before indexing it, so it can never be part of a
                // chain reaching `applied` — even in a segment
                // named for seq 0, where `seq == expected` holds.
                return Walk::Bad;
            }
            if seq != expected {
                return Walk::Bad;
            }
            let is_candidate = stop_at.is_some_and(|want| seq >= want);
            // Verify every visited body, not only the candidate:
            // in `stop_at` mode the walk ends at the candidate, so
            // `stop_at.is_some()` covers exactly the frames up to
            // it. A bad frame before the candidate is `Bad` (the
            // real tip stops there — S14/S15), never a header tip.
            if sealed || stop_at.is_some() {
                // No per-frame size rejection (F1): a production-
                // legal Append frame can exceed any fixed cap, and
                // refusing it would deny real coverage. The body
                // buffer is reused across frames and bounded by
                // the segment file itself (`off + 4 + len` checked
                // against `file_len` above), the same bound
                // `Wal::open`'s whole-segment read already takes.
                body_buf.resize(len - 4, 0);
                body_buf[..25].copy_from_slice(&header[8..33]);
                if file.read_exact(&mut body_buf[25..]).is_err() {
                    return Walk::Bad;
                }
                let crc_stored = u32::from_le_bytes(header[4..8].try_into().unwrap_or([0; 4]));
                let valid = frame_body_valid(crc_stored, &body_buf);
                if is_candidate && !sealed {
                    return if valid {
                        Walk::CandidateOk
                    } else {
                        Walk::CandidateBad
                    };
                }
                if !valid {
                    return Walk::Bad;
                }
            }
            tip = Some(seq);
            expected += 1;
            off += 4 + len as u64;
        }
    }
    fn seg_first(path: &Path) -> u64 {
        path.file_name()
            .and_then(|n| n.to_str())
            .map(|n| n[..20].parse().unwrap_or(0))
            .unwrap_or(0)
    }

    let wal_dir = root.join("wal");
    let Ok(rd) = std::fs::read_dir(&wal_dir) else {
        return false;
    };
    let mut segments: Vec<PathBuf> = rd
        .flatten()
        .map(|e| e.path())
        .filter(|p| {
            p.extension().is_some_and(|x| x == "seg")
                && p.file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.len() == 24 && n[..20].bytes().all(|b| b.is_ascii_digit()))
        })
        .collect();
    segments.sort();
    let Some(last_seg) = segments.last() else {
        return false;
    };
    let last_first = seg_first(last_seg);
    let mut budget = WALK_FRAME_BUDGET;

    // #450 C07: the last segment's filename bound is never trusted
    // on its own. Every earlier segment is header-walked first and
    // must end exactly where the next segment begins
    // (`tip + 1 == next_first`), the same contiguity `Wal::open`
    // enforces; a gap, an empty-segment discontinuity, or budget
    // exhaustion degrades to "not covered" (legacy recovery owns
    // the partition — never an unsound cut).
    let mut prev_tip: Option<u64> = None;
    for seg in &segments[..segments.len() - 1] {
        let first = seg_first(seg);
        match walk_headers(seg, first, None, true, &mut budget) {
            Walk::Empty => {
                if let Some(t) = prev_tip {
                    if t + 1 != first {
                        return false;
                    }
                }
                prev_tip = Some(first.saturating_sub(1));
            }
            Walk::Tip(t) => {
                if let Some(p) = prev_tip {
                    if p + 1 != first {
                        return false;
                    }
                }
                prev_tip = Some(t);
            }
            Walk::Budget | Walk::Bad | Walk::CandidateOk | Walk::CandidateBad => {
                return false;
            }
        }
    }
    if let Some(t) = prev_tip {
        if t + 1 != last_first {
            return false;
        }
    }

    // Phase A: forward header walk of the last segment. Budget
    // exhaustion (many tiny frames, or a >cap candidate frame)
    // falls through to the bounded tail search (the only arm
    // that reaches past this match).
    match walk_headers(last_seg, last_first, Some(applied_seq), false, &mut budget) {
        Walk::CandidateOk => return true,
        Walk::CandidateBad | Walk::Bad => return false,
        // Empty active segment: the tip is the verified previous
        // segment's tip (C08 shape); a lone empty segment proves
        // nothing at or past its first seq.
        Walk::Empty => return prev_tip.is_some_and(|t| t >= applied_seq),
        Walk::Tip(_) => return false,
        Walk::Budget => {}
    }

    // ---- Phase B: bounded tail search around the logical end.
    // #450 C11/C13: a candidate frame counts only when it chains
    // contiguously (each predecessor valid and ending exactly at
    // its successor's start, seq decreasing by 1) all the way back
    // to this segment's first frame — a stale linked pair past a
    // torn/invalid-kind barrier does not count.
    let Ok(mut file) = std::fs::File::open(last_seg) else {
        return false;
    };
    let Ok(file_len) = file.metadata().map(|m| m.len()) else {
        return false;
    };
    // v3 wire minimum: len+crc+term+leader+seq+kind = 33 bytes.
    if file_len < 33 {
        return false;
    }
    let max_seq = last_first.saturating_add(file_len / 33 + 1);
    use std::io::{Read, Seek, SeekFrom};
    // Probe backward for the topmost non-zero chunk.
    let mut probe_end = file_len;
    let mut top_chunk: Option<(u64, u64)> = None;
    let mut probed: u64 = 0;
    let mut buf = vec![0u8; PROBE_CHUNK as usize];
    while probe_end > 0 && probed <= PROBE_BUDGET {
        let start = probe_end.saturating_sub(PROBE_CHUNK);
        let want = (probe_end - start) as usize;
        if file.seek(SeekFrom::Start(start)).is_err() || file.read_exact(&mut buf[..want]).is_err()
        {
            return false;
        }
        probed += want as u64;
        if buf[..want].iter().any(|&b| b != 0) {
            top_chunk = Some((start, probe_end));
            break;
        }
        probe_end = start;
    }
    let Some((chunk_start, chunk_end)) = top_chunk else {
        return false;
    };
    let window_start = chunk_start.saturating_sub(TAIL_SLACK);
    let window_end = (chunk_end + TAIL_SLACK).min(file_len);
    let window_len = (window_end - window_start) as usize;
    if window_len < 33 {
        return false;
    }
    let mut window = vec![0u8; window_len];
    if file.seek(SeekFrom::Start(window_start)).is_err() || file.read_exact(&mut window).is_err() {
        return false;
    }
    // CRC+kind-valid frame at `off` in the window: (seq, end offset).
    // Cheap filters first (len, seq range), CRC last.
    let valid_frame = |off: usize| -> Option<(u64, usize)> {
        if window.len() - off < 33 {
            return None;
        }
        let len = u32::from_le_bytes(window[off..off + 4].try_into().ok()?) as usize;
        if !(29..=512 * 1024 * 1024).contains(&len) {
            return None;
        }
        let end = off + 4 + len;
        if end > window.len() {
            return None;
        }
        // v3 flag first: a CRC-valid pre-v3 frame forged to carry
        // a plausible seq at the v3 offset must not count as
        // coverage (its CRC is checked only after this gate).
        if window[off + 32] & crate::repl::log::FRAME_VERSION_V3_FLAG == 0 {
            return None;
        }
        let seq = u64::from_le_bytes(window[off + 24..off + 32].try_into().ok()?);
        if seq == 0 || !(last_first..=max_seq).contains(&seq) {
            // Seq 0 stops `scan_segment` before indexing; it can
            // never chain coverage (segment named for seq 0 shape).
            return None;
        }
        let crc_stored = u32::from_le_bytes(window[off + 4..off + 8].try_into().ok()?);
        if !frame_body_valid(crc_stored, &window[off + 8..off + 4 + len]) {
            return None;
        }
        Some((seq, end))
    };
    let mut off = window.len() - 33;
    loop {
        if let Some((seq, _)) = valid_frame(off) {
            if seq >= applied_seq {
                // Contiguous chain back to the segment's first
                // frame at file offset 0 (window offset 0 only
                // counts when the window starts at the file start).
                let mut cur_off = off;
                let mut cur_seq = seq;
                let mut chained = false;
                loop {
                    if cur_off == 0 {
                        chained = window_start == 0 && cur_seq == last_first;
                        break;
                    }
                    let mut found: Option<(usize, u64)> = None;
                    let mut p = cur_off - 1;
                    loop {
                        if let Some((pseq, pend)) = valid_frame(p) {
                            if pend == cur_off && pseq + 1 == cur_seq {
                                found = Some((p, pseq));
                                break;
                            }
                        }
                        if p == 0 {
                            break;
                        }
                        p -= 1;
                    }
                    match found {
                        Some((po, ps)) => {
                            cur_off = po;
                            cur_seq = ps;
                        }
                        None => break,
                    }
                }
                if chained {
                    return true;
                }
            }
        }
        if off == 0 {
            break;
        }
        off -= 1;
    }
    false
}

/// Identity of one `[bootcut]` informational condition (#590): the
/// values the log line itself prints. A new publish (new live
/// generation), a recertified manifest (new `lsn`/generation), or a
/// moved replay floor yields a new key and is logged again; the
/// identical condition is not.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct BootcutLogKey {
    /// Which `[bootcut]` line: 1 = lags replay floor, 2 = superseded
    /// generation, 3 = stale schema, 4 = compressed stale generation.
    kind: u8,
    path: PathBuf,
    lsn: u64,
    schema_version: u64,
    generation: Option<String>,
    storage: PathBuf,
    floor: u64,
}

/// Hard cap on remembered partition paths for the `[bootcut]`
/// log-once state (round-2 review of #590: the first cut kept one
/// entry per distinct condition forever — one per seal, unbounded
/// in a long-lived server). At most the last logged condition per
/// partition path is kept, and at most this many paths; beyond it
/// the oldest path is evicted (FIFO by first sighting) and its
/// condition, if seen again, logs once more. Memory is therefore
/// O(cap), never O(#partitions × #seals).
const BOOTCUT_LOG_CAP: usize = 1024;

#[derive(Default)]
struct BootcutLogState {
    /// Partition path -> last logged condition for that path.
    last_by_path: HashMap<PathBuf, BootcutLogKey>,
    /// First-sighting order of the paths in `last_by_path`
    /// (eviction queue; mirrors the map's keys).
    order: VecDeque<PathBuf>,
}

impl BootcutLogState {
    /// Record `key`; true when it is not the last condition logged
    /// for its partition path (i.e. the line should emit).
    fn note(&mut self, key: BootcutLogKey) -> bool {
        match self.last_by_path.get(&key.path) {
            Some(prev) if *prev == key => false,
            Some(_) => {
                // New condition for a remembered path: log it and
                // make it the path's last condition. No growth.
                self.last_by_path.insert(key.path.clone(), key);
                true
            }
            None => {
                if self.last_by_path.len() >= BOOTCUT_LOG_CAP {
                    while let Some(old) = self.order.pop_front() {
                        if self.last_by_path.remove(&old).is_some() {
                            break;
                        }
                    }
                }
                self.order.push_back(key.path.clone());
                self.last_by_path.insert(key.path.clone(), key);
                true
            }
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.last_by_path.len()
    }
}

static BOOTCUT_LOGGED: OnceLock<Mutex<BootcutLogState>> = OnceLock::new();

fn bootcut_logged() -> &'static Mutex<BootcutLogState> {
    BOOTCUT_LOGGED.get_or_init(|| Mutex::new(BootcutLogState::default()))
}

/// Emit a `[bootcut]` informational line at most once per distinct
/// condition in this process (#590). Returns whether it emitted.
///
/// `prepare_boot_cut` runs on the live access paths (writer-open
/// recovery, the partition-open strict-manifest check), not only at
/// boot, and a superseded-generation manifest is a
/// permanent-by-design transitional state in Stage 1: the publish
/// that flipped the generation owns recertification (Step 2b, not
/// yet built), the checkpoint deliberately skips partitions whose
/// generation changed (#413), and the stale manifest's `lsn` remains
/// valid for piece-skip either way. Nothing settles it, so an
/// unconditional log line repeated on every statement touching the
/// partition (~87k identical lines per server in the #316 soak).
/// Deduping the *log* changes no classification: every caller still
/// gets the same `Ok(None)`/cut/error verdict on every access, so
/// genuine damage (the `Err` refusals) is reported exactly as
/// before, and a genuinely new condition logs anew. Round 2 bound
/// (review NO-GO on the unbounded first cut): only the last
/// condition per partition path is retained, under a hard cap of
/// [`BOOTCUT_LOG_CAP`] paths — repeated seals of one partition
/// replace its entry instead of adding one, and the oldest path is
/// evicted beyond the cap.
fn log_bootcut_once(key: BootcutLogKey, args: std::fmt::Arguments<'_>) -> bool {
    let first = crate::lock(bootcut_logged()).note(key);
    if first {
        crate::logging::emit(args);
    }
    first
}

/// Load `.manifest` at `path` and classify it against the resolved
/// `storage` generation and the partition's `schema` (§5.2 steps 1–2).
/// `Ok(None)` = no manifest; legacy recovery applies unchanged.
/// A manifest that exists but does not parse is a loud refusal (the
/// atomic rename means a torn manifest is corruption, not a crash
/// artifact), as are identity mismatches.
pub(crate) fn prepare_boot_cut(
    path: &Path,
    storage: &Path,
    schema: &[ColumnDef],
    replay_floor: u64,
) -> Result<Option<BootCut>> {
    let Some(manifest) = PartitionManifest::read_from(path)? else {
        return Ok(None);
    };
    // Transitional Step-1c gate: while the persisted `synced_seq`
    // floor still drives replay skipping (Step 2a replaces it with
    // derived positions), cutting to a manifest whose lsn lags the
    // floor would destroy rows in (lsn, floor] that replay will not
    // re-land. Only cut when the manifest covers the floor: every
    // record ≤ lsn is piece-skipped or floor-skipped, everything
    // above replays. Legacy recovery + guards own the lagging case.
    if manifest.lsn < replay_floor {
        log_bootcut_once(
            BootcutLogKey {
                kind: 1,
                path: path.to_path_buf(),
                lsn: manifest.lsn,
                schema_version: 0,
                generation: None,
                storage: PathBuf::new(),
                floor: replay_floor,
            },
            format_args!(
                "[bootcut] {}: manifest lsn {} lags replay floor {}; leaving legacy recovery",
                path.display(),
                manifest.lsn,
                replay_floor
            ),
        );
        return Ok(None);
    }
    if manifest.state == ManifestState::Removed {
        // Step 2c owns removal records; a removed partition is empty
        // by definition and the legacy path (plus the table-level
        // floor fence) handles its leftovers. Never cut to 0 here.
        return Ok(None);
    }
    manifest.verify_partition_path(path)?;
    // Identity: the manifest's table incarnation must be the one the
    // partition's `.schema` names (#415 N3 carry-over). A zero on
    // either side (legacy accumulators) cannot be compared.
    let schema_bytes = std::fs::read(path.join(".schema"))?;
    let schema_text = std::str::from_utf8(&schema_bytes)
        .map_err(|_| refuse(format!("{}: .schema is not UTF-8", path.display())))?;
    let parsed = parse_schema_file_text(schema_text)?;
    if manifest.table_id != 0
        && parsed
            .table_id
            .is_some_and(|id| id != 0 && id != manifest.table_id)
    {
        return Err(refuse(format!(
            "manifest table_id {} != .schema table_id {:?} at {} (stale incarnation record)",
            manifest.table_id,
            parsed.table_id,
            path.display()
        )));
    }
    // Generation identity: the resolved storage dir must be the
    // manifest's named generation (legacy gen 0 = the root itself).
    let generation_matches = match &manifest.generation {
        Some(gen) => storage
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n == gen),
        None => storage == path,
    };
    let schema_matches = crc32c(&schema_bytes) == manifest.schema_crc;
    let strict = generation_matches && schema_matches && manifest.layout.codec_crc == 0;
    if strict {
        verify_manifest_columns(&manifest, schema, path)?;
    } else if !generation_matches {
        // Stale-generation manifest (seed 3017 mechanism, module
        // docs): the live generation is a rewrite whose physical
        // prefix need not be the certified prefix, so a row-count
        // cut can keep later records' rows and replay duplicates
        // them. Legacy recovery + the TxCommit surplus path own
        // this partition; piece-skip still uses the manifest lsn.
        log_bootcut_once(
            BootcutLogKey {
                kind: 2,
                path: path.to_path_buf(),
                lsn: manifest.lsn,
                schema_version: manifest.schema_version,
                generation: manifest.generation.clone(),
                storage: storage.to_path_buf(),
                floor: 0,
            },
            format_args!(
                "[bootcut] {}: manifest (lsn={}, schema_v={}, gen={:?}) names a superseded \
                 generation vs live storage {}; leaving legacy recovery",
                path.display(),
                manifest.lsn,
                manifest.schema_version,
                manifest.generation,
                storage.display()
            ),
        );
        return Ok(None);
    } else {
        log_bootcut_once(
            BootcutLogKey {
                kind: 3,
                path: path.to_path_buf(),
                lsn: manifest.lsn,
                schema_version: manifest.schema_version,
                generation: manifest.generation.clone(),
                storage: storage.to_path_buf(),
                floor: 0,
            },
            format_args!(
                "[bootcut] {}: manifest (lsn={}, schema_v={}, gen={:?}) is stale vs live \
                 schema; applying certified row count only",
                path.display(),
                manifest.lsn,
                manifest.schema_version,
                manifest.generation,
            ),
        );
    }
    let target_rows = usize::try_from(manifest.rows).map_err(|_| {
        refuse(format!(
            "manifest rows {} overflows usize at {}",
            manifest.rows,
            path.display()
        ))
    })?;
    Ok(Some(BootCut {
        manifest,
        strict,
        target_rows,
    }))
}

/// Strict-case shape check (§5.2 step 2): manifest column lines must
/// match the schema in name/order/kind, fixed lengths must be exactly
/// `rows * width`, varoff lengths `8 * (rows + 1)`.
fn verify_manifest_columns(
    manifest: &PartitionManifest,
    schema: &[ColumnDef],
    path: &Path,
) -> Result<()> {
    // Expected lines are the schema's on-disk file names (#576):
    // manifest `col=` names are file stems for every kind.
    let mut expected: Vec<(crate::types::ColumnFile, ManifestColumnKind)> = Vec::new();
    for def in schema {
        for cf in crate::types::column_files(std::slice::from_ref(def)) {
            let kind = if cf.blob {
                ManifestColumnKind::VarBlob
            } else if def.is_var_blob_storage() {
                ManifestColumnKind::VarOffset
            } else {
                ManifestColumnKind::Fixed
            };
            expected.push((cf, kind));
        }
    }
    if manifest.columns.len() != expected.len() {
        return Err(refuse(format!(
            "manifest has {} column lines, schema {} implies {} at {}",
            manifest.columns.len(),
            manifest.schema_version,
            expected.len(),
            path.display()
        )));
    }
    for (col, (want_file, want_kind)) in manifest.columns.iter().zip(expected.iter()) {
        if col.name != want_file.file || col.kind != *want_kind {
            return Err(refuse(format!(
                "manifest column {:?}/{:?} != schema {:?}/{:?} at {}",
                col.name,
                col.kind,
                want_file.file,
                want_kind,
                path.display()
            )));
        }
        let bad_len = match col.kind {
            ManifestColumnKind::Fixed => {
                let def = schema
                    .iter()
                    .find(|d| d.name == want_file.logical)
                    .expect("matched above");
                let width = def.require_fixed_width().map_err(|_| {
                    refuse(format!(
                        "column {:?} has no fixed width at {}",
                        col.name,
                        path.display()
                    ))
                })? as u64;
                col.len != manifest.rows.saturating_mul(width)
            }
            ManifestColumnKind::VarOffset => col.len != (manifest.rows + 1).saturating_mul(8),
            ManifestColumnKind::VarBlob => false,
        };
        if bad_len {
            return Err(refuse(format!(
                "manifest len {} for {:?} inconsistent with rows={} at {}",
                col.len,
                col.name,
                manifest.rows,
                path.display()
            )));
        }
    }
    Ok(())
}

/// Strict case: every recorded file must still hold at least its
/// recorded length with a matching prefix CRC (§5.2 step 3). Called
/// before any truncation modifies files. A var-blob's recorded length
/// must also equal the blob prefix the (verified) offsets imply at
/// `target_rows`.
pub(crate) fn verify_boot_cut_prefix(
    cut: &BootCut,
    storage: &Path,
    schema: &[ColumnDef],
) -> Result<()> {
    verify_boot_cut_prefix_guarded(cut, storage, schema, &HashSet::new())
}

/// `verify_boot_cut_prefix` with pending var-merge publishes
/// (#543) exempted: `pending_blob_names` holds encoded `~var` blob
/// file names whose live bytes are the NEW blob of a committed
/// segment publish that crashed between the blob rename and the
/// offsets rename (fully validated durable `.varmerge-*` marker:
/// txid segment present, pre-publish offsets layout, length
/// arithmetic, new-blob CRC and segment window all verified; see
/// `partition::recover`). Their
/// certified-prefix divergence is the legal pending state the
/// segment redo finishes and verifies against the segment bytes,
/// so the prefix CRC and the offsets-implied length check skip
/// exactly those files. Every other column keeps the strict
/// check — a mismatch there still refuses.
pub(crate) fn verify_boot_cut_prefix_guarded(
    cut: &BootCut,
    storage: &Path,
    schema: &[ColumnDef],
    pending_blob_names: &HashSet<String>,
) -> Result<()> {
    debug_assert!(cut.strict);
    let manifest = &cut.manifest;
    for col in &manifest.columns {
        if pending_blob_names.contains(col.name.as_str()) {
            continue;
        }
        // `col.name` is already the on-disk file name (#576): join it
        // directly — re-escaping double-escapes VarBlob names.
        let file_path = storage.join(&col.name);
        let meta = match std::fs::metadata(&file_path) {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && col.len == 0 && col.crc == 0 => {
                continue;
            }
            Err(e) => return Err(Error::Io(e)),
        };
        if meta.len() < col.len {
            return Err(refuse(format!(
                "column file {} is {} bytes, shorter than the manifest-certified {} \
                 (certified bytes lost — refusing to guess)",
                file_path.display(),
                meta.len(),
                col.len
            )));
        }
        if col.len > 0 {
            let bytes = std::fs::read(&file_path)?;
            if crc32c_fast(&bytes[..col.len as usize]) != col.crc {
                return Err(refuse(format!(
                    "column file {} checksum mismatch against the partition manifest \
                     (prefix CRC mismatch; certified bytes diverged — refusing to open)",
                    file_path.display()
                )));
            }
        }
    }
    // Var-blob recorded lengths must match the offsets-implied prefix.
    for def in schema.iter().filter(|d| d.is_var_blob_storage()) {
        let blob_name = crate::types::FileStem::from_encoded(&var_blob_file_name(
            &crate::types::column_file_name(&def.name),
        ));
        if pending_blob_names.contains(blob_name.as_str()) {
            continue;
        }
        let Some(recorded) = manifest.columns.iter().find(|c| c.name == blob_name) else {
            continue;
        };
        let offsets_path = storage.join(crate::types::column_file_name(&def.name));
        let blob_path = storage.join(&blob_name);
        if let Ok(want) =
            crate::partition::var_blob_len_at(&offsets_path, &blob_path, manifest.rows)
        {
            if want != recorded.len {
                return Err(refuse(format!(
                    "var blob {} recorded {} bytes but offsets imply {} at rows={} ({})",
                    blob_path.display(),
                    recorded.len,
                    want,
                    manifest.rows,
                    storage.display()
                )));
            }
        }
        // An unreadable offsets file already failed its own prefix
        // verification above when recorded; nothing more to prove here.
    }
    // Sealed layout: the cluster column's `.parted` is manifest-pinned
    // (§5.2 step 2) — absent/corrupt under a sealed manifest refuses,
    // never silently discards.
    if manifest.layout.body_rows > 0 {
        let Some(cluster) = &manifest.cluster_col else {
            return Err(refuse(format!(
                "sealed manifest (body_rows={}) without a cluster column at {}",
                manifest.layout.body_rows,
                storage.display()
            )));
        };
        let parted_path = crate::attributes::PartedIndex::file_path(storage, cluster);
        let loaded = crate::attributes::PartedIndex::load(storage, cluster).map_err(|e| {
            refuse(format!(
                "sealed manifest requires a loadable .parted {}: {e}",
                parted_path.display()
            ))
        })?;
        let Some(pi) = loaded else {
            return Err(refuse(format!(
                "sealed manifest requires .parted {} but none is stored",
                parted_path.display()
            )));
        };
        // `parted_crc` pins the serialized offsets table (design
        // §4.6), not the whole `.parted` file (header excluded).
        let mut offset_bytes = Vec::with_capacity(pi.offsets().len() * 8);
        for o in pi.offsets() {
            offset_bytes.extend_from_slice(&o.to_le_bytes());
        }
        if crc32c_fast(&offset_bytes) != manifest.layout.parted_crc
            || pi.body_rows() as u64 != manifest.layout.body_rows
        {
            return Err(refuse(format!(
                ".parted {} disagrees with the sealed partition manifest layout",
                parted_path.display()
            )));
        }
    }
    Ok(())
}

/// Strict case, after the truncation loop (§5.2 step 3): restore the
/// overlay pointer files from the certified pointer bytes (or remove
/// them when the manifest certifies none), restore `.closed`,
/// rewrite `CURRENT` from the manifest generation, and rebuild a
/// missing/torn `.attrs` from the embedded flags (CRC must reproduce
/// `attrs_crc`, else refuse).
/// Verify (without writing anything) that every certified overlay
/// payload the manifest names is present with its recorded
/// length/CRC and that both recorded pointer lines parse (#468/#459:
/// the heal cut checks this BEFORE truncating any column file, so a
/// missing certified payload can never leave a rogue on-disk pointer
/// beside freshly certified-cut columns).
pub(crate) fn verify_certified_overlay_payloads(path: &Path, cut: &BootCut) -> Result<()> {
    debug_assert!(cut.strict);
    let manifest = &cut.manifest;
    if let Some(overlay) = &manifest.deleted {
        let text = std::str::from_utf8(&overlay.pointer_bytes).map_err(|_| {
            refuse(format!(
                "{}: certified .deleted is not UTF-8",
                path.display()
            ))
        })?;
        let _ptr = DeletedPointer::parse_line(text)?;
        if overlay.payload_len > 0 {
            let payload = path.join(deleted_bitmap_file_name(overlay.txid));
            let bytes = std::fs::read(&payload)?;
            if bytes.len() as u64 != overlay.payload_len
                || crc32c_fast(&bytes) != overlay.payload_crc
            {
                return Err(refuse(format!(
                    "certified deleted bitmap {} len/CRC mismatch at {}",
                    payload.display(),
                    path.display()
                )));
            }
        }
    }
    if let Some(overlay) = &manifest.updated {
        let text = std::str::from_utf8(&overlay.pointer_bytes).map_err(|_| {
            refuse(format!(
                "{}: certified .updated is not UTF-8",
                path.display()
            ))
        })?;
        let ptr = UpdatedPointer::parse_line(text)?;
        if overlay.payload_len > 0 {
            // The primary patch payload is pinned by len+CRC in
            // the manifest (writer capture: `ptr.file_len` /
            // `ptr.crc32c` over `ptr.patch_path`).
            let payload = ptr.patch_path(path);
            let bytes = std::fs::read(&payload)?;
            if bytes.len() as u64 != overlay.payload_len
                || crc32c_fast(&bytes) != overlay.payload_crc
            {
                return Err(refuse(format!(
                    "certified updated patch {} len/CRC mismatch at {}",
                    payload.display(),
                    path.display()
                )));
            }
        }
    }
    Ok(())
}

pub(crate) fn restore_certified_state(path: &Path, cut: &BootCut) -> Result<()> {
    debug_assert!(cut.strict);
    // Both certified payloads verify before any pointer file is
    // written or removed, so a failed restore never leaves a
    // half-restored pair behind.
    verify_certified_overlay_payloads(path, cut)?;
    let manifest = &cut.manifest;
    // Deleted overlay.
    match &manifest.deleted {
        Some(overlay) => {
            let text = std::str::from_utf8(&overlay.pointer_bytes).map_err(|_| {
                refuse(format!(
                    "{}: certified .deleted is not UTF-8",
                    path.display()
                ))
            })?;
            let ptr = DeletedPointer::parse_line(text)?;
            ptr.write_atomic(path)?;
        }
        None => {
            let p = path.join(DELETED_POINTER_FILE);
            if p.exists() {
                crate::log_line!(
                    "[bootcut] {}: strict restore removing uncertified .deleted (manifest lsn={}, replay re-lands it)",
                    path.display(),
                    manifest.lsn
                );
                std::fs::remove_file(&p)?;
                sync_dir(path)?;
            }
        }
    }
    // Updated overlay.
    match &manifest.updated {
        Some(overlay) => {
            let text = std::str::from_utf8(&overlay.pointer_bytes).map_err(|_| {
                refuse(format!(
                    "{}: certified .updated is not UTF-8",
                    path.display()
                ))
            })?;
            let ptr = UpdatedPointer::parse_line(text)?;
            ptr.write_atomic(path)?;
        }
        None => {
            let p = path.join(UPDATED_POINTER_FILE);
            if p.exists() {
                std::fs::remove_file(&p)?;
                sync_dir(path)?;
            }
        }
    }
    // Closed marker.
    let closed_path = path.join(".closed");
    if manifest.closed {
        crate::partition::write_closed_marker(path)?;
    } else if closed_path.exists() {
        std::fs::remove_file(&closed_path)?;
        sync_dir(path)?;
    }
    // CURRENT cache from the manifest generation (recovery trusts
    // the manifest over CURRENT; in the strict case they already
    // agree, so this only fires when a torn CURRENT write predates
    // the flush that certified it).
    if let Some(gen) = &manifest.generation {
        let current = std::fs::read_to_string(path.join(crate::partition::CURRENT_FILE))
            .ok()
            .map(|t| t.trim().to_string());
        if current.as_deref() != Some(gen.as_str()) {
            crate::partition::flip_current(path, gen)?;
        }
    }
    // `.attrs`: rebuild from embedded flags when missing/torn; the
    // re-rendered bytes must reproduce the certified CRC.
    let attrs_path = path.join(".attrs");
    let attrs_ok = std::fs::read(&attrs_path)
        .map(|b| crc32c_fast(&b) == manifest.attrs_crc)
        .unwrap_or(false);
    if !attrs_ok && manifest.attrs_crc != 0 {
        let rendered = crate::attributes::format_attrs_full(
            &manifest.sorted_attrs,
            &manifest.grouped_attrs,
            manifest.cluster_col.as_deref(),
        );
        if crc32c_fast(rendered.as_bytes()) != manifest.attrs_crc {
            return Err(refuse(format!(
                ".attrs at {} is missing/torn and the manifest-embedded flags do not \
                 reproduce attrs_crc {:08x} — refusing to guess attributes",
                path.display(),
                manifest.attrs_crc
            )));
        }
        crate::attributes::write_attrs_atomic_full(
            path,
            &manifest.sorted_attrs,
            &manifest.grouped_attrs,
            manifest.cluster_col.as_deref(),
        )?;
    }
    Ok(())
}

/// Non-strict cut aftermath: an on-disk overlay pointer whose
/// `snapshot_end` exceeds the cut row count names rows the cut just
/// removed; left in place it hard-fails pointer validation at boot
/// (`snapshot_end exceeds recovered physical rows`). Such a pointer
/// is uncertified (its delete/update record is above the manifest
/// lsn — the gate in [`prepare_boot_cut`] guarantees the floor does
/// not cover it either) and WAL replay re-lands it after the append
/// pieces rebuild the rows, so drop the pointer file now. Payload
/// files become orphans for the existing pointer GC.
pub(crate) fn drop_overshot_pointers(path: &Path, target_rows: usize) -> Result<()> {
    let target = target_rows as u64;
    if let Some(ptr) = DeletedPointer::read_from(path)? {
        if ptr.snapshot_end > target {
            let p = path.join(DELETED_POINTER_FILE);
            std::fs::remove_file(&p)?;
            sync_dir(path)?;
            crate::log_line!(
                "[bootcut] {}: dropping uncertified .deleted (snapshot_end {} > cut rows {})",
                path.display(),
                ptr.snapshot_end,
                target
            );
        }
    }
    if let Some(ptr) = UpdatedPointer::read_from(path)? {
        if ptr.snapshot_end > target {
            let p = path.join(UPDATED_POINTER_FILE);
            std::fs::remove_file(&p)?;
            sync_dir(path)?;
            crate::log_line!(
                "[bootcut] {}: dropping uncertified .updated (snapshot_end {} > cut rows {})",
                path.display(),
                ptr.snapshot_end,
                target
            );
        }
    }
    Ok(())
}

/// Compressed-generation manifest gate (§5.2 steps 2–3, compressed
/// arm): no cut ever applies to an immutable compressed generation;
/// a manifest naming this generation must agree on rows and codec
/// CRC, else refuse. A manifest naming a superseded generation is a
/// stale transitional cache and is ignored (the flipped CURRENT is
/// the publish, Step 2b owns that commit point).
pub(crate) fn verify_compressed_manifest(
    path: &Path,
    storage: &Path,
    plan_rows: u64,
    computed_codec_crc: u32,
    replay_floor: u64,
) -> Result<()> {
    let Some(manifest) = PartitionManifest::read_from(path)? else {
        return Ok(());
    };
    if manifest.lsn < replay_floor {
        // Transitional gate (see `prepare_boot_cut`): legacy owns it.
        return Ok(());
    }
    if manifest.state == ManifestState::Removed {
        return Ok(());
    }
    manifest.verify_partition_path(path)?;
    let generation_matches = match &manifest.generation {
        Some(gen) => storage
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n == gen),
        None => storage == path,
    };
    if !generation_matches {
        log_bootcut_once(
            BootcutLogKey {
                kind: 4,
                path: path.to_path_buf(),
                lsn: manifest.lsn,
                schema_version: manifest.schema_version,
                generation: manifest.generation.clone(),
                storage: storage.to_path_buf(),
                floor: replay_floor,
            },
            format_args!(
                "[bootcut] {}: compressed manifest names another generation; ignoring stale record",
                path.display()
            ),
        );
        return Ok(());
    }
    if manifest.layout.codec_crc != 0 && manifest.layout.codec_crc != computed_codec_crc {
        return Err(refuse(format!(
            "manifest codec_crc {:08x} != compressed generation {:08x} at {}",
            manifest.layout.codec_crc,
            computed_codec_crc,
            path.display()
        )));
    }
    if manifest.rows != plan_rows {
        return Err(refuse(format!(
            "manifest rows {} != compressed generation rows {} at {}",
            manifest.rows,
            plan_rows,
            path.display()
        )));
    }
    Ok(())
}

/// §5.2 step 6 derived certified position, scan definition: the
/// largest S <= `applied` such that every record <= S with a piece
/// in a partition has that piece's seq <= the partition manifest
/// `lsn` (`pieces` are `(seq, partition_index)` pairs; a missing
/// manifest reads as lsn 0). A partition created after S
/// contributes no pieces <= S and cannot drag the bound down.
/// Production wiring (replay resume / `applied_state`) lands with
/// the derived-floor round; heal currently logs the conservative
/// [`certified_global_floor`]. Kept exercised by the fixture test.
#[allow(dead_code)]
pub(crate) fn certified_global(lsns: &[u64], pieces: &[(u64, usize)], applied: u64) -> u64 {
    let mut s = applied;
    for &(seq, part) in pieces {
        let lsn = lsns.get(part).copied().unwrap_or(0);
        if seq <= applied && seq > lsn && seq <= s {
            s = seq - 1;
        }
    }
    s
}

/// Conservative floor of [`certified_global`] computable from
/// manifest lsns alone (no piece scan): `min(applied, min lsn)`,
/// vacuous (`applied`) for an empty partition set. Never above
/// the scan value.
pub(crate) fn certified_global_floor(lsns: &[u64], applied: u64) -> u64 {
    lsns.iter().min().map_or(applied, |m| (*m).min(applied))
}

/// §5.2 step 4 read-only view of one partition: the certified row
/// count plus overlay states reconstructed in memory from the
/// manifest's recorded pointer bytes. On-disk `.deleted`/`.updated`
/// pointer files are ignored entirely (they may be newer than the
/// manifest: uncertified), and no file is created, truncated or
/// rewritten.
///
/// `Ok(None)` = legacy read-only behavior applies: no manifest at
/// all, a manifest naming a superseded generation, a stale-schema
/// (transitional) manifest, or a compressed generation (protected
/// by its container CRCs instead). `Err` = a strict manifest exists
/// (generation + schema pin match) but its certified state cannot
/// be reconstructed — manifest corrupt, a named certified payload
/// missing or failing its recorded len/CRC, an unparseable recorded
/// pointer, or patches that fail schema validation (#459: never
/// degrade to uncertified on-disk pointers in that case; the
/// caller must refuse the read loudly).
pub(crate) struct ReadOnlyManifestView {
    pub rows: usize,
    pub deleted: Option<std::sync::Arc<crate::partition::DeletedState>>,
    pub updated: Option<std::sync::Arc<crate::partition::UpdatedState>>,
}

pub(crate) fn read_only_manifest_view(
    path: &Path,
    storage: &Path,
    schema: &[ColumnDef],
) -> Result<Option<ReadOnlyManifestView>> {
    let Some(manifest) = PartitionManifest::read_from(path)? else {
        return Ok(None);
    };
    if manifest.state == ManifestState::Removed {
        return Ok(Some(ReadOnlyManifestView {
            rows: 0,
            deleted: None,
            updated: None,
        }));
    }
    let generation_matches = match &manifest.generation {
        Some(gen) => storage
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| n == gen),
        None => storage == path,
    };
    if !generation_matches || manifest.layout.codec_crc != 0 {
        return Ok(None);
    }
    let schema_bytes = std::fs::read(path.join(".schema"))?;
    if crc32c(&schema_bytes) != manifest.schema_crc {
        return Ok(None);
    }
    // Strict from here: every reconstruction failure is a loud
    // refusal, never a fallback to uncertified on-disk state.
    let rows = usize::try_from(manifest.rows).map_err(|_| {
        refuse(format!(
            "manifest rows {} overflows usize at {}",
            manifest.rows,
            path.display()
        ))
    })?;
    let deleted = match &manifest.deleted {
        None => None,
        Some(overlay) => {
            let text = std::str::from_utf8(&overlay.pointer_bytes).map_err(|_| {
                refuse(format!(
                    "{}: certified .deleted is not UTF-8",
                    path.display()
                ))
            })?;
            let ptr = DeletedPointer::parse_line(text)?;
            let bitmap = if overlay.payload_len > 0 {
                let payload = path.join(deleted_bitmap_file_name(overlay.txid));
                let bytes = std::fs::read(&payload)?;
                if bytes.len() as u64 != overlay.payload_len
                    || crc32c_fast(&bytes) != overlay.payload_crc
                {
                    return Err(refuse(format!(
                        "certified deleted bitmap {} len/CRC mismatch at {}",
                        payload.display(),
                        path.display()
                    )));
                }
                bytes
            } else {
                Vec::new()
            };
            Some(std::sync::Arc::new(DeletedState::from_validated(
                &ptr, bitmap,
            )))
        }
    };
    let updated = match &manifest.updated {
        None => None,
        Some(overlay) => {
            let text = std::str::from_utf8(&overlay.pointer_bytes).map_err(|_| {
                refuse(format!(
                    "{}: certified .updated is not UTF-8",
                    path.display()
                ))
            })?;
            let ptr = UpdatedPointer::parse_line(text)?;
            let payload = ptr.patch_path(path);
            let bytes = std::fs::read(&payload)?;
            if bytes.len() as u64 != overlay.payload_len
                || crc32c_fast(&bytes) != overlay.payload_crc
            {
                return Err(refuse(format!(
                    "certified updated patch {} len/CRC mismatch at {}",
                    payload.display(),
                    path.display()
                )));
            }
            let patches = crate::partition::decode_updated_patches(&bytes, ptr.snapshot_end)?;
            if patches.len() as u64 != ptr.patch_count {
                return Err(refuse(format!(
                    "certified updated patch {} has {} patches, pointer says {} at {}",
                    payload.display(),
                    patches.len(),
                    ptr.patch_count,
                    path.display()
                )));
            }
            crate::partition::validate_updated_patches_against_schema(patches.as_slice(), schema)
                .map_err(|e| {
                refuse(format!(
                    "certified updated patch {} fails schema validation at {}: {e}",
                    payload.display(),
                    path.display()
                ))
            })?;
            Some(std::sync::Arc::new(UpdatedState::from_validated(
                &ptr, patches,
            )))
        }
    };
    Ok(Some(ReadOnlyManifestView {
        rows,
        deleted,
        updated,
    }))
}

// ---------------------------------------------------------------------------
// Piece-skip cache (§5.2 step 5)
// ---------------------------------------------------------------------------

thread_local! {
    /// `(partition_root) -> (table_id, lsn, rows)`; `None` lsn entries
    /// are stored as `(table_id, 0, 0)` with presence marking "loaded,
    /// no manifest". Bounded by clearing at every `replay_wal` start.
    static MANIFEST_LSN_CACHE: RefCell<HashMap<PathBuf, (u64, u64, u64)>> =
        RefCell::new(HashMap::new());
}

/// Drop every cached manifest lsn. Called at the start of `replay_wal`
/// (manifests cannot change during replay — rule 6) so a restart in
/// the same process/thread always re-reads the files as they are.
pub(crate) fn clear_manifest_lsn_cache() {
    MANIFEST_LSN_CACHE.with(|c| c.borrow_mut().clear());
}

/// The certified `(lsn, rows)` for one partition (loaded once per
/// process/thread from `<partition_root>/.manifest`), or `None` when
/// no manifest exists or it belongs to a different table incarnation
/// (`table_id` mismatch — DROP+CREATE reusing the path). A corrupt
/// manifest also reads as `None`: boot recovery already refused or
/// skipped the partition loudly before replay reaches it, and the
/// piece guards remain the authority.
pub(crate) fn cached_manifest_lsn(part_root: &Path, table_id: u64) -> Option<(u64, u64)> {
    let hit = MANIFEST_LSN_CACHE.with(|c| c.borrow().get(part_root).copied());
    let entry = match hit {
        Some(e) => e,
        None => {
            let loaded = match PartitionManifest::read_from(part_root) {
                Ok(Some(m)) => (m.table_id, m.lsn, m.rows),
                _ => (0, 0, 0),
            };
            MANIFEST_LSN_CACHE.with(|c| {
                c.borrow_mut().insert(part_root.to_path_buf(), loaded);
                loaded
            })
        }
    };
    let (recorded_table_id, lsn, rows) = entry;
    if lsn == 0 && rows == 0 {
        return None;
    }
    if table_id != 0 && recorded_table_id != 0 && recorded_table_id != table_id {
        return None;
    }
    Some((lsn, rows))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_loads_and_clears() {
        // Build a tiny manifest-shaped partition dir in a tempdir:
        // cache miss with no manifest reads None; after writing a
        // manifest the cleared cache picks it up.
        let dir = tempfile::tempdir().expect("tempdir");
        let part_root = dir.path().join("2026.12.11").join("trades");
        std::fs::create_dir_all(&part_root).expect("mkdir");
        clear_manifest_lsn_cache();
        assert_eq!(cached_manifest_lsn(&part_root, 7), None);
        let manifest = crate::manifest::PartitionManifest {
            table: "trades".to_string(),
            table_id: 7,
            lineage: String::new(),
            name_epoch_seq: 1,
            disk_format: crate::types::DISK_FORMAT_VERSION,
            date: crate::types::Date::parse("2026.12.11").expect("date"),
            lsn: 42,
            lsn_term: 1,
            state: ManifestState::Live,
            generation: None,
            schema_version: 1,
            schema_crc: 0,
            cluster_col: None,
            // Canonical empty rendering (validate() cross-checks it).
            attrs_crc: crate::partition::crc32c_fast(
                crate::attributes::format_attrs_full(
                    &Default::default(),
                    &Default::default(),
                    None,
                )
                .as_bytes(),
            ),
            layout: Default::default(),
            rows: 3,
            closed: false,
            sym_len: 0,
            sym_crc: 0,
            sorted_attrs: Default::default(),
            grouped_attrs: Default::default(),
            columns: Vec::new(),
            deleted: None,
            updated: None,
        };
        manifest.write_atomic(&part_root).expect("write manifest");
        // Still loaded as absent until cleared (documented cache
        // semantics: replay clears at start).
        assert_eq!(cached_manifest_lsn(&part_root, 7), None);
        clear_manifest_lsn_cache();
        assert_eq!(cached_manifest_lsn(&part_root, 7), Some((42, 3)));
        // Wrong incarnation never skips.
        assert_eq!(cached_manifest_lsn(&part_root, 8), None);
    }

    /// #590: the superseded-generation `[bootcut]` line must emit
    /// once per distinct condition, not per access. The identical
    /// key dedups; a new live generation or a recertified manifest
    /// (`lsn` moved) is a new condition and emits again. Classification
    /// (`Ok(None)` for stale generation) is unchanged — see
    /// `stale_generation_manifest_never_cuts`.
    #[test]
    fn bootcut_log_once_dedups_identical_condition() {
        let dir = tempfile::tempdir().expect("tempdir");
        let part_root = dir.path().join("2026.12.11").join("trades-590");
        let mk = |lsn: u64, gen: &str, live: &str| BootcutLogKey {
            kind: 2,
            path: part_root.clone(),
            lsn,
            schema_version: 1,
            generation: Some(gen.to_string()),
            storage: part_root.join(live),
            floor: 0,
        };
        let msg = |lsn: u64, gen: &str, live: &str| {
            format!(
                "[bootcut] {}: manifest (lsn={lsn}, gen={gen:?}) names a superseded generation vs live storage {}",
                part_root.display(),
                part_root.join(live).display()
            )
        };
        assert!(
            log_bootcut_once(
                mk(3, "gen-000001", "gen-000003"),
                format_args!("{}", msg(3, "gen-000001", "gen-000003"))
            ),
            "first sighting of the condition emits"
        );
        assert!(
            !log_bootcut_once(
                mk(3, "gen-000001", "gen-000003"),
                format_args!("{}", msg(3, "gen-000001", "gen-000003"))
            ),
            "identical condition on the next access must not re-emit (#590)"
        );
        assert!(
            log_bootcut_once(
                mk(3, "gen-000001", "gen-000004"),
                format_args!("{}", msg(3, "gen-000001", "gen-000004"))
            ),
            "a new live generation is a new condition and emits"
        );
        assert!(
            log_bootcut_once(
                mk(9, "gen-000001", "gen-000003"),
                format_args!("{}", msg(9, "gen-000001", "gen-000003"))
            ),
            "a recertified manifest (lsn moved) is a new condition and emits"
        );
        // Round 2: only the last condition per partition path is
        // retained, so returning to an earlier condition is a new
        // sighting and emits again (bounded memory over unbounded
        // history; see `bootcut_log_state_is_bounded`).
        assert!(
            log_bootcut_once(
                mk(3, "gen-000001", "gen-000003"),
                format_args!("{}", msg(3, "gen-000001", "gen-000003"))
            ),
            "only the last condition per path is retained: an earlier one re-emits"
        );
        assert!(
            !log_bootcut_once(
                mk(3, "gen-000001", "gen-000003"),
                format_args!("{}", msg(3, "gen-000001", "gen-000003"))
            ),
            "and its repeat dedups again"
        );
        eprintln!("bootcut_log_once cases examined: N=6 (first, repeat, new live gen, new lsn, back-to-earlier, repeat)");
    }

    /// Round-2 review blocker (#590): the dedup state must be
    /// bounded — at most one entry per partition path and at most
    /// `BOOTCUT_LOG_CAP` paths overall — no matter how many distinct
    /// seal conditions a long-lived server sees. Exercised on a
    /// local `BootcutLogState` (not the process global) so parallel
    /// tests cannot interfere. N = 3 + (CAP+500) + 2 note() calls.
    #[test]
    fn bootcut_log_state_is_bounded() {
        let mut state = BootcutLogState::default();
        let mk = |i: usize, live_gen: &str| BootcutLogKey {
            kind: 2,
            path: PathBuf::from(format!("/590-bound/part-{i}")),
            lsn: 3,
            schema_version: 1,
            generation: Some("gen-000001".to_string()),
            storage: PathBuf::from(format!("/590-bound/part-{i}/{live_gen}")),
            floor: 0,
        };
        // Repeated seals of ONE path replace its entry: no growth.
        for live in ["gen-000002", "gen-000003", "gen-000004"] {
            assert!(state.note(mk(0, live)), "each new seal condition emits");
        }
        assert_eq!(
            state.len(),
            1,
            "one path keeps one entry however often it seals"
        );
        assert!(
            !state.note(mk(0, "gen-000004")),
            "the last condition repeats dedup"
        );
        // CAP+500 further paths: retained count saturates at the cap.
        for i in 0..BOOTCUT_LOG_CAP + 500 {
            assert!(state.note(mk(i, "gen-000002")));
        }
        assert_eq!(
            state.len(),
            BOOTCUT_LOG_CAP,
            "dedup state must saturate at the hard cap (round-2 blocker)"
        );
        // The newest path is retained (repeat dedups); an evicted
        // oldest path re-emits once and the bound still holds.
        assert!(!state.note(mk(BOOTCUT_LOG_CAP + 499, "gen-000002")));
        assert!(
            state.note(mk(0, "gen-000002")),
            "an evicted path's condition logs once again"
        );
        assert_eq!(state.len(), BOOTCUT_LOG_CAP);
        eprintln!(
            "bootcut_log_state bound cases examined: N={}",
            3 + 1 + (BOOTCUT_LOG_CAP + 500) + 2
        );
    }

    /// Seed 3017 regression: a manifest naming a superseded
    /// generation must NOT cut the live (rewritten, possibly
    /// row-reordered) generation to the certified row count — its
    /// physical prefix is not the certified prefix, and replay
    /// would duplicate the later records' rows it kept. Same
    /// generation + stale schema still gets the non-strict
    /// row-count cut.
    #[test]
    fn stale_generation_manifest_never_cuts() {
        let dir = tempfile::tempdir().expect("tempdir");
        let part_root = dir.path().join("2026.12.11").join("trades");
        std::fs::create_dir_all(part_root.join("gen-000001")).expect("mkdir gen1");
        std::fs::create_dir_all(part_root.join("gen-000003")).expect("mkdir gen3");
        std::fs::write(
            part_root.join(".schema"),
            format!(
                "{}\n#table 7\n#version 1\npx:float#1\n",
                crate::types::disk_format_marker_line()
            ),
        )
        .expect("write schema");
        let manifest = crate::manifest::PartitionManifest {
            table: "trades".to_string(),
            table_id: 7,
            lineage: String::new(),
            name_epoch_seq: 1,
            disk_format: crate::types::DISK_FORMAT_VERSION,
            date: crate::types::Date::parse("2026.12.11").expect("date"),
            lsn: 3,
            lsn_term: 1,
            state: ManifestState::Live,
            generation: Some("gen-000001".to_string()),
            schema_version: 1,
            // Deliberately wrong: even the same-generation arm
            // below is non-strict (schema moved on).
            schema_crc: 0,
            cluster_col: None,
            attrs_crc: crate::partition::crc32c_fast(
                crate::attributes::format_attrs_full(
                    &Default::default(),
                    &Default::default(),
                    None,
                )
                .as_bytes(),
            ),
            layout: Default::default(),
            rows: 9,
            closed: false,
            sym_len: 0,
            sym_crc: 0,
            sorted_attrs: Default::default(),
            grouped_attrs: Default::default(),
            columns: Vec::new(),
            deleted: None,
            updated: None,
        };
        manifest.write_atomic(&part_root).expect("write manifest");

        // Live generation is a later rewrite: no cut.
        let live = part_root.join("gen-000003");
        let cut = prepare_boot_cut(&part_root, &live, &[], 0).expect("prepare");
        assert!(
            cut.is_none(),
            "stale-generation manifest must never cut gen-000003"
        );

        // Same generation, stale schema: non-strict row-count cut.
        let same = part_root.join("gen-000001");
        let cut = prepare_boot_cut(&part_root, &same, &[], 0)
            .expect("prepare same-gen")
            .expect("same-generation stale-schema manifest still cuts");
        assert!(!cut.strict, "schema_crc deliberately mismatched");
        assert_eq!(cut.target_rows, 9);
    }

    /// Seed 3017 surplus fallback: segment rows already live in a
    /// reordered generation (here: live rows reversed, text cells
    /// dictionary references instead of segment literals) verify
    /// present as a logical multiset; a genuinely absent segment
    /// row does not.
    #[test]
    fn segment_rows_present_verifies_reordered_live_rows() {
        use crate::types::{ColumnType, TEXT_VAR_TAG};
        let dir = tempfile::tempdir().expect("tempdir");
        let part_root = dir.path().join("2026.12.11").join("trades");
        let storage = part_root.join("gen-000002");
        std::fs::create_dir_all(&storage).expect("mkdir storage");
        let schema = vec![
            ColumnDef {
                name: "rid".to_string(),
                ty: ColumnType::Long,
                id: 1,
                default: None,
                typmod: -1,
            },
            ColumnDef {
                name: "label".to_string(),
                // Declared TEXT: Symbol storage with the text typmod
                // marker (per-partition offsets+blob text-var).
                ty: ColumnType::Symbol,
                id: 2,
                default: None,
                typmod: crate::types::SYMBOL_TEXT_TYPMOD,
            },
        ];
        let seg_name = |col: &str| {
            part_root.join(crate::partition::seg_file_name(
                77,
                &crate::types::column_file_name(col),
            ))
        };
        // Segment: rid [10, 20], label literals ["aa", "bb"].
        let mut seg_rid = Vec::new();
        for v in [10i64, 20] {
            seg_rid.extend_from_slice(&v.to_le_bytes());
        }
        std::fs::write(seg_name("rid"), &seg_rid).expect("seg rid");
        let seg_blob = vec![TEXT_VAR_TAG, b'a', b'a', TEXT_VAR_TAG, b'b', b'b'];
        let mut seg_off = Vec::new();
        for v in [0u64, 3, 6] {
            seg_off.extend_from_slice(&v.to_le_bytes());
        }
        std::fs::write(seg_name("label"), &seg_off).expect("seg label offsets");
        std::fs::write(crate::types::var_blob_path(&seg_name("label")), &seg_blob)
            .expect("seg label blob");
        // Live: rid [30, 20, 10] (reordered), label rows are
        // dictionary references to literals "bb"@0, "aa"@3, "cc"@6.
        let mut live_rid = Vec::new();
        for v in [30i64, 20, 10] {
            live_rid.extend_from_slice(&v.to_le_bytes());
        }
        std::fs::write(storage.join("rid"), &live_rid).expect("live rid");
        // Live blob layout: literal records first ("bb"@0, "aa"@3,
        // "cc"@6), then one reference record per row; offsets span
        // the reference records.
        let mut live_blob = vec![
            TEXT_VAR_TAG,
            b'b',
            b'b',
            TEXT_VAR_TAG,
            b'a',
            b'a',
            TEXT_VAR_TAG,
            b'c',
            b'c',
        ];
        let mut spans = Vec::new();
        for target in [6u32, 0, 3] {
            let mut one = Vec::new();
            crate::types::text_var_encode_ref(target, 2, &mut one);
            spans.extend_from_slice(&one);
        }
        let span_len = (spans.len() / 3) as u64;
        live_blob.extend_from_slice(&spans);
        let mut live_off = vec![9u64];
        for i in 1..=3u64 {
            live_off.push(9 + span_len * i);
        }
        let mut off_bytes = Vec::new();
        for v in &live_off {
            off_bytes.extend_from_slice(&v.to_le_bytes());
        }
        std::fs::write(storage.join("label"), &off_bytes).expect("live label offsets");
        std::fs::write(
            storage.join(crate::types::var_blob_file_name(
                &crate::types::column_file_name("label"),
            )),
            &live_blob,
        )
        .expect("live label blob");

        assert!(
            crate::partition::segment_rows_present(&part_root, &storage, &schema, 77, 2),
            "segment rows live (reordered, ref-encoded) must verify present"
        );
        // Break membership: rid 20 -> 21 in the live generation.
        let mut live_rid = Vec::new();
        for v in [30i64, 21, 10] {
            live_rid.extend_from_slice(&v.to_le_bytes());
        }
        std::fs::write(storage.join("rid"), &live_rid).expect("live rid broken");
        assert!(
            !crate::partition::segment_rows_present(&part_root, &storage, &schema, 77, 2),
            "absent segment row must not verify present"
        );
    }

    /// Boot-cut gate floor: cut only when the WAL covers the
    /// persisted applied watermark; floor is `max(synced, applied)`
    /// then, else past any manifest (replay_idempotence seed 2
    /// regression: wal tip 0 < applied 22 blocked the cut).
    #[test]
    fn cut_floor_blocks_cut_when_wal_lags_applied() {
        assert_eq!(cut_floor(3, 12, true), 12);
        assert_eq!(cut_floor(15, 12, true), 15);
        assert_eq!(cut_floor(3, 12, false), u64::MAX);
        assert_eq!(cut_floor(0, 0, true), 0);
        assert_eq!(cut_floor(0, 0, false), u64::MAX);
    }

    #[test]
    fn wal_covers_applied_bounded_tail() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = dir.path().join("wal");
        std::fs::create_dir_all(&wal).expect("mkdir wal");
        assert!(
            wal_covers_applied(dir.path(), 0),
            "zero watermark vacuously covered"
        );
        assert!(!wal_covers_applied(dir.path(), 5), "no segments yet");
        // Valid v3 NOOP frames (kind 1 with v2+v3 flags, empty
        // payload) — the shape the real WAL writes; the predicate
        // kind-validates frames (#450 C10), so invalid-kind fixtures
        // would prove nothing.
        let frame = |seq: u64| -> Vec<u8> {
            let mut body = Vec::new();
            body.extend_from_slice(&1u64.to_le_bytes()); // term
            body.extend_from_slice(&7u64.to_le_bytes()); // leader
            body.extend_from_slice(&seq.to_le_bytes());
            body.push(crate::repl::record::KIND_NOOP | 0xC0);
            let mut out = Vec::new();
            out.extend_from_slice(&((body.len() + 4) as u32).to_le_bytes());
            out.extend_from_slice(&crc32c(&body).to_le_bytes());
            out.extend_from_slice(&body);
            out
        };
        let mut bytes = frame(5);
        bytes.extend_from_slice(&frame(6));
        // Torn tail: header claims more than remains.
        bytes.extend_from_slice(&999u32.to_le_bytes());
        bytes.extend_from_slice(&frame(7));
        std::fs::write(wal.join("00000000000000000005.seg"), &bytes).expect("write seg");
        assert!(wal_covers_applied(dir.path(), 6), "valid frame 6 reaches");
        assert!(!wal_covers_applied(dir.path(), 7), "stops at torn frame");
        // A later empty segment: contiguity bounds the tip at 6.
        // The earlier segment is clean (frames 5,6 only) for this
        // control — with the torn tail above it would be a torn
        // SEALED segment, which `Wal::open` refuses (F1 below).
        let mut clean = frame(5);
        clean.extend_from_slice(&frame(6));
        std::fs::write(wal.join("00000000000000000005.seg"), &clean).expect("rewrite clean seg");
        std::fs::write(wal.join("00000000000000000007.seg"), b"").expect("write empty seg");
        assert!(
            wal_covers_applied(dir.path(), 6),
            "empty seg: tip == verified previous-segment tip 6"
        );
        assert!(
            !wal_covers_applied(dir.path(), 7),
            "empty seg: tip == 6 < 7"
        );
        // F1: torn tail in the now-sealed earlier segment — the
        // real WAL open refuses it, so it proves nothing.
        std::fs::write(wal.join("00000000000000000005.seg"), &bytes).expect("rewrite torn seg");
        assert!(
            !wal_covers_applied(dir.path(), 6),
            "empty seg: torn sealed predecessor proves nothing (F1)"
        );
        // No wal dir at all.
        let bare = tempfile::tempdir().expect("tempdir");
        assert!(!wal_covers_applied(bare.path(), 1));
        assert!(wal_covers_applied(bare.path(), 0));
        // Presized zero tail past the logical end (live segment
        // shape): the walk stops at the zero header, tip settles.
        let dir2 = tempfile::tempdir().expect("tempdir");
        let wal2 = dir2.path().join("wal");
        std::fs::create_dir_all(&wal2).expect("mkdir wal2");
        let mut padded = frame(1);
        padded.extend_from_slice(&frame(2));
        padded.resize(padded.len() + 64 * 1024, 0u8);
        std::fs::write(wal2.join("00000000000000000001.seg"), &padded).expect("write padded seg");
        assert!(
            wal_covers_applied(dir2.path(), 2),
            "zero tail after frame 2"
        );
        assert!(!wal_covers_applied(dir2.path(), 3), "zero tail: no frame 3");

        // Walk-budget exhaustion falls through to the bounded tail
        // search: more tiny frames than the forward-walk budget,
        // applied at the tip. (Budget is 8192 frames.)
        let dir3 = tempfile::tempdir().expect("tempdir");
        let wal3 = dir3.path().join("wal");
        std::fs::create_dir_all(&wal3).expect("mkdir wal3");
        let mut many = Vec::new();
        for seq in 1..=8193u64 {
            many.extend_from_slice(&frame(seq));
        }
        std::fs::write(wal3.join("00000000000000000001.seg"), &many).expect("write many seg");
        assert!(
            wal_covers_applied(dir3.path(), 8193),
            "tail search finds the tip frame past the walk budget"
        );
        assert!(!wal_covers_applied(dir3.path(), 8194), "past the tip");
    }

    /// #450 differential shapes (review-bootcut-397-1c-r2 matrix):
    /// the bounded predicate must never claim coverage past the
    /// real `Wal::open` tip on the four adversarial shapes that
    /// returned `true` before the fix, while honest controls
    /// (valid NOOP chains, contiguous multi-segment, empty last
    /// segment) still prove coverage.
    #[test]
    fn wal_covers_applied_rejects_450_shapes() {
        fn frame(seq: u64, kind: u8, payload: &[u8]) -> Vec<u8> {
            let mut body = Vec::new();
            body.extend_from_slice(&1u64.to_le_bytes()); // term
            body.extend_from_slice(&7u64.to_le_bytes()); // leader (v3)
            body.extend_from_slice(&seq.to_le_bytes());
            body.push(kind);
            body.extend_from_slice(payload);
            let mut out = Vec::new();
            out.extend_from_slice(&((body.len() + 4) as u32).to_le_bytes());
            out.extend_from_slice(&crc32c(&body).to_le_bytes());
            out.extend_from_slice(&body);
            out
        }
        fn noop(seq: u64) -> Vec<u8> {
            frame(seq, crate::repl::record::KIND_NOOP | 0xC0, &[])
        }
        fn bad_kind(seq: u64) -> Vec<u8> {
            // CRC-valid v3 body, kind bits 0 (invalid kind).
            frame(seq, 0xC0, &[9])
        }
        fn seg_name(first: u64) -> String {
            format!("{first:020}.seg")
        }
        fn wal_dir(dir: &tempfile::TempDir) -> std::path::PathBuf {
            let wal = dir.path().join("wal");
            std::fs::create_dir_all(&wal).expect("mkdir wal");
            wal
        }

        // C10: CRC-valid invalid-kind frame at `applied`.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let wal = wal_dir(&dir);
            let mut bytes = noop(1);
            bytes.extend_from_slice(&bad_kind(2));
            std::fs::write(wal.join(seg_name(1)), &bytes).expect("write seg");
            assert!(
                wal_covers_applied(dir.path(), 1),
                "C10 control: valid frame 1 covers applied=1"
            );
            assert!(
                !wal_covers_applied(dir.path(), 2),
                "C10: invalid-kind frame at applied must not count as coverage"
            );
        }
        // C07: segment gap — seg1 ends at seq 2, next segment starts
        // at 100 (zero-filled, and a variant with valid frames).
        for fill in [vec![0u8; 4096], [noop(100), noop(101)].concat()] {
            let dir = tempfile::tempdir().expect("tempdir");
            let wal = wal_dir(&dir);
            let mut bytes = noop(1);
            bytes.extend_from_slice(&noop(2));
            std::fs::write(wal.join(seg_name(1)), &bytes).expect("write seg1");
            std::fs::write(wal.join(seg_name(100)), &fill).expect("write seg100");
            assert!(
                !wal_covers_applied(dir.path(), 50),
                "C07: gapped segment chain must not prove coverage by filename"
            );
            assert!(
                !wal_covers_applied(dir.path(), 101),
                "C07: gapped chain proves nothing past the gap"
            );
        }
        // Honest contiguous multi-segment control.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let wal = wal_dir(&dir);
            let mut b1 = noop(1);
            b1.extend_from_slice(&noop(2));
            std::fs::write(wal.join(seg_name(1)), &b1).expect("write seg1");
            let mut b3 = noop(3);
            b3.extend_from_slice(&noop(4));
            std::fs::write(wal.join(seg_name(3)), &b3).expect("write seg3");
            assert!(
                wal_covers_applied(dir.path(), 4),
                "contiguous multi-segment chain covers its tip"
            );
            assert!(
                !wal_covers_applied(dir.path(), 5),
                "past the contiguous tip is not covered"
            );
        }
        // C11: walk budget exhausted, invalid-kind barrier, then a
        // stale linked pair (8195/8196) past it.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let wal = wal_dir(&dir);
            let mut bytes = Vec::new();
            for seq in 1..=8193u64 {
                bytes.extend_from_slice(&noop(seq));
            }
            bytes.extend_from_slice(&bad_kind(8194));
            bytes.extend_from_slice(&noop(8195));
            bytes.extend_from_slice(&noop(8196));
            std::fs::write(wal.join(seg_name(1)), &bytes).expect("write seg");
            assert!(
                !wal_covers_applied(dir.path(), 8196),
                "C11: stale linked pair past an invalid-kind barrier must not count"
            );
        }
        // C13: honest frames, torn garbage, 3 MiB of zeros, then
        // stale linked frames far past the tail-search window.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let wal = wal_dir(&dir);
            let mut bytes = Vec::new();
            for seq in 1..=8193u64 {
                bytes.extend_from_slice(&noop(seq));
            }
            bytes.extend_from_slice(&[0xFFu8; 100]);
            bytes.resize(bytes.len() + 3 * 1024 * 1024, 0);
            bytes.extend_from_slice(&noop(9000));
            bytes.extend_from_slice(&noop(9001));
            std::fs::write(wal.join(seg_name(1)), &bytes).expect("write seg");
            assert!(
                !wal_covers_applied(dir.path(), 9001),
                "C13: stale frames past a torn+zero barrier must not count"
            );
        }
        // F1 (review-heal-397-2a residual on #450): a torn,
        // bad-kind, or CRC-corrupt EARLIER (sealed) segment must
        // not prove coverage via its header tip — the real
        // `Wal::open` refuses a sealed segment that is not a clean
        // sequence of valid frames (zero tail allowed).
        // Torn earlier segment.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let wal = wal_dir(&dir);
            let mut b1 = noop(1);
            b1.extend_from_slice(&noop(2));
            b1.extend_from_slice(&[0xFFu8; 8]);
            std::fs::write(wal.join(seg_name(1)), &b1).expect("write seg1");
            let mut b3 = noop(3);
            b3.extend_from_slice(&noop(4));
            std::fs::write(wal.join(seg_name(3)), &b3).expect("write seg3");
            assert!(
                !wal_covers_applied(dir.path(), 4),
                "F1: torn sealed segment must not prove coverage"
            );
            assert!(
                !wal_covers_applied(dir.path(), 2),
                "F1: torn sealed segment proves nothing"
            );
        }
        // Bad-kind frame inside an earlier segment.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let wal = wal_dir(&dir);
            let mut b1 = noop(1);
            b1.extend_from_slice(&bad_kind(2));
            std::fs::write(wal.join(seg_name(1)), &b1).expect("write seg1");
            std::fs::write(wal.join(seg_name(3)), noop(3)).expect("write seg3");
            assert!(
                !wal_covers_applied(dir.path(), 3),
                "F1: bad-kind sealed frame must not prove coverage"
            );
        }
        // CRC-corrupt frame inside an earlier segment (header
        // fields intact, body byte flipped).
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let wal = wal_dir(&dir);
            let mut corrupt2 = noop(2);
            corrupt2[8] ^= 0xFF; // first body byte (term): CRC breaks
            let mut b1 = noop(1);
            b1.extend_from_slice(&corrupt2);
            std::fs::write(wal.join(seg_name(1)), &b1).expect("write seg1");
            std::fs::write(wal.join(seg_name(3)), noop(3)).expect("write seg3");
            assert!(
                !wal_covers_applied(dir.path(), 3),
                "F1: CRC-corrupt sealed frame must not prove coverage"
            );
        }
        // S14/S15 (review-heal-397-2a-r2 residual on #450): a
        // CRC-corrupt or bad-kind frame in the ACTIVE (last) segment
        // BEFORE `applied`, followed by valid frames, must not prove
        // coverage — `scan_segment` stops at the bad frame, so the
        // real WAL tip never reaches `applied`. Visible consequence:
        // `cut_floor` would return `applied` (boot/heal cut allowed)
        // instead of `u64::MAX` (no cut; legacy recovery owns it).
        for barrier in ["crc", "bad_kind", "decode"] {
            let dir = tempfile::tempdir().expect("tempdir");
            let wal = wal_dir(&dir);
            let bad2 = if barrier == "crc" {
                let mut b = noop(2);
                b[8] ^= 0xFF; // first body byte (term): CRC breaks
                b
            } else if barrier == "decode" {
                // CRC-valid TERM_START frame with a short payload:
                // `decode_payload` fails, so `scan_segment` stops.
                frame(2, crate::repl::record::KIND_TERM_START | 0xC0, &[1, 2])
            } else {
                bad_kind(2)
            };
            let mut bytes = noop(1);
            bytes.extend_from_slice(&bad2);
            bytes.extend_from_slice(&noop(3));
            bytes.extend_from_slice(&noop(4));
            std::fs::write(wal.join(seg_name(1)), &bytes).expect("write seg");
            assert!(
                wal_covers_applied(dir.path(), 1),
                "S14/S15 control ({barrier}): valid frame 1 covers applied=1"
            );
            assert!(
                !wal_covers_applied(dir.path(), 4),
                "S14/S15 ({barrier}): bad frame before applied must not \
                 prove coverage past the real WAL tip"
            );
            assert_eq!(
                cut_floor(0, 4, wal_covers_applied(dir.path(), 4)),
                u64::MAX,
                "S14/S15 ({barrier}): uncovered applied must block the cut"
            );
        }
        // Seq-0 segment (probe X01): frames 0,1,2 in a segment named
        // for seq 0. `scan_segment` stops at the seq-0 frame, so
        // coverage to applied=2 must not be claimed.
        {
            let dir = tempfile::tempdir().expect("tempdir");
            let wal = wal_dir(&dir);
            let mut bytes = noop(0);
            bytes.extend_from_slice(&noop(1));
            bytes.extend_from_slice(&noop(2));
            std::fs::write(wal.join(seg_name(0)), &bytes).expect("write seg0");
            assert!(
                !wal_covers_applied(dir.path(), 2),
                "seq-0 frame must not prove coverage"
            );
        }
    }

    /// F1 (review-walcover-450): a production-legal v3 `Append`
    /// frame larger than the old 4 MiB candidate cap, sitting
    /// before `applied`, must still prove coverage — real
    /// `Wal::open` indexes it (no Append size cap). The same frame
    /// with a flipped payload byte must not prove coverage.
    #[test]
    fn wal_covers_applied_proves_legal_overcap_frame() {
        fn frame(seq: u64, kind: u8, payload: &[u8]) -> Vec<u8> {
            let mut body = Vec::new();
            body.extend_from_slice(&1u64.to_le_bytes());
            body.extend_from_slice(&7u64.to_le_bytes());
            body.extend_from_slice(&seq.to_le_bytes());
            body.push(kind);
            body.extend_from_slice(payload);
            let mut out = Vec::new();
            out.extend_from_slice(&((body.len() + 4) as u32).to_le_bytes());
            out.extend_from_slice(&crc32c(&body).to_le_bytes());
            out.extend_from_slice(&body);
            out
        }
        fn noop2(seq: u64) -> Vec<u8> {
            frame(seq, crate::repl::record::KIND_NOOP | 0xC0, &[])
        }
        fn append_frame(seq: u64, payload_bytes: usize) -> Vec<u8> {
            use crate::repl::record::{encode_payload, kind_byte_of, RecordKind};
            use crate::types::{ColumnData, Date};
            let kind = RecordKind::Append {
                table: "t".into(),
                date: Date::parse("2026.12.12").expect("date"),
                start_row: 0,
                columns: vec![ColumnData::Long(vec![
                    0x3333_3333_3333_3333;
                    payload_bytes / 8
                ])],
            };
            let payload = encode_payload(&kind).expect("encode append");
            frame(seq, kind_byte_of(&kind) | 0xC0, &payload)
        }
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = dir.path().join("wal");
        std::fs::create_dir_all(&wal).expect("mkdir wal");
        let big = append_frame(2, 4 * 1024 * 1024);
        assert!(big.len() > 4 * 1024 * 1024, "fixture exceeds the old cap");
        let mut bytes = noop2(1);
        bytes.extend_from_slice(&big);
        bytes.extend_from_slice(&noop2(3));
        bytes.extend_from_slice(&noop2(4));
        std::fs::write(wal.join("00000000000000000001.seg"), &bytes).expect("write seg");
        assert!(
            wal_covers_applied(dir.path(), 4),
            "legal >4 MiB frame before applied must prove coverage"
        );
        assert_eq!(
            cut_floor(0, 4, wal_covers_applied(dir.path(), 4)),
            4,
            "legal over-cap coverage must allow the cut floor"
        );
        assert!(
            wal_covers_applied(dir.path(), 2),
            "legal >4 MiB frame at applied must prove coverage"
        );
        // Corrupt twin: one flipped payload byte in the big frame.
        let mut bad = append_frame(2, 4 * 1024 * 1024);
        bad[40] ^= 0xFF;
        let mut bytes = noop2(1);
        bytes.extend_from_slice(&bad);
        bytes.extend_from_slice(&noop2(3));
        bytes.extend_from_slice(&noop2(4));
        std::fs::write(wal.join("00000000000000000001.seg"), &bytes).expect("rewrite seg");
        assert!(
            !wal_covers_applied(dir.path(), 4),
            "CRC-corrupt >4 MiB frame before applied must not prove coverage"
        );
    }

    /// Frame v3 gate (#405, #451 class): a CRC-valid pre-v3 frame
    /// must never count as boot coverage — in the Phase A walk
    /// (long form, `len >= 29`, flag clear) nor in the Phase B
    /// tail search (a frame forged so the v3 seq offset carries
    /// the wanted seq). `false` is the safe answer: no boot cut,
    /// and the real WAL open hard-errors on the pre-v3 frame.
    #[test]
    fn wal_covers_applied_refuses_pre_v3_frames() {
        let frame_v3 = |seq: u64| -> Vec<u8> {
            let mut body = Vec::new();
            body.extend_from_slice(&1u64.to_le_bytes()); // term
            body.extend_from_slice(&7u64.to_le_bytes()); // leader
            body.extend_from_slice(&seq.to_le_bytes());
            body.push(0xC1); // KIND_NOOP with v2+v3 flags (empty NOOP payload)
            let mut out = Vec::new();
            out.extend_from_slice(&((body.len() + 4) as u32).to_le_bytes());
            out.extend_from_slice(&crc32c(&body).to_le_bytes());
            out.extend_from_slice(&body);
            out
        };
        // CRC-valid LONG pre-v3 (v2) frame: term + seq + kind|0x80
        // + 12 payload bytes, so `len` = 33 - 4 = 29+ passes the
        // length gate and only the flag gate can refuse it. The
        // byte at wire offset 32 is payload[7] = 0 (flag clear).
        let frame_v2_long = |seq: u64| -> Vec<u8> {
            let mut body = Vec::new();
            body.extend_from_slice(&1u64.to_le_bytes()); // term
            body.extend_from_slice(&seq.to_le_bytes());
            body.push(0x80); // kind with v2 flag only
            body.extend_from_slice(&[0u8; 12]);
            let mut out = Vec::new();
            out.extend_from_slice(&((body.len() + 4) as u32).to_le_bytes());
            out.extend_from_slice(&crc32c(&body).to_le_bytes());
            out.extend_from_slice(&body);
            out
        };
        // Phase A: single pre-v3 long frame at seq 5.
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = dir.path().join("wal");
        std::fs::create_dir_all(&wal).expect("mkdir wal");
        std::fs::write(wal.join("00000000000000000005.seg"), frame_v2_long(5))
            .expect("write v2 seg");
        assert!(
            !wal_covers_applied(dir.path(), 5),
            "CRC-valid pre-v3 long frame is not coverage (phase A)"
        );
        // Positive control: the same slot with a v3 frame covers.
        std::fs::write(wal.join("00000000000000000005.seg"), frame_v3(5)).expect("rewrite v3 seg");
        assert!(
            wal_covers_applied(dir.path(), 5),
            "v3 frame at seq 5 covers (phase A control)"
        );
        // Phase B: exhaust the 8192-frame walk budget with v3
        // frames 1..=8192, then a forged long frame at seq 8193:
        // the v3 seq offset (wire 24..32) reads 8193, the CRC is
        // valid, `len` is in range and the predecessor chain links
        // — everything Phase B checks EXCEPT the v3 flag on the
        // kind byte at wire offset 32 (0x80: v2 flag only).
        let dir2 = tempfile::tempdir().expect("tempdir");
        let wal2 = dir2.path().join("wal");
        std::fs::create_dir_all(&wal2).expect("mkdir wal2");
        let mut many = Vec::new();
        for seq in 1..=8192u64 {
            many.extend_from_slice(&frame_v3(seq));
        }
        let forged = {
            let mut body = Vec::new();
            body.extend_from_slice(&1u64.to_le_bytes()); // term
            body.extend_from_slice(&7u64.to_le_bytes()); // leader slot
            body.extend_from_slice(&8193u64.to_le_bytes()); // seq at v3 offset
            body.push(0x80); // kind, v2 flag only (v3 flag clear)
            body.extend_from_slice(&[0u8; 4]);
            let mut out = Vec::new();
            out.extend_from_slice(&((body.len() + 4) as u32).to_le_bytes());
            out.extend_from_slice(&crc32c(&body).to_le_bytes());
            out.extend_from_slice(&body);
            out
        };
        // Sanity on the forgery shape: v3 seq offset reads 8193,
        // wire offset 32 (the v3 flag byte position) is clear.
        assert_eq!(
            u64::from_le_bytes(forged[24..32].try_into().expect("seq bytes")),
            8193
        );
        assert_eq!(forged[32] & 0x40, 0, "forged frame lacks the v3 flag");
        many.extend_from_slice(&forged);
        std::fs::write(wal2.join("00000000000000000001.seg"), &many).expect("write forged seg");
        assert!(
            !wal_covers_applied(dir2.path(), 8193),
            "CRC-valid pre-v3 frame forged at the v3 seq offset is not coverage (phase B)"
        );
        assert!(
            wal_covers_applied(dir2.path(), 8192),
            "v3 tip at 8192 still covers (phase B control)"
        );
    }

    /// §5.2 step 6: the WAL-scan definition of `certified_global`
    /// (largest S such that every record <= S touching a partition
    /// has seq <= that partition's manifest lsn) and the
    /// min-over-lsns computation agree on the experiment-A/B/C
    /// fixture shapes when the WAL covers from its first seq.
    #[test]
    fn certified_global_scan_and_min_agree() {
        // (seq, partition-piece touch set) fixtures.
        let scan_certified = |pieces: &[(u64, usize)], lsns: &[u64], applied: u64| -> u64 {
            let mut s = applied;
            for &(seq, part) in pieces {
                if seq > lsns[part] && seq <= s {
                    s = seq - 1;
                }
            }
            s
        };
        // A (author fixture): applied=2 durable, synced=5; pieces
        // at 3,4,5 touch partition 0 whose manifest lsn=5 (the
        // checkpoint certified the acked tx rows), partition 1
        // untouched above 2 with lsn=5 too -> certified 5.
        // S1 (forged pair): same watermarks, but the manifest
        // certifies only seq<=2 for partition 0 -> certified 2,
        // indistinguishable by watermark pair, separated by the
        // manifest. C (power-loss): partition 1 lags at lsn=3.
        for (pieces, lsns, applied, want) in [
            (
                vec![(1, 0), (2, 0), (3, 0), (4, 0), (5, 0), (6, 0)],
                vec![5u64, 5],
                6u64,
                5u64,
            ),
            (
                vec![(1, 0), (2, 0), (3, 0), (4, 0), (5, 0)],
                vec![2u64, 5],
                5u64,
                2u64,
            ),
            (
                vec![(1, 0), (2, 1), (3, 1), (4, 0), (4, 1), (5, 1)],
                vec![5u64, 3],
                5u64,
                3u64,
            ),
            // Partition created after S contributes no pieces <= S:
            // its lsn=0 must not drag the bound below 4.
            (
                vec![(1, 0), (2, 0), (3, 0), (4, 0), (9, 1)],
                vec![4u64, 0],
                4u64,
                4u64,
            ),
        ] {
            let scanned = scan_certified(&pieces, &lsns, applied);
            assert_eq!(scanned, want, "scan definition");
            assert_eq!(
                certified_global(&lsns, &pieces, applied),
                want,
                "min-over-lsns lowered by the first unreflected piece agrees with the scan"
            );
        }
        assert_eq!(certified_global(&[], &[], 7), 7, "empty set is vacuous");
        assert_eq!(certified_global(&[9], &[], 7), 7, "capped at applied");
        // The min-over-lsns floor heal can compute without a piece
        // scan is a conservative lower bound of the scan value.
        assert_eq!(certified_global_floor(&[5, 5], 6), 5);
        assert_eq!(certified_global_floor(&[2, 5], 5), 2);
        assert_eq!(certified_global_floor(&[5, 3], 5), 3);
        assert_eq!(certified_global_floor(&[], 7), 7, "empty set is vacuous");
        assert_eq!(certified_global_floor(&[9], 7), 7, "capped at applied");
    }

    /// §5.2 step 4: a read-only view reconstructs overlays from the
    /// manifest's recorded pointer bytes and ignores newer
    /// on-disk pointer files entirely.
    #[test]
    fn read_only_view_reconstructs_certified_overlay() {
        let dir = tempfile::tempdir().expect("tempdir");
        let part_root = dir.path().join("2026.12.11").join("trades");
        std::fs::create_dir_all(&part_root).expect("mkdir");
        let schema_bytes =
            b"ESUYO-FORMAT-9-REQUIRES-V9-OR-NEWER\n#table 7\n#version 1\npx:float#1\n";
        std::fs::write(part_root.join(".schema"), schema_bytes).expect("write schema");
        // Certified bitmap: row 1 of 3 deleted (txid 7).
        let bitmap = vec![0b010u8];
        std::fs::write(
            part_root.join(crate::partition::deleted_bitmap_file_name(7)),
            &bitmap,
        )
        .expect("write bitmap");
        let ptr = crate::partition::DeletedPointer {
            txid: 7,
            gen_name: "-".to_string(),
            layout: Default::default(),
            snapshot_end: 3,
            deleted_count: 1,
            bitmap_len: 1,
            crc32c: crate::partition::crc32c_fast(&bitmap),
            seq: 0,
        };
        let manifest_with = |deleted: Option<crate::manifest::ManifestOverlay>| {
            crate::manifest::PartitionManifest {
                table: "trades".to_string(),
                table_id: 7,
                lineage: String::new(),
                name_epoch_seq: 1,
                disk_format: crate::types::DISK_FORMAT_VERSION,
                date: crate::types::Date::parse("2026.12.11").expect("date"),
                lsn: 3,
                lsn_term: 1,
                state: ManifestState::Live,
                generation: None,
                schema_version: 1,
                schema_crc: crc32c(schema_bytes),
                cluster_col: None,
                attrs_crc: crate::partition::crc32c_fast(
                    crate::attributes::format_attrs_full(
                        &Default::default(),
                        &Default::default(),
                        None,
                    )
                    .as_bytes(),
                ),
                layout: Default::default(),
                rows: 3,
                closed: false,
                sym_len: 0,
                sym_crc: 0,
                sorted_attrs: Default::default(),
                grouped_attrs: Default::default(),
                columns: Vec::new(),
                deleted,
                updated: None,
            }
        };
        let overlay = crate::manifest::ManifestOverlay {
            txid: 7,
            gen_name: "-".to_string(),
            snapshot_end: 3,
            pointer_bytes: ptr.to_line().into_bytes(),
            payload_len: 1,
            payload_crc: crate::partition::crc32c_fast(&bitmap),
        };
        manifest_with(Some(overlay))
            .write_atomic(&part_root)
            .expect("write manifest");
        // On-disk pointer is NEWER/uncertified: whole-partition
        // delete by txid 99. The read-only view must ignore it.
        let rogue = crate::partition::DeletedPointer::for_whole_partition(
            99,
            "-".to_string(),
            Default::default(),
            3,
        );
        rogue.write_atomic(&part_root).expect("write rogue pointer");

        let view = read_only_manifest_view(&part_root, &part_root, &[])
            .expect("view call")
            .expect("certified view exists");
        assert_eq!(view.rows, 3);
        let deleted = view.deleted.expect("certified overlay reconstructed");
        assert_eq!(
            deleted.txid, 7,
            "manifest overlay wins over on-disk pointer"
        );
        assert!(deleted.is_deleted(1), "certified tombstone bit");
        assert!(!deleted.is_deleted(0), "row 0 live in certified overlay");
        assert!(view.updated.is_none());

        // Manifest certifies NO overlay: on-disk pointer ignored.
        manifest_with(None)
            .write_atomic(&part_root)
            .expect("rewrite manifest without overlay");
        let view = read_only_manifest_view(&part_root, &part_root, &[])
            .expect("view call")
            .expect("view without overlay");
        assert!(
            view.deleted.is_none(),
            "no certified overlay -> no tombstones, rogue pointer ignored"
        );

        // #459: a strict manifest whose certified bitmap payload is
        // missing must refuse loudly, never fall back to the rogue
        // on-disk pointer (txid 99 above is still in place).
        manifest_with(Some(crate::manifest::ManifestOverlay {
            txid: 7,
            gen_name: "-".to_string(),
            snapshot_end: 3,
            pointer_bytes: ptr.to_line().into_bytes(),
            payload_len: 1,
            payload_crc: crate::partition::crc32c_fast(&bitmap),
        }))
        .write_atomic(&part_root)
        .expect("rewrite manifest with overlay");
        std::fs::remove_file(part_root.join(crate::partition::deleted_bitmap_file_name(7)))
            .expect("remove certified bitmap");
        let refused = read_only_manifest_view(&part_root, &part_root, &[]);
        assert!(
            refused.is_err(),
            "missing certified payload must refuse, got Ok(Some={})",
            matches!(refused, Ok(Some(_)))
        );
        eprintln!("read_only_view_reconstructs_certified_overlay cases examined: N=3");
    }
}
