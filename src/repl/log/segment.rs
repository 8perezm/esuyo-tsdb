use super::*;

/// Arm a fault at one of the segment-creation stages (debug builds only).
#[cfg(any(test, debug_assertions))]
#[doc(hidden)]
pub fn set_segment_fault(stage: u8) {
    fault::arm(stage);
}
/// Remove an armed segment fault (debug builds only).
#[cfg(any(test, debug_assertions))]
#[doc(hidden)]
pub fn clear_segment_fault() {
    fault::disarm();
}
/// Number of times an armed fault fired (debug builds only).
#[cfg(any(test, debug_assertions))]
#[doc(hidden)]
pub fn segment_fault_hits() -> u64 {
    fault::hits()
}

/// Count of failed segment preallocations since process start. A failure
/// is never fatal now: appends fall back to the old grow-on-write path,
/// but operators need to see that the fast path is disabled.
static PREALLOC_WARNINGS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

pub(super) fn note_prealloc_failure() {
    PREALLOC_WARNINGS.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
}

/// Total failed preallocations in this process (metric backend).
pub fn prealloc_warn_count() -> u64 {
    PREALLOC_WARNINGS.load(std::sync::atomic::Ordering::SeqCst)
}

/// Grow a WAL segment to its full configured size with *real* zero writes
/// before it is used. On ext4 a fallocate'd range is an unwritten extent:
/// the first write to each block still updates extent metadata, which would
/// put the size/extent update back on the commit's fsync path. Writing zeros
/// in place allocates and initialises the extents once, up front; from then
/// on appends are in-place overwrites and a commit only needs `fdatasync`.
/// A file that is already full size needs no work (also after a torn-tail
/// truncation followed by a restart).
#[cfg(target_os = "linux")]
pub(super) fn preallocate_segment(
    file: &File,
    logical_len: u64,
    segment_bytes: u64,
) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;

    if logical_len >= segment_bytes || file.metadata()?.len() >= segment_bytes {
        return Ok(());
    }
    // 8 MiB logical chunks: same total work as one big write, but
    // no huge kernel write and a bounded per-chunk fault-injection
    // point (F7/F8). The zeros come from a static buffer, NOT an
    // 8 MiB heap allocation per call: the background standby fill
    // holds this buffer across its whole sync_all, so every segment
    // rotation spiked live heap by 8 MiB (even for a 256 KiB
    // segment) for as long as the fill took — pure overhead, and it
    // made retained-memory measurement depend on fill timing (#335).
    static ZEROS: [u8; 64 * 1024] = [0u8; 64 * 1024];
    const CHUNK: u64 = 8 * 1024 * 1024;
    let mut at = logical_len;
    while at < segment_bytes {
        #[cfg(any(test, debug_assertions))]
        fault::check(2)?;
        let chunk_end = (at + CHUNK).min(segment_bytes);
        while at < chunk_end {
            let n = (chunk_end - at).min(ZEROS.len() as u64) as usize;
            file.write_all_at(&ZEROS[..n], at)?;
            at += n as u64;
        }
    }
    // One full fsync per segment, not per commit.
    file.sync_all()
}

#[cfg(not(target_os = "linux"))]
pub(super) fn preallocate_segment(
    _file: &File,
    _logical_len: u64,
    _segment_bytes: u64,
) -> std::io::Result<()> {
    Ok(())
}

/// Remove temporary segment files and `.seg` files that are not in the
/// in-memory segment map. Returns true if anything was removed (caller
/// must fsync the directory). This is what makes it safe to clear a
/// sticky `broken` after a failed segment creation (F5).
pub(super) fn sweep_orphans(dir: &Path, segments: &BTreeMap<u64, SegmentInfo>) -> bool {
    let mut removed = false;
    let Ok(rd) = fs::read_dir(dir) else {
        return false;
    };
    for entry in rd.flatten() {
        let p = entry.path();
        let name = entry.file_name();
        let n = name.to_string_lossy();
        let is_tmp = n.starts_with(".wal-new-") && n.ends_with(".tmp");
        let is_orphan_seg = p.extension().map(|x| x == "seg").unwrap_or(false)
            && parse_segment_name(&n)
                .map(|first| !segments.contains_key(&first))
                .unwrap_or(false);
        if is_tmp || is_orphan_seg {
            match fs::remove_file(&p) {
                Ok(()) => removed = true,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(_) => {}
            }
        }
    }
    removed
}

/// Clear the bytes a failed append may have left at the logical tail.
/// On Linux the segment is already full size: truncating and
/// re-preallocating it during rollback would issue large writes that
/// can fail again under the very limit (EFBIG/ENOSPC) that caused the
/// append failure. Zeroing just the partial frame keeps the logical
/// end clean; bytes past an EFBIG limit were never written.
#[cfg(target_os = "linux")]
pub(super) fn rollback_tail(file: &File, start: u64, len: u64) -> std::io::Result<()> {
    use std::os::unix::fs::FileExt;
    let zeros = [0u8; 4096];
    let mut at = start;
    let end = start.saturating_add(len);
    while at < end {
        let n = (end - at).min(zeros.len() as u64) as usize;
        match file.write_all_at(&zeros[..n], at) {
            Ok(()) => at += n as u64,
            Err(e) if e.raw_os_error() == Some(libc::EFBIG) => return Ok(()),
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[derive(Debug, Clone)]
pub(super) struct SegmentInfo {
    pub(super) first_seq: u64,
    pub(super) path: PathBuf,
    pub(super) file_len: u64,
    pub(super) last_seq: u64, // 0 when empty
}

pub(super) fn segment_name(first_seq: u64) -> String {
    format!("{first_seq:020}.seg")
}

pub(super) fn parse_segment_name(name: &str) -> Option<u64> {
    let stem = name.strip_suffix(".seg")?;
    if stem.len() != 20 || !stem.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    stem.parse().ok()
}

pub(super) struct Scanned {
    /// `(seq, entry)` of every valid frame, in seq order.
    pub(super) records_index: Vec<(u64, IndexEntry)>,
    pub(super) valid_len: u64,
    pub(super) last_seq: u64,
}

pub(super) fn scan_segment(
    path: &Path,
    first_seq: u64,
    is_last: bool,
    truncate_torn: bool,
) -> Result<Scanned> {
    let bytes = fs::read(path)?;
    let mut index: Vec<(u64, IndexEntry)> = Vec::new();
    let mut off: usize = 0;
    let mut last_seq = 0u64;
    let mut torn_at: Option<usize> = None;
    while off < bytes.len() {
        let start = off;
        if bytes.len() - off < 4 {
            torn_at = Some(start);
            break;
        }
        let len = u32::from_le_bytes([bytes[off], bytes[off + 1], bytes[off + 2], bytes[off + 3]])
            as usize;
        // len = crc(4)+term(8)+leader(8)+seq(8)+kind(1)+payload (v3)
        if !(FRAME_V3_MIN_BODY..=512 * 1024 * 1024).contains(&len) {
            // A short (21..29) frame whose CRC validates over its
            // body is a complete pre-v3 frame (e.g. a v2 WAL of only
            // Noop frames), not a torn write: hard error in EVERY
            // segment, never a torn tail that open would truncate
            // (issue #405 leader note 1). Zero-filled preallocation
            // tails (len 0) and CRC-invalid short bytes stay torn.
            if (21..FRAME_V3_MIN_BODY).contains(&len)
                && bytes.len() - off - 4 >= len
                && bytes.len() - off >= 8
            {
                let crc_stored = u32::from_le_bytes([
                    bytes[off + 4],
                    bytes[off + 5],
                    bytes[off + 6],
                    bytes[off + 7],
                ]);
                if crc32c(&bytes[off + 8..off + 4 + len]) == crc_stored {
                    return Err(corrupt(format!(
                        "segment {} at offset {start}: CRC-valid pre-v3 frame (len {len} < {FRAME_V3_MIN_BODY}); old WAL format refused, segment left intact",
                        path.display()
                    )));
                }
            }
            torn_at = Some(start);
            break;
        }
        if bytes.len() - off - 4 < len {
            torn_at = Some(start);
            break;
        }
        let crc_stored = u32::from_le_bytes([
            bytes[off + 4],
            bytes[off + 5],
            bytes[off + 6],
            bytes[off + 7],
        ]);
        let body = &bytes[off + 8..off + 4 + len];
        if crc32c(body) != crc_stored {
            torn_at = Some(start);
            break;
        }
        let term = u64::from_le_bytes(body[0..8].try_into().unwrap_or([0; 8]));
        let leader = u64::from_le_bytes(body[8..16].try_into().unwrap_or([0; 8]));
        let seq = u64::from_le_bytes(body[16..24].try_into().unwrap_or([0; 8]));
        let kind_byte = body[24];
        if kind_byte & FRAME_VERSION_V3_FLAG == 0 {
            // CRC-valid pre-v3 frame (the CRC check above passed):
            // a good CRC is not a torn write. Hard error in every
            // segment — never a torn tail open would truncate, and
            // never a guessed leader from a side map (#405).
            return Err(corrupt(format!(
                "segment {} seq {seq}: CRC-valid pre-v3 frame without leader flag; old WAL format refused, segment left intact",
                path.display()
            )));
        }
        let payload = &body[25..];
        // Validate payload now so corrupt sealed segments fail at open.
        if let Err(e) = decode_payload(kind_byte, payload) {
            torn_at = Some(start);
            if !is_last {
                return Err(corrupt(format!(
                    "segment {} seq {seq}: {e}",
                    path.display()
                )));
            }
            break;
        }
        if seq == 0 {
            torn_at = Some(start);
            break;
        }
        // Segment identity: first record seq must equal file first_seq.
        if index.is_empty() && seq != first_seq {
            return Err(corrupt(format!(
                "segment {} starts at seq {seq}, expected {first_seq}",
                path.display()
            )));
        }
        if let Some(&(prev, _)) = index.last() {
            if seq != prev + 1 {
                return Err(corrupt(format!(
                    "segment {} seq gap: {prev} then {seq}",
                    path.display()
                )));
            }
        }
        index.push((
            seq,
            IndexEntry {
                term,
                leader,
                segment_first: first_seq,
                offset: start as u64,
                total_len: (4 + len) as u64,
            },
        ));
        last_seq = seq;
        off += 4 + len;
    }
    if let Some(at) = torn_at {
        // A preallocated segment has a zero-filled tail past its logical
        // end. That is a valid end of records, not corruption, even for a
        // sealed segment; any nonzero torn bytes are still corruption.
        let zero_tail = bytes[at..].iter().all(|&b| b == 0);
        if !is_last && !zero_tail {
            return Err(corrupt(format!(
                "segment {} corrupt/torn at offset {at} (sealed segment)",
                path.display()
            )));
        }
        if truncate_torn && !zero_tail {
            let f = OpenOptions::new().write(true).open(path)?;
            f.set_len(at as u64)?;
            f.sync_all()?;
        }
        return Ok(Scanned {
            records_index: index,
            valid_len: at as u64,
            last_seq,
        });
    }
    Ok(Scanned {
        records_index: index,
        valid_len: bytes.len() as u64,
        last_seq,
    })
}

/// Read-only scan of a WAL directory: returns every complete,
/// CRC-valid frame in segment/seq order, stopping at the first torn or
/// invalid frame (a crash tail is not corruption). Never opens a
/// writer, truncates anything, or spawns a flusher — safe for offline
/// `admin verify-data` on a directory that may not boot.
pub fn scan_wal_dir_read_only(dir: &Path) -> Result<Vec<LogRecord>> {
    let mut segments: Vec<(u64, PathBuf)> = Vec::new();
    let rd = match fs::read_dir(dir) {
        Ok(rd) => rd,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(Error::Io(e)),
    };
    for entry in rd.flatten() {
        let Some(name) = entry.file_name().to_str().map(str::to_string) else {
            continue;
        };
        if let Some(first) = parse_segment_name(&name) {
            segments.push((first, entry.path()));
        }
    }
    segments.sort_by_key(|(first, _)| *first);
    let mut out = Vec::new();
    for (_first, path) in segments {
        let bytes = match fs::read(&path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(Error::Io(e)),
        };
        let mut off = 0usize;
        while bytes.len().saturating_sub(off) >= 4 {
            let len =
                u32::from_le_bytes([bytes[off], bytes[off + 1], bytes[off + 2], bytes[off + 3]])
                    as usize;
            if !(FRAME_V3_MIN_BODY..=512 * 1024 * 1024).contains(&len) {
                // CRC-valid short frame = complete pre-v3 frame:
                // hard error here too (never silently stop as torn).
                if (21..FRAME_V3_MIN_BODY).contains(&len)
                    && bytes.len().saturating_sub(off) >= 4 + len
                {
                    let crc_stored = u32::from_le_bytes([
                        bytes[off + 4],
                        bytes[off + 5],
                        bytes[off + 6],
                        bytes[off + 7],
                    ]);
                    if crc32c(&bytes[off + 8..off + 4 + len]) == crc_stored {
                        return Err(corrupt(format!(
                            "segment {} at offset {off}: CRC-valid pre-v3 frame (len {len}); old WAL format refused",
                            path.display()
                        )));
                    }
                }
                break;
            }
            let total = 4 + len;
            if bytes.len() - off < total {
                break;
            }
            let frame = &bytes[off..off + total];
            match decode_frame_bytes(frame) {
                Ok(Some(rec)) => out.push(rec),
                Err(e) if e.to_string().contains("not v3") => return Err(e),
                _ => break,
            }
            off += total;
        }
    }
    Ok(out)
}
