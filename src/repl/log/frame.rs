use super::*;

// --- CRC32C (Castagnoli, reflected, poly 0x82F63B78) -------------------
const fn build_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = i as u32;
        let mut j = 0;
        while j < 8 {
            if crc & 1 != 0 {
                crc = (crc >> 1) ^ 0x82F6_3B78;
            } else {
                crc >>= 1;
            }
            j += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}
pub(super) static CRC_TABLE: [u32; 256] = build_table();

/// Slicing-by-8 tables derived from [`CRC_TABLE`]: `CRC_TABLES[k+1][i]`
/// is the effect of pushing byte `i` through `k + 1` additional
/// zero-shift steps, so eight data bytes can be folded into the CRC
/// with eight lookups instead of a byte-at-a-time loop. Startup scans
/// CRC every WAL frame, so this is several times faster on the
/// multi-gigabyte restart path; the byte loop remains for the tail.
const fn build_crc_tables() -> [[u32; 256]; 8] {
    let mut tables = [[0u32; 256]; 8];
    let mut i = 0usize;
    while i < 256 {
        tables[0][i] = CRC_TABLE[i];
        let mut j = 1usize;
        while j < 8 {
            let prev = tables[j - 1][i];
            tables[j][i] = CRC_TABLE[(prev & 0xFF) as usize] ^ (prev >> 8);
            j += 1;
        }
        i += 1;
    }
    tables
}
static CRC_TABLES: [[u32; 256]; 8] = build_crc_tables();

pub fn crc32c(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    let (chunks, remainder) = data.as_chunks::<8>();
    for chunk in chunks {
        // Reflected CRC: the next eight bytes XOR into the low word,
        // then each table folds one byte lane of the combined value.
        let x = crc ^ u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
        let y = u32::from_le_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]);
        crc = CRC_TABLES[7][(x & 0xFF) as usize]
            ^ CRC_TABLES[6][((x >> 8) & 0xFF) as usize]
            ^ CRC_TABLES[5][((x >> 16) & 0xFF) as usize]
            ^ CRC_TABLES[4][((x >> 24) & 0xFF) as usize]
            ^ CRC_TABLES[3][(y & 0xFF) as usize]
            ^ CRC_TABLES[2][((y >> 8) & 0xFF) as usize]
            ^ CRC_TABLES[1][((y >> 16) & 0xFF) as usize]
            ^ CRC_TABLES[0][((y >> 24) & 0xFF) as usize];
    }
    for &b in remainder {
        let idx = ((crc ^ u32::from(b)) & 0xFF) as usize;
        crc = CRC_TABLE[idx] ^ (crc >> 8);
    }
    crc ^ 0xFFFF_FFFF
}

/// Bit 7 of the frame kind byte: set on every format-version-2 frame.
pub const FRAME_VERSION_V2_FLAG: u8 = 0x80;
/// Bit 6 of the frame kind byte: set on every format-version-3 frame
/// (issue #405; the frame carries the proposing `leader` u64).
/// Decoders refuse frames without this bit.
pub const FRAME_VERSION_V3_FLAG: u8 = 0x40;
/// Smallest valid v3 frame body (`len` field): crc+term+leader+seq+kind.
pub(super) const FRAME_V3_MIN_BODY: usize = 29;
/// Smallest valid v3 frame on the wire (`len` field included).
const FRAME_V3_MIN_WIRE: usize = 33;

/// Durable WAL base (issue #405 step 2): the last seq no longer
/// retained, with the exact `(term, leader)` its frame carried, so
/// the base `LogId` is always reconstructible exactly — including
/// for a non-empty compacted WAL whose frame at `seq` is gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct WalBase {
    pub seq: u64,
    pub term: u64,
    pub leader: u64,
    /// `resetting` while a `reset_to` advance is in flight: the
    /// header rename is the commit point, so a crash in that state
    /// completes the reset at open (sweep all segments, rewrite
    /// `live`) instead of resurrecting the pre-reset segments.
    pub resetting: bool,
}

impl WalBase {
    pub(super) fn serialize(&self) -> String {
        let mut body = format!(
            "# esuyo-wal-base v1\nbase_seq={}\nbase_term={}\nbase_leader={}\nstate={}\n",
            self.seq,
            self.term,
            self.leader,
            if self.resetting { "resetting" } else { "live" }
        );
        let crc = crc32c(body.as_bytes());
        body.push_str(&format!("crc={crc:08x}\n"));
        body
    }

    pub(super) fn parse(text: &str) -> Result<Self> {
        let bad = |what: &str| corrupt(format!("wal BASE header corrupt: {what}"));
        // The CRC line is last; everything before it is covered.
        let crc_at = text
            .rfind("\ncrc=")
            .map(|i| i + 1)
            .ok_or_else(|| bad("missing crc line"))?;
        let (body, crc_line) = text.split_at(crc_at);
        let crc_hex = crc_line
            .trim()
            .strip_prefix("crc=")
            .ok_or_else(|| bad("bad crc line"))?;
        if crc_hex.len() != 8 || !crc_hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(bad("bad crc value"));
        }
        let stored = u32::from_str_radix(crc_hex, 16).map_err(|_| bad("bad crc value"))?;
        if crc32c(body.as_bytes()) != stored {
            return Err(bad("crc mismatch"));
        }
        let mut lines = body.lines();
        if lines.next() != Some("# esuyo-wal-base v1") {
            return Err(bad("bad header line"));
        }
        let (mut seq, mut term, mut leader, mut resetting) = (None, None, None, None);
        for line in lines {
            let num = |v: &str| {
                v.trim()
                    .parse::<u64>()
                    .map_err(|_| bad("bad numeric field"))
            };
            match line.strip_prefix("base_seq=") {
                Some(v) if seq.is_none() => seq = Some(num(v)?),
                _ => match line.strip_prefix("base_term=") {
                    Some(v) if term.is_none() => term = Some(num(v)?),
                    _ => match line.strip_prefix("base_leader=") {
                        Some(v) if leader.is_none() => leader = Some(num(v)?),
                        _ => match line.strip_prefix("state=") {
                            Some("live") if resetting.is_none() => resetting = Some(false),
                            Some("resetting") if resetting.is_none() => resetting = Some(true),
                            _ => return Err(bad(&format!("unexpected line {line:?}"))),
                        },
                    },
                },
            }
        }
        Ok(WalBase {
            seq: seq.ok_or_else(|| bad("missing base_seq"))?,
            term: term.ok_or_else(|| bad("missing base_term"))?,
            leader: leader.ok_or_else(|| bad("missing base_leader"))?,
            resetting: resetting.ok_or_else(|| bad("missing state"))?,
        })
    }
}

/// Read the BASE header: `Ok(None)` when the file is absent (a new
/// wal dir), a loud corruption error when present but unreadable.
pub(crate) fn read_base_header(dir: &Path) -> Result<Option<WalBase>> {
    match fs::read_to_string(dir.join(WAL_BASE_FILE)) {
        Ok(text) => Ok(Some(WalBase::parse(&text)?)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// Publish a BASE header durably: staging write + fsync + rename +
/// directory fsync (manifest discipline). Deliberately NOT
/// `write_atomic_file`: its post-rename `UncertainPublish` wrapper
/// stringifies the io error and drops its kind, but the compaction
/// contract maps a directory-sync ENOSPC to disk-full (53100) — the
/// io error propagates here with its kind intact. Either on-disk
/// outcome of a failed post-rename sync is safe for every caller:
/// the new header may already be the directory entry (open sweeps
/// segments at/below it) or power loss reverts it (no segment has
/// been unlinked yet — the header always lands first).
pub(super) fn write_base_header(dir: &Path, base: WalBase) -> Result<()> {
    static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = COUNTER.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let tmp = dir.join(format!("BASE.tmp-{}-{n}", std::process::id()));
    let target = dir.join(WAL_BASE_FILE);
    let bytes = base.serialize();
    let staged = (|| -> std::io::Result<()> {
        let mut file = File::create(&tmp)?;
        file.write_all(bytes.as_bytes())?;
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp, &target)
    })();
    if let Err(e) = staged {
        let _ = fs::remove_file(&tmp);
        return Err(e.into());
    }
    crate::partition::sync_dir(dir)?;
    Ok(())
}

/// Write a `live` BASE header for a wal dir that has no writer of its
/// own (PITR opening an archived segment dir, test helpers writing
/// hand-built segment dirs). The caller owns deriving exact values;
/// this only publishes them durably.
pub(crate) fn write_live_base_header(dir: &Path, seq: u64, term: u64, leader: u64) -> Result<()> {
    write_base_header(
        dir,
        WalBase {
            seq,
            term,
            leader,
            resetting: false,
        },
    )
}

/// Checked frame-length field (audit F-13): `len` counts bytes
/// after the length prefix and must fit the `u32` wire field;
/// a body at or beyond 2^32 must error instead of truncating.
pub(super) fn checked_frame_len(body_len: usize) -> Result<u32> {
    let total = body_len
        .checked_add(4)
        .ok_or_else(|| corrupt("wal frame length overflow"))?;
    u32::try_from(total).map_err(|_| corrupt("wal frame length exceeds u32 range"))
}

pub(super) fn encode_frame(record: &LogRecord) -> Result<Vec<u8>> {
    let payload = encode_payload(&record.kind)?;
    let mut body = Vec::with_capacity(FRAME_V3_MIN_BODY + payload.len());
    body.extend_from_slice(&record.term.to_le_bytes());
    body.extend_from_slice(&record.leader.to_le_bytes());
    body.extend_from_slice(&record.seq.to_le_bytes());
    body.push(kind_byte_of(&record.kind) | FRAME_VERSION_V2_FLAG | FRAME_VERSION_V3_FLAG);
    body.extend_from_slice(&payload);
    let crc = crc32c(&body);
    let mut frame = Vec::with_capacity(8 + body.len());
    frame.extend_from_slice(&checked_frame_len(body.len())?.to_le_bytes());
    frame.extend_from_slice(&crc.to_le_bytes());
    frame.extend_from_slice(&body);
    Ok(frame)
}

/// Encode a record as a standalone WAL frame (transport use).
pub fn encode_frame_bytes(record: &LogRecord) -> Result<Vec<u8>> {
    encode_frame(record)
}

/// Decode a standalone WAL frame (transport use).
pub fn decode_frame_bytes(buf: &[u8]) -> Result<Option<LogRecord>> {
    decode_frame(buf)
}

/// Cheap structural validation of a stored frame: the length/CRC32C
/// checks `decode_frame` performs before decoding the payload. Raw
/// readers use it so a torn or bit-rotted frame (e.g. an indexed frame
/// whose bytes were damaged after a write failure) is refused here,
/// exactly as the old `read_at` + `decode_frame` path refused it,
/// instead of being shipped verbatim to a follower.
pub(super) fn raw_frame_structurally_valid(buf: &[u8]) -> bool {
    if buf.len() < FRAME_V3_MIN_WIRE {
        return false;
    }
    let len = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if buf.len() != 4 + len || len < FRAME_V3_MIN_BODY {
        return false;
    }
    // v3 only (issue #405): the kind byte at frame offset 32 must carry
    // the v3 flag; a pre-v3 frame is refused, never shipped.
    if buf[32] & FRAME_VERSION_V3_FLAG == 0 {
        return false;
    }
    let crc_stored = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]);
    crc32c(&buf[8..]) == crc_stored
}

pub(super) fn decode_frame(buf: &[u8]) -> Result<Option<LogRecord>> {
    if buf.len() < FRAME_V3_MIN_WIRE {
        return Err(corrupt("frame too short"));
    }
    let len = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if buf.len() != 4 + len {
        return Err(corrupt("frame length mismatch"));
    }
    if len < FRAME_V3_MIN_BODY {
        return Err(corrupt("frame body too short"));
    }
    let crc_stored = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]);
    let body = &buf[8..];
    if crc32c(body) != crc_stored {
        return Err(corrupt("frame crc mismatch"));
    }
    if body[24] & FRAME_VERSION_V3_FLAG == 0 {
        return Err(corrupt(
            "frame is not v3 (missing leader flag); old WAL format refused",
        ));
    }
    let term = u64::from_le_bytes(body[0..8].try_into().map_err(|_| corrupt("term bytes"))?);
    let leader = u64::from_le_bytes(
        body[8..16]
            .try_into()
            .map_err(|_| corrupt("leader bytes"))?,
    );
    let seq = u64::from_le_bytes(body[16..24].try_into().map_err(|_| corrupt("seq bytes"))?);
    let kind = decode_payload(body[24], &body[25..])?;
    Ok(Some(LogRecord::new_with_leader(seq, term, leader, kind)))
}
