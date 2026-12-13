//! Write-ahead log: segmented, CRC32C-framed, contiguous `seq` from 1.
//!
//! Frame: `[len u32 LE][crc32c u32 LE][term u64][seq u64][kind u8][payload]`
//! where `len` counts bytes after the length field and the CRC covers
//! `term..payload` (everything after the CRC field). Segments live in
//! `<wal_dir>/<first_seq:020>.seg` and rotate at `segment_bytes`.
//!
//! Frame format **version 2** (Phase 5b) sets bit 7 of the kind byte on
//! every frame written by this version; version-1 frames (bit 7 clear)
//! remain readable. The payload encoding is unchanged between versions
//! apart from the new `Batch` kind (7), which carries a whole statement
//! in one frame under one CRC (crash-atomic), with sub-entries encoded
//! as `[kind u8][len u32][payload]` (raw kind bytes, no version flag).
//!
//! `--wal-sync batch` is true group commit: the first committer that
//! finds no fsync in flight starts one immediately (no coalescing
//! delay); committers arriving while it runs wait on the wake condvar
//! for the *next* group and are released when their seq is synced.
//! Appends return only once their seq is durable.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use super::record::{decode_payload, encode_payload, kind_byte_of, LogRecord, RecordKind};
use crate::error::{Error, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WalSync {
    Always,
    Batch,
    None,
}
impl WalSync {
    pub fn parse(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "always" => Some(WalSync::Always),
            "batch" => Some(WalSync::Batch),
            "none" => Some(WalSync::None),
            _ => None,
        }
    }
    pub fn as_str(&self) -> &'static str {
        match self {
            WalSync::Always => "always",
            WalSync::Batch => "batch",
            WalSync::None => "none",
        }
    }
}

#[derive(Debug, Clone)]
pub struct WalConfig {
    pub segment_bytes: u64,
    pub sync: WalSync,
}
impl Default for WalConfig {
    fn default() -> Self {
        WalConfig {
            segment_bytes: 64 * 1024 * 1024,
            sync: WalSync::Batch,
        }
    }
}

fn corrupt(msg: impl Into<String>) -> Error {
    Error::CorruptLog(msg.into())
}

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
static CRC_TABLE: [u32; 256] = build_table();
pub fn crc32c(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &b in data {
        let idx = ((crc ^ u32::from(b)) & 0xFF) as usize;
        crc = CRC_TABLE[idx] ^ (crc >> 8);
    }
    crc ^ 0xFFFF_FFFF
}

#[derive(Debug, Clone)]
struct IndexEntry {
    term: u64,
    segment_first: u64,
    offset: u64,
    total_len: u64, // including 4-byte length prefix
}

#[derive(Debug, Clone)]
struct SegmentInfo {
    first_seq: u64,
    path: PathBuf,
    file_len: u64,
    last_seq: u64, // 0 when empty
}

struct WalInner {
    dir: PathBuf,
    config: WalConfig,
    index: BTreeMap<u64, IndexEntry>,
    segments: BTreeMap<u64, SegmentInfo>,
    writer: Option<File>,
    active_first: u64, // 0 = none open yet
    active_len: u64,
    first_seq: u64, // first retained seq; equals base+1 when empty/reset
    next_seq: u64,
    last_seq: u64,
    dirty: bool,
    dirty_seq: u64,
    synced_seq: u64,
    sync_in_flight: bool,
    /// First group-commit fsync failure, kept sticky until an explicit
    /// successful `sync()` (or disarming `fault_fsync`): committers
    /// waiting in `append` must fail loudly instead of being released
    /// as if durable, and `synced_seq` must not advance past the
    /// failed sync.
    sync_error: Option<String>,
    /// Bumped by truncate/reset so a concurrently finishing fsync does
    /// not advance `synced_seq` past a seq written after the truncation.
    sync_generation: u64,
    closed: bool,
    /// Test-only fault injection (see `Wal::set_fault_fsync`): when set,
    /// explicit `sync()` and Always-mode fsyncs fail, simulating the
    /// "fsyncgate" disk failure Raft mode must fail-stop on.
    fault_fsync: bool,
    /// Set when a partial `write_all` could not be rolled back at the
    /// segment tail: every further append fails until the WAL is
    /// truncated/reset or reopened (reopen truncates the torn tail).
    broken: Option<String>,
}

/// Bit 7 of the frame kind byte: set on every format-version-2 frame.
pub const FRAME_VERSION_V2_FLAG: u8 = 0x80;

pub struct Wal {
    inner: Arc<Mutex<WalInner>>,
    wake: Arc<Condvar>,
    flusher: Mutex<Option<std::thread::JoinHandle<()>>>,
    pub dir: PathBuf,
    #[cfg(feature = "server")]
    notify: Arc<tokio::sync::Notify>,
}

fn segment_name(first_seq: u64) -> String {
    format!("{first_seq:020}.seg")
}

fn parse_segment_name(name: &str) -> Option<u64> {
    let stem = name.strip_suffix(".seg")?;
    if stem.len() != 20 || !stem.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    stem.parse().ok()
}

fn encode_frame(record: &LogRecord) -> Result<Vec<u8>> {
    let payload = encode_payload(&record.kind)?;
    let mut body = Vec::with_capacity(21 + payload.len());
    body.extend_from_slice(&record.term.to_le_bytes());
    body.extend_from_slice(&record.seq.to_le_bytes());
    body.push(kind_byte_of(&record.kind) | FRAME_VERSION_V2_FLAG);
    body.extend_from_slice(&payload);
    let crc = crc32c(&body);
    let mut frame = Vec::with_capacity(8 + body.len());
    frame.extend_from_slice(&((4 + body.len()) as u32).to_le_bytes());
    frame.extend_from_slice(&crc.to_le_bytes());
    frame.extend_from_slice(&body);
    Ok(frame)
}

struct Scanned {
    records_index: BTreeMap<u64, IndexEntry>,
    valid_len: u64,
    last_seq: u64,
}

fn scan_segment(
    path: &Path,
    first_seq: u64,
    is_last: bool,
    truncate_torn: bool,
) -> Result<Scanned> {
    let bytes = fs::read(path)?;
    let mut index = BTreeMap::new();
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
        // len = crc(4)+term(8)+seq(8)+kind(1)+payload
        if !(21..=512 * 1024 * 1024).contains(&len) {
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
        let seq = u64::from_le_bytes(body[8..16].try_into().unwrap_or([0; 8]));
        let kind_byte = body[16];
        let payload = &body[17..];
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
        if let Some(&prev) = index.keys().last() {
            if seq != prev + 1 {
                return Err(corrupt(format!(
                    "segment {} seq gap: {prev} then {seq}",
                    path.display()
                )));
            }
        }
        index.insert(
            seq,
            IndexEntry {
                term,
                segment_first: first_seq,
                offset: start as u64,
                total_len: (4 + len) as u64,
            },
        );
        last_seq = seq;
        off += 4 + len;
    }
    if let Some(at) = torn_at {
        if !is_last {
            return Err(corrupt(format!(
                "segment {} corrupt/torn at offset {at} (sealed segment)",
                path.display()
            )));
        }
        if truncate_torn {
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

impl Wal {
    pub fn open(dir: impl AsRef<Path>, config: WalConfig) -> Result<Arc<Self>> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;
        // Discover segments.
        let mut seg_files: Vec<(u64, PathBuf)> = Vec::new();
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry.file_name();
            if let Some(n) = name.to_str().and_then(parse_segment_name) {
                seg_files.push((n, entry.path()));
            }
        }
        seg_files.sort();
        // Remove zero-length trailing segment files (created but never written).
        let mut index: BTreeMap<u64, IndexEntry> = BTreeMap::new();
        let mut segments: BTreeMap<u64, SegmentInfo> = BTreeMap::new();
        for (i, (first, path)) in seg_files.iter().enumerate() {
            let is_last = i + 1 == seg_files.len();
            let meta_len = fs::metadata(path).map(|m| m.len()).unwrap_or(0);
            if meta_len == 0 && is_last {
                let _ = fs::remove_file(path);
                continue;
            }
            let scanned = scan_segment(path, *first, is_last, true)?;
            let mut last = scanned.last_seq;
            if last == 0 {
                last = first.saturating_sub(1);
            }
            segments.insert(
                *first,
                SegmentInfo {
                    first_seq: *first,
                    path: path.clone(),
                    file_len: scanned.valid_len,
                    last_seq: last,
                },
            );
            index.extend(scanned.records_index);
        }
        let (first_seq, next_seq, last_seq) = if let Some((&f, _)) = segments.iter().next() {
            let last = segments
                .values()
                .map(|s| s.last_seq)
                .max()
                .unwrap_or(f.saturating_sub(1));
            (f, last + 1, last)
        } else {
            (1, 1, 0)
        };
        // Contiguity across segments.
        if let Some(mut prev) = segments.keys().next().copied() {
            for &f in segments.keys().skip(1) {
                let prev_last = segments.get(&prev).map(|s| s.last_seq).unwrap_or(0);
                if f != prev_last + 1 {
                    return Err(corrupt(format!(
                        "wal segment gap: segment starting {f} follows last seq {prev_last}"
                    )));
                }
                prev = f;
            }
        }
        let (active_first, active_len, writer) = if let Some((&f, info)) = segments.iter().last() {
            let file = OpenOptions::new().append(true).open(&info.path)?;
            (f, info.file_len, Some(file))
        } else {
            (0, 0, None)
        };
        let wal = Arc::new(Wal {
            inner: Arc::new(Mutex::new(WalInner {
                dir: dir.clone(),
                config,
                index,
                segments,
                writer,
                active_first,
                active_len,
                first_seq,
                next_seq,
                last_seq,
                dirty: false,
                dirty_seq: 0,
                synced_seq: last_seq,
                sync_in_flight: false,
                sync_error: None,
                sync_generation: 0,
                closed: false,
                fault_fsync: false,
                broken: None,
            })),
            wake: Arc::new(Condvar::new()),
            flusher: Mutex::new(None),
            dir,
            #[cfg(feature = "server")]
            notify: Arc::new(tokio::sync::Notify::new()),
        });
        wal.start_flusher();
        Ok(wal)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, WalInner> {
        match self.inner.lock() {
            Ok(g) => g,
            Err(p) => p.into_inner(),
        }
    }

    fn start_flusher(&self) {
        let inner = Arc::clone(&self.inner);
        let wake = Arc::clone(&self.wake);
        let handle = std::thread::spawn(move || loop {
            let mut g = match inner.lock() {
                Ok(x) => x,
                Err(p) => p.into_inner(),
            };
            if g.closed {
                return;
            }
            // True group commit (Batch mode): if unsynced data exists and
            // no fsync is in flight, start one *immediately* — no timer
            // delay. The fsync itself runs on a cloned handle without
            // the inner lock, so appends are not blocked behind it;
            // committers wait on the condvar for their seq to sync.
            if matches!(g.config.sync, WalSync::Batch | WalSync::Always)
                && g.dirty_seq > g.synced_seq
                && !g.sync_in_flight
                && g.sync_error.is_none()
                && !g.fault_fsync
            {
                g.sync_in_flight = true;
                let target = g.dirty_seq;
                let generation = g.sync_generation;
                let writer_clone = g.writer.as_ref().and_then(|w| w.try_clone().ok());
                let fault = g.fault_fsync;
                drop(g);
                // Capture the sync outcome: a failed fsync must NOT
                // advance `synced_seq` (that would release committers
                // believing unsynced data is durable). The error is
                // recorded sticky and surfaced to waiters instead.
                let sync_result: std::result::Result<(), std::io::Error> = if fault {
                    Err(std::io::Error::other(
                        "injected fsync failure (fault_fsync)",
                    ))
                } else {
                    match writer_clone {
                        Some(mut w) => w
                            .flush()
                            .and_then(|()| w.sync_all())
                            .inspect(|()| crate::note_insert_fsync()),
                        None => Ok(()),
                    }
                };
                let mut g = match inner.lock() {
                    Ok(x) => x,
                    Err(p) => p.into_inner(),
                };
                g.sync_in_flight = false;
                match sync_result {
                    Ok(()) => {
                        if g.sync_generation == generation && target > g.synced_seq {
                            g.synced_seq = target;
                        }
                        if g.dirty_seq <= g.synced_seq {
                            g.dirty = false;
                        }
                    }
                    Err(e) => {
                        if g.sync_generation == generation && g.sync_error.is_none() {
                            g.sync_error = Some(e.to_string());
                        }
                    }
                }
                wake.notify_all();
                continue;
            }
            // Nothing to sync (or a sync is already in flight on this
            // thread's previous iteration): wait for the next append.
            // The timeout is only a safety net for close(); appends
            // notify immediately, so it is not on the latency path.
            let (g2, _) = match wake.wait_timeout(g, Duration::from_millis(50)) {
                Ok(x) => x,
                Err(p) => p.into_inner(),
            };
            g = g2;
            if g.closed {
                return;
            }
        });
        if let Ok(mut slot) = self.flusher.lock() {
            *slot = Some(handle);
        }
    }

    pub fn dir(&self) -> &Path {
        &self.dir
    }
    pub fn config(&self) -> WalConfig {
        self.lock().config.clone()
    }
    pub fn first_seq(&self) -> u64 {
        self.lock().first_seq
    }
    pub fn last_seq(&self) -> u64 {
        self.lock().last_seq
    }
    pub fn next_seq(&self) -> u64 {
        self.lock().next_seq
    }
    /// Highest seq known durable on disk (fsynced) under the current
    /// sync policy. For `Batch`/`Always`, `append` returns only once
    /// this reaches the appended seq.
    pub fn synced_seq(&self) -> u64 {
        self.lock().synced_seq
    }

    /// Tokio notification woken on every append (leader streamer waits
    /// on this instead of polling). Server feature only.
    #[cfg(feature = "server")]
    pub fn append_notify(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.notify)
    }

    #[cfg(feature = "server")]
    fn notify_append_waiters(&self) {
        self.notify.notify_waiters();
    }
    #[cfg(not(feature = "server"))]
    fn notify_append_waiters(&self) {}

    /// Wake manual-mode streamer tasks so they re-check the applied
    /// watermark (a record becomes shippable when leader apply
    /// advances `applied_seq`, which does not append to the WAL).
    pub(crate) fn wake_streamers(&self) {
        self.notify_append_waiters();
    }

    pub fn term_at(&self, seq: u64) -> Option<u64> {
        self.lock().index.get(&seq).map(|e| e.term)
    }

    pub fn segment_infos(&self) -> Vec<(u64, u64, u64)> {
        // (first_seq, last_seq, file_len)
        self.lock()
            .segments
            .values()
            .map(|s| (s.first_seq, s.last_seq, s.file_len))
            .collect()
    }

    fn open_segment_locked(g: &mut WalInner, first_seq: u64) -> Result<()> {
        let path = g.dir.join(segment_name(first_seq));
        let file = OpenOptions::new().create(true).append(true).open(&path)?;
        let len = file.metadata().map(|m| m.len()).unwrap_or(0);
        g.writer = Some(file);
        g.active_first = first_seq;
        g.active_len = len;
        g.segments.insert(
            first_seq,
            SegmentInfo {
                first_seq,
                path,
                file_len: len,
                last_seq: first_seq.saturating_sub(1),
            },
        );
        if g.segments.len() == 1 && g.index.is_empty() {
            g.first_seq = first_seq;
        }
        Ok(())
    }

    /// Append a new record with the next seq. Returns the stored record.
    ///
    /// Under `WalSync::Batch` this waits (group commit) until the
    /// record's seq is fsynced before returning, so a statement that
    /// returns success is durable; concurrent committers coalesce into
    /// the fsync already in flight or the next one. Under `Always` the
    /// same group commit applies on this leader path (`append_at`
    /// keeps its inline sync). Under `None` it returns after the OS
    /// write.
    pub fn append(&self, kind: RecordKind, term: u64) -> Result<LogRecord> {
        let (record, sync_mode) = {
            let mut g = self.lock();
            if g.closed {
                return Err(Error::Repl("wal is closed".into()));
            }
            let seq = g.next_seq;
            let record = LogRecord::new(seq, term, kind);
            let sync_mode = g.config.sync;
            // Phase 7b: leader-side appends group-commit under both
            // Batch and Always (the flusher fsyncs without the inner
            // lock held; concurrent committers coalesce). `append_at`
            // on the replica/Raft-storage path keeps inline sync.
            self.append_locked(&mut g, &record, false)?;
            (record, sync_mode)
        };
        if matches!(sync_mode, WalSync::Batch | WalSync::Always) {
            self.wait_synced(record.seq)?;
        }
        Ok(record)
    }

    /// Block until `synced_seq >= seq`. Errors (rather than hanging or
    /// falsely succeeding) when the background fsync failed, the
    /// segment write path is broken, or the WAL is closed first. The
    /// flusher is kicked on every timeout as a safety net; in practice
    /// appends notify it immediately and completion notifies us.
    fn wait_synced(&self, seq: u64) -> Result<()> {
        let mut g = self.lock();
        loop {
            if g.synced_seq >= seq {
                return Ok(());
            }
            if g.fault_fsync {
                return Err(Error::Io(std::io::Error::other(
                    "injected fsync failure (fault_fsync)",
                )));
            }
            if let Some(m) = &g.broken {
                return Err(Error::Io(std::io::Error::other(m.clone())));
            }
            if let Some(m) = &g.sync_error {
                return Err(Error::Io(std::io::Error::other(format!(
                    "wal fsync failed: {m}"
                ))));
            }
            if g.closed {
                return Err(Error::Repl("wal closed while waiting for sync".to_string()));
            }
            let (g2, _) = match self.wake.wait_timeout(g, Duration::from_millis(100)) {
                Ok(x) => x,
                Err(p) => p.into_inner(),
            };
            g = g2;
            // Safety kick in case the flusher missed a notification.
            self.wake.notify_all();
        }
    }

    /// Block until `seq` is durable (fsynced) under the current sync
    /// policy, group-committing through the background flusher
    /// exactly like [`Self::append`]. Errors promptly on an injected
    /// fsync fault, a sticky flusher failure, or close — never
    /// releases early. Used by the Raft log store so its appends
    /// share one off-lock fsync wave instead of taking a second,
    /// lock-held `sync_all` after the flusher's.
    pub fn wait_synced_through(&self, seq: u64) -> Result<()> {
        self.wait_synced(seq)
    }

    /// Append a record with an explicit seq (replica path). Idempotent for
    /// already-present seqs: returns Ok(false) if seq already stored with
    /// the same term.
    pub fn append_at(&self, record: &LogRecord) -> Result<bool> {
        let mut g = self.lock();
        if g.closed {
            return Err(Error::Repl("wal is closed".into()));
        }
        if record.seq < g.next_seq {
            if let Some(e) = g.index.get(&record.seq) {
                if e.term != record.term {
                    return Err(corrupt(format!(
                        "seq {} term mismatch: stored {}, incoming {}",
                        record.seq, e.term, record.term
                    )));
                }
                return Ok(false);
            }
            // seq < first retained (compacted away): treat as present.
            if record.seq < g.first_seq {
                return Ok(false);
            }
            return Err(Error::LogGap(format!(
                "seq {} below next {} but not retained",
                record.seq, g.next_seq
            )));
        }
        if record.seq > g.next_seq {
            return Err(Error::LogGap(format!(
                "expected seq {}, got {}",
                g.next_seq, record.seq
            )));
        }
        self.append_locked(&mut g, record, true)?;
        Ok(true)
    }

    fn append_locked(
        &self,
        g: &mut WalInner,
        record: &LogRecord,
        inline_always_sync: bool,
    ) -> Result<()> {
        if let Some(m) = &g.broken {
            return Err(Error::Io(std::io::Error::other(m.clone())));
        }
        let frame = encode_frame(record)?;
        let frame_len = frame.len() as u64;
        let need_rotate = g.active_first != 0
            && g.active_len > 0
            && g.active_len + frame_len > g.config.segment_bytes;
        if g.active_first == 0 || need_rotate {
            // Sync & close current before rotating.
            if let Some(mut w) = g.writer.take() {
                let _ = w.flush();
                let _ = w.sync_all();
            }
            Self::open_segment_locked(g, record.seq)?;
        }
        let seg_first = g.active_first;
        let offset = g.active_len;
        let write_res = {
            let w = g
                .writer
                .as_mut()
                .ok_or_else(|| Error::Repl("wal writer missing".into()))?;
            w.write_all(&frame)
        };
        if let Err(e) = write_res {
            // Partial frame at the segment tail (e.g. ENOSPC mid-write):
            // roll the file back to `offset` so later appends (and the
            // in-memory index, which has not advanced) stay consistent.
            // If the rollback itself fails, mark the WAL broken: all
            // further appends error until truncate/reset/reopen.
            let msg = e.to_string();
            let path = g.dir.join(segment_name(seg_first));
            g.writer.take();
            let recovered = (|| -> std::io::Result<()> {
                let f = OpenOptions::new().write(true).open(&path)?;
                f.set_len(offset)?;
                f.sync_all()?;
                drop(f);
                let wf = OpenOptions::new().append(true).open(&path)?;
                g.writer = Some(wf);
                Ok(())
            })();
            if let Err(rb) = recovered {
                g.broken = Some(format!(
                    "wal write failed ({msg}); segment tail rollback to {offset} also failed ({rb})"
                ));
            }
            return Err(Error::Io(e));
        }
        g.active_len += frame_len;
        if let Some(info) = g.segments.get_mut(&seg_first) {
            info.file_len = g.active_len;
            info.last_seq = record.seq;
        }
        g.index.insert(
            record.seq,
            IndexEntry {
                term: record.term,
                segment_first: seg_first,
                offset,
                total_len: frame_len,
            },
        );
        g.last_seq = record.seq;
        g.next_seq = record.seq + 1;
        if record.seq < g.first_seq {
            g.first_seq = record.seq;
        }
        g.dirty = true;
        g.dirty_seq = record.seq;
        match g.config.sync {
            WalSync::Always => {
                if g.fault_fsync {
                    return Err(Error::Io(std::io::Error::other(
                        "injected fsync failure (fault_fsync)",
                    )));
                }
                if inline_always_sync {
                    if let Some(w) = g.writer.as_mut() {
                        w.flush()?;
                        w.sync_all()?;
                    }
                    g.synced_seq = record.seq;
                    g.dirty = false;
                }
                // Otherwise (`append` leader path): the group-commit
                // flusher fsyncs off-lock and `append` waits for
                // `synced_seq`, so concurrent Always committers share
                // one fsync instead of serialising inline syncs under
                // the WAL lock (Phase 7b).
            }
            WalSync::Batch => {
                // The flusher group-commits immediately; `append`
                // callers wait for synced_seq, `append_at` (replica)
                // callers do not block their ack on the fsync.
            }
            WalSync::None => {
                g.synced_seq = record.seq;
                g.dirty = false;
            }
        }
        self.wake.notify_all();
        self.notify_append_waiters();
        Ok(())
    }

    pub fn read_at(&self, seq: u64) -> Result<Option<LogRecord>> {
        // Hold the lock across the file read, not just the index
        // lookup: a concurrent truncate_after (e.g. a Raft follower
        // healing a divergent tail) shortens segment files under the
        // lock, and a lock-free read_exact at the old offset would
        // fail with EOF ("failed to fill whole buffer") — which Raft
        // storage surfaces as a fatal error.
        let g = self.lock();
        let (seg_first, offset, total_len) = match g.index.get(&seq) {
            Some(e) => (e.segment_first, e.offset, e.total_len),
            None => {
                if seq < g.first_seq || seq > g.last_seq {
                    return Ok(None);
                }
                return Err(Error::LogGap(format!("seq {seq} missing from wal index")));
            }
        };
        let path = g.dir.join(segment_name(seg_first));
        let mut file = File::open(&path)?;
        file.seek(SeekFrom::Start(offset))?;
        let mut buf = vec![0u8; total_len as usize];
        file.read_exact(&mut buf)?;
        drop(g);
        decode_frame(&buf)
    }

    /// Records with seq in `(after, ..]` up to `max`, stopping at the first
    /// missing seq. `after = 0` reads from the first retained seq if the
    /// caller asks with `from_first` semantics handled by caller choice:
    /// pass `after = first_seq-1`.
    pub fn read_from(&self, after: u64, max: usize) -> Result<Vec<LogRecord>> {
        let mut out = Vec::new();
        let mut seq = after.saturating_add(1);
        loop {
            if out.len() >= max {
                break;
            }
            match self.read_at(seq)? {
                Some(r) => {
                    out.push(r);
                    seq += 1;
                }
                None => break,
            }
        }
        Ok(out)
    }

    pub fn read_range(&self, from_seq: u64, to_seq_inclusive: u64) -> Result<Vec<LogRecord>> {
        let mut out = Vec::new();
        let mut seq = from_seq;
        while seq <= to_seq_inclusive {
            match self.read_at(seq)? {
                Some(r) => {
                    out.push(r);
                    seq += 1;
                }
                None => {
                    return Err(Error::LogGap(format!(
                        "seq {seq} missing in range {from_seq}..={to_seq_inclusive}"
                    )))
                }
            }
        }
        Ok(out)
    }

    /// Test-only fault injection: when enabled, fsyncs fail with an I/O
    /// error (simulating a dead disk / fsyncgate). Only compiled under
    /// `cfg(test)` or the `fault-inject` feature; production binaries
    /// never arm it. Raft mode must fail-stop when a sync fails.
    #[cfg(any(test, feature = "fault-inject"))]
    pub fn set_fault_fsync(&self, on: bool) {
        {
            let mut g = self.lock();
            g.fault_fsync = on;
            if !on {
                // Disarming the injected fault also clears a sticky
                // group-commit failure it caused, so the flusher can
                // retry the unsynced tail.
                g.sync_error = None;
            }
        }
        self.wake.notify_all();
    }

    #[cfg(any(test, feature = "fault-inject"))]
    pub fn fault_fsync_enabled(&self) -> bool {
        self.lock().fault_fsync
    }

    pub fn sync(&self) -> Result<()> {
        let mut g = self.lock();
        if g.fault_fsync {
            return Err(Error::Io(std::io::Error::other(
                "injected fsync failure (fault_fsync)",
            )));
        }
        if let Some(w) = g.writer.as_mut() {
            w.flush()?;
            w.sync_all()?;
            crate::note_insert_fsync();
        }
        g.dirty = false;
        g.synced_seq = g.last_seq;
        g.sync_error = None;
        Ok(())
    }

    /// Truncate everything after `seq` (divergent-tail removal).
    pub fn truncate_after(&self, seq: u64) -> Result<()> {
        let mut g = self.lock();
        if seq >= g.last_seq {
            return Ok(());
        }
        // Close the append writer BEFORE truncating/deleting segment
        // files. On Windows an append-only handle cannot set_len
        // (FILE_APPEND_DATA has no truncate access; the call fails and
        // was previously ignored, leaving the divergent tail in the
        // file while the index pointed at the truncated offset), and
        // remove_file on an open handle fails too.
        g.writer.take();
        // Find segment containing seq.
        let keep_seg = g.index.get(&seq).map(|e| e.segment_first);
        let new_len_in_keep: Option<u64> = g.index.get(&seq).map(|e| e.offset + e.total_len);
        // Remove index entries > seq.
        let keys: Vec<u64> = g.index.keys().copied().filter(|&k| k > seq).collect();
        for k in &keys {
            g.index.remove(k);
        }
        // Delete/truncate segment files.
        let seg_firsts: Vec<u64> = g.segments.keys().copied().collect();
        for f in seg_firsts {
            match keep_seg {
                Some(kf) if f == kf => {
                    if let Some(nl) = new_len_in_keep {
                        let path = g.dir.join(segment_name(f));
                        // Writer was closed above; truncate via a fresh
                        // write handle and fail loudly on error (a silent
                        // no-op would desynchronise index offsets from
                        // the physical file).
                        let file = OpenOptions::new().write(true).open(&path)?;
                        file.set_len(nl)?;
                        file.sync_all()?;
                        drop(file);
                        if let Some(info) = g.segments.get_mut(&f) {
                            info.file_len = nl;
                            info.last_seq = seq;
                        }
                        g.active_first = f;
                        g.active_len = nl;
                        if g.writer.is_none() {
                            g.writer = Some(OpenOptions::new().append(true).open(&path)?);
                        }
                    }
                }
                Some(kf) if f > kf => {
                    let path = g.dir.join(segment_name(f));
                    let _ = fs::remove_file(&path);
                    g.segments.remove(&f);
                }
                None => {
                    // seq is before first retained: clear all retained.
                    let path = g.dir.join(segment_name(f));
                    let _ = fs::remove_file(&path);
                    g.segments.remove(&f);
                }
                _ => {}
            }
        }
        if keep_seg.is_none() {
            g.writer.take();
            g.active_first = 0;
            g.active_len = 0;
            g.first_seq = seq + 1;
        }
        g.last_seq = seq;
        g.next_seq = seq + 1;
        g.dirty = false;
        g.dirty_seq = seq;
        g.synced_seq = seq;
        g.sync_error = None;
        g.broken = None;
        g.sync_generation = g.sync_generation.wrapping_add(1);
        Ok(())
    }

    /// Delete whole segments whose last seq is < `before_seq`.
    pub fn compact_before(&self, before_seq: u64) -> Result<()> {
        let mut g = self.lock();
        let to_delete: Vec<u64> = g
            .segments
            .values()
            .filter(|s| s.last_seq < before_seq)
            .map(|s| s.first_seq)
            .collect();
        for f in to_delete {
            if g.active_first == f {
                continue;
            }
            if let Some(info) = g.segments.remove(&f) {
                let _ = fs::remove_file(&info.path);
            }
        }
        let keys: Vec<u64> = g
            .index
            .keys()
            .copied()
            .filter(|&k| k < before_seq)
            .collect();
        for k in &keys {
            g.index.remove(k);
        }
        if let Some(&f) = g.segments.keys().next() {
            g.first_seq = f;
        } else if before_seq > g.first_seq {
            g.first_seq = before_seq;
        }
        Ok(())
    }

    /// Drop all segments; next appended seq will be `base_seq + 1`.
    pub fn reset_to(&self, base_seq: u64) -> Result<()> {
        let mut g = self.lock();
        g.writer.take();
        let files: Vec<PathBuf> = g.segments.values().map(|s| s.path.clone()).collect();
        for p in files {
            let _ = fs::remove_file(p);
        }
        // Also sweep any stray .seg files.
        if let Ok(rd) = fs::read_dir(&g.dir) {
            for e in rd.flatten() {
                if e.path().extension().map(|x| x == "seg").unwrap_or(false) {
                    let _ = fs::remove_file(e.path());
                }
            }
        }
        g.segments.clear();
        g.index.clear();
        g.active_first = 0;
        g.active_len = 0;
        g.first_seq = base_seq + 1;
        g.next_seq = base_seq + 1;
        g.last_seq = base_seq;
        g.dirty = false;
        g.dirty_seq = base_seq;
        g.synced_seq = base_seq;
        g.sync_error = None;
        g.broken = None;
        g.sync_generation = g.sync_generation.wrapping_add(1);
        Ok(())
    }

    pub fn close(&self) -> Result<()> {
        {
            let mut g = self.lock();
            if g.closed {
                return Ok(());
            }
            if let Some(mut w) = g.writer.take() {
                let _ = w.flush();
                let _ = w.sync_all();
            }
            g.closed = true;
            g.dirty = false;
        }
        self.wake.notify_all();
        if let Ok(mut slot) = self.flusher.lock() {
            if let Some(h) = slot.take() {
                let _ = h.join();
            }
        }
        Ok(())
    }
}

impl Drop for Wal {
    fn drop(&mut self) {
        // Best effort: mark closed so the flusher exits; don't join here
        // (Drop may run on the flusher's own thread via Arc cycles — there
        // are none, but joining in drop can deadlock if called from a
        // thread holding... keep it simple and non-blocking).
        if let Ok(mut g) = self.inner.lock() {
            g.closed = true;
        }
        self.wake.notify_all();
    }
}

/// Encode a record as a standalone WAL frame (transport use).
pub fn encode_frame_bytes(record: &LogRecord) -> Result<Vec<u8>> {
    encode_frame(record)
}

/// Decode a standalone WAL frame (transport use).
pub fn decode_frame_bytes(buf: &[u8]) -> Result<Option<LogRecord>> {
    decode_frame(buf)
}

fn decode_frame(buf: &[u8]) -> Result<Option<LogRecord>> {
    if buf.len() < 25 {
        return Err(corrupt("frame too short"));
    }
    let len = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]) as usize;
    if buf.len() != 4 + len {
        return Err(corrupt("frame length mismatch"));
    }
    if len < 21 {
        return Err(corrupt("frame body too short"));
    }
    let crc_stored = u32::from_le_bytes([buf[4], buf[5], buf[6], buf[7]]);
    let body = &buf[8..];
    if crc32c(body) != crc_stored {
        return Err(corrupt("frame crc mismatch"));
    }
    let term = u64::from_le_bytes(body[0..8].try_into().map_err(|_| corrupt("term bytes"))?);
    let seq = u64::from_le_bytes(body[8..16].try_into().map_err(|_| corrupt("seq bytes"))?);
    let kind = decode_payload(body[16], &body[17..])?;
    Ok(Some(LogRecord::new(seq, term, kind)))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn crc32c_known_vector() {
        // CRC32C("123456789") = 0xE3069283
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        assert_eq!(crc32c(b""), 0);
    }

    #[test]
    fn batch_append_surfaces_fsync_failure_instead_of_hanging() {
        // Regression: the group-commit flusher used to skip syncing
        // entirely under `fault_fsync` while `wait_synced` waited
        // forever, and ignored real fsync errors while advancing
        // `synced_seq`. Append must now error promptly, leave
        // `synced_seq` behind the failed seq, and recover once the
        // fault is disarmed.
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::Batch,
            },
        )
        .expect("open wal");
        wal.set_fault_fsync(true);
        let wal2 = Arc::clone(&wal);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(wal2.append(RecordKind::Noop, 1).map(|r| r.seq));
        });
        let res = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("append must not hang under fsync fault");
        let err = res.expect_err("append must surface the fsync failure");
        assert!(
            err.to_string().contains("fsync"),
            "expected fsync error, got {err}"
        );
        assert_eq!(wal.synced_seq(), 0, "failed fsync must not advance synced");
        wal.set_fault_fsync(false);
        wal.sync().expect("sync after disarm");
        assert_eq!(wal.synced_seq(), wal.last_seq());
        wal.append(RecordKind::Noop, 1)
            .expect("append after recovery");
        wal.close().expect("close");
    }

    #[test]
    fn wait_synced_through_releases_after_group_commit_and_errors_on_fault() {
        // The Raft log store waits on the group-commit flusher
        // instead of taking its own lock-held sync: after an
        // `append_at` (which does not sync inline under Batch) the
        // wait must release once the flusher's fsync lands, and must
        // surface an injected fsync fault as an error, not a hang
        // or a false success.
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Wal::open(
            dir.path(),
            WalConfig {
                segment_bytes: 1 << 20,
                sync: WalSync::Batch,
            },
        )
        .expect("open wal");
        let rec = LogRecord::new(1, 1, RecordKind::Noop);
        assert!(wal.append_at(&rec).expect("append_at"), "stored");
        wal.wait_synced_through(1)
            .expect("flusher group-commit must release the wait");
        assert_eq!(wal.synced_seq(), 1);

        wal.set_fault_fsync(true);
        let rec2 = LogRecord::new(2, 1, RecordKind::Noop);
        assert!(
            wal.append_at(&rec2).expect("append_at under fault"),
            "stored"
        );
        let wal2 = Arc::clone(&wal);
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(wal2.wait_synced_through(2));
        });
        let res = rx
            .recv_timeout(Duration::from_secs(10))
            .expect("wait must not hang under fsync fault");
        let err = res.expect_err("fsync fault must surface from the wait");
        assert!(
            err.to_string().contains("fsync"),
            "expected fsync error, got {err}"
        );
        assert_eq!(wal.synced_seq(), 1, "failed seq must not count as synced");
        wal.set_fault_fsync(false);
        wal.wait_synced_through(2)
            .expect("wait releases once the fault is disarmed");
        wal.close().expect("close");
    }
}
