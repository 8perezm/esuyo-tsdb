//! A table: a named schema plus, per date, one splayed partition.
//!
//! Appends go through buffered per-column file handles cached by the table;
//! [`Table::flush`] flushes and fsyncs them (and the symbol dictionary). A
//! partition is sealed by [`Table::close_partition`] or [`crate::Partition::close`],
//! after which appends to that date fail with [`crate::Error::PartitionClosed`].
//!
//! Assume a single writing handle per database root: two `Table` objects (or
//! processes) appending interleaved batches to the same partition can interleave
//! column writes and corrupt row alignment. Appends are not transactional — an
//! I/O error mid-batch can leave a partial batch on disk.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use crate::cluster::{seal_partition_dir, SealOutcome};
use crate::error::{Error, Result};
use crate::partition::{
    recover_partition_dir, recover_partition_dir_deferred_cleanup, resolve_storage_dir, Partition,
    RecoveryReport,
};
use crate::symbol::SymbolDictionary;
use crate::types::{
    normalize_column_ids, read_schema_file, schema_file_is_empty, stable_table_id,
    write_schema_file_with_header, ColumnData, ColumnDef, ColumnType, Date, SYMBOL_NULL,
};

/// Buffered append handles for one partition being written.
#[derive(Debug)]
pub(crate) struct PartitionWriter {
    columns: Vec<BufWriter<File>>,
    /// Blob writer for variable numeric columns (`None` for fixed
    /// columns); paired with `columns[i]` = offsets file (design §5.4).
    var_blobs: Vec<Option<BufWriter<File>>>,
    /// Blob path per column (`None` for fixed columns), for sync.
    var_blob_paths: Vec<Option<PathBuf>>,
    /// Current blob byte length per column (= last committed offset).
    var_blob_lens: Vec<u64>,
    /// Per-column flag: declared TEXT/VARCHAR/... var-storage column
    /// (issue #226) whose `SymbolStr` batch writes as tagged blob
    /// records instead of being interned to dictionary indexes.
    text_var: Vec<bool>,
    /// Per-column local dictionary (round 2, issue #226): string bytes
    /// -> blob offset of the first-occurrence literal, for text-var
    /// columns (`Some` only there). Seeded at writer open from the
    /// existing blob; repeats write reference records while under
    /// `TEXT_DICT_THRESHOLD`, literals only past it.
    text_dicts: Vec<Option<crate::types::TextLocalDict>>,
    /// On-disk path per column (schema order), for the sync-recording
    /// test hook.
    paths: Vec<PathBuf>,
    /// Designated timestamp column name (first `TIMESTAMP` in schema).
    ts_col: Option<String>,
    /// Schema index of `ts_col`, resolved once at writer open so the
    /// append hot path does not clone the name and re-search the
    /// schema per batch.
    ts_idx: Option<usize>,
    /// Physical rows in this partition as written through this
    /// writer: seeded from the column-file lengths at open, then
    /// incremented per successful batch. This is the fast source
    /// for [`Table::writer_row_count`] — the count positional
    /// replication reserves/applies against — replacing a fresh
    /// `Partition::row_count` (schema read + CURRENT/CURRENT-gen
    /// resolution + a stat per column file) on every statement.
    /// Every path that rewrites the live files behind this
    /// writer's back (truncate, seal, compress, vacuum, COPY
    /// merge, ALTER) drops the writer first, so a cached writer's
    /// count is authoritative until it is dropped.
    rows: u64,
    /// Persisted `sorted` flag for `ts_col`, maintained on append.
    ts_sorted: bool,
    /// Last timestamp value written (for the next batch boundary check).
    last_ts: Option<i64>,
    /// On-disk byte length per column file (schema order) as of the
    /// last successful batch (F-07): the pre-batch lengths a failed
    /// `write_batch` rolls every column back to, so a retry cannot
    /// produce misaligned Franken-rows.
    byte_lens: Vec<u64>,
    /// Tier location epoch this writer opened under (see
    /// `crate::tiering`): a switch bumps the epoch, and the append
    /// path drops a stale-epoch writer instead of appending into the
    /// mover's source copy.
    tier_epoch: u64,
    /// Shared per-partition writer guard entry (#264): appends lock
    /// `writer_guard.mutex` (innermost, after `writers`) across
    /// open+write, so no generation switch can land mid-append on
    /// any handle.
    writer_guard: Arc<crate::partition::WriterGuardEntry>,
    /// `writer_guard.epoch` recorded when this writer started
    /// opening: a flip/removal bumps it, and the append path drops
    /// a cached writer whose recorded epoch no longer matches
    /// instead of writing into the superseded generation.
    gen_epoch: u64,
}

impl PartitionWriter {
    fn write_batch(
        &mut self,
        columns: &[ColumnData],
        symbol_overrides: &[Option<Vec<u32>>],
    ) -> Result<()> {
        // Track per-column growth and apply it only after every write
        // succeeds (F-07): on error the known lengths stay at their
        // pre-batch values so the caller can roll every file back.
        let mut offsets_growth: Vec<u64> = vec![0; columns.len()];
        let mut new_blob_lens: Vec<Option<u64>> = vec![None; columns.len()];
        for idx in 0..columns.len() {
            // Borrowed-append path: a `SymbolStr` source column is
            // written from its pre-interned index vector instead of
            // the strings, so the caller never deep-cloned the batch
            // (every `String` in every symbol column) just to
            // materialize it. The override is cloned into a
            // temporary `Symbol` column so the write below —
            // including the column-write fault hook — is identical
            // to the owned path; one `Vec<u32>` copy per symbol
            // column replaces one `String` allocation per row.
            let override_tmp;
            let data: &ColumnData = match symbol_overrides.get(idx).and_then(|o| o.as_ref()) {
                Some(indexes) => {
                    override_tmp = ColumnData::Symbol(indexes.clone());
                    &override_tmp
                }
                None => &columns[idx],
            };
            if self.text_var.get(idx).copied().unwrap_or(false) {
                // Declared TEXT/VARCHAR/... (issue #226): tagged
                // offsets+blob records, never interned. NULL is the
                // zero-length span; the empty string is the tag byte.
                let ColumnData::SymbolStr(values) = data else {
                    return Err(Error::CorruptColumnFile(
                        "text-var column reached the writer without string values".into(),
                    ));
                };
                let blob = self
                    .var_blobs
                    .get_mut(idx)
                    .and_then(|b| b.as_mut())
                    .ok_or_else(|| {
                        Error::CorruptColumnFile("missing text-var blob writer".into())
                    })?;
                let mut dict = self.text_dicts.get_mut(idx).and_then(|d| d.as_mut());
                let mut cur = self.var_blob_lens[idx];
                let mut off_buf = Vec::with_capacity(values.len().saturating_mul(8));
                let mut record: Vec<u8> = Vec::new();
                for value in values {
                    if let Some(s) = value {
                        record.clear();
                        // Round 2 local dictionary (#226): a repeat of
                        // a registered value writes a 9-byte reference
                        // to its first-occurrence literal; a new value
                        // writes the literal and registers it, until
                        // the threshold — past it, literals only and
                        // no probing (round-1 high-cardinality speed).
                        let located = match &dict {
                            Some(d) if !d.is_full() => d.get(s.as_bytes()),
                            _ => None,
                        };
                        if let Some((target, len)) = located {
                            crate::types::text_var_encode_ref(target, len, &mut record);
                        } else {
                            let target = cur as u32;
                            crate::types::text_var_encode(Some(s), &mut record);
                            if let Some(d) = dict.as_deref_mut() {
                                d.insert(s.as_bytes(), target);
                            }
                        }
                        #[cfg(any(test, feature = "fault-inject"))]
                        column_write_fault_check()?;
                        blob.write_all(&record)?;
                        cur += record.len() as u64;
                    }
                    off_buf.extend_from_slice(&cur.to_le_bytes());
                }
                #[cfg(any(test, feature = "fault-inject"))]
                column_write_fault_check()?;
                self.columns[idx].write_all(&off_buf)?;
                offsets_growth[idx] = values.len() as u64 * 8;
                new_blob_lens[idx] = Some(cur);
            } else if let ColumnData::NumericVar(values) = data {
                let blob = self
                    .var_blobs
                    .get_mut(idx)
                    .and_then(|b| b.as_mut())
                    .ok_or_else(|| {
                        Error::CorruptColumnFile("missing numeric-var blob writer".into())
                    })?;
                let mut cur = self.var_blob_lens[idx];
                let mut off_buf = Vec::with_capacity(values.len().saturating_mul(8));
                for value in values {
                    if let Some(d) = value {
                        let record = d.to_var_blob();
                        #[cfg(any(test, feature = "fault-inject"))]
                        column_write_fault_check()?;
                        blob.write_all(&record)?;
                        cur += record.len() as u64;
                    }
                    off_buf.extend_from_slice(&cur.to_le_bytes());
                }
                #[cfg(any(test, feature = "fault-inject"))]
                column_write_fault_check()?;
                self.columns[idx].write_all(&off_buf)?;
                offsets_growth[idx] = values.len() as u64 * 8;
                new_blob_lens[idx] = Some(cur);
            } else {
                write_column(&mut self.columns[idx], data)?;
                offsets_growth[idx] = (data.len() as u64).saturating_mul(data.width() as u64);
            }
        }
        for idx in 0..columns.len() {
            self.byte_lens[idx] = self.byte_lens[idx].saturating_add(offsets_growth[idx]);
            if let Some(cur) = new_blob_lens[idx] {
                self.var_blob_lens[idx] = cur;
            }
        }
        self.rows = self
            .rows
            .saturating_add(columns.first().map_or(0, ColumnData::len) as u64);
        Ok(())
    }

    /// Flush userspace buffers to the OS (enough for mmap readers to see rows).
    /// Blob bytes go first: an offsets entry that becomes visible before
    /// its record would make a reader map a blob shorter than the span
    /// the offsets claim (design §5.4).
    pub(crate) fn flush_buffers(&mut self) -> Result<()> {
        #[cfg(any(test, feature = "fault-inject"))]
        flush_buffers_fault_check()?;
        for blob in self.var_blobs.iter_mut().flatten() {
            blob.flush()?;
        }
        for writer in &mut self.columns {
            writer.flush()?;
        }
        Ok(())
    }

    /// Flush buffers and fsync every column file. Variable numeric
    /// blobs are synced BEFORE their offsets: an offset that becomes
    /// durable must never point at blob bytes a crash could lose
    /// (design §5.4).
    fn sync_all(&mut self) -> Result<()> {
        for (blob, path) in self
            .var_blobs
            .iter_mut()
            .zip(self.var_blob_paths.iter())
            .filter_map(|(b, p)| b.as_mut().zip(p.as_ref()))
        {
            blob.flush()?;
            blob.get_mut().sync_all()?;
            crate::note_insert_fsync();
            record_synced_file(path);
        }
        for (writer, path) in self.columns.iter_mut().zip(self.paths.iter()) {
            writer.flush()?;
            writer.get_mut().sync_all()?;
            crate::note_insert_fsync();
            record_synced_file(path);
        }
        Ok(())
    }

    /// Number of open file descriptors held by this writer (offsets
    /// files plus variable-numeric blob files).
    fn file_count(&self) -> usize {
        self.columns.len() + self.var_blobs.iter().filter(|b| b.is_some()).count()
    }
}

/// Process-wide budget on simultaneously open partition-writer column
/// files, shared across all tables. Writers used to be cached forever
/// (one `BufWriter<File>` per column per date ever appended), so a
/// long-lived node ingesting one row per day exhausted the descriptor
/// limit after ~limit/schema-widths days (`EMFILE`). The
/// least-recently-used writers are now flushed and evicted once this
/// budget would be exceeded (see `Table::evict_writers_locked`).
///
/// The budget is derived from the process soft `RLIMIT_NOFILE` *after*
/// startup raising (`crate::raise_open_files_limit`, called by the
/// server/gateway binaries before any table opens): one eighth of the
/// soft limit, clamped to [256, 16384], and never above
/// `soft - 256` so sockets/WAL/other files always keep headroom.
/// On this host (soft raised to 524288) the budget is the 16384
/// ceiling — enough to keep a year of daily 4-column partitions
/// (1460 files) fully cached with no eviction, while still bounding
/// descriptor use on hosts with small limits.
pub(crate) const WRITER_FILE_BUDGET_FLOOR: usize = 256;
pub(crate) const WRITER_FILE_BUDGET_CEILING: usize = 16_384;

/// Column files currently held open by cached writers, process-wide.
static OPEN_WRITER_FILES: AtomicUsize = AtomicUsize::new(0);
static WRITER_FILE_BUDGET: OnceLock<usize> = OnceLock::new();
/// Test-only budget override (0 = auto). Process-global like the
/// counter it steers; tests that set it hold it only briefly.
#[cfg(any(test, feature = "fault-inject"))]
static WRITER_BUDGET_OVERRIDE: AtomicUsize = AtomicUsize::new(0);

/// The shared writer-file budget (see the constants above).
pub(crate) fn writer_file_budget() -> usize {
    #[cfg(any(test, feature = "fault-inject"))]
    {
        let override_n = WRITER_BUDGET_OVERRIDE.load(Ordering::SeqCst);
        if override_n > 0 {
            return override_n;
        }
    }
    *WRITER_FILE_BUDGET.get_or_init(|| {
        let soft = crate::soft_open_files_limit();
        let mut budget = (soft / 8).clamp(
            WRITER_FILE_BUDGET_FLOOR as u64,
            WRITER_FILE_BUDGET_CEILING as u64,
        ) as usize;
        if soft != u64::MAX {
            // Always leave the reserve for sockets/WAL/mmaps etc.
            let cap = soft.saturating_sub(256).max(64).min(budget as u64);
            budget = cap as usize;
        }
        budget
    })
}

/// Total writer column files currently open across all tables.
pub(crate) fn open_writer_files_total() -> usize {
    OPEN_WRITER_FILES.load(Ordering::SeqCst)
}

/// Override the writer-file budget for a test (0 restores auto). The
/// override is process-global; eviction is transparent to other
/// tests' tables, so brief overrides are safe under parallel runs.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn set_writer_file_budget_override(files: usize) {
    WRITER_BUDGET_OVERRIDE.store(files, Ordering::SeqCst);
}

// Test-only column-write fault injection (see
// `set_column_write_fault`): counts down successful column writes
// on the calling thread and fails the next one, simulating a
// mid-batch `ENOSPC`. `-1` = disabled. Thread-local so parallel
// tests arming the hook cannot fail each other's writes.
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static COLUMN_WRITE_FAIL_AFTER: std::cell::Cell<i64> = const { std::cell::Cell::new(-1) };
}

// One-shot flush fault (issue #381): the next
// `PartitionWriter::flush_buffers` call on this thread fails with
// an injected ENOSPC instead of writing the buffered column bytes.
// This reaches the failure mode the write hook cannot: `write_batch`
// has already succeeded (every `BufWriter` accepted its bytes and
// the writer's tracked lengths advanced) when the flush to the OS
// fails — exactly a real disk filling up at flush time. Auto-disarms
// after firing; thread-local like the write hook.
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static FLUSH_BUFFERS_FAIL_NEXT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Arm the one-shot flush fault (see above).
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_flush_buffers_fault() {
    FLUSH_BUFFERS_FAIL_NEXT.with(|c| c.set(true));
}

#[cfg(any(test, feature = "fault-inject"))]
fn flush_buffers_fault_check() -> Result<()> {
    let armed = FLUSH_BUFFERS_FAIL_NEXT.with(|c| c.replace(false));
    if armed {
        return Err(Error::Io(std::io::Error::new(
            std::io::ErrorKind::StorageFull,
            "injected flush_buffers failure (simulated ENOSPC)",
        )));
    }
    Ok(())
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn flush_buffers_fault_check() -> Result<()> {
    Ok(())
}

/// Arm the column-write fault hook on the calling thread: the next
/// `after_successful_writes` column writes succeed and the following
/// one fails with an injected I/O error (the hook then
/// auto-disables). Pass `-1` to disarm. Compiled only under
/// `cfg(test)` or the `fault-inject` feature; production binaries
/// never carry it (see `Wal::set_fault_fsync`).
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_column_write_fault(after_successful_writes: i64) {
    COLUMN_WRITE_FAIL_AFTER.with(|c| c.set(after_successful_writes));
}

#[cfg(any(test, feature = "fault-inject"))]
fn column_write_fault_check() -> Result<()> {
    COLUMN_WRITE_FAIL_AFTER.with(|c| {
        let cur = c.get();
        if cur < 0 {
            return Ok(());
        }
        if cur == 0 {
            c.set(-1);
            return Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                "injected column write failure (simulated ENOSPC)",
            )));
        }
        c.set(cur - 1);
        Ok(())
    })
}

// Test-only one-shot fault for `Table::truncate_partition_to`:
// the next truncation on this thread fails, so the leader rollback
// path's failure branch (poison + OutcomeUnknown) is deterministically
// reachable. Auto-disarms after firing; thread-local like the
// column-write hook above.
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static TRUNCATE_FAIL_NEXT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Arm the one-shot partition-truncate fault on the calling thread:
/// the next `truncate_partition_to` fails with an injected I/O error.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_partition_truncate_fault() {
    TRUNCATE_FAIL_NEXT.with(|c| c.set(true));
}

#[cfg(any(test, feature = "fault-inject"))]
fn truncate_fault_check() -> Result<()> {
    let armed = TRUNCATE_FAIL_NEXT.with(|c| c.replace(false));
    if armed {
        return Err(Error::Io(std::io::Error::new(
            std::io::ErrorKind::StorageFull,
            "injected partition truncate failure",
        )));
    }
    Ok(())
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn truncate_fault_check() -> Result<()> {
    Ok(())
}

// Test-only sync recording: when armed on this thread, every column
// file fsynced through `sync_all` / dirty-evicted sync is appended to
// a per-thread log, so tests can prove `Table::flush` reaches evicted
// partitions. Zero-shaped in production (the recorder is compiled
// out entirely).
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static SYNC_RECORDING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    static SYNCED_FILES: std::cell::RefCell<Vec<PathBuf>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// Arm/disarm sync recording on the calling thread.
#[cfg(any(test, feature = "fault-inject"))]
pub fn set_sync_recording(on: bool) {
    SYNC_RECORDING.with(|c| c.set(on));
}

/// Drain the calling thread's synced-file log (in sync order).
#[cfg(any(test, feature = "fault-inject"))]
pub fn take_synced_files() -> Vec<PathBuf> {
    SYNCED_FILES.with(|v| std::mem::take(&mut *v.borrow_mut()))
}

pub(crate) fn record_synced_file(path: &Path) {
    #[cfg(any(test, feature = "fault-inject"))]
    {
        if SYNC_RECORDING.with(|c| c.get()) {
            SYNCED_FILES.with(|v| v.borrow_mut().push(path.to_path_buf()));
        }
    }
    #[cfg(not(any(test, feature = "fault-inject")))]
    let _ = path;
}

// ---------------------------------------------------------------------------
// Test/fault-inject pause hook for append-vs-MOVE ordering (H1): when
// armed for a table, an append pauses inside `append_inner` (with its
// `TierWriteGuard` already held) so a test can start a MOVE and prove
// the move waits for the suspended append instead of straddling it.
// One-shot, table-scoped, 60 s safety timeout.
// ---------------------------------------------------------------------------

#[cfg(any(test, feature = "fault-inject"))]
static SYNC_PAUSE_ARMED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static SYNC_PAUSE_REACHED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static SYNC_PAUSE_RELEASE: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static SYNC_PAUSE_TABLE: Mutex<Option<String>> = Mutex::new(None);

/// Arm the one-shot sync pause for `table`: the next
/// `sync_partition_files` for that table pauses after resolving the
/// partition path (and confirming the storage dir exists) but before
/// opening any column file, so a test can relocate/delete the source
/// partition exactly in the resolve->open window of a dirty-sync.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn arm_sync_pause_for(table: &str) {
    SYNC_PAUSE_RELEASE.store(false, Ordering::SeqCst);
    SYNC_PAUSE_REACHED.store(false, Ordering::SeqCst);
    *crate::lock(&SYNC_PAUSE_TABLE) = Some(table.to_string());
    SYNC_PAUSE_ARMED.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn sync_pause_reached() -> bool {
    SYNC_PAUSE_REACHED.load(Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn release_sync_pause() {
    SYNC_PAUSE_RELEASE.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
fn sync_pause_checkpoint(table: &str) {
    if !SYNC_PAUSE_ARMED.load(Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&SYNC_PAUSE_TABLE);
        if armed_for.as_deref() != Some(table) {
            return;
        }
    }
    if !SYNC_PAUSE_ARMED.swap(false, Ordering::SeqCst) {
        return;
    }
    SYNC_PAUSE_REACHED.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !SYNC_PAUSE_RELEASE.load(Ordering::SeqCst) {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    SYNC_PAUSE_REACHED.store(false, Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn sync_pause_checkpoint(_table: &str) {}

#[cfg(any(test, feature = "fault-inject"))]
static APPEND_PAUSE_ARMED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static APPEND_PAUSE_REACHED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static APPEND_PAUSE_RELEASE: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static APPEND_PAUSE_TABLE: Mutex<Option<String>> = Mutex::new(None);

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn arm_append_pause_for(table: &str) {
    APPEND_PAUSE_RELEASE.store(false, Ordering::SeqCst);
    APPEND_PAUSE_REACHED.store(false, Ordering::SeqCst);
    *crate::lock(&APPEND_PAUSE_TABLE) = Some(table.to_string());
    APPEND_PAUSE_ARMED.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn append_pause_reached() -> bool {
    APPEND_PAUSE_REACHED.load(Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn release_append_pause() {
    APPEND_PAUSE_RELEASE.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
fn append_pause_checkpoint(table: &str) {
    if !APPEND_PAUSE_ARMED.load(Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&APPEND_PAUSE_TABLE);
        if armed_for.as_deref() != Some(table) {
            return;
        }
    }
    if !APPEND_PAUSE_ARMED.swap(false, Ordering::SeqCst) {
        return;
    }
    APPEND_PAUSE_REACHED.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !APPEND_PAUSE_RELEASE.load(Ordering::SeqCst) {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    APPEND_PAUSE_REACHED.store(false, Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn append_pause_checkpoint(_table: &str) {}

// Test-only one-shot pause INSIDE `append_inner` AFTER the writer
// is acquired (cached or freshly opened) and BEFORE `write_batch`,
// with the writers lock and the per-partition writer guard (#264)
// held — the exact window of the reviewer's
// `review_flip_mid_append_loses_rows` (#264): a generation switch
// publisher must block on the guard until this append completes.
#[cfg(any(test, feature = "fault-inject"))]
static MID_APPEND_PAUSE_ARMED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static MID_APPEND_PAUSE_REACHED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static MID_APPEND_PAUSE_RELEASE: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static MID_APPEND_PAUSE_TABLE: Mutex<Option<String>> = Mutex::new(None);

/// Arm the one-shot mid-append pause for `table`.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn arm_mid_append_pause_for(table: &str) {
    MID_APPEND_PAUSE_RELEASE.store(false, Ordering::SeqCst);
    MID_APPEND_PAUSE_REACHED.store(false, Ordering::SeqCst);
    *crate::lock(&MID_APPEND_PAUSE_TABLE) = Some(table.to_string());
    MID_APPEND_PAUSE_ARMED.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn mid_append_pause_reached() -> bool {
    MID_APPEND_PAUSE_REACHED.load(Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn release_mid_append_pause() {
    MID_APPEND_PAUSE_RELEASE.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
fn mid_append_pause_checkpoint(table: &str) {
    if !MID_APPEND_PAUSE_ARMED.load(Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&MID_APPEND_PAUSE_TABLE);
        if armed_for.as_deref() != Some(table) {
            return;
        }
    }
    if !MID_APPEND_PAUSE_ARMED.swap(false, Ordering::SeqCst) {
        return;
    }
    MID_APPEND_PAUSE_REACHED.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !MID_APPEND_PAUSE_RELEASE.load(Ordering::SeqCst) {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    MID_APPEND_PAUSE_REACHED.store(false, Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn mid_append_pause_checkpoint(_table: &str) {}

/// Serializes every test that arms the process-global mid-append
/// pause (one table slot): parallel tests would overwrite each
/// other's armed table name and un-park the wrong append.
#[cfg(test)]
pub(crate) static WRITER_GUARD_TEST_SERIAL: Mutex<()> = Mutex::new(());

/// Lock [`WRITER_GUARD_TEST_SERIAL`] (poison-tolerant via
/// [`crate::lock`]).
#[cfg(test)]
pub(crate) fn writer_guard_test_serial() -> std::sync::MutexGuard<'static, ()> {
    crate::lock(&WRITER_GUARD_TEST_SERIAL)
}

// Test-only one-shot pause INSIDE `open_writer`, after the storage
// directory resolution and torn-append recovery but before the
// column-file opens, so a test can flip `CURRENT` to a successor
// generation (and delete the superseded one) exactly in the
// resolve->open window of a writer open. Table-scoped, one-shot,
// 60 s safety timeout, mirroring the append pause above.
#[cfg(any(test, feature = "fault-inject"))]
static OPEN_WRITER_PAUSE_ARMED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static OPEN_WRITER_PAUSE_REACHED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static OPEN_WRITER_PAUSE_RELEASE: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static OPEN_WRITER_PAUSE_TABLE: Mutex<Option<String>> = Mutex::new(None);

/// Arm the one-shot open-writer pause for `table`.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn arm_open_writer_pause_for(table: &str) {
    OPEN_WRITER_PAUSE_RELEASE.store(false, Ordering::SeqCst);
    OPEN_WRITER_PAUSE_REACHED.store(false, Ordering::SeqCst);
    *crate::lock(&OPEN_WRITER_PAUSE_TABLE) = Some(table.to_string());
    OPEN_WRITER_PAUSE_ARMED.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn open_writer_pause_reached() -> bool {
    OPEN_WRITER_PAUSE_REACHED.load(Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn release_open_writer_pause() {
    OPEN_WRITER_PAUSE_RELEASE.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
fn open_writer_pause_checkpoint(table: &str) {
    if !OPEN_WRITER_PAUSE_ARMED.load(Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&OPEN_WRITER_PAUSE_TABLE);
        if armed_for.as_deref() != Some(table) {
            return;
        }
    }
    if !OPEN_WRITER_PAUSE_ARMED.swap(false, Ordering::SeqCst) {
        return;
    }
    OPEN_WRITER_PAUSE_REACHED.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !OPEN_WRITER_PAUSE_RELEASE.load(Ordering::SeqCst) {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    OPEN_WRITER_PAUSE_REACHED.store(false, Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn open_writer_pause_checkpoint(_table: &str) {}

// Test-only one-shot pause INSIDE `truncate_partition_to`, after the
// storage directory resolution and before the `set_len` loop, so a
// test can flip `CURRENT` to a successor generation (and delete the
// superseded one) exactly in the resolve->truncate window (#274).
// Table-scoped, one-shot, 60 s safety timeout, mirroring the open
// pause above. Tests that arm it hold `writer_guard_test_serial`.
#[cfg(any(test, feature = "fault-inject"))]
static TRUNCATE_PAUSE_ARMED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static TRUNCATE_PAUSE_REACHED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static TRUNCATE_PAUSE_RELEASE: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static TRUNCATE_PAUSE_TABLE: Mutex<Option<String>> = Mutex::new(None);

/// Arm the one-shot truncate pause for `table`.
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn arm_truncate_pause_for(table: &str) {
    TRUNCATE_PAUSE_RELEASE.store(false, Ordering::SeqCst);
    TRUNCATE_PAUSE_REACHED.store(false, Ordering::SeqCst);
    *crate::lock(&TRUNCATE_PAUSE_TABLE) = Some(table.to_string());
    TRUNCATE_PAUSE_ARMED.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn truncate_pause_reached() -> bool {
    TRUNCATE_PAUSE_REACHED.load(Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)]
pub fn release_truncate_pause() {
    TRUNCATE_PAUSE_RELEASE.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
fn truncate_pause_checkpoint(table: &str) {
    if !TRUNCATE_PAUSE_ARMED.load(Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&TRUNCATE_PAUSE_TABLE);
        if armed_for.as_deref() != Some(table) {
            return;
        }
    }
    if !TRUNCATE_PAUSE_ARMED.swap(false, Ordering::SeqCst) {
        return;
    }
    TRUNCATE_PAUSE_REACHED.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !TRUNCATE_PAUSE_RELEASE.load(Ordering::SeqCst) {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    TRUNCATE_PAUSE_REACHED.store(false, Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn truncate_pause_checkpoint(_table: &str) {}

#[cfg(any(test, feature = "fault-inject"))]
static LAYOUT_PAUSE_ARMED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static LAYOUT_PAUSE_REACHED: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static LAYOUT_PAUSE_RELEASE: AtomicBool = AtomicBool::new(false);
#[cfg(any(test, feature = "fault-inject"))]
static LAYOUT_PAUSE_TARGET: Mutex<Option<(String, String)>> = Mutex::new(None);

/// Arm the one-shot layout pause for (`table`, `op`): the next
/// layout-touching by-path operation (`close` / `seal` / `compress`
/// prepare / `vacuum` prepare) for that table pauses right after it
/// resolves the partition path (with its tier write guard already
/// held), so a test can run a real MOVE exactly in the
/// resolve->use window (#250).
#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn arm_layout_pause_for(table: &str, op: &str) {
    LAYOUT_PAUSE_RELEASE.store(false, Ordering::SeqCst);
    LAYOUT_PAUSE_REACHED.store(false, Ordering::SeqCst);
    *crate::lock(&LAYOUT_PAUSE_TARGET) = Some((table.to_string(), op.to_string()));
    LAYOUT_PAUSE_ARMED.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn layout_pause_reached() -> bool {
    LAYOUT_PAUSE_REACHED.load(Ordering::SeqCst)
}

#[cfg(any(test, feature = "fault-inject"))]
#[allow(dead_code)] // test/fault-inject API
pub fn release_layout_pause() {
    LAYOUT_PAUSE_RELEASE.store(true, Ordering::SeqCst);
}

#[cfg(any(test, feature = "fault-inject"))]
fn layout_pause_checkpoint(table: &str, op: &str) {
    if !LAYOUT_PAUSE_ARMED.load(Ordering::SeqCst) {
        return;
    }
    {
        let armed_for = crate::lock(&LAYOUT_PAUSE_TARGET);
        if armed_for.as_ref().map(|(t, o)| (t.as_str(), o.as_str())) != Some((table, op)) {
            return;
        }
    }
    if !LAYOUT_PAUSE_ARMED.swap(false, Ordering::SeqCst) {
        return;
    }
    LAYOUT_PAUSE_REACHED.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    while !LAYOUT_PAUSE_RELEASE.load(Ordering::SeqCst) {
        if started.elapsed() > std::time::Duration::from_secs(60) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    LAYOUT_PAUSE_REACHED.store(false, Ordering::SeqCst);
}

#[cfg(not(any(test, feature = "fault-inject")))]
fn layout_pause_checkpoint(_table: &str, _op: &str) {}

// Test-only counters proving reopen cost: full-ts-column scans vs
// O(1) tail reads in `init_sorted_state`.
#[cfg(test)]
thread_local! {
    static TS_FULL_SCANS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    static TS_TAIL_READS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
fn reset_ts_scan_counters() {
    TS_FULL_SCANS.with(|c| c.set(0));
    TS_TAIL_READS.with(|c| c.set(0));
}

#[cfg(test)]
fn ts_full_scans() -> u64 {
    TS_FULL_SCANS.with(|c| c.get())
}

#[cfg(test)]
fn ts_tail_reads() -> u64 {
    TS_TAIL_READS.with(|c| c.get())
}

/// Serialize one already-materialized column as little-endian fixed-width bytes.
fn write_column(writer: &mut BufWriter<File>, data: &ColumnData) -> Result<()> {
    #[cfg(any(test, feature = "fault-inject"))]
    column_write_fault_check()?;
    let mut buffer = Vec::with_capacity(data.len() * data.width());
    match data {
        ColumnData::Bool(values) => buffer.extend_from_slice(values),
        ColumnData::Short(values) => {
            for value in values {
                buffer.extend_from_slice(&value.to_le_bytes());
            }
        }
        ColumnData::Int(values) => {
            for value in values {
                buffer.extend_from_slice(&value.to_le_bytes());
            }
        }
        ColumnData::Long(values) | ColumnData::Timestamp(values) => {
            for value in values {
                buffer.extend_from_slice(&value.to_le_bytes());
            }
        }
        ColumnData::Real(values) => {
            for value in values {
                buffer.extend_from_slice(&value.to_bits().to_le_bytes());
            }
        }
        ColumnData::Float(values) => {
            for value in values {
                buffer.extend_from_slice(&value.to_bits().to_le_bytes());
            }
        }
        ColumnData::Symbol(values) => {
            for value in values {
                buffer.extend_from_slice(&value.to_le_bytes());
            }
        }
        ColumnData::Numeric8(values) => {
            for value in values {
                buffer.extend_from_slice(&value.to_le_bytes());
            }
        }
        ColumnData::Numeric16(values) => {
            for value in values {
                buffer.extend_from_slice(&value.to_le_bytes());
            }
        }
        ColumnData::SymbolStr(_) => {
            return Err(Error::InvalidSymbol(
                "unmaterialized symbol-strings column reached the writer".to_string(),
            ));
        }
        ColumnData::NumericVar(_) => {
            return Err(Error::CorruptColumnFile(
                "numeric-var column reached the fixed-width writer".to_string(),
            ));
        }
        ColumnData::Uuid(values) => {
            for value in values {
                buffer.extend_from_slice(value.as_bytes());
            }
        }
    }
    writer.write_all(&buffer)?;
    Ok(())
}

/// Read a whole timestamp column file as `i64`s (used once when a
/// writer opens a partition written by older code without `.attrs`).
/// Returns `None` for missing/empty/misaligned files.
fn read_ts_file(path: &std::path::Path) -> Option<Vec<i64>> {
    #[cfg(test)]
    TS_FULL_SCANS.with(|c| c.set(c.get() + 1));
    let bytes = fs::read(path).ok()?;
    if bytes.is_empty() || !bytes.len().is_multiple_of(8) {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 8);
    for chunk in bytes.as_chunks::<8>().0 {
        out.push(i64::from_le_bytes(*chunk));
    }
    Some(out)
}

/// Last value of a timestamp column file (O(1) seek), if any.
fn read_ts_tail(path: &std::path::Path) -> Option<Vec<i64>> {
    #[cfg(test)]
    TS_TAIL_READS.with(|c| c.set(c.get() + 1));
    use std::io::{Read, Seek, SeekFrom};
    let mut file = File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    if len < 8 || !len.is_multiple_of(8) {
        return None;
    }
    file.seek(SeekFrom::Start(len - 8)).ok()?;
    let mut buf = [0u8; 8];
    file.read_exact(&mut buf).ok()?;
    Some(vec![i64::from_le_bytes(buf)])
}

/// Open partition writers plus LRU bookkeeping. `open_files` counts
/// this table's cached column files (mirrored process-wide in
/// [`OPEN_WRITER_FILES`]); eviction on insert keeps the process-wide
/// total within [`writer_file_budget`] (see
/// `Table::evict_writers_locked`). `dirty_evicted` holds partitions
/// whose writers were evicted after flushed-but-unsynced appends:
/// `Table::flush` fsyncs them even though no handle is cached
/// (eviction itself deliberately does not fsync — see there).
#[derive(Debug, Default)]
pub(crate) struct WritersState {
    map: HashMap<Date, PartitionWriter>,
    last_used: HashMap<Date, u64>,
    clock: u64,
    open_files: usize,
    dirty_evicted: HashSet<Date>,
    /// The compression count at which each partition was last seen
    /// to be uncompressed (see `refuse_if_compressed_since_checked`).
    uncompressed_at: HashMap<Date, u64>,
}

impl WritersState {
    fn new() -> Self {
        Self::default()
    }

    fn contains(&self, date: Date) -> bool {
        self.map.contains_key(&date)
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.map.len()
    }

    fn touch(&mut self, date: Date) {
        self.clock = self.clock.wrapping_add(1);
        self.last_used.insert(date, self.clock);
    }

    fn get_mut_touch(&mut self, date: Date) -> Option<&mut PartitionWriter> {
        if self.map.contains_key(&date) {
            self.touch(date);
        }
        self.map.get_mut(&date)
    }

    fn insert(&mut self, date: Date, writer: PartitionWriter) {
        if let Some(old) = self.map.remove(&date) {
            self.open_files = self.open_files.saturating_sub(old.file_count());
            OPEN_WRITER_FILES.fetch_sub(old.file_count(), Ordering::SeqCst);
        }
        self.open_files += writer.file_count();
        OPEN_WRITER_FILES.fetch_add(writer.file_count(), Ordering::SeqCst);
        // A cached writer is covered by `Table::flush`'s sync of
        // cached writers, so the date leaves the dirty-evicted set.
        self.dirty_evicted.remove(&date);
        self.map.insert(date, writer);
        self.touch(date);
    }

    pub(crate) fn remove(&mut self, date: Date) -> Option<PartitionWriter> {
        let writer = self.map.remove(&date)?;
        self.open_files = self.open_files.saturating_sub(writer.file_count());
        OPEN_WRITER_FILES.fetch_sub(writer.file_count(), Ordering::SeqCst);
        self.last_used.remove(&date);
        Some(writer)
    }

    /// Mark `date` as flushed-but-unsynced after eviction (or after a
    /// best-effort sync elsewhere failed): `Table::flush` owes it an
    /// fsync of its column files.
    pub(crate) fn mark_dirty(&mut self, date: Date) {
        self.dirty_evicted.insert(date);
    }

    /// Remove and return whether `date` was dirty-evicted.
    fn take_dirty(&mut self, date: Date) -> bool {
        self.dirty_evicted.remove(&date)
    }

    fn values_mut(&mut self) -> impl Iterator<Item = &mut PartitionWriter> {
        self.map.values_mut()
    }

    /// Least-recently-used cached partition date, if any.
    fn lru_date(&self) -> Option<Date> {
        self.last_used
            .iter()
            .min_by_key(|(_, used)| **used)
            .map(|(date, _)| *date)
    }
}

impl Drop for WritersState {
    fn drop(&mut self) {
        // Cached writers held by a dropped table close their files
        // without an explicit remove; keep the process-wide counter
        // honest. Saturating: the counter must never wrap.
        if self.open_files > 0 {
            let n = self.open_files;
            let _ = OPEN_WRITER_FILES.try_update(Ordering::SeqCst, Ordering::SeqCst, |cur| {
                Some(cur.saturating_sub(n))
            });
        }
    }
}

/// A table with a fixed schema, appendable partition by partition.
#[derive(Debug, Clone)]
pub struct Table {
    root: PathBuf,
    name: String,
    schema: Vec<ColumnDef>,
    symbols: Arc<Mutex<SymbolDictionary>>,
    writers: Arc<Mutex<WritersState>>,
    /// Partitions whose auto-seal is currently held off: an open
    /// in-place tx tail, or a standalone statement that may roll
    /// back by truncation. Sealing permutes physical rows, which
    /// would scramble positional tails / statement rows; only the
    /// `append`-triggered auto-seal consults this (explicit seals
    /// defer via the tx registry / commit lock separately).
    auto_seal_holds: Arc<Mutex<HashSet<Date>>>,
    /// Refcounted auto-seal holds for in-flight standalone DELETE
    /// scans (design §12): auto-seal defers a partition whose
    /// DELETE is open (never discards a DELETE for a background
    /// decision). Refcounted — unlike `auto_seal_holds`' plain
    /// set — so releasing a DELETE's hold can never clear a COPY
    /// transaction's hold on the same date.
    delete_holds: Arc<Mutex<HashMap<Date, usize>>>,
    /// `CLUSTER BY` symbol column (Phase 7a), when configured.
    cluster_by: Option<String>,
    /// Shared with the owning [`crate::Database`]: true when the
    /// database was opened read-only (another process holds the
    /// writer lock). Every write path refuses before touching disk.
    read_only: Arc<AtomicBool>,
    /// Shared with the owning [`crate::Database`]: whether this table
    /// may auto-seal older partitions from `append` (DELETE design
    /// §8.4.3 rule 1). False on replicated nodes: layout changes only
    /// through the log, with the leader proposing `SealPartition`.
    auto_seal_allowed: Arc<AtomicBool>,
    /// Leader-preflight view of which dates have already triggered an
    /// auto-seal round (`first_for_date` in replicated mode, where the
    /// leader — not `Table::append` — owns the decision). Reset when
    /// the Raft term changes so a new leader seals older partitions
    /// again (§8.4.3: sealing must resume after a leader change).
    auto_seal_seen: Arc<Mutex<HashSet<Date>>>,
    /// Raft term the `auto_seal_seen` set was built under.
    auto_seal_seen_term: Arc<AtomicU64>,
    /// Set by the SQL catalog when this Table is wrapped in a
    /// `TableHandle`: the catalog owns auto-seal scheduling (it must
    /// also reconcile visible watermarks), so the storage-level
    /// `append` trigger delegates instead of scheduling directly.
    bg_seal_delegated: Arc<AtomicBool>,
    /// Stable table id (`.schema` `#table` header, design §4.1),
    /// derived from the name unless a discovered header supplied one.
    table_id: u64,
    /// Schema version (`.schema` `#version` header; 1 until ALTER).
    schema_version: u64,
    /// Storage-tier registry (hot/warm/cold placement), shared with
    /// the owning [`crate::Database`]; `None` on handles built
    /// outside a Database (unit tests) — those resolve every
    /// partition under `root` exactly as before tiering existed.
    tiers: Option<Arc<crate::tiering::TierRegistry>>,
    /// Partitions recovery skipped as damaged (#468), shared with
    /// the owning [`crate::Database`]; `None` on handles built
    /// outside a Database, which then perform no registry refusal
    /// (their partitions were never recovery-skipped in-process).
    damaged: Option<Arc<crate::database::DamagedRegistry>>,
}

/// Tier-move flush hook for this table's writer cache: syncs + drops
/// the cached writer for the moving date before the copy starts.
struct WriterFlushHook {
    writers: std::sync::Weak<Mutex<WritersState>>,
}

impl crate::tiering::FlushHook for WriterFlushHook {
    fn flush_date(&self, date: Date) -> Result<()> {
        let Some(writers) = self.writers.upgrade() else {
            return Ok(());
        };
        let mut state = crate::lock(&writers);
        if let Some(mut writer) = state.remove(date) {
            let r = writer.sync_all();
            if r.is_err() {
                state.mark_dirty(date);
            }
            return r;
        }
        Ok(())
    }

    fn alive(&self) -> bool {
        self.writers.strong_count() > 0
    }
}

/// `sync_dir` with the directory named on failure (a bare
/// "No such file or directory" from a vanished generation directory
/// must name the exact path; preserves the io kind).
fn sync_dir_named(dir: &Path) -> Result<()> {
    match crate::partition::sync_dir(dir) {
        Err(Error::Io(io)) => Err(crate::error::io_path(io, dir)),
        other => other,
    }
}

/// Name the partition, the generation a writer open resolved, the
/// generation `CURRENT` names now, and the live storage path on a
/// vanished-file failure from [`Table::open_writer`], so the error
/// identifies the exact file/generation instead of a bare ENOENT.
/// Non-NotFound errors pass through unchanged.
fn open_writer_context(e: Error, path: &Path, gen_before: &str, gen_now: &str) -> Error {
    match e {
        Error::Io(io) if io.kind() == std::io::ErrorKind::NotFound => Error::Io(
            std::io::Error::new(
                io.kind(),
                format!(
                    "open writer for partition {} (resolved generation {}, CURRENT now {}, live storage {}): {}",
                    path.display(),
                    gen_before,
                    gen_now,
                    resolve_storage_dir(path).display(),
                    io
                ),
            ),
        ),
        other => other,
    }
}

impl Table {
    pub(crate) fn new(
        root: PathBuf,
        name: String,
        mut schema: Vec<ColumnDef>,
        symbols: Arc<Mutex<SymbolDictionary>>,
        read_only: Arc<AtomicBool>,
        auto_seal_allowed: Arc<AtomicBool>,
    ) -> Self {
        // Unset column ids are assigned positionally (§4.1) so an
        // in-memory `ColumnDef::new` schema compares equal to the
        // v1/v2 `.schema` text parsed back from disk.
        normalize_column_ids(&mut schema);
        let table_id = stable_table_id(&name);
        Table {
            root,
            name,
            schema,
            symbols,
            writers: Arc::new(Mutex::new(WritersState::new())),
            auto_seal_holds: Arc::new(Mutex::new(HashSet::new())),
            delete_holds: Arc::new(Mutex::new(HashMap::new())),
            cluster_by: None,
            read_only,
            auto_seal_allowed,
            auto_seal_seen: Arc::new(Mutex::new(HashSet::new())),
            auto_seal_seen_term: Arc::new(AtomicU64::new(0)),
            bg_seal_delegated: Arc::new(AtomicBool::new(false)),
            table_id,
            schema_version: 1,
            tiers: None,
            damaged: None,
        }
    }

    /// Attach the database's storage-tier registry: partition paths
    /// resolve through the per-date placement map, appends fence on
    /// in-flight moves, reads pin their location, and the writer
    /// cache registers a flush hook for movers.
    pub(crate) fn set_tiers(&mut self, tiers: Arc<crate::tiering::TierRegistry>) {
        self.tiers = Some(Arc::clone(&tiers));
        tiers.register_flush_hook(Arc::new(WriterFlushHook {
            writers: Arc::downgrade(&self.writers),
        }));
    }

    /// Attach the owning database's damaged-partition registry
    /// (#468): every partition access on this handle refuses while
    /// the partition is registered damaged.
    pub(crate) fn set_damaged_registry(&mut self, registry: Arc<crate::database::DamagedRegistry>) {
        self.damaged = Some(registry);
    }

    /// The damaged-partition registry attached to this handle.
    pub(crate) fn damaged_registry(&self) -> Option<&Arc<crate::database::DamagedRegistry>> {
        self.damaged.as_ref()
    }

    /// Loud refusal for a partition recovery skipped as damaged.
    /// Healthy trees (registry empty / partition unregistered) pay
    /// one atomic-flag load in `error_for`.
    fn refuse_if_damaged_path(&self, path: &Path) -> Result<()> {
        let Some(registry) = &self.damaged else {
            return Ok(());
        };
        match registry.error_for(path) {
            Some(msg) => Err(Error::CorruptColumnFile(format!(
                "partition {} is damaged (skipped by recovery): {msg} \
                 — restore it from a backup/snapshot or heal it from a \
                 peer, then reopen (admin verify-data reports the damage)",
                path.display()
            ))),
            None => Ok(()),
        }
    }

    /// The tier registry attached to this handle, if any.
    pub fn tier_registry(&self) -> Option<&Arc<crate::tiering::TierRegistry>> {
        self.tiers.as_ref()
    }

    /// Shared writer-cache state. Move finalization drops a date's
    /// cached writer through this Arc without taking the owning
    /// `Mutex<Table>` (see `DiskMoveBufferHook` in the catalog): a
    /// writer fenced by an in-flight move may hold that mutex while
    /// it waits, so the mover must never block on it.
    pub(crate) fn writers_state(&self) -> Arc<Mutex<WritersState>> {
        Arc::clone(&self.writers)
    }

    /// Stable table id (design §4.1).
    pub fn table_id(&self) -> u64 {
        self.table_id
    }

    /// Schema version (design §4.1; 1 until ALTER lands).
    pub fn schema_version(&self) -> u64 {
        self.schema_version
    }

    /// Adopt the `#table`/`#version` header identity discovered in
    /// a partition `.schema` file (discovery path only).
    pub(crate) fn set_schema_header(&mut self, table_id: u64, version: u64) {
        if table_id != 0 {
            self.table_id = table_id;
        }
        self.schema_version = version;
    }

    /// Whether this table's database is read-only (see the field).
    pub fn is_read_only(&self) -> bool {
        self.read_only.load(Ordering::SeqCst)
    }

    fn ensure_writable(&self) -> Result<()> {
        if self.is_read_only() {
            return Err(Error::ReadOnly(format!(
                "table {:?} at {} is read-only (another process holds the \
                 writer lock); writes are refused",
                self.name,
                self.root.display()
            )));
        }
        Ok(())
    }

    /// Configure (or clear) the `CLUSTER BY` symbol column: sealed
    /// partitions are rewritten sorted by `(cluster_col, ts)` (see
    /// `docs/CLUSTERING.md`). Validates the column exists and is a
    /// Symbol column.
    pub fn set_cluster_by(&mut self, column: Option<String>) -> Result<()> {
        if let Some(col) = &column {
            match self.column(col) {
                Some(def) if def.ty == ColumnType::Symbol => {}
                Some(def) => {
                    return Err(Error::ColumnTypeMismatch {
                        column: col.clone(),
                        expected: ColumnType::Symbol,
                        found: def.ty,
                    })
                }
                None => return Err(Error::UnknownColumn(col.clone())),
            }
        }
        self.cluster_by = column;
        Ok(())
    }

    /// The configured `CLUSTER BY` column, if any.
    pub fn cluster_by(&self) -> Option<&str> {
        self.cluster_by.as_deref()
    }

    /// Cluster column for sealing `date`: table config first, then
    /// the partition's persisted `.attrs` cluster line (offline-
    /// converted partitions stay sealable after reopen).
    fn seal_column_for(&self, root: &Path) -> Option<String> {
        self.cluster_by
            .clone()
            .or_else(|| crate::attributes::read_cluster(root))
    }

    /// Effective cluster column for sealing `date` (table config
    /// first, then the partition's persisted `.attrs` cluster line),
    /// if any. Unvalidated: callers check it names a symbol column.
    pub(crate) fn seal_column_for_date(&self, date: Date) -> Option<String> {
        self.seal_column_for(&self.partition_path(date).ok()?)
    }

    /// Hold (or release) the `append`-triggered auto-seal of `date`
    /// (see the `auto_seal_holds` field). Idempotent: holding an
    /// already-held date or releasing an unheld one is a no-op.
    pub(crate) fn set_auto_seal_hold(&self, date: Date, held: bool) {
        let mut holds = crate::lock(&self.auto_seal_holds);
        if held {
            holds.insert(date);
        } else {
            holds.remove(&date);
        }
    }

    /// Whether `date` is currently auto-seal-held (an in-place COPY
    /// tail is open on it). Vacuum publish consults the same hold:
    /// flipping the generation would scramble the invisible tail's
    /// recorded coordinates exactly like a seal permutation would.
    pub(crate) fn auto_seal_hold(&self, date: Date) -> bool {
        crate::lock(&self.auto_seal_holds).contains(&date)
    }

    /// Hold (or release) the `append`-triggered auto-seal of
    /// `date` for one in-flight standalone DELETE scan (see the
    /// `delete_holds` field). Refcounted: balanced set/release
    /// pairs per scan; releasing past zero is a no-op.
    pub(crate) fn set_delete_hold(&self, date: Date, held: bool) {
        let mut holds = crate::lock(&self.delete_holds);
        if held {
            *holds.entry(date).or_insert(0) += 1;
        } else if let Some(count) = holds.get_mut(&date) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                holds.remove(&date);
            }
        }
    }

    /// Table name (its directory inside each date partition).
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The table schema, in column order.
    pub fn schema(&self) -> &[ColumnDef] {
        &self.schema
    }

    /// Look up one column definition by name.
    pub fn column(&self, name: &str) -> Option<&ColumnDef> {
        self.schema.iter().find(|c| c.name == name)
    }

    /// Type of one column, if it exists.
    pub fn column_type(&self, name: &str) -> Option<ColumnType> {
        self.column(name).map(|c| c.ty)
    }

    /// Intern a symbol in the shared dictionary, returning its index.
    /// Useful before appending raw [`ColumnData::Symbol`] vectors.
    pub fn intern_symbol(&self, symbol: &str) -> Result<u32> {
        crate::lock(&self.symbols).intern(symbol)
    }

    fn partition_path(&self, date: Date) -> Result<PathBuf> {
        match &self.tiers {
            // Hot-only registry: placement is always the hot root,
            // so skip the tier lookup (identical result, no locks).
            Some(registry) if !registry.is_hot_only() => {
                Ok(registry.date_root(date)?.join(&self.name))
            }
            Some(_) => Ok(self.root.join(date.to_string()).join(&self.name)),
            // No live registry (#339): resolve from the persisted tier
            // files under the hot root instead of assuming hot placement,
            // so a partition MOVEd to warm/cold stays reachable.
            // (#343: an unconfigured recorded tier fails closed here.)
            None => Ok(crate::tiering::date_root_on_disk(&self.root, date)?.join(&self.name)),
        }
    }

    /// Let the SQL catalog own background auto-seal for this table.
    pub(crate) fn delegate_bg_seal(&self) {
        self.bg_seal_delegated.store(true, Ordering::SeqCst);
    }

    /// Partition root for the background seal worker.
    pub(crate) fn partition_path_bg(&self, date: Date) -> Result<PathBuf> {
        self.partition_path(date)
    }

    /// Engine data root (parent of the date directories), for the
    /// bg-seal worker's handle registry.
    pub(crate) fn bg_root(&self) -> PathBuf {
        self.root.clone()
    }

    /// Take the writers mutex, flush and drop this date's cached writer,
    /// then run `f` (the short publish) while the lock is held. No append
    /// can land in the generation being superseded, and the next append
    /// reopens on the newly published generation. The lock is released as
    /// soon as `f` returns — the expensive build never takes it.
    pub(crate) fn with_writers_for_seal<R, E>(
        &self,
        date: Date,
        f: impl FnOnce() -> std::result::Result<R, E>,
    ) -> std::result::Result<R, E> {
        let mut writers = crate::lock(&self.writers);
        if let Some(mut writer) = writers.remove(date) {
            if writer.sync_all().is_err() {
                writers.mark_dirty(date);
            }
        }
        f()
    }

    /// Whether the partition for `date` has been sealed (`.closed` marker present).
    pub fn is_closed(&self, date: Date) -> bool {
        // No cached-writer fast path: `Partition::close` seals
        // without dropping this table's writer, so the marker must
        // be statted to answer truthfully (one statx).
        self.partition_path(date)
            .map(|p| p.join(".closed").exists())
            .unwrap_or(false)
    }

    /// Physical row count of `date` from its cached writer, if one
    /// is open (see [`PartitionWriter::rows`]). `None` when no
    /// writer is cached: the caller falls back to the on-disk
    /// metadata count. Read-only: deliberately does not touch the
    /// writer LRU order (a count probe is not a use).
    pub(crate) fn writer_row_count(&self, date: Date) -> Option<usize> {
        crate::lock(&self.writers)
            .map
            .get(&date)
            .map(|w| w.rows as usize)
    }

    /// Whether a writer for `date` is currently cached. The catalog
    /// snapshots the negation before an append to learn whether this
    /// batch is "first for date" — the only appends that can trigger
    /// an auto-seal of older partitions (see `append_inner`), and
    /// therefore the only ones that need the post-append watermark
    /// reconciliation sweep.
    pub(crate) fn has_writer(&self, date: Date) -> bool {
        crate::lock(&self.writers).contains(date)
    }

    /// Whether the live generation for `date` is column-compressed
    /// (carries a `.compression` manifest). Independent of `.closed`:
    /// a compressed generation must refuse writers even if its
    /// `.closed` marker was lost, because creating raw column files
    /// beside `.cz` payloads would corrupt the generation (I7).
    pub(crate) fn partition_generation_is_compressed(&self, date: Date) -> bool {
        let Ok(part) = self.partition_path(date) else {
            return false;
        };
        let storage = resolve_storage_dir(&part);
        crate::compression::generation_is_compressed(&storage)
    }

    /// [`Self::refuse_if_compressed`] for the INSERT path, which must
    /// not make file system calls per statement: the disk is read
    /// again only after something in this process was compressed.
    fn refuse_if_compressed_since_checked(&self, date: Date) -> Result<()> {
        // Read before looking, so a concurrent publish forces another
        // look next time.
        let count = crate::compression::compressions_published();
        if crate::lock(&self.writers).uncompressed_at.get(&date) == Some(&count) {
            return Ok(());
        }
        self.refuse_if_compressed(date)?;
        crate::lock(&self.writers)
            .uncompressed_at
            .insert(date, count);
        Ok(())
    }

    fn refuse_if_compressed(&self, date: Date) -> Result<()> {
        if self.partition_generation_is_compressed(date) {
            return Err(Error::PartitionClosed(date));
        }
        Ok(())
    }

    /// Dates that have a partition directory for this table, sorted ascending.
    pub fn partitions(&self) -> Result<Vec<Date>> {
        let mut dates = std::collections::BTreeSet::new();
        // Tier-aware: a date may live in any configured tier root.
        // Hot-only (or no registry): the plain hot-root sweep, with
        // no tier lock reads or placement-map clone per call.
        let tier_aware = matches!(&self.tiers, Some(registry) if !registry.is_hot_only());
        let roots: Vec<PathBuf> = if tier_aware {
            self.tiers.as_ref().expect("tier-aware").all_roots()
        } else {
            vec![self.root.clone()]
        };
        for root in roots {
            let entries = fs::read_dir(&root).map_err(|e| {
                if e.kind() == std::io::ErrorKind::NotFound {
                    Error::TierUnavailable(format!(
                        "tier root {} is missing or unavailable while listing table {:?} \
                         partitions",
                        root.display(),
                        self.name
                    ))
                } else {
                    Error::Io(e)
                }
            })?;
            for entry in entries {
                let entry = entry?;
                if !entry.path().is_dir() {
                    continue;
                }
                let dir_name = match entry.file_name().into_string() {
                    Ok(name) => name,
                    Err(_) => continue,
                };
                if let Ok(date) = Date::parse(&dir_name) {
                    if root.join(dir_name).join(&self.name).is_dir() {
                        dates.insert(date);
                    }
                }
            }
        }
        // Dates recorded in the placement map whose directory lives
        // in a tier this handle's root sweep could not see (defensive:
        // the map is authoritative for where to look).
        if tier_aware {
            if let Some(registry) = &self.tiers {
                for date in registry.locations().keys() {
                    if self.partition_path(*date)?.is_dir() {
                        dates.insert(*date);
                    }
                }
            }
        }
        Ok(dates.into_iter().collect())
    }

    /// Row count of one partition (see [`Partition::row_count`]).
    pub fn row_count(&self, date: Date) -> Result<usize> {
        self.partition(date)?.row_count()
    }

    /// Validate a raw batch against the schema without side effects: column
    /// count, per-column type, equal lengths, bool values in {0,1,2} (2=NULL), raw symbol
    /// indexes known, symbol strings free of NUL bytes.
    fn validate_batch(&self, columns: &[ColumnData]) -> Result<()> {
        if columns.len() != self.schema.len() {
            return Err(Error::BatchColumnCountMismatch {
                expected: self.schema.len(),
                found: columns.len(),
            });
        }
        let expected_rows = columns.first().map_or(0, ColumnData::len);
        for (definition, data) in self.schema.iter().zip(columns.iter()) {
            if data.column_type() != definition.ty {
                return Err(Error::ColumnTypeMismatch {
                    column: definition.name.clone(),
                    expected: definition.ty,
                    found: data.column_type(),
                });
            }
            if data.len() != expected_rows {
                return Err(Error::BatchLengthMismatch {
                    column: definition.name.clone(),
                    expected: expected_rows,
                    found: data.len(),
                });
            }
            match data {
                ColumnData::Bool(values) => {
                    if let Some(&bad) = values.iter().find(|&&v| v > crate::types::BOOL_NULL) {
                        return Err(Error::InvalidBoolValue(bad));
                    }
                }
                ColumnData::Symbol(values) => {
                    let dictionary = crate::lock(&self.symbols);
                    for &index in values {
                        dictionary.validate_index(index)?;
                    }
                }
                ColumnData::SymbolStr(values) => {
                    for value in values.iter().flatten() {
                        if value.contains('\0') {
                            return Err(Error::InvalidSymbol(value.clone()));
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Intern one `SymbolStr` column into dictionary indexes, in
    /// row order. Shared by the owned ([`Table::materialize`]) and
    /// borrowed ([`Table::materialize_borrowed`]) append paths so
    /// both assign dictionary numbers in exactly the same sequence
    /// (column-major over the batch, first-seen order) — replication
    /// convergence depends on it.
    fn intern_symbol_column(&self, values: &[Option<String>]) -> Result<Vec<u32>> {
        let mut dictionary = crate::lock(&self.symbols);
        // Per-batch repeat cache (Phase 7b), as in
        // `data_to_mem_columns`: capped linear cache over
        // the batch's own strings, dictionary on miss.
        let mut cache: Vec<(&str, u32)> = Vec::new();
        let mut indexes = Vec::with_capacity(values.len());
        for value in values {
            match value {
                Some(symbol) => {
                    let idx = match cache.iter().find(|(c, _)| *c == symbol.as_str()) {
                        Some((_, idx)) => *idx,
                        None => {
                            let idx = dictionary.intern(symbol)?;
                            if cache.len() < 64 {
                                cache.push((symbol.as_str(), idx));
                            }
                            idx
                        }
                    };
                    indexes.push(idx);
                }
                None => indexes.push(SYMBOL_NULL),
            }
        }
        Ok(indexes)
    }

    /// Replace `SymbolStr` columns with interned `Symbol` index columns.
    /// Other columns pass through unchanged. Assumes [`Table::validate_batch`]
    /// already ran, so interning cannot fail on invalid symbol text.
    fn materialize(&self, columns: Vec<ColumnData>) -> Result<Vec<ColumnData>> {
        let mut out = Vec::with_capacity(columns.len());
        for (idx, column) in columns.into_iter().enumerate() {
            match column {
                ColumnData::SymbolStr(values)
                    if self.schema.get(idx).is_some_and(|d| d.is_text_var_column()) =>
                {
                    // Declared TEXT/VARCHAR/... (issue #226): written
                    // as per-partition offsets+blob by the writer;
                    // the global dictionary is never touched.
                    out.push(ColumnData::SymbolStr(values));
                }
                ColumnData::SymbolStr(values) => {
                    let indexes = self.intern_symbol_column(&values)?;
                    out.push(ColumnData::Symbol(indexes));
                }
                other => out.push(other),
            }
        }
        Ok(out)
    }

    /// Borrowed counterpart of [`Table::materialize`]: intern every
    /// `SymbolStr` column in place-order and report the indexes as
    /// per-column overrides (`None` for columns written as-is). The
    /// source batch is only read — no `Vec` or `String` in it is
    /// cloned — which is what replication apply needs on its hot
    /// path (`columns.to_vec()` used to deep-copy the whole record,
    /// string allocations included, only for `materialize` to
    /// immediately replace the symbol columns anyway). Assumes
    /// [`Table::validate_batch`] already ran.
    fn materialize_borrowed(&self, columns: &[ColumnData]) -> Result<Vec<Option<Vec<u32>>>> {
        let mut out = Vec::with_capacity(columns.len());
        for (idx, column) in columns.iter().enumerate() {
            match column {
                ColumnData::SymbolStr(values)
                    if self.schema.get(idx).is_some_and(|d| d.is_text_var_column()) =>
                {
                    // Text-var: no override; the writer encodes the
                    // borrowed strings directly (issue #226).
                    out.push(None);
                }
                ColumnData::SymbolStr(values) => {
                    out.push(Some(self.intern_symbol_column(values)?));
                }
                _ => out.push(None),
            }
        }
        Ok(out)
    }

    /// Shared pre-write gate for the owned and borrowed append
    /// paths: writability, batch-vs-schema validation, the
    /// `.closed` fence, and the compressed-generation refusal.
    /// Runs BEFORE any symbol interning, so a refused append has
    /// no dictionary side effects.
    ///
    /// The `.closed` marker is statted on every append, cached
    /// writer or not: `Partition::close` seals a partition without
    /// dropping this table's cached writer (see its docs), so a
    /// cached writer does NOT prove the partition is still open.
    /// One statx per statement is the price of that public
    /// contract. (An earlier fast path skipped the stat when a
    /// writer was cached and broke exactly that contract —
    /// `tests/validation.rs`; the expensive per-statement probes
    /// worth removing were the partition-metadata opens behind
    /// the physical row count, which the writer-cached count in
    /// `physical_row_count_for_date` eliminates instead.) The
    /// compression refusal stays unconditional but is already
    /// syscall-free unless a compression published in this
    /// process since the partition was last probed.
    fn check_appendable(&self, date: Date, columns: &[ColumnData]) -> Result<()> {
        self.ensure_writable()?;
        // Callers hold a `TierWriteGuard` (acquired by `append` /
        // `append_borrowed` before this check), so no move can be in
        // flight for this date here. A writer cached from before a
        // switch is dropped so the append reopens in the new tier.
        if let Some(registry) = &self.tiers {
            if !registry.is_hot_only() {
                let epoch = registry.epoch(date);
                let mut writers = crate::lock(&self.writers);
                if writers
                    .map
                    .get(&date)
                    .is_some_and(|w| w.tier_epoch != epoch)
                {
                    if let Some(mut writer) = writers.remove(date) {
                        let _ = writer.sync_all();
                    }
                }
            }
        }
        self.validate_batch(columns)?;
        let path = self.partition_path(date)?;
        // #468: never append into (or replay onto) a partition
        // recovery skipped as damaged.
        self.refuse_if_damaged_path(&path)?;
        if path.join(".closed").exists() {
            return Err(Error::PartitionClosed(date));
        }
        // Even with `.closed` lost, a compressed live generation
        // must never gain raw column files (I7).
        self.refuse_if_compressed_since_checked(date)?;
        Ok(())
    }

    /// Initialize `(sorted, last_ts)` for the designated timestamp
    /// column of the partition at `path` from `.attrs` (trusted) plus
    /// the column file tail; computes by scanning existing data once
    /// when no `.attrs` exists (partitions written by older code).
    fn init_sorted_state(
        &self,
        root: &Path,
        storage: &Path,
    ) -> (Option<String>, bool, Option<i64>) {
        let ts_col = self
            .schema
            .iter()
            .find(|c| c.is_timestamp_column())
            .map(|c| c.name.clone());
        let Some(ts_name) = ts_col.clone() else {
            return (None, true, None);
        };
        let ts_path = storage.join(&ts_name);
        // `.attrs` lives at the partition root (generation-independent).
        let flags = crate::attributes::read_attrs(root);
        let recorded = flags.as_ref().and_then(|f| f.get(&ts_name).copied());
        // With the ts flag recorded (eviction and close both persist
        // it) we only need the tail value (O(1)); without it — older
        // partitions, or `.attrs` holding only a cluster line — we
        // scan the existing column once and trust nothing.
        let existing = if recorded.is_some() {
            read_ts_tail(&ts_path)
        } else {
            read_ts_file(&ts_path)
        };
        let sorted = match recorded {
            Some(s) => s,
            None => match &existing {
                Some(values) => !values.windows(2).any(|w| w[0] > w[1]),
                None => true,
            },
        };
        let last_ts = existing.and_then(|v| v.last().copied());
        (ts_col, sorted, last_ts)
    }

    /// Open (creating if needed) the buffered writers for one partition.
    /// Writes `.schema` on first creation; errors if an existing `.schema`
    /// disagrees with this table's schema.
    ///
    /// Generation-switch re-resolution: the attempt resolves the
    /// storage directory from `CURRENT` once. A publish (SEAL /
    /// VACUUM / COMPRESS / ALTER) that flips `CURRENT` and deletes
    /// the superseded generation between that resolution and the
    /// column-file opens would otherwise surface as a bare ENOENT —
    /// or worse, hand back a writer appending into a deleted
    /// generation. Since #264 every production caller holds the
    /// per-partition writer guard across the open (`append_inner`,
    /// `ensure_partition_writer`), and every flip takes the same
    /// guard, so the generation cannot move mid-open there; this
    /// bounded re-resolve is retained only for direct unguarded
    /// callers (tests, offline tools): a NotFound after the
    /// generation moved, or a completed open whose generation
    /// moved under it, drops any partial writer and reopens on the
    /// live generation (bounded; a generation that keeps moving is
    /// a loud error naming the path and both generations, never a
    /// swallowed ENOENT).
    fn open_writer(&self, path: &PathBuf) -> Result<PartitionWriter> {
        self.refuse_if_damaged_path(path)?;
        let mut last: Option<Error> = None;
        let mut last_gen_before = String::new();
        for attempt in 0..3 {
            let _ = attempt;
            let gen_before = crate::partition::live_generation_name(path);
            last_gen_before.clone_from(&gen_before);
            match self.open_writer_once(path) {
                Ok(writer) => {
                    let gen_now = crate::partition::live_generation_name(path);
                    if gen_now == gen_before {
                        return Ok(writer);
                    }
                    #[cfg(feature = "fault-inject")]
                    eprintln!(
                        "[eno120-open] generation switched during writer open for {:?} partition {}: resolved {} at open, CURRENT now {}; reopening (attempt {})",
                        self.name,
                        path.display(),
                        gen_before,
                        gen_now,
                        attempt
                    );
                    drop(writer);
                    last = Some(Error::Io(std::io::Error::other(format!(
                        "partition {} generation switched during writer open (resolved {}, CURRENT now {})",
                        path.display(),
                        gen_before,
                        gen_now
                    ))));
                }
                Err(e) => {
                    let gen_now = crate::partition::live_generation_name(path);
                    let not_found =
                        matches!(&e, Error::Io(io) if io.kind() == std::io::ErrorKind::NotFound);
                    if gen_now != gen_before && not_found {
                        #[cfg(feature = "fault-inject")]
                        eprintln!(
                            "[eno120-open] writer open hit NotFound after generation switch for {:?} partition {}: resolved {} at open, CURRENT now {}; reopening (attempt {}): {}",
                            self.name,
                            path.display(),
                            gen_before,
                            gen_now,
                            attempt,
                            e
                        );
                        last = Some(e);
                        continue;
                    }
                    return Err(open_writer_context(e, path, &gen_before, &gen_now));
                }
            }
        }
        let gen_now = crate::partition::live_generation_name(path);
        Err(open_writer_context(
            last.expect("retry loop runs at least once"),
            path,
            &last_gen_before,
            &gen_now,
        ))
    }

    fn open_writer_once(&self, path: &PathBuf) -> Result<PartitionWriter> {
        // Record the writer-guard entry + epoch BEFORE resolving
        // (#264): if a flip lands during an unguarded open (direct
        // test callers), the epoch mismatch makes the next append
        // reopen instead of trusting this writer.
        let writer_guard = crate::partition::writer_guard_entry(path);
        let gen_epoch = writer_guard.epoch.load(Ordering::SeqCst);
        // Column files live in the live generation directory
        // (`CURRENT` target after a seal; the root itself before).
        let storage = resolve_storage_dir(path);
        // Defence in depth (callers fence first): never create raw
        // column files inside a compressed generation.
        if crate::compression::generation_is_compressed(&storage) {
            return Err(Error::CorruptColumnFile(format!(
                "refusing to open a writer into compressed generation {}",
                storage.display()
            )));
        }
        // F-09 (issue #418) + #426: journal the directory entries
        // of everything newly created at creation time (not per
        // append) — the first append acks rows against these
        // entries, so an unsynced creation can vanish wholesale
        // on power loss. `create_dir_all_synced` syncs the root
        // for a new date entry and the date dir for a new table
        // entry; a failed sync registers the chain unproven and
        // rolls it back best-effort, so a retry re-attempts the
        // syncs instead of trusting the leftover directories.
        // Existing partitions pay no sync (nothing newly created
        // or unproven). Error paths keep the `#264` context via
        // `io_path` naming, preserving the io kind.
        let named = |e: Error, p: &Path| match e {
            Error::Io(io) => crate::error::io_path(io, p),
            other => other,
        };
        crate::partition::create_dir_all_synced(path).map_err(|e| named(e, path))?;
        if storage != *path {
            crate::partition::create_dir_all_synced(&storage).map_err(|e| named(e, &storage))?;
        }
        let schema_path = path.join(".schema");
        // An empty `.schema` is a torn create (kill landed between file
        // creation and write); this handle knows the schema, so rewrite
        // it instead of failing. Non-empty mismatches stay errors.
        if schema_path.exists() && !schema_file_is_empty(&schema_path) {
            let on_disk = read_schema_file(&schema_path)?;
            if on_disk != self.schema {
                return Err(Error::SchemaMismatch(format!(
                    "table {:?} on disk at {} does not match the requested schema",
                    self.name,
                    path.display()
                )));
            }
        } else {
            write_schema_file_with_header(
                &schema_path,
                &self.schema,
                self.table_id,
                self.schema_version,
            )?;
        }
        // Torn-append recovery: a crash mid-batch can leave column files
        // with different lengths. Truncate to the minimum common row
        // count before opening writers (the WAL replay that follows on a
        // replicated node reproduces the rest positionally). A read-only
        // database never truncates (its appends are refused earlier;
        // this is defence in depth).
        //
        // The deferred-cleanup form is load-bearing here: writer opens
        // run on the live append path, concurrently with background
        // seal/vacuum/compress builds staging generations under this
        // same partition root. Full generation cleanup deletes every
        // `.seal-tmp-*`/`.vacuum-tmp-*` dir (and may adopt/flip
        // generations) — run mid-build it wipes the builder's
        // already-written column files, and the builder then publishes
        // the partial generation as the live one (a live `CURRENT`
        // whose column files are missing, surfacing later as
        // `replication log gap` / `corrupt column file`). Generation
        // GC and orphan adoption are startup-only work
        // (`Database::recover_all`, before any builder runs); the
        // append path only needs torn-tail truncation.
        if !self.is_read_only() {
            let _ = recover_partition_dir_deferred_cleanup(path, &self.schema)?;
        }
        // Fault-inject pause between recovery and the column-file
        // opens: the exact resolve->open window a generation switch
        // races (see `open_writer`).
        open_writer_pause_checkpoint(&self.name);
        let (ts_col, ts_sorted, last_ts) = self.init_sorted_state(path, &storage);
        let mut columns = Vec::with_capacity(self.schema.len());
        let mut var_blobs: Vec<Option<BufWriter<File>>> = Vec::with_capacity(self.schema.len());
        let mut var_blob_paths: Vec<Option<PathBuf>> = Vec::with_capacity(self.schema.len());
        let mut var_blob_lens: Vec<u64> = Vec::with_capacity(self.schema.len());
        let mut text_var: Vec<bool> = Vec::with_capacity(self.schema.len());
        let mut paths = Vec::with_capacity(self.schema.len());
        let mut byte_lens = Vec::with_capacity(self.schema.len());
        let mut created_any_column = false;
        for definition in &self.schema {
            let col_path = storage.join(&definition.name);
            if !col_path.exists() {
                created_any_column = true;
            }
            let mut file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&col_path)
                .map_err(|e| crate::error::io_path(e, &col_path))?;
            let mut offsets_len = file.metadata().map(|m| m.len()).unwrap_or(0);
            if definition.is_var_blob_storage() {
                let blob_path = PathBuf::from(crate::types::var_blob_file_name(
                    &col_path.to_string_lossy(),
                ));
                if !blob_path.exists() {
                    created_any_column = true;
                }
                let blob_file = OpenOptions::new()
                    .create(true)
                    .append(true)
                    .open(&blob_path)
                    .map_err(|e| crate::error::io_path(e, &blob_path))?;
                var_blob_lens.push(blob_file.metadata().map(|m| m.len()).unwrap_or(0));
                var_blobs.push(Some(BufWriter::with_capacity(64 * 1024, blob_file)));
                var_blob_paths.push(Some(blob_path));
                // A fresh offsets file starts with one entry (offset[0]
                // = 0): zero rows, empty blob.
                if offsets_len == 0 {
                    file.write_all(&0u64.to_le_bytes())?;
                    offsets_len = 8;
                }
            } else {
                var_blobs.push(None);
                var_blob_paths.push(None);
                var_blob_lens.push(0);
            }
            text_var.push(definition.is_text_var_column());
            byte_lens.push(offsets_len);
            paths.push(col_path);
            columns.push(BufWriter::with_capacity(64 * 1024, file));
        }
        if created_any_column {
            sync_dir_named(&storage)?;
        }
        // Seed the writer's physical row count from the file
        // lengths just opened (post-recovery, so columns agree):
        // the minimum over columns, with the variable-numeric
        // offsets file holding `rows + 1` entries.
        let mut rows: u64 = u64::MAX;
        for (definition, len) in self.schema.iter().zip(byte_lens.iter()) {
            let r = if definition.is_var_blob_storage() {
                (*len / 8).saturating_sub(1)
            } else {
                len / definition.width().max(1) as u64
            };
            rows = rows.min(r);
        }
        let rows = if rows == u64::MAX { 0 } else { rows };
        let ts_idx = self.schema.iter().position(|c| c.is_timestamp_column());
        let tier_epoch = match &self.tiers {
            Some(registry) => path
                .parent()
                .and_then(|d| d.file_name())
                .and_then(|n| Date::parse(&n.to_string_lossy()).ok())
                .map(|d| registry.epoch(d))
                .unwrap_or(0),
            None => 0,
        };
        // Seed per-column local dictionaries (round 2, #226) from the
        // existing blob pair, in record order. Seeding stops at the
        // threshold inside `seed_from`, so a high-cardinality partition
        // registers only its first THRESHOLD distinct literals; the
        // files are read whole because literal bytes for those first
        // occurrences may sit anywhere when the partition is in
        // dictionary mode (writer opens are cached per partition).
        let mut text_dicts: Vec<Option<crate::types::TextLocalDict>> =
            Vec::with_capacity(self.schema.len());
        for definition in &self.schema {
            if definition.is_text_var_column() {
                let mut dict = crate::types::TextLocalDict::new();
                let col_path = storage.join(&definition.name);
                let blob_path = PathBuf::from(crate::types::var_blob_file_name(
                    &col_path.to_string_lossy(),
                ));
                if let (Ok(raw_off), Ok(blob)) = (fs::read(&col_path), fs::read(&blob_path)) {
                    if raw_off.len().is_multiple_of(8) && raw_off.len() > 8 {
                        let offsets: Vec<u64> = raw_off
                            .as_chunks::<8>()
                            .0
                            .iter()
                            .map(|c| u64::from_le_bytes(*c))
                            .collect();
                        dict.seed_from(&offsets, &blob);
                    }
                }
                text_dicts.push(Some(dict));
            } else {
                text_dicts.push(None);
            }
        }
        Ok(PartitionWriter {
            tier_epoch,
            writer_guard,
            gen_epoch,
            columns,
            var_blobs,
            var_blob_paths,
            var_blob_lens,
            text_var,
            text_dicts,
            paths,
            ts_col,
            ts_idx,
            rows,
            ts_sorted,
            last_ts,
            byte_lens,
        })
    }

    /// Persist the ts `sorted` flag into the partition's `.attrs`
    /// (merged with any existing flags/cluster line; skipped when
    /// already correct). Eviction calls this so reopening an evicted
    /// partition is O(1) (tail read) instead of a whole-column scan.
    /// Best-effort like the other `.attrs` writes: a failure only
    /// costs a scan on reopen, never correctness.
    fn persist_ts_attr(path: &Path, ts_name: &str, sorted: bool) {
        let mut flags = crate::attributes::read_attrs(path).unwrap_or_default();
        if flags.get(ts_name) == Some(&sorted) {
            return;
        }
        flags.insert(ts_name.to_string(), sorted);
        let _ = crate::attributes::write_attrs_atomic(path, &flags);
    }

    /// Fsync every column file of `date` by path (used for
    /// dirty-evicted partitions whose writers are no longer cached,
    /// and after truncation of such a partition). Missing storage
    /// directories are a no-op.
    /// Per-date tier write fence for path-resolving write helpers
    /// that run outside `append`: held across resolve+open so a MOVE
    /// finalization (which waits for active writers) cannot switch
    /// and delete the source tree mid-sync. `None` on hot-only
    /// registries (no tier exists to fence against — zero cost).
    /// Callers must NOT hold the writers-cache lock: the mover's
    /// in-fence buffer hook takes that lock, so waiting on the fence
    /// while holding it would wedge both sides.
    ///
    /// #250 rule: every layout-touching by-path operation on `Table`
    /// (close / seal / compress prepare+descriptors / vacuum
    /// prepare+descriptors+whole vacuum / recover / tombstone+layout
    /// probes) holds this guard for its WHOLE by-path operation,
    /// acquired before any writers-lock/resolve. Lock order is
    /// layout guard (outer callers) -> tier write guard -> writers
    /// lock -> commit guard at publish; the guard is reentrant on
    /// the same thread, so nested helpers (dirty sync inside
    /// close/seal/prepare) compose. A concurrent MOVE's copy phase
    /// proceeds in parallel and its finalization catch-up mirrors
    /// the finished operation (marker, sealed/compressed/vacuumed
    /// generation) into the target tier; the guard only ever waits
    /// out the short `moving`/`move_wanted` fence, never the whole
    /// move, and the mover's 30 s finalize drain bound turns a
    /// pathological overlap into a retryable move error, not a hang.
    fn tier_write_guard(&self, date: Date) -> Result<Option<crate::tiering::TierWriteGuard>> {
        match &self.tiers {
            Some(registry) if !registry.is_hot_only() => Ok(Some(registry.begin_write(date)?)),
            _ => Ok(None),
        }
    }

    fn sync_partition_files(&self, date: Date) -> Result<()> {
        // Resolve + open under the tier fence (#243): a MOVE cannot
        // relocate/delete this date's source tree while the guard is
        // held, so the resolved path cannot vanish mid-sync. The
        // epoch check + one retry covers a placement switch that
        // landed just before the guard was acquired (the path was
        // resolved against the old epoch); a still-missing partition
        // after that is reported as a clear retryable tier error,
        // never a raw ENOENT.
        let _tier_guard = self.tier_write_guard(date)?;
        let epoch_before = match &self.tiers {
            Some(registry) if !registry.is_hot_only() => registry.epoch(date),
            _ => 0,
        };
        for attempt in 0..2 {
            match self.sync_partition_files_once(date) {
                Ok(()) => return Ok(()),
                Err(Error::Io(io)) if io.kind() == std::io::ErrorKind::NotFound => {
                    let epoch_now = match &self.tiers {
                        Some(registry) if !registry.is_hot_only() => registry.epoch(date),
                        _ => 0,
                    };
                    if attempt == 0 && epoch_now != epoch_before {
                        continue;
                    }
                    return Err(Error::TierUnavailable(format!(
                        "partition {date} of table {:?} vanished while syncing \
                         under a tier move (tier root missing/unmounted or the \
                         partition was relocated); retry the statement",
                        self.name
                    )));
                }
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    fn sync_partition_files_once(&self, date: Date) -> Result<()> {
        let path = self.partition_path(date)?;
        let storage = resolve_storage_dir(&path);
        if !storage.is_dir() {
            return Ok(());
        }
        // Compressed generations are immutable and were fsynced at
        // publish; never `create(true)` raw column files beside `.cz`.
        if crate::compression::generation_is_compressed(&storage) {
            return Ok(());
        }
        // Fault-inject pause for the resolve->open race (#243).
        sync_pause_checkpoint(&self.name);
        for definition in &self.schema {
            let file_path = storage.join(&definition.name);
            if definition.is_var_blob_storage() {
                // Blob first, then offsets (design §5.4): a dirty
                // eviction must not leave committed offsets pointing
                // at blob bytes that were never made durable.
                let blob_path = PathBuf::from(crate::types::var_blob_file_name(
                    &file_path.to_string_lossy(),
                ));
                if blob_path.exists() {
                    let blob = OpenOptions::new().append(true).open(&blob_path)?;
                    blob.sync_all()?;
                    record_synced_file(&blob_path);
                }
            }
            let file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&file_path)?;
            file.sync_all()?;
            record_synced_file(&file_path);
        }
        Ok(())
    }

    /// Flush and evict least-recently-used writers of *this* table
    /// until `incoming_files` more column files fit under the shared
    /// process-wide [`writer_file_budget`]. Other tables' writers are
    /// not touched here (lock discipline); they evict their own LRU
    /// writers on their next insert, so the shared total converges to
    /// the budget. A single partition whose schema alone exceeds the
    /// budget is still allowed (eviction stops when nothing is left
    /// to evict). Eviction flushes the victim's buffers first and
    /// persists its `.attrs`; on flush error nothing is evicted and
    /// the error propagates, so buffered rows are never silently
    /// dropped. The victim is marked dirty-evicted rather than
    /// fsynced here: fsync-at-eviction would put a sync on the ingest
    /// hot path exactly when writers are cycling, while the deferred
    /// fsync still happens at the next [`Table::flush`] (or close /
    /// seal / truncate of that partition). Must be called with the
    /// writers lock held.
    fn evict_writers_locked(
        &self,
        writers: &mut WritersState,
        incoming_files: usize,
    ) -> Result<()> {
        while open_writer_files_total() + incoming_files > writer_file_budget() {
            let Some(lru) = writers.lru_date() else {
                break;
            };
            let Some(writer) = writers.map.get_mut(&lru) else {
                break;
            };
            writer.flush_buffers()?;
            if let (Some(ts_name), sorted) = (writer.ts_col.clone(), writer.ts_sorted) {
                Self::persist_ts_attr(&self.partition_path(lru)?, &ts_name, sorted);
            }
            writers.mark_dirty(lru);
            if let Some(writer) = writers.remove(lru) {
                drop(writer);
            }
        }
        Ok(())
    }

    /// Ensure the writers for `date` are open (creating the partition
    /// directory/`.schema`/empty column files if needed), evicting
    /// LRU writers to stay under the open-files bound. Used by the
    /// replication leader path as a preflight: `EMFILE`/`ENOSPC`
    /// opening a new partition then surfaces *before* the statement
    /// is WAL-logged, instead of failing mid-apply after earlier
    /// partitions of the statement were already written.
    pub(crate) fn ensure_partition_writer(&self, date: Date) -> Result<()> {
        // Fence on the tier write guard (#243): the partition path is
        // resolved and a writer opened/created below, so a MOVE must
        // not relocate the date between resolve and open (it would
        // recreate the partition in the superseded tier or fail
        // ENOENT). The guard is held for the whole preflight.
        let _tier_guard = self.tier_write_guard(date)?;
        // `.closed` is statted even when a writer is cached:
        // `Partition::close` seals without dropping this table's
        // writer, and this preflight must surface that before the
        // statement is WAL-logged (see `check_appendable`).
        let path = self.partition_path(date)?;
        if path.join(".closed").exists() {
            return Err(Error::PartitionClosed(date));
        }
        self.refuse_if_compressed_since_checked(date)?;
        let mut writers = crate::lock(&self.writers);
        // Writer guard (#264), innermost after `writers`, held
        // across the epoch check + open below.
        let writer_guard = writers
            .map
            .get(&date)
            .map(|w| Arc::clone(&w.writer_guard))
            .unwrap_or_else(|| crate::partition::writer_guard_entry(&path));
        let _writer_guard_lock = writer_guard.mutex.lock();
        if writers.contains(date) {
            let stale = writers
                .map
                .get(&date)
                .is_some_and(|w| w.gen_epoch != writer_guard.epoch.load(Ordering::SeqCst));
            if !stale {
                writers.touch(date);
                return Ok(());
            }
            if let Some(mut stale_writer) = writers.remove(date) {
                let _ = stale_writer.sync_all();
            }
        }
        self.evict_writers_locked(&mut writers, self.schema.len())?;
        let writer = self.open_writer(&path)?;
        writers.insert(date, writer);
        Ok(())
    }

    /// Number of partitions with currently open writers (tests:
    /// proves the open-files bound holds).
    #[cfg(test)]
    pub(crate) fn open_writer_partition_count(&self) -> usize {
        crate::lock(&self.writers).len()
    }

    /// Truncate partition `date` back to `keep_rows` rows: flush and
    /// drop its writer, then shorten every column file to
    /// `keep_rows * width` bytes. Used to roll back a partially
    /// applied replicated statement on the leader (the WAL record is
    /// truncated away in the same operation; see
    /// `Engine::log_and_apply_locked`). A missing partition is a
    /// no-op; a column file missing from the resolved generation is
    /// a loud error unless the shape is the all-missing or the
    /// `keep_rows == 0` COPY segment-rollback shape for the
    /// rolling-back txid passed to `truncate_partition_to_for_txid`
    /// (#274/#287), never a silent skip. The next append
    /// reopens the writer and re-derives sorted/last-ts state from
    /// the truncated files.
    pub(crate) fn truncate_partition_to(&self, date: Date, keep_rows: u64) -> Result<()> {
        self.truncate_partition_to_for_txid(date, keep_rows, None)
    }

    /// `truncate_partition_to` for a caller rolling back one specific
    /// transaction (`rollback_txid = Some(txid)`, the COPY Segment
    /// rollback in `src/sql/tx.rs`, threaded through
    /// `TableHandle::truncate_partition_date_for_txid`): at
    /// `keep_rows == 0` a missing live column is legitimized only by
    /// that txid's complete segment file per missing column plus its
    /// `.seg-<txid>--start` meta (`#287` round 3). Every other caller
    /// goes through `truncate_partition_to` (`None`) and gets the
    /// strict rule: any missing column beside a present file is
    /// `CorruptColumnFile`. Lock order unchanged.
    pub(crate) fn truncate_partition_to_for_txid(
        &self,
        date: Date,
        keep_rows: u64,
        rollback_txid: Option<u64>,
    ) -> Result<()> {
        self.truncate_partition_to_inner(
            date,
            keep_rows,
            rollback_txid.map(crate::partition::SegmentRollbackProof::MetaFile),
        )
    }

    /// `truncate_partition_to_for_txid` for the replicated apply path
    /// (#287 round 4): allocation evidence is the commit record's
    /// recorded start (`committed_start`), not a `--start` meta file
    /// (the replicated path writes none). Legitimizes only when
    /// `committed_start == keep_rows`; completeness checks unchanged.
    pub(crate) fn truncate_partition_to_for_commit_record(
        &self,
        date: Date,
        keep_rows: u64,
        txid: u64,
        committed_start: u64,
    ) -> Result<()> {
        self.truncate_partition_to_inner(
            date,
            keep_rows,
            Some(crate::partition::SegmentRollbackProof::CommitRecord {
                txid,
                start_row: committed_start,
            }),
        )
    }

    fn truncate_partition_to_inner(
        &self,
        date: Date,
        keep_rows: u64,
        proof: Option<crate::partition::SegmentRollbackProof>,
    ) -> Result<()> {
        truncate_fault_check()?;
        // Fence the by-path truncate (#243): the partition path is
        // resolved once below and files are opened by path, so a
        // MOVE must not relocate/delete the tree mid-truncate.
        let _tier_guard = self.tier_write_guard(date)?;
        let path = self.partition_path(date)?;
        // Lock order (#286): exactly `tier -> publish_gate ->
        // writers -> writer_guard` (see `src/partition.rs`). Take
        // `writers` FIRST, then the writer guard inside it — the
        // same order `append_inner` / `ensure_partition_writer`
        // use — so no AB-BA cycle against an append is possible
        // (`writers` is a non-reentrant `std` mutex; the guard's
        // reentrancy does not protect an inversion). The guard is
        // acquired while `writers` is held, flush/drop/`take_dirty`
        // run under both, then `writers` is released and the guard
        // alone is held across `resolve_storage_dir`, the
        // pre-flight check and the whole `set_len` + sync loop.
        // Every generation switch (`flip_current` /
        // `remove_current` plus superseded-generation deletion)
        // takes this same guard, so the generation resolved here
        // cannot be flipped away and deleted between resolve and
        // cut — the window in which the pre-#274 code silently
        // skipped every column and returned `Ok(())` with the
        // rolled-back rows still live in the successor generation.
        let was_dirty;
        let writer_guard: Arc<crate::partition::WriterGuardEntry>;
        let _writer_guard_lock;
        {
            let mut writers = crate::lock(&self.writers);
            writer_guard = writers
                .map
                .get(&date)
                .map(|w| Arc::clone(&w.writer_guard))
                .unwrap_or_else(|| crate::partition::writer_guard_entry(&path));
            _writer_guard_lock = writer_guard.mutex.lock();
            if let Some(writer) = writers.map.get_mut(&date) {
                // Best-effort (#381): the cut below sets absolute
                // lengths and drops this writer, so a flush failure
                // here (the ENOSPC that provoked the rollback) must
                // not abort the truncation before any file is cut.
                let _ = writer.flush_buffers();
            }
            if let Some(writer) = writers.remove(date) {
                drop(writer);
            }
            // The truncation below (set_len + sync, or the dirty sync
            // for unshortened files) makes the partition durable, so
            // it leaves the dirty-evicted set either way.
            was_dirty = writers.take_dirty(date);
        }
        if !path.is_dir() {
            return Ok(());
        }
        let storage = resolve_storage_dir(&path);
        // Test/fault-inject pause in the resolve->truncate window
        // (#274): a generation switch attempted while parked must
        // block on the writer guard held above.
        truncate_pause_checkpoint(&self.name);
        // A compressed generation is immutable whole-file state:
        // truncating its RAW siblings to a smaller row count would
        // corrupt it. Refuse loudly (mirrors `truncate_partition_tail`).
        if crate::compression::generation_is_compressed(&storage) {
            return Err(Error::Unsupported(
                "cannot truncate a compressed partition generation".into(),
            ));
        }
        // Pre-flight (#274, refined #287): under the writer guard
        // the resolved generation cannot move, so missing column
        // files are never the silent-skip signature of the pre-#274
        // bug (every lookup missed the deleted generation, `Ok(())`
        // was returned, and the caller published the untruncated
        // physical count over rolled-back rows). Checked BEFORE the
        // first `set_len` so a loud error never leaves a half-cut
        // partition behind. Missing files stay loud — mirroring
        // `recover_partition_dir`'s refusal of a torn generation —
        // unless the shape is provably not torn:
        //   * every column missing with the storage dir present
        //     (interrupted creation: nothing to cut, the physical
        //     count derives as 0), or
        //   * `keep_rows == 0`, the caller is rolling back a specific
        //     txid (`rollback_txid`), that txid's `.seg-<txid>--start`
        //     meta exists, and each missing live column has its
        //     complete `.seg-<txid>--<column>` segment file (the
        //     COPY-commit rollback shape: renamed columns restored
        //     as empty live placeholders by
        //     `rollback_segment_rename`, not-yet-renamed columns
        //     still only in segment files; cut the present files
        //     to 0).
        // Any other missing column beside a present file — kept
        // rows or not, present files empty or not, complete segments
        // of another/mixed txid or without the start meta aside — is
        // `CorruptColumnFile`: on a torn live generation
        // (`recover_partition_dir` refuses the same directory)
        // `keep_rows == 0` must not silently cut the survivors.
        let storage_exists = storage.is_dir();
        let mut metas: Vec<Option<fs::Metadata>> = Vec::with_capacity(self.schema.len());
        let mut missing_flags: Vec<bool> = Vec::with_capacity(self.schema.len());
        let mut first_missing: Option<PathBuf> = None;
        let mut any_present = false;
        for definition in &self.schema {
            let file_path = storage.join(&definition.name);
            match fs::metadata(&file_path) {
                Ok(meta) => {
                    any_present = true;
                    missing_flags.push(false);
                    metas.push(Some(meta));
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    if first_missing.is_none() {
                        first_missing = Some(file_path);
                    }
                    missing_flags.push(true);
                    metas.push(None);
                }
                Err(e) => return Err(Error::Io(e)),
            }
        }
        if let Some(missing) = &first_missing {
            let copy_rollback_shape = keep_rows == 0
                && crate::partition::missing_columns_have_complete_segments_proof(
                    &path,
                    &self.schema,
                    &missing_flags,
                    proof,
                    keep_rows,
                );
            let missing_allowed = storage_exists && (!any_present || copy_rollback_shape);
            if !missing_allowed {
                return Err(Error::CorruptColumnFile(format!(
                    "truncate_partition_to: column file {} missing from the \
                     live generation while the partition writer guard is held \
                     (keep_rows={keep_rows}, storage_exists={storage_exists}); \
                     refusing to report a rollback that did not cut",
                    missing.display()
                )));
            }
        }
        // #381: plan EVERY cut (and validate every precondition)
        // before the first `set_len`. The previous loop validated
        // lazily per column — `var_blob_len_at` for a torn-short
        // blob failed only after every earlier column had already
        // been shortened, leaving a half-cut partition that live
        // reads reject as corrupt; and a file already shorter than
        // its desired length was silently left short while the
        // rollback reported success. Preconditions that fail here
        // (a present file shorter than `keep_rows` requires, or a
        // blob shorter than `offsets[keep_rows]`) mean acked bytes
        // are already gone: refuse loudly with NOTHING cut, so the
        // caller poisons (outcome unknown) instead of publishing a
        // rollback that did not happen, and boot recovery reconciles
        // the untouched torn shape. The one extension allowed is a
        // zero-length var offsets placeholder at `keep_rows == 0`
        // (COPY segment-rollback shape): extending it to the single
        // zero entry is semantically exact, not fabricated rows.
        struct Cut {
            path: PathBuf,
            desired: u64,
            actual: u64,
        }
        // Nothing-landed case: when EVERY present column already
        // holds fewer complete rows than `keep_rows`, this rollback
        // has nothing to cut — the failed statement never landed
        // its rows (e.g. a positional LogGap whose `start_row` is
        // ahead of the physical count: leader rollback truncates to
        // that ahead `start_row` and must succeed as a no-op, not
        // poison the node). Only when some column DOES hold rows
        // beyond `keep_rows` is a short file evidence of lost acked
        // bytes worth refusing over (plan validation below).
        let mut phys_max_rows: Option<u64> = None;
        for (definition, meta) in self.schema.iter().zip(metas.iter()) {
            let Some(meta) = meta else { continue };
            let rows = if definition.is_var_blob_storage() {
                (meta.len() / 8).saturating_sub(1)
            } else {
                meta.len() / definition.width().max(1) as u64
            };
            phys_max_rows = Some(phys_max_rows.map_or(rows, |m: u64| m.max(rows)));
        }
        if let Some(max_rows) = phys_max_rows {
            if max_rows < keep_rows {
                return Ok(());
            }
        }
        let mut cuts: Vec<Cut> = Vec::new();
        for (definition, meta) in self.schema.iter().zip(metas.iter()) {
            let Some(meta) = meta else {
                continue;
            };
            let file_path = storage.join(&definition.name);
            if definition.is_var_blob_storage() {
                // Offset pairs: keep `keep_rows + 1` offset entries and
                // truncate the blob to `offsets[keep_rows]` (design §5.4).
                let blob_path = PathBuf::from(crate::types::var_blob_file_name(
                    &file_path.to_string_lossy(),
                ));
                let desired_offsets = (keep_rows + 1).saturating_mul(8);
                if meta.len() == 0 && keep_rows == 0 {
                    cuts.push(Cut {
                        path: file_path,
                        desired: desired_offsets,
                        actual: 0,
                    });
                    continue;
                }
                if meta.len() < desired_offsets {
                    return Err(Error::CorruptColumnFile(format!(
                        "truncate_partition_to: column file {} is {} bytes, shorter than the {} bytes keep_rows={keep_rows} requires; acked bytes lost, refusing a half rollback",
                        file_path.display(),
                        meta.len(),
                        desired_offsets
                    )));
                }
                // Validates offsets[keep_rows] against the blob
                // BEFORE any file is cut (see plan comment above).
                let blob_len =
                    crate::partition::var_blob_len_at(&file_path, &blob_path, keep_rows)?;
                cuts.push(Cut {
                    path: file_path,
                    desired: desired_offsets,
                    actual: meta.len(),
                });
                if let Ok(bmeta) = fs::metadata(&blob_path) {
                    cuts.push(Cut {
                        path: blob_path,
                        desired: blob_len,
                        actual: bmeta.len(),
                    });
                }
                continue;
            }
            let desired = keep_rows.saturating_mul(definition.require_fixed_width()? as u64);
            if meta.len() < desired {
                return Err(Error::CorruptColumnFile(format!(
                    "truncate_partition_to: column file {} is {} bytes, shorter than the {} bytes keep_rows={keep_rows} requires; acked bytes lost, refusing a half rollback",
                    file_path.display(),
                    meta.len(),
                    desired
                )));
            }
            cuts.push(Cut {
                path: file_path,
                desired,
                actual: meta.len(),
            });
        }
        // Cut EVERY planned file even when one cut/sync fails: the
        // lengths must move together or the partition is torn.
        // Report the first failure after the last attempt.
        // #388: track real shrinkage so a successful cut can
        // rewrite an existing sidecar under this operation's own
        // provenance (see `write_partition_checksums_trusted`).
        let shrank_any = cuts.iter().any(|c| c.actual > c.desired);
        let mut cut_err: Option<Error> = None;
        for cut in &cuts {
            let step: Result<()> = (|| {
                if cut.actual != cut.desired {
                    if cut.actual < cut.desired {
                        // `actual < desired` reaches here only for the
                        // validated zero-length offsets placeholder
                        // (8 zero bytes = the single entry 0); every
                        // other short file was refused in the plan.
                        // Growing in place cannot strand a mapping.
                        let file = OpenOptions::new().write(true).open(&cut.path)?;
                        file.set_len(cut.desired)?;
                        file.sync_all()?;
                    } else {
                        // Shrink (#420): COW cut — pinned snapshots
                        // keep the old inode, hardlinked siblings
                        // cut along (#428), and an unmaterialisable
                        // copy fails loudly instead of truncating
                        // the pinned inode in place (#429).
                        crate::partition::cut_column_file_to_len(&cut.path, cut.desired)?;
                    }
                    record_synced_file(&cut.path);
                } else if was_dirty {
                    // Unshortened but flushed-but-unsynced (evicted):
                    // sync so a later flush does not miss it.
                    let file = OpenOptions::new().append(true).open(&cut.path)?;
                    file.sync_all()?;
                    record_synced_file(&cut.path);
                }
                Ok(())
            })();
            if let Err(e) = step {
                if cut_err.is_none() {
                    cut_err = Some(e);
                }
            }
        }
        // #434: any cut that actually changed a live file's length
        // (shrink, or the validated zero-placeholder extension) is a
        // non-append mutation — bump the writer-guard epoch under
        // the guard held above, on the error path too (earlier
        // files may already be cut), so a `#382` pre-sync watermark
        // recorded before this rollback truncate can never cover
        // bytes an INSERT later regrows to the recorded length
        // (reviewer case 3; this inner serves the replicated
        // TxCommit rollback at `sql/tx.rs` ~2382). `shrank_any`
        // alone would miss the extension-only shape, hence the
        // `actual != desired` test over every planned cut.
        if cuts.iter().any(|c| c.actual != c.desired) {
            writer_guard.epoch.fetch_add(1, Ordering::SeqCst);
        }
        match cut_err {
            None => {
                if shrank_any && storage.join(crate::partition::CHECKSUMS_FILE).exists() {
                    crate::partition::write_partition_checksums_trusted(&storage, &self.schema)?;
                }
                Ok(())
            }
            Some(e) => Err(e),
        }
    }

    /// Append one batch to the partition for `date`, creating the partition
    /// (directory, `.schema`, column files) on first use.
    ///
    /// The batch must contain exactly one vector per schema column, in schema
    /// order, all of equal length; otherwise an error is returned and nothing
    /// is written. Appending to a sealed partition likewise fails.
    ///
    /// Writes are buffered: call [`Table::flush`] to fsync. Dropping the table
    /// flushes buffers to the OS but does not fsync.
    ///
    /// Returns the number of rows appended.
    pub fn append(&mut self, date: Date, batch: crate::types::Batch) -> Result<usize> {
        let columns = batch.into_columns();
        // H1: acquire the per-date tier write guard before resolving
        // paths / checking appendability and hold it through the whole
        // append, so a concurrent MOVE either waits for this append or
        // runs before it (never straddling the location switch).
        // R5: hot-only registries skip even the inert guard
        // construction (no tier exists to fence against).
        let _tier_write = match &self.tiers {
            Some(registry) if !registry.is_hot_only() => Some(registry.begin_write(date)?),
            _ => None,
        };
        self.check_appendable(date, &columns)?;
        let materialized = self.materialize(columns)?;
        self.append_inner(date, &materialized, &[])
    }

    /// Borrowed-slice counterpart of [`Table::append`] for callers
    /// that only hold `&[ColumnData]` (replication apply): validates
    /// and interns from the borrowed batch and writes straight from
    /// it, cloning nothing — in particular no `SymbolStr` strings.
    /// Semantics (validation, closed/compressed fence, dictionary
    /// durability ordering, rollback on mid-batch failure) are
    /// identical to `append`; see there and [`Table::check_appendable`].
    pub(crate) fn append_borrowed(&mut self, date: Date, columns: &[ColumnData]) -> Result<usize> {
        let _tier_write = match &self.tiers {
            Some(registry) if !registry.is_hot_only() => Some(registry.begin_write(date)?),
            _ => None,
        };
        self.check_appendable(date, columns)?;
        let overrides = self.materialize_borrowed(columns)?;
        self.append_inner(date, columns, &overrides)
    }

    /// Shared write path behind `append`/`append_borrowed`: the
    /// batch is already validated and symbol-materialized — either
    /// owned and fully materialized (`symbol_overrides` empty) or
    /// borrowed with per-column symbol index overrides. The
    /// designated-ts column is a `Timestamp` in both shapes
    /// (validation guarantees the variant matches the schema), so
    /// the sorted-attribute maintenance below reads it from
    /// `columns` either way.
    fn append_inner(
        &mut self,
        date: Date,
        columns: &[ColumnData],
        symbol_overrides: &[Option<Vec<u32>>],
    ) -> Result<usize> {
        let path = self.partition_path(date)?;
        append_pause_checkpoint(&self.name);
        let rows = columns.first().map_or(0, ColumnData::len);
        // Phase 7a auto-seal trigger: the first batch landing in a
        // newer partition seals every still-unsealed older partition
        // of a clustered table. Best-effort — a seal failure never
        // blocks ingest (the partition simply stays ts-ordered).
        // DELETE design §8.4.3 rule 1: on a replicated node nothing
        // seals on its own — the leader proposes SealPartition records
        // that every node applies in log order. Standalone databases
        // keep the historical best-effort local auto-seal unchanged.
        if rows > 0
            && self.cluster_by.is_some()
            && self.auto_seal_allowed.load(Ordering::SeqCst)
            && !self.bg_seal_delegated.load(Ordering::SeqCst)
        {
            let first_for_date = !crate::lock(&self.writers).contains(date);
            if first_for_date {
                self.maybe_auto_seal_older(date);
            }
        }
        // Durability ordering: the symbol dictionary must be durable
        // BEFORE any column bytes referencing newly interned indexes
        // are written. The caller's materialization may have interned new
        // symbols (buffered only); flushing now fsyncs the dictionary
        // iff it is dirty — one fsync per batch that introduces new
        // symbols, none when all symbols already existed (the engine
        // append path already paid exactly this fsync after writing
        // the columns; moving it before the write keeps the count
        // identical, it does not add one per row).
        crate::lock(&self.symbols).flush()?;
        let mut writers = crate::lock(&self.writers);
        // Writer guard (#264), innermost after `writers`: held
        // across writer open + `write_batch` + rollback below, so
        // no generation switch (flip/removal + superseded deletion,
        // all of which take this same per-partition guard) can land
        // between open and write on ANY handle of this partition —
        // including a stale handle an ALTER swap left behind. The
        // entry comes from the cached writer when there is one (no
        // registry lookup on the hot path) or from the shared
        // registry for a fresh open.
        let writer_guard = writers
            .map
            .get(&date)
            .map(|w| Arc::clone(&w.writer_guard))
            .unwrap_or_else(|| crate::partition::writer_guard_entry(&path));
        let _writer_guard_lock = writer_guard.mutex.lock();
        // Stale-cache invalidation without a per-append `CURRENT`
        // read: a switch completed before this append bumped the
        // guard epoch, so a cached writer recorded under an older
        // epoch is aimed at a superseded generation — drop and
        // reopen on the live one.
        if writers.contains(date) {
            let stale = writers
                .map
                .get(&date)
                .is_some_and(|w| w.gen_epoch != writer_guard.epoch.load(Ordering::SeqCst));
            if stale {
                #[cfg(feature = "fault-inject")]
                eprintln!(
                    "[eno120-open] cached writer for {:?} partition {} is on a superseded generation (guard epoch {} != writer epoch {}); reopening",
                    self.name,
                    path.display(),
                    writer_guard.epoch.load(Ordering::SeqCst),
                    writers
                        .map
                        .get(&date)
                        .map(|w| w.gen_epoch)
                        .unwrap_or(u64::MAX)
                );
                if let Some(mut stale_writer) = writers.remove(date) {
                    let _ = stale_writer.sync_all();
                }
            }
        }
        if !writers.contains(date) {
            // Bound open files: evict LRU writers (flushed first) so
            // opening this partition cannot exhaust the process FD
            // limit no matter how many distinct dates were appended.
            self.evict_writers_locked(&mut writers, self.schema.len())?;
            let fresh = self.open_writer(&path)?;
            writers.insert(date, fresh);
        }
        // Fault-inject pause with writers + writer guard held,
        // after writer acquisition and before `write_batch` (#264
        // deterministic mid-append window).
        mid_append_pause_checkpoint(&self.name);
        // Maintain the sorted attribute in O(batch): batch internally
        // non-decreasing and its first value >= the stored last value.
        // Once false it stays false (no re-sorting).
        let prev_sorted;
        let prev_last_ts;
        // #381: capture the PRE-batch tracked lengths before
        // `write_batch`. A successful `write_batch` advances
        // `byte_lens`/`var_blob_lens` to the post-batch lengths
        // (its writes only land in `BufWriter`s); if the flush to
        // the OS right after it then fails (ENOSPC/EIO), rolling
        // back to the writer's *current* lengths would truncate
        // to the failed batch's lengths — `set_len` even extends
        // files whose bytes never landed with zeros — tearing the
        // partition. The rollback below must cut to these values.
        let pre_byte_lens;
        let pre_blob_lens;
        let write_outcome: Result<(bool, Option<String>)> = {
            let writer = writers
                .get_mut_touch(date)
                .expect("writer just opened or already cached");
            prev_sorted = writer.ts_sorted;
            prev_last_ts = writer.last_ts;
            pre_byte_lens = writer.byte_lens.clone();
            pre_blob_lens = writer.var_blob_lens.clone();
            if rows > 0 {
                if let Some(ts_idx) = writer.ts_idx {
                    {
                        if let Some(ColumnData::Timestamp(values)) = columns.get(ts_idx) {
                            let mut ok = writer.ts_sorted;
                            if ok {
                                if let Some(last) = writer.last_ts {
                                    if let Some(&first) = values.first() {
                                        if first < last {
                                            ok = false;
                                        }
                                    }
                                }
                                if ok {
                                    for w in values.windows(2) {
                                        if w[0] > w[1] {
                                            ok = false;
                                            break;
                                        }
                                    }
                                }
                            }
                            writer.ts_sorted = ok;
                            writer.last_ts = values.last().copied();
                        }
                    }
                }
            }
            match writer.write_batch(columns, symbol_overrides) {
                // The ts column name is needed only when the
                // sorted flag flipped (the `.attrs` rewrite below);
                // cloning it per batch was a wasted allocation on
                // every append.
                //
                // Flush userspace buffers to the OS while still
                // holding the writer guard (#264): a publisher that
                // acquires the guard after this append must see the
                // acked rows in the files its revalidation/tail-merge
                // reads; bytes left only in `BufWriter` would be
                // invisible to it and then written into the
                // superseded generation on drop. This is a `write()`
                // per column, not an fsync — statement-level sync
                // counts are unchanged.
                Ok(()) => match writer.flush_buffers() {
                    Ok(()) => Ok((
                        writer.ts_sorted,
                        if writer.ts_sorted != prev_sorted {
                            writer.ts_col.clone()
                        } else {
                            None
                        },
                    )),
                    Err(e) => Err(e),
                },
                Err(e) => Err(e),
            }
        };
        let (new_sorted, ts_name_for_attrs) = match write_outcome {
            Ok(v) => v,
            Err(e) => {
                // F-07: a mid-batch write failure (e.g. ENOSPC on
                // column 3) must not leave earlier columns holding
                // the failed batch while the cached writer carries
                // the pre-advanced ts state — a retry would then
                // splice failed-batch values into early columns and
                // retry values into late ones (Franken-rows).
                // Restore ts state, evict the writer (dropping it
                // flushes its buffers to the OS), truncate every
                // column back to its pre-batch length and sync, so
                // the next append reopens via `recover_partition_dir`
                // on aligned files.
                match writers.remove(date) {
                    Some(mut writer) => {
                        writer.ts_sorted = prev_sorted;
                        writer.last_ts = prev_last_ts;
                        let paths = writer.paths.clone();
                        let blob_paths = writer.var_blob_paths.clone();
                        // Drop first (its buffer flush is best-effort
                        // and ignored, as before), then cut every file
                        // to the PRE-batch lengths captured above —
                        // never the writer's current lengths, which a
                        // successful `write_batch` already advanced
                        // before the failing flush (#381).
                        drop(writer);
                        // Attempt EVERY file even when one fails: a
                        // sync error on column 1 must not skip the
                        // cut on columns 2..n and leave a torn
                        // partition behind. Shrinking (`set_len` to a
                        // smaller length) needs no free space, so an
                        // ENOSPC that caused the append failure does
                        // not block the rollback cuts themselves. A
                        // file already SHORTER than its pre-batch
                        // length has lost acked bytes: never extend
                        // it with zeros (that fabricates rows) —
                        // record the loss and keep cutting the rest.
                        let mut rollback_err: Option<Error> = None;
                        let mut rollback_cut_any = false;
                        let cut_one = |p: &PathBuf,
                                       len: u64,
                                       rollback_err: &mut Option<Error>,
                                       cut_any: &mut bool| {
                            let step: Result<()> = (|| {
                                let actual = fs::metadata(p)?.len();
                                if actual < len {
                                    return Err(Error::CorruptColumnFile(format!(
                                            "{}: {} bytes on disk is shorter than the pre-batch length {len}; acked bytes lost, refusing to fabricate the tail with zeros",
                                            p.display(),
                                            actual
                                        )));
                                }
                                if actual > len {
                                    *cut_any = true;
                                    // #420: COW rollback cut (pinned
                                    // mmaps keep the old inode); a
                                    // copy that cannot materialise
                                    // under the ENOSPC that provoked
                                    // the rollback fails here and is
                                    // reported with the append error
                                    // below, never an in-place cut
                                    // under a pinned reader (#429).
                                    crate::partition::cut_column_file_to_len(p, len)?;
                                }
                                Ok(())
                            })();
                            if let Err(rb) = step {
                                if rollback_err.is_none() {
                                    *rollback_err = Some(rb);
                                }
                            }
                        };
                        for (p, len) in paths.iter().zip(pre_byte_lens.iter()) {
                            cut_one(p, *len, &mut rollback_err, &mut rollback_cut_any);
                        }
                        for (p, len) in blob_paths
                            .iter()
                            .zip(pre_blob_lens.iter())
                            .filter_map(|(p, l)| p.as_ref().map(|p| (p, l)))
                        {
                            cut_one(p, *len, &mut rollback_err, &mut rollback_cut_any);
                        }
                        // #434: rolling a failed batch back is a
                        // truncate of live column files under the
                        // writer guard held by this append — bump
                        // the epoch when any file was actually cut,
                        // so a `#382` watermark recorded before the
                        // failed batch cannot cover the regrown
                        // tail. The writer was already evicted
                        // above, so no live writer goes stale here
                        // beyond the designed reopen.
                        if rollback_cut_any {
                            writer_guard.epoch.fetch_add(1, Ordering::SeqCst);
                        }
                        let rollback: Result<()> = match rollback_err {
                            None => Ok(()),
                            Some(rb) => Err(rb),
                        };
                        match rollback {
                            Ok(()) => {}
                            Err(rb) => {
                                writers.mark_dirty(date);
                                return Err(Error::Io(std::io::Error::other(format!(
                                    "append failed ({e}); column rollback to \\
                                     pre-batch lengths also failed ({rb})"
                                ))));
                            }
                        }
                    }
                    None => {
                        writers.mark_dirty(date);
                    }
                }
                return Err(e);
            }
        };
        // Phase 7b: only rewrite `.attrs` when the sorted flag actually
        // changed. When it is unchanged the persisted state is already
        // correct — or absent, in which case reopening recomputes the
        // flag by scanning the column (see `init_sorted_state`).
        if rows > 0 && new_sorted != prev_sorted {
            if let Some(ts_name) = ts_name_for_attrs {
                let mut flags = crate::attributes::read_attrs(&path).unwrap_or_default();
                flags.insert(ts_name, new_sorted);
                let _ = crate::attributes::write_attrs_atomic(&path, &flags);
            }
        }
        Ok(rows)
    }

    /// Partitions an auto-seal round triggered by `before` would seal:
    /// unsealed, unclosed, unheld dates strictly older than `before`.
    /// Pure/plumbing only — no files are touched. Shared by the
    /// standalone `append` trigger and the replicated leader preflight
    /// (design §8.4.3 rule 2), so both pick exactly the same dates.
    pub(crate) fn auto_seal_targets(&self, before: Date) -> Vec<Date> {
        let Some(col) = self.cluster_by.clone() else {
            return Vec::new();
        };
        let Ok(dates) = self.partitions() else {
            return Vec::new();
        };
        // Held partitions (open in-place tx tails, in-flight
        // statements) must not be permuted: abort / rollback
        // truncation addresses rows positionally. An open DELETE
        // scan holds its partitions the same way (design §12:
        // auto-seal defers, never discards).
        let holds = crate::lock(&self.auto_seal_holds).clone();
        let delete_holds: HashSet<Date> = crate::lock(&self.delete_holds).keys().copied().collect();
        let mut out = Vec::new();
        for date in dates {
            if date >= before || holds.contains(&date) || delete_holds.contains(&date) {
                continue;
            }
            let Ok(root) = self.partition_path(date) else {
                continue;
            };
            if root.join(".closed").exists() {
                continue;
            }
            let storage = resolve_storage_dir(&root);
            if crate::attributes::PartedIndex::load(&storage, &col)
                .ok()
                .flatten()
                .is_some()
            {
                continue;
            }
            out.push(date);
        }
        out
    }

    /// Seal every unsealed, unclosed partition strictly older than
    /// `before` (best effort; see `append`).
    pub(crate) fn maybe_auto_seal_older(&self, before: Date) {
        if self.cluster_by.is_none() {
            return;
        }
        for date in self.auto_seal_targets(before) {
            // Background build: the rollover INSERT only captures a
            // cheap fence and enqueues; the streaming permutation and
            // rewrite run off the INSERT path (bg-seal module).
            crate::bg_seal::schedule_table(self, date);
        }
    }

    /// Leader-only preflight (design §8.4.3 rule 2): given the dates a
    /// replicated Append batch touches and the current Raft term,
    /// return the newest date that is "first for date" on this leader
    /// and should trigger one auto-seal round. The set is reset on a
    /// term change so a newly elected leader seals older partitions
    /// again instead of leaving them unsorted for ever. Mirrors the
    /// `first_for_date` test in `append` (which is disabled on
    /// replicated nodes) without touching files.
    pub(crate) fn leader_auto_seal_trigger(&self, dates: &[Date], term: u64) -> Option<Date> {
        if self.cluster_by.is_none() || dates.is_empty() {
            return None;
        }
        let mut seen = crate::lock(&self.auto_seal_seen);
        if self.auto_seal_seen_term.swap(term, Ordering::SeqCst) != term {
            seen.clear();
        }
        let mut trigger = None;
        for &date in dates {
            if seen.insert(date) {
                trigger = Some(trigger.map_or(date, |t: Date| t.max(date)));
            }
        }
        trigger
    }

    /// Seal the partition for `date` clustered by the configured
    /// `CLUSTER BY` column (or the column persisted in its `.attrs`
    /// by an earlier/offline seal): rewrites the body sorted by
    /// `(sym, ts)` with a parted index (see `docs/CLUSTERING.md`).
    ///
    /// The partition stays open for appends afterwards — later rows
    /// form the tail segment. Errors if the table has no cluster
    /// column configured or persisted. Idempotent.
    pub fn seal_partition(&self, date: Date) -> Result<SealOutcome> {
        self.ensure_writable()?;
        // Fence the whole by-path seal (#250): the guard is held
        // across resolve + writer drop + generation rewrite, so a
        // MOVE finalization waits for the seal to publish and its
        // catch-up then mirrors the sealed tree into the target
        // tier. Acquired before the writers lock (lock order).
        let _tier_guard = self.tier_write_guard(date)?;
        let root = self.partition_path(date)?;
        layout_pause_checkpoint(&self.name, "seal");
        let Some(col) = self.seal_column_for(&root) else {
            return Err(Error::Unsupported(format!(
                "table {:?} has no CLUSTER BY column configured",
                self.name
            )));
        };
        // #307: sealing a date with no partition (or a partition
        // holding zero physical rows) is a no-op that creates
        // nothing — like VACUUM — instead of materialising a
        // skeleton partition for a date that holds no data.
        if !root.is_dir() || crate::partition::live_partition_rows(&root, &self.schema) == 0 {
            return Ok(SealOutcome {
                date: Some(date),
                rows: 0,
                symbols: 0,
                generation: String::new(),
                already_sealed: true,
                elapsed_ms: 0,
            });
        }
        // Flush + drop this date's writer so no handle points at the
        // superseded generation while files are rewritten.
        let was_dirty: bool;
        {
            let mut writers = crate::lock(&self.writers);
            was_dirty = writers.take_dirty(date);
            if let Some(mut writer) = writers.remove(date) {
                writer.sync_all()?;
            }
        }
        if was_dirty {
            self.sync_partition_files(date)?;
        }
        fs::create_dir_all(&root)?;
        let schema_file = root.join(".schema");
        if !schema_file.exists() || schema_file_is_empty(&schema_file) {
            write_schema_file_with_header(
                &schema_file,
                &self.schema,
                self.table_id,
                self.schema_version,
            )?;
        }
        let mut outcome = seal_partition_dir(&root, &self.schema, &col)?;
        outcome.date = Some(date);
        Ok(outcome)
    }

    /// Flush + drop `date`'s writer and return `(partition_root,
    /// schema)` for a lock-free compression build (COMPRESSION §6):
    /// the caller runs `compress_partition_dir` WITHOUT holding the
    /// table lock, passing the commit lock as the publish lock so
    /// INSERTs keep flowing during encoding.
    pub(crate) fn prepare_compress(&self, date: Date) -> Result<(PathBuf, Vec<ColumnDef>)> {
        self.ensure_writable()?;
        // Fence resolve + flush (#250). Callers that build on the
        // returned root must hold their own tier guard across the
        // build+publish (catalog `compress_partition_date`, the
        // leader prediction in `compress_entries`); standalone SQL
        // COMPRESS additionally holds layout guards.
        let _tier_guard = self.tier_write_guard(date)?;
        let root = self.partition_path(date)?;
        layout_pause_checkpoint(&self.name, "compress");
        if !root.is_dir() {
            return Err(Error::Unsupported(format!(
                "partition {} for table {:?} does not exist",
                root.display(),
                self.name
            )));
        }
        let was_dirty: bool;
        {
            let mut writers = crate::lock(&self.writers);
            was_dirty = writers.take_dirty(date);
            if let Some(mut writer) = writers.remove(date) {
                writer.sync_all()?;
            }
        }
        if was_dirty {
            self.sync_partition_files(date)?;
        }
        Ok((root, self.schema.clone()))
    }

    /// Source layout descriptor for a compress of `date`, or `None`
    /// when the live generation is already compressed. Eligibility
    /// failures (open partition, live tombstone) are errors.
    pub(crate) fn compress_source_desc(
        &self,
        date: Date,
    ) -> Result<Option<crate::partition::LayoutDesc>> {
        // Fence the by-path descriptor read (#250): a MOVE must not
        // switch/delete the source tree between resolve and read.
        let _tier_guard = self.tier_write_guard(date)?;
        let root = self.partition_path(date)?;
        if !root.is_dir() {
            return Err(Error::Unsupported(format!(
                "partition {} for table {:?} does not exist",
                root.display(),
                self.name
            )));
        }
        crate::compression::check_compressible(&root, &self.schema, true)
    }

    /// Flush + drop `date`'s writer and return `(partition_root,
    /// schema)` for a lock-free vacuum build/prediction.
    pub(crate) fn prepare_vacuum(&self, date: Date) -> Result<(PathBuf, Vec<ColumnDef>)> {
        self.ensure_writable()?;
        // Fence resolve + flush (#250), as in `prepare_compress`.
        let _tier_guard = self.tier_write_guard(date)?;
        let root = self.partition_path(date)?;
        layout_pause_checkpoint(&self.name, "vacuum");
        if !root.is_dir() {
            return Err(Error::Unsupported(format!(
                "partition {} for table {:?} does not exist",
                root.display(),
                self.name
            )));
        }
        let was_dirty: bool;
        {
            let mut writers = crate::lock(&self.writers);
            was_dirty = writers.take_dirty(date);
            if let Some(mut writer) = writers.remove(date) {
                writer.sync_all()?;
            }
        }
        if was_dirty {
            self.sync_partition_files(date)?;
        }
        Ok((root, self.schema.clone()))
    }

    /// Log-position fence for a replicated vacuum of `date`
    /// (#404 F1: source layout + overlay identities, no predicted
    /// post-state; `None` = nothing reclaimable, log nothing).
    pub(crate) fn vacuum_record_fence(
        &self,
        date: Date,
    ) -> Result<Option<crate::vacuum::VacuumRecordFence>> {
        // Fence the by-path descriptor read (#250).
        let _tier_guard = self.tier_write_guard(date)?;
        let root = self.partition_path(date)?;
        if !root.is_dir() {
            return Err(Error::Unsupported(format!(
                "partition {} for table {:?} does not exist",
                root.display(),
                self.name
            )));
        }
        crate::vacuum::vacuum_record_fence(&root, &self.schema)
    }

    /// Synchronously vacuum `date`: build lock-free, publish under
    /// the writers guard. No-op when nothing is reclaimable.
    pub fn vacuum_partition(&self, date: Date) -> Result<crate::vacuum::VacuumOutcome> {
        self.ensure_writable()?;
        // Fence the WHOLE synchronous vacuum (#250): prepare, fence
        // read, lock-free build and publish all run on the root
        // resolved here, so a MOVE finalization must wait for the
        // publish (its catch-up then mirrors the vacuumed tree).
        // `prepare_vacuum`'s own guard nests reentrantly.
        let _tier_guard = self.tier_write_guard(date)?;
        let (root, schema) = self.prepare_vacuum(date)?;
        for _ in 0..3 {
            let fence = crate::vacuum::vacuum_fence_of(&root, &schema, self.schema_version())?;
            let below = fence
                .deleted
                .as_ref()
                .map_or(0, |d| d.deleted_below(fence.rows));
            if below == 0 {
                return Ok(crate::vacuum::VacuumOutcome {
                    rows: fence.rows,
                    generation: fence.generation,
                    deleted_removed: 0,
                    elapsed_ms: 0,
                    already_vacuumed: true,
                    superseded_cleanup: Vec::new(),
                });
            }
            let built = crate::vacuum::build_vacuum_generation(&root, &schema, fence, true)?;
            let tmp_dir = built.tmp_dir.clone();
            let decoded_dir = built.decoded_dir.clone();
            let result = self.with_writers_for_seal(date, || {
                crate::vacuum::publish_built_vacuum(&root, &schema, built, true)
            });
            match result {
                Ok(mut o) => {
                    // Writers guard released: deferred superseded
                    // cleanup runs here, never under the guard.
                    crate::vacuum::run_superseded_cleanup(&root, &o.superseded_cleanup);
                    o.superseded_cleanup.clear();
                    return Ok(o);
                }
                Err(Error::SchemaChanged(_)) => {
                    let _ = std::fs::remove_dir_all(&tmp_dir);
                    if let Some(d) = &decoded_dir {
                        let _ = std::fs::remove_dir_all(d);
                    }
                    continue;
                }
                Err(e) => {
                    let _ = std::fs::remove_dir_all(&tmp_dir);
                    if let Some(d) = &decoded_dir {
                        let _ = std::fs::remove_dir_all(d);
                    }
                    return Err(e);
                }
            }
        }
        Err(Error::SchemaChanged(format!(
            "partition {} changed during vacuum; retry VACUUM",
            root.display()
        )))
    }

    /// Like [`Self::compress_source_desc`] but an *open* partition is
    /// not an error: the SQL `COMPRESS TABLE` preflight uses this for
    /// older-than-newest dates it will close itself as part of the
    /// command (the close is logged/replicated separately, exactly
    /// like `Engine::close_partition`). The tombstone refusal still
    /// applies here; callers that will seal-vacuum via the close
    /// consult [`Self::has_live_tombstone`] instead.
    pub(crate) fn compress_source_desc_maybe_open(
        &self,
        date: Date,
    ) -> Result<Option<crate::partition::LayoutDesc>> {
        // Fence the by-path descriptor read (#250).
        let _tier_guard = self.tier_write_guard(date)?;
        let root = self.partition_path(date)?;
        if !root.is_dir() {
            return Err(Error::Unsupported(format!(
                "partition {} for table {:?} does not exist",
                root.display(),
                self.name
            )));
        }
        crate::compression::check_compressible(&root, &self.schema, false)
    }

    /// Whether `date` carries a live tombstone pointer (see
    /// [`crate::compression::partition_has_live_tombstone`]).
    pub(crate) fn has_live_tombstone(&self, date: Date) -> Result<bool> {
        // Fence the by-path probe (#250): the descriptor must name
        // the live tree, not a tree a MOVE just deleted.
        let _tier_guard = self.tier_write_guard(date)?;
        crate::compression::partition_has_live_tombstone(&self.partition_path(date)?, &self.schema)
    }

    /// Current layout descriptor of `date`'s partition.
    pub(crate) fn layout_desc_for(&self, date: Date) -> Result<crate::partition::LayoutDesc> {
        let _tier_guard = self.tier_write_guard(date)?;
        crate::partition::current_layout_desc(&self.partition_path(date)?)
    }

    /// Convenience wrapper around [`Table::append`] taking raw column vectors.
    pub fn append_columns(&mut self, date: Date, columns: Vec<ColumnData>) -> Result<usize> {
        self.append(date, crate::types::Batch::new(columns))
    }

    /// Flush buffered appends to the OS (without fsync) so memory-mapped
    /// readers, including readers through a different `Table` handle, observe
    /// rows appended so far. [`Table::flush`] additionally fsyncs.
    pub fn flush_buffers(&self) -> Result<()> {
        let mut writers = crate::lock(&self.writers);
        for writer in writers.values_mut() {
            writer.flush_buffers()?;
        }
        Ok(())
    }

    /// Flush+fsync the symbol dictionary and flush column buffers to
    /// the OS, **in that order**: the dictionary must be durable
    /// before the columns that reference it (a crash must never leave
    /// column indexes pointing past the persisted dictionary;
    /// replication apply relies on this ordering with the WAL).
    /// `append` already fsyncs the dictionary before writing column
    /// bytes, so this is normally a dirty-check no-op. Flush only
    /// `date`'s column buffers (Phase 7b): the append path flushes
    /// just the partition it appended to instead of every open
    /// writer. Each append flushes its own partition, so readers still
    /// observe every appended row. Symbol flushing is dirty-tracked by
    /// [`crate::SymbolDictionary::flush`].
    pub(crate) fn flush_partition_buffers_and_symbols(&self, date: Date) -> Result<()> {
        crate::lock(&self.symbols).flush()?;
        let mut writers = crate::lock(&self.writers);
        if let Some(writer) = writers.get_mut_touch(date) {
            writer.flush_buffers()?;
        }
        Ok(())
    }

    /// Flush and drop the cached writer for `date` (closing its
    /// files) so a zero-copy segment publish can rename new column
    /// files into place: a writer still holding the replaced inode
    /// open would append into an unlinked file and lose rows
    /// silently. The partition is marked dirty-evicted so the next
    /// `flush()` fsyncs the renamed files by path.
    pub(crate) fn drop_writer_for_date(&self, date: Date) -> Result<()> {
        let mut writers = crate::lock(&self.writers);
        if let Some(mut writer) = writers.remove(date) {
            writer.flush_buffers()?;
        }
        if self.partition_path(date)?.is_dir() {
            writers.mark_dirty(date);
        }
        Ok(())
    }

    /// Flush+fsync the symbol dictionary first, then flush buffered
    /// appends to disk and fsync every open column file (dictionary
    /// durability precedes the columns referencing it; see
    /// [`Table::flush_partition_buffers_and_symbols`]).
    pub fn flush(&self) -> Result<()> {
        if self.is_read_only() {
            return Ok(()); // read-only tables hold no writers/dictionary writer
        }
        crate::lock(&self.symbols).flush()?;
        let dirty: Vec<Date> = {
            let mut writers = crate::lock(&self.writers);
            for writer in writers.values_mut() {
                writer.sync_all()?;
            }
            // Partitions whose writers were evicted after appends were
            // flushed to the OS but never fsynced (snapshot creation and
            // WAL compaction rely on this reaching them).
            let mut dirty: Vec<Date> = writers.dirty_evicted.drain().collect();
            dirty.sort();
            dirty
        };
        // Sync dirty-evicted partitions by path WITHOUT holding the
        // writers-cache lock (#243): the by-path sync resolves the
        // tier path and fences on `begin_write`, and waiting on that
        // fence while holding the writers lock would wedge against
        // the mover's in-fence buffer-drop hook (which needs the
        // writers lock). Cached-writer `sync_all` above stays under
        // the lock (fd-based, cannot hit a relocated path).
        for (i, date) in dirty.iter().enumerate() {
            if let Err(e) = self.sync_partition_files(*date) {
                // Keep the failed and not-yet-attempted partitions
                // dirty so a retrying flush still reaches them.
                crate::lock(&self.writers)
                    .dirty_evicted
                    .extend(dirty[i..].iter().copied());
                return Err(e);
            }
        }
        Ok(())
    }

    /// Make every append so far power-loss durable: flush + fsync
    /// the symbol dictionary, every open column file, and any
    /// evicted-but-unsynced partition (exactly [`Table::flush`]).
    ///
    /// Durability contract (audit F6): in library mode WITHOUT a
    /// WAL attached, [`Table::append`] alone does NOT fsync the
    /// column files — an acknowledged append can still be lost or
    /// torn by power loss (torn tails reconcile by length on
    /// reopen, i.e. silent loss of acked rows). Call `sync()`
    /// after appends whose survival matters. (With a WAL attached
    /// — server mode — acks ride the WAL fsync and replay
    /// reconstructs the columns, so this is not needed per append.)
    pub fn sync(&self) -> Result<()> {
        self.flush()
    }

    /// Flush and drop every cached partition writer (ALTER/RENAME
    /// publish flushes writers, then drops them before generation
    /// flips / directory renames so no stale writer can append into
    /// a superseded generation and no open handle blocks the rename
    /// on Windows).
    pub(crate) fn drop_all_writers(&self) {
        loop {
            let date = {
                let writers = crate::lock(&self.writers);
                writers.map.keys().next().copied()
            };
            let Some(date) = date else { break };
            let mut writers = crate::lock(&self.writers);
            if let Some(mut writer) = writers.remove(date) {
                let _ = writer.flush_buffers();
            }
        }
    }

    /// Recover the partition for `date` from a torn append (dropping its
    /// writer first), returning what was repaired. After recovery the
    /// partition's columns agree on a common row count; a WAL replay on a
    /// replicated node then reproduces any torn batch positionally.
    pub fn recover_partition(&self, date: Date) -> Result<RecoveryReport> {
        // Recovery truncates files; a read-only handle must never run it.
        self.ensure_writable()?;
        // Fence the whole by-path recovery (#250): a MOVE must not
        // relocate/delete the tree between resolve and truncate.
        // Acquired before the writers lock (lock order).
        let _tier_guard = self.tier_write_guard(date)?;
        {
            let mut writers = crate::lock(&self.writers);
            if let Some(mut writer) = writers.remove(date) {
                let _ = writer.flush_buffers();
            }
            // Recovery truncates column files without syncing; the
            // next `flush()` owes this partition an fsync.
            if self.partition_path(date)?.is_dir() {
                writers.mark_dirty(date);
            }
        }
        let path = self.partition_path(date)?;
        let report = recover_partition_dir(&path, &self.schema)?;
        // #468: a successful explicit recovery is a way out of the
        // damaged registry for this partition.
        if let Some(registry) = &self.damaged {
            if report.skipped_error.is_none() {
                registry.clear(&path);
            }
        }
        Ok(report)
    }

    /// Seal the partition for `date`: flush+fsync and drop its writers, ensure
    /// the partition directory and `.schema` exist, then write the `.closed`
    /// marker. Later appends to `date` fail with
    /// [`crate::Error::PartitionClosed`], including after reopen.
    pub fn close_partition(&self, date: Date) -> Result<()> {
        self.close_partition_inner(date, true)
    }

    /// Close without the clustered seal: flush writers and write the
    /// `.closed` marker only. Replication replay of a `ClosePartition`
    /// record whose log position precedes tombstone/update commits
    /// already on disk (crash after those files landed but before
    /// their checkpoint persisted `applied_seq`) must reproduce the
    /// first apply — which sealed with no overlay live — instead of
    /// vacuum-filtering later records' rows into a new generation.
    pub(crate) fn close_partition_no_seal(&self, date: Date) -> Result<()> {
        self.close_partition_inner(date, false)
    }

    fn close_partition_inner(&self, date: Date, seal: bool) -> Result<()> {
        self.ensure_writable()?;
        // Fence the WHOLE close (#250): writer drop, dirty sync,
        // optional seal, `.attrs` persist and the `.closed` marker
        // all land by the resolved path. A MOVE finalization waits
        // for active guards, then its catch-up mirrors the closed
        // tree into the target tier — the marker can never be
        // written into a superseded tier. Acquired before the
        // writers lock (lock order: the mover's in-fence hook takes
        // that lock while finalization waits on this guard).
        let _tier_guard = self.tier_write_guard(date)?;
        let mut writer_state: Option<(String, bool)> = None;
        let was_dirty: bool;
        {
            let mut writers = crate::lock(&self.writers);
            was_dirty = writers.take_dirty(date);
            if let Some(writer) = writers.remove(date) {
                if let (Some(ts_name), sorted) = (writer.ts_col.clone(), writer.ts_sorted) {
                    writer_state = Some((ts_name, sorted));
                }
                drop(writers);
                let mut writer = writer;
                writer.sync_all()?;
                drop(writer);
            }
        }
        if was_dirty {
            // Evicted-and-unsynced appends must be durable before the
            // partition is sealed/closed (the cached-writer case
            // above already synced via `sync_all`).
            self.sync_partition_files(date)?;
        }
        let path = self.partition_path(date)?;
        layout_pause_checkpoint(&self.name, "close");
        fs::create_dir_all(&path)?;
        let schema_file = path.join(".schema");
        if !schema_file.exists() || schema_file_is_empty(&schema_file) {
            write_schema_file_with_header(
                &schema_file,
                &self.schema,
                self.table_id,
                self.schema_version,
            )?;
        }
        // Phase 7a: closing a clustered table's partition seals it
        // clustered first (the seal writes `.attrs` itself, with the
        // post-rewrite sorted flag, so the persist below is skipped).
        let mut sealed_now = false;
        if seal {
            if let Some(col) = self.seal_column_for(&path) {
                let rows =
                    Partition::new(path.clone(), date, self.name.clone(), self.schema.clone())
                        .row_count()
                        .unwrap_or(0);
                if rows > 0 {
                    seal_partition_dir(&path, &self.schema, &col)?;
                    sealed_now = true;
                }
            }
        }
        // Persist the sorted attribute: from the writer state when we
        // had the partition open, else computed once from the column
        // file (older partitions without `.attrs`).
        match (sealed_now, writer_state) {
            (true, _) => {}
            (false, writer_state) => match writer_state {
                Some((ts_name, sorted)) => {
                    let mut flags = crate::attributes::read_attrs(&path).unwrap_or_default();
                    flags.insert(ts_name, sorted);
                    let _ = crate::attributes::write_attrs_atomic(&path, &flags);
                }
                None => {
                    if crate::attributes::read_attrs(&path).is_none() {
                        // Compute lazily once and persist on close.
                        let partition = Partition::new(
                            path.clone(),
                            date,
                            self.name.clone(),
                            self.schema.clone(),
                        );
                        let _ = partition.persist_attrs();
                    }
                }
            },
        }
        crate::partition::write_closed_marker(&path)?;
        Ok(())
    }

    /// Open a lazy read view of the partition for `date`.
    ///
    /// No column file is mapped by this call. Any buffered rows for `date` in
    /// this table's writers are flushed to the OS first, so reads observe
    /// everything appended so far. A date with no directory yet yields an
    /// empty partition (zero rows, empty slices).
    pub fn partition(&self, date: Date) -> Result<Partition> {
        {
            let mut writers = crate::lock(&self.writers);
            if let Some(writer) = writers.get_mut_touch(date) {
                writer.flush_buffers()?;
            }
        }
        // M8: resolve the tier path and pin that exact location
        // atomically BEFORE opening/reading the schema, so a move
        // cannot switch/delete between path resolution and pinning.
        let (path, tier_pin) = match &self.tiers {
            Some(registry) => {
                let (date_dir, pin) = registry.resolve_and_pin(date)?;
                (date_dir.join(&self.name), Some(pin))
            }
            None => (self.partition_path(date)?, None),
        };
        let schema_path = path.join(".schema");
        // Empty `.schema` = torn create; fall back to this handle's schema.
        let schema = if schema_path.exists() && !schema_file_is_empty(&schema_path) {
            let on_disk = read_schema_file(&schema_path)?;
            if on_disk != self.schema {
                return Err(Error::SchemaMismatch(format!(
                    "table {:?} schema on disk at {} does not match this handle's schema",
                    self.name,
                    path.display()
                )));
            }
            on_disk
        } else {
            self.schema.clone()
        };
        let mut partition = Partition::new(path.clone(), date, self.name.clone(), schema);
        // #468: pin the damaged verdict (when recovery skipped this
        // partition) on the handle: `row_count`/`live_row_count`/
        // column reads then refuse loudly, while handle creation
        // itself keeps its pre-existing contract (schema errors
        // above, Ok otherwise) so discovery/other partitions
        // proceed. All SQL snapshot paths funnel through
        // `live_row_count`, so every read path refuses.
        if let Some(registry) = &self.damaged {
            if let Some(msg) = registry.error_for(&path) {
                partition.set_damaged_error(format!(
                    "partition {} is damaged (skipped by recovery): {msg} \
                     — restore it from a backup/snapshot or heal it from a \
                     peer, then reopen (admin verify-data reports the damage)",
                    path.display()
                ));
            }
        }
        // §5.2 step 4: a read-only handle exposes only the
        // manifest-certified rows (never an uncertified tail a
        // live writer appended). No file is touched.
        if self.is_read_only() {
            // #459: a strict manifest whose certified payload is
            // missing/corrupt refuses loudly here instead of
            // degrading to uncapped legacy reads.
            if let Some(view) = crate::manifest_recovery::read_only_manifest_view(
                &path,
                partition.storage_dir(),
                partition.schema(),
            )? {
                partition.set_manifest_row_cap(view.rows);
            }
        }
        // Pin the resolved tier location for this snapshot's whole
        // lifetime (snapshot clones share the pin): a concurrent
        // tier move must not delete the files under this read.
        if let Some(pin) = tier_pin {
            partition.set_tier_pin(pin);
        }
        Ok(partition)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Generation-switch regression: a publish that flips `CURRENT`
    /// to a successor generation and deletes the superseded
    /// generation between writer-open resolution and the column-file
    /// opens must reopen on the live generation — never ENOENT, and
    /// never rows written into the deleted generation. Deterministic
    /// via the open-writer pause hook (the table-level counterpart
    /// of a compression/ALTER publish racing a replicated append).
    #[test]
    fn open_writer_reopens_when_generation_switches_mid_open() {
        // #120+#264: a generation switch attempted while a writer
        // open is parked (append holds the per-partition writer
        // guard) must BLOCK until the append completes; the
        // publisher then copies the post-append body, flips and
        // deletes the superseded generation, and the next append
        // reopens on the live generation via the guard epoch.
        // Pre-fix the flip+delete landed mid-open and the append
        // either ENOENTed or wrote into the deleted generation.
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
            ColumnDef::new("px", ColumnType::Float).expect("px"),
        ];
        let db = crate::Database::open(&root).expect("db");
        let mut table = db.create_table("eno120t", schema).expect("table");
        let date = Date::new(2026, 1, 5).expect("date");
        let batch = |vals: &[i64]| {
            crate::types::Batch::new(vec![
                ColumnData::Timestamp(vals.to_vec()),
                ColumnData::Float(vals.iter().map(|v| *v as f64).collect()),
            ])
        };
        table.append(date, batch(&[1, 2])).expect("append1");
        table.flush_buffers().expect("flush1");
        let part_root = root.join("2026.01.05").join("eno120t");
        let gen1 = part_root.join("gen-000001");
        fs::create_dir_all(&gen1).expect("gen1");
        for col in ["ts", "px"] {
            fs::rename(part_root.join(col), gen1.join(col)).expect("move col");
        }
        crate::partition::flip_current(&part_root, "gen-000001").expect("flip1");
        struct ReleaseOpenOnDrop;
        impl Drop for ReleaseOpenOnDrop {
            fn drop(&mut self) {
                release_open_writer_pause();
            }
        }
        let mut expected_rows: usize = 2;
        for (from_gen, to_gen) in [("gen-000001", "gen-000002"), ("gen-000002", "gen-000003")] {
            table.drop_writer_for_date(date).expect("drop writer");
            arm_open_writer_pause_for("eno120t");
            let _release = ReleaseOpenOnDrop;
            let mut t2 = table.clone();
            let (tx_append, rx_append) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let _ = tx_append.send(t2.append(
                    date,
                    crate::types::Batch::new(vec![
                        ColumnData::Timestamp(vec![3]),
                        ColumnData::Float(vec![3.0]),
                    ]),
                ));
            });
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
            while !open_writer_pause_reached() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "open-writer pause never reached"
                );
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            // Publisher: takes the writer guard (blocks while the
            // append is parked), only then copies the live body,
            // flips and deletes the superseded generation.
            let (tx_pub, rx_pub) = std::sync::mpsc::channel();
            let pub_root = part_root.clone();
            let (from_s, to_s) = (from_gen.to_string(), to_gen.to_string());
            std::thread::spawn(move || {
                let entry = crate::partition::writer_guard_entry(&pub_root);
                let _guard = entry.mutex.lock();
                let src = pub_root.join(&from_s);
                let dst = pub_root.join(&to_s);
                let r = (|| {
                    fs::create_dir_all(&dst)?;
                    for col in ["ts", "px"] {
                        fs::copy(src.join(col), dst.join(col))?;
                    }
                    crate::partition::flip_current(&pub_root, &to_s)?;
                    fs::remove_dir_all(&src)?;
                    Ok::<(), crate::error::Error>(())
                })();
                let _ = tx_pub.send(r);
            });
            // The publisher must not complete while the append is
            // parked inside the open (guard held): bounded poll.
            let poll_deadline = std::time::Instant::now() + std::time::Duration::from_millis(500);
            while std::time::Instant::now() < poll_deadline {
                match rx_pub.try_recv() {
                    Ok(_) => panic!(
                        "generation switch completed while a writer open was parked mid-append (#264 guard missing)"
                    ),
                    Err(std::sync::mpsc::TryRecvError::Empty) => {
                        std::thread::sleep(std::time::Duration::from_millis(5))
                    }
                    Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                        panic!("publisher thread died")
                    }
                }
            }
            release_open_writer_pause();
            let appended = rx_append
                .recv_timeout(std::time::Duration::from_secs(15))
                .expect("append thread wedged (deadlock watchdog)")
                .expect("append must succeed on the generation it opened");
            assert_eq!(appended, 1);
            rx_pub
                .recv_timeout(std::time::Duration::from_secs(15))
                .expect("publisher thread wedged (deadlock watchdog)")
                .expect("publish");
            expected_rows += 1;
            assert_eq!(
                table.row_count(date).expect("row_count"),
                expected_rows,
                "rows must land in the live generation"
            );
            assert!(
                !part_root.join(from_gen).exists(),
                "superseded generation removed"
            );
        }
    }

    // ---- #264 writer-guard fault-point tests ---------------------
    // APPEND_PAUSE / MID_APPEND pauses are process-global and
    // table-scoped; every test below uses a unique table name and
    // releases its pause on drop so a panic cannot wedge the suite.

    struct MidAppendReleaseOnDrop;
    impl Drop for MidAppendReleaseOnDrop {
        fn drop(&mut self) {
            release_mid_append_pause();
        }
    }

    struct TruncateReleaseOnDrop;
    impl Drop for TruncateReleaseOnDrop {
        fn drop(&mut self) {
            release_truncate_pause();
        }
    }

    fn live_ts_values(part_root: &Path) -> Vec<i64> {
        let storage = resolve_storage_dir(part_root);
        let bytes = fs::read(storage.join("ts")).expect("live ts file");
        bytes
            .as_chunks::<8>()
            .0
            .iter()
            .map(|c| i64::from_le_bytes(*c))
            .collect()
    }

    fn assert_channel_open<T>(rx: &std::sync::mpsc::Receiver<T>, what: &str) {
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(500);
        while std::time::Instant::now() < deadline {
            match rx.try_recv() {
                Ok(_) => panic!(
                    "{what} completed while the append was parked mid-append (#264 guard missing)"
                ),
                Err(std::sync::mpsc::TryRecvError::Empty) => {
                    std::thread::sleep(std::time::Duration::from_millis(5))
                }
                Err(std::sync::mpsc::TryRecvError::Disconnected) => panic!("{what} thread died"),
            }
        }
    }

    fn make_gen_table(name: &str) -> (tempfile::TempDir, Table, Date, PathBuf) {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
            ColumnDef::new("px", ColumnType::Float).expect("px"),
        ];
        let db = crate::Database::open(&root).expect("db");
        let mut table = db.create_table(name, schema).expect("table");
        let date = Date::new(2026, 1, 5).expect("date");
        table
            .append(
                date,
                crate::types::Batch::new(vec![
                    ColumnData::Timestamp(vec![1, 2]),
                    ColumnData::Float(vec![1.0, 2.0]),
                ]),
            )
            .expect("seed append");
        table.flush_buffers().expect("flush seed");
        let part_root = root.join("2026.01.05").join(name);
        let gen1 = part_root.join("gen-000001");
        fs::create_dir_all(&gen1).expect("gen1");
        for col in ["ts", "px"] {
            fs::rename(part_root.join(col), gen1.join(col)).expect("move col");
        }
        crate::partition::flip_current(&part_root, "gen-000001").expect("flip1");
        (dir, table, date, part_root)
    }

    /// Reviewer's deterministic residual test (#264): the append is
    /// parked AFTER `open_writer` returned (writer cached on
    /// gen-000001), before `write_batch`. A publisher that copies
    /// the live body, flips `CURRENT` and deletes gen-000001 must
    /// block on the writer guard until the append completes; then
    /// a further append lands in gen-000002. Final live ts values
    /// must be exactly [1, 2, 3, 4] (pre-fix: [1, 2, 4], row 3
    /// silently written into the deleted generation).
    #[test]
    fn review_flip_mid_append_loses_rows() {
        let _serial = writer_guard_test_serial();
        let (_dir, mut table, date, part_root) = make_gen_table("wgflip");
        arm_mid_append_pause_for("wgflip");
        let _release = MidAppendReleaseOnDrop;
        let mut t2 = table.clone();
        let (tx_append, rx_append) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx_append.send(t2.append(
                date,
                crate::types::Batch::new(vec![
                    ColumnData::Timestamp(vec![3]),
                    ColumnData::Float(vec![3.0]),
                ]),
            ));
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while !mid_append_pause_reached() {
            assert!(
                std::time::Instant::now() < deadline,
                "mid-append pause never reached"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let (tx_pub, rx_pub) = std::sync::mpsc::channel();
        let pub_root = part_root.clone();
        std::thread::spawn(move || {
            let entry = crate::partition::writer_guard_entry(&pub_root);
            let _guard = entry.mutex.lock();
            let r = (|| {
                let src = pub_root.join("gen-000001");
                let dst = pub_root.join("gen-000002");
                fs::create_dir_all(&dst)?;
                for col in ["ts", "px"] {
                    fs::copy(src.join(col), dst.join(col))?;
                }
                crate::partition::flip_current(&pub_root, "gen-000002")?;
                fs::remove_dir_all(&src)?;
                Ok::<(), crate::error::Error>(())
            })();
            let _ = tx_pub.send(r);
        });
        assert_channel_open(&rx_pub, "flip+delete publisher");
        release_mid_append_pause();
        let appended = rx_append
            .recv_timeout(std::time::Duration::from_secs(15))
            .expect("append wedged (deadlock watchdog)")
            .expect("parked append must succeed");
        assert_eq!(appended, 1);
        rx_pub
            .recv_timeout(std::time::Duration::from_secs(15))
            .expect("publisher wedged (deadlock watchdog)")
            .expect("publish");
        table
            .append(
                date,
                crate::types::Batch::new(vec![
                    ColumnData::Timestamp(vec![4]),
                    ColumnData::Float(vec![4.0]),
                ]),
            )
            .expect("append after flip");
        table.flush_buffers().expect("flush");
        assert_eq!(live_ts_values(&part_root), vec![1, 2, 3, 4]);
        assert!(!part_root.join("gen-000001").exists());
    }

    /// Deadlock schedule 2 (#264): the publisher holds the writer
    /// guard FIRST (copy+flip+delete), while an append arrives and
    /// blocks acquiring the guard (holding only `writers`). The
    /// publisher must complete without ever taking `writers`
    /// (no lock-order inversion), then the append reopens on the
    /// new generation via the epoch bump. Watchdog: both sides
    /// must finish within 15 s or the test fails instead of
    /// hanging the suite.
    #[test]
    fn writer_guard_schedule_publish_first_then_append() {
        let (_dir, table, date, part_root) = make_gen_table("wgsched2");
        let entry = crate::partition::writer_guard_entry(&part_root);
        let guard = entry.mutex.lock();
        let mut t2 = table.clone();
        let (tx_append, rx_append) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx_append.send(t2.append(
                date,
                crate::types::Batch::new(vec![
                    ColumnData::Timestamp(vec![3]),
                    ColumnData::Float(vec![3.0]),
                ]),
            ));
        });
        // Append must be blocked on the guard while we hold it.
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(400);
        while std::time::Instant::now() < deadline {
            match rx_append.try_recv() {
                Ok(_) => panic!("append completed while the publisher held the writer guard"),
                Err(std::sync::mpsc::TryRecvError::Empty) => {
                    std::thread::sleep(std::time::Duration::from_millis(5))
                }
                Err(std::sync::mpsc::TryRecvError::Disconnected) => panic!("append thread died"),
            }
        }
        let src = part_root.join("gen-000001");
        let dst = part_root.join("gen-000002");
        fs::create_dir_all(&dst).expect("dst");
        for col in ["ts", "px"] {
            fs::copy(src.join(col), dst.join(col)).expect("copy");
        }
        crate::partition::flip_current(&part_root, "gen-000002").expect("flip under held guard");
        fs::remove_dir_all(&src).expect("delete superseded");
        drop(guard);
        let appended = rx_append
            .recv_timeout(std::time::Duration::from_secs(15))
            .expect("append wedged after guard release (deadlock watchdog)")
            .expect("append must reopen on gen-000002");
        assert_eq!(appended, 1);
        table.flush_buffers().expect("flush");
        assert_eq!(live_ts_values(&part_root), vec![1, 2, 3]);
        assert!(!part_root.join("gen-000001").exists());
    }

    /// Switch #3 (standalone SEAL, `seal_partition_dir`): the seal
    /// takes the writer guard before reading live files, so a
    /// mid-append-parked append blocks the seal; after release the
    /// seal builds including the parked row. Pre-fix the seal
    /// flipped + deleted the old generation while the append was
    /// parked and row 3 was lost.
    #[test]
    fn writer_guard_seal_mid_append_no_row_loss() {
        let _serial = writer_guard_test_serial();
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
            ColumnDef::new("sym", ColumnType::Symbol).expect("sym"),
            ColumnDef::new("px", ColumnType::Float).expect("px"),
        ];
        let db = crate::Database::open(&root).expect("db");
        let mut table = db.create_table("wgseal", schema.clone()).expect("table");
        table
            .set_cluster_by(Some("sym".to_string()))
            .expect("cluster by");
        let date = Date::new(2026, 1, 5).expect("date");
        let row = |ts: i64| {
            crate::types::Batch::new(vec![
                ColumnData::Timestamp(vec![ts]),
                ColumnData::SymbolStr(vec![Some("A".to_string())]),
                ColumnData::Float(vec![ts as f64]),
            ])
        };
        table.append(date, row(1)).expect("seed1");
        table.append(date, row(2)).expect("seed2");
        table.flush_buffers().expect("flush");
        let part_root = root.join("2026.01.05").join("wgseal");
        arm_mid_append_pause_for("wgseal");
        let _release = MidAppendReleaseOnDrop;
        let mut t2 = table.clone();
        let (tx_append, rx_append) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx_append.send(t2.append(date, row(3)));
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while !mid_append_pause_reached() {
            assert!(
                std::time::Instant::now() < deadline,
                "mid-append pause never reached"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let (tx_pub, rx_pub) = std::sync::mpsc::channel();
        let pub_root = part_root.clone();
        let pub_schema = schema.clone();
        std::thread::spawn(move || {
            let _ = tx_pub.send(crate::cluster::seal_partition_dir(
                &pub_root,
                &pub_schema,
                "sym",
            ));
        });
        assert_channel_open(&rx_pub, "standalone SEAL publisher");
        release_mid_append_pause();
        let appended = rx_append
            .recv_timeout(std::time::Duration::from_secs(15))
            .expect("append wedged (deadlock watchdog)")
            .expect("parked append");
        assert_eq!(appended, 1);
        let outcome = rx_pub
            .recv_timeout(std::time::Duration::from_secs(15))
            .expect("seal wedged (deadlock watchdog)")
            .expect("seal");
        assert_eq!(outcome.rows, 3, "seal body must include the parked row");
        assert_eq!(live_ts_values(&part_root).len(), 3);
    }

    /// Switch #4 (compression publish): the guard is taken before
    /// publish revalidation, so a parked append blocks the publish;
    /// after release revalidation sees the new row and discards
    /// the stale build (loud error, no flip). A retry then
    /// compresses all 3 rows. Pre-fix the publish flipped +
    /// deleted the old generation mid-append and row 3 was lost.
    #[test]
    fn writer_guard_compress_mid_append_no_row_loss() {
        let _serial = writer_guard_test_serial();
        let (_dir, table, date, part_root) = make_gen_table("wgcomp");
        let schema = table.schema().to_vec();
        arm_mid_append_pause_for("wgcomp");
        let _release = MidAppendReleaseOnDrop;
        let mut t2 = table.clone();
        let (tx_append, rx_append) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx_append.send(t2.append(
                date,
                crate::types::Batch::new(vec![
                    ColumnData::Timestamp(vec![3]),
                    ColumnData::Float(vec![3.0]),
                ]),
            ));
        });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while !mid_append_pause_reached() {
            assert!(
                std::time::Instant::now() < deadline,
                "mid-append pause never reached"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let (tx_pub, rx_pub) = std::sync::mpsc::channel();
        let pub_root = part_root.clone();
        let pub_schema = schema.clone();
        std::thread::spawn(move || {
            let opts = crate::compression::CompressOptions {
                suite: crate::compress::DEFAULT_SUITE,
                require_closed: false,
                publish_lock: None,
                expected_codec_crc: None,
            };
            let _ = tx_pub.send(crate::compression::compress_partition_dir(
                &pub_root,
                &pub_schema,
                &opts,
            ));
        });
        assert_channel_open(&rx_pub, "compression publisher");
        release_mid_append_pause();
        let appended = rx_append
            .recv_timeout(std::time::Duration::from_secs(15))
            .expect("append wedged (deadlock watchdog)")
            .expect("parked append");
        assert_eq!(appended, 1);
        table.flush_buffers().expect("flush parked row");
        let first = rx_pub
            .recv_timeout(std::time::Duration::from_secs(15))
            .expect("compress wedged (deadlock watchdog)");
        assert!(
            first.is_err(),
            "stale compression build must be discarded by revalidation, got {first:?}"
        );
        let opts = crate::compression::CompressOptions {
            suite: crate::compress::DEFAULT_SUITE,
            require_closed: false,
            publish_lock: None,
            expected_codec_crc: None,
        };
        let retry = crate::compression::compress_partition_dir(&part_root, &schema, &opts)
            .expect("compression retry");
        assert_eq!(retry.rows, 3);
        let rows = crate::partition::Partition::new(
            part_root.clone(),
            date,
            "wgcomp".to_string(),
            schema.clone(),
        )
        .row_count()
        .expect("compressed row count");
        assert_eq!(rows, 3);
    }

    /// Suspected-item regression: `.attrs` present but lacking the ts
    /// key must not default to `sorted = true` when the stored
    /// timestamps are in fact descending — the writer would persist
    /// the wrong flag on close and range queries would binary-search
    /// an unsorted column.
    #[test]
    fn init_sorted_state_missing_ts_key_scans_column() {
        let dir = tempfile::tempdir().expect("tempdir");
        let root = dir.path().to_path_buf();
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
            ColumnDef::new("px", ColumnType::Float).expect("px"),
        ];
        let db = crate::Database::open(&root).expect("db");
        let table = db.create_table("t", schema).expect("table");
        // Unsorted ts bytes on disk, plus an `.attrs` that names only
        // some other column.
        let part = root.join("2026.01.01").join("t");
        fs::create_dir_all(&part).expect("mkdir");
        let mut bytes = Vec::new();
        for v in [300i64, 100, 200] {
            bytes.extend_from_slice(&v.to_le_bytes());
        }
        fs::write(part.join("ts"), &bytes).expect("ts file");
        fs::write(part.join(".attrs"), "sorted px 1\n").expect("attrs");
        let (_col, sorted, _last) = table.init_sorted_state(&part, &part);
        assert!(!sorted, "descending ts must not default to sorted=true");
    }

    use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

    static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

    /// Serializes tests that set the process-global writer-budget
    /// override, so parallel test threads cannot flip each other's
    /// budget mid-test.
    static BUDGET_TEST_LOCK: Mutex<()> = Mutex::new(());

    fn test_table() -> (Table, PathBuf) {
        let n = TEST_SEQ.fetch_add(1, AtomicOrdering::SeqCst);
        let root =
            std::env::temp_dir().join(format!("esuyo-table-test-{}-{n}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).expect("root");
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
            ColumnDef::new("sym", ColumnType::Symbol).expect("sym"),
            ColumnDef::new("px", ColumnType::Float).expect("px"),
            ColumnDef::new("qty", ColumnType::Long).expect("qty"),
        ];
        let symbols = Arc::new(Mutex::new(SymbolDictionary::open(&root).expect("dict")));
        // Share the dictionary file the way `Database::open` does:
        // distinct tables in one test get distinct roots anyway.
        let read_only = Arc::new(AtomicBool::new(false));
        let auto_seal_allowed = Arc::new(AtomicBool::new(true));
        let table = Table::new(
            root.clone(),
            "t".to_string(),
            schema,
            symbols,
            read_only,
            auto_seal_allowed,
        );
        (table, root)
    }

    fn batch(ts: i64, px: f64) -> Vec<ColumnData> {
        vec![
            ColumnData::Timestamp(vec![ts]),
            ColumnData::SymbolStr(vec![Some("AAPL".to_string())]),
            ColumnData::Float(vec![px]),
            ColumnData::Long(vec![7]),
        ]
    }

    fn date_at(day_offset: i64) -> Date {
        // 2026-01-01 + offset days, via day-number arithmetic.
        let mut year = 2026i64;
        let mut month = 1i64;
        let mut day = 1i64 + day_offset;
        let leap = |yy: i64| yy % 4 == 0 && (yy % 100 != 0 || yy % 400 == 0);
        let dim = |yy: i64, mm: i64| match mm {
            1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
            4 | 6 | 9 | 11 => 30,
            2 => {
                if leap(yy) {
                    29
                } else {
                    28
                }
            }
            _ => 30,
        };
        while day > dim(year, month) {
            day -= dim(year, month);
            month += 1;
            if month > 12 {
                month = 1;
                year += 1;
            }
        }
        while day < 1 {
            month -= 1;
            if month < 1 {
                month = 12;
                year -= 1;
            }
            day += dim(year, month);
        }
        Date::new(year as u16, month as u8, day as u8).expect("date")
    }

    #[test]
    fn open_writers_stay_bounded_across_many_partitions() {
        // Force the historical 256-file budget; the production
        // budget is fd-derived (see `writer_file_budget`), but the
        // bound itself must hold at any budget.
        let _budget_guard = crate::lock(&BUDGET_TEST_LOCK);
        set_writer_file_budget_override(256);
        let (mut table, root) = test_table();
        let max_partitions = 256 / table.schema.len();
        let base_ts = 1_767_225_600_000_000_000i64; // 2026-01-01-ish
        let n_partitions = max_partitions + 40;
        for i in 0..n_partitions {
            let date = date_at(i as i64);
            let ts = base_ts + (i as i64) * 86_400_000_000_000;
            table
                .append_columns(date, batch(ts, i as f64))
                .expect("append");
            assert!(
                table.open_writer_partition_count() <= max_partitions,
                "open writers {} exceed bound {max_partitions} after {i} partitions",
                table.open_writer_partition_count()
            );
        }
        table.flush().expect("flush");
        // Every partition still reads back exactly one row (evicted
        // writers reopen transparently and lose nothing).
        for i in 0..n_partitions {
            let date = date_at(i as i64);
            assert_eq!(table.row_count(date).expect("row count"), 1, "date {date}");
        }
        set_writer_file_budget_override(0);
        let _ = fs::remove_dir_all(&root);
    }

    /// Regression (disk-corruption): opening a writer ran full
    /// generation cleanup (`recover_partition_dir`), which deletes
    /// every `.seal-tmp-*` dir under the partition root. On the live
    /// append path that races a concurrent background seal build
    /// staging its temp generation in the same root: the build's
    /// already-written column files were wiped mid-build and the
    /// partial generation got published as live. Writer-open
    /// recovery must only truncate torn tails (deferred cleanup);
    /// generation GC/adoption is startup-only.
    #[test]
    fn writer_open_does_not_delete_inflight_seal_tmp() {
        let (mut table, root) = test_table();
        let date = date_at(0);
        let base_ts = 1_767_225_600_000_000_000i64;
        table
            .append_columns(date, batch(base_ts, 1.0))
            .expect("append");
        table.flush().expect("flush");
        let part_root = table.partition_path(date).expect("partition_path");
        // Simulate an in-flight background seal build staging its
        // temp generation under the same partition root.
        let tmp_dir = part_root.join(".seal-tmp-gen-000002");
        fs::create_dir_all(&tmp_dir).expect("tmp mkdir");
        fs::write(tmp_dir.join("ts"), [0u8; 8]).expect("tmp column");
        // Reopen the writer the way a first-append after eviction does.
        let writer = table.open_writer(&part_root).expect("reopen writer");
        drop(writer);
        assert!(
            tmp_dir.join("ts").exists(),
            "writer-open recovery must not delete in-flight seal temps"
        );
        assert_eq!(table.row_count(date).expect("row count"), 1);
        let _ = fs::remove_dir_all(&root);
    }

    /// Durability: a partition evicted after appends is flushed to
    /// the OS but not fsynced at eviction; the next `Table::flush`
    /// must fsync its column files anyway (sync-recording hook), and
    /// must not redo the work once synced.
    #[test]
    fn evicted_dirty_partitions_are_synced_on_flush() {
        let _budget_guard = crate::lock(&BUDGET_TEST_LOCK);
        set_writer_file_budget_override(8); // two 4-column partitions
        let (mut table, root) = test_table();
        let base_ts = 1_767_225_600_000_000_000i64;
        let dates: Vec<Date> = (0..3).map(date_at).collect();
        for (i, date) in dates.iter().enumerate() {
            let ts = base_ts + (i as i64) * 86_400_000_000_000;
            table
                .append_columns(*date, batch(ts, i as f64))
                .expect("append");
        }
        // Third insert evicted the first partition (LRU).
        assert!(
            !crate::lock(&table.writers).contains(dates[0]),
            "first partition should be evicted"
        );
        let evicted_ts = table
            .partition_path(dates[0])
            .expect("partition_path")
            .join("ts");
        set_sync_recording(true);
        let _ = take_synced_files();
        table.flush().expect("flush");
        let synced = take_synced_files();
        set_sync_recording(false);
        for col in ["ts", "sym", "px", "qty"] {
            let p = table
                .partition_path(dates[0])
                .expect("partition_path")
                .join(col);
            assert!(
                synced.contains(&p),
                "flush must sync evicted partition file {p:?}; synced={synced:?}"
            );
        }
        assert!(synced.contains(&evicted_ts));
        // Dirty set drained: a second flush syncs only cached writers.
        set_sync_recording(true);
        let _ = take_synced_files();
        table.flush().expect("flush again");
        let synced2 = take_synced_files();
        set_sync_recording(false);
        assert!(
            !synced2.contains(&evicted_ts),
            "second flush must not re-sync the already-synced evicted partition"
        );
        set_writer_file_budget_override(0);
        let _ = fs::remove_dir_all(&root);
    }

    /// F6 durability contract (library mode, no WAL attached):
    /// `append` alone must NOT fsync the column files (documented
    /// non-durability — silent loss of acked rows on power loss),
    /// and `sync()` must fsync every column file of the partition.
    #[test]
    fn append_is_not_synced_until_sync() {
        let _budget_guard = crate::lock(&BUDGET_TEST_LOCK);
        let (mut table, root) = test_table();
        let base_ts = 1_767_225_600_000_000_000i64;
        let date = date_at(0);
        set_sync_recording(true);
        let _ = take_synced_files();
        table
            .append_columns(date, batch(base_ts, 1.5))
            .expect("append");
        let after_append = take_synced_files();
        set_sync_recording(false);
        for col in ["ts", "sym", "px", "qty"] {
            let p = table
                .partition_path(date)
                .expect("partition_path")
                .join(col);
            assert!(
                !after_append.contains(&p),
                "append must not fsync column file {p:?} (F6: call sync()); synced={after_append:?}"
            );
        }
        set_sync_recording(true);
        let _ = take_synced_files();
        table.sync().expect("sync");
        let after_sync = take_synced_files();
        set_sync_recording(false);
        for col in ["ts", "sym", "px", "qty"] {
            let p = table
                .partition_path(date)
                .expect("partition_path")
                .join(col);
            assert!(
                after_sync.contains(&p),
                "sync() must fsync column file {p:?}; synced={after_sync:?}"
            );
        }
        let _ = fs::remove_dir_all(&root);
    }

    /// Reopen cost: eviction persists the ts `.attrs` flag, so
    /// reopening an evicted partition reads only the ts tail (O(1))
    /// instead of scanning the whole ts column.
    #[test]
    fn eviction_persists_attrs_so_reopen_skips_full_ts_scan() {
        let _budget_guard = crate::lock(&BUDGET_TEST_LOCK);
        set_writer_file_budget_override(8);
        let (mut table, root) = test_table();
        let base_ts = 1_767_225_600_000_000_000i64;
        // Several ascending rows in the first partition (sorted stays
        // true, so append never writes `.attrs` itself).
        for i in 0..5i64 {
            table
                .append_columns(date_at(0), batch(base_ts + i, i as f64))
                .expect("append ts rows");
        }
        table
            .append_columns(date_at(1), batch(base_ts + 86_400_000_000_000, 9.0))
            .expect("append d1");
        table
            .append_columns(date_at(2), batch(base_ts + 2 * 86_400_000_000_000, 9.0))
            .expect("append d2 evicts d0");
        let flags = crate::attributes::read_attrs(
            &table.partition_path(date_at(0)).expect("partition_path"),
        )
        .expect("eviction must leave .attrs");
        assert_eq!(
            flags.get("ts"),
            Some(&true),
            "eviction must persist the ts sorted flag"
        );
        reset_ts_scan_counters();
        table
            .append_columns(date_at(0), batch(base_ts + 5, 5.0))
            .expect("reopen append");
        assert_eq!(
            ts_full_scans(),
            0,
            "reopen after eviction must not scan the whole ts column"
        );
        assert!(
            ts_tail_reads() >= 1,
            "reopen should take the O(1) tail-read path"
        );
        assert_eq!(table.row_count(date_at(0)).expect("rc"), 6);
        set_writer_file_budget_override(0);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn truncate_partition_to_rolls_back_appended_rows() {
        let (mut table, root) = test_table();
        let date = date_at(0);
        let base_ts = 1_767_225_600_000_000_000i64;
        table
            .append_columns(date, batch(base_ts, 1.0))
            .expect("append 1");
        table
            .append_columns(date, batch(base_ts + 1, 2.0))
            .expect("append 2");
        table
            .append_columns(date, batch(base_ts + 2, 3.0))
            .expect("append 3");
        assert_eq!(table.row_count(date).expect("rc"), 3);
        table.truncate_partition_to(date, 1).expect("truncate");
        assert_eq!(table.row_count(date).expect("rc after truncate"), 1);
        // Appends after rollback reopen the writer and keep working.
        table
            .append_columns(date, batch(base_ts + 3, 4.0))
            .expect("append after truncate");
        assert_eq!(table.row_count(date).expect("rc after re-append"), 2);
        table.flush().expect("flush");
        let _ = fs::remove_dir_all(&root);
    }

    /// #274 deterministic regression: `truncate_partition_to` parked
    /// between `resolve_storage_dir` and the `set_len` loop must hold
    /// the partition writer guard, so a generation switch (copy +
    /// flip + delete-superseded, under the guard) cannot land in that
    /// window. Fixed tree: the publisher blocks, the cut lands on
    /// gen-000001, and the switch then publishes the cut body —
    /// live ts = [1, 2]. Pre-fix tree: the publisher completes while
    /// parked, every column lookup misses the deleted gen-000001,
    /// the truncate returns `Ok(())`, and the live gen-000002 keeps
    /// [1, 2, 3, 4] (the review's PROBE_TRUNCATE shape). Negative
    /// control: no switch attempted — the cut lands directly.
    #[test]
    fn truncate_guard_blocks_generation_switch_mid_truncate() {
        fn scenario(flip: bool, name: &str) -> (Vec<i64>, bool) {
            let _serial = writer_guard_test_serial();
            let (_dir, mut table, date, part_root) = make_gen_table(name);
            // Seed gen-000001 to [1, 2, 3, 4] (make_gen_table left
            // [1, 2] there; this append reopens on the live gen).
            table
                .append(
                    date,
                    crate::types::Batch::new(vec![
                        ColumnData::Timestamp(vec![3, 4]),
                        ColumnData::Float(vec![3.0, 4.0]),
                    ]),
                )
                .expect("seed rows 3-4");
            table.flush_buffers().expect("flush seed");
            assert_eq!(live_ts_values(&part_root), vec![1, 2, 3, 4], "seed");

            arm_truncate_pause_for(name);
            let _release = TruncateReleaseOnDrop;
            let t2 = table.clone();
            let (tx_trunc, rx_trunc) = std::sync::mpsc::channel();
            std::thread::spawn(move || {
                let _ = tx_trunc.send(t2.truncate_partition_to(date, 2));
            });
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
            while !truncate_pause_reached() {
                assert!(
                    std::time::Instant::now() < deadline,
                    "truncate pause never reached"
                );
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
            if flip {
                let (tx_pub, rx_pub) = std::sync::mpsc::channel();
                let pub_root = part_root.clone();
                std::thread::spawn(move || {
                    let entry = crate::partition::writer_guard_entry(&pub_root);
                    let _guard = entry.mutex.lock();
                    let r = (|| {
                        let src = pub_root.join("gen-000001");
                        let dst = pub_root.join("gen-000002");
                        fs::create_dir_all(&dst)?;
                        for col in ["ts", "px"] {
                            fs::copy(src.join(col), dst.join(col))?;
                        }
                        crate::partition::flip_current(&pub_root, "gen-000002")?;
                        fs::remove_dir_all(&src)?;
                        Ok::<(), crate::error::Error>(())
                    })();
                    let _ = tx_pub.send(r);
                });
                // Fixed tree: the publisher is still blocked on the
                // writer guard the parked truncate holds. Pre-fix it
                // completes here and `assert_channel_open` panics.
                assert_channel_open(&rx_pub, "generation-switch publisher");
                release_truncate_pause();
                let trunc_res = rx_trunc
                    .recv_timeout(std::time::Duration::from_secs(15))
                    .expect("truncate wedged (deadlock watchdog)");
                rx_pub
                    .recv_timeout(std::time::Duration::from_secs(15))
                    .expect("publisher wedged (deadlock watchdog)")
                    .expect("publish after truncate");
                return (live_ts_values(&part_root), trunc_res.is_ok());
            }
            release_truncate_pause();
            let trunc_res = rx_trunc
                .recv_timeout(std::time::Duration::from_secs(15))
                .expect("truncate wedged (deadlock watchdog)");
            (live_ts_values(&part_root), trunc_res.is_ok())
        }
        let (nc_vals, nc_ok) = scenario(false, "truncnc");
        assert!(nc_ok, "negative control: truncate must succeed");
        assert_eq!(nc_vals, vec![1, 2], "negative control: cut to 2 rows");
        let (vals, ok) = scenario(true, "truncflip");
        assert!(ok, "truncate under the guard must succeed after release");
        assert_eq!(
            vals,
            vec![1, 2],
            "switch published the cut body (pre-fix: [1, 2, 3, 4] kept)"
        );
    }

    /// #274/#287: a column file missing beside present ones is a
    /// loud error, never a silent skip + `Ok(())` — and the
    /// pre-flight check leaves every present file untouched (no
    /// half-cut partition). Pre-fix this returned `Ok(())`; round 1
    /// also let `keep_rows == 0` silently cut a torn generation
    /// that `recover_partition_dir` refuses (#287). The only
    /// `keep_rows == 0` partial-missing shape that stays `Ok` is
    /// the real COPY-commit rollback shape, called with that
    /// rolling-back txid: each missing live column has its complete
    /// segment file for that txid and `.seg-<txid>--start` exists.
    /// `truncate_partition_tail` mirrors both halves.
    #[test]
    fn truncate_missing_column_file_is_loud_error() {
        let _serial = writer_guard_test_serial();
        let (_dir, table, date, part_root) = make_gen_table("truncmissing");
        let gen1 = part_root.join("gen-000001");
        fs::remove_file(gen1.join("px")).expect("remove px");
        table.drop_writer_for_date(date).expect("drop writer");
        let res = table.truncate_partition_to(date, 1);
        assert!(
            matches!(res, Err(Error::CorruptColumnFile(_))),
            "missing column file must fail loudly, got {res:?}"
        );
        // Pre-flight, not half-cut: ts still holds both seeded rows.
        assert_eq!(live_ts_values(&part_root), vec![1, 2]);

        // Torn generation at keep_rows=0 (#287): nonempty `ts`
        // beside missing `px`, no segment file — recovery refuses
        // this directory, and so must the truncate (no silent cut).
        let (_dir2, table2, date2, part_root2) = make_gen_table("truncmissing0");
        let gen1 = part_root2.join("gen-000001");
        fs::remove_file(gen1.join("px")).expect("remove px");
        table2.drop_writer_for_date(date2).expect("drop writer");
        let rec = crate::partition::recover_partition_dir(&part_root2, &table2.schema);
        assert!(
            matches!(rec, Err(Error::CorruptColumnFile(_))),
            "recovery must refuse the torn partition: {rec:?}"
        );
        let res = table2.truncate_partition_to(date2, 0);
        assert!(
            matches!(res, Err(Error::CorruptColumnFile(_))),
            "keep_rows=0 on a torn partition must fail loudly, got {res:?}"
        );
        assert_eq!(live_ts_values(&part_root2), vec![1, 2]);

        // An incomplete segment file (partial row bytes) is not the
        // COPY rollback shape either — still loud, still uncut.
        let seg = part_root2.join(".seg-424242--px");
        fs::write(&seg, [0u8; 4]).expect("write partial segment");
        let res = table2.truncate_partition_to(date2, 0);
        assert!(
            matches!(res, Err(Error::CorruptColumnFile(_))),
            "partial segment file must not legitimize the cut, got {res:?}"
        );
        assert_eq!(live_ts_values(&part_root2), vec![1, 2]);

        // A complete segment alone no longer legitimizes the cut
        // (#287 round 3): without the rolling-back txid — or with
        // it but without its `.seg-<txid>--start` meta — the torn
        // shape stays loud and `ts` is untouched. Only the txid
        // variant WITH the start meta may cut (the real COPY
        // rollback shape, via `tx_rollback_touched`).
        fs::write(&seg, [0u8; 16]).expect("write complete segment");
        let res = table2.truncate_partition_to(date2, 0);
        assert!(
            matches!(res, Err(Error::CorruptColumnFile(_))),
            "complete segment without a rolling-back txid must not legitimize, got {res:?}"
        );
        assert_eq!(live_ts_values(&part_root2), vec![1, 2]);
        let res = table2.truncate_partition_to_for_txid(date2, 0, Some(424242));
        assert!(
            matches!(res, Err(Error::CorruptColumnFile(_))),
            "segments without the --start meta must not legitimize, got {res:?}"
        );
        assert_eq!(live_ts_values(&part_root2), vec![1, 2]);
        fs::write(part_root2.join(".seg-424242--start"), b"0").expect("write seg start meta");
        table2
            .truncate_partition_to_for_txid(date2, 0, Some(424242))
            .expect("keep_rows=0 COPY segment-rollback shape (txid + start meta) must succeed");
        assert_eq!(live_ts_values(&part_root2), Vec::<i64>::new());

        // `truncate_partition_tail` mirrors the rule (#287).
        let (_dir3, table3, date3, part_root3) = make_gen_table("truncmissingtail");
        let gen1 = part_root3.join("gen-000001");
        fs::remove_file(gen1.join("px")).expect("remove px");
        table3.drop_writer_for_date(date3).expect("drop writer");
        let res = crate::partition::truncate_partition_tail(&part_root3, &table3.schema, 0);
        assert!(
            matches!(res, Err(Error::CorruptColumnFile(_))),
            "tail keep_rows=0 on a torn partition must fail loudly, got {res:?}"
        );
        assert_eq!(live_ts_values(&part_root3), vec![1, 2]);
        fs::write(part_root3.join(".seg-424243--px"), [0u8; 16]).expect("write complete segment");
        let res = crate::partition::truncate_partition_tail(&part_root3, &table3.schema, 0);
        assert!(
            matches!(res, Err(Error::CorruptColumnFile(_))),
            "tail: complete segment without a txid must not legitimize, got {res:?}"
        );
        assert_eq!(live_ts_values(&part_root3), vec![1, 2]);
        let cut = crate::partition::truncate_partition_tail_for_txid(
            &part_root3,
            &table3.schema,
            0,
            Some(424243),
        );
        assert!(
            matches!(cut, Err(Error::CorruptColumnFile(_))),
            "tail: segments without the --start meta must not legitimize, got {cut:?}"
        );
        assert_eq!(live_ts_values(&part_root3), vec![1, 2]);
        fs::write(part_root3.join(".seg-424243--start"), b"0").expect("write seg start meta");
        let cut = crate::partition::truncate_partition_tail_for_txid(
            &part_root3,
            &table3.schema,
            0,
            Some(424243),
        )
        .expect("tail keep_rows=0 COPY segment-rollback shape (txid + start meta) must succeed");
        assert_eq!(cut, 0);
        assert_eq!(live_ts_values(&part_root3), Vec::<i64>::new());
    }

    /// #434 reviewer case 3 through the real rollback path:
    /// presync a watermark, cut the partition with the rollback
    /// truncate (`truncate_partition_to_inner` — the inner behind
    /// `truncate_partition_date_for_commit_record`, which the
    /// replicated TxCommit rollback in `src/sql/tx.rs` calls),
    /// then regrow with a product INSERT append to the recorded
    /// length. The pre-fix length-only watermark covered again;
    /// the cut's writer-epoch bump must invalidate it, so a
    /// marker apply after this sequence syncs before publishing
    /// its pointer (F7).
    #[test]
    fn presync_watermark_invalidated_by_rollback_truncate_and_append() {
        let _serial = writer_guard_test_serial();
        let (_dir, mut table, date, part_root) = make_gen_table("wmregrow");
        let layout = crate::partition::LayoutDesc::default();
        crate::partition::presync_live_partition(
            &part_root,
            &table.schema,
            "gen-000001",
            &layout,
            2,
        )
        .expect("presync");
        assert!(
            crate::partition::live_partition_covered(
                &part_root,
                &table.schema,
                "gen-000001",
                &layout,
                2,
            ),
            "recorded sync covers its apply"
        );
        table.truncate_partition_to(date, 1).expect("rollback cut");
        table
            .append(
                date,
                crate::types::Batch::new(vec![
                    ColumnData::Timestamp(vec![99]),
                    ColumnData::Float(vec![9.0]),
                ]),
            )
            .expect("regrow append");
        table.flush_buffers().expect("flush regrow");
        assert!(
            !crate::partition::live_partition_covered(
                &part_root,
                &table.schema,
                "gen-000001",
                &layout,
                2,
            ),
            "#434 case 3 (product path): truncate-then-regrow must not \
             resurrect coverage"
        );
    }

    // ---- #420/#428/#429 cut-SIGBUS reproductions (2026-12-25) ----
    //
    // A pinned snapshot mmaps a column at its pre-cut length (520
    // rows = 4160 bytes = 2 pages for the 8-byte columns). Any cut
    // that shortens the *same inode* to 512 rows (4096 bytes = 1
    // page) strands the second mapped page: the next read of row
    // 519 faults SIGBUS and kills the test process. The fix must
    // cut copy-on-write (pinned keeps the old inode), propagate to
    // every hardlinked name, and fail loudly — never in-place —
    // when no copy/clone can be materialised (#429).

    fn cut420_setup520() -> (Table, PathBuf, PathBuf, PathBuf, i64) {
        let (mut table, root) = test_table();
        let date = date_at(0);
        let base_ts = 1_767_225_600_000_000_000i64;
        for i in 0..520 {
            table
                .append_columns(date, batch(base_ts + i as i64, i as f64))
                .expect("append");
        }
        table.flush().expect("flush");
        let part_root = root.join(date.to_string()).join("t");
        let storage = crate::partition::resolve_storage_dir(&part_root);
        (table, root, part_root, storage, base_ts)
    }

    fn cut420_pin520(table: &Table, date: Date) -> crate::partition::Partition {
        let live = table.partition(date).expect("partition");
        live.pin_snapshot_state();
        let snap = live.snapshot_clone(520);
        assert_eq!(snap.timestamp_column("ts").expect("ts").len(), 520);
        snap
    }

    fn cut420_assert_pinned(snap: &crate::partition::Partition, base_ts: i64) {
        let got = snap.timestamp_column("ts").expect("ts after cut");
        assert_eq!(got.len(), 520, "pinned snapshot must survive the cut");
        assert_eq!(got[519], base_ts + 519, "pinned row 519 intact");
    }

    /// #420 (a): boot recovery torn-tail trim over a pinned
    /// previous-incarnation snapshot. #397 Step 1c already routes
    /// this loop through the COW helper for nlink==1 files, so this
    /// case is expected to pass on the pre-fix tree too (evidence
    /// for what 1c closed); the remaining #420 paths are below.
    #[test]
    fn cut420_recovery_pinned_survives() {
        let _serial = writer_guard_test_serial();
        let (table, root, part_root, storage, base_ts) = cut420_setup520();
        let date = date_at(0);
        let snap = cut420_pin520(&table, date);
        // Simulate the torn tail: px holds only 512 complete rows.
        let px = storage.join("px");
        std::fs::OpenOptions::new()
            .write(true)
            .open(&px)
            .expect("open px")
            .set_len(4096)
            .expect("shorten px");
        let report =
            crate::partition::recover_partition_dir(&part_root, &table.schema).expect("recover");
        assert_eq!(report.row_count, 512, "recovery cuts to the common rows");
        assert_eq!(
            fs::metadata(storage.join("ts")).expect("ts meta").len(),
            4096,
            "live ts cut to 512 rows"
        );
        cut420_assert_pinned(&snap, base_ts);
        println!("cut420_recovery_pinned_survives N=1 pinned intact");
        let _ = fs::remove_dir_all(&root);
    }

    /// #420 (b): `Table::truncate_partition_to` (rollback cuts) must
    /// not shorten a pinned column inode in place.
    #[test]
    fn cut420_table_truncate_pinned_survives() {
        let _serial = writer_guard_test_serial();
        let (table, root, _part_root, storage, base_ts) = cut420_setup520();
        let date = date_at(0);
        let snap = cut420_pin520(&table, date);
        table.truncate_partition_to(date, 512).expect("cut");
        assert_eq!(
            fs::metadata(storage.join("ts")).expect("ts meta").len(),
            4096,
            "live ts cut to 512 rows"
        );
        cut420_assert_pinned(&snap, base_ts);
        println!("cut420_table_truncate_pinned_survives N=1 pinned intact");
        let _ = fs::remove_dir_all(&root);
    }

    /// #420 (b): the by-path tail cut (`truncate_partition_tail`,
    /// COPY journal roll-forward) must not shorten in place either.
    #[test]
    fn cut420_tail_truncate_pinned_survives() {
        let _serial = writer_guard_test_serial();
        let (table, root, part_root, storage, base_ts) = cut420_setup520();
        let date = date_at(0);
        let snap = cut420_pin520(&table, date);
        let kept = crate::partition::truncate_partition_tail(&part_root, &table.schema, 512)
            .expect("tail cut");
        assert_eq!(kept, 512);
        assert_eq!(
            fs::metadata(storage.join("ts")).expect("ts meta").len(),
            4096,
            "live ts cut to 512 rows"
        );
        cut420_assert_pinned(&snap, base_ts);
        println!("cut420_tail_truncate_pinned_survives N=1 pinned intact");
        let _ = fs::remove_dir_all(&root);
    }

    /// #428 + #420 (c): with every live column hardlinked into a
    /// staged `gen-1`, the cut must (i) leave the pinned snapshot
    /// intact, (ii) make the sibling see the cut (sibling length ==
    /// live length), and (iii) not resurrect cut rows when recovery
    /// later runs generation cleanup/adoption.
    #[test]
    fn cut420_hardlink_pinned_and_no_resurrection() {
        let _serial = writer_guard_test_serial();
        let (table, root, part_root, storage, base_ts) = cut420_setup520();
        let date = date_at(0);
        let snap = cut420_pin520(&table, date);
        let staged = part_root.join("gen-1");
        fs::create_dir_all(&staged).expect("staged dir");
        for def in &table.schema {
            fs::hard_link(storage.join(&def.name), staged.join(&def.name)).expect("hardlink");
        }
        table.truncate_partition_to(date, 512).expect("cut");
        let after = fs::metadata(storage.join("ts")).expect("ts meta").len();
        let sibling = fs::metadata(staged.join("ts")).expect("sibling meta").len();
        assert_eq!(after, 4096, "live ts cut to 512 rows");
        assert_eq!(sibling, after, "hardlinked sibling must see the cut");
        cut420_assert_pinned(&snap, base_ts);
        let report =
            crate::partition::recover_partition_dir(&part_root, &table.schema).expect("recover");
        assert_eq!(
            report.row_count, 512,
            "recovery must not resurrect the cut rows from gen-1"
        );
        println!("cut420_hardlink_pinned_and_no_resurrection N=1 sibling=after=4096 recovered=512");
        let _ = fs::remove_dir_all(&root);
    }

    /// #420 (c) small shape: hardlinked staged generation must not
    /// resurrect rows cut by COW rename (the naive-COW regression:
    /// live name detaches from the shared inode, adoption of the
    /// still-full sibling brings the rows back).
    #[test]
    fn cut420_hardlink_cow_no_resurrection_small() {
        let _serial = writer_guard_test_serial();
        let (mut table, root) = test_table();
        let date = date_at(0);
        let base_ts = 1_767_225_600_000_000_000i64;
        for i in 0..4 {
            table
                .append_columns(date, batch(base_ts + i, (i + 1) as f64))
                .expect("append");
        }
        table.flush().expect("flush");
        let part_root = root.join(date.to_string()).join("t");
        let storage = crate::partition::resolve_storage_dir(&part_root);
        let staged = part_root.join("gen-1");
        fs::create_dir_all(&staged).expect("staged dir");
        for def in &table.schema {
            fs::hard_link(storage.join(&def.name), staged.join(&def.name)).expect("hardlink");
        }
        table.truncate_partition_to(date, 1).expect("cut");
        let report =
            crate::partition::recover_partition_dir(&part_root, &table.schema).expect("recover");
        assert_eq!(report.row_count, 1, "cut rows must stay cut after recovery");
        println!("cut420_hardlink_cow_no_resurrection_small N=1 recovered=1");
        let _ = fs::remove_dir_all(&root);
    }

    /// #429: when the COW copy/clone cannot be materialised (here:
    /// the storage dir is unwritable, the same Err branch ENOSPC
    /// takes), the cut must fail loudly with every live file
    /// unchanged — never fall back to in-place `set_len`, which
    /// strands the pinned snapshot (SIGBUS on the next read). On a
    /// reflink-capable filesystem the clone needs no temp data
    /// blocks but still needs a temp name; the assertions accept
    /// either the loud error or a completed cut, and require the
    /// pinned row intact either way.
    #[test]
    fn cut420_enospc_pinned_no_sigbus_loud() {
        let _serial = writer_guard_test_serial();
        let (table, root, _part_root, storage, base_ts) = cut420_setup520();
        let date = date_at(0);
        let snap = cut420_pin520(&table, date);
        use std::os::unix::fs::PermissionsExt as _;
        let perm = fs::metadata(&storage).expect("storage meta").permissions();
        fs::set_permissions(&storage, fs::Permissions::from_mode(0o555))
            .expect("make storage dir read-only");
        let cut = table.truncate_partition_to(date, 512);
        let ts_len = fs::metadata(storage.join("ts")).expect("ts meta").len();
        fs::set_permissions(&storage, perm).expect("restore storage dir perms");
        match &cut {
            Ok(()) => assert_eq!(ts_len, 4096, "completed cut must land at 512 rows"),
            Err(e) => assert_eq!(
                ts_len, 4160,
                "failed cut must leave ts unchanged (no in-place SIGBUS fallback): {e:?}"
            ),
        }
        cut420_assert_pinned(&snap, base_ts);
        println!(
            "cut420_enospc_pinned_no_sigbus_loud N=1 cut_ok={} ts_len={ts_len} pinned intact",
            cut.is_ok()
        );
        let _ = fs::remove_dir_all(&root);
    }

    /// #458 speed shape: with no pinned snapshot and `nlink == 1`,
    /// the cut is in-place (same inode, main's O(1) metadata cost)
    /// — the registry fast path, not a prefix copy. Fails on any
    /// always-COW implementation (inode changes); passes on main
    /// (where every cut is in-place) by design: this guards the
    /// fast path, the pinned tests above guard the slow path.
    #[test]
    fn cut420_unpinned_cut_in_place_keeps_inode() {
        let _serial = writer_guard_test_serial();
        let (table, root, _part_root, storage, base_ts) = cut420_setup520();
        let date = date_at(0);
        use std::os::unix::fs::MetadataExt as _;
        let ts_path = storage.join("ts");
        let ino_before = fs::metadata(&ts_path).expect("ts meta").ino();
        table.truncate_partition_to(date, 512).expect("cut");
        let ino_after = fs::metadata(&ts_path).expect("ts meta").ino();
        assert_eq!(
            ino_after, ino_before,
            "unpinned singly-linked cut must stay in-place (#458 fast path)"
        );
        assert_eq!(
            fs::metadata(&ts_path).expect("ts meta").len(),
            4096,
            "live ts cut to 512 rows"
        );
        let live = table.partition(date).expect("partition");
        let got = live.timestamp_column("ts").expect("ts values");
        assert_eq!(got.len(), 512);
        assert_eq!(got[511], base_ts + 511);
        println!("cut420_unpinned_cut_in_place_keeps_inode N=1 ino={ino_before} len=4096");
        let _ = fs::remove_dir_all(&root);
    }

    /// #458 counterpart: with a snapshot pinned past the new end,
    /// the registry must force the COW path (inode changes) and
    /// the pinned row stays intact. On the pre-fix tree the inode
    /// is unchanged (in-place) — the assertion fails cleanly
    /// before any pinned read can SIGBUS.
    #[test]
    fn cut420_pinned_cut_cow_replaces_inode() {
        let _serial = writer_guard_test_serial();
        let (table, root, _part_root, storage, base_ts) = cut420_setup520();
        let date = date_at(0);
        let snap = cut420_pin520(&table, date);
        use std::os::unix::fs::MetadataExt as _;
        let ts_path = storage.join("ts");
        let ino_before = fs::metadata(&ts_path).expect("ts meta").ino();
        table.truncate_partition_to(date, 512).expect("cut");
        let ino_after = fs::metadata(&ts_path).expect("ts meta").ino();
        assert_ne!(
            ino_after, ino_before,
            "pinned cut must take the COW path (registry saw the pin)"
        );
        cut420_assert_pinned(&snap, base_ts);
        println!("cut420_pinned_cut_cow_replaces_inode N=1 ino {ino_before}->{ino_after}");
        let _ = fs::remove_dir_all(&root);
    }

    /// #287 round 3 (reviewer matrix N=4/N=5): complete segment
    /// files of a STALE other txid, or of MIXED txids, beside a torn
    /// live generation must be loud at BOTH truncate sites with the
    /// live `ts` rows intact — round 2 accepted any txid per column
    /// and silently cut `ts` to zero. Only the txid variant naming
    /// the single owning txid, with its `--start` meta present and
    /// a complete segment for every missing column, may cut.
    #[test]
    fn truncate_missing_column_other_and_mixed_txid_segments_is_loud() {
        let _serial = writer_guard_test_serial();
        // Three-column table (ts/px/qty), live gen holds only `ts`.
        let setup3 = |name: &str| {
            let dir = tempfile::tempdir().expect("tempdir");
            let root = dir.path().to_path_buf();
            let schema = vec![
                ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
                ColumnDef::new("px", ColumnType::Float).expect("px"),
                ColumnDef::new("qty", ColumnType::Long).expect("qty"),
            ];
            let db = crate::Database::open(&root).expect("db");
            let mut table = db.create_table(name, schema).expect("table");
            let date = Date::new(2026, 1, 5).expect("date");
            table
                .append(
                    date,
                    crate::types::Batch::new(vec![
                        ColumnData::Timestamp(vec![1, 2]),
                        ColumnData::Float(vec![1.0, 2.0]),
                        ColumnData::Long(vec![7, 8]),
                    ]),
                )
                .expect("seed append");
            table.flush_buffers().expect("flush seed");
            let part_root = root.join("2026.01.05").join(name);
            let gen1 = part_root.join("gen-000001");
            fs::create_dir_all(&gen1).expect("gen1");
            for col in ["ts", "px", "qty"] {
                fs::rename(part_root.join(col), gen1.join(col)).expect("move col");
            }
            crate::partition::flip_current(&part_root, "gen-000001").expect("flip1");
            fs::remove_file(gen1.join("px")).expect("remove px");
            fs::remove_file(gen1.join("qty")).expect("remove qty");
            table.drop_writer_for_date(date).expect("drop writer");
            (dir, table, date, part_root)
        };
        let assert_loud_both = |table: &Table,
                                date: Date,
                                part_root: &Path,
                                schema: &[ColumnDef],
                                txid: Option<u64>,
                                what: &str| {
            let res = table.truncate_partition_to_for_txid(date, 0, txid);
            assert!(
                matches!(res, Err(Error::CorruptColumnFile(_))),
                "{what}: truncate_partition_to must be loud, got {res:?}"
            );
            let res =
                crate::partition::truncate_partition_tail_for_txid(part_root, schema, 0, txid);
            assert!(
                matches!(res, Err(Error::CorruptColumnFile(_))),
                "{what}: truncate_partition_tail must be loud, got {res:?}"
            );
            assert_eq!(
                live_ts_values(part_root),
                vec![1, 2],
                "{what}: live ts must be intact after a loud refusal"
            );
        };

        // N=4 stale_segment_other_txid: complete `.seg-700--px/qty`
        // from an unrelated earlier COPY beside torn live `ts`.
        {
            let (_dir, table, date, part_root) = setup3("truncstale700");
            fs::write(part_root.join(".seg-700--px"), [0u8; 16]).expect("seg px 700");
            fs::write(part_root.join(".seg-700--qty"), [0u8; 16]).expect("seg qty 700");
            // No txid, and txid 700 without its --start meta: loud.
            assert_loud_both(
                &table,
                date,
                &part_root,
                &table.schema,
                None,
                "stale700 no-txid",
            );
            assert_loud_both(
                &table,
                date,
                &part_root,
                &table.schema,
                Some(700),
                "stale700 no-start",
            );
            // Positive control: txid 700 WITH its start meta is the
            // real rollback shape and may cut.
            fs::write(part_root.join(".seg-700--start"), b"0").expect("seg start 700");
            table
                .truncate_partition_to_for_txid(date, 0, Some(700))
                .expect("stale700 with start meta + owning txid must succeed");
            assert_eq!(live_ts_values(&part_root), Vec::<i64>::new());
        }

        // N=5 mixed_txid_segments: px from 700, qty from 701. Neither
        // txid owns both columns, so even with both start metas
        // present every variant stays loud and `ts` survives.
        {
            let (_dir, table, date, part_root) = setup3("truncmixed700");
            fs::write(part_root.join(".seg-700--px"), [0u8; 16]).expect("seg px 700");
            fs::write(part_root.join(".seg-701--qty"), [0u8; 16]).expect("seg qty 701");
            fs::write(part_root.join(".seg-700--start"), b"0").expect("seg start 700");
            fs::write(part_root.join(".seg-701--start"), b"0").expect("seg start 701");
            assert_loud_both(
                &table,
                date,
                &part_root,
                &table.schema,
                None,
                "mixed no-txid",
            );
            assert_loud_both(
                &table,
                date,
                &part_root,
                &table.schema,
                Some(700),
                "mixed txid700 (no qty seg)",
            );
            assert_loud_both(
                &table,
                date,
                &part_root,
                &table.schema,
                Some(701),
                "mixed txid701 (no px seg)",
            );
        }
    }

    /// #287 round 4: on the replicated path the allocation evidence
    /// is the commit record's recorded start, never a `--start` meta
    /// file (none is written there). With NO meta file present: the
    /// record variant naming the owning txid and its recorded start
    /// (== keep_rows) may cut at both sites; a wrong recorded start,
    /// a wrong txid, and the meta variant (no meta on disk) all stay
    /// loud with live `ts` intact.
    #[test]
    fn truncate_missing_column_commit_record_proof() {
        let _serial = writer_guard_test_serial();
        let setup = |name: &str, txid: u64| {
            let (dir, table, date, part_root) = make_gen_table(name);
            fs::remove_file(part_root.join("gen-000001/px")).expect("remove px");
            fs::write(part_root.join(format!(".seg-{txid}--px")), [0u8; 16])
                .expect("write complete segment");
            table.drop_writer_for_date(date).expect("drop writer");
            (dir, table, date, part_root)
        };

        // Wrong recorded start (5 != keep_rows 0): loud, uncut.
        {
            let (_dir, table, date, part_root) = setup("truncrecordwrongstart", 424250);
            let res = table.truncate_partition_to_for_commit_record(date, 0, 424250, 5);
            assert!(
                matches!(res, Err(Error::CorruptColumnFile(_))),
                "record start != keep_rows must be loud, got {res:?}"
            );
            assert_eq!(live_ts_values(&part_root), vec![1, 2]);
            let cut = crate::partition::truncate_partition_tail_for_commit_record(
                &part_root,
                &table.schema,
                0,
                424250,
                5,
            );
            assert!(
                matches!(cut, Err(Error::CorruptColumnFile(_))),
                "tail: record start != keep_rows must be loud, got {cut:?}"
            );
            assert_eq!(live_ts_values(&part_root), vec![1, 2]);
        }

        // Wrong txid in the record proof (segments belong to 424251):
        // loud at both sites, uncut.
        {
            let (_dir, table, date, part_root) = setup("truncrecordwrongtxid", 424251);
            let res = table.truncate_partition_to_for_commit_record(date, 0, 424252, 0);
            assert!(
                matches!(res, Err(Error::CorruptColumnFile(_))),
                "record proof of another txid must be loud, got {res:?}"
            );
            assert_eq!(live_ts_values(&part_root), vec![1, 2]);
            let cut = crate::partition::truncate_partition_tail_for_commit_record(
                &part_root,
                &table.schema,
                0,
                424252,
                0,
            );
            assert!(
                matches!(cut, Err(Error::CorruptColumnFile(_))),
                "tail: record proof of another txid must be loud, got {cut:?}"
            );
            assert_eq!(live_ts_values(&part_root), vec![1, 2]);
        }

        // Owning txid + recorded start == keep_rows, and NO `--start`
        // meta anywhere: the replicated rollback shape may cut.
        {
            let (_dir, table, date, part_root) = setup("truncrecordok", 424253);
            assert!(
                !part_root.join(".seg-424253--start").exists(),
                "replicated shape must carry no start meta"
            );
            // The meta variant stays loud without a meta file (the
            // standalone evidence source is a different proof).
            let res = table.truncate_partition_to_for_txid(date, 0, Some(424253));
            assert!(
                matches!(res, Err(Error::CorruptColumnFile(_))),
                "meta variant without a meta file must be loud, got {res:?}"
            );
            assert_eq!(live_ts_values(&part_root), vec![1, 2]);
            table
                .truncate_partition_to_for_commit_record(date, 0, 424253, 0)
                .expect("record proof (owning txid, start == keep_rows) must succeed");
            assert_eq!(live_ts_values(&part_root), Vec::<i64>::new());
        }

        // Tail mirror of the positive record proof, again meta-free.
        {
            let (_dir, table, _date, part_root) = setup("truncrecordoktail", 424254);
            let cut = crate::partition::truncate_partition_tail_for_commit_record(
                &part_root,
                &table.schema,
                0,
                424254,
                0,
            )
            .expect("tail record proof must succeed");
            assert_eq!(cut, 0);
            assert_eq!(live_ts_values(&part_root), Vec::<i64>::new());
        }
    }

    /// The cached-writer physical count tracks every successful
    /// batch (seeded at open, bumped per append) and agrees with
    /// the on-disk metadata count; physical-count callers
    /// (positional replication reserve/apply validation) rely on
    /// it instead of statting the column files per statement.
    #[test]
    fn writer_row_count_tracks_appends() {
        let (mut table, root) = test_table();
        let date = date_at(0);
        let base_ts = 1_767_225_600_000_000_000i64;
        assert_eq!(table.writer_row_count(date), None, "no writer yet");
        table
            .append_columns(
                date,
                vec![
                    ColumnData::Timestamp(vec![base_ts, base_ts + 1, base_ts + 2]),
                    ColumnData::SymbolStr(vec![
                        Some("AAPL".to_string()),
                        Some("AAPL".to_string()),
                        Some("MSFT".to_string()),
                    ]),
                    ColumnData::Float(vec![1.0, 2.0, 3.0]),
                    ColumnData::Long(vec![7, 8, 9]),
                ],
            )
            .expect("append 3");
        assert_eq!(table.writer_row_count(date), Some(3));
        table
            .append_columns(date, batch(base_ts + 3, 4.0))
            .expect("append 1 more");
        assert_eq!(table.writer_row_count(date), Some(4));
        assert_eq!(
            table.row_count(date).expect("metadata rc"),
            4,
            "writer count must agree with the column files"
        );
        let _ = fs::remove_dir_all(&root);
    }

    /// Rollback truncation drops the writer, so the cached count
    /// cannot go stale across it: the count falls back to the
    /// (truncated) files, and the next append reseeds from them.
    #[test]
    fn writer_row_count_dropped_by_truncate_and_close() {
        let (mut table, root) = test_table();
        let date = date_at(0);
        let base_ts = 1_767_225_600_000_000_000i64;
        for i in 0..3i64 {
            table
                .append_columns(date, batch(base_ts + i, 1.0))
                .expect("append");
        }
        assert_eq!(table.writer_row_count(date), Some(3));
        table.truncate_partition_to(date, 1).expect("truncate");
        assert_eq!(
            table.writer_row_count(date),
            None,
            "truncate drops the writer (and its count)"
        );
        assert_eq!(table.row_count(date).expect("rc after truncate"), 1);
        table
            .append_columns(date, batch(base_ts + 3, 2.0))
            .expect("reopen append");
        assert_eq!(
            table.writer_row_count(date),
            Some(2),
            "reopen reseeds from the truncated files"
        );
        // Close drops the writer too, and the cold-path fence
        // (no cached writer -> `.closed` stat) still refuses.
        table.close_partition(date).expect("close");
        assert_eq!(table.writer_row_count(date), None);
        assert!(table.is_closed(date), "closed partition reports closed");
        assert!(matches!(
            table.append_columns(date, batch(base_ts + 4, 3.0)),
            Err(Error::PartitionClosed(_))
        ));
        let _ = fs::remove_dir_all(&root);
    }

    /// `append_borrowed` (replication apply's no-clone path) must
    /// land identical rows to the owned `append`: symbols interned
    /// in first-seen order across borrowed-then-owned batches, the
    /// source batch left untouched (still `SymbolStr`), and refused
    /// batches (type mismatch, closed partition) writing nothing.
    #[test]
    fn append_borrowed_matches_owned_append_and_fences() {
        let (mut table, root) = test_table();
        let date = date_at(0);
        let base_ts = 1_767_225_600_000_000_000i64;
        let borrowed: Vec<ColumnData> = vec![
            ColumnData::Timestamp(vec![base_ts, base_ts + 1, base_ts + 2]),
            ColumnData::SymbolStr(vec![
                Some("MSFT".to_string()),
                Some("AAPL".to_string()),
                Some("MSFT".to_string()),
            ]),
            ColumnData::Float(vec![1.0, 2.0, 3.0]),
            ColumnData::Long(vec![7, 8, 9]),
        ];
        assert_eq!(
            table
                .append_borrowed(date, &borrowed)
                .expect("borrowed append"),
            3
        );
        assert!(
            matches!(borrowed[1], ColumnData::SymbolStr(_)),
            "borrowed append must not consume or mutate its source batch"
        );
        assert_eq!(table.writer_row_count(date), Some(3));
        // Owned append after borrowed: AAPL is already interned.
        table
            .append_columns(date, batch(base_ts + 3, 4.0))
            .expect("owned append");
        // Type mismatch (Float where LONG expected) is refused and
        // writes nothing.
        let bad: Vec<ColumnData> = vec![
            ColumnData::Timestamp(vec![base_ts + 4]),
            ColumnData::SymbolStr(vec![Some("AAPL".to_string())]),
            ColumnData::Float(vec![5.0]),
            ColumnData::Float(vec![5.0]),
        ];
        assert!(
            table.append_borrowed(date, &bad).is_err(),
            "type mismatch refused"
        );
        assert_eq!(
            table.writer_row_count(date),
            Some(4),
            "refusal wrote nothing"
        );
        table.flush().expect("flush");
        let part = table.partition(date).expect("partition");
        assert_eq!(
            part.symbol_column("sym").expect("sym"),
            &[0, 1, 0, 1],
            "first-seen order: MSFT=0, AAPL=1, then owned AAPL=1"
        );
        assert_eq!(part.long_column("qty").expect("qty"), &[7, 8, 9, 7]);
        assert_eq!(part.timestamp_column("ts").expect("ts")[3], base_ts + 3);
        assert_eq!(part.row_count().expect("rc"), 4);
        drop(part);
        // Regression: sealing through a `Partition` handle does NOT
        // drop this table's cached writer, yet later appends (owned
        // and borrowed) must still refuse via the `.closed` fence.
        let mut sealed = table.partition(date).expect("partition for seal");
        sealed.close().expect("partition-handle close");
        drop(sealed);
        assert!(table.is_closed(date), "partition-handle seal is visible");
        assert!(matches!(
            table.append_borrowed(date, &borrowed),
            Err(Error::PartitionClosed(_))
        ));
        assert!(matches!(
            table.append_columns(date, batch(base_ts + 9, 9.0)),
            Err(Error::PartitionClosed(_))
        ));
        // The closed fence also applies after `Table::close_partition`.
        table.close_partition(date).expect("close");
        assert!(matches!(
            table.append_borrowed(date, &borrowed),
            Err(Error::PartitionClosed(_))
        ));
        let _ = fs::remove_dir_all(&root);
    }

    /// A compressed live generation refuses writers even when its
    /// `.closed` marker is lost (I7): appends and writer creation
    /// fail with `PartitionClosed`, truncation fails loudly, and no
    /// raw column file is created beside the `.cz` payloads.
    #[test]
    fn compressed_generation_fences_append_truncate_and_writer_creation() {
        let _serial = crate::compression::compress_test_lock();
        let (mut table, root) = test_table();
        let date = date_at(0);
        let base_ts = 1_767_225_600_000_000_000i64;
        for i in 0..2_000i64 {
            table
                .append_columns(date, batch(base_ts + i, 100.0 + (i % 50) as f64))
                .expect("append fixture row");
        }
        table.flush().expect("flush fixture");
        let part_path = table.partition_path(date).expect("partition_path");
        fs::write(part_path.join(".closed"), b"").expect("closed marker");
        let suite = crate::compress::SuiteConfig {
            min_bytes: 16,
            ..crate::compress::DEFAULT_SUITE
        };
        let outcome = crate::compression::compress_partition_dir(
            &part_path,
            &table.schema,
            &crate::compression::CompressOptions {
                suite,
                require_closed: true,
                publish_lock: None,
                expected_codec_crc: None,
            },
        )
        .expect("compress fixture");
        assert!(!outcome.already_compressed);
        assert_eq!(table.row_count(date).expect("compressed rc"), 2_000);

        // Lose the marker: the fence must not depend on it.
        fs::remove_file(part_path.join(".closed")).expect("remove closed marker");
        // The engine's compress path drops the partition writer before
        // publishing the compressed generation (the append fence in
        // `append` only pays the manifest check when no writer is
        // open); this test compressed the directory directly, so drop
        // the still-cached writer the same way before asserting.
        table.drop_writer_for_date(date).expect("drop writer");
        assert!(
            matches!(
                table.append_columns(date, batch(base_ts + 9_999, 1.0)),
                Err(Error::PartitionClosed(_))
            ),
            "append into a compressed generation must refuse"
        );
        assert!(
            matches!(
                table.ensure_partition_writer(date),
                Err(Error::PartitionClosed(_))
            ),
            "writer creation into a compressed generation must refuse"
        );
        assert!(
            matches!(
                table.truncate_partition_to(date, 1),
                Err(Error::Unsupported(_))
            ),
            "truncating a compressed generation must refuse loudly"
        );
        assert_eq!(table.row_count(date).expect("rc unchanged"), 2_000);
        let storage = resolve_storage_dir(&part_path);
        for def in &table.schema {
            if storage
                .join(crate::compress::cz_file_name(&def.name))
                .is_file()
            {
                assert!(
                    !storage.join(&def.name).exists(),
                    "no raw file may be created beside {}",
                    def.name
                );
            }
        }
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn ensure_partition_writer_creates_and_reuses() {
        let (table, root) = test_table();
        let date = date_at(3);
        table.ensure_partition_writer(date).expect("ensure");
        assert_eq!(table.open_writer_partition_count(), 1);
        table.ensure_partition_writer(date).expect("ensure again");
        assert_eq!(table.open_writer_partition_count(), 1);
        let _ = fs::remove_dir_all(&root);
    }

    /// #243 regression: syncing a dirty-evicted partition by path
    /// (the statement-end `flush` every writer runs) must never
    /// surface a raw ENOENT when the source tree is relocated/
    /// deleted between path resolution and file open — the window a
    /// MOVE finalization + source deletion opens. The sync pause
    /// stops the flush exactly in that window; the test removes the
    /// source tree (the mover's post-switch deletion) and releases
    /// it. Pre-fix: `io error: No such file or directory`. Fixed:
    /// a clear retryable tier error.
    #[test]
    fn dirty_sync_raced_by_source_deletion_never_raw_enoent() {
        let n = TEST_SEQ.fetch_add(1, AtomicOrdering::SeqCst);
        let root =
            std::env::temp_dir().join(format!("esuyo-syncrace-test-{}-{n}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).expect("root");
        let warm =
            std::env::temp_dir().join(format!("esuyo-syncrace-warm-{}-{n}", std::process::id()));
        let _ = fs::remove_dir_all(&warm);
        fs::create_dir_all(&warm).expect("warm root");
        let warm_root = warm.clone();
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
            ColumnDef::new("sym", ColumnType::Symbol).expect("sym"),
            ColumnDef::new("px", ColumnType::Float).expect("px"),
            ColumnDef::new("qty", ColumnType::Long).expect("qty"),
        ];
        let symbols = Arc::new(Mutex::new(SymbolDictionary::open(&root).expect("dict")));
        let mut table = Table::new(
            root.clone(),
            "syncrace".to_string(),
            schema,
            symbols,
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(true)),
        );
        let registry =
            crate::tiering::TierRegistry::load(&root, &[("warm".to_string(), warm_root)], true)
                .expect("load registry");
        table.set_tiers(registry);
        let date = date_at(0);
        table
            .append_columns(date, batch(1_767_225_600_000_000_000, 1.0))
            .expect("append");
        // Drop + mark dirty-evicted (what the mover's buffer hook
        // does), so `flush` takes the by-path dirty sync.
        table.drop_writer_for_date(date).expect("drop writer");
        let table = Arc::new(table);

        arm_sync_pause_for("syncrace");
        let flusher = {
            let table = Arc::clone(&table);
            std::thread::spawn(move || table.flush())
        };
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while !sync_pause_reached() {
            assert!(
                std::time::Instant::now() < deadline,
                "flush never reached the sync pause"
            );
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        // Path resolved + storage dir confirmed, no file opened yet.
        // Remove the source tree: the deletion a real MOVE performs
        // after its placement switch.
        let src_dir = root.join(date.to_string());
        assert!(src_dir.is_dir(), "source tree must exist at the pause");
        fs::remove_dir_all(&src_dir).expect("simulate mover source deletion");
        release_sync_pause();

        let err = flusher
            .join()
            .expect("flusher thread")
            .expect_err("sync against a vanished partition must fail");
        let msg = err.to_string();
        assert!(
            !msg.contains("No such file or directory"),
            "flush must never surface a raw ENOENT from a racing MOVE: {msg}"
        );
        assert!(
            msg.contains("tier"),
            "flush failure must be a clear tier error: {msg}"
        );
        release_sync_pause();
        let _ = fs::remove_dir_all(&root);
        let _ = fs::remove_dir_all(&warm);
    }

    /// F-07: an ENOSPC-style failure mid-batch (column 3 of 4)
    /// must roll every column back to the pre-batch length, so a
    /// retry without reopening cannot produce misaligned rows.
    #[test]
    fn f07_mid_batch_write_failure_rolls_back_and_retry_aligns() {
        let (mut table, root) = test_table();
        let date = date_at(0);
        let base_ts = 1_767_225_600_000_000_000i64;
        table
            .append_columns(date, batch(base_ts, 1.0))
            .expect("append good batch 1");
        // Fail the third column write of the next batch.
        set_column_write_fault(2);
        let failed = table.append_columns(date, batch(base_ts + 100, 2.0));
        assert!(failed.is_err(), "mid-batch failure must propagate");
        // Retry a different good batch without reopening.
        table
            .append_columns(date, batch(base_ts + 200, 3.0))
            .expect("retry append");
        table.flush().expect("flush");
        let part = table.partition(date).expect("partition");
        assert_eq!(part.row_count().expect("rc"), 2, "only good batches remain");
        let ts = part.timestamp_column("ts").expect("ts");
        assert_eq!(ts[1], base_ts + 200, "row 1 ts must be the retry batch's");
        let px = part.float_column("px").expect("px");
        assert_eq!(px[1], 3.0, "row 1 px must align with the retry ts");
        let _ = fs::remove_dir_all(&root);
    }

    /// #381: ENOSPC at the flush *after* a successful `write_batch`
    /// must still roll every column back to its PRE-batch length.
    /// `write_batch` advances the tracked lengths before the flush,
    /// so rolling back to the writer's current lengths (the pre-fix
    /// behaviour) `set_len`-extends files whose bytes never landed
    /// with zeros and tears the partition. File lengths after the
    /// failed append must be byte-identical to the acked state, and
    /// a retry must land aligned.
    #[test]
    fn flush_failure_after_write_batch_rolls_back_to_pre_batch_lengths() {
        let (mut table, root) = test_table();
        let date = date_at(0);
        let base_ts = 1_767_225_600_000_000_000i64;
        table
            .append_columns(date, batch(base_ts, 1.0))
            .expect("append good batch");
        table.flush().expect("flush");
        let part_dir = root.join(date.to_string()).join("t");
        let lens_before: Vec<u64> = ["ts", "sym", "px", "qty"]
            .iter()
            .map(|c| fs::metadata(part_dir.join(c)).expect("meta").len())
            .collect();
        set_flush_buffers_fault();
        let failed = table.append_columns(date, batch(base_ts + 100, 2.0));
        assert!(failed.is_err(), "flush failure must propagate");
        let lens_after: Vec<u64> = ["ts", "sym", "px", "qty"]
            .iter()
            .map(|c| fs::metadata(part_dir.join(c)).expect("meta").len())
            .collect();
        assert_eq!(
            lens_after, lens_before,
            "flush-failed append changed column lengths"
        );
        table
            .append_columns(date, batch(base_ts + 200, 3.0))
            .expect("retry append");
        table.flush().expect("flush");
        let part = table.partition(date).expect("partition");
        assert_eq!(part.row_count().expect("rc"), 2, "only acked + retry rows");
        let ts = part.timestamp_column("ts").expect("ts");
        assert_eq!(ts[1], base_ts + 200, "row 1 must be the retry batch's");
        let px = part.float_column("px").expect("px");
        assert_eq!(px[1], 3.0, "row 1 px must align with the retry ts");
        let _ = fs::remove_dir_all(&root);
    }

    /// #381: `truncate_partition_to` must validate the WHOLE cut
    /// plan before the first `set_len`. A var blob torn shorter
    /// than `offsets[keep_rows]` used to fail only after earlier
    /// columns were already shortened — a half-cut partition. The
    /// fixed tree refuses with nothing cut; the fixed column
    /// lengths stay exactly as they were.
    #[test]
    fn truncate_refuses_torn_blob_without_half_cutting() {
        let n = TEST_SEQ.fetch_add(1, AtomicOrdering::SeqCst);
        let root = std::env::temp_dir().join(format!("esuyo-trunctorn-{}-{n}", std::process::id()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).expect("root");
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
            ColumnDef::new("v", ColumnType::Numeric).expect("v"),
        ];
        let symbols = Arc::new(Mutex::new(SymbolDictionary::open(&root).expect("dict")));
        let mut table = Table::new(
            root.clone(),
            "t".to_string(),
            schema,
            symbols,
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(true)),
        );
        let date = date_at(0);
        let base_ts = 1_767_225_600_000_000_000i64;
        table
            .append_columns(
                date,
                vec![
                    ColumnData::Timestamp(vec![base_ts, base_ts + 1]),
                    ColumnData::NumericVar(vec![
                        Some(crate::Decimal::from_i64(11)),
                        Some(crate::Decimal::from_i64(22)),
                    ]),
                ],
            )
            .expect("append var rows");
        table.flush().expect("flush");
        let part_dir = root.join(date.to_string()).join("t");
        // Simulate the torn blob: every blob byte lost.
        let blob_path = part_dir.join("v~var");
        OpenOptions::new()
            .write(true)
            .open(&blob_path)
            .expect("open blob")
            .set_len(0)
            .expect("tear blob");
        let ts_len_before = fs::metadata(part_dir.join("ts")).expect("meta").len();
        let off_len_before = fs::metadata(part_dir.join("v")).expect("meta").len();
        assert_eq!(ts_len_before, 16);
        assert_eq!(off_len_before, 24, "2 rows + 1 offset entry");
        let res = table.truncate_partition_to(date, 1);
        assert!(
            res.is_err(),
            "truncate below a torn blob must refuse (acked bytes lost)"
        );
        assert_eq!(
            fs::metadata(part_dir.join("ts")).expect("meta").len(),
            ts_len_before,
            "half-cut: ts shortened before the refusal"
        );
        assert_eq!(
            fs::metadata(part_dir.join("v")).expect("meta").len(),
            off_len_before,
            "half-cut: offsets shortened before the refusal"
        );
        let _ = fs::remove_dir_all(&root);
    }

    /// F-09: creating a new partition must surface a directory
    /// sync failure instead of acking the first append as durable.
    /// Issue #426: a retry with the fault still armed must fail
    /// again — the first failure rolls the created chain back and
    /// registers it unproven, so the retry re-attempts the parent
    /// syncs instead of acking into leftover directories.
    #[test]
    fn f09_partition_creation_surfaces_dir_sync_failure() {
        let (mut table, root) = test_table();
        let date = date_at(0);
        let base_ts = 1_767_225_600_000_000_000i64;
        crate::partition::set_sync_dir_fault(true);
        let res = table.append_columns(date, batch(base_ts, 1.0));
        assert!(
            res.is_err(),
            "first append to a new partition must fail when creation dir syncs fail"
        );
        // #426: retry with the fault STILL armed must fail again.
        let res2 = table.append_columns(date, batch(base_ts, 1.0));
        crate::partition::set_sync_dir_fault(false);
        assert!(
            res2.is_err(),
            "retry with dir-sync fault armed must re-sync parents and fail, got {res2:?}"
        );
        table
            .append_columns(date, batch(base_ts, 1.0))
            .expect("append after disarm");
        assert_eq!(table.row_count(date).expect("rc"), 1);
        let _ = fs::remove_dir_all(&root);
    }

    /// Serializes the #250 layout-race tests: they share the
    /// process-global layout-pause statics.
    static LAYOUT_RACE_TEST_LOCK: Mutex<()> = Mutex::new(());

    /// Two-tier table `t` (hot + warm) with 40 rows on 2026-12-11,
    /// flushed and wrapped in an `Arc` (the shape of the #243-review
    /// fault probes, now permanent).
    fn layout_race_setup(
        cluster: bool,
    ) -> (
        PathBuf,
        PathBuf,
        Arc<crate::tiering::TierRegistry>,
        Arc<Table>,
        Date,
    ) {
        let n = TEST_SEQ.fetch_add(1, AtomicOrdering::SeqCst);
        let base =
            std::env::temp_dir().join(format!("esuyo-layoutrace-{}-{n}", std::process::id()));
        let _ = fs::remove_dir_all(&base);
        let hot = base.join("hot");
        let warm = base.join("warm");
        fs::create_dir_all(&hot).expect("hot root");
        fs::create_dir_all(&warm).expect("warm root");
        let schema = vec![
            ColumnDef::new("ts", ColumnType::Timestamp).expect("ts"),
            ColumnDef::new("sym", ColumnType::Symbol).expect("sym"),
            ColumnDef::new("px", ColumnType::Float).expect("px"),
            ColumnDef::new("qty", ColumnType::Long).expect("qty"),
        ];
        let symbols = Arc::new(Mutex::new(SymbolDictionary::open(&hot).expect("dict")));
        let mut table = Table::new(
            hot.clone(),
            "t".to_string(),
            schema,
            symbols,
            Arc::new(AtomicBool::new(false)),
            Arc::new(AtomicBool::new(true)),
        );
        if cluster {
            table
                .set_cluster_by(Some("sym".to_string()))
                .expect("cluster col");
        }
        let registry =
            crate::tiering::TierRegistry::load(&hot, &[("warm".to_string(), warm.clone())], true)
                .expect("load registry");
        table.set_tiers(Arc::clone(&registry));
        let date = Date::new(2026, 12, 11).expect("date");
        let sym = table.intern_symbol("S").expect("intern");
        let cols = vec![
            ColumnData::Timestamp(
                (0..40i64)
                    .map(|i| 1_767_225_600_000_000_000 + i * 1_000_000)
                    .collect(),
            ),
            ColumnData::Symbol(vec![sym; 40]),
            ColumnData::Float(vec![1.5; 40]),
            ColumnData::Long((0..40).collect()),
        ];
        table.append_columns(date, cols).expect("append 40");
        table.flush().expect("flush");
        (base, warm, registry, Arc::new(table), date)
    }

    /// Run `op` on its own thread, pause it immediately after it
    /// resolves the partition path, run a real MOVE to warm while it
    /// is paused, then release it. Returns (op result rendered by
    /// the caller via the thread handle, move result) — implemented
    /// as a closure driver used by the four race tests below.
    fn run_paused_op_racing_move<R>(
        reg: &Arc<crate::tiering::TierRegistry>,
        date: Date,
        op_name: &str,
        op: impl FnOnce() -> R + Send + 'static,
    ) -> (R, crate::error::Result<crate::tiering::MoveOutcome>)
    where
        R: Send + 'static,
    {
        arm_layout_pause_for("t", op_name);
        let epoch_before = reg.epoch(date);
        let op_thread = std::thread::spawn(op);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        while !layout_pause_reached() {
            assert!(
                std::time::Instant::now() < deadline,
                "{op_name} never reached its layout pause"
            );
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        let reg2 = Arc::clone(reg);
        let mover = std::thread::spawn(move || {
            reg2.move_date(date, "warm", crate::tiering::MoveOptions::default())
        });
        // Deterministic rendezvous: on the fixed tree the mover
        // reaches its finalization fence and queues on the layout
        // op's tier write guard (`move_wanted`); on the unfixed
        // tree it completes the move and flips the placement epoch.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
        while !reg.move_wanted_for_test(date) && reg.epoch(date) == epoch_before {
            assert!(
                std::time::Instant::now() < deadline,
                "MOVE never reached finalization nor switched placement"
            );
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        release_layout_pause();
        let op_result = op_thread.join().expect("op thread panicked");
        let move_result = mover.join().expect("mover thread panicked");
        (op_result, move_result)
    }

    /// #250: CLOSE paused after resolving the hot path, raced by a
    /// real MOVE to warm. Fixed: the close holds the tier write
    /// guard, the MOVE finalizes after it, and the `.closed` marker
    /// lands in warm (exactly one tier). Pre-fix (review probe):
    /// `Ok(())` with the marker + ghost dir in superseded hot.
    #[test]
    fn close_raced_by_real_move_lands_marker_in_landing_tier() {
        let _serial = crate::lock(&LAYOUT_RACE_TEST_LOCK);
        let (base, _warm_root, reg, table, date) = layout_race_setup(false);
        let t2 = Arc::clone(&table);
        let (close_res, move_res) =
            run_paused_op_racing_move(&reg, date, "close", move || t2.close_partition(date));
        let move_res = move_res.expect("MOVE must succeed after the guarded close");
        assert!(!move_res.already_there, "MOVE must really relocate");
        close_res.expect("close must succeed on the pre-move placement");
        let hot_dir = base.join("hot").join(date.to_string()).join("t");
        let warm_dir = base.join("warm").join(date.to_string()).join("t");
        assert!(
            warm_dir.join(".closed").exists(),
            "marker must land in warm"
        );
        assert!(
            !hot_dir.exists(),
            "no ghost partition in the superseded tier"
        );
        assert_eq!(table.row_count(date).expect("rows"), 40);
        let _ = fs::remove_dir_all(&base);
    }

    /// #250: COMPRESS prepare paused after resolving the hot path,
    /// raced by a real MOVE. Fixed: prepare holds the guard, so it
    /// succeeds against the still-live source and the MOVE then
    /// relocates it whole. Pre-fix (review probe): `Unsupported(
    /// "partition .../hot/... does not exist")` after the MOVE.
    #[test]
    fn prepare_compress_raced_by_real_move_succeeds_on_live_source() {
        let _serial = crate::lock(&LAYOUT_RACE_TEST_LOCK);
        let (base, _warm_root, reg, table, date) = layout_race_setup(false);
        table.close_partition(date).expect("close for compress");
        let t2 = Arc::clone(&table);
        let (prep_res, move_res) =
            run_paused_op_racing_move(&reg, date, "compress", move || t2.prepare_compress(date));
        move_res.expect("MOVE must succeed");
        let (root, _schema) =
            prep_res.expect("prepare_compress must succeed on the guarded source");
        assert_eq!(
            root,
            base.join("hot").join(date.to_string()).join("t"),
            "prepare resolved the pre-move source while fenced"
        );
        let hot_dir = base.join("hot").join(date.to_string()).join("t");
        let warm_dir = base.join("warm").join(date.to_string()).join("t");
        assert!(warm_dir.is_dir(), "partition must land in warm");
        assert!(
            !hot_dir.exists(),
            "no ghost partition in the superseded tier"
        );
        assert_eq!(table.row_count(date).expect("rows"), 40);
        let _ = fs::remove_dir_all(&base);
    }

    /// #250: SEAL paused after resolving the hot path, raced by a
    /// real MOVE. Fixed: the seal publishes under the guard and the
    /// MOVE catch-up mirrors the sealed generation into warm.
    #[test]
    fn seal_raced_by_real_move_lands_sealed_in_landing_tier() {
        let _serial = crate::lock(&LAYOUT_RACE_TEST_LOCK);
        let (base, _warm_root, reg, table, date) = layout_race_setup(true);
        let t2 = Arc::clone(&table);
        let (seal_res, move_res) =
            run_paused_op_racing_move(&reg, date, "seal", move || t2.seal_partition(date));
        move_res.expect("MOVE must succeed after the guarded seal");
        let outcome = seal_res.expect("seal must succeed on the guarded source");
        assert_eq!(outcome.rows, 40, "seal must rewrite the real 40 rows");
        let hot_dir = base.join("hot").join(date.to_string()).join("t");
        let warm_dir = base.join("warm").join(date.to_string()).join("t");
        assert!(warm_dir.is_dir(), "sealed partition must land in warm");
        assert!(
            !hot_dir.exists(),
            "no ghost partition in the superseded tier"
        );
        assert_eq!(table.row_count(date).expect("rows"), 40);
        let _ = fs::remove_dir_all(&base);
    }

    /// #250: VACUUM (whole synchronous op, whose prepare pauses
    /// after resolving the hot path) raced by a real MOVE. Fixed:
    /// the op holds the guard across prepare+build+publish and
    /// succeeds; pre-fix it fails with the hot path gone.
    #[test]
    fn vacuum_raced_by_real_move_succeeds_on_live_source() {
        let _serial = crate::lock(&LAYOUT_RACE_TEST_LOCK);
        let (base, _warm_root, reg, table, date) = layout_race_setup(false);
        let t2 = Arc::clone(&table);
        let (vac_res, move_res) =
            run_paused_op_racing_move(&reg, date, "vacuum", move || t2.vacuum_partition(date));
        move_res.expect("MOVE must succeed");
        vac_res.expect("vacuum must succeed on the guarded source");
        let hot_dir = base.join("hot").join(date.to_string()).join("t");
        let warm_dir = base.join("warm").join(date.to_string()).join("t");
        assert!(warm_dir.is_dir(), "partition must land in warm");
        assert!(
            !hot_dir.exists(),
            "no ghost partition in the superseded tier"
        );
        assert_eq!(table.row_count(date).expect("rows"), 40);
        let _ = fs::remove_dir_all(&base);
    }
}
