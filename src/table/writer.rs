use super::*;

/// Buffered append handles for one partition being written.
#[derive(Debug)]
pub(crate) struct PartitionWriter {
    pub(super) columns: Vec<BufWriter<File>>,
    /// Blob writer for variable numeric columns (`None` for fixed
    /// columns); paired with `columns[i]` = offsets file (design §5.4).
    pub(super) var_blobs: Vec<Option<BufWriter<File>>>,
    /// Blob path per column (`None` for fixed columns), for sync.
    pub(super) var_blob_paths: Vec<Option<PathBuf>>,
    /// Current blob byte length per column (= last committed offset).
    pub(super) var_blob_lens: Vec<u64>,
    /// Per-column flag: declared TEXT/VARCHAR/... var-storage column
    /// (issue #226) whose `SymbolStr` batch writes as tagged blob
    /// records instead of being interned to dictionary indexes.
    pub(super) text_var: Vec<bool>,
    /// Per-column local dictionary (round 2, issue #226): string bytes
    /// -> blob offset of the first-occurrence literal, for text-var
    /// columns (`Some` only there). Seeded at writer open from the
    /// existing blob; repeats write reference records while under
    /// `TEXT_DICT_THRESHOLD`, literals only past it.
    pub(super) text_dicts: Vec<Option<crate::types::TextLocalDict>>,
    /// On-disk path per column (schema order), for the sync-recording
    /// test hook.
    pub(super) paths: Vec<PathBuf>,
    /// Designated timestamp column name (first `TIMESTAMP` in schema).
    pub(super) ts_col: Option<String>,
    /// Schema index of `ts_col`, resolved once at writer open so the
    /// append hot path does not clone the name and re-search the
    /// schema per batch.
    pub(super) ts_idx: Option<usize>,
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
    pub(super) rows: u64,
    /// Persisted `sorted` flag for `ts_col`, maintained on append.
    pub(super) ts_sorted: bool,
    /// Last timestamp value written (for the next batch boundary check).
    pub(super) last_ts: Option<i64>,
    /// On-disk byte length per column file (schema order) as of the
    /// last successful batch (F-07): the pre-batch lengths a failed
    /// `write_batch` rolls every column back to, so a retry cannot
    /// produce misaligned Franken-rows.
    pub(super) byte_lens: Vec<u64>,
    /// Tier location epoch this writer opened under (see
    /// `crate::tiering`): a switch bumps the epoch, and the append
    /// path drops a stale-epoch writer instead of appending into the
    /// mover's source copy.
    pub(super) tier_epoch: u64,
    /// Shared per-partition writer guard entry (#264): appends lock
    /// `writer_guard.mutex` (innermost, after `writers`) across
    /// open+write, so no generation switch can land mid-append on
    /// any handle.
    pub(super) writer_guard: Arc<crate::partition::WriterGuardEntry>,
    /// `writer_guard.epoch` recorded when this writer started
    /// opening: a flip/removal bumps it, and the append path drops
    /// a cached writer whose recorded epoch no longer matches
    /// instead of writing into the superseded generation.
    pub(super) gen_epoch: u64,
}

impl PartitionWriter {
    pub(super) fn write_batch(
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
    pub(super) fn sync_all(&mut self) -> Result<()> {
        for (blob, path) in self
            .var_blobs
            .iter_mut()
            .zip(self.var_blob_paths.iter())
            .filter_map(|(b, p)| b.as_mut().zip(p.as_ref()))
        {
            blob.flush()?;
            sync_writer_file(blob.get_ref(), path)?;
        }
        for (writer, path) in self.columns.iter_mut().zip(self.paths.iter()) {
            writer.flush()?;
            sync_writer_file(writer.get_ref(), path)?;
        }
        Ok(())
    }

    /// Flush userspace buffers, then clone every column/blob file
    /// descriptor for a parallel sync (#382 round 12): `Table::flush`
    /// fsyncs one writer at a time on the calling thread, so a
    /// snapshot build's phase-1 flush paid one saturated-device
    /// fsync per column file of every open writer serially while
    /// holding the repl write lock — the rehearsal-4 node3 stall
    /// (delete guard held 33,979 ms behind a snapshot build).
    /// Clones share the open file description, so syncing a clone
    /// syncs the same bytes; the caller keeps the writers lock
    /// across the fan-out, preserving the serial version's
    /// append exclusion. Blob clones stay in their own list so the
    /// fan-out closure syncs blobs before offsets (§5.4) within
    /// this writer, exactly like [`Self::sync_all`].
    pub(super) fn sync_file_clones(&mut self) -> Result<WriterSyncGroup> {
        self.flush_buffers()?;
        let mut blobs = Vec::new();
        for (blob, path) in self
            .var_blobs
            .iter()
            .zip(self.var_blob_paths.iter())
            .filter_map(|(b, p)| b.as_ref().zip(p.as_ref()))
        {
            blobs.push((path.clone(), blob.get_ref().try_clone()?));
        }
        let mut cols = Vec::with_capacity(self.paths.len());
        for (writer, path) in self.columns.iter().zip(self.paths.iter()) {
            cols.push((path.clone(), writer.get_ref().try_clone()?));
        }
        crate::note_writer_files_cloned((blobs.len() + cols.len()) as u64);
        Ok(WriterSyncGroup { blobs, cols })
    }

    /// Number of open file descriptors held by this writer (offsets
    /// files plus variable-numeric blob files).
    pub(super) fn file_count(&self) -> usize {
        self.columns.len() + self.var_blobs.iter().filter(|b| b.is_some()).count()
    }
}

/// File-descriptor clones for one writer's parallel sync
/// ([`PartitionWriter::sync_file_clones`]): `blobs` sync before
/// `cols` inside the fan-out closure, preserving the §5.4 order.
pub(crate) struct WriterSyncGroup {
    pub(crate) blobs: Vec<(PathBuf, File)>,
    pub(crate) cols: Vec<(PathBuf, File)>,
}

/// Fsync one writer file (or a clone of it) with the usual
/// accounting: the test slow-fsync hook, the INSERT-path fsync
/// counter and the sync-recording hook, in that order.
pub(crate) fn sync_writer_file(file: &File, path: &Path) -> Result<()> {
    #[cfg(any(test, feature = "fault-inject"))]
    {
        crate::partition::slow_fsync_hook();
        crate::partition::writer_sync_fault_hook()?;
    }
    file.sync_all()?;
    crate::note_insert_fsync();
    record_synced_file(path);
    Ok(())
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
pub(super) static OPEN_WRITER_FILES: AtomicUsize = AtomicUsize::new(0);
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

/// `sync_dir` with the directory named on failure (a bare
/// "No such file or directory" from a vanished generation directory
/// must name the exact path; preserves the io kind).
pub(super) fn sync_dir_named(dir: &Path) -> Result<()> {
    match crate::partition::sync_dir(dir) {
        Err(Error::Io(io)) => Err(crate::error::io_path(io, dir)),
        other => other,
    }
}
