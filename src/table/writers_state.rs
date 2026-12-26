use super::*;

/// Serialize one already-materialized column as little-endian fixed-width bytes.
pub(super) fn write_column(writer: &mut BufWriter<File>, data: &ColumnData) -> Result<()> {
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
pub(super) fn read_ts_file(path: &std::path::Path) -> Option<Vec<i64>> {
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
pub(super) fn read_ts_tail(path: &std::path::Path) -> Option<Vec<i64>> {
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
    pub(super) map: HashMap<Date, PartitionWriter>,
    last_used: HashMap<Date, u64>,
    clock: u64,
    open_files: usize,
    pub(super) dirty_evicted: HashSet<Date>,
    /// The compression count at which each partition was last seen
    /// to be uncompressed (see `refuse_if_compressed_since_checked`).
    pub(super) uncompressed_at: HashMap<Date, u64>,
}

impl WritersState {
    pub(super) fn new() -> Self {
        Self::default()
    }

    pub(super) fn contains(&self, date: Date) -> bool {
        self.map.contains_key(&date)
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.map.len()
    }

    pub(super) fn touch(&mut self, date: Date) {
        self.clock = self.clock.wrapping_add(1);
        self.last_used.insert(date, self.clock);
    }

    pub(super) fn get_mut_touch(&mut self, date: Date) -> Option<&mut PartitionWriter> {
        if self.map.contains_key(&date) {
            self.touch(date);
        }
        self.map.get_mut(&date)
    }

    pub(super) fn insert(&mut self, date: Date, writer: PartitionWriter) {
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
    pub(super) fn take_dirty(&mut self, date: Date) -> bool {
        self.dirty_evicted.remove(&date)
    }

    pub(super) fn values_mut(&mut self) -> impl Iterator<Item = &mut PartitionWriter> {
        self.map.values_mut()
    }

    /// Least-recently-used cached partition date, if any.
    pub(super) fn lru_date(&self) -> Option<Date> {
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
