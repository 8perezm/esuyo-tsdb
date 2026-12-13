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

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::cluster::{seal_partition_dir, SealOutcome};
use crate::error::{Error, Result};
use crate::partition::{recover_partition_dir, resolve_storage_dir, Partition, RecoveryReport};
use crate::symbol::SymbolDictionary;
use crate::types::{
    read_schema_file, schema_file_is_empty, write_schema_file, ColumnData, ColumnDef, ColumnType,
    Date, SYMBOL_NULL,
};

/// Buffered append handles for one partition being written.
#[derive(Debug)]
struct PartitionWriter {
    columns: Vec<BufWriter<File>>,
    /// Designated timestamp column name (first `TIMESTAMP` in schema).
    ts_col: Option<String>,
    /// Persisted `sorted` flag for `ts_col`, maintained on append.
    ts_sorted: bool,
    /// Last timestamp value written (for the next batch boundary check).
    last_ts: Option<i64>,
}

impl PartitionWriter {
    fn write_batch(&mut self, columns: &[ColumnData]) -> Result<()> {
        for (writer, data) in self.columns.iter_mut().zip(columns.iter()) {
            write_column(writer, data)?;
        }
        Ok(())
    }

    /// Flush userspace buffers to the OS (enough for mmap readers to see rows).
    fn flush_buffers(&mut self) -> Result<()> {
        for writer in &mut self.columns {
            writer.flush()?;
        }
        Ok(())
    }

    /// Flush buffers and fsync every column file.
    fn sync_all(&mut self) -> Result<()> {
        for writer in &mut self.columns {
            writer.flush()?;
            writer.get_mut().sync_all()?;
        }
        Ok(())
    }
}

/// Per-table bound on simultaneously open partition-writer column
/// files. Writers used to be cached forever (one `BufWriter<File>` per
/// column per date ever appended), so a long-lived node ingesting one
/// row per day exhausted the process file-descriptor limit after
/// ~1000/schema-widths days (`EMFILE`). The least-recently-used writers
/// are now flushed and evicted once this bound would be exceeded;
/// eviction is transparent because `open_writer` re-derives the
/// sorted/last-ts state from disk on reopen.
pub(crate) const MAX_OPEN_WRITER_FILES_PER_TABLE: usize = 256;

// Test-only column-write fault injection (see
// `set_column_write_fault`): counts down successful column writes
// on the calling thread and fails the next one, simulating a
// mid-batch `ENOSPC`. `-1` = disabled. Thread-local so parallel
// tests arming the hook cannot fail each other's writes.
#[cfg(any(test, feature = "fault-inject"))]
thread_local! {
    static COLUMN_WRITE_FAIL_AFTER: std::cell::Cell<i64> = const { std::cell::Cell::new(-1) };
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
            return Err(Error::Io(std::io::Error::other(
                "injected column write failure (simulated ENOSPC)",
            )));
        }
        c.set(cur - 1);
        Ok(())
    })
}

/// Serialize one already-materialized column as little-endian fixed-width bytes.
fn write_column(writer: &mut BufWriter<File>, data: &ColumnData) -> Result<()> {
    #[cfg(any(test, feature = "fault-inject"))]
    column_write_fault_check()?;
    let mut buffer = Vec::with_capacity(data.len() * data.column_type().width());
    match data {
        ColumnData::Bool(values) => buffer.extend_from_slice(values),
        ColumnData::Long(values) | ColumnData::Timestamp(values) => {
            for value in values {
                buffer.extend_from_slice(&value.to_le_bytes());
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
        ColumnData::SymbolStr(_) => {
            return Err(Error::InvalidSymbol(
                "unmaterialized symbol-strings column reached the writer".to_string(),
            ));
        }
    }
    writer.write_all(&buffer)?;
    Ok(())
}

/// Read a whole timestamp column file as `i64`s (used once when a
/// writer opens a partition written by older code without `.attrs`).
/// Returns `None` for missing/empty/misaligned files.
fn read_ts_file(path: &std::path::Path) -> Option<Vec<i64>> {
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
/// column files across all cached writers and is kept within
/// [`MAX_OPEN_WRITER_FILES_PER_TABLE`] by eviction on insert (see
/// `Table::evict_writers_locked`).
#[derive(Debug, Default)]
struct WritersState {
    map: HashMap<Date, PartitionWriter>,
    last_used: HashMap<Date, u64>,
    clock: u64,
    open_files: usize,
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
        self.open_files += writer.columns.len();
        self.map.insert(date, writer);
        self.touch(date);
    }

    fn remove(&mut self, date: Date) -> Option<PartitionWriter> {
        let writer = self.map.remove(&date)?;
        self.open_files = self.open_files.saturating_sub(writer.columns.len());
        self.last_used.remove(&date);
        Some(writer)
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

/// A table with a fixed schema, appendable partition by partition.
#[derive(Debug, Clone)]
pub struct Table {
    root: PathBuf,
    name: String,
    schema: Vec<ColumnDef>,
    symbols: Arc<Mutex<SymbolDictionary>>,
    writers: Arc<Mutex<WritersState>>,
    /// `CLUSTER BY` symbol column (Phase 7a), when configured.
    cluster_by: Option<String>,
}

impl Table {
    pub(crate) fn new(
        root: PathBuf,
        name: String,
        schema: Vec<ColumnDef>,
        symbols: Arc<Mutex<SymbolDictionary>>,
    ) -> Self {
        Table {
            root,
            name,
            schema,
            symbols,
            writers: Arc::new(Mutex::new(WritersState::new())),
            cluster_by: None,
        }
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
        self.seal_column_for(&self.partition_path(date))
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

    fn partition_path(&self, date: Date) -> PathBuf {
        self.root.join(date.to_string()).join(&self.name)
    }

    /// Whether the partition for `date` has been sealed (`.closed` marker present).
    pub fn is_closed(&self, date: Date) -> bool {
        self.partition_path(date).join(".closed").exists()
    }

    /// Dates that have a partition directory for this table, sorted ascending.
    pub fn partitions(&self) -> Result<Vec<Date>> {
        let mut dates = Vec::new();
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            if !entry.path().is_dir() {
                continue;
            }
            let dir_name = match entry.file_name().into_string() {
                Ok(name) => name,
                Err(_) => continue,
            };
            if let Ok(date) = Date::parse(&dir_name) {
                if self.partition_path(date).is_dir() {
                    dates.push(date);
                }
            }
        }
        dates.sort();
        Ok(dates)
    }

    /// Row count of one partition (see [`Partition::row_count`]).
    pub fn row_count(&self, date: Date) -> Result<usize> {
        self.partition(date)?.row_count()
    }

    /// Validate a raw batch against the schema without side effects: column
    /// count, per-column type, equal lengths, bool values in {0,1}, raw symbol
    /// indexes known, symbol strings free of newlines.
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
                    if let Some(&bad) = values.iter().find(|&&v| v > 1) {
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
                        if value.contains('\n') || value.contains('\r') {
                            return Err(Error::InvalidSymbol(value.clone()));
                        }
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Replace `SymbolStr` columns with interned `Symbol` index columns.
    /// Other columns pass through unchanged. Assumes [`Table::validate_batch`]
    /// already ran, so interning cannot fail on invalid symbol text.
    fn materialize(&self, columns: Vec<ColumnData>) -> Result<Vec<ColumnData>> {
        let mut out = Vec::with_capacity(columns.len());
        for column in columns {
            match column {
                ColumnData::SymbolStr(values) => {
                    let mut dictionary = crate::lock(&self.symbols);
                    // Per-batch repeat cache (Phase 7b), as in
                    // `data_to_mem_columns`: capped linear cache over
                    // the batch's own strings, dictionary on miss.
                    let mut cache: Vec<(&str, u32)> = Vec::new();
                    let mut indexes = Vec::with_capacity(values.len());
                    for value in &values {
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
                    out.push(ColumnData::Symbol(indexes));
                }
                other => out.push(other),
            }
        }
        Ok(out)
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
            .find(|c| c.ty == ColumnType::Timestamp)
            .map(|c| c.name.clone());
        let Some(ts_name) = ts_col.clone() else {
            return (None, true, None);
        };
        let ts_path = storage.join(&ts_name);
        // `.attrs` lives at the partition root (generation-independent).
        let flags = crate::attributes::read_attrs(root);
        // With `.attrs` present we only need the tail value (O(1));
        // without it we scan the existing column once.
        let existing = if flags.as_ref().is_some_and(|f| f.contains_key(&ts_name)) {
            read_ts_tail(&ts_path)
        } else {
            read_ts_file(&ts_path)
        };
        let sorted = match (&flags, &existing) {
            (Some(f), _) => f.get(&ts_name).copied().unwrap_or(true),
            (None, Some(values)) => {
                let mut s = true;
                for w in values.windows(2) {
                    if w[0] > w[1] {
                        s = false;
                        break;
                    }
                }
                s
            }
            (None, None) => true,
        };
        let last_ts = existing.and_then(|v| v.last().copied());
        (ts_col, sorted, last_ts)
    }

    /// Open (creating if needed) the buffered writers for one partition.
    /// Writes `.schema` on first creation; errors if an existing `.schema`
    /// disagrees with this table's schema.
    fn open_writer(&self, path: &PathBuf) -> Result<PartitionWriter> {
        // Column files live in the live generation directory
        // (`CURRENT` target after a seal; the root itself before).
        let storage = resolve_storage_dir(path);
        fs::create_dir_all(path)?;
        fs::create_dir_all(&storage)?;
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
            write_schema_file(&schema_path, &self.schema)?;
        }
        // Torn-append recovery: a crash mid-batch can leave column files
        // with different lengths. Truncate to the minimum common row
        // count before opening writers (the WAL replay that follows on a
        // replicated node reproduces the rest positionally).
        let _ = recover_partition_dir(path, &self.schema)?;
        let (ts_col, ts_sorted, last_ts) = self.init_sorted_state(path, &storage);
        let mut columns = Vec::with_capacity(self.schema.len());
        for definition in &self.schema {
            let file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(storage.join(&definition.name))?;
            columns.push(BufWriter::with_capacity(64 * 1024, file));
        }
        Ok(PartitionWriter {
            columns,
            ts_col,
            ts_sorted,
            last_ts,
        })
    }

    /// Flush and evict least-recently-used writers until
    /// `incoming_files` more column files fit under
    /// [`MAX_OPEN_WRITER_FILES_PER_TABLE`]. A single partition whose
    /// schema alone exceeds the bound is still allowed (eviction stops
    /// when nothing is left to evict). Eviction flushes the victim's
    /// buffers first; on flush error nothing is evicted and the error
    /// propagates, so buffered rows are never silently dropped. Must
    /// be called with the writers lock held.
    fn evict_writers_locked(
        &self,
        writers: &mut WritersState,
        incoming_files: usize,
    ) -> Result<()> {
        while writers.open_files + incoming_files > MAX_OPEN_WRITER_FILES_PER_TABLE {
            let Some(lru) = writers.lru_date() else {
                break;
            };
            if let Some(writer) = writers.map.get_mut(&lru) {
                writer.flush_buffers()?;
            }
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
        let path = self.partition_path(date);
        if path.join(".closed").exists() {
            return Err(Error::PartitionClosed(date));
        }
        let mut writers = crate::lock(&self.writers);
        if writers.contains(date) {
            writers.touch(date);
            return Ok(());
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
    /// no-op. The next append reopens the writer and re-derives
    /// sorted/last-ts state from the truncated files.
    pub(crate) fn truncate_partition_to(&self, date: Date, keep_rows: u64) -> Result<()> {
        {
            let mut writers = crate::lock(&self.writers);
            if let Some(writer) = writers.map.get_mut(&date) {
                writer.flush_buffers()?;
            }
            if let Some(writer) = writers.remove(date) {
                drop(writer);
            }
        }
        let path = self.partition_path(date);
        if !path.is_dir() {
            return Ok(());
        }
        let storage = resolve_storage_dir(&path);
        for definition in &self.schema {
            let file_path = storage.join(&definition.name);
            let Ok(meta) = fs::metadata(&file_path) else {
                continue;
            };
            let desired = keep_rows.saturating_mul(definition.ty.width() as u64);
            if meta.len() > desired {
                let file = OpenOptions::new().write(true).open(&file_path)?;
                file.set_len(desired)?;
                file.sync_all()?;
            }
        }
        Ok(())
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
        self.validate_batch(&columns)?;
        let path = self.partition_path(date);
        if path.join(".closed").exists() {
            return Err(Error::PartitionClosed(date));
        }
        let materialized = self.materialize(columns)?;
        let rows = materialized.first().map_or(0, ColumnData::len);
        // Phase 7a auto-seal trigger: the first batch landing in a
        // newer partition seals every still-unsealed older partition
        // of a clustered table. Best-effort — a seal failure never
        // blocks ingest (the partition simply stays ts-ordered).
        if rows > 0 && self.cluster_by.is_some() {
            let first_for_date = !crate::lock(&self.writers).contains(date);
            if first_for_date {
                self.maybe_auto_seal_older(date);
            }
        }
        let mut writers = crate::lock(&self.writers);
        if !writers.contains(date) {
            // Bound open files: evict LRU writers (flushed first) so
            // opening this partition cannot exhaust the process FD
            // limit no matter how many distinct dates were appended.
            self.evict_writers_locked(&mut writers, self.schema.len())?;
            let fresh = self.open_writer(&path)?;
            writers.insert(date, fresh);
        }
        let writer = writers
            .get_mut_touch(date)
            .expect("writer just opened or already cached");
        // Maintain the sorted attribute in O(batch): batch internally
        // non-decreasing and its first value >= the stored last value.
        // Once false it stays false (no re-sorting).
        let prev_sorted = writer.ts_sorted;
        if rows > 0 {
            if let Some(ts_name) = writer.ts_col.clone() {
                if let Some(ts_idx) = self.schema.iter().position(|c| c.name == ts_name) {
                    if let Some(ColumnData::Timestamp(values)) = materialized.get(ts_idx) {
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
        writer.write_batch(&materialized)?;
        // Phase 7b: only rewrite `.attrs` when the sorted flag actually
        // changed. When it is unchanged the persisted state is already
        // correct — or absent, in which case reopening recomputes the
        // flag by scanning the column (see `init_sorted_state`).
        if rows > 0 && writer.ts_sorted != prev_sorted {
            if let Some(ts_name) = writer.ts_col.clone() {
                let mut flags = crate::attributes::read_attrs(&path).unwrap_or_default();
                flags.insert(ts_name, writer.ts_sorted);
                let _ = crate::attributes::write_attrs_atomic(&path, &flags);
            }
        }
        Ok(rows)
    }

    /// Seal every unsealed, unclosed partition strictly older than
    /// `before` (best effort; see `append`).
    fn maybe_auto_seal_older(&self, before: Date) {
        let Some(col) = self.cluster_by.clone() else {
            return;
        };
        let Ok(dates) = self.partitions() else {
            return;
        };
        for date in dates {
            if date >= before {
                continue;
            }
            let root = self.partition_path(date);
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
            {
                let mut writers = crate::lock(&self.writers);
                if let Some(mut writer) = writers.remove(date) {
                    let _ = writer.sync_all();
                }
            }
            let _ = seal_partition_dir(&root, &self.schema, &col);
        }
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
        let root = self.partition_path(date);
        let Some(col) = self.seal_column_for(&root) else {
            return Err(Error::Unsupported(format!(
                "table {:?} has no CLUSTER BY column configured",
                self.name
            )));
        };
        // Flush + drop this date's writer so no handle points at the
        // superseded generation while files are rewritten.
        {
            let mut writers = crate::lock(&self.writers);
            if let Some(mut writer) = writers.remove(date) {
                writer.sync_all()?;
            }
        }
        fs::create_dir_all(&root)?;
        let schema_file = root.join(".schema");
        if !schema_file.exists() || schema_file_is_empty(&schema_file) {
            write_schema_file(&schema_file, &self.schema)?;
        }
        let mut outcome = seal_partition_dir(&root, &self.schema, &col)?;
        outcome.date = Some(date);
        Ok(outcome)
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

    /// Flush column buffers to the OS and flush+fsync the symbol
    /// dictionary, so a crash after this point cannot leave column
    /// indexes pointing past the persisted dictionary (replication
    /// apply path relies on this ordering with the WAL).
    /// Flush only `date`'s column buffers (Phase 7b): the append path
    /// flushes just the partition it appended to instead of every open
    /// writer. Each append flushes its own partition, so readers still
    /// observe every appended row. Symbol flushing is dirty-tracked by
    /// [`crate::SymbolDictionary::flush`].
    pub(crate) fn flush_partition_buffers_and_symbols(&self, date: Date) -> Result<()> {
        {
            let mut writers = crate::lock(&self.writers);
            if let Some(writer) = writers.get_mut_touch(date) {
                writer.flush_buffers()?;
            }
        }
        crate::lock(&self.symbols).flush()
    }

    /// Flush buffered appends to disk and fsync every open column file (and the
    /// symbol dictionary).
    pub fn flush(&self) -> Result<()> {
        {
            let mut writers = crate::lock(&self.writers);
            for writer in writers.values_mut() {
                writer.sync_all()?;
            }
        }
        crate::lock(&self.symbols).flush()?;
        Ok(())
    }

    /// Recover the partition for `date` from a torn append (dropping its
    /// writer first), returning what was repaired. After recovery the
    /// partition's columns agree on a common row count; a WAL replay on a
    /// replicated node then reproduces any torn batch positionally.
    pub fn recover_partition(&self, date: Date) -> Result<RecoveryReport> {
        {
            let mut writers = crate::lock(&self.writers);
            if let Some(mut writer) = writers.remove(date) {
                let _ = writer.flush_buffers();
            }
        }
        let path = self.partition_path(date);
        recover_partition_dir(&path, &self.schema)
    }

    /// Seal the partition for `date`: flush+fsync and drop its writers, ensure
    /// the partition directory and `.schema` exist, then write the `.closed`
    /// marker. Later appends to `date` fail with
    /// [`crate::Error::PartitionClosed`], including after reopen.
    pub fn close_partition(&self, date: Date) -> Result<()> {
        let mut writer_state: Option<(String, bool)> = None;
        {
            let mut writers = crate::lock(&self.writers);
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
        let path = self.partition_path(date);
        fs::create_dir_all(&path)?;
        let schema_file = path.join(".schema");
        if !schema_file.exists() || schema_file_is_empty(&schema_file) {
            write_schema_file(&schema_file, &self.schema)?;
        }
        // Phase 7a: closing a clustered table's partition seals it
        // clustered first (the seal writes `.attrs` itself, with the
        // post-rewrite sorted flag, so the persist below is skipped).
        let mut sealed_now = false;
        if let Some(col) = self.seal_column_for(&path) {
            let rows = Partition::new(path.clone(), date, self.name.clone(), self.schema.clone())
                .row_count()
                .unwrap_or(0);
            if rows > 0 {
                seal_partition_dir(&path, &self.schema, &col)?;
                sealed_now = true;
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
        OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(path.join(".closed"))?;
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
        let path = self.partition_path(date);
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
        Ok(Partition::new(path, date, self.name.clone(), schema))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

    static TEST_SEQ: AtomicU64 = AtomicU64::new(0);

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
        let table = Table::new(root.clone(), "t".to_string(), schema, symbols);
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
        let (mut table, root) = test_table();
        let max_partitions = MAX_OPEN_WRITER_FILES_PER_TABLE / table.schema.len();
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
}
