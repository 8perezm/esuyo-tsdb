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

use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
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

/// Serialize one already-materialized column as little-endian fixed-width bytes.
fn write_column(writer: &mut BufWriter<File>, data: &ColumnData) -> Result<()> {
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

/// A table with a fixed schema, appendable partition by partition.
#[derive(Debug, Clone)]
pub struct Table {
    root: PathBuf,
    name: String,
    schema: Vec<ColumnDef>,
    symbols: Arc<Mutex<SymbolDictionary>>,
    writers: Arc<Mutex<HashMap<Date, PartitionWriter>>>,
    /// `CLUSTER BY` symbol column (Phase 7a), when configured.
    cluster_by: Option<String>,
    /// Shared with the owning [`crate::Database`]: true when the
    /// database was opened read-only (another process holds the
    /// writer lock). Every write path refuses before touching disk.
    read_only: Arc<AtomicBool>,
}

impl Table {
    pub(crate) fn new(
        root: PathBuf,
        name: String,
        schema: Vec<ColumnDef>,
        symbols: Arc<Mutex<SymbolDictionary>>,
        read_only: Arc<AtomicBool>,
    ) -> Self {
        Table {
            root,
            name,
            schema,
            symbols,
            writers: Arc::new(Mutex::new(HashMap::new())),
            cluster_by: None,
            read_only,
        }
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
        // Trust `.attrs` only when it actually records this column.
        // A file that exists but lacks the ts key must NOT default to
        // `sorted = true` (the data may be unsorted — that default
        // would later be persisted by `close_partition` and prune
        // rows on reopen); fall through to the full-column scan in
        // `existing` (already computed above for the missing-key
        // case) instead.
        let sorted = match (&flags, &existing) {
            (Some(f), _) if f.contains_key(&ts_name) => f.get(&ts_name).copied().unwrap_or(true),
            (_, Some(values)) => {
                let mut s = true;
                for w in values.windows(2) {
                    if w[0] > w[1] {
                        s = false;
                        break;
                    }
                }
                s
            }
            _ => true,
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
        // replicated node reproduces the rest positionally). A read-only
        // database never truncates (its appends are refused earlier;
        // this is defence in depth).
        if !self.is_read_only() {
            let _ = recover_partition_dir(path, &self.schema)?;
        }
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
        self.ensure_writable()?;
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
            let first_for_date = !crate::lock(&self.writers).contains_key(&date);
            if first_for_date {
                self.maybe_auto_seal_older(date);
            }
        }
        // Durability ordering: the symbol dictionary must be durable
        // BEFORE any column bytes referencing newly interned indexes
        // are written. `materialize` above may have interned new
        // symbols (buffered only); flushing now fsyncs the dictionary
        // iff it is dirty — one fsync per batch that introduces new
        // symbols, none when all symbols already existed (the engine
        // append path already paid exactly this fsync after writing
        // the columns; moving it before the write keeps the count
        // identical, it does not add one per row).
        crate::lock(&self.symbols).flush()?;
        let mut writers = crate::lock(&self.writers);
        let writer = match writers.entry(date) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(self.open_writer(&path)?),
        };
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
                if let Some(mut writer) = writers.remove(&date) {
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
        self.ensure_writable()?;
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
            if let Some(mut writer) = writers.remove(&date) {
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
        if let Some(writer) = writers.get_mut(&date) {
            writer.flush_buffers()?;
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
        let mut writers = crate::lock(&self.writers);
        for writer in writers.values_mut() {
            writer.sync_all()?;
        }
        Ok(())
    }

    /// Recover the partition for `date` from a torn append (dropping its
    /// writer first), returning what was repaired. After recovery the
    /// partition's columns agree on a common row count; a WAL replay on a
    /// replicated node then reproduces any torn batch positionally.
    pub fn recover_partition(&self, date: Date) -> Result<RecoveryReport> {
        // Recovery truncates files; a read-only handle must never run it.
        self.ensure_writable()?;
        {
            let mut writers = crate::lock(&self.writers);
            if let Some(mut writer) = writers.remove(&date) {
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
        self.ensure_writable()?;
        let mut writer_state: Option<(String, bool)> = None;
        {
            let mut writers = crate::lock(&self.writers);
            if let Some(writer) = writers.remove(&date) {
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
            if let Some(writer) = writers.get_mut(&date) {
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
}
