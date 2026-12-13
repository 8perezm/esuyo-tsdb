//! The database root: owns the shared symbol dictionary and discovers tables
//! from their on-disk `.schema` files.
//!
//! On-disk layout:
//!
//! ```text
//! <root>/sym                          shared symbol dictionary (one symbol per line)
//! <root>/<YYYY.MM.DD>/<table>/.schema schema: one `name:type` per line
//! <root>/<YYYY.MM.DD>/<table>/<col>   flat fixed-width little-endian column file
//! <root>/<YYYY.MM.DD>/<table>/.closed present iff the partition is sealed
//! ```
//!
//! A table becomes discoverable by [`Database::table`] once any partition for it
//! has been created (first append, or [`crate::Table::close_partition`]).

use std::collections::BTreeSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use crate::error::{Error, Result};
use crate::partition::{recover_partition_dir, RecoveryReport};
use crate::symbol::SymbolDictionary;
use crate::table::Table;
use crate::types::{
    read_schema_file, schema_file_is_empty, validate_name, validate_schema, ColumnDef,
};

/// A database rooted at a directory. Cheap to think of as a handle: tables
/// created from it share its symbol dictionary.
#[derive(Debug)]
pub struct Database {
    root: PathBuf,
    symbols: Arc<Mutex<SymbolDictionary>>,
}

impl Database {
    /// Open (creating if necessary) the database at `root`, loading the shared
    /// symbol dictionary from `<root>/sym`.
    ///
    /// Opening runs torn-append recovery over every partition (see
    /// [`Database::recover_all`]) in **all** modes — standalone disk
    /// engines included, not only replicated ones: a crash mid-append
    /// can leave column files disagreeing on the row count, and every
    /// later read would fail with `CorruptColumnFile` until a writer
    /// happened to reopen the partition. Recovery truncates each
    /// column file to the common whole-element row count and repairs
    /// stale `.attrs` flags; on a healthy store (columns agreeing,
    /// flags accurate) it writes nothing and truncates nothing. A
    /// replicated engine's WAL replay runs afterwards (see
    /// `Engine::init_replication`) and reproduces any torn batch
    /// positionally.
    pub fn open(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(&root)?;
        let dictionary = SymbolDictionary::open(&root)?;
        let db = Database {
            root,
            symbols: Arc::new(Mutex::new(dictionary)),
        };
        db.recover_all()?;
        Ok(db)
    }

    /// Root directory of the database.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Intern a symbol in the shared dictionary, returning its index
    /// (existing symbols return their original index).
    pub fn intern_symbol(&self, symbol: &str) -> Result<u32> {
        crate::lock(&self.symbols).intern(symbol)
    }

    /// Resolve a symbol string to its index, if interned.
    pub fn resolve_symbol(&self, symbol: &str) -> Option<u32> {
        crate::lock(&self.symbols).resolve(symbol)
    }

    /// Resolve a dictionary index to its symbol string (`None` for the null
    /// sentinel and for unknown indexes).
    pub fn symbol(&self, index: u32) -> Option<String> {
        crate::lock(&self.symbols).get(index).map(|s| s.to_string())
    }

    /// All symbols in the shared dictionary, in index order.
    pub fn symbols(&self) -> Vec<String> {
        crate::lock(&self.symbols).symbols().to_vec()
    }

    /// Number of symbols in the shared dictionary.
    pub fn symbol_count(&self) -> usize {
        crate::lock(&self.symbols).len()
    }

    /// O(1) snapshot ingredients for one query: the shared append-only
    /// arena plus the current length watermark. Taking a snapshot never
    /// copies the dictionary.
    pub(crate) fn symbol_snapshot_parts(
        &self,
    ) -> (std::sync::Arc<crate::symbol::SharedSymbols>, usize) {
        let dict = crate::lock(&self.symbols);
        (dict.shared(), dict.len())
    }

    /// Flush and fsync the symbol dictionary. (Table column files are flushed
    /// via [`Table::flush`]; a database does not own its tables.)
    pub fn flush(&self) -> Result<()> {
        crate::lock(&self.symbols).flush()
    }

    /// Alias for [`Database::flush`].
    pub fn flush_symbols(&self) -> Result<()> {
        self.flush()
    }

    /// Create a handle for a new table with `schema`.
    ///
    /// Nothing is written to disk yet: the schema is persisted as `.schema`
    /// when the first partition is created (first append or close). If a table
    /// with this name already exists on disk with a different schema, appends
    /// and partition opens through this handle fail with
    /// [`Error::SchemaMismatch`].
    pub fn create_table(&self, name: &str, schema: Vec<ColumnDef>) -> Result<Table> {
        validate_name(name)?;
        validate_schema(&schema)?;
        Ok(Table::new(
            self.root.clone(),
            name.to_string(),
            schema,
            Arc::clone(&self.symbols),
        ))
    }

    /// Path of the table-level cluster-config file
    /// (`<root>/<table>.cluster`, contents: the `CLUSTER BY` column
    /// name). Written at creation so [`Database::table`] can restore
    /// the option after reopen.
    fn cluster_config_path(&self, name: &str) -> PathBuf {
        self.root.join(format!("{name}.cluster"))
    }

    /// Create a handle for a new table with `schema` and an optional
    /// `CLUSTER BY` symbol column (Phase 7a). The cluster column is
    /// persisted to `<root>/<table>.cluster` immediately and restored
    /// by [`Database::table`]; `None` clears any previous config.
    pub fn create_table_with_options(
        &self,
        name: &str,
        schema: Vec<ColumnDef>,
        cluster_by: Option<String>,
    ) -> Result<Table> {
        validate_name(name)?;
        validate_schema(&schema)?;
        let mut table = Table::new(
            self.root.clone(),
            name.to_string(),
            schema,
            Arc::clone(&self.symbols),
        );
        table.set_cluster_by(cluster_by.clone())?;
        // Persist (or clear) the config. A plain file at the root:
        // discovery iterates subdirectories only, and snapshot
        // install swaps the whole root, so the file travels along.
        let path = self.cluster_config_path(name);
        match &cluster_by {
            Some(col) => {
                fs::create_dir_all(&self.root)?;
                fs::write(&path, format!("{col}\n"))?;
            }
            None => {
                let _ = fs::remove_file(&path);
            }
        }
        Ok(table)
    }

    /// Sorted names of subdirectories directly under the root (date dirs and any
    /// stray entries); used for table discovery.
    fn root_subdirs(&self) -> Result<Vec<PathBuf>> {
        let mut dirs = Vec::new();
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            if entry.path().is_dir() {
                dirs.push(entry.path());
            }
        }
        dirs.sort();
        Ok(dirs)
    }

    /// Open an existing table by name, recovering its schema from the first
    /// partition `.schema` file found on disk.
    pub fn table(&self, name: &str) -> Result<Table> {
        validate_name(name)?;
        for date_dir in self.root_subdirs()? {
            let schema_path = date_dir.join(name).join(".schema");
            // A torn (empty) `.schema` from a kill during partition
            // creation carries no schema; skip it and let a complete
            // partition (or WAL replay of `CreateTable`) supply one.
            if schema_path.exists() && !schema_file_is_empty(&schema_path) {
                let schema = read_schema_file(&schema_path)?;
                let mut table = Table::new(
                    self.root.clone(),
                    name.to_string(),
                    schema,
                    Arc::clone(&self.symbols),
                );
                // Restore a persisted CLUSTER BY config, if present.
                if let Ok(col) = fs::read_to_string(self.cluster_config_path(name)) {
                    let col = col.trim().to_string();
                    if !col.is_empty() {
                        let _ = table.set_cluster_by(Some(col));
                    }
                }
                return Ok(table);
            }
        }
        Err(Error::TableNotFound(name.to_string()))
    }

    /// Names of all discoverable tables (those with at least one partition
    /// `.schema` file), sorted.
    pub fn tables(&self) -> Result<Vec<String>> {
        let mut names = BTreeSet::new();
        for date_dir in self.root_subdirs()? {
            for entry in fs::read_dir(&date_dir)? {
                let entry = entry?;
                let schema_path = entry.path().join(".schema");
                if entry.path().is_dir()
                    && schema_path.exists()
                    && !schema_file_is_empty(&schema_path)
                {
                    if let Ok(name) = entry.file_name().into_string() {
                        names.insert(name);
                    }
                }
            }
        }
        Ok(names.into_iter().collect())
    }

    /// Whether a table with this name is discoverable on disk.
    pub fn table_exists(&self, name: &str) -> bool {
        self.table(name).is_ok()
    }

    /// Recover one partition (`table` at `date`) from a torn append.
    /// No-op report when the partition does not exist.
    pub fn recover_partition(
        &self,
        table: &str,
        date: crate::types::Date,
    ) -> Result<RecoveryReport> {
        let path = self.root.join(date.to_string()).join(table);
        if !path.is_dir() {
            return Ok(RecoveryReport {
                path,
                row_count: 0,
                rows_dropped: 0,
                partial_bytes_dropped: 0,
                discarded_attrs: false,
                discarded_gidx: Vec::new(),
            });
        }
        let schema_path = path.join(".schema");
        // A torn (empty) `.schema` marks a partition whose creation was
        // interrupted before any column data; there is nothing to
        // recover from it (same as a missing partition).
        let schema = if schema_path.exists() && !schema_file_is_empty(&schema_path) {
            read_schema_file(&schema_path)?
        } else {
            return Ok(RecoveryReport {
                path,
                row_count: 0,
                rows_dropped: 0,
                partial_bytes_dropped: 0,
                discarded_attrs: false,
                discarded_gidx: Vec::new(),
            });
        };
        recover_partition_dir(&path, &schema)
    }

    /// Recover every partition under the root from torn appends,
    /// returning one report per partition directory found.
    pub fn recover_all(&self) -> Result<Vec<RecoveryReport>> {
        let mut reports = Vec::new();
        for date_dir in self.root_subdirs()? {
            let date_name = match date_dir.file_name().and_then(|n| n.to_str()) {
                Some(n) => n.to_string(),
                None => continue,
            };
            let Ok(date) = crate::types::Date::parse(&date_name) else {
                continue;
            };
            for entry in fs::read_dir(&date_dir)? {
                let entry = entry?;
                if !entry.path().is_dir() || !entry.path().join(".schema").exists() {
                    continue;
                }
                if let Ok(table_name) = entry.file_name().into_string() {
                    reports.push(self.recover_partition(&table_name, date)?);
                }
            }
        }
        Ok(reports)
    }

    /// Close the symbol dictionary writer (releasing the `sym` handle),
    /// in preparation for renaming the root (snapshot install).
    pub(crate) fn close_symbol_writer(&self) -> Result<()> {
        crate::lock(&self.symbols).close_writer()
    }

    /// Reload the symbol dictionary from disk after the root's contents
    /// were swapped (snapshot install), reopening its writer.
    pub(crate) fn reload_symbols(&self) -> Result<()> {
        crate::lock(&self.symbols).reload_from_disk()
    }
}
