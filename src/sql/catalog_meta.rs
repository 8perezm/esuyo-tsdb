//! Truthful metadata for the client-introspection views.
//!
//! Everything the virtual `information_schema` / `pg_catalog` views report
//! about *user objects* is derived here, from metadata the engine actually
//! owns. Nothing is invented: a table without a declared PRIMARY KEY has no
//! row in `table_constraints`, a table without a SERIAL column has no row in
//! `sequences`, and an unknown statistic is NULL rather than a guessed zero.
//!
//! # Plugging in the keyed-table branch
//!
//! The keyed-table work is owned by another worker and is not merged on this
//! branch. When it lands, it only has to call
//! [`TableHandle::set_constraints`](crate::sql::catalog::TableHandle::set_constraints)
//! with the constraints it parses from `CREATE TABLE ... PRIMARY KEY ...`;
//! every view in [`super::pg_compat`] is generated from
//! [`TableHandle::constraints`](crate::sql::catalog::TableHandle::constraints)
//! and picks the rows up with no further change. See `docs/USER-GUIDE.md`.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Mutex, OnceLock, RwLock};

use crate::types::{ColumnDefault, ColumnType};

/// The four SQL constraint kinds PostgreSQL exposes through
/// `information_schema.table_constraints` / `pg_catalog.pg_constraint`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConstraintKind {
    PrimaryKey,
    Unique,
    ForeignKey,
    Check,
}

impl ConstraintKind {
    /// `information_schema.table_constraints.constraint_type`.
    pub fn info_schema_name(self) -> &'static str {
        match self {
            Self::PrimaryKey => "PRIMARY KEY",
            Self::Unique => "UNIQUE",
            Self::ForeignKey => "FOREIGN KEY",
            Self::Check => "CHECK",
        }
    }

    /// `pg_catalog.pg_constraint.contype`.
    pub fn pg_code(self) -> &'static str {
        match self {
            Self::PrimaryKey => "p",
            Self::Unique => "u",
            Self::ForeignKey => "f",
            Self::Check => "c",
        }
    }
}

/// One declared table constraint (as opposed to the NOT NULL column
/// attribute, which PostgreSQL does not list here).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableConstraint {
    pub table: String,
    pub name: String,
    pub kind: ConstraintKind,
    /// Constrained columns, in ordinal order (1-based positions are
    /// derived from the schema by the view builder).
    pub columns: Vec<String>,
    /// Referenced table for a FOREIGN KEY.
    pub ref_table: Option<String>,
    /// Referenced columns for a FOREIGN KEY, aligned with `columns`.
    pub ref_columns: Vec<String>,
}

impl TableConstraint {
    /// Build a constraint with PostgreSQL's default generated name,
    /// e.g. `<table>_pkey`, `<table>_<col>_key`, `<table>_<col>_fkey`.
    pub fn new(table: impl Into<String>, kind: ConstraintKind, columns: Vec<String>) -> Self {
        let table = table.into();
        let name = match (kind, columns.first()) {
            (ConstraintKind::PrimaryKey, _) => format!("{table}_pkey"),
            (ConstraintKind::Unique, Some(c)) => format!("{table}_{c}_key"),
            (ConstraintKind::ForeignKey, Some(c)) => format!("{table}_{c}_fkey"),
            (ConstraintKind::Check, Some(c)) => format!("{table}_{c}_check"),
            (_, None) => format!("{table}_constraint"),
        };
        Self {
            table,
            name,
            kind,
            columns,
            ref_table: None,
            ref_columns: Vec::new(),
        }
    }

    /// Attach a referenced table/columns to a FOREIGN KEY (builder style).
    pub fn references(mut self, table: impl Into<String>, columns: Vec<String>) -> Self {
        self.ref_table = Some(table.into());
        self.ref_columns = columns;
        self
    }
}

/// A declared constraint cannot be renamed or dropped yet, so a plain
/// lock-protected `Vec` is enough. `Default` (empty) is the truthful state
/// on this branch: `CREATE TABLE` with a table constraint is refused by the
/// planner until the keyed-table work lands.
#[derive(Default)]
pub struct ConstraintStore {
    constraints: RwLock<Vec<TableConstraint>>,
}

impl Clone for ConstraintStore {
    fn clone(&self) -> Self {
        let guard = self.constraints.read().unwrap_or_else(|p| p.into_inner());
        ConstraintStore {
            constraints: RwLock::new(guard.clone()),
        }
    }
}

impl ConstraintStore {
    /// Replace this table's declared constraints. Called by the
    /// keyed-table branch at CREATE time (one small change there).
    pub fn set_for_table(&self, table: &str, constraints: Vec<TableConstraint>) {
        let mut guard = self.constraints.write().unwrap_or_else(|p| p.into_inner());
        guard.retain(|c| c.table != table);
        guard.extend(constraints);
    }

    /// Every declared constraint, ordered by table then name (stable
    /// output for clients that do not add an ORDER BY).
    pub fn all(&self) -> Vec<TableConstraint> {
        let mut out = self
            .constraints
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        out.sort_by(|a, b| a.table.cmp(&b.table).then(a.name.cmp(&b.name)));
        out
    }

    /// Declared constraints of one table. Kept as the narrow hook for
    /// the keyed-table branch; the views currently use `all()`.
    #[allow(dead_code)]
    pub fn for_table(&self, table: &str) -> Vec<TableConstraint> {
        self.all()
            .into_iter()
            .filter(|c| c.table == table)
            .collect()
    }
}

/// Cumulative per-table tuple counters exposed by `pg_stat_user_tables`.
/// All fields are lock-free so the INSERT hot path pays one relaxed atomic
/// add, never a lock or allocation.
#[derive(Default)]
pub struct TableStats {
    inserts: AtomicU64,
    updates: AtomicU64,
    deletes: AtomicU64,
    /// Nanoseconds since Unix epoch of the last VACUUM; 0 = never.
    last_vacuum_ns: AtomicI64,
    /// Number of VACUUMs (standalone or background) published so far.
    vacuum_count: AtomicU64,
    /// Last DELETE/UPDATE txid whose rows were counted, so a replicated
    /// replay of the same commit does not double-count. 0 = local path.
    last_delete_txid: AtomicU64,
    last_update_txid: AtomicU64,
    /// Logical live-row correction after a rolled-back transaction whose
    /// UPDATE/DELETE ran immediately (and therefore cannot be undone in
    /// storage). `pg_stat_user_tables.n_live_tup` applies it so a rollback
    /// does not leave the estimate overstating the pre-block live count.
    live_adjust: AtomicI64,
}

impl TableStats {
    pub fn record_inserts(&self, n: usize) {
        if n != 0 {
            self.inserts.fetch_add(n as u64, Ordering::Relaxed);
        }
    }

    /// Count one published DELETE, unless it is a replay of the txid whose
    /// rows were already counted. Returns true when it was counted.
    pub fn record_deletes(&self, n: usize, txid: u64) -> bool {
        if n == 0 {
            return false;
        }
        if txid != 0 && self.last_delete_txid.swap(txid, Ordering::Relaxed) == txid {
            return false;
        }
        self.deletes.fetch_add(n as u64, Ordering::Relaxed);
        true
    }

    /// Count one published UPDATE, with the same replay guard as DELETE.
    pub fn record_updates(&self, n: usize, txid: u64) -> bool {
        if n == 0 {
            return false;
        }
        if txid != 0 && self.last_update_txid.swap(txid, Ordering::Relaxed) == txid {
            return false;
        }
        self.updates.fetch_add(n as u64, Ordering::Relaxed);
        true
    }

    /// Correct the logical live count by `delta` (negative when a rollback
    /// published rows that the caller wants excluded from `n_live_tup`).
    pub fn add_live_adjust(&self, delta: i64) {
        if delta != 0 {
            self.live_adjust.fetch_add(delta, Ordering::Relaxed);
        }
    }

    pub fn live_adjust(&self) -> i64 {
        self.live_adjust.load(Ordering::Relaxed)
    }

    pub fn note_vacuum(&self, now_ns: i64) {
        self.last_vacuum_ns.store(now_ns, Ordering::Relaxed);
        self.vacuum_count.fetch_add(1, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> (u64, u64, u64, i64, u64) {
        (
            self.inserts.load(Ordering::Relaxed),
            self.updates.load(Ordering::Relaxed),
            self.deletes.load(Ordering::Relaxed),
            self.last_vacuum_ns.load(Ordering::Relaxed),
            self.vacuum_count.load(Ordering::Relaxed),
        )
    }
}

/// A SERIAL column's sequence, derived from the column default the engine
/// already stores. Two names are accepted by `nextval`: `sequence_<id>` and
/// `<table>_<column>_seq` (see `seq_functions::resolve_sequence`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SequenceMeta {
    pub id: u64,
    pub name: String,
    pub table: String,
    pub column: String,
    pub ty: ColumnType,
    /// `None` when `nextval` has never been called (PG reports NULL).
    pub last_value: Option<i64>,
}

/// Walk every user table's schema and collect its SERIAL sequences.
/// `last_value` is the allocator's durable high-water minus one — the
/// greatest value handed out — never a guessed `1`.
pub fn gather_sequences(engine: &crate::Engine) -> Vec<SequenceMeta> {
    let catalog = engine
        .catalog()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut out: Vec<SequenceMeta> = Vec::new();
    for (name, handle) in catalog.iter() {
        if super::pg_compat::is_virtual_name(name) {
            continue;
        }
        for def in handle.schema() {
            if let Some(ColumnDefault::NextVal(id)) = &def.default {
                out.push(SequenceMeta {
                    id: *id,
                    name: format!("{}_{}_seq", name, def.name),
                    table: name.clone(),
                    column: def.name.clone(),
                    ty: def.ty,
                    last_value: engine.sequence_last_value(*id),
                });
            }
        }
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

/// One user table's row-count / partition-column description, exposed as
/// the documented `esuyo_table_info` virtual relation. This is the one
/// extra row PostgreSQL has no equivalent for: the designated timestamp
/// (daily partition key) and the CLUSTER BY column are engine concepts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableInfo {
    pub table: String,
    pub designated_ts: Option<String>,
    pub cluster_by: Option<String>,
    pub row_count: usize,
    pub schema_version: u64,
    pub partition_count: usize,
}

pub fn gather_table_info(engine: &crate::Engine) -> Vec<TableInfo> {
    let catalog = engine
        .catalog()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut out: Vec<TableInfo> = Vec::new();
    for (name, handle) in catalog.iter() {
        if super::pg_compat::is_virtual_name(name) {
            continue;
        }
        out.push(TableInfo {
            table: name.clone(),
            designated_ts: handle
                .schema()
                .iter()
                .find(|c| c.is_timestamp_column())
                .map(|c| c.name.clone()),
            cluster_by: handle.cluster_by().map(str::to_owned),
            row_count: handle.row_count_total(),
            schema_version: handle.schema_version(),
            partition_count: handle.partition_count(),
        });
    }
    out.sort_by(|a, b| a.table.cmp(&b.table));
    out
}

/// Type name PostgreSQL uses for a SERIAL column's backing sequence.
pub fn sequence_pg_type(ty: ColumnType) -> &'static str {
    match ty {
        ColumnType::Short => "smallint",
        ColumnType::Int => "integer",
        _ => "bigint",
    }
}

/// Definitions of real catalog objects, keyed by the oid the catalog
/// views publish. Scalar functions (`pg_get_indexdef`,
/// `pg_get_constraintdef`) have no engine handle, so the view builder
/// publishes the exact SQL text here as it synthesises the rows.
/// Rebuilt on every catalog refresh, hence always consistent with the
/// rows a client just read.
static DEFINITIONS: OnceLock<Mutex<BTreeMap<i64, String>>> = OnceLock::new();

fn definitions() -> &'static Mutex<BTreeMap<i64, String>> {
    DEFINITIONS.get_or_init(|| Mutex::new(BTreeMap::new()))
}

/// Publish a definition for `oid` (called by the catalog view builder).
pub fn set_definition(oid: i64, sql: impl Into<String>) {
    if let Ok(mut map) = definitions().lock() {
        map.insert(oid, sql.into());
    }
}

/// The published definition for `oid`, if the object exists.
pub fn definition(oid: i64) -> Option<String> {
    definitions()
        .lock()
        .ok()
        .and_then(|map| map.get(&oid).cloned())
}

/// Stable, engine-independent oid for a sequence relation (`pg_class`).
/// Derived from the sequence id so replicas with the same schema agree.
pub fn sequence_oid(id: u64) -> i64 {
    300_000 + id as i64
}

/// Helper used by `pg_stat_database`: total tuples inserted across all
/// tables (the engine's metrics counter), independent of any one view.
pub fn totals_by_table(engine: &crate::Engine) -> BTreeMap<String, (u64, u64, u64, i64, u64)> {
    let catalog = engine
        .catalog()
        .read()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    catalog
        .iter()
        .filter(|(n, _)| !super::pg_compat::is_virtual_name(n))
        .map(|(n, h)| (n.clone(), h.table_stats().snapshot()))
        .collect()
}
