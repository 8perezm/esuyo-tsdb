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
//! and picks the rows up with no further change. See <https://tsdb.esuyo.com/docs/reference/catalog-views/>.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use crate::types::{ColumnDefault, ColumnType};

/// The SQL constraint kinds PostgreSQL exposes through
/// `information_schema.table_constraints` / `pg_catalog.pg_constraint`.
/// PostgreSQL 18 materialises NOT NULL column attributes as named
/// constraints (`contype = 'n'`); information_schema reports them as
/// CHECK constraints with `col IS NOT NULL` clauses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConstraintKind {
    PrimaryKey,
    Unique,
    ForeignKey,
    Check,
    NotNull,
}

impl ConstraintKind {
    /// `information_schema.table_constraints.constraint_type`.
    pub fn info_schema_name(self) -> &'static str {
        match self {
            Self::PrimaryKey => "PRIMARY KEY",
            Self::Unique => "UNIQUE",
            Self::ForeignKey => "FOREIGN KEY",
            Self::Check | Self::NotNull => "CHECK",
        }
    }

    /// `pg_catalog.pg_constraint.contype`.
    pub fn pg_code(self) -> &'static str {
        match self {
            Self::PrimaryKey => "p",
            Self::Unique => "u",
            Self::ForeignKey => "f",
            Self::Check => "c",
            Self::NotNull => "n",
        }
    }
}

/// One declared table constraint.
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
            (ConstraintKind::Unique, Some(_)) => {
                format!("{}_{}_key", table, columns.join("_"))
            }
            (ConstraintKind::ForeignKey, Some(c)) => format!("{table}_{c}_fkey"),
            (ConstraintKind::Check, Some(c)) => format!("{table}_{c}_check"),
            (ConstraintKind::NotNull, Some(c)) => format!("{table}_{c}_not_null"),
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

/// One declared CHECK constraint: its name, the boolean expression
/// text (compiled once per statement at enforcement time), and the
/// columns the expression references (for `key_column_usage` /
/// `check_constraints` and DROP COLUMN dependency checks).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckDef {
    /// Constraint name (PostgreSQL default naming when unnamed).
    pub name: String,
    /// Expression SQL text as written (sqlparser Display form).
    pub expr_sql: String,
    /// Referenced column names, in first-reference order.
    pub columns: Vec<String>,
}

/// One declared table-level UNIQUE constraint: its name and the
/// constrained columns in declaration order. Enforcement rides the
/// secondary unique-index machinery under the same name (the index
/// definition is the durable enforcement record in `.indexes/`);
/// this record carries the constraint identity for the catalog views
/// and for replication/discovery alongside the index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UniqueDef {
    pub name: String,
    pub columns: Vec<String>,
}

/// The enforcement state of one table: NOT NULL column ids, CHECK
/// constraints, volatile DEFAULT expressions, and GENERATED ALWAYS
/// AS (...) STORED expressions. Column-keyed entries use stable
/// column ids so RENAME COLUMN/REORDER cannot stale them. Persisted
/// in `<root>/<table>.constraints` and replicated by WAL kind 37.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EnforcementState {
    /// Column ids carrying NOT NULL (PRIMARY KEY and serial columns
    /// are implicitly NOT NULL and need not be listed, though CREATE
    /// lists PK columns explicitly).
    pub not_null: Vec<u32>,
    /// Declared CHECK constraints, in declaration order.
    pub checks: Vec<CheckDef>,
    /// `(column id, expression SQL)` volatile defaults that cannot
    /// freeze into a typed `ColumnDefault` (`now()`, `random()`,
    /// `gen_random_uuid()`, ...), evaluated per inserted row.
    pub expr_defaults: Vec<(u32, String)>,
    /// `(column id, expression SQL)` GENERATED ALWAYS AS (...) STORED
    /// expressions, computed on INSERT (builder) and UPDATE.
    pub generated: Vec<(u32, String)>,
    /// Explicit PRIMARY KEY constraint name (`CONSTRAINT <name>
    /// PRIMARY KEY ...`), when declared; `None` keeps PostgreSQL's
    /// default `<table>_pkey`.
    pub pk_name: Option<String>,
    /// Declared UNIQUE constraints (table-level and column-level),
    /// in declaration order.
    pub uniques: Vec<UniqueDef>,
}

impl EnforcementState {
    /// Whether the table carries no enforced constraints or
    /// expression defaults at all (the fast path pays only this check).
    pub fn is_empty(&self) -> bool {
        self.not_null.is_empty()
            && self.checks.is_empty()
            && self.expr_defaults.is_empty()
            && self.generated.is_empty()
            && self.pk_name.is_none()
            && self.uniques.is_empty()
    }

    /// Generated-expression column ids of this table.
    pub fn generated_col_ids(&self) -> Vec<u32> {
        self.generated.iter().map(|(id, _)| *id).collect()
    }

    /// Serialize to the line format shared by the
    /// `<table>.constraints` sidecar file and WAL kind 37 payloads.
    /// String fields are percent-encoded; one entry per line.
    pub fn to_text(&self) -> String {
        let mut out = String::from("ESUYO_CONSTRAINTS_V1\n");
        for id in &self.not_null {
            out.push_str(&format!("nn {id}\n"));
        }
        for c in &self.checks {
            let cols: Vec<String> = c.columns.iter().map(|x| pct_encode(x)).collect();
            out.push_str(&format!(
                "check {} {} {}\n",
                pct_encode(&c.name),
                pct_encode(&c.expr_sql),
                cols.join(",")
            ));
        }
        for (id, expr) in &self.expr_defaults {
            out.push_str(&format!("def {id} {}\n", pct_encode(expr)));
        }
        for (id, expr) in &self.generated {
            out.push_str(&format!("gen {id} {}\n", pct_encode(expr)));
        }
        if let Some(name) = &self.pk_name {
            out.push_str(&format!("pkn {}\n", pct_encode(name)));
        }
        for u in &self.uniques {
            let cols: Vec<String> = u.columns.iter().map(|x| pct_encode(x)).collect();
            out.push_str(&format!("uq {} {}\n", pct_encode(&u.name), cols.join(",")));
        }
        out
    }

    /// Parse the format written by [`Self::to_text`]. Malformed
    /// lines are skipped (discovery must not brick on a damaged
    /// sidecar, mirroring `.primarykey` handling).
    pub fn from_text(text: &str) -> EnforcementState {
        let mut state = EnforcementState::default();
        for line in text.lines() {
            let mut parts = line.splitn(4, ' ');
            match parts.next() {
                Some("nn") => {
                    if let Some(Ok(id)) = parts.next().map(str::parse::<u32>) {
                        if !state.not_null.contains(&id) {
                            state.not_null.push(id);
                        }
                    }
                }
                Some("check") => {
                    let name = parts.next().map(pct_decode).unwrap_or_default();
                    let expr_sql = parts.next().map(pct_decode).unwrap_or_default();
                    let cols = parts
                        .next()
                        .unwrap_or("")
                        .split(',')
                        .filter(|s| !s.is_empty())
                        .map(pct_decode)
                        .collect();
                    if !name.is_empty() && !expr_sql.is_empty() {
                        state.checks.push(CheckDef {
                            name,
                            expr_sql,
                            columns: cols,
                        });
                    }
                }
                Some("def") => {
                    let id = parts.next().and_then(|s| s.parse::<u32>().ok());
                    let expr = parts.next().map(pct_decode).unwrap_or_default();
                    if let (Some(id), false) = (id, expr.is_empty()) {
                        state.expr_defaults.retain(|(i, _)| *i != id);
                        state.expr_defaults.push((id, expr));
                    }
                }
                Some("gen") => {
                    let id = parts.next().and_then(|s| s.parse::<u32>().ok());
                    let expr = parts.next().map(pct_decode).unwrap_or_default();
                    if let (Some(id), false) = (id, expr.is_empty()) {
                        state.generated.retain(|(i, _)| *i != id);
                        state.generated.push((id, expr));
                    }
                }
                Some("pkn") => {
                    let name = parts.next().map(pct_decode).unwrap_or_default();
                    if !name.is_empty() {
                        state.pk_name = Some(name);
                    }
                }
                Some("uq") => {
                    let name = parts.next().map(pct_decode).unwrap_or_default();
                    let cols = parts
                        .next()
                        .unwrap_or("")
                        .split(',')
                        .filter(|s| !s.is_empty())
                        .map(pct_decode)
                        .collect::<Vec<String>>();
                    if !name.is_empty() && !cols.is_empty() {
                        state.uniques.retain(|u| u.name != name);
                        state.uniques.push(UniqueDef {
                            name,
                            columns: cols,
                        });
                    }
                }
                _ => {}
            }
        }
        state
    }
}

/// Percent-encode every byte outside `[A-Za-z0-9_.%-]` (the `%`
/// itself is escaped so decoding is unambiguous).
fn pct_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'_' | b'.' | b'-' => out.push(b as char),
            other => out.push_str(&format!("%{other:02X}")),
        }
    }
    out
}

fn pct_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).unwrap_or("");
            if let Ok(v) = u8::from_str_radix(hex, 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// A declared constraint cannot be renamed or dropped yet, so a plain
/// lock-protected `Vec` is enough. `Default` (empty) is the truthful state
/// on this branch: `CREATE TABLE` with a table constraint is refused by the
/// planner until the keyed-table work lands.
#[derive(Default)]
pub struct ConstraintStore {
    constraints: RwLock<Vec<TableConstraint>>,
    enforcement: RwLock<EnforcementState>,
}

impl Clone for ConstraintStore {
    fn clone(&self) -> Self {
        let guard = self.constraints.read().unwrap_or_else(|p| p.into_inner());
        let enforcement = self
            .enforcement
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        ConstraintStore {
            constraints: RwLock::new(guard.clone()),
            enforcement: RwLock::new(enforcement),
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

    /// Current enforcement state (NOT NULL / CHECK / expression
    /// defaults / generated columns). One short read-lock per
    /// statement on the append seams; constraint-free tables hold
    /// the empty state and pay only this check.
    pub fn enforcement(&self) -> EnforcementState {
        self.enforcement
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// Replace the enforcement state (CREATE/ALTER publish, WAL
    /// apply, discovery load).
    pub fn set_enforcement(&self, state: EnforcementState) {
        *self.enforcement.write().unwrap_or_else(|p| p.into_inner()) = state;
    }

    /// Whether any constraint enforcement is active on this table.
    pub fn has_enforcement(&self) -> bool {
        !self
            .enforcement
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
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
    // Collect the handles under the catalog lock, then count WITHOUT
    // holding it: `row_count_total` / `partition_count` take the
    // per-table publish gate (read), while an ALTER publish holds that
    // gate (write) across `swap_table_handle`, which takes the catalog
    // write lock last. Holding the catalog read across the counts
    // inverted that order (catalog -> publish vs publish -> catalog)
    // and deadlocked a pause-published ALTER against any client
    // `esuyo_table_info` / `pg_*` catalog read. Same clone-then-drop
    // pattern as `gather_users` and `explicit_tx_begin`.
    let handles: Vec<(String, Arc<crate::sql::catalog::TableHandle>)> = {
        let catalog = engine
            .catalog()
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        catalog
            .iter()
            .filter(|(name, _)| !super::pg_compat::is_virtual_name(name))
            .map(|(name, handle)| (name.clone(), Arc::clone(handle)))
            .collect()
    };
    let mut out: Vec<TableInfo> = Vec::new();
    for (name, handle) in handles {
        // A swap racing the counts retires the cloned handle, whose
        // publish-gate reads then fail (count 0). Re-resolve the live
        // handle by name and recount on it; a table dropped in the
        // race is simply absent from the result.
        let mut handle = handle;
        let mut info: Option<TableInfo> = None;
        for _ in 0..3 {
            if handle.is_retired() {
                match engine.lookup_table(&name) {
                    Ok(fresh) => handle = fresh,
                    Err(_) => {
                        info = None;
                        break;
                    }
                }
            }
            info = Some(TableInfo {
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
            if !handle.is_retired() {
                break;
            }
        }
        if let Some(info) = info {
            out.push(info);
        }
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
