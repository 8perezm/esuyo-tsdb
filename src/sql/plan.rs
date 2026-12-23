//! Logical planning: `sqlparser` AST -> [`LogicalPlan`].
//!
//! The planner resolves identifiers against the catalog schema (unquoted
//! names fold to lowercase, quoted names are preserved), checks types,
//! registers aggregates (deduplicated by function/argument/distinctness),
//! resolves `GROUP BY` / `HAVING` / `ORDER BY` output aliases and ordinals
//! by cloning the referenced projection expression, validates grouped
//! queries, and computes the referenced-column set used for column
//! pruning. Anything outside the Phase 2a surface is
//! [`Error::Unsupported`]; type problems are [`Error::TypeError`]; the
//! planner never panics on bad SQL.

use std::collections::{BTreeSet, HashMap};

use sqlparser::ast as sast;
use sqlparser::ast::Expr as AstExpr;

use crate::decimal::Decimal;
use crate::error::{Error, Result};
use crate::repl::record::AlterOp;
use crate::types::{
    encode_numeric_typmod, normalize_column_ids, numeric_precision, numeric_scale, validate_name,
    validate_numeric_typmod, validate_schema, ColumnData, ColumnDef, ColumnDefault, ColumnType,
    Date, NUMERIC_UNCONSTRAINED,
};

use super::catalog_meta::{CheckDef, EnforcementState};
use super::expr::{AggFunc, BinaryOp, Expr, UnaryOp};
use super::ext_agg::ExtAggFunc;
use super::ts_syntax::{AlterSpec, AlterSpecAction, FillSpec, SharedTsCursor, TsCursor};
use super::value::{
    format_timestamp_ns_precision, parse_date_ns, parse_time_ns, parse_timestamp_ns,
    parse_timestamptz_ns, SqlType, Value,
};

// ---------------------------------------------------------------------------
// Plan structures
// ---------------------------------------------------------------------------

/// A planned statement.
#[derive(Debug, Clone)]
#[allow(private_interfaces)]
pub enum LogicalPlan {
    /// `CREATE TABLE`.
    Create {
        /// Table name (normalized).
        name: String,
        /// Storage schema.
        schema: Vec<ColumnDef>,
        /// `IF NOT EXISTS` was given.
        if_not_exists: bool,
        /// `OR REPLACE` was given.
        or_replace: bool,
        /// `CLUSTER BY (<col>)` symbol column (Phase 7a).
        cluster_by: Option<String>,
        /// PRIMARY KEY column names in key order (empty = unkeyed).
        /// Keyed tables: see `super::keyed` / USER-GUIDE "Keyed tables".
        primary_key: Vec<String>,
        /// NOT NULL / CHECK / volatile-DEFAULT / GENERATED state
        /// declared by the CREATE (see `catalog_meta`).
        enforcement: EnforcementState,
    },
    /// `CREATE TABLE <name> [(<col>[,...])] AS <query>`
    /// (PG `CREATE TABLE AS`): the storage schema is derived at
    /// execution from the query's output names/types; optional
    /// explicit column names rename the outputs positionally.
    CreateTableAs {
        /// Table name (normalized).
        name: String,
        /// `IF NOT EXISTS` was given.
        if_not_exists: bool,
        /// `OR REPLACE` was given.
        or_replace: bool,
        /// `CLUSTER BY (<col>)` symbol column (Phase 7a).
        cluster_by: Option<String>,
        /// Explicit output column names, or `None` to derive them.
        explicit_columns: Option<Vec<String>>,
        /// The source query.
        query: Box<QueryPlan>,
    },
    /// `TRUNCATE [TABLE] <name>[,...] [RESTART IDENTITY]`.
    Truncate {
        /// Table names (normalized).
        tables: Vec<String>,
        /// `RESTART IDENTITY` was given (reset owned serial sequences).
        restart_identity: bool,
        /// `IF EXISTS` was given.
        if_exists: bool,
    },
    /// `CREATE [OR REPLACE] VIEW <name> AS <query>`: the defining
    /// query is stored as SQL text and expanded at plan time.
    CreateView {
        /// View name (normalized).
        name: String,
        /// Defining query SQL text (the decorrelated form; the
        /// explicit column list below is encoded into the stored
        /// text as a leading `--esuyo-view-cols:...` comment line by
        /// execution, so it survives the stored-SQL and
        /// replication-record shapes unchanged).
        query_sql: String,
        /// Explicit `CREATE VIEW name (c1, c2,...)` column names
        /// (normalized), empty when no list was given.
        columns: Vec<String>,
        /// `OR REPLACE` was given.
        or_replace: bool,
    },
    /// `DROP VIEW [IF EXISTS] <name>[,...]`.
    DropView {
        /// View names (normalized).
        names: Vec<String>,
        /// `IF EXISTS` was given.
        if_exists: bool,
    },
    /// `CREATE MATERIALIZED VIEW [IF NOT EXISTS] <name>
    /// [WITH (AUTO_REFRESH = …)] AS <query> [WITH [NO] DATA]`:
    /// data materializes into an ordinary storage table now (or
    /// stays unpopulated); see `super::matview`.
    CreateMatView {
        /// View name (normalized).
        name: String,
        /// Defining query, original SQL text.
        query_sql: String,
        /// `IF NOT EXISTS` was given.
        if_not_exists: bool,
        /// `WITH NO DATA` was given (create unpopulated).
        with_data: bool,
        /// `AUTO_REFRESH` interval in seconds, when given.
        auto_refresh_secs: Option<u64>,
    },
    /// `REFRESH MATERIALIZED VIEW [CONCURRENTLY] <name>
    /// [WITH [NO] DATA]`.
    RefreshMatView {
        /// View name (normalized).
        name: String,
        /// `WITH NO DATA`: unpopulate instead of recomputing.
        with_no_data: bool,
    },
    /// `DROP MATERIALIZED VIEW [IF EXISTS] <name>[, ...] [CASCADE]`.
    DropMatView {
        /// View names (normalized).
        names: Vec<String>,
        /// `IF EXISTS` was given.
        if_exists: bool,
        /// `CASCADE` was given (accepted; nothing depends on a
        /// materialized view beyond other matviews, which are
        /// handled by the same statement on request).
        cascade: bool,
    },
    /// `ALTER MATERIALIZED VIEW <old> RENAME TO <new>`.
    RenameMatView {
        /// Current name (normalized).
        old: String,
        /// New name (normalized).
        new: String,
    },
    /// `CREATE [OR REPLACE] FUNCTION name(args) RETURNS type
    /// [LANGUAGE sql] AS $$ body $$` (see `super::udf`).
    CreateFunction {
        /// The validated function definition.
        func: super::udf::UserFunction,
        /// `OR REPLACE` was given.
        or_replace: bool,
    },
    /// `DROP FUNCTION [IF EXISTS] name[(types)][,...]`. A target
    /// with `arg_types: None` named no signature (PostgreSQL
    /// resolves it only when the overload is unique; enforced at
    /// execution).
    DropFunction {
        /// `(function name, argument types if specified)`.
        targets: Vec<(String, Option<Vec<SqlType>>)>,
        /// `IF EXISTS` was given.
        if_exists: bool,
        /// `CASCADE` was given (dependents are still refused —
        /// see `super::udf` dependency handling at DROP).
        cascade: bool,
    },
    /// `CREATE [UNIQUE] INDEX [IF NOT EXISTS] name ON table (cols)`
    /// (see `super::indexes`).
    CreateIndex {
        /// The validated index definition.
        def: super::indexes::IndexDef,
        /// `IF NOT EXISTS` was given.
        if_not_exists: bool,
    },
    /// `DROP INDEX [IF EXISTS] <name>[,...]`.
    DropIndex {
        /// Index names (normalized).
        names: Vec<String>,
        /// `IF EXISTS` was given.
        if_exists: bool,
    },
    /// `UPDATE <table> SET... FROM <source> [WHERE...]`:
    /// assignments/WHERE are planned over the combined
    /// target++source scope (source columns offset by the target
    /// width) and materialised per matched pair at execution.
    UpdateFrom {
        /// Target table name (normalized).
        table: String,
        /// Source table name (normalized; alias lives in the plan's
        /// combined columns only).
        source_table: String,
        /// `(target column index, combined-scope expression)`.
        assignments: Vec<(usize, Expr)>,
        /// Combined-scope predicate (`None` = cross product).
        where_expr: Option<Expr>,
        /// `RETURNING` projection over the target (post-update) row.
        returning: Vec<ProjectionItem>,
    },
    /// `DELETE FROM <table> USING <source> [WHERE...]`.
    DeleteUsing {
        /// Target table name (normalized).
        table: String,
        /// Source table name (normalized).
        source_table: String,
        /// Combined-scope predicate (`None` = cross product).
        where_expr: Option<Expr>,
        /// `RETURNING` projection over the target (deleted) row.
        returning: Vec<ProjectionItem>,
    },
    /// `SEAL TABLE <t> [FOR DATE '<date>']` (Phase 7a).
    Seal {
        /// Table name (normalized).
        table: String,
        /// Partition date, or `None` for all partitions.
        date: Option<Date>,
    },
    /// `COMPRESS TABLE <t> [FOR DATE '<date>']` (COMPRESSION §6).
    Compress {
        /// Table name (normalized).
        table: String,
        /// Partition date, or `None` for all partitions.
        date: Option<Date>,
    },
    /// `VACUUM [(ANALYZE|VERBOSE)] [TABLE] t[,...] [FOR DATE '<date>']`
    /// (DELETE design §9). Empty `tables` = all tables.
    Vacuum {
        /// Table names (normalized); empty = every table.
        tables: Vec<String>,
        /// Partition date, or `None` for all partitions.
        date: Option<Date>,
        /// `VACUUM FULL`: takes ACCESS EXCLUSIVE locks on the
        /// targets (review N6); plain `VACUUM` does not.
        full: bool,
    },
    /// `BACKUP TO '<dir>' [INCREMENTAL FROM '<parent>'] [RATE LIMIT <mb/s>]`:
    /// a node-local, superuser/admin-only online backup. It is
    /// deliberately NOT logged/replicated (like reading local files)
    /// and works on followers; authorization happens in the pg layer.
    Backup {
        /// Server-side destination directory.
        dest: String,
        /// Previous backup directory for an incremental backup.
        incremental_from: Option<String>,
        /// Copy-rate ceiling in MiB/s (0 = unlimited).
        rate_limit_mb_s: u64,
        /// Ship a corrupt source marked `source_corrupt` (`ALLOW CORRUPT`).
        allow_corrupt: bool,
    },
    /// `DROP TABLE`.
    Drop {
        /// Table names (normalized).
        names: Vec<String>,
        /// `IF EXISTS` was given.
        if_exists: bool,
        /// `CASCADE` was given: dependent materialized views are
        /// dropped first (without it the drop is refused 2BP01).
        cascade: bool,
    },
    /// `INSERT`.
    Insert(Box<InsertPlan>),
    /// `DELETE FROM <table> [AS <alias>] [WHERE <condition>] [RETURNING...]`
    /// (design §2.1/§5.1): one target table, predicate planned with
    /// the same rules as a SELECT `WHERE` over that table.
    /// `referenced_cols` indexes the target schema (column pruning
    /// for the scan). `returning` is the optional `RETURNING` projection
    /// planned against the target alias/schema; empty means no clause.
    Delete {
        /// Target table name (normalized).
        table: String,
        /// `WHERE` expression, or `None` for whole-table delete.
        where_expr: Option<Expr>,
        /// Schema column indexes the predicate references.
        referenced_cols: BTreeSet<usize>,
        /// `RETURNING` projection over the deleted rows (empty = none).
        /// Planned exactly like `INSERT... RETURNING`, so column lists,
        /// `*`, expressions and aliases all work with correct result types.
        returning: Vec<ProjectionItem>,
    },
    /// `UPDATE <table> SET col = expr [,...] [WHERE...] [RETURNING...]`
    /// (UPDATE design §2): `assignments` are `(schema column index,
    /// expression)` in statement order; every RHS is evaluated over the
    /// pre-update row (PostgreSQL semantics — `SET a=b, b=a` swaps).
    /// `referenced_cols` is the union of columns read by `WHERE`, every
    /// SET expression and `RETURNING` (scan pruning). The designated
    /// timestamp column can never be an assignment target.
    Update {
        /// Target table name (normalized).
        table: String,
        /// `(column index, value expression)` in statement order.
        assignments: Vec<(usize, Expr)>,
        /// `WHERE` expression, or `None` for whole-table update.
        where_expr: Option<Expr>,
        /// Schema column indexes read by WHERE/SET/RETURNING.
        referenced_cols: BTreeSet<usize>,
        /// `RETURNING` projection over the post-update rows (empty = none).
        returning: Vec<ProjectionItem>,
    },
    /// `SELECT` (a single select, or a UNION of selects).
    Select(Box<QueryPlan>),
    /// `ALTER TABLE...` (design §4, task B3 planning; execution is
    /// wired in task B5 — until then execution returns
    /// [`Error::Unsupported`], never a silent no-op).
    Alter(Box<AlterPlan>),
    /// `ALTER TABLE <old> RENAME TO <new>` stands alone (design §4.3).
    RenameTable {
        /// Current table name (normalized).
        old: String,
        /// New table name (normalized).
        new: String,
    },
    /// `EXPLAIN [ANALYZE] <statement>`: `inner` is the planned
    /// explained statement. Without `analyze` the executor only
    /// describes the plan; with it, the statement executes and the
    /// description gains measured rows/time lines.
    Explain {
        /// The planned statement being explained.
        inner: Box<LogicalPlan>,
        /// `true` when ANALYZE was requested.
        analyze: bool,
        /// `true` for `FORMAT JSON` (PostgreSQL-shaped plan array);
        /// `false` keeps the qualitative text plan.
        json: bool,
    },
}

/// A fully resolved `ALTER TABLE` plan (design §4.2, task B3):
/// `final_schema`/`final_cluster_by` are the post-ALTER shape,
/// `ops` is the WAL [`AlterOp`] list B5 will log (kind 14), and
/// `actions` mirrors what was actually applied per statement element
/// (IF EXISTS / IF NOT EXISTS skips and identity retypes record
/// nothing). `expected_version` is the catalog schema version the
/// plan was built against (optimistic concurrency at apply, B5).
#[derive(Debug, Clone, PartialEq)]
pub struct AlterPlan {
    /// Table name (normalized).
    pub table: String,
    /// Stable table id (design §4.1).
    pub table_id: u64,
    /// Catalog schema version at plan time.
    pub expected_version: u64,
    /// Post-ALTER schema (ids and defaults resolved).
    pub final_schema: Vec<ColumnDef>,
    /// `CLUSTER BY` column index into `final_schema`, if any.
    pub final_cluster_by: Option<u32>,
    /// WAL operations to log at execution (design §5.2).
    pub ops: Vec<AlterOp>,
    /// Resolved per-element actions, in statement order.
    pub actions: Vec<AlterAction>,
    /// `IF EXISTS` was given on the statement.
    pub if_table_exists: bool,
    /// Nothing would change: B5 logs nothing.
    pub noop: bool,
    /// Standalone `REPAIR PARTITIONS` (design §4.8): no schema change.
    pub repair_only: bool,
    /// Post-ALTER enforcement state (NOT NULL / CHECK / volatile
    /// defaults). Published by the executor alongside the schema
    /// swap and replicated as WAL kind 37 when it differs.
    pub enforcement: EnforcementState,
    /// Enforcement additions this ALTER must validate against
    /// existing data before applying (SET NOT NULL columns, ADD
    /// CHECK expressions): SQLSTATE 23502 / 23514 on violation.
    pub validation: EnforcementState,
}

/// One resolved ALTER element (design §4.2 sketch, with column ids
/// resolved against the working schema).
#[derive(Debug, Clone, PartialEq)]
pub enum AlterAction {
    /// `ADD COLUMN` (including its resolved default, if any).
    AddColumn {
        /// New column name.
        column: String,
        /// Freshly assigned column id.
        column_id: u32,
        /// New column storage type.
        ty: ColumnType,
        /// Resolved default (`None` = type NULL sentinel).
        default: Option<ColumnDefault>,
    },
    /// `DROP COLUMN`.
    DropColumn {
        /// Dropped column name.
        column: String,
        /// Dropped column id.
        column_id: u32,
    },
    /// `COPY COLUMN <src> TO <dst>`.
    CopyColumn {
        /// Source column name.
        src: String,
        /// Source column id.
        src_id: u32,
        /// Destination column name.
        dst: String,
        /// Destination column id.
        dst_id: u32,
    },
    /// Retype (`ALTER COLUMN... [SET DATA] TYPE... [USING...]`).
    RetypeColumn {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
        /// Previous storage type.
        from: ColumnType,
        /// New storage type.
        to: ColumnType,
        /// USING expression text (`None` = implicit cast rules).
        using_sql: Option<String>,
    },
    /// `ALTER COLUMN... SET DEFAULT <expr>` (schema-only; no WAL op —
    /// the change rides in `final_schema`).
    SetDefault {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
        /// Resolved default (`None` = clear, SQL `DEFAULT NULL`).
        default: Option<ColumnDefault>,
    },
    /// `ALTER COLUMN... DROP DEFAULT` (schema-only, as `SetDefault`).
    DropDefault {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
    },
    /// `SET CLUSTERED <col>` (custom form).
    SetClustered {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
    },
    /// `DROP CLUSTERED <col>` (custom form).
    ClearClustered {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
    },
    /// `SET SORTED <col>` (custom form).
    SetSorted {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
    },
    /// `DROP SORTED <col>` (custom form).
    ClearSorted {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
    },
    /// `SET GROUPED <col>` (custom form).
    SetGrouped {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
    },
    /// `DROP GROUPED <col>` (custom form).
    ClearGrouped {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
    },
    /// `RENAME COLUMN <old> TO <new>` (metadata-only; no WAL op —
    /// the new name rides in `final_schema` by column id).
    RenameColumn {
        /// Column name before the rename.
        column: String,
        /// Column id.
        column_id: u32,
        /// Column name after the rename.
        new_name: String,
    },
    /// `REORDER COLUMNS (...)` (custom form; schema-only).
    ReorderColumns {
        /// Column names in their new order.
        columns: Vec<String>,
    },
    /// `REPAIR PARTITIONS` (custom form).
    RepairPartitions,
    /// `ALTER COLUMN... SET NOT NULL` (schema-state only).
    SetNotNull {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
    },
    /// `ALTER COLUMN... DROP NOT NULL`.
    DropNotNull {
        /// Column name.
        column: String,
        /// Column id.
        column_id: u32,
    },
    /// `ALTER TABLE... ADD CONSTRAINT <name> CHECK (...)`.
    AddConstraint {
        /// Constraint name.
        name: String,
    },
    /// `ALTER TABLE... DROP CONSTRAINT <name>`.
    DropConstraint {
        /// Constraint name.
        name: String,
    },
}

/// A query: either one `SELECT`, a `UNION [ALL]` of two queries, or
/// an `INTERSECT` / `EXCEPT` set operation over two queries.
#[derive(Debug, Clone, PartialEq)]
pub enum QueryPlan {
    /// A single `SELECT`.
    Select(Box<SelectPlan>),
    /// `left UNION [ALL] right` with ordering/limit over the whole result.
    Union(Box<UnionPlan>),
    /// `left INTERSECT [ALL] right` / `left EXCEPT [ALL] right` with
    /// ordering/limit over the whole result.
    SetOp(Box<SetOpPlan>),
    /// A query-shape `VALUES (...)` list: one flat node holding every
    /// row (H2-1). Folding rows into a left-deep `Union` chain made
    /// planning, evaluation and `Box` drop recurse once per row, so
    /// ~30k rows overflowed a worker stack and aborted the server.
    Values(Box<ValuesPlan>),
}

/// Maximum rows in one query-shape `VALUES` list (H2-1). The flat
/// [`ValuesPlan`] node makes planning/evaluation/drop iterative, so
/// this is a defensive bound against unbounded statement memory,
/// not a stack-depth limit: 1,000,000 rows are accepted (PostgreSQL
/// imposes no small limit here). Larger lists fail with SQLSTATE
/// `54001` via [`Error::StackDepthExceeded`].
pub const MAX_VALUES_ROWS: usize = 1_000_000;

/// A planned query-shape `VALUES`: every cell in flat row-major
/// vectors — no per-row plan nodes, no recursion, and (B2) no
/// per-row `Vec<Expr>` either. Literal cells (the overwhelmingly
/// common case, e.g. `(1),(2),...`) are stored directly as
/// [`Value`]s in `values`; a non-literal cell keeps a placeholder
/// `Value::Null` there and its planned expression in the parallel
/// `exprs` slot. Per-cell plan storage is therefore
/// `size_of::<Value>() + size_of::<Option<Box<Expr>>>()` (~40 B)
/// instead of a heap `Vec` per row plus a full-size `Expr`
/// (~100+ B) per cell.
#[derive(Debug, Clone, PartialEq)]
pub struct ValuesPlan {
    /// Number of columns per row.
    pub width: usize,
    /// Flat row-major cell values (`rows * width` entries); literal
    /// cells hold their value here.
    pub values: Vec<Value>,
    /// Flat row-major planned expressions, parallel to `values`:
    /// `Some` only for non-literal cells.
    pub exprs: Vec<Option<Box<Expr>>>,
    /// Unified output types (one per column).
    pub output_types: Vec<SqlType>,
    /// Output column names (`column1`, `column2`,... unless renamed
    /// by a table-function fixup).
    pub output_names: Vec<String>,
    /// `ORDER BY` over the whole list (columns index the output).
    pub order_by: Vec<OrderItem>,
    /// `LIMIT` (`None` = unlimited).
    pub limit: Option<usize>,
    /// `OFFSET` rows.
    pub offset: usize,
}

impl ValuesPlan {
    /// Number of rows (`values.len() / width`).
    pub fn row_count(&self) -> usize {
        self.values.len().checked_div(self.width).unwrap_or(0)
    }
}

/// Which set operation a [`SetOpPlan`] applies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOpKind {
    /// `INTERSECT`: rows present in both operands.
    Intersect,
    /// `EXCEPT`: rows present in the left operand only.
    Except,
}

impl SetOpKind {
    /// PostgreSQL keyword.
    pub fn as_str(self) -> &'static str {
        match self {
            SetOpKind::Intersect => "INTERSECT",
            SetOpKind::Except => "EXCEPT",
        }
    }
}

/// A planned `INTERSECT [ALL]` / `EXCEPT [ALL]`.
#[derive(Debug, Clone, PartialEq)]
pub struct SetOpPlan {
    /// Left operand.
    pub left: Box<QueryPlan>,
    /// Right operand.
    pub right: Box<QueryPlan>,
    /// Which set operation.
    pub op: SetOpKind,
    /// `true` for the `ALL` form (multiset semantics); `false` for the
    /// `DISTINCT` form (set semantics, the default).
    pub all: bool,
    /// Unified output types (one per output column).
    pub output_types: Vec<SqlType>,
    /// `ORDER BY` over the whole result (columns index the output).
    pub order_by: Vec<OrderItem>,
    /// `LIMIT` (`None` = unlimited).
    pub limit: Option<usize>,
    /// `OFFSET` rows.
    pub offset: usize,
}

/// A planned `UNION` / `UNION ALL`.
#[derive(Debug, Clone, PartialEq)]
pub struct UnionPlan {
    /// Left operand.
    pub left: Box<QueryPlan>,
    /// Right operand.
    pub right: Box<QueryPlan>,
    /// `true` for `UNION ALL` (keep duplicates).
    pub all: bool,
    /// `Some(name)` when this union is the body of a `WITH RECURSIVE`
    /// CTE: `left` is the non-recursive term and `right` the recursive
    /// term, whose self-reference (a `CteRef` to `name`, planned
    /// against `left`'s schema) the executor rebinds to the working
    /// table on every iteration. `None` for an ordinary union.
    pub recursive_name: Option<String>,
    /// Unified output types (one per output column).
    pub output_types: Vec<SqlType>,
    /// `ORDER BY` over the whole union (columns index the output).
    pub order_by: Vec<OrderItem>,
    /// `LIMIT` (`None` = unlimited).
    pub limit: Option<usize>,
    /// `OFFSET` rows.
    pub offset: usize,
}

impl QueryPlan {
    /// Output column names.
    pub fn output_names(&self) -> Vec<String> {
        match self {
            QueryPlan::Select(sel) => sel.output_names(),
            QueryPlan::Union(u) => u.left.output_names(),
            QueryPlan::SetOp(s) => s.left.output_names(),
            QueryPlan::Values(v) => v.output_names.clone(),
        }
    }

    /// Output column types.
    pub fn output_types(&self) -> Vec<SqlType> {
        match self {
            QueryPlan::Select(sel) => sel.output_types(),
            QueryPlan::Union(u) => u.output_types.clone(),
            QueryPlan::SetOp(s) => s.output_types.clone(),
            QueryPlan::Values(v) => v.output_types.clone(),
        }
    }

    /// Output columns with an empty qualifier (used when this query
    /// becomes a derived table / CTE body; the caller applies its alias).
    pub fn output_columns(&self) -> Vec<CombinedColumn> {
        self.output_names()
            .into_iter()
            .zip(self.output_types())
            .map(|(name, ty)| CombinedColumn {
                qualifier: String::new(),
                underlying: None,
                physical_name: name.clone(),
                name,
                ty,
            })
            .collect()
    }
}

/// One column of a (possibly joined / derived) source schema: its
/// effective qualifier (table alias if present, else the table/CTE/
/// derived alias), the underlying table name when different, its
/// output name, and its type. `Expr::Column` indexes into the
/// concatenation of these for the whole `FROM` clause.
#[derive(Debug, Clone, PartialEq)]
pub struct CombinedColumn {
    /// Effective qualifier usable as `qualifier.column`.
    pub qualifier: String,
    /// Underlying table/CTE name when an alias shadows it (accepted as
    /// a qualifier only when it unambiguously matches one source).
    pub underlying: Option<String>,
    /// Column name.
    pub name: String,
    /// Physical column name in the underlying relation (`underlying`
    /// table/view), before FROM-clause alias renames
    /// (`apply_column_aliases` never touches this; only
    /// relation-defining renames — a view's own column list, a CTE
    /// definition's column list — update it). The privilege collector
    /// attributes column grants by this name, so renaming an
    /// ungranted column to a granted alias cannot smuggle it past
    /// the check (review R6-1).
    pub physical_name: String,
    /// Column type.
    pub ty: SqlType,
}

/// How a join combines its two sides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinType {
    /// `JOIN` / `INNER JOIN`
    Inner,
    /// `LEFT [OUTER] JOIN`
    Left,
    /// `RIGHT [OUTER] JOIN` (kdb+ `uj` with operands swapped)
    Right,
    /// `FULL OUTER JOIN` (kdb+ `uj`/`pj` style: unmatched rows from
    /// both sides kept, NULL-extended)
    Full,
    /// `CROSS JOIN` / comma join
    Cross,
    /// `ASOF JOIN` / `LT JOIN`: for each left row, the right row with
    /// the greatest timestamp `<=` (or `<`, when strict) the left
    /// timestamp among rows with equal join keys; NULL-extended when
    /// there is none.
    Asof,
    /// `SPLICE JOIN` (full as-of join): every row of both sides,
    /// each paired with the latest preceding row (greatest timestamp
    /// `<=` its own, among equal join keys) of the other side;
    /// NULL-extended when there is none. A pair generated from both
    /// directions is emitted once.
    Splice,
    /// `WINDOW JOIN`: per left row, aggregates over the right rows in
    /// a time window around the left row (plus optionally the single
    /// prevailing row before the window). Executed by a dedicated
    /// executor, never by the generic join paths.
    Window,
}

/// Resolved `WINDOW JOIN` parameters (design the window-join design notes).
/// Time expressions are planned over the join's combined
/// `left ++ right` column space (right-side indexes already shifted
/// past `left_width`), matching the `ON` expression convention.
#[derive(Debug, Clone, PartialEq)]
pub struct WindowJoinPlan {
    /// Window-start offset from the left time in ns (`None` = −∞).
    pub lo_offset_ns: Option<i64>,
    /// Window-end offset from the left time in ns (`None` = +∞).
    pub hi_offset_ns: Option<i64>,
    /// `true` = `WJ` (prevailing row included); `false` = `WJ1`.
    pub prevailing: bool,
    /// Left time expression (left-side columns only).
    pub left_time: Expr,
    /// Right time expression (right-side columns only, shifted).
    pub right_time: Expr,
    /// Width of the left side's output schema.
    pub left_width: usize,
}

/// A `FROM` source tree (Phase 2b). Leaf tables keep the legacy
/// fast path in the executor; anything involving a derived table,
/// CTE reference or join is materialised by the relation executor.
#[derive(Debug, Clone, PartialEq)]
#[allow(clippy::large_enum_variant)]
pub enum SourcePlan {
    /// A base table (possibly aliased).
    Table {
        /// Table name (normalized).
        name: String,
        /// Alias, when given.
        alias: Option<String>,
        /// Optional column-alias renames from `alias(c1, c2,...)`.
        column_aliases: Vec<String>,
        /// `TABLESAMPLE` clause, when given. Sampled scans always
        /// take the general source path (never the legacy fast path).
        sample: Option<TableSamplePlan>,
    },
    /// A derived table `(SELECT...) [AS] alias`.
    Derived {
        /// Inner query.
        query: Box<QueryPlan>,
        /// Effective qualifier (alias, may be empty when omitted).
        qualifier: String,
        /// Optional column-alias renames from `alias(c1, c2,...)`.
        column_aliases: Vec<String>,
        /// Set when this derived source is a stored view expansion:
        /// the view's normalized name. The privilege checker uses it
        /// to require SELECT on the view itself and evaluate the
        /// defining query with the view owner's rights (R4-6).
        view: Option<String>,
    },
    /// A reference to an earlier CTE in the same `WITH` clause.
    CteRef {
        /// CTE body (cloned at plan time).
        query: Box<QueryPlan>,
        /// CTE name (normalized).
        name: String,
        /// Alias shadowing the CTE name, when given.
        alias: Option<String>,
        /// Optional column-alias renames at the reference site.
        column_aliases: Vec<String>,
        /// Column renames from the CTE definition (`WITH x(a, b) AS...`).
        cte_column_aliases: Vec<String>,
    },
    /// A binary join.
    Join {
        /// Left side.
        left: Box<SourcePlan>,
        /// Right side.
        right: Box<SourcePlan>,
        /// Join kind.
        join_type: JoinType,
        /// `ON` expression planned over temp schema `left ++ right`
        /// (pre-`USING`-merge), or `None` for cross joins / `USING`.
        on: Option<Expr>,
        /// `USING (col,...)` column names (normalized), when present.
        using: Vec<String>,
        /// Output schema of this join (for `USING`, the right side's
        /// join columns are merged into the left's and dropped).
        output: Vec<CombinedColumn>,
        /// ASOF/LT tolerance in nanoseconds, when given.
        tolerance_ns: Option<i64>,
        /// `Some` iff this is a `WINDOW JOIN` node (design
        /// the window-join design notes): window bounds, mode and time expressions
        /// (planned over the combined `left ++ right` columns).
        window: Option<WindowJoinPlan>,
        /// `true` for `LT JOIN` (strictly earlier match).
        strict: bool,
        /// `true` only for ASOF joins synthesized by correlated-
        /// subquery decorrelation (they reach the planner with no
        /// ts_syntax spec): only these may use a following
        /// (`right_ts >= left_ts`) time comparison. Hand-written
        /// `ASOF JOIN` keeps the documented preceding-only
        /// semantics, so a following comparison there stays an
        /// error exactly as before decorrelation existed.
        allow_following_asof: bool,
    },
}

/// A planned `INSERT`.
#[derive(Debug, Clone)]
pub struct InsertPlan {
    /// Target table name (normalized).
    pub table: String,
    /// Explicit target column names, or `None` for schema order.
    pub target_columns: Option<Vec<String>>,
    /// Row source.
    pub source: InsertSource,
    /// `RETURNING` projection over the inserted rows (empty = no
    /// RETURNING clause). Planned against the target table schema;
    /// pgjdbc's generated-keys support appends `RETURNING *`.
    pub returning: Vec<ProjectionItem>,
    /// `ON CONFLICT` action (keyed tables), or `None` for a plain
    /// INSERT (NULL/duplicate keys are hard errors).
    pub on_conflict: Option<OnConflictPlan>,
}

/// A planned `INSERT … ON CONFLICT …` action. The conflict target
/// was validated at plan time against the target's PRIMARY KEY or
/// any UNIQUE secondary index (PostgreSQL inference); `DO UPDATE`
/// expressions are planned over the combined scope
/// (target columns `0..n`, `EXCLUDED` columns `n..2n`) and rewritten
/// per conflicting row at execution (`super::keyed::substitute_excluded`).
#[derive(Debug, Clone)]
pub struct OnConflictPlan {
    /// What to do with a conflicting proposed row.
    pub action: OnConflictActionPlan,
    /// Whether a conflict target (`(cols)` or `ON CONSTRAINT`) was
    /// explicitly given. Without one, `DO NOTHING` catches conflicts
    /// on ANY unique index (PostgreSQL semantics).
    pub has_target: bool,
    /// Schema indexes of the matched arbiter unique index (PRIMARY
    /// KEY or UNIQUE secondary), in index-column order. Empty when
    /// no target was given.
    pub arbiter_indexes: Vec<usize>,
}

/// The `DO NOTHING` / `DO UPDATE` half of an `ON CONFLICT` clause.
#[derive(Debug, Clone)]
pub enum OnConflictActionPlan {
    /// Skip the conflicting row (and its RETURNING output).
    DoNothing,
    /// Apply these assignments to the existing row when the optional
    /// combined-scope condition holds; otherwise skip the row.
    DoUpdate {
        /// `(target column index, combined-scope expression)`.
        assignments: Vec<(usize, Expr)>,
        /// Combined-scope `WHERE` limiting the update.
        where_expr: Option<Expr>,
    },
}

/// Where `INSERT` rows come from.
#[derive(Debug, Clone)]
pub enum InsertSource {
    /// `VALUES (...)` rows of planned constant expressions.
    Values(Vec<Vec<Expr>>),
    /// `INSERT... SELECT...`.
    Query(Box<QueryPlan>),
}

/// One `ORDER BY` item inside an aggregate call (`array_agg(x ORDER BY y)`).
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateOrder {
    pub expr: Expr,
    pub desc: bool,
    /// `None` = PostgreSQL default (NULLS LAST for ASC, NULLS FIRST for DESC).
    pub nulls_first: Option<bool>,
}

/// One aggregate registered by the planner (deduplicated).
#[derive(Debug, Clone, PartialEq)]
pub struct AggregateDef {
    /// Aggregate function.
    pub func: AggFunc,
    /// Argument expression (`None` for `count(*)`). For ordered-set
    /// aggregates this is the `WITHIN GROUP (ORDER BY...)` expression.
    pub arg: Option<Expr>,
    /// Extra arguments: the fraction for `percentile_*`, the second
    /// operand (`value` / `size`) for `wavg`/`vwap`/`weighted_sum`.
    pub extra_args: Vec<Expr>,
    /// `string_agg` literal delimiter (`None` = NULL delimiter, or n/a).
    pub delim: Option<String>,
    /// `ORDER BY` items inside the aggregate call. Supported for the
    /// collecting aggregates (`array_agg`, `string_agg`, `json_agg`).
    pub order_by: Vec<AggregateOrder>,
    /// `DISTINCT` was specified.
    pub distinct: bool,
    /// `count(*)` form.
    pub star: bool,
    /// Result type.
    pub ty: SqlType,
}

/// One projected output column.
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectionItem {
    /// Planned expression.
    pub expr: Expr,
    /// Output column name.
    pub name: String,
}

/// One `ORDER BY` key.
#[derive(Debug, Clone, PartialEq)]
pub struct OrderItem {
    /// Planned sort-key expression (aliases/ordinals already resolved).
    pub expr: Expr,
    /// `DESC` (default `ASC`).
    pub desc: bool,
    /// Explicit `NULLS FIRST` (`Some(true)`) / `NULLS LAST` (`Some(false)`).
    pub nulls_first: Option<bool>,
}

/// One `SAMPLE BY` clause, resolved against the query's columns.
#[derive(Debug, Clone, PartialEq)]
pub struct SamplePlan {
    /// Bucket width in nanoseconds for fixed-width units; `0` when
    /// `calendar` is set.
    pub interval_ns: i64,
    /// Calendar unit (`1M`/`1y`/`1w`), if any.
    pub calendar: Option<super::ts_syntax::SampleCalendar>,
    /// Fill mode for missing buckets.
    pub fill: FillSpec,
    /// `true` for `ALIGN TO FIRST OBSERVATION`.
    pub align_first: bool,
    /// IANA zone name from `TIME ZONE '…'` (validated at plan time):
    /// buckets align to that zone's local calendar.
    pub zone: Option<String>,
    /// `ALIGN TO CALENDAR WITH OFFSET 'hh:mm'` shift in ns.
    pub offset_ns: i64,
    /// `FROM '…'` wall timestamp in ns (naive reading). The bucket
    /// grid is anchored at this wall time (+ offset, in the sample
    /// zone when one is set).
    pub from_wall_ns: Option<i64>,
    /// `TO '…'` wall timestamp in ns (exclusive grid end).
    pub to_wall_ns: Option<i64>,
    /// Index (into `SelectPlan::columns`) of the designated timestamp.
    pub ts_idx: usize,
    /// Extra group-key column indexes (plain non-aggregate,
    /// non-timestamp projection columns), in projection order.
    pub key_cols: Vec<usize>,
}

/// One `TABLESAMPLE` clause, resolved: the sampling method
/// (`SYSTEM` = block sampling, `BERNOULLI` = per-row), the percentage
/// (0–100), and the `REPEATABLE` seed when given (`None` = a fresh
/// random seed per scan).
#[derive(Debug, Clone, PartialEq)]
pub struct TableSamplePlan {
    /// `true` for `SYSTEM`, `false` for `BERNOULLI`.
    pub system: bool,
    /// Sample percentage, 0.0–100.0 (validated at plan time).
    pub percent: f64,
    /// `REPEATABLE(seed)` value when given.
    pub seed: Option<f64>,
}

/// One `LATEST ON... [PARTITION BY...]` clause, resolved.
#[derive(Debug, Clone, PartialEq)]
pub struct LatestPlan {
    /// Timestamp column index.
    pub ts_idx: usize,
    /// Partition (key) column indexes (empty = one global group).
    pub key_cols: Vec<usize>,
}

/// Which window function a [`WindowDef`] computes.
#[derive(Debug, Clone, PartialEq)]
pub enum WindowFunc {
    /// `row_number()`
    RowNumber,
    /// `rank()`
    Rank,
    /// `dense_rank()`
    DenseRank,
    /// `lag(x[, n[, default]])`
    Lag,
    /// `lead(x[, n[, default]])`
    Lead,
    /// `first_value(x)`
    FirstValue,
    /// `last_value(x)`
    LastValue,
    /// `sum/avg/min/max/count(x)` over the frame.
    Agg(AggFunc),
    /// `mavg/mavg/msum/mmin/mmax/mcount/mdev(x, n)` over the trailing
    /// `n` rows of the current partition. `offset` carries `n`.
    Moving(AggFunc),
    /// `deltas(x)` — the difference from the previous row in-partition.
    Deltas,
    /// `ratios(x)` — `x / previous x` in-partition.
    Ratios,
    /// `fills(x)` — forward-fill NULLs in-partition.
    Fills,
    /// `ema(x, n)` — span-`n` exponential moving average over the whole
    /// partition prefix. `offset` carries `n`; alpha is `2/(n+1)`.
    Ema,
    /// `percent_rank()` — `(rank-1)/(partition_rows-1)` (0 for a
    /// single-row partition), peer-aware. Result type `double`.
    PercentRank,
    /// `cume_dist()` — rows preceding or peer / partition rows. Result
    /// type `double`.
    CumeDist,
    /// `ntile(n)` — bucket number 1..=n, as equal as possible. `offset`
    /// carries `n`. Result type `integer` (PostgreSQL).
    Ntile,
    /// `nth_value(x, n)` — the `n`-th (1-based) value in the frame
    /// counting from the frame's first row. `offset` carries `n`.
    NthValue,
    /// `prds(x)` — running (cumulative) product within the partition.
    Prds,
    /// `differ(x)` — `true` where `x` differs from the previous row in
    /// the partition (`IS DISTINCT FROM` semantics), `true` for the
    /// first row. Result type `boolean`.
    Differ,
}

/// One frame bound (`ROWS` offsets or default `RANGE` peers).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrameBound {
    /// `UNBOUNDED PRECEDING`
    UnboundedPreceding,
    /// `<n> PRECEDING`
    Preceding(u64),
    /// `CURRENT ROW`
    CurrentRow,
    /// `<n> FOLLOWING`
    Following(u64),
    /// `UNBOUNDED FOLLOWING`
    UnboundedFollowing,
    /// RANGE `<offset> PRECEDING` (only with a frame whose units are
    /// RANGE). The stored `i64` is the offset in the ORDER BY key's
    /// units: nanoseconds for a timestamp key (an `INTERVAL` bound),
    /// the integer value itself for an integer key, and — for a
    /// float key — the `f64` offset's bits (`f64::to_bits` as `i64`),
    /// decoded by the executor; the planner encodes per key type.
    RangePreceding(i64),
    /// RANGE `<offset> FOLLOWING`; encoding as [`FrameBound::RangePreceding`].
    RangeFollowing(i64),
}

/// Frame exclusion (`EXCLUDE CURRENT ROW` / `GROUP` / `TIES`):
/// rows removed from the frame before aggregation. sqlparser has no
/// `EXCLUDE` field, so the pre-parse rewrite encodes it as a wrapper
/// function the planner unwraps (M4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WindowExclude {
    /// No exclusion clause.
    None,
    /// `EXCLUDE CURRENT ROW`.
    CurrentRow,
    /// `EXCLUDE GROUP`: the current row's peer group.
    Group,
    /// `EXCLUDE TIES`: the current row's peers (current row kept).
    Ties,
}

/// An explicit window frame (`ROWS`/`RANGE`/`GROUPS` units, plus the
/// `EXCLUDE` clause).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WindowFrame {
    /// `true` for `ROWS`, `false` for `RANGE`/`GROUPS`.
    pub rows: bool,
    /// `true` for `GROUPS` (bounds count peer groups, not rows).
    pub groups: bool,
    /// Frame start bound.
    pub start: FrameBound,
    /// Frame end bound.
    pub end: FrameBound,
    /// Frame exclusion clause.
    pub exclude: WindowExclude,
}

/// One `ORDER BY` key inside a window `OVER`.
#[derive(Debug, Clone, PartialEq)]
pub struct WindowOrder {
    /// Planned sort-key expression.
    pub expr: Expr,
    /// `DESC` (default `ASC`).
    pub desc: bool,
    /// Explicit `NULLS FIRST` (`Some(true)`) / `NULLS LAST` (`Some(false)`).
    pub nulls_first: Option<bool>,
}

/// One registered window function.
#[derive(Debug, Clone, PartialEq)]
pub struct WindowDef {
    /// Which function.
    pub func: WindowFunc,
    /// Value argument (`None` for row_number/rank/dense_rank/count(*)).
    pub arg: Option<Expr>,
    /// Second value argument for the two-operand aggregates used as
    /// window functions (`corr(y, x)`, `covar_pop/samp`, `regr_*`), in
    /// the same order the user wrote them (`arg` is the first operand).
    pub arg2: Option<Expr>,
    /// `count(*)` form.
    pub star: bool,
    /// Lag/lead offset (rows).
    pub offset: u64,
    /// Lag/lead default expression.
    pub default: Option<Expr>,
    /// `PARTITION BY` expressions.
    pub partition_by: Vec<Expr>,
    /// `ORDER BY` keys.
    pub order_by: Vec<WindowOrder>,
    /// Inline `ORDER BY` inside the `array_agg(... ORDER BY ...)` call with
    /// `OVER`. These keys order the collected array but do not affect the
    /// window's partitioning or frame (unlike `order_by`).
    pub collect_order: Vec<WindowOrder>,
    /// Explicit frame, when given.
    pub frame: Option<WindowFrame>,
    /// Result type.
    pub ty: SqlType,
}

/// A planned `SELECT`.
#[derive(Debug, Clone, PartialEq)]
pub struct SelectPlan {
    /// Source table (normalized), `None` for a `FROM`-less select.
    /// Only set on the legacy single-table fast path.
    pub table: Option<String>,
    /// Source table schema (empty when `table` is `None`, and on the
    /// complex-source path where `columns` carries the schema).
    pub schema: Vec<ColumnDef>,
    /// Complex `FROM` source (join / derived / CTE), when present.
    /// `None` means the legacy single-table (or `FROM`-less) path.
    pub source: Option<Box<SourcePlan>>,
    /// Output schema of the `FROM` source: for a single table this
    /// mirrors `schema` with its qualifier; for joins/derived it is
    /// the flattened concatenation. Column indexes in expressions
    /// refer to this list.
    pub columns: Vec<CombinedColumn>,
    /// Output columns.
    pub projection: Vec<ProjectionItem>,
    /// `WHERE` expression.
    pub where_expr: Option<Expr>,
    /// `GROUP BY` expressions. With `ROLLUP`/`CUBE`/`GROUPING SETS`
    /// this holds every flattened key; `grouping_sets` carries the
    /// per-leg subsets until the planner rewrite expands them.
    pub group_by: Vec<Expr>,
    /// `ROLLUP`/`CUBE`/`GROUPING SETS` expansion: one subset of
    /// `group_by` per generated leg. Empty for a plain `GROUP BY`;
    /// the planner rewrite in `finalize_select_plan` consumes it
    /// (the executor refuses a plan that still carries it).
    pub grouping_sets: Vec<Vec<Expr>>,
    /// `HAVING` expression.
    pub having: Option<Expr>,
    /// Aggregate registry (ids referenced by [`Expr::Aggregate`]).
    pub aggregates: Vec<AggregateDef>,
    /// `SELECT DISTINCT`.
    pub distinct: bool,
    /// `SELECT DISTINCT ON (...)` expressions (planned over the FROM
    /// columns, aliases already expanded). Non-empty only between
    /// `plan_select` and the DISTINCT ON rewrite in
    /// `plan_select_query`, which wraps the plan in a derived-table
    /// outer select; the executor refuses an unrewritten plan carrying
    /// this field rather than silently ignoring it.
    pub distinct_on: Vec<Expr>,
    /// `ORDER BY` keys.
    pub order_by: Vec<OrderItem>,
    /// `LIMIT` (`None` = unlimited).
    pub limit: Option<usize>,
    /// `OFFSET` rows.
    pub offset: usize,
    /// Schema column indexes the executor must open (column pruning).
    pub referenced_columns: BTreeSet<usize>,
    /// Whether this is an aggregate/grouped query.
    pub is_aggregate: bool,
    /// `SAMPLE BY` clause, when present.
    pub sample_by: Option<SamplePlan>,
    /// `LATEST ON` clause, when present.
    pub latest_on: Option<LatestPlan>,
    /// Column index that orders `first()`/`last()` aggregates by
    /// `(timestamp, storage order)`: the SAMPLE BY timestamp, or the
    /// designated timestamp of a legacy single-table source when the
    /// query carries a first/last aggregate. `None` (joins, derived
    /// sources without a designated timestamp) keeps storage-order
    /// first/last semantics.
    pub fl_ts_idx: Option<usize>,
    /// Window-function registry (ids referenced by [`Expr::Window`]).
    pub windows: Vec<WindowDef>,
    /// `SELECT... FOR UPDATE/SHARE/...` locking clauses (empty for
    /// a plain select). Acquired by the engine entry point before
    /// execution; see `super::locks` for the table-granularity
    /// guarantee.
    pub locks: Vec<super::locks::LockSpec>,
}

impl SelectPlan {
    /// Output column names.
    pub fn output_names(&self) -> Vec<String> {
        self.projection.iter().map(|p| p.name.clone()).collect()
    }

    /// Output column types.
    pub fn output_types(&self) -> Vec<SqlType> {
        // #312: under `SAMPLE BY ... FILL(LINEAR)` every aggregate
        // column keeps the result type it has without the fill —
        // integer aggregates stay integer in observed and filled
        // buckets alike (the executor truncates their interpolated
        // values toward zero instead of widening them to float8).
        self.projection.iter().map(|p| p.expr.ty()).collect()
    }
}

/// Whether an aggregate is an integer-valued aggregate for LINEAR
/// fill (#312): `count`, and `sum`/`min`/`max`/`first`/`last` over
/// integer-typed arguments. Their interpolated values are truncated
/// toward zero back to the aggregate's own integer type. Float and
/// true decimal aggregates (a numeric-typed argument, `avg`
/// results) interpolate exactly as before.
pub(crate) fn linear_int_agg(def: &AggregateDef) -> bool {
    let arg_ty = def.arg.as_ref().map(|a| a.ty());
    match def.func {
        AggFunc::Count => true,
        AggFunc::Sum => matches!(arg_ty, Some(SqlType::Short | SqlType::Int | SqlType::Long)),
        AggFunc::Min | AggFunc::Max | AggFunc::First | AggFunc::Last => {
            matches!(arg_ty, Some(t) if t.is_integer())
        }
        _ => false,
    }
}

/// Per-aggregate flags for #312: `true` for aggregates whose LINEAR
/// interpolation the executor truncates toward zero to an integer.
/// Fill operates on aggregate columns before projection, so the
/// flags cover every aggregate, direct or inside a compound
/// expression.
pub(crate) fn sample_linear_int_agg_flags(plan: &SelectPlan) -> Vec<bool> {
    // Round 2 (#312 speed): no allocation on non-LINEAR plans;
    // callers read flags through `.get(..).unwrap_or(false)`.
    if !matches!(
        plan.sample_by.as_ref().map(|s| &s.fill),
        Some(FillSpec::Linear)
    ) {
        return Vec::new();
    }
    let mut flags = vec![false; plan.aggregates.len()];
    for (id, def) in plan.aggregates.iter().enumerate() {
        if linear_int_agg(def) {
            flags[id] = true;
        }
    }
    flags
}

// ---------------------------------------------------------------------------
// Identifier helpers
// ---------------------------------------------------------------------------

fn unsupported<T>(what: impl std::fmt::Display) -> Result<T> {
    Err(Error::Unsupported(what.to_string()))
}

fn type_error<T>(what: impl std::fmt::Display) -> Result<T> {
    Err(Error::TypeError(what.to_string()))
}

/// Normalize an identifier: quoted names keep their spelling, unquoted
/// names fold to lowercase (PostgreSQL rules).
pub(crate) fn norm_ident(ident: &sast::Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_ascii_lowercase()
    }
}

/// The last identifier of an object name (`schema.table` -> `table`).
pub(crate) fn object_name_last(name: &sast::ObjectName) -> Result<String> {
    let mut iter = name.0.iter().rev();
    match iter.next() {
        Some(part) => match part.as_ident() {
            Some(ident) => Ok(norm_ident(ident)),
            None => unsupported(format!("object name {name}")),
        },
        None => unsupported("empty object name"),
    }
}

/// Schema qualifier parts of an object name (all but the last
/// identifier), normalized. Empty for an unqualified name.
pub(crate) fn object_name_qualifier(name: &sast::ObjectName) -> Result<Vec<String>> {
    let mut out = Vec::new();
    for part in name.0.iter().take(name.0.len().saturating_sub(1)) {
        match part.as_ident() {
            Some(ident) => out.push(norm_ident(ident)),
            None => return unsupported(format!("object name {name}")),
        }
    }
    Ok(out)
}

/// Refuse a function name qualified by a schema other than
/// `public` (review F4): this engine has a single user schema
/// (`public`, namespace 2200 in `pg_proc`), and silently stripping
/// arbitrary qualifiers made `nosuchschema.abs(…)` call the public
/// (or builtin) function. `pg_catalog` is accepted by callers that
/// route to builtins; it is never a user-function schema.
pub(crate) fn check_function_schema(qualifier: &[String]) -> Result<()> {
    if qualifier.is_empty() || qualifier.iter().map(|s| s.as_str()).eq(["public"]) {
        return Ok(());
    }
    Err(Error::TypeError(format!(
        "schema {:?} does not exist",
        qualifier.join(".")
    )))
}

/// The single identifier of a one-part object name.
fn object_name_single(name: &sast::ObjectName) -> Result<String> {
    if name.0.len() == 1 {
        object_name_last(name)
    } else {
        unsupported(format!("expected a single name, got {name}"))
    }
}

/// Build combined columns for one base table.
fn columns_from_schema(
    schema: &[ColumnDef],
    qualifier: &str,
    underlying: Option<String>,
) -> Vec<CombinedColumn> {
    schema
        .iter()
        .map(|c| CombinedColumn {
            qualifier: qualifier.to_string(),
            underlying: underlying.clone(),
            name: c.name.clone(),
            physical_name: c.name.clone(),
            ty: SqlType::from_column_def(c),
        })
        .collect()
}

/// Whether `name` matches a column name (exact, then case-insensitive
/// for unquoted identifiers).
fn name_matches(col_name: &str, ident: &sast::Ident) -> bool {
    let wanted = norm_ident(ident);
    col_name == wanted || (ident.quote_style.is_none() && col_name.eq_ignore_ascii_case(&wanted))
}

/// Resolve a (possibly qualified) column reference against combined
/// columns. `Ok(None)` = no match; `Err` = ambiguous.
fn resolve_combined(
    columns: &[CombinedColumn],
    qualifier: Option<&str>,
    ident: &sast::Ident,
) -> Result<Option<usize>> {
    match qualifier {
        Some(q) => {
            // Effective qualifier first (alias semantics).
            let eff: Vec<usize> = columns
                .iter()
                .enumerate()
                .filter(|(_, c)| {
                    c.qualifier.eq_ignore_ascii_case(q) && name_matches(&c.name, ident)
                })
                .map(|(i, _)| i)
                .collect();
            if eff.len() == 1 {
                return Ok(Some(eff[0]));
            }
            if eff.len() > 1 {
                return type_error(format!("ambiguous column reference {q}.{}", ident.value));
            }
            // Lenient fallback (Phase 2a accepted any qualifier on a
            // single table): the underlying table name, when it
            // unambiguously identifies one source.
            let und: Vec<usize> = columns
                .iter()
                .enumerate()
                .filter(|(_, c)| {
                    c.underlying
                        .as_deref()
                        .is_some_and(|u| u.eq_ignore_ascii_case(q))
                        && name_matches(&c.name, ident)
                })
                .map(|(i, _)| i)
                .collect();
            match und.len() {
                0 => Ok(None),
                1 => Ok(Some(und[0])),
                _ => type_error(format!("ambiguous column reference {q}.{}", ident.value)),
            }
        }
        None => {
            let hits: Vec<usize> = columns
                .iter()
                .enumerate()
                .filter(|(_, c)| name_matches(&c.name, ident))
                .map(|(i, _)| i)
                .collect();
            match hits.len() {
                0 => Ok(None),
                1 => Ok(Some(hits[0])),
                _ => type_error(format!(
                    "ambiguous column reference {:?} (qualify it with a table alias)",
                    norm_ident(ident)
                )),
            }
        }
    }
}

/// Whether an outer schema contains a column matching this reference
/// (used only to report correlated subqueries as `Unsupported`).
fn outer_has(columns: &[CombinedColumn], qualifier: Option<&str>, ident: &sast::Ident) -> bool {
    matches!(resolve_combined(columns, qualifier, ident), Ok(Some(_)))
}

/// Resolve an identifier against a schema: exact match on the normalized
/// name first, then (for unquoted identifiers) case-insensitive.
#[allow(dead_code)]
fn find_column(schema: &[ColumnDef], ident: &sast::Ident) -> Option<usize> {
    let wanted = norm_ident(ident);
    if let Some(idx) = schema.iter().position(|c| c.name == wanted) {
        return Some(idx);
    }
    if ident.quote_style.is_none() {
        if let Some(idx) = schema
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(&wanted))
        {
            return Some(idx);
        }
    }
    None
}

/// PostgreSQL cast-matrix restrictions that the type-erased runtime
/// cannot see (integer widths and TIME/DATE both travel as `Long` /
/// midnight `Timestamp` scalars): explicit `CAST`/`::` pairs with no
/// PostgreSQL cast are refused here with a `cannot cast type...`
/// error (wire 42846, M3). Internal planner-inserted casts bypass
/// this check.
fn validate_explicit_cast(from: SqlType, target: SqlType, is_literal: bool) -> Result<()> {
    let bad = || type_error(format!("cannot cast type {from} to {target}"));
    match target {
        SqlType::Bool => match from {
            SqlType::Bool | SqlType::Int | SqlType::Text | SqlType::Symbol | SqlType::Null => {
                Ok(())
            }
            // Integer literals are int4-typed in PG cast contexts.
            SqlType::Short | SqlType::Long if is_literal => Ok(()),
            _ => bad(),
        },
        _ if from == SqlType::Bool => match target {
            // PG: bool casts to int4 (1/0) and to text, but NOT to
            // int2/int8/float/real/numeric (42846; oracle-verified).
            SqlType::Bool | SqlType::Int | SqlType::Text | SqlType::Symbol | SqlType::Null => {
                Ok(())
            }
            _ => bad(),
        },
        SqlType::Interval => match from {
            SqlType::Time | SqlType::Interval | SqlType::Text | SqlType::Symbol | SqlType::Null => {
                Ok(())
            }
            _ => bad(),
        },
        _ => {
            if (from == SqlType::Time
                && matches!(
                    target,
                    SqlType::Timestamp | SqlType::TimestampTz | SqlType::Date
                ))
                || (from == SqlType::Date && target == SqlType::Time)
            {
                bad()
            } else {
                Ok(())
            }
        }
    }
}

/// Map a `sqlparser` data type to a [`SqlType`] via its canonical printed
/// form (robust across payload shapes; also covers `Custom` names such as
/// `LONG` or `SYMBOL`, which arrive as user type names).
pub(crate) fn sql_type_from_data_type(dt: &sast::DataType) -> Result<SqlType> {
    let printed = dt.to_string().to_ascii_uppercase();
    // Array types print with trailing `[]` per dimension
    // (`DATE[]`, `TIMESTAMP WITH TIME ZONE[]`,...). One dimension
    // maps to `SqlType::Array` of the element type; multi-dim
    // arrays are refused rather than misread.
    let mut dims = 0usize;
    let mut base = printed.as_str();
    while let Some(stripped) = base.strip_suffix("[]") {
        dims += 1;
        base = stripped;
    }
    if dims > 1 {
        return unsupported(format!("multi-dimensional array type {dt}"));
    }
    // Review N5: an array suffix after a typmod (`VARCHAR(10)[]`,
    // `NUMERIC(10,2)[]`) must not silently drop the element typmod.
    if dims == 1 && base.contains('(') {
        return unsupported(format!(
            "array type {dt} with an element length/precision is not supported"
        ));
    }
    let elem = sql_type_from_printed(base, &dt.to_string())?;
    Ok(if dims == 1 {
        if matches!(elem, SqlType::Array(_)) {
            return unsupported(format!("column type {dt}"));
        }
        SqlType::Array(array_oid_for(elem))
    } else {
        elem
    })
}

fn sql_type_from_printed(printed_up: &str, dt: &str) -> Result<SqlType> {
    let printed = printed_up.to_string();
    // Extract a trailing "(...)" parameter list, e.g. VARCHAR(10) or
    // FLOAT(24): `float(p)` selects real for p in 1..=24 and double
    // precision for p in 25..=53 (PostgreSQL); anything else errors.
    let (head_raw, params) = match printed.find('(') {
        Some(pos) => (
            printed[..pos].trim_end().to_string(),
            printed[pos + 1..].trim_end_matches(')').trim().to_string(),
        ),
        None => (printed, String::new()),
    };
    let head = head_raw;
    let head = head.trim();
    let head = head
        .strip_suffix(" UNSIGNED")
        .or_else(|| head.strip_suffix(" ZEROFILL"))
        .unwrap_or(head)
        .trim();
    // Schema-qualified type names (`pg_catalog.oid`, `pg_catalog.regclass`)
    // resolve by their final component.
    let head = head.rsplit('.').next().unwrap_or(head).trim();
    // Quoted internal type names (`"char"` in pg_dump catalog queries)
    // resolve by their unquoted spelling.
    let head = head
        .strip_prefix('"')
        .and_then(|h| h.strip_suffix('"'))
        .unwrap_or(head);
    Ok(match head {
        "BOOL" | "BOOLEAN" => SqlType::Bool,
        "SMALLINT" | "INT2" | "SMALLSERIAL" | "SERIAL2" => SqlType::Short,
        "INT" | "INTEGER" | "INT4" | "SERIAL" | "SERIAL4" => SqlType::Int,
        "TINYINT" | "MEDIUMINT" | "BIGINT" | "INT8" | "INT16" | "INT32" | "INT64" | "LONG"
        | "SIGNED" | "SIGNEDINTEGER" | "HUGEINT" | "BIGSERIAL" | "SERIAL8" => SqlType::Long,
        "REAL" | "FLOAT4" => SqlType::Real,
        "FLOAT" if !params.is_empty() => {
            let p: i64 = params.parse().map_err(|_| {
                Error::TypeError("precision for type float must be an integer".to_string())
            })?;
            match p {
                1..=24 => SqlType::Real,
                25..=53 => SqlType::Float,
                _ => {
                    return Err(Error::TypeError(
                        "precision for type float must be between 1 and 53".to_string(),
                    ))
                }
            }
        }
        "FLOAT" | "DOUBLE" | "DOUBLE PRECISION" | "FLOAT8" | "FLOAT32" | "FLOAT64" => {
            SqlType::Float
        }
        // The quoted PostgreSQL-internal `"char"` type (OID 18) is a
        // single-byte enum used by catalogs such as `pg_class.relkind`;
        // pg_dump casts relkind literals to it. Values are one-character
        // strings, so representing it as Text keeps comparisons working.
        "\"CHAR\"" => SqlType::Text,
        "CHAR" | "CHARACTER" | "VARCHAR" | "CHARACTER VARYING" | "CHAR VARYING" | "NVARCHAR"
        | "TEXT" | "STRING" | "SYMBOL" | "LONGTEXT" | "MEDIUMTEXT" | "TINYTEXT" | "NAME"
        | "BPCHAR" => SqlType::Text,
        "JSON" => SqlType::Json,
        "JSONB" => SqlType::Jsonb,
        // UUID/GUID is a first-class 16-byte type (KDB-PARITY item 5).
        "UUID" | "GUID" => SqlType::Uuid,
        // TIMETZ is refused rather than silently degraded to TIME
        // with the UTC offset discarded.
        "TIMETZ" | "TIME WITH TIME ZONE" => {
            return Err(Error::Unsupported(
                "type timetz is not supported (it carries a UTC offset this engine cannot store; use TIME or TIMESTAMPTZ instead)".to_string(),
            ))
        }
        "TIME" => SqlType::Time,
        "TIMESTAMPTZ" | "TIMESTAMP WITH TIME ZONE" => SqlType::TimestampTz,
        _ if head.starts_with("INTERVAL") => SqlType::Interval,
        "REGCLASS" | "OID" | "REGPROC" | "REGPROCEDURE" | "REGTYPE" | "REGOPERATOR" | "REGOPER"
        | "REGROLE" | "REGNAMESPACE" | "REGCOLLATION" | "REGCONFIG" | "REGDICTIONARY" | "DATE" => {
            // regclass/oid values behave as Long in catalog queries.
            // DATE is stored as a UTC-midnight timestamp but is a distinct
            // SQL type: day-based arithmetic, `YYYY-MM-DD` output, OID 1082.
            if head == "DATE" {
                SqlType::Date
            } else {
                SqlType::Long
            }
        }
        _ if head == "TIMESTAMP"
            || head.starts_with("TIMESTAMP ")
            || head == "TIMESTAMPTZ"
            || head == "DATETIME"
            || head == "DATETIME64" =>
        {
            SqlType::Timestamp
        }
        _ if head.starts_with("REG") => SqlType::Long,
        "NUMERIC" | "DECIMAL" | "DEC" => {
            // Exact decimal with optional typmod parameters (§5.5):
            // `numeric`, `numeric(p)`, `numeric(p,s)` (s may be
            // negative). PG parameter-validation messages/ranges.
            if params.is_empty() {
                SqlType::Numeric(NUMERIC_UNCONSTRAINED)
            } else {
                let bad_count =
                    || Error::TypeError(format!("invalid type modifier for numeric: {dt}"));
                let mut it = params.split(',');
                let p_text = it.next().ok_or_else(bad_count)?.trim();
                let p: i64 = p_text.parse().map_err(|_| {
                    Error::TypeError(format!(
                        "precision for type numeric must be an integer: {p_text:?}"
                    ))
                })?;
                let s_text = it.next().map(str::trim);
                if it.next().is_some() {
                    return Err(bad_count());
                }
                let s: i64 = match s_text {
                    Some(t) => t.parse().map_err(|_| {
                        Error::TypeError(format!(
                            "scale for type numeric must be an integer: {t:?}"
                        ))
                    })?,
                    None => 0,
                };
                let (Ok(p16), Ok(s16)) = (u16::try_from(p), i16::try_from(s)) else {
                    return Err(Error::TypeError(
                        "NUMERIC precision must be between 1 and 1000".to_string(),
                    ));
                };
                if !(1..=1000).contains(&p16) {
                    return Err(Error::TypeError(
                        "NUMERIC precision must be between 1 and 1000".to_string(),
                    ));
                }
                if !(-1000..=1000).contains(&s16) {
                    return Err(Error::TypeError(
                        "NUMERIC scale must be between -1000 and 1000".to_string(),
                    ));
                }
                debug_assert!(validate_numeric_typmod(p16, s16));
                SqlType::Numeric(encode_numeric_typmod(p16, s16))
            }
        }
        _ => return unsupported(format!("column type {dt}")),
    })
}

/// Whether a `CREATE TABLE` column type is one of the serial pseudo-types
/// (`smallserial`/`serial`/`bigserial` and their `serial2/4/8` aliases).
/// Serial types are ordinary type names to the parser; the expansion into
/// an integer column plus a `NextVal` default happens in `plan_create`
/// (design §10.1).
pub(crate) fn is_serial_type(dt: &sast::DataType) -> bool {
    let printed = dt.to_string().to_ascii_uppercase();
    let head_raw = match printed.find('(') {
        Some(pos) => printed[..pos].trim_end().to_string(),
        None => printed,
    };
    let head = head_raw.trim();
    let head = head
        .strip_suffix(" UNSIGNED")
        .or_else(|| head.strip_suffix(" ZEROFILL"))
        .unwrap_or(head)
        .trim();
    let head = head.rsplit('.').next().unwrap_or(head).trim();
    matches!(
        head,
        "SMALLSERIAL" | "SERIAL2" | "SERIAL" | "SERIAL4" | "BIGSERIAL" | "SERIAL8"
    )
}

/// Stable per-sequence id derived from the table's stable id and the
/// column id (both survive table rename). Unique across tables and columns,
/// so a sequence's identity never depends on the current table name
/// (design §10.2, decision D13).
fn serial_seq_id(table: &str, col_id: u32) -> u64 {
    crate::types::stable_table_id(table)
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(u64::from(col_id))
        .max(1)
}

// ---------------------------------------------------------------------------
// Entry point
// ---------------------------------------------------------------------------

/// Planning context threaded through query planning: CTEs defined so
/// far (in `WITH` order) and the columns of enclosing queries (for
/// correlated-subquery detection).
#[derive(Clone)]
pub(crate) struct PlanCtx {
    /// `(normalized name, body, column aliases)` for CTEs visible here.
    pub ctes: Vec<(String, QueryPlan, Vec<String>)>,
    /// Columns of enclosing queries, innermost last.
    pub outer: Vec<CombinedColumn>,
    /// Shared cursor over pre-parser-extracted time-series clauses,
    /// consumed in textual order as planning proceeds.
    pub ts: SharedTsCursor,
    /// View-expansion depth (recursive-view guard; see
    /// `plan_table_factor`).
    pub view_depth: usize,
    /// User-defined-function inlining depth (recursion guard for
    /// scalar bodies planned over their parameters; incremented
    /// per nested expansion along one call chain, never across
    /// sibling calls).
    pub udf_depth: usize,
}

impl Default for PlanCtx {
    fn default() -> Self {
        PlanCtx {
            ctes: Vec::new(),
            outer: Vec::new(),
            ts: std::sync::Arc::new(std::sync::Mutex::new(TsCursor::empty())),
            view_depth: 0,
            udf_depth: 0,
        }
    }
}

impl PlanCtx {
    fn with_outer(&self, cols: &[CombinedColumn]) -> PlanCtx {
        let mut outer = self.outer.clone();
        outer.extend(cols.iter().cloned());
        PlanCtx {
            ctes: self.ctes.clone(),
            outer,
            ts: std::sync::Arc::clone(&self.ts),
            view_depth: self.view_depth,
            udf_depth: self.udf_depth,
        }
    }

    fn lookup_cte(&self, name: &str) -> Option<(&QueryPlan, &[String])> {
        let key = name.to_ascii_lowercase();
        self.ctes
            .iter()
            .rev()
            .find(|(n, _, _)| n.eq_ignore_ascii_case(&key))
            .map(|(_, q, cols)| (q, cols.as_slice()))
    }
}

/// Assigns pre-parser scope ids to AST `Select` nodes by a
/// hand-written preorder traversal (which enumerates SELECTs in
/// textual order, mirroring the pre-parser's SELECT-token order).
/// sqlparser's `Visitor` derive is unavailable offline (`sqlparser_derive`
/// 0.7 is not in the local registry), so this walks the subset of the
/// AST that can contain a `Select`: statements, queries, FROM clauses
/// and expressions. Exotic subtrees the planner rejects anyway
/// (e.g. JSON_TABLE columns) are only shallowly walked.
struct ScopeAssigner {
    map: HashMap<usize, usize>,
    next: usize,
}

impl ScopeAssigner {
    fn new() -> Self {
        ScopeAssigner {
            map: HashMap::new(),
            next: 0,
        }
    }

    fn statement(&mut self, stmt: &sast::Statement) {
        match stmt {
            sast::Statement::Query(q) => self.query(q),
            sast::Statement::Insert(ins) => {
                if let Some(source) = &ins.source {
                    self.query(source);
                }
            }
            sast::Statement::CreateTable(ct) => {
                if let Some(query) = &ct.query {
                    self.query(query);
                }
            }
            sast::Statement::Explain { statement, .. } => self.statement(statement),
            _ => {}
        }
    }

    fn query(&mut self, q: &sast::Query) {
        if let Some(with) = &q.with {
            for cte in &with.cte_tables {
                self.query(&cte.query);
            }
        }
        self.set_expr(&q.body);
        if let Some(order_by) = &q.order_by {
            self.order_by(order_by);
        }
        if let Some(limit_clause) = &q.limit_clause {
            match limit_clause {
                sast::LimitClause::LimitOffset {
                    limit,
                    offset,
                    limit_by,
                } => {
                    if let Some(limit) = limit {
                        self.expr(limit);
                    }
                    if let Some(offset) = offset {
                        self.expr(&offset.value);
                    }
                    for e in limit_by {
                        self.expr(e);
                    }
                }
                sast::LimitClause::OffsetCommaLimit { offset, limit } => {
                    self.expr(offset);
                    self.expr(limit);
                }
            }
        }
        if let Some(fetch) = &q.fetch {
            if let Some(quantity) = &fetch.quantity {
                self.expr(quantity);
            }
        }
        if let Some(settings) = &q.settings {
            for setting in settings {
                self.expr(&setting.value);
            }
        }
    }

    fn set_expr(&mut self, body: &sast::SetExpr) {
        match body {
            sast::SetExpr::Select(select) => self.select(select),
            sast::SetExpr::Query(q) => self.query(q),
            sast::SetExpr::SetOperation { left, right, .. } => {
                self.set_expr(left);
                self.set_expr(right);
            }
            sast::SetExpr::Values(values) => {
                for row in &values.rows {
                    for e in row.iter() {
                        self.expr(e);
                    }
                }
            }
            sast::SetExpr::Insert(_)
            | sast::SetExpr::Update(_)
            | sast::SetExpr::Delete(_)
            | sast::SetExpr::Merge(_) => {
                // Nested DML statements inside a set expression: the
                // planner rejects these; walk what we can.
                if let sast::SetExpr::Insert(inner) = body {
                    self.statement(inner);
                }
            }
            sast::SetExpr::Table(_) => {}
        }
    }

    fn select(&mut self, select: &sast::Select) {
        self.map
            .insert(select as *const sast::Select as usize, self.next);
        self.next += 1;

        let projection = |this: &mut Self| {
            for item in &select.projection {
                this.select_item(item);
            }
        };
        let from = |this: &mut Self| {
            for twj in &select.from {
                this.table_with_joins(twj);
            }
        };
        if select.flavor == sast::SelectFlavor::Standard {
            projection(self);
            from(self);
        } else {
            // FROM-first syntax: FROM precedes the projection textually.
            from(self);
            projection(self);
        }

        for lv in &select.lateral_views {
            self.expr(&lv.lateral_view);
        }
        if let Some(prewhere) = &select.prewhere {
            self.expr(prewhere);
        }
        if let Some(selection) = &select.selection {
            self.expr(selection);
        }
        for clause in &select.connect_by {
            match clause {
                sast::ConnectByKind::ConnectBy { relationships, .. } => {
                    for e in relationships {
                        self.expr(e);
                    }
                }
                sast::ConnectByKind::StartWith { condition, .. } => self.expr(condition),
            }
        }
        match &select.group_by {
            sast::GroupByExpr::Expressions(exprs, _) => {
                for e in exprs {
                    self.expr(e);
                }
            }
            sast::GroupByExpr::All(_) => {}
        }
        for e in &select.cluster_by {
            self.expr(e);
        }
        for e in &select.distribute_by {
            self.expr(e);
        }
        for ob in &select.sort_by {
            self.order_by_expr(ob);
        }
        if let Some(having) = &select.having {
            self.expr(having);
        }
        let named_windows = |this: &mut Self| {
            for def in &select.named_window {
                if let sast::NamedWindowExpr::WindowSpec(spec) = &def.1 {
                    this.window_spec(spec);
                }
            }
        };
        let qualify = |this: &mut Self| {
            if let Some(qualify) = &select.qualify {
                this.expr(qualify);
            }
        };
        if select.window_before_qualify {
            named_windows(self);
            qualify(self);
        } else {
            qualify(self);
            named_windows(self);
        }
    }

    fn select_item(&mut self, item: &sast::SelectItem) {
        match item {
            sast::SelectItem::UnnamedExpr(e) => self.expr(e),
            sast::SelectItem::ExprWithAlias { expr, .. } => self.expr(expr),
            sast::SelectItem::ExprWithAliases { expr, .. } => self.expr(expr),
            sast::SelectItem::QualifiedWildcard(_, opts) | sast::SelectItem::Wildcard(opts) => {
                self.wildcard_options(opts)
            }
        }
    }

    fn wildcard_options(&mut self, opts: &sast::WildcardAdditionalOptions) {
        if let Some(replace) = &opts.opt_replace {
            for item in &replace.items {
                self.expr(&item.expr);
            }
        }
        if let Some(ilike) = &opts.opt_ilike {
            let _ = ilike;
        }
    }

    fn order_by(&mut self, order_by: &sast::OrderBy) {
        if let sast::OrderByKind::Expressions(exprs) = &order_by.kind {
            for e in exprs {
                self.order_by_expr(e);
            }
        }
        if let Some(interpolate) = &order_by.interpolate {
            if let Some(exprs) = &interpolate.exprs {
                for e in exprs {
                    if let Some(expr) = &e.expr {
                        self.expr(expr);
                    }
                }
            }
        }
    }

    fn order_by_expr(&mut self, ob: &sast::OrderByExpr) {
        self.expr(&ob.expr);
    }

    fn table_with_joins(&mut self, twj: &sast::TableWithJoins) {
        self.table_factor(&twj.relation);
        for join in &twj.joins {
            self.table_factor(&join.relation);
            match &join.join_operator {
                sast::JoinOperator::AsOf {
                    match_condition,
                    constraint,
                } => {
                    self.expr(match_condition);
                    self.join_constraint(constraint);
                }
                other => self.join_operator_constraint(other),
            }
        }
    }

    fn join_operator_constraint(&mut self, op: &sast::JoinOperator) {
        use sast::JoinOperator as J;
        let constraint = match op {
            J::Join(c)
            | J::Inner(c)
            | J::Left(c)
            | J::LeftOuter(c)
            | J::Right(c)
            | J::RightOuter(c)
            | J::FullOuter(c)
            | J::CrossJoin(c)
            | J::Semi(c)
            | J::LeftSemi(c)
            | J::RightSemi(c)
            | J::Anti(c)
            | J::LeftAnti(c)
            | J::RightAnti(c) => Some(c),
            _ => None,
        };
        if let Some(c) = constraint {
            self.join_constraint(c);
        }
    }

    fn join_constraint(&mut self, constraint: &sast::JoinConstraint) {
        if let sast::JoinConstraint::On(e) = constraint {
            self.expr(e);
        }
    }

    fn table_factor(&mut self, factor: &sast::TableFactor) {
        use sast::TableFactor as TF;
        match factor {
            TF::Table {
                args, with_hints, ..
            } => {
                if let Some(args) = args {
                    for arg in &args.args {
                        self.function_arg(arg);
                    }
                    if let Some(settings) = &args.settings {
                        for setting in settings {
                            self.expr(&setting.value);
                        }
                    }
                }
                for e in with_hints {
                    self.expr(e);
                }
            }
            TF::Derived { subquery, .. } => self.query(subquery),
            TF::TableFunction { expr, .. } => self.expr(expr),
            TF::Function { args, .. } => {
                for arg in args {
                    self.function_arg(arg);
                }
            }
            TF::UNNEST { array_exprs, .. } => {
                for e in array_exprs {
                    self.expr(e);
                }
            }
            TF::JsonTable { json_expr, .. } => self.expr(json_expr),
            TF::OpenJsonTable { json_expr, .. } => self.expr(json_expr),
            TF::NestedJoin {
                table_with_joins, ..
            } => self.table_with_joins(table_with_joins),
            TF::Pivot {
                table,
                aggregate_functions,
                value_column,
                value_source,
                default_on_null,
                ..
            } => {
                self.table_factor(table);
                for agg in aggregate_functions {
                    self.expr(&agg.expr);
                }
                for e in value_column {
                    self.expr(e);
                }
                match value_source {
                    sast::PivotValueSource::List(items) => {
                        for item in items {
                            self.expr(&item.expr);
                        }
                    }
                    sast::PivotValueSource::Any(order_bys) => {
                        for ob in order_bys {
                            self.order_by_expr(ob);
                        }
                    }
                    sast::PivotValueSource::Subquery(q) => self.query(q),
                }
                if let Some(e) = default_on_null {
                    self.expr(e);
                }
            }
            TF::Unpivot {
                table,
                value,
                columns,
                ..
            } => {
                self.table_factor(table);
                self.expr(value);
                for col in columns {
                    self.expr(&col.expr);
                }
            }
            TF::UnpivotExpr { expression, .. } => self.expr(expression),
            TF::MatchRecognize {
                table,
                partition_by,
                order_by,
                measures,
                symbols,
                ..
            } => {
                self.table_factor(table);
                for e in partition_by {
                    self.expr(e);
                }
                for ob in order_by {
                    self.order_by_expr(ob);
                }
                for measure in measures {
                    self.expr(&measure.expr);
                }
                for symbol in symbols {
                    self.expr(&symbol.definition);
                }
            }
            TF::XmlTable { row_expression, .. } => self.expr(row_expression),
            TF::SemanticView {
                dimensions,
                metrics,
                facts,
                where_clause,
                ..
            } => {
                for e in dimensions {
                    self.expr(e);
                }
                for e in metrics {
                    self.expr(e);
                }
                for e in facts {
                    self.expr(e);
                }
                if let Some(e) = where_clause {
                    self.expr(e);
                }
            }
        }
    }

    fn window_spec(&mut self, spec: &sast::WindowSpec) {
        for e in &spec.partition_by {
            self.expr(e);
        }
        for ob in &spec.order_by {
            self.order_by_expr(ob);
        }
        if let Some(frame) = &spec.window_frame {
            self.frame_bound(&frame.start_bound);
            if let Some(end) = &frame.end_bound {
                self.frame_bound(end);
            }
        }
    }

    fn frame_bound(&mut self, bound: &sast::WindowFrameBound) {
        match bound {
            sast::WindowFrameBound::Preceding(Some(e))
            | sast::WindowFrameBound::Following(Some(e)) => self.expr(e),
            _ => {}
        }
    }

    fn function(&mut self, func: &sast::Function) {
        self.function_arguments(&func.parameters);
        self.function_arguments(&func.args);
        for ob in &func.within_group {
            self.order_by_expr(ob);
        }
        if let Some(filter) = &func.filter {
            self.expr(filter);
        }
        if let Some(sast::WindowType::WindowSpec(spec)) = &func.over {
            self.window_spec(spec);
        }
    }

    fn function_arguments(&mut self, args: &sast::FunctionArguments) {
        match args {
            sast::FunctionArguments::Subquery(q) => self.query(q),
            sast::FunctionArguments::List(list) => {
                for arg in &list.args {
                    self.function_arg(arg);
                }
                for clause in &list.clauses {
                    self.function_argument_clause(clause);
                }
            }
            sast::FunctionArguments::None => {}
        }
    }

    fn function_argument_clause(&mut self, clause: &sast::FunctionArgumentClause) {
        use sast::FunctionArgumentClause as C;
        match clause {
            C::Where(e) | C::Limit(e) => self.expr(e),
            C::OrderBy(obs) => {
                for ob in obs {
                    self.order_by_expr(ob);
                }
            }
            C::OnOverflow(sast::ListAggOnOverflow::Truncate {
                filler: Some(e), ..
            }) => self.expr(e),
            C::Having(bound) => self.expr(&bound.1),
            _ => {}
        }
    }

    fn function_arg(&mut self, arg: &sast::FunctionArg) {
        use sast::FunctionArg as FA;
        match arg {
            FA::Named { arg, .. } => self.function_arg_expr(arg),
            FA::ExprNamed { name, arg, .. } => {
                self.expr(name);
                self.function_arg_expr(arg);
            }
            FA::Unnamed(arg) => self.function_arg_expr(arg),
        }
    }

    fn function_arg_expr(&mut self, arg: &sast::FunctionArgExpr) {
        if let sast::FunctionArgExpr::Expr(e) = arg {
            self.expr(e);
        }
    }

    fn expr(&mut self, expr: &sast::Expr) {
        use sast::Expr as E;
        match expr {
            E::Identifier(_)
            | E::CompoundIdentifier(_)
            | E::Value(_)
            | E::TypedString(_)
            | E::Interval(_)
            | E::Wildcard(_)
            | E::QualifiedWildcard(_, _)
            | E::MatchAgainst { .. } => {}
            E::CompoundFieldAccess { root, access_chain } => {
                self.expr(root);
                for access in access_chain {
                    match access {
                        sast::AccessExpr::Dot(e) => self.expr(e),
                        sast::AccessExpr::Subscript(sast::Subscript::Index { index }) => {
                            self.expr(index)
                        }
                        sast::AccessExpr::Subscript(sast::Subscript::Slice {
                            lower_bound,
                            upper_bound,
                            stride,
                        }) => {
                            if let Some(start) = lower_bound {
                                self.expr(start);
                            }
                            if let Some(end) = upper_bound {
                                self.expr(end);
                            }
                            if let Some(stride) = stride {
                                self.expr(stride);
                            }
                        }
                    }
                }
            }
            E::JsonAccess { value, .. } => self.expr(value),
            E::IsFalse(e)
            | E::IsNotFalse(e)
            | E::IsTrue(e)
            | E::IsNotTrue(e)
            | E::IsNull(e)
            | E::IsNotNull(e)
            | E::IsUnknown(e)
            | E::IsNotUnknown(e)
            | E::Nested(e)
            | E::OuterJoin(e)
            | E::Prior(e) => self.expr(e),
            E::IsDistinctFrom(a, b) | E::IsNotDistinctFrom(a, b) => {
                self.expr(a);
                self.expr(b);
            }
            E::IsJson { expr, .. } | E::IsNormalized { expr, .. } => self.expr(expr),
            E::In { expr, target, .. } => {
                self.expr(expr);
                match target {
                    sast::InTarget::List(list) => {
                        for e in list {
                            self.expr(e);
                        }
                    }
                    sast::InTarget::Subquery(q) => self.query(q),
                    sast::InTarget::Unnest(e) => self.expr(e),
                    sast::InTarget::Table { args, .. } => {
                        if let Some(args) = args {
                            for arg in args {
                                self.function_arg(arg);
                            }
                        }
                    }
                }
            }
            E::Between {
                expr, low, high, ..
            } => {
                self.expr(expr);
                self.expr(low);
                self.expr(high);
            }
            E::BinaryOp { left, right, .. } => {
                self.expr(left);
                self.expr(right);
            }
            E::Like {
                expr,
                pattern,
                escape_char,
                ..
            }
            | E::ILike {
                expr,
                pattern,
                escape_char,
                ..
            }
            | E::SimilarTo {
                expr,
                pattern,
                escape_char,
                ..
            } => {
                self.expr(expr);
                self.expr(pattern);
                if let Some(escape) = escape_char {
                    self.expr(escape);
                }
            }
            E::RLike { expr, pattern, .. } => {
                self.expr(expr);
                self.expr(pattern);
            }
            E::AnyOp { left, right, .. } | E::AllOp { left, right, .. } => {
                self.expr(left);
                self.expr(right);
            }
            E::UnaryOp { expr, .. } => self.expr(expr),
            E::Convert { expr, styles, .. } => {
                self.expr(expr);
                for e in styles {
                    self.expr(e);
                }
            }
            E::Cast { expr, .. } => self.expr(expr),
            E::AtTimeZone {
                timestamp,
                time_zone,
                ..
            } => {
                self.expr(timestamp);
                self.expr(time_zone);
            }
            E::Extract { expr, .. } | E::Ceil { expr, .. } | E::Floor { expr, .. } => {
                self.expr(expr)
            }
            E::Position { expr, r#in, .. } => {
                self.expr(expr);
                self.expr(r#in);
            }
            E::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                self.expr(expr);
                if let Some(e) = substring_from {
                    self.expr(e);
                }
                if let Some(e) = substring_for {
                    self.expr(e);
                }
            }
            E::Trim {
                trim_what,
                expr,
                trim_characters,
                ..
            } => {
                if let Some(e) = trim_what {
                    self.expr(e);
                }
                self.expr(expr);
                if let Some(chars) = trim_characters {
                    for e in chars {
                        self.expr(e);
                    }
                }
            }
            E::Overlay {
                expr,
                overlay_what,
                overlay_from,
                overlay_for,
            } => {
                self.expr(expr);
                self.expr(overlay_what);
                self.expr(overlay_from);
                if let Some(e) = overlay_for {
                    self.expr(e);
                }
            }
            E::Collate { expr, .. } => self.expr(expr),
            E::Prefixed { value, .. } => self.expr(value),
            E::Function(func) => self.function(func),
            E::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                if let Some(e) = operand {
                    self.expr(e);
                }
                for when in conditions {
                    self.expr(&when.condition);
                    self.expr(&when.result);
                }
                if let Some(e) = else_result {
                    self.expr(e);
                }
            }
            E::Exists { subquery, .. } => self.query(subquery),
            E::Subquery(q) => self.query(q),
            E::GroupingSets(groups) | E::Cube(groups) | E::Rollup(groups) => {
                for group in groups {
                    for e in group {
                        self.expr(e);
                    }
                }
            }
            E::Tuple(exprs) | E::Struct { values: exprs, .. } => {
                for e in exprs {
                    self.expr(e);
                }
            }
            E::Named { expr, .. } => self.expr(expr),
            E::Dictionary(fields) => {
                for field in fields {
                    self.expr(&field.value);
                }
            }
            E::Map(map) => {
                for entry in &map.entries {
                    self.expr(&entry.key);
                    self.expr(&entry.value);
                }
            }
            E::Array(array) => {
                for e in &array.elem {
                    self.expr(e);
                }
            }
            E::Lambda(lambda) => self.expr(&lambda.body),
            E::MemberOf(member) => {
                self.expr(&member.value);
                self.expr(&member.array);
            }
        }
    }
}

/// Plan one parsed statement against the engine catalog. `ts` is the
/// shared cursor over pre-parser-extracted time-series clauses.
pub fn plan_statement(
    engine: &crate::Engine,
    stmt: &sast::Statement,
    ts: SharedTsCursor,
) -> Result<LogicalPlan> {
    // Map AST Select nodes to pre-parser scope ids (textual order).
    {
        let mut assigner = ScopeAssigner::new();
        assigner.statement(stmt);
        super::ts_syntax::lock_cursor(&ts).set_scope_map(assigner.map);
    }
    let base_ctx = PlanCtx {
        ctes: Vec::new(),
        outer: Vec::new(),
        ts,
        view_depth: 0,
        udf_depth: 0,
    };
    match stmt {
        sast::Statement::Query(query) => Ok(LogicalPlan::Select(Box::new(plan_query(
            engine, query, &base_ctx,
        )?))),
        sast::Statement::CreateTable(ct) => plan_create(engine, ct, &base_ctx),
        sast::Statement::Truncate(tr) => plan_truncate(tr),
        sast::Statement::CreateView(cv) => plan_create_view(engine, cv, &base_ctx),
        sast::Statement::CreateFunction(cf) => plan_create_function(engine, cf, &base_ctx),
        sast::Statement::CreateIndex(ci) => plan_create_index(engine, ci),
        sast::Statement::DropFunction(df) => plan_drop_function(df),
        sast::Statement::AlterTable(at) => plan_alter_statement(engine, at, &base_ctx.ts),
        sast::Statement::Insert(ins) => plan_insert(engine, ins, &base_ctx),
        sast::Statement::Delete(del) => plan_delete(engine, del, &base_ctx),
        sast::Statement::Update(upd) => plan_update(engine, upd, &base_ctx),
        sast::Statement::Drop {
            object_type,
            if_exists,
            names,
            purge,
            temporary,
            cascade,
            ..
        } => {
            if *purge || *temporary {
                return unsupported("DROP ... PURGE/TEMPORARY");
            }
            let mut obj_names = Vec::with_capacity(names.len());
            for name in names {
                obj_names.push(object_name_last(name)?);
            }
            match object_type {
                sast::ObjectType::Table => Ok(LogicalPlan::Drop {
                    names: obj_names,
                    if_exists: *if_exists,
                    cascade: *cascade,
                }),
                sast::ObjectType::View => Ok(LogicalPlan::DropView {
                    names: obj_names,
                    if_exists: *if_exists,
                }),
                sast::ObjectType::MaterializedView => Ok(LogicalPlan::DropMatView {
                    names: obj_names,
                    if_exists: *if_exists,
                    cascade: *cascade,
                }),
                sast::ObjectType::Index => Ok(LogicalPlan::DropIndex {
                    names: obj_names,
                    if_exists: *if_exists,
                }),
                _ => unsupported("DROP of non-table/view objects"),
            }
        }
        sast::Statement::Explain {
            analyze,
            query_plan,
            estimate,
            statement,
            format,
            options,
            ..
        } => {
            if *query_plan {
                return unsupported("EXPLAIN QUERY PLAN");
            }
            if *estimate {
                return unsupported("EXPLAIN ESTIMATE");
            }
            let mut json_flag = false;
            if let Some(f) = format {
                let fmt = match f {
                    sast::AnalyzeFormatKind::Keyword(x)
                    | sast::AnalyzeFormatKind::Assignment(x) => *x,
                };
                match fmt {
                    sast::AnalyzeFormat::TEXT => {}
                    sast::AnalyzeFormat::JSON => json_flag = true,
                    other => {
                        return unsupported(format!(
                        "EXPLAIN FORMAT {other} (only FORMAT TEXT and FORMAT JSON are supported)"
                    ))
                    }
                }
            }
            let mut analyze_flag = *analyze;
            if let Some(opts) = options {
                for o in opts {
                    let name = o.name.value.to_ascii_lowercase();
                    let arg_text = o.arg.as_ref().map(|a| a.to_string());
                    let arg_is_false = arg_text.as_deref().is_some_and(|t| {
                        let t = t.trim().trim_matches('"').to_ascii_lowercase();
                        matches!(t.as_str(), "false" | "off" | "0" | "no")
                    });
                    match name.as_str() {
                        "analyze" => analyze_flag = !arg_is_false,
                        "verbose" | "costs" | "buffers" | "settings" | "summary" | "wal"
                        | "serialize" | "parallel" => {}
                        "format" => {
                            let fmt = arg_text
                                .as_deref()
                                .unwrap_or_default()
                                .trim()
                                .trim_matches(|c| c == '"' || c == '\'')
                                .to_ascii_lowercase();
                            match fmt.as_str() {
                                "text" => {}
                                "json" => json_flag = true,
                                _ => {
                                    return unsupported(format!(
                                        "EXPLAIN FORMAT {fmt} (only FORMAT TEXT and FORMAT JSON are supported)"
                                    ));
                                }
                            }
                        }
                        other => return unsupported(format!("EXPLAIN option {other}")),
                    }
                }
            }
            let inner = plan_statement(engine, statement, base_ctx.ts.clone())?;
            Ok(LogicalPlan::Explain {
                inner: Box::new(inner),
                analyze: analyze_flag,
                json: json_flag,
            })
        }
        sast::Statement::RefreshMaterializedView(r) => {
            Ok(LogicalPlan::RefreshMatView {
                name: object_name_last(&r.name)?,
                // CONCURRENTLY is accepted: the atomic publish swap
                // already gives readers the old contents throughout
                // (stronger than PostgreSQL's unique-index rule).
                with_no_data: r.with_data == Some(false),
            })
        }
        sast::Statement::AlterView(av) => {
            if av.materialized {
                match &av.operation {
                    sast::AlterViewOperation::RenameTo { new_name } => {
                        Ok(LogicalPlan::RenameMatView {
                            old: object_name_last(&av.name)?,
                            new: object_name_last(new_name)?,
                        })
                    }
                    _ => unsupported("ALTER MATERIALIZED VIEW operations other than RENAME TO"),
                }
            } else {
                unsupported("ALTER VIEW")
            }
        }
        other => unsupported(format!("statement starting {other}")),
    }
}

// ---------------------------------------------------------------------------
// CREATE TABLE / INSERT planning
// ---------------------------------------------------------------------------

/// Validate a numeric column's typmod (design §4.1 / §5.5). Since
/// task N6 every legal PostgreSQL typmod is accepted: precision ≤ 38
/// uses the fixed coefficient tiers, while p > 38 and unconstrained
/// numeric use the variable offset-pair tier. Out-of-range typmods
/// (p > 1000, |s| > 1000) are rejected as `InvalidColumnType`.
fn checked_numeric_typmod(ty: ColumnType, typmod: i32) -> Result<i32> {
    if ty == ColumnType::Numeric && typmod != NUMERIC_UNCONSTRAINED {
        let p = numeric_precision(typmod)
            .ok_or_else(|| Error::InvalidColumnType("numeric typmod is malformed".to_string()))?;
        let s = numeric_scale(typmod);
        if !validate_numeric_typmod(p, s) {
            return Err(Error::InvalidColumnType(format!(
                "numeric({p},{s}) precision must be 1..1000 and scale -1000..1000"
            )));
        }
    }
    Ok(if ty == ColumnType::Numeric {
        typmod
    } else if ty == ColumnType::Timestamp
        && matches!(
            typmod,
            crate::types::DATE_TYPMOD
                | crate::types::TIME_TYPMOD
                | crate::types::TIMESTAMPTZ_TYPMOD
        )
    {
        // DATE/TIME/TIMESTAMPTZ are TIMESTAMPs on disk; the marker is
        // their persisted SQL type, not a numeric typmod.
        typmod
    } else {
        NUMERIC_UNCONSTRAINED
    })
}

/// Declared Symbol-column typmod marker for a CREATE/ALTER column
/// definition. Returns `None` for legacy SYMBOL
/// columns and non-Symbol types.
fn declared_symbol_typmod(dt: &sast::DataType) -> Option<i32> {
    use crate::types::*;
    let printed = dt.to_string().to_ascii_uppercase();
    let trimmed = printed.trim();
    if let Ok(SqlType::Array(oid)) = sql_type_from_data_type(dt) {
        return Some(symbol_array_typmod(oid));
    }
    let (head_raw, params) = match trimmed.find('(') {
        Some(i) => (trimmed[..i].trim(), Some(trimmed[i..].trim())),
        None => (trimmed, None),
    };
    let head = head_raw.rsplit('.').next().unwrap_or(head_raw).trim();
    let length = || -> Option<u32> {
        let p = params?;
        if !p.starts_with('(') || !p.ends_with(')') {
            return None;
        }
        p[1..p.len() - 1].trim().parse::<u32>().ok()
    };
    match (head, params.is_some()) {
        ("TEXT", false) => Some(SYMBOL_TEXT_TYPMOD),
        ("JSON", false) => Some(SYMBOL_JSON_TYPMOD),
        ("JSONB", false) => Some(SYMBOL_JSONB_TYPMOD),
        ("NAME", false) => Some(SYMBOL_NAME_TYPMOD),
        ("INT2VECTOR", false) => Some(SYMBOL_INT2VECTOR_TYPMOD),
        ("OIDVECTOR", false) => Some(SYMBOL_OIDVECTOR_TYPMOD),
        ("VARCHAR" | "CHARACTER VARYING" | "CHAR VARYING", false) => Some(SYMBOL_VARCHAR_TYPMOD),
        ("VARCHAR" | "CHARACTER VARYING" | "CHAR VARYING", true) => {
            Some(symbol_varchar_typmod(length()?))
        }
        ("CHAR" | "CHARACTER" | "BPCHAR", false) => Some(SYMBOL_BPCHAR_TYPMOD),
        ("CHAR" | "CHARACTER" | "BPCHAR", true) => Some(symbol_bpchar_typmod(length()?)),
        _ => None,
    }
}

/// Bare column identifiers of a PRIMARY KEY / UNIQUE constraint
/// column list, normalized. Qualified or expression columns keep the
/// historical clear refusal (0A000).
fn constraint_index_columns(cols: &[sast::IndexColumn], what: &str) -> Result<Vec<String>> {
    let mut out = Vec::with_capacity(cols.len());
    for ic in cols {
        match &ic.column.expr {
            AstExpr::Identifier(id) => out.push(norm_ident(id)),
            AstExpr::CompoundIdentifier(_) => {
                return unsupported(format!("qualified column names in {what} constraint"));
            }
            _ => {
                return unsupported(format!("non-identifier expressions in {what} constraint"));
            }
        }
    }
    Ok(out)
}

/// Split a UNIQUE constraint (table- or column-level) into its
/// optional explicit name and column list, refusing the modifiers
/// the storage model cannot honour with a clear 0A000: NULLS NOT
/// DISTINCT (unique enforcement is NULLS DISTINCT), INCLUDE,
/// DEFERRABLE characteristics, index options, and non-btree index
/// methods.
fn unique_constraint_parts(uq: &sast::UniqueConstraint) -> Result<(Option<String>, Vec<String>)> {
    if matches!(uq.nulls_distinct, sast::NullsDistinctOption::NotDistinct) {
        return unsupported(
            "UNIQUE NULLS NOT DISTINCT is not supported (unique constraints treat NULLs as distinct)",
        );
    }
    if !uq.include.is_empty() || !uq.index_options.is_empty() {
        return unsupported("UNIQUE INCLUDE/index options in CREATE TABLE are not supported");
    }
    if uq.characteristics.is_some() {
        return unsupported("DEFERRABLE UNIQUE constraints in CREATE TABLE are not supported");
    }
    if matches!(uq.index_type, Some(ref t) if *t != sast::IndexType::BTree) {
        return unsupported("UNIQUE with a non-btree index method is not supported");
    }
    let name = uq
        .name
        .clone()
        .or_else(|| uq.index_name.clone())
        .map(|i| norm_ident(&i));
    let cols = constraint_index_columns(&uq.columns, "UNIQUE")?;
    Ok((name, cols))
}

fn plan_create(
    engine: &crate::Engine,
    ct: &sast::CreateTable,
    ctx: &PlanCtx,
) -> Result<LogicalPlan> {
    if ct.temporary {
        return unsupported("CREATE TEMPORARY TABLE");
    }
    let ts = &ctx.ts;
    let name = object_name_last(&ct.name)?;
    // CREATE TABLE AS (CTAS): schema derived from the query at
    // execution. An explicit parenthesised column list renames the
    // outputs; table constraints (incl. PRIMARY KEY) are not
    // supported on the AS form.
    if let Some(query) = &ct.query {
        if !ct.constraints.is_empty() {
            return unsupported("table constraints in CREATE TABLE AS");
        }
        let explicit_columns = if ct.columns.is_empty() {
            None
        } else {
            let mut cols = Vec::with_capacity(ct.columns.len());
            for col in &ct.columns {
                if !col.options.is_empty() {
                    return unsupported("column options in CREATE TABLE AS column list");
                }
                cols.push(norm_ident(&col.name));
            }
            Some(cols)
        };
        let cluster_by = super::ts_syntax::lock_cursor(ts).pop_cluster_by();
        return Ok(LogicalPlan::CreateTableAs {
            name,
            if_not_exists: ct.if_not_exists,
            or_replace: ct.or_replace,
            cluster_by,
            explicit_columns,
            query: Box::new(plan_query(engine, query, ctx)?),
        });
    }
    // Table-level constraints: exactly one PRIMARY KEY (…) is
    // supported (keyed tables), any number of CHECK constraints,
    // and any number of UNIQUE constraints (enforced through the
    // secondary unique-index machinery under the constraint name).
    // FOREIGN KEY / REFERENCES are refused with 0A000 (never
    // silently accepted); every other form keeps a clear 0A000.
    let mut table_level_pk: Vec<String> = Vec::new();
    let mut table_level_pk_name: Option<String> = None;
    let mut table_checks: Vec<(Option<String>, AstExpr)> = Vec::new();
    let mut table_uniques: Vec<(Option<String>, Vec<String>)> = Vec::new();
    for constraint in &ct.constraints {
        match constraint {
            sast::TableConstraint::Check(cc) => {
                if cc.no_inherit {
                    return unsupported("CHECK ... NO INHERIT is not supported");
                }
                table_checks.push((cc.name.clone().map(|i| norm_ident(&i)), (*cc.expr).clone()));
            }
            sast::TableConstraint::ForeignKey(_) => {
                return Err(Error::Unsupported(
                    "FOREIGN KEY constraints are not supported yet (refused with 0A000 instead of silently accepted)"
                        .to_string(),
                ));
            }
            sast::TableConstraint::Unique(uq) => {
                let (cname, cols) = unique_constraint_parts(uq)?;
                table_uniques.push((cname, cols));
            }
            sast::TableConstraint::PrimaryKey(pk) => {
                if !pk.include.is_empty() || !pk.index_options.is_empty() {
                    return unsupported("PRIMARY KEY INCLUDE/index options in CREATE TABLE");
                }
                if pk.index_name.is_some()
                    || matches!(pk.index_type, Some(ref t) if *t != sast::IndexType::BTree)
                {
                    return unsupported(
                        "PRIMARY KEY index name/method in CREATE TABLE is not supported",
                    );
                }
                if pk.characteristics.is_some() {
                    return unsupported(
                        "DEFERRABLE PRIMARY KEY constraints in CREATE TABLE are not supported",
                    );
                }
                if !table_level_pk.is_empty() {
                    return type_error("multiple primary keys specified for table");
                }
                table_level_pk_name = pk.name.clone().map(|i| norm_ident(&i));
                table_level_pk = constraint_index_columns(&pk.columns, "PRIMARY KEY")?;
                if table_level_pk.is_empty() {
                    return type_error("PRIMARY KEY constraint has no columns");
                }
            }
            _ => return unsupported("table constraints in CREATE TABLE"),
        }
    }
    let mut schema = Vec::with_capacity(ct.columns.len());
    // PRIMARY KEY detection: column-level `PRIMARY KEY` options plus
    // the table-level constraint above. NOT NULL / NULL, DEFAULT,
    // CHECK and GENERATED... STORED are recorded into the
    // enforcement state (see `catalog_meta`); REFERENCES / FOREIGN
    // KEY are refused with 0A000; every other column option keeps
    // the historical refusal.
    let mut column_level_pk: Vec<String> = Vec::new();
    let mut column_level_pk_name: Option<String> = None;
    let mut column_uniques: Vec<(Option<String>, Vec<String>)> = Vec::new();
    let mut pending_not_null: Vec<bool> = Vec::with_capacity(ct.columns.len());
    let mut pending_expr_default: Vec<Option<String>> = Vec::with_capacity(ct.columns.len());
    let mut pending_checks: Vec<Vec<(Option<String>, AstExpr)>> =
        Vec::with_capacity(ct.columns.len());
    let mut pending_generated: Vec<Option<AstExpr>> = Vec::with_capacity(ct.columns.len());
    let dict = engine.symbol_snapshot();
    let now_ns = wall_now_ns();
    for col in &ct.columns {
        let mut col_not_null = false;
        let mut col_default_expr: Option<AstExpr> = None;
        let mut col_checks: Vec<(Option<String>, AstExpr)> = Vec::new();
        let mut col_generated: Option<AstExpr> = None;
        for opt in &col.options {
            match &opt.option {
                sast::ColumnOption::PrimaryKey(pk) => {
                    column_level_pk.push(norm_ident(&col.name));
                    if let Some(n) = &opt.name {
                        column_level_pk_name = Some(norm_ident(n));
                    } else if column_level_pk_name.is_none() {
                        column_level_pk_name = pk.name.clone().map(|i| norm_ident(&i));
                    }
                }
                sast::ColumnOption::Unique(uq) => {
                    let (cname, cols) = unique_constraint_parts(uq)?;
                    if !cols.is_empty() && cols.len() != 1 {
                        return unsupported(
                            "column-level UNIQUE with a column list is not supported",
                        );
                    }
                    let cname = cname.or_else(|| opt.name.clone().map(|i| norm_ident(&i)));
                    column_uniques.push((cname, vec![norm_ident(&col.name)]));
                }
                sast::ColumnOption::Null => {}
                sast::ColumnOption::NotNull => col_not_null = true,
                sast::ColumnOption::Default(expr) => {
                    if col_default_expr.is_some() {
                        return Err(Error::Parse("duplicate DEFAULT clause".to_string()));
                    }
                    col_default_expr = Some(expr.clone());
                }
                sast::ColumnOption::Check(cc) => {
                    if cc.no_inherit {
                        return unsupported("CHECK ... NO INHERIT is not supported");
                    }
                    let cname = opt
                        .name
                        .clone()
                        .or_else(|| cc.name.clone())
                        .map(|i| norm_ident(&i));
                    col_checks.push((cname, (*cc.expr).clone()));
                }
                sast::ColumnOption::Generated {
                    generation_expr: Some(expr),
                    generation_expr_mode,
                    generated_as,
                    ..
                } => {
                    let stored = matches!(
                        generation_expr_mode,
                        Some(sast::GeneratedExpressionMode::Stored)
                    ) || matches!(generated_as, sast::GeneratedAs::ExpStored);
                    if !stored {
                        return unsupported(
                            "only GENERATED ALWAYS AS (...) STORED columns are supported (VIRTUAL is not)",
                        );
                    }
                    if col_generated.is_some() {
                        return type_error("multiple GENERATED clauses for one column");
                    }
                    col_generated = Some(expr.clone());
                }
                sast::ColumnOption::Generated { .. } => {
                    return unsupported(
                        "GENERATED columns without an expression (identity columns) are not supported",
                    );
                }
                sast::ColumnOption::ForeignKey(_) => {
                    return Err(Error::Unsupported(
                        "REFERENCES / FOREIGN KEY constraints are not supported yet (refused with 0A000 instead of silently accepted)"
                            .to_string(),
                    ));
                }
                _ => {
                    return unsupported(format!(
                        "column options on {:?} in CREATE TABLE",
                        col.name.value
                    ));
                }
            }
        }
        if col_generated.is_some() && col_default_expr.is_some() {
            return type_error(format!(
                "column {:?} has both a GENERATED expression and a DEFAULT",
                col.name.value
            ));
        }
        let sql_ty = sql_type_from_data_type(&col.data_type)?;
        let storage_ty = sql_ty
            .to_column_type()
            .ok_or_else(|| Error::Unsupported(format!("column type {}", col.data_type)))?;
        let typmod =
            checked_numeric_typmod(storage_ty, sql_ty.typmod().unwrap_or(NUMERIC_UNCONSTRAINED))?;
        let typmod = if storage_ty == ColumnType::Symbol {
            declared_symbol_typmod(&col.data_type).unwrap_or(typmod)
        } else {
            typmod
        };
        // Serial pseudo-types (design §10.1): the column is the integer
        // storage type plus an owned sequence default. The seq id is
        // derived from the stable table id + column id, so it survives
        // rename and is unique across tables/columns.
        let is_serial = is_serial_type(&col.data_type);
        let (default, expr_default_sql) = if is_serial {
            if col_default_expr.is_some() {
                return type_error(format!(
                    "column {:?} has both a serial type and a DEFAULT clause",
                    col.name.value
                ));
            }
            (
                Some(ColumnDefault::NextVal(serial_seq_id(
                    &name,
                    schema.len() as u32 + 1,
                ))),
                None,
            )
        } else {
            match &col_default_expr {
                Some(expr) => {
                    match classify_default(engine, storage_ty, typmod, expr, &dict, now_ns)? {
                        ClassifiedDefault::Const(d) => (d, None),
                        ClassifiedDefault::Expr(sql) => (None, Some(sql)),
                    }
                }
                None => (None, None),
            }
        };
        pending_not_null.push(col_not_null);
        pending_expr_default.push(expr_default_sql);
        pending_checks.push(col_checks);
        pending_generated.push(col_generated);
        schema.push(ColumnDef {
            name: norm_ident(&col.name),
            ty: storage_ty,
            // CREATE assigns ids 1..=n in order (design §4.1/§7);
            // later entry points normalize again idempotently.
            id: schema.len() as u32 + 1,
            default,
            typmod,
        });
    }
    validate_schema(&schema)?;
    // Phase 7a: CLUSTER BY (<col>) extracted by the pre-parser.
    let cluster_by = super::ts_syntax::lock_cursor(ts).pop_cluster_by();
    if let Some(col) = &cluster_by {
        match schema.iter().find(|c| &c.name == col) {
            Some(def) if def.is_text_var_column() => {
                return Err(Error::Unsupported(format!(
                    "CLUSTER BY column {col:?} is declared TEXT/VARCHAR: clustering \
                     requires an interned SYMBOL column (issue #226)"
                )))
            }
            Some(def) if def.ty == ColumnType::Symbol => {}
            Some(def) => {
                return Err(Error::ColumnTypeMismatch {
                    column: col.clone(),
                    expected: ColumnType::Symbol,
                    found: def.ty,
                })
            }
            None => {
                return Err(Error::UnknownColumn(format!(
                    "CLUSTER BY column {col:?} does not exist"
                )))
            }
        }
    }
    // Resolve the PRIMARY KEY (column-level spellings first, then the
    // table-level constraint): both together, or the same column
    // twice, is PostgreSQL's "multiple primary keys" error. Unknown
    // columns are UnknownColumn; REAL/FLOAT keys are refused clearly
    // (their storage NULL sentinel is NaN, which cannot participate
    // in a NOT NULL key — see USER-GUIDE "Keyed tables").
    let mut primary_key: Vec<String> = Vec::new();
    for cand in column_level_pk.iter().chain(table_level_pk.iter()) {
        match schema.iter().find(|c| &c.name == cand) {
            Some(def) => primary_key.push(def.name.clone()),
            None => {
                return Err(Error::UnknownColumn(format!(
                    "column {cand:?} named in PRIMARY KEY does not exist"
                )));
            }
        }
    }
    if !primary_key.is_empty() {
        let mut seen: Vec<String> = Vec::new();
        for col_name in &primary_key {
            if seen.contains(col_name) {
                return type_error("multiple primary keys specified for table");
            }
            seen.push(col_name.clone());
        }
        if !column_level_pk.is_empty() && !table_level_pk.is_empty() {
            return type_error("multiple primary keys specified for table");
        }
        for col_name in &primary_key {
            let def = schema
                .iter()
                .find(|c| &c.name == col_name)
                .expect("resolved above");
            if matches!(def.ty, ColumnType::Real | ColumnType::Float) {
                return unsupported(format!(
                    "PRIMARY KEY on REAL/FLOAT column {col_name:?} is not supported (use an integer, text, timestamp, numeric or uuid key)"
                ));
            }
        }
    }
    // Assemble the enforcement state now that ids and the PRIMARY
    // KEY are resolved: NOT NULL / volatile defaults by column id,
    // CHECKs validated against the full schema, GENERATED
    // expressions validated (boolean-free: any pushable type) and
    // checked for self-reference.
    let mut enforcement = EnforcementState::default();
    for (idx, def) in schema.iter().enumerate() {
        if pending_not_null[idx] {
            enforcement.not_null.push(def.id);
        }
        if let Some(sql) = &pending_expr_default[idx] {
            enforcement.expr_defaults.push((def.id, sql.clone()));
        }
    }
    for pk_name in &primary_key {
        if let Some(def) = schema.iter().find(|c| &c.name == pk_name) {
            if !enforcement.not_null.contains(&def.id) {
                enforcement.not_null.push(def.id);
            }
        }
    }
    // The PRIMARY KEY constraint name: an explicit CONSTRAINT name
    // (table- or column-level) wins over PostgreSQL's `<table>_pkey`.
    let pk_explicit_name = table_level_pk_name.or(column_level_pk_name);
    let mut taken_check_names: Vec<String> = Vec::new();
    if !primary_key.is_empty() {
        taken_check_names.push(
            pk_explicit_name
                .clone()
                .unwrap_or_else(|| format!("{name}_pkey")),
        );
    }
    for (idx, col_checks) in pending_checks.iter().enumerate() {
        for (cname, cexpr) in col_checks {
            let defn = plan_check_def(
                engine,
                &schema,
                &name,
                cname.clone(),
                cexpr,
                Some(&schema[idx].name),
                &taken_check_names,
            )?;
            taken_check_names.push(defn.name.clone());
            enforcement.checks.push(defn);
        }
    }
    for (cname, cexpr) in &table_checks {
        let defn = plan_check_def(
            engine,
            &schema,
            &name,
            cname.clone(),
            cexpr,
            None,
            &taken_check_names,
        )?;
        taken_check_names.push(defn.name.clone());
        enforcement.checks.push(defn);
    }
    // Resolve the UNIQUE constraints (table-level first, then
    // column-level) against the schema and name them PostgreSQL-style:
    // explicit CONSTRAINT name, else `<table>_<cols joined>_key` with
    // a numeric suffix when that name is already taken on this table.
    // Enforcement is the secondary unique-index machinery, registered
    // by the executor under this name; the enforcement record carries
    // the constraint identity for catalog views and replication.
    if !primary_key.is_empty() {
        if let Some(n) = &pk_explicit_name {
            enforcement.pk_name = Some(n.clone());
        }
    }
    {
        let all_uniques = table_uniques.iter().chain(column_uniques.iter());
        for (cname, cols) in all_uniques {
            let mut resolved: Vec<String> = Vec::with_capacity(cols.len());
            for cand in cols {
                match schema.iter().find(|c| &c.name == cand) {
                    Some(def) => {
                        if resolved.iter().any(|c| c == &def.name) {
                            return Err(Error::InvalidColumnReference(format!(
                                "column {:?} appears twice in unique constraint",
                                def.name
                            )));
                        }
                        resolved.push(def.name.clone());
                    }
                    None => {
                        return Err(Error::UnknownColumn(format!(
                            "column {cand:?} named in UNIQUE constraint does not exist"
                        )));
                    }
                }
            }
            if resolved.is_empty() {
                return type_error("UNIQUE constraint has no columns");
            }
            let uname = match cname {
                Some(n) => {
                    if taken_check_names.iter().any(|t| t == n) {
                        return Err(Error::DuplicateObject(format!(
                            "constraint {n:?} for relation {name:?} already exists"
                        )));
                    }
                    n.clone()
                }
                None => {
                    let base = format!("{name}_{}_key", resolved.join("_"));
                    let mut candidate = base.clone();
                    let mut n_suffix = 1;
                    while taken_check_names.iter().any(|t| t == &candidate) {
                        candidate = format!("{base}{n_suffix}");
                        n_suffix += 1;
                    }
                    candidate
                }
            };
            taken_check_names.push(uname.clone());
            enforcement.uniques.push(super::catalog_meta::UniqueDef {
                name: uname,
                columns: resolved,
            });
        }
    }
    let generated_idxs: std::collections::HashSet<usize> = pending_generated
        .iter()
        .enumerate()
        .filter_map(|(i, g)| g.as_ref().map(|_| i))
        .collect();
    for (idx, gen) in pending_generated.iter().enumerate() {
        let Some(gen_expr) = gen else { continue };
        let planned = plan_generated_expr(engine, &schema, gen_expr)?;
        if !default_result_pushable(planned.ty(), schema[idx].ty) {
            return type_error(format!(
                "GENERATED expression for column {:?} has result type {:?} which cannot be stored in a {} column",
                schema[idx].name,
                planned.ty(),
                schema[idx].ty
            ));
        }
        for col in super::constraints::distinct_column_exprs(&planned) {
            if let Expr::Column { idx: ref_idx, .. } = col {
                if generated_idxs.contains(&ref_idx) {
                    return Err(Error::InvalidObjectDefinition(format!(
                        "cannot use generated column {:?} in column generation expression",
                        schema[ref_idx].name
                    )));
                }
            }
        }
        enforcement
            .generated
            .push((schema[idx].id, gen_expr.to_string()));
    }
    Ok(LogicalPlan::Create {
        name,
        schema,
        if_not_exists: ct.if_not_exists,
        or_replace: ct.or_replace,
        cluster_by,
        primary_key,
        enforcement,
    })
}

/// Plan `TRUNCATE [TABLE] <name>[,...] [RESTART IDENTITY]`.
fn plan_truncate(tr: &sast::Truncate) -> Result<LogicalPlan> {
    if tr.partitions.is_some() {
        return unsupported("TRUNCATE ... PARTITION");
    }
    if tr.on_cluster.is_some() {
        return unsupported("TRUNCATE ... ON CLUSTER");
    }
    // CASCADE/RESTRICT are accepted and ignored: this engine has no
    // foreign keys, and views are not cascade-dropped (see GUIDE).
    let mut tables = Vec::with_capacity(tr.table_names.len());
    for target in &tr.table_names {
        tables.push(object_name_last(&target.name)?);
    }
    if tables.is_empty() {
        return type_error("TRUNCATE has no tables");
    }
    let restart_identity = matches!(tr.identity, Some(sast::TruncateIdentityOption::Restart));
    Ok(LogicalPlan::Truncate {
        tables,
        restart_identity,
        if_exists: tr.if_exists,
    })
}

/// Plan `CREATE [OR REPLACE] VIEW <name> [(<col>[,...])] AS <query>`.
/// The defining query is validated by planning it now (PostgreSQL
/// validates view definitions at CREATE) and stored as SQL text for
/// plan-time expansion. Materialized/secure views are unsupported;
/// explicit column lists rename the view's output columns
/// positionally (R5-3).
fn plan_create_view(
    engine: &crate::Engine,
    cv: &sast::CreateView,
    ctx: &PlanCtx,
) -> Result<LogicalPlan> {
    if cv.secure || cv.or_alter || cv.temporary || cv.with_no_schema_binding || cv.copy_grants {
        return unsupported("CREATE VIEW modifiers (SECURE/OR ALTER/TEMP/…)");
    }
    if cv.to.is_some() || cv.params.is_some() || !cv.cluster_by.is_empty() {
        return unsupported("CREATE VIEW ... TO / algorithm params / CLUSTER BY");
    }
    // R5-3: an explicit column list names the view's output columns.
    let mut columns: Vec<String> = Vec::with_capacity(cv.columns.len());
    for c in &cv.columns {
        if c.data_type.is_some() || c.options.is_some() {
            return unsupported("CREATE VIEW column types/options");
        }
        columns.push(norm_ident(&c.name));
    }
    let name = object_name_last(&cv.name)?;
    if cv.materialized {
        // The pre-parser captured the original query text (with
        // SAMPLE BY) plus WITH [NO] DATA / AUTO_REFRESH trailing
        // clauses sqlparser cannot carry. Fall back to the AST
        // rendering + WITH (…) options when absent (a statement
        // that bypassed the pre-parser).
        let spec = {
            let mut cursor = super::ts_syntax::lock_cursor(&ctx.ts);
            let spec = cursor.pop_matview_create();
            // The defining query's SAMPLE BY etc. were extracted
            // into THIS statement's cursor but are consumed by the
            // fresh re-plan below (original text, fresh cursor) —
            // discard the outer copies so `finish()` doesn't
            // report them as misplaced.
            cursor.discard_query_specs();
            spec
        };
        let (query_sql, with_data, auto_refresh_secs) = match spec {
            Some(s) => (s.query_sql, s.with_data, s.auto_refresh_secs),
            None => (
                cv.query.to_string(),
                true,
                matview_auto_refresh_from_options(&cv.options)?,
            ),
        };
        let auto_refresh_secs = match auto_refresh_secs {
            Some(s) => Some(s),
            None => matview_auto_refresh_from_options(&cv.options)?,
        };
        // Validate now (PostgreSQL validates the defining query at
        // CREATE): plan the ORIGINAL text so SAMPLE BY and friends
        // resolve exactly as they will at refresh.
        let (stmt, extras) = engine.parse_one(&query_sql)?;
        match engine.plan_parsed(&stmt, extras)? {
            LogicalPlan::Select(_) => {}
            _ => {
                return unsupported("CREATE MATERIALIZED VIEW query must be a SELECT");
            }
        }
        return Ok(LogicalPlan::CreateMatView {
            name,
            query_sql,
            if_not_exists: cv.if_not_exists,
            with_data,
            auto_refresh_secs,
        });
    }
    // R5-3: `tvf::rewrite` does not descend into CREATE VIEW, so run
    // the decorrelation/TVF rewrite over the defining query here;
    // the rewritten (decorrelated) text is what gets stored.
    let mut stmt = sast::Statement::Query(cv.query.clone());
    super::tvf::rewrite(engine, &mut stmt)?;
    let sast::Statement::Query(query) = stmt else {
        return unsupported("CREATE VIEW query rewrite");
    };
    // Validate now: replan the parsed query (expansion included, so
    // views over views validate transitively).
    let planned = plan_query(engine, &query, ctx)?;
    if !columns.is_empty() {
        let width = planned.output_columns().len();
        if columns.len() != width {
            return type_error(format!(
                "CREATE VIEW {name} has {} column names for {width} view columns",
                columns.len()
            ));
        }
    }
    // The column list is carried in `columns`; execution encodes it
    // into the stored SQL header (see `execute_create_view`).
    let query_sql = query.to_string();
    Ok(LogicalPlan::CreateView {
        name,
        query_sql,
        columns,
        or_replace: cv.or_replace,
    })
}

/// Read `AUTO_REFRESH` from a `WITH (…)` option list on the
/// `CREATE [MATERIALIZED] VIEW` AST (`None` when absent).
fn matview_auto_refresh_from_options(options: &sast::CreateTableOptions) -> Result<Option<u64>> {
    let opts = match options {
        sast::CreateTableOptions::With(o) | sast::CreateTableOptions::Options(o) => o,
        _ => return Ok(None),
    };
    for opt in opts {
        if let sast::SqlOption::KeyValue { key, value } = opt {
            if key.to_string().eq_ignore_ascii_case("auto_refresh") {
                let secs = super::matview::parse_auto_refresh_secs(&value.to_string())
                    .ok_or_else(|| {
                        Error::TypeError(format!(
                            "invalid AUTO_REFRESH value {value} (expected an interval like '1s', '30s' or '5m')"
                        ))
                    })?;
                return Ok(Some(secs));
            }
        }
    }
    Ok(None)
}

/// Plan `CREATE [UNIQUE] INDEX [IF NOT EXISTS] name ON table
/// (col[,...])`. The table and columns are resolved against the
/// catalog now (PostgreSQL validates at CREATE); an unnamed index
/// gets the PostgreSQL default name `{table}_{cols}_idx`.
/// CONCURRENTLY, partial predicates, INCLUDE columns, non-btree
/// access methods and NULLS NOT DISTINCT are refused explicitly.
/// Column ASC/DESC modifiers are recorded on the definition
/// (equality/IN/range seeks are direction-independent, but
/// `pg_index.indoption` and pgjdbc `ASC_OR_DESC` reflection read
/// the direction back); explicit NULL ordering keeps PostgreSQL's
/// defaults (ASC NULLS LAST, DESC NULLS FIRST).
fn plan_create_index(engine: &crate::Engine, ci: &sast::CreateIndex) -> Result<LogicalPlan> {
    if ci.concurrently || ci.r#async {
        return unsupported("CREATE INDEX CONCURRENTLY");
    }
    if ci.predicate.is_some() {
        return unsupported("partial CREATE INDEX ... WHERE");
    }
    if !ci.include.is_empty() {
        return unsupported("CREATE INDEX ... INCLUDE");
    }
    if !ci.with.is_empty() || !ci.index_options.is_empty() || !ci.alter_options.is_empty() {
        return unsupported("CREATE INDEX ... WITH / index options");
    }
    if let Some(using) = &ci.using {
        if !matches!(using, sast::IndexType::BTree) {
            return unsupported(format!("index access method {using} (only btree)"));
        }
    }
    if ci.nulls_distinct == Some(false) {
        return unsupported("CREATE UNIQUE INDEX ... NULLS NOT DISTINCT");
    }
    if ci.columns.is_empty() {
        return type_error("CREATE INDEX has no columns");
    }
    let table = object_name_last(&ci.table_name)?;
    let handle = engine.lookup_table(&table)?;
    let schema = handle.schema();
    let mut columns: Vec<String> = Vec::with_capacity(ci.columns.len());
    let mut descending: Vec<bool> = Vec::with_capacity(ci.columns.len());
    for ic in &ci.columns {
        if ic.operator_class.is_some() {
            return unsupported("index operator classes");
        }
        let raw = match &ic.column.expr {
            AstExpr::Identifier(id) => norm_ident(id),
            AstExpr::CompoundIdentifier(parts) => {
                // `t.col` spelling: resolve on the last part.
                match parts.last() {
                    Some(id) => norm_ident(id),
                    None => return unsupported("empty index column name"),
                }
            }
            _ => return unsupported("expression indexes"),
        };
        let canonical = schema
            .iter()
            .find(|c| c.name == raw || c.name.eq_ignore_ascii_case(&raw))
            .map(|c| c.name.clone())
            .ok_or_else(|| {
                Error::UnknownColumn(format!("column {raw:?} does not exist on table {table:?}"))
            })?;
        if columns.contains(&canonical) {
            return type_error(format!(
                "column {canonical:?} appears more than once in CREATE INDEX"
            ));
        }
        columns.push(canonical);
        descending.push(matches!(
            ic.column.options.sort,
            Some(sast::OrderBySort::Desc)
        ));
    }
    let name = match &ci.name {
        Some(n) => object_name_last(n)?,
        None => format!("{}_{}_idx", table, columns.join("_")),
    };
    validate_name(&name)?;
    Ok(LogicalPlan::CreateIndex {
        def: super::indexes::IndexDef {
            name,
            table,
            columns,
            unique: ci.unique,
            descending,
        },
        if_not_exists: ci.if_not_exists,
    })
}

// ---------------------------------------------------------------------------
// CREATE / DROP FUNCTION planning (design: SQL user-defined functions)
//
// Bodies are validated at CREATE (PostgreSQL `check_function_bodies`
// behaviour): a scalar body must plan over the parameter types
// alone; a table body must plan as a query with parameters
// substituted by typed-NULL constants. Calls are inlined at plan
// time (see `ExprPlanner::plan_udf_call` and
// `plan_udf_table_factor`); execution only stores/drops the
// definition (`super::exec`).
// ---------------------------------------------------------------------------

/// Plan an expression over an explicit column list with no
/// aggregates/windows/aliases (function-body and constant-
/// argument validation share this; mirrors `validate_alter_using`).
pub(crate) fn plan_expr_over_columns(
    engine: &crate::Engine,
    ctx: &PlanCtx,
    columns: &[CombinedColumn],
    ast: &AstExpr,
) -> Result<Expr> {
    let mut aggregates = Vec::new();
    let mut windows = Vec::new();
    let aliases: HashMap<String, Expr> = HashMap::new();
    let mut planner = ExprPlanner {
        depth: 0,
        columns,
        engine,
        ctx,
        aliases: &aliases,
        alias_mode: false,
        aggregates: &mut aggregates,
        windows: &mut windows,
        allow_window: false,
        in_agg_arg: false,
        named_windows: &[],
    };
    planner.plan(ast, false)
}

/// Combined columns for function parameters: named parameters by
/// name, unnamed ones by their synthetic `$n` position name.
fn udf_param_columns(params: &[super::udf::UdfParam]) -> Vec<CombinedColumn> {
    params
        .iter()
        .enumerate()
        .map(|(i, p)| CombinedColumn {
            qualifier: String::new(),
            underlying: None,
            name: p
                .name
                .clone()
                .unwrap_or_else(|| super::udf::synthetic_param_name(i)),
            physical_name: p
                .name
                .clone()
                .unwrap_or_else(|| super::udf::synthetic_param_name(i)),
            ty: p.ty,
        })
        .collect()
}

/// Planning context for a function body: no CTEs, no outer scope
/// (bodies cannot correlate), depth advanced by one expansion.
fn udf_body_ctx(ctx: &PlanCtx) -> PlanCtx {
    let mut body_ctx = ctx.clone();
    body_ctx.ctes.clear();
    body_ctx.outer.clear();
    body_ctx.udf_depth += 1;
    body_ctx.view_depth += 1;
    body_ctx
}

/// Rewrite `$n` placeholders in a scalar body AST to the
/// synthetic/named parameter identifiers so the body can be
/// planned over the parameter columns.
fn rewrite_scalar_placeholders(
    func: &super::udf::UserFunction,
    mut expr: AstExpr,
) -> Result<AstExpr> {
    let args: Vec<AstExpr> = func
        .params
        .iter()
        .enumerate()
        .map(|(i, p)| {
            AstExpr::Identifier(sast::Ident::new(
                p.name
                    .clone()
                    .unwrap_or_else(|| super::udf::synthetic_param_name(i)),
            ))
        })
        .collect();
    let names: Vec<Option<String>> = func.params.iter().map(|p| p.name.clone()).collect();
    let mut sub = super::udf::ParamSubstituter::new(names, args, false);
    sub.expr(&mut expr);
    sub.finish(&func.name)?;
    Ok(expr)
}

/// Validate one function definition against the current catalog
/// (body plans, return-type casts, default expressions).
/// Built-in scalar/window function names a user function may not
/// take (review F4): extracted from the `plan_scalar_function` and
/// window-planner match arms. Aggregate names are refused
/// separately via `AggFunc::from_name`. A quoted mixed-case name
/// such as `"Abs"` is a distinct identifier in PostgreSQL and does
/// not shadow the builtin, so only the exact (folded) spelling is
/// refused.
/// The engine's scalar/window builtin function registry (review
/// N3): every name dispatched by `plan_scalar_function`, the
/// window planner, and the scalar evaluators in `expr.rs` /
/// `scalar_extra.rs`, plus the `*_is_visible` wildcard family
/// handled in [`is_builtin_function_name`]. Aggregate names come
/// from `AggFunc::all_names`. Kept beside the dispatch so a new
/// builtin arm lands here too; the registry-enumeration test in
/// this module's tests refuses CREATE for every name.
pub(crate) const BUILTIN_FUNCTION_NAMES: &[&str] = &[
    "__array_append_op",
    "__array_cat_op",
    "__array_elem",
    "__array_prepend_op",
    "__esuyo_win_exclude_current_row",
    "__esuyo_win_exclude_group",
    "__esuyo_win_exclude_ties",
    "__expandarray_record",
    "__json_contains",
    "__json_exists",
    "__json_exists_all",
    "__json_exists_any",
    "__json_get",
    "__json_get_path",
    "__json_get_path_text",
    "__json_get_text",
    "abs",
    "acos",
    "acldefault",
    "array_append",
    "array_cat",
    "array_length",
    "array_position",
    "array_prepend",
    "array_remove",
    "array_to_string",
    "array_upper",
    "ascii",
    "asin",
    "atan",
    "atan2",
    "bar",
    "btrim",
    "cardinality",
    "cbrt",
    "ceil",
    "ceiling",
    "chr",
    "clock_timestamp",
    "coalesce",
    "col_description",
    "concat",
    "concat_ws",
    "cos",
    "cume_dist",
    "currval",
    "current_database",
    "current_date",
    "current_schema",
    "current_setting",
    "current_role",
    "current_timestamp",
    "current_user",
    "date",
    "date_bin",
    "date_part",
    "date_trunc",
    "datediff",
    "day",
    "decode",
    "deltas",
    "dense_rank",
    "differ",
    "div",
    "ema",
    "encode",
    "exp",
    "extract",
    "fills",
    "first_value",
    "floor",
    "format",
    "format_type",
    "generate_series",
    "gen_random_guid",
    "gen_random_text",
    "gen_random_uuid",
    "getdatabaseencoding",
    "greatest",
    "grouping",
    "grouping_id",
    "has_any_column_privilege",
    "has_column_privilege",
    "has_database_privilege",
    "has_schema_privilege",
    "has_sequence_privilege",
    "has_table_privilege",
    "has_type_privilege",
    "hour",
    "ifnull",
    "iif",
    "ilike_escape",
    "justify_days",
    "justify_hours",
    "justify_interval",
    "justify_minutes",
    "json_build_object",
    "json_extract_path",
    "json_extract_path_text",
    "jsonb_build_object",
    "jsonb_extract_path",
    "jsonb_extract_path_text",
    "lag",
    "last_value",
    "lastval",
    "lead",
    "least",
    "left",
    "length",
    "like_escape",
    "ln",
    "log",
    "log10",
    "lower",
    "lpad",
    "ltrim",
    "make_date",
    "make_time",
    "make_timestamp",
    "make_timestamptz",
    "mavg",
    "mcount",
    "md5",
    "mdev",
    "mmax",
    "mmed",
    "mmin",
    "msum",
    "minute",
    "mod",
    "month",
    "nextval",
    "not_similar_to",
    "now",
    "nth_value",
    "ntile",
    "nullif",
    "obj_description",
    "overlay",
    "percent_rank",
    "pg_any_array_eq",
    "pg_any_all_array",
    "pg_backend_pid",
    "pg_cancel_backend",
    "pg_char_to_encoding",
    "pg_collation_is_visible",
    "pg_conversion_is_visible",
    "pg_current_xact_id",
    "pg_database_size",
    "pg_database_size_pretty",
    "pg_describe_object",
    "pg_encoding_to_char",
    "pg_function_is_visible",
    "pg_get_constraintdef",
    "pg_get_expr",
    "pg_get_function_arguments",
    "pg_get_function_identity_arguments",
    "pg_get_function_result",
    "pg_get_functiondef",
    "pg_get_indexdef",
    "pg_get_keywords",
    "pg_get_partition_constraintdef",
    "pg_get_partkeydef",
    "pg_get_publicationdef",
    "pg_get_ruledef",
    "pg_get_serial_sequence",
    "pg_get_statisticsobjdef",
    "pg_get_statisticsobjdef_columns",
    "pg_get_triggerdef",
    "pg_get_userbyid",
    "pg_get_viewdef",
    "pg_has_role",
    "pg_is_in_recovery",
    "pg_opclass_is_visible",
    "pg_operator_is_visible",
    "pg_opfamily_is_visible",
    "pg_options_to_table",
    "pg_partition_ancestors",
    "pg_partition_tree",
    "pg_postmaster_start_time",
    "pg_relation_is_publishable",
    "pg_relation_size",
    "pg_size_pretty",
    "pg_sleep",
    "pg_statistics_obj_is_visible",
    "pg_table_is_visible",
    "pg_table_size",
    "pg_tablespace_location",
    "pg_tablespace_size",
    "pg_terminate_backend",
    "pg_total_relation_size",
    "pg_ts_config_is_visible",
    "pg_ts_dict_is_visible",
    "pg_ts_parser_is_visible",
    "pg_ts_template_is_visible",
    "pg_type_is_visible",
    "pg_typeof",
    "pi",
    "power",
    "prds",
    "quote_ident",
    "quote_literal",
    "random",
    "rank",
    "ratios",
    "regex_match",
    "regex_match_ci",
    "regex_not_match",
    "regex_not_match_ci",
    "regexp_match",
    "regexp_replace",
    "repeat",
    "replace",
    "reverse",
    "right",
    "round",
    "row_number",
    "rpad",
    "rtrim",
    "second",
    "seconds",
    "session_user",
    "set_config",
    "setval",
    "shobj_description",
    "sign",
    "signum",
    "similar_to",
    "sin",
    "split_part",
    "sqrt",
    "starts_with",
    "statement_timestamp",
    "string_to_array",
    "strpos",
    "substr",
    "substring",
    "tableoid",
    "tan",
    "time_bucket",
    "timestamp_floor",
    "timeofday",
    "timezone",
    "to_char",
    "to_date",
    "to_hex",
    "to_json",
    "to_jsonb",
    "to_timestamp",
    "translate",
    "trim",
    "trunc",
    "ts_token_type",
    "txid_current",
    "unnest",
    "upper",
    "user",
    "uuid",
    "version",
    "width_bucket",
    "xbar",
    "year",
];

/// Every builtin function name a user function may not take:
/// the scalar/window registry above plus every aggregate name
/// (canonical and alias spellings) from `AggFunc::all_names`.
#[allow(dead_code)] // registry enumeration (review N3); exercised by tests
pub(crate) fn builtin_function_names() -> Vec<String> {
    let mut out: Vec<String> = BUILTIN_FUNCTION_NAMES
        .iter()
        .map(|s| s.to_string())
        .collect();
    out.extend(AggFunc::all_names().into_iter().map(|s| s.to_string()));
    out
}

fn is_builtin_function_name(name: &str) -> bool {
    if name != name.to_ascii_lowercase() {
        return false;
    }
    // The planner's `*_is_visible` wildcard arm dispatches any
    // such name to a builtin stub, so the whole family is refused.
    if BUILTIN_FUNCTION_NAMES.contains(&name) || name.ends_with("_is_visible") {
        return true;
    }
    matches!(
        name,
        "abs"
            | "acldefault"
            | "acos"
| "__array_elem"
            | "__expandarray_record"
            | "array_length"
            | "array_to_string"
            | "array_upper"
            | "ascii"
            | "asin"
            | "atan"
            | "atan2"
            | "bar"
            | "btrim"
            | "cbrt"
            | "ceil"
            | "ceiling"
            | "chr"
            | "clock_timestamp"
            | "coalesce"
            | "col_description"
            | "concat"
            | "concat_ws"
            | "cos"
            | "cume_dist"
            | "currval"
            | "current_database"
            | "current_date"
            | "current_schema"
            | "current_setting"
            | "current_role"
            | "current_timestamp"
            | "current_user"
            | "date"
            | "date_bin"
            | "date_part"
            | "date_trunc"
            | "datediff"
            | "day"
            | "dense_rank"
            | "deltas"
            | "differ"
            | "div"
            | "ema"
            | "exp"
            | "extract"
            | "fills"
            | "first_value"
            | "floor"
            | "format"
            | "format_type"
            | "generate_series"
            | "gen_random_guid"
            | "gen_random_text"
            | "gen_random_uuid"
            | "getdatabaseencoding"
            | "greatest"
            | "grouping"
            | "grouping_id"
            | "has_any_column_privilege"
            | "has_column_privilege"
            | "has_database_privilege"
            | "has_schema_privilege"
            | "has_sequence_privilege"
            | "has_table_privilege"
            | "has_type_privilege"
            | "hour"
            | "ifnull"
            | "iif"
            | "lag"
            | "last_value"
            | "lead"
            | "least"
            | "left"
            | "length"
            | "ln"
            | "log"
            | "log10"
            | "lower"
            | "lpad"
            | "ltrim"
            | "make_date"
            | "make_time"
            | "make_timestamp"
            | "make_timestamptz"
            | "mavg"
            | "mcount"
            | "mdev"
            | "mmax"
            | "mmed"
            | "mmin"
            | "msum"
            | "minute"
            | "mod"
            | "month"
            | "nextval"
            | "now"
            | "nth_value"
            | "ntile"
            | "nullif"
            | "obj_description"
            | "percent_rank"
            | "pg_backend_pid"
            | "pg_cancel_backend"
            | "pg_listening_channels"
            | "pg_notification_queue_usage"
            | "pg_notify"
            | "pg_char_to_encoding"
            | "pg_collation_is_visible"
            | "pg_conversion_is_visible"
            | "pg_current_xact_id"
            | "pg_database_size"
            | "pg_database_size_pretty"
            | "pg_describe_object"
            | "pg_encoding_to_char"
            | "pg_function_is_visible"
            | "pg_get_constraintdef"
            | "pg_get_expr"
            | "pg_get_function_arguments"
            | "pg_get_function_identity_arguments"
            | "pg_get_function_result"
            | "pg_get_functiondef"
            | "pg_get_indexdef"
            | "pg_get_keywords"
            | "pg_get_partition_constraintdef"
            | "pg_get_partkeydef"
            | "pg_get_publicationdef"
            | "pg_get_ruledef"
            | "pg_get_serial_sequence"
            | "pg_get_statisticsobjdef"
            | "pg_get_statisticsobjdef_columns"
            | "pg_get_triggerdef"
            | "pg_get_userbyid"
            | "pg_get_viewdef"
            | "pg_has_role"
            | "pg_is_in_recovery"
            | "pg_opclass_is_visible"
            | "pg_operator_is_visible"
            | "pg_opfamily_is_visible"
            | "pg_options_to_table"
            | "pg_partition_ancestors"
            | "pg_partition_tree"
            | "pg_postmaster_start_time"
            | "pg_relation_is_publishable"
            | "pg_relation_size"
            | "pg_indexes_size"
            | "pg_size_pretty"
            | "pg_sleep"
            | "pg_statistics_obj_is_visible"
            | "pg_table_is_visible"
            | "pg_table_size"
            | "pg_tablespace_location"
            | "pg_tablespace_size"
            | "pg_terminate_backend"
            | "pg_total_relation_size"
            | "pg_ts_config_is_visible"
            | "pg_ts_dict_is_visible"
            | "pg_ts_parser_is_visible"
            | "pg_ts_template_is_visible"
            | "pg_type_is_visible"
            | "pg_typeof"
            | "pi"
            | "power"
            | "prds"
            | "quote_ident"
            | "quote_literal"
            | "random"
            | "rank"
            | "ratios"
            | "regex_match"
            | "regex_match_ci"
            | "regex_not_match"
            | "regex_not_match_ci"
            | "regexp_match"
            | "regexp_replace"
            | "repeat"
            | "replace"
            | "reverse"
            | "right"
            | "round"
            | "row_number"
            | "rpad"
            | "rtrim"
            | "second"
            | "seconds"
            | "session_user"
            | "set_config"
            | "setval"
            | "shobj_description"
            | "sign"
            | "signum"
            | "sin"
            | "split_part"
            | "sqrt"
            | "starts_with"
            | "statement_timestamp"
            | "strpos"
            | "substr"
            | "substring"
            | "tableoid"
            | "tan"
            | "time_bucket"
            | "timestamp_floor"
            | "timeofday"
            | "to_char"
            | "to_date"
            | "to_timestamp"
            | "trim"
            | "trunc"
            | "ts_token_type"
            | "txid_current"
            | "unnest"
            | "upper"
            | "user"
            | "uuid"
            | "version"
            | "width_bucket"
            | "xbar"
            | "year"
            // Review N3 additions: names dispatched by
            // `plan_scalar_function` / the scalar evaluators that
            // the original hand-written list missed.
            | "__esuyo_win_exclude_current_row"
            | "__esuyo_win_exclude_group"
            | "__esuyo_win_exclude_ties"
            | "__array_append_op"
            | "__array_cat_op"
            | "__array_prepend_op"
            | "__json_contains"
            | "__json_exists"
            | "__json_exists_all"
            | "__json_exists_any"
            | "__json_get"
            | "__json_get_path"
            | "__json_get_path_text"
            | "__json_get_text"
            | "array_append"
            | "array_cat"
            | "array_position"
            | "array_prepend"
            | "array_remove"
            | "cardinality"
            | "decode"
            | "encode"
            | "ilike_escape"
            | "justify_days"
            | "justify_hours"
            | "justify_interval"
            | "justify_minutes"
            | "json_build_object"
            | "json_extract_path"
            | "json_extract_path_text"
            | "jsonb_build_object"
            | "jsonb_extract_path"
            | "jsonb_extract_path_text"
            | "lastval"
            | "like_escape"
            | "md5"
            | "not_similar_to"
            | "overlay"
            | "pg_any_array_eq"
            | "pg_any_all_array"
            | "similar_to"
            | "string_to_array"
            | "timezone"
            | "to_hex"
            | "to_json"
            | "to_jsonb"
            | "translate"
    )
}

fn validate_user_function(
    engine: &crate::Engine,
    func: &super::udf::UserFunction,
    ctx: &PlanCtx,
) -> Result<()> {
    if AggFunc::from_name(&func.name).is_some() {
        return Err(Error::TypeError(format!(
            "function name {:?} collides with a built-in aggregate function and cannot be redefined",
            func.name
        )));
    }
    if is_builtin_function_name(&func.name) {
        return Err(Error::TypeError(format!(
            "function name {:?} collides with a built-in function and cannot be redefined",
            func.name
        )));
    }
    // Default expressions must be constant (no parameters, no
    // columns) and castable to the parameter type.
    let body_ctx = udf_body_ctx(ctx);
    // Planned DEFAULT expressions retained for the F2 volatility
    // check below (a volatile default bound to a multi-use
    // parameter would be re-evaluated per reference after
    // inlining; PostgreSQL evaluates it once per call).
    let mut planned_defaults: Vec<Option<Expr>> = Vec::with_capacity(func.params.len());
    for (i, p) in func.params.iter().enumerate() {
        if let Some(default_sql) = &p.default_sql {
            let ast = super::udf::parse_expr_text(default_sql).map_err(|e| {
                Error::TypeError(format!(
                    "function {} parameter ${} has an invalid DEFAULT: {e}",
                    func.signature(),
                    i + 1
                ))
            })?;
            let planned = plan_expr_over_columns(engine, &body_ctx, &[], &ast)?;
            super::udf::check_planned_expr(&planned, false)?;
            if !super::udf::castable(planned.ty(), p.ty) {
                return Err(Error::TypeError(format!(
                    "function {} parameter ${} DEFAULT yields {} which cannot be cast to {}",
                    func.signature(),
                    i + 1,
                    planned.ty(),
                    p.ty
                )));
            }
            planned_defaults.push(Some(planned));
        } else {
            planned_defaults.push(None);
        }
    }
    match &func.ret {
        super::udf::UdfReturn::Scalar(ret_ty) => {
            let ast = super::udf::parse_scalar_body(&func.body_sql)?;
            let ast = rewrite_scalar_placeholders(func, ast)?;
            let columns = udf_param_columns(&func.params);
            let planned = plan_expr_over_columns(engine, &body_ctx, &columns, &ast)?;
            let nodes = super::udf::check_planned_expr(&planned, true)?;
            if nodes > super::udf::MAX_UDF_BODY_NODES {
                return Err(Error::TypeError(format!(
                    "function {} body exceeds the maximum expression size",
                    func.signature()
                )));
            }
            if !super::udf::castable(planned.ty(), *ret_ty) {
                return Err(Error::TypeError(format!(
                    "function {} body returns {} but the declared return type is {}",
                    func.signature(),
                    planned.ty(),
                    ret_ty
                )));
            }
            // Review N14: an unknown text literal body (e.g.
            // `RETURNS BIGINT AS $$ SELECT 'hi' $$`) is castable in
            // the abstract but unparseable in fact; PostgreSQL
            // (check_function_bodies) refuses it at CREATE.
            if matches!(planned, Expr::Literal(Value::Text(_))) {
                coerce_text_literal(planned.clone(), *ret_ty).map_err(|e| {
                    Error::TypeError(format!(
                        "function {} body returns {} which cannot be cast to {}: {e}",
                        func.signature(),
                        planned.ty(),
                        ret_ty
                    ))
                })?;
            }
            // F2: a volatile DEFAULT bound to a parameter the body
            // references more than once (plus the STRICT guard)
            // would be re-evaluated per reference after inlining.
            let refs = super::udf::count_param_refs(&planned, func.params.len());
            for (i, default) in planned_defaults.iter().enumerate() {
                if let Some(default) = default {
                    let evals = refs[i] + usize::from(func.strict);
                    super::udf::check_volatile_argument(&func.name, i, default, evals)?;
                }
            }
        }
        super::udf::UdfReturn::SetOf(_) | super::udf::UdfReturn::Table(_) => {
            let declared = func.output_columns();
            let query0 = super::udf::parse_query_body(&func.body_sql)?;
            // F5: a parameter named like a RETURNS TABLE/SETOF
            // output column collides (PostgreSQL refuses this at
            // CREATE). Only folded (all-lowercase) parameter names
            // participate in by-name substitution, so only those
            // can collide.
            for p in &func.params {
                if let Some(pname) = &p.name {
                    if *pname != pname.to_ascii_lowercase() {
                        continue;
                    }
                    if declared
                        .iter()
                        .any(|(out_name, _)| out_name.to_ascii_lowercase() == *pname)
                    {
                        return Err(Error::TypeError(format!(
                            "function {} parameter name {pname:?} collides with an output column name",
                            func.signature()
                        )));
                    }
                }
            }
            // F5: a parameter named like a column of any table in
            // the body's FROM clause would silently replace that
            // column everywhere (bare-identifier substitution
            // happens before planning). Refuse at CREATE with a
            // rename suggestion instead of answering wrongly at
            // call time. Qualified references would still bind to
            // the column, but refusing uniformly keeps one
            // unambiguous meaning per name.
            {
                let mut body_cols: Vec<String> = Vec::new();
                for tname in super::udf::collect_from_table_names(&query0) {
                    if let Ok(handle) = engine.lookup_table(&tname) {
                        body_cols
                            .extend(handle.schema().iter().map(|c| c.name.to_ascii_lowercase()));
                    }
                }
                for p in &func.params {
                    if let Some(pname) = &p.name {
                        if *pname == pname.to_ascii_lowercase()
                            && body_cols.iter().any(|c| c == pname)
                        {
                            return Err(Error::TypeError(format!(
                                "function {} parameter name {pname:?} collides with a column of the same name in the function body; rename the parameter (or use $n references) so the column binds unambiguously",
                                func.signature()
                            )));
                        }
                    }
                }
            }
            // Validate the body against the current catalog.
            // Parameters are substituted with typed dummy literals
            // first (review F6): an integer dummy satisfies the
            // planner's LIMIT/OFFSET integer-constant requirement,
            // so `LIMIT n` / `LIMIT $1` bodies create cleanly. If
            // the dummy pass fails, the historical typed-NULL pass
            // runs (some bodies only type-check with NULLs, e.g.
            // IS NULL tests on the parameter); if both fail, the
            // NULL-pass error is reported (the pre-F6 messages).
            let names: Vec<Option<String>> = func.params.iter().map(|p| p.name.clone()).collect();
            let run_pass = |args_sql: Vec<String>| -> Result<usize> {
                let args: Vec<AstExpr> = args_sql
                    .iter()
                    .map(|s| super::udf::parse_expr_text(s))
                    .collect::<Result<Vec<_>>>()?;
                let mut q = query0.clone();
                let mut sub = super::udf::ParamSubstituter::new(names.clone(), args, true);
                sub.query(&mut q);
                sub.finish(&func.name)?;
                // F2 (table bodies): volatile DEFAULT substituted
                // at more than one site would evaluate per site.
                for (i, default) in planned_defaults.iter().enumerate() {
                    if let Some(default) = default {
                        super::udf::check_volatile_argument(&func.name, i, default, sub.refs[i])?;
                    }
                }
                rewrite_tvf_query(&mut q)?;
                let planned = plan_query(engine, &q, &body_ctx)?;
                check_table_function_outputs(&planned, &declared, &func.signature(), true)?;
                Ok(sub.refs.iter().sum())
            };
            let dummy_sql: Vec<String> = func
                .params
                .iter()
                .map(|p| super::udf::dummy_literal_sql(p.ty))
                .collect();
            match run_pass(dummy_sql) {
                Ok(_) => {}
                Err(dummy_err) => {
                    let null_sql: Vec<String> = func
                        .params
                        .iter()
                        .map(|p| format!("NULL::{}", super::udf::sql_type_name(p.ty)))
                        .collect();
                    match run_pass(null_sql) {
                        Ok(_) => {}
                        // Both passes failed: report the dummy-pass
                        // error for LIMIT/OFFSET complaints (the
                        // NULL pass can only say the same thing less
                        // precisely), else the historical NULL-pass
                        // error.
                        Err(null_err) => {
                            if dummy_err.to_string().contains("LIMIT/OFFSET") {
                                return Err(dummy_err);
                            }
                            return Err(null_err);
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

/// Check a planned table-function body against the declared
/// output columns: same count, every output castable. With
/// `create_time` the check for non-`SELECT` plan shapes requires
/// exact types (casts cannot be wrapped around a UNION output).
fn check_table_function_outputs(
    plan: &QueryPlan,
    declared: &[(String, SqlType)],
    signature: &str,
    create_time: bool,
) -> Result<()> {
    let tys = plan.output_types();
    if tys.len() != declared.len() {
        return Err(Error::TypeError(format!(
            "function {signature} body returns {} column(s) but the declared return type has {}",
            tys.len(),
            declared.len()
        )));
    }
    let is_select = matches!(plan, QueryPlan::Select(_));
    for ((_, declared_ty), got) in declared.iter().zip(tys.iter()) {
        if !super::udf::castable(*got, *declared_ty) {
            return Err(Error::TypeError(format!(
                "function {signature} body returns {got} but the declared return type is {declared_ty}"
            )));
        }
        if create_time && !is_select && *got != *declared_ty {
            return Err(Error::Unsupported(format!(
                "function {signature}: RETURNS TABLE/SETOF with a UNION/SET-operation body requires exact output types"
            )));
        }
    }
    Ok(())
}

/// Rename a planned table-function body's outputs to the declared
/// column names and wrap per-column casts where the body type
/// differs from the declared type. Only `SELECT` shapes carry
/// projections that can be wrapped; UNION/SET shapes were
/// already required to match exactly at CREATE.
fn fixup_table_function_outputs(
    plan: &mut QueryPlan,
    declared: &[(String, SqlType)],
    signature: &str,
) -> Result<()> {
    if !matches!(plan, QueryPlan::Select(_)) {
        // Names flow from the left arm; rename there.
        match plan {
            QueryPlan::Union(u) => fixup_table_function_outputs(&mut u.left, declared, signature),
            QueryPlan::SetOp(s) => fixup_table_function_outputs(&mut s.left, declared, signature),
            QueryPlan::Values(v) => {
                v.output_names = declared.iter().map(|(n, _)| n.clone()).collect();
                Ok(())
            }
            QueryPlan::Select(_) => unreachable!(),
        }?;
        return Ok(());
    }
    let QueryPlan::Select(sel) = plan else {
        unreachable!()
    };
    if sel.projection.len() != declared.len() {
        return Err(Error::TypeError(format!(
            "function {signature} body returns {} column(s) but the declared return type has {}",
            sel.projection.len(),
            declared.len()
        )));
    }
    for (item, (declared_name, declared_ty)) in sel.projection.iter_mut().zip(declared.iter()) {
        if item.expr.ty() != *declared_ty {
            if !super::udf::castable(item.expr.ty(), *declared_ty) {
                return Err(Error::TypeError(format!(
                    "function {signature} body returns {} but the declared return type is {declared_ty}",
                    item.expr.ty()
                )));
            }
            let inner = std::mem::replace(&mut item.expr, Expr::Literal(Value::Null));
            item.expr = Expr::Cast {
                expr: Box::new(inner),
                target: *declared_ty,
            };
        }
        item.name = declared_name.clone();
    }
    Ok(())
}

/// Plan `CREATE [OR REPLACE] FUNCTION...`.
fn plan_create_function(
    engine: &crate::Engine,
    cf: &sast::CreateFunction,
    ctx: &PlanCtx,
) -> Result<LogicalPlan> {
    let (func, or_replace) = super::udf::UserFunction::from_ast(cf)?;
    validate_user_function(engine, &func, ctx)?;
    if let Some(existing) = engine.user_function_by_signature(&func.name, &func.arg_types()) {
        if !or_replace {
            return Err(Error::TableExists(format!(
                "function {} already exists",
                func.signature()
            )));
        }
        if !existing.ret.same_identity(&func.ret) {
            return Err(Error::TypeError(format!(
                "cannot change return type of existing function {} (PostgreSQL: \
                 hint: DROP FUNCTION {} first)",
                existing.signature(),
                existing.signature()
            )));
        }
    }
    Ok(LogicalPlan::CreateFunction { func, or_replace })
}

/// Plan `DROP FUNCTION [IF EXISTS] name[(types)][,...]`.
/// Signature resolution and dependency checks happen at execution
/// (they need the then-current registry, like view drops).
fn plan_drop_function(df: &sast::DropFunction) -> Result<LogicalPlan> {
    let mut targets = Vec::with_capacity(df.func_desc.len());
    for fd in &df.func_desc {
        // `DROP FUNCTION` targets the single user schema
        // (review F4): `pg_catalog.…` / other schemas do not
        // silently drop the public function.
        let qualifier = object_name_qualifier(&fd.name)?;
        if qualifier.iter().map(|s| s.as_str()).eq(["pg_catalog"]) {
            return Err(Error::TypeError(format!(
                "function {} does not exist in schema pg_catalog",
                object_name_last(&fd.name)?
            )));
        }
        check_function_schema(&qualifier)?;
        let name = object_name_last(&fd.name)?;
        let arg_types = match &fd.args {
            None => None,
            Some(args) => {
                let mut tys = Vec::with_capacity(args.len());
                for arg in args {
                    tys.push(sql_type_from_data_type(&arg.data_type)?);
                }
                Some(tys)
            }
        };
        targets.push((name, arg_types));
    }
    let cascade = matches!(df.drop_behavior, Some(sast::DropBehavior::Cascade));
    Ok(LogicalPlan::DropFunction {
        targets,
        if_exists: df.if_exists,
        cascade,
    })
}

// ---------------------------------------------------------------------------
// ALTER TABLE planning (design §4, task B3)
// ---------------------------------------------------------------------------
//
// Planning only: plans resolve against the catalog handle's current
// schema and produce the final schema + WAL op list; execution is
// task B5 (`execute_plan` returns Unsupported until then). Elements
// resolve sequentially against a working schema clone, so later
// elements see earlier ones (ADD then SET DEFAULT on the new column
// works; DROP then ADD of the same name gets a fresh id).

/// Raw (unresolved) ALTER element, converted from the sqlparser AST
/// or the pre-parser custom forms.
#[allow(clippy::large_enum_variant)]
enum RawAlterAction {
    AddColumn {
        /// Column definition with `id: 0` (assigned at resolution).
        def: ColumnDef,
        /// `DEFAULT <expr>` clause, if any.
        default_expr: Option<AstExpr>,
        /// `GENERATED ALWAYS AS (<expr>) STORED`, if any.
        generated_expr: Option<AstExpr>,
        /// `IF NOT EXISTS` was given.
        if_not_exists: bool,
        /// `NOT NULL` was declared on the new column.
        not_null: bool,
        /// Column-level `CHECK` clauses: `(constraint name, expr)`.
        checks: Vec<(Option<String>, AstExpr)>,
    },
    DropColumn {
        name: String,
        /// `IF EXISTS` was given: a missing column is skipped.
        if_exists: bool,
        /// `CASCADE` was given: dependent CHECK constraints drop too.
        cascade: bool,
    },
    SetNotNull {
        name: String,
    },
    DropNotNull {
        name: String,
    },
    AddCheck {
        /// Explicit `CONSTRAINT <name>`, if any.
        name: Option<String>,
        expr: AstExpr,
    },
    DropConstraint {
        name: String,
        if_exists: bool,
        #[allow(dead_code)]
        // recorded for the action trace; checks have no dependents to cascade into
        cascade: bool,
    },
    CopyColumn {
        src: String,
        dst: String,
    },
    RenameColumn {
        old: String,
        new: String,
    },
    RetypeColumn {
        name: String,
        new_ty: ColumnType,
        /// Typmod for a numeric target (`NUMERIC_UNCONSTRAINED`
        /// otherwise); tier-checked at conversion.
        new_typmod: i32,
        using: Option<AstExpr>,
    },
    SetDefault {
        name: String,
        /// `None` is only reachable via `SET DEFAULT NULL`-fallthrough;
        /// kept explicit for symmetry with `DropDefault`.
        expr: Option<AstExpr>,
    },
    DropDefault {
        name: String,
    },
    SetClustered {
        name: String,
        on: bool,
    },
    SetSorted {
        name: String,
        on: bool,
    },
    SetGrouped {
        name: String,
        on: bool,
    },
    ReorderColumns {
        names: Vec<String>,
    },
    RepairPartitions,
}

/// Plan a standard `ALTER TABLE` statement (sqlparser AST path).
/// `ts` carries the pre-parser-stripped `USING` expressions.
fn plan_alter_statement(
    engine: &crate::Engine,
    at: &sast::AlterTable,
    ts: &SharedTsCursor,
) -> Result<LogicalPlan> {
    if at.on_cluster.is_some() {
        return unsupported("ALTER TABLE ... ON CLUSTER");
    }
    if at.location.is_some() {
        return unsupported("ALTER TABLE ... SET LOCATION");
    }
    if at.table_type.is_some() {
        return unsupported("ALTER TABLE with a table type (ICEBERG/DYNAMIC/EXTERNAL/FOREIGN)");
    }
    let table = object_name_last(&at.name)?;
    // RENAME TABLE must be the only operation (design §4.3).
    let mut rename_to: Option<String> = None;
    for op in &at.operations {
        if let sast::AlterTableOperation::RenameTable { table_name } = op {
            if rename_to.is_some() || at.operations.len() > 1 {
                return unsupported("RENAME TABLE combined with other ALTER TABLE operations");
            }
            let new_name = match table_name {
                sast::RenameTableNameKind::To(name) | sast::RenameTableNameKind::As(name) => {
                    object_name_last(name)?
                }
            };
            rename_to = Some(new_name);
        }
    }
    if let Some(new_name) = rename_to {
        if !engine.table_exists(&table) {
            if at.if_exists {
                return Ok(LogicalPlan::Alter(Box::new(noop_alter_plan(&table, true))));
            }
            return Err(Error::TableNotFound(table));
        }
        validate_name(&new_name)?;
        if new_name == table {
            return Ok(LogicalPlan::Alter(Box::new(noop_alter_plan(
                &table,
                at.if_exists,
            ))));
        }
        if engine.table_exists(&new_name) {
            return Err(Error::TableExists(new_name));
        }
        return Ok(LogicalPlan::RenameTable {
            old: table,
            new: new_name,
        });
    }
    let handle = match engine.lookup_table(&table) {
        Ok(h) => h,
        Err(Error::TableNotFound(_)) if at.if_exists => {
            return Ok(LogicalPlan::Alter(Box::new(noop_alter_plan(&table, true))));
        }
        Err(e) => return Err(e),
    };
    let raw = convert_alter_operations(&at.operations, ts)?;
    Ok(LogicalPlan::Alter(Box::new(plan_alter_actions(
        engine,
        &handle,
        &table,
        at.if_exists,
        raw,
    )?)))
}

/// Plan a custom-form `ALTER TABLE` extracted by the pre-parser
/// (design §4.2): COPY COLUMN / REORDER COLUMNS / REPAIR PARTITIONS /
/// SET|DROP SORTED|GROUPED|CLUSTERED.
pub(crate) fn plan_alter_spec(engine: &crate::Engine, spec: AlterSpec) -> Result<LogicalPlan> {
    let handle = engine.lookup_table(&spec.table)?;
    let raw = match spec.action {
        AlterSpecAction::CopyColumn { src, dst } => {
            vec![RawAlterAction::CopyColumn { src, dst }]
        }
        AlterSpecAction::ReorderColumns { cols } => {
            vec![RawAlterAction::ReorderColumns { names: cols }]
        }
        AlterSpecAction::RepairPartitions => vec![RawAlterAction::RepairPartitions],
        AlterSpecAction::SetSorted { column, on } => {
            vec![RawAlterAction::SetSorted { name: column, on }]
        }
        AlterSpecAction::SetGrouped { column, on } => {
            vec![RawAlterAction::SetGrouped { name: column, on }]
        }
        AlterSpecAction::SetClustered { column, on } => {
            vec![RawAlterAction::SetClustered { name: column, on }]
        }
    };
    Ok(LogicalPlan::Alter(Box::new(plan_alter_actions(
        engine,
        &handle,
        &spec.table,
        false,
        raw,
    )?)))
}

/// The no-op plan returned for `IF EXISTS` on a missing table and
/// rename-to-self: `expected_version: 0` with an empty schema — B5
/// logs nothing for `noop` plans, so the placeholder fields are inert.
fn noop_alter_plan(table: &str, if_table_exists: bool) -> AlterPlan {
    AlterPlan {
        table: table.to_string(),
        table_id: crate::types::stable_table_id(table),
        expected_version: 0,
        final_schema: Vec::new(),
        final_cluster_by: None,
        ops: Vec::new(),
        actions: Vec::new(),
        if_table_exists,
        noop: true,
        repair_only: false,
        enforcement: EnforcementState::default(),
        validation: EnforcementState::default(),
    }
}

/// SQL type -> (storage type, typmod) for ALTER column definitions,
/// mirroring `plan_create` (including the fixed-tier numeric check).
fn alter_storage_ty(dt: &sast::DataType) -> Result<(ColumnType, i32)> {
    let sql_ty = sql_type_from_data_type(dt)?;
    let storage_ty = sql_ty
        .to_column_type()
        .ok_or_else(|| Error::Unsupported(format!("column type {dt}")))?;
    let typmod =
        checked_numeric_typmod(storage_ty, sql_ty.typmod().unwrap_or(NUMERIC_UNCONSTRAINED))?;
    let typmod = if storage_ty == ColumnType::Symbol {
        declared_symbol_typmod(dt).unwrap_or(typmod)
    } else {
        typmod
    };
    Ok((storage_ty, typmod))
}

/// Convert one ADD COLUMN column definition: only a `DEFAULT` option
/// is supported (design §4.4); everything else is Unsupported.
fn alter_add_column(def: &sast::ColumnDef, if_not_exists: bool) -> Result<RawAlterAction> {
    // Serial pseudo-types expand only in CREATE (design §10.7). ACCEPTING
    // them here would silently create a plain INTEGER column with no
    // sequence, which is especially misleading in Raft mode where serial
    // is refused outright (review issue 1). Refuse with 0A000 (`Unsupported`).
    if is_serial_type(&def.data_type) {
        return Err(Error::Unsupported(
            "ADD COLUMN with a serial type is not supported".to_string(),
        ));
    }
    let mut default_expr = None;
    let mut generated_expr: Option<AstExpr> = None;
    let mut not_null = false;
    let mut checks: Vec<(Option<String>, AstExpr)> = Vec::new();
    for opt in &def.options {
        match &opt.option {
            sast::ColumnOption::Default(expr) => {
                if default_expr.is_some() {
                    return Err(Error::Parse("duplicate DEFAULT clause".to_string()));
                }
                default_expr = Some(expr.clone());
            }
            sast::ColumnOption::NotNull => not_null = true,
            sast::ColumnOption::Null => {}
            sast::ColumnOption::Check(cc) => {
                let name = opt
                    .name
                    .clone()
                    .or_else(|| cc.name.clone())
                    .map(|i| norm_ident(&i));
                checks.push((name, (*cc.expr).clone()));
            }
            sast::ColumnOption::ForeignKey(_) => {
                return Err(Error::Unsupported(
                    "FOREIGN KEY / REFERENCES in ADD COLUMN is not supported yet (refused with 0A000 instead of silently accepted)"
                        .to_string(),
                ));
            }
            sast::ColumnOption::Generated {
                generation_expr: Some(expr),
                generation_expr_mode,
                generated_as,
                ..
            } => {
                let stored = matches!(
                    generation_expr_mode,
                    Some(sast::GeneratedExpressionMode::Stored)
                ) || matches!(generated_as, sast::GeneratedAs::ExpStored);
                if !stored {
                    return unsupported(
                        "only GENERATED ALWAYS AS (...) STORED columns are supported (VIRTUAL is not)",
                    );
                }
                if generated_expr.is_some() {
                    return type_error("multiple GENERATED clauses for one column");
                }
                generated_expr = Some(expr.clone());
            }
            sast::ColumnOption::Generated { .. } => {
                return unsupported(
                    "GENERATED columns without an expression (identity columns) are not supported",
                );
            }
            other => {
                return unsupported(format!("ADD COLUMN option {other}"));
            }
        }
    }
    if generated_expr.is_some() && default_expr.is_some() {
        return type_error(format!(
            "column {:?} has both a GENERATED expression and a DEFAULT",
            def.name.value
        ));
    }
    let (ty, typmod) = alter_storage_ty(&def.data_type)?;
    Ok(RawAlterAction::AddColumn {
        def: ColumnDef {
            name: norm_ident(&def.name),
            ty,
            id: 0,
            default: None,
            typmod,
        },
        default_expr,
        generated_expr,
        if_not_exists,
        not_null,
        checks,
    })
}

/// Convert sqlparser ALTER operations to raw actions. RENAME TABLE
/// is handled by the caller; CHANGE/MODIFY COLUMN and every other
/// operation are Unsupported (design §4.2 supported set).
/// USING expressions were stripped by the pre-parser (the generic
/// dialect cannot parse them) and arrive via the cursor queue in
/// operation order.
fn convert_alter_operations(
    ops: &[sast::AlterTableOperation],
    ts: &SharedTsCursor,
) -> Result<Vec<RawAlterAction>> {
    let mut raw = Vec::new();
    for op in ops {
        match op {
            sast::AlterTableOperation::AddColumn {
                if_not_exists,
                column_def,
                ..
            } => {
                raw.push(alter_add_column(column_def, *if_not_exists)?);
            }
            sast::AlterTableOperation::DropColumn {
                column_names,
                if_exists,
                drop_behavior,
                ..
            } => {
                let cascade = matches!(drop_behavior, Some(sast::DropBehavior::Cascade));
                for name in column_names {
                    raw.push(RawAlterAction::DropColumn {
                        name: norm_ident(name),
                        if_exists: *if_exists,
                        cascade,
                    });
                }
            }
            sast::AlterTableOperation::AddConstraint {
                constraint,
                not_valid,
            } => match constraint {
                sast::TableConstraint::Check(cc) => {
                    if *not_valid {
                        return unsupported("ADD CONSTRAINT ... CHECK NOT VALID is not supported");
                    }
                    if cc.no_inherit {
                        return unsupported("CHECK ... NO INHERIT is not supported");
                    }
                    raw.push(RawAlterAction::AddCheck {
                        name: cc.name.clone().map(|i| norm_ident(&i)),
                        expr: (*cc.expr).clone(),
                    });
                }
                sast::TableConstraint::ForeignKey(_) => {
                    return Err(Error::Unsupported(
                            "FOREIGN KEY constraints are not supported yet (refused with 0A000 instead of silently accepted)"
                                .to_string(),
                        ));
                }
                other => {
                    return unsupported(format!("ALTER TABLE ADD CONSTRAINT {other}"));
                }
            },
            sast::AlterTableOperation::DropConstraint {
                name,
                if_exists,
                drop_behavior,
            } => {
                raw.push(RawAlterAction::DropConstraint {
                    name: norm_ident(name),
                    if_exists: *if_exists,
                    cascade: matches!(drop_behavior, Some(sast::DropBehavior::Cascade)),
                });
            }
            sast::AlterTableOperation::AlterColumn { column_name, op } => {
                let name = norm_ident(column_name);
                match op {
                    sast::AlterColumnOperation::SetDefault { value } => {
                        raw.push(RawAlterAction::SetDefault {
                            name,
                            expr: Some(value.clone()),
                        });
                    }
                    sast::AlterColumnOperation::DropDefault => {
                        raw.push(RawAlterAction::DropDefault { name });
                    }
                    sast::AlterColumnOperation::SetNotNull => {
                        raw.push(RawAlterAction::SetNotNull { name });
                    }
                    sast::AlterColumnOperation::DropNotNull => {
                        raw.push(RawAlterAction::DropNotNull { name });
                    }
                    sast::AlterColumnOperation::SetDataType {
                        data_type, using, ..
                    } => {
                        let using = match using {
                            Some(u) => Some(u.clone()),
                            None => match super::ts_syntax::lock_cursor(ts).pop_alter_using() {
                                Some(text) => Some(parse_alter_using_text(&text)?),
                                None => None,
                            },
                        };
                        if is_serial_type(data_type) {
                            return Err(Error::Unsupported(
                                "retyping a column to a serial type is not supported".to_string(),
                            ));
                        }
                        let (new_ty, new_typmod) = alter_storage_ty(data_type)?;
                        raw.push(RawAlterAction::RetypeColumn {
                            name,
                            new_ty,
                            new_typmod,
                            using,
                        });
                    }
                    other => {
                        // `SET NOT NULL` / `DROP NOT NULL` are accepted as
                        // metadata-only no-ops (N13), like clients' DDL
                        // migration scripts expect.
                        let text = other.to_string().to_ascii_uppercase();
                        if !text.contains("NOT NULL") {
                            return unsupported(format!("ALTER COLUMN {other}"));
                        }
                    }
                }
            }
            sast::AlterTableOperation::RenameColumn {
                old_column_name,
                new_column_name,
            } => {
                raw.push(RawAlterAction::RenameColumn {
                    old: norm_ident(old_column_name),
                    new: norm_ident(new_column_name),
                });
            }
            sast::AlterTableOperation::RenameTable { .. } => {
                // Handled by the caller (sole op) or rejected (mixed).
                return unsupported("RENAME TABLE");
            }
            other => {
                return unsupported(format!("{other}"));
            }
        }
    }
    Ok(raw)
}

/// Id of the designated timestamp column (first TIMESTAMP), if any.
fn designated_col_id(schema: &[ColumnDef]) -> Option<u32> {
    schema
        .iter()
        .find(|c| c.is_timestamp_column())
        .map(|c| c.id)
}

/// Working-schema column lookup: exact name first, then
/// case-insensitive (mirrors expression column resolution).
fn find_working(schema: &[ColumnDef], name: &str) -> Option<usize> {
    schema.iter().position(|c| c.name == name).or_else(|| {
        schema
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(name))
    })
}

fn resolve_working(schema: &[ColumnDef], name: &str) -> Result<usize> {
    find_working(schema, name)
        .ok_or_else(|| Error::UnknownColumn(format!("column {name:?} does not exist")))
}

/// Implicit (no-USING) retype conversions, exactly as design §4.4
/// lists them, extended to the narrow numeric types: identity,
/// conversions among the integer family (smallint/integer/bigint)
/// and among real/double, integer<->float-family conversions in
/// either direction, bool<->any numeric, and long<->timestamp.
/// Every pair is listed explicitly (no catch-all) so a future
/// `ColumnType` variant must be classified here deliberately;
/// range checking itself happens in the conversion
/// (`schema_alter` scalar matrix / `push_typed`), never at plan
/// time. Conversions to/from symbol and to/from timestamp (other
/// than long) require USING; numeric conversions are assignment
/// casts in PG and are implicit (task N3).
fn implicit_retype_ok(from: ColumnType, to: ColumnType) -> bool {
    use ColumnType::*;
    if from == to {
        return true;
    }
    match (from, to) {
        (Bool, Short | Int | Long | Real | Float) => true,
        (Short | Int | Long | Real | Float, Bool) => true,
        (Short | Int | Long, Short | Int | Long | Real | Float) => true,
        (Real | Float, Short | Int | Long | Real | Float) => true,
        (Long, Timestamp) | (Timestamp, Long) => true,
        // Exact-decimal conversions are assignment casts in PG
        // (int/float <-> numeric, numeric <-> numeric typmod change);
        // range/precision checking happens in the conversion.
        (Short | Int | Long | Real | Float, Numeric) => true,
        (Numeric, Short | Int | Long | Real | Float) => true,
        (Bool, Bool | Symbol | Timestamp | Numeric)
        | (Short | Int | Real | Float, Symbol | Timestamp)
        | (Long, Symbol)
        | (Symbol, Bool | Short | Int | Long | Real | Float | Symbol | Timestamp | Numeric)
        | (Timestamp, Bool | Short | Int | Real | Float | Symbol | Timestamp | Numeric)
        | (Numeric, Bool | Symbol | Timestamp | Numeric) => false,
        // UUID has no implicit conversion to or from any other type in
        // v1 (identity is handled above); such retypes require USING.
        (Uuid, _) | (_, Uuid) => false,
    }
}

/// Validate one CHECK expression against `schema` and build its
/// [`CheckDef`]: the expression must plan over the schema and be
/// boolean-typed. Unnamed constraints get PostgreSQL's default
/// name (`{table}_{col}_check` for a column check, `{table}_check`
/// for a table check), suffixed `_1`, `_2`, ÔÇª on collision; an
/// explicit name that is already taken is an error.
fn plan_check_def(
    engine: &crate::Engine,
    schema: &[ColumnDef],
    table: &str,
    explicit_name: Option<String>,
    ast: &AstExpr,
    default_col: Option<&str>,
    taken: &[String],
) -> Result<CheckDef> {
    let planned = plan_check_expr(engine, schema, ast)?;
    super::constraints::require_bool_expr(&planned, "CHECK constraint expression")?;
    let mut columns: Vec<String> = Vec::new();
    for col in super::constraints::distinct_column_exprs(&planned) {
        if let Expr::Column { idx, .. } = col {
            if let Some(def) = schema.get(idx) {
                if !columns.contains(&def.name) {
                    columns.push(def.name.clone());
                }
            }
        }
    }
    let name = match explicit_name {
        Some(n) => {
            if taken.iter().any(|t| t == &n) {
                return Err(Error::DuplicateObject(format!(
                    "constraint {n:?} for relation {table:?} already exists"
                )));
            }
            n
        }
        None => {
            // PostgreSQL derives an unnamed CHECK's name from its single
            // referenced column (or the table when it references zero or
            // several columns), regardless of whether the CHECK was
            // written inline or as a table constraint.
            let base = match default_col.map(str::to_string).or_else(|| {
                if columns.len() == 1 {
                    Some(columns[0].clone())
                } else {
                    None
                }
            }) {
                Some(c) => format!("{table}_{c}_check"),
                None => format!("{table}_check"),
            };
            let mut candidate = base.clone();
            let mut n = 1;
            while taken.iter().any(|t| t == &candidate) {
                candidate = format!("{base}{n}");
                n += 1;
            }
            candidate
        }
    };
    Ok(CheckDef {
        name,
        expr_sql: ast.to_string(),
        columns,
    })
}

/// Sequentially resolve raw ALTER actions against the handle's
/// current schema (design §4.4/§4.7 invariants).
fn plan_alter_actions(
    engine: &crate::Engine,
    handle: &super::TableHandle,
    table: &str,
    if_table_exists: bool,
    raw_actions: Vec<RawAlterAction>,
) -> Result<AlterPlan> {
    let mut initial = handle.schema().to_vec();
    normalize_column_ids(&mut initial);
    let initial_cluster_idx: Option<usize> = match handle.cluster_by() {
        Some(name) => find_working(&initial, name),
        None => None,
    };
    let initial_designated = designated_col_id(&initial);
    // Stable ids of the PRIMARY KEY columns: ALTER must never drop,
    // rename or retype them (the `.primarykey` file and the WAL
    // CreateTable payload address key columns by id, and keyed
    // enforcement assumes the key still names live columns).
    let pk_ids: Vec<u32> = handle
        .primary_key()
        .iter()
        .filter_map(|name| initial.iter().find(|c| &c.name == name))
        .map(|c| c.id)
        .collect();
    let mut working = initial.clone();
    let mut cluster_id: Option<u32> = initial_cluster_idx.map(|i| initial[i].id);
    // Monotonic: a DROP then ADD of the same name in one statement
    // must never reuse the dropped id in the ops list.
    let mut next_id: u32 = initial.iter().map(|c| c.id).max().unwrap_or(0) + 1;
    let mut ops: Vec<AlterOp> = Vec::new();
    let mut actions: Vec<AlterAction> = Vec::new();
    let mut repair_only = false;
    // Working enforcement state (NOT NULL / CHECK / volatile
    // defaults), carried into the plan and published by the
    // executor; `validation` collects the additions that must be
    // checked against existing data before the ALTER applies.
    let mut enforcement = handle.enforcement();
    let initial_enforcement = enforcement.clone();
    let mut validation = EnforcementState::default();
    let dict = engine.symbol_snapshot();
    let now_ns = wall_now_ns();

    for raw in raw_actions {
        match raw {
            RawAlterAction::AddColumn {
                def,
                default_expr,
                generated_expr,
                if_not_exists,
                not_null,
                checks,
            } => {
                if find_working(&working, &def.name).is_some() {
                    if if_not_exists {
                        continue;
                    }
                    return Err(Error::DuplicateColumn(format!(
                        "column {:?} already exists",
                        def.name
                    )));
                }
                validate_name(&def.name)?;
                // A first TIMESTAMP would silently become the
                // designated column (design §4.7).
                if def.is_timestamp_column() && designated_col_id(&working).is_none() {
                    return Err(Error::DependentColumn(format!(
                        "cannot add TIMESTAMP column {:?} to table {table:?} with no designated timestamp column",
                        def.name
                    )));
                }
                let generated_sql = if let Some(gen_expr) = &generated_expr {
                    let mut planning_schema = working.clone();
                    let new_idx = planning_schema.len();
                    planning_schema.push(ColumnDef {
                        id: 0,
                        default: None,
                        ..def.clone()
                    });
                    let planned = plan_generated_expr(engine, &planning_schema, gen_expr)?;
                    if !default_result_pushable(planned.ty(), def.ty) {
                        return type_error(format!(
                            "GENERATED expression for column {:?} has result type {:?} which cannot be stored in a {} column",
                            def.name,
                            planned.ty(),
                            def.ty
                        ));
                    }
                    let generated_ids: Vec<u32> =
                        enforcement.generated.iter().map(|(gid, _)| *gid).collect();
                    for col in super::constraints::distinct_column_exprs(&planned) {
                        if let Expr::Column { idx: ref_idx, .. } = col {
                            if ref_idx == new_idx
                                || planning_schema
                                    .get(ref_idx)
                                    .is_some_and(|c| generated_ids.contains(&c.id))
                            {
                                return Err(Error::InvalidObjectDefinition(format!(
                                    "cannot use generated column {:?} in column generation expression",
                                    planning_schema
                                        .get(ref_idx)
                                        .map(|c| c.name.as_str())
                                        .unwrap_or(&def.name)
                                )));
                            }
                        }
                    }
                    Some(gen_expr.to_string())
                } else {
                    None
                };
                let (default, expr_default_sql) = if generated_sql.is_some() {
                    (None, None)
                } else {
                    match &default_expr {
                        Some(expr) => {
                            match classify_default(engine, def.ty, def.typmod, expr, &dict, now_ns)?
                            {
                                ClassifiedDefault::Const(d) => (d, None),
                                ClassifiedDefault::Expr(sql) => (None, Some(sql)),
                            }
                        }
                        None => (None, None),
                    }
                };
                let col_name = def.name.clone();
                let id = next_id;
                next_id += 1;
                // ADD COLUMN... NOT NULL without a usable default
                // would leave NULLs in existing rows (23502).
                if not_null
                    && default.is_none()
                    && expr_default_sql.is_none()
                    && generated_sql.is_none()
                    && handle.row_count_total() > 0
                {
                    return Err(Error::NotNull(format!(
                        "column \"{col_name}\" of relation \"{table}\" contains null values \
                         (ADD COLUMN ... NOT NULL requires a non-null DEFAULT on a non-empty table)"
                    )));
                }
                working.push(ColumnDef {
                    id,
                    default: default.clone(),
                    ..def
                });
                if not_null && !enforcement.not_null.contains(&id) {
                    enforcement.not_null.push(id);
                    validation.not_null.push(id);
                }
                if let Some(sql) = expr_default_sql.clone() {
                    enforcement.expr_defaults.retain(|(i, _)| *i != id);
                    enforcement.expr_defaults.push((id, sql));
                }
                if let Some(sql) = generated_sql.clone() {
                    enforcement.generated.retain(|(i, _)| *i != id);
                    enforcement.generated.push((id, sql));
                }
                for (check_name, check_expr) in &checks {
                    let mut taken: Vec<String> =
                        enforcement.checks.iter().map(|c| c.name.clone()).collect();
                    if handle.is_keyed() {
                        taken.push(format!("{table}_pkey"));
                    }
                    let defn = plan_check_def(
                        engine,
                        &working,
                        table,
                        check_name.clone(),
                        check_expr,
                        Some(&col_name),
                        &taken,
                    )?;
                    enforcement.checks.push(defn.clone());
                    validation.checks.push(defn);
                }
                let op = if let Some(expr) = generated_sql {
                    AlterOp::AddColumnGenerated { id, expr }
                } else if let Some(expr) = expr_default_sql {
                    // ship the leader-resolved instant literal
                    // for statement-constant temporal fills so
                    // follower replay materialises the same bytes
                    // (see `resolved_temporal_fill_literal`). The
                    // enforcement default registered above keeps the
                    // original expression for future inserts.
                    let expr = crate::schema_alter::resolved_temporal_fill_literal(
                        working.last().expect("column just pushed"),
                        &expr,
                        engine,
                        &dict,
                        now_ns,
                    )
                    .unwrap_or(expr);
                    AlterOp::AddColumnExprDefault { id, expr }
                } else {
                    AlterOp::AddColumn { id }
                };
                ops.push(op);
                actions.push(AlterAction::AddColumn {
                    column: col_name,
                    column_id: id,
                    ty: def.ty,
                    default,
                });
            }
            RawAlterAction::DropColumn {
                name,
                if_exists,
                cascade,
            } => {
                // `IF EXISTS` skips a missing column (PostgreSQL issues a
                // notice and succeeds); without it the error is kept. A
                // skipped action emits no op and leaves `working`
                // untouched, so later actions in the same ALTER resolve
                // against the correct schema (mirrors ADD... IF NOT EXISTS).
                let idx = if let Some(idx) = find_working(&working, &name) {
                    idx
                } else if if_exists {
                    continue;
                } else {
                    return Err(Error::UnknownColumn(format!(
                        "column {name:?} does not exist"
                    )));
                };
                let (id, col_name) = (working[idx].id, working[idx].name.clone());
                if designated_col_id(&working) == Some(id) {
                    return Err(Error::DependentColumn(format!(
                        "cannot drop the designated timestamp column {col_name:?}"
                    )));
                }
                if cluster_id == Some(id) {
                    return Err(Error::DependentColumn(format!(
                        "cannot drop the clustered column {col_name:?}"
                    )));
                }
                if pk_ids.contains(&id) {
                    return Err(Error::DependentColumn(format!(
                        "cannot drop PRIMARY KEY column {col_name:?} (drop the table's PRIMARY KEY first — not supported; see USER-GUIDE)"
                    )));
                }
                // Dependency check (PostgreSQL 2BP01): a column used
                // by a CHECK or another column's GENERATED expression
                // cannot drop without CASCADE. CASCADE drops dependent
                // generated columns entirely (and recursively anything
                // depending on them), matching PostgreSQL.
                let mut drop_ids: Vec<u32> = vec![id];
                loop {
                    let mut changed = false;
                    for (gid, sql) in enforcement.generated.clone() {
                        if drop_ids.contains(&gid) {
                            continue;
                        }
                        if let Ok(ast) = parse_alter_using_text(&sql) {
                            if let Ok(planned) = validate_alter_using(engine, &working, &ast) {
                                for col in super::constraints::distinct_column_exprs(&planned) {
                                    if let Expr::Column { idx, .. } = col {
                                        if working
                                            .get(idx)
                                            .is_some_and(|c| drop_ids.contains(&c.id))
                                        {
                                            drop_ids.push(gid);
                                            changed = true;
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    if !changed {
                        break;
                    }
                }
                let dependent_generated: Vec<u32> =
                    drop_ids.iter().copied().filter(|gid| *gid != id).collect();
                let dropped_names: Vec<String> = drop_ids
                    .iter()
                    .filter_map(|did| {
                        working
                            .iter()
                            .find(|c| c.id == *did)
                            .map(|c| c.name.clone())
                    })
                    .collect();
                let dependent_checks: Vec<String> = enforcement
                    .checks
                    .iter()
                    .filter(|c| c.columns.iter().any(|x| dropped_names.contains(x)))
                    .map(|c| c.name.clone())
                    .collect();
                let dependent_uniques: Vec<String> = enforcement
                    .uniques
                    .iter()
                    .filter(|u| u.columns.iter().any(|x| dropped_names.contains(x)))
                    .map(|u| u.name.clone())
                    .collect();
                if (!dependent_checks.is_empty()
                    || !dependent_uniques.is_empty()
                    || !dependent_generated.is_empty())
                    && !cascade
                {
                    let what = if !dependent_checks.is_empty() {
                        format!("constraint {:?}", dependent_checks[0])
                    } else if !dependent_uniques.is_empty() {
                        format!("constraint {:?}", dependent_uniques[0])
                    } else {
                        "a GENERATED column expression".to_string()
                    };
                    return Err(Error::DependentColumn(format!(
                        "cannot drop column {col_name:?} because {what} depends on it \
                         (use DROP COLUMN ... CASCADE to drop the dependent constraint)"
                    )));
                }
                if cascade {
                    enforcement
                        .checks
                        .retain(|c| !dependent_checks.contains(&c.name));
                    enforcement
                        .uniques
                        .retain(|u| !dependent_uniques.contains(&u.name));
                    enforcement
                        .generated
                        .retain(|(gid, _)| !drop_ids.contains(gid));
                    enforcement.not_null.retain(|x| !drop_ids.contains(x));
                    enforcement
                        .expr_defaults
                        .retain(|(i, _)| !drop_ids.contains(i));
                    for gid in &drop_ids {
                        let Some(gcol) = working.iter().find(|c| c.id == *gid) else {
                            continue;
                        };
                        let gname = gcol.name.clone();
                        working.retain(|c| c.id != *gid);
                        ops.push(AlterOp::DropColumn { id: *gid });
                        actions.push(AlterAction::DropColumn {
                            column: gname,
                            column_id: *gid,
                        });
                    }
                } else {
                    enforcement.not_null.retain(|x| *x != id);
                    enforcement.expr_defaults.retain(|(i, _)| *i != id);
                    enforcement.generated.retain(|(gid, _)| *gid != id);
                    working.remove(idx);
                    ops.push(AlterOp::DropColumn { id });
                    actions.push(AlterAction::DropColumn {
                        column: col_name,
                        column_id: id,
                    });
                }
            }
            RawAlterAction::CopyColumn { src, dst } => {
                // Design §4.4: dst is a NEW column (fresh id, appended,
                // type copied from src, default None) — not an existing
                // column to overwrite.
                let src_idx = resolve_working(&working, &src)?;
                if find_working(&working, &dst).is_some() {
                    // Covers src == dst as well (dst is the src itself).
                    return Err(Error::DuplicateColumn(format!(
                        "column {:?} already exists",
                        dst
                    )));
                }
                validate_name(&dst)?;
                let (src_id, src_ty, src_name, src_typmod) = (
                    working[src_idx].id,
                    working[src_idx].ty,
                    working[src_idx].name.clone(),
                    working[src_idx].typmod,
                );
                let dst_id = next_id;
                next_id += 1;
                working.push(ColumnDef {
                    name: dst.clone(),
                    ty: src_ty,
                    id: dst_id,
                    default: None,
                    typmod: src_typmod,
                });
                ops.push(AlterOp::CopyColumn { dst_id, src_id });
                actions.push(AlterAction::CopyColumn {
                    src: src_name,
                    src_id,
                    dst,
                    dst_id,
                });
            }
            RawAlterAction::RenameColumn { old, new } => {
                // Design §4.4: metadata-only by column id; the new
                // name must validate and not collide (42701).
                let idx = resolve_working(&working, &old)?;
                validate_name(&new)?;
                let (id, col_name) = (working[idx].id, working[idx].name.clone());
                if new == col_name {
                    continue; // rename to self: records nothing
                }
                if let Some(other) = find_working(&working, &new) {
                    if other != idx {
                        return Err(Error::DuplicateColumn(format!(
                            "column {:?} already exists",
                            new
                        )));
                    }
                }
                if pk_ids.contains(&id) {
                    return Err(Error::DependentColumn(format!(
                        "cannot rename PRIMARY KEY column {col_name:?} (keyed ALTERs that move key columns are refused; see USER-GUIDE)"
                    )));
                }
                working[idx].name = new.clone();
                // Stored CHECK/generated expression text follows the
                // rename (volatile defaults cannot reference columns).
                for check in enforcement.checks.iter_mut() {
                    check.expr_sql =
                        super::constraints::rename_ident_in_expr(&check.expr_sql, &col_name, &new);
                    for c in check.columns.iter_mut() {
                        if *c == col_name {
                            *c = new.clone();
                        }
                    }
                }
                for (_, sql) in enforcement.generated.iter_mut() {
                    *sql = super::constraints::rename_ident_in_expr(sql, &col_name, &new);
                }
                for u in enforcement.uniques.iter_mut() {
                    for c in u.columns.iter_mut() {
                        if *c == col_name {
                            *c = new.clone();
                        }
                    }
                }
                actions.push(AlterAction::RenameColumn {
                    column: col_name,
                    column_id: id,
                    new_name: new,
                });
            }
            RawAlterAction::RetypeColumn {
                name,
                new_ty,
                new_typmod,
                using,
            } => {
                let idx = resolve_working(&working, &name)?;
                let (id, old_ty, old_typmod, col_name) = (
                    working[idx].id,
                    working[idx].ty,
                    working[idx].typmod,
                    working[idx].name.clone(),
                );
                if designated_col_id(&working) == Some(id) {
                    // Designated id is immutable (design §4.7):
                    // identity without USING is a noop; anything
                    // else (different type, or USING at all) is
                    // Unsupported.
                    if new_ty != ColumnType::Timestamp || using.is_some() {
                        return unsupported(format!(
                            "retyping the designated timestamp column {col_name:?}"
                        ));
                    }
                    continue;
                }
                if pk_ids.contains(&id) {
                    // Identity retype without USING is a noop (same
                    // shape as the clustered-column rule below);
                    // anything else would silently change key
                    // encoding/equality, so it is refused.
                    let identity = using.is_none()
                        && new_ty == old_ty
                        && (new_ty != ColumnType::Numeric || old_typmod == new_typmod);
                    if identity {
                        continue;
                    }
                    return Err(Error::DependentColumn(format!(
                        "cannot retype PRIMARY KEY column {col_name:?} (key columns keep their type on keyed tables; see USER-GUIDE)"
                    )));
                }
                if enforcement.generated.iter().any(|(gid, _)| *gid == id) {
                    return Err(Error::DependentColumn(format!(
                        "cannot retype GENERATED column {col_name:?} (drop and re-add the column instead)"
                    )));
                }
                // PostgreSQL refuses to change the type of a column that
                // a GENERATED expression depends on (0A000): the stored
                // expression's result type would otherwise go stale.
                // Resolve each generated expression against the working
                // schema and test whether it reads this column id (F3).
                for (_, expr_sql) in &enforcement.generated {
                    if let Ok(ast) = parse_alter_using_text(expr_sql) {
                        if let Ok(planned) = plan_generated_expr(engine, &working, &ast) {
                            let reads_this = super::constraints::distinct_column_exprs(&planned)
                                .iter()
                                .any(|c| {
                                    matches!(c, Expr::Column { idx, .. }
                                        if working.get(*idx).is_some_and(|d| d.id == id))
                                });
                            if reads_this {
                                return unsupported(format!(
                                    "cannot alter type of a column used by a generated column: {col_name:?}"
                                ));
                            }
                        }
                    }
                }
                if cluster_id == Some(id) && new_ty != ColumnType::Symbol {
                    return Err(Error::DependentColumn(format!(
                        "cannot retype clustered column {col_name:?} away from SYMBOL"
                    )));
                }
                if cluster_id == Some(id)
                    && new_ty == ColumnType::Symbol
                    && matches!(
                        crate::types::decode_symbol_typmod(new_typmod),
                        crate::types::DeclaredSymbolType::Text
                            | crate::types::DeclaredSymbolType::Varchar(_)
                            | crate::types::DeclaredSymbolType::Bpchar(_)
                            | crate::types::DeclaredSymbolType::Json
                            | crate::types::DeclaredSymbolType::Jsonb
                            | crate::types::DeclaredSymbolType::Name
                    )
                {
                    return Err(Error::DependentColumn(format!(
                        "cannot retype clustered column {col_name:?} to TEXT/VARCHAR \
                         (issue #226): drop the clustering first"
                    )));
                }
                let using_sql = match &using {
                    Some(expr) => {
                        let planned = validate_alter_using(engine, &working, expr)?;
                        if !using_result_pushable(planned.ty(), new_ty) {
                            return type_error(format!(
                                "USING expression result type {:?} cannot be stored in column {col_name:?}",
                                planned.ty()
                            ));
                        }
                        Some(expr.to_string())
                    }
                    None => {
                        if old_ty == new_ty
                            && (new_ty != ColumnType::Numeric || old_typmod == new_typmod)
                        {
                            continue; // identity retype without USING: noop
                        }
                        if !implicit_retype_ok(old_ty, new_ty) {
                            return type_error(format!(
                                "cannot retype column {col_name:?} from {old_ty:?} to {new_ty:?} without USING"
                            ));
                        }
                        None
                    }
                };
                working[idx].ty = new_ty;
                // Only numeric columns carry a typmod
                // (`validate_schema` rejects it elsewhere); a retype
                // to numeric installs the new typmod (a typmod-only
                // change is a real retype, not a noop).
                working[idx].typmod = if new_ty == ColumnType::Numeric {
                    new_typmod
                } else {
                    NUMERIC_UNCONSTRAINED
                };
                if old_ty != new_ty || old_typmod != working[idx].typmod {
                    // Defaults are typed values and no cast rule is
                    // specified for them: a type (or typmod) change
                    // drops the column default (constant and
                    // expression alike).
                    working[idx].default = None;
                    enforcement.expr_defaults.retain(|(i, _)| *i != id);
                }
                ops.push(AlterOp::RetypeColumn {
                    id,
                    using_sql: using_sql.clone(),
                });
                actions.push(AlterAction::RetypeColumn {
                    column: col_name,
                    column_id: id,
                    from: old_ty,
                    to: new_ty,
                    using_sql,
                });
            }
            RawAlterAction::SetDefault { name, expr } => {
                let idx = resolve_working(&working, &name)?;
                let (id, ty, typmod, col_name) = (
                    working[idx].id,
                    working[idx].ty,
                    working[idx].typmod,
                    working[idx].name.clone(),
                );
                let (default, expr_default_sql) = match &expr {
                    Some(e) => match classify_default(engine, ty, typmod, e, &dict, now_ns)? {
                        ClassifiedDefault::Const(d) => (d, None),
                        ClassifiedDefault::Expr(sql) => (None, Some(sql)),
                    },
                    None => (None, None),
                };
                working[idx].default = default.clone();
                enforcement.expr_defaults.retain(|(i, _)| *i != id);
                if let Some(sql) = expr_default_sql {
                    enforcement.expr_defaults.push((id, sql));
                }
                // Schema-only change: no WAL op; rides in final_schema.
                actions.push(AlterAction::SetDefault {
                    column: col_name,
                    column_id: id,
                    default,
                });
            }
            RawAlterAction::DropDefault { name } => {
                let idx = resolve_working(&working, &name)?;
                let (id, col_name) = (working[idx].id, working[idx].name.clone());
                working[idx].default = None;
                enforcement.expr_defaults.retain(|(i, _)| *i != id);
                actions.push(AlterAction::DropDefault {
                    column: col_name,
                    column_id: id,
                });
            }
            RawAlterAction::SetNotNull { name } => {
                let idx = resolve_working(&working, &name)?;
                let (id, col_name) = (working[idx].id, working[idx].name.clone());
                if !enforcement.not_null.contains(&id) {
                    enforcement.not_null.push(id);
                    // Existing data must be validated before apply
                    // (executor scans; 23502 on any NULL).
                    validation.not_null.push(id);
                }
                actions.push(AlterAction::SetNotNull {
                    column: col_name,
                    column_id: id,
                });
            }
            RawAlterAction::DropNotNull { name } => {
                let idx = resolve_working(&working, &name)?;
                let (id, col_name) = (working[idx].id, working[idx].name.clone());
                enforcement.not_null.retain(|x| *x != id);
                actions.push(AlterAction::DropNotNull {
                    column: col_name,
                    column_id: id,
                });
            }
            RawAlterAction::AddCheck { name, expr } => {
                let mut taken: Vec<String> =
                    enforcement.checks.iter().map(|c| c.name.clone()).collect();
                taken.extend(enforcement.uniques.iter().map(|u| u.name.clone()));
                if handle.is_keyed() {
                    taken.push(
                        enforcement
                            .pk_name
                            .clone()
                            .unwrap_or_else(|| format!("{table}_pkey")),
                    );
                }
                let defn = plan_check_def(engine, &working, table, name, &expr, None, &taken)?;
                let constraint_name = defn.name.clone();
                enforcement.checks.push(defn.clone());
                validation.checks.push(defn);
                actions.push(AlterAction::AddConstraint {
                    name: constraint_name,
                });
            }
            RawAlterAction::DropConstraint {
                name,
                if_exists,
                cascade: _,
            } => {
                if let Some(pos) = enforcement.checks.iter().position(|c| c.name == name) {
                    enforcement.checks.remove(pos);
                    actions.push(AlterAction::DropConstraint { name });
                } else if let Some(pos) = enforcement.uniques.iter().position(|u| u.name == name) {
                    // Dropping a UNIQUE constraint drops its backing
                    // unique index at publish time (see
                    // `publish_enforcement` reconciliation).
                    enforcement.uniques.remove(pos);
                    actions.push(AlterAction::DropConstraint { name });
                } else if handle.is_keyed()
                    && (name == format!("{table}_pkey")
                        || enforcement.pk_name.as_deref() == Some(name.as_str()))
                {
                    return Err(Error::DependentColumn(format!(
                        "cannot drop PRIMARY KEY constraint {name:?} (keyed-table DROP CONSTRAINT is not supported; see USER-GUIDE)"
                    )));
                } else if if_exists {
                    continue;
                } else {
                    return Err(Error::UndefinedObject(format!(
                        "constraint {name:?} of relation {table:?} does not exist"
                    )));
                }
            }
            RawAlterAction::SetClustered { name, on } => {
                let idx = resolve_working(&working, &name)?;
                let (id, ty, col_name) =
                    (working[idx].id, working[idx].ty, working[idx].name.clone());
                if on {
                    if working[idx].is_text_var_column() {
                        return Err(Error::Unsupported(format!(
                            "SET CLUSTERED requires an interned SYMBOL column, \
                             {col_name:?} is TEXT/VARCHAR (issue #226)"
                        )));
                    }
                    if ty != ColumnType::Symbol {
                        return Err(Error::InvalidName(format!(
                            "SET CLUSTERED requires a symbol column, {col_name:?} is {ty:?}"
                        )));
                    }
                    cluster_id = Some(id);
                    ops.push(AlterOp::SetClustered { col_id: Some(id) });
                    actions.push(AlterAction::SetClustered {
                        column: col_name,
                        column_id: id,
                    });
                } else {
                    if cluster_id != Some(id) {
                        return unsupported(format!(
                            "DROP CLUSTERED: column {col_name:?} is not the clustered column"
                        ));
                    }
                    cluster_id = None;
                    ops.push(AlterOp::SetClustered { col_id: None });
                    actions.push(AlterAction::ClearClustered {
                        column: col_name,
                        column_id: id,
                    });
                }
            }
            RawAlterAction::SetSorted { name, on } => {
                let idx = resolve_working(&working, &name)?;
                let (id, col_name) = (working[idx].id, working[idx].name.clone());
                // SORTED only ever applies to the designated
                // timestamp column; the data scan deferred to B5
                // (design §4.5) never gets a chance to run on
                // anything else (design §4.7).
                if designated_col_id(&working) != Some(id) {
                    return unsupported(format!(
                        "SET SORTED is only supported on the designated timestamp column, not {col_name:?}"
                    ));
                }
                if on {
                    ops.push(AlterOp::SetSortedCol { id });
                    actions.push(AlterAction::SetSorted {
                        column: col_name,
                        column_id: id,
                    });
                } else {
                    ops.push(AlterOp::ClearSortedCol { id });
                    actions.push(AlterAction::ClearSorted {
                        column: col_name,
                        column_id: id,
                    });
                }
            }
            RawAlterAction::SetGrouped { name, on } => {
                let idx = resolve_working(&working, &name)?;
                let (id, ty, col_name) =
                    (working[idx].id, working[idx].ty, working[idx].name.clone());
                if working[idx].is_text_var_column() {
                    return Err(Error::Unsupported(format!(
                        "{} GROUPED requires an interned SYMBOL column, \
                         {col_name:?} is TEXT/VARCHAR (issue #226)",
                        if on { "SET" } else { "DROP" }
                    )));
                }
                if ty != ColumnType::Symbol {
                    return Err(Error::InvalidName(format!(
                        "{} GROUPED requires a symbol column, {col_name:?} is {ty:?}",
                        if on { "SET" } else { "DROP" }
                    )));
                }
                if on {
                    ops.push(AlterOp::SetGrouped { id });
                    actions.push(AlterAction::SetGrouped {
                        column: col_name,
                        column_id: id,
                    });
                } else {
                    ops.push(AlterOp::ClearGrouped { id });
                    actions.push(AlterAction::ClearGrouped {
                        column: col_name,
                        column_id: id,
                    });
                }
            }
            RawAlterAction::ReorderColumns { names } => {
                if names.len() != working.len() {
                    return Err(Error::InvalidName(format!(
                        "REORDER COLUMNS must list every column exactly once ({} given, {} columns)",
                        names.len(),
                        working.len()
                    )));
                }
                let mut order: Vec<usize> = Vec::with_capacity(names.len());
                for n in &names {
                    let Some(idx) = find_working(&working, n) else {
                        return Err(Error::InvalidName(format!(
                            "REORDER COLUMNS: unknown column {n:?}"
                        )));
                    };
                    if order.contains(&idx) {
                        return Err(Error::InvalidName(format!(
                            "REORDER COLUMNS: duplicate column {n:?}"
                        )));
                    }
                    order.push(idx);
                }
                // The designated column must keep its position
                // (design §4.7); other columns move freely.
                if let Some(old_pos) = working.iter().position(|c| c.is_timestamp_column()) {
                    let new_pos = order
                        .iter()
                        .position(|&i| i == old_pos)
                        .unwrap_or(usize::MAX);
                    if new_pos != old_pos {
                        return Err(Error::InvalidName(
                            "REORDER COLUMNS must not move the designated timestamp column"
                                .to_string(),
                        ));
                    }
                }
                let old = std::mem::take(&mut working);
                working = order.iter().map(|&i| old[i].clone()).collect();
                let cols: Vec<String> = working.iter().map(|c| c.name.clone()).collect();
                actions.push(AlterAction::ReorderColumns { columns: cols });
            }
            RawAlterAction::RepairPartitions => {
                repair_only = true;
                actions.push(AlterAction::RepairPartitions);
            }
        }
    }

    // A DROP COLUMN... CASCADE that removes every column would leave a
    // zero-column table. The columnar partitioned storage requires at
    // least one column, so refuse cleanly at plan time (0A000) instead
    // of letting `validate_schema` fail late with XX000 "empty schema"
    // and risking a torn catalog (F4). No op has been applied at this
    // point, so the existing table and its data stay intact.
    if working.is_empty() {
        return unsupported(
            "cannot drop all columns of a table: zero-column tables are unsupported",
        );
    }
    validate_schema(&working)?;
    // Final designated sanity (defensive; the per-action checks
    // should already guarantee it).
    if designated_col_id(&working) != initial_designated {
        return Err(Error::DependentColumn(
            "ALTER would change the designated timestamp column".to_string(),
        ));
    }
    let final_cluster_idx: Option<u32> = match cluster_id {
        Some(id) => {
            let pos = working.iter().position(|c| c.id == id).ok_or_else(|| {
                Error::DependentColumn("ALTER would drop the clustered column".to_string())
            })?;
            if working[pos].ty != ColumnType::Symbol {
                return Err(Error::DependentColumn(format!(
                    "clustered column {:?} is no longer a symbol column",
                    working[pos].name
                )));
            }
            Some(pos as u32)
        }
        None => None,
    };
    let cluster_unchanged = final_cluster_idx.map(|i| i as usize) == initial_cluster_idx;
    let enforcement_unchanged = enforcement == initial_enforcement;
    let noop = ops.is_empty()
        && working == initial
        && cluster_unchanged
        && enforcement_unchanged
        && !repair_only;
    Ok(AlterPlan {
        table: table.to_string(),
        table_id: handle.table_id(),
        expected_version: handle.schema_version(),
        final_schema: working,
        final_cluster_by: final_cluster_idx,
        ops,
        actions,
        if_table_exists,
        noop,
        repair_only,
        enforcement,
        validation,
    })
}

/// Re-parse a USING expression text stripped by the pre-parser
/// (design §4.4) via a synthetic `SELECT <expr>` projection.
pub(crate) fn parse_alter_using_text(text: &str) -> Result<AstExpr> {
    let sql = format!("SELECT {text}");
    let stmts = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::GenericDialect {}, &sql)
        .map_err(|e| Error::Parse(e.to_string()))?;
    let bad = || {
        Error::Parse(format!(
            "USING expression {text:?} is not a single expression"
        ))
    };
    match stmts.into_iter().next() {
        Some(sast::Statement::Query(q)) => match &*q.body {
            sast::SetExpr::Select(sel) => match sel.projection.as_slice() {
                [sast::SelectItem::UnnamedExpr(e)] => Ok(e.clone()),
                _ => Err(bad()),
            },
            _ => Err(bad()),
        },
        _ => Err(bad()),
    }
}

fn wall_now_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

/// How a DEFAULT expression was classified: a typed constant that
/// freezes into the schema, or a volatile expression text that must
/// be evaluated per inserted row (stored in the enforcement state).
enum ClassifiedDefault {
    Const(Option<ColumnDefault>),
    Expr(String),
}

/// Whether a planned expression contains a volatile function call
/// (`now()`, `random()`, `nextval()`, …) that must not freeze at
/// plan time.
fn planned_has_volatile(expr: &Expr) -> bool {
    let mut stack: Vec<&Expr> = vec![expr];
    while let Some(e) = stack.pop() {
        match e {
            Expr::Function { name, args, .. } => {
                if is_volatile_function(name) {
                    return true;
                }
                stack.extend(args.iter());
            }
            Expr::Literal(_) | Expr::Default | Expr::Column { .. } => {}
            Expr::Aggregate { .. } | Expr::Window { .. } => {}
            Expr::ScalarSubquery { .. }
            | Expr::InSubquery { .. }
            | Expr::AnyAllSubquery { .. }
            | Expr::Exists { .. } => {}
            Expr::Unary { expr, .. }
            | Expr::IsNull { expr, .. }
            | Expr::Cast { expr, .. }
            | Expr::Extract { expr, .. } => stack.push(expr),
            Expr::Binary { left, right, .. } | Expr::IsDistinctFrom { left, right, .. } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::InList { expr, list, .. } => {
                stack.push(expr);
                stack.extend(list.iter());
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                stack.push(expr);
                stack.push(low);
                stack.push(high);
            }
            Expr::Like { expr, pattern, .. } => {
                stack.push(expr);
                stack.push(pattern);
            }
            Expr::Case {
                operand,
                whens,
                else_result,
                ..
            } => {
                if let Some(op) = operand {
                    stack.push(op);
                }
                for (cond, val) in whens {
                    stack.push(cond);
                    stack.push(val);
                }
                if let Some(els) = else_result {
                    stack.push(els);
                }
            }
            Expr::StrictNull { args, body, .. } => {
                for a in args {
                    stack.push(a);
                }
                stack.push(body);
            }
        }
    }
    false
}

/// If `ast` (through casts/nests) is exactly `nextval('<seq>')`,
/// resolve the sequence id now so the default allocates per row
/// through the ordinary serial path. An unresolvable sequence name
/// is an error here (clearer than failing every later INSERT).
fn nextval_default_id(engine: &crate::Engine, ast: &AstExpr) -> Option<Result<u64>> {
    let mut cur = ast;
    loop {
        match cur {
            AstExpr::Cast { expr, .. } => cur = expr,
            AstExpr::Nested(inner) => cur = inner,
            _ => break,
        }
    }
    let AstExpr::Function(f) = cur else {
        return None;
    };
    let name = f
        .name
        .0
        .last()
        .and_then(|p| p.as_ident())
        .map(|i| i.value.to_ascii_lowercase());
    if name.as_deref() != Some("nextval") {
        return None;
    }
    let sast::FunctionArguments::List(list) = &f.args else {
        return Some(Err(Error::TypeError(
            "nextval in DEFAULT expects one string-literal argument".to_string(),
        )));
    };
    let Some(sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(arg))) = list.args.first()
    else {
        return Some(Err(Error::TypeError(
            "nextval in DEFAULT expects one string-literal argument".to_string(),
        )));
    };
    if list.args.len() != 1 {
        return Some(Err(Error::TypeError(
            "nextval expects 1 argument(s)".to_string(),
        )));
    }
    Some(super::seq_functions::resolve(engine, arg).map(|(id, _)| id))
}

/// Classify a DEFAULT expression for a column of (`ty`, `typmod`):
/// constant expressions freeze into a typed [`ColumnDefault`]
/// (existing behaviour); `nextval('<seq>')` resolves to the serial
/// allocation path; other volatile expressions (`now()`,
/// `clock_timestamp()`, `random()`, …) are stored as expression
/// text and evaluated per row. Column references, aggregates,
/// windows and subqueries are refused.
fn classify_default(
    engine: &crate::Engine,
    ty: ColumnType,
    typmod: i32,
    expr_ast: &AstExpr,
    dict: &super::SymSnapshot,
    now_ns: i64,
) -> Result<ClassifiedDefault> {
    if let Some(resolved) = nextval_default_id(engine, expr_ast) {
        let seq_id = resolved?;
        return Ok(ClassifiedDefault::Const(Some(ColumnDefault::NextVal(
            seq_id,
        ))));
    }
    let ctx = PlanCtx::default();
    let planned = plan_value_expr(engine, expr_ast, &ctx)?;
    if !super::constraints::distinct_column_exprs(&planned).is_empty() {
        return Err(Error::TypeError(
            "DEFAULT expressions may not reference columns".to_string(),
        ));
    }
    reject_nonconstant_expr(&planned, false, "DEFAULT").or_else(|e| {
        // `reject_nonconstant_expr` also refuses volatile functions;
        // those are exactly the per-row expressions we keep.
        if planned_has_volatile(&planned) {
            Ok(())
        } else {
            Err(e)
        }
    })?;
    if planned_has_volatile(&planned) {
        if !default_result_pushable(planned.ty(), ty) {
            return type_error(format!(
                "DEFAULT expression result type {:?} cannot be stored in a {} column",
                planned.ty(),
                ty
            ));
        }
        return Ok(ClassifiedDefault::Expr(expr_ast.to_string()));
    }
    // a constant temporal default whose kind differs from the
    // target column's kind (TIMESTAMP '...' into TIMESTAMPTZ, DATE
    // into TIMESTAMPTZ, TIMESTAMPTZ into TIMESTAMP/DATE,...) must
    // NOT freeze at DDL time: PostgreSQL applies the assignment
    // cast with the *inserting* session's zone. Store it as an
    // expression default and evaluate (and convert) per row.
    if ty == ColumnType::Timestamp
        && matches!(
            planned.ty(),
            SqlType::Timestamp | SqlType::TimestampTz | SqlType::Date | SqlType::Time
        )
    {
        let target_kind = if typmod == crate::types::TIMESTAMPTZ_TYPMOD {
            SqlType::TimestampTz
        } else if typmod == crate::types::DATE_TYPMOD {
            SqlType::Date
        } else if typmod == crate::types::TIME_TYPMOD {
            SqlType::Time
        } else {
            SqlType::Timestamp
        };
        if planned.ty() != target_kind {
            return Ok(ClassifiedDefault::Expr(expr_ast.to_string()));
        }
    }
    Ok(ClassifiedDefault::Const(eval_alter_default(
        engine, ty, typmod, expr_ast, dict, now_ns,
    )?))
}

/// Evaluate a constant `DEFAULT` expression (design §4.4) into a
/// typed [`ColumnDefault`]. The cast rules are INSERT's exactly:
/// the evaluated value round-trips through
/// [`super::exec::push_typed`] and the stored default is read back
/// out of the typed column, so `ALTER... SET DEFAULT` and INSERT
/// can never disagree. `NULL` evaluates to no default.
fn eval_alter_default(
    engine: &crate::Engine,
    ty: ColumnType,
    typmod: i32,
    expr_ast: &AstExpr,
    dict: &super::SymSnapshot,
    now_ns: i64,
) -> Result<Option<ColumnDefault>> {
    let ctx = PlanCtx::default();
    let planned = plan_value_expr(engine, expr_ast, &ctx)?;
    reject_nonconstant_expr(&planned, false, "DEFAULT")?;
    let value = match super::exec::const_value(&planned, dict, now_ns) {
        Some(v) => v,
        None => {
            // Surface the evaluation error (division by zero, overflow…)
            // instead of silently dropping the default.
            let _ = super::expr::eval_group_expr(&planned, &[], &[], &[], dict, now_ns)?;
            return Ok(None);
        }
    };
    if value == Value::Null {
        return Ok(None);
    }
    let template = ColumnDef {
        name: String::new(),
        ty,
        id: 0,
        default: None,
        typmod,
    };
    let mut col = super::exec::empty_column_for_def(&template);
    // tag by the planned type (a TIMESTAMPTZ default may travel
    // as `Value::Timestamp` instant ns).
    let raw = super::exec::RawScalar::from_value_typed(&value, planned.ty());
    super::exec::push_typed(&mut col, &template, &raw)?;
    // Note: `DEFAULT ''` on a symbol column stores `Symbol("")`,
    // which the v2 wire codec encodes as "no default" (empty) —
    // B1 behaviour, accepted there.
    Ok(match col {
        ColumnData::Bool(v) => crate::types::bool_from_stored(v[0]).map(ColumnDefault::Bool),
        ColumnData::Short(v) => Some(ColumnDefault::Short(v[0])),
        ColumnData::Int(v) => Some(ColumnDefault::Int(v[0])),
        ColumnData::Long(v) => Some(ColumnDefault::Long(v[0])),
        ColumnData::Real(v) => Some(ColumnDefault::Real(v[0])),
        ColumnData::Float(v) => Some(ColumnDefault::Float(v[0])),
        ColumnData::SymbolStr(v) => v[0].as_ref().map(|s| ColumnDefault::Symbol(s.clone())),
        ColumnData::Timestamp(v) => Some(ColumnDefault::Timestamp(v[0])),
        ColumnData::Symbol(_) => None,
        ColumnData::Numeric8(v) => Some(ColumnDefault::Numeric(Decimal::from_coeff8(
            v[0],
            i32::from(numeric_scale(typmod)),
        ))),
        ColumnData::Numeric16(v) => Some(ColumnDefault::Numeric(Decimal::from_coeff16(
            v[0],
            i32::from(numeric_scale(typmod)),
        ))),
        ColumnData::NumericVar(v) => v[0].as_ref().cloned().map(ColumnDefault::Numeric),
        ColumnData::Uuid(v) => (!v[0].is_null()).then_some(ColumnDefault::Uuid(v[0])),
    })
}

/// Plan and validate a USING expression carried as text in an
/// [`AlterOp::RetypeColumn`] (design §4.4/§5.2): parse the text and
/// validate it against `schema`, so apply on every node plans the
/// identical expression the leader validated.
pub(crate) fn plan_alter_using_sql(
    engine: &crate::Engine,
    schema: &[ColumnDef],
    text: &str,
) -> Result<Expr> {
    let ast = parse_alter_using_text(text)?;
    validate_alter_using(engine, schema, &ast)
}

/// Plan and validate a USING expression against the working schema
/// (columns allowed; aggregates/windows/subqueries/volatiles not).
pub(crate) fn validate_alter_using(
    engine: &crate::Engine,
    schema: &[ColumnDef],
    ast: &AstExpr,
) -> Result<Expr> {
    validate_alter_expr_mode(engine, schema, ast, false, "USING")
}

/// Plan a CHECK expression: columns and volatile functions (`now()`,
/// `random()`) are allowed; aggregates, windows and subqueries are
/// rejected with PostgreSQL's `42803`/`0A000`.
pub(crate) fn plan_check_expr(
    engine: &crate::Engine,
    schema: &[ColumnDef],
    ast: &AstExpr,
) -> Result<Expr> {
    validate_alter_expr_mode(engine, schema, ast, true, "CHECK")
}

/// Plan a GENERATED ALWAYS AS (...) STORED expression: columns are
/// allowed, volatile functions are rejected with PostgreSQL `42P17`
/// (`invalid_object_definition`, "generation expression is not
/// immutable").
pub(crate) fn plan_generated_expr(
    engine: &crate::Engine,
    schema: &[ColumnDef],
    ast: &AstExpr,
) -> Result<Expr> {
    let planned = validate_alter_expr_mode(engine, schema, ast, true, "GENERATED")?;
    if planned_has_volatile(&planned) {
        return Err(Error::InvalidObjectDefinition(
            "generation expression is not immutable: volatile functions are not allowed in GENERATED expressions"
                .to_string(),
        ));
    }
    Ok(planned)
}

fn validate_alter_expr_mode(
    engine: &crate::Engine,
    schema: &[ColumnDef],
    ast: &AstExpr,
    allow_volatile: bool,
    context: &str,
) -> Result<Expr> {
    let combined = columns_from_schema(schema, "", None);
    let mut aggregates = Vec::new();
    let mut windows = Vec::new();
    let aliases: HashMap<String, Expr> = HashMap::new();
    let ctx = PlanCtx::default();
    // CHECK and GENERATED expressions must let aggregate/window calls
    // through a literal-count walk so they are rejected with
    // PostgreSQL's 42803 (grouping_error) rather than a generic
    // "aggregate function is not allowed here" type error; USING
    // keeps the strict planner rejection.
    let allow_agg_window = context != "USING";
    let mut planner = ExprPlanner {
        depth: 0,
        columns: &combined,
        engine,
        ctx: &ctx,
        aliases: &aliases,
        alias_mode: false,
        aggregates: &mut aggregates,
        windows: &mut windows,
        allow_window: allow_agg_window,
        in_agg_arg: false,
        named_windows: &[],
    };
    let planned = planner.plan(ast, allow_agg_window)?;
    reject_nonconstant_expr_opts(&planned, true, allow_volatile, context)?;
    Ok(planned)
}

/// Whether a USING result of SQL type `result` can be stored in a
/// `target` column: mirrors `push_typed`'s acceptance at the type
/// level, plus the implicit-conversion pairs of design §4.4.
pub(crate) fn using_result_pushable(result: SqlType, target: ColumnType) -> bool {
    default_result_pushable(result, target)
        || result
            .to_column_type()
            .is_some_and(|rs| implicit_retype_ok(rs, target))
}

/// Assignment-cast compatibility for DEFAULT / GENERATED expression
/// results: same as [`using_result_pushable`] but without the
/// `implicit_retype_ok` fallback, so TIMESTAMP expressions such as
/// `now()` are rejected for a LONG column with PostgreSQL's `42804`
/// instead of only failing when a row is later inserted.
pub(crate) fn default_result_pushable(result: SqlType, target: ColumnType) -> bool {
    use ColumnType::*;
    match target {
        Symbol => true, // push_typed textifies any scalar
        Bool => matches!(result, SqlType::Bool | SqlType::Long | SqlType::Text),
        Short | Int | Long => matches!(
            result,
            SqlType::Short
                | SqlType::Int
                | SqlType::Long
                | SqlType::Float
                | SqlType::Text
                | SqlType::Null
        ),
        Real | Float => matches!(
            result,
            SqlType::Short
                | SqlType::Int
                | SqlType::Real
                | SqlType::Float
                | SqlType::Long
                | SqlType::Text
                | SqlType::Null
        ),
        // every temporal result kind is storable in a temporal
        // column — the ingest funnel applies the session-zone
        // assignment cast (TIMESTAMP<->TIMESTAMPTZ, DATE/TIME), exactly
        // as PostgreSQL does for GENERATED/DEFAULT expressions.
        Timestamp => matches!(
            result,
            SqlType::Timestamp
                | SqlType::TimestampTz
                | SqlType::Date
                | SqlType::Time
                | SqlType::Text
                | SqlType::Null
        ),
        Numeric => matches!(
            result,
            SqlType::Short
                | SqlType::Int
                | SqlType::Long
                | SqlType::Real
                | SqlType::Float
                | SqlType::Numeric(_)
                | SqlType::Text
                | SqlType::Null
        ),
        Uuid => matches!(result, SqlType::Uuid | SqlType::Text | SqlType::Null),
    }
}

/// Reject non-constant subexpressions in DEFAULT/USING expressions
/// (design §4.4): column references (unless `allow_columns`, i.e.
/// USING), aggregates, window functions, subqueries and volatile
/// functions must never reach const-eval (a `now()` default would
/// otherwise freeze the plan-time clock into the schema). Iterative
/// walk: deeply nested crafted input cannot overflow the stack
/// here (the planner's own depth cap has already run anyway).
fn reject_nonconstant_expr(expr: &Expr, allow_columns: bool, context: &str) -> Result<()> {
    reject_nonconstant_expr_opts(expr, allow_columns, false, context)
}

fn reject_nonconstant_expr_opts(
    expr: &Expr,
    allow_columns: bool,
    allow_volatile: bool,
    context: &str,
) -> Result<()> {
    let mut stack: Vec<&Expr> = vec![expr];
    while let Some(e) = stack.pop() {
        match e {
            Expr::Literal(_) | Expr::Default => {}
            Expr::Column { .. } => {
                if !allow_columns {
                    return unsupported(format!(
                        "column references are not allowed in {context} expressions"
                    ));
                }
            }
            Expr::Aggregate { .. } | Expr::Window { .. } => {
                if matches!(context, "CHECK" | "GENERATED") {
                    return Err(Error::GroupingError(format!(
                        "aggregate/window functions are not allowed in {context} expressions"
                    )));
                }
                return unsupported(format!(
                    "aggregate/window functions are not allowed in {context} expressions"
                ));
            }
            Expr::ScalarSubquery { .. }
            | Expr::InSubquery { .. }
            | Expr::AnyAllSubquery { .. }
            | Expr::Exists { .. } => {
                return unsupported(format!(
                    "subqueries are not allowed in {context} expressions"
                ));
            }
            Expr::Function { name, args, .. } => {
                if is_volatile_function(name) && !allow_volatile {
                    return unsupported(format!(
                        "volatile function {name:?} is not allowed in {context} expressions"
                    ));
                }
                stack.extend(args.iter());
            }
            Expr::Unary { expr, .. }
            | Expr::IsNull { expr, .. }
            | Expr::Cast { expr, .. }
            | Expr::Extract { expr, .. } => {
                stack.push(expr);
            }
            Expr::Binary { left, right, .. } | Expr::IsDistinctFrom { left, right, .. } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::InList { expr, list, .. } => {
                stack.push(expr);
                stack.extend(list.iter());
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                stack.push(expr);
                stack.push(low);
                stack.push(high);
            }
            Expr::Like { expr, pattern, .. } => {
                stack.push(expr);
                stack.push(pattern);
            }
            Expr::Case {
                operand,
                whens,
                else_result,
                ..
            } => {
                if let Some(op) = operand {
                    stack.push(op);
                }
                for (cond, val) in whens {
                    stack.push(cond);
                    stack.push(val);
                }
                if let Some(els) = else_result {
                    stack.push(els);
                }
            }
            Expr::StrictNull { args, body, .. } => {
                for a in args {
                    stack.push(a);
                }
                stack.push(body);
            }
        }
    }
    Ok(())
}

pub(crate) fn is_volatile_function(name: &str) -> bool {
    matches!(
        name.to_ascii_lowercase().as_str(),
        "now"
            | "clock_timestamp"
            | "statement_timestamp"
            | "timeofday"
            | "txid_current"
            | "random"
            | "nextval"
            | "currval"
            | "lastval"
            | "setval"
            | "gen_random_uuid"
            | "gen_random_text"
            | "uuid"
            | "pg_backend_pid"
            | "pg_sleep"
            | "pg_cancel_backend"
            | "pg_terminate_backend"
            | "pg_notify"
            | "pg_notification_queue_usage"
            | "pg_listening_channels"
    )
}

fn plan_insert(
    engine: &crate::Engine,
    ins: &sast::Insert,
    base_ctx: &PlanCtx,
) -> Result<LogicalPlan> {
    // `ins.on` (ON CONFLICT / ON DUPLICATE KEY) is planned further
    // down, once the target handle (schema + PRIMARY KEY) is known.
    if !ins.assignments.is_empty() {
        return unsupported("INSERT ... SET assignments");
    }
    if ins.partitioned.is_some() || !ins.after_columns.is_empty() {
        return unsupported("partitioned INSERT");
    }
    if ins.overriding.is_some() {
        return unsupported("INSERT ... OVERRIDING");
    }
    if ins.output.is_some() {
        return unsupported("INSERT ... OUTPUT");
    }
    if ins.replace_into {
        return unsupported("REPLACE INTO");
    }
    if ins.by_name {
        return unsupported("INSERT ... BY NAME");
    }
    if ins.overwrite {
        return unsupported("INSERT OVERWRITE");
    }
    if ins.ignore || ins.or.is_some() {
        return unsupported("INSERT IGNORE / OR-resolution clauses");
    }
    if ins.format_clause.is_some() {
        return unsupported("INSERT ... FORMAT");
    }
    if ins.multi_table_insert_type.is_some()
        || !ins.multi_table_into_clauses.is_empty()
        || !ins.multi_table_when_clauses.is_empty()
    {
        return unsupported("multi-table INSERT");
    }
    // Target alias (`INSERT INTO t AS x …` / `INSERT INTO t x …`):
    // qualifies target references in DO UPDATE/WHERE and RETURNING.
    // GenericDialect does not parse insert aliases, so the
    // pre-parser strips the tokens and records the alias in the
    // TS cursor (consumed here); an AST alias (other dialects) is
    // honored when present. Accepted for plain INSERT too (PG
    // allows it; it is simply inert without ON CONFLICT).
    let insert_alias: Option<String> = match &ins.table_alias {
        None => super::ts_syntax::lock_cursor(&base_ctx.ts).pop_insert_alias(),
        Some(alias) => Some(norm_ident(&alias.alias)),
    };
    let table = match &ins.table {
        sast::TableObject::TableName(name) => object_name_last(name)?,
        _ => return unsupported("INSERT target must be a table name"),
    };
    let mut target_columns = None;
    if !ins.columns.is_empty() {
        let mut cols = Vec::with_capacity(ins.columns.len());
        for col in &ins.columns {
            cols.push(object_name_single(col)?);
        }
        target_columns = Some(cols);
    }
    // sqlparser represents `INSERT INTO t DEFAULT VALUES` with no source
    // query at all. It is the only INSERT shape without a source that gets
    // past the checks above (SET/OVERWRITE/etc. are rejected earlier), so
    // plan it as one row of DEFAULT cells in target-column order.
    let source = match &ins.source {
        None => {
            let width = match &target_columns {
                Some(cols) => cols.len(),
                None => engine.lookup_table(&table)?.schema().len(),
            };
            InsertSource::Values(vec![vec![Expr::Default; width]])
        }
        Some(source_ast) => {
            // `VALUES (...)` has its own shape; everything else is a query.
            match extract_values(source_ast) {
                Some(rows) => {
                    // Limits-batch: charge INSERT...VALUES literal rows
                    // like query-shape VALUES (`plan_values_query`):
                    // the parser AST coexists with the planned rows, so
                    // charge the same measured cost model (AST per
                    // row/atom plus flat plan storage) BEFORE
                    // allocating `planned_rows`. Previously this path
                    // charged nothing (`parse_one`'s pre-parse estimate
                    // refuses only when the estimate alone exceeds the
                    // limit; the planned materialisation sailed past
                    // smaller budgets). `charge` is a no-op without a
                    // statement guard, as elsewhere.
                    let cell_count: u64 = rows
                        .iter()
                        .fold(0u64, |acc, r| acc.saturating_add(r.len() as u64));
                    let flat_per_cell = (std::mem::size_of::<Value>()
                        + std::mem::size_of::<Option<Box<Expr>>>())
                        as u64;
                    let ast_charge = cell_count
                        .saturating_mul(super::pg_compat::VALUES_AST_BYTES_PER_ATOM)
                        .saturating_add(
                            (rows.len() as u64)
                                .saturating_mul(super::pg_compat::VALUES_AST_BYTES_PER_ROW),
                        );
                    super::mem_budget::charge(
                        ast_charge.saturating_add(cell_count.saturating_mul(flat_per_cell)),
                    )?;
                    let mut planned_rows = Vec::with_capacity(rows.len());
                    for row in rows {
                        let mut planned = Vec::with_capacity(row.len());
                        for e in row {
                            // The generic dialect parses a bare `DEFAULT`
                            // in VALUES as an identifier. It is a keyword
                            // only when unquoted (a quoted "default" remains
                            // a column reference, and fails as usual).
                            planned.push(if is_default_expr(&e) {
                                Expr::Default
                            } else {
                                plan_value_expr(engine, &e, base_ctx)?
                            });
                        }
                        planned_rows.push(planned);
                    }
                    InsertSource::Values(planned_rows)
                }
                None => InsertSource::Query(Box::new(plan_query(engine, source_ast, base_ctx)?)),
            }
        }
    };
    let returning = match &ins.returning {
        None => Vec::new(),
        Some(items) => {
            // Plan RETURNING items against the target table schema
            // (pgjdbc generated keys appends `RETURNING *`).
            let schema = engine.lookup_table(&table)?.schema().to_vec();
            let qualifier = insert_alias.clone().unwrap_or_else(|| table.clone());
            let underlying = insert_alias.as_ref().map(|_| table.clone());
            let columns: Vec<CombinedColumn> = schema
                .iter()
                .map(|def| CombinedColumn {
                    qualifier: qualifier.clone(),
                    underlying: underlying.clone(),
                    name: def.name.clone(),
                    physical_name: def.name.clone(),
                    ty: SqlType::from_column_def(def),
                })
                .collect();
            plan_returning_items(engine, items, &columns, base_ctx)?
        }
    };
    let on_conflict = match &ins.on {
        None => None,
        Some(on) => Some(plan_on_conflict(
            engine,
            on,
            &table,
            insert_alias.as_deref(),
            base_ctx,
        )?),
    };
    Ok(LogicalPlan::Insert(Box::new(InsertPlan {
        table,
        target_columns,
        source,
        returning,
        on_conflict,
    })))
}

/// Plan an `INSERT … ON CONFLICT` clause against the target's
/// PRIMARY KEY or any UNIQUE secondary index. Target validation
/// mirrors PostgreSQL inference: the conflict target (columns as a
/// set, or the constraint name `{table}_pkey`) must match a unique
/// index exactly — anything else is
/// [`Error::ConflictTargetMismatch`] (42P10). Without a target,
/// `DO NOTHING` catches conflicts on ANY unique index (PG
/// semantics). `DO UPDATE` assignments/WHERE are planned over the
/// combined scope target++EXCLUDED; unqualified references name the
/// target row (PG rule), which the AST rewrite below arranges by
/// qualifying bare column identifiers with the target qualifier
/// before planning (the combined resolver would otherwise call them
/// ambiguous).
fn plan_on_conflict(
    engine: &crate::Engine,
    on: &sast::OnInsert,
    table: &str,
    insert_alias: Option<&str>,
    ctx: &PlanCtx,
) -> Result<OnConflictPlan> {
    let oc = match on {
        sast::OnInsert::OnConflict(oc) => oc,
        sast::OnInsert::DuplicateKeyUpdate(_) => {
            return unsupported("INSERT ... ON DUPLICATE KEY UPDATE");
        }
        _ => return unsupported("INSERT ... ON CONFLICT (unsupported form)"),
    };
    let handle = engine.lookup_table(table)?;
    let schema = handle.schema().to_vec();
    let pk_names: Vec<String> = handle.primary_key().to_vec();
    let pk_constraint = handle.pk_constraint_name();
    // UNIQUE secondary indexes on the target (arbiter candidates
    // alongside the PRIMARY KEY, per PostgreSQL inference).
    let unique_defs: Vec<super::indexes::IndexDef> = engine
        .indexes_for_table(table)
        .iter()
        .filter(|i| i.def.unique)
        .map(|i| i.def.clone())
        .collect();
    let sets_equal_ci = |a: &[String], b: &[String]| -> bool {
        if a.len() != b.len() {
            return false;
        }
        let mut x: Vec<String> = a.iter().map(|s| s.to_ascii_lowercase()).collect();
        let mut y: Vec<String> = b.iter().map(|s| s.to_ascii_lowercase()).collect();
        x.sort();
        y.sort();
        x == y
    };
    let indexes_of = |cols: &[String]| -> Vec<usize> {
        cols.iter()
            .filter_map(|c| schema.iter().position(|s| s.name.eq_ignore_ascii_case(c)))
            .collect()
    };
    // Validate the conflict target (when given) against the PK and
    // every UNIQUE secondary index — PostgreSQL arbiter inference.
    let mut has_target = false;
    let mut arbiter_indexes: Vec<usize> = Vec::new();
    match &oc.conflict_target {
        None => {
            if matches!(oc.action, sast::OnConflictAction::DoUpdate(_)) {
                return unsupported("ON CONFLICT DO UPDATE requires a conflict target");
            }
            // `ON CONFLICT DO NOTHING` without a target catches
            // conflicts on ANY unique index (PG semantics); on a
            // table with none it is a plain INSERT.
        }
        Some(sast::ConflictTarget::Columns { columns, predicate }) => {
            if predicate.is_some() {
                return unsupported("ON CONFLICT with a partial-index predicate");
            }
            has_target = true;
            let wanted: Vec<String> = columns.iter().map(norm_ident).collect();
            let matched: Option<Vec<String>> =
                if !pk_names.is_empty() && sets_equal_ci(&wanted, &pk_names) {
                    Some(pk_names.clone())
                } else {
                    unique_defs
                        .iter()
                        .find(|d| sets_equal_ci(&wanted, &d.columns))
                        .map(|d| d.columns.clone())
                };
            match matched {
                Some(cols) => arbiter_indexes = indexes_of(&cols),
                None => {
                    return Err(Error::ConflictTargetMismatch(format!(
                        "ON CONFLICT ({}) has no matching unique index on table {table:?} (PRIMARY KEY is {})",
                        wanted.join(", "),
                        if pk_names.is_empty() {
                            "absent".to_string()
                        } else {
                            pk_names.join(", ")
                        }
                    )));
                }
            }
        }
        Some(sast::ConflictTarget::OnConstraint(name)) => {
            let cname = object_name_last(name)?;
            has_target = true;
            if !pk_names.is_empty() && cname.eq_ignore_ascii_case(&pk_constraint) {
                arbiter_indexes = indexes_of(&pk_names);
            } else if let Some(uq) = handle
                .enforcement()
                .uniques
                .iter()
                .find(|u| u.name.eq_ignore_ascii_case(&cname))
            {
                // A declared UNIQUE constraint (table- or column-level;
                // its backing unique index carries the constraint name)
                // is a valid arbiter by name. A standalone CREATE
                // UNIQUE INDEX name is NOT a constraint: PostgreSQL
                // raises 42704 there (verified on PG 18.7), so index
                // definitions are deliberately not consulted here.
                arbiter_indexes = indexes_of(&uq.columns.clone());
            } else {
                // PostgreSQL: `constraint "x" for table "t" does not
                // exist`, SQLSTATE 42704 (not the 42P10 used when a
                // named arbiter exists but does not match).
                return Err(Error::UndefinedObject(format!(
                    "constraint {cname:?} for table {table:?} does not exist"
                )));
            }
        }
    }
    // Combined scope: target columns first (qualifier = alias or
    // table name), then EXCLUDED columns under qualifier "excluded".
    let qualifier = insert_alias.unwrap_or(table).to_string();
    let underlying = insert_alias.map(|_| table.to_string());
    let mut combined = columns_from_schema(&schema, &qualifier, underlying);
    combined.extend(schema.iter().map(|def| CombinedColumn {
        qualifier: "excluded".to_string(),
        underlying: None,
        name: def.name.clone(),
        physical_name: def.name.clone(),
        ty: SqlType::from_column_def(def),
    }));
    let target_names: Vec<String> = schema.iter().map(|c| c.name.clone()).collect();
    let qualify = |ast: &AstExpr| qualify_unqualified_refs(ast, &qualifier, &target_names);
    let designated = handle.designated_ts_index();
    let pk_indexes = handle.primary_key_indexes();
    match &oc.action {
        sast::OnConflictAction::DoNothing => Ok(OnConflictPlan {
            action: OnConflictActionPlan::DoNothing,
            has_target,
            arbiter_indexes,
        }),
        sast::OnConflictAction::DoUpdate(du) => {
            if arbiter_indexes.is_empty() {
                return Err(Error::ConflictTargetMismatch(
                    "ON CONFLICT DO UPDATE requires a matching unique index as arbiter".into(),
                ));
            }
            if du.assignments.is_empty() {
                return type_error("ON CONFLICT DO UPDATE has no SET assignments");
            }
            let empty_aliases: HashMap<String, Expr> = HashMap::new();
            let mut assignments: Vec<(usize, Expr)> = Vec::with_capacity(du.assignments.len());
            let mut seen_targets: Vec<usize> = Vec::new();
            for assignment in &du.assignments {
                let col_idx = match &assignment.target {
                    sast::AssignmentTarget::ColumnName(name) => {
                        let col_name = object_name_last(name)?;
                        match schema.iter().position(|c| c.name == col_name) {
                            Some(idx) => idx,
                            None => {
                                return type_error(format!(
                                    "column {col_name:?} of relation {table:?} does not exist"
                                ));
                            }
                        }
                    }
                    sast::AssignmentTarget::Tuple(_) => {
                        return unsupported("tuple assignment in ON CONFLICT DO UPDATE SET");
                    }
                };
                if pk_indexes.contains(&col_idx) {
                    return type_error(format!(
                        "cannot update PRIMARY KEY column {:?} in ON CONFLICT DO UPDATE (key columns are immutable on keyed tables; see USER-GUIDE)",
                        schema[col_idx].name
                    ));
                }
                if Some(col_idx) == designated {
                    return type_error(format!(
                        "cannot update designated timestamp column {:?} (it keys the daily partitions)",
                        schema[col_idx].name
                    ));
                }
                if seen_targets.contains(&col_idx) {
                    return type_error(format!(
                        "multiple assignments to column {:?}",
                        schema[col_idx].name
                    ));
                }
                seen_targets.push(col_idx);
                let planned = if is_default_expr(&assignment.value) {
                    Expr::Default
                } else {
                    let rewritten = qualify(&assignment.value);
                    let mut aggregates: Vec<AggregateDef> = Vec::new();
                    let mut windows: Vec<WindowDef> = Vec::new();
                    let mut planner = ExprPlanner {
                        depth: 0,
                        columns: &combined,
                        engine,
                        ctx,
                        aliases: &empty_aliases,
                        named_windows: &[],
                        alias_mode: false,
                        aggregates: &mut aggregates,
                        windows: &mut windows,
                        allow_window: false,
                        in_agg_arg: false,
                    };
                    let planned = planner.plan(&rewritten, false)?;
                    if !aggregates.is_empty() || !windows.is_empty() {
                        return unsupported(
                            "aggregates/window functions in ON CONFLICT DO UPDATE SET clause",
                        );
                    }
                    planned
                };
                if expr_contains_subquery(&planned) {
                    return unsupported("subqueries in ON CONFLICT DO UPDATE SET clause");
                }
                assignments.push((col_idx, planned));
            }
            let where_expr = match &du.selection {
                Some(ast) => {
                    let rewritten = qualify(ast);
                    let mut aggregates: Vec<AggregateDef> = Vec::new();
                    let mut windows: Vec<WindowDef> = Vec::new();
                    let mut planner = ExprPlanner {
                        depth: 0,
                        columns: &combined,
                        engine,
                        ctx,
                        aliases: &empty_aliases,
                        named_windows: &[],
                        alias_mode: false,
                        aggregates: &mut aggregates,
                        windows: &mut windows,
                        allow_window: false,
                        in_agg_arg: false,
                    };
                    let planned = planner.plan(&rewritten, false)?;
                    if !aggregates.is_empty() || !windows.is_empty() {
                        return unsupported(
                            "aggregates/window functions in ON CONFLICT DO UPDATE WHERE clause",
                        );
                    }
                    match planned.ty() {
                        SqlType::Bool | SqlType::Null => Some(planned),
                        other => {
                            return type_error(format!(
                                "WHERE clause must be boolean, got {other}"
                            ));
                        }
                    }
                }
                None => None,
            };
            if where_expr.as_ref().is_some_and(expr_contains_subquery) {
                return unsupported("subqueries in ON CONFLICT DO UPDATE WHERE clause");
            }
            Ok(OnConflictPlan {
                action: OnConflictActionPlan::DoUpdate {
                    assignments,
                    where_expr,
                },
                has_target,
                arbiter_indexes,
            })
        }
    }
}

/// Qualify bare (unqualified) column identifiers that name a target
/// column with `qualifier`, recursively over the common expression
/// shapes. Already-qualified references (`EXCLUDED.x`, `t.x`) and
/// non-column identifiers pass through. This implements PG's rule
/// that unqualified names in `ON CONFLICT DO UPDATE` refer to the
/// target row even though `EXCLUDED` shares the column names.
fn qualify_unqualified_refs(ast: &AstExpr, qualifier: &str, target_names: &[String]) -> AstExpr {
    match ast {
        AstExpr::Identifier(id) => {
            let wanted = norm_ident(id);
            let hit = target_names.iter().any(|n| {
                n == &wanted || (id.quote_style.is_none() && n.eq_ignore_ascii_case(&wanted))
            });
            if hit {
                AstExpr::CompoundIdentifier(vec![sast::Ident::new(qualifier), id.clone()])
            } else {
                ast.clone()
            }
        }
        AstExpr::CompoundIdentifier(_) | AstExpr::Wildcard(_) => ast.clone(),
        AstExpr::BinaryOp { left, op, right } => AstExpr::BinaryOp {
            left: Box::new(qualify_unqualified_refs(left, qualifier, target_names)),
            op: op.clone(),
            right: Box::new(qualify_unqualified_refs(right, qualifier, target_names)),
        },
        AstExpr::UnaryOp { op, expr } => AstExpr::UnaryOp {
            op: *op,
            expr: Box::new(qualify_unqualified_refs(expr, qualifier, target_names)),
        },
        AstExpr::Nested(e) => AstExpr::Nested(Box::new(qualify_unqualified_refs(
            e,
            qualifier,
            target_names,
        ))),
        AstExpr::IsNull(e) => AstExpr::IsNull(Box::new(qualify_unqualified_refs(
            e,
            qualifier,
            target_names,
        ))),
        AstExpr::IsNotNull(e) => AstExpr::IsNotNull(Box::new(qualify_unqualified_refs(
            e,
            qualifier,
            target_names,
        ))),
        AstExpr::Cast {
            kind,
            expr,
            data_type,
            format,
        } => AstExpr::Cast {
            kind: kind.clone(),
            expr: Box::new(qualify_unqualified_refs(expr, qualifier, target_names)),
            data_type: data_type.clone(),
            format: format.clone(),
        },
        AstExpr::IsDistinctFrom(a, b) => AstExpr::IsDistinctFrom(
            Box::new(qualify_unqualified_refs(a, qualifier, target_names)),
            Box::new(qualify_unqualified_refs(b, qualifier, target_names)),
        ),
        AstExpr::IsNotDistinctFrom(a, b) => AstExpr::IsNotDistinctFrom(
            Box::new(qualify_unqualified_refs(a, qualifier, target_names)),
            Box::new(qualify_unqualified_refs(b, qualifier, target_names)),
        ),
        AstExpr::Case {
            case_token,
            end_token,
            operand,
            conditions,
            else_result,
        } => AstExpr::Case {
            case_token: case_token.clone(),
            end_token: end_token.clone(),
            operand: operand
                .as_ref()
                .map(|e| Box::new(qualify_unqualified_refs(e, qualifier, target_names))),
            conditions: conditions
                .iter()
                .map(|when| sast::CaseWhen {
                    condition: qualify_unqualified_refs(&when.condition, qualifier, target_names),
                    result: qualify_unqualified_refs(&when.result, qualifier, target_names),
                })
                .collect(),
            else_result: else_result
                .as_ref()
                .map(|e| Box::new(qualify_unqualified_refs(e, qualifier, target_names))),
        },
        AstExpr::In {
            expr,
            target,
            negated,
            global,
        } => AstExpr::In {
            expr: Box::new(qualify_unqualified_refs(expr, qualifier, target_names)),
            target: match target {
                sast::InTarget::List(list) => sast::InTarget::List(
                    list.iter()
                        .map(|e| qualify_unqualified_refs(e, qualifier, target_names))
                        .collect(),
                ),
                other => other.clone(),
            },
            negated: *negated,
            global: *global,
        },
        AstExpr::Between {
            expr,
            negated,
            low,
            high,
        } => AstExpr::Between {
            expr: Box::new(qualify_unqualified_refs(expr, qualifier, target_names)),
            negated: *negated,
            low: Box::new(qualify_unqualified_refs(low, qualifier, target_names)),
            high: Box::new(qualify_unqualified_refs(high, qualifier, target_names)),
        },
        AstExpr::Like {
            expr,
            pattern,
            escape_char,
            negated,
            any,
        } => AstExpr::Like {
            expr: Box::new(qualify_unqualified_refs(expr, qualifier, target_names)),
            pattern: Box::new(qualify_unqualified_refs(pattern, qualifier, target_names)),
            escape_char: escape_char.clone(),
            negated: *negated,
            any: *any,
        },
        AstExpr::ILike {
            expr,
            pattern,
            escape_char,
            negated,
            any,
        } => AstExpr::ILike {
            expr: Box::new(qualify_unqualified_refs(expr, qualifier, target_names)),
            pattern: Box::new(qualify_unqualified_refs(pattern, qualifier, target_names)),
            escape_char: escape_char.clone(),
            negated: *negated,
            any: *any,
        },
        AstExpr::Function(func) => {
            let mut func = func.clone();
            if let sast::FunctionArguments::List(list) = &mut func.args {
                for arg in &mut list.args {
                    if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = arg {
                        *e = qualify_unqualified_refs(e, qualifier, target_names);
                    }
                }
            }
            AstExpr::Function(func)
        }
        _ => ast.clone(),
    }
}

/// Plan the `RETURNING` list of an `INSERT` or a `DELETE` against the
/// target table's `columns` (which already carry the table alias as
/// qualifier). Shared so both statements accept the same surface:
/// column lists, `*`/`t.*`, arbitrary expressions and aliases, with
/// planner-derived output names and result types. An empty list is
/// rejected (a `RETURNING` clause must project at least one item).
fn plan_returning_items(
    engine: &crate::Engine,
    items: &[sast::SelectItem],
    columns: &[CombinedColumn],
    ctx: &PlanCtx,
) -> Result<Vec<ProjectionItem>> {
    let mut aggregates: Vec<AggregateDef> = Vec::new();
    let mut windows: Vec<WindowDef> = Vec::new();
    let empty_aliases: HashMap<String, Expr> = HashMap::new();
    let mut projection: Vec<ProjectionItem> = Vec::new();
    for item in items {
        match item {
            sast::SelectItem::UnnamedExpr(ast) => {
                let mut planner = ExprPlanner {
                    depth: 0,
                    columns,
                    engine,
                    ctx,
                    aliases: &empty_aliases,
                    alias_mode: false,
                    aggregates: &mut aggregates,
                    windows: &mut windows,
                    allow_window: false,
                    in_agg_arg: false,
                    named_windows: &[],
                };
                let planned = planner.plan(ast, false)?;
                let name = default_output_name(ast, &planned);
                projection.push(ProjectionItem {
                    expr: planned,
                    name,
                });
            }
            sast::SelectItem::ExprWithAlias { expr, alias } => {
                let mut planner = ExprPlanner {
                    depth: 0,
                    columns,
                    engine,
                    ctx,
                    aliases: &empty_aliases,
                    alias_mode: false,
                    aggregates: &mut aggregates,
                    windows: &mut windows,
                    allow_window: false,
                    in_agg_arg: false,
                    named_windows: &[],
                };
                let planned = planner.plan(expr, false)?;
                projection.push(ProjectionItem {
                    expr: planned,
                    name: norm_ident(alias),
                });
            }
            sast::SelectItem::Wildcard(opts) => {
                check_wildcard_options(opts)?;
                expand_wildcard(columns, None, &mut projection)?;
            }
            sast::SelectItem::QualifiedWildcard(kind, opts) => {
                check_wildcard_options(opts)?;
                match kind {
                    sast::SelectItemQualifiedWildcardKind::ObjectName(qualifier) => {
                        let wanted = object_name_last(qualifier)?;
                        expand_wildcard(columns, Some(&wanted), &mut projection)?;
                    }
                    sast::SelectItemQualifiedWildcardKind::Expr(_) => {
                        return unsupported("expression wildcards in RETURNING")
                    }
                }
            }
            sast::SelectItem::ExprWithAliases { .. } => {
                return unsupported("multi-alias RETURNING items")
            }
        }
    }
    if projection.is_empty() {
        return type_error("RETURNING list is empty");
    }
    Ok(projection)
}

/// Whether a planned expression contains a subquery node
/// (scalar / `IN` / `EXISTS`). Mirrors the iterative traversals in
/// [`Expr::contains_aggregate`] (subquery interiors are not entered:
/// the subquery itself is the hit). DELETE predicates reject
/// subqueries at plan time (design §2.1).
fn expr_contains_subquery(expr: &Expr) -> bool {
    let mut stack: Vec<&Expr> = vec![expr];
    while let Some(e) = stack.pop() {
        match e {
            Expr::ScalarSubquery { .. }
            | Expr::InSubquery { .. }
            | Expr::AnyAllSubquery { .. }
            | Expr::Exists { .. } => {
                return true;
            }
            Expr::Literal(_)
            | Expr::Default
            | Expr::Column { .. }
            | Expr::Aggregate { .. }
            | Expr::Window { .. } => {}
            Expr::Unary { expr, .. } => stack.push(expr),
            Expr::Binary { left, right, .. } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::IsNull { expr, .. } => stack.push(expr),
            Expr::InList { expr, list, .. } => {
                stack.push(expr);
                for x in list {
                    stack.push(x);
                }
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                stack.push(expr);
                stack.push(low);
                stack.push(high);
            }
            Expr::Like { expr, pattern, .. } => {
                stack.push(expr);
                stack.push(pattern);
            }
            Expr::Case {
                operand,
                whens,
                else_result,
                ..
            } => {
                if let Some(op) = operand {
                    stack.push(op);
                }
                for (cond, res) in whens {
                    stack.push(cond);
                    stack.push(res);
                }
                if let Some(x) = else_result {
                    stack.push(x);
                }
            }
            Expr::Cast { expr, .. } => stack.push(expr),
            Expr::Function { args, .. } => {
                for a in args {
                    stack.push(a);
                }
            }
            Expr::Extract { expr, .. } => stack.push(expr),
            Expr::IsDistinctFrom { left, right, .. } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::StrictNull { args, body, .. } => {
                for a in args {
                    stack.push(a);
                }
                stack.push(body);
            }
        }
    }
    false
}

/// Plan `DELETE FROM <table> [AS <alias>] [WHERE...] [RETURNING...]`
/// (design §2.1, task 2). Exactly one plain-table target; the predicate is
/// planned with the same `ExprPlanner` configuration as a SELECT
/// `WHERE` (`allow_agg = false`, `allow_window = false`), plus an
/// explicit subquery rejection. `RETURNING` is planned against the same
/// (possibly aliased) target columns as the predicate, sharing the
/// `INSERT... RETURNING` planner. Every other DELETE surface
/// (`USING`, MySQL `ORDER BY`/`LIMIT`, multi-table
/// lists, joins, `OUTPUT`, hints, `ON CLUSTER`, `*` inheritance marker;
/// `ONLY` is a no-op because there is no table inheritance)
/// is [`Error::Unsupported`] — rejected loudly, never approximated.
fn plan_delete(engine: &crate::Engine, del: &sast::Delete, ctx: &PlanCtx) -> Result<LogicalPlan> {
    if !del.tables.is_empty() {
        return unsupported("multi-table DELETE");
    }
    // DELETE... USING delegates after the shared surface checks
    // below (see the settings check).
    if del.output.is_some() {
        return unsupported("DELETE ... OUTPUT");
    }
    if !del.order_by.is_empty() {
        return unsupported("DELETE ... ORDER BY");
    }
    if del.limit.is_some() {
        return unsupported("DELETE ... LIMIT");
    }
    if del.on_cluster.is_some() {
        return unsupported("DELETE ... ON CLUSTER");
    }
    if !del.optimizer_hints.is_empty() {
        return unsupported("DELETE optimizer hints");
    }
    if del.settings.is_some() {
        return unsupported("DELETE ... SETTINGS");
    }
    if del.using.is_some() {
        return plan_delete_using(engine, del, ctx);
    }
    let targets = match &del.from {
        sast::FromTable::WithFromKeyword(tables) | sast::FromTable::WithoutKeyword(tables) => {
            tables
        }
    };
    if targets.len() != 1 {
        return unsupported(format!(
            "DELETE must name exactly one target table, got {}",
            targets.len()
        ));
    }
    let target = &targets[0];
    if !target.joins.is_empty() {
        return unsupported("DELETE with JOIN");
    }
    let (table, alias_name, col_aliases) = match &target.relation {
        sast::TableFactor::Table {
            name,
            alias,
            args,
            with_hints,
            version,
            with_ordinality,
            partitions,
            json_path,
            sample,
            index_directives,
            inheritance,
        } => {
            if args.is_some() {
                return unsupported("table-valued function as DELETE target");
            }
            // `ONLY t` is a no-op (no table inheritance, #301); the
            // `t *` descendants marker is still refused.
            if matches!(
                inheritance,
                Some(sast::TableInheritance::IncludeDescendants)
            ) {
                return unsupported("DELETE FROM ONLY (*) / inheritance markers");
            }
            if *with_ordinality
                || !with_hints.is_empty()
                || version.is_some()
                || !partitions.is_empty()
                || json_path.is_some()
                || sample.is_some()
                || !index_directives.is_empty()
            {
                return unsupported("DELETE target table decorations (hints/partitions/sample)");
            }
            let (alias_name, col_aliases): (Option<String>, Vec<String>) = match alias {
                Some(a) => (
                    Some(norm_ident(&a.name)),
                    a.columns.iter().map(|c| norm_ident(&c.name)).collect(),
                ),
                None => (None, Vec::new()),
            };
            (object_name_last(name)?, alias_name, col_aliases)
        }
        other => return unsupported(format!("DELETE target must be a plain table: {other}")),
    };
    let handle = engine.lookup_table(&table)?;
    let schema = handle.schema().to_vec();
    let qualifier = alias_name.clone().unwrap_or_else(|| table.clone());
    let underlying = if alias_name.is_some() {
        Some(table.clone())
    } else {
        None
    };
    let mut columns = columns_from_schema(&schema, &qualifier, underlying);
    apply_column_aliases(&mut columns, &col_aliases)?;

    let mut aggregates: Vec<AggregateDef> = Vec::new();
    let mut windows: Vec<WindowDef> = Vec::new();
    let empty_aliases: HashMap<String, Expr> = HashMap::new();
    let where_expr = match &del.selection {
        Some(ast) => {
            let mut planner = ExprPlanner {
                depth: 0,
                columns: &columns,
                engine,
                ctx,
                aliases: &empty_aliases,
                alias_mode: false,
                aggregates: &mut aggregates,
                windows: &mut windows,
                allow_window: false,
                in_agg_arg: false,
                named_windows: &[],
            };
            let planned = planner.plan(ast, false)?;
            match planned.ty() {
                SqlType::Bool | SqlType::Null => Some(planned),
                other => {
                    return type_error(format!("WHERE clause must be boolean, got {other}"));
                }
            }
        }
        None => None,
    };
    // Aggregates/windows are already rejected inside the planner
    // (`allow_agg`/`allow_window` are false, exactly as SELECT
    // WHERE); subqueries need the explicit check (§2.1).
    if !aggregates.is_empty() || !windows.is_empty() {
        return unsupported("aggregates/window functions in DELETE WHERE clause");
    }
    if where_expr.as_ref().is_some_and(expr_contains_subquery) {
        return unsupported("subqueries in DELETE WHERE clause");
    }
    let mut referenced_cols = BTreeSet::new();
    if let Some(e) = &where_expr {
        e.collect_columns(&mut referenced_cols);
    }
    // RETURNING is planned against the same columns as the predicate,
    // so a table alias (`DELETE FROM t AS x... RETURNING x.c`) resolves
    // exactly as it does in the WHERE clause. Expressions, `*`, `t.*`
    // and aliases all work; result types come from the planned expressions.
    let returning = match &del.returning {
        None => Vec::new(),
        Some(items) => plan_returning_items(engine, items, &columns, ctx)?,
    };
    // RETURNING projects each deleted row independently; an aggregate (or
    // a window function) has no per-row meaning and would never see the
    // referenced columns the capture pass materialises. Reject it at plan
    // time, like PostgreSQL, instead of returning a wrong value.
    if returning.iter().any(|p| p.expr.contains_aggregate()) {
        return unsupported("aggregates in DELETE RETURNING");
    }
    Ok(LogicalPlan::Delete {
        table,
        where_expr,
        referenced_cols,
        returning,
    })
}

/// Plan `UPDATE <table> [AS <alias>] SET col = expr [,...]
/// [WHERE...] [RETURNING...]` (UPDATE design §2.1). Mirrors
/// [`plan_delete`]: one plain-table target, `WHERE` planned like a
/// SELECT predicate (no aggregates/windows/subqueries), `RETURNING`
/// shared with INSERT/DELETE. Every other UPDATE surface (`FROM`,
/// joins, `ORDER BY`/`LIMIT`, `OUTPUT`, `ON CLUSTER`, hints,
/// `SETTINGS`, conflict resolution, tuple assignments) is
/// [`Error::Unsupported`]. Assignment targets resolve against the
/// target schema; the designated timestamp column and duplicate
/// targets are [`Error::TypeError`] (PostgreSQL rejects both).
/// `SET col = DEFAULT` keeps [`Expr::Default`] so the executor resolves
/// the column default per row (serial `nextval` allocates there).
#[allow(clippy::too_many_lines)]
fn plan_update(engine: &crate::Engine, upd: &sast::Update, ctx: &PlanCtx) -> Result<LogicalPlan> {
    // UPDATE... FROM delegates after the shared surface checks
    // below (see the joins check).
    if upd.output.is_some() {
        return unsupported("UPDATE ... OUTPUT");
    }
    if upd.or.is_some() {
        return unsupported("UPDATE OR resolution clauses");
    }
    if !upd.order_by.is_empty() {
        return unsupported("UPDATE ... ORDER BY");
    }
    if upd.limit.is_some() {
        return unsupported("UPDATE ... LIMIT");
    }
    if upd.on_cluster.is_some() {
        return unsupported("UPDATE ... ON CLUSTER");
    }
    if !upd.optimizer_hints.is_empty() {
        return unsupported("UPDATE optimizer hints");
    }
    if upd.settings.is_some() {
        return unsupported("UPDATE ... SETTINGS");
    }
    if !upd.table.joins.is_empty() {
        return unsupported("UPDATE with JOIN");
    }
    if upd.from.is_some() {
        return plan_update_from(engine, upd, ctx);
    }
    let (table, alias_name, col_aliases) = match &upd.table.relation {
        sast::TableFactor::Table {
            name,
            alias,
            args,
            with_hints,
            version,
            with_ordinality,
            partitions,
            json_path,
            sample,
            index_directives,
            inheritance,
        } => {
            if args.is_some() {
                return unsupported("table-valued function as UPDATE target");
            }
            // `ONLY t` is a no-op (no table inheritance, #301); the
            // `t *` descendants marker is still refused.
            if matches!(
                inheritance,
                Some(sast::TableInheritance::IncludeDescendants)
            ) {
                return unsupported("UPDATE ONLY (*) / inheritance markers");
            }
            if *with_ordinality
                || !with_hints.is_empty()
                || version.is_some()
                || !partitions.is_empty()
                || json_path.is_some()
                || sample.is_some()
                || !index_directives.is_empty()
            {
                return unsupported("UPDATE target table decorations (hints/partitions/sample)");
            }
            let (alias_name, col_aliases): (Option<String>, Vec<String>) = match alias {
                Some(a) => (
                    Some(norm_ident(&a.name)),
                    a.columns.iter().map(|c| norm_ident(&c.name)).collect(),
                ),
                None => (None, Vec::new()),
            };
            (object_name_last(name)?, alias_name, col_aliases)
        }
        other => return unsupported(format!("UPDATE target must be a plain table: {other}")),
    };
    if upd.assignments.is_empty() {
        return type_error("UPDATE has no SET assignments");
    }
    let handle = engine.lookup_table(&table)?;
    let schema = handle.schema().to_vec();
    let qualifier = alias_name.clone().unwrap_or_else(|| table.clone());
    let underlying = if alias_name.is_some() {
        Some(table.clone())
    } else {
        None
    };
    let mut columns = columns_from_schema(&schema, &qualifier, underlying);
    apply_column_aliases(&mut columns, &col_aliases)?;
    let designated = handle.designated_ts_index();
    let pk_indexes = handle.primary_key_indexes();

    // Resolve SET targets first (schema positions, duplicate and
    // designated-timestamp rejection). PRIMARY KEY columns are
    // immutable on keyed tables (updating a key in place would move
    // the row's identity; delete + re-insert instead).
    let mut targets: Vec<usize> = Vec::with_capacity(upd.assignments.len());
    for assignment in &upd.assignments {
        let col_idx = match &assignment.target {
            sast::AssignmentTarget::ColumnName(name) => {
                let col_name = object_name_last(name)?;
                // Column aliases (`UPDATE t AS x(a) SET a =...`) are
                // honoured through `columns`, whose names were rewritten.
                match columns.iter().position(|c| c.name == col_name) {
                    Some(idx) => idx,
                    None => {
                        return type_error(format!(
                            "column {col_name:?} of relation {table:?} does not exist"
                        ));
                    }
                }
            }
            sast::AssignmentTarget::Tuple(_) => {
                return unsupported("tuple assignment in UPDATE SET");
            }
        };
        if Some(col_idx) == designated {
            return type_error(format!(
                "cannot update designated timestamp column {:?} (it keys the daily partitions)",
                schema[col_idx].name
            ));
        }
        if pk_indexes.contains(&col_idx) {
            return type_error(format!(
                "cannot update PRIMARY KEY column {:?} (key columns are immutable on keyed tables; delete and re-insert instead)",
                schema[col_idx].name
            ));
        }
        if targets.contains(&col_idx) {
            return type_error(format!(
                "multiple assignments to column {:?}",
                schema[col_idx].name
            ));
        }
        targets.push(col_idx);
    }

    let empty_aliases: HashMap<String, Expr> = HashMap::new();
    let mut referenced_cols = BTreeSet::new();

    // Plan SET expressions against the pre-update row.
    let mut assignments: Vec<(usize, Expr)> = Vec::with_capacity(upd.assignments.len());
    for (assignment, &col_idx) in upd.assignments.iter().zip(targets.iter()) {
        let planned = if is_default_expr(&assignment.value) {
            Expr::Default
        } else {
            let mut aggregates: Vec<AggregateDef> = Vec::new();
            let mut windows: Vec<WindowDef> = Vec::new();
            let mut planner = ExprPlanner {
                depth: 0,
                columns: &columns,
                engine,
                ctx,
                aliases: &empty_aliases,
                alias_mode: false,
                aggregates: &mut aggregates,
                windows: &mut windows,
                allow_window: false,
                in_agg_arg: false,
                named_windows: &[],
            };
            let planned = planner.plan(&assignment.value, false)?;
            if !aggregates.is_empty() || !windows.is_empty() {
                return unsupported("aggregates/window functions in UPDATE SET clause");
            }
            planned
        };
        if expr_contains_subquery(&planned) {
            return unsupported("subqueries in UPDATE SET clause");
        }
        planned.collect_columns(&mut referenced_cols);
        assignments.push((col_idx, planned));
    }

    // WHERE, planned exactly like DELETE's.
    let where_expr = match &upd.selection {
        Some(ast) => {
            let mut aggregates: Vec<AggregateDef> = Vec::new();
            let mut windows: Vec<WindowDef> = Vec::new();
            let mut planner = ExprPlanner {
                depth: 0,
                columns: &columns,
                engine,
                ctx,
                aliases: &empty_aliases,
                alias_mode: false,
                aggregates: &mut aggregates,
                windows: &mut windows,
                allow_window: false,
                in_agg_arg: false,
                named_windows: &[],
            };
            let planned = planner.plan(ast, false)?;
            if !aggregates.is_empty() || !windows.is_empty() {
                return unsupported("aggregates/window functions in UPDATE WHERE clause");
            }
            match planned.ty() {
                SqlType::Bool | SqlType::Null => Some(planned),
                other => {
                    return type_error(format!("WHERE clause must be boolean, got {other}"));
                }
            }
        }
        None => None,
    };
    if where_expr.as_ref().is_some_and(expr_contains_subquery) {
        return unsupported("subqueries in UPDATE WHERE clause");
    }
    if let Some(e) = &where_expr {
        e.collect_columns(&mut referenced_cols);
    }

    let returning = match &upd.returning {
        None => Vec::new(),
        Some(items) => plan_returning_items(engine, items, &columns, ctx)?,
    };
    if returning.iter().any(|p| p.expr.contains_aggregate()) {
        return unsupported("aggregates in UPDATE RETURNING");
    }
    for item in &returning {
        item.expr.collect_columns(&mut referenced_cols);
    }

    Ok(LogicalPlan::Update {
        table,
        assignments,
        where_expr,
        referenced_cols,
        returning,
    })
}

/// Parse one plain-table `TableFactor` (optional alias + column
/// aliases): returns `(table name, qualifier, underlying, col_aliases)`.
/// Shared by `UPDATE … FROM` / `DELETE … USING` target and source
/// parsing; every other factor shape is a clear
/// [`Error::Unsupported`].
fn parse_plain_table_factor(
    factor: &sast::TableFactor,
    role: &str,
) -> Result<(String, String, Option<String>, Vec<String>)> {
    match factor {
        sast::TableFactor::Table {
            name,
            alias,
            args,
            with_hints,
            version,
            with_ordinality,
            partitions,
            json_path,
            sample,
            index_directives,
            inheritance,
        } => {
            if args.is_some() {
                return unsupported(format!("table-valued function as {role}"));
            }
            // `ONLY t` is a no-op (no table inheritance, #301); the
            // `t *` descendants marker is still refused.
            if matches!(
                inheritance,
                Some(sast::TableInheritance::IncludeDescendants)
            ) {
                return unsupported(format!("{role} ONLY (*) / inheritance markers"));
            }
            if *with_ordinality
                || !with_hints.is_empty()
                || version.is_some()
                || !partitions.is_empty()
                || json_path.is_some()
                || sample.is_some()
                || !index_directives.is_empty()
            {
                return unsupported(format!(
                    "{role} table decorations (hints/partitions/sample)"
                ));
            }
            let table = object_name_last(name)?;
            let (alias_name, col_aliases): (Option<String>, Vec<String>) = match alias {
                Some(a) => (
                    Some(norm_ident(&a.name)),
                    a.columns.iter().map(|c| norm_ident(&c.name)).collect(),
                ),
                None => (None, Vec::new()),
            };
            let qualifier = alias_name.clone().unwrap_or_else(|| table.clone());
            let underlying = alias_name.as_ref().map(|_| table.clone());
            Ok((table, qualifier, underlying, col_aliases))
        }
        other => unsupported(format!("{role} must be a plain table: {other}")),
    }
}

/// Parse a single-entry `TableWithJoins` list (exactly one plain
/// table, no joins) — the only `FROM`/`USING` source shape this
/// engine accepts (see USER-GUIDE). Returns the combined columns for
/// the named table (alias applied) plus the table name.
fn parse_single_plain_source(
    engine: &crate::Engine,
    list: &[sast::TableWithJoins],
    role: &str,
) -> Result<(String, Vec<CombinedColumn>)> {
    if list.len() != 1 {
        return unsupported(format!(
            "{role} requires exactly one source table, got {}",
            list.len()
        ));
    }
    let entry = &list[0];
    if !entry.joins.is_empty() {
        return unsupported(format!("{role} with JOIN"));
    }
    let (table, qualifier, underlying, col_aliases) =
        parse_plain_table_factor(&entry.relation, role)?;
    if engine.view_query(&table).is_some() {
        return unsupported(format!(
            "views as {role} source are not supported (use the underlying table)"
        ));
    }
    let handle = engine.lookup_table(&table)?;
    let schema = handle.schema().to_vec();
    let mut columns = columns_from_schema(&schema, &qualifier, underlying);
    apply_column_aliases(&mut columns, &col_aliases)?;
    Ok((table, columns))
}

/// Plan one combined-scope expression (target columns `0..n`, source
/// columns `n..`) with the standard SELECT-WHERE planner rules plus
/// the explicit aggregate/window/subquery rejections. `what` names
/// the clause in error messages.
fn plan_combined_expr(
    engine: &crate::Engine,
    combined: &[CombinedColumn],
    ast: &AstExpr,
    ctx: &PlanCtx,
    what: &str,
) -> Result<Expr> {
    let empty_aliases: HashMap<String, Expr> = HashMap::new();
    let mut aggregates: Vec<AggregateDef> = Vec::new();
    let mut windows: Vec<WindowDef> = Vec::new();
    let mut planner = ExprPlanner {
        depth: 0,
        columns: combined,
        engine,
        ctx,
        aliases: &empty_aliases,
        named_windows: &[],
        alias_mode: false,
        aggregates: &mut aggregates,
        windows: &mut windows,
        allow_window: false,
        in_agg_arg: false,
    };
    let planned = planner.plan(ast, false)?;
    if !aggregates.is_empty() || !windows.is_empty() {
        return unsupported(format!("aggregates/window functions in {what} clause"));
    }
    Ok(planned)
}

/// Plan `UPDATE <target> SET … FROM <source> [WHERE …] [RETURNING …]`.
/// The surface checks shared with plain UPDATE already ran in
/// [`plan_update`]; here the source is parsed (exactly one plain
/// table), SET/WHERE are planned over the combined scope, and
/// RETURNING over the target only (PostgreSQL rules). Assignment
/// targets resolve against the target schema; designated-timestamp
/// and PRIMARY KEY targets are refused exactly as in plain UPDATE.
#[allow(clippy::too_many_lines)]
fn plan_update_from(
    engine: &crate::Engine,
    upd: &sast::Update,
    ctx: &PlanCtx,
) -> Result<LogicalPlan> {
    let from_list: &[sast::TableWithJoins] = match &upd.from {
        Some(sast::UpdateTableFromKind::BeforeSet(list))
        | Some(sast::UpdateTableFromKind::AfterSet(list)) => list,
        None => return type_error("UPDATE ... FROM has no FROM clause"),
    };
    if upd.assignments.is_empty() {
        return type_error("UPDATE has no SET assignments");
    }
    let (table, qualifier, underlying, col_aliases) =
        parse_plain_table_factor(&upd.table.relation, "UPDATE target")?;
    let handle = engine.lookup_table(&table)?;
    let schema = handle.schema().to_vec();
    let mut target_columns = columns_from_schema(&schema, &qualifier, underlying);
    apply_column_aliases(&mut target_columns, &col_aliases)?;
    let (source_table, source_columns) =
        parse_single_plain_source(engine, from_list, "UPDATE ... FROM")?;
    let mut combined = target_columns.clone();
    combined.extend(source_columns);
    let designated = handle.designated_ts_index();
    let pk_indexes = handle.primary_key_indexes();

    let mut targets: Vec<usize> = Vec::with_capacity(upd.assignments.len());
    for assignment in &upd.assignments {
        let col_idx = match &assignment.target {
            sast::AssignmentTarget::ColumnName(name) => {
                let col_name = object_name_last(name)?;
                match target_columns.iter().position(|c| c.name == col_name) {
                    Some(idx) => idx,
                    None => {
                        return type_error(format!(
                            "column {col_name:?} of relation {table:?} does not exist"
                        ));
                    }
                }
            }
            sast::AssignmentTarget::Tuple(_) => {
                return unsupported("tuple assignment in UPDATE SET");
            }
        };
        if Some(col_idx) == designated {
            return type_error(format!(
                "cannot update designated timestamp column {:?} (it keys the daily partitions)",
                schema[col_idx].name
            ));
        }
        if pk_indexes.contains(&col_idx) {
            return type_error(format!(
                "cannot update PRIMARY KEY column {:?} (key columns are immutable on keyed tables; delete and re-insert instead)",
                schema[col_idx].name
            ));
        }
        if targets.contains(&col_idx) {
            return type_error(format!(
                "multiple assignments to column {:?}",
                schema[col_idx].name
            ));
        }
        targets.push(col_idx);
    }
    let mut assignments: Vec<(usize, Expr)> = Vec::with_capacity(upd.assignments.len());
    for (assignment, &col_idx) in upd.assignments.iter().zip(targets.iter()) {
        let planned = if is_default_expr(&assignment.value) {
            Expr::Default
        } else {
            plan_combined_expr(
                engine,
                &combined,
                &assignment.value,
                ctx,
                "UPDATE ... FROM SET",
            )?
        };
        if expr_contains_subquery(&planned) {
            return unsupported("subqueries in UPDATE ... FROM SET clause");
        }
        assignments.push((col_idx, planned));
    }
    let where_expr = match &upd.selection {
        Some(ast) => {
            let planned = plan_combined_expr(engine, &combined, ast, ctx, "UPDATE ... FROM WHERE")?;
            match planned.ty() {
                SqlType::Bool | SqlType::Null => Some(planned),
                other => {
                    return type_error(format!("WHERE clause must be boolean, got {other}"));
                }
            }
        }
        None => None,
    };
    if where_expr.as_ref().is_some_and(expr_contains_subquery) {
        return unsupported("subqueries in UPDATE ... FROM WHERE clause");
    }
    let returning = match &upd.returning {
        None => Vec::new(),
        Some(items) => plan_returning_items(engine, items, &target_columns, ctx)?,
    };
    if returning.iter().any(|p| p.expr.contains_aggregate()) {
        return unsupported("aggregates in UPDATE ... FROM RETURNING");
    }
    Ok(LogicalPlan::UpdateFrom {
        table,
        source_table,
        assignments,
        where_expr,
        returning,
    })
}

/// Plan `DELETE FROM <target> USING <source> [WHERE …] [RETURNING …]`.
/// Mirrors [`plan_update_from`]: one plain source table, WHERE over
/// the combined scope, RETURNING over the target only.
fn plan_delete_using(
    engine: &crate::Engine,
    del: &sast::Delete,
    ctx: &PlanCtx,
) -> Result<LogicalPlan> {
    let using_list: &[sast::TableWithJoins] = del
        .using
        .as_deref()
        .ok_or_else(|| Error::TypeError("DELETE ... USING has no USING clause".into()))?;
    let targets = match &del.from {
        sast::FromTable::WithFromKeyword(tables) | sast::FromTable::WithoutKeyword(tables) => {
            tables
        }
    };
    if targets.len() != 1 {
        return unsupported(format!(
            "DELETE must name exactly one target table, got {}",
            targets.len()
        ));
    }
    let target = &targets[0];
    if !target.joins.is_empty() {
        return unsupported("DELETE with JOIN");
    }
    let (table, qualifier, underlying, col_aliases) =
        parse_plain_table_factor(&target.relation, "DELETE target")?;
    let handle = engine.lookup_table(&table)?;
    let schema = handle.schema().to_vec();
    let mut target_columns = columns_from_schema(&schema, &qualifier, underlying);
    apply_column_aliases(&mut target_columns, &col_aliases)?;
    let (source_table, source_columns) =
        parse_single_plain_source(engine, using_list, "DELETE ... USING")?;
    let mut combined = target_columns.clone();
    combined.extend(source_columns);
    let where_expr = match &del.selection {
        Some(ast) => {
            let planned =
                plan_combined_expr(engine, &combined, ast, ctx, "DELETE ... USING WHERE")?;
            match planned.ty() {
                SqlType::Bool | SqlType::Null => Some(planned),
                other => {
                    return type_error(format!("WHERE clause must be boolean, got {other}"));
                }
            }
        }
        None => None,
    };
    if where_expr.as_ref().is_some_and(expr_contains_subquery) {
        return unsupported("subqueries in DELETE ... USING WHERE clause");
    }
    let returning = match &del.returning {
        None => Vec::new(),
        Some(items) => plan_returning_items(engine, items, &target_columns, ctx)?,
    };
    if returning.iter().any(|p| p.expr.contains_aggregate()) {
        return unsupported("aggregates in DELETE ... USING RETURNING");
    }
    Ok(LogicalPlan::DeleteUsing {
        table,
        source_table,
        where_expr,
        returning,
    })
}

/// If `query`'s body (through any parenthesized layers) is `VALUES`,
/// return its rows; otherwise `None`.
fn extract_values(query: &sast::Query) -> Option<Vec<Vec<AstExpr>>> {
    match &*query.body {
        sast::SetExpr::Values(values) => Some(
            values
                .rows
                .iter()
                .map(|row| -> Vec<AstExpr> { (**row).clone() })
                .collect(),
        ),
        sast::SetExpr::Query(inner) => extract_values(inner),
        _ => None,
    }
}

/// Whether an AST expression is the bare, unquoted `DEFAULT` keyword.
/// sqlparser's generic dialect (used by this engine) parses it as an
/// identifier; a quoted `"default"` is a real column reference and must
/// keep resolving as one.
fn is_default_expr(ast: &AstExpr) -> bool {
    matches!(ast, AstExpr::Identifier(id)
        if id.quote_style.is_none() && id.value.eq_ignore_ascii_case("default"))
}

/// Plan one `VALUES` expression: a constant expression with no columns,
/// no aliases and no aggregates.
fn plan_value_expr(engine: &crate::Engine, ast: &AstExpr, ctx: &PlanCtx) -> Result<Expr> {
    let mut aggregates = Vec::new();
    let mut windows: Vec<WindowDef> = Vec::new();
    let aliases: HashMap<String, Expr> = HashMap::new();
    let mut planner = ExprPlanner {
        depth: 0,
        columns: &[],
        engine,
        ctx,
        aliases: &aliases,
        alias_mode: false,
        aggregates: &mut aggregates,
        windows: &mut windows,
        allow_window: false,
        in_agg_arg: false,
        named_windows: &[],
    };
    planner.plan(ast, false)
}

// ---------------------------------------------------------------------------
// SELECT planning
// ---------------------------------------------------------------------------

fn plan_query(engine: &crate::Engine, query: &sast::Query, ctx: &PlanCtx) -> Result<QueryPlan> {
    // SQL-standard `FETCH FIRST n ROWS ONLY` is the same row cap as
    // `LIMIT n` (and `FETCH NEXT n ROWS ONLY` parses to the same `Fetch`
    // node). Lower it to the existing LIMIT/OFFSET handling rather than
    // refusing: JDBC/psycopg GUI tools emit this spelling.
    let mut fetch_owned;
    let query = if let Some(fetch) = &query.fetch {
        if fetch.with_ties {
            return unsupported("FETCH FIRST ... WITH TIES");
        }
        if fetch.percent {
            return unsupported("FETCH FIRST ... PERCENT");
        }
        let n = fetch.quantity.clone().unwrap_or_else(|| {
            sast::Expr::Value(sast::Value::Number("1".to_string(), false).into())
        });
        fetch_owned = query.clone();
        fetch_owned.fetch = None;
        let (offset, limit_by) = match fetch_owned.limit_clause.take() {
            Some(sast::LimitClause::LimitOffset {
                limit: None,
                offset,
                limit_by,
            }) => (offset, limit_by),
            Some(sast::LimitClause::LimitOffset { .. }) => {
                return unsupported("LIMIT combined with FETCH FIRST");
            }
            Some(_) => return unsupported("FETCH FIRST with a non-standard LIMIT clause"),
            None => (None, Vec::new()),
        };
        fetch_owned.limit_clause = Some(sast::LimitClause::LimitOffset {
            limit: Some(n),
            offset,
            limit_by,
        });
        &fetch_owned
    } else {
        query
    };
    if query.for_clause.is_some() {
        return unsupported("locking clauses (FOR XML/JSON)");
    }
    // `SELECT... FOR UPDATE/SHARE/...`: extract the locking
    // clauses (sqlparser carries FOR UPDATE/FOR SHARE with
    // OF/NOWAIT/SKIP LOCKED; the NO KEY UPDATE / KEY SHARE
    // spellings are widened to them by the pre-parser rewrite in
    // `pg_compat::rewrite_lock_clause_strengths`). They attach to
    // the innermost SelectPlan below and are acquired by the
    // engine entry point before execution (`super::locks`).
    let mut lock_specs: Vec<super::locks::LockSpec> = Vec::new();
    for lc in &query.locks {
        let mode = match lc.lock_type {
            sast::LockType::Update => super::locks::LockMode::Update,
            sast::LockType::Share => super::locks::LockMode::Share,
        };
        let of = match &lc.of {
            Some(name) => Some(object_name_last(name)?),
            None => None,
        };
        let wait = match lc.nonblock {
            None => super::locks::LockWait::Wait,
            Some(sast::NonBlock::Nowait) => super::locks::LockWait::NoWait,
            Some(sast::NonBlock::SkipLocked) => super::locks::LockWait::SkipLocked,
        };
        lock_specs.push(super::locks::LockSpec { mode, of, wait });
    }
    if query.settings.is_some() || query.format_clause.is_some() {
        return unsupported("SETTINGS / FORMAT clauses");
    }
    if !query.pipe_operators.is_empty() {
        return unsupported("pipe operators");
    }
    let mut owned_ctx;
    let ctx = if let Some(with) = &query.with {
        owned_ctx = ctx.clone();
        for cte in &with.cte_tables {
            if cte.from.is_some() {
                return unsupported("CTE ... FROM clause");
            }
            let name = norm_ident(&cte.alias.name);
            let cols: Vec<String> = cte
                .alias
                .columns
                .iter()
                .map(|c| norm_ident(&c.name))
                .collect();
            // A `WITH RECURSIVE` entry whose body references its own
            // name is a recursive CTE (planned by `plan_recursive_cte`
            // as an iterating union); any other entry — including
            // non-recursive entries of a `WITH RECURSIVE` list — plans
            // exactly as a plain CTE. A name already bound by an
            // earlier CTE shadows nothing here: PostgreSQL would
            // refuse the duplicate definition, and the lookup below
            // keeps the first binding, as before.
            let is_recursive_cte = with.recursive
                && !owned_ctx.ctes.iter().any(|(n, _, _)| n == &name)
                && query_ast_references_table(&cte.query, &name);
            let body = if is_recursive_cte {
                plan_recursive_cte(engine, &cte.query, &owned_ctx, &name, &cols)?
            } else {
                plan_query(engine, &cte.query, &owned_ctx)?
            };
            owned_ctx.ctes.push((name, body, cols));
        }
        &owned_ctx
    } else {
        ctx
    };
    let mut qp = plan_query_body(
        engine,
        &query.body,
        query.order_by.as_ref(),
        query.limit_clause.as_ref(),
        ctx,
    )?;
    if !lock_specs.is_empty() {
        attach_lock_specs(&mut qp, lock_specs)?;
    }
    Ok(qp)
}

/// Whether `q` mentions the relation `name` in any FROM position
/// (directly, through derived tables, or through joins). Used to
/// recognise the recursive entry of a `WITH RECURSIVE` list and to
/// refuse self-references in non-recursive terms with PostgreSQL's
/// 42P19. References hidden inside scalar subqueries in expressions
/// are not walked: planning those without the self binding fails or
/// binds an unrelated relation first, as before.
fn query_ast_references_table(q: &sast::Query, name: &str) -> bool {
    if let Some(with) = &q.with {
        for cte in &with.cte_tables {
            if query_ast_references_table(&cte.query, name) {
                return true;
            }
        }
    }
    set_expr_ast_references_table(&q.body, name)
}

fn set_expr_ast_references_table(e: &sast::SetExpr, name: &str) -> bool {
    match e {
        sast::SetExpr::Select(select) => select
            .from
            .iter()
            .any(|t| table_with_joins_ast_references_table(t, name)),
        sast::SetExpr::Query(inner) => query_ast_references_table(inner, name),
        sast::SetExpr::SetOperation { left, right, .. } => {
            set_expr_ast_references_table(left, name) || set_expr_ast_references_table(right, name)
        }
        _ => false,
    }
}

fn table_with_joins_ast_references_table(t: &sast::TableWithJoins, name: &str) -> bool {
    table_factor_ast_references_table(&t.relation, name)
        || t.joins
            .iter()
            .any(|j| table_factor_ast_references_table(&j.relation, name))
}

/// Count FROM-position references to `name` in one set expression
/// (see [`query_ast_references_table`]).
fn count_table_refs_set_expr(e: &sast::SetExpr, name: &str) -> usize {
    match e {
        sast::SetExpr::Select(select) => select
            .from
            .iter()
            .map(|t| count_table_refs_table_with_joins(t, name))
            .sum(),
        sast::SetExpr::Query(inner) => {
            let mut n = inner
                .with
                .as_ref()
                .map(|w| {
                    w.cte_tables
                        .iter()
                        .map(|c| count_table_refs_set_expr(&c.query.body, name))
                        .sum::<usize>()
                })
                .unwrap_or(0);
            n += count_table_refs_set_expr(&inner.body, name);
            n
        }
        sast::SetExpr::SetOperation { left, right, .. } => {
            count_table_refs_set_expr(left, name) + count_table_refs_set_expr(right, name)
        }
        _ => 0,
    }
}

fn count_table_refs_table_with_joins(t: &sast::TableWithJoins, name: &str) -> usize {
    count_table_refs_table_factor(&t.relation, name)
        + t.joins
            .iter()
            .map(|j| count_table_refs_table_factor(&j.relation, name))
            .sum::<usize>()
}

fn count_table_refs_table_factor(f: &sast::TableFactor, name: &str) -> usize {
    match f {
        sast::TableFactor::Table { name: obj, .. } => {
            usize::from(object_name_last(obj).map(|n| n == name).unwrap_or(false))
        }
        sast::TableFactor::Derived { subquery, .. } => {
            count_table_refs_set_expr(&subquery.body, name)
        }
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => count_table_refs_table_with_joins(table_with_joins, name),
        sast::TableFactor::Pivot { table, .. } => count_table_refs_table_factor(table, name),
        _ => 0,
    }
}

fn table_factor_ast_references_table(f: &sast::TableFactor, name: &str) -> bool {
    match f {
        sast::TableFactor::Table { name: obj, .. } => {
            object_name_last(obj).map(|n| n == name).unwrap_or(false)
        }
        sast::TableFactor::Derived { subquery, .. } => query_ast_references_table(subquery, name),
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => table_with_joins_ast_references_table(table_with_joins, name),
        sast::TableFactor::Pivot { table, .. } => table_factor_ast_references_table(table, name),
        _ => false,
    }
}

/// Count `CteRef` nodes to `name` in a planned query tree (the
/// self-references of a recursive term).
fn count_cte_refs(q: &QueryPlan, name: &str) -> usize {
    match q {
        QueryPlan::Select(sel) => sel
            .source
            .as_ref()
            .map(|s| count_cte_refs_source(s, name))
            .unwrap_or(0),
        QueryPlan::Union(u) => count_cte_refs(&u.left, name) + count_cte_refs(&u.right, name),
        QueryPlan::SetOp(s) => count_cte_refs(&s.left, name) + count_cte_refs(&s.right, name),
        QueryPlan::Values(_) => 0,
    }
}

fn count_cte_refs_source(s: &SourcePlan, name: &str) -> usize {
    match s {
        SourcePlan::CteRef { query, name: n, .. } => {
            usize::from(n == name) + count_cte_refs(query, name)
        }
        SourcePlan::Derived { query, .. } => count_cte_refs(query, name),
        SourcePlan::Join { left, right, .. } => {
            count_cte_refs_source(left, name) + count_cte_refs_source(right, name)
        }
        SourcePlan::Table { .. } => 0,
    }
}

/// Flatten a left-deep `UNION` chain into its terms (left to right)
/// and the `ALL` flag of every union node. Non-`UNION` set operations
/// in the chain are refused.
fn flatten_union_terms<'a>(
    e: &'a sast::SetExpr,
    terms: &mut Vec<&'a sast::SetExpr>,
    alls: &mut Vec<bool>,
) -> Result<()> {
    match e {
        sast::SetExpr::SetOperation {
            left,
            op,
            set_quantifier,
            right,
        } => {
            if *op != sast::SetOperator::Union {
                return unsupported(
                    "WITH RECURSIVE terms joined by UNION (INTERSECT/EXCEPT are not supported)",
                );
            }
            let all = match set_quantifier {
                sast::SetQuantifier::All => true,
                sast::SetQuantifier::Distinct | sast::SetQuantifier::None => false,
                other => return unsupported(format!("set-operation quantifier {other}")),
            };
            flatten_union_terms(left, terms, alls)?;
            alls.push(all);
            terms.push(right);
            Ok(())
        }
        _ => {
            terms.push(e);
            Ok(())
        }
    }
}

/// Plan a list of `UNION [ALL]` terms (all with the same quantifier)
/// left-deep, unifying the output types like a hand-written union.
fn plan_union_terms(
    engine: &crate::Engine,
    terms: &[&sast::SetExpr],
    all: bool,
    ctx: &PlanCtx,
) -> Result<QueryPlan> {
    let mut iter = terms.iter();
    let first = iter.next().expect("at least one union term");
    let mut folded = plan_set_operand(engine, first, ctx)?;
    let mut unified = folded.output_types();
    for term in iter {
        let rp = plan_set_operand(engine, term, ctx)?;
        let rt = rp.output_types();
        if rt.len() != unified.len() {
            return Err(Error::Parse(
                "each UNION query must have the same number of columns".to_string(),
            ));
        }
        let mut next = Vec::with_capacity(unified.len());
        for (a, b) in unified.iter().zip(rt.iter()) {
            next.push(unify_union_types(*a, *b)?);
        }
        unified = next;
        folded = QueryPlan::Union(Box::new(UnionPlan {
            left: Box::new(folded),
            right: Box::new(rp),
            all,
            recursive_name: None,
            output_types: std::mem::take(&mut unified),
            order_by: Vec::new(),
            limit: None,
            offset: 0,
        }));
        unified = match &folded {
            QueryPlan::Union(u) => u.output_types.clone(),
            _ => unreachable!(),
        };
    }
    Ok(folded)
}

/// Plan one recursive CTE definition: `name(cols) AS (non-recursive
/// UNION [ALL] recursive)`. The non-recursive terms (everything
/// before the first self-referencing term) plan against `ctx`; the
/// recursive terms plan against `ctx` plus a placeholder binding of
/// `name` to the non-recursive result's schema (column names from
/// `cols` where given, else the non-recursive term's output names).
/// The result is a [`UnionPlan`] flagged with `recursive_name`; the
/// executor iterates it (see `execute_recursive_union`).
fn plan_recursive_cte(
    engine: &crate::Engine,
    q: &sast::Query,
    ctx: &PlanCtx,
    name: &str,
    cols: &[String],
) -> Result<QueryPlan> {
    if q.with.is_some() {
        return unsupported("WITH RECURSIVE CTE body with a nested WITH clause");
    }
    if q.fetch.is_some() || q.for_clause.is_some() || !q.locks.is_empty() {
        return unsupported("WITH RECURSIVE CTE body with FETCH/locking clauses");
    }
    let mut terms: Vec<&sast::SetExpr> = Vec::new();
    let mut alls: Vec<bool> = Vec::new();
    flatten_union_terms(&q.body, &mut terms, &mut alls)?;
    if terms.len() < 2 {
        return unsupported(
            "WITH RECURSIVE CTE body must be a UNION of a non-recursive and a recursive term",
        );
    }
    let all = alls[0];
    if alls.iter().any(|a| *a != all) {
        return unsupported("WITH RECURSIVE terms joined by a mix of UNION and UNION ALL");
    }
    let first_recursive = terms
        .iter()
        .position(|t| set_expr_ast_references_table(t, name))
        .expect("caller verified a self-reference");
    if first_recursive == 0 {
        return Err(Error::InvalidRecursion(format!(
            "recursive reference to query \"{name}\" must not appear within its non-recursive term"
        )));
    }
    for term in &terms[first_recursive..] {
        if !set_expr_ast_references_table(term, name) {
            return unsupported(
                "WITH RECURSIVE recursive terms after the first self-referencing term must also reference the CTE",
            );
        }
    }
    // PostgreSQL refuses more than one self-reference in the
    // recursive terms (42P19) — checked on the AST, before planning,
    // so the refusal wins over unrelated planning errors in the term.
    let self_ref = terms[first_recursive..]
        .iter()
        .map(|t| count_table_refs_set_expr(t, name))
        .sum::<usize>();
    if self_ref > 1 {
        return Err(Error::InvalidRecursion(format!(
            "recursive reference to query \"{name}\" must not appear more than once"
        )));
    }
    let (initial_terms, recursive_terms) = terms.split_at(first_recursive);
    let initial = plan_union_terms(engine, initial_terms, all, ctx)?;
    let initial_names = initial.output_names();
    let initial_types = initial.output_types();
    if !cols.is_empty() && cols.len() != initial_names.len() {
        return Err(Error::InvalidColumnReference(format!(
            "WITH query \"{name}\" has {} columns available but {} columns specified",
            initial_names.len(),
            cols.len()
        )));
    }
    let effective_names: Vec<String> = (0..initial_names.len())
        .map(|i| {
            cols.get(i)
                .cloned()
                .unwrap_or_else(|| initial_names[i].clone())
        })
        .collect();
    let mut recursive_ctx = ctx.clone();
    recursive_ctx
        .ctes
        .push((name.to_string(), initial.clone(), effective_names));
    let recursive = plan_union_terms(engine, recursive_terms, all, &recursive_ctx)?;
    let recursive_types = recursive.output_types();
    if recursive_types.len() != initial_types.len() {
        return Err(Error::Parse(
            "each UNION query must have the same number of columns".to_string(),
        ));
    }
    let mut unified = Vec::with_capacity(initial_types.len());
    for (a, b) in initial_types.iter().zip(recursive_types.iter()) {
        unified.push(unify_union_types(*a, *b)?);
    }
    // PostgreSQL refuses more than one self-reference in the
    // recursive term (42P19). A self-reference the source walk found
    // but no FROM-position `CteRef` carries lives inside a scalar
    // subquery, which the executor cannot rebind per iteration.
    match count_cte_refs(&recursive, name) {
        1 => {}
        0 => {
            return unsupported(
                "WITH RECURSIVE self-reference outside the FROM clause of the recursive term",
            )
        }
        _ => {
            return Err(Error::InvalidRecursion(format!(
                "recursive reference to query \"{name}\" must not appear more than once"
            )))
        }
    }
    let qp = QueryPlan::Union(Box::new(UnionPlan {
        left: Box::new(initial),
        right: Box::new(recursive),
        all,
        recursive_name: Some(name.to_string()),
        output_types: unified,
        order_by: Vec::new(),
        limit: None,
        offset: 0,
    }));
    apply_outer_order_limit(
        engine,
        qp,
        q.order_by.as_ref(),
        q.limit_clause.as_ref(),
        ctx,
    )
}

/// Attach locking clauses to the innermost `SelectPlan` of a
/// planned query (derived-table rewrites wrap the real select).
/// Locking clauses on set operations are refused, as in
/// PostgreSQL.
fn attach_lock_specs(qp: &mut QueryPlan, specs: Vec<super::locks::LockSpec>) -> Result<()> {
    match qp {
        QueryPlan::Select(sel) => {
            if let Some(source) = &mut sel.source {
                if let SourcePlan::Derived { query, .. } = &mut **source {
                    return attach_lock_specs(query, specs);
                }
            }
            sel.locks = specs;
            Ok(())
        }
        QueryPlan::Union(_) | QueryPlan::SetOp(_) | QueryPlan::Values(_) => {
            // PostgreSQL's exact refusal (verified on PG 18):
            // "FOR UPDATE is not allowed with UNION/INTERSECT/EXCEPT".
            let clause = match specs.first().map(|s| s.mode) {
                Some(super::locks::LockMode::Share | super::locks::LockMode::KeyShare) => {
                    "FOR SHARE"
                }
                _ => "FOR UPDATE",
            };
            unsupported(format!(
                "{clause} is not allowed with UNION/INTERSECT/EXCEPT"
            ))
        }
    }
}

fn plan_query_body(
    engine: &crate::Engine,
    body: &sast::SetExpr,
    order_by: Option<&sast::OrderBy>,
    limit_clause: Option<&sast::LimitClause>,
    ctx: &PlanCtx,
) -> Result<QueryPlan> {
    match body {
        sast::SetExpr::Select(select) => {
            finalize_select_plan(plan_select(engine, select, order_by, limit_clause, ctx)?)
        }
        sast::SetExpr::Query(inner) => {
            let qp = plan_query(engine, inner, ctx)?;
            apply_outer_order_limit(engine, qp, order_by, limit_clause, ctx)
        }
        sast::SetExpr::SetOperation {
            left,
            op,
            set_quantifier,
            right,
        } => {
            let all = match set_quantifier {
                sast::SetQuantifier::All => true,
                sast::SetQuantifier::Distinct | sast::SetQuantifier::None => false,
                other => return unsupported(format!("set-operation quantifier {other}")),
            };
            let lp = plan_set_operand(engine, left, ctx)?;
            let rp = plan_set_operand(engine, right, ctx)?;
            let lt = lp.output_types();
            let rt = rp.output_types();
            if lt.len() != rt.len() {
                return type_error(format!(
                    "set-operation operands have different column counts ({} vs {})",
                    lt.len(),
                    rt.len()
                ));
            }
            let mut unified = Vec::with_capacity(lt.len());
            for (a, b) in lt.iter().zip(rt.iter()) {
                unified.push(unify_union_types(*a, *b)?);
            }
            let qp = match *op {
                sast::SetOperator::Union => QueryPlan::Union(Box::new(UnionPlan {
                    left: Box::new(lp),
                    right: Box::new(rp),
                    all,
                    recursive_name: None,
                    output_types: unified,
                    order_by: Vec::new(),
                    limit: None,
                    offset: 0,
                })),
                sast::SetOperator::Intersect | sast::SetOperator::Except => {
                    let kind = if *op == sast::SetOperator::Intersect {
                        SetOpKind::Intersect
                    } else {
                        SetOpKind::Except
                    };
                    QueryPlan::SetOp(Box::new(SetOpPlan {
                        left: Box::new(lp),
                        right: Box::new(rp),
                        op: kind,
                        all,
                        output_types: unified,
                        order_by: Vec::new(),
                        limit: None,
                        offset: 0,
                    }))
                }
                other => {
                    return unsupported(format!(
                        "set operation {other} (only UNION, INTERSECT and EXCEPT are supported)"
                    ))
                }
            };
            apply_outer_order_limit(engine, qp, order_by, limit_clause, ctx)
        }
        sast::SetExpr::Values(values) => {
            let qp = plan_values_query(engine, values, ctx)?;
            apply_outer_order_limit(engine, qp, order_by, limit_clause, ctx)
        }
        _ => unsupported("non-SELECT query bodies (VALUES/TABLE/... in query position)"),
    }
}

/// Plan a `VALUES` query body (standalone, parenthesized, or as a
/// set-operation operand — psql's describe queries use
/// `... UNION ALL VALUES (<oid>)`) into ONE flat [`ValuesPlan`]
/// holding every row's planned constant expressions (H2-1). The
/// previous left-deep `UNION` fold recursed once per row in
/// planning, evaluation and `Box` drop, so ~30k rows overflowed a
/// worker stack and aborted the whole server; the H-1 token scanner
/// counts UNION keywords, of which a VALUES list has none. Per-column
/// types are unified across rows exactly as the set-operation rules
/// did. Lists over [`MAX_VALUES_ROWS`] fail with `54001`.
fn plan_values_query(
    engine: &crate::Engine,
    values: &sast::Values,
    ctx: &PlanCtx,
) -> Result<QueryPlan> {
    if values.rows.is_empty() {
        return type_error("VALUES list is empty");
    }
    if values.rows.len() > MAX_VALUES_ROWS {
        return Err(Error::StackDepthExceeded(format!(
            "VALUES list has {} rows, exceeding the maximum of {} rows",
            values.rows.len(),
            MAX_VALUES_ROWS
        )));
    }
    let width = values.rows[0].len();
    if width == 0 {
        return type_error("VALUES row is empty");
    }
    // B2: charge the plan's row storage against the per-query memory
    // budget BEFORE allocating it, so a statement over
    // `esuyo_query_memory_limit` fails with the existing `53200`
    // error instead of growing without bound. Round 4: the charge
    // now also covers the parser AST that coexists with this plan
    // (~3.3 GB for 1M narrow rows - the dominant allocation, using
    // the same measured cost model as the pre-parse refusal in
    // `pg_compat::check_values_row_cap`, so both agree); heap text
    // payloads and non-literal expr trees are charged
    // incrementally in the loop below. No guard installed (describe
    // planning) => `charge` is a no-op, as elsewhere.
    let cell_count = (values.rows.len() as u64).saturating_mul(width as u64);
    let flat_per_cell =
        (std::mem::size_of::<Value>() + std::mem::size_of::<Option<Box<Expr>>>()) as u64;
    let ast_charge = cell_count
        .saturating_mul(super::pg_compat::VALUES_AST_BYTES_PER_ATOM)
        .saturating_add(
            (values.rows.len() as u64).saturating_mul(super::pg_compat::VALUES_AST_BYTES_PER_ROW),
        );
    super::mem_budget::charge(ast_charge.saturating_add(cell_count.saturating_mul(flat_per_cell)))?;
    let mut out_types: Option<Vec<SqlType>> = None;
    let mut flat_values: Vec<Value> = Vec::with_capacity(values.rows.len() * width);
    let mut flat_exprs: Vec<Option<Box<Expr>>> = Vec::with_capacity(values.rows.len() * width);
    for row in &values.rows {
        if row.len() != width {
            return type_error("VALUES lists must all be the same length");
        }
        let mut row_types: Vec<SqlType> = Vec::with_capacity(width);
        for e in row.iter() {
            let planned = plan_value_expr(engine, e, ctx)?;
            row_types.push(planned.ty());
            match planned {
                // Literal fast path (B2): store the value directly,
                // no boxed/full Expr retained per cell.
                Expr::Literal(v) => {
                    if let Value::Text(s) = &v {
                        super::mem_budget::charge(s.len() as u64)?;
                    }
                    flat_values.push(v);
                    flat_exprs.push(None);
                }
                other => {
                    super::mem_budget::charge(128)?;
                    flat_values.push(Value::Null);
                    flat_exprs.push(Some(Box::new(other)));
                }
            }
        }
        out_types = Some(match out_types {
            None => row_types,
            Some(prev) => {
                let mut unified = Vec::with_capacity(width);
                for (a, b) in prev.iter().zip(row_types.iter()) {
                    unified.push(unify_union_types(*a, *b)?);
                }
                unified
            }
        });
    }
    Ok(QueryPlan::Values(Box::new(ValuesPlan {
        width,
        values: flat_values,
        exprs: flat_exprs,
        output_types: out_types.expect("VALUES rows verified non-empty"),
        output_names: (1..=width).map(|i| format!("column{i}")).collect(),
        order_by: Vec::new(),
        limit: None,
        offset: 0,
    })))
}

fn plan_set_operand(
    engine: &crate::Engine,
    expr: &sast::SetExpr,
    ctx: &PlanCtx,
) -> Result<QueryPlan> {
    match expr {
        sast::SetExpr::Select(select) => {
            finalize_select_plan(plan_select(engine, select, None, None, ctx)?)
        }
        sast::SetExpr::Query(inner) => plan_query(engine, inner, ctx),
        sast::SetExpr::SetOperation { .. } => plan_query_body(engine, expr, None, None, ctx),
        sast::SetExpr::Values(values) => plan_values_query(engine, values, ctx),
        _ => unsupported("UNION operand must be a SELECT"),
    }
}

/// Unify two UNION operand column types.
fn unify_union_types(a: SqlType, b: SqlType) -> Result<SqlType> {
    if a == b {
        return Ok(a);
    }
    if a == SqlType::Null {
        return Ok(b);
    }
    if b == SqlType::Null {
        return Ok(a);
    }
    if a.is_numeric() && b.is_numeric() {
        return Ok(SqlType::Float);
    }
    if is_textish(a) && is_textish(b) {
        return Ok(if a == SqlType::Symbol && b == SqlType::Symbol {
            SqlType::Symbol
        } else {
            SqlType::Text
        });
    }
    type_error(format!("UNION operand types {a} and {b} are incompatible"))
}

/// Apply a parenthesized query's outer ORDER BY / LIMIT to an inner plan.
fn apply_outer_order_limit(
    engine: &crate::Engine,
    qp: QueryPlan,
    order_by: Option<&sast::OrderBy>,
    limit_clause: Option<&sast::LimitClause>,
    ctx: &PlanCtx,
) -> Result<QueryPlan> {
    if order_by.is_none() && limit_clause.is_none() {
        return Ok(qp);
    }
    match qp {
        QueryPlan::Select(mut plan) => {
            if let Some(order_by) = order_by {
                let aliases = alias_map(&plan.projection);
                let columns = plan.columns.clone();
                plan.order_by = plan_order_by_with(
                    engine,
                    ctx,
                    &columns,
                    &plan.projection.clone(),
                    &aliases,
                    &mut plan.aggregates,
                    &mut plan.windows,
                    true,
                    order_by,
                    &[],
                )?;
                plan.is_aggregate = plan.is_aggregate
                    || plan
                        .order_by
                        .iter()
                        .any(|item| item.expr.contains_aggregate());
            }
            if let Some(limit_clause) = limit_clause {
                let (limit, offset) = parse_limit_clause(limit_clause)?;
                plan.limit = limit;
                plan.offset = offset;
            }
            refresh_referenced(&mut plan);
            Ok(QueryPlan::Select(plan))
        }
        QueryPlan::Union(mut union) => {
            if let Some(order_by) = order_by {
                let names = union.left.output_names();
                let tys = union.output_types.clone();
                let columns: Vec<CombinedColumn> = names
                    .iter()
                    .cloned()
                    .zip(tys.iter().copied())
                    .map(|(name, ty)| CombinedColumn {
                        qualifier: String::new(),
                        underlying: None,
                        physical_name: name.clone(),
                        name,
                        ty,
                    })
                    .collect();
                let mut aliases: HashMap<String, Expr> = HashMap::new();
                for (idx, col) in columns.iter().enumerate() {
                    aliases
                        .entry(col.name.clone())
                        .or_insert_with(|| Expr::Column {
                            idx,
                            name: col.name.clone(),
                            ty: col.ty,
                        });
                }
                let projection: Vec<ProjectionItem> = columns
                    .iter()
                    .enumerate()
                    .map(|(idx, col)| ProjectionItem {
                        expr: Expr::Column {
                            idx,
                            name: col.name.clone(),
                            ty: col.ty,
                        },
                        name: col.name.clone(),
                    })
                    .collect();
                let mut dummy_aggs: Vec<AggregateDef> = Vec::new();
                let mut dummy_windows: Vec<WindowDef> = Vec::new();
                union.order_by = plan_order_by_with(
                    engine,
                    ctx,
                    &columns,
                    &projection,
                    &aliases,
                    &mut dummy_aggs,
                    &mut dummy_windows,
                    false,
                    order_by,
                    &[],
                )?;
                if !dummy_aggs.is_empty() || !dummy_windows.is_empty() {
                    return unsupported("aggregate/window functions in UNION ORDER BY");
                }
            }
            if let Some(limit_clause) = limit_clause {
                let (limit, offset) = parse_limit_clause(limit_clause)?;
                union.limit = limit;
                union.offset = offset;
            }
            Ok(QueryPlan::Union(union))
        }
        QueryPlan::SetOp(mut setop) => {
            if let Some(order_by) = order_by {
                let names = setop.left.output_names();
                let tys = setop.output_types.clone();
                let columns: Vec<CombinedColumn> = names
                    .iter()
                    .cloned()
                    .zip(tys.iter().copied())
                    .map(|(name, ty)| CombinedColumn {
                        qualifier: String::new(),
                        underlying: None,
                        physical_name: name.clone(),
                        name,
                        ty,
                    })
                    .collect();
                let mut aliases: HashMap<String, Expr> = HashMap::new();
                for (idx, col) in columns.iter().enumerate() {
                    aliases
                        .entry(col.name.clone())
                        .or_insert_with(|| Expr::Column {
                            idx,
                            name: col.name.clone(),
                            ty: col.ty,
                        });
                }
                let projection: Vec<ProjectionItem> = columns
                    .iter()
                    .enumerate()
                    .map(|(idx, col)| ProjectionItem {
                        expr: Expr::Column {
                            idx,
                            name: col.name.clone(),
                            ty: col.ty,
                        },
                        name: col.name.clone(),
                    })
                    .collect();
                let mut dummy_aggs: Vec<AggregateDef> = Vec::new();
                let mut dummy_windows: Vec<WindowDef> = Vec::new();
                setop.order_by = plan_order_by_with(
                    engine,
                    ctx,
                    &columns,
                    &projection,
                    &aliases,
                    &mut dummy_aggs,
                    &mut dummy_windows,
                    false,
                    order_by,
                    &[],
                )?;
                if !dummy_aggs.is_empty() || !dummy_windows.is_empty() {
                    return unsupported("aggregate/window functions in set-operation ORDER BY");
                }
            }
            if let Some(limit_clause) = limit_clause {
                let (limit, offset) = parse_limit_clause(limit_clause)?;
                setop.limit = limit;
                setop.offset = offset;
            }
            Ok(QueryPlan::SetOp(setop))
        }
        QueryPlan::Values(mut values) => {
            if let Some(order_by) = order_by {
                let names = values.output_names.clone();
                let tys = values.output_types.clone();
                let columns: Vec<CombinedColumn> = names
                    .iter()
                    .cloned()
                    .zip(tys.iter().copied())
                    .map(|(name, ty)| CombinedColumn {
                        qualifier: String::new(),
                        underlying: None,
                        physical_name: name.clone(),
                        name,
                        ty,
                    })
                    .collect();
                let mut aliases: HashMap<String, Expr> = HashMap::new();
                for (idx, col) in columns.iter().enumerate() {
                    aliases
                        .entry(col.name.clone())
                        .or_insert_with(|| Expr::Column {
                            idx,
                            name: col.name.clone(),
                            ty: col.ty,
                        });
                }
                let projection: Vec<ProjectionItem> = columns
                    .iter()
                    .enumerate()
                    .map(|(idx, col)| ProjectionItem {
                        expr: Expr::Column {
                            idx,
                            name: col.name.clone(),
                            ty: col.ty,
                        },
                        name: col.name.clone(),
                    })
                    .collect();
                let mut dummy_aggs: Vec<AggregateDef> = Vec::new();
                let mut dummy_windows: Vec<WindowDef> = Vec::new();
                values.order_by = plan_order_by_with(
                    engine,
                    ctx,
                    &columns,
                    &projection,
                    &aliases,
                    &mut dummy_aggs,
                    &mut dummy_windows,
                    false,
                    order_by,
                    &[],
                )?;
                if !dummy_aggs.is_empty() || !dummy_windows.is_empty() {
                    return unsupported("aggregate/window functions in VALUES ORDER BY");
                }
            }
            if let Some(limit_clause) = limit_clause {
                let (limit, offset) = parse_limit_clause(limit_clause)?;
                values.limit = limit;
                values.offset = offset;
            }
            Ok(QueryPlan::Values(values))
        }
    }
}

/// Output-alias -> planned projection expression (first alias wins).
fn alias_map(projection: &[ProjectionItem]) -> HashMap<String, Expr> {
    let mut map: HashMap<String, Expr> = HashMap::new();
    for item in projection {
        map.entry(item.name.clone())
            .or_insert_with(|| item.expr.clone());
    }
    map
}

/// Recompute the referenced-column set after an outer ORDER BY/LIMIT
/// override on a parenthesized subquery.
fn refresh_referenced(plan: &mut SelectPlan) {
    let mut columns = BTreeSet::new();
    if let Some(e) = &plan.where_expr {
        e.collect_columns(&mut columns);
    }
    for e in &plan.group_by {
        e.collect_columns(&mut columns);
    }
    if let Some(e) = &plan.having {
        e.collect_columns(&mut columns);
    }
    for item in &plan.projection {
        item.expr.collect_columns(&mut columns);
    }
    for item in &plan.order_by {
        item.expr.collect_columns(&mut columns);
    }
    for def in &plan.aggregates {
        if let Some(arg) = &def.arg {
            arg.collect_columns(&mut columns);
        }
        for arg in &def.extra_args {
            arg.collect_columns(&mut columns);
        }
        for o in &def.order_by {
            o.expr.collect_columns(&mut columns);
        }
    }
    if let Some(sample) = &plan.sample_by {
        columns.insert(sample.ts_idx);
        columns.extend(sample.key_cols.iter().copied());
    }
    if let Some(latest) = &plan.latest_on {
        columns.insert(latest.ts_idx);
        columns.extend(latest.key_cols.iter().copied());
    }
    if let Some(idx) = plan.fl_ts_idx {
        columns.insert(idx);
    }
    for def in &plan.windows {
        if let Some(arg) = &def.arg {
            arg.collect_columns(&mut columns);
        }
        if let Some(arg) = &def.arg2 {
            arg.collect_columns(&mut columns);
        }
        for e in &def.partition_by {
            e.collect_columns(&mut columns);
        }
        for item in &def.order_by {
            item.expr.collect_columns(&mut columns);
        }
        if let Some(d) = &def.default {
            d.collect_columns(&mut columns);
        }
    }
    plan.referenced_columns = columns;
}

/// Flatten `GROUP BY` items containing `ROLLUP`/`CUBE`/`GROUPING
/// SETS` into the full key list plus the expansion (one key subset
/// per leg). Returns `(flat, None)` for a plain `GROUP BY`.
#[allow(clippy::type_complexity)]
fn flatten_group_by(exprs: &[AstExpr]) -> Result<(Vec<AstExpr>, Option<Vec<Vec<AstExpr>>>)> {
    fn push_flat(flat: &mut Vec<AstExpr>, e: &AstExpr) {
        if !flat.iter().any(|f| f == e) {
            flat.push(e.clone());
        }
    }
    let mut flat: Vec<AstExpr> = Vec::new();
    let mut per_element: Vec<Vec<Vec<AstExpr>>> = Vec::new();
    let mut has_modifier = false;
    for e in exprs {
        match e {
            // sqlparser groups each ROLLUP/CUBE element into a unit
            // (`Vec<Expr>`, usually a singleton or a parenthesised
            // tuple); alternatives combine whole units.
            AstExpr::Rollup(units) => {
                has_modifier = true;
                for unit in units {
                    for k in unit {
                        push_flat(&mut flat, k);
                    }
                }
                let mut alts: Vec<Vec<AstExpr>> = Vec::with_capacity(units.len() + 1);
                for n in (0..=units.len()).rev() {
                    let mut alt: Vec<AstExpr> = Vec::new();
                    for unit in &units[..n] {
                        for k in unit {
                            if !alt.iter().any(|a| a == k) {
                                alt.push(k.clone());
                            }
                        }
                    }
                    alts.push(alt);
                }
                per_element.push(alts);
            }
            AstExpr::Cube(units) => {
                has_modifier = true;
                if units.len() > 10 {
                    return unsupported("GROUP BY CUBE with more than 10 keys");
                }
                for unit in units {
                    for k in unit {
                        push_flat(&mut flat, k);
                    }
                }
                let n = units.len();
                let mut alts: Vec<Vec<AstExpr>> = Vec::with_capacity(1usize << n);
                for mask in (0usize..(1usize << n)).rev() {
                    let mut subset: Vec<AstExpr> = Vec::new();
                    for (i, unit) in units.iter().enumerate() {
                        if mask & (1usize << (n - 1 - i)) != 0 {
                            for k in unit {
                                if !subset.iter().any(|a| a == k) {
                                    subset.push(k.clone());
                                }
                            }
                        }
                    }
                    alts.push(subset);
                }
                per_element.push(alts);
            }
            AstExpr::GroupingSets(sets) => {
                has_modifier = true;
                for s in sets {
                    for k in s {
                        push_flat(&mut flat, k);
                    }
                }
                per_element.push(sets.clone());
            }
            other => {
                push_flat(&mut flat, other);
                per_element.push(vec![vec![other.clone()]]);
            }
        }
    }
    if !has_modifier {
        return Ok((flat, None));
    }
    // Cartesian product of the per-element alternatives.
    let mut legs: Vec<Vec<AstExpr>> = vec![Vec::new()];
    for alts in &per_element {
        let mut next: Vec<Vec<AstExpr>> = Vec::new();
        for leg in &legs {
            for alt in alts {
                let mut combined = leg.clone();
                for k in alt {
                    if !combined.iter().any(|c| c == k) {
                        combined.push(k.clone());
                    }
                }
                next.push(combined);
                if next.len() > 64 {
                    return unsupported(
                        "GROUP BY ROLLUP/CUBE/GROUPING SETS expansion exceeds 64 grouping sets",
                    );
                }
            }
        }
        legs = next;
    }
    Ok((flat, Some(legs)))
}

/// Replace `GROUPING(...)` / `GROUPING_ID(...)` calls in `expr` with
/// the literal bitmask for the grouping set `present` (first
/// argument is the most significant bit; a bit is 1 when its
/// argument is aggregated away in this leg). Arguments must be
/// grouping expressions of the query (members of `flat`).
fn replace_grouping_calls(expr: &mut Expr, present: &[Expr], flat: &[Expr]) -> Result<()> {
    if let Expr::Function { name, args, .. } = &*expr {
        if name == "grouping" || name == "grouping_id" {
            let mut mask: i64 = 0;
            for arg in args {
                if !flat.iter().any(|f| f == arg) {
                    return type_error(format!(
                        "arguments to {name}() must be grouping expressions of the query"
                    ));
                }
                let bit = if present.iter().any(|p| p == arg) {
                    0i64
                } else {
                    1i64
                };
                mask = (mask << 1) | bit;
            }
            *expr = Expr::Literal(Value::Long(mask));
            return Ok(());
        }
    }
    match expr {
        Expr::Unary { expr, .. } => replace_grouping_calls(expr, present, flat),
        Expr::Binary { left, right, .. } => {
            replace_grouping_calls(left, present, flat)?;
            replace_grouping_calls(right, present, flat)
        }
        Expr::IsNull { expr, .. } => replace_grouping_calls(expr, present, flat),
        Expr::InList { expr, list, .. } => {
            replace_grouping_calls(expr, present, flat)?;
            for e in list {
                replace_grouping_calls(e, present, flat)?;
            }
            Ok(())
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            replace_grouping_calls(expr, present, flat)?;
            replace_grouping_calls(low, present, flat)?;
            replace_grouping_calls(high, present, flat)
        }
        Expr::Like { expr, pattern, .. } => {
            replace_grouping_calls(expr, present, flat)?;
            replace_grouping_calls(pattern, present, flat)
        }
        Expr::Case {
            operand,
            whens,
            else_result,
            ..
        } => {
            if let Some(o) = operand {
                replace_grouping_calls(o, present, flat)?;
            }
            for (cond, res) in whens {
                replace_grouping_calls(cond, present, flat)?;
                replace_grouping_calls(res, present, flat)?;
            }
            if let Some(e) = else_result {
                replace_grouping_calls(e, present, flat)?;
            }
            Ok(())
        }
        Expr::Cast { expr, .. } => replace_grouping_calls(expr, present, flat),
        Expr::Function { args, .. } => {
            for a in args {
                replace_grouping_calls(a, present, flat)?;
            }
            Ok(())
        }
        Expr::Extract { expr, .. } => replace_grouping_calls(expr, present, flat),
        Expr::IsDistinctFrom { left, right, .. } => {
            replace_grouping_calls(left, present, flat)?;
            replace_grouping_calls(right, present, flat)
        }
        Expr::InSubquery { expr, .. } => replace_grouping_calls(expr, present, flat),
        Expr::AnyAllSubquery { expr, .. } => replace_grouping_calls(expr, present, flat),
        Expr::StrictNull { args, body, .. } => {
            for a in args {
                replace_grouping_calls(a, present, flat)?;
            }
            replace_grouping_calls(body, present, flat)
        }
        _ => Ok(()),
    }
}

/// Replace subtrees identical to an omitted grouping key with a
/// typed NULL (`CAST(NULL AS <key type>)`), so output types are
/// preserved in super-aggregate legs.
fn replace_omitted_keys(expr: &mut Expr, omitted: &[Expr]) {
    if let Some(key) = omitted.iter().find(|k| *k == expr) {
        let ty = key.ty();
        *expr = Expr::Cast {
            expr: Box::new(Expr::Literal(Value::Null)),
            target: ty,
        };
        return;
    }
    match expr {
        Expr::Unary { expr, .. } => replace_omitted_keys(expr, omitted),
        Expr::Binary { left, right, .. } => {
            replace_omitted_keys(left, omitted);
            replace_omitted_keys(right, omitted);
        }
        Expr::IsNull { expr, .. } => replace_omitted_keys(expr, omitted),
        Expr::InList { expr, list, .. } => {
            replace_omitted_keys(expr, omitted);
            for e in list {
                replace_omitted_keys(e, omitted);
            }
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            replace_omitted_keys(expr, omitted);
            replace_omitted_keys(low, omitted);
            replace_omitted_keys(high, omitted);
        }
        Expr::Like { expr, pattern, .. } => {
            replace_omitted_keys(expr, omitted);
            replace_omitted_keys(pattern, omitted);
        }
        Expr::Case {
            operand,
            whens,
            else_result,
            ..
        } => {
            if let Some(o) = operand {
                replace_omitted_keys(o, omitted);
            }
            for (cond, res) in whens {
                replace_omitted_keys(cond, omitted);
                replace_omitted_keys(res, omitted);
            }
            if let Some(e) = else_result {
                replace_omitted_keys(e, omitted);
            }
        }
        Expr::Cast { expr, .. } => replace_omitted_keys(expr, omitted),
        Expr::Function { args, .. } => {
            for a in args {
                replace_omitted_keys(a, omitted);
            }
        }
        Expr::Extract { expr, .. } => replace_omitted_keys(expr, omitted),
        Expr::IsDistinctFrom { left, right, .. } => {
            replace_omitted_keys(left, omitted);
            replace_omitted_keys(right, omitted);
        }
        Expr::InSubquery { expr, .. } => replace_omitted_keys(expr, omitted),
        Expr::AnyAllSubquery { expr, .. } => replace_omitted_keys(expr, omitted),
        Expr::StrictNull { args, body, .. } => {
            for a in args {
                replace_omitted_keys(a, omitted);
            }
            replace_omitted_keys(body, omitted);
        }
        _ => {}
    }
}

/// Per-leg transforms over the select-list/HAVING/ORDER BY trees:
/// `GROUPING()` calls become literals for `present`, then omitted
/// keys become typed NULLs. Aggregate arguments live in the
/// registry and are intentionally untouched.
fn transform_grouped_trees(plan: &mut SelectPlan, present: &[Expr], flat: &[Expr]) -> Result<()> {
    for item in &mut plan.projection {
        replace_grouping_calls(&mut item.expr, present, flat)?;
    }
    if let Some(h) = &mut plan.having {
        replace_grouping_calls(h, present, flat)?;
    }
    for item in &mut plan.order_by {
        replace_grouping_calls(&mut item.expr, present, flat)?;
    }
    let omitted: Vec<Expr> = flat
        .iter()
        .filter(|k| !present.iter().any(|p| p == *k))
        .cloned()
        .collect();
    if !omitted.is_empty() {
        for item in &mut plan.projection {
            replace_omitted_keys(&mut item.expr, &omitted);
        }
        if let Some(h) = &mut plan.having {
            replace_omitted_keys(h, &omitted);
        }
        for item in &mut plan.order_by {
            replace_omitted_keys(&mut item.expr, &omitted);
        }
    }
    Ok(())
}

/// Post-planning rewrites that need the finished `SelectPlan`:
/// `DISTINCT ON` (row_number window + outer filter) and
/// `ROLLUP`/`CUBE`/`GROUPING SETS` (per-leg clones folded as
/// `UNION ALL`). Plain plans get their `GROUPING()` calls folded
/// to literals. Called at both `plan_select` sites.
fn finalize_select_plan(mut plan: SelectPlan) -> Result<QueryPlan> {
    if !plan.distinct_on.is_empty() && !plan.grouping_sets.is_empty() {
        return unsupported(
            "DISTINCT ON cannot be combined with GROUP BY ROLLUP/CUBE/GROUPING SETS",
        );
    }
    if !plan.distinct_on.is_empty() {
        return distinct_on_rewrite(plan);
    }
    if !plan.grouping_sets.is_empty() {
        return rollup_rewrite(plan);
    }
    let present = plan.group_by.clone();
    transform_grouped_trees(&mut plan, &present, &present)?;
    Ok(QueryPlan::Select(Box::new(plan)))
}

/// `SELECT DISTINCT ON (k...)... ORDER BY k...,...`: add a hidden
/// `row_number() OVER (PARTITION BY k... ORDER BY <query order>)`
/// projection to the inner plan and wrap it in an outer derived
/// select keeping `rn = 1`, re-applying order (by hidden column
/// where the key is not a plain projection) and limit.
fn distinct_on_rewrite(mut plan: SelectPlan) -> Result<QueryPlan> {
    let distinct_on = std::mem::take(&mut plan.distinct_on);
    let orig_order = std::mem::take(&mut plan.order_by);
    let orig_limit = plan.limit;
    let orig_offset = plan.offset;
    plan.limit = None;
    plan.offset = 0;
    let orig_len = plan.projection.len();
    let win_order: Vec<WindowOrder> = if orig_order.is_empty() {
        distinct_on
            .iter()
            .map(|e| WindowOrder {
                expr: e.clone(),
                desc: false,
                nulls_first: None,
            })
            .collect()
    } else {
        orig_order
            .iter()
            .map(|o| WindowOrder {
                expr: o.expr.clone(),
                desc: o.desc,
                nulls_first: o.nulls_first,
            })
            .collect()
    };
    let win_id = plan.windows.len();
    plan.windows.push(WindowDef {
        func: WindowFunc::RowNumber,
        arg: None,
        arg2: None,
        star: false,
        offset: 0,
        default: None,
        partition_by: distinct_on,
        order_by: win_order,
        collect_order: Vec::new(),
        frame: None,
        ty: SqlType::Long,
    });
    plan.projection.push(ProjectionItem {
        expr: Expr::Window {
            id: win_id,
            ty: SqlType::Long,
        },
        name: "__esuyo_distinct_on_rn".to_string(),
    });
    let mut outer_order: Vec<OrderItem> = Vec::with_capacity(orig_order.len());
    for (i, item) in orig_order.iter().enumerate() {
        let idx = match plan.projection[..orig_len]
            .iter()
            .position(|p| p.expr == item.expr)
        {
            Some(pos) => pos,
            None => {
                let idx = plan.projection.len();
                plan.projection.push(ProjectionItem {
                    expr: item.expr.clone(),
                    name: format!("__esuyo_distinct_on_ord{i}"),
                });
                idx
            }
        };
        outer_order.push(OrderItem {
            expr: Expr::Column {
                idx,
                name: plan.projection[idx].name.clone(),
                ty: item.expr.ty(),
            },
            desc: item.desc,
            nulls_first: item.nulls_first,
        });
    }
    refresh_referenced(&mut plan);
    let qp = QueryPlan::Select(Box::new(plan));
    let inner_columns = qp.output_columns();
    let mut outer_ref = BTreeSet::new();
    for i in 0..orig_len {
        outer_ref.insert(i);
    }
    outer_ref.insert(orig_len);
    for o in &outer_order {
        if let Expr::Column { idx, .. } = &o.expr {
            outer_ref.insert(*idx);
        }
    }
    let projection: Vec<ProjectionItem> = inner_columns[..orig_len]
        .iter()
        .enumerate()
        .map(|(idx, c)| ProjectionItem {
            expr: Expr::Column {
                idx,
                name: c.name.clone(),
                ty: c.ty,
            },
            name: c.name.clone(),
        })
        .collect();
    let outer = SelectPlan {
        table: None,
        schema: Vec::new(),
        source: Some(Box::new(SourcePlan::Derived {
            query: Box::new(qp),
            qualifier: String::new(),
            column_aliases: Vec::new(),
            view: None,
        })),
        columns: inner_columns,
        projection,
        where_expr: Some(Expr::Binary {
            op: BinaryOp::Eq,
            left: Box::new(Expr::Column {
                idx: orig_len,
                name: "__esuyo_distinct_on_rn".to_string(),
                ty: SqlType::Long,
            }),
            right: Box::new(Expr::Literal(Value::Long(1))),
            ty: SqlType::Bool,
        }),
        group_by: Vec::new(),
        grouping_sets: Vec::new(),
        having: None,
        aggregates: Vec::new(),
        distinct: false,
        distinct_on: Vec::new(),
        order_by: outer_order,
        limit: orig_limit,
        offset: orig_offset,
        referenced_columns: outer_ref,
        is_aggregate: false,
        sample_by: None,
        latest_on: None,
        fl_ts_idx: None,
        windows: Vec::new(),
        locks: Vec::new(),
    };
    Ok(QueryPlan::Select(Box::new(outer)))
}

/// Expand `ROLLUP`/`CUBE`/`GROUPING SETS`: clone the plan per
/// grouping set with that subset as `group_by`, omitted keys and
/// `GROUPING()` folded per leg, legs folded as `UNION ALL`, and
/// the query's ORDER BY/LIMIT applied over the whole result via a
/// derived outer select (hidden order columns) or the union's own
/// limit tail when there is no ORDER BY.
fn rollup_rewrite(mut plan: SelectPlan) -> Result<QueryPlan> {
    let sets = std::mem::take(&mut plan.grouping_sets);
    let flat = plan.group_by.clone();
    if sets.iter().any(|s| s.is_empty()) && plan.aggregates.is_empty() {
        return unsupported(
            "GROUPING SETS with an empty grouping set requires an aggregate in the select list",
        );
    }
    let orig_order = plan.order_by.clone();
    let orig_limit = plan.limit;
    let orig_offset = plan.offset;
    let orig_len = plan.projection.len();

    // Single leg: keep the plan shape (and its ORDER BY/LIMIT).
    if sets.len() == 1 {
        let mut leg = plan;
        leg.group_by = sets[0].clone();
        transform_grouped_trees(&mut leg, &sets[0], &flat)?;
        return Ok(QueryPlan::Select(Box::new(leg)));
    }

    let mut legs: Vec<QueryPlan> = Vec::with_capacity(sets.len());
    let mut unified: Option<Vec<SqlType>> = None;
    for set in &sets {
        let mut leg = plan.clone();
        leg.group_by = set.clone();
        transform_grouped_trees(&mut leg, set, &flat)?;
        // Hidden order projections (transformed per leg).
        let leg_order = leg.order_by.clone();
        for (i, item) in leg_order.iter().enumerate() {
            leg.projection.push(ProjectionItem {
                expr: item.expr.clone(),
                name: format!("__esuyo_rollup_ord{i}"),
            });
        }
        leg.order_by = Vec::new();
        leg.limit = None;
        leg.offset = 0;
        refresh_referenced(&mut leg);
        let leg_types = leg.output_types();
        unified = Some(match unified {
            None => leg_types,
            Some(prev) => {
                let mut u = Vec::with_capacity(prev.len());
                for (a, b) in prev.iter().zip(leg_types.iter()) {
                    u.push(unify_union_types(*a, *b)?);
                }
                u
            }
        });
        legs.push(QueryPlan::Select(Box::new(leg)));
    }
    let unified = unified.unwrap_or_default();
    let mut folded = legs.remove(0);
    for leg in legs {
        folded = QueryPlan::Union(Box::new(UnionPlan {
            left: Box::new(folded),
            right: Box::new(leg),
            all: true,
            recursive_name: None,
            output_types: unified.clone(),
            order_by: Vec::new(),
            limit: None,
            offset: 0,
        }));
    }
    if orig_order.is_empty() {
        if let QueryPlan::Union(u) = &mut folded {
            u.limit = orig_limit;
            u.offset = orig_offset;
        }
        return Ok(folded);
    }
    // Outer derived select: project only the original columns,
    // order by the hidden per-leg order columns, apply limit.
    let inner_columns = folded.output_columns();
    let mut outer_ref = BTreeSet::new();
    for i in 0..orig_len {
        outer_ref.insert(i);
    }
    let mut outer_order: Vec<OrderItem> = Vec::with_capacity(orig_order.len());
    for (i, item) in orig_order.iter().enumerate() {
        outer_ref.insert(orig_len + i);
        outer_order.push(OrderItem {
            expr: Expr::Column {
                idx: orig_len + i,
                name: format!("__esuyo_rollup_ord{i}"),
                ty: item.expr.ty(),
            },
            desc: item.desc,
            nulls_first: item.nulls_first,
        });
    }
    let projection: Vec<ProjectionItem> = inner_columns[..orig_len]
        .iter()
        .enumerate()
        .map(|(idx, c)| ProjectionItem {
            expr: Expr::Column {
                idx,
                name: c.name.clone(),
                ty: c.ty,
            },
            name: c.name.clone(),
        })
        .collect();
    let outer = SelectPlan {
        table: None,
        schema: Vec::new(),
        source: Some(Box::new(SourcePlan::Derived {
            query: Box::new(folded),
            qualifier: String::new(),
            column_aliases: Vec::new(),
            view: None,
        })),
        columns: inner_columns,
        projection,
        where_expr: None,
        group_by: Vec::new(),
        grouping_sets: Vec::new(),
        having: None,
        aggregates: Vec::new(),
        distinct: false,
        distinct_on: Vec::new(),
        order_by: outer_order,
        limit: orig_limit,
        offset: orig_offset,
        referenced_columns: outer_ref,
        is_aggregate: false,
        sample_by: None,
        latest_on: None,
        fl_ts_idx: None,
        windows: Vec::new(),
        locks: Vec::new(),
    };
    Ok(QueryPlan::Select(Box::new(outer)))
}

/// Apply `alias(c1, c2,...)` column renames positionally. These are
/// FROM-clause renames: they change the output `name` only, never
/// `physical_name` (the privilege collector needs the physical name
/// — review R6-1).
fn apply_column_aliases(cols: &mut [CombinedColumn], aliases: &[String]) -> Result<()> {
    if aliases.len() > cols.len() {
        return type_error(format!(
            "table alias has {} column names for {} columns",
            aliases.len(),
            cols.len()
        ));
    }
    for (col, alias) in cols.iter_mut().zip(aliases.iter()) {
        col.name = alias.clone();
    }
    Ok(())
}

/// Relation-defining renames (a view's own column list
/// `CREATE VIEW v(x, y) AS …`, a CTE definition's column list):
/// these names *are* the relation's columns for privilege purposes,
/// so they update `physical_name` as well as `name` (review R6-1).
fn apply_relation_column_aliases(cols: &mut [CombinedColumn], aliases: &[String]) -> Result<()> {
    apply_column_aliases(cols, aliases)?;
    for (col, alias) in cols.iter_mut().zip(aliases.iter()) {
        col.physical_name = alias.clone();
    }
    Ok(())
}

/// Whether a combined column name matches `name` (exact, then
/// case-insensitive).
fn combined_name_matches(col: &CombinedColumn, name: &str) -> bool {
    col.name == name || col.name.eq_ignore_ascii_case(name)
}

/// Binding-syntax prechecks shared by scalar/table UDF calls
/// (review F12): positional arguments may not follow named ones
/// (PostgreSQL errors), and a named argument may not repeat.
/// Unknown named arguments are reported by the caller against
/// the candidate set (the name may exist on another overload).
fn check_binding_syntax(func: &str, raw: &[(Option<String>, AstExpr)]) -> Result<()> {
    let mut seen_named = false;
    let mut seen_names: Vec<&str> = Vec::new();
    for (pname, _) in raw {
        match pname {
            Some(n) => {
                seen_named = true;
                if seen_names.contains(&n.as_str()) {
                    return Err(Error::TypeError(format!(
                        "function {func} has multiple assignments to parameter {n:?}"
                    )));
                }
                seen_names.push(n.as_str());
            }
            None => {
                if seen_named {
                    return Err(Error::TypeError(format!(
                        "function {func}: positional argument follows a named argument \
                         (named notation must come last)"
                    )));
                }
            }
        }
    }
    Ok(())
}

/// Expand a set-returning user-defined function call in `FROM`
/// (`FROM tf(1, x := 2)`): arguments must be constants, are
/// substituted into the body query AST, and the body is planned
/// as a derived table (exactly like a view expansion, with the
/// shared depth guard). Returns `Ok(None)` when no
/// table/set-returning overload is registered under the name.
fn plan_udf_table_factor(
    engine: &crate::Engine,
    name_obj: &sast::ObjectName,
    args: &sast::TableFunctionArgs,
    alias: &Option<sast::TableAlias>,
    ctx: &PlanCtx,
) -> Result<Option<(SourcePlan, Vec<CombinedColumn>)>> {
    // Schema qualifier (review F4): `pg_catalog.…` never expands
    // a user function; other schemas do not exist here.
    let qualifier = object_name_qualifier(name_obj)?;
    if qualifier.iter().map(|s| s.as_str()).eq(["pg_catalog"]) {
        return Ok(None);
    }
    check_function_schema(&qualifier)?;
    let table = object_name_last(name_obj)?;
    let overloads = engine.user_functions_named(&table);
    let has_scalar = overloads.iter().any(|f| f.is_scalar());
    // Review N12: scalar overloads of the same name are fallback
    // candidates in FROM, so their parameter names are "known" to
    // the named-argument pre-check below.
    let scalar_param_names: Vec<String> = overloads
        .iter()
        .filter(|f| f.is_scalar())
        .flat_map(|f| f.params.iter().filter_map(|p| p.name.clone()))
        .collect();
    let candidates: Vec<super::udf::UserFunction> =
        overloads.into_iter().filter(|f| !f.is_scalar()).collect();
    if candidates.is_empty() {
        if has_scalar {
            // Scalar function in FROM (review F10): PostgreSQL
            // returns one row with one column named after the
            // function. Synthesize that as a derived table.
            return plan_scalar_udf_factor(engine, &table, args, alias, ctx);
        }
        return Ok(None);
    }
    if ctx.view_depth >= 16 || ctx.udf_depth >= super::udf::MAX_UDF_DEPTH {
        return type_error(format!(
            "table function expansion too deep at {table} (recursive function definition?)"
        ));
    }
    let (alias_name, col_aliases): (Option<String>, Vec<String>) = match alias {
        Some(a) => (
            Some(norm_ident(&a.name)),
            a.columns.iter().map(|c| norm_ident(&c.name)).collect(),
        ),
        None => (None, Vec::new()),
    };
    let arg_asts: Vec<sast::FunctionArg> = args.args.clone();
    let mut raw: Vec<(Option<String>, AstExpr)> = Vec::with_capacity(arg_asts.len());
    for arg in &arg_asts {
        match arg {
            sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => {
                raw.push((None, e.clone()));
            }
            sast::FunctionArg::Named {
                name: pname,
                arg: sast::FunctionArgExpr::Expr(e),
                ..
            } => {
                raw.push((Some(norm_ident(pname)), e.clone()));
            }
            _ => return unsupported(format!("arguments of table function {table}")),
        }
    }
    check_binding_syntax(&table, &raw)?;
    for (pname, _) in &raw {
        if let Some(n) = pname {
            let known = candidates.iter().any(|c| {
                c.params
                    .iter()
                    .any(|p| p.name.as_deref() == Some(n.as_str()))
            }) || scalar_param_names.iter().any(|p| p == n);
            if !known {
                return Err(Error::TypeError(format!(
                    "function {table} has no parameter named {n:?}"
                )));
            }
        }
    }
    // Bind + score candidates exactly like the scalar path, but
    // arguments must be constants (planned over an empty scope).
    // (score, defaults_used, candidate, bound AST args, planned
    // args) — type inferred from the assignments below.
    let mut best = None;
    let mut best_tie = false;
    for cand in &candidates {
        let mut slots: Vec<Option<AstExpr>> = vec![None; cand.params.len()];
        let mut positional = 0usize;
        let mut viable = true;
        for (pname, ast) in &raw {
            let slot = match pname {
                Some(n) => {
                    match cand
                        .params
                        .iter()
                        .position(|p| p.name.as_deref() == Some(n.as_str()))
                    {
                        Some(s) => s,
                        None => {
                            viable = false;
                            break;
                        }
                    }
                }
                None => {
                    let s = positional;
                    positional += 1;
                    s
                }
            };
            if slot >= slots.len() || slots[slot].is_some() {
                viable = false;
                break;
            }
            slots[slot] = Some(ast.clone());
        }
        if !viable
            || slots
                .iter()
                .zip(cand.params.iter())
                .any(|(s, p)| s.is_none() && p.default_sql.is_none())
        {
            continue;
        }
        let defaults_used = slots.iter().filter(|s| s.is_none()).count();
        let mut bound: Vec<AstExpr> = Vec::with_capacity(slots.len());
        let mut planned_bound: Vec<Expr> = Vec::with_capacity(slots.len());
        // F7: same implicit-cast scoring as the scalar path.
        let mut score = (0usize, 0usize, 0usize);
        for (slot, p) in slots.into_iter().zip(cand.params.iter()) {
            let from_default = slot.is_none();
            let ast = match slot {
                Some(ast) => ast,
                None => super::udf::parse_expr_text(p.default_sql.as_deref().expect("checked"))?,
            };
            let planned = plan_expr_over_columns(engine, ctx, &[], &ast).map_err(|e| {
                Error::TypeError(format!(
                    "table function {table} arguments must be constants: {e}"
                ))
            })?;
            super::udf::check_planned_expr(&planned, false)?;
            let aty = planned.ty();
            let arg_score = if from_default {
                if aty == p.ty {
                    Some((0usize, 0usize, 0usize))
                } else if aty == SqlType::Null {
                    Some((1, 0, 0))
                } else if super::udf::castable(aty, p.ty) {
                    Some((2, 0, 0))
                } else {
                    None
                }
            } else {
                super::udf::match_score(aty, p.ty, super::udf::is_text_literal(&planned))
            };
            match arg_score {
                Some((a, b, c)) => {
                    score.0 += a;
                    score.1 += b;
                    score.2 += c;
                }
                None => {
                    viable = false;
                    break;
                }
            }
            bound.push(ast);
            planned_bound.push(planned);
        }
        if !viable {
            continue;
        }
        match &best {
            None => {
                best = Some((score, defaults_used, cand.clone(), bound, planned_bound));
                best_tie = false;
            }
            Some((bs, bd, _, _, _)) if (score, defaults_used) < (*bs, *bd) => {
                best = Some((score, defaults_used, cand.clone(), bound, planned_bound));
                best_tie = false;
            }
            Some((bs, bd, _, _, _)) if score == *bs && defaults_used == *bd => {
                best_tie = true;
            }
            _ => {}
        }
    }
    let (_, _, cand, bound, planned_bound) = match best {
        Some(b) if !best_tie => b,
        Some(_) => {
            return Err(Error::TypeError(format!(
                "function {table} is ambiguous (multiple overloads match; cast an argument to disambiguate)"
            )));
        }
        None => {
            // Review N12: no table overload is viable for these
            // arguments — fall back to a scalar overload in FROM
            // (`SELECT * FROM scal1(41)` shape) when one exists.
            if has_scalar {
                return plan_scalar_udf_factor(engine, &table, args, alias, ctx);
            }
            return Err(Error::UndefinedFunction(format!(
                "function {table} does not exist for the supplied argument types"
            )));
        }
    };
    {
        // N7: EXECUTE privilege on the resolved overload.
        let ident = engine.session_identity_for(None);
        engine.check_function_execute(&ident, &cand.name, &cand.signature_types())?;
    }
    let declared = cand.output_columns();
    let mut query = super::udf::parse_query_body(&cand.body_sql)?;
    let names: Vec<Option<String>> = cand.params.iter().map(|p| p.name.clone()).collect();
    let mut sub = super::udf::ParamSubstituter::new(names, bound, true);
    sub.query(&mut query);
    sub.finish(&cand.name)?;
    // F2 (table bodies): a volatile constant argument substituted
    // at more than one site would evaluate per site.
    for (i, arg) in planned_bound.iter().enumerate() {
        super::udf::check_volatile_argument(&cand.name, i, arg, sub.refs[i])?;
    }
    rewrite_tvf_query(&mut query)?;
    let mut inner_ctx = ctx.clone();
    inner_ctx.view_depth = ctx.view_depth + 1;
    inner_ctx.udf_depth = ctx.udf_depth + 1;
    inner_ctx.ctes.clear();
    inner_ctx.outer.clear();
    let mut planned = plan_query(engine, &query, &inner_ctx)?;
    check_table_function_outputs(&planned, &declared, &cand.signature(), false)?;
    fixup_table_function_outputs(&mut planned, &declared, &cand.signature())?;
    let qualifier = alias_name.clone().unwrap_or_else(|| table.clone());
    let mut cols = planned.output_columns();
    for col in &mut cols {
        col.qualifier = qualifier.clone();
        col.underlying = Some(table.clone());
    }
    apply_column_aliases(&mut cols, &col_aliases)?;
    Ok(Some((
        SourcePlan::Derived {
            query: Box::new(planned),
            qualifier,
            column_aliases: col_aliases,
            view: None,
        },
        cols,
    )))
}

/// Plan a scalar user-defined function used in FROM
/// (`FROM scal1(41)`): a one-row, one-column derived table whose
/// column is named after the function (review F10). Built by
/// planning the synthesized `SELECT <call> AS <name>` query, so
/// overload resolution, binding checks (F12) and STRICT handling
/// are exactly the scalar-context ones. Arguments are planned
/// in the empty derived scope (constants only, like table
/// functions).
fn plan_scalar_udf_factor(
    engine: &crate::Engine,
    table: &str,
    args: &sast::TableFunctionArgs,
    alias: &Option<sast::TableAlias>,
    ctx: &PlanCtx,
) -> Result<Option<(SourcePlan, Vec<CombinedColumn>)>> {
    if ctx.view_depth >= 16 || ctx.udf_depth >= super::udf::MAX_UDF_DEPTH {
        return type_error(format!(
            "table function expansion too deep at {table} (recursive function definition?)"
        ));
    }
    let (alias_name, col_aliases): (Option<String>, Vec<String>) = match alias {
        Some(a) => (
            Some(norm_ident(&a.name)),
            a.columns.iter().map(|c| norm_ident(&c.name)).collect(),
        ),
        None => (None, Vec::new()),
    };
    let args_sql: Vec<String> = args.args.iter().map(|a| a.to_string()).collect();
    let quoted = super::udf::quote_ident(table);
    let text = format!("SELECT {quoted}({}) AS {quoted}", args_sql.join(", "));
    let mut query = super::udf::parse_query_body(&text)?;
    let mut stmt = sast::Statement::Query(Box::new(query.clone()));
    super::pg_compat::rewrite_generate_series(&mut stmt)?;
    if let sast::Statement::Query(q) = stmt {
        query = *q;
    }
    let mut inner_ctx = ctx.clone();
    inner_ctx.view_depth = ctx.view_depth + 1;
    inner_ctx.udf_depth = ctx.udf_depth + 1;
    inner_ctx.ctes.clear();
    inner_ctx.outer.clear();
    let planned = plan_query(engine, &query, &inner_ctx)?;
    let qualifier = alias_name.clone().unwrap_or_else(|| table.to_string());
    let mut cols = planned.output_columns();
    for col in &mut cols {
        col.qualifier = qualifier.clone();
        col.underlying = Some(table.to_string());
    }
    apply_column_aliases(&mut cols, &col_aliases)?;
    Ok(Some((
        SourcePlan::Derived {
            query: Box::new(planned),
            qualifier,
            column_aliases: col_aliases,
            view: None,
        },
        cols,
    )))
}

/// Rewrite `generate_series`/`unnest` table factors in a parsed
/// query via the statement-level TVF rewrite (review F10), so
/// table-function bodies plan exactly like the same query written
/// inline (body validation calls `plan_query` directly and would
/// otherwise miss the rewrite).
fn rewrite_tvf_query(query: &mut sast::Query) -> Result<()> {
    let mut stmt = sast::Statement::Query(Box::new(query.clone()));
    super::pg_compat::rewrite_generate_series(&mut stmt)?;
    if let sast::Statement::Query(q) = stmt {
        *query = *q;
    }
    Ok(())
}

/// Plan one table factor (base table, CTE reference, derived table or
/// parenthesised join) into a source node plus its output schema.
/// Plan a generated SELECT (used by PIVOT/UNPIVOT lowering). The SQL is
/// produced by this crate, never by the client, but is still parsed and
/// validated by the ordinary planner so result types/Describe match
/// hand-written queries.
fn plan_synthetic_query(engine: &crate::Engine, sql: &str, ctx: &PlanCtx) -> Result<QueryPlan> {
    let stmts = sqlparser::parser::Parser::parse_sql(&sqlparser::dialect::GenericDialect {}, sql)
        .map_err(|e| {
        Error::Parse(format!(
            "generated PIVOT/UNPIVOT SQL does not parse: {e}\nSQL: {sql}"
        ))
    })?;
    match stmts.into_iter().next() {
        Some(sast::Statement::Query(q)) => plan_query(engine, &q, ctx),
        _ => unsupported("generated PIVOT/UNPIVOT statement is not a query"),
    }
}

/// Constant-fold a numeric literal expression (numbers, unary
/// +/-, and +,-,*,/ over them) to `f64`. `None` for anything else.
fn const_f64_expr(e: &sast::Expr) -> Option<f64> {
    match e {
        sast::Expr::Value(sast::ValueWithSpan {
            value: sast::Value::Number(s, _),
            ..
        }) => s.parse::<f64>().ok(),
        sast::Expr::UnaryOp { op, expr, .. } => {
            let v = const_f64_expr(expr)?;
            match op {
                sast::UnaryOperator::Minus => Some(-v),
                sast::UnaryOperator::Plus => Some(v),
                _ => None,
            }
        }
        sast::Expr::BinaryOp { left, op, right } => {
            let (a, b) = (const_f64_expr(left)?, const_f64_expr(right)?);
            match op {
                sast::BinaryOperator::Plus => Some(a + b),
                sast::BinaryOperator::Minus => Some(a - b),
                sast::BinaryOperator::Multiply => Some(a * b),
                sast::BinaryOperator::Divide => Some(a / b),
                _ => None,
            }
        }
        sast::Expr::Nested(inner) => const_f64_expr(inner),
        _ => None,
    }
}

/// Resolve a `TABLESAMPLE` clause to a [`TableSamplePlan`],
/// validating the percentage the way PostgreSQL does (`2202H`
/// outside 0–100). Only the `BERNOULLI`/`SYSTEM` methods with a
/// constant percentage and an optional constant `REPEATABLE` seed
/// are supported.
fn plan_table_sample(sample: &sast::TableSampleKind) -> Result<TableSamplePlan> {
    let s = match sample {
        sast::TableSampleKind::BeforeTableAlias(b) | sast::TableSampleKind::AfterTableAlias(b) => b,
    };
    if s.bucket.is_some() || s.offset.is_some() {
        return unsupported("TABLESAMPLE ... BUCKET / OFFSET clauses");
    }
    if s.modifier != sast::TableSampleModifier::TableSample {
        return unsupported("TABLESAMPLE with the SAMPLE keyword");
    }
    let system = match s.name {
        Some(sast::TableSampleMethod::Bernoulli) => false,
        Some(sast::TableSampleMethod::System) => true,
        // PostgreSQL's grammar requires the method name; the bare
        // `TABLESAMPLE (50)` form is a syntax error at the "(".
        None => return Err(Error::Parse("syntax error at or near \"(\"".to_string())),
        other => {
            return unsupported(format!(
                "TABLESAMPLE method {other:?} (only BERNOULLI and SYSTEM are supported)"
            ))
        }
    };
    let quantity = s.quantity.as_ref().ok_or_else(|| {
        Error::TypeError("TABLESAMPLE requires a percentage argument".to_string())
    })?;
    if quantity.unit == Some(sast::TableSampleUnit::Rows) {
        // PostgreSQL has no ROWS unit (ClickHouse syntax the parser
        // also accepts): a syntax error at the ROWS keyword.
        return Err(Error::Parse("syntax error at or near \"ROWS\"".to_string()));
    }
    let percent = const_f64_expr(&quantity.value).ok_or_else(|| {
        Error::TypeError("TABLESAMPLE percentage must be a constant numeric expression".to_string())
    })?;
    if !(0.0..=100.0).contains(&percent) {
        return Err(Error::InvalidTablesampleArgument(
            "sample percentage must be between 0 and 100".to_string(),
        ));
    }
    let seed = match &s.seed {
        None => None,
        Some(seed) => {
            if seed.modifier != sast::TableSampleSeedModifier::Repeatable {
                return unsupported("TABLESAMPLE SEED clause (use REPEATABLE)");
            }
            let v = match &seed.value.value {
                sast::Value::Number(text, _) => text.parse::<f64>().ok(),
                _ => None,
            };
            Some(v.ok_or_else(|| {
                Error::TypeError(
                    "TABLESAMPLE REPEATABLE seed must be a constant number".to_string(),
                )
            })?)
        }
    };
    Ok(TableSamplePlan {
        system,
        percent,
        seed,
    })
}

fn plan_table_factor(
    engine: &crate::Engine,
    factor: &sast::TableFactor,
    ctx: &PlanCtx,
) -> Result<(SourcePlan, Vec<CombinedColumn>)> {
    match factor {
        sast::TableFactor::Table {
            name,
            alias,
            args,
            sample,
            ..
        } => {
            // Every FROM tail the parser accepts must be either
            // implemented here or refused loudly (issues #298/#300: a
            // tail accepted and ignored returns wrong rows silently).
            // TABLESAMPLE on a plain table and WITH ORDINALITY on
            // generate_series/unnest (converted by the TVF rewrite
            // before planning) are implemented; `ONLY t` is a no-op
            // (no table inheritance); the rest is refused by the
            // shared guard, also used by every factor rewrite.
            super::table_decorations::refuse_dropped_table_decorations(factor)?;
            if args.is_some() {
                if let Some(r) = plan_udf_table_factor(
                    engine,
                    name,
                    args.as_ref().expect("checked is_some"),
                    alias,
                    ctx,
                )? {
                    return Ok(r);
                }
                let fname = object_name_last(name).unwrap_or_else(|_| name.to_string());
                if matches!(fname.as_str(), "generate_series" | "unnest") {
                    return unsupported(format!(
                        "table-valued function {fname}(...) in FROM in this form \
                         (the plain generate_series(...)/unnest(...) forms are supported)"
                    ));
                }
                return unsupported(format!(
                    "table-valued function {fname}(...) in FROM is outside the \
                     supported set (only generate_series(...) and unnest(...) \
                     table functions in FROM are supported)"
                ));
            }
            // PostgreSQL refuses TABLESAMPLE on CTE and view
            // references (0A000, "can only be applied to tables and
            // materialized views") *before* it validates the
            // percentage, so those forms check the raw clause first.
            // Everything else resolves (and validates) the sample
            // here — an out-of-range percentage refuses exactly as
            // PostgreSQL does (2202H) — and sampling itself runs in
            // the executor on the base-table source.
            let table = object_name_last(name)?;
            if sample.is_some()
                && (ctx.lookup_cte(&table).is_some() || engine.view_query(&table).is_some())
            {
                return Err(Error::Unsupported(
                    "TABLESAMPLE clause can only be applied to tables and materialized views"
                        .to_string(),
                ));
            }
            let sample_plan = match sample {
                Some(s) => Some(plan_table_sample(s)?),
                None => None,
            };
            let (alias_name, col_aliases): (Option<String>, Vec<String>) = match alias {
                Some(a) => (
                    Some(norm_ident(&a.name)),
                    a.columns.iter().map(|c| norm_ident(&c.name)).collect(),
                ),
                None => (None, Vec::new()),
            };
            if let Some((body, cte_cols)) = ctx.lookup_cte(&table) {
                let mut cols = body.output_columns();
                if !cte_cols.is_empty() {
                    apply_relation_column_aliases(&mut cols, cte_cols)?;
                }
                let qualifier = alias_name.clone().unwrap_or_else(|| table.clone());
                for col in &mut cols {
                    col.qualifier = qualifier.clone();
                    col.underlying = Some(table.clone());
                }
                apply_column_aliases(&mut cols, &col_aliases)?;
                let body = (*body).clone();
                return Ok((
                    SourcePlan::CteRef {
                        query: Box::new(body),
                        name: table,
                        alias: alias_name,
                        column_aliases: col_aliases,
                        cte_column_aliases: cte_cols.to_vec(),
                    },
                    cols,
                ));
            }
            // View expansion: a stored view name in FROM plans as its
            // defining query (a derived-table source), with the view
            // name (or the use-site alias) as qualifier. Depth-capped
            // so a recursive view definition fails instead of
            // looping. Views in non-FROM positions (UPDATE/DELETE
            // targets, FROM/USING sources) stay table-only: those
            // planners never reach this branch.
            if let Some(view_sql) = engine.view_query(&table) {
                if ctx.view_depth >= 16 {
                    return type_error("view expansion too deep (recursive view definition?)");
                }
                let mut stmts = sqlparser::parser::Parser::parse_sql(
                    &sqlparser::dialect::GenericDialect {},
                    &view_sql,
                )
                .map_err(|e| {
                    Error::Parse(format!("view {table:?} definition does not parse: {e}"))
                })?;
                let view_query_ast = match stmts.drain(..).next() {
                    Some(sast::Statement::Query(q)) => q,
                    _ => {
                        return Err(Error::TypeError(format!(
                            "view {table:?} definition is not a query"
                        )));
                    }
                };
                // R5-3: decorrelation/TVF rewrites never ran over the
                // stored text (views created before the CREATE-time
                // rewrite, or replicated verbatim), so apply them at
                // expansion too. Idempotent on already-rewritten text.
                let mut stmt = sast::Statement::Query(view_query_ast);
                super::tvf::rewrite(engine, &mut stmt)?;
                let view_query_ast = match stmt {
                    sast::Statement::Query(q) => q,
                    _ => {
                        return Err(Error::TypeError(format!(
                            "view {table:?} definition is not a query"
                        )));
                    }
                };
                let mut inner_ctx = ctx.clone();
                inner_ctx.view_depth = ctx.view_depth + 1;
                inner_ctx.ctes.clear();
                inner_ctx.outer.clear();
                let query = plan_query(engine, &view_query_ast, &inner_ctx)?;
                let qualifier = alias_name.clone().unwrap_or_else(|| table.clone());
                let mut cols = query.output_columns();
                for col in &mut cols {
                    col.qualifier = qualifier.clone();
                    col.underlying = Some(table.clone());
                }
                // R5-3: the view's own column list renames first;
                // use-site `AS alias(c1,...)` renames on top of it.
                let view_cols = engine.view_columns(&table);
                if !view_cols.is_empty() {
                    apply_relation_column_aliases(&mut cols, &view_cols)?;
                }
                apply_column_aliases(&mut cols, &col_aliases)?;
                return Ok((
                    SourcePlan::Derived {
                        query: Box::new(query),
                        qualifier,
                        column_aliases: col_aliases,
                        view: Some(table.clone()),
                    },
                    cols,
                ));
            }
            // An unpopulated materialized view refuses reads with
            // PostgreSQL's 55000 (`has not been populated`) — its
            // (empty) storage table must never surface as a
            // silently-empty relation.
            if let Some(def) = engine.matview_def(&table) {
                if !def.populated {
                    return Err(Error::MatViewNotPopulated(table.clone()));
                }
            }
            let handle = engine.lookup_table(&table)?;
            let schema = handle.schema().to_vec();
            let qualifier = alias_name.clone().unwrap_or_else(|| table.clone());
            let underlying = if alias_name.is_some() {
                Some(table.clone())
            } else {
                None
            };
            let mut cols = columns_from_schema(&schema, &qualifier, underlying);
            apply_column_aliases(&mut cols, &col_aliases)?;
            Ok((
                SourcePlan::Table {
                    name: table,
                    alias: alias_name,
                    column_aliases: col_aliases,
                    sample: sample_plan,
                },
                cols,
            ))
        }
        sast::TableFactor::Derived {
            lateral,
            subquery,
            alias,
            sample,
        } => {
            if *lateral {
                let alias_text = match alias {
                    Some(a) => norm_ident(&a.name),
                    None => "<unnamed>".to_string(),
                };
                let mut sub = subquery.to_string();
                if sub.chars().count() > 160 {
                    sub = format!("{}...", sub.chars().take(160).collect::<String>());
                }
                return unsupported(format!(
                    "LATERAL derived table {alias_text} ({sub}) cannot be \
                     decorrelated: this LATERAL shape is outside the supported \
                     set (uncorrelated and equality-correlated LATERAL derived \
                     tables against preceding FROM items are supported, \
                     including aggregate and ORDER BY/LIMIT forms)"
                ));
            }
            if sample.is_some() {
                return Err(Error::Parse(
                    "syntax error at or near \"TABLESAMPLE\"".to_string(),
                ));
            }
            let query = plan_query(engine, subquery, ctx)?;
            let (qualifier, col_aliases): (String, Vec<String>) = match alias {
                Some(a) => (
                    norm_ident(&a.name),
                    a.columns.iter().map(|c| norm_ident(&c.name)).collect(),
                ),
                None => (String::new(), Vec::new()),
            };
            let mut cols = query.output_columns();
            for col in &mut cols {
                col.qualifier = qualifier.clone();
                col.underlying = None;
            }
            apply_column_aliases(&mut cols, &col_aliases)?;
            Ok((
                SourcePlan::Derived {
                    query: Box::new(query),
                    qualifier,
                    column_aliases: col_aliases,
                    view: None,
                },
                cols,
            ))
        }
        sast::TableFactor::Pivot {
            table,
            aggregate_functions,
            value_column,
            value_source,
            default_on_null,
            alias,
        } => {
            // A PIVOT is a derived table of conditional aggregates. Plan
            // the input once to learn its column names, then re-plan a
            // generated SELECT through the normal SELECT planner so
            // types, aggregates and Describe stay identical to hand-
            // written SQL. See `sql/pivot.rs`.
            super::table_decorations::refuse_dropped_table_decorations(table)?;
            let (_, inner_cols) = plan_table_factor(engine, table, ctx)?;
            let names: Vec<String> = inner_cols.iter().map(|c| c.name.clone()).collect();
            let sql = super::pivot::pivot_sql(
                &table.to_string(),
                aggregate_functions,
                value_column,
                value_source,
                default_on_null.as_ref(),
                &names,
            )?;
            let qp = plan_synthetic_query(engine, &sql, ctx)?;
            let (qualifier, col_aliases) = match alias {
                Some(a) => (
                    norm_ident(&a.name),
                    a.columns.iter().map(|c| norm_ident(&c.name)).collect(),
                ),
                None => (String::new(), Vec::new()),
            };
            let mut cols = qp.output_columns();
            for col in &mut cols {
                col.qualifier = qualifier.clone();
            }
            apply_column_aliases(&mut cols, &col_aliases)?;
            Ok((
                SourcePlan::Derived {
                    query: Box::new(qp),
                    qualifier,
                    column_aliases: col_aliases,
                    view: None,
                },
                cols,
            ))
        }
        sast::TableFactor::Unpivot {
            table,
            value,
            name,
            columns,
            null_inclusion,
            alias,
        } => {
            // UNPIVOT is a UNION ALL over one branch per listed column.
            super::table_decorations::refuse_dropped_table_decorations(table)?;
            let (_, inner_cols) = plan_table_factor(engine, table, ctx)?;
            let names: Vec<String> = inner_cols.iter().map(|c| c.name.clone()).collect();
            let sql = super::pivot::unpivot_sql(
                &table.to_string(),
                value,
                name,
                columns,
                null_inclusion.as_ref(),
                &names,
            )?;
            let qp = plan_synthetic_query(engine, &sql, ctx)?;
            let (qualifier, col_aliases) = match alias {
                Some(a) => (
                    norm_ident(&a.name),
                    a.columns.iter().map(|c| norm_ident(&c.name)).collect(),
                ),
                None => (String::new(), Vec::new()),
            };
            let mut cols = qp.output_columns();
            for col in &mut cols {
                col.qualifier = qualifier.clone();
            }
            apply_column_aliases(&mut cols, &col_aliases)?;
            Ok((
                SourcePlan::Derived {
                    query: Box::new(qp),
                    qualifier,
                    column_aliases: col_aliases,
                    view: None,
                },
                cols,
            ))
        }
        sast::TableFactor::NestedJoin {
            table_with_joins,
            alias,
        } => {
            let (source, mut cols) = plan_table_with_joins(engine, table_with_joins, ctx)?;
            if let Some(a) = alias {
                let qualifier = norm_ident(&a.name);
                for col in &mut cols {
                    col.qualifier = qualifier.clone();
                }
                let col_aliases: Vec<String> =
                    a.columns.iter().map(|c| norm_ident(&c.name)).collect();
                apply_column_aliases(&mut cols, &col_aliases)?;
            }
            Ok((source, cols))
        }
        other => unsupported(format!("FROM item: {other}")),
    }
}

/// Output schema of a binary join: concatenation, except that `USING`
/// columns on the right are merged into (dropped in favour of) the
/// left side's.
fn join_output_columns(
    left: &[CombinedColumn],
    right: &[CombinedColumn],
    using: &[String],
) -> Vec<CombinedColumn> {
    let mut out: Vec<CombinedColumn> = left.to_vec();
    for col in right {
        if using.iter().any(|u| combined_name_matches(col, u)) {
            continue;
        }
        out.push(col.clone());
    }
    out
}

/// Maximum join nodes in one FROM clause (review2, Finding 2).
/// Join chains plan into a left-deep `SourcePlan::Join` tree and
/// `execute_source` recurses over its left spine: measured on a
/// 2 MiB stack (debug build) execution overflows at roughly 650
/// joins, so chains are rejected here - before the deep plan tree
/// is built or executed - with a wide safety margin. The sqlparser
/// AST itself stores joins in a flat Vec and is not the hazard.
const MAX_JOIN_CHAIN: usize = 256;

/// Flatten top-level `AND` conjuncts (iterative, left-to-right).
fn top_conjuncts<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
    let mut stack: Vec<&'a Expr> = vec![expr];
    while let Some(e) = stack.pop() {
        match e {
            Expr::Binary {
                op: BinaryOp::And,
                left,
                right,
                ..
            } => {
                stack.push(right);
                stack.push(left);
            }
            other => out.push(other),
        }
    }
}

fn expr_col_set(expr: &Expr) -> BTreeSet<usize> {
    let mut out = BTreeSet::new();
    expr.collect_columns(&mut out);
    out
}

/// Expand a bare-column ASOF/LT key list (`ON (sym[, px])`, #259)
/// into the conjunction of same-named left/right equalities —
/// identical to planning the qualified form by hand. Each name
/// must resolve uniquely on both sides; a name missing from a side
/// or ambiguous within a side is a type error.
fn build_bare_asof_on(
    left: &[CombinedColumn],
    right: &[CombinedColumn],
    bare_cols: &[String],
) -> Result<Expr> {
    fn find_unique(side: &[CombinedColumn], name: &str, which: &str) -> Result<usize> {
        let hits: Vec<usize> = side
            .iter()
            .enumerate()
            .filter(|(_, c)| c.name == name || c.name.eq_ignore_ascii_case(name))
            .map(|(i, _)| i)
            .collect();
        match hits.len() {
            1 => Ok(hits[0]),
            0 => type_error(format!(
                "ASOF JOIN bare ON column {name:?} is not in the {which} source"
            )),
            _ => type_error(format!(
                "ambiguous column reference {name:?} in ASOF JOIN bare ON (qualify it with explicit equalities)"
            )),
        }
    }
    let mut acc: Option<Expr> = None;
    for name in bare_cols {
        let li = find_unique(left, name, "left")?;
        let ri = find_unique(right, name, "right")?;
        let lc = left[li].clone();
        let rc = right[ri].clone();
        if !comparable(lc.ty, rc.ty) {
            return type_error(format!(
                "ASOF JOIN bare ON column {name:?} has incompatible types ({} vs {})",
                lc.ty, rc.ty
            ));
        }
        let eq = Expr::Binary {
            op: BinaryOp::Eq,
            left: Box::new(Expr::Column {
                idx: li,
                name: lc.name,
                ty: lc.ty,
            }),
            right: Box::new(Expr::Column {
                idx: left.len() + ri,
                name: rc.name,
                ty: rc.ty,
            }),
            ty: SqlType::Bool,
        };
        acc = Some(match acc {
            None => eq,
            Some(a) => Expr::Binary {
                op: BinaryOp::And,
                left: Box::new(a),
                right: Box::new(eq),
                ty: SqlType::Bool,
            },
        });
    }
    Ok(acc.unwrap_or(Expr::Literal(Value::Bool(true))))
}

/// `WINDOW JOIN ON (...)` holds equality keys between the two sides
/// (or `TRUE` for a global group); anything else is rejected.
fn validate_window_on_keys(on: Option<&Expr>, lwidth: usize) -> Result<()> {
    let Some(on_expr) = on else {
        return Ok(());
    };
    let bad = || {
        Error::Unsupported(
            "WINDOW JOIN ON (...) supports only equality keys between the left and right \
             sides (e.g. ON (t.sym = q.sym)); use TIME (...)/RANGE BETWEEN for the time \
             condition and express other filters as aggregate arguments"
                .to_string(),
        )
    };
    let mut conjuncts: Vec<&Expr> = Vec::new();
    top_conjuncts(on_expr, &mut conjuncts);
    for conj in conjuncts {
        if matches!(conj, Expr::Literal(Value::Bool(true))) {
            continue;
        }
        match conj {
            Expr::Binary {
                op: BinaryOp::Eq,
                left,
                right,
                ..
            } => {
                let a = expr_col_set(left);
                let b = expr_col_set(right);
                if a.is_empty() || b.is_empty() {
                    return Err(bad());
                }
                let a_left = a.iter().all(|&c| c < lwidth);
                let a_right = a.iter().all(|&c| c >= lwidth);
                let b_left = b.iter().all(|&c| c < lwidth);
                let b_right = b.iter().all(|&c| c >= lwidth);
                if (a_left && b_right) || (a_right && b_left) {
                    continue;
                }
                return Err(bad());
            }
            _ => return Err(bad()),
        }
    }
    Ok(())
}

/// Resolve one side's WINDOW JOIN time expression: the explicit
/// `TIME (...)` text planned against that side alone, or the side's
/// first TIMESTAMP (designated) column.
fn plan_window_time(
    engine: &crate::Engine,
    ctx: &PlanCtx,
    text: Option<&str>,
    cols: &[CombinedColumn],
    side: &str,
) -> Result<Expr> {
    if let Some(text) = text {
        let ast = parse_alter_using_text(text)?;
        let mut dummy_aggs: Vec<AggregateDef> = Vec::new();
        let mut dummy_windows: Vec<WindowDef> = Vec::new();
        let mut planner = ExprPlanner {
            depth: 0,
            columns: cols,
            engine,
            ctx,
            aliases: &HashMap::new(),
            alias_mode: false,
            aggregates: &mut dummy_aggs,
            windows: &mut dummy_windows,
            allow_window: false,
            in_agg_arg: false,
            named_windows: &[],
        };
        let planned = planner.plan(&ast, false)?;
        match planned.ty() {
            SqlType::Timestamp
            | SqlType::TimestampTz
            | SqlType::Date
            | SqlType::Long
            | SqlType::Null => {}
            other => {
                return type_error(format!(
                    "WINDOW JOIN TIME {side} expression must be a timestamp, got {other}"
                ))
            }
        }
        Ok(planned)
    } else {
        cols.iter()
            .position(|c| {
                matches!(
                    c.ty,
                    SqlType::Timestamp | SqlType::TimestampTz | SqlType::Date
                )
            })
            .map(|idx| Expr::Column {
                idx,
                name: cols[idx].name.clone(),
                ty: cols[idx].ty,
            })
            .ok_or_else(|| {
                Error::Unsupported(format!(
                    "WINDOW JOIN requires a designated timestamp column on the {side} side, \
                     or an explicit TIME (<left>, <right>) clause"
                ))
            })
    }
}

/// Add `offset` to every column index in `expr` (subquery interiors keep
/// their own schema and are cloned unchanged).
fn shift_expr_columns(expr: &Expr, offset: usize) -> Expr {
    let shift = |e: &Expr| shift_expr_columns(e, offset);
    match expr {
        Expr::Column { idx, name, ty } => Expr::Column {
            idx: idx + offset,
            name: name.clone(),
            ty: *ty,
        },
        Expr::Unary {
            op,
            expr: inner,
            ty,
        } => Expr::Unary {
            op: *op,
            expr: Box::new(shift(inner)),
            ty: *ty,
        },
        Expr::Binary {
            op,
            left,
            right,
            ty,
        } => Expr::Binary {
            op: *op,
            left: Box::new(shift(left)),
            right: Box::new(shift(right)),
            ty: *ty,
        },
        Expr::IsNull {
            expr: inner,
            negated,
        } => Expr::IsNull {
            expr: Box::new(shift(inner)),
            negated: *negated,
        },
        Expr::InList {
            expr: inner,
            list,
            negated,
        } => Expr::InList {
            expr: Box::new(shift(inner)),
            list: list.iter().map(&shift).collect(),
            negated: *negated,
        },
        Expr::Between {
            expr: inner,
            low,
            high,
            negated,
        } => Expr::Between {
            expr: Box::new(shift(inner)),
            low: Box::new(shift(low)),
            high: Box::new(shift(high)),
            negated: *negated,
        },
        Expr::Like {
            expr: inner,
            pattern,
            negated,
            case_insensitive,
        } => Expr::Like {
            expr: Box::new(shift(inner)),
            pattern: Box::new(shift(pattern)),
            negated: *negated,
            case_insensitive: *case_insensitive,
        },
        Expr::Case {
            operand,
            whens,
            else_result,
            ty,
        } => Expr::Case {
            operand: operand.as_ref().map(|o| Box::new(shift(o))),
            whens: whens.iter().map(|(c, r)| (shift(c), shift(r))).collect(),
            else_result: else_result.as_ref().map(|e| Box::new(shift(e))),
            ty: *ty,
        },
        Expr::Cast {
            expr: inner,
            target,
        } => Expr::Cast {
            expr: Box::new(shift(inner)),
            target: *target,
        },
        Expr::Function { name, args, ty } => Expr::Function {
            name: name.clone(),
            args: args.iter().map(&shift).collect(),
            ty: *ty,
        },
        Expr::Extract { field, expr: inner } => Expr::Extract {
            field: field.clone(),
            expr: Box::new(shift(inner)),
        },
        Expr::IsDistinctFrom {
            left,
            right,
            negated,
        } => Expr::IsDistinctFrom {
            left: Box::new(shift(left)),
            right: Box::new(shift(right)),
            negated: *negated,
        },
        Expr::InSubquery {
            expr: inner,
            plan,
            negated,
        } => Expr::InSubquery {
            expr: Box::new(shift(inner)),
            plan: plan.clone(),
            negated: *negated,
        },
        Expr::AnyAllSubquery {
            expr: inner,
            op,
            all,
            plan,
            elem_ty,
        } => Expr::AnyAllSubquery {
            expr: Box::new(shift(inner)),
            op: *op,
            all: *all,
            plan: plan.clone(),
            elem_ty: *elem_ty,
        },
        Expr::StrictNull { args, body, ty } => Expr::StrictNull {
            args: args.iter().map(&shift).collect(),
            body: Box::new(shift(body)),
            ty: *ty,
        },
        other => other.clone(),
    }
}

/// Whether a source tree contains a WINDOW JOIN node anywhere.
fn source_contains_window(source: &SourcePlan) -> bool {
    match source {
        SourcePlan::Join {
            left,
            right,
            join_type,
            ..
        } => {
            *join_type == JoinType::Window
                || source_contains_window(left)
                || source_contains_window(right)
        }
        // A WINDOW JOIN inside a derived table / CTE body belongs to
        // that inner SELECT (checked when it is planned); it does not
        // make this SELECT a window join.
        SourcePlan::Derived { .. } | SourcePlan::CteRef { .. } | SourcePlan::Table { .. } => false,
    }
}

/// The window plan (and ON expression) when `source`'s root is a
/// WINDOW JOIN node.
fn window_root_plan(source: &SourcePlan) -> Option<(WindowJoinPlan, Option<Expr>)> {
    match source {
        SourcePlan::Join {
            join_type,
            on,
            window,
            ..
        } if *join_type == JoinType::Window => window.clone().map(|w| (w, on.clone())),
        _ => None,
    }
}

/// Reject bare right-side columns outside aggregates in a WINDOW JOIN
/// projection / HAVING / ORDER BY expression.
fn check_no_bare_right_columns(expr: &Expr, lwidth: usize) -> Result<()> {
    let mut stack: Vec<&Expr> = vec![expr];
    while let Some(e) = stack.pop() {
        match e {
            Expr::Column { idx, name, .. } => {
                if *idx >= lwidth {
                    return type_error(format!(
                        "WINDOW JOIN select list: right-side column {name:?} may only appear \
                         inside an aggregate (there is no single right-side value per left row)"
                    ));
                }
            }
            Expr::Literal(_) | Expr::Default | Expr::Aggregate { .. } | Expr::Window { .. } => {}
            Expr::Unary { expr, .. } => stack.push(expr),
            Expr::Binary { left, right, .. } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::IsNull { expr, .. } => stack.push(expr),
            Expr::InList { expr, list, .. } => {
                stack.push(expr);
                for x in list {
                    stack.push(x);
                }
            }
            Expr::Between {
                expr, low, high, ..
            } => {
                stack.push(expr);
                stack.push(low);
                stack.push(high);
            }
            Expr::Like { expr, pattern, .. } => {
                stack.push(expr);
                stack.push(pattern);
            }
            Expr::Case {
                operand,
                whens,
                else_result,
                ..
            } => {
                if let Some(op) = operand {
                    stack.push(op);
                }
                for (cond, res) in whens {
                    stack.push(cond);
                    stack.push(res);
                }
                if let Some(x) = else_result {
                    stack.push(x);
                }
            }
            Expr::Cast { expr, .. } => stack.push(expr),
            Expr::Function { args, .. } => {
                for a in args {
                    stack.push(a);
                }
            }
            Expr::Extract { expr, .. } => stack.push(expr),
            Expr::IsDistinctFrom { left, right, .. } => {
                stack.push(left);
                stack.push(right);
            }
            Expr::ScalarSubquery { .. } | Expr::Exists { .. } => {}
            Expr::InSubquery { expr, .. } => stack.push(expr),
            Expr::AnyAllSubquery { expr, .. } => stack.push(expr),
            Expr::StrictNull { args, body, .. } => {
                for a in args {
                    stack.push(a);
                }
                stack.push(body);
            }
        }
    }
    Ok(())
}

/// Plan a relation plus its join chain into a source tree.
fn plan_table_with_joins(
    engine: &crate::Engine,
    twj: &sast::TableWithJoins,
    ctx: &PlanCtx,
) -> Result<(SourcePlan, Vec<CombinedColumn>)> {
    if twj.joins.len() > MAX_JOIN_CHAIN {
        return Err(Error::StackDepthExceeded(format!(
            "JOIN chain exceeds the maximum of {MAX_JOIN_CHAIN} joins"
        )));
    }
    let (mut source, mut cols) = plan_table_factor(engine, &twj.relation, ctx)?;
    for join in &twj.joins {
        if join.global {
            return unsupported("GLOBAL joins");
        }
        let mut tolerance_ns: Option<i64> = None;
        let mut strict = false;
        let mut allow_following_asof = false;
        let mut bare_cols: Vec<String> = Vec::new();
        let mut window_spec: Option<super::ts_syntax::WindowJoinSpec> = None;
        let (join_type, constraint, match_ast) = match &join.join_operator {
            sast::JoinOperator::Join(c) | sast::JoinOperator::Inner(c) => {
                (JoinType::Inner, c, None)
            }
            sast::JoinOperator::Left(c) | sast::JoinOperator::LeftOuter(c) => {
                (JoinType::Left, c, None)
            }
            sast::JoinOperator::Right(c) | sast::JoinOperator::RightOuter(c) => {
                (JoinType::Right, c, None)
            }
            sast::JoinOperator::FullOuter(c) => (JoinType::Full, c, None),
            sast::JoinOperator::CrossJoin(c) => (JoinType::Cross, c, None),
            sast::JoinOperator::AsOf {
                match_condition,
                constraint,
            } => (JoinType::Asof, constraint, Some(match_condition)),
            other => return unsupported(format!("join operator {other:?}")),
        };
        let mut join_type = join_type;
        if join_type == JoinType::Asof {
            // ASOF/LT and WINDOW JOIN specs share one ordinal space
            // (both reach the planner as `JoinOperator::AsOf`).
            match super::ts_syntax::lock_cursor(&ctx.ts).pop_asof_or_window() {
                Some(super::ts_syntax::AsOfOrWindowSpec::Asof(spec)) => {
                    tolerance_ns = spec.tolerance_ns;
                    strict = spec.strict;
                    bare_cols = spec.bare_cols;
                    if spec.splice {
                        join_type = JoinType::Splice;
                    }
                }
                Some(super::ts_syntax::AsOfOrWindowSpec::Window(spec)) => {
                    join_type = JoinType::Window;
                    window_spec = Some(spec);
                }
                // No ts_syntax spec: this ASOF join was synthesized
                // by decorrelation (hand-written ASOF/LT/WINDOW
                // joins always register one), so it may use the
                // executor's following lookup.
                None => {
                    allow_following_asof = true;
                }
            }
        }
        if join_type == JoinType::Window
            && matches!(
                constraint,
                sast::JoinConstraint::Using(_)
                    | sast::JoinConstraint::UsingAlias(..)
                    | sast::JoinConstraint::Natural
            )
        {
            return unsupported(
                "WINDOW JOIN takes no USING/NATURAL constraint (use ON (<left> = <right>, ...))",
            );
        }
        let (right_source, right_cols) = plan_table_factor(engine, &join.relation, ctx)?;
        let mut on: Option<Expr> = None;
        let mut using: Vec<String> = Vec::new();
        let on_ast_to_plan: Option<&AstExpr> = match_ast.or(match constraint {
            sast::JoinConstraint::On(e) => Some(e),
            _ => None,
        });
        match on_ast_to_plan {
            Some(expr_ast) => {
                if join_type == JoinType::Cross {
                    return unsupported("CROSS JOIN ... ON");
                }
                // Bare-column key form `ON (sym)`: the reference
                // dialect reads a lone bare column that exists on
                // both sides as the equality of the two same-named
                // columns. Only for ASOF/SPLICE joins; anything else
                // keeps the normal resolution (ambiguous gives the
                // usual error).
                let bare_key: Option<Expr> =
                    if matches!(join_type, JoinType::Asof | JoinType::Splice) {
                        if let AstExpr::Identifier(id) = expr_ast {
                            let col_name = norm_ident(id);
                            let lpos = cols
                                .iter()
                                .position(|c| combined_name_matches(c, &col_name));
                            let rpos = right_cols
                                .iter()
                                .position(|c| combined_name_matches(c, &col_name));
                            match (lpos, rpos) {
                                (Some(li), Some(ri)) => {
                                    if !comparable(cols[li].ty, right_cols[ri].ty) {
                                        return type_error(format!(
                                            "ASOF/SPLICE JOIN bare key column {col_name:?} \
                                             has incompatible types ({} vs {})",
                                            cols[li].ty, right_cols[ri].ty
                                        ));
                                    }
                                    Some(Expr::Binary {
                                        op: BinaryOp::Eq,
                                        left: Box::new(Expr::Column {
                                            idx: li,
                                            name: cols[li].name.clone(),
                                            ty: cols[li].ty,
                                        }),
                                        right: Box::new(Expr::Column {
                                            idx: cols.len() + ri,
                                            name: right_cols[ri].name.clone(),
                                            ty: right_cols[ri].ty,
                                        }),
                                        ty: SqlType::Bool,
                                    })
                                }
                                _ => None,
                            }
                        } else {
                            None
                        }
                    } else {
                        None
                    };
                let mut temp: Vec<CombinedColumn> = cols.clone();
                temp.extend(right_cols.iter().cloned());
                let mut dummy_aggs: Vec<AggregateDef> = Vec::new();
                let mut dummy_windows: Vec<WindowDef> = Vec::new();
                let mut planner = ExprPlanner {
                    depth: 0,
                    columns: &temp,
                    engine,
                    ctx,
                    aliases: &HashMap::new(),
                    alias_mode: false,
                    aggregates: &mut dummy_aggs,
                    windows: &mut dummy_windows,
                    allow_window: false,
                    in_agg_arg: false,
                    named_windows: &[],
                };
                let planned = match bare_key {
                    Some(p) => p,
                    None => planner.plan(expr_ast, false)?,
                };
                match planned.ty() {
                    SqlType::Bool | SqlType::Null => {}
                    other => {
                        return type_error(format!("JOIN ON clause must be boolean, got {other}"))
                    }
                }
                on = Some(planned);
            }
            None => match constraint {
                sast::JoinConstraint::Using(names) => {
                    if join_type == JoinType::Cross {
                        return unsupported("CROSS JOIN ... USING");
                    }
                    for name in names {
                        let col_name = object_name_last(name)?;
                        if !cols.iter().any(|c| combined_name_matches(c, &col_name)) {
                            return type_error(format!(
                                "JOIN USING column {col_name:?} is not in the left source"
                            ));
                        }
                        if !right_cols
                            .iter()
                            .any(|c| combined_name_matches(c, &col_name))
                        {
                            return type_error(format!(
                                "JOIN USING column {col_name:?} is not in the right source"
                            ));
                        }
                        using.push(col_name);
                    }
                }
                sast::JoinConstraint::UsingAlias(..) => {
                    return unsupported("JOIN ... USING ... AS");
                }
                sast::JoinConstraint::Natural => {
                    if join_type == JoinType::Cross {
                        return unsupported("CROSS JOIN ... NATURAL");
                    }
                    // NATURAL: USING over every column name present
                    // in both sides (left order). No common columns
                    // degrades to a cross join, as in PostgreSQL.
                    for lcol in &cols {
                        if using.iter().any(|u| combined_name_matches(lcol, u)) {
                            continue;
                        }
                        if let Some(rcol) = right_cols.iter().find(|r| r.name == lcol.name) {
                            if !comparable(lcol.ty, rcol.ty) {
                                return type_error(format!(
                                    "NATURAL join column {:?} has incompatible types ({} vs {})",
                                    lcol.name, lcol.ty, rcol.ty
                                ));
                            }
                            using.push(lcol.name.clone());
                        }
                    }
                }
                sast::JoinConstraint::None | sast::JoinConstraint::On(_) => {}
            },
        }
        if !bare_cols.is_empty() {
            // Bare-column `ON (col[, col ...])` (#259): expand each
            // name to the same-named left/right equality, exactly as
            // if the user had written the qualified conjunction.
            if !matches!(join_type, JoinType::Asof | JoinType::Splice) {
                return unsupported(
                    "bare-column ON (col[, ...]) is only supported for ASOF JOIN / LT JOIN / SPLICE JOIN",
                );
            }
            on = Some(build_bare_asof_on(&cols, &right_cols, &bare_cols)?);
        }
        if join_type == JoinType::Asof && !using.is_empty() {
            return unsupported("ASOF JOIN ... USING");
        }
        if join_type == JoinType::Splice && !using.is_empty() {
            return unsupported("SPLICE JOIN ... USING (use ON (<left key> = <right key>, ...))");
        }
        let mut window_plan: Option<WindowJoinPlan> = None;
        if join_type == JoinType::Window {
            if !using.is_empty() {
                return unsupported(
                    "WINDOW JOIN ... USING is not supported (use ON (<left> = <right>, ...))",
                );
            }
            validate_window_on_keys(on.as_ref(), cols.len())?;
            let spec = window_spec.take().ok_or_else(|| {
                Error::Unsupported("WINDOW JOIN missing its pre-parsed spec (internal)".into())
            })?;
            let left_time =
                plan_window_time(engine, ctx, spec.left_time_text.as_deref(), &cols, "left")?;
            let right_time_local = plan_window_time(
                engine,
                ctx,
                spec.right_time_text.as_deref(),
                &right_cols,
                "right",
            )?;
            window_plan = Some(WindowJoinPlan {
                lo_offset_ns: spec.lo_offset_ns,
                hi_offset_ns: spec.hi_offset_ns,
                prevailing: spec.prevailing,
                left_time,
                right_time: shift_expr_columns(&right_time_local, cols.len()),
                left_width: cols.len(),
            });
        }
        let output = join_output_columns(&cols, &right_cols, &using);
        source = SourcePlan::Join {
            left: Box::new(source),
            right: Box::new(right_source),
            join_type,
            on,
            using,
            output: output.clone(),
            tolerance_ns,
            strict,
            allow_following_asof,
            window: window_plan,
        };
        cols = output;
    }
    Ok((source, cols))
}

/// The result of planning a `FROM` clause.
struct FromPlan {
    /// Complex source tree (`None` on the legacy single-table path and
    /// for `FROM`-less selects).
    source: Option<Box<SourcePlan>>,
    /// Output schema of the source.
    columns: Vec<CombinedColumn>,
    /// Legacy single-table name, when on the fast path.
    table: Option<String>,
    /// Legacy single-table schema, when on the fast path.
    schema: Vec<ColumnDef>,
}

/// Plan a `FROM` clause (possibly several comma-separated items).
fn plan_from_clause(
    engine: &crate::Engine,
    from: &[sast::TableWithJoins],
    ctx: &PlanCtx,
) -> Result<FromPlan> {
    if from.is_empty() {
        return Ok(FromPlan {
            source: None,
            columns: Vec::new(),
            table: None,
            schema: Vec::new(),
        });
    }
    // Comma-separated items become left-deep cross joins over the
    // same recursive executor: bound the total join nodes in the
    // clause (see `MAX_JOIN_CHAIN`).
    let relations: usize = from.iter().map(|item| item.joins.len() + 1).sum();
    if relations > MAX_JOIN_CHAIN + 1 {
        return Err(Error::StackDepthExceeded(format!(
            "JOIN chain exceeds the maximum of {MAX_JOIN_CHAIN} joins"
        )));
    }
    // Legacy fast path: one plain base table, no joins, not a CTE.
    // A table-function call (`name(args)`, registered or not) and a
    // registered set-returning UDF name must take the general path
    // below: the fast path only accepts `SourcePlan::Table`.
    if from.len() == 1 && from[0].joins.is_empty() {
        if let sast::TableFactor::Table {
            name, args, sample, ..
        } = &from[0].relation
        {
            let table = object_name_last(name)?;
            let has_table_udf = engine
                .user_functions_named(&table)
                .iter()
                .any(|f| !f.is_scalar());
            if args.is_none()
                && sample.is_none()
                && !has_table_udf
                && ctx.lookup_cte(&table).is_none()
                && engine.view_query(&table).is_none()
            {
                let (source, cols) = plan_table_factor(engine, &from[0].relation, ctx)?;
                match source {
                    SourcePlan::Table { name: tname, .. } => {
                        let schema = engine.lookup_table(&tname)?.schema().to_vec();
                        return Ok(FromPlan {
                            source: None,
                            columns: cols,
                            table: Some(tname),
                            schema,
                        });
                    }
                    _ => unreachable!("table factor planned as non-table"),
                }
            }
        }
    }
    let (mut source, mut cols) = plan_table_with_joins(engine, &from[0], ctx)?;
    for item in &from[1..] {
        // Comma joins are cross joins (left-deep).
        let (right_source, right_cols) = plan_table_with_joins(engine, item, ctx)?;
        let output: Vec<CombinedColumn> = cols.iter().cloned().chain(right_cols).collect();
        source = SourcePlan::Join {
            left: Box::new(source),
            right: Box::new(right_source),
            join_type: JoinType::Cross,
            on: None,
            using: Vec::new(),
            output: output.clone(),
            tolerance_ns: None,
            strict: false,
            allow_following_asof: false,
            window: None,
        };
        cols = output;
    }
    Ok(FromPlan {
        source: Some(Box::new(source)),
        columns: cols,
        table: None,
        schema: Vec::new(),
    })
}

/// Plan one `SELECT`, entering its pre-parser scope so SAMPLE BY /
/// LATEST ON / ASOF specs are consumed from the right scope
/// regardless of the order nested subqueries are visited in.
fn plan_select(
    engine: &crate::Engine,
    select: &sast::Select,
    order_by_opt: Option<&sast::OrderBy>,
    limit_clause_opt: Option<&sast::LimitClause>,
    ctx: &PlanCtx,
) -> Result<SelectPlan> {
    let scope = {
        let cursor = super::ts_syntax::lock_cursor(&ctx.ts);
        cursor.scope_for_select(select as *const sast::Select as usize)
    };
    let prev = super::ts_syntax::lock_cursor(&ctx.ts).enter_scope(scope);
    let result = plan_select_inner(engine, select, order_by_opt, limit_clause_opt, ctx);
    super::ts_syntax::lock_cursor(&ctx.ts).exit_scope(prev);
    result
}

fn plan_select_inner(
    engine: &crate::Engine,
    select: &sast::Select,
    order_by_opt: Option<&sast::OrderBy>,
    limit_clause_opt: Option<&sast::LimitClause>,
    ctx: &PlanCtx,
) -> Result<SelectPlan> {
    // --- unsupported Select decorations -------------------------------------
    if select.top.is_some() {
        return unsupported("SELECT TOP");
    }
    if select.into.is_some() {
        return unsupported("SELECT ... INTO");
    }
    if !select.lateral_views.is_empty() {
        return unsupported("LATERAL VIEW");
    }
    if select.prewhere.is_some() {
        return unsupported("PREWHERE");
    }
    // QUALIFY is planned below (after the projection aliases exist)
    // and applied as a derived-table rewrite at the end.
    let qualify_ast: Option<&AstExpr> = select.qualify.as_ref();
    {
        let mut seen: Vec<String> = Vec::with_capacity(select.named_window.len());
        for def in &select.named_window {
            let name = norm_ident(&def.0);
            if seen.contains(&name) {
                return type_error(format!(
                    "multiple definitions of window name {name:?} (WINDOW clause)"
                ));
            }
            seen.push(name);
        }
    }
    if select.select_modifiers.is_some() {
        return unsupported("SELECT modifiers");
    }
    if select.exclude.is_some() {
        return unsupported("SELECT ... EXCLUDE");
    }
    if !select.connect_by.is_empty()
        || !select.cluster_by.is_empty()
        || !select.distribute_by.is_empty()
        || !select.sort_by.is_empty()
    {
        return unsupported("CONNECT/CLUSTER/DISTRIBUTE/SORT BY clauses");
    }

    // --- FROM ---------------------------------------------------------------
    let from_plan = plan_from_clause(engine, &select.from, ctx)?;
    let table_name = from_plan.table.clone();
    let schema = from_plan.schema.clone();
    let columns = from_plan.columns.clone();
    let source = from_plan.source.clone();

    // --- WINDOW JOIN shape ----------------------------------------------------
    // The window join must be this SELECT's outermost (root) join;
    // wrapping it in a derived table is the way to join/group further.
    let window_root: Option<(WindowJoinPlan, Option<Expr>)> = match &source {
        Some(src) => {
            if source_contains_window(src) && window_root_plan(src).is_none() {
                return unsupported(
                    "WINDOW JOIN must be the outermost join in its SELECT \
                     (wrap it in a derived table to join or group its result further)",
                );
            }
            window_root_plan(src)
        }
        None => None,
    };

    // --- LATEST ON (extracted by the pre-parser) --------------------------
    let latest_spec = super::ts_syntax::lock_cursor(&ctx.ts).pop_latest();
    let latest_on: Option<LatestPlan> = match latest_spec {
        None => None,
        Some(spec) => {
            let ts_idx = resolve_named_column(&columns, &spec.ts_col)?;
            if !matches!(
                columns[ts_idx].ty,
                SqlType::Timestamp | SqlType::TimestampTz | SqlType::Date
            ) {
                return type_error(format!(
                    "LATEST ON column {:?} is not a timestamp column (type {})",
                    spec.ts_col, columns[ts_idx].ty
                ));
            }
            let mut key_cols: Vec<usize> = Vec::new();
            for name in &spec.partition_cols {
                let idx = resolve_named_column(&columns, name)?;
                if !key_cols.contains(&idx) {
                    key_cols.push(idx);
                }
            }
            Some(LatestPlan { ts_idx, key_cols })
        }
    };

    // DISTINCT ON expressions are planned after the aliases exist
    // and rewritten into a row_number() window + outer filter by
    // `finalize_select_plan`.
    let distinct_on_asts: Vec<&AstExpr> = match &select.distinct {
        Some(sast::Distinct::On(exprs)) => exprs.iter().collect(),
        _ => Vec::new(),
    };
    let distinct = matches!(select.distinct, Some(sast::Distinct::Distinct));

    let mut aggregates: Vec<AggregateDef> = Vec::new();
    let mut windows: Vec<WindowDef> = Vec::new();
    let empty_aliases: HashMap<String, Expr> = HashMap::new();

    // --- WHERE --------------------------------------------------------------
    let where_expr = match &select.selection {
        Some(ast) => {
            let mut planner = ExprPlanner {
                depth: 0,
                columns: &columns,
                engine,
                ctx,
                aliases: &empty_aliases,
                alias_mode: false,
                aggregates: &mut aggregates,
                windows: &mut windows,
                allow_window: false,
                in_agg_arg: false,
                named_windows: &[],
            };
            let planned = planner.plan(ast, false)?;
            match planned.ty() {
                SqlType::Bool | SqlType::Null => Some(planned),
                other => return type_error(format!("WHERE clause must be boolean, got {other}")),
            }
        }
        None => None,
    };

    // WINDOW JOIN WHERE conjuncts must be single-sided (design §4):
    // left-only filters the left side, right-only filters the right
    // side before grouping, constants ride with the left side.
    if let Some((wplan, _)) = &window_root {
        if let Some(w) = &where_expr {
            let mut conjuncts: Vec<&Expr> = Vec::new();
            top_conjuncts(w, &mut conjuncts);
            for conj in conjuncts {
                let cols = expr_col_set(conj);
                let any_left = cols.iter().any(|&c| c < wplan.left_width);
                let any_right = cols.iter().any(|&c| c >= wplan.left_width);
                if any_left && any_right {
                    return unsupported(
                        "WINDOW JOIN WHERE conjuncts must reference only one side \
                         (split mixed conditions, or express them as aggregate arguments \
                         such as SUM(CASE WHEN q.qty > 0 THEN q.px END))",
                    );
                }
            }
        }
    }

    // --- projection -----------------------------------------------------------
    let mut projection: Vec<ProjectionItem> = Vec::new();
    for item in &select.projection {
        match item {
            sast::SelectItem::UnnamedExpr(ast) => {
                let mut planner = ExprPlanner {
                    depth: 0,
                    columns: &columns,
                    engine,
                    ctx,
                    aliases: &empty_aliases,
                    alias_mode: false,
                    aggregates: &mut aggregates,
                    windows: &mut windows,
                    allow_window: true,
                    in_agg_arg: false,
                    named_windows: &select.named_window,
                };
                let planned = planner.plan(ast, true)?;
                let name = default_output_name(ast, &planned);
                projection.push(ProjectionItem {
                    expr: planned,
                    name,
                });
            }
            sast::SelectItem::ExprWithAlias { expr, alias } => {
                let mut planner = ExprPlanner {
                    depth: 0,
                    columns: &columns,
                    engine,
                    ctx,
                    aliases: &empty_aliases,
                    alias_mode: false,
                    aggregates: &mut aggregates,
                    windows: &mut windows,
                    allow_window: true,
                    in_agg_arg: false,
                    named_windows: &select.named_window,
                };
                let planned = planner.plan(expr, true)?;
                projection.push(ProjectionItem {
                    expr: planned,
                    name: norm_ident(alias),
                });
            }
            sast::SelectItem::ExprWithAliases { .. } => {
                return unsupported("multi-alias projection items")
            }
            sast::SelectItem::Wildcard(opts) => {
                check_wildcard_options(opts)?;
                expand_wildcard(&columns, None, &mut projection)?;
            }
            sast::SelectItem::QualifiedWildcard(kind, opts) => {
                check_wildcard_options(opts)?;
                match kind {
                    sast::SelectItemQualifiedWildcardKind::ObjectName(qualifier) => {
                        let wanted = object_name_last(qualifier)?;
                        expand_wildcard(&columns, Some(&wanted), &mut projection)?;
                    }
                    sast::SelectItemQualifiedWildcardKind::Expr(_) => {
                        return unsupported("expression wildcards")
                    }
                }
            }
        }
    }
    if projection.is_empty() {
        return type_error("SELECT list is empty");
    }

    let aliases = alias_map(&projection);

    // --- DISTINCT ON ---------------------------------------------------------
    let mut distinct_on: Vec<Expr> = Vec::with_capacity(distinct_on_asts.len());
    for ast in &distinct_on_asts {
        distinct_on.push(plan_group_or_order_expr(
            engine,
            ctx,
            ast,
            &columns,
            &projection,
            &aliases,
            &mut aggregates,
            &mut windows,
            false,
            false,
            &[],
        )?);
    }

    // --- GROUP BY -------------------------------------------------------------
    // ROLLUP/CUBE/GROUPING SETS flatten to the full key list here
    // (validation runs against it); `grouping_sets` records the
    // per-leg subsets for the expansion rewrite in
    // `finalize_select_plan`.
    let (group_by, grouping_sets): (Vec<Expr>, Vec<Vec<Expr>>) = match &select.group_by {
        sast::GroupByExpr::Expressions(exprs, modifiers) => {
            if !modifiers.is_empty() {
                return unsupported("GROUP BY modifiers (WITH ROLLUP / WITH CUBE)");
            }
            let (flat_asts, expansion_asts) = flatten_group_by(exprs)?;
            let mut planned_flat: Vec<Expr> = Vec::with_capacity(flat_asts.len());
            for ast in &flat_asts {
                planned_flat.push(plan_group_or_order_expr(
                    engine,
                    ctx,
                    ast,
                    &columns,
                    &projection,
                    &aliases,
                    &mut aggregates,
                    &mut windows,
                    false,
                    false,
                    &select.named_window,
                )?);
            }
            let sets = match expansion_asts {
                None => Vec::new(),
                Some(legs) => {
                    let mut out: Vec<Vec<Expr>> = Vec::with_capacity(legs.len());
                    for leg in &legs {
                        let mut planned_leg: Vec<Expr> = Vec::with_capacity(leg.len());
                        for ast in leg {
                            let pos = flat_asts
                                .iter()
                                .position(|f| f == ast)
                                .expect("expansion key is in the flattened list");
                            planned_leg.push(planned_flat[pos].clone());
                        }
                        out.push(planned_leg);
                    }
                    out
                }
            };
            (planned_flat, sets)
        }
        sast::GroupByExpr::All(_) => return unsupported("GROUP BY ALL"),
    };

    // --- HAVING ---------------------------------------------------------------
    let having = match &select.having {
        Some(ast) => {
            let mut planner = ExprPlanner {
                depth: 0,
                columns: &columns,
                engine,
                ctx,
                aliases: &aliases,
                alias_mode: true,
                aggregates: &mut aggregates,
                windows: &mut windows,
                allow_window: false,
                in_agg_arg: false,
                named_windows: &[],
            };
            let planned = planner.plan(ast, true)?;
            match planned.ty() {
                SqlType::Bool | SqlType::Null => Some(planned),
                other => return type_error(format!("HAVING clause must be boolean, got {other}")),
            }
        }
        None => None,
    };

    // --- QUALIFY ---------------------------------------------------------------
    // Evaluated after WHERE/GROUP BY/HAVING (window functions and
    // output aliases are visible), before DISTINCT/ORDER BY/LIMIT.
    // Applied as a hidden projection + outer filter at the end.
    let qualify_expr: Option<Expr> = match qualify_ast {
        Some(ast) => {
            let mut planner = ExprPlanner {
                depth: 0,
                columns: &columns,
                engine,
                ctx,
                aliases: &aliases,
                alias_mode: true,
                aggregates: &mut aggregates,
                windows: &mut windows,
                allow_window: true,
                in_agg_arg: false,
                named_windows: &select.named_window,
            };
            let planned = planner.plan(ast, true)?;
            match planned.ty() {
                SqlType::Bool | SqlType::Null => Some(planned),
                other => return type_error(format!("QUALIFY clause must be boolean, got {other}")),
            }
        }
        None => None,
    };

    // --- SAMPLE BY (extracted by the pre-parser) --------------------------
    let sample_spec = super::ts_syntax::lock_cursor(&ctx.ts).pop_sample();
    let sample_by: Option<SamplePlan> = match sample_spec {
        None => None,
        Some(spec) => {
            let ts_idx = columns
                .iter()
                .position(|c| matches!(c.ty, SqlType::Timestamp | SqlType::TimestampTz))
                .ok_or_else(|| {
                    Error::Unsupported(
                        "SAMPLE BY requires a designated timestamp column (no TIMESTAMP column in the FROM source)"
                            .to_string(),
                    )
                })?;
            if !group_by.is_empty() {
                return unsupported("SAMPLE BY with an explicit GROUP BY clause");
            }
            let mut key_cols: Vec<usize> = Vec::new();
            for item in &projection {
                let expr = &item.expr;
                if matches!(expr, Expr::Column { idx, .. } if *idx == ts_idx) {
                    continue;
                }
                if expr.contains_aggregate() {
                    let mut cols = BTreeSet::new();
                    expr.collect_columns(&mut cols);
                    if cols.contains(&ts_idx) {
                        return unsupported(
                            "SAMPLE BY: the timestamp column may only appear bare in the select list (or inside aggregates)",
                        );
                    }
                    continue;
                }
                match expr {
                    Expr::Column { idx, .. } => {
                        if !key_cols.contains(idx) {
                            key_cols.push(*idx);
                        }
                    }
                    _ => {
                        return unsupported(
                            "SAMPLE BY: non-aggregate select items must be plain columns (they become group keys)",
                        );
                    }
                }
            }
            Some(SamplePlan {
                interval_ns: spec.interval_ns,
                calendar: spec.calendar,
                fill: spec.fill,
                align_first: spec.align_first,
                zone: spec.zone,
                offset_ns: spec.offset_ns,
                from_wall_ns: spec.from_wall_ns,
                to_wall_ns: spec.to_wall_ns,
                ts_idx,
                key_cols,
            })
        }
    };

    // --- ORDER BY ---------------------------------------------------------------
    let order_by = match order_by_opt {
        Some(order_by) => plan_order_by_with(
            engine,
            ctx,
            &columns,
            &projection,
            &aliases,
            &mut aggregates,
            &mut windows,
            true,
            order_by,
            &select.named_window,
        )?,
        None => Vec::new(),
    };

    // --- LIMIT / OFFSET -----------------------------------------------------------
    let (limit, offset) = match limit_clause_opt {
        Some(clause) => parse_limit_clause(clause)?,
        None => (None, 0),
    };

    let is_aggregate = !group_by.is_empty()
        || having.is_some()
        || !aggregates.is_empty()
        || projection.iter().any(|p| p.expr.contains_aggregate())
        || order_by.iter().any(|o| o.expr.contains_aggregate());

    // --- time-series clause combinations -----------------------------------
    let has_windows = !windows.is_empty()
        || projection.iter().any(|p| p.expr.contains_window())
        || order_by.iter().any(|o| o.expr.contains_window());
    if has_windows && sample_by.is_some() {
        return unsupported("window functions combined with SAMPLE BY");
    }
    if has_windows && latest_on.is_some() {
        return unsupported("window functions combined with LATEST ON");
    }
    if has_windows && is_aggregate {
        return unsupported(
            "window functions over GROUP BY / aggregates are not supported (compute windows in an outer SELECT over a derived table)",
        );
    }
    if latest_on.is_some() && (is_aggregate || !group_by.is_empty() || having.is_some()) {
        return unsupported("LATEST ON cannot be combined with GROUP BY/HAVING/aggregates");
    }
    if sample_by.is_some() && latest_on.is_some() {
        return unsupported("SAMPLE BY combined with LATEST ON");
    }
    if !distinct_on.is_empty() {
        if is_aggregate || sample_by.is_some() || latest_on.is_some() || window_root.is_some() {
            return unsupported(
                "DISTINCT ON cannot be combined with GROUP BY/HAVING/aggregates, SAMPLE BY, LATEST ON or WINDOW JOIN \
                 (wrap the query in a derived table instead)",
            );
        }
        if has_windows {
            return unsupported("DISTINCT ON cannot be combined with window functions");
        }
        // PostgreSQL: the DISTINCT ON expressions must match the
        // leftmost ORDER BY expressions.
        let matches = order_by.len() >= distinct_on.len()
            && distinct_on
                .iter()
                .zip(order_by.iter())
                .all(|(d, o)| *d == o.expr);
        if !order_by.is_empty() && !matches {
            return type_error(
                "SELECT DISTINCT ON expressions must match the initial ORDER BY expressions",
            );
        }
    }
    if qualify_expr.is_some() {
        if sample_by.is_some() {
            return unsupported("QUALIFY cannot be combined with SAMPLE BY");
        }
        if latest_on.is_some() {
            return unsupported("QUALIFY cannot be combined with LATEST ON");
        }
        if window_root.is_some() {
            return unsupported("QUALIFY cannot be combined with WINDOW JOIN");
        }
        if !distinct_on.is_empty() {
            return unsupported("QUALIFY cannot be combined with DISTINCT ON");
        }
    }
    if !grouping_sets.is_empty() {
        if sample_by.is_some() || latest_on.is_some() {
            return unsupported(
                "GROUP BY ROLLUP/CUBE/GROUPING SETS cannot be combined with SAMPLE BY or LATEST ON",
            );
        }
        if !distinct_on.is_empty() {
            return unsupported(
                "DISTINCT ON cannot be combined with GROUP BY ROLLUP/CUBE/GROUPING SETS",
            );
        }
        if distinct {
            return unsupported(
                "SELECT DISTINCT cannot be combined with GROUP BY ROLLUP/CUBE/GROUPING SETS",
            );
        }
    }
    if let Some((wplan, _)) = &window_root {
        if !group_by.is_empty() {
            return unsupported(
                "WINDOW JOIN cannot be combined with GROUP BY in the same SELECT \
                 (wrap the window join in a derived table and group there)",
            );
        }
        if sample_by.is_some() {
            return unsupported("WINDOW JOIN combined with SAMPLE BY");
        }
        if latest_on.is_some() {
            return unsupported("WINDOW JOIN combined with LATEST ON");
        }
        if has_windows {
            return unsupported("WINDOW JOIN combined with window functions");
        }
        // Aggregate arguments reference right-side columns only, and
        // bare right-side columns outside aggregates are meaningless
        // (many right rows per left row).
        for def in &aggregates {
            if let Some(arg) = &def.arg {
                let cols = expr_col_set(arg);
                if cols.iter().any(|&c| c < wplan.left_width) {
                    return unsupported(
                        "WINDOW JOIN aggregate arguments may reference only right-side \
                         columns (left-side values belong outside the aggregate)",
                    );
                }
            }
            // Second operands (financial aggregates, percentile
            // fractions) are per-right-row values too: a left-side
            // reference there has no window-join meaning.
            for extra in &def.extra_args {
                let cols = expr_col_set(extra);
                if cols.iter().any(|&c| c < wplan.left_width) {
                    return unsupported(
                        "WINDOW JOIN aggregate arguments may reference only right-side \
                         columns (left-side values belong outside the aggregate)",
                    );
                }
            }
        }
        for item in &projection {
            check_no_bare_right_columns(&item.expr, wplan.left_width)?;
        }
        if let Some(h) = &having {
            check_no_bare_right_columns(h, wplan.left_width)?;
        }
        for item in &order_by {
            check_no_bare_right_columns(&item.expr, wplan.left_width)?;
        }
    }

    if is_aggregate && sample_by.is_none() && window_root.is_none() {
        for item in &projection {
            validate_grouped(&item.expr, &group_by)?;
        }
        if let Some(h) = &having {
            validate_grouped(h, &group_by)?;
        }
        if let Some(q) = &qualify_expr {
            validate_grouped(q, &group_by)?;
        }
        for item in &order_by {
            validate_grouped(&item.expr, &group_by)?;
        }
    }

    let mut referenced_columns = BTreeSet::new();
    if let Some(e) = &where_expr {
        e.collect_columns(&mut referenced_columns);
    }
    for e in &group_by {
        e.collect_columns(&mut referenced_columns);
    }
    for e in &grouping_sets {
        for g in e {
            g.collect_columns(&mut referenced_columns);
        }
    }
    for e in &distinct_on {
        e.collect_columns(&mut referenced_columns);
    }
    if let Some(e) = &qualify_expr {
        e.collect_columns(&mut referenced_columns);
    }
    if let Some(e) = &having {
        e.collect_columns(&mut referenced_columns);
    }
    for item in &projection {
        item.expr.collect_columns(&mut referenced_columns);
    }
    for item in &order_by {
        item.expr.collect_columns(&mut referenced_columns);
    }
    for def in &aggregates {
        if let Some(arg) = &def.arg {
            arg.collect_columns(&mut referenced_columns);
        }
        for arg in &def.extra_args {
            arg.collect_columns(&mut referenced_columns);
        }
        for o in &def.order_by {
            o.expr.collect_columns(&mut referenced_columns);
        }
    }
    if let Some(sample) = &sample_by {
        referenced_columns.insert(sample.ts_idx);
        referenced_columns.extend(sample.key_cols.iter().copied());
    }
    if let Some(latest) = &latest_on {
        referenced_columns.insert(latest.ts_idx);
        referenced_columns.extend(latest.key_cols.iter().copied());
    }
    if let Some((wplan, won)) = &window_root {
        if let Some(on) = won {
            on.collect_columns(&mut referenced_columns);
        }
        wplan.left_time.collect_columns(&mut referenced_columns);
        wplan.right_time.collect_columns(&mut referenced_columns);
    }
    for def in &windows {
        if let Some(arg) = &def.arg {
            arg.collect_columns(&mut referenced_columns);
        }
        if let Some(arg) = &def.arg2 {
            arg.collect_columns(&mut referenced_columns);
        }
        for e in &def.partition_by {
            e.collect_columns(&mut referenced_columns);
        }
        for item in &def.order_by {
            item.expr.collect_columns(&mut referenced_columns);
        }
        if let Some(d) = &def.default {
            d.collect_columns(&mut referenced_columns);
        }
    }

    // First/last ordering column (issue #313): SAMPLE BY always
    // orders by its bucketing timestamp; a legacy single-table
    // aggregate orders by the designated timestamp (the first
    // TIMESTAMP/TIMESTAMPTZ column) when it carries first/last or
    // arg_max/arg_min (their equal-key tie-break, issue #293).
    // Joins/derived sources keep storage order (`None`).
    let fl_ts_idx = match &sample_by {
        Some(sample) => Some(sample.ts_idx),
        None => {
            // arg_max/arg_min (max_by/min_by) also need the ordering
            // column: equal keys are tie-broken by (ts, storage seq)
            // order (issue #293), which the executor only supplies
            // when fl_ts_idx is set.
            if table_name.is_some()
                && source.is_none()
                && aggregates.iter().any(|d| {
                    matches!(d.func, AggFunc::First | AggFunc::Last)
                        || matches!(d.func, AggFunc::Ext(ExtAggFunc::MaxBy | ExtAggFunc::MinBy))
                })
            {
                columns
                    .iter()
                    .position(|c| matches!(c.ty, SqlType::Timestamp | SqlType::TimestampTz))
            } else {
                None
            }
        }
    };
    if let Some(idx) = fl_ts_idx {
        referenced_columns.insert(idx);
    }

    let mut plan = SelectPlan {
        table: table_name,
        schema,
        source,
        columns: columns.clone(),
        projection,
        where_expr,
        group_by,
        grouping_sets,
        having,
        aggregates,
        distinct,
        distinct_on,
        order_by,
        limit,
        offset,
        referenced_columns,
        is_aggregate,
        sample_by,
        latest_on,
        fl_ts_idx,
        windows,
        locks: Vec::new(),
    };

    // --- QUALIFY rewrite -------------------------------------------------------
    // Inner plan gains the QUALIFY expression (and each ORDER BY
    // expression) as hidden projections and loses DISTINCT/ORDER
    // BY/LIMIT; the outer derived select filters on the hidden
    // QUALIFY column, projects only the original columns, re-applies
    // ordering (by hidden column position) and limit.
    if let Some(qexpr) = qualify_expr {
        let orig_len = plan.projection.len();
        let orig_order = std::mem::take(&mut plan.order_by);
        let orig_distinct = plan.distinct;
        let orig_limit = plan.limit;
        let orig_offset = plan.offset;
        plan.distinct = false;
        plan.limit = None;
        plan.offset = 0;
        plan.projection.push(ProjectionItem {
            expr: qexpr,
            name: "__esuyo_qualify".to_string(),
        });
        let mut outer_order: Vec<OrderItem> = Vec::with_capacity(orig_order.len());
        for (i, item) in orig_order.iter().enumerate() {
            plan.projection.push(ProjectionItem {
                expr: item.expr.clone(),
                name: format!("__esuyo_qualify_ord{i}"),
            });
            outer_order.push(OrderItem {
                expr: Expr::Column {
                    idx: orig_len + 1 + i,
                    name: format!("__esuyo_qualify_ord{i}"),
                    ty: item.expr.ty(),
                },
                desc: item.desc,
                nulls_first: item.nulls_first,
            });
        }
        refresh_referenced(&mut plan);
        let inner_columns: Vec<CombinedColumn> = plan
            .output_names()
            .into_iter()
            .zip(plan.output_types())
            .map(|(name, ty)| CombinedColumn {
                qualifier: String::new(),
                underlying: None,
                physical_name: name.clone(),
                name,
                ty,
            })
            .collect();
        let where_hidden = Expr::Column {
            idx: orig_len,
            name: "__esuyo_qualify".to_string(),
            ty: SqlType::Bool,
        };
        let mut outer_ref = BTreeSet::new();
        for i in 0..orig_len {
            outer_ref.insert(i);
        }
        outer_ref.insert(orig_len);
        for i in 0..orig_order.len() {
            outer_ref.insert(orig_len + 1 + i);
        }
        let projection: Vec<ProjectionItem> = inner_columns[..orig_len]
            .iter()
            .enumerate()
            .map(|(idx, c)| ProjectionItem {
                expr: Expr::Column {
                    idx,
                    name: c.name.clone(),
                    ty: c.ty,
                },
                name: c.name.clone(),
            })
            .collect();
        let outer = SelectPlan {
            table: None,
            schema: Vec::new(),
            source: Some(Box::new(SourcePlan::Derived {
                query: Box::new(QueryPlan::Select(Box::new(plan))),
                qualifier: String::new(),
                column_aliases: Vec::new(),
                view: None,
            })),
            columns: inner_columns,
            projection,
            where_expr: Some(where_hidden),
            group_by: Vec::new(),
            grouping_sets: Vec::new(),
            having: None,
            aggregates: Vec::new(),
            distinct: orig_distinct,
            distinct_on: Vec::new(),
            order_by: outer_order,
            limit: orig_limit,
            offset: orig_offset,
            referenced_columns: outer_ref,
            is_aggregate: false,
            sample_by: None,
            latest_on: None,
            fl_ts_idx: None,
            windows: Vec::new(),
            locks: Vec::new(),
        };
        return Ok(outer);
    }

    Ok(plan)
}

fn resolve_named_column(columns: &[CombinedColumn], name: &str) -> Result<usize> {
    columns
        .iter()
        .position(|c| combined_name_matches(c, name))
        .ok_or_else(|| Error::UnknownColumn(name.to_string()))
}

fn check_wildcard_options(opts: &sast::WildcardAdditionalOptions) -> Result<()> {
    if opts.opt_ilike.is_some()
        || opts.opt_exclude.is_some()
        || opts.opt_except.is_some()
        || opts.opt_replace.is_some()
        || opts.opt_rename.is_some()
        || opts.opt_alias.is_some()
    {
        return unsupported("wildcard options (EXCLUDE/EXCEPT/REPLACE/RENAME/ILIKE)");
    }
    Ok(())
}

fn expand_wildcard(
    columns: &[CombinedColumn],
    qualifier: Option<&str>,
    out: &mut Vec<ProjectionItem>,
) -> Result<()> {
    if columns.is_empty() {
        return unsupported("SELECT * without a FROM table");
    }
    let mut matched_any = false;
    for (idx, col) in columns.iter().enumerate() {
        if let Some(wanted) = qualifier {
            let eff = col.qualifier.eq_ignore_ascii_case(wanted);
            let und = col
                .underlying
                .as_deref()
                .is_some_and(|u| u.eq_ignore_ascii_case(wanted));
            if !eff && !und {
                continue;
            }
        }
        matched_any = true;
        // Duplicate names over a join are output qualified
        // (`qualifier.name`); unique names stay plain.
        let dup = columns.iter().filter(|c| c.name == col.name).count() > 1;
        let name = if dup && !col.qualifier.is_empty() {
            format!("{}.{}", col.qualifier, col.name)
        } else {
            col.name.clone()
        };
        out.push(ProjectionItem {
            expr: Expr::Column {
                idx,
                name: col.name.clone(),
                ty: col.ty,
            },
            name,
        });
    }
    if qualifier.is_some() && !matched_any {
        return unsupported(format!(
            "wildcard qualifier {:?} does not match any FROM source",
            qualifier.unwrap_or_default()
        ));
    }
    Ok(())
}

/// Default output name for an unaliased projection item.
fn default_output_name(ast: &AstExpr, planned: &Expr) -> String {
    // PostgreSQL labels an unaliased cast projection with the canonical
    // type alias (`SELECT 1::integer` -> `int4`, `'x'::text` -> `text`),
    // not the source spelling.
    if let AstExpr::Cast { data_type, .. } = ast {
        let printed = data_type.to_string().to_ascii_lowercase();
        let head_full = printed.split('(').next().unwrap_or("").trim();
        let head = head_full.rsplit('.').next().unwrap_or(head_full).trim();
        let label = match head {
            "boolean" | "bool" => "bool",
            "smallint" | "int2" => "int2",
            "integer" | "int" | "int4" => "int4",
            "bigint" | "int8" => "int8",
            "real" | "float4" => "float4",
            "double precision" | "float8" | "double" | "float" => "float8",
            "text" => "text",
            "character varying" | "varchar" => "varchar",
            "character" | "char" | "bpchar" => "bpchar",
            "timestamp without time zone" | "timestamp" => "timestamp",
            "timestamp with time zone" | "timestamptz" => "timestamptz",
            "time without time zone" | "time" => "time",
            "time with time zone" | "timetz" => "timetz",
            "date" => "date",
            "numeric" | "decimal" => "numeric",
            "interval" => "interval",
            "uuid" => "uuid",
            "json" => "json",
            "jsonb" => "jsonb",
            "name" => "name",
            "oid" => "oid",
            "regclass" => "regclass",
            "regtype" => "regtype",
            "regproc" => "regproc",
            other => other,
        };
        return label.to_string();
    }
    match planned {
        Expr::Column { name, .. } => name.clone(),
        Expr::Aggregate { .. } => {
            // e.g. count(*) / sum(px): keep the function's own name.
            match ast {
                AstExpr::Function(f) => {
                    let raw = f.name.to_string();
                    let last = raw.rsplit('.').next().unwrap_or(&raw);
                    last.to_ascii_lowercase()
                }
                _ => "?column?".to_string(),
            }
        }
        Expr::Function { name, .. } => name.clone(),
        _ => {
            let text = ast.to_string();
            let one_line: String = text
                .chars()
                .map(|c| if c == '\n' { ' ' } else { c })
                .collect();
            one_line.trim().to_string()
        }
    }
}

/// If `ast` (through `Nested` layers) is a positive integer literal, its
/// 1-based ordinal value.
fn ordinal_of(ast: &AstExpr) -> Option<usize> {
    match ast {
        AstExpr::Nested(inner) => ordinal_of(inner),
        AstExpr::Value(v) => match &**v {
            sast::Value::Number(text, _) => text.trim().parse::<usize>().ok().filter(|n| *n >= 1),
            _ => None,
        },
        _ => None,
    }
}

/// A non-negative integer literal (through `Nested` layers), if any.
fn const_u64_literal(ast: &AstExpr) -> Option<u64> {
    match ast {
        AstExpr::Nested(inner) => const_u64_literal(inner),
        AstExpr::Value(v) => match &**v {
            sast::Value::Number(text, _) => text.trim().parse::<u64>().ok(),
            _ => None,
        },
        _ => None,
    }
}

fn parse_frame_bound_ast(bound: &sast::WindowFrameBound) -> Result<FrameBound> {
    Ok(match bound {
        sast::WindowFrameBound::CurrentRow => FrameBound::CurrentRow,
        sast::WindowFrameBound::Preceding(None) => FrameBound::UnboundedPreceding,
        sast::WindowFrameBound::Preceding(Some(e)) => {
            // Clamp to 2^62: any offset beyond every possible row
            // count is equivalent downstream, and the clamp keeps
            // the `pos +/- k as i64` frame arithmetic overflow-free
            // for literal offsets above i64::MAX.
            FrameBound::Preceding(
                const_u64_literal(e)
                    .ok_or_else(|| {
                        Error::Unsupported(
                            "window frame PRECEDING bound must be a non-negative integer constant"
                                .to_string(),
                        )
                    })?
                    .min(1 << 62),
            )
        }
        sast::WindowFrameBound::Following(None) => FrameBound::UnboundedFollowing,
        sast::WindowFrameBound::Following(Some(e)) => FrameBound::Following(
            const_u64_literal(e)
                .ok_or_else(|| {
                    Error::Unsupported(
                        "window frame FOLLOWING bound must be a non-negative integer constant"
                            .to_string(),
                    )
                })?
                .min(1 << 62),
        ),
    })
}

/// A constant numeric literal (through `Nested` layers and a unary
/// sign), if any, as `f64`.
fn const_f64_literal(ast: &AstExpr) -> Option<f64> {
    match ast {
        AstExpr::Nested(inner) => const_f64_literal(inner),
        AstExpr::UnaryOp {
            op: sast::UnaryOperator::Minus,
            expr,
        } => const_f64_literal(expr).map(|v| -v),
        AstExpr::UnaryOp {
            op: sast::UnaryOperator::Plus,
            expr,
        } => const_f64_literal(expr),
        AstExpr::Value(v) => match &**v {
            sast::Value::Number(text, _) => text.trim().parse::<f64>().ok(),
            _ => None,
        },
        _ => None,
    }
}

/// Nanoseconds for an `INTERVAL '<n>' <unit>` frame bound (through
/// `Nested` layers). `Ok(None)` = not an interval literal at all;
/// calendar units (year/month/...) and `TO` ranges are refused rather
/// than approximated, because their length depends on the current
/// row's timestamp.
fn window_range_interval_ns(ast: &AstExpr) -> Result<Option<i64>> {
    match ast {
        AstExpr::Nested(inner) => window_range_interval_ns(inner),
        AstExpr::Interval(iv) => {
            if iv.last_field.is_some() {
                return unsupported(
                    "RANGE frame interval with a TO field (e.g. INTERVAL '1:30' MINUTE TO SECOND)",
                );
            }
            let lead = match &iv.leading_field {
                None => {
                    // A bare string literal inside INTERVAL '' that the
                    // shared parser rejects (month/year units) yields
                    // None here and is refused by the caller.
                    return Ok(super::pg_compat::interval_literal_ns(ast));
                }
                Some(lead) => lead.clone(),
            };
            let unit_ns: i128 = match lead {
                sast::DateTimeField::Week(_) | sast::DateTimeField::Weeks => {
                    7 * 86_400 * 1_000_000_000i128
                }
                sast::DateTimeField::Day | sast::DateTimeField::Days => 86_400 * 1_000_000_000i128,
                sast::DateTimeField::Hour | sast::DateTimeField::Hours => 3_600 * 1_000_000_000i128,
                sast::DateTimeField::Minute | sast::DateTimeField::Minutes => {
                    60 * 1_000_000_000i128
                }
                sast::DateTimeField::Second | sast::DateTimeField::Seconds => 1_000_000_000i128,
                sast::DateTimeField::Millisecond | sast::DateTimeField::Milliseconds => {
                    1_000_000i128
                }
                sast::DateTimeField::Microsecond | sast::DateTimeField::Microseconds => 1_000i128,
                sast::DateTimeField::Nanosecond | sast::DateTimeField::Nanoseconds => 1i128,
                sast::DateTimeField::Year
                | sast::DateTimeField::Years
                | sast::DateTimeField::Month
                | sast::DateTimeField::Months
                | sast::DateTimeField::Quarter
                | sast::DateTimeField::Century
                | sast::DateTimeField::Decade
                | sast::DateTimeField::Millenium
                | sast::DateTimeField::Millennium => {
                    return unsupported(
                        "RANGE frame interval with a calendar unit (year/month); its length varies by row (use days or smaller)",
                    );
                }
                other => {
                    return unsupported(format!(
                        "RANGE frame interval unit {other} (supported: week/day/hour/minute/second/ms/us/ns)"
                    ));
                }
            };
            let text = match iv.value.as_ref() {
                AstExpr::Value(v) => match &**v {
                    sast::Value::SingleQuotedString(s) => s.clone(),
                    sast::Value::Number(s, _) => s.clone(),
                    _ => {
                        return Ok(None);
                    }
                },
                AstExpr::Nested(inner) => match inner.as_ref() {
                    AstExpr::Value(v) => match &**v {
                        sast::Value::SingleQuotedString(s) => s.clone(),
                        sast::Value::Number(s, _) => s.clone(),
                        _ => return Ok(None),
                    },
                    _ => return Ok(None),
                },
                _ => return Ok(None),
            };
            let n: f64 = match text.trim().parse() {
                Ok(n) => n,
                Err(_) => return Ok(None),
            };
            let total = (n * unit_ns as f64).round();
            if !total.is_finite() || total.abs() > i64::MAX as f64 {
                return type_error("RANGE frame interval is too large");
            }
            Ok(Some(total as i64))
        }
        AstExpr::Value(v) => match &**v {
            // An untyped string literal coerces to `interval` in
            // PostgreSQL frame bounds (`RANGE BETWEEN '1 minute'...`
            // is not valid PG, but `'1 minute'::interval` reaches the
            // interval arm below; a plain literal is accepted here
            // only when it parses as a fixed-length interval).
            sast::Value::SingleQuotedString(s) => Ok(super::pg_compat::parse_interval_ns(s)),
            _ => Ok(None),
        },
        _ => Ok(super::pg_compat::interval_literal_ns(ast)),
    }
}

/// The stored offset for one RANGE `<offset> PRECEDING/FOLLOWING`
/// bound expression, encoded per ORDER BY key type (the planner is
/// the only place that knows the key type; see [`FrameBound`]).
fn range_offset_value(ast: &AstExpr, order_ty: SqlType) -> Result<i64> {
    match order_ty {
        SqlType::Timestamp | SqlType::TimestampTz | SqlType::Date => {
            let ns = match window_range_interval_ns(ast)? {
                Some(ns) => ns,
                None => {
                    let shown = ast.to_string().to_ascii_lowercase();
                    if shown.contains("month")
                        || shown.contains("year")
                        || shown.contains("quarter")
                        || shown.contains("century")
                        || shown.contains("decade")
                        || shown.contains("millenn")
                    {
                        return unsupported(
                            "RANGE frame interval with a calendar unit (year/month); its length varies by row (use days or smaller)",
                        );
                    }
                    return type_error(
                        "RANGE over a timestamp ORDER BY requires an interval offset \
                         (e.g. RANGE BETWEEN INTERVAL '1 minute' PRECEDING AND CURRENT ROW)",
                    );
                }
            };
            if ns < 0 {
                return type_error("window frame RANGE offset must not be negative");
            }
            Ok(ns)
        }
        SqlType::Short | SqlType::Int | SqlType::Long => {
            if super::pg_compat::interval_literal_ns(ast).is_some()
                || matches!(ast, AstExpr::Interval(_))
            {
                return type_error(
                    "RANGE over an integer ORDER BY requires an integer offset, not an interval",
                );
            }
            let v = const_u64_literal(ast).ok_or_else(|| {
                Error::TypeError(
                    "RANGE over an integer ORDER BY requires a non-negative integer constant offset"
                        .to_string(),
                )
            })?;
            Ok(v.min(1 << 62) as i64)
        }
        SqlType::Float | SqlType::Real => {
            if super::pg_compat::interval_literal_ns(ast).is_some()
                || matches!(ast, AstExpr::Interval(_))
            {
                return type_error(
                    "RANGE over a float ORDER BY requires a numeric offset, not an interval",
                );
            }
            let v = const_f64_literal(ast).ok_or_else(|| {
                Error::TypeError(
                    "RANGE over a float ORDER BY requires a numeric constant offset".to_string(),
                )
            })?;
            if !v.is_finite() || v < 0.0 {
                return type_error("window frame RANGE offset must be finite and non-negative");
            }
            Ok(v.to_bits() as i64)
        }
        other => unsupported(format!(
            "RANGE frames with offsets over a {other} ORDER BY \
             (only timestamp (interval), integer and float ORDER BY keys are supported)"
        )),
    }
}

fn parse_range_bound_ast(bound: &sast::WindowFrameBound, order_ty: SqlType) -> Result<FrameBound> {
    Ok(match bound {
        sast::WindowFrameBound::CurrentRow => FrameBound::CurrentRow,
        sast::WindowFrameBound::Preceding(None) => FrameBound::UnboundedPreceding,
        sast::WindowFrameBound::Preceding(Some(e)) => {
            FrameBound::RangePreceding(range_offset_value(e, order_ty)?)
        }
        sast::WindowFrameBound::Following(None) => FrameBound::UnboundedFollowing,
        sast::WindowFrameBound::Following(Some(e)) => {
            FrameBound::RangeFollowing(range_offset_value(e, order_ty)?)
        }
    })
}

/// Parse an explicit `OVER` frame. `ROWS` offsets, the
/// UNBOUNDED/CURRENT ROW `RANGE` forms, and `RANGE` offset bounds
/// (PostgreSQL rules: exactly one ORDER BY key; an interval offset
/// for a timestamp key, a matching numeric offset for an
/// integer/float key) are supported.
fn parse_window_frame(
    f: &sast::WindowFrame,
    order_tys: &[SqlType],
    exclude: WindowExclude,
) -> Result<WindowFrame> {
    let (rows, groups) = match f.units {
        sast::WindowFrameUnits::Rows => (true, false),
        sast::WindowFrameUnits::Range => (false, false),
        sast::WindowFrameUnits::Groups => (false, true),
    };
    let has_range_offset = |b: &sast::WindowFrameBound| {
        matches!(
            b,
            sast::WindowFrameBound::Preceding(Some(_)) | sast::WindowFrameBound::Following(Some(_))
        )
    };
    let (start, end) = if !rows
        && !groups
        && (has_range_offset(&f.start_bound) || f.end_bound.as_ref().is_some_and(has_range_offset))
    {
        if order_tys.len() != 1 {
            return type_error(
                "RANGE with offset PRECEDING/FOLLOWING requires one ORDER BY expression",
            );
        }
        let order_ty = order_tys[0];
        let start = parse_range_bound_ast(&f.start_bound, order_ty)?;
        let end = match &f.end_bound {
            None => FrameBound::CurrentRow,
            Some(b) => parse_range_bound_ast(b, order_ty)?,
        };
        (start, end)
    } else {
        let start = parse_frame_bound_ast(&f.start_bound)?;
        let end = match &f.end_bound {
            None => FrameBound::CurrentRow,
            Some(b) => parse_frame_bound_ast(b)?,
        };
        (start, end)
    };
    if matches!(start, FrameBound::UnboundedFollowing) {
        return type_error("window frame cannot start with UNBOUNDED FOLLOWING");
    }
    if matches!(end, FrameBound::UnboundedPreceding) {
        return type_error("window frame cannot end with UNBOUNDED PRECEDING");
    }
    // PostgreSQL rejects impossible bound orderings instead of silently
    // evaluating them as empty frames (SQLSTATE 42P20, windowing_error).
    // A frame that starts after the current row cannot extend backwards to
    // CURRENT ROW or to a PRECEDING bound; likewise a frame starting at
    // CURRENT ROW cannot end at a PRECEDING bound. Reversed *valid* frames
    // (e.g. 2 PRECEDING AND 1 PRECEDING, 1 FOLLOWING AND 2 FOLLOWING) are
    // unaffected: their end is still later than their start.
    let is_preceding =
        |b: FrameBound| matches!(b, FrameBound::Preceding(_) | FrameBound::RangePreceding(_));
    let is_following =
        |b: FrameBound| matches!(b, FrameBound::Following(_) | FrameBound::RangeFollowing(_));
    if is_following(start) && (is_preceding(end) || end == FrameBound::CurrentRow) {
        return type_error(if is_preceding(end) {
            "frame starting from following row cannot end with preceding row"
        } else {
            "frame starting from following row cannot end with current row"
        });
    }
    if start == FrameBound::CurrentRow && is_preceding(end) {
        return type_error("frame ending at preceding row cannot start with current row");
    }
    if !rows && !groups {
        for b in [start, end] {
            if matches!(b, FrameBound::Preceding(_) | FrameBound::Following(_)) {
                return unsupported(
                    "RANGE frames with row-count offsets (use ROWS for row offsets, or an interval/numeric offset for RANGE)",
                );
            }
        }
    }
    Ok(WindowFrame {
        rows,
        groups,
        start,
        end,
        exclude,
    })
}

/// Window size for a moving aggregate given without an explicit second
/// argument: `ROWS BETWEEN (n-1) PRECEDING AND CURRENT ROW`.
fn moving_window_size(name: &str, frame: Option<WindowFrame>) -> Result<u64> {
    match frame {
        Some(fr)
            if fr.rows
                && matches!(fr.end, FrameBound::CurrentRow)
                && matches!(fr.start, FrameBound::Preceding(_)) =>
        {
            let FrameBound::Preceding(k) = fr.start else {
                unreachable!()
            };
            Ok(k.saturating_add(1))
        }
        _ => Err(Error::TypeError(format!(
            "{name} requires a row-count argument, e.g. {name}(x, 3), or a ROWS n PRECEDING frame"
        ))),
    }
}

/// Plan a `GROUP BY` / `ORDER BY` item: ordinals and output aliases clone
/// the referenced projection expression; anything else is planned as a
/// normal expression (aliases still visible when `allow_agg` contexts
/// request them via the planner's alias mode).
fn plan_group_or_order_expr(
    engine: &crate::Engine,
    ctx: &PlanCtx,
    ast: &AstExpr,
    columns: &[CombinedColumn],
    projection: &[ProjectionItem],
    aliases: &HashMap<String, Expr>,
    aggregates: &mut Vec<AggregateDef>,
    windows: &mut Vec<WindowDef>,
    allow_window: bool,
    allow_agg: bool,
    named_windows: &[sast::NamedWindowDefinition],
) -> Result<Expr> {
    if let Some(ordinal) = ordinal_of(ast) {
        return match projection.get(ordinal - 1) {
            Some(item) => Ok(item.expr.clone()),
            None => type_error(format!(
                "ordinal {ordinal} is out of range ({} output columns)",
                projection.len()
            )),
        };
    }
    let mut planner = ExprPlanner {
        depth: 0,
        columns,
        engine,
        ctx,
        aliases,
        alias_mode: true,
        aggregates,
        windows,
        allow_window,
        in_agg_arg: false,
        named_windows,
    };
    planner.plan(ast, allow_agg)
}

fn plan_order_by_with(
    engine: &crate::Engine,
    ctx: &PlanCtx,
    columns: &[CombinedColumn],
    projection: &[ProjectionItem],
    aliases: &HashMap<String, Expr>,
    aggregates: &mut Vec<AggregateDef>,
    windows: &mut Vec<WindowDef>,
    allow_window: bool,
    order_by: &sast::OrderBy,
    named_windows: &[sast::NamedWindowDefinition],
) -> Result<Vec<OrderItem>> {
    if order_by.interpolate.is_some() {
        return unsupported("ORDER BY ... INTERPOLATE");
    }
    let items = match &order_by.kind {
        sast::OrderByKind::Expressions(items) => items,
        sast::OrderByKind::All(_) => return unsupported("ORDER BY ALL"),
    };
    let mut planned = Vec::with_capacity(items.len());
    for item in items {
        if item.with_fill.is_some() {
            return unsupported("ORDER BY ... WITH FILL");
        }
        let (desc, nulls_first) = match &item.options.sort {
            None | Some(sast::OrderBySort::Asc) => (false, item.options.nulls_first),
            Some(sast::OrderBySort::Desc) => (true, item.options.nulls_first),
            Some(sast::OrderBySort::Using(_)) => return unsupported("ORDER BY ... USING"),
        };
        let expr = plan_group_or_order_expr(
            engine,
            ctx,
            &item.expr,
            columns,
            projection,
            aliases,
            aggregates,
            windows,
            allow_window,
            true,
            named_windows,
        )?;
        planned.push(OrderItem {
            expr,
            desc,
            nulls_first,
        });
    }
    Ok(planned)
}

/// A constant non-negative integer `LIMIT`/`OFFSET` value.
/// `Ok(None)` is the SQL `NULL` literal (review N10): PostgreSQL
/// treats `LIMIT NULL` as no limit and `OFFSET NULL` as 0.
fn const_limit_value(ast: &AstExpr) -> Result<Option<usize>> {
    match ast {
        AstExpr::Nested(inner) => const_limit_value(inner),
        AstExpr::Value(v) => match &**v {
            sast::Value::Number(text, _) => text
                .trim()
                .parse::<usize>()
                .map(Some)
                .map_err(|_| Error::TypeError(format!("invalid LIMIT/OFFSET value: {text}"))),
            sast::Value::Null => Ok(None),
            _ => type_error("LIMIT/OFFSET must be an integer constant"),
        },
        AstExpr::UnaryOp {
            op: sast::UnaryOperator::Minus,
            ..
        } => type_error("LIMIT/OFFSET must not be negative"),
        _ => type_error("LIMIT/OFFSET must be an integer constant"),
    }
}

fn parse_limit_clause(clause: &sast::LimitClause) -> Result<(Option<usize>, usize)> {
    match clause {
        sast::LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        } => {
            if !limit_by.is_empty() {
                return unsupported("LIMIT ... BY");
            }
            let limit = match limit {
                Some(ast) => const_limit_value(ast)?,
                None => None,
            };
            let offset = match offset {
                Some(offset) => const_limit_value(&offset.value)?.unwrap_or(0),
                None => 0,
            };
            Ok((limit, offset))
        }
        sast::LimitClause::OffsetCommaLimit { offset, limit } => Ok((
            const_limit_value(limit)?,
            const_limit_value(offset)?.unwrap_or(0),
        )),
    }
}

/// In an aggregate query every non-aggregate column reference must be
/// part of a `GROUP BY` expression (checked structurally: a subexpression
/// identical to a group expression is fine, aggregate arguments are
/// exempt, bare columns outside any group expression are an error).
fn validate_grouped(expr: &Expr, group_by: &[Expr]) -> Result<()> {
    if group_by.iter().any(|g| g == expr) {
        return Ok(());
    }
    // Flat AND/OR chains: validate operands iteratively along the
    // left spine (Finding 8) so a long chain does not recurse here.
    // A left-spine subchain that is itself a GROUP BY expression is
    // validated as a single operand, matching the check above.
    if let Expr::Binary { op, .. } = expr {
        if matches!(op, BinaryOp::And | BinaryOp::Or) {
            let is_and = matches!(op, BinaryOp::And);
            let mut operands: Vec<&Expr> = Vec::new();
            let mut cur = expr;
            while let Expr::Binary {
                op, left, right, ..
            } = cur
            {
                if !std::ptr::eq(cur, expr) && group_by.iter().any(|g| g == cur) {
                    break;
                }
                let same = (is_and && matches!(op, BinaryOp::And))
                    || (!is_and && matches!(op, BinaryOp::Or));
                if !same {
                    break;
                }
                operands.push(right.as_ref());
                cur = left.as_ref();
            }
            operands.push(cur);
            operands.reverse();
            for operand in operands {
                validate_grouped(operand, group_by)?;
            }
            return Ok(());
        }
    }
    match expr {
        Expr::Literal(_) | Expr::Default | Expr::Aggregate { .. } | Expr::Window { .. } => Ok(()),
        Expr::Column { name, .. } => type_error(format!(
            "column {name:?} must appear in the GROUP BY clause or be used in an aggregate"
        )),
        Expr::Unary { expr, .. } => validate_grouped(expr, group_by),
        Expr::Binary { left, right, .. } => {
            validate_grouped(left, group_by)?;
            validate_grouped(right, group_by)
        }
        Expr::IsNull { expr, .. } => validate_grouped(expr, group_by),
        Expr::InList { expr, list, .. } => {
            validate_grouped(expr, group_by)?;
            for e in list {
                validate_grouped(e, group_by)?;
            }
            Ok(())
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            validate_grouped(expr, group_by)?;
            validate_grouped(low, group_by)?;
            validate_grouped(high, group_by)
        }
        Expr::Like { expr, pattern, .. } => {
            validate_grouped(expr, group_by)?;
            validate_grouped(pattern, group_by)
        }
        Expr::Case {
            operand,
            whens,
            else_result,
            ..
        } => {
            if let Some(o) = operand {
                validate_grouped(o, group_by)?;
            }
            for (cond, res) in whens {
                validate_grouped(cond, group_by)?;
                validate_grouped(res, group_by)?;
            }
            if let Some(e) = else_result {
                validate_grouped(e, group_by)?;
            }
            Ok(())
        }
        Expr::Cast { expr, .. } => validate_grouped(expr, group_by),
        Expr::Function { args, .. } => {
            for a in args {
                validate_grouped(a, group_by)?;
            }
            Ok(())
        }
        Expr::Extract { expr, .. } => validate_grouped(expr, group_by),
        Expr::IsDistinctFrom { left, right, .. } => {
            validate_grouped(left, group_by)?;
            validate_grouped(right, group_by)
        }
        Expr::StrictNull { args, body, .. } => {
            for a in args {
                validate_grouped(a, group_by)?;
            }
            validate_grouped(body, group_by)
        }
        // Subqueries are uncorrelated constants after rewriting.
        Expr::ScalarSubquery { .. } | Expr::Exists { .. } => Ok(()),
        Expr::InSubquery { expr, .. } => validate_grouped(expr, group_by),
        Expr::AnyAllSubquery { expr, .. } => validate_grouped(expr, group_by),
    }
}

// ---------------------------------------------------------------------------
// Expression planning
// ---------------------------------------------------------------------------

/// Stateful expression planner: combined schema + alias map +
/// aggregate registry, plus the engine / planning context needed to
/// plan nested subqueries (with correlated-reference detection).
struct ExprPlanner<'a> {
    columns: &'a [CombinedColumn],
    engine: &'a crate::Engine,
    ctx: &'a PlanCtx,
    /// Output-alias -> planned projection expression (alias mode only).
    aliases: &'a HashMap<String, Expr>,
    /// Whether bare identifiers may resolve through `aliases` first.
    alias_mode: bool,
    aggregates: &'a mut Vec<AggregateDef>,
    /// Window-function registry being built for this SELECT.
    windows: &'a mut Vec<WindowDef>,
    /// Whether `OVER (...)` functions may be planned here (SELECT list
    /// and ORDER BY only; never WHERE/GROUP BY/HAVING/ON).
    allow_window: bool,
    /// Whether the planner is currently inside an aggregate function's
    /// argument (PostgreSQL refuses window calls there with 42803
    /// "aggregate function calls cannot contain window function
    /// calls" and nested aggregates with 42803 "aggregate function
    /// calls cannot be nested").
    in_agg_arg: bool,
    /// `WINDOW name AS (...)` definitions of the owning SELECT (empty
    /// outside a SELECT projection/ORDER BY). Named-window references
    /// (`OVER name`, `OVER (name...)`) resolve against this list.
    named_windows: &'a [sast::NamedWindowDefinition],
    /// Current expression nesting depth (Finding 8); flat AND/OR
    /// chains do not accumulate depth (see `plan_and_or`).
    depth: usize,
}

fn is_textish(ty: SqlType) -> bool {
    // Arrays are carried as PostgreSQL array-literal text, so the array
    // functions accept them wherever a text argument is expected.
    matches!(
        ty,
        SqlType::Text
            | SqlType::Symbol
            | SqlType::TypedText(_, _)
            | SqlType::Null
            | SqlType::Array(_)
    )
}

/// PostgreSQL array type OID for the element type of `array_agg`.
fn array_oid_for(ty: SqlType) -> u32 {
    match ty {
        // PG array type OIDs depend only on the scalar element type,
        // not the dimension count (`int[][]` is still 1007).
        SqlType::Array(oid) => oid,
        SqlType::Bool => 1000,        // _bool
        SqlType::Short => 1005,       // _int2
        SqlType::Int => 1007,         // _int4
        SqlType::Long => 1016,        // _int8
        SqlType::Real => 1021,        // _float4
        SqlType::Float => 1022,       // _float8
        SqlType::Numeric(_) => 1231,  // _numeric
        SqlType::Timestamp => 1115,   // _timestamp
        SqlType::Date => 1182,        // _date
        SqlType::Time => 1183,        // _time
        SqlType::TimestampTz => 1185, // _timestamptz
        SqlType::Interval => 1187,    // _interval
        SqlType::Uuid => 2951,        // _uuid
        _ => 1009,                    // _text (text/symbol/null/unknown)
    }
}

/// Element type contributed by an array-typed operand (its scalar
/// element type); non-array types contribute themselves.
fn array_elem_of(ty: SqlType) -> SqlType {
    match ty {
        SqlType::Array(oid) => SqlType::from_array_oid(oid).unwrap_or(SqlType::Text),
        other => other,
    }
}

/// Element type contributed by a function argument expected to hold
/// an array: array-typed arguments contribute their element type,
/// text/NULL arguments contribute `Null` (unknown; an untyped literal
/// resolves against the other operand at runtime).
fn array_arg_elem_of(ty: SqlType) -> SqlType {
    match ty {
        SqlType::Array(oid) => SqlType::from_array_oid(oid).unwrap_or(SqlType::Text),
        SqlType::Text | SqlType::Symbol | SqlType::Null => SqlType::Null,
        other => other,
    }
}

/// Result array type for `array_cat`/`array_append`/`array_prepend`
/// and the `||` array operator: the unified element type mapped to
/// its array OID (all-unknown elements fall back to `text[]`).
fn array_result_ty(elem_tys: &[SqlType]) -> Result<SqlType> {
    let elem = unify_types(elem_tys)?;
    let elem = if elem == SqlType::Null {
        SqlType::Text
    } else {
        elem
    };
    Ok(SqlType::Array(array_oid_for(elem)))
}

/// Plan `lhs || rhs` as an array operation when either operand is
/// array-typed (H5). PostgreSQL overloads: `anyarray || anyarray`
/// (concatenate), `anyarray || anyelement` (append) and
/// `anyelement || anyarray` (prepend). A bare untyped text/NULL
/// literal beside an array is resolved by PostgreSQL as an *array*
/// operand (so `ARRAY['a'] || 'b'` is a malformed-array-literal
/// error and `ARRAY[1] || NULL` concatenates a NULL array), while a
/// typed text/NULL (`'b'::text`, `text_col`, `NULL::int`) is an
/// element. Returns `None` for the plain text-concatenation path.
fn plan_array_concat_op(left: Expr, right: Expr) -> Result<Option<Expr>> {
    let bare_literal = |e: &Expr| {
        matches!(
            e,
            Expr::Literal(Value::Text(_)) | Expr::Literal(Value::Null)
        )
    };
    let left_ty = left.ty();
    let right_ty = right.ty();
    if !matches!(left_ty, SqlType::Array(_)) && !matches!(right_ty, SqlType::Array(_)) {
        return Ok(None);
    }
    let left_is_array = matches!(left_ty, SqlType::Array(_)) || bare_literal(&left);
    let right_is_array = matches!(right_ty, SqlType::Array(_)) || bare_literal(&right);
    let side_elem = |e: &Expr, is_array: bool| -> SqlType {
        if is_array {
            match e.ty() {
                SqlType::Array(_) => array_elem_of(e.ty()),
                _ => SqlType::Null, // bare literal: resolved at runtime
            }
        } else {
            e.ty()
        }
    };
    let elem_tys = [
        side_elem(&left, left_is_array),
        side_elem(&right, right_is_array),
    ];
    let ty = array_result_ty(&elem_tys).map_err(|_| {
        Error::TypeError(format!("operator does not exist: {left_ty} || {right_ty}"))
    })?;
    let (name, args) = match (left_is_array, right_is_array) {
        (true, true) => ("__array_cat_op", vec![left, right]),
        (true, false) => ("__array_append_op", vec![left, right]),
        (false, true) => ("__array_prepend_op", vec![left, right]),
        (false, false) => return Ok(None),
    };
    Ok(Some(Expr::Function {
        name: name.to_string(),
        args,
        ty,
    }))
}

/// Map an internal window-EXCLUDE wrapper function name (inserted by
/// the pre-parse rewrite, since sqlparser has no `EXCLUDE` frame
/// field) to its exclusion mode.
fn window_exclude_wrapper(name: &str) -> Option<WindowExclude> {
    Some(match name {
        "__esuyo_win_exclude_current_row" => WindowExclude::CurrentRow,
        "__esuyo_win_exclude_group" => WindowExclude::Group,
        "__esuyo_win_exclude_ties" => WindowExclude::Ties,
        _ => return None,
    })
}

/// Decode a named-window definition name rewritten by the
/// pre-parse EXCLUDE pass (`w__esuyo_exclude_ties`): returns the
/// base (normalised) name and the exclusion it encodes. Names
/// without the suffix decode to [`WindowExclude::None`].
fn window_name_exclude_suffix(norm_name: &str) -> (String, WindowExclude) {
    for (suffix, mode) in [
        ("__esuyo_exclude_current_row", WindowExclude::CurrentRow),
        ("__esuyo_exclude_group", WindowExclude::Group),
        ("__esuyo_exclude_ties", WindowExclude::Ties),
    ] {
        if let Some(base) = norm_name.strip_suffix(suffix) {
            if !base.is_empty() {
                return (base.to_string(), mode);
            }
        }
    }
    (norm_name.to_string(), WindowExclude::None)
}

fn is_timestampish(ty: SqlType) -> bool {
    matches!(
        ty,
        SqlType::Timestamp
            | SqlType::TimestampTz
            | SqlType::Time
            | SqlType::Date
            | SqlType::Text
            | SqlType::Null
    )
}

/// Whether two types may be compared (SQL `=`/`<`/... and friends).
fn comparable(a: SqlType, b: SqlType) -> bool {
    if a == SqlType::Null || b == SqlType::Null {
        return true;
    }
    if a.is_numeric() && b.is_numeric() {
        return true;
    }
    if is_textish(a) && is_textish(b) {
        return true;
    }
    // Catalog key vectors (pg_index.indkey / pg_constraint.conkey) are
    // Symbol columns whose `unnest(...)` stub returns integer attnums.
    // Allow the numeric-vs-Symbol comparison the reflection join needs;
    // Text-vs-numeric stays strict (matches PostgreSQL's untyped-literal
    // behaviour and the psql16 error fixtures).
    //
    // Declared TEXT columns are TypedText(25) over the same Symbol
    // storage: they take the same exception as legacy
    // Symbol. Without it, planning `long = text` fails before the
    // post-plan privilege check runs, so a restricted role sees a
    // type error instead of 42501 for a join ON over a renamed
    // ungranted TEXT column (roles R6-1). The runtime comparison
    // still errors with the same message for permitted users.
    if (a.is_numeric() && matches!(b, SqlType::Symbol | SqlType::TypedText(_, _)))
        || (matches!(a, SqlType::Symbol | SqlType::TypedText(_, _)) && b.is_numeric())
    {
        return true;
    }
    (a == SqlType::Timestamp && b == SqlType::Text)
        || (a == SqlType::Text && b == SqlType::Timestamp)
        || (a == SqlType::Timestamp && b == SqlType::Timestamp)
        // PostgreSQL implicitly casts DATE to TIMESTAMP for mixed
        // comparisons; an unknown text literal coerces to DATE.
        || (a == SqlType::Date && b == SqlType::Text)
        || (a == SqlType::Text && b == SqlType::Date)
        || (a == SqlType::Date && b == SqlType::Date)
        || (a == SqlType::Date && b == SqlType::Timestamp)
        || (a == SqlType::Timestamp && b == SqlType::Date)
        || (a == SqlType::Time && b == SqlType::Time)
        || (a == SqlType::Time && b == SqlType::Text)
        || (a == SqlType::Text && b == SqlType::Time)
        || (a == SqlType::TimestampTz && b == SqlType::TimestampTz)
        || (a == SqlType::TimestampTz && b == SqlType::Timestamp)
        || (a == SqlType::Timestamp && b == SqlType::TimestampTz)
        || (a == SqlType::TimestampTz && b == SqlType::Text)
        || (a == SqlType::Text && b == SqlType::TimestampTz)
        || (a == SqlType::Date && b == SqlType::TimestampTz)
        || (a == SqlType::TimestampTz && b == SqlType::Date)
        || (a == SqlType::Interval && b == SqlType::Interval)
        || (a == SqlType::Interval && b == SqlType::Text)
        || (a == SqlType::Text && b == SqlType::Interval)
        || (a == SqlType::Bool && b == SqlType::Bool)
        || (a == SqlType::Uuid && b == SqlType::Uuid)
        // PostgreSQL coerces an unknown text literal to uuid in
        // comparisons (`uuid_col = '...'`).
        || (a == SqlType::Uuid && b == SqlType::Text)
        || (a == SqlType::Text && b == SqlType::Uuid)
}

/// Coerce a text *literal* (an untyped literal in PostgreSQL) to a
/// numeric/bool target type, as PG does for unknown-typed literals in
/// comparisons (`oid = '16385'`, `qty = '5'`). Non-literals and other
/// target types are returned unchanged, so column-vs-column typed
/// mismatches stay strict. Unparseable literals error like PG
/// (`invalid input syntax for type bigint: "abc"`).
fn coerce_text_literal(expr: Expr, target: SqlType) -> Result<Expr> {
    let Value::Text(s) = (if let Expr::Literal(v) = &expr {
        v.clone()
    } else {
        return Ok(expr);
    }) else {
        return Ok(expr);
    };
    let t = s.trim();
    let v = match target {
        SqlType::Short => {
            let n = super::expr::parse_int_input(t, "smallint")?;
            Value::Long(i64::from(crate::types::checked_short(n).map_err(|_| {
                Error::Overflow(format!("value {s:?} is out of range for type smallint"))
            })?))
        }
        SqlType::Int => {
            let n = super::expr::parse_int_input(t, "integer")?;
            Value::Long(i64::from(crate::types::checked_int(n).map_err(|_| {
                Error::Overflow(format!("value {s:?} is out of range for type integer"))
            })?))
        }
        SqlType::Long => Value::Long(super::expr::parse_int_input(t, "bigint")?),
        SqlType::Real => Value::Float(f64::from(t.parse::<f32>().map_err(|_| {
            Error::TypeError(format!("invalid input syntax for type real: {s:?}"))
        })?)),
        SqlType::Float => Value::Float(t.parse::<f64>().map_err(|_| {
            Error::TypeError(format!(
                "invalid input syntax for type double precision: {s:?}"
            ))
        })?),
        SqlType::Bool => match t.to_ascii_lowercase().as_str() {
            "t" | "true" | "1" | "yes" | "y" | "on" => Value::Bool(true),
            "f" | "false" | "0" | "no" | "n" | "off" => Value::Bool(false),
            _ => {
                return Err(Error::TypeError(format!(
                    "invalid input syntax for type boolean: {s:?}"
                )))
            }
        },
        // Unknown-typed literal: parsed as unconstrained numeric
        // (the comparison itself is exact; no typmod rounding).
        SqlType::Numeric(_) => Value::Numeric(Decimal::parse(t)?),
        SqlType::Uuid => Value::Uuid(crate::uuid::Uuid::parse(t)?.checked()?),
        SqlType::Timestamp => Value::Timestamp(parse_timestamp_ns(t)?),
        SqlType::Date => Value::Date(parse_date_ns(t)?),
        SqlType::Time => Value::Time(parse_time_ns(t)?),
        SqlType::TimestampTz => {
            Value::TimestampTz(parse_timestamptz_ns(t, super::tz::current_zone())?)
        }
        SqlType::Interval => {
            Value::Interval(super::tz::parse_interval_full(t).ok_or_else(|| {
                Error::TypeError(format!("invalid input syntax for type interval: {s:?}"))
            })?)
        }
        _ => return Ok(expr),
    };
    Ok(Expr::Literal(v))
}

/// If `ast` is the marked bare interval-IN operand inserted by the
/// pre-parser (`__interval_in_257 '<string>'`, issues #257/#275/#276
/// — optionally as the first literal of a pure string-literal `||`
/// chain it wrapped), return the folded string. With
/// `require_marker=false` an unmarked pure string literal/concat
/// also folds: reference engine B treats a parenthesised single
/// string operand (`ts IN ('2026-12-11')`) exactly like the bare
/// form on a timestamp left side (probed differentially), while a
/// multi-element list keeps ordinary IN meaning.
fn bare_interval_in_literal(ast: &AstExpr, require_marker: bool) -> Option<String> {
    fn fold(ast: &AstExpr, has_marker: &mut bool) -> Option<String> {
        match ast {
            AstExpr::Nested(inner) => fold(inner, has_marker),
            AstExpr::Value(v) => v.clone().into_string(),
            AstExpr::TypedString(ts)
                if ts
                    .data_type
                    .to_string()
                    .eq_ignore_ascii_case(super::ts_syntax::INTERVAL_IN_MARKER) =>
            {
                *has_marker = true;
                ts.value.clone().into_string()
            }
            // sqlparser parses a single custom type prefix as a
            // `Prefixed` literal rather than a `TypedString`.
            AstExpr::Prefixed { prefix, value }
                if prefix
                    .value
                    .eq_ignore_ascii_case(super::ts_syntax::INTERVAL_IN_MARKER) =>
            {
                *has_marker = true;
                fold(value, has_marker)
            }
            AstExpr::BinaryOp { left, op, right } if *op == sast::BinaryOperator::StringConcat => {
                let l = fold(left, has_marker)?;
                let r = fold(right, has_marker)?;
                Some(format!("{l}{r}"))
            }
            _ => None,
        }
    }
    let mut has_marker = false;
    let lit = fold(ast, &mut has_marker)?;
    if has_marker || !require_marker {
        Some(lit)
    } else {
        None
    }
}

/// Lower the marked bare interval-IN form once the left-hand type is
/// known (issues #257/#275/#276): a TIMESTAMP/TIMESTAMPTZ left side
/// becomes exactly the hand-written half-open range (so partition
/// pruning sees the same conjuncts); every other type keeps ordinary
/// single-string IN equality, as reference engine B does — never a
/// range compare.
fn lower_bare_interval_in(left: Expr, lit: &str, negated: bool) -> Result<Expr> {
    let ty = left.ty();
    if matches!(ty, SqlType::Timestamp | SqlType::TimestampTz) {
        let (lo, hi) = super::ts_syntax::parse_interval_literal(lit)?;
        // TIMESTAMP bounds stay text literals exactly as a
        // hand-written range plans them (partition pruning and
        // EXPLAIN see the identical conjuncts); TIMESTAMPTZ bounds
        // are the UTC instants directly.
        let bound = |ns: i64| {
            Expr::Literal(if ty == SqlType::Timestamp {
                Value::Text(format_timestamp_ns_precision(ns, 9))
            } else {
                Value::TimestampTz(ns)
            })
        };
        let cmp = |op: BinaryOp, ns: i64, lhs: Expr| Expr::Binary {
            op,
            left: Box::new(lhs),
            right: Box::new(bound(ns)),
            ty: SqlType::Bool,
        };
        return Ok(if negated {
            Expr::Binary {
                op: BinaryOp::Or,
                left: Box::new(cmp(BinaryOp::Lt, lo, left.clone())),
                right: Box::new(cmp(BinaryOp::GtEq, hi, left)),
                ty: SqlType::Bool,
            }
        } else {
            Expr::Binary {
                op: BinaryOp::And,
                left: Box::new(cmp(BinaryOp::GtEq, lo, left.clone())),
                right: Box::new(cmp(BinaryOp::Lt, hi, left)),
                ty: SqlType::Bool,
            }
        });
    }
    let planned = coerce_text_literal(Expr::Literal(Value::Text(lit.to_string())), ty)?;
    if !comparable(ty, planned.ty()) {
        return type_error(format!(
            "IN list element of type {} is not comparable with {}",
            planned.ty(),
            ty
        ));
    }
    Ok(Expr::InList {
        expr: Box::new(left),
        list: vec![planned],
        negated,
    })
}

/// Coerce whichever side of a comparison is a text literal to the
/// other side's numeric/bool type (see [`coerce_text_literal`]).
fn coerce_comparison_pair(left: Expr, right: Expr) -> Result<(Expr, Expr)> {
    // PG coerces an unknown text literal to uuid (and back) in
    // comparisons; do it at plan time so the executor only ever sees
    // two uuid values.
    if left.ty() == SqlType::Uuid && right.ty() == SqlType::Text {
        return Ok((left, coerce_text_literal(right, SqlType::Uuid)?));
    }
    if right.ty() == SqlType::Uuid && left.ty() == SqlType::Text {
        return Ok((coerce_text_literal(left, SqlType::Uuid)?, right));
    }
    // An unknown text literal compared with a DATE is a date literal in
    // PostgreSQL: `date_col = '2024-01-01 12:00'` truncates to midnight.
    if left.ty() == SqlType::Date && right.ty() == SqlType::Text {
        return Ok((left, coerce_text_literal(right, SqlType::Date)?));
    }
    if right.ty() == SqlType::Date && left.ty() == SqlType::Text {
        return Ok((coerce_text_literal(left, SqlType::Date)?, right));
    }
    // Same unknown-literal coercion for TIME / TIMESTAMPTZ / INTERVAL.
    for target in [SqlType::Time, SqlType::TimestampTz, SqlType::Interval] {
        if left.ty() == target && right.ty() == SqlType::Text {
            return Ok((left, coerce_text_literal(right, target)?));
        }
        if right.ty() == target && left.ty() == SqlType::Text {
            return Ok((coerce_text_literal(left, target)?, right));
        }
    }
    // DATE vs TIMESTAMPTZ: PostgreSQL promotes the date to
    // timestamptz at the session zone (midnight wall time), so
    // equality is against the zoned instant, not zoneless midnight.
    if left.ty() == SqlType::Date && right.ty() == SqlType::TimestampTz {
        let cast = Expr::Cast {
            expr: Box::new(left),
            target: SqlType::TimestampTz,
        };
        return Ok((cast, right));
    }
    if right.ty() == SqlType::Date && left.ty() == SqlType::TimestampTz {
        let cast = Expr::Cast {
            expr: Box::new(right),
            target: SqlType::TimestampTz,
        };
        return Ok((left, cast));
    }
    if comparable(left.ty(), right.ty()) {
        return Ok((left, right));
    }
    if matches!(left.ty(), ty if ty.is_numeric() || ty == SqlType::Bool) {
        let lt = left.ty();
        let right = coerce_text_literal(right, lt)?;
        return Ok((left, right));
    }
    if matches!(right.ty(), ty if ty.is_numeric() || ty == SqlType::Bool) {
        let rt = right.ty();
        let left = coerce_text_literal(left, rt)?;
        return Ok((left, right));
    }
    Ok((left, right))
}

/// N5 / decision D4 (design §8.2): PostgreSQL resolves a numeric-vs-float
/// operator by implicitly casting the numeric operand to float8 (the
/// numeric→float8 cast is implicit while float8→numeric is
/// assignment-only). A *constant* numeric expression can therefore be
/// evaluated once at planning time and stored as a float8 literal, so
/// DOUBLE/REAL columns keep using the vectorised float-vs-constant
/// kernels instead of materialising a `Decimal` per row.
///
/// This is a single recursive rewrite applied to every planned expression
/// node (see [`fold_float_constants`]), covering comparisons, `IN`,
/// `BETWEEN`, arithmetic, `COALESCE`/`CASE`/`NULLIF`/`GREATEST`/`LEAST`,
/// scalar function arguments, join conditions and DELETE predicates.
/// Non-constant numeric expressions (numeric *columns*) are left on the
/// exact decimal path, and integer-vs-numeric stays exact.
fn is_numeric_constant(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(Value::Numeric(_)) => true,
        Expr::Unary { expr, .. } => is_numeric_constant(expr),
        Expr::Binary {
            left, right, ty, ..
        } => {
            matches!(ty, SqlType::Numeric(_))
                && is_numeric_constant(left)
                && is_numeric_constant(right)
        }
        Expr::Cast { expr, target } => {
            matches!(target, SqlType::Numeric(_)) && is_numeric_constant(expr)
        }
        Expr::Function { args, ty, .. } => {
            matches!(ty, SqlType::Numeric(_))
                && !args.is_empty()
                && args.iter().all(is_numeric_constant)
        }
        _ => false,
    }
}

/// Evaluate a numeric constant expression as a float8 expression. Only
/// called on nodes accepted by [`is_numeric_constant`].
fn fold_numeric_constant_to_float(expr: Expr) -> Expr {
    // F5: a numeric constant expression that evaluates to zero has
    // no sign (PostgreSQL numeric zero is unsigned), so folding it
    // through float arithmetic must not manufacture -0.0 — e.g.
    // `0.1::float8 * -0.0` is `0` in PG, not `-0`. Genuine float8
    // -0 (parsed text, unary minus on a float8 operand) is
    // unaffected: it never reaches this numeric fold.
    if matches!(expr, Expr::Unary { .. } | Expr::Binary { .. }) {
        if let Some(d) = const_decimal(&expr) {
            if d.is_zero() {
                return Expr::Literal(Value::Float(0.0));
            }
        }
    }
    match expr {
        Expr::Literal(Value::Numeric(d)) => Expr::Literal(Value::Float(d.to_f64())),
        Expr::Unary { op, expr, .. } => Expr::Unary {
            op,
            expr: Box::new(fold_numeric_constant_to_float(*expr)),
            ty: SqlType::Float,
        },
        Expr::Binary {
            op,
            left,
            right,
            ty,
        } => {
            let left = fold_numeric_constant_to_float(*left);
            let right = fold_numeric_constant_to_float(*right);
            let ty = if ty == SqlType::Bool {
                SqlType::Bool
            } else {
                arith_result(op, left.ty(), right.ty()).unwrap_or(SqlType::Float)
            };
            Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
                ty,
            }
        }
        // A cast around a numeric constant is just the constant itself
        // once its value is known as f64.
        Expr::Cast { expr, .. } => fold_numeric_constant_to_float(*expr),
        Expr::Function { name, args, .. } => Expr::Function {
            name,
            args: args
                .into_iter()
                .map(fold_numeric_constant_to_float)
                .collect(),
            ty: SqlType::Float,
        },
        other => other,
    }
}

fn is_float_ty(ty: SqlType) -> bool {
    matches!(ty, SqlType::Float | SqlType::Real)
}

/// Fold a numeric constant to float when `floaty` says the surrounding
/// node has a float operand.
fn fold_if_floaty(expr: Expr, floaty: bool) -> Expr {
    if floaty && is_numeric_constant(&expr) {
        fold_numeric_constant_to_float(expr)
    } else {
        expr
    }
}

/// Evaluate a numeric constant expression to a `Decimal` when possible
/// (literals, unary minus and constant arithmetic). Used by the exact
/// integer-threshold fold below; never touches numeric *columns*.
fn const_decimal(expr: &Expr) -> Option<Decimal> {
    use super::expr::UnaryOp;
    match expr {
        Expr::Literal(Value::Numeric(d)) => Some(d.clone()),
        Expr::Unary {
            op: UnaryOp::Minus,
            expr,
            ..
        } => {
            let d = const_decimal(expr)?;
            Decimal::zero(0).sub(&d).ok()
        }
        Expr::Binary {
            op, left, right, ..
        } => {
            let a = const_decimal(left)?;
            let b = const_decimal(right)?;
            match op {
                BinaryOp::Plus => a.add(&b).ok(),
                BinaryOp::Minus => a.sub(&b).ok(),
                BinaryOp::Multiply => a.mul(&b).ok(),
                BinaryOp::Divide => a.div(&b).ok(),
                BinaryOp::Modulo => a.rem(&b).ok(),
                _ => None,
            }
        }
        Expr::Cast { expr, .. } => const_decimal(expr),
        _ => None,
    }
}

/// `(floor, ceil, integral)` bounds of a numeric constant as `i64`.
/// `None` for specials or values outside the bigint range, where the
/// fold must be skipped (the exact decimal path still handles them).
fn numeric_int_bounds(d: &Decimal) -> Option<(i64, i64, bool)> {
    use super::value::decimal_to_i64_round;
    if d.is_special() {
        return None;
    }
    let t = d.trunc(0);
    let integral = d == &t;
    let one = Decimal::from_i64(1);
    let floor_d = if d.is_negative() && !integral {
        t.sub(&one).ok()?
    } else {
        t.clone()
    };
    let ceil_d = if !d.is_negative() && !integral {
        t.add(&one).ok()?
    } else {
        t
    };
    Some((
        decimal_to_i64_round(&floor_d).ok()?,
        decimal_to_i64_round(&ceil_d).ok()?,
        integral,
    ))
}

/// Rewrite a comparison of an *integer-typed* expression with a numeric
/// constant into an exactly-equivalent comparison with an `i64` constant,
/// so integer columns keep their vectorised integer kernel instead of
/// materialising a `Decimal` per row. For integer `x` and decimal `d`:
/// `x > d <=> x > floor(d)`, `x >= d <=> x >= ceil(d)`,
/// `x < d <=> x < ceil(d)`, `x <= d <=> x <= floor(d)`; an integral `d`
/// folds to its `i64` value. Non-integral `=`/`<>` become an AND/OR of
/// the two adjacent integer comparisons, which is exact and preserves
/// three-valued (NULL) semantics.
fn fold_int_comparison(op: BinaryOp, int_expr: &Expr, const_expr: &Expr) -> Option<Expr> {
    use BinaryOp::*;
    let d = const_decimal(const_expr)?;
    let (floor, ceil, integral) = numeric_int_bounds(&d)?;
    let cmp = |op: BinaryOp, v: i64| Expr::Binary {
        op,
        left: Box::new(int_expr.clone()),
        right: Box::new(Expr::Literal(Value::Long(v))),
        ty: SqlType::Bool,
    };
    Some(match op {
        Gt => cmp(Gt, floor),
        GtEq => cmp(GtEq, ceil),
        Lt => cmp(Lt, ceil),
        LtEq => cmp(LtEq, floor),
        Eq if integral => cmp(Eq, floor),
        NotEq if integral => cmp(NotEq, floor),
        Eq => Expr::Binary {
            op: And,
            left: Box::new(cmp(Eq, floor)),
            right: Box::new(cmp(Eq, ceil)),
            ty: SqlType::Bool,
        },
        NotEq => Expr::Binary {
            op: Or,
            left: Box::new(cmp(NotEq, floor)),
            right: Box::new(cmp(NotEq, ceil)),
            ty: SqlType::Bool,
        },
        _ => return None,
    })
}

fn flip_comparison(op: BinaryOp) -> Option<BinaryOp> {
    use BinaryOp::*;
    Some(match op {
        Gt => Lt,
        GtEq => LtEq,
        Lt => Gt,
        LtEq => GtEq,
        Eq => Eq,
        NotEq => NotEq,
        _ => return None,
    })
}

/// Fold one binary node after its children are folded.
fn fold_binary_node(op: BinaryOp, left: Expr, right: Expr, ty: SqlType) -> Expr {
    let left = fold_if_floaty(left, is_float_ty(right.ty()));
    let right = fold_if_floaty(right, is_float_ty(left.ty()));
    // Integer-vs-numeric-constant: fold to an exact integer threshold.
    if ty == SqlType::Bool {
        if left.ty().is_integer() {
            if let Some(rewritten) = fold_int_comparison(op, &left, &right) {
                return rewritten;
            }
        } else if right.ty().is_integer() {
            if let Some(flipped) = flip_comparison(op) {
                if let Some(rewritten) = fold_int_comparison(flipped, &right, &left) {
                    return rewritten;
                }
            }
        }
    }
    let ty = if ty == SqlType::Bool {
        ty
    } else if is_float_ty(left.ty()) || is_float_ty(right.ty()) {
        arith_result(op, left.ty(), right.ty()).unwrap_or(SqlType::Float)
    } else {
        ty
    };
    Expr::Binary {
        op,
        left: Box::new(left),
        right: Box::new(right),
        ty,
    }
}

/// The general fold pass. Long AND/OR chains are produced iteratively by
/// `plan_and_or` and would overflow the stack if folded recursively
/// (Finding 8), so peel their left spine first and fold each shallow
/// operand, then reassemble bottom-up.
fn fold_float_constants(expr: Expr) -> Expr {
    let mut spine: Vec<(BinaryOp, SqlType, Expr)> = Vec::new();
    let mut cur = expr;
    while let Expr::Binary {
        op,
        left,
        right,
        ty,
    } = cur
    {
        spine.push((op, ty, *right));
        cur = *left;
    }
    let mut acc = fold_float_node(cur);
    for (op, ty, right) in spine.into_iter().rev() {
        acc = fold_binary_node(op, acc, fold_float_node(right), ty);
    }
    acc
}

/// Recursive fold for a single (bounded-depth) node. Called on the base
/// and operands peeled off a binary chain; expression nesting is capped
/// at `MAX_EXPR_DEPTH`, so this recursion is bounded.
fn fold_float_node(expr: Expr) -> Expr {
    match expr {
        Expr::Unary { op, expr, ty } => {
            let inner = fold_float_constants(*expr);
            // A numeric negation whose operand folded to float is float;
            // otherwise keep the planner's original type (NOT stays bool).
            let ty = if is_float_ty(inner.ty()) {
                inner.ty()
            } else {
                ty
            };
            Expr::Unary {
                op,
                expr: Box::new(inner),
                ty,
            }
        }
        Expr::Binary {
            op,
            left,
            right,
            ty,
        } => {
            let left = fold_float_constants(*left);
            let right = fold_float_constants(*right);
            let left = fold_if_floaty(left, is_float_ty(right.ty()));
            let right = fold_if_floaty(right, is_float_ty(left.ty()));
            let ty = if ty == SqlType::Bool {
                ty
            } else if is_float_ty(left.ty()) || is_float_ty(right.ty()) {
                arith_result(op, left.ty(), right.ty()).unwrap_or(SqlType::Float)
            } else {
                ty
            };
            Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
                ty,
            }
        }
        Expr::IsDistinctFrom {
            left,
            right,
            negated,
        } => {
            let left = fold_float_constants(*left);
            let right = fold_float_constants(*right);
            let left = fold_if_floaty(left, is_float_ty(right.ty()));
            let right = fold_if_floaty(right, is_float_ty(left.ty()));
            Expr::IsDistinctFrom {
                left: Box::new(left),
                right: Box::new(right),
                negated,
            }
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let expr = fold_float_constants(*expr);
            let list: Vec<Expr> = list.into_iter().map(fold_float_constants).collect();
            let expr_floaty = is_float_ty(expr.ty());
            let list_floaty = list.iter().any(|v| is_float_ty(v.ty()));
            let expr = fold_if_floaty(expr, list_floaty);
            let mut list: Vec<Expr> = list
                .into_iter()
                .map(|v| fold_if_floaty(v, expr_floaty))
                .collect();
            // Integer expr + numeric constants: fold integral items to
            // i64 and drop non-integral ones (no integer can equal them),
            // keeping the fast integer IN kernel and exact semantics.
            // Leave the list untouched when no item was a numeric constant
            // (e.g. `qty IN (1, 2, 3)`): never empty it by draining.
            if expr.ty().is_integer() {
                let mut folded = Vec::with_capacity(list.len());
                let mut saw_numeric = false;
                for v in &list {
                    match const_decimal(v).and_then(|d| numeric_int_bounds(&d)) {
                        Some((floor, _, true)) => {
                            folded.push(Expr::Literal(Value::Long(floor)));
                            saw_numeric = true;
                        }
                        Some(_) => {
                            // non-integral: impossible for an integer
                            saw_numeric = true;
                        }
                        None => folded.push(v.clone()),
                    }
                }
                if saw_numeric && !folded.is_empty() {
                    list = folded;
                }
            }
            Expr::InList {
                expr: Box::new(expr),
                list,
                negated,
            }
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let expr = fold_float_constants(*expr);
            let low = fold_float_constants(*low);
            let high = fold_float_constants(*high);
            let expr_floaty = is_float_ty(expr.ty());
            let bound_floaty = is_float_ty(low.ty()) || is_float_ty(high.ty());
            let expr = fold_if_floaty(expr, bound_floaty);
            let mut low = fold_if_floaty(low, expr_floaty);
            let mut high = fold_if_floaty(high, expr_floaty);
            // Integer expr with numeric bounds: `x >= low <=> x >= ceil(low)`
            // and `x <= high <=> x <= floor(high)`, exactly.
            if expr.ty().is_integer() {
                if let Some((_, ceil, _)) = const_decimal(&low).and_then(|d| numeric_int_bounds(&d))
                {
                    low = Expr::Literal(Value::Long(ceil));
                }
                if let Some((floor, _, _)) =
                    const_decimal(&high).and_then(|d| numeric_int_bounds(&d))
                {
                    high = Expr::Literal(Value::Long(floor));
                }
            }
            Expr::Between {
                expr: Box::new(expr),
                low: Box::new(low),
                high: Box::new(high),
                negated,
            }
        }
        Expr::Case {
            operand,
            whens,
            else_result,
            ty,
        } => {
            let operand = operand.map(|o| Box::new(fold_float_constants(*o)));
            let whens: Vec<(Expr, Expr)> = whens
                .into_iter()
                .map(|(c, r)| (fold_float_constants(c), fold_float_constants(r)))
                .collect();
            let else_result = else_result.map(|e| Box::new(fold_float_constants(*e)));
            // Only result branches determine the CASE result type; a
            // float WHEN condition does not make a numeric result float.
            let floaty = whens.iter().any(|(_, r)| is_float_ty(r.ty()))
                || else_result.as_ref().is_some_and(|e| is_float_ty(e.ty()));
            let whens = whens
                .into_iter()
                .map(|(c, r)| (c, fold_if_floaty(r, floaty)))
                .collect();
            let else_result = else_result.map(|e| Box::new(fold_if_floaty(*e, floaty)));
            let ty = if floaty && matches!(ty, SqlType::Numeric(_)) {
                SqlType::Float
            } else {
                ty
            };
            Expr::Case {
                operand,
                whens,
                else_result,
                ty,
            }
        }
        Expr::Cast { expr, target } => {
            let expr = fold_float_constants(*expr);
            let expr = fold_if_floaty(expr, is_float_ty(target));
            Expr::Cast {
                expr: Box::new(expr),
                target,
            }
        }
        Expr::Function { name, args, ty } => {
            let args: Vec<Expr> = args.into_iter().map(fold_float_constants).collect();
            let floaty = args.iter().any(|a| is_float_ty(a.ty()));
            let args = args
                .into_iter()
                .map(|a| fold_if_floaty(a, floaty))
                .collect();
            let ty = if floaty && matches!(ty, SqlType::Numeric(_)) {
                SqlType::Float
            } else {
                ty
            };
            Expr::Function { name, args, ty }
        }
        Expr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => Expr::Like {
            expr: Box::new(fold_float_constants(*expr)),
            pattern: Box::new(fold_float_constants(*pattern)),
            negated,
            case_insensitive,
        },
        Expr::IsNull { expr, negated } => Expr::IsNull {
            expr: Box::new(fold_float_constants(*expr)),
            negated,
        },
        other => other,
    }
}

/// Unified type for `CASE` branches / `coalesce` arguments.
fn unify_types(tys: &[SqlType]) -> Result<SqlType> {
    let mut acc = SqlType::Null;
    for &ty in tys {
        if acc == SqlType::Null {
            acc = ty;
        } else if ty == SqlType::Null || ty == acc {
            // keep acc
        } else if acc.is_numeric() && ty.is_numeric() {
            if (matches!(acc, SqlType::Numeric(_)) && matches!(ty, SqlType::Numeric(_)))
                || (matches!(acc, SqlType::Numeric(_)) && ty.is_integer())
                || (matches!(ty, SqlType::Numeric(_)) && acc.is_integer())
            {
                // PG: CASE/coalesce over numerics yields an
                // unconstrained numeric (typmods do not combine;
                // mixing a typmodded numeric with an integer type
                // also drops the typmod, e.g.
                // `coalesce(numeric(18,4), 0)` -> numeric, text `0`).
                acc = SqlType::Numeric(NUMERIC_UNCONSTRAINED);
            } else {
                // Widest numeric type wins (PG type resolution for
                // CASE/coalesce): Float > Numeric > Real > Long >
                // Int > Short.
                acc = numeric_widest(acc, ty);
            }
        } else if (acc == SqlType::Date && ty == SqlType::Timestamp)
            || (acc == SqlType::Timestamp && ty == SqlType::Date)
        {
            // PG promotes DATE + TIMESTAMP in CASE/coalesce to TIMESTAMP.
            acc = SqlType::Timestamp;
        } else if (acc == SqlType::TimestampTz
            && matches!(
                ty,
                SqlType::Timestamp | SqlType::Date | SqlType::TimestampTz
            ))
            || (ty == SqlType::TimestampTz && matches!(acc, SqlType::Timestamp | SqlType::Date))
        {
            // PG promotes a plain timestamp/date branch to TIMESTAMPTZ.
            acc = SqlType::TimestampTz;
        } else if is_textish(acc) && is_textish(ty) {
            acc = SqlType::Text;
        } else {
            return type_error(format!(
                "incompatible types {acc} and {ty} (CASE/coalesce branches must unify)"
            ));
        }
    }
    Ok(acc)
}

/// Widest of two numeric types (Float > Numeric > Real > Long >
/// Int > Short); non-numeric inputs are returned unchanged
/// (callers check first).
fn numeric_widest(a: SqlType, b: SqlType) -> SqlType {
    fn rank(t: SqlType) -> u8 {
        match t {
            SqlType::Short => 1,
            SqlType::Int => 2,
            SqlType::Long => 3,
            SqlType::Real => 4,
            SqlType::Numeric(_) => 5,
            SqlType::Float => 6,
            _ => 0,
        }
    }
    if rank(a) >= rank(b) {
        a
    } else {
        b
    }
}

/// Result type of an arithmetic binary operation.
fn arith_result(op: BinaryOp, left: SqlType, right: SqlType) -> Result<SqlType> {
    if left == SqlType::Text || right == SqlType::Text {
        // `||` is handled by the caller; other arithmetic on text is not.
        if op != BinaryOp::StringConcat {
            return type_error(format!("operator {op:?} is not defined for text operands"));
        }
    }
    if left == SqlType::Interval || right == SqlType::Interval {
        // PostgreSQL interval arithmetic: interval +/- interval,
        // interval *// numeric, and calendar +/- interval keep the
        // calendar operand's type.
        let cal = |t: SqlType| {
            matches!(
                t,
                SqlType::Timestamp | SqlType::TimestampTz | SqlType::Date | SqlType::Time
            )
        };
        return match (op, left, right) {
            (BinaryOp::Plus | BinaryOp::Minus, SqlType::Interval, SqlType::Interval) => {
                Ok(SqlType::Interval)
            }
            (BinaryOp::Divide, SqlType::Interval, SqlType::Interval) => Ok(SqlType::Float),
            (BinaryOp::Multiply | BinaryOp::Divide, SqlType::Interval, r)
                if r.is_numeric() || r == SqlType::Null =>
            {
                Ok(SqlType::Interval)
            }
            (BinaryOp::Multiply, l, SqlType::Interval) if l.is_numeric() || l == SqlType::Null => {
                Ok(SqlType::Interval)
            }
            (BinaryOp::Plus, SqlType::Interval, r) if cal(r) || r == SqlType::Null => {
                // PostgreSQL: date + interval -> timestamp (the time
                // part is kept, not truncated to DATE).
                Ok(if r == SqlType::Null || r == SqlType::Date {
                    SqlType::Timestamp
                } else {
                    r
                })
            }
            (BinaryOp::Plus | BinaryOp::Minus, l, SqlType::Interval) if cal(l) => {
                Ok(if l == SqlType::Date {
                    SqlType::Timestamp
                } else {
                    l
                })
            }
            (BinaryOp::Plus, SqlType::Null, SqlType::Interval) => Ok(SqlType::Interval),
            (BinaryOp::Minus, SqlType::Interval, SqlType::Null) => Ok(SqlType::Interval),
            _ => Err(Error::UndefinedFunction(format!(
                "operator {op:?} is not defined for {left} and {right}"
            ))),
        };
    }
    if left == SqlType::TimestampTz || right == SqlType::TimestampTz {
        return match (op, left, right) {
            (BinaryOp::Minus, SqlType::TimestampTz, SqlType::TimestampTz)
            | (BinaryOp::Minus, SqlType::TimestampTz, SqlType::Timestamp)
            | (BinaryOp::Minus, SqlType::Timestamp, SqlType::TimestampTz) => Ok(SqlType::Interval),
            (BinaryOp::Plus, SqlType::TimestampTz, SqlType::Null)
            | (BinaryOp::Minus, SqlType::TimestampTz, SqlType::Null)
            | (BinaryOp::Plus, SqlType::Null, SqlType::TimestampTz)
            | (BinaryOp::Minus, SqlType::Null, SqlType::TimestampTz) => Ok(SqlType::TimestampTz),
            _ => Err(Error::UndefinedFunction(format!(
                "operator {op:?} is not defined for {left} and {right}"
            ))),
        };
    }
    if left == SqlType::Time || right == SqlType::Time {
        return match (op, left, right) {
            (BinaryOp::Minus, SqlType::Time, SqlType::Time) => Ok(SqlType::Interval),
            (BinaryOp::Plus, SqlType::Time, SqlType::Null)
            | (BinaryOp::Minus, SqlType::Time, SqlType::Null)
            | (BinaryOp::Plus, SqlType::Null, SqlType::Time)
            | (BinaryOp::Minus, SqlType::Null, SqlType::Time) => Ok(SqlType::Time),
            _ => Err(Error::UndefinedFunction(format!(
                "operator {op:?} is not defined for {left} and {right}"
            ))),
        };
    }
    if left == SqlType::Date || right == SqlType::Date {
        // PostgreSQL: `date + integer` / `integer + date` / `date - integer`
        // return date; `date - date` returns integer whole days. There is no
        // `date *`, `date /`, or `date + timestamp` operator — refuse those
        // with 42883 rather than answering with a wrong value/type.
        let whole_days = |t: SqlType| t.is_integer() || t == SqlType::Null;
        return match (op, left, right) {
            (BinaryOp::Plus, SqlType::Date, r) | (BinaryOp::Minus, SqlType::Date, r)
                if whole_days(r) =>
            {
                Ok(SqlType::Date)
            }
            (BinaryOp::Plus, l, SqlType::Date) if whole_days(l) => Ok(SqlType::Date),
            (BinaryOp::Minus, SqlType::Date, SqlType::Date) => Ok(SqlType::Int),
            (BinaryOp::Minus, SqlType::Null, SqlType::Date) => Ok(SqlType::Date),
            _ => Err(Error::UndefinedFunction(format!(
                "operator {op:?} is not defined for {left} and {right}"
            ))),
        };
    }
    if left == SqlType::Timestamp || right == SqlType::Timestamp {
        // PostgreSQL has no `timestamp + integer` / `timestamp - integer`
        // operator: the old engine silently added integer *nanoseconds*
        // (invisible at text precision). Refuse with 42883 instead. The
        // `timestamp +/- interval` case is folded to a nanosecond LONG by
        // `plan_op` before reaching here and stays supported.
        return match (op, left, right) {
            // PostgreSQL: `timestamp - timestamp` is an `interval`
            // (trunc-toward-zero days + same-sign time), as with
            // `timestamptz - timestamptz`.
            (BinaryOp::Minus, SqlType::Timestamp, SqlType::Timestamp) => Ok(SqlType::Interval),
            (BinaryOp::Plus, SqlType::Timestamp, SqlType::Null)
            | (BinaryOp::Minus, SqlType::Timestamp, SqlType::Null)
            | (BinaryOp::Plus, SqlType::Null, SqlType::Timestamp)
            | (BinaryOp::Minus, SqlType::Null, SqlType::Timestamp) => Ok(SqlType::Timestamp),
            _ => Err(Error::UndefinedFunction(format!(
                "operator {op:?} is not defined for {left} and {right}"
            ))),
        };
    }
    if (left.is_numeric() || left == SqlType::Null)
        && (right.is_numeric() || right == SqlType::Null)
    {
        // PG promotion (§8.3): any Float -> Float; else any Numeric
        // -> Numeric typmod-computed (but Numeric op Real resolves
        // to double precision, PG's preferred-type rule); else any
        // Real -> Real; else any Long -> Long; else Int (smallint
        // operands promote to integer, so `32767::smallint + 1`
        // does not overflow the result).
        return Ok(if left == SqlType::Float || right == SqlType::Float {
            SqlType::Float
        } else if matches!(left, SqlType::Numeric(_)) || matches!(right, SqlType::Numeric(_)) {
            if left == SqlType::Real || right == SqlType::Real {
                SqlType::Float
            } else {
                SqlType::Numeric(numeric_arith_typmod(op, left, right))
            }
        } else if left == SqlType::Real || right == SqlType::Real {
            SqlType::Real
        } else if left == SqlType::Long || right == SqlType::Long {
            SqlType::Long
        } else {
            SqlType::Int
        });
    }
    type_error(format!(
        "operator {op:?} requires numeric operands, got {left} and {right}"
    ))
}

/// Result typmod of a numeric arithmetic operation (§8.3, PG
/// rules): `+`/`-`: `s = max(s1,s2)`, `p = max(p1-s1, p2-s2)+s+1`;
/// `*`: `p = p1+p2+1`, `s = s1+s2`; `%`: `s = max(s1,s2)`,
/// `p = min(p1-s1, p2-s2)+s`. Division is unconstrained (D15: the
/// value scale comes from `select_div_scale` in `Decimal::div`).
/// Any unconstrained (or non-numeric) operand makes the result
/// unconstrained; out-of-range computed typmods also fall back to
/// unconstrained rather than erroring the expression.
fn numeric_arith_typmod(op: BinaryOp, a: SqlType, b: SqlType) -> i32 {
    if op == BinaryOp::Divide {
        return NUMERIC_UNCONSTRAINED;
    }
    let (Some(p1), Some(p2)) = (a.precision(), b.precision()) else {
        return NUMERIC_UNCONSTRAINED;
    };
    let (p1, s1) = (i32::from(p1), i32::from(a.scale()));
    let (p2, s2) = (i32::from(p2), i32::from(b.scale()));
    let (p, s) = match op {
        BinaryOp::Plus | BinaryOp::Minus => {
            let s = s1.max(s2);
            ((p1 - s1).max(p2 - s2) + s + 1, s)
        }
        BinaryOp::Multiply => (p1 + p2 + 1, s1 + s2),
        BinaryOp::Modulo => {
            let s = s1.max(s2);
            ((p1 - s1).min(p2 - s2) + s, s)
        }
        _ => return NUMERIC_UNCONSTRAINED,
    };
    if (1..=1000).contains(&p) && (-1000..=1000).contains(&s) {
        encode_numeric_typmod(p as u16, s as i16)
    } else {
        NUMERIC_UNCONSTRAINED
    }
}

fn require_bool(ty: SqlType, context: &str) -> Result<()> {
    if ty == SqlType::Bool || ty == SqlType::Null {
        Ok(())
    } else {
        type_error(format!("{context} requires a boolean operand, got {ty}"))
    }
}

fn require_numeric(ty: SqlType, context: &str) -> Result<()> {
    if ty.is_numeric() || ty == SqlType::Null {
        Ok(())
    } else {
        type_error(format!("{context} requires a numeric argument, got {ty}"))
    }
}

fn numeric_result_ty(ty: SqlType) -> SqlType {
    // `sum` result type (PG, §11.4): smallint/integer sum to bigint
    // (so sums do not overflow at the argument width); bigint sums
    // to numeric; real sums to real; double keeps its type; numeric
    // keeps its typmod (display scale = argument scale; the sum
    // itself is not precision-checked, per PG). NULL-typed
    // arguments keep Long (values stay NULL either way).
    match ty {
        SqlType::Short | SqlType::Int | SqlType::Null => SqlType::Long,
        SqlType::Long => SqlType::Numeric(NUMERIC_UNCONSTRAINED),
        SqlType::Real => SqlType::Real,
        SqlType::Float => SqlType::Float,
        other => other,
    }
}

/// `avg` result type (PG, §11.4): integer-family and numeric inputs
/// average to (unconstrained) numeric — exact decimal division;
/// real/double inputs average to double precision.
fn avg_result_ty(ty: SqlType) -> SqlType {
    match ty {
        SqlType::Short | SqlType::Int | SqlType::Long | SqlType::Numeric(_) | SqlType::Null => {
            SqlType::Numeric(NUMERIC_UNCONSTRAINED)
        }
        SqlType::Real | SqlType::Float => SqlType::Float,
        other => other,
    }
}

fn number_literal(text: &str) -> Result<Value> {
    let text = text.trim();
    // N5 / decision D4 (design §8.2): PostgreSQL presumes a numeric
    // constant with a decimal point and/or an exponent to be type
    // `numeric` (OID 1700), not float8. It also promotes an integer
    // literal that does not fit in int8 to `numeric`. `Decimal::parse`
    // accepts exactly this lexical form (including PG16 digit
    // underscores and specials), so use it for both cases and keep
    // the historical behaviour only for ordinary int8 literals.
    let parse_decimal = || {
        Decimal::parse(text)
            .map(Value::Numeric)
            .map_err(|_| Error::TypeError(format!("invalid numeric literal: {text:?}")))
    };
    if text.contains('.') || text.contains('e') || text.contains('E') {
        return parse_decimal();
    }
    match text.parse::<i64>() {
        Ok(v) => Ok(Value::Long(v)),
        Err(_) => parse_decimal(),
    }
}

/// Fold an aggregate `FILTER (WHERE p)` into an aggregate argument:
/// `arg` becomes `CASE WHEN p THEN arg END` (implicit ELSE NULL), so
/// rows the filter rejects (FALSE or NULL) contribute a NULL input,
/// which every aggregate that goes through this rewrite skips —
/// exactly PostgreSQL's FILTER semantics. `count(*)` filters use the
/// literal `1` as the argument (see [`filter_count_arg`]).
fn wrap_filter_arg(filter: &Option<Expr>, arg: Expr) -> Expr {
    match filter {
        None => arg,
        Some(cond) => {
            let ty = arg.ty();
            Expr::Case {
                operand: None,
                whens: vec![(cond.clone(), arg)],
                else_result: Some(Box::new(Expr::Literal(Value::Null))),
                ty,
            }
        }
    }
}

/// The filtered argument for `count(*) FILTER (WHERE p)`: counts the
/// non-NULL `1` s, i.e. exactly the rows passing the filter.
fn filter_count_arg(filter: &Option<Expr>) -> Expr {
    wrap_filter_arg(filter, Expr::Literal(Value::Long(1)))
}

impl<'a> ExprPlanner<'a> {
    fn plan(&mut self, ast: &AstExpr, allow_agg: bool) -> Result<Expr> {
        if self.depth >= super::pg_compat::MAX_EXPR_DEPTH {
            return Err(Error::Parse(format!(
                "expression nesting exceeds the maximum depth of {}",
                super::pg_compat::MAX_EXPR_DEPTH
            )));
        }
        self.depth += 1;
        let result = self.plan_inner(ast, allow_agg).map(fold_float_constants);
        self.depth -= 1;
        result
    }

    fn plan_inner(&mut self, ast: &AstExpr, allow_agg: bool) -> Result<Expr> {
        match ast {
            AstExpr::Nested(inner) => self.plan(inner, allow_agg),
            AstExpr::Value(v) => self.plan_literal(v),
            AstExpr::TypedString(ts) => self.plan_typed_string(ts),
            AstExpr::Identifier(ident) => self.plan_identifier(ident),
            AstExpr::CompoundIdentifier(parts) => {
                // `qualifier.col`: the qualifier is the penultimate part.
                if parts.len() < 2 {
                    return unsupported("empty compound identifier");
                }
                let qualifier = norm_ident(&parts[parts.len() - 2]);
                self.plan_column_ref(Some(&qualifier), &parts[parts.len() - 1])
            }
            AstExpr::UnaryOp { op, expr } => self.plan_unary(*op, expr, allow_agg),
            AstExpr::BinaryOp { left, op, right } => self.plan_binary(op, left, right, allow_agg),
            AstExpr::IsNull(expr) => {
                let inner = self.plan(expr, allow_agg)?;
                Ok(Expr::IsNull {
                    expr: Box::new(inner),
                    negated: false,
                })
            }
            AstExpr::IsNotNull(expr) => {
                let inner = self.plan(expr, allow_agg)?;
                Ok(Expr::IsNull {
                    expr: Box::new(inner),
                    negated: true,
                })
            }
            AstExpr::IsTrue(expr) => self.plan_is_bool(expr, allow_agg, true, true),
            AstExpr::IsNotTrue(expr) => self.plan_is_bool(expr, allow_agg, true, false),
            AstExpr::IsFalse(expr) => self.plan_is_bool(expr, allow_agg, false, true),
            AstExpr::IsNotFalse(expr) => self.plan_is_bool(expr, allow_agg, false, false),
            AstExpr::IsUnknown(expr) => {
                let inner = self.plan(expr, allow_agg)?;
                Ok(Expr::IsNull {
                    expr: Box::new(inner),
                    negated: false,
                })
            }
            AstExpr::IsNotUnknown(expr) => {
                let inner = self.plan(expr, allow_agg)?;
                Ok(Expr::IsNull {
                    expr: Box::new(inner),
                    negated: true,
                })
            }
            AstExpr::In {
                expr,
                target,
                negated,
                global,
            } => {
                if *global {
                    return unsupported("GLOBAL IN");
                }
                match target {
                    sast::InTarget::List(elems) => {
                        let left = self.plan(expr, allow_agg)?;
                        // Single-string interval-IN forms (see
                        // `bare_interval_in_literal`): the marked bare
                        // form for any left type, and an unmarked
                        // parenthesised single string operand only
                        // when the resolved left type is temporal.
                        // The decision uses the planned type, never text.
                        if elems.len() == 1 {
                            if let Some(lit) = bare_interval_in_literal(&elems[0], true) {
                                return lower_bare_interval_in(left, &lit, *negated);
                            }
                            if matches!(left.ty(), SqlType::Timestamp | SqlType::TimestampTz) {
                                if let Some(lit) = bare_interval_in_literal(&elems[0], false) {
                                    return lower_bare_interval_in(left, &lit, *negated);
                                }
                            }
                        }
                        let mut list = Vec::with_capacity(elems.len());
                        for e in elems {
                            let planned = self.plan(e, allow_agg)?;
                            let planned = coerce_text_literal(planned, left.ty())?;
                            if !comparable(left.ty(), planned.ty()) {
                                return type_error(format!(
                                    "IN list element of type {} is not comparable with {}",
                                    planned.ty(),
                                    left.ty()
                                ));
                            }
                            list.push(planned);
                        }
                        Ok(Expr::InList {
                            expr: Box::new(left),
                            list,
                            negated: *negated,
                        })
                    }
                    sast::InTarget::Subquery(subquery) => {
                        let left = self.plan(expr, allow_agg)?;
                        let qp = self.plan_subquery(subquery)?;
                        let tys = qp.output_types();
                        if tys.len() != 1 {
                            return type_error(format!(
                                "IN subquery must return exactly one column, got {}",
                                tys.len()
                            ));
                        }
                        if !comparable(left.ty(), tys[0]) {
                            return type_error(format!(
                                "IN subquery column of type {} is not comparable with {}",
                                tys[0],
                                left.ty()
                            ));
                        }
                        Ok(Expr::InSubquery {
                            expr: Box::new(left),
                            plan: Box::new(qp),
                            negated: *negated,
                        })
                    }
                    _ => unsupported("IN (table/unnest)"),
                }
            }
            AstExpr::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let value = self.plan(expr, allow_agg)?;
                let lo = self.plan(low, allow_agg)?;
                let lo = coerce_text_literal(lo, value.ty())?;
                let hi = self.plan(high, allow_agg)?;
                let hi = coerce_text_literal(hi, value.ty())?;
                if !comparable(value.ty(), lo.ty()) || !comparable(value.ty(), hi.ty()) {
                    return type_error("BETWEEN bounds must be comparable with the tested value");
                }
                Ok(Expr::Between {
                    expr: Box::new(value),
                    low: Box::new(lo),
                    high: Box::new(hi),
                    negated: *negated,
                })
            }
            AstExpr::Like {
                negated,
                any,
                expr,
                pattern,
                escape_char,
            } => self.plan_like(
                false,
                *negated,
                *any,
                escape_char.as_deref(),
                expr,
                pattern,
                allow_agg,
            ),
            AstExpr::ILike {
                negated,
                any,
                expr,
                pattern,
                escape_char,
            } => self.plan_like(
                true,
                *negated,
                *any,
                escape_char.as_deref(),
                expr,
                pattern,
                allow_agg,
            ),
            AstExpr::Cast {
                kind,
                expr,
                data_type,
                format,
            } => {
                if format.is_some() {
                    return unsupported("CAST ... FORMAT");
                }
                let _ = kind; // CAST and TRY_CAST share semantics here.
                let target = sql_type_from_data_type(data_type)?;
                let inner = self.plan(expr, allow_agg)?;
                // Untyped literals resolve to int4 in a bool cast
                // context in PG, so width checks skip literals.
                let is_literal = matches!(inner, Expr::Literal(_));
                validate_explicit_cast(inner.ty(), target, is_literal)?;
                // Temporal casts must follow pg_cast exactly:
                // time->date/timestamp(/tz), date->time/interval,
                // interval->date/timestamp(/tz), timestamp(/tz)->interval
                // are all refused with 42846.
                super::value::validate_temporal_cast(inner.ty(), target)?;
                Ok(Expr::Cast {
                    expr: Box::new(inner),
                    target,
                })
            }
            AstExpr::Array(array) => {
                // `ARRAY[expr,...]` constructor: plan elements,
                // unify to one element type, and evaluate through
                // the synthetic `__array_ctor` function (which casts
                // each element to the element type at runtime).
                let mut elems = Vec::with_capacity(array.elem.len());
                let mut tys: Vec<SqlType> = Vec::with_capacity(array.elem.len());
                for e in &array.elem {
                    let planned = self.plan(e, allow_agg)?;
                    tys.push(planned.ty());
                    elems.push(planned);
                }
                let elem_ty = if tys.is_empty() {
                    SqlType::Text
                } else {
                    unify_types(&tys)?
                };
                Ok(Expr::Function {
                    name: "__array_ctor".to_string(),
                    args: elems,
                    ty: SqlType::Array(array_oid_for(elem_ty)),
                })
            }
            AstExpr::Interval(_) => match super::pg_compat::interval_literal_full(ast) {
                Some(iv) => Ok(Expr::Literal(Value::Interval(iv))),
                None => unsupported(format!("interval literal {ast}")),
            },
            AstExpr::AtTimeZone {
                timestamp,
                time_zone,
                ..
            } => {
                let inner = self.plan(timestamp, allow_agg)?;
                let zone_expr = self.plan(time_zone, allow_agg)?;
                if !is_textish(zone_expr.ty()) {
                    return type_error(format!(
                        "AT TIME ZONE requires a text zone argument, got {}",
                        zone_expr.ty()
                    ));
                }
                let ty = match inner.ty() {
                    SqlType::TimestampTz => SqlType::Timestamp,
                    SqlType::Time => SqlType::Time,
                    SqlType::Timestamp | SqlType::Date => SqlType::TimestampTz,
                    SqlType::Text | SqlType::Null => SqlType::TimestampTz,
                    other => {
                        return type_error(format!(
                            "AT TIME ZONE requires a timestamp argument, got {other}"
                        ))
                    }
                };
                Ok(Expr::Function {
                    name: "__at_time_zone".to_string(),
                    args: vec![zone_expr, inner],
                    ty,
                })
            }
            AstExpr::Extract { field, expr, .. } => {
                let inner = self.plan(expr, allow_agg)?;
                if !is_timestampish(inner.ty()) && inner.ty() != SqlType::Interval {
                    return type_error(format!(
                        "EXTRACT requires a timestamp argument, got {}",
                        inner.ty()
                    ));
                }
                // PostgreSQL's full field×type matrix:
                // an unsupported unit is 0A000, not a silently computed
                // value and not a generic 42804 type error.
                let f = field.to_string().to_ascii_lowercase();
                super::value::validate_extract_unit(&f, inner.ty(), false)?;
                Ok(Expr::Extract {
                    field: f,
                    expr: Box::new(inner),
                })
            }
            AstExpr::Ceil { expr, field } => self.plan_ceil_floor("ceil", expr, field, allow_agg),
            AstExpr::Floor { expr, field } => self.plan_ceil_floor("floor", expr, field, allow_agg),
            AstExpr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => self.plan_case(
                operand.as_deref(),
                conditions,
                else_result.as_deref(),
                allow_agg,
            ),
            AstExpr::Function(f) => self.plan_function(f, allow_agg),
            AstExpr::IsDistinctFrom(left, right) => {
                self.plan_is_distinct(left, right, false, allow_agg)
            }
            AstExpr::IsNotDistinctFrom(left, right) => {
                self.plan_is_distinct(left, right, true, allow_agg)
            }
            AstExpr::Subquery(subquery) => {
                let qp = self.plan_subquery(subquery)?;
                let tys = qp.output_types();
                if tys.len() != 1 {
                    return type_error(format!(
                        "scalar subquery must return exactly one column, got {}",
                        tys.len()
                    ));
                }
                Ok(Expr::ScalarSubquery {
                    plan: Box::new(qp),
                    ty: tys[0],
                })
            }
            AstExpr::Exists { subquery, negated } => {
                let qp = self.plan_subquery(subquery)?;
                Ok(Expr::Exists {
                    plan: Box::new(qp),
                    negated: *negated,
                })
            }
            AstExpr::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                let text = self.plan(expr, allow_agg)?;
                if !is_textish(text.ty()) {
                    return type_error(format!(
                        "substring requires a text argument, got {}",
                        text.ty()
                    ));
                }
                let mut args = vec![text];
                match substring_from {
                    Some(from) => {
                        let planned = self.plan(from, allow_agg)?;
                        if !planned.ty().is_integer() && planned.ty() != SqlType::Null {
                            return type_error("substring start must be a long");
                        }
                        args.push(planned);
                    }
                    None => args.push(Expr::Literal(Value::Long(1))),
                }
                if let Some(for_expr) = substring_for {
                    let planned = self.plan(for_expr, allow_agg)?;
                    if !planned.ty().is_integer() && planned.ty() != SqlType::Null {
                        return type_error("substring length must be a long");
                    }
                    args.push(planned);
                }
                Ok(Expr::Function {
                    name: "substring".to_string(),
                    args,
                    ty: SqlType::Text,
                })
            }
            AstExpr::Trim {
                trim_where,
                trim_what,
                expr,
                trim_characters,
            } => {
                let text = self.plan(expr, allow_agg)?;
                if !is_textish(text.ty()) {
                    return type_error(format!("trim requires a text argument, got {}", text.ty()));
                }
                let chars_ast = trim_what
                    .as_deref()
                    .or_else(|| trim_characters.as_ref().and_then(|v| v.first()));
                let name = match trim_where {
                    Some(sast::TrimWhereField::Leading) => "ltrim",
                    Some(sast::TrimWhereField::Trailing) => "rtrim",
                    _ => "trim",
                };
                let mut args = vec![text];
                if let Some(chars) = chars_ast {
                    let planned = self.plan(chars, allow_agg)?;
                    if !is_textish(planned.ty()) {
                        return type_error("trim characters must be text");
                    }
                    args.push(planned);
                }
                Ok(Expr::Function {
                    name: name.to_string(),
                    args,
                    ty: SqlType::Text,
                })
            }
            AstExpr::Position { expr, r#in } => {
                // POSITION(needle IN haystack) == strpos(haystack, needle).
                let needle = self.plan(expr, allow_agg)?;
                let haystack = self.plan(r#in, allow_agg)?;
                if !is_textish(needle.ty()) || !is_textish(haystack.ty()) {
                    return type_error("POSITION requires text arguments");
                }
                Ok(Expr::Function {
                    name: "strpos".to_string(),
                    args: vec![haystack, needle],
                    // PG `strpos` returns `integer`.
                    ty: SqlType::Int,
                })
            }
            AstExpr::Overlay {
                expr,
                overlay_what,
                overlay_from,
                overlay_for,
            } => {
                let mut args = vec![
                    self.plan(expr, allow_agg)?,
                    self.plan(overlay_what, allow_agg)?,
                    self.plan(overlay_from, allow_agg)?,
                ];
                if let Some(count) = overlay_for {
                    args.push(self.plan(count, allow_agg)?);
                }
                Ok(Expr::Function {
                    name: "overlay".to_string(),
                    args,
                    ty: SqlType::Text,
                })
            }
            AstExpr::SimilarTo {
                negated,
                expr,
                pattern,
                escape_char,
            } => {
                let mut args = vec![self.plan(expr, allow_agg)?, self.plan(pattern, allow_agg)?];
                if let Some(esc) = escape_char {
                    args.push(self.plan(esc, allow_agg)?);
                }
                Ok(Expr::Function {
                    name: if *negated {
                        "not_similar_to"
                    } else {
                        "similar_to"
                    }
                    .to_string(),
                    args,
                    ty: SqlType::Bool,
                })
            }
            AstExpr::AnyOp {
                left,
                compare_op,
                right,
                ..
            } => self.plan_any_all(left, compare_op.clone(), right, false, allow_agg),
            AstExpr::AllOp {
                left,
                compare_op,
                right,
            } => self.plan_any_all(left, compare_op.clone(), right, true, allow_agg),
            AstExpr::CompoundFieldAccess { root, access_chain } => {
                // Array subscript `arr[1]` (1-based) on an
                // array-text value: catalog key vectors
                // (`conkey[1]`, `indkey[1]`, `indoption[i]`) reach
                // here through the pg_compat catalog-rewrite
                // exemption (constraints4 F7/F8). Lower to the
                // internal `__array_subscript` scalar; every other
                // field-access shape keeps the Unsupported error.
                if access_chain.len() == 1 {
                    if let sast::AccessExpr::Subscript(sast::Subscript::Index { index }) =
                        &access_chain[0]
                    {
                        let base = self.plan(root, allow_agg)?;
                        // Only catalog key-vector columns execute
                        // for real; every other subscript keeps the
                        // Unsupported error (ordinary `x[1]` queries).
                        let is_key_vector = matches!(
                            &base,
                            Expr::Column { name, .. }
                                if matches!(
                                    name.to_ascii_lowercase().as_str(),
                                    "conkey"
                                        | "indkey"
                                        | "indoption"
                                        | "i_indoption"
                                        | "indclass"
                                        | "indcollation"
                                )
                        );
                        if !is_key_vector {
                            return unsupported("field access / subscript expression");
                        }
                        let idx = self.plan(index, allow_agg)?;
                        return Ok(Expr::Function {
                            name: "__array_subscript".to_string(),
                            args: vec![base, idx],
                            ty: SqlType::Long,
                        });
                    }
                }
                unsupported("field access / subscript expression")
            }
            other => unsupported(format!("expression: {other}")),
        }
    }

    fn plan_literal(&mut self, value: &sast::Value) -> Result<Expr> {
        // Stringy literals first (into_string covers every quote style).
        if let Some(text) = value.clone().into_string() {
            return Ok(Expr::Literal(Value::Text(text)));
        }
        match value {
            sast::Value::Number(text, _) => Ok(Expr::Literal(number_literal(text)?)),
            sast::Value::Boolean(b) => Ok(Expr::Literal(Value::Bool(*b))),
            sast::Value::Null => Ok(Expr::Literal(Value::Null)),
            sast::Value::Placeholder(_) => unsupported("parameter placeholders (?)"),
            other => unsupported(format!("literal: {other}")),
        }
    }

    fn plan_typed_string(&mut self, ts: &sast::TypedString) -> Result<Expr> {
        let text = ts
            .value
            .clone()
            .into_string()
            .ok_or_else(|| Error::Unsupported("typed string literal without text".into()))?;
        let target = sql_type_from_data_type(&ts.data_type)?;
        if target == SqlType::Timestamp {
            let ns = parse_timestamp_ns(&text)?;
            return Ok(Expr::Literal(Value::Timestamp(ns)));
        }
        if target == SqlType::Date {
            let ns = parse_date_ns(&text)?;
            return Ok(Expr::Literal(Value::Date(ns)));
        }
        if target == SqlType::TimestampTz {
            let ns = parse_timestamptz_ns(&text, super::tz::current_zone())?;
            return Ok(Expr::Literal(Value::TimestampTz(ns)));
        }
        if target == SqlType::Time {
            let ns = parse_time_ns(&text)?;
            return Ok(Expr::Literal(Value::Time(ns)));
        }
        Ok(Expr::Cast {
            expr: Box::new(Expr::Literal(Value::Text(text))),
            target,
        })
    }

    fn plan_identifier(&mut self, ident: &sast::Ident) -> Result<Expr> {
        self.plan_column_ref(None, ident)
    }

    /// Resolve a (possibly qualified) column reference: output aliases
    /// (bare names in alias mode), then this query's columns, then —
    /// for correlated subqueries — an `Unsupported` error, else
    /// `UnknownColumn`.
    fn plan_column_ref(&mut self, qualifier: Option<&str>, ident: &sast::Ident) -> Result<Expr> {
        let name = norm_ident(ident);
        if qualifier.is_none() && self.alias_mode {
            if let Some(expr) = self.aliases.get(&name) {
                return Ok(expr.clone());
            }
            if ident.quote_style.is_none() {
                if let Some((_, expr)) = self
                    .aliases
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(&name))
                {
                    return Ok(expr.clone());
                }
            }
        }
        match resolve_combined(self.columns, qualifier, ident)? {
            Some(idx) => Ok(Expr::Column {
                idx,
                name: self.columns[idx].name.clone(),
                ty: self.columns[idx].ty,
            }),
            None => {
                if outer_has(&self.ctx.outer, qualifier, ident) {
                    unsupported("correlated subqueries")
                } else {
                    Err(Error::UnknownColumn(name))
                }
            }
        }
    }

    /// Plan a nested query with this query's columns as the outer scope
    /// (correlated references are rejected during planning).
    fn plan_subquery(&mut self, query: &sast::Query) -> Result<QueryPlan> {
        let inner_ctx = self.ctx.with_outer(self.columns);
        plan_query(self.engine, query, &inner_ctx)
    }

    /// Plan `left <compare_op> ANY/ALL(right)` for every comparison
    /// operator. Literal-array right sides were already folded to
    /// OR/AND/IN trees by pg_compat; here the right side is either a
    /// subquery (materialised once by the executor) or an
    /// array-valued expression (evaluated through the
    /// `pg_any_all_array` scalar, which parses the array-as-text
    /// representation array columns/constructors produce).
    fn plan_any_all(
        &mut self,
        left_ast: &AstExpr,
        compare_op: sast::BinaryOperator,
        right_ast: &AstExpr,
        all: bool,
        allow_agg: bool,
    ) -> Result<Expr> {
        let (op, op_text): (BinaryOp, &'static str) = match compare_op {
            sast::BinaryOperator::Eq => (BinaryOp::Eq, "="),
            sast::BinaryOperator::NotEq => (BinaryOp::NotEq, "<>"),
            sast::BinaryOperator::Lt => (BinaryOp::Lt, "<"),
            sast::BinaryOperator::LtEq => (BinaryOp::LtEq, "<="),
            sast::BinaryOperator::Gt => (BinaryOp::Gt, ">"),
            sast::BinaryOperator::GtEq => (BinaryOp::GtEq, ">="),
            other => return unsupported(format!("ANY/ALL with operator {other:?}")),
        };
        let left = self.plan(left_ast, allow_agg)?;
        fn unwrap_subquery(e: &AstExpr) -> Option<&sast::Query> {
            match e {
                AstExpr::Subquery(q) => Some(q),
                AstExpr::Nested(inner) => unwrap_subquery(inner),
                _ => None,
            }
        }
        if let Some(subquery) = unwrap_subquery(right_ast) {
            let qp = self.plan_subquery(subquery)?;
            let tys = qp.output_types();
            if tys.len() != 1 {
                return type_error(format!(
                    "ANY/ALL subquery must return exactly one column, got {}",
                    tys.len()
                ));
            }
            if !comparable(left.ty(), tys[0]) && !is_textish(tys[0]) && tys[0] != SqlType::Null {
                return type_error(format!(
                    "ANY/ALL subquery column of type {} is not comparable with {}",
                    tys[0],
                    left.ty()
                ));
            }
            return Ok(Expr::AnyAllSubquery {
                expr: Box::new(left),
                op,
                all,
                plan: Box::new(qp),
                elem_ty: tys[0],
            });
        }
        let r = self.plan(right_ast, allow_agg)?;
        if is_textish(r.ty()) || comparable(left.ty(), r.ty()) {
            if !all && op == BinaryOp::Eq {
                // Legacy fast path (catalog stubs).
                return Ok(Expr::Function {
                    name: "pg_any_array_eq".to_string(),
                    args: vec![left, r],
                    ty: SqlType::Bool,
                });
            }
            Ok(Expr::Function {
                name: "pg_any_all_array".to_string(),
                args: vec![
                    left,
                    r,
                    Expr::Literal(Value::Text(op_text.to_string())),
                    Expr::Literal(Value::Long(if all { 1 } else { 0 })),
                ],
                ty: SqlType::Bool,
            })
        } else {
            unsupported(format!("expression: {op_text} ANY/ALL(...)"))
        }
    }

    fn plan_is_distinct(
        &mut self,
        left_ast: &AstExpr,
        right_ast: &AstExpr,
        negated: bool,
        allow_agg: bool,
    ) -> Result<Expr> {
        let left = self.plan(left_ast, allow_agg)?;
        let right = self.plan(right_ast, allow_agg)?;
        let (left, right) = coerce_comparison_pair(left, right)?;
        if !comparable(left.ty(), right.ty()) {
            return type_error(format!(
                "cannot compare {} with {} for IS DISTINCT FROM",
                left.ty(),
                right.ty()
            ));
        }
        Ok(Expr::IsDistinctFrom {
            left: Box::new(left),
            right: Box::new(right),
            negated,
        })
    }

    fn plan_unary(
        &mut self,
        op: sast::UnaryOperator,
        expr: &AstExpr,
        allow_agg: bool,
    ) -> Result<Expr> {
        let inner = self.plan(expr, allow_agg)?;
        let (mapped, ty) = match op {
            sast::UnaryOperator::Minus => {
                if inner.ty() == SqlType::Interval {
                    return Ok(Expr::Unary {
                        op: UnaryOp::Minus,
                        expr: Box::new(inner),
                        ty: SqlType::Interval,
                    });
                }
                require_numeric(inner.ty(), "unary -")?;
                // PG promotes smallint/integer operands to integer
                // for unary minus (so `-x` of the smallest smallint
                // value is 32768, not an overflow).
                let ty = match inner.ty() {
                    SqlType::Short | SqlType::Int => SqlType::Int,
                    t => t,
                };
                (UnaryOp::Minus, ty)
            }
            sast::UnaryOperator::Plus => {
                if inner.ty() == SqlType::Interval {
                    return Ok(Expr::Unary {
                        op: UnaryOp::Plus,
                        expr: Box::new(inner),
                        ty: SqlType::Interval,
                    });
                }
                require_numeric(inner.ty(), "unary +")?;
                (UnaryOp::Plus, inner.ty())
            }
            sast::UnaryOperator::Not | sast::UnaryOperator::BangNot => {
                require_bool(inner.ty(), "NOT")?;
                (UnaryOp::Not, SqlType::Bool)
            }
            other => return unsupported(format!("unary operator {other}")),
        };
        Ok(Expr::Unary {
            op: mapped,
            expr: Box::new(inner),
            ty,
        })
    }

    /// Plan a flat AND/OR chain iteratively (Finding 8): operands
    /// along the left spine are collected without recursion and each
    /// is planned at the same depth, so a chain of hundreds of
    /// predicates neither overflows the stack nor counts against
    /// the nesting-depth limit. The rebuilt tree keeps the usual
    /// left-leaning shape (evaluators flatten it the same way).
    fn plan_and_or(
        &mut self,
        is_and: bool,
        left_ast: &AstExpr,
        right_ast: &AstExpr,
        allow_agg: bool,
    ) -> Result<Expr> {
        let mapped = if is_and { BinaryOp::And } else { BinaryOp::Or };
        let same = |op: &sast::BinaryOperator| {
            (is_and && matches!(op, sast::BinaryOperator::And))
                || (!is_and && matches!(op, sast::BinaryOperator::Or))
        };
        let mut operands: Vec<&AstExpr> = Vec::new();
        let mut cur = left_ast;
        loop {
            match cur {
                AstExpr::BinaryOp { left, op, right } if same(op) => {
                    operands.push(right.as_ref());
                    cur = left.as_ref();
                }
                AstExpr::Nested(inner) => match inner.as_ref() {
                    AstExpr::BinaryOp { op, .. } if same(op) => {
                        cur = inner.as_ref();
                    }
                    _ => break,
                },
                _ => break,
            }
        }
        operands.push(cur);
        operands.reverse();
        operands.push(right_ast);
        let mut iter = operands.into_iter();
        let Some(first) = iter.next() else {
            return unsupported("empty AND/OR chain");
        };
        let mut acc = self.plan(first, allow_agg)?;
        require_bool(acc.ty(), "AND/OR")?;
        for operand in iter {
            let planned = self.plan(operand, allow_agg)?;
            require_bool(planned.ty(), "AND/OR")?;
            acc = Expr::Binary {
                op: mapped,
                left: Box::new(acc),
                right: Box::new(planned),
                ty: SqlType::Bool,
            };
        }
        Ok(acc)
    }

    /// Compare two row constructors (`ROW(a,b)` or `(a,b)`) with
    /// PostgreSQL semantics. Expanded into scalar comparisons with
    /// three-valued logic so NULLs behave exactly like the equivalent
    /// AND/OR expression, e.g. `(a,b) < (c,d)` becomes
    /// `a<c OR (a=c AND b<d)`, and `<>` becomes `NOT (a=c AND b=d)`.
    fn plan_row_comparison(
        &mut self,
        op: &sast::BinaryOperator,
        left_ast: &AstExpr,
        right_ast: &AstExpr,
        allow_agg: bool,
    ) -> Result<Option<Expr>> {
        fn row_items(ast: &AstExpr) -> Option<Vec<&AstExpr>> {
            match ast {
                AstExpr::Tuple(items) => Some(items.iter().collect()),
                AstExpr::Function(f) if f.name.to_string().eq_ignore_ascii_case("row") => {
                    match &f.args {
                        sast::FunctionArguments::List(list) => Some(
                            list.args
                                .iter()
                                .filter_map(|a| match a {
                                    sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => {
                                        Some(e)
                                    }
                                    _ => None,
                                })
                                .collect(),
                        ),
                        _ => None,
                    }
                }
                _ => None,
            }
        }
        let (Some(l), Some(r)) = (row_items(left_ast), row_items(right_ast)) else {
            return Ok(None);
        };
        if l.len() != r.len() {
            return type_error(format!(
                "cannot compare rows of different lengths ({} vs {})",
                l.len(),
                r.len()
            ));
        }
        if l.is_empty() {
            return Err(Error::Unsupported("empty ROW comparison".into()));
        }
        let op_kind = match op {
            sast::BinaryOperator::Eq => BinaryOp::Eq,
            sast::BinaryOperator::NotEq => BinaryOp::NotEq,
            sast::BinaryOperator::Lt => BinaryOp::Lt,
            sast::BinaryOperator::LtEq => BinaryOp::LtEq,
            sast::BinaryOperator::Gt => BinaryOp::Gt,
            sast::BinaryOperator::GtEq => BinaryOp::GtEq,
            _ => return Ok(None),
        };
        let mut pairs = Vec::with_capacity(l.len());
        for (a, b) in l.iter().zip(r.iter()) {
            let left = self.plan(a, allow_agg)?;
            let right = self.plan(b, allow_agg)?;
            if !comparable(left.ty(), right.ty()) {
                return type_error(format!(
                    "cannot compare {} with {} in ROW",
                    left.ty(),
                    right.ty()
                ));
            }
            pairs.push((left, right));
        }
        let cmp = |l: Expr, r: Expr, op: BinaryOp| Expr::Binary {
            op,
            left: Box::new(l),
            right: Box::new(r),
            ty: SqlType::Bool,
        };
        let and = |a: Expr, b: Expr| Expr::Binary {
            op: BinaryOp::And,
            left: Box::new(a),
            right: Box::new(b),
            ty: SqlType::Bool,
        };
        let or = |a: Expr, b: Expr| Expr::Binary {
            op: BinaryOp::Or,
            left: Box::new(a),
            right: Box::new(b),
            ty: SqlType::Bool,
        };
        let result = if op_kind == BinaryOp::Eq || op_kind == BinaryOp::NotEq {
            let mut acc = cmp(pairs[0].0.clone(), pairs[0].1.clone(), BinaryOp::Eq);
            for (a, b) in pairs.iter().skip(1) {
                acc = and(acc, cmp(a.clone(), b.clone(), BinaryOp::Eq));
            }
            if op_kind == BinaryOp::NotEq {
                Expr::Unary {
                    op: UnaryOp::Not,
                    expr: Box::new(acc),
                    ty: SqlType::Bool,
                }
            } else {
                acc
            }
        } else {
            // Lexicographic: earlier equal fields defer to later ones.
            // PostgreSQL compares the first field *strictly* for <= / >=:
            // `a <= c` is `(a < c) OR (a = c AND b <= d)`. Using the
            // non-strict operator on the first pair would decide the whole
            // comparison as soon as the leading fields are equal.
            let first_op = match op_kind {
                BinaryOp::LtEq => BinaryOp::Lt,
                BinaryOp::GtEq => BinaryOp::Gt,
                other => other,
            };
            let mut acc = cmp(pairs[0].0.clone(), pairs[0].1.clone(), first_op);
            let mut prefix = cmp(pairs[0].0.clone(), pairs[0].1.clone(), BinaryOp::Eq);
            for (a, b) in pairs.iter().skip(1) {
                let tail = and(prefix.clone(), cmp(a.clone(), b.clone(), op_kind));
                acc = or(acc, tail);
                prefix = and(prefix, cmp(a.clone(), b.clone(), BinaryOp::Eq));
            }
            acc
        };
        Ok(Some(result))
    }

    fn plan_binary(
        &mut self,
        op: &sast::BinaryOperator,
        left_ast: &AstExpr,
        right_ast: &AstExpr,
        allow_agg: bool,
    ) -> Result<Expr> {
        use sast::BinaryOperator as B;
        if matches!(op, B::And | B::Or) {
            let is_and = matches!(op, B::And);
            return self.plan_and_or(is_and, left_ast, right_ast, allow_agg);
        }
        if let Some(row) = self.plan_row_comparison(op, left_ast, right_ast, allow_agg)? {
            return Ok(row);
        }
        // PostgreSQL regex / LIKE operator spellings (also produced for
        // `OPERATOR(pg_catalog.~)` etc. by sqlparser's PG custom-operator
        // parsing): lower directly to scalar functions / LIKE planning.
        {
            // `OPERATOR(pg_catalog.~)` parses as PGCustomBinaryOperator;
            // its Display form is `OPERATOR(pg_catalog.~)`, so unwrap the
            // OPERATOR(...) wrapper before stripping the qualifier.
            let op_str = op.to_string();
            let op_trim = op_str.trim();
            let op_inner = op_trim
                .strip_prefix("OPERATOR(")
                .map(|s| s.trim_end_matches(')').trim())
                .unwrap_or(op_trim);
            // Strip a schema qualifier (`pg_catalog.~` from OPERATOR(...)).
            let op_key = op_inner.rsplit('.').next().unwrap_or(op_inner).trim();
            let regex_name = match op_key {
                "~" => Some("regex_match"),
                "~*" => Some("regex_match_ci"),
                "!~" => Some("regex_not_match"),
                "!~*" => Some("regex_not_match_ci"),
                _ => None,
            };
            if let Some(fname) = regex_name {
                let left = self.plan(left_ast, allow_agg)?;
                let right = self.plan(right_ast, allow_agg)?;
                if !is_textish(left.ty()) || !is_textish(right.ty()) {
                    return type_error(format!(
                        "regex operator {op_key} requires text operands, got {} and {}",
                        left.ty(),
                        right.ty()
                    ));
                }
                return Ok(Expr::Function {
                    name: fname.to_string(),
                    args: vec![left, right],
                    ty: SqlType::Bool,
                });
            }
            let like_spec = match op_key {
                "~~" => Some((false, false)),
                "~~*" => Some((true, false)),
                "!~~" => Some((false, true)),
                "!~~*" => Some((true, true)),
                _ => None,
            };
            if let Some((ci, neg)) = like_spec {
                return self.plan_like(ci, neg, false, None, left_ast, right_ast, allow_agg);
            }
            // jsonb existence (`?`/`?|`/`?&`, rewritten by the
            // pre-parse rewrite to OPERATOR(pg_catalog.?) /
            // sentinels @@@ (any) and @@@@ (all) that sqlparser
            // tokenises), containment (`@>`/`<@`) and path
            // (`#>`/`#>>`) operators.
            let json_op = match op_key {
                "?" => Some("__json_exists"),
                "?|" | "@@@" => Some("__json_exists_any"),
                "?&" | "@@@@" => Some("__json_exists_all"),
                "@>" => Some("__json_contains"),
                "<@" => Some("__json_contains"),
                "#>" => Some("__json_get_path"),
                "#>>" => Some("__json_get_path_text"),
                _ => None,
            };
            if let Some(fname) = json_op {
                let left = self.plan(left_ast, allow_agg)?;
                // PostgreSQL defines these operators only for jsonb;
                // the plain `json` type has no such operators (42883).
                if left.ty() == SqlType::Json {
                    let display = match op_key {
                        "@@@" => "?|",
                        "@@@@" => "?&",
                        other => other,
                    };
                    return Err(Error::TypeError(format!(
                        "operator does not exist: {display} json"
                    )));
                }
                let right = self.plan(right_ast, allow_agg)?;
                let swap = op_key == "<@";
                let ty = match fname {
                    "__json_get_path" => SqlType::Json,
                    "__json_get_path_text" => SqlType::Text,
                    _ => SqlType::Bool,
                };
                return Ok(Expr::Function {
                    name: fname.to_string(),
                    args: if swap {
                        vec![right, left]
                    } else {
                        vec![left, right]
                    },
                    ty,
                });
            }
        }
        let mapped = match op {
            B::Plus => BinaryOp::Plus,
            B::Minus => BinaryOp::Minus,
            B::Multiply => BinaryOp::Multiply,
            B::Divide => BinaryOp::Divide,
            B::Modulo => BinaryOp::Modulo,
            B::StringConcat => BinaryOp::StringConcat,
            B::Eq => BinaryOp::Eq,
            B::NotEq => BinaryOp::NotEq,
            B::Lt => BinaryOp::Lt,
            B::LtEq => BinaryOp::LtEq,
            B::Gt => BinaryOp::Gt,
            B::GtEq => BinaryOp::GtEq,
            B::And => BinaryOp::And,
            B::Or => BinaryOp::Or,
            // Integer bitwise ops (pgjdbc getIndexInfo reads
            // `indoption[i] & 1` for ASC_OR_DESC): internal scalars.
            B::BitwiseAnd | B::BitwiseOr => {
                let left = self.plan(left_ast, allow_agg)?;
                let right = self.plan(right_ast, allow_agg)?;
                for (side, ty) in [("left", left.ty()), ("right", right.ty())] {
                    if !matches!(
                        ty,
                        SqlType::Short | SqlType::Int | SqlType::Long | SqlType::Null
                    ) {
                        return type_error(format!(
                            "bitwise operator requires integer operands ({side} is {ty})"
                        ));
                    }
                }
                return Ok(Expr::Function {
                    name: if matches!(op, B::BitwiseAnd) {
                        "__bitwise_and"
                    } else {
                        "__bitwise_or"
                    }
                    .to_string(),
                    args: vec![left, right],
                    ty: SqlType::Long,
                });
            }
            // `a ^ b`: PGExp in the Postgres dialect, BitwiseXor in the
            // generic dialect — either way it means exponentiation here.
            B::PGExp | B::BitwiseXor => {
                // Map `a ^ b` onto the `power` scalar function.
                let left = self.plan(left_ast, allow_agg)?;
                let right = self.plan(right_ast, allow_agg)?;
                require_numeric(left.ty(), "power")?;
                require_numeric(right.ty(), "power")?;
                return Ok(Expr::Function {
                    name: "power".to_string(),
                    args: vec![left, right],
                    ty: SqlType::Float,
                });
            }
            // JSON extraction: `json -> key` returns json, `->>` returns
            // text. The right operand may be a string key or an integer
            // array index; the evaluator picks the right path step.
            B::Arrow | B::LongArrow => {
                let is_text = *op == B::LongArrow;
                let left = self.plan(left_ast, allow_agg)?;
                let right = self.plan(right_ast, allow_agg)?;
                return Ok(Expr::Function {
                    name: if is_text {
                        "__json_get_text".to_string()
                    } else {
                        "__json_get".to_string()
                    },
                    args: vec![left, right],
                    ty: if is_text {
                        SqlType::Text
                    } else {
                        SqlType::Json
                    },
                });
            }
            other => return unsupported(format!("binary operator {other}")),
        };
        // INTERVAL literals have a real expression type now. The old
        // nanosecond-LONG fold is kept for the proven fast path
        // (plain TIMESTAMP ± fixed-length interval, where partition
        // pruning and the typed kernels expect a Long operand);
        // everything else (calendar months, TIMESTAMPTZ/DATE/TIME
        // operands, interval op interval) plans generically through
        // `arith_result` and the scalar evaluator.
        if matches!(mapped, BinaryOp::Plus | BinaryOp::Minus) {
            let left_full = super::pg_compat::interval_literal_full(left_ast);
            let right_full = super::pg_compat::interval_literal_full(right_ast);
            let left_ns = super::pg_compat::interval_literal_ns(left_ast);
            let right_ns = super::pg_compat::interval_literal_ns(right_ast);
            let fixed_ns = match (left_ns, right_ns) {
                (Some(ns), None) if left_full.is_none_or(|iv| iv.months == 0) => Some(ns),
                (None, Some(ns)) if right_full.is_none_or(|iv| iv.months == 0) => Some(ns),
                _ => None,
            };
            if let Some(ns) = fixed_ns {
                let interval_on_left = left_full.is_some();
                let other = if interval_on_left {
                    self.plan(right_ast, allow_agg)?
                } else {
                    self.plan(left_ast, allow_agg)?
                };
                if other.ty() == SqlType::Timestamp
                    && !(interval_on_left && mapped == BinaryOp::Minus)
                {
                    let folded = Expr::Literal(Value::Long(ns));
                    let (left, right) = if interval_on_left {
                        (folded, other)
                    } else {
                        (other, folded)
                    };
                    return Ok(Expr::Binary {
                        op: mapped,
                        left: Box::new(left),
                        right: Box::new(right),
                        ty: SqlType::Timestamp,
                    });
                }
                if other.ty() == SqlType::Timestamp && interval_on_left {
                    return type_error("operator is not defined for interval and timestamp");
                }
                // Non-timestamp calendar operand: fall through to the
                // generic interval-typed planning below.
            }
        }
        let left = self.plan(left_ast, allow_agg)?;
        let right = self.plan(right_ast, allow_agg)?;
        // Unknown-typed text literals coerce to the other side's
        // numeric/bool type (psql passes oids as quoted literals).
        let (left, right) = if matches!(
            mapped,
            BinaryOp::Eq
                | BinaryOp::NotEq
                | BinaryOp::Lt
                | BinaryOp::LtEq
                | BinaryOp::Gt
                | BinaryOp::GtEq
        ) {
            coerce_comparison_pair(left, right)?
        } else {
            (left, right)
        };
        // H5: `||` with an array operand is array concatenation /
        // append / prepend in PostgreSQL, not text concatenation.
        if mapped == BinaryOp::StringConcat {
            if let Some(array_expr) = plan_array_concat_op(left.clone(), right.clone())? {
                return Ok(array_expr);
            }
        }
        // N5: the general `fold_float_constants` pass (applied by
        // `plan` after this node is built) folds constant numeric
        // operands of float/real operators to float8.
        let ty = match mapped {
            BinaryOp::And | BinaryOp::Or => {
                require_bool(left.ty(), "AND/OR")?;
                require_bool(right.ty(), "AND/OR")?;
                SqlType::Bool
            }
            BinaryOp::Eq
            | BinaryOp::NotEq
            | BinaryOp::Lt
            | BinaryOp::LtEq
            | BinaryOp::Gt
            | BinaryOp::GtEq => {
                if !comparable(left.ty(), right.ty()) {
                    return type_error(format!("cannot compare {} with {}", left.ty(), right.ty()));
                }
                SqlType::Bool
            }
            BinaryOp::StringConcat => SqlType::Text,
            _ => arith_result(mapped, left.ty(), right.ty())?,
        };
        Ok(Expr::Binary {
            op: mapped,
            left: Box::new(left),
            right: Box::new(right),
            ty,
        })
    }

    /// `e IS [NOT] TRUE/FALSE` lowered to null-safe boolean algebra:
    /// `IS TRUE` is `(e IS NOT NULL) AND (e = TRUE)`, etc.
    fn plan_is_bool(
        &mut self,
        ast: &AstExpr,
        allow_agg: bool,
        target: bool,
        positive: bool,
    ) -> Result<Expr> {
        let inner = self.plan(ast, allow_agg)?;
        require_bool(inner.ty(), "IS TRUE/FALSE")?;
        let not_null = Expr::IsNull {
            expr: Box::new(inner.clone()),
            negated: true,
        };
        let eq = Expr::Binary {
            op: BinaryOp::Eq,
            left: Box::new(inner),
            right: Box::new(Expr::Literal(Value::Bool(target))),
            ty: SqlType::Bool,
        };
        let both = Expr::Binary {
            op: BinaryOp::And,
            left: Box::new(not_null),
            right: Box::new(eq),
            ty: SqlType::Bool,
        };
        if positive {
            Ok(both)
        } else {
            Ok(Expr::Unary {
                op: UnaryOp::Not,
                expr: Box::new(both),
                ty: SqlType::Bool,
            })
        }
    }

    fn plan_like(
        &mut self,
        case_insensitive: bool,
        negated: bool,
        any: bool,
        escape_ast: Option<&AstExpr>,
        expr_ast: &AstExpr,
        pattern_ast: &AstExpr,
        allow_agg: bool,
    ) -> Result<Expr> {
        if any {
            return unsupported("LIKE ANY");
        }
        let value = self.plan(expr_ast, allow_agg)?;
        let pattern = self.plan(pattern_ast, allow_agg)?;
        if !is_textish(value.ty()) {
            return type_error(format!("LIKE requires a text operand, got {}", value.ty()));
        }
        if !is_textish(pattern.ty()) {
            return type_error(format!("LIKE pattern must be text, got {}", pattern.ty()));
        }
        if let Some(escape) = escape_ast {
            // ESCAPE is lowered to a scalar function so the existing
            // evaluator need not change (shared exec code).
            let esc = self.plan(escape, allow_agg)?;
            if !is_textish(esc.ty()) && esc.ty() != SqlType::Null {
                return type_error("LIKE ESCAPE must be a single-character text value");
            }
            let name = if case_insensitive {
                "ilike_escape"
            } else {
                "like_escape"
            }
            .to_string();
            let matched = Expr::Function {
                name,
                args: vec![value, pattern, esc],
                ty: SqlType::Bool,
            };
            return Ok(if negated {
                Expr::Unary {
                    op: UnaryOp::Not,
                    expr: Box::new(matched),
                    ty: SqlType::Bool,
                }
            } else {
                matched
            });
        }
        Ok(Expr::Like {
            expr: Box::new(value),
            pattern: Box::new(pattern),
            negated,
            case_insensitive,
        })
    }

    fn plan_ceil_floor(
        &mut self,
        name: &str,
        expr_ast: &AstExpr,
        field: &sast::CeilFloorKind,
        allow_agg: bool,
    ) -> Result<Expr> {
        match field {
            // `floor(x, 0)` scale form is just `floor(x)`; other scales
            // are not supported.
            sast::CeilFloorKind::Scale(v) => {
                let scale_zero = matches!(&v.value, sast::Value::Number(n, _) if n == "0");
                if !scale_zero {
                    return unsupported(format!("{name} scale argument"));
                }
            }
            // A plain `floor(x)` call arrives as DateTimeField(NoDateTime).
            sast::CeilFloorKind::DateTimeField(sast::DateTimeField::NoDateTime) => {}
            sast::CeilFloorKind::DateTimeField(_) => {
                return unsupported(format!("{name}(... TO ...) datetime form"))
            }
        }
        let arg = self.plan(expr_ast, allow_agg)?;
        require_numeric(arg.ty(), name)?;
        let ty = match arg.ty() {
            // N5: decimal literals are numeric; PG's floor/ceil(numeric)
            // return numeric and the runtime keeps the exact value.
            SqlType::Numeric(_) => SqlType::Numeric(NUMERIC_UNCONSTRAINED),
            // PG: floor/ceil(int|real|float) return float8.
            _ => SqlType::Float,
        };
        Ok(Expr::Function {
            name: name.to_string(),
            args: vec![arg],
            ty,
        })
    }

    fn plan_case(
        &mut self,
        operand_ast: Option<&AstExpr>,
        conditions: &[sast::CaseWhen],
        else_ast: Option<&AstExpr>,
        allow_agg: bool,
    ) -> Result<Expr> {
        let operand = match operand_ast {
            Some(ast) => Some(Box::new(self.plan(ast, allow_agg)?)),
            None => None,
        };
        let mut whens = Vec::with_capacity(conditions.len());
        let mut result_tys = Vec::new();
        for when in conditions {
            let cond = self.plan(&when.condition, allow_agg)?;
            let cond = match &operand {
                Some(op) => coerce_text_literal(cond, op.ty())?,
                None => cond,
            };
            let res = self.plan(&when.result, allow_agg)?;
            if let Some(op) = &operand {
                if !comparable(op.ty(), cond.ty()) {
                    return type_error(format!(
                        "CASE operand of type {} cannot be compared with WHEN value of type {}",
                        op.ty(),
                        cond.ty()
                    ));
                }
            } else {
                require_bool(cond.ty(), "CASE WHEN")?;
            }
            result_tys.push(res.ty());
            whens.push((cond, res));
        }
        let else_result = match else_ast {
            Some(ast) => {
                let planned = self.plan(ast, allow_agg)?;
                result_tys.push(planned.ty());
                Some(Box::new(planned))
            }
            None => None,
        };
        let ty = unify_types(&result_tys)?;
        Ok(Expr::Case {
            operand,
            whens,
            else_result,
            ty,
        })
    }

    fn plan_function(&mut self, f: &sast::Function, allow_agg: bool) -> Result<Expr> {
        if f.over.is_some() && self.in_agg_arg {
            // PostgreSQL: a window call inside an aggregate argument
            // is a grouping error (42803), wherever it is nested in
            // the argument expression.
            return Err(Error::GroupingError(
                "aggregate function calls cannot contain window function calls".to_string(),
            ));
        }
        if f.over.is_some() && !self.allow_window {
            return Err(Error::Unsupported(
                "window functions (OVER) are only allowed in the SELECT list and ORDER BY"
                    .to_string(),
            ));
        }
        if f.null_treatment.is_some() {
            return unsupported("NULL treatment clauses");
        }
        if f.uses_odbc_syntax {
            return unsupported("ODBC function syntax");
        }
        if !matches!(f.parameters, sast::FunctionArguments::None) {
            return unsupported("parametric function parameters");
        }
        let name = object_name_last(&f.name)?;
        // Schema qualifier (review F4): `pg_catalog.fn(…)` always
        // resolves to the builtin, never a user function;
        // `public.fn(…)` is the user schema; any other qualifier
        // names a schema that does not exist here instead of
        // silently stripping it and calling the public/builtin
        // function.
        let qualifier = object_name_qualifier(&f.name)?;
        let pg_catalog_qualified = qualifier.iter().map(|s| s.as_str()).eq(["pg_catalog"]);
        if !pg_catalog_qualified {
            check_function_schema(&qualifier)?;
        }
        let (arg_asts, duplicate_treatment, agg_order) = match &f.args {
            sast::FunctionArguments::None => (Vec::new(), None, Vec::new()),
            sast::FunctionArguments::Subquery(subq) => {
                // R8-2: an ARRAY(subquery) over user tables is not
                // evaluated by this planner, but it must still be
                // privilege-checked first so an unauthorized caller
                // gets PostgreSQL's 42501 (via the collector on the
                // subquery plan) instead of a generic Unsupported —
                // and never a silently-erased success. Catalog-only
                // ARRAY subqueries were already degraded to NULL by
                // pg_compat rewrite and never reach here.
                if name.eq_ignore_ascii_case("array") {
                    if let Ok(qp) = self.plan_subquery(subq) {
                        let ident = super::roles::current_identity();
                        self.engine.check_query_select(&ident, &qp)?;
                    }
                }
                return unsupported("function arguments as subqueries");
            }
            sast::FunctionArguments::List(list) => {
                // `array_agg(x ORDER BY y)` / `string_agg(x, d ORDER BY y)`:
                // capture the inline ORDER BY as aggregate ordering. Other
                // clauses (WITHIN GROUP, LIMIT,...) stay unsupported.
                let mut order = Vec::new();
                for clause in &list.clauses {
                    let sast::FunctionArgumentClause::OrderBy(items) = clause else {
                        return unsupported("function argument clauses");
                    };
                    for item in items {
                        if item.with_fill.is_some() {
                            return unsupported("ORDER BY ... WITH FILL");
                        }
                        let desc = match &item.options.sort {
                            None | Some(sast::OrderBySort::Asc) => false,
                            Some(sast::OrderBySort::Desc) => true,
                            Some(sast::OrderBySort::Using(_)) => {
                                return unsupported("ORDER BY ... USING")
                            }
                        };
                        let nulls_first = item.options.nulls_first;
                        let expr = self.plan(&item.expr, false)?;
                        order.push(AggregateOrder {
                            expr,
                            desc,
                            nulls_first,
                        });
                    }
                }
                (list.args.clone(), list.duplicate_treatment, order)
            }
        };
        let distinct = match duplicate_treatment {
            Some(sast::DuplicateTreatment::Distinct) => true,
            Some(sast::DuplicateTreatment::All) | None => false,
        };

        // Aggregate `FILTER (WHERE...)`: planned over the input rows
        // (no nested aggregates or window functions), boolean-typed.
        // The aggregate planners below fold it into the aggregate
        // argument as `CASE WHEN <filter> THEN <arg> END`, which every
        // supported aggregate evaluates identically because they all
        // skip NULL inputs (PostgreSQL semantics). Rows whose filter
        // is FALSE or NULL therefore never reach the accumulator.
        let filter_expr: Option<Expr> = match &f.filter {
            Some(ast) => {
                let saved_allow_window = self.allow_window;
                self.allow_window = false;
                let planned = self.plan(ast, false);
                self.allow_window = saved_allow_window;
                let planned = planned?;
                match planned.ty() {
                    SqlType::Bool | SqlType::Null => Some(planned),
                    other => {
                        return type_error(format!("FILTER clause must be boolean, got {other}"))
                    }
                }
            }
            None => None,
        };

        if let Some(over) = &f.over {
            if !f.within_group.is_empty() {
                return unsupported("WITHIN GROUP combined with OVER");
            }
            // Inline `ORDER BY` inside `array_agg(... ORDER BY ...)` is
            // allowed with OVER: it orders the collected array without
            // changing the window frame. Other window aggregates keep the
            // refusal (their frame semantics would be ambiguous).
            if !agg_order.is_empty() && name != "array_agg" {
                return unsupported("inline ORDER BY with OVER");
            }
            // Window `EXCLUDE` clause: sqlparser cannot tokenise it
            // inside OVER (...), so the pre-parse rewrite wraps the
            // call as `__esuyo_win_exclude_<mode>(fn(args)) OVER (...)`;
            // unwrap here and thread the exclusion into the frame.
            if let Some(exclude) = window_exclude_wrapper(&name) {
                let inner_expr = match arg_asts.first() {
                    Some(sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e))) => e,
                    _ => {
                        return type_error(
                            "window EXCLUDE wrapper expects one function call argument",
                        )
                    }
                };
                let sast::Expr::Function(inner) = inner_expr else {
                    return type_error("window EXCLUDE wrapper expects one function call argument");
                };
                if inner.over.is_some() || !inner.within_group.is_empty() {
                    return unsupported("nested OVER / WITHIN GROUP in EXCLUDE wrapper");
                }
                let inner_name = object_name_last(&inner.name)?;
                let (inner_args, inner_distinct, inner_order) = match &inner.args {
                    sast::FunctionArguments::None => (Vec::new(), false, false),
                    sast::FunctionArguments::Subquery(_) => {
                        return unsupported("function arguments as subqueries")
                    }
                    sast::FunctionArguments::List(list) => (
                        list.args.clone(),
                        matches!(
                            list.duplicate_treatment,
                            Some(sast::DuplicateTreatment::Distinct)
                        ),
                        !list.clauses.is_empty(),
                    ),
                };
                if inner_order {
                    return unsupported("inline ORDER BY with OVER");
                }
                let inner_filter: Option<Expr> = match &inner.filter {
                    Some(ast) => {
                        let saved_allow_window = self.allow_window;
                        self.allow_window = false;
                        let planned = self.plan(ast, false);
                        self.allow_window = saved_allow_window;
                        let planned = planned?;
                        match planned.ty() {
                            SqlType::Bool | SqlType::Null => Some(planned),
                            other => {
                                return type_error(format!(
                                    "FILTER clause must be boolean, got {other}"
                                ))
                            }
                        }
                    }
                    None => None,
                };
                return self.plan_window(
                    &inner_name,
                    &inner_args,
                    inner_distinct,
                    over,
                    inner_filter,
                    exclude,
                    Vec::new(),
                );
            }
            return self.plan_window(
                &name,
                &arg_asts,
                distinct,
                over,
                filter_expr,
                WindowExclude::None,
                agg_order,
            );
        }

        if let Some(agg) = AggFunc::from_name(&name) {
            if !allow_agg {
                if self.in_agg_arg {
                    // PostgreSQL: `sum(sum(x))` is a grouping error.
                    return Err(Error::GroupingError(
                        "aggregate function calls cannot be nested".to_string(),
                    ));
                }
                return type_error(format!("aggregate function {name} is not allowed here"));
            }
            if !f.within_group.is_empty() {
                if !agg.is_ordered_set() {
                    return unsupported(format!("WITHIN GROUP with {name}"));
                }
                if distinct {
                    return unsupported(format!("DISTINCT with {name}"));
                }
                if !agg_order.is_empty() {
                    return unsupported(format!("inline ORDER BY with {name}"));
                }
                let saved_in_agg = self.in_agg_arg;
                self.in_agg_arg = true;
                let planned =
                    self.plan_financial_aggregate(agg, &arg_asts, &f.within_group, filter_expr);
                self.in_agg_arg = saved_in_agg;
                return planned;
            }
            if agg.is_financial() {
                if !agg_order.is_empty() {
                    return unsupported(format!("inline ORDER BY with {name}"));
                }
                let saved_in_agg = self.in_agg_arg;
                self.in_agg_arg = true;
                let planned = self.plan_financial_aggregate(agg, &arg_asts, &[], filter_expr);
                self.in_agg_arg = saved_in_agg;
                return planned;
            }
            if let AggFunc::Ext(ext) = agg {
                // `json_agg`/`jsonb_agg` are collecting aggregates and
                // honour inline ORDER BY (like array_agg/string_agg).
                let json_ordered = matches!(ext, ExtAggFunc::JsonAgg | ExtAggFunc::JsonbAgg);
                if !agg_order.is_empty() && !json_ordered {
                    return unsupported(format!("inline ORDER BY with {name}"));
                }
                // FILTER is folded into the first argument with the same
                // CASE rewrite the built-in aggregates use. Every extension
                // state skips a NULL first argument, so a filtered-out row
                // never contributes — including the two-argument functions
                // (max_by/min_by, twap, regr_*) whose second operand is
                // non-NULL: they check the first operand before using it.
                let saved_in_agg = self.in_agg_arg;
                self.in_agg_arg = true;
                let planned =
                    self.plan_ext_aggregate(ext, &arg_asts, distinct, &filter_expr, agg_order);
                self.in_agg_arg = saved_in_agg;
                return planned;
            }
            let saved_in_agg = self.in_agg_arg;
            self.in_agg_arg = true;
            let planned = self.plan_aggregate(agg, &arg_asts, distinct, filter_expr, agg_order);
            self.in_agg_arg = saved_in_agg;
            return planned;
        }
        if filter_expr.is_some() {
            return type_error(format!(
                "FILTER clause is only allowed on aggregate functions, not on {name}"
            ));
        }
        if !f.within_group.is_empty() {
            return unsupported("WITHIN GROUP with a non-aggregate function");
        }
        if distinct {
            return unsupported(format!("DISTINCT in scalar function {name}"));
        }
        // `pg_catalog.…` calls are always builtins (review F4).
        if !pg_catalog_qualified {
            if let Some(expr) = self.plan_udf_call(&name, &arg_asts, allow_agg)? {
                return Ok(expr);
            }
        }
        if name == "current_timestamp" {
            if !arg_asts.is_empty() {
                return type_error(format!(
                    "function current_timestamp() takes no arguments ({n} given)",
                    n = arg_asts.len()
                ));
            }
            return Ok(Expr::Function {
                name: "now".to_string(),
                args: Vec::new(),
                ty: SqlType::TimestampTz,
            });
        }
        // Review N14: clock_timestamp()/statement_timestamp() are
        // statement-time aliases of now() in this engine (there is
        // no per-row clock), instead of being unsupported.
        if (name == "clock_timestamp" || name == "statement_timestamp") && arg_asts.is_empty() {
            return Ok(Expr::Function {
                name: "now".to_string(),
                args: Vec::new(),
                ty: SqlType::TimestampTz,
            });
        }
        self.plan_scalar_function(&name, &arg_asts, allow_agg)
    }

    /// Inline a scalar user-defined function call (see
    /// `super::udf`): bind arguments (positional, named, or
    /// defaults) to the best-matching overload, coerce them to
    /// the declared parameter types, plan the body over the
    /// parameter columns, and substitute the argument
    /// expressions for the parameter references. Returns
    /// `Ok(None)` when no overload is registered under `name`
    /// (the caller falls through to built-ins); a registered
    /// name whose overloads cannot resolve is an error, never a
    /// silent fall-through to a built-in.
    fn plan_udf_call(
        &mut self,
        name: &str,
        arg_asts: &[sast::FunctionArg],
        allow_agg: bool,
    ) -> Result<Option<Expr>> {
        let overloads = self.engine.user_functions_named(name);
        if overloads.is_empty() {
            return Ok(None);
        }
        let candidates: Vec<super::udf::UserFunction> =
            overloads.into_iter().filter(|f| f.is_scalar()).collect();
        if candidates.is_empty() {
            return Err(Error::TypeError(format!(
                "function {name} returns a set/composite type and cannot be called as a scalar \
                 function (call it in FROM instead)"
            )));
        }
        if self.ctx.udf_depth >= super::udf::MAX_UDF_DEPTH {
            return Err(Error::TypeError(format!(
                "user-defined function expansion too deep at {name} \
                 (recursive function definition?)"
            )));
        }
        let mut raw: Vec<(Option<String>, AstExpr)> = Vec::with_capacity(arg_asts.len());
        for arg in arg_asts {
            match arg {
                sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => {
                    raw.push((None, e.clone()));
                }
                sast::FunctionArg::Named {
                    name: pname,
                    arg: sast::FunctionArgExpr::Expr(e),
                    ..
                } => {
                    raw.push((Some(norm_ident(pname)), e.clone()));
                }
                _ => return unsupported(format!("arguments of function {name}")),
            }
        }
        check_binding_syntax(name, &raw)?;
        for (pname, _) in &raw {
            if let Some(n) = pname {
                let known = candidates.iter().any(|c| {
                    c.params
                        .iter()
                        .any(|p| p.name.as_deref() == Some(n.as_str()))
                });
                if !known {
                    return Err(Error::TypeError(format!(
                        "function {name} has no parameter named {n:?}"
                    )));
                }
            }
        }
        // Review N13: after the match score, prefer the candidate
        // filling fewer parameters from DEFAULTs (exact-arity beats
        // default-filled, as in PostgreSQL); only a further tie of
        // both keys is ambiguous.
        let mut best: Option<(
            super::udf::MatchScore,
            usize,
            super::udf::UserFunction,
            Vec<Expr>,
        )> = None;
        let mut best_tie = false;
        for cand in &candidates {
            let mut slots: Vec<Option<AstExpr>> = vec![None; cand.params.len()];
            let mut positional = 0usize;
            let mut viable = true;
            for (pname, ast) in &raw {
                let slot = match pname {
                    Some(n) => {
                        match cand
                            .params
                            .iter()
                            .position(|p| p.name.as_deref() == Some(n.as_str()))
                        {
                            Some(s) => s,
                            None => {
                                viable = false;
                                break;
                            }
                        }
                    }
                    None => {
                        let s = positional;
                        positional += 1;
                        s
                    }
                };
                if slot >= slots.len() || slots[slot].is_some() {
                    viable = false;
                    break;
                }
                slots[slot] = Some(ast.clone());
            }
            if !viable
                || slots
                    .iter()
                    .zip(cand.params.iter())
                    .any(|(s, p)| s.is_none() && p.default_sql.is_none())
            {
                continue;
            }
            let defaults_used = slots.iter().filter(|s| s.is_none()).count();
            let mut planned_args: Vec<Expr> = Vec::with_capacity(slots.len());
            // F7: implicit-cast-only resolution with widening
            // distance + preferred-type tie-break (see
            // `udf::match_score`). DEFAULT expressions were
            // already validated assignment-castable at CREATE, so
            // they keep the old castable viability at the widening
            // tier instead of poisoning resolution.
            let mut score = (0usize, 0usize, 0usize);
            for (slot, p) in slots.into_iter().zip(cand.params.iter()) {
                let from_default = slot.is_none();
                let expr = match slot {
                    Some(ast) => self.plan(&ast, allow_agg)?,
                    None => {
                        let def_ast = super::udf::parse_expr_text(
                            p.default_sql.as_deref().expect("checked"),
                        )?;
                        plan_expr_over_columns(self.engine, self.ctx, &[], &def_ast)?
                    }
                };
                let aty = expr.ty();
                let arg_score = if from_default {
                    if aty == p.ty {
                        Some((0usize, 0usize, 0usize))
                    } else if aty == SqlType::Null {
                        Some((1, 0, 0))
                    } else if super::udf::castable(aty, p.ty) {
                        Some((2, 0, 0))
                    } else {
                        None
                    }
                } else {
                    super::udf::match_score(aty, p.ty, super::udf::is_text_literal(&expr))
                };
                match arg_score {
                    Some((a, b, c)) => {
                        score.0 += a;
                        score.1 += b;
                        score.2 += c;
                    }
                    None => {
                        viable = false;
                        break;
                    }
                }
                planned_args.push(expr);
            }
            if !viable {
                continue;
            }
            match &best {
                None => {
                    best = Some((score, defaults_used, cand.clone(), planned_args));
                    best_tie = false;
                }
                Some((bs, bd, _, _)) if (score, defaults_used) < (*bs, *bd) => {
                    best = Some((score, defaults_used, cand.clone(), planned_args));
                    best_tie = false;
                }
                Some((bs, bd, _, _)) if score == *bs && defaults_used == *bd => {
                    best_tie = true;
                }
                _ => {}
            }
        }
        let (_, _, cand, mut planned_args) = match best {
            Some(b) if !best_tie => b,
            Some(_) => {
                return Err(Error::TypeError(format!(
                    "function {name} is ambiguous (multiple overloads match the supplied \
                     argument types; cast an argument to disambiguate)"
                )));
            }
            None => {
                return Err(Error::UndefinedFunction(format!(
                    "function {name} does not exist for the supplied argument types"
                )));
            }
        };
        // N7: EXECUTE privilege on the resolved overload (default
        // PUBLIC EXECUTE until the function ACL is managed).
        {
            let ident = self.engine.session_identity_for(None);
            self.engine
                .check_function_execute(&ident, &cand.name, &cand.signature_types())?;
        }
        // Coerce arguments to the declared parameter types
        // (text literals are parsed at plan time, as elsewhere).
        for (expr, p) in planned_args.iter_mut().zip(cand.params.iter()) {
            if expr.ty() != p.ty {
                let coerced = coerce_text_literal(expr.clone(), p.ty)?;
                *expr = if coerced.ty() == p.ty {
                    coerced
                } else {
                    Expr::Cast {
                        expr: Box::new(coerced),
                        target: p.ty,
                    }
                };
            }
        }
        let ret_ty = match cand.ret {
            super::udf::UdfReturn::Scalar(t) => t,
            _ => unreachable!("scalar candidates only"),
        };
        let body_ast = super::udf::parse_scalar_body(&cand.body_sql)?;
        let body_ast = rewrite_scalar_placeholders(&cand, body_ast)?;
        let columns = udf_param_columns(&cand.params);
        let body_ctx = udf_body_ctx(self.ctx);
        let mut aggregates: Vec<AggregateDef> = Vec::new();
        let mut windows: Vec<WindowDef> = Vec::new();
        let aliases: HashMap<String, Expr> = HashMap::new();
        let planned_body = {
            let mut bp = ExprPlanner {
                depth: 0,
                columns: &columns,
                engine: self.engine,
                ctx: &body_ctx,
                aliases: &aliases,
                alias_mode: false,
                aggregates: &mut aggregates,
                windows: &mut windows,
                allow_window: false,
                in_agg_arg: false,
                named_windows: &[],
            };
            bp.plan(&body_ast, false)?
        };
        if !aggregates.is_empty() || !windows.is_empty() {
            return Err(Error::Unsupported(format!(
                "function {} body contains an aggregate or window function",
                cand.signature()
            )));
        }
        // F2: inlining clones each argument at every parameter
        // reference (the STRICT guard clones it once more), so a
        // volatile argument (random(), gen_random_uuid(),...)
        // bound to a multi-use parameter would be evaluated
        // multiple times where PostgreSQL evaluates it once.
        // Refuse with a clear error instead of answering wrongly.
        // This covers supplied arguments and DEFAULTs alike
        // (defaults also fail at CREATE, above).
        let refs = super::udf::count_param_refs(&planned_body, cand.params.len());
        for (i, arg) in planned_args.iter().enumerate() {
            let evals = refs[i] + usize::from(cand.strict);
            super::udf::check_volatile_argument(&cand.name, i, arg, evals)?;
        }
        let substituted = super::udf::substitute_param_columns(planned_body, &planned_args)?;
        // F9: the cap must bound the *expanded* tree, not the body
        // with leaf parameters — a doubling chain called with a
        // large argument otherwise expands without limit (each
        // parameter reference clones the whole argument subtree,
        // and the STRICT guard clones it once more).
        {
            let mut expanded = super::udf::count_planned_nodes(&substituted);
            if cand.strict {
                for arg in &planned_args {
                    expanded += super::udf::count_planned_nodes(arg) + 2;
                }
            }
            if expanded > super::udf::MAX_UDF_EXPANSION_NODES {
                return Err(Error::TypeError(
                    "expression exceeds the maximum size after user-defined function expansion"
                        .to_string(),
                ));
            }
        }
        let result = if substituted.ty() == ret_ty {
            substituted
        } else {
            Expr::Cast {
                expr: Box::new(substituted),
                target: ret_ty,
            }
        };
        if cand.strict && !planned_args.is_empty() {
            // STRICT (review F11): a CASE-free null-propagation
            // node. The argument expressions are *moved* (not
            // cloned) into the guard; the evaluator checks them
            // per row and only evaluates the body where every
            // argument is non-NULL, keeping plain column/constant
            // arguments on the vectorised path at inline parity.
            return Ok(Some(Expr::StrictNull {
                args: planned_args,
                body: Box::new(result),
                ty: ret_ty,
            }));
        }
        Ok(Some(result))
    }

    fn register_window(&mut self, def: WindowDef) -> Expr {
        if let Some(pos) = self.windows.iter().position(|d| *d == def) {
            return Expr::Window {
                id: pos,
                ty: self.windows[pos].ty,
            };
        }
        let id = self.windows.len();
        let ty = def.ty;
        self.windows.push(def);
        Expr::Window { id, ty }
    }

    /// Resolve `OVER name` / `OVER (name...)` / chained named windows
    /// against the owning SELECT's `WINDOW` definitions, following
    /// PostgreSQL's merge rules: a referencing window may add a
    /// PARTITION BY / ORDER BY / frame only when the referenced window
    /// does not already specify that clause (overriding one is an
    /// error, never a silent replacement). Circular definitions and
    /// unknown names are errors.
    fn resolve_window_spec(
        &self,
        spec: &sast::WindowSpec,
        is_copy: bool,
    ) -> Result<(sast::WindowSpec, WindowExclude)> {
        self.resolve_window_spec_inner(spec, &mut Vec::new(), is_copy)
    }

    fn resolve_window_spec_inner(
        &self,
        spec: &sast::WindowSpec,
        seen: &mut Vec<String>,
        is_copy: bool,
    ) -> Result<(sast::WindowSpec, WindowExclude)> {
        let Some(name_ident) = &spec.window_name else {
            return Ok((spec.clone(), WindowExclude::None));
        };
        let name = norm_ident(name_ident);
        if seen.contains(&name) {
            return type_error(format!(
                "circular window definition involving window {name:?} (WINDOW clause)"
            ));
        }
        let def = self
            .named_windows
            .iter()
            .find(|d| norm_ident(&d.0) == name)
            .ok_or_else(|| {
                Error::TypeError(format!(
                    "window {name:?} does not exist (no WINDOW definition with that name)"
                ))
            })?;
        // The definition's (pre-parse rewritten) name may encode an
        // EXCLUDE clause (`w__esuyo_exclude_ties`); it propagates
        // through chained definitions exactly like the frame does.
        let (_, def_exclude) = window_name_exclude_suffix(&norm_ident(&def.0));
        seen.push(name.clone());
        let base_raw = match &def.1 {
            sast::NamedWindowExpr::NamedWindow(id) => sast::WindowSpec {
                window_name: Some(id.clone()),
                partition_by: Vec::new(),
                order_by: Vec::new(),
                window_frame: None,
            },
            sast::NamedWindowExpr::WindowSpec(s) => s.clone(),
        };
        let (base, base_exclude) = self.resolve_window_spec_inner(&base_raw, seen, true)?;
        // PostgreSQL refuses to *copy* a window definition that
        // carries a frame clause (`OVER (w)`, `w2 AS (w...)`):
        // `cannot copy window "w" because it has a frame clause`
        // (42P20). A bare `OVER w` reference is not a copy and
        // keeps the frame (including its EXCLUDE).
        if is_copy && base.window_frame.is_some() {
            // Strip any encoded EXCLUDE suffix so the message
            // names the window as the user wrote it.
            let (disp_name, _) = window_name_exclude_suffix(&name);
            return type_error(format!(
                "cannot copy window {disp_name:?} because it has a frame clause"
            ));
        }
        let exclude = if def_exclude != WindowExclude::None {
            def_exclude
        } else {
            base_exclude
        };
        let partition_by = if !spec.partition_by.is_empty() {
            if !base.partition_by.is_empty() {
                return type_error(format!(
                    "cannot override PARTITION BY clause of window {name:?} (WINDOW clause)"
                ));
            }
            spec.partition_by.clone()
        } else {
            base.partition_by
        };
        let order_by = if !spec.order_by.is_empty() {
            if !base.order_by.is_empty() {
                return type_error(format!(
                    "cannot override ORDER BY clause of window {name:?} (WINDOW clause)"
                ));
            }
            spec.order_by.clone()
        } else {
            base.order_by
        };
        let window_frame = if spec.window_frame.is_some() {
            if base.window_frame.is_some() {
                return type_error(format!(
                    "cannot override frame clause of window {name:?} (WINDOW clause)"
                ));
            }
            spec.window_frame.clone()
        } else {
            base.window_frame
        };
        Ok((
            sast::WindowSpec {
                window_name: None,
                partition_by,
                order_by,
                window_frame,
            },
            exclude,
        ))
    }

    // Both the branch's EXCLUDE frame clause and main's aggregate
    // ORDER BY are threaded through (8 args after the merge).
    fn plan_window(
        &mut self,
        name: &str,
        arg_asts: &[sast::FunctionArg],
        distinct: bool,
        over: &sast::WindowType,
        filter: Option<Expr>,
        exclude: WindowExclude,
        agg_order: Vec<AggregateOrder>,
    ) -> Result<Expr> {
        let raw_spec = match over {
            sast::WindowType::WindowSpec(spec) => spec.clone(),
            sast::WindowType::NamedWindow(id) => sast::WindowSpec {
                window_name: Some(id.clone()),
                partition_by: Vec::new(),
                order_by: Vec::new(),
                window_frame: None,
            },
        };
        // PostgreSQL: EXCLUDE is part of the frame clause, so it
        // requires an explicit frame in the same inline window
        // definition (`OVER (ORDER BY x EXCLUDE GROUP)` and
        // `OVER (w EXCLUDE GROUP)` are syntax errors).
        if exclude != WindowExclude::None && raw_spec.window_frame.is_none() {
            return type_error("EXCLUDE requires an explicit window frame");
        }
        // `OVER (w...)` copies the named window; bare `OVER w`
        // merely references it (see `resolve_window_spec_inner`).
        let is_copy = matches!(over, sast::WindowType::WindowSpec(_));
        let (spec, named_exclude) = self.resolve_window_spec(&raw_spec, is_copy)?;
        // An exclusion encoded in a named definition applies when
        // the inline form carries none (inline wins; both present
        // with separate frames already errored in resolution).
        let exclude = if exclude != WindowExclude::None {
            exclude
        } else {
            named_exclude
        };
        if exclude != WindowExclude::None && spec.window_frame.is_none() {
            return type_error("EXCLUDE requires an explicit window frame");
        }
        // Arguments, partition/order keys and defaults may not contain
        // aggregates or nested windows.
        let saved_allow_window = self.allow_window;
        self.allow_window = false;
        let planned =
            self.plan_window_inner(name, arg_asts, distinct, &spec, filter, exclude, agg_order);
        self.allow_window = saved_allow_window;
        planned
    }

    fn plan_window_inner(
        &mut self,
        name: &str,
        arg_asts: &[sast::FunctionArg],
        distinct: bool,
        spec: &sast::WindowSpec,
        filter: Option<Expr>,
        exclude: WindowExclude,
        agg_order: Vec<AggregateOrder>,
    ) -> Result<Expr> {
        // FILTER is folded into the value argument of the aggregate
        // window functions (sum/avg/min/max/count and the moving
        // aggregates) by `wrap_filter_arg`; every other window
        // function has no aggregate input to filter.
        if filter.is_some()
            && !matches!(
                name,
                "sum"
                    | "avg"
                    | "min"
                    | "max"
                    | "count"
                    | "corr"
                    | "cor"
                    | "covar_samp"
                    | "covariance"
                    | "cov"
                    | "covar_pop"
                    | "regr_slope"
                    | "regr_intercept"
                    | "regr_count"
                    | "regr_avgx"
                    | "regr_avgy"
                    | "regr_sxx"
                    | "regr_syy"
                    | "regr_sxy"
                    | "regr_r2"
                    | "mavg"
                    | "msum"
                    | "mmin"
                    | "mmax"
                    | "mcount"
                    | "mdev"
            )
        {
            return unsupported(format!("FILTER clause with window function {name}"));
        }
        let mut partition_by: Vec<Expr> = Vec::with_capacity(spec.partition_by.len());
        for ast in &spec.partition_by {
            partition_by.push(self.plan(ast, false)?);
        }
        let mut order_by: Vec<WindowOrder> = Vec::with_capacity(spec.order_by.len());
        for item in &spec.order_by {
            if item.with_fill.is_some() {
                return unsupported("ORDER BY ... WITH FILL in OVER");
            }
            let desc = match &item.options.sort {
                None | Some(sast::OrderBySort::Asc) => false,
                Some(sast::OrderBySort::Desc) => true,
                Some(sast::OrderBySort::Using(_)) => {
                    return unsupported("ORDER BY ... USING in OVER");
                }
            };
            order_by.push(WindowOrder {
                expr: self.plan(&item.expr, false)?,
                desc,
                nulls_first: item.options.nulls_first,
            });
        }
        // `exclude` is threaded into the frame by `parse_window_frame`;
        // `plan_window` already rejected EXCLUDE without an explicit
        // frame in the inline definition.
        let frame = match &spec.window_frame {
            None => None,
            Some(f) => {
                let order_tys: Vec<SqlType> = order_by.iter().map(|o| o.expr.ty()).collect();
                Some(parse_window_frame(f, &order_tys, exclude)?)
            }
        };

        let arg_expr = |planner: &mut Self, idx: usize| -> Result<Expr> {
            match arg_asts.get(idx) {
                Some(sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e))) => {
                    planner.plan(e, false)
                }
                _ => type_error(format!(
                    "window function {name} expects expression arguments"
                )),
            }
        };

        // Second operand for the two-operand window aggregates
        // (`corr/covar_*/regr_*`); set by the aggregate arm below.
        let mut arg2: Option<Expr> = None;
        let (func, arg, star, offset, default, ty): (
            WindowFunc,
            Option<Expr>,
            bool,
            u64,
            Option<Expr>,
            SqlType,
        ) = match name {
            "row_number" => {
                if !arg_asts.is_empty() {
                    return type_error("row_number() takes no arguments");
                }
                (WindowFunc::RowNumber, None, false, 0, None, SqlType::Long)
            }
            "rank" => {
                if !arg_asts.is_empty() {
                    return type_error("rank() takes no arguments");
                }
                (WindowFunc::Rank, None, false, 0, None, SqlType::Long)
            }
            "dense_rank" => {
                if !arg_asts.is_empty() {
                    return type_error("dense_rank() takes no arguments");
                }
                (WindowFunc::DenseRank, None, false, 0, None, SqlType::Long)
            }
            "percent_rank" => {
                if !arg_asts.is_empty() {
                    return type_error("percent_rank() takes no arguments");
                }
                if distinct {
                    return unsupported("DISTINCT in percent_rank");
                }
                (
                    WindowFunc::PercentRank,
                    None,
                    false,
                    0,
                    None,
                    SqlType::Float,
                )
            }
            "cume_dist" => {
                if !arg_asts.is_empty() {
                    return type_error("cume_dist() takes no arguments");
                }
                if distinct {
                    return unsupported("DISTINCT in cume_dist");
                }
                (WindowFunc::CumeDist, None, false, 0, None, SqlType::Float)
            }
            "ntile" => {
                if distinct {
                    return unsupported("DISTINCT in ntile");
                }
                if arg_asts.len() != 1 {
                    return type_error("ntile expects exactly one argument");
                }
                let n = match arg_asts.first() {
                    Some(sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e))) => {
                        const_u64_literal(e).ok_or_else(|| {
                            Error::TypeError(
                                "ntile argument must be a positive integer constant".into(),
                            )
                        })?
                    }
                    _ => {
                        return type_error("ntile argument must be a positive integer constant");
                    }
                };
                if n == 0 {
                    return type_error("ntile argument must be greater than zero");
                }
                // PostgreSQL `ntile` returns `integer`.
                (WindowFunc::Ntile, None, false, n, None, SqlType::Int)
            }
            "nth_value" => {
                if distinct {
                    return unsupported("DISTINCT in nth_value");
                }
                if arg_asts.len() != 2 {
                    return type_error("nth_value expects exactly two arguments");
                }
                let a = arg_expr(self, 0)?;
                let n = match arg_asts.get(1) {
                    Some(sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e))) => {
                        const_u64_literal(e).ok_or_else(|| {
                            Error::TypeError(
                                "nth_value argument must be a positive integer constant".into(),
                            )
                        })?
                    }
                    _ => {
                        return type_error(
                            "nth_value argument must be a positive integer constant",
                        );
                    }
                };
                if n == 0 {
                    return type_error("nth_value argument must be greater than zero");
                }
                let ty = a.ty();
                (WindowFunc::NthValue, Some(a), false, n, None, ty)
            }
            "lag" | "lead" => {
                if arg_asts.is_empty() || arg_asts.len() > 3 {
                    return type_error(format!("{name} expects 1 to 3 arguments"));
                }
                let a = arg_expr(self, 0)?;
                let off = match arg_asts.get(1) {
                    None => 1,
                    Some(sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e))) => {
                        const_u64_literal(e).ok_or_else(|| {
                            Error::TypeError(format!(
                                "{name} offset must be a non-negative integer constant"
                            ))
                        })?
                    }
                    _ => {
                        return type_error(format!(
                            "{name} offset must be a non-negative integer constant"
                        ));
                    }
                };
                let dflt = match arg_asts.get(2) {
                    None => None,
                    Some(_) => Some(arg_expr(self, 2)?),
                };
                let ty = a.ty();
                (
                    if name == "lag" {
                        WindowFunc::Lag
                    } else {
                        WindowFunc::Lead
                    },
                    Some(a),
                    false,
                    off,
                    dflt,
                    ty,
                )
            }
            "first_value" => {
                if arg_asts.len() != 1 {
                    return type_error("first_value expects exactly one argument");
                }
                let a = arg_expr(self, 0)?;
                let ty = a.ty();
                (WindowFunc::FirstValue, Some(a), false, 0, None, ty)
            }
            "last_value" => {
                if arg_asts.len() != 1 {
                    return type_error("last_value expects exactly one argument");
                }
                let a = arg_expr(self, 0)?;
                let ty = a.ty();
                (WindowFunc::LastValue, Some(a), false, 0, None, ty)
            }
            "mavg" | "msum" | "mmin" | "mmax" | "mcount" | "mdev" | "mmed" => {
                if distinct {
                    return unsupported(format!("DISTINCT in {name}"));
                }
                let mut star = arg_asts.len() == 1
                    && matches!(
                        arg_asts[0],
                        sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Wildcard)
                    );
                if star && name != "mcount" {
                    return type_error(format!("{name}(*) is not supported"));
                }
                let (mut arg, n) = if star {
                    (None, moving_window_size(name, frame)?)
                } else {
                    if arg_asts.is_empty() || arg_asts.len() > 2 {
                        return type_error(format!("{name} expects (value, n) arguments"));
                    }
                    let a = arg_expr(self, 0)?;
                    require_numeric(a.ty(), name)?;
                    let n = match arg_asts.get(1) {
                        Some(sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e))) => {
                            let n = const_u64_literal(e).ok_or_else(|| {
                                Error::TypeError(format!(
                                    "{name} window size must be a positive integer constant"
                                ))
                            })?;
                            // A frame, when present, must agree with the
                            // argument so there is one unambiguous window.
                            if let Some(fr) = frame {
                                if moving_window_size(name, Some(fr))? != n {
                                    return type_error(format!(
                                        "{name} window size disagrees with the OVER frame"
                                    ));
                                }
                            }
                            n
                        }
                        None => moving_window_size(name, frame)?,
                        _ => {
                            return type_error(format!(
                                "{name} window size must be a non-negative integer constant"
                            ))
                        }
                    };
                    (Some(wrap_filter_arg(&filter, a)), n)
                };
                if filter.is_some() && star {
                    // mcount(*) FILTER (...): count the passing rows.
                    arg = Some(filter_count_arg(&filter));
                    star = false;
                }
                if n == 0 {
                    return type_error(format!("{name} window size must be positive"));
                }
                let func = match name {
                    "mavg" => WindowFunc::Moving(AggFunc::Avg),
                    "msum" => WindowFunc::Moving(AggFunc::Sum),
                    "mmin" => WindowFunc::Moving(AggFunc::Min),
                    "mmax" => WindowFunc::Moving(AggFunc::Max),
                    "mcount" => WindowFunc::Moving(AggFunc::Count),
                    "mmed" => WindowFunc::Moving(AggFunc::Median),
                    _ => WindowFunc::Moving(AggFunc::StddevSamp), // mdev
                };
                let ty = match name {
                    "mcount" => SqlType::Long,
                    "mavg" | "mdev" => SqlType::Float,
                    "mmed" => {
                        // Same result-type rule as the `median`
                        // aggregate: integer inputs report as float
                        // (the even-n average need not be integral).
                        let aty = arg.as_ref().map(|a| a.ty()).unwrap_or(SqlType::Null);
                        if aty.is_integer() || aty == SqlType::Null {
                            SqlType::Float
                        } else {
                            aty
                        }
                    }
                    "msum" => {
                        numeric_result_ty(arg.as_ref().map(|a| a.ty()).unwrap_or(SqlType::Long))
                    }
                    _ => arg.as_ref().map(|a| a.ty()).unwrap_or(SqlType::Long),
                };
                (func, arg, star, n, None, ty)
            }
            "ema" => {
                if distinct {
                    return unsupported("DISTINCT in ema");
                }
                if arg_asts.len() != 2 {
                    return type_error("ema expects exactly two arguments: ema(value, span)");
                }
                if frame.is_some() {
                    return unsupported(
                        "ema OVER (...) with a frame (ema always uses the whole prefix)",
                    );
                }
                let a = arg_expr(self, 0)?;
                require_numeric(a.ty(), "ema")?;
                let span = match arg_asts.get(1) {
                    Some(sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e))) => {
                        let n = const_u64_literal(e).ok_or_else(|| {
                            Error::TypeError("ema span must be a positive integer constant".into())
                        })?;
                        if n == 0 {
                            return type_error("ema span must be positive");
                        }
                        n
                    }
                    _ => {
                        return type_error("ema span must be a positive integer constant");
                    }
                };
                (WindowFunc::Ema, Some(a), false, span, None, SqlType::Float)
            }
            "deltas" | "ratios" => {
                if distinct {
                    return unsupported(format!("DISTINCT in {name}"));
                }
                if arg_asts.len() != 1 {
                    return type_error(format!("{name} expects exactly one argument"));
                }
                let a = arg_expr(self, 0)?;
                require_numeric(a.ty(), name)?;
                let ty = if name == "ratios" {
                    SqlType::Float
                } else {
                    a.ty()
                };
                let func = if name == "ratios" {
                    WindowFunc::Ratios
                } else {
                    WindowFunc::Deltas
                };
                (func, Some(a), false, 0, None, ty)
            }
            "fills" => {
                if distinct {
                    return unsupported("DISTINCT in fills");
                }
                if arg_asts.len() != 1 {
                    return type_error("fills expects exactly one argument");
                }
                let a = arg_expr(self, 0)?;
                let ty = a.ty();
                (WindowFunc::Fills, Some(a), false, 0, None, ty)
            }
            "prds" => {
                if distinct {
                    return unsupported("DISTINCT in prds");
                }
                if arg_asts.len() != 1 {
                    return type_error("prds expects exactly one argument");
                }
                if frame.is_some() {
                    return unsupported(
                        "prds OVER (...) with a frame (prds always uses the whole partition prefix)",
                    );
                }
                let a = arg_expr(self, 0)?;
                require_numeric(a.ty(), "prds")?;
                // Exact decimal product for numeric input; integer
                // products accumulate in i128 and overflow is an error
                // (never a silent clamp); float/real stay float.
                let ty = match a.ty() {
                    SqlType::Numeric(_) => SqlType::Numeric(NUMERIC_UNCONSTRAINED),
                    SqlType::Float | SqlType::Real => SqlType::Float,
                    _ => SqlType::Long,
                };
                (WindowFunc::Prds, Some(a), false, 0, None, ty)
            }
            "differ" => {
                if distinct {
                    return unsupported("DISTINCT in differ");
                }
                if arg_asts.len() != 1 {
                    return type_error("differ expects exactly one argument");
                }
                if frame.is_some() {
                    return unsupported(
                        "differ OVER (...) with a frame (differ always uses the whole partition prefix)",
                    );
                }
                let a = arg_expr(self, 0)?;
                (WindowFunc::Differ, Some(a), false, 0, None, SqlType::Bool)
            }
            _ => {
                let agg = AggFunc::from_name(name)
                    .ok_or_else(|| Error::Unsupported(format!("window function {name}")))?;
                if !matches!(
                    agg,
                    AggFunc::Sum
                        | AggFunc::Avg
                        | AggFunc::Min
                        | AggFunc::Max
                        | AggFunc::Count
                        | AggFunc::StddevSamp
                        | AggFunc::StddevPop
                        | AggFunc::VarSamp
                        | AggFunc::VarPop
                        | AggFunc::Median
                        | AggFunc::ArrayAgg
                        | AggFunc::First
                        | AggFunc::Last
                        | AggFunc::Corr
                        | AggFunc::CovarSamp
                        | AggFunc::CovarPop
                        | AggFunc::Ext(
                            ExtAggFunc::RegrSlope
                                | ExtAggFunc::RegrIntercept
                                | ExtAggFunc::RegrCount
                                | ExtAggFunc::RegrAvgx
                                | ExtAggFunc::RegrAvgy
                                | ExtAggFunc::RegrSxx
                                | ExtAggFunc::RegrSyy
                                | ExtAggFunc::RegrSxy
                                | ExtAggFunc::RegrR2
                        )
                ) {
                    return unsupported(format!(
                        "window aggregate {} (only sum/avg/min/max/count/stddev/variance/median/array_agg/corr/covar_pop/covar_samp/regr_*/first/last are supported)",
                        agg.as_str()
                    ));
                }
                // kdb-style `first(x)` / `last(x)` as window functions:
                // `first` is `first_value(x)` over the frame and `last`
                // is the last value in the frame (`last_value`), each
                // evaluated like the PostgreSQL window functions of the
                // same name (frame's first/last row, NULLs included),
                // not like the scalar aggregates (first/last non-NULL
                // in storage order). Documented in the SQL reference.
                if matches!(agg, AggFunc::First | AggFunc::Last) {
                    if arg_asts.len() != 1 {
                        return type_error(format!(
                            "window aggregate {} expects exactly one argument",
                            agg.as_str()
                        ));
                    }
                    let a = arg_expr(self, 0)?;
                    let ty = a.ty();
                    let func = if agg == AggFunc::First {
                        WindowFunc::FirstValue
                    } else {
                        WindowFunc::LastValue
                    };
                    (func, Some(a), false, 0, None, ty)
                } else if matches!(
                    agg,
                    AggFunc::Corr
                        | AggFunc::CovarSamp
                        | AggFunc::CovarPop
                        | AggFunc::Ext(
                            ExtAggFunc::RegrSlope
                                | ExtAggFunc::RegrIntercept
                                | ExtAggFunc::RegrCount
                                | ExtAggFunc::RegrAvgx
                                | ExtAggFunc::RegrAvgy
                                | ExtAggFunc::RegrSxx
                                | ExtAggFunc::RegrSyy
                                | ExtAggFunc::RegrSxy
                                | ExtAggFunc::RegrR2
                        )
                ) {
                    // Two-operand aggregates (`corr(y, x)`, `covar_*`,
                    // `regr_*`): both operands ride on the window def
                    // (`arg`/`arg2`, user order) and the generic
                    // executor accumulates the pair sums over the frame,
                    // subtracting any EXCLUDEd peer interval from the
                    // prefix sums.
                    if distinct {
                        return unsupported(format!(
                            "{} (DISTINCT ...) OVER (...) (distinct window aggregates)",
                            agg.as_str()
                        ));
                    }
                    if arg_asts.len() != 2 {
                        return type_error(format!(
                            "window aggregate {} expects exactly two arguments",
                            agg.as_str()
                        ));
                    }
                    let a = wrap_filter_arg(&filter, arg_expr(self, 0)?);
                    let b = arg_expr(self, 1)?;
                    require_numeric(a.ty(), agg.as_str())?;
                    require_numeric(b.ty(), agg.as_str())?;
                    arg2 = Some(b);
                    let ty = if agg == AggFunc::Ext(ExtAggFunc::RegrCount) {
                        SqlType::Long
                    } else {
                        SqlType::Float
                    };
                    (WindowFunc::Agg(agg), Some(a), false, 0, None, ty)
                } else if distinct {
                    return unsupported(format!(
                        "{} (DISTINCT ...) OVER (...) (distinct window aggregates)",
                        agg.as_str()
                    ));
                } else {
                    let star = arg_asts.len() == 1
                        && matches!(
                            arg_asts[0],
                            sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Wildcard)
                        );
                    if star {
                        if agg != AggFunc::Count {
                            return type_error(format!(
                                "{}(*) OVER (...) is not supported",
                                agg.as_str()
                            ));
                        }
                        if filter.is_some() {
                            (
                                WindowFunc::Agg(agg),
                                Some(filter_count_arg(&filter)),
                                false,
                                0,
                                None,
                                SqlType::Long,
                            )
                        } else {
                            (WindowFunc::Agg(agg), None, true, 0, None, SqlType::Long)
                        }
                    } else {
                        if arg_asts.len() != 1 {
                            return type_error(format!(
                                "window aggregate {} expects exactly one argument",
                                agg.as_str()
                            ));
                        }
                        let a = if agg == AggFunc::ArrayAgg && filter.is_some() {
                            // The collecting window kernel keeps NULLs, so the
                            // CASE-wrap used for other window aggregates would
                            // insert spurious NULL elements.
                            return unsupported("array_agg FILTER with OVER");
                        } else {
                            wrap_filter_arg(&filter, arg_expr(self, 0)?)
                        };
                        let ty = match agg {
                            AggFunc::Count => SqlType::Long,
                            AggFunc::ArrayAgg => SqlType::Array(array_oid_for(a.ty())),
                            AggFunc::Sum => {
                                require_numeric(a.ty(), "sum")?;
                                numeric_result_ty(a.ty())
                            }
                            AggFunc::Avg => {
                                require_numeric(a.ty(), "avg")?;
                                avg_result_ty(a.ty())
                            }
                            AggFunc::StddevSamp
                            | AggFunc::StddevPop
                            | AggFunc::VarSamp
                            | AggFunc::VarPop => {
                                require_numeric(a.ty(), agg.as_str())?;
                                SqlType::Float
                            }
                            AggFunc::Median => {
                                if a.ty().is_integer() || a.ty() == SqlType::Null {
                                    SqlType::Float
                                } else {
                                    a.ty()
                                }
                            }
                            AggFunc::Min | AggFunc::Max => a.ty(),
                            _ => a.ty(),
                        };
                        (WindowFunc::Agg(agg), Some(a), false, 0, None, ty)
                    }
                }
            }
        };

        let collect_order: Vec<WindowOrder> = agg_order
            .into_iter()
            .map(|o| WindowOrder {
                expr: o.expr,
                desc: o.desc,
                nulls_first: o.nulls_first,
            })
            .collect();
        Ok(self.register_window(WindowDef {
            func,
            arg,
            arg2,
            star,
            offset,
            default,
            partition_by,
            order_by,
            collect_order,
            frame,
            ty,
        }))
    }

    /// Plan the extension aggregates defined in `sql::ext_agg`. They are
    /// collecting aggregates: the two operands (where present) stay on
    /// the `AggregateDef` just like the financial kernels, so the generic
    /// executor can evaluate them beside the primary argument.
    fn plan_ext_aggregate(
        &mut self,
        func: ExtAggFunc,
        arg_asts: &[sast::FunctionArg],
        distinct: bool,
        filter: &Option<Expr>,
        order_by: Vec<AggregateOrder>,
    ) -> Result<Expr> {
        let name = func.as_str();
        let is_json = matches!(
            func,
            ExtAggFunc::JsonAgg
                | ExtAggFunc::JsonbAgg
                | ExtAggFunc::JsonObjectAgg
                | ExtAggFunc::JsonbObjectAgg
        );
        if distinct && !is_json {
            return unsupported(format!("{name} (DISTINCT ...)"));
        }
        let expr_arg = |planner: &mut Self, ast: &sast::FunctionArg| -> Result<Expr> {
            match ast {
                sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => {
                    planner.plan(e, false)
                }
                _ => type_error(format!("{name} expects expression arguments")),
            }
        };
        if arg_asts.len() != func.argc() {
            return type_error(format!(
                "{name} expects exactly {} argument(s)",
                func.argc()
            ));
        }
        // A FILTER (WHERE p) rejects a row exactly like a NULL first
        // argument; all extension states skip NULL first arguments, so the
        // row is discarded before the second operand is ever inspected.
        // JSON aggregates keep real NULL inputs as JSON `null`, so a FILTER
        // cannot be folded into the value argument with the CASE rewrite.
        // Instead its boolean is a trailing planned argument the state checks.
        let first = if is_json {
            expr_arg(self, &arg_asts[0])?
        } else {
            wrap_filter_arg(filter, expr_arg(self, &arg_asts[0])?)
        };
        let second = if func.argc() == 2 {
            let key = expr_arg(self, &arg_asts[1])?;
            // max_by/min_by keep a genuine NULL value at the
            // extremal key (issue #293), so the FILTER CASE-wrap on
            // the value alone can no longer reject filtered rows
            // (they arrive as NULL values).  Wrapping the key too
            // makes a rejected row carry a NULL key, which never
            // wins; a genuine NULL value with a passing filter
            // keeps its key and still competes.
            if matches!(func, ExtAggFunc::MaxBy | ExtAggFunc::MinBy) {
                Some(wrap_filter_arg(filter, key))
            } else {
                Some(key)
            }
        } else {
            None
        };
        let ty = match func {
            ExtAggFunc::BoolAnd | ExtAggFunc::BoolOr => {
                require_bool(first.ty(), name)?;
                SqlType::Bool
            }
            ExtAggFunc::CountIf => {
                require_bool(first.ty(), name)?;
                // count_if(cond) is planned as count(CASE WHEN cond THEN 1 END):
                // the CASE yields NULL for false/NULL conditions, so the
                // ordinary COUNT kernel counts exactly the true rows in
                // every execution mode (plain, GROUP BY, SAMPLE BY, parallel).
                let case = Expr::Case {
                    operand: None,
                    whens: vec![(first, Expr::Literal(Value::Long(1)))],
                    else_result: None,
                    ty: SqlType::Long,
                };
                return Ok(self.register_aggregate(AggregateDef {
                    func: AggFunc::Count,
                    arg: Some(case),
                    extra_args: Vec::new(),
                    delim: None,
                    order_by: Vec::new(),
                    distinct: false,
                    star: false,
                    ty: SqlType::Long,
                }));
            }
            ExtAggFunc::MaxBy | ExtAggFunc::MinBy => first.ty(),
            ExtAggFunc::Mode => first.ty(),
            ExtAggFunc::Product => {
                require_numeric(first.ty(), name)?;
                // Product grows much faster than sum: keep integer inputs
                // exact instead of truncating an overflowing bigint result.
                if matches!(
                    first.ty(),
                    SqlType::Short | SqlType::Int | SqlType::Long | SqlType::Null
                ) {
                    SqlType::Numeric(crate::types::NUMERIC_UNCONSTRAINED)
                } else {
                    first.ty()
                }
            }
            ExtAggFunc::Twap => {
                // `twap(ts, px)`: first operand is the timestamp,
                // second the (numeric) price.
                let price = second.as_ref().expect("twap has two arguments");
                require_numeric(price.ty(), name)?;
                if !matches!(first.ty(), SqlType::Timestamp | SqlType::Long) {
                    return type_error(format!(
                        "twap requires a timestamp first argument, got {}",
                        first.ty()
                    ));
                }
                avg_result_ty(price.ty())
            }
            ExtAggFunc::RegrSlope
            | ExtAggFunc::RegrIntercept
            | ExtAggFunc::RegrCount
            | ExtAggFunc::RegrAvgx
            | ExtAggFunc::RegrAvgy
            | ExtAggFunc::RegrSxx
            | ExtAggFunc::RegrSyy
            | ExtAggFunc::RegrSxy
            | ExtAggFunc::RegrR2 => {
                let y = &first;
                let x = second.as_ref().expect("regr has two arguments");
                require_numeric(y.ty(), name)?;
                require_numeric(x.ty(), name)?;
                if func == ExtAggFunc::RegrCount {
                    SqlType::Long
                } else {
                    SqlType::Float
                }
            }
            ExtAggFunc::Skewness | ExtAggFunc::Kurtosis => {
                require_numeric(first.ty(), name)?;
                SqlType::Float
            }
            ExtAggFunc::BitAnd | ExtAggFunc::BitOr => {
                if !first.ty().is_integer() {
                    return type_error(format!("{name} requires an integer argument"));
                }
                first.ty()
            }
            ExtAggFunc::JsonAgg | ExtAggFunc::JsonObjectAgg => SqlType::Json,
            ExtAggFunc::JsonbAgg | ExtAggFunc::JsonbObjectAgg => SqlType::Jsonb,
        };
        let mut extra: Vec<Expr> = second.into_iter().collect();
        if is_json {
            extra.push(filter.clone().unwrap_or(Expr::Literal(Value::Bool(true))));
        }
        Ok(self.register_aggregate(AggregateDef {
            func: AggFunc::Ext(func),
            arg: Some(first),
            extra_args: extra,
            delim: None,
            order_by,
            distinct,
            star: false,
            ty,
        }))
    }

    /// Plan the ordered-set (`percentile_*... WITHIN GROUP`) and
    /// two-operand weighted aggregates. Both keep their extra operands
    /// on the `AggregateDef` so the executor can evaluate them beside
    /// the primary argument.
    fn plan_financial_aggregate(
        &mut self,
        func: AggFunc,
        arg_asts: &[sast::FunctionArg],
        within: &[sast::OrderByExpr],
        filter: Option<Expr>,
    ) -> Result<Expr> {
        let expr_arg = |planner: &mut Self, ast: &sast::FunctionArg| -> Result<Expr> {
            match ast {
                sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => {
                    planner.plan(e, false)
                }
                _ => type_error(format!("{} expects expression arguments", func.as_str())),
            }
        };
        if func.is_ordered_set() {
            if arg_asts.len() != 1 {
                return type_error(format!("{} expects exactly one argument", func.as_str()));
            }
            if within.len() != 1 {
                return unsupported(format!(
                    "{} requires exactly one WITHIN GROUP (ORDER BY ...) expression",
                    func.as_str()
                ));
            }
            let ob = &within[0];
            if !matches!(ob.options.sort, None | Some(sast::OrderBySort::Asc)) {
                return unsupported(format!(
                    "{} WITHIN GROUP (ORDER BY ... DESC)",
                    func.as_str()
                ));
            }
            if ob.with_fill.is_some() {
                return unsupported("WITHIN GROUP ORDER BY ... WITH FILL");
            }
            let fraction = expr_arg(self, &arg_asts[0])?;
            require_numeric(fraction.ty(), "percentile fraction")?;
            // Reject an out-of-range literal at planning time; a
            // column-valued fraction is checked per group at finalize.
            if let Expr::Literal(v) = &fraction {
                let p = match v {
                    Value::Float(x) => Some(*x),
                    Value::Long(x) => Some(*x as f64),
                    Value::Numeric(d) => Some(d.to_f64()),
                    _ => None,
                };
                if p.is_some_and(|p| !(0.0..=1.0).contains(&p)) {
                    return Err(Error::TypeError(
                        "percentile fraction must be between 0 and 1".into(),
                    ));
                }
            }
            let value = self.plan(&ob.expr, false)?;
            let value = wrap_filter_arg(&filter, value);
            let ty = match func {
                AggFunc::PercentileCont => {
                    // PostgreSQL interpolates temporal/interval inputs
                    // in their own type (date promotes to timestamp).
                    match value.ty() {
                        SqlType::Numeric(_) => {
                            SqlType::Numeric(crate::types::NUMERIC_UNCONSTRAINED)
                        }
                        SqlType::TimestampTz
                        | SqlType::Timestamp
                        | SqlType::Interval
                        | SqlType::Time => value.ty(),
                        SqlType::Date => SqlType::Timestamp,
                        _ => SqlType::Float,
                    }
                }
                _ => value.ty(),
            };
            return Ok(self.register_aggregate(AggregateDef {
                func,
                arg: Some(value),
                extra_args: vec![fraction],
                delim: None,
                order_by: Vec::new(),
                distinct: false,
                star: false,
                ty,
            }));
        }
        if !within.is_empty() {
            return unsupported(format!("WITHIN GROUP with {}", func.as_str()));
        }
        if func.is_moment() {
            if arg_asts.len() != 2 {
                return type_error(format!("{} expects exactly two arguments", func.as_str()));
            }
            let x = expr_arg(self, &arg_asts[0])?;
            let y = expr_arg(self, &arg_asts[1])?;
            require_numeric(x.ty(), func.as_str())?;
            require_numeric(y.ty(), func.as_str())?;
            let x = wrap_filter_arg(&filter, x);
            let y = wrap_filter_arg(&filter, y);
            return Ok(self.register_aggregate(AggregateDef {
                func,
                arg: Some(x),
                extra_args: vec![y],
                delim: None,
                order_by: Vec::new(),
                distinct: false,
                star: false,
                ty: SqlType::Float,
            }));
        }
        if arg_asts.len() != 2 {
            return type_error(format!("{} expects exactly two arguments", func.as_str()));
        }
        let first = expr_arg(self, &arg_asts[0])?;
        let second = expr_arg(self, &arg_asts[1])?;
        require_numeric(first.ty(), func.as_str())?;
        require_numeric(second.ty(), func.as_str())?;
        let ty = if matches!(first.ty(), SqlType::Numeric(_))
            || matches!(second.ty(), SqlType::Numeric(_))
        {
            SqlType::Numeric(crate::types::NUMERIC_UNCONSTRAINED)
        } else {
            SqlType::Float
        };
        // `wavg(weight, value)` and `weighted_sum(weight, value)` keep the
        // first operand as the weight. `vwap(price, size)` is the finance
        // convention `sum(price*size)/sum(size)`, so the *second* operand
        // is the weight: swap them into the accumulator's (weight, value)
        // argument order. This makes vwap(px, qty) equal
        // sum(px*qty)/sum(qty) exactly.
        let first = wrap_filter_arg(&filter, first);
        let second = wrap_filter_arg(&filter, second);
        let (weight, value) = if func == AggFunc::VWap {
            (second, first)
        } else {
            (first, second)
        };
        Ok(self.register_aggregate(AggregateDef {
            func,
            arg: Some(weight),
            extra_args: vec![value],
            delim: None,
            order_by: Vec::new(),
            distinct: false,
            star: false,
            ty,
        }))
    }

    fn plan_aggregate(
        &mut self,
        func: AggFunc,
        arg_asts: &[sast::FunctionArg],
        distinct: bool,
        filter: Option<Expr>,
        order_by: Vec<AggregateOrder>,
    ) -> Result<Expr> {
        if !order_by.is_empty() && !matches!(func, AggFunc::ArrayAgg | AggFunc::StringAgg) {
            return unsupported(format!("inline ORDER BY with {}", func.as_str()));
        }
        let star = arg_asts.len() == 1
            && matches!(
                &arg_asts[0],
                sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Wildcard)
            );
        if star {
            if func != AggFunc::Count {
                return type_error(format!("{}(*) is not supported", func.as_str()));
            }
            if distinct {
                return type_error("count(DISTINCT *) is not valid");
            }
            let def = if filter.is_some() {
                AggregateDef {
                    func,
                    arg: Some(filter_count_arg(&filter)),
                    extra_args: Vec::new(),
                    delim: None,
                    order_by: Vec::new(),
                    distinct: false,
                    star: false,
                    ty: SqlType::Long,
                }
            } else {
                AggregateDef {
                    func,
                    arg: None,
                    extra_args: Vec::new(),
                    delim: None,
                    order_by: Vec::new(),
                    distinct: false,
                    star: true,
                    ty: SqlType::Long,
                }
            };
            return Ok(self.register_aggregate(def));
        }
        // `string_agg(value, delim[,...])`: the delimiter is carried
        // as a literal on the def (describe.c always passes a literal);
        // ORDER BY forms and non-literal delimiters are unsupported.
        let mut agg_delim: Option<String> = None;
        if func == AggFunc::StringAgg {
            if arg_asts.len() != 2 {
                return type_error("string_agg expects exactly two arguments");
            }
            let delim_ast = match &arg_asts[1] {
                sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => e,
                _ => return unsupported("string_agg delimiter argument"),
            };
            let delim_expr = self.plan(delim_ast, false)?;
            agg_delim = match &delim_expr {
                Expr::Literal(Value::Text(s)) => Some(s.clone()),
                Expr::Literal(Value::Null) => None,
                _ => return unsupported(
                    "string_agg with a non-literal delimiter (only literal delimiters supported)",
                ),
            };
        } else if arg_asts.len() != 1 {
            return type_error(format!("{} expects exactly one argument", func.as_str()));
        }
        // DISTINCT is supported for the single-argument aggregates
        // below: the generic kernel de-duplicates argument values
        // (NULLs never become members) before accumulating, in both
        // the grouped and chunked paths. Two-argument and financial
        // aggregates keep their own DISTINCT rejections.
        if distinct
            && !matches!(
                func,
                AggFunc::Count
                    | AggFunc::Sum
                    | AggFunc::Avg
                    | AggFunc::Min
                    | AggFunc::Max
                    | AggFunc::StddevSamp
                    | AggFunc::StddevPop
                    | AggFunc::VarSamp
                    | AggFunc::VarPop
                    | AggFunc::ArrayAgg
                    | AggFunc::StringAgg
            )
        {
            return unsupported(format!(
                "{} (DISTINCT ...) (DISTINCT is not supported for this aggregate)",
                func.as_str()
            ));
        }
        let arg_ast = match &arg_asts[0] {
            sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => e,
            sast::FunctionArg::Unnamed(_) => {
                return unsupported("wildcard arguments in aggregate calls")
            }
            _ => return unsupported("named arguments in aggregate calls"),
        };
        let arg = self.plan(arg_ast, false)?;
        // `array_agg` keeps NULL inputs as array elements, so folding
        // FILTER into the argument with `CASE WHEN p THEN arg END` would
        // insert spurious NULLs. Instead carry the filter's boolean as a
        // trailing operand; the array_agg kernel skips rows whose flag is
        // not TRUE (exactly PostgreSQL's FILTER semantics) while keeping
        // genuine NULL inputs. Every other aggregate keeps the CASE wrap.
        let mut filter_extra: Vec<Expr> = Vec::new();
        // first()/last() keep a genuine NULL extremal value (issue
        // #293), so a FILTER CASE-wrap on the argument cannot
        // reject filtered rows (they would arrive as NULL values
        // and wrongly win).  Carry the filter as a trailing flag
        // operand instead, like array_agg; the generic kernel
        // skips rows whose flag is not TRUE.
        let arg = if matches!(func, AggFunc::ArrayAgg | AggFunc::First | AggFunc::Last)
            && filter.is_some()
        {
            filter_extra.push(filter.clone().expect("checked above"));
            arg
        } else {
            wrap_filter_arg(&filter, arg)
        };
        let ty = match func {
            AggFunc::Count => SqlType::Long,
            AggFunc::Sum => {
                require_numeric(arg.ty(), "sum")?;
                numeric_result_ty(arg.ty())
            }
            AggFunc::Avg => {
                require_numeric(arg.ty(), "avg")?;
                avg_result_ty(arg.ty())
            }
            AggFunc::StddevSamp | AggFunc::StddevPop | AggFunc::VarSamp | AggFunc::VarPop => {
                require_numeric(arg.ty(), func.as_str())?;
                SqlType::Float
            }
            AggFunc::Median => {
                if arg.ty().is_integer() || arg.ty() == SqlType::Null {
                    // Integer medians are reported as floats (the even-n
                    // average of two middles need not be integral).
                    SqlType::Float
                } else {
                    arg.ty()
                }
            }
            AggFunc::Min | AggFunc::Max | AggFunc::First | AggFunc::Last => arg.ty(),
            AggFunc::ArrayAgg => SqlType::Array(array_oid_for(arg.ty())),
            AggFunc::StringAgg => SqlType::Text,
            // Routed to `plan_financial_aggregate` before reaching here.
            AggFunc::PercentileCont
            | AggFunc::PercentileDisc
            | AggFunc::WAvg
            | AggFunc::VWap
            | AggFunc::WeightedSum
            | AggFunc::CovarSamp
            | AggFunc::CovarPop
            | AggFunc::Corr
            | AggFunc::Ext(_) => {
                return Err(Error::Unsupported(
                    "special aggregate reached the generic planner".into(),
                ))
            }
        };
        let def = AggregateDef {
            func,
            arg: Some(arg),
            extra_args: filter_extra,
            delim: agg_delim,
            order_by,
            distinct,
            star: false,
            ty,
        };
        Ok(self.register_aggregate(def))
    }

    fn register_aggregate(&mut self, def: AggregateDef) -> Expr {
        if let Some(pos) = self.aggregates.iter().position(|d| *d == def) {
            return Expr::Aggregate {
                id: pos,
                ty: def.ty,
            };
        }
        let id = self.aggregates.len();
        let ty = def.ty;
        self.aggregates.push(def);
        Expr::Aggregate { id, ty }
    }

    fn plan_scalar_function(
        &mut self,
        name: &str,
        arg_asts: &[sast::FunctionArg],
        allow_agg: bool,
    ) -> Result<Expr> {
        // PostgreSQL named notation is supported for make_interval
        // (every parameter defaults to 0): reorder named arguments
        // into the positional slots, filling gaps with zero.
        if name.eq_ignore_ascii_case("make_interval") {
            const PARAMS: [&str; 7] = ["years", "months", "weeks", "days", "hours", "mins", "secs"];
            let mut slots: [Option<Expr>; 7] = Default::default();
            let mut next = 0usize;
            for arg in arg_asts {
                match arg {
                    sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => {
                        if next >= PARAMS.len() {
                            return type_error(format!(
                                "function {name} expects at most 7 arguments"
                            ));
                        }
                        slots[next] = Some(self.plan(e, allow_agg)?);
                        next += 1;
                    }
                    sast::FunctionArg::Named {
                        name: pname,
                        arg: e,
                        ..
                    } => {
                        let sast::FunctionArgExpr::Expr(e) = e else {
                            return unsupported(format!("arguments of function {name}"));
                        };
                        let idx = PARAMS
                            .iter()
                            .position(|p| p.eq_ignore_ascii_case(&pname.value))
                            // Report a client-safe message: the raw
                            // sqlparser `Ident` debug leaked a `Span`
                            //. PostgreSQL reports an
                            // unknown named argument as undefined
                            // function (42883).
                            .ok_or_else(|| {
                                Error::UndefinedFunction(format!(
                                    "function {name} has no parameter named {:?}",
                                    pname.value
                                ))
                            })?;
                        if slots[idx].is_some() {
                            return type_error(format!(
                                "function {name} argument {pname} given more than once"
                            ));
                        }
                        slots[idx] = Some(self.plan(e, allow_agg)?);
                        next = next.max(idx + 1);
                    }
                    _ => return unsupported(format!("arguments of function {name}")),
                }
            }
            let args: Vec<Expr> = slots
                .into_iter()
                .map(|s| s.unwrap_or(Expr::Literal(Value::Long(0))))
                .collect();
            let arg_tys: Vec<SqlType> = args.iter().map(|a| a.ty()).collect();
            for (i, ty) in arg_tys.iter().enumerate() {
                let ok = if i == 6 {
                    ty.is_numeric() || *ty == SqlType::Null
                } else {
                    ty.is_integer() || *ty == SqlType::Null
                };
                if !ok {
                    return type_error(format!(
                        "make_interval argument {} must be {}, got {ty}",
                        PARAMS[i],
                        if i == 6 { "numeric" } else { "integer" }
                    ));
                }
            }
            return Ok(Expr::Function {
                name: name.to_string(),
                args,
                ty: SqlType::Interval,
            });
        }
        let mut args: Vec<Expr> = Vec::with_capacity(arg_asts.len());
        for arg in arg_asts {
            match arg {
                sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => {
                    args.push(self.plan(e, allow_agg)?);
                }
                _ => return unsupported(format!("arguments of function {name}")),
            }
        }
        let arg_tys: Vec<SqlType> = args.iter().map(|a| a.ty()).collect();
        let arity = |expected: (usize, usize)| -> Result<()> {
            if args.len() >= expected.0 && args.len() <= expected.1 {
                Ok(())
            } else {
                type_error(format!(
                    "function {name} expects {} argument(s), got {}",
                    if expected.0 == expected.1 {
                        expected.0.to_string()
                    } else {
                        format!("{}..={}", expected.0, expected.1)
                    },
                    args.len()
                ))
            }
        };
        let ty = match name {
            "to_json" => {
                arity((1, 1))?;
                SqlType::Json
            }
            "to_jsonb" => {
                arity((1, 1))?;
                SqlType::Jsonb
            }
            "json_build_object" => {
                arity((0, usize::MAX))?;
                SqlType::Json
            }
            "jsonb_build_object" => {
                arity((0, usize::MAX))?;
                SqlType::Jsonb
            }
            "json_extract_path" | "jsonb_extract_path" => {
                arity((2, usize::MAX))?;
                if name.starts_with("jsonb") {
                    SqlType::Jsonb
                } else {
                    SqlType::Json
                }
            }
            "json_extract_path_text" | "jsonb_extract_path_text" => {
                arity((2, usize::MAX))?;
                SqlType::Text
            }
            "__json_get" => {
                arity((2, 2))?;
                SqlType::Json
            }
            "__json_get_text" => {
                arity((2, 2))?;
                SqlType::Text
            }
            "__json_exists" | "__json_exists_any" | "__json_exists_all" | "__json_contains" => {
                arity((2, 2))?;
                SqlType::Bool
            }
            "__json_get_path" => {
                arity((2, 2))?;
                SqlType::Json
            }
            "__json_get_path_text" => {
                arity((2, 2))?;
                SqlType::Text
            }
            "grouping" | "grouping_id" => {
                if !allow_agg {
                    return type_error(format!(
                        "{name}() is only allowed in the SELECT list, HAVING and ORDER BY"
                    ));
                }
                arity((1, usize::MAX))?;
                SqlType::Long
            }
            "now" => {
                arity((0, 0))?;
                // PG types now as timestamptz (absolute
                // instant). Typing it plain Timestamp made the
                // funnel re-read the instant as a session-zone wall
                // time on ingest (DEFAULT now() into a timestamptz
                // column under a non-UTC zone stored instant+offset).
                SqlType::TimestampTz
            }
            // Client-introspection helpers.
            "chr" => {
                arity((1, 1))?;
                if !arg_tys[0].is_integer() && arg_tys[0] != SqlType::Null {
                    return type_error("chr requires an integer");
                }
                SqlType::Text
            }
            "ascii" => {
                arity((1, 1))?;
                if !is_textish(arg_tys[0]) && arg_tys[0] != SqlType::Null {
                    return type_error("ascii requires text");
                }
                SqlType::Int
            }
            "pg_typeof" => {
                arity((1, 1))?;
                SqlType::Text
            }
            "pg_is_in_recovery" => {
                arity((0, 0))?;
                SqlType::Bool
            }
            // Internal decorrelation helper (see tvf scalar
            // cardinality planner); never user-called.
            "pg_cardinality_error" => {
                arity((0, 0))?;
                SqlType::Null
            }
            "txid_current" | "pg_current_xact_id" => {
                arity((0, 0))?;
                SqlType::Long
            }
            "pg_postmaster_start_time" => {
                arity((0, 0))?;
                SqlType::Timestamp
            }
            "gen_random_uuid" | "gen_random_guid" => {
                arity((0, 0))?;
                SqlType::Uuid
            }
            "abs" => {
                arity((1, 1))?;
                require_numeric(arg_tys[0], name)?;
                arg_tys[0]
            }
            "round" => {
                arity((1, 2))?;
                require_numeric(arg_tys[0], name)?;
                if arg_tys.len() == 2 && !arg_tys[1].is_integer() && arg_tys[1] != SqlType::Null {
                    return type_error("round digits must be a long");
                }
                // PG has no round(float8|real, integer) (42883): the
                // two-argument form exists only for numeric, and
                // integer arguments resolve to it, returning
                // unconstrained numeric (ties away from zero).
                if arg_tys.len() == 2 && matches!(arg_tys[0], SqlType::Float | SqlType::Real) {
                    return Err(Error::UndefinedFunction(format!(
                        "function round({}, integer) does not exist",
                        arg_tys[0]
                    )));
                }
                // PG `round(numeric)` returns unconstrained numeric:
                // keeping the argument typmod made near-max values
                // overflow the precision check spuriously.
                match arg_tys[0] {
                    SqlType::Numeric(_) => SqlType::Numeric(NUMERIC_UNCONSTRAINED),
                    SqlType::Float | SqlType::Real => SqlType::Float,
                    _ if arg_tys.len() == 2 => SqlType::Numeric(NUMERIC_UNCONSTRAINED),
                    // PG: one-argument round(int) returns float8.
                    _ => SqlType::Float,
                }
            }
            "floor" | "ceil" | "ceiling" => {
                arity((1, 1))?;
                require_numeric(arg_tys[0], name)?;
                match arg_tys[0] {
                    SqlType::Numeric(_) => SqlType::Numeric(NUMERIC_UNCONSTRAINED),
                    // PG: floor/ceil(int|real) return float8.
                    _ => SqlType::Float,
                }
            }
            "sqrt" | "ln" | "exp" => {
                arity((1, 1))?;
                require_numeric(arg_tys[0], name)?;
                SqlType::Float
            }
            "power" => {
                arity((2, 2))?;
                require_numeric(arg_tys[0], name)?;
                require_numeric(arg_tys[1], name)?;
                SqlType::Float
            }
            "coalesce" | "ifnull" => {
                arity((1, usize::MAX))?;
                unify_types(&arg_tys)?
            }
            "nullif" => {
                arity((2, 2))?;
                if !comparable(arg_tys[0], arg_tys[1]) {
                    return type_error(format!(
                        "nullif arguments of type {} and {} are not comparable",
                        arg_tys[0], arg_tys[1]
                    ));
                }
                arg_tys[0]
            }
            "lower" | "upper" | "initcap" | "length" => {
                arity((1, 1))?;
                if !is_textish(arg_tys[0]) {
                    return type_error(format!(
                        "{name} requires a text argument, got {}",
                        arg_tys[0]
                    ));
                }
                if name == "length" {
                    // PG `length(text)` returns `integer`.
                    SqlType::Int
                } else {
                    SqlType::Text
                }
            }
            "concat" => {
                arity((0, usize::MAX))?;
                SqlType::Text
            }
            "concat_ws" | "format" => {
                arity((1, usize::MAX))?;
                SqlType::Text
            }
            "date_trunc" => {
                arity((2, 3))?;
                if !is_textish(arg_tys[0]) {
                    return type_error("date_trunc unit must be text");
                }
                if arg_tys[1] == SqlType::Interval {
                    // PostgreSQL date_trunc on an interval zeroes the
                    // fields smaller than the unit.
                    if arg_tys.len() == 3 {
                        return type_error("date_trunc on an interval takes no zone argument");
                    }
                    SqlType::Interval
                } else if !is_timestampish(arg_tys[1]) {
                    return type_error(format!(
                        "date_trunc requires a timestamp argument, got {}",
                        arg_tys[1]
                    ));
                } else if arg_tys.len() == 3 && !is_textish(arg_tys[2]) {
                    return type_error("date_trunc zone must be text");
                } else if arg_tys[1] == SqlType::TimestampTz {
                    SqlType::TimestampTz
                } else {
                    SqlType::Timestamp
                }
            }
            "timezone" => {
                arity((2, 2))?;
                if !is_textish(arg_tys[0]) {
                    return type_error("timezone zone must be text");
                }
                match arg_tys[1] {
                    SqlType::TimestampTz => SqlType::Timestamp,
                    SqlType::Time => SqlType::Time,
                    SqlType::Timestamp | SqlType::Date | SqlType::Text | SqlType::Null => {
                        SqlType::TimestampTz
                    }
                    other => {
                        return type_error(format!(
                            "timezone requires a timestamp argument, got {other}"
                        ))
                    }
                }
            }
            "justify_days" | "justify_hours" | "justify_minutes" | "justify_interval" => {
                arity((1, 1))?;
                if arg_tys[0] != SqlType::Interval && arg_tys[0] != SqlType::Null {
                    return type_error(format!(
                        "{name} requires an interval argument, got {}",
                        arg_tys[0]
                    ));
                }
                SqlType::Interval
            }
            "extract" => {
                arity((2, 2))?;
                if arg_tys[1] == SqlType::Interval || is_timestampish(arg_tys[1]) {
                    // PostgreSQL 14+: EXTRACT always returns `numeric`
                    // (date_part() keeps returning double precision).
                    SqlType::Numeric(NUMERIC_UNCONSTRAINED)
                } else {
                    return type_error(format!(
                        "extract requires a timestamp argument, got {}",
                        arg_tys[1]
                    ));
                }
            }
            "greatest" | "least" => {
                arity((1, usize::MAX))?;
                // PostgreSQL returns the winning argument converted
                // to the common type WITHOUT applying a numeric
                // typmod: the winner keeps its own scale
                // (least(1::smallint, 0.0000::numeric(18,4)) = 0.0000).
                match unify_types(&arg_tys)? {
                    SqlType::Numeric(_) => SqlType::Numeric(NUMERIC_UNCONSTRAINED),
                    other => other,
                }
            }
            "sign" | "signum" => {
                arity((1, 1))?;
                require_numeric(arg_tys[0], name)?;
                match arg_tys[0] {
                    SqlType::Numeric(_) => SqlType::Numeric(NUMERIC_UNCONSTRAINED),
                    // PG: sign(int|real|float) returns float8.
                    _ => SqlType::Float,
                }
            }
            "trunc" => {
                arity((1, 2))?;
                require_numeric(arg_tys[0], name)?;
                if arg_tys.len() == 2 && !arg_tys[1].is_integer() && arg_tys[1] != SqlType::Null {
                    return type_error("trunc digits must be a long");
                }
                // PG has no trunc(float8|real, integer) (42883): the
                // two-argument form exists only for numeric, and
                // integer arguments resolve to it.
                if arg_tys.len() == 2 && matches!(arg_tys[0], SqlType::Float | SqlType::Real) {
                    return Err(Error::UndefinedFunction(format!(
                        "function trunc({}, integer) does not exist",
                        arg_tys[0]
                    )));
                }
                match arg_tys[0] {
                    SqlType::Numeric(_) => SqlType::Numeric(NUMERIC_UNCONSTRAINED),
                    SqlType::Float | SqlType::Real => SqlType::Float,
                    _ if arg_tys.len() == 2 => SqlType::Numeric(NUMERIC_UNCONSTRAINED),
                    // PG: one-argument trunc(int) returns float8.
                    _ => SqlType::Float,
                }
            }
            "log10" => {
                arity((1, 1))?;
                require_numeric(arg_tys[0], name)?;
                SqlType::Float
            }
            "substring" | "substr" => {
                arity((1, 3))?;
                if !is_textish(arg_tys[0]) {
                    return type_error(format!(
                        "{name} requires a text argument, got {}",
                        arg_tys[0]
                    ));
                }
                for ty in &arg_tys[1..] {
                    if !ty.is_integer() && *ty != SqlType::Null {
                        return type_error(format!("{name} start/length must be a long"));
                    }
                }
                SqlType::Text
            }
            "replace" => {
                arity((3, 3))?;
                for ty in &arg_tys {
                    if !is_textish(*ty) {
                        return type_error(format!("replace requires text arguments, got {ty}"));
                    }
                }
                SqlType::Text
            }
            "trim" | "btrim" | "ltrim" | "rtrim" => {
                arity((1, 2))?;
                for ty in &arg_tys {
                    if !is_textish(*ty) {
                        return type_error(format!("{name} requires text arguments, got {ty}"));
                    }
                }
                SqlType::Text
            }
            "strpos" => {
                arity((2, 2))?;
                for ty in &arg_tys {
                    if !is_textish(*ty) {
                        return type_error(format!("strpos requires text arguments, got {ty}"));
                    }
                }
                // PG `strpos` returns `integer`.
                SqlType::Int
            }
            "to_hex" => {
                arity((1, 1))?;
                if !arg_tys[0].is_integer() && arg_tys[0] != SqlType::Null {
                    return type_error("to_hex requires an integer argument");
                }
                SqlType::Text
            }
            "md5" => {
                arity((1, 1))?;
                if !is_textish(arg_tys[0]) {
                    return type_error("md5 requires a text argument");
                }
                SqlType::Text
            }
            "translate" => {
                arity((3, 3))?;
                for ty in &arg_tys {
                    if !is_textish(*ty) {
                        return type_error(format!("translate requires text arguments, got {ty}"));
                    }
                }
                SqlType::Text
            }
            "overlay" => {
                arity((3, 4))?;
                if !is_textish(arg_tys[0]) || !is_textish(arg_tys[1]) {
                    return type_error("overlay requires text arguments");
                }
                if !arg_tys[2].is_integer()
                    && arg_tys[2] != SqlType::Null
                    && !is_textish(arg_tys[2])
                {
                    return type_error("overlay FROM must be an integer");
                }
                if let Some(ty) = arg_tys.get(3) {
                    if !ty.is_integer() && *ty != SqlType::Null && !is_textish(*ty) {
                        return type_error("overlay FOR must be an integer");
                    }
                }
                SqlType::Text
            }
            "like_escape" | "ilike_escape" => {
                arity((3, 3))?;
                for ty in &arg_tys {
                    if !is_textish(*ty) {
                        return type_error(format!("{name} requires text arguments, got {ty}"));
                    }
                }
                SqlType::Bool
            }
            "similar_to" | "not_similar_to" => {
                arity((2, 3))?;
                for ty in &arg_tys {
                    if !is_textish(*ty) {
                        return type_error(format!("SIMILAR TO requires text arguments, got {ty}"));
                    }
                }
                SqlType::Bool
            }
            "encode" | "decode" => {
                return unsupported("encode()/decode() require BYTEA, which this engine does not support; use to_hex()/md5() for hex output")
            }
            "left" | "right" => {
                arity((2, 2))?;
                if !is_textish(arg_tys[0]) {
                    return type_error(format!(
                        "{name} requires a text argument, got {}",
                        arg_tys[0]
                    ));
                }
                if !arg_tys[1].is_integer() && arg_tys[1] != SqlType::Null {
                    return type_error(format!("{name} count must be a long"));
                }
                SqlType::Text
            }
            "date_part" => {
                arity((2, 2))?;
                if !is_textish(arg_tys[0]) {
                    return type_error("date_part field must be text");
                }
                if !is_timestampish(arg_tys[1]) && arg_tys[1] != SqlType::Interval {
                    return type_error(format!(
                        "date_part requires a timestamp argument, got {}",
                        arg_tys[1]
                    ));
                }
                SqlType::Float
            }
            "to_timestamp" => {
                arity((1, 2))?;
                if arg_tys.len() == 2 {
                    if !is_textish(arg_tys[0]) || !is_textish(arg_tys[1]) {
                        return type_error("to_timestamp(text, format) requires text arguments");
                    }
                } else {
                    require_numeric(arg_tys[0], name)?;
                }
                SqlType::TimestampTz
            }
            "regex_match" | "regex_match_ci" | "regex_not_match" | "regex_not_match_ci" => {
                arity((2, 2))?;
                if !is_textish(arg_tys[0]) || !is_textish(arg_tys[1]) {
                    return type_error(format!("{name} requires text arguments"));
                }
                SqlType::Bool
            }
            "acldefault" => {
                // pg_dump/pg_dumpall fetch acldefault(objtype, owner) to
                // decide whether to emit GRANT/REVOKE. We have no ACLs, so
                // a NULL default matches our NULL *acl columns.
                arity((2, 2))?;
                SqlType::Text
            }
            "format_type" => {
                arity((1, 2))?;
                SqlType::Text
            }
            "to_regtype" => {
                // The regtype OID is carried as a Long in catalog queries;
                // `::regtype::text` (used by psycopg's type query) casts to
                // Long then Text, both of which are already supported.
                arity((1, 1))?;
                SqlType::Long
            }
            "pg_encoding_to_char" => {
                arity((1, 1))?;
                SqlType::Text
            }
            "pg_tablespace_location" => {
                arity((1, 1))?;
                SqlType::Text
            }
            "getdatabaseencoding" => {
                arity((0, 0))?;
                SqlType::Text
            }
            "pg_char_to_encoding" => {
                arity((1, 1))?;
                SqlType::Long
            }
            "pg_size_pretty" => {
                arity((1, 1))?;
                SqlType::Text
            }
            "pg_database_size"
            | "pg_total_relation_size"
            | "pg_relation_size"
            | "pg_table_size"
            | "pg_indexes_size"
            | "pg_tablespace_size"
            | "pg_database_size_pretty" => {
                // pg_relation_size also has a (relid, fork) form.
                arity((1, 2))?;
                SqlType::Long
            }
            "quote_ident" | "quote_literal" => {
                arity((1, 1))?;
                if !is_textish(arg_tys[0]) && arg_tys[0] != SqlType::Null {
                    // quote_ident of non-text still renders via text view.
                }
                SqlType::Text
            }
            "array_to_string" => {
                arity((2, 3))?;
                SqlType::Text
            }
            "array_upper" | "array_length" => {
                arity((2, 2))?;
                SqlType::Int
            }
            "generate_subscripts" => {
                // SRF used by SQLAlchemy reflection in a SELECT target list;
                // the scalar stub returns the first subscript (Long).
                arity((2, 3))?;
                SqlType::Long
            }
            "cardinality" => {
                arity((1, 1))?;
                SqlType::Int
            }
            "string_to_array" => {
                arity((2, 3))?;
                SqlType::Array(1009)
            }
            "array_position" => {
                arity((2, 3))?;
                SqlType::Int
            }
            "array_cat" => {
                // PostgreSQL `array_cat(anyarray, anyarray)` takes
                // exactly two arguments; the result element type is
                // the unified element type of both operands (H5).
                arity((2, 2))?;
                array_result_ty(&[
                    array_arg_elem_of(arg_tys[0]),
                    array_arg_elem_of(arg_tys[1]),
                ])?
            }
            "array_append" => {
                arity((2, 2))?;
                array_result_ty(&[array_arg_elem_of(arg_tys[0]), arg_tys[1]])?
            }
            "array_prepend" => {
                arity((2, 2))?;
                array_result_ty(&[arg_tys[0], array_arg_elem_of(arg_tys[1])])?
            }
            "array_remove" => {
                arity((2, 2))?;
                array_result_ty(&[array_arg_elem_of(arg_tys[0])])?
            }
            // Internal window-EXCLUDE wrappers (planned directly by
            // `plan_function` when they carry OVER; a bare call is
            // meaningless).
            "__esuyo_win_exclude_current_row" | "__esuyo_win_exclude_group"
            | "__esuyo_win_exclude_ties" => {
                return type_error(
                    "window EXCLUDE wrapper is only valid on a call with OVER",
                );
            }
            // Internal `||` array operators (planned directly by
            // `plan_binary`; arms here keep direct calls typed).
            "__array_cat_op" => {
                arity((2, 2))?;
                array_result_ty(&[
                    array_arg_elem_of(arg_tys[0]),
                    array_arg_elem_of(arg_tys[1]),
                ])?
            }
            "__array_append_op" => {
                arity((2, 2))?;
                array_result_ty(&[array_arg_elem_of(arg_tys[0]), arg_tys[1]])?
            }
            "__array_prepend_op" => {
                arity((2, 2))?;
                array_result_ty(&[arg_tys[0], array_arg_elem_of(arg_tys[1])])?
            }
            "current_setting" => {
                arity((1, 2))?;
                SqlType::Text
            }
            "set_config" => {
                arity((3, 3))?;
                SqlType::Text
            }
            "tableoid" => {
                // Internal scalar backing the `alias.tableoid`
                // substitution in pg_compat (identity over the
                // substituted oid literal). Typed Int: OID-valued
                // columns are read as i32 by clients (r9).
                arity((1, 1))?;
                SqlType::Int
            }
            "pg_get_userbyid" => {
                arity((1, 1))?;
                SqlType::Text
            }
            "has_table_privilege"
            | "has_any_column_privilege"
            | "has_column_privilege"
            | "has_database_privilege"
            | "has_schema_privilege"
            | "has_type_privilege"
            | "has_sequence_privilege" => {
                arity((1, 4))?;
                SqlType::Bool
            }
            "pg_table_is_visible"
            | "pg_type_is_visible"
            | "pg_function_is_visible"
            | "pg_operator_is_visible"
            | "pg_opclass_is_visible"
            | "pg_collation_is_visible"
            | "pg_conversion_is_visible"
            | "pg_ts_config_is_visible"
            | "pg_ts_dict_is_visible"
            | "pg_ts_parser_is_visible"
            | "pg_ts_template_is_visible"
            | "pg_opfamily_is_visible"
            | "pg_statistics_obj_is_visible" => {
                arity((1, 1))?;
                SqlType::Bool
            }
            _ if name.ends_with("_is_visible") => {
                arity((1, 1))?;
                SqlType::Bool
            }
            "obj_description"
            | "shobj_description"
            | "col_description"
            | "pg_get_constraintdef" => {
                arity((1, 2))?;
                SqlType::Text
            }
            "pg_get_expr" => {
                // pg_get_expr(node, relid[, pretty]) — psql's column
                // stage passes all three arguments.
                arity((2, 3))?;
                SqlType::Text
            }
            "pg_get_statisticsobjdef_columns" | "pg_get_partkeydef" => {
                arity((1, 1))?;
                SqlType::Text
            }
            "pg_get_partition_constraintdef" => {
                arity((1, 2))?;
                SqlType::Text
            }
            "pg_get_serial_sequence" => {
                arity((2, 2))?;
                SqlType::Text
            }
            "pg_describe_object" => {
                arity((3, 3))?;
                SqlType::Text
            }
            "pg_partition_ancestors" => {
                arity((1, 1))?;
                SqlType::Long
            }
            "pg_partition_tree" | "pg_options_to_table" | "ts_token_type" => {
                // Set-returning in FROM position in real queries; as a
                // scalar these stubs return NULL (no rows exist here).
                arity((1, 1))?;
                SqlType::Text
            }
            "pg_relation_is_publishable" | "pg_has_role" => {
                arity((1, 3))?;
                SqlType::Bool
            }
            "unnest" => {
                arity((1, 1))?;
                arg_tys.first().copied().unwrap_or(SqlType::Text)
            }
            "pg_get_indexdef" => {
                arity((1, 3))?;
                SqlType::Text
            }
            "__array_elem" => {
                arity((2, 2))?;
                SqlType::Long
            }
            "__expandarray_record" => {
                arity((2, 2))?;
                SqlType::Text
            }
            "pg_get_function_result"
            | "pg_get_function_arguments"
            | "pg_get_function_identity_arguments"
            | "pg_get_functiondef"
            | "pg_get_keywords"
            | "pg_get_statisticsobjdef"
            | "pg_get_publicationdef" => {
                arity((1, 1))?;
                SqlType::Text
            }
            "pg_get_triggerdef" | "pg_get_ruledef" | "pg_get_viewdef" => {
                arity((1, 2))?;
                SqlType::Text
            }
            "version" | "current_database" | "current_schema" => {
                arity((0, 0))?;
                SqlType::Text
            }
            "pg_backend_pid" => {
                arity((0, 0))?;
                SqlType::Long
            }
            "pg_notify" => {
                arity((2, 2))?;
                SqlType::Text
            }
            "pg_notification_queue_usage" => {
                arity((0, 0))?;
                SqlType::Float
            }
            "pg_listening_channels" => {
                arity((0, 0))?;
                SqlType::Text
            }
            "pg_cancel_backend" | "pg_terminate_backend" => {
                arity((1, 1))?;
                SqlType::Bool
            }
            "current_user" | "current_role" | "session_user" | "user" => {
                arity((0, 1))?;
                SqlType::Text
            }
            // --- scalar_extra: maths -------------------------------------
            "log" => {
                arity((1, 2))?;
                for ty in &arg_tys {
                    require_numeric(*ty, name)?;
                }
                SqlType::Float
            }
            "cbrt" | "sin" | "cos" | "tan" | "asin" | "acos" | "atan" => {
                arity((1, 1))?;
                require_numeric(arg_tys[0], name)?;
                SqlType::Float
            }
            "atan2" => {
                arity((2, 2))?;
                require_numeric(arg_tys[0], name)?;
                require_numeric(arg_tys[1], name)?;
                SqlType::Float
            }
            "pi" | "random" => {
                arity((0, 0))?;
                SqlType::Float
            }
            "width_bucket" => {
                arity((4, 4))?;
                for ty in &arg_tys[..3] {
                    require_numeric(*ty, name)?;
                }
                if !arg_tys[3].is_integer() && arg_tys[3] != SqlType::Null {
                    return type_error("width_bucket bucket count must be an integer");
                }
                SqlType::Long
            }
            "mod" | "div" => {
                arity((2, 2))?;
                require_numeric(arg_tys[0], name)?;
                require_numeric(arg_tys[1], name)?;
                if arg_tys[0].is_integer() && arg_tys[1].is_integer() {
                    SqlType::Long
                } else if matches!(arg_tys[0], SqlType::Numeric(_))
                    || matches!(arg_tys[1], SqlType::Numeric(_))
                {
                    SqlType::Numeric(NUMERIC_UNCONSTRAINED)
                } else {
                    SqlType::Float
                }
            }
            // --- scalar_extra: null / conditional ------------------------
            "iif" => {
                arity((3, 3))?;
                if arg_tys[0] != SqlType::Bool && arg_tys[0] != SqlType::Null {
                    return type_error("iif condition must be boolean");
                }
                if !comparable(arg_tys[1], arg_tys[2]) {
                    return type_error("iif result branches are not comparable");
                }
                unify_types(&[arg_tys[1], arg_tys[2]])?
            }
            // --- scalar_extra: strings -----------------------------------
            "split_part" => {
                arity((3, 3))?;
                if !is_textish(arg_tys[0]) || !is_textish(arg_tys[1]) {
                    return type_error("split_part text and delimiter must be text");
                }
                if !arg_tys[2].is_integer() && arg_tys[2] != SqlType::Null {
                    return type_error("split_part field must be an integer");
                }
                SqlType::Text
            }
            "lpad" | "rpad" => {
                arity((2, 3))?;
                if !is_textish(arg_tys[0]) {
                    return type_error(format!("{name} text must be text"));
                }
                if !arg_tys[1].is_integer() && arg_tys[1] != SqlType::Null {
                    return type_error(format!("{name} length must be an integer"));
                }
                if arg_tys.len() == 3 && !is_textish(arg_tys[2]) {
                    return type_error(format!("{name} fill must be text"));
                }
                SqlType::Text
            }
            "reverse" => {
                arity((1, 1))?;
                if !is_textish(arg_tys[0]) {
                    return type_error("reverse requires a text argument");
                }
                SqlType::Text
            }
            "repeat" => {
                arity((2, 2))?;
                if !is_textish(arg_tys[0]) {
                    return type_error("repeat text must be text");
                }
                if !arg_tys[1].is_integer() && arg_tys[1] != SqlType::Null {
                    return type_error("repeat count must be an integer");
                }
                SqlType::Text
            }
            "starts_with" => {
                arity((2, 2))?;
                if !is_textish(arg_tys[0]) || !is_textish(arg_tys[1]) {
                    return type_error("starts_with requires text arguments");
                }
                SqlType::Bool
            }
            "regexp_replace" => {
                arity((3, 4))?;
                for ty in &arg_tys[..3] {
                    if !is_textish(*ty) {
                        return type_error("regexp_replace requires text arguments");
                    }
                }
                if arg_tys.len() == 4 && !is_textish(arg_tys[3]) {
                    return type_error("regexp_replace flags must be text");
                }
                SqlType::Text
            }
            "regexp_match" => {
                arity((2, 3))?;
                if !is_textish(arg_tys[0]) || !is_textish(arg_tys[1]) {
                    return type_error("regexp_match requires text arguments");
                }
                if arg_tys.len() == 3 && !is_textish(arg_tys[2]) {
                    return type_error("regexp_match flags must be text");
                }
                // PostgreSQL returns text[]; this engine has no array
                // type, so the array literal text is returned instead.
                SqlType::Text
            }
            // --- scalar_extra: time --------------------------------------
            "current_date" => {
                arity((0, 0))?;
                SqlType::Date
            }
            "date" => {
                arity((1, 1))?;
                if !is_timestampish(arg_tys[0]) {
                    return type_error(format!("date requires a timestamp, got {}", arg_tys[0]));
                }
                SqlType::Date
            }
            "time_bucket" | "timestamp_floor" => {
                arity((2, 2))?;
                if !is_textish(arg_tys[0]) {
                    return type_error("time_bucket interval must be text");
                }
                if !is_timestampish(arg_tys[1]) {
                    return type_error("time_bucket requires a timestamp argument");
                }
                if arg_tys[1] == SqlType::TimestampTz {
                    SqlType::TimestampTz
                } else {
                    SqlType::Timestamp
                }
            }
            "date_bin" => {
                arity((3, 3))?;
                if !is_textish(arg_tys[0]) {
                    return type_error("date_bin stride must be text");
                }
                if !is_timestampish(arg_tys[1]) || !is_timestampish(arg_tys[2]) {
                    return type_error("date_bin source and origin must be timestamps");
                }
                if arg_tys[1] == SqlType::TimestampTz {
                    SqlType::TimestampTz
                } else {
                    SqlType::Timestamp
                }
            }
            "xbar" | "bar" => {
                arity((2, 2))?;
                if is_timestampish(arg_tys[1]) {
                    if !is_textish(arg_tys[0]) {
                        return type_error(format!("{name} time interval must be text"));
                    }
                    SqlType::Timestamp
                } else {
                    require_numeric(arg_tys[0], name)?;
                    require_numeric(arg_tys[1], name)?;
                    if arg_tys[0].is_integer() && arg_tys[1].is_integer() {
                        SqlType::Long
                    } else {
                        SqlType::Float
                    }
                }
            }
            "to_char" => {
                arity((2, 2))?;
                // PG has to_char overloads for timestamp, interval and
                // numeric/integer/real/double inputs.
                let ok_first = is_timestampish(arg_tys[0])
                    || arg_tys[0] == SqlType::Interval
                    || arg_tys[0] == SqlType::Date
                    || arg_tys[0] == SqlType::Time
                    || arg_tys[0].is_numeric()
                    || arg_tys[0] == SqlType::Null;
                if !ok_first || !is_textish(arg_tys[1]) {
                    return type_error("to_char requires (timestamp|numeric, text)");
                }
                SqlType::Text
            }
            "to_date" => {
                arity((2, 2))?;
                if !is_textish(arg_tys[0]) || !is_textish(arg_tys[1]) {
                    return type_error("to_date requires (text, text)");
                }
                SqlType::Date
            }
            "make_date" => {
                arity((3, 3))?;
                for ty in &arg_tys {
                    if !ty.is_integer() && *ty != SqlType::Null {
                        return type_error("make_date requires integer arguments");
                    }
                }
                SqlType::Date
            }
            "make_time" => {
                arity((3, 3))?;
                for ty in &arg_tys[..2] {
                    if !ty.is_integer() && *ty != SqlType::Null {
                        return type_error("make_time requires integer hour and minute");
                    }
                }
                if !arg_tys[2].is_numeric() && arg_tys[2] != SqlType::Null {
                    return type_error("make_time requires a numeric second");
                }
                SqlType::Time
            }
            "make_timestamp" => {
                arity((6, 6))?;
                for ty in &arg_tys[..5] {
                    if !ty.is_integer() && *ty != SqlType::Null {
                        return type_error("make_timestamp requires integer year..minute");
                    }
                }
                require_numeric(arg_tys[5], name)?;
                SqlType::Timestamp
            }
            "make_timestamptz" => {
                arity((6, 7))?;
                for ty in &arg_tys[..5] {
                    if !ty.is_integer() && *ty != SqlType::Null {
                        return type_error("make_timestamptz requires integer year..minute");
                    }
                }
                require_numeric(arg_tys[5], name)?;
                if arg_tys.len() == 7 && !is_textish(arg_tys[6]) && arg_tys[6] != SqlType::Null {
                    return type_error("make_timestamptz zone must be text");
                }
                SqlType::TimestampTz
            }
            "make_interval" => {
                // Positional form (named notation is reordered
                // before this match); omitted trailing args are 0.
                arity((0, 7))?;
                for (i, ty) in arg_tys.iter().enumerate() {
                    let ok = if i == 6 {
                        ty.is_numeric() || *ty == SqlType::Null
                    } else {
                        ty.is_integer() || *ty == SqlType::Null
                    };
                    if !ok {
                        return type_error(format!("make_interval argument {}: {ty}", i + 1));
                    }
                }
                SqlType::Interval
            }
            "age" => {
                // PostgreSQL has `age(timestamp, timestamp)` and
                // `age(timestamp)`; `age(interval)` does not exist and
                // is reported as 42883, not an arity type error.
                if arg_tys.len() == 1 && arg_tys[0] == SqlType::Interval {
                    return Err(Error::UndefinedFunction(
                        "function age(interval) does not exist".into(),
                    ));
                }
                arity((2, 2))?;
                let ok_pair = (is_timestampish(arg_tys[0]) && is_timestampish(arg_tys[1]))
                    || (arg_tys[0] == SqlType::Interval
                        && arg_tys[1] == SqlType::Interval);
                if !ok_pair {
                    return type_error(format!(
                        "age requires two timestamp or two interval arguments, got {} and {}",
                        arg_tys[0], arg_tys[1]
                    ));
                }
                SqlType::Interval
            }
            "datediff" => {
                arity((3, 3))?;
                if !is_textish(arg_tys[0]) {
                    return type_error("datediff unit must be text");
                }
                if !is_timestampish(arg_tys[1]) || !is_timestampish(arg_tys[2]) {
                    return type_error("datediff requires timestamp arguments");
                }
                SqlType::Long
            }
            "second" | "seconds" => {
                arity((1, 1))?;
                if !is_timestampish(arg_tys[0]) {
                    return type_error(format!("{name} requires a timestamp argument"));
                }
                SqlType::Float
            }
            "year" | "month" | "day" | "hour" | "minute" => {
                arity((1, 1))?;
                if !is_timestampish(arg_tys[0]) {
                    return type_error(format!("{name} requires a timestamp argument"));
                }
                SqlType::Long
            }
            other => return unsupported(format!("function {other}")),
        };
        // `extract`/`date_part` on TIMESTAMPTZ/TIME need the child's
        // planned type (session-zone / time-of-day semantics), which
        // the scalar function path cannot see: lower to Expr::Extract.
        if (name == "extract" || name == "date_part")
            && args.len() == 2
            && matches!(arg_tys[1], SqlType::TimestampTz | SqlType::Time)
        {
            if let Expr::Literal(Value::Text(field)) = &args[0] {
                let field = field.to_ascii_lowercase();
                super::value::validate_extract_unit(&field, arg_tys[1], name == "date_part")?;
                let inner = args.into_iter().nth(1).expect("two args");
                let ex = Expr::Extract {
                    field,
                    expr: Box::new(inner),
                };
                return Ok(if name == "date_part" {
                    Expr::Cast {
                        expr: Box::new(ex),
                        target: SqlType::Float,
                    }
                } else {
                    ex
                });
            }
        }
        Ok(Expr::Function {
            name: name.to_string(),
            args,
            ty,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn engine_with(setup: &[&str]) -> crate::Engine {
        let e = crate::Engine::in_memory();
        for s in setup {
            e.execute(s).expect("setup statement");
        }
        e
    }

    /// Standard table: ts(1, TIMESTAMP), sym(2, SYMBOL), n(3, LONG).
    fn std_engine() -> crate::Engine {
        engine_with(&["CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)"])
    }

    /// Clustered table: ts(1), sym(2, clustered), n(3).
    fn clustered_engine() -> crate::Engine {
        engine_with(&["CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG) CLUSTER BY (sym)"])
    }

    fn plan_sql(e: &crate::Engine, sql: &str) -> Result<LogicalPlan> {
        let (stmt, extras) = e.parse_one(sql)?;
        e.plan_parsed(&stmt, extras)
    }

    fn alter_plan(e: &crate::Engine, sql: &str) -> AlterPlan {
        match plan_sql(e, sql).expect("plan") {
            LogicalPlan::Alter(p) => *p,
            other => panic!("expected Alter plan for {sql:?}, got {other:?}"),
        }
    }

    fn plan_err(e: &crate::Engine, sql: &str) -> Error {
        match plan_sql(e, sql) {
            Err(err) => err,
            Ok(p) => panic!("expected plan error for {sql:?}, got {p:?}"),
        }
    }

    #[test]
    fn builtin_registry_names_refused_at_create() {
        // Review N3: enumerate the engine's builtin registry
        // (scalar/window dispatch names + every aggregate name)
        // and require CREATE to refuse each one as a collision.
        let e = crate::Engine::in_memory();
        for name in builtin_function_names() {
            let sql =
                format!("CREATE FUNCTION \"{name}\"(x BIGINT) RETURNS BIGINT AS $$ SELECT x $$");
            let err = e
                .execute(&sql)
                .expect_err(&format!("builtin name {name:?} must be refused"));
            assert!(
                err.to_string().contains("collides"),
                "builtin name {name:?}: unexpected error: {err}"
            );
        }
        // The `*_is_visible` wildcard family is refused too.
        let err = e
            .execute(
                "CREATE FUNCTION pg_custom_is_visible(x BIGINT) RETURNS BIGINT AS $$ SELECT x $$",
            )
            .expect_err("_is_visible names must be refused");
        assert!(
            err.to_string().contains("collides"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn add_column_assigns_next_id_and_default() {
        let e = std_engine();
        let p = alter_plan(&e, "ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5");
        assert_eq!(p.table, "t");
        assert_eq!(p.expected_version, 1);
        assert!(!p.noop && !p.repair_only && !p.if_table_exists);
        assert_eq!(p.ops, vec![AlterOp::AddColumn { id: 4 }]);
        assert_eq!(
            p.actions,
            vec![AlterAction::AddColumn {
                column: "px".to_string(),
                column_id: 4,
                ty: ColumnType::Float,
                default: Some(ColumnDefault::Float(1.5)),
            }]
        );
        let ids: Vec<u32> = p.final_schema.iter().map(|c| c.id).collect();
        assert_eq!(ids, vec![1, 2, 3, 4]);
        assert_eq!(p.final_schema[3].default, Some(ColumnDefault::Float(1.5)));
        assert_eq!(p.final_cluster_by, None);
    }

    #[test]
    fn drop_then_add_same_name_gets_fresh_id() {
        let e = std_engine();
        let p = alter_plan(&e, "ALTER TABLE t DROP COLUMN n, ADD COLUMN n2 LONG");
        assert_eq!(
            p.ops,
            vec![AlterOp::DropColumn { id: 3 }, AlterOp::AddColumn { id: 4 }]
        );
        let names: Vec<&str> = p.final_schema.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, vec!["ts", "sym", "n2"]);
        let ids: Vec<u32> = p.final_schema.iter().map(|c| c.id).collect();
        assert_eq!(ids, vec![1, 2, 4]);
    }

    #[test]
    fn drop_multiple_columns_one_op_each() {
        let e = std_engine();
        let p = alter_plan(&e, "ALTER TABLE t DROP COLUMN sym, DROP COLUMN n");
        assert_eq!(
            p.ops,
            vec![AlterOp::DropColumn { id: 2 }, AlterOp::DropColumn { id: 3 }]
        );
        assert_eq!(p.final_schema.len(), 1);
    }

    #[test]
    fn drop_column_if_exists_skips_missing_column() {
        let e = std_engine();
        // IF EXISTS on a missing column: no ops, schema unchanged.
        let p = alter_plan(&e, "ALTER TABLE t DROP COLUMN IF EXISTS nope");
        assert!(p.ops.is_empty() && p.actions.is_empty());
        assert_eq!(
            p.final_schema
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>(),
            vec!["ts", "sym", "n"]
        );
        // Without IF EXISTS the unknown-column error stays.
        assert!(matches!(
            plan_err(&e, "ALTER TABLE t DROP COLUMN nope"),
            Error::UnknownColumn(_)
        ));
        // Inside a multi-action ALTER: only the present column is
        // dropped; the later action still sees the correct schema.
        let p = alter_plan(
            &e,
            "ALTER TABLE t DROP COLUMN IF EXISTS nope, DROP COLUMN n, ADD COLUMN q LONG",
        );
        assert_eq!(
            p.ops,
            vec![AlterOp::DropColumn { id: 3 }, AlterOp::AddColumn { id: 4 }]
        );
        assert_eq!(
            p.final_schema
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>(),
            vec!["ts", "sym", "q"]
        );
    }

    #[test]
    fn set_and_drop_default_are_schema_only() {
        let e = std_engine();
        let p = alter_plan(&e, "ALTER TABLE t ALTER COLUMN n SET DEFAULT 7");
        assert!(p.ops.is_empty(), "SET DEFAULT emits no WAL op: {:?}", p.ops);
        assert_eq!(
            p.actions,
            vec![AlterAction::SetDefault {
                column: "n".to_string(),
                column_id: 3,
                default: Some(ColumnDefault::Long(7)),
            }]
        );
        assert_eq!(p.final_schema[2].default, Some(ColumnDefault::Long(7)));
        assert!(!p.noop, "schema changed: not a noop");

        let p = alter_plan(&e, "ALTER TABLE t ALTER COLUMN n DROP DEFAULT");
        assert!(p.ops.is_empty());
        assert!(matches!(
            p.actions.as_slice(),
            [AlterAction::DropDefault { column_id: 3, .. }]
        ));
        // Default was already absent: nothing changed -> noop.
        assert!(p.noop);
    }

    #[test]
    fn retype_implicit_using_and_identity() {
        let e = std_engine();
        // Implicit long -> float.
        let p = alter_plan(&e, "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE");
        assert_eq!(
            p.ops,
            vec![AlterOp::RetypeColumn {
                id: 3,
                using_sql: None
            }]
        );
        assert_eq!(p.final_schema[2].ty, ColumnType::Float);
        // With USING (any pairing, expression text preserved).
        let p = alter_plan(
            &e,
            "ALTER TABLE t ALTER COLUMN n SET DATA TYPE DOUBLE USING n * 2",
        );
        assert_eq!(
            p.ops,
            vec![AlterOp::RetypeColumn {
                id: 3,
                using_sql: Some("n * 2".to_string())
            }]
        );
        // Identity without USING records nothing.
        let p = alter_plan(&e, "ALTER TABLE t ALTER COLUMN n TYPE LONG");
        assert!(p.ops.is_empty() && p.actions.is_empty() && p.noop);
    }

    #[test]
    fn retype_designated_guards() {
        let e = std_engine();
        assert!(matches!(
            plan_err(&e, "ALTER TABLE t ALTER COLUMN ts SET DATA TYPE LONG"),
            Error::Unsupported(_)
        ));
        assert!(matches!(
            plan_err(
                &e,
                "ALTER TABLE t ALTER COLUMN ts SET DATA TYPE TIMESTAMP USING ts"
            ),
            Error::Unsupported(_)
        ));
        // Identity retype of the designated column without USING: noop.
        let p = alter_plan(&e, "ALTER TABLE t ALTER COLUMN ts TYPE TIMESTAMP");
        assert!(p.noop && p.ops.is_empty());
    }

    #[test]
    fn cluster_guards() {
        let e = clustered_engine();
        assert!(matches!(
            plan_err(&e, "ALTER TABLE t DROP COLUMN sym"),
            Error::DependentColumn(_)
        ));
        assert!(matches!(
            plan_err(&e, "ALTER TABLE t ALTER COLUMN sym SET DATA TYPE LONG"),
            Error::DependentColumn(_)
        ));
        // DROP CLUSTERED alone clears the marker (custom forms are
        // whole-statement, so it cannot combine with DROP COLUMN).
        let p = alter_plan(&e, "ALTER TABLE t DROP CLUSTERED sym");
        assert_eq!(p.ops, vec![AlterOp::SetClustered { col_id: None }]);
        assert_eq!(p.final_cluster_by, None);
    }

    #[test]
    fn custom_form_plans() {
        let e = clustered_engine();
        // COPY COLUMN: dst is a NEW column (design §4.4) — fresh id,
        // appended, type from src, no default.
        let p = alter_plan(&e, "ALTER TABLE t COPY COLUMN n TO n_copy");
        assert_eq!(
            p.ops,
            vec![AlterOp::CopyColumn {
                dst_id: 4,
                src_id: 3
            }]
        );
        assert!(matches!(
            p.actions.as_slice(),
            [AlterAction::CopyColumn {
                src_id: 3,
                dst_id: 4,
                dst,
                ..
            }] if dst == "n_copy"
        ));
        assert_eq!(p.final_schema.len(), 4);
        assert_eq!(p.final_schema[3].name, "n_copy");
        assert_eq!(p.final_schema[3].ty, ColumnType::Long);
        assert_eq!(p.final_schema[3].default, None);
        // COPY onto an existing name (including src itself) is a
        // duplicate-column error (42701).
        assert!(matches!(
            plan_err(&e, "ALTER TABLE t COPY COLUMN n TO sym"),
            Error::DuplicateColumn(_)
        ));
        assert!(matches!(
            plan_err(&e, "ALTER TABLE t COPY COLUMN n TO n"),
            Error::DuplicateColumn(_)
        ));
        // RENAME COLUMN: metadata-only, no WAL op.
        let p = alter_plan(&e, "ALTER TABLE t RENAME COLUMN n TO qty");
        assert!(p.ops.is_empty());
        assert!(matches!(
            p.actions.as_slice(),
            [AlterAction::RenameColumn {
                column,
                column_id: 3,
                new_name,
            }] if column == "n" && new_name == "qty"
        ));
        assert_eq!(p.final_schema[2].name, "qty");
        assert_eq!(p.final_schema[2].id, 3);
        // Collision (case-insensitive) and self-rename.
        assert!(matches!(
            plan_err(&e, "ALTER TABLE t RENAME COLUMN n TO SYM"),
            Error::DuplicateColumn(_)
        ));
        let p = alter_plan(&e, "ALTER TABLE t RENAME COLUMN n TO n");
        assert!(p.noop && p.ops.is_empty() && p.actions.is_empty());
        // SET / DROP SORTED on the designated column.
        let p = alter_plan(&e, "ALTER TABLE t SET SORTED ts");
        assert_eq!(p.ops, vec![AlterOp::SetSortedCol { id: 1 }]);
        let p = alter_plan(&e, "ALTER TABLE t DROP SORTED ts");
        assert_eq!(p.ops, vec![AlterOp::ClearSortedCol { id: 1 }]);
        // SET GROUPED on a symbol column.
        let p = alter_plan(&e, "ALTER TABLE t SET GROUPED sym");
        assert_eq!(p.ops, vec![AlterOp::SetGrouped { id: 2 }]);
        // REORDER keeping the designated position.
        let p = alter_plan(&e, "ALTER TABLE t REORDER COLUMNS (ts, n, sym)");
        assert!(p.ops.is_empty());
        let names: Vec<&str> = p.final_schema.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, vec!["ts", "n", "sym"]);
        assert_eq!(p.final_cluster_by, Some(2));
        assert!(matches!(
            p.actions.as_slice(),
            [AlterAction::ReorderColumns { .. }]
        ));
        // REPAIR PARTITIONS.
        let p = alter_plan(&e, "ALTER TABLE t REPAIR PARTITIONS");
        assert!(p.repair_only && !p.noop && p.ops.is_empty());
        assert_eq!(p.actions, vec![AlterAction::RepairPartitions]);
        assert_eq!(
            p.final_schema
                .iter()
                .map(|c| c.name.as_str())
                .collect::<Vec<_>>(),
            vec!["ts", "sym", "n"]
        );
    }

    #[test]
    fn rename_plans() {
        let e = std_engine();
        match plan_sql(&e, "ALTER TABLE t RENAME TO t2").expect("plan") {
            LogicalPlan::RenameTable { old, new } => {
                assert_eq!(old, "t");
                assert_eq!(new, "t2");
            }
            other => panic!("expected RenameTable, got {other:?}"),
        }
        // Rename to self: noop Alter plan.
        let p = alter_plan(&e, "ALTER TABLE t RENAME TO t");
        assert!(p.noop && p.ops.is_empty() && p.actions.is_empty());
        // Mixed with other operations: Unsupported.
        assert!(matches!(
            plan_err(&e, "ALTER TABLE t RENAME TO t2, ADD COLUMN x LONG"),
            Error::Unsupported(_)
        ));
        // Missing source without IF EXISTS.
        assert!(matches!(
            plan_err(&e, "ALTER TABLE nope RENAME TO t2"),
            Error::TableNotFound(_)
        ));
        // Missing source with IF EXISTS: noop plan.
        let p = alter_plan(&e, "ALTER TABLE IF EXISTS nope RENAME TO t2");
        assert!(p.noop && p.if_table_exists);
    }

    #[test]
    fn rename_to_existing_rejected() {
        let e = engine_with(&[
            "CREATE TABLE t (ts TIMESTAMP, n LONG)",
            "CREATE TABLE other (ts TIMESTAMP, n LONG)",
        ]);
        assert!(matches!(
            plan_err(&e, "ALTER TABLE t RENAME TO other"),
            Error::TableExists(_)
        ));
    }

    #[test]
    fn if_exists_missing_table_noop() {
        let e = std_engine();
        assert!(matches!(
            plan_err(&e, "ALTER TABLE nope ADD COLUMN x LONG"),
            Error::TableNotFound(_)
        ));
        let p = alter_plan(&e, "ALTER TABLE IF EXISTS nope ADD COLUMN x LONG");
        assert!(p.noop && p.if_table_exists && p.final_schema.is_empty());
        assert_eq!(p.table, "nope");
    }

    #[test]
    fn default_volatile_and_bad_cast_rejected() {
        let e = std_engine();
        // now() is volatile: it is stored as a per-row expression
        // default in the enforcement state, not frozen at plan time.
        let p = alter_plan(&e, "ALTER TABLE t ALTER COLUMN ts SET DEFAULT now()");
        assert_eq!(p.final_schema[0].default, None);
        assert_eq!(p.enforcement.expr_defaults.len(), 1);
        assert_eq!(p.enforcement.expr_defaults[0].1, "now()");
        assert!(!p.noop);
        // Expression defaults must be assignable to the column type.
        assert!(matches!(
            plan_err(&e, "ALTER TABLE t ALTER COLUMN n SET DEFAULT now()"),
            Error::TypeError(_)
        ));
        // Bad cast under INSERT rules (push_typed): TypeError.
        assert!(matches!(
            plan_err(&e, "ALTER TABLE t ALTER COLUMN n SET DEFAULT 'abc'"),
            Error::TypeError(_)
        ));
        // Column references are not constants (plan_value_expr has no
        // columns to resolve against).
        assert!(plan_sql(&e, "ALTER TABLE t ALTER COLUMN n SET DEFAULT sym").is_err());
        // Division by zero surfaces as an evaluation error.
        assert!(plan_sql(&e, "ALTER TABLE t ALTER COLUMN n SET DEFAULT 1 / 0").is_err());
        // NULL literal clears / means no default.
        let p = alter_plan(&e, "ALTER TABLE t ALTER COLUMN n SET DEFAULT NULL");
        assert_eq!(p.final_schema[2].default, None);
    }

    #[test]
    fn guards_for_add_timestamp_and_reorder() {
        let e = engine_with(&[
            "CREATE TABLE t (ts TIMESTAMP, sym SYMBOL, n LONG)",
            "CREATE TABLE tless (a LONG, b SYMBOL)",
        ]);
        // First TIMESTAMP on a ts-less table would silently become
        // designated: DependentColumn (design §4.7).
        assert!(matches!(
            plan_err(&e, "ALTER TABLE tless ADD COLUMN ts2 TIMESTAMP"),
            Error::DependentColumn(_)
        ));
        //...but a second TIMESTAMP on a table that has a designated
        // column is fine.
        let p = alter_plan(&e, "ALTER TABLE t ADD COLUMN ts2 TIMESTAMP");
        assert_eq!(p.final_schema[3].ty, ColumnType::Timestamp);
        // REORDER: length, unknown, duplicate, designated moves.
        for sql in [
            "ALTER TABLE t REORDER COLUMNS (ts, sym)",
            "ALTER TABLE t REORDER COLUMNS (ts, sym, nope)",
            "ALTER TABLE t REORDER COLUMNS (ts, sym, sym)",
            "ALTER TABLE t REORDER COLUMNS (sym, ts, n)",
        ] {
            assert!(
                matches!(plan_err(&e, sql), Error::InvalidName(_)),
                "expected InvalidName for {sql:?}"
            );
        }
    }

    #[test]
    fn drop_designated_and_unknown_rejected() {
        let e = std_engine();
        assert!(matches!(
            plan_err(&e, "ALTER TABLE t DROP COLUMN ts"),
            Error::DependentColumn(_)
        ));
        assert!(matches!(
            plan_err(&e, "ALTER TABLE t DROP COLUMN nope"),
            Error::UnknownColumn(_)
        ));
        assert!(matches!(
            plan_err(&e, "ALTER TABLE t SET SORTED n"),
            Error::Unsupported(_)
        ));
        assert!(matches!(
            plan_err(&e, "ALTER TABLE t SET GROUPED n"),
            Error::InvalidName(_)
        ));
        assert!(matches!(
            plan_err(&e, "ALTER TABLE t SET CLUSTERED n"),
            Error::InvalidName(_)
        ));
        assert!(matches!(
            plan_err(&e, "ALTER TABLE t DROP CLUSTERED n"),
            Error::Unsupported(_)
        ));
        // Implicit retype not in the §4.4 matrix: TypeError.
        assert!(matches!(
            plan_err(&e, "ALTER TABLE t ALTER COLUMN sym SET DATA TYPE LONG"),
            Error::TypeError(_)
        ));
        assert!(matches!(
            plan_err(&e, "ALTER TABLE t ALTER COLUMN n SET DATA TYPE SYMBOL"),
            Error::TypeError(_)
        ));
        // USING result type not pushable: TypeError.
        assert!(matches!(
            plan_err(
                &e,
                "ALTER TABLE t ALTER COLUMN n SET DATA TYPE TIMESTAMP USING sym"
            ),
            Error::TypeError(_)
        ));
    }

    #[test]
    fn execute_alter_applies_on_mem_engine() {
        // B5: execution landed — ALTERs apply (mem transform here;
        // disk + replication paths are covered in
        // tests/schema_alter.rs).
        let e = std_engine();
        e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1)")
            .expect("insert");
        e.execute("ALTER TABLE t ADD COLUMN px DOUBLE DEFAULT 1.5")
            .expect("add column applies");
        let p = alter_plan(&e, "ALTER TABLE t ADD COLUMN px2 DOUBLE");
        assert_eq!(p.ops, vec![AlterOp::AddColumn { id: 5 }]);
        assert_eq!(p.expected_version, 2);
        e.execute("ALTER TABLE t COPY COLUMN n TO n_copy")
            .expect("copy column applies");
        e.execute("ALTER TABLE t REPAIR PARTITIONS")
            .expect("repair applies");
        e.execute("ALTER TABLE t RENAME TO t2")
            .expect("rename applies");
        assert!(matches!(
            e.execute("SELECT * FROM t"),
            Err(Error::TableNotFound(_))
        ));
        e.execute("INSERT INTO t2 VALUES ('2026-12-11 11:00:00', 'B', 2, 2.5, 2)")
            .expect("insert into renamed table works");
    }

    // --- DELETE planning (design §2.1/§24 task 2) ---

    fn delete_plan(e: &crate::Engine, sql: &str) -> (String, Option<Expr>, BTreeSet<usize>) {
        match plan_sql(e, sql).expect("plan delete") {
            LogicalPlan::Delete {
                table,
                where_expr,
                referenced_cols,
                ..
            } => (table, where_expr, referenced_cols),
            other => panic!("expected Delete plan for {sql:?}, got {other:?}"),
        }
    }

    #[test]
    fn delete_plans_supported_forms() {
        let e = std_engine();
        // Bare form and MySQL-style without FROM keyword (§2.1).
        for sql in ["DELETE FROM t", "DELETE t"] {
            let (table, where_expr, referenced) = delete_plan(&e, sql);
            assert_eq!(table, "t", "{sql}");
            assert!(where_expr.is_none(), "{sql}");
            assert!(referenced.is_empty(), "{sql}");
        }
        // Unqualified, table-qualified, alias-qualified references
        // all resolve to schema column `n` (index 2).
        for sql in [
            "DELETE FROM t WHERE n > 1",
            "DELETE FROM t WHERE t.n > 1",
            "DELETE FROM t AS x WHERE x.n > 1",
            "DELETE FROM t x WHERE x.n > 1",
        ] {
            let (table, where_expr, referenced) = delete_plan(&e, sql);
            assert_eq!(table, "t", "{sql}");
            assert!(where_expr.is_some(), "{sql}");
            assert_eq!(referenced, BTreeSet::from([2]), "{sql}");
        }
        // Multi-column predicate collects every referenced column.
        let (_, _, referenced) = delete_plan(&e, "DELETE FROM t WHERE n > 1 AND sym = 'AAPL'");
        assert_eq!(referenced, BTreeSet::from([1, 2]));
        // Unknown table / column are planner errors (§2.5).
        assert!(matches!(
            plan_err(&e, "DELETE FROM nope WHERE n > 1"),
            Error::TableNotFound(_)
        ));
        assert!(matches!(
            plan_err(&e, "DELETE FROM t WHERE nope > 1"),
            Error::UnknownColumn(_)
        ));
        // Non-boolean WHERE is a type error, as in SELECT.
        assert!(matches!(
            plan_err(&e, "DELETE FROM t WHERE n"),
            Error::TypeError(_)
        ));
    }

    #[test]
    fn delete_plans_returning_forms() {
        let e = std_engine();
        let returning = |sql: &str| -> Vec<ProjectionItem> {
            match plan_sql(&e, sql).expect("plan delete returning") {
                LogicalPlan::Delete { returning, .. } => returning,
                other => panic!("expected Delete plan for {sql:?}, got {other:?}"),
            }
        };
        // Column list, `*`, table-qualified `*`, expressions and aliases
        // share the INSERT RETURNING planner (correct projected types).
        let list = returning("DELETE FROM t WHERE n > 1 RETURNING n, sym, n + 1 AS nx");
        assert_eq!(
            list.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
            vec!["n", "sym", "nx"]
        );
        assert_eq!(list[2].expr.ty(), SqlType::Long);
        let star = returning("DELETE FROM t RETURNING *");
        assert_eq!(star.len(), 3);
        assert_eq!(
            star.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
            vec!["ts", "sym", "n"]
        );
        // Alias-qualified RETURNING resolves against the target alias.
        let aliased = returning("DELETE FROM t AS x WHERE x.n > 0 RETURNING x.n AS kept, x.sym");
        assert_eq!(
            aliased.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
            vec!["kept", "sym"]
        );
        // Unknown column in RETURNING is a planner error, before any delete.
        assert!(matches!(
            plan_err(&e, "DELETE FROM t RETURNING nope"),
            Error::UnknownColumn(_)
        ));
    }

    #[test]
    fn delete_rejects_unsupported_clauses() {
        let e = std_engine();
        // Clauses the generic parser surfaces on the Delete node:
        // each must be Unsupported at plan time (§2.1/D10), never a
        // silent approximation. (A plain `DELETE... USING <table>`
        // is supported now — see tests/keyed_tables.rs.)
        for sql in [
            "DELETE FROM t, t WHERE n > 1",
            "DELETE FROM t AS x JOIN t AS y ON x.n = y.n WHERE x.n > 1",
        ] {
            match plan_err(&e, sql) {
                Error::Unsupported(msg) => {
                    assert!(!msg.is_empty(), "{sql}");
                }
                other => panic!("expected Unsupported for {sql:?}, got {other:?}"),
            }
        }
        // MySQL-flavoured LIMIT / multi-table lists may be rejected
        // by the parser before planning depending on dialect
        // surface; either way they must error, never plan.
        for sql in [
            "DELETE FROM t WHERE n > 1 LIMIT 1",
            "DELETE FROM t WHERE n > 1 ORDER BY n LIMIT 1",
            "DELETE t FROM t WHERE n > 1",
        ] {
            assert!(plan_sql(&e, sql).is_err(), "must reject: {sql}");
        }
        // Aggregates, windows and subqueries in WHERE are rejected
        // exactly as in a SELECT WHERE (§2.1).
        assert!(plan_sql(&e, "DELETE FROM t WHERE count(*) > 1").is_err());
        assert!(matches!(
            plan_err(&e, "DELETE FROM t WHERE row_number() OVER () > 1"),
            Error::Unsupported(_)
        ));
        match plan_err(&e, "DELETE FROM t WHERE n IN (SELECT n FROM t)") {
            Error::Unsupported(msg) => assert!(msg.contains("subquer"), "{msg}"),
            other => panic!("expected Unsupported subquery, got {other:?}"),
        }
        assert!(matches!(
            plan_err(&e, "DELETE FROM t WHERE EXISTS (SELECT 1 FROM t)"),
            Error::Unsupported(_)
        ));
    }

    #[test]
    fn delete_parameterised_predicate_plans_and_mem_executor_succeeds() {
        let e = std_engine();
        e.execute("INSERT INTO t VALUES ('2026-12-11 10:00:00', 'A', 1)")
            .expect("insert");
        // Parameter binding and execution work on a mem engine (task 11).
        match e.execute_params_typed("DELETE FROM t WHERE n > $1", &[Value::Long(0)], &[]) {
            Ok(crate::QueryResult::Command {
                tag,
                rows_affected: 1,
            }) => assert_eq!(tag, "DELETE"),
            other => panic!("expected DELETE 1, got {other:?}"),
        }
        // The row is gone; a second DELETE deletes nothing.
        match e.execute("DELETE FROM t WHERE n > 0") {
            Ok(crate::QueryResult::Command {
                rows_affected: 0, ..
            }) => {}
            other => panic!("expected DELETE 0, got {other:?}"),
        }
        // Engine still usable after the delete.
        e.execute("INSERT INTO t VALUES ('2026-12-11 11:00:00', 'B', 2)")
            .expect("insert still works");
        e.execute("SELECT COUNT(*) FROM t")
            .expect("select still works");
    }

    // -------------------------------------------------------------------
    // N5 (D4): decimal literals are `numeric`, but are folded to float at
    // planning time only when paired with a DOUBLE/REAL operand, so the
    // vectorised float kernels keep their fast path (design §8.2).
    // -------------------------------------------------------------------

    fn n5_select_plan(e: &crate::Engine, sql: &str) -> SelectPlan {
        match plan_sql(e, sql).expect("plan") {
            LogicalPlan::Select(qp) => match *qp {
                QueryPlan::Select(sel) => *sel,
                other => panic!("expected QueryPlan::Select for {sql:?}, got {other:?}"),
            },
            other => panic!("expected LogicalPlan::Select for {sql:?}, got {other:?}"),
        }
    }

    /// A decimal literal compared with a float column must be folded to
    /// float, or every row goes through decimal comparison.
    #[test]
    fn n5_float_predicates_hold_no_numeric_literal() {
        let e = std_engine();
        e.execute("CREATE TABLE f (ts TIMESTAMP, px DOUBLE, r REAL)")
            .expect("create");
        let mut slow = Vec::new();
        for filter in [
            "px > 1.5",
            "px > -1.5",
            "1.5 < px",
            "r = 1.5",
            "px BETWEEN -1.0 AND 2.0",
            "px IN (1.5, 2.5)",
            "px IN (-1.5, 2)",
            "px > 1.5 + 1.0",
            "px * 1.1 > 2",
            "px > 1.5 AND r < -0.5",
            "abs(px - 1.0) < 0.5",
            "coalesce(px, 0.0) > 1.0",
            "CASE WHEN px > 1.0 THEN px ELSE 0.0 END > 2.0",
        ] {
            let sql = format!("SELECT ts FROM f WHERE {filter}");
            let plan = format!("{:?}", plan_sql(&e, &sql).expect(filter));
            if plan.contains("Numeric(") {
                slow.push(filter);
            }
        }
        assert!(slow.is_empty(), "numeric left in: {slow:?}");
    }

    /// An integer column compared with a decimal constant folds to an
    /// exactly-equivalent integer constant, so it keeps the vectorised
    /// integer kernel without losing numeric exactness.
    #[test]
    fn n5_integer_predicates_fold_to_exact_integer_constants() {
        let e = std_engine();
        e.execute("CREATE TABLE q (ts TIMESTAMP, qty LONG)")
            .expect("create");
        for filter in [
            "qty > 2.5",
            "qty >= -1.5",
            "qty < 2.5",
            "qty <= -1.5",
            "qty = 2.0",
            "qty <> 2.5",
            "qty IN (1.5, 2)",
            "qty BETWEEN 0.5 AND 9.5",
            "2.5 < qty",
            "-1.5 <= qty",
        ] {
            let sql = format!("SELECT ts FROM q WHERE {filter}");
            let plan = format!("{:?}", plan_sql(&e, &sql).expect(filter));
            assert!(
                !plan.contains("Numeric("),
                "integer predicate left numeric: {filter} -> {plan}"
            );
        }
    }

    #[test]
    fn n5_decimal_literal_is_numeric_in_projection() {
        let e = std_engine();
        let sel = n5_select_plan(&e, "SELECT 1.5");
        assert_eq!(
            sel.projection[0].expr,
            Expr::Literal(Value::Numeric(Decimal::parse("1.5").unwrap())),
            "decimal literal must type as numeric, not float"
        );
        // Exponent form is numeric too.
        let sel = n5_select_plan(&e, "SELECT 1e2");
        assert!(matches!(
            sel.projection[0].expr,
            Expr::Literal(Value::Numeric(_))
        ));
        // In-range integer literals stay int8/Long.
        let sel = n5_select_plan(&e, "SELECT 42");
        assert_eq!(sel.projection[0].expr, Expr::Literal(Value::Long(42)));
        // Integer literals beyond i64 promote to numeric.
        let sel = n5_select_plan(&e, "SELECT 9223372036854775808");
        assert!(matches!(
            sel.projection[0].expr,
            Expr::Literal(Value::Numeric(_))
        ));
    }

    #[test]
    fn n5_decimal_literals_stay_numeric_for_numeric_pair() {
        let e = std_engine();
        let sel = n5_select_plan(&e, "SELECT 0.1 + 0.2");
        match &sel.projection[0].expr {
            Expr::Binary { left, right, .. } => {
                assert!(
                    matches!(&**left, Expr::Literal(Value::Numeric(_))),
                    "left must stay numeric: {left:?}"
                );
                assert!(
                    matches!(&**right, Expr::Literal(Value::Numeric(_))),
                    "right must stay numeric: {right:?}"
                );
            }
            other => panic!("expected binary expr, got {other:?}"),
        }
    }

    #[test]
    fn n5_decimal_literal_folds_to_float_for_float_column() {
        let e = engine_with(&["CREATE TABLE f (ts TIMESTAMP, px DOUBLE, r REAL)"]);
        // Arithmetic: px + 1.5 -> right literal folded to Float.
        let sel = n5_select_plan(&e, "SELECT px + 1.5 FROM f");
        match &sel.projection[0].expr {
            Expr::Binary { right, .. } => assert!(
                matches!(&**right, Expr::Literal(Value::Float(_))),
                "float column + decimal literal must fold to float: {right:?}"
            ),
            other => panic!("expected binary expr, got {other:?}"),
        }
        // Predicate: px > 1.5 -> comparison literal folded to Float.
        let sel = n5_select_plan(&e, "SELECT px FROM f WHERE px > 1.5");
        let where_expr = sel.where_expr.expect("where expr");
        match where_expr {
            Expr::Binary { right, .. } => assert!(
                matches!(&*right, Expr::Literal(Value::Float(_))),
                "float column predicate literal must fold to float: {right:?}"
            ),
            other => panic!("expected binary where expr, got {other:?}"),
        }
        // REAL column folds too (typed Real stays Real on the column side;
        // the literal becomes Float as PG's implicit numeric->float8 cast).
        let sel = n5_select_plan(&e, "SELECT r + 2.5 FROM f");
        match &sel.projection[0].expr {
            Expr::Binary { right, .. } => assert!(
                matches!(&**right, Expr::Literal(Value::Float(_))),
                "real column + decimal literal must fold to float: {right:?}"
            ),
            other => panic!("expected binary expr, got {other:?}"),
        }
        // A numeric column paired with a decimal literal stays exact: no fold.
        let e2 = engine_with(&["CREATE TABLE n (ts TIMESTAMP, amt NUMERIC(10,2))"]);
        let sel = n5_select_plan(&e2, "SELECT amt + 0.1 FROM n");
        match &sel.projection[0].expr {
            Expr::Binary { right, .. } => assert!(
                matches!(&**right, Expr::Literal(Value::Numeric(_))),
                "numeric column + decimal literal must stay numeric: {right:?}"
            ),
            other => panic!("expected binary expr, got {other:?}"),
        }
    }
}
