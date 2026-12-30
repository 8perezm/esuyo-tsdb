use super::*;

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
        func: super::super::udf::UserFunction,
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
        def: super::super::indexes::IndexDef,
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
    pub calendar: Option<super::super::ts_syntax::SampleCalendar>,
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

pub(super) fn unsupported<T>(what: impl std::fmt::Display) -> Result<T> {
    Err(Error::Unsupported(what.to_string()))
}

pub(super) fn type_error<T>(what: impl std::fmt::Display) -> Result<T> {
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

/// The single identifier of a one-part object name.
pub(super) fn object_name_single(name: &sast::ObjectName) -> Result<String> {
    if name.0.len() == 1 {
        object_name_last(name)
    } else {
        unsupported(format!("expected a single name, got {name}"))
    }
}

/// Build combined columns for one base table.
pub(super) fn columns_from_schema(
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
pub(super) fn resolve_combined(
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
pub(super) fn outer_has(
    columns: &[CombinedColumn],
    qualifier: Option<&str>,
    ident: &sast::Ident,
) -> bool {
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
pub(super) fn validate_explicit_cast(
    from: SqlType,
    target: SqlType,
    is_literal: bool,
) -> Result<()> {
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
pub(super) fn serial_seq_id(table: &str, col_id: u32) -> u64 {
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
    pub(super) fn with_outer(&self, cols: &[CombinedColumn]) -> PlanCtx {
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

    pub(super) fn lookup_cte(&self, name: &str) -> Option<(&QueryPlan, &[String])> {
        let key = name.to_ascii_lowercase();
        self.ctes
            .iter()
            .rev()
            .find(|(n, _, _)| n.eq_ignore_ascii_case(&key))
            .map(|(_, q, cols)| (q, cols.as_slice()))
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
        super::super::ts_syntax::lock_cursor(&ts).set_scope_map(assigner.map);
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

/// Declared Symbol-column typmod marker for a CREATE/ALTER column
/// definition. Returns `None` for legacy SYMBOL
/// columns and non-Symbol types.
pub(super) fn declared_symbol_typmod(dt: &sast::DataType) -> Option<i32> {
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
pub(super) fn constraint_index_columns(
    cols: &[sast::IndexColumn],
    what: &str,
) -> Result<Vec<String>> {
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
pub(super) fn unique_constraint_parts(
    uq: &sast::UniqueConstraint,
) -> Result<(Option<String>, Vec<String>)> {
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

/// Read `AUTO_REFRESH` from a `WITH (…)` option list on the
/// `CREATE [MATERIALIZED] VIEW` AST (`None` when absent).
pub(super) fn matview_auto_refresh_from_options(
    options: &sast::CreateTableOptions,
) -> Result<Option<u64>> {
    let opts = match options {
        sast::CreateTableOptions::With(o) | sast::CreateTableOptions::Options(o) => o,
        _ => return Ok(None),
    };
    for opt in opts {
        if let sast::SqlOption::KeyValue { key, value } = opt {
            if key.to_string().eq_ignore_ascii_case("auto_refresh") {
                let secs = super::super::matview::parse_auto_refresh_secs(&value.to_string())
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

/// Id of the designated timestamp column (first TIMESTAMP), if any.
pub(super) fn designated_col_id(schema: &[ColumnDef]) -> Option<u32> {
    schema
        .iter()
        .find(|c| c.is_timestamp_column())
        .map(|c| c.id)
}

/// Working-schema column lookup: exact name first, then
/// case-insensitive (mirrors expression column resolution).
pub(super) fn find_working(schema: &[ColumnDef], name: &str) -> Option<usize> {
    schema.iter().position(|c| c.name == name).or_else(|| {
        schema
            .iter()
            .position(|c| c.name.eq_ignore_ascii_case(name))
    })
}

pub(super) fn resolve_working(schema: &[ColumnDef], name: &str) -> Result<usize> {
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
pub(super) fn implicit_retype_ok(from: ColumnType, to: ColumnType) -> bool {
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

pub(super) fn wall_now_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

/// How a DEFAULT expression was classified: a typed constant that
/// freezes into the schema, or a volatile expression text that must
/// be evaluated per inserted row (stored in the enforcement state).
pub(super) enum ClassifiedDefault {
    Const(Option<ColumnDefault>),
    Expr(String),
}

/// Whether a planned expression contains a volatile function call
/// (`now()`, `random()`, `nextval()`, …) that must not freeze at
/// plan time.
pub(super) fn planned_has_volatile(expr: &Expr) -> bool {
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
    Some(super::super::seq_functions::resolve(engine, arg).map(|(id, _)| id))
}

/// Classify a DEFAULT expression for a column of (`ty`, `typmod`):
/// constant expressions freeze into a typed [`ColumnDefault`]
/// (existing behaviour); `nextval('<seq>')` resolves to the serial
/// allocation path; other volatile expressions (`now()`,
/// `clock_timestamp()`, `random()`, …) are stored as expression
/// text and evaluated per row. Column references, aggregates,
/// windows and subqueries are refused.
pub(super) fn classify_default(
    engine: &crate::Engine,
    ty: ColumnType,
    typmod: i32,
    expr_ast: &AstExpr,
    dict: &super::super::SymSnapshot,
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
    if !super::super::constraints::distinct_column_exprs(&planned).is_empty() {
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
pub(super) fn reject_nonconstant_expr(
    expr: &Expr,
    allow_columns: bool,
    context: &str,
) -> Result<()> {
    reject_nonconstant_expr_opts(expr, allow_columns, false, context)
}

pub(super) fn reject_nonconstant_expr_opts(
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

/// Parse a single-entry `TableWithJoins` list (exactly one plain
/// table, no joins) — the only `FROM`/`USING` source shape this
/// engine accepts (see USER-GUIDE). Returns the combined columns for
/// the named table (alias applied) plus the table name.
pub(super) fn parse_single_plain_source(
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
pub(super) fn plan_combined_expr(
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

/// Whether an AST expression is the bare, unquoted `DEFAULT` keyword.
/// sqlparser's generic dialect (used by this engine) parses it as an
/// identifier; a quoted `"default"` is a real column reference and must
/// keep resolving as one.
pub(super) fn is_default_expr(ast: &AstExpr) -> bool {
    matches!(ast, AstExpr::Identifier(id)
        if id.quote_style.is_none() && id.value.eq_ignore_ascii_case("default"))
}

/// Plan one `VALUES` expression: a constant expression with no columns,
/// no aliases and no aggregates.
pub(super) fn plan_value_expr(
    engine: &crate::Engine,
    ast: &AstExpr,
    ctx: &PlanCtx,
) -> Result<Expr> {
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

pub(super) fn plan_query(
    engine: &crate::Engine,
    query: &sast::Query,
    ctx: &PlanCtx,
) -> Result<QueryPlan> {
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
    let mut lock_specs: Vec<super::super::locks::LockSpec> = Vec::new();
    for lc in &query.locks {
        let mode = match lc.lock_type {
            sast::LockType::Update => super::super::locks::LockMode::Update,
            sast::LockType::Share => super::super::locks::LockMode::Share,
        };
        let of = match &lc.of {
            Some(name) => Some(object_name_last(name)?),
            None => None,
        };
        let wait = match lc.nonblock {
            None => super::super::locks::LockWait::Wait,
            Some(sast::NonBlock::Nowait) => super::super::locks::LockWait::NoWait,
            Some(sast::NonBlock::SkipLocked) => super::super::locks::LockWait::SkipLocked,
        };
        lock_specs.push(super::super::locks::LockSpec { mode, of, wait });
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
pub(super) fn query_ast_references_table(q: &sast::Query, name: &str) -> bool {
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

/// Count FROM-position references to `name` in one set expression
/// (see [`query_ast_references_table`]).
pub(super) fn count_table_refs_set_expr(e: &sast::SetExpr, name: &str) -> usize {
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

pub(super) fn plan_query_body(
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

/// Whether a combined column name matches `name` (exact, then
/// case-insensitive).
pub(super) fn combined_name_matches(col: &CombinedColumn, name: &str) -> bool {
    col.name == name || col.name.eq_ignore_ascii_case(name)
}

/// Binding-syntax prechecks shared by scalar/table UDF calls
/// (review F12): positional arguments may not follow named ones
/// (PostgreSQL errors), and a named argument may not repeat.
/// Unknown named arguments are reported by the caller against
/// the candidate set (the name may exist on another overload).
pub(super) fn check_binding_syntax(func: &str, raw: &[(Option<String>, AstExpr)]) -> Result<()> {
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

/// Plan one table factor (base table, CTE reference, derived table or
/// parenthesised join) into a source node plus its output schema.
/// Plan a generated SELECT (used by PIVOT/UNPIVOT lowering). The SQL is
/// produced by this crate, never by the client, but is still parsed and
/// validated by the ordinary planner so result types/Describe match
/// hand-written queries.
pub(super) fn plan_synthetic_query(
    engine: &crate::Engine,
    sql: &str,
    ctx: &PlanCtx,
) -> Result<QueryPlan> {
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
pub(super) fn plan_table_sample(sample: &sast::TableSampleKind) -> Result<TableSamplePlan> {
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

/// Output schema of a binary join: concatenation, except that `USING`
/// columns on the right are merged into (dropped in favour of) the
/// left side's.
pub(super) fn join_output_columns(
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
pub(super) const MAX_JOIN_CHAIN: usize = 256;

/// Flatten top-level `AND` conjuncts (iterative, left-to-right).
pub(super) fn top_conjuncts<'a>(expr: &'a Expr, out: &mut Vec<&'a Expr>) {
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

pub(super) fn expr_col_set(expr: &Expr) -> BTreeSet<usize> {
    let mut out = BTreeSet::new();
    expr.collect_columns(&mut out);
    out
}

/// Expand a bare-column ASOF/LT key list (`ON (sym[, px])`, #259)
/// into the conjunction of same-named left/right equalities —
/// identical to planning the qualified form by hand. Each name
/// must resolve uniquely on both sides; a name missing from a side
/// or ambiguous within a side is a type error.
pub(super) fn build_bare_asof_on(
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

/// Reject bare right-side columns outside aggregates in a WINDOW JOIN
/// projection / HAVING / ORDER BY expression.
pub(super) fn check_no_bare_right_columns(expr: &Expr, lwidth: usize) -> Result<()> {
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

pub(super) fn resolve_named_column(columns: &[CombinedColumn], name: &str) -> Result<usize> {
    columns
        .iter()
        .position(|c| combined_name_matches(c, name))
        .ok_or_else(|| Error::UnknownColumn(name.to_string()))
}

pub(super) fn check_wildcard_options(opts: &sast::WildcardAdditionalOptions) -> Result<()> {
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

pub(super) fn expand_wildcard(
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
pub(super) fn default_output_name(ast: &AstExpr, planned: &Expr) -> String {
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
pub(super) fn const_u64_literal(ast: &AstExpr) -> Option<u64> {
    match ast {
        AstExpr::Nested(inner) => const_u64_literal(inner),
        AstExpr::Value(v) => match &**v {
            sast::Value::Number(text, _) => text.trim().parse::<u64>().ok(),
            _ => None,
        },
        _ => None,
    }
}

pub(super) fn parse_frame_bound_ast(bound: &sast::WindowFrameBound) -> Result<FrameBound> {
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
            if super::super::pg_compat::interval_literal_ns(ast).is_some()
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
            if super::super::pg_compat::interval_literal_ns(ast).is_some()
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

pub(super) fn parse_range_bound_ast(
    bound: &sast::WindowFrameBound,
    order_ty: SqlType,
) -> Result<FrameBound> {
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

/// Plan a `GROUP BY` / `ORDER BY` item: ordinals and output aliases clone
/// the referenced projection expression; anything else is planned as a
/// normal expression (aliases still visible when `allow_agg` contexts
/// request them via the planner's alias mode).
pub(super) fn plan_group_or_order_expr(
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

pub(super) fn plan_order_by_with(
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
        // `LIMIT $1::int` / `LIMIT 2::bigint` (#605): parameter
        // substitution leaves the value inside the cast, and
        // PostgreSQL accepts an integer-cast LIMIT expression.
        // Non-integer casts (`::text`, `::float8`) keep the error.
        AstExpr::Cast {
            expr: inner,
            data_type,
            ..
        } => match sql_type_from_data_type(data_type) {
            Ok(SqlType::Short) | Ok(SqlType::Int) | Ok(SqlType::Long) => const_limit_value(inner),
            _ => type_error("LIMIT/OFFSET must be an integer constant"),
        },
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

pub(super) fn parse_limit_clause(clause: &sast::LimitClause) -> Result<(Option<usize>, usize)> {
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

/// Plan `lhs || rhs` as an array operation when either operand is
/// array-typed (H5). PostgreSQL overloads: `anyarray || anyarray`
/// (concatenate), `anyarray || anyelement` (append) and
/// `anyelement || anyarray` (prepend). A bare untyped text/NULL
/// literal beside an array is resolved by PostgreSQL as an *array*
/// operand (so `ARRAY['a'] || 'b'` is a malformed-array-literal
/// error and `ARRAY[1] || NULL` concatenates a NULL array), while a
/// typed text/NULL (`'b'::text`, `text_col`, `NULL::int`) is an
/// element. Returns `None` for the plain text-concatenation path.
pub(super) fn plan_array_concat_op(left: Expr, right: Expr) -> Result<Option<Expr>> {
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

/// If `ast` is the marked bare interval-IN operand inserted by the
/// pre-parser (`__interval_in_257 '<string>'`, issues #257/#275/#276
/// — optionally as the first literal of a pure string-literal `||`
/// chain it wrapped), return the folded string. With
/// `require_marker=false` an unmarked pure string literal/concat
/// also folds: reference engine B treats a parenthesised single
/// string operand (`ts IN ('2026-12-11')`) exactly like the bare
/// form on a timestamp left side (probed differentially), while a
/// multi-element list keeps ordinary IN meaning.
pub(super) fn bare_interval_in_literal(ast: &AstExpr, require_marker: bool) -> Option<String> {
    fn fold(ast: &AstExpr, has_marker: &mut bool) -> Option<String> {
        match ast {
            AstExpr::Nested(inner) => fold(inner, has_marker),
            AstExpr::Value(v) => v.clone().into_string(),
            AstExpr::TypedString(ts)
                if ts
                    .data_type
                    .to_string()
                    .eq_ignore_ascii_case(super::super::ts_syntax::INTERVAL_IN_MARKER) =>
            {
                *has_marker = true;
                ts.value.clone().into_string()
            }
            // sqlparser parses a single custom type prefix as a
            // `Prefixed` literal rather than a `TypedString`.
            AstExpr::Prefixed { prefix, value }
                if prefix
                    .value
                    .eq_ignore_ascii_case(super::super::ts_syntax::INTERVAL_IN_MARKER) =>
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
/// known (issues #257/#275/#276, DATE left sides in #284): a
/// TIMESTAMP/TIMESTAMPTZ/DATE left side becomes exactly the
/// hand-written half-open range (so partition pruning sees the same
/// conjuncts); every other type keeps ordinary single-string IN
/// equality, as reference engine B does — never a range compare.
pub(super) fn lower_bare_interval_in(left: Expr, lit: &str, negated: bool) -> Result<Expr> {
    let ty = left.ty();
    if matches!(
        ty,
        SqlType::Timestamp | SqlType::TimestampTz | SqlType::Date
    ) {
        let (lo, hi) = super::super::ts_syntax::parse_interval_literal(lit)?;
        // A DATE left side holding midnight stamps: a range exactly
        // one day wide is exactly equality to its first day, so keep
        // the pre-#284 equality lowering (and its fast path) for that
        // shape instead of two range compares.
        if ty == SqlType::Date && hi.checked_sub(lo) == Some(crate::sql::value::NS_PER_DAY) {
            return Ok(Expr::InList {
                expr: Box::new(left),
                list: vec![Expr::Literal(Value::Date(lo))],
                negated,
            });
        }
        // TIMESTAMP bounds stay text literals exactly as a
        // hand-written range plans them (partition pruning and
        // EXPLAIN see the identical conjuncts); TIMESTAMPTZ bounds
        // are the UTC instants directly; DATE bounds are date values
        // on the same nanosecond range (a DATE left side holds
        // midnight stamps, so a sub-day range end compares exactly).
        let bound = |ns: i64| {
            Expr::Literal(match ty {
                SqlType::Timestamp => Value::Text(format_timestamp_ns_precision(ns, 9)),
                SqlType::TimestampTz => Value::TimestampTz(ns),
                _ => Value::Date(ns),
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
