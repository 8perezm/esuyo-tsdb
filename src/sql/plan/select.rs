use super::*;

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
    pub locks: Vec<super::super::locks::LockSpec>,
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

/// Assigns pre-parser scope ids to AST `Select` nodes by a
/// hand-written preorder traversal (which enumerates SELECTs in
/// textual order, mirroring the pre-parser's SELECT-token order).
/// sqlparser's `Visitor` derive is unavailable offline (`sqlparser_derive`
/// 0.7 is not in the local registry), so this walks the subset of the
/// AST that can contain a `Select`: statements, queries, FROM clauses
/// and expressions. Exotic subtrees the planner rejects anyway
/// (e.g. JSON_TABLE columns) are only shallowly walked.
pub(super) struct ScopeAssigner {
    pub(super) map: HashMap<usize, usize>,
    pub(super) next: usize,
}

impl ScopeAssigner {
    pub(super) fn new() -> Self {
        ScopeAssigner {
            map: HashMap::new(),
            next: 0,
        }
    }

    pub(super) fn statement(&mut self, stmt: &sast::Statement) {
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

    pub(super) fn query(&mut self, q: &sast::Query) {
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

    pub(super) fn select(&mut self, select: &sast::Select) {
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

    pub(super) fn order_by(&mut self, order_by: &sast::OrderBy) {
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

    pub(super) fn expr(&mut self, expr: &sast::Expr) {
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

/// Whether a planned expression contains a subquery node
/// (scalar / `IN` / `EXISTS`). Mirrors the iterative traversals in
/// [`Expr::contains_aggregate`] (subquery interiors are not entered:
/// the subquery itself is the hit). DELETE predicates reject
/// subqueries at plan time (design §2.1).
pub(super) fn expr_contains_subquery(expr: &Expr) -> bool {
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

/// Parse one plain-table `TableFactor` (optional alias + column
/// aliases): returns `(table name, qualifier, underlying, col_aliases)`.
/// Shared by `UPDATE … FROM` / `DELETE … USING` target and source
/// parsing; every other factor shape is a clear
/// [`Error::Unsupported`].
pub(super) fn parse_plain_table_factor(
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

pub(super) fn table_with_joins_ast_references_table(t: &sast::TableWithJoins, name: &str) -> bool {
    table_factor_ast_references_table(&t.relation, name)
        || t.joins
            .iter()
            .any(|j| table_factor_ast_references_table(&j.relation, name))
}

pub(super) fn count_table_refs_table_with_joins(t: &sast::TableWithJoins, name: &str) -> usize {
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

/// Attach locking clauses to the innermost `SelectPlan` of a
/// planned query (derived-table rewrites wrap the real select).
/// Locking clauses on set operations are refused, as in
/// PostgreSQL.
pub(super) fn attach_lock_specs(
    qp: &mut QueryPlan,
    specs: Vec<super::super::locks::LockSpec>,
) -> Result<()> {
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
                Some(
                    super::super::locks::LockMode::Share | super::super::locks::LockMode::KeyShare,
                ) => "FOR SHARE",
                _ => "FOR UPDATE",
            };
            unsupported(format!(
                "{clause} is not allowed with UNION/INTERSECT/EXCEPT"
            ))
        }
    }
}

/// Apply a parenthesized query's outer ORDER BY / LIMIT to an inner plan.
pub(super) fn apply_outer_order_limit(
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

/// Post-planning rewrites that need the finished `SelectPlan`:
/// `DISTINCT ON` (row_number window + outer filter) and
/// `ROLLUP`/`CUBE`/`GROUPING SETS` (per-leg clones folded as
/// `UNION ALL`). Plain plans get their `GROUPING()` calls folded
/// to literals. Called at both `plan_select` sites.
pub(super) fn finalize_select_plan(mut plan: SelectPlan) -> Result<QueryPlan> {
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
            super::super::table_decorations::refuse_dropped_table_decorations(factor)?;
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
                super::super::tvf::rewrite(engine, &mut stmt)?;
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
            super::super::table_decorations::refuse_dropped_table_decorations(table)?;
            let (_, inner_cols) = plan_table_factor(engine, table, ctx)?;
            let names: Vec<String> = inner_cols.iter().map(|c| c.name.clone()).collect();
            let sql = super::super::pivot::pivot_sql(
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
            super::super::table_decorations::refuse_dropped_table_decorations(table)?;
            let (_, inner_cols) = plan_table_factor(engine, table, ctx)?;
            let names: Vec<String> = inner_cols.iter().map(|c| c.name.clone()).collect();
            let sql = super::super::pivot::unpivot_sql(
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
        let mut window_spec: Option<super::super::ts_syntax::WindowJoinSpec> = None;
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
            match super::super::ts_syntax::lock_cursor(&ctx.ts).pop_asof_or_window() {
                Some(super::super::ts_syntax::AsOfOrWindowSpec::Asof(spec)) => {
                    tolerance_ns = spec.tolerance_ns;
                    strict = spec.strict;
                    bare_cols = spec.bare_cols;
                    if spec.splice {
                        join_type = JoinType::Splice;
                    }
                }
                Some(super::super::ts_syntax::AsOfOrWindowSpec::Window(spec)) => {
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
    pub(super) source: Option<Box<SourcePlan>>,
    /// Output schema of the source.
    pub(super) columns: Vec<CombinedColumn>,
    /// Legacy single-table name, when on the fast path.
    pub(super) table: Option<String>,
    /// Legacy single-table schema, when on the fast path.
    pub(super) schema: Vec<ColumnDef>,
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
pub(super) fn plan_select(
    engine: &crate::Engine,
    select: &sast::Select,
    order_by_opt: Option<&sast::OrderBy>,
    limit_clause_opt: Option<&sast::LimitClause>,
    ctx: &PlanCtx,
) -> Result<SelectPlan> {
    let scope = {
        let cursor = super::super::ts_syntax::lock_cursor(&ctx.ts);
        cursor.scope_for_select(select as *const sast::Select as usize)
    };
    let prev = super::super::ts_syntax::lock_cursor(&ctx.ts).enter_scope(scope);
    let result = plan_select_inner(engine, select, order_by_opt, limit_clause_opt, ctx);
    super::super::ts_syntax::lock_cursor(&ctx.ts).exit_scope(prev);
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
    let latest_spec = super::super::ts_syntax::lock_cursor(&ctx.ts).pop_latest();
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
    let sample_spec = super::super::ts_syntax::lock_cursor(&ctx.ts).pop_sample();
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
