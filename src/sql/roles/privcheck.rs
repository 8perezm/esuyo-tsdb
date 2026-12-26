use super::*;

/// R5-1: the ONE exhaustive privilege walk over a planned query tree.
///
/// A single recursive traversal of `QueryPlan` / `SelectPlan` /
/// `SourcePlan` / `Expr` collecting, in one pass:
/// * every real table/view a statement touches (`tables` + qualifier
///   map, for table-level checks),
/// * every column referenced per underlying table (`cols`, for
///   column-level SELECT grants) — from every expression slot of
///   every select (projection, WHERE, GROUP BY, HAVING, ORDER BY,
///   DISTINCT ON, aggregate and window arguments/keys), from join
///   `ON`/`USING`/window-join expressions, and crucially from
///   subqueries embedded in expressions at any depth (scalar, IN,
///   EXISTS, ANY/ALL) by recursing into their plans with their own
///   scope — the path the pre-R5-1 collector never visited, which
///   let `SELECT a, (SELECT b FROM t LIMIT 1) FROM t` leak column
///   `b` to a `SELECT(a)`-only role,
/// * every expanded view (`views`) for owner-rights checks.
///
/// Every match in the walk is exhaustive with no wildcard arm:
/// adding an `Expr`, `QueryPlan`, `SourcePlan`, aggregate/window
/// registry, or select-slot field without handling it here is a
/// compile error, so a future plan node cannot silently become a
/// new hiding place for ungranted columns. `eng` is optional:
/// callers that only need tables/qualifiers/views (lock checks)
/// pass `None` and join-ON column attribution (which needs table
/// schemas) is skipped.
pub(super) struct PrivCollector {
    pub(super) tables: Vec<String>,
    quals: HashMap<String, String>,
    pub(super) cols: HashMap<String, Vec<String>>,
    pub(super) views: Vec<(String, QueryPlan)>,
    pub(super) too_deep: bool,
}

impl PrivCollector {
    pub(super) fn new() -> Self {
        Self {
            tables: Vec::new(),
            quals: HashMap::new(),
            cols: HashMap::new(),
            views: Vec::new(),
            too_deep: false,
        }
    }

    fn add_table(&mut self, name: &str) {
        if !self.tables.iter().any(|t| t == name) {
            self.tables.push(name.to_string());
        }
    }

    fn add_col(&mut self, table: &str, col: &str) {
        if table.is_empty() {
            return;
        }
        let v = self.cols.entry(table.to_string()).or_default();
        if !v.iter().any(|c| c == col) {
            v.push(col.to_string());
        }
    }
}

const PRIV_WALK_MAX_DEPTH: usize = 256;

/// Entry point: walk a whole query plan into a fresh collector.
pub(super) fn priv_collect(eng: Option<&crate::Engine>, query: &QueryPlan) -> PrivCollector {
    let mut c = PrivCollector::new();
    priv_walk_query(eng, query, &mut c, 0);
    c
}

fn priv_walk_query(
    eng: Option<&crate::Engine>,
    query: &QueryPlan,
    c: &mut PrivCollector,
    depth: usize,
) {
    if depth > PRIV_WALK_MAX_DEPTH {
        c.too_deep = true;
        return;
    }
    match query {
        QueryPlan::Select(sel) => priv_walk_select(eng, sel, c, depth),
        QueryPlan::Union(u) => {
            priv_walk_query(eng, &u.left, c, depth + 1);
            priv_walk_query(eng, &u.right, c, depth + 1);
            for o in &u.order_by {
                priv_walk_expr(eng, &o.expr, c, depth + 1);
            }
        }
        QueryPlan::SetOp(s) => {
            priv_walk_query(eng, &s.left, c, depth + 1);
            priv_walk_query(eng, &s.right, c, depth + 1);
            for o in &s.order_by {
                priv_walk_expr(eng, &o.expr, c, depth + 1);
            }
        }
        QueryPlan::Values(v) => {
            // Non-literal cells can embed subqueries (main's flat
            // ValuesPlan); walk them like any other expression.
            for e in v.exprs.iter().flatten() {
                priv_walk_expr(eng, e, c, depth + 1);
            }
            for o in &v.order_by {
                priv_walk_expr(eng, &o.expr, c, depth + 1);
            }
        }
    }
}

/// Every expression slot of a select that can reference columns or
/// embed subqueries. Grouping sets and DISTINCT ON included; the
/// aggregate/window registries carry the arguments of the
/// `Expr::Aggregate`/`Expr::Window` references in projections.
fn priv_select_exprs(sel: &SelectPlan) -> Vec<&Expr> {
    let mut out: Vec<&Expr> = Vec::new();
    for p in &sel.projection {
        out.push(&p.expr);
    }
    if let Some(e) = &sel.where_expr {
        out.push(e);
    }
    for e in &sel.group_by {
        out.push(e);
    }
    for leg in &sel.grouping_sets {
        for e in leg {
            out.push(e);
        }
    }
    if let Some(e) = &sel.having {
        out.push(e);
    }
    for e in &sel.distinct_on {
        out.push(e);
    }
    for o in &sel.order_by {
        out.push(&o.expr);
    }
    for a in &sel.aggregates {
        if let Some(e) = &a.arg {
            out.push(e);
        }
        for e in &a.extra_args {
            out.push(e);
        }
        for o in &a.order_by {
            out.push(&o.expr);
        }
    }
    for w in &sel.windows {
        if let Some(e) = &w.arg {
            out.push(e);
        }
        if let Some(e) = &w.default {
            out.push(e);
        }
        for e in &w.partition_by {
            out.push(e);
        }
        for o in &w.order_by {
            out.push(&o.expr);
        }
    }
    out
}

/// Attribute referenced column indexes of `sel` (its own scope) to
/// underlying tables: fast path through `schema`, complex path
/// through the flattened `columns` + qualifier map.
fn priv_attribute_select(
    sel: &SelectPlan,
    idxs: &std::collections::BTreeSet<usize>,
    c: &mut PrivCollector,
) {
    if sel.source.is_none() {
        if let Some(t) = &sel.table {
            for &idx in idxs {
                if let Some(col) = sel.schema.get(idx) {
                    c.add_col(t, &col.name);
                }
            }
        }
        return;
    }
    for &idx in idxs {
        let Some(col) = sel.columns.get(idx) else {
            continue;
        };
        let table = match &col.underlying {
            Some(u) => Some(u.clone()),
            None => c.quals.get(&col.qualifier).cloned(),
        };
        if let Some(t) = table {
            // R6-1: attribute by the *physical* column name in the
            // underlying relation, never the FROM-alias output name
            // (a rename can disguise physical `b` as granted `a`).
            c.add_col(&t, &col.physical_name);
        }
    }
}

fn priv_walk_select(
    eng: Option<&crate::Engine>,
    sel: &SelectPlan,
    c: &mut PrivCollector,
    depth: usize,
) {
    // Source first: registers tables/qualifiers/views (and recurses
    // into derived/CTE bodies with their own scopes).
    if let Some(src) = &sel.source {
        priv_walk_source(eng, src, c, depth + 1);
    } else if let Some(t) = &sel.table {
        c.add_table(t);
        c.quals.insert(t.clone(), t.clone());
    }
    // Own-scope columns: planner's referenced set unioned with every
    // column index appearing in any expression slot (the union
    // guards plans rebuilt after planning, e.g. DISTINCT ON /
    // QUALIFY rewrites, whose referenced set lags their exprs).
    let mut idxs: std::collections::BTreeSet<usize> = sel.referenced_columns.clone();
    let exprs = priv_select_exprs(sel);
    for e in &exprs {
        e.collect_columns(&mut idxs);
    }
    if let Some(sample) = &sel.sample_by {
        idxs.insert(sample.ts_idx);
        idxs.extend(sample.key_cols.iter().copied());
    }
    if let Some(latest) = &sel.latest_on {
        idxs.insert(latest.ts_idx);
        idxs.extend(latest.key_cols.iter().copied());
    }
    priv_attribute_select(sel, &idxs, c);
    // Subqueries embedded in expressions: recurse with their own
    // scope (their columns attribute to their own tables).
    for e in exprs {
        priv_walk_expr(eng, e, c, depth + 1);
    }
}

/// Output columns of a FROM source as `(underlying table, physical
/// name, output name)` triples, for join-ON attribution. Derived/CTE
/// sides attribute to `None` (their inner walk covers the base
/// tables); view sides to the view name; table sides through the
/// engine schema. R6-1: attribution uses the *physical* name (the
/// relation's own column, before FROM-alias renames); the output
/// name is kept only for `USING` matching.
fn priv_source_output(
    eng: Option<&crate::Engine>,
    source: &SourcePlan,
) -> Vec<(Option<String>, String, String)> {
    fn renamed(
        mut cols: Vec<(Option<String>, String, String)>,
        aliases: &[String],
    ) -> Vec<(Option<String>, String, String)> {
        for (col, alias) in cols.iter_mut().zip(aliases.iter()) {
            col.2 = alias.clone();
        }
        cols
    }
    fn triple(table: Option<String>, physical: String) -> (Option<String>, String, String) {
        (table, physical.clone(), physical)
    }
    match source {
        SourcePlan::Table {
            name,
            column_aliases,
            ..
        } => {
            let Some(engine) = eng else {
                return Vec::new();
            };
            if engine.view_exists(name) {
                return Vec::new();
            }
            let cols = engine
                .lookup_table(name)
                .map(|h| {
                    h.schema()
                        .iter()
                        .map(|cd| triple(Some(name.clone()), cd.name.clone()))
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            renamed(cols, column_aliases)
        }
        SourcePlan::Derived {
            query,
            column_aliases,
            view,
            ..
        } => {
            let view_cols: Vec<String> = match (eng, view) {
                (Some(engine), Some(v)) => engine.view_columns(v),
                _ => Vec::new(),
            };
            let cols: Vec<(Option<String>, String, String)> = query
                .output_names()
                .into_iter()
                .enumerate()
                .map(|(i, n)| {
                    let physical = view_cols.get(i).cloned().unwrap_or(n);
                    triple(view.clone(), physical)
                })
                .collect();
            renamed(cols, column_aliases)
        }
        SourcePlan::CteRef {
            query,
            column_aliases,
            cte_column_aliases,
            ..
        } => {
            let cols: Vec<(Option<String>, String, String)> = query
                .output_names()
                .into_iter()
                .enumerate()
                .map(|(i, n)| {
                    let physical = cte_column_aliases.get(i).cloned().unwrap_or(n);
                    triple(None, physical)
                })
                .collect();
            renamed(cols, column_aliases)
        }
        SourcePlan::Join { output, .. } => output
            .iter()
            .map(|col| {
                let table = col.underlying.clone().or_else(|| {
                    if !col.qualifier.is_empty() {
                        Some(col.qualifier.clone())
                    } else {
                        None
                    }
                });
                (table, col.physical_name.clone(), col.name.clone())
            })
            .collect(),
    }
}

fn priv_attribute_against(
    cols: &[(Option<String>, String, String)],
    idxs: &std::collections::BTreeSet<usize>,
    c: &mut PrivCollector,
) {
    for &idx in idxs {
        if let Some((Some(table), physical, _)) = cols.get(idx) {
            c.add_col(table, physical);
        }
    }
}

fn priv_walk_source(
    eng: Option<&crate::Engine>,
    source: &SourcePlan,
    c: &mut PrivCollector,
    depth: usize,
) {
    if depth > PRIV_WALK_MAX_DEPTH {
        c.too_deep = true;
        return;
    }
    match source {
        SourcePlan::Table { name, alias, .. } => {
            c.add_table(name);
            c.quals.insert(name.clone(), name.clone());
            if let Some(a) = alias {
                c.quals.insert(a.clone(), name.clone());
            }
        }
        SourcePlan::Derived {
            query,
            qualifier,
            view,
            ..
        } => {
            if let Some(v) = view {
                // R4-6: a view is checked via its own ACL; the inner
                // defining query is checked separately with the view
                // owner's rights (collected in `views`).
                c.add_table(v);
                c.views.push((v.clone(), (**query).clone()));
            } else {
                priv_walk_query(eng, query, c, depth + 1);
            }
            if !qualifier.is_empty() {
                // Derived columns have no single underlying table;
                // the inner query's own walk attributes its columns.
                c.quals.insert(qualifier.clone(), String::new());
            }
        }
        SourcePlan::CteRef {
            query, name, alias, ..
        } => {
            priv_walk_query(eng, query, c, depth + 1);
            c.quals.insert(name.clone(), String::new());
            if let Some(a) = alias {
                c.quals.insert(a.clone(), String::new());
            }
        }
        SourcePlan::Join {
            left,
            right,
            on,
            using,
            window,
            ..
        } => {
            // Join-condition columns are read by the statement and
            // need SELECT coverage on their underlying tables.
            let left_cols = priv_source_output(eng, left);
            let right_cols = priv_source_output(eng, right);
            let mut combined: Vec<(Option<String>, String, String)> = Vec::new();
            combined.extend(left_cols.iter().cloned());
            combined.extend(right_cols.iter().cloned());
            if let Some(on_expr) = on {
                let mut idxs = std::collections::BTreeSet::new();
                on_expr.collect_columns(&mut idxs);
                priv_attribute_against(&combined, &idxs, c);
                // Defense in depth (R6-1 regression): also attribute by
                // the column's *output* name as written in ON. Index
                // attribution alone can miss a FROM-alias rename when
                // the planner resolves the reference by output name but
                // reports the physical position (or vice versa); the
                // output name maps back to exactly one physical column
                // per side, and reading it needs that column's grant.
                let mut refs: Vec<(usize, String)> = Vec::new();
                collect_on_column_refs(on_expr, &mut refs);
                for (idx, name) in refs {
                    let side: &[(Option<String>, String, String)] = if idx < left_cols.len() {
                        &left_cols
                    } else {
                        &right_cols
                    };
                    for (table, physical, output) in side {
                        if output.eq_ignore_ascii_case(&name) {
                            if let Some(t) = table {
                                c.add_col(t, physical);
                            }
                            break;
                        }
                    }
                }
                priv_walk_expr(eng, on_expr, c, depth + 1);
            }
            for u in using {
                for (table, physical, output) in &combined {
                    // USING matches on the output name; the grant
                    // check needs the physical column (R6-1).
                    if output == u {
                        if let Some(t) = table {
                            c.add_col(t, physical);
                        }
                    }
                }
            }
            if let Some(w) = window {
                let mut lidx = std::collections::BTreeSet::new();
                w.left_time.collect_columns(&mut lidx);
                priv_attribute_against(&left_cols, &lidx, c);
                priv_walk_expr(eng, &w.left_time, c, depth + 1);
                let mut ridx = std::collections::BTreeSet::new();
                w.right_time.collect_columns(&mut ridx);
                let shifted: std::collections::BTreeSet<usize> = ridx
                    .iter()
                    .map(|i| i.saturating_sub(w.left_width))
                    .collect();
                priv_attribute_against(&right_cols, &shifted, c);
                priv_walk_expr(eng, &w.right_time, c, depth + 1);
            }
            priv_walk_source(eng, left, c, depth + 1);
            priv_walk_source(eng, right, c, depth + 1);
        }
    }
}

/// Exhaustive expression walk: recurse every child expression and
/// every embedded subquery plan. No wildcard arm — a new `Expr`
/// variant fails compilation until it is handled here.
fn priv_walk_expr(eng: Option<&crate::Engine>, expr: &Expr, c: &mut PrivCollector, depth: usize) {
    if depth > PRIV_WALK_MAX_DEPTH {
        c.too_deep = true;
        return;
    }
    match expr {
        Expr::Literal(_) => {}
        Expr::Default => {}
        Expr::Column { .. } => {}
        Expr::Unary { expr, .. } => priv_walk_expr(eng, expr, c, depth + 1),
        Expr::Binary { left, right, .. } => {
            priv_walk_expr(eng, left, c, depth + 1);
            priv_walk_expr(eng, right, c, depth + 1);
        }
        Expr::IsNull { expr, .. } => priv_walk_expr(eng, expr, c, depth + 1),
        Expr::InList { expr, list, .. } => {
            priv_walk_expr(eng, expr, c, depth + 1);
            for x in list {
                priv_walk_expr(eng, x, c, depth + 1);
            }
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            priv_walk_expr(eng, expr, c, depth + 1);
            priv_walk_expr(eng, low, c, depth + 1);
            priv_walk_expr(eng, high, c, depth + 1);
        }
        Expr::Like { expr, pattern, .. } => {
            priv_walk_expr(eng, expr, c, depth + 1);
            priv_walk_expr(eng, pattern, c, depth + 1);
        }
        Expr::Case {
            operand,
            whens,
            else_result,
            ..
        } => {
            if let Some(op) = operand {
                priv_walk_expr(eng, op, c, depth + 1);
            }
            for (cond, res) in whens {
                priv_walk_expr(eng, cond, c, depth + 1);
                priv_walk_expr(eng, res, c, depth + 1);
            }
            if let Some(x) = else_result {
                priv_walk_expr(eng, x, c, depth + 1);
            }
        }
        Expr::Cast { expr, .. } => priv_walk_expr(eng, expr, c, depth + 1),
        Expr::Function { args, .. } => {
            for a in args {
                priv_walk_expr(eng, a, c, depth + 1);
            }
        }
        Expr::Extract { expr, .. } => priv_walk_expr(eng, expr, c, depth + 1),
        // Aggregate/Window arguments live in the owning SelectPlan's
        // registries and are walked by `priv_select_exprs`.
        Expr::Aggregate { .. } => {}
        Expr::IsDistinctFrom { left, right, .. } => {
            priv_walk_expr(eng, left, c, depth + 1);
            priv_walk_expr(eng, right, c, depth + 1);
        }
        Expr::ScalarSubquery { plan, .. } => priv_walk_query(eng, plan, c, depth + 1),
        Expr::InSubquery { expr, plan, .. } => {
            priv_walk_expr(eng, expr, c, depth + 1);
            priv_walk_query(eng, plan, c, depth + 1);
        }
        Expr::Window { .. } => {}
        Expr::AnyAllSubquery { expr, plan, .. } => {
            priv_walk_expr(eng, expr, c, depth + 1);
            priv_walk_query(eng, plan, c, depth + 1);
        }
        Expr::Exists { plan, .. } => priv_walk_query(eng, plan, c, depth + 1),
        Expr::StrictNull { args, body, .. } => {
            for a in args {
                priv_walk_expr(eng, a, c, depth + 1);
            }
            priv_walk_expr(eng, body, c, depth + 1);
        }
    }
}

pub(super) fn collect_source_tables(
    source: &SourcePlan,
    tables: &mut Vec<String>,
    qualifiers: &mut HashMap<String, String>,
) {
    // R5-1: delegate to the one exhaustive walk (no engine: only
    // tables/qualifiers are needed by lock checks).
    let mut c = PrivCollector::new();
    priv_walk_source(None, source, &mut c, 0);
    for t in c.tables {
        if !tables.contains(&t) {
            tables.push(t);
        }
    }
    qualifiers.extend(c.quals);
}

pub(super) fn collect_subqueries(expr: &crate::sql::expr::Expr, out: &mut Vec<QueryPlan>) {
    use crate::sql::expr::Expr;
    let mut stack: Vec<&Expr> = vec![expr];
    while let Some(e) = stack.pop() {
        match e {
            Expr::ScalarSubquery { plan, .. } => out.push((**plan).clone()),
            Expr::Exists { plan, .. } => out.push((**plan).clone()),
            Expr::InSubquery { expr, plan, .. } => {
                out.push((**plan).clone());
                stack.push(expr);
            }
            Expr::AnyAllSubquery { expr, plan, .. } => {
                out.push((**plan).clone());
                stack.push(expr);
            }
            Expr::Literal(_)
            | Expr::Default
            | Expr::Column { .. }
            | Expr::Window { .. }
            | Expr::Aggregate { .. } => {}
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
}

/// Collect `(index, output name)` for every `Expr::Column` in an
/// expression (join-ON attribution by written name; see the JOIN arm
/// of `priv_walk_source`).
fn collect_on_column_refs(expr: &crate::sql::expr::Expr, out: &mut Vec<(usize, String)>) {
    use crate::sql::expr::Expr;
    let mut stack: Vec<&Expr> = vec![expr];
    while let Some(e) = stack.pop() {
        match e {
            Expr::Column { idx, name, .. } => out.push((*idx, name.clone())),
            Expr::Literal(_) | Expr::Default | Expr::Window { .. } | Expr::Aggregate { .. } => {}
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
            // Subquery plans have their own scopes; their columns are
            // attributed by the recursive `priv_walk_query`.
            Expr::ScalarSubquery { .. }
            | Expr::InSubquery { .. }
            | Expr::AnyAllSubquery { .. }
            | Expr::Exists { .. } => {}
        }
    }
}

// (R5-1: `referenced_columns_by_table` was replaced by the single
// exhaustive walk in `priv_collect` above, which also descends into
// expression subqueries — the old collector never did, which was
// the column-grant bypass.)

pub(super) const SYSTEM_TABLES: &[&str] = &[
    "pg_class",
    "pg_attribute",
    "pg_type",
    "pg_namespace",
    "pg_proc",
    "pg_index",
    "pg_constraint",
    "pg_database",
    "pg_settings",
    "pg_roles",
    "pg_user",
    "pg_views",
    "pg_tables",
    "pg_matviews",
    "pg_sequences",
    "information_schema_tables",
];

impl crate::Engine {
    /// Plan-level authorization. Runs after planning, before any
    /// execution (and before explicit-transaction staging): every
    /// path — simple/extended protocol, COPY frontends that route
    /// through the engine, INSERT..SELECT, UPDATE..FROM,
    /// DELETE..USING, joins, subqueries, CTEs, views (invoker
    /// semantics: the expanded defining query is checked as the
    /// caller), UDF bodies (inlined at plan time, so their tables
    /// are checked as the caller) — funnels through here.
    pub(crate) fn check_plan_privileges(&self, plan: &LogicalPlan) -> Result<()> {
        // R10 speed fix: with no roles configured enforcement is
        // inactive for every identity — return before building any
        // snapshot. Otherwise reuse the statement-entry snapshot
        // installed by begin_statement_identity instead of
        // rebuilding the same identity a second time.
        if !self.enforcement_possible() {
            return Ok(());
        }
        if let Some(ident) = identity_snapshot() {
            return self.check_plan_privileges_for(&ident, plan);
        }
        let ident = self.session_identity_for(None);
        self.check_plan_privileges_for(&ident, plan)
    }

    /// Plan-privilege check for an explicit wire session (COPY /
    /// subscription frontends plan + execute outside the engine's
    /// thread-local session, previously bypassing S1 checks).
    pub fn check_plan_privileges_for_session(&self, sid: u64, plan: &LogicalPlan) -> Result<()> {
        // R10 speed fix: empty catalog => enforcement inactive for
        // every identity; skip the snapshot build (explicit-session
        // callers cannot reuse the thread-local snapshot).
        if !self.enforcement_possible() {
            return Ok(());
        }
        let ident = self.identity_for_session(sid);
        self.check_plan_privileges_for(&ident, plan)
    }

    fn check_plan_privileges_for(
        &self,
        ident: &IdentitySnapshot,
        plan: &LogicalPlan,
    ) -> Result<()> {
        if !self.enforcement_active(ident) {
            return Ok(());
        }
        let ident = ident.clone();
        match plan {
            LogicalPlan::Create { .. } => self.require_schema_create(&ident),
            // An index belongs to its table: only the table owner (or a
            // superuser) may create or drop one, and CREATE on the
            // schema is required as for every new object.
            LogicalPlan::CreateIndex { def, .. } => {
                // Creating an index reads the existing table, so it
                // needs USAGE on the schema as well as CREATE.
                self.require_object_schema_usage(&ident, &def.table)?;
                self.require_schema_create(&ident)?;
                self.require_owner(&ident, &def.table, &def.table)
            }
            LogicalPlan::DropIndex { names, .. } => {
                self.require_schema_usage(&ident)?;
                for n in names {
                    let table = self
                        .indexes
                        .read()
                        .unwrap_or_else(|p| p.into_inner())
                        .get(n)
                        .map(|i| i.def.table.clone());
                    if let Some(table) = table {
                        self.require_owner(&ident, &table, &table)?;
                    }
                }
                Ok(())
            }
            LogicalPlan::CreateTableAs { query, .. } => {
                self.require_schema_create(&ident)?;
                self.check_query_select(&ident, query)
            }
            LogicalPlan::Truncate { tables, .. } => {
                for t in tables {
                    self.require_object_schema_usage(&ident, t)?;
                    self.require_table_priv(&ident, t, PRIV_TRUNCATE, None)?;
                }
                Ok(())
            }
            LogicalPlan::CreateView {
                name,
                query_sql,
                columns: _,
                or_replace,
            } => {
                self.require_schema_create(&ident)?;
                if *or_replace && self.view_exists(name) {
                    self.require_owner(&ident, name, name)?;
                }
                self.check_sql_tables_select(&ident, query_sql)
            }
            LogicalPlan::DropView { names, .. } => {
                self.require_schema_usage(&ident)?;
                for n in names {
                    if self.view_exists(n) {
                        self.require_owner(&ident, n, n)?;
                    }
                }
                Ok(())
            }
            LogicalPlan::CreateMatView { query_sql, .. } => {
                self.require_schema_create(&ident)?;
                self.check_sql_tables_select(&ident, query_sql)
            }
            LogicalPlan::RefreshMatView { name, .. } => {
                self.require_schema_usage(&ident)?;
                self.require_owner(&ident, name, name)
            }
            LogicalPlan::DropMatView { names, .. } => {
                self.require_schema_usage(&ident)?;
                for n in names {
                    if self.matview_exists(n) {
                        self.require_owner(&ident, n, n)?;
                    }
                }
                Ok(())
            }
            LogicalPlan::RenameMatView { old, .. } => {
                self.require_schema_usage(&ident)?;
                self.require_owner(&ident, old, old)
            }
            LogicalPlan::CreateFunction { func, or_replace } => {
                self.require_schema_create(&ident)?;
                let key = format!("func:{}", func.name);
                if *or_replace
                    && self
                        .user_function_by_signature(&func.name, &func.arg_types())
                        .is_some()
                {
                    self.require_owner(&ident, &key, &func.name)?;
                }
                Ok(())
            }
            LogicalPlan::DropFunction { targets, .. } => {
                self.require_schema_usage(&ident)?;
                for (name, arg_types) in targets {
                    let exists = match arg_types {
                        Some(tys) => self.user_function_by_signature(name, tys).is_some(),
                        None => !self.user_functions_named(name).is_empty(),
                    };
                    if exists {
                        self.require_owner(&ident, &format!("func:{name}"), name)?;
                    }
                }
                Ok(())
            }
            LogicalPlan::UpdateFrom {
                table,
                source_table,
                assignments,
                where_expr,
                returning,
            } => {
                self.require_object_schema_usage(&ident, table)?;
                let schema = self
                    .lookup_table(table)
                    .map(|h| h.schema().to_vec())
                    .unwrap_or_default();
                let assigned: Vec<String> = assignments
                    .iter()
                    .filter_map(|(i, _)| schema.get(*i).map(|c| c.name.clone()))
                    .collect();
                if !Self::snapshot_has_table_priv(&ident, table, PRIV_UPDATE, Some(&assigned)) {
                    return Err(denied_table(table));
                }
                // Combined-scope expressions: target columns are the
                // leading `0..schema.len()` indexes.
                let mut refs = std::collections::BTreeSet::new();
                for (_, expr) in assignments {
                    expr.collect_columns(&mut refs);
                }
                if let Some(e) = where_expr {
                    e.collect_columns(&mut refs);
                }
                let read: Vec<String> = refs
                    .into_iter()
                    .filter(|&i| i < schema.len())
                    .filter_map(|i| schema.get(i).map(|c| c.name.clone()))
                    .collect();
                if !read.is_empty()
                    && !Self::snapshot_has_table_priv(&ident, table, PRIV_SELECT, Some(&read))
                {
                    return Err(denied_table(table));
                }
                if !self.is_system_table(source_table) {
                    self.require_schema_usage(&ident)?;
                    self.require_table_priv(&ident, source_table, PRIV_SELECT, None)?;
                }
                // R5-1: subqueries embedded in SET/WHERE read as the
                // caller and need full SELECT coverage.
                let mut check_exprs: Vec<&crate::sql::expr::Expr> =
                    assignments.iter().map(|(_, e)| e).collect();
                if let Some(e) = where_expr {
                    check_exprs.push(e);
                }
                self.check_expr_subquery_privs(&ident, &check_exprs)?;
                self.check_returning(&ident, table, returning)
            }
            LogicalPlan::DeleteUsing {
                table,
                source_table,
                where_expr,
                returning,
            } => {
                self.require_object_schema_usage(&ident, table)?;
                self.require_table_priv(&ident, table, PRIV_DELETE, None)?;
                if let Some(e) = where_expr {
                    let schema = self
                        .lookup_table(table)
                        .map(|h| h.schema().to_vec())
                        .unwrap_or_default();
                    let mut refs = std::collections::BTreeSet::new();
                    e.collect_columns(&mut refs);
                    let read: Vec<String> = refs
                        .into_iter()
                        .filter(|&i| i < schema.len())
                        .filter_map(|i| schema.get(i).map(|c| c.name.clone()))
                        .collect();
                    if !read.is_empty()
                        && !Self::snapshot_has_table_priv(&ident, table, PRIV_SELECT, Some(&read))
                    {
                        return Err(denied_table(table));
                    }
                }
                if !self.is_system_table(source_table) {
                    self.require_schema_usage(&ident)?;
                    self.require_table_priv(&ident, source_table, PRIV_SELECT, None)?;
                }
                // R5-1: subqueries embedded in WHERE read as the caller.
                if let Some(e) = where_expr {
                    self.check_expr_subquery_privs(&ident, &[e])?;
                }
                self.check_returning(&ident, table, returning)
            }
            LogicalPlan::Seal { table, .. } | LogicalPlan::Compress { table, .. } => {
                self.require_object_schema_usage(&ident, table)?;
                self.require_owner(&ident, table, table)
            }
            LogicalPlan::Vacuum { tables, .. } => {
                if tables.is_empty() {
                    return self.require_superuser(&ident, "vacuum all tables");
                }
                for t in tables {
                    self.require_object_schema_usage(&ident, t)?;
                    self.require_owner(&ident, t, t)?;
                }
                Ok(())
            }
            LogicalPlan::Drop { names, .. } => {
                self.require_schema_usage(&ident)?;
                for n in names {
                    if self.table_exists(n) {
                        self.require_owner(&ident, n, n)?;
                    }
                }
                Ok(())
            }
            LogicalPlan::Insert(insert) => {
                self.require_object_schema_usage(&ident, &insert.table)?;
                // N8: honour column-level INSERT grants for an explicit
                // target column list; a bare INSERT touches all columns
                // and still needs a table-level grant.
                self.require_table_priv(
                    &ident,
                    &insert.table,
                    PRIV_INSERT,
                    insert.target_columns.as_deref(),
                )?;
                if let crate::sql::plan::InsertSource::Query(q) = &insert.source {
                    self.check_query_select(&ident, q)?;
                }
                // R5-1: subqueries embedded in VALUES expressions read
                // as the caller and need full SELECT coverage.
                if let crate::sql::plan::InsertSource::Values(rows) = &insert.source {
                    let exprs: Vec<&crate::sql::expr::Expr> = rows.iter().flatten().collect();
                    self.check_expr_subquery_privs(&ident, &exprs)?;
                }
                if let Some(oc) = &insert.on_conflict {
                    if let crate::sql::plan::OnConflictActionPlan::DoUpdate {
                        assignments,
                        where_expr,
                    } = &oc.action
                    {
                        self.require_table_priv(&ident, &insert.table, PRIV_UPDATE, None)?;
                        // R5-1: DO UPDATE reads target columns in the
                        // combined scope (target `0..n`, EXCLUDED
                        // `n..2n`); the target reads need SELECT
                        // coverage and embedded subqueries are checked
                        // as caller SELECTs.
                        let schema = self
                            .lookup_table(&insert.table)
                            .map(|h| h.schema().to_vec())
                            .unwrap_or_default();
                        let mut refs = std::collections::BTreeSet::new();
                        let mut check_exprs: Vec<&crate::sql::expr::Expr> = Vec::new();
                        for (_, e) in assignments {
                            e.collect_columns(&mut refs);
                            check_exprs.push(e);
                        }
                        if let Some(e) = where_expr {
                            e.collect_columns(&mut refs);
                            check_exprs.push(e);
                        }
                        let read: Vec<String> = refs
                            .into_iter()
                            .filter(|&i| i < schema.len())
                            .filter_map(|i| schema.get(i).map(|c| c.name.clone()))
                            .collect();
                        if !read.is_empty()
                            && !Self::snapshot_has_table_priv(
                                &ident,
                                &insert.table,
                                PRIV_SELECT,
                                Some(&read),
                            )
                        {
                            return Err(denied_table(&insert.table));
                        }
                        self.check_expr_subquery_privs(&ident, &check_exprs)?;
                    }
                }
                self.check_returning(&ident, &insert.table, &insert.returning)
            }
            LogicalPlan::Delete {
                table,
                where_expr,
                referenced_cols,
                returning,
            } => {
                self.require_object_schema_usage(&ident, table)?;
                self.require_table_priv(&ident, table, PRIV_DELETE, None)?;
                // PostgreSQL: DELETE ... WHERE reads the predicate columns
                // and therefore requires SELECT on them (a DELETE-only
                // grant must not become a row predicate oracle).
                if !referenced_cols.is_empty() {
                    let schema = self
                        .lookup_table(table)
                        .map(|h| h.schema().to_vec())
                        .unwrap_or_default();
                    let read: Vec<String> = referenced_cols
                        .iter()
                        .filter_map(|&i| schema.get(i).map(|c| c.name.clone()))
                        .collect();
                    if !read.is_empty()
                        && !Self::snapshot_has_table_priv(&ident, table, PRIV_SELECT, Some(&read))
                    {
                        return Err(denied_table(table));
                    }
                }
                // R5-1: subqueries embedded in WHERE read as the caller.
                if let Some(e) = where_expr {
                    self.check_expr_subquery_privs(&ident, &[e])?;
                }
                self.check_returning(&ident, table, returning)
            }
            LogicalPlan::Update {
                table,
                assignments,
                where_expr,
                referenced_cols,
                returning,
            } => {
                self.require_object_schema_usage(&ident, table)?;
                // UPDATE privilege: table-level, or column-level on
                // every assigned column (plus SELECT on read columns).
                let schema = self
                    .lookup_table(table)
                    .map(|h| h.schema().to_vec())
                    .unwrap_or_default();
                let assigned: Vec<String> = assignments
                    .iter()
                    .filter_map(|(i, _)| schema.get(*i).map(|c| c.name.clone()))
                    .collect();
                let read: Vec<String> = referenced_cols
                    .iter()
                    .filter_map(|&i| schema.get(i).map(|c| c.name.clone()))
                    .collect();
                if Self::snapshot_has_table_priv(&ident, table, PRIV_UPDATE, Some(&assigned)) {
                    // Assigned-column check passed (table or column
                    // grants); reads still need SELECT coverage.
                    let read_ok = read.is_empty()
                        || Self::snapshot_has_table_priv(&ident, table, PRIV_SELECT, Some(&read));
                    if !read_ok {
                        return Err(denied_table(table));
                    }
                } else {
                    return Err(denied_table(table));
                }
                // R5-1: subqueries embedded in SET/WHERE read as the
                // caller and need full SELECT coverage.
                let mut check_exprs: Vec<&crate::sql::expr::Expr> =
                    assignments.iter().map(|(_, e)| e).collect();
                if let Some(e) = where_expr {
                    check_exprs.push(e);
                }
                self.check_expr_subquery_privs(&ident, &check_exprs)?;
                self.check_returning(&ident, table, returning)
            }
            LogicalPlan::Select(query) => self.check_query_select(&ident, query),
            LogicalPlan::Alter(alter) => {
                self.require_object_schema_usage(&ident, &alter.table)?;
                self.require_owner(&ident, &alter.table, &alter.table)
            }
            LogicalPlan::RenameTable { old, .. } => {
                self.require_schema_usage(&ident)?;
                self.require_owner(&ident, old, old)
            }
            LogicalPlan::Explain { inner, .. } => self.check_plan_privileges_for(&ident, inner),
            // BACKUP is node-local admin work: the pg layer restricts
            // it to the configured admin, and the engine re-checks
            // the *effective* identity so a gateway session whose
            // backend login is the admin but whose session
            // authorization is a restricted catalog role cannot
            // reach it either.
            LogicalPlan::Backup { .. } => self.require_superuser(&ident, "run BACKUP"),
        }
    }
}

pub(super) fn collect_column_refs(
    expr: &crate::sql::expr::Expr,
    cols: &mut Vec<String>,
    schema: &[crate::types::ColumnDef],
) {
    use crate::sql::expr::Expr;
    if let Expr::Column { idx, .. } = expr {
        if let Some(c) = schema.get(*idx) {
            if !cols.contains(&c.name) {
                cols.push(c.name.clone());
            }
        }
        return;
    }
    let mut stack: Vec<&Expr> = vec![expr];
    while let Some(e) = stack.pop() {
        match e {
            Expr::Column { idx, .. } => {
                if let Some(c) = schema.get(*idx) {
                    if !cols.contains(&c.name) {
                        cols.push(c.name.clone());
                    }
                }
            }
            Expr::ScalarSubquery { .. } | Expr::Exists { .. } => {}
            Expr::InSubquery { expr, .. } | Expr::AnyAllSubquery { expr, .. } => stack.push(expr),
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
            Expr::Literal(_) | Expr::Default | Expr::Window { .. } | Expr::Aggregate { .. } => {}
        }
    }
}
