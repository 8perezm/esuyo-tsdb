use super::*;

pub(super) fn tf_walk_query(q: &mut sast::Query) -> Result<()> {
    if let Some(with) = &mut q.with {
        for cte in with.cte_tables.iter_mut() {
            tf_walk_query(&mut cte.query)?;
        }
    }
    tf_walk_set_expr(&mut q.body)
}

fn tf_walk_set_expr(body: &mut sast::SetExpr) -> Result<()> {
    match body {
        sast::SetExpr::Select(sel) => {
            for tfj in sel.from.iter_mut() {
                tf_walk_twj(tfj)?;
            }
            Ok(())
        }
        sast::SetExpr::Query(q) => tf_walk_query(q),
        sast::SetExpr::SetOperation { left, right, .. } => {
            tf_walk_set_expr(left)?;
            tf_walk_set_expr(right)
        }
        _ => Ok(()),
    }
}

fn tf_walk_twj(tfj: &mut sast::TableWithJoins) -> Result<()> {
    tf_walk_tf(&mut tfj.relation)?;
    for j in tfj.joins.iter_mut() {
        tf_walk_tf(&mut j.relation)?;
    }
    Ok(())
}

/// Parse a fixed SQL string into a `Query` (stub derived tables below).
pub(super) fn parse_query_sql(sql: &str) -> Option<sast::Query> {
    let dialect = sqlparser::dialect::GenericDialect {};
    match sqlparser::parser::Parser::parse_sql(&dialect, sql)
        .ok()?
        .into_iter()
        .next()?
    {
        sast::Statement::Query(q) => Some(*q),
        _ => None,
    }
}

/// Stub derived tables for table-valued functions real clients call in
/// FROM with no server state behind them: psql `\dx` lists
/// `pg_available_extensions()` (none installed here, so empty), and
/// pgjdbc `getSQLKeywords()` reads `pg_get_keywords()` filtering out
/// the standard keywords with `<> ALL (...)` — that aggregate NPEs
/// client-side on an empty result, so the stub must yield at least
/// the PostgreSQL-specific (non-standard) keywords pgjdbc expects.
fn tvf_stub_query(name: &str) -> Option<sast::Query> {
    match name {
        "pg_available_extensions" => parse_query_sql(
            "SELECT NULL AS name, NULL AS default_version, NULL AS comment WHERE false",
        ),
        "pg_get_keywords" => {
            const WORDS: &[&str] = &[
                "analyse",
                "concurrently",
                "returning",
                "freeze",
                "ilike",
                "verbose",
                "checkpoint",
                "listen",
                "notify",
                "unlisten",
                "reindex",
                "reset",
                "discard",
                "cluster",
                "comment",
                "vacuum",
                "begin",
                "do",
            ];
            let mut sql =
                String::from("SELECT 'analyse' AS word, 'U' AS catcode, true AS barelabel");
            for word in &WORDS[1..] {
                sql.push_str(&format!(" UNION ALL SELECT '{word}', 'U', true"));
            }
            parse_query_sql(&sql)
        }
        _ => None,
    }
}

fn tf_walk_tf(tf: &mut sast::TableFactor) -> Result<()> {
    match tf {
        sast::TableFactor::TableFunction { expr, alias } => {
            let stub_q = match expr {
                sast::Expr::Function(f) => tvf_stub_query(&func_last_name(f)),
                _ => None,
            };
            let gs_q = generate_series_values(expr);
            let single_col = gs_q.is_some();
            if let Some(values_q) = gs_q.or(stub_q) {
                let mut taken_alias = alias.take();
                // Replacing the factor with a derived table must not
                // drop a decoration (shared guard, issues #298/#300).
                super::super::table_decorations::refuse_dropped_table_decorations(tf)?;
                // PostgreSQL: a bare table alias on a single-column
                // function renames the output column (`FROM
                // generate_series(1,2) g` – header and reference are
                // `g`); model it with an explicit column alias (M6).
                if single_col {
                    if let Some(a) = &mut taken_alias {
                        if a.columns.is_empty() {
                            a.columns =
                                vec![sast::TableAliasColumnDef::from_name(a.name.value.clone())];
                        }
                    }
                }
                *tf = sast::TableFactor::Derived {
                    lateral: false,
                    subquery: Box::new(values_q),
                    alias: taken_alias,
                    sample: None,
                };
            }
        }
        // `FROM pg_available_extensions() ae(...)` also parses as a
        // bare function factor in some shapes.
        sast::TableFactor::Function { name, alias, .. } => {
            let stub_q = tvf_stub_query(&object_name_last_lower(name));
            if let Some(values_q) = stub_q {
                let taken_alias = alias.take();
                // Stub conversion drops every decoration the shared
                // guard does not honour (`WITH ORDINALITY` on a stub
                // has no ordinality column to emit, issue #300).
                super::super::table_decorations::refuse_dropped_table_decorations(tf)?;
                *tf = sast::TableFactor::Derived {
                    lateral: false,
                    subquery: Box::new(values_q),
                    alias: taken_alias,
                    sample: None,
                };
            }
        }
        // sqlparser 0.64 parses `FROM generate_series(1, 3) AS s(r)` as a
        // Table factor with `args` (a table-valued function call), not
        // TableFunction.
        sast::TableFactor::Table {
            name,
            alias,
            args,
            with_ordinality,
            ..
        } => {
            let is_gs = matches!(name.0.last(), Some(sast::ObjectNamePart::Identifier(id)) if id.value.eq_ignore_ascii_case("generate_series"));
            if args.is_some() {
                let stub_q = tvf_stub_query(&object_name_last_lower(name));
                if let Some(values_q) = stub_q {
                    let taken_alias = alias.take();
                    // Stub conversion (issue #300): refuse every
                    // decoration it would drop (sample, ordinality,
                    // hints, `*`, ...) via the shared guard; `ONLY`
                    // passes as a no-op.
                    super::super::table_decorations::refuse_dropped_table_decorations(tf)?;
                    *tf = sast::TableFactor::Derived {
                        lateral: false,
                        subquery: Box::new(values_q),
                        alias: taken_alias,
                        sample: None,
                    };
                    return Ok(());
                }
            }
            if is_gs {
                if let Some(targs) = args.as_ref() {
                    if let Some(nums) = fn_arg_slice_ints(&targs.args) {
                        if let Some(values_q) = generate_series_values_from_nums(&nums) {
                            let ordinality = *with_ordinality;
                            let taken_alias = alias.take();
                            super::super::table_decorations::refuse_dropped_table_decorations(tf)?;
                            // This legacy fallback builds a
                            // single-column VALUES list, so it cannot
                            // honour WITH ORDINALITY (the TVF rewrite
                            // above handles that form first); refuse
                            // instead of dropping it.
                            if ordinality {
                                return Err(Error::Unsupported(
                                    "WITH ORDINALITY on generate_series(...) in this form is not supported yet".into(),
                                ));
                            }
                            *tf = sast::TableFactor::Derived {
                                lateral: false,
                                subquery: Box::new(values_q),
                                alias: taken_alias,
                                sample: None,
                            };
                        }
                    }
                }
            }
        }
        sast::TableFactor::Derived { subquery, .. } => tf_walk_query(subquery)?,
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => tf_walk_twj(table_with_joins)?,
        _ => {}
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// AST walkers (shared by substitution and rewriting)
// ---------------------------------------------------------------------------

pub(super) fn walk_statement<F>(stmt: &sast::Statement, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    // Read-only walk via a clone-free traversal: reuse the mutable
    // walker on a shallow approach by converting through a helper that
    // only reads. Simplest correct route: implement read traversal
    // alongside the mutable one below by walking the same shapes.
    walk_stmt_read(stmt, f)
}

fn walk_stmt_read<F>(stmt: &sast::Statement, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    match stmt {
        sast::Statement::Query(q) => walk_query_read(q, f),
        sast::Statement::Insert(ins) => {
            walk_insert_source_read(ins, f)?;
            if let Some(ret) = &ins.returning {
                for item in ret {
                    if let sast::SelectItem::ExprWithAlias { expr, .. } = item {
                        walk_expr_read(expr, f)?;
                    } else if let sast::SelectItem::UnnamedExpr(e) = item {
                        walk_expr_read(e, f)?;
                    }
                }
            }
            Ok(())
        }
        sast::Statement::Delete(del) => {
            // DELETE predicates carry $n params like SELECT WHERE
            // (design §2.1): walk the selection (+ RETURNING items,
            // mirroring INSERT) so placeholder counting/substitution
            // sees them. Planner rejection of RETURNING is unchanged.
            if let Some(sel_e) = &del.selection {
                walk_expr_read(sel_e, f)?;
            }
            if let Some(ret) = &del.returning {
                for item in ret {
                    if let sast::SelectItem::ExprWithAlias { expr, .. } = item {
                        walk_expr_read(expr, f)?;
                    } else if let sast::SelectItem::UnnamedExpr(e) = item {
                        walk_expr_read(e, f)?;
                    }
                }
            }
            Ok(())
        }
        sast::Statement::Update(upd) => {
            // UPDATE carries $n params in SET values, the WHERE
            // selection and RETURNING items (design §2.1/§9): walk all
            // of them so counting/substitution sees every placeholder.
            for assignment in &upd.assignments {
                walk_expr_read(&assignment.value, f)?;
            }
            if let Some(sel_e) = &upd.selection {
                walk_expr_read(sel_e, f)?;
            }
            if let Some(ret) = &upd.returning {
                for item in ret {
                    if let sast::SelectItem::ExprWithAlias { expr, .. } = item {
                        walk_expr_read(expr, f)?;
                    } else if let sast::SelectItem::UnnamedExpr(e) = item {
                        walk_expr_read(e, f)?;
                    }
                }
            }
            Ok(())
        }
        sast::Statement::Explain { statement, .. } => walk_stmt_read(statement, f),
        _ => Ok(()),
    }
}

fn walk_insert_source_read<F>(ins: &sast::Insert, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    match &ins.source {
        Some(q) => walk_query_read(q, f),
        None => Ok(()),
    }
}

fn walk_query_read<F>(q: &sast::Query, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    if let Some(with) = &q.with {
        for cte in &with.cte_tables {
            walk_query_read(&cte.query, f)?;
        }
    }
    walk_set_expr_read(&q.body, f)?;
    if let Some(order_by) = &q.order_by {
        if let sast::OrderByKind::Expressions(items) = &order_by.kind {
            for item in items {
                walk_expr_read(&item.expr, f)?;
            }
        }
    }
    if let Some(lc) = &q.limit_clause {
        walk_limit_read(lc, f)?;
    }
    if let Some(fetch) = &q.fetch {
        if let Some(qty) = &fetch.quantity {
            walk_expr_read(qty, f)?;
        }
    }
    Ok(())
}

/// Depth-validate a parsed query body (used for UDF table-function
/// bodies, whose text arrives inside a dollar-quoted string where
/// the statement-level text guard cannot see it). Iterative over
/// expressions via `walk_query_read`.
pub(crate) fn validate_query_depth(q: &sast::Query) -> Result<()> {
    walk_query_read(q, &mut |_| Ok(()))
}

fn walk_limit_read<F>(lc: &sast::LimitClause, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    match lc {
        sast::LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        } => {
            if let Some(e) = limit {
                walk_expr_read(e, f)?;
            }
            if let Some(off) = offset {
                walk_expr_read(&off.value, f)?;
            }
            for e in limit_by {
                walk_expr_read(e, f)?;
            }
            Ok(())
        }
        sast::LimitClause::OffsetCommaLimit { offset, limit } => {
            walk_expr_read(offset, f)?;
            walk_expr_read(limit, f)
        }
    }
}

fn walk_set_expr_read<F>(body: &sast::SetExpr, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    match body {
        sast::SetExpr::Select(sel) => walk_select_read(sel, f),
        sast::SetExpr::Query(q) => walk_query_read(q, f),
        sast::SetExpr::SetOperation { left, right, .. } => {
            walk_set_expr_read(left, f)?;
            walk_set_expr_read(right, f)
        }
        sast::SetExpr::Values(values) => {
            for row in &values.rows {
                for e in row.content.iter() {
                    walk_expr_read(e, f)?;
                }
            }
            Ok(())
        }
        sast::SetExpr::Table(tbl) => {
            let _ = tbl;
            Ok(())
        }
        sast::SetExpr::Insert(_)
        | sast::SetExpr::Update(_)
        | sast::SetExpr::Delete(_)
        | sast::SetExpr::Merge(_) => Ok(()),
    }
}

fn walk_select_read<F>(sel: &sast::Select, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    for item in &sel.projection {
        match item {
            sast::SelectItem::UnnamedExpr(e) => walk_expr_read(e, f)?,
            sast::SelectItem::ExprWithAlias { expr, .. } => walk_expr_read(expr, f)?,
            _ => {}
        }
    }
    if let Some(sel_e) = &sel.selection {
        walk_expr_read(sel_e, f)?;
    }
    for tfj in &sel.from {
        walk_table_with_joins_read(tfj, f)?;
    }
    match &sel.group_by {
        sast::GroupByExpr::Expressions(exprs, _) => {
            for e in exprs {
                walk_expr_read(e, f)?;
            }
        }
        sast::GroupByExpr::All(_) => {}
    }
    if let Some(h) = &sel.having {
        walk_expr_read(h, f)?;
    }
    if let Some(q) = &sel.qualify {
        walk_expr_read(q, f)?;
    }
    Ok(())
}

fn walk_table_with_joins_read<F>(tfj: &sast::TableWithJoins, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    walk_table_factor_read(&tfj.relation, f)?;
    for join in &tfj.joins {
        walk_table_factor_read(&join.relation, f)?;
        walk_join_operator_read(&join.join_operator, f)?;
    }
    Ok(())
}

fn walk_join_operator_read<F>(op: &sast::JoinOperator, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    use sast::JoinOperator as J;
    match op {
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
        | J::RightAnti(c)
        | J::StraightJoin(c) => walk_join_constraint_read(c, f),
        J::CrossApply | J::OuterApply | J::ArrayJoin | J::LeftArrayJoin | J::InnerArrayJoin => {
            Ok(())
        }
        J::AsOf {
            match_condition,
            constraint,
        } => {
            walk_expr_read(match_condition, f)?;
            walk_join_constraint_read(constraint, f)
        }
    }
}

fn walk_join_constraint_read<F>(c: &sast::JoinConstraint, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    match c {
        sast::JoinConstraint::On(e) => walk_expr_read(e, f),
        sast::JoinConstraint::Using(_) | sast::JoinConstraint::UsingAlias(_, _) => Ok(()),
        sast::JoinConstraint::Natural => Ok(()),
        sast::JoinConstraint::None => Ok(()),
    }
}

fn walk_table_factor_read<F>(tf: &sast::TableFactor, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    match tf {
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => walk_table_with_joins_read(table_with_joins, f),
        sast::TableFactor::Derived { subquery, .. } => walk_query_read(subquery, f),
        sast::TableFactor::TableFunction { expr, .. } => walk_expr_read(expr, f),
        sast::TableFactor::Function { args, .. } => {
            for a in args {
                if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                    walk_expr_read(e, f)?;
                }
            }
            Ok(())
        }
        sast::TableFactor::Table { args, .. } => {
            if let Some(targs) = args.as_ref() {
                for a in &targs.args {
                    if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                        walk_expr_read(e, f)?;
                    }
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub(crate) fn walk_expr_read<F>(expr: &sast::Expr, f: &mut F) -> Result<()>
where
    F: FnMut(&sast::Expr) -> Result<()>,
{
    // Iterative post-order (Finding 8): recursion here used to
    // overflow the stack on long flat operator chains such as
    // `x = 1 AND x = 1 AND...`.
    enum Frame<'a> {
        Enter(&'a sast::Expr, usize, usize),
        Exit(&'a sast::Expr),
    }
    let mut stack = vec![Frame::Enter(expr, 1, 1)];
    while let Some(frame) = stack.pop() {
        match frame {
            Frame::Exit(e) => f(e)?,
            Frame::Enter(e, raw, eff) => {
                if raw > MAX_EXPR_RAW_DEPTH {
                    return Err(Error::StackDepthExceeded(format!(
                        "expression nesting exceeds the maximum raw depth of {MAX_EXPR_RAW_DEPTH}"
                    )));
                }
                if eff > MAX_EXPR_DEPTH {
                    return Err(Error::StackDepthExceeded(format!(
                        "expression nesting exceeds the maximum depth of {MAX_EXPR_DEPTH}"
                    )));
                }
                stack.push(Frame::Exit(e));
                match e {
                    sast::Expr::BinaryOp {
                        op: sast::BinaryOperator::And | sast::BinaryOperator::Or,
                        left,
                        right,
                    } => {
                        stack.push(Frame::Enter(right, raw + 1, eff + 1));
                        stack.push(Frame::Enter(left, raw + 1, eff));
                    }
                    _ => {
                        for child in expr_children_read(e).iter().rev() {
                            stack.push(Frame::Enter(child, raw + 1, eff + 1));
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

/// Reject statements whose expressions exceed the depth limits
/// above. Runs at parse time, before any recursive walker, planner,
/// evaluator, or clone/drop recursion over the AST (Finding 8).
pub(crate) fn validate_expr_depth(stmt: &sast::Statement) -> Result<()> {
    walk_statement(stmt, &mut |_| Ok(()))
}

pub(crate) fn expr_children_read(expr: &sast::Expr) -> Vec<&sast::Expr> {
    let mut out: Vec<&sast::Expr> = Vec::new();
    collect_children_read(expr, &mut out);
    out
}

fn collect_children_read<'a>(expr: &'a sast::Expr, out: &mut Vec<&'a sast::Expr>) {
    match expr {
        sast::Expr::BinaryOp { left, right, .. } => {
            out.push(left);
            out.push(right);
        }
        sast::Expr::UnaryOp { expr: inner, .. } => out.push(inner),
        sast::Expr::Nested(inner) => out.push(inner),
        sast::Expr::IsNull(inner)
        | sast::Expr::IsNotNull(inner)
        | sast::Expr::IsTrue(inner)
        | sast::Expr::IsNotTrue(inner)
        | sast::Expr::IsFalse(inner)
        | sast::Expr::IsNotFalse(inner)
        | sast::Expr::IsUnknown(inner)
        | sast::Expr::IsNotUnknown(inner) => out.push(inner),
        sast::Expr::In {
            expr: inner,
            target,
            ..
        } => {
            out.push(inner);
            if let sast::InTarget::List(elems) = target {
                for e in elems {
                    out.push(e);
                }
            }
        }
        sast::Expr::Between {
            expr: inner,
            low,
            high,
            ..
        } => {
            out.push(inner);
            out.push(low);
            out.push(high);
        }
        sast::Expr::Like {
            expr: inner,
            pattern,
            escape_char,
            ..
        }
        | sast::Expr::ILike {
            expr: inner,
            pattern,
            escape_char,
            ..
        } => {
            out.push(inner);
            out.push(pattern);
            if let Some(e) = escape_char {
                out.push(e);
            }
        }
        sast::Expr::AnyOp { left, right, .. } | sast::Expr::AllOp { left, right, .. } => {
            out.push(left);
            out.push(right);
        }
        sast::Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(o) = operand {
                out.push(o);
            }
            for c in conditions {
                out.push(&c.condition);
                out.push(&c.result);
            }
            if let Some(e) = else_result {
                out.push(e);
            }
        }
        sast::Expr::Cast { expr: inner, .. }
        | sast::Expr::Extract { expr: inner, .. }
        | sast::Expr::Ceil { expr: inner, .. }
        | sast::Expr::Floor { expr: inner, .. }
        | sast::Expr::Collate { expr: inner, .. }
        | sast::Expr::AtTimeZone {
            timestamp: inner, ..
        } => {
            out.push(inner);
            if let sast::Expr::AtTimeZone { time_zone, .. } = expr {
                out.push(time_zone);
            }
        }
        sast::Expr::Function(func) => {
            if let sast::FunctionArguments::List(list) = &func.args {
                for a in &list.args {
                    if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                        out.push(e);
                    }
                }
            }
            if let Some(sast::WindowType::WindowSpec(spec)) = &func.over {
                for e in &spec.partition_by {
                    out.push(e);
                }
                for ob in &spec.order_by {
                    out.push(&ob.expr);
                }
            }
        }
        sast::Expr::Substring {
            expr: inner,
            substring_from,
            substring_for,
            ..
        } => {
            out.push(inner);
            if let Some(e) = substring_from {
                out.push(e);
            }
            if let Some(e) = substring_for {
                out.push(e);
            }
        }
        sast::Expr::Trim {
            trim_what,
            expr: inner,
            trim_characters,
            ..
        } => {
            if let Some(e) = trim_what {
                out.push(e);
            }
            out.push(inner);
            if let Some(list) = trim_characters {
                for e in list {
                    out.push(e);
                }
            }
        }
        sast::Expr::Position { expr: inner, r#in } => {
            out.push(inner);
            out.push(r#in);
        }
        sast::Expr::Array(arr) => {
            for e in &arr.elem {
                out.push(e);
            }
        }
        sast::Expr::Tuple(elems) => {
            for e in elems {
                out.push(e);
            }
        }
        sast::Expr::IsDistinctFrom(a, b) | sast::Expr::IsNotDistinctFrom(a, b) => {
            out.push(a);
            out.push(b);
        }
        sast::Expr::Lambda(l) => out.push(&l.body),
        sast::Expr::MemberOf(m) => {
            out.push(&m.value);
            out.push(&m.array);
        }
        sast::Expr::Overlay {
            expr: inner,
            overlay_what,
            overlay_from,
            overlay_for,
        } => {
            out.push(inner);
            out.push(overlay_what);
            out.push(overlay_from);
            if let Some(e) = overlay_for {
                out.push(e);
            }
        }
        sast::Expr::Exists { .. } | sast::Expr::Subquery(_) => {}
        _ => {}
    }
}

// Mutable walker (post-order), mirroring the read walker shapes.

pub(in crate::sql) fn walk_statement_mut<F>(stmt: &mut sast::Statement, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    match stmt {
        sast::Statement::Query(q) => walk_query_mut(q, f),
        sast::Statement::Insert(ins) => {
            walk_insert_source_mut(ins, f)?;
            if let Some(ret) = &mut ins.returning {
                for item in ret.iter_mut() {
                    match item {
                        sast::SelectItem::ExprWithAlias { expr, .. } => walk_expr_mut(expr, f)?,
                        sast::SelectItem::UnnamedExpr(e) => walk_expr_mut(e, f)?,
                        _ => {}
                    }
                }
            }
            Ok(())
        }
        sast::Statement::Delete(del) => {
            // Mirror of walk_stmt_read's DELETE arm: substitute
            // $n params in the predicate (design §2.1).
            if let Some(sel_e) = &mut del.selection {
                walk_expr_mut(sel_e, f)?;
            }
            if let Some(ret) = &mut del.returning {
                for item in ret.iter_mut() {
                    match item {
                        sast::SelectItem::ExprWithAlias { expr, .. } => walk_expr_mut(expr, f)?,
                        sast::SelectItem::UnnamedExpr(e) => walk_expr_mut(e, f)?,
                        _ => {}
                    }
                }
            }
            Ok(())
        }
        sast::Statement::Update(upd) => {
            // Mirror of walk_stmt_read's UPDATE arm: substitute $n
            // params in SET values, predicate and RETURNING items.
            for assignment in &mut upd.assignments {
                walk_expr_mut(&mut assignment.value, f)?;
            }
            if let Some(sel_e) = &mut upd.selection {
                walk_expr_mut(sel_e, f)?;
            }
            if let Some(ret) = &mut upd.returning {
                for item in ret.iter_mut() {
                    match item {
                        sast::SelectItem::ExprWithAlias { expr, .. } => walk_expr_mut(expr, f)?,
                        sast::SelectItem::UnnamedExpr(e) => walk_expr_mut(e, f)?,
                        _ => {}
                    }
                }
            }
            Ok(())
        }
        sast::Statement::Explain { statement, .. } => walk_statement_mut(statement, f),
        _ => Ok(()),
    }
}

fn walk_insert_source_mut<F>(ins: &mut sast::Insert, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    match &mut ins.source {
        Some(q) => walk_query_mut(q, f),
        None => Ok(()),
    }
}

fn walk_query_mut<F>(q: &mut sast::Query, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    if let Some(with) = &mut q.with {
        for cte in with.cte_tables.iter_mut() {
            walk_query_mut(&mut cte.query, f)?;
        }
    }
    walk_set_expr_mut(&mut q.body, f)?;
    if let Some(order_by) = &mut q.order_by {
        if let sast::OrderByKind::Expressions(items) = &mut order_by.kind {
            for item in items.iter_mut() {
                walk_expr_mut(&mut item.expr, f)?;
            }
        }
    }
    if let Some(lc) = &mut q.limit_clause {
        walk_limit_mut(lc, f)?;
    }
    if let Some(fetch) = &mut q.fetch {
        if let Some(qty) = &mut fetch.quantity {
            walk_expr_mut(qty, f)?;
        }
    }
    Ok(())
}

fn walk_limit_mut<F>(lc: &mut sast::LimitClause, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    match lc {
        sast::LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        } => {
            if let Some(e) = limit {
                walk_expr_mut(e, f)?;
            }
            if let Some(off) = offset {
                walk_expr_mut(&mut off.value, f)?;
            }
            for e in limit_by.iter_mut() {
                walk_expr_mut(e, f)?;
            }
            Ok(())
        }
        sast::LimitClause::OffsetCommaLimit { offset, limit } => {
            walk_expr_mut(offset, f)?;
            walk_expr_mut(limit, f)
        }
    }
}

fn walk_set_expr_mut<F>(body: &mut sast::SetExpr, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    match body {
        sast::SetExpr::Select(sel) => walk_select_mut(sel, f),
        sast::SetExpr::Query(q) => walk_query_mut(q, f),
        sast::SetExpr::SetOperation { left, right, .. } => {
            walk_set_expr_mut(left, f)?;
            walk_set_expr_mut(right, f)
        }
        sast::SetExpr::Values(values) => {
            for row in values.rows.iter_mut() {
                for e in row.content.iter_mut() {
                    walk_expr_mut(e, f)?;
                }
            }
            Ok(())
        }
        sast::SetExpr::Table(_) => Ok(()),
        sast::SetExpr::Insert(_)
        | sast::SetExpr::Update(_)
        | sast::SetExpr::Delete(_)
        | sast::SetExpr::Merge(_) => Ok(()),
    }
}

fn walk_select_mut<F>(sel: &mut sast::Select, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    for item in sel.projection.iter_mut() {
        match item {
            sast::SelectItem::UnnamedExpr(e) => walk_expr_mut(e, f)?,
            sast::SelectItem::ExprWithAlias { expr, .. } => walk_expr_mut(expr, f)?,
            _ => {}
        }
    }
    if let Some(sel_e) = &mut sel.selection {
        walk_expr_mut(sel_e, f)?;
    }
    for tfj in sel.from.iter_mut() {
        walk_table_with_joins_mut(tfj, f)?;
    }
    match &mut sel.group_by {
        sast::GroupByExpr::Expressions(exprs, _) => {
            for e in exprs.iter_mut() {
                walk_expr_mut(e, f)?;
            }
        }
        sast::GroupByExpr::All(_) => {}
    }
    if let Some(h) = &mut sel.having {
        walk_expr_mut(h, f)?;
    }
    if let Some(q) = &mut sel.qualify {
        walk_expr_mut(q, f)?;
    }
    Ok(())
}

fn walk_table_with_joins_mut<F>(tfj: &mut sast::TableWithJoins, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    walk_table_factor_mut(&mut tfj.relation, f)?;
    for join in tfj.joins.iter_mut() {
        walk_table_factor_mut(&mut join.relation, f)?;
        walk_join_operator_mut(&mut join.join_operator, f)?;
    }
    Ok(())
}

fn walk_join_operator_mut<F>(op: &mut sast::JoinOperator, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    use sast::JoinOperator as J;
    match op {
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
        | J::RightAnti(c)
        | J::StraightJoin(c) => walk_join_constraint_mut(c, f),
        J::CrossApply | J::OuterApply | J::ArrayJoin | J::LeftArrayJoin | J::InnerArrayJoin => {
            Ok(())
        }
        J::AsOf {
            match_condition,
            constraint,
        } => {
            walk_expr_mut(match_condition, f)?;
            walk_join_constraint_mut(constraint, f)
        }
    }
}

fn walk_join_constraint_mut<F>(c: &mut sast::JoinConstraint, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    match c {
        sast::JoinConstraint::On(e) => walk_expr_mut(e, f),
        sast::JoinConstraint::Using(_) | sast::JoinConstraint::UsingAlias(_, _) => Ok(()),
        sast::JoinConstraint::Natural => Ok(()),
        sast::JoinConstraint::None => Ok(()),
    }
}

fn walk_table_factor_mut<F>(tf: &mut sast::TableFactor, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    match tf {
        sast::TableFactor::NestedJoin {
            table_with_joins, ..
        } => walk_table_with_joins_mut(table_with_joins, f),
        sast::TableFactor::Derived { subquery, .. } => walk_query_mut(subquery, f),
        sast::TableFactor::TableFunction { expr, .. } => walk_expr_mut(expr, f),
        sast::TableFactor::Function { args, .. } => {
            for a in args.iter_mut() {
                if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                    walk_expr_mut(e, f)?;
                }
            }
            Ok(())
        }
        // Table-valued function call form: `FROM generate_series(1, $1)`.
        sast::TableFactor::Table { args, .. } => {
            if let Some(targs) = args.as_mut() {
                for a in targs.args.iter_mut() {
                    if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                        walk_expr_mut(e, f)?;
                    }
                }
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

pub(crate) fn walk_expr_mut<F>(expr: &mut sast::Expr, f: &mut F) -> Result<()>
where
    F: FnMut(&mut sast::Expr) -> Result<()>,
{
    // Iterative post-order traversal (Finding 8): the recursive form
    // overflowed the stack on long flat operator chains such as
    // `x = 1 AND x = 1 AND...`, because every level carried a large
    // debug frame for the full `Expr` match. Children are processed
    // before their parent, exactly as the recursive form did.
    //
    // SAFETY: every pointer in the stack points at a distinct `Expr`
    // node inside the tree rooted at `expr` (children are disjoint
    // subtrees, obtained from unique `&mut` field accesses in
    // `expr_child_ptrs_mut`). A node's pointer sits in an `Exit`
    // frame while its subtree is processed but is not dereferenced
    // until the subtree is done; by then no stack frame points into
    // that subtree. The `Exit` pointer is popped before `f` runs and
    // never used afterwards, so a callback that replaces the visited
    // node (dropping its already-visited children) cannot invalidate
    // any live stack pointer: remaining frames point at ancestors or
    // disjoint sibling subtrees.
    enum Frame {
        Enter(*mut sast::Expr),
        Exit(*mut sast::Expr),
    }
    let mut stack = vec![Frame::Enter(std::ptr::from_mut(expr))];
    while let Some(frame) = stack.pop() {
        match frame {
            Frame::Enter(ptr) => {
                let children = expr_child_ptrs_mut(unsafe { &mut *ptr });
                stack.push(Frame::Exit(ptr));
                for child in children.into_iter().rev() {
                    stack.push(Frame::Enter(child));
                }
            }
            Frame::Exit(ptr) => {
                f(unsafe { &mut *ptr })?;
            }
        }
    }
    Ok(())
}

/// Mutable child pointers of `expr`, in the same field order the old
/// recursive `collect_children_mut` visited them. Only `unsafe` use
/// is the caller's iterative stack (see `walk_expr_mut`).
pub(super) fn expr_child_ptrs_mut(expr: &mut sast::Expr) -> Vec<*mut sast::Expr> {
    let mut out: Vec<*mut sast::Expr> = Vec::new();
    match expr {
        sast::Expr::BinaryOp { left, right, .. } => {
            out.push(std::ptr::from_mut(&mut **left));
            out.push(std::ptr::from_mut(&mut **right));
        }
        sast::Expr::UnaryOp { expr: inner, .. } => {
            out.push(std::ptr::from_mut(&mut **inner));
        }
        sast::Expr::Nested(inner) => {
            out.push(std::ptr::from_mut(&mut **inner));
        }
        sast::Expr::IsNull(inner)
        | sast::Expr::IsNotNull(inner)
        | sast::Expr::IsTrue(inner)
        | sast::Expr::IsNotTrue(inner)
        | sast::Expr::IsFalse(inner)
        | sast::Expr::IsNotFalse(inner)
        | sast::Expr::IsUnknown(inner)
        | sast::Expr::IsNotUnknown(inner) => {
            out.push(std::ptr::from_mut(&mut **inner));
        }
        sast::Expr::In {
            expr: inner,
            target,
            ..
        } => {
            out.push(std::ptr::from_mut(&mut **inner));
            if let sast::InTarget::List(elems) = target {
                for e in elems.iter_mut() {
                    out.push(std::ptr::from_mut(e));
                }
            }
        }
        sast::Expr::Between {
            expr: inner,
            low,
            high,
            ..
        } => {
            out.push(std::ptr::from_mut(&mut **inner));
            out.push(std::ptr::from_mut(&mut **low));
            out.push(std::ptr::from_mut(&mut **high));
        }
        sast::Expr::Like {
            expr: inner,
            pattern,
            escape_char,
            ..
        }
        | sast::Expr::ILike {
            expr: inner,
            pattern,
            escape_char,
            ..
        } => {
            out.push(std::ptr::from_mut(&mut **inner));
            out.push(std::ptr::from_mut(&mut **pattern));
            if let Some(e) = escape_char {
                out.push(std::ptr::from_mut(&mut **e));
            }
        }
        sast::Expr::AnyOp { left, right, .. } | sast::Expr::AllOp { left, right, .. } => {
            out.push(std::ptr::from_mut(&mut **left));
            out.push(std::ptr::from_mut(&mut **right));
        }
        sast::Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(o) = operand {
                out.push(std::ptr::from_mut(&mut **o));
            }
            for c in conditions.iter_mut() {
                out.push(std::ptr::from_mut(&mut c.condition));
                out.push(std::ptr::from_mut(&mut c.result));
            }
            if let Some(e) = else_result {
                out.push(std::ptr::from_mut(&mut **e));
            }
        }
        sast::Expr::Cast { expr: inner, .. }
        | sast::Expr::Extract { expr: inner, .. }
        | sast::Expr::Ceil { expr: inner, .. }
        | sast::Expr::Floor { expr: inner, .. }
        | sast::Expr::Collate { expr: inner, .. } => {
            out.push(std::ptr::from_mut(&mut **inner));
        }
        sast::Expr::AtTimeZone {
            timestamp: inner,
            time_zone,
        } => {
            out.push(std::ptr::from_mut(&mut **inner));
            out.push(std::ptr::from_mut(&mut **time_zone));
        }
        sast::Expr::Function(func) => {
            if let sast::FunctionArguments::List(list) = &mut func.args {
                for a in list.args.iter_mut() {
                    if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                        out.push(std::ptr::from_mut(e));
                    }
                }
            }
            if let Some(sast::WindowType::WindowSpec(spec)) = &mut func.over {
                for e in spec.partition_by.iter_mut() {
                    out.push(std::ptr::from_mut(e));
                }
                for ob in spec.order_by.iter_mut() {
                    out.push(std::ptr::from_mut(&mut ob.expr));
                }
            }
        }
        sast::Expr::Substring {
            expr: inner,
            substring_from,
            substring_for,
            ..
        } => {
            out.push(std::ptr::from_mut(&mut **inner));
            if let Some(e) = substring_from {
                out.push(std::ptr::from_mut(&mut **e));
            }
            if let Some(e) = substring_for {
                out.push(std::ptr::from_mut(&mut **e));
            }
        }
        sast::Expr::Trim {
            trim_what,
            expr: inner,
            trim_characters,
            ..
        } => {
            if let Some(e) = trim_what {
                out.push(std::ptr::from_mut(&mut **e));
            }
            out.push(std::ptr::from_mut(&mut **inner));
            if let Some(list) = trim_characters {
                for e in list.iter_mut() {
                    out.push(std::ptr::from_mut(e));
                }
            }
        }
        sast::Expr::Position { expr: inner, r#in } => {
            out.push(std::ptr::from_mut(&mut **inner));
            out.push(std::ptr::from_mut(&mut **r#in));
        }
        sast::Expr::Array(arr) => {
            for e in arr.elem.iter_mut() {
                out.push(std::ptr::from_mut(e));
            }
        }
        sast::Expr::Tuple(elems) => {
            for e in elems.iter_mut() {
                out.push(std::ptr::from_mut(e));
            }
        }
        sast::Expr::IsDistinctFrom(a, b) | sast::Expr::IsNotDistinctFrom(a, b) => {
            out.push(std::ptr::from_mut(&mut **a));
            out.push(std::ptr::from_mut(&mut **b));
        }
        sast::Expr::CompoundFieldAccess { root, access_chain } => {
            out.push(std::ptr::from_mut(&mut **root));
            for acc in access_chain.iter_mut() {
                let inner: Option<&mut sast::Expr> = match acc {
                    sast::AccessExpr::Dot(e) => Some(e),
                    sast::AccessExpr::Subscript(sast::Subscript::Index { index }) => Some(index),
                    sast::AccessExpr::Subscript(sast::Subscript::Slice {
                        lower_bound,
                        stride,
                        ..
                    }) => {
                        let mut first: Option<&mut sast::Expr> = None;
                        if let Some(lb) = lower_bound {
                            first = Some(lb);
                        } else if let Some(st) = stride {
                            first = Some(st);
                        }
                        first
                    }
                };
                if let Some(inner) = inner {
                    out.push(std::ptr::from_mut(inner));
                }
            }
        }
        sast::Expr::Lambda(l) => {
            out.push(std::ptr::from_mut(&mut l.body));
        }
        sast::Expr::MemberOf(m) => {
            out.push(std::ptr::from_mut(&mut m.value));
            out.push(std::ptr::from_mut(&mut m.array));
        }
        sast::Expr::Overlay {
            expr: inner,
            overlay_what,
            overlay_from,
            overlay_for,
        } => {
            out.push(std::ptr::from_mut(&mut **inner));
            out.push(std::ptr::from_mut(&mut **overlay_what));
            out.push(std::ptr::from_mut(&mut **overlay_from));
            if let Some(e) = overlay_for {
                out.push(std::ptr::from_mut(&mut **e));
            }
        }
        _ => {}
    }
    out
}
