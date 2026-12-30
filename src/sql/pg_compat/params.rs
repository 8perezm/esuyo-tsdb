use super::*;

/// Parse one statement and bind extended-protocol parameters into its
/// AST, returning the rewritten statement plus time-series extras.
/// Shared by the materialised executor and the streaming SELECT path so
/// both plan the *same* statement (errors stay identical when streaming
/// declines a shape and falls back).
pub(crate) fn parse_one_with_params(
    engine: &crate::Engine,
    sql: &str,
    params: &[Value],
    hints: &[Option<u32>],
) -> Result<(sast::Statement, super::super::ts_syntax::TsExtras)> {
    let (mut stmt, extras) = engine.parse_one(sql)?;
    maybe_refresh(engine, sql)?;
    let count = placeholder_count(&stmt);
    if count > MAX_PLACEHOLDER_PARAMS {
        return Err(Error::TypeError(format!(
            "statement requires {count} parameters, exceeding the maximum of {MAX_PLACEHOLDER_PARAMS}"
        )));
    }
    if params.len() != count {
        return Err(Error::TypeError(format!(
            "bind supplies {} parameters, but prepared statement requires {count}",
            params.len()
        )));
    }
    let hints: Vec<Option<u32>> = (0..count)
        .map(|i| hints.get(i).copied().flatten())
        .collect();
    substitute_params(&mut stmt, params, &hints)?;
    rewrite_statement_maybe(engine, &mut stmt, sql)?;
    Ok((stmt, extras))
}

pub(super) fn dummy_value(oid: Option<u32>) -> Value {
    match oid {
        // A valid one-element array literal for the element type:
        // `"{1}"::timestamp[]` does not parse, which would make
        // Describe fail for `ts = ANY($1)` once the parameter is
        // (correctly) inferred as timestamp[] (#605).
        Some(o) if is_array_oid(o) => {
            let elem = match o {
                1000 => "t",
                1115 | 1185 => "1970-01-01 00:00:00",
                1182 => "1970-01-01",
                1183 => "00:00:00",
                1187 => "0",
                2951 => "00000000-0000-0000-0000-000000000000",
                1009 | 1014 | 1015 => "x",
                _ => "1",
            };
            Value::Text(format!("{{{elem}}}"))
        }
        Some(OID_BOOL) => Value::Bool(false),
        Some(OID_INT2) | Some(OID_INT4) | Some(OID_INT8) | Some(OID_OID) => Value::Long(0),
        Some(OID_FLOAT4) | Some(OID_FLOAT8) => Value::Float(0.0),
        Some(OID_TIMESTAMP) => Value::Timestamp(0),
        // A timestamptz hint must dummy-plan as timestamptz, or
        // Describe reports OID 1114 for `SELECT $1` and drivers
        // decode the result as a naive timestamp (defect #8).
        Some(OID_TIMESTAMPTZ) => Value::TimestampTz(0),
        Some(OID_TIME) => Value::Time(0),
        Some(OID_INTERVAL) => Value::Interval(crate::sql::tz::PgInterval::ZERO),
        Some(OID_DATE) => Value::Date(0),
        Some(OID_TEXT) | Some(OID_VARCHAR) | Some(OID_BPCHAR) | Some(19) => {
            Value::Text(String::new())
        }
        _ => Value::Null,
    }
}

fn placeholder_slot(e: &sast::Expr) -> Option<usize> {
    match e {
        sast::Expr::Nested(inner) => placeholder_slot(inner),
        sast::Expr::Value(v) => match &v.value {
            sast::Value::Placeholder(p) => placeholder_index(p).and_then(|n| n.checked_sub(1)),
            _ => None,
        },
        _ => None,
    }
}

pub(super) fn infer_param_types(
    stmt: &sast::Statement,
    engine: &crate::Engine,
    hints: &mut [Option<u32>],
) {
    // OID 0 in a Parse message means "unspecified" (pgjdbc sends a
    // 0 slot per parameter): normalize it to None so inference runs
    // and can report the real column type. Leaving Some(0) in place
    // made every pgjdbc parameter report OID 705, and pgjdbc then
    // encoded e.g. setDate values as timestamp text (`2024-06-15
    // +01`) that no DATE column accepts.
    for h in hints.iter_mut() {
        if *h == Some(0) {
            *h = None;
        }
    }
    if hints.iter().all(|h| h.is_some()) {
        return;
    }
    // Only the tables this statement references can contribute column
    // types (see `referenced_table_names`); gathering every user
    // table here taxed each Parse/Describe on multi-table catalogs.
    let users = gather_named_users(engine, &referenced_table_names(stmt));
    let mut tables = from_table_columns(stmt, &users);
    // UPDATE/INSERT target columns participate in parameter inference
    // too (`UPDATE t SET col = $1`, `INSERT INTO t (col) VALUES ($1)`).
    let mut update_target: Option<(String, Vec<crate::ColumnDef>)> = None;
    if let sast::Statement::Update(upd) = stmt {
        if let sast::TableFactor::Table { name, alias, .. } = &upd.table.relation {
            let tname = name
                .0
                .last()
                .map(|p| p.to_string().to_ascii_lowercase())
                .unwrap_or_default();
            if let Some(u) = users.iter().find(|u| u.name.eq_ignore_ascii_case(&tname)) {
                let a = alias
                    .as_ref()
                    .map(|a| a.name.value.to_ascii_lowercase())
                    .unwrap_or_else(|| tname.clone());
                tables.push((a, u.schema.clone()));
                update_target = Some((tname, u.schema.clone()));
            }
        }
    }
    if let sast::Statement::Insert(ins) = stmt {
        if let sast::TableObject::TableName(name) = &ins.table {
            let tname = name
                .0
                .last()
                .map(|p| p.to_string().to_ascii_lowercase())
                .unwrap_or_default();
            if let Some(u) = users.iter().find(|u| u.name.eq_ignore_ascii_case(&tname)) {
                let col_names: Vec<String> = if ins.columns.is_empty() {
                    u.schema
                        .iter()
                        .map(|c| c.name.to_ascii_lowercase())
                        .collect()
                } else {
                    ins.columns
                        .iter()
                        .map(|c| {
                            c.0.last()
                                .map(|p| p.to_string().to_ascii_lowercase())
                                .unwrap_or_default()
                        })
                        .collect()
                };
                if let Some(src) = &ins.source {
                    if let sast::SetExpr::Values(vals) = src.body.as_ref() {
                        for row in &vals.rows {
                            for (i, expr) in row.iter().enumerate() {
                                if let Some(slot_idx) = placeholder_slot(expr) {
                                    if let Some(col_name) = col_names.get(i) {
                                        if let Some(c) = u
                                            .schema
                                            .iter()
                                            .find(|c| c.name.eq_ignore_ascii_case(col_name))
                                        {
                                            if let Some(slot) = hints.get_mut(slot_idx) {
                                                if slot.is_none() {
                                                    *slot = Some(column_param_oid(c));
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                tables.push((tname, u.schema.clone()));
            }
        }
    }
    if let Some((_, schema)) = &update_target {
        if let sast::Statement::Update(upd) = stmt {
            for a in &upd.assignments {
                if let sast::AssignmentTarget::ColumnName(name) = &a.target {
                    if let Some(slot_idx) = placeholder_slot(&a.value) {
                        let col_name = name
                            .0
                            .last()
                            .map(|p| p.to_string().to_ascii_lowercase())
                            .unwrap_or_default();
                        if let Some(c) = schema
                            .iter()
                            .find(|c| c.name.eq_ignore_ascii_case(&col_name))
                        {
                            if let Some(slot) = hints.get_mut(slot_idx) {
                                if slot.is_none() {
                                    *slot = Some(column_param_oid(c));
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    let resolve = |qualifier: Option<&str>, name: &str| -> Option<u32> {
        let candidates: Vec<&Vec<crate::ColumnDef>> = match qualifier {
            Some(q) => tables
                .iter()
                .filter(|(a, _)| a.eq_ignore_ascii_case(q))
                .map(|(_, cols)| cols)
                .collect(),
            None => tables.iter().map(|(_, cols)| cols).collect(),
        };
        let mut found: Option<u32> = None;
        for cols in candidates {
            if let Some(c) = cols.iter().find(|c| c.name.eq_ignore_ascii_case(name)) {
                let oid = column_param_oid(c);
                match found {
                    None => found = Some(oid),
                    Some(prev) if prev != oid => return None,
                    _ => {}
                }
            }
        }
        found
    };
    // Scalar type of a comparison operand: a resolvable column ref
    // (`a`), a cast (`a::int`), or either nested. `None` when the
    // operand is anything else (placeholder, expression, ...).
    let side_oid = |e: &sast::Expr| -> Option<u32> {
        let mut cur = e;
        loop {
            match cur {
                sast::Expr::Nested(inner) => cur = inner,
                sast::Expr::Cast { data_type, .. } => return data_type_param_oid(data_type),
                _ => {
                    return column_ref_name(cur)
                        .and_then(|(qual, name)| resolve(qual.as_deref(), &name))
                }
            }
        }
    };
    let _ = walk_statement(stmt, &mut |e: &sast::Expr| {
        // `$1::type`
        if let sast::Expr::Cast {
            expr, data_type, ..
        } = e
        {
            if let Some(slot) = placeholder_slot(expr).and_then(|i| hints.get_mut(i)) {
                if slot.is_none() {
                    *slot = data_type_param_oid(data_type);
                }
            }
        }
        // `col IN ($1, $2)` (#605): every direct placeholder element
        // takes the compared operand's type, as PostgreSQL reports
        // (`a IN ($1,$2)` -> int4, int4). Cast elements keep their
        // cast type via the Cast arm above. The symmetric
        // `$1 IN (a, b)` takes the elements' agreed type.
        if let sast::Expr::In {
            expr: target,
            target: sast::InTarget::List(elems),
            ..
        } = e
        {
            if let Some(oid) = side_oid(target) {
                for el in elems {
                    if let Some(slot) = placeholder_slot(el).and_then(|i| hints.get_mut(i)) {
                        if slot.is_none() {
                            *slot = Some(oid);
                        }
                    }
                }
            } else if let Some(i) = placeholder_slot(target) {
                let mut agreed: Option<u32> = None;
                let mut unanimous = true;
                for el in elems {
                    match side_oid(el) {
                        Some(o) if agreed.is_none() => agreed = Some(o),
                        Some(o) if agreed == Some(o) => {}
                        _ => unanimous = false,
                    }
                }
                if unanimous {
                    if let Some(slot) = hints.get_mut(i) {
                        if slot.is_none() {
                            *slot = agreed;
                        }
                    }
                }
            }
        }
        // `col <cmp> ANY($1)` / `col <cmp> ALL($1)` (#605): the
        // placeholder is an ARRAY of the other operand's type
        // (`a = ANY($1)` -> int4[] 1007). The reversed shape
        // `$1 <cmp> ANY(array_col)` takes the array's element type.
        // A placeholder inside `ANY(ARRAY[$1,...])` is NOT typed:
        // PostgreSQL resolves those params as text and rejects
        // `int = text` (probed on 18.7), so they stay unknown.
        if let sast::Expr::AnyOp { left, right, .. } | sast::Expr::AllOp { left, right, .. } = e {
            if let Some(i) = placeholder_slot(right) {
                if let Some(elem) = side_oid(left) {
                    if let Some(slot) = hints.get_mut(i) {
                        if slot.is_none() {
                            *slot = array_oid_of_elem(elem);
                        }
                    }
                }
            }
            if let Some(i) = placeholder_slot(left) {
                if let Some(arr) = side_oid(right).filter(|o| is_array_oid(*o)) {
                    if let Some(slot) = hints.get_mut(i) {
                        if slot.is_none() {
                            *slot = elem_oid_of_array(arr);
                        }
                    }
                }
            }
        }
        // `col BETWEEN $1 AND $2`: both bounds take the operand type
        // (PostgreSQL reports int4, int4 for an INT column).
        if let sast::Expr::Between {
            expr: operand,
            low,
            high,
            ..
        } = e
        {
            if let Some(oid) = side_oid(operand) {
                for bound in [low, high] {
                    if let Some(slot) = placeholder_slot(bound).and_then(|i| hints.get_mut(i)) {
                        if slot.is_none() {
                            *slot = Some(oid);
                        }
                    }
                }
            }
        }
        // `col <cmp> $1` / `$1 <cmp> col`
        if let sast::Expr::BinaryOp { left, op, right } = e {
            let cmp = matches!(
                op,
                sast::BinaryOperator::Eq
                    | sast::BinaryOperator::NotEq
                    | sast::BinaryOperator::Lt
                    | sast::BinaryOperator::LtEq
                    | sast::BinaryOperator::Gt
                    | sast::BinaryOperator::GtEq
            );
            if cmp {
                let pair = [
                    (placeholder_slot(left), column_ref_name(right)),
                    (placeholder_slot(right), column_ref_name(left)),
                ];
                for (slot_idx, col) in pair {
                    if let (Some(i), Some((qual, name))) = (slot_idx, col) {
                        if let Some(slot) = hints.get_mut(i) {
                            if slot.is_none() {
                                if let Some(oid) = resolve(qual.as_deref(), &name) {
                                    *slot = Some(oid);
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(())
    });
    // `LIMIT $1` / `OFFSET $1` / `FETCH FIRST $1 ROWS` (#605):
    // PostgreSQL types these parameters int8 (a cast keeps its own
    // type, handled inside the collector). The generic walk above
    // cannot see the clause context, so collect limit positions
    // with a dedicated query traversal.
    infer_limit_param_types(stmt, hints);
}

/// Fill LIMIT/OFFSET/FETCH placeholder slots that are still
/// unhinted: a direct placeholder takes int8 (PostgreSQL's type for
/// the row-count parameters), a cast-wrapped one takes the cast
/// type. An explicit client hint or cast already recorded wins.
fn infer_limit_param_types(stmt: &sast::Statement, hints: &mut [Option<u32>]) {
    fn slot(e: &sast::Expr, hints: &mut [Option<u32>]) {
        let (idx, oid) = match e {
            sast::Expr::Nested(inner) => return slot(inner, hints),
            sast::Expr::Cast {
                expr: inner,
                data_type,
                ..
            } => match placeholder_slot(inner) {
                Some(i) => (i, data_type_param_oid(data_type)),
                None => return,
            },
            _ => match placeholder_slot(e) {
                Some(i) => (i, Some(OID_INT8)),
                None => return,
            },
        };
        if let Some(s) = hints.get_mut(idx) {
            if s.is_none() {
                *s = oid;
            }
        }
    }
    // The stack holds OWNED queries (cloned subqueries, as
    // `placeholder_count` does): references borrowed from inside
    // the walk closure cannot escape it (lifetime invariance).
    fn scan_expr(e: &sast::Expr, stack: &mut Vec<sast::Query>) {
        let _ = walk_expr_read(e, &mut |x: &sast::Expr| {
            match x {
                sast::Expr::Subquery(q) => stack.push((**q).clone()),
                sast::Expr::Exists { subquery, .. } => stack.push((**subquery).clone()),
                sast::Expr::In {
                    target: sast::InTarget::Subquery(q),
                    ..
                } => stack.push((**q).clone()),
                _ => {}
            }
            Ok(())
        });
    }
    fn factor(tf: &sast::TableFactor, stack: &mut Vec<sast::Query>) {
        match tf {
            sast::TableFactor::Derived { subquery, .. } => stack.push((**subquery).clone()),
            sast::TableFactor::NestedJoin {
                table_with_joins, ..
            } => {
                factor(&table_with_joins.relation, stack);
                for j in &table_with_joins.joins {
                    factor(&j.relation, stack);
                    match &j.join_operator {
                        sast::JoinOperator::Inner(sast::JoinConstraint::On(e))
                        | sast::JoinOperator::Left(sast::JoinConstraint::On(e))
                        | sast::JoinOperator::LeftOuter(sast::JoinConstraint::On(e))
                        | sast::JoinOperator::RightOuter(sast::JoinConstraint::On(e))
                        | sast::JoinOperator::FullOuter(sast::JoinConstraint::On(e)) => {
                            scan_expr(e, stack)
                        }
                        sast::JoinOperator::AsOf {
                            match_condition, ..
                        } => scan_expr(match_condition, stack),
                        _ => {}
                    }
                }
            }
            sast::TableFactor::TableFunction { expr, .. } => scan_expr(expr, stack),
            sast::TableFactor::Function { args, .. } => {
                for a in args {
                    if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                        scan_expr(e, stack);
                    }
                }
            }
            sast::TableFactor::Table {
                args: Some(targs), ..
            } => {
                for a in &targs.args {
                    if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                        scan_expr(e, stack);
                    }
                }
            }
            _ => {}
        }
    }
    fn set_expr(body: &sast::SetExpr, stack: &mut Vec<sast::Query>) {
        match body {
            sast::SetExpr::Select(sel) => {
                for item in &sel.projection {
                    match item {
                        sast::SelectItem::UnnamedExpr(e)
                        | sast::SelectItem::ExprWithAlias { expr: e, .. } => scan_expr(e, stack),
                        _ => {}
                    }
                }
                if let Some(e) = &sel.selection {
                    scan_expr(e, stack);
                }
                for tfj in &sel.from {
                    factor(&tfj.relation, stack);
                    for j in &tfj.joins {
                        factor(&j.relation, stack);
                        match &j.join_operator {
                            sast::JoinOperator::Inner(sast::JoinConstraint::On(e))
                            | sast::JoinOperator::Left(sast::JoinConstraint::On(e))
                            | sast::JoinOperator::LeftOuter(sast::JoinConstraint::On(e))
                            | sast::JoinOperator::RightOuter(sast::JoinConstraint::On(e))
                            | sast::JoinOperator::FullOuter(sast::JoinConstraint::On(e)) => {
                                scan_expr(e, stack)
                            }
                            sast::JoinOperator::AsOf {
                                match_condition, ..
                            } => scan_expr(match_condition, stack),
                            _ => {}
                        }
                    }
                }
                if let sast::GroupByExpr::Expressions(exprs, _) = &sel.group_by {
                    for e in exprs {
                        scan_expr(e, stack);
                    }
                }
                if let Some(e) = &sel.having {
                    scan_expr(e, stack);
                }
                if let Some(e) = &sel.qualify {
                    scan_expr(e, stack);
                }
            }
            sast::SetExpr::Query(q) => stack.push((**q).clone()),
            sast::SetExpr::SetOperation { left, right, .. } => {
                set_expr(left, stack);
                set_expr(right, stack);
            }
            sast::SetExpr::Values(values) => {
                for row in &values.rows {
                    for e in &row.content {
                        scan_expr(e, stack);
                    }
                }
            }
            _ => {}
        }
    }
    fn process(q: &sast::Query, stack: &mut Vec<sast::Query>, hints: &mut [Option<u32>]) {
        if let Some(with) = &q.with {
            for cte in &with.cte_tables {
                stack.push((*cte.query).clone());
            }
        }
        if let Some(lc) = &q.limit_clause {
            match lc {
                sast::LimitClause::LimitOffset { limit, offset, .. } => {
                    if let Some(e) = limit {
                        slot(e, hints);
                    }
                    if let Some(off) = offset {
                        slot(&off.value, hints);
                    }
                }
                sast::LimitClause::OffsetCommaLimit { offset, limit } => {
                    slot(limit, hints);
                    slot(offset, hints);
                }
            }
        }
        if let Some(fetch) = &q.fetch {
            if let Some(qty) = &fetch.quantity {
                slot(qty, hints);
            }
        }
        set_expr(&q.body, stack);
    }
    let mut stack: Vec<sast::Query> = Vec::new();
    fn stmt_query(s: &sast::Statement, stack: &mut Vec<sast::Query>, hints: &mut [Option<u32>]) {
        match s {
            sast::Statement::Query(q) => process(q, stack, hints),
            sast::Statement::Insert(ins) => {
                if let Some(src) = &ins.source {
                    stack.push((**src).clone());
                }
            }
            sast::Statement::Explain { statement, .. } => stmt_query(statement, stack, hints),
            _ => {}
        }
    }
    stmt_query(stmt, &mut stack, hints);
    while let Some(q) = stack.pop() {
        process(&q, &mut stack, hints);
    }
}

// ---------------------------------------------------------------------------
// Placeholder substitution / PG rewrites (hand walkers over the AST that
// the planner supports; exotic nodes are left for the planner to reject).
// ---------------------------------------------------------------------------

/// PostgreSQL's hard limit on extended-query parameters (the
/// protocol carries the count in a u16). Wire-supplied `$n` counts
/// above this are rejected before any count-sized allocation
/// (Finding 11).
pub(crate) const MAX_PLACEHOLDER_PARAMS: usize = 65535;

fn placeholder_index(text: &str) -> Option<usize> {
    let t = text.trim();
    if t == "?" {
        return None; // sequential, handled by caller state
    }
    t.strip_prefix('$').and_then(|n| n.parse::<usize>().ok())
}

fn is_placeholder(text: &str) -> bool {
    let t = text.trim();
    t == "?" || (t.starts_with('$') && t[1..].chars().all(|c| c.is_ascii_digit()) && t.len() > 1)
}

/// Maximum `$n` (or count of `?`) in the statement. This walk is
/// deep: it descends into subquery / EXISTS / IN-subquery interiors
/// and `UNNEST` factors, which the generic expression walkers do not
/// (they stop at subquery nodes). Parameters there — a TVF argument
/// inside a scalar subquery or CTE, an element of an `unnest`
/// ARRAY — must count exactly like top-level ones, or the bind
/// parameter count mismatches and the parameters never fold.
pub(crate) fn placeholder_count(stmt: &sast::Statement) -> usize {
    #[derive(Default)]
    struct Counting {
        max_n: usize,
        q_count: usize,
    }
    fn count_one(expr: &sast::Expr, st: &mut Counting) {
        if let sast::Expr::Value(v) = expr {
            if let sast::Value::Placeholder(p) = &v.value {
                if p.trim() == "?" {
                    st.q_count += 1;
                } else if let Some(n) = placeholder_index(p) {
                    st.max_n = st.max_n.max(n);
                }
            }
        }
    }
    fn count_expr(expr: &sast::Expr, st: &mut Counting) {
        let mut subs: Vec<sast::Query> = Vec::new();
        let _ = walk_expr_read(expr, &mut |e: &sast::Expr| {
            count_one(e, st);
            match e {
                sast::Expr::Subquery(q) => subs.push((**q).clone()),
                sast::Expr::Exists { subquery, .. } => subs.push((**subquery).clone()),
                sast::Expr::In {
                    target: sast::InTarget::Subquery(q),
                    ..
                } => subs.push((**q).clone()),
                _ => {}
            }
            Ok(())
        });
        for q in &subs {
            count_query(q, st);
        }
    }
    fn count_query(q: &sast::Query, st: &mut Counting) {
        if let Some(with) = &q.with {
            for cte in &with.cte_tables {
                count_query(&cte.query, st);
            }
        }
        count_set_expr(&q.body, st);
        if let Some(order_by) = &q.order_by {
            if let sast::OrderByKind::Expressions(items) = &order_by.kind {
                for item in items {
                    count_expr(&item.expr, st);
                }
            }
        }
        if let Some(lc) = &q.limit_clause {
            match lc {
                sast::LimitClause::LimitOffset {
                    limit,
                    offset,
                    limit_by,
                } => {
                    if let Some(e) = limit {
                        count_expr(e, st);
                    }
                    if let Some(off) = offset {
                        count_expr(&off.value, st);
                    }
                    for e in limit_by {
                        count_expr(e, st);
                    }
                }
                sast::LimitClause::OffsetCommaLimit { offset, limit } => {
                    count_expr(offset, st);
                    count_expr(limit, st);
                }
            }
        }
        // `FETCH FIRST $1 ROWS ONLY`: the quantity is a parameter
        // like LIMIT's (#605).
        if let Some(fetch) = &q.fetch {
            if let Some(qty) = &fetch.quantity {
                count_expr(qty, st);
            }
        }
    }
    fn count_set_expr(body: &sast::SetExpr, st: &mut Counting) {
        match body {
            sast::SetExpr::Select(sel) => count_select(sel, st),
            sast::SetExpr::Query(q) => count_query(q, st),
            sast::SetExpr::SetOperation { left, right, .. } => {
                count_set_expr(left, st);
                count_set_expr(right, st);
            }
            sast::SetExpr::Values(values) => {
                for row in &values.rows {
                    for e in &row.content {
                        count_expr(e, st);
                    }
                }
            }
            _ => {}
        }
    }
    fn count_select(sel: &sast::Select, st: &mut Counting) {
        for item in &sel.projection {
            match item {
                sast::SelectItem::UnnamedExpr(e)
                | sast::SelectItem::ExprWithAlias { expr: e, .. } => count_expr(e, st),
                _ => {}
            }
        }
        if let Some(e) = &sel.selection {
            count_expr(e, st);
        }
        for tfj in &sel.from {
            count_twj(tfj, st);
        }
        if let sast::GroupByExpr::Expressions(exprs, _) = &sel.group_by {
            for e in exprs {
                count_expr(e, st);
            }
        }
        if let Some(e) = &sel.having {
            count_expr(e, st);
        }
        if let Some(e) = &sel.qualify {
            count_expr(e, st);
        }
    }
    fn count_twj(tfj: &sast::TableWithJoins, st: &mut Counting) {
        count_factor(&tfj.relation, st);
        for j in &tfj.joins {
            count_factor(&j.relation, st);
            match &j.join_operator {
                sast::JoinOperator::Inner(sast::JoinConstraint::On(e))
                | sast::JoinOperator::Left(sast::JoinConstraint::On(e))
                | sast::JoinOperator::LeftOuter(sast::JoinConstraint::On(e))
                | sast::JoinOperator::RightOuter(sast::JoinConstraint::On(e))
                | sast::JoinOperator::FullOuter(sast::JoinConstraint::On(e)) => count_expr(e, st),
                sast::JoinOperator::AsOf {
                    match_condition, ..
                } => count_expr(match_condition, st),
                _ => {}
            }
        }
    }
    fn count_factor(tf: &sast::TableFactor, st: &mut Counting) {
        match tf {
            sast::TableFactor::NestedJoin {
                table_with_joins, ..
            } => count_twj(table_with_joins, st),
            sast::TableFactor::Derived { subquery, .. } => count_query(subquery, st),
            sast::TableFactor::TableFunction { expr, .. } => count_expr(expr, st),
            sast::TableFactor::Function { args, .. } => {
                for a in args {
                    if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                        count_expr(e, st);
                    }
                }
            }
            sast::TableFactor::UNNEST { array_exprs, .. } => {
                for e in array_exprs {
                    count_expr(e, st);
                }
            }
            sast::TableFactor::Table {
                args: Some(targs), ..
            } => {
                for a in &targs.args {
                    if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                        count_expr(e, st);
                    }
                }
            }
            _ => {}
        }
    }
    fn count_stmt(stmt: &sast::Statement, st: &mut Counting) {
        match stmt {
            sast::Statement::Query(q) => count_query(q, st),
            sast::Statement::Insert(ins) => {
                if let Some(src) = &ins.source {
                    count_query(src, st);
                }
                // placeholders in ON CONFLICT DO UPDATE
                // SET/WHERE count toward the bind total too.
                if let Some(sast::OnInsert::OnConflict(oc)) = &ins.on {
                    if let sast::OnConflictAction::DoUpdate(du) = &oc.action {
                        for a in &du.assignments {
                            count_expr(&a.value, st);
                        }
                        if let Some(sel) = &du.selection {
                            count_expr(sel, st);
                        }
                    }
                    if let Some(sast::ConflictTarget::Columns {
                        predicate: Some(p), ..
                    }) = &oc.conflict_target
                    {
                        count_expr(p, st);
                    }
                }
                if let Some(ret) = &ins.returning {
                    for item in ret {
                        match item {
                            sast::SelectItem::ExprWithAlias { expr, .. }
                            | sast::SelectItem::UnnamedExpr(expr) => count_expr(expr, st),
                            _ => {}
                        }
                    }
                }
            }
            sast::Statement::Delete(del) => {
                if let Some(e) = &del.selection {
                    count_expr(e, st);
                }
                if let Some(ret) = &del.returning {
                    for item in ret {
                        match item {
                            sast::SelectItem::ExprWithAlias { expr, .. }
                            | sast::SelectItem::UnnamedExpr(expr) => count_expr(expr, st),
                            _ => {}
                        }
                    }
                }
            }
            sast::Statement::Update(upd) => {
                for a in &upd.assignments {
                    count_expr(&a.value, st);
                }
                if let Some(e) = &upd.selection {
                    count_expr(e, st);
                }
                if let Some(ret) = &upd.returning {
                    for item in ret {
                        match item {
                            sast::SelectItem::ExprWithAlias { expr, .. }
                            | sast::SelectItem::UnnamedExpr(expr) => count_expr(expr, st),
                            _ => {}
                        }
                    }
                }
            }
            sast::Statement::Explain { statement, .. } => count_stmt(statement, st),
            _ => {}
        }
    }
    let mut st = Counting::default();
    count_stmt(stmt, &mut st);
    if st.q_count > 0 {
        st.q_count
    } else {
        st.max_n
    }
}

/// Substitute `$n` / `?` placeholders everywhere they can appear,
/// including inside subquery, EXISTS and IN-subquery interiors,
/// CTE bodies and `UNNEST` factors — the positions the generic
/// statement walkers stop at. Without the deep descent a parameter
/// in a constant-required position (a TVF argument in a subquery,
/// an `unnest` ARRAY element) never folds to a constant.
pub(super) fn substitute_params(
    stmt: &mut sast::Statement,
    params: &[Value],
    hints: &[Option<u32>],
) -> Result<()> {
    struct Subst<'a> {
        params: &'a [Value],
        hints: &'a [Option<u32>],
        seq: usize, // next index for `?` placeholders
    }
    impl Subst<'_> {
        fn replace_node(&mut self, expr: &mut sast::Expr) -> Result<()> {
            let placeholder: Option<String> = match expr {
                sast::Expr::Value(v) => match &v.value {
                    sast::Value::Placeholder(p) if is_placeholder(p) => Some(p.clone()),
                    _ => None,
                },
                _ => None,
            };
            let Some(p) = placeholder else {
                return Ok(());
            };
            let idx = if p.trim() == "?" {
                let i = self.seq;
                self.seq += 1;
                i + 1 // 1-based
            } else {
                placeholder_index(&p).unwrap_or(0)
            };
            if idx == 0 {
                return Err(Error::Parse(format!("invalid parameter placeholder {p:?}")));
            }
            let slot = idx - 1;
            let value = self.params.get(slot).cloned().ok_or_else(|| {
                Error::TypeError(format!(
                    "bind supplies {} parameters, but prepared statement requires a value for ${idx}",
                    self.params.len()
                ))
            })?;
            let hint = self.hints.get(slot).copied().flatten();
            *expr = value_to_ast_expr(&value, hint);
            Ok(())
        }

        fn stmt(&mut self, stmt: &mut sast::Statement) -> Result<()> {
            match stmt {
                sast::Statement::Query(q) => self.query(q),
                sast::Statement::Insert(ins) => {
                    if let Some(src) = &mut ins.source {
                        self.query(src)?;
                    }
                    // ON CONFLICT DO UPDATE SET/WHERE may bind
                    // parameters too; without this descent they reach
                    // the planner as bare placeholders.
                    if let Some(sast::OnInsert::OnConflict(oc)) = &mut ins.on {
                        if let sast::OnConflictAction::DoUpdate(du) = &mut oc.action {
                            for a in &mut du.assignments {
                                self.expr(&mut a.value)?;
                            }
                            if let Some(sel) = &mut du.selection {
                                self.expr(sel)?;
                            }
                        }
                        if let Some(sast::ConflictTarget::Columns {
                            predicate: Some(p), ..
                        }) = &mut oc.conflict_target
                        {
                            self.expr(p)?;
                        }
                    }
                    if let Some(ret) = &mut ins.returning {
                        for item in ret.iter_mut() {
                            match item {
                                sast::SelectItem::ExprWithAlias { expr, .. }
                                | sast::SelectItem::UnnamedExpr(expr) => self.expr(expr)?,
                                _ => {}
                            }
                        }
                    }
                    Ok(())
                }
                sast::Statement::Delete(del) => {
                    if let Some(e) = &mut del.selection {
                        self.expr(e)?;
                    }
                    if let Some(ret) = &mut del.returning {
                        for item in ret.iter_mut() {
                            match item {
                                sast::SelectItem::ExprWithAlias { expr, .. }
                                | sast::SelectItem::UnnamedExpr(expr) => self.expr(expr)?,
                                _ => {}
                            }
                        }
                    }
                    Ok(())
                }
                sast::Statement::Update(upd) => {
                    for a in &mut upd.assignments {
                        self.expr(&mut a.value)?;
                    }
                    if let Some(e) = &mut upd.selection {
                        self.expr(e)?;
                    }
                    if let Some(ret) = &mut upd.returning {
                        for item in ret.iter_mut() {
                            match item {
                                sast::SelectItem::ExprWithAlias { expr, .. }
                                | sast::SelectItem::UnnamedExpr(expr) => self.expr(expr)?,
                                _ => {}
                            }
                        }
                    }
                    Ok(())
                }
                sast::Statement::Explain { statement, .. } => self.stmt(statement),
                _ => Ok(()),
            }
        }

        fn query(&mut self, q: &mut sast::Query) -> Result<()> {
            if let Some(with) = &mut q.with {
                for cte in with.cte_tables.iter_mut() {
                    self.query(&mut cte.query)?;
                }
            }
            self.set_expr(&mut q.body)?;
            if let Some(order_by) = &mut q.order_by {
                if let sast::OrderByKind::Expressions(items) = &mut order_by.kind {
                    for item in items.iter_mut() {
                        self.expr(&mut item.expr)?;
                    }
                }
            }
            if let Some(lc) = &mut q.limit_clause {
                match lc {
                    sast::LimitClause::LimitOffset {
                        limit,
                        offset,
                        limit_by,
                    } => {
                        if let Some(e) = limit {
                            self.expr(e)?;
                        }
                        if let Some(off) = offset {
                            self.expr(&mut off.value)?;
                        }
                        for e in limit_by.iter_mut() {
                            self.expr(e)?;
                        }
                    }
                    sast::LimitClause::OffsetCommaLimit { offset, limit } => {
                        self.expr(offset)?;
                        self.expr(limit)?;
                    }
                }
            }
            if let Some(fetch) = &mut q.fetch {
                if let Some(qty) = &mut fetch.quantity {
                    self.expr(qty)?;
                }
            }
            Ok(())
        }

        fn set_expr(&mut self, body: &mut sast::SetExpr) -> Result<()> {
            match body {
                sast::SetExpr::Select(sel) => self.select(sel),
                sast::SetExpr::Query(q) => self.query(q),
                sast::SetExpr::SetOperation { left, right, .. } => {
                    self.set_expr(left)?;
                    self.set_expr(right)
                }
                sast::SetExpr::Values(values) => {
                    for row in values.rows.iter_mut() {
                        for e in row.content.iter_mut() {
                            self.expr(e)?;
                        }
                    }
                    Ok(())
                }
                _ => Ok(()),
            }
        }

        fn select(&mut self, sel: &mut sast::Select) -> Result<()> {
            for item in sel.projection.iter_mut() {
                match item {
                    sast::SelectItem::UnnamedExpr(e)
                    | sast::SelectItem::ExprWithAlias { expr: e, .. } => self.expr(e)?,
                    _ => {}
                }
            }
            if let Some(e) = &mut sel.selection {
                self.expr(e)?;
            }
            for tfj in sel.from.iter_mut() {
                self.twj(tfj)?;
            }
            if let sast::GroupByExpr::Expressions(exprs, _) = &mut sel.group_by {
                for e in exprs.iter_mut() {
                    self.expr(e)?;
                }
            }
            if let Some(e) = &mut sel.having {
                self.expr(e)?;
            }
            if let Some(e) = &mut sel.qualify {
                self.expr(e)?;
            }
            Ok(())
        }

        fn twj(&mut self, tfj: &mut sast::TableWithJoins) -> Result<()> {
            self.factor(&mut tfj.relation)?;
            for j in tfj.joins.iter_mut() {
                self.factor(&mut j.relation)?;
                match &mut j.join_operator {
                    sast::JoinOperator::Inner(sast::JoinConstraint::On(e))
                    | sast::JoinOperator::Left(sast::JoinConstraint::On(e))
                    | sast::JoinOperator::LeftOuter(sast::JoinConstraint::On(e))
                    | sast::JoinOperator::RightOuter(sast::JoinConstraint::On(e))
                    | sast::JoinOperator::FullOuter(sast::JoinConstraint::On(e)) => self.expr(e)?,
                    sast::JoinOperator::AsOf {
                        match_condition, ..
                    } => self.expr(match_condition)?,
                    _ => {}
                }
            }
            Ok(())
        }

        fn factor(&mut self, tf: &mut sast::TableFactor) -> Result<()> {
            match tf {
                sast::TableFactor::NestedJoin {
                    table_with_joins, ..
                } => self.twj(table_with_joins),
                sast::TableFactor::Derived { subquery, .. } => self.query(subquery),
                sast::TableFactor::TableFunction { expr, .. } => self.expr(expr),
                sast::TableFactor::Function { args, .. } => {
                    for a in args.iter_mut() {
                        if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                            self.expr(e)?;
                        }
                    }
                    Ok(())
                }
                // `FROM unnest(...)`: the array expressions carry the
                // parameters (elements of ARRAY[...] included).
                sast::TableFactor::UNNEST { array_exprs, .. } => {
                    for e in array_exprs.iter_mut() {
                        self.expr(e)?;
                    }
                    Ok(())
                }
                sast::TableFactor::Table { args, .. } => {
                    if let Some(targs) = args.as_mut() {
                        for a in targs.args.iter_mut() {
                            if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = a {
                                self.expr(e)?;
                            }
                        }
                    }
                    Ok(())
                }
                _ => Ok(()),
            }
        }

        fn expr(&mut self, expr: &mut sast::Expr) -> Result<()> {
            match expr {
                sast::Expr::Subquery(q) => self.query(q),
                sast::Expr::Exists { subquery, .. } => self.query(subquery),
                sast::Expr::In {
                    expr: inner,
                    target: sast::InTarget::Subquery(q),
                    ..
                } => {
                    self.expr(inner)?;
                    self.query(q)
                }
                // Flat AND/OR chains: walk the left spine iteratively
                // (operands in textual order) so a long chain cannot
                // recurse once per link.
                sast::Expr::BinaryOp { op, .. }
                    if matches!(op, sast::BinaryOperator::And | sast::BinaryOperator::Or) =>
                {
                    let is_and = matches!(op, sast::BinaryOperator::And);
                    let mut rights: Vec<*mut sast::Expr> = Vec::new();
                    let mut cur_ptr: *mut sast::Expr = std::ptr::from_mut(expr);
                    loop {
                        // SAFETY: `cur_ptr` always points at a node on
                        // the original left spine; `rights` holds the
                        // disjoint right subtrees off that spine.
                        let cur: &mut sast::Expr = unsafe { &mut *cur_ptr };
                        match cur {
                            sast::Expr::BinaryOp {
                                op: cur_op,
                                left,
                                right,
                            } if matches!(cur_op, sast::BinaryOperator::And) == is_and
                                && matches!(
                                    cur_op,
                                    sast::BinaryOperator::And | sast::BinaryOperator::Or
                                ) =>
                            {
                                rights.push(std::ptr::from_mut(&mut **right));
                                cur_ptr = std::ptr::from_mut(&mut **left);
                            }
                            _ => break,
                        }
                    }
                    // SAFETY: see above; the spine leaf is disjoint
                    // from every pointer in `rights`.
                    self.expr(unsafe { &mut *cur_ptr })?;
                    for p in rights.into_iter().rev() {
                        // SAFETY: same disjoint-subtree argument as
                        // `walk_expr_mut`: each pointer is a distinct
                        // right operand subtree; processing one cannot
                        // move another (placeholder replacement drops
                        // only that leaf).
                        self.expr(unsafe { &mut *p })?;
                    }
                    Ok(())
                }
                _ => {
                    let children = expr_child_ptrs_mut(expr);
                    for ch in children {
                        // SAFETY: see `walk_expr_mut`.
                        self.expr(unsafe { &mut *ch })?;
                    }
                    self.replace_node(expr)
                }
            }
        }
    }
    let mut st = Subst {
        params,
        hints,
        seq: 0,
    };
    st.stmt(stmt)
}
