use super::*;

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

/// If `query`'s body (through any parenthesized layers) is `VALUES`,
/// return its rows; otherwise `None`.
pub(super) fn extract_values(query: &sast::Query) -> Option<Vec<Vec<AstExpr>>> {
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

/// Flatten a left-deep `UNION` chain into its terms (left to right)
/// and the `ALL` flag of every union node. Non-`UNION` set operations
/// in the chain are refused.
pub(super) fn flatten_union_terms<'a>(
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
pub(super) fn plan_union_terms(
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
pub(super) fn plan_values_query(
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
        .saturating_mul(super::super::pg_compat::VALUES_AST_BYTES_PER_ATOM)
        .saturating_add(
            (values.rows.len() as u64)
                .saturating_mul(super::super::pg_compat::VALUES_AST_BYTES_PER_ROW),
        );
    super::super::mem_budget::charge(
        ast_charge.saturating_add(cell_count.saturating_mul(flat_per_cell)),
    )?;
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
                        super::super::mem_budget::charge(s.len() as u64)?;
                    }
                    flat_values.push(v);
                    flat_exprs.push(None);
                }
                other => {
                    super::super::mem_budget::charge(128)?;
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

pub(super) fn plan_set_operand(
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
pub(super) fn unify_union_types(a: SqlType, b: SqlType) -> Result<SqlType> {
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
