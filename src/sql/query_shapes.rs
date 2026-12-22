//! Qualitative plan descriptions for `EXPLAIN`.
//!
//! The lines produced here describe the planned shape of a query
//! (scans, joins, filters, grouping, ordering, limits) without
//! invented cost estimates: this engine keeps no per-node statistics
//! to cost with, and a refused or vague plan beats a fabricated one.
//! `EXPLAIN ANALYZE` appends measured rows/time lines in the
//! executor on top of these.

use super::expr::Expr;
use super::plan::{LogicalPlan, QueryPlan, SelectPlan, SourcePlan};

/// Short label for a planned expression (depth-capped; diagnostics
/// only).
fn expr_label(expr: &Expr, depth: usize) -> String {
    if depth == 0 {
        return match expr {
            Expr::Column { name, .. } => name.clone(),
            Expr::Literal(_) => "literal".to_string(),
            Expr::Aggregate { .. } => "aggregate".to_string(),
            Expr::Window { .. } => "window".to_string(),
            _ => "expr".to_string(),
        };
    }
    match expr {
        Expr::Literal(v) => format!("{v:?}"),
        Expr::Column { name, .. } => name.clone(),
        Expr::Unary { expr, .. } => format!("({})", expr_label(expr, depth - 1)),
        Expr::Binary { left, right, .. } => format!(
            "{} {} {}",
            expr_label(left, depth - 1),
            "op",
            expr_label(right, depth - 1)
        ),
        Expr::IsNull { expr, negated, .. } => {
            format!(
                "{} IS {}NULL",
                expr_label(expr, depth - 1),
                if *negated { "NOT " } else { "" }
            )
        }
        Expr::Function { name, args, .. } => {
            let inner: Vec<String> = args.iter().map(|a| expr_label(a, depth - 1)).collect();
            format!("{name}({})", inner.join(", "))
        }
        Expr::Cast { expr, target, .. } => {
            format!("CAST({} AS {target})", expr_label(expr, depth - 1))
        }
        Expr::Aggregate { .. } => "aggregate".to_string(),
        Expr::Window { .. } => "window".to_string(),
        Expr::Case { .. } => "CASE".to_string(),
        Expr::Extract { field, expr } => {
            format!("EXTRACT({field} FROM {})", expr_label(expr, depth - 1))
        }
        _ => "expr".to_string(),
    }
}

fn labels(exprs: &[Expr]) -> Vec<String> {
    exprs.iter().map(|e| expr_label(e, 3)).collect()
}

fn source_lines(source: &SourcePlan, out: &mut Vec<String>, indent: usize) {
    let pad = "  ".repeat(indent);
    match source {
        SourcePlan::Table { name, .. } => {
            out.push(format!("{pad}Scan on {name}"));
        }
        SourcePlan::Derived { query, .. } => {
            out.push(format!("{pad}Subquery Scan"));
            query_lines(query, out, indent + 1);
        }
        SourcePlan::CteRef { name, .. } => {
            out.push(format!("{pad}CTE Scan on {name}"));
        }
        SourcePlan::Join {
            left,
            right,
            join_type,
            on,
            using,
            ..
        } => {
            let kind = match join_type {
                super::plan::JoinType::Inner => "Inner Join",
                super::plan::JoinType::Left => "Left Join",
                super::plan::JoinType::Right => "Right Join",
                super::plan::JoinType::Full => "Full Join",
                super::plan::JoinType::Cross => "Cross Join",
                super::plan::JoinType::Asof => "Asof Join",
                super::plan::JoinType::Splice => "Splice Join",
                super::plan::JoinType::Window => "Window Join",
            };
            let mut line = format!("{pad}{kind}");
            if !using.is_empty() {
                line.push_str(&format!(" (using {})", using.join(", ")));
            } else if let Some(on) = on {
                line.push_str(&format!(" (on {})", expr_label(on, 3)));
            }
            out.push(line);
            source_lines(left, out, indent + 1);
            source_lines(right, out, indent + 1);
        }
    }
}

fn select_lines(sel: &SelectPlan, out: &mut Vec<String>, indent: usize) {
    let pad = "  ".repeat(indent);
    if sel.sample_by.is_some() {
        out.push(format!("{pad}SampleBy"));
    } else if sel.is_aggregate || !sel.group_by.is_empty() {
        if sel.group_by.is_empty() {
            out.push(format!("{pad}Aggregate"));
        } else {
            out.push(format!(
                "{pad}GroupAggregate (keys: {})",
                labels(&sel.group_by).join(", ")
            ));
        }
    }
    match &sel.source {
        Some(source) => source_lines(source, out, indent),
        None => {
            if let Some(table) = &sel.table {
                out.push(format!("{pad}Seq Scan on {table}"));
            } else {
                out.push(format!("{pad}Result (no FROM)"));
            }
        }
    }
    if let Some(w) = &sel.where_expr {
        out.push(format!("{pad}Filter: {}", expr_label(w, 3)));
    }
    if let Some(h) = &sel.having {
        out.push(format!("{pad}Having: {}", expr_label(h, 3)));
    }
    if sel.latest_on.is_some() {
        out.push(format!("{pad}LatestOn"));
    }
    if !sel.windows.is_empty() {
        out.push(format!(
            "{pad}WindowAgg ({} window functions)",
            sel.windows.len()
        ));
    }
    if sel.distinct {
        out.push(format!("{pad}Unique (distinct)"));
    }
    if !sel.distinct_on.is_empty() {
        out.push(format!(
            "{pad}DistinctOn (keys: {})",
            labels(&sel.distinct_on).join(", ")
        ));
    }
    if !sel.order_by.is_empty() {
        let keys: Vec<String> = sel
            .order_by
            .iter()
            .map(|o| expr_label(&o.expr, 3))
            .collect();
        out.push(format!("{pad}Sort (keys: {})", keys.join(", ")));
    }
    match (sel.limit, sel.offset) {
        (Some(l), 0) => out.push(format!("{pad}Limit: {l}")),
        (Some(l), off) => out.push(format!("{pad}Limit: {l} Offset: {off}")),
        (None, off) if off > 0 => out.push(format!("{pad}Offset: {off}")),
        _ => {}
    }
}

fn query_lines(qp: &QueryPlan, out: &mut Vec<String>, indent: usize) {
    let pad = "  ".repeat(indent);
    match qp {
        QueryPlan::Select(sel) => select_lines(sel, out, indent),
        QueryPlan::Union(u) => {
            out.push(format!(
                "{pad}Append (UNION{})",
                if u.all { " ALL" } else { "" }
            ));
            query_lines(&u.left, out, indent + 1);
            query_lines(&u.right, out, indent + 1);
            if !u.order_by.is_empty() {
                out.push(format!("{pad}Sort (union tail)"));
            }
            if let Some(l) = u.limit {
                out.push(format!("{pad}Limit: {l}"));
            }
        }
        QueryPlan::Values(v) => {
            out.push(format!("{pad}Values ({} rows)", v.row_count()));
            if !v.order_by.is_empty() {
                out.push(format!("{pad}Sort (values tail)"));
            }
            if let Some(l) = v.limit {
                out.push(format!("{pad}Limit: {l}"));
            }
        }
        QueryPlan::SetOp(s) => {
            out.push(format!(
                "{pad}{} (set operation{})",
                s.op.as_str(),
                if s.all { " ALL" } else { "" }
            ));
            query_lines(&s.left, out, indent + 1);
            query_lines(&s.right, out, indent + 1);
            if !s.order_by.is_empty() {
                out.push(format!("{pad}Sort (set-operation tail)"));
            }
            if let Some(l) = s.limit {
                out.push(format!("{pad}Limit: {l}"));
            }
        }
    }
}

/// Qualitative description lines for a planned statement.
pub fn explain_lines(plan: &LogicalPlan) -> Vec<String> {
    let mut out: Vec<String> = Vec::new();
    match plan {
        LogicalPlan::Select(qp) => query_lines(qp, &mut out, 0),
        LogicalPlan::Explain { inner, .. } => return explain_lines(inner),
        LogicalPlan::Insert(insert) => {
            out.push(format!("Insert on {}", insert.table));
            match &insert.source {
                super::plan::InsertSource::Query(qp) => query_lines(qp, &mut out, 1),
                super::plan::InsertSource::Values(rows) => {
                    out.push(format!("  Values ({} rows)", rows.len()));
                }
            }
        }
        LogicalPlan::Delete { table, .. } => out.push(format!("Delete on {table}")),
        LogicalPlan::Update { table, .. } => out.push(format!("Update on {table}")),
        LogicalPlan::Create { name, .. } => out.push(format!("Create table {name}")),
        LogicalPlan::Drop { names, .. } => {
            for n in names {
                out.push(format!("Drop table {n}"));
            }
        }
        LogicalPlan::CreateIndex { def, .. } => {
            out.push(format!("Create index {} on {}", def.name, def.table))
        }
        LogicalPlan::DropIndex { names, .. } => {
            for n in names {
                out.push(format!("Drop index {n}"));
            }
        }
        other => {
            // Honest fallback: name the plan kind without inventing
            // structure we did not describe above.
            let kind = match other {
                LogicalPlan::Seal { .. } => "Seal",
                LogicalPlan::Compress { .. } => "Compress",
                LogicalPlan::Vacuum { .. } => "Vacuum",
                LogicalPlan::Backup { .. } => "Backup",
                LogicalPlan::Alter(_) => "Alter",
                LogicalPlan::RenameTable { .. } => "RenameTable",
                _ => "Statement",
            };
            out.push(kind.to_string());
        }
    }
    if out.is_empty() {
        out.push("Plan (no detail available)".to_string());
    }
    out
}
