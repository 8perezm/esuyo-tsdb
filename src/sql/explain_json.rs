//! PostgreSQL-shaped JSON for `EXPLAIN (FORMAT JSON)`.
//!
//! pgAdmin/DBeaver/psycopg tools that request `FORMAT JSON` expect a
//! one-element array holding an object with a `Plan` node tree. This
//! module renders the *existing* qualitative plan description (see
//! `query_shapes.rs`) into that shape. It deliberately does not invent
//! costs the engine has no statistics for: `Plan Rows` is emitted only
//! where a real table row count is known, and the `Actual *` fields are
//! emitted only under `ANALYZE`, carrying whole-statement measurements
//! (this engine has no per-node instrumentation yet).
//!
//! JSON is written by hand rather than through `serde_json` so this
//! module works with `--no-default-features` too (no new dependency).

use super::expr::Expr;
use super::plan::{JoinType, LogicalPlan, QueryPlan, SelectPlan, SourcePlan};
use super::value::SqlType;

/// One PostgreSQL plan node.
#[derive(Debug, Clone, Default)]
struct Node {
    node_type: String,
    relation: Option<String>,
    index_name: Option<String>,
    alias: Option<String>,
    join_type: Option<String>,
    plan_rows: Option<usize>,
    actual_rows: Option<usize>,
    actual_time_ms: Option<f64>,
    filter: Option<String>,
    group_key: Option<String>,
    sort_key: Option<String>,
    children: Vec<Node>,
}

fn json_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

/// Depth-capped label for a planned expression (diagnostic text inside
/// `Filter` / `Sort Key` / `Group Key`).
fn expr_label(expr: &Expr, depth: usize) -> String {
    if depth == 0 {
        return "expr".to_string();
    }
    match expr {
        Expr::Column { name, .. } => name.clone(),
        Expr::Literal(v) => format!("{v:?}"),
        Expr::Aggregate { .. } => "aggregate".to_string(),
        Expr::Window { .. } => "window".to_string(),
        Expr::Binary { left, right, .. } => format!(
            "({} op {})",
            expr_label(left, depth - 1),
            expr_label(right, depth - 1)
        ),
        Expr::Unary { expr, .. } => format!("({})", expr_label(expr, depth - 1)),
        Expr::Function { name, args, .. } => {
            let args: Vec<String> = args.iter().map(|a| expr_label(a, depth - 1)).collect();
            format!("{name}({})", args.join(", "))
        }
        Expr::Cast { expr, target, .. } => {
            format!("CAST({} AS {target})", expr_label(expr, depth - 1))
        }
        Expr::Case { .. } => "CASE".to_string(),
        Expr::Like { .. } => "LIKE".to_string(),
        Expr::Between { .. } => "BETWEEN".to_string(),
        _ => "expr".to_string(),
    }
}

fn labels(exprs: &[Expr]) -> String {
    exprs
        .iter()
        .map(|e| expr_label(e, 3))
        .collect::<Vec<_>>()
        .join(", ")
}

fn plan_rows_for(engine: &crate::Engine, table: &str) -> Option<usize> {
    engine.lookup_table(table).ok().map(|h| h.row_count_total())
}

fn source_node(engine: &crate::Engine, source: &SourcePlan) -> Node {
    match source {
        SourcePlan::Table { name, alias, .. } => Node {
            node_type: "Seq Scan".to_string(),
            relation: Some(name.clone()),
            alias: Some(alias.clone().unwrap_or_else(|| name.clone())),
            plan_rows: plan_rows_for(engine, name),
            ..Node::default()
        },
        SourcePlan::Derived {
            query, qualifier, ..
        } => {
            let mut n = Node {
                node_type: "Subquery Scan".to_string(),
                alias: if qualifier.is_empty() {
                    None
                } else {
                    Some(qualifier.clone())
                },
                ..Node::default()
            };
            n.children.push(query_node(engine, query));
            n
        }
        SourcePlan::CteRef { query, name, .. } => {
            let mut n = Node {
                node_type: "CTE Scan".to_string(),
                relation: Some(name.clone()),
                alias: Some(name.clone()),
                ..Node::default()
            };
            n.children.push(query_node(engine, query));
            n
        }
        SourcePlan::Join {
            left,
            right,
            join_type,
            on,
            using,
            ..
        } => {
            let (node_type, join_label) = match join_type {
                JoinType::Inner | JoinType::Cross => ("Nested Loop", None),
                JoinType::Left => ("Hash Join", Some("Left".to_string())),
                JoinType::Right => ("Hash Join", Some("Right".to_string())),
                JoinType::Full => ("Hash Join", Some("Full".to_string())),
                JoinType::Asof => ("Nested Loop", Some("Asof".to_string())),
                JoinType::Window => ("Aggregate", Some("Window".to_string())),
            };
            let mut n = Node {
                node_type: node_type.to_string(),
                join_type: join_label,
                filter: on.as_ref().map(|e| expr_label(e, 3)),
                ..Node::default()
            };
            if !using.is_empty() {
                n.filter = Some(format!("USING ({})", using.join(", ")));
            }
            n.children.push(source_node(engine, left));
            n.children.push(source_node(engine, right));
            n
        }
    }
}

fn select_node(engine: &crate::Engine, sel: &SelectPlan) -> Node {
    // PG puts the access node lowest in the tree and decorators above it.
    let mut root = if sel.sample_by.is_some() {
        Node {
            node_type: "SampleBy".to_string(),
            ..Node::default()
        }
    } else if sel.is_aggregate || !sel.group_by.is_empty() {
        if sel.group_by.is_empty() {
            Node {
                node_type: "Aggregate".to_string(),
                ..Node::default()
            }
        } else {
            Node {
                node_type: "GroupAggregate".to_string(),
                group_key: Some(labels(&sel.group_by)),
                ..Node::default()
            }
        }
    } else {
        Node {
            node_type: "Result".to_string(),
            ..Node::default()
        }
    };

    let mut child = match &sel.source {
        Some(source) => source_node(engine, source),
        None => match &sel.table {
            Some(table) => Node {
                node_type: "Seq Scan".to_string(),
                relation: Some(table.clone()),
                alias: Some(table.clone()),
                plan_rows: plan_rows_for(engine, table),
                ..Node::default()
            },
            None => Node {
                node_type: "Result".to_string(),
                ..Node::default()
            },
        },
    };
    if let Some(w) = &sel.where_expr {
        child.filter = Some(expr_label(w, 3));
    }
    // Index node (legacy single-table plans): the first usable
    // registered index names the access path. Ready indexes flip
    // the node to "Index Scan"; still-building indexes keep the
    // honest "Seq Scan" node type but carry the Index Name, mirroring
    // the text plan's "(index … building)" line.
    if sel.source.is_none() {
        if let Some(table) = &sel.table {
            fn conjuncts_of(e: &Expr, out: &mut Vec<Expr>) {
                match e {
                    Expr::Binary {
                        op: super::expr::BinaryOp::And,
                        left,
                        right,
                        ..
                    } => {
                        conjuncts_of(left, out);
                        conjuncts_of(right, out);
                    }
                    other => out.push(other.clone()),
                }
            }
            let mut conjuncts: Vec<Expr> = Vec::new();
            if let Some(w) = &sel.where_expr {
                conjuncts_of(w, &mut conjuncts);
            }
            if !conjuncts.is_empty() {
                let dict = engine.symbol_snapshot();
                let now_ns = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_nanos() as i64);
                for index in engine.indexes_for_table(table) {
                    if super::indexes::def_usable_for_explain(
                        &index.def,
                        &sel.schema,
                        &conjuncts,
                        &dict,
                        now_ns,
                    ) {
                        child.index_name = Some(index.def.name.clone());
                        if engine.lookup_table(table).is_ok_and(|h| index.is_ready(&h)) {
                            child.node_type = "Index Scan".to_string();
                        }
                        break;
                    }
                }
            }
        }
    }
    root.children.push(child);

    // Decorators wrap the node built so far, mirroring the textual plan.
    let wrap = |node_type: &str, inner: Node| -> Node {
        let mut outer = Node {
            node_type: node_type.to_string(),
            ..Node::default()
        };
        outer.children.push(inner);
        outer
    };
    if let Some(h) = &sel.having {
        root.filter = Some(expr_label(h, 3));
    }
    if sel.latest_on.is_some() {
        root = wrap("LatestOn", root);
    }
    if !sel.windows.is_empty() {
        root = wrap("WindowAgg", root);
    }
    if sel.distinct {
        root = wrap("Unique", root);
    }
    if !sel.distinct_on.is_empty() {
        root = wrap("Unique", root);
    }
    if !sel.order_by.is_empty() {
        let mut sort = Node {
            node_type: "Sort".to_string(),
            sort_key: Some(
                sel.order_by
                    .iter()
                    .map(|o| expr_label(&o.expr, 3))
                    .collect::<Vec<_>>()
                    .join(", "),
            ),
            ..Node::default()
        };
        sort.children.push(root);
        root = sort;
    }
    if let Some(l) = sel.limit {
        let mut limit = Node {
            node_type: "Limit".to_string(),
            plan_rows: Some(l),
            ..Node::default()
        };
        if sel.offset > 0 {
            limit.filter = Some(format!("OFFSET {}", sel.offset));
        }
        limit.children.push(root);
        root = limit;
    } else if sel.offset > 0 {
        let mut off = Node {
            node_type: "Limit".to_string(),
            filter: Some(format!("OFFSET {}", sel.offset)),
            ..Node::default()
        };
        off.children.push(root);
        root = off;
    }
    root
}

fn query_node(engine: &crate::Engine, qp: &QueryPlan) -> Node {
    match qp {
        QueryPlan::Select(sel) => select_node(engine, sel),
        QueryPlan::Union(u) => {
            let mut n = Node {
                node_type: "Append".to_string(),
                ..Node::default()
            };
            n.children.push(query_node(engine, &u.left));
            n.children.push(query_node(engine, &u.right));
            n
        }
        QueryPlan::SetOp(s) => {
            let mut n = Node {
                node_type: format!("{} (set op)", s.op.as_str()),
                ..Node::default()
            };
            n.children.push(query_node(engine, &s.left));
            n.children.push(query_node(engine, &s.right));
            n
        }
    }
}

fn top_node(engine: &crate::Engine, plan: &LogicalPlan) -> Node {
    match plan {
        LogicalPlan::Select(qp) => query_node(engine, qp),
        LogicalPlan::Explain { inner, .. } => top_node(engine, inner),
        LogicalPlan::Insert(insert) => Node {
            node_type: "Insert".to_string(),
            relation: Some(insert.table.clone()),
            alias: Some(insert.table.clone()),
            ..Node::default()
        },
        LogicalPlan::Delete { table, .. } => Node {
            node_type: "Delete".to_string(),
            relation: Some(table.clone()),
            alias: Some(table.clone()),
            ..Node::default()
        },
        LogicalPlan::Update { table, .. } => Node {
            node_type: "Update".to_string(),
            relation: Some(table.clone()),
            alias: Some(table.clone()),
            ..Node::default()
        },
        LogicalPlan::Create { name, .. } => Node {
            node_type: "Create Table".to_string(),
            relation: Some(name.clone()),
            ..Node::default()
        },
        LogicalPlan::Drop { .. } => Node {
            node_type: "Drop Table".to_string(),
            ..Node::default()
        },
        LogicalPlan::CreateIndex { def, .. } => Node {
            node_type: "Create Index".to_string(),
            relation: Some(def.table.clone()),
            ..Node::default()
        },
        LogicalPlan::DropIndex { .. } => Node {
            node_type: "Drop Index".to_string(),
            ..Node::default()
        },
        _ => Node {
            node_type: "Result".to_string(),
            ..Node::default()
        },
    }
}

fn option_num(prefix: &str, name: &str, value: Option<f64>) -> String {
    match value {
        Some(v) if v.is_finite() => format!("{}{}: {}, ", prefix, json_str(name), v),
        _ => String::new(),
    }
}

fn option_usize(prefix: &str, name: &str, value: Option<usize>) -> String {
    match value {
        Some(v) => format!("{}{}: {}, ", prefix, json_str(name), v),
        None => String::new(),
    }
}

fn option_str(prefix: &str, name: &str, value: Option<&str>) -> String {
    match value {
        Some(v) => format!("{}{}: {}, ", prefix, json_str(name), json_str(v)),
        None => String::new(),
    }
}

fn node_json(node: &Node, indent: usize) -> String {
    let pad = "  ".repeat(indent);
    let child_pad = "  ".repeat(indent + 1);
    let mut fields = String::new();
    fields.push_str(&format!(
        "{child_pad}{}: {}, ",
        json_str("Node Type"),
        json_str(&node.node_type)
    ));
    fields.push_str(&option_str(
        &child_pad,
        "Relation Name",
        node.relation.as_deref(),
    ));
    fields.push_str(&option_str(
        &child_pad,
        "Index Name",
        node.index_name.as_deref(),
    ));
    fields.push_str(&option_str(&child_pad, "Alias", node.alias.as_deref()));
    fields.push_str(&option_str(
        &child_pad,
        "Join Type",
        node.join_type.as_deref(),
    ));
    fields.push_str(&option_str(&child_pad, "Filter", node.filter.as_deref()));
    fields.push_str(&option_str(
        &child_pad,
        "Group Key",
        node.group_key.as_deref(),
    ));
    fields.push_str(&option_str(
        &child_pad,
        "Sort Key",
        node.sort_key.as_deref(),
    ));
    fields.push_str(&option_usize(&child_pad, "Plan Rows", node.plan_rows));
    if node.actual_rows.is_some() || node.actual_time_ms.is_some() {
        fields.push_str(&option_usize(&child_pad, "Actual Rows", node.actual_rows));
        fields.push_str(&option_num(
            &child_pad,
            "Actual Startup Time",
            node.actual_time_ms.map(|t| t / 1000.0),
        ));
        fields.push_str(&option_num(
            &child_pad,
            "Actual Total Time",
            node.actual_time_ms,
        ));
        fields.push_str(&format!("{child_pad}{}: 1, ", json_str("Actual Loops")));
    }
    if !node.children.is_empty() {
        let kids: Vec<String> = node
            .children
            .iter()
            .map(|c| node_json(c, indent + 2))
            .collect();
        fields.push_str(&format!(
            "{child_pad}{}: [\n{}\n{child_pad}], ",
            json_str("Plans"),
            kids.join(",\n")
        ));
    }
    // Drop the trailing ", ".
    let fields = fields.trim_end_matches(", ").to_string();
    format!("{pad}{{\n{fields}\n{pad}}}")
}

/// Render a PostgreSQL-shaped `EXPLAIN (FORMAT JSON)` result.
///
/// `analyze` controls the `Actual *`/`Execution Time` fields;
/// `rows`/`elapsed_ms` are whole-statement measurements from ANALYZE.
pub fn build(
    engine: &crate::Engine,
    plan: &LogicalPlan,
    analyze: bool,
    rows: usize,
    elapsed_ms: f64,
) -> String {
    let mut root = top_node(engine, plan);
    if analyze {
        // The engine measures statements, not nodes: attach the measured
        // totals to the root and to base-table scan nodes (where the work
        // happens) rather than fabricate per-node numbers.
        fn stamp(node: &mut Node, rows: usize, elapsed_ms: f64, is_root: bool) {
            if node.node_type == "Seq Scan" || node.node_type == "Index Scan" || is_root {
                node.actual_rows = Some(rows);
                node.actual_time_ms = Some(elapsed_ms);
            }
            for c in &mut node.children {
                stamp(c, rows, elapsed_ms, false);
            }
        }
        stamp(&mut root, rows, elapsed_ms, true);
    }
    let plan_json = node_json(&root, 2);
    let mut out = String::new();
    out.push_str("[\n  {\n    \"Plan\": ");
    out.push_str(plan_json.trim_start());
    out.push_str(",\n    \"Planning Time\": 0.000,\n    \"Triggers\": []");
    if analyze {
        out.push_str(&format!(
            ",\n    \"Execution Time\": {:.3}",
            if elapsed_ms.is_finite() {
                elapsed_ms
            } else {
                0.0
            }
        ));
    }
    out.push_str("\n  }\n]");
    out
}

/// The result column reported for `EXPLAIN ... FORMAT JSON`.
pub fn result_column_name() -> String {
    "QUERY PLAN".to_string()
}

/// Keep the compiler honest about the type used for JSON output: it is
/// carried as text (VARCHAR) on the wire, see `docs/USER-GUIDE.md`.
pub fn result_type() -> SqlType {
    SqlType::Text
}
