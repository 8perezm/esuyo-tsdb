//! PIVOT / UNPIVOT report-style SQL.
//!
//! `sqlparser` 0.64 parses the SQL-standard table-factor forms
//! `FROM t PIVOT (sum(qty) FOR sym IN ('AAPL','MSFT'))` and
//! `FROM t UNPIVOT (qty FOR sym IN (aapl, msft))` directly, so these are
//! planned as ordinary derived tables over a set of conditional
//! aggregates — no new executor node is needed. The statement form
//! `PIVOT t ON sym IN (...) USING sum(qty) GROUP BY d` is not
//! understood by `sqlparser`; [`rewrite_pivot_statement`] rewrites it to the
//! equivalent standard form before parsing (the same pre-parse approach
//! `ts_syntax.rs` uses for other custom syntax).
//!
//! Column values must be an explicit `IN` list: dynamic columns
//! (`PIVOT ... IN (ANY)` / `IN (SELECT ...)`) are refused clearly. The
//! number of generated columns is bounded (see [`MAX_PIVOT_VALUES`]) so
//! a single query cannot create an unbounded result schema.

use sqlparser::ast as sast;
use sqlparser::ast::Expr as AstExpr;

use crate::error::{Error, Result};

/// Hard bound on generated columns (values x aggregates). Beyond this
/// the report would be unreviewable and the result schema unbounded.
pub const MAX_PIVOT_VALUES: usize = 256;

/// Quote an identifier for re-parsing.
fn qi(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Quote a text literal for re-parsing.
fn qs(text: &str) -> String {
    format!("'{}'", text.replace('\'', "''"))
}

/// Normalize an identifier the same way the planner does (quoted
/// identifiers keep spelling, unquoted fold to lowercase).
fn norm_ident(ident: &sast::Ident) -> String {
    if ident.quote_style.is_some() {
        ident.value.clone()
    } else {
        ident.value.to_ascii_lowercase()
    }
}

/// Make a value expression's text into a usable output column name.
fn label_of(expr: &AstExpr, alias: Option<&sast::Ident>) -> Result<String> {
    if let Some(a) = alias {
        return Ok(norm_ident(a));
    }
    match expr {
        AstExpr::Value(v) => {
            if let Some(s) = v.value.clone().into_string() {
                Ok(s)
            } else {
                Ok(v.to_string())
            }
        }
        AstExpr::Identifier(i) => Ok(norm_ident(i)),
        other => {
            let raw = other.to_string();
            let cleaned: String = raw
                .chars()
                .map(|c| if c.is_alphanumeric() { c } else { '_' })
                .collect();
            let cleaned = cleaned.trim_matches('_').to_string();
            if cleaned.is_empty() {
                Err(Error::Unsupported(format!(
                    "PIVOT value {raw} cannot be named; add an alias (IN ('x' AS name))"
                )))
            } else {
                Ok(cleaned)
            }
        }
    }
}

/// Render a pivot value as a SQL literal/expression for `= <value>`.
fn value_sql(expr: &AstExpr) -> String {
    match expr {
        AstExpr::Value(v) => match &v.value {
            sast::Value::SingleQuotedString(s) | sast::Value::DoubleQuotedString(s) => qs(s),
            sast::Value::Number(n, _) => n.clone(),
            sast::Value::Boolean(b) => b.to_string(),
            sast::Value::Null => "NULL".to_string(),
            other => other.to_string(),
        },
        AstExpr::Identifier(i) => qi(&norm_ident(i)),
        other => other.to_string(),
    }
}

/// Collect bare column names referenced by an expression (for
/// determining the implicit GROUP BY columns of a PIVOT). Function
/// names and literals are ignored; qualified `t.c` uses the last part.
fn collect_columns(expr: &AstExpr, out: &mut Vec<String>) {
    match expr {
        AstExpr::Identifier(i) => out.push(norm_ident(i)),
        AstExpr::CompoundIdentifier(parts) => {
            if let Some(last) = parts.last() {
                out.push(norm_ident(last));
            }
        }
        AstExpr::Nested(e) => collect_columns(e, out),
        AstExpr::BinaryOp { left, right, .. } => {
            collect_columns(left, out);
            collect_columns(right, out);
        }
        AstExpr::UnaryOp { expr, .. } => collect_columns(expr, out),
        AstExpr::Function(f) => {
            if let sast::FunctionArguments::List(list) = &f.args {
                for arg in &list.args {
                    if let sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) = arg {
                        collect_columns(e, out);
                    }
                }
            }
        }
        AstExpr::Cast { expr, .. } => collect_columns(expr, out),
        AstExpr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            if let Some(e) = operand {
                collect_columns(e, out);
            }
            for c in conditions {
                collect_columns(&c.condition, out);
                collect_columns(&c.result, out);
            }
            if let Some(e) = else_result {
                collect_columns(e, out);
            }
        }
        AstExpr::IsNull(e) | AstExpr::IsNotNull(e) => collect_columns(e, out),
        _ => {}
    }
}

/// Extract the pivot column name (a simple identifier) from the
/// `FOR <column>` part of a PIVOT table factor.
fn pivot_column(value_column: &[AstExpr]) -> Result<String> {
    match value_column {
        [AstExpr::Identifier(i)] => Ok(norm_ident(i)),
        [AstExpr::CompoundIdentifier(parts)] => parts
            .last()
            .map(norm_ident)
            .ok_or_else(|| Error::Unsupported("empty PIVOT value column".into())),
        other => Err(Error::Unsupported(format!(
            "PIVOT FOR clause must name a single column, got {other:?}"
        ))),
    }
}

/// Whether an aggregate keeps genuine NULL inputs as competing
/// rows, so folding the pivot condition into its argument with
/// `CASE WHEN ... THEN arg END` would be wrong: a filtered-out row
/// would arrive as a NULL value and could win (issues #293/#598).
/// These aggregates must instead take the pivot condition as a
/// `FILTER (WHERE ...)` clause, which the planner carries as a
/// row-rejecting flag operand exactly for them.
fn filter_sensitive(fname: &str) -> bool {
    let base = fname.rsplit('.').next().unwrap_or(fname);
    matches!(
        base,
        "first" | "last" | "array_agg" | "json_agg" | "jsonb_agg"
    )
}

/// One aggregate's rendered SQL template and output-name suffix.
struct AggTemplate {
    sql: String,
    /// The aggregate's single argument expression, rendered as SQL.
    arg_sql: String,
    suffix: String,
    /// Function name as written (lowercased), for FILTER rendering.
    fname: String,
    /// `DISTINCT ` or empty, for FILTER rendering.
    distinct: String,
    /// True when the pivot condition must use FILTER, not CASE.
    sensitive: bool,
}

fn aggregate_template(agg: &sast::ExprWithAlias) -> Result<AggTemplate> {
    let AstExpr::Function(f) = &agg.expr else {
        return Err(Error::Unsupported(format!(
            "PIVOT aggregate must be a function call, got {}",
            agg.expr
        )));
    };
    let fname = f.name.to_string().to_ascii_lowercase();
    let sast::FunctionArguments::List(list) = &f.args else {
        return Err(Error::Unsupported(
            "PIVOT aggregate needs an argument list (e.g. sum(qty))".into(),
        ));
    };
    let mut expr_args = list.args.iter().filter_map(|a| match a {
        sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)) => Some(e),
        _ => None,
    });
    let first = expr_args.next().ok_or_else(|| {
        Error::Unsupported(
            "PIVOT aggregate needs a column argument (count(*) is not supported; use count(col))"
                .into(),
        )
    })?;
    if expr_args.next().is_some() {
        return Err(Error::Unsupported(
            "PIVOT aggregates with more than one argument are not supported".into(),
        ));
    }
    let mut cols = Vec::new();
    collect_columns(first, &mut cols);
    let suffix = agg.alias.as_ref().map(norm_ident).unwrap_or_else(|| {
        let arg = cols.first().cloned().unwrap_or_else(|| "value".to_string());
        format!("{fname}_{arg}")
    });
    let distinct = if matches!(
        list.duplicate_treatment,
        Some(sast::DuplicateTreatment::Distinct)
    ) {
        "DISTINCT "
    } else {
        ""
    };
    // The argument is wrapped in CASE per pivot value below (or the
    // condition becomes a FILTER clause for filter-sensitive
    // aggregates; see `filter_sensitive`).
    if f.over.is_some() {
        return Err(Error::Unsupported(
            "PIVOT aggregate OVER (window function) is not supported".into(),
        ));
    }
    let order = if !list.clauses.is_empty() || !f.within_group.is_empty() {
        return Err(Error::Unsupported(
            "PIVOT aggregate ORDER BY / WITHIN GROUP is not supported".into(),
        ));
    } else {
        String::new()
    };
    let sensitive = filter_sensitive(&fname);
    Ok(AggTemplate {
        sql: format!("{fname}({distinct}{{}}{order})"),
        arg_sql: first.to_string(),
        suffix,
        fname,
        distinct: distinct.to_string(),
        sensitive,
    })
}

/// Build the SQL for a standard-form PIVOT table factor. `inner_sql` is
/// the Display form of the input table factor; `inner_cols` are its
/// output column names in order.
pub fn pivot_sql(
    inner_sql: &str,
    aggregate_functions: &[sast::ExprWithAlias],
    value_column: &[AstExpr],
    value_source: &sast::PivotValueSource,
    default_on_null: Option<&AstExpr>,
    inner_cols: &[String],
) -> Result<String> {
    let pcol = pivot_column(value_column)?;
    let values: Vec<(String, String, Option<sast::Ident>)> =
        match value_source {
            sast::PivotValueSource::List(list) => list
                .iter()
                .map(|v| {
                    let label = label_of(&v.expr, v.alias.as_ref())?;
                    Ok((label, value_sql(&v.expr), v.alias.clone()))
                })
                .collect::<Result<Vec<_>>>()?,
            sast::PivotValueSource::Any(_) => return Err(Error::Unsupported(
                "dynamic PIVOT (IN (ANY)) is not supported; list the values explicitly in IN (...)"
                    .into(),
            )),
            sast::PivotValueSource::Subquery(_) => return Err(Error::Unsupported(
                "PIVOT IN (SELECT ...) is not supported; list the values explicitly in IN (...)"
                    .into(),
            )),
        };
    if values.len() > MAX_PIVOT_VALUES {
        return Err(Error::Unsupported(format!(
            "PIVOT list has {} values, above the maximum of {MAX_PIVOT_VALUES}",
            values.len()
        )));
    }
    if aggregate_functions.is_empty() {
        return Err(Error::Unsupported(
            "PIVOT needs at least one aggregate".into(),
        ));
    }
    let templates = aggregate_functions
        .iter()
        .map(aggregate_template)
        .collect::<Result<Vec<_>>>()?;
    let ncols = values
        .len()
        .checked_mul(templates.len())
        .ok_or_else(|| Error::Overflow("PIVOT column count overflow".into()))?;
    if ncols > MAX_PIVOT_VALUES {
        return Err(Error::Unsupported(format!(
            "PIVOT would generate {ncols} columns, above the maximum of {MAX_PIVOT_VALUES}"
        )));
    }

    // Implicit GROUP BY: every input column except the pivot column and
    // the columns consumed by the aggregates (SQL PIVOT semantics).
    let mut excluded: Vec<String> = vec![pcol.clone()];
    for agg in aggregate_functions {
        let mut cols = Vec::new();
        collect_columns(&agg.expr, &mut cols);
        excluded.extend(cols);
    }
    let group_cols: Vec<&String> = inner_cols
        .iter()
        .filter(|c| !excluded.iter().any(|e| e == *c))
        .collect();

    let mut used: std::collections::HashSet<String> =
        group_cols.iter().map(|c| (*c).clone()).collect();
    let mut projection: Vec<String> = group_cols.iter().map(|c| qi(c)).collect();
    let one_agg = templates.len() == 1;
    for (label, value_literal, _alias) in &values {
        for tpl in &templates {
            // `= NULL` is never true, so a NULL in the pivot IN list
            // would generate a column that can never be populated.
            // Grouping semantics require IS NULL for that value.
            let cond = if value_literal == "NULL" {
                format!("{} IS NULL", qi(&pcol))
            } else {
                format!("{} = {}", qi(&pcol), value_literal)
            };
            let case = format!("CASE WHEN {cond} THEN {} END", tpl.arg_sql);
            // Filter-sensitive aggregates (first/last/array_agg/
            // json_agg/jsonb_agg) keep genuine NULLs, so a CASE
            // argument would let other pivot values' rows compete
            // as NULLs and win the edge (issue #598). FILTER rejects
            // those rows outright, exactly like the equivalent
            // hand-written FILTER query.
            let mut expr = if tpl.sensitive {
                format!(
                    "{}({}{}) FILTER (WHERE {cond})",
                    tpl.fname, tpl.distinct, tpl.arg_sql
                )
            } else {
                tpl.sql.replacen("{}", &case, 1)
            };
            if let Some(default) = default_on_null {
                expr = format!("COALESCE({expr}, {})", default);
            }
            let mut name = if one_agg {
                label.clone()
            } else {
                format!("{label}_{}", tpl.suffix)
            };
            if !used.insert(name.clone()) {
                name = format!("{name}_pivot");
                used.insert(name.clone());
            }
            projection.push(format!("{expr} AS {}", qi(&name)));
        }
    }
    let mut sql = format!("SELECT {} FROM {}", projection.join(", "), inner_sql);
    if !group_cols.is_empty() {
        sql.push_str(&format!(
            " GROUP BY {}",
            group_cols
                .iter()
                .map(|c| qi(c))
                .collect::<Vec<_>>()
                .join(", ")
        ));
    }
    Ok(sql)
}

/// Build the SQL for a standard-form UNPIVOT table factor: one branch
/// per listed column combined with `UNION ALL`.
pub fn unpivot_sql(
    inner_sql: &str,
    value_expr: &AstExpr,
    name_column: &sast::Ident,
    columns: &[sast::ExprWithAlias],
    null_inclusion: Option<&sast::NullInclusion>,
    inner_cols: &[String],
) -> Result<String> {
    if columns.is_empty() {
        return Err(Error::Unsupported(
            "UNPIVOT needs at least one column".into(),
        ));
    }
    if columns.len() > MAX_PIVOT_VALUES {
        return Err(Error::Unsupported(format!(
            "UNPIVOT list has {} columns, above the maximum of {MAX_PIVOT_VALUES}",
            columns.len()
        )));
    }
    let include_nulls = matches!(null_inclusion, Some(sast::NullInclusion::IncludeNulls));
    let vname = label_of(value_expr, None)?;
    let nname = norm_ident(name_column);
    // Each listed item is (source column, emitted name value): an
    // explicit `col AS alias` alias renames the value written to the
    // name column (issue #302), spelled as written (`aapl AS A`
    // emits `A`); without an alias the source column name is emitted.
    let unpivoted: Vec<(String, String)> = columns
        .iter()
        .map(|c| {
            let src = match &c.expr {
                AstExpr::Identifier(i) => norm_ident(i),
                other => other.to_string().to_ascii_lowercase(),
            };
            let label = match &c.alias {
                Some(a) => a.value.clone(),
                None => src.clone(),
            };
            (src, label)
        })
        .collect();
    for (c, _) in &unpivoted {
        if !inner_cols.iter().any(|x| x == c) {
            return Err(Error::Unsupported(format!(
                "UNPIVOT column {c:?} is not in the input (available: {})",
                inner_cols.join(", ")
            )));
        }
    }
    let keep: Vec<&String> = inner_cols
        .iter()
        .filter(|c| !unpivoted.iter().any(|(u, _)| u == *c))
        .collect();
    let mut branches = Vec::new();
    for (c, label) in &unpivoted {
        let mut projection: Vec<String> = keep.iter().map(|k| qi(k)).collect();
        projection.push(format!("{} AS {}", qi(c), qi(&vname)));
        projection.push(format!("{} AS {}", qs(label), qi(&nname)));
        let mut branch = format!("SELECT {} FROM {}", projection.join(", "), inner_sql);
        if !include_nulls {
            branch.push_str(&format!(" WHERE {} IS NOT NULL", qi(c)));
        }
        branches.push(branch);
    }
    Ok(branches.join(" UNION ALL "))
}

/// Rewrite the statement form
/// `PIVOT t ON col IN (v, ...) USING agg(col) GROUP BY g, ...` into the
/// standard `SELECT ...` form. Returns `Ok(None)` when the statement
/// does not start with `PIVOT`; a malformed PIVOT statement yields a
/// clear error rather than being passed to sqlparser as a parse error.
pub fn rewrite_pivot_statement(sql: &str) -> Result<Option<String>> {
    let s = sql.trim().trim_end_matches(';').trim();
    if !s
        .split_whitespace()
        .next()
        .is_some_and(|w| w.eq_ignore_ascii_case("PIVOT"))
    {
        return Ok(None);
    }
    // Scan top-level keywords outside quotes/parentheses.
    fn find_kw(s: &str, kw: &str, from: usize) -> Option<usize> {
        let bytes = s.as_bytes();
        let mut depth = 0i32;
        let mut quote: Option<u8> = None;
        let mut i = from;
        while i < bytes.len() {
            let c = bytes[i];
            if let Some(q) = quote {
                if c == q {
                    if i + 1 < bytes.len() && bytes[i + 1] == q {
                        i += 2;
                        continue;
                    }
                    quote = None;
                }
                i += 1;
                continue;
            }
            match c {
                b'\'' | b'"' => quote = Some(c),
                b'(' => depth += 1,
                b')' => depth -= 1,
                _ => {}
            }
            // `i` walks bytes, so it can land inside a multibyte UTF-8
            // character. Never slice a `&str` at a non-char boundary: the
            // keyword scan is ASCII-only, so those positions cannot match.
            if depth == 0
                && i + kw.len() <= bytes.len()
                && s.is_char_boundary(i)
                && s.is_char_boundary(i + kw.len())
            {
                let seg = &s[i..i + kw.len()];
                if seg.eq_ignore_ascii_case(kw) {
                    let before_ok =
                        i == 0 || !bytes[i - 1].is_ascii_alphanumeric() && bytes[i - 1] != b'_';
                    let after = i + kw.len();
                    let after_ok = after == bytes.len()
                        || !bytes[after].is_ascii_alphanumeric() && bytes[after] != b'_';
                    if before_ok && after_ok {
                        return Some(i);
                    }
                }
            }
            i += 1;
        }
        None
    }
    let on = find_kw(s, "ON", 5).ok_or_else(|| {
        Error::Unsupported(
            "PIVOT requires ON <column> ... USING <aggregate> GROUP BY <cols>".into(),
        )
    })?;
    let table = s[5..on].trim();
    if table.is_empty() {
        return Err(Error::Unsupported(
            "PIVOT requires a table name before ON".into(),
        ));
    }
    let using = find_kw(s, "USING", on + 2)
        .ok_or_else(|| Error::Unsupported("PIVOT requires a USING <aggregate> clause".into()))?;
    let on_part = s[on + 2..using].trim();
    let (pivot_col, in_list) = match find_kw(on_part, "IN", 0) {
        Some(in_pos) => {
            let col = on_part[..in_pos].trim();
            let list = on_part[in_pos + 2..].trim();
            if !list.starts_with('(') || !list.ends_with(')') {
                return Err(Error::Unsupported(
                    "PIVOT ON col IN (...) expects a parenthesised value list".into(),
                ));
            }
            (col, Some(list[1..list.len() - 1].trim().to_string()))
        }
        None => (on_part, None),
    };
    let Some(in_list) = in_list else {
        return Err(Error::Unsupported(
            "PIVOT needs an explicit IN (...) list; dynamic column lists are not supported".into(),
        ));
    };
    let group = find_kw(s, "GROUP", using + 5)
        .ok_or_else(|| Error::Unsupported("PIVOT requires GROUP BY <columns>".into()))?;
    let by = find_kw(s, "BY", group + 5)
        .ok_or_else(|| Error::Unsupported("PIVOT requires GROUP BY <columns>".into()))?;
    let agg = s[using + 5..group].trim();
    let group_cols = s[by + 2..].trim();
    if agg.is_empty() || group_cols.is_empty() {
        return Err(Error::Unsupported(
            "PIVOT requires USING <aggregate> and GROUP BY <columns>".into(),
        ));
    }
    // Reuse the standard planner by emitting a plain SELECT with
    // conditional aggregates. The explicit GROUP BY columns are kept,
    // so the result matches the grouped statement-form pivot semantics.
    let mut parts: Vec<String> = Vec::new();
    for v in in_list.split(',') {
        let v = v.trim();
        if v.is_empty() {
            return Err(Error::Unsupported("empty value in PIVOT IN (...)".into()));
        }
        parts.push(v.to_string());
    }
    if parts.len() > MAX_PIVOT_VALUES {
        return Err(Error::Unsupported(format!(
            "PIVOT has {} values, above the maximum of {MAX_PIVOT_VALUES}",
            parts.len()
        )));
    }
    let mut projection = group_cols
        .split(',')
        .map(str::trim)
        .map(str::to_string)
        .collect::<Vec<_>>();
    for v in &parts {
        let cond = format!("{} = {}", pivot_col, v);
        let name: String = if v.starts_with('\'') && v.ends_with('\'') && v.len() >= 2 {
            v[1..v.len() - 1].to_string()
        } else {
            v.chars()
                .map(|c| if c.is_alphanumeric() { c } else { '_' })
                .collect()
        };
        // The aggregate text is `sum(qty)`: replace its single argument
        // with a CASE so it counts only rows for this pivot value.
        let wrapped = wrap_agg_text(agg, &cond)?;
        projection.push(format!("{wrapped} AS {}", qi(&name)));
    }
    Ok(Some(format!(
        "SELECT {} FROM {} GROUP BY {}",
        projection.join(", "),
        table,
        group_cols
    )))
}

/// Wrap the single argument of `sum(qty)` in a CASE for one pivot value.
fn wrap_agg_text(agg: &str, cond: &str) -> Result<String> {
    let agg = agg.trim();
    let open = agg.find('(').ok_or_else(|| {
        Error::Unsupported(format!("PIVOT USING expects a function call, got {agg}"))
    })?;
    if !agg.ends_with(')') {
        return Err(Error::Unsupported(format!(
            "PIVOT USING aggregate is malformed: {agg}"
        )));
    }
    let name = &agg[..open];
    let arg = agg[open + 1..agg.len() - 1].trim();
    if arg.is_empty() || arg.contains(',') {
        return Err(Error::Unsupported(
            "PIVOT aggregate needs a single column argument".into(),
        ));
    }
    // Filter-sensitive aggregates take FILTER, not CASE (see
    // `filter_sensitive` and issue #598).
    if filter_sensitive(&name.trim().to_ascii_lowercase()) {
        return Ok(format!("{}({}) FILTER (WHERE {})", name, arg, cond));
    }
    Ok(format!("{}(CASE WHEN {} THEN {} END)", name, cond, arg))
}
