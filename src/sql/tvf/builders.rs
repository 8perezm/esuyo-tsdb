use super::*;

// ---------------------------------------------------------------------------
// Small AST constructors
// ---------------------------------------------------------------------------

pub(super) fn ident(s: &str) -> sast::Ident {
    sast::Ident::new(s.to_string())
}

pub(super) fn obj_last(name: &sast::ObjectName) -> String {
    match name.0.last() {
        Some(sast::ObjectNamePart::Identifier(id)) => id.value.to_ascii_lowercase(),
        _ => String::new(),
    }
}

pub(super) fn compound(qual: &str, col: &str) -> sast::Expr {
    sast::Expr::CompoundIdentifier(vec![ident(qual), ident(col)])
}

pub(super) fn mk_call(fname: &str, args: Vec<sast::Expr>) -> sast::Expr {
    sast::Expr::Function(sast::Function {
        name: sast::ObjectName(vec![sast::ObjectNamePart::Identifier(ident(fname))]),
        args: sast::FunctionArguments::List(sast::FunctionArgumentList {
            args: args
                .into_iter()
                .map(|a| sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(a)))
                .collect(),
            clauses: Vec::new(),
            duplicate_treatment: None,
        }),
        over: None,
        filter: None,
        within_group: Vec::new(),
        null_treatment: None,
        parameters: sast::FunctionArguments::None,
        uses_odbc_syntax: false,
    })
}

pub(super) fn binop(l: sast::Expr, op: sast::BinaryOperator, r: sast::Expr) -> sast::Expr {
    sast::Expr::BinaryOp {
        left: Box::new(l),
        op,
        right: Box::new(r),
    }
}

pub(super) fn bool_lit(b: bool) -> sast::Expr {
    sast::Expr::Value(sast::Value::Boolean(b).into())
}

pub(super) fn null_lit() -> sast::Expr {
    sast::Expr::Value(sast::Value::Null.into())
}

pub(super) fn long_lit(v: i64) -> sast::Expr {
    sast::Expr::Value(sast::Value::Number(v.to_string(), false).into())
}

pub(super) fn is_null(e: sast::Expr) -> sast::Expr {
    sast::Expr::IsNull(Box::new(e))
}

pub(super) fn is_not_null(e: sast::Expr) -> sast::Expr {
    sast::Expr::IsNotNull(Box::new(e))
}

pub(super) fn and2(l: sast::Expr, r: sast::Expr) -> sast::Expr {
    binop(l, sast::BinaryOperator::And, r)
}

/// If an `_pg_expandarray` argument is a catalog key vector reference,
/// return `(oid column on the owner, owner alias)`. `indkey` lives on
/// `pg_index` (keyed by `indexrelid`); `conkey` on `pg_constraint` (keyed
/// by `oid`). `_key_columns` stores one row per key column under that oid.
pub(super) fn expandarray_key_arg(arg: &sast::Expr) -> Option<(String, String)> {
    let parts: Vec<String> = match arg {
        sast::Expr::Nested(inner) => return expandarray_key_arg(inner),
        sast::Expr::CompoundIdentifier(ids) => {
            ids.iter().map(|i| i.value.to_ascii_lowercase()).collect()
        }
        sast::Expr::Identifier(id) => vec![id.value.to_ascii_lowercase()],
        _ => return None,
    };
    let col = parts.last()?;
    let oid_col = match col.as_str() {
        "indkey" => "indexrelid",
        "conkey" => "oid",
        _ => return None,
    };
    if parts.len() < 2 {
        return None;
    }
    Some((oid_col.to_string(), parts[parts.len() - 2].clone()))
}

/// True when `e` is a call to `_pg_expandarray` (possibly wrapped in
/// nested parentheses).
pub(super) fn is_expandarray_call(e: &sast::Expr) -> bool {
    match e {
        sast::Expr::Nested(inner) => is_expandarray_call(inner),
        sast::Expr::CompoundFieldAccess { root, .. } => is_expandarray_call(root),
        sast::Expr::Function(f) => obj_last(&f.name) == "_pg_expandarray" && f.over.is_none(),
        _ => false,
    }
}

/// Unwrap parentheses so a `Nested(Function(_pg_expandarray))` root can be
/// inspected as a plain call.
pub(super) fn unwrap_nested(e: &sast::Expr) -> &sast::Expr {
    match e {
        sast::Expr::Nested(inner) => unwrap_nested(inner),
        other => other,
    }
}

pub(super) fn dot_field(e: &sast::Expr) -> String {
    match e {
        sast::Expr::Nested(inner) => dot_field(inner),
        sast::Expr::Identifier(id) => id.value.to_ascii_lowercase(),
        sast::Expr::Value(v) => v.value.clone().into_string().unwrap_or_default(),
        _ => String::new(),
    }
}

pub(super) fn or2(l: sast::Expr, r: sast::Expr) -> sast::Expr {
    binop(l, sast::BinaryOperator::Or, r)
}

pub(super) fn call(name: &str, args: Vec<sast::Expr>) -> sast::Expr {
    sast::Expr::Function(sast::Function {
        name: sast::ObjectName(vec![sast::ObjectNamePart::Identifier(ident(name))]),
        args: sast::FunctionArguments::List(sast::FunctionArgumentList {
            args: args
                .into_iter()
                .map(|e| sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(e)))
                .collect(),
            clauses: Vec::new(),
            duplicate_treatment: None,
        }),
        over: None,
        filter: None,
        within_group: Vec::new(),
        null_treatment: None,
        parameters: sast::FunctionArguments::None,
        uses_odbc_syntax: false,
    })
}

pub(super) fn call_count_star() -> sast::Expr {
    sast::Expr::Function(sast::Function {
        name: sast::ObjectName(vec![sast::ObjectNamePart::Identifier(ident("count"))]),
        args: sast::FunctionArguments::List(sast::FunctionArgumentList {
            args: vec![sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Wildcard)],
            clauses: Vec::new(),
            duplicate_treatment: None,
        }),
        over: None,
        filter: None,
        within_group: Vec::new(),
        null_treatment: None,
        parameters: sast::FunctionArguments::None,
        uses_odbc_syntax: false,
    })
}

pub(super) fn case_expr(whens: Vec<(sast::Expr, sast::Expr)>, else_expr: sast::Expr) -> sast::Expr {
    sast::Expr::Case {
        case_token: sast::helpers::attached_token::AttachedToken::empty(),
        end_token: sast::helpers::attached_token::AttachedToken::empty(),
        operand: None,
        conditions: whens
            .into_iter()
            .map(|(condition, result)| sast::CaseWhen { condition, result })
            .collect(),
        else_result: Some(Box::new(else_expr)),
    }
}

pub(super) fn cast_null(dt: sast::DataType) -> sast::Expr {
    sast::Expr::Cast {
        kind: sast::CastKind::DoubleColon,
        expr: Box::new(null_lit()),
        data_type: dt,
        format: None,
    }
}

pub(super) fn cast_to(e: sast::Expr, dt: sast::DataType) -> sast::Expr {
    sast::Expr::Cast {
        kind: sast::CastKind::DoubleColon,
        expr: Box::new(e),
        data_type: dt,
        format: None,
    }
}

pub(super) fn dt_is_int4() -> sast::DataType {
    sast::DataType::Int(None)
}

pub(super) fn dt_is_int8() -> sast::DataType {
    sast::DataType::Int8(None)
}

pub(super) fn dt_timestamp() -> sast::DataType {
    sast::DataType::Timestamp(None, sast::TimezoneInfo::None)
}

pub(super) fn dt_timestamptz() -> sast::DataType {
    sast::DataType::Timestamp(None, sast::TimezoneInfo::WithTimeZone)
}

/// A projection item `expr AS alias`.
pub(super) fn proj_as(expr: sast::Expr, alias: &str) -> sast::SelectItem {
    sast::SelectItem::ExprWithAlias {
        expr,
        alias: ident(alias),
    }
}

/// Strip `(...)` nesting.
pub(super) fn strip_nested(e: &sast::Expr) -> &sast::Expr {
    match e {
        sast::Expr::Nested(inner) => strip_nested(inner),
        other => other,
    }
}

/// The query inside an `Expr::Subquery` (through `Nested`), if any.
pub(super) fn as_subquery(e: &sast::Expr) -> Option<&sast::Query> {
    match e {
        sast::Expr::Nested(inner) => as_subquery(inner),
        sast::Expr::Subquery(q) => Some(q.as_ref()),
        _ => None,
    }
}

/// Function arguments of a plain `name(args...)` call, if it has the
/// simple argument-list shape.
pub(super) fn call_args(e: &sast::Expr) -> Option<(String, Vec<sast::Expr>)> {
    let sast::Expr::Function(f) = e else {
        return None;
    };
    let sast::FunctionArguments::List(list) = &f.args else {
        return None;
    };
    if f.over.is_some() || !f.within_group.is_empty() {
        return None;
    }
    let mut out = Vec::with_capacity(list.args.len());
    for a in &list.args {
        match a {
            sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(x)) => out.push(x.clone()),
            _ => return None,
        }
    }
    Some((obj_last(&f.name), out))
}

/// Table-function arguments (`TableFunctionArgs`) as plain exprs.
pub(super) fn table_fn_args(args: &[sast::FunctionArg]) -> Option<Vec<sast::Expr>> {
    let mut out = Vec::with_capacity(args.len());
    for a in args {
        match a {
            sast::FunctionArg::Unnamed(sast::FunctionArgExpr::Expr(x)) => out.push(x.clone()),
            _ => return None,
        }
    }
    Some(out)
}
