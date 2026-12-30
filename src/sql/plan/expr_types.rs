use super::*;

// ---------------------------------------------------------------------------
// CREATE TABLE / INSERT planning
// ---------------------------------------------------------------------------

/// Validate a numeric column's typmod (design §4.1 / §5.5). Since
/// task N6 every legal PostgreSQL typmod is accepted: precision ≤ 38
/// uses the fixed coefficient tiers, while p > 38 and unconstrained
/// numeric use the variable offset-pair tier. Out-of-range typmods
/// (p > 1000, |s| > 1000) are rejected as `InvalidColumnType`.
pub(super) fn checked_numeric_typmod(ty: ColumnType, typmod: i32) -> Result<i32> {
    if ty == ColumnType::Numeric && typmod != NUMERIC_UNCONSTRAINED {
        let p = numeric_precision(typmod)
            .ok_or_else(|| Error::InvalidColumnType("numeric typmod is malformed".to_string()))?;
        let s = numeric_scale(typmod);
        if !validate_numeric_typmod(p, s) {
            return Err(Error::InvalidColumnType(format!(
                "numeric({p},{s}) precision must be 1..1000 and scale -1000..1000"
            )));
        }
    }
    Ok(if ty == ColumnType::Numeric {
        typmod
    } else if ty == ColumnType::Timestamp
        && matches!(
            typmod,
            crate::types::DATE_TYPMOD
                | crate::types::TIME_TYPMOD
                | crate::types::TIMESTAMPTZ_TYPMOD
        )
    {
        // DATE/TIME/TIMESTAMPTZ are TIMESTAMPs on disk; the marker is
        // their persisted SQL type, not a numeric typmod.
        typmod
    } else {
        NUMERIC_UNCONSTRAINED
    })
}

pub(super) fn is_textish(ty: SqlType) -> bool {
    // Arrays are carried as PostgreSQL array-literal text, so the array
    // functions accept them wherever a text argument is expected.
    matches!(
        ty,
        SqlType::Text
            | SqlType::Symbol
            | SqlType::TypedText(_, _)
            | SqlType::Null
            | SqlType::Array(_)
    )
}

/// PostgreSQL array type OID for the element type of `array_agg`.
pub(super) fn array_oid_for(ty: SqlType) -> u32 {
    match ty {
        // PG array type OIDs depend only on the scalar element type,
        // not the dimension count (`int[][]` is still 1007).
        SqlType::Array(oid) => oid,
        SqlType::Bool => 1000,        // _bool
        SqlType::Short => 1005,       // _int2
        SqlType::Int => 1007,         // _int4
        SqlType::Long => 1016,        // _int8
        SqlType::Real => 1021,        // _float4
        SqlType::Float => 1022,       // _float8
        SqlType::Numeric(_) => 1231,  // _numeric
        SqlType::Timestamp => 1115,   // _timestamp
        SqlType::Date => 1182,        // _date
        SqlType::Time => 1183,        // _time
        SqlType::TimestampTz => 1185, // _timestamptz
        SqlType::Interval => 1187,    // _interval
        SqlType::Uuid => 2951,        // _uuid
        _ => 1009,                    // _text (text/symbol/null/unknown)
    }
}

/// Element type contributed by an array-typed operand (its scalar
/// element type); non-array types contribute themselves.
pub(super) fn array_elem_of(ty: SqlType) -> SqlType {
    match ty {
        SqlType::Array(oid) => SqlType::from_array_oid(oid).unwrap_or(SqlType::Text),
        other => other,
    }
}

/// Element type contributed by a function argument expected to hold
/// an array: array-typed arguments contribute their element type,
/// text/NULL arguments contribute `Null` (unknown; an untyped literal
/// resolves against the other operand at runtime).
pub(super) fn array_arg_elem_of(ty: SqlType) -> SqlType {
    match ty {
        SqlType::Array(oid) => SqlType::from_array_oid(oid).unwrap_or(SqlType::Text),
        SqlType::Text | SqlType::Symbol | SqlType::Null => SqlType::Null,
        other => other,
    }
}

/// Result array type for `array_cat`/`array_append`/`array_prepend`
/// and the `||` array operator: the unified element type mapped to
/// its array OID (all-unknown elements fall back to `text[]`).
pub(super) fn array_result_ty(elem_tys: &[SqlType]) -> Result<SqlType> {
    let elem = unify_types(elem_tys)?;
    let elem = if elem == SqlType::Null {
        SqlType::Text
    } else {
        elem
    };
    Ok(SqlType::Array(array_oid_for(elem)))
}

pub(super) fn is_timestampish(ty: SqlType) -> bool {
    matches!(
        ty,
        SqlType::Timestamp
            | SqlType::TimestampTz
            | SqlType::Time
            | SqlType::Date
            | SqlType::Text
            | SqlType::Null
    )
}

/// Whether two types may be compared (SQL `=`/`<`/... and friends).
pub(super) fn comparable(a: SqlType, b: SqlType) -> bool {
    if a == SqlType::Null || b == SqlType::Null {
        return true;
    }
    if a.is_numeric() && b.is_numeric() {
        return true;
    }
    if is_textish(a) && is_textish(b) {
        return true;
    }
    // Catalog key vectors (pg_index.indkey / pg_constraint.conkey) are
    // Symbol columns whose `unnest(...)` stub returns integer attnums.
    // Allow the numeric-vs-Symbol comparison the reflection join needs;
    // Text-vs-numeric stays strict (matches PostgreSQL's untyped-literal
    // behaviour and the psql16 error fixtures).
    //
    // Declared TEXT columns are TypedText(25) over the same Symbol
    // storage: they take the same exception as legacy
    // Symbol. Without it, planning `long = text` fails before the
    // post-plan privilege check runs, so a restricted role sees a
    // type error instead of 42501 for a join ON over a renamed
    // ungranted TEXT column (roles R6-1). The runtime comparison
    // still errors with the same message for permitted users.
    if (a.is_numeric() && matches!(b, SqlType::Symbol | SqlType::TypedText(_, _)))
        || (matches!(a, SqlType::Symbol | SqlType::TypedText(_, _)) && b.is_numeric())
    {
        return true;
    }
    (a == SqlType::Timestamp && b == SqlType::Text)
        || (a == SqlType::Text && b == SqlType::Timestamp)
        || (a == SqlType::Timestamp && b == SqlType::Timestamp)
        // PostgreSQL implicitly casts DATE to TIMESTAMP for mixed
        // comparisons; an unknown text literal coerces to DATE.
        || (a == SqlType::Date && b == SqlType::Text)
        || (a == SqlType::Text && b == SqlType::Date)
        || (a == SqlType::Date && b == SqlType::Date)
        || (a == SqlType::Date && b == SqlType::Timestamp)
        || (a == SqlType::Timestamp && b == SqlType::Date)
        || (a == SqlType::Time && b == SqlType::Time)
        || (a == SqlType::Time && b == SqlType::Text)
        || (a == SqlType::Text && b == SqlType::Time)
        || (a == SqlType::TimestampTz && b == SqlType::TimestampTz)
        || (a == SqlType::TimestampTz && b == SqlType::Timestamp)
        || (a == SqlType::Timestamp && b == SqlType::TimestampTz)
        || (a == SqlType::TimestampTz && b == SqlType::Text)
        || (a == SqlType::Text && b == SqlType::TimestampTz)
        || (a == SqlType::Date && b == SqlType::TimestampTz)
        || (a == SqlType::TimestampTz && b == SqlType::Date)
        || (a == SqlType::Interval && b == SqlType::Interval)
        || (a == SqlType::Interval && b == SqlType::Text)
        || (a == SqlType::Text && b == SqlType::Interval)
        || (a == SqlType::Bool && b == SqlType::Bool)
        || (a == SqlType::Uuid && b == SqlType::Uuid)
        // PostgreSQL coerces an unknown text literal to uuid in
        // comparisons (`uuid_col = '...'`).
        || (a == SqlType::Uuid && b == SqlType::Text)
        || (a == SqlType::Text && b == SqlType::Uuid)
}

/// Coerce a text *literal* (an untyped literal in PostgreSQL) to a
/// numeric/bool target type, as PG does for unknown-typed literals in
/// comparisons (`oid = '16385'`, `qty = '5'`). Non-literals and other
/// target types are returned unchanged, so column-vs-column typed
/// mismatches stay strict. Unparseable literals error like PG
/// (`invalid input syntax for type bigint: "abc"`).
pub(super) fn coerce_text_literal(expr: Expr, target: SqlType) -> Result<Expr> {
    let Value::Text(s) = (if let Expr::Literal(v) = &expr {
        v.clone()
    } else {
        return Ok(expr);
    }) else {
        return Ok(expr);
    };
    let t = s.trim();
    let v = match target {
        SqlType::Short => {
            let n = super::super::expr::parse_int_input(t, "smallint")?;
            Value::Long(i64::from(crate::types::checked_short(n).map_err(|_| {
                Error::Overflow(format!("value {s:?} is out of range for type smallint"))
            })?))
        }
        SqlType::Int => {
            let n = super::super::expr::parse_int_input(t, "integer")?;
            Value::Long(i64::from(crate::types::checked_int(n).map_err(|_| {
                Error::Overflow(format!("value {s:?} is out of range for type integer"))
            })?))
        }
        SqlType::Long => Value::Long(super::super::expr::parse_int_input(t, "bigint")?),
        SqlType::Real => Value::Float(f64::from(t.parse::<f32>().map_err(|_| {
            Error::TypeError(format!("invalid input syntax for type real: {s:?}"))
        })?)),
        SqlType::Float => Value::Float(t.parse::<f64>().map_err(|_| {
            Error::TypeError(format!(
                "invalid input syntax for type double precision: {s:?}"
            ))
        })?),
        SqlType::Bool => match t.to_ascii_lowercase().as_str() {
            "t" | "true" | "1" | "yes" | "y" | "on" => Value::Bool(true),
            "f" | "false" | "0" | "no" | "n" | "off" => Value::Bool(false),
            _ => {
                return Err(Error::TypeError(format!(
                    "invalid input syntax for type boolean: {s:?}"
                )))
            }
        },
        // Unknown-typed literal: parsed as unconstrained numeric
        // (the comparison itself is exact; no typmod rounding).
        SqlType::Numeric(_) => Value::Numeric(Decimal::parse(t)?),
        SqlType::Uuid => Value::Uuid(crate::uuid::Uuid::parse(t)?.checked()?),
        SqlType::Timestamp => Value::Timestamp(parse_timestamp_ns(t)?),
        SqlType::Date => Value::Date(parse_date_ns(t)?),
        SqlType::Time => Value::Time(parse_time_ns(t)?),
        SqlType::TimestampTz => {
            Value::TimestampTz(parse_timestamptz_ns(t, super::super::tz::current_zone())?)
        }
        SqlType::Interval => {
            Value::Interval(super::super::tz::parse_interval_full(t).ok_or_else(|| {
                Error::TypeError(format!("invalid input syntax for type interval: {s:?}"))
            })?)
        }
        _ => return Ok(expr),
    };
    Ok(Expr::Literal(v))
}

/// PostgreSQL overload resolution for the timestamp/timestamptz
/// function pairs (`age`, `date_bin`, `generate_series`, …), decided
/// ONCE here in the planner (#650–#652): any timestamptz argument
/// selects the timestamptz overload (`timestamp -> timestamptz` is
/// an implicit cast, the reverse is assignment-only in `pg_cast`,
/// PG 18.7-verified); else any typed plain timestamp selects the
/// plain overload; else (DATE, untyped text, NULL) timestamptz,
/// whose cast wins for those types.
pub(crate) fn resolve_temporal_ty(tys: &[SqlType]) -> SqlType {
    if tys.contains(&SqlType::TimestampTz) {
        SqlType::TimestampTz
    } else if tys.contains(&SqlType::Timestamp) {
        SqlType::Timestamp
    } else {
        SqlType::TimestampTz
    }
}

/// Wrap one temporal argument so the evaluator only ever sees the
/// resolved type: untyped text literals coerce at plan time, any
/// other mismatched temporal/text type gets an `Expr::Cast` (whose
/// session-zone rules in `cast_expr_scalar` match PostgreSQL's
/// implicit casts, including the DST-gap wall→instant→wall round
/// trip). NULL, TIME and INTERVAL arguments pass through untouched.
pub(super) fn wrap_temporal_arg(expr: Expr, target: SqlType) -> Result<Expr> {
    let ty = expr.ty();
    if ty == target || matches!(ty, SqlType::Null | SqlType::Time | SqlType::Interval) {
        return Ok(expr);
    }
    if matches!(
        ty,
        SqlType::Timestamp
            | SqlType::TimestampTz
            | SqlType::Date
            | SqlType::Text
            | SqlType::Symbol
            | SqlType::TypedText(_, _)
    ) {
        if matches!(expr, Expr::Literal(Value::Text(_))) {
            return coerce_text_literal(expr, target);
        }
        return Ok(Expr::Cast {
            expr: Box::new(expr),
            target,
        });
    }
    Ok(expr)
}

/// Coerce whichever side of a comparison is a text literal to the
/// other side's numeric/bool type (see [`coerce_text_literal`]).
pub(super) fn coerce_comparison_pair(left: Expr, right: Expr) -> Result<(Expr, Expr)> {
    // PG coerces an unknown text literal to uuid (and back) in
    // comparisons; do it at plan time so the executor only ever sees
    // two uuid values.
    if left.ty() == SqlType::Uuid && right.ty() == SqlType::Text {
        return Ok((left, coerce_text_literal(right, SqlType::Uuid)?));
    }
    if right.ty() == SqlType::Uuid && left.ty() == SqlType::Text {
        return Ok((coerce_text_literal(left, SqlType::Uuid)?, right));
    }
    // An unknown text literal compared with a DATE is a date literal in
    // PostgreSQL: `date_col = '2024-01-01 12:00'` truncates to midnight.
    if left.ty() == SqlType::Date && right.ty() == SqlType::Text {
        return Ok((left, coerce_text_literal(right, SqlType::Date)?));
    }
    if right.ty() == SqlType::Date && left.ty() == SqlType::Text {
        return Ok((coerce_text_literal(left, SqlType::Date)?, right));
    }
    // Same unknown-literal coercion for TIME / TIMESTAMPTZ / INTERVAL.
    for target in [SqlType::Time, SqlType::TimestampTz, SqlType::Interval] {
        if left.ty() == target && right.ty() == SqlType::Text {
            return Ok((left, coerce_text_literal(right, target)?));
        }
        if right.ty() == target && left.ty() == SqlType::Text {
            return Ok((coerce_text_literal(left, target)?, right));
        }
    }
    // DATE vs TIMESTAMPTZ: PostgreSQL promotes the date to
    // timestamptz at the session zone (midnight wall time), so
    // equality is against the zoned instant, not zoneless midnight.
    if left.ty() == SqlType::Date && right.ty() == SqlType::TimestampTz {
        let cast = Expr::Cast {
            expr: Box::new(left),
            target: SqlType::TimestampTz,
        };
        return Ok((cast, right));
    }
    if right.ty() == SqlType::Date && left.ty() == SqlType::TimestampTz {
        let cast = Expr::Cast {
            expr: Box::new(right),
            target: SqlType::TimestampTz,
        };
        return Ok((left, cast));
    }
    if comparable(left.ty(), right.ty()) {
        return Ok((left, right));
    }
    if matches!(left.ty(), ty if ty.is_numeric() || ty == SqlType::Bool) {
        let lt = left.ty();
        let right = coerce_text_literal(right, lt)?;
        return Ok((left, right));
    }
    if matches!(right.ty(), ty if ty.is_numeric() || ty == SqlType::Bool) {
        let rt = right.ty();
        let left = coerce_text_literal(left, rt)?;
        return Ok((left, right));
    }
    Ok((left, right))
}

/// N5 / decision D4 (design §8.2): PostgreSQL resolves a numeric-vs-float
/// operator by implicitly casting the numeric operand to float8 (the
/// numeric→float8 cast is implicit while float8→numeric is
/// assignment-only). A *constant* numeric expression can therefore be
/// evaluated once at planning time and stored as a float8 literal, so
/// DOUBLE/REAL columns keep using the vectorised float-vs-constant
/// kernels instead of materialising a `Decimal` per row.
///
/// This is a single recursive rewrite applied to every planned expression
/// node (see [`fold_float_constants`]), covering comparisons, `IN`,
/// `BETWEEN`, arithmetic, `COALESCE`/`CASE`/`NULLIF`/`GREATEST`/`LEAST`,
/// scalar function arguments, join conditions and DELETE predicates.
/// Non-constant numeric expressions (numeric *columns*) are left on the
/// exact decimal path, and integer-vs-numeric stays exact.
fn is_numeric_constant(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(Value::Numeric(_)) => true,
        Expr::Unary { expr, .. } => is_numeric_constant(expr),
        Expr::Binary {
            left, right, ty, ..
        } => {
            matches!(ty, SqlType::Numeric(_))
                && is_numeric_constant(left)
                && is_numeric_constant(right)
        }
        Expr::Cast { expr, target } => {
            matches!(target, SqlType::Numeric(_)) && is_numeric_constant(expr)
        }
        Expr::Function { args, ty, .. } => {
            matches!(ty, SqlType::Numeric(_))
                && !args.is_empty()
                && args.iter().all(is_numeric_constant)
        }
        _ => false,
    }
}

/// Evaluate a numeric constant expression as a float8 expression. Only
/// called on nodes accepted by [`is_numeric_constant`].
fn fold_numeric_constant_to_float(expr: Expr) -> Expr {
    // F5: a numeric constant expression that evaluates to zero has
    // no sign (PostgreSQL numeric zero is unsigned), so folding it
    // through float arithmetic must not manufacture -0.0 — e.g.
    // `0.1::float8 * -0.0` is `0` in PG, not `-0`. Genuine float8
    // -0 (parsed text, unary minus on a float8 operand) is
    // unaffected: it never reaches this numeric fold.
    if matches!(expr, Expr::Unary { .. } | Expr::Binary { .. }) {
        if let Some(d) = const_decimal(&expr) {
            if d.is_zero() {
                return Expr::Literal(Value::Float(0.0));
            }
        }
    }
    match expr {
        Expr::Literal(Value::Numeric(d)) => Expr::Literal(Value::Float(d.to_f64())),
        Expr::Unary { op, expr, .. } => Expr::Unary {
            op,
            expr: Box::new(fold_numeric_constant_to_float(*expr)),
            ty: SqlType::Float,
        },
        Expr::Binary {
            op,
            left,
            right,
            ty,
        } => {
            let left = fold_numeric_constant_to_float(*left);
            let right = fold_numeric_constant_to_float(*right);
            let ty = if ty == SqlType::Bool {
                SqlType::Bool
            } else {
                arith_result(op, left.ty(), right.ty()).unwrap_or(SqlType::Float)
            };
            Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
                ty,
            }
        }
        // A cast around a numeric constant is just the constant itself
        // once its value is known as f64.
        Expr::Cast { expr, .. } => fold_numeric_constant_to_float(*expr),
        Expr::Function { name, args, .. } => Expr::Function {
            name,
            args: args
                .into_iter()
                .map(fold_numeric_constant_to_float)
                .collect(),
            ty: SqlType::Float,
        },
        other => other,
    }
}

fn is_float_ty(ty: SqlType) -> bool {
    matches!(ty, SqlType::Float | SqlType::Real)
}

/// Fold a numeric constant to float when `floaty` says the surrounding
/// node has a float operand.
fn fold_if_floaty(expr: Expr, floaty: bool) -> Expr {
    if floaty && is_numeric_constant(&expr) {
        fold_numeric_constant_to_float(expr)
    } else {
        expr
    }
}

/// Evaluate a numeric constant expression to a `Decimal` when possible
/// (literals, unary minus and constant arithmetic). Used by the exact
/// integer-threshold fold below; never touches numeric *columns*.
fn const_decimal(expr: &Expr) -> Option<Decimal> {
    use super::super::expr::UnaryOp;
    match expr {
        Expr::Literal(Value::Numeric(d)) => Some(d.clone()),
        Expr::Unary {
            op: UnaryOp::Minus,
            expr,
            ..
        } => {
            let d = const_decimal(expr)?;
            Decimal::zero(0).sub(&d).ok()
        }
        Expr::Binary {
            op, left, right, ..
        } => {
            let a = const_decimal(left)?;
            let b = const_decimal(right)?;
            match op {
                BinaryOp::Plus => a.add(&b).ok(),
                BinaryOp::Minus => a.sub(&b).ok(),
                BinaryOp::Multiply => a.mul(&b).ok(),
                BinaryOp::Divide => a.div(&b).ok(),
                BinaryOp::Modulo => a.rem(&b).ok(),
                _ => None,
            }
        }
        Expr::Cast { expr, .. } => const_decimal(expr),
        _ => None,
    }
}

/// `(floor, ceil, integral)` bounds of a numeric constant as `i64`.
/// `None` for specials or values outside the bigint range, where the
/// fold must be skipped (the exact decimal path still handles them).
fn numeric_int_bounds(d: &Decimal) -> Option<(i64, i64, bool)> {
    use super::super::value::decimal_to_i64_round;
    if d.is_special() {
        return None;
    }
    let t = d.trunc(0);
    let integral = d == &t;
    let one = Decimal::from_i64(1);
    let floor_d = if d.is_negative() && !integral {
        t.sub(&one).ok()?
    } else {
        t.clone()
    };
    let ceil_d = if !d.is_negative() && !integral {
        t.add(&one).ok()?
    } else {
        t
    };
    Some((
        decimal_to_i64_round(&floor_d).ok()?,
        decimal_to_i64_round(&ceil_d).ok()?,
        integral,
    ))
}

/// Rewrite a comparison of an *integer-typed* expression with a numeric
/// constant into an exactly-equivalent comparison with an `i64` constant,
/// so integer columns keep their vectorised integer kernel instead of
/// materialising a `Decimal` per row. For integer `x` and decimal `d`:
/// `x > d <=> x > floor(d)`, `x >= d <=> x >= ceil(d)`,
/// `x < d <=> x < ceil(d)`, `x <= d <=> x <= floor(d)`; an integral `d`
/// folds to its `i64` value. Non-integral `=`/`<>` become an AND/OR of
/// the two adjacent integer comparisons, which is exact and preserves
/// three-valued (NULL) semantics.
fn fold_int_comparison(op: BinaryOp, int_expr: &Expr, const_expr: &Expr) -> Option<Expr> {
    use BinaryOp::*;
    let d = const_decimal(const_expr)?;
    let (floor, ceil, integral) = numeric_int_bounds(&d)?;
    let cmp = |op: BinaryOp, v: i64| Expr::Binary {
        op,
        left: Box::new(int_expr.clone()),
        right: Box::new(Expr::Literal(Value::Long(v))),
        ty: SqlType::Bool,
    };
    Some(match op {
        Gt => cmp(Gt, floor),
        GtEq => cmp(GtEq, ceil),
        Lt => cmp(Lt, ceil),
        LtEq => cmp(LtEq, floor),
        Eq if integral => cmp(Eq, floor),
        NotEq if integral => cmp(NotEq, floor),
        Eq => Expr::Binary {
            op: And,
            left: Box::new(cmp(Eq, floor)),
            right: Box::new(cmp(Eq, ceil)),
            ty: SqlType::Bool,
        },
        NotEq => Expr::Binary {
            op: Or,
            left: Box::new(cmp(NotEq, floor)),
            right: Box::new(cmp(NotEq, ceil)),
            ty: SqlType::Bool,
        },
        _ => return None,
    })
}

fn flip_comparison(op: BinaryOp) -> Option<BinaryOp> {
    use BinaryOp::*;
    Some(match op {
        Gt => Lt,
        GtEq => LtEq,
        Lt => Gt,
        LtEq => GtEq,
        Eq => Eq,
        NotEq => NotEq,
        _ => return None,
    })
}

/// Fold one binary node after its children are folded.
fn fold_binary_node(op: BinaryOp, left: Expr, right: Expr, ty: SqlType) -> Expr {
    let left = fold_if_floaty(left, is_float_ty(right.ty()));
    let right = fold_if_floaty(right, is_float_ty(left.ty()));
    // Integer-vs-numeric-constant: fold to an exact integer threshold.
    if ty == SqlType::Bool {
        if left.ty().is_integer() {
            if let Some(rewritten) = fold_int_comparison(op, &left, &right) {
                return rewritten;
            }
        } else if right.ty().is_integer() {
            if let Some(flipped) = flip_comparison(op) {
                if let Some(rewritten) = fold_int_comparison(flipped, &right, &left) {
                    return rewritten;
                }
            }
        }
    }
    let ty = if ty == SqlType::Bool {
        ty
    } else if is_float_ty(left.ty()) || is_float_ty(right.ty()) {
        arith_result(op, left.ty(), right.ty()).unwrap_or(SqlType::Float)
    } else {
        ty
    };
    Expr::Binary {
        op,
        left: Box::new(left),
        right: Box::new(right),
        ty,
    }
}

/// The general fold pass. Long AND/OR chains are produced iteratively by
/// `plan_and_or` and would overflow the stack if folded recursively
/// (Finding 8), so peel their left spine first and fold each shallow
/// operand, then reassemble bottom-up.
pub(super) fn fold_float_constants(expr: Expr) -> Expr {
    let mut spine: Vec<(BinaryOp, SqlType, Expr)> = Vec::new();
    let mut cur = expr;
    while let Expr::Binary {
        op,
        left,
        right,
        ty,
    } = cur
    {
        spine.push((op, ty, *right));
        cur = *left;
    }
    let mut acc = fold_float_node(cur);
    for (op, ty, right) in spine.into_iter().rev() {
        acc = fold_binary_node(op, acc, fold_float_node(right), ty);
    }
    acc
}

/// Recursive fold for a single (bounded-depth) node. Called on the base
/// and operands peeled off a binary chain; expression nesting is capped
/// at `MAX_EXPR_DEPTH`, so this recursion is bounded.
fn fold_float_node(expr: Expr) -> Expr {
    match expr {
        Expr::Unary { op, expr, ty } => {
            let inner = fold_float_constants(*expr);
            // A numeric negation whose operand folded to float is float;
            // otherwise keep the planner's original type (NOT stays bool).
            let ty = if is_float_ty(inner.ty()) {
                inner.ty()
            } else {
                ty
            };
            Expr::Unary {
                op,
                expr: Box::new(inner),
                ty,
            }
        }
        Expr::Binary {
            op,
            left,
            right,
            ty,
        } => {
            let left = fold_float_constants(*left);
            let right = fold_float_constants(*right);
            let left = fold_if_floaty(left, is_float_ty(right.ty()));
            let right = fold_if_floaty(right, is_float_ty(left.ty()));
            let ty = if ty == SqlType::Bool {
                ty
            } else if is_float_ty(left.ty()) || is_float_ty(right.ty()) {
                arith_result(op, left.ty(), right.ty()).unwrap_or(SqlType::Float)
            } else {
                ty
            };
            Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
                ty,
            }
        }
        Expr::IsDistinctFrom {
            left,
            right,
            negated,
        } => {
            let left = fold_float_constants(*left);
            let right = fold_float_constants(*right);
            let left = fold_if_floaty(left, is_float_ty(right.ty()));
            let right = fold_if_floaty(right, is_float_ty(left.ty()));
            Expr::IsDistinctFrom {
                left: Box::new(left),
                right: Box::new(right),
                negated,
            }
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let expr = fold_float_constants(*expr);
            let list: Vec<Expr> = list.into_iter().map(fold_float_constants).collect();
            let expr_floaty = is_float_ty(expr.ty());
            let list_floaty = list.iter().any(|v| is_float_ty(v.ty()));
            let expr = fold_if_floaty(expr, list_floaty);
            let mut list: Vec<Expr> = list
                .into_iter()
                .map(|v| fold_if_floaty(v, expr_floaty))
                .collect();
            // Integer expr + numeric constants: fold integral items to
            // i64 and drop non-integral ones (no integer can equal them),
            // keeping the fast integer IN kernel and exact semantics.
            // Leave the list untouched when no item was a numeric constant
            // (e.g. `qty IN (1, 2, 3)`): never empty it by draining.
            if expr.ty().is_integer() {
                let mut folded = Vec::with_capacity(list.len());
                let mut saw_numeric = false;
                for v in &list {
                    match const_decimal(v).and_then(|d| numeric_int_bounds(&d)) {
                        Some((floor, _, true)) => {
                            folded.push(Expr::Literal(Value::Long(floor)));
                            saw_numeric = true;
                        }
                        Some(_) => {
                            // non-integral: impossible for an integer
                            saw_numeric = true;
                        }
                        None => folded.push(v.clone()),
                    }
                }
                if saw_numeric && !folded.is_empty() {
                    list = folded;
                }
            }
            Expr::InList {
                expr: Box::new(expr),
                list,
                negated,
            }
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let expr = fold_float_constants(*expr);
            let low = fold_float_constants(*low);
            let high = fold_float_constants(*high);
            let expr_floaty = is_float_ty(expr.ty());
            let bound_floaty = is_float_ty(low.ty()) || is_float_ty(high.ty());
            let expr = fold_if_floaty(expr, bound_floaty);
            let mut low = fold_if_floaty(low, expr_floaty);
            let mut high = fold_if_floaty(high, expr_floaty);
            // Integer expr with numeric bounds: `x >= low <=> x >= ceil(low)`
            // and `x <= high <=> x <= floor(high)`, exactly.
            if expr.ty().is_integer() {
                if let Some((_, ceil, _)) = const_decimal(&low).and_then(|d| numeric_int_bounds(&d))
                {
                    low = Expr::Literal(Value::Long(ceil));
                }
                if let Some((floor, _, _)) =
                    const_decimal(&high).and_then(|d| numeric_int_bounds(&d))
                {
                    high = Expr::Literal(Value::Long(floor));
                }
            }
            Expr::Between {
                expr: Box::new(expr),
                low: Box::new(low),
                high: Box::new(high),
                negated,
            }
        }
        Expr::Case {
            operand,
            whens,
            else_result,
            ty,
        } => {
            let operand = operand.map(|o| Box::new(fold_float_constants(*o)));
            let whens: Vec<(Expr, Expr)> = whens
                .into_iter()
                .map(|(c, r)| (fold_float_constants(c), fold_float_constants(r)))
                .collect();
            let else_result = else_result.map(|e| Box::new(fold_float_constants(*e)));
            // Only result branches determine the CASE result type; a
            // float WHEN condition does not make a numeric result float.
            let floaty = whens.iter().any(|(_, r)| is_float_ty(r.ty()))
                || else_result.as_ref().is_some_and(|e| is_float_ty(e.ty()));
            let whens = whens
                .into_iter()
                .map(|(c, r)| (c, fold_if_floaty(r, floaty)))
                .collect();
            let else_result = else_result.map(|e| Box::new(fold_if_floaty(*e, floaty)));
            let ty = if floaty && matches!(ty, SqlType::Numeric(_)) {
                SqlType::Float
            } else {
                ty
            };
            Expr::Case {
                operand,
                whens,
                else_result,
                ty,
            }
        }
        Expr::Cast { expr, target } => {
            let expr = fold_float_constants(*expr);
            let expr = fold_if_floaty(expr, is_float_ty(target));
            Expr::Cast {
                expr: Box::new(expr),
                target,
            }
        }
        Expr::Function { name, args, ty } => {
            let args: Vec<Expr> = args.into_iter().map(fold_float_constants).collect();
            let floaty = args.iter().any(|a| is_float_ty(a.ty()));
            let args = args
                .into_iter()
                .map(|a| fold_if_floaty(a, floaty))
                .collect();
            let ty = if floaty && matches!(ty, SqlType::Numeric(_)) {
                SqlType::Float
            } else {
                ty
            };
            Expr::Function { name, args, ty }
        }
        Expr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => Expr::Like {
            expr: Box::new(fold_float_constants(*expr)),
            pattern: Box::new(fold_float_constants(*pattern)),
            negated,
            case_insensitive,
        },
        Expr::IsNull { expr, negated } => Expr::IsNull {
            expr: Box::new(fold_float_constants(*expr)),
            negated,
        },
        other => other,
    }
}

/// Unified type for `CASE` branches / `coalesce` arguments.
pub(super) fn unify_types(tys: &[SqlType]) -> Result<SqlType> {
    let mut acc = SqlType::Null;
    for &ty in tys {
        if acc == SqlType::Null {
            acc = ty;
        } else if ty == SqlType::Null || ty == acc {
            // keep acc
        } else if acc.is_numeric() && ty.is_numeric() {
            if (matches!(acc, SqlType::Numeric(_)) && matches!(ty, SqlType::Numeric(_)))
                || (matches!(acc, SqlType::Numeric(_)) && ty.is_integer())
                || (matches!(ty, SqlType::Numeric(_)) && acc.is_integer())
            {
                // PG: CASE/coalesce over numerics yields an
                // unconstrained numeric (typmods do not combine;
                // mixing a typmodded numeric with an integer type
                // also drops the typmod, e.g.
                // `coalesce(numeric(18,4), 0)` -> numeric, text `0`).
                acc = SqlType::Numeric(NUMERIC_UNCONSTRAINED);
            } else {
                // Widest numeric type wins (PG type resolution for
                // CASE/coalesce): Float > Numeric > Real > Long >
                // Int > Short.
                acc = numeric_widest(acc, ty);
            }
        } else if (acc == SqlType::Date && ty == SqlType::Timestamp)
            || (acc == SqlType::Timestamp && ty == SqlType::Date)
        {
            // PG promotes DATE + TIMESTAMP in CASE/coalesce to TIMESTAMP.
            acc = SqlType::Timestamp;
        } else if (acc == SqlType::TimestampTz
            && matches!(
                ty,
                SqlType::Timestamp | SqlType::Date | SqlType::TimestampTz
            ))
            || (ty == SqlType::TimestampTz && matches!(acc, SqlType::Timestamp | SqlType::Date))
        {
            // PG promotes a plain timestamp/date branch to TIMESTAMPTZ.
            acc = SqlType::TimestampTz;
        } else if is_textish(acc) && is_textish(ty) {
            acc = SqlType::Text;
        } else {
            return type_error(format!(
                "incompatible types {acc} and {ty} (CASE/coalesce branches must unify)"
            ));
        }
    }
    Ok(acc)
}

/// Widest of two numeric types (Float > Numeric > Real > Long >
/// Int > Short); non-numeric inputs are returned unchanged
/// (callers check first).
fn numeric_widest(a: SqlType, b: SqlType) -> SqlType {
    fn rank(t: SqlType) -> u8 {
        match t {
            SqlType::Short => 1,
            SqlType::Int => 2,
            SqlType::Long => 3,
            SqlType::Real => 4,
            SqlType::Numeric(_) => 5,
            SqlType::Float => 6,
            _ => 0,
        }
    }
    if rank(a) >= rank(b) {
        a
    } else {
        b
    }
}

/// Result type of an arithmetic binary operation.
pub(super) fn arith_result(op: BinaryOp, left: SqlType, right: SqlType) -> Result<SqlType> {
    if left == SqlType::Text || right == SqlType::Text {
        // `||` is handled by the caller; other arithmetic on text is not.
        if op != BinaryOp::StringConcat {
            return type_error(format!("operator {op:?} is not defined for text operands"));
        }
    }
    if left == SqlType::Interval || right == SqlType::Interval {
        // PostgreSQL interval arithmetic: interval +/- interval,
        // interval *// numeric, and calendar +/- interval keep the
        // calendar operand's type.
        let cal = |t: SqlType| {
            matches!(
                t,
                SqlType::Timestamp | SqlType::TimestampTz | SqlType::Date | SqlType::Time
            )
        };
        return match (op, left, right) {
            (BinaryOp::Plus | BinaryOp::Minus, SqlType::Interval, SqlType::Interval) => {
                Ok(SqlType::Interval)
            }
            (BinaryOp::Divide, SqlType::Interval, SqlType::Interval) => Ok(SqlType::Float),
            (BinaryOp::Multiply | BinaryOp::Divide, SqlType::Interval, r)
                if r.is_numeric() || r == SqlType::Null =>
            {
                Ok(SqlType::Interval)
            }
            (BinaryOp::Multiply, l, SqlType::Interval) if l.is_numeric() || l == SqlType::Null => {
                Ok(SqlType::Interval)
            }
            (BinaryOp::Plus, SqlType::Interval, r) if cal(r) || r == SqlType::Null => {
                // PostgreSQL: date + interval -> timestamp (the time
                // part is kept, not truncated to DATE).
                Ok(if r == SqlType::Null || r == SqlType::Date {
                    SqlType::Timestamp
                } else {
                    r
                })
            }
            (BinaryOp::Plus | BinaryOp::Minus, l, SqlType::Interval) if cal(l) => {
                Ok(if l == SqlType::Date {
                    SqlType::Timestamp
                } else {
                    l
                })
            }
            (BinaryOp::Plus, SqlType::Null, SqlType::Interval) => Ok(SqlType::Interval),
            (BinaryOp::Minus, SqlType::Interval, SqlType::Null) => Ok(SqlType::Interval),
            _ => Err(Error::UndefinedFunction(format!(
                "operator {op:?} is not defined for {left} and {right}"
            ))),
        };
    }
    if left == SqlType::TimestampTz || right == SqlType::TimestampTz {
        return match (op, left, right) {
            (BinaryOp::Minus, SqlType::TimestampTz, SqlType::TimestampTz)
            | (BinaryOp::Minus, SqlType::TimestampTz, SqlType::Timestamp)
            | (BinaryOp::Minus, SqlType::Timestamp, SqlType::TimestampTz) => Ok(SqlType::Interval),
            (BinaryOp::Plus, SqlType::TimestampTz, SqlType::Null)
            | (BinaryOp::Minus, SqlType::TimestampTz, SqlType::Null)
            | (BinaryOp::Plus, SqlType::Null, SqlType::TimestampTz)
            | (BinaryOp::Minus, SqlType::Null, SqlType::TimestampTz) => Ok(SqlType::TimestampTz),
            _ => Err(Error::UndefinedFunction(format!(
                "operator {op:?} is not defined for {left} and {right}"
            ))),
        };
    }
    if left == SqlType::Time || right == SqlType::Time {
        return match (op, left, right) {
            (BinaryOp::Minus, SqlType::Time, SqlType::Time) => Ok(SqlType::Interval),
            (BinaryOp::Plus, SqlType::Time, SqlType::Null)
            | (BinaryOp::Minus, SqlType::Time, SqlType::Null)
            | (BinaryOp::Plus, SqlType::Null, SqlType::Time)
            | (BinaryOp::Minus, SqlType::Null, SqlType::Time) => Ok(SqlType::Time),
            _ => Err(Error::UndefinedFunction(format!(
                "operator {op:?} is not defined for {left} and {right}"
            ))),
        };
    }
    if left == SqlType::Date || right == SqlType::Date {
        // PostgreSQL: `date + integer` / `integer + date` / `date - integer`
        // return date; `date - date` returns integer whole days. There is no
        // `date *`, `date /`, or `date + timestamp` operator — refuse those
        // with 42883 rather than answering with a wrong value/type.
        let whole_days = |t: SqlType| t.is_integer() || t == SqlType::Null;
        return match (op, left, right) {
            (BinaryOp::Plus, SqlType::Date, r) | (BinaryOp::Minus, SqlType::Date, r)
                if whole_days(r) =>
            {
                Ok(SqlType::Date)
            }
            (BinaryOp::Plus, l, SqlType::Date) if whole_days(l) => Ok(SqlType::Date),
            (BinaryOp::Minus, SqlType::Date, SqlType::Date) => Ok(SqlType::Int),
            (BinaryOp::Minus, SqlType::Null, SqlType::Date) => Ok(SqlType::Date),
            _ => Err(Error::UndefinedFunction(format!(
                "operator {op:?} is not defined for {left} and {right}"
            ))),
        };
    }
    if left == SqlType::Timestamp || right == SqlType::Timestamp {
        // PostgreSQL has no `timestamp + integer` / `timestamp - integer`
        // operator: the old engine silently added integer *nanoseconds*
        // (invisible at text precision). Refuse with 42883 instead. The
        // `timestamp +/- interval` case is folded to a nanosecond LONG by
        // `plan_op` before reaching here and stays supported.
        return match (op, left, right) {
            // PostgreSQL: `timestamp - timestamp` is an `interval`
            // (trunc-toward-zero days + same-sign time), as with
            // `timestamptz - timestamptz`.
            (BinaryOp::Minus, SqlType::Timestamp, SqlType::Timestamp) => Ok(SqlType::Interval),
            (BinaryOp::Plus, SqlType::Timestamp, SqlType::Null)
            | (BinaryOp::Minus, SqlType::Timestamp, SqlType::Null)
            | (BinaryOp::Plus, SqlType::Null, SqlType::Timestamp)
            | (BinaryOp::Minus, SqlType::Null, SqlType::Timestamp) => Ok(SqlType::Timestamp),
            _ => Err(Error::UndefinedFunction(format!(
                "operator {op:?} is not defined for {left} and {right}"
            ))),
        };
    }
    if (left.is_numeric() || left == SqlType::Null)
        && (right.is_numeric() || right == SqlType::Null)
    {
        // PG promotion (§8.3): any Float -> Float; else any Numeric
        // -> Numeric typmod-computed (but Numeric op Real resolves
        // to double precision, PG's preferred-type rule); else any
        // Real -> Real; else any Long -> Long; else Int (smallint
        // operands promote to integer, so `32767::smallint + 1`
        // does not overflow the result).
        return Ok(if left == SqlType::Float || right == SqlType::Float {
            SqlType::Float
        } else if matches!(left, SqlType::Numeric(_)) || matches!(right, SqlType::Numeric(_)) {
            if left == SqlType::Real || right == SqlType::Real {
                SqlType::Float
            } else {
                SqlType::Numeric(numeric_arith_typmod(op, left, right))
            }
        } else if left == SqlType::Real || right == SqlType::Real {
            SqlType::Real
        } else if left == SqlType::Long || right == SqlType::Long {
            SqlType::Long
        } else {
            SqlType::Int
        });
    }
    type_error(format!(
        "operator {op:?} requires numeric operands, got {left} and {right}"
    ))
}

/// Result typmod of a numeric arithmetic operation (§8.3, PG
/// rules): `+`/`-`: `s = max(s1,s2)`, `p = max(p1-s1, p2-s2)+s+1`;
/// `*`: `p = p1+p2+1`, `s = s1+s2`; `%`: `s = max(s1,s2)`,
/// `p = min(p1-s1, p2-s2)+s`. Division is unconstrained (D15: the
/// value scale comes from `select_div_scale` in `Decimal::div`).
/// Any unconstrained (or non-numeric) operand makes the result
/// unconstrained; out-of-range computed typmods also fall back to
/// unconstrained rather than erroring the expression.
fn numeric_arith_typmod(op: BinaryOp, a: SqlType, b: SqlType) -> i32 {
    if op == BinaryOp::Divide {
        return NUMERIC_UNCONSTRAINED;
    }
    let (Some(p1), Some(p2)) = (a.precision(), b.precision()) else {
        return NUMERIC_UNCONSTRAINED;
    };
    let (p1, s1) = (i32::from(p1), i32::from(a.scale()));
    let (p2, s2) = (i32::from(p2), i32::from(b.scale()));
    let (p, s) = match op {
        BinaryOp::Plus | BinaryOp::Minus => {
            let s = s1.max(s2);
            ((p1 - s1).max(p2 - s2) + s + 1, s)
        }
        BinaryOp::Multiply => (p1 + p2 + 1, s1 + s2),
        BinaryOp::Modulo => {
            let s = s1.max(s2);
            ((p1 - s1).min(p2 - s2) + s, s)
        }
        _ => return NUMERIC_UNCONSTRAINED,
    };
    if (1..=1000).contains(&p) && (-1000..=1000).contains(&s) {
        encode_numeric_typmod(p as u16, s as i16)
    } else {
        NUMERIC_UNCONSTRAINED
    }
}

pub(super) fn require_bool(ty: SqlType, context: &str) -> Result<()> {
    if ty == SqlType::Bool || ty == SqlType::Null {
        Ok(())
    } else {
        type_error(format!("{context} requires a boolean operand, got {ty}"))
    }
}

pub(super) fn require_numeric(ty: SqlType, context: &str) -> Result<()> {
    if ty.is_numeric() || ty == SqlType::Null {
        Ok(())
    } else {
        type_error(format!("{context} requires a numeric argument, got {ty}"))
    }
}

pub(super) fn numeric_result_ty(ty: SqlType) -> SqlType {
    // `sum` result type (PG, §11.4): smallint/integer sum to bigint
    // (so sums do not overflow at the argument width); bigint sums
    // to numeric; real sums to real; double keeps its type; numeric
    // keeps its typmod (display scale = argument scale; the sum
    // itself is not precision-checked, per PG). NULL-typed
    // arguments keep Long (values stay NULL either way).
    match ty {
        SqlType::Short | SqlType::Int | SqlType::Null => SqlType::Long,
        SqlType::Long => SqlType::Numeric(NUMERIC_UNCONSTRAINED),
        SqlType::Real => SqlType::Real,
        SqlType::Float => SqlType::Float,
        other => other,
    }
}

/// `avg` result type (PG, §11.4): integer-family and numeric inputs
/// average to (unconstrained) numeric — exact decimal division;
/// real/double inputs average to double precision.
pub(super) fn avg_result_ty(ty: SqlType) -> SqlType {
    match ty {
        SqlType::Short | SqlType::Int | SqlType::Long | SqlType::Numeric(_) | SqlType::Null => {
            SqlType::Numeric(NUMERIC_UNCONSTRAINED)
        }
        SqlType::Real | SqlType::Float => SqlType::Float,
        other => other,
    }
}

pub(super) fn number_literal(text: &str) -> Result<Value> {
    let text = text.trim();
    // N5 / decision D4 (design §8.2): PostgreSQL presumes a numeric
    // constant with a decimal point and/or an exponent to be type
    // `numeric` (OID 1700), not float8. It also promotes an integer
    // literal that does not fit in int8 to `numeric`. `Decimal::parse`
    // accepts exactly this lexical form (including PG16 digit
    // underscores and specials), so use it for both cases and keep
    // the historical behaviour only for ordinary int8 literals.
    let parse_decimal = || {
        Decimal::parse(text)
            .map(Value::Numeric)
            .map_err(|_| Error::TypeError(format!("invalid numeric literal: {text:?}")))
    };
    if text.contains('.') || text.contains('e') || text.contains('E') {
        return parse_decimal();
    }
    match text.parse::<i64>() {
        Ok(v) => Ok(Value::Long(v)),
        Err(_) => parse_decimal(),
    }
}

/// Fold an aggregate `FILTER (WHERE p)` into an aggregate argument:
/// `arg` becomes `CASE WHEN p THEN arg END` (implicit ELSE NULL), so
/// rows the filter rejects (FALSE or NULL) contribute a NULL input,
/// which every aggregate that goes through this rewrite skips —
/// exactly PostgreSQL's FILTER semantics. `count(*)` filters use the
/// literal `1` as the argument (see [`filter_count_arg`]).
pub(super) fn wrap_filter_arg(filter: &Option<Expr>, arg: Expr) -> Expr {
    match filter {
        None => arg,
        Some(cond) => {
            let ty = arg.ty();
            Expr::Case {
                operand: None,
                whens: vec![(cond.clone(), arg)],
                else_result: Some(Box::new(Expr::Literal(Value::Null))),
                ty,
            }
        }
    }
}

/// The filtered argument for `count(*) FILTER (WHERE p)`: counts the
/// non-NULL `1` s, i.e. exactly the rows passing the filter.
pub(super) fn filter_count_arg(filter: &Option<Expr>) -> Expr {
    wrap_filter_arg(filter, Expr::Literal(Value::Long(1)))
}
