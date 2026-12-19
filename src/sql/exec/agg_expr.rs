//! Streaming typed arithmetic over aggregate arguments.
//!
//! `SUM(price*size)` used to evaluate the whole `price*size` expression into
//! a full-length `Vector::FloatVec` before the sum kernel read it back. This
//! module compiles the small arithmetic trees the planner produces for
//! aggregate arguments (`+ - * / unary -` over double/real/integer/fixed
//! numeric columns and constants) into a tree of typed, zero-copy column
//! views, and folds the per-row value straight into the accumulator. There
//! is no per-row `Value` and no full-length temporary column.
//!
//! The evaluator mirrors `super::expr::typed_arith` / `eval_binary` and
//! `apply_binary_scalar` exactly (NULL propagation, checked integer ops and
//! division-by-zero, IEEE floats with NaN -> NULL, f32 rounding for REAL,
//! exact `Decimal` scale rules and typmod application). Differential tests
//! in `tests/expr_agg_differential.rs` compare its output against the
//! unchanged generic path on the same data.

use super::super::compensated::CompensatedSum;
use super::super::expr::{cmp_f64_const_hit, AggFunc, BinaryOp, ChunkView, Expr, UnaryOp, Vector};
use super::super::plan::AggregateDef;
use super::super::value::{date_add_days, date_diff_days, SqlType, Value};
use super::{
    acc_at, gid_at, internal_err, kept, kern_sum_long, kern_sum_num_cand, num_minmax_push_cand,
    Acc, MaskPred, NumCand,
};
use crate::decimal::Decimal;
use crate::error::{Error, Result};
use crate::types::{
    numeric_precision, INT_NULL, LONG_NULL, NUMERIC16_NULL, NUMERIC8_NULL, SHORT_NULL,
};

// ---------------------------------------------------------------------------
// Per-row value (no `Value` allocation; Decimal is owned only on the exact
// numeric path, which is not the performance-critical one).
// ---------------------------------------------------------------------------

#[derive(Clone)]
enum Val {
    Long(i64),
    Float(f64),
    Dec(Decimal),
    Timestamp(i64),
}

// ---------------------------------------------------------------------------
// Typed leaf views
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
enum Leaf<'a> {
    F64(&'a [f64]),
    Real(&'a [f32]),
    Long(&'a [i64]),
    Timestamp(&'a [i64]),
    Int(&'a [i32]),
    Short(&'a [i16]),
    Num8(&'a [i64], i32),
    Num16(&'a [i128], i32),
}

#[inline(always)]
fn leaf_at(leaf: Leaf<'_>, i: usize) -> Option<Val> {
    match leaf {
        Leaf::F64(s) => match s.get(i) {
            // Only the canonical quiet-NaN bits are the NULL sentinel;
            // an escaped-payload NaN is a genuine computed value.
            Some(v) if v.to_bits() != crate::types::FLOAT_NULL_BITS => Some(Val::Float(*v)),
            _ => None,
        },
        Leaf::Real(s) => match s.get(i) {
            Some(v) if !v.is_nan() => Some(Val::Float(f64::from(*v))),
            _ => None,
        },
        Leaf::Long(s) => match s.get(i) {
            Some(v) if *v != LONG_NULL => Some(Val::Long(*v)),
            _ => None,
        },
        Leaf::Timestamp(s) => match s.get(i) {
            Some(v) if *v != crate::types::TIMESTAMP_NULL => Some(Val::Timestamp(*v)),
            _ => None,
        },
        Leaf::Int(s) => match s.get(i) {
            Some(v) if *v != INT_NULL => Some(Val::Long(i64::from(*v))),
            _ => None,
        },
        Leaf::Short(s) => match s.get(i) {
            Some(v) if *v != SHORT_NULL => Some(Val::Long(i64::from(*v))),
            _ => None,
        },
        Leaf::Num8(s, scale) => match s.get(i) {
            Some(v) if *v != NUMERIC8_NULL => Some(Val::Dec(Decimal::from_coeff8(*v, scale))),
            _ => None,
        },
        Leaf::Num16(s, scale) => match s.get(i) {
            Some(v) if *v != NUMERIC16_NULL => Some(Val::Dec(Decimal::from_coeff16(*v, scale))),
            _ => None,
        },
    }
}

// ---------------------------------------------------------------------------
// Compiled expression tree
// ---------------------------------------------------------------------------

#[derive(Clone)]
enum Node<'a> {
    Col(Leaf<'a>),
    Const(Val),
    NullConst,
    Unary {
        op: UnaryOp,
        arg: Box<Node<'a>>,
        ty: SqlType,
    },
    Binary {
        op: BinaryOp,
        left: Box<Node<'a>>,
        right: Box<Node<'a>>,
        left_ty: SqlType,
        right_ty: SqlType,
        ty: SqlType,
    },
}

/// A compiled arithmetic argument with its planned result type.
#[derive(Clone)]
pub(crate) struct Compiled<'a> {
    root: Node<'a>,
    ty: SqlType,
}

impl Compiled<'_> {
    #[inline(always)]
    fn eval(&self, i: usize) -> Result<Option<Val>> {
        self.root.eval(i)
    }

    /// Whether evaluating a row can fail (checked integer op, numeric
    /// decimal op, or timestamp op). Used to decide whether a filtered fast
    /// path must pre-evaluate rejected rows to match the generic path's
    /// whole-chunk materialisation error behaviour.
    fn can_error(&self) -> bool {
        self.root.can_error()
    }
}

/// Static shape check used by `agg_mode` (no chunk available). Deliberately
/// permissive: `compile` declines anything it cannot build and the caller
/// falls back to `eval_expr`.
pub(crate) fn shape_ok(e: &Expr) -> bool {
    match e {
        Expr::Column { ty, .. } => matches!(
            ty,
            SqlType::Float
                | SqlType::Real
                | SqlType::Long
                | SqlType::Int
                | SqlType::Short
                | SqlType::Timestamp
                | SqlType::Numeric(_)
        ),
        Expr::Literal(v) => matches!(
            v,
            Value::Null
                | Value::Long(_)
                | Value::Float(_)
                | Value::Timestamp(_)
                | Value::Numeric(_)
        ),
        Expr::Unary { op, expr, ty } => {
            matches!(op, UnaryOp::Minus | UnaryOp::Plus) && numeric_ish(*ty) && shape_ok(expr)
        }
        Expr::Binary {
            op,
            left,
            right,
            ty,
            ..
        } => {
            // The result type must be one `compile` can build, as
            // for Unary above: INTERVAL results (e.g. TIMESTAMP -
            // TIMESTAMP) have no typed-slice vector form, so the
            // aggregate must stay on the generic eval_expr path
            // instead of being admitted here and dropped as NULL.
            matches!(
                op,
                BinaryOp::Plus
                    | BinaryOp::Minus
                    | BinaryOp::Multiply
                    | BinaryOp::Divide
                    | BinaryOp::Modulo
            ) && numeric_ish(*ty)
                && shape_ok(left)
                && shape_ok(right)
        }
        _ => false,
    }
}

fn numeric_ish(ty: SqlType) -> bool {
    matches!(
        ty,
        SqlType::Float
            | SqlType::Real
            | SqlType::Long
            | SqlType::Int
            | SqlType::Short
            | SqlType::Timestamp
            | SqlType::Numeric(_)
    )
}

/// Compile `e` into typed column views over `chunk`. Returns `Ok(None)` for
/// a shape the streaming evaluator does not support (the caller then uses
/// the ordinary `eval_expr` path).
pub(crate) fn compile<'a>(e: &Expr, chunk: &ChunkView<'a>) -> Result<Option<Compiled<'a>>> {
    fn node<'a>(e: &Expr, chunk: &ChunkView<'a>) -> Result<Option<Node<'a>>> {
        Ok(match e {
            Expr::Literal(v) => match v {
                Value::Null => Some(Node::NullConst),
                Value::Long(x) => Some(Node::Const(Val::Long(*x))),
                Value::Float(f) => Some(Node::Const(Val::Float(*f))),
                Value::Timestamp(x) => Some(Node::Const(Val::Timestamp(*x))),
                Value::Numeric(d) => Some(Node::Const(Val::Dec(d.clone()))),
                _ => None,
            },
            Expr::Column { idx, .. } => {
                let vec = chunk.column_vector(*idx)?;
                let leaf = match &vec {
                    Vector::FloatSlice(s) => Leaf::F64(s),
                    Vector::RealSlice(s) => Leaf::Real(s),
                    Vector::LongSlice(s) => Leaf::Long(s),
                    Vector::TimestampSlice(s) => Leaf::Timestamp(s),
                    Vector::IntSlice(s) => Leaf::Int(s),
                    Vector::ShortSlice(s) => Leaf::Short(s),
                    Vector::Numeric8Slice { coeff, scale } => Leaf::Num8(coeff, *scale),
                    Vector::Numeric16Slice { coeff, scale } => Leaf::Num16(coeff, *scale),
                    _ => return Ok(None),
                };
                Some(Node::Col(leaf))
            }
            Expr::Unary { op, expr, ty } => {
                if !matches!(op, UnaryOp::Minus | UnaryOp::Plus) || !numeric_ish(*ty) {
                    return Ok(None);
                }
                node(expr, chunk)?.map(|arg| Node::Unary {
                    op: *op,
                    arg: Box::new(arg),
                    ty: *ty,
                })
            }
            Expr::Binary {
                op,
                left,
                right,
                ty,
            } => {
                if !matches!(
                    op,
                    BinaryOp::Plus
                        | BinaryOp::Minus
                        | BinaryOp::Multiply
                        | BinaryOp::Divide
                        | BinaryOp::Modulo
                ) || !numeric_ish(*ty)
                {
                    return Ok(None);
                }
                let (Some(l), Some(r)) = (node(left, chunk)?, node(right, chunk)?) else {
                    return Ok(None);
                };
                Some(Node::Binary {
                    op: *op,
                    left: Box::new(l),
                    right: Box::new(r),
                    left_ty: left.ty(),
                    right_ty: right.ty(),
                    ty: *ty,
                })
            }
            _ => None,
        })
    }
    let ty = e.ty();
    Ok(node(e, chunk)?.map(|root| Compiled { root, ty }))
}

// ---------------------------------------------------------------------------
// Per-row evaluation (mirrors typed_arith / apply_binary_scalar)
// ---------------------------------------------------------------------------

impl Node<'_> {
    fn can_error(&self) -> bool {
        match self {
            Node::Col(_) | Node::Const(_) | Node::NullConst => false,
            Node::Unary { op, arg, ty } => {
                *op == UnaryOp::Not
                    || matches!(
                        ty,
                        SqlType::Short | SqlType::Int | SqlType::Long | SqlType::Timestamp
                    )
                    || arg.can_error()
            }
            // Every binary arithmetic node can fail: checked
            // integer/decimal ops directly, and float/real ops via
            // division-by-zero (22012) and finite-input overflow to
            // ±Inf (22003) under PostgreSQL semantics.
            Node::Binary { .. } => true,
        }
    }

    #[inline]
    fn eval(&self, i: usize) -> Result<Option<Val>> {
        match self {
            Node::Col(leaf) => Ok(leaf_at(*leaf, i)),
            Node::NullConst => Ok(None),
            Node::Const(v) => Ok(Some(v.clone())),
            Node::Unary { op, arg, ty } => {
                let Some(v) = arg.eval(i)? else {
                    return Ok(None);
                };
                unary(*op, v, *ty)
            }
            Node::Binary {
                op,
                left,
                right,
                left_ty,
                right_ty,
                ty,
            } => {
                let (Some(a), Some(b)) = (left.eval(i)?, right.eval(i)?) else {
                    return Ok(None);
                };
                binary(*op, a, b, *left_ty, *right_ty, *ty)
            }
        }
    }
}

#[inline]
fn unary(op: UnaryOp, v: Val, ty: SqlType) -> Result<Option<Val>> {
    Ok(Some(match op {
        UnaryOp::Not => return Err(Error::TypeError("NOT over arithmetic expression".into())),
        UnaryOp::Plus => match v {
            Val::Long(x) => Val::Long(x),
            Val::Float(f) => Val::Float(f),
            Val::Dec(d) => Val::Dec(d),
            Val::Timestamp(x) => Val::Timestamp(x),
        },
        UnaryOp::Minus => match v {
            Val::Long(x) => {
                let n = x.checked_neg().ok_or_else(|| {
                    Error::Overflow("negation of the minimum long overflowed".into())
                })?;
                match ty {
                    SqlType::Short => Val::Long(i64::from(crate::types::checked_short(n)?)),
                    SqlType::Int => Val::Long(i64::from(crate::types::checked_int(n)?)),
                    _ => Val::Long(n),
                }
            }
            Val::Float(f) => {
                // Computed NaN stays a genuine value (H7).
                Val::Float(if ty == SqlType::Real {
                    f64::from((-f) as f32)
                } else {
                    -f
                })
            }
            Val::Dec(d) => Val::Dec(d.negated()),
            Val::Timestamp(_) => return Err(Error::TypeError("cannot negate a timestamp".into())),
        },
    }))
}

#[inline]
fn as_f64(v: Val, _src: SqlType) -> Option<f64> {
    match v {
        Val::Long(x) => Some(x as f64),
        Val::Float(f) => Some(f),
        Val::Dec(d) => Some(d.to_f64()),
        Val::Timestamp(_) => None,
    }
}

#[inline]
fn as_i64(v: Val) -> Option<i64> {
    match v {
        Val::Long(x) => Some(x),
        _ => None,
    }
}

#[inline]
fn as_dec(v: Val) -> Result<Decimal> {
    match v {
        Val::Long(x) => Ok(Decimal::from_i64(x)),
        Val::Float(f) => Ok(Decimal::from_f64(f)),
        Val::Dec(d) => Ok(d),
        Val::Timestamp(_) => Err(Error::TypeError("expected a numeric operand".into())),
    }
}

#[inline]
fn arith(op: BinaryOp, a: f64, b: f64) -> Option<f64> {
    Some(match op {
        BinaryOp::Plus => a + b,
        BinaryOp::Minus => a - b,
        BinaryOp::Multiply => a * b,
        BinaryOp::Divide => a / b,
        BinaryOp::Modulo => a % b,
        _ => return None,
    })
}

#[inline]
fn int_arith(op: BinaryOp, a: i64, b: i64) -> Result<i64> {
    let v = match op {
        BinaryOp::Plus => a.checked_add(b),
        BinaryOp::Minus => a.checked_sub(b),
        BinaryOp::Multiply => a.checked_mul(b),
        BinaryOp::Divide => {
            if b == 0 {
                return Err(Error::DivisionByZero);
            }
            a.checked_div(b)
        }
        BinaryOp::Modulo => {
            if b == 0 {
                return Err(Error::DivisionByZero);
            }
            a.checked_rem(b)
        }
        _ => return Err(Error::TypeError("non-arithmetic operator".into())),
    };
    v.ok_or_else(|| Error::Overflow("integer arithmetic overflowed".into()))
}

#[inline]
fn dec_arith(op: BinaryOp, a: &Decimal, b: &Decimal) -> Result<Decimal> {
    match op {
        BinaryOp::Plus => a.add(b),
        BinaryOp::Minus => a.sub(b),
        BinaryOp::Multiply => a.mul(b),
        BinaryOp::Divide => a.div(b),
        BinaryOp::Modulo => a.rem(b),
        _ => Err(Error::TypeError("non-arithmetic operator".into())),
    }
}

#[inline]
fn binary(
    op: BinaryOp,
    a: Val,
    b: Val,
    left_ty: SqlType,
    right_ty: SqlType,
    ty: SqlType,
) -> Result<Option<Val>> {
    // Date arithmetic (dates are midnight-nanosecond timestamp scalars).
    if left_ty == SqlType::Date || right_ty == SqlType::Date || ty == SqlType::Date {
        if left_ty == SqlType::Date && right_ty == SqlType::Date && op == BinaryOp::Minus {
            let x = match a {
                Val::Timestamp(v) => v,
                _ => return Err(Error::TypeError("expected a date".into())),
            };
            let y = match b {
                Val::Timestamp(v) => v,
                _ => return Err(Error::TypeError("expected a date".into())),
            };
            return date_diff_days(x, y).map(|d| Some(Val::Long(d)));
        }
        if matches!(op, BinaryOp::Plus | BinaryOp::Minus) {
            let date_on_left = left_ty == SqlType::Date;
            let (base, days) = match (a, b) {
                (Val::Timestamp(x), Val::Long(y)) if date_on_left => (x, y),
                (Val::Long(x), Val::Timestamp(y)) if !date_on_left => (y, x),
                _ => {
                    return Err(Error::UndefinedFunction(format!(
                        "operator {op:?} is not defined for {left_ty} and {right_ty}"
                    )))
                }
            };
            let days = if date_on_left && op == BinaryOp::Minus {
                days.checked_neg()
                    .ok_or_else(|| Error::Overflow("date arithmetic overflowed".into()))?
            } else {
                days
            };
            return date_add_days(base, days).map(|v| Some(Val::Timestamp(v)));
        }
        return Err(Error::UndefinedFunction(format!(
            "operator {op:?} is not defined for {left_ty} and {right_ty}"
        )));
    }
    // Timestamp arithmetic (ts +/- integer; ts - ts -> long nanoseconds).
    if ty == SqlType::Timestamp || (left_ty == SqlType::Timestamp && right_ty == SqlType::Timestamp)
    {
        if left_ty == SqlType::Timestamp && right_ty == SqlType::Timestamp && op == BinaryOp::Minus
        {
            let x = match a {
                Val::Timestamp(v) => v,
                _ => return Err(Error::TypeError("expected a timestamp".into())),
            };
            let y = match b {
                Val::Timestamp(v) => v,
                _ => return Err(Error::TypeError("expected a timestamp".into())),
            };
            return x
                .checked_sub(y)
                .map(|v| Some(Val::Long(v)))
                .ok_or_else(|| Error::Overflow("timestamp difference overflowed".into()));
        }
        let (x, y, plus) = match (a, b) {
            (Val::Timestamp(x), Val::Long(y)) => (x, y, op == BinaryOp::Plus),
            (Val::Long(x), Val::Timestamp(y)) => (x, y, op == BinaryOp::Plus),
            _ => {
                return Err(Error::TypeError(
                    "operator not defined for timestamp operands".into(),
                ))
            }
        };
        if op != BinaryOp::Plus && op != BinaryOp::Minus {
            return Err(Error::TypeError(
                "operator not defined for timestamp operands".into(),
            ));
        }
        let v = if plus {
            x.checked_add(y)
        } else {
            x.checked_sub(y)
        };
        return v
            .filter(|v| *v != crate::types::TIMESTAMP_NULL)
            .map(|v| Some(Val::Timestamp(v)))
            .ok_or_else(|| Error::Overflow("timestamp arithmetic overflowed".into()));
    }
    if let SqlType::Numeric(tm) = ty {
        let a = as_dec(a)?;
        let b = as_dec(b)?;
        let out = dec_arith(op, &a, &b)?;
        return Ok(Some(Val::Dec(out.apply_precision_scale(
            crate::types::numeric_precision(tm),
            crate::types::numeric_scale(tm),
        )?)));
    }
    if ty == SqlType::Real {
        let a = as_f64(a, left_ty)
            .ok_or_else(|| Error::TypeError("expected a numeric operand".into()))?;
        let b = as_f64(b, right_ty)
            .ok_or_else(|| Error::TypeError("expected a numeric operand".into()))?;
        if matches!(op, BinaryOp::Divide | BinaryOp::Modulo) {
            crate::sql::expr::check_float_divisor(a, b)?;
        }
        let out =
            arith(op, a, b).ok_or_else(|| Error::TypeError("non-arithmetic operator".into()))?;
        let out32 = out as f32;
        if a.is_finite() && b.is_finite() && out32.is_infinite() {
            return Err(Error::Overflow("value out of range: overflow".into()));
        }
        return Ok(Some(Val::Float(f64::from(out32))));
    }
    if ty == SqlType::Float {
        let a = as_f64(a, left_ty)
            .ok_or_else(|| Error::TypeError("expected a numeric operand".into()))?;
        let b = as_f64(b, right_ty)
            .ok_or_else(|| Error::TypeError("expected a numeric operand".into()))?;
        if matches!(op, BinaryOp::Divide | BinaryOp::Modulo) {
            crate::sql::expr::check_float_divisor(a, b)?;
        }
        let out =
            arith(op, a, b).ok_or_else(|| Error::TypeError("non-arithmetic operator".into()))?;
        let out = crate::sql::expr::check_float_overflow(out, a, b)?;
        return Ok(Some(Val::Float(out)));
    }
    // Integer arithmetic.
    let a = as_i64(a).ok_or_else(|| Error::TypeError("expected a long operand".into()))?;
    let b = as_i64(b).ok_or_else(|| Error::TypeError("expected a long operand".into()))?;
    let v = int_arith(op, a, b)?;
    let v = match ty {
        SqlType::Short => i64::from(crate::types::checked_short(v)?),
        SqlType::Int => i64::from(crate::types::checked_int(v)?),
        _ => v,
    };
    Ok(Some(Val::Long(v)))
}

// ---------------------------------------------------------------------------
// Integer column x decimal constant fast path
// ---------------------------------------------------------------------------
//
// `sum(qty * 1.0)` has an unconstrained-numeric result typmod (the
// literal carries no precision), so it used to stay on the generic
// path: one `Decimal` multiplication (plus a materialised per-row
// vector) per row.  The product of an integer value and a fixed
// decimal constant is exactly `coeff * value` at the constant's
// scale, so the typed kernels can consume `NumCand::Coeff` directly
// with no per-row `Decimal` construction.  A product that overflows
// i128 falls back to the ordinary exact `Decimal::mul` for that row,
// and every other shape keeps the expression evaluator below.

/// Static (chunk-free) shape check for `int_col * <decimal literal>`
/// (either operand order) with an unconstrained numeric result.
pub(crate) fn int_dec_const_shape(e: &Expr) -> bool {
    let SqlType::Numeric(tm) = e.ty() else {
        return false;
    };
    if numeric_precision(tm).is_some() {
        return false;
    }
    let Expr::Binary {
        op: BinaryOp::Multiply,
        left,
        right,
        ..
    } = e
    else {
        return false;
    };
    let int_col = |x: &Expr| match x {
        Expr::Column { ty, .. } => matches!(ty, SqlType::Long | SqlType::Int | SqlType::Short),
        _ => false,
    };
    let dec_lit = |x: &Expr| match x {
        Expr::Literal(Value::Numeric(d)) => !d.is_special() && d.coeff_i128().is_some(),
        _ => false,
    };
    (int_col(left) && dec_lit(right)) || (dec_lit(left) && int_col(right))
}

fn int_leaf_at(leaf: Leaf<'_>, i: usize) -> Option<i64> {
    match leaf_at(leaf, i) {
        Some(Val::Long(x)) => Some(x),
        _ => None,
    }
}

/// Recognise `int_leaf * dec_const` (either order) on a compiled tree
/// whose result is an unconstrained numeric.  Returns the leaf, the
/// constant's coefficient/scale and the constant itself (for the
/// overflow fallback).
fn int_dec_const_parts<'a>(
    root: &'a Node<'a>,
    ty: SqlType,
) -> Option<(Leaf<'a>, i128, i32, Decimal)> {
    let SqlType::Numeric(tm) = ty else {
        return None;
    };
    if numeric_precision(tm).is_some() {
        return None;
    }
    let Node::Binary {
        op: BinaryOp::Multiply,
        left,
        right,
        ..
    } = root
    else {
        return None;
    };
    let parts = |leaf_node: &'a Node<'a>, const_node: &'a Node<'a>| {
        let Node::Col(leaf) = leaf_node else {
            return None;
        };
        if !matches!(leaf, Leaf::Long(_) | Leaf::Int(_) | Leaf::Short(_)) {
            return None;
        }
        let Node::Const(Val::Dec(d)) = const_node else {
            return None;
        };
        if d.is_special() {
            return None;
        }
        let coeff = d.coeff_i128()?;
        Some((*leaf, coeff, d.scale(), d.clone()))
    };
    parts(left, right).or_else(|| parts(right, left))
}

#[allow(clippy::too_many_arguments)]
fn apply_int_dec_const(
    compiled: &Compiled<'_>,
    def: &AggregateDef,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Option<Result<()>> {
    let (leaf, coeff, scale, dec_const) = int_dec_const_parts(&compiled.root, compiled.ty)?;
    let cand = |i: usize| -> Option<Result<NumCand>> {
        let x = int_leaf_at(leaf, i)?;
        Some(match i128::from(x).checked_mul(coeff) {
            Some(c) => Ok(NumCand::Coeff(c, scale)),
            // Exact fallback for the (rare) i128-overflowing product:
            // identical to what the generic evaluator computes.
            None => Decimal::from_i64(x).mul(&dec_const).map(NumCand::Dec),
        })
    };
    Some(match def.func {
        AggFunc::Sum | AggFunc::Avg => kern_sum_num_cand(cand, accs, di, stride, gids, mask, len),
        AggFunc::Min | AggFunc::Max => {
            let mut res = Ok(());
            for i in 0..len {
                if !kept(mask, i) {
                    continue;
                }
                let Some(c) = cand(i) else { continue };
                let c = match c {
                    Ok(c) => c,
                    Err(e) => {
                        res = Err(e);
                        break;
                    }
                };
                match acc_at(accs, gid_at(gids, i) * stride + di) {
                    Ok(Acc::MinMaxNum {
                        scale: s,
                        locked,
                        best,
                        is_max,
                    }) => {
                        if let Err(e) = num_minmax_push_cand(s, locked, best, *is_max, &c) {
                            res = Err(e);
                            break;
                        }
                    }
                    Ok(_) => {
                        res = Err(internal_err(
                            "expression numeric min/max accumulator mismatch",
                        ));
                        break;
                    }
                    Err(e) => {
                        res = Err(e);
                        break;
                    }
                }
            }
            res
        }
        AggFunc::Count => {
            let mut res = Ok(());
            for i in 0..len {
                if !kept(mask, i) || int_leaf_at(leaf, i).is_none() {
                    continue;
                }
                match acc_at(accs, gid_at(gids, i) * stride + di) {
                    Ok(Acc::Count(n)) => *n += 1,
                    Ok(_) => {
                        res = Err(internal_err("expression count accumulator mismatch"));
                        break;
                    }
                    Err(e) => {
                        res = Err(e);
                        break;
                    }
                }
            }
            res
        }
        _ => return None,
    })
}

// ---------------------------------------------------------------------------
// Aggregate kernels (fold the compiled expression straight into `Acc`)
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
fn minmax_loop_f(
    c: &Compiled<'_>,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        let Some(v) = c.eval(i)? else {
            continue;
        };
        let Some(v) = as_f64(v, c.ty) else {
            continue;
        };
        match acc_at(accs, gid_at(gids, i) * stride + di)? {
            Acc::MinMaxF(best, is_max) => {
                // PG ordering: NaN is the greatest float, so a computed
                // NaN wins MAX and never wins MIN over a finite best.
                if best.is_none()
                    || (if *is_max {
                        crate::sql::expr::cmp_f64_pg(v, best.unwrap())
                            == std::cmp::Ordering::Greater
                    } else {
                        crate::sql::expr::cmp_f64_pg(v, best.unwrap()) == std::cmp::Ordering::Less
                    })
                {
                    *best = Some(v);
                }
            }
            _ => return Err(internal_err("expression min/max accumulator mismatch")),
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn minmax_loop_i(
    c: &Compiled<'_>,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        let Some(v) = c.eval(i)? else {
            continue;
        };
        let Some(v) = as_i64(v) else {
            continue;
        };
        match acc_at(accs, gid_at(gids, i) * stride + di)? {
            Acc::MinMaxI(best, is_max) | Acc::MinMaxTS(best, is_max) => {
                if best.is_none()
                    || (if *is_max {
                        v > best.unwrap()
                    } else {
                        v < best.unwrap()
                    })
                {
                    *best = Some(v);
                }
            }
            _ => return Err(internal_err("expression min/max accumulator mismatch")),
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn minmax_loop_num(
    c: &Compiled<'_>,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        let Some(v) = c.eval(i)? else {
            continue;
        };
        let cand = NumCand::Dec(as_dec(v)?);
        match acc_at(accs, gid_at(gids, i) * stride + di)? {
            Acc::MinMaxNum {
                scale,
                locked,
                best,
                is_max,
            } => num_minmax_push_cand(scale, locked, best, *is_max, &cand)?,
            _ => {
                return Err(internal_err(
                    "expression numeric min/max accumulator mismatch",
                ))
            }
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn count_loop(
    c: &Compiled<'_>,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    for i in 0..len {
        if !kept(mask, i) || c.eval(i)?.is_none() {
            continue;
        }
        match acc_at(accs, gid_at(gids, i) * stride + di)? {
            Acc::Count(n) => *n += 1,
            _ => return Err(internal_err("expression count accumulator mismatch")),
        }
    }
    Ok(())
}

// --- Float sum/avg fallback ------------------------------------------------

/// Sum/avg a float-domain compiled expression with the *exact* reduction
/// order the generic path uses for the `FloatVec` its `eval_expr` would
/// materialise (`kern_sum_float_opt` in `exec.rs`): four independent lanes
/// for an ungrouped/unmasked scan, a single accumulator when a filter or
/// grouping is present. Any divergence here is observable as a ULP-level
/// mismatch against the identity-CAST differential tests, so this must stay
/// in lockstep with that kernel.
///
/// Rows the mask rejects are not evaluated: a checked sub-expression
/// (integer overflow, division by zero) on a filtered-out row must not
/// fail the query (review F-5-1; the generic path defers identically).
#[allow(clippy::too_many_arguments)]
fn sum_float_expr(
    compiled: &Compiled<'_>,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    let val = |i: usize| -> Result<Option<f64>> {
        match compiled.eval(i)? {
            // Storage NaNs already became None in the loaders; a
            // computed NaN is a genuine sum input (H7).
            Some(v) => Ok(as_f64(v, compiled.ty)),
            None => Ok(None),
        }
    };
    let store = |accs: &mut [Acc], slot: usize, v: CompensatedSum, n: u64| -> Result<()> {
        match acc_at(accs, slot)? {
            Acc::SumFloat(s, c) | Acc::AvgFloat(s, c) => {
                s.merge(v);
                *c += n;
                Ok(())
            }
            _ => Err(internal_err("float expression sum accumulator mismatch")),
        }
    };

    if gids.is_none() && mask.is_all() {
        let (mut s0, mut s1, mut s2, mut s3) = (
            CompensatedSum::default(),
            CompensatedSum::default(),
            CompensatedSum::default(),
            CompensatedSum::default(),
        );
        let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
        let mut i = 0usize;
        while i + 4 <= len {
            if let Some(v) = val(i)? {
                s0.push(v);
                n0 += 1;
            }
            if let Some(v) = val(i + 1)? {
                s1.push(v);
                n1 += 1;
            }
            if let Some(v) = val(i + 2)? {
                s2.push(v);
                n2 += 1;
            }
            if let Some(v) = val(i + 3)? {
                s3.push(v);
                n3 += 1;
            }
            i += 4;
        }
        while i < len {
            if let Some(v) = val(i)? {
                s0.push(v);
                n0 += 1;
            }
            i += 1;
        }
        s0.merge(s1);
        s0.merge(s2);
        s0.merge(s3);
        return store(accs, di, s0, n0 + n1 + n2 + n3);
    }

    if gids.is_none() && !mask.is_all() {
        // Filtered ungrouped: local accumulator, +0.0 for rejected rows,
        // exactly like the generic filtered slice/opt kernels. Rejected
        // rows are not evaluated at all, so a division by zero (or
        // overflow) in a filtered-out row does not fail the query —
        // PostgreSQL only evaluates rows that reach the aggregate
        // (review F-5-1).
        let mut sum = CompensatedSum::default();
        let mut count: u64 = 0;
        for i in 0..len {
            if !mask.test(i) {
                sum.push(0.0);
                continue;
            }
            let v = val(i)?;
            let valid = v.is_some();
            sum.push(if valid { v.unwrap_or(0.0) } else { 0.0 });
            count += u64::from(valid);
        }
        return store(accs, di, sum, count);
    }

    // Grouped: row order into the group's accumulator. Only rows the
    // mask keeps are evaluated (see above).
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        let v = val(i)?;
        if let Some(v) = v {
            let mut one = CompensatedSum::default();
            one.push(v);
            store(accs, gid_at(gids, i) * stride + di, one, 1)?;
        }
    }
    Ok(())
}

// --- f64 pair fast path ----------------------------------------------------

#[derive(Clone, Copy)]
enum FGet<'a> {
    F64(&'a [f64]),
    Real(&'a [f32]),
    Long(&'a [i64]),
    Int(&'a [i32]),
    Short(&'a [i16]),
    Const(Option<f64>),
    Num8(&'a [i64], i32),
    Num16(&'a [i128], i32),
}

#[inline(always)]
fn fget_at(g: FGet<'_>, i: usize) -> Option<f64> {
    match g {
        FGet::F64(s) => match s.get(i) {
            Some(v) if v.to_bits() != crate::types::FLOAT_NULL_BITS => Some(*v),
            _ => None,
        },
        FGet::Real(s) => match s.get(i) {
            Some(v) if !v.is_nan() => Some(f64::from(*v)),
            _ => None,
        },
        FGet::Long(s) => match s.get(i) {
            Some(v) if *v != LONG_NULL => Some(*v as f64),
            _ => None,
        },
        FGet::Int(s) => match s.get(i) {
            Some(v) if *v != INT_NULL => Some(f64::from(*v)),
            _ => None,
        },
        FGet::Short(s) => match s.get(i) {
            Some(v) if *v != SHORT_NULL => Some(f64::from(*v)),
            _ => None,
        },
        FGet::Const(c) => c,
        FGet::Num8(s, scale) => match s.get(i) {
            Some(v) if *v != NUMERIC8_NULL => Some(Decimal::from_coeff8(*v, scale).to_f64()),
            _ => None,
        },
        FGet::Num16(s, scale) => match s.get(i) {
            Some(v) if *v != NUMERIC16_NULL => Some(Decimal::from_coeff16(*v, scale).to_f64()),
            _ => None,
        },
    }
}

fn fget_of<'a>(node: &'a Node<'a>) -> Option<FGet<'a>> {
    match node {
        Node::Col(Leaf::F64(s)) => Some(FGet::F64(s)),
        Node::Col(Leaf::Real(s)) => Some(FGet::Real(s)),
        Node::Col(Leaf::Long(s)) => Some(FGet::Long(s)),
        Node::Col(Leaf::Int(s)) => Some(FGet::Int(s)),
        Node::Col(Leaf::Short(s)) => Some(FGet::Short(s)),
        Node::Col(Leaf::Num8(s, scale)) => Some(FGet::Num8(s, *scale)),
        Node::Col(Leaf::Num16(s, scale)) => Some(FGet::Num16(s, *scale)),
        Node::NullConst => Some(FGet::Const(None)),
        Node::Const(Val::Float(f)) => Some(FGet::Const(Some(*f))),
        Node::Const(Val::Long(x)) => Some(FGet::Const(Some(*x as f64))),
        _ => None,
    }
}

#[allow(clippy::too_many_arguments)]
#[inline(always)]
fn sum_f64_pair_unrolled<A, B, FOP, POST>(
    ga: A,
    gb: B,
    fop: FOP,
    post: POST,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()>
where
    A: Fn(usize) -> Option<f64>,
    B: Fn(usize) -> Option<f64>,
    FOP: Fn(f64, f64) -> Result<f64>,
    POST: Fn(f64) -> Option<f64>,
{
    if gids.is_none() && mask.is_all() {
        // Four compensated accumulators so the loop has no serial
        // dependency; mirrors `kern_sum_float_mul_slice`.
        let (mut s0, mut s1, mut s2, mut s3) = (
            CompensatedSum::default(),
            CompensatedSum::default(),
            CompensatedSum::default(),
            CompensatedSum::default(),
        );
        let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
        let mut i = 0usize;
        while i + 4 <= len {
            if let (Some(a), Some(b)) = (ga(i), gb(i)) {
                if let Some(v) = post(fop(a, b)?) {
                    s0.push(v);
                    n0 += 1;
                }
            }
            if let (Some(a), Some(b)) = (ga(i + 1), gb(i + 1)) {
                if let Some(v) = post(fop(a, b)?) {
                    s1.push(v);
                    n1 += 1;
                }
            }
            if let (Some(a), Some(b)) = (ga(i + 2), gb(i + 2)) {
                if let Some(v) = post(fop(a, b)?) {
                    s2.push(v);
                    n2 += 1;
                }
            }
            if let (Some(a), Some(b)) = (ga(i + 3), gb(i + 3)) {
                if let Some(v) = post(fop(a, b)?) {
                    s3.push(v);
                    n3 += 1;
                }
            }
            i += 4;
        }
        while i < len {
            if let (Some(a), Some(b)) = (ga(i), gb(i)) {
                if let Some(v) = post(fop(a, b)?) {
                    s0.push(v);
                    n0 += 1;
                }
            }
            i += 1;
        }
        s0.merge(s1);
        s0.merge(s2);
        s0.merge(s3);
        match acc_at(accs, di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                s.merge(s0);
                *n += n0 + n1 + n2 + n3;
            }
            _ => return Err(internal_err("float expression sum accumulator mismatch")),
        }
        return Ok(());
    }
    for i in 0..len {
        if !kept(mask, i) {
            continue;
        }
        let (Some(a), Some(b)) = (ga(i), gb(i)) else {
            continue;
        };
        let Some(v) = post(fop(a, b)?) else {
            continue;
        };
        match acc_at(accs, gid_at(gids, i) * stride + di)? {
            Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
                s.push(v);
                *n += 1;
            }
            _ => return Err(internal_err("float expression sum accumulator mismatch")),
        }
    }
    Ok(())
}

/// Tight fused `SUM/AVG(double * long)` kernel for the ungrouped, unmasked
/// Multiply case — the dominant arithmetic-aggregate shape. Mirrors the
/// dedicated `kern_sum_float_mul_slice` in `exec.rs`: four independent
/// accumulators and `as_chunks::<4>()` iteration, so the hot loop has no
/// per-row bounds checks or closure indirection. Every other shape keeps
/// the generic `sum_f64_pair_unrolled` path.
#[inline(always)]
fn sum_f64_long_mul_slice(
    xs: &[f64],
    ys: &[i64],
    accs: &mut [Acc],
    di: usize,
    len: usize,
) -> Result<()> {
    #[inline(always)]
    fn prod(p: f64, q: i64) -> Result<Option<f64>> {
        if p.to_bits() == crate::types::FLOAT_NULL_BITS || q == LONG_NULL {
            return Ok(None);
        }
        let v = crate::sql::expr::check_float_overflow(p * (q as f64), p, q as f64)?;
        Ok(Some(v))
    }
    let (mut s0, mut s1, mut s2, mut s3) = (
        CompensatedSum::default(),
        CompensatedSum::default(),
        CompensatedSum::default(),
        CompensatedSum::default(),
    );
    let (mut n0, mut n1, mut n2, mut n3) = (0u64, 0u64, 0u64, 0u64);
    let lim = len.min(xs.len()).min(ys.len());
    let (xc, xr) = xs[..lim].as_chunks::<4>();
    let (yc, _) = ys[..lim].as_chunks::<4>();
    for (x, y) in xc.iter().zip(yc.iter()) {
        if let Some(v) = prod(x[0], y[0])? {
            s0.push(v);
            n0 += 1;
        }
        if let Some(v) = prod(x[1], y[1])? {
            s1.push(v);
            n1 += 1;
        }
        if let Some(v) = prod(x[2], y[2])? {
            s2.push(v);
            n2 += 1;
        }
        if let Some(v) = prod(x[3], y[3])? {
            s3.push(v);
            n3 += 1;
        }
    }
    for (&p, &q) in xr.iter().zip(ys[lim - xr.len()..lim].iter()) {
        if let Some(v) = prod(p, q)? {
            s0.push(v);
            n0 += 1;
        }
    }
    s0.merge(s1);
    s0.merge(s2);
    s0.merge(s3);
    match acc_at(accs, di)? {
        Acc::SumFloat(s, n) | Acc::AvgFloat(s, n) => {
            s.merge(s0);
            *n += n0 + n1 + n2 + n3;
        }
        _ => return Err(internal_err("float expression sum accumulator mismatch")),
    }
    Ok(())
}

/// Dispatch the two-leaf f64 sum/avg kernel with monomorphized leaf getters.
/// Returns `None` when the pair shape is not one of the specialized ones.
#[allow(clippy::too_many_arguments)]
fn sum_f64_pair_dispatch(
    ga: FGet<'_>,
    gb: FGet<'_>,
    op: BinaryOp,
    round: bool,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Option<Result<()>> {
    // Dominant shape: ungrouped, unmasked `SUM/AVG(double * long)`.
    // Use the bounds-check-free chunked kernel (multiplication commutes,
    // so the operand order is normalized here).
    if !round && gids.is_none() && mask.is_all() && matches!(op, BinaryOp::Multiply) {
        match (ga, gb) {
            (FGet::F64(x), FGet::Long(y)) => {
                return Some(sum_f64_long_mul_slice(x, y, accs, di, len))
            }
            (FGet::Long(x), FGet::F64(y)) => {
                return Some(sum_f64_long_mul_slice(y, x, accs, di, len))
            }
            _ => {}
        }
    }
    // Select the operator and the (optional) f32 rounding once, outside
    // the row loop: both are monomorphized into the hot kernel so no
    // per-row enum match or branch survives.
    macro_rules! go {
        ($a:expr, $b:expr) => {{
            let ga = $a;
            let gb = $b;
            if round {
                match op {
                    BinaryOp::Plus => Some(sum_f64_pair_unrolled(
                        ga,
                        gb,
                        |x, y| crate::sql::expr::check_float_overflow(x + y, x, y),
                        |v| Some(f64::from(v as f32)),
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    )),
                    BinaryOp::Minus => Some(sum_f64_pair_unrolled(
                        ga,
                        gb,
                        |x, y| crate::sql::expr::check_float_overflow(x - y, x, y),
                        |v| Some(f64::from(v as f32)),
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    )),
                    BinaryOp::Multiply => Some(sum_f64_pair_unrolled(
                        ga,
                        gb,
                        |x, y| crate::sql::expr::check_float_overflow(x * y, x, y),
                        |v| Some(f64::from(v as f32)),
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    )),
                    BinaryOp::Divide => Some(sum_f64_pair_unrolled(
                        ga,
                        gb,
                        |x, y| {
                            crate::sql::expr::check_float_divisor(x, y)?;
                            crate::sql::expr::check_float_overflow(x / y, x, y)
                        },
                        |v| Some(f64::from(v as f32)),
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    )),
                    BinaryOp::Modulo => Some(sum_f64_pair_unrolled(
                        ga,
                        gb,
                        |x, y| {
                            crate::sql::expr::check_float_divisor(x, y)?;
                            Ok(x % y)
                        },
                        |v| Some(f64::from(v as f32)),
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    )),
                    _ => None,
                }
            } else {
                let keep = |v: f64| Some(v);
                match op {
                    BinaryOp::Plus => Some(sum_f64_pair_unrolled(
                        ga,
                        gb,
                        |x, y| crate::sql::expr::check_float_overflow(x + y, x, y),
                        keep,
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    )),
                    BinaryOp::Minus => Some(sum_f64_pair_unrolled(
                        ga,
                        gb,
                        |x, y| crate::sql::expr::check_float_overflow(x - y, x, y),
                        keep,
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    )),
                    BinaryOp::Multiply => Some(sum_f64_pair_unrolled(
                        ga,
                        gb,
                        |x, y| crate::sql::expr::check_float_overflow(x * y, x, y),
                        keep,
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    )),
                    BinaryOp::Divide => Some(sum_f64_pair_unrolled(
                        ga,
                        gb,
                        |x, y| {
                            crate::sql::expr::check_float_divisor(x, y)?;
                            crate::sql::expr::check_float_overflow(x / y, x, y)
                        },
                        keep,
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    )),
                    BinaryOp::Modulo => Some(sum_f64_pair_unrolled(
                        ga,
                        gb,
                        |x, y| {
                            crate::sql::expr::check_float_divisor(x, y)?;
                            Ok(x % y)
                        },
                        keep,
                        accs,
                        di,
                        stride,
                        gids,
                        mask,
                        len,
                    )),
                    _ => None,
                }
            }
        }};
    }
    match (ga, gb) {
        (FGet::F64(x), FGet::F64(y)) => {
            go!(|i: usize| fget_at(FGet::F64(x), i), |i: usize| fget_at(
                FGet::F64(y),
                i
            ))
        }
        (FGet::F64(x), FGet::Long(y)) => {
            go!(|i: usize| fget_at(FGet::F64(x), i), |i: usize| fget_at(
                FGet::Long(y),
                i
            ))
        }
        (FGet::Long(x), FGet::F64(y)) => {
            go!(|i: usize| fget_at(FGet::Long(x), i), |i: usize| fget_at(
                FGet::F64(y),
                i
            ))
        }
        (FGet::F64(x), FGet::Real(y)) => {
            go!(|i: usize| fget_at(FGet::F64(x), i), |i: usize| fget_at(
                FGet::Real(y),
                i
            ))
        }
        (FGet::Real(x), FGet::F64(y)) => {
            go!(|i: usize| fget_at(FGet::Real(x), i), |i: usize| fget_at(
                FGet::F64(y),
                i
            ))
        }
        (FGet::F64(x), FGet::Int(y)) => {
            go!(|i: usize| fget_at(FGet::F64(x), i), |i: usize| fget_at(
                FGet::Int(y),
                i
            ))
        }
        (FGet::F64(x), FGet::Short(y)) => {
            go!(|i: usize| fget_at(FGet::F64(x), i), |i: usize| fget_at(
                FGet::Short(y),
                i
            ))
        }
        (FGet::F64(x), FGet::Const(c)) => {
            go!(|i: usize| fget_at(FGet::F64(x), i), move |_: usize| c)
        }
        (FGet::Const(c), FGet::F64(y)) => {
            go!(move |_: usize| c, |i: usize| fget_at(FGet::F64(y), i))
        }
        (FGet::Long(x), FGet::Const(c)) => {
            go!(|i: usize| fget_at(FGet::Long(x), i), move |_: usize| c)
        }
        (FGet::Const(c), FGet::Long(y)) => {
            go!(move |_: usize| c, |i: usize| fget_at(FGet::Long(y), i))
        }
        _ => None,
    }
}

// ---------------------------------------------------------------------------
// Fused `WHERE (arith expr) <cmp> const` predicate
// ---------------------------------------------------------------------------

/// A comparison against a constant over a compiled float-domain expression.
/// Only built for expressions whose every arithmetic node has a Float/Real
/// result type, so `eval` cannot fail (no checked integer ops, no division
/// by zero, no exact-decimal errors) and `test` stays infallible like the
/// other `FusedPred` variants.
#[derive(Clone)]
pub(crate) struct ArithPred<'a> {
    expr: Compiled<'a>,
    op: BinaryOp,
    rhs: Option<f64>,
    /// Row-index offset for word-at-a-time sub-slice kernels. `test(i)`
    /// evaluates expression row `base + i`; normally 0.
    base: usize,
}

impl ArithPred<'_> {
    #[inline]
    pub(crate) fn test(&self, i: usize) -> bool {
        let (Ok(Some(Val::Float(f))), Some(rhs)) = (self.expr.eval(self.base + i), self.rhs) else {
            return false;
        };
        // PostgreSQL float ordering, branch-free form: identical to
        // `cmp_f64_pg` semantics for every f/rhs pair.
        cmp_f64_const_hit(f, rhs, self.op)
    }

    /// Rebase row indices by `start` so `rebase(start).test(j)` equals
    /// `test(start + j)`, for the `PredDeleted` word-at-a-time kernels.
    pub(crate) fn rebase(&self, start: usize) -> Self {
        Self {
            base: self.base.saturating_add(start),
            ..self.clone()
        }
    }
}

fn pred_safe(e: &Expr) -> bool {
    match e {
        Expr::Column { ty, .. } => {
            matches!(
                ty,
                SqlType::Float | SqlType::Real | SqlType::Long | SqlType::Int | SqlType::Short
            )
        }
        Expr::Literal(v) => matches!(v, Value::Null | Value::Long(_) | Value::Float(_)),
        Expr::Unary { expr, ty, .. } => {
            matches!(ty, SqlType::Float | SqlType::Real) && pred_safe(expr)
        }
        Expr::Binary {
            left, right, ty, ..
        } => matches!(ty, SqlType::Float | SqlType::Real) && pred_safe(left) && pred_safe(right),
        _ => false,
    }
}

/// Compile `e <op> const` into a fused predicate when `e` is a supported
/// float-domain arithmetic expression. The constant orientation is already
/// normalised by the caller.
pub(crate) fn pred_compile<'a>(
    e: &Expr,
    chunk: &ChunkView<'a>,
    op: BinaryOp,
    rhs: Option<f64>,
) -> Result<Option<ArithPred<'a>>> {
    // Only compound expressions: a plain column already has a tighter
    // slice comparison kernel (`FusedPred::CmpF64` / `CmpI64`).
    if rhs.is_none() || !matches!(e, Expr::Binary { .. } | Expr::Unary { .. }) || !pred_safe(e) {
        return Ok(None);
    }
    // The fused `test()` is infallible (errors become "row excluded"),
    // so only expressions whose evaluation cannot error may fuse:
    // float binary arithmetic can now raise division-by-zero/overflow
    // (22012/22003), which the generic mask path propagates as a query
    // error. Declining here keeps both paths identical.
    match compile(e, chunk)? {
        Some(expr) if expr.can_error() => Ok(None),
        compiled => Ok(compiled.map(|expr| ArithPred {
            expr,
            op,
            rhs,
            base: 0,
        })),
    }
}

// ---------------------------------------------------------------------------
// Public entry point used by `run_agg_chunk_typed`
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
pub(crate) fn apply(
    compiled: &Compiled<'_>,
    def: &AggregateDef,
    accs: &mut [Acc],
    di: usize,
    stride: usize,
    gids: Option<&[u32]>,
    mask: &MaskPred<'_>,
    len: usize,
) -> Result<()> {
    // Errors (division by zero, overflow) are raised only for rows the
    // mask keeps: every kernel below checks the mask before evaluating
    // a row, matching PostgreSQL (review F-5-1). The generic path now
    // defers identically via `eval_expr_for_rows`.

    // Fast path: integer column x decimal constant (unconstrained
    // numeric result) accumulates exact i128 coefficients directly.
    if matches!(
        def.func,
        AggFunc::Sum | AggFunc::Avg | AggFunc::Min | AggFunc::Max | AggFunc::Count
    ) {
        if let Some(res) = apply_int_dec_const(compiled, def, accs, di, stride, gids, mask, len) {
            return res;
        }
    }

    // Fast path: one binary arithmetic op over two typed leaves, float sum.
    if matches!(def.func, AggFunc::Sum | AggFunc::Avg)
        && matches!(compiled.ty, SqlType::Float | SqlType::Real)
    {
        if let Node::Binary {
            op, left, right, ..
        } = &compiled.root
        {
            if let (Some(ga), Some(gb)) = (fget_of(left), fget_of(right)) {
                if let Some(res) = sum_f64_pair_dispatch(
                    ga,
                    gb,
                    *op,
                    compiled.ty == SqlType::Real,
                    accs,
                    di,
                    stride,
                    gids,
                    mask,
                    len,
                ) {
                    return res;
                }
            }
        }
    }
    match def.func {
        AggFunc::Sum | AggFunc::Avg => match compiled.ty {
            SqlType::Float | SqlType::Real => {
                sum_float_expr(compiled, accs, di, stride, gids, mask, len)
            }
            SqlType::Numeric(_) => kern_sum_num_cand(
                |i| match compiled.eval(i) {
                    Ok(Some(v)) => Some(as_dec(v).map(NumCand::Dec)),
                    Ok(None) => None,
                    Err(e) => Some(Err(e)),
                },
                accs,
                di,
                stride,
                gids,
                mask,
                len,
            ),
            _ => kern_sum_long(
                |i| match compiled.eval(i) {
                    Ok(Some(v)) => as_i64(v).map(|v| Ok(i128::from(v))),
                    Ok(None) => None,
                    Err(e) => Some(Err(e)),
                },
                matches!(def.func, AggFunc::Avg),
                accs,
                di,
                stride,
                gids,
                mask,
                len,
            ),
        },
        AggFunc::Min | AggFunc::Max => match compiled.ty {
            SqlType::Float | SqlType::Real => {
                minmax_loop_f(compiled, accs, di, stride, gids, mask, len)
            }
            SqlType::Numeric(_) => minmax_loop_num(compiled, accs, di, stride, gids, mask, len),
            _ => minmax_loop_i(compiled, accs, di, stride, gids, mask, len),
        },
        AggFunc::Count => count_loop(compiled, accs, di, stride, gids, mask, len),
        _ => Err(internal_err(
            "unsupported aggregate over arithmetic expression",
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The differential tests force the generic path with an identity CAST.
    /// That only disables the fast path if `shape_ok` rejects the cast node
    /// (and the planner preserves it, which it does). Verify the switch here
    /// so a future simplification that folds identity casts cannot silently
    /// make the differential tests compare the fast path against itself.
    #[test]
    fn identity_cast_disables_fast_path() {
        let col = || Expr::Column {
            idx: 0,
            name: "px".into(),
            ty: SqlType::Float,
        };
        let arith = Expr::Binary {
            op: BinaryOp::Multiply,
            left: Box::new(col()),
            right: Box::new(Expr::Literal(Value::Long(2))),
            ty: SqlType::Float,
        };
        assert!(
            shape_ok(&arith),
            "bare arithmetic must be fast-path eligible"
        );
        let identity = Expr::Cast {
            expr: Box::new(arith),
            target: SqlType::Float,
        };
        assert!(
            !shape_ok(&identity),
            "identity CAST must force the generic path"
        );
    }
}
