use super::*;

/// Evaluate a boolean-typed expression to a tri-state mask
/// (1 = true, 0 = false, -1 = NULL) over `chunk`, using typed kernels
/// wherever possible. This is the `WHERE`-clause fast path; the
/// executor keeps only the `true` rows.
/// Evaluate a flat AND/OR chain iteratively along its left spine
/// (Finding 8): operands evaluate in order, with the same error
/// short-circuiting as the recursive form.
fn eval_tri_bool_chain(expr: &Expr, chunk: &ChunkView<'_>, is_and: bool) -> Result<Vec<i8>> {
    let mut operands: Vec<&Expr> = Vec::new();
    let mut cur = expr;
    while let Expr::Binary {
        op, left, right, ..
    } = cur
    {
        let same =
            (is_and && matches!(op, BinaryOp::And)) || (!is_and && matches!(op, BinaryOp::Or));
        if !same {
            break;
        }
        operands.push(right.as_ref());
        cur = left.as_ref();
    }
    operands.push(cur);
    operands.reverse();
    let mut iter = operands.into_iter();
    let first = match iter.next() {
        Some(f) => f,
        None => return Ok(vec![-1; chunk.len]),
    };
    let mut acc = eval_tri(first, chunk)?;
    for operand in iter {
        let t = eval_tri(operand, chunk)?;
        acc = if is_and {
            tri_and(acc, t)
        } else {
            tri_or(acc, t)
        };
    }
    Ok(acc)
}

pub fn eval_tri(expr: &Expr, chunk: &ChunkView<'_>) -> Result<Vec<i8>> {
    match expr {
        Expr::Literal(v) => Ok(match v {
            Value::Bool(true) => vec![1; chunk.len],
            Value::Bool(false) => vec![0; chunk.len],
            _ => vec![-1; chunk.len],
        }),
        Expr::Unary {
            op: UnaryOp::Not,
            expr,
            ..
        } => {
            let t = eval_tri(expr, chunk)?;
            Ok(tri_not(t))
        }
        Expr::Binary {
            op: BinaryOp::And, ..
        } => eval_tri_bool_chain(expr, chunk, true),
        Expr::Binary {
            op: BinaryOp::Or, ..
        } => eval_tri_bool_chain(expr, chunk, false),
        Expr::Binary {
            op, left, right, ..
        } if matches!(
            op,
            BinaryOp::Eq
                | BinaryOp::NotEq
                | BinaryOp::Lt
                | BinaryOp::LtEq
                | BinaryOp::Gt
                | BinaryOp::GtEq
        ) =>
        {
            let lv = eval_expr(left, chunk)?;
            let rv = eval_expr(right, chunk)?;
            // the typed kernel compares raw ns, which is only
            // sound when both sides share a temporal kind. A mixed
            // TIMESTAMPTZ vs TIMESTAMP/DATE compare must go through
            // the scalar path, which applies the session-zone
            // conversion (mirrors `eval_binary`'s zoned skip).
            let mixed_temporal = (left.ty() == SqlType::TimestampTz
                && matches!(right.ty(), SqlType::Timestamp | SqlType::Date))
                || (right.ty() == SqlType::TimestampTz
                    && matches!(left.ty(), SqlType::Timestamp | SqlType::Date));
            if mixed_temporal {
                return generic_cmp_tri(*op, &lv, &rv, left.ty(), right.ty(), chunk);
            }
            match cmp_tri(*op, &lv, &rv, chunk)? {
                Some(t) => Ok(t),
                None => generic_cmp_tri(*op, &lv, &rv, left.ty(), right.ty(), chunk),
            }
        }
        Expr::IsNull { expr, negated } => {
            let v = eval_expr(expr, chunk)?;
            Ok(is_null_tri(&v, *negated, chunk.len))
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let lv = eval_expr(expr, chunk)?;
            let mut elems = Vec::with_capacity(list.len());
            for e in list {
                elems.push(eval_expr(e, chunk)?);
            }
            // mixed TIMESTAMPTZ vs TIMESTAMP/DATE IN lists compare
            // through the session zone, not raw ns.
            let mixed_temporal = (expr.ty() == SqlType::TimestampTz
                && list
                    .iter()
                    .any(|e| matches!(e.ty(), SqlType::Timestamp | SqlType::Date)))
                || (matches!(expr.ty(), SqlType::Timestamp | SqlType::Date)
                    && list.iter().any(|e| e.ty() == SqlType::TimestampTz));
            if mixed_temporal {
                let mut out = Vec::with_capacity(chunk.len);
                for i in 0..chunk.len {
                    let x = lv.get_scalar(i, chunk.dict);
                    if x.is_null() {
                        out.push(-1);
                        continue;
                    }
                    let mut found = false;
                    let mut saw_null = false;
                    for (e, ev) in list.iter().zip(elems.iter()) {
                        let s = ev.get_scalar(i, chunk.dict);
                        if s.is_null() {
                            saw_null = true;
                            continue;
                        }
                        if matches!(
                            apply_binary_scalar(
                                BinaryOp::Eq,
                                x,
                                s,
                                expr.ty(),
                                e.ty(),
                                SqlType::Bool,
                                chunk.dict,
                            )?,
                            Value::Bool(true)
                        ) {
                            found = true;
                            break;
                        }
                    }
                    out.push(if found {
                        tri_hit(!*negated)
                    } else if saw_null {
                        -1
                    } else {
                        tri_hit(*negated)
                    });
                }
                return Ok(out);
            }
            match typed_in_tri(&lv, &elems, *negated, chunk) {
                Some(t) => Ok(t),
                None => Ok(vector_to_tri(
                    &eval_in_list(&lv, &elems, *negated, chunk)?,
                    chunk,
                )),
            }
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let xv = eval_expr(expr, chunk)?;
            let lov = eval_expr(low, chunk)?;
            let hiv = eval_expr(high, chunk)?;
            // mixed TIMESTAMPTZ vs TIMESTAMP/DATE bounds must not
            // take the raw-ns kernel; force the scalar fallback below
            // (which converts through the session zone).
            let mixed_temporal = (expr.ty() == SqlType::TimestampTz
                && matches!(low.ty(), SqlType::Timestamp | SqlType::Date))
                || (expr.ty() == SqlType::TimestampTz
                    && matches!(high.ty(), SqlType::Timestamp | SqlType::Date))
                || (low.ty() == SqlType::TimestampTz
                    && matches!(expr.ty(), SqlType::Timestamp | SqlType::Date))
                || (high.ty() == SqlType::TimestampTz
                    && matches!(expr.ty(), SqlType::Timestamp | SqlType::Date));
            let ge = if mixed_temporal {
                None
            } else {
                cmp_tri(BinaryOp::GtEq, &xv, &lov, chunk)?
            };
            let le = if mixed_temporal {
                None
            } else {
                cmp_tri(BinaryOp::LtEq, &xv, &hiv, chunk)?
            };
            match (ge, le) {
                (Some(ge), Some(le)) => {
                    let combined = tri_and(ge, le);
                    Ok(if *negated {
                        tri_not(combined)
                    } else {
                        combined
                    })
                }
                _ => {
                    // Scalar fallback over the three operand vectors
                    // (mirrors the `eval_expr` BETWEEN arm).
                    let mut out = Vec::with_capacity(chunk.len);
                    for i in 0..chunk.len {
                        let x = xv.get_scalar(i, chunk.dict);
                        let lo = lov.get_scalar(i, chunk.dict);
                        let hi = hiv.get_scalar(i, chunk.dict);
                        let ge = if x.is_null() || lo.is_null() {
                            None
                        } else if mixed_temporal {
                            match apply_binary_scalar(
                                BinaryOp::GtEq,
                                x,
                                lo,
                                expr.ty(),
                                low.ty(),
                                SqlType::Bool,
                                chunk.dict,
                            )? {
                                Value::Bool(b) => Some(b),
                                _ => None,
                            }
                        } else {
                            compare_scalars(x, lo, chunk.dict)?.map(|o| o != Ordering::Less)
                        };
                        let le = if x.is_null() || hi.is_null() {
                            None
                        } else if mixed_temporal {
                            match apply_binary_scalar(
                                BinaryOp::LtEq,
                                x,
                                hi,
                                expr.ty(),
                                high.ty(),
                                SqlType::Bool,
                                chunk.dict,
                            )? {
                                Value::Bool(b) => Some(b),
                                _ => None,
                            }
                        } else {
                            compare_scalars(x, hi, chunk.dict)?.map(|o| o != Ordering::Greater)
                        };
                        out.push(match and3(ge, le) {
                            Some(b) => tri_hit(b != *negated),
                            None => -1,
                        });
                    }
                    Ok(out)
                }
            }
        }
        Expr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => {
            let xv = eval_expr(expr, chunk)?;
            let pv = eval_expr(pattern, chunk)?;
            // Fast path: symbol/text column against a constant pattern
            // (dictionary strings are looked up in place, no copies).
            let fast = match (&xv, &pv) {
                (Vector::SymbolSlice(s), Vector::Const(Value::Text(pat))) => {
                    // A symbol column has at most a few thousand distinct
                    // strings but can span tens of millions of rows. Evaluate
                    // LIKE once per dictionary entry (including NULL/invalid
                    // slots) instead of resolving a string and running the
                    // pattern matcher on every row. The id -> tri-state array
                    // is tiny and built once per chunk.
                    let dict_len = chunk.dict.len();
                    let mut by_id = vec![-1i8; dict_len];
                    for (idx, cell) in by_id.iter_mut().enumerate() {
                        if let Some(t) = chunk.dict.get_str(idx as u32) {
                            *cell = tri_hit(like_match(t, pat, *case_insensitive) != *negated);
                        }
                    }
                    Some(
                        s.iter()
                            .map(|&idx| {
                                if idx == SYMBOL_NULL || idx as usize >= dict_len {
                                    -1
                                } else {
                                    by_id[idx as usize]
                                }
                            })
                            .collect::<Vec<i8>>(),
                    )
                }
                (Vector::TextVec(s), Vector::Const(Value::Text(pat))) => Some(
                    s.iter()
                        .map(|o| match o {
                            Some(t) => tri_hit(like_match(t, pat, *case_insensitive) != *negated),
                            None => -1,
                        })
                        .collect::<Vec<i8>>(),
                ),
                (
                    Vector::TextVarSlice {
                        offsets,
                        blob,
                        dense,
                    },
                    Vector::Const(Value::Text(pat)),
                ) => {
                    // Round 2 (#226): evaluate the pattern once per
                    // distinct value in the chunk — dictionary
                    // references memo by target offset in a direct-
                    // mapped cache, literals by resolved bytes — then
                    // map rows through the memo (mirrors the
                    // SymbolSlice arm). Prefix/suffix/contains shapes
                    // evaluate on raw bytes (like_match allocates two
                    // Vec<char> per call).
                    let eval_bytes = |bytes: &[u8]| -> i8 {
                        if !*case_insensitive {
                            let plain = |s: &str| !s.contains(['%', '_', '\\']);
                            if let Some(pre) = pat.strip_suffix('%') {
                                if plain(pre) {
                                    return tri_hit(bytes.starts_with(pre.as_bytes()) != *negated);
                                }
                            }
                            if let Some(suf) = pat.strip_prefix('%') {
                                if plain(suf) {
                                    return tri_hit(bytes.ends_with(suf.as_bytes()) != *negated);
                                }
                            }
                            if pat.len() >= 2 && pat.starts_with('%') && pat.ends_with('%') {
                                let inner = &pat[1..pat.len() - 1];
                                if plain(inner) {
                                    let hit = bytes
                                        .windows(inner.len().max(1))
                                        .any(|w| w == inner.as_bytes())
                                        || inner.is_empty();
                                    return tri_hit(hit != *negated);
                                }
                            }
                        }
                        match std::str::from_utf8(bytes) {
                            Ok(s) => tri_hit(like_match(s, pat, *case_insensitive) != *negated),
                            Err(_) => -1,
                        }
                    };
                    // Round 3 (#226): dense ids — evaluate the
                    // pattern once per distinct id (lazily, sentinel
                    // 2 = uncomputed), mirroring the SymbolSlice arm.
                    if let Some(dense) = dense.as_ref().filter(|d| d.ids.len() >= chunk.len) {
                        let mut by_id = vec![2i8; dense.dict.len()];
                        let out: Vec<i8> = dense.ids[..chunk.len]
                            .iter()
                            .map(|&id| {
                                if id == crate::types::TEXT_DENSE_NULL {
                                    return -1;
                                }
                                let slot = &mut by_id[id as usize];
                                if *slot == 2 {
                                    *slot = match dense.bytes_at(blob, id) {
                                        Some(b) => eval_bytes(b),
                                        None => -1,
                                    };
                                }
                                *slot
                            })
                            .collect();
                        Some(out)
                    } else {
                        const LCACHE: usize = 16384;
                        let mut cache: Vec<(u32, i8)> = vec![(u32::MAX, 0); LCACHE];
                        let mut by_bytes = crate::sql::exec::fx_map_with_capacity::<&[u8], i8>(256);
                        let mut out = Vec::with_capacity(chunk.len);
                        for i in 0..chunk.len {
                            let (Some(&lo), Some(&hi)) = (offsets.get(i), offsets.get(i + 1))
                            else {
                                out.push(-1);
                                continue;
                            };
                            if lo == hi {
                                out.push(-1);
                                continue;
                            }
                            let span = match blob.get(lo as usize..hi as usize) {
                                Some(s) => s,
                                None => {
                                    out.push(-1);
                                    continue;
                                }
                            };
                            let key = match crate::types::text_var_ref_parts(span) {
                                Some((target, _)) => target,
                                None => lo as u32,
                            };
                            let slot = (key.wrapping_mul(2654435761) >> 16) as usize & (LCACHE - 1);
                            if cache[slot].0 == key {
                                out.push(cache[slot].1);
                                continue;
                            }
                            let bytes = match text_var_bytes_at(offsets, blob, i) {
                                Some(b) => b,
                                None => {
                                    out.push(-1);
                                    continue;
                                }
                            };
                            let t = *by_bytes.entry(bytes).or_insert_with(|| eval_bytes(bytes));
                            cache[slot] = (key, t);
                            out.push(t);
                        }
                        Some(out)
                    }
                }
                (Vector::TextSlice(s), Vector::Const(Value::Text(pat))) => Some(
                    s.iter()
                        .map(|o| match o {
                            Some(t) => tri_hit(like_match(t, pat, *case_insensitive) != *negated),
                            None => -1,
                        })
                        .collect::<Vec<i8>>(),
                ),
                _ => None,
            };
            match fast {
                Some(t) => Ok(t),
                None => {
                    // Scalar fallback over the operand vectors
                    // (mirrors the `eval_expr` LIKE arm).
                    let mut out = Vec::with_capacity(chunk.len);
                    for i in 0..chunk.len {
                        let x = xv.get_scalar(i, chunk.dict);
                        let p = pv.get_scalar(i, chunk.dict);
                        if x.is_null() || p.is_null() {
                            out.push(-1);
                            continue;
                        }
                        let xs = text_of(x, chunk.dict)?;
                        let ps = text_of(p, chunk.dict)?;
                        out.push(match (xs, ps) {
                            (Some(xs), Some(ps)) => {
                                tri_hit(like_match(&xs, &ps, *case_insensitive) != *negated)
                            }
                            _ => -1,
                        });
                    }
                    Ok(out)
                }
            }
        }
        _ => {
            let v = eval_expr(expr, chunk)?;
            Ok(vector_to_tri(&v, chunk))
        }
    }
}

/// Evaluate `expr` over `chunk`, producing a typed vector. Hot paths stay
/// on borrowed slices (comparisons, arithmetic over a column, grouping
/// keys); general expressions materialize one vector per node.
/// Evaluate a flat AND/OR chain iteratively along its left spine
/// (Finding 8), folding `eval_binary` operand by operand.
fn eval_bool_chain_expr<'a>(expr: &Expr, chunk: &ChunkView<'a>) -> Result<Vector<'a>> {
    let (target_op, ty) = match expr {
        Expr::Binary { op, ty, .. } => (*op, *ty),
        _ => return eval_expr(expr, chunk),
    };
    let is_and = matches!(target_op, BinaryOp::And);
    let mut operands: Vec<&Expr> = Vec::new();
    let mut cur = expr;
    while let Expr::Binary {
        op, left, right, ..
    } = cur
    {
        let same =
            (is_and && matches!(op, BinaryOp::And)) || (!is_and && matches!(op, BinaryOp::Or));
        if !same {
            break;
        }
        operands.push(right.as_ref());
        cur = left.as_ref();
    }
    operands.push(cur);
    operands.reverse();
    let mut iter = operands.into_iter();
    let first = match iter.next() {
        Some(f) => f,
        None => return Ok(Vector::Const(Value::Bool(is_and))),
    };
    let mut acc = eval_expr(first, chunk)?;
    let mut acc_ty = first.ty();
    for operand in iter {
        let rv = eval_expr(operand, chunk)?;
        acc = eval_binary(target_op, &acc, &rv, acc_ty, operand.ty(), ty, chunk)?;
        acc_ty = ty;
    }
    Ok(acc)
}

/// Vectorised CASE evaluation (all branches evaluated eagerly).
/// See the `Expr::Case` arm in `eval_expr` for the per-row
/// short-circuit fallback used when this errors.
fn eval_case_vector<'a>(
    operand: &Option<Box<Expr>>,
    whens: &[(Expr, Expr)],
    else_result: &Option<Box<Expr>>,
    ty: SqlType,
    chunk: &ChunkView<'a>,
) -> Result<Vector<'a>> {
    let operand_vec = match operand {
        Some(o) => Some(eval_expr(o, chunk)?),
        None => None,
    };
    let mut cond_vecs = Vec::with_capacity(whens.len());
    let mut result_vecs = Vec::with_capacity(whens.len());
    for (cond, res) in whens {
        cond_vecs.push(eval_expr(cond, chunk)?);
        result_vecs.push(eval_expr(res, chunk)?);
    }
    let else_vec = match else_result {
        Some(e) => Some(eval_expr(e, chunk)?),
        None => None,
    };
    let mut values = Vec::with_capacity(chunk.len);
    for i in 0..chunk.len {
        let mut chosen: Option<ScalarRef<'_>> = None;
        match &operand_vec {
            Some(ov) => {
                let op_scalar = ov.get_scalar(i, chunk.dict);
                if !op_scalar.is_null() {
                    for (idx, cv) in cond_vecs.iter().enumerate() {
                        let cs = cv.get_scalar(i, chunk.dict);
                        if cs.is_null() {
                            continue;
                        }
                        if let Ok(Some(Ordering::Equal)) =
                            compare_scalars(op_scalar, cs, chunk.dict)
                        {
                            chosen = Some(result_vecs[idx].get_scalar(i, chunk.dict));
                            break;
                        }
                    }
                }
            }
            None => {
                for (idx, cv) in cond_vecs.iter().enumerate() {
                    if matches!(cv.get_scalar(i, chunk.dict), ScalarRef::Bool(true)) {
                        chosen = Some(result_vecs[idx].get_scalar(i, chunk.dict));
                        break;
                    }
                }
            }
        }
        let scalar = match chosen {
            Some(s) => s,
            None => match &else_vec {
                Some(ev) => ev.get_scalar(i, chunk.dict),
                None => ScalarRef::Null,
            },
        };
        values.push(cast_scalar(scalar, ty, chunk.dict)?);
    }
    build_typed_vector(values, ty)
}

/// Per-row CASE evaluation with PostgreSQL short-circuit
/// semantics (review F3 fallback): each row evaluates its operand
/// and WHENs in order, stopping at the first match, then only
/// the selected result (or ELSE). Errors from branches a row
/// selects propagate; errors in unselected branches never occur
/// because those branches are not evaluated for that row.
fn eval_case_per_row<'a>(
    operand: &Option<Box<Expr>>,
    whens: &[(Expr, Expr)],
    else_result: &Option<Box<Expr>>,
    ty: SqlType,
    chunk: &ChunkView<'a>,
) -> Result<Vector<'a>> {
    let mut values = Vec::with_capacity(chunk.len);
    for i in 0..chunk.len {
        let row = row_chunk(chunk, i);
        // Values borrow from vectors produced by evaluating on the
        // one-row chunk; keep the owning vectors alive until the
        // scalar is consumed below by scoping the whole row body.
        let scalar = {
            let operand_vec = match operand {
                Some(o) => Some(eval_expr(o, &row)?),
                None => None,
            };
            let mut chosen_expr: Option<&Expr> = None;
            match &operand_vec {
                Some(ov) => {
                    let op_scalar = ov.get_scalar(0, row.dict);
                    if !op_scalar.is_null() {
                        for (cond, res) in whens {
                            let cv = eval_expr(cond, &row)?;
                            let cs = cv.get_scalar(0, row.dict);
                            if cs.is_null() {
                                continue;
                            }
                            if let Ok(Some(Ordering::Equal)) =
                                compare_scalars(op_scalar, cs, row.dict)
                            {
                                chosen_expr = Some(res);
                                break;
                            }
                        }
                    }
                }
                None => {
                    for (cond, res) in whens {
                        let cv = eval_expr(cond, &row)?;
                        if matches!(cv.get_scalar(0, row.dict), ScalarRef::Bool(true)) {
                            chosen_expr = Some(res);
                            break;
                        }
                    }
                }
            }
            let selected = match chosen_expr {
                Some(e) => Some(e),
                None => else_result.as_deref(),
            };
            // Materialise into an owned Value via a one-shot
            // evaluation; cast_scalar below needs a ScalarRef, so
            // evaluate eagerly into a Value and wrap it.
            match selected {
                Some(e) => {
                    let v = eval_expr(e, &row)?;
                    v.get_scalar(0, row.dict).to_value(row.dict)
                }
                None => Value::Null,
            }
        };
        values.push(cast_scalar(value_scalar(&scalar), ty, chunk.dict)?);
    }
    build_typed_vector(values, ty)
}

pub fn eval_expr<'a>(expr: &Expr, chunk: &ChunkView<'a>) -> Result<Vector<'a>> {
    match expr {
        Expr::Literal(v) => Ok(Vector::Const(v.clone())),
        // DEFAULT is resolved by the ingest builder, never evaluated as a
        // scalar expression. Reaching evaluation means an internal caller
        // used it outside INSERT VALUES.
        Expr::Default => Err(Error::Unsupported(
            "DEFAULT is only valid in INSERT VALUES".into(),
        )),
        Expr::Column { idx, .. } => chunk.column_vector(*idx),
        Expr::Aggregate { .. } => Err(Error::Unsupported(
            "aggregate evaluated in a row context".into(),
        )),
        Expr::Window { .. } => Err(Error::Unsupported(
            "window function evaluated before window computation".into(),
        )),
        Expr::Unary { op, expr, ty } => {
            let arg = eval_expr(expr, chunk)?;
            if let Some(r) = typed_unary(*op, &arg, *ty, chunk.len) {
                return r;
            }
            let mut values = Vec::with_capacity(chunk.len);
            for i in 0..chunk.len {
                values.push(apply_unary_scalar(*op, arg.get_scalar(i, chunk.dict))?);
            }
            build_typed_vector(values, *ty)
        }
        Expr::Binary {
            op: BinaryOp::And | BinaryOp::Or,
            ..
        } => eval_bool_chain_expr(expr, chunk),
        Expr::Binary {
            op,
            left,
            right,
            ty,
        } => {
            let lv = eval_expr(left, chunk)?;
            let rv = eval_expr(right, chunk)?;
            eval_binary(*op, &lv, &rv, left.ty(), right.ty(), *ty, chunk)
        }
        Expr::IsNull { expr, negated } => {
            let arg = eval_expr(expr, chunk)?;
            let mut out = Vec::with_capacity(chunk.len);
            for i in 0..chunk.len {
                let is_null = arg.get_scalar(i, chunk.dict).is_null();
                out.push(Some(is_null != *negated));
            }
            Ok(Vector::BoolVec(out))
        }
        Expr::InList {
            expr,
            list,
            negated,
        } => {
            let lv = eval_expr(expr, chunk)?;
            let mut elems = Vec::with_capacity(list.len());
            for e in list {
                elems.push(eval_expr(e, chunk)?);
            }
            eval_in_list(&lv, &elems, *negated, chunk)
        }
        Expr::Between {
            expr,
            low,
            high,
            negated,
        } => {
            let xv = eval_expr(expr, chunk)?;
            let lov = eval_expr(low, chunk)?;
            let hiv = eval_expr(high, chunk)?;
            let mut out = Vec::with_capacity(chunk.len);
            for i in 0..chunk.len {
                let x = xv.get_scalar(i, chunk.dict);
                let lo = lov.get_scalar(i, chunk.dict);
                let hi = hiv.get_scalar(i, chunk.dict);
                let ge = if x.is_null() || lo.is_null() {
                    None
                } else {
                    compare_scalars(x, lo, chunk.dict)?.map(|o| o != Ordering::Less)
                };
                let le = if x.is_null() || hi.is_null() {
                    None
                } else {
                    compare_scalars(x, hi, chunk.dict)?.map(|o| o != Ordering::Greater)
                };
                let combined = and3(ge, le);
                out.push(combined.map(|b| b != *negated));
            }
            Ok(Vector::BoolVec(out))
        }
        Expr::Like {
            expr,
            pattern,
            negated,
            case_insensitive,
        } => {
            let xv = eval_expr(expr, chunk)?;
            let pv = eval_expr(pattern, chunk)?;
            let mut out = Vec::with_capacity(chunk.len);
            for i in 0..chunk.len {
                let x = xv.get_scalar(i, chunk.dict);
                let p = pv.get_scalar(i, chunk.dict);
                if x.is_null() || p.is_null() {
                    out.push(None);
                    continue;
                }
                let xs = text_of(x, chunk.dict)?;
                let ps = text_of(p, chunk.dict)?;
                match (xs, ps) {
                    (Some(xs), Some(ps)) => {
                        out.push(Some(like_match(&xs, &ps, *case_insensitive) != *negated))
                    }
                    _ => out.push(None),
                }
            }
            Ok(Vector::BoolVec(out))
        }
        Expr::Case {
            operand,
            whens,
            else_result,
            ty,
        } => {
            // Fast path evaluates every branch vectorised. If any
            // branch (including one no row selects) errors — the
            // classic `CASE WHEN x <> 0 THEN 100 / x ELSE 0 END`
            // guard, review F3 — fall back to per-row evaluation
            // with PostgreSQL short-circuit semantics: each row
            // evaluates only its operand, WHENs in order up to the
            // first match, and the selected result. Errors in
            // branches a row actually selects still propagate.
            match eval_case_vector(operand, whens, else_result, *ty, chunk) {
                Ok(v) => Ok(v),
                Err(_) => eval_case_per_row(operand, whens, else_result, *ty, chunk),
            }
        }
        Expr::Cast { expr, target } => {
            let arg = eval_expr(expr, chunk)?;
            let source = expr.ty();
            let mut values = Vec::with_capacity(chunk.len);
            for i in 0..chunk.len {
                values.push(cast_expr_scalar(
                    arg.get_scalar(i, chunk.dict),
                    source,
                    *target,
                    chunk.dict,
                )?);
            }
            build_typed_vector(values, *target)
        }
        Expr::Function { name, args, ty } => {
            if name == "now" {
                return Ok(Vector::Const(Value::Timestamp(chunk.now_ns)));
            }
            // pg_typeof reports the *planned* argument type: the
            // scalar carriers erase TIME/DATE/TIMESTAMPTZ into plain
            // timestamps, so answer from `args[0].ty()` when known.
            if name == "pg_typeof" {
                if let Some(arg) = args.first() {
                    if arg.ty() != SqlType::Null {
                        let name = arg.ty().pg_typeof_name();
                        return Ok(Vector::Const(Value::Text(name.to_string())));
                    }
                }
            }
            let arg_result: Result<Vec<Vector<'a>>> =
                args.iter().map(|a| eval_expr(a, chunk)).collect();
            let arg_vecs = match arg_result {
                Ok(v) => v,
                Err(e)
                    if is_division_by_zero(&e)
                        && matches!(name.as_str(), "coalesce" | "ifnull") =>
                {
                    // PostgreSQL evaluates COALESCE arguments lazily, in
                    // order, and stops at the first non-NULL result: a
                    // division by zero in a later argument must not error
                    // for a row an earlier argument already satisfies
                    // (and a division by zero in the argument that *is*
                    // evaluated still errors, via the per-row eval).
                    let mut values = Vec::with_capacity(chunk.len);
                    for i in 0..chunk.len {
                        let row = row_chunk(chunk, i);
                        let mut chosen = Value::Null;
                        for a in args {
                            let v = eval_expr(a, &row)?;
                            let s = v.get_scalar(0, row.dict);
                            if !s.is_null() {
                                chosen = s.to_value(row.dict);
                                break;
                            }
                        }
                        values.push(cast_scalar(value_scalar(&chosen), *ty, chunk.dict)?);
                    }
                    return build_typed_vector(values, *ty);
                }
                Err(e) => return Err(e),
            };
            // Vectorised AT TIME ZONE / timezone(zone, ts) with a
            // constant zone and a timestamp column: parse the zone once
            // per chunk and convert the slice directly (perf:
            // keep per-row AT TIME ZONE within the per-row budget).
            if (name == "__at_time_zone" || name == "timezone")
                && arg_vecs.len() == 2
                && matches!(*ty, SqlType::Timestamp | SqlType::TimestampTz)
            {
                if let Vector::Const(Value::Text(zone_name)) = &arg_vecs[0] {
                    let ts_vec = &arg_vecs[1];
                    let non_null = match ts_vec {
                        Vector::TimestampSlice(s) => s.iter().any(|&ns| ns != TIMESTAMP_NULL),
                        Vector::TimestampVec(v) => v.iter().any(|v| v.is_some()),
                        Vector::Const(v) => !v.is_null(),
                        _ => false,
                    };
                    if non_null {
                        let zone = tz::parse_zone_explicit(zone_name)?;
                        // DATE input resolved as timestamptz (#638
                        // class): its midnight wall reading is a
                        // session-zone wall time, converted to the
                        // instant before the named-zone reading.
                        let input_is_date = matches!(args[1].ty(), SqlType::Date);
                        let session_zone = tz::current_zone();
                        let convert = |ns: i64| -> i64 {
                            if *ty == SqlType::TimestampTz {
                                zone.wall_to_utc(ns)
                            } else if input_is_date {
                                zone.utc_to_wall(session_zone.wall_to_utc(ns))
                            } else {
                                zone.utc_to_wall(ns)
                            }
                        };
                        match ts_vec {
                            Vector::TimestampSlice(slice) => {
                                if *ty == SqlType::Timestamp && !input_is_date {
                                    return Ok(Vector::TimestampVec(
                                        zone.utc_to_wall_slice(slice, TIMESTAMP_NULL),
                                    ));
                                }
                                let mut out: Vec<Option<i64>> = Vec::with_capacity(chunk.len);
                                for &ns in *slice {
                                    if ns == TIMESTAMP_NULL {
                                        out.push(None);
                                    } else {
                                        out.push(Some(convert(ns)));
                                    }
                                }
                                return Ok(Vector::TimestampVec(out));
                            }
                            Vector::TimestampVec(vec) => {
                                let mut out: Vec<Option<i64>> = Vec::with_capacity(chunk.len);
                                for &ns in vec.iter().take(chunk.len) {
                                    out.push(ns.map(convert));
                                }
                                while out.len() < chunk.len {
                                    out.push(None);
                                }
                                return Ok(Vector::TimestampVec(out));
                            }
                            Vector::Const(Value::Timestamp(ns) | Value::TimestampTz(ns)) => {
                                let converted = convert(*ns);
                                let out = vec![Some(converted); chunk.len];
                                return Ok(Vector::TimestampVec(out));
                            }
                            _ => {}
                        }
                    } else if matches!(ts_vec, Vector::TimestampSlice(_) | Vector::TimestampVec(_))
                    {
                        return Ok(Vector::TimestampVec(vec![None; chunk.len]));
                    }
                }
            }
            // Bucket functions with a constant interval argument
            // (#283): parse the interval ONCE per chunk into a
            // `BucketSpec` and bucket every row with pure integer
            // arithmetic — no per-row string parsing or allocation.
            // A parse error is only raised by a row whose arguments
            // are both non-NULL, matching the scalar path's strict
            // NULL short-circuit. Non-constant intervals fall
            // through to the generic per-row path, where
            // `apply_extra` parses from one borrowed text view and
            // only consults the week spelling for whole-week strides.
            if chunk.len > 0 && arg_vecs.len() == 2 {
                if let Some(const_arg0) = arg_vecs[0].const_scalar() {
                    if !const_arg0.is_null() {
                        let arg_tys: Vec<SqlType> = args.iter().map(|a| a.ty()).collect();
                        if let Some(spec_result) = super::super::scalar_extra::const_bucket_spec(
                            name, *ty, const_arg0, chunk.dict,
                        ) {
                            let is_tstz = matches!(arg_tys.get(1), Some(SqlType::TimestampTz));
                            match spec_result {
                                Ok(spec) => {
                                    let mut values = Vec::with_capacity(chunk.len);
                                    for i in 0..chunk.len {
                                        let ts = arg_vecs[1].get_scalar(i, chunk.dict);
                                        if ts.is_null() {
                                            values.push(Value::Null);
                                        } else {
                                            values.push(
                                                super::super::scalar_extra::bucket_from_scalar(
                                                    name, spec, ts, is_tstz,
                                                )?,
                                            );
                                        }
                                    }
                                    return build_typed_vector(values, *ty);
                                }
                                Err(e) => {
                                    // Only a row with a non-NULL
                                    // timestamp reaches the parse in
                                    // the scalar path; preserve that.
                                    let any_live = (0..chunk.len)
                                        .any(|i| !arg_vecs[1].get_scalar(i, chunk.dict).is_null());
                                    if any_live {
                                        return Err(e);
                                    }
                                    // All timestamps NULL: fall
                                    // through to the generic loop,
                                    // which yields NULLs without
                                    // touching the interval.
                                }
                            }
                        }
                    }
                }
            }
            let mut values = Vec::with_capacity(chunk.len);
            for i in 0..chunk.len {
                let mut scalars: Vec<ScalarRef<'_>> = Vec::with_capacity(arg_vecs.len());
                for v in &arg_vecs {
                    scalars.push(v.get_scalar(i, chunk.dict));
                }
                values.push(apply_function_scalar(
                    name,
                    &scalars,
                    &args.iter().map(|a| a.ty()).collect::<Vec<_>>(),
                    *ty,
                    chunk.dict,
                    chunk.now_ns,
                )?);
            }
            build_typed_vector(values, *ty)
        }
        Expr::Extract { field, expr } => {
            let child_ty = expr.ty();
            let arg = eval_expr(expr, chunk)?;
            // Interval and TIMESTAMPTZ extraction are type-aware.
            if child_ty == SqlType::Interval {
                let is_float = tz::extract_interval_float(field, PgInterval::ZERO).is_some();
                if is_float {
                    let mut out: Vec<Option<Decimal>> = Vec::with_capacity(chunk.len);
                    for i in 0..chunk.len {
                        match arg.get_scalar(i, chunk.dict) {
                            ScalarRef::Interval(iv) => out.push(
                                tz::extract_interval_float(field, iv)
                                    .map(|f| extract_decimal_from_f64(field, f)),
                            ),
                            _ => out.push(None),
                        }
                    }
                    return Ok(Vector::NumericVec(out));
                }
                let mut out: Vec<Option<Decimal>> = Vec::with_capacity(chunk.len);
                for i in 0..chunk.len {
                    match arg.get_scalar(i, chunk.dict) {
                        ScalarRef::Interval(iv) => match tz::extract_interval_int(field, iv) {
                            Some(v) => out.push(Some(Decimal::from_i64(v))),
                            None => {
                                return Err(Error::Unsupported(format!(
                                    "extract part {field:?} is not supported for interval"
                                )))
                            }
                        },
                        _ => out.push(None),
                    }
                }
                return Ok(Vector::NumericVec(out));
            }
            if child_ty == SqlType::TimestampTz {
                let zone = tz::current_zone();
                if field.trim().eq_ignore_ascii_case("julian") {
                    let mut out: Vec<Option<Decimal>> = Vec::with_capacity(chunk.len);
                    for i in 0..chunk.len {
                        let s = arg.get_scalar(i, chunk.dict);
                        if s.is_null() {
                            out.push(None);
                        } else {
                            let ns = scalar_to_timestamp(s)?.unwrap_or(0);
                            let wall = zone.utc_to_wall(ns);
                            out.push(Some(super::super::value::pg_julian_numeric(wall, false)));
                        }
                    }
                    return Ok(Vector::NumericVec(out));
                }
                if extract_float_field(field, 0).is_some()
                    && !field.trim().eq_ignore_ascii_case("timezone")
                {
                    // `epoch` is the true instant; julian/second/ms/us
                    // read the session-zone wall clock.
                    let use_wall = !field.trim().eq_ignore_ascii_case("epoch");
                    let mut out: Vec<Option<Decimal>> = Vec::with_capacity(chunk.len);
                    for i in 0..chunk.len {
                        let s = arg.get_scalar(i, chunk.dict);
                        if s.is_null() {
                            out.push(None);
                        } else {
                            let ns = scalar_to_timestamp(s)?.unwrap_or(0);
                            let eff = if use_wall { zone.utc_to_wall(ns) } else { ns };
                            out.push(
                                extract_float_field(field, eff)
                                    .map(|f| extract_decimal_from_f64(field, f)),
                            );
                        }
                    }
                    return Ok(Vector::NumericVec(out));
                }
                let mut out: Vec<Option<Decimal>> = Vec::with_capacity(chunk.len);
                for i in 0..chunk.len {
                    let s = arg.get_scalar(i, chunk.dict);
                    if s.is_null() {
                        out.push(None);
                    } else {
                        let ns = scalar_to_timestamp(s)?.unwrap_or(0);
                        out.push(Some(Decimal::from_i64(tz::extract_from_instant(
                            field, ns, &zone,
                        )?)));
                    }
                }
                return Ok(Vector::NumericVec(out));
            }
            if field.trim().eq_ignore_ascii_case("julian") {
                let date_only = child_ty == SqlType::Date;
                let mut out: Vec<Option<Decimal>> = Vec::with_capacity(chunk.len);
                for i in 0..chunk.len {
                    let s = arg.get_scalar(i, chunk.dict);
                    if s.is_null() {
                        out.push(None);
                    } else {
                        let ns = scalar_to_timestamp(s)?.unwrap_or(0);
                        out.push(Some(super::super::value::pg_julian_numeric(ns, date_only)));
                    }
                }
                return Ok(Vector::NumericVec(out));
            }
            if extract_float_field(field, 0).is_some() {
                let mut out: Vec<Option<Decimal>> = Vec::with_capacity(chunk.len);
                for i in 0..chunk.len {
                    let s = arg.get_scalar(i, chunk.dict);
                    if s.is_null() {
                        out.push(None);
                    } else {
                        let ns = scalar_to_timestamp(s)?.unwrap_or(0);
                        out.push(
                            extract_float_field(field, ns)
                                .map(|f| extract_decimal_from_f64(field, f)),
                        );
                    }
                }
                return Ok(Vector::NumericVec(out));
            }
            // Resolve the field once per chunk, not once per row. The
            // old per-row `extract_part_ns` lowercased (and allocated)
            // the field and fully decomposed every timestamp — a
            // measured ~20 s over a 1B-row `GROUP BY hour` scan.
            // Keep the exact error timing: an invalid field only errors
            // when a non-NULL row is actually extracted; an all-NULL
            // chunk still returns all NULLs, as before.
            let parsed = ExtractPart::parse(field);
            let mut out = Vec::with_capacity(chunk.len);

            // Typed fast path for the common `extract(... FROM ts)`
            // where the argument is a plain timestamp column: no
            // `get_scalar` enum dispatch, no `scalar_to_timestamp`, and
            // time-of-day parts are pure arithmetic on the ns remainder.
            if let Vector::TimestampSlice(ts) = &arg {
                match &parsed {
                    Ok(part) => {
                        for &ns in ts.iter() {
                            if ns == TIMESTAMP_NULL {
                                out.push(None);
                            } else if child_ty == SqlType::Time {
                                out.push(Some(part.apply_time(ns)));
                            } else {
                                out.push(Some(part.apply(ns)));
                            }
                        }
                    }
                    Err(msg) => {
                        if ts.iter().any(|&ns| ns != TIMESTAMP_NULL) {
                            return Err(Error::Unsupported(msg.clone()));
                        }
                        // All NULL: legacy returned one NULL per row.
                        out.resize(chunk.len, None);
                    }
                }
                return Ok(Vector::NumericVec(
                    out.into_iter().map(|o| o.map(Decimal::from_i64)).collect(),
                ));
            }

            // Generic path (non-column arguments, text timestamps,
            // constants): identical semantics, no per-row field parse.
            for i in 0..chunk.len {
                let s = arg.get_scalar(i, chunk.dict);
                if s.is_null() {
                    out.push(None);
                } else {
                    let ns = scalar_to_timestamp(s)?.unwrap_or(0);
                    match &parsed {
                        Ok(part) => out.push(Some(if child_ty == SqlType::Time {
                            part.apply_time(ns)
                        } else {
                            part.apply(ns)
                        })),
                        Err(msg) => return Err(Error::Unsupported(msg.clone())),
                    }
                }
            }
            Ok(Vector::NumericVec(
                out.into_iter().map(|o| o.map(Decimal::from_i64)).collect(),
            ))
        }
        Expr::IsDistinctFrom {
            left,
            right,
            negated,
        } => {
            let lv = eval_expr(left, chunk)?;
            let rv = eval_expr(right, chunk)?;
            let mut out = Vec::with_capacity(chunk.len);
            for i in 0..chunk.len {
                let l = lv.get_scalar(i, chunk.dict);
                let r = rv.get_scalar(i, chunk.dict);
                let distinct = is_distinct_scalars(l, r, chunk.dict)?;
                out.push(Some(distinct != *negated));
            }
            Ok(Vector::BoolVec(out))
        }
        Expr::StrictNull { args, body, ty } => {
            // Review F11: evaluate each strict argument once
            // (plain columns/constants are borrowed/const vectors,
            // so this is free on the hot path) and the body once,
            // vectorised — no CASE, no per-row materialisation
            // when no argument row is NULL.
            let mut arg_vecs = Vec::with_capacity(args.len());
            for a in args {
                arg_vecs.push(eval_expr(a, chunk)?);
            }
            let null_row = |i: usize| {
                arg_vecs
                    .iter()
                    .any(|v| v.get_scalar(i, chunk.dict).is_null())
            };
            if !arg_vecs
                .iter()
                .any(|v| v.any_null_in(chunk.len, chunk.dict))
            {
                return eval_expr(body, chunk);
            }
            match eval_expr(body, chunk) {
                Ok(body_vec) => {
                    let mut values = Vec::with_capacity(chunk.len);
                    for i in 0..chunk.len {
                        if null_row(i) {
                            values.push(Value::Null);
                        } else {
                            values.push(cast_scalar(
                                body_vec.get_scalar(i, chunk.dict),
                                *ty,
                                chunk.dict,
                            )?);
                        }
                    }
                    build_typed_vector(values, *ty)
                }
                Err(_) => {
                    // The body errors somewhere (possibly on a
                    // NULL-argument row the guard must skip, as
                    // in the CASE fallback): evaluate the body
                    // per row only where every strict argument
                    // is non-NULL.
                    let mut values = Vec::with_capacity(chunk.len);
                    for i in 0..chunk.len {
                        if null_row(i) {
                            values.push(Value::Null);
                            continue;
                        }
                        let row = row_chunk(chunk, i);
                        let value = {
                            let v = eval_expr(body, &row)?;
                            cast_scalar(v.get_scalar(0, row.dict), *ty, row.dict)?
                        };
                        values.push(value);
                    }
                    build_typed_vector(values, *ty)
                }
            }
        }
        // Uncorrelated subqueries are rewritten to literals / IN lists by
        // the executor (`execute_query`) before any chunk evaluation;
        // reaching here means an internal call site skipped rewriting.
        Expr::ScalarSubquery { .. }
        | Expr::InSubquery { .. }
        | Expr::AnyAllSubquery { .. }
        | Expr::Exists { .. } => Err(Error::Unsupported(
            "subquery was not rewritten before evaluation (internal)".into(),
        )),
    }
}

/// Evaluate `expr` over `chunk`, but only *commit* rows for which
/// `keep(i)` holds: when the vectorised evaluation fails with division
/// by zero, fall back to per-row evaluation of the surviving rows
/// (exactly PostgreSQL's row-at-a-time semantics for the rows that
/// reach the result) and leave the other lanes NULL. Used by the
/// executor choke points that compute a WHERE mask before evaluating
/// projections, group keys, aggregate arguments and ORDER BY keys, so
/// `SELECT a/b FROM p WHERE b <> 0` no longer errors on a discarded
/// row. The fast path is untouched when no division by zero occurs.
pub fn eval_expr_for_rows<'a>(
    expr: &Expr,
    chunk: &ChunkView<'a>,
    keep: &dyn Fn(usize) -> bool,
) -> Result<Vector<'a>> {
    match eval_expr(expr, chunk) {
        Ok(v) => Ok(v),
        Err(e) if is_division_by_zero(&e) => {
            let mut values = vec![Value::Null; chunk.len];
            for (i, slot) in values.iter_mut().enumerate() {
                if !keep(i) {
                    continue;
                }
                let row = row_chunk(chunk, i);
                let v = eval_expr(expr, &row)?;
                *slot = v.get_scalar(0, row.dict).to_value(row.dict);
            }
            build_typed_vector(values, expr.ty())
        }
        Err(e) => Err(e),
    }
}

/// One-row tri-state evaluation with PostgreSQL AND/OR short-circuit:
/// the right operand of `AND` is not evaluated for a row the left
/// operand already rejects (and symmetrically for `OR`), so a guarded
/// division (`b <> 0 AND a/b > 1`) only errors on rows that reach it.
/// Only used as the division-by-zero fallback of [`eval_tri_for_rows`].
fn tri_eval_row(expr: &Expr, row: &ChunkView<'_>) -> Result<i8> {
    match expr {
        Expr::Binary {
            op: BinaryOp::And,
            left,
            right,
            ..
        } => {
            let l = tri_eval_row(left, row)?;
            if l == 0 {
                return Ok(0);
            }
            let r = tri_eval_row(right, row)?;
            Ok(match and3(tri_bool(l), tri_bool(r)) {
                Some(true) => 1,
                Some(false) => 0,
                None => -1,
            })
        }
        Expr::Binary {
            op: BinaryOp::Or,
            left,
            right,
            ..
        } => {
            let l = tri_eval_row(left, row)?;
            if l == 1 {
                return Ok(1);
            }
            let r = tri_eval_row(right, row)?;
            Ok(match (l, r) {
                (1, _) | (_, 1) => 1,
                (0, 0) => 0,
                _ => -1,
            })
        }
        Expr::Unary {
            op: UnaryOp::Not,
            expr,
            ..
        } => Ok(match tri_eval_row(expr, row)? {
            1 => 0,
            0 => 1,
            _ => -1,
        }),
        Expr::Binary {
            op, left, right, ..
        } if matches!(
            op,
            BinaryOp::Eq
                | BinaryOp::NotEq
                | BinaryOp::Lt
                | BinaryOp::LtEq
                | BinaryOp::Gt
                | BinaryOp::GtEq
        ) =>
        {
            let lv = eval_expr(left, row)?;
            let rv = eval_expr(right, row)?;
            let t = generic_cmp_tri(*op, &lv, &rv, left.ty(), right.ty(), row)?;
            Ok(t.first().copied().unwrap_or(-1))
        }
        _ => {
            let t = eval_tri(expr, row)?;
            Ok(t.first().copied().unwrap_or(-1))
        }
    }
}

/// [`eval_tri`] with the division-by-zero deferral of
/// [`eval_expr_for_rows`]: rows `keep(i)` rejects are never evaluated
/// (their lanes read NULL, which the WHERE mask treats as dropped),
/// and AND/OR short-circuit per evaluated row. Used for WHERE masks,
/// where the predicate itself executes for every scanned row that is
/// not tombstoned.
pub fn eval_tri_for_rows(
    expr: &Expr,
    chunk: &ChunkView<'_>,
    keep: &dyn Fn(usize) -> bool,
) -> Result<Vec<i8>> {
    match eval_tri(expr, chunk) {
        Ok(t) => Ok(t),
        Err(e) if is_division_by_zero(&e) => {
            let mut out = vec![-1i8; chunk.len];
            for (i, slot) in out.iter_mut().enumerate() {
                if !keep(i) {
                    continue;
                }
                let row = row_chunk(chunk, i);
                *slot = tri_eval_row(expr, &row)?;
            }
            Ok(out)
        }
        Err(e) => Err(e),
    }
}

fn eval_binary(
    op: BinaryOp,
    lv: &Vector<'_>,
    rv: &Vector<'_>,
    left_ty: SqlType,
    right_ty: SqlType,
    result_ty: SqlType,
    chunk: &ChunkView<'_>,
) -> Result<Vector<'static>> {
    // Typed kernels first: comparisons and arithmetic over typed
    // columns never build per-row `Value` s. Zoned/interval types skip
    // the kernels (they compare/convert through the session zone);
    // the scalar path below implements their semantics exactly.
    let zoned = matches!(
        (left_ty, right_ty, result_ty),
        (
            SqlType::Time | SqlType::TimestampTz | SqlType::Interval,
            _,
            _
        ) | (
            _,
            SqlType::Time | SqlType::TimestampTz | SqlType::Interval,
            _
        ) | (
            _,
            _,
            SqlType::Time | SqlType::TimestampTz | SqlType::Interval
        )
    );
    if zoned {
        let mut values = Vec::with_capacity(chunk.len);
        for i in 0..chunk.len {
            values.push(apply_binary_scalar(
                op,
                lv.get_scalar(i, chunk.dict),
                rv.get_scalar(i, chunk.dict),
                left_ty,
                right_ty,
                result_ty,
                chunk.dict,
            )?);
        }
        return build_typed_vector(values, result_ty);
    }
    if matches!(
        op,
        BinaryOp::Eq
            | BinaryOp::NotEq
            | BinaryOp::Lt
            | BinaryOp::LtEq
            | BinaryOp::Gt
            | BinaryOp::GtEq
    ) {
        if let Some(tri) = cmp_tri(op, lv, rv, chunk)? {
            return Ok(tri_to_boolvec(tri));
        }
    } else if matches!(
        op,
        BinaryOp::Plus | BinaryOp::Minus | BinaryOp::Multiply | BinaryOp::Divide | BinaryOp::Modulo
    ) {
        if let Some(r) = typed_arith(op, lv, rv, left_ty, right_ty, result_ty, chunk.len) {
            return r;
        }
    }
    let mut values = Vec::with_capacity(chunk.len);
    for i in 0..chunk.len {
        values.push(apply_binary_scalar(
            op,
            lv.get_scalar(i, chunk.dict),
            rv.get_scalar(i, chunk.dict),
            left_ty,
            right_ty,
            result_ty,
            chunk.dict,
        )?);
    }
    build_typed_vector(values, result_ty)
}

fn eval_in_list(
    lv: &Vector<'_>,
    elems: &[Vector<'_>],
    negated: bool,
    chunk: &ChunkView<'_>,
) -> Result<Vector<'static>> {
    // Symbol IN-list fast path with constant text elements.
    if let Some(sym_slice) = lv.as_symbol_slice() {
        enum Resolved {
            Null,
            Unknown,
            Idx(u32),
        }
        let mut resolved: Vec<Resolved> = Vec::with_capacity(elems.len());
        let mut all_const = true;
        for e in elems {
            match e.const_scalar() {
                Some(ScalarRef::Null) => resolved.push(Resolved::Null),
                Some(ScalarRef::Text(t)) => match chunk.dict.resolve(t) {
                    Some(idx) => resolved.push(Resolved::Idx(idx)),
                    None => resolved.push(Resolved::Unknown),
                },
                Some(ScalarRef::Symbol(idx)) => resolved.push(Resolved::Idx(idx)),
                _ => {
                    all_const = false;
                    break;
                }
            }
        }
        if all_const {
            let saw_null_elem = resolved.iter().any(|r| matches!(r, Resolved::Null));
            let mut out = Vec::with_capacity(sym_slice.len());
            for &idx in sym_slice {
                if idx == SYMBOL_NULL {
                    // Empty list: identity (FALSE / TRUE) wins over the
                    // NULL left operand, as in PostgreSQL.
                    out.push(if elems.is_empty() {
                        Some(negated)
                    } else {
                        None
                    });
                    continue;
                }
                let found = resolved
                    .iter()
                    .any(|r| matches!(r, Resolved::Idx(x) if *x == idx));
                // SQL: no match + a NULL element in the list => NULL
                // (for both IN and NOT IN).
                out.push(if found {
                    Some(!negated)
                } else if saw_null_elem {
                    None
                } else {
                    Some(negated)
                });
            }
            return Ok(Vector::BoolVec(out));
        }
    }
    let mut out = Vec::with_capacity(chunk.len);
    for i in 0..chunk.len {
        let left = lv.get_scalar(i, chunk.dict);
        if left.is_null() {
            // Empty list: `x IN (∅)` is FALSE / `x NOT IN (∅)` TRUE
            // even for NULL x (PostgreSQL empty-set identity).
            out.push(if elems.is_empty() {
                Some(negated)
            } else {
                None
            });
            continue;
        }
        let mut found = false;
        let mut saw_null = false;
        for e in elems {
            let cand = e.get_scalar(i, chunk.dict);
            if cand.is_null() {
                saw_null = true;
                continue;
            }
            if let Ok(Some(Ordering::Equal)) = compare_scalars(left, cand, chunk.dict) {
                found = true;
                break;
            }
        }
        out.push(if found {
            Some(!negated)
        } else if saw_null {
            None
        } else {
            Some(negated)
        });
    }
    Ok(Vector::BoolVec(out))
}
