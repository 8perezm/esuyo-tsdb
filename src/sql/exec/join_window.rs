use super::*;

/// Execute a `WINDOW JOIN` select (design the window-join design notes): one
/// output row per left row, aggregates over the right rows in the
/// time window around it (plus the prevailing row for `WJ`).
pub(super) fn execute_window_join(
    engine: &crate::Engine,
    plan: &SelectPlan,
    dict: &Arc<SymSnapshot>,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<ResultSet> {
    let prof = exec_profile_enabled();
    let t_prof = prof.then(std::time::Instant::now);
    let dict_ref: &SymSnapshot = dict.as_ref();
    let source = plan
        .source
        .as_ref()
        .ok_or_else(|| Error::Unsupported("WINDOW JOIN plan missing source".into()))?;
    let SourcePlan::Join {
        left,
        right,
        join_type,
        on,
        using,
        window: Some(w),
        ..
    } = source.as_ref()
    else {
        return Err(Error::Unsupported(
            "WINDOW JOIN plan missing window spec".into(),
        ));
    };
    if *join_type != JoinType::Window || !using.is_empty() {
        return Err(Error::Unsupported(
            "WINDOW JOIN plan shape unexpected".into(),
        ));
    }
    let left_out = source_output_columns(engine, left)?;
    let right_out = source_output_columns(engine, right)?;
    let lwidth = w.left_width;
    let rwidth = right_out.len();
    if left_out.len() != lwidth {
        return Err(Error::Unsupported(
            "WINDOW JOIN left width mismatch (internal)".into(),
        ));
    }

    // Equality keys from ON (...) (validated by the planner; repeated
    // here so a hand-built plan cannot slip a residual through).
    let side_of = |e: &Expr| -> (bool, bool) {
        let cols = expr_column_set(e);
        let any_left = cols.iter().any(|&c| c < lwidth);
        let any_right = cols.iter().any(|&c| c >= lwidth);
        (!any_right, !any_left)
    };
    let mut keys: Vec<(Expr, Expr)> = Vec::new();
    if let Some(on_expr) = on {
        let mut conjuncts: Vec<&Expr> = Vec::new();
        collect_conjuncts(on_expr, &mut conjuncts);
        for conj in conjuncts {
            if matches!(conj, Expr::Literal(Value::Bool(true))) {
                continue;
            }
            match conj {
                Expr::Binary {
                    op: BinaryOp::Eq,
                    left: a,
                    right: b,
                    ..
                } => {
                    let (l_only_a, r_only_a) = side_of(a);
                    let (l_only_b, r_only_b) = side_of(b);
                    let has_a = !expr_column_set(a).is_empty();
                    let has_b = !expr_column_set(b).is_empty();
                    if has_a && has_b && l_only_a && r_only_b {
                        keys.push(((**a).clone(), (**b).clone()));
                    } else if has_a && has_b && r_only_a && l_only_b {
                        keys.push(((**b).clone(), (**a).clone()));
                    } else {
                        return Err(Error::Unsupported(
                            "WINDOW JOIN ON (...) supports only equality keys between the \
                             left and right sides"
                                .to_string(),
                        ));
                    }
                }
                _ => {
                    return Err(Error::Unsupported(
                        "WINDOW JOIN ON (...) supports only equality keys between the \
                         left and right sides"
                            .to_string(),
                    ))
                }
            }
        }
    }

    // WHERE conjuncts: left-only/constant push to the left side,
    // right-only push to the right side (before grouping/window
    // membership/prevailing), mixed is an error.
    let right_map: Vec<Option<usize>> = (0..lwidth + rwidth)
        .map(|i| if i >= lwidth { Some(i - lwidth) } else { None })
        .collect();
    let mut left_preds: Vec<Expr> = Vec::new();
    let mut right_preds: Vec<Expr> = Vec::new();
    for conj in where_conjuncts(plan) {
        let cols = expr_column_set(&conj);
        let any_left = cols.iter().any(|&c| c < lwidth);
        let any_right = cols.iter().any(|&c| c >= lwidth);
        if any_left && any_right {
            return Err(Error::Unsupported(
                "WINDOW JOIN WHERE conjuncts must reference only one side".to_string(),
            ));
        }
        if any_right {
            right_preds.push(remap_expr_columns(&conj, &right_map));
        } else {
            left_preds.push(conj);
        }
    }

    // Needed columns per side.
    let mut left_needed: std::collections::HashSet<usize> = plan
        .referenced_columns
        .iter()
        .copied()
        .filter(|&p| p < lwidth)
        .collect();
    let mut right_needed: std::collections::HashSet<usize> = plan
        .referenced_columns
        .iter()
        .copied()
        .filter(|&p| p >= lwidth)
        .map(|p| p - lwidth)
        .collect();
    for (le, re) in &keys {
        left_needed.extend(expr_column_set(le).into_iter().filter(|&c| c < lwidth));
        right_needed.extend(
            expr_column_set(re)
                .into_iter()
                .filter(|&c| c >= lwidth)
                .map(|c| c - lwidth),
        );
    }
    left_needed.extend(
        expr_column_set(&w.left_time)
            .into_iter()
            .filter(|&c| c < lwidth),
    );
    right_needed.extend(
        expr_column_set(&w.right_time)
            .into_iter()
            .filter(|&c| c >= lwidth)
            .map(|c| c - lwidth),
    );
    for def in &plan.aggregates {
        if let Some(arg) = &def.arg {
            for c in expr_column_set(arg) {
                if c < lwidth {
                    left_needed.insert(c);
                } else {
                    right_needed.insert(c - lwidth);
                }
            }
        }
    }

    let left_rel = execute_source(engine, left, &left_needed, &left_preds, dict, now_ns, stats)?;
    stats.materialised_join_rows += left_rel.len as u64;
    if let Some(t) = t_prof {
        crate::log_line!(
            "[exec-profile] wj_entry left_ms={:.1}",
            t.elapsed().as_secs_f64() * 1e3
        );
    }

    // Direct typed path (the materialised path below remains the
    // fallback for every shape it does not cover): single symbol key,
    // plain-column times/arguments, base-table right side located
    // through its group/parted indexes — no per-row `Value` s, no
    // key hashing, no re-sorting of already-ordered sequences.
    if right_preds.is_empty() {
        if let Some(result) = try_window_join_direct(
            engine, plan, right, &keys, &left_rel, lwidth, &right_out, dict_ref, now_ns, stats,
        ) {
            let agg_store = result?;
            let finished = finish_window_join(
                plan,
                &left_rel,
                lwidth,
                &|i| agg_store.row(i),
                dict_ref,
                now_ns,
                stats,
            );
            if let Some(t) = t_prof {
                crate::log_line!(
                    "[exec-profile] wj_entry total_ms={:.1}",
                    t.elapsed().as_secs_f64() * 1e3
                );
            }
            return finished;
        }
    }

    let right_rel = execute_source(
        engine,
        right,
        &right_needed,
        &right_preds,
        dict,
        now_ns,
        stats,
    )?;

    // Per-row keys and times on both sides.
    let mut left_key_vals: Vec<Vec<Value>> = Vec::with_capacity(keys.len());
    for (le, _) in &keys {
        left_key_vals.push(eval_over_relation(
            &left_rel,
            le,
            dict_ref,
            now_ns,
            stats.cancel_token(),
        )?);
    }
    let mut right_key_vals: Vec<Vec<Value>> = Vec::with_capacity(keys.len());
    for (_, re) in &keys {
        let local = remap_expr_columns(re, &right_map);
        right_key_vals.push(eval_over_relation(
            &right_rel,
            &local,
            dict_ref,
            now_ns,
            stats.cancel_token(),
        )?);
    }
    let left_times: Vec<Option<i64>> = eval_over_relation(
        &left_rel,
        &w.left_time,
        dict_ref,
        now_ns,
        stats.cancel_token(),
    )?
    .iter()
    .map(value_to_ts)
    .collect();
    let right_time_local = remap_expr_columns(&w.right_time, &right_map);
    let right_times: Vec<Option<i64>> = eval_over_relation(
        &right_rel,
        &right_time_local,
        dict_ref,
        now_ns,
        stats.cancel_token(),
    )?
    .iter()
    .map(value_to_ts)
    .collect();

    let transpose_keys = |key_vals: &[Vec<Value>], n: usize| -> Vec<Option<Vec<KeyVal>>> {
        if key_vals.is_empty() {
            return vec![Some(Vec::new()); n];
        }
        let mut out: Vec<Option<Vec<KeyVal>>> = Vec::with_capacity(n);
        let mut iters: Vec<std::slice::Iter<'_, Value>> =
            key_vals.iter().map(|c| c.iter()).collect();
        for _ in 0..n {
            let mut key: Vec<KeyVal> = Vec::with_capacity(key_vals.len());
            let mut has_null = false;
            for it in iters.iter_mut() {
                let kv = asof_key_val(it.next().expect("key column length mismatch"));
                if kv == KeyVal::Null {
                    has_null = true;
                }
                key.push(kv);
            }
            out.push(if has_null { None } else { Some(key) });
        }
        out
    };
    let left_keys = transpose_keys(&left_key_vals, left_rel.len);
    let right_keys = transpose_keys(&right_key_vals, right_rel.len);

    // Typed aggregate arguments over the right relation.
    let mut wargs: Vec<WArg> = Vec::with_capacity(plan.aggregates.len());
    // Second operands (financial aggregates / percentile fractions),
    // evaluated over the right relation the same way. An extra
    // argument referencing the left side cannot be evaluated per
    // right row (the planner rejects it for `arg` already; mirror
    // that here so a hand-built plan cannot slip different semantics
    // in through `extra_args`).
    let mut warg_extras: Vec<Vec<WArg>> = Vec::with_capacity(plan.aggregates.len());
    for def in &plan.aggregates {
        match &def.arg {
            None => wargs.push(WArg::None),
            Some(arg) => {
                let local = remap_expr_columns(arg, &right_map);
                wargs.push(eval_warg(
                    &right_rel,
                    &local,
                    arg.ty(),
                    dict_ref,
                    now_ns,
                    stats.cancel_token(),
                )?);
            }
        }
        let mut extras: Vec<WArg> = Vec::with_capacity(def.extra_args.len());
        for extra in &def.extra_args {
            if expr_column_set(extra).iter().any(|&c| c < lwidth) {
                return Err(Error::Unsupported(
                    "WINDOW JOIN aggregate arguments may reference only right-side \
                     columns (left-side values belong outside the aggregate)"
                        .to_string(),
                ));
            }
            let local = remap_expr_columns(extra, &right_map);
            extras.push(eval_warg(
                &right_rel,
                &local,
                extra.ty(),
                dict_ref,
                now_ns,
                stats.cancel_token(),
            )?);
        }
        warg_extras.push(extras);
    }

    // Group right rows by key (NULL time/key rows are in no set and
    // never prevailing), then attach left rows with valid key+time.
    let mut groups: HashMap<Vec<KeyVal>, WGroup> = HashMap::new();
    for j in 0..right_rel.len {
        if j & (CHUNK_ROWS - 1) == 0 {
            stats.check_cancel()?;
        }
        if right_times[j].is_none() {
            continue;
        }
        let Some(key) = &right_keys[j] else {
            continue;
        };
        groups
            .entry(key.clone())
            .or_insert_with(|| WGroup {
                rows: Vec::new(),
                times: Vec::new(),
                lefts: Vec::new(),
            })
            .rows
            .push(j);
    }
    for g in groups.values_mut() {
        g.rows.sort_by(|&a, &b| {
            let ta = right_times[a].unwrap_or(i64::MIN);
            let tb = right_times[b].unwrap_or(i64::MIN);
            ta.cmp(&tb).then_with(|| a.cmp(&b))
        });
        g.times = g
            .rows
            .iter()
            .map(|&j| right_times[j].unwrap_or(i64::MIN))
            .collect();
    }
    for i in 0..left_rel.len {
        if i & (CHUNK_ROWS - 1) == 0 {
            stats.check_cancel()?;
        }
        if let (Some(t), Some(key)) = (left_times[i], &left_keys[i]) {
            groups
                .entry(key.clone())
                .or_insert_with(|| WGroup {
                    rows: Vec::new(),
                    times: Vec::new(),
                    lefts: Vec::new(),
                })
                .lefts
                .push((i, t));
        }
    }
    for g in groups.values_mut() {
        g.lefts
            .sort_by(|&a, &b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    }

    // Per-left-row aggregate values; `None` = empty set (NULL
    // keys/times, missing groups), finalized in `finish_window_join`.
    let mut agg_results: Vec<Option<Vec<Value>>> = vec![None; left_rel.len];

    // Sweep groups in parallel; results are per-left-row, so the
    // thread count cannot change them.
    let cancel_token = stats.cancel_token.clone();
    let defs: &[AggregateDef] = &plan.aggregates;
    let stmt_ctx = super::super::stmt_context::StmtContext::capture();
    let per_group: Vec<Vec<(usize, Vec<Value>)>> = groups
        .into_values()
        .collect::<Vec<WGroup>>()
        .into_par_iter()
        .map(|g| {
            let _ctx_guard = stmt_ctx.enter();
            sweep_window_group(
                &g,
                w,
                defs,
                &wargs,
                &warg_extras,
                dict_ref,
                cancel_token.as_deref(),
            )
        })
        .collect::<Result<Vec<_>>>()?;
    for res in per_group {
        for (i, vals) in res {
            agg_results[i] = Some(vals);
        }
    }

    finish_window_join(
        plan,
        &left_rel,
        lwidth,
        &|i| agg_results.get(i).and_then(|a| a.as_deref()),
        dict_ref,
        now_ns,
        stats,
    )
}

/// One classified projection item for the typed finish builder.
enum WjProj {
    Agg(usize),
    Bare(usize),
    Lit(Value),
}

/// Typed WINDOW JOIN finish for the common shape (no DISTINCT /
/// ORDER BY; projection items are bare left columns, aggregates or
/// literals): builds the result columns directly in parallel chunks
/// from the per-row aggregate values, skipping the per-row
/// `Entry`/`Vec<Value>` materialisation and the text round-trip for
/// bare symbol columns (dictionary ids are pushed directly, so no
/// per-row string allocation or arena lock). Returns `None` for any
/// other shape; the caller falls back to the generic Entry path.
fn try_build_window_join_columns<'s>(
    plan: &SelectPlan,
    left_rel: &Relation,
    bare_cols: &[Expr],
    agg_at: &(dyn Fn(usize) -> Option<&'s [Value]> + Sync),
    empty_vals: &[Value],
    dict_ref: &SymSnapshot,
    now_ns: i64,
    stats: &ExecStats,
) -> Option<Result<ResultSet>> {
    let prof = exec_profile_enabled();
    let t_prof = prof.then(std::time::Instant::now);
    if plan.distinct || !plan.order_by.is_empty() {
        return None;
    }
    let mut projs: Vec<WjProj> = Vec::with_capacity(plan.projection.len());
    for item in &plan.projection {
        match &item.expr {
            Expr::Aggregate { id, .. } => projs.push(WjProj::Agg(*id)),
            Expr::Literal(v) => projs.push(WjProj::Lit(v.clone())),
            e => {
                let pos = bare_cols.iter().position(|g| g == e)?;
                projs.push(WjProj::Bare(pos));
            }
        }
    }
    let bare_idx = |pos: usize| -> Option<usize> {
        match bare_cols.get(pos) {
            Some(Expr::Column { idx, .. }) => Some(*idx),
            _ => None,
        }
    };
    let types = plan.output_types();
    // Bare symbol columns (non-overlay snapshots) ride as dictionary
    // ids straight into a Symbol-encoded result column.
    let sym_fast: Vec<bool> = projs
        .iter()
        .enumerate()
        .map(|(ci, p)| {
            matches!(p, WjProj::Bare(pos) if types.get(ci) == Some(&SqlType::Symbol)
                && !dict_ref.has_overlay()
                && bare_idx(*pos).is_some_and(|b| matches!(left_rel.cols.get(b), Some(RelCol::Symbol(_)))))
        })
        .collect();

    // Kept row indexes (HAVING filter), in left-relation order.
    let cancel = stats.cancel_token();
    let stmt_ctx = super::super::stmt_context::StmtContext::capture();
    let kept_opts: Vec<Option<u32>> = match (0..left_rel.len)
        .into_par_iter()
        .map(|i| -> Result<Option<u32>> {
            let _ctx_guard = stmt_ctx.enter();
            if i & (CHUNK_ROWS - 1) == 0 {
                check_token(cancel)?;
            }
            let agg = agg_at(i);
            if let Some(having) = &plan.having {
                let key_values: Vec<Value> = bare_cols
                    .iter()
                    .map(|c| match c {
                        Expr::Column { idx, .. } => left_rel
                            .cols
                            .get(*idx)
                            .map(|col| relcol_get_value(col, i, dict_ref))
                            .unwrap_or(Value::Null),
                        _ => Value::Null,
                    })
                    .collect();
                let agg_values: &[Value] = agg.unwrap_or(empty_vals);
                let verdict =
                    eval_group_expr(having, bare_cols, &key_values, agg_values, dict_ref, now_ns)?;
                if !matches!(verdict, Value::Bool(true)) {
                    return Ok(None);
                }
            }
            u32::try_from(i)
                .map(Some)
                .map_err(|_| Error::Overflow("window join row index overflow".into()))
        })
        .collect::<Result<Vec<Option<u32>>>>()
    {
        Ok(v) => v,
        Err(e) => return Some(Err(e)),
    };
    let mut kept: Vec<u32> = kept_opts.into_iter().flatten().collect();
    if plan.offset >= kept.len() {
        kept.clear();
    } else {
        if plan.offset > 0 {
            kept.drain(0..plan.offset);
        }
        if let Some(limit) = plan.limit {
            kept.truncate(limit);
        }
    }

    if let Some(t) = t_prof {
        crate::log_line!(
            "[exec-profile] wj_finish kept_ms={:.1}",
            t.elapsed().as_secs_f64() * 1e3
        );
    }
    let empty_col = |ci: usize| -> ResultColumn {
        if sym_fast[ci] {
            ResultColumn::Symbol {
                ids: Vec::new(),
                symbols: dict_ref.shared_arena(),
                len: dict_ref.len(),
            }
        } else {
            ResultColumn::empty_for_type(types[ci])
        }
    };
    let chunk_rows = (kept.len() / 64).max(8192);
    let chunk_cols: Vec<Vec<ResultColumn>> =
        match kept
            .par_chunks(chunk_rows)
            .map(|chunk| -> Result<Vec<ResultColumn>> {
                let _ctx_guard = stmt_ctx.enter();
                let mut columns: Vec<ResultColumn> = (0..types.len()).map(&empty_col).collect();
                for column in &mut columns {
                    column.reserve(chunk.len());
                }
                let mut sym_side: Vec<Option<Vec<Option<u32>>>> = sym_fast
                    .iter()
                    .map(|&f| {
                        if f {
                            Some(Vec::with_capacity(chunk.len()))
                        } else {
                            None
                        }
                    })
                    .collect();
                for &li in chunk {
                    let i = li as usize;
                    let agg_row = agg_at(i);
                    for (ci, proj) in projs.iter().enumerate() {
                        match proj {
                            WjProj::Agg(id) => {
                                let v = agg_row.and_then(|r| r.get(*id)).cloned().unwrap_or_else(
                                    || empty_vals.get(*id).cloned().unwrap_or(Value::Null),
                                );
                                columns[ci].append_value(v)?;
                            }
                            WjProj::Lit(v) => {
                                columns[ci].append_value(v.clone())?;
                            }
                            WjProj::Bare(pos) => {
                                let col = bare_idx(*pos).and_then(|b| left_rel.cols.get(b));
                                if let Some(side) = sym_side[ci].as_mut() {
                                    let id = match col {
                                        Some(RelCol::Symbol(v)) => match v.get(i).copied() {
                                            Some(id)
                                                if id != SYMBOL_NULL
                                                    && (id as usize) < dict_ref.len() =>
                                            {
                                                Some(id)
                                            }
                                            _ => None,
                                        },
                                        _ => None,
                                    };
                                    side.push(id);
                                } else if let Some(col) = col {
                                    let v = relcol_get_value(col, i, dict_ref);
                                    columns[ci].append_value(v)?;
                                } else {
                                    columns[ci].append_value(Value::Null)?;
                                }
                            }
                        }
                    }
                }
                for (ci, side) in sym_side.iter_mut().enumerate() {
                    if let Some(ids) = side.take() {
                        columns[ci] = ResultColumn::from_symbol_ids(ids, dict_ref);
                    }
                }
                Ok(columns)
            })
            .collect::<Result<Vec<_>>>()
        {
            Ok(v) => v,
            Err(e) => return Some(Err(e)),
        };
    if let Some(t) = t_prof {
        crate::log_line!(
            "[exec-profile] wj_finish chunks_ms={:.1}",
            t.elapsed().as_secs_f64() * 1e3
        );
    }
    let mut columns: Vec<ResultColumn> = (0..types.len()).map(&empty_col).collect();
    for column in &mut columns {
        column.reserve(kept.len());
    }
    // Merge chunk columns into the finals in parallel across
    // output columns (each column's pieces stay in chunk order).
    let mut pieces: Vec<Vec<ResultColumn>> = (0..types.len())
        .map(|_| Vec::with_capacity(chunk_cols.len()))
        .collect();
    for chunk in chunk_cols {
        for (ci, src) in chunk.into_iter().enumerate() {
            pieces[ci].push(src);
        }
    }
    let merge_results: Vec<Result<()>> = columns
        .par_iter_mut()
        .zip(pieces.into_par_iter())
        .map(|(dst, col_pieces)| {
            for src in col_pieces {
                merge_result_column(dst, src)?;
            }
            Ok(())
        })
        .collect();
    for res in merge_results {
        if let Err(e) = res {
            return Some(Err(e));
        }
    }
    if let Some(t) = t_prof {
        crate::log_line!(
            "[exec-profile] wj_finish total_ms={:.1}",
            t.elapsed().as_secs_f64() * 1e3
        );
    }
    Some(Ok(ResultSet {
        column_names: plan.output_names(),
        columns,
        column_oids: wire_oids_for_query(&plan.output_names(), &types),
        column_types: types,
    }))
}

/// Shared WINDOW JOIN finalisation: project per left row in parallel
/// (bare left columns are the synthetic group keys; `None` aggregate
/// slots are the empty set), then HAVING / DISTINCT / ORDER BY /
/// LIMIT as usual, and build the columnar result in parallel chunks.
fn finish_window_join<'s>(
    plan: &SelectPlan,
    left_rel: &Relation,
    lwidth: usize,
    agg_at: &(dyn Fn(usize) -> Option<&'s [Value]> + Sync),
    dict_ref: &SymSnapshot,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Result<ResultSet> {
    let empty_vals: Vec<Value> = plan
        .aggregates
        .iter()
        .map(|def| wstate_finalize(&wstate_new(def), def, &WArg::None, &[], &[], dict_ref))
        .collect::<Result<Vec<Value>>>()?;
    let bare_cols = collect_bare_left_columns(plan, lwidth)?;
    if let Some(result) = try_build_window_join_columns(
        plan,
        left_rel,
        &bare_cols,
        agg_at,
        &empty_vals,
        dict_ref,
        now_ns,
        stats,
    ) {
        return result;
    }
    let cancel = stats.cancel_token();
    let stmt_ctx = super::super::stmt_context::StmtContext::capture();
    let mut entries: Vec<Entry> = (0..left_rel.len)
        .into_par_iter()
        .map(|i| -> Result<Option<Entry>> {
            let _ctx_guard = stmt_ctx.enter();
            if i & (CHUNK_ROWS - 1) == 0 {
                check_token(cancel)?;
            }
            let agg_values: &[Value] = agg_at(i).unwrap_or(&empty_vals);
            let key_values: Vec<Value> = bare_cols
                .iter()
                .map(|c| match c {
                    Expr::Column { idx, .. } => left_rel
                        .cols
                        .get(*idx)
                        .map(|col| relcol_get_value(col, i, dict_ref))
                        .unwrap_or(Value::Null),
                    _ => Value::Null,
                })
                .collect();
            if let Some(having) = &plan.having {
                let verdict = eval_group_expr(
                    having,
                    &bare_cols,
                    &key_values,
                    agg_values,
                    dict_ref,
                    now_ns,
                )?;
                if !matches!(verdict, Value::Bool(true)) {
                    return Ok(None);
                }
            }
            let mut values = Vec::with_capacity(plan.projection.len());
            for item in &plan.projection {
                values.push(eval_group_expr(
                    &item.expr,
                    &bare_cols,
                    &key_values,
                    agg_values,
                    dict_ref,
                    now_ns,
                )?);
            }
            let mut keys_out = Vec::with_capacity(plan.order_by.len());
            for item in &plan.order_by {
                keys_out.push(eval_group_expr(
                    &item.expr,
                    &bare_cols,
                    &key_values,
                    agg_values,
                    dict_ref,
                    now_ns,
                )?);
            }
            Ok(Some(Entry {
                values,
                keys: keys_out,
            }))
        })
        .collect::<Result<Vec<Option<Entry>>>>()?
        .into_iter()
        .flatten()
        .collect();
    if plan.distinct {
        entries = apply_distinct(entries);
    }
    sort_entries(&mut entries, &plan.order_by, dict_ref, stats.cancel_token())?;
    let entries = apply_offset_limit(entries, plan.offset, plan.limit);
    entries_to_result_set_par(plan, entries)
}

// ---------------------------------------------------------------------------
// Direct typed WINDOW JOIN path
// ---------------------------------------------------------------------------
//
// Covers the common shape (single SYMBOL equality key, plain-column
// designated timestamps on both sides, plain-column aggregate
// arguments over integer/float storage columns, base-table right
// side) without materialising the right side: per-key sequences are
// located through the partitions' group/parted indexes and read from
// the borrowed column slices, swept with two cursors per key, in
// parallel across keys. Anything outside the shape declines (`None`)
// to the materialised path above, which remains the correctness net
// for derived/CTE sides, expression arguments, multi-key/global
// joins, right-side WHERE filters and tombstoned partitions.

/// Owner keeping a borrowed column slice alive (disk: the partition
/// and its mmap; in-memory: the read guard held by the caller frame —
/// writers block behind it, so the buffers cannot move).
#[allow(dead_code)]
pub(super) enum WjOwner {
    Disk(Arc<crate::Partition>),
    Mem,
    /// Owned column buffers built by the grouped-partition
    /// transpose (see `wj_transpose_part`).
    OwnedI64(Arc<Vec<i64>>),
    OwnedI32(Arc<Vec<i32>>),
    OwnedI16(Arc<Vec<i16>>),
    OwnedF64(Arc<Vec<f64>>),
    OwnedF32(Arc<Vec<f32>>),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum WjKind {
    Long,
    Int,
    Short,
    Float,
    Real,
    /// Symbol dictionary ids (`u32` storage); only ever a key
    /// column, never an aggregate argument.
    Sym,
}

/// A typed column slice borrowed as (address, len) plus its owner —
/// the same pattern as the ASOF direct path's `TsData`, so the parts
/// stay `Sync` for the parallel sweeps.
pub(super) struct WjSlice {
    addr: usize,
    pub(super) len: usize,
    pub(super) kind: WjKind,
    _owner: WjOwner,
}

impl WjSlice {
    pub(super) fn i64s(s: &[i64], owner: WjOwner) -> Self {
        Self {
            addr: s.as_ptr() as usize,
            len: s.len(),
            kind: WjKind::Long,
            _owner: owner,
        }
    }
    pub(super) fn i32s(s: &[i32], owner: WjOwner) -> Self {
        Self {
            addr: s.as_ptr() as usize,
            len: s.len(),
            kind: WjKind::Int,
            _owner: owner,
        }
    }
    pub(super) fn i16s(s: &[i16], owner: WjOwner) -> Self {
        Self {
            addr: s.as_ptr() as usize,
            len: s.len(),
            kind: WjKind::Short,
            _owner: owner,
        }
    }
    pub(super) fn f64s(s: &[f64], owner: WjOwner) -> Self {
        Self {
            addr: s.as_ptr() as usize,
            len: s.len(),
            kind: WjKind::Float,
            _owner: owner,
        }
    }
    fn f32s(s: &[f32], owner: WjOwner) -> Self {
        Self {
            addr: s.as_ptr() as usize,
            len: s.len(),
            kind: WjKind::Real,
            _owner: owner,
        }
    }
    fn u32s(s: &[u32], owner: WjOwner) -> Self {
        Self {
            addr: s.as_ptr() as usize,
            len: s.len(),
            kind: WjKind::Sym,
            _owner: owner,
        }
    }

    pub(super) fn is_float(&self) -> bool {
        matches!(self.kind, WjKind::Float | WjKind::Real)
    }

    fn as_i64s(&self) -> &[i64] {
        // SAFETY: addr/len came from a live column slice held by
        // `owner` (or by the caller's in-memory read guard); the
        // owner travels with this slice for its whole lifetime and
        // snapshot storage is read-only for the query's duration.
        unsafe { std::slice::from_raw_parts(self.addr as *const i64, self.len) }
    }
    fn as_i32s(&self) -> &[i32] {
        // SAFETY: as `as_i64s`.
        unsafe { std::slice::from_raw_parts(self.addr as *const i32, self.len) }
    }
    fn as_i16s(&self) -> &[i16] {
        // SAFETY: as `as_i64s`.
        unsafe { std::slice::from_raw_parts(self.addr as *const i16, self.len) }
    }
    fn as_f64s(&self) -> &[f64] {
        // SAFETY: as `as_i64s`.
        unsafe { std::slice::from_raw_parts(self.addr as *const f64, self.len) }
    }
    fn as_f32s(&self) -> &[f32] {
        // SAFETY: as `as_i64s`.
        unsafe { std::slice::from_raw_parts(self.addr as *const f32, self.len) }
    }
    fn as_u32s(&self) -> &[u32] {
        // SAFETY: as `as_i64s`.
        unsafe { std::slice::from_raw_parts(self.addr as *const u32, self.len) }
    }

    /// Integer value at `pos` (`None` on the storage NULL sentinel).
    fn i128_at(&self, pos: usize) -> Option<i128> {
        match self.kind {
            WjKind::Long => {
                let v = self.as_i64s()[pos];
                (v != LONG_NULL).then_some(i128::from(v))
            }
            WjKind::Int => {
                let v = self.as_i32s()[pos];
                (v != i32::MIN).then_some(i128::from(v))
            }
            WjKind::Short => {
                let v = self.as_i16s()[pos];
                (v != i16::MIN).then_some(i128::from(v))
            }
            _ => None,
        }
    }

    /// Float value at `pos` (`None` on NaN, the storage NULL).
    fn f64_at(&self, pos: usize) -> Option<f64> {
        match self.kind {
            WjKind::Float => {
                let v = self.as_f64s()[pos];
                (!rel_float_is_null(v)).then_some(v)
            }
            WjKind::Real => {
                let v = self.as_f32s()[pos];
                (!v.is_nan()).then_some(f64::from(v))
            }
            _ => None,
        }
    }

    /// Hardware-prefetch the cache line holding element `pos`
    /// (a hint only; `pos` must be in bounds). Gather segments
    /// stride unpredictably for the hardware prefetcher, so the
    /// sweep issues these ahead of consumption.
    fn prefetch(&self, pos: usize) {
        #[cfg(target_arch = "x86_64")]
        {
            let elem = match self.kind {
                WjKind::Long | WjKind::Float => 8,
                WjKind::Int | WjKind::Real | WjKind::Sym => 4,
                WjKind::Short => 2,
            };
            // SAFETY: `pos` is a live position from a segment cursor
            // over this slice (held by `owner` for the query's
            // duration); a prefetch hint never faults regardless.
            unsafe {
                std::arch::x86_64::_mm_prefetch(
                    (self.addr + pos * elem) as *const i8,
                    std::arch::x86_64::_MM_HINT_T0,
                )
            };
        }
        #[cfg(not(target_arch = "x86_64"))]
        {
            let _ = pos;
        }
    }
}

pub(super) enum WjIndex {
    Grouped(Arc<crate::attributes::GroupIndex>),
    Parted(Arc<crate::attributes::PartedIndex>),
    /// One owned per-key buffer built by the grouped-partition
    /// transpose: `ts`/`args` hold only this key's rows (in the
    /// source partition's storage order), so the key's segment is
    /// the whole part (`start 0`).
    Owned(u32),
}

pub(super) struct WjPart {
    pub(super) ts: WjSlice,
    /// Deduped aggregate-argument columns, aligned with the slot list.
    args: Vec<WjSlice>,
    /// Per-FILTER-flag tri-state codes aligned with this part's rows
    /// (1 = flag TRUE, 0 = FALSE, 2 = NULL): one entry per deduped
    /// `first`/`last` FILTER flag, evaluated once over the part's
    /// rows. Empty when no aggregate carries a flag.
    flags: Vec<Vec<u8>>,
    /// Symbol column slice, present only when this part can be
    /// transposed (grouped index over the full partition storage).
    pub(super) sym: Option<WjSlice>,
    index: WjIndex,
}

/// One contiguous run of a key's right sequence inside a partition.
pub(super) enum WjSeg {
    /// Parted slice: positions `start..start+len`.
    Contig {
        part: usize,
        start: usize,
        len: usize,
    },
    /// Grouped index: `len` row positions at `addr` (owned by `gi`).
    Gather {
        part: usize,
        addr: usize,
        len: usize,
        gi: Arc<crate::attributes::GroupIndex>,
    },
}

impl WjSeg {
    pub(super) fn len(&self) -> usize {
        match self {
            WjSeg::Contig { len, .. } | WjSeg::Gather { len, .. } => *len,
        }
    }
    fn loc(&self, within: usize) -> (usize, usize) {
        match self {
            WjSeg::Contig { part, start, .. } => (*part, start + within),
            WjSeg::Gather {
                part,
                addr,
                len,
                gi,
            } => {
                let _keep = gi;
                // SAFETY: addr/len came from `GroupIndex::positions`
                // on `gi`, which this segment owns; the index (owned
                // vec or mmap) lives exactly as long as the segment.
                let poss = unsafe { std::slice::from_raw_parts(*addr as *const u32, *len) };
                (*part, poss[within] as usize)
            }
        }
    }
}

/// Sequential cursor over one key's concatenated segments.
struct WjCursor<'a> {
    segs: &'a [WjSeg],
    seg_i: usize,
    within: usize,
}

impl<'a> WjCursor<'a> {
    pub(super) fn new(segs: &'a [WjSeg]) -> Self {
        Self {
            segs,
            seg_i: 0,
            within: 0,
        }
    }
    fn peek_loc(&self) -> Option<(usize, usize)> {
        self.segs.get(self.seg_i).map(|s| s.loc(self.within))
    }
    fn peek_ts(&self, parts: &[WjPart]) -> Option<i64> {
        self.peek_loc()
            .map(|(part, pos)| parts[part].ts.as_i64s()[pos])
    }
    fn next_loc(&mut self) -> Option<(usize, usize)> {
        let r = self.peek_loc()?;
        self.within += 1;
        if let Some(seg) = self.segs.get(self.seg_i) {
            if self.within >= seg.len() {
                self.seg_i += 1;
                self.within = 0;
            }
        }
        Some(r)
    }
}

/// One owned column buffer for the grouped-partition transpose:
/// rows are pushed in storage order, so each key's buffer ends up
/// in exactly the order the grouped index's `positions` named.
enum WjOwnedData {
    I64(Vec<i64>),
    I32(Vec<i32>),
    I16(Vec<i16>),
    F64(Vec<f64>),
    F32(Vec<f32>),
}

struct WjOwnedCol {
    data: WjOwnedData,
}

impl WjOwnedCol {
    fn new_for(slice: &WjSlice, capacity: usize) -> Self {
        let data = match slice.kind {
            WjKind::Long => WjOwnedData::I64(Vec::with_capacity(capacity)),
            // `Sym` shares the `i32` buffer shape; the transpose only
            // ever builds argument/timestamp columns, never symbols.
            WjKind::Int | WjKind::Sym => WjOwnedData::I32(Vec::with_capacity(capacity)),
            WjKind::Short => WjOwnedData::I16(Vec::with_capacity(capacity)),
            WjKind::Float => WjOwnedData::F64(Vec::with_capacity(capacity)),
            WjKind::Real => WjOwnedData::F32(Vec::with_capacity(capacity)),
        };
        Self { data }
    }

    fn push_from(&mut self, slice: &WjSlice, pos: usize) {
        match (&mut self.data, slice.kind) {
            (WjOwnedData::I64(v), WjKind::Long) => v.push(slice.as_i64s()[pos]),
            (WjOwnedData::I32(v), WjKind::Int) => v.push(slice.as_i32s()[pos]),
            (WjOwnedData::I32(v), WjKind::Sym) => v.push(slice.as_u32s()[pos] as i32),
            (WjOwnedData::I16(v), WjKind::Short) => v.push(slice.as_i16s()[pos]),
            (WjOwnedData::F64(v), WjKind::Float) => v.push(slice.as_f64s()[pos]),
            (WjOwnedData::F32(v), WjKind::Real) => v.push(slice.as_f32s()[pos]),
            _ => unreachable!("owned column built for a different source kind"),
        }
    }

    pub(super) fn len(&self) -> usize {
        match &self.data {
            WjOwnedData::I64(v) => v.len(),
            WjOwnedData::I32(v) => v.len(),
            WjOwnedData::I16(v) => v.len(),
            WjOwnedData::F64(v) => v.len(),
            WjOwnedData::F32(v) => v.len(),
        }
    }

    fn into_slice(self) -> WjSlice {
        match self.data {
            WjOwnedData::I64(v) => {
                let arc = Arc::new(v);
                WjSlice::i64s(&arc, WjOwner::OwnedI64(Arc::clone(&arc)))
            }
            WjOwnedData::I32(v) => {
                let arc = Arc::new(v);
                WjSlice::i32s(&arc, WjOwner::OwnedI32(Arc::clone(&arc)))
            }
            WjOwnedData::I16(v) => {
                let arc = Arc::new(v);
                WjSlice::i16s(&arc, WjOwner::OwnedI16(Arc::clone(&arc)))
            }
            WjOwnedData::F64(v) => {
                let arc = Arc::new(v);
                WjSlice::f64s(&arc, WjOwner::OwnedF64(Arc::clone(&arc)))
            }
            WjOwnedData::F32(v) => {
                let arc = Arc::new(v);
                WjSlice::f32s(&arc, WjOwner::OwnedF32(Arc::clone(&arc)))
            }
        }
    }
}

/// Staging buffer for one key within one storage chunk of a
/// transposed partition.
struct WjOwnedPart {
    pub(super) key: u32,
    pub(super) ts: WjOwnedCol,
    args: Vec<WjOwnedCol>,
    /// Transposed FILTER-flag codes, aligned with the owned rows.
    flags: Vec<Vec<u8>>,
}

impl WjOwnedPart {
    pub(super) fn new(
        key: u32,
        ts: &WjSlice,
        args: &[WjSlice],
        nflags: usize,
        capacity: usize,
    ) -> Self {
        Self {
            key,
            ts: WjOwnedCol::new_for(ts, capacity),
            args: args
                .iter()
                .map(|s| WjOwnedCol::new_for(s, capacity))
                .collect(),
            flags: vec![Vec::with_capacity(capacity); nflags],
        }
    }

    pub(super) fn push_row(
        &mut self,
        ts: &WjSlice,
        args: &[WjSlice],
        flags: &[Vec<u8>],
        pos: usize,
    ) {
        self.ts.push_from(ts, pos);
        for (col, slice) in self.args.iter_mut().zip(args) {
            col.push_from(slice, pos);
        }
        for (dst, src) in self.flags.iter_mut().zip(flags) {
            dst.push(src[pos]);
        }
    }

    pub(super) fn len(&self) -> usize {
        self.ts.len()
    }

    fn into_wj_part(self) -> WjPart {
        let Self {
            key,
            ts,
            args,
            flags,
        } = self;
        WjPart {
            ts: ts.into_slice(),
            args: args.into_iter().map(WjOwnedCol::into_slice).collect(),
            flags,
            sym: None,
            index: WjIndex::Owned(key),
        }
    }
}

/// Transpose one grouped partition into per-key contiguous owned
/// parts, one per (storage-chunk, key) with rows present. Chunks
/// are scattered in parallel; within a chunk rows are visited in
/// storage order, which for the time-sorted partitions the direct
/// path admits is also time order — the same sequence the grouped
/// gather segment would have produced. Rows whose key is NULL,
/// at/above `dict_len`, or absent from `distinct` (no valid left
/// row carries it) can never match a swept left row and are
/// dropped. Chunk parts stay in chunk order, so concatenating
/// transposed parts in partition order preserves the per-key
/// sequence across partitions.
fn wj_transpose_part(
    part: &WjPart,
    key_pos_of_sid: &[i32],
    dict_len: usize,
    distinct: &[u32],
    cancel: Option<&CancelToken>,
) -> Result<Vec<WjPart>> {
    let syms = part
        .sym
        .as_ref()
        .expect("transposable part carries its symbol slice")
        .as_u32s();
    let rows = part.ts.len.min(syms.len());
    let nchunks = rows.div_ceil(CHUNK_ROWS);
    let stmt_ctx = super::super::stmt_context::StmtContext::capture();
    let per_chunk: Vec<Vec<WjPart>> = (0..nchunks)
        .into_par_iter()
        .map(|ci| -> Result<Vec<WjPart>> {
            let _ctx_guard = stmt_ctx.enter();
            check_token(cancel)?;
            let start = ci * CHUNK_ROWS;
            let end = (start + CHUNK_ROWS).min(rows);
            // Count first so every staging buffer is allocated at
            // its final size (no growth copies); the symbol slice
            // is cache-resident for the second pass.
            let key_pos_at = |pos: usize| -> Option<usize> {
                let sid = syms[pos];
                if sid == SYMBOL_NULL || (sid as usize) >= dict_len {
                    return None;
                }
                let kp = key_pos_of_sid[sid as usize];
                (kp >= 0).then_some(kp as usize)
            };
            let mut counts: Vec<u32> = vec![0; distinct.len()];
            for pos in start..end {
                if let Some(kp) = key_pos_at(pos) {
                    counts[kp] += 1;
                }
            }
            let mut staging: Vec<WjOwnedPart> = distinct
                .iter()
                .zip(&counts)
                .map(|(&sid, &cap)| {
                    WjOwnedPart::new(sid, &part.ts, &part.args, part.flags.len(), cap as usize)
                })
                .collect();
            for pos in start..end {
                if let Some(kp) = key_pos_at(pos) {
                    staging[kp].push_row(&part.ts, &part.args, &part.flags, pos);
                }
            }
            Ok(staging
                .into_iter()
                .filter(|p| p.len() > 0)
                .map(WjOwnedPart::into_wj_part)
                .collect())
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(per_chunk.into_iter().flatten().collect())
}

/// Transpose every large grouped part (see `wj_transpose_part`);
/// parted and small parts pass through untouched. Part order is
/// preserved, so per-key segment order is unchanged.
fn wj_transpose_parts(
    parts: Vec<WjPart>,
    key_pos_of_sid: &[i32],
    dict_len: usize,
    distinct: &[u32],
    cancel: Option<&CancelToken>,
) -> Result<Vec<WjPart>> {
    let mut out: Vec<WjPart> = Vec::with_capacity(parts.len());
    for part in parts {
        let transposable = matches!(part.index, WjIndex::Grouped(_))
            && part.ts.len >= 1024
            && part.sym.as_ref().is_some_and(|s| s.len == part.ts.len);
        if transposable {
            out.extend(wj_transpose_part(
                &part,
                key_pos_of_sid,
                dict_len,
                distinct,
                cancel,
            )?);
        } else {
            out.push(part);
        }
    }
    Ok(out)
}

#[derive(Clone, Copy)]
pub(super) enum WjVal {
    I(i128),
    F(f64),
    /// A NULL-valued row queued by a first/last kernel (#293).
    Null,
}

fn wj_val_cmp(a: WjVal, b: WjVal) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    match (a, b) {
        (WjVal::I(x), WjVal::I(y)) => x.cmp(&y),
        (WjVal::F(x), WjVal::F(y)) => x.partial_cmp(&y).unwrap_or(Ordering::Equal),
        _ => Ordering::Equal,
    }
}

fn wj_value(v: WjVal) -> Result<Value> {
    match v {
        // Integer slots only ever widen i16/i32/i64 storage, so this
        // conversion cannot fail today; error rather than clamp if a
        // future slot kind ever violates that (no silent truncation).
        WjVal::I(x) => i64::try_from(x)
            .map(Value::Long)
            .map_err(|_| Error::Overflow("window join integer value overflowed i64".into())),
        WjVal::F(x) => Ok(float_value(x)),
        WjVal::Null => Ok(Value::Null),
    }
}

/// Which sliding kernel an aggregate compiles to (slot = index into
/// the deduped argument-column list).
#[derive(Clone, Copy)]
enum WjSpec {
    CountStar,
    CountArg(usize),
    SumI(usize),
    SumF(usize),
    AvgI(usize),
    AvgF(usize),
    MinI(usize),
    MinF(usize),
    MaxI(usize),
    MaxF(usize),
    /// `(arg slot, FILTER flag index)`; `None` flag = every row competes.
    FirstI(usize, Option<usize>),
    FirstF(usize, Option<usize>),
    LastI(usize, Option<usize>),
    LastF(usize, Option<usize>),
}

/// Append-only deque over a plain `Vec` with a head index:
/// `push_back`/`pop_back` are sequential writes (cache-friendly,
/// unlike a ring buffer's wrapped slots) and `pop_front` just
/// advances the head, compacting occasionally. Same observable
/// semantics as the `VecDeque` the kernels used before.
struct WjDq {
    buf: Vec<(u32, WjVal)>,
    pub(super) head: usize,
}

impl WjDq {
    pub(super) fn new() -> Self {
        Self {
            buf: Vec::new(),
            head: 0,
        }
    }
    pub(super) fn front(&self) -> Option<&(u32, WjVal)> {
        self.buf.get(self.head)
    }
    pub(super) fn back(&self) -> Option<&(u32, WjVal)> {
        if self.head >= self.buf.len() {
            None
        } else {
            self.buf.last()
        }
    }
    pub(super) fn push_back(&mut self, v: (u32, WjVal)) {
        if self.head >= self.buf.len() {
            self.buf.clear();
            self.head = 0;
        }
        self.buf.push(v);
    }
    pub(super) fn pop_back(&mut self) -> Option<(u32, WjVal)> {
        if self.head >= self.buf.len() {
            return None;
        }
        let v = self.buf.pop();
        if self.buf.len() <= self.head {
            self.buf.clear();
            self.head = 0;
        }
        v
    }
    pub(super) fn pop_front(&mut self) -> Option<(u32, WjVal)> {
        let v = *self.buf.get(self.head)?;
        self.head += 1;
        if self.head == self.buf.len() {
            self.buf.clear();
            self.head = 0;
        } else if self.head >= 65_536 && self.head * 2 >= self.buf.len() {
            self.buf.drain(..self.head);
            self.head = 0;
        }
        Some(v)
    }
}

enum WjKernel {
    CountStar(u64),
    CountArg {
        slot: usize,
        n: u64,
    },
    SumI {
        slot: usize,
        sum: i128,
        n: u64,
    },
    /// Compensated float sum + count (window join, add/remove).
    SumF {
        slot: usize,
        sum: CompensatedSum,
        n: u64,
    },
    AvgI {
        slot: usize,
        sum: i128,
        n: u64,
    },
    /// Compensated float sum + count (window join, add/remove).
    AvgF {
        slot: usize,
        sum: CompensatedSum,
        n: u64,
    },
    MinI {
        slot: usize,
        dq: WjDq,
    },
    MinF {
        slot: usize,
        dq: WjDq,
    },
    MaxI {
        slot: usize,
        dq: WjDq,
    },
    MaxF {
        slot: usize,
        dq: WjDq,
    },
    FirstI {
        slot: usize,
        flag: Option<usize>,
        q: WjDq,
    },
    FirstF {
        slot: usize,
        flag: Option<usize>,
        q: WjDq,
    },
    LastI {
        slot: usize,
        flag: Option<usize>,
        q: WjDq,
    },
    LastF {
        slot: usize,
        flag: Option<usize>,
        q: WjDq,
    },
}

/// Hardware-prefetch the cache line holding byte `pos` (hint only).
fn wj_prefetch_u8(addr: usize, pos: usize) {
    #[cfg(target_arch = "x86_64")]
    {
        // SAFETY: a prefetch hint never faults regardless of the target.
        unsafe {
            std::arch::x86_64::_mm_prefetch(
                (addr + pos) as *const i8,
                std::arch::x86_64::_MM_HINT_T0,
            );
        }
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        let _ = (addr, pos);
    }
}

fn wj_fresh(spec: &WjSpec) -> WjKernel {
    match *spec {
        WjSpec::CountStar => WjKernel::CountStar(0),
        WjSpec::CountArg(slot) => WjKernel::CountArg { slot, n: 0 },
        WjSpec::SumI(slot) => WjKernel::SumI { slot, sum: 0, n: 0 },
        WjSpec::SumF(slot) => WjKernel::SumF {
            slot,
            sum: CompensatedSum::default(),
            n: 0,
        },
        WjSpec::AvgI(slot) => WjKernel::AvgI { slot, sum: 0, n: 0 },
        WjSpec::AvgF(slot) => WjKernel::AvgF {
            slot,
            sum: CompensatedSum::default(),
            n: 0,
        },
        WjSpec::MinI(slot) => WjKernel::MinI {
            slot,
            dq: WjDq::new(),
        },
        WjSpec::MinF(slot) => WjKernel::MinF {
            slot,
            dq: WjDq::new(),
        },
        WjSpec::MaxI(slot) => WjKernel::MaxI {
            slot,
            dq: WjDq::new(),
        },
        WjSpec::MaxF(slot) => WjKernel::MaxF {
            slot,
            dq: WjDq::new(),
        },
        WjSpec::FirstI(slot, flag) => WjKernel::FirstI {
            slot,
            flag,
            q: WjDq::new(),
        },
        WjSpec::FirstF(slot, flag) => WjKernel::FirstF {
            slot,
            flag,
            q: WjDq::new(),
        },
        WjSpec::LastI(slot, flag) => WjKernel::LastI {
            slot,
            flag,
            q: WjDq::new(),
        },
        WjSpec::LastF(slot, flag) => WjKernel::LastF {
            slot,
            flag,
            q: WjDq::new(),
        },
    }
}

impl WjKernel {
    pub(super) fn add(&mut self, seq: u32, vals: &[Option<WjVal>], flags: &[bool]) -> Result<()> {
        use std::cmp::Ordering;
        match self {
            WjKernel::CountStar(n) => *n += 1,
            WjKernel::CountArg { slot, n } => {
                if vals[*slot].is_some() {
                    *n += 1;
                }
            }
            WjKernel::SumI { slot, sum, n } => {
                if let Some(WjVal::I(x)) = vals[*slot] {
                    *sum = sum
                        .checked_add(x)
                        .ok_or_else(|| Error::Overflow("sum overflowed".into()))?;
                    *n += 1;
                }
            }
            WjKernel::SumF { slot, sum, n } => {
                if let Some(WjVal::F(x)) = vals[*slot] {
                    sum.push(x);
                    *n += 1;
                }
            }
            WjKernel::AvgI { slot, sum, n } => {
                if let Some(WjVal::I(x)) = vals[*slot] {
                    *sum = sum
                        .checked_add(x)
                        .ok_or_else(|| Error::Overflow("avg sum overflowed".into()))?;
                    *n += 1;
                }
            }
            WjKernel::AvgF { slot, sum, n } => {
                if let Some(WjVal::F(x)) = vals[*slot] {
                    sum.push(x);
                    *n += 1;
                }
            }
            WjKernel::MinI { slot, dq } | WjKernel::MinF { slot, dq } => {
                if let Some(v) = vals[*slot] {
                    while let Some(&(_, back)) = dq.back() {
                        if wj_val_cmp(back, v) == Ordering::Greater {
                            dq.pop_back();
                        } else {
                            break;
                        }
                    }
                    dq.push_back((seq, v));
                }
            }
            WjKernel::MaxI { slot, dq } | WjKernel::MaxF { slot, dq } => {
                if let Some(v) = vals[*slot] {
                    while let Some(&(_, back)) = dq.back() {
                        if wj_val_cmp(back, v) == Ordering::Less {
                            dq.pop_back();
                        } else {
                            break;
                        }
                    }
                    dq.push_back((seq, v));
                }
            }
            WjKernel::FirstI { slot, flag, q } | WjKernel::LastI { slot, flag, q } => {
                // A FILTER-rejected row never queues (issue #365,
                // round 2: the direct kernel now carries the flag);
                // passing NULL-valued rows still queue (#293).
                if flag.is_none_or(|fi| flags.get(fi).copied().unwrap_or(false)) {
                    q.push_back((seq, vals[*slot].unwrap_or(WjVal::Null)));
                }
            }
            WjKernel::FirstF { slot, flag, q } | WjKernel::LastF { slot, flag, q } => {
                if flag.is_none_or(|fi| flags.get(fi).copied().unwrap_or(false)) {
                    q.push_back((seq, vals[*slot].unwrap_or(WjVal::Null)));
                }
            }
        }
        Ok(())
    }

    pub(super) fn remove(&mut self, seq: u32, vals: &[Option<WjVal>]) -> Result<()> {
        match self {
            WjKernel::CountStar(n) => *n = n.saturating_sub(1),
            WjKernel::CountArg { slot, n } => {
                if vals[*slot].is_some() {
                    *n = n.saturating_sub(1);
                }
            }
            WjKernel::SumI { slot, sum, n } => {
                if let Some(WjVal::I(x)) = vals[*slot] {
                    *sum = sum
                        .checked_sub(x)
                        .ok_or_else(|| Error::Overflow("sum overflowed".into()))?;
                    *n = n.saturating_sub(1);
                }
            }
            WjKernel::SumF { slot, sum, n } => {
                if let Some(WjVal::F(x)) = vals[*slot] {
                    sum.remove(x);
                    *n = n.saturating_sub(1);
                }
            }
            WjKernel::AvgI { slot, sum, n } => {
                if let Some(WjVal::I(x)) = vals[*slot] {
                    *sum = sum
                        .checked_sub(x)
                        .ok_or_else(|| Error::Overflow("avg sum overflowed".into()))?;
                    *n = n.saturating_sub(1);
                }
            }
            WjKernel::AvgF { slot, sum, n } => {
                if let Some(WjVal::F(x)) = vals[*slot] {
                    sum.remove(x);
                    *n = n.saturating_sub(1);
                }
            }
            WjKernel::MinI { dq, .. }
            | WjKernel::MinF { dq, .. }
            | WjKernel::MaxI { dq, .. }
            | WjKernel::MaxF { dq, .. } => {
                if dq.front().map(|&(s, _)| s) == Some(seq) {
                    dq.pop_front();
                }
            }
            WjKernel::FirstI { q, .. }
            | WjKernel::FirstF { q, .. }
            | WjKernel::LastI { q, .. }
            | WjKernel::LastF { q, .. } => {
                if q.front().map(|&(s, _)| s) == Some(seq) {
                    q.pop_front();
                }
            }
        }
        Ok(())
    }

    pub(super) fn finalize(&self, def: &AggregateDef, dict: &SymSnapshot) -> Result<Value> {
        let kind = match self {
            WjKernel::CountStar(n) | WjKernel::CountArg { n, .. } => AggKind::Count(*n),
            WjKernel::SumI { sum, n, .. } => AggKind::SumLong(*sum, *n),
            WjKernel::SumF { sum, n, .. } => AggKind::SumFloat(*sum, *n),
            WjKernel::AvgI { sum, n, .. } => AggKind::AvgLong(*sum, *n),
            WjKernel::AvgF { sum, n, .. } => AggKind::AvgFloat(*sum, *n),
            WjKernel::MinI { dq, .. } | WjKernel::MinF { dq, .. } => {
                AggKind::MinMax(dq.front().map(|&(_, v)| wj_value(v)).transpose()?, false)
            }
            WjKernel::MaxI { dq, .. } | WjKernel::MaxF { dq, .. } => {
                AggKind::MinMax(dq.front().map(|&(_, v)| wj_value(v)).transpose()?, true)
            }
            WjKernel::FirstI { q, .. } | WjKernel::FirstF { q, .. } => AggKind::First(
                q.front()
                    .map(|&(_, v)| wj_value(v))
                    .transpose()?
                    .map(|value| FlVal { ord: None, value }),
            ),
            WjKernel::LastI { q, .. } | WjKernel::LastF { q, .. } => AggKind::Last(
                q.back()
                    .map(|&(_, v)| wj_value(v))
                    .transpose()?
                    .map(|value| FlVal { ord: None, value }),
            ),
        };
        finalize_agg(&AggState { kind, seen: None }, def, dict)
    }
}

/// Per-key sweep output: left-row indexes plus their aggregate
/// values in one flat row-major arena (`stride` values per row;
/// stride = number of aggregate defs). One allocation per key
/// instead of one `Vec<Value>` per left row — at 2M left rows the
/// per-row allocations (and their serial drop after finishing)
/// cost ~100 ms.
struct WjKeyOut {
    lidxs: Vec<u32>,
    pub(super) vals: Vec<Value>,
}

/// All keys' sweep outputs plus a left-row index into them, so the
/// finish builder can fetch any left row's aggregate slice.
struct WjAggStore {
    arenas: Vec<WjKeyOut>,
    index: Vec<Option<(u32, u32)>>,
    pub(super) stride: usize,
}

impl WjAggStore {
    pub(super) fn row(&self, i: usize) -> Option<&[Value]> {
        let (arena, r) = (*self.index.get(i)?)?;
        let start = r as usize * self.stride;
        Some(&self.arenas[arena as usize].vals[start..start + self.stride])
    }
}

/// Sweep one key's left rows (sorted by time) over its right sequence
/// with three sequential cursors (add-by-`hi`, inside-by-`lo`,
/// remove-to-segment-start). Mirrors `sweep_window_group` semantics.
fn sweep_wj_key(
    segs: &[WjSeg],
    parts: &[WjPart],
    specs: &[WjSpec],
    nslots: usize,
    defs: &[AggregateDef],
    w: &WindowJoinPlan,
    lefts: &[(i64, u32)],
    dict: &SymSnapshot,
    cancel: Option<&CancelToken>,
) -> Result<WjKeyOut> {
    let mut kernels: Vec<WjKernel> = specs.iter().map(wj_fresh).collect();
    let mut vals: Vec<Option<WjVal>> = vec![None; nslots];
    // Per-row FILTER flag verdicts (deduped flag index -> passes),
    // filled from the part's flag columns on each add step.
    let nflags = parts.iter().map(|p| p.flags.len()).max().unwrap_or(0);
    let mut flag_vals: Vec<bool> = vec![false; nflags];
    let mut add_cur = WjCursor::new(segs);
    let mut in_cur = WjCursor::new(segs);
    let mut rem_cur = WjCursor::new(segs);
    // Lockstep prefetch cursors trailing the add/remove cursors by
    // a fixed distance: each step prefetches the row the consuming
    // cursor will reach `WJ_PREFETCH_DIST` rows later (gather
    // segments stride through memory, so this hides most of the
    // latency the hardware prefetcher cannot).
    const WJ_PREFETCH_DIST: usize = 32;
    // Software prefetch only pays off over gather segments (the
    // transposed/clustered contiguous layout streams fine on the
    // hardware prefetcher, and the extra instructions are pure
    // overhead there).
    let use_pf = segs.iter().any(|s| matches!(s, WjSeg::Gather { .. }));
    let mut add_pf = WjCursor::new(segs);
    if use_pf {
        for _ in 0..WJ_PREFETCH_DIST {
            add_pf.next_loc();
        }
    }
    let mut rem_pf = WjCursor::new(segs);
    if use_pf {
        for _ in 0..WJ_PREFETCH_DIST {
            rem_pf.next_loc();
        }
    }
    let (mut add_n, mut in_n, mut rem_n) = (0usize, 0usize, 0usize);
    let mut out = WjKeyOut {
        lidxs: Vec::with_capacity(lefts.len()),
        vals: Vec::with_capacity(lefts.len().saturating_mul(defs.len())),
    };
    for (li, &(t, lidx)) in lefts.iter().enumerate() {
        if li & 8191 == 0 {
            check_token(cancel)?;
        }
        let lo_bound = match w.lo_offset_ns {
            Some(o) => t.saturating_add(o),
            None => i64::MIN,
        };
        let hi_bound = match w.hi_offset_ns {
            Some(o) => t.saturating_add(o),
            None => i64::MAX,
        };
        while let Some(ts) = add_cur.peek_ts(parts) {
            if ts > hi_bound {
                break;
            }
            if add_n & 8191 == 0 {
                check_token(cancel)?;
            }
            if use_pf {
                if let Some((pf_part, pf_pos)) = add_pf.peek_loc() {
                    let part_ref = &parts[pf_part];
                    part_ref.ts.prefetch(pf_pos);
                    for slice in &part_ref.args {
                        slice.prefetch(pf_pos);
                    }
                    for fcol in &part_ref.flags {
                        wj_prefetch_u8(fcol.as_ptr() as usize, pf_pos);
                    }
                }
                add_pf.next_loc();
            }
            let (part, pos) = add_cur.next_loc().expect("peeked element");
            for (slot, slice) in parts[part].args.iter().enumerate() {
                vals[slot] = if slice.is_float() {
                    slice.f64_at(pos).map(WjVal::F)
                } else {
                    slice.i128_at(pos).map(WjVal::I)
                };
            }
            for (fi, fcol) in parts[part].flags.iter().enumerate() {
                flag_vals[fi] = fcol.get(pos).copied() == Some(1);
            }
            for k in &mut kernels {
                k.add(add_n as u32, &vals, &flag_vals)?;
            }
            add_n += 1;
        }
        while let Some(ts) = in_cur.peek_ts(parts) {
            if ts >= lo_bound {
                break;
            }
            in_cur.next_loc();
            in_n += 1;
        }
        let target_l = if w.prevailing && w.lo_offset_ns.is_some() && in_n > 0 {
            in_n - 1
        } else {
            in_n
        };
        while rem_n < target_l {
            if use_pf {
                if let Some((pf_part, pf_pos)) = rem_pf.peek_loc() {
                    let part_ref = &parts[pf_part];
                    part_ref.ts.prefetch(pf_pos);
                    for slice in &part_ref.args {
                        slice.prefetch(pf_pos);
                    }
                }
                rem_pf.next_loc();
            }
            let (part, pos) = rem_cur.next_loc().expect("inside element");
            for (slot, slice) in parts[part].args.iter().enumerate() {
                vals[slot] = if slice.is_float() {
                    slice.f64_at(pos).map(WjVal::F)
                } else {
                    slice.i128_at(pos).map(WjVal::I)
                };
            }
            for k in &mut kernels {
                k.remove(rem_n as u32, &vals)?;
            }
            rem_n += 1;
        }
        out.lidxs.push(lidx);
        for (k, def) in kernels.iter().zip(defs.iter()) {
            out.vals.push(k.finalize(def, dict)?);
        }
    }
    Ok(out)
}

/// Evaluate the deduped `first`/`last` FILTER flags over one part's
/// `rows` rows (storage positions `0..rows`) into tri-state codes
/// (1 = TRUE, 0 = FALSE, 2 = NULL), one `Vec<u8>` per flag.
///
/// Evaluation reuses the generic `eval_tri` kernel over borrowed
/// column slices (only the flag-referenced columns), so flag
/// semantics are exactly the materialised path's. Any failure
/// (missing/short slice, evaluation error, cancellation) returns
/// `None`, declining the whole direct path — the materialised path
/// then re-evaluates and surfaces the same error there. The caller
/// guarantees every slice in `full_slices` has `len() >= rows`.
fn wj_eval_flags<'a>(
    flag_exprs: &[Expr],
    width: usize,
    rows: usize,
    full_slices: &[(usize, ColumnSlice<'a>)],
    dict: &SymSnapshot,
    now_ns: i64,
    cancel: Option<&CancelToken>,
) -> Option<Vec<Vec<u8>>> {
    let mut out: Vec<Vec<u8>> = flag_exprs.iter().map(|_| vec![2; rows]).collect();
    let mut start = 0;
    while start < rows {
        if check_token(cancel).is_err() {
            return None;
        }
        let end = (start + CHUNK_ROWS).min(rows);
        let mut slices: Vec<Option<ChunkCol<'a>>> = (0..width).map(|_| None).collect();
        for &(col, full) in full_slices {
            slices[col] = Some(ChunkCol::Storage(sub_slice(full, start..end)));
        }
        let chunk = ChunkView {
            slices,
            len: end - start,
            deleted: None,
            base_row: 0,
            dict,
            now_ns,
        };
        for (fi, expr) in flag_exprs.iter().enumerate() {
            let tri = eval_tri(expr, &chunk).ok()?;
            if tri.len() != end - start {
                return None;
            }
            for (i, t) in tri.iter().enumerate() {
                out[fi][start + i] = match t {
                    1 => 1,
                    0 => 0,
                    _ => 2,
                };
            }
        }
        start = end;
    }
    Some(out)
}

fn wj_mem_slice(col: &super::super::catalog::MemColumn, is_float: bool) -> Option<WjSlice> {
    match (col, is_float) {
        (super::super::catalog::MemColumn::Long(v), false) => Some(WjSlice::i64s(v, WjOwner::Mem)),
        (super::super::catalog::MemColumn::Int(v), false) => Some(WjSlice::i32s(v, WjOwner::Mem)),
        (super::super::catalog::MemColumn::Short(v), false) => Some(WjSlice::i16s(v, WjOwner::Mem)),
        (super::super::catalog::MemColumn::Float(v), true) => Some(WjSlice::f64s(v, WjOwner::Mem)),
        (super::super::catalog::MemColumn::Real(v), true) => Some(WjSlice::f32s(v, WjOwner::Mem)),
        _ => None,
    }
}

fn wj_disk_slice(
    cs: ColumnSlice<'_>,
    is_float: bool,
    owner: Arc<crate::Partition>,
) -> Option<WjSlice> {
    match (cs, is_float) {
        (ColumnSlice::Long(s), false) => Some(WjSlice::i64s(s, WjOwner::Disk(owner))),
        (ColumnSlice::Int(s), false) => Some(WjSlice::i32s(s, WjOwner::Disk(owner))),
        (ColumnSlice::Short(s), false) => Some(WjSlice::i16s(s, WjOwner::Disk(owner))),
        (ColumnSlice::Float(s), true) => Some(WjSlice::f64s(s, WjOwner::Disk(owner))),
        (ColumnSlice::Real(s), true) => Some(WjSlice::f32s(s, WjOwner::Disk(owner))),
        _ => None,
    }
}

/// Direct typed WINDOW JOIN over a base-table right side (see the
/// section comment). `None` declines to the materialised path;
/// `Some(Err)` propagates a genuine execution error.
fn try_window_join_direct(
    engine: &crate::Engine,
    plan: &SelectPlan,
    right: &SourcePlan,
    keys: &[(Expr, Expr)],
    left_rel: &Relation,
    lwidth: usize,
    right_out: &[CombinedColumn],
    dict: &SymSnapshot,
    now_ns: i64,
    stats: &mut ExecStats,
) -> Option<Result<WjAggStore>> {
    let prof = exec_profile_enabled();
    let t_prof = prof.then(std::time::Instant::now);
    let SourcePlan::Table {
        name: right_name,
        sample,
        ..
    } = right
    else {
        return None;
    };
    // A sampled right side must go through the materialised path,
    // which applies the TABLESAMPLE filter in `execute_source`.
    if sample.is_some() {
        return None;
    }
    let w = match plan.source.as_ref().map(|s| s.as_ref()) {
        Some(SourcePlan::Join {
            window: Some(w), ..
        }) => w,
        _ => return None,
    };
    // Inverted bounds decline (the materialised path owns that error).
    if let (Some(lo), Some(hi)) = (w.lo_offset_ns, w.hi_offset_ns) {
        if lo > hi {
            return None;
        }
    }
    if keys.len() != 1 {
        return None;
    }
    let plain = |e: &Expr| match e {
        Expr::Column { idx, .. } => Some(*idx),
        _ => None,
    };
    let lk = plain(&keys[0].0)?;
    let rk_combined = plain(&keys[0].1)?;
    let lt = plain(&w.left_time)?;
    let rt_combined = plain(&w.right_time)?;
    if lk >= lwidth || lt >= lwidth || rk_combined < lwidth || rt_combined < lwidth {
        return None;
    }
    let rk = rk_combined - lwidth;
    let rt = rt_combined - lwidth;
    if right_out.get(rk).map(|c| c.ty) != Some(SqlType::Symbol)
        || right_out.get(rt).map(|c| c.ty) != Some(SqlType::Timestamp)
    {
        return None;
    }

    // Aggregate specs + deduped argument slots (plain columns over
    // integer/float storage only; everything else declines).
    let mut slots: Vec<(usize, bool)> = Vec::new();
    let mut specs: Vec<WjSpec> = Vec::with_capacity(plan.aggregates.len());
    // Deduped `first`/`last` FILTER flags (combined column space);
    // evaluated once per part below and carried into the kernels.
    let mut flag_exprs: Vec<Expr> = Vec::new();
    for def in &plan.aggregates {
        if def.distinct {
            return None;
        }
        // `first`/`last` carry `FILTER (WHERE p)` as a single trailing
        // boolean flag operand (see `plan_aggregate`): keep the direct
        // kernel and honour it via the flag columns (round 2). Any
        // other trailing operand (financial/percentile/...) declines,
        // as the direct kernels have no input for it.
        let flag_idx: Option<usize> = if def.extra_args.is_empty() {
            None
        } else if matches!(def.func, AggFunc::First | AggFunc::Last)
            && def.extra_args.len() == 1
            && matches!(def.extra_args[0].ty(), SqlType::Bool | SqlType::Null)
        {
            match flag_exprs.iter().position(|e| e == &def.extra_args[0]) {
                Some(p) => Some(p),
                None => {
                    flag_exprs.push(def.extra_args[0].clone());
                    Some(flag_exprs.len() - 1)
                }
            }
        } else {
            return None;
        };
        let arg_slot =
            |def: &AggregateDef, slots: &mut Vec<(usize, bool)>| -> Option<(usize, bool)> {
                let local = plain(def.arg.as_ref()?)?.checked_sub(lwidth)?;
                let is_float = match right_out.get(local)?.ty {
                    SqlType::Float | SqlType::Real => true,
                    SqlType::Short | SqlType::Int | SqlType::Long => false,
                    _ => return None,
                };
                let slot = match slots.iter().position(|&(l, f)| l == local && f == is_float) {
                    Some(s) => s,
                    None => {
                        slots.push((local, is_float));
                        slots.len() - 1
                    }
                };
                Some((slot, is_float))
            };
        match def.func {
            AggFunc::Count => {
                if def.star {
                    specs.push(WjSpec::CountStar);
                } else {
                    let (slot, _) = arg_slot(def, &mut slots)?;
                    specs.push(WjSpec::CountArg(slot));
                }
            }
            AggFunc::Sum => {
                let (slot, is_float) = arg_slot(def, &mut slots)?;
                if matches!(def.ty, SqlType::Float | SqlType::Real) {
                    if !is_float {
                        return None;
                    }
                    specs.push(WjSpec::SumF(slot));
                } else {
                    if is_float {
                        return None;
                    }
                    specs.push(WjSpec::SumI(slot));
                }
            }
            AggFunc::Avg => {
                let (slot, is_float) = arg_slot(def, &mut slots)?;
                specs.push(if is_float {
                    WjSpec::AvgF(slot)
                } else {
                    WjSpec::AvgI(slot)
                });
            }
            AggFunc::Min => {
                let (slot, is_float) = arg_slot(def, &mut slots)?;
                specs.push(if is_float {
                    WjSpec::MinF(slot)
                } else {
                    WjSpec::MinI(slot)
                });
            }
            AggFunc::Max => {
                let (slot, is_float) = arg_slot(def, &mut slots)?;
                specs.push(if is_float {
                    WjSpec::MaxF(slot)
                } else {
                    WjSpec::MaxI(slot)
                });
            }
            AggFunc::First => {
                let (slot, is_float) = arg_slot(def, &mut slots)?;
                specs.push(if is_float {
                    WjSpec::FirstF(slot, flag_idx)
                } else {
                    WjSpec::FirstI(slot, flag_idx)
                });
            }
            AggFunc::Last => {
                let (slot, is_float) = arg_slot(def, &mut slots)?;
                specs.push(if is_float {
                    WjSpec::LastF(slot, flag_idx)
                } else {
                    WjSpec::LastI(slot, flag_idx)
                });
            }
            _ => return None,
        }
    }

    // FILTER flags in right-local column space (the planner already
    // rejects left-side references in aggregate arguments for WINDOW
    // JOIN; decline defensively rather than evaluate a remapped
    // left index as a right column).
    let rwidth = right_out.len();
    let right_map: Vec<Option<usize>> = (0..lwidth + rwidth)
        .map(|i| if i >= lwidth { Some(i - lwidth) } else { None })
        .collect();
    let mut flag_exprs_local: Vec<Expr> = Vec::with_capacity(flag_exprs.len());
    let mut flag_cols: Vec<usize> = Vec::new();
    for e in &flag_exprs {
        if expr_column_set(e).iter().any(|&c| c < lwidth) {
            return None;
        }
        let local = remap_expr_columns(e, &right_map);
        if expr_column_set(&local).iter().any(|&c| c >= rwidth) {
            return None;
        }
        for c in expr_column_set(&local) {
            if !flag_cols.contains(&c) {
                flag_cols.push(c);
            }
        }
        flag_exprs_local.push(local);
    }

    let handle = match engine.lookup_table(right_name) {
        Ok(h) => h,
        Err(_) => return None,
    };
    if handle.designated_ts_index() != Some(rt) {
        return None;
    }
    let schema = handle.schema().to_vec();
    let time_name = schema.get(rt)?.name.clone();
    if !schema[rt].is_timestamp_column() {
        return None;
    }
    let key_name = schema.get(rk)?.name.clone();
    if schema[rk].ty != ColumnType::Symbol {
        return None;
    }
    for &(local, is_float) in &slots {
        let ok = match schema.get(local).map(|c| c.ty) {
            Some(ColumnType::Long | ColumnType::Int | ColumnType::Short) => !is_float,
            Some(ColumnType::Float | ColumnType::Real) => is_float,
            _ => false,
        };
        if !ok {
            return None;
        }
    }
    // Cancellation must win even when no left row ends up keyed (the
    // counting/sweep loops below would otherwise never observe it and
    // the query would return rows after its deadline).
    if let Err(e) = stats.check_cancel() {
        return Some(Err(e));
    }
    // The symbol-id scatter allocates O(dict) vectors; with a huge
    // shared dictionary but a tiny left side that is pure waste (the
    // materialised path groups by hash map instead). Decline rather
    // than allocate tens of MB for a handful of rows. The absolute
    // cap additionally bounds the scatter to ~80 MB worst case.
    if dict.len() > (1 << 22)
        || left_rel.len > u32::MAX as usize
        || (dict.len() > (1 << 20) && dict.len() > left_rel.len.saturating_mul(8))
    {
        return None;
    }

    // Left key/time columns as raw typed vectors.
    let key_col: &[u32] = match left_rel.cols.get(lk) {
        Some(RelCol::Symbol(v)) if v.len() == left_rel.len => v,
        _ => return None,
    };
    enum TimeCol<'a> {
        Ts(&'a [i64]),
        Long(&'a [i64]),
    }
    let time_col = match left_rel.cols.get(lt) {
        Some(RelCol::Timestamp(v)) if v.len() == left_rel.len => TimeCol::Ts(v),
        Some(RelCol::Long(v)) if v.len() == left_rel.len => TimeCol::Long(v),
        _ => return None,
    };
    let left_time_at = |i: usize| -> Option<i64> {
        let v = match &time_col {
            TimeCol::Ts(v) | TimeCol::Long(v) => v[i],
        };
        (v != i64::MIN).then_some(v)
    };

    // Left time range over keyed, valid left rows: right partitions
    // whose whole date range lies outside every window
    // `[left_ts+lo, left_ts+hi]` contribute no rows and are skipped
    // (their indexes/slices are never loaded). Before-range
    // partitions are only skippable without the prevailing row —
    // with `WJ` the prevailing candidate may sit in the oldest
    // partition. (Partition dates own their rows' timestamps, the
    // same invariant the storage pruning relies on.)
    let (mut left_min, mut left_max, mut any_left) = (i64::MAX, i64::MIN, false);
    for (i, &sid) in key_col.iter().enumerate() {
        if sid == SYMBOL_NULL {
            continue;
        }
        if let Some(t) = left_time_at(i) {
            any_left = true;
            left_min = left_min.min(t);
            left_max = left_max.max(t);
        }
    }
    let range_lo = if !any_left || w.prevailing {
        None
    } else {
        w.lo_offset_ns.map(|o| left_min.saturating_add(o))
    };
    let range_hi = if !any_left {
        None
    } else {
        w.hi_offset_ns.map(|o| left_max.saturating_add(o))
    };

    // Right partitions as borrowed slices + indexes.
    let dates = match handle.list_dates() {
        Ok(d) => d,
        Err(_) => return None,
    };
    let dates: Vec<Date> = dates
        .into_iter()
        .filter(|date| {
            let start = day_start_ns(*date);
            if range_hi.is_some_and(|hi| start > hi) {
                return false;
            }
            if range_lo.is_some_and(|lo| start.saturating_add(crate::sql::value::NS_PER_DAY) <= lo)
            {
                return false;
            }
            true
        })
        .collect();
    let mem_guard;
    let mut parts: Vec<WjPart> = Vec::new();
    // Total right rows across partitions: the per-key sweep sequence
    // numbers rows with a `u32`, so decline rather than wrap them.
    let mut total_right_rows: usize = 0;
    if handle.is_in_memory() {
        mem_guard = handle.mem_guard();
        let guard = mem_guard.as_ref()?;
        for date in &dates {
            if let Err(e) = stats.check_cancel() {
                return Some(Err(e));
            }
            // A listed date missing under the guard means the
            // snapshot moved under us; decline instead of silently
            // dropping that partition's right rows.
            let columns = guard.get(date)?;
            let ts_vec = match columns.get(rt) {
                Some(super::super::catalog::MemColumn::Timestamp(v)) => v,
                _ => return None,
            };
            let rows = ts_vec.len();
            total_right_rows = match total_right_rows.checked_add(rows) {
                Some(t) if t <= u32::MAX as usize => t,
                _ => return None,
            };
            if ts_vec.contains(&TIMESTAMP_NULL) {
                return None;
            }
            // Group-index positions are bounded by the symbol column;
            // it must agree with the timestamp column's row count or
            // positions could walk off the ts/argument slices.
            match columns.get(rk) {
                Some(super::super::catalog::MemColumn::Symbol(symbols))
                    if symbols.len() == rows => {}
                _ => return None,
            }
            let sorted_whole = handle.mem_sorted_flag(*date);
            let pi = if !sorted_whole {
                match (handle.cluster_col_idx(), handle.parted_index_for(*date)) {
                    (Some(cidx), Ok(Some(pi)))
                        if Some(cidx) == Some(rk) && pi.body_rows() == rows =>
                    {
                        Some(pi)
                    }
                    (_, Err(_)) => return None,
                    _ => None,
                }
            } else {
                None
            };
            if !sorted_whole && pi.is_none() {
                return None;
            }
            let index = if let Some(pi) = pi {
                WjIndex::Parted(pi)
            } else {
                let gi = match columns.get(rk) {
                    Some(super::super::catalog::MemColumn::Symbol(symbols)) => {
                        handle.mem_group_index(*date, rk, symbols)
                    }
                    _ => return None,
                }?;
                WjIndex::Grouped(gi)
            };
            let mut arg_slices: Vec<WjSlice> = Vec::with_capacity(slots.len());
            for &(local, is_float) in &slots {
                let s = wj_mem_slice(columns.get(local)?, is_float)?;
                if s.len < rows {
                    return None;
                }
                arg_slices.push(s);
            }
            // FILTER flags evaluated once over this part's rows from
            // borrowed slices; any failure declines the direct path.
            let flags = if flag_exprs_local.is_empty() {
                Vec::new()
            } else {
                let mut full: Vec<(usize, ColumnSlice<'_>)> = Vec::with_capacity(flag_cols.len());
                for &col in &flag_cols {
                    let s = columns.get(col)?.as_slice();
                    if s.len() < rows {
                        return None;
                    }
                    full.push((col, s));
                }
                wj_eval_flags(
                    &flag_exprs_local,
                    rwidth,
                    rows,
                    &full,
                    dict,
                    now_ns,
                    stats.cancel_token.as_deref(),
                )?
            };
            // The symbol slice is only needed to transpose grouped
            // parts; parted parts sweep contiguously already.
            let sym = match &index {
                WjIndex::Grouped(_) => match columns.get(rk) {
                    Some(super::super::catalog::MemColumn::Symbol(symbols)) => {
                        Some(WjSlice::u32s(symbols, WjOwner::Mem))
                    }
                    _ => return None,
                },
                _ => None,
            };
            parts.push(WjPart {
                ts: WjSlice::i64s(ts_vec, WjOwner::Mem),
                args: arg_slices,
                flags,
                sym,
                index,
            });
        }
    } else {
        mem_guard = None;
        for snap in handle.disk_snapshots_grouped(&dates) {
            if let Err(e) = stats.check_cancel() {
                return Some(Err(e));
            }
            let snap = match snap {
                Ok(s) => s,
                Err(_) => return None,
            };
            // Tombstoned rows are invisible to the direct path (the
            // grouped/parted indexes address physical rows).
            if snap
                .deleted
                .as_ref()
                .is_some_and(|d| d.any_deleted_in(0..snap.row_count))
            {
                return None;
            }
            let part = &snap.partition;
            let rows = match part.row_count() {
                Ok(n) => n,
                Err(_) => return None,
            };
            total_right_rows = match total_right_rows.checked_add(rows) {
                Some(t) if t <= u32::MAX as usize => t,
                _ => return None,
            };
            let sorted_whole = match part.sorted_attr(&time_name) {
                Ok(b) => b,
                Err(_) => return None,
            };
            let pi = if !sorted_whole {
                match part.parted_index(&key_name) {
                    Ok(Some(pi)) if pi.body_rows() == rows => Some(pi),
                    _ => None,
                }
            } else {
                None
            };
            if !sorted_whole && pi.is_none() {
                return None;
            }
            let index = if let Some(pi) = pi {
                WjIndex::Parted(pi)
            } else {
                match part.group_index(&key_name) {
                    Ok(gi) => WjIndex::Grouped(gi),
                    Err(_) => return None,
                }
            };
            let ts_full = match part.timestamp_column(&time_name) {
                Ok(v) => v,
                Err(_) => return None,
            };
            if ts_full.len() < rows {
                return None;
            }
            if ts_full[..rows].contains(&TIMESTAMP_NULL) {
                return None;
            }
            let mut arg_slices: Vec<WjSlice> = Vec::with_capacity(slots.len());
            for &(local, is_float) in &slots {
                let cs = match part.column(&schema[local].name) {
                    Ok(c) => c,
                    Err(_) => return None,
                };
                let s = wj_disk_slice(cs, is_float, Arc::clone(part))?;
                if s.len < rows {
                    return None;
                }
                arg_slices.push(s);
            }
            // FILTER flags evaluated once over this part's rows from
            // borrowed slices; any failure declines the direct path.
            let flags = if flag_exprs_local.is_empty() {
                Vec::new()
            } else {
                let mut full: Vec<(usize, ColumnSlice<'_>)> = Vec::with_capacity(flag_cols.len());
                for &col in &flag_cols {
                    let cs = match part.column(&schema[col].name) {
                        Ok(c) => c,
                        Err(_) => return None,
                    };
                    if cs.len() < rows {
                        return None;
                    }
                    full.push((col, cs));
                }
                wj_eval_flags(
                    &flag_exprs_local,
                    rwidth,
                    rows,
                    &full,
                    dict,
                    now_ns,
                    stats.cancel_token.as_deref(),
                )?
            };
            // As in the in-memory branch: the symbol slice serves
            // only the grouped-partition transpose.
            let sym = match &index {
                WjIndex::Grouped(_) => match part.column(&key_name) {
                    Ok(ColumnSlice::Symbol(s)) => {
                        Some(WjSlice::u32s(s, WjOwner::Disk(Arc::clone(part))))
                    }
                    _ => return None,
                },
                _ => None,
            };
            parts.push(WjPart {
                ts: WjSlice::i64s(&ts_full[..rows], WjOwner::Disk(Arc::clone(part))),
                args: arg_slices,
                flags,
                sym,
                index,
            });
        }
    }
    let _ = &mem_guard;
    if let Some(t) = t_prof {
        crate::log_line!(
            "[exec-profile] wj_direct setup_ms={:.1}",
            t.elapsed().as_secs_f64() * 1e3
        );
    }

    // Group valid left rows by symbol id (counting scatter; rows
    // arrive in left-relation order within each key).
    let dict_len = dict.len();
    let n = left_rel.len;
    let mut counts: Vec<u32> = vec![0; dict_len];
    for (i, &sid) in key_col.iter().enumerate() {
        if i & (CHUNK_ROWS - 1) == 0 {
            if let Err(e) = stats.check_cancel() {
                return Some(Err(e));
            }
        }
        if sid == SYMBOL_NULL {
            continue;
        }
        if left_time_at(i).is_none() {
            continue;
        }
        let c = counts.get_mut(sid as usize)?;
        *c += 1;
    }
    let mut offsets: Vec<usize> = Vec::with_capacity(dict_len + 1);
    let mut total = 0usize;
    for &c in &counts {
        offsets.push(total);
        total += c as usize;
    }
    offsets.push(total);
    let mut flat: Vec<(i64, u32)> = vec![(0, 0); total];
    let mut cursor: Vec<usize> = offsets[..dict_len].to_vec();
    for (i, &sid) in key_col.iter().enumerate() {
        if i & (CHUNK_ROWS - 1) == 0 {
            if let Err(e) = stats.check_cancel() {
                return Some(Err(e));
            }
        }
        if sid == SYMBOL_NULL {
            continue;
        }
        let Some(t) = left_time_at(i) else {
            continue;
        };
        let at = cursor[sid as usize];
        flat[at] = (t, i as u32);
        cursor[sid as usize] += 1;
    }
    let distinct: Vec<u32> = counts
        .iter()
        .enumerate()
        .filter(|&(_, &c)| c > 0)
        .map(|(s, _)| s as u32)
        .collect();

    if let Some(t) = t_prof {
        crate::log_line!(
            "[exec-profile] wj_direct scatter_ms={:.1}",
            t.elapsed().as_secs_f64() * 1e3
        );
    }
    // Transpose large grouped partitions into per-key contiguous
    // buffers so the sweep reads sequentially (the gather over the
    // grouped index strides through the whole partition per key).
    // Gated on a handful of distinct left keys: below that the
    // gather's working set is small, and the per-chunk staging is
    // sized by the distinct count, so very wide key spaces keep the
    // borrowed-slice path.
    if (4..=8192).contains(&distinct.len()) {
        let mut key_pos_of_sid: Vec<i32> = vec![-1; dict_len];
        for (i, &sid) in distinct.iter().enumerate() {
            key_pos_of_sid[sid as usize] = i as i32;
        }
        match wj_transpose_parts(
            parts,
            &key_pos_of_sid,
            dict_len,
            &distinct,
            stats.cancel_token.as_deref(),
        ) {
            Ok(transposed) => {
                parts = transposed;
            }
            Err(e) => return Some(Err(e)),
        }
        if let Some(t) = t_prof {
            crate::log_line!(
                "[exec-profile] wj_direct transpose_ms={:.1}",
                t.elapsed().as_secs_f64() * 1e3
            );
        }
    }
    // Sweep each key in parallel; results are per left row, so the
    // thread count cannot change them.
    let cancel_token = stats.cancel_token.clone();
    let defs: &[AggregateDef] = &plan.aggregates;
    let nslots = slots.len();
    let stmt_ctx = super::super::stmt_context::StmtContext::capture();
    let per_key: Vec<WjKeyOut> = match distinct
        .par_iter()
        .map(|&sid| -> Result<WjKeyOut> {
            let _ctx_guard = stmt_ctx.enter();
            let seg_slice = &flat[offsets[sid as usize]..offsets[sid as usize + 1]];
            let mut segs: Vec<WjSeg> = Vec::with_capacity(parts.len());
            for (pi, part) in parts.iter().enumerate() {
                match &part.index {
                    WjIndex::Grouped(gi) => {
                        let poss = gi.positions(sid);
                        if !poss.is_empty() {
                            segs.push(WjSeg::Gather {
                                part: pi,
                                addr: poss.as_ptr() as usize,
                                len: poss.len(),
                                gi: Arc::clone(gi),
                            });
                        }
                    }
                    WjIndex::Parted(pi2) => {
                        let r = pi2.slice(sid);
                        if !r.is_empty() {
                            segs.push(WjSeg::Contig {
                                part: pi,
                                start: r.start,
                                len: r.end - r.start,
                            });
                        }
                    }
                    WjIndex::Owned(key) => {
                        if *key == sid && part.ts.len > 0 {
                            segs.push(WjSeg::Contig {
                                part: pi,
                                start: 0,
                                len: part.ts.len,
                            });
                        }
                    }
                }
            }
            if seg_slice.windows(2).all(|w| w[0].0 <= w[1].0) {
                sweep_wj_key(
                    &segs,
                    &parts,
                    &specs,
                    nslots,
                    defs,
                    w,
                    seg_slice,
                    dict,
                    cancel_token.as_deref(),
                )
            } else {
                let mut owned: Vec<(i64, u32)> = seg_slice.to_vec();
                owned.sort_unstable();
                sweep_wj_key(
                    &segs,
                    &parts,
                    &specs,
                    nslots,
                    defs,
                    w,
                    &owned,
                    dict,
                    cancel_token.as_deref(),
                )
            }
        })
        .collect::<Result<Vec<_>>>()
    {
        Ok(v) => v,
        Err(e) => return Some(Err(e)),
    };
    if let Some(t) = t_prof {
        crate::log_line!(
            "[exec-profile] wj_direct sweep_ms={:.1}",
            t.elapsed().as_secs_f64() * 1e3
        );
    }
    let mut index: Vec<Option<(u32, u32)>> = vec![None; n];
    for (arena, res) in per_key.iter().enumerate() {
        for (r, &li) in res.lidxs.iter().enumerate() {
            index[li as usize] = Some((arena as u32, r as u32));
        }
    }
    Some(Ok(WjAggStore {
        arenas: per_key,
        index,
        stride: defs.len(),
    }))
}
