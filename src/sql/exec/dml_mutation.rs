use super::*;

/// An empty but correctly-typed `RETURNING` result (e.g. `DELETE 0` with
/// RETURNING, or a predicate that prunes every partition).
pub(super) fn empty_returning_result(
    engine: &crate::Engine,
    schema: &[ColumnDef],
    returning: &[ProjectionItem],
    now_ns: i64,
) -> Result<ResultSet> {
    let empty: Vec<ColumnData> = schema.iter().map(|d| empty_column_data(d.ty)).collect();
    returning_result(engine, schema, returning, &empty, 0, now_ns)
}

/// Which schema columns a `RETURNING` projection actually reads. Only
/// these are captured (from the statement snapshot, at deleted positions),
/// so a wide table with `RETURNING ts` pays for one column, not every
/// column. Aggregate arguments live in a registry and are never in the
/// projection expression tree (aggregates are rejected for DELETE
/// RETURNING at plan time), so `collect_columns` is exhaustive here.
pub(super) fn returning_columns(returning: &[ProjectionItem]) -> BTreeSet<usize> {
    let mut cols = BTreeSet::new();
    for item in returning {
        item.expr.collect_columns(&mut cols);
    }
    cols
}

// The DELETE executor takes the snapshot, predicate, column-pruning set,
// RETURNING projection, symbol dictionary, timestamp and stats as separate
// borrows; grouping them into a struct would add indirection to the hot
// path for a single call site. The optional `returning` slice keeps the
// no-RETURNING hot path allocation-free.
// ---------------------------------------------------------------------------
// Index-driven mutation scan (shared by UPDATE and DELETE)
// ---------------------------------------------------------------------------
//
// A one-row correction must not read a billion rows. The SELECT executor
// already turns a WHERE into a `SourceSelection` (`attr_selection`): a
// sorted-ts binary-search span, exact parted-symbol slices, or group-index
// positions. UPDATE/DELETE used to ignore it and scan `[0, snapshot_end)`.
// They now reuse the very same selection as a *candidate superset*, then
// re-evaluate the full predicate on every candidate row. Keeping the full
// re-evaluation is what makes this safe: even if an index is stale or
// partially selective, no row the predicate accepts can be missed (the
// indexes are consulted only to skip rows it would reject).

/// A CHUNK_ROWS-sized unit of candidate physical rows for a mutation.
/// Ranges come from ts narrowing / parted slices; Positions from the
/// group index. Both stay in ascending physical order.
pub(super) enum MutationTaskKind<'a> {
    Range(std::ops::Range<usize>),
    Positions(&'a [u32]),
}

pub(super) struct MutationTask<'a> {
    pub(super) kind: MutationTaskKind<'a>,
}

/// Expand a selection into CHUNK_ROWS-sized tasks, in scan order.
pub(super) fn mutation_tasks(sel: &SourceSelection, rows: usize) -> Vec<MutationTask<'_>> {
    let mut tasks = Vec::new();
    match sel {
        SourceSelection::Range(r) => push_range_tasks(&mut tasks, r, rows),
        SourceSelection::Ranges(rs) => {
            for r in rs {
                push_range_tasks(&mut tasks, r, rows);
            }
        }
        SourceSelection::Positions(ps) => {
            for chunk in ps.chunks(CHUNK_ROWS) {
                tasks.push(MutationTask {
                    kind: MutationTaskKind::Positions(chunk),
                });
            }
        }
    }
    tasks
}

/// `ESUYO_MUTATION_LEGACY_SCAN=1` forces the pre-index, sequential full
/// scan for UPDATE/DELETE. It exists only for differential tests and
/// before/after measurement; correctness never depends on it being set.
pub(super) fn mutation_legacy_scan() -> bool {
    std::env::var("ESUYO_MUTATION_LEGACY_SCAN").is_ok_and(|v| v == "1")
}

/// Top-level AND conjuncts of a WHERE, cloned to owned form so they can
/// be shared with rayon tasks (there are only a handful).
pub(super) fn mutation_conjuncts(where_expr: Option<&Expr>) -> Vec<Expr> {
    let mut refs = Vec::new();
    if let Some(e) = where_expr {
        collect_conjuncts(e, &mut refs);
    }
    refs.into_iter().cloned().collect()
}

/// Build a `SourceSelection` for one mutation partition. With `use_index`
/// false (the legacy path, or `EngineOptions::use_attributes == false`)
/// this is the full `[0, rows)` range.
pub(super) fn mutation_selection(
    engine: &crate::Engine,
    handle: &TableHandle,
    date: Date,
    schema: &[ColumnDef],
    source: &PartitionSource<'_>,
    designated: Option<usize>,
    pruning: &Pruning,
    conjuncts: &[Expr],
    dict: &SymSnapshot,
    now_ns: i64,
    use_index: bool,
) -> SourceSelection {
    if !use_index {
        return SourceSelection::Range(0..source.row_count());
    }
    attr_selection(
        handle,
        date,
        schema,
        source,
        designated,
        pruning,
        conjuncts,
        dict,
        now_ns,
        Some(engine),
        true,
    )
    .0
}

/// Build one chunk's column views and physical positions, then call
/// `eval` with them. Range tasks use zero-copy sub-slices; Positions
/// tasks gather only the referenced columns at the indexed positions.
pub(super) fn with_mutation_chunk<T, F>(
    source: &PartitionSource<'_>,
    schema: &[ColumnDef],
    referenced_cols: &BTreeSet<usize>,
    task: &MutationTaskKind<'_>,
    dict: &SymSnapshot,
    now_ns: i64,
    eval: F,
) -> Result<T>
where
    F: FnOnce(&ChunkView<'_>, &[u32]) -> Result<T>,
{
    let mut gathered: Vec<Option<GatheredCol>> = (0..schema.len()).map(|_| None).collect();
    let mut slices: Vec<Option<ChunkCol<'_>>> = (0..schema.len()).map(|_| None).collect();
    let phys: Vec<u32> = match task {
        MutationTaskKind::Range(r) => (r.start..r.end).map(|p| p as u32).collect(),
        MutationTaskKind::Positions(ps) => ps.to_vec(),
    };
    for &idx in referenced_cols {
        let slice = source.column_slice(schema, idx)?;
        match task {
            MutationTaskKind::Range(r) => {
                slices[idx] = Some(ChunkCol::Storage(sub_slice(slice, r.clone())));
            }
            MutationTaskKind::Positions(ps) => {
                gathered[idx] = Some(gather_probe_slice(&slice, ps));
            }
        }
    }
    // `slices` borrows `gathered`; it is declared after it so it drops
    // first. Range tasks leave `gathered` empty and keep Storage slices.
    for (idx, g) in gathered.iter().enumerate() {
        if let Some(g) = g {
            slices[idx] = Some(g.chunk_col());
        }
    }
    let chunk = ChunkView {
        slices,
        len: phys.len(),
        deleted: None,
        base_row: 0,
        dict,
        now_ns,
    };
    eval(&chunk, &phys)
}

/// Build the merged RETURNING result of a multi-call statement.
pub(super) fn merged_returning_result(
    returning: &[ProjectionItem],
    rows: Vec<Vec<Value>>,
) -> Result<QueryResult> {
    let names: Vec<String> = returning.iter().map(|p| p.name.clone()).collect();
    let types: Vec<SqlType> = returning.iter().map(|p| p.expr.ty()).collect();
    Ok(QueryResult::Rows(ResultSet::from_rows(
        names, &types, rows,
    )?))
}

/// RETURNING rows for one batched update: `existing` (the Phase-1
/// snapshot row) with the precomputed new values applied, projected
/// through the RETURNING items by literal substitution. Callers
/// gate this with [`expr_contains_special`].
pub(super) fn batch_returning_rows(
    returning: &[ProjectionItem],
    existing: &[Value],
    new_values: &[(usize, Value)],
    dict: &SymSnapshot,
    now_ns: i64,
) -> Result<Vec<Vec<Value>>> {
    if returning.is_empty() {
        return Ok(Vec::new());
    }
    let mut post = existing.to_vec();
    for (col_idx, v) in new_values {
        if *col_idx < post.len() {
            post[*col_idx] = v.clone();
        }
    }
    let chunk = ChunkView {
        slices: Vec::new(),
        len: 1,
        deleted: None,
        base_row: 0,
        dict,
        now_ns,
    };
    let mut row = Vec::with_capacity(returning.len());
    for item in returning {
        let sub = super::super::keyed::substitute_excluded(&item.expr, 0, &post);
        let vector = eval_expr(&sub, &chunk)?;
        row.push(vector.get_value(0, dict));
    }
    Ok(vec![row])
}

/// Evaluate a `RETURNING` projection over captured column-wise rows.
/// Shared by `INSERT... RETURNING` (materialised values, run after the
/// append so a fresh symbol snapshot resolves just-interned strings) and
/// `DELETE... RETURNING` (values captured from the statement snapshot
/// before the commit marker). Column types come from the planned
/// expressions, so the pgwire `RowDescription` is correct on both
/// simple and extended protocols.
pub(crate) fn returning_result(
    engine: &crate::Engine,
    schema: &[ColumnDef],
    returning: &[ProjectionItem],
    returning_cols: &[ColumnData],
    total: usize,
    now_ns: i64,
) -> Result<ResultSet> {
    let fresh = engine.symbol_snapshot();
    returning_result_in(
        engine,
        schema,
        returning,
        returning_cols,
        total,
        now_ns,
        &fresh,
    )
}

/// [`returning_result`] resolving symbol strings through a caller
/// supplied snapshot instead of a fresh one. The replicated staged
/// INSERT path passes its detached-overlay snapshot so RETURNING
/// resolves not-yet-interned strings without touching the live
/// dictionary (execution-time interning would diverge node
/// dictionaries ahead of the commit's log position).
pub(crate) fn returning_result_in(
    _engine: &crate::Engine,
    schema: &[ColumnDef],
    returning: &[ProjectionItem],
    returning_cols: &[ColumnData],
    total: usize,
    now_ns: i64,
    fresh: &SymSnapshot,
) -> Result<ResultSet> {
    // Resolve symbol strings first (owned storage), then borrow.
    // Text-var columns (issue #226) are never in the dictionary:
    // they materialise as owned text below.
    let mut symbol_ids: Vec<Vec<u32>> = Vec::new();
    for (col, def) in returning_cols.iter().zip(schema.iter()) {
        if let ColumnData::SymbolStr(values) = col {
            if def.is_text_var_column() {
                continue;
            }
            symbol_ids.push(
                values
                    .iter()
                    .map(|s| match s {
                        Some(t) => fresh.resolve(t).unwrap_or(SYMBOL_NULL),
                        None => SYMBOL_NULL,
                    })
                    .collect(),
            );
        }
    }
    let mut symbol_iter = symbol_ids.iter();
    let mut slices: Vec<Option<ChunkCol<'_>>> = Vec::with_capacity(returning_cols.len());
    for (col, def) in returning_cols.iter().zip(schema.iter()) {
        slices.push(Some(match col {
            ColumnData::Bool(v) => ChunkCol::Storage(ColumnSlice::Bool(v)),
            ColumnData::Long(v) => ChunkCol::Storage(ColumnSlice::Long(v)),
            ColumnData::Float(v) => ChunkCol::Storage(ColumnSlice::Float(v)),
            ColumnData::Symbol(v) => ChunkCol::Storage(ColumnSlice::Symbol(v)),
            ColumnData::SymbolStr(v) if def.is_text_var_column() => ChunkCol::Text(v),
            ColumnData::SymbolStr(_) => ChunkCol::Storage(ColumnSlice::Symbol(
                symbol_iter.next().expect("symbol ids built above"),
            )),
            ColumnData::Timestamp(v) => ChunkCol::Storage(ColumnSlice::Timestamp(v)),
            ColumnData::Short(v) => ChunkCol::Storage(ColumnSlice::Short(v)),
            ColumnData::Int(v) => ChunkCol::Storage(ColumnSlice::Int(v)),
            ColumnData::Real(v) => ChunkCol::Storage(ColumnSlice::Real(v)),
            ColumnData::Numeric8(v) => ChunkCol::Storage(ColumnSlice::Numeric8 {
                coeff: v,
                scale: i32::from(def.scale()),
            }),
            ColumnData::Numeric16(v) => ChunkCol::Storage(ColumnSlice::Numeric16 {
                coeff: v,
                scale: i32::from(def.scale()),
            }),
            ColumnData::NumericVar(v) => ChunkCol::Numeric(v),
            ColumnData::Uuid(v) => ChunkCol::Storage(ColumnSlice::Uuid(v)),
        }));
    }
    let chunk = ChunkView {
        slices,
        len: total,
        deleted: None,
        base_row: 0,
        dict: fresh,
        now_ns,
    };
    let mut columns = Vec::with_capacity(returning.len());
    let mut column_names = Vec::with_capacity(returning.len());
    let mut column_types = Vec::with_capacity(returning.len());
    for item in returning {
        let vector = eval_expr(&item.expr, &chunk)?;
        columns.push(vector_to_result_column(
            &vector,
            item.expr.ty(),
            total,
            fresh,
        ));
        column_names.push(item.name.clone());
        column_types.push(item.expr.ty());
    }
    let column_oids = wire_oids_for_query(&column_names, &column_types);
    Ok(ResultSet {
        column_names,
        columns,
        column_types,
        column_oids,
    })
}
